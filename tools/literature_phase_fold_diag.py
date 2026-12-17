"""Non-gating Gaia epoch phase-fold diagnostic for literature-truth sources (LITAMD point 5)."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.literature_phase_fold_diag import main
    raise SystemExit(main())

import argparse, hashlib, json, math, os, stat, tempfile
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median
import numpy as np, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq

from cat1 import events
from cat1.archival.schema import GAIA_OFFSET_JD, GAIA_TIME, finite, gaia_time
from cat1.calibration import inputs, literature_adapters as adapters, literature_truth as truth
from cloud.shards import json_bytes
from tools.calibration_pool_members import resolve_code_sha

AMENDMENT, AMENDMENT_POINT, NON_GATING, COUNTS_AS_WINDOW_TRUTH, DIAG_META_KEY = "LITAMD", 5, True, False, b"phase_fold_diagnostic_meta"
APPROX_HJD_DISCLOSURE = (
    "approx_hjd_offset_only rows are NOT converted (HJD of unknown scale minus 2455197.5); "
    "measured offset bound is about 0.001 d (reviewer r572 astropy measurement: UTC to TCB is 89.4 s at MJD 58200, "
    "plus a few seconds for HJD vs BJD)."
)
# Rule 28: Circular phase-sorted Abbe ratio sum((f[i+1]-f[i])^2)/(2*sum((f[i]-mean)^2)) with wrap f[N]=f[0].
# Zero tuning parameters; MIN_FOLD_STAT_EPOCHS=3 is the exact minimum (N=2 is identically 2.0; N<2 has 0 variance).
# Provenance: no source found, chosen before seeing results (dated search 2026-12-10, offline/no network; checked
# docs/PREREGISTRATION.md, docs/LITERATURE_TRUTH.md, docs/CALIBRATION_PLAN.md, research/ztf/ztfdur1_report.md,
# cat1/stats.py, and installed astropy.timeseries/scipy.stats docs).
MIN_FOLD_STAT_EPOCHS = 3
FOLD_STATISTIC_INFO = {
    "name": "circular_phase_sorted_abbe_ratio", "column": "abbe_fold_stat", "unit": "1",
    "formula": "sum_{i=0}^{N-1} (f[(i+1) mod N] - f[i])^2 / (2 * sum_{i=0}^{N-1} (f[i] - mean(f))^2)",
    "min_epochs": MIN_FOLD_STAT_EPOCHS,
    "rule28_provenance": "no source found, chosen before seeing results (dated search 2026-12-10, offline/no network; checked docs/PREREGISTRATION.md, docs/LITERATURE_TRUTH.md, docs/CALIBRATION_PLAN.md, research/ztf/ztfdur1_report.md, cat1/stats.py, and installed astropy.timeseries/scipy.stats docs)",
}
COLUMNS = (
    ("source_id", pa.int64(), False, "1", "Gaia DR4 signed int64 source identifier."),
    ("truth_catalogue", pa.string(), False, "none", "Literature truth catalogue (kepler, tess, or ztf)."),
    ("period_source", pa.string(), False, "none", "Period source tag (<truth_catalogue>:<reference>)."),
    ("period_days", pa.float64(), True, "d", "Independent catalogue orbital period in Gaia TCB days; null if missing_period."),
    ("reference_time_gaia", pa.float64(), True, f"d, {GAIA_TIME}", "Catalogue primary minimum in Gaia days (null if missing_period or missing_reference_time); approx_hjd_offset_only rows are NOT converted (HJD of unknown scale minus 2455197.5, bound ~0.001 d; UTC to TCB 89.4 s at MJD 58200 per astropy)."),
    ("reference_time_basis", pa.string(), True, "none", "primary_time_gaia, converted_bjd_epoch, approx_hjd_offset_only (NOT converted: HJD of unknown scale minus 2455197.5, bound ~0.001 d, UTC to TCB 89.4 s at MJD 58200), or null when reference_time_gaia is null."),
    ("has_predicted_window", pa.bool_(), False, "none", "True iff row has a timing-screened eclipse window."),
    ("n_epochs", pa.int64(), False, "count", "Valid Gaia G-band epochs folded for this source."),
    ("n_in_primary_window", pa.int64(), True, "count", "Valid G epochs in predicted primary windows; null if no window."),
    ("abbe_fold_stat", pa.float64(), True, "1", "Circular phase-sorted Abbe ratio on valid G flux; null if N<3 or zero variance."),
    ("diagnostic_status", pa.string(), False, "none", "ok, too_few_epochs, zero_flux_variance, no_valid_epochs, missing_period, or missing_reference_time."),
    ("gating", pa.bool_(), False, "none", "Always False: non-gating diagnostic only, never window truth."),
)
SCHEMA = pa.schema([pa.field(n, t, nullable=nu, metadata={"unit": u, "description": d}) for n, t, nu, u, d in COLUMNS])
PHOT_COLUMNS = ("source_id", "transit_id", "g_obs_time", "g_flux", "g_flux_error")
LIT_REQUIRED = ("source_id", "period_days", "reference")


def _require_regular(path: Path, label: str) -> Path:
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError(f"{label} must be a regular non-symlink file: {path}")
    return path

def _file_digest(path: Path) -> dict:
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}

def column_description_markdown() -> str:
    head = ["# Literature Phase-Fold Diagnostic Columns (LITAMD Point 5)", "",
            "Non-gating diagnostic only (`gating = false`; never counts as window truth).", "",
            f"Note on `approx_hjd_offset_only`: {APPROX_HJD_DISCLOSURE}", "",
            "| Column | Type | Nullable | Unit | Description |", "| :--- | :--- | :--- | :--- | :--- |"]
    return "\n".join(head + [f"| `{n}` | `{t}` | `{nu}` | `{u}` | {d} |" for n, t, nu, u, d in COLUMNS]) + "\n"


def _check_cycle_bounds(row: dict, has_win: bool, sid: int) -> None:
    cmin, cmax = row.get("valid_cycle_min"), row.get("valid_cycle_max")
    if (cmin is not None or cmax is not None) and (not has_win or type(cmin) is not int or type(cmax) is not int or cmin > cmax):
        raise ValueError(f"Malformed valid_cycle bounds ({cmin!r}, {cmax!r}) for source {sid}")

def _resolve_reference_time(row: dict, sid: int) -> tuple[float | None, str | None, bool, str | None]:
    meta = truth.truth_metadata(row)
    cat, ref, period = meta["truth_catalogue"], row["reference"], row["period_days"]
    is_presence_only = (cat == "kepler") or (cat == "ztf" and ref != truth.ZTF_WIDTH_REFERENCE)
    if not (finite(period) and period > 0):
        if is_presence_only:
            truth.literature_window_policy(row, g_mag=row.get("gaia_g_mag"))
        else:
            _check_cycle_bounds(row, True, sid)
        return None, None, False, "missing_period"
    if not is_presence_only and not finite(row.get("primary_time_gaia")):
        if cat == "ztf" and meta["truth_type"] != "EA":
            raise ValueError(f"{truth.ZTF_WIDTH_REFERENCE} requires truth_type 'EA' for source {sid}")
        _check_cycle_bounds(row, True, sid)
        return None, None, False, "missing_reference_time"
    # g_mag is the source's Gaia G from the literature row (truth.select sets gaia_g_mag from GaiaSource
    # phot_g_mean_mag); a missing value stays None so ZTF width rows fail closed (rule 16).
    _, has_win = truth.literature_window_policy(row, g_mag=row.get("gaia_g_mag"))
    if has_win:
        return float(row["primary_time_gaia"]), "primary_time_gaia", True, None
    orig, tsys, off = row.get("original_epoch"), row.get("original_time_system"), row.get("original_epoch_offset_jd")
    if not (finite(orig) and finite(off) and isinstance(tsys, str) and tsys.strip()):
        return None, None, False, "missing_reference_time"
    if tsys in ("BJD(TDB)", "BJD(TCB)"):
        return float(gaia_time(orig, tsys, off)), "converted_bjd_epoch", False, None
    if tsys == "HJD(unknown)":
        return float((orig + off) - GAIA_OFFSET_JD), "approx_hjd_offset_only", False, None
    raise ValueError(f"Unsupported original_time_system {tsys!r} for source {sid}")

def _read_literature_rows(path: Path) -> list[dict]:
    _require_regular(path, "Literature Parquet")
    with pq.ParquetFile(path) as pf:
        names = set(pf.schema_arrow.names)
        cat_col = "truth_catalogue" if "truth_catalogue" in names else ("catalogue" if "catalogue" in names else None)
        if (set(LIT_REQUIRED) - names) or cat_col is None or pf.schema_arrow.field("source_id").type != pa.int64():
            raise ValueError("Invalid literature Parquet schema: missing required columns or non-int64 source_id")
        wanted = [c for c in ("source_id", "period_days", "reference", cat_col, "truth_type",
                              "primary_time_gaia", "duration_days", "width_phase", "timing_bound_days",
                              "gaia_g_mag", "ztf_rmag", "original_epoch", "original_time_system", "original_epoch_offset_jd",
                              "valid_cycle_min", "valid_cycle_max") if c in names]
        rows = pf.read(columns=wanted).to_pylist()
    seen, parsed = set(), []
    for row in rows:
        sid = inputs.checked_id(row["source_id"])
        if sid in seen:
            raise ValueError(f"Duplicate source_id {sid} in literature Parquet")
        seen.add(sid)
        cat, ref, period = row[cat_col], row["reference"], row["period_days"]
        if cat not in adapters.PRODUCTION_CATALOGUES_D11B or not isinstance(ref, str) or not ref.strip():
            raise ValueError(f"Invalid truth_catalogue/reference ({cat!r}, {ref!r}) for source {sid}")
        ref_clean = ref.strip()
        t_ref, basis, has_win, row_status = _resolve_reference_time({**row, "reference": ref_clean}, sid)
        cmin, cmax = (row.get("valid_cycle_min"), row.get("valid_cycle_max")) if has_win else (None, None)
        parsed.append(dict(
            source_id=sid, truth_catalogue=cat, period_source=f"{cat}:{ref_clean}",
            period_days=None if row_status == "missing_period" else float(period),
            reference_time_gaia=t_ref, reference_time_basis=basis, has_predicted_window=has_win,
            duration_days=float(row["duration_days"]) if has_win else None,
            valid_cycle_min=cmin, valid_cycle_max=cmax, row_status=row_status,
        ))
    return sorted(parsed, key=lambda r: r["source_id"])


def _expand_phot_paths(paths: list[Path]) -> list[Path]:
    files: list[Path] = []
    for item in paths:
        if item.is_symlink():
            raise ValueError(f"Photometry path must not be a symlink: {item}")
        if item.is_dir():
            found = sorted(p for p in item.rglob("*.parquet") if p.is_file() and not p.is_symlink())
            if not found:
                raise ValueError(f"No Parquet files found under photometry directory: {item}")
            files.extend(found)
        else:
            files.append(_require_regular(item, "EpochPhotometry Parquet"))
    if not files:
        raise ValueError("At least one EpochPhotometry Parquet path is required")
    return files

def _read_valid_epochs(phot_files: list[Path], source_ids: set[int]) -> dict[int, list[tuple[int, float, float]]]:
    epochs: dict[int, list[tuple[int, float, float]]] = defaultdict(list)
    if not source_ids:
        return epochs
    id_array, seen_pairs = pa.array(sorted(source_ids), type=pa.int64()), set()
    for path in phot_files:
        with pq.ParquetFile(path) as pf:
            schema = pf.schema_arrow
            if set(PHOT_COLUMNS) - set(schema.names) or any(schema.field(c).type != pa.int64() for c in ("source_id", "transit_id")):
                raise ValueError(f"{path.name}: missing EpochPhotometry columns or non-int64 IDs")
            for batch in pf.iter_batches(columns=list(PHOT_COLUMNS)):
                flt = batch.filter(pc.is_in(batch["source_id"], value_set=id_array, skip_nulls=True))
                for sid, tid, t, flux, err in zip(*(flt[c].to_pylist() for c in PHOT_COLUMNS), strict=True):
                    key = (inputs.checked_id(sid), inputs.checked_id(tid))
                    if key in seen_pairs:
                        raise ValueError(f"Duplicate (source_id, transit_id)={key} in {path.name}")
                    seen_pairs.add(key)
                    if events.valid_g(t, flux, err):
                        epochs[key[0]].append((key[1], float(t), float(flux)))
    return epochs

def abbe_fold_statistic(times: np.ndarray, fluxes: np.ndarray, transit_ids: np.ndarray, t_ref: float, period: float) -> tuple[float | None, str]:
    """Circular phase-sorted Abbe smoothness ratio at fixed (t_ref, period)."""
    if len(times) == 0:
        return None, "no_valid_epochs"
    if len(times) < MIN_FOLD_STAT_EPOCHS:
        return None, "too_few_epochs"
    f = fluxes[np.lexsort((transit_ids, ((times - t_ref) / period) % 1.0))]
    denom = float(2.0 * np.sum((f - float(np.mean(f))) ** 2))
    if not math.isfinite(denom) or denom <= 0.0:
        return None, "zero_flux_variance"
    diffs = np.diff(f, append=f[0])
    val = float(np.sum(diffs * diffs) / denom)
    return (val, "ok") if math.isfinite(val) else (None, "zero_flux_variance")

def _count_in_primary_window(times: np.ndarray, t_ref: float, period: float, duration: float, cmin: int | None, cmax: int | None) -> int:
    if len(times) == 0:
        return 0
    cycles = np.rint((times - t_ref) / period).astype(np.int64)
    mask = np.abs(times - (t_ref + cycles * period)) <= (duration / 2.0)
    return int(np.sum(mask & (cycles >= cmin) & (cycles <= cmax) if cmin is not None else mask))

def _atomic_create(target: Path, payload: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: target
    with tempfile.NamedTemporaryFile(dir=target.parent, prefix=f".{target.name}.") as tmp:
        Path(tmp.name).write_bytes(payload)
        os.link(tmp.name, target)


def run_phase_fold_diagnostic(
    literature_parquet: Path, phot_paths: list[Path], out_parquet: Path, *,
    out_summary_json: Path | None = None, out_columns_md: Path | None = None, code_sha: str | None = None,
) -> dict:
    """Fold Gaia G epochs on literature periods and write create-only non-gating diagnostic outputs."""
    summary_path = Path(f"{out_parquet}.summary.json") if out_summary_json is None else out_summary_json
    columns_path = Path(f"{out_parquet}.columns.md") if out_columns_md is None else out_columns_md
    for target in (out_parquet, summary_path, columns_path):
        if target.exists() or target.is_symlink():
            raise FileExistsError(f"Create-only diagnostic output already exists: {target}")
    lit_rows, phot_files = _read_literature_rows(literature_parquet), _expand_phot_paths(phot_paths)
    epochs_by_sid, sha_code = _read_valid_epochs(phot_files, {r["source_id"] for r in lit_rows}), resolve_code_sha(code_sha)
    diag_rows = []
    for r in lit_rows:
        pts = epochs_by_sid.get(r["source_id"], ())
        tids, times, fluxes = (np.array([p[i] for p in pts], dtype=dt) for i, dt in ((0, np.int64), (1, np.float64), (2, np.float64)))
        if r["row_status"] is not None:
            stat_val, status, n_win = None, r["row_status"], None
        else:
            stat_val, status = abbe_fold_statistic(times, fluxes, tids, r["reference_time_gaia"], r["period_days"])
            n_win = (_count_in_primary_window(times, r["reference_time_gaia"], r["period_days"], r["duration_days"],
                                              r["valid_cycle_min"], r["valid_cycle_max"]) if r["has_predicted_window"] else None)
        diag_rows.append(dict(
            source_id=r["source_id"], truth_catalogue=r["truth_catalogue"], period_source=r["period_source"],
            period_days=r["period_days"], reference_time_gaia=r["reference_time_gaia"], reference_time_basis=r["reference_time_basis"],
            has_predicted_window=r["has_predicted_window"], n_epochs=len(pts), n_in_primary_window=n_win,
            abbe_fold_stat=stat_val, diagnostic_status=status, gating=False))
    meta = dict(amendment=AMENDMENT, amendment_point=AMENDMENT_POINT, gating=False,
                counts_as_window_truth=COUNTS_AS_WINDOW_TRUTH, code_sha=sha_code, fold_statistic=FOLD_STATISTIC_INFO)
    table = pa.Table.from_pylist(diag_rows, schema=SCHEMA).replace_schema_metadata({**(SCHEMA.metadata or {}), DIAG_META_KEY: json_bytes(meta)})
    out_parquet.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: out_parquet
    with tempfile.TemporaryDirectory(dir=out_parquet.parent, prefix=".phase-fold-") as work:
        staged = Path(work) / out_parquet.name
        pq.write_table(table, staged)
        os.link(staged, out_parquet)
    _atomic_create(columns_path, column_description_markdown().encode("utf-8"))
    by_src = {}
    for psrc in sorted({r["period_source"] for r in diag_rows}):
        grp = [r for r in diag_rows if r["period_source"] == psrc]
        stats = [r["abbe_fold_stat"] for r in grp if r["abbe_fold_stat"] is not None]
        wins = [r["n_in_primary_window"] for r in grp if r["n_in_primary_window"] is not None]
        by_src[psrc] = dict(
            n_sources=len(grp), with_valid_epochs=sum(r["n_epochs"] > 0 for r in grp), with_predicted_window=len(wins),
            with_epochs_in_primary_window=sum(w > 0 for w in wins), with_fold_stat=len(stats),
            median_n_epochs=float(median(r["n_epochs"] for r in grp)),
            median_n_in_primary_window=float(median(wins)) if wins else None,
            median_abbe_fold_stat=float(median(stats)) if stats else None)
    summary = dict(
        version=1, **meta, ztf_purity_disclosure=adapters.ztf_purity_disclosure(),
        approx_hjd_disclosure=APPROX_HJD_DISCLOSURE,
        inputs=dict(literature=_file_digest(literature_parquet), epoch_photometry=[_file_digest(p) for p in phot_files]),
        outputs=dict(diagnostic_parquet=_file_digest(out_parquet), columns_markdown=_file_digest(columns_path)),
        counts=dict(
            literature_rows=len(diag_rows), with_valid_epochs=sum(r["n_epochs"] > 0 for r in diag_rows),
            without_valid_epochs=sum(r["n_epochs"] == 0 for r in diag_rows), with_predicted_window=sum(r["has_predicted_window"] for r in diag_rows),
            with_epochs_in_primary_window=sum((r["n_in_primary_window"] or 0) > 0 for r in diag_rows),
            with_fold_stat=sum(r["abbe_fold_stat"] is not None for r in diag_rows),
            by_status=dict(sorted(Counter(r["diagnostic_status"] for r in diag_rows).items())),
            by_reference_time_basis=dict(sorted(Counter(r["reference_time_basis"] or "missing" for r in diag_rows).items())),
            by_period_source=by_src),
        columns=[dict(name=n, type=str(t), nullable=nu, unit=u, description=d) for n, t, nu, u, d in COLUMNS])
    _atomic_create(summary_path, json_bytes(summary))
    return summary

def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    for opt, kw in (("--literature", dict(type=Path, required=True)), ("--phot", dict(type=Path, nargs="+", required=True)),
                    ("--out", dict(type=Path, required=True)), ("--summary-out", dict(type=Path)),
                    ("--columns-out", dict(type=Path)), ("--code-sha", {})):
        p.add_argument(opt, **kw)
    a = p.parse_args(argv)
    try:
        s = run_phase_fold_diagnostic(a.literature, a.phot, a.out, out_summary_json=a.summary_out, out_columns_md=a.columns_out, code_sha=a.code_sha)
    except (OSError, ValueError, FileExistsError, pa.ArrowException) as exc:
        p.exit(2, f"{exc}\n")
    print(json.dumps(s, sort_keys=True))
    return 0
