"""Measure Gaia DR4 SsoObservation epoch coverage and ecliptic latitude bands for Test 3.

Read-only measurement over verified bucket copies (or local copies staged under /work/tmp).
Never writes to the bucket, never makes external network calls, and never emits Gaia
source IDs, transit IDs, coordinates, or object names in its aggregate JSON output.
"""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.measure_horizons_need import main

    raise SystemExit(main())

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import json
import math
from pathlib import Path

from astropy.time import Time
from astropy.utils import iers
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import config as cfg
from cat1 import fetch_bucket as bucket
from cat1 import fetch_esa_full as full
from cat1 import fetch_routed as routed
from cat1 import moving_objects as mo


# Reporting bins only, chosen before seeing the data (task horimeas1 prompt); no threshold.
# No external literature source prescribing these reporting edges (checked 2026-12-08);
# non-decision descriptive reporting bins only (AGENTS rule 28).
BETA_EDGES_DEG = (5.0, 10.0, 20.0, 30.0)
BETA_BANDS = ("0-5", "5-10", "10-20", "20-30", ">30")
BETA_BANDS_WITH_MISSING = (*BETA_BANDS, "MISSING_COORD")
COVERAGE_STATES = (
    "INSIDE_SPAN_COVERED",
    "INSIDE_SPAN_IN_GAP_GT_0.25D",
    "OUTSIDE_BEFORE",
    "OUTSIDE_AFTER",
    "MISSING_EPOCH",
)
SPAN_STATES = ("INSIDE_SPAN", "OUTSIDE_SPAN", "MISSING_EPOCH")


def sha256_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def tcb_to_tdb_j2010(epoch_tcb: np.ndarray) -> np.ndarray:
    """Convert Gaia-centric TCB (JD - 2455197.5) to TDB via IAU 2006 B3 (same as sso_tdb_state)."""
    t = np.asarray(epoch_tcb, dtype=np.float64)
    return t - mo.TCB_LB * (t + (mo.GAIA_JD_ZERO - mo.TCB_T0_JD)) + mo.TDB0_D


def ecliptic_latitude_deg(ra_deg: float | None, dec_deg: float | None) -> float | None:
    """Compute J2000 ecliptic latitude beta (deg) using cat1.moving_objects.OBLIQUITY."""
    if ra_deg is None and dec_deg is None:
        return None
    if not mo.valid_coords(ra_deg, dec_deg):
        raise ValueError(f"Invalid ICRS coordinates: ra={ra_deg!r}, dec={dec_deg!r}")
    a = math.radians(float(ra_deg))
    d = math.radians(float(dec_deg))
    eps = float(mo.OBLIQUITY)
    sin_beta = math.sin(d) * math.cos(eps) - math.cos(d) * math.sin(a) * math.sin(eps)
    return math.degrees(math.asin(max(-1.0, min(1.0, sin_beta))))


def beta_band(abs_beta_deg: float | None) -> str:
    """Assign |beta| (deg) to a non-decision reporting band (0-5, 5-10, 10-20, 20-30, >30)."""
    if abs_beta_deg is None:
        return "MISSING_COORD"
    if not math.isfinite(abs_beta_deg) or abs_beta_deg < 0.0:
        raise ValueError(f"Invalid |beta| value: {abs_beta_deg!r}")
    for edge, label in zip(BETA_EDGES_DEG, BETA_BANDS[:-1], strict=True):
        if abs_beta_deg < edge:
            return label
    return BETA_BANDS[-1]


def measure_sso_coverage_from_arrays(
    epoch_arrays: list[np.ndarray],
    *,
    max_gap_tdb_d: float = mo.GAIA_SSO_MAX_GAP_D,
) -> dict:
    """Measure exact min/max epoch and internal > max_gap_tdb_d gaps from SsoObservation epochs."""
    if not epoch_arrays:
        raise ValueError("SsoObservation epoch input is empty")
    total_rows = 0
    unique_chunks = []
    for arr in epoch_arrays:
        values = np.asarray(arr, dtype=np.float64)
        if values.ndim != 1 or len(values) == 0:
            raise ValueError("Empty or non-1D SsoObservation epoch array")
        if not np.isfinite(values).all():
            raise ValueError("Nonfinite SsoObservation epoch value")
        total_rows += int(len(values))
        unique_chunks.append(np.unique(values))
    all_unique = np.unique(np.concatenate(unique_chunks))
    if len(all_unique) < 2:
        raise ValueError("Need at least two distinct SsoObservation epochs")
    tdb_j2010 = tcb_to_tdb_j2010(all_unique)
    diffs = np.diff(tdb_j2010)
    gap_indices = np.flatnonzero(diffs > max_gap_tdb_d)
    gaps = [
        dict(
            left_tcb=float(all_unique[i]),
            right_tcb=float(all_unique[i + 1]),
            left_tdb=float(tdb_j2010[i]),
            right_tdb=float(tdb_j2010[i + 1]),
            width_tdb_d=float(diffs[i]),
        )
        for i in gap_indices
    ]
    min_tcb = float(all_unique[0])
    max_tcb = float(all_unique[-1])
    with iers.conf.set_temp("auto_download", False):
        min_utc = Time(mo.GAIA_JD_ZERO, min_tcb, format="jd", scale="tcb").utc.iso
        max_utc = Time(mo.GAIA_JD_ZERO, max_tcb, format="jd", scale="tcb").utc.iso
    return dict(
        total_rows=total_rows,
        total_nulls=0,
        total_nonfinite=0,
        n_unique_epochs=int(len(all_unique)),
        min_epoch_tcb_j2010=min_tcb,
        max_epoch_tcb_j2010=max_tcb,
        min_epoch_tdb_j2010=float(tdb_j2010[0]),
        max_epoch_tdb_j2010=float(tdb_j2010[-1]),
        min_epoch_utc=min_utc,
        max_epoch_utc=max_utc,
        span_tdb_d=float(tdb_j2010[-1] - tdb_j2010[0]),
        max_gap_limit_tdb_d=float(max_gap_tdb_d),
        n_gaps_over_limit=len(gaps),
        total_gap_duration_tdb_d=float(sum(g["width_tdb_d"] for g in gaps)),
        max_gap_tdb_d=float(diffs.max()),
        gaps=gaps,
    )


def measure_sso_coverage_gcs(*, store=None, workers: int = 16) -> dict:
    """Verify the pinned 80-file SsoObservation staging copy and measure its epoch coverage."""
    if workers < 1:
        raise ValueError("workers must be positive")
    root_store = bucket.GCS() if store is None else store
    product = full.PRODUCTS["SsoObservation"]
    indexes, index_digest = routed.sso_snapshot(root_store, product)
    inventory = routed.sso_inventory(indexes, product)
    paths = sorted(inventory)

    def read_one(path: str):
        local_store = bucket.GCS() if store is None else store
        file_info = inventory[path]
        receipt = routed.sso_staged_receipt(local_store, path, file_info)
        verified = bucket.Verified(
            path=path,
            generation=receipt["generation"],
            md5=file_info.md5,
            size=file_info.size,
        )
        stream = bucket.Ranges(local_store, verified)
        parquet = pq.ParquetFile(stream)
        schema = parquet.schema_arrow
        if schema.names.count("epoch") != 1 or schema.field("epoch").type != pa.float64():
            raise ValueError(f"Expected unique float64 epoch column in {path}")
        table = parquet.read(columns=["epoch"])
        col = table["epoch"]
        if col.null_count != 0:
            raise ValueError(f"Null epoch values in {path}: {col.null_count}")
        arr = col.to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
        if len(arr) != parquet.metadata.num_rows or not np.isfinite(arr).all():
            raise ValueError(f"Incomplete or nonfinite epochs in {path}")
        uniq = np.unique(arr)
        meta = dict(
            path=path,
            generation=receipt["generation"],
            size=file_info.size,
            md5=file_info.md5,
            sha256=receipt["sha256"],
            rows=int(len(arr)),
            min_epoch=float(uniq[0]),
            max_epoch=float(uniq[-1]),
        )
        return meta, uniq

    if workers == 1 or store is not None:
        items = [read_one(p) for p in paths]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            items = list(pool.map(read_one, paths))

    file_records = [meta for meta, _ in items]
    unique_chunks = [uniq for _, uniq in items]
    summary = measure_sso_coverage_from_arrays(unique_chunks)
    summary["total_rows"] = sum(item["rows"] for item in file_records)
    summary.update(
        staging_prefix=product.staging,
        index_receipt_sha256=index_digest,
        n_files=len(file_records),
        files=file_records,
    )
    return summary


def _gap_bounds(coverage: dict, scale: str = "tcb") -> tuple[float, float, np.ndarray, np.ndarray]:
    if scale == "tcb":
        lo = float(coverage["min_epoch_tcb_j2010"])
        hi = float(coverage["max_epoch_tcb_j2010"])
        lefts = np.array([g["left_tcb"] for g in coverage["gaps"]], dtype=np.float64)
        rights = np.array([g["right_tcb"] for g in coverage["gaps"]], dtype=np.float64)
        return lo, hi, lefts, rights
    if scale == "tdb":
        lo = float(coverage["min_epoch_tdb_j2010"])
        hi = float(coverage["max_epoch_tdb_j2010"])
        lefts = np.array([g["left_tdb"] for g in coverage["gaps"]], dtype=np.float64)
        rights = np.array([g["right_tdb"] for g in coverage["gaps"]], dtype=np.float64)
        return lo, hi, lefts, rights
    raise ValueError(f"Unsupported epoch scale: {scale!r}")


def classify_epoch_coverage(epoch: float | None, coverage: dict, *, scale: str = "tcb") -> str:
    """Classify one event epoch against measured SsoObservation span and >0.25 TDB day gaps."""
    if epoch is None or not math.isfinite(epoch):
        return "MISSING_EPOCH"
    lo, hi, lefts, rights = _gap_bounds(coverage, scale=scale)
    if epoch < lo:
        return "OUTSIDE_BEFORE"
    if epoch > hi:
        return "OUTSIDE_AFTER"
    if len(lefts):
        idx = int(np.searchsorted(lefts, epoch, side="right")) - 1
        if idx >= 0 and lefts[idx] < epoch < rights[idx]:
            return "INSIDE_SPAN_IN_GAP_GT_0.25D"
    return "INSIDE_SPAN_COVERED"


def span_bucket(coverage_state: str) -> str:
    if coverage_state in ("INSIDE_SPAN_COVERED", "INSIDE_SPAN_IN_GAP_GT_0.25D"):
        return "INSIDE_SPAN"
    if coverage_state in ("OUTSIDE_BEFORE", "OUTSIDE_AFTER"):
        return "OUTSIDE_SPAN"
    if coverage_state == "MISSING_EPOCH":
        return "MISSING_EPOCH"
    raise ValueError(f"Unknown coverage state: {coverage_state!r}")


def _require_int64_sid(value) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, np.integer)):
        raise ValueError(f"Expected int64 source_id, got {type(value).__name__}")
    sid = int(value)
    if sid <= 0:
        raise ValueError(f"Non-positive source_id: {sid}")
    return sid


def _finite_or_none(value) -> float | None:
    if value is None:
        return None
    val = float(value)
    return val if math.isfinite(val) else None


def _ordered_counts(counter: Counter, keys: tuple[str, ...]) -> dict[str, int]:
    out = {k: int(counter.get(k, 0)) for k in keys}
    for k in sorted(counter):
        if k not in out:
            out[k] = int(counter[k])
    return out


def _cross_table_rows(counter: Counter) -> list[dict]:
    rows = []
    for (cov_state, band, t3_state), count in sorted(counter.items()):
        rows.append(
            dict(
                coverage_state=cov_state,
                span_state=span_bucket(cov_state),
                beta_band=band,
                test3_state=t3_state,
                count=int(count),
            )
        )
    return rows


def load_runlist(path: Path) -> tuple[dict[int, dict], int]:
    """Load deduplicated 46,337-source run list with fail-closed coordinate and flag checks."""
    required = ("source_id", "in_fixed", "in_v21", "in_v1_delta", "ra", "dec", "esa_ra", "esa_dec")
    schema = pq.read_schema(path)
    missing = [name for name in required if name not in schema.names]
    if missing:
        raise ValueError(f"{path}: missing required runlist columns {missing}")
    if schema.field("source_id").type != pa.int64():
        raise ValueError(f"{path}: source_id must be int64")
    rows = pq.read_table(path, columns=list(required)).to_pylist()
    by_sid: dict[int, dict] = {}
    for row in rows:
        sid = _require_int64_sid(row["source_id"])
        flags = (bool(row["in_fixed"]), bool(row["in_v21"]), bool(row["in_v1_delta"]))
        esa_ra, esa_dec = _finite_or_none(row["esa_ra"]), _finite_or_none(row["esa_dec"])
        ra, dec = _finite_or_none(row["ra"]), _finite_or_none(row["dec"])
        if esa_ra is not None and esa_dec is not None:
            coord = (esa_ra, esa_dec)
        elif ra is not None and dec is not None:
            coord = (ra, dec)
        else:
            coord = (None, None)
        if coord != (None, None) and not mo.valid_coords(*coord):
            raise ValueError(f"{path}: invalid coordinates for a runlist row")
        if sid in by_sid:
            if by_sid[sid]["flags"] != flags:
                raise ValueError(f"{path}: conflicting cohort flags across duplicate source_id rows")
            if by_sid[sid]["coord"] == (None, None) and coord != (None, None):
                by_sid[sid]["coord"] = coord
        else:
            by_sid[sid] = dict(flags=flags, coord=coord)
    return by_sid, len(rows)


def load_all57k_events(path: Path, runlist_sids: set[int]) -> list[dict]:
    """Load candidate events in all57k_targets.parquet belonging to runlist_sids."""
    required = ("source_id", "event_id", "t_start_gaia", "t_peak_gaia", "t_end_gaia", "ra", "dec")
    schema = pq.read_schema(path)
    missing = [name for name in required if name not in schema.names]
    if missing:
        raise ValueError(f"{path}: missing required columns {missing}")
    if schema.field("source_id").type != pa.int64():
        raise ValueError(f"{path}: source_id must be int64")
    rows = pq.read_table(path, columns=list(required)).to_pylist()
    selected = []
    seen = set()
    for row in rows:
        sid = _require_int64_sid(row["source_id"])
        if sid not in runlist_sids:
            continue
        key = (sid, row["event_id"])
        if row["event_id"] is None or key in seen:
            raise ValueError(f"{path}: missing or duplicate (source_id, event_id)")
        seen.add(key)
        selected.append(row)
    return selected


def measure_release_scope(
    runlist_by_sid: dict[int, dict],
    all57k_events: list[dict],
    coverage: dict,
    *,
    rehearsal_test3_by_sid: dict[int, tuple[str, str]] | None = None,
    subset_sids: set[int] | None = None,
    scope_label: str = "release_46337",
) -> dict:
    """Measure coverage, |beta| bands, Test 3 state, and cross-table for a runlist event scope."""
    allowed_sids = set(runlist_by_sid) if subset_sids is None else (set(runlist_by_sid) & subset_sids)
    events = [row for row in all57k_events if row["source_id"] in allowed_sids]
    sids_in_events = {row["source_id"] for row in events}
    absent_sids = sorted(allowed_sids - sids_in_events)

    beta_by_sid = {}
    for sid in allowed_sids:
        ra, dec = runlist_by_sid[sid]["coord"]
        b = ecliptic_latitude_deg(ra, dec)
        beta_by_sid[sid] = None if b is None else abs(b)

    peak_cov_counts = Counter()
    span_counts = Counter()
    window_start_counts = Counter()
    window_end_counts = Counter()
    beta_counts = Counter()
    t3_counts = Counter()
    cross_counts = Counter()
    source_beta_counts = Counter()

    for sid in allowed_sids:
        source_beta_counts[beta_band(beta_by_sid[sid])] += 1

    def t3_state_for_sid(sid: int) -> str:
        in_fixed = runlist_by_sid[sid]["flags"][0]
        if rehearsal_test3_by_sid is not None and sid in rehearsal_test3_by_sid:
            result, _ = rehearsal_test3_by_sid[sid]
            return f"REHEARSAL2C_{result}"
        return "NOT_RUN_FIXED" if in_fixed else "NOT_RUN_NON_FIXED"

    for row in events:
        sid = row["source_id"]
        t_peak = _finite_or_none(row["t_peak_gaia"])
        t_start = _finite_or_none(row["t_start_gaia"])
        t_end = _finite_or_none(row["t_end_gaia"])
        cov = classify_epoch_coverage(t_peak, coverage, scale="tcb")
        band = beta_band(beta_by_sid[sid])
        t3_state = t3_state_for_sid(sid)
        peak_cov_counts[cov] += 1
        span_counts[span_bucket(cov)] += 1
        window_start_counts[classify_epoch_coverage(t_start, coverage, scale="tcb")] += 1
        window_end_counts[classify_epoch_coverage(t_end, coverage, scale="tcb")] += 1
        beta_counts[band] += 1
        t3_counts[t3_state] += 1
        cross_counts[(cov, band, t3_state)] += 1

    for sid in absent_sids:
        cov = "MISSING_EPOCH"
        band = beta_band(beta_by_sid[sid])
        t3_state = t3_state_for_sid(sid)
        peak_cov_counts[cov] += 1
        span_counts[span_bucket(cov)] += 1
        window_start_counts[cov] += 1
        window_end_counts[cov] += 1
        beta_counts[band] += 1
        t3_counts[t3_state] += 1
        cross_counts[(cov, band, t3_state)] += 1

    n_events_total = len(events) + len(absent_sids)
    n_events_with_peak = n_events_total - peak_cov_counts["MISSING_EPOCH"]
    return dict(
        scope=scope_label,
        n_unique_sources=len(allowed_sids),
        n_all57k_events=len(events),
        n_sources_absent_from_all57k=len(absent_sids),
        n_event_slots_total=n_events_total,
        n_events_with_finite_t_peak=n_events_with_peak,
        beta_bins_label="reporting bins only, chosen before seeing the data, no threshold",
        peak_epoch_coverage=_ordered_counts(peak_cov_counts, COVERAGE_STATES),
        peak_epoch_span=_ordered_counts(span_counts, SPAN_STATES),
        window_start_coverage=_ordered_counts(window_start_counts, COVERAGE_STATES),
        window_end_coverage=_ordered_counts(window_end_counts, COVERAGE_STATES),
        event_beta_bands=_ordered_counts(beta_counts, BETA_BANDS_WITH_MISSING),
        source_beta_bands=_ordered_counts(source_beta_counts, BETA_BANDS_WITH_MISSING),
        test3_states=dict(sorted(t3_counts.items())),
        cross_table=_cross_table_rows(cross_counts),
    )


def _short_moving_reason(reason: str | None) -> str:
    if not reason:
        return "NONE"
    if "MISSING_MARKED_DIRECTION_OR_TIME" in reason:
        return "NOT_TESTABLE:MISSING_MARKED_DIRECTION_OR_TIME"
    if "Gaia trajectory coverage gap" in reason:
        return "NOT_TESTABLE:GAIA_TRAJECTORY_UNAVAILABLE_HORIZONS_CLOSED"
    if "GAIA_SSO_TRAJECTORY_UNAVAILABLE" in reason:
        return "NOT_TESTABLE:GAIA_SSO_TRAJECTORY_UNAVAILABLE"
    if "No valid transits were marked" in reason:
        return "NOT_TESTABLE:NO_VALID_MARKED_TRANSITS"
    return f"NOT_TESTABLE:{reason}"


def measure_rehearsal2c(
    marked_path: Path,
    moving_path: Path,
    tests_path: Path,
    esa_source_path: Path,
    coverage: dict,
) -> tuple[dict, dict[int, tuple[str, str]]]:
    """Measure real rehearsal2c Test 3 outputs at both marked-transit and source grain."""
    marks = pq.read_table(marked_path, columns=["source_id", "transit_id", "g_time", "ra", "dec", "position_reason"]).to_pylist()
    # Explicit exemption (r444 L2): exempt from load_moving_results because this read-only diagnostic
    # inspects historical pre-SPICE rehearsal2c extracts (no in_sso_observation_gap/reception_mjd_tdb)
    # and never writes release tables, tiers, or artefact tests.
    moving = pq.read_table(moving_path, columns=["source_id", "transit_id", "test", "reason", "sso_transit_match"]).to_pylist()
    tests = pq.read_table(tests_path, columns=["source_id", "test_name", "result", "reason"]).to_pylist()
    esa_src = pq.read_table(esa_source_path, columns=["source_id", "ra", "dec"]).to_pylist()

    source_coord = {}
    for row in esa_src:
        sid = _require_int64_sid(row["source_id"])
        source_coord[sid] = (_finite_or_none(row["ra"]), _finite_or_none(row["dec"]))

    moving_by_key = {}
    for row in moving:
        key = (_require_int64_sid(row["source_id"]), _require_int64_sid(row["transit_id"]))
        if key in moving_by_key:
            raise ValueError(f"{moving_path}: duplicate (source_id, transit_id)")
        moving_by_key[key] = row

    if len(marks) != len(moving_by_key):
        raise ValueError(f"marked ({len(marks)}) and moving ({len(moving_by_key)}) row count mismatch")

    transit_cov_counts = Counter()
    transit_span_counts = Counter()
    transit_beta_counts = Counter()
    transit_t3_counts = Counter()
    transit_raw_reason_counts = Counter()
    transit_cross_counts = Counter()
    sso_match_counts = Counter()
    marks_by_sid: dict[int, list[str]] = {}

    for row in marks:
        sid = _require_int64_sid(row["source_id"])
        tid = _require_int64_sid(row["transit_id"])
        if (sid, tid) not in moving_by_key:
            raise ValueError("marked transit missing from moving.parquet")
        m_row = moving_by_key[(sid, tid)]
        g_time = _finite_or_none(row["g_time"])
        cov = classify_epoch_coverage(g_time, coverage, scale="tcb")
        ra, dec = source_coord.get(sid, (None, None))
        b = ecliptic_latitude_deg(ra, dec)
        band = beta_band(None if b is None else abs(b))
        t3_result = m_row["test"]
        t3_short = _short_moving_reason(m_row["reason"]) if t3_result == cfg.NOT_TESTABLE else str(t3_result)
        transit_cov_counts[cov] += 1
        transit_span_counts[span_bucket(cov)] += 1
        transit_beta_counts[band] += 1
        transit_t3_counts[t3_short] += 1
        transit_raw_reason_counts[f"{t3_result} | {m_row['reason']}"] += 1
        transit_cross_counts[(cov, band, t3_short)] += 1
        sso_match_counts[str(m_row["sso_transit_match"])] += 1
        marks_by_sid.setdefault(sid, []).append(cov)

    t3_rows = [row for row in tests if row["test_name"] == "moving_object"]
    t3_by_sid: dict[int, tuple[str, str]] = {}
    for row in t3_rows:
        sid = _require_int64_sid(row["source_id"])
        if sid in t3_by_sid:
            raise ValueError(f"{tests_path}: duplicate moving_object row for source")
        t3_by_sid[sid] = (str(row["result"]), str(row["reason"]))

    source_cov_counts = Counter()
    source_span_counts = Counter()
    source_beta_counts = Counter()
    source_t3_counts = Counter()
    source_raw_reason_counts = Counter()
    source_cross_counts = Counter()

    for sid, (result, reason) in t3_by_sid.items():
        states = marks_by_sid.get(sid, [])
        if not states:
            cov = "MISSING_EPOCH"
            sp = "MISSING_EPOCH"
        else:
            st_set = set(states)
            if "OUTSIDE_BEFORE" in st_set or "OUTSIDE_AFTER" in st_set:
                cov = "OUTSIDE_AFTER" if "OUTSIDE_AFTER" in st_set else "OUTSIDE_BEFORE"
                sp = "OUTSIDE_SPAN"
            elif st_set == {"INSIDE_SPAN_IN_GAP_GT_0.25D"}:
                cov = "ALL_MARKS_IN_GAP_GT_0.25D"
                sp = "INSIDE_SPAN"
            elif "INSIDE_SPAN_IN_GAP_GT_0.25D" in st_set:
                cov = "SOME_MARKS_IN_GAP_GT_0.25D"
                sp = "INSIDE_SPAN"
            else:
                cov = "INSIDE_SPAN_COVERED"
                sp = "INSIDE_SPAN"
        ra, dec = source_coord.get(sid, (None, None))
        b = ecliptic_latitude_deg(ra, dec)
        band = beta_band(None if b is None else abs(b))
        t3_short = _short_moving_reason(reason) if result == cfg.NOT_TESTABLE else result
        source_cov_counts[cov] += 1
        source_span_counts[sp] += 1
        source_beta_counts[band] += 1
        source_t3_counts[t3_short] += 1
        source_raw_reason_counts[f"{result} | {reason}"] += 1
        source_cross_counts[(cov, band, t3_short)] += 1

    def _source_cross_rows(counter: Counter) -> list[dict]:
        rows = []
        for (cov, band, t3_state), count in sorted(counter.items()):
            sp = "MISSING_EPOCH" if cov == "MISSING_EPOCH" else (
                "OUTSIDE_SPAN" if cov.startswith("OUTSIDE") else "INSIDE_SPAN"
            )
            rows.append(dict(coverage_state=cov, span_state=sp, beta_band=band, test3_state=t3_state, count=int(count)))
        return rows

    report = dict(
        beta_bins_label="reporting bins only, chosen before seeing the data, no threshold",
        transits=dict(
            n_marked_transits=len(marks),
            sso_transit_match_counts=dict(sorted(sso_match_counts.items())),
            epoch_coverage=_ordered_counts(transit_cov_counts, COVERAGE_STATES),
            epoch_span=_ordered_counts(transit_span_counts, SPAN_STATES),
            beta_bands=_ordered_counts(transit_beta_counts, BETA_BANDS_WITH_MISSING),
            test3_states=dict(sorted(transit_t3_counts.items())),
            test3_raw_reasons=dict(sorted(transit_raw_reason_counts.items())),
            cross_table=_cross_table_rows(transit_cross_counts),
        ),
        sources=dict(
            n_sources=len(t3_by_sid),
            n_sources_with_marks=len(marks_by_sid),
            n_sources_without_marks=len(t3_by_sid) - len(marks_by_sid),
            epoch_coverage=dict(sorted(source_cov_counts.items())),
            epoch_span=_ordered_counts(source_span_counts, SPAN_STATES),
            beta_bands=_ordered_counts(source_beta_counts, BETA_BANDS_WITH_MISSING),
            test3_states=dict(sorted(source_t3_counts.items())),
            test3_raw_reasons=dict(sorted(source_raw_reason_counts.items())),
            cross_table=_source_cross_rows(source_cross_counts),
        ),
    )
    return report, t3_by_sid


def measure_control_draw_coverage(mpcorb_path: Path, coverage: dict) -> dict:
    """Measure how many of the 200 amended Test 3 control epochs fall in SsoObservation gaps."""
    with gzip.open(mpcorb_path, "rb") as stream:
        cat = mo.parse_mpc(stream)
    with iers.conf.set_temp("auto_download", False):
        _, times_mjd = mo.control_draw(cat)
    counts = Counter(
        classify_epoch_coverage(float(t - mo.GAIA_MJD_ZERO), coverage, scale="tdb")
        for t in times_mjd
    )
    covered = int(counts.get("INSIDE_SPAN_COVERED", 0))
    return dict(
        mpcorb_sha256=sha256_file(mpcorb_path),
        n_catalogue_orbits=int(len(cat.packed)),
        control_start_utc=mo.CONTROL_START,
        control_stop_utc=mo.CONTROL_STOP,
        control_n=int(cfg.SSO_CONTROL_N),
        control_seed=int(cfg.SSO_CONTROL_SEED),
        required_share=float(cfg.SSO_CONTROL_SHARE),
        required_min_agree=int(math.ceil(cfg.SSO_CONTROL_N * cfg.SSO_CONTROL_SHARE)),
        coverage_counts=_ordered_counts(counts, COVERAGE_STATES),
        covered_count=covered,
        covered_share=covered / cfg.SSO_CONTROL_N,
        can_reach_acceptance_gate=bool(covered / cfg.SSO_CONTROL_N >= cfg.SSO_CONTROL_SHARE),
    )


def load_subset_sids(path: Path) -> set[int]:
    schema = pq.read_schema(path)
    if "source_id" not in schema.names or schema.field("source_id").type != pa.int64():
        raise ValueError(f"{path}: expected int64 source_id column")
    rows = pq.read_table(path, columns=["source_id"]).to_pylist()
    return {_require_int64_sid(row["source_id"]) for row in rows}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runlist", type=Path, required=True, help="Local copy of runlist_20261207.parquet")
    parser.add_argument("--all57k", type=Path, required=True, help="Local copy of all57k_targets.parquet")
    parser.add_argument("--sso-coverage-json", type=Path, help="Pre-measured SsoObservation coverage JSON")
    parser.add_argument("--measure-sso-gcs", action="store_true", help="Measure SsoObservation coverage from GCS")
    parser.add_argument("--workers", type=int, default=16, help="Parallel reader threads for GCS SsoObservation")
    parser.add_argument("--rehearsal-marked", type=Path, help="rehearsal2c events/marked.parquet")
    parser.add_argument("--rehearsal-moving", type=Path, help="rehearsal2c moving/moving.parquet")
    parser.add_argument("--rehearsal-tests", type=Path, help="rehearsal2c tests/tests.parquet")
    parser.add_argument("--rehearsal-esa-source", type=Path, help="rehearsal2c esa/source.parquet")
    parser.add_argument("--pilot-log", type=Path, help="100-source DZA pilot log.parquet (optional)")
    parser.add_argument("--mpcorb", type=Path, help="Local MPCORB.DAT.gz for control_draw gap check (optional)")
    parser.add_argument("--out", type=Path, required=True, help="Output JSON path (aggregate counts only)")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)

    if bool(args.sso_coverage_json) == bool(args.measure_sso_gcs):
        parser.error("Specify exactly one of --sso-coverage-json or --measure-sso-gcs")

    if args.measure_sso_gcs:
        coverage = measure_sso_coverage_gcs(workers=args.workers)
    else:
        coverage = json.loads(args.sso_coverage_json.read_text(encoding="utf-8"))

    runlist_by_sid, runlist_raw_rows = load_runlist(args.runlist)
    all57k_events = load_all57k_events(args.all57k, set(runlist_by_sid))

    rehearsal_report = None
    rehearsal_t3_by_sid = None
    rehearsal_args = (args.rehearsal_marked, args.rehearsal_moving, args.rehearsal_tests, args.rehearsal_esa_source)
    if any(p is not None for p in rehearsal_args):
        if not all(p is not None for p in rehearsal_args):
            parser.error("Provide all four --rehearsal-* paths together")
        rehearsal_report, rehearsal_t3_by_sid = measure_rehearsal2c(
            args.rehearsal_marked,
            args.rehearsal_moving,
            args.rehearsal_tests,
            args.rehearsal_esa_source,
            coverage,
        )

    release_scope = measure_release_scope(
        runlist_by_sid,
        all57k_events,
        coverage,
        rehearsal_test3_by_sid=rehearsal_t3_by_sid,
        scope_label="release_46337",
    )

    pilot_scope = None
    if args.pilot_log is not None:
        pilot_sids = load_subset_sids(args.pilot_log)
        pilot_scope = measure_release_scope(
            runlist_by_sid,
            all57k_events,
            coverage,
            rehearsal_test3_by_sid=rehearsal_t3_by_sid,
            subset_sids=pilot_sids,
            scope_label="dza_runlist_pilot_100",
        )

    control_check = None
    if args.mpcorb is not None:
        control_check = measure_control_draw_coverage(args.mpcorb, coverage)

    cov_summary = {k: v for k, v in coverage.items() if k != "files"}
    cov_summary["n_files_recorded"] = len(coverage.get("files", []))
    payload = dict(
        inputs=dict(
            runlist=dict(path=str(args.runlist), sha256=sha256_file(args.runlist), raw_rows=runlist_raw_rows),
            all57k=dict(path=str(args.all57k), sha256=sha256_file(args.all57k)),
        ),
        sso_coverage=cov_summary,
        release_scope=release_scope,
        rehearsal2c=rehearsal_report,
        pilot_100_subset=pilot_scope,
        control_draw_gap_check=control_check,
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    part = args.out.with_suffix(args.out.suffix + ".part")
    part.write_text(json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
    part.replace(args.out)
    return 0
