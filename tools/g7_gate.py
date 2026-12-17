"""G7 in-gap Gaia position gate producer and create-only ORB2 auxiliary staging tool.

Preregistered in research/delegated_vote_20261208_h2.txt (section 2 "Acceptance test", row G7):
compare gaia_flp (+ DE440s Earth, with frozen G2 mean removed; or geocentric via INPOP19a Earth)
against the official ESA Gaia DR4 auxiliary spacecraft ephemeris ORB2 at 100% of in-gap epochs
evaluated by Test 3. Pass iff Euclidean 3D difference <= L = GAIA_SSO_ERROR_LIMIT_AU at 100% of
evaluated in-gap epochs (no percentile, no outlier removal, no fit, no change of L).

Exit codes of main(): 0 = gate PASS (or ORB2 staging done), 1 = gate FAIL (record written),
2 = input or usage error (no record), 3 = crash, an unexpected exception (no verdict, no record).
A crash is never a PASS or a FAIL.
"""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.g7_gate import main

    raise SystemExit(main())

import argparse
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import traceback

import numpy as np
import pyarrow.parquet as pq

from cat1 import fetch_esa_full as esa_full, fetch_routed as routed, gaia_spice as gs, moving_objects as mo
from cat1 import orb2_ephemeris as orb2
from tools.gaia_position_gates import git_blob_sha1

# technical: process exit codes of main(); they only label the outcome, never change a record or a verdict.
EXIT_PASS = 0
EXIT_FAIL = 1
EXIT_INPUT_ERROR = 2
EXIT_CRASH = 3

# technical: JSON format tag and comparison mode labels; cannot change gate outcomes.
G7_SCHEMA_VERSION = 1
MODE_BARYCENTRIC_G2_MEAN = "barycentric_g2_mean_removed"
MODE_GEOCENTRIC_INPOP19A = "geocentric_inpop19a"
DEFAULT_AUXILIARY_PREFIX = "gs://your-gcs-bucket/v1_release/esa_full_staging/auxiliary"

# Rule 28: Unchanged owner-final D8 acceptance limit imported from cat1/moving_objects.py
# (research/owner_answer_20261208_page_b.txt D8 = (a) FINAL: 0.50 arcsec at 0.01 AU;
# research/delegated_vote_20261208_h2.txt section 2 row G7: no change of L).
G7_LIMIT_AU = float(mo.GAIA_SSO_ERROR_LIMIT_AU)
G7_LIMIT_KM = float(mo.GAIA_SSO_ERROR_LIMIT_AU * gs.AU_KM)

REPO_ROOT = Path(__file__).resolve().parents[1]
G7_CODE_HASH_FILES = ("cat1/gaia_spice.py", "cat1/orb2_ephemeris.py", "cat1/moving_objects.py", "tools/g7_gate.py")


class G7GateError(ValueError):
    """Fail-closed error in G7 inputs, integrity bindings, or create-only record writing."""


def compute_g7_code_hashes(repo_root: Path = REPO_ROOT) -> dict[str, dict[str, str]]:
    """Return git blob SHA-1 and file SHA-256 for the G7 producer and ephemeris modules."""
    return {
        rel: {"git_blob_sha1": git_blob_sha1((Path(repo_root) / rel).resolve()),
              "sha256": gs.sha256_file((Path(repo_root) / rel).resolve())}
        for rel in G7_CODE_HASH_FILES
    }


def _json_bytes(payload: dict) -> bytes:
    return (json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")


def write_record_create_only(out_target: str | Path, payload: dict, *, store=None) -> str:
    """Write a JSON record strictly create-only to a local path or gs:// URI."""
    raw = _json_bytes(payload)
    target_str = str(out_target)
    if target_str.startswith("gs://"):
        cloud = esa_full.CloudStore() if store is None else store
        checks = {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(), "md5": hashlib.md5(raw).hexdigest()}
        with routed.private_workspace(prefix="g7_gate_") as tmp:
            tmp_file = Path(tmp) / "record.json"
            tmp_file.write_bytes(raw)
            if not cloud.create(target_str, tmp_file, checks):
                raise FileExistsError(f"Refusing to overwrite existing GCS object: {target_str}")
        return target_str

    dest = Path(out_target)
    if dest.is_symlink():
        raise G7GateError(f"Refusing to write through symlink: {dest}")
    dest.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    try:
        fd = os.open(str(dest), flags, 0o644)
    except FileExistsError as exc:
        raise FileExistsError(f"Refusing to overwrite existing G7 record: {dest}") from exc
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(raw)
    except Exception:
        dest.unlink(missing_ok=True)
        raise
    return str(dest.resolve())


def _parse_http_date_utc(raw: str) -> str:
    try:
        dt = parsedate_to_datetime(raw)
    except (TypeError, ValueError) as exc:
        raise G7GateError(f"Invalid HTTP Date header {raw!r}: {exc}") from exc
    if dt is None or dt.tzinfo is None:
        raise G7GateError(f"HTTP Date header lacks timezone: {raw!r}")
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_orb2_receipt(
    orb2_zip: Path,
    *,
    bucket_prefix: str = DEFAULT_AUXILIARY_PREFIX,
    source_url: str = orb2.ORB2_DOWNLOAD_URL,
    downloaded_utc: str | None = None,
    http_date: str | None = None,
    staged_utc: str | None = None,
    http_last_modified: str | None = None,
    http_etag: str | None = None,
    expected_sha256: str | None = None,
    verify_pin: bool = True,
    validate_esa_points: bool = False,
) -> dict:
    """Verify the official ESA DR4 ORB2 zip and build its auxiliary staging receipt."""
    ep = orb2.Orb2Ephemeris(orb2_zip, expected_sha256=expected_sha256, verify_pin=verify_pin)
    parsed_http_date = _parse_http_date_utc(http_date) if http_date is not None else None
    if downloaded_utc is not None:
        if not isinstance(downloaded_utc, str) or not downloaded_utc.strip():
            raise G7GateError("Invalid downloaded_utc timestamp")
        resolved_downloaded_utc: str | None = downloaded_utc.strip()
    else:
        resolved_downloaded_utc = parsed_http_date
    resolved_staged_utc = staged_utc or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    val_summary = None
    if validate_esa_points:
        ts, ref_m = orb2.load_orb2_validation_points(orb2_zip)
        diff_m = np.linalg.norm(ep.positions_tcb_ns(ts) - ref_m, axis=1)
        val_summary = {
            "member": orb2.ORB2_TEST_DATA_MEMBER,
            "n_points": int(len(ts)),
            "max_diff_m": float(np.max(diff_m)),
            "median_diff_m": float(np.median(diff_m)),
        }
    name = Path(orb2_zip).name
    return {
        "schema_version": G7_SCHEMA_VERSION,
        "dataset": "Gaia DR4 spacecraft ephemeris (ORB2-file from ESOC)",
        "documentation_url": orb2.ORB2_DOC_URL,
        "source_url": source_url,
        "downloaded_utc": resolved_downloaded_utc,
        "http_date": http_date,
        "staged_utc": resolved_staged_utc,
        "http_last_modified": http_last_modified,
        "http_etag": http_etag,
        "filename": name,
        "bucket_uri": f"{bucket_prefix.rstrip('/')}/{name}",
        "bytes": ep.bytes,
        "sha256": ep.sha256,
        "md5": ep.md5,
        "esa_published_md5": None,
        "esa_checksum_note": (
            "ESA DR4 auxiliary ORB2 page publishes no MD5/SHA-256 digest; archive bundles "
            "10,000 official validation states in test_data/TEST_DATA_Orb2Ephemeris_GAIAPosVel.txt."
        ),
        "orb2_member": ep.member,
        "orb2_metadata": ep.metadata,
        "orb2_n_granules": ep.n_granules,
        "orb2_coverage_tcb_ns": list(ep.coverage_tcb_ns),
        "validation": val_summary,
    }


def stage_orb2_auxiliary(
    orb2_zip: Path,
    *,
    bucket_prefix: str = DEFAULT_AUXILIARY_PREFIX,
    source_url: str = orb2.ORB2_DOWNLOAD_URL,
    downloaded_utc: str | None = None,
    http_date: str | None = None,
    staged_utc: str | None = None,
    http_last_modified: str | None = None,
    http_etag: str | None = None,
    expected_sha256: str | None = None,
    verify_pin: bool = True,
    validate_esa_points: bool = True,
    store=None,
    dry_run: bool = False,
) -> dict:
    """Create-only upload of the verified ORB2 zip and sibling receipt into auxiliary staging."""
    receipt = build_orb2_receipt(
        orb2_zip,
        bucket_prefix=bucket_prefix,
        source_url=source_url,
        downloaded_utc=downloaded_utc,
        http_date=http_date,
        staged_utc=staged_utc,
        http_last_modified=http_last_modified,
        http_etag=http_etag,
        expected_sha256=expected_sha256,
        verify_pin=verify_pin,
        validate_esa_points=validate_esa_points,
    )
    prefix = bucket_prefix.rstrip("/")
    data_uri = receipt["bucket_uri"]
    rcpt_name = orb2.ORB2_RECEIPT_FILENAME if Path(orb2_zip).name == orb2.ORB2_FILENAME else f"{Path(orb2_zip).stem}.receipt.json"
    receipt_uri = f"{prefix}/{rcpt_name}"
    if dry_run:
        return {"dry_run": True, "data_uri": data_uri, "receipt_uri": receipt_uri, "receipt": receipt}

    cloud = esa_full.CloudStore() if store is None else store
    checks = {"bytes": receipt["bytes"], "sha256": receipt["sha256"], "md5": receipt["md5"]}
    if not cloud.create(data_uri, Path(orb2_zip), checks):
        raise FileExistsError(f"Refusing to overwrite existing ORB2 object: {data_uri}")
    write_record_create_only(receipt_uri, receipt, store=cloud)
    return {"dry_run": False, "data_uri": data_uri, "receipt_uri": receipt_uri, "receipt": receipt}


def _read_parquet_reception_epochs(path: Path) -> list[float]:
    p = Path(path)
    if p.is_symlink() or not p.is_file():
        raise G7GateError(f"Missing or symlinked Parquet input: {p}")
    names = pq.read_schema(p).names
    if "reception_mjd_tdb" not in names:
        raise G7GateError(f"Parquet input {p} lacks reception_mjd_tdb column")
    cols = ["reception_mjd_tdb"] + (["in_sso_observation_gap"] if "in_sso_observation_gap" in names else [])
    out: list[float] = []
    for row in pq.read_table(p, columns=cols).to_pylist():
        val = row.get("reception_mjd_tdb")
        if val is None:
            if row.get("in_sso_observation_gap") is True:
                raise G7GateError(f"In-gap row in {p} has null reception_mjd_tdb")
            continue
        if type(val) not in (int, float) or not math.isfinite(val):
            raise G7GateError(f"Nonfinite reception_mjd_tdb in {p}: {val!r}")
        out.append(float(val))
    return out


def _control_epochs_from_mpcorb(mpcorb_path: Path) -> list[float]:
    p = Path(mpcorb_path)
    if p.is_symlink() or not p.is_file():
        raise G7GateError(f"Missing or symlinked MPCORB file: {p}")
    # parse_mpc reads byte chunks (cat1/moving_objects.py _iter_mpc_lines); text mode crashes with TypeError.
    opener = gzip.open if p.suffix == ".gz" else open
    with opener(p, "rb") as fh:
        _, times = mo.control_draw(mo.parse_mpc(fh))
    return [float(t) for t in times]


def _epochs_from_json(path: Path) -> list[float]:
    p = Path(path)
    if p.is_symlink() or not p.is_file():
        raise G7GateError(f"Missing or symlinked epochs JSON: {p}")
    raw = json.loads(p.read_text(encoding="utf-8"), parse_constant=mo.reject_sso_json_constant)
    if isinstance(raw, dict):
        raw = raw.get("epochs_mjd_tdb")
    if not isinstance(raw, list) or not raw or any(type(v) not in (int, float) or not math.isfinite(v) for v in raw):
        raise G7GateError(f"Epochs JSON {p} must be a non-empty list of finite MJD TDB values")
    return [float(v) for v in raw]


def collect_in_gap_epochs(
    gaps: tuple[tuple[float, float], ...],
    *,
    controls_only: bool = False,
    run_dir: Path | None = None,
    control_parquet: Path | None = None,
    mpcorb_path: Path | None = None,
    moving_parquet: Path | None = None,
    marked_parquet: Path | None = None,
    sources_parquet: Path | None = None,
    epochs_json: Path | None = None,
    provider=None,
) -> tuple[list[float], dict[str, int]]:
    """Collect and deduplicate all evaluated epochs strictly inside SsoObservation gaps."""
    ctrl_raw: list[float] = []
    event_raw: list[float] = []
    explicit_raw: list[float] = []
    if run_dir is not None:
        rdir = Path(run_dir)
        if control_parquet is None and (rdir / "moving/control.parquet").is_file():
            control_parquet = rdir / "moving/control.parquet"
        if not controls_only:
            if moving_parquet is None and (rdir / "moving/moving.parquet").is_file():
                moving_parquet = rdir / "moving/moving.parquet"
            elif marked_parquet is None and (rdir / "events/marked.parquet").is_file():
                marked_parquet = rdir / "events/marked.parquet"
                if sources_parquet is None and (rdir / "esa/source.parquet").is_file():
                    sources_parquet = rdir / "esa/source.parquet"

    if control_parquet is not None:
        ctrl_raw.extend(_read_parquet_reception_epochs(control_parquet))
    if mpcorb_path is not None:
        ctrl_raw.extend(_control_epochs_from_mpcorb(mpcorb_path))
    if not controls_only:
        if moving_parquet is not None:
            event_raw.extend(_read_parquet_reception_epochs(moving_parquet))
        if marked_parquet is not None:
            if sources_parquet is None or provider is None:
                raise G7GateError("--marked-parquet requires --sources-parquet and an active SPICE provider")
            positions, _, _ = mo.gaia_spice_positions(provider, mo.marked_transits(marked_parquet, sources_parquet), [])
            event_raw.extend(float(t) for t, _ in positions.values())
    if epochs_json is not None:
        explicit_raw.extend(_epochs_from_json(epochs_json))
    if not (ctrl_raw or event_raw or explicit_raw):
        raise G7GateError("No epoch inputs provided")

    ctrl_gap = [t for t in ctrl_raw if mo.epoch_in_sso_gap(t, gaps)]
    event_gap = [t for t in event_raw if mo.epoch_in_sso_gap(t, gaps)]
    explicit_gap = [t for t in explicit_raw if mo.epoch_in_sso_gap(t, gaps)]
    unique_gap = sorted(set(ctrl_gap + event_gap + explicit_gap))
    if not unique_gap:
        raise G7GateError("Zero in-gap epochs found across inputs; cannot issue a G7 PASS record")
    return unique_gap, {
        "control_total": len(ctrl_raw), "control_in_gap": len(ctrl_gap),
        "event_total": len(event_raw), "event_in_gap": len(event_gap),
        "explicit_total": len(explicit_raw), "explicit_in_gap": len(explicit_gap),
        "unique_in_gap": len(unique_gap),
    }


def _extract_g2_mean_km(record: dict) -> np.ndarray:
    g2 = (record.get("gates") or {}).get("G2") if isinstance(record, dict) else None
    vec = g2.get("mean_vector_km") if isinstance(g2, dict) else None
    if (not isinstance(vec, list) or len(vec) != 3
            or any(type(v) not in (int, float) or not math.isfinite(v) for v in vec)):
        raise G7GateError("Committed G1-G6 gate record missing valid G2 mean_vector_km")
    return np.asarray(vec, dtype=np.float64)


def evaluate_g7(
    provider,
    orb2_ephem: orb2.Orb2Ephemeris,
    in_gap_epochs_mjd_tdb: list[float],
    *,
    inpop19a_earth: orb2.Orb2Ephemeris | None = None,
    epoch_mode: str = "full_in_gap",
    epoch_counts: dict[str, int] | None = None,
) -> dict:
    """Evaluate G7 at 100% of supplied in-gap epochs and build the consumer-bound G7 JSON record."""
    if not in_gap_epochs_mjd_tdb:
        raise G7GateError("Cannot evaluate G7 on an empty epoch set")
    epochs = sorted(set(float(t) for t in in_gap_epochs_mjd_tdb))
    if any(not math.isfinite(t) or not provider.in_gap(t) for t in epochs):
        raise G7GateError("All G7 epochs must be finite and strictly inside an SsoObservation gap")

    mjds = np.asarray(epochs, dtype=np.float64)
    file_hashes = {
        "gaia_flp": str(provider.loaded_files["gaia_flp"]),
        "de440s": str(provider.loaded_files["de440s"]),
        "orb2": str(orb2_ephem.sha256),
    }
    if "spice_receipt" in provider.loaded_files:
        file_hashes["spice_receipt"] = str(provider.loaded_files["spice_receipt"])

    g2_mean_km = None
    if inpop19a_earth is not None:
        comparison_mode = MODE_GEOCENTRIC_INPOP19A
        file_hashes["inpop19a"] = str(inpop19a_earth.sha256)
        t_ns = orb2.mjd_tdb_to_tcb_ns(mjds)
        orb2_geo_km = ((orb2_ephem.positions_tcb_ns(t_ns) - inpop19a_earth.positions_tcb_ns(t_ns))
                       / orb2.METERS_PER_KM) * (1.0 - orb2.TCB_LB)
        diff_vec_km = provider._geo.positions_mjd(mjds) * gs.AU_KM - orb2_geo_km
        raw_max_km = float(np.max(np.linalg.norm(diff_vec_km, axis=1)))
    else:
        comparison_mode = MODE_BARYCENTRIC_G2_MEAN
        g2_mean_km = _extract_g2_mean_km(provider.record)
        flp_bary_km = np.asarray([provider.state(float(t))[0] for t in mjds], dtype=np.float64) * gs.AU_KM
        dp_raw_km = flp_bary_km - orb2_ephem.positions_tdb_km(mjds)
        raw_max_km = float(np.max(np.linalg.norm(dp_raw_km, axis=1)))
        diff_vec_km = dp_raw_km - g2_mean_km

    if not np.isfinite(diff_vec_km).all():
        raise G7GateError("Nonfinite 3D position difference in G7 evaluation")
    norms_km = np.linalg.norm(diff_vec_km, axis=1)
    norms_au = norms_km / gs.AU_KM
    n_fail = int(np.count_nonzero(norms_km > G7_LIMIT_KM))
    worst_i = int(np.argmax(norms_km))
    max_diff_km, max_diff_au, worst_epoch = float(norms_km[worst_i]), float(norms_au[worst_i]), float(mjds[worst_i])
    passed = n_fail == 0 and max_diff_km <= G7_LIMIT_KM

    per_gap: dict[int, dict] = {
        idx: {"gap_index": idx, "status": "NO_EPOCHS", "n_epochs": 0, "n_fail": 0, "max_diff_km": None}
        for idx in range(1, len(provider.gaps) + 1)
    }
    failures: list[dict] = []
    for t, d_km, d_au in zip(epochs, norms_km, norms_au, strict=True):
        gidx = mo.epoch_sso_gap_index(t, provider.gaps)
        if gidx is None:
            raise G7GateError(f"In-gap epoch {t} does not match any gap in the bound gate record")
        e = per_gap[gidx]
        d_km_f = float(d_km)
        e["n_epochs"] += 1
        e["max_diff_km"] = d_km_f if e["max_diff_km"] is None else max(e["max_diff_km"], d_km_f)
        if d_km_f > G7_LIMIT_KM:
            e["n_fail"] += 1
            failures.append({"epoch_mjd_tdb": t, "gap_index": gidx, "diff_km": d_km_f, "diff_au": float(d_au)})
    for e in per_gap.values():
        if e["n_epochs"] == 0:
            e["status"] = "NO_EPOCHS"
        elif e["n_fail"] == 0 and e["max_diff_km"] <= G7_LIMIT_KM:
            e["status"] = "PASS"
        else:
            e["status"] = "FAIL"

    reason = None if passed else (
        f"G7 failed at {n_fail} of {len(epochs)} in-gap epoch(s): max {max_diff_km:.6f} km "
        f"({max_diff_au:.6e} AU) at MJD TDB {worst_epoch:.6f} > limit {G7_LIMIT_KM:.6f} km"
    )
    return {
        "schema_version": G7_SCHEMA_VERSION,
        "gate": "G7",
        "status": "PASS" if passed else "FAIL",
        "created_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "comparison_mode": comparison_mode,
        "epoch_mode": epoch_mode,
        "gate_record_sha256": str(provider.gate_record_sha256),
        "file_hashes": file_hashes,
        "limit_au": G7_LIMIT_AU,
        "limit_km": G7_LIMIT_KM,
        "g2_mean_vector_km": None if g2_mean_km is None else [float(x) for x in g2_mean_km],
        "n_epochs": len(epochs),
        "n_pass": len(epochs) - n_fail,
        "n_fail": n_fail,
        "max_diff_km": max_diff_km,
        "max_diff_au": max_diff_au,
        "raw_max_diff_km": raw_max_km,
        "worst_epoch_mjd_tdb": worst_epoch,
        "evaluated_epochs_mjd_tdb": epochs,
        "epoch_counts": epoch_counts,
        "per_gap": [per_gap[k] for k in sorted(per_gap)],
        "failures": failures,
        "orb2_metadata": orb2_ephem.metadata,
        "code_hashes": compute_g7_code_hashes(),
        "reason": reason,
    }


def _resolve_orb2_sha256(orb2_sha256: str | None, orb2_receipt: Path | None) -> tuple[str | None, bool]:
    if orb2_receipt is not None:
        p = Path(orb2_receipt)
        if p.is_symlink() or not p.is_file():
            raise G7GateError(f"Missing or symlinked ORB2 receipt: {p}")
        doc = json.loads(p.read_text(encoding="utf-8"), parse_constant=mo.reject_sso_json_constant)
        sha = doc.get("sha256") if isinstance(doc, dict) else None
        if not isinstance(sha, str) or len(sha) != 64:
            raise G7GateError(f"ORB2 receipt {p} missing valid sha256")
        if orb2_sha256 is not None and orb2_sha256 != sha:
            raise G7GateError("Conflicting --orb2-sha256 and --orb2-receipt sha256")
        return sha, False
    return (orb2_sha256, False) if orb2_sha256 is not None else (None, True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="G7 in-gap Gaia position gate producer and ORB2 staging tool.",
        epilog=(f"Exit codes: {EXIT_PASS} PASS (or staging done), {EXIT_FAIL} FAIL (record written), "
                f"{EXIT_INPUT_ERROR} input or usage error (no record), {EXIT_CRASH} crash (unexpected exception, "
                "no verdict, no record)."),
    )
    parser.add_argument("--stage-orb2", action="store_true", help="Verify and stage ORB2 zip + receipt create-only to GCS")
    parser.add_argument("--dry-run", action="store_true", help="With --stage-orb2: verify locally without GCS upload")
    parser.add_argument("--bucket-prefix", default=DEFAULT_AUXILIARY_PREFIX, help="Target GCS prefix for --stage-orb2")
    parser.add_argument("--downloaded-utc", default=None, help="ISO-8601 UTC download timestamp for ORB2 receipt")
    parser.add_argument("--http-date", default=None, help="Observed HTTP Date header for ORB2 receipt")
    parser.add_argument("--http-last-modified", default=None, help="Observed HTTP Last-Modified header for receipt")
    parser.add_argument("--http-etag", default=None, help="Observed HTTP ETag header for receipt")
    parser.add_argument("--orb2", type=Path, default=None, help="Local ORB2 zip or Orb2Ephemeris_GAIA_GAIA.data")
    parser.add_argument("--orb2-sha256", default=None, help="Expected SHA-256 of --orb2 (default: pinned official ESA zip)")
    parser.add_argument("--orb2-receipt", type=Path, default=None, help="Optional ORB2 receipt JSON pinning SHA-256")
    parser.add_argument("--inpop19a", type=Path, default=None, help="Optional INPOP19a zip/Earth .data for geocentric mode")
    parser.add_argument("--kernels", type=Path, default=None, help="Local GaiaSPICE kernel dir (or $GAIA_SPICE_KERNEL_DIR)")
    parser.add_argument("--de440s", type=Path, default=None, help="Local DE440s SPK file (or $GAIA_DE440S_PATH)")
    parser.add_argument("--gate-record", type=Path, default=None, help="Pinned G1-G6 gate record JSON")
    parser.add_argument("--controls-only", action="store_true", help="Evaluate only in-gap control epochs (pre-H6 mode)")
    parser.add_argument("--run-dir", type=Path, default=None, help="Run dir containing moving/ or events/")
    parser.add_argument("--control-parquet", type=Path, default=None, help="Test 3 control.parquet with reception_mjd_tdb")
    parser.add_argument("--mpcorb", type=Path, default=None, help="MPCORB.DAT(.gz) to draw the 200 control epochs")
    parser.add_argument("--moving-parquet", type=Path, default=None, help="Test 3 moving.parquet with reception_mjd_tdb")
    parser.add_argument("--marked-parquet", type=Path, default=None, help="events/marked.parquet (requires --sources-parquet)")
    parser.add_argument("--sources-parquet", type=Path, default=None, help="esa/source.parquet for --marked-parquet")
    parser.add_argument("--epochs-json", type=Path, default=None, help="JSON list of MJD TDB epochs to evaluate")
    parser.add_argument("--out", default=None, help="Create-only output path (local file or gs:// URI)")
    args = parser.parse_args(argv)

    orb2_path = args.orb2 or (Path(v) if (v := os.environ.get(orb2.ENV_ORB2_PATH)) and v.strip() else None)
    if orb2_path is None:
        parser.exit(2, "Missing --orb2 (or GAIA_ORB2_PATH)\n")
    try:
        if args.stage_orb2:
            exp_sha, verify_pin = _resolve_orb2_sha256(args.orb2_sha256, args.orb2_receipt)
            res = stage_orb2_auxiliary(
                orb2_path, bucket_prefix=args.bucket_prefix, downloaded_utc=args.downloaded_utc,
                http_date=args.http_date, http_last_modified=args.http_last_modified,
                http_etag=args.http_etag, expected_sha256=exp_sha, verify_pin=verify_pin,
                validate_esa_points=True, dry_run=args.dry_run,
            )
            print(json.dumps(res, indent=2, sort_keys=True))
            return 0
        if not args.out:
            parser.exit(2, "Missing --out for G7 gate record\n")

        exp_sha, verify_pin = _resolve_orb2_sha256(args.orb2_sha256, args.orb2_receipt)
        orb2_ephem = orb2.Orb2Ephemeris(orb2_path, expected_sha256=exp_sha, verify_pin=verify_pin)
        inpop_earth = orb2.Orb2Ephemeris(args.inpop19a, expected_body="EARTH", verify_pin=False) if args.inpop19a else None
        with mo.AcceptedGaiaSpiceProvider(
            kernel_dir=args.kernels, de440s_path=args.de440s, gate_record_path=args.gate_record,
        ) as provider:
            in_gap_epochs, counts = collect_in_gap_epochs(
                provider.gaps, controls_only=args.controls_only, run_dir=args.run_dir,
                control_parquet=args.control_parquet, mpcorb_path=args.mpcorb, moving_parquet=args.moving_parquet,
                marked_parquet=args.marked_parquet, sources_parquet=args.sources_parquet,
                epochs_json=args.epochs_json, provider=provider,
            )
            record = evaluate_g7(
                provider, orb2_ephem, in_gap_epochs, inpop19a_earth=inpop_earth,
                epoch_mode="controls_only" if args.controls_only else "full_in_gap", epoch_counts=counts,
            )
        written = write_record_create_only(args.out, record)
        print(json.dumps({
            "gate": record["gate"], "status": record["status"], "n_epochs": record["n_epochs"],
            "n_fail": record["n_fail"], "max_diff_km": record["max_diff_km"],
            "limit_km": record["limit_km"],
            "failed_gaps": [g["gap_index"] for g in record["per_gap"] if g["status"] == "FAIL"],
            "written": written,
        }, sort_keys=True))
        return EXIT_PASS if record["status"] == "PASS" else EXIT_FAIL
    except (OSError, ValueError, mo.GaiaSSOError, gs.GaiaSpiceError, orb2.Orb2Error, G7GateError) as exc:
        parser.exit(EXIT_INPUT_ERROR, f"G7 gate error: {exc}\n")
    except Exception:
        traceback.print_exc()
        parser.exit(EXIT_CRASH, f"G7 gate CRASH (exit {EXIT_CRASH}): unexpected exception, no verdict, no record\n")
