"""Acceptance gates G1 to G6 for H2 Gaia SPICE geocentric + DE440s Earth positions."""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.gaia_position_gates import main

    raise SystemExit(main())

import argparse
import base64
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import time
import zlib

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.spatial import ConvexHull, QhullError

from cat1 import fetch_bucket as bucket, fetch_esa_full as full, fetch_routed as routed
from cat1 import gaia_spice as gs, moving_objects as mo
from tools.backup_upload import gcloud, release_prefix, upload_stream

# Rule 28: Gate specification and schema version (research/delegated_vote_20261208_h2.txt,
# Advisor Section 2 "Acceptance test", G1-G6; no external literature source for JSON schema_version=1,
# checked 2026-12-08; operational format tag).
GATE_SCHEMA_VERSION = 1
REQUIRED_GATES = ("G1", "G2", "G3", "G4", "G5", "G6")
GATE_LIMIT_AU = float(mo.GAIA_SSO_ERROR_LIMIT_AU)
GATE_LIMIT_KM = float(mo.GAIA_SSO_ERROR_LIMIT_AU * gs.AU_KM)

# Rule 28: Geocentric Gaia columns in staged DR4 gaiadr4.sso_observation Parquet files
# (inspected directly on staged SsoObservation_00_001.parquet schema, 2026-12-08;
# advisor text G1 in research/delegated_vote_20261208_h2.txt).
SSO_BARY_POS_COLUMNS = ("epoch", "x_gaia", "y_gaia", "z_gaia")
SSO_GEO_POS_COLUMNS = ("x_gaia_geocentric", "y_gaia_geocentric", "z_gaia_geocentric")

# Rule 28: Exact global gap-detection bucket width derived from mo.GAIA_SSO_MAX_GAP_D (0.25 TDB d):
# any bucket width strictly less than GAIA_SSO_MAX_GAP_D guarantees that two consecutive global
# epochs separated by > GAIA_SSO_MAX_GAP_D lie in distinct buckets, so the gap's exact left edge
# is the global maximum of its bucket and its exact right edge is the global minimum of the next
# non-empty bucket. No external source prescribes the factor 1/2 (checked 2026-12-08; pure
# algorithmic partitioning with zero approximation; chosen before seeing DR4 gate results).
GAP_BUCKET_WIDTH_D = float(mo.GAIA_SSO_MAX_GAP_D) / 2.0

# Rule 28: Small-set threshold for direct storage before 3D convex hull reduction, default
# process worker count for shard execution, and max GCS shard checkpoint size
# (no external source found, checked 2026-12-08; operational algorithm/IO parameters with
# zero effect on gate values; chosen before seeing DR4 results).
DIRECT_EXTREME_LIMIT = 64
DEFAULT_WORKERS = 4
MAX_SHARD_CHECKPOINT_BYTES = 32 * 1024 * 1024

# Rule 28: Exact offsets (days) for Gate G6 out-of-bounds probes (no external source found,
# checked 2026-12-08; deterministic test offsets spanning 1 s and 1 d past DR4 bounds and
# 365 d past 2025-03-28 into the predicted part of gaia_flp; chosen before seeing DR4 results).
G6_ONE_SECOND_D = 1.0 / gs.SECONDS_PER_DAY
G6_ONE_DAY_D = 1.0
G6_ONE_YEAR_D = 365.0

# Rule 28: Conservative sanity lower bound (km) verifying Earth (399) is distinct from the
# Earth-Moon barycentre (3) in Gate G5. Physical Earth-to-EMB distance follows from the
# Earth-Moon mass ratio (GM3 = 398600.435507 km^3/s^2, GMM = 4902.800118 km^3/s^2,
# GMB = 403503.235625 km^3/s^2 in opened staged de440s.bsp DAF comments; Park et al. 2021,
# AJ 161, 105, DOI: 10.3847/1538-3881/abd414) and lunar orbital radius, spanning 4,331.8 to
# 4,941.2 km (mean 4,677.8 km) across the DR4 span. No external source prescribes a fixed
# sanity threshold (searched 2026-12-08 across docs/LITERATURE_TRUTH.md,
# research/delegated_vote_20261208_h2.txt, and NAIF SPK Required Reading); 1,000.0 km (< 1/4
# of perigee distance, vs 0 km if EMB were returned instead of Earth 399) is an operational
# sanity bound chosen before seeing DR4 gate residuals with zero effect on Gaia positions.
MIN_EARTH_VS_EMB_KM = 1000.0

REPO_ROOT = Path(__file__).resolve().parents[1]
CODE_HASH_FILES = ("cat1/gaia_spice.py", "tools/gaia_position_gates.py")


def git_blob_sha1(path: Path) -> str:
    """Compute the exact git blob SHA-1 hash of a file without invoking git."""
    data = Path(path).read_bytes()
    header = f"blob {len(data)}\0".encode("ascii")
    return hashlib.sha1(header + data).hexdigest()


def compute_code_hashes(repo_root: Path = REPO_ROOT) -> dict[str, dict[str, str]]:
    """Return git blob SHA-1 and file SHA-256 for the gate module and gaia_spice.py."""
    out: dict[str, dict[str, str]] = {}
    for rel in CODE_HASH_FILES:
        full_path = (Path(repo_root) / rel).resolve()
        out[rel] = dict(git_blob_sha1=git_blob_sha1(full_path), sha256=gs.sha256_file(full_path))
    return out


def _tcb_to_tdb_mjd_and_scale(epoch_tcb_j2010: np.ndarray, pos_tcb_au: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Apply exact IAU 2006 B3 TCB->TDB epoch and (1 - L_B) spatial scaling matching mo.sso_tdb_state."""
    t = np.asarray(epoch_tcb_j2010, dtype=np.float64)
    t_tdb_j2010 = t - mo.TCB_LB * (t + (mo.GAIA_JD_ZERO - mo.TCB_T0_JD)) + mo.TDB0_D
    mjd_tdb = t_tdb_j2010 + mo.GAIA_MJD_ZERO
    pos_tdb_au = np.asarray(pos_tcb_au, dtype=np.float64) * (1.0 - mo.TCB_LB)
    return mjd_tdb, pos_tdb_au


def extreme_vertices_3d(points: np.ndarray) -> np.ndarray:
    """Return exact extreme points of a 3D point cloud so max ||p - mu|| is exact for any mu.

    Because f(p) = ||p - mu||_2^2 is convex in p, its maximum over any finite set S is
    attained at a vertex of the convex hull of S. Handles degenerate 0D/1D/2D sets exactly.
    """
    pts = np.asarray(points, dtype=np.float64)
    if pts.ndim != 2 or pts.shape[1] != 3:
        raise ValueError("Expected (N, 3) array of 3D vectors")
    if len(pts) == 0:
        return np.empty((0, 3), dtype=np.float64)
    if len(pts) <= DIRECT_EXTREME_LIMIT:
        return np.unique(pts, axis=0)
    try:
        hull = ConvexHull(pts)
        return np.ascontiguousarray(pts[hull.vertices], dtype=np.float64)
    except QhullError:
        uniq = np.unique(pts, axis=0)
        if len(uniq) <= DIRECT_EXTREME_LIMIT:
            return uniq
        center = uniq.mean(axis=0)
        centered = uniq - center
        _, svals, vt = np.linalg.svd(centered, full_matrices=False)
        tol = float(svals[0]) * 1e-12 if svals[0] > 0 else 0.0
        rank = int(np.count_nonzero(svals > tol))
        if rank == 0:
            return uniq[:1]
        if rank == 1:
            proj = centered @ vt[0]
            return np.ascontiguousarray(uniq[[int(np.argmin(proj)), int(np.argmax(proj))]], dtype=np.float64)
        proj2 = centered @ vt[:2].T
        try:
            hull2 = ConvexHull(proj2)
            return np.ascontiguousarray(uniq[hull2.vertices], dtype=np.float64)
        except QhullError:
            return uniq


def _encode_gap_buckets(buckets: dict[int, list[float]]) -> str:
    """Pack per-bucket (bucket_id, min_row[7], max_row[7]) into compact base64(zlib(float64))."""
    if not buckets:
        return ""
    keys = sorted(buckets)
    arr = np.empty((len(keys), 15), dtype=np.float64)
    for i, k in enumerate(keys):
        arr[i, 0] = float(k)
        arr[i, 1:] = buckets[k]
    return base64.b64encode(zlib.compress(arr.tobytes())).decode("ascii")


def _decode_gap_buckets(encoded: str) -> dict[int, np.ndarray]:
    if not encoded:
        return {}
    raw = zlib.decompress(base64.b64decode(encoded.encode("ascii")))
    arr = np.frombuffer(raw, dtype=np.float64).reshape(-1, 15)
    return {int(round(row[0])): row[1:].copy() for row in arr}


def _row_worst_norm(vec7: list[float] | np.ndarray) -> float:
    g1 = np.asarray(vec7[1:4], dtype=np.float64)
    g2 = np.asarray(vec7[4:7], dtype=np.float64)
    n1 = float(np.linalg.norm(g1)) if np.isfinite(g1).all() else -1.0
    n2 = float(np.linalg.norm(g2)) if np.isfinite(g2).all() else -1.0
    return max(n1, n2)


def _update_gap_buckets(
    buckets: dict[int, list[float]],
    mjds_tdb: np.ndarray,
    dp_g1_km: np.ndarray | None,
    dp_g2_km: np.ndarray | None,
) -> None:
    """Maintain exact per-bucket min-epoch and max-epoch edge states for global G3 gap detection."""
    if len(mjds_tdb) == 0:
        return
    g1 = dp_g1_km if dp_g1_km is not None else np.full((len(mjds_tdb), 3), np.nan, dtype=np.float64)
    g2 = dp_g2_km if dp_g2_km is not None else np.full((len(mjds_tdb), 3), np.nan, dtype=np.float64)
    b_ids = np.floor(mjds_tdb / GAP_BUCKET_WIDTH_D).astype(np.int64)
    order = np.argsort(b_ids, kind="mergesort")
    sb = b_ids[order]
    starts = np.r_[0, np.flatnonzero(sb[1:] != sb[:-1]) + 1]
    ends = np.r_[starts[1:], len(sb)]
    for s0, s1 in zip(starts, ends):
        idxs = order[s0:s1]
        ts = mjds_tdb[idxs]
        t_min = float(np.min(ts))
        t_max = float(np.max(ts))
        min_candidates = idxs[ts == t_min]
        max_candidates = idxs[ts == t_max]
        min_vecs = [[t_min, *g1[int(k)].tolist(), *g2[int(k)].tolist()] for k in min_candidates]
        max_vecs = [[t_max, *g1[int(k)].tolist(), *g2[int(k)].tolist()] for k in max_candidates]
        min_vec = max(min_vecs, key=_row_worst_norm)
        max_vec = max(max_vecs, key=_row_worst_norm)
        b = int(sb[s0])
        cur = buckets.get(b)
        if cur is None:
            buckets[b] = min_vec + max_vec
        else:
            if t_min < cur[0] or (t_min == cur[0] and _row_worst_norm(min_vec) > _row_worst_norm(cur[:7])):
                cur[:7] = min_vec
            if t_max > cur[7] or (t_max == cur[7] and _row_worst_norm(max_vec) > _row_worst_norm(cur[7:])):
                cur[7:] = max_vec


def evaluate_g4_kernel_continuity(
    kernel_dir: Path,
    *,
    receipt_path: Path | None = None,
    kernel: str = gs.GAIA_FLP_KERNEL,
    span_et: tuple[float, float] = (gs.DR4_SPAN_START_ET, gs.DR4_SPAN_END_ET),
) -> dict:
    """Gate G4: gaia_flp coverage for -123 and exact segment-boundary steps inside DR4 span."""
    spice, SpiceyError = gs.require_spice()
    verified = gs.verify_staged_kernels(kernel_dir, receipt_path=receipt_path, required_kernels=(kernel,))
    spk_path = Path(verified[kernel]["local_path"]).resolve()
    lo_span, hi_span = float(span_et[0]), float(span_et[1])
    coverage = gs.spk_coverage_intervals([spk_path], chain_bodies=(gs.GAIA_NAIF_ID,))
    covering_windows = [(a, b) for a, b in coverage if b >= lo_span and a <= hi_span]
    one_window_covering_span = (
        len(covering_windows) == 1
        and covering_windows[0][0] <= lo_span
        and covering_windows[0][1] >= hi_span
    )
    segs: list[tuple[float, float, np.ndarray]] = []
    try:
        handle = spice.dafopr(str(spk_path))
    except SpiceyError as exc:
        return dict(status="FAIL", reason=f"Failed to open SPK: {exc}")
    try:
        spice.dafbfs(handle)
        while spice.daffna():
            descr = spice.dafgs(5)
            dc, ic = spice.dafus(descr, 2, 6)
            if int(ic[0]) == gs.GAIA_NAIF_ID and float(dc[1]) >= lo_span and float(dc[0]) <= hi_span:
                segs.append((float(dc[0]), float(dc[1]), descr.copy()))
        segs.sort(key=lambda item: (item[0], item[1]))
        n_holes = 0
        max_time_gap_s = 0.0
        max_step_km = 0.0
        worst_boundary_et = None
        for i in range(len(segs) - 1):
            t_left_end = segs[i][1]
            t_right_start = segs[i + 1][0]
            dt = t_right_start - t_left_end
            if dt > max_time_gap_s:
                max_time_gap_s = dt
            if dt > 0.0:
                n_holes += 1
                continue
            t_eval = t_left_end
            _, st_l, _ = spice.spkpvn(handle, segs[i][2], t_eval)
            _, st_r, _ = spice.spkpvn(handle, segs[i + 1][2], t_eval)
            step_km = float(np.linalg.norm(np.asarray(st_r[:3], dtype=np.float64) - np.asarray(st_l[:3], dtype=np.float64)))
            if not math.isfinite(step_km):
                return dict(status="FAIL", reason=f"Nonfinite segment boundary step at ET {t_eval}")
            if step_km >= max_step_km:
                max_step_km = step_km
                worst_boundary_et = t_eval
    except SpiceyError as exc:
        return dict(status="FAIL", reason=f"SPK continuity check failed: {exc}")
    finally:
        spice.dafcls(handle)

    n_boundaries = max(0, len(segs) - 1)
    passed = bool(
        one_window_covering_span
        and n_holes == 0
        and len(segs) >= 1
        and math.isfinite(max_step_km)
        and max_step_km <= GATE_LIMIT_KM
    )
    reason = None
    if not one_window_covering_span:
        reason = f"DR4 span not covered by one continuous window (windows={len(covering_windows)})"
    elif n_holes > 0:
        reason = f"Detected {n_holes} coverage hole(s) inside DR4 span (max gap {max_time_gap_s} s)"
    elif max_step_km > GATE_LIMIT_KM:
        reason = f"Segment boundary step {max_step_km:.6f} km exceeds limit {GATE_LIMIT_KM:.6f} km"
    return dict(
        status="PASS" if passed else "FAIL",
        reason=reason,
        n_total_coverage_windows=len(coverage),
        n_dr4_covering_windows=len(covering_windows),
        n_dr4_segments=len(segs),
        n_boundaries_checked=n_boundaries,
        n_holes_in_dr4=n_holes,
        max_time_gap_s=float(max_time_gap_s),
        max_step_km=float(max_step_km),
        max_step_au=float(max_step_km / gs.AU_KM),
        worst_boundary_et=worst_boundary_et,
        limit_km=GATE_LIMIT_KM,
    )


def evaluate_g5_same_ephemeris(
    kernel_dir: Path,
    de440s_path: Path | None,
    *,
    receipt_path: Path | None = None,
    kernel: str = gs.GAIA_FLP_KERNEL,
    probe_mjd_tdb: float | None = None,
    require_de440s_identity: bool = True,
) -> dict:
    """Gate G5: one DE440s file (one SHA-256) for Earth & Sun; SPICE pool holds only gaia_flp."""
    spice, _ = gs.require_spice()
    if de440s_path is None:
        return dict(status="FAIL", reason="DE440S_UNAVAILABLE")
    try:
        de440s = gs.DE440sEphemeris(de440s_path, verify_pin=False)
    except gs.GaiaSpiceError as exc:
        return dict(status="FAIL", reason=f"DE440s load failed: {exc}")
    if require_de440s_identity and not de440s.is_de440s():
        return dict(
            status="FAIL",
            reason=(
                "NOT_DE440S_KERNEL: provided planetary SPK byte size or SHA-256 does not match "
                "pinned staged DE440s"
            ),
            de440s_path=str(de440s.path),
            de440s_sha256=de440s.sha256,
            de440s_bytes=de440s.bytes,
            expected_de440s_sha256=gs.STAGED_DE440S_SHA256,
            expected_de440s_bytes=gs.STAGED_DE440S_BYTES,
        )
    mjd = float(0.5 * (gs.DR4_SPAN_START_MJD_TDB + gs.DR4_SPAN_END_MJD_TDB)) if probe_mjd_tdb is None else float(probe_mjd_tdb)
    pool_ok = False
    extra_kernel_refused = False
    earth_sun_same_file = False
    loaded_during_eval: list[tuple[str, str]] = []
    try:
        with gs.GaiaGeocentricTrajectory(
            kernel_dir,
            receipt_path=receipt_path,
            kernel=kernel,
            enforce_dr4_span=probe_mjd_tdb is None,
            reconstructed_end_mjd_tdb=gs.RECONSTRUCTED_END_MJD_TDB if probe_mjd_tdb is None else None,
        ) as geo:
            loaded_during_eval = gs.loaded_spice_kernels()
            pool_ok = loaded_during_eval == [(str(geo.kernel_path), "SPK")]
            # Evaluate both Earth (for Gaia) and Sun (for asteroids) from the exact same DE440s object.
            e_pos, _ = de440s.earth_states_mjd(np.array([mjd], dtype=np.float64))
            s_pos, _ = de440s.sun_states_mjd(np.array([mjd], dtype=np.float64))
            # Verify Earth (399) is NOT EMB (3): Earth-to-EMB distance is ~4,332-4,941 km (>= MIN_EARTH_VS_EMB_KM).
            SPK = gs.require_jplephem()
            spk = SPK.open(str(de440s.path))
            try:
                jd1 = np.array([gs.JD_MJD_OFFSET], dtype=np.float64)
                jd2 = np.array([mjd], dtype=np.float64)
                emb_pos_au = spk[gs.SSB_NAIF_ID, gs.EMB_NAIF_ID].compute(jd1, jd2).T / gs.AU_KM
            finally:
                spk.close()
            earth_vs_emb_km = float(np.linalg.norm((e_pos - emb_pos_au) * gs.AU_KM))
            # Verify Astropy DE440s evaluation did NOT touch CSPICE pool.
            pool_still_ok = gs.loaded_spice_kernels() == [(str(geo.kernel_path), "SPK")]
            earth_sun_same_file = bool(
                np.isfinite(e_pos).all()
                and np.isfinite(s_pos).all()
                and pool_still_ok
                and earth_vs_emb_km >= MIN_EARTH_VS_EMB_KM
            )
            # Verify an extra planetary kernel in the SPICE pool is actively refused.
            spice.furnsh(str(de440s.path))
            try:
                try:
                    geo.state_mjd(mjd)
                except gs.GaiaSpiceError:
                    extra_kernel_refused = True
            finally:
                spice.unload(str(de440s.path))
    except Exception as exc:
        return dict(
            status="FAIL",
            reason=f"G5 check error: {exc}",
            de440s_sha256=de440s.sha256,
        )
    passed = bool(pool_ok and earth_sun_same_file and extra_kernel_refused)
    reason = None
    if not pool_ok:
        reason = f"Unexpected SPICE pool contents: {loaded_during_eval!r}"
    elif not earth_sun_same_file:
        reason = (
            f"Earth/Sun DE440s evaluation failed or Earth-vs-EMB distance "
            f"{earth_vs_emb_km:.3f} km < {MIN_EARTH_VS_EMB_KM:.1f} km"
        )
    elif not extra_kernel_refused:
        reason = "Provider failed to refuse extra planetary kernel in SPICE pool"
    return dict(
        status="PASS" if passed else "FAIL",
        reason=reason,
        de440s_path=str(de440s.path),
        de440s_sha256=de440s.sha256,
        de440s_bytes=de440s.bytes,
        expected_de440s_sha256=gs.STAGED_DE440S_SHA256,
        expected_de440s_bytes=gs.STAGED_DE440S_BYTES,
        earth_sha256=de440s.sha256,
        sun_sha256=de440s.sha256,
        earth_vs_emb_km=float(earth_vs_emb_km),
        min_earth_vs_emb_km=MIN_EARTH_VS_EMB_KM,
        spice_pool_kernels=loaded_during_eval,
        extra_planetary_kernel_refused=extra_kernel_refused,
    )


def evaluate_g6_bounds(
    kernel_dir: Path,
    *,
    receipt_path: Path | None = None,
    kernel: str = gs.GAIA_FLP_KERNEL,
    span_mjd_tdb: tuple[float, float] = (gs.DR4_SPAN_START_MJD_TDB, gs.DR4_SPAN_END_MJD_TDB),
    reconstructed_end_mjd_tdb: float = gs.RECONSTRUCTED_END_MJD_TDB,
) -> dict:
    """Gate G6: refuse epochs outside DR4 span, non-finite, or after 2025-03-28 (predicted part)."""
    lo_mjd, hi_mjd = float(span_mjd_tdb[0]), float(span_mjd_tdb[1])
    rec_end = float(reconstructed_end_mjd_tdb)
    dr4_probes = {
        "before_dr4_1s": lo_mjd - G6_ONE_SECOND_D,
        "before_dr4_1d": lo_mjd - G6_ONE_DAY_D,
        "at_dr4_end_exclusive": hi_mjd,
        "after_dr4_1d": hi_mjd + G6_ONE_DAY_D,
        "at_reconstructed_end_2025_03_28": rec_end,
        "after_reconstructed_end_1yr": rec_end + G6_ONE_YEAR_D,
        "nan": float("nan"),
        "pos_inf": float("inf"),
        "neg_inf": float("-inf"),
    }
    results: dict[str, bool] = {}
    with gs.GaiaGeocentricTrajectory(
        kernel_dir,
        receipt_path=receipt_path,
        kernel=kernel,
        enforce_dr4_span=True,
        span_mjd_tdb=(lo_mjd, hi_mjd),
        reconstructed_end_mjd_tdb=rec_end,
    ) as geo:
        for label, mjd in dr4_probes.items():
            refused = False
            try:
                geo.state_mjd(mjd)
            except gs.GaiaSpiceError:
                refused = True
            results[label] = refused
        cov_lo_et, cov_hi_et = geo.coverage_et[0][0], geo.coverage_et[-1][1]

    # Also test with enforce_dr4_span=False so 2025-03-28 and kernel bounds are enforced independently.
    with gs.GaiaGeocentricTrajectory(
        kernel_dir,
        receipt_path=receipt_path,
        kernel=kernel,
        enforce_dr4_span=False,
        reconstructed_end_mjd_tdb=rec_end,
    ) as geo_full:
        for label, mjd in (
            ("predicted_part_without_dr4_span_at_2025_03_28", rec_end),
            ("predicted_part_without_dr4_span_plus_1yr", rec_end + G6_ONE_YEAR_D),
            ("before_kernel_coverage_1s", float(gs.et_to_mjd_tdb(cov_lo_et - 1.0))),
        ):
            refused = False
            try:
                geo_full.state_mjd(mjd)
            except gs.GaiaSpiceError:
                refused = True
            results[label] = refused

    with gs.GaiaGeocentricTrajectory(
        kernel_dir,
        receipt_path=receipt_path,
        kernel=kernel,
        enforce_dr4_span=False,
        reconstructed_end_mjd_tdb=None,
    ) as geo_cov:
        refused = False
        try:
            geo_cov.state_et(cov_hi_et + 1.0)
        except gs.GaiaSpiceError:
            refused = True
        results["after_kernel_coverage_1s"] = refused

    failed_probes = [k for k, ok in results.items() if not ok]
    return dict(
        status="PASS" if not failed_probes else "FAIL",
        reason=None if not failed_probes else f"Bounds probes not refused: {failed_probes}",
        probes_refused=results,
        dr4_span_utc=[gs.DR4_SPAN_START_UTC, gs.DR4_SPAN_END_UTC],
        reconstructed_end_utc=gs.GAIA_FLP_RECONSTRUCTED_END_UTC,
    )


def evaluate_sso_parquet_shard(
    parquet_source,
    *,
    file_index: int,
    file_path: str,
    file_receipt_sha256: str,
    kernel_dir: Path,
    de440s_path: Path | None,
    receipt_path: Path | None = None,
    kernel: str = gs.GAIA_FLP_KERNEL,
    enforce_dr4_span: bool = True,
    span_mjd_tdb: tuple[float, float] | None = None,
    reconstructed_end_mjd_tdb: float | None = gs.RECONSTRUCTED_END_MJD_TDB,
    batch_size: int = mo.GAIA_SSO_BATCH,
) -> dict:
    """Evaluate one SsoObservation Parquet file row by row for G1, G2 (raw + hull), and G3 buckets."""
    t0 = time.monotonic()
    with pq.ParquetFile(parquet_source, page_checksum_verification=True) as pf:
        schema = pf.schema_arrow
        expected_rows = int(pf.metadata.num_rows)
        for col in SSO_BARY_POS_COLUMNS:
            if schema.names.count(col) != 1 or schema.field(col).type != pa.float64():
                raise mo.GaiaSSOError(f"Missing or invalid barycentric column {col!r} in {file_path}")
        geo_schema_ok = all(
            schema.names.count(col) == 1 and schema.field(col).type == pa.float64()
            for col in SSO_GEO_POS_COLUMNS
        )
        g1_unavailable_reason = None if geo_schema_ok else "MISSING_OR_INVALID_GEOCENTRIC_COLUMNS"
        read_cols = list(SSO_BARY_POS_COLUMNS) + (list(SSO_GEO_POS_COLUMNS) if geo_schema_ok else [])

        de440s = gs.DE440sEphemeris(de440s_path) if de440s_path is not None else None
        n_rows = 0
        g1_max_km = 0.0
        g1_max_unscaled_tcb_km = 0.0
        g2_raw_max_km = 0.0
        g2_sum_dp_km = np.zeros(3, dtype=np.float64)
        g2_hull_parts: list[np.ndarray] = []
        gap_buckets: dict[int, list[float]] = {}

        with gs.GaiaGeocentricTrajectory(
            kernel_dir,
            receipt_path=receipt_path,
            kernel=kernel,
            enforce_dr4_span=enforce_dr4_span,
            span_mjd_tdb=span_mjd_tdb,
            reconstructed_end_mjd_tdb=reconstructed_end_mjd_tdb,
        ) as geo:
            gaia_flp_sha256 = geo.kernel_sha256
            for batch in pf.iter_batches(columns=read_cols, batch_size=batch_size):
                bary_cols = [batch.column(i) for i in range(4)]
                if any(c.null_count for c in bary_cols):
                    raise mo.GaiaSSOError(f"Null barycentric Gaia state in {file_path}")
                bary_arr = np.column_stack([c.to_numpy(zero_copy_only=True) for c in bary_cols])
                if not np.isfinite(bary_arr).all():
                    raise mo.GaiaSSOError(f"Nonfinite barycentric Gaia state in {file_path}")

                mjds_tdb, sso_bary_tdb_au = _tcb_to_tdb_mjd_and_scale(bary_arr[:, 0], bary_arr[:, 1:4])
                sp_geo_au = geo.positions_mjd(mjds_tdb)

                dp_g1_km = None
                if g1_unavailable_reason is None:
                    geo_cols = [batch.column(i) for i in range(4, 7)]
                    if any(c.null_count for c in geo_cols):
                        g1_unavailable_reason = "NULL_GEOCENTRIC_GAIA_VALUES"
                    else:
                        sso_geo_tcb_au = np.column_stack([c.to_numpy(zero_copy_only=True) for c in geo_cols])
                        if not np.isfinite(sso_geo_tcb_au).all():
                            g1_unavailable_reason = "NONFINITE_GEOCENTRIC_GAIA_VALUES"
                        else:
                            sso_geo_tdb_au = sso_geo_tcb_au * (1.0 - mo.TCB_LB)
                            dp_g1_km = (sp_geo_au - sso_geo_tdb_au) * gs.AU_KM
                            g1_batch_max = float(np.max(np.linalg.norm(dp_g1_km, axis=1)))
                            if g1_batch_max > g1_max_km:
                                g1_max_km = g1_batch_max
                            g1_unscaled_max = float(
                                np.max(np.linalg.norm((sp_geo_au - sso_geo_tcb_au) * gs.AU_KM, axis=1))
                            )
                            if g1_unscaled_max > g1_max_unscaled_tcb_km:
                                g1_max_unscaled_tcb_km = g1_unscaled_max

                dp_g2_km = None
                if de440s is not None:
                    earth_au = de440s.earth_positions_mjd(mjds_tdb)
                    dp_g2_km = (earth_au + sp_geo_au - sso_bary_tdb_au) * gs.AU_KM
                    g2_sum_dp_km += dp_g2_km.sum(axis=0, dtype=np.float64)
                    raw_max = float(np.max(np.linalg.norm(dp_g2_km, axis=1)))
                    if raw_max > g2_raw_max_km:
                        g2_raw_max_km = raw_max
                    g2_hull_parts.append(extreme_vertices_3d(dp_g2_km))

                _update_gap_buckets(gap_buckets, mjds_tdb, dp_g1_km, dp_g2_km)
                n_rows += len(batch)

        if n_rows != expected_rows or n_rows == 0:
            raise mo.GaiaSSOError(f"Row count mismatch in {file_path}: read {n_rows}, expected {expected_rows}")

    g2_hull = (
        extreme_vertices_3d(np.vstack(g2_hull_parts)).tolist()
        if g2_hull_parts
        else None
    )
    elapsed_s = round(time.monotonic() - t0, 3)
    return dict(
        schema_version=GATE_SCHEMA_VERSION,
        file_index=int(file_index),
        file_path=str(file_path),
        file_receipt_sha256=str(file_receipt_sha256),
        gaia_flp_sha256=gaia_flp_sha256,
        de440s_sha256=de440s.sha256 if de440s is not None else None,
        n_rows=int(n_rows),
        g1_schema_ok=bool(geo_schema_ok),
        g1_unavailable_reason=g1_unavailable_reason,
        g1_max_km=None if g1_unavailable_reason is not None else float(g1_max_km),
        g1_max_unscaled_tcb_km=None if g1_unavailable_reason is not None else float(g1_max_unscaled_tcb_km),
        g2_available=de440s is not None,
        g2_raw_max_km=None if de440s is None else float(g2_raw_max_km),
        g2_sum_dp_km=None if de440s is None else g2_sum_dp_km.tolist(),
        g2_hull_vertices_km=g2_hull,
        gap_buckets_b64=_encode_gap_buckets(gap_buckets),
        elapsed_seconds=elapsed_s,
    )


def _merge_gap_buckets_and_evaluate_g3(
    shards: list[dict],
    g2_mean_dp_km: np.ndarray | None,
    *,
    g1_available: bool,
    g2_available: bool,
) -> dict:
    """Merge per-shard time buckets to find exact global >0.25 d gaps and evaluate G3."""
    merged: dict[int, np.ndarray] = {}
    for shard in shards:
        for b, vec in _decode_gap_buckets(shard.get("gap_buckets_b64", "")).items():
            cur = merged.get(b)
            if cur is None:
                merged[b] = vec
            else:
                if vec[0] < cur[0] or (vec[0] == cur[0] and _row_worst_norm(vec[:7]) > _row_worst_norm(cur[:7])):
                    cur[:7] = vec[:7]
                if vec[7] > cur[7] or (vec[7] == cur[7] and _row_worst_norm(vec[7:]) > _row_worst_norm(cur[7:])):
                    cur[7:] = vec[7:]
    keys = sorted(merged)
    gaps: list[dict] = []
    g1_max_edge_km = 0.0
    g1_max_delta_km = 0.0
    g2_max_edge_km = 0.0
    g2_max_delta_km = 0.0
    for i in range(len(keys) - 1):
        left = merged[keys[i]][7:]   # [t_max, g1(3), g2(3)]
        right = merged[keys[i + 1]][:7]  # [t_min, g1(3), g2(3)]
        width_d = float(right[0] - left[0])
        if width_d <= mo.GAIA_SSO_MAX_GAP_D:
            continue
        entry: dict = dict(
            gap_index=len(gaps) + 1,
            width_tdb_d=width_d,
            left_mjd_tdb=float(left[0]),
            right_mjd_tdb=float(right[0]),
        )
        if g1_available:
            g1_l, g1_r = left[1:4], right[1:4]
            e_l = float(np.linalg.norm(g1_l))
            e_r = float(np.linalg.norm(g1_r))
            d_lr = float(np.linalg.norm(g1_r - g1_l))
            g1_max_edge_km = max(g1_max_edge_km, e_l, e_r)
            g1_max_delta_km = max(g1_max_delta_km, d_lr)
            entry.update(g1_left_km=e_l, g1_right_km=e_r, g1_delta_km=d_lr)
        if g2_available and g2_mean_dp_km is not None:
            g2_l, g2_r = left[4:7], right[4:7]
            e_l = float(np.linalg.norm(g2_l - g2_mean_dp_km))
            e_r = float(np.linalg.norm(g2_r - g2_mean_dp_km))
            d_lr = float(np.linalg.norm(g2_r - g2_l))
            g2_max_edge_km = max(g2_max_edge_km, e_l, e_r)
            g2_max_delta_km = max(g2_max_delta_km, d_lr)
            entry.update(g2_left_km=e_l, g2_right_km=e_r, g2_delta_km=d_lr)
        gaps.append(entry)

    if not g1_available or not g2_available or g2_mean_dp_km is None:
        reasons = []
        if not g1_available:
            reasons.append("G1_UNAVAILABLE")
        if not g2_available or g2_mean_dp_km is None:
            reasons.append("DE440S_UNAVAILABLE")
        return dict(
            status="FAIL",
            reason="; ".join(reasons),
            n_gaps=len(gaps),
            n_edges=2 * len(gaps),
            g1_max_edge_km=float(g1_max_edge_km) if g1_available else None,
            g1_max_delta_km=float(g1_max_delta_km) if g1_available else None,
            g2_max_edge_km=None,
            g2_max_delta_km=None,
            limit_km=GATE_LIMIT_KM,
            gaps=gaps,
        )

    all_ok = (
        g1_max_edge_km <= GATE_LIMIT_KM
        and g1_max_delta_km <= GATE_LIMIT_KM
        and g2_max_edge_km <= GATE_LIMIT_KM
        and g2_max_delta_km <= GATE_LIMIT_KM
    )
    reason = None if all_ok else (
        f"Gap edge or step exceeded limit {GATE_LIMIT_KM:.6f} km "
        f"(g1_edge={g1_max_edge_km:.6f}, g1_delta={g1_max_delta_km:.6f}, "
        f"g2_edge={g2_max_edge_km:.6f}, g2_delta={g2_max_delta_km:.6f})"
    )
    return dict(
        status="PASS" if all_ok else "FAIL",
        reason=reason,
        n_gaps=len(gaps),
        n_edges=2 * len(gaps),
        g1_max_edge_km=float(g1_max_edge_km),
        g1_max_delta_km=float(g1_max_delta_km),
        g2_max_edge_km=float(g2_max_edge_km),
        g2_max_delta_km=float(g2_max_delta_km),
        limit_km=GATE_LIMIT_KM,
        gaps=gaps,
    )


def merge_gate_results(
    shards: list[dict],
    *,
    n_files_total: int,
    sso_index_receipt_sha256: str,
    spice_receipt_sha256: str,
    gaia_flp_sha256: str,
    de440s_sha256: str | None,
    g4: dict,
    g5: dict,
    g6: dict,
    code_hashes: dict[str, dict[str, str]] | None = None,
) -> dict:
    """Combine shard summaries with G4, G5, G6 into the canonical gate result record."""
    if not shards:
        raise ValueError("Cannot merge empty shard list")
    shards_sorted = sorted(shards, key=lambda s: int(s["file_index"]))
    total_rows = int(sum(int(s["n_rows"]) for s in shards_sorted))
    if total_rows <= 0:
        raise ValueError("Total row count must be positive")
    for s in shards_sorted:
        if s.get("gaia_flp_sha256") != gaia_flp_sha256:
            raise ValueError(f"Shard {s.get('file_index')} gaia_flp_sha256 mismatch")
        if s.get("de440s_sha256") != de440s_sha256:
            raise ValueError(f"Shard {s.get('file_index')} de440s_sha256 mismatch")

    g1_reasons = sorted({s["g1_unavailable_reason"] for s in shards_sorted if s.get("g1_unavailable_reason")})
    if g1_reasons:
        g1 = dict(
            status="FAIL",
            reason="; ".join(g1_reasons),
            n_rows=total_rows,
            max_diff_km=None,
            max_diff_unscaled_tcb_km=None,
            limit_km=GATE_LIMIT_KM,
        )
    else:
        g1_max_km = max(float(s["g1_max_km"]) for s in shards_sorted)
        g1_unscaled_km = max(float(s["g1_max_unscaled_tcb_km"]) for s in shards_sorted)
        g1_pass = bool(math.isfinite(g1_max_km) and g1_max_km <= GATE_LIMIT_KM)
        g1 = dict(
            status="PASS" if g1_pass else "FAIL",
            reason=None if g1_pass else f"G1 max {g1_max_km:.6f} km exceeds limit {GATE_LIMIT_KM:.6f} km",
            n_rows=total_rows,
            max_diff_km=float(g1_max_km),
            max_diff_au=float(g1_max_km / gs.AU_KM),
            max_diff_unscaled_tcb_km=float(g1_unscaled_km),
            limit_km=GATE_LIMIT_KM,
        )

    g2_available = de440s_sha256 is not None and all(bool(s.get("g2_available")) for s in shards_sorted)
    g2_mean_vec: np.ndarray | None = None
    if not g2_available:
        g2 = dict(
            status="FAIL",
            reason="DE440S_UNAVAILABLE",
            n_rows=total_rows,
            mean_vector_km=None,
            mean_norm_km=None,
            max_diff_mean_removed_km=None,
            max_diff_mean_removed_au=None,
            max_diff_raw_km=None,
            max_diff_raw_au=None,
            raw_passes_limit=False,
            limit_km=GATE_LIMIT_KM,
        )
    else:
        sum_dp = np.sum([np.asarray(s["g2_sum_dp_km"], dtype=np.float64) for s in shards_sorted], axis=0)
        g2_mean_vec = sum_dp / float(total_rows)
        all_verts = np.vstack([np.asarray(s["g2_hull_vertices_km"], dtype=np.float64) for s in shards_sorted])
        g2_max_km = float(np.max(np.linalg.norm(all_verts - g2_mean_vec[None, :], axis=1)))
        g2_raw_max_km = max(float(s["g2_raw_max_km"]) for s in shards_sorted)
        g2_pass = bool(math.isfinite(g2_max_km) and g2_max_km <= GATE_LIMIT_KM)
        g2 = dict(
            status="PASS" if g2_pass else "FAIL",
            reason=None if g2_pass else f"G2 max (mean removed) {g2_max_km:.6f} km exceeds limit {GATE_LIMIT_KM:.6f} km",
            n_rows=total_rows,
            mean_vector_km=g2_mean_vec.tolist(),
            mean_norm_km=float(np.linalg.norm(g2_mean_vec)),
            max_diff_mean_removed_km=float(g2_max_km),
            max_diff_mean_removed_au=float(g2_max_km / gs.AU_KM),
            max_diff_raw_km=float(g2_raw_max_km),
            max_diff_raw_au=float(g2_raw_max_km / gs.AU_KM),
            raw_passes_limit=bool(math.isfinite(g2_raw_max_km) and g2_raw_max_km <= GATE_LIMIT_KM),
            limit_km=GATE_LIMIT_KM,
        )

    g3 = _merge_gap_buckets_and_evaluate_g3(
        shards_sorted, g2_mean_vec, g1_available=not g1_reasons, g2_available=g2_available
    )
    gates = dict(G1=g1, G2=g2, G3=g3, G4=g4, G5=g5, G6=g6)
    complete = len(shards_sorted) == int(n_files_total) and int(n_files_total) > 0
    all_gates_pass = all(gates[name].get("status") == "PASS" for name in REQUIRED_GATES)
    overall_status = "PASS" if (complete and all_gates_pass) else "FAIL"
    file_hashes = dict(
        gaia_flp=gaia_flp_sha256,
        de440s=de440s_sha256,
        spice_receipt=spice_receipt_sha256,
        sso_index_receipt=sso_index_receipt_sha256,
    )
    return dict(
        schema_version=GATE_SCHEMA_VERSION,
        generated_utc=datetime.now(timezone.utc).isoformat(),
        scope="COMPLETE" if complete else "PARTIAL",
        n_files_processed=len(shards_sorted),
        n_files_total=int(n_files_total),
        total_rows=total_rows,
        limit_au=GATE_LIMIT_AU,
        limit_km=GATE_LIMIT_KM,
        file_hashes=file_hashes,
        sso_index_receipt_sha256=sso_index_receipt_sha256,
        code_hashes=compute_code_hashes() if code_hashes is None else code_hashes,
        gates=gates,
        overall_status=overall_status,
        shards=[
            dict(
                file_index=int(s["file_index"]),
                file_path=s["file_path"],
                file_receipt_sha256=s["file_receipt_sha256"],
                n_rows=int(s["n_rows"]),
                elapsed_seconds=s.get("elapsed_seconds"),
            )
            for s in shards_sorted
        ],
    )


def accepted(
    record: dict,
    loaded_files: dict[str, str],
    *,
    expected_code_hashes: dict[str, dict[str, str]] | None = None,
) -> bool:
    """Return True ONLY if every gate G1-G6 passed on COMPLETE data AND all hashes match."""
    if not isinstance(record, dict) or not isinstance(loaded_files, dict):
        return False
    if record.get("schema_version") != GATE_SCHEMA_VERSION:
        return False
    if record.get("scope") != "COMPLETE":
        return False
    n_proc = record.get("n_files_processed")
    n_tot = record.get("n_files_total")
    if type(n_proc) is not int or type(n_tot) is not int or n_tot <= 0 or n_proc != n_tot:
        return False
    if record.get("limit_au") != GATE_LIMIT_AU:
        return False
    if record.get("overall_status") != "PASS":
        return False
    gates = record.get("gates")
    if not isinstance(gates, dict):
        return False
    for name in REQUIRED_GATES:
        gate = gates.get(name)
        if not isinstance(gate, dict) or gate.get("status") != "PASS":
            return False
    # Per research/delegated_vote_20261208_h2.txt:122-123,138-139, G2 must always report
    # the removed mean vector and the raw (not mean-removed) maximum difference.
    g2_gate = gates["G2"]
    mean_vec = g2_gate.get("mean_vector_km")
    raw_max = g2_gate.get("max_diff_raw_km")
    if (
        not isinstance(mean_vec, list)
        or len(mean_vec) != 3
        or not all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(float(v)) for v in mean_vec)
        or not isinstance(raw_max, (int, float))
        or isinstance(raw_max, bool)
        or not math.isfinite(float(raw_max))
        or float(raw_max) < 0.0
    ):
        return False
    file_hashes = record.get("file_hashes")
    if not isinstance(file_hashes, dict):
        return False
    sso_idx = record.get("sso_index_receipt_sha256")
    if not isinstance(sso_idx, str) or not gs.SHA256_RE.fullmatch(sso_idx):
        return False
    if file_hashes.get("sso_index_receipt") != sso_idx:
        return False
    # Both gaia_flp and de440s hashes are mandatory in loaded_files and must match exactly;
    # de440s is additionally pinned to our staged bucket copy (r407 L2).
    for req_key in ("gaia_flp", "de440s"):
        lv = loaded_files.get(req_key)
        rv = file_hashes.get(req_key)
        if not (isinstance(lv, str) and isinstance(rv, str) and gs.SHA256_RE.fullmatch(lv) and lv == rv):
            return False
    if file_hashes.get("de440s") != gs.STAGED_DE440S_SHA256:
        return False
    for key, val in loaded_files.items():
        rv = file_hashes.get(key)
        if not (isinstance(val, str) and isinstance(rv, str) and gs.SHA256_RE.fullmatch(val) and val == rv):
            return False
    expected_code = compute_code_hashes() if expected_code_hashes is None else expected_code_hashes
    rec_code = record.get("code_hashes")
    if not isinstance(rec_code, dict) or rec_code != expected_code:
        return False
    return True


def _gcs_write_create_only(gs_uri: str, payload: dict) -> None:
    """Write a JSON object create-only (--if-generation-match=0) to gs://... (rule 22)."""
    target = release_prefix(gs_uri)
    body = (json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")
    upload_stream(gcloud(), target, lambda sink: sink.write(body))


def _shard_worker(task: dict) -> dict:
    """Process-pool worker evaluating one staged SsoObservation file from the bucket."""
    store = bucket.GCS()
    verified = bucket.Verified(
        path=task["file_path"],
        generation=task["generation"],
        md5=task["info_md5"],
        size=task["info_size"],
    )
    res = evaluate_sso_parquet_shard(
        bucket.Ranges(store, verified),
        file_index=task["file_index"],
        file_path=task["file_path"],
        file_receipt_sha256=task["file_receipt_sha256"],
        kernel_dir=Path(task["kernel_dir"]),
        de440s_path=None if task["de440s_path"] is None else Path(task["de440s_path"]),
    )
    res["code_hashes"] = task["code_hashes"]
    res["sso_index_receipt_sha256"] = task["sso_index_receipt_sha256"]
    ckpt_path = Path(task["checkpoint_path"])
    ckpt_path.parent.mkdir(parents=True, exist_ok=True)
    mo.write_json(ckpt_path, res)
    if task.get("gcs_shard_uri"):
        _gcs_write_create_only(task["gcs_shard_uri"], res)
    return res


def _is_finite_number(val: object) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val))


def _is_valid_checkpoint(
    data: object,
    *,
    file_index: int,
    file_path: str,
    gaia_flp_sha256: str,
    de440s_sha256: str | None,
    sso_index_receipt_sha256: str,
    code_hashes: dict,
) -> bool:
    if not isinstance(data, dict):
        return False
    if (
        data.get("schema_version") != GATE_SCHEMA_VERSION
        or type(data.get("file_index")) is not int
        or data.get("file_index") != int(file_index)
        or data.get("file_path") != file_path
        or data.get("gaia_flp_sha256") != gaia_flp_sha256
        or data.get("de440s_sha256") != de440s_sha256
        or data.get("sso_index_receipt_sha256") != sso_index_receipt_sha256
        or data.get("code_hashes") != code_hashes
    ):
        return False
    file_sha = data.get("file_receipt_sha256")
    if not isinstance(file_sha, str) or not gs.SHA256_RE.fullmatch(file_sha):
        return False
    n_rows = data.get("n_rows")
    if type(n_rows) is not int or n_rows <= 0:
        return False
    if not isinstance(data.get("g1_schema_ok"), bool):
        return False
    if data.get("g1_unavailable_reason") is None:
        if not (_is_finite_number(data.get("g1_max_km")) and float(data["g1_max_km"]) >= 0.0):
            return False
        if not (_is_finite_number(data.get("g1_max_unscaled_tcb_km")) and float(data["g1_max_unscaled_tcb_km"]) >= 0.0):
            return False
    g2_avail = data.get("g2_available")
    if not isinstance(g2_avail, bool) or g2_avail != (de440s_sha256 is not None):
        return False
    if g2_avail:
        if not (_is_finite_number(data.get("g2_raw_max_km")) and float(data["g2_raw_max_km"]) >= 0.0):
            return False
        sum_dp = data.get("g2_sum_dp_km")
        if not (isinstance(sum_dp, list) and len(sum_dp) == 3 and all(_is_finite_number(v) for v in sum_dp)):
            return False
        verts = data.get("g2_hull_vertices_km")
        if not (
            isinstance(verts, list)
            and len(verts) > 0
            and all(isinstance(v, list) and len(v) == 3 and all(_is_finite_number(x) for x in v) for v in verts)
        ):
            return False
    buckets_b64 = data.get("gap_buckets_b64")
    if not isinstance(buckets_b64, str):
        return False
    try:
        _decode_gap_buckets(buckets_b64)
    except (ValueError, zlib.error):
        return False
    return True


def _load_valid_local_checkpoint(
    ckpt_path: Path,
    *,
    file_index: int,
    file_path: str,
    gaia_flp_sha256: str,
    de440s_sha256: str | None,
    sso_index_receipt_sha256: str,
    code_hashes: dict,
) -> dict | None:
    if not ckpt_path.is_file():
        return None
    try:
        data = json.loads(ckpt_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        raise ValueError(f"Corrupt existing local checkpoint at {ckpt_path} (refusing to overwrite): {exc}") from exc
    if not _is_valid_checkpoint(
        data,
        file_index=file_index,
        file_path=file_path,
        gaia_flp_sha256=gaia_flp_sha256,
        de440s_sha256=de440s_sha256,
        sso_index_receipt_sha256=sso_index_receipt_sha256,
        code_hashes=code_hashes,
    ):
        raise ValueError(f"Invalid or mismatched existing local checkpoint at {ckpt_path} (refusing to overwrite)")
    return data


def _load_valid_gcs_checkpoint(
    store: bucket.GCS,
    gcs_uri: str,
    *,
    file_index: int,
    file_path: str,
    gaia_flp_sha256: str,
    de440s_sha256: str | None,
    sso_index_receipt_sha256: str,
    code_hashes: dict,
) -> dict | None:
    """Load and verify an existing GCS shard checkpoint; return None only when absent, fail closed if corrupt."""
    try:
        raw = store.small(gcs_uri, MAX_SHARD_CHECKPOINT_BYTES)
    except bucket.MissingMetadata:
        return None
    except bucket.Unavailable as exc:
        raise ValueError(f"Failed to read existing GCS checkpoint {gcs_uri}: {exc}") from exc
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise ValueError(f"Corrupt existing GCS checkpoint at {gcs_uri} (refusing to overwrite): {exc}") from exc
    if not _is_valid_checkpoint(
        data,
        file_index=file_index,
        file_path=file_path,
        gaia_flp_sha256=gaia_flp_sha256,
        de440s_sha256=de440s_sha256,
        sso_index_receipt_sha256=sso_index_receipt_sha256,
        code_hashes=code_hashes,
    ):
        raise ValueError(f"Invalid or mismatched existing GCS checkpoint at {gcs_uri} (refusing to overwrite)")
    return data


def _resolve_staged_de440s(
    de440s_arg: str, store: bucket.GCS, checkpoint_dir: Path
) -> tuple[Path | None, str | None]:
    """Resolve and strictly verify our pinned staged DE440s copy (never downloads from NAIF)."""
    raw = str(de440s_arg).strip()
    if raw.lower() == "none":
        return None, None
    if raw.startswith("gs://"):
        if raw != gs.STAGED_DE440S_URI:
            raise gs.GaiaSpiceError(
                f"Refusing non-pinned DE440s bucket URI {raw!r}; expected {gs.STAGED_DE440S_URI!r}"
            )
        local_path = (checkpoint_dir / "de440s.bsp").resolve()
        if local_path.is_file():
            de440s = gs.DE440sEphemeris(local_path)
            return de440s.path, de440s.sha256
        data = store.small(gs.STAGED_DE440S_URI, gs.STAGED_DE440S_BYTES)
        if len(data) != gs.STAGED_DE440S_BYTES or hashlib.sha256(data).hexdigest() != gs.STAGED_DE440S_SHA256:
            raise gs.GaiaSpiceError(
                f"Staged bucket DE440s {gs.STAGED_DE440S_URI} failed size/SHA-256 verification"
            )
        local_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = local_path.with_suffix(".bsp.tmp")
        tmp_path.write_bytes(data)
        tmp_path.replace(local_path)
        de440s = gs.DE440sEphemeris(local_path)
        return de440s.path, de440s.sha256
    local_path = Path(raw)
    if not local_path.is_file():
        raise gs.GaiaSpiceError(
            f"Missing local DE440s file {raw!r}. Pass a local verified copy of {gs.STAGED_DE440S_URI} "
            f"(or that gs:// URI directly, or 'none'); per-VM NAIF downloads are forbidden."
        )
    de440s = gs.DE440sEphemeris(local_path)
    return de440s.path, de440s.sha256


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run H2 Gaia SPICE + DE440s acceptance gates G1-G6.")
    parser.add_argument("--kernels", type=Path, required=True, help="Verified local GaiaSPICE kernel directory.")
    parser.add_argument(
        "--de440s",
        default=gs.STAGED_DE440S_URI,
        help=(
            "Verified local path to staged de440s.bsp, the pinned bucket URI "
            f"{gs.STAGED_DE440S_URI}, or 'none' (fail-closed probe)."
        ),
    )
    parser.add_argument("--checkpoint-dir", type=Path, required=True, help="Local directory for per-file checkpoints.")
    parser.add_argument("--out", required=True, help="Output JSON file path or create-only gs:// prefix.")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help="Process workers (CSPICE is not thread-safe).")
    parser.add_argument("--shard-index", type=int, default=None, help="Shard index (defaults to SHARD_INDEX env).")
    parser.add_argument("--shard-count", type=int, default=None, help="Shard count (defaults to SHARD_COUNT env).")
    parser.add_argument("--max-files", type=int, default=None, help="Process only the first N files (for probe runs).")
    parser.add_argument("--merge-only", action="store_true", help="Merge existing shard checkpoints without reading bucket Parquet.")
    args = parser.parse_args(argv)
    if args.workers < 1:
        parser.error("--workers must be >= 1")

    shard_index = args.shard_index if args.shard_index is not None else (
        int(os.environ["SHARD_INDEX"]) if "SHARD_INDEX" in os.environ else 0
    )
    shard_count = args.shard_count if args.shard_count is not None else (
        int(os.environ["SHARD_COUNT"]) if "SHARD_COUNT" in os.environ else 1
    )
    if not (0 <= shard_index < shard_count):
        parser.error(f"Invalid shard specification: index={shard_index}, count={shard_count}")

    t_start = time.monotonic()
    verified_kernels = gs.verify_staged_kernels(args.kernels, required_kernels=gs.GEOCENTRIC_KERNELS)
    gaia_flp_sha256 = verified_kernels[gs.GAIA_FLP_KERNEL]["sha256"]
    spice_receipt_sha256 = gs.sha256_file(args.kernels / gs.DEFAULT_RECEIPT_REL)
    code_hashes = compute_code_hashes()

    store = bucket.GCS()
    product = full.PRODUCTS["SsoObservation"]
    indexes, sso_index_digest = routed.sso_snapshot(store, product)
    inventory = routed.sso_inventory(indexes, product)
    all_paths = sorted(inventory)
    n_files_total = len(all_paths)
    if args.max_files is not None:
        if not (1 <= args.max_files <= n_files_total):
            parser.error(f"--max-files must be in [1, {n_files_total}]")
        selected_indices = list(range(args.max_files))
    else:
        selected_indices = [i for i in range(n_files_total) if i % shard_count == shard_index]

    is_gcs_out = str(args.out).startswith("gs://")
    gcs_prefix = str(args.out).rstrip("/") if is_gcs_out else None
    args.checkpoint_dir.mkdir(parents=True, exist_ok=True)

    de440s_path, de440s_sha256 = _resolve_staged_de440s(args.de440s, store, args.checkpoint_dir)

    shards_done: list[dict] = []
    pending_tasks: list[dict] = []
    for idx in selected_indices:
        fpath = all_paths[idx]
        ckpt = args.checkpoint_dir / f"shard_{idx:03d}.json"
        gcs_shard_uri = f"{gcs_prefix}/shards/shard_{idx:03d}.json" if gcs_prefix is not None else None
        reused: dict | None = None
        if gcs_shard_uri is not None:
            reused = _load_valid_gcs_checkpoint(
                store,
                gcs_shard_uri,
                file_index=idx,
                file_path=fpath,
                gaia_flp_sha256=gaia_flp_sha256,
                de440s_sha256=de440s_sha256,
                sso_index_receipt_sha256=sso_index_digest,
                code_hashes=code_hashes,
            )
        if reused is None:
            reused = _load_valid_local_checkpoint(
                ckpt,
                file_index=idx,
                file_path=fpath,
                gaia_flp_sha256=gaia_flp_sha256,
                de440s_sha256=de440s_sha256,
                sso_index_receipt_sha256=sso_index_digest,
                code_hashes=code_hashes,
            )
            if reused is not None and gcs_shard_uri is not None and not args.merge_only:
                _gcs_write_create_only(gcs_shard_uri, reused)
        if reused is not None:
            shards_done.append(reused)
            continue
        if args.merge_only:
            missing_ref = gcs_shard_uri if gcs_shard_uri is not None else str(ckpt)
            raise FileNotFoundError(f"Missing required shard checkpoint for --merge-only: {missing_ref}")
        info = inventory[fpath]
        receipt = routed.sso_staged_receipt(store, fpath, info)
        pending_tasks.append(
            dict(
                file_index=idx,
                file_path=fpath,
                generation=receipt["generation"],
                file_receipt_sha256=receipt["sha256"],
                info_size=info.size,
                info_md5=info.md5,
                kernel_dir=str(args.kernels),
                de440s_path=None if de440s_path is None else str(de440s_path),
                checkpoint_path=str(ckpt),
                gcs_shard_uri=f"{gcs_prefix}/shards/shard_{idx:03d}.json" if gcs_prefix else None,
                code_hashes=code_hashes,
                sso_index_receipt_sha256=sso_index_digest,
            )
        )

    if pending_tasks:
        if args.workers == 1 or len(pending_tasks) == 1:
            for task in pending_tasks:
                shards_done.append(_shard_worker(task))
        else:
            with ProcessPoolExecutor(max_workers=min(args.workers, len(pending_tasks))) as pool:
                for res in pool.map(_shard_worker, pending_tasks):
                    shards_done.append(res)

    if shard_count > 1 and not args.merge_only:
        elapsed = round(time.monotonic() - t_start, 2)
        print(
            f"Shard {shard_index}/{shard_count} completed {len(shards_done)} files in {elapsed} s",
            flush=True,
        )
        return 0

    g4 = evaluate_g4_kernel_continuity(args.kernels)
    g5 = evaluate_g5_same_ephemeris(args.kernels, de440s_path)
    g6 = evaluate_g6_bounds(args.kernels)
    result = merge_gate_results(
        shards_done,
        n_files_total=n_files_total,
        sso_index_receipt_sha256=sso_index_digest,
        spice_receipt_sha256=spice_receipt_sha256,
        gaia_flp_sha256=gaia_flp_sha256,
        de440s_sha256=de440s_sha256,
        g4=g4,
        g5=g5,
        g6=g6,
        code_hashes=code_hashes,
    )
    peak_kb = max(
        resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss,
    )
    result["runtime"] = dict(
        elapsed_seconds=round(time.monotonic() - t_start, 3),
        peak_rss_mib=round(peak_kb / 1024.0, 2),
        workers=int(args.workers),
    )
    if gcs_prefix is not None:
        _gcs_write_create_only(f"{gcs_prefix}/gaia_position_gates_result.json", result)
        print(f"Wrote create-only {gcs_prefix}/gaia_position_gates_result.json (status={result['overall_status']})")
    else:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        mo.write_json(out_path, result)
        print(f"Wrote {out_path} (status={result['overall_status']}, rows={result['total_rows']})")
    return 0
