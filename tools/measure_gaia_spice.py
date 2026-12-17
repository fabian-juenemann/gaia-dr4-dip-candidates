"""Measure agreement between staged ESA Gaia SPICE kernels and SsoObservation states."""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.measure_gaia_spice import main
    raise SystemExit(main())

import argparse
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
import json
import math
from pathlib import Path
import time

from astropy.time import Time
from astropy.utils import iers
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import fetch_bucket as bucket, fetch_esa_full as full, fetch_routed as routed
from cat1 import gaia_spice as gs, moving_objects as mo

# Rule 28 (r399 L5): Operational measurement defaults and reporting distances; no external
# source prescribes these values (searched 2026-12-08: docs/PREREGISTRATION.md,
# docs/TEST3_GAIA_POSITION_PROPOSAL.md, NAIF SPK Required Reading); chosen before seeing
# DR4 SPICE-vs-SSO residuals; none is a science threshold or acceptance limit.
DEFAULT_STRIDE = 10
DEFAULT_N_BUCKETS = 12
DEFAULT_WORKERS = 6
DEFAULT_DOWNLOAD_WORKERS = 8
REPORT_DISTANCE_1AU = 1.0
REPORT_DISTANCE_0P5AU = 0.5


def angular_effect_arcsec(d_km, distance_au: float) -> np.ndarray:
    d_au = np.asarray(d_km, dtype=np.float64) / gs.AU_KM
    return np.arcsin(np.minimum(1.0, d_au / float(distance_au))) * mo.ARCSEC_PER_RAD


def dist_summary(d_km: np.ndarray, dv_kms: np.ndarray | None = None) -> dict:
    vals = np.asarray(d_km, dtype=np.float64)
    if len(vals) == 0:
        raise ValueError("Cannot summarize empty difference array")
    keys, pcts = ("min", "p50", "p95", "p99", "max"), [0, 50, 95, 99, 100]
    d_stats = dict(zip(keys, np.percentile(vals, pcts).tolist()))
    out = dict(
        n=int(len(vals)), diff_km=d_stats,
        arcsec_1au={k: float(angular_effect_arcsec(v, REPORT_DISTANCE_1AU)) for k, v in d_stats.items()},
        arcsec_0p5au={k: float(angular_effect_arcsec(v, REPORT_DISTANCE_0P5AU)) for k, v in d_stats.items()},
        arcsec_0p01au={k: float(angular_effect_arcsec(v, mo.GAIA_SSO_DISTANCE_AU)) for k, v in d_stats.items()},
    )
    if dv_kms is not None:
        out["vdiff_kms"] = dict(zip(keys, np.percentile(dv_kms, pcts).tolist()))
    return out


def linear_drift_decomposition(mjd_tdb: np.ndarray, dp_km: np.ndarray) -> dict:
    t_yr = (mjd_tdb - mjd_tdb[0]) / 365.25
    design = np.column_stack([np.ones_like(t_yr), t_yr])
    coef, _, _, _ = np.linalg.lstsq(design, dp_km, rcond=None)
    resid = np.linalg.norm(dp_km - design @ coef, axis=1)
    keys = ("min", "p50", "p95", "p99", "max")
    return dict(
        mean_dp_km=dp_km.mean(axis=0).tolist(), intercept_km=coef[0].tolist(),
        drift_km_per_yr=coef[1].tolist(),
        residual_km=dict(zip(keys, np.percentile(resid, [0, 50, 95, 99, 100]).tolist())),
    )


def utc_iso_from_mjd_tdb(mjd_tdb: float) -> str:
    with iers.conf.set_temp("auto_download", False):
        return str(Time(float(mjd_tdb), format="mjd", scale="tdb").utc.iso)


def year_slices(mjd_tdb: np.ndarray) -> list[tuple[int, np.ndarray]]:
    with iers.conf.set_temp("auto_download", False):
        y0 = int(Time(float(mjd_tdb.min()), format="mjd", scale="tdb").utc.iso[:4])
        y1 = int(Time(float(mjd_tdb.max()), format="mjd", scale="tdb").utc.iso[:4])
        years = list(range(y0, y1 + 1))
        edges = Time([f"{y}-01-01 00:00:00" for y in range(y0, y1 + 2)], scale="utc").tdb.mjd
    bins = np.searchsorted(edges, mjd_tdb, side="right") - 1
    if np.any((bins < 0) | (bins >= len(years))):
        raise ValueError("Epoch fell outside computed UTC year bounds")
    return [(year, np.flatnonzero(bins == idx)) for idx, year in enumerate(years)]


def inspect_spk_file(spk_path: Path) -> dict:
    spice, _ = gs.require_spice()
    handle = spice.dafopr(str(spk_path))
    targets, centers, frames, types, n_seg = set(), set(), set(), set(), 0
    try:
        spice.dafbfs(handle)
        while spice.daffna():
            _, ic = spice.dafus(spice.dafgs(5), 2, 6)
            targets.add(int(ic[0])); centers.add(int(ic[1])); frames.add(int(ic[2])); types.add(int(ic[3]))
            n_seg += 1
    finally:
        spice.dafcls(handle)
    windows = {}
    for body in sorted(targets):
        win = spice.cell_double(gs.SPK_CELL_CAPACITY)
        spice.spkcov(str(spk_path), body, win)
        ivs = [list(spice.wnfetd(win, i)) for i in range(spice.wncard(win))]
        windows[str(body)] = dict(intervals_et=ivs, n_intervals=len(ivs), n_internal_gaps=max(0, len(ivs) - 1))
    return dict(
        path=str(spk_path), n_segments=n_seg, targets=sorted(targets), centers=sorted(centers),
        frames=sorted(frames), data_types=sorted(types), coverage_by_target=windows,
    )


def _spice_worker(args: tuple[str, np.ndarray]) -> tuple[np.ndarray, np.ndarray]:
    with gs.GaiaSpiceTrajectory(Path(args[0])) as traj:
        return traj.states_mjd(args[1])


def _dedup_recording_conflicts(bucket_path: Path, unique_path: Path, n: int, conflicts: list[dict]) -> np.ndarray:
    raw = np.memmap(bucket_path, dtype="float64", mode="r", shape=(n, 7))
    arr = np.array(raw[np.argsort(raw[:, 0], kind="stable")], copy=True)
    distinct = np.r_[True, arr[1:, 0] != arr[:-1, 0]]
    for idx in np.flatnonzero(~distinct):
        r1, r2 = arr[idx - 1], arr[idx]
        if np.any(r1 != r2):
            diff = r2 - r1
            conflicts.append(dict(
                epoch_tcb_j2010_d=float(r1[0]),
                pos_diff_km=float(np.linalg.norm(diff[1:4]) * gs.AU_KM),
                vel_diff_kms=float(np.linalg.norm(diff[4:7]) * gs.AU_PER_DAY_TO_KM_PER_S),
                row_kept=r1.tolist(), row_skipped=r2.tolist(),
            ))
    kept = mo.sso_tdb_state(arr[distinct])
    with unique_path.open("xb") as stream:
        kept.tofile(stream)
    return np.memmap(unique_path, dtype="float64", mode="r", shape=(len(kept), 7))


def dedup_sso_bucketed(
    raw_path: Path, unique_path: Path, total_rows: int, *,
    n_buckets: int = DEFAULT_N_BUCKETS, record_duplicate_conflicts: bool = False,
) -> tuple[np.ndarray, list[dict]]:
    """Partition raw states into disjoint epoch buckets so mo.sso_unique_states stays in RAM."""
    conflicts: list[dict] = []
    if n_buckets <= 1 or total_rows < 2:
        try:
            return mo.sso_unique_states(raw_path, unique_path, total_rows), conflicts
        except mo.GaiaSSOError:
            if not record_duplicate_conflicts:
                raise
            unique_path.unlink(missing_ok=True)
            return _dedup_recording_conflicts(raw_path, unique_path, total_rows, conflicts), conflicts
    raw = np.memmap(raw_path, dtype="float64", mode="r", shape=(total_rows, 7))
    t_min, t_max = float("inf"), float("-inf")
    for s0 in range(0, total_rows, mo.GAIA_SSO_BATCH):
        col = raw[s0:s0 + mo.GAIA_SSO_BATCH, 0]
        t_min, t_max = min(t_min, float(col.min())), max(t_max, float(col.max()))
    if t_min == t_max:
        return dedup_sso_bucketed(raw_path, unique_path, total_rows, n_buckets=1, record_duplicate_conflicts=record_duplicate_conflicts)
    edges = np.linspace(t_min, t_max, n_buckets + 1, dtype=np.float64)[1:-1]
    b_paths = [unique_path.with_name(f".bucket_{i}.bin") for i in range(n_buckets)]
    u_paths = [unique_path.with_name(f".unique_{i}.bin") for i in range(n_buckets)]
    counts = [0] * n_buckets
    try:
        streams = [p.open("wb") for p in b_paths]
        try:
            for s0 in range(0, total_rows, mo.GAIA_SSO_BATCH):
                chunk = np.array(raw[s0:s0 + mo.GAIA_SSO_BATCH], copy=False)
                bins = np.searchsorted(edges, chunk[:, 0], side="right")
                for i in range(n_buckets):
                    part = chunk[bins == i]
                    if len(part):
                        part.tofile(streams[i]); counts[i] += len(part)
        finally:
            for s in streams:
                s.close()
        total_unique = 0
        with unique_path.open("xb") as out_stream:
            for i in range(n_buckets):
                if not counts[i]:
                    continue
                try:
                    u_arr = mo.sso_unique_states(b_paths[i], u_paths[i], counts[i])
                except mo.GaiaSSOError:
                    if not record_duplicate_conflicts:
                        raise
                    u_paths[i].unlink(missing_ok=True)
                    u_arr = _dedup_recording_conflicts(b_paths[i], u_paths[i], counts[i], conflicts)
                for s0 in range(0, len(u_arr), mo.GAIA_SSO_BATCH):
                    np.asarray(u_arr[s0:s0 + mo.GAIA_SSO_BATCH]).tofile(out_stream)
                total_unique += len(u_arr)
                del u_arr
                b_paths[i].unlink(missing_ok=True); u_paths[i].unlink(missing_ok=True)
        return np.memmap(unique_path, dtype="float64", mode="r", shape=(total_unique, 7)), conflicts
    finally:
        for p in (*b_paths, *u_paths):
            p.unlink(missing_ok=True)


def build_unique_sso_cache(
    work_dir: Path,
    *,
    download_workers: int = DEFAULT_DOWNLOAD_WORKERS,
    record_duplicate_conflicts: bool = False,
    store=None,
) -> tuple[np.ndarray, dict]:
    work_dir.mkdir(parents=True, exist_ok=True)
    unique_path, meta_path = work_dir / "sso_unique_tdb.bin", work_dir / "sso_unique_meta.json"
    root_store = bucket.GCS() if store is None else store
    product = full.PRODUCTS["SsoObservation"]
    indexes, index_digest = routed.sso_snapshot(root_store, product)
    if unique_path.is_file() and meta_path.is_file():
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        n_u = int(meta["n_unique_epochs"])
        if not record_duplicate_conflicts and meta.get("duplicate_conflicts"):
            raise mo.GaiaSSOError(
                "Cached SsoObservation metadata contains duplicate-epoch conflicts while "
                "record_duplicate_conflicts is False"
            )
        if (
            unique_path.stat().st_size == n_u * 7 * 8
            and gs.sha256_file(unique_path) == meta.get("unique_sha256")
            and meta.get("index_receipt_sha256") == index_digest
            and meta.get("record_duplicate_conflicts") is bool(record_duplicate_conflicts)
        ):
            return np.memmap(unique_path, dtype="float64", mode="r", shape=(n_u, 7)), meta
    inventory = routed.sso_inventory(indexes, product)

    def fetch_file(path: str) -> tuple[dict, np.ndarray]:
        local_store, info = (bucket.GCS() if store is None else store), inventory[path]
        receipt = routed.sso_staged_receipt(local_store, path, info)
        verified = bucket.Verified(path=path, generation=receipt["generation"], md5=info.md5, size=info.size)
        with pq.ParquetFile(bucket.Ranges(local_store, verified), page_checksum_verification=True) as pf:
            schema = pf.schema_arrow
            if any(schema.names.count(c) != 1 or schema.field(c).type != pa.float64() for c in mo.GAIA_SSO_COLUMNS):
                raise mo.GaiaSSOError(f"Invalid SsoObservation columns in {path}")
            arr = np.vstack([mo.sso_batch_matrix(b) for b in pf.iter_batches(columns=mo.GAIA_SSO_COLUMNS, batch_size=mo.GAIA_SSO_BATCH)])
            if len(arr) != pf.metadata.num_rows:
                raise mo.GaiaSSOError(f"Incomplete SsoObservation file: {path}")
        return dict(path=path, generation=receipt["generation"], size=info.size, md5=info.md5, sha256=receipt["sha256"], rows=len(arr)), arr

    raw_path = work_dir / "sso_raw.bin"
    raw_path.unlink(missing_ok=True); unique_path.unlink(missing_ok=True)
    file_records, total_rows = [], 0
    with raw_path.open("xb") as stream, ThreadPoolExecutor(max_workers=download_workers) as pool:
        for rec, arr in pool.map(fetch_file, sorted(inventory)):
            arr.tofile(stream); file_records.append(rec); total_rows += rec["rows"]
    rows, conflicts = dedup_sso_bucketed(raw_path, unique_path, total_rows, record_duplicate_conflicts=record_duplicate_conflicts)
    raw_path.unlink()
    mo.SsoGaiaTrajectory(rows)
    meta = dict(
        staging_prefix=product.staging, index_receipt_sha256=index_digest, n_files=len(file_records),
        total_rows=total_rows, n_unique_epochs=int(len(rows)),
        record_duplicate_conflicts=bool(record_duplicate_conflicts), duplicate_conflicts=conflicts,
        unique_sha256=gs.sha256_file(unique_path), files=file_records,
    )
    mo.write_json(meta_path, meta)
    return rows, meta


def compare_arrays(
    rows: np.ndarray, kernel_dir: Path, *, stride: int = DEFAULT_STRIDE, workers: int = DEFAULT_WORKERS,
    chain_bodies: tuple[int, ...] = gs.DEFAULT_CHAIN_BODIES, kernels: tuple[str, ...] = gs.DEFAULT_KERNELS,
) -> dict:
    if stride < 1:
        raise ValueError("stride must be >= 1")
    traj_sso = mo.SsoGaiaTrajectory(rows)
    sample_rows = rows[np.arange(0, len(rows), stride, dtype=np.int64)]
    mjds = sample_rows[:, 0] + mo.GAIA_MJD_ZERO
    if workers > 1 and kernels == gs.DEFAULT_KERNELS and chain_bodies == gs.DEFAULT_CHAIN_BODIES:
        chunks = [c for c in np.array_split(mjds, workers) if len(c)]
        with ProcessPoolExecutor(max_workers=min(workers, len(chunks))) as pool:
            parts = list(pool.map(_spice_worker, [(str(kernel_dir), c) for c in chunks]))
        sp_pos, sp_vel = np.vstack([p[0] for p in parts]), np.vstack([p[1] for p in parts])
    else:
        with gs.GaiaSpiceTrajectory(kernel_dir, kernels=kernels, chain_bodies=chain_bodies) as sp:
            sp_pos, sp_vel = sp.states_mjd(mjds)
    dp_km = (sp_pos - sample_rows[:, 1:4]) * gs.AU_KM
    d_km = np.linalg.norm(dp_km, axis=1)
    dv_kms = np.linalg.norm((sp_vel - sample_rows[:, 4:7]) * gs.AU_PER_DAY_TO_KM_PER_S, axis=1)
    top_order = np.argsort(d_km)[-min(10, len(d_km)):][::-1]
    top_epochs = [
        dict(
            rank=r, tdb_j2010_d=float(sample_rows[i, 0]), mjd_tdb=float(mjds[i]), utc=utc_iso_from_mjd_tdb(mjds[i]),
            diff_km=float(d_km[i]), arcsec_1au=float(angular_effect_arcsec(d_km[i], REPORT_DISTANCE_1AU)),
            arcsec_0p5au=float(angular_effect_arcsec(d_km[i], REPORT_DISTANCE_0P5AU)),
            arcsec_0p01au=float(angular_effect_arcsec(d_km[i], mo.GAIA_SSO_DISTANCE_AU)),
            dp_km=dp_km[i].tolist(), vdiff_kms=float(dv_kms[i]),
        )
        for r, i in enumerate(top_order, 1)
    ]
    by_year = {str(y): dist_summary(d_km[idx], dv_kms[idx]) for y, idx in year_slices(mjds)}
    diffs_d = np.diff(rows[:, 0])
    gap_idx = np.flatnonzero(diffs_d > mo.GAIA_SSO_MAX_GAP_D)
    gaps_out, left_d, right_d = [], [], []
    with gs.GaiaSpiceTrajectory(kernel_dir, kernels=kernels, chain_bodies=chain_bodies) as sp:
        for gi in gap_idx:
            m_l, m_r = float(rows[gi, 0] + mo.GAIA_MJD_ZERO), float(rows[gi + 1, 0] + mo.GAIA_MJD_ZERO)
            dl = float(np.linalg.norm((sp.state(m_l)[0] - traj_sso.state(m_l)[0]) * gs.AU_KM))
            dr = float(np.linalg.norm((sp.state(m_r)[0] - traj_sso.state(m_r)[0]) * gs.AU_KM))
            left_d.append(dl); right_d.append(dr)
            gaps_out.append(dict(
                gap_index=len(gaps_out) + 1, width_tdb_d=float(diffs_d[gi]),
                left_tdb_j2010_d=float(rows[gi, 0]), right_tdb_j2010_d=float(rows[gi + 1, 0]),
                left_utc=utc_iso_from_mjd_tdb(m_l), right_utc=utc_iso_from_mjd_tdb(m_r),
                left_diff_km=dl, right_diff_km=dr,
                left_arcsec_1au=float(angular_effect_arcsec(dl, REPORT_DISTANCE_1AU)), right_arcsec_1au=float(angular_effect_arcsec(dr, REPORT_DISTANCE_1AU)),
                left_arcsec_0p5au=float(angular_effect_arcsec(dl, REPORT_DISTANCE_0P5AU)), right_arcsec_0p5au=float(angular_effect_arcsec(dr, REPORT_DISTANCE_0P5AU)),
            ))
    limit_km = float(mo.GAIA_SSO_ERROR_LIMIT_AU * gs.AU_KM)
    crit_au = float((float(d_km.max()) / gs.AU_KM) / math.sin(mo.GAIA_SSO_ANGULAR_BUDGET_ARCSEC / mo.ARCSEC_PER_RAD))
    gap_summary = (
        dict(
            n_gaps=len(gaps_out), n_edges=2 * len(gaps_out), total_gap_duration_tdb_d=float(diffs_d[gap_idx].sum()),
            all_edges=dist_summary(np.array(left_d + right_d)), left_edges=dist_summary(np.array(left_d)),
            right_edges=dist_summary(np.array(right_d)), gaps=gaps_out,
        )
        if gaps_out else dict(n_gaps=0, n_edges=0, total_gap_duration_tdb_d=0.0, gaps=[])
    )
    return dict(
        stride=int(stride), n_unique_total=int(len(rows)), n_sampled=int(len(sample_rows)),
        overall=dist_summary(d_km, dv_kms), cartesian_decomposition=linear_drift_decomposition(mjds, dp_km),
        by_year=by_year, top_10_largest=top_epochs, gap_edges=gap_summary,
        existing_constants=dict(
            gaia_sso_distance_au=mo.GAIA_SSO_DISTANCE_AU, gaia_sso_angular_budget_arcsec=mo.GAIA_SSO_ANGULAR_BUDGET_ARCSEC,
            gaia_sso_error_limit_au=float(mo.GAIA_SSO_ERROR_LIMIT_AU), gaia_sso_error_limit_km=limit_km,
            n_sampled_exceeding_limit_km=int(np.count_nonzero(d_km > limit_km)),
            distance_au_where_max_equals_budget=crit_au,
        ),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compare staged ESA Gaia SPICE kernels against SsoObservation.")
    parser.add_argument("--kernels", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--stride", type=int, default=DEFAULT_STRIDE)
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--record-duplicate-conflicts", action="store_true")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    t0 = time.monotonic()
    verified = gs.verify_staged_kernels(args.kernels)
    spk_meta = {rel: inspect_spk_file(Path(verified[rel]["local_path"])) for rel in gs.DEFAULT_KERNELS if rel.lower().endswith(".bsp")}
    rows, sso_meta = build_unique_sso_cache(args.work_dir, record_duplicate_conflicts=args.record_duplicate_conflicts)
    comparison = compare_arrays(rows, args.kernels, stride=args.stride, workers=args.workers)
    payload = dict(
        spice_prefix=gs.STAGED_PREFIX, verified_kernels=verified, spk_metadata=spk_meta,
        sso_input={k: v for k, v in sso_meta.items() if k != "files"}, sso_n_files=len(sso_meta["files"]),
        comparison=comparison, elapsed_seconds=round(time.monotonic() - t0, 2),
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    mo.write_json(args.out, payload)
    print(f"Wrote {args.out} in {payload['elapsed_seconds']} s (n_sampled={comparison['n_sampled']}/{comparison['n_unique_total']})")
    return 0
