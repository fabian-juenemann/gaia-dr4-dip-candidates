#!/usr/bin/env python3
"""
recalibrate_v21_frozen_weights.py
=================================
Loads ALREADY-TRAINED frozen weights from `gs://your-gcs-bucket/dr4_v2_ultrafine/run_02/v2_dr4_frozen_bundle.pkl`
(ZERO retraining of GBDT or CNN!), replays the exact 36,681 VAL_CAL (80102, B122) + 800 hard negatives
using Astra's exact 3-line pre-cluster cap in `v2_1_dr4_pipeline_calibrated.py`, re-evaluates the exact
56,794 HOLDOUT_TEST stars (80100, 801010, 8210, B121) + full AMP_GRID (0.4%..50.0%) injections +
1-tile end-to-end Frankfurt benchmark, and uploads calibrated bundle + metrics to GCS.
"""
from __future__ import annotations

import argparse
import base64
import concurrent.futures
import hashlib
import json
import os
import pickle
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np

SCRIPT_DIR = Path(__file__).resolve().parent
for _p in (
    SCRIPT_DIR,
    Path("/opt/dr4/work/gaia-dr4-dipper/src"),
    Path("/content/repo/src"),
):
    if _p.exists() and str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import v2_1_dr4_pipeline_calibrated as pipe  # noqa: E402
from google.cloud import storage  # noqa: E402

DEFAULT_BUCKET = os.environ.get("GAIA_GCS_BUCKET", "your-gcs-bucket")
DEFAULT_RUN02_BUNDLE_BLOB = "dr4_v2_ultrafine/run_02/v2_dr4_frozen_bundle.pkl"
DEFAULT_TILES_PREFIX = "dr4_v1_r2/calibrated/tiles"
DEFAULT_OUT_PREFIX = "dr4_v2_ultrafine/run_02_calibrated"


def _log(msg: str) -> None:
    print(f"[v21-recal {time.strftime('%H:%M:%S')}] {msg}", flush=True)


def _md5_b64(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return base64.b64encode(h.digest()).decode("ascii")


def _download_blob_verified(bucket: Any, blob_name: str, dest: Path) -> float:
    t0 = time.time()
    dest.parent.mkdir(parents=True, exist_ok=True)
    blob = bucket.blob(blob_name)
    blob.reload()
    remote_md5 = getattr(blob, "md5_hash", None)
    if dest.exists() and dest.stat().st_size > 0 and remote_md5 and _md5_b64(dest) == remote_md5:
        return time.time() - t0
    blob.download_to_filename(str(dest))
    if remote_md5 and _md5_b64(dest) != remote_md5:
        dest.unlink(missing_ok=True)
        raise RuntimeError(f"MD5 mismatch downloading gs://{bucket.name}/{blob_name}")
    return time.time() - t0


def _upload_file_verified(bucket: Any, local_path: Path, blob_name: str) -> dict[str, Any]:
    local_md5 = _md5_b64(local_path)
    blob = bucket.blob(blob_name)
    ct = "application/json" if local_path.suffix == ".json" else "application/octet-stream"
    blob.upload_from_filename(str(local_path), content_type=ct)
    blob.reload()
    remote_md5 = getattr(blob, "md5_hash", None)
    if remote_md5 and remote_md5 != local_md5:
        raise RuntimeError(f"MD5 mismatch uploading gs://{bucket.name}/{blob_name}")
    return {
        "uri": f"gs://{bucket.name}/{blob_name}",
        "size_bytes": int(local_path.stat().st_size),
        "md5_verified": bool(remote_md5 == local_md5),
    }


def _inspect_bundle_component_sizes(bundle: pipe.FrozenV2Bundle) -> dict[str, int]:
    sizes: dict[str, int] = {}
    for k, v in vars(bundle).items():
        try:
            sizes[k] = len(pickle.dumps(v, protocol=pickle.HIGHEST_PROTOCOL))
        except Exception:
            sizes[k] = -1
    return sizes


def _benchmark_one_tile(
    bucket: Any,
    bundle: pipe.FrozenV2Bundle,
    tile_id: str,
    tiles_prefix: str,
    bench_out_prefix: str,
    work_dir: Path,
) -> dict[str, Any]:
    _log(f"Starting 1-tile end-to-end benchmark on unseen tile={tile_id}...")
    t_total0 = time.time()
    bench_dir = work_dir / f"bench_{tile_id}"
    bench_dir.mkdir(parents=True, exist_ok=True)
    pq_path = bench_dir / "clean_lightcurves.parquet"
    if pq_path.exists():
        pq_path.unlink()

    t_dl0 = time.time()
    _download_blob_verified(bucket, f"{tiles_prefix}/{tile_id}/clean_lightcurves.parquet", pq_path)
    dl_s = time.time() - t_dl0
    pq_bytes = pq_path.stat().st_size

    t_load0 = time.time()
    stars, load_stats = pipe.load_dr4_stars_from_parquets(
        [(tile_id, pq_path)], bundle.eligibility_config, cm_cfg=bundle.common_mode_config
    )
    load_s = time.time() - t_load0

    has_train = any(int(s["source_id"]) in bundle.common_mode_model.train_contributor_ids for s in stars)
    t_score0 = time.time()
    cands, summary = pipe.run_live_scan(stars, bundle, prefer_cuda=False)
    score_s = time.time() - t_score0

    t_write0 = time.time()
    det_path = bench_dir / "detections_v21.json"
    sum_path = bench_dir / "summary_v21.json"
    summary["tile_id"] = tile_id
    summary["load_stats"] = load_stats
    pipe.write_redacted_json(det_path, cands)
    pipe.write_redacted_json(sum_path, summary)
    write_s = time.time() - t_write0

    t_up0 = time.time()
    up_det = _upload_file_verified(bucket, det_path, f"{bench_out_prefix}/bench_{tile_id}/detections_v21.json")
    up_sum = _upload_file_verified(bucket, sum_path, f"{bench_out_prefix}/bench_{tile_id}/summary_v21.json")
    upload_s = time.time() - t_up0

    total_s = time.time() - t_total0
    n_elig = len(stars)
    result = {
        "tile_id": tile_id,
        "parquet_mb": round(pq_bytes / 1e6, 2),
        "n_eligible_stars": int(n_elig),
        "has_train_contributor": bool(has_train),
        "v21_max_workers": int(os.environ.get("V21_MAX_WORKERS", "24")),
        "dl_s": round(dl_s, 3),
        "load_s": round(load_s, 3),
        "score_s": round(score_s, 3),
        "write_s": round(write_s, 3),
        "upload_s": round(upload_s, 3),
        "total_e2e_s": round(total_s, 3),
        "score_only_stars_per_s": round(n_elig / max(score_s, 1e-6), 2),
        "load_plus_score_stars_per_s": round(n_elig / max(load_s + score_s, 1e-6), 2),
        "e2e_stars_per_s": round(n_elig / max(total_s, 1e-6), 2),
        "n_pre_cluster_accepted": int(summary["n_pre_cluster_accepted"]),
        "n_accepted_primary": int(summary["n_accepted_total"]),
        "n_accepted_strict": int(summary["n_accepted_strict"]),
        "alerts_per_10k_primary": float(summary["uncapped_alert_rate_per_10k"]),
        "uploaded": [up_det, up_sum],
    }
    _log(
        f"1-TILE BENCHMARK tile={tile_id}: n={n_elig:,} | total={total_s:.2f}s "
        f"(dl={dl_s:.2f}s load={load_s:.2f}s score={score_s:.2f}s up={upload_s:.2f}s) | "
        f"e2e={result['e2e_stars_per_s']:.1f} stars/s | score_only={result['score_only_stars_per_s']:.1f} stars/s | "
        f"alerts={summary['n_accepted_total']} (strict={summary['n_accepted_strict']}, pre={summary['n_pre_cluster_accepted']})"
    )
    return result


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", default=DEFAULT_BUCKET)
    ap.add_argument("--run02-bundle-blob", default=DEFAULT_RUN02_BUNDLE_BLOB)
    ap.add_argument("--tiles-prefix", default=DEFAULT_TILES_PREFIX)
    ap.add_argument("--out-prefix", default=DEFAULT_OUT_PREFIX)
    ap.add_argument("--work-dir", default="/tmp/dr4_v21_recal")
    ap.add_argument("--bench-tile", default="110")
    ap.add_argument("--seed", type=int, default=20261202)
    ap.add_argument("--n-val-cal-hard-neg", type=int, default=800)
    ap.add_argument("--n-holdout-hard-neg", type=int, default=1000)
    ap.add_argument("--n-holdout-inj-per-amp", type=int, default=350)
    ap.add_argument("--workers", type=int, default=24)
    ap.add_argument("--skip-upload", action="store_true")
    args = ap.parse_args()

    os.environ["V21_MAX_WORKERS"] = str(args.workers)
    t0 = time.time()
    work_dir = Path(args.work_dir)
    tiles_dir = work_dir / "tiles"
    out_dir = work_dir / "out"
    out_dir.mkdir(parents=True, exist_ok=True)

    client = storage.Client()
    bucket = client.bucket(args.bucket)

    orig_bundle_path = work_dir / "v2_dr4_frozen_bundle_run02.pkl"
    _log(f"Downloading frozen run_02 bundle gs://{args.bucket}/{args.run02_bundle_blob} ...")
    dt_dl_b = _download_blob_verified(bucket, args.run02_bundle_blob, orig_bundle_path)
    _log(f"Downloaded run_02 bundle ({orig_bundle_path.stat().st_size/1e6:.1f} MB) in {dt_dl_b:.1f}s")

    orig_bundle = pipe.FrozenV2Bundle.load(orig_bundle_path)
    _log(
        f"Loaded run_02 bundle: version={orig_bundle.bundle_version} hash={orig_bundle.cut_config_hash} "
        f"th_p={orig_bundle.threshold_primary:.6f} th_s={orig_bundle.threshold_strict:.6f} w_cnn={orig_bundle.w_cnn}"
    )

    comp_sizes = _inspect_bundle_component_sizes(orig_bundle)
    _log(f"Bundle component byte sizes: {json.dumps(comp_sizes)}")

    val_cal_tiles = sorted(str(u) for u in orig_bundle.split_manifest["splits"]["VAL_CAL"]["units"])
    holdout_tiles = sorted(str(u) for u in orig_bundle.split_manifest["splits"]["HOLDOUT_TEST"]["units"])
    need_tiles = sorted(set(val_cal_tiles) | set(holdout_tiles))
    _log(f"Downloading {len(need_tiles)} split tiles (VAL_CAL={val_cal_tiles}, HOLDOUT={holdout_tiles})...")

    def _dl_tile(tid: str) -> tuple[str, Path]:
        p = tiles_dir / tid / "clean_lightcurves.parquet"
        _download_blob_verified(bucket, f"{args.tiles_prefix}/{tid}/clean_lightcurves.parquet", p)
        return tid, p

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(need_tiles)) as ex:
        tile_map = dict(ex.map(_dl_tile, need_tiles))

    val_cal_raw, vc_load_stats = pipe.load_dr4_stars_from_parquets(
        [(tid, tile_map[tid]) for tid in val_cal_tiles],
        orig_bundle.eligibility_config,
        cm_cfg=orig_bundle.common_mode_config,
    )
    holdout_raw, ho_load_stats = pipe.load_dr4_stars_from_parquets(
        [(tid, tile_map[tid]) for tid in holdout_tiles],
        orig_bundle.eligibility_config,
        cm_cfg=orig_bundle.common_mode_config,
    )

    val_cal_stars = []
    for s in val_cal_raw:
        if int(s["source_id"]) in orig_bundle.val_cal_source_ids:
            s["split"] = "VAL_CAL"
            val_cal_stars.append(s)

    holdout_stars = []
    for s in holdout_raw:
        if int(s["source_id"]) in orig_bundle.holdout_source_ids:
            s["split"] = "HOLDOUT_TEST"
            holdout_stars.append(s)

    _log(
        f"Exact split replay counts: VAL_CAL={len(val_cal_stars):,} (expected {len(orig_bundle.val_cal_source_ids):,}), "
        f"HOLDOUT_TEST={len(holdout_stars):,} (expected {len(orig_bundle.holdout_source_ids):,})"
    )
    assert len(val_cal_stars) == len(orig_bundle.val_cal_source_ids), (
        f"VAL_CAL mismatch: got {len(val_cal_stars)} != {len(orig_bundle.val_cal_source_ids)}"
    )
    assert len(holdout_stars) == len(orig_bundle.holdout_source_ids), (
        f"HOLDOUT mismatch: got {len(holdout_stars)} != {len(orig_bundle.holdout_source_ids)}"
    )

    # Extract features on 24 workers (ZERO train contributors in VAL_CAL / HOLDOUT_TEST!)
    pre_val_cal = pipe._extract_stars_features(
        val_cal_stars,
        orig_bundle.common_mode_model,
        orig_bundle.acceptance_config,
        progress_label="recal_val_cal",
    )
    pre_holdout = pipe._extract_stars_features(
        holdout_stars,
        orig_bundle.common_mode_model,
        orig_bundle.acceptance_config,
        progress_label="recal_holdout",
    )

    # Recalibrate thresholds strictly on VAL_CAL + 800 hard negatives with Astra's 3-line pre-cluster cap!
    th_primary, cal_primary_diag, th_strict, cal_strict_diag = pipe._calibrate_primary_and_strict_on_val_cal(
        val_cal_stars,
        orig_bundle.common_mode_model,
        orig_bundle.acceptance_config,
        orig_bundle.tabular_model,
        orig_bundle.waveform_model,
        orig_bundle.w_cnn,
        target_rate=float(orig_bundle.target_alert_rate),
        strict_rate=float(orig_bundle.strict_alert_rate),
        n_hard_neg=int(args.n_val_cal_hard_neg),
        seed=int(args.seed) + 303,
        prefer_cuda=False,
        pre_extracted_real=pre_val_cal,
    )
    _log(
        f"RECALIBRATED VAL_CAL: th_primary={th_primary:.6f} (pre_cluster={cal_primary_diag['val_cal_real_pre_cluster_at_th']}, "
        f"post_cluster={cal_primary_diag['val_cal_real_alerts_at_th']}/{cal_primary_diag['n_val_cal_real']}, "
        f"hard={cal_primary_diag['val_cal_hard_alerts_at_th']}/{cal_primary_diag['n_val_cal_hard']}) | "
        f"th_strict={th_strict:.6f} (post_cluster={cal_strict_diag['val_cal_real_alerts_at_th']}/{cal_strict_diag['n_val_cal_real']}, "
        f"hard={cal_strict_diag['val_cal_hard_alerts_at_th']})"
    )

    new_cut_hash = pipe.compute_cut_config_hash(
        orig_bundle.eligibility_config,
        orig_bundle.acceptance_config,
        orig_bundle.common_mode_config,
        threshold_primary=th_primary,
        threshold_strict=th_strict,
        w_cnn=orig_bundle.w_cnn,
    )

    # Keep common_mode_model LOO arrays intact (required for exact LOO parity on any TRAIN tile!);
    # verify identical ensemble predictions before & after save/reload.
    new_backend_info = dict(orig_bundle.backend_info)
    new_backend_info["recalibration_meta"] = {
        "recalibrated_from_cut_config_hash": orig_bundle.cut_config_hash,
        "recalibrated_from_threshold_primary": float(orig_bundle.threshold_primary),
        "recalibrated_from_threshold_strict": float(orig_bundle.threshold_strict),
        "recalibration_fix": "astra_3line_pre_cluster_cap_zero_retraining",
        "recalibrated_utc": datetime.now(timezone.utc).isoformat(),
        "loo_arrays_retained_for_exact_train_parity": True,
        "component_sizes_bytes": comp_sizes,
    }

    cal_bundle = pipe.FrozenV2Bundle(
        bundle_version=orig_bundle.bundle_version,
        created_utc=datetime.now(timezone.utc).isoformat(),
        cut_config_hash=new_cut_hash,
        eligibility_config=orig_bundle.eligibility_config,
        acceptance_config=orig_bundle.acceptance_config,
        common_mode_config=orig_bundle.common_mode_config,
        split_config=orig_bundle.split_config,
        common_mode_model=orig_bundle.common_mode_model,
        tabular_model=orig_bundle.tabular_model,
        waveform_model=orig_bundle.waveform_model,
        w_cnn=float(orig_bundle.w_cnn),
        threshold_primary=float(th_primary),
        threshold_strict=float(th_strict),
        target_alert_rate=float(orig_bundle.target_alert_rate),
        strict_alert_rate=float(orig_bundle.strict_alert_rate),
        feature_names=orig_bundle.feature_names,
        backend_info=new_backend_info,
        split_manifest=orig_bundle.split_manifest,
        train_source_ids=set(orig_bundle.train_source_ids),
        val_select_source_ids=set(orig_bundle.val_select_source_ids),
        val_cal_source_ids=set(orig_bundle.val_cal_source_ids),
        holdout_source_ids=set(orig_bundle.holdout_source_ids),
        guard_excluded_source_ids=set(orig_bundle.guard_excluded_source_ids),
    )
    cal_bundle.verify_integrity()

    # Verify save/reload roundtrip + identical ensemble predictions
    sample_X = pre_holdout[0][:256]
    sample_W = pre_holdout[1][:256]
    orig_ens, _, _ = orig_bundle.predict_ensemble_scores(sample_X, sample_W, prefer_cuda=False)
    cal_bundle_path = out_dir / "v2_dr4_frozen_bundle_calibrated.pkl"
    cal_bundle.save(cal_bundle_path)
    reloaded = pipe.FrozenV2Bundle.load(cal_bundle_path)
    reloaded_ens, _, _ = reloaded.predict_ensemble_scores(sample_X, sample_W, prefer_cuda=False)
    max_diff = float(np.max(np.abs(orig_ens - reloaded_ens)))
    _log(f"Bundle roundtrip parity check (256 stars): max_abs_diff={max_diff:.3e}")
    assert max_diff == 0.0, f"Ensemble prediction drift after save/reload: {max_diff}"

    # Re-evaluate HOLDOUT_TEST once with identical run_02 evaluation config (350/amp, 1000 hard neg)
    train_cfg = pipe.TrainConfig(
        target_alert_rate=float(reloaded.target_alert_rate),
        strict_alert_rate=float(reloaded.strict_alert_rate),
        n_val_cal_hard_neg=int(args.n_val_cal_hard_neg),
        n_holdout_hard_neg=int(args.n_holdout_hard_neg),
        n_holdout_inj_per_amp=int(args.n_holdout_inj_per_amp),
        seed=int(args.seed),
        prefer_cuda=False,
    )
    holdout_metrics = pipe.evaluate_holdout_once(
        holdout_stars,
        reloaded,
        train_cfg=train_cfg,
        prefer_cuda=False,
        pre_extracted_ref=pre_holdout,
    )

    # Print clear recall table immediately
    p_rate = holdout_metrics["reference_sample_alert_rate"]
    s_rate = holdout_metrics["reference_sample_alert_rate_strict"]
    hn_rate = holdout_metrics["hard_negative_alert_rate"]
    veto_c = holdout_metrics["reference_sample_veto_counts"]
    _log(
        f"HOLDOUT RESULT: primary={p_rate['k']}/{p_rate['n']} ({p_rate['rate_pct']:.4f}%) | "
        f"strict={s_rate['k']}/{s_rate['n']} ({s_rate['rate_pct']:.4f}%) | "
        f"hard_neg={hn_rate['k']}/{hn_rate['n']} ({hn_rate['rate_pct']:.4f}%) | "
        f"pre_cluster={veto_c['n_pre_cluster_accepted']} cluster_vetoed={veto_c['n_vetoed_tile_epoch_cluster']}"
    )
    _log("SAMPLED_CORE ALL_G RECALL TABLE (AFTER ASTRA 3-LINE FIX):")
    for ak, entry in holdout_metrics["recall_sampled_core"]["all_G"].items():
        up = entry["unconditional_recall"]
        us = entry["unconditional_recall_strict"]
        loss = holdout_metrics["recall_sampled_core"]["cut_by_cut_loss_audit"]["all_G"].get(ak, {})
        _log(
            f"  amp={ak:>5s}: prim={up['k']:3d}/{up['n']} ({up['rate_pct']:6.2f}%) | "
            f"strict={us['k']:3d}/{us['n']} ({us['rate_pct']:6.2f}%) | "
            f"strict_hit={loss.get('n_strict_hit')} det={loss.get('n_hit_pass_all_det_v21_amp_floor')} "
            f"score_p={loss.get('n_hit_pass_score_primary')} final_p={loss.get('n_hit_final_primary')}"
        )

    # 1-tile end-to-end Frankfurt benchmark
    bench_res = _benchmark_one_tile(
        bucket, reloaded, str(args.bench_tile), args.tiles_prefix, args.out_prefix, work_dir
    )

    manifest_path = out_dir / "v2_dr4_bundle_manifest_calibrated.json"
    pipe.write_redacted_json(manifest_path, reloaded.to_manifest_dict())

    metrics_payload = {
        "recalibration_summary": {
            "elapsed_s": round(time.time() - t0, 2),
            "orig_cut_config_hash": orig_bundle.cut_config_hash,
            "new_cut_config_hash": reloaded.cut_config_hash,
            "orig_threshold_primary": float(orig_bundle.threshold_primary),
            "new_threshold_primary": float(reloaded.threshold_primary),
            "orig_threshold_strict": float(orig_bundle.threshold_strict),
            "new_threshold_strict": float(reloaded.threshold_strict),
            "roundtrip_max_abs_diff": max_diff,
            "bundle_size_bytes": int(cal_bundle_path.stat().st_size),
            "component_sizes_bytes": comp_sizes,
            "val_cal_load_stats": vc_load_stats,
            "holdout_load_stats": ho_load_stats,
            "val_cal_primary_calibration": cal_primary_diag,
            "val_cal_strict_calibration": cal_strict_diag,
            "benchmark_1tile": bench_res,
        },
        "holdout_metrics": holdout_metrics,
    }
    metrics_path = out_dir / "v2_1_recal_holdout_metrics.json"
    pipe.write_redacted_json(metrics_path, metrics_payload)

    bench_path = out_dir / "v2_1_1tile_benchmark.json"
    pipe.write_redacted_json(bench_path, bench_res)

    if not args.skip_upload:
        uploads = []
        for local_f in (cal_bundle_path, manifest_path, metrics_path, bench_path):
            blob_rel = f"{args.out_prefix.strip('/')}/{local_f.name}"
            uploads.append(_upload_file_verified(bucket, local_f, blob_rel))
        _log(f"Uploaded {len(uploads)} MD5-verified calibrated artifacts to gs://{args.bucket}/{args.out_prefix.strip('/')}/")

    _log(f"ALL RECALIBRATION + BENCHMARK COMPLETE in {time.time() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
