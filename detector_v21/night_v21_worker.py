#!/usr/bin/env python3
"""
night_v21_worker.py - Per-Tile Atomic Autonomous Night Worker (v1 + calibrated v2.1)
====================================================================================
Implements Astra's per-tile atomic durability rules:
  - One complete tile per unit of work.
  - Checks `gs://<bucket>/<out_prefix>/tiles/<tile_id>/<bundle_tag>.done` -> skips if done.
  - Uploads `detections_v21.json` + `summary_v21.json` with MD5 verification FIRST,
    verifies both outputs exist with matching MD5, THEN writes create-only completion marker
    `<bundle_tag>.done` using `if_generation_match=0`.
  - Cleans `/tmp/dr4_scratch/<tile>` in `finally:` so local disk never fills.
  - Modes:
      * `replay` (VM-1): scores ALL already-decoded `dr4_v1_r2/calibrated/tiles/*/clean_lightcurves.parquet`,
        putting PRIORITY_GOLD_TILES first, automatically uploading `gold10_blind_recovery_check.json`
        once all 8 GOLD tiles finish, then continuously polling for any newly harvested tiles!
      * `harvest_and_v21` (VM-2/3/4): reads disjoint tile queue -> harvests ESA CDN77 + decodes +
        scores frozen v1 (`dza_multitile_harvester.process_one_tile`) if not already in GCS ->
        immediately scores calibrated v2.1 on the verified GCS parquet -> commits atomic outputs!
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import shutil
import socket
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
for _p in (
    SCRIPT_DIR,
    Path("/opt/dr4/work/gaia-dr4-dipper/src"),
    Path("/opt/dr4/work/gaia-dr4-dipper"),
    Path("/opt/dr4/work/scratch/dr4_ops"),
    Path("/opt/dr4/work/scratch/dr4_turbo"),
    Path("/content/repo/src"),
    Path("/content/ops"),
):
    if _p.exists() and str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import v2_1_dr4_pipeline_calibrated as pipe  # noqa: E402
from google.api_core.exceptions import PreconditionFailed  # noqa: E402
from google.cloud import storage  # noqa: E402

DEFAULT_BUCKET = os.environ.get("GAIA_GCS_BUCKET", "your-gcs-bucket")
DEFAULT_BUNDLE_BLOB = "dr4_v2_ultrafine/run_02_calibrated/v2_dr4_frozen_bundle_calibrated.pkl"
DEFAULT_V1_PREFIX = "dr4_v1_r2/calibrated/tiles"
DEFAULT_OUT_PREFIX = "dr4_night_v21"

PRIORITY_GOLD_TILES: tuple[str, ...] = (
    "80100",
    "8022",
    "8023",
    "803",
    "8113",
    "8211",
    "8212",
    "B13",
)
GOLD10_SOURCE_IDS: tuple[str, ...] = tuple(x.strip() for x in os.environ.get("GAIA_V21_CANARY_IDS", "").split(",") if x.strip())
GOLD10_INT_SET: set[int] = {int(x) for x in GOLD10_SOURCE_IDS}


def _log(msg: str) -> None:
    print(f"[night-v21 {time.strftime('%H:%M:%S')}] {msg}", flush=True)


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
    if not blob.exists() or (remote_md5 and remote_md5 != local_md5):
        raise RuntimeError(f"GCS upload verify failed for gs://{bucket.name}/{blob_name}")
    return {
        "blob": blob_name,
        "uri": f"gs://{bucket.name}/{blob_name}",
        "size_bytes": int(local_path.stat().st_size),
        "md5_b64": local_md5,
        "md5_verified": bool(remote_md5 == local_md5),
    }


def _write_create_only_done_marker(bucket: Any, done_blob_name: str, payload: dict[str, Any]) -> bool:
    """Write create-only `.done` marker via `if_generation_match=0`; return False if already created."""
    blob = bucket.blob(done_blob_name)
    try:
        blob.upload_from_string(
            json.dumps(payload, indent=2, default=str),
            content_type="application/json",
            if_generation_match=0,
        )
        return True
    except PreconditionFailed:
        _log(f"Marker already exists (create-only 412 race won by peer): {done_blob_name}")
        return False


def _bundle_tag(bundle: pipe.FrozenV2Bundle) -> str:
    return f"v21_{bundle.cut_config_hash[:12]}"


def _is_tile_v21_done(bucket: Any, out_prefix: str, tile_id: str, btag: str) -> bool:
    return bool(bucket.blob(f"{out_prefix.strip('/')}/tiles/{tile_id}/{btag}.done").exists())


def _is_tile_v1_done(bucket: Any, v1_prefix: str, tile_id: str) -> bool:
    return bool(bucket.blob(f"{v1_prefix.strip('/')}/{tile_id}/tile_summary.json").exists())


def score_tile_v21_atomic(
    bucket: Any,
    bundle: pipe.FrozenV2Bundle,
    tile_id: str,
    *,
    v1_prefix: str,
    out_prefix: str,
    scratch_root: Path,
    vm_name: str,
    gold_probe_sink: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """Download verified GCS parquet -> score calibrated v2.1 -> upload verified JSONs + create-only .done."""
    btag = _bundle_tag(bundle)
    tile_out_pfx = f"{out_prefix.strip('/')}/tiles/{tile_id}"
    done_blob = f"{tile_out_pfx}/{btag}.done"
    if bucket.blob(done_blob).exists():
        # If this is a GOLD tile and we haven't recorded gold_probe_sink yet, hydrate from detections_v21.json if needed
        return None

    t0 = time.time()
    work = scratch_root / f"v21_{tile_id}_{os.getpid()}"
    work.mkdir(parents=True, exist_ok=True)
    try:
        pq_path = work / "clean_lightcurves.parquet"
        t_dl0 = time.time()
        _download_blob_verified(bucket, f"{v1_prefix.strip('/')}/{tile_id}/clean_lightcurves.parquet", pq_path)
        dl_s = time.time() - t_dl0
        pq_mb = pq_path.stat().st_size / 1e6

        t_ld0 = time.time()
        stars, load_stats = pipe.load_dr4_stars_from_parquets(
            [(tile_id, pq_path)],
            bundle.eligibility_config,
            cm_cfg=bundle.common_mode_config,
        )
        load_s = time.time() - t_ld0

        t_sc0 = time.time()
        bundle.verify_integrity()
        all_records = pipe.score_and_accept_stars(
            stars,
            bundle,
            prefer_cuda=False,
            progress_label=f"tile_{tile_id}" if len(stars) >= 5000 else "",
        )
        cands, summary = pipe.summarize_accepted_scan_records(all_records, bundle)
        score_s = time.time() - t_sc0

        # Optional blind recovery telemetry for the 10 GOLD source_ids (strictly observational, zero cut changes!)
        if gold_probe_sink is not None:
            for rec in all_records:
                sid_str = str(rec.get("source_id_str") or rec.get("source_id"))
                if int(rec["source_id"]) in GOLD10_INT_SET:
                    gold_probe_sink[sid_str] = {
                        "source_id": sid_str,
                        "tile_id": tile_id,
                        "split": rec.get("split"),
                        "accepted_primary": bool(rec.get("accepted")),
                        "accepted_strict": bool(rec.get("accepted") and rec.get("above_strict_threshold")),
                        "pre_cluster_accepted": bool(rec.get("pre_cluster_accepted")),
                        "tile_epoch_cluster_vetoed": bool(rec.get("tile_epoch_cluster_vetoed")),
                        "pass_deterministic_vetoes": bool(rec.get("pass_deterministic_vetoes")),
                        "pass_spurious_veto": bool(rec.get("pass_spurious_veto")),
                        "pass_marked_transits": bool(rec.get("pass_marked_transits")),
                        "pass_loo_veto": bool(rec.get("pass_loo_veto")),
                        "pass_cm_veto": bool(rec.get("pass_cm_veto")),
                        "pass_amp_floor": bool(rec.get("pass_amp_floor")),
                        "pass_score_threshold": bool(rec.get("pass_score_threshold")),
                        "ensemble_score": float(rec.get("ensemble_score", 0.0)),
                        "tabular_score": float(rec.get("tabular_score", 0.0)),
                        "waveform_score": float(rec.get("waveform_score", 0.0)),
                        "threshold_primary": float(bundle.threshold_primary),
                        "threshold_strict": float(bundle.threshold_strict),
                        "primary_korb": rec.get("primary_korb"),
                        "korbs": list(rec.get("korbs") or []),
                        "g_amp_mean_pct": rec.get("g_amp_mean_pct"),
                        "g_amp_peak_pct": rec.get("g_amp_peak_pct"),
                        "z_joint": rec.get("z_joint"),
                        "t_peak": rec.get("t_peak"),
                    }

        summary["tile_id"] = tile_id
        summary["bundle_tag"] = btag
        summary["vm_name"] = vm_name
        summary["load_stats"] = load_stats
        summary["parquet_mb"] = round(pq_mb, 2)
        summary["dl_s"] = round(dl_s, 2)
        summary["load_s"] = round(load_s, 2)
        summary["score_s"] = round(score_s, 2)

        det_path = work / "detections_v21.json"
        sum_path = work / "summary_v21.json"
        pipe.write_redacted_json(det_path, cands)
        pipe.write_redacted_json(sum_path, summary)

        # Upload BOTH outputs with MD5 verification BEFORE creating `.done` marker!
        t_up0 = time.time()
        up_det = _upload_file_verified(bucket, det_path, f"{tile_out_pfx}/detections_v21.json")
        up_sum = _upload_file_verified(bucket, sum_path, f"{tile_out_pfx}/summary_v21.json")
        up_s = time.time() - t_up0

        total_s = time.time() - t0
        e2e_rate = len(stars) / max(total_s, 1e-6)
        done_payload = {
            "tile_id": tile_id,
            "bundle_tag": btag,
            "cut_config_hash": bundle.cut_config_hash,
            "threshold_primary": float(bundle.threshold_primary),
            "threshold_strict": float(bundle.threshold_strict),
            "completed_utc": datetime.now(timezone.utc).isoformat(),
            "vm_name": vm_name,
            "n_eligible_stars": int(len(stars)),
            "n_pre_cluster_accepted": int(summary["n_pre_cluster_accepted"]),
            "n_accepted_primary": int(summary["n_accepted_total"]),
            "n_accepted_strict": int(summary["n_accepted_strict"]),
            "alerts_per_10k_primary": float(summary["uncapped_alert_rate_per_10k"]),
            "total_e2e_s": round(total_s, 2),
            "e2e_stars_per_s": round(e2e_rate, 2),
            "outputs": [up_det, up_sum],
        }
        created = _write_create_only_done_marker(bucket, done_blob, done_payload)
        _log(
            f"DONE v2.1 tile={tile_id} ({total_s:.1f}s: dl={dl_s:.1f}s ld={load_s:.1f}s sc={score_s:.1f}s up={up_s:.1f}s) | "
            f"n={len(stars):,} ({e2e_rate:.1f} stars/s) | alerts={summary['n_accepted_total']} "
            f"(strict={summary['n_accepted_strict']}, pre={summary['n_pre_cluster_accepted']}) | marker_created={created}"
        )
        return done_payload
    finally:
        shutil.rmtree(work, ignore_errors=True)


def _upload_gold10_report(
    bucket: Any,
    bundle: pipe.FrozenV2Bundle,
    out_prefix: str,
    gold_probe: dict[str, dict[str, Any]],
) -> None:
    rows = []
    n_found_in_tiles = 0
    n_rec_primary = 0
    n_rec_strict = 0
    for sid in GOLD10_SOURCE_IDS:
        info = gold_probe.get(sid)
        if info is None:
            rows.append({"source_id": sid, "found_in_priority_tiles": False, "accepted_primary": False, "accepted_strict": False})
        else:
            n_found_in_tiles += 1
            if info.get("accepted_primary"):
                n_rec_primary += 1
            if info.get("accepted_strict"):
                n_rec_strict += 1
            rows.append({"found_in_priority_tiles": True, **info})
    payload = {
        "checked_utc": datetime.now(timezone.utc).isoformat(),
        "bundle_tag": _bundle_tag(bundle),
        "cut_config_hash": bundle.cut_config_hash,
        "threshold_primary": float(bundle.threshold_primary),
        "threshold_strict": float(bundle.threshold_strict),
        "priority_gold_tiles": list(PRIORITY_GOLD_TILES),
        "n_gold_targets": len(GOLD10_SOURCE_IDS),
        "n_found_in_tiles": n_found_in_tiles,
        "n_recovered_primary": n_rec_primary,
        "n_recovered_strict": n_rec_strict,
        "stars": rows,
    }
    blob_name = f"{out_prefix.strip('/')}/gold10_blind_recovery_check.json"
    bucket.blob(blob_name).upload_from_string(
        json.dumps(payload, indent=2, default=str),
        content_type="application/json",
    )
    _log(
        f"UPLOADED GOLD-10 BLIND RECOVERY CHECK -> gs://{bucket.name}/{blob_name}: "
        f"found={n_found_in_tiles}/10 | recovered_primary={n_rec_primary}/10 | recovered_strict={n_rec_strict}/10"
    )


def _write_heartbeat(
    bucket: Any,
    out_prefix: str,
    vm_name: str,
    *,
    mode: str,
    btag: str,
    tiles_done: int,
    tiles_failed: int,
    last_tile: str,
    status: str,
) -> None:
    try:
        hb = {
            "ts_utc": datetime.now(timezone.utc).isoformat(),
            "vm_name": vm_name,
            "mode": mode,
            "bundle_tag": btag,
            "status": status,
            "tiles_done_session": int(tiles_done),
            "tiles_failed_session": int(tiles_failed),
            "last_tile": last_tile,
        }
        bucket.blob(f"{out_prefix.strip('/')}/heartbeats/{vm_name}.json").upload_from_string(
            json.dumps(hb, indent=2),
            content_type="application/json",
        )
    except Exception as exc:
        _log(f"Heartbeat write warning (non-fatal): {exc}")


def _list_v1_ready_tiles_with_age(bucket: Any, v1_prefix: str) -> list[tuple[str, float]]:
    """Return sorted list of (tile_id, age_seconds_since_summary_upload) for completed v1 tiles."""
    pfx = v1_prefix.strip("/") + "/"
    now_ts = time.time()
    out: list[tuple[str, float]] = []
    for blob in bucket.list_blobs(prefix=pfx):
        name = str(blob.name)
        if not name.endswith("/tile_summary.json"):
            continue
        rel = name[len(pfx) :]
        parts = rel.split("/")
        if len(parts) == 2 and parts[1] == "tile_summary.json":
            upd = blob.updated.timestamp() if getattr(blob, "updated", None) is not None else 0.0
            out.append((parts[0], max(0.0, now_ts - upd)))
    out.sort(key=lambda x: x[0])
    return out


def _list_v21_done_tiles(bucket: Any, out_prefix: str, btag: str) -> set[str]:
    pfx = f"{out_prefix.strip('/')}/tiles/"
    suffix = f"/{btag}.done"
    done: set[str] = set()
    for blob in bucket.list_blobs(prefix=pfx):
        name = str(blob.name)
        if name.endswith(suffix):
            rel = name[len(pfx) :]
            parts = rel.split("/")
            if len(parts) == 2:
                done.add(parts[0])
    return done


def run_replay_mode(
    bucket: Any,
    bundle: pipe.FrozenV2Bundle,
    args: argparse.Namespace,
    vm_name: str,
    scratch_root: Path,
) -> int:
    btag = _bundle_tag(bundle)
    deadline_ts = datetime.fromisoformat(args.stop_utc.replace("Z", "+00:00")).timestamp()
    tiles_done = 0
    tiles_failed = 0
    gold_probe: dict[str, dict[str, Any]] = {}
    gold_report_uploaded = False
    gold_tiles_done_set: set[str] = set()
    initial_backlog_seen: set[str] | None = None

    while time.time() < deadline_ts:
        v1_ready = _list_v1_ready_tiles_with_age(bucket, args.v1_prefix)
        v21_done = _list_v21_done_tiles(bucket, args.out_prefix, btag)
        if initial_backlog_seen is None:
            initial_backlog_seen = {tid for tid, _ in v1_ready}
            _log(f"Replay startup: {len(initial_backlog_seen)} v1 tiles in GCS, {len(v21_done)} already have {btag}.done")

        ready_map = dict(v1_ready)
        # Order: PRIORITY_GOLD_TILES first, then remaining initial backlog, then newer tiles aged >= 240s
        # (giving VM-2/3/4 4 min to commit their own v2.1 score before VM-1 sweeps up any orphaned tile!)
        queue: list[str] = []
        seen_q: set[str] = set()
        for tid in PRIORITY_GOLD_TILES:
            if tid in ready_map:
                if tid in v21_done:
                    gold_tiles_done_set.add(tid)
                elif tid not in seen_q:
                    queue.append(tid)
                    seen_q.add(tid)

        for tid, age_s in v1_ready:
            if tid in v21_done or tid in seen_q:
                continue
            if (tid in initial_backlog_seen) or (age_s >= float(args.new_tile_grace_s)):
                queue.append(tid)
                seen_q.add(tid)

        if not queue:
            if not gold_report_uploaded and all(t in gold_tiles_done_set for t in PRIORITY_GOLD_TILES if t in ready_map):
                _upload_gold10_report(bucket, bundle, args.out_prefix, gold_probe)
                gold_report_uploaded = True
            _log(f"Replay caught up ({len(v21_done)}/{len(v1_ready)} done); sleeping {args.poll_s}s for new tiles...")
            _write_heartbeat(
                bucket, args.out_prefix, vm_name, mode="replay", btag=btag,
                tiles_done=tiles_done, tiles_failed=tiles_failed, last_tile="IDLE_POLL", status="polling",
            )
            time.sleep(float(args.poll_s))
            continue

        for tid in queue:
            if time.time() >= deadline_ts:
                _log(f"Reached stop_utc={args.stop_utc}; exiting cleanly.")
                return 0
            try:
                sink = gold_probe if tid in PRIORITY_GOLD_TILES else None
                res = score_tile_v21_atomic(
                    bucket, bundle, tid,
                    v1_prefix=args.v1_prefix,
                    out_prefix=args.out_prefix,
                    scratch_root=scratch_root,
                    vm_name=vm_name,
                    gold_probe_sink=sink,
                )
                if res is not None:
                    tiles_done += 1
                    _write_heartbeat(
                        bucket, args.out_prefix, vm_name, mode="replay", btag=btag,
                        tiles_done=tiles_done, tiles_failed=tiles_failed, last_tile=tid, status="running",
                    )
                if tid in PRIORITY_GOLD_TILES:
                    gold_tiles_done_set.add(tid)
                    if not gold_report_uploaded and all(t in gold_tiles_done_set for t in PRIORITY_GOLD_TILES if t in ready_map):
                        _upload_gold10_report(bucket, bundle, args.out_prefix, gold_probe)
                        gold_report_uploaded = True
            except Exception as exc:
                tiles_failed += 1
                _log(f"ERROR replay tile={tid}: {exc}\n{traceback.format_exc()}")
                time.sleep(2.0)

    return 0


def run_harvest_and_v21_mode(
    bucket: Any,
    bundle: pipe.FrozenV2Bundle,
    args: argparse.Namespace,
    vm_name: str,
    scratch_root: Path,
) -> int:
    import dza_multitile_harvester as harv  # noqa: E402
    from gaia_dipper import dr4_invariants as di  # noqa: E402
    from gaia_dipper.config import DetectorConfig  # noqa: E402

    btag = _bundle_tag(bundle)
    deadline_ts = datetime.fromisoformat(args.stop_utc.replace("Z", "+00:00")).timestamp()

    elig_cfg, det_cfg, fm = harv.load_frozen_configs()
    det_d = {k: v for k, v in fm["detector_config"].items() if k in DetectorConfig.__dataclass_fields__}
    dr3_locks = harv.load_dr3_lock_ids()

    # Fail-closed Part 5 ESA Known Issues gate (identical to dza_multitile_harvester.main)
    part5 = di.fetch_esa_dr4_known_issues()
    _log(
        f"Frozen v1 verified: T={det_cfg.score_threshold} hash={det_cfg.config_hash()} "
        f"dr3_locks={len(dr3_locks):,} | Part 5 state={part5.get('state')} critical={part5.get('critical_photometry_issue_detected')}"
    )
    if part5.get("state") != "PASS" or bool(part5.get("critical_photometry_issue_detected")):
        raise RuntimeError(f"BLOCKED by Part 5 ESA Known Issues gate: {part5}")

    tile_list = [
        ln.strip() for ln in Path(args.tiles_file).read_text(encoding="utf-8").splitlines()
        if ln.strip() and not ln.strip().startswith("#")
    ]
    _log(f"Loaded disjoint tile queue ({args.wave}): {len(tile_list)} tiles from {args.tiles_file}")

    tiles_done = 0
    tiles_failed = 0
    for idx, tid in enumerate(tile_list, start=1):
        if time.time() >= deadline_ts:
            _log(f"Reached stop_utc={args.stop_utc}; stopping cleanly after {tiles_done} tiles.")
            break
        v1_done = _is_tile_v1_done(bucket, args.v1_prefix, tid)
        v21_done = _is_tile_v21_done(bucket, args.out_prefix, tid, btag)
        if v1_done and v21_done:
            _log(f"[{idx}/{len(tile_list)}] tile={tid}: BOTH v1 and {btag} already done -> skip")
            continue

        try:
            if not v1_done:
                _log(f"[{idx}/{len(tile_list)}] tile={tid}: harvesting ESA CDN77 + decoding + frozen v1...")
                harv.process_one_tile(
                    tid,
                    wave=args.wave,
                    run_id=args.run_id,
                    elig_cfg=elig_cfg,
                    det_cfg=det_cfg,
                    det_d=det_d,
                    dr3_locks=dr3_locks,
                    bucket=bucket,
                    mag_mode="calibrated",
                    source="cdn77",
                    gcs_raw_prefix="",
                    score_workers=int(args.workers),
                )
            if not _is_tile_v21_done(bucket, args.out_prefix, tid, btag):
                _log(f"[{idx}/{len(tile_list)}] tile={tid}: scoring calibrated v2.1 ({args.workers}w)...")
                score_tile_v21_atomic(
                    bucket, bundle, tid,
                    v1_prefix=args.v1_prefix,
                    out_prefix=args.out_prefix,
                    scratch_root=scratch_root,
                    vm_name=vm_name,
                )
            tiles_done += 1
            _write_heartbeat(
                bucket, args.out_prefix, vm_name, mode="harvest_and_v21", btag=btag,
                tiles_done=tiles_done, tiles_failed=tiles_failed, last_tile=tid, status="running",
            )
        except Exception as exc:
            tiles_failed += 1
            _log(f"ERROR harvest_and_v21 tile={tid}: {exc}\n{traceback.format_exc()}")
            _write_heartbeat(
                bucket, args.out_prefix, vm_name, mode="harvest_and_v21", btag=btag,
                tiles_done=tiles_done, tiles_failed=tiles_failed, last_tile=f"FAIL:{tid}", status="running",
            )
            time.sleep(3.0)

    _write_heartbeat(
        bucket, args.out_prefix, vm_name, mode="harvest_and_v21", btag=btag,
        tiles_done=tiles_done, tiles_failed=tiles_failed, last_tile="QUEUE_COMPLETE", status="finished",
    )
    _log(f"HARVEST_AND_V21 COMPLETE ({args.wave}): done={tiles_done}, failed={tiles_failed}")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["replay", "harvest_and_v21"], required=True)
    ap.add_argument("--bucket", default=DEFAULT_BUCKET)
    ap.add_argument("--bundle-blob", default=DEFAULT_BUNDLE_BLOB)
    ap.add_argument("--v1-prefix", default=DEFAULT_V1_PREFIX)
    ap.add_argument("--out-prefix", default=DEFAULT_OUT_PREFIX)
    ap.add_argument("--run-id", default="dr4_v1_r2")
    ap.add_argument("--wave", default="NIGHT_V21")
    ap.add_argument("--tiles-file", default="")
    ap.add_argument("--workers", type=int, default=24)
    ap.add_argument("--scratch-root", default="/tmp/dr4_scratch")
    ap.add_argument("--poll-s", type=float, default=45.0)
    ap.add_argument("--new-tile-grace-s", type=float, default=240.0)
    ap.add_argument("--stop-utc", default="2026-12-03T10:25:00Z")
    ap.add_argument("--vm-name", default="")
    args = ap.parse_args()

    os.environ["V21_MAX_WORKERS"] = str(args.workers)
    vm_name = args.vm_name.strip() or socket.gethostname()
    scratch_root = Path(args.scratch_root)
    scratch_root.mkdir(parents=True, exist_ok=True)

    client = storage.Client()
    bucket = client.bucket(args.bucket)

    bundle_local = Path("/opt/dr4/night_v21/v2_dr4_frozen_bundle_calibrated.pkl")
    _log(f"[{vm_name}] Downloading calibrated bundle gs://{args.bucket}/{args.bundle_blob} ...")
    dt_b = _download_blob_verified(bucket, args.bundle_blob, bundle_local)
    bundle = pipe.FrozenV2Bundle.load(bundle_local)
    _log(
        f"[{vm_name}] Loaded calibrated bundle in {dt_b:.1f}s | tag={_bundle_tag(bundle)} "
        f"hash={bundle.cut_config_hash} th_p={bundle.threshold_primary:.6f} th_s={bundle.threshold_strict:.6f}"
    )

    if args.mode == "replay":
        return run_replay_mode(bucket, bundle, args, vm_name, scratch_root)
    if not args.tiles_file:
        raise ValueError("--tiles-file is required in harvest_and_v21 mode")
    return run_harvest_and_v21_mode(bucket, bundle, args, vm_name, scratch_root)


if __name__ == "__main__":
    raise SystemExit(main())
