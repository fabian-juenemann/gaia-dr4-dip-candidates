"""Pilot-measured sharded DZA control-star read planner reusing cat1.fetch_dza_sharded."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.dza_controls_plan import main

    raise SystemExit(main())

import argparse
import hashlib
import json
import math
from pathlib import Path
import re
import shlex

from cat1 import dza_runlist, egress, fetch_dza_pilot as pilot, fetch_dza_sharded as sharded
from cat1.calibration import plan as cal_plan
from cloud import launch
from tools import build_calibration_inputs as build
from tools.backup_manifest import open_regular


# Measured 100-source serial DZA pilot summary:
# Source: gs://your-gcs-bucket/v1_release/runs/dza-runlist-pilot-20261208T061922.561464950Z-f03a3a41/
#         out/dza_pilot/e449bc337fce45f199b33127eb1290fb/summary.json (generation 1796714360704839, 5,166 bytes).
PILOT_SUMMARY_URI = (
    f"gs://{egress.PRIVATE_BUCKET}/v1_release/runs/"
    "dza-runlist-pilot-20261208T061922.561464950Z-f03a3a41/out/dza_pilot/"
    "e449bc337fce45f199b33127eb1290fb/summary.json#1796714360704839"
)
PILOT_MEASURED = {
    "sources": 100, "duration_seconds": 3297.084810469, "bytes_read": 13_296_199_498, "requests": 94_441,
    "region_inventory": {"bytes_read": 95_225, "cost_eur": 1.2987565616665995e-05,
                         "duration_seconds": 0.21252380099998902, "requests": 2},
    "tile_index": {
        "af": {"bytes_read": 98_283_843, "cost_eur": 0.06144253007328337,
               "duration_seconds": 1005.4232193810005, "requests": 30_078},
        "ast": {"bytes_read": 394_448_864, "cost_eur": 0.12042208233684434,
                "duration_seconds": 1970.5431655119983, "requests": 60_993},
    },
    "source_work": {"bytes_read": 12_803_371_566, "cost_eur": 0.019610916219583392,
                    "duration_seconds": 320.905901775001, "requests": 3368},
    "estimate": {"tile_index": {"af": {"tiles_pilot": 99, "tiles_full": 1776},
                                "ast": {"tiles_pilot": 99, "tiles_full": 1776}}},
}

# Source: research/reports/dzapin5_report.md:65 (G7V2 6-column ast stage-2 bytes / baseline bytes).
STAGE2_BYTE_RATIO = 5_891_288_057_873 / 5_302_872_212_002
# Source: research/dza/dzarows2_report.md:50 (median 50-record GCS batch latency, 2.277 s/batch).
LOG_FLUSH_SECONDS_PER_BATCH = 2.277
# Source: research/pricing_gcp_spot_20261208.md:13-20 (europe-west3 Spot N2: 8*0.017473 + 32*0.002341 = 0.214696 EUR/h;
# covered by cloud/launch.py SPOT_HOURLY_EUR["n2-standard-8"] = 0.22 EUR/h) and :26-28 (inbound 0.0 EUR/GB).
DEFAULT_MACHINE, DEFAULT_ZONE = "n2-standard-8", "europe-west3-a"
SPOT_N2_8_EUR_PER_HOUR_RECORD = 8 * 0.017473 + 32 * 0.002341
SPOT_N2_8_EUR_PER_HOUR_CEILING = float(launch.SPOT_HOURLY_EUR[DEFAULT_MACHINE])
INBOUND_EUR_PER_GB = 0.0
# Source: research/delegated_vote_20261209_g7v2.txt:148 (retry byte margin: largest shard x 1.056).
SHARD_RETRY_MARGIN = 1.056
# Rule 28 (FP13 external path): minimum Spot shard count for early sharded CTLDZA (8 to 14 Spot
# shards), inherited from cat1/fetch_dza_sharded.py:40 (DEFAULT_SHARD_COUNT = 8, PROPOSED
# 2026-12-08) and bounded above by cloud/launch.py MAX_COUNT = 14.
EARLY_MIN_SHARDS = sharded.DEFAULT_SHARD_COUNT
# PROPOSED (rule 28, FP13 external path, 2026-12-10): no external literature source found
# for the offline G8 footer replan Spot VM --max-run deadline (searched
# docs/PREREGISTRATION.md, docs/CALIBRATION_PLAN.md, research/owner_answer*); chosen after
# seeing measured full 3,552-tile offline replan timing in research/reports/dzapin5_report.md:50-54
# ("wall_s = 1109.8444 s" local Pass 1 + ~44m22s direct GCS pass through 2,791/3,552 plans)
# plus VM_STARTUP_MINUTES (15m) and VM_DEADLINE_BUFFER_MINUTES (30m), rounded to 120m
# (matching the 120m Spot window in research/reports/dzapin1_report.md:130).
REPLAN_VM_MAX_RUN = "120m"
# Source: research/reports/ctlpin1_report.md:85 (stored G8 stage-1 Parquet footers in GCS).
DEFAULT_G8_STAGE1_PREFIX = f"gs://{egress.PRIVATE_BUCKET}/v1_release/dza/stage1_20261208/out/shards"
# technical: 15m VM startup (cloud/calibration_inputs_job.py:57) + 30m Spot jitter buffer; sizing metadata only.
VM_STARTUP_MINUTES, VM_DEADLINE_BUFFER_MINUTES = 15, 30
# technical: single-component GCS run identifier regex for v1_release/dza/<run_id>; stops invalid names.
RUN_ID_RE = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}")
# Closed until owner decision D-CTLEARLY records an approved CTLDZA go record.
CTLDZA_GO_RECORD = None
# technical: exact key-value line parser for ctldza_max_cost_eur in a plain-text CTLDZA go record; stops on missing/ambiguous cap.
GO_COST_CAP_LINE_RE = re.compile(
    r"(?m)^[ \t]*ctldza_max_cost_eur[ \t]*[:=][ \t]*([0-9]+(?:\.[0-9]+)?)[ \t]*(?:EUR)?[ \t]*$"
)


def control_roster_size_range(design=None):
    """Return the realistic control-star roster size range from docs/CALIBRATION_PLAN.md and C92."""
    derived = build.derive_pool_caps(cal_plan.read_plan().design if design is None else design)
    base_total, cands = derived["total"], dza_runlist.CANDIDATE_COUNT
    return dict(
        base_demand_controls=base_total,
        base_by_stratum={k: sum(v) for k, v in derived["caps"].items()},
        base_per_bin_by_stratum={k: list(v) for k, v in derived["caps"].items()},
        buffer_25pct_controls=math.ceil(base_total * 1.25),
        buffer_50pct_controls=math.ceil(base_total * 1.50),
        pool_limit=build.POOL_LIMIT, d1_pool_ceiling=build.D1_POOL_CEILING, fixed_candidates=cands,
        candidates_and_controls_base=base_total + cands,
        candidates_and_controls_pool_limit=build.POOL_LIMIT + cands,
        candidates_and_controls_d1_ceiling=build.D1_POOL_CEILING + cands,
    )


def _extract_pilot_metrics(pilot_summary):
    summary = PILOT_MEASURED if pilot_summary is None else pilot_summary
    if not isinstance(summary, dict):
        raise ValueError("pilot_summary must be a JSON object")
    try:
        sources, inv, idx, src = summary["sources"], summary["region_inventory"], summary["tile_index"], summary["source_work"]
        est_af = summary["estimate"]["tile_index"]["af"]
        tiles_pilot, tiles_full = est_af["tiles_pilot"], est_af["tiles_full"]
    except (KeyError, TypeError) as exc:
        raise ValueError(f"Incomplete pilot summary fields: {exc}") from exc
    if any(type(v) is not int or v <= 0 for v in (sources, tiles_pilot, tiles_full)):
        raise ValueError("Invalid pilot source or tile counts")
    return sources, inv, idx, src, tiles_pilot, tiles_full


def estimate_read(source_count, *, workers=sharded.DEFAULT_SHARD_COUNT, tiles_full=None,
                  eur_per_hour=SPOT_N2_8_EUR_PER_HOUR_CEILING, eur_per_gb=INBOUND_EUR_PER_GB,
                  stage2_multiplier=STAGE2_BYTE_RATIO, target_wall_hours=2.0, pilot_summary=None):
    """Estimate stage-1 index and stage-2 row timing, bytes, requests, workers, and compute cost."""
    if type(source_count) is not int or source_count <= 0:
        raise ValueError("source_count must be a positive integer")
    if type(workers) is not int or not 1 <= workers <= sharded.MAX_SHARDS:
        raise ValueError(f"workers must be between 1 and {sharded.MAX_SHARDS}")
    if any(not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v) or v < 0
           for v in (eur_per_hour, eur_per_gb)):
        raise ValueError("eur_per_hour and eur_per_gb must be finite and nonnegative")
    if any(not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v) or v <= 0
           for v in (stage2_multiplier, target_wall_hours)):
        raise ValueError("stage2_multiplier and target_wall_hours must be finite and positive")

    pilot_n, inv, idx, src, tiles_pilot, default_full = _extract_pilot_metrics(pilot_summary)
    eff_tiles = default_full if tiles_full is None else tiles_full
    if type(eff_tiles) is not int or eff_tiles <= 0:
        raise ValueError("tiles_full must be a positive integer")

    rates = (float(eur_per_hour), float(eur_per_gb))
    inv_in = dict(inv, cost_eur=pilot.cost_eur(inv["duration_seconds"], inv["bytes_read"], *rates))
    base = pilot.extrapolate(inv_in, idx, src, pilot_n, source_count, tiles_pilot, eff_tiles, rates)
    s1_parts = (base["region_inventory"], base["tile_index"]["af"], base["tile_index"]["ast"])
    s1_sec = sum(p["duration_seconds"] for p in s1_parts)
    s1_bytes = sum(p["bytes_read"] for p in s1_parts)
    s1_reqs = sum(p["requests"] for p in s1_parts)

    sw = base["source_work"]
    s2_sec = sw["duration_seconds"] if stage2_multiplier == 1.0 else sw["duration_seconds"] * stage2_multiplier
    s2_bytes = sw["bytes_read"] if stage2_multiplier == 1.0 else round(sw["bytes_read"] * stage2_multiplier)
    s2_reqs = sw["requests"] if stage2_multiplier == 1.0 else math.ceil(sw["requests"] * stage2_multiplier)

    product_tiles = eff_tiles * len(sharded.PRODUCTS)
    log_batches = product_tiles + (s2_reqs // sharded.REQUEST_LOG_BATCH_RECORDS)
    log_sec = log_batches * LOG_FLUSH_SECONDS_PER_BATCH
    s1_eur = pilot.cost_eur(s1_sec, s1_bytes, *rates)
    s2_eur = pilot.cost_eur(s2_sec, s2_bytes, *rates)
    s2_log_eur = pilot.cost_eur(s2_sec + log_sec, s2_bytes, *rates)
    target_s, bytes_per_shard = target_wall_hours * 3600.0, math.ceil(s2_bytes / workers)

    return dict(
        source_count=source_count, workers=workers, tiles_full=eff_tiles, product_tiles=product_tiles,
        stage2_multiplier=stage2_multiplier,
        pilot_unit_times=dict(
            pilot_sources=pilot_n,
            pilot_total_seconds=float((PILOT_MEASURED if pilot_summary is None else pilot_summary).get("duration_seconds", 0.0)),
            index_seconds_per_product_tile=(idx["af"]["duration_seconds"] + idx["ast"]["duration_seconds"]) / (2 * tiles_pilot),
            row_seconds_per_source_baseline=src["duration_seconds"] / pilot_n,
            row_seconds_per_source_stage2=(src["duration_seconds"] / pilot_n) * stage2_multiplier,
            row_bytes_per_source_baseline=src["bytes_read"] / pilot_n,
            row_bytes_per_source_stage2=(src["bytes_read"] / pilot_n) * stage2_multiplier,
            row_mb_per_second_measured=(src["bytes_read"] / 1e6) / src["duration_seconds"],
        ),
        stage1_index_seconds=s1_sec, stage1_index_bytes=s1_bytes, stage1_index_requests=s1_reqs,
        stage1_wall_minutes=s1_sec / workers / 60.0, stage1_compute_eur_ceiling=s1_eur,
        stage2_rows_seconds=s2_sec, stage2_rows_bytes=s2_bytes, stage2_rows_requests=s2_reqs,
        stage2_log_flush_batches=log_batches, stage2_log_flush_seconds=log_sec,
        stage2_wall_minutes=s2_sec / workers / 60.0,
        stage2_with_log_wall_minutes=(s2_sec + log_sec) / workers / 60.0,
        stage2_bytes_per_shard=bytes_per_shard,
        recommended_max_bytes_per_shard=math.ceil(bytes_per_shard * SHARD_RETRY_MARGIN),
        stage2_compute_eur_ceiling=s2_eur, stage2_with_log_compute_eur_ceiling=s2_log_eur,
        serial_total_seconds=s1_sec + s2_sec, serial_total_hours=(s1_sec + s2_sec) / 3600.0,
        total_bytes=s1_bytes + s2_bytes, total_requests=s1_reqs + s2_reqs,
        total_compute_eur_ceiling=s1_eur + s2_eur, total_compute_with_log_eur_ceiling=s1_eur + s2_log_eur,
        workers_for_2h_index=math.ceil(s1_sec / target_s),
        workers_for_2h_rows=math.ceil(s2_sec / target_s),
        workers_for_2h_rows_with_log=math.ceil((s2_sec + log_sec) / target_s),
        recommended_workers=sharded.DEFAULT_SHARD_COUNT,
    )


def build_sharded_plan(source_count, *, workers=sharded.DEFAULT_SHARD_COUNT, run_id="dza_controls_20261210",
                       scope=sharded.SCOPE_CANDIDATES_CONTROLS,
                       run_list_bucket_uri=f"gs://{egress.PRIVATE_BUCKET}/v1_release/codexbox/ctxdata/runlist_20261207.parquet",
                       controls_bucket_uri=f"gs://{egress.PRIVATE_BUCKET}/v1_release/inputs/calibration_pool.parquet",
                       machine=DEFAULT_MACHINE, zone=DEFAULT_ZONE, disk_gb=50, pilot_summary=None):
    """Build a sharded two-stage DZA control-star plan reusing cat1.fetch_dza_sharded."""
    if not isinstance(run_id, str) or not RUN_ID_RE.fullmatch(run_id):
        raise ValueError(f"Invalid DZA control-star run_id: {run_id!r}")
    if scope not in sharded.SCOPES or machine not in launch.SPOT_HOURLY_EUR:
        raise ValueError(f"Invalid scope {scope!r} or Spot machine {machine!r}")

    eur_per_hour = float(launch.SPOT_HOURLY_EUR[machine])
    est = estimate_read(source_count, workers=workers, eur_per_hour=eur_per_hour,
                        eur_per_gb=INBOUND_EUR_PER_GB, pilot_summary=pilot_summary)
    s1_ckpt = f"gs://{egress.PRIVATE_BUCKET}/v1_release/dza/{run_id}_stage1"
    s2_ckpt = f"gs://{egress.PRIVATE_BUCKET}/v1_release/dza/{run_id}_stage2"
    sharded._dza_checkpoint_prefix(s1_ckpt)
    sharded._dza_checkpoint_prefix(s2_ckpt)

    idx_m = max(150, math.ceil(est["stage1_wall_minutes"] + VM_STARTUP_MINUTES + VM_DEADLINE_BUFFER_MINUTES))
    rows_m = max(150, math.ceil(est["stage2_with_log_wall_minutes"] + VM_STARTUP_MINUTES + VM_DEADLINE_BUFFER_MINUTES))
    rows_cost_cap = round((rows_m / 60.0) * eur_per_hour, 2)
    s1_vm = float(launch.estimate_cost(launch.Job("dza-ctl-s1", "true", machine, zone, f"{idx_m}m", disk_gb,
                                                  f"gs://{egress.PRIVATE_BUCKET}/v1_release/probe_runs/{run_id}_s1", spot=True)))
    m_vm = float(launch.estimate_cost(launch.Job("dza-ctl-m", "true", machine, zone, "150m", disk_gb,
                                                 f"gs://{egress.PRIVATE_BUCKET}/v1_release/probe_runs/{run_id}_m", spot=True)))
    s2_vm = float(launch.estimate_cost(launch.Job("dza-ctl-s2", "true", machine, zone, f"{rows_m}m", disk_gb,
                                                  f"gs://{egress.PRIVATE_BUCKET}/v1_release/probe_runs/{run_id}_s2", spot=True)))

    scope_args = (f"--scope {shlex.quote(scope)} --run-list /work/in/runlist_20261207.parquet"
                  + (" --controls /work/in/calibration_pool.parquet" if scope == sharded.SCOPE_CANDIDATES_CONTROLS else ""))
    copy_in = (f"gcloud storage cp --do-not-decompress {shlex.quote(run_list_bucket_uri)} /work/in/runlist_20261207.parquet "
               f"--project={launch.PROJECT}; gcloud storage cp --do-not-decompress {shlex.quote(controls_bucket_uri)} "
               f"/work/in/calibration_pool.parquet --project={launch.PROJECT}; ")
    idx_base = (f"set -euo pipefail; mkdir -p /work/in; {copy_in}"
                f"python -B -m cat1.fetch_dza_sharded index {scope_args} --checkpoint-bucket {shlex.quote(s1_ckpt)} "
                f"--shards {workers} --max-bytes {sharded.DEFAULT_MAX_BYTES_PER_SHARD} "
                f"--max-cost-eur {sharded.DEFAULT_MAX_COST_EUR_PER_SHARD} "
                f"--eur-per-hour {eur_per_hour:.2f} --eur-per-gb {INBOUND_EUR_PER_GB:.1f}")
    rows_cmd = (f"set -euo pipefail; mkdir -p /work/in; gcloud storage cp --do-not-decompress "
                f"{shlex.quote(s1_ckpt + '/out/shards/index_manifest.json')} /work/in/index_manifest.json --project={launch.PROJECT}; "
                f"python -B -m cat1.fetch_dza_sharded rows --manifest /work/in/index_manifest.json "
                f"--plan-bucket {shlex.quote(s1_ckpt)} --shard-index \"$SHARD_INDEX\" --checkpoint-bucket {shlex.quote(s2_ckpt)} "
                f"--max-bytes-per-shard {est['recommended_max_bytes_per_shard']} --max-cost-eur-per-shard {rows_cost_cap:.2f} "
                f"--eur-per-hour {eur_per_hour:.2f} --eur-per-gb {INBOUND_EUR_PER_GB:.1f}")

    return dict(
        **est, run_id=run_id, scope=scope, machine=machine, zone=zone, disk_gb=disk_gb,
        pilot_summary_uri=PILOT_SUMMARY_URI, stage1_checkpoint_bucket=s1_ckpt, stage2_checkpoint_bucket=s2_ckpt,
        pricing=dict(record="research/pricing_gcp_spot_20261208.md",
                     eur_per_hour_spot_record=SPOT_N2_8_EUR_PER_HOUR_RECORD,
                     eur_per_hour_ceiling=eur_per_hour, eur_per_gb_inbound=INBOUND_EUR_PER_GB,
                     disk_eur_per_gb_month=float(launch.DISK_EUR_PER_GB_MONTH)),
        launcher_ceilings=dict(
            stage1_max_run=f"{idx_m}m", stage1_eur_per_vm=round(s1_vm, 2), stage1_eur_total=round(s1_vm * workers, 2),
            merge_max_run="150m", merge_eur=round(m_vm, 2),
            stage2_max_run=f"{rows_m}m", stage2_max_cost_eur_per_shard=rows_cost_cap,
            stage2_eur_per_vm=round(s2_vm, 2), stage2_eur_total=round(s2_vm * workers, 2),
            all_stages_eur_ceiling=round(s1_vm * workers + m_vm + s2_vm * workers, 2),
        ),
        commands=dict(stage1_index_cmd=idx_base + ' --tile-worker "$SHARD_INDEX" --tile-workers "$SHARD_COUNT"',
                      stage1_merge_cmd=idx_base, stage2_rows_cmd=rows_cmd),
    )


def _read_regular_file(path, label):
    if path is None or not str(path):
        raise ValueError(f"Missing {label} path")
    resolved = Path(path).absolute()
    if any(part.is_symlink() for part in (resolved, *resolved.parents)):
        raise egress.Denied(f"Refusing symlink in {label} path: {path}")
    with open_regular(Path(resolved.anchor), resolved.relative_to(resolved.anchor).as_posix()) as stream:
        return resolved, stream.read()


def _require_sha256(value, label):
    if not isinstance(value, str) or not egress.HEX_SHA256.fullmatch(value):
        raise ValueError(f"Invalid or missing 64-hex SHA-256 for {label}")
    return value


def _require_private_uri(uri, label):
    prefix = f"gs://{egress.PRIVATE_BUCKET}/"
    if not isinstance(uri, str) or not uri.startswith(prefix) or len(uri) == len(prefix):
        raise ValueError(f"{label} must be a private-bucket gs:// URI under {prefix}: {uri!r}")
    return uri


def read_ctldza_go_record(go_record_path, go_record_sha256):
    """Read, hash-verify, and parse the EUR cost ceiling from a pinned CTLDZA go record (r551 L-5)."""
    expected_sha = _require_sha256(go_record_sha256, "CTLDZA go record")
    resolved, raw = _read_regular_file(go_record_path, "CTLDZA go record")
    actual_sha = hashlib.sha256(raw).hexdigest()
    if actual_sha != expected_sha:
        raise ValueError(f"CTLDZA go record SHA-256 mismatch: expected {expected_sha}, got {actual_sha}")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("CTLDZA go record must be valid UTF-8") from exc
    if text.lstrip().startswith("{"):
        doc = json.loads(raw, object_pairs_hook=egress.unique_fields)
        if not isinstance(doc, dict) or doc.get("purpose") != "ctldza_early" or doc.get("decision") not in ("OWNER_GO", "DELEGATED_GO"):
            raise ValueError("Invalid or unapproved CTLDZA go record JSON")
        cap = doc.get("ctldza_max_cost_eur")
    else:
        matches = GO_COST_CAP_LINE_RE.findall(text)
        if len(matches) != 1:
            raise ValueError("CTLDZA go record must contain exactly one ctldza_max_cost_eur line")
        cap = float(matches[0])
    if isinstance(cap, bool) or not isinstance(cap, (int, float)) or not math.isfinite(cap) or cap <= 0:
        raise ValueError("CTLDZA go record ctldza_max_cost_eur must be finite and positive")
    return dict(path=str(resolved), sha256=actual_sha, ctldza_max_cost_eur=float(cap))


def _resolve_staging_pins(
    *, superset_roster_sha256=None, pool_manifest_sha256=None, pool_sha256=None,
    roster_summary_path=None, pool_manifest_path=None, pool_receipt_path=None, allow_bootstrap=False,
):
    if roster_summary_path is not None:
        doc = json.loads(_read_regular_file(roster_summary_path, "superset roster summary")[1], object_pairs_hook=egress.unique_fields)
        derived = _require_sha256(doc.get("sha256") if isinstance(doc, dict) else None, "roster summary sha256")
        if superset_roster_sha256 not in (None, derived):
            raise ValueError("superset_roster_sha256 does not match roster_summary_path")
        superset_roster_sha256 = derived
    if pool_manifest_path is not None:
        derived = hashlib.sha256(_read_regular_file(pool_manifest_path, "pool manifest")[1]).hexdigest()
        if pool_manifest_sha256 not in (None, derived):
            raise ValueError("pool_manifest_sha256 does not match pool_manifest_path")
        pool_manifest_sha256 = derived
    if pool_receipt_path is not None:
        rec = json.loads(_read_regular_file(pool_receipt_path, "post-POOLRUN pool receipt")[1], object_pairs_hook=egress.unique_fields)
        d_pool = _require_sha256(rec.get("pool_sha256") if isinstance(rec, dict) else None, "pool receipt pool_sha256")
        build._verify_pool_receipt_for_staging(rec, d_pool, allow_bootstrap=allow_bootstrap)
        d_pm = _require_sha256(rec.get("manifest_sha256"), "pool receipt manifest_sha256")
        if pool_manifest_sha256 not in (None, d_pm) or pool_sha256 not in (None, d_pool):
            raise ValueError("pool_receipt_path does not match pinned pool_sha256 or pool_manifest_sha256")
        pool_sha256, pool_manifest_sha256 = d_pool, d_pm
    return (
        _require_sha256(superset_roster_sha256, "superset_roster_sha256"),
        _require_sha256(pool_manifest_sha256, "pool_manifest_sha256"),
        _require_sha256(pool_sha256, "pool_sha256"),
    )


def check_roster_coverage(roster_path, roster_sha256, stage1_manifest_paths):
    """ctlcov1: stop offline, before any VM, unless every roster source has af and ast tiles in the stage-1 manifest(s)."""
    from tools import dza_replan

    if isinstance(stage1_manifest_paths, (str, Path)) or not stage1_manifest_paths:
        raise ValueError("stage1_manifest_paths must be a non-empty list of local index_manifest.json copies")
    _, roster_raw = _read_regular_file(roster_path, "target roster")
    if hashlib.sha256(roster_raw).hexdigest() != roster_sha256:
        raise ValueError("Target roster SHA-256 differs from the pinned superset_roster_sha256")
    target_ids = dza_replan._load_target_roster(roster_path)["target_ids"]
    manifests, shas = [], []
    for path in stage1_manifest_paths:
        raw = _read_regular_file(path, "stage-1 index_manifest.json")[1]
        manifest = json.loads(raw, object_pairs_hook=egress.unique_fields)
        dza_replan.validate_stage1_manifest(manifest)
        manifests.append(manifest)
        shas.append(hashlib.sha256(raw).hexdigest())
    cov = dza_replan.roster_coverage(target_ids, manifests)
    if cov["uncovered_regions"]:
        raise ValueError(dza_replan.uncovered_message(cov))
    return dict(stage1_manifest_sha256s=shas, target_source_count=len(target_ids),
                covered_region_count=len(cov["covered_regions"]), uncovered_source_count=0)


def build_early_sharded_plan(
    source_count, *, go_record_path, go_record_sha256, roster_path, stage1_manifest_paths,
    superset_roster_sha256=None, pool_manifest_sha256=None, pool_sha256=None,
    roster_summary_path=None, pool_manifest_path=None, pool_receipt_path=None,
    workers=EARLY_MIN_SHARDS, run_id="ctldza_early_20261210",
    scope=sharded.SCOPE_CANDIDATES_CONTROLS, g8_stage1_prefix=DEFAULT_G8_STAGE1_PREFIX,
    roster_bucket_uri=None, roster_summary_bucket_uri=None,
    pool_bucket_uri=None, pool_receipt_bucket_uri=None, pool_manifest_bucket_uri=None,
    work_dir="/work", machine=DEFAULT_MACHINE, zone=DEFAULT_ZONE, disk_gb=50,
    pilot_summary=None, projected_stage2_bytes=None, allow_bootstrap=False,
):
    """Build an offline-replan + 8-14 Spot shard CTLDZA plan with runnable af/ast staging within the pinned go-record cap."""
    go_record = read_ctldza_go_record(go_record_path, go_record_sha256)
    ctldza_max_cost_eur = go_record["ctldza_max_cost_eur"]
    roster_sha, pm_sha, pool_sha = _resolve_staging_pins(
        superset_roster_sha256=superset_roster_sha256, pool_manifest_sha256=pool_manifest_sha256,
        pool_sha256=pool_sha256, roster_summary_path=roster_summary_path,
        pool_manifest_path=pool_manifest_path, pool_receipt_path=pool_receipt_path,
        allow_bootstrap=allow_bootstrap,
    )
    g8_prefixes = (g8_stage1_prefix,) if isinstance(g8_stage1_prefix, str) else tuple(g8_stage1_prefix)
    if not g8_prefixes or len(g8_prefixes) != len(stage1_manifest_paths):
        raise ValueError("Give one local stage1_manifest_paths copy per g8_stage1_prefix, in the same order")
    coverage = check_roster_coverage(roster_path, roster_sha, stage1_manifest_paths)
    if type(workers) is not int or not EARLY_MIN_SHARDS <= workers <= sharded.MAX_SHARDS:
        raise ValueError(f"Early sharded CTLDZA requires {EARLY_MIN_SHARDS} to {sharded.MAX_SHARDS} Spot shards")
    if not isinstance(run_id, str) or not RUN_ID_RE.fullmatch(run_id):
        raise ValueError(f"Invalid DZA control-star run_id: {run_id!r}")
    if scope not in sharded.SCOPES or machine not in launch.SPOT_HOURLY_EUR:
        raise ValueError(f"Invalid scope {scope!r} or Spot machine {machine!r}")
    if not isinstance(work_dir, str) or not work_dir.startswith("/") or work_dir == "/":
        raise ValueError(f"work_dir must be a non-root absolute path: {work_dir!r}")
    if (projected_stage2_bytes is not None
            and (type(projected_stage2_bytes) is not int or projected_stage2_bytes <= 0)):
        raise ValueError("projected_stage2_bytes must be a positive integer")

    eur_per_hour = float(launch.SPOT_HOURLY_EUR[machine])
    est = estimate_read(source_count, workers=workers, eur_per_hour=eur_per_hour,
                        eur_per_gb=INBOUND_EUR_PER_GB, pilot_summary=pilot_summary)
    s1_ckpt = f"gs://{egress.PRIVATE_BUCKET}/v1_release/dza/{run_id}_replan"
    s2_ckpt = f"gs://{egress.PRIVATE_BUCKET}/v1_release/dza/{run_id}_stage2"
    sharded._dza_checkpoint_prefix(s1_ckpt)
    sharded._dza_checkpoint_prefix(s2_ckpt)
    bkt = f"gs://{egress.PRIVATE_BUCKET}/v1_release"
    roster_uri = _require_private_uri(roster_bucket_uri or f"{bkt}/dza/rosters/{run_id}.json", "roster_bucket_uri")
    summary_uri = _require_private_uri(roster_summary_bucket_uri or f"{bkt}/dza/rosters/{run_id}_summary.json", "roster_summary_bucket_uri")
    pool_uri = _require_private_uri(pool_bucket_uri or f"{bkt}/inputs/{run_id}_pool.parquet", "pool_bucket_uri")
    if pool_receipt_bucket_uri is None and "#" in pool_uri:
        raise ValueError("Pass pool_receipt_bucket_uri explicitly when pool_bucket_uri includes a generation pin")
    pool_receipt_uri = _require_private_uri(pool_receipt_bucket_uri or f"{pool_uri}.receipt.json", "pool_receipt_bucket_uri")
    pm_uri = _require_private_uri(pool_manifest_bucket_uri or f"{bkt}/inputs/{run_id}_pool_manifest.json", "pool_manifest_bucket_uri")
    af_obj, ast_obj = f"v1_release/inputs/{run_id}_af.parquet", f"v1_release/inputs/{run_id}_ast.parquet"

    s2_bytes = est["stage2_rows_bytes"] if projected_stage2_bytes is None else projected_stage2_bytes
    bytes_per_shard = math.ceil(s2_bytes / workers)
    max_bytes_per_shard = math.ceil(bytes_per_shard * SHARD_RETRY_MARGIN)
    rows_m = max(150, math.ceil(est["stage2_with_log_wall_minutes"] + VM_STARTUP_MINUTES + VM_DEADLINE_BUFFER_MINUTES))
    rows_cost_cap = round((rows_m / 60.0) * eur_per_hour, 2)
    replan_vm = float(launch.estimate_cost(launch.Job("ctldza-replan", "true", machine, zone, REPLAN_VM_MAX_RUN, disk_gb,
                                                      f"gs://{egress.PRIVATE_BUCKET}/v1_release/probe_runs/{run_id}_replan", spot=True)))
    s2_vm = float(launch.estimate_cost(launch.Job("ctldza-s2", "true", machine, zone, f"{rows_m}m", disk_gb,
                                                  f"gs://{egress.PRIVATE_BUCKET}/v1_release/probe_runs/{run_id}_s2", spot=True)))
    stage_vm = float(launch.estimate_cost(launch.Job("ctldza-stage", "true", machine, zone, "60m", disk_gb,
                                                     f"gs://{egress.PRIVATE_BUCKET}/v1_release/probe_runs/{run_id}_stage", spot=True)))
    total_ceiling = round(replan_vm + s2_vm * workers + stage_vm, 2)
    if total_ceiling > ctldza_max_cost_eur:
        raise ValueError(
            f"Projected CTLDZA ceiling EUR {total_ceiling:.2f} exceeds "
            f"CTLDZA go-record cost cap EUR {ctldza_max_cost_eur:.2f}"
        )

    in_dir, out_dir = f"{work_dir.rstrip('/')}/in", f"{work_dir.rstrip('/')}/out/{run_id}"
    replan_cmd = (
        f"set -euo pipefail; mkdir -p {shlex.quote(in_dir)}; gcloud storage cp --do-not-decompress "
        f"{shlex.quote(roster_uri)} {shlex.quote(f'{in_dir}/{run_id}_roster.json')} --project={launch.PROJECT}; "
        f"python -B -m tools.dza_replan {' '.join(f'--src {shlex.quote(p)}' for p in g8_prefixes)} "
        f"--out {shlex.quote(s1_ckpt)} --target-roster {shlex.quote(f'{in_dir}/{run_id}_roster.json')} --shards {workers}"
    )
    rows_cmd = (
        f"set -euo pipefail; mkdir -p {shlex.quote(in_dir)}; gcloud storage cp --do-not-decompress "
        f"{shlex.quote(s1_ckpt + '/out/shards/index_manifest.json')} {shlex.quote(f'{in_dir}/index_manifest.json')} --project={launch.PROJECT}; "
        f"python -B -m cat1.fetch_dza_sharded rows --manifest {shlex.quote(f'{in_dir}/index_manifest.json')} "
        f"--plan-bucket {shlex.quote(s1_ckpt)} --shard-index \"$SHARD_INDEX\" --checkpoint-bucket {shlex.quote(s2_ckpt)} "
        f"--max-bytes-per-shard {max_bytes_per_shard} --max-cost-eur-per-shard {rows_cost_cap:.2f} "
        f"--eur-per-hour {eur_per_hour:.2f} --eur-per-gb {INBOUND_EUR_PER_GB:.1f}"
    )
    cp_pairs = (
        (f"{s1_ckpt}/out/shards/index_manifest.json", f"{in_dir}/index_manifest.json"),
        (pool_uri, f"{in_dir}/pool.parquet"), (pool_receipt_uri, f"{in_dir}/pool.parquet.receipt.json"),
        (roster_uri, f"{in_dir}/{run_id}_roster.json"), (summary_uri, f"{in_dir}/{run_id}_summary.json"),
        (pm_uri, f"{in_dir}/pool_manifest.json"),
    )
    copy_cmds = "; ".join(
        f"gcloud storage cp --do-not-decompress {shlex.quote(s)} {shlex.quote(d)} --project={launch.PROJECT}"
        for s, d in cp_pairs
    )
    stage_cmd = (
        f"set -euo pipefail; mkdir -p {shlex.quote(in_dir)} {shlex.quote(out_dir)}; {copy_cmds}; "
        f"gcloud storage cp --do-not-decompress --recursive {shlex.quote(s2_ckpt + '/out/shards')} {shlex.quote(in_dir + '/')} --project={launch.PROJECT}; "
        f"python -B -m tools.dza_controls_stage --manifest {shlex.quote(f'{in_dir}/index_manifest.json')} "
        f"--rows-store {shlex.quote(f'{in_dir}/shards')} --out-dir {shlex.quote(out_dir)} "
        f"--pool {shlex.quote(f'{in_dir}/pool.parquet')} --pool-sha256 {shlex.quote(pool_sha)} "
        f"--superset-roster {shlex.quote(f'{in_dir}/{run_id}_roster.json')} --superset-roster-sha256 {shlex.quote(roster_sha)} "
        f"--roster-summary {shlex.quote(f'{in_dir}/{run_id}_summary.json')} --pool-manifest {shlex.quote(f'{in_dir}/pool_manifest.json')} "
        f"--pool-manifest-sha256 {shlex.quote(pm_sha)} --af-object {shlex.quote(af_obj)} --ast-object {shlex.quote(ast_obj)}"
    ) + (" --bootstrap" if allow_bootstrap else "")
    return {
        **est, "run_id": run_id, "scope": scope, "machine": machine, "zone": zone, "disk_gb": disk_gb,
        "g8_stage1_prefix": g8_stage1_prefix, "roster_coverage": coverage, "stage1_http_requests": 0, "stage1_http_bytes": 0,
        "stage1_replan_bucket": s1_ckpt, "stage2_checkpoint_bucket": s2_ckpt,
        "staged_objects": dict(af=af_obj, ast=ast_obj),
        "stage2_bytes_used_for_plan": s2_bytes,
        "stage2_bytes_per_shard": bytes_per_shard,
        "recommended_max_bytes_per_shard": max_bytes_per_shard,
        "ctldza_max_cost_eur": ctldza_max_cost_eur,
        "ctldza_go_record": dict(path=go_record["path"], sha256=go_record["sha256"]),
        "staging_pins": dict(superset_roster_sha256=roster_sha, pool_manifest_sha256=pm_sha, pool_sha256=pool_sha),
        "launcher_ceilings": dict(
            stage1_http_eur=0.0,
            replan_max_run=REPLAN_VM_MAX_RUN, replan_eur=round(replan_vm, 2),
            stage2_max_run=f"{rows_m}m", stage2_max_cost_eur_per_shard=rows_cost_cap,
            stage2_eur_per_vm=round(s2_vm, 2), stage2_eur_total=round(s2_vm * workers, 2),
            stage_outputs_max_run="60m", stage_outputs_eur=round(stage_vm, 2),
            all_stages_eur_ceiling=total_ceiling,
        ),
        "commands": dict(offline_replan_cmd=replan_cmd, stage2_rows_cmd=rows_cmd, stage_outputs_cmd=stage_cmd),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sources", type=int, default=build.POOL_LIMIT)
    parser.add_argument("--workers", type=int, default=sharded.DEFAULT_SHARD_COUNT)
    parser.add_argument("--run-id", default="dza_controls_20261210")
    parser.add_argument("--scope", choices=sharded.SCOPES, default=sharded.SCOPE_CANDIDATES_CONTROLS)
    parser.add_argument("--pilot-summary", type=Path, default=None)
    args = parser.parse_args(argv)
    pilot_summary = json.loads(args.pilot_summary.read_bytes()) if args.pilot_summary is not None else None
    print(json.dumps(dict(
        size_range=control_roster_size_range(),
        plan=build_sharded_plan(args.sources, workers=args.workers, run_id=args.run_id,
                                scope=args.scope, pilot_summary=pilot_summary),
    ), indent=2, sort_keys=True))
    return 0
