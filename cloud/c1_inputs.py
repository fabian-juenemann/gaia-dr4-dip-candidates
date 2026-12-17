"""Prepare c1 inputs and bridge the single-host APIs to a full rebuild."""

if __name__ == "__main__":
    from cloud.c1_inputs import main

    raise SystemExit(main())

import argparse
from collections import Counter
from functools import partial
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory
import traceback

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from cat1.config import TIER_A_CLASSES
from cat1 import (acquisition_step, ai_items, candidates, controls, esa_gaps, events, fetch_bulk, fetch_esa as esa,
                  fetch_routed, inject, review_kit, scan_law, shortlist_scope, source_astrometry, tiers, training_set)
from cat1 import window_provenance as provenance


CAMPAIGN_ROWS = 57_264
IDS = pa.schema([("source_id", esa.I)])


def write_ids(path, ids):
    esa.write_table(path, pa.Table.from_arrays([pa.array(sorted(ids), type=esa.I)], schema=IDS))


def _exclusion_inputs(data, campaign, old_tables, *, targets_path=None):
    ids = training_set.read_exclusion_ids(campaign)
    if len(ids) != CAMPAIGN_ROWS:
        raise ValueError(f"Expected {CAMPAIGN_ROWS} campaign rows, got {len(ids)}")
    legacy = candidates.old_sources(old_tables)
    tier_c = {sid for sid, origin in legacy.items() if origin == "12C"}
    if not tier_c <= set(ids):
        raise ValueError("The campaign training exclusion does not cover every Tier C candidate")
    all_ids, fixed_ids = candidates.read_roster_sets(data / "candidates/candidates.parquet")
    if targets_path is not None:
        subset = set(candidates.read_target_subset(targets_path, all_ids | legacy.keys()))
        expected_fixed = {sid for sid in subset if sid in legacy}
        if fixed_ids != expected_fixed or all_ids != subset:
            raise ValueError("Candidate and old table membership differ")
    elif fixed_ids != legacy.keys():
        raise ValueError("Candidate and old table membership differ")
    population = all_ids
    cohorts = [set(training_set.read_exclusion_ids(data / f"controls/{kind}/sample.parquet"))
               for kind in controls.KINDS]
    # Every future blind candidate, control and injection host comes from this union.
    pool = population.union(*cohorts)
    return ids, legacy, pool, population, cohorts


def prepare(data, campaign, old_tables, *, targets_path=None):
    ids, legacy, pool, _, _ = _exclusion_inputs(data, campaign, old_tables, targets_path=targets_path)
    out = data / "training_set/exclusions"
    out.mkdir(parents=True, exist_ok=True)
    write_ids(out / "campaign.parquet", ids)
    for key in ("01", "02"):
        write_ids(out / f"table-{key}.parquet", [sid for sid, origin in legacy.items() if origin == key])
    write_ids(out / "blind-pool.parquet", pool)
    return 0


# technical: audited declarations only, release/package/numbers_map.toml of the stage 1 package.
# Inspected 2026-12-14 and again 2026-12-15 after the known-list counts of release/package/known_counts.json were added:
# no entry reads one of the deferred products below and none is pending.
# A changed dependency map needs fresh inspection.
_STAGE1_MAP = "0eb0b9852b57c63d6ffcfd1cef466b6720b3fb549fdc22375cfea7ffd5e52100"
_DEFERRED = ("training_set", "training_shards.json", "inject", "features", "classifier", "practice")


def _parquet_row_count(path):
    with pq.ParquetFile(path) as source:
        return source.metadata.num_rows


def _stage1_roster(data, inputs, verified, members):
    from tools.release_chain import _read_regular
    from tools.run_class import _loads_strict

    _, legacy, pool, population, cohorts = inputs
    rows = candidates.parquet_rows(data / "candidates/candidates.parquet", candidates.CANDIDATE_SCHEMA,
                                   columns=["source_id", *candidates.ORIGIN_FLAGS, "old_table"])
    actual, fixed = candidates.split_roster_ids(rows, require_origin_flags=True)
    if actual != population or actual != members.keys() or fixed != verified.candidates or fixed != legacy.keys():
        raise ValueError("Stage 1 requires the full frozen roster")
    for row in rows:
        sid = row["source_id"]
        origin = members[sid]
        if (row["old_table"] != legacy.get(sid) or row["old_table"] != origin["old_table"]
                or any(row[key] is not origin[key] for key in candidates.ORIGIN_FLAGS)):
            raise ValueError("Stage 1 origin mismatch")
    if len(pool) != len(population) + sum(map(len, cohorts)):
        raise ValueError("Overlapping control or candidate cohorts")
    for kind, cohort in zip(controls.KINDS, cohorts, strict=True):
        root = data / "controls" / kind
        if len(cohort) != controls.SIZE or _parquet_row_count(root / "sample.parquet") != controls.SIZE:
            raise ValueError("Incomplete stage 1 controls")
        raw, _ = _read_regular(root / "summary.json")
        summary = _loads_strict(raw)
        if not isinstance(summary, dict) or summary.get("complete") is not True:
            raise ValueError("Incomplete stage 1 controls")


def _stage1_boundary(data):
    from tools import release_chain

    if release_chain.MAP.is_symlink() or training_set.sha256(release_chain.MAP) != _STAGE1_MAP:
        raise ValueError("Stage 1 number dependencies need a new audit")
    for name in _DEFERRED:
        if (data / name).exists() or (data / name).is_symlink():
            raise ValueError(f"Unexpected deferred input: {name}")


def _stage1_finish(data, run_list, verified, campaign):
    import os
    from tools import kit_blindness, release_chain

    checked = release_chain.check_inputs(data, return_evidence=True)
    manifest = checked.manifest
    if not manifest["commit_sha"] or manifest["commit_sha"] != os.environ.get("WORK_CODE_SHA"):
        raise ValueError("Stage 1 commit mismatch")
    key = data / "kit_key/key.json"
    if (not (data / "kit").is_dir() or (data / "kit").is_symlink() or not key.is_file()
            or key.is_symlink() or key.parent.is_symlink()):
        raise ValueError("Missing stage 1 kit or key")
    kit = checked.kit
    if (kit.get("blindness_tests") != "PASSED" or kit.get("seed_recorded") is not True
            or kit.get("run_class") != manifest["run_class"] or kit.get("checks") != list(kit_blindness.CHECKS)):
        raise ValueError("Missing stage 1 kit checks")
    # C1STUFE and FC6STUFE (a), owner_answer_20261213c_stufen_nachweise.txt.
    # This sidecar describes scope only. It never replaces kit_ready or release gates.
    scope = dict(stage=1, c1="DEFERRED_STAGE_2", fc6_extended="DEFERRED_STAGE_2",
                 commit_sha=manifest["commit_sha"], numbers_map_sha256=_STAGE1_MAP,
                 runlist_sha256=verified.sha256, campaign_sha256=training_set.sha256(campaign),
                 kit_marker_sha256=checked.marker_sha256,
                 tables_sha256={rel: training_set.sha256(data / rel) for rel in release_chain.TABLES.values()})
    checked.require_current(data)
    with run_list.with_name("stage1_scope.json").open("x", encoding="utf-8") as stream:
        json.dump(scope, stream, sort_keys=True)
        stream.write("\n")


def check_stage1(data, campaign, old_tables, run_list, *, finish):
    from cat1 import recover_windows

    _stage1_boundary(data)
    if (campaign.is_symlink() or not campaign.is_file()
            or training_set.sha256(campaign) != recover_windows.ROSTER_SHA256):
        raise ValueError("Stage 1 campaign mismatch")
    verified, members = candidates.load_verified_runlist(run_list)
    _stage1_roster(data, _exclusion_inputs(data, campaign, old_tables), verified, members)
    if finish:
        _stage1_finish(data, run_list, verified, campaign)
    return 0


@acquisition_step("training/fetch-pools")
def fetch_pools(data, client):
    out = data / "training_set/esa"
    rows = training_set.read_candidates(data / "esa/source.parquet")
    jobs = training_set.pool_jobs(rows)
    route = fetch_routed.configured()
    declared = esa_gaps.declare("training_set/pools", routed=route is not None)
    esa_gaps.announce("training_set/pools", declared)
    with (esa_gaps.active_declaration("training_set/pools", declared),
          fetch_routed.request_workspace(out, client, data) as shards):
        if route is not None:
            paths = [path for product in esa.CONTROL_POOLS for path in
                     route.run(shards, [job for job in jobs if job.product == product], bucket_only=True)]
        else:
            paths = shards.retry(jobs, shards.run_jobs(jobs))
        shards.commit_requests(paths)
    if client.budget.stopped:
        raise esa.VolumeStop("Training pool download exceeded the response byte budget")
    # training_set draw verifies the receipts and records failed or empty pools as shortfalls.
    return 0


def training_rng(stream):
    return np.random.default_rng(np.random.SeedSequence(training_set.DRAW_SEED, spawn_key=(stream,)))


@acquisition_step("training/fetch-events")
def fetch_events(data, client, prefix, bulk_bytes, *, acquire=None):
    roster = candidates.parquet_rows(data / "candidates/candidates.parquet", candidates.CANDIDATE_SCHEMA)
    provenance.require_candidates(data, roster)
    templates = controls.window_templates(roster)
    out = data / "training_set"
    draw = pq.read_table(out / "private/draw.parquet").to_pylist()
    controls.write_candidates(out, [dict(source_id=row["source_id"]) for row in draw])
    route = fetch_routed.configured()
    step_name = "merge_training_set" if acquire is not None else "training_set"
    declared = esa_gaps.declare(step_name, routed=route is not None)
    if not esa_gaps.is_active():
        esa_gaps.announce(step_name, declared)
    with esa_gaps.active_declaration(step_name, declared):
        if route and acquire is None:
            result = fetch_routed.candidate_sources(out, client, route.archive, products=("source", "phot", "ast", "af"))
        else:
            result = (acquire or esa.sources)(out, client, only=("source", "phot", "ast"))
            if route:
                af = fetch_routed.candidate_sources(out, client, route.archive, products=("af",))
                result = esa_gaps.combine_plans(result, af)
            else:
                # Events requires the AF schema even though classifier features use no AF flux samples.
                esa.write_table(out / "esa/af.parquet", pa.Table.from_pylist([], schema=esa.SCHEMAS["af"]))
    fetch_rc, _ = esa_gaps.evaluate_plan(step_name, declared, result, source="training_set/esa/log.parquet")
    by_label = {label: [row for row in draw if row["planned_label"] == label] for label in training_set.LABELS}
    negatives = controls.candidate_rows(by_label["NO_DIP"], "negative", out, rng=training_rng(0),
                                       templates=templates)
    positives = controls.candidate_rows(by_label["REAL"], "positive", out)
    hosts = [dict(source_id=row["source_id"]) for row in by_label["ARTEFACT"]]
    controls.write_candidates(out, positives + negatives + hosts)
    windows = {row["source_id"]: partial(controls.primary_window, ephemeris=row) for row in by_label["REAL"]}
    if route:
        source_astrometry.stage_route(out, route.archive)
    events.build(out, predicted_windows=windows, candidate=False)
    scan_rc = scan_law.build_uniform(out, reference=data)
    return int(bool(fetch_rc or scan_rc))


def inject_training(data):
    out = data / "inject"
    if out.exists() or out.is_symlink():
        raise FileExistsError(f"Injection output already exists: {out}")
    training = data / "training_set"
    items = pq.read_table(training / "private/items.parquet").to_pylist()
    curves = ai_items.curve_data(training)
    depths = {row["source_id"]: row["g_event_depth"] for row in pq.read_table(
        training / "events/sources.parquet", columns=["source_id", "g_event_depth"]).to_pylist()}
    # Do not let held-out measurements influence the simulated training examples.
    pool = [depth for row in items if row["label"] == "REAL" and row["split"] == "train"
            if (depth := depths.get(row["source_id"])) is not None and 0 < depth < 1]
    rng = training_rng(1)
    transits, eligible, records = [], [], []
    failures = Counter()
    for row in items:
        sid, item, kind = (row[key] for key in ("source_id", "item_id", "artefact_type"))
        rows, _ = curves.get(sid, ([], []))
        host = [dict(transit, item_id=item) for transit in rows]
        if row["label"] == "ARTEFACT":
            if host and pool:
                edited, record = inject.inject(pa.Table.from_pylist(host, schema=inject.TRANSIT_SCHEMA), kind,
                                               inject.sample_depth(pool, rng), rng)
                host = edited.to_pylist()
            else:
                record = dict(item_id=item, requested_type=kind, artefact_type=None, transit_indices=[],
                              d=None, reason="No host transits." if not host else "No usable training eclipse depths.")
            records.append(record)
            if record["artefact_type"] is None:
                failures[kind] += 1
                continue
        elif not host:
            raise ValueError("A training item passed event eligibility but has no transits")
        eligible.append(row)
        transits.extend(host)
    # atomic-publication: out
    with TemporaryDirectory(prefix=".inject-", dir=out.parent) as tmp:
        stage = Path(tmp) / "products"
        stage.mkdir(mode=0o700)
        esa.write_table(stage / "items.parquet", pa.Table.from_pylist(eligible, schema=training_set.ITEM_SCHEMA))
        esa.write_table(stage / "transits.parquet", pa.Table.from_pylist(transits, schema=inject.TRANSIT_SCHEMA))
        training_set.write_json(stage / "private_key.json", records)
        training_set.write_json(stage / "summary.json", dict(seed=training_set.DRAW_SEED, spawn_key=[1],
                                depth_pool_size=len(pool), retained=len(eligible), failures=dict(failures)))
        stage.rename(out)
    return int(bool(failures))


def fetch_blind_fields(data, client):
    """Verify already acquired fields for the shortlist scope. Do not retry candidates through live endpoints."""
    fields = esa.read_input(data / "esa/field.parquet", [("target_source_id", esa.I)])
    all_ids, fixed_ids = candidates.read_roster_sets(data / "candidates/candidates.parquet")
    # Cost-bearing blind AI pre-check: follow the owner-decided FC4(a) shortlist scope
    # via cat1.shortlist_scope without widening to 46,337 or opening any external fetch.
    admitted, all_verified_ids = shortlist_scope.read_shortlist_selection(
        data / "tiers/tiers.parquet",
        data_root=data,
        require_sign_columns=True,
        require_origin_flags=True,
    )
    fixed_rows, _ = shortlist_scope.partition_by_origin(admitted)
    candidates.verify_tiers_roster_match(all_ids, fixed_ids, fixed_rows, all_verified_ids)
    admitted_ids = {row["source_id"] for row in admitted}
    receipt_roster = all_ids | admitted_ids
    receipts = fetch_routed.candidate_receipts(data, "field", fields, receipt_roster, id_key="target_source_id")
    tier_a = [row["source_id"] for row in admitted if row["candidate_class"] in TIER_A_CLASSES]
    return int(any(receipts[sid] == esa.FAILED for sid in tier_a))


def check_blind(data):
    out = data / "ai_items_packets"
    key = data / "ai_items_key"
    # Refuse the pre-amendment packet format if the facts branch is not integrated.
    plan = json.loads((key / "run_plan.json").read_text(encoding="utf-8"))
    codes = {folder.name for folder in out.iterdir()}
    if not codes or any(not (out / code / "facts.json").is_file() for code in codes):
        raise ValueError("The facts-enabled AI packet builder must be integrated before rebuilding")
    order = dict(seed=20261207, codes=np.random.default_rng(20261207).permutation(sorted(codes)).tolist())
    if not isinstance(plan, dict) or set(plan) != set(ai_items.MODELS):
        raise ValueError("AI packet plan does not name the expected models")
    # The same base order is restricted to the eligible stage and cascade items by the review runner.
    training_set.write_json(key / "run_plan.json", dict.fromkeys(plan, order))
    return 0


def check_kit(data, dr4_dir=None):
    review_kit.check_self_review(data, dr4_dir)
    return 0


def budget(value):
    if not math.isfinite(value) or value < 0:
        raise ValueError("Download budgets must be finite and nonnegative")
    return int(value * esa.GB)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for name in ("prepare", "fetch-pools", "fetch-events", "inject", "blind-inputs", "check-blind",
                 "check-kit", "check-training", "check-draw", "check-stage1"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--data", type=Path, required=True)
        if name in ("blind-inputs", "check-blind"):
            cmd.add_argument("--legacy", action="store_true", required=True, help="Use the historical AI item design")
        if name == "check-stage1":
            cmd.add_argument("--run-list", type=Path, required=True)
            cmd.add_argument("--finish", action="store_true")
        if name in ("prepare", "check-stage1"):
            cmd.add_argument("--campaign", type=Path, required=True)
            cmd.add_argument("--old-tables", type=Path, required=True)
        if name in ("fetch-pools", "fetch-events", "blind-inputs"):
            cmd.add_argument("--max-gb", type=float, required=True)
        if name == "fetch-events":
            cmd.add_argument("--bucket-prefix", required=True)
            cmd.add_argument("--bulk-max-gb", type=float, required=True)
        if name == "check-kit":
            cmd.add_argument("--dr4-dir", type=Path)
    sub.choices["prepare"].add_argument("--targets")
    args = parser.parse_args(argv)
    data = args.data
    try:
        if args.action == "check-stage1":
            return check_stage1(data, args.campaign, args.old_tables, args.run_list, finish=args.finish)
        if args.action == "prepare":
            return prepare(data, args.campaign, args.old_tables,
                           targets_path=candidates.resolve_targets(args.targets))
        if args.action == "inject":
            return inject_training(data)
        if args.action == "check-blind":
            return check_blind(data)
        if args.action == "check-kit":
            return check_kit(data, args.dr4_dir)
        if args.action == "check-training":
            training_set.check_build(data)
            return 0
        if args.action == "check-draw":
            training_set.frozen_draw(data)
            return 0
        client = esa.Client(budget(args.max_gb))
        if args.action == "fetch-pools":
            return fetch_pools(data, client)
        if args.action == "fetch-events":
            return fetch_events(data, client, fetch_bulk.release_prefix(args.bucket_prefix), budget(args.bulk_max_gb))
        return fetch_blind_fields(data, client)
    except (OSError, ValueError, pa.ArrowException) as exc:
        parser.exit(2, f"c1 inputs: {exc}\n")
    except Exception:
        # Exit 1 is reserved for explicit, recorded acquisition or injection shortfalls.
        traceback.print_exc()
        return 3
