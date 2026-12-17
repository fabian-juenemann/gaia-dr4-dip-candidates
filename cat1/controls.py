"""Measure the fixed Gaia dip vetting rules on separate positive and negative controls."""

if __name__ == "__main__":
    from cat1.controls import main

    raise SystemExit(main())

import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
import csv
from functools import partial
import hashlib
import json
import math
import os
from pathlib import Path
import sys
import traceback

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from tools.run_class import RUN_CLASS_RELEASE
from . import (acquisition_step, artefact_tests, config, esa_gaps, event_log, events, fetch_bucket, fetch_bulk, fetch_esa as esa,
               fetch_routed, moving_objects, scan_law, source_astrometry, tables)
from . import window_provenance as provenance
from .calibration.scope import TEST_RESULT_STATUSES, valid_test_result
from .candidates import CANDIDATE_SCHEMA, parquet_rows, read_roster_sets, split_roster_ids
from .stats import wilson


SEED = 20261205
SIZE = 200
MAG_EDGES = (13, 15, 17, 19)
CELL_IDS = 2**47  # Gaia source IDs encode level-12 nested HEALPix above bit 34.
POOL_LIMIT = 2000
SCAN_LAW_MAX_GB = 2
KINDS = ("positive", "negative")
RECURRENCES = ("ONE_EPISODE", "REPEATED")
UNAVAILABLE_RECURRENCE = "unavailable"
EPHEMERIS = esa.CONTROL_EPHEMERIS
# technical: environment variable names; they select which verified bucket prefix serves af/ast, never a row value.
STAGE2_ENV = "REBUILD_DZA_STAGE2_SOURCE"
CONTROLS_STAGE2_ENV = "REBUILD_DZA_STAGE2_CONTROLS_SOURCE"
CONTROLS_STAGE2_PLAN_ENV = "REBUILD_DZA_STAGE2_CONTROLS_PLAN_SOURCE"
# technical: output file names of --draw-only; they name files and cannot change a drawn ID.
DRAWN_NAME, DRAWN_MANIFEST_NAME = "controls_drawn.parquet", "controls_drawn.json"
DRAWN_SCHEMA = pa.schema([("kind", esa.S), ("source_id", esa.I), ("draw_index", esa.I),
                          ("magnitude_bin", esa.I), ("healpix6", esa.I)])
SAMPLE_SCHEMA = pa.schema([
    ("source_id", esa.I), ("draw_index", esa.I), ("magnitude_bin", esa.I), ("healpix6", esa.I),
    pa.field("phot_g_mean_mag", esa.F, metadata={"unit": "mag"}),
    *(pa.field(name, esa.F, metadata={"unit": unit}) for name, unit in zip(
        EPHEMERIS, (f"days, {config.TIME_SCALE}", "1/day", "phase", "phase fraction"), strict=True)),
    pa.field("drawn_window_days", esa.F, metadata={"unit": "days"}),
    ("original_marked", esa.I), ("target_distinct_scans", esa.I), ("target_recurrence", esa.S),
])


def stratum(row, kind):
    mag = events.finite_value(row.get("phot_g_mean_mag"))
    if mag is None:
        return None
    mag_bin = bisect_right(MAG_EDGES, mag)
    return (mag_bin,) if kind == "positive" else (mag_bin, row["source_id"] // CELL_IDS)


def quotas(counts, size):
    """Largest remainders with exact integer arithmetic and fixed tie order."""
    total = sum(counts.values())
    slots, spare = {}, {}
    for key, count in counts.items():
        slots[key], spare[key] = divmod(size * count, total)
    for key in sorted(spare, key=lambda key: (-spare[key], key))[:size - sum(slots.values())]:
        slots[key] += 1
    return {key: slots[key] for key in sorted(slots) if slots[key]}


def per_bin_quotas(bins, size):
    """Assign the exact frozen cohort size to each calibrated G bin without splitting a total.

    Owner decision D11-A = (a) (2026-12-08, research/owner_answer_20261208_a8_d11_ka3.txt,
    chosen after seeing DR4 data, before any calibration result; D11-W = (b) immediate).
    """
    if type(size) is not int or size < 0:
        raise ValueError(f"Invalid per-bin cohort size: {size!r}")
    if not size:
        return {}
    return dict.fromkeys(sorted(bins), size)


def negative_pool_quotas(distribution, size):
    # Round the negative sample and injection-host sample separately so rounding
    # the pool cannot remove a joint quota slot one of the two draws requires.
    return dict(Counter(quotas(distribution, size // 2)) + Counter(quotas(distribution, size - size // 2)))


def valid_ephemeris(row):
    ref, frequency, phase, width = (events.finite_value(row[name]) for name in EPHEMERIS)
    return (ref is not None and events.positive(frequency) and math.isfinite(1 / frequency)
            and phase is not None and width is not None and 0 < width < 1)


def primary_window(time, ephemeris):
    """Bounds of the nearest predicted primary, including across phase zero."""
    reference, frequency, phase, width = (ephemeris[name] for name in EPHEMERIS)
    phase %= 1
    cycle = math.floor((time - reference) * frequency - phase + 0.5)
    center = reference + (cycle + phase) / frequency
    half_width = width / (2 * frequency)
    return center - half_width, center + half_width


def pool_job(kind, key):
    mag_bin = key[0]
    where = []
    low, high = None, None
    if mag_bin > 0:
        where.append(f"g.phot_g_mean_mag >= {MAG_EDGES[mag_bin - 1]}")
    if mag_bin < len(MAG_EDGES):
        where.append(f"g.phot_g_mean_mag < {MAG_EDGES[mag_bin]}")
    columns = ["g.source_id AS source_id", "g.phot_g_mean_mag AS phot_g_mean_mag"]
    if kind == "positive":
        columns.extend(f"v.{name} AS {name}" for name in EPHEMERIS)
        join = "JOIN gaiadr4.vari_eclipsing_binary AS v ON v.source_id = g.source_id"
        where.extend(f"v.{name} IS NOT NULL" for name in EPHEMERIS)
        where.extend(("v.frequency > 0", "v.derived_primary_ecl_duration > 0",
                      "v.derived_primary_ecl_duration < 1"))
    else:
        low = key[1] * CELL_IDS
        high = low + CELL_IDS
        join = "JOIN gaiadr4.all_source_flags AS f ON f.source_id = g.source_id"
        where.extend((f"g.source_id >= {low}", f"g.source_id < {low + CELL_IDS}",
                      "g.phot_variable_flag = 'NON_VARIABLE'", "g.phot_variable_best_class IS NULL",
                      "f.phot_variable_flag = 'NON_VARIABLE'", "f.phot_variable_best_class IS NULL",
                      "f.has_epoch_photometry = 'true'"))
    query = (f"SELECT TOP {POOL_LIMIT} {', '.join(columns)} FROM gaiadr4.gaia_source AS g "
             f"{join} WHERE {' AND '.join(where)} ORDER BY g.random_index")
    lower = MAG_EDGES[mag_bin - 1] if mag_bin > 0 else None
    upper = MAG_EDGES[mag_bin] if mag_bin < len(MAG_EDGES) else None
    return esa.Job(f"control_{kind}_pool", sql=query, pool=(lower, upper, low, high, POOL_LIMIT))


def fetch_pools(data, client, kind, requested, report_out=None):
    route = fetch_routed.configured()
    declared = esa_gaps.declare("controls/pools", routed=route is not None)
    with (esa_gaps.active_declaration("controls/pools", declared),
          fetch_routed.request_workspace(data / "esa", client, data) as shards):
        jobs = [pool_job(kind, key) for key in requested]
        # Without a bucket route the default client records blocked requests and sends nothing.
        paths = route.run(shards, jobs, bucket_only=True) if route else fetch_routed.run(shards, jobs)
        shards.merge(f"control_{kind}_pool", paths)
        status = shards.finish(declared=declared)
        pools = {}
        for key, path in zip(requested, paths, strict=True):
            if path is None or shards.receipt(path)["status"] != "RETURNED":
                pools[key] = []
            else:
                pools[key] = pq.read_table(path).to_pylist()
                if any(row["source_id"] <= 0 or stratum(row, kind) != key for row in pools[key]):
                    raise ValueError(f"TAP returned a {kind} source outside requested stratum {key}")
        _, report = esa_gaps.evaluate_plan(
            f"controls/{kind}/pools", declared, status,
            source=f"controls/{kind}/esa/log.parquet", allow_empty=not requested)
        if report_out is not None:
            report_out.update(report)
        return pools, report["failure_count"]


def draw(kind, pools, requested, excluded, rng):
    selected, strata = [], []
    for key, count in sorted(requested.items()):
        pool = sorted((row for row in pools.get(key, ()) if row["source_id"] not in excluded
                       and (kind == "negative" or valid_ephemeris(row))), key=lambda row: row["source_id"])
        indices = rng.choice(len(pool), size=min(count, len(pool)), replace=False)
        for index in indices:
            selected.append(dict(pool[index], draw_index=len(selected) + 1,
                                 magnitude_bin=key[0], healpix6=key[1] if len(key) == 2 else None))
        strata.append(dict(magnitude_bin=key[0], healpix6=key[1] if len(key) == 2 else None,
                           requested=count, eligible_pool=len(pool), drawn=len(indices)))
    return selected, strata


def draw_controls(out, kind, candidate_ids, matching, client, pool_report=None):
    """Fetch the bucket pools and draw one control kind exactly as preregistered (fresh generator per kind)."""
    requested = quotas(Counter(key for row in matching if (key := stratum(row, kind)) is not None), SIZE)
    pools, pool_failures = fetch_pools(out, client, kind, requested, pool_report)
    rng = np.random.default_rng(SEED)
    selected, strata = draw(kind, pools, requested, candidate_ids, rng)
    return selected, strata, pool_failures, rng


def stage2_gap(environ=None):
    """Names of the stage-2 sources the controls step lacks for af/ast."""
    environ = os.environ if environ is None else environ
    return [name for name in (STAGE2_ENV, CONTROLS_STAGE2_ENV) if not environ.get(name, "").strip()]


def check_stage2_sources(environ=None):
    """Return 2 when a RELEASE controls step lacks a stage-2 source; other run classes print the gap."""
    environ = os.environ if environ is None else environ
    missing = stage2_gap(environ)
    if not missing:
        return 0
    gap = (f"controls step without {' and '.join(missing)}: af/ast of the drawn control stars stay unread, "
           "so Test 5 and the astrometry part of Test 4 are NOT_TESTABLE on every control")
    if environ.get("RUN_CLASS", "").strip() == RUN_CLASS_RELEASE:
        print(f"RELEASE refuses the {gap}", file=sys.stderr)
        return 2
    print(f"WARNING: {gap}", file=sys.stderr)
    return 0


def controls_archive(route):
    """Return the archive for per-source control products and its stage-2 flag for the declaration.

    Only af/ast depend on dza_prefix, so a set controls source changes only where those two products are read.
    The G8 layout keeps index_manifest.json and the shard plans under a plan prefix apart from the rows prefix;
    the controls plan source names that prefix, and a missing manifest there fails every af/ast read closed.
    """
    source = os.environ.get(CONTROLS_STAGE2_ENV, "").strip()
    plan = os.environ.get(CONTROLS_STAGE2_PLAN_ENV, "").strip() or None
    if plan and not source:
        raise ValueError(f"{CONTROLS_STAGE2_PLAN_ENV} requires {CONTROLS_STAGE2_ENV}")
    if route is None or not source:
        return (None if route is None else route.archive), None
    base = route.archive
    return fetch_bucket.Archive(base.store, base.prefix, base.workers, dza_prefix=source,
                                dza_plan_prefix=plan), True


def fetch_sources(out, kind, client, route, archive, declared, stage2, *, allow_empty, products=None):
    """Acquire the per-source products of the drawn controls and return (rc, report) of the declared plan."""
    if products is None:
        products = (*fetch_routed.EVENT_PRODUCTS, *fetch_routed.ARTEFACT_PRODUCTS)
    with esa_gaps.active_declaration("controls/sources", declared, dza_stage2=stage2):
        if route is not None:
            sources = fetch_routed.candidate_sources(out, client, archive, products=products)
        else:
            sources = esa.sources(out, client, only=products)
    return esa_gaps.evaluate_plan(f"controls/{kind}/sources", declared, sources,
                                  source=f"controls/{kind}/esa/log.parquet", allow_empty=allow_empty)


def window_templates(candidates):
    templates = []
    for row in sorted(candidates, key=lambda row: row["source_id"]):
        if row.get("event_window_source") == "pool_h_transit_id":
            tid = row.get("transit_id")
            if type(tid) is not int or not 0 < tid < 2**63 or row["original_marked"] != 1:
                raise ValueError(f"Invalid Pool H template for source {row['source_id']}")
            templates.append((0.0, 1))
            continue
        start, end = (events.finite_value(row[name]) for name in ("t_start", "t_end"))
        count = row["original_marked"]
        if start is not None and end is not None and start <= end and count is not None and count > 0:
            length = end - start
            if math.isfinite(length):
                templates.append((length, count))
    return templates


def random_window(valid_times, length, rng):
    """Draw uniformly from feasible starts, not from gaps without observations."""
    if not math.isfinite(length) or length < 0:
        raise ValueError(f"Invalid control window length: {length!r}")
    times = sorted(set(valid_times))
    if not times or length > times[-1] - times[0]:
        return None
    first, last = times[0], times[-1]
    starts = []
    for time in times:
        lo, hi = max(first, time - length), min(time, last - length)
        if lo > hi:
            continue
        if not starts or lo > starts[-1][1]:
            starts.append((lo, hi))
        else:
            starts[-1] = (starts[-1][0], hi)
    if not starts:
        return None
    total = math.fsum(hi - lo for lo, hi in starts)
    if total == 0:
        start = starts[rng.integers(len(starts))][0]
    else:
        offset = rng.random() * total
        for lo, hi in starts:
            if offset < hi - lo:
                break
            offset -= hi - lo
        start = min(hi, max(lo, lo + offset))
    return start, min(last, start + length)


def candidate_rows(selected, kind, out, *, templates=(), rng=None):
    times = defaultdict(list)
    if kind == "negative" and templates:
        for row in esa.read_input(out / "esa" / "phot.parquet",
                                  [("source_id", esa.I), ("g_obs_time", esa.F),
                                   ("g_flux", esa.F), ("g_flux_error", esa.F)]):
            if events.valid_g(row["g_obs_time"], row["g_flux"], row["g_flux_error"]):
                times[row["source_id"]].append(row["g_obs_time"])
    rows = []
    for source in selected:
        sid = source["source_id"]
        row = dict(source_id=sid, event_sign="dip", sign_source="control_assumption",
                   event_window_source=f"control_{kind}")
        if kind == "negative":
            if templates:
                length, count = templates[rng.integers(len(templates))]
                source.update(drawn_window_days=length, original_marked=count)
                row["original_marked"] = count
                window = random_window(times[sid], length, rng)
                if window is None:
                    row["window_reason"] = "No feasible window of the drawn duration with valid G photometry."
                else:
                    row["t_start"], row["t_end"] = window
            else:
                row["window_reason"] = "No candidate window and original count pairs were available."
        rows.append(row)
    return rows


_FULL_SIGN_COLS = ("detector_sign", "detector_sign_source", "legacy_note_sign", "old_table", "has_review_packet")


def _evidence_available(root):
    """Return True iff full evidence products exist; raise ValueError on corrupt existing files."""
    ev_paths = {
        "lc": root / "events" / "lightcurve.parquet",
        "scans": root / "tests" / "scans.parquet",
        "tests": root / "tests" / "tests.parquet",
        "sources": root / "events" / "sources.parquet",
    }
    ev_cols = {}
    for name, path in ev_paths.items():
        if path.is_file():
            try:
                ev_cols[name] = set(pq.read_schema(path).names)
            except (pa.ArrowInvalid, OSError) as exc:
                raise ValueError(f"Corrupt or unreadable control evidence Parquet {path}: {exc}") from exc
    return (
        len(ev_cols) == len(ev_paths)
        and {"test4_mask_result", "test4_mask_reason"} <= ev_cols["lc"]
        and {"scan_index", "neighbour_result", "moving_object_result", "time_cluster_result"} <= ev_cols["scans"]
        and {"pre_f5_result", "pre_f5_reason"} <= ev_cols["tests"]
        and {"mark_basis", "uncertain_mark_candidates"} <= ev_cols["sources"]
    )


def _source_evidence_and_pre(root, sid, event, tests, *, n_scans, calibration, has_evidence, event_sign, head_sign=None):
    """Evaluate episode evidence and pre-F5 inputs for a source (fail-closed when evidence is absent)."""
    from . import tier_evidence, tiers

    pre_sign = event_sign if head_sign is None else head_sign
    ep_ev, pre_inputs = None, None
    if n_scans >= 2 and has_evidence:
        ev_inputs = artefact_tests.read_evidence_inputs(
            root, sid, event_sign=event_sign, provenance_verified=True,
            verified_source_failed=any(tests[i]["result"] == config.FAILED for i in config.TIER_A_TESTS),
        )
        outside4 = artefact_tests.g_coverage_outcome(
            calibration.g_coverage, "K4", ev_inputs["phot_g_mean_mag"], g_edges=calibration.g_edges,
        )
        cal_status = (
            config.PASSED
            if (calibration.g_coverage is not None and outside4 is None
                and tests[4]["result"] != config.NOT_CALIBRATED)
            else config.NOT_CALIBRATED
        )
        ep_ev = tier_evidence.evaluate_episode_evidence(ev_inputs | {"calibration_status": cal_status})
        pre_f5 = artefact_tests.read_pre_f5_outcomes(root, sid, calibration=calibration)
        pre_tests = {
            i: {"result": (config.NOT_TESTABLE if i == 1 and res == config.NOT_CALIBRATED else res), "reason": rsn}
            for i, (res, rsn) in pre_f5.items()
        }
        pre_inputs = tiers.PreAmendmentInputs(
            pre_sign, n_scans, event["g_event_depth"], event["recurrence"], pre_tests
        )
    elif tests[1]["result"] == config.NOT_CALIBRATED:
        pre_tests = tests | {1: {"result": config.NOT_TESTABLE, "reason": tests[1].get("reason", "")}}
        pre_inputs = tiers.PreAmendmentInputs(
            pre_sign, n_scans, event["g_event_depth"], event["recurrence"], pre_tests
        )
    return ep_ev, pre_inputs


def _candidate_sign_inputs(row, *, full_sign_cols):
    from . import tiers

    if full_sign_cols:
        resolved = (
            row["detector_sign"] is not None
            or row.get("event_id") is not None
            or row["event_sign"] is not None
        )
        return tiers.RawSignInputs(
            detector_sign=row["detector_sign"],
            detector_sign_source=row["detector_sign_source"],
            legacy_note_sign=row["legacy_note_sign"],
            old_table=row["old_table"],
            has_review_packet=bool(row["has_review_packet"]),
            event_resolved=resolved,
        )
    sign = row["event_sign"]
    if sign is None:
        return tiers.RawSignInputs(event_resolved=False)
    return tiers.RawSignInputs(detector_sign=sign, detector_sign_source="all57k_detector", event_resolved=True)


def tier_a_scan_recurrence_counts(data):
    """Use rebuilt Tier A tests and depth before applying the recurrence eligibility gate."""
    from . import tiers

    data = Path(data)
    cand_path = data / "candidates" / "candidates.parquet"
    cand_schema_cols = set(pq.read_schema(cand_path).names) if cand_path.is_file() else set()
    all_ids, _ = read_roster_sets(cand_path)
    full_sign_cols = set(_FULL_SIGN_COLS) <= cand_schema_cols
    cand_cols = ("event_sign", *(_FULL_SIGN_COLS if full_sign_cols else ()),
                 *(("event_id",) if full_sign_cols and "event_id" in cand_schema_cols else ()))
    roster = tables.indexed(tables.read_rows(data, "candidates/candidates", cand_cols),
                            ("source_id",), "candidates")
    if set(roster) != all_ids:
        raise ValueError("Candidate roster IDs changed during read")
    sources = tables.indexed(tables.read_rows(data, "events/sources", tables.CLASS_EVENT_FIELDS),
                              ("source_id",), "events/sources")
    tables.same_keys(sources, roster, "events/sources")
    outcomes, _ = tables.artefact_rows(data, roster, require_receipt=True)
    has_evidence = _evidence_available(data)
    calibration = artefact_tests.read_calibration(data)[0] if has_evidence else None
    counts = Counter()
    for sid, row in sorted(roster.items()):
        event = sources[sid]
        tests = {i: outcomes[sid, i] for i in range(1, len(tables.TEST_NAMES) + 1)}
        n_scans = tables.count(event["n_distinct_scans"], "n_distinct_scans")
        raw_sign = _candidate_sign_inputs(row, full_sign_cols=full_sign_cols)
        sr_base = tiers.resolve_event_sign(raw_sign)
        ep_ev, pre_inputs = _source_evidence_and_pre(
            data, sid, event, tests, n_scans=n_scans, calibration=calibration,
            has_evidence=has_evidence, event_sign=sr_base.event_sign, head_sign=sr_base.head_event_sign,
        )
        clean_depth = ep_ev.clean_g_event_depth if ep_ev is not None else event["g_event_depth"]
        sr = tiers.resolve_event_sign(raw_sign, clean_g_event_depth=clean_depth)
        if pre_inputs is None:
            pre_inputs = tiers.PreAmendmentInputs(
                sr.head_event_sign, n_scans, event["g_event_depth"], event["recurrence"], tests
            )
        # This counterfactual defines only the control population. Applying the real
        # recurrence gate here would remove every ONE_EPISODE and unavailable case.
        decision = tiers.tier_a_gates(
            tiers.TierAGateInputs(
                sign_resolution=sr,
                n_distinct_scans=n_scans,
                tests=tests,
                episode_evidence=ep_ev,
                pre_inputs=pre_inputs,
            ),
            ignore_recurrence=True,
        )
        if decision.eligible:
            recurrence = event["recurrence"]
            counts[n_scans, recurrence if recurrence in RECURRENCES else UNAVAILABLE_RECURRENCE] += 1
    return counts


def scan_marginal(joint):
    counts = Counter()
    for (count, _), n in joint.items():
        counts[count] += n
    return dict(counts)


def recurrence_by_scan(joint):
    counts = defaultdict(dict)
    for (count, recurrence), n in sorted(joint.items()):
        counts[count][recurrence] = n
    return dict(counts)


def read_scan_recurrence_counts(summary):
    """Read the joint candidate histogram from a saved negative-control summary."""
    raw = summary.get("candidate_scan_recurrence_counts") if isinstance(summary, dict) else None
    if not isinstance(raw, dict):
        raise ValueError("Negative-control summary lacks the joint scan and recurrence histogram")
    counts = {}
    for key, bucket in raw.items():
        if (type(key) is not str or not key.isascii() or not key.isdigit() or key[0] == "0" or int(key) < 2
                or not isinstance(bucket, dict) or not bucket):
            raise ValueError("Invalid negative-control joint scan and recurrence histogram")
        for recurrence, n in bucket.items():
            if recurrence not in (*RECURRENCES, UNAVAILABLE_RECURRENCE) or type(n) is not int or n <= 0:
                raise ValueError("Invalid negative-control joint scan and recurrence histogram")
            counts[int(key), recurrence] = n
    return counts


def draw_scan_runs(groups, count, recurrence, rng):
    if recurrence == "ONE_EPISODE":
        start = rng.integers(len(groups) - count + 1)
        return groups[start:start + count]
    left = rng.integers(1, count)
    # For any split of count, choosing x < y from this range corresponds
    # one-to-one to all pairs of starts with a nonempty gap between the runs.
    x, y = sorted(rng.choice(len(groups) - count + 1, size=2, replace=False))
    right_start = y + left
    return groups[x:x + left] + groups[right_start:right_start + count - left]


def scan_matched_windows(selected, phot, distribution, rng):
    """Place joint quotas without inspecting flux beyond the existing G validity rule."""
    by_id = {row["source_id"]: row for row in selected}
    if len(by_id) != len(selected) or any(
        type(key) is not tuple or len(key) != 2 or type(key[0]) is not int or key[0] < 2
        or key[1] not in (*RECURRENCES, UNAVAILABLE_RECURRENCE) or type(n) is not int or n <= 0
        for key, n in distribution.items()
    ):
        raise ValueError("Invalid negative-control scan design")
    observed = defaultdict(list)
    for row in phot:
        sid = row["source_id"]
        if sid in by_id and events.valid_g(row["g_obs_time"], row["g_flux"], row["g_flux_error"]):
            observed[sid].append((row["g_obs_time"], row["transit_id"]))
    groups = defaultdict(list)
    for sid, times in observed.items():
        times.sort()
        if len({tid for _, tid in times}) != len(times):
            raise ValueError("Duplicate photometry transit in control scan design")
        for value, scan in zip(times, events.scan_indices(t for t, _ in times), strict=True):
            if scan > len(groups[sid]):
                groups[sid].append([])
            groups[sid][-1].append(value)
    desired = negative_pool_quotas(distribution, SIZE)
    built, assigned = Counter(), {}
    remaining = set(by_id)
    for (count, recurrence), slots in sorted(desired.items(), reverse=True):
        if recurrence == UNAVAILABLE_RECURRENCE:
            continue
        required = count + (recurrence == "REPEATED")
        feasible = sorted(sid for sid in remaining if len(groups[sid]) >= required)
        for choice in rng.choice(len(feasible), min(slots, len(feasible)), replace=False):
            sid = feasible[choice]
            remaining.remove(sid)
            members = [point for group in draw_scan_runs(groups[sid], count, recurrence, rng) for point in group]
            first, last = members[0][0], members[-1][0]
            by_id[sid].update(target_distinct_scans=count, target_recurrence=recurrence, drawn_window_days=last - first,
                              original_marked=len(members))
            assigned[sid] = dict(t_start=first, t_end=last, listed_transit_ids=[tid for _, tid in members],
                                 original_marked=len(members))
            built[count, recurrence] += 1
    unavailable_quota = sum(n for (_, rec), n in desired.items() if rec == UNAVAILABLE_RECURRENCE)
    # Attribute leftovers to the unplaced quota in draw order without assigning a source recurrence.
    unavailable = set([sid for sid in by_id if sid in remaining][:unavailable_quota])
    unavailable_reason = "Left unplaced for the unavailable candidate recurrence quota."
    infeasible_reason = "No feasible assignment in the joint distinct-scan and recurrence quotas."
    rows = [dict(source_id=sid, event_sign="dip", sign_source="control_assumption",
                 event_window_source="control_scan_matched", **assigned.get(sid, dict(
                     window_reason=unavailable_reason if sid in unavailable else infeasible_reason))) for sid in by_id]
    shortfalls = {key: slots - built[key] for key, slots in desired.items()}
    return rows, dict(
        candidate_scan_counts=scan_marginal(distribution), requested_scan_counts=scan_marginal(desired),
        placed_scan_counts=scan_marginal(built), scan_shortfalls=scan_marginal(shortfalls),
        candidate_scan_recurrence_counts=recurrence_by_scan(distribution),
        requested_scan_recurrence_counts=recurrence_by_scan(desired),
        placed_scan_recurrence_counts=recurrence_by_scan(built),
        scan_recurrence_shortfalls=recurrence_by_scan(shortfalls),
        n_candidate_recurrence_unavailable=sum(n for (_, rec), n in distribution.items()
                                               if rec == UNAVAILABLE_RECURRENCE),
        n_recurrence_unavailable_quota=unavailable_quota,
        n_infeasible_scan_recurrence_assignments=sum(n for (_, rec), n in shortfalls.items() if rec in RECURRENCES),
    )


def control_window_path(out):
    """The control window roster, including unfilled placements, for one cohort."""
    return out / "candidates" / "candidates.parquet"


def write_candidates(out, rows):
    path = control_window_path(out)
    path.parent.mkdir(parents=True, exist_ok=True)
    esa.write_table(path, pa.Table.from_pylist(rows, schema=CANDIDATE_SCHEMA))


def report_rows(out, selected, candidates, *, calibration_data=None, _individual_scores=None):
    from . import tiers

    scores = _individual_scores
    out = Path(out)
    candidate = tables.indexed(candidates, ("source_id",), "control input")
    inputs = tables.indexed(selected, ("source_id",), "control draw")
    measured = tables.indexed(pq.read_table(out / "events" / "sources.parquet").to_pylist(),
                              ("source_id",), "control events")
    tables.same_keys(measured, inputs, "control events")
    tables.same_keys(candidate, inputs, "control input")
    if scores is None:
        outcomes, _ = tables.artefact_rows(out, inputs, calibration_data=calibration_data, require_receipt=True)
        cal_root = out if calibration_data is None else Path(calibration_data)
        has_evidence = _evidence_available(out)
        calibration = artefact_tests.read_calibration(cal_root)[0] if has_evidence else None
    else:
        tables.same_keys(scores, inputs, "three-way control outcomes")
    for source in selected:
        sid = source["source_id"]
        event = measured[sid]
        tests = ({i: outcomes[sid, i] for i in range(1, len(tables.TEST_NAMES) + 1)} if scores is None
                 else scores[sid]["pair"]["original_tests"])
        mismatches = []
        if source.get("target_recurrence") is not None and source["target_recurrence"] != event["recurrence"]:
            mismatches.append("realised recurrence differs from target")
        if source.get("target_distinct_scans") is not None and source["target_distinct_scans"] != event["n_distinct_scans"]:
            mismatches.append("realised scan count differs from target")
        if mismatches:
            cls, reason = None, "; ".join(mismatches)
        elif scores is not None:
            decision = scores[sid]["individual"]
            cls, reason = decision["hypothetical_class"], decision["hypothetical_class_reason"]
        else:
            n_scans = tables.count(event["n_distinct_scans"], "n_distinct_scans")
            ep_ev, pre_inputs = _source_evidence_and_pre(
                out, sid, event, tests, n_scans=n_scans, calibration=calibration,
                has_evidence=has_evidence, event_sign="dip",
            )
            decision = tiers.classify_counterfactual(
                n_scans,
                tests,
                g_event_depth=event["g_event_depth"],
                recurrence=event["recurrence"],
                episode_evidence=ep_ev,
                pre_inputs=pre_inputs,
            )
            cls, reason = decision.candidate_class, decision.class_reason
        yield {key: source.get(key) for key in SAMPLE_SCHEMA.names} | {
            key: candidate[sid].get(key) for key in ("t_start", "t_end", "window_reason")
        } | {
            key: event[key] for key in ("n_transits", "n_valid", "n_marked", "n_baseline", "n_distinct_scans",
                                        "recurrence", "single_scan_event", "mark_basis", "g_event_depth", "events_reason")
        } | dict(hypothetical_class=cls, hypothetical_class_reason=reason) | {
            f"{test['test_name']}_{key}": test[key] for test in tests.values() for key in ("result", "reason")
        }


REPORT_FIELDS = [*SAMPLE_SCHEMA.names, "t_start", "t_end", "window_reason", "n_transits", "n_valid",
                 "n_marked", "n_baseline", "n_distinct_scans", "recurrence", "single_scan_event", "mark_basis", "g_event_depth",
                 "events_reason", "hypothetical_class", "hypothetical_class_reason",
                 *(f"{name}_{key}" for name in tables.TEST_NAMES for key in ("result", "reason"))]


def fraction(count, total):
    return dict(count=count, denominator=total, share=count / total if total else None,
                wilson95=wilson(count, total) if total else [None, None])


def scan_recurrence_bins(rows):
    bins = defaultdict(list)
    for row in rows:
        bins[row["n_distinct_scans"], row["recurrence"] or UNAVAILABLE_RECURRENCE].append(row)
    return bins


def summarise(kind, rows, *, calibration):
    af_active = calibration.k5 is not None
    total = len(rows)
    bins = scan_recurrence_bins(rows)
    result = dict(control=kind, seed=SEED, numpy_version=np.__version__, requested=SIZE, drawn=total,
                  shortfall=SIZE - total, n_without_valid_photometry=sum(not row["n_valid"] for row in rows),
                  n_without_marks=sum(not row["n_marked"] for row in rows),
                  n_without_placed_window=sum(bool(row["window_reason"]) for row in rows),
                  would_reach_tier_a=fraction(sum(row["hypothetical_class"] in config.TIER_A_CLASSES for row in rows), total))
    result["would_reach_tier_a_by_scan_recurrence"] = recurrence_by_scan({
        key: fraction(sum(row["hypothetical_class"] in config.TIER_A_CLASSES for row in group), len(group))
        for key, group in bins.items()
    })
    if kind == "positive":
        result["single_scan"] = fraction(sum(row["single_scan_event"] is True for row in rows), total)
    else:
        result["n_recurrence_mismatches"] = sum(row.get("target_recurrence") is not None
                                                and row["target_recurrence"] != row["recurrence"] for row in rows)
        result["n_scan_count_mismatches"] = sum(row.get("target_distinct_scans") is not None
                                                and row["target_distinct_scans"] != row["n_distinct_scans"] for row in rows)
    result["test_results"] = {}
    for number, name in enumerate(tables.TEST_NAMES, 1):
        inactive = number == 5 and not af_active
        counts = Counter(row[f"{name}_result"] for row in rows)
        allowed = tuple(value for value in TEST_RESULT_STATUSES if valid_test_result(number, value, calibration))
        if counts.keys() - set(allowed):
            raise ValueError(f"Invalid control outcome for {'inactive ' if inactive else ''}{name}")
        if inactive:
            result["test_results"][name] = {"INACTIVE": fraction(total, total)}
        else:
            result["test_results"][name] = {value: fraction(counts[value], total) for value in allowed}
    result["baseline_by_scan_recurrence"] = recurrence_by_scan({
        key: dict(sources=len(group), n_baseline=dict(sorted(Counter(row["n_baseline"] for row in group).items())),
                  missing_g_event_depth=fraction(sum(row["g_event_depth"] is None for row in group), len(group)))
        for key, group in bins.items()
    })
    return result


def write_report(out, rows, summary):
    path = out / "results.csv"
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=REPORT_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)
    moving_objects.write_json(out / "summary.json", summary)


def _moving_reuse_kwargs(data, snapshot):
    """Return read-only cohort control-cache reuse args when present."""
    if (snapshot != data / "moving"
            or not ((snapshot / "MPCORB.DAT.gz").is_file() and (snapshot / "mpcorb.json").is_file())):
        return {}
    kwargs = {}
    control_cache = snapshot / "horizons"
    if control_cache.is_dir():
        kwargs["control_cache_folder"] = control_cache
    return kwargs


def _n_in_gap_rows(out):
    """Count Test 3 rows of this cohort flagged in an SsoObservation gap (marked and control rows)."""
    total = 0
    for name in ("moving", "control"):
        path = out / "moving" / f"{name}.parquet"
        if path.is_file() and "in_sso_observation_gap" in pq.read_schema(path).names:
            total += sum(flag is True for flag in pq.read_table(path, columns=["in_sso_observation_gap"])
                         .column(0).to_pylist())
    return total


def cohort_g7_record(out, phase1_record_path):
    """Write this cohort's own G7 record (option A, research/g7coh1_report.md) and return path, SHA-256 and origin.

    The Phase 1 record lists only the epochs of the catalogue run, so a cohort in-gap event epoch is not covered and
    the shared G7 check (unchanged, fail closed) would demote every cohort Test 3 row. The record is produced by the
    same producer (tools.g7_gate) from the cohort's own moving outputs, with the ORB2 file bound to the SHA-256 the
    Phase 1 record names. Any producer error, any FAIL status or any input that differs from Phase 1 stops the step.
    A cohort without in-gap rows needs no G7 (moving_objects.require_g7_for_release) and keeps the Phase 1 record.
    """
    from tools import g7_gate

    phase1 = Path(phase1_record_path)
    phase1_sha = moving_objects.sha256_file(phase1)
    n_in_gap = _n_in_gap_rows(out)
    if not n_in_gap:
        return dict(path=str(phase1.resolve()), sha256=phase1_sha, origin="phase1", n_cohort_in_gap_rows=0,
                    phase1_path=str(phase1.resolve()), phase1_sha256=phase1_sha)
    doc = json.loads(phase1.read_text(encoding="utf-8"))
    hashes = doc.get("file_hashes") if isinstance(doc, dict) else None
    orb2_sha = hashes.get("orb2") if isinstance(hashes, dict) else None
    if not isinstance(orb2_sha, str) or len(orb2_sha) != 64:
        raise ValueError(f"G7 record {phase1} names no ORB2 SHA-256; cannot write the cohort G7 record")
    if doc.get("comparison_mode") != g7_gate.MODE_BARYCENTRIC_G2_MEAN:
        raise ValueError(f"G7 record {phase1} comparison mode {doc.get('comparison_mode')!r} has no input in the "
                         "controls step; cannot write the cohort G7 record")
    target = out / "g7" / "g7_record.json"
    try:
        code = g7_gate.main(["--orb2-sha256", orb2_sha, "--run-dir", str(out), "--out", str(target)])
    except SystemExit as exc:
        raise ValueError(f"Cohort G7 record {target} could not be written (exit {exc.code})") from exc
    record = json.loads(target.read_text(encoding="utf-8"))
    if code != 0 or record.get("status") != "PASS":
        raise ValueError(f"Cohort G7 record {target} has status {record.get('status')!r}: {record.get('reason')}")
    for key in ("gate_record_sha256", "comparison_mode", "g2_mean_vector_km"):
        if record.get(key) != doc.get(key):
            raise ValueError(f"Cohort G7 record {target} differs from Phase 1 in {key}")
    if any(record["file_hashes"].get(key) != hashes.get(key) for key in ("gaia_flp", "de440s", "orb2")):
        raise ValueError(f"Cohort G7 record {target} input file hashes differ from Phase 1")
    return dict(path=str(target.resolve()), sha256=moving_objects.sha256_file(target), origin="cohort",
                n_cohort_in_gap_rows=n_in_gap, phase1_path=str(phase1.resolve()), phase1_sha256=phase1_sha)


def run_control(data, kind, candidate_ids, matching, templates, client, prefix, bulk_bytes, kernel, workers,
                *, scan_law_bytes=SCAN_LAW_MAX_GB * esa.GB, scan_recurrence_distribution=None, snapshot_folder=None,
                g7_record_path=None):
    process = _control_steps(data, kind, candidate_ids, matching, templates, client, prefix, bulk_bytes,
                             kernel, workers, scan_law_bytes=scan_law_bytes,
                             scan_recurrence_distribution=scan_recurrence_distribution,
                             snapshot_folder=snapshot_folder, g7_record_path=g7_record_path)
    next(process)
    return _finish(process)


def _finish(process):
    try:
        next(process)
    except StopIteration as exc:
        if type(exc.value) is int and exc.value in (0, 1):
            return exc.value
    raise ValueError("Incomplete or repeated control phase")


def _control_steps(data, kind, candidate_ids, matching, templates, client, prefix, bulk_bytes, kernel, workers,
                *, scan_law_bytes=SCAN_LAW_MAX_GB * esa.GB, scan_recurrence_distribution=None, snapshot_folder=None,
                g7_record_path=None, frozen=None):
    artefact_tests.require_class_calibration(*artefact_tests.read_calibration(data))
    out = data / "controls" / kind
    route = fetch_routed.configured()
    routed = route is not None
    archive, stage2 = controls_archive(route)
    pool_declared = esa_gaps.declare("controls/pools", routed=routed)
    sources_declared = esa_gaps.declare("controls/sources", routed=routed, dza_stage2=stage2)
    sso_declared = esa_gaps.declare("controls/sso", routed=routed)
    declared = pool_declared | sources_declared | sso_declared
    esa_gaps.announce(f"controls/{kind}", declared)
    pool_report = {}
    if frozen is None:
        selected, strata, pool_failures, rng = draw_controls(out, kind, candidate_ids, matching, client, pool_report)
    else:
        selected, strata, pool_failures, rng = frozen.take(kind)
    # The fetch functions use the roster only to find source IDs and packet links.
    write_candidates(out, [dict(source_id=row["source_id"]) for row in selected])
    sources_rc, sources_report = fetch_sources(out, kind, client, route, archive, sources_declared, stage2,
                                               allow_empty=not selected)
    design = {}
    if kind == "negative" and scan_recurrence_distribution is not None:
        phot = esa.read_input(out / "esa/phot.parquet", [(name, esa.SCHEMAS["phot"].field(name).type)
                              for name in ("source_id", "transit_id", "g_obs_time", "g_flux", "g_flux_error")])
        candidates, design = scan_matched_windows(selected, phot, scan_recurrence_distribution, rng)
    else:
        candidates = candidate_rows(selected, kind, out, templates=templates, rng=rng)
    write_candidates(out, candidates)
    if route is not None:
        source_astrometry.stage_route(out, route.archive)
    esa.write_table(out / "sample.parquet", pa.Table.from_pylist(selected, schema=SAMPLE_SCHEMA))
    # K3FEN. In the joint path both placements are frozen before either is scored.
    yield selected, candidates, design
    windows = {row["source_id"]: partial(primary_window, ephemeris=row) for row in selected
               if kind == "positive"}
    gaps = artefact_tests.PhotoGaps(*artefact_tests.load_gaps(data, artefact_tests.read_log(data), candidate=True))
    events.build(out, predicted_windows=windows, candidate=False, gaps=gaps, event_log_context=event_log.load(data))
    scan_law_code = scan_law.build_uniform(out, reference=data)
    with esa_gaps.active_declaration("controls/sso", sso_declared):
        sso = esa.sso(out, client, rebuild_root=data)
    sso_rc, sso_report = esa_gaps.evaluate_plan(
        f"controls/{kind}/sso", sso_declared, sso,
        source=f"controls/{kind}/esa/log.parquet")
    snapshot = data / "moving" if snapshot_folder is None else snapshot_folder
    g7_kwargs = {"g7_record_path": g7_record_path} if g7_record_path is not None else {}
    if frozen is not None and getattr(frozen, "replay", None) is not None:
        use = frozen.replay.begin(kind, snapshot)
        moving_objects.run(out, kernel, workers, snapshot_folder=snapshot,
                           control_cache_folder=snapshot / "horizons", receipt_source=use,
                           live_classes=frozenset(), **g7_kwargs)
        use.finish(out)
    elif snapshot_folder is None and not all((snapshot / name).is_file() for name in ("MPCORB.DAT.gz", "mpcorb.json")):
        with fetch_routed.private_workspace(data, prefix="control-snapshot-") as directory:
            moving_objects.run(out, kernel, workers, snapshot_folder=Path(directory), **g7_kwargs)
    else:
        moving_objects.run(out, kernel, workers, snapshot_folder=snapshot, **_moving_reuse_kwargs(data, snapshot), **g7_kwargs)
    cohort_g7 = None
    if g7_record_path is not None:
        cohort_g7 = cohort_g7_record(out, g7_record_path)
        g7_kwargs = {"g7_record_path": Path(cohort_g7["path"])}
    if frozen is None:
        artefact_tests.run(out, comparison_data=data, **g7_kwargs)
        rows = list(report_rows(out, selected, candidates, calibration_data=data))
    else:
        scores = frozen.evaluate(kind, g7_kwargs.get("g7_record_path"))
        rows = list(report_rows(out, selected, candidates, calibration_data=data, _individual_scores=scores))
    calibration, _ = artefact_tests.read_calibration(data)
    summary = summarise(kind, rows, calibration=calibration)
    if frozen is not None:
        summary.update(frozen.describe(kind, rows))
    expected_gaps_by_product = (
        Counter(pool_report.get("expected_gaps_by_product", {}))
        + Counter(sources_report["expected_gaps_by_product"])
        + Counter(sso_report["expected_gaps_by_product"])
    )
    failures_by_product = (
        Counter(pool_report.get("failures_by_product", {}))
        + Counter(sources_report["failures_by_product"])
        + Counter(sso_report["failures_by_product"])
    )
    summary.update(strata=strata, n_candidate_matching_excluded=len(candidate_ids) - sum(
        stratum(row, kind) is not None for row in matching),
        declared_unavailability=esa_gaps.format_pairs(declared),
        expected_gaps=dict(pool=pool_report.get("expected_gap_count", 0),
                           sources=sources_report["expected_gap_count"],
                           sso=sso_report["expected_gap_count"],
                           by_product=dict(sorted(expected_gaps_by_product.items()))),
        esa_failures=dict(pool=pool_failures, sources=sources_report["failure_count"],
                          sso=sso_report["failure_count"]),
        esa_failures_by_product=dict(sorted(failures_by_product.items())),
        bulk_exit_code=None, bulk_recovery="DISABLED", scan_law_exit_code=scan_law_code)
    if cohort_g7 is not None:
        summary["g7_record"] = cohort_g7
    if kind == "negative":
        summary.update(design)
        if design:
            matched = Counter((row["n_distinct_scans"], row["recurrence"]) for row in rows
                              if row["target_recurrence"] is not None and row["target_recurrence"] == row["recurrence"]
                              and row["target_distinct_scans"] == row["n_distinct_scans"])
            summary["matched_scan_recurrence_counts"] = recurrence_by_scan(matched)
        else:
            summary["n_candidate_window_templates"] = len(templates)
    partial_result = bool(sources_rc or sso_rc or any(summary["esa_failures"].values())
                          or scan_law_code or summary["shortfall"]
                          or summary["n_without_valid_photometry"] or summary["n_without_placed_window"]
                          or (design and (matched.total() != SIZE
                                          or design["n_candidate_recurrence_unavailable"])))
    summary["complete"] = not partial_result
    write_report(out, rows, summary)
    if summary.get("n_scan_count_mismatches"):
        raise ValueError("Reconstructed negative control scan counts differ from the frozen assignment")
    return int(partial_result)


def read_candidate_rows(data):
    """Read the entire candidate table before applying caller-specific checks."""
    from . import tiers

    path = tiers._check_regular_file(data / "candidates" / "candidates.parquet", "candidates")
    return parquet_rows(path, CANDIDATE_SCHEMA)


def roster_inputs(data):
    candidates = read_candidate_rows(data)
    provenance.require_candidates(data, candidates)
    candidate_ids, _ = split_roster_ids(candidates)
    matching = esa.read_input(data / "esa" / "source.parquet",
                              [("source_id", esa.I), ("phot_g_mean_mag", esa.F)])
    if tables.indexed(matching, ("source_id",), "Gaia candidate magnitudes").keys() - candidate_ids:
        raise ValueError("Gaia matching inputs contain a non-candidate")
    return candidate_ids, matching


def input_digests(candidate_ids, matching):
    """SHA-256 of the two draw inputs: sorted roster IDs (int64 LE) and sorted (source_id, G) rows, null G marked."""
    ids = np.array(sorted(candidate_ids), dtype="<i8").tobytes()
    digest = hashlib.sha256()
    for row in sorted(matching, key=lambda row: (row["source_id"], row["phot_g_mean_mag"] is None,
                                                  row["phot_g_mean_mag"] or 0.0)):
        mag = row["phot_g_mean_mag"]
        digest.update(np.array([row["source_id"]], dtype="<i8").tobytes()
                      + (b"\x01" if mag is None else b"\x00" + np.array([mag], dtype="<f8").tobytes()))
    return dict(candidate_count=len(candidate_ids), candidate_ids_int64le_sha256=hashlib.sha256(ids).hexdigest(),
                matching_rows=len(matching), matching_sha256=digest.hexdigest())


def runlist_inputs(runlist, archive):
    """Draw inputs without the Phase 1 tree: the pinned run list and its GaiaSource G from the bucket copy.

    The same verified run list RELEASE forces as the candidate roster (cat1/candidates.py build), and the same
    GaiaSource point lookup Phase 1 writes to esa/source.parquet (fetch_routed.candidate_sources). Fails closed
    when any lookup fails or any run-list star lacks exactly one row with a finite G.
    """
    from .candidates import load_verified_runlist

    verified, members = load_verified_runlist(runlist)
    ids = sorted(members)
    jobs = [esa.tap_job("source", (sid,)) for sid in ids]
    answers = list(archive.points(jobs))
    failed = [job.source_id for job, answer in zip(jobs, answers, strict=True) if answer.error]
    if failed:
        raise ValueError(f"GaiaSource lookup failed for {len(failed)} run-list sources, first {failed[:5]}")
    rows = [row for answer in answers for row in answer.rows]
    matching = pa.Table.from_pylist(rows, schema=esa.SCHEMAS["source"]).select(
        ["source_id", "phot_g_mean_mag"]).to_pylist()
    found = Counter(row["source_id"] for row in matching)
    bad = sorted(sid for sid in ids if found[sid] != 1) + sorted(
        row["source_id"] for row in matching if events.finite_value(row["phot_g_mean_mag"]) is None)
    if bad or found.keys() - set(ids):
        raise ValueError(f"{len(bad)} run-list sources lack exactly one GaiaSource row with finite G, first {bad[:5]}")
    files = {file for answer in answers for file in answer.files}
    record = dict(runlist=dict(name=Path(runlist).name, sha256=verified.sha256),
                  gaiasource_files=[[f.path, f.generation, f.md5, f.size] for f in sorted(files, key=lambda f: f.path)])
    return set(ids), matching, record


def check_draw_inputs(data, manifest_path):
    """Compare a draw manifest's input digests with a Phase 1 tree; return 0 when equal, else 1."""
    recorded = json.loads(Path(manifest_path).read_bytes()).get("inputs", {})
    candidate_ids, matching = roster_inputs(data)
    current = input_digests(candidate_ids, matching)
    differ = sorted(key for key in current if recorded.get(key) != current[key])
    for key in differ:
        print(f"draw input {key} differs: manifest {recorded.get(key)!r}, Phase 1 {current[key]!r}", file=sys.stderr)
    return int(bool(differ))


def create_only(path, write):
    """Write through a private temporary name, then hard-link it to path; an existing path raises FileExistsError."""
    part = path.with_name(f".{path.name}.{os.getpid()}.part")
    try:
        write(part)
        os.link(part, path)
    finally:
        part.unlink(missing_ok=True)


def run_draw_only(data, client, out, runlist=None):
    """Write the preregistered 2 x SIZE control IDs from bucket pools only; fetch no per-source data.

    With runlist, the roster inputs come from the pinned run list and the GaiaSource bucket copy instead of a
    Phase 1 tree; everything after the inputs is the same code path.
    """
    existing = [name for name in (DRAWN_NAME, DRAWN_MANIFEST_NAME) if (out / name).exists()]
    if existing:
        print(f"--draw-only is create-only and refuses to replace {', '.join(existing)} in {out}", file=sys.stderr)
        return 2
    route = fetch_routed.configured()
    if route is None:
        raise ValueError("--draw-only reads bucket pool copies only and needs REBUILD_BUCKET_SOURCE")
    if runlist is None:
        candidate_ids, matching = roster_inputs(data)
        inputs = dict(source="phase1_tree")
    else:
        candidate_ids, matching, inputs = runlist_inputs(runlist, route.archive)
        inputs = dict(source="runlist_gaiasource", **inputs)
    inputs.update(input_digests(candidate_ids, matching))
    rows, report, pool_failures = [], dict(seed=SEED, size=SIZE, inputs=inputs, kinds={}), 0
    for kind in KINDS:
        pool_report = {}
        with acquisition_step(f"controls/{kind}"):
            selected, strata, failures, _ = draw_controls(out / kind, kind, candidate_ids, matching, client,
                                                          pool_report)
        pool_failures += failures
        report["kinds"][kind] = dict(drawn=len(selected), pool_failures=failures, strata=strata)
        rows.extend(dict(kind=kind, source_id=row["source_id"], draw_index=row["draw_index"],
                         magnitude_bin=row["magnitude_bin"], healpix6=row["healpix6"]) for row in selected)
    report["complete"] = all(item["drawn"] == SIZE and not item["pool_failures"] for item in report["kinds"].values())
    if report["complete"]:
        path = out / DRAWN_NAME
        create_only(path, lambda part: esa.write_table(part, pa.Table.from_pylist(rows, schema=DRAWN_SCHEMA)))
        ids = np.array([row["source_id"] for row in rows], dtype="<i8").tobytes()
        report.update(file=DRAWN_NAME, sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                      ids_int64le_sha256=hashlib.sha256(ids).hexdigest(), rows=len(rows))
    create_only(out / DRAWN_MANIFEST_NAME, lambda part: moving_objects.write_json(part, report))
    return int(bool(pool_failures) or not report["complete"])


def run(data, client, prefix, bulk_bytes, kernel, workers, *, scan_law_bytes=SCAN_LAW_MAX_GB * esa.GB,
        g7_record_path=None):
    candidate_ids, matching = roster_inputs(data)
    distribution = tier_a_scan_recurrence_counts(data)
    result = 0
    snapshot = data / "moving"
    with fetch_routed.private_workspace(data, prefix="control-snapshot-") as directory:
        if not all((snapshot / name).is_file() for name in ("MPCORB.DAT.gz", "mpcorb.json")):
            snapshot = Path(directory)
        for kind in KINDS:
            with acquisition_step(f"controls/{kind}"):
                code = run_control(data, kind, candidate_ids, matching, (), client, prefix,
                                   bulk_bytes, kernel, workers, scan_law_bytes=scan_law_bytes,
                                   scan_recurrence_distribution=distribution, snapshot_folder=snapshot,
                                   g7_record_path=g7_record_path)
            if code > 1:
                return code
            result = max(result, code)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=None)
    parser.add_argument("--runlist", type=Path, default=None,
                        help="With --draw-only: roster inputs from this pinned run list and GaiaSource, not --data")
    parser.add_argument("--check-draw-inputs", type=Path, metavar="MANIFEST", default=None,
                        help="Compare the inputs recorded in a draw manifest with the Phase 1 tree in --data")
    parser.add_argument("--bucket-prefix", required=True)
    parser.add_argument("--draw-only", type=Path, metavar="OUT", default=None,
                        help="Only draw the 2 x SIZE control IDs from bucket pools and write them with SHA-256 to OUT")
    parser.add_argument("--max-gb", type=float, default=esa.DEFAULT_GB, help="Combined TAP and DataLink budget")
    parser.add_argument("--bulk-max-gb", type=float, default=80, help="Bulk download budget per control cohort")
    parser.add_argument("--scan-law-max-gb", type=float, default=SCAN_LAW_MAX_GB,
                        help="New commanded scan-law download budget per control cohort")
    parser.add_argument("--ephemeris", default="de440s")
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--g7-record", type=Path, default=None,
                        help="Optional bound G7 in-gap acceptance JSON record for RELEASE runs")
    args = parser.parse_args(argv)
    if args.runlist is not None and (args.draw_only is None or args.data is not None):
        parser.error("--runlist needs --draw-only and replaces --data")
    if args.data is None and args.runlist is None:
        parser.error("--data is required")
    if args.check_draw_inputs is not None:
        if args.draw_only is not None:
            parser.error("--check-draw-inputs cannot be combined with --draw-only")
        return check_draw_inputs(args.data, args.check_draw_inputs)
    if args.draw_only is None and check_stage2_sources():
        return 2
    try:
        prefix = fetch_bulk.release_prefix(args.bucket_prefix)
    except ValueError as exc:
        parser.error(f"--bucket-prefix: {exc}")
    maximum, bulk, scan_max = (gb * esa.GB for gb in (args.max_gb, args.bulk_max_gb, args.scan_law_max_gb))
    if not all(math.isfinite(limit) and limit >= 0 for limit in (maximum, bulk, scan_max)) or maximum < 1:
        parser.error("Volume limits must be finite and nonnegative, and ESA must allow at least one byte")
    if args.workers < 1 or args.ephemeris == "builtin":
        parser.error("Use positive workers and a JPL ephemeris kernel")
    try:
        if args.draw_only is not None:
            return run_draw_only(args.data, esa.Client(int(maximum)), args.draw_only, runlist=args.runlist)
        return run(args.data, esa.Client(int(maximum)), prefix, int(bulk), args.ephemeris, args.workers,
                   scan_law_bytes=int(scan_max), g7_record_path=args.g7_record)
    except esa.VolumeStop as exc:
        print(exc, file=sys.stderr)
        return 2
    except Exception:
        # Exit 1 is reserved for incomplete results, so a fatal error cannot be mistaken for one.
        traceback.print_exc()
        return 3
