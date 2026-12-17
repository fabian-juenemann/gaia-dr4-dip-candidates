"""Run the frozen artefact calibration on staged local inputs, or preview its design."""

if __name__ == "__main__":
    from cat1.calibration.__main__ import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict, replace
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
from uuid import uuid4

from cat1 import fetch_routed

import numpy as np

from cat1 import artefact_tests, config, novelty_dr4
from cat1.archival.match import KA_ANY_TIME_ONLY_SURVEYS
from cat1.mp_context import get_worker_context

from . import ke_inputs
from . import K1_PROPOSED_CHOICES, cases, evaluate, inputs, literature_truth, metrics
from . import plan as contract
from .scope import design_range_outcome, g_bin, in_design_range, require_g_edges, stamp_g_edges


# technical: 500 cases per create-only checkpoint bounds Spot preemption rework to a few
# minutes without excessive bucket objects; chunk size only partitions I/O and cannot
# change any case outcome or calibration threshold.
DEFAULT_CHUNK_SIZE = 500
# technical: cap default in-VM worker processes at 8 to match e2-standard-8 vCPUs and
# avoid oversubscription; worker count only changes parallelism, never any result.
MAX_DEFAULT_WORKERS = 8
# technical: sub-batch size per worker task amortizes IPC overhead across forked workers
# while keeping load balanced; task grouping only affects scheduling, never any result.
WORKER_TASK_CASES = 16
REL_PATH_RE = re.compile(r"[a-zA-Z0-9._-]+(?:/[a-zA-Z0-9._-]+)*")
ATTEMPT_RE = re.compile(r"[a-f0-9]{32}")
CHUNK_COUNT_KEYS = frozenset({
    "k024", "reference_diagnostic", "missing_floors", "phase", "phase_by_bin",
    "outside", "outside_fixed_failures", "counts", "counts_by_bin", "enrolled_case_indices",
})
_WORKER_SCORER = None


def default_workers():
    return max(1, min(os.cpu_count() or 1, MAX_DEFAULT_WORKERS))


def _canon_json_bytes(payload):
    return (json.dumps(payload, sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")


def _sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def _check_rel_path(rel_path):
    if not isinstance(rel_path, str) or not REL_PATH_RE.fullmatch(rel_path) or ".." in rel_path.split("/"):
        raise ValueError(f"Invalid checkpoint object path: {rel_path!r}")
    return rel_path


class LocalCheckpointStore:
    """Create-only local filesystem checkpoint store for tests and box-local sharded runs."""

    def __init__(self, root):
        self.root = Path(root)

    def _resolve(self, rel_path):
        return self.root / _check_rel_path(rel_path)

    def read_existing(self, rel_path):
        path = self._resolve(rel_path)
        if not path.is_file():
            return None
        data = path.read_bytes()
        return data, dict(object=rel_path, generation="1", bytes=len(data), sha256=_sha256_bytes(data))

    def read_pinned(self, rel_path, *, generation, sha256, size):
        path = self._resolve(rel_path)
        if not path.is_file():
            raise ValueError(f"Missing pinned checkpoint object: {rel_path}")
        data = path.read_bytes()
        if generation != "1" or len(data) != size or _sha256_bytes(data) != sha256:
            raise ValueError(f"Tampered or mismatched checkpoint object: {rel_path}")
        return data

    def create_bytes(self, rel_path, data):
        path = self._resolve(rel_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as stream:
            stream.write(data)
        return dict(object=rel_path, generation="1", bytes=len(data), sha256=_sha256_bytes(data))


def assign_shards(batch, plan, shard_count):
    """Deterministically partition batch indices across shards weighted by setting count."""
    if type(shard_count) is not int or shard_count < 1:
        raise ValueError("shard_count must be a positive integer")
    weights = {test: sum(1 for _ in plan.settings(test)) for test in contract.PLANS}
    shards = [[] for _ in range(shard_count)]
    loads = [0] * shard_count
    owners = []
    for idx, case in enumerate(batch):
        target = min(range(shard_count), key=lambda s: (loads[s], s))
        shards[target].append(idx)
        loads[target] += weights[case.test]
        owners.append(target)
    return shards, owners


def batch_digest(batch):
    items = [[c.id, c.test, c.cohort, c.survey, c.sid] for c in batch]
    return _sha256_bytes(json.dumps(items, separators=(",", ":"), allow_nan=False).encode("utf-8"))


def indices_digest(indices):
    return _sha256_bytes(json.dumps(list(indices), separators=(",", ":")).encode("ascii"))


def shard_binding(plan, batch, *, shard_count, chunk_size, code_sha):
    return dict(
        version=1,
        plan_sha256=plan.sha256,
        input_manifest_sha256=plan.design["input_manifest_sha256"],
        code_sha=code_sha,
        shard_count=shard_count,
        chunk_size=chunk_size,
        batch_case_count=len(batch),
        batch_sha256=batch_digest(batch),
    )


def _init_worker(state):
    global _WORKER_SCORER
    plan_obj, staged_obj = state[0], state[1]
    _WORKER_SCORER = evaluate_cases(plan_obj, staged_obj, None, None, _worker_state=state[2:])


def _run_worker(case_indices):
    return [_WORKER_SCORER(idx) for idx in case_indices]


@contextmanager
def _scoring_pool(worker_state, workers):
    if workers <= 1 or worker_state is None:
        yield None
        return
    ctx = get_worker_context(preload=["cat1.calibration.__main__"])
    with ProcessPoolExecutor(max_workers=workers, mp_context=ctx,
                             initializer=_init_worker, initargs=(worker_state,)) as pool:
        yield pool


def _score_indices(indices, score_case, workers, pool=None):
    if not indices:
        return []
    if pool is None or workers <= 1 or len(indices) <= 1:
        return [score_case(idx) for idx in indices]
    step = max(1, min(WORKER_TASK_CASES, (len(indices) + workers - 1) // workers))
    sub_batches = [indices[i:i + step] for i in range(0, len(indices), step)]
    scored = []
    for part in pool.map(_run_worker, sub_batches):
        scored.extend(part)
    return scored


def _new_tally():
    return dict(
        k024=Counter(),
        reference_diagnostic=defaultdict(Counter),
        missing_floors=Counter(),
        phase=defaultdict(Counter),
        phase_by_bin=defaultdict(lambda: defaultdict(Counter)),
        outside=defaultdict(Counter),
        outside_fixed_failures=defaultdict(Counter),
        counts=defaultdict(Counter),
        counts_by_bin=defaultdict(lambda: defaultdict(lambda: defaultdict(Counter))),
        enrolled_case_indices=[],
    )


def _accumulate_case(tally, case, case_idx, enrolled, case_bin, stats):
    if enrolled:
        tally["enrolled_case_indices"].append(case_idx)
    for item in stats:
        kind = item[0]
        if kind == "outside_fail":
            tally["outside_fixed_failures"][item[1], case.test][case.cohort] += 1
        elif kind == "outside":
            tally["outside"][item[1], case.test][case.cohort] += 1
        else:
            _, label, status, diag_pair, pred_status, missing_floor = item
            if diag_pair is not None:
                tally["k024"][label] += 1
                if diag_pair:
                    tally["reference_diagnostic"][label].update(
                        expected=1, checked=diag_pair[0], passed=diag_pair[1])
            if pred_status is not None:
                tally["phase"][case.cohort][pred_status] += 1
                if case_bin is not None:
                    tally["phase_by_bin"][case_bin][case.cohort][pred_status] += 1
            if missing_floor:
                tally["missing_floors"][label, case.survey, case.cohort] += missing_floor
            tally["counts"][label, case.test, case.survey, case.cohort][status] += 1
            if case_bin is not None:
                tally["counts_by_bin"][label, case.test, case.survey][case_bin][case.cohort][status] += 1


def _serialize_tally(tally):
    return dict(
        k024=dict(sorted(tally["k024"].items())),
        reference_diagnostic={k: dict(sorted(v.items())) for k, v in sorted(tally["reference_diagnostic"].items())},
        missing_floors=[[lbl, surv, coh, n] for (lbl, surv, coh), n in sorted(tally["missing_floors"].items())],
        phase={coh: dict(sorted(c.items())) for coh, c in sorted(tally["phase"].items())},
        phase_by_bin={str(b): {coh: dict(sorted(c.items())) for coh, c in sorted(d.items())}
                      for b, d in sorted(tally["phase_by_bin"].items())},
        outside=[[lbl, test, coh, n] for (lbl, test), c in sorted(tally["outside"].items())
                 for coh, n in sorted(c.items())],
        outside_fixed_failures=[[lbl, test, coh, n] for (lbl, test), c in sorted(tally["outside_fixed_failures"].items())
                                for coh, n in sorted(c.items())],
        counts=[[lbl, test, surv, coh, st, n]
                for (lbl, test, surv, coh), c in sorted(tally["counts"].items(),
                                                        key=lambda kv: (kv[0][0], kv[0][1], kv[0][2] or "", kv[0][3]))
                for st, n in sorted(c.items())],
        counts_by_bin=[[lbl, test, surv, b, coh, st, n]
                       for (lbl, test, surv), bd in sorted(tally["counts_by_bin"].items(),
                                                           key=lambda kv: (kv[0][0], kv[0][1], kv[0][2] or ""))
                       for b, cd in sorted(bd.items()) for coh, c in sorted(cd.items())
                       for st, n in sorted(c.items())],
        enrolled_case_indices=list(tally["enrolled_case_indices"]),
    )


def _nonneg_int(n, label):
    if type(n) is not int or n < 0:
        raise ValueError(f"Invalid {label} count in chunk receipt")
    return n


def _merge_serialized_tally(tally, payload, expected_indices, expected_rows):
    if not isinstance(payload, dict) or set(payload) != CHUNK_COUNT_KEYS:
        raise ValueError("Invalid chunk counts schema")
    enrolled = payload["enrolled_case_indices"]
    if (not isinstance(enrolled, list) or any(type(i) is not int for i in enrolled)
            or enrolled != sorted(set(enrolled)) or not set(enrolled) <= set(expected_indices)):
        raise ValueError("Chunk enrolled_case_indices outside chunk scope")
    tally["enrolled_case_indices"].extend(enrolled)
    counted_rows = 0
    for lbl, n in payload["k024"].items():
        tally["k024"][lbl] += _nonneg_int(n, "k024")
    for lbl, diag in payload["reference_diagnostic"].items():
        for k, n in diag.items():
            tally["reference_diagnostic"][lbl][k] += _nonneg_int(n, "reference_diagnostic")
    for lbl, surv, coh, n in payload["missing_floors"]:
        tally["missing_floors"][lbl, surv, coh] += _nonneg_int(n, "missing_floors")
    for coh, c in payload["phase"].items():
        for st, n in c.items():
            tally["phase"][coh][st] += _nonneg_int(n, "phase")
    for b_str, d in payload["phase_by_bin"].items():
        for coh, c in d.items():
            for st, n in c.items():
                tally["phase_by_bin"][int(b_str)][coh][st] += _nonneg_int(n, "phase_by_bin")
    for key in ("outside", "outside_fixed_failures"):
        for lbl, test, coh, n in payload[key]:
            v = _nonneg_int(n, key)
            tally[key][lbl, test][coh] += v
            counted_rows += v
    for lbl, test, surv, coh, st, n in payload["counts"]:
        v = _nonneg_int(n, "counts")
        tally["counts"][lbl, test, surv, coh][st] += v
        counted_rows += v
    for lbl, test, surv, b, coh, st, n in payload["counts_by_bin"]:
        if type(b) is not int:
            raise ValueError("Invalid counts_by_bin entry in chunk receipt")
        tally["counts_by_bin"][lbl, test, surv][b][coh][st] += _nonneg_int(n, "counts_by_bin")
    if counted_rows != expected_rows:
        raise ValueError(f"Chunk counts row total {counted_rows} differs from expected {expected_rows}")


def _verify_pin(pin, *, expected_suffix=None, required_substring=None):
    if not isinstance(pin, dict) or set(pin) != {"object", "generation", "bytes", "sha256"}:
        raise ValueError("Invalid checkpoint object pin")
    obj, gen, size, digest = pin["object"], pin["generation"], pin["bytes"], pin["sha256"]
    if (not isinstance(obj, str) or not obj or not isinstance(gen, str) or not inputs.GENERATION.fullmatch(gen)
            or type(size) is not int or size < 0 or not isinstance(digest, str) or not inputs.SHA256.fullmatch(digest)):
        raise ValueError("Malformed checkpoint object pin fields")
    if expected_suffix is not None and not (obj == expected_suffix or obj.endswith("/" + expected_suffix)):
        raise ValueError(f"Unexpected checkpoint object path {obj!r}")
    if required_substring is not None and required_substring not in obj:
        raise ValueError(f"Checkpoint object {obj!r} outside expected shard prefix")
    return pin


def _verify_chunk_doc(doc, *, binding, shard_index, chunk_index, chunk_count, chunk_indices, expected_rows,
                      store, check_jsonl=True):
    if (not isinstance(doc, dict) or doc.get("version") != 1 or doc.get("binding") != binding
            or doc.get("shard_index") != shard_index or doc.get("chunk_index") != chunk_index
            or doc.get("chunk_count") != chunk_count or doc.get("case_count") != len(chunk_indices)
            or doc.get("row_count") != expected_rows
            or doc.get("case_indices_sha256") != indices_digest(chunk_indices)):
        raise ValueError(f"Chunk receipt {shard_index}/{chunk_index} does not match expected binding or scope")
    jsonl_pin = _verify_pin(
        doc.get("jsonl"),
        expected_suffix=f"c{chunk_index:04d}.jsonl",
        required_substring=f"shards/s{shard_index:02d}/attempts/",
    )
    if check_jsonl:
        raw_jsonl = store.read_pinned(jsonl_pin["object"], generation=jsonl_pin["generation"],
                                      sha256=jsonl_pin["sha256"], size=jsonl_pin["bytes"])
        if len(raw_jsonl.splitlines()) != expected_rows:
            raise ValueError(f"Chunk JSONL {shard_index}/{chunk_index} row count mismatch")
    _merge_serialized_tally(_new_tally(), doc.get("counts"), chunk_indices, expected_rows)
    return doc


def _verify_done_doc(done, *, binding, shard_index, shard_indices, chunk_size, settings_count, batch,
                     store, check_jsonl=False):
    expected_rows = sum(settings_count[batch[i].test] for i in shard_indices)
    expected_chunks = [shard_indices[k:k + chunk_size] for k in range(0, len(shard_indices), chunk_size)]
    if (not isinstance(done, dict) or done.get("version") != 1 or done.get("status") != "COMPLETE"
            or done.get("binding") != binding or done.get("shard_index") != shard_index
            or done.get("case_count") != len(shard_indices) or done.get("row_count") != expected_rows
            or done.get("case_indices_sha256") != indices_digest(shard_indices)):
        raise ValueError(f"Shard {shard_index} completion receipt does not match expected binding or scope")
    refs = done.get("chunks")
    if not isinstance(refs, list) or len(refs) != len(expected_chunks):
        raise ValueError(f"Shard {shard_index} completion receipt has unexpected chunk count")
    verified_chunks = []
    for k, (ref, chunk_indices) in enumerate(zip(refs, expected_chunks)):
        chunk_rows = sum(settings_count[batch[i].test] for i in chunk_indices)
        if (not isinstance(ref, dict) or ref.get("chunk_index") != k
                or ref.get("case_count") != len(chunk_indices) or ref.get("row_count") != chunk_rows
                or ref.get("case_indices_sha256") != indices_digest(chunk_indices)):
            raise ValueError(f"Shard {shard_index} chunk ref {k} mismatch")
        counts_pin = _verify_pin(ref.get("counts"), expected_suffix=f"shards/s{shard_index:02d}/c{k:04d}.counts.json")
        jsonl_pin = _verify_pin(ref.get("jsonl"), expected_suffix=f"c{k:04d}.jsonl",
                                required_substring=f"shards/s{shard_index:02d}/attempts/")
        raw_counts = store.read_pinned(counts_pin["object"], generation=counts_pin["generation"],
                                       sha256=counts_pin["sha256"], size=counts_pin["bytes"])
        chunk_doc = json.loads(raw_counts.decode("utf-8"))
        _verify_chunk_doc(chunk_doc, binding=binding, shard_index=shard_index, chunk_index=k,
                          chunk_count=len(expected_chunks), chunk_indices=chunk_indices,
                          expected_rows=chunk_rows, store=store, check_jsonl=check_jsonl)
        if chunk_doc["jsonl"] != jsonl_pin:
            raise ValueError(f"Shard {shard_index} chunk {k} JSONL pin disagrees with done receipt")
        verified_chunks.append((ref, chunk_doc, chunk_indices))
    return verified_chunks


def dry_run(plan):
    bin_multiplier = len(cases.design_bins(plan.design)) if cases.is_per_bin_design(plan.design) else 1
    trials = {
        test: sum(cases.cohort_size(plan.design, test, cohort) for cohort in cases.COHORTS[test]) * bin_multiplier
        for test in contract.PLANS
    }
    trials["KA_per_survey"] = trials.pop("KA")
    return dict(mode="dry-run", approval=plan.approval, plan_sha256=plan.sha256, design=plan.design,
                targets=contract.TARGETS, cases_per_setting=trials,
                settings_per_test={test: sum(1 for _ in plan.settings(test)) for test in contract.PLANS},
                background_sources=plan.design["cases_per_cohort"] * bin_multiplier,
                archival_matcher_available=evaluate.Archival().match is not None,
                writes_outputs=False, reads_calibration_data=False)


def output_row(case, label, staged, background, prepared, outcome, k024):
    _, marked, _, depths = prepared
    status, reason, details = outcome
    source = staged.sources[case.sid]
    lineage = sorted({(row["esa_file"], row["esa_file_md5"]) for row in marked})
    eb = staged.ephemerides.get(case.sid, {})
    spurious = staged.spurious.get(case.sid, {})
    result = dict(case_id=case.id, setting=label, plan=case.test, cohort=case.cohort,
                  survey=case.survey, source_id=str(case.sid), g_mag=case.mag, time_scale="BJD(TCB) - 2455197.5",
                  center_gaia=case.center, marked_transit_ids=[str(tid) for tid in case.marks],
                  marked_times_gaia=[row["g_time"] for row in marked], duration_days=case.duration,
                  survey_center_gaia=case.survey_center,
                  design_depth=case.depth, measured_g_depth=depths["g_event_depth"],
                  measured_g_depth_error=depths["g_event_depth_error"],
                  af_ccds=[i + 1 for i in case.ccds],
                  synchronized_sources=[str(background.ids[i]) for _, i in case.sync],
                  literature_reference=case.reference,
                  truth_catalogue=case.truth_catalogue, truth_type=case.truth_type,
                  gaia_origin="esa_md5_bulk_bucket_copy", photometry_files=[dict(path=k, md5=m) for k, m in lineage],
                  gaia_source_file=source["esa_file"], esa_ephemeris_file=eb.get("esa_file"),
                  dpac_sig24=spurious.get("phot_g_scanangle_sig24"),
                  result=status, reason=reason, details=details, k024=k024)
    if case.test == "KA":
        result = literature_truth.annotate_ka_output_row(result, staged.literature.get(case.sid))
    return evaluate.json_safe(result)


def ke_depth_calibration(batch, staged, background, records):
    evidence = {}
    controls = []
    for case in batch:
        if case.test != "KE" or case.cohort != cases.DEPTH or not in_design_range(case.mag):
            continue
        _, observed, _, depths = cases.photometry(case, staged, background.gaps)
        prediction = evaluate.phase(case, staged, observed, depths)
        evidence[case.id] = (prediction["prediction_status"], prediction["prediction_reason"], prediction)
        controls.append(dict(source_id=case.sid, event_id=case.id, sign="dip", phot_g_mean_mag=case.mag,
                             eb_depth_excess_sigma=prediction.get("eb_depth_excess_sigma"), **{
                                 key: prediction[key] for key in
                                 ("prediction_status", "ephemeris_rows", "n_distinct_scans")
                             }))
    report = novelty_dr4.ke_depth_report(controls, staged.excluded)
    if "candidates.parquet" in records:
        report["inputs_sha256"] = {"candidate_roster": records["candidates.parquet"]["sha256"]}
    return report, evidence


def receipt_rate(hits, total, *, wilson=metrics.wilson):
    return dict(hits=hits, total=total, rate=hits / total if total else None, wilson_95=wilson(hits, total))


def ka_rates(report, wilson):
    rates = report["metrics"]
    positive = rates["recovery"]
    negative, null = (rates[key] for key in ("artefact_pass", "null_false_flag"))
    return {
        "false_match": receipt_rate(negative["count"] + null["count"], negative["total"] + null["total"],
                                    wilson=wilson),
        "recovery": receipt_rate(positive["count"], positive["total"], wilson=wilson),
    }


def production_receipts(plan, summary, evaluators):
    if not plan.approval:
        return {}
    require_g_edges(plan.design)
    tests = summary["tests"]
    # Only the published ESA comparison can decide Test 1B.
    photometry = {}
    k1 = tests["K1"]["recommended_setting"]
    if plan.k1_published_enabled:
        comparison = summary["k1_published"]
        if comparison["status"] in ("PASS", "FAIL"):
            require_g_edges(comparison)
        if (comparison.get("minimum_matched_met") is True
                and comparison.get("proposal_sha256") == plan.k1_proposal_sha256
                and comparison.get("proposed_choices") == list(K1_PROPOSED_CHOICES)):
            if comparison["status"] == "PASS" and comparison.get("passed") is True and k1 is not None:
                photometry.update(dpac_reproduced=True, k1=asdict(evaluators[k1].k1_thresholds))
            elif comparison["status"] == "FAIL" and comparison.get("passed") is False:
                photometry.update(dpac_reproduced=False, k1=None)
        if "dpac_reproduced" in photometry:
            photometry.update(proposal_sha256=comparison["proposal_sha256"],
                              proposed_choices=comparison["proposed_choices"])
    if "magnitude_coverage_policy" in summary:
        coverage = photometry["g_coverage"] = {
            test: summary["literature_g_coverage"][test]["covered_max_g"] if tests[test]["recommended_setting"]
            else None for test in literature_truth.G_TESTS
        }
        if coverage["K6"] is not None:
            k6 = tests["K6"]["recommended_setting"]
            photometry["bprp_pass_sigma"] = evaluators[k6].config.BPRP_PASS_SIGMA
        if coverage["K5"] is not None:
            k5 = tests["K5"]["recommended_setting"]
            report = tests["K5"]["configurations"][k5]
            photometry["k5"] = stamp_g_edges(dict(calibration="K5", max_g=plan.design["g_edges"][-1],
                                                  settings=asdict(evaluators[k5].rules.configured_af_rule()),
                                                  outcome_counts=report["outcomes"]))
            artefact_tests.k5_receipt_rule(evaluate.json_safe(photometry["k5"]), max_g=plan.design["g_edges"][-1])
    elif photometry:
        # A K1 verdict alone does not establish magnitude coverage for any test.
        photometry["g_coverage"] = dict.fromkeys(literature_truth.G_TESTS)
    receipts = {"artefact_thresholds.json": stamp_g_edges(photometry)} if photometry else {}
    if photometry and cases.is_per_bin_design(plan.design):
        calibrated_bins = {}
        pooled_failed = []
        for test in ("K1", "K4", "K5", "K6"):
            entry = tests.get(test) or {}
            cfgs = entry.get("configurations") or {}
            label = entry.get("recommended_setting")
            active = (
                (photometry.get("dpac_reproduced") is True and label is not None)
                if test == "K1"
                else (photometry.get("g_coverage", {}).get(test) is not None and label is not None)
            )
            if active and label in cfgs and "calibrated_bins" in cfgs[label]:
                calibrated_bins[test] = sorted(int(b) for b in cfgs[label]["calibrated_bins"])
            else:
                calibrated_bins[test] = []
            if label is None and cfgs:
                if test == "K1" and (summary.get("k1_published") or {}).get("status") == "NOT_RUN":
                    continue
                if all(
                    isinstance(cfg.get("pooled"), dict)
                    and cfg["pooled"].get("target_checks", {}).get("case_counts") is True
                    and cfg["pooled"].get("targets_met") is False
                    for cfg in cfgs.values()
                ):
                    pooled_failed.append(test)
        per_bin_receipt = {"calibrated_bins": calibrated_bins, "pooled_failed_tests": pooled_failed}
        k1_pub = summary.get("k1_published")
        if isinstance(k1_pub, dict):
            matched = k1_pub.get("aggregate_matched")
            if type(matched) is not int and isinstance(k1_pub.get("counts"), dict):
                matched = k1_pub["counts"].get("matched")
            if type(matched) is int:
                per_bin_receipt["k1_matched_count"] = matched
        receipts["per_bin.json"] = per_bin_receipt

    for survey in plan.design["surveys"]:
        if inputs.ka_reason(survey) is not None:
            continue
        result = tests[f"KA/{survey}"]
        if (label := result["recommended_setting"]) is None:
            continue
        evaluator = evaluators[label]
        match = evaluator.archival.match
        rule = evaluator.archival_rule
        if rule["extinction_curve"] is None:
            continue
        track = ka_track(survey)
        report = result["configurations"][label]
        floor_not_testable = sum(report["comparison_floor_not_testable_by_cohort"].values())
        peer_inputs = result.get("comparison_inputs")
        if floor_not_testable or peer_inputs is None or peer_inputs["comparison_crosswalk_sha256"] is None:
            continue
        rates = ka_rates(report, match.wilson)
        record = dict(calibration="KA", survey=survey, settings_sha256=match.settings_digest(rule),
                      required_track=track, comparison_floor_not_testable=floor_not_testable, comparison_inputs=peer_inputs,
                      **{track: rates}, **rates)
        if "ka_area" in result:
            record["ka_area"] = result["ka_area"]
        record = stamp_g_edges(record)
        if not match.ka_passed(dict(rule, ka_passes={survey: record}), survey):
            raise ValueError(f"Qualifying KA {survey} receipt did not pass the production gate")
        receipts[f"ka_{survey}.json"] = record
    return receipts


def ka_track(survey):
    return "any_time" if survey in KA_ANY_TIME_ONLY_SURVEYS else "contemporaneous"


def evaluate_cases(plan, staged, records, jsonl, *, archival=None, k1_published=None,
                   coverage_policy=None, literature_pool=None, ke_admitted=None,
                   workers=1, shard_index=None, shard_count=None,
                   chunk_size=DEFAULT_CHUNK_SIZE, checkpoint_store=None,
                   merge_shards=False, attempt_id=None, _worker_state=None):
    edges = require_g_edges(plan.design)
    legacy = dict(status="NOT_COMPUTABLE", reason=evaluate.K1_LEGACY_UNAVAILABLE)
    settings_by_test = {test: list(plan.settings(test)) for test in contract.PLANS}
    settings_count = {test: len(items) for test, items in settings_by_test.items()}
    if _worker_state is not None:
        background, batch, depth_evidence, coverage, coverage_policy, ke_depth_limit, has_reference = _worker_state
        evaluators = {label: evaluate.Evaluator(plan, changes, None, extinction_curve=staged.extinction_curve)
                      for label, changes in plan.settings()}
        evaluators["current"].ke_control_depth(ke_depth_limit, None, diagnostic=True)
    else:
        if any(inputs.ka_reason(survey) is not None for survey in staged.surveys):
            raise ValueError("Staged surveys exceed the configured KA run scope")
        if type(workers) is not int or workers < 1:
            raise ValueError("workers must be a positive integer")
        if type(chunk_size) is not int or chunk_size < 1:
            raise ValueError("chunk_size must be a positive integer")
        if shard_index is not None and merge_shards:
            raise ValueError("Cannot run shard execution and merge in the same call")
        if (shard_index is not None or merge_shards) and (shard_count is None or checkpoint_store is None):
            raise ValueError("Sharded execution and merge require shard_count and checkpoint_store")
        coverage = {}
        batch, background, selection = cases.build(staged, plan.design, coverage_policy=coverage_policy,
                                                   coverage_report=coverage)
        if coverage_policy is None:
            coverage = {test: dict(real_eclipse_cohort=literature_truth.g_range(
                c.mag for c in batch if c.test == test and c.cohort == cases.REAL and in_design_range(c.mag)))
                        for test in literature_truth.G_TESTS}
        if literature_pool is not None:
            for test, extent in coverage.items():
                extent["literature_pool"] = literature_pool[test]["literature_pool"]
        evaluators = {label: evaluate.Evaluator(plan, changes, archival, extinction_curve=staged.extinction_curve)
                      for label, changes in plan.settings()}
        ke_depth, depth_evidence = ke_depth_calibration(batch, staged, background, records)
        ke_profile = cases.g_profile(staged, plan.design)
        kept = coverage.get("KE", {}).get("retained_g_bins", sorted(ke_profile))
        ke_profile = {k: ke_profile[k] for k in kept}
        enrollment = None
        ke_unavailable = None
        if ke_admitted is not None:
            try:
                ke_inputs.require_integrated(ke_admitted)
                enrollment = ke_inputs.enrollment(
                    ((c.cohort, c.sid, c.marks[0], c.mag) for c in batch if c.test == "KE" and len(c.marks) == 1),
                    ke_profile, {c: cases.cohort_size(plan.design, "KE", c) for c in cases.COHORTS["KE"]}, staged.excluded,
                    design=plan.design)
            except ke_inputs.KEUnavailable as exc:
                ke_unavailable = exc.report()
        evaluators["current"].ke_control_depth(ke_depth["limit_sigma"], ke_admitted, diagnostic=ke_admitted is None)
        ke_depth_limit = ke_depth["limit_sigma"]
        if ke_admitted is not None and enrollment is None:
            evaluators["current"].ke_control_depth(None, ke_admitted, diagnostic=False)
            ke_depth_limit = None
        bins = cases.design_bins(plan.design)
        per_bin_design = cases.is_per_bin_design(plan.design)
        if not plan.k1_published_enabled or k1_published is None:
            k1_published = evaluate.k1_not_run(plan)
        elif k1_published["status"] != "NOT_RUN":
            require_g_edges(k1_published)
        has_reference = any(
            inputs.finite(row.get("dpac_k024_flux"))
            for case in batch if case.test == "K1" and case.cohort == cases.ARTEFACT
            for row in staged.lightcurves[case.sid]
        )
        code_sha = os.environ.get("WORK_CODE_SHA")

    def _score_case(case_idx):
        case = batch[case_idx]
        if case.sid in staged.excluded:
            raise ValueError("A candidate attempted to reach evaluation")
        if coverage_policy is not None and case.test in coverage:
            limit = coverage[case.test]["covered_max_g"]
            coverage_outcome = artefact_tests.g_coverage_outcome(
                {case.test: limit}, case.test, case.mag, g_edges=edges)
        else:
            coverage_outcome = design_range_outcome(case.mag)
        fixed_diagnostic = case.test in ("K4", "K6")
        if coverage_outcome is not None and not fixed_diagnostic:
            marks = set(case.marks)
            marked = [row for row in staged.lightcurves[case.sid] if row["transit_id"] in marks]
            prepared = (None, marked, None, {"g_event_depth": None, "g_event_depth_error": None})
        else:
            prepared = cases.photometry(case, staged, background.gaps)
        fits, af_cache = {}, {}
        lines, stats = [], []
        case_bin = g_bin(edges, case.mag) if coverage_outcome is None else None
        for label, _ in settings_by_test[case.test]:
            if coverage_outcome is not None:
                # Retain fixed-rule flags as diagnostics, never as scored cases.
                result = coverage_outcome
                if fixed_diagnostic:
                    result = artefact_tests.apply_g_coverage(
                        evaluators[label]._evaluate_unrestricted(case, staged, background, prepared), coverage_outcome)
                stats.append(("outside_fail" if result[0] == config.FAILED else "outside", label))
                row = output_row(case, label, staged, background, prepared, result, None)
                lines.append(json.dumps(row, sort_keys=True, allow_nan=False) + "\n")
                continue
            evaluator = evaluators[label]
            check, diag_pair = None, None
            if case.test == "K1" and case.cohort == cases.ARTEFACT:
                check, diag_pair = legacy, ()
                if has_reference:
                    floor = evaluator.k1_thresholds.min_baseline
                    if floor not in fits:
                        fits[floor] = evaluate.k024_reference_diagnostic(
                            staged.lightcurves[case.sid], plan.design["k1_max_relative_rmse"], min_baseline=floor)
                    diagnostic = fits[floor]
                    check = dict(legacy, staged_reference_diagnostic=diagnostic)
                    diag_pair = (int(diagnostic["reference_present"]), int(diagnostic["ok"]))
            result = (depth_evidence[case.id] if case.id in depth_evidence
                      else evaluator.evaluate(case, staged, background, prepared, af_cache=af_cache))
            pred_status = result[2]["prediction_status"] if case.test == "KE" else None
            missing_floor = (result[2]["comparison_floor_not_testable"]
                             if case.test == "KA" and result[2].get("comparison_floor_unavailable") else 0)
            stats.append(("scored", label, result[0], diag_pair, pred_status, missing_floor))
            row = output_row(case, label, staged, background, prepared, result, check)
            lines.append(json.dumps(row, sort_keys=True, allow_nan=False) + "\n")
        return case_idx, coverage_outcome is None, case_bin, "".join(lines), stats

    if _worker_state is not None:
        return _score_case
    worker_state = (None if archival is not None else
                    (plan, staged, background, batch, depth_evidence, coverage, coverage_policy,
                     ke_depth_limit, has_reference))

    if shard_index is not None:
        shards, _ = assign_shards(batch, plan, shard_count)
        if type(shard_index) is not int or not 0 <= shard_index < shard_count:
            raise ValueError("shard_index is outside shard_count")
        my_indices = shards[shard_index]
        binding = shard_binding(plan, batch, shard_count=shard_count, chunk_size=chunk_size, code_sha=code_sha)
        shard_dir = f"shards/s{shard_index:02d}"
        done_rel = f"{shard_dir}/done.json"
        existing_done = checkpoint_store.read_existing(done_rel)
        if existing_done is not None:
            done_doc = json.loads(existing_done[0].decode("utf-8"))
            _verify_done_doc(done_doc, binding=binding, shard_index=shard_index, shard_indices=my_indices,
                             chunk_size=chunk_size, settings_count=settings_count, batch=batch,
                             store=checkpoint_store, check_jsonl=True)
            return done_doc
        attempt = uuid4().hex if attempt_id is None else attempt_id
        if not isinstance(attempt, str) or not ATTEMPT_RE.fullmatch(attempt):
            raise ValueError("Invalid shard attempt_id")
        chunks = [my_indices[k:k + chunk_size] for k in range(0, len(my_indices), chunk_size)]
        chunk_refs, pending = [None] * len(chunks), []
        for k, chunk_indices in enumerate(chunks):
            counts_rel = f"{shard_dir}/c{k:04d}.counts.json"
            expected_rows = sum(settings_count[batch[i].test] for i in chunk_indices)
            existing_counts = checkpoint_store.read_existing(counts_rel)
            if existing_counts is not None:
                raw_counts, counts_pin = existing_counts
                chunk_doc = json.loads(raw_counts.decode("utf-8"))
                _verify_chunk_doc(chunk_doc, binding=binding, shard_index=shard_index, chunk_index=k,
                                  chunk_count=len(chunks), chunk_indices=chunk_indices,
                                  expected_rows=expected_rows, store=checkpoint_store, check_jsonl=True)
                chunk_refs[k] = dict(chunk_index=k, case_count=len(chunk_indices), row_count=expected_rows,
                                     case_indices_sha256=indices_digest(chunk_indices),
                                     counts=counts_pin, jsonl=chunk_doc["jsonl"])
            else:
                pending.append((k, chunk_indices, expected_rows, counts_rel))
        if pending:
            with _scoring_pool(worker_state, workers) as pool:
                for k, chunk_indices, expected_rows, counts_rel in pending:
                    scored = _score_indices(chunk_indices, _score_case, workers, pool)
                    chunk_tally = _new_tally()
                    parts = []
                    for idx, enrolled, c_bin, text, stats in scored:
                        parts.append(text)
                        _accumulate_case(chunk_tally, batch[idx], idx, enrolled, c_bin, stats)
                    jsonl_bytes = "".join(parts).encode("utf-8")
                    jsonl_rel = f"{shard_dir}/attempts/{attempt}/c{k:04d}.jsonl"
                    jsonl_pin = checkpoint_store.create_bytes(jsonl_rel, jsonl_bytes)
                    chunk_doc = dict(
                        version=1, binding=binding, shard_index=shard_index, chunk_index=k,
                        chunk_count=len(chunks), case_count=len(chunk_indices), row_count=expected_rows,
                        case_indices_sha256=indices_digest(chunk_indices), jsonl=jsonl_pin,
                        counts=_serialize_tally(chunk_tally),
                    )
                    try:
                        counts_pin = checkpoint_store.create_bytes(counts_rel, _canon_json_bytes(chunk_doc))
                    except FileExistsError:
                        existing_counts = checkpoint_store.read_existing(counts_rel)
                        if existing_counts is None:
                            raise
                        raw_counts, counts_pin = existing_counts
                        chunk_doc = json.loads(raw_counts.decode("utf-8"))
                        _verify_chunk_doc(chunk_doc, binding=binding, shard_index=shard_index, chunk_index=k,
                                          chunk_count=len(chunks), chunk_indices=chunk_indices,
                                          expected_rows=expected_rows, store=checkpoint_store, check_jsonl=True)
                        jsonl_pin = chunk_doc["jsonl"]
                    chunk_refs[k] = dict(chunk_index=k, case_count=len(chunk_indices), row_count=expected_rows,
                                         case_indices_sha256=indices_digest(chunk_indices),
                                         counts=counts_pin, jsonl=jsonl_pin)
        done_doc = dict(
            version=1, status="COMPLETE", binding=binding, shard_index=shard_index,
            case_count=len(my_indices), row_count=sum(r["row_count"] for r in chunk_refs),
            case_indices_sha256=indices_digest(my_indices), chunks=chunk_refs,
        )
        try:
            checkpoint_store.create_bytes(done_rel, _canon_json_bytes(done_doc))
        except FileExistsError:
            existing_done = checkpoint_store.read_existing(done_rel)
            if existing_done is None:
                raise
            done_doc = json.loads(existing_done[0].decode("utf-8"))
            _verify_done_doc(done_doc, binding=binding, shard_index=shard_index, shard_indices=my_indices,
                             chunk_size=chunk_size, settings_count=settings_count, batch=batch,
                             store=checkpoint_store, check_jsonl=True)
        return done_doc

    tally = _new_tally()
    enrolled_by_key = defaultdict(list)
    rows = 0
    if merge_shards:
        shards, owners = assign_shards(batch, plan, shard_count)
        binding = shard_binding(plan, batch, shard_count=shard_count, chunk_size=chunk_size, code_sha=code_sha)
        verified_by_shard = []
        for s in range(shard_count):
            existing_done = checkpoint_store.read_existing(f"shards/s{s:02d}/done.json")
            if existing_done is None:
                raise ValueError(f"Missing completion receipt for shard {s}")
            done_doc = json.loads(existing_done[0].decode("utf-8"))
            verified = _verify_done_doc(done_doc, binding=binding, shard_index=s, shard_indices=shards[s],
                                        chunk_size=chunk_size, settings_count=settings_count, batch=batch,
                                        store=checkpoint_store, check_jsonl=False)
            for ref, chunk_doc, chunk_indices in verified:
                _merge_serialized_tally(tally, chunk_doc["counts"], chunk_indices, ref["row_count"])
            verified_by_shard.append(verified)

        def _shard_case_stream(s):
            for ref, _, chunk_indices in verified_by_shard[s]:
                jpin = ref["jsonl"]
                raw = checkpoint_store.read_pinned(jpin["object"], generation=jpin["generation"],
                                                   sha256=jpin["sha256"], size=jpin["bytes"])
                lines = raw.decode("utf-8").splitlines(keepends=True)
                if len(lines) != ref["row_count"]:
                    raise ValueError(f"Shard {s} chunk {ref['chunk_index']} JSONL line count mismatch")
                pos = 0
                for c_idx in chunk_indices:
                    n_rows = settings_count[batch[c_idx].test]
                    case_lines = lines[pos:pos + n_rows]
                    pos += n_rows
                    marker = f'"case_id": "{batch[c_idx].id}"'
                    if len(case_lines) != n_rows or any(marker not in ln or not ln.endswith("\n") for ln in case_lines):
                        raise ValueError(f"Shard {s} chunk {ref['chunk_index']} line ordering mismatch for {batch[c_idx].id}")
                    yield c_idx, case_lines
                if pos != len(lines):
                    raise ValueError(f"Shard {s} chunk {ref['chunk_index']} trailing JSONL lines")

        streams = [_shard_case_stream(s) for s in range(shard_count)]
        for case_idx, _ in enumerate(batch):
            got_idx, case_lines = next(streams[owners[case_idx]])
            if got_idx != case_idx:
                raise ValueError(f"Merged case order mismatch: expected {case_idx}, got {got_idx}")
            for line in case_lines:
                jsonl.write(line)
            rows += len(case_lines)
        for s, stream in enumerate(streams):
            if next(stream, None) is not None:
                raise ValueError(f"Shard {s} yielded unexpected extra cases during merge")
        enrolled_set = set(tally["enrolled_case_indices"])
        for case_idx, case in enumerate(batch):
            if case_idx in enrolled_set:
                for label, _ in settings_by_test[case.test]:
                    enrolled_by_key[label, case.test, case.survey].append(case)
    else:
        with _scoring_pool(worker_state, workers) as pool:
            for start in range(0, len(batch), chunk_size):
                chunk_indices = list(range(start, min(len(batch), start + chunk_size)))
                for idx, enrolled, c_bin, text, stats in _score_indices(chunk_indices, _score_case, workers, pool):
                    case = batch[idx]
                    jsonl.write(text)
                    rows += len(stats)
                    _accumulate_case(tally, case, idx, enrolled, c_bin, stats)
                    if enrolled:
                        for label, _ in settings_by_test[case.test]:
                            enrolled_by_key[label, case.test, case.survey].append(case)

    counts = tally["counts"]
    counts_by_bin = tally["counts_by_bin"]
    phase = tally["phase"]
    phase_by_bin = tally["phase_by_bin"]
    missing_floors = tally["missing_floors"]
    k024 = tally["k024"]
    reference_diagnostic = tally["reference_diagnostic"]
    outside = tally["outside"]
    outside_fixed_failures = tally["outside_fixed_failures"]
    reference = {label: dict(legacy, expected=k024[label], checked=0, passed=0, ok=False)
                 for label, _ in plan.settings("K1")}
    phase_rates = ke_inputs.phase_rates(phase, wilson=novelty_dr4.novelty.wilson)
    phase_passed = novelty_dr4.ke_phase_rates_passed(phase_rates)
    source_magnitudes = {sid: row["phot_g_mean_mag"] for sid, row in staged.sources.items()}
    ke_phase_passed_by_bin = {
        b: novelty_dr4.ke_phase_rates_passed(
            ke_inputs.phase_rates(phase_by_bin[b], wilson=novelty_dr4.novelty.wilson))
        for b in bins
    }
    depth_ready_by_bin = {
        b: ke_depth["limit_sigma"] is not None and counts_by_bin["current", "KE", None][b][cases.DEPTH].total() > 0
        for b in bins
    }
    summary = {}
    for test in contract.PLANS:
        for survey in (plan.design["surveys"] if test == "KA" else (None,)):
            if survey is not None and survey not in staged.surveys:
                summary[f"KA/{survey}"] = dict(
                    status="NOT_RUN", reason=inputs.ka_reason(survey)
                    or "No complete staged KA inputs for this survey.",
                    configurations={}, recommended_setting=None, required_track=ka_track(survey))
                continue
            reports = {}
            track = ka_track(survey) if survey is not None else None
            for label, _ in plan.settings(test):
                counts_for_cohort = {cohort: counts[label, test, survey, cohort] for cohort in cases.COHORTS[test]}
                if per_bin_design:
                    expected_quotas = {
                        cohort: cases.cohort_quotas(plan.design, None, test, cohort)
                        for cohort in cases.COHORTS[test]
                    }
                    per_bin = metrics.per_bin_group_report(
                        test, counts_by_bin[label, test, survey], expected_quotas=expected_quotas,
                        enrolled_cases=enrolled_by_key[label, test, survey],
                        source_magnitudes=source_magnitudes, excluded=staged.excluded,
                        # D12 = (a) strict hand-off (r403 L2): per_bin_group_report already demotes
                        # on pooled["targets_met"] == False; pre-F5 baseline clamping is handed off
                        # to cat1/calibration/demote.py (demote_only S1 min(pre_f5, per_bin)).
                        pre_f5_passed=True, k1_published=k1_published,
                        depth_ready_by_bin=depth_ready_by_bin if test == "KE" else None,
                        ke_phase_passed_by_bin=ke_phase_passed_by_bin if test == "KE" else None,
                        ka_track=track, g_edges=edges,
                    )
                    pooled = per_bin["pooled"]
                    checks = dict(pooled["target_checks"])
                    # Owner decision D12b = (a) (2026-12-09): isolate per bin only count shortfalls
                    # (case_count_mismatch, membership_count_mismatch); any membership-integrity
                    # failure in any bin forces pooled case_counts False and demotes all bins.
                    # D12 = (a) strict remains unchanged (pooled never grants a pass; pooled rate failure demotes all).
                    calibrated = list(per_bin["calibrated_bins"])
                    if test == "KE":
                        exact_bins = ([b for b, ok in per_bin["case_counts_by_bin"].items() if ok]
                                      if checks.get("case_counts") else [])
                        exact_phase = defaultdict(Counter)
                        for b in exact_bins:
                            for cohort, tally in phase_by_bin[b].items():
                                exact_phase[cohort].update(tally)
                        exact_phase_passed = bool(exact_bins) and novelty_dr4.ke_phase_rates_passed(
                            ke_inputs.phase_rates(exact_phase, wilson=novelty_dr4.novelty.wilson))
                        if not exact_phase_passed:
                            checks["single_scan_phase"] = False
                            calibrated = []
                    checks["per_bin_calibrated"] = bool(calibrated)
                    qualifies = all(checks.values())
                    wording = pooled["wording"]
                    if test == "KA" and not qualifies:
                        wording = "consistent with"
                    elif test == "KE" and not qualifies:
                        wording = "phase consistent"
                    reports[label] = dict(
                        pooled,
                        target_checks=checks,
                        targets_met=qualifies,
                        counts_for_tier_a=qualifies and metrics.GAIA_TEST_NUMBER.get(test) in config.TIER_A_TESTS,
                        wording=wording,
                        by_bin=per_bin["by_bin"],
                        case_counts_by_bin=per_bin["case_counts_by_bin"],
                        per_bin_calibrated_bins=list(per_bin["per_bin_calibrated_bins"]),
                        calibrated_bins=calibrated,
                        pre_f5_clamped=per_bin["pre_f5_clamped"],
                        pooled=pooled,
                    )
                else:
                    minimum = {cohort: cases.cohort_size(plan.design, test, cohort) for cohort in counts_for_cohort}
                    reports[label] = metrics.group_report(
                        test, counts_for_cohort, minimum=minimum, k1_published=k1_published,
                        depth_ready=ke_depth["limit_sigma"] is not None, ke_phase_passed=phase_passed,
                        ka_track=track)
                if test in coverage and coverage_policy is not None:
                    reports[label]["not_calibrated"] = dict(outside[label, test])
                    if test in ("K4", "K6"):
                        reports[label]["outside_coverage_fixed_rule_failures"] = dict(outside_fixed_failures[label, test])
                if test == "KA":
                    missing = {cohort: missing_floors[label, survey, cohort] for cohort in counts_for_cohort}
                    report = reports[label]
                    report["comparison_floor_not_testable_by_cohort"] = missing
                    # PROPOSED receipt guard. Keep the frozen enrolled denominators and point targets.
                    report["target_checks"]["comparison_floor_cases_testable"] = not any(missing.values())
                    comparison = staged.surveys[survey].comparison_inputs
                    if survey == "ztf":
                        report["target_checks"]["comparison_crosswalk_pinned"] = bool(
                            comparison and comparison.get("comparison_crosswalk_sha256"))
                    if not all(report["target_checks"].values()):
                        report.update(targets_met=False, wording="consistent with")
                        if per_bin_design:
                            report["calibrated_bins"] = []
                            report["counts_for_tier_a"] = False
            entry = summary[test if survey is None else f"{test}/{survey}"] = dict(
                configurations=reports, recommended_setting=metrics.recommendation(reports),
                **({"required_track": ka_track(survey)} if survey is not None else {}))
            if test == "K1":
                entry["status"] = k1_published["status"]
                entry["reason"] = k1_published.get("reason")
            if test in coverage:
                entry["gaia_g_coverage"] = coverage[test]
                if coverage[test].get("status") == config.NOT_CALIBRATED:
                    entry.update(status=config.NOT_CALIBRATED,
                                 reason="No complete magnitude-matched real-eclipse cohort.")
            if survey in KA_ANY_TIME_ONLY_SURVEYS:
                entry["real_eclipse_cohort"] = selection[f"KA/{survey}/{cases.REAL}"]
            if survey is not None and (area := staged.surveys[survey].ka_area) is not None:
                entry["ka_area"] = area
            if survey == "ztf":
                entry["comparison_inputs"] = staged.surveys[survey].comparison_inputs
                reasons = inputs.ka_floor_summary(
                    (row for group in staged.surveys[survey].coverage.values() for row in group),
                    comparison=entry["comparison_inputs"])
                entry["not_testable_floor_reasons_by_band"] = reasons
                entry["rows_without_floor_by_band"] = {
                    band: sum(tally.values()) for band, tally in reasons.items()}
                ka_ztf_truth_counts = Counter(
                    literature_truth.truth_metadata(staged.literature[c.sid])["truth_catalogue"]
                    if c.truth_catalogue is None else c.truth_catalogue
                    for c in batch
                    if c.test == "KA" and c.survey == "ztf" and c.cohort in (cases.REAL, cases.DEPTH)
                )
                entry["ka_ztf_dependence_disclosure"] = literature_truth.ka_ztf_dependence_disclosure(
                    {cat: ka_ztf_truth_counts.get(cat, 0) for cat in literature_truth.PRODUCTION_CATALOGUES_D11B}
                )
    result = stamp_g_edges(dict(format_version=3, mode="calibration", code_sha=os.environ.get("WORK_CODE_SHA"),
                written_utc=datetime.now(timezone.utc).isoformat(), numpy_version=np.__version__,
                approval=plan.approval, plan_sha256=plan.sha256, design=plan.design, inputs=records,
                targets=contract.TARGETS, time_scale="BJD(TCB) - 2455197.5",
                control_g_bin_counts=staged.control_g, excluded_candidate_count=(
                    staged.candidate_count if staged.candidate_count is not None else len(staged.excluded)),
                excluded_campaign_count=len(staged.campaign_ids), selection=selection, k024_validation=reference,
                k1_published=k1_published, ke_depth=ke_depth, ke_single_scan_phase=phase_rates,
                ke_profile=ke_profile, ke_enrollment=enrollment, ke_admission=ke_unavailable,
                thresholds={label: evaluator.thresholds for label, evaluator in evaluators.items()},
                case_count=len(batch), row_count=rows, tests=summary))
    if has_reference:
        result["k024_reference_diagnostic"] = {
            label: dict(tally, ok=tally["expected"] > 0 and tally["expected"] == tally["passed"])
            for label, tally in reference_diagnostic.items()
        }
    result["literature_g_coverage"] = coverage
    if coverage_policy is not None:
        result["magnitude_coverage_policy"] = coverage_policy
    result["production_receipts"] = evaluate.json_safe(production_receipts(plan, result, evaluators))
    reproduced = result["production_receipts"].get("artefact_thresholds.json", {}).get("dpac_reproduced")
    result["test_1b"] = {True: "PASSED", False: "DROPPED"}.get(reproduced, "PENDING")
    return result


def approval_manifest(plan, root, *, require_complete):
    manifest_path = root / inputs.MANIFEST
    digest = inputs.digest(manifest_path)
    if plan.design["input_manifest_sha256"] is None:
        plan = replace(plan, design=dict(plan.design, input_manifest_sha256=digest))
    return digest, inputs.manifest(manifest_path, plan, require_complete=require_complete)


def check_package_for_approval(plan, root):
    """Check a local package before the owner pins it. This does not grant approval."""
    digest, records = approval_manifest(plan, root, require_complete=True)
    inputs.verify_complete_literature(root, records, g_edges=plan.design["g_edges"])
    return digest


def report_approval_literature(plan, root, *, check_passed):
    name = "literature.parquet"
    status, source = "INCOMPLETE", None
    try:
        if not check_passed:
            # Inspect rejected packages too, but never report unpinned audit metadata.
            _, records = approval_manifest(plan, root, require_complete=False)
            inputs.verify_files(root, {name: records[name]})
        audit, schema_names = inputs.literature_audit_and_schema(root / name)
        _, audited_status = inputs.literature_completeness(audit, schema_names=schema_names)
        source = literature_truth.reported_kepler_source(audit)
        if audited_status in (inputs.KEPLER_PRESENCE_ONLY, inputs.PARTIAL) or (
                check_passed and audited_status == inputs.COMPLETE):
            status = audited_status
    except (OSError, ValueError):
        if check_passed:
            raise
        # The caller still reports the original gate error.
    print(f"Literature package classification: {status}")
    print(f"Kepler source: {source['label'] if source is not None else 'not reported'}")
    if source is not None and source["mode"] == literature_truth.KIRK2016:
        print(f"Kepler missing flags: {', '.join(source['missing_flags'])}")
        for limitation in source["limitations"]:
            print(f"Kepler limitation: {limitation}")


def execute_shard(plan, root, *, shard_index, shard_count, checkpoint_store,
                  workers=1, chunk_size=DEFAULT_CHUNK_SIZE, attempt_id=None):
    if plan != contract.read_plan(contract.PLAN_PATH, require_approval=True):
        raise ValueError("Calibration plan changed after the approval check")
    records = inputs.manifest(root / inputs.MANIFEST, plan, require_complete=True)
    literature = "literature.parquet"
    inputs.verify_files(root, {literature: records[literature]})
    coverage_policy, literature_pool = literature_truth.approved_coverage(
        root / literature, g_edges=plan.design["g_edges"])
    ke_admitted = ke_inputs.admit_ke(root / inputs.MANIFEST, ke_inputs.integrated_paths(root), "integrated")
    staged = inputs.load(root, plan, records)
    return evaluate_cases(plan, staged, records, None, coverage_policy=coverage_policy,
                          literature_pool=literature_pool, ke_admitted=ke_admitted,
                          workers=workers, shard_index=shard_index, shard_count=shard_count,
                          chunk_size=chunk_size, checkpoint_store=checkpoint_store, attempt_id=attempt_id)


def execute(plan, root, out, *, workers=1, shard_count=None, chunk_size=DEFAULT_CHUNK_SIZE,
            checkpoint_store=None, merge_shards=False):
    if plan != contract.read_plan(contract.PLAN_PATH, require_approval=True):
        raise ValueError("Calibration plan changed after the approval check")
    if out.exists() or out.is_symlink():
        raise ValueError("Output directory already exists")
    records = inputs.manifest(root / inputs.MANIFEST, plan, require_complete=True)
    literature = "literature.parquet"
    inputs.verify_files(root, {literature: records[literature]})
    coverage_policy, literature_pool = literature_truth.approved_coverage(
        root / literature, g_edges=plan.design["g_edges"])
    kepler_source = literature_truth.reported_kepler_source(literature_truth.staged_audit(root / literature))
    ke_admitted = ke_inputs.admit_ke(root / inputs.MANIFEST, ke_inputs.integrated_paths(root), "integrated")
    staged = inputs.load(root, plan, records)
    published = (evaluate.run_k1_published(root, staged.sources, staged.campaign_ids, expected_plan=plan)
                 if plan.k1_published_enabled else None)
    # Publish only complete results. The summary is the completion record.
    with fetch_routed.private_workspace(root, out, prefix="gaia-calibration-output-") as directory:
        work = Path(directory)
        with (work / "cases.jsonl").open("x", encoding="utf-8", newline="\n") as stream:
            summary = evaluate_cases(plan, staged, records, stream, k1_published=published,
                                     coverage_policy=coverage_policy,
                                     literature_pool=literature_pool, ke_admitted=ke_admitted,
                                     workers=workers, shard_count=shard_count, chunk_size=chunk_size,
                                     checkpoint_store=checkpoint_store, merge_shards=merge_shards)
        summary["literature_kepler_source"] = kepler_source
        summary["cases_sha256"] = inputs.digest(work / "cases.jsonl")
        # Finalize after the case bytes exist and the approved source files are rechecked.
        if (summary["ke_enrollment"] is not None and summary["ke_depth"]["limit_sigma"] is not None
                and "inputs_sha256" in summary["ke_depth"]):
            checked = ke_inputs.admit_ke(root / inputs.MANIFEST, ke_inputs.integrated_paths(root), "integrated")
            if checked != ke_admitted:
                raise ValueError("KE inputs changed during integrated scoring")
            chain = ke_inputs.output_chain(checked, {"cases.jsonl": summary["cases_sha256"]},
                                           summary["ke_profile"], summary["ke_enrollment"])
            depth = dict(summary["ke_depth"])
            depth["inputs_sha256"] = depth["inputs_sha256"] | {"depth_controls": summary["cases_sha256"]}
            ke = stamp_g_edges(dict(calibration="KE", phase_limit=novelty_dr4.MAX_PHASE_UNCERTAINTY,
                                    depth=depth, chain=chain,
                                    gaia_sources_sha256=chain["roles"][ke_inputs.CONTROL]["sha256"]))
            phase = summary["ke_single_scan_phase"]
            if (summary["tests"]["KE"]["recommended_setting"] is not None
                    and novelty_dr4.ke_phase_rates_passed(phase)):
                ke["single_scan"] = phase
            summary["production_receipts"]["ke_record.json"] = ke
        coverage_file = stamp_g_edges(dict(literature_sha256=records["literature.parquet"]["sha256"],
                             input_package_manifest_sha256=plan.design["input_manifest_sha256"],
                             cases_sha256=summary["cases_sha256"],
                             magnitude_coverage_policy=coverage_policy,
                             literature_kepler_source=kepler_source,
                             tests=summary["literature_g_coverage"]))
        files = {"literature_coverage.json": coverage_file, **summary["production_receipts"], "summary.json": summary}
        for name, payload in files.items():
            (work / name).write_text(json.dumps(payload, indent=2, allow_nan=False, sort_keys=True) + "\n",
                                    encoding="utf-8")
        from tools.backup_manifest import OutputMembers, publish_output

        publish_output(work, out, members=OutputMembers(required=("cases.jsonl", *files)))
    return summary


_APPROVAL_DATE_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?: [0-9]{2}:[0-9]{2})?")


def _read_regular_input(path, label):
    target = Path(path)
    if target.is_symlink() or not target.is_file():
        raise ValueError(f"{label} must be an existing regular file (not a symlink): {target}")
    return target.read_bytes()


def _validate_approval_date(value):
    if not isinstance(value, str) or _APPROVAL_DATE_RE.fullmatch(value) is None:
        raise ValueError(f"Approval date must be YYYY-MM-DD or YYYY-MM-DD HH:MM, got {value!r}")
    if len(value) == 10:
        date.fromisoformat(value)
    else:
        datetime.strptime(value, "%Y-%m-%d %H:%M")
    return value


def write_detached_approval(receipt_path, per_bin_path, source_path, approval_date, out_path):
    """Hash receipt, per_bin, and recorded approval source file S, validate, and write approval.json create-only."""
    from cat1 import tiers

    ts = _validate_approval_date(approval_date)
    if not str(source_path).strip():
        raise ValueError("Approval source path must not be empty")
    source_bytes = _read_regular_input(source_path, "Approval source file")
    if not source_bytes or not source_bytes.strip():
        raise ValueError(f"Approval source file is empty: {source_path}")
    src_path = Path(source_path)
    repo_root = Path(__file__).resolve().parents[2]
    try:
        src_str = src_path.resolve().relative_to(repo_root).as_posix()
    except ValueError:
        src_str = src_path.name
    receipt_bytes = _read_regular_input(receipt_path, "Calibration receipt")
    per_bin_bytes = _read_regular_input(per_bin_path, "Per-bin receipt")
    receipt_sha = hashlib.sha256(receipt_bytes).hexdigest()
    per_bin_sha = hashlib.sha256(per_bin_bytes).hexdigest()
    source_sha = hashlib.sha256(source_bytes).hexdigest()
    payload = {
        "owner_approval": ts,
        "owner_approval_source": src_str,
        "owner_approval_source_sha256": source_sha,
        "payload_sha256": receipt_sha,
        "per_bin_sha256": per_bin_sha,
    }
    tiers.admit_calibration_receipt(
        receipt_bytes=receipt_bytes, receipt_sha256=receipt_sha,
        per_bin=per_bin_bytes, detached_approval=payload,
    )
    out = Path(out_path)
    if out.exists() or out.is_symlink():
        raise ValueError(f"Refusing to overwrite existing approval file (create-only): {out}")
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("x", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n")
    return payload


def main(argv=None):
    argv_list = list(sys.argv[1:] if argv is None else argv)
    if argv_list and argv_list[0] == "approve":
        ap = argparse.ArgumentParser(
            prog="python -m cat1.calibration approve",
            description="Compute hashes and write a detached calibration approval from a recorded approval source file.",
        )
        ap.add_argument("--receipt", type=Path, required=True, help="path to artefact_thresholds.json")
        ap.add_argument("--per-bin", dest="per_bin", type=Path, required=True, help="path to per_bin.json")
        ap.add_argument("--source", type=Path, required=True, help="path to recorded owner or deputy approval source file")
        ap.add_argument("--date", required=True, help="approval date YYYY-MM-DD or YYYY-MM-DD HH:MM from the source record")
        ap.add_argument("--out", type=Path, required=True, help="new output path for approval.json (create-only)")
        a = ap.parse_args(argv_list[1:])
        try:
            record = write_detached_approval(a.receipt, a.per_bin, a.source, a.date, a.out)
            print(json.dumps(record, indent=2, sort_keys=True))
        except (OSError, ValueError) as exc:
            ap.error(str(exc))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="print the frozen design without reading inputs")
    mode.add_argument("--check-approval", action="store_true", help="check literature completeness before owner approval")
    parser.add_argument("--inputs", type=Path, help="directory containing a frozen staged inputs.json and Parquet")
    parser.add_argument("--out", type=Path, help="new directory in which to write the calibration outputs")
    args = parser.parse_args(argv_list)
    try:
        plan = contract.read_plan(contract.PLAN_PATH, require_approval=not (args.dry_run or args.check_approval))
        if args.dry_run:
            if args.inputs is not None or args.out is not None:
                parser.error("--dry-run does not accept input or output paths")
            print(json.dumps(dry_run(plan), indent=2))
        elif args.check_approval:
            if args.inputs is None or args.out is not None:
                parser.error("--check-approval requires --inputs and does not accept --out")
            try:
                digest = check_package_for_approval(plan, args.inputs)
            except (OSError, ValueError):
                report_approval_literature(plan, args.inputs, check_passed=False)
                raise
            report_approval_literature(plan, args.inputs, check_passed=True)
            print(f"Input manifest SHA-256 {digest}. This check does not grant approval.")
        else:
            if args.inputs is None or args.out is None:
                parser.error("--inputs and --out are required for an approved calibration")
            summary = execute(plan, args.inputs, args.out)
            print(f"Wrote {summary['row_count']} calibration rows.")
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    return 0
