"""Opt-in paired candidate classification on normalized tier-reader output.

Owner K16REG (a), 2026-12-13, chosen after seeing DR4 data:
research/owner_answer_20261213a_h6arch_k16reg.txt, item 2, SHA-256
bab0d7a9508fdc5dd779e889df0cf4293fdfc6a658001f9e328aacfd321149d8.
SCWAHL (a), owner_answer_20261212i_scwahl.txt: "mit denselben Daten vergleichen".
No release writer, selection, quota exception or change to the default classifier.
"""
from collections import Counter
import hashlib
import json

from . import calibration_receipt as cr, config as cfg, dza_runlist, tier_evidence, tiers
from .calibration import scope


POLICIES = ("historical", "colour64")
STAGES = ("c_pre", "c_new", "candidate_class")
# technical: calibration_receipt.artefact_rows requires "range(1, len(TEST_NAMES) + 1)"
# for every source. Index all original rows, including inactive Test 5, independently of policy.
TESTS = tuple(range(1, len(cr.TEST_NAMES) + 1))


def _digest(obj):
    # technical: stable in-memory identity of reader values, never a calibration pin.
    return hashlib.sha256(json.dumps(obj, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()).hexdigest()


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _check_inputs(candidate, event, tests, transits, scans, *, calibration):
    sid = candidate["source_id"]
    _check(tiers._is_int64_id(sid) and event["source_id"] == sid, "mismatched event identity")
    n = event["n_distinct_scans"]
    tiers._check_step_a1(n, None, None)
    _check(len(scans) == n and all(r["source_id"] == sid for r in scans)
           and {r["scan_index"] for r in scans} == set(range(1, n + 1)), "incomplete scan evidence")
    _check(len(transits) == event["n_transits"] and event["n_marked"] == sum(t["marked"] for t in transits)
           and all(t["source_id"] == sid for t in transits)
           and len({t["transit_id"] for t in transits}) == len(transits), "incomplete or mixed light curve")
    _check(set(tests) == set(TESTS), "incomplete original test set")
    # artefact_tests.evaluate_sources freezes _pre_f5_outcome before tier-time projection.
    # In the A9 regime Test 1B is pending, so no Test 1 NOT_CALIBRATED conversion applies.
    for i, row in tests.items():
        _check(row["source_id"] == sid and row["test_number"] == i
               and row["test_name"] == tiers.TEST_NAMES[i - 1], "mismatched test row")
        _check(scope.valid_test_result(i, row["result"], calibration), "invalid original test status")
        _check(row["reason"] and row["reason"].strip()
               and row.get("pre_f5_result") == row["result"] and row.get("pre_f5_reason") == row["reason"],
               "missing or inconsistent original pre-F5 evidence")


def _episode(policy, sid, raw_sign, event, tests, transits, scans, mag, receipt):
    n = event["n_distinct_scans"]
    ev = None
    if n >= 2:
        # Match tiers.build_tiers_from_data, including the null-provenance veto.
        uncertain = event.get("uncertain_mark_candidates")
        if uncertain is None:
            uncertain = [dict(transit_id=None, veto="veto:provenance_unverified",
                              selection_basis=event.get("mark_basis"), defect="null_uncertain_mark_candidates",
                              reason="Null uncertain_mark_candidates in events/sources.parquet.")]
        else:
            uncertain = [{k: v for k, v in item.items() if k in tier_evidence.UNCERTAIN_MARK_KEYS}
                         for item in uncertain]
        ev = tier_evidence.evaluate_episode_evidence(dict(
            source_id=sid, transits=transits, scan_outcomes=scans, mark_basis=event.get("mark_basis"),
            provenance_verified=True, phot_g_mean_mag=mag, event_sign=tiers.resolve_event_sign(raw_sign).event_sign,
            calibration_status=tiers._cli_cal_status(receipt.calibration, mag, tests[4]["result"], receipt),
            verified_source_failed=tiers.source_failed(tests, policy=policy), uncertain_mark_candidates=uncertain,
        ))
    sign = tiers.resolve_event_sign(raw_sign, clean_g_event_depth=ev.clean_g_event_depth if ev else None)
    return ev, sign


def _classify(policy, sid, raw_sign, event, tests, transits, scans, mag, receipt, prior, *, detail=None):
    n = event["n_distinct_scans"]
    depth, recurrence = event["g_event_depth"], event["recurrence"]
    ev, sign = _episode(policy, sid, raw_sign, event, tests, transits, scans, mag, receipt)
    # This projection is for reporting only. Both classifiers receive untouched source rows.
    projection = tiers.verify_source_tests_against_receipt(
        tests, phot_g_mean_mag=mag, receipt=receipt, pre_f5_tests=prior.pre_f5_tests, policy=policy)
    common = dict(episode_evidence=ev, pre_inputs=prior, receipt=receipt, phot_g_mean_mag=mag)
    decision = tiers.classify_with_receipt(
        sign, n, tests, g_event_depth=depth, recurrence=recurrence, policy=policy, **common)
    if detail is not None:
        # As in colour_controls._paired: only the target quota omits recurrence.
        quota = tiers.tier_a_gates(
            tiers.TierAGateInputs(sign, n, tests, **common), ignore_recurrence=True, policy=policy)
        detail.update(decision=decision, evidence=ev, sign=sign, quota=quota)
    return dict(policy=policy, c_pre=decision.c_pre, c_new=decision.c_new, candidate_class=decision.candidate_class,
                class_reason=decision.class_reason, pre_reason=decision.c_pre_reason, post_reason=decision.c_new_reason,
                ceiling_clamped=decision.ceiling_clamped, blocked_by_d12_interim=decision.blocked_by_d12_interim,
                sign_disagreement=sign.tier_a_sign_disagreement, evidence_status=ev.status if ev else None,
                vetoes=ev.vetoes if ev else (), evidence_reasons=ev.reasons if ev else (),
                effective=tuple(projection.tests[i]["result"] for i in TESTS))


def compare_source(*, candidate, event, tests, transits, scans, magnitude, receipt):
    """Compare one source from the verified readers, never a previously assigned class."""
    return _compare_source(candidate, event, tests, transits, scans, magnitude, receipt, details=None)


def compare_source_full(*, candidate, event, tests, transits, scans, magnitude, receipt):
    """Return the compact row and this source's typed decisions, evidence, signs and quotas."""
    details = {}
    row = _compare_source(candidate, event, tests, transits, scans, magnitude, receipt, details=details)
    return row, details


def _compare_source(candidate, event, tests, transits, scans, magnitude, receipt, *, details):
    rec = tiers._require_admitted_receipt(receipt)
    # Rule 28: delegated_vote_20261212_rcpa.txt:14, "Test 1b stays pending" and
    # "K5 and K6 miss the recovery target". This opt-in adapter covers the A9 regime.
    _check(rec.k1_state == "pending" and rec.calibration.k5 is None and cr._is_hex64(rec.per_bin_sha256),
           "pair comparison requires separate per-bin admission, pending K1 and inactive K5")
    args = (candidate, event, tests, transits, scans)
    _check_inputs(*args, calibration=rec.calibration)
    mag = tiers._finite_real(magnitude, "phot_g_mean_mag")
    sid = candidate["source_id"]
    raw = tiers._cli_candidate_sign_inputs(candidate)
    prior = tiers.PreAmendmentInputs(
        tiers.resolve_event_sign(raw).head_event_sign, event["n_distinct_scans"],
        event["g_event_depth"], event["recurrence"],
        {i: dict(result=tests[i]["pre_f5_result"], reason=tests[i]["pre_f5_reason"]) for i in cfg.TIER_A_TESTS},
    )
    frozen = (*args, mag, prior.pre_f5_tests, rec.base_calibration_sha256, rec.per_bin_sha256)
    pin = _digest(frozen)
    result = dict(source_id=sid, input_sha256=pin, n_distinct_scans=event["n_distinct_scans"],
                  origin=tuple(candidate[k] for k in dza_runlist.FLAGS),
                  g_bin=scope.g_bin(rec.g_edges, mag) if mag is not None else None,
                  g_reason="Missing or non-finite source G" if mag is None else None,
                  original=tuple(tests[i]["result"] for i in TESTS), colour_reason=tests[6]["reason"])
    if mag is not None and result["g_bin"] is None:
        result["g_reason"] = "Source G outside calibration design"
    if details is not None:
        # Bind the original columns needed to format a tier row without retaining the light curve.
        projection = _digest((candidate, event, tests))
    for policy in POLICIES:
        detail = None
        if details is not None:
            detail = details[policy] = dict(policy=policy, source_id=sid, input_sha256=pin,
                                            projection_sha256=projection)
        result[policy] = _classify(policy, sid, raw, event, tests, transits, scans, mag, rec, prior, detail=detail)
        _check(_digest(frozen) == pin, "classifier modified the shared source evidence")
    return result


def summarise(rows, expected_ids):
    """Cross-check paired output against independent distinct IDs and both margins."""
    expected = set(expected_ids)
    seen = set()
    counts = {p: {k: Counter() for k in STAGES} for p in POLICIES}
    matrices = {k: Counter() for k in STAGES}
    groups, gaps, shared = Counter(), Counter(), Counter()
    for row in rows:
        sid = row["source_id"]
        _check(tiers._is_int64_id(sid) and sid not in seen, "invalid or duplicate output source")
        seen.add(sid)
        for p in POLICIES:
            arm = row[p]
            _check(arm["policy"] == p, "swapped policy result")
            for stage in STAGES:
                tiers.validate_class(arm[stage])
                counts[p][stage][arm[stage]] += 1
        left, right = (row[p] for p in POLICIES)
        for stage in STAGES:
            matrices[stage][left[stage], right[stage]] += 1
        group = (row["g_bin"], row["g_reason"], tuple(row["origin"]))
        classes = left["candidate_class"], right["candidate_class"]
        groups[group + classes] += 1
        for i, status in zip(TESTS, row["original"], strict=True):
            if status in (cfg.NOT_TESTABLE, cfg.NOT_CALIBRATED):
                gaps[group + (i, status)] += 1
        if all(cls not in cfg.TIER_A_CLASSES for cls in classes):
            common = set(left["vetoes"]) & set(right["vetoes"])
            common.update(k for k in ("blocked_by_d12_interim", "sign_disagreement", "ceiling_clamped")
                          if left[k] and right[k])
            common.update(f"failed_test_{i}" for i in cfg.TIER_A_TESTS if i != 6 and row["original"][i - 1] == cfg.FAILED)
            shared[tuple(sorted(common))] += 1
    _check(expected and seen == expected and sum(groups.values()) == len(expected), "wrong output coverage")
    for stage, cells in matrices.items():
        for axis, policy in enumerate(POLICIES):
            for cls in cfg.CLASSES:
                marginal = sum(n for pair, n in cells.items() if pair[axis] == cls)
                _check(marginal == counts[policy][stage][cls], "transition margin mismatch")
    return dict(denominator=len(seen), counts=counts, transitions={
        key: [dict(before=a, after=b, count=n) for (a, b), n in sorted(cells.items())]
        for key, cells in matrices.items()
    }, by_bin_and_origin=[[*k, v] for k, v in groups.items()],
        unassessed=[[*k, v] for k, v in gaps.items()], shared_blocks=[[list(k), v] for k, v in shared.items()])


def _roster(runlist, candidates):
    # GOAL4LIST: dza_runlist.parse returns all distinct IDs in strata, only the fixed subset in candidates.
    _check(runlist.sha256 == dza_runlist.RUNLIST_SHA256, "unverified run-list reference")
    expected = set(runlist.strata)
    _check(candidates.keys() == expected and all(row["source_id"] == sid for sid, row in candidates.items()),
           "candidate roster differs from the run list")
    tiers.verify_in_fixed_roster(candidates.values(), runlist.candidates, release_source_ids=expected,
                                 expect_full_runlist=True)
    _check(not any(r["in_v21"] and r["in_v1_delta"] for r in candidates.values()),
           "detector v2.1 and detector v1 delta overlap")
    return expected


def _binding(provenance, receipt, code_sha256):
    # Consume check_colour_producer's evidence. No changes to old products.
    _check(provenance["calibration_sha256"] == receipt.base_calibration_sha256,
           "calibration differs from the test producer")
    _check(cr._is_hex64(code_sha256) and cr._is_hex64(receipt.per_bin_sha256), "missing code or per-bin pin")
    _check(provenance.get("per_bin_sha256") == receipt.per_bin_sha256,
           "per-bin calibration differs from the test producer")
    for outputs, names in ((provenance["events_outputs"], cr.EVENT_OUTPUT_NAMES),
                           (provenance["tests_outputs"], cr.TEST_OUTPUT_NAMES)):
        _check(all(cr._is_hex64(outputs.get(f"{n}_sha256")) for n in names), "missing product digest")
    candidate_pin, _ = cr.validate_digest_entry(provenance["stage1_inputs"]["candidates"], "candidates")
    _check(candidate_pin is not None, "missing candidate provenance")
    source = provenance["stage2_inputs"]["esa_source"]
    cr.validate_digest_entry(source, "esa_source")
    shared = dict(code_sha256=code_sha256, run_list_sha256=dza_runlist.RUNLIST_SHA256,
                  candidates_sha256=candidate_pin, esa_source=dict(source),
                  events=dict(provenance["events_outputs"]), tests=dict(provenance["tests_outputs"]),
                  calibration_sha256=receipt.base_calibration_sha256, per_bin_sha256=receipt.per_bin_sha256,
                  approval_source_sha256=receipt.owner_approval_source_sha256)
    return dict(shared, policies={p: _digest([p, shared]) for p in POLICIES})


def _prepare_runlist(*, runlist, candidates, events, tests, transits, scans, receipt, provenance, code_sha256):
    tiers.verify_pre_amendment_integrity()
    expected = _roster(runlist, candidates)
    binding = _binding(provenance, tiers._require_admitted_receipt(receipt), code_sha256)
    for product in (events, tests, transits, scans):
        _check(product.keys() == expected, "reader coverage differs from the run list")
    return expected, binding


def compare_runlist(*, runlist, candidates, events, tests, transits, scans, magnitudes,
                    receipt, provenance, code_sha256):
    """Compare every admitted candidate without publishing, writing, or changing the tier path.

    Supply dza_runlist.read's pinned RunList, normalized per-source dictionaries from
    tiers.build_tiers_from_data, the admitted receipt, check_colour_producer's
    result and the caller's verified code digest, all from one frozen invocation.
    """
    expected, binding = _prepare_runlist(
        runlist=runlist, candidates=candidates, events=events, tests=tests, transits=transits,
        scans=scans, receipt=receipt, provenance=provenance, code_sha256=code_sha256)
    rows = [compare_source(candidate=candidates[sid], event=events[sid], tests=tests[sid],
                           transits=transits[sid], scans=scans[sid], magnitude=magnitudes.get(sid),
                           receipt=receipt) for sid in sorted(expected)]
    summary = summarise(rows, expected)
    binding["inputs_sha256"] = _digest([(r["source_id"], r["input_sha256"]) for r in rows])
    return dict(binding=binding, rows=rows, summary=summary)
