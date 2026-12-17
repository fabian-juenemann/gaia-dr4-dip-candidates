"""Case-level rates, Wilson intervals and calibration-only Tier A decisions."""

from collections import Counter

from cat1 import config, novelty_dr4
from cat1.evaluate_review import wilson

from . import cases, demote
from .plan import TARGETS
from .scope import CALIBRATION_G_EDGES, _validate_calibrated_bins, g_bin, require_g_edges


GAIA_TEST_NUMBER = {"K1": 1, "K4": 4, "K5": 5, "K6": 6}
ACCEPTED = {"KA": "MATCH", "KE": novelty_dr4.KNOWN_EXPLAINED}
UNFLAGGED = "artefact_pass_if_all_undecided_pass"
# Rule 28: D9 = A binding owner decision 2026-12-08 (research/owner_answer_20261208_d9_a.txt, C21),
# chosen after seeing DR4 data (supply known), before calibration results. Derived from frozen targets
# and 95% Wilson interval (Brown, Cai & DasGupta 2001 Sect. 3.1.1 eq. 4); no general minimum per
# magnitude bin found (dated search 2026-12-07). Point rates decide (docs/CALIBRATION_PLAN.md:91).
D9_MIN_RECOVERY, D9_MIN_RATE_005, D9_MIN_RATE_001 = 16, 73, 381

# Owner decision D12b = (a) (research/owner_answer_20261209_d12b_per_bin_shortfall.txt) isolates
# only count shortfalls in a single Q1 G bin; any membership-integrity failure fails the whole test.
PER_BIN_ISOLATABLE_REASONS = frozenset({
    "case_count_mismatch",
    "membership_count_mismatch",
})
WHOLE_TEST_MEMBERSHIP_REASONS = frozenset({
    "invalid_or_excluded",
    "outside_q1",
    "magnitude_mismatch",
    "duplicate_source_id",
    "draw_id_mismatch",
    "k4_real_not_subset_of_shuffled",
    "ke_paired_or_disjoint_invariant_failed",
})


def _reason_code(reason):
    return reason.split(":", 1)[0]


def rate(numerator, denominator):
    return dict(count=numerator, total=denominator,
                rate=numerator / denominator if denominator else None,
                wilson95=list(wilson(numerator, denominator)) if denominator else [None, None])


def reliability(test, tallies, accepted):
    """Thompson et al. (2018), Eq. 8, for the reported controls only."""
    signal = sum(tallies.get(name, {}).get(accepted, 0) for name in (cases.REAL, cases.INJECTED))
    artefacts = tallies[cases.ARTEFACT]
    total = artefacts.total()
    rejected = artefacts[config.FAILED] if test in GAIA_TEST_NUMBER else total - artefacts[accepted]
    efficiency = rejected / total if total else None
    kept = signal + total - rejected
    expected = 1 - (rejected / kept) * ((1 - efficiency) / efficiency) if efficiency and kept else None
    return dict(expected=expected, rejection_effectiveness=rate(rejected, total),
                n_fp=rejected, n_pc=kept, recovered_signal_count=signal,
                population="enrolled signal and artefact controls only")


def group_report(test, cohorts, *, minimum, k1_published=None, depth_ready=False, ke_phase_passed=False, ka_track=None):
    accepted = ACCEPTED.get(test, config.PASSED)
    flagged = ACCEPTED.get(test, config.FAILED)
    tally = {name: Counter(cohorts.get(name, {})) for name in cases.COHORTS[test]}
    n = {name: tally[name].total() for name in tally}
    positive = tuple(name for name in (cases.REAL, cases.INJECTED) if name in tally)
    result = {
        "recovery": rate(sum(tally[name][accepted] for name in positive), sum(n[name] for name in positive)),
        "artefact_pass": rate(tally[cases.ARTEFACT][accepted], n[cases.ARTEFACT]),
        "null_false_flag": rate(tally[cases.NULL][flagged], n[cases.NULL]),
        "recovery_by_cohort": {name: rate(tally[name][accepted], n[name]) for name in positive},
    }
    artefact_limit = TARGETS["null_false_flag" if test == "KA" else "artefact_pass"]
    tests = [("recovery", ">=", TARGETS["recovery"]),
             ("artefact_pass", "<=", artefact_limit),
             ("null_false_flag", "<=", TARGETS["null_false_flag"])]
    if test == "KA":
        result["chance_match"] = result["null_false_flag"]
    if test == "KE":
        result["false_explained"] = result["artefact_pass"]
    if test == "K4":
        result["shuffled_false_flag"] = rate(tally[cases.SHUFFLED][flagged], n[cases.SHUFFLED])
        tests.append(("shuffled_false_flag", "<=", TARGETS["null_false_flag"]))
    if test in ("K4", "K5"):
        cohort = cases.SHUFFLED if test == "K4" else cases.NULL
        tally_null = tally[cohort]
        result["null_flag_upper_bound"] = rate(tally_null[flagged] + tally_null[config.NOT_TESTABLE], n[cohort])
        limit = config.K4_MAX_FALSE_FLAG_RATE if test == "K4" else config.K5_MAX_NULL_FALSE_FLAGS
        tests.append(("null_flag_upper_bound", "<=", limit))
    if test == "K6":
        result["real_eclipse_fail"] = rate(tally[cases.REAL][config.FAILED], n[cases.REAL])
        tests.append(("real_eclipse_fail", "<=", TARGETS["null_false_flag"]))
    # Show how much unknown outcomes could change the measured leakage.
    decisive = {config.FAILED, config.PASSED}
    if test == "KA":
        decisive = {"MATCH", "NO_MATCH", "BLENDED", "NO_DIP_DETECTED"}
    elif test == "KE":
        decisive = {novelty_dr4.KNOWN_NOT_EXPLAINED, novelty_dr4.KNOWN_EXPLAINED}
    artefacts = tally[cases.ARTEFACT]
    unknown = n[cases.ARTEFACT] - sum(artefacts[s] for s in decisive)
    result["artefact_undecided"] = rate(unknown, n[cases.ARTEFACT])
    result[UNFLAGGED] = rate(unknown + artefacts[accepted], n[cases.ARTEFACT])
    if test in GAIA_TEST_NUMBER:
        # Only FAILED blocks a Gaia artefact. An undecided case is also unflagged.
        tests.append((UNFLAGGED, "<=", artefact_limit))
    checks = {}
    for key, operator, limit in tests:
        value = result[key]["rate"]
        checks[key] = value is not None and (value >= limit if operator == ">=" else value <= limit)
    checks["case_counts"] = (n == minimum if isinstance(minimum, dict)
                             else all(total >= minimum for total in n.values()))
    if test in ("K4", "K5"):
        floor = config.K4_MIN_NULL_N if test == "K4" else config.K5_MIN_NULL_N
        checks["null_scan_floor"] = n[cohort] >= floor  # These cohorts have one marked transit per case.
    if test == "KE":
        checks["depth_limit_available"] = depth_ready
        checks["single_scan_phase"] = ke_phase_passed
    if test == "K1":
        comparison = k1_published or {}
        status = comparison.get("status")
        checks.update(k1_published_comparison_run=status in {"PASS", "FAIL", "INCONCLUSIVE"},
                      published_minimum_matched=comparison.get("minimum_matched_met") is True,
                      published_reproduced=status == "PASS" and comparison.get("passed") is True)
    qualifies = all(checks.values())
    wording = None
    if test == "KA":
        wording = ("eligible for survey dip evidence after approval (not contemporaneous)"
                   if qualifies and ka_track == "any_time" else
                   "eligible for independently confirmed wording after approval" if qualifies else "consistent with")
    if test == "KE":
        wording = "eligible for DPAC-model explained wording after approval" if qualifies else "phase consistent"
    return dict(metrics=result, reliability=reliability(test, tally, accepted),
                outcomes={name: dict(sorted(tally[name].items())) for name in tally},
                target_checks=checks, targets_met=qualifies,
                counts_for_tier_a=qualifies and GAIA_TEST_NUMBER.get(test) in config.TIER_A_TESTS,
                flags_retained=True, wording=wording)


def d9_min_count(operator, limit):
    """Return binding D9 = A per-bin minimum control count for a frozen gate target."""
    if operator == ">=" and limit == TARGETS["recovery"]:
        return D9_MIN_RECOVERY
    if operator == "<=" and limit == TARGETS["artefact_pass"]:
        return D9_MIN_RATE_005
    if operator == "<=" and limit == TARGETS["null_false_flag"]:
        return D9_MIN_RATE_001
    raise ValueError(f"Unsupported D9 = A gate target: {operator!r} {limit!r}")


def verify_bin_membership(test, enrolled_cases, *, expected_quotas, source_magnitudes, excluded,
                          expected_ids=None, g_edges=CALIBRATION_G_EDGES, cohorts=None):
    """Verify strict int64 IDs, zero duplicates, exclusion, pinned G bin, and paired/disjoint invariants."""
    edges = require_g_edges({"g_edges": g_edges})
    bins, active = tuple(range(1, len(edges))), tuple(cohorts or cases.COHORTS[test])
    ids_by_bin = {b: {c: set() for c in active} for b in bins}
    seen_cohort, reasons, global_bad = {c: set() for c in active}, {b: [] for b in bins}, []
    for item in enrolled_cases:
        cohort, sid, claimed = ((item.cohort, item.sid, item.mag) if isinstance(item, cases.Case)
                                else (item[0], item[1], item[2] if len(item) > 2 else None))
        if cohort not in seen_cohort or type(sid) is not int or not 0 < sid < 2**63 or sid in excluded or sid not in source_magnitudes:
            global_bad.append(f"invalid_or_excluded:{cohort}")
            continue
        pinned = source_magnitudes[sid]
        b = g_bin(edges, pinned)
        if b is None:
            global_bad.append(f"outside_q1:{cohort}:{sid}")
        elif claimed is not None and claimed != pinned:
            reasons[b].append(f"magnitude_mismatch:{cohort}:{sid}")
            if (cb := g_bin(edges, claimed)) is not None and cb != b:
                reasons[cb].append(f"magnitude_mismatch:{cohort}:{sid}")
        elif sid in seen_cohort[cohort]:
            reasons[b].append(f"duplicate_source_id:{cohort}:{sid}")
        else:
            seen_cohort[cohort].add(sid)
            ids_by_bin[b][cohort].add(sid)
    for b in bins:
        reasons[b].extend(global_bad)
        for c in active:
            exp_n = expected_quotas.get(c, {}).get(b, 0)
            if len(ids_by_bin[b][c]) != exp_n:
                reasons[b].append(f"membership_count_mismatch:{c}({len(ids_by_bin[b][c])}!={exp_n})")
            if expected_ids is not None and ids_by_bin[b][c] != set(expected_ids.get(c, {}).get(b, ())):
                reasons[b].append(f"draw_id_mismatch:{c}")
        if test == "K4" and not (ids_by_bin[b][cases.REAL] <= ids_by_bin[b][cases.SHUFFLED]):
            reasons[b].append("k4_real_not_subset_of_shuffled")
        if test == "KE":
            real, art, null, depth = (ids_by_bin[b][c] for c in (cases.REAL, cases.ARTEFACT, cases.NULL, cases.DEPTH))
            if real != art or (real & null) or (depth & (real | null)):
                reasons[b].append("ke_paired_or_disjoint_invariant_failed")
    return {b: not reasons[b] for b in bins}, reasons


def _bin_gates(test):
    art_lim = TARGETS["null_false_flag" if test == "KA" else "artefact_pass"]
    gates = [("recovery", ">=", TARGETS["recovery"]), ("artefact_pass", "<=", art_lim),
             ("null_false_flag", "<=", TARGETS["null_false_flag"])]
    if test == "K4":
        gates.append(("shuffled_false_flag", "<=", TARGETS["null_false_flag"]))
    if test in ("K4", "K5"):
        gates.append(("null_flag_upper_bound", "<=", config.K4_MAX_FALSE_FLAG_RATE if test == "K4" else config.K5_MAX_NULL_FALSE_FLAGS))
    if test == "K6":
        gates.append(("real_eclipse_fail", "<=", TARGETS["null_false_flag"]))
    if test in GAIA_TEST_NUMBER:
        gates.append((UNFLAGGED, "<=", art_lim))
    return gates


def per_bin_group_report(test, cohorts_by_bin, *, expected_quotas, enrolled_cases, source_magnitudes, excluded,
                         pre_f5_passed, k1_published=None, depth_ready_by_bin=None, ke_phase_passed_by_bin=None,
                         ka_track=None, expected_ids=None, g_edges=CALIBRATION_G_EDGES):
    """Evaluate frozen gates per Q1 G bin with binding D9 = A floors, exact quotas, and D12 = (a) clamp."""
    edges = require_g_edges({"g_edges": g_edges})
    bins = tuple(range(1, len(edges)))
    active = (cases.INJECTED, cases.ARTEFACT, cases.NULL) if test == "KA" and ka_track == "any_time" else cases.COHORTS[test]
    if enrolled_cases is None or source_magnitudes is None or excluded is None:
        raise ValueError("Verified membership requires enrolled_cases, source_magnitudes, and excluded")
    mem_ok, mem_reasons = verify_bin_membership(
        test, enrolled_cases, expected_quotas=expected_quotas, source_magnitudes=source_magnitudes,
        excluded=excluded, expected_ids=expected_ids, g_edges=edges, cohorts=active)
    by_bin, case_counts_by_bin, bin_raws = {}, {}, {}
    for b in bins:
        bin_raw = {c: Counter(cohorts_by_bin.get(b, {}).get(c, {})) for c in active}
        bin_raws[b] = bin_raw
        n = {c: bin_raw[c].total() for c in active}
        expected_b = {c: expected_quotas.get(c, {}).get(b, 0) for c in active}
        base = group_report(test, bin_raw, minimum={c: expected_b.get(c, 0) for c in cases.COHORTS[test]}, ka_track=ka_track)
        if test == "KA" and ka_track == "any_time":
            base["metrics"]["recovery_by_cohort"].pop(cases.REAL, None)
        point_ok, min_ok, checks, reasons = {}, {}, {}, list(mem_reasons[b])
        for key, op, limit in _bin_gates(test):
            n_min, denom, val = d9_min_count(op, limit), base["metrics"][key]["total"], base["metrics"][key]["rate"]
            point_ok[key] = val is not None and (val >= limit if op == ">=" else val <= limit)
            min_ok[key] = denom >= n_min
            checks[key] = point_ok[key] and min_ok[key]
            if not min_ok[key]:
                reasons.append(f"below_d9_min_count:{key}({denom}<{n_min})")
        exact = n == expected_b and sum(expected_b.values()) > 0
        reasons.extend(f"case_count_mismatch:{c}({n[c]}!={expected_b[c]})" for c in active if n[c] != expected_b[c])
        counts_ok = exact and mem_ok[b]
        case_counts_by_bin[b] = checks["case_counts"] = counts_ok
        if test == "K1":
            comp = k1_published or {}
            st = (comp.get("k1_reproduction_by_bin") or {}).get(b)
            checks["k1_published_reproduced"] = st == "PASS" and comp.get("minimum_matched_met") is True
            if not checks["k1_published_reproduced"]:
                reasons.append(f"k1_reproduction:{st or 'MISSING'}")
        if test == "KE":
            checks["depth_limit_available"] = bool((depth_ready_by_bin or {}).get(b, False))
            checks["single_scan_phase"] = bool((ke_phase_passed_by_bin or {}).get(b, False))
        qual = all(checks.values()) and all(min_ok.values())
        by_bin[b] = dict(status=config.PASSED if qual else config.NOT_CALIBRATED, metrics=base["metrics"],
                         reliability=base["reliability"], outcomes={c: base["outcomes"][c] for c in active},
                         point_rate_met=point_ok, min_count_met=min_ok, target_checks=checks,
                         targets_met=qual, reasons=reasons)
    # Owner decision D12b = (a) (2026-12-09, research/owner_answer_20261209_d12b_per_bin_shortfall.txt):
    # isolate per bin only count shortfalls (case_count_mismatch, membership_count_mismatch);
    # any membership-integrity failure in any bin fails the whole test (pooled case_counts False),
    # while a pooled rate failure still demotes all bins (D12 = (a) strict).
    has_whole_test_integrity_failure = any(
        _reason_code(reason) not in PER_BIN_ISOLATABLE_REASONS
        for b in bins for reason in mem_reasons[b]
    )
    exact_bins = tuple(b for b in bins if case_counts_by_bin[b])
    pooled_cohorts = {c: Counter() for c in cases.COHORTS[test]}
    for b in exact_bins:
        for c in active:
            pooled_cohorts[c].update(bin_raws[b][c])
    pooled_min = {c: sum(expected_quotas.get(c, {}).get(b, 0) for b in exact_bins) for c in cases.COHORTS[test]}
    pooled = group_report(test, pooled_cohorts, minimum=pooled_min, k1_published=k1_published,
                          depth_ready=any((depth_ready_by_bin or {}).get(b, False) for b in exact_bins),
                          ke_phase_passed=any((ke_phase_passed_by_bin or {}).get(b, False) for b in exact_bins),
                          ka_track=ka_track)
    if not exact_bins or has_whole_test_integrity_failure:
        pooled["target_checks"]["case_counts"] = False
        pooled["targets_met"] = False
    pooled.update(decides=False, role="descriptive_only", counts_for_tier_a=False)
    per_bin_cal = tuple(b for b in bins if by_bin[b]["targets_met"])
    if pre_f5_passed is None or pre_f5_passed is demote.MISSING or pre_f5_passed is False:
        calibrated, clamped = (), True
    elif pre_f5_passed is True:
        calibrated, clamped = per_bin_cal, True
    elif isinstance(pre_f5_passed, (set, frozenset, tuple, list)):
        allowed_bins = _validate_calibrated_bins(pre_f5_passed, edges)
        calibrated, clamped = tuple(b for b in per_bin_cal if b in allowed_bins), True
    else:
        raise ValueError(f"Unsupported pre_f5_passed value: {pre_f5_passed!r}")
    if not pooled["targets_met"]:
        calibrated, clamped = (), True
    return dict(by_bin=by_bin, case_counts_by_bin=case_counts_by_bin, per_bin_calibrated_bins=per_bin_cal,
                calibrated_bins=calibrated, pre_f5_clamped=clamped, pooled=pooled)


def recommendation(reports):
    """Minimize unflagged Gaia artefacts or false KA and KE assertions."""
    passing = []
    for name, report in reports.items():
        if report["targets_met"]:
            key = UNFLAGGED if UNFLAGGED in report["target_checks"] else "artefact_pass"
            value = report["metrics"][key]["rate"]
            if value is not None:
                passing.append((value, name))
    if passing:
        return min(passing, key=lambda pair: pair[0])[1]
    return None
