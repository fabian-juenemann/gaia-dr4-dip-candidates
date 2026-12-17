"""Package 1a tests and guards: Q-T5, Q-T6, P-CoverageFailClosed, G-Wilson, G-TotalOrder."""

import ast
import inspect
from itertools import combinations
import math
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from cat1 import atlas_shortlist, config, evaluate_review, novelty, novelty_dr4, review_kit, tiers
from cat1.archival import match as archival_match
from cat1.calibration import scope
from conftest import cached_parse_python


ROOT = Path(__file__).resolve().parents[1]


def test_qt5_canonical_wilson_and_d9_boundaries():
    assert novelty.wilson is evaluate_review.wilson
    assert evaluate_review.wilson(0, 0) == (None, None)
    assert evaluate_review.wilson(0, 0, z=0.0) == (None, None)
    assert evaluate_review.wilson(np.int64(0), np.int64(0), z=2.0) == (None, None)
    assert evaluate_review.wilson(np.int64(3), np.int64(4), z=0.0) == (0.75, 0.75)
    assert evaluate_review.wilson(0, 5)[0] == 0.0 and evaluate_review.wilson(5, 5)[1] == 1.0
    assert next(evaluate_review.rate_rows([{"R001": {"category": "artefact"}}], 1, 1))[-2:] == (1, 1)
    for s, n, expected in (
        (15, 15, (0.796117, 1.0)), (16, 16, (0.806392, 1.0)), (0, 72, (0.0, 0.050651)),
        (0, 73, (0.0, 0.049992)), (0, 380, (0.0, 0.010008)), (0, 381, (0.0, 0.009982)),
    ):
        assert evaluate_review.wilson(np.int64(s), np.int64(n)) == pytest.approx(expected, abs=1e-6)
    assert evaluate_review.wilson(15, 15)[0] < 0.80 < evaluate_review.wilson(16, 16)[0]
    assert evaluate_review.wilson(0, 73)[1] <= 0.05 < evaluate_review.wilson(0, 72)[1]
    assert evaluate_review.wilson(0, 381)[1] <= 0.01 < evaluate_review.wilson(0, 380)[1]
    for bad in (
        (True, 1, 1.96), (0, False, 1.96), (1.0, 2, 1.96), (1, 2.0, 1.96), (-1, 5, 1.96), (6, 5, 1.96),
        (0, -1, 1.96), (0, 0, -0.1), (0, 0, float("nan")), (1, 2, -0.1), (1, 2, float("nan")),
        (1, 2, float("inf")), (1, 2, True), (1, 2, "1.96"),
    ):
        with pytest.raises(ValueError):
            evaluate_review.wilson(*bad)


def test_g_wilson_single_definition_in_repo():
    defs = [
        p.relative_to(ROOT).as_posix()
        for folder in ("cat1", "cloud", "tools")
        for p in sorted((ROOT / folder).rglob("*.py"))
        for node in ast.walk(cached_parse_python(p)[1])
        if isinstance(node, ast.FunctionDef) and node.name == "wilson"
    ]
    assert defs == ["cat1/stats.py"]
    _, ev_tree = cached_parse_python(ROOT / "cat1/evaluate_review.py")
    assert any(
        isinstance(n, ast.ImportFrom) and n.level == 1 and n.module == "stats"
        and any(a.name == "wilson" for a in n.names) for n in ev_tree.body
    )
    _, tree = cached_parse_python(ROOT / "cat1/novelty.py")
    assert any(
        isinstance(n, ast.ImportFrom) and n.module == "cat1.evaluate_review"
        and any(a.name == "wilson" for a in n.names) for n in tree.body
    )


def test_qt6_s3_fail_closed_coverage_and_normalization():
    for fn in (scope.bin_coverage_outcome, scope.is_bin_calibrated):
        params = inspect.signature(fn).parameters
        assert "require_covered_max_g" not in params
        assert params["covered_max_g"].kind is inspect.Parameter.KEYWORD_ONLY
        assert params["covered_max_g"].default is inspect.Parameter.empty
    for fn in (scope.bin_coverage_outcome, scope.is_bin_calibrated):
        with pytest.raises(TypeError):
            fn("K4", 14.0, (1, 2, 3, 4))
    for raw, exp in ((1, "K1"), (np.int64(4), "K4"), (5, "K5"), (6, "K6"),
                     ("K1", "K1"), ("K4", "K4"), ("K5", "K5"), ("K6", "K6"), ("KA", "KA"), ("KE", "KE")):
        assert scope.normalize_test_id(raw) == exp
    for bad in (True, False, 0, 2, 3, 4.0, 1.0, "K2", "k4", "", None):
        with pytest.raises(ValueError):
            scope.normalize_test_id(bad)
    for int_id, str_id in ((1, "K1"), (4, "K4"), (5, "K5"), (6, "K6")):
        assert scope.bin_coverage_outcome(int_id, 14.0, (1, 2), covered_max_g=16.0) == (
            scope.bin_coverage_outcome(str_id, 14.0, (1, 2), covered_max_g=16.0)
        )
    for test in ("K4", "K5", "K6", 4, 5, 6):
        out = scope.bin_coverage_outcome(test, 14.0, (1, 2, 3, 4), covered_max_g=None)
        assert out[0] == config.NOT_CALIBRATED and "No qualifying real-eclipse magnitude coverage" in out[1]
    assert scope.bin_coverage_outcome("K4", 16.9, (1, 2, 3, 4), covered_max_g=16.2)[0] == config.NOT_CALIBRATED
    assert scope.bin_coverage_outcome("K4", 16.2, (1, 2, 3, 4), covered_max_g=16.2) is None
    assert scope.bin_coverage_outcome("K6", 15.5, (1, 2, 4), covered_max_g=16.2)[0] == config.NOT_CALIBRATED
    assert scope.bin_coverage_outcome("K1", 14.0, (2,), covered_max_g=None) is None
    for bad_bins in (None, {0}, {5}, [True], {1: True}, "12"):
        with pytest.raises(ValueError):
            scope.bin_coverage_outcome("K4", 20.0, bad_bins, covered_max_g=16.2)
    cal = SimpleNamespace(k1=object(), k5=object(), g_coverage={"K4": 16.2}, ka=object(), ke=None)
    for test in (1, "K1", 4, "K4", 5, "K5", 6, "K6", "KA"):
        assert scope.allows_not_calibrated(test, cal) is True
        assert scope.is_bin_calibrated(test, 14.0, (), covered_max_g=16.2) is False
    for bad in (True, False, 2, 3, 4.0, "K2"):
        assert scope.allows_not_calibrated(bad, cal) is False


def test_p_coverage_fail_closed_property():
    tests = (1, 4, 5, 6, "K1", "K4", "K5", "K6", "KA", "KE")
    mags = (None, float("nan"), float("inf"), float("-inf"), True, 10.0, 10.01, 13.0, 13.01, 15.0, 15.5, 16.0, 16.2, 16.9, 17.0, 17.01)
    bin_sets = [tuple(c) for r in range(5) for c in combinations((1, 2, 3, 4), r)]
    limits = (None, float("nan"), float("inf"), True, 12.5, 16.2, 17.0)
    rng = np.random.default_rng(20261208)
    for test in tests:
        canonical = scope.normalize_test_id(test)
        for mag in mags:
            cal_bins = bin_sets[int(rng.integers(len(bin_sets)))]
            limit = limits[int(rng.integers(len(limits)))]
            out = scope.bin_coverage_outcome(test, mag, cal_bins, covered_max_g=limit)
            ok = scope.is_bin_calibrated(test, mag, cal_bins, covered_max_g=limit)
            in_q1 = not isinstance(mag, bool) and isinstance(mag, (int, float)) and math.isfinite(mag) and 10 < mag <= 17
            b = scope.g_bin(config.CALIBRATION_G_EDGES, mag) if in_q1 else None
            lim_ok = (canonical not in scope.G_TESTS) or (
                in_q1 and not isinstance(limit, bool) and isinstance(limit, (int, float))
                and math.isfinite(limit) and mag <= limit
            )
            expected_ok = in_q1 and (b in cal_bins) and lim_ok
            assert ok is expected_ok and (out is None) is expected_ok
            if not expected_ok:
                assert out[0] == config.NOT_CALIBRATED
    for bad_test in (True, False, 2, 3, 4.0, "BAD", None):
        with pytest.raises(ValueError):
            scope.bin_coverage_outcome(bad_test, 14.0, (1, 2, 3, 4), covered_max_g=16.5)


def _ast_func(path, name):
    return next(n for n in cached_parse_python(ROOT / path)[1].body if isinstance(n, ast.FunctionDef) and n.name == name)


def _ast_return_strings(path, name):
    return {sub.value for n in ast.walk(_ast_func(path, name)) if isinstance(n, ast.Return)
            for sub in ast.walk(n) if isinstance(sub, ast.Constant) and isinstance(sub.value, str)}


def _ast_review_kit_dispositions():
    """Extract the review_kit disposition buckets from audit_shortlist's AST."""
    fn = _ast_func("cat1/review_kit.py", "audit_shortlist")
    assigned_buckets, output_buckets = set(), set()
    for node in ast.walk(fn):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if (isinstance(target, ast.Subscript)
                        and isinstance(target.value, ast.Name)
                        and isinstance(target.slice, ast.Name) and target.slice.id == "sid"):
                    assigned_buckets.add(target.value.id)
        elif (isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.attr == "append"
                and len(node.args) == 1
                and isinstance(node.args[0], ast.Name) and node.args[0].id == "sid"):
            assigned_buckets.add(node.func.value.id)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value.endswith("_by_reason"):
            output_buckets.add(node.value.removesuffix("_by_reason"))
        elif isinstance(node, ast.Return) and isinstance(node.value, ast.Tuple) and node.value.elts:
            first = node.value.elts[0]
            if (isinstance(first, ast.Call) and isinstance(first.func, ast.Name)
                    and first.func.id == "sorted" and len(first.args) == 1
                    and isinstance(first.args[0], ast.Name)):
                output_buckets.add(first.args[0].id)
    assert assigned_buckets and assigned_buckets == output_buckets
    return {name.upper() for name in assigned_buckets}


def test_g_total_order_all_nine_families():
    from cat1.calibration import demote

    assert set(demote.ORDERS) == set(demote.FAMILY_FUNCTIONS) == set(demote.UNDECIDED_MEMBERS)
    assert len(demote.ORDERS) == 9
    assert set(config.CLASSES) <= _ast_return_strings("cat1/tiers.py", "classify_pre_amendment")
    # AST-verify novelty_dr4.classify, attach_ephemeris, archival/match.evaluate_event, and review_kit.audit_shortlist exist.
    for path, fn_name, needed in (
        ("cat1/novelty_dr4.py", "classify", {"KNOWN_OTHER_VARIABLE", "NO_RECORD_FOUND"}),
        ("cat1/novelty_dr4.py", "attach_ephemeris", {"KNOWN_EXPLAINED", "KNOWN_NOT_EXPLAINED", "DEPTH_CHECK"}),
        ("cat1/archival/match.py", "evaluate_event", {"_evaluate_event", "design_range_outcome"}),
        ("cat1/archival/match.py", "_evaluate_event", {"INSUFFICIENT_DATA", "NOT_COVERED", "NO_COVERAGE", "NOT_TESTABLE"}),
        ("cat1/review_kit.py", "audit_shortlist", {"excluded", "unresolved", "selected"}),
    ):
        names = {n.id if isinstance(n, ast.Name) else n.attr for n in ast.walk(_ast_func(path, fn_name))
                 if isinstance(n, (ast.Name, ast.Attribute))}
        assert needed <= names
    expected_sets = {
        "tier": set(config.CLASSES),
        "test_status": set(scope.TEST_RESULT_STATUSES),
        "ka": set(archival_match.ARCHIVAL_OUTCOME_STATUSES),
        "ka_survey": set(archival_match.SURVEY_OUTCOME_STATUSES),
        "eb_explanation": set(novelty_dr4.EB_EXPLANATION_STATUSES),
        "novelty_class": {novelty_dr4.KNOWN_EXPLAINED, novelty_dr4.KNOWN_OTHER_VARIABLE, None,
                          novelty_dr4.NO_RECORD_FOUND, novelty_dr4.KNOWN_NOT_EXPLAINED},
        "depth_check": set(novelty_dr4.EB_DEPTH_CHECK_STATUSES) | {None},
        "shortlist": _ast_return_strings("cat1/atlas_shortlist.py", "selection"),
        "review_kit": _ast_review_kit_dispositions(),
    }
    for family, expected in expected_sets.items():
        order, ranks, fn = demote.ORDERS[family], demote.RANKS[family], demote.FAMILY_FUNCTIONS[family]
        undecided = demote.UNDECIDED_MEMBERS[family]
        u_rank = ranks[undecided]
        assert len(order) == len(set(order)) and set(order) == expected and list(ranks.values()) == list(range(len(order)))
        for a in order:
            exp_missing = a if ranks[a] <= u_rank else undecided
            assert fn(demote.MISSING, a, pre_f5_verified=True) == demote.DemoteResult(exp_missing, "pre_f5 missing")
            assert fn(demote.MISSING, a, pre_f5_verified=False) == demote.DemoteResult(exp_missing, "pre_f5 missing")
            for b in order:
                exp_unverified = b if ranks[b] <= u_rank else undecided
                for bad_flag in (False, None, 1, "yes"):
                    assert fn(a, b, pre_f5_verified=bad_flag) == demote.DemoteResult(exp_unverified, "pre_f5 unverified")
                exp_verified = a if ranks[a] <= ranks[b] else b
                exp_reason = demote.REASON_PRE_F5_NULL if (exp_verified is None and a is None) else None
                assert fn(a, b, pre_f5_verified=True) == demote.DemoteResult(exp_verified, exp_reason)
        sample = next(v for v in order if isinstance(v, str))
        old_s, new_s = "".join(sample), "".join(sample)
        tie = fn(old_s, new_s, pre_f5_verified=True)
        assert tie.value is old_s and tie.reason is None
        for bad in ["UNMAPPED", 123, True, [], {}] + ([] if None in expected else [None]):
            for args in ((bad, order[0], True), (bad, order[0], False), (order[0], bad, True), (demote.MISSING, bad, False)):
                with pytest.raises(ValueError):
                    fn(args[0], args[1], pre_f5_verified=args[2])
    assert demote.demote_only_novelty_class(None, "KNOWN_NOT_EXPLAINED", pre_f5_verified=True) == (None, "pre_f5 null")
    assert demote.demote_only_novelty_class(demote.MISSING, "KNOWN_NOT_EXPLAINED", pre_f5_verified=True) == (None, "pre_f5 missing")
    assert demote.demote_only_depth_check(None, "EXCESS", pre_f5_verified=True) == (None, "pre_f5 null")
    assert demote.demote_only_depth_check("CONSISTENT", "EXCESS", pre_f5_verified=True) == ("CONSISTENT", None)
    assert demote.demote_only_eb_explanation("KNOWN_EXPLAINED", "KNOWN_NOT_EXPLAINED", pre_f5_verified=True) == ("KNOWN_EXPLAINED", None)
    assert demote.demote_only_ka("BLENDED", "INSUFFICIENT_DATA", pre_f5_verified=True) == ("BLENDED", None)
    assert demote.demote_only_ka("NO_MATCH", "MATCH", pre_f5_verified=True) == ("NO_MATCH", None)
    assert demote.demote_only_shortlist("DR4_EXPLANATION_PRESENT", "SELECTED", pre_f5_verified=True) == ("DR4_EXPLANATION_PRESENT", None)
    assert demote.demote_only_review_kit("EXCLUDED", "SELECTED", pre_f5_verified=True) == ("EXCLUDED", None)
    assert callable(atlas_shortlist.selection) and callable(review_kit.audit_shortlist) and callable(tiers.classify)


def test_r327_concrete_missing_and_unverified_inputs():
    from cat1.calibration import demote

    # All nine concrete inputs from review r327 HIGH 1.
    assert demote.demote_only_tier(demote.MISSING, "TIER_A_COMPLETE", pre_f5_verified=True) == ("TIER_B", "pre_f5 missing")
    assert demote.demote_only_tier("TIER_B", "TIER_B", pre_f5_verified=False) == ("TIER_B", "pre_f5 unverified")
    assert demote.demote_only_test_status(demote.MISSING, "NOT_TESTABLE", pre_f5_verified=True) == ("NOT_CALIBRATED", "pre_f5 missing")
    assert demote.demote_only_eb_explanation(demote.MISSING, "NOT_APPLICABLE", pre_f5_verified=True) == ("NOT_CALIBRATED", "pre_f5 missing")
    assert demote.demote_only_novelty_class(demote.MISSING, "NO_RECORD_FOUND", pre_f5_verified=True) == (None, "pre_f5 missing")
    assert demote.demote_only_depth_check(demote.MISSING, "NOT_CHECKED", pre_f5_verified=True) == ("NOT_CALIBRATED", "pre_f5 missing")
    assert demote.demote_only_depth_check(demote.MISSING, None, pre_f5_verified=True) == ("NOT_CALIBRATED", "pre_f5 missing")
    assert demote.demote_only_shortlist(demote.MISSING, "DR4_INCOMPLETE", pre_f5_verified=True) == ("DR4_INCOMPLETE", "pre_f5 missing")
    assert demote.demote_only_review_kit(demote.MISSING, "UNRESOLVED", pre_f5_verified=True) == ("UNRESOLVED", "pre_f5 missing")
    # KA and KA-survey remain NOT_CALIBRATED with explicit reason.
    assert demote.demote_only_ka(demote.MISSING, "MATCH", pre_f5_verified=True) == ("NOT_CALIBRATED", "pre_f5 missing")
    assert demote.demote_only_ka("MATCH", "MATCH", pre_f5_verified=False) == ("NOT_CALIBRATED", "pre_f5 unverified")
    assert demote.demote_only_ka_survey(demote.MISSING, "DIPS_DETECTED", pre_f5_verified=True) == ("NOT_CALIBRATED", "pre_f5 missing")
    assert demote.demote_only_ka_survey("DIPS_DETECTED", "DIPS_DETECTED", pre_f5_verified=False) == ("NOT_CALIBRATED", "pre_f5 unverified")
    # Fail-closed: an already-definite per_bin failure is never softened when pre_f5 is missing/unverified.
    assert demote.demote_only_test_status(demote.MISSING, "FAILED", pre_f5_verified=True) == ("FAILED", "pre_f5 missing")
    assert demote.demote_only_tier("TIER_A_COMPLETE", "NOT_A_DIP", pre_f5_verified=False) == ("NOT_A_DIP", "pre_f5 unverified")


def test_g_demote_missing_unverified_never_definite_verdict():
    """Register future missing-to-rank functions (e.g. cat1/calibration/pre_f5_baseline.py) in demote.ORDERS/FAMILY_FUNCTIONS/UNDECIDED_MEMBERS or in this guard."""
    from cat1.calibration import demote

    definite_verdicts = frozenset({"FAILED", "NOT_A_DIP", "KNOWN_EXPLAINED", "CONSISTENT", "EXCLUDED"})
    for family, order in demote.ORDERS.items():
        ranks, fn = demote.RANKS[family], demote.FAMILY_FUNCTIONS[family]
        undecided = demote.UNDECIDED_MEMBERS[family]
        assert undecided in ranks
        assert undecided not in definite_verdicts, f"{family} undecided member {undecided!r} is a definite verdict"
        assert order[-1] not in definite_verdicts
        for per_bin in order:
            for verified in (True, False):
                res = fn(demote.MISSING, per_bin, pre_f5_verified=verified)
                assert res.reason == "pre_f5 missing"
                assert ranks[res.value] <= ranks[per_bin] and ranks[res.value] <= ranks[undecided]
                if per_bin not in definite_verdicts:
                    assert res.value not in definite_verdicts, (family, per_bin, res)
            for pre_f5 in order:
                res = fn(pre_f5, per_bin, pre_f5_verified=False)
                assert res.reason == "pre_f5 unverified"
                assert ranks[res.value] <= ranks[per_bin] and ranks[res.value] <= ranks[undecided]
                if per_bin not in definite_verdicts:
                    assert res.value not in definite_verdicts, (family, pre_f5, per_bin, res)


def test_g_demote_null_pre_f5_never_reasonless_null():
    from cat1.calibration import demote

    for family, order in demote.ORDERS.items():
        ranks, fn = demote.RANKS[family], demote.FAMILY_FUNCTIONS[family]
        for per_bin in order:
            for verified in (True, False):
                if None not in ranks:
                    with pytest.raises(ValueError):
                        fn(None, per_bin, pre_f5_verified=verified)
                else:
                    res = fn(None, per_bin, pre_f5_verified=verified)
                    assert not (res.value is None and res.reason is None), (family, per_bin, verified, res)
                    assert ranks[res.value] <= ranks[per_bin]
                    if not verified:
                        assert res.reason == demote.REASON_PRE_F5_UNVERIFIED
                    elif res.value is None:
                        assert res.reason == demote.REASON_PRE_F5_NULL
                    else:
                        assert res == demote.DemoteResult(per_bin, None) and ranks[per_bin] < ranks[None]


def test_g_review_kit_order_matches_audit_shortlist_source():
    from cat1.calibration import demote

    source_dispositions = _ast_review_kit_dispositions()
    assert set(demote.REVIEW_KIT_ORDER) == source_dispositions
    assert demote.UNDECIDED_MEMBERS["review_kit"] in source_dispositions
