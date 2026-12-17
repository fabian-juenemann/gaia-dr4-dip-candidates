"""Red tests, C2 veto contract, Exceptions E1/E2, and G_missing_monotonicity for E-veto."""

import ast
import copy
import math
from pathlib import Path
import random

import numpy as np
import pytest

from cat1 import config, events, tier_evidence
from conftest import cached_parse_source

REPO = Path(__file__).resolve().parents[1]
SID = 9_007_199_254_741_099
BASE_TID = (1 << 56) | (1 << 15) | (4 << 12)
TINY_TABLE = ((3.25, 20.75), (math.log(1e-6), math.log(1e-6)))
OPT2_REASON = "The marked transit has no finite paired epoch astrometry."
B10_FLUX = (990, 990, 990, 990, 999, 1001, 1001, 1001, 1001, 1001)
B12_FLUX = (990, 995, 995, 995, 998, 1000, 1000, 1002, 1005, 1005, 1005, 1010)


def _row(i, t, flux, *, err=1.0, mag=18.1237, marked=False, in_window=False, mask=config.PASSED, valid=True, **extra):
    return dict(source_id=SID, transit_id=BASE_TID + i, g_time=t, g_flux=flux, g_flux_error=err,
                g_mag=mag, marked=marked, in_window=in_window, test4_mask_result=mask, valid=valid) | extra


def _scan(idx, n=config.PASSED, m=config.PASSED, tc=config.PASSED, **extra):
    return dict(source_id=SID, scan_index=idx, neighbour_result=n, moving_object_result=m, time_cluster_result=tc) | extra


def _base(fluxes, *, mag=18.1237):
    return [_row(100 + i, 100.0 + i, f, mag=mag) for i, f in enumerate(fluxes)]


def _eval(transits, scans, *, mark_basis="CAMPAIGN_TRANSIT_LIST", **extra):
    return tier_evidence.evaluate_episode_evidence(
        dict(source_id=SID, transits=transits, scan_outcomes=scans, mark_basis=mark_basis,
             provenance_verified=True, phot_g_mean_mag=18.1237, calibration_status=config.PASSED) | extra
    )


def _counterexample_c():
    marks = [_row(1, 10.0, 800.0, err=10.0, marked=True), _row(2, 20.0, 800.0, err=10.0, marked=True), _row(3, 30.0, 990.0, err=10.0, marked=True)]
    return dict(source_id=SID, transits=_base(B12_FLUX) + marks + [_row(50, 15.0, 1000.0, in_window=True), _row(51, 25.0, 1000.0, in_window=True)],
                scan_outcomes=[_scan(1), _scan(2), _scan(3)], mark_basis="CAMPAIGN_TRANSIT_LIST",
                provenance_verified=True, phot_g_mean_mag=18.1237, calibration_status=config.PASSED)


def test_r309_mark_membership_counterexample_c_and_variants(monkeypatch):
    monkeypatch.setattr(tier_evidence, "_default_gfov_table", lambda: TINY_TABLE)
    data = _counterexample_c()
    ev_full = tier_evidence.evaluate_episode_evidence(data)
    assert ev_full.baseline.center_flux == pytest.approx(1000.0) and ev_full.baseline.scatter == pytest.approx(0.007413, rel=1e-4)
    assert [e.significance for e in ev_full.episodes] == pytest.approx([20.0, 20.0, 1.0], rel=1e-4)
    assert ev_full.status == config.FAILED and ev_full.status_ignoring_recurrence == config.FAILED
    # Reproduce HEAD events.mark dropping invalid 3rd listed mark so remaining [20, 20] would pass.
    rows_nan = copy.deepcopy(data["transits"])
    rows_nan[14]["g_flux"], rows_nan[14]["valid"] = None, False
    cand = dict(source_id=SID, transit_id=None, listed_transit_ids=[BASE_TID + 1, BASE_TID + 2, BASE_TID + 3],
                original_marked=3, event_window_source="campaign")
    assert events.mark(rows_nan, {r["transit_id"]: r for r in rows_nan}, cand, [])[0] == {BASE_TID + 1, BASE_TID + 2}
    # C2: NaN g_flux or missing g_flux_error on 3rd mark -> NOT_TESTABLE, never PASSED.
    for field, bad_val in (("g_flux", math.nan), ("g_flux_error", None)):
        d_bad = copy.deepcopy(data); d_bad["transits"][14][field] = bad_val
        ev_bad = tier_evidence.evaluate_episode_evidence(d_bad)
        assert ev_bad.status == config.NOT_TESTABLE and ev_bad.status_ignoring_recurrence == config.NOT_TESTABLE
        assert "veto:uncertain_mark_invalid_photometry" in ev_bad.vetoes
    # Variants (v1) absent listed ID and (v2) missing g_flux_error via uncertain_mark_candidates.
    for defect, want in (("absent_id", "veto:uncertain_mark_absent_id"), ("missing_g_flux_error", "veto:uncertain_mark_invalid_photometry")):
        ev_c = _eval(data["transits"][:14] + data["transits"][15:], [_scan(1), _scan(2)],
                     uncertain_mark_candidates=[{"transit_id": BASE_TID + 3, "selection_basis": "CAMPAIGN_TRANSIT_LIST", "defect": defect}])
        assert ev_c.status == config.NOT_TESTABLE and ev_c.status_ignoring_recurrence == config.NOT_TESTABLE and want in ev_c.vetoes
    # Variant (v3): WINDOW_TOP_N, WINDOW_ALL, WINDOW_FEWER with invalid in-window/untimed row or missing event_sign.
    base2 = data["transits"][:14] + [data["transits"][15]]
    bad_inwin = _row(70, 22.0, math.nan, err=math.nan, mag=None, in_window=True, valid=False)
    bad_untimed = _row(71, None, None, err=None, mag=None, in_window=None, valid=False)
    for basis in ("WINDOW_TOP_N", "WINDOW_ALL", "WINDOW_FEWER"):
        sign_kw = dict(event_sign="dip") if basis == "WINDOW_TOP_N" else {}
        for extra_row in (bad_inwin, bad_untimed):
            ev_w = _eval(base2 + [extra_row], [_scan(1), _scan(2)], mark_basis=basis, **sign_kw)
            assert ev_w.status == config.NOT_TESTABLE and ev_w.status_ignoring_recurrence == config.NOT_TESTABLE
            assert "veto:uncertain_mark_window_invalid" in ev_w.vetoes
        ev_w1 = _eval(data["transits"][:13] + [bad_inwin], [_scan(1)], mark_basis=basis, **sign_kw)
        assert ev_w1.status == config.NOT_TESTABLE and "veto:uncertain_mark_window_invalid" in ev_w1.vetoes
    for bad_sign_kw in ({}, dict(event_sign=None), dict(event_sign=""), dict(event_sign="non_variable_dynamical")):
        ev_nosign = _eval(base2, [_scan(1), _scan(2)], mark_basis="WINDOW_TOP_N", **bad_sign_kw)
        assert ev_nosign.status == config.NOT_TESTABLE and ev_nosign.status_ignoring_recurrence == config.NOT_TESTABLE
        assert "veto:uncertain_mark_window_invalid" in ev_nosign.vetoes
    ev_bright = _eval(base2, [_scan(1), _scan(2)], mark_basis="WINDOW_TOP_N", event_sign="brightening")
    assert "veto:uncertain_mark_window_invalid" not in ev_bright.vetoes
    for bad_cand in (["not-a-dict"], [{"transit_id": 1.0, "defect": "absent_id"}]):
        with pytest.raises(ValueError):
            _eval(base2, [_scan(1), _scan(2)], uncertain_mark_candidates=bad_cand)


def test_r302_baseline_coupling_fixtures_1_to_5_and_r309_baseline_parity(monkeypatch):
    # Fixture 1 (Significance flip) + R309_baseline_parity.
    b10 = _base(B10_FLUX)
    m_f1, sep_f1 = [_row(1, 10.0, 988.0, marked=True), _row(2, 20.0, 988.0, marked=True)], _row(50, 15.0, 1001.0, in_window=True)
    monkeypatch.setattr(tier_evidence, "_default_gfov_table", lambda: TINY_TABLE)
    ev1_10, ev1_11, ev1_nt = [
        _eval(b10 + [_row(110, 110.0, 1050.0, mask=mk)] + m_f1 + [sep_f1], [_scan(1), _scan(2)])
        for mk in (config.FAILED, config.PASSED, config.NOT_TESTABLE)
    ]
    assert ev1_10.status == config.PASSED and ev1_10.episodes[0].significance == pytest.approx(8.094, rel=1e-3)
    assert ev1_11.status == config.FAILED and ev1_11.episodes[0].significance == pytest.approx(4.384, rel=1e-3)
    assert (ev1_nt.baseline.center_flux, ev1_nt.baseline.scatter, ev1_nt.clean_g_event_depth,
            ev1_nt.episodes[0].significance) == pytest.approx((ev1_11.baseline.center_flux, ev1_11.baseline.scatter,
            ev1_11.clean_g_event_depth, ev1_11.episodes[0].significance))
    assert ev1_nt.status == config.NOT_TESTABLE and ev1_nt.status_ignoring_recurrence == config.NOT_TESTABLE
    assert "veto:unresolved_baseline_candidate" in ev1_nt.vetoes
    # Fixture 2 (Counterexample A) & Fixture 3 (Counterexample B).
    m_f2 = [_row(1, 10.0, 900.0, marked=True), _row(2, 20.0, 997.0, marked=True),
            _row(3, 30.0, 900.0, marked=True), _row(4, 31.0, 900.0, marked=True)]
    gaps_f2, s4 = [_row(50, 15.0, 1000.0, in_window=True), _row(51, 25.0, 994.0, in_window=True)], [_scan(i) for i in range(1, 5)]
    ev2_11 = _eval(b10 + [_row(110, 110.0, 1050.0)] + m_f2 + gaps_f2, s4)
    ev2_10 = _eval(b10 + [_row(110, 110.0, 1050.0, mask=config.FAILED)] + m_f2 + gaps_f2, s4)
    assert ev2_11.status == config.FAILED and [e.significance for e in ev2_11.episodes] == pytest.approx([34.062, 1.349, 34.062], rel=1e-3)
    assert ev2_10.status == config.PASSED and [e.significance for e in ev2_10.episodes] == pytest.approx([67.449, 67.449], rel=1e-3)
    b10_b = _base((980, 980, 980, 1000, 1000, 1000, 1000, 1000, 1020, 1020))
    m_f3, sep_f3 = [_row(1, 10.0, 800.0, err=10.0, marked=True), _row(2, 20.0, 800.0, err=10.0, marked=True)], _row(50, 15.0, 990.0, in_window=True)
    ev3_11 = _eval(b10_b + [_row(110, 110.0, 1000.0)] + m_f3 + [sep_f3], [_scan(1), _scan(2)])
    ev3_10 = _eval(b10_b + [_row(110, 110.0, 1000.0, mask=config.FAILED)] + m_f3 + [sep_f3], [_scan(1), _scan(2)])
    assert ev3_11.status == config.FAILED and ev3_11.clean_recurrence == "ONE_EPISODE"
    assert ev3_10.status == config.PASSED and [e.significance for e in ev3_10.episodes] == pytest.approx([13.490, 13.490], rel=1e-3)
    for b_rows, rest, scans, flx in ((b10, m_f2 + gaps_f2, s4, 1050.0), (b10_b, m_f3 + [sep_f3], [_scan(1), _scan(2)], 1000.0)):
        for bad11 in (_row(110, 110.0, flx, mask=config.NOT_TESTABLE), _row(110, 110.0, math.nan)):
            ev_b = _eval(b_rows + [bad11] + rest, scans)
            assert ev_b.status == config.NOT_TESTABLE and "veto:unresolved_baseline_candidate" in ev_b.vetoes
    monkeypatch.undo()
    # Fixture 4 (Exception E2): 4 rows g_mag=18.1237 + 6 rows g_mag=None (verified g_flux>0), real ESA table -> PASSED.
    f4_fluxes = (990, 995, 995, 998, 1000, 1000, 1002, 1005, 1005, 1010)
    b_f4 = [_row(100 + i, 100.0 + i, f, mag=(18.1237 if i >= 6 else None)) for i, f in enumerate(f4_fluxes)]
    m_f4, sep_f4 = [_row(1, 10.0, 800.0, marked=True), _row(2, 20.0, 800.0, marked=True)], _row(50, 15.0, 1005.0, in_window=True)
    ev4 = _eval(b_f4 + m_f4 + [sep_f4], [_scan(1), _scan(2)])
    assert ev4.status == config.PASSED and ev4.status_ignoring_recurrence == config.PASSED and ev4.vetoes == ()
    assert ev4.baseline.n_missing_g_mag == 6 and ev4.episodes[0].significance == pytest.approx(26.980, rel=1e-3)
    # Variants (4b) missing flux+mag, (4c) marginal S_E=5.0 crossing, all-missing g_mag, and mixed-sign depth crossing.
    ev4b = _eval(b_f4 + [_row(120, 120.0, math.nan, mag=None)] + m_f4 + [sep_f4], [_scan(1), _scan(2)])
    assert ev4b.status == config.NOT_TESTABLE and "veto:unresolved_baseline_candidate" in ev4b.vetoes
    assert tier_evidence.additional_flux_error_gfov(3.25) == pytest.approx(9645255.81, rel=1e-5)
    b_marg = [_row(100 + i, 100.0 + i, 1000.0, mag=(18.1273 if i < 4 else None)) for i in range(10)]
    ev4c = _eval(b_marg + [_row(1, 10.0, 977.495, marked=True), _row(2, 20.0, 977.495, marked=True),
                 _row(50, 15.0, 1010.0, in_window=True)], [_scan(1), _scan(2)])
    assert ev4c.episodes[0].significance > 5.0 and ev4c.status == config.NOT_TESTABLE and "veto:unresolved_baseline_g_mag" in ev4c.vetoes
    ev4_all = _eval([_row(100 + i, 100.0 + i, f, mag=None) for i, f in enumerate(f4_fluxes)] + m_f4 + [sep_f4], [_scan(1), _scan(2)])
    assert ev4_all.status == config.NOT_TESTABLE and "veto:unresolved_baseline_g_mag" in ev4_all.vetoes
    m_mix = [_row(1, 10.0, 940.0, marked=True), _row(2, 10.05, 940.0, marked=True),
             _row(3, 10.10, 1179.9, marked=True), _row(4, 20.0, 940.0, marked=True)]
    ev4_mix = _eval(b_marg + m_mix + [_row(50, 15.0, 1010.0, in_window=True)], [_scan(1), _scan(2)])
    assert ev4_mix.clean_g_event_depth > 0.0 and ev4_mix.status == config.NOT_TESTABLE and "veto:unresolved_baseline_g_mag" in ev4_mix.vetoes
    # MEDIUM 2(a): nonzero scatter 0 < s_B < u_t with nominal S_E >= 5 and S_E(u_hi) < 5 (kills sig_e_hi = scatter).
    b_nz_marg = [_row(100 + i, 100.0 + i, 999.0 if i < 5 else 1001.0, mag=(18.1273 if i < 4 else None)) for i in range(10)]
    ev4_nz_marg = _eval(
        b_nz_marg + [_row(1, 10.0, 977.495, marked=True), _row(2, 20.0, 977.495, marked=True), _row(50, 15.0, 1000.0, in_window=True)],
        [_scan(1), _scan(2)],
    )
    assert 0.0 < ev4_nz_marg.baseline.scatter < 0.00449 and ev4_nz_marg.episodes[0].significance > 5.0
    assert ev4_nz_marg.status == config.NOT_TESTABLE and ev4_nz_marg.status_ignoring_recurrence == config.NOT_TESTABLE
    assert "veto:unresolved_baseline_g_mag" in ev4_nz_marg.vetoes
    # MEDIUM 2(b): E2 + unresolved gap where scan 3 has sig >= 5 at u_lo but < 5 at u_hi (kills sig_j = max(scatter, min(u_lo))).
    ev4_e2_gap = _eval(
        b_nz_marg + [
            _row(1, 10.0, 800.0, marked=True), _row(2, 11.0, 800.0, marked=True),
            _row(50, 15.0, 1000.0, in_window=True, mask=config.NOT_TESTABLE),
            _row(3, 20.0, 977.495, marked=True),
            _row(51, 25.0, 1000.0, in_window=True),
            _row(4, 30.0, 800.0, marked=True),
        ],
        [_scan(1), _scan(2), _scan(3), _scan(4)],
    )
    assert ev4_e2_gap.status == config.NOT_TESTABLE and ev4_e2_gap.status_ignoring_recurrence == config.NOT_TESTABLE
    assert ev4_e2_gap.vetoes == ("veto:unresolved_gap_candidate",)
    # LOW 3(a): n_eps = 1 E2 fixture asserts status_ignoring_recurrence == PASSED.
    ev4_one_ep = _eval(b_f4 + m_f4, [_scan(1), _scan(2)])
    assert ev4_one_ep.n_clean_episodes == 1 and ev4_one_ep.clean_recurrence == "ONE_EPISODE"
    assert ev4_one_ep.status == config.NOT_TESTABLE and ev4_one_ep.status_ignoring_recurrence == config.PASSED
    # Separate conservative E2 columns: nominal sigma/significance/depth_error stay C5 nominal; conservative_* use max/min with E2 u_hi.
    ev4_u_hi = _eval(
        b_nz_marg + [_row(1, 10.0, 970.0, marked=True), _row(2, 20.0, 970.0, marked=True), _row(50, 15.0, 1000.0, in_window=True)],
        [_scan(1), _scan(2)],
    )
    bounds_nz = [(18.1273, 18.1273) if i < 4 else tier_evidence.dr4_g_mag_interval(999.0 if i < 5 else 1001.0) for i in range(10)]
    add_hi_nz = tier_evidence.additional_flux_error_gfov(sorted(a for a, _ in bounds_nz)[4] * 0.5 + sorted(a for a, _ in bounds_nz)[5] * 0.5)
    add_nom_nz = tier_evidence.additional_flux_error_gfov(18.1273)
    u_hi_nz = math.hypot(1.0, add_hi_nz) / 1000.0
    u_nom_nz = math.hypot(1.0, add_nom_nz) / 1000.0
    assert ev4_u_hi.status == config.PASSED and ev4_u_hi.status_ignoring_recurrence == config.PASSED and ev4_u_hi.vetoes == ()
    assert ev4_u_hi.episodes[0].sigma == pytest.approx(u_nom_nz, rel=1e-9)
    assert ev4_u_hi.episodes[0].significance == pytest.approx(0.03 / u_nom_nz, rel=1e-9)
    assert ev4_u_hi.episodes[0].conservative_sigma == pytest.approx(u_hi_nz, rel=1e-9) and ev4_u_hi.episodes[0].conservative_sigma > u_nom_nz
    assert ev4_u_hi.episodes[0].conservative_significance == pytest.approx(0.03 / u_hi_nz, rel=1e-9)
    assert ev4_u_hi.conservative_min_episode_significance == pytest.approx(0.03 / u_hi_nz, rel=1e-9)
    assert ev4_u_hi.clean_g_event_depth_error == pytest.approx(u_nom_nz / math.sqrt(2.0), rel=1e-9)
    assert ev4_u_hi.conservative_clean_g_event_depth_error == pytest.approx(u_hi_nz / math.sqrt(2.0), rel=1e-9)
    assert ev4_u_hi.conservative_clean_g_event_depth_error > ev4_u_hi.clean_g_event_depth_error
    # Fixture 5 (Conservative-veto control + Exception E1).
    b12 = _base(B12_FLUX)
    ev5_bad = _eval(b12 + [_row(130, 130.0, math.nan, mag=None)] + m_f4 + [sep_f4], [_scan(1), _scan(2)])
    assert ev5_bad.status == config.NOT_TESTABLE and "veto:unresolved_baseline_candidate" in ev5_bad.vetoes
    ev5_e1 = _eval(b12 + m_f4 + [_row(3, 30.0, 990.0, marked=True), sep_f4, _row(51, 25.0, 1005.0, in_window=True)],
                   [_scan(1), _scan(2), _scan(3, n=config.NOT_TESTABLE, m=config.FAILED)])
    assert ev5_e1.status == config.PASSED and ev5_e1.vetoes == () and ev5_e1.clean_scan_indices == (1, 2)


def test_r292_deciding_unknowns_joint_gap_option2_d12_and_status_ignoring_recurrence(monkeypatch):
    monkeypatch.setattr(tier_evidence, "_default_gfov_table", lambda: TINY_TABLE)
    b12 = _base(B12_FLUX)
    m2, sep1 = [_row(1, 10.0, 800.0, err=10.0, marked=True), _row(2, 20.0, 800.0, err=10.0, marked=True)], _row(50, 15.0, 1000.0, in_window=True)
    for f3 in (800.0, 990.0):
        ev = _eval(b12 + m2 + [_row(3, 30.0, f3, err=10.0, marked=True), sep1, _row(51, 25.0, 1000.0, in_window=True)],
                   [_scan(1), _scan(2), _scan(3, n=config.NOT_TESTABLE)])
        assert ev.status == config.NOT_TESTABLE and ev.status_ignoring_recurrence == config.NOT_TESTABLE
        assert "veto:unresolved_scan_outcome" in ev.vetoes
    # Option 2, NOT_CALIBRATED, D12 interim, and verified F5 row-B3 failure precedence.
    ev_opt2 = _eval(b12 + m2 + [sep1], [_scan(1, n=config.NOT_TESTABLE, neighbour_reason=OPT2_REASON),
                                        _scan(2, n=config.NOT_TESTABLE, neighbour_reason=OPT2_REASON)])
    assert ev_opt2.status == config.NOT_TESTABLE and ev_opt2.status_ignoring_recurrence == config.NOT_TESTABLE
    assert ev_opt2.clean_scan_indices == () and ev_opt2.vetoes == ("veto:option2_no_paired_astrometry",)
    # LOW 3(b): Option 2 combined with another NOT_TESTABLE deciding test emits both reason codes.
    ev_opt2_both = _eval(b12 + m2 + [sep1], [_scan(1, n=config.NOT_TESTABLE, neighbour_reason=OPT2_REASON, m=config.NOT_TESTABLE),
                                             _scan(2)])
    assert ev_opt2_both.status == config.NOT_TESTABLE and ev_opt2_both.status_ignoring_recurrence == config.NOT_TESTABLE
    assert ev_opt2_both.vetoes == ("veto:option2_no_paired_astrometry", "veto:unresolved_scan_outcome")
    assert "veto:option2_no_paired_astrometry" in ev_opt2_both.reasons and "veto:unresolved_scan_outcome" in ev_opt2_both.reasons
    ev_opt2_fail = _eval(b12 + m2 + [sep1], [_scan(1, n=config.NOT_TESTABLE, neighbour_reason=OPT2_REASON, m=config.FAILED),
                                             _scan(2, n=config.NOT_TESTABLE, neighbour_reason=OPT2_REASON)])
    assert ev_opt2_fail.status == config.FAILED and ev_opt2_fail.status_ignoring_recurrence == config.FAILED
    ev_nc = _eval(b12 + m2 + [sep1], [_scan(1, tc=config.NOT_CALIBRATED), _scan(2)])
    assert ev_nc.status == config.NOT_TESTABLE and "veto:not_calibrated_bin" in ev_nc.vetoes
    ev_d12 = _eval(b12 + m2 + [sep1], [_scan(1), _scan(2)], pooled_calibration_failed=True)
    assert ev_d12.status == config.NOT_TESTABLE and ev_d12.status_ignoring_recurrence == config.NOT_TESTABLE
    assert tier_evidence.D12_INTERIM_REASON in ev_d12.reasons
    ev_b3 = _eval(b12 + m2 + [sep1], [_scan(1, n=config.NOT_TESTABLE, neighbour_reason=OPT2_REASON), _scan(2)],
                  pooled_calibration_failed=True, verified_source_failure_reasons=("F5 row-B3 fixed failure",))
    assert ev_b3.status == config.FAILED and ev_b3.status_ignoring_recurrence == config.FAILED
    # Verified ONE_EPISODE vs separator-only NOT_TESTABLE vs R292_joint_gap_invariance ([10, 10, 1, 10, 10]).
    ev_one = _eval(b12 + m2, [_scan(1), _scan(2, n=config.NOT_TESTABLE)])
    assert ev_one.status == config.FAILED and ev_one.status_ignoring_recurrence == config.NOT_TESTABLE
    ev_sep = _eval(b12 + m2 + [_row(50, 15.0, 1000.0, in_window=True, mask=config.NOT_TESTABLE)], [_scan(1), _scan(2)])
    assert ev_sep.status == config.NOT_TESTABLE and ev_sep.status_ignoring_recurrence == config.PASSED
    m5 = [_row(i, t, f, err=10.0, marked=True) for i, t, f in ((1, 10.0, 900.0), (2, 11.0, 900.0), (3, 20.0, 990.0), (4, 30.0, 900.0), (5, 31.0, 900.0))]
    s5 = [_scan(i) for i in range(1, 6)]
    ev_jf = _eval(b12 + m5 + [_row(50, 15.0, 1000.0, in_window=True), _row(51, 25.0, 1000.0, in_window=True)], s5)
    ev_jn = _eval(b12 + m5 + [_row(50, 15.0, 1000.0, in_window=True, mask=config.NOT_TESTABLE), _row(51, 25.0, 1000.0, in_window=True, mask=config.NOT_TESTABLE)], s5)
    assert ev_jf.status == config.FAILED and ev_jf.status_ignoring_recurrence == config.FAILED
    assert ev_jn.status == config.NOT_TESTABLE and ev_jn.status_ignoring_recurrence == config.NOT_TESTABLE and "veto:unresolved_gap_candidate" in ev_jn.vetoes


def test_truncated_or_malformed_gfov_table_path_fails_closed(tmp_path):
    """LOW 4: truncated real-format or malformed gfov_table_path vetoes with provenance_unverified."""
    real_lines = (REPO / "cat1" / "data" / "AdditionalErrorsGfov.csv").read_text(encoding="ascii").splitlines()
    b12 = _base(B12_FLUX)
    m2, sep1 = [_row(1, 10.0, 800.0, err=10.0, marked=True), _row(2, 20.0, 800.0, err=10.0, marked=True)], _row(50, 15.0, 1000.0, in_window=True)
    for name, lines in (
        ("trunc_one_row.csv", real_lines[:2]),
        ("trunc_mid_row.csv", real_lines[:2] + ["3.75"]),
        ("bad_header.csv", ["gfov_mag,WrongErrorCol", "3.25,9645255.81", "3.75,4716708.35"]),
    ):
        p = tmp_path / name
        p.write_text("\n".join(lines) + "\n", encoding="ascii")
        ev = _eval(b12 + m2 + [sep1], [_scan(1), _scan(2)], gfov_table_path=p)
        assert ev.status == config.NOT_TESTABLE and ev.status_ignoring_recurrence == config.NOT_TESTABLE
        assert "veto:provenance_unverified" in ev.vetoes
    with pytest.raises(ValueError, match="Truncated"):
        tier_evidence._parse_gfov_error_csv("\n".join(real_lines[:2] + ["3.75"]) + "\n", "trunc_mid_row.csv")


def test_g_missing_monotonicity_guard_across_all_veto_inputs(monkeypatch):
    rank = {config.FAILED: 0, config.NOT_TESTABLE: 1, config.PASSED: 2}
    read_keys = set(tier_evidence.VETO_INPUT_SPECS.keys())

    m5 = [_row(i, t, f, err=10.0, marked=True) for i, t, f in ((1, 10.0, 900.0), (2, 11.0, 900.0), (3, 20.0, 990.0), (4, 30.0, 900.0), (5, 31.0, 900.0))]
    non_passing = [
        _counterexample_c(),
        dict(source_id=SID, transits=_base(B10_FLUX) + [_row(110, 110.0, 1050.0), _row(1, 10.0, 988.0, marked=True), _row(2, 20.0, 988.0, marked=True), _row(50, 15.0, 1001.0, in_window=True)],
             scan_outcomes=[_scan(1), _scan(2)], mark_basis="REPLAYED_DETECTOR_MARKS",
             provenance_verified=True, phot_g_mean_mag=18.1237, calibration_status=config.PASSED),
        dict(source_id=SID, transits=_base(B12_FLUX) + m5 + [_row(50, 15.0, 1000.0, in_window=True), _row(51, 25.0, 1000.0, in_window=True)],
             scan_outcomes=[_scan(i) for i in range(1, 6)], mark_basis="REPLAYED_DETECTOR_MARKS",
             provenance_verified=True, phot_g_mean_mag=18.1237, calibration_status=config.PASSED),
    ]
    monkeypatch.setattr(tier_evidence, "_default_gfov_table", lambda: TINY_TABLE)
    for fixture in non_passing:
        ev0 = tier_evidence.evaluate_episode_evidence(fixture)
        assert ev0.status != config.PASSED and ev0.status_ignoring_recurrence != config.PASSED
        for key in sorted(read_keys):
            for mode in ("delete", "none"):
                mut = copy.deepcopy(fixture)
                mut.pop(key, None) if mode == "delete" else mut.__setitem__(key, None)
                try:
                    ev_m = tier_evidence.evaluate_episode_evidence(mut)
                except ValueError:
                    continue
                assert ev_m.status != config.PASSED and ev_m.status_ignoring_recurrence != config.PASSED
        for idx in range(len(fixture["transits"])):
            for field, val in (("g_flux", math.nan), ("g_flux_error", None), ("g_mag", None),
                               ("test4_mask_result", config.NOT_TESTABLE), ("in_window", None), ("valid", None)):
                mut = copy.deepcopy(fixture); mut["transits"][idx][field] = val
                ev_m = tier_evidence.evaluate_episode_evidence(mut)
                assert ev_m.status != config.PASSED and ev_m.status_ignoring_recurrence != config.PASSED
        for s_idx in range(len(fixture["scan_outcomes"])):
            for field in tier_evidence.DECIDING_SCAN_TESTS:
                for val in (None, "", config.NOT_TESTABLE, config.NOT_CALIBRATED):
                    mut = copy.deepcopy(fixture); mut["scan_outcomes"][s_idx][field] = val
                    ev_m = tier_evidence.evaluate_episode_evidence(mut)
                    assert ev_m.status != config.PASSED and ev_m.status_ignoring_recurrence != config.PASSED
    monkeypatch.undo()
    passed = dict(source_id=SID, transits=_base(B12_FLUX) + [_row(1, 10.0, 800.0, marked=True),
                  _row(2, 20.0, 800.0, marked=True), _row(50, 15.0, 1000.0, in_window=True)],
                  scan_outcomes=[_scan(1), _scan(2)], mark_basis="WINDOW_TOP_N", event_sign="dip",
                  provenance_verified=True, phot_g_mean_mag=18.12, calibration_status=config.PASSED)
    ev_pass = tier_evidence.evaluate_episode_evidence(passed)
    assert rank[ev_pass.status] == 2 and rank[ev_pass.status_ignoring_recurrence] == 2
    for mutate in (
        lambda d: d.update(mark_basis=None), lambda d: d.update(provenance_verified=False), lambda d: d.update(provenance_verified=None),
        lambda d: d.update(phot_g_mean_mag=None), lambda d: d.update(phot_g_mean_mag=math.nan),
        lambda d: d.update(gfov_table_path="/nonexistent/AdditionalErrorsGfov.csv"), lambda d: d.update(event_sign=None),
        lambda d: d.update(not_calibrated_bin=True), lambda d: d.update(calibration_status=config.NOT_CALIBRATED),
        lambda d: d.update(pooled_calibration_failed=True), lambda d: d.update(d12_pooled_failure=True),
        lambda d: d.update(uncertain_mark_candidates=[{"transit_id": BASE_TID + 9, "defect": "absent_id"}]),
        lambda d: d["transits"][0].update(test4_mask_result=config.NOT_TESTABLE), lambda d: d["transits"][0].update(g_flux=math.nan),
        lambda d: d["transits"][0].update(g_time=None), lambda d: d["transits"][0].update(in_window=None), lambda d: d["transits"][0].update(valid=None),
        lambda d: d["transits"][12].update(g_flux=math.nan), lambda d: d["transits"][12].update(g_flux_error=None),
        lambda d: d["transits"][12].update(test4_mask_result=config.NOT_TESTABLE), lambda d: d["transits"][14].update(test4_mask_result=config.NOT_TESTABLE),
        lambda d: d["transits"][14].update(g_flux=math.nan), lambda d: d["scan_outcomes"][0].update(neighbour_result=config.NOT_TESTABLE),
        lambda d: d["scan_outcomes"][0].update(moving_object_result=None), lambda d: d["scan_outcomes"][0].update(time_cluster_result=config.NOT_CALIBRATED),
        lambda d: d["transits"].append(_row(99, 12.0, math.nan, err=math.nan, mag=None, in_window=True, valid=False)),
    ):
        mut = copy.deepcopy(passed); mutate(mut)
        ev_m = tier_evidence.evaluate_episode_evidence(mut)
        assert rank[ev_m.status] < 2 and ev_m.vetoes


def _r354_probe_record():
    """Exact r354 finding 1 probe: 5 bright rows with g_mag + 5 faint rows with g_mag=None."""
    mag_1002 = config.GAIA_DR4_ZP_G_V34 - 2.5 * math.log10(1002.0)
    b_rows = [
        _row(100 + i, 100.0 + i, 1002.0 if i < 5 else 998.0, mag=(mag_1002 if i < 5 else None))
        for i in range(10)
    ]
    add_nom = tier_evidence.additional_flux_error_gfov(mag_1002)
    u_nom = math.hypot(1.0, add_nom) / 1000.0
    f_mark = 1000.0 * (1.0 - 5.0 * u_nom * (1.0 - 2e-4))
    marks = [_row(1, 10.0, f_mark, marked=True), _row(2, 20.0, f_mark, marked=True)]
    sep = _row(50, 15.0, 1000.0, in_window=True)
    rec = dict(
        source_id=SID,
        transits=b_rows + marks + [sep],
        scan_outcomes=[_scan(1), _scan(2)],
        mark_basis="CAMPAIGN_TRANSIT_LIST",
        provenance_verified=True,
        phot_g_mean_mag=mag_1002,
        calibration_status=config.PASSED,
    )
    return rec, u_nom


def test_r354_finding1_e2_never_softens_nominal_and_random_baseline_property():
    rec, u_nom = _r354_probe_record()
    ev = tier_evidence.evaluate_episode_evidence(rec)
    assert ev.status == config.FAILED and ev.status_ignoring_recurrence == config.FAILED
    assert "episode significance below 5 sigma" in ev.reasons
    assert ev.episodes[0].sigma == pytest.approx(u_nom, rel=1e-9)
    assert ev.episodes[0].significance == pytest.approx(5.0 * (1.0 - 2e-4), rel=1e-9)
    assert ev.episodes[0].conservative_sigma is not None and ev.episodes[0].conservative_sigma >= ev.episodes[0].sigma
    assert ev.episodes[0].conservative_significance is not None
    assert ev.episodes[0].conservative_significance <= ev.episodes[0].significance
    assert ev.conservative_clean_g_event_depth_error is not None
    assert ev.conservative_clean_g_event_depth_error >= ev.clean_g_event_depth_error
    assert ev.conservative_min_episode_significance is not None
    assert ev.conservative_min_episode_significance <= ev.min_episode_significance

    rng = random.Random(20261208)
    checked_e2 = 0
    for trial in range(120):
        c_flux = 10.0 ** rng.uniform(2.0, 4.7)
        spread = rng.uniform(0.0005, 0.015)
        n_base = rng.randint(10, 16)
        fluxes = [c_flux * (1.0 + rng.uniform(-spread, spread)) for _ in range(n_base)]
        n_miss = rng.randint(1, n_base - 1)
        miss_idx = set(rng.sample(range(n_base), n_miss))
        zp = rng.uniform(config.GAIA_DR4_ZP_G_V34, config.GAIA_DR4_ZP_G_V35)
        b_rows = [
            _row(100 + i, 100.0 + i, f, err=c_flux * 0.001,
                 mag=(None if i in miss_idx else zp - 2.5 * math.log10(f)))
            for i, f in enumerate(fluxes)
        ]
        present_mags = [r["g_mag"] for r in b_rows if r["g_mag"] is not None]
        med_m = sorted(present_mags)[len(present_mags) // 2]
        add_nom = tier_evidence.additional_flux_error_gfov(med_m)
        u_approx = max(spread * 1.5, math.hypot(c_flux * 0.001, add_nom) / c_flux)
        scale = rng.choice((4.995, 5.005, 8.0, 15.0))
        depth = min(0.8, scale * u_approx)
        f_mark = c_flux * (1.0 - depth)
        marks = [_row(1, 10.0, f_mark, err=c_flux * 0.001, marked=True),
                 _row(2, 20.0, f_mark, err=c_flux * 0.001, marked=True)]
        sep = _row(50, 15.0, c_flux * (1.0 + spread + 0.02), err=c_flux * 0.001, in_window=True)
        ev_r = tier_evidence.evaluate_episode_evidence(dict(
            source_id=SID, transits=b_rows + marks + [sep], scan_outcomes=[_scan(1), _scan(2)],
            mark_basis="CAMPAIGN_TRANSIT_LIST", provenance_verified=True, phot_g_mean_mag=med_m,
            calibration_status=config.PASSED,
        ))
        if ev_r.conservative_min_episode_significance is not None:
            checked_e2 += 1
            for ep in ev_r.episodes:
                assert ep.conservative_sigma >= ep.sigma
                assert ep.conservative_significance <= ep.significance
            assert ev_r.conservative_min_episode_significance <= ev_r.min_episode_significance
            assert ev_r.conservative_clean_g_event_depth_error >= ev_r.clean_g_event_depth_error
        if ev_r.status == config.PASSED:
            assert ev_r.min_episode_significance >= config.TIER_A_EPISODE_MIN_SIGMA
            if ev_r.conservative_min_episode_significance is not None:
                assert ev_r.conservative_min_episode_significance >= config.TIER_A_EPISODE_MIN_SIGMA
    assert checked_e2 >= 30


def test_r354_finding3_gfov_sha256_and_realistic_truncations(tmp_path):
    """MEDIUM 3 + LOW 4: pinned SHA-256 and independent structural checks reject realistic truncations."""
    real_path = REPO / "cat1" / "data" / "AdditionalErrorsGfov.csv"
    real_lines = real_path.read_text(encoding="ascii").splitlines()
    idx_1825 = next(i for i, line in enumerate(real_lines) if line.startswith("18.25,"))
    cut_inside_1825 = "\n".join(real_lines[:idx_1825] + ["18.25,4.1"]) + "\n"
    cut_after_1825 = "\n".join(real_lines[: idx_1825 + 1]) + "\n"
    cut_inside_last = "\n".join(real_lines[:-1] + ["20.75,1.81"]) + "\n"
    cut_last_hi = "\n".join(real_lines[:-1] + ["20.75,1.8111288420435656,20.5,2"]) + "\n"
    altered_err = "\n".join(real_lines[:-1] + ["20.75,1.8111288420435655,20.5,21.0"]) + "\n"

    b12 = _base(B12_FLUX)
    m2 = [_row(1, 10.0, 800.0, err=10.0, marked=True), _row(2, 20.0, 800.0, err=10.0, marked=True)]
    sep1 = _row(50, 15.0, 1000.0, in_window=True)
    for name, text in (
        ("cut_inside_1825.csv", cut_inside_1825),
        ("cut_after_1825.csv", cut_after_1825),
        ("cut_inside_last.csv", cut_inside_last),
        ("cut_last_hi.csv", cut_last_hi),
        ("altered_err.csv", altered_err),
    ):
        p = tmp_path / name
        p.write_text(text, encoding="ascii")
        with pytest.raises(ValueError, match="SHA-256"):
            tier_evidence.read_gfov_error_table(p)
        ev = tier_evidence.evaluate_episode_evidence(dict(
            source_id=SID, transits=b12 + m2 + [sep1], scan_outcomes=[_scan(1), _scan(2)],
            mark_basis="CAMPAIGN_TRANSIT_LIST", provenance_verified=True, phot_g_mean_mag=18.1237,
            calibration_status=config.PASSED, gfov_table_path=p,
        ))
        assert ev.status == config.NOT_TESTABLE and ev.status_ignoring_recurrence == config.NOT_TESTABLE
        assert "veto:provenance_unverified" in ev.vetoes

    # Independent structural parser catches truncations and bad bin edges without SHA-256.
    for text in (cut_inside_1825, cut_after_1825, cut_inside_last, cut_last_hi):
        with pytest.raises(ValueError):
            tier_evidence._parse_gfov_error_csv(text, "probe.csv")
    bad_lo = "\n".join(real_lines[:-1] + ["20.75,1.8111288420435656,20.4,21.0"]) + "\n"
    bad_first = "\n".join([real_lines[0], "3.5,9645255.810758168,3.25,3.75", *real_lines[2:]]) + "\n"
    for text in (bad_lo, bad_first):
        with pytest.raises(ValueError):
            tier_evidence._parse_gfov_error_csv(text, "probe.csv")


PARSER_ALLOWLIST = frozenset((
    "parse_veto_inputs",
    "_parse_transit_row",
    "_parse_scan_outcomes",
    "_parse_uncertain_mark",
    "_parse_gfov_error_csv",
    "structural_episode_bounds",
))


def _str_key_accesses(func_node):
    """Collect (lineno, kind, key) for .get(<str>), [<str>], and '<str>' in/not in x inside func_node."""
    hits = []
    for sub in ast.walk(func_node):
        if (isinstance(sub, ast.Call) and isinstance(sub.func, ast.Attribute) and sub.func.attr == "get"
                and sub.args and isinstance(sub.args[0], ast.Constant) and isinstance(sub.args[0].value, str)):
            hits.append((sub.lineno, "get(str)", sub.args[0].value))
        elif isinstance(sub, ast.Subscript) and isinstance(sub.slice, ast.Constant) and isinstance(sub.slice.value, str):
            hits.append((sub.lineno, "subscript[str]", sub.slice.value))
        elif isinstance(sub, ast.Compare):
            for left, op in zip([sub.left, *sub.comparators[:-1]], sub.ops):
                if isinstance(op, (ast.In, ast.NotIn)) and isinstance(left, ast.Constant) and isinstance(left.value, str):
                    hits.append((sub.lineno, "str_in", left.value))
    return hits


def _find_record_access_violations(source_text, *, validator_name="parse_veto_inputs"):
    """AST guard (r359 LOW 3): flag .get(<str>), [<str>], '<str> in x' outside PARSER_ALLOWLIST and verified_inputs escapes."""
    tree = cached_parse_source(source_text)
    record_names = {"record", "verified_inputs"}
    violations = []
    validator_keys = set()
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef):
            continue
        for sub in ast.walk(node):
            is_get = isinstance(sub, ast.Call) and isinstance(sub.func, ast.Attribute) and sub.func.attr == "get"
            is_sub = isinstance(sub, ast.Subscript)
            is_in = isinstance(sub, ast.Compare) and any(isinstance(op, (ast.In, ast.NotIn)) for op in sub.ops)
            if isinstance(sub, ast.Call):
                call_args = [a.value if isinstance(a, ast.Starred) else a for a in sub.args]
                call_args.extend(kw.value for kw in sub.keywords)
                if any(isinstance(a, ast.Name) and a.id == "verified_inputs" for a in call_args):
                    if not (isinstance(sub.func, ast.Name) and sub.func.id == validator_name):
                        violations.append((node.name, sub.lineno, "verified_inputs_arg"))
            if node.name == validator_name:
                if is_get and isinstance(sub.func.value, ast.Name) and sub.func.value.id in record_names:
                    assert sub.args and isinstance(sub.args[0], ast.Constant) and isinstance(sub.args[0].value, str)
                    validator_keys.add(sub.args[0].value)
                elif is_sub and isinstance(sub.value, ast.Name) and sub.value.id in record_names:
                    assert isinstance(sub.slice, ast.Constant) and isinstance(sub.slice.value, str)
                    validator_keys.add(sub.slice.value)
                elif is_in and any(isinstance(c, ast.Name) and c.id in record_names for c in sub.comparators):
                    assert isinstance(sub.left, ast.Constant) and isinstance(sub.left.value, str)
                    validator_keys.add(sub.left.value)
            else:
                if is_get and isinstance(sub.func.value, ast.Name) and sub.func.value.id in record_names:
                    violations.append((node.name, sub.lineno, "record.get"))
                elif is_sub and isinstance(sub.value, ast.Name) and sub.value.id in record_names:
                    violations.append((node.name, sub.lineno, "record[]"))
                elif is_in and any(isinstance(c, ast.Name) and c.id in record_names for c in sub.comparators):
                    violations.append((node.name, sub.lineno, "in record"))
        if node.name not in PARSER_ALLOWLIST:
            for lineno, kind, _ in _str_key_accesses(node):
                violations.append((node.name, lineno, kind))
    return validator_keys, violations


def _find_closed_schema_parser_violations(source_text, *, helper_name="_reject_unknown_keys"):
    """AST guard (point 1): every parse_veto_inputs / _parse_* function must invoke helper_name."""
    tree = cached_parse_source(source_text)
    parser_keys = {}
    violations = []
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef):
            continue
        if node.name != "parse_veto_inputs" and not node.name.startswith("_parse_"):
            continue
        calls_helper = any(
            isinstance(sub, ast.Call) and isinstance(sub.func, ast.Name) and sub.func.id == helper_name
            for sub in ast.walk(node)
        )
        if not calls_helper:
            violations.append((node.name, node.lineno, f"missing_{helper_name}"))
        parser_keys[node.name] = {key for _, _, key in _str_key_accesses(node)}
    return parser_keys, violations


def test_typed_input_boundary_ast_and_full_mutation_guards():
    """Items 1 & 2: one typed validator boundary, AST isolation guard, explicit calibration, full key mutations."""
    src = (REPO / "cat1" / "tier_evidence.py").read_text(encoding="utf-8")
    validator_keys, violations = _find_record_access_violations(src)
    assert violations == []
    declared_keys = set(tier_evidence.VETO_INPUT_SPECS.keys())
    assert validator_keys == declared_keys
    assert tier_evidence.VetoInputs.__dataclass_params__.frozen is True
    for key, spec in tier_evidence.VETO_INPUT_SPECS.items():
        assert spec.key == key and spec.allowed_type and spec.allowed_values
        assert spec.on_absent and spec.on_none and spec.default_safety_rationale
    # Planted-violation self-tests for the AST guard.
    _, bad_v1 = _find_record_access_violations("def evaluate_episode_evidence(verified_inputs):\n    return verified_inputs.get('x')\n")
    _, bad_v2 = _find_record_access_violations("def _evaluate_veto_inputs(inp):\n    return inp['mark_basis']\n")
    assert bad_v1 and bad_v2

    passed = dict(
        source_id=SID,
        transits=_base(B12_FLUX) + [_row(1, 10.0, 800.0, marked=True), _row(2, 20.0, 800.0, marked=True),
                                    _row(50, 15.0, 1000.0, in_window=True)],
        scan_outcomes=[_scan(1), _scan(2)],
        mark_basis="WINDOW_TOP_N",
        event_sign="dip",
        provenance_verified=True,
        phot_g_mean_mag=18.12,
        calibration_status=config.PASSED,
    )
    ev_pass = tier_evidence.evaluate_episode_evidence(passed)
    assert ev_pass.status == config.PASSED and ev_pass.status_ignoring_recurrence == config.PASSED

    # Explicit calibration status required (D12 = (a) strict, Q1 NOT_CALIBRATED rule).
    for mode in ("delete", "none"):
        mut = copy.deepcopy(passed)
        mut.pop("calibration_status", None) if mode == "delete" else mut.__setitem__("calibration_status", None)
        ev_nc = tier_evidence.evaluate_episode_evidence(mut)
        assert ev_nc.status == config.NOT_TESTABLE and ev_nc.status_ignoring_recurrence == config.NOT_TESTABLE
        assert "veto:not_calibrated_bin" in ev_nc.vetoes

    # r354 finding 2: numpy.bool_, "true", 1, 0 rejected on every boolean key (never fail open).
    for bkey in ("provenance_verified", "not_calibrated_bin", "pooled_calibration_failed",
                 "d12_pooled_failure", "verified_source_failed", "gfov_table_missing",
                 "option2_no_paired_astrometry"):
        for bad_val in (np.bool_(True), np.bool_(False), "true", "false", 1, 0, math.nan, object()):
            mut = copy.deepcopy(passed)
            mut[bkey] = bad_val
            with pytest.raises(ValueError):
                tier_evidence.evaluate_episode_evidence(mut)

    # Full mutation guard across EVERY declared key (zero blanket optional exemptions).
    rank = {config.FAILED: 0, config.NOT_TESTABLE: 1, config.PASSED: 2}
    sentinel_absent = object()
    mutations = (
        ("absent", sentinel_absent),
        ("none", None),
        ("nan", math.nan),
        ("np_true", np.bool_(True)),
        ("np_false", np.bool_(False)),
        ("str_true", "true"),
        ("int_1", 1),
        ("object", object()),
    )
    for key in sorted(declared_keys):
        spec = tier_evidence.VETO_INPUT_SPECS[key]
        for label, val in mutations:
            mut = copy.deepcopy(passed)
            if val is sentinel_absent:
                mut.pop(key, None)
            else:
                mut[key] = val
            try:
                ev_m = tier_evidence.evaluate_episode_evidence(mut)
            except ValueError:
                continue
            assert rank[ev_m.status] <= rank[ev_pass.status], f"{key}={label} softened status"
            assert rank[ev_m.status_ignoring_recurrence] <= rank[ev_pass.status_ignoring_recurrence]
            if label == "absent" and spec.on_absent != "optional_default":
                assert rank[ev_m.status] < 2 and rank[ev_m.status_ignoring_recurrence] < 2, f"{key} absent gave PASSED"
            if label == "none" and spec.on_none != "optional_default":
                assert rank[ev_m.status] < 2 and rank[ev_m.status_ignoring_recurrence] < 2, f"{key}=None gave PASSED"
            if label not in ("absent", "none") and not (key == "phot_g_mean_mag" and label == "int_1"):
                assert rank[ev_m.status] < 2 and rank[ev_m.status_ignoring_recurrence] < 2, f"{key}={label} gave PASSED"

    # Non-passing fixtures (F3 failure + veto fixtures) must never become PASSED under wrong-type mutations.
    non_passing = [
        _r354_probe_record()[0],
        dict(passed, pooled_calibration_failed=True),
        dict(passed, not_calibrated_bin=True),
        dict(passed, calibration_status=config.NOT_CALIBRATED),
    ]
    for fx in non_passing:
        ev0 = tier_evidence.evaluate_episode_evidence(fx)
        assert ev0.status != config.PASSED
        for key in sorted(declared_keys):
            for label, val in mutations[2:]:  # nan, np_true, np_false, str_true, int_1, object
                mut = copy.deepcopy(fx)
                mut[key] = val
                try:
                    ev_m = tier_evidence.evaluate_episode_evidence(mut)
                except ValueError:
                    continue
                assert ev_m.status != config.PASSED and ev_m.status_ignoring_recurrence != config.PASSED


def _passed_guard_record():
    return dict(
        source_id=SID,
        transits=_base(B12_FLUX) + [_row(1, 10.0, 800.0, marked=True), _row(2, 20.0, 800.0, marked=True),
                                    _row(50, 15.0, 1000.0, in_window=True)],
        scan_outcomes=[_scan(1), _scan(2)],
        mark_basis="WINDOW_TOP_N",
        event_sign="dip",
        provenance_verified=True,
        phot_g_mean_mag=18.12,
        calibration_status=config.PASSED,
    )


def test_r359_probe_p1_unknown_keys_and_low4_blank_reasons():
    """Red-first test: r359 probe p1 (misspelt failure flags) and LOW 4 (blank failure reasons) raise ValueError."""
    passed = _passed_guard_record()
    assert tier_evidence.evaluate_episode_evidence(passed).status == config.PASSED
    for key, val in (
        ("pooled_calibration_failure", True),
        ("verified_source_failure", True),
        ("verified_source_failed_reasons", ["F5 failure"]),
        ("gfov_missing", True),
        ("not_calibrated", True),
    ):
        mut = copy.deepcopy(passed)
        mut[key] = val
        with pytest.raises(ValueError, match="Unknown key"):
            tier_evidence.evaluate_episode_evidence(mut)
    for bad_reasons in ([" "], [""], ["\t\n"], ["F5 row-B3 failure", "  "]):
        mut = copy.deepcopy(passed)
        mut["verified_source_failure_reasons"] = bad_reasons
        with pytest.raises(ValueError):
            tier_evidence.evaluate_episode_evidence(mut)


def test_r359_probe_p2_gfov_table_removed_from_public_input():
    """Red-first test: r359 probe p2 (truncated 18.25,4.1 table via public gfov_table key) raises ValueError."""
    real_path = REPO / "cat1" / "data" / "AdditionalErrorsGfov.csv"
    real_lines = real_path.read_text(encoding="ascii").splitlines()
    idx_1825 = next(i for i, line in enumerate(real_lines) if line.startswith("18.25,"))
    trunc_rows = real_lines[1:idx_1825] + ["18.25,4.1"]
    trunc_table = (
        tuple(float(line.split(",")[0]) for line in trunc_rows),
        tuple(math.log(float(line.split(",")[1])) for line in trunc_rows),
    )
    u_full = math.hypot(1.0, tier_evidence.additional_flux_error_gfov(18.12)) / 1000.0
    f_mark = 1000.0 * (1.0 - 4.999 * u_full)
    b12_p2 = [_row(100 + i, 100.0 + i, 999.0 if i < 6 else 1001.0, mag=18.12) for i in range(12)]
    p2_rec = dict(
        source_id=SID,
        transits=b12_p2 + [_row(1, 10.0, f_mark, mag=18.12, marked=True), _row(2, 20.0, f_mark, mag=18.12, marked=True),
                           _row(50, 15.0, 1000.0, mag=18.12, in_window=True)],
        scan_outcomes=[_scan(1), _scan(2)],
        mark_basis="CAMPAIGN_TRANSIT_LIST",
        provenance_verified=True,
        phot_g_mean_mag=18.12,
        calibration_status=config.PASSED,
    )
    ev_p2_full = tier_evidence.evaluate_episode_evidence(p2_rec)
    assert ev_p2_full.status == config.FAILED and ev_p2_full.status_ignoring_recurrence == config.FAILED
    assert "episode significance below 5 sigma" in ev_p2_full.reasons
    assert ev_p2_full.episodes[0].significance == pytest.approx(4.999, rel=1e-6)
    for extra in (
        dict(gfov_table=trunc_table),
        dict(gfov_table=trunc_table, gfov_table_path=real_path),
        dict(gfov_table=tier_evidence.read_gfov_error_table()),
    ):
        with pytest.raises(ValueError, match="Unknown key"):
            tier_evidence.evaluate_episode_evidence(dict(p2_rec, **extra))
    assert "gfov_table" not in tier_evidence.VETO_INPUT_SPECS


def test_r359_probe_p3_ast_and_closed_schema_key_mutation_guards():
    """Red-first test: r359 probe p3 (LOW 3), point 1 shared helper AST guard, and point 3 key mutations."""
    src = (REPO / "cat1" / "tier_evidence.py").read_text(encoding="utf-8")
    _, access_violations = _find_record_access_violations(src)
    assert access_violations == []
    p3_src = (
        "def _extra_flag(raw):\n"
        "    return raw.get('pooled_calibration_failed')\n"
        "def evaluate_episode_evidence(verified_inputs):\n"
        "    _extra_flag(verified_inputs)\n"
        "    return _evaluate_veto_inputs(parse_veto_inputs(verified_inputs))\n"
    )
    _, p3_hits = _find_record_access_violations(p3_src)
    assert any(fn == "_extra_flag" and kind == "get(str)" for fn, _, kind in p3_hits)
    assert any(fn == "evaluate_episode_evidence" and kind == "verified_inputs_arg" for fn, _, kind in p3_hits)
    _, sub_hits = _find_record_access_violations("def _helper(raw):\n    return raw['mark_basis']\n")
    _, in_hits = _find_record_access_violations("def _helper(raw):\n    return 'not_calibrated_bin' in raw\n")
    assert any(kind == "subscript[str]" for _, _, kind in sub_hits)
    assert any(kind == "str_in" for _, _, kind in in_hits)

    parser_keys, parser_violations = _find_closed_schema_parser_violations(src)
    assert parser_violations == []
    assert set(parser_keys) == set(tier_evidence.CLOSED_SCHEMA_KEYS)
    for pname, declared in tier_evidence.CLOSED_SCHEMA_KEYS.items():
        assert parser_keys[pname] == set(declared), f"{pname}: {parser_keys[pname]} != {set(declared)}"
    _, bad_parser = _find_closed_schema_parser_violations("def _parse_extra_row(row):\n    return row.get('x')\n")
    assert bad_parser == [("_parse_extra_row", 1, "missing__reject_unknown_keys")]

    def _misspell(key, declared):
        for cand in (f"{key}_typo", f"{key}s", key[:-1] if len(key) > 1 else f"{key}_x"):
            if cand not in declared:
                yield cand

    passed = _passed_guard_record()
    for key in sorted(tier_evidence.VETO_INPUT_KEYS):
        for bad_key in _misspell(key, tier_evidence.VETO_INPUT_KEYS):
            mut = copy.deepcopy(passed)
            mut[bad_key] = True
            with pytest.raises(ValueError, match="Unknown key"):
                tier_evidence.evaluate_episode_evidence(mut)
    with pytest.raises(ValueError, match="Unknown key"):
        tier_evidence.evaluate_episode_evidence(passed | {1: True})

    for key in sorted(tier_evidence.TRANSIT_ROW_KEYS):
        for bad_key in _misspell(key, tier_evidence.TRANSIT_ROW_KEYS):
            mut = copy.deepcopy(passed)
            mut["transits"][0][bad_key] = True
            with pytest.raises(ValueError, match="Unknown key"):
                tier_evidence.evaluate_episode_evidence(mut)

    for key in sorted(tier_evidence.SCAN_OUTCOME_KEYS):
        for bad_key in _misspell(key, tier_evidence.SCAN_OUTCOME_KEYS):
            mut_list = copy.deepcopy(passed)
            mut_list["scan_outcomes"][0][bad_key] = config.FAILED
            with pytest.raises(ValueError, match="Unknown key"):
                tier_evidence.evaluate_episode_evidence(mut_list)
            mut_dict = copy.deepcopy(passed)
            mut_dict["scan_outcomes"] = {1: dict(mut_dict["scan_outcomes"][0], **{bad_key: config.FAILED}),
                                         2: mut_dict["scan_outcomes"][1]}
            with pytest.raises(ValueError, match="Unknown key"):
                tier_evidence.evaluate_episode_evidence(mut_dict)

    for key in sorted(tier_evidence.UNCERTAIN_MARK_KEYS):
        for bad_key in _misspell(key, tier_evidence.UNCERTAIN_MARK_KEYS):
            mut = copy.deepcopy(passed)
            mut["uncertain_mark_candidates"] = [{"transit_id": BASE_TID + 9, "defect": "absent_id", bad_key: "x"}]
            with pytest.raises(ValueError, match="Unknown key"):
                tier_evidence.evaluate_episode_evidence(mut)


def test_complete_fixtures_parity_with_ffac34a(monkeypatch):
    """Point 5 parity test: complete fixtures match ffac34a results exactly (real table and test seam)."""
    ev_p = tier_evidence.evaluate_episode_evidence(_passed_guard_record())
    assert (ev_p.status, ev_p.status_ignoring_recurrence, ev_p.vetoes, ev_p.n_clean_scans,
            ev_p.n_clean_episodes, ev_p.clean_recurrence) == (config.PASSED, config.PASSED, (), 2, 2, "REPEATED")
    assert (ev_p.baseline.center_flux, ev_p.baseline.scatter, ev_p.clean_g_event_depth,
            ev_p.clean_g_event_depth_error, ev_p.min_episode_significance) == pytest.approx(
        (1000.0, 0.007413, 0.2, 0.005241782568935876, 26.979630379063803), rel=1e-12
    )
    # Explicit verified gfov_table_path gives bit-for-bit identical result to bundled default.
    ev_path = tier_evidence.evaluate_episode_evidence(
        dict(_passed_guard_record(), gfov_table_path=REPO / "cat1" / "data" / "AdditionalErrorsGfov.csv")
    )
    assert ev_path == ev_p

    ev_r354 = tier_evidence.evaluate_episode_evidence(_r354_probe_record()[0])
    assert (ev_r354.status, ev_r354.status_ignoring_recurrence, ev_r354.vetoes) == (config.FAILED, config.FAILED, ())
    assert (ev_r354.clean_g_event_depth, ev_r354.clean_g_event_depth_error, ev_r354.min_episode_significance,
            ev_r354.conservative_clean_g_event_depth_error, ev_r354.conservative_min_episode_significance) == pytest.approx(
        (0.022538778641148505, 0.003188102263816483, 4.999, 0.003188102263816483, 4.999), rel=1e-12
    )

    f4_fluxes = (990, 995, 995, 998, 1000, 1000, 1002, 1005, 1005, 1010)
    b_f4 = [_row(100 + i, 100.0 + i, f, mag=(18.1237 if i >= 6 else None)) for i, f in enumerate(f4_fluxes)]
    m_f4, sep_f4 = [_row(1, 10.0, 800.0, marked=True), _row(2, 20.0, 800.0, marked=True)], _row(50, 15.0, 1005.0, in_window=True)
    ev_f4 = _eval(b_f4 + m_f4 + [sep_f4], [_scan(1), _scan(2)])
    assert (ev_f4.status, ev_f4.status_ignoring_recurrence, ev_f4.vetoes) == (config.PASSED, config.PASSED, ())
    assert (ev_f4.clean_g_event_depth_error, ev_f4.min_episode_significance,
            ev_f4.conservative_clean_g_event_depth_error, ev_f4.conservative_min_episode_significance) == pytest.approx(
        (0.005241782568935876, 26.979630379063803, 0.005241782568935876, 26.979630379063803), rel=1e-12
    )

    # Diagnostic Test 5 (af_coherence_result) is declared & typed (non-str rejected) and preserves E1 PASSED parity.
    ev_e1 = _eval(_base(B12_FLUX) + m_f4 + [_row(3, 30.0, 990.0, marked=True), sep_f4, _row(51, 25.0, 1005.0, in_window=True)],
                  [_scan(1, af_coherence_result=config.FAILED), _scan(2), _scan(3, n=config.NOT_TESTABLE, m=config.FAILED)])
    assert (ev_e1.status, ev_e1.vetoes, ev_e1.clean_scan_indices) == (config.PASSED, (), (1, 2))
    assert ev_e1.min_episode_significance == pytest.approx(26.979630379063803, rel=1e-12)
    with pytest.raises(ValueError):
        _eval(_base(B12_FLUX) + m_f4 + [sep_f4], [_scan(1, af_coherence_result=123), _scan(2)])

    with monkeypatch.context() as mp:
        mp.setattr(tier_evidence, "_default_gfov_table", lambda: TINY_TABLE)
        ev_c = tier_evidence.evaluate_episode_evidence(_counterexample_c())
        assert (ev_c.status, ev_c.status_ignoring_recurrence, ev_c.vetoes, ev_c.n_clean_scans,
                ev_c.n_clean_episodes) == (config.FAILED, config.FAILED, (), 3, 3)
        assert (ev_c.clean_g_event_depth, ev_c.clean_g_event_depth_error, ev_c.min_episode_significance) == pytest.approx(
            (0.13666666666666663, 0.0057735026918962875, 1.0), rel=1e-12
        )
