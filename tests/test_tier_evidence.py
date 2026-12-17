"""Unit, red, and fail-closed monotonicity tests for E-core (cat1/tier_evidence.py)."""

import copy
import math

import numpy as np
import pytest

from cat1 import config, events, tier_evidence

SID = 9_007_199_254_741_011
BASE_TID = (1 << 56) | (1 << 15) | (4 << 12)


def _row(i, t, flux, *, err=1.0, mag=20.75, marked=False, in_window=False, mask=config.PASSED, valid=True, **extra):
    return dict(source_id=SID, transit_id=BASE_TID + i, g_time=t, g_flux=flux, g_flux_error=err,
                g_mag=mag, marked=marked, in_window=in_window, test4_mask_result=mask, valid=valid) | extra


def _scan(idx, n=config.PASSED, m=config.PASSED, tc=config.PASSED, **extra):
    return dict(source_id=SID, scan_index=idx, neighbour_result=n, moving_object_result=m,
                time_cluster_result=tc) | extra


def _baseline_rows(fluxes, *, start_id=100, start_t=100.0, mag=20.75, err=1.0):
    return [_row(start_id + i, start_t + i, f, err=err, mag=mag) for i, f in enumerate(fluxes)]


def _scatter_baseline(s_b, center=1482.6, *, mag=20.75):
    delta = center * s_b / config.MAD_SCALE
    return _baseline_rows([center - delta] * 5 + [center + delta] * 5, mag=mag)


def _eval(transits, scans, *, mark_basis="REPLAYED_DETECTOR_MARKS", **extra):
    return tier_evidence.evaluate_episode_evidence(
        dict(source_id=SID, transits=transits, scan_outcomes=scans, mark_basis=mark_basis,
             provenance_verified=True, phot_g_mean_mag=20.75, calibration_status=config.PASSED) | extra
    )


def test_scan_indices_and_structural_episode_bounds():
    times = (10.0, 10.176, 10.20, 10.25, 10.50)
    assert tier_evidence.scan_indices(times) == (1, 1, 1, 2, 3)
    # Exact float boundary: no 1e-9 roundoff tolerance in Tier-A grouping.
    assert tier_evidence.scan_indices((10.0, 10.20 + 1e-12)) == (1, 2)
    for bad in ((10.2, 10.1), (10.0, math.nan), (10.0, None), (True,)):
        with pytest.raises(ValueError):
            tier_evidence.scan_indices(bad)
    with pytest.raises(ValueError):
        tier_evidence.scan_indices((10.0,), window_d=-0.01)

    marks = [dict(transit_id=BASE_TID + i, g_time=t, marked=True, valid=True) for i, t in enumerate(times)]
    unmarked = lambda t, valid=True: dict(g_time=t, marked=False, valid=valid)
    assert tier_evidence.structural_episode_bounds([*marks, unmarked(10.21, False), unmarked(10.25), unmarked(10.1)]) == ((10.0, 10.50),)
    assert tier_evidence.structural_episode_bounds([*marks, unmarked(10.21)]) == ((10.0, 10.20), (10.25, 10.50))
    assert tier_evidence.structural_episode_bounds([unmarked(10.0)]) == ()
    with pytest.raises(ValueError):
        tier_evidence.structural_episode_bounds([dict(g_time=10.0, marked=True, valid=True, scan_index=1),
                                                 dict(g_time=10.5, marked=True, valid=True, scan_index=None)])


def test_n1_clean_scan_outcomes_and_e1_and_diagnostic_test5(monkeypatch):
    c = 1482.6
    base = _scatter_baseline(0.01, center=c)
    # Episode 1 has two passing scans; episode 2 has one FAILED scan.
    marks = [_row(1, 10.0, c * 0.8, marked=True), _row(2, 10.5, c * 0.8, marked=True), _row(3, 20.0, c * 0.8, marked=True)]
    sep = _row(50, 15.0, c, in_window=True)
    # Reproduce HEAD events.episodes counting the failed episode as REPEATED.
    head_rows = [dict(g_time=r["g_time"], marked=r["marked"], valid=True,
                      scan_index=i + 1 if r["marked"] else None) for i, r in enumerate(marks)] + [dict(g_time=15.0, marked=False, valid=True, scan_index=None)]
    assert events.episodes(head_rows) == (2, "REPEATED")
    # Post-F1: failed scan dropped, empty episode 2 dropped -> ONE_EPISODE, FAILED.
    ev = _eval(base + marks + [sep], [_scan(1, af_coherence_result=config.FAILED), _scan(2), _scan(3, m=config.FAILED)])
    assert ev.clean_scan_indices == (1, 2) and ev.n_clean_episodes == 1 and ev.clean_recurrence == "ONE_EPISODE"
    assert ev.status == config.FAILED and ev.status_ignoring_recurrence == config.PASSED
    # Unresolved Test 2 on episode 2 -> NOT_TESTABLE (never PASSED).
    ev_nt = _eval(base + marks + [sep], [_scan(1), _scan(2), _scan(3, n=config.NOT_TESTABLE)])
    assert ev_nt.status == config.NOT_TESTABLE and "veto:unresolved_scan_outcome" in ev_nt.vetoes
    # Rejected mark between clean scans 1 and 3 never becomes a separator.
    ev_nosep = _eval(base + [_row(1, 10.0, c * 0.8, marked=True), _row(2, 15.0, c, marked=True), _row(3, 20.0, c * 0.8, marked=True)],
                     [_scan(1), _scan(2, m=config.FAILED, n=config.NOT_TESTABLE), _scan(3)])
    assert ev_nosep.n_clean_episodes == 1 and ev_nosep.clean_recurrence == "ONE_EPISODE" and ev_nosep.status == config.FAILED
    # Exception E1: verified FAILED 3rd scan with unknown Test 2 does not veto two passing separated episodes.
    marks_e1 = [_row(1, 10.0, c * 0.8, marked=True), _row(2, 20.0, c * 0.8, marked=True), _row(3, 30.0, c * 0.8, marked=True)]
    ev_e1 = _eval(base + marks_e1 + [_row(50, 15.0, c, in_window=True)],
                  [_scan(1), _scan(2), _scan(3, n=config.NOT_TESTABLE, m=config.FAILED)])
    assert ev_e1.status == config.PASSED and ev_e1.clean_recurrence == "REPEATED" and ev_e1.separator_transit_ids == (BASE_TID + 50,)
    # Definite Test 4 mask on a marked transit flags the scan per PREREGISTRATION.md:45-46.
    base10 = _baseline_rows([990, 990, 990, 990, 999, 1001, 1001, 1001, 1001, 1001])
    tiny_table = ((3.25, 20.75), (math.log(1e-6), math.log(1e-6)))
    m1 = _row(1, 10.0, 988.0, marked=True)
    m2 = _row(2, 20.0, 988.0, marked=True)
    sep1 = _row(50, 15.0, 1001.0, in_window=True)
    # Probe (a): 2 scans, scan 2 has definite Test 4 mask -> 1 unflagged scan left -> FAILED (no veto).
    monkeypatch.setattr(tier_evidence, "_default_gfov_table", lambda: tiny_table)
    ev_mask_a = _eval(base10 + [m1, _row(2, 20.0, 988.0, marked=True, mask=config.FAILED), sep1],
                      [_scan(1), _scan(2)])
    assert ev_mask_a.status == config.FAILED and ev_mask_a.status_ignoring_recurrence == config.FAILED
    assert ev_mask_a.vetoes == () and ev_mask_a.clean_scan_indices == (1,)
    # Probe (b): 3rd scan masked with separator -> PASSED, matching m=FAILED (Exception E1 parity).
    m3_mask = _row(3, 30.0, 988.0, marked=True, mask=config.FAILED)
    sep2 = _row(51, 25.0, 1001.0, in_window=True)
    ev_mask_b = _eval(base10 + [m1, m2, m3_mask, sep1, sep2],
                      [_scan(1), _scan(2), _scan(3, n=config.NOT_TESTABLE)])
    assert ev_mask_b.status == config.PASSED and ev_mask_b.vetoes == () and ev_mask_b.clean_scan_indices == (1, 2)
    # Multi-transit scan with one masked transit flags the entire scan; unresolved mask still vetoes.
    ev_mask_multi = _eval(base10 + [m1, m2, _row(4, 20.05, 988.0, marked=True, mask=config.FAILED), sep1],
                          [_scan(1), _scan(2)])
    assert ev_mask_multi.status == config.FAILED and ev_mask_multi.vetoes == ()
    ev_mask_mid = _eval(base10 + [m1, _row(2, 15.0, 988.0, marked=True, mask=config.FAILED), _row(3, 20.0, 988.0, marked=True)],
                        [_scan(1), _scan(2), _scan(3)])
    assert ev_mask_mid.n_clean_episodes == 1 and ev_mask_mid.status == config.FAILED
    ev_mask_nt = _eval(base10 + [m1, _row(2, 20.0, 988.0, marked=True, mask=config.NOT_TESTABLE), sep1],
                       [_scan(1), _scan(2)])
    assert ev_mask_nt.status == config.NOT_TESTABLE and "veto:unresolved_scan_outcome" in ev_mask_nt.vetoes


def test_n2_certified_separator_and_zero_scatter_and_gap_veto():
    c = 1482.6
    base = _scatter_baseline(0.01, center=c)  # exact s_B = 0.01, 3*s_B = 0.03
    marks = [_row(1, 10.0, c * 0.8, marked=True), _row(2, 20.0, c * 0.8, marked=True)]
    # HEAD splits on a 5%-dimmed unmarked transit.
    head_rows = [dict(g_time=10.0, marked=True, valid=True, scan_index=1),
                 dict(g_time=15.0, marked=False, valid=True, scan_index=None),
                 dict(g_time=20.0, marked=True, valid=True, scan_index=2)]
    assert events.episodes(head_rows) == (2, "REPEATED")
    for flux, err, t, mask, want_eps, want_status in (
        (c * 1.00, 1.0, 15.0, config.PASSED, 2, config.PASSED),        # 0% < 3% -> split
        (c * 1.01, 1.0, 15.0, config.PASSED, 2, config.PASSED),        # -1% < 3% -> split
        (c * 0.97, 1.0, 15.0, config.PASSED, 1, config.FAILED),        # +3% >= 3% -> strict <, no split
        (c * 0.95, c * 0.03, 15.0, config.PASSED, 1, config.FAILED),   # +5% with 3% u_t -> no split (uses s_B)
        (c * 1.00, 1.0, 10.0, config.PASSED, 1, config.FAILED),        # boundary t == last_left -> no split
        (c * 1.00, 1.0, 20.0, config.PASSED, 1, config.FAILED),        # boundary t == first_right -> no split
        (c * 1.00, 1.0, 15.0, config.NOT_TESTABLE, 1, config.NOT_TESTABLE),  # unresolved mask -> C2 gap veto
    ):
        ev = _eval(base + marks + [_row(50, t, flux, err=err, in_window=True, mask=mask)], [_scan(1), _scan(2)])
        assert (ev.n_clean_episodes, ev.status) == (want_eps, want_status)
        if mask == config.NOT_TESTABLE:
            assert ev.status_ignoring_recurrence == config.PASSED and "veto:unresolved_gap_candidate" in ev.vetoes
    # Zero scatter (s_B = 0.0): d_t = 0.0 does not split; d_t = -0.01 splits.
    zero_base = _baseline_rows([1000.0] * 10)
    z_marks = [_row(1, 10.0, 800.0, marked=True), _row(2, 20.0, 800.0, marked=True)]
    assert _eval(zero_base + z_marks + [_row(50, 15.0, 1000.0, in_window=True)], [_scan(1), _scan(2)]).n_clean_episodes == 1
    assert _eval(zero_base + z_marks + [_row(50, 15.0, 1010.0, in_window=True)], [_scan(1), _scan(2)]).status == config.PASSED


def test_f1_weighted_source_depth_and_f3_episode_floor_and_median_order(monkeypatch):
    # R292_weighted_source_depth: clean [+6%, +6%, -20%] + failed [+50%] in ep1; clean [+6%] in ep2.
    c = 1482.6
    base = _scatter_baseline(0.01, center=c, mag=20.75)  # exact s_B=1% dominates u_t ~ 0.0014 -> equal weights
    marks = [
        _row(1, 10.00, c * 0.94, err=1.0, marked=True), _row(2, 10.05, c * 0.94, err=1.0, marked=True),
        _row(3, 10.10, c * 1.20, err=1.0, marked=True),  # scan 1 clean
        _row(4, 10.50, c * 0.50, err=1.0, marked=True),  # scan 2 failed (+50%)
        _row(5, 20.00, c * 0.94, err=1.0, marked=True),  # scan 3 clean in ep 2
    ]
    # Reproduce HEAD weighted depth over all 5 unmasked marks -> positive +9.6%.
    head_depth, _ = events.weighted_depth([(0.06, 0.01), (0.06, 0.01), (-0.20, 0.01), (0.50, 0.01), (0.06, 0.01)])
    assert head_depth == pytest.approx(0.096)
    ev = _eval(base + marks + [_row(50, 15.0, c, in_window=True)], [_scan(1), _scan(2, m=config.FAILED), _scan(3)])
    assert ev.clean_g_event_depth == pytest.approx(-0.005)
    assert ev.status == config.FAILED and ev.status_ignoring_recurrence == config.FAILED

    # F3 floor order: 5.5% episode, s_B=1%, two clean scans with u_t=[0.4%, 1.6%] -> 5.5 sigma (not 4.23).
    a_err = tier_evidence.additional_flux_error_gfov(20.75)
    err_04 = math.sqrt((c * 0.004) ** 2 - a_err ** 2)
    err_16 = math.sqrt((c * 0.016) ** 2 - a_err ** 2)
    f3_marks = [
        _row(1, 10.0, c * 0.945, err=err_04, marked=True), _row(2, 10.5, c * 0.945, err=err_16, marked=True),
        _row(3, 20.0, c * 0.94, err=err_04, marked=True),
    ]
    ev_f3 = _eval(base + f3_marks + [_row(50, 15.0, c, in_window=True)], [_scan(1), _scan(2), _scan(3)])
    assert ev_f3.episodes[0].significance == pytest.approx(5.5) and ev_f3.status == config.PASSED
    # Exact bit-for-bit 5.0 sigma equality: d_t=0.25, u_t=hypot(30,40)/1000=0.05 -> S_E == 5.0 -> PASSED (F3 >= 5).
    tbl_40 = ((3.25, 20.75), (math.log(40.0), math.log(40.0)))
    monkeypatch.setattr(tier_evidence, "_default_gfov_table", lambda: tbl_40)
    eq_ev = _eval(_baseline_rows([1000.0] * 10) + [_row(1, 10.0, 750.0, err=30.0, marked=True),
                  _row(2, 20.0, 750.0, err=30.0, marked=True), _row(50, 15.0, 1010.0, in_window=True)],
                  [_scan(1), _scan(2)])
    assert eq_ev.episodes[0].significance == 5.0 and eq_ev.status == config.PASSED and eq_ev.status_ignoring_recurrence == config.PASSED
    lt_ev = _eval(_baseline_rows([1000.0] * 10) + [_row(1, 10.0, 751.0, err=30.0, marked=True),
                  _row(2, 20.0, 751.0, err=30.0, marked=True), _row(50, 15.0, 1010.0, in_window=True)],
                  [_scan(1), _scan(2)])
    assert lt_ev.episodes[0].significance == pytest.approx(4.98) and lt_ev.status == config.FAILED and "episode significance below 5 sigma" in lt_ev.reasons
    gt_ev = _eval(_baseline_rows([1000.0] * 10) + [_row(1, 10.0, 749.0, err=30.0, marked=True),
                  _row(2, 20.0, 749.0, err=30.0, marked=True), _row(50, 15.0, 1010.0, in_window=True)],
                  [_scan(1), _scan(2)])
    assert gt_ev.episodes[0].significance == pytest.approx(5.02) and gt_ev.status == config.PASSED
    monkeypatch.undo()
    # Scan median order: [-2%, 0%], [6%], [7%] -> D_E = 6%.
    m_ord = [
        _row(1, 10.00, c * 1.02, marked=True), _row(2, 10.05, c, marked=True),
        _row(3, 10.50, c * 0.94, marked=True), _row(4, 11.00, c * 0.93, marked=True),
        _row(5, 20.00, c * 0.90, marked=True),
    ]
    ev_ord = _eval(base + m_ord + [_row(50, 15.0, c, in_window=True)], [_scan(1), _scan(2), _scan(3), _scan(4)])
    assert ev_ord.episodes[0].depth == pytest.approx(0.06) and ev_ord.status == config.PASSED


def test_c5_baseline_parity_and_min_sigma_and_missing_monotonicity(monkeypatch):
    # R309_baseline_parity / R302 Fixture 1: 10 PASSED + 1 row (1050).
    base10 = _baseline_rows([990, 990, 990, 990, 999, 1001, 1001, 1001, 1001, 1001])
    row11_nt = _row(110, 110.0, 1050.0, mask=config.NOT_TESTABLE)
    marks = [_row(1, 10.0, 988.0, err=1.0, marked=True), _row(2, 20.0, 988.0, err=1.0, marked=True)]
    sep = _row(50, 15.0, 1001.0, in_window=True)
    # Use tiny custom G FoV error via test-only loader seam so u_t = 0.001 < s_B, matching Fixture 1 exact numbers.
    tiny_table = ((3.25, 20.75), (math.log(1e-6), math.log(1e-6)))
    monkeypatch.setattr(tier_evidence, "_default_gfov_table", lambda: tiny_table)
    ev_nt = _eval(base10 + [row11_nt] + marks + [sep], [_scan(1), _scan(2)])
    assert ev_nt.baseline.n_baseline == 11 and ev_nt.baseline.center_flux == pytest.approx(1001.0)
    assert ev_nt.episodes[0].significance == pytest.approx(4.384376, rel=1e-4)
    assert ev_nt.status == config.NOT_TESTABLE and "veto:unresolved_baseline_candidate" in ev_nt.vetoes
    # When row 11 is definite FAILED, C5 excludes it -> 10-row baseline, S_E ~ 8.094 -> PASSED.
    row11_fail = _row(110, 110.0, 1050.0, mask=config.FAILED)
    ev_ok = _eval(base10 + [row11_fail] + marks + [sep], [_scan(1), _scan(2)])
    assert ev_ok.baseline.n_baseline == 10 and ev_ok.baseline.center_flux == pytest.approx(1000.0)
    assert ev_ok.episodes[0].significance == pytest.approx(8.093889, rel=1e-4) and ev_ok.status == config.PASSED
    # < MIN_SIGMA_BASELINE (9 rows) + guard boundary (10.5) excluded -> FAILED with center_flux None.
    guard_row = _row(120, 10.5, 1000.0)
    ev_short = _eval(base10[:9] + [guard_row] + marks + [sep], [_scan(1), _scan(2)])
    assert ev_short.baseline.n_baseline == 9 and ev_short.baseline.center_flux is None and ev_short.status == config.FAILED

    # Fail-closed monotonicity from a PASSED fixture: degrading any deciding input yields NOT_TESTABLE + named veto.
    passing_inputs = dict(source_id=SID, transits=base10 + [row11_fail] + marks + [sep],
                          scan_outcomes=[_scan(1), _scan(2)],
                          mark_basis="REPLAYED_DETECTOR_MARKS", provenance_verified=True,
                          phot_g_mean_mag=20.75, calibration_status=config.PASSED)
    assert tier_evidence.evaluate_episode_evidence(passing_inputs).status == config.PASSED
    passing_mutations = [
        (lambda d: d["transits"][10].update(test4_mask_result=config.NOT_TESTABLE), "veto:unresolved_baseline_candidate"),
        (lambda d: d["transits"][0].update(test4_mask_result=config.NOT_TESTABLE), "veto:unresolved_baseline_candidate"),
        (lambda d: d["transits"][0].update(g_flux=math.nan), "veto:unresolved_baseline_candidate"),
        (lambda d: d["transits"][0].update(g_mag=None), "veto:unresolved_baseline_g_mag"),
        (lambda d: d["transits"][0].update(g_time=None), "veto:unresolved_baseline_candidate"),
        (lambda d: d["transits"][0].update(in_window=None), "veto:unresolved_baseline_candidate"),
        (lambda d: d["transits"][0].update(valid=None), "veto:unresolved_baseline_candidate"),
        (lambda d: d["transits"][0].update(valid=False), "veto:unresolved_baseline_candidate"),
        (lambda d: d["transits"][11].update(g_flux=math.nan), "veto:uncertain_mark_invalid_photometry"),
        (lambda d: d["transits"][11].update(g_flux_error=None), "veto:uncertain_mark_invalid_photometry"),
        (lambda d: (d["transits"][11].update(g_time=None), d["scan_outcomes"].pop()), "veto:uncertain_mark_invalid_photometry"),
        (lambda d: d["transits"][11].update(test4_mask_result=config.NOT_TESTABLE), "veto:unresolved_scan_outcome"),
        (lambda d: d["transits"][13].update(test4_mask_result=config.NOT_TESTABLE), "veto:unresolved_gap_candidate"),
        (lambda d: d["transits"][13].update(g_flux=math.nan), "veto:unresolved_gap_candidate"),
        (lambda d: d["scan_outcomes"][0].update(neighbour_result=config.NOT_CALIBRATED), "veto:unresolved_scan_outcome"),
        (lambda d: d.update(mark_basis=None), "veto:provenance_unverified"),
        (lambda d: d.pop("mark_basis"), "veto:provenance_unverified"),
        (lambda d: d.update(uncertain_mark_candidates=[{"transit_id": BASE_TID + 999, "veto": "veto:uncertain_mark_absent_id"}]),
         "veto:uncertain_mark_absent_id"),
    ]
    for mutate, want_veto in passing_mutations:
        mutated = copy.deepcopy(passing_inputs)
        mutate(mutated)
        ev_mut = tier_evidence.evaluate_episode_evidence(mutated)
        assert ev_mut.status == config.NOT_TESTABLE and want_veto in ev_mut.vetoes
    # Finding 3 mutant-killing probes: in_window=None baseline row and 3 baseline rows missing g_mag.
    ev_inwin = _eval(base10 + [_row(110, 110.0, 1000.0, in_window=None)] + marks + [sep],
                     [_scan(1), _scan(2)])
    assert ev_inwin.status == config.NOT_TESTABLE and "veto:unresolved_baseline_candidate" in ev_inwin.vetoes
    base10_miss_mag = [dict(r, g_mag=None) if i < 3 else dict(r) for i, r in enumerate(base10)]
    ev_miss_mag = _eval(base10_miss_mag + marks + [sep], [_scan(1), _scan(2)])
    assert ev_miss_mag.status == config.NOT_TESTABLE and "veto:unresolved_baseline_g_mag" in ev_miss_mag.vetoes
    assert ev_miss_mag.baseline.n_missing_g_mag == 3
    # Degrading the failing outlier row (row 11) from a FAILED fixture yields NOT_TESTABLE (never PASSED).
    failing_inputs = dict(source_id=SID, transits=base10 + [_row(110, 110.0, 1050.0)] + marks + [sep],
                          scan_outcomes=[_scan(1), _scan(2)],
                          mark_basis="REPLAYED_DETECTOR_MARKS", provenance_verified=True,
                          phot_g_mean_mag=20.75, calibration_status=config.PASSED)
    assert tier_evidence.evaluate_episode_evidence(failing_inputs).status == config.FAILED
    for mutate, want_veto in (
        (lambda d: d["transits"][10].update(test4_mask_result=config.NOT_TESTABLE), "veto:unresolved_baseline_candidate"),
        (lambda d: d["transits"][10].update(g_flux=math.nan), "veto:unresolved_baseline_candidate"),
        (lambda d: d["transits"][10].update(g_mag=None), "veto:unresolved_baseline_g_mag"),
        (lambda d: d["transits"][10].update(g_time=None), "veto:unresolved_baseline_candidate"),
        (lambda d: d["transits"][10].update(in_window=None), "veto:unresolved_baseline_candidate"),
    ):
        mutated = copy.deepcopy(failing_inputs)
        mutate(mutated)
        ev_mut = tier_evidence.evaluate_episode_evidence(mutated)
        assert ev_mut.status == config.NOT_TESTABLE and want_veto in ev_mut.vetoes
    # Invalid marked photometry on a FAILED scan still vetoes (does not become verified-ineligible FAILED).
    bad_fail = _eval(base10 + [_row(1, 10.0, 800.0, marked=True), _row(2, 20.0, math.nan, marked=True)],
                     {1: _scan(1), 2: _scan(2, m=config.FAILED)})
    assert bad_fail.status == config.NOT_TESTABLE and "veto:uncertain_mark_invalid_photometry" in bad_fail.vetoes
    # Structural key/schema validation fails closed with ValueError.
    with pytest.raises(ValueError):
        _eval([_row(1, 10.0, 800.0, marked=True), _row(1, 20.0, 800.0, marked=True)], [_scan(1)])
    with pytest.raises(ValueError):
        _eval([_row(1, 10.0, 800.0, marked=True, source_id=SID + 1)], [_scan(1)])
    with pytest.raises(ValueError):
        _eval([_row(1, 10.0, 800.0, marked=True)], [_scan(2)])
    assert tier_evidence.weighted_depth(()) == (None, None)
    with pytest.raises(ValueError):
        tier_evidence.weighted_depth([(0.1, 0.0)])


def test_verified_invalid_unmarked_exclusion_and_mark_basis_provenance(monkeypatch):
    base10 = _baseline_rows([990, 990, 990, 990, 999, 1001, 1001, 1001, 1001, 1001])
    marks = [_row(1, 10.0, 988.0, marked=True), _row(2, 20.0, 988.0, marked=True)]
    sep = _row(50, 15.0, 1001.0, in_window=True)
    tiny_table = ((3.25, 20.75), (math.log(1e-6), math.log(1e-6)))
    monkeypatch.setattr(tier_evidence, "_default_gfov_table", lambda: tiny_table)
    # Finding 2 probes: verified invalid ESA transits (valid=False, non-valid G) excluded cleanly.
    inv_base = _row(200, 300.0, None, err=None, mag=None, valid=False)
    inv_gap = _row(202, 17.0, math.nan, err=math.nan, mag=math.nan, in_window=True, valid=False)
    inv_untimed = _row(203, None, None, err=None, mag=None, valid=False)
    ev_inv = _eval(base10 + [inv_base, inv_gap, inv_untimed] + marks + [sep], [_scan(1), _scan(2)])
    assert ev_inv.status == config.PASSED and ev_inv.vetoes == () and ev_inv.baseline.n_baseline == 10
    # Unknown or contradictory validity outside window/guard vetoes baseline.
    missing_valid_row = {k: v for k, v in _row(200, 300.0, 1000.0).items() if k != "valid"}
    for bad_row in (
        _row(200, 300.0, None, err=None, mag=None, valid=True),
        _row(200, 300.0, None, err=None, mag=None, valid=None),
        _row(200, 300.0, 1000.0, valid=False),
        _row(200, 300.0, 1000.0, valid=None),
        missing_valid_row,
    ):
        ev_b = _eval(base10 + [bad_row] + marks + [sep], [_scan(1), _scan(2)])
        assert ev_b.status == config.NOT_TESTABLE and "veto:unresolved_baseline_candidate" in ev_b.vetoes
    # Unknown or contradictory validity in gap vetoes gap candidate.
    for bad_gap in (
        _row(202, 17.0, math.nan, err=math.nan, mag=math.nan, in_window=True, valid=True),
        _row(202, 17.0, math.nan, err=math.nan, mag=math.nan, in_window=True, valid=None),
        _row(202, 17.0, 1001.0, in_window=True, valid=False),
        _row(202, 17.0, 1001.0, in_window=True, valid=None),
    ):
        ev_g = _eval(base10 + [bad_gap] + marks + [sep], [_scan(1), _scan(2)])
        assert ev_g.status == config.NOT_TESTABLE and "veto:unresolved_gap_candidate" in ev_g.vetoes
    # Marked row with valid=False or valid=None vetoes photometry.
    for bad_mark_valid in (False, None):
        ev_m = _eval(base10 + [marks[0], _row(2, 20.0, 988.0, marked=True, valid=bad_mark_valid), sep],
                     [_scan(1), _scan(2)])
        assert ev_m.status == config.NOT_TESTABLE and "veto:uncertain_mark_invalid_photometry" in ev_m.vetoes
    with pytest.raises(ValueError):
        tier_evidence.structural_episode_bounds([dict(g_time=10.0, marked=False, valid=None)])

    # Finding 4 probes: missing, None, or unknown mark_basis vetoes with provenance_unverified.
    ev_none_basis = _eval(base10 + marks + [sep], [_scan(1), _scan(2)], mark_basis=None)
    assert ev_none_basis.status == config.NOT_TESTABLE and ev_none_basis.status_ignoring_recurrence == config.NOT_TESTABLE
    assert "veto:provenance_unverified" in ev_none_basis.vetoes
    ev_omitted = tier_evidence.evaluate_episode_evidence(
        dict(source_id=SID, transits=base10 + marks + [sep], scan_outcomes=[_scan(1), _scan(2)],
             provenance_verified=True, phot_g_mean_mag=20.75, calibration_status=config.PASSED)
    )
    assert ev_omitted.status == config.NOT_TESTABLE and "veto:provenance_unverified" in ev_omitted.vetoes
    for bad_basis in ("EXACT", "UNKNOWN", ""):
        ev_bad = _eval(base10 + marks + [sep], [_scan(1), _scan(2)], mark_basis=bad_basis)
        assert ev_bad.status == config.NOT_TESTABLE and "veto:provenance_unverified" in ev_bad.vetoes
    with pytest.raises(ValueError):
        _eval(base10 + marks + [sep], [_scan(1), _scan(2)], mark_basis=123)
    # Unverified mark_basis with 0 marks must still veto (not become verified-ineligible FAILED).
    ev_empty_omitted = tier_evidence.evaluate_episode_evidence(
        dict(source_id=SID, transits=base10, scan_outcomes=[], provenance_verified=True,
             phot_g_mean_mag=20.75, calibration_status=config.PASSED)
    )
    assert ev_empty_omitted.status == config.NOT_TESTABLE and "veto:provenance_unverified" in ev_empty_omitted.vetoes
    for basis in sorted(tier_evidence.KNOWN_MARK_BASES):
        extra = dict(event_sign="dip") if basis == "WINDOW_TOP_N" else {}
        ev_known = _eval(base10 + marks + [sep], [_scan(1), _scan(2)], mark_basis=basis, **extra)
        assert ev_known.status == (config.FAILED if basis == "NONE" else config.PASSED)


def test_int_id_guards_collection_validation_and_numpy_scalars(monkeypatch):
    sid_exact = 4_295_806_720
    base10 = [_row(100 + i, 100.0 + i, f, source_id=sid_exact)
              for i, f in enumerate([990, 990, 990, 990, 999, 1001, 1001, 1001, 1001, 1001])]
    marks = [_row(1, 10.0, 988.0, marked=True, source_id=sid_exact),
             _row(2, 20.0, 988.0, marked=True, source_id=sid_exact)]
    sep = _row(50, 15.0, 1001.0, in_window=True, source_id=sid_exact)
    scans = [_scan(1, source_id=sid_exact), _scan(2, source_id=sid_exact)]
    tiny_table = ((3.25, 20.75), (math.log(1e-6), math.log(1e-6)))
    monkeypatch.setattr(tier_evidence, "_default_gfov_table", lambda: tiny_table)
    # Finding 6 probe: float source_id equal to int ID must raise ValueError on rows and scan outcomes.
    bad_row_sid = [_row(1, 10.0, 988.0, marked=True, source_id=float(sid_exact)), marks[1]]
    with pytest.raises(ValueError):
        _eval(base10 + bad_row_sid + [sep], scans, source_id=sid_exact)
    with pytest.raises(ValueError):
        _eval(base10 + marks + [sep], [_scan(1, source_id=float(sid_exact)), scans[1]],
              source_id=sid_exact)
    with pytest.raises(ValueError):
        _eval(base10 + marks + [sep], {1: _scan(1, source_id=sid_exact, scan_index=1.0), 2: scans[1]},
              source_id=sid_exact)
    with pytest.raises(ValueError):
        _eval(base10 + [_row(1, 10.0, 988.0, marked=True, source_id=sid_exact, transit_id=1.0), marks[1]] + [sep],
              scans, source_id=sid_exact)
    with pytest.raises(ValueError):
        tier_evidence.structural_episode_bounds([dict(transit_id=1.0, g_time=10.0, marked=True, valid=True)])
    # Finding 7 probe: non-list/tuple uncertain_mark_candidates (and bad collection types) raise ValueError.
    for bad_unc in (None, "veto:bad", 123, {"veto": "veto:bad"}):
        with pytest.raises(ValueError):
            _eval(base10 + marks + [sep], scans, source_id=sid_exact,
                  uncertain_mark_candidates=bad_unc)
    with pytest.raises(ValueError):
        _eval(None, scans, source_id=sid_exact)
    with pytest.raises(ValueError):
        _eval(base10 + marks + [sep], None, source_id=sid_exact)
    with pytest.raises(ValueError):
        tier_evidence.evaluate_episode_evidence(None)
    # Finding 8 probe: numpy.float32 photometry and numpy.int64 IDs work; bool and np.bool_ stay rejected.
    np_marks = [
        _row(1, np.float32(10.0), np.float32(988.0), err=np.float32(1.0), mag=np.float32(20.75),
             marked=True, source_id=np.int64(sid_exact), transit_id=np.int64(BASE_TID + 1)),
        _row(2, np.float64(20.0), np.float32(988.0), err=np.float32(1.0), mag=np.float32(20.75),
             marked=True, source_id=np.int64(sid_exact), transit_id=np.int64(BASE_TID + 2)),
    ]
    np_scans = [_scan(np.int64(1), source_id=np.int64(sid_exact)), _scan(np.int64(2), source_id=np.int64(sid_exact))]
    ev_np = _eval(base10 + np_marks + [sep], np_scans, source_id=np.int64(sid_exact))
    assert ev_np.status == config.PASSED and type(ev_np.source_id) is int
    assert all(type(tid) is int for ep in ev_np.episodes for tid in ep.marked_transit_ids)
    assert tier_evidence.scan_indices((np.float32(10.0), np.float32(10.5))) == (1, 2)
    with pytest.raises(ValueError):
        _eval(base10 + marks + [sep], scans, source_id=np.bool_(True))
    with pytest.raises(ValueError):
        tier_evidence.scan_indices((np.bool_(True),))
    ev_np_nan = _eval(base10 + [_row(1, 10.0, np.float32("nan"), marked=True, source_id=sid_exact), marks[1]] + [sep],
                      scans, source_id=sid_exact)
    assert ev_np_nan.status == config.NOT_TESTABLE and "veto:uncertain_mark_invalid_photometry" in ev_np_nan.vetoes
