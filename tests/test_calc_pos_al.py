"""Tests and repo guards for cat1.calc_pos_al (owner decision PC1 (a), Eq. 75 / Eq. D.5)."""

from __future__ import annotations

import json
import math
import os
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
REALDATA_DIR = Path(os.environ.get("PC1E_REALDATA_DIR", "/work/realdata/pc1e"))

# Reference values for synthetic unit tests:
# J2017.5 - J2010.0 = 7.5 Julian years = 236,682,000,000,000,000 ns.
_NS_PER_JYEAR = 365.25 * 86400.0 * 1e9
_J2017_5_NS = 236_682_000_000_000_000
_TAU_A_S = 499.004783836156
_AU_KM = 149_597_870.7
_MAS_TO_RAD = math.pi / (180.0 * 3600.0 * 1000.0)


def _sample_source(**overrides):
    row = {
        "source_id": 1234567890123456789,
        "astrometry_origin": "all_source_astrometry",
        "astrometric_params": 95,
        "ra": 269.4481673936808,
        "dec": 4.743738348584006,
        "ref_epoch": 2017.5,
        "pmra": -801.669,
        "pmdec": 10364.275,
        "parallax": 546.911,
        "pseudocolour": 1.254,
        "nu_eff_used_in_astrometry": 1.2606357,
        "rv_used_in_astrometry": -110.506,
    }
    row.update(overrides)
    return row


def _sample_epoch(**overrides):
    # Transit 1.5 Julian years after J2017.5, with 4.86 s CCD spacing.
    t0 = _J2017_5_NS + int(1.5 * _NS_PER_JYEAR)
    row = {
        "source_id": 1234567890123456789,
        "ra0": 269.4481673936808,
        "dec0": 4.743738348584006,
        "obs_time_tcb": [t0 + i * 4_860_000_000 for i in range(10)],
        "obs_time_bary_corr": -347_572_404_224.0,
        "scan_pos_angle": [-160.865 - i * 2.5e-4 for i in range(10)],
        "parallax_factor_al": 0.15611150860786438,
        "colour_factor_al": [6.3, 6.2, 5.0, 3.0, 2.3, 1.2, 0.2, -0.6, -1.5, -1.0],
        "nu_eff_used_in_astrometry": 1.2606357,
    }
    row.update(overrides)
    return row


def test_eq75_6p_exact_formula_with_perspective_and_colour_sign():
    from cat1.calc_pos_al import calc_pos_al_eq75

    src = _sample_source()
    ep = _sample_epoch()
    res = calc_pos_al_eq75(ep, src)
    assert res.available is True
    assert res.reason is None
    assert res.solution_params == 95
    assert res.astrometry_origin == "all_source_astrometry"
    assert res.values_mas is not None and len(res.values_mas) == 10

    dt_s = ep["obs_time_bary_corr"] * 1e-9
    fr = -dt_s / _TAU_A_S
    mu_r_rad_yr = (src["rv_used_in_astrometry"] * (365.25 * 86400.0) / _AU_KM) * (src["parallax"] * _MAS_TO_RAD)
    dnu = src["pseudocolour"] - ep["nu_eff_used_in_astrometry"]
    for k in range(10):
        tau = ((ep["obs_time_tcb"][k] - _J2017_5_NS) + ep["obs_time_bary_corr"]) / _NS_PER_JYEAR
        th = math.radians(ep["scan_pos_angle"][k])
        num = tau * (math.sin(th) * src["pmra"] + math.cos(th) * src["pmdec"]) + ep["parallax_factor_al"] * src["parallax"]
        den = 1.0 + tau * mu_r_rad_yr + fr * (src["parallax"] * _MAS_TO_RAD)
        expected = num / den - ep["colour_factor_al"][k] * dnu
        assert res.values_mas[k] == pytest.approx(expected, rel=0.0, abs=1e-12)
        # Perspective denominator must have measurable non-linear effect (> 1 mas) on Barnard-like star.
        linear = num - ep["colour_factor_al"][k] * dnu
        assert abs(res.values_mas[k] - linear) > 0.5


def test_eq75_5p_zero_colour_term_and_nonzero_reference_offset():
    from cat1.calc_pos_al import calc_pos_al_eq75

    # Shift (ra, dec) by +100 mas North and +50 mas East of (ra0, dec0) at dec=0.
    d_mas = 100.0
    a_mas = 50.0
    src = _sample_source(
        astrometric_params=31,
        ra=120.0 + a_mas / 3_600_000.0,
        dec=0.0 + d_mas / 3_600_000.0,
        pmra=10.0,
        pmdec=-20.0,
        parallax=5.0,
        pseudocolour=None,
        nu_eff_used_in_astrometry=None,
        rv_used_in_astrometry=0.0,
    )
    ep = _sample_epoch(
        ra0=120.0,
        dec0=0.0,
        obs_time_tcb=[_J2017_5_NS] * 10,
        obs_time_bary_corr=0.0,
        scan_pos_angle=[90.0, 0.0, 90.0, 180.0, 270.0, 45.0, 0.0, 0.0, 0.0, 0.0],
        parallax_factor_al=0.0,
        colour_factor_al=None,
        nu_eff_used_in_astrometry=None,
    )
    res = calc_pos_al_eq75(ep, src)
    assert res.available is True
    assert res.solution_params == 31
    # At tau=0, fw=0, fr=0: w = a_ep * sin(theta) + d_ep * cos(theta).
    assert res.values_mas[1] == pytest.approx(d_mas, abs=1e-6)       # theta=0 (North) -> +d_ep
    assert res.values_mas[2] == pytest.approx(a_mas, abs=1e-6)       # theta=90 (East) -> +a_ep
    assert res.values_mas[3] == pytest.approx(-d_mas, abs=1e-6)      # theta=180 (South) -> -d_ep
    assert res.values_mas[4] == pytest.approx(-a_mas, abs=1e-6)      # theta=270 (West) -> -a_ep
    assert res.values_mas[5] == pytest.approx((a_mas + d_mas) / math.sqrt(2.0), abs=1e-6)


def test_eq75_partial_ccd_nulls_and_row4_missing_af9():
    from cat1.calc_pos_al import calc_pos_al_eq75

    src = _sample_source()
    ep = _sample_epoch()
    ep["obs_time_tcb"] = list(ep["obs_time_tcb"])
    ep["scan_pos_angle"] = list(ep["scan_pos_angle"])
    ep["colour_factor_al"] = list(ep["colour_factor_al"])
    ep["obs_time_tcb"][0] = None          # SM missing
    ep["scan_pos_angle"][9] = float("nan")  # Row 4 AF9 missing
    ep["colour_factor_al"][5] = None      # AF5 colour factor missing
    res = calc_pos_al_eq75(ep, src)
    assert res.available is True
    assert res.values_mas[0] is None
    assert res.values_mas[5] is None
    assert res.values_mas[9] is None
    for idx in (1, 2, 3, 4, 6, 7, 8):
        assert res.values_mas[idx] is not None and math.isfinite(res.values_mas[idx])


def test_fail_closed_two_parameter_solution():
    from cat1.calc_pos_al import REASON_TWO_PARAMETER, calc_pos_al_eq75

    src = _sample_source(astrometric_params=3, pmra=None, pmdec=None, parallax=None, pseudocolour=None)
    res = calc_pos_al_eq75(_sample_epoch(), src)
    assert res.available is False
    assert res.values_mas is None
    assert res.reason == REASON_TWO_PARAMETER
    assert res.solution_params == 3


@pytest.mark.parametrize("origin,expected_reason", [
    ("gaia_source_environment", "astrometry_origin_not_all_source_astrometry"),
    ("nss_two_body_orbit", "astrometry_origin_not_all_source_astrometry"),
    ("nss_acceleration_astro", "astrometry_origin_not_all_source_astrometry"),
    ("nss_vim_fl", "astrometry_origin_not_all_source_astrometry"),
    ("crowded_field_source", "astrometry_origin_not_all_source_astrometry"),
    (None, "missing_astrometry_origin"),
    ("", "missing_astrometry_origin"),
])
def test_fail_closed_non_all_source_astrometry_origin(origin, expected_reason):
    from cat1.calc_pos_al import calc_pos_al_eq75

    src = _sample_source(astrometry_origin=origin)
    res = calc_pos_al_eq75(_sample_epoch(), src)
    assert res.available is False
    assert res.values_mas is None
    assert res.reason == expected_reason


@pytest.mark.parametrize("params", [None, 0, 7, 27, 63, 479, 2015, 2079, True, "95"])
def test_fail_closed_unsupported_astrometric_params(params):
    from cat1.calc_pos_al import REASON_UNSUPPORTED_PARAMS, calc_pos_al_eq75

    res = calc_pos_al_eq75(_sample_epoch(), _sample_source(astrometric_params=params))
    assert res.available is False
    assert res.values_mas is None
    assert res.reason == REASON_UNSUPPORTED_PARAMS


@pytest.mark.parametrize("missing_key", [
    "ra0", "dec0", "obs_time_bary_corr", "parallax_factor_al",
    "obs_time_tcb", "scan_pos_angle", "colour_factor_al", "nu_eff_used_in_astrometry",
])
def test_fail_closed_missing_epoch_inputs(missing_key):
    from cat1.calc_pos_al import REASON_MISSING_EPOCH_INPUTS, calc_pos_al_eq75

    ep = _sample_epoch()
    ep[missing_key] = None
    res = calc_pos_al_eq75(ep, _sample_source())
    assert res.available is False
    assert res.values_mas is None
    assert res.reason == REASON_MISSING_EPOCH_INPUTS


@pytest.mark.parametrize("missing_key", [
    "ra", "dec", "ref_epoch", "pmra", "pmdec", "parallax", "pseudocolour", "rv_used_in_astrometry",
])
def test_fail_closed_missing_source_astrometry(missing_key):
    from cat1.calc_pos_al import REASON_MISSING_SOURCE_ASTROMETRY, calc_pos_al_eq75

    src = _sample_source(**{missing_key: None})
    res = calc_pos_al_eq75(_sample_epoch(), src)
    assert res.available is False
    assert res.values_mas is None
    assert res.reason == REASON_MISSING_SOURCE_ASTROMETRY


def test_fail_closed_mismatches_array_length_lpc_radius_and_empty_af():
    from cat1.calc_pos_al import (
        REASON_INVALID_CCD_ARRAY,
        REASON_NO_FINITE_AF,
        REASON_NU_EFF_MISMATCH,
        REASON_OUTSIDE_LPC_RADIUS,
        REASON_SOURCE_ID_MISMATCH,
        calc_pos_al_eq75,
    )

    assert calc_pos_al_eq75(_sample_epoch(source_id=1), _sample_source(source_id=2)).reason == REASON_SOURCE_ID_MISMATCH
    assert calc_pos_al_eq75(_sample_epoch(nu_eff_used_in_astrometry=1.5), _sample_source(nu_eff_used_in_astrometry=1.2)).reason == REASON_NU_EFF_MISMATCH
    assert calc_pos_al_eq75(_sample_epoch(scan_pos_angle=[0.0] * 9), _sample_source()).reason == REASON_INVALID_CCD_ARRAY
    # 2 arcmin offset exceeds 1 arcmin LPC radius (DR4 section 4.5.1.2).
    assert calc_pos_al_eq75(_sample_epoch(ra0=10.0, dec0=0.0), _sample_source(ra=10.0 + 2.0 / 60.0, dec=0.0)).reason == REASON_OUTSIDE_LPC_RADIUS
    # All AF1..AF9 missing -> no_finite_af_slots (even if SM slot 0 is finite).
    ep_empty = _sample_epoch(scan_pos_angle=[10.0] + [None] * 9)
    assert calc_pos_al_eq75(ep_empty, _sample_source()).reason == REASON_NO_FINITE_AF


def test_real_pilot_excerpt_fail_closed_and_unmarked_forward_model():
    """Real-data test on staged /work/realdata/pc1e bucket excerpt (never committed to repo)."""
    from cat1.calc_pos_al import (
        REASON_MISSING_EPOCH_INPUTS,
        REASON_ORIGIN_NOT_ASA,
        calc_pos_al_eq75,
        count_sources_by_origin_and_params,
    )

    ast_path = REALDATA_DIR / "ast.parquet"
    gs_path = REALDATA_DIR / "pilot_gaia_source.parquet"
    marked_path = REALDATA_DIR / "pilot_marked_transits.json"
    if not (ast_path.is_file() and gs_path.is_file() and marked_path.is_file()):
        pytest.skip("Real pc1e pilot excerpt is not staged at /work/realdata/pc1e on this host")

    ast_rows = pq.read_table(ast_path).to_pylist()
    gs_rows = pq.read_table(gs_path).to_pylist()
    marked = json.loads(marked_path.read_text())
    gs_by_id = {r["source_id"]: r for r in gs_rows}

    counts = count_sources_by_origin_and_params(gs_rows)
    assert counts["total_sources"] == 100
    assert counts["by_origin"]["all_source_astrometry"] == 69
    assert counts["by_origin"]["gaia_source_environment"] == 14
    assert counts["by_origin"]["nss_two_body_orbit"] == 14
    assert counts["by_origin"]["nss_acceleration_astro"] == 3
    assert counts["by_origin_and_params"][("all_source_astrometry", 95)] == 69

    # Raw pre-G7V2 pilot rows lack the 5 added G7V2 columns: must fail closed on every row.
    seen_non_asa = 0
    seen_asa_missing = 0
    for row in ast_rows[:500]:
        src = gs_by_id[row["source_id"]]
        res = calc_pos_al_eq75(row, src)
        assert res.available is False and res.values_mas is None
        if src["astrometry_origin"] != "all_source_astrometry":
            assert res.reason == REASON_ORIGIN_NOT_ASA
            seen_non_asa += 1
        else:
            assert res.reason == REASON_MISSING_EPOCH_INPUTS
            seen_asa_missing += 1
    assert seen_non_asa > 0 and seen_asa_missing > 0

    # Forward-model check on unmarked, non-blended, non-multipeak ASA pilot transits
    # (pre-G7V2 pilot rows omit obs_time_bary_corr and colour_factor_al; zero-filled here only for
    # the residual diagnostic check on the 69 real ASA stars).
    norm_res = []
    for row in ast_rows:
        src = gs_by_id[row["source_id"]]
        if src["astrometry_origin"] != "all_source_astrometry":
            continue
        if row["blended"] or row["multipeak"]:
            continue
        m = marked.get(str(row["source_id"]), {})
        if row["transit_id"] in m.get("transit_ids", ()):
            continue
        # Convert AF1..AF9 mean obs_time_tcb (ns since J2010.0) to Gaia JD-2455197.5 days for window exclusion.
        af_t = [t for t in row["obs_time_tcb"][1:10] if t is not None]
        if not af_t:
            continue
        t_gaia_d = (sum(af_t) / len(af_t)) / (86400.0 * 1e9)
        if any(lo - 0.5 <= t_gaia_d <= hi + 0.5 for lo, hi in m.get("windows", ())):
            continue
        diag_row = dict(
            row,
            ra0=src["ra"],
            dec0=src["dec"],
            obs_time_bary_corr=0.0,
            colour_factor_al=[0.0] * 10,
            nu_eff_used_in_astrometry=src["nu_eff_used_in_astrometry"],
        )
        res = calc_pos_al_eq75(diag_row, src)
        if row["parallax_factor_al"] is None:
            assert res.available is False and res.reason == REASON_MISSING_EPOCH_INPUTS
            continue
        if not any(v is not None and math.isfinite(v) for v in row["scan_pos_angle"][1:10]):
            assert res.available is False
            continue
        assert res.available is True and res.values_mas is not None
        for k in range(1, 10):
            if not row["used_by_agis_al"][k]:
                continue
            w_obs = row["centroid_pos_al"][k]
            w_err = row["centroid_pos_error_al"][k]
            w_calc = res.values_mas[k]
            if (w_obs is not None and w_err is not None and w_calc is not None
                    and math.isfinite(w_obs) and math.isfinite(w_err) and w_err > 0):
                norm_res.append((w_obs - w_calc) / w_err)

    arr = np.asarray(norm_res, dtype=float)
    assert arr.size > 50_000
    med = float(np.median(arr))
    mad = float(np.median(np.abs(arr - med)))
    assert abs(med) < 0.05, f"Unexpected systematic offset in normalized AL residual: median={med}"
    assert 0.5 < mad < 1.0, f"Unexpected dispersion in normalized AL residual: MAD={mad}"


def test_eq75_numpy_scalar_and_array_inputs():
    from cat1.calc_pos_al import REASON_UNSUPPORTED_PARAMS, calc_pos_al_eq75

    src_py = _sample_source()
    ep_py = _sample_epoch()
    res_py = calc_pos_al_eq75(ep_py, src_py)

    src_np = dict(src_py, astrometric_params=np.int16(95), source_id=np.int64(src_py["source_id"]))
    ep_np = dict(
        ep_py,
        source_id=np.int64(ep_py["source_id"]),
        obs_time_tcb=np.asarray(ep_py["obs_time_tcb"], dtype=np.int64),
        scan_pos_angle=np.asarray(ep_py["scan_pos_angle"], dtype=np.float64),
        colour_factor_al=np.asarray(ep_py["colour_factor_al"], dtype=np.float32),
    )
    res_np = calc_pos_al_eq75(ep_np, src_np)
    assert res_np.available is True
    assert res_np.solution_params == 95 and type(res_np.solution_params) is int
    for a, b in zip(res_np.values_mas, res_py.values_mas, strict=True):
        assert a == pytest.approx(b, rel=0.0, abs=1e-6)

    # numpy bool must still be rejected as unsupported astrometric_params.
    bad = calc_pos_al_eq75(ep_py, dict(src_py, astrometric_params=np.bool_(True)))
    assert bad.available is False and bad.reason == REASON_UNSUPPORTED_PARAMS


def test_repo_guards_pc1e_rule28_no_em_dash_and_no_egress():
    mod_path = REPO_ROOT / "cat1/calc_pos_al.py"
    text = mod_path.read_text(encoding="utf-8")
    assert "\u2014" not in text, "Em dash U+2014 forbidden in repository files"
    assert "Hernandez et al. (2026)" in text or "Hernández et al. (2026)" in text
    assert "Appendix D.1" in text
    assert "4.5.1.2" in text
    assert "499.004783836156" in text
    assert "requests" not in text and "urllib" not in text and "egress" not in text
    # Guard: test file also has no em dashes.
    assert "\u2014" not in Path(__file__).read_text(encoding="utf-8")
