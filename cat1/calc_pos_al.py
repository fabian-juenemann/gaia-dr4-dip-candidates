"""Calculated AL local plane coordinate w(t_B) from Gaia DR4 Eq. (D.5) / Eq. (75).

Implements owner decision PC1 (a) (owner_answer_20261209_pc1_pc2.txt, 2026-12-09) as a
standalone Tier 1 module returning calculated AL positions in the same frame and unit
(mas, 10-slot SM + AF1..AF9 array) as epoch_astrometry.centroid_pos_al.

Official mathematical sources (all opened 2026-12-09):
- Hernandez et al. (2026), arXiv:2612.03167 PDF (A&A proof aa62345-26),
  Section 3.1 Eqs. (6)-(8) p. 7, Section 3.2 p. 8, Section 4.3 p. 17,
  Section 5.1.2 Eqs. (46)-(48) p. 22, and Appendix D.1 Eqs. (D.1)-(D.5) and
  footnote 29 p. 45-46 (numbered Eqs. 71-75 and footnote 38 in the HTML version).
  Verbatim quote (Appendix D.1 Eq. D.5, p. 46):
    "Applying the transformation to (w, z) coordinates (Eq. 48) and appending the
    pseudocolour terms ultimately gives
      w(t_B) = (s*a_ep + c*d_ep + tau*(s*mu_alpha* + c*mu_delta) + f_w(t)*varpi)
               / (1 + tau*mu_r + f_r(t)*varpi) - C_w * Delta_nu_eff
    where Delta_nu_eff is the correction to the effective wavenumber nu_eff_tilde
    used in astrometry (Eq. 4), C_w = d(w)/d(nu_eff) ... For brevity we have put
    s = sin(theta), c = cos(theta). The pseudocolour is obtained as
    nu_eff_hat = nu_eff_tilde + Delta_nu_eff. In terms of the colour factors given
    in the epoch astrometry we have C_w = colour_factor_al ... The pseudocolour
    terms in Eq. (D.5) have the negative sign because they are actually corrections
    to the coordinates w(t_B), z(t_B) given in the epoch astrometry."
  Verbatim quote (footnote 29 / HTML footnote 38, p. 46):
    "The w in C_w = d(w)/d(nu_eff) refers to the 'observed' AL coordinate in the
    left-hand side of Eq. (D.5), and similarly for z. By contrast, the w in the
    parallax factor f_w = d(w)/d(varpi) refers to the 'calculated' AL coordinate
    given by the rational expression in the right-hand side."
- Gaia DR4 documentation Section 4.5.1.2 (ssec_cu3ast_epoch_astrom.html, Eq. 4.144):
    "In practice, this reference point is chosen as the mean position (alpha_0,
    delta_0) at the reference epoch J2017.5, taken from the standard
    astrometric-parameters solution for the given Gaia source."
- Gaia DR4 documentation Section 4.5.1.5 (ssec_cu3ast_epoch_astrom.html):
    names ESA's reference package Gaiasupdate (github.com/esa/gaia-supdate).
- Gaia DR4 documentation Sections 25.1.1 (main source catalogue data model) and 25.3.1
  (ssec_dm_epoch_astrometry.html) for column definitions, units, and bit tables.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
import math
import numbers
from typing import Any

# Rule 28: DR4 Section 25.3.1 (ssec_dm_epoch_astrometry.html, opened 2026-12-09):
# "arrays with ten elements in every row. The ten entries are ordered and contain the
# single entry of the SM CCD followed by the nine entries of the AF1 to AF9 CCDs."
CCD_COUNT = 10
AF_START = 1
AF_END = 10

# Rule 28: Exact time and reference epoch definitions:
# - DR4 Section 25.3.1 (obs_time_tcb, opened 2026-12-09): "TCB moments of the
#   observation events at Gaia expressed in units of nanoseconds since J2010.0 (TCB)."
# - Hernandez et al. (2026) Section 3.1 p. 7 (opened 2026-12-09): "All parameters refer
#   to the reference epoch t_ep, which for Gaia DR4 is J2017.5 = JD 2457 936.875 (TCB)
#   = 2017 July 2, 09:00:00 (TCB)."
# - Exact IAU Julian year = 365.25 * 86400 s = 31,557,600 s.
TCB_EPOCH_JYEAR = 2010.0
DR4_REF_EPOCH_JYEAR = 2017.5
SECONDS_PER_JYEAR = 365.25 * 86400.0
NS_PER_SECOND = 1e9
NS_PER_JYEAR = SECONDS_PER_JYEAR * NS_PER_SECOND
DR4_REF_EPOCH_NS_SINCE_J2010 = 236_682_000_000_000_000  # Exact 7.5 * 365.25 * 86400 * 1e9

# Rule 28: Hernandez et al. (2026) Appendix D.1 Eq. (D.4) [HTML Eq. 74], p. 46
# (opened 2026-12-09): "f_r = -Delta_t / tau_A, where tau_A = A_u/c = 499.004783836156 s
# is the astronomical unit in light-seconds."
TAU_A_SECONDS = 499.004783836156

# Rule 28: IAU 2012 Resolution B2 exact astronomical unit (149,597,870,700 m) used for
# radial proper motion mu_r = v_r * varpi / A_u in Hernandez et al. (2026) Section 3.1
# p. 7 and Appendix D.1 p. 46 (opened 2026-12-09).
AU_KM = 149_597_870.7
MAS_TO_RAD = math.pi / (180.0 * 3600.0 * 1000.0)

# Rule 28: DR4 Section 25.1.1 (ssec_dm_gaia_source.html, opened 2026-12-09):
# astrometry_origin == "all_source_astrometry" for AGIS single-star solutions;
# astrometric_params bitmask: 3 = 2p (ra, dec), 31 = 5p (ra, dec, plx, pmra, pmdec),
# 95 = 6p (5p + pseudocolour). Hernandez et al. (2026) Section 4.3 p. 17 notes that
# DR4 AGIS secondary solutions publish only 95 (6p) or 3 (2p).
ALLOWED_ORIGIN = "all_source_astrometry"
PARAMS_2P = 3
PARAMS_5P = 31
PARAMS_6P = 95
SUPPORTED_PARAMS = frozenset({PARAMS_5P, PARAMS_6P})

# Rule 28: Gaia DR4 Section 4.5.1.2 (ssec_cu3ast_epoch_astrom.html, opened 2026-12-09):
# "It is possible to achieve this goal, to uas accuracy, within a radius of ~= 1 arcmin
# from a suitable fixed reference point." 1 arcmin = 60,000 mas.
LPC_MAX_RADIUS_MAS = 60_000.0

# Rule 28: Cross-check tolerance when both epoch_astrometry and gaia_source carry
# float32 nu_eff_used_in_astrometry (um^-1). No official tolerance published (no source
# found, checked 2026-12-09 in DR4 Sections 4.5.1.2, 25.1.1, 25.3.1 and Hernandez et al.
# 2026); 1e-4 um^-1 (~400x float32 ULP at 1.5 um^-1, chosen before seeing DR4 Test 2
# outcomes) absorbs float32 round-trip noise while catching wrong-source or nm^-1/um^-1
# unit mismatches.
NU_EFF_TOL_INV_UM = 1e-4

REASON_MISSING_ORIGIN = "missing_astrometry_origin"
REASON_ORIGIN_NOT_ASA = "astrometry_origin_not_all_source_astrometry"
REASON_TWO_PARAMETER = "two_parameter_solution"
REASON_UNSUPPORTED_PARAMS = "unsupported_astrometric_params"
REASON_SOURCE_ID_MISMATCH = "source_id_mismatch"
REASON_MISSING_SOURCE_ASTROMETRY = "missing_source_astrometry"
REASON_MISSING_EPOCH_INPUTS = "missing_epoch_astrometry_inputs"
REASON_INVALID_CCD_ARRAY = "invalid_ccd_array_length"
REASON_NU_EFF_MISMATCH = "nu_eff_mismatch"
REASON_OUTSIDE_LPC_RADIUS = "reference_point_outside_lpc_radius"
REASON_NO_FINITE_AF = "no_finite_af_slots"


@dataclass(frozen=True)
class CalcPosAlResult:
    """Result of evaluating Eq. (D.5) / Eq. (75) for one EpochAstrometry transit row."""

    available: bool
    values_mas: tuple[float | None, ...] | None
    reason: str | None
    solution_params: int | None
    astrometry_origin: str | None


def _is_bool_like(value: Any) -> bool:
    return isinstance(value, bool) or (
        type(value).__module__ == "numpy" and type(value).__name__ == "bool_"
    )


def _finite_float(value: Any) -> float | None:
    if value is None or _is_bool_like(value):
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def _strict_int(value: Any) -> int | None:
    if value is None or _is_bool_like(value):
        return None
    if isinstance(value, numbers.Integral):
        return int(value)
    return None


def _ccd_sequence(value: Any) -> Sequence[Any] | None:
    if value is None or isinstance(value, (str, bytes)):
        return None
    if not isinstance(value, Sequence):
        try:
            value = list(value)
        except TypeError:
            return None
    return value


def _unavailable(reason: str, params: int | None, origin: str | None) -> CalcPosAlResult:
    return CalcPosAlResult(
        available=False,
        values_mas=None,
        reason=reason,
        solution_params=params,
        astrometry_origin=origin,
    )


def _gnomonic_offset_mas(ra0_deg: float, dec0_deg: float, ra_deg: float, dec_deg: float) -> tuple[float, float] | None:
    """Compute (a_ep, d_ep) in mas from (ra0, dec0) to (ra, dec) via Eq. (46) / Eq. (4.138)."""
    if ra0_deg == ra_deg and dec0_deg == dec_deg:
        return 0.0, 0.0
    a0, d0 = math.radians(ra0_deg), math.radians(dec0_deg)
    a1, d1 = math.radians(ra_deg), math.radians(dec_deg)
    sa0, ca0, sd0, cd0 = math.sin(a0), math.cos(a0), math.sin(d0), math.cos(d0)
    sa1, ca1, sd1, cd1 = math.sin(a1), math.cos(a1), math.sin(d1), math.cos(d1)

    rx, ry, rz = cd1 * ca1, cd1 * sa1, sd1
    r0_dot_r = (cd0 * ca0) * rx + (cd0 * sa0) * ry + sd0 * rz
    if not math.isfinite(r0_dot_r) or r0_dot_r <= 0.0:
        return None
    p0_dot_r = (-sa0) * rx + ca0 * ry
    q0_dot_r = (-sd0 * ca0) * rx + (-sd0 * sa0) * ry + cd0 * rz
    a_ep_mas = (p0_dot_r / r0_dot_r) / MAS_TO_RAD
    d_ep_mas = (q0_dot_r / r0_dot_r) / MAS_TO_RAD
    if math.hypot(a_ep_mas, d_ep_mas) > LPC_MAX_RADIUS_MAS:
        return None
    return a_ep_mas, d_ep_mas


def _tau_jyears(obs_time_tcb_ns: Any, bary_corr_ns: float, ref_epoch_jyear: float) -> float | None:
    """Compute tau = t_B - t_ep in Julian years from ns since J2010.0 TCB."""
    if obs_time_tcb_ns is None or _is_bool_like(obs_time_tcb_ns):
        return None
    if isinstance(obs_time_tcb_ns, numbers.Integral) and ref_epoch_jyear == DR4_REF_EPOCH_JYEAR:
        delta_ns = float(int(obs_time_tcb_ns) - DR4_REF_EPOCH_NS_SINCE_J2010) + bary_corr_ns
        return delta_ns / NS_PER_JYEAR
    t_ns = _finite_float(obs_time_tcb_ns)
    if t_ns is None:
        return None
    ref_offset_ns = (ref_epoch_jyear - TCB_EPOCH_JYEAR) * NS_PER_JYEAR
    return (t_ns - ref_offset_ns + bary_corr_ns) / NS_PER_JYEAR


def calc_pos_al_eq75(
    epoch_row: Mapping[str, Any],
    source_row: Mapping[str, Any],
) -> CalcPosAlResult:
    """Compute calculated AL local plane coordinate w(t_B) in mas via Eq. (D.5) / Eq. (75).

    Parameters
    ----------
    epoch_row:
        Row mapping from Gaia DR4 EpochAstrometry containing ra0, dec0, obs_time_tcb,
        obs_time_bary_corr, scan_pos_angle, parallax_factor_al, and (for 6p solutions)
        colour_factor_al and nu_eff_used_in_astrometry.
    source_row:
        Row mapping from the Gaia DR4 main source catalogue / AllSourceAstrometry
        containing astrometry_origin, astrometric_params, ra, dec, ref_epoch, pmra,
        pmdec, parallax, rv_used_in_astrometry, and (for 6p solutions) pseudocolour.

    Returns
    -------
    CalcPosAlResult
        When available is True, values_mas is a 10-element tuple (SM, AF1..AF9) in mas
        in the same local scan frame as centroid_pos_al (None in missing CCD slots).
        When available is False, values_mas is None and reason names the cause.
    """
    raw_origin = source_row.get("astrometry_origin")
    origin = raw_origin if isinstance(raw_origin, str) and raw_origin else None
    raw_params = source_row.get("astrometric_params")
    params = _strict_int(raw_params)

    ep_sid = epoch_row.get("source_id")
    src_sid = source_row.get("source_id")
    if ep_sid is not None and src_sid is not None and ep_sid != src_sid:
        return _unavailable(REASON_SOURCE_ID_MISMATCH, params, origin)

    if origin is None:
        return _unavailable(REASON_MISSING_ORIGIN, params, origin)
    if origin != ALLOWED_ORIGIN:
        return _unavailable(REASON_ORIGIN_NOT_ASA, params, origin)
    if params == PARAMS_2P:
        return _unavailable(REASON_TWO_PARAMETER, params, origin)
    if params not in SUPPORTED_PARAMS:
        return _unavailable(REASON_UNSUPPORTED_PARAMS, params, origin)

    ra = _finite_float(source_row.get("ra"))
    dec = _finite_float(source_row.get("dec"))
    ref_epoch = _finite_float(source_row.get("ref_epoch"))
    pmra = _finite_float(source_row.get("pmra"))
    pmdec = _finite_float(source_row.get("pmdec"))
    parallax = _finite_float(source_row.get("parallax"))
    rv_km_s = _finite_float(source_row.get("rv_used_in_astrometry"))
    if any(v is None for v in (ra, dec, ref_epoch, pmra, pmdec, parallax, rv_km_s)):
        return _unavailable(REASON_MISSING_SOURCE_ASTROMETRY, params, origin)

    is_6p = params == PARAMS_6P
    pseudocolour = _finite_float(source_row.get("pseudocolour")) if is_6p else None
    if is_6p and pseudocolour is None:
        return _unavailable(REASON_MISSING_SOURCE_ASTROMETRY, params, origin)

    ra0 = _finite_float(epoch_row.get("ra0"))
    dec0 = _finite_float(epoch_row.get("dec0"))
    bary_corr_ns = _finite_float(epoch_row.get("obs_time_bary_corr"))
    fw = _finite_float(epoch_row.get("parallax_factor_al"))
    times = _ccd_sequence(epoch_row.get("obs_time_tcb"))
    angles = _ccd_sequence(epoch_row.get("scan_pos_angle"))
    colours = _ccd_sequence(epoch_row.get("colour_factor_al")) if is_6p else None
    nu_eff_ep = _finite_float(epoch_row.get("nu_eff_used_in_astrometry")) if is_6p else None

    if any(v is None for v in (ra0, dec0, bary_corr_ns, fw, times, angles)):
        return _unavailable(REASON_MISSING_EPOCH_INPUTS, params, origin)
    if is_6p and (colours is None or nu_eff_ep is None):
        return _unavailable(REASON_MISSING_EPOCH_INPUTS, params, origin)

    if len(times) != CCD_COUNT or len(angles) != CCD_COUNT or (is_6p and len(colours) != CCD_COUNT):
        return _unavailable(REASON_INVALID_CCD_ARRAY, params, origin)

    delta_nu_eff = 0.0
    if is_6p:
        nu_eff_src = _finite_float(source_row.get("nu_eff_used_in_astrometry"))
        if source_row.get("nu_eff_used_in_astrometry") is not None:
            if nu_eff_src is None or abs(nu_eff_ep - nu_eff_src) > NU_EFF_TOL_INV_UM:
                return _unavailable(REASON_NU_EFF_MISMATCH, params, origin)
        delta_nu_eff = pseudocolour - nu_eff_ep

    offset = _gnomonic_offset_mas(ra0, dec0, ra, dec)
    if offset is None:
        return _unavailable(REASON_OUTSIDE_LPC_RADIUS, params, origin)
    a_ep_mas, d_ep_mas = offset

    # Eq. (D.4): f_r = -Delta_t / tau_A; Eq. (6)/Appendix D.1: mu_r = v_r * varpi / A_u.
    fr = -(bary_corr_ns / NS_PER_SECOND) / TAU_A_SECONDS
    parallax_rad = parallax * MAS_TO_RAD
    mu_r_rad_per_yr = (rv_km_s * SECONDS_PER_JYEAR / AU_KM) * parallax_rad

    out: list[float | None] = [None] * CCD_COUNT
    for k in range(CCD_COUNT):
        tau = _tau_jyears(times[k], bary_corr_ns, ref_epoch)
        th_deg = _finite_float(angles[k])
        cw = _finite_float(colours[k]) if is_6p else 0.0
        if tau is None or th_deg is None or cw is None:
            continue
        denom = 1.0 + tau * mu_r_rad_per_yr + fr * parallax_rad
        if not math.isfinite(denom) or denom <= 0.0:
            continue
        th = math.radians(th_deg)
        s, c = math.sin(th), math.cos(th)
        numer = s * a_ep_mas + c * d_ep_mas + tau * (s * pmra + c * pmdec) + fw * parallax
        val = numer / denom - cw * delta_nu_eff
        if math.isfinite(val):
            out[k] = val

    if not any(out[k] is not None for k in range(AF_START, AF_END)):
        return _unavailable(REASON_NO_FINITE_AF, params, origin)

    return CalcPosAlResult(
        available=True,
        values_mas=tuple(out),
        reason=None,
        solution_params=params,
        astrometry_origin=origin,
    )


def count_sources_by_origin_and_params(source_rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Count DR4 source astrometry rows offline by astrometry_origin and astrometric_params."""
    by_origin: Counter[str | None] = Counter()
    by_params: Counter[int | None] = Counter()
    by_pair: Counter[tuple[str | None, int | None]] = Counter()
    total = 0
    for row in source_rows:
        total += 1
        origin = row.get("astrometry_origin")
        params = _strict_int(row.get("astrometric_params"))
        by_origin[origin] += 1
        by_params[params] += 1
        by_pair[(origin, params)] += 1
    return {
        "total_sources": total,
        "by_origin": dict(by_origin),
        "by_params": dict(by_params),
        "by_origin_and_params": dict(by_pair),
    }
