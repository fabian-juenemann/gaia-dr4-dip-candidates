"""Run the six preregistered Gaia DR4 artefact tests on the candidate tables."""

if __name__ == "__main__":
    from cat1.artefact_tests import main

    raise SystemExit(main())

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import asdict, replace
import hashlib
from itertools import product
import json
import math
import os
from pathlib import Path
import re

import astropy.units as u
from astropy.coordinates import SkyCoord
from astropy.time import Time
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.special import pdtrc
from scipy.stats import f, poisson

from . import config as cfg
from . import scan_law
from . import tier_evidence
from .calibration import K1_PROPOSAL_SHA256, K1_PROPOSED_CHOICES
from .calibration.scope import (
    KEActivity, TEST_RESULT_STATUSES, allows_not_calibrated, bin_coverage_outcome,
    design_range_outcome, in_design_range, require_g_edges, stamp_g_edges, valid_activity, valid_test_result,
)
from .calibration_receipt import (
    AF_CCD_COUNT_PAIR_SIZE, AFRule, BULK_LIGHTCURVE_ORIGINS,
    CALIBRATION_PIN, CALIBRATION_RECEIPT, Calibration, DEFAULT_SCAN_GROUP_D,
    G_COVERAGE_TESTS, HALF_TURN_DEG, K1Thresholds, RESULTS,
    STAGE2_COMPARISON_INPUT_PATHS, STAGE2_GAP_KEYS, STAGE2_INPUT_PATHS, STAGE2_REQUIRED_COMPARISON_KEYS,
    TEST_NAMES as NAMES, TEST_OUTPUT_NAMES,
    check_test_calibration, checked_regular_file, digest_entry, file_sha256,
    install_calibration, k5_receipt_rule, load_calibration, load_per_bin_calibrated_bins, parse_calibration,
    read_calibration, require_bulk_lightcurve_origins, require_class_calibration,
    valid_af_threshold, validate_k6_sigma, verify_calibration, verify_events_outputs,
)


PASSED, FAILED, NOT_TESTABLE = cfg.PASSED, cfg.FAILED, cfg.NOT_TESTABLE
# Rule 28: Post-coverage artefact test outcome set (docs/PREREGISTRATION.md:45-47 PASSED/FAILED/NOT_TESTABLE;
# cat1/config.py:37-38 NOT_CALIBRATED for calibrated Tests 4, 5, 6 outside qualifying Gaia G coverage;
# owner decision D9=A in docs/design/TIER_CENTRAL_DESIGN.md:4). No external literature source found for these
# four tokens (checked 2026-12-08: docs/PREREGISTRATION.md, docs/CALIBRATION_PLAN.md); extended after seeing DR4 data.
ALL_RESULTS = (*RESULTS, cfg.NOT_CALIBRATED)
TEST4_NUMBER = NAMES.index("time_cluster") + 1
SCAN_NAMES = NAMES[1:-1]
SCAN_QUORUM = 2  # Literal min(2, n_distinct_scans) rule, not a fitted threshold.
MEDIAN_SE_FACTOR = float(np.sqrt(np.pi / 2))  # Standard error of a median of normal values.
AF = slice(1, 10)
PHOT_FLAG_SLOTS, ACQ_FLAG_SLOTS = 12, 10
PROC_FLAG_SLOTS = 20
CCD_ROWS = range(1, 8)
AF_ROW_WITHOUT_AF9 = 4
AF_ROW_WITH_AC_TRAP = 5
IPD_RESULT_MASK = 0xF
# Lindegren et al. (2018), Sect. 2.1: "nominal revolutions of exactly 21 600 s (6 h) onboard time"
# (quoted from research/eventlog_time_sources_20261207.md, not reopened).
OBMT_REV_NS = 21_600_000_000_000
TIME_ZERO_JD = float(cfg.TIME_SCALE.split(" - ")[1])
_CLUSTER_REGION_LIMIT = 2 * np.sin(np.deg2rad(cfg.CLUSTER_REGION_DEG) / 2)
_INF = math.inf
_NEG_INF = -math.inf
NON_POSITIVE_G_DEPTH = "The G event depth is not a positive dip."
AF_INACTIVE = cfg.AF_INACTIVE_REASON
OPPORTUNITY_DTYPE = np.dtype([("transit_id", np.int64), ("g_time", np.float64)])


def positive(values):
    return np.isfinite(values) & (values > 0)


def weighted_mean(values, errors):
    """Return a mean and its standard error without squaring large weights."""
    scale = errors.min()
    weights = (scale / errors) ** 2
    return float(np.average(values, weights=weights)), float(scale / np.sqrt(weights.sum()))


def depths(flux, error, baseline):
    """Relative depth and error floor from finite baseline fluxes in one band."""
    median = np.median(baseline)
    scatter = cfg.MAD_SCALE * (np.median(np.abs(baseline - median)) / median)
    return 1 - flux / median, np.maximum(error / median, scatter)


def g_coverage_outcome(coverage, test, magnitude, *, g_edges=cfg.CALIBRATION_G_EDGES, calibrated_bins=None):
    """Apply the design gate, optional per-bin calibrated_bins gate, and independent real-eclipse ceiling."""
    if coverage is None:
        return None
    limit = coverage[test]
    if calibrated_bins is not None:
        bins = calibrated_bins.get(test, ()) if isinstance(calibrated_bins, Mapping) else calibrated_bins
        return bin_coverage_outcome(test, magnitude, bins, covered_max_g=limit, g_edges=g_edges)
    outside = design_range_outcome(magnitude, g_edges=g_edges)
    if outside is not None:
        status, reason, details = outside
        return status, reason, dict(details, covered_max_g=limit, outside_design=True)
    if limit is None:
        reason = "No qualifying real-eclipse magnitude coverage for this test."
    elif magnitude > limit:
        reason = "Gaia G is fainter than the real-eclipse calibration limit."
    else:
        return None
    return cfg.NOT_CALIBRATED, reason, dict(covered_max_g=limit, design_min_g=cfg.CALIBRATION_G_EDGES[0],
                                           design_max_g=cfg.CALIBRATION_G_EDGES[-1])


def k024_design(theta):
    phase = np.deg2rad(2 * theta)
    return np.column_stack((np.ones(len(theta)), np.cos(phase), np.sin(phase),
                            np.cos(2 * phase), np.sin(2 * phase)))


def fit_k024(angles, values):
    """Unweighted K024 fit for finite, non-EPSL observations selected by the caller."""
    design = k024_design(angles)
    fit, _, rank, _ = np.linalg.lstsq(design, values, rcond=None)
    if rank != design.shape[1] or len(values) <= rank:
        return None
    rss_null = np.sum((values - values.mean()) ** 2)
    rss_fit = np.sum((values - design @ fit) ** 2)
    if rss_null == 0 or rss_fit >= rss_null:
        p = 1.0
    elif rss_fit == 0:
        p = 0.0
    else:
        p = f.sf(((rss_null - rss_fit) / (rank - 1)) / (rss_fit / (len(values) - rank)),
                 rank - 1, len(values) - rank)
    return fit, float(p)


def scan_angle(angles, valid, baseline, marked, depth, error, event_depth, *, times,
               missing_reasons=None, thresholds=K1Thresholds(min_baseline=cfg.ANGLE_MIN_BASELINE)):
    """Fit the unweighted baseline harmonic, then check nearby baseline depths.

    Predictions use known marked angles, weighted as for G event depth.
    The nearby-angle sigma is the median depth over the standard error of
    a median, 1.2533 * median per-transit depth error / sqrt(n).
    """
    angles = np.mod(angles, HALF_TURN_DEG)
    usable_angle = np.isfinite(angles)
    non_epsl = np.isfinite(times) & (times >= cfg.ANGLE_EPSL_END_D)
    coverage = valid & non_epsl
    groups = len(np.unique(np.floor(angles[coverage & usable_angle] / thresholds.group_deg)))
    eligible_base = baseline & non_epsl & np.isfinite(depth) & positive(error)
    base = eligible_base & usable_angle
    event = marked & usable_angle
    details = dict(angle_groups=groups, angle_baseline_n=int(base.sum()),
                   angle_epsl_baseline_excluded=int((baseline & np.isfinite(times) & ~non_epsl).sum()))

    def missing_angle(message, blockers):
        if missing_reasons is not None:
            reason = next((missing_reasons[i] for i in np.flatnonzero(blockers & ~usable_angle)
                           if missing_reasons[i]), None)
            if reason:
                message += " " + reason
        return NOT_TESTABLE, message, details

    if not positive(event_depth):
        return NOT_TESTABLE, NON_POSITIVE_G_DEPTH, details
    if not marked.any():
        return NOT_TESTABLE, "No valid transits were marked.", details
    if groups < thresholds.min_groups:
        message = "There are too few distinct scan-angle groups."
        if groups + (coverage & ~usable_angle).sum() >= thresholds.min_groups:
            return missing_angle(message, coverage)
        return NOT_TESTABLE, message, details
    if base.sum() < thresholds.min_baseline:
        message = "Too few baseline transits have both an angle and a depth error."
        if eligible_base.sum() >= thresholds.min_baseline:
            return missing_angle(message, eligible_base)
        return NOT_TESTABLE, message, details
    delta = np.abs(angles[base, None] - angles[event])
    near = (np.minimum(delta, HALF_TURN_DEG - delta) <= thresholds.near_deg).any(axis=1)
    details["angle_near_n"] = int(near.sum())
    if not near.any():
        return missing_angle("No baseline transit is near a marked scan angle.", marked | eligible_base)

    y = depth[base]
    model = fit_k024(angles[base], y)
    model_ready = model is not None and positive(error[event]).all()
    if model_ready:
        fit, p = model
        prediction, _ = weighted_mean(k024_design(angles[event]) @ fit, error[event])
        details.update(angle_f_p=p, angle_predicted_depth=prediction, k024_coefficients=fit.tolist())
        if p < thresholds.f_p and prediction >= cfg.ANGLE_DEPTH_SHARE * event_depth:
            return FAILED, "The baseline angle model predicts the marked depth.", details
    nearby = float(np.median(y[near]))
    n_near = int(near.sum())
    sigma = nearby / (MEDIAN_SE_FACTOR * float(np.median(error[base][near])) / np.sqrt(n_near))
    details.update(angle_near_depth=nearby, angle_near_sigma=sigma)
    if nearby >= cfg.ANGLE_DEPTH_SHARE * event_depth and sigma >= cfg.ANGLE_SIGMA:
        return FAILED, "Baseline transits at similar angles are also deep.", details
    if not model_ready:
        return NOT_TESTABLE, "The baseline angle model cannot be evaluated.", details
    return PASSED, "Neither scan-angle rule flagged the event.", details


def k1_sweep(evaluate, *, min_baseline=cfg.ANGLE_BASELINE_OPTIONS,
             group_deg=(cfg.ANGLE_GROUP_DEG,), min_groups=(cfg.ANGLE_MIN_GROUPS,),
             near_deg=(cfg.ANGLE_NEAR_DEG,), f_p=(cfg.ANGLE_F_P,)):
    """Evaluate a threshold grid with a caller-provided non-candidate K1 scorer."""
    for values in product(min_baseline, group_deg, min_groups, near_deg, f_p):
        thresholds = K1Thresholds(*values)
        yield thresholds, evaluate(thresholds)


SPURIOUS_VALUES = ("phot_g_scanangle_sig24", "astro_scanangle_sig35", "phot_g_corr_ipd", "phot_g_corr_exf")


def spurious_signal(esa_row, phot_proc_flag, mean_g, n_valid):
    """Test 1A. ESA source-level flags are evidence for inspection, not event labels."""
    mean_g = scalar(mean_g)
    primary = None if phot_proc_flag is None else bool(phot_proc_flag & cfg.PHOT_PRIMARY_BIT)
    values = {name: (float(value) if np.isfinite(scalar(value)) else None)
              for name in SPURIOUS_VALUES for value in [(esa_row or {}).get(name)]}
    details = dict(values, phot_proc_flag=phot_proc_flag, primary_photometry=primary,
                   mean_g=float(mean_g) if np.isfinite(mean_g) else None, n_valid_g=n_valid)
    sig24, sig35, ipd, exf = values.values()
    harmonic = None
    if primary is True and n_valid >= cfg.SPURIOUS_MIN_G and np.isfinite(mean_g) and sig24 is not None:
        if mean_g > cfg.SPURIOUS_G_BOUNDARY:
            harmonic = sig24 > cfg.SPURIOUS_FAINT_SIG24
        elif sig24 > cfg.SPURIOUS_BRIGHT_SIG24:
            harmonic = True
        elif sig24 <= cfg.SPURIOUS_BRIGHT_COMBINED_SIG24:
            harmonic = False
        elif sig35 is not None:
            harmonic = sig35 > cfg.SPURIOUS_BRIGHT_COMBINED_SIG35
    strengths = [score for score in (abs(ipd) if ipd is not None else None, exf) if score is not None]
    corr = max(strengths) if strengths and n_valid >= cfg.SPURIOUS_MIN_CORR else None
    details["harmonic_result"] = NOT_TESTABLE if harmonic is None else FAILED if harmonic else PASSED
    details["correlation_strength"] = corr
    if harmonic or (corr is not None and corr >= cfg.SPURIOUS_CORR_SUSPECT):
        details["label"] = "SCAN_ANGLE_SUSPECT"
        return FAILED, "SCAN_ANGLE_SUSPECT: Published ESA scan-angle evidence flags the source.", details
    if corr is not None and corr >= cfg.SPURIOUS_CORR_INSPECT:
        details["label"] = "INSPECT"
    if harmonic is None:
        reason = "The ESA harmonic rule needs primary photometry, 40 valid G transits and usable ESA values."
        return NOT_TESTABLE, reason, details
    reason = ("INSPECT: A published ESA scan-angle correlation warrants inspection." if "label" in details
              else "The published ESA scan-angle rule did not flag the source.")
    return PASSED, reason, details


def offsets_at_transit(time, ra, dec, field_astrometry):
    """East and north offsets in arcsec using proper motion only, without parallax.

    Columns of field_astrometry are RA, Dec, reference epoch, pmRA* and pmDec.
    A missing component leaves the offset unknown except exactly at ref_epoch.
    """
    east = np.full(len(field_astrometry), np.nan)
    north = east.copy()
    fr, fd, epoch, pmra, pmdec = field_astrometry.T
    good = np.isfinite(fr) & np.isfinite(fd) & np.isfinite(epoch)
    if not good.any():
        return east, north
    obs = Time(TIME_ZERO_JD, time, format="jd", scale="tcb")
    dt = (obs - Time(epoch[good], format="jyear", scale="tcb")).to_value(u.yr)
    usable = (np.isfinite(pmra[good]) & np.isfinite(pmdec[good])) | (dt == 0)
    idx = np.flatnonzero(good)[usable]
    dt = dt[usable]
    dx = np.where(dt == 0, 0, pmra[idx] * dt)
    dy = np.where(dt == 0, 0, pmdec[idx] * dt)
    target = SkyCoord(ra * u.deg, dec * u.deg)
    field = SkyCoord(fr[idx] * u.deg, fd[idx] * u.deg)
    field = field.directional_offset_by(np.arctan2(dx, dy) * u.rad, np.hypot(dx, dy) * u.mas)
    lon, lat = target.spherical_offsets_to(field)
    east[idx], north[idx] = lon.arcsec, lat.arcsec
    return east, north


def scan_offsets(angle, east, north):
    psi = np.deg2rad(angle)
    return east * np.sin(psi) + north * np.cos(psi), east * np.cos(psi) - north * np.sin(psi)


def neighbour(angle, east, north, magnitudes, mean_flux, target_flux, event_depth):
    """Test one transit using propagated east/north offsets and mean G photometry."""
    if not positive(event_depth):
        return NOT_TESTABLE, NON_POSITIVE_G_DEPTH, {}
    if east is None:
        return NOT_TESTABLE, "No field-source result is available.", {}
    if not len(east):
        return PASSED, "The field result contains no other sources.", {}
    separation = np.hypot(east, north)
    bright = np.isfinite(magnitudes) & (magnitudes < cfg.BRIGHT_NEIGHBOUR_G)
    in_circle = np.isfinite(separation) & (separation <= cfg.BRIGHT_NEIGHBOUR_ARCSEC)
    if (bright & in_circle).any():
        return FAILED, "BRIGHT_NEIGHBOUR: A star with G < 12 lies within 10 arcsec.", {
            "bright_neighbour_sep_arcsec": float(separation[bright & in_circle].min()),
        }
    if not np.isfinite(angle):
        return NOT_TESTABLE, "The marked transit has no scan angle.", {}
    al, ac = scan_offsets(angle, east, north)
    known = np.isfinite(al) & np.isfinite(ac)
    inside = known & (np.abs(al) <= cfg.NEIGHBOUR_AL_ARCSEC) & (np.abs(ac) <= cfg.NEIGHBOUR_AC_ARCSEC)
    details = dict(n_in_box=int(inside.sum()), n_unknown_position=int((~known).sum()))
    has_mag = np.isfinite(magnitudes)
    has_photometry = has_mag & positive(mean_flux)
    has_target_flux = positive(target_flux)
    min_ratio = cfg.NEIGHBOUR_DEPTH_SHARE * event_depth
    if inside.any():
        usable = inside & has_photometry
        if has_target_flux:
            details["required_flux_ratio"] = float(min_ratio)
            if usable.any():
                ratio = float(mean_flux[usable].max() / target_flux)
                details["max_flux_ratio"] = ratio
                if ratio >= min_ratio:
                    return FAILED, "A neighbour in the scan box is bright enough to cause the event.", details
        if (inside & ~has_mag).any():
            return NOT_TESTABLE, "A neighbour in the scan box has no mean G magnitude.", details
        if not has_target_flux:
            return NOT_TESTABLE, "The candidate mean G flux is missing or not positive.", details
        if (inside & ~usable).any():
            return NOT_TESTABLE, "A neighbour in the scan box has no usable mean G flux.", details
    if not known.all():
        unknown = ~known
        if (bright[unknown].any() or not has_target_flux or not has_photometry[unknown].all()
                or (mean_flux[unknown] / target_flux >= min_ratio).any()):
            return NOT_TESTABLE, "Some field positions cannot be propagated to the marked transit.", details
    if (in_circle & ~has_mag).any():
        return NOT_TESTABLE, "A source within 10 arcsec has no mean G magnitude.", details
    return PASSED, "No neighbour in the scan box meets the flux rule.", details


def baseline_ipd_code(curve):
    """Distinguish a missing baseline from a measured baseline with no unique mode."""
    counts = Counter(row["transit_proc_flags"] & cfg.IPD_CODE_MASK for row in curve
                     if row["baseline"] and row.get("transit_proc_flags") is not None)
    ranked = counts.most_common(2)
    if not ranked:
        return None, "MISSING"
    if len(ranked) > 1 and ranked[0][1] == ranked[1][1]:
        return None, "TIED"
    return ranked[0][0], "UNIQUE"


def neighbour_indicators(transit, target_g, baseline_code):
    """Return optional astrometry and photometry IPD evidence independently of the box."""
    flag = transit.get("transit_proc_flags")
    code = None if flag is None else flag & cfg.IPD_CODE_MASK
    raw_offset = scalar(transit.get("epoch_al_offset_arcsec"))
    offset = float(raw_offset) if np.isfinite(raw_offset) else None
    target_g = scalar(target_g)
    blended, multipeak = (transit.get(key) for key in ("epoch_blended", "epoch_multipeak"))
    changed = None if code is None or baseline_code is None else code != baseline_code
    offset_flag = (None if not np.isfinite(target_g) else False if target_g < cfg.NEIGHBOUR_OFFSET_MIN_G
                   else None if offset is None else abs(offset) > cfg.NEIGHBOUR_OFFSET_ARCSEC)
    indicators = {
        "epoch_blended": blended, "epoch_multipeak": multipeak, "epoch_al_offset_arcsec": offset,
        "epoch_al_offset_basis": transit.get("epoch_al_offset_basis") if offset is not None else None,
        "epoch_blend_result": (FAILED if blended or multipeak else
                               NOT_TESTABLE if blended is None or multipeak is None else PASSED),
        "epoch_offset_result": NOT_TESTABLE if offset_flag is None else FAILED if offset_flag else PASSED,
        "ipd_code": code, "baseline_ipd_code": baseline_code, "ipd_code_changed": changed,
    }
    why = []
    if blended or multipeak:
        why.append("DPAC epoch astrometry reports blending or multiple peaks.")
    if code in cfg.IPD_MULTIPLE_SOURCE_CODES or changed:
        why.append("The transit has multiple-source IPD or an IPD code change from baseline.")
    if offset_flag:
        why.append("The marked transit has an absolute along-scan offset greater than 0.3 arcsec.")
    return why, indicators


def combine_neighbour(geometry, transit, target_g, baseline_ipd):
    status, reason, details = geometry
    baseline_code, baseline_status = baseline_ipd
    flags, extra = neighbour_indicators(transit, target_g, baseline_code)
    extra["baseline_ipd_status"] = baseline_status
    if flags:
        return FAILED, " ".join([*flags, *([reason] if status == FAILED else [])]), details | extra
    if status == PASSED:
        if extra["ipd_code"] is None:
            return NOT_TESTABLE, "The marked transit has no photometry IPD code.", details | extra
        if baseline_status == "MISSING":
            return NOT_TESTABLE, "Baseline photometry IPD flags are unavailable.", details | extra
        offset = extra["epoch_al_offset_arcsec"]
        if offset is None:
            why = transit.get("epoch_al_offset_reason")
            return (NOT_TESTABLE, "The marked transit has no finite paired epoch astrometry."
                    + (f" Reason: {why}." if why else ""), details | extra)
        if extra["epoch_offset_result"] == NOT_TESTABLE and abs(offset) > cfg.NEIGHBOUR_OFFSET_ARCSEC:
            return NOT_TESTABLE, "Missing catalogue G prevents evaluating the measured AL offset.", details | extra
    return status, reason, details | extra


def xp_window_geometry(angle, east, north, mean_flux, target_flux):
    """Use a G flux ratio as the field-photometry proxy for BP/RP dilution."""
    if east is None or not np.isfinite(angle) or not positive(target_flux):
        return False
    al, ac = scan_offsets(angle, east, north)
    inside = (np.abs(al) <= cfg.BPRP_AL_ARCSEC) & (np.abs(ac) <= cfg.BPRP_AC_ARCSEC)
    negligible_ratio = 10 ** (-cfg.MAG_LOG10_FLUX_FACTOR * cfg.BPRP_NEGLIGIBLE_DELTA_G)
    return bool((inside & positive(mean_flux) & (mean_flux / target_flux > negligible_ratio)).any())


def moving_object(results, reasons):
    """Carry through W7 transit decisions without rerunning the moving-object screen."""
    for result, reason in zip(results, reasons, strict=True):
        if result not in RESULTS or not reason:
            raise ValueError("A moving-object row needs a valid test result and reason.")
    result, reason = scan_result(zip(results, reasons, strict=True))
    if result == PASSED:
        reason = "The marked transits are unflagged for catalogued moving objects."
    return result, reason, {}


def _poisson_sf(n, expected):
    """Exact scalar equivalent of float(poisson.sf(n - 1, expected)) via scipy.special.pdtrc."""
    if n <= 0:
        return 1.0 if expected >= 0.0 else float(poisson.sf(n - 1, expected))
    if expected == 0.0:
        return 0.0
    if expected > 0.0:
        return float(pdtrc(n - 1, expected))
    return float(poisson.sf(n - 1, expected))


def time_cluster(marked_counts, valid_counts, valid_totals, region, interval):
    """Check one marked transit using per-other-source counts in both time windows.

    region is 1 for inside, 0 for outside and -1 when separation is unknown.
    interval is an independent gap result, with a known match taking precedence.
    """
    if interval[0] == FAILED:
        return *interval, {}
    details = {"p_limit": cfg.CLUSTER_P}
    pos_totals = valid_totals > 0
    n_len = len(valid_totals)
    # All-sky check (every entry included).
    all_counts, all_valid = marked_counts[0], valid_counts[0]
    chance_all = np.zeros(n_len, dtype=float)
    np.divide(all_valid, valid_totals, out=chance_all, where=pos_totals)
    n_all = int(np.count_nonzero(all_counts))
    exp_all = float(np.sum(chance_all))
    p_all = _poisson_sf(n_all, exp_all)
    details["allsky_n"] = n_all
    details["allsky_expected"] = exp_all
    details["allsky_p"] = p_all
    if n_all >= cfg.CLUSTER_MIN_N and p_all < details["p_limit"]:
        return FAILED, "The all-sky Poisson tail flags this transit.", details

    # Same-region check.
    reg_counts, reg_valid = marked_counts[1], valid_counts[1]
    use = region == 1
    regional_unknown = bool(np.any((region == -1) & ((reg_valid > 0) | (reg_counts > 0))))
    chance_reg = np.zeros(n_len, dtype=float)
    np.divide(reg_valid, valid_totals, out=chance_reg, where=pos_totals)
    n = int(np.count_nonzero(reg_counts[use]))
    expected = float(np.sum(chance_reg[use]))
    p = _poisson_sf(n, expected)
    prefix = "region_known" if regional_unknown else "region"
    details[f"{prefix}_n"] = n
    details[f"{prefix}_expected"] = expected
    if not regional_unknown:
        details["region_p"] = p
        if n >= cfg.CLUSTER_MIN_N and p < details["p_limit"]:
            return FAILED, "The same-region Poisson tail flags this transit.", details
    else:
        possible = region != 0
        n_upper = int(np.count_nonzero(reg_counts[possible]))
        expected_upper = float(np.sum(chance_reg[possible]))
        # The tail grows with the expectation and shrinks with the observed count.
        p_upper = _poisson_sf(n, expected_upper)
        p_lower = _poisson_sf(n_upper, expected)
        details.update(region_n_upper=n_upper, region_expected_upper=expected_upper,
                       region_p_lower=p_lower, region_p_upper=p_upper)
        if n >= cfg.CLUSTER_MIN_N and p_upper < details["p_limit"]:
            return FAILED, "The same-region Poisson tail flags this transit even with missing sky positions.", details
        regional_unknown = n_upper >= cfg.CLUSTER_MIN_N and p_lower < details["p_limit"]
    if regional_unknown:
        return NOT_TESTABLE, "Missing sky positions leave the same-region test undecided.", details
    if interval[0] == NOT_TESTABLE:
        return *interval, details
    return PASSED, "Neither clustering nor a documented bad interval flagged this transit.", details


def configured_af_rule(calibration=Calibration()):
    if calibration.k5 is not None:
        return calibration.k5
    rule = AFRule(cfg.AF_MIN_CCDS, cfg.AF_DEPTH_SIGMA, cfg.AF_MIN_CONSENSUS, cfg.AF_MAX_SCATTER_RATIO)
    if cfg.AF_COHERENCE_ACTIVE and not valid_af_threshold(rule.max_scatter_ratio):
        raise ValueError("An active Test 5 requires a scatter ceiling calibrated in K5.")
    return rule


def af_measurements(tid, arrays, transit_flags, af2_ac):
    """Separate causal rejection from missing evidence, independently of flux depth."""
    flux, error, phot, acq, proc, second = arrays
    row = cfg.ccd_row(tid)
    if not np.isfinite(scalar(af2_ac)):
        af2_ac = None
    truncated = (transit_flags is not None and bool(transit_flags & cfg.AF_1D_WINDOW)
                 and not transit_flags & (cfg.AF_1D_FULL_AC | cfg.AF_AC_TRIMMED))
    trimmed = transit_flags is not None and bool(transit_flags & cfg.AF_AC_TRIMMED)
    shape_known = transit_flags is not None and bool(
        transit_flags & (cfg.AF_2D_WINDOW | cfg.AF_1D_WINDOW | cfg.AF_AC_TRIMMED))
    keep, unknown, causes = [], [], {}
    for i, (f, e, p, a, q, r) in enumerate(zip(*arrays, strict=True)):
        if not np.isfinite(f) or (row == AF_ROW_WITHOUT_AF9 and i == len(flux) - 1):
            continue
        masks = {
            "phot_ccd_proc_flags": (p, cfg.AF_PHOT_CAUSES),
            "ccd_acq_flags": (None if a is None else int(a) & 0xFF, cfg.AF_ACQ_CAUSES),
            "ccd_proc_flags_first": (q, cfg.AF_PROC_CAUSES if i == 0 else
                                     (*cfg.AF_PROC_CAUSES, cfg.AF_PROC_BIAS_FALLBACK)),
            "ccd_proc_flags_second": (r, cfg.AF_PROC_SECOND_CAUSES),
        }
        reasons = {name: [bit for bit in bits if int(flag) & (1 << bit)]
                   for name, (flag, bits) in masks.items() if flag is not None}
        reasons = {name: bits for name, bits in reasons.items() if bits}
        if q is not None and int(q) & IPD_RESULT_MASK:
            reasons["ipd_result"] = int(q) & IPD_RESULT_MASK
        if i != 0 and (truncated or trimmed):
            reasons["transit_acq_flags"] = "AF2-9 truncated 1D" if truncated else "AF2-9 AC trimmed"
        row5_af2 = row == AF_ROW_WITH_AC_TRAP and i == 1
        if row5_af2 and af2_ac is not None and af2_ac > cfg.AF_ROW5_AC_LIMIT:
            reasons["row5_af2_ac"] = float(af2_ac)
        if reasons:
            causes[f"AF{i + 1}"] = reasons
        elif (p is None or a is None or q is None or r is None or not positive(e)
              or (i != 0 and not shape_known) or (row5_af2 and af2_ac is None)):
            unknown.append(i)
        else:
            keep.append(i)
    present = np.isfinite(flux)
    if row == AF_ROW_WITHOUT_AF9:
        present[-1] = False
    n_bit7 = (sum(bool(int(p) & cfg.BIT7) for p in phot[present])
              if present.any() and all(p is not None for p in phot[present]) else None)
    return keep, dict(n_af_present=int(present.sum()), n_af_bit7=n_bit7, n_af_clean=len(keep),
                      unknown_af_ccds=[i + 1 for i in unknown], causal_exclusions=causes,
                      af_truncated=truncated, af_trimmed=trimmed)


def af_coherence(tid, arrays, transit_flags, af2_ac, clean_baseline, g_depth, rule, *, event_depth=None,
                 additional_error=0.):
    """Check AF-median depth and within-transit agreement at every marked transit."""
    keep, details = af_measurements(tid, arrays, transit_flags, af2_ac)
    row = cfg.ccd_row(tid)
    need = rule.min_ccds[row == AF_ROW_WITHOUT_AF9]
    details.update(clean_baseline_n=len(clean_baseline), min_af_ccds=need)
    if event_depth is not None and not positive(event_depth):
        return NOT_TESTABLE, NON_POSITIVE_G_DEPTH, details
    if details["af_truncated"] or details["af_trimmed"]:
        return FAILED, "AF2-9 has truncated or AC-trimmed windows.", details
    if row not in CCD_ROWS:
        return NOT_TESTABLE, "CCD row is unavailable for the AF minimum.", details
    if len(keep) < need:
        if len(keep) + len(details["unknown_af_ccds"]) < need <= details["n_af_present"]:
            return FAILED, "Causal CCD defects leave too few clean AF CCDs.", details
        return NOT_TESTABLE, "Too few AF CCDs have usable flux, errors and causal flags.", details
    flux, error = (values[keep] for values in arrays[:2])
    center = float(np.median(flux))
    scatter = float(cfg.MAD_SCALE * np.median(np.abs(flux - center)))
    typical_error = float(np.median(error))
    renormalized_typical = None if additional_error is None else float(np.hypot(typical_error, additional_error))
    ratio = None if renormalized_typical is None else scatter / renormalized_typical
    details.update(af_median_flux=center, af_scatter_ratio=ratio)
    if not positive(g_depth):
        return NOT_TESTABLE, NON_POSITIVE_G_DEPTH, details
    if len(clean_baseline) < cfg.MIN_BASELINE:
        return NOT_TESTABLE, "Too few baseline transits have recomputed clean AF flux.", details
    baseline = float(np.median(clean_baseline))
    consensus = float(np.mean(flux < baseline))
    details.update(clean_depth=1 - center / baseline, af_consensus_fraction=consensus)
    if len(clean_baseline) < cfg.MIN_SIGMA_BASELINE:
        return NOT_TESTABLE, "Too few clean AF baseline transits for a sigma decision.", details
    if renormalized_typical is None:
        return NOT_TESTABLE, "No G baseline magnitude for ESA AF error renormalization.", details
    median_error = MEDIAN_SE_FACTOR * max(scatter, renormalized_typical) / np.sqrt(len(keep))
    depth, depth_error = depths(center, median_error, clean_baseline)
    sigma = float(depth / depth_error)
    details.update(clean_depth_error=float(depth_error), clean_sigma=sigma)
    if depth < cfg.AF_DEPTH_SHARE * g_depth or sigma < rule.sigma:
        return FAILED, "The dip does not survive in the causal-flag-filtered AF median.", details
    has_scatter_limit = valid_af_threshold(rule.max_scatter_ratio)
    if consensus < rule.min_consensus or (has_scatter_limit and ratio > rule.max_scatter_ratio):
        return FAILED, "The AF CCDs do not show a coherent dip.", details
    if not has_scatter_limit:
        return NOT_TESTABLE, "The inter-CCD scatter limit is pending K5 calibration.", details
    return PASSED, "The AF median and the inter-CCD coherence support the dip.", details


def bp_rp(flux, error, marked, baseline, g_depth, *, clean, shared=None,
          pass_sigma=None, phot_proc_flag=None):
    """Compare flux deficits, using renormalized errors and band-specific masks."""
    if pass_sigma is not None:
        validate_k6_sigma(pass_sigma)
    details = dict(phot_proc_flag=phot_proc_flag, primary_photometry=(
        None if phot_proc_flag is None else bool(phot_proc_flag & cfg.PHOT_PRIMARY_BIT)),
        bprp_pass_sigma=pass_sigma, k6_status="PENDING" if pass_sigma is None else "CALIBRATED")
    if not marked.any():
        return NOT_TESTABLE, "No valid transits were marked.", details
    if not np.isfinite(g_depth):
        return NOT_TESTABLE, "The G event depth is missing.", details
    failures, shared_failures, dips = [], [], []
    for col, band in enumerate(("bp", "rp")):
        band_flux, band_error = flux[:, col], error[:, col]
        valid_flux = positive(band_flux)
        event = marked & valid_flux & positive(band_error) & clean[:, col]
        base = baseline & valid_flux & clean[:, col]
        details[f"{band}_marked_n"] = int(event.sum())
        details[f"{band}_baseline_n"] = int(base.sum())
        details[f"{band}_quality_excluded_n"] = int(((marked | baseline) & valid_flux & ~clean[:, col]).sum())
        if not event.any() or base.sum() < cfg.MIN_SIGMA_BASELINE:
            details[f"{band}_reason"] = "Too few marked or baseline transits have usable band photometry."
            continue
        depth, depth_error = depths(band_flux[event], band_error[event], band_flux[base])
        mean, mean_error = weighted_mean(depth, depth_error)
        details.update({f"{band}_depth": mean, f"{band}_depth_error": mean_error})
        if g_depth < cfg.BPRP_TESTABLE_SIGMA * mean_error:
            details[f"{band}_reason"] = "The band depth error is too large relative to the G depth."
            continue
        if mean + cfg.BPRP_FAIL_SIGMA * mean_error < cfg.BPRP_DEPTH_SHARE * g_depth:
            if shared is not None and (event & shared[:, col]).any():
                shared_failures.append(band.upper())
                details[f"{band}_reason"] = "BP/RP window shared"
            else:
                failures.append(band.upper())
                details[f"{band}_reason"] = "The band is too shallow relative to G."
        elif pass_sigma is None:
            details[f"{band}_reason"] = "The band dip significance awaits K6 calibration."
        elif mean >= pass_sigma * mean_error:
            dips.append(band.upper())
            details[f"{band}_reason"] = "The band shows a significant dip."
        else:
            details[f"{band}_reason"] = "The band does not show a significant dip."
    if failures:
        return FAILED, f"The depth in {' and '.join(failures)} is too shallow relative to G.", details
    if shared_failures:
        return NOT_TESTABLE, "BP/RP window shared", details
    if pass_sigma is None:
        return NOT_TESTABLE, "Test 6 pass threshold awaits K6 calibration on non-candidates.", details
    if dips:
        return PASSED, f"A significant dip is present in {' and '.join(dips)} and no testable band fails.", details
    return NOT_TESTABLE, "Neither band shows a significant dip at usable precision.", details


def k6_sweep(evaluate, pass_sigma=(cfg.BPRP_PASS_SIGMA,)):
    """Evaluate alternative pass significances with a non-candidate K6 scorer."""
    for sigma in pass_sigma:
        validate_k6_sigma(sigma)
        yield sigma, evaluate(sigma)


def scan_result(outcomes):
    """Any flagged transit flags the scan. Any unknown prevents a clean scan."""
    rows = list(outcomes)
    for wanted in (FAILED, NOT_TESTABLE):
        for result, reason in rows:
            if result == wanted:
                return result, reason
    if not rows:
        return NOT_TESTABLE, "There are no marked transits in this scan."
    return PASSED, "All marked transits in this scan are unflagged."


def combine_scans(results, reasons=None):
    """Apply the literal min(2, n_distinct_scans) rule with incomplete data.

    Pass if enough scans are known unflagged. Fail if even counting every
    unknown scan as unflagged would leave too few. Otherwise the tested scans
    do not decide. A candidate with no marked scans is not testable.
    """
    counts = Counter(results)
    if counts.keys() - set(RESULTS):
        raise ValueError("Unexpected scan result.")
    total = sum(counts.values())
    need = min(SCAN_QUORUM, total)
    details = dict(n_passed_scans=counts[PASSED], n_failed_scans=counts[FAILED],
                   n_not_testable_scans=counts[NOT_TESTABLE], required_unflagged_scans=need)
    if not total:
        return NOT_TESTABLE, "No valid transits were marked.", details
    if counts[PASSED] >= need:
        return PASSED, "Enough scans are known to be unflagged.", details
    if counts[PASSED] + counts[NOT_TESTABLE] < need:
        reason = "Too few unflagged scans can remain."
        return FAILED, reason if reasons is None else f"{reason} {reasons[FAILED]}", details
    reason = "Too few scans could be tested to decide."
    return NOT_TESTABLE, reason if reasons is None else f"{reason} {reasons[NOT_TESTABLE]}", details


def transit_obmt(transit_id, gap_unit):
    # DR4 transit_id encodes the AF1 acquisition time, not barycentric G time.
    obmt_ns = cfg.TRANSIT_OBMT_NS * ((transit_id >> 17) & 0x000003FFFFFFFFFF)
    return obmt_ns if gap_unit == "ns" else obmt_ns / OBMT_REV_NS


class PhotoGaps:
    """Find inclusive PHOTO gaps in the supplied OBMT unit, never in G time."""

    def __init__(self, rows, unit="rev"):
        self.unit = unit
        self.rows = None if rows is None else sorted(
            (row for row in rows if row.get("processing_module", "PHOTO") == "PHOTO"),
            key=lambda row: row["start_time"])
        self.starts = [row["start_time"] for row in (self.rows or ())]
        self.max_ends = []
        self._entries = []
        fov_map = {"preceding": 1, "following": 2}
        end = -np.inf
        for row in self.rows or ():
            end_t = row["end_time"]
            end = max(end, end_t)
            self.max_ends.append(end)
            gap_row = row["ccd_row"]
            gap_fov = row["fov"]
            labelled = None if gap_fov is None else fov_map.get(str(gap_fov).lower())
            self._entries.append((
                end_t,
                gap_row,
                gap_row not in (0, None),
                gap_row in CCD_ROWS,
                gap_fov is not None,
                labelled,
                row["strip"],
                row["window_class"],
                row["gate"],
            ))

    def match(self, tid, selectors):
        if self.rows is None:
            return NOT_TESTABLE, "The DR4 photometry gap table is unavailable."
        if tid is None:
            return NOT_TESTABLE, "The transit ID is unavailable."
        obmt = transit_obmt(tid, self.unit)
        lo = bisect_left(self.max_ends, obmt)
        hi = bisect_right(self.starts, obmt)
        if lo >= hi:
            return PASSED, "No DR4 photometry gap matches this transit."
        row, fov = cfg.ccd_row(tid), cfg.fov(tid)
        row_valid = row in CCD_ROWS
        fov_valid = fov in (1, 2)
        undecided = False
        entries = self._entries
        for i in range(lo, hi):
            end_t, gap_row, check_row, gap_row_valid, has_fov, labelled, g_strip, g_wc, g_gate = entries[i]
            if end_t < obmt:
                continue
            is_unknown = False
            if check_row:
                if gap_row_valid and row_valid:
                    if row != gap_row:
                        continue
                else:
                    is_unknown = True
            if has_fov:
                if labelled is not None and fov_valid:
                    if labelled != fov:
                        continue
                else:
                    # Do not guess the encoding of an unlabelled numeric gap FoV.
                    is_unknown = True
            if g_strip is not None:
                measured = selectors.get("strip")
                if measured is None:
                    is_unknown = True
                elif measured != g_strip:
                    continue
            if g_wc is not None:
                measured = selectors.get("window_class")
                if measured is None:
                    is_unknown = True
                elif measured != g_wc:
                    continue
            if g_gate is not None:
                measured = selectors.get("gate")
                if measured is None:
                    is_unknown = True
                elif measured != g_gate:
                    continue
            if not is_unknown:
                return FAILED, "The transit matches a DR4 photometry gap."
            undecided = True
        if undecided:
            return NOT_TESTABLE, "A DR4 photometry gap overlaps the transit but its selectors cannot be matched."
        return PASSED, "No DR4 photometry gap matches this transit."


def ccd_count_mask(row):
    """Per-transit CCD-count rule (cfg.CCD_MIN_N_OBS); None while the owner has not decided the threshold."""
    threshold = cfg.CCD_MIN_N_OBS
    if threshold is None:
        return None
    n_obs = row.get("g_n_obs")
    if n_obs is None:
        return NOT_TESTABLE, f"g_n_obs is missing; the CCD-count rule (CCD_MIN_N_OBS = {threshold}) cannot be checked."
    if n_obs < threshold:
        return FAILED, f"LOW_G_N_OBS: g_n_obs = {n_obs} is below CCD_MIN_N_OBS = {threshold} ({cfg.CCD_RULE_RECORD})."
    return PASSED, None


def transit_mask(row, gaps, mag=None, *, af=None):
    """The single per-transit mask: Test 4's ESA flags and May 2015 mask, then the CCD-count rule.

    Combined fail closed: FAILED wins over NOT_TESTABLE, which wins over PASSED, so the CCD rule only demotes.
    """
    result = _test4_flag_mask(row, gaps, mag, af=af)
    ccd = ccd_count_mask(row)
    if ccd is None or result[0] == FAILED or ccd[0] == PASSED:
        return result
    if ccd[0] == FAILED or result[0] == PASSED:
        return ccd
    return result


def _test4_flag_mask(row, gaps, mag=None, *, af=None):
    """Test 4's independent ESA flags and third-party May 2015 mask."""
    phot = row.get("phot_ccd_proc_flags")
    if phot is None and af is not None:
        phot = af.get("phot_ccd_proc_flags")
    tid = row.get("transit_id")
    has_null_flag = False
    if phot is None:
        has_null_flag = True
    else:
        if len(phot) != PHOT_FLAG_SLOTS:
            raise ValueError(f"phot_ccd_proc_flags must have {PHOT_FLAG_SLOTS} slots, found {len(phot)}.")
        end_slot = AF.stop - 1 if (tid is not None and cfg.ccd_row(tid) == AF_ROW_WITHOUT_AF9) else AF.stop
        sat_bit = cfg.AF_SATELLITE_EVENT
        for i in range(AF.start, end_slot):
            flag = phot[i]
            if flag is None:
                has_null_flag = True
            elif (flag if type(flag) is int else int(flag)) & sat_bit:
                return FAILED, "ESA phot_ccd_proc_flags bit 8 marks a satellite event in an AF CCD."
    acq = row.get("transit_acq_flags")
    if acq is None and af is not None:
        acq = af.get("transit_acq_flags")
    if acq is not None and acq & cfg.AF_AC_TRIMMED:
        return FAILED, "ESA transit_acq_flags bit 12 marks AC-trimmed AF2-9 windows (ESA DR4 Event Log)."
    photo_gap = gaps.match(tid, row.get("gap_selectors") or {})
    if photo_gap[0] == FAILED:
        return photo_gap
    if tid is None:
        value = row.get("g_time")
        lo, hi = cfg.MAY2015_G_TIME
        in_may = value is not None and lo <= value <= hi
    else:
        value = (cfg.TRANSIT_OBMT_NS * ((tid >> 17) & 0x000003FFFFFFFFFF)) / OBMT_REV_NS
        lo, hi = cfg.MAY2015_OBMT
        in_may = lo <= value <= hi
    if in_may:
        mag_finite = mag is not None and _NEG_INF < mag < _INF
        if (acq is not None and acq & cfg.AF_1D_WINDOW) or (mag_finite and mag >= cfg.MAY2015_MIN_G):
            return FAILED, ("The transit matches the third-party May 2015 mask (ESA DR4 Event Log OBMT window, "
                            "Taubenheim 2026, Zenodo 24817700 / GAIASD-1156, not an ESA Known Issues mask).")
        if not mag_finite or acq is None or not acq & cfg.AF_2D_WINDOW:
            return NOT_TESTABLE, "May 2015 mask scope is unknown without a known AF window type and finite G magnitude."
    if photo_gap[0] == NOT_TESTABLE:
        return photo_gap
    if has_null_flag:
        if acq is None:
            return NOT_TESTABLE, "The ESA flag checks lack AF slots in phot_ccd_proc_flags and transit_acq_flags."
        return NOT_TESTABLE, "The ESA flag checks lack AF slots in phot_ccd_proc_flags."
    if acq is None:
        return NOT_TESTABLE, "The ESA flag checks lack transit_acq_flags."
    return photo_gap


def transit_acq_flags(row, af):
    flags = row.get("transit_acq_flags")
    return af.get("transit_acq_flags") if flags is None else flags


def bad_interval(time, transit_id, gaps, gap_unit="rev", *, phot_ccd_proc_flags=None, transit_acq_flags=None,
                 g_n_obs=None):
    row = dict(g_time=time, transit_id=transit_id, phot_ccd_proc_flags=phot_ccd_proc_flags,
               transit_acq_flags=transit_acq_flags, g_n_obs=g_n_obs)
    return transit_mask(row, PhotoGaps(gaps, gap_unit))


I, F, S, B = pa.int64(), pa.float64(), pa.string(), pa.bool_()
LI, LF = pa.list_(I), pa.list_(F)
LINK = {"run": S, "directory": S}
KEY = {"source_id": I, "transit_id": I}
FIELD_AST = ("ra", "dec", "ref_epoch", "pmra", "pmdec")
FIELD = {"source_id": I, "target_source_id": I, **dict.fromkeys(FIELD_AST, F),
         "phot_g_mean_mag": F, "phot_g_mean_flux": F}
AF_FIELDS = {"af_flux": LF, "af_flux_error": LF, "phot_ccd_proc_flags": LI, "ccd_acq_flags": LI, "ccd_proc_flags": LI,
             "transit_acq_flags": I, "af2_ac": F}
AF_OPTIONAL = ("ccd_proc_flags", "transit_acq_flags", "af2_ac")
LC_NUM = ("g_time", "scan_pos_angle", "g_depth", "g_depth_error", "g_flux", "g_mag", "bp_mag", "rp_mag",
          "bp_flux", "bp_flux_error", "rp_flux", "rp_flux_error",
          "bp_flux_error_renormalized", "rp_flux_error_renormalized", "epoch_al_offset_arcsec")
LIGHTCURVE = {**KEY, "origin": S, **dict.fromkeys(LC_NUM, F), **dict.fromkeys(("valid", "baseline", "marked"), B),
              **dict.fromkeys(("epoch_blended", "epoch_multipeak"), B),
              **dict.fromkeys(("epoch_al_offset_basis", "epoch_al_offset_reason"), S),
              **dict.fromkeys(("transit_acq_flags", "transit_proc_flags", "g_n_obs"), I),
              **dict.fromkeys(("phot_ccd_proc_flags", "xp_ccd_info_flags"), LI)}
# g_n_obs is read so transit_mask can apply CCD_MIN_N_OBS; an absent column or a null value stays None
# (ccd_count_mask gives NOT_TESTABLE), never 0.
LIGHTCURVE_OPTIONAL = ("transit_acq_flags", "transit_proc_flags", "xp_ccd_info_flags", "g_n_obs",
                       "bp_flux_error_renormalized", "rp_flux_error_renormalized",
                       "epoch_blended", "epoch_multipeak", "epoch_al_offset_arcsec",
                       "epoch_al_offset_basis", "epoch_al_offset_reason",
                       "g_flux", "g_mag", "bp_mag", "rp_mag")
GAP = {"processing_module": S, "start_time": "numeric", "end_time": "numeric", "ccd_row": "selector",
       "fov": "selector", "strip": "selector", "window_class": "selector", "gate": "selector"}

ANGLE_FLOATS = ("angle_f_p", "angle_predicted_depth", "angle_near_depth", "angle_near_sigma")
ANGLE_COUNTS = ("angle_groups", "angle_baseline_n", "angle_near_n")
COLOUR_FLOATS = tuple(f"{band}_{key}" for band in ("bp", "rp") for key in ("depth", "depth_error"))
COLOUR_COUNTS = tuple(f"{band}_{key}_n" for band in ("bp", "rp") for key in ("marked", "baseline"))
SCAN_COUNTS = ("n_passed_scans", "n_failed_scans", "n_not_testable_scans", "required_unflagged_scans")
TEST_SCALARS = {**dict.fromkeys((*ANGLE_FLOATS, *COLOUR_FLOATS, "g_event_depth"), F),
                **dict.fromkeys((*ANGLE_COUNTS, *COLOUR_COUNTS, *SCAN_COUNTS), I)}
TEST_SCHEMA = pa.schema([pa.field(name, dtype, metadata={"unit": unit}) if unit else pa.field(name, dtype)
                         for name, dtype, unit in [
    ("source_id", I, None), ("test_number", I, None), ("test_name", S, None), ("result", S, None),
    ("reason", S, None), ("pre_f5_result", S, None), ("pre_f5_reason", S, None), ("scan_angle_provenance", S, None),
    *((name, dtype, "count" if dtype == I else "dimensionless")
                           for name, dtype in TEST_SCALARS.items()),
    ("test4_wide_status", S, None), ("test4_wide_reason", S, None),
    ("details_json", S, None),
]])
SCAN_SCHEMA = pa.schema([pa.field("source_id", I), pa.field("scan_index", I),
                         pa.field("g_time_first", F, metadata={"unit": f"days, {cfg.TIME_SCALE}"})] + [
    pa.field(f"{name}_{suffix}", dtype) for name in SCAN_NAMES for suffix, dtype in (
        ("result", S), ("flagged", B), ("reason", S)
    )
] + [pa.field("details_json", S)])


def read_rows(data, name, columns, *, optional=False, ids=None, optional_columns=()):
    """Project contracted columns with no casts, and keep IDs as Python ints."""
    path = data / f"{name}.parquet"
    if optional and not path.exists():
        return None
    schema = pq.read_schema(path)
    projected = {}
    for key, expected in columns.items():
        actual = schema.field(key).type if key in schema.names else None
        if actual is None and key in optional_columns:
            continue
        if actual is None:
            ok = False
        elif expected == "integer":
            ok = pa.types.is_integer(actual)
        elif expected == "numeric":
            ok = pa.types.is_integer(actual) or pa.types.is_floating(actual)
        elif expected == "selector":
            ok = pa.types.is_integer(actual) or actual in (S, pa.null())
        else:
            ok = actual == expected
        if not ok:
            raise ValueError(f"{name}.{key} must be {expected}, found {actual}.")
        projected[key] = expected
    filters = [(ids[0], "in", list(ids[1]))] if ids is not None else None
    return pq.read_table(path, columns=list(projected), filters=filters).to_pylist()


def index(rows, *columns, multiple=False):
    result = defaultdict(list) if multiple else {}
    match columns:
        case (c0,):
            if multiple:
                for row in rows:
                    key = row[c0]
                    if key is None:
                        raise ValueError(f"Null key in {columns}.")
                    result[key].append(row)
            else:
                for row in rows:
                    key = row[c0]
                    if key is None:
                        raise ValueError(f"Null key in {columns}.")
                    if key in result:
                        raise ValueError(f"Duplicate key {key} in {columns}.")
                    result[key] = row
            return result
        case (c0, c1):
            if multiple:
                for row in rows:
                    k0, k1 = row[c0], row[c1]
                    if k0 is None or k1 is None:
                        raise ValueError(f"Null key in {columns}.")
                    result[(k0, k1)].append(row)
            else:
                for row in rows:
                    k0, k1 = row[c0], row[c1]
                    if k0 is None or k1 is None:
                        raise ValueError(f"Null key in {columns}.")
                    key = (k0, k1)
                    if key in result:
                        raise ValueError(f"Duplicate key {key} in {columns}.")
                    result[key] = row
            return result
    for row in rows:
        key = tuple(row[name] for name in columns)
        if None in key:
            raise ValueError(f"Null key in {columns}.")
        if multiple:
            result[key].append(row)
        elif key in result:
            raise ValueError(f"Duplicate key {key} in {columns}.")
        else:
            result[key] = row
    return result


def numbers(rows, *columns):
    return np.array([[row[name] for name in columns] for row in rows], dtype=float).reshape(
        len(rows), len(columns)
    )


def scalar(value):
    return np.nan if value is None else value


def flag_slots(flags, size, name):
    if flags is None:
        return [None] * size
    if len(flags) != size:
        raise ValueError(f"{name} must have {size} slots, found {len(flags)}.")
    return flags


def af_arrays(row, phot_flags=None):
    """Use AF1 to AF9 only, with AF product photometric flags as a null-array fallback."""
    row = row or dict.fromkeys(AF_FIELDS)
    flux, error = (flag_slots(row[name], AF.stop - AF.start, name)
                   for name in ("af_flux", "af_flux_error"))
    if phot_flags is None:
        phot_flags = row["phot_ccd_proc_flags"]
    phot = flag_slots(phot_flags, PHOT_FLAG_SLOTS, "phot_ccd_proc_flags")[AF]
    acq = flag_slots(row["ccd_acq_flags"], ACQ_FLAG_SLOTS, "ccd_acq_flags")[AF]
    proc = flag_slots(row.get("ccd_proc_flags"), PROC_FLAG_SLOTS, "ccd_proc_flags")
    second = slice(AF.start + ACQ_FLAG_SLOTS, AF.stop + ACQ_FLAG_SLOTS)
    return (np.asarray(flux, float), np.asarray(error, float), np.asarray(phot), np.asarray(acq),
            np.asarray(proc[AF]), np.asarray(proc[second]))


def clean_baseline_flux(transits, af_rows, af_metadata, rule):
    fluxes = []
    for row in transits:
        tid = row["transit_id"]
        if not row["baseline"] or tid not in af_rows:
            continue
        meta = af_metadata.get(tid, {})
        arrays = af_rows[tid]
        keep, _ = af_measurements(tid, arrays, transit_acq_flags(row, meta), meta.get("af2_ac"))
        ccd_row = cfg.ccd_row(tid)
        if ccd_row in CCD_ROWS and len(keep) >= rule.min_ccds[ccd_row == AF_ROW_WITHOUT_AF9]:
            center = float(np.median(arrays[0][keep]))
            if positive(center):
                fluxes.append(center)
    return np.asarray(fluxes)


def load_product(data, product, schema, candidates, id_key, *, candidate=False):
    """Read an ESA product only. Packet paths and packet links are not science inputs."""
    from . import fetch_routed

    rows = read_rows(data, f"esa/{product}", schema, optional=True,
                     ids=None if candidate else (id_key, tuple(candidates)),
                     optional_columns=AF_OPTIONAL if product == "af" else ()) or []
    if candidate:
        fetch_routed.candidate_receipts(data, product, rows, candidates, id_key=id_key)
    return index(rows, id_key, multiple=True)


def reference_af_metadata(data, candidate_ids):
    """Only use reference AF fallback flags when a verified AF table is present."""
    if not (data / "esa" / "af.parquet").exists():
        return {}
    rows = load_product(data, "af", {**KEY, **AF_FIELDS}, candidate_ids, "source_id", candidate=True)
    return {sid: index(values, "transit_id") for sid, values in rows.items()}


def load_gaps(data, log, *, candidate=False):
    rows = read_rows(data, "esa/gaia_gap", GAP, optional=True)
    if candidate:
        from .fetch_routed import candidate_receipts

        status = candidate_receipts(data, "gaia_gap", rows or [], {None}, id_key=None)[None]
        if status == "FAILED":
            return None, "rev"
        if rows is None:
            raise ValueError("Missing GaiaGap table for a successful bucket receipt")
    elif rows is None or (log is not None and not any(
        row["product"] == "gaia_gap" and row["status"] in ("RETURNED", "EMPTY") for row in log
    )):
        return None, "rev"
    return validate_photo_gaps(rows, pq.read_schema(data / "esa" / "gaia_gap.parquet"))


def validate_photo_gaps(rows, schema):
    if any(row["processing_module"] != "PHOTO" for row in rows):
        raise ValueError("The Gaia gap input must contain only PHOTO rows.")
    if any(not (np.isfinite(scalar(row["start_time"])) and np.isfinite(scalar(row["end_time"]))
                and row["start_time"] <= row["end_time"]) for row in rows):
        raise ValueError("Invalid OBMT bounds in DR4 photometry gap table.")
    units = {(schema.field(name).metadata or {}).get(b"unit", b"").strip().lower()
             for name in ("start_time", "end_time")} - {b""}
    if units <= {b"rev", b"revolution", b"revolutions"}:
        return rows, "rev"  # T1 documents OBMT in revolutions when metadata are absent.
    if units <= {b"ns", b"nanosecond", b"nanoseconds"}:
        return rows, "ns"
    raise ValueError(f"Unexpected OBMT gap units: {sorted(units)}.")


def sky_vectors(ids, positions):
    coord = np.asarray([[scalar(positions[sid][key]) if sid in positions else np.nan
                         for key in ("ra", "dec")] for sid in ids]).reshape(-1, 2)
    return SkyCoord(coord[:, 0] * u.deg, coord[:, 1] * u.deg).cartesian.xyz.value.T


def cluster_timeline(ids, values):
    sizes = [len(values[sid]) for sid in ids]
    if not ids:
        return np.empty(0), np.empty(0, dtype=np.int64)
    times = np.concatenate([values[sid] for sid in ids])
    labels = np.repeat(np.arange(len(ids), dtype=np.int64), sizes)
    order = np.argsort(times, kind="stable")
    return times[order], labels[order]


def cluster_context(catalogue, marked, lightcurves, positions):
    """Build an uniterated comparison index, also useful for independent controls."""
    ids = [sid for sid in catalogue if marked.get(sid)]
    marks = {sid: [row["g_time"] for row in marked[sid]] for sid in ids}
    valid = {sid: [row["g_time"] for row in lightcurves[sid] if row["valid"]] for sid in ids}
    return cluster_reference(ids, marks, valid, positions)


def cluster_reference(ids, marks, valid, positions, *, valid_totals=None):
    totals = [len(valid[sid]) if valid_totals is None else valid_totals[sid] for sid in ids]
    return ({sid: i for i, sid in enumerate(ids)}, sky_vectors(ids, positions),
            np.asarray(totals, dtype=np.int64), cluster_timeline(ids, marks), cluster_timeline(ids, valid))


def clustering_inputs(sid, time, context, target_xyz=None):
    idx, xyz, totals, marked, valid = context
    own = idx.get(sid)
    if target_xyz is None:
        target_xyz = xyz[own] if own is not None else np.full(xyz.shape[1], np.nan)
    m_times, m_labels = marked
    v_times, v_labels = valid
    w0, w1 = cfg.CLUSTER_ALLSKY_D, cfg.CLUSTER_REGION_D
    m0 = m_labels[m_times.searchsorted(time - w0):m_times.searchsorted(time + w0, side="right")]
    m1 = m_labels[m_times.searchsorted(time - w1):m_times.searchsorted(time + w1, side="right")]
    v0 = v_labels[v_times.searchsorted(time - w0):v_times.searchsorted(time + w0, side="right")]
    v1 = v_labels[v_times.searchsorted(time - w1):v_times.searchsorted(time + w1, side="right")]
    n_src = len(totals)
    if w0 <= w1 and n_src:
        vc1_full = np.bincount(v1, minlength=n_src)
        mc1_full = np.bincount(m1, minlength=n_src)
        if own is not None:
            vc1_full[own] = 0
            mc1_full[own] = 0
        labels = np.flatnonzero(vc1_full | mc1_full)
        n_labels = len(labels)
        if n_labels:
            diff = xyz[labels] - target_xyz
            chord = np.sqrt(diff[:, 0] * diff[:, 0] + diff[:, 1] * diff[:, 1] + diff[:, 2] * diff[:, 2])
            region = np.where(np.isfinite(chord), (chord <= _CLUSTER_REGION_LIMIT).astype(int), -1)
            mc0 = np.bincount(m0, minlength=n_src)[labels] if len(m0) else np.zeros(n_labels, dtype=np.intp)
            vc0 = np.bincount(v0, minlength=n_src)[labels] if len(v0) else np.zeros(n_labels, dtype=np.intp)
            return [mc0, mc1_full[labels]], [vc0, vc1_full[labels]], totals[labels], region
        empty_i = np.empty(0, dtype=np.intp)
        return [empty_i, empty_i], [empty_i, empty_i], totals[labels], np.empty(0, dtype=int)
    if own is not None:
        m0 = m0[m0 != own]
        m1 = m1[m1 != own]
        v0 = v0[v0 != own]
        v1 = v1[v1 != own]
    if len(m1) and len(v1):
        labels = np.unique(np.concatenate((m1, v1)))
    elif len(v1):
        labels = np.unique(v1)
    elif len(m1):
        labels = np.unique(m1)
    else:
        labels = np.empty(0, dtype=np.int64)
    n_labels = len(labels)
    if n_labels:
        chord = np.linalg.norm(xyz[labels] - target_xyz, axis=1)
        region = np.where(np.isfinite(chord), (chord <= _CLUSTER_REGION_LIMIT).astype(int), -1)
        mc0 = np.bincount(labels.searchsorted(m0), minlength=n_labels) if len(m0) else np.zeros(n_labels, dtype=np.intp)
        mc1 = np.bincount(labels.searchsorted(m1), minlength=n_labels) if len(m1) else np.zeros(n_labels, dtype=np.intp)
        vc0 = np.bincount(labels.searchsorted(v0), minlength=n_labels) if len(v0) else np.zeros(n_labels, dtype=np.intp)
        vc1 = np.bincount(labels.searchsorted(v1), minlength=n_labels) if len(v1) else np.zeros(n_labels, dtype=np.intp)
    else:
        region = np.empty(0, dtype=int)
        mc0 = mc1 = vc0 = vc1 = np.empty(0, dtype=np.intp)
    return [mc0, mc1], [vc0, vc1], totals[labels], region


def cluster_opportunities(rows):
    """Pack valid, unmasked opportunities without casting transit IDs to float."""
    return np.fromiter(((r["transit_id"], r["g_time"]) for r in rows), dtype=OPPORTUNITY_DTYPE)


def fit_clustering(marked, valid, positions, intervals, *, round_references=None):
    """Refit in simultaneous exclusion-only rounds, optionally retaining each reference."""
    ids = sorted(sid for sid, rows in marked.items() if rows)
    by_scan = {(sid, scan): rows for sid in ids
               for scan, rows in index(marked[sid], "scan_index", multiple=True).items()}
    frozen = {}
    background = {sid: valid[sid] for sid in ids}
    # Keep the initial unmasked denominator. Removing a bad trial reduces
    # opportunity at its own epoch, without raising the rate elsewhere.
    totals = {sid: len(background[sid]) for sid in ids}
    while True:
        marks = defaultdict(list)
        for (sid, _), rows in by_scan.items():
            marks[sid].extend(r["g_time"] for r in rows if intervals[sid, r["transit_id"]][0] != FAILED)
        active = [sid for sid, times in marks.items() if times]
        reference = cluster_reference(active, marks, {sid: background[sid]["g_time"] for sid in active},
                                      positions, valid_totals=totals)
        if round_references is not None:
            round_references.append(reference)
        remaining, provisional, flagged = {}, {}, defaultdict(list)
        for key_scan, rows in by_scan.items():
            sid, _ = key_scan
            transit_results = {}
            for row in rows:
                key = sid, row["transit_id"]
                interval = intervals[key]
                if interval[0] == FAILED:
                    result = (*interval, {})
                else:
                    result = time_cluster(*clustering_inputs(sid, row["g_time"], reference), interval)
                transit_results[key] = result
            if any(answer[0] == FAILED for answer in transit_results.values()):
                frozen.update(transit_results)
                flagged[sid].extend(r["transit_id"] for r in rows)
            else:
                remaining[key_scan] = rows
                provisional.update(transit_results)
        if not flagged:
            frozen.update(provisional)
            return reference, frozen
        for sid, tids in flagged.items():
            opportunities = background[sid]
            background[sid] = opportunities[~np.isin(opportunities["transit_id"], np.asarray(tids, dtype=np.int64))]
        by_scan = remaining


def cluster_population(lightcurves, marked, positions, masks, *, round_references=None):
    intervals = {}
    valid = {}
    for sid, rows in lightcurves.items():
        by_id = {}
        for row in rows:
            if row["valid"]:
                tid = row["transit_id"]
                by_id[tid] = masks(sid, row)
        if marked.get(sid):
            valid[sid] = cluster_opportunities(row for row in rows
                                               if row["valid"] and by_id[row["transit_id"]][0] != FAILED)
        intervals.update({(sid, row["transit_id"]): by_id[row["transit_id"]]
                          for row in marked.get(sid, ())})
    return fit_clustering(marked, valid, positions, intervals, round_references=round_references)


def candidate_test4_marks(data, candidates, lightcurves, *, pinned_only=False):
    """Reconstruct the audited reference on the candidate cohort's verified photometry."""
    from . import candidates as roster, events, fetch_routed, window_provenance as provenance

    root = data / "candidates"
    path = root / roster.TEST4_REFERENCE
    cand_path = root / "candidates.parquet"
    # Owner FC3=(a): frozen Test 4 reference must stay on the in_fixed cohort.
    fixed_ids = roster.read_roster_sets(cand_path)[1] if cand_path.is_file() else set(candidates)
    expected = json.loads((root / "summary.json").read_text(encoding="utf-8")).get("test4_reference_sha256")
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
            raise ValueError("Candidate Test 4 reference SHA-256 differs from candidate build")
    rows = roster.parquet_rows(path, provenance.TEST4_REFERENCE_SCHEMA)
    keys, targets = set(), defaultdict(list)
    for row in rows:
        sid, eid = provenance.key(row)
        origin = row["reference_origin"]
        pinned = origin == provenance.TEST4_PINNED
        key = (sid, eid, pinned)
        if (sid not in candidates or sid not in fixed_ids or key in keys or row["gate_passed"] is not True
                or (not pinned and (origin != row["event_window_source"]
                                    or origin not in provenance.CANDIDATE_SOURCES - {"none"}
                                    or (row["n_marked_transits"] or 0) <= 0
                                    or row["replay_transit_ids"] is not None))):
            raise ValueError("Candidate Test 4 reference includes foreign, duplicate or unverified events")
        keys.add(key)
        if pinned or not pinned_only:
            targets[sid].append(dict(row, sign=row["event_sign"], **dict(
                zip(events.CAMPAIGN_WINDOW, (row[name] for name in provenance.TIMES), strict=True))))
    without_phot = {sid for sid, group in targets.items() if sid not in lightcurves
                    and any(r["event_window_source"] != "none" and r["n_marked_transits"] != 0 for r in group)}
    if without_phot:
        photometry = fetch_routed.candidate_receipts(
            data, "phot", (row for curve in lightcurves.values() for row in curve), candidates)
        if any(photometry[sid] != "EMPTY" for sid in without_phot):
            raise ValueError("Candidate Test 4 reference photometry is unverified")
    marked = {}
    for sid, group in targets.items():
        # A pinned row may use the historical replay-to-window fallback. A strict
        # candidate replay instead requires its entire audited exact list.
        union = {}
        for row in group:
            replay = row["replay_transit_ids"]
            marks, _, _ = events.select_event(row, lightcurves.get(sid, ()),
                                             dict(sign=row["event_sign"], marked_transit_ids=replay)
                                             if replay is not None else None)
            union.update((mark["transit_id"], mark) for mark in marks)
        ordered = sorted(union.values(), key=lambda row: (row["g_time"], row["transit_id"]))
        if ordered:
            marked[sid] = [dict(row, scan_index=scan) for row, scan in zip(
                ordered, events.scan_indices(row["g_time"] for row in ordered), strict=True)]
    return marked


def replay_clustering(sid, by_scan, references, masks, target_xyz):
    """Freeze an external scan at its first failing round, or use the converged round."""
    outcomes = {}
    for transits in by_scan.values():
        intervals = [(row, masks(sid, row)) for row in transits]
        for reference in references:
            scan = {(sid, row["transit_id"]): (*interval, {}) if interval[0] == FAILED else
                    time_cluster(*clustering_inputs(sid, row["g_time"], reference, target_xyz), interval)
                    for row, interval in intervals}
            if any(result[0] == FAILED for result in scan.values()):
                break
        outcomes.update(scan)
    return outcomes


def calibration_rate(count, total):
    from .stats import wilson

    return dict(count=count, total=total, rate=count / total if total else None,
                wilson95=wilson(count, total) if total else [None, None])


def k4_shuffle(lightcurves, marks_per_source, positions, *, seed, masks):
    """Diagnostic only, not a calibration receipt. Supply pre-filtered Q1 non-candidate controls.

    Shuffle their unmasked valid transits, then run Test 4.
    """
    from .events import scan_indices

    rng = np.random.default_rng(seed)
    marks, intervals, valid = {}, {}, {}
    for sid, count in sorted(marks_per_source.items()):
        rows = sorted((row for row in lightcurves[sid] if row["valid"]),
                      key=lambda row: (row["g_time"], row["transit_id"]))
        outcomes = {r["transit_id"]: masks(sid, r) for r in rows}
        rows = [r for r in rows if outcomes[r["transit_id"]][0] != FAILED]
        if not 0 <= count <= len(rows):
            raise ValueError(f"K4 shuffle count exceeds valid transit coverage for source {sid}.")
        chosen = [rows[i] for i in sorted(rng.choice(len(rows), count, replace=False))]
        marks[sid] = [dict(row, scan_index=scan) for row, scan in zip(
            chosen, scan_indices(r["g_time"] for r in chosen), strict=True)]
        intervals.update({(sid, r["transit_id"]): outcomes[r["transit_id"]] for r in chosen})
        valid[sid] = cluster_opportunities(rows)
    _, fitted = fit_clustering(marks, valid, positions, intervals)
    counts = Counter(scan_result(fitted[sid, r["transit_id"]][:2] for r in rows)[0]
                     for sid, source_marks in marks.items()
                     for rows in index(source_marks, "scan_index", multiple=True).values())
    total, flags = sum(counts.values()), counts[FAILED]
    limit = cfg.K4_MAX_FALSE_FLAG_RATE
    passed = None
    if total >= cfg.K4_MIN_NULL_N and (flags + counts[NOT_TESTABLE]) / total <= limit:
        passed = True
    elif total and flags / total > limit:
        passed = False
    return dict(seed=seed, p_limit=cfg.CLUSTER_P, max_false_flag_rate=limit, passed=passed,
                untestable=counts[NOT_TESTABLE], false_flags=calibration_rate(flags, total))


def k5_calibration(cases, *, rules=None, g_edges=cfg.CALIBRATION_G_EDGES):
    """Score proposed AF cuts on preselected known-truth non-candidate input cases.

    Each case supplies G, cohort (signal/artefact/null), a marked transit, an
    optional AF metadata row for each transit, and the already masked light curve.
    No settings are written and this function cannot activate Test 5.
    """
    from .events import additional_flux_error, baseline_magnitude

    require_g_edges({"g_edges": g_edges})
    if rules is None:
        rules = [AFRule(min_ccds=minimum) for minimum in (cfg.AF_MIN_CCDS, cfg.AF_MIN_CCDS_ALTERNATIVE)]
    cohorts = ("signal", "artefact", "null")
    eligible = []
    for case in cases:
        magnitude = case.get("g")
        if case["cohort"] not in cohorts:
            raise ValueError("Invalid K5 control cohort.")
        if in_design_range(magnitude):
            row, metadata = case["marked"], case["af"]
            flags = {r["transit_id"]: r.get("phot_ccd_proc_flags") for r in case["curve"]}
            flags[row["transit_id"]] = row.get("phot_ccd_proc_flags")
            arrays = {tid: af_arrays(info, flags.get(tid)) for tid, info in metadata.items()}
            additional = additional_flux_error("af", baseline_magnitude(case["curve"], "g"))
            eligible.append((case, arrays, additional))
    results = []
    for rule in rules:
        by_class = {cohort: Counter() for cohort in cohorts}
        by_row = Counter()
        for case, arrays, additional in eligible:
            row, metadata = case["marked"], case["af"]
            tid = row["transit_id"]
            meta = metadata.get(tid, {})
            baseline = clean_baseline_flux(case["curve"], arrays, metadata, rule)
            status, _, _ = af_coherence(tid, arrays[tid] if tid in arrays else af_arrays(None),
                                        transit_acq_flags(row, meta), meta.get("af2_ac"),
                                        baseline, scalar(row["g_depth"]), rule, additional_error=additional)
            by_class[case["cohort"]][status] += 1
            by_row[str(cfg.ccd_row(tid))] += 1
        signal, artefact, null = [by_class[key] for key in cohorts]
        recovery = calibration_rate(signal[PASSED], sum(signal.values()))
        leakage = calibration_rate(artefact[PASSED] + artefact[NOT_TESTABLE], sum(artefact.values()))
        false_flags = calibration_rate(null[FAILED], sum(null.values()))
        complete = (valid_af_threshold(rule.max_scatter_ratio) and
                    recovery["total"] >= cfg.K5_MIN_SIGNAL_ARTEFACT_N and
                    leakage["total"] >= cfg.K5_MIN_SIGNAL_ARTEFACT_N and
                    false_flags["total"] >= cfg.K5_MIN_NULL_N)
        passed = None
        if complete:
            limit = cfg.K5_MAX_NULL_FALSE_FLAGS
            if (recovery["rate"] < cfg.K5_MIN_SIGNAL_RECOVERY or
                    leakage["rate"] > cfg.K5_MAX_ARTEFACT_LEAKAGE or false_flags["rate"] > limit):
                passed = False
            elif (null[FAILED] + null[NOT_TESTABLE]) / false_flags["total"] <= limit:
                passed = True
        results.append(dict(settings=vars(rule), outcome_counts={k: dict(v) for k, v in by_class.items()},
                            counts_by_ccd_row=dict(by_row), signal_recovery=recovery,
                            artefact_leakage=leakage, null_false_flags=false_flags, passed=passed))
    return stamp_g_edges(dict(max_g=g_edges[-1], eligible_cases=len(eligible), settings=results))


def scan_angle_for_curve(lightcurve, event_depth, *, thresholds):
    """Evaluate Test 1B on its own using the light-curve selection flags."""
    angle, depth, error, times = numbers(lightcurve, "scan_pos_angle", "g_depth", "g_depth_error", "g_time").T
    flags = np.asarray([[row[name] for name in ("valid", "baseline", "marked")]
                        for row in lightcurve], dtype=bool).reshape(-1, 3)
    valid, base, marked = flags.T
    return scan_angle(angle, valid, base, marked, depth, error, event_depth, times=times, thresholds=thresholds,
                      missing_reasons=[row.get("scan_law_reason") for row in lightcurve])


def angle_test(lightcurve, event_depth, *, esa_row=None, target=None, phot_proc_flag=None,
               calibration=Calibration()):
    target = target or {}
    n_valid = sum(row["valid"] for row in lightcurve)
    status_a, reason_a, evidence_a = spurious_signal(
        esa_row, phot_proc_flag, scalar(target.get("phot_g_mean_mag")), n_valid)
    details = dict(test_1a=dict(result=status_a, reason=reason_a, **evidence_a),
                   test_1b_k1=("PASSED" if calibration.dpac_reproduced is True else
                               "DROPPED" if calibration.dpac_reproduced is False else "PENDING"))
    if status_a == FAILED or calibration.dpac_reproduced is False:
        return status_a, reason_a, details
    if calibration.dpac_reproduced is None:
        if not positive(event_depth):
            return NOT_TESTABLE, NON_POSITIVE_G_DEPTH, details
        return NOT_TESTABLE, "Test 1B awaits K1 reproduction of DPAC on non-candidates.", details
    # Owner decision Q1, 2026-12-07, chosen after seeing candidate data. Test 1A stays fixed.
    if calibration.calibrated_bins is not None:
        outside = bin_coverage_outcome(
            "K1", target.get("phot_g_mean_mag"),
            calibration.calibrated_bins.get("K1", ()),
            covered_max_g=None, g_edges=calibration.g_edges or cfg.CALIBRATION_G_EDGES,
        )
    else:
        outside = design_range_outcome(target.get("phot_g_mean_mag"))
    unrestricted = (scan_angle_for_curve(lightcurve, event_depth, thresholds=calibration.k1)
                    if positive(event_depth) else (NOT_TESTABLE, NON_POSITIVE_G_DEPTH, {}))
    status_b, reason_b, evidence_b = apply_g_coverage(unrestricted, outside, preserve_failure=False)
    gate_evidence = {key: evidence_b[key] for key in ("unrestricted_result", "unrestricted_reason")
                     if key in evidence_b}
    details.update(evidence_b, test_1b=dict(gate_evidence, result=status_b, reason=reason_b,
                                            thresholds=asdict(calibration.k1)))
    if status_b != PASSED:
        return status_b, reason_b, details
    return status_a, reason_a if status_a != PASSED or evidence_a.get("label") else reason_b, details


def source_colour(lightcurve, event_depth, *, geometry_shared=(), xpc=(), phot_proc_flag=None,
                  pass_sigma=None, masked=()):
    n_lc = len(lightcurve)
    cleaned = np.zeros((n_lc, 2), dtype=bool)
    shared = np.zeros((n_lc, 2), dtype=bool)
    flux = np.empty((n_lc, 2), dtype=float)
    err = np.empty((n_lc, 2), dtype=float)
    marked_arr = np.zeros(n_lc, dtype=bool)
    baseline_arr = np.zeros(n_lc, dtype=bool)
    bp_acq_mask, rp_acq_mask = cfg.XP_BAD_ACQ_MASKS
    xp_slot_count = len(cfg.XP_BAD_ACQ_MASKS)
    xp_ccd_mask = cfg.XP_BAD_CCD_MASK
    share_reasons = {}
    for i, row in enumerate(lightcurve):
        acq = row.get("transit_acq_flags")
        xp = row.get("xp_ccd_info_flags")
        if xp is not None and len(xp) != xp_slot_count:
            raise ValueError(f"Transit {row['transit_id']} xp_ccd_info_flags has {len(xp)} slots, expected {xp_slot_count}")
        if acq is not None and xp is not None:
            xp0, xp1 = xp[0], xp[1]
            if not (acq & bp_acq_mask) and xp0 is not None and not (xp0 & xp_ccd_mask):
                cleaned[i, 0] = True
            if not (acq & rp_acq_mask) and xp1 is not None and not (xp1 & xp_ccd_mask):
                cleaned[i, 1] = True
        bf = row["bp_flux"]
        rf = row["rp_flux"]
        flux[i, 0] = np.nan if bf is None else bf
        flux[i, 1] = np.nan if rf is None else rf
        be = row.get("bp_flux_error_renormalized")
        re_ = row.get("rp_flux_error_renormalized")
        err[i, 0] = np.nan if be is None else be
        err[i, 1] = np.nan if re_ is None else re_
        if row["baseline"]:
            baseline_arr[i] = True
        if not row["marked"]:
            continue
        tid = row["transit_id"]
        if tid not in masked:
            marked_arr[i] = True
        flags = flag_slots(row.get("phot_ccd_proc_flags"), PHOT_FLAG_SLOTS, "phot_ccd_proc_flags")
        for col, band in enumerate(("bp", "rp")):
            flag = flags[PHOT_FLAG_SLOTS - 2 + col]
            reasons = []
            if tid in geometry_shared:
                reasons.append("field half-window and flux ratio")
            if flag is not None and flag & cfg.XP_CROWDING_BIT:
                reasons.append("phot_ccd_proc_flags bit 12")
            if (tid, band) in xpc:
                reasons.append("xp_epoch_crowding")
            if reasons:
                shared[i, col] = True
                share_reasons.setdefault(str(tid), {})[band] = reasons
    result, reason, details = bp_rp(
        flux, err, marked_arr, baseline_arr, event_depth, clean=cleaned, shared=shared,
        phot_proc_flag=phot_proc_flag, pass_sigma=pass_sigma)
    details["window_sharing"] = share_reasons
    return result, reason, details


def apply_g_coverage(outcome, outside, *, preserve_failure=True):
    """Limit the calibrated decision without suppressing a fixed-rule flag."""
    if outside is None:
        return outcome
    status, reason, details = outcome
    coverage_status, coverage_reason, coverage_details = outside
    details = dict(details, **coverage_details, g_coverage_result=coverage_status, g_coverage_reason=coverage_reason)
    if status in (PASSED, NOT_TESTABLE) or (status == FAILED and not preserve_failure):
        return coverage_status, coverage_reason, dict(details, unrestricted_result=status, unrestricted_reason=reason)
    return status, reason, details


def source_photometry(lightcurve, event_depth, *, esa_row=None, target=None, phot_proc_flag=None,
                     geometry_shared=(), xpc=(), calibration=Calibration(), masked=()):
    extra = {"calibrated_bins": calibration.calibrated_bins} if calibration.calibrated_bins is not None else {}
    outside = g_coverage_outcome(calibration.g_coverage, "K6", (target or {}).get("phot_g_mean_mag"),
                                 g_edges=calibration.g_edges, **extra)
    return {
        "scan_angle": angle_test(lightcurve, event_depth, esa_row=esa_row, target=target,
                                 phot_proc_flag=phot_proc_flag, calibration=calibration),
        "bp_rp": apply_g_coverage(source_colour(
            lightcurve, event_depth, geometry_shared=geometry_shared, xpc=xpc, phot_proc_flag=phot_proc_flag,
            pass_sigma=calibration.bprp_pass_sigma, masked=masked), outside),
    }


def _batch_field_offsets(candidates, marked, field, sources):
    """Precompute field arrays and vectorized offsets_at_transit across all candidate transits."""
    field_arrays = {}
    offsets = {}
    jobs = []
    time_parts, ra_parts, dec_parts = [], [], []
    fr_parts, fd_parts, ep_parts, pmra_parts, pmdec_parts = [], [], [], [], []
    for sid in candidates:
        f_rows = field.get(sid)
        if f_rows is None:
            continue
        by_id = index(f_rows, "source_id")
        by_id.pop(sid, None)
        others = [by_id[key] for key in sorted(by_id)]
        astrometry = numbers(others, *FIELD_AST)
        field_arrays[sid] = (others, astrometry)
        g_depth = scalar(sources.get(sid, {}).get("g_event_depth"))
        if not positive(g_depth):
            continue
        m_rows = marked.get(sid, ())
        if not m_rows:
            continue
        n_ast = len(astrometry)
        if not n_ast:
            empty = np.empty(0)
            for row in m_rows:
                offsets[(sid, row["transit_id"])] = (empty, empty)
            continue
        fr, fd, epoch, pmra, pmdec = astrometry.T
        good = np.isfinite(fr) & np.isfinite(fd) & np.isfinite(epoch)
        if not good.any():
            for row in m_rows:
                ra, dec = scalar(row["ra"]), scalar(row["dec"])
                if np.isfinite(ra) and np.isfinite(dec):
                    nan_arr = np.full(n_ast, np.nan)
                    offsets[(sid, row["transit_id"])] = (nan_arr, nan_arr.copy())
            continue
        good_idx = np.flatnonzero(good)
        n_good = len(good_idx)
        fr_g, fd_g, ep_g, pmra_g, pmdec_g = fr[good_idx], fd[good_idx], epoch[good_idx], pmra[good_idx], pmdec[good_idx]
        for row in m_rows:
            ra, dec = scalar(row["ra"]), scalar(row["dec"])
            if not (np.isfinite(ra) and np.isfinite(dec)):
                continue
            jobs.append((sid, row["transit_id"], n_ast, good_idx, n_good))
            time_parts.append(np.full(n_good, row["g_time"], dtype=float))
            ra_parts.append(np.full(n_good, ra, dtype=float))
            dec_parts.append(np.full(n_good, dec, dtype=float))
            fr_parts.append(fr_g)
            fd_parts.append(fd_g)
            ep_parts.append(ep_g)
            pmra_parts.append(pmra_g)
            pmdec_parts.append(pmdec_g)
    if jobs:
        all_times = np.concatenate(time_parts)
        all_ra = np.concatenate(ra_parts)
        all_dec = np.concatenate(dec_parts)
        all_fr = np.concatenate(fr_parts)
        all_fd = np.concatenate(fd_parts)
        all_ep = np.concatenate(ep_parts)
        all_pmra = np.concatenate(pmra_parts)
        all_pmdec = np.concatenate(pmdec_parts)
        obs = Time(TIME_ZERO_JD, all_times, format="jd", scale="tcb")
        dt = (obs - Time(all_ep, format="jyear", scale="tcb")).to_value(u.yr)
        usable = (np.isfinite(all_pmra) & np.isfinite(all_pmdec)) | (dt == 0)
        east_all = np.full(len(all_times), np.nan)
        north_all = np.full(len(all_times), np.nan)
        u_idx = np.flatnonzero(usable)
        if len(u_idx):
            dt_u = dt[u_idx]
            dx = np.where(dt_u == 0, 0, all_pmra[u_idx] * dt_u)
            dy = np.where(dt_u == 0, 0, all_pmdec[u_idx] * dt_u)
            target_sc = SkyCoord(all_ra[u_idx] * u.deg, all_dec[u_idx] * u.deg)
            field_sc = SkyCoord(all_fr[u_idx] * u.deg, all_fd[u_idx] * u.deg)
            field_sc = field_sc.directional_offset_by(np.arctan2(dx, dy) * u.rad, np.hypot(dx, dy) * u.mas)
            lon, lat = target_sc.spherical_offsets_to(field_sc)
            east_all[u_idx], north_all[u_idx] = lon.arcsec, lat.arcsec
        pos = 0
        for sid, tid, n_ast, good_idx, n_good in jobs:
            east = np.full(n_ast, np.nan)
            north = np.full(n_ast, np.nan)
            east[good_idx] = east_all[pos:pos + n_good]
            north[good_idx] = north_all[pos:pos + n_good]
            pos += n_good
            offsets[(sid, tid)] = (east, north)
    return field_arrays, offsets


def scan_tests(sid, marked, field, target, event_depth, af_rows, clean_baseline, moving, context,
               masks, af_metadata, af_rule, *, cluster_outcomes=None, target_xyz=None, round_references=None,
               curve=(), geometry_shared=None, additional_af_error=0., calibration=Calibration(),
               event_log_context=None, _precomputed_field=None, _precomputed_offsets=None, _individual=None):
    """Evaluate every marked transit and retain the evidence for each scan flag."""
    if _precomputed_field is None and field is None:
        astrometry = mags = flux = None
    else:
        if _precomputed_field is not None:
            others, astrometry = _precomputed_field
        else:
            by_id = index(field, "source_id")
            by_id.pop(sid, None)
            others = [by_id[key] for key in sorted(by_id)]
            astrometry = numbers(others, *FIELD_AST)
        mags, flux = numbers(others, "phot_g_mean_mag", "phot_g_mean_flux").T
    target_flux = scalar(target.get("phot_g_mean_flux"))
    target_g = target.get("phot_g_mean_mag")
    af_active = calibration.k5 is not None
    extra_bins = {"calibrated_bins": calibration.calibrated_bins} if calibration.calibrated_bins is not None else {}
    uncovered = {name: outcome for name, test in (("time_cluster", "K4"), ("af_coherence", "K5"))
                 if (test != "K5" or af_active)
                 and (outcome := g_coverage_outcome(calibration.g_coverage, test, target_g,
                                                    g_edges=calibration.g_edges, **extra_bins)) is not None}

    def covered(name, decision):
        outside = uncovered.get(name)
        # Owner decision Q1, 2026-12-07, chosen after seeing candidate data.
        # An active K5 flag is calibrated, not a fixed rule outside the design.
        preserve = name != "af_coherence" or outside is None or not outside[2].get("outside_design")
        return apply_g_coverage(decision, outside, preserve_failure=preserve)
    baseline_ipd = baseline_ipd_code(curve)
    by_transit = index(curve, "transit_id")

    def curve_mask(source_id, row):
        return masks(source_id, by_transit.get(row["transit_id"], row))

    by_scan = index(marked, "scan_index", multiple=True)
    results = defaultdict(list)
    examples = defaultdict(dict)
    missing_af = af_arrays(None)
    if round_references:
        cluster_outcomes = replay_clustering(sid, by_scan, round_references, curve_mask, target_xyz)
    cluster_outcomes = cluster_outcomes or {}
    scans = []
    failed_test4_transits = set()
    af_rule = calibration.k5 or af_rule
    for scan_index, transits in sorted(by_scan.items()):
        evidence = defaultdict(list)
        scan = dict(source_id=sid, scan_index=scan_index, g_time_first=transits[0]["g_time"])
        for row in transits:
            tid, time = row["transit_id"], row["g_time"]
            ra, dec = scalar(row["ra"]), scalar(row["dec"])
            if not positive(event_depth):
                nearby = NOT_TESTABLE, NON_POSITIVE_G_DEPTH, {}
            elif astrometry is None:
                nearby = neighbour(np.nan, None, None, None, None, target_flux, event_depth)
            elif len(astrometry) and not (np.isfinite(ra) and np.isfinite(dec)):
                nearby = NOT_TESTABLE, "The propagated candidate position is missing.", {}
            else:
                cached = None if _precomputed_offsets is None else _precomputed_offsets.get((sid, tid))
                if cached is not None:
                    east, north = cached
                else:
                    east, north = offsets_at_transit(time, ra, dec, astrometry)
                angle = scalar(row["scan_pos_angle"])
                nearby = neighbour(angle, east, north, mags, flux, target_flux, event_depth)
                if geometry_shared is not None and xp_window_geometry(angle, east, north, flux, target_flux):
                    geometry_shared.add(tid)
                if nearby[1] == "The marked transit has no scan angle." and row.get("scan_law_reason"):
                    nearby = nearby[0], nearby[1] + " " + row["scan_law_reason"], nearby[2]
            if positive(event_depth):
                nearby = combine_neighbour(nearby, by_transit.get(tid, row), target_g, baseline_ipd)
            if row.get("scan_angle_provenance"):
                nearby[2]["scan_angle_provenance"] = row["scan_angle_provenance"]
            mover = moving.get((sid, tid))
            meta = af_metadata.get(tid, {})
            time_result = cluster_outcomes.get((sid, tid))
            if time_result is None:
                time_result = time_cluster(*clustering_inputs(sid, time, context, target_xyz), curve_mask(sid, row))
            transit_tests = {
                "neighbour": nearby,
                "moving_object": (mover["test"], mover["reason"], {}) if mover else (
                    NOT_TESTABLE, "No moving-object result is available for this transit.", {}),
                "time_cluster": time_result,
                "af_coherence": af_coherence(tid, af_rows.get(tid, missing_af), transit_acq_flags(row, meta),
                                             meta.get("af2_ac"), clean_baseline, scalar(row["g_depth"]), af_rule,
                                             event_depth=scalar(event_depth), additional_error=additional_af_error),
            }
            for name, (result, reason, details) in transit_tests.items():
                evidence[name].append(dict(transit_id=str(tid), g_time=time, result=result, reason=reason,
                                           **details))
        for name in SCAN_NAMES:
            decisions = [(x["result"], x["reason"]) for x in evidence[name]]
            if name == "moving_object":
                status, reason, _ = moving_object(*zip(*decisions, strict=True))
            else:
                status, reason = scan_result(decisions)
            results[name].append(status)
            examples[name].setdefault(status, reason)
            inactive = name == "af_coherence" and not af_active
            status, reason, _ = covered(name, (status, reason, {}))
            if name == "time_cluster" and status == FAILED and event_log_context is not None:
                # Annotate after the verdict and example have been recorded. No log row can enter the fit.
                ids = {row["transit_id"] for row, item in zip(transits, evidence[name], strict=True)
                       if item["result"] == FAILED}
                failed_test4_transits.update(ids)
                reason += " " + event_log_context.failure_context(ids)
            scan_status = NOT_TESTABLE if inactive else status
            scan_reason = f"{AF_INACTIVE} {reason}" if inactive else reason
            if not isinstance(scan_reason, str) or not scan_reason.strip():
                scan_reason = f"No reason recorded for {name} ({scan_status})."
            scan[f"{name}_result"] = scan_status
            scan[f"{name}_flagged"] = None if scan_status in (NOT_TESTABLE, cfg.NOT_CALIBRATED) else scan_status == FAILED
            scan[f"{name}_reason"] = scan_reason
        scan["details_json"] = as_json(evidence)
        scans.append(scan)
    combined = {name: combine_scans(results[name], examples[name]) for name in SCAN_NAMES}
    for name, (_, _, details) in combined.items():
        scanned = [(scan["scan_index"], result) for scan, result in zip(scans, results[name], strict=True)]
        details["flagged_scan_indices"] = [i for i, result in scanned if result == FAILED]
        details["untestable_scan_indices"] = [i for i, result in scanned if result == NOT_TESTABLE]
    status, reason, details = combined["af_coherence"]
    details["active"] = af_active
    if not af_active:
        combined["af_coherence"] = NOT_TESTABLE, f"{AF_INACTIVE} {reason}", dict(
            active=False, diagnostic_result=status, diagnostic_counts=details)
    status, _, details = combined["moving_object"]
    if status == PASSED:
        combined["moving_object"] = status, "Enough scans are unflagged for catalogued moving objects.", details
    if _individual is not None:
        _individual.update(four=combined["time_cluster"][:2], by_scan=tuple(results["time_cluster"]))
    # PROPOSED (proposed by the harness author, needs owner approval):
    # retain active Test 5 failures above the real-eclipse limit only within the design.
    for name in uncovered:
        combined[name] = covered(name, combined[name])
    status, reason, details = combined["time_cluster"]
    if status == FAILED and event_log_context is not None:
        reason += " " + event_log_context.failure_context(failed_test4_transits)
        combined["time_cluster"] = status, reason, details
    return combined, scans


def _pre_f5_outcome(number, result, reason, *, calibration):
    """Validate frozen pre-F5 source outcome (C3 / IF-5): never blank, Q1-eligible NOT_CALIBRATED only."""
    if result not in ALL_RESULTS or not isinstance(reason, str) or not reason.strip():
        raise ValueError(f"Invalid pre-F5 outcome for test {number}: {result!r}, {reason!r}")
    if result == cfg.NOT_CALIBRATED and not allows_not_calibrated(number, calibration):
        raise ValueError(f"Test {number} cannot emit NOT_CALIBRATED in pre_f5_result.")
    if number == 1 and result == cfg.NOT_CALIBRATED:
        return NOT_TESTABLE, reason
    return result, reason


def read_outcome(result, reason, *, allowed=ALL_RESULTS, label="outcome"):
    """Fail-closed outcome reader: null/blank/unknown reads as NOT_TESTABLE with reason, never PASSED."""
    has_reason = isinstance(reason, str) and bool(reason.strip())
    if result == FAILED:
        return FAILED, reason if has_reason else f"Missing reason for FAILED {label}."
    if result in allowed and has_reason:
        return result, reason
    if result in allowed:
        return NOT_TESTABLE, f"Missing reason for {label} ({result})."
    return NOT_TESTABLE, f"Missing or invalid {label}: {result!r}."


def read_pre_f5_outcomes(data, source_id, *, calibration=None):
    """Read and fail-closed normalize pre-F5 outcomes from tests/tests.parquet (C3 / IF-5)."""
    data = Path(data)
    rows = read_rows(data, "tests/tests", {
        "source_id": I, "test_number": I, "test_name": S, "result": S, "reason": S,
        "pre_f5_result": S, "pre_f5_reason": S,
    }, ids=("source_id", [source_id]))
    by_num = index(rows, "test_number")
    if len(by_num) != len(NAMES):
        raise ValueError(f"Incomplete tests/tests.parquet rows for source {source_id}.")
    k1_active = False
    if calibration is None:
        summary_path = data / "tests" / "summary.json"
        if summary_path.is_file():
            try:
                summary = json.loads(summary_path.read_text(encoding="utf-8"))
                k1_active = isinstance(summary, dict) and summary.get("k1_active") is True
            except (OSError, ValueError):
                k1_active = False
    out = {}
    for number, row in sorted(by_num.items()):
        can_nc = (allows_not_calibrated(number, calibration) if calibration is not None
                  else number in (4, 5, 6) or (number == 1 and k1_active))
        allowed = ALL_RESULTS if can_nc else RESULTS
        if row["pre_f5_result"] == cfg.NOT_CALIBRATED and cfg.NOT_CALIBRATED not in allowed:
            raise ValueError(f"Illegal NOT_CALIBRATED pre_f5_result for test {number} on source {source_id}.")
        out[number] = read_outcome(row["pre_f5_result"], row["pre_f5_reason"],
                                   allowed=allowed, label=f"pre_f5_result[{number}]")
    return out


def read_evidence_inputs(data, source_id, *, event_sign=None, calibration_status=None, provenance_verified=False,
                         not_calibrated_bin=False, pooled_calibration_failed=False, d12_pooled_failure=False,
                         verified_source_failed=False, verified_source_failure_reasons=(), gfov_table_missing=False,
                         gfov_table_path=None, option2_no_paired_astrometry=False):
    """Read release event and artefact Parquet products into a closed-schema VetoInputs dict."""
    from . import events, tier_evidence

    data = Path(data)
    lc_rows = read_rows(data, "events/lightcurve", {
        "source_id": I, "transit_id": I, "marked": B, "valid": B, "g_time": F, "g_flux": F,
        "g_flux_error": F, "g_mag": F, "in_window": B, "test4_mask_result": S, "test4_mask_reason": S,
    }, ids=("source_id", [source_id]))
    src_rows = read_rows(data, "events/sources", {
        "source_id": I, "mark_basis": S,
        "uncertain_mark_candidates": pa.list_(events.UNCERTAIN_MARK_STRUCT),
    }, ids=("source_id", [source_id]))
    if len(src_rows) != 1:
        raise ValueError(f"Expected one events/sources row for source {source_id}, found {len(src_rows)}.")
    scan_cols = {"source_id": I, "scan_index": I, **{
        f"{name}_{suffix}": S for name in SCAN_NAMES for suffix in ("result", "reason")
    }}
    scan_rows = read_rows(data, "tests/scans", scan_cols, ids=("source_id", [source_id]))
    read_pre_f5_outcomes(data, source_id)
    esa_src = read_rows(data, "esa/source", {"source_id": I, "phot_g_mean_mag": F},
                        optional=True, ids=("source_id", [source_id])) or []
    phot_g = esa_src[0]["phot_g_mean_mag"] if len(esa_src) == 1 else None

    transits = []
    for row in lc_rows:
        mask_res, _ = read_outcome(row["test4_mask_result"], row["test4_mask_reason"],
                                   allowed=RESULTS, label="test4_mask_result")
        transits.append(dict(
            source_id=row["source_id"], transit_id=row["transit_id"], marked=row["marked"],
            valid=row["valid"], g_time=row["g_time"], g_flux=row["g_flux"],
            g_flux_error=row["g_flux_error"], g_mag=row["g_mag"], in_window=row["in_window"],
            test4_mask_result=mask_res,
        ))
    scan_outcomes = []
    for row in scan_rows:
        norm = {name: read_outcome(row[f"{name}_result"], row[f"{name}_reason"],
                                   allowed=ALL_RESULTS, label=f"{name}_result")
                for name in SCAN_NAMES}
        scan_outcomes.append(dict(
            source_id=row["source_id"], scan_index=row["scan_index"],
            neighbour_result=norm["neighbour"][0], moving_object_result=norm["moving_object"][0],
            time_cluster_result=norm["time_cluster"][0], af_coherence_result=norm["af_coherence"][0],
            neighbour_reason=norm["neighbour"][1],
        ))
    raw_unc = src_rows[0]["uncertain_mark_candidates"]
    if raw_unc is None:
        uncertain = [dict(
            transit_id=None, veto="veto:provenance_unverified", selection_basis=src_rows[0]["mark_basis"],
            defect="null_uncertain_mark_candidates",
            reason="Null uncertain_mark_candidates in events/sources.parquet.",
        )]
    else:
        uncertain = [{k: v for k, v in item.items() if k in tier_evidence.UNCERTAIN_MARK_KEYS} for item in raw_unc]
    return dict(
        source_id=source_id, transits=transits, scan_outcomes=scan_outcomes,
        mark_basis=src_rows[0]["mark_basis"], provenance_verified=provenance_verified,
        phot_g_mean_mag=phot_g, event_sign=event_sign, calibration_status=calibration_status,
        not_calibrated_bin=not_calibrated_bin, pooled_calibration_failed=pooled_calibration_failed,
        d12_pooled_failure=d12_pooled_failure, verified_source_failed=verified_source_failed,
        verified_source_failure_reasons=verified_source_failure_reasons,
        gfov_table_missing=gfov_table_missing, gfov_table_path=gfov_table_path,
        uncertain_mark_candidates=uncertain, option2_no_paired_astrometry=option2_no_paired_astrometry,
    )


def as_json(details):
    return json.dumps(details, sort_keys=True, allow_nan=False)


def validate_events(candidates, lc_rows, marked_rows, source_rows, *, data=None):
    """Reject duplicate, foreign or internally inconsistent event identities."""
    require_bulk_lightcurve_origins(lc_rows)
    require_bulk_lightcurve_origins(marked_rows)
    curve = index(lc_rows, "source_id", "transit_id")
    selected = index(marked_rows, "source_id", "transit_id")
    if any(sid not in candidates for sid, _ in curve) or set(source_rows) - set(candidates):
        raise ValueError("Events contain an unknown candidate.")
    if selected.keys() != {key for key, row in curve.items() if row["marked"]}:
        raise ValueError("Marked rows do not match the marked light-curve keys.")
    for row in lc_rows:
        if any(row[key] is None for key in ("valid", "marked", "baseline")):
            raise ValueError("Light-curve selection flags cannot be null.")
        if row["valid"] and not np.isfinite(scalar(row["g_time"])):
            raise ValueError("A valid transit must have a finite G time.")
        if (row["marked"] and row["baseline"]) or ((row["marked"] or row["baseline"]) and not row["valid"]):
            raise ValueError("Inconsistent marked, baseline or valid selection flags.")
    for key, row in selected.items():
        if (row["scan_index"] is None or row["scan_index"] < 1 or row["g_time"] != curve[key]["g_time"]
                or row["scan_pos_angle"] != curve[key]["scan_pos_angle"]
                or row["g_depth"] != curve[key]["g_depth"]):
            raise ValueError(f"Marked row {key} differs from its light-curve row or has an invalid scan.")
    marked = index(marked_rows, "source_id", multiple=True)
    for sid in marked:
        if sid not in source_rows:
            raise ValueError(f"Missing events/sources row for marked source {sid}.")
    for sid, source in source_rows.items():
        rows = marked.get(sid, ())
        scans = {row["scan_index"] for row in rows}
        n_scans = source["n_distinct_scans"]
        if n_scans is None or n_scans < 0 or len(rows) != source["n_marked"] or scans != set(range(1, n_scans + 1)):
            raise ValueError(f"Source event counts do not match the marked rows for {sid}.")
    if data is not None:
        verify_events_outputs(data)


def apply_scan_law(data, lc_rows, marked_rows):
    """Keep measured values first, and fail closed on missing or failed validation."""
    path = data / "scan_law" / "validation.json"
    report = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None
    if report is not None and report.get("mode") == scan_law.UNIFORM:
        scan_law.apply_uniform(data, lc_rows, marked_rows, require_validation=True)
        for row in lc_rows + marked_rows:
            row["scan_law_reason"] = row["scan_angle_reason"]
        return report
    passed = report is not None and report.get("passed") is True
    if passed:
        rows = read_rows(data, "scan_law/angles", {f.name: f.type for f in scan_law.ANGLE_SCHEMA})
    elif report is not None:
        rows = read_rows(data, "scan_law/angles", {f.name: f.type for f in scan_law.ANGLE_SCHEMA}, optional=True)
    else:
        rows = None
    values = index(rows or [], "source_id", "transit_id")
    by_key = index(lc_rows, "source_id", "transit_id")
    if values.keys() - by_key.keys():
        raise ValueError("Scan-law angles include a transit not present in the light curve.")
    for key, row in by_key.items():
        solution = values.get(key)
        if solution is not None:
            a, b = solution["g_time"], row["g_time"]
            same_time = a == b or (a is not None and b is not None and np.isnan(a) and np.isnan(b))
            if not same_time:
                raise ValueError(f"Scan-law G time differs from the light-curve G time for {key}.")
        provenance, reason = None, None
        if np.isfinite(scalar(row["scan_pos_angle"])):
            provenance = scan_law.MEASURED
        elif solution is not None and np.isfinite(scalar(solution["scan_pos_angle"])) and (
                solution["provenance"] == scan_law.MEASURED
                or (passed and solution["provenance"] == scan_law.DERIVED)):
            row["scan_pos_angle"] = solution["scan_pos_angle"]
            provenance = solution["provenance"]
        elif report is not None and not passed:
            reason = "Commanded scan-law validation did not pass. " + report["reason"]
        elif passed:
            reason = "No eligible commanded scan-law match for the transit."
        row.update(scan_angle_provenance=provenance, scan_law_reason=reason)
    for row in marked_rows:
        curve = by_key[row["source_id"], row["transit_id"]]
        for field in ("scan_pos_angle", "scan_angle_provenance", "scan_law_reason"):
            row[field] = curve[field]
    return report


def angle_provenance(rows):
    values = {row["scan_angle_provenance"] for row in rows if row["scan_angle_provenance"]}
    return ", ".join(sorted(values)) or None


def event_inputs(data, *, candidate=False):
    from . import candidates as roster_mod, fetch_routed, window_provenance

    candidates = index(read_rows(data, "candidates/candidates", {
        "source_id": I,
    }), "source_id")
    candidates = dict(sorted(candidates.items()))
    if candidate:
        all_ids, _ = roster_mod.read_roster_sets(data / "candidates" / "candidates.parquet")
        if all_ids != candidates.keys():
            raise ValueError("Candidate roster IDs changed during read")
        provenance = read_rows(data, f"candidates/{Path(window_provenance.TABLE).stem}",
                               {"source_id": I, "gate_passed": B}, optional=True)
        if provenance is None:
            raise ValueError("Missing candidate event provenance")
        source_ids = {row["source_id"] for row in provenance}
        if source_ids != candidates.keys() or len(provenance) != len(source_ids):
            raise ValueError("Candidate event provenance keys do not match the roster")
        for row in provenance:
            if row["gate_passed"] is not True:
                raise ValueError(f"Candidate event provenance gate did not pass for {row['source_id']}")
    lc_rows = read_rows(data, "events/lightcurve", LIGHTCURVE, optional_columns=LIGHTCURVE_OPTIONAL)
    marked_rows = read_rows(data, "events/marked", {
        **KEY, "origin": S, "scan_index": "integer", **dict.fromkeys(("g_time", "scan_pos_angle", "g_depth", "ra", "dec"), F),
        "transit_acq_flags": I, "phot_ccd_proc_flags": LI, "g_n_obs": I,
    }, optional_columns=("transit_acq_flags", "phot_ccd_proc_flags", "g_n_obs"))
    sources = index(read_rows(data, "events/sources", {"source_id": I, "g_event_depth": F,
                    "n_marked": "integer", "n_distinct_scans": "integer"}), "source_id")
    validate_events(candidates, lc_rows, marked_rows, sources, data=data)
    lightcurves = index(sorted(lc_rows, key=lambda x: x["transit_id"]), "source_id", multiple=True)
    marked = index(sorted(marked_rows, key=lambda x: (x["g_time"], x["transit_id"])), "source_id", multiple=True)
    positions = index(read_rows(data, "esa/source", {
        "source_id": I, **dict.fromkeys(("ra", "dec", "phot_g_mean_flux", "phot_g_mean_mag"), F),
    }, optional=True, optional_columns=("phot_g_mean_mag",)) or [], "source_id")
    if candidate:
        fetch_routed.candidate_receipts(data, "source", list(positions.values()), candidates)
        if any(row["origin"] != "bucket" for row in lc_rows + marked_rows):
            raise ValueError("Candidate events must be from the verified ESA bucket")
    return candidates, marked_rows, sources, lightcurves, marked, positions


def read_log(data):
    return read_rows(data, "esa/log", {"product": S, "source_id": I, "status": S}, optional=True)


def optional_evidence(data, product, schema, candidates, *, candidate):
    rows = read_rows(data, f"esa/{product}", schema, optional=True)
    if rows is None:
        return []
    if candidate:
        from .fetch_routed import candidate_receipts
        candidate_receipts(data, product, rows, candidates)
    elif any(row["source_id"] not in candidates for row in rows):
        raise ValueError(f"{product} evidence has a foreign source.")
    return rows


def xp_sharing(data, candidates, *, candidate):
    from .extract_packets import XPC_GROUPS
    fields = {**KEY, **{f"{band}_{group}_{suffix}": dtype for band in ("bp", "rp")
                       for group in XPC_GROUPS for suffix, dtype in (("sources", LI), ("flux", F))}}
    rows = optional_evidence(data, "xpc", fields, candidates, candidate=candidate)
    sharing = defaultdict(set)
    for (sid, tid), row in index(rows, "source_id", "transit_id").items():
        for band in ("bp", "rp"):
            if any(row[f"{band}_{group}_sources"] or positive(scalar(row[f"{band}_{group}_flux"]))
                   for group in XPC_GROUPS):
                sharing[sid].add((tid, band))
    return sharing


def angle_evidence(data, sources, *, candidate):
    spurious = index(optional_evidence(data, "spurious_signal", {
        "source_id": I, **dict.fromkeys(SPURIOUS_VALUES, F),
    }, sources, candidate=candidate), "source_id")
    phot_flags = index(optional_evidence(data, "all_source_photometry", {
        "source_id": I, "phot_proc_flag": "integer",
    }, sources, candidate=candidate), "source_id")
    return spurious, {sid: value["phot_proc_flag"] for sid, value in phot_flags.items()}


_TEST4_WIDE_FILES = (
    "events/lightcurve.parquet",
    "events/marked.parquet",
    "events/sources.parquet",
    "esa/source.parquet",
    "esa/log.parquet",
    "candidates/candidates.parquet",
    "measurements.parquet",
    "marks.parquet",
    "events.parquet",
    "manifest.json",
)


def _canonical_wide_value(value):
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, (int, np.integer)):
        return int(value)
    if isinstance(value, (float, np.floating)):
        v = float(value)
        if np.isnan(v):
            return "NaN"
        if np.isinf(v):
            return "Inf" if v > 0 else "-Inf"
        return v.hex()
    if isinstance(value, dict):
        return {
            str(k): _canonical_wide_value(v)
            for k, v in sorted(value.items(), key=lambda item: str(item[0]))
        }
    if isinstance(value, (set, frozenset)):
        items = [_canonical_wide_value(v) for v in value]
        return sorted(items, key=lambda item: json.dumps(item, sort_keys=True, separators=(",", ":")))
    if isinstance(value, (list, tuple)):
        return [_canonical_wide_value(v) for v in value]
    raise TypeError(f"Unsupported value in test4_wide reference for digesting: {type(value).__name__}")


def _test4_wide_digest_entry(*, candidate, test4_wide_data=None, wide_ref=None):
    """Return a Stage 2 input_digests entry for Test 4 wide inputs (or explicit absent_reason)."""
    if not candidate:
        return {"sha256": None, "absent_reason": "Wide run-list Test 4 check applies only to candidate runs."}
    if test4_wide_data is None and wide_ref is None:
        return {"sha256": None, "absent_reason": "Wide run-list Test 4 reference population was not supplied."}
    payload = {}
    if wide_ref is not None:
        payload["wide_reference"] = {
            k: _canonical_wide_value(v)
            for k, v in sorted(wide_ref.items())
            if k != "mask"
        }
    if test4_wide_data is not None:
        root = Path(test4_wide_data)
        payload["wide_data_files"] = {
            rel: file_sha256(root / rel)
            for rel in _TEST4_WIDE_FILES
            if (root / rel).is_file() and not (root / rel).is_symlink()
        }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return {"sha256": hashlib.sha256(encoded).hexdigest(), "absent_reason": None}


def prepare_run(data, *, comparison_data=None, calibration=None, per_bin=None, test4_wide_reference=None,
                test4_wide_data=None, run_class=None, g7_record_path=None):
    """Load and validate all shared Stage 2 inputs once for unsharded or sharded evaluation."""
    from . import event_log, moving_objects as mo

    data = Path(data)
    candidate = comparison_data is None
    if test4_wide_reference is not None and test4_wide_data is not None:
        raise ValueError("Provide at most one of test4_wide_reference or test4_wide_data.")
    calibration_sha256 = None
    if calibration is None:
        calibration, calibration_sha256 = read_calibration(data if candidate else comparison_data)
    if per_bin is not None:
        cal_bins = load_per_bin_calibrated_bins(per_bin, g_edges=calibration.g_edges or cfg.CALIBRATION_G_EDGES)
        if calibration.calibrated_bins is not None and {
            k: tuple(sorted(v)) for k, v in calibration.calibrated_bins.items()
        } != cal_bins:
            raise ValueError("Conflicting calibrated_bins between calibration object and per_bin input.")
        calibration = replace(calibration, calibrated_bins=cal_bins)
    candidates, marked_rows, sources, lightcurves, marked, positions = event_inputs(data, candidate=candidate)
    lc_rows = [row for curve in lightcurves.values() for row in curve]
    validation = apply_scan_law(data, lc_rows, marked_rows)
    field = load_product(data, "field", FIELD, candidates, "target_source_id", candidate=candidate)
    af = load_product(data, "af", {**KEY, **AF_FIELDS}, candidates, "source_id", candidate=candidate)
    spurious, phot_flags = angle_evidence(data, candidates, candidate=candidate)
    xpc = xp_sharing(data, candidates, candidate=candidate)
    moving = mo.load_moving_results(data, marked_rows=marked_rows, run_class=run_class, g7_record_path=g7_record_path)
    log = read_log(data)
    for row in log or []:
        if row["product"] == "field" and row["status"] == "EMPTY" and row["source_id"] in candidates:
            field.setdefault(row["source_id"], [])
    gap_data = data if candidate else Path(comparison_data)
    gaps = PhotoGaps(*load_gaps(gap_data, read_log(gap_data), candidate=True))
    event_log_context = event_log.load(gap_data)
    af_metadata = {sid: index(rows, "transit_id") for sid, rows in af.items()}

    def mask(sid, row):
        return transit_mask(row, gaps, positions.get(sid, {}).get("phot_g_mean_mag"),
                            af=af_metadata.get(sid, {}).get(row["transit_id"]))

    round_references = []
    frozen_outcomes = None
    if candidate:
        marks = candidate_test4_marks(data, candidates, lightcurves)
        context, frozen_outcomes = cluster_population(lightcurves, marks, positions, mask, round_references=round_references)
    else:
        reference, _, _, curves, _, coords = event_inputs(gap_data, candidate=True)
        if candidates.keys() & reference.keys():
            raise ValueError("Controls and comparison candidates must be disjoint")
        reference_af = reference_af_metadata(gap_data, reference)

        def reference_mask(sid, row):
            return transit_mask(row, gaps, coords.get(sid, {}).get("phot_g_mean_mag"),
                                af=reference_af.get(sid, {}).get(row["transit_id"]))

        marks = candidate_test4_marks(gap_data, reference, curves)
        context, _ = cluster_population(curves, marks, coords, reference_mask, round_references=round_references)
    vectors = dict(zip(candidates, sky_vectors(candidates, positions), strict=True))
    wide_ref = None
    if candidate:
        wide_ref = (
            load_test4_wide_reference(test4_wide_data, gaps=gaps)
            if test4_wide_data is not None else test4_wide_reference
        )
        wide_outcomes = compute_test4_wide(
            candidates, marked, lightcurves, marks, positions, mask, vectors, wide_reference=wide_ref,
        )
    else:
        wide_outcomes = {
            sid: (NOT_TESTABLE, "Wide run-list Test 4 check applies only to candidate runs.")
            for sid in candidates
        }
    ref_payload = [
        [int(sid), int(row["transit_id"]), int(row["scan_index"]), float(row["g_time"]).hex()]
        for sid in sorted(marks)
        for row in marks[sid]
    ]
    test4_regrouped_reference_sha256 = hashlib.sha256(as_json(ref_payload).encode("utf-8")).hexdigest()
    test4_wide_digest = _test4_wide_digest_entry(
        candidate=candidate, test4_wide_data=test4_wide_data, wide_ref=wide_ref,
    )
    af_rule = configured_af_rule(calibration)
    field_arrays, precomputed_offsets = _batch_field_offsets(candidates, marked, field, sources)
    return dict(
        data=data,
        comparison_data=comparison_data,
        calibration=calibration,
        calibration_sha256=calibration_sha256,
        candidates=candidates,
        sources=sources,
        lightcurves=lightcurves,
        marked=marked,
        marks=marks,
        frozen_outcomes=frozen_outcomes,
        positions=positions,
        validation=validation,
        field=field,
        field_arrays=field_arrays,
        precomputed_offsets=precomputed_offsets,
        af_metadata=af_metadata,
        spurious=spurious,
        phot_flags=phot_flags,
        xpc=xpc,
        moving=moving,
        event_log_context=event_log_context,
        mask=mask,
        round_references=round_references,
        context=context,
        vectors=vectors,
        wide_outcomes=wide_outcomes,
        af_rule=af_rule,
        test4_regrouped_reference_sha256=test4_regrouped_reference_sha256,
        test4_wide_digest=test4_wide_digest,
    )


def evaluate_sources(ctx, source_ids, *, _individual=None):
    """Evaluate all six artefact tests for the ordered source_ids using a prepared context."""
    from .events import additional_flux_error, baseline_magnitude

    calibration = ctx["calibration"]
    af_rule = ctx["af_rule"]
    marks = ctx["marks"]
    frozen_outcomes = ctx["frozen_outcomes"]
    field_arrays = ctx["field_arrays"]
    precomputed_offsets = ctx["precomputed_offsets"]
    tests, scans = [], []
    sources_with_non_positive_g_depth = 0
    prov_counts = Counter()
    for sid in source_ids:
        curve = ctx["lightcurves"].get(sid, [])
        for row in curve:
            if row["scan_angle_provenance"]:
                prov_counts[row["scan_angle_provenance"]] += 1
        g_depth = scalar(ctx["sources"].get(sid, {}).get("g_event_depth"))
        if np.isfinite(g_depth) and g_depth <= 0:
            sources_with_non_positive_g_depth += 1
        metadata = ctx["af_metadata"].get(sid, {})
        curve_flags = {row["transit_id"]: row["phot_ccd_proc_flags"] for row in curve}
        af_rows = {tid: af_arrays(row, curve_flags.get(tid)) for tid, row in metadata.items()}
        additional_af_error = additional_flux_error("af", baseline_magnitude(curve, "g"))
        masked_marks = {row["transit_id"] for row in curve if row["marked"] and ctx["mask"](sid, row)[0] == FAILED}
        geometry_shared = set()
        src_marked = ctx["marked"].get(sid, [])
        # Reuse converged fit_clustering outcomes when the source's marked scans match marks[sid] exactly.
        reuse_frozen = (
            frozen_outcomes is not None
            and sid in marks
            and len(src_marked) == len(marks[sid])
            and all(
                a["scan_index"] == b["scan_index"] and a["transit_id"] == b["transit_id"] and a["g_time"] == b["g_time"]
                for a, b in zip(src_marked, marks[sid], strict=True)
            )
        )
        scan_results, source_scans = scan_tests(
            sid, src_marked, ctx["field"].get(sid), ctx["positions"].get(sid, {}), g_depth, af_rows,
            clean_baseline_flux(curve, af_rows, metadata, af_rule), ctx["moving"], ctx["context"],
            ctx["mask"], metadata, af_rule,
            cluster_outcomes=frozen_outcomes if reuse_frozen else None,
            target_xyz=ctx["vectors"].get(sid),
            round_references=None if reuse_frozen else ctx["round_references"],
            curve=curve, geometry_shared=geometry_shared,
            additional_af_error=additional_af_error, calibration=calibration, event_log_context=ctx["event_log_context"],
            _precomputed_field=field_arrays.get(sid), _precomputed_offsets=precomputed_offsets,
            _individual=_individual,
        )
        results = source_photometry(
            curve, g_depth, esa_row=ctx["spurious"].get(sid), target=ctx["positions"].get(sid),
            phot_proc_flag=ctx["phot_flags"].get(sid),
            geometry_shared=geometry_shared, xpc=ctx["xpc"].get(sid, ()), calibration=calibration, masked=masked_marks,
        )
        if _individual is not None:
            _individual["one"] = results["scan_angle"][2]["test_1a"]
        scans.extend(source_scans)
        results.update(scan_results)
        for number, name in enumerate(NAMES, 1):
            result, reason, details = results[name]
            if not valid_test_result(number, result, calibration):
                raise ValueError(f"Unexpected Test {number} result for the active calibration")
            if np.isfinite(g_depth) and name in ("scan_angle", "neighbour", "bp_rp"):
                details["g_event_depth"] = float(g_depth)
            scalars = {key: value for key, value in details.items() if key in TEST_SCALARS}
            other = {key: value for key, value in details.items() if key not in TEST_SCALARS}
            provenance = angle_provenance(
                (row for row in curve if row["valid"]) if name == "scan_angle" else
                ctx["marked"].get(sid, []) if name == "neighbour" else ()
            )
            pre_result, pre_reason = _pre_f5_outcome(number, result, reason, calibration=calibration)
            wide_status, wide_reason = ctx["wide_outcomes"][sid] if number == TEST4_NUMBER else (None, None)
            tests.append(dict(source_id=sid, test_number=number, test_name=name, result=result, reason=reason,
                              pre_f5_result=pre_result, pre_f5_reason=pre_reason,
                              scan_angle_provenance=provenance, **scalars,
                              test4_wide_status=wide_status, test4_wide_reason=wide_reason,
                              details_json=as_json(other)))
    return tests, scans, sources_with_non_positive_g_depth, dict(sorted(prov_counts.items()))


def _comparison_bytes(per_bin, rec):
    """Snapshot the exact bytes admitted and parsed for this direct evaluation."""
    if isinstance(per_bin, Path):
        if per_bin.is_symlink() or not per_bin.is_file():
            raise ValueError("Comparison requires an existing regular per-bin file")
        per_bin = per_bin.read_bytes()
    if isinstance(per_bin, str):
        per_bin = per_bin.encode("utf-8")
    if not isinstance(per_bin, (bytes, bytearray)):
        raise ValueError("Comparison requires original per-bin bytes")
    raw = bytes(per_bin)
    if hashlib.sha256(raw).hexdigest() != rec.per_bin_sha256:
        raise ValueError("Comparison per-bin digest differs from admission")
    return raw


def write_run_outputs(
    data, tests, scans, *, calibration, calibration_sha256, event_log_summary, validation,
    scan_angle_provenance, sources_with_non_positive_g_depth, test4_regrouped_reference_sha256,
    test4_wide_digest, n_sources, comparison_data=None, _comparison_inputs=None,
):
    """Validate evaluated rows and write tests/{tests,scans}.parquet and tests/summary.json."""
    data = Path(data)
    candidate = comparison_data is None
    gap_data = data if candidate else Path(comparison_data)
    counts = {name: dict.fromkeys(RESULTS, 0) for name in NAMES}
    af_active = calibration.k5 is not None
    if not af_active:
        counts["af_coherence"] = {"INACTIVE": 0}
    for row in tests:
        if not valid_test_result(row["test_number"], row["result"], calibration):
            raise ValueError(f"Unexpected Test {row['test_number']} result {row['result']!r}")
        name = row["test_name"]
        result = "INACTIVE" if (name == "af_coherence" and not af_active) else row["result"]
        counts[name][result] = counts[name].get(result, 0) + 1
    pins = None
    if _comparison_inputs is not None:
        from . import calibration_receipt as cr

        receipt, raw = _comparison_inputs
        rec = cr._colour_receipt(receipt)
        bins = load_per_bin_calibrated_bins(_comparison_bytes(raw, rec), g_edges=rec.g_edges)
        if (calibration_sha256 != rec.base_calibration_sha256
                or calibration != replace(rec.calibration, calibrated_bins=bins)):
            raise ValueError("Producer settings differ from admitted comparison inputs")
        pins = cr._colour_pins(rec)
    out = data / "tests"
    # A comparison always writes to a new directory. No in-place upgrade of legacy products.
    out.mkdir(parents=True, exist_ok=pins is None)
    for name, rows, schema in (("tests", tests, TEST_SCHEMA), ("scans", scans, SCAN_SCHEMA)):
        if pins is not None:
            schema = schema.with_metadata({**(schema.metadata or {}),
                                           **{k.encode(): v.encode() for k, v in pins.items()}})
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), out / f"{name}.parquet", compression="zstd")
    output_digests = {f"{name}_sha256": file_sha256(out / f"{name}.parquet") for name in TEST_OUTPUT_NAMES}
    required_stage2 = {"events_lightcurve", "events_marked", "events_sources", "events_summary", "test4_reference"}
    input_digests = {
        key: digest_entry(
            gap_data if key in STAGE2_GAP_KEYS else data,
            rel_path,
            key,
            absent_reason=None if key in required_stage2 else f"{rel_path} not present on disk",
        )
        for key, rel_path in STAGE2_INPUT_PATHS.items()
    }
    input_digests["test4_wide"] = dict(test4_wide_digest)
    if comparison_data is not None:
        for key, rel_path in STAGE2_COMPARISON_INPUT_PATHS.items():
            input_digests[key] = digest_entry(
                gap_data,
                rel_path,
                key,
                absent_reason=None if key in STAGE2_REQUIRED_COMPARISON_KEYS else f"{rel_path} not present on disk",
            )
    population_label = "candidates" if candidate else "controls"
    summary = dict(tests=len(tests), scans=len(scans), results=counts,
                   event_log=event_log_summary,
                   calibration_sha256=calibration_sha256, af_active=af_active, k1_active=calibration.k1 is not None,
                   test2_rule=cfg.TEST2_EPOCH_ASTROMETRY_RULE,
                   scan_group_d=DEFAULT_SCAN_GROUP_D,
                   input_digests=input_digests,
                   output_digests=output_digests,
                   test4_regrouped_reference_sha256=test4_regrouped_reference_sha256,
                   **{population_label: n_sources},
                   sources_with_non_positive_g_depth=sources_with_non_positive_g_depth,
                   scan_law_validation=validation,
                   scan_angle_provenance=dict(sorted(scan_angle_provenance.items())))
    if pins is not None:
        summary.update(pins)
    tmp_summary = (out / "summary.json").with_suffix(".tmp")
    tmp_summary.write_text(as_json(summary) + "\n", encoding="utf-8")
    tmp_summary.replace(out / "summary.json")
    return summary


# Owner A1MESS and A4MESS (a), 2026-12-13, chosen after seeing DR4 data.
# owner_answer_20261213e_a1mess_a4mess.txt, SHA recorded in the accompanying note.
# The receipt and persisted test rows retain their historical calibration meaning.
_individual_require = tier_evidence._individual_require
_individual_record = tier_evidence._individual_record
_individual_sha = tier_evidence._individual_sha


def check_individual(proof, *, tests, phot_g_mean_mag, receipt, episode_evidence=None):
    """Use the same receipt and evidence validation as the tier core."""
    from . import tiers

    return tiers._check_individual(proof, tests=tests, phot_g_mean_mag=phot_g_mean_mag, receipt=receipt,
                                   episode_evidence=episode_evidence)


def individual_episode_inputs(proof, *, candidate, event, tests, transits, scans, magnitude, receipt):
    first, fourth = check_individual(proof, tests=tests, phot_g_mean_mag=magnitude, receipt=receipt)
    rec = _individual_record(proof)
    _individual_require(rec.series == _individual_sha((candidate, event, transits, scans)),
                        "Foreign candidate, event, transits or scans")
    by_scan = dict(rec.statuses)
    return first, fourth, [dict(row, time_cluster_result=by_scan[row["scan_index"]]) for row in scans]


def individual_episode(proof, *, candidate, event, tests, transits, scans, magnitude, receipt):
    """Fetch the evidence built on the same input bundle, including the control sign rule."""
    individual_episode_inputs(proof, candidate=candidate, event=event, tests=tests, transits=transits,
                              scans=scans, magnitude=magnitude, receipt=receipt)
    return _individual_record(proof).episode


def _individual_build_episode(proof, candidate, event, tests, transits, scans, mag, receipt, control):
    from . import tier_evidence as te, tiers

    _individual_require(control is _individual_record(proof).control, "Wrong source role")
    _, _, verified = individual_episode_inputs(
        proof, candidate=candidate, event=event, tests=tests, transits=transits,
        scans=scans, magnitude=mag, receipt=receipt)
    if control:
        _individual_require(candidate["event_sign"] == "dip" and candidate["sign_source"] == "control_assumption",
                            "Unbound control sign")
        raw = tiers.RawSignInputs(detector_sign="dip", detector_sign_source="all57k_detector", event_resolved=True)
    else:
        raw = tiers._cli_candidate_sign_inputs(candidate)
    # Same zero and single-scan branches as tiers.classify. Scan counts
    # were already checked as nonnegative integers by scoring_pair.
    if event["n_distinct_scans"] <= 1:
        return None
    uncertain = event.get("uncertain_mark_candidates")
    if uncertain is None:
        uncertain = [dict(transit_id=None, veto="veto:provenance_unverified",
                          selection_basis=event.get("mark_basis"), defect="null_uncertain_mark_candidates",
                          reason="Null uncertain_mark_candidates in events/sources.parquet.")]
    else:
        uncertain = [{k: v for k, v in row.items() if k in te.UNCERTAIN_MARK_KEYS} for row in uncertain]
    rec = _individual_record(proof)
    inp = te.parse_veto_inputs(dict(
        source_id=event["source_id"], transits=transits, scan_outcomes=verified, mark_basis=event["mark_basis"],
        provenance_verified=True, phot_g_mean_mag=mag, event_sign=tiers.resolve_event_sign(raw).event_sign,
        calibration_status=tiers._cli_cal_status(receipt.calibration, mag, tests[4]["result"], receipt),
        verified_source_failed=tiers.source_failed(tests, policy="individual"), uncertain_mark_candidates=uncertain))
    te._individual_records[proof] = replace(rec, building=inp)
    try:
        return te._evaluate_veto_inputs(inp, individual=proof)
    finally:
        te._individual_records[proof] = rec


def _individual_at_source(ctx, sid, candidate, event, tests, transits, scans, stored, receipt, common):
    from . import events, scoring_pair, tiers

    scoring_pair._check_inputs(candidate, event, tests, transits, scans, calibration=receipt.calibration)
    mag = tiers._finite_real(ctx["positions"].get(sid, {}).get("phot_g_mean_mag"), "source G")
    # No substitute magnitude. _individual_projection retains the original K4 gap
    # and _evaluate_veto_inputs vetoes unverified provenance when G is missing.
    marked = ctx["marked"].get(sid, [])
    groups = list(events.scan_indices(row["g_time"] for row in marked))
    _individual_require(groups == [row["scan_index"] for row in marked], "Inconsistent scan grouping")
    by_tid = index(ctx["lightcurves"].get(sid, []), "transit_id")
    for row in transits:
        original = by_tid[row["transit_id"]]
        _individual_require(row["test4_mask_result"] == ctx["mask"](sid, original)[0],
                            "Stored transit mask differs from replay")
    raw = {}
    replay, scan_rows, _, _ = evaluate_sources(ctx, [sid], _individual=raw)
    expected = pa.Table.from_pylist(replay, schema=TEST_SCHEMA).to_pylist()
    _individual_require(as_json(expected) == as_json([tests[i] for i in scoring_pair.TESTS]),
                        "Original test evidence differs from replay")
    _individual_match_scans(scan_rows, stored)
    statuses = dict(zip((r["scan_index"] for r in scan_rows), raw["by_scan"], strict=True))
    _individual_require(set(statuses) == {s["scan_index"] for s in scans}, "Incomplete scan projection")
    one = raw["one"]
    result, reason = raw["four"]
    _individual_require(one["result"] in RESULTS and result in RESULTS, "Missing individual outcome")
    four = dict(result=result, reason=reason)
    for i, out in ((1, one), (4, four)):
        _individual_require((tests[i]["result"] == FAILED) == (out["result"] == FAILED),
                            "Fixed-rule failure changed during projection")
    test_pin = _individual_sha((tests, mag))
    series = _individual_sha((candidate, event, transits, scans))
    proof = tier_evidence._Individual(_individual_sha((common, test_pin, series, one, four, statuses)))
    state = tier_evidence._IndividualState(
        pin=proof.sha256, receipt=receipt, tests=test_pin, series=series,
        control=ctx["comparison_data"] is not None, one=as_json(one),
        four_result=result, four_reason=reason, statuses=tuple(sorted(statuses.items())))
    tier_evidence._individual_records[proof] = state
    episode = _individual_build_episode(
        proof, candidate, event, tests, transits, scans, mag, receipt, state.control)
    tier_evidence._individual_records[proof] = replace(state, episode=episode)
    return proof


def _individual_read_events(root, ids, roster):
    from . import calibration_receipt as cr

    events = cr._indexed(pq.read_table(root / "events/sources.parquet").to_pylist(), ("source_id",), "events")
    cr._same_keys(ids, roster, "roster")
    cr._same_keys(ids, events, "events")
    return events


def _individual_read_scans(root):
    return index(pq.read_table(root / "tests/scans.parquet").to_pylist(), "source_id", multiple=True)


def _individual_match_scans(scan_rows, stored):
    _individual_require(as_json(scan_rows) == as_json(stored), "Original scan evidence differs from replay")


def individual_proofs(data, *, receipt, comparison_data=None, run_class=None, g7_record_path=None,
                      test4_wide_data=None):
    """Rebuild the original pinned experiment once for a candidate or control tree. Read-only."""
    from . import calibration_receipt as cr, candidates, scoring_pair, tiers

    root = Path(data)
    other = None if comparison_data is None else Path(comparison_data)
    rec = cr._colour_receipt(receipt)
    tiers._require_individual_scope(rec)
    origin = cr.check_colour_producer(root, rec, comparison_data=other)
    roster = cr._indexed(candidates.parquet_rows(root / "candidates/candidates.parquet",
                                                 candidates.CANDIDATE_SCHEMA), ("source_id",), "roster")
    original = cr.colour_artefact_rows(root, sorted(roster), receipt=rec, calibration_data=other)[0]
    bins = {name: tuple(sorted(values)) for name, values in rec.calibrated_bins.items()}
    ctx = prepare_run(root, comparison_data=other, calibration=replace(rec.calibration, calibrated_bins=bins),
                      run_class=run_class, g7_record_path=g7_record_path, test4_wide_data=test4_wide_data)
    _individual_require(ctx["test4_regrouped_reference_sha256"] == origin["test4_regrouped_reference_sha256"]
                        and ctx["test4_wide_digest"] == origin["stage2_inputs"]["test4_wide"]
                        and ctx["marks"] and ctx["round_references"], "Missing or inconsistent K4 reference")
    ids = set(ctx["candidates"])
    events = _individual_read_events(root, ids, roster)
    transits = tiers._cli_read_bulk_lightcurves(root, ids)
    scans = tiers._cli_read_scan_outcomes(root, ids)
    stored = _individual_read_scans(root)
    common = _individual_sha((other is not None, rec.owner_approval_source_sha256, rec.per_bin_sha256,
                              rec.base_calibration_sha256, origin["stage1_inputs"], origin["stage2_inputs"],
                              origin["events_outputs"], origin["tests_outputs"],
                              ctx["test4_regrouped_reference_sha256"], len(ctx["round_references"])))
    proofs = {}
    for sid in sorted(ids):
        tests = {i: original[sid, i] for i in scoring_pair.TESTS}
        proofs[sid] = _individual_at_source(ctx, sid, roster[sid], events[sid], tests, transits[sid],
                                           scans[sid], stored.get(sid, []), rec, common)
    # Do not keep both full source representations while rechecking photometry.
    del ctx, roster, events, original, transits, scans, stored
    _individual_require(origin == cr.check_colour_producer(root, rec, comparison_data=other),
                        "Inputs changed during individual replay")
    return proofs


def run(data, *, comparison_data=None, calibration=None, per_bin=None, test4_wide_reference=None,
        test4_wide_data=None, run_class=None, g7_record_path=None, comparison_receipt=None):
    """Read the pipeline inputs, write zstd Parquet and return summary counts."""
    comparison = None
    if comparison_receipt is not None:
        from . import calibration_receipt as cr

        rec = cr._colour_receipt(comparison_receipt)
        if calibration is not None:
            raise ValueError("Comparison requires the installed calibration, not an override")
        per_bin = _comparison_bytes(per_bin, rec)
        root = data if comparison_data is None else comparison_data
        if read_calibration(root)[1] != rec.base_calibration_sha256:
            raise ValueError("Installed calibration basis differs from admission")
        if (Path(data) / "tests").exists():
            raise FileExistsError("Comparison requires a fresh tests directory")
        comparison = (rec, per_bin)
    ctx = prepare_run(
        data, comparison_data=comparison_data, calibration=calibration, per_bin=per_bin,
        test4_wide_reference=test4_wide_reference, test4_wide_data=test4_wide_data,
        run_class=run_class, g7_record_path=g7_record_path,
    )
    if comparison is not None and ctx["calibration_sha256"] != rec.base_calibration_sha256:
        raise ValueError("Calibration changed while preparing comparison")
    tests, scans, non_pos, prov_counts = evaluate_sources(ctx, ctx["candidates"])
    return write_run_outputs(
        ctx["data"], tests, scans,
        calibration=ctx["calibration"],
        calibration_sha256=ctx["calibration_sha256"],
        event_log_summary=ctx["event_log_context"].summary(),
        validation=ctx["validation"],
        scan_angle_provenance=prov_counts,
        sources_with_non_positive_g_depth=non_pos,
        test4_regrouped_reference_sha256=ctx["test4_regrouped_reference_sha256"],
        test4_wide_digest=ctx["test4_wide_digest"],
        n_sources=len(ctx["candidates"]),
        comparison_data=comparison_data,
        _comparison_inputs=comparison,
    )


def test4_reference_diff(data, output, *, wide_reference=None, wide_data=None):
    """Recompute Test 4 for every candidate from a finished cloud run's out directory."""
    if wide_reference is not None and wide_data is not None:
        raise ValueError("Provide at most one of wide_reference or wide_data.")
    calibration, _ = read_calibration(data)
    candidates, marked_rows, _, curves, marked, coords = event_inputs(data, candidate=True)
    saved = index((row for row in read_rows(data, "tests/tests", {
        "source_id": I, "test_number": "integer", "result": S,
    }) if row["test_number"] == TEST4_NUMBER), "source_id")
    if saved.keys() != candidates.keys():
        raise ValueError("Finished Test 4 results do not cover the candidate roster")
    if any(not valid_test_result(TEST4_NUMBER, row["result"], calibration) for row in saved.values()):
        raise ValueError("Invalid finished Test 4 result for the active calibration")
    apply_scan_law(data, [row for curve in curves.values() for row in curve], marked_rows)
    gaps = PhotoGaps(*load_gaps(data, read_log(data), candidate=True))
    af = reference_af_metadata(data, candidates)
    vectors = dict(zip(candidates, sky_vectors(candidates, coords), strict=True))

    def mask(sid, row):
        return transit_mask(row, gaps, coords.get(sid, {}).get("phot_g_mean_mag"),
                            af=af.get(sid, {}).get(row["transit_id"]))

    def results(pinned_only):
        rounds = []
        marks = candidate_test4_marks(data, candidates, curves, pinned_only=pinned_only)
        cluster_population(curves, marks, coords, mask, round_references=rounds)
        replayed = _replay_test4_sources(candidates, marked, curves, vectors, mask, rounds)
        for sid in candidates:
            status, reason = replayed[sid]
            extra_bins = {"calibrated_bins": calibration.calibrated_bins} if calibration.calibrated_bins is not None else {}
            coverage = g_coverage_outcome(calibration.g_coverage, "K4",
                                          coords.get(sid, {}).get("phot_g_mean_mag"),
                                          g_edges=calibration.g_edges, **extra_bins)
            yield apply_g_coverage((status, reason, {}), coverage)[0]

    wide_outcomes = None
    if wide_reference is not None or wide_data is not None:
        wide_ref = load_test4_wide_reference(wide_data, gaps=gaps) if wide_data is not None else wide_reference
        complete_marks = candidate_test4_marks(data, candidates, curves, pinned_only=False)
        wide_outcomes = compute_test4_wide(
            candidates, marked, curves, complete_marks, coords, mask, vectors, wide_reference=wide_ref,
        )

    rows = []
    for sid, old, new in zip(candidates, results(True), results(False), strict=True):
        if new != saved[sid]["result"]:
            raise ValueError("Recomputed complete-reference Test 4 differs from the finished results")
        item = dict(source_id=sid, old_result=old, new_result=new)
        if wide_outcomes is not None:
            item["test4_wide_status"], item["test4_wide_reason"] = wide_outcomes[sid]
        rows.append(item)
    fields = [("source_id", I), ("old_result", S), ("new_result", S)]
    if wide_outcomes is not None:
        fields += [("test4_wide_status", S), ("test4_wide_reason", S)]
    schema = pa.schema(fields)
    with output.open("xb") as stream:
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), stream, compression="zstd")
    return pq.read_metadata(output).num_rows


def _replay_test4_sources(candidates, marked, curves, vectors, mask, rounds):
    """Replay Test 4 per candidate against precomputed clustering rounds (frozen thresholds)."""
    outcomes = {}
    for sid in candidates:
        by_scan = index(marked.get(sid, []), "scan_index", multiple=True)
        if not by_scan:
            outcomes[sid] = (NOT_TESTABLE, "No marked transits are available for this test.")
            continue
        by_id = index(curves.get(sid, []), "transit_id")
        per_transit = replay_clustering(
            sid, by_scan, rounds,
            lambda source_id, row: mask(source_id, by_id[row["transit_id"]]),
            vectors[sid],
        )
        scan_statuses, examples = [], {}
        for _, group in sorted(by_scan.items()):
            status, reason = scan_result(per_transit[sid, row["transit_id"]][:2] for row in group)
            scan_statuses.append(status)
            examples.setdefault(status, reason)
        status, reason, _ = combine_scans(scan_statuses, examples)
        outcomes[sid] = (status, reason)
    return outcomes


_WIDE_VERIFIED_ROWS_STATUSES = frozenset({"RETURNED", "ROWS"})
_WIDE_VERIFIED_EMPTY_STATUSES = frozenset({"EMPTY", "VERIFIED_EMPTY"})
_WIDE_VERIFIED_PHOT_STATUSES = _WIDE_VERIFIED_ROWS_STATUSES | _WIDE_VERIFIED_EMPTY_STATUSES


def _load_wide_roster(root, *, roster_source_ids=None, expected_roster_count=None):
    """Load run-list roster source IDs and expected count from explicit inputs or wide_data files."""
    reasons = []
    if roster_source_ids is not None:
        if isinstance(roster_source_ids, (str, bytes, dict)):
            raise ValueError("roster_source_ids must be a collection of integer source IDs.")
        parsed = []
        for sid in roster_source_ids:
            if isinstance(sid, bool) or not isinstance(sid, (int, np.integer)):
                raise ValueError(f"roster_source_ids entries must be integer source IDs, got {sid!r}")
            parsed.append(int(sid))
        roster_ids = frozenset(parsed)
    else:
        roster_ids = frozenset()
        for stem in ("roster", "runlist", "candidates/candidates"):
            if (root / f"{stem}.parquet").is_file():
                rows = read_rows(root, stem, {"source_id": I})
                roster_ids = frozenset(row["source_id"] for row in rows)
                break
        else:
            reasons.append("Missing run-list roster table.")

    if expected_roster_count is not None:
        if type(expected_roster_count) is not int or expected_roster_count < 0:
            raise ValueError(f"expected_roster_count must be a non-negative int, got {expected_roster_count!r}")
        expected_count = expected_roster_count
    else:
        counts_found = []
        manifest_path = root / "manifest.json"
        if manifest_path.is_file():
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            for key in ("expected_roster_count", "roster_count"):
                if key in manifest and type(manifest[key]) is int and manifest[key] >= 0:
                    counts_found.append(manifest[key])
                    break
        summary_path = root / "candidates/summary.json"
        if summary_path.is_file():
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            if "candidates" in summary and type(summary["candidates"]) is int and summary["candidates"] >= 0:
                counts_found.append(summary["candidates"])
        if not counts_found:
            expected_count = 0
            reasons.append("Missing expected run-list roster count.")
        elif len(set(counts_found)) > 1:
            expected_count = max(counts_found)
            reasons.append(f"Conflicting expected roster counts in metadata: {counts_found}.")
        else:
            expected_count = counts_found[0]
    return roster_ids, expected_count, reasons


def _load_wide_phot_receipts_from_esa_log(root, lightcurves):
    """Read per-source photometry receipts from esa/log.parquet and cross-check loaded curves."""
    rows = read_rows(root, "esa/log", {
        "product": S, "source_id": I, "status": S, "rows": I,
    }, optional=True, optional_columns=("rows",))
    if rows is None:
        return {}, ["Missing esa/log.parquet photometry receipts."]
    receipts, reasons = {}, []
    for row in rows:
        if row["product"] != "phot":
            continue
        sid = row["source_id"]
        status = row["status"]
        if sid in receipts:
            receipts[sid] = "DUPLICATE"
            reasons.append(f"Duplicate esa/log phot receipt for source {sid}.")
            continue
        loaded_n = len(lightcurves.get(sid, ()))
        rec_rows = row.get("rows")
        if status == "RETURNED" and rec_rows is not None and loaded_n != rec_rows:
            receipts[sid] = "ROW_COUNT_MISMATCH"
            reasons.append(f"Photometry row count mismatch for source {sid}: loaded {loaded_n}, receipt {rec_rows}.")
            continue
        if status == "EMPTY" and loaded_n > 0:
            receipts[sid] = "UNEXPECTED_ROWS"
            reasons.append(f"Empty photometry receipt has {loaded_n} loaded rows for source {sid}.")
            continue
        receipts[sid] = status
    return receipts, reasons


def _evaluate_wide_completeness(roster_ids, expected_count, photometry_receipts, lightcurves, *, extra_reasons=()):
    """Fail-closed completeness check shared by both wide layouts and compute_test4_wide."""
    reasons = list(extra_reasons)
    if not roster_ids:
        reasons.append("Wide Test 4 reference roster is empty or missing.")
    if type(expected_count) is not int or expected_count <= 0:
        reasons.append("Expected run-list roster count is missing or non-positive.")
    elif len(roster_ids) != expected_count:
        reasons.append(f"Wide Test 4 roster has {len(roster_ids)} sources, expected {expected_count}.")
    unverified = [sid for sid in roster_ids if photometry_receipts.get(sid) not in _WIDE_VERIFIED_PHOT_STATUSES]
    if unverified:
        reasons.append(f"{len(unverified)} roster source(s) lack verified photometry receipts.")
    missing_loaded = [
        sid for sid in roster_ids
        if photometry_receipts.get(sid) in _WIDE_VERIFIED_ROWS_STATUSES and not lightcurves.get(sid)
    ]
    if missing_loaded:
        reasons.append(f"{len(missing_loaded)} receipted roster source(s) have no loaded lightcurve rows.")
    empty_with_rows = [
        sid for sid in roster_ids
        if photometry_receipts.get(sid) in _WIDE_VERIFIED_EMPTY_STATUSES and lightcurves.get(sid)
    ]
    if empty_with_rows:
        reasons.append(f"{len(empty_with_rows)} empty-receipt roster source(s) unexpectedly have lightcurve rows.")
    loaded_verified = sum(
        1 for sid in roster_ids
        if (photometry_receipts.get(sid) in _WIDE_VERIFIED_ROWS_STATUSES and bool(lightcurves.get(sid)))
        or (photometry_receipts.get(sid) in _WIDE_VERIFIED_EMPTY_STATUSES and not lightcurves.get(sid))
    )
    if type(expected_count) is int and expected_count > 0 and loaded_verified != expected_count:
        reasons.append(
            f"Loaded verified wide source count ({loaded_verified}) differs from expected roster count ({expected_count})."
        )
    return bool(reasons), reasons


def load_test4_wide_reference(wide_data, *, gaps=None, roster_source_ids=None, expected_roster_count=None):
    """Load wide run-list lightcurves, marks, roster, receipts, and positions for FC3.

    Fails closed by setting incomplete=True whenever the run-list roster, expected count,
    or per-source photometry receipts are missing, unverified, or disagree with loaded rows.
    """
    root = Path(wide_data)
    if not root.is_dir():
        raise FileNotFoundError(f"Wide Test 4 reference directory not found: {root}")
    if (root / "events/lightcurve.parquet").is_file() and (root / "events/marked.parquet").is_file():
        lc_rows = read_rows(root, "events/lightcurve", {
            **KEY, "g_time": F, "valid": B, "transit_acq_flags": I, "phot_ccd_proc_flags": LI, "g_n_obs": I,
        }, optional_columns=("transit_acq_flags", "phot_ccd_proc_flags", "g_n_obs"))
        marked_rows = read_rows(root, "events/marked", {**KEY, "g_time": F, "scan_index": "integer"})
        pos_rows = read_rows(root, "esa/source", {
            "source_id": I, "ra": F, "dec": F, "phot_g_mean_mag": F,
        }, optional=True, optional_columns=("phot_g_mean_mag",)) or []
        pos_by_sid = index(pos_rows, "source_id")
        lightcurves = index(sorted(lc_rows, key=lambda r: r["transit_id"]), "source_id", multiple=True)
        roster_ids, expected_count, roster_reasons = _load_wide_roster(
            root, roster_source_ids=roster_source_ids, expected_roster_count=expected_roster_count,
        )
        receipts, log_reasons = _load_wide_phot_receipts_from_esa_log(root, lightcurves)
        extra_reasons = [*roster_reasons, *log_reasons]
        ev_src_rows = read_rows(root, "events/sources", {"source_id": I}, optional=True)
        if ev_src_rows is not None and roster_ids:
            ev_sids = {row["source_id"] for row in ev_src_rows}
            missing_ev_src = roster_ids - ev_sids
            if missing_ev_src:
                extra_reasons.append(f"events/sources missing {len(missing_ev_src)} roster source(s).")
        incomplete, reasons = _evaluate_wide_completeness(
            roster_ids, expected_count, receipts, lightcurves, extra_reasons=extra_reasons,
        )
        ref = {
            "lightcurves": lightcurves,
            "marks": index(sorted(marked_rows, key=lambda r: (r["g_time"], r["transit_id"])), "source_id", multiple=True),
            "positions": pos_by_sid,
            "roster_source_ids": roster_ids,
            "expected_roster_count": expected_count,
            "photometry_receipts": receipts,
            "incomplete": incomplete,
            "incomplete_reason": "; ".join(reasons) if reasons else None,
        }
        if gaps is not None:
            ref["mask"] = lambda sid, row: transit_mask(row, gaps, pos_by_sid.get(sid, {}).get("phot_g_mean_mag"))
        return ref
    if (root / "measurements.parquet").is_file() and (root / "marks.parquet").is_file():
        extra_reasons = []
        manifest_path = root / "manifest.json"
        if manifest_path.is_file():
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            if (manifest.get("source_coverage") or {}).get("UNKNOWN", 0):
                extra_reasons.append("campaign57k manifest reports UNKNOWN source_coverage.")
        else:
            extra_reasons.append("Missing campaign57k manifest.json.")
        lc_rows = read_rows(root, "measurements", {
            **KEY, "g_time": F, "valid": B, "transit_acq_flags": I, "phot_ccd_proc_flags": LI, "g_n_obs": I,
        }, optional_columns=("transit_acq_flags", "phot_ccd_proc_flags", "g_n_obs"))
        raw_marks = read_rows(root, "marks", {**KEY, "g_time": F, "scan_index": "integer"})
        dedup = {}
        for row in raw_marks:
            dedup[(row["source_id"], row["transit_id"])] = row
        ev_rows = read_rows(root, "events", {
            "source_id": I, "ra": F, "dec": F, "photometry_coverage": S,
        }, optional=True, optional_columns=("ra", "dec", "photometry_coverage"))
        positions = {}
        for row in ev_rows or ():
            if "ra" in row and "dec" in row:
                positions.setdefault(row["source_id"], {"ra": row["ra"], "dec": row["dec"]})
        lightcurves = index(sorted(lc_rows, key=lambda r: r["transit_id"]), "source_id", multiple=True)
        roster_ids, expected_count, roster_reasons = _load_wide_roster(
            root, roster_source_ids=roster_source_ids, expected_roster_count=expected_roster_count,
        )
        extra_reasons.extend(roster_reasons)
        if (root / "esa/log.parquet").is_file():
            receipts, log_reasons = _load_wide_phot_receipts_from_esa_log(root, lightcurves)
            extra_reasons.extend(log_reasons)
        elif ev_rows is not None and any("photometry_coverage" in row for row in ev_rows):
            receipts = {}
            for row in ev_rows:
                sid = row["source_id"]
                cov = row.get("photometry_coverage")
                if sid in receipts and receipts[sid] != cov:
                    receipts[sid] = "UNKNOWN"
                else:
                    receipts[sid] = cov
        else:
            receipts = {}
            extra_reasons.append("Missing per-source photometry receipts in campaign57k layout.")
        incomplete, reasons = _evaluate_wide_completeness(
            roster_ids, expected_count, receipts, lightcurves, extra_reasons=extra_reasons,
        )
        ref = {
            "lightcurves": lightcurves,
            "marks": index(sorted(dedup.values(), key=lambda r: (r["g_time"], r["transit_id"])), "source_id", multiple=True),
            "positions": positions,
            "roster_source_ids": roster_ids,
            "expected_roster_count": expected_count,
            "photometry_receipts": receipts,
            "incomplete": incomplete,
            "incomplete_reason": "; ".join(reasons) if reasons else None,
        }
        if gaps is not None:
            ref["mask"] = lambda sid, row: transit_mask(row, gaps, positions.get(sid, {}).get("phot_g_mean_mag"))
        return ref
    raise ValueError(f"Wide Test 4 reference directory lacks expected events or campaign57k tables: {root}")


def compute_test4_wide(candidates, marked, lightcurves, candidate_marks, positions, mask, vectors, *, wide_reference=None):
    """FC3 descriptive Test 4 beside-result over the union of candidate and wide run-list marks.

    Uses the exact frozen Test 4 clustering thresholds and iterative exclusion.
    Requires mandatory 'incomplete', 'roster_source_ids', 'expected_roster_count', and
    'photometry_receipts' keys. Fails closed to NOT_TESTABLE if missing or incomplete.
    """
    from . import events

    if wide_reference is None:
        return {
            sid: (NOT_TESTABLE, "Wide run-list Test 4 reference population was not supplied.")
            for sid in candidates
        }
    if not isinstance(wide_reference, dict):
        raise ValueError("Wide Test 4 reference must be a dict or None.")
    for key in ("lightcurves", "marks", "positions", "photometry_receipts"):
        if key not in wide_reference or not isinstance(wide_reference[key], dict):
            raise ValueError(f"Wide Test 4 reference missing required mapping {key!r}.")
    if "incomplete" not in wide_reference or type(wide_reference["incomplete"]) is not bool:
        raise ValueError("Wide Test 4 reference requires mandatory boolean 'incomplete' key.")
    if "roster_source_ids" not in wide_reference or isinstance(wide_reference["roster_source_ids"], (str, bytes, dict)):
        raise ValueError("Wide Test 4 reference requires 'roster_source_ids' collection.")
    if "expected_roster_count" not in wide_reference or type(wide_reference["expected_roster_count"]) is not int or wide_reference["expected_roster_count"] < 0:
        raise ValueError("Wide Test 4 reference requires non-negative int 'expected_roster_count'.")

    parsed_roster = []
    for sid in wide_reference["roster_source_ids"]:
        if isinstance(sid, bool) or not isinstance(sid, (int, np.integer)):
            raise ValueError(f"roster_source_ids entries must be integer source IDs, got {sid!r}")
        parsed_roster.append(int(sid))
    roster_ids = frozenset(parsed_roster)
    expected_count = wide_reference["expected_roster_count"]
    receipts = wide_reference["photometry_receipts"]
    check_incomplete, check_reasons = _evaluate_wide_completeness(
        roster_ids, expected_count, receipts, wide_reference["lightcurves"],
    )
    effective_incomplete = wide_reference["incomplete"] or check_incomplete

    merged_curves = dict(wide_reference["lightcurves"])
    for sid, rows in lightcurves.items():
        if sid not in merged_curves:
            merged_curves[sid] = rows
        else:
            by_tid = {r["transit_id"]: r for r in merged_curves[sid]}
            for r in rows:
                by_tid.setdefault(r["transit_id"], r)
            merged_curves[sid] = sorted(by_tid.values(), key=lambda r: r["transit_id"])

    merged_positions = dict(wide_reference["positions"])
    merged_positions.update(positions)

    merged_marks = {}
    for sid in sorted(set(wide_reference["marks"]) | set(candidate_marks)):
        union = {}
        for row in wide_reference["marks"].get(sid, ()):
            union[row["transit_id"]] = row
        for row in candidate_marks.get(sid, ()):
            union.setdefault(row["transit_id"], row)
        ordered = sorted(union.values(), key=lambda r: (r["g_time"], r["transit_id"]))
        if ordered:
            merged_marks[sid] = [
                dict(row, scan_index=scan)
                for row, scan in zip(ordered, events.scan_indices(r["g_time"] for r in ordered), strict=True)
            ]

    missing_curves = set(merged_marks) - set(merged_curves)
    if missing_curves:
        raise ValueError(f"Wide Test 4 reference has {len(missing_curves)} marked source(s) without lightcurves.")
    for sid, mrows in merged_marks.items():
        valid_tids = {r["transit_id"] for r in merged_curves[sid] if r["valid"]}
        bad = [r["transit_id"] for r in mrows if r["transit_id"] not in valid_tids]
        if bad:
            raise ValueError(f"Wide Test 4 reference mark(s) absent or invalid in lightcurve for source {sid}: {bad[:3]}")

    wide_mask = wide_reference.get("mask")
    def ref_mask(sid, row):
        if wide_mask is not None and sid not in positions:
            return wide_mask(sid, row)
        return mask(sid, row)

    rounds = []
    cluster_population(merged_curves, merged_marks, merged_positions, ref_mask, round_references=rounds)
    outcomes = _replay_test4_sources(candidates, marked, lightcurves, vectors, mask, rounds)
    if effective_incomplete:
        detail = wide_reference.get("incomplete_reason") or ("; ".join(check_reasons) if check_reasons else None)
        inc_msg = (
            f"Wide run-list Test 4 reference photometry is incomplete: {detail}"
            if detail else "Wide run-list Test 4 reference photometry is incomplete."
        )
        for sid, (status, reason) in list(outcomes.items()):
            if status == PASSED:
                outcomes[sid] = (NOT_TESTABLE, inc_msg)
            else:
                outcomes[sid] = (status, reason)
    for sid, (status, reason) in outcomes.items():
        if status not in RESULTS or not isinstance(reason, str) or not reason.strip():
            raise ValueError(f"Invalid wide Test 4 outcome for source {sid}: {(status, reason)!r}")
    return outcomes


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--test4-diff", type=Path, metavar="NEW_PARQUET",
                        help="Cloud box only: compare Test 4 references using a finished run's out directory.")
    parser.add_argument("--test4-wide-data", type=Path, metavar="WIDE_DIR",
                        help="Optional staged run-list or campaign57k directory for the FC3 wide Test 4 beside-result.")
    parser.add_argument("--calibration", type=Path, help="Local K1, K5 and K6 calibration receipts JSON.")
    parser.add_argument("--calibration-sha256", help="Expected SHA-256 of the receipt to install under DATA.")
    parser.add_argument("--per-bin", dest="per_bin", type=Path, default=None,
                        help="Optional per_bin.json carrying per-test calibrated_bins.")
    parser.add_argument("--run-class", choices=("PROBE", "RELEASE"), default=None,
                        help="Run class override (PROBE or RELEASE; defaults to RUN_CLASS).")
    parser.add_argument("--g7-record", type=Path, default=None, help="Optional bound G7 in-gap acceptance JSON record for RELEASE runs.")
    args = parser.parse_args(argv)
    if (args.calibration is None) != (args.calibration_sha256 is None):
        parser.error("--calibration and --calibration-sha256 must be supplied together")
    if args.test4_diff is not None:
        if args.calibration is not None:
            parser.error("--test4-diff uses only the finished run's saved calibration")
        rows = test4_reference_diff(args.data, args.test4_diff, wide_data=args.test4_wide_data)
        print(as_json(dict(stage="Test 4 reference diff", candidate_rows=rows, source_file=str(args.test4_diff))))
        return
    if args.calibration is not None:
        install_calibration(args.data, args.calibration.read_bytes(), args.calibration_sha256)
    print(as_json(run(args.data, per_bin=args.per_bin, test4_wide_data=args.test4_wide_data,
                      run_class=args.run_class, g7_record_path=args.g7_record)))
