"""Survey-wide archival dip searches and separate contemporaneous checks."""

from collections import defaultdict, deque
from dataclasses import dataclass
import hashlib
import json
import math

from astropy.timeseries import BoxLeastSquares, LombScargle
import numpy as np

from cat1 import config
from cat1.artefact_tests import Calibration
from cat1.calibration.scope import (
    allows_not_calibrated, design_range_outcome, g_exclusion_reason, require_g_edges, stamp_g_edges,
)
from cat1.novelty import wilson
from . import blend, schema as s
from .adapters import survey_policy

COVERED_EVENT_TIME, NOT_COVERED, UNKNOWN = "COVERED_EVENT_TIME", "NOT_COVERED", "UNKNOWN"
MATCH, NO_MATCH, INSUFFICIENT_DATA, BLENDED = "MATCH", "NO_MATCH", "INSUFFICIENT_DATA", "BLENDED"
NO_COVERAGE, INSUFFICIENT_SENSITIVITY = "NO_COVERAGE", "INSUFFICIENT_SENSITIVITY"
DIPS_DETECTED, NO_DIP_DETECTED = "DIPS_DETECTED", "NO_DIP_DETECTED"
POLARITY = {"dip": 1, "brightening": -1}
PROPOSED, CALIBRATION_ONLY, OWNER_APPROVED = "PROPOSED", "CALIBRATION_ONLY", "OWNER_APPROVED"
KA_MATCH = "KA_MATCH"
ARCHIVAL_OUTCOME_STATUSES = frozenset((
    MATCH, NO_MATCH, NOT_COVERED, NO_COVERAGE, INSUFFICIENT_DATA, BLENDED, INSUFFICIENT_SENSITIVITY,
    config.NOT_TESTABLE, config.NOT_CALIBRATED,
))
SURVEY_OUTCOME_STATUSES = frozenset((
    DIPS_DETECTED, NO_DIP_DETECTED, BLENDED, NO_COVERAGE, INSUFFICIENT_SENSITIVITY, INSUFFICIENT_DATA,
    config.NOT_TESTABLE, config.NOT_CALIBRATED,
))
KA_NO_FLOOR = "ZTF coverage contains a window or product without a usable comparison floor."
KA_ANY_TIME_ONLY_SURVEYS = frozenset(("ps1", "ogle"))
VISIT_BREAK_DAYS = .5
SIDEREAL_DAY = .9972696
ZTF_LUNAR_PERIOD_BAND_DAYS = (28.0, 29.5)
RULE_KEYS = frozenset(config.ARCHIVAL_RULE)
# IAU 2006 B3 defines TDB as an affine function of TCB. Work with BJD(TDB)
# differences for the new rule, but retain the common Gaia offset for evidence.
TDB_RATE = 1 - 1.550519768e-8


@dataclass(frozen=True)
class Target:
    source_id: int
    event_id: str
    ra: float | None
    dec: float | None
    marked_times_gaia: tuple[float, ...]
    depth: float | None
    duration_days: float | None
    sign: str | None
    duration_bounds_days: tuple[float, float] | None = None

    def __post_init__(self):
        s.source_id(self.source_id)
        if not s.text(self.event_id):
            raise ValueError("An exact event_id is required")
        if (self.ra is None) != (self.dec is None) or (self.ra is not None and not s.position(self.ra, self.dec)):
            raise ValueError("Invalid Gaia target position")
        if not all(s.finite(t) for t in self.marked_times_gaia):
            raise ValueError("Marked times must be finite Gaia days")
        object.__setattr__(self, "marked_times_gaia", tuple(sorted(set(self.marked_times_gaia))))
        if self.sign not in (None, *POLARITY):
            raise ValueError("Unknown Gaia event sign")
        if any(value is not None and not s.positive(value) for value in (self.depth, self.duration_days)):
            raise ValueError("Depth amplitude and measured duration must be positive or null")
        if self.duration_bounds_days is not None:
            low, high = self.duration_bounds_days
            if not (s.finite(low) and s.positive(high) and 0 <= low <= high):
                raise ValueError("Gaia duration needs ordered, finite bounds")
            object.__setattr__(self, "duration_bounds_days", (float(low), float(high)))

    @property
    def duration_bounds(self):
        return (self.duration_bounds_days if self.duration_bounds_days is not None else
                (self.duration_days, self.duration_days) if self.duration_days is not None else None)


def rule_digest(rule):
    return hashlib.sha256(json.dumps(rule, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def settings_digest(rule):
    """Fingerprint the exact parameters used by KA, independent of production approval."""
    return rule_digest({k: v for k, v in rule.items() if k not in ("status", "approval_reference", "ka_passes")})


def adaptive(rule):
    return rule["depth_ratio_band"] is None


def validate_rule(rule):
    """Return whether thresholds are configured. Never approve a rule here."""
    if set(rule) != RULE_KEYS or rule["status"] not in (PROPOSED, CALIBRATION_ONLY, OWNER_APPROVED):
        raise ValueError("Invalid ARCHIVAL_RULE contract or status")
    if not s.text(rule["version"]) or not isinstance(rule["ka_passes"], dict):
        raise ValueError("ARCHIVAL_RULE needs a version and per-survey KA inventory")
    if rule["status"] == OWNER_APPROVED and not s.text(rule["approval_reference"]):
        raise ValueError("OWNER_APPROVED requires a dated owner approval reference")
    required = ("time_tolerance_days", "min_in_event_points", "min_depth_significance",
                "duration_ratio_band", "periodic_search", "fallback_half_width_days", "min_baseline_points",
                "feature_point_significance", "max_feature_gap_days", "survey_duration_days",
                "survey_min_depth_fraction", "min_recurrent_dips")
    if any(rule[key] is None for key in required):
        if rule["status"] != PROPOSED:
            raise ValueError("Archival rule has unset thresholds")
        return False

    def band(key, *, open_upper=False):
        values = rule[key]
        if (not isinstance(values, (tuple, list)) or len(values) != 2 or not s.positive(values[0])
                or not (open_upper and values[1] is None or s.positive(values[1]) and values[0] <= values[1])):
            raise ValueError(f"Invalid ARCHIVAL_RULE {key}")
        return values

    if (not s.finite(rule["time_tolerance_days"]) or rule["time_tolerance_days"] < 0
            or type(rule["min_in_event_points"]) is not int or rule["min_in_event_points"] < 1
            or any(type(rule[key]) is not int or rule[key] < 2 for key in ("min_baseline_points", "min_recurrent_dips"))
            or any(not s.positive(rule[key]) for key in ("min_depth_significance", "fallback_half_width_days",
                                                        "feature_point_significance", "survey_min_depth_fraction"))
            or rule["survey_min_depth_fraction"] >= 1 or type(rule["periodic_search"]) is not bool
            or rule["fallback_half_width_days"] < rule["time_tolerance_days"]):
        raise ValueError("Invalid ARCHIVAL_RULE matching thresholds")
    band("duration_ratio_band")
    dmin, dmax = band("survey_duration_days", open_upper=adaptive(rule))
    if adaptive(rule):
        band("depth_ratio_factors")
        overrides = rule["max_feature_gap_days"]
        if (not isinstance(overrides, dict) or not all(s.text(k) and k == k.lower() and s.positive(v) for k, v in overrides.items())
                or not all(s.positive(rule[k]) for k in ("night_gap_multiplier", "night_gap_cap_days"))):
            raise ValueError("Invalid archival night or visit gap rule")
        curve = rule["extinction_curve"]
        if curve is not None:
            required_curve = {"source", "samples", "band_wavelength_um", "gaia_g_wavelength_um"}
            if not isinstance(curve, dict) or not required_curve <= curve.keys():
                raise ValueError("Invalid sourced archival extinction curve")
            data = curve["samples"]
            if (curve["source"] != "Wang & Chen 2019 Eq. 9"
                    or not isinstance(data, (tuple, list)) or len(data) < 2
                    or any(not isinstance(pair, (tuple, list)) or len(pair) != 2
                           or not all(s.positive(v) for v in pair) for pair in data)
                    or any(a[0] >= b[0] for a, b in zip(data, data[1:]))
                    or not isinstance(curve["band_wavelength_um"], dict)
                    or not all(s.text(k) and k.count(":") == 1 and all(k.split(":"))
                               and k.split(":", 1)[0] == k.split(":", 1)[0].lower() and s.positive(v)
                               for k, v in curve["band_wavelength_um"].items())
                    or not s.positive(curve["gaia_g_wavelength_um"])):
                raise ValueError("Invalid sourced archival extinction curve")
            if any(
                    not 0.3 < wave < 1.0 for wave in
                    (curve["gaia_g_wavelength_um"], *curve["band_wavelength_um"].values(),
                     *(pair[0] for pair in data))):
                raise ValueError("Wavelength outside Wang & Chen Eq. 9 domain (0.3 < lambda < 1.0 micron)")
    else:
        band("depth_ratio_band")
        if not s.positive(rule["max_feature_gap_days"]):
            raise ValueError("Invalid archival feature gap")
    if rule["periodic_search"]:
        fap = rule["periodic_false_alarm_limit"]
        if (not s.positive(fap) or fap >= 1
                or any(type(rule[key]) is not int or rule[key] < 2
                       for key in ("periodic_duration_samples", "periodic_permutations"))):
            raise ValueError("Invalid ARCHIVAL_RULE false-alarm limit")
        if 1 / (1 + rule["periodic_permutations"]) > fap:
            raise ValueError("Too few archival period permutations to resolve the false-alarm limit")
        lo, hi = band("periodic_period_days", open_upper=adaptive(rule))
        budget = rule["periodic_period_samples"]
        if (hi == lo or (budget is not None and (type(budget) is not int or budget < 2))
                or (not adaptive(rule) and (budget is None or lo <= dmax))):
            raise ValueError("Invalid archival period range or sample budget")
        if adaptive(rule) and (band("periodic_fractional_duration")[1] >= 1
                              or not s.finite(rule["ztf_lunar_alias_mag"])
                              or any(type(rule[k]) is not int or rule[k] < 2 for k in
                                     ("min_period_measurements_per_band", "periodic_span_divisor",
                                      "periodic_tail_samples"))):
            raise ValueError("Invalid fractional period grid")
    return True


def ka_passed(rule, survey, *, track=None):
    if str(survey).lower() in config.ARCHIVAL_DESCRIPTIVE_ONLY or config.ka_scope_reason(survey) is not None:
        return False
    record = rule["ka_passes"].get(survey)
    if (not isinstance(record, dict) or record.get("calibration") != "KA"
            or record.get("survey") != survey):
        return False
    try:
        require_g_edges(record)
    except ValueError:
        return False
    floor_cases = record.get("comparison_floor_not_testable")
    if survey == "ztf":
        from .adapters.ztf import validate_comparison_inputs
        from cat1.calibration.inputs import validate_ka_area

        if type(floor_cases) is not int or floor_cases != 0:
            return False
        try:
            validate_comparison_inputs(record.get("comparison_inputs"))
            validate_ka_area(record.get("ka_area"))
        except ValueError:
            return False
    if record.get("settings_sha256") != settings_digest(rule):
        return False
    required = "any_time" if str(survey).lower() in KA_ANY_TIME_ONLY_SURVEYS else "contemporaneous"
    if track is not None and track != required:
        return False
    try:
        if adaptive(rule):
            if record["required_track"] != required:
                return False
            rates = record[required]
        else:
            rates = record
        pairs = [(row["hits"], row["total"]) for row in (rates["false_match"], rates["recovery"])]
        if any(type(x) is not int or type(n) is not int or not 0 <= x <= n or n == 0 for x, n in pairs):
            return False
        (false, nulls), (recovered, signal) = pairs
        return false / nulls <= config.KA_MAX_FALSE_MATCH and recovered / signal >= config.KA_MIN_RECOVERY
    except (KeyError, TypeError):
        return False


def require_approved(rule, survey=None):
    if rule["status"] != OWNER_APPROVED or not validate_rule(rule):
        raise ValueError("Real archival runs are disabled until ARCHIVAL_RULE is OWNER_APPROVED")
    if not any(ka_passed(rule, key) for key in (rule["ka_passes"] if survey is None else (survey.lower(),))):
        raise ValueError(f"Real archival scoring requires a recorded KA pass for {survey or 'at least one survey'}")
    if adaptive(rule) and rule["extinction_curve"] is None:
        raise ValueError("Real archival scoring requires the sourced extinction curve used in KA")

def series(rows):
    groups, scales = defaultdict(list), defaultdict(list)
    for i, row in enumerate(rows):
        scales[row["time_scale"]].append(i)
    times = np.empty(len(rows))
    for scale, ix in scales.items():
        times[ix] = s.gaia_time([rows[i]["time"] for i in ix], scale, [rows[i]["time_offset_jd"] for i in ix])
    for t, row in zip(times, rows, strict=True):
        key = tuple(row[name] for name in ("data_release", "field_id", "instrument_band", "photometry_id",
                                          "flux_unit", "aperture_radius_arcsec", "pixel_scale_arcsec"))
        groups[key].append((float(t), row))
    for key in sorted(groups, key=lambda x: json.dumps(x)):
        points = sorted(groups[key], key=lambda x: x[0])
        if len({t for t, row in points if row["quality_mask"]}) != sum(row["quality_mask"] for _, row in points):
            raise ValueError("Multiple accepted measurements at one time in the same archival series")
        yield key, points


def magnitude_zero(points):
    mags = [row["mag"] for _, row in points if row["quality_mask"] and row["flux"] is None]
    return float(np.median(mags)) if mags else None


def measurements(points, *, mag_zero=None):
    good = [(time, row) for time, row in points if row["quality_mask"]]
    time = np.array([t for t, _ in good])
    error = np.array([row["error"] for _, row in good])
    if good and good[0][1]["flux"] is None:
        mag = np.array([row["mag"] for _, row in good])
        flux = np.power(10.0, -0.4 * (mag - (np.median(mag) if mag_zero is None else mag_zero)))
        error = error * flux * (0.4 * math.log(10))
    else:
        flux = np.array([row["flux"] for _, row in good])
    return time, flux, error


def depth_ratio_limits(rule, survey, band, depth, sign):
    """Translate the sourced extinction ratio into the actual flux-depth space."""
    if not adaptive(rule):
        return rule["depth_ratio_band"]
    curve = rule["extinction_curve"]
    if curve is None:
        return None
    wavelength = curve["band_wavelength_um"].get(f"{survey.lower()}:{band}")
    if wavelength is None:
        return None
    grid, extinction = zip(*curve["samples"], strict=True)
    gaia = curve["gaia_g_wavelength_um"]
    if not all(grid[0] <= wave <= grid[-1] for wave in (wavelength, gaia)):
        return None  # Do not extrapolate or substitute a different filter.
    k = np.interp(wavelength, grid, extinction) / np.interp(gaia, grid, extinction)
    if not s.positive(depth) or sign not in POLARITY or sign == "dip" and depth >= 1:
        return None
    with np.errstate(over="ignore", invalid="ignore"):
        flux_ratio = abs(np.expm1(k * np.log1p(-POLARITY[sign] * depth))) / depth
        low, high = rule["depth_ratio_factors"]
        limits = low * min(1, flux_ratio), high * max(1, flux_ratio)
    return limits if s.positive(flux_ratio) and all(map(s.positive, limits)) else None


def gap_limit(time, survey, rule):
    if not adaptive(rule):
        return rule["max_feature_gap_days"]
    survey = survey.lower()
    override = rule["max_feature_gap_days"].get(survey)
    if override is not None:
        return override / TDB_RATE
    time = np.sort(time)
    steps = np.diff(time) * TDB_RATE
    if survey == "tess":
        # Consecutive cadences are samples, not single orbit-long visits.
        gaps = steps[steps > 0]
    else:
        # Group exposures into visits without an arbitrary UTC day edge.
        breaks = np.flatnonzero(steps > VISIT_BREAK_DAYS) + 1
        visits = time[np.r_[0, breaks]] if len(time) else time
        gaps = np.diff(visits) * TDB_RATE
    cap = rule["night_gap_cap_days"]
    return (min(cap, rule["night_gap_multiplier"] * float(np.median(gaps))) if len(gaps) else cap) / TDB_RATE


def baseline_stats(flux, error, comparison_scatter=None):
    """Median level, robust empirical noise and a formal median uncertainty."""
    level = float(np.median(flux))
    if not s.positive(level):
        return None
    scatter = float(config.MAD_SCALE * np.median(np.abs(flux / level - 1)))
    noise = np.maximum(error / level, scatter)
    if comparison_scatter is not None:
        noise = np.maximum(noise, comparison_scatter)
    median_error = float(np.median(noise) * math.sqrt(math.pi / (2 * len(flux))))
    if not (np.isfinite(noise).all() and (noise > 0).all() and s.positive(median_error)):
        return None
    return level, scatter, median_error


def half_depth_indices(time, delta, peak, depth, gap):
    left = right = peak
    while left > 0 and delta[left - 1] >= depth / 2 and time[left] - time[left - 1] <= gap:
        left -= 1
    while right + 1 < len(time) and delta[right + 1] >= depth / 2 and time[right + 1] - time[right] <= gap:
        right += 1
    return left, right


def features(time, delta, noise, baseline_error, inside, rule, *, polarity=1, survey=""):
    """Find coherent excursions, then measure their peak/plateau and half-depth crossings."""
    gap = gap_limit(time, survey, rule)
    threshold = rule["feature_point_significance"]
    above = np.flatnonzero(inside & (delta >= threshold * np.hypot(noise, baseline_error)))
    if not len(above):
        return
    cuts = np.flatnonzero((np.diff(above) != 1) | (np.diff(time[above]) > gap)) + 1
    for run in np.split(above, cuts):
        peak = int(run[np.argmax(delta[run])])
        left, right = half_depth_indices(time, delta, peak, delta[peak], gap)
        plateau = run[(run >= left) & (run <= right) &
                      (delta[peak] - delta[run] <= threshold * np.hypot(noise[peak], noise[run]))]
        scale = float(noise[plateau].min())
        weights = (scale / noise[plateau])**2
        depth = float(np.average(delta[plateau], weights=weights))
        depth_error = math.hypot(scale / math.sqrt(weights.sum()), abs(1 - polarity * depth) * baseline_error)
        if not (s.positive(depth_error) and s.finite(depth / depth_error)):
            continue
        left, right = half_depth_indices(time, delta, peak, depth, gap)
        # Scattering across ingress and egress is not a measurement error.
        event = dict(observed_depth=depth, observed_depth_error=depth_error, depth_significance=depth / depth_error,
                     peak_gaia=float(time[peak]), n_half_depth_in_event=int(inside[left:right + 1].sum()),
                     n_plateau=len(plateau))
        if (0 < left and right + 1 < len(time) and delta[left - 1] < depth / 2 and delta[right + 1] < depth / 2
                and time[left] - time[left - 1] <= gap and time[right + 1] - time[right] <= gap):
            rate = TDB_RATE if adaptive(rule) else 1
            event.update(duration_bounds_days=[float((time[right] - time[left]) * rate),
                                               float((time[right + 1] - time[left - 1]) * rate)],
                         half_depth_span_gaia=[float(time[left]), float(time[right])],
                         center_bounds_gaia=[float(time[left - 1] + (time[right] - time[left - 1]) / 2),
                                             float(time[left] + (time[right + 1] - time[left]) / 2)])
        yield event


def placement_sensitivity(time, noise, baseline_error, lo, hi, duration, rule, *, survey=""):
    """Evaluate every distinct minimum-width box placement in a center interval.

    The membership of a box can change only at t +/- duration/2. Including
    endpoints tests zero-width domains and exact nominal boundaries. Larger
    events centered at the same time contain the minimum-duration core.
    """
    answer = dict(min_points=None, distinct_placements=0, best_detectable_diluted_depth=None,
                  worst_detectable_diluted_depth=None)
    if hi < lo or not len(time):
        return answer
    gap = gap_limit(time, survey, rule)
    time, hi = time - lo, hi - lo
    radius = duration / 2
    edges = np.unique(np.clip(np.r_[0, hi, time - radius, time + radius], 0, hi))
    centers = np.r_[edges, edges[:-1] + np.diff(edges) / 2]
    starts = np.searchsorted(time, centers - radius, side="left")
    ends = np.searchsorted(time, centers + radius, side="right")
    pairs = np.unique(np.column_stack((starts, ends)), axis=0)
    starts, ends = pairs.T
    counts = ends - starts
    answer.update(min_points=int(counts.min()), distinct_placements=len(counts))
    gaps = np.r_[0, np.cumsum(np.diff(time) > gap)]
    within_gap = gaps[np.maximum(ends - 1, 0)] == gaps[starts.clip(max=len(time) - 1)]
    eligible = (counts >= rule["min_in_event_points"]) & within_gap
    # Both box edges are monotone in center. Maintain the maximum uncertainty
    # as the edges move instead of rescanning each box.
    indices = deque()
    right = 0
    threshold = max(rule["min_depth_significance"], rule["feature_point_significance"])
    limits = []
    for (a, b), usable in zip(pairs, eligible, strict=True):
        while right < b:
            while indices and noise[indices[-1]] <= noise[right]:
                indices.pop()
            indices.append(right)
            right += 1
        while indices and indices[0] < a:
            indices.popleft()
        if not usable:
            continue
        # A V-like minimum duration core guarantees only half the peak depth.
        # Use the placement's noisiest point to cover segmentation and the
        # possibility that only one point measures the peak.
        limit = 2 * threshold * math.hypot(float(noise[indices[0]]), baseline_error)
        if s.positive(limit):
            limits.append(limit)
    if limits:
        answer["best_detectable_diluted_depth"] = min(limits)
        if len(limits) == len(counts):
            answer["worst_detectable_diluted_depth"] = max(limits)
    return answer


def screen(field, key, time, sign, depth=None, half_span=0, *, flux_deblended=False, gaia_g_bounds_flux=True):
    use_flux_ratio = flux_deblended and gaia_g_bounds_flux
    check = blend.screen(field, time_gaia=time, sign=sign, depth=None if use_flux_ratio else depth,
                         aperture_radius_arcsec=key[-2], pixel_scale_arcsec=key[-1], half_span_days=half_span,
                         gaia_g_bounds_flux=gaia_g_bounds_flux)
    if use_flux_ratio:
        # Against a deblended target baseline, full leakage of a neighbour
        # that disappears can mimic at most its flux relative to the target.
        # Only guaranteed members can flag a blend in an incomplete cone.
        ratio = check["max_neighbour_to_target_flux_ratio_lower_bound"]
        if s.positive(depth):
            flag = bool(check["neighbour_count"]) if sign == "brightening" else ratio is not None and ratio >= depth
            check["neighbour_can_explain"] = flag if flag or check["complete"] else None
    # For corrected flux, bracket the transfer from full residual dilution
    # to none. The lower bound is sufficient for null sensitivity checks.
    transfer = check["target_flux_fraction"] if check["complete"] else None
    check["depth_transfer_fraction"] = transfer
    if flux_deblended and transfer is not None:
        check["depth_transfer_fraction_bounds"] = [transfer, 1.0]
    return check


def feature_screen(field, key, event, sign, *, flux_deblended=False, gaia_g_bounds_flux=True):
    if "center_bounds_gaia" not in event:
        return screen(field, key, event["peak_gaia"], sign, event["observed_depth"],
                      flux_deblended=flux_deblended, gaia_g_bounds_flux=gaia_g_bounds_flux)
    lo, hi = event["center_bounds_gaia"]
    half_span = (hi - lo + event["duration_bounds_days"][1]) / 2
    return screen(field, key, lo + (hi - lo) / 2, sign, event["observed_depth"], half_span,
                  flux_deblended=flux_deblended, gaia_g_bounds_flux=gaia_g_bounds_flux)


def priority(trial):
    suggestive = trial.get("suggestive", False)
    rank = {MATCH: 5, KA_MATCH: 5, BLENDED: 4, NO_MATCH: 2, INSUFFICIENT_SENSITIVITY: 3 if suggestive else 1,
            INSUFFICIENT_DATA: 3 if suggestive else 0, config.NOT_TESTABLE: 0}
    return rank[trial["outcome"]], trial.get("depth_significance", -math.inf)


def fit(target, mark, time, flux, error, baseline, half_width, key, window, field, rule, *,
        timing_allowance=0.0, gaia_g_bounds_flux=True, require_comparison=False, survey="", calibration=False):
    corrected = adaptive(rule)
    rate = TDB_RATE if corrected else 1
    tolerance = rule["time_tolerance_days"] / rate
    search_tolerance = tolerance + timing_allowance
    inside = np.abs(time - mark) <= half_width
    base_time, base_flux, base_error = baseline
    before, after = int((base_time < mark).sum()), int((base_time > mark).sum())
    row = dict(mark_gaia=mark, n_good=len(time), n_in_event=int(inside.sum()), n_baseline=len(base_time),
               n_baseline_before=before, n_baseline_after=after,
               duration_ratio_bounds=None, magnitude_status=window.magnitude_status)

    def end(outcome, reason, *, suggestive=False, **evidence):
        return dict(row, **evidence, outcome=outcome, reason=reason, suggestive=suggestive)

    if survey.lower() == "ztf" and not s.positive(window.comparison_scatter_fraction):
        return end(config.NOT_TESTABLE, KA_NO_FLOOR)
    if timing_allowance > tolerance:
        return end(INSUFFICIENT_SENSITIVITY, "survey clock allowance exceeds the requested timing tolerance")
    if window.magnitude_excluded and (window.saturated or not window.magnitude_limits_are_proxies):
        return end(INSUFFICIENT_SENSITIVITY, "target is outside the usable survey magnitude range or visit is saturated")
    count = min(before, after) if corrected else len(base_time)
    if not (before and after) or count < rule["min_baseline_points"]:
        return end(INSUFFICIENT_SENSITIVITY, "too few accepted exposures for a two-sided baseline")
    bounds = target.duration_bounds
    depth_limits = depth_ratio_limits(rule, survey, key[2], target.depth, target.sign)
    if depth_limits is None:
        return end(INSUFFICIENT_DATA, "no sourced extinction ratio for this survey filter and Gaia depth")
    stats = baseline_stats(base_flux, base_error, window.comparison_scatter_fraction)
    if stats is None:
        return end(INSUFFICIENT_SENSITIVITY, "unusable baseline flux or uncertainty")
    level, scatter, med_error = stats
    noise = np.maximum(error / level, scatter)
    if window.comparison_scatter_fraction is not None:
        noise = np.maximum(noise, window.comparison_scatter_fraction)
    delta = POLARITY[target.sign] * (1 - flux / level)
    row.update(baseline_flux=level, baseline_error=level * med_error, baseline_scatter_fraction=scatter)
    if not (np.isfinite(delta).all() and np.isfinite(noise).all() and (noise > 0).all()):
        return end(INSUFFICIENT_SENSITIVITY, "unusable feature flux or uncertainty")

    def reject(reason, evidence):
        if bounds is None:
            return end(INSUFFICIENT_SENSITIVITY, "no measured Gaia duration for a contemporaneous exclusion", **evidence)
        if corrected and bounds[0] > 1:
            return end(INSUFFICIENT_SENSITIVITY,
                       "multi-day overlap was not found and sensitivity across the full interval is not established",
                       **evidence)
        min_duration = bounds[0] * rule["duration_ratio_band"][0] / rate
        if not s.positive(min_duration):
            return end(INSUFFICIENT_SENSITIVITY, "unusable minimum Gaia duration for a contemporaneous exclusion",
                       **evidence)
        # Brightenings amplify the propagated baseline error by 1+depth.
        base_error = med_error
        if target.sign == "brightening":
            base_error *= 1 + target.depth * depth_limits[1]
        lo, hi = mark - search_tolerance, mark + search_tolerance
        sensitivity = placement_sensitivity(time, noise, base_error, lo, hi, min_duration, rule, survey=survey)
        sensitivity["center_range_gaia"] = [lo, hi]
        check = screen(field, key, mark, target.sign, half_span=half_width, flux_deblended=window.flux_deblended,
                       gaia_g_bounds_flux=gaia_g_bounds_flux)
        sensitivity["blend"] = check
        evidence = dict(evidence, null_sensitivity=sensitivity)
        limit = sensitivity["worst_detectable_diluted_depth"]
        if limit is None:
            return end(INSUFFICIENT_SENSITIVITY, "cadence gap or too few usable points in an allowed placement", **evidence)
        transfer = check["depth_transfer_fraction"]
        if transfer is None:
            return end(INSUFFICIENT_SENSITIVITY, "incomplete blend or depth transfer across allowed event placements",
                       **evidence)
        if window.magnitude_status != "IN_RANGE":
            return end(INSUFFICIENT_SENSITIVITY, "target magnitude is not documented in the usable survey range", **evidence)
        if require_comparison and window.comparison_scatter_fraction is None:
            return end(INSUFFICIENT_SENSITIVITY, "no same-band comparison scatter in the visit", **evidence)
        if not window.has_empirical_noise(scatter):
            return end(INSUFFICIENT_SENSITIVITY, "positive target and comparison scatter are not both documented",
                       **evidence)
        expected = target.depth * transfer * depth_limits[0]
        if not s.positive(expected):
            return end(INSUFFICIENT_SENSITIVITY, "unusable minimum expected diluted depth", **evidence)
        sensitivity["minimum_expected_diluted_depth"] = expected
        if expected < limit:
            return end(INSUFFICIENT_SENSITIVITY, "depth sensitivity inadequate in at least one allowed placement", **evidence)
        return end(NO_MATCH, reason, **evidence)

    def check_feature(event):
        if "center_bounds_gaia" not in event or event["n_half_depth_in_event"] < rule["min_in_event_points"]:
            return end(INSUFFICIENT_DATA, "event shape is not resolved and bracketed", suggestive=True, **event)
        dt_lo, dt_hi = (t - mark for t in event["center_bounds_gaia"])
        if not all(map(s.finite, (dt_lo, dt_hi))):
            return end(INSUFFICIENT_DATA, "nonfinite timing bounds", suggestive=True, **event)
        event.update(center_offset_bounds_days=[dt_lo, dt_hi])
        multi_day = corrected and bounds is not None and bounds[0] > 1
        if multi_day:
            a, b = event["half_depth_span_gaia"]
            # Archival targets do not carry episode membership. Within this
            # trial use only a first-mark-anchored group that can fit in the
            # maximum Gaia duration, rather than spanning separate events.
            marks = np.asarray(target.marked_times_gaia)
            first = 0
            while True:
                stop = np.searchsorted(marks, marks[first] + bounds[1] / rate, side="right")
                if mark <= marks[stop - 1]:
                    break
                first = stop
            m0, m1 = marks[first], marks[stop - 1]
            missing_span = max(0, bounds[0] / rate - (m1 - m0)) / 2
            lo, hi = m0 - missing_span, m1 + missing_span
            event["gaia_overlap_interval"] = [lo, hi]
            if a > hi + search_tolerance or b < lo - search_tolerance:
                return "timing intervals exclude a match"
            unresolved = a > hi + tolerance - timing_allowance or b < lo - tolerance + timing_allowance
        else:
            if dt_hi < -search_tolerance or dt_lo > search_tolerance:
                return "timing excludes a match"
            unresolved = dt_lo < -tolerance or dt_hi > tolerance
        if bounds is not None:
            low, high = event["duration_bounds_days"]
            dmin, dmax = rule["duration_ratio_band"]
            ratios = (low / bounds[1], high / bounds[0] if bounds[0] else None)
            if not all(x is None or s.finite(x) for x in ratios):
                return end(INSUFFICIENT_DATA, "nonfinite Gaia duration ratio bounds", suggestive=True, **event)
            if high < bounds[0] * dmin or low > bounds[1] * dmax:
                return "duration excludes a match"
            event["duration_ratio_bounds"] = list(ratios)
            if not corrected:
                unresolved |= low < bounds[0] * dmin or high > bounds[1] * dmax
        if unresolved:
            return end(INSUFFICIENT_DATA, "cadence bounds do not resolve timing or duration", suggestive=True, **event)
        if not multi_day and max(abs(dt_lo), abs(dt_hi)) + timing_allowance > tolerance:
            return end(INSUFFICIENT_SENSITIVITY, "survey clock allowance does not establish contemporaneity",
                       suggestive=True, **event)
        check = feature_screen(field, key, event, target.sign, flux_deblended=window.flux_deblended,
                               gaia_g_bounds_flux=gaia_g_bounds_flux)
        event["blend"] = check
        if check["neighbour_can_explain"]:
            return end(BLENDED, "a Gaia neighbour may account for the signal", **event)
        if not check["complete"]:
            return end(INSUFFICIENT_DATA, "cannot constrain blending or diluted depth", suggestive=True, **event)
        if (corrected and target.sign == "dip" and not window.flux_deblended and window.crowdsap is not None
                and event["observed_depth"] > window.crowdsap):
            return end(INSUFFICIENT_DATA, "raw depth exceeds the available target aperture fraction",
                       suggestive=True, **event)
        if window.magnitude_excluded:
            return end(INSUFFICIENT_SENSITIVITY, "target is outside the usable survey magnitude range", **event)
        expected = target.depth * check["depth_transfer_fraction"]
        if not s.positive(expected):
            return end(INSUFFICIENT_DATA, "unusable expected diluted depth", suggestive=True, **event)
        ratio = event["observed_depth"] / expected
        if not s.finite(ratio):
            return end(INSUFFICIENT_DATA, "unusable diluted depth ratio", suggestive=True, **event)
        event.update(expected_diluted_depth=expected, depth_ratio=ratio)
        ratio_lo = ratio
        if window.flux_deblended and check["depth_transfer_fraction"] < 1:
            ratio_lo = event["observed_depth"] / target.depth
            event.update(expected_diluted_depth_bounds=[expected, target.depth], depth_ratio_bounds=[ratio_lo, ratio])
        ratio_min, ratio_max = depth_limits
        if ratio < ratio_min or ratio_lo > ratio_max:
            return "depth inconsistent after estimated dilution"
        if ratio_lo < ratio_min or ratio > ratio_max:
            return end(INSUFFICIENT_DATA, "residual dilution does not resolve depth agreement", suggestive=True, **event)
        if calibration:
            return end(KA_MATCH, "KA-only timing, sign, depth and blend checks passed", **event)
        if rule["status"] != OWNER_APPROVED or not ka_passed(rule, survey.lower(), track="contemporaneous"):
            return end(INSUFFICIENT_DATA, "MATCH blocked by ARCHIVAL_RULE or missing survey KA pass",
                       suggestive=True, **event)
        return end(MATCH, "contemporaneous timing, sign, depth and blend checks passed", **event)

    judged, excluded = [], []
    for event in features(time, delta, noise, med_error, inside, rule, polarity=POLARITY[target.sign], survey=survey):
        if event["depth_significance"] >= rule["min_depth_significance"]:
            verdict = check_feature(event)
            if isinstance(verdict, str):
                excluded.append((verdict, event))
            else:
                judged.append(verdict)
    if judged:
        return max(judged, key=priority)
    if excluded:
        reason, event = max(excluded, key=lambda pair: pair[1]["depth_significance"])
        return reject(reason, event)
    return reject("no significant event of the Gaia sign at documented sensitivity", {})


def temporal_segments(points, windows):
    """Keep disjoint visits separate for shape checks and coverage."""
    at = 0
    bounds = []
    for window in windows:
        if bounds and window.start_gaia <= bounds[-1][1]:
            bounds[-1][1] = max(bounds[-1][1], window.end_gaia)
            bounds[-1][2].append(window)
        else:
            bounds.append([window.start_gaia, window.end_gaia, [window]])
    times = np.array([t for t, _ in points])
    for start, stop, covered in bounds:
        a = int(np.searchsorted(times, start))
        b = int(np.searchsorted(times, stop, side="right"))
        if at < a:
            yield points[at:a], []
        yield points[a:b], covered
        at = b
    if at < len(points):
        yield points[at:], []


def baseline_points(segments):
    """Pool only data in usable documented visits of a single extraction."""
    result = []
    for points, windows in segments:
        if not windows:
            continue
        excluded = [w for w in windows if w.magnitude_excluded]
        result.extend((t, row) for t, row in points if row["quality_mask"]
                      and not any(w.start_gaia <= t <= w.end_gaia for w in excluded))
    return result


def segment_search(points, windows, key, field, rule, *, require_comparison=False,
                   gaia_g_bounds_flux=True, shared_baseline=None, flux_deblended=False):
    mag_zero = None if shared_baseline is None else shared_baseline[0]
    time, flux, error = measurements(points, mag_zero=mag_zero)
    span = float(np.ptp(time)) if len(time) else None
    evidence = dict(field_id=key[1], total_epochs=len(points), accepted_epochs=len(time),
                    observed_span_days=span, windows=[], features=[])
    checked = set()
    survey = points[0][1]["survey"] if points else ""
    if survey.lower() == "ztf" and (not windows or any(
            not s.positive(w.comparison_scatter_fraction) for w in windows)):
        evidence.update(outcome=config.NOT_TESTABLE, reason=KA_NO_FLOOR)
        return evidence, checked, None
    usable = np.ones(len(time), dtype=bool)
    for w in windows:
        if w.magnitude_excluded and (w.saturated or not w.magnitude_limits_are_proxies):
            usable &= (time < w.start_gaia) | (time > w.end_gaia)
    time, flux, error = time[usable], flux[usable], error[usable]
    if not len(time):
        evidence["reason"] = "no usable exposures in this observation segment"
        return evidence, checked, None
    comparison = max((w.comparison_scatter_fraction for w in windows
                      if w.comparison_scatter_fraction is not None), default=None)
    if shared_baseline is None:
        if len(time) < rule["min_baseline_points"]:
            evidence["reason"] = "too few accepted exposures for a survey baseline"
            return evidence, checked, None
        stats = baseline_stats(flux, error, comparison)
    else:
        stats = shared_baseline[1]
    if stats is None:
        evidence["reason"] = "unusable survey baseline"
        return evidence, checked, None
    level, scatter, med_error = stats
    delta, noise = 1 - flux / level, np.maximum(error / level, scatter)
    if comparison is not None:
        noise = np.maximum(noise, comparison)
    if not (np.isfinite(delta).all() and np.isfinite(noise).all() and (noise > 0).all()):
        evidence["reason"] = "unusable survey flux or uncertainty"
        return evidence, checked, None
    evidence["baseline_scatter_fraction"] = scatter
    evidence["formal_median_point_error_fraction"] = float(np.median(noise))
    dmin, dmax = rule["survey_duration_days"]
    for window in windows:
        start, stop = window.start_gaia, window.end_gaia
        in_window = (time >= start) & (time <= stop)
        sensitivity = placement_sensitivity(time[in_window], noise[in_window], med_error,
                                            start + dmin / 2, stop - dmin / 2, dmin, rule, survey=survey)
        check = screen(field, key, start + (stop - start) / 2, "dip", half_span=(stop - start) / 2,
                       flux_deblended=flux_deblended, gaia_g_bounds_flux=gaia_g_bounds_flux)
        transfer = check["depth_transfer_fraction"]
        expected = rule["survey_min_depth_fraction"] * transfer if transfer is not None else None
        expected = expected if s.positive(expected) else None
        limit = sensitivity["worst_detectable_diluted_depth"]
        adequate = (window.magnitude_status == "IN_RANGE" and expected is not None
                    and window.has_empirical_noise(scatter)
                    and (not require_comparison or window.comparison_scatter_fraction is not None)
                    and limit is not None and expected >= limit)
        if adequate:
            checked.add(window)
        evidence["windows"].append(dict(start_gaia=start, end_gaia=stop, magnitude_status=window.magnitude_status,
                                        complete_sensitivity=adequate, blend=check, expected_diluted_depth=expected,
                                        **sensitivity))
    # Estimate a local detection floor at sampled centers even if gaps or an
    # unknown schedule prevent a window-wide nondetection.
    local = placement_sensitivity(time, noise, med_error, time[0] + dmin / 2, time[-1] - dmin / 2, dmin, rule,
                                  survey=survey)
    evidence["best_detectable_diluted_depth"] = local["best_detectable_diluted_depth"]
    dmax = math.inf if dmax is None else dmax
    for event in features(time, delta, noise, med_error, np.ones(len(time), dtype=bool), rule, survey=survey):
        if event["depth_significance"] < rule["min_depth_significance"]:
            continue
        bounds = event.get("duration_bounds_days")
        if bounds and (bounds[1] < dmin or bounds[0] > dmax):
            event["status"] = "OUTSIDE_SEARCH_DURATION"
        elif (not bounds or bounds[0] < dmin or bounds[1] > dmax
              or any(w.start_gaia <= event["peak_gaia"] <= w.end_gaia and w.magnitude_excluded for w in windows)
              or event["n_half_depth_in_event"] < rule["min_in_event_points"]):
            event["status"] = INSUFFICIENT_DATA
        else:
            check = feature_screen(field, key, event, "dip", flux_deblended=flux_deblended,
                                   gaia_g_bounds_flux=gaia_g_bounds_flux)
            event["blend"] = check
            exceeds_target_fraction = adaptive(rule) and not flux_deblended and any(
                w.crowdsap is not None and w.start_gaia <= event["peak_gaia"] <= w.end_gaia
                and event["observed_depth"] > w.crowdsap for w in windows)
            if check["neighbour_can_explain"]:
                event["status"] = BLENDED
            else:
                event["status"] = "DIP" if check["complete"] and not exceeds_target_fraction else INSUFFICIENT_DATA
                if exceeds_target_fraction:
                    event["reason"] = "raw depth exceeds the available target aperture fraction"
        evidence["features"].append(event)
    return evidence, checked, (time, -delta, noise)


def distinct_dips(events):
    """Conservatively count overlapping detections in different fields once."""
    intervals = []
    for event in events:
        if event["status"] == "DIP":
            lo, hi = event["center_bounds_gaia"]
            half = event["duration_bounds_days"][1] / 2
            intervals.append((lo - half, hi + half, event))
    groups = []
    for lo, hi, event in sorted(intervals, key=lambda x: x[:2]):
        if groups and lo <= groups[-1][0]:
            end, previous = groups[-1]
            strongest = max((previous, event), key=lambda x: x["depth_significance"])
            groups[-1] = max(hi, end), strongest
        else:
            groups.append((hi, event))
    return [event for _, event in groups]


def periodic_seed(source_id, survey, setup):
    """Derive a stable per-series seed without using the flux or Python's hash."""
    data = json.dumps(["archival-bls-v1", source_id, survey, setup], separators=(",", ":"), allow_nan=False)
    return int.from_bytes(hashlib.sha256(data.encode("utf-8")).digest()[:16], "big")


def periodic_permutation_count(rule, family_size):
    permutations = rule["periodic_permutations"]
    if adaptive(rule):
        permutations = max(config.KA_PERIOD_MIN_PERMUTATIONS, permutations,
                           math.ceil(rule["periodic_tail_samples"] * family_size / rule["periodic_false_alarm_limit"]))
    return permutations


def cadence_aliases(period, span, survey, *, band=None, magnitude=None, lunar_limit=config.KA_ZTF_LUNAR_ALIAS_MAG):
    lunar = (str(survey).lower() == "ztf" and band in (None, "g", "r")
             and (magnitude is None or magnitude >= lunar_limit))
    frequency, resolution = 1 / period, 1 / span
    # Check every harmonic whose resolution band can contain this trial,
    # including a band that overlaps the edge of the search range.
    aliases = []
    for day in (1., SIDEREAL_DAY):
        first = max(1, math.floor((frequency - resolution) * day))
        last = math.ceil((frequency + resolution) * day)
        aliases.extend(day / k for k in range(first, last + 1) if abs(frequency - 1 / (day / k)) <= resolution)
    aliases.sort(reverse=True)
    lunar_min, lunar_max = ZTF_LUNAR_PERIOD_BAND_DAYS
    if lunar and 1 / lunar_max - resolution <= frequency <= 1 / lunar_min + resolution:
        aliases.append(lunar_max)  # Label for the documented ZTF lunar band.
    return aliases


def periodic_adjustment(period, family_size, rule):
    raw = period["false_alarm_probability"]
    adjusted = min(1.0, family_size * raw)
    significant = (not period.get("cadence_aliases")
                   and period["n_clean_cycles"] >= rule["min_recurrent_dips"]
                   and adjusted <= rule["periodic_false_alarm_limit"])
    period.update(star_adjusted_false_alarm_probability=adjusted,
                  star_false_alarm_limit_resolvable=family_size / (1 + period.get("permutations",
                                                                                 rule["periodic_permutations"]))
                  <= rule["periodic_false_alarm_limit"],
                  statistically_significant=significant, passes=significant)


def fractional_box_grid(time, periods, fractions, noise, *, include_centers=True):
    """Prepare exact fractional box memberships in bounded period batches.

    At fixed width the sampled membership changes only when one of the two
    box edges meets an observation. Evaluate both edge families, including
    boxes that wrap around phase zero.
    """
    with np.errstate(over="ignore", invalid="ignore"):
        weights = (noise.min() / noise)**2
    uniform_weights = bool(weights.size and weights.min() == 1.0 and weights.max() == 1.0)
    n = len(time)
    rows_per_batch = max(1, min(128, 32768 // n))
    for start in range(0, len(periods), rows_per_batch):
        period = periods[start:start + rows_per_batch]
        phases = (time[None, :] / period[:, None]) % 1
        order = np.argsort(phases, axis=1, kind="stable")
        row_idx = np.arange(len(period))[:, None]
        phases = phases[row_idx, order]
        doubled = np.concatenate((phases, phases + 1), axis=1)
        # Disjoint ranges make this a vectorized searchsorted on each row.
        offsets = 4 * np.arange(len(period))[:, None]
        flat = (doubled + offsets).ravel()
        bases = (2 * n * np.arange(len(period)))[:, None]
        windows = []
        ordered_weights = weights[order]
        prefix = None if uniform_weights else box_prefix(ordered_weights)
        # Moving the box forward, either a point leaves at the left edge or
        # enters at the right. Use the membership just after each transition.
        starts = np.searchsorted(flat, phases + offsets, side="right") - bases
        ends = np.searchsorted(flat, phases + 1 + offsets, side="right") - bases
        extended = np.concatenate((doubled, phases[:, :1] + 2), axis=1) if include_centers else None
        for width in fractions:
            left_edge = phases + 1 - width
            a = np.searchsorted(flat, left_edge + offsets, side="right") - bases
            c = np.searchsorted(flat, phases + width + offsets, side="right") - bases
            for lo, hi, edge in ((starts, c, phases), (a, ends, left_edge)):
                if include_centers:
                    next_edge = np.minimum(extended[row_idx, lo], extended[row_idx, hi] - width)
                    centers = edge + (width + np.maximum(0, next_edge - edge)) / 2
                else:
                    centers = None
                count = hi - lo
                # Rounded wrapped sums can leave spurious weight outside a full box.
                if uniform_weights:
                    inside = np.where(count > 0, count.astype(np.float64), 0.0)
                    outside = np.where(count < n, (n - count).astype(np.float64), 0.0)
                else:
                    inside = np.where(count > 0, box_sum(prefix, lo, hi), 0.0)
                    outside = np.where(count < n, prefix[:, n, None] - inside, 0.0)
                windows.append((width, lo, hi, centers, inside, outside))
        yield period, order, ordered_weights, windows


_FRACTIONAL_BOX_GRID = fractional_box_grid


def box_prefix(values):
    out = np.empty((len(values), values.shape[1] + 1), dtype=np.result_type(values.dtype, np.float64))
    out[:, 0] = 0.0
    np.cumsum(values, axis=1, out=out[:, 1:])
    return out


# technical: Conservative pre-filter margins for _fractional_box_exceeded; any
# cell passing this loose bound is verified with the exact IEEE-754 formula, so
# these margins affect pruning speed only and cannot change any result.
_BOX_PREFILTER_SCALE = 0.99
_BOX_PREFILTER_PAD = 1e-6
# technical: Bound per-batch prefix working set in _fractional_box_exceeded to
# 16 null series (~8 MiB at n=600) so peak RSS stays O(1) in permutation count;
# counting is order-independent, so output is bit-for-bit identical.
_BOX_SERIES_BLOCK = 16
# technical: Cap buffered null-series floats in periodic() to ~32 MiB per wave
# (4M float64 entries) so high-permutation or long-series runs stay bounded;
# sine evaluation still runs in exact permutation order and box counts sum
# identically across waves.
_PERIODIC_NULL_WAVE_FLOATS = 4_000_000


def box_sum(prefix, lo, hi):
    rows, cols = prefix.shape
    n = cols - 1
    row_base = np.arange(rows)[:, None] * cols
    flat = np.ascontiguousarray(prefix).ravel()
    total = prefix[:, n, None]
    hi_div, hi_mod = np.divmod(hi, n)
    lo_div, lo_mod = np.divmod(lo, n)
    # Use the first-cycle prefix on both sides, avoiding subtraction of two
    # large cumulative sums separated by a wrapped, nearly empty interval.
    ends = flat[row_base + hi_mod] + hi_div * total
    starts = flat[row_base + lo_mod] + lo_div * total
    return ends - starts


def _fractional_box_exceeded(series, noise, grid, stop_at):
    """Count null series whose fractional box peak reaches stop_at in one grid pass."""
    scale = noise.min()
    active = [values / scale for values in series]
    use_prefilter = stop_at > 0 and math.isfinite(stop_at)
    exceeded = 0
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        for _, order, weights, windows in grid:
            if not active:
                break
            rows, n = weights.shape
            stride = 2 * n + 1
            row_base = np.arange(rows)[:, None] * stride
            base_windows = []
            for _, lo, hi, _, inside, outside in windows:
                total_w = inside + outside
                w_factor = inside * outside / total_w
                valid_w = (inside > 0) & (outside > 0)
                if use_prefilter:
                    need = np.sqrt(2.0 * stop_at * w_factor)
                    inside_frac = inside / total_w
                    base_cap = _BOX_PREFILTER_PAD * (need + 1.0) - _BOX_PREFILTER_SCALE * need
                else:
                    inside_frac = base_cap = None
                base_windows.append((row_base + hi, row_base + lo, inside, outside, valid_w, w_factor,
                                     inside_frac, base_cap))
            ext_dtype = np.result_type(weights.dtype, *(s.dtype for s in active), np.float64)
            ext_pool = [np.empty((rows, stride), dtype=ext_dtype)
                        for _ in range(min(_BOX_SERIES_BLOCK, len(active)))]
            remaining = []
            for block_start in range(0, len(active), _BOX_SERIES_BLOCK):
                block = active[block_start:block_start + _BOX_SERIES_BLOCK]
                prefixes = []
                max_total = -math.inf
                max_abs_total = 0.0
                for idx, scaled in enumerate(block):
                    prefix = box_prefix(weights * scaled[order])
                    total = prefix[:, -1, None]
                    ext = ext_pool[idx]
                    ext[:, :n + 1] = prefix
                    ext[:, n + 1:] = prefix[:, 1:] + total
                    prefixes.append((scaled, ext.ravel(), total))
                    if use_prefilter:
                        t_max = float(total.max())
                        t_abs = float(np.abs(total).max())
                        if math.isnan(t_max) or t_max > max_total:
                            max_total = t_max
                        if math.isnan(t_abs) or t_abs > max_abs_total:
                            max_abs_total = t_abs
                if use_prefilter:
                    pad_abs = _BOX_PREFILTER_PAD * max_abs_total
                    prepared = []
                    for hi_ix, lo_ix, inside, outside, valid_w, w_factor, inside_frac, base_cap in base_windows:
                        cap = max_total * inside_frac + pad_abs + base_cap
                        flux_cap = np.where(valid_w, np.where(np.isfinite(cap), cap, np.inf), -np.inf)
                        prepared.append((hi_ix, lo_ix, inside, outside, valid_w, w_factor, flux_cap))
                else:
                    prepared = [(hi_ix, lo_ix, inside, outside, valid_w, w_factor, None)
                                for hi_ix, lo_ix, inside, outside, valid_w, w_factor, _, _ in base_windows]
                for scaled, ext_flat, total in prefixes:
                    hit = False
                    for hi_ix, lo_ix, inside, outside, valid_w, w_factor, flux_cap in prepared:
                        flux = ext_flat[hi_ix] - ext_flat[lo_ix]
                        if use_prefilter:
                            cand = flux <= flux_cap
                            if not cand.any():
                                continue
                            t = np.broadcast_to(total, hi_ix.shape)[cand]
                            f = flux[cand]
                            depth = (t - f) / outside[cand] - f / inside[cand]
                            power = .5 * depth**2 * w_factor[cand]
                            if (valid_w[cand] & (depth > 0) & np.isfinite(power) & (power >= stop_at)).any():
                                hit = True
                                break
                        else:
                            depth = (total - flux) / outside - flux / inside
                            power = .5 * depth**2 * w_factor
                            if (valid_w & (depth > 0) & np.isfinite(power) & (power >= stop_at)).any():
                                hit = True
                                break
                    if hit:
                        exceeded += 1
                    else:
                        remaining.append(scaled)
            active = remaining
    return exceeded


def fractional_box_peak(values, noise, grid, *, observed=False, stop_at=None):
    """Maximize the half chi-square reduction from a constant to a two-level box.

    This is half the squared depth SNR, on the same scale as LombScargle PSD.
    """
    peak, fit = -math.inf, None
    scale = noise.min()
    for periods, order, weights, windows in grid:
        prefix = box_prefix(weights * (values[order] / scale))
        total = prefix[:, -1, None]
        for width, lo, hi, centers, inside, outside in windows:
            with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
                flux = box_sum(prefix, lo, hi)
                depth = (total - flux) / outside - flux / inside
                power = .5 * depth**2 * (inside * outside / (inside + outside))
            powers = np.where((inside > 0) & (outside > 0) & (depth > 0) & np.isfinite(power),
                              power, -np.inf)
            ix = np.unravel_index(int(np.argmax(powers)), powers.shape)
            candidate = float(powers[ix])
            if candidate > peak:
                peak = candidate
                if stop_at is not None and peak >= stop_at:
                    return peak, None
                if observed:
                    period = float(periods[ix[0]])
                    fit = (period, float(width * period), float((centers[ix] % 1) * period))
    return peak, fit


def well_conditioned_sine(time, frequency, values, noise):
    """Solve the weighted model without singular normal equations."""
    theta = 2 * np.pi * frequency * time
    design = np.column_stack((np.ones(len(time)), np.sin(theta), np.cos(theta))) / noise[:, None]
    try:
        coefficients, _, rank, _ = np.linalg.lstsq(design, values / noise, rcond=math.sqrt(np.finfo(float).eps))
    except np.linalg.LinAlgError:
        return None
    if rank == 3 and np.isfinite(coefficients).all():
        return coefficients
    return None


def periodic(blocks, dips, rule, *, source_id=None, survey=None, setup=(), family_size=1, magnitude=None):
    """Weighted box search with a vetted-cycle gate and a white-noise diagnostic."""
    if not rule["periodic_search"]:
        return None
    diagnostic = dict(statistically_significant=False, passes=False)

    def stop(status, reason):
        return dict(diagnostic, status=status, reason=reason)

    if not blocks or not any(len(block[0]) for block in blocks):
        return stop("INSUFFICIENT_SAMPLES", "no normalized survey samples")
    time, flux, noise = map(np.concatenate, zip(*blocks, strict=True))
    segments = np.repeat(np.arange(len(blocks)), [len(x[0]) for x in blocks])
    # Retain exactly one measurement at a duplicate timestamp across fields,
    # preferring smaller uncertainty, then the canonical field/segment order.
    order = np.lexsort((segments, noise, time))
    best = order[np.r_[True, np.diff(time[order]) > 0]]
    time, flux, noise, segments = time[best], flux[best], noise[best], segments[best]
    corrected = adaptive(rule)
    rate = TDB_RATE if corrected else 1
    span = float(np.ptp(time) * rate)
    lo, hi = rule["periodic_period_days"]
    recurrence = rule["min_recurrent_dips"]
    upper = span / (rule["periodic_span_divisor"] if corrected else recurrence - 1)
    hi = min(hi, upper) if hi is not None else upper
    diagnostic.update(baseline_days=span if s.finite(span) else None, effective_max_period_days=hi)
    if not s.finite(span) or hi <= lo:
        return stop("INSUFFICIENT_TIME_SPAN", "no period range can contain the required observed cycles")
    minimum = rule["min_period_measurements_per_band"] if corrected else rule["min_in_event_points"] + 1
    if len(time) < minimum or np.all(flux == flux[0]):
        return stop("INSUFFICIENT_SAMPLES", "too few samples or no flux variation")
    if len(dips) < recurrence:
        return stop("INSUFFICIENT_CYCLES", "too few resolved, blend-screened dimmings for a period search")

    # Limit phase drift over the baseline to half the shortest fractional box.
    # The legacy diagnostic instead used fixed day widths and log-period spacing.
    max_steps = ((1 / lo - 1 / hi) * 2 * span / rule["periodic_fractional_duration"][0] if corrected else
                 (math.log(hi) - math.log(lo)) * (span / rule["survey_duration_days"][0]) * 2)
    required = max(2, 1 + math.ceil(max_steps)) if s.finite(max_steps) else None
    budget = rule["periodic_period_samples"]
    diagnostic.update(required_period_samples=required, period_sample_budget=budget)
    if required is None or budget is not None and required > budget:
        return stop("GRID_UNDERSAMPLED", "period sample budget cannot resolve the full searched range")
    origin = time[0]
    time = (time - origin) * rate
    frequencies = np.linspace(1 / hi, 1 / lo, required) if corrected else None
    periods = 1 / frequencies if corrected else np.geomspace(lo, hi, required)
    durations = np.linspace(*(rule["periodic_fractional_duration"] if corrected else rule["survey_duration_days"]),
                            rule["periodic_duration_samples"])

    def usable_peak(result):
        usable = np.isfinite(result.power) & np.isfinite(result.depth) & (result.depth > 0)
        return np.where(usable, result.power, -np.inf)

    def box_grid():
        return fractional_box_grid(time, periods, durations, noise)

    # Reuse small grids across permutations, and stream large ones in bounded
    # batches. The criterion affects memory use only, not the tested grid.
    cached = (tuple(box_grid()) if corrected and required * len(time) * len(durations) <= 150_000 else None)
    degenerate = set()

    def sine_peak(values, *, observed=False):
        # A sinusoidal alternative covers contact-like modulations. Its
        # likelihood gain and the box maximum share one permutation null.
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            try:
                powers = LombScargle(time, values, dy=noise).power(frequencies, normalization="psd")
            except np.linalg.LinAlgError:
                powers = np.full_like(frequencies, -np.inf)
        powers = np.where(np.isfinite(powers), powers, -np.inf)
        if degenerate:
            powers[list(degenerate)] = -np.inf
        sine_power, sine_fit = -math.inf, None
        while True:
            best = int(np.argmax(powers))
            if not np.isfinite(powers[best]):
                break
            solution = well_conditioned_sine(time, frequencies[best], values, noise)
            if solution is not None:
                sine_power = float(powers[best])
                if observed:
                    _, sine, cosine = solution
                    period = float(periods[best])
                    epoch = float(((math.atan2(sine, cosine) + math.pi) / (2 * math.pi) % 1) * period)
                    sine_fit = (period, period / 2, epoch)
                break
            powers[best] = -np.inf
            degenerate.add(best)
        return sine_power, sine_fit

    def peak_fit(values, *, observed=False, stop_at=None):
        if not corrected:
            result = BoxLeastSquares(time, values, dy=noise).power(periods, durations, objective="likelihood")
            powers = usable_peak(result)
            best = int(np.argmax(powers))
            fit = (tuple(float(getattr(result, key)[best]) for key in ("period", "duration", "transit_time"))
                   if observed and np.isfinite(powers[best]) else None)
            return float(powers[best]), fit, "BOX"
        sine_power, sine_fit = sine_peak(values, observed=observed)
        if stop_at is not None and sine_power >= stop_at:
            return sine_power, None, "SINUSOID"
        box_peak, box_fit = fractional_box_peak(values, noise, cached if cached is not None else box_grid(),
                                                observed=observed, stop_at=stop_at)
        return (sine_power, sine_fit, "SINUSOID") if sine_power > box_peak else (box_peak, box_fit, "BOX")

    residuals = flux / noise
    if not np.isfinite(residuals).all():
        return stop("UNUSABLE_RESIDUALS", "nonfinite standardized survey flux")
    peak, fit, model = peak_fit(flux, observed=True)
    if not s.finite(peak):
        return stop("NO_DIP_POWER", "no finite dip power in the configured period range")
    period, duration, epoch = fit
    cycles = set()
    for event in dips:
        a, b = event["center_bounds_gaia"]
        a, b = (a - origin) * rate, (b - origin) * rate
        cycle = round((a + (b - a) / 2 - epoch) / period)
        center = epoch + cycle * period
        left, right = center - duration / 2, center + duration / 2
        if a > right or b < left:
            continue
        # A nearby fitted transit must also contain a dimming sample from
        # the vetted event after deduplication, not just a relative BLS contrast.
        half = event["duration_bounds_days"][1] / 2
        start = np.searchsorted(time, max(left, a - half))
        end = np.searchsorted(time, min(right, b + half), side="right")
        if (flux[start:end] < 0).any():
            cycles.add(cycle)
    aliases = cadence_aliases(period, span, survey, band=setup[1] if setup else None, magnitude=magnitude,
                              lunar_limit=rule["ztf_lunar_alias_mag"]) if corrected else []
    diagnostic.update(period_days=period, duration_days=duration, transit_time_gaia=float(epoch / rate + origin),
                      power=peak, n_clean_cycles=len(cycles), model=model, cadence_aliases=aliases)
    if len(cycles) < recurrence:
        return stop("INSUFFICIENT_CYCLES", "the strongest periodic signal is not supported by enough distinct dimming cycles")

    seed = periodic_seed(source_id, survey, setup)
    rng = np.random.default_rng(seed)
    group_indices = [np.flatnonzero(segments == segment) for segment in np.unique(segments)]
    exceeded = 0
    permutations = periodic_permutation_count(rule, family_size)
    if corrected:
        wave_limit = max(1, _PERIODIC_NULL_WAVE_FLOATS // len(flux))
        active = []

        def flush_active():
            nonlocal exceeded
            if not active:
                return
            grid = (cached if cached is not None
                    else fractional_box_grid(time, periods, durations, noise, include_centers=False)
                    if fractional_box_grid is _FRACTIONAL_BOX_GRID else box_grid())
            exceeded += _fractional_box_exceeded(active, noise, grid, peak)
            active.clear()

        for _ in range(permutations):
            shuffled = np.empty_like(flux)
            for indices in group_indices:
                shuffled[indices] = rng.permutation(residuals[indices]) * noise[indices]
            # Evaluate sine_peak in exact permutation order so degenerate evolves identically.
            if sine_peak(shuffled)[0] >= peak:
                exceeded += 1
            else:
                active.append(shuffled)
                if len(active) >= wave_limit:
                    flush_active()
        flush_active()
    else:
        shuffled = np.empty_like(flux)
        for _ in range(permutations):
            for indices in group_indices:
                shuffled[indices] = rng.permutation(residuals[indices]) * noise[indices]
            # The null keeps the full grid maximum, without the observed cycle gate.
            exceeded += peak_fit(shuffled, stop_at=peak)[0] >= peak
    diagnostic.update(status="TESTED", false_alarm_probability=(1 + exceeded) / (1 + permutations),
                      permutations=permutations, permutation_seed=f"{seed:032x}")
    periodic_adjustment(diagnostic, 1, rule)
    return diagnostic


def any_time(windows, groups, rows, field, configured, rule, *, n_surveys=1, require_comparison=False,
             gaia_g_bounds_flux=True, shared_visit_baseline=False, search_periods=True):
    time, accepted = [], []
    for entries in groups.values():
        for _, points in entries:
            time.extend(t for t, _ in points)
            accepted.extend(t for t, row in points if row["quality_mask"])
    mag_states = {w.magnitude_status for w in windows or ()}
    footprint = UNKNOWN if windows is None else "IN_FOOTPRINT" if windows else NO_COVERAGE
    evidence = dict(footprint_status=footprint, total_epochs=len(rows), accepted_epochs=len(accepted),
                    first_observed_gaia=min(time, default=None), last_observed_gaia=max(time, default=None),
                    observed_span_days=max(time) - min(time) if time else None,
                    accepted_span_days=max(accepted) - min(accepted) if accepted else None,
                    target_magnitude_status=next(iter(mag_states)) if len(mag_states) == 1
                    else "MIXED" if mag_states else UNKNOWN,
                    min_detectable_diluted_depth=None, n_series_tested=0, n_series_in_family=0,
                    n_surveys_in_family=n_surveys, series=[])
    if not time and windows and any(w.partial_inventory for w in windows):
        return dict(evidence, outcome=INSUFFICIENT_SENSITIVITY, reason="delivered footprint but no timed epochs")
    if not time and windows is not None:
        return dict(evidence, outcome=NO_COVERAGE, reason="no delivered epochs in known survey inventory")
    if not configured or not time:
        return dict(evidence, outcome=INSUFFICIENT_DATA, reason="survey thresholds or inventory are unavailable")
    by_product = defaultdict(list)
    scoped_corrections = defaultdict(set)
    for window in windows or ():
        by_product[window.product].append(window)
        if window.photometry_id is not None:
            identity = (window.data_release, window.instrument_band, window.photometry_id)
            scoped_corrections[identity].add(bool(window.flux_deblended))
    stitched, normalized = defaultdict(list), defaultdict(list)
    magnitudes = defaultdict(list)
    checked, limits = set(), []
    for product, entries in groups.items():
        for key, points in entries:
            # Keep releases, bands, extraction, units and aperture geometry
            # separate. Stitch relative flux across fields/seasons only.
            extraction = [w for w in by_product[product] if w.applies_to(key[3])]
            corrections = {bool(w.flux_deblended) for w in extraction}
            if len(corrections) > 1:
                raise ValueError("Inconsistent flux correction for one archival series")
            corrected = corrections == {True}
            if (not any(w.photometry_id is not None or w.flux_deblended is not None for w in extraction)
                    and not any(row["quality_mask"] for _, row in points)):
                # Group rejected epochs with the same extraction in other fields
                # when its correction is consistent. Do not infer this for usable flux.
                corrected = scoped_corrections.get((key[0], key[2], key[3])) == {True}
            setup = (key[0], *key[2:], corrected)
            magnitudes[setup].extend(w.target_mag for w in extraction if w.target_mag is not None)
            segments = list(temporal_segments(points, extraction))
            pooled = None
            if shared_visit_baseline and extraction:
                base = baseline_points(segments)
                zero = magnitude_zero(base)
                comparison = max((w.comparison_scatter_fraction for w in extraction
                                  if not w.magnitude_excluded and w.comparison_scatter_fraction is not None),
                                 default=None)
                _, flux, error = measurements(base, mag_zero=zero)
                stats = baseline_stats(flux, error, comparison) if len(base) >= rule["min_baseline_points"] else None
                pooled = (zero, stats)
            shared_data = []
            for segment, covers in segments:
                block, verified, data = segment_search(segment, covers, key, field, rule,
                                                       require_comparison=require_comparison,
                                                       gaia_g_bounds_flux=gaia_g_bounds_flux,
                                                       shared_baseline=pooled if covers else None,
                                                       flux_deblended=corrected)
                stitched[setup].append(block)
                checked.update(verified)
                if data is not None:
                    (shared_data if pooled is not None and covers else normalized[setup]).append(data)
                limit = block.get("best_detectable_diluted_depth")
                if limit is not None:
                    limits.append(limit)
            if shared_data:
                # One permutation block per common zero point. Coverage and
                # feature checks above are still confined to individual visits.
                normalized[setup].append(tuple(np.concatenate(a) for a in zip(*shared_data, strict=True)))
    positive = suggestive = blends = False
    family_size = len(stitched) if rule["periodic_search"] and search_periods else 0
    evidence["n_series_in_family"] = family_size
    for setup, blocks in stitched.items():
        events = [event for block in blocks for event in block["features"]]
        dips = distinct_dips(events)
        positive |= bool(dips)
        suggestive |= any(event["status"] == INSUFFICIENT_DATA for event in events)
        blends |= any(event["status"] == BLENDED for event in events)
        # Preserve the core identity for ordinary flux. Corrected flux uses
        # a distinct stream only when the reduction is explicitly corrected.
        period = periodic(normalized[setup], dips, rule, source_id=rows[0]["source_id"],
                          survey=rows[0]["survey"], setup=setup if setup[6] else setup[:6],
                          family_size=family_size * n_surveys,
                          magnitude=float(np.median(magnitudes[setup])) if magnitudes[setup] else None
                          ) if search_periods else None
        if period and "false_alarm_probability" in period:
            evidence["n_series_tested"] += 1
            periodic_adjustment(period, family_size * n_surveys, rule)
        suggestive |= bool(period and period.get("statistically_significant"))
        evidence["series"].append(dict(data_release=setup[0], instrument_band=setup[1], photometry_id=setup[2],
                                       flux_unit=setup[3], aperture_radius_arcsec=setup[4], pixel_scale_arcsec=setup[5],
                                       flux_deblended=setup[6], segments=blocks,
                                       n_clean_dips=len(dips), recurrent=len(dips) >= rule["min_recurrent_dips"],
                                       periodic=period))
    evidence["min_detectable_diluted_depth"] = min(limits, default=None)
    if positive:
        return dict(evidence, outcome=DIPS_DETECTED, reason="survey dips with complete blend screens")
    if blends:
        return dict(evidence, outcome=BLENDED, reason="survey dip may be due to a Gaia neighbour")
    # Scoped or partial inventories may have alternative extractions.
    # Do not waive a check in a conventional inventory or join partial intervals.
    if not suggestive and windows and all(
        w in checked or ((w.photometry_id is not None or w.partial_inventory) and
                         any(c.start_gaia <= w.start_gaia and c.end_gaia >= w.end_gaia for c in checked))
        for w in windows
    ):
        return dict(evidence, outcome=NO_DIP_DETECTED, reason="no dip in documented sensitive survey windows")
    return dict(evidence, outcome=INSUFFICIENT_SENSITIVITY,
                reason="no resolved clean dip and survey-wide sensitivity is not established")


@dataclass(frozen=True)
class SurveySearch:
    windows: list | None
    groups: dict
    evidence: dict
    field: blend.Field | None
    gaia_g_bounds_flux: bool
    shared_visit_baseline: bool
    require_comparison: bool
    survey_name: str


def prepare_survey(windows, rows, field, rule, configured, *, n_surveys=1, require_comparison=False,
                   gaia_g_bounds_flux=True, shared_visit_baseline=False, survey_name=None, search_periods=True,
                   calibration=False):
    names = {row["survey"] for row in rows}
    if any(str(name).lower() in config.ARCHIVAL_DESCRIPTIVE_ONLY for name in (*names, survey_name)):
        raise ValueError("A descriptive-only survey cannot enter archival scoring")
    windows = None if windows is None else sorted(set(windows))
    if len(names) > 1 or survey_name is not None and names - {survey_name}:
        raise ValueError("An event trial must contain one survey")
    survey_name = next(iter(names), "") if survey_name is None else survey_name
    if calibration and (reason := config.ka_scope_reason(survey_name)) is not None:
        raise ValueError(f"KA/{survey_name.lower()} is NOT_RUN: {reason}")
    groups = defaultdict(list)
    for key, points in series(rows):
        groups[key[:3]].append((key, points))
    wide_windows, wide_groups, wide_rows = windows, groups, rows
    if survey_name.lower() == "ztf":
        require_comparison = True
        wide_windows = None if windows is None else [w for w in windows if s.positive(w.comparison_scatter_fraction)]
        by_product = defaultdict(list)
        for w in windows or ():
            by_product[w.product].append(w)
        wide_groups, wide_rows = defaultdict(list), []
        for product, entries in groups.items():
            for key, points in entries:
                scoped = [w for w in by_product[product] if w.applies_to(key[3])]
                kept = []
                for segment, covers in temporal_segments(points, scoped):
                    # Preserve magnitude vetoes even if an overlapping window has no floor.
                    kept.extend((t, row) for t, row in segment
                                if (covering := [w for w in covers if w.start_gaia <= t <= w.end_gaia])
                                and all(s.positive(w.comparison_scatter_fraction) for w in covering))
                if kept:
                    wide_groups[product].append((key, kept))
                    wide_rows.extend(row for _, row in kept)
    with np.errstate(over="ignore", invalid="ignore", divide="ignore", under="ignore"):
        wide = any_time(wide_windows, wide_groups, wide_rows, field, configured, rule, n_surveys=n_surveys,
                        require_comparison=require_comparison, gaia_g_bounds_flux=gaia_g_bounds_flux,
                        shared_visit_baseline=shared_visit_baseline, search_periods=search_periods)
    if survey_name.lower() == "ztf":
        missing = len(windows or ()) - len(wide_windows or ())
        unscored = (sum(row["quality_mask"] for entries in groups.values() for _, points in entries
                        for _, row in points) - sum(row["quality_mask"] for row in wide_rows))
        wide.update(comparison_floor_not_testable=missing, unscored_epochs=unscored)
        if windows:
            states = {w.magnitude_status for w in windows}
            wide["target_magnitude_status"] = next(iter(states)) if len(states) == 1 else "MIXED"
        if missing or unscored:
            if windows:
                wide["footprint_status"] = "IN_FOOTPRINT"
            if wide["outcome"] not in (DIPS_DETECTED, BLENDED):
                wide.update(outcome=config.NOT_TESTABLE, reason=KA_NO_FLOOR)
    return SurveySearch(windows, groups, wide, field, gaia_g_bounds_flux, shared_visit_baseline, require_comparison,
                        survey_name)


def evaluate(target, windows, rows, field, *, policy=None):
    """Evaluate normalized rows, using generic defaults unless an adapter policy is supplied."""
    surveys = {row["survey"] for row in rows}
    if any(survey.lower() in config.ARCHIVAL_DESCRIPTIVE_ONLY for survey in surveys):
        raise ValueError("A descriptive-only survey cannot enter archival scoring")
    rule = config.ARCHIVAL_RULE
    configured = validate_rule(rule)
    if rule["status"] == CALIBRATION_ONLY:
        configured = False
    elif rule["status"] == OWNER_APPROVED:
        for survey in surveys:
            require_approved(rule, survey)
    if policy is not None:
        survey = prepare_survey(windows, rows, field, rule, configured,
                                require_comparison=policy.require_comparison,
                                gaia_g_bounds_flux=policy.gaia_g_bounds_flux,
                                shared_visit_baseline=policy.shared_visit_baseline)
        allowance = policy.timing_uncertainty_seconds
        return evaluate_event(target, survey, rule, configured,
                              same_time=policy.same_time and allowance is not None,
                              timing_allowance=0.0 if allowance is None else allowance / 86400)
    survey = prepare_survey(windows, rows, field, rule, configured)
    return evaluate_event(target, survey, rule, configured)


def ka_report(survey, cases, *, overrides=None):
    """Score staged, truth-labelled non-candidate cases under a KA-only rule.

    The caller supplies eligible injected dips and shuffled-time nulls. A case
    contains 'injected', 'target', normalized 'rows', 'windows', 'field' and
    optionally a 'policy' override. Otherwise use the production survey policy.
    """
    if (reason := config.ka_scope_reason(survey)) is not None:
        raise ValueError(f"KA/{survey.lower()} is NOT_RUN: {reason}")
    if survey.lower() in config.ARCHIVAL_DESCRIPTIVE_ONLY:
        raise ValueError("A descriptive-only survey cannot enter archival scoring")
    overrides = {} if overrides is None else dict(overrides)
    if set(overrides) & {"status", "version", "approval_reference", "ka_passes"}:
        raise ValueError("KA may vary thresholds, not approval")
    rule = dict(config.ARCHIVAL_RULE, **overrides)
    rule.update(status=CALIBRATION_ONLY, approval_reference=None, ka_passes={})
    validate_rule(rule)
    if not adaptive(rule):
        raise ValueError("KA requires the per-filter depth rule")
    tracks = {"contemporaneous": ([0, 0], [0, 0]), "any_time": ([0, 0], [0, 0])}
    historical = survey.lower() in KA_ANY_TIME_ONLY_SURVEYS
    required = "any_time" if historical else "contemporaneous"
    floor_not_testable = floorless_cases = wide_floor_not_testable = 0
    # missing_g includes a missing GaiaSource cone as well as a null or non-finite target G.
    exclusions = dict(excluded_by_design_range=0, missing_g=0)

    def count(track, truth, detected):
        totals, hits = tracks[track]
        totals[truth] += 1
        hits[truth] += detected

    for case in cases:
        truth = case["injected"]
        rows = s.light_curve(case["rows"]).to_pylist()
        if type(truth) is not bool or any(r["survey"] != survey for r in rows):
            raise ValueError("KA cases need boolean injection truth and must belong to one survey")
        field = case.get("field")
        magnitude = field.target.get("phot_g_mean_mag") if field is not None else None
        if (exclusion := g_exclusion_reason(magnitude)) is not None:
            exclusions[exclusion] += 1
            continue
        if field.target["source_id"] != case["target"].source_id:
            raise ValueError("GaiaSource cone not centered on the archival target")
        policy = case.get("policy")
        if policy is None:
            policy = survey_policy(survey)
        context = prepare_survey(case["windows"], rows, case["field"], rule, True, survey_name=survey,
                                 require_comparison=policy.require_comparison,
                                 gaia_g_bounds_flux=policy.gaia_g_bounds_flux,
                                 shared_visit_baseline=policy.shared_visit_baseline, calibration=True)
        count("any_time", truth, context.evidence["outcome"] == DIPS_DETECTED)
        wide_floor_not_testable += context.evidence.get("comparison_floor_not_testable", 0)
        timing = policy.timing_uncertainty_seconds
        if not historical and policy.same_time and timing is not None:
            result = evaluate_event(case["target"], context, rule, True, calibration=True,
                                    timing_allowance=timing / 86400)
            floor_not_testable += result.get("comparison_floor_not_testable", 0)
            floorless_cases += int(result.get("comparison_floor_unavailable", False))
            count("contemporaneous", truth, result["outcome"] == KA_MATCH)

    def rates(totals, hits):
        return {name: dict(hits=hit, total=total, rate=hit / total if total else None, wilson_95=wilson(hit, total))
                for name, hit, total in zip(("false_match", "recovery"), hits, totals, strict=True)}

    statistics = {track: rates(*counts) for track, counts in tracks.items()}
    return stamp_g_edges(dict(calibration="KA", survey=survey, settings_sha256=settings_digest(rule),
                required_track=required, comparison_floor_not_testable=floor_not_testable,
                comparison_floor_not_testable_cases=floorless_cases,
                any_time_comparison_floor_not_testable=wide_floor_not_testable,
                **exclusions, **statistics, **statistics[required]))


def event_half_width(target, rule, configured):
    """Half-width of the core's contemporaneous trial domain in Gaia days."""
    if not configured:
        return 0
    if target.duration_days is None:
        if not adaptive(rule) or target.duration_bounds is None:
            return rule["fallback_half_width_days"] / (TDB_RATE if adaptive(rule) else 1)
    duration = target.duration_bounds[1]
    return (duration * rule["duration_ratio_band"][1] / 2 + rule["time_tolerance_days"]) / (
        TDB_RATE if adaptive(rule) else 1)


def evaluate_event(target, survey, rule, configured, *, same_time=True, timing_allowance=0.0,
                   require_comparison=None, calibration=False):
    """Score one Gaia event using the shared per-star survey evidence."""
    verdict = _evaluate_event(target, survey, rule, configured, same_time=same_time,
                              timing_allowance=timing_allowance, require_comparison=require_comparison,
                              calibration=calibration)
    slug = survey.survey_name.lower()
    active_receipt = rule["ka_passes"][slug] if rule["status"] == OWNER_APPROVED and ka_passed(rule, slug) else None
    if not allows_not_calibrated("KA", Calibration(ka=active_receipt)):
        return verdict
    # Owner decision Q1, 2026-12-07, chosen after seeing candidate data.
    magnitude = survey.field.target.get("phot_g_mean_mag") if survey.field is not None else None
    outside = design_range_outcome(magnitude)
    if outside is None:
        return verdict
    status, reason, bounds = outside

    def restricted(evidence):
        return dict(evidence, outcome=status, reason=reason, unrestricted_outcome=evidence["outcome"],
                    unrestricted_reason=evidence["reason"], **bounds)

    return dict(restricted(verdict), match_blocked_by_rule=True, survey_search=restricted(verdict["survey_search"]))


def _evaluate_event(target, survey, rule, configured, *, same_time, timing_allowance,
                    require_comparison, calibration):
    survey_name = survey.survey_name
    if survey_name.lower() in config.ARCHIVAL_DESCRIPTIVE_ONLY:
        raise ValueError("A descriptive-only survey cannot enter archival scoring")
    if calibration and (reason := config.ka_scope_reason(survey_name)) is not None:
        raise ValueError(f"KA/{survey_name.lower()} is NOT_RUN: {reason}")
    windows, groups, field = survey.windows, survey.groups, survey.field
    if require_comparison is None:
        require_comparison = survey.require_comparison
    if not s.finite(timing_allowance) or timing_allowance < 0:
        raise ValueError("Invalid contemporaneous clock allowance")
    if field is not None and field.target["source_id"] != target.source_id:
        raise ValueError("GaiaSource cone not centered on the archival target")
    result = dict(coverage_status=UNKNOWN, outcome=INSUFFICIENT_DATA,
                  match_blocked_by_rule=rule["status"] != OWNER_APPROVED or not ka_passed(rule, survey_name.lower()),
                  reason=None, selected=None, trials=[], survey_search=survey.evidence)
    if not windows:
        if survey_name.lower() == "ztf" and groups:
            return dict(result, outcome=config.NOT_TESTABLE, reason=KA_NO_FLOOR,
                        comparison_floor_unavailable=True, comparison_floor_not_testable=len(groups))
    if windows is None:
        return dict(result, reason="survey coverage inventory unavailable")
    if not windows:
        return dict(result, coverage_status=NOT_COVERED, outcome=NO_COVERAGE, reason="checked empty survey footprint")
    if not target.marked_times_gaia:
        return dict(result, reason="no marked Gaia transits")
    if not same_time:
        return dict(result, coverage_status=NOT_COVERED, outcome=NO_COVERAGE,
                    reason="survey adapter disables contemporaneous trials")
    half_width = event_half_width(target, rule, configured) + (timing_allowance if configured else 0.0)
    pairs = [(window, mark) for window in windows for mark in target.marked_times_gaia
             if window.contemporaneous is not False
             and window.start_gaia - half_width <= mark <= window.end_gaia + half_width]
    if survey_name.lower() == "ztf":
        missing = {w for w, _ in pairs if not s.positive(w.comparison_scatter_fraction)}
        # Also catch an extraction delivered without a corresponding coverage row.
        # An explicitly non-contemporaneous window is not a missing comparison.
        openings = defaultdict(list)
        for w in windows:
            openings[w.product].append(w)
        unlisted = {(product, key[3]) for product, entries in groups.items() for key, points in entries
                    if not any(w.applies_to(key[3]) for w in openings[product])
                    and any(row["quality_mask"] and any(abs(t - mark) <= half_width
                                                       for mark in target.marked_times_gaia) for t, row in points)}
        if missing or unlisted:
            return dict(result, coverage_status=COVERED_EVENT_TIME, outcome=config.NOT_TESTABLE, reason=KA_NO_FLOOR,
                        comparison_floor_unavailable=True, comparison_floor_not_testable=len(missing) + len(unlisted))
    if not pairs:
        if any(w.partial_inventory for w in windows):
            return dict(result, reason="no eligible event window in a partial survey inventory")
        if configured:
            return dict(result, coverage_status=NOT_COVERED, outcome=NOT_COVERED,
                        reason="no nominal survey window overlaps a marked event window")
        return dict(result, reason="no marked time in nominal footprint and event window undefined")
    result["coverage_status"] = COVERED_EVENT_TIME
    if survey_name.lower() == "ztf":
        require_comparison = True
        windows = [window for window in windows if s.positive(window.comparison_scatter_fraction)]
    if not configured or target.depth is None or target.sign is None:
        return dict(result, reason="rule thresholds or measured Gaia event inputs are unset")
    by_product, pooled = defaultdict(list), {}
    if survey.shared_visit_baseline:
        for w in windows:
            by_product[w.product].append(w)

    def outside_events(time):
        baseline = np.ones(len(time), dtype=bool)
        for other in target.marked_times_gaia:
            baseline &= np.abs(time - other) > half_width
        return baseline

    for window, mark in pairs:
        for key, points in groups.get(window.product, ()):
            if not window.applies_to(key[3]):
                continue
            in_window = [(t, r) for t, r in points if window.start_gaia <= t <= window.end_gaia]
            with np.errstate(over="ignore", invalid="ignore", divide="ignore", under="ignore"):
                zero = None
                if survey.shared_visit_baseline:
                    if key not in pooled:
                        extraction = [w for w in by_product[window.product] if w.applies_to(key[3])]
                        base = baseline_points(temporal_segments(points, extraction))
                        zero = magnitude_zero(base)
                        arrays = measurements(base, mag_zero=zero)
                        outside = outside_events(arrays[0])
                        pooled[key] = (zero, tuple(array[outside] for array in arrays))
                    zero, baseline = pooled[key]
                time, flux, error = measurements(in_window, mag_zero=zero)
                if not (np.isfinite(flux).all() and np.isfinite(error).all() and (error > 0).all()):
                    continue
                if not survey.shared_visit_baseline:
                    outside = outside_events(time)
                    baseline = time[outside], flux[outside], error[outside]
                trial = fit(target, mark, time, flux, error, baseline, half_width, key, window, field, rule,
                            timing_allowance=timing_allowance, gaia_g_bounds_flux=survey.gaia_g_bounds_flux,
                            require_comparison=require_comparison, survey=survey_name, calibration=calibration)
                result["trials"].append(dict(trial, data_release=key[0], field_id=key[1], instrument_band=key[2],
                                             photometry_id=key[3], flux_unit=key[4], aperture_radius_arcsec=key[5],
                                             pixel_scale_arcsec=key[6], window_start_gaia=window.start_gaia,
                                             window_end_gaia=window.end_gaia, n_rows=len(in_window)))
    if not result["trials"]:
        return dict(result, outcome=INSUFFICIENT_SENSITIVITY, reason="no usable photometry for an overlapping window")

    chosen = max(range(len(result["trials"])), key=lambda i: priority(result["trials"][i]))
    trial = result["trials"][chosen]
    return dict(result, selected=chosen, outcome=trial["outcome"], reason=trial["reason"])
