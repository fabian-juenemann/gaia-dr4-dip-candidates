"""DR24 light curves, conservative sensitivity diagnostics, and core trial evidence."""

from collections import Counter, defaultdict
from dataclasses import dataclass
import math
from numbers import Integral

from astropy import units as u
from astropy.coordinates import EarthLocation, SkyCoord
import numpy as np
import pyarrow as pa

from .. import blend, match, schema as s
from .base import Window

SURVEY, RELEASE = "ZTF", "DR24"
PHOTOMETRY_ID = "dr24_psf"
BANDS = {1: "g", 2: "r", 3: "i"}
PSF = {"g": 2.1, "r": 2.0, "i": 2.1}  # Effective diagnostic radius = one nominal FWHM.
FAINT = {"g": 20.8, "r": 20.6, "i": 19.9}
SATURATION = 13.2
PIXEL_SCALE = 1.01
MATCH_RADIUS = 2.0
MATCH_EPOCH = 2021.75  # Approximate central reference epoch, not the epoch of an individual seed.
RELEASE_EPOCHS = (2018.2, 2025.9)
NEAR_NEIGHBOUR = "Gaia neighbour within the ZTF association radius"
BAD_CATFLAGS = 0x8000
CCD06_DRIFT_START_MJD = 58779
HMJD_ALLOWANCE_SECONDS = 60.0
PALOMAR = EarthLocation.from_geodetic(-116.8589 * u.deg, 33.3573194444444 * u.deg, 1700 * u.m)
NATIVE = pa.schema([*s.LIGHT_CURVE, *s.fields(
    (("hmjd", s.F), ("time_gaia", s.F), ("objectid", s.I), ("fieldid", s.I), ("rcid", s.I),
     ("objra", s.F), ("objdec", s.F)))])


def magnitude_status(mag, bright, faint):
    if s.finite(mag):
        if bright is not None and mag <= bright:
            return "BRIGHTER_THAN_LIMIT"
        if faint is not None and mag >= faint:
            return "FAINTER_THAN_LIMIT"
        if bright is not None and faint is not None:
            return "IN_RANGE"
    return "UNKNOWN"


class CoverageWindow(Window):
    """ZTF's nominal bright and faint limits are both unsafe at equality."""

    @property
    def magnitude_status(self):
        if self.saturated:
            return "SATURATED"
        return magnitude_status(self.target_mag, self.bright_limit_mag, self.faint_limit_mag)


def bjd_from_hmjd(hmjd, sky, site=PALOMAR):
    """Convert DR24 times using the working, unverified native UTC convention."""
    return s.coordinate_bjd_tdb(hmjd, "HMJD(UTC)", 0, target=sky, location=site)


def integral(value, lo, hi):
    return not isinstance(value, bool) and isinstance(value, Integral) and lo <= value <= hi


def object_position(row):
    """Return a usable sky position, preserving the original values in the native row."""
    ra, dec = row["objra"], row["objdec"]
    # Float32 rounding at the RA wrap can produce exactly 360 degrees.
    ra = 0.0 if ra == 360.0 else ra
    return (ra, dec) if s.position(ra, dec) else None


def object_key(row):
    if not (integral(row["objectid"], 1, 2**63 - 1) and integral(row["fieldid"], 1, 2**15 - 1)
            and integral(row["rcid"], 0, 63) and integral(row["filterid"], 1, 3)
            and object_position(row) is not None):
        raise ValueError("Invalid ZTF object identifier, field, quadrant, filter or position")
    band = BANDS[row["filterid"]]
    return f'{row["fieldid"]}:{row["rcid"]}', band, str(row["objectid"])


def epochs(row, *, strict_catflags=True, bad_nights=()):
    lc = row["lightcurve"]
    if not isinstance(lc, dict):
        raise ValueError("Missing ZTF epoch arrays")
    chi = lc.get("chi")
    native_mjd = lc.get("mjd", lc["hmjd"])
    chi_values = [None] * len(lc["hmjd"]) if chi is None else chi
    raw = zip(*(lc[name] for name in ("hmjd", "mag", "magerr", "catflags")), native_mjd, chi_values, strict=True)
    result = []
    for hmjd, mag, error, flags, mjd, seeing_chi in raw:
        if not (s.finite(hmjd) and s.finite(mjd)) or not integral(flags, 0, 2**16 - 1):
            raise ValueError("Invalid native ZTF epoch time or catflags")
        # Negative errors signal a failed fit. Retain the native quality field.
        quality = flags == 0 if strict_catflags else flags < BAD_CATFLAGS
        drift = row.get("rcid") in range(20, 24) and mjd >= CCD06_DRIFT_START_MJD
        good = (quality and s.finite(mag) and s.positive(error) and not drift and math.floor(mjd) not in bad_nights
                and (chi is None or s.finite(seeing_chi) and seeing_chi <= 4))
        result.append((hmjd, mag, error, flags, good))
    # Quantized HMJD is not an exposure ID. Do not select one of several
    # otherwise acceptable measurements with the same native timestamp.
    counts = Counter(t for t, _, _, _, good in result if good)
    return [(t, m, e, f, good and counts[t] == 1) for t, m, e, f, good in result]


def normalize(target_id, row, origin, *, strict_catflags=True, bad_nights=()):
    field, band, _ = object_key(row)
    values = epochs(row, strict_catflags=strict_catflags, bad_nights=bad_nights)
    if not values:
        return pa.Table.from_pylist([], schema=NATIVE)
    ra, dec = object_position(row)
    coord = SkyCoord(ra * u.deg, dec * u.deg, frame="icrs")
    bjd = bjd_from_hmjd([p[0] for p in values], coord)
    gaia = s.gaia_time(bjd.jd2, "BJD(TDB)", bjd.jd1)
    base = dict(source_id=s.source_id(target_id), survey=SURVEY, data_release=RELEASE,
                field_id=field, instrument_band=band, photometry_id=PHOTOMETRY_ID, time_scale="BJD(TDB)",
                # Use the survey FWHM for a diagnostic screen, not as a measured aperture.
                pixel_scale_arcsec=PIXEL_SCALE, aperture_radius_arcsec=PSF[band],
                **{name: row[name] for name in ("objectid", "fieldid", "rcid", "objra", "objdec")},
                **origin)
    rows = [dict(base, hmjd=t, time=float(d2), time_offset_jd=float(d1), time_gaia=float(tg),
                 mag=m, error=e,
                 flags=f, quality_mask=q)
            for (t, m, e, f, q), d1, d2, tg in zip(values, bjd.jd1, bjd.jd2, gaia, strict=True)]
    table = pa.Table.from_pylist(rows, schema=NATIVE)
    s.validate_light_curve(table.select(s.LIGHT_CURVE.names))
    return table


def snapshot_photometry(table, context):
    """Translate legacy object-ID curve labels in memory without restaging pinned files."""
    identifiers = set(table["photometry_id"].unique().to_pylist())
    if not identifiers or identifiers == {PHOTOMETRY_ID}:
        return table, context
    fields = ("source_id", "field_id", "instrument_band", "photometry_id")
    products = defaultdict(dict)
    for row in table.select(fields).group_by(fields).aggregate([]).to_pylist():
        sid, oid = str(row["source_id"]), row["photometry_id"]
        product = {name: row[name] for name in ("field_id", "instrument_band")}
        if oid in products[sid]:
            raise ValueError("Legacy ZTF object ID has multiple field/band identities")
        if product in products[sid].values():
            raise ValueError("Multiple legacy ZTF object IDs share a field and band")
        products[sid][oid] = product
    scoring_context = dict(context)
    for sid, source_products in products.items():
        source = context[sid]
        if source_products.keys() != {item["objectid"] for item in source["series"]}:
            raise ValueError("Legacy ZTF object IDs do not match the association context")
        scoring_context[sid] = dict(source, series=[dict(item, **source_products[item["objectid"]])
                                                    for item in source["series"]])
    index = table.schema.get_field_index("photometry_id")
    normalized = table.set_column(index, table.schema.field(index),
                                  pa.repeat(pa.scalar(PHOTOMETRY_ID, type=s.S), table.num_rows))
    return normalized, scoring_context


def scatter(values):
    if len(values) < 3:
        return None
    v = np.asarray(values)
    return float(1.4826 * np.median(np.abs(v - np.median(v))))


def photometry_summary(row, *, bad_nights=()):
    """Return magnitude and scatter from the released epochs only."""
    clean = [(m, e) for _, m, e, _, good in epochs(row, bad_nights=bad_nights) if good]
    if len(clean) < 3:
        return None
    mags, errs = np.asarray(clean).T
    sigma = scatter(mags)
    mean = np.average(mags, weights=(errs.min() / errs)**2)
    chi2 = float(np.sum(((mags - mean) / errs)**2) / (len(clean) - 1))
    # Operational comparison pool, not labels of astrophysical non-variability.
    quiet = len(clean) >= 20 and chi2 <= 1.5 and sigma <= 1.5 * float(np.median(errs))
    return float(np.median(mags)), sigma, quiet


def mag_bin(mag):
    return math.floor(mag * 2) / 2


class Controls:
    def __init__(self, *, bad_nights=()):
        self.binned = defaultdict(lambda: defaultdict(list))
        self.pilot_bins = defaultdict(list)
        self.bad_nights = bad_nights

    def add(self, cell, row, *, pilot=False):
        field, band, _ = object_key(row)
        summary = photometry_summary(row, bad_nights=self.bad_nights)
        if summary is None:
            return
        mag, sigma, quiet = summary
        if pilot:
            self.pilot_bins[cell, band, mag_bin(mag)].append((sigma, quiet))
        elif quiet:
            self.binned[cell][field, band, mag_bin(mag)].append((mag, sigma))

    def prune(self, cell, products):
        bins = self.binned.get(cell, {})
        for key in list(bins):
            if key[:2] not in products:
                del bins[key]
        if not bins:
            self.binned.pop(cell, None)

    def compare(self, cell, field, band, mag):
        if mag is None:
            return dict(comparison_count=0, comparison_median_scatter_mag=None)
        bins = self.binned.get(cell, {})
        samples = [sigma for delta in (-0.5, 0, 0.5)
                   for m, sigma in bins.get((field, band, mag_bin(mag) + delta), ()) if abs(m - mag) <= 0.5]
        return dict(comparison_count=len(samples),
                    comparison_median_scatter_mag=float(np.median(samples)) if samples else None)

    def pilot(self, cell):
        result = []
        for (c, band, mag), samples in sorted(self.pilot_bins.items()):
            if c != cell:
                continue
            quiet = [sigma for sigma, flag in samples if flag]
            result.append(dict(band=band, mag_lo=mag, mag_hi=mag + 0.5, n=len(samples), n_quiet=len(quiet),
                               median_scatter_mag=float(np.median([sigma for sigma, _ in samples])),
                               median_quiet_scatter_mag=float(np.median(quiet)) if quiet else None))
        return result


MIN_COMPARISON_SERIES = 5


NO_BAD_NIGHTS = "NO_MASK"
COMPARISON_RULE = "production-quiet-primary-ztf-screened-v3"
COMPARISON_INPUTS = {"comparison_crosswalk_sha256", "bad_nights_sha256", "candidates_sha256", "campaign_sha256",
                     "pool_sha256"}


def bad_night_mask(record):
    nights = record.get("excluded_mjd_nights") if isinstance(record, dict) else None
    if (not isinstance(nights, list) or not s.text(record.get("source"))
            or not all(type(night) is int and night > 0 for night in nights)
            or len(set(nights)) != len(nights)):
        raise ValueError("Invalid staged ZTF bad-night inventory")
    return frozenset(nights)


def validate_comparison_inputs(record, *, allow_missing=False):
    from cat1.calibration.plan import SHA256

    if not isinstance(record, dict) or set(record) != COMPARISON_INPUTS | {"rule", "excluded_object_count"}:
        raise ValueError("Missing or invalid ZTF comparison pool and quality mask pins")
    for key in COMPARISON_INPUTS:
        value = record[key]
        if ((key == "bad_nights_sha256" and value == NO_BAD_NIGHTS)
                or (key == "comparison_crosswalk_sha256" and value is None and allow_missing)
                or (isinstance(value, str) and SHA256.fullmatch(value))):
            continue
        raise ValueError("Invalid ZTF comparison pool or quality mask checksum")
    if (record["rule"] != COMPARISON_RULE or type(record["excluded_object_count"]) is not int
            or record["excluded_object_count"] < 0
            or (record["comparison_crosswalk_sha256"] is None and record["excluded_object_count"] != 0)):
        raise ValueError("Invalid ZTF comparison rule or excluded count")
    return record


def require_comparison_inputs(rule, actual):
    expected = rule["ka_passes"].get("ztf", {}).get("comparison_inputs")
    if validate_comparison_inputs(actual) != validate_comparison_inputs(expected):
        raise ValueError("Production ZTF comparison pool or bad-nights pin differs from KA")


def comparison_candidate(*, primary, matched, screen, objectid, exclusions):
    """Keep screened primary peers disjoint from target or control geometry in both tracks."""
    if not primary or objectid not in screen:
        return False
    if len(matched):
        exclusions["geometry_conflict"] += 1
        return False
    return True


def coverage_times(curve):
    """Use the same window bounds before scoring in production and KA."""
    time = curve["time_gaia"]
    return time.filter(curve["quality_mask"]).to_pylist() or time.to_pylist()


def coverage_row(source_id, field_id, band, start, end, target_mag, comparison_scatter_fraction):
    """Share the preregistered magnitude vetoes and detection-only coverage inventory."""
    return dict(source_id=source_id, data_release=RELEASE, field_id=field_id, instrument_band=band,
                start_gaia=start, end_gaia=end, target_mag=target_mag,
                comparison_scatter_fraction=comparison_scatter_fraction,
                bright_limit_mag=SATURATION, faint_limit_mag=FAINT[band], photometry_id=PHOTOMETRY_ID,
                magnitude_limits_are_proxies=False, partial_inventory=True)


def comparison_fraction(comparison):
    sigma = comparison["comparison_median_scatter_mag"]
    return (-math.expm1(-0.4 * math.log(10) * sigma)
            if comparison["comparison_count"] >= MIN_COMPARISON_SERIES and s.positive(sigma) else None)


def comparison_floor(comparison, mag, *, screened):
    """Explain why a production-style comparison pool cannot provide a KA floor."""
    fraction = comparison_fraction(comparison)
    if not screened:
        reason = "No pinned ZTF comparison crosswalk for this run."
    elif mag is None:
        reason = "No usable target magnitude for comparison matching."
    elif comparison["comparison_count"] < MIN_COMPARISON_SERIES:
        reason = f"Fewer than {MIN_COMPARISON_SERIES} eligible quiet ZTF comparison series."
    elif fraction is None:
        reason = "The median comparison scatter is not positive and finite."
    else:
        reason = None
    return dict(comparison_scatter_fraction=fraction if reason is None else None,
                comparison_count=comparison["comparison_count"],
                comparison_floor_status="AVAILABLE" if reason is None else "NOT_TESTABLE",
                comparison_floor_reason=reason)


def coords(xyz):
    x, y, z = xyz
    return math.degrees(math.atan2(y, x)) % 360, math.degrees(math.atan2(z, math.hypot(x, y)))


def distance_arcsec(a, b):
    return math.degrees(math.atan2(np.linalg.norm(np.cross(a, b)), a @ b)) * 3600


def strongest_box(time, flux, duration, min_points):
    """Uncalibrated any-time dimming summary, including empty-window limitations."""
    if not len(time) or duration is None or not np.isfinite(flux).all():
        return None
    centers = np.sort(np.r_[time, (time[:-1] + time[1:]) / 2])
    lower = np.searchsorted(time, centers - duration / 2)
    upper = np.searchsorted(time, centers + duration / 2, side="right")
    count = upper - lower
    keep = (count >= min_points) & (count < len(time))
    if not keep.any() or np.median(flux) <= 0:
        return None
    sums = np.r_[0.0, np.cumsum(flux)]
    best = int(np.argmin((sums[upper[keep]] - sums[lower[keep]]) / count[keep]))
    i = np.flatnonzero(keep)[best]
    ratio = (sums[upper[i]] - sums[lower[i]]) / count[i] / np.median(flux)
    if not s.finite(ratio):
        return None
    return dict(center_gaia=float(centers[i]), n_points=int(count[i]), n_windows_tested=int(keep.sum()),
                duration_days=duration, fractional_depth=float(1 - ratio))


@dataclass(frozen=True)
class Position:
    source_id: int
    ra: float
    dec: float
    neighbours: tuple
    uncertain: bool = False
    uncertainty_reasons: tuple[str, ...] = ()

    @classmethod
    def from_field(cls, target, field):
        if field is None:
            return cls(target.source_id, target.ra, target.dec, (), True, ("missing GaiaSource cone",))
        center, moved = blend.direction(field.target, MATCH_EPOCH)
        if center is None:
            return cls(target.source_id, target.ra, target.dec, (), True, ("invalid GaiaSource reference position",))
        reasons = []
        if not moved:
            reasons.append("missing target proper motion")
        static, _ = blend.direction(field.target, field.target["ref_epoch"])
        if (not s.positive(field.radius_arcsec)
                or distance_arcsec(center, static) + 2 * MATCH_RADIUS > field.radius_arcsec):
            reasons.append("incomplete GaiaSource cone for ZTF association")
        for epoch in RELEASE_EPOCHS:
            other, _ = blend.direction(field.target, epoch)
            if distance_arcsec(center, other) > MATCH_RADIUS / 2:
                reasons.append("target position changes substantially across the ZTF release")
                break
        neighbours = [blend.direction(n, MATCH_EPOCH)[0] for n in field.neighbours]
        if any(n is None for n in neighbours):
            reasons.append("invalid GaiaSource neighbour position")
        return cls(target.source_id, *coords(center), tuple(n for n in neighbours if n is not None),
                   bool(reasons), tuple(reasons))


def association_problem(product, *, allow_neighbour=False):
    if not product.get("association_uncertain"):
        return None
    reasons = product.get("association_reasons") or ["uncertain positional counterpart"]
    if allow_neighbour:
        reasons = [reason for reason in reasons if reason != NEAR_NEIGHBOUR]
    return "unresolved ZTF association: " + ". ".join(reasons) if reasons else None


def negative_window_problem(band, window, product, good, rule):
    comp = product.get("comparison_median_scatter_mag")
    if product.get("comparison_count", 0) < MIN_COMPARISON_SERIES or not s.positive(comp):
        return "need a positive comparison floor from at least five quiet series"
    mags = [mag for t, mag in good if window["start_gaia"] <= t <= window["end_gaia"]]
    sigma = scatter(mags)
    if not s.finite(sigma):
        return "target magnitude scatter is unavailable"
    mag = float(np.median(mags))
    if magnitude_status(mag, SATURATION, FAINT[band]) != "IN_RANGE":
        return "baseline magnitude is outside the usable ZTF range"
    depth = window["expected_diluted_depth"]
    if not s.positive(depth) or depth >= 1:
        return "expected diluted depth is unusable"
    dimming = -2.5 / math.log(10) * math.log1p(-depth)
    if mag + dimming >= FAINT[band]:
        return "expected dip bottom reaches the ZTF faint limit"
    noise = max(sigma, comp)
    if not s.positive(noise):
        return "target and comparison magnitude scatter are zero"
    if dimming < rule["min_depth_significance"] * noise:
        return "expected dip is too small relative to target or comparison scatter"
    return None


def gate_survey(verdict, products, good_by_product, rule):
    """Apply ZTF attribution and sensitivity without changing cached core evidence."""
    survey = verdict.get("survey_search")
    if survey is None or survey["outcome"] not in (match.DIPS_DETECTED, match.BLENDED, match.NO_DIP_DETECTED):
        return
    outcome = survey["outcome"]
    feature_status = {match.DIPS_DETECTED: "DIP", match.BLENDED: match.BLENDED}.get(outcome)
    problems = []
    checked = eligible_blend = False
    for series in survey["series"]:
        band = series["instrument_band"]
        for segment in series["segments"]:
            field_id = segment["field_id"]
            key = field_id, band
            problem = association_problem(products[key], allow_neighbour=outcome == match.BLENDED)
            if feature_status:
                # The stitched series count cannot identify the field that supplied the dip.
                statuses = {event["status"] for event in segment["features"]}
                if (outcome == match.DIPS_DETECTED and match.BLENDED in statuses
                        and association_problem(products[key], allow_neighbour=True) is None):
                    eligible_blend = True
                if feature_status not in statuses:
                    continue
                if problem is None:
                    return
            else:
                windows = [window for window in segment["windows"] if window["complete_sensitivity"]]
                if not windows:
                    continue
                checked = True
                if problem is None:
                    problem = next((why for window in windows
                                    if (why := negative_window_problem(band, window, products[key],
                                                                       good_by_product[key], rule))), None)
            if problem is not None:
                problems.append(f"ZTF {field_id} {band}: {problem}")
    if eligible_blend:
        verdict["survey_search"] = dict(survey, outcome=match.BLENDED,
                                        reason="survey dip may be due to a Gaia neighbour")
        return
    if feature_status or problems or not checked:
        reason = "; ".join(dict.fromkeys(problems)) or "no eligible ZTF survey evidence"
        verdict["survey_search"] = dict(survey, outcome=match.INSUFFICIENT_SENSITIVITY, reason=reason)


def evidence(target, rows, info, field, rule, verdict):
    """Band and series evidence even when Gaia marks miss the survey observing window."""
    configured = match.validate_rule(rule)
    half_width = match.event_half_width(target, rule, configured)
    event_half_width = half_width if configured else 1.0  # Descriptive fallback, never a sensitivity gate.
    guard = max(1.0, half_width)

    def counts(time, width):
        return [int((np.abs(time - mark) <= width).sum()) for mark in target.marked_times_gaia]

    product_info = {(item["field_id"], item["instrument_band"]): item for item in info.get("series", ())}
    setup_fields = ("data_release", "instrument_band", "photometry_id", "flux_unit",
                    "aperture_radius_arcsec", "pixel_scale_arcsec")
    survey_periods = {tuple(item[name] for name in setup_fields): item["periodic"]
                      for item in verdict.get("survey_search", {}).get("series", ())}
    out = {band: dict(inside_footprint="unknown", n_good_epochs=0, good_time_span_days=None,
                      epochs_within_one_day=[], epochs_within_event_window=[],
                      series=[], status="NO_COVERAGE", association_flags=info.get("flags", {}).get(band, []),
                      magnitude_limit_flags=["unknown"], target_scatter_mag=None,
                      comparison_median_scatter_mag=None)
           for band in BANDS.values()}
    eligible = set()
    band_time = defaultdict(list)
    good_by_product = {}
    for key, points in match.series(rows):
        release, field_id, band, *setup = key
        product_key = field_id, band
        product = product_info[product_key]
        with np.errstate(over="ignore", invalid="ignore", divide="ignore", under="ignore"):
            time, flux, error = match.measurements(points)
            usable = np.isfinite(flux).all() and np.isfinite(error).all() and (error > 0).all()
            box = (strongest_box(time, flux, target.duration_days, rule["min_in_event_points"] if configured else 1)
                   if usable else None)
        band_time[band].extend(time)
        out[band]["inside_footprint"] = "yes"  # Actual detections, not a chip/epoch exposure census.
        use = [row["mag"] for t, row in points if row["quality_mask"]
               and all(abs(t - mark) > guard for mark in target.marked_times_gaia)]
        sigma = scatter(use)
        mag = float(np.median(use)) if use else None
        limit = {"UNKNOWN": "unknown", "BRIGHTER_THAN_LIMIT": "saturation_risk",
                 "FAINTER_THAN_LIMIT": "faint_limit_risk", "IN_RANGE": "within_nominal_range"}[
                     magnitude_status(mag, SATURATION, FAINT[band])]
        checks = [blend.screen(field, time_gaia=mark, sign=target.sign, depth=None,
                               aperture_radius_arcsec=PSF[band], pixel_scale_arcsec=PIXEL_SCALE)
                  for mark in target.marked_times_gaia]
        if not checks and len(time):
            checks = [blend.screen(field, time_gaia=float(np.median(time)), sign=target.sign, depth=None,
                                   aperture_radius_arcsec=PSF[band], pixel_scale_arcsec=PIXEL_SCALE)]
        # This is descriptive evidence over the full baseline, not a dip classification.
        good = [(t, row["mag"]) for t, row in points if row["quality_mask"]]
        good_by_product[product_key] = good
        faintest = max(good, key=lambda x: x[1], default=None)
        item = dict(product, field_id=field_id, median_baseline_mag=mag, n_good_epochs=len(time),
                    good_time_span_days=float(np.ptp(time)) if len(time) else None,
                    epochs_within_one_day=counts(time, 1.0),
                    epochs_within_event_window=counts(time, event_half_width),
                    magnitude_limit_flag=limit, target_scatter_mag=sigma, baseline_good_epochs=len(use),
                    blend_by_mark=checks, all_time_period=survey_periods.get((release, band, *setup)),
                    all_time_faintest=faintest,
                    all_time_box=box)
        if (configured and target.marked_times_gaia and usable and limit == "within_nominal_range"
                and sigma is not None and comparison_fraction(product) is not None):
            comp = product["comparison_median_scatter_mag"]
            for i, (mark, check) in enumerate(zip(target.marked_times_gaia, checks, strict=True)):
                if (target.sign != "dip" or target.depth is None or not check["complete"]
                        or not item["epochs_within_event_window"][i] or not s.finite(comp)):
                    continue
                limits = match.depth_ratio_limits(rule, SURVEY, band, target.depth, target.sign)
                if limits is None:
                    continue
                low_depth, high_depth = (target.depth * check["target_flux_fraction"] * x for x in limits)
                if not 0 < low_depth <= high_depth < 1:
                    continue
                mag_depth = -2.5 * math.log10(1 - low_depth)
                faintest_mag = mag - 2.5 * math.log10(1 - high_depth)
                if (faintest_mag < FAINT[band] and max(sigma, comp) > 0
                        and mag_depth >= rule["min_depth_significance"] * max(sigma, comp)):
                    eligible.add((product_key, mark))
        out[band]["series"].append(item)

    for band, report in out.items():
        t = np.asarray(band_time[band])
        report["n_good_epochs"] = len(t)  # Sum of distinct accepted measurements per object ID.
        report["good_time_span_days"] = float(np.ptp(t)) if len(t) else None
        report["epochs_within_one_day"] = counts(t, 1.0)
        report["epochs_within_event_window"] = counts(t, event_half_width)
        if report["series"]:
            report["magnitude_limit_flags"] = sorted({item["magnitude_limit_flag"] for item in report["series"]})
            for name in ("target_scatter_mag", "comparison_median_scatter_mag"):
                samples = [item[name] for item in report["series"] if item[name] is not None]
                report[name] = float(np.median(samples)) if samples else None
        if len(t) and (not target.marked_times_gaia or any(report["epochs_within_event_window"])):
            report["status"] = "INSUFFICIENT_SENSITIVITY"

    # Preserve the core trials and any-time search even when the selected
    # counterpart cannot support a contemporaneous attribution.
    trial_i = verdict["selected"]
    if verdict["outcome"] in (match.MATCH, match.NO_MATCH, match.BLENDED) and trial_i is not None:
        trial = verdict["trials"][trial_i]
        band = trial["instrument_band"]
        product_key = trial["field_id"], band
        problem = association_problem(product_info[product_key])
        if problem:
            verdict.update(outcome=match.INSUFFICIENT_SENSITIVITY, reason=problem)
        elif verdict["outcome"] == match.NO_MATCH:
            if (product_key, trial["mark_gaia"]) in eligible:
                out[band]["status"] = "ADEQUATE_AT_TESTED_MARK"
            else:
                verdict.update(outcome=match.INSUFFICIENT_SENSITIVITY, reason=out[band]["status"])
    if verdict["outcome"] in (match.MATCH, match.NO_MATCH, match.BLENDED):
        # The Astropy example tests the calculation, not IRSA's native clock scale.
        verdict.update(outcome=match.INSUFFICIENT_SENSITIVITY,
                       reason="INSUFFICIENT_SENSITIVITY: ZTF HMJD clock convention unverified")
    gate_survey(verdict, product_info, good_by_product, rule)
    return dict(bands=out, out_of_event_guard_days=guard, event_coverage_half_width_days=event_half_width,
                time_model="HMJD interpreted as HJD(UTC) - 2400000.5; clock not independently verified",
                all_time_scope="descriptive supplemental diagnostics; see the independent core survey search")
