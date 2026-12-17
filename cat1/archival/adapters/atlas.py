"""Offline normalization of one pinned ATLAS difference-photometry result."""

from collections import defaultdict
from dataclasses import dataclass
import math
import re

from astropy.coordinates import EarthLocation, SkyCoord
from astropy.time import Time, TimeDelta
import numpy as np
import pyarrow as pa

from cat1.archival import blend, schema as s
from cat1.archival.adapters.base import Adapter, SurveyPolicy, Window

SURVEY = "ATLAS"
RELEASE = "forcedphot-live"
BANDS = ("o", "c")
PIXEL = 1.86
EXPOSURE_SECONDS = 30
CLOCK_ALLOWANCE_SECONDS = 60.0
# ATLAS Operations and Data Processing, sections 3.1-3.4 and 4.1 (WGS84).
SITES = {"01": (-155.5763, 19.5362, 3397), "02": (-156.257, 20.7075, 3039),
         "03": (20.810317, -32.380461, 1764), "04": (-70.76498, -30.47103, 1609.6)}
# Approximate known service-wide wallpaper changes. These are not template IDs.
WALLPAPER_CHANGES = (58417, 58882)
REQUIRED = {"MJD", "uJy", "duJy", "F", "err", "chi/N", "x", "y", "maj", "min",
            "apfit", "mag5sig", "Obs", "Sky"}
BAD_FIT, BAD_ERR, BAD_CHI, BAD_SHAPE, BAD_SKY, BAD_DEPTH, NO_BASELINE, DUPLICATE = (
    1 << i for i in range(8))
UNSUPPORTED_BAND, UNKNOWN_SITE, TOO_BRIGHT, TOO_FAINT, OUTSIDE_RANGE = (1 << i for i in range(8, 13))

EPOCHS = pa.schema(s.fields(
    (("source_id", s.I), ("raw_line", s.I), ("obs", s.S), ("band", s.S), ("mjd_start_utc", s.F),
     ("atlas_err_code", s.I), ("adapter_flags", pa.uint64()), *s.PROVENANCE_FIELDS),
    (("bjd_tdb_jd1", s.F), ("bjd_tdb_jd2", s.F), ("time_gaia", s.F), ("diff_ujy", s.F),
     ("error_ujy", s.F), ("mag5sig", s.F), ("chi_n", s.F), ("field_id", s.S),
     ("baseline_diff_ujy", s.F), ("reference_ujy", s.F)),
))


@dataclass(frozen=True)
class AtlasSnapshot(Adapter):
    """One staged target's immutable normalization, no API access in the scorer."""

    source_id: int
    position: tuple
    windows: tuple | None
    curve: pa.Table
    survey = SURVEY
    policy = SurveyPolicy(timing_uncertainty_seconds=CLOCK_ALLOWANCE_SECONDS)

    def coverage(self, ra, dec):
        return self.windows if (ra, dec) == self.position else None

    def fetch(self, targets):
        if any(target.source_id != self.source_id for target in targets):
            raise ValueError("Foreign target in ATLAS snapshot")
        return self.curve if targets else s.light_curve(())


@dataclass(frozen=True)
class Calibration:
    quiet_ab_mag: float
    provenance: str
    bright_limit_ab_mag: float | None = None
    psf_radius_arcsec: float | None = None
    max_center_offset_arcsec: float | None = None
    # Already vetted non-variable stars by field. Each pair is (AB mag, fractional MAD scatter).
    comparisons: dict | None = None

    def __post_init__(self):
        if (not s.finite(self.quiet_ab_mag) or not -10 < self.quiet_ab_mag < 50
                or not s.text(self.provenance)
                or (self.bright_limit_ab_mag is not None and not s.finite(self.bright_limit_ab_mag))
                or (self.psf_radius_arcsec is not None and not s.positive(self.psf_radius_arcsec))
                or (self.max_center_offset_arcsec is not None and not s.positive(self.max_center_offset_arcsec))
                or (self.comparisons is not None and not isinstance(self.comparisons, dict))):
            raise ValueError("Invalid ATLAS band calibration")
        for field, stars in (self.comparisons or {}).items():
            if not s.text(field) or not isinstance(stars, list) or any(
                    not isinstance(star, list) or len(star) != 2 or not s.finite(star[0])
                    or not s.positive(star[1]) for star in stars):
                raise ValueError("Invalid staged ATLAS comparison scatter")

    @property
    def reference_ujy(self):
        return 10 ** ((23.9 - self.quiet_ab_mag) / 2.5)

    def scatter(self, field):
        matched = [scatter for mag, scatter in (self.comparisons or {}).get(field, [])
                   if abs(mag - self.quiet_ab_mag) <= 0.5]
        return (float(np.median(matched)) if matched else None), len(matched)


def native_rows(raw):
    """Strict schema/row layout, preserving raw line identity and signed flux."""
    lines = [(i, line) for i, line in enumerate(raw.decode("ascii").splitlines(), 1) if line.strip()]
    if not lines:
        raise ValueError("ATLAS result has no column header")
    keys = lines[0][1].removeprefix("###").split()
    keys = [key if key.lower() != "sky" else "Sky" for key in keys]
    if not REQUIRED <= set(keys) or len(set(keys)) != len(keys):
        raise ValueError("Unknown ATLAS result columns")
    for line_number, line in lines[1:]:
        row = dict(zip(keys, line.split(), strict=True))
        row["err"] = int(row["err"])
        for key in REQUIRED - {"F", "Obs", "err"}:
            row[key] = float(row[key])
        if not s.positive(row["MJD"]):
            raise ValueError("ATLAS exposure has invalid native MJD")
        yield line_number, row


def midpoint(mjd, target, location):
    # Add SI seconds to the site instant, preserving the split date even at a UTC leap second.
    instant = Time(mjd, format="mjd", scale="utc") + TimeDelta(EXPOSURE_SECONDS / 2, format="sec")
    return s.coordinate_bjd_tdb(instant.jd2, "JD(UTC)", instant.jd1, target=target, location=location)


def quality(row, calibration):
    flags = 0
    if row["err"] != 0:
        flags |= BAD_FIT
    if not s.finite(row["uJy"]) or not 0 < row["duJy"] < 10000:
        flags |= BAD_ERR
    if not 0 <= row["chi/N"] <= 3:
        flags |= BAD_CHI
    if not (all(100 < row[key] < 10460 for key in ("x", "y"))
            and all(1.6 < row[key] < 5 for key in ("maj", "min")) and -1 < row["apfit"] < -0.1):
        flags |= BAD_SHAPE
    if not s.finite(row["Sky"]) or row["Sky"] <= 17:
        flags |= BAD_SKY
    if not s.finite(row["mag5sig"]) or row["mag5sig"] <= 17:
        flags |= BAD_DEPTH
    if calibration is not None:
        if calibration.bright_limit_ab_mag is not None and calibration.quiet_ab_mag < calibration.bright_limit_ab_mag:
            flags |= TOO_BRIGHT
        if s.finite(row["mag5sig"]) and calibration.quiet_ab_mag > row["mag5sig"]:
            flags |= TOO_FAINT
    return flags


def blend_radius(cal, field, ra, dec, times):
    # ATLAS forces at the submitted fixed coordinate, but the core centers on the propagated star.
    # A calibrated tolerance bounds PSF miscentering. Pad the screen to include the fixed aperture.
    if not (cal and cal.psf_radius_arcsec and cal.max_center_offset_arcsec and field and times):
        return None
    start, stop = min(times), max(times)
    epoch = 2000 + ((s.GAIA_OFFSET_JD - 2451545) + (start + stop) / 2) / 365.25
    direction, moved = blend.direction(field.target, epoch)
    if direction is None or not moved:
        return None
    fixed, _ = blend.direction(dict(ra=ra, dec=dec, ref_epoch=epoch), epoch)
    offset = blend.separation(direction, fixed) + blend.motion_bound(field.target, epoch, (stop - start) / 730.5)
    return cal.psf_radius_arcsec + offset if offset <= cal.max_center_offset_arcsec else None


def _field_has_sensitivity_evidence(field):
    return (field["comparison_scatter_fraction"] is not None
            and field["out_of_marked_event_scatter_fraction"] is not None
            and field["bright_limit_ab_mag"] is not None and field["faint_limit_ab_mag"] is not None
            and not field["below_faint_limit"] and field["blend"]["complete"])


def normalize(raw, *, source_id, ra, dec, mjd_range, marked_times, calibrations, origin, field=None):
    """Return core curves, coverage, native epoch sidecar and per-band diagnostics."""
    sid = s.source_id(source_id)
    origin = {**origin, "served_by": s.BUCKET_COPY}
    coord = SkyCoord(ra, dec, unit="deg", frame="icrs")
    records, by_site, groups = [], defaultdict(list), defaultdict(list)
    for line, row in native_rows(raw):
        band, obs, mjd = row["F"], row["Obs"], row["MJD"]
        flags = quality(row, calibrations.get(band))
        site = obs[:2] if re.fullmatch(r"[0-9]{2}a[0-9]{5}o[0-9]{4}[a-z]", obs) else None
        if site not in SITES:
            flags |= UNKNOWN_SITE
        if band not in BANDS:
            flags |= UNSUPPORTED_BAND
        if not mjd_range[0] <= mjd <= mjd_range[1]:
            flags |= OUTSIDE_RANGE
        record = dict(source_id=sid, raw_line=line, obs=obs, band=band, mjd_start_utc=mjd,
                      atlas_err_code=row["err"], adapter_flags=flags, **origin)
        for name, key in (("diff_ujy", "uJy"), ("error_ujy", "duJy"), ("mag5sig", "mag5sig"), ("chi_n", "chi/N")):
            record[name] = row[key] if s.finite(row[key]) else None
        records.append(record)
        if site in SITES:
            by_site[site].append(record)
    for site, rows in by_site.items():
        tdb = midpoint([rec["mjd_start_utc"] for rec in rows], coord, EarthLocation.from_geodetic(*SITES[site]))
        gt = s.gaia_time(tdb.jd2, "BJD(TDB)", tdb.jd1)
        for rec, jd1, jd2, t in zip(rows, tdb.jd1, tdb.jd2, gt, strict=True):
            era = sum(rec["mjd_start_utc"] >= change for change in WALLPAPER_CHANGES)
            key = rec["field_id"] = f"{site}-wallpaper-era-{era}"
            rec.update(bjd_tdb_jd1=float(jd1), bjd_tdb_jd2=float(jd2), time_gaia=float(t))
            if rec["band"] in BANDS and not rec["adapter_flags"] & OUTSIDE_RANGE:
                groups[rec["band"], key].append(rec)

    marks = sorted(set(marked_times))
    summary = {band: dict(footprint="UNKNOWN", delivered_epochs=0, good_epochs=0, span_days=None,
                          epochs_within_one_day=[dict(time_gaia=mark, count=0) for mark in marks], fields=[])
               for band in BANDS}
    core, windows = [], []
    radii = {band: blend_radius(calibrations.get(band), field, ra, dec,
                               [row["time_gaia"] for (b, _), values in groups.items() if b == band for row in values])
             for band in BANDS}
    for (band, key), rows in sorted(groups.items()):
        ordered = sorted(rows, key=lambda row: (row["time_gaia"], row["adapter_flags"] != 0,
                                                 row["error_ujy"] or math.inf, row["obs"], row["raw_line"]))
        seen = set()
        for rec in ordered:
            if not rec["adapter_flags"]:
                time = rec["time_gaia"]
                if time in seen:
                    rec["adapter_flags"] |= DUPLICATE
                seen.add(time)
        cal = calibrations.get(band)
        baseline = [r["diff_ujy"] for r in ordered if not r["adapter_flags"]
                    and all(abs(r["time_gaia"] - mark) > 1 for mark in marks)]
        center = float(np.median(baseline)) if cal and len(baseline) >= 3 else None
        scatter = (float(1.4826 * np.median(np.abs(np.asarray(baseline) - center)) / cal.reference_ujy)
                   if center is not None and marks else None)
        comp, comp_n = cal.scatter(key) if cal else (None, 0)
        for rec in ordered:
            if center is None:
                rec["adapter_flags"] |= NO_BASELINE
            accepted = not rec["adapter_flags"]
            rec.update(reference_ujy=cal.reference_ujy if cal else None, baseline_diff_ujy=center)
            core.append(dict(source_id=sid, survey=SURVEY, data_release=RELEASE, field_id=key,
                             instrument_band=band, photometry_id="tphot-difference", time=rec["bjd_tdb_jd2"],
                             time_offset_jd=rec["bjd_tdb_jd1"], time_scale="BJD(TDB)",
                             flux=1 + (rec["diff_ujy"] - center) / cal.reference_ujy if accepted else None,
                             error=rec["error_ujy"] / cal.reference_ujy if accepted else None,
                             flux_unit="fraction", quality_mask=accepted, flags=rec["adapter_flags"],
                             pixel_scale_arcsec=PIXEL, aperture_radius_arcsec=radii[band],
                             **origin))
        good = [r for r in ordered if not r["adapter_flags"]]
        limits = [r["mag5sig"] for r in ordered if not r["adapter_flags"] &
                  (BAD_FIT | BAD_ERR | BAD_CHI | BAD_SHAPE | BAD_SKY | BAD_DEPTH)]
        bright = cal.bright_limit_ab_mag if cal else None
        faint = min(r["mag5sig"] for r in good) if good else min(limits, default=None)
        saturated = None if bright is None else cal.quiet_ab_mag < bright
        # An unknown comparison floor or an inconsistent magnitude envelope cannot certify a null.
        # A known saturation veto still applies when the comparison floor is missing.
        core_bright = bright if saturated or (comp is not None and scatter is not None) else None
        core_faint = faint
        if core_bright is not None and faint is not None and core_bright >= faint:
            if saturated:
                core_faint = None  # Keep the saturation veto, not an inverted usable range.
            else:
                core_bright = None
        start, stop = ordered[0]["time_gaia"], ordered[-1]["time_gaia"]
        window = Window(RELEASE, key, band, start, stop, core_bright, core_faint, cal.quiet_ab_mag if cal else None, comp)
        windows.append(window)
        band_summary = summary[band]
        band_summary["good_epochs"] += len(good)
        for item in band_summary["epochs_within_one_day"]:
            item["count"] += sum(abs(r["time_gaia"] - item["time_gaia"]) <= 1 for r in good)
        band_summary["fields"].append(dict(field_id=key, start_gaia=start, end_gaia=stop,
            good_epochs=len(good), out_of_marked_event_scatter_fraction=scatter, baseline_points=len(baseline),
            comparison_scatter_fraction=comp, comparison_count=comp_n, calibration_provenance=cal.provenance if cal else None,
            reference_ujy=cal.reference_ujy if cal else None, target_ab_mag=cal.quiet_ab_mag if cal else None,
            bright_limit_ab_mag=bright, faint_limit_ab_mag=faint,
            qualifying_mag5sig_range=[min(limits), max(limits)] if limits else None,
            too_faint_epochs=sum(bool(r["adapter_flags"] & TOO_FAINT) for r in ordered),
            saturation_risk=saturated,
            below_faint_limit=None if cal is None or faint is None else cal.quiet_ab_mag > faint,
            blend=blend.screen(field, time_gaia=start + (stop-start)/2, sign="dip", depth=None,
                               aperture_radius_arcsec=radii[band],
                               pixel_scale_arcsec=PIXEL, half_span_days=(stop-start)/2)))
    for band, evidence in summary.items():
        actual = [r for r in records if r["band"] == band and not r["adapter_flags"] & OUTSIDE_RANGE]
        outside = sum(r["band"] == band and bool(r["adapter_flags"] & OUTSIDE_RANGE) for r in records)
        good_times = [r["time_gaia"] for r in actual if not r["adapter_flags"]]
        delivered_times = [r["time_gaia"] for r in actual if r.get("time_gaia") is not None]
        evidence.update(footprint="YES" if actual else "UNKNOWN", delivered_epochs=len(actual),
                        outside_requested_epochs=outside,
                        span_days=max(delivered_times) - min(delivered_times) if delivered_times else None,
                        good_span_days=max(good_times) - min(good_times) if good_times else None,
                        sensitivity_state=("NO_COVERAGE" if not actual and not outside else "INSUFFICIENT_SENSITIVITY"
                                           if not good_times or not all(_field_has_sensitivity_evidence(f)
                                                                        for f in evidence["fields"])
                                           else "SENSITIVITY_INPUTS_PRESENT"))
    # A successful, parseable result with no c/o exposures is an interval miss, not a geometric footprint map.
    known_empty = not any(item["delivered_epochs"] or item["outside_requested_epochs"] for item in summary.values())
    coverage = [dict(source_id=sid, **vars(w)) for w in windows]
    if known_empty:
        coverage.append(dict(source_id=sid))
    return (s.light_curve(core), pa.Table.from_pylist(coverage, schema=s.COVERAGE),
            pa.Table.from_pylist(records, schema=EPOCHS), summary)
