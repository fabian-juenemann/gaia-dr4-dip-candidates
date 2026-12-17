"""Adapter measurement records and sensitivity evidence without candidate decision thresholds."""

from collections import defaultdict
from dataclasses import dataclass, replace
import json
import math
from numbers import Real

import numpy as np
import pyarrow as pa

from .. import blend, schema as s
from . import clocks
from .base import SurveyPolicy

NO_COVERAGE = "NO_COVERAGE"
INSUFFICIENT_SENSITIVITY = "INSUFFICIENT_SENSITIVITY"

BAD_VALUE, ARTIFACT, SATURATED, BAD_FRAME, AMBIGUOUS, DUPLICATE, EPOCH_EXCLUDED = (1 << i for i in range(7))
COMPARISON_DELTA_MAG = 0.5
DIAGNOSTIC_MARK_GUARD_DAYS = 1.0  # Diagnostic only, not part of ARCHIVAL_RULE.
DIAGNOSTICS = pa.schema(s.fields((("source_id", s.I), ("event_id", s.S), ("evidence_json", s.S))))


class BulkSurvey:
    """Shared contract for pinned bulk producers and their normalized snapshots."""

    classified_only = False
    policy = SurveyPolicy(require_comparison=True, shared_visit_baseline=True)

    @classmethod
    def from_request(cls, public, request, *, work_dir):
        return cls(public)

    @classmethod
    def for_pilot(cls, public, *, work_dir):
        return cls(public)

    def eligible_controls(self, candidates, controls, fields):
        return {}

    @property
    def same_time(self):
        return self.policy.same_time

    @property
    def timing_uncertainty_seconds(self):
        return self.policy.timing_uncertainty_seconds

    @classmethod
    def diagnostic_metadata(cls):
        return dict(vars(cls.policy), classified_only=cls.classified_only)

    @classmethod
    def validate_diagnostics(cls, details):
        if not isinstance(details, dict):
            raise ValueError("Invalid bulk adapter diagnostics")
        for key, expected in cls.diagnostic_metadata().items():
            if (key not in details or details[key] != expected
                    or (type(expected) is bool and type(details[key]) is not bool)
                    or (type(expected) is float and not s.finite(details[key]))):
                raise ValueError("Invalid bulk adapter diagnostics")
        bands = details.get("bands")
        if (not isinstance(bands, dict) or bands.keys() != cls.radii.keys()
                or not all(isinstance(value, dict) for value in bands.values())):
            raise ValueError("Invalid bulk adapter diagnostics")


@dataclass(frozen=True)
class Sample:
    field: str
    band: str
    object_id: str
    detection_id: str
    native_time: float
    mag: float
    error: float
    flags: int
    source_url: str
    source_part: str
    native_quality: str
    member: str | None = None


def number(value):
    return float(value) if s.finite(value) else math.nan


def native_json(values):
    clean = {key: None if isinstance(value, Real) and not isinstance(value, bool) and not math.isfinite(value)
             else value for key, value in values.items()}
    return json.dumps(clean, sort_keys=True, allow_nan=False)


def unique_epochs(samples):
    """Keep delivered records but reject ambiguous simultaneous matches."""
    counts = defaultdict(int)
    for row in samples:
        if not row.flags:
            counts[row.field, row.band, row.object_id, row.native_time] += 1
    return [replace(row, flags=row.flags | DUPLICATE)
            if not row.flags and counts[row.field, row.band, row.object_id, row.native_time] > 1 else row
            for row in samples]


def robust(values):
    if len(values) < 3:
        return None
    values = np.asarray(values, dtype=float)
    return float(1.4826 * np.median(np.abs(values - np.median(values))))


NATIVE = pa.schema(s.fields(
    (("source_id", s.I), ("survey", s.S), ("data_release", s.S), ("field_id", s.S),
     ("instrument_band", s.S), ("photometry_id", s.S), ("object_id", s.S), ("detection_id", s.S),
     ("native_time", s.F), ("native_time_system", s.S), ("bjd_tdb_jd1", s.F), ("bjd_tdb_jd2", s.F),
     ("time_gaia", s.F), ("mag", s.F), ("error", s.F), ("flags", pa.uint64()), ("quality_mask", s.B),
     ("source_url", s.S), ("source_partition", s.S), ("native_quality", s.S),
     ("aperture_radius_arcsec", s.F), ("pixel_scale_arcsec", s.F)),
    (("source_member", s.S),),
))


def normalize(adapter, by_id, positions):
    result = {}
    for sid, samples in sorted(by_id.items()):
        if not samples:
            continue
        samples = sorted(unique_epochs(samples), key=lambda r: (r.field, r.band, r.object_id, r.native_time,
                                                                r.source_url, r.detection_id))
        first, second, gaia = clocks.convert(adapter.survey, [r.native_time for r in samples], *positions[sid])
        result[sid] = [
            dict(source_id=sid, survey=adapter.survey, data_release=adapter.release, field_id=row.field,
                 instrument_band=row.band, photometry_id=adapter.photometry_id, object_id=row.object_id,
                 detection_id=row.detection_id,
                 native_time=row.native_time, native_time_system=adapter.native_time_system,
                 bjd_tdb_jd1=float(jd1), bjd_tdb_jd2=float(jd2), time_gaia=float(t), mag=row.mag, error=row.error,
                 flags=row.flags, quality_mask=not row.flags, source_url=row.source_url,
                 source_partition=row.source_part, native_quality=row.native_quality, source_member=row.member,
                 aperture_radius_arcsec=adapter.radii[row.band], pixel_scale_arcsec=adapter.pixel_scale)
            for row, jd1, jd2, t in zip(samples, first, second, gaia, strict=True)
        ]
    return result


def to_core(rows, provenance):
    return s.light_curve(
        dict(row, time=row["bjd_tdb_jd2"], time_offset_jd=row["bjd_tdb_jd1"], time_scale="BJD(TDB)",
             mag=row["mag"] if s.finite(row["mag"]) else None,
             error=row["error"] if s.finite(row["error"]) else None, **provenance)
        for row in rows
    )


def control_index(curves, ids):
    groups = defaultdict(list)
    for cid in sorted(ids):
        by_series = defaultdict(list)
        for row in curves.get(cid, ()):
            if row["quality_mask"]:
                by_series[row["field_id"], row["instrument_band"], row["photometry_id"]].append(row["mag"])
        for (field, band, _), mags in by_series.items():
            scatter = robust(mags)
            if scatter is not None:
                groups[field, band].append((cid, float(np.median(mags)), scatter, len(mags)))
    return groups


def nearby_controls(controls, field, band, mag):
    return [(str(cid), m, scatter, epochs) for cid, m, scatter, epochs in controls.get((field, band), ())
            if mag is not None and abs(m - mag) <= COMPARISON_DELTA_MAG]


def comparison_floor_mag(peers):
    return float(np.median([p[2] for p in peers])) if peers else None


def fractional_scatter(mag, sign="brightening"):
    """Fractional flux amplitude for a magnitude change in the stated sign."""
    exponent = 0.4 * math.log(10) * mag
    return -math.expm1(-exponent) if sign == "dip" else math.expm1(exponent)


def coverage_rows(adapter, rows, footprints, controls):
    groups = defaultdict(list)
    for row in rows:
        if not (row["flags"] & EPOCH_EXCLUDED):
            groups[row["source_id"], row["field_id"], row["instrument_band"]].append(row)
    windows = []
    for (sid, field, band), points in sorted(groups.items()):
        points.sort(key=lambda r: r["time_gaia"])
        bright, faint = adapter.limits(field, band)
        cuts = [0, *(i for i in range(1, len(points))
                     if points[i]["time_gaia"] - points[i-1]["time_gaia"] > adapter.visit_gap_days),
                len(points)]
        for a, b in zip(cuts[:-1], cuts[1:], strict=True):
            visit = points[a:b]
            good = [r for r in visit if r["quality_mask"]]
            # Keep the accepted brightness separate from the visit's native saturation warning.
            mag = (float(np.median([r["mag"] for r in good]))
                   if len({r["photometry_id"] for r in good}) == 1 else None)
            peers = [] if adapter.classified_only else nearby_controls(controls, field, band, mag)
            scatter = comparison_floor_mag(peers)
            windows.append(dict(source_id=sid, data_release=adapter.release, field_id=field,
                                instrument_band=band, start_gaia=visit[0]["time_gaia"], end_gaia=visit[-1]["time_gaia"],
                                bright_limit_mag=bright, faint_limit_mag=faint, target_mag=mag,
                                saturated=any(r["flags"] & SATURATED for r in visit),
                                comparison_scatter_fraction=None if scatter is None else fractional_scatter(scatter)))
    with_rows = {r["source_id"] for r in windows}
    windows.extend(dict(source_id=sid) for sid in sorted(footprints)
                   if sid not in with_rows and footprints[sid] == "no")
    return windows


def evidence(adapter, target, footprint, rows, controls, field, associations):
    bands = {}
    marks = target.marked_times_gaia
    duration = target.duration_days
    guard = DIAGNOSTIC_MARK_GUARD_DAYS if duration is None else duration / 2
    for band in adapter.radii:
        delivered = [r for r in rows if r["instrument_band"] == band]
        # Do not pool separate variable IDs or fields into one scatter estimate.
        series = defaultdict(list)
        for row in delivered:
            series[row["field_id"], row["photometry_id"]].append(row)
        details = []
        for (tile, obj), points in sorted(series.items()):
            good = [r for r in points if r["quality_mask"]]
            times = sorted(r["time_gaia"] for r in good)
            baseline = [r for r in good if all(abs(r["time_gaia"] - t) > guard for t in marks)]
            mags = [r["mag"] for r in good]
            # Saturation can make every measurement unusable. Retain the native flag.
            mag = float(np.median([r["mag"] for r in baseline] or mags)) if mags else None
            bright, faint = adapter.limits(tile, band)
            saturated = (True if any(r["flags"] & SATURATED for r in points)
                         else (mag < bright if mag is not None and bright is not None else None))
            faint_limited = mag > faint if mag is not None and faint is not None else None
            peers = [] if adapter.classified_only else nearby_controls(controls, tile, band, mag)
            scatter = robust([r["mag"] for r in baseline])
            comparison = comparison_floor_mag(peers)
            errors = [r["error"] for r in baseline if s.positive(r.get("error"))]
            formal = float(np.median(errors)) if errors else None
            floor = (fractional_scatter(max(scatter, comparison, formal), target.sign)
                     if scatter is not None and comparison is not None and formal is not None else None)
            estimates = dict(
                field_id=tile, photometry_id=obj, n_good=len(times), span_days=times[-1] - times[0] if times else None,
                magnitude_range=[min(mags), max(mags)] if mags else None, median_mag=mag, saturated=saturated,
                faint_limited=faint_limited, bright_reference_mag=bright, faint_reference_mag=faint,
                out_of_event_epochs=len(baseline), scatter_mag=scatter, formal_error_mag=formal,
                comparison_count=len(peers), comparison_median_scatter_mag=comparison,
                scatter_floor_fraction=floor,
                comparisons=[dict(source_id=cid, median_mag=m, scatter_mag=sc, n_good=n)
                             for cid, m, sc, n in peers],
                epochs_within_one_day=[sum(abs(t - mark) <= 1 for t in times) for mark in marks],
            )
            estimates["sensitivity_status"] = (
                "MEASURED_NOT_ADJUDICATED" if saturated is False and faint_limited is False and floor is not None
                else INSUFFICIENT_SENSITIVITY
            )
            details.append(estimates)
        all_times = sorted({r["time_gaia"] for r in delivered if r["quality_mask"]})
        bands[band] = dict(
            inside_footprint=footprint, n_good=len(all_times),
            span_days=all_times[-1] - all_times[0] if all_times else None,
            epochs_within_one_day=[sum(abs(t - mark) <= 1 for t in all_times) for mark in marks],
            saturated=True if any(x["saturated"] is True for x in details)
            else False if details and all(x["saturated"] is False for x in details) else None,
            faint_limited=True if any(x["faint_limited"] is True for x in details)
            else False if details and all(x["faint_limited"] is False for x in details) else None,
            sensitivity_status=(
                NO_COVERAGE if footprint == "no" or (not delivered and adapter.classified_only)
                else (INSUFFICIENT_SENSITIVITY if not any(
                    x["sensitivity_status"] == "MEASURED_NOT_ADJUDICATED" for x in details)
                      else "MEASURED_NOT_ADJUDICATED")),
            series=details,
            blend=[dict(mark_gaia=t, **blend.screen(field, time_gaia=t, sign=target.sign, depth=target.depth,
                                                    aperture_radius_arcsec=adapter.radii[band],
                                                    pixel_scale_arcsec=adapter.pixel_scale,
                                                    gaia_g_bounds_flux=adapter.policy.gaia_g_bounds_flux)) for t in marks],
        )
    return dict(bands=bands, **adapter.diagnostic_metadata(),
                timing_note=adapter.timing_note, blend_flux_model=(
                    "Gaia G proxy" if adapter.policy.gaia_g_bounds_flux else "Gaia positions only for attribution"),
                known_variable_associations=associations)
