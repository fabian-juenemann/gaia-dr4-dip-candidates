"""Measurements from the blinded transit rows and context of one item.

The inputs are the typed CSV projection (blank cells as None, 0/1 as
booleans for the selection columns) and the decoded context JSON. No private
event windows are visible. The baseline uses valid unmarked transits more
than BASELINE_GUARD_D from every mark, as far as the packet can reproduce
the preregistered baseline.

Each scan keeps its crossings individually for time, FoV, angle and flags.
Scan depths and significance use inverse-variance weighting with the
preregistered MAD floor. Depth ratios use c1's paired median depths. The
opposite FoV share uses c1's time and published-error threshold, but requires
a measured drop even if the partner is marked. Neighbour ratio is the
brightest neighbour's mean G flux divided by the target's mean G flux.
"""

import math
from statistics import median

from . import config, features


SIGNIFICANT_DIGITS = 8
BANDS = ("g", "bp", "rp")
FLAGS = ("transit_acq_flags", "transit_proc_flags", "phot_ccd_proc_flags_any")
ITEM_FIELDS = {
    "n_valid": (int, "count"),
    "n_distinct_scans": (int, "count"),
    "g_baseline_scatter": (float, "fraction"),
    "scan_angle_concentration_excess": (float, "difference of fractions"),
    "other_fov_drop_fraction": (float, "fraction"),
    "neighbour_flux_ratio": (float, "ratio"),
}
SCAN_FIELDS = {
    **{f"{band}_depth": (float, "fraction") for band in BANDS},
    **{f"{band}_significance": (float, "sigma") for band in BANDS},
    "bp_to_g_depth": (float, "ratio"),
    "rp_to_g_depth": (float, "ratio"),
}
CROSSING_FIELDS = {
    "transit_index": (int, "index (zero-based)"),
    "time_tcb": (float, f"d, {config.TIME_SCALE}"),
    "fov": (int, "field of view (1 or 2)"),
    "scan_angle_deg": (float, "deg, north through east"),
    **{name: (int, "bitmask") for name in FLAGS},
}
CLUSTER_FIELDS = {"transit_index": CROSSING_FIELDS["transit_index"], "n_candidates": (int, "count")}
UNITS = {name: unit for fields in (ITEM_FIELDS, SCAN_FIELDS, CROSSING_FIELDS, CLUSTER_FIELDS)
         for name, (_, unit) in fields.items()}

NO_MARKS = "no_marked_transits"
NO_BASELINE = "insufficient_baseline"
NO_BAND = "no_usable_marked_band"
NO_ANGLE = "no_scan_angles_for_comparison"
NO_OPPOSITE_FOV = "no_observed_opposite_fov"
NO_NEIGHBOURS = "neighbour_coverage_unavailable"
NO_MAGNITUDE = "neighbour_magnitude_unavailable"
NO_COUNTS = "time_cluster_count_unavailable"
NO_VALUE = "measurement_unavailable"
ZERO_G_DEPTH = "zero_paired_g_depth"
NUMERIC_RANGE = "outside_numeric_range"
MISSING_REASONS = frozenset({
    NO_MARKS, NO_BASELINE, NO_BAND, NO_ANGLE, NO_OPPOSITE_FOV, NO_NEIGHBOURS,
    NO_MAGNITUDE, NO_COUNTS, NO_VALUE, ZERO_G_DEPTH, NUMERIC_RANGE,
})


def round_float(value):
    return 0.0 if value == 0 else float(format(value, f".{SIGNIFICANT_DIGITS}g"))


def _record(fields, values, reasons):
    result, missing = {}, {}
    for name, (kind, _) in fields.items():
        value = values[name]
        if kind is float and value is not None:
            value = round_float(value) if math.isfinite(value) else None
        result[name] = value
        if value is None:
            missing[name] = reasons.get(name, NUMERIC_RANGE)
    return dict(result, missing_reasons=missing)


def _scan_depth(rows, band, center, scatter):
    if not features._positive(center):
        return None, None, NO_BASELINE
    flux_key, error_key = f"{band}_flux", f"{band}_flux_error"
    values = []
    usable = False
    for row in rows:
        if not (features._positive(row[flux_key]) and features._positive(row[error_key])):
            continue
        usable = True
        depth = features._depth(row[flux_key], center)
        error = max(row[error_key] / center, scatter)
        if math.isfinite(depth) and features._positive(error):
            values.append((depth, error))
    if not values:
        return None, None, NUMERIC_RANGE if usable else NO_BAND
    smallest = min(sigma for _, sigma in values)
    weights = [(smallest / sigma)**2 for _, sigma in values]
    total = math.fsum(weights)
    depth = math.fsum(d * (w / total) for (d, _), w in zip(values, weights, strict=True))
    sigma = smallest / math.sqrt(total)
    return depth, depth / sigma if sigma > 0 else None, NUMERIC_RANGE


def _scan(rows, baseline, bands):
    values, reasons = {}, {}
    for band in BANDS:
        depth, significance, reason = _scan_depth(rows, band, *bands[band])
        values[f"{band}_depth"], values[f"{band}_significance"] = depth, significance
        reasons[f"{band}_depth"] = reasons[f"{band}_significance"] = reason
    g_center = bands["g"][0]
    for band in ("bp", "rp"):
        key, flux = f"{band}_to_g_depth", f"{band}_flux"
        values[key] = features._band_ratio(rows, baseline, flux, g_center)
        if not (features._positive(g_center) and features._positive(bands[band][0])):
            reasons[key] = NO_BASELINE
        else:
            paired = [features._depth(row["g_flux"], g_center)
                      for row in rows if features._positive(row[flux])]
            if not paired:
                reasons[key] = NO_BAND
            elif median(paired) == 0:
                reasons[key] = ZERO_G_DEPTH
    return dict(_record(SCAN_FIELDS, values, reasons), transits=[
        _record(CROSSING_FIELDS, row, dict.fromkeys(CROSSING_FIELDS, NO_VALUE)) for row in rows
    ])


def _neighbour_ratio(context):
    neighbours = context["neighbours"]
    if neighbours is None or "neighbours" in context["missing_reasons"]:
        return None, NO_NEIGHBOURS
    if not neighbours:
        return 0.0, None
    if any(row["delta_g"] is None for row in neighbours):
        return None, NO_MAGNITUDE
    try:
        return 10 ** (-0.4 * min(row["delta_g"] for row in neighbours)), NUMERIC_RANGE
    except OverflowError:
        return None, NUMERIC_RANGE


def compute_facts(transits, context):
    """Return one JSON-ready object, computed only from blinded packet inputs."""
    valid = sorted((row for row in transits if features._valid(row)),
                   key=lambda row: (row["time_tcb"], row["transit_index"]))
    marked = [row for row in valid if row["marked"]]
    rotations = features._rotations(marked)
    marked_times = [row["time_tcb"] for row in marked]
    guard = config.BASELINE_GUARD_D
    baseline = [row for row in valid if not row["marked"] and marked_times
                and all(abs(row["time_tcb"] - t) > guard for t in marked_times)]
    bands = {band: features._baseline(baseline, f"{band}_flux") for band in BANDS}
    center, scatter = bands["g"]
    concentration = features._concentration(marked) - features._concentration(valid)
    # Anchor each rotation on the FoV of its most significant known marked drop
    # and test only the other FoV. A rotation with both FoVs marked then counts
    # as corroborated only when the weaker FoV also drops, whichever FoV came
    # first, and a dim crossing never counts as its own corroboration.
    def strength(row):
        sigma = features._significance(row, center) if features._positive(center) else math.nan
        return -math.inf if math.isnan(sigma) else sigma

    reference_rotations = []
    for rotation in rotations:
        known = [row for row in rotation if row["fov"] in (1, 2)]
        if not known:
            reference_rotations.append([])
            continue
        anchor = max(known, key=strength)
        reference_rotations.append([row for row in known if row["fov"] == anchor["fov"]])
    fov_fraction = features._fov_fraction(valid, reference_rotations, center, accept_marked=False)
    neighbour_ratio, neighbour_reason = _neighbour_ratio(context)
    cluster = {row["transit_index"]: row["n_candidates"] for row in context["time_cluster"]}
    values = dict(n_valid=len(valid), n_distinct_scans=len(rotations), g_baseline_scatter=scatter,
                  scan_angle_concentration_excess=concentration, other_fov_drop_fraction=fov_fraction,
                  neighbour_flux_ratio=neighbour_ratio)
    reasons = dict(g_baseline_scatter=NO_BASELINE if marked else NO_MARKS,
                   scan_angle_concentration_excess=NO_ANGLE if marked else NO_MARKS,
                   other_fov_drop_fraction=(NO_MARKS if not marked else
                                            NO_BASELINE if not features._positive(center) else NO_OPPOSITE_FOV),
                   neighbour_flux_ratio=neighbour_reason)
    return dict(_record(ITEM_FIELDS, values, reasons), units=dict(UNITS),
                scans=[_scan(rotation, baseline, bands) for rotation in rotations],
                time_cluster=[
                    _record(CLUSTER_FIELDS, dict(transit_index=i, n_candidates=cluster.get(i)),
                            {"n_candidates": NO_COUNTS})
                    for i in (row["transit_index"] for row in marked)
                ])


def validate_facts(value):
    """Require the exact nested measurement keys, types, units and null reasons."""
    def scalar(name, value, kind):
        if value is None:
            return True
        if type(value) is not kind:
            return False
        if kind is float:
            return (math.isfinite(value) and value == round_float(value)
                    and not (value == 0.0 and math.copysign(1.0, value) < 0))
        if name in FLAGS:
            return -(1 << 63) <= value < 1 << 63
        return value >= 0

    def record(row, fields, **nested):
        if type(row) is not dict or row.keys() != fields.keys() | nested.keys() | {"missing_reasons"}:
            return False
        missing = row["missing_reasons"]
        return (type(missing) is dict
                and missing.keys() == {name for name in fields if row[name] is None}
                and all(type(reason) is str and reason in MISSING_REASONS for reason in missing.values())
                and all(scalar(name, row[name], kind) for name, (kind, _) in fields.items())
                and all(check(row[name]) for name, check in nested.items()))

    def array(rows, check):
        return type(rows) is list and all(map(check, rows))

    def crossing(row):
        return (record(row, CROSSING_FIELDS) and row["transit_index"] is not None
                and row["time_tcb"] is not None and row["fov"] in (None, 1, 2))

    if not (record(value, ITEM_FIELDS,
                   units=lambda units: units == UNITS,
                   scans=lambda scans: array(scans, lambda scan: record(
                       scan, SCAN_FIELDS, transits=lambda rows: array(rows, crossing) and bool(rows))),
                   time_cluster=lambda rows: array(
                       rows, lambda row: record(row, CLUSTER_FIELDS) and row["transit_index"] is not None))
            and value["n_valid"] is not None and value["n_distinct_scans"] is not None):
        raise ValueError("Unexpected field or value in blind facts")
