"""Compute the fixed classifier c1 features offline.

Run `python -B -m cat1.features --data DATA` to read transits.parquet
and items.parquet and write features.parquet under DATA. The three
filenames can be overridden with --transits, --items and --output.
"""

if __name__ == "__main__":
    from cat1.features import main

    raise SystemExit(main())

import argparse
from bisect import bisect_left, bisect_right
from itertools import groupby
import math
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from . import config


NAN = math.nan
TIME_ROUNDOFF_D = 1e-9
SCAN_LIMIT_D = config.SCAN_GROUP_D + TIME_ROUNDOFF_D
FOV_DROP_SIGMA = 2.0
FLAG_COLUMNS = ("phot_ccd_proc_flags_any", "transit_proc_flags")
TRANSIT_COLUMNS = (
    "item_id", "time_tcb", "fov", "scan_angle_deg", "valid_g", "marked",
    "g_flux", "g_flux_error", "bp_flux", "rp_flux", *FLAG_COLUMNS,
)
ITEM_COLUMNS = ("item_id", "g_mag", "bp_rp")


def _feature(name, unit, definition, missing):
    return dict(name=name, unit=unit, definition=definition, missing=missing)


_SCAN_RULE = (f"At most {config.SCAN_GROUP_D:g} d apart, inclusive with "
              f"{TIME_ROUNDOFF_D:g} d tolerance for float64 roundoff. Times are used only as differences "
              f"on the {config.TIME_SCALE} scale.")
_BASELINE_RULE = ("Each band baseline is the median finite positive flux in that band over valid "
                  f"unmarked transits, with at least {config.MIN_BASELINE} such fluxes.")
_DEPTH_MISSING = f"NaN without a valid marked transit or {config.MIN_BASELINE} usable unmarked G fluxes."
_RATIO_MISSING = (f"NaN without {config.MIN_BASELINE} usable unmarked fluxes in either band, a paired "
                  "marked measurement, or a finite nonzero paired median G depth.")
_FLAG_RULE = ("Fraction with either phot_ccd_proc_flags_any or transit_proc_flags nonzero, "
              "among valid transits with both flag values known, regardless of either value.")

# Only these fields enter the model. item_id is a join key, not a feature.
# Valid means valid_g is true, time_tcb is finite, and G flux and error are
# finite and positive. Marked and unmarked subsets are defined on valid rows.
# In each band the baseline is the median usable (finite positive) flux of
# the valid unmarked transits, with at least MIN_BASELINE usable fluxes.
FEATURES = [
    _feature("n_marked", "count", "Number of valid transits with marked=true.", "Zero if none."),
    _feature("n_distinct_scans", "count",
             "Number of groups of time-sorted valid marked transits, using the first mark of "
             f"each group as its anchor. {_SCAN_RULE}", "Zero if no valid marks."),
    *[
        _feature(f"g_depth_{stat}", "fraction",
                 f"{summary} of 1 - G flux / G baseline over valid marked transits. {_BASELINE_RULE}",
                 _DEPTH_MISSING)
        for stat, summary in (("median", "Median"), ("min", "Minimum"))
    ],
    *[
        _feature(f"g_significance_{stat}", "sigma",
                 f"{summary} of (G baseline - G flux) / published G flux error "
                 f"over valid marked transits. No scatter floor. {_BASELINE_RULE}", _DEPTH_MISSING)
        for stat, summary in (("median", "Median"), ("min", "Minimum"))
    ],
    _feature("g_baseline_scatter", "fraction",
             f"{config.MAD_SCALE:g} times median absolute deviation from the unmarked G baseline, divided "
             f"by that baseline. {_BASELINE_RULE}",
             f"NaN with fewer than {config.MIN_BASELINE} usable unmarked G fluxes."),
    *[
        _feature(f"{band}_to_g_depth", "ratio",
                 f"Median marked {band.upper()} depth divided by median marked G depth, computed "
                 f"on the same valid marked transits with finite positive {band.upper()} flux. In each band "
                 f"depth is 1 - flux / band baseline. Band flux errors are not needed. {_BASELINE_RULE}",
                 _RATIO_MISSING)
        for band in ("bp", "rp")
    ],
    _feature("marked_bp_rp_fraction", "fraction",
             "Fraction of valid marked transits with both BP and RP flux finite and positive.",
             "NaN without valid marked transits. Zero when marks exist but none have both measurements."),
    _feature("scan_angle_concentration_excess", "difference of fractions",
             "Marked minus all-valid mean resultant length on doubled scan angles. For each set, "
             "reduce angles modulo 180 degrees, double, then take the magnitude of the mean unit vector "
             "over the finite angles.", "NaN if either set has no finite angle."),
    _feature("other_fov_support_fraction", "fraction",
             "Among marked rotations with a valid opposite-FoV partner, fraction with at least one partner "
             f"near a valid mark that is marked itself or at least {FOV_DROP_SIGMA:g} published G flux "
             f"errors below the G baseline. Each rotation counts once. {_SCAN_RULE} {_BASELINE_RULE}",
             "NaN if no rotation has a valid opposite-FoV partner, or if any such rotation has no "
             "supporting partner and at least one partner with an unevaluable G drop. Unobserved or "
             "unknown FoVs are excluded."),
    _feature("marked_flag_fraction", "fraction", f"{_FLAG_RULE} Uses marked transits.",
             "NaN without a valid marked transit with both flag values known."),
    _feature("unmarked_flag_fraction", "fraction", f"{_FLAG_RULE} Uses unmarked transits.",
             "NaN without a valid unmarked transit with both flag values known."),
    _feature("n_valid", "count",
             "Number of transits with valid_g=true, finite time_tcb and finite positive G flux and error.",
             "Zero if none."),
    _feature("g_mag", "mag", "G magnitude from the per-item table.", "NaN if missing or nonfinite."),
    _feature("bp_rp", "mag", "BP minus RP colour from the per-item table.", "NaN if missing or nonfinite."),
]

FEATURE_SCHEMA = pa.schema([
    pa.field("item_id", pa.string(), nullable=False),
    *(pa.field(spec["name"], pa.int64() if spec["unit"] == "count" else pa.float64(), nullable=False,
               metadata={key: spec[key] for key in ("unit", "definition", "missing")})
      for spec in FEATURES),
])


def _finite(value):
    return value is not None and math.isfinite(value)


def _positive(value):
    return _finite(value) and value > 0


def _valid(row):
    return (row["valid_g"] and _finite(row["time_tcb"])
            and _positive(row["g_flux"]) and _positive(row["g_flux_error"]))


def _nonnegative_median(values):
    values = sorted(values)
    middle = len(values) // 2
    hi = values[middle]
    if len(values) % 2:
        return hi
    lo = values[middle - 1]
    total = lo + hi
    return total / 2 if _finite(total) else lo + (hi - lo) / 2


def _baseline(rows, name):
    values = [row[name] for row in rows if _positive(row[name])]
    if len(values) < config.MIN_BASELINE:
        return NAN, NAN
    center = _nonnegative_median(values)
    mad = _nonnegative_median(abs(value - center) for value in values)
    return center, config.MAD_SCALE * (mad / center)


def _depth(flux, center):
    return 1 - flux / center


def _significance(row, center):
    return (center - row["g_flux"]) / row["g_flux_error"]


def _band_ratio(marked, unmarked, name, g_center):
    paired = [row for row in marked if _positive(row[name])]
    band_center, _ = _baseline(unmarked, name)
    if not paired or not (_positive(g_center) and _positive(band_center)):
        return NAN
    g_depth = median(_depth(row["g_flux"], g_center) for row in paired)
    if not _finite(g_depth) or g_depth == 0:
        return NAN
    band_depth = median(_depth(row[name], band_center) for row in paired)
    return band_depth / g_depth


def _fraction(outcomes):
    return sum(outcomes) / len(outcomes) if outcomes else NAN


def _concentration(rows):
    angles = [math.radians(2 * (row["scan_angle_deg"] % 180))
              for row in rows if _finite(row["scan_angle_deg"])]
    if not angles:
        return NAN
    x = math.fsum(map(math.cos, angles))
    y = math.fsum(map(math.sin, angles))
    return min(1.0, math.hypot(x, y) / len(angles))


def _rotations(marked):
    groups = []
    for row in marked:  # already in time order
        if not groups or row["time_tcb"] - groups[-1][0]["time_tcb"] > SCAN_LIMIT_D:
            groups.append([])
        groups[-1].append(row)
    return groups


def _fov_fraction(valid, rotations, g_center, *, accept_marked=True):
    by_fov = {fov: [row for row in valid if row["fov"] == fov] for fov in (1, 2)}
    times = {fov: [row["time_tcb"] for row in rows] for fov, rows in by_fov.items()}
    outcomes = []
    for rotation in rotations:
        observed = supported = unresolved = False
        for mark in rotation:
            if mark["fov"] not in (1, 2):
                continue
            other, time = 3 - mark["fov"], mark["time_tcb"]
            lo = bisect_left(times[other], time - SCAN_LIMIT_D)
            hi = bisect_right(times[other], time + SCAN_LIMIT_D)
            for partner in by_fov[other][lo:hi]:
                observed = True
                if accept_marked and partner["marked"]:
                    supported = True
                    break
                sigma = _significance(partner, g_center)
                if math.isnan(sigma):
                    unresolved = True
                elif sigma >= FOV_DROP_SIGMA:
                    supported = True
                    break
            if supported:
                break
        # An observed rotation with unknown support cannot be dropped from the denominator.
        if unresolved and not supported:
            return NAN
        if observed:
            outcomes.append(supported)
    return _fraction(outcomes)


def _flag_fraction(rows):
    outcomes = []
    for row in rows:
        flags = tuple(row[name] for name in FLAG_COLUMNS)
        if all(value is not None for value in flags):
            outcomes.append(any(value != 0 for value in flags))
    return _fraction(outcomes)


def _item_features(item, transits):
    valid = sorted((row for row in transits if _valid(row)), key=lambda row: row["time_tcb"])
    marked = [row for row in valid if row["marked"]]
    unmarked = [row for row in valid if not row["marked"]]
    rotations = _rotations(marked)
    center, scatter = _baseline(unmarked, "g_flux")
    depths = [_depth(row["g_flux"], center) for row in marked]
    sigmas = [_significance(row, center) for row in marked]
    result = dict(
        n_marked=len(marked), n_distinct_scans=len(rotations),
        g_depth_median=median(depths) if depths else NAN, g_depth_min=min(depths, default=NAN),
        g_significance_median=median(sigmas) if sigmas else NAN,
        g_significance_min=min(sigmas, default=NAN), g_baseline_scatter=scatter,
        bp_to_g_depth=_band_ratio(marked, unmarked, "bp_flux", center),
        rp_to_g_depth=_band_ratio(marked, unmarked, "rp_flux", center),
        marked_bp_rp_fraction=_fraction([_positive(row["bp_flux"]) and _positive(row["rp_flux"])
                                        for row in marked]),
        scan_angle_concentration_excess=_concentration(marked) - _concentration(valid),
        other_fov_support_fraction=_fov_fraction(valid, rotations, center),
        marked_flag_fraction=_flag_fraction(marked), unmarked_flag_fraction=_flag_fraction(unmarked),
        n_valid=len(valid), g_mag=item["g_mag"], bp_rp=item["bp_rp"],
    )
    return {"item_id": item["item_id"], **{key: value if _finite(value) else NAN for key, value in result.items()}}


def _project_columns(table, columns):
    try:
        projected = table.select(columns)
    except KeyError as exc:
        raise ValueError(f"Invalid feature input columns: {exc}") from exc

    for index, name in enumerate(columns):
        column = projected.column(index)
        dtype = column.type
        if name == "item_id":
            if not (pa.types.is_string(dtype) or pa.types.is_large_string(dtype)):
                raise ValueError(f"{name} must be a string column, got {dtype}")
        elif name in ("valid_g", "marked"):
            if not pa.types.is_boolean(dtype) or column.null_count:
                raise ValueError(f"{name} must be a boolean column without nulls, got {dtype} "
                                 f"with {column.null_count} nulls")
        elif name == "fov":
            if not (pa.types.is_integer(dtype) or pa.types.is_null(dtype)):
                raise ValueError(f"{name} must be an integer or null column, got {dtype}")
        elif name in FLAG_COLUMNS:
            if not (pa.types.is_integer(dtype) or pa.types.is_boolean(dtype) or pa.types.is_null(dtype)):
                raise ValueError(f"{name} must be an integer, boolean or null column, got {dtype}")
        elif pa.types.is_decimal(dtype):
            projected = projected.set_column(index, name, column.cast(pa.float64()))
        elif not (pa.types.is_integer(dtype) or pa.types.is_floating(dtype) or pa.types.is_null(dtype)):
            raise ValueError(f"{name} must be a numeric or null column, got {dtype}")
    return projected


def compute_features(transits: pa.Table, items: pa.Table) -> pa.Table:
    """Return one feature row per roster item, in lexicographic item_id order.

    Only the explicitly projected columns are read and validated. Selection
    flags must be nonnull booleans. Items with no transits are retained. Null
    item IDs, repeated roster IDs, and orphan transits are rejected.
    """
    item_columns = _project_columns(items, ITEM_COLUMNS)
    transit_columns = _project_columns(transits, TRANSIT_COLUMNS)
    roster = {}
    for item in item_columns.to_pylist():
        key = item["item_id"]
        if not isinstance(key, str) or not key or key in roster:
            raise ValueError("Expected unique nonempty string item_id values in the item table")
        roster[key] = item

    # Group by opaque item ID without expanding the whole transit table into Python row objects.
    projected = transit_columns.sort_by([("item_id", "ascending")])
    rows = (row for batch in projected.to_batches(max_chunksize=16384) for row in batch.to_pylist())
    computed = {}
    for key, group in groupby(rows, key=lambda row: row["item_id"]):
        if key not in roster:
            raise ValueError("A transit has no matching item_id in the item table")
        computed[key] = _item_features(roster[key], group)
    return pa.Table.from_pylist([
        computed[key] if key in computed else _item_features(roster[key], ()) for key in sorted(roster)
    ], schema=FEATURE_SCHEMA)


def _checked_path(path):
    for part in map(str.casefold, path.parts):
        if part.startswith((".gcloud", ".env")) or part in (".gcs-worker-key.json", "access_tokens.db"):
            raise ValueError("Credential paths cannot be used as feature inputs or outputs")
    return path


def _parquet_path(data, name):
    path = _checked_path(_checked_path(data / name).resolve())
    if not path.is_relative_to(data) or path.suffix.casefold() != ".parquet":
        raise ValueError("Feature inputs and output must be Parquet files under --data")
    return path


def _read_columns(path, columns):
    with pq.ParquetFile(path) as parquet:
        missing = set(columns) - set(parquet.schema_arrow.names)
        if missing:
            raise ValueError(f"{path.name} is missing required columns: {', '.join(sorted(missing))}")
        return parquet.read(columns=columns)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--transits", type=Path, default=Path("transits.parquet"))
    parser.add_argument("--items", type=Path, default=Path("items.parquet"))
    parser.add_argument("--output", type=Path, default=Path("features.parquet"))
    args = parser.parse_args(argv)
    try:
        data = _checked_path(_checked_path(args.data.absolute()).resolve())
        transits, items, output = (_parquet_path(data, name) for name in (args.transits, args.items, args.output))
        from tools.backup_manifest import refuse_upload_root
        refuse_upload_root(output)
        if output in (transits, items):
            raise ValueError("The feature output must not overwrite an input")
        table = compute_features(_read_columns(transits, TRANSIT_COLUMNS), _read_columns(items, ITEM_COLUMNS))
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    output.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: output
    with TemporaryDirectory(dir=output.parent) as scratch:
        temporary = Path(scratch) / output.name
        pq.write_table(table, temporary, compression="zstd")
        temporary.replace(output)
    return 0
