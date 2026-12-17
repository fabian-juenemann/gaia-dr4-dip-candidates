"""Normalized, long-format survey measurements and explicit barycentric times."""

import math
from numbers import Integral, Real
import re

from astropy.coordinates import EarthLocation, SkyCoord
from astropy.time import Time
from astropy.utils import iers
import numpy as np
import pyarrow as pa

GAIA_OFFSET_JD = 2455197.5
GAIA_TIME = "BJD(TCB) - 2455197.5"
TIME_SCALES = {"BJD(TCB)": "tcb", "BJD(TDB)": "tdb"}
COORDINATE_TIME_SCALES = {
    f"{system}({scale.upper()})": (system, scale)
    for system, scales in (("JD", ("utc", "tai", "tt")), ("MJD", ("utc", "tai", "tt")),
                           ("HJD", ("utc", "tt", "tdb")), ("HMJD", ("utc", "tt", "tdb")))
    for scale in scales
}
BUCKET_COPY, PUBLIC_CLOUD, API_FALLBACK = "bucket_copy", "public_cloud_in_place", "api_fallback"
SERVICE_ORDER = (BUCKET_COPY, PUBLIC_CLOUD, API_FALLBACK)
UTC = pa.timestamp("us", tz="UTC")


def fields(required=(), optional=()):
    return [pa.field(name, dtype, nullable=null)
            for entries, null in ((required, False), (optional, True)) for name, dtype in entries]


I, F, S, B = pa.int64(), pa.float64(), pa.string(), pa.bool_()
PROVENANCE_FIELDS = (
    ("object_path", S), ("checksum", S), ("retrieved_utc", UTC), ("served_by", S),
)
LIGHT_CURVE = pa.schema(fields(
    (("source_id", I), ("survey", S), ("data_release", S), ("field_id", S),
     ("instrument_band", S), ("time", F), ("time_scale", S), ("time_offset_jd", F),
     ("flags", pa.uint64()), ("quality_mask", B), ("photometry_id", S),
     *PROVENANCE_FIELDS),
    (("mag", F), ("flux", F), ("flux_unit", S), ("pixel_scale_arcsec", F),
     ("aperture_radius_arcsec", F)),
)).insert(8, pa.field("error", F))
COVERAGE_MAG_FIELDS = (("bright_limit_mag", F), ("faint_limit_mag", F), ("target_mag", F),
                       ("comparison_scatter_fraction", F), ("saturated", B))
COVERAGE_SCOPE_FIELDS = (("photometry_id", S), ("partial_inventory", B), ("contemporaneous", B),
                         ("flux_deblended", B), ("requires_empirical_noise", B),
                         ("magnitude_limits_are_proxies", B), ("crowdsap", F))
COVERAGE = pa.schema(fields(
    (("source_id", I),),
    (("data_release", S), ("field_id", S), ("instrument_band", S), ("start_gaia", F), ("end_gaia", F),
     *COVERAGE_MAG_FIELDS, *COVERAGE_SCOPE_FIELDS),
))


def source_id(value):
    if isinstance(value, bool) or not isinstance(value, Integral) or not 0 < value < 2**63:
        raise ValueError(f"Expected a positive signed int64 Gaia source_id, got {value!r}")
    return int(value)


def text(value):
    return isinstance(value, str) and bool(value.strip())


def finite(value):
    return isinstance(value, Real) and not isinstance(value, bool) and math.isfinite(value)


def positive(value):
    return finite(value) and value > 0


def position(ra, dec):
    return finite(ra) and finite(dec) and 0 <= ra < 360 and -90 <= dec <= 90


def provenance(row):
    if (not text(row["object_path"]) or row["served_by"] not in SERVICE_ORDER
            or not text(row["checksum"])
            or not re.fullmatch(r"(sha256:[0-9a-f]{64}|md5:[0-9a-f]{32})", row["checksum"])):
        raise ValueError("Invalid archival object provenance")
    stamp = row["retrieved_utc"]
    if stamp is None or stamp.utcoffset() is None or stamp.utcoffset().total_seconds() != 0:
        raise ValueError("Retrieval timestamp must be timezone-aware UTC")


def gaia_time(time, scale, offset_jd):
    """Convert days + offset to Gaia days using split-JD ERFA TDB/TCB conversion.

    Inputs must already be barycentric Julian dates (not HJD, MJD, or site JD).
    No light-time correction or absolute accuracy is inferred from the label.
    """
    if scale not in TIME_SCALES:
        raise ValueError(f"Unsupported archival time system: {scale!r}")
    days, offsets = np.broadcast_arrays(np.asarray(time, dtype=np.float64),
                                        np.asarray(offset_jd, dtype=np.float64))
    if not (np.isfinite(days).all() and np.isfinite(offsets).all()):
        raise ValueError("Non-finite archival time or JD offset")
    if scale == "BJD(TCB)" and np.all(offsets == GAIA_OFFSET_JD):
        result = days.copy()
    else:
        tcb = Time(offsets, days, format="jd", scale=TIME_SCALES[scale]).tcb
        result = (tcb.jd1 - GAIA_OFFSET_JD) + tcb.jd2
    return float(result) if days.ndim == 0 else result


def coordinate_bjd_tdb(time, scale, offset, *, target, location):
    """Return split BJD(TDB) as Time for explicit observatory or heliocentric times.

    The offset is in the input system (MJD for MJD/HMJD, JD otherwise).
    Heliocentric time must encode the shifted instant in the stated time scale.
    Invert that correction at the observatory before adding barycentric light time.
    Uses the built-in ephemeris and local IERS tables, without network access.
    """
    if scale not in COORDINATE_TIME_SCALES:
        raise ValueError(f"Unsupported coordinate-aware archival time system: {scale!r}")
    if (not isinstance(target, SkyCoord) or not target.isscalar
            or not position(target.icrs.ra.deg, target.icrs.dec.deg)
            or not isinstance(location, EarthLocation) or not location.isscalar
            or not all(np.isfinite(component.value) for component in location.geocentric)):
        raise ValueError("A finite scalar sky coordinate and explicit observatory location are required")
    system, time_scale = COORDINATE_TIME_SCALES[scale]
    days, offsets = np.broadcast_arrays(np.asarray(time, dtype=np.float64), np.asarray(offset, dtype=np.float64))
    if not (np.isfinite(days).all() and np.isfinite(offsets).all()):
        raise ValueError("Non-finite archival time or offset")
    with iers.conf.set_temp("auto_download", False):
        source = Time(offsets, days, format="mjd" if system.endswith("MJD") else "jd",
                      scale=time_scale, location=location).tdb
        observed = source
        if system.startswith("H"):
            for _ in range(8):  # Numerical inversion, not an archival decision threshold.
                corrected = source - observed.light_travel_time(target, kind="heliocentric", ephemeris="builtin")
                if np.all(np.abs((corrected - observed).sec) <= 1e-9):
                    observed = corrected
                    break
                observed = corrected
            else:
                raise ValueError("Heliocentric light-time inversion did not converge")
        return observed + observed.light_travel_time(target, kind="barycentric", ephemeris="builtin")


def coordinate_gaia_time(time, scale, offset, *, target, location):
    """Convert explicit observatory or heliocentric timestamps to Gaia days."""
    tdb = coordinate_bjd_tdb(time, scale, offset, target=target, location=location)
    return gaia_time(tdb.jd2, "BJD(TDB)", tdb.jd1)


def checked(table, schema):
    if table.schema != schema:
        raise ValueError(f"Unexpected archival table schema: {table.schema}")
    for field in schema:
        if not field.nullable and table[field.name].null_count:
            raise ValueError(f"Missing required archival {field.name}")
    return table


def checked_coverage(table, *, legacy_missing=()):
    """Fill explicitly permitted nullable fields from an exact earlier schema."""
    if legacy_missing:
        names = set(legacy_missing) - set(table.schema.names)
        legacy = pa.schema([field for field in COVERAGE if field.name not in names])
        if table.schema == legacy:
            table = pa.Table.from_arrays(
                [table[field.name] if field.name in legacy.names else pa.nulls(table.num_rows, field.type)
                 for field in COVERAGE], schema=COVERAGE)
    return checked(table, COVERAGE)


def light_curve(rows):
    rows = list(rows)
    for row in rows:
        source_id(row["source_id"])  # Arrow's Python builder can otherwise truncate floats.
        provenance(row)  # Check original timezone before Arrow normalizes the timestamp.
    return validate_light_curve(pa.Table.from_pylist(rows, schema=LIGHT_CURVE))


def validate_light_curve(table):
    checked(table, LIGHT_CURVE)
    for row in table.to_pylist():
        source_id(row["source_id"])
        provenance(row)
        if not all(text(row[k]) for k in ("survey", "data_release", "field_id",
                                         "instrument_band", "photometry_id")):
            raise ValueError("Survey, release, field, band and photometry ID are required")
        if (row["time_scale"] not in TIME_SCALES or not finite(row["time"])
                or not finite(row["time_offset_jd"])):
            raise ValueError("Unknown or invalid archival time system")
        mag, flux = row["mag"], row["flux"]
        unit = row["flux_unit"]
        if ((mag is not None and (flux is not None or unit is not None))
                or (flux is not None and not text(unit)) or (unit is not None and not text(unit))):
            raise ValueError("Supply at most one of mag or flux and a valid unit for flux")
        if row["quality_mask"] and not (finite(mag if flux is None else flux) and positive(row["error"])):
            raise ValueError("Accepted photometry requires a finite measurement and positive error")
        for key in ("pixel_scale_arcsec", "aperture_radius_arcsec"):
            if row[key] is not None and not positive(row[key]):
                raise ValueError(f"Invalid {key}")
    return table
