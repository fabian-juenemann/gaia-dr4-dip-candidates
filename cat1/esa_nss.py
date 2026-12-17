"""Pass on ESA Gaia DR4 NssTwoBodyOrbit values for the release sources, with no derived quantities.

The input is `esa/nss.parquet` with its `esa/log.parquet` bucket receipts. `fetch_routed.candidate_sources`
writes both from the MD5-checked bucket copy of NssTwoBodyOrbit; `row_json` holds every column of
the staged ESA row. This step only selects and type-checks ESA columns. It computes nothing from them.

A source whose staged region was missing or failed its checks is NOT_AVAILABLE with the receipt reason,
never zero solutions. Zero solutions means the checked region was read completely and held no row.
"""

from collections import Counter, defaultdict
import json
import math
import struct

import pyarrow as pa
import pyarrow.parquet as pq

from tools.backup_upload import BUCKET
from . import fetch_esa as esa, fetch_routed


PRODUCT = "nss"
ORBITS = "esa_nss_orbits.parquet"
SOURCES = "esa_nss_sources.parquet"
AVAILABLE, NOT_AVAILABLE = "AVAILABLE", "NOT_AVAILABLE"
STAGED = (f"{BUCKET}/v1_release/esa_full_staging/NssTwoBodyOrbit/"
          "data/region=<region>/sector_<nnn>/<file>.parquet")
ORIGIN = "ESA Gaia DR4 NssTwoBodyOrbit, checksum-matched bucket copy, via esa/nss row_json"
ABSENT = "column absent from the staged ESA row"
NULL = "null or non-finite in the ESA row"
I, F, S = esa.I, esa.F, esa.S
F32 = pa.float32()

TIME_NOT_STATED = "not stated in the staged ESA metadata"
T_PERIASTRON = {
    "unit": "d",
    "description": "Periastron epoch",
    "reference_epoch": TIME_NOT_STATED,
    "time_scale": TIME_NOT_STATED,
    "converted": "false",
}
# (ESA column, Arrow type, unit, meaning). See research/audit/nss_schema_20261206.md.
ESA_FIELDS = (
    ("source_id", I, "decimal int64", "Gaia DR4 source identifier, stored as int64."),
    ("solution_id", I, "decimal int64", "ESA solution identifier, unchanged, stored as int64."),
    ("solution_type", S, "", "ESA NSS solution type name, unchanged. Not an interpretation by this catalogue."),
    ("period", F, "d", "Published period of this ESA solution. It does not establish that the marked dip "
                       "repeats with this period."),
    ("period_error", F32, "d", "Published period error."),
    ("eccentricity", F, "dimensionless", "Published eccentricity."),
    ("eccentricity_error", F32, "dimensionless", "Published eccentricity error."),
    ("t_periastron", F, "d", f"{T_PERIASTRON['description']}, passed through without conversion. "
                             f"Reference epoch and time scale are {TIME_NOT_STATED}."),
    ("t_periastron_error", F32, "d", "Standard error of Periastron epoch."),
    ("bit_index", I, "bit mask", "Published ESA bit_index, unchanged. Its bit meaning is defined by ESA, "
                                 "not by this table."),
)
CHECKED = ("source_id", "solution_id", "solution_type", "period", "period_error")
INPUT = (("source_id", I), ("solution_id", I), ("solution_type", S), ("period", F), ("period_error", F),
         ("row_json", S))


def field(name, dtype, unit):
    if name == "t_periastron":
        return pa.field(name, dtype, metadata=T_PERIASTRON | {"source": ORIGIN})
    metadata = {"source": ORIGIN} | ({"unit": unit} if unit and pa.types.is_floating(dtype) else {})
    return pa.field(name, dtype, metadata=metadata)


ORBIT_SCHEMA = pa.schema(
    [field(name, dtype, unit) for name, dtype, unit, _ in ESA_FIELDS]
    + [pa.field("esa_row_json", S), pa.field("missing_reason", S)],
    metadata={"product": "Gaia DR4 NssTwoBodyOrbit", "staged_path_pattern": STAGED,
              "derived_columns": "none"},
)
SOURCE_SCHEMA = pa.schema([("source_id", I), ("nss_status", S), ("n_nss_solutions", I),
                           ("nss_missing_reason", S)])
SCHEMAS = {ORBITS: ORBIT_SCHEMA, SOURCES: SOURCE_SCHEMA}

# Each value is (unit, meaning, provenance), as in cat1.tables.COLUMNS.
COLUMNS = {
    ORBITS: {
        **{name: (unit, meaning, ORIGIN) for name, _, unit, meaning in ESA_FIELDS},
        "esa_row_json": ("as published", "The complete ESA row read from the checksum-matched staged file, keys "
                         "sorted, NaN or infinity stored as null. Holds every published column, including those "
                         "not split out here. Parse JSON integers as int64, never as float.", "esa/nss row_json"),
        "missing_reason": ("", f"Field-level reasons for empty ESA cells: {NULL}, or {ABSENT}.", "Table builder"),
    },
    SOURCES: {
        "source_id": ("decimal int64", "Gaia DR4 source identifier of every release source.",
                      "candidates/candidates"),
        "nss_status": ("", f"{AVAILABLE} when the checksum-matched staged NssTwoBodyOrbit region of the source "
                       f"was read completely. {NOT_AVAILABLE} when that input was missing or failed its checksum "
                       "or receipt checks.", "esa/log bucket receipt"),
        "n_nss_solutions": ("count", f"Rows of the source in {ORBITS}. Zero only for {AVAILABLE}, empty for "
                            f"{NOT_AVAILABLE}.", "esa/nss and esa/log"),
        "nss_missing_reason": ("", "Why the solution count is empty, from the failed bucket receipt.", "esa/log"),
    },
}


def esa_value(row, name, dtype):
    """Return a published value unchanged, or None with a reason. Unexpected types fail closed."""
    if name not in row:
        return None, ABSENT
    value = row[name]
    if value is None:
        return None, NULL
    if dtype == I and type(value) is int and -(2**63) <= value < 2**63:
        return value, None
    if pa.types.is_floating(dtype) and type(value) in (int, float):
        try:
            number = float(value)
            if math.isfinite(number):
                if dtype == F32:
                    struct.pack("!f", number)  # Reject overflow without rounding before the typed input comparison.
                return number, None
        except OverflowError as exc:
            raise ValueError(f"ESA NssTwoBodyOrbit {name} is out of range for {dtype}") from exc
    if dtype == S and type(value) is str:
        return value, None
    raise ValueError(f"ESA NssTwoBodyOrbit {name} must be {dtype}, got {value!r}")


def reject_constant(token):
    raise ValueError(f"Nonstandard JSON constant {token}")


def finite_json_float(token):
    value = float(token)
    if not math.isfinite(value):
        raise ValueError("JSON number is out of range for a finite float")
    return value


def orbit_row(entry):
    try:
        row = json.loads(entry["row_json"], object_pairs_hook=esa.unique_object,
                         parse_constant=reject_constant, parse_float=finite_json_float)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{entry['source_id']}: esa/nss row_json is not JSON") from exc
    if not isinstance(row, dict):
        raise ValueError(f"{entry['source_id']}: esa/nss row_json is not an object")
    output, reasons = {}, {}
    for name, dtype, _, _ in ESA_FIELDS:
        output[name], reason = esa_value(row, name, dtype)
        if reason:
            reasons[name] = reason
    if any(output[name] != entry[name] for name in CHECKED):
        raise ValueError(f"{entry['source_id']}: esa/nss typed columns differ from row_json")
    output["esa_row_json"] = entry["row_json"]
    output["missing_reason"] = "; ".join(f"{name}={reason}" for name, reason in reasons.items()) or None
    return output


def build(data, ids):
    """Return (orbit rows, per-source rows) for the release roster `ids`."""
    roster = set()
    for sid in ids:
        if type(sid) is not int or not 0 < sid < 2**63:
            raise ValueError("NssTwoBodyOrbit roster source_id must be a positive int64 integer")
        roster.add(sid)
    ids = sorted(roster)
    entries = esa.read_input(data / "esa" / f"{PRODUCT}.parquet", INPUT)
    unavailable = (esa.FAILED, NOT_AVAILABLE)
    status = fetch_routed.candidate_receipts(data, PRODUCT, entries, ids, unavailable_statuses=unavailable)
    reasons = {row["source_id"]: row["reason"] for row in esa.read_input(
        data / "esa" / "log.parquet", (("source_id", I), ("reason", S)), filters=[("product", "=", PRODUCT)])}
    found, seen = defaultdict(list), set()
    for entry in entries:
        orbit = orbit_row(entry)
        key = orbit["source_id"], orbit["esa_row_json"]
        if key in seen:
            raise ValueError(f"{orbit['source_id']}: duplicate ESA NssTwoBodyOrbit row")
        seen.add(key)
        found[orbit["source_id"]].append(orbit)
    orbits, sources = [], []
    for sid in ids:
        if status[sid] in unavailable:
            if found[sid]:
                raise ValueError(f"{sid}: NssTwoBodyOrbit rows despite a failed bucket receipt")
            sources.append(dict(source_id=sid, nss_status=NOT_AVAILABLE, n_nss_solutions=None,
                                nss_missing_reason="NssTwoBodyOrbit bucket input unavailable: "
                                + (reasons.get(sid) or "no reason recorded")))
            continue
        rows = sorted(found[sid], key=lambda r: (r["solution_type"] or "", r["solution_id"] or 0, r["esa_row_json"]))
        orbits.extend(rows)
        sources.append(dict(source_id=sid, nss_status=AVAILABLE, n_nss_solutions=len(rows), nss_missing_reason=None))
    return orbits, sources


def summary(orbits, sources):
    return {
        "esa_nss_status": dict(Counter(row["nss_status"] for row in sources)),
        "esa_nss_sources_with_solutions": sum((row["n_nss_solutions"] or 0) > 0 for row in sources),
        "esa_nss_solution_type": dict(Counter(row["solution_type"] or "NULL" for row in orbits)),
    }


def write(path, rows, name):
    schema = SCHEMAS[name]
    if list(COLUMNS[name]) != schema.names:
        raise ValueError(f"{name}: documented columns differ from the schema")
    if any(set(row) != set(schema.names) for row in rows):
        raise ValueError(f"{name}: output row does not match documented columns")
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table.replace_schema_metadata(schema.metadata), path, compression="zstd")
