"""Stage per-source DR4 astrometry for the Eq. 75 calculated AL position (owner decision PC1 = (a)).

Reads the verified bucket copy of DR4 GaiaSource (read only, no ESA request) for every source in
candidates/candidates.parquet and writes esa/source_astrometry.parquet with the columns that
cat1.calc_pos_al.calc_pos_al_eq75 needs, plus esa/source_astrometry.json naming the GaiaSource files
read. cat1.events reads the table; without it Test 2 gets no offset and the reason
"source astrometry for Eq. 75 not staged" (fail closed).

Owner decision 2026-12-10 (T2NS, close the Test 2 gap): a star whose gaia_source astrometry_origin is not
all_source_astrometry (SEAPipe or NSS solutions) takes its parameters from the verified bucket copy of
AllSourceAstrometry, the AGIS solution the epoch astrometry refers to (eq75_parameters). Stars without a
usable AGIS DR4 row stay NOT_TESTABLE with a named reason.
"""

if __name__ == "__main__":
    from cat1.source_astrometry import main

    raise SystemExit(main())

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from . import candidates as roster
from .calc_pos_al import ALLOWED_ORIGIN, PARAMS_2P, SUPPORTED_PARAMS
from .events import SOURCE_ASTROMETRY, SOURCE_ASTROMETRY_FILE, SOURCE_ASTROMETRY_TABLE

DATASET = "GaiaSource"
ASA_DATASET = "AllSourceAstrometry"
RECEIPT = "esa/source_astrometry.json"
# technical: concurrent GaiaSource file reads; the step is I/O bound (about 0.8 s per file serially, t2wire1 probe) and
# every file is read in full for the selected row groups, so the thread count changes only wall time, never a row.
READ_THREADS = 16


def _read_file(archive, entry, selected, names):
    """Verify one GaiaSource file against its receipt (MD5, generation, size) and read the selected sources."""
    file = archive.verify(DATASET, entry)
    return file, [batch.select(names).cast(SOURCE_ASTROMETRY)
                  for batch in archive.batches(DATASET, file, names, selected)]


def read_rows(archive, ids, names, touched, threads=None):
    """Same strict region join as fetch_bucket.Archive.raw, with the per-file reads run concurrently.

    The HEALPix level-12 index in the source_id selects the region (file name), the row-group source_id
    statistics select the row groups; every file of a selected region is hash-checked and recorded in touched.
    """
    from . import fetch_bulk as bulk
    from .fetch_bucket import Unavailable

    regions = archive.index(DATASET).regions
    by_region = defaultdict(list)
    for sid in ids:
        region = bulk.longest_region(sid, regions)
        if region is None:
            raise Unavailable(f"No indexed {DATASET} region for {sid}")
        by_region[region].append(sid)
    work = [(entry, selected) for region, selected in by_region.items() for entry in regions[region]]
    tables = []
    with ThreadPoolExecutor(max_workers=threads or READ_THREADS) as pool:
        for file, batches in pool.map(lambda item: _read_file(archive, item[0], item[1], names), work):
            touched.add(file)
            tables.extend(batches)
    return tables


# The Eq. 75 parameter columns come from the one schema in cat1.events (review r639 M1).
PARAMETERS = tuple(name for name in SOURCE_ASTROMETRY.names if name not in ("source_id", "astrometry_origin"))
GAIA_SOURCE_NAMES = ("source_id", *PARAMETERS, "astrometry_origin")
ASA_NAMES = ("source_id", *PARAMETERS, "astro_pipeline")
# Values of astrometry_param_source (governance tokens named after the DR4 tables, no threshold).
PARAM_SOURCE_GAIA = "gaia_source"
PARAM_SOURCE_ASA = "all_source_astrometry"
# Rule 28: DR4 Section 25.2.1 all_source_astrometry.astro_pipeline (ssec_dm_all_source_astrometry.html,
# opened 2026-12-10): "Values 0, 1, 2, 3 indicate that the astrometry comes from AGIS cycle 1, 2, 3, 4 resp.
# Values 5, 6, 7, 8 indicate that the astrometry comes from IDU cycle 1, 2, 3, 4 resp. Value 10 indicates that
# the astrometry comes from IGSL". Hernandez et al. (2026), arXiv:2612.03167 Section 4.4 (opened 2026-12-10):
# "the original AGIS solution is always available in the ASA table, using the selection astro_pipeline=3".
# Only this AGIS cycle 4 solution is the frame of the epoch astrometry checked in research/t2asa1_report.md.
ASA_PIPELINE_AGIS_DR4 = 3
# Rule 28: per gaia_source origin type, the AllSourceAstrometry parameters are used only after the type passed
# check 1 (epoch reference point ra0/dec0 equals the ASA ra/dec within 1 uas) and check 3 (normalised AF
# residual MAD within 0.674 +/- 0.05, pass criterion set by the t2asa1 job before the probe; 0.674 is the MAD
# of a unit normal, pc1e measured 0.681 on ASA 6p) on real DR4 data (research/t2asa1_report.md, probe region
# 801011, 2026-12-10, chosen after seeing DR4 data). Measured there: gaia_source_environment MAD 0.769 (21 stars)
# and nss_acceleration_astro MAD 0.865 (1 star) failed check 3; both passed check 1. nss_two_body_orbit,
# nss_vim_fl and nss_multiple_orbits had no star in the probe file, so they are unverified. Fail closed: a type
# outside VERIFIED_ORIGIN_TYPES stays NOT_TESTABLE (REASON_ASA_TYPE_FAILED or REASON_ASA_TYPE_UNVERIFIED).
VERIFIED_ORIGIN_TYPES = frozenset()
FAILED_ORIGIN_TYPES = frozenset({"gaia_source_environment", "nss_acceleration_astro"})
REASON_ASA_NOT_STAGED = "all_source_astrometry_not_staged"
REASON_ASA_MISSING = "all_source_astrometry_row_missing"
REASON_ASA_NOT_AGIS_DR4 = "all_source_astrometry_not_agis_dr4"
REASON_ASA_TWO_PARAMETER = "all_source_astrometry_two_parameter_solution"
REASON_ASA_UNSUPPORTED = "all_source_astrometry_unsupported_params"
REASON_ASA_TYPE_FAILED = "all_source_astrometry_origin_type_failed_frame_check"
REASON_ASA_TYPE_UNVERIFIED = "all_source_astrometry_origin_type_not_verified"


def eq75_parameters(gaia_row, asa_row, *, asa_staged=True, candidate_check=False):
    """The one lookup that picks the Eq. 75 parameter source for a star (SOURCE_ASTROMETRY_TABLE row).

    gaia_row: the star's GaiaSource row (GAIA_SOURCE_NAMES). asa_row: its AllSourceAstrometry row
    (ASA_NAMES) or None. asa_staged: False when no verified AllSourceAstrometry copy could be read.
    An all_source_astrometry origin keeps its gaia_source parameters. Any other origin takes the AGIS DR4
    parameters from AllSourceAstrometry; when there is none, every parameter cell stays null and
    astrometry_param_reason names why (fail closed: never the gaia_source SEAPipe or NSS parameters).
    candidate_check=True skips only the origin type gates (FAILED_ORIGIN_TYPES, VERIFIED_ORIGIN_TYPES); it is
    used by tools/t2_check3.py to measure a type before it may be switched on, never by a release stage.
    """
    origin = gaia_row.get("astrometry_origin")
    row = dict.fromkeys(SOURCE_ASTROMETRY_TABLE.names)
    row.update(source_id=gaia_row["source_id"], gaia_source_astrometry_origin=origin)
    if origin == ALLOWED_ORIGIN:
        row.update({name: gaia_row.get(name) for name in PARAMETERS},
                   astrometry_origin=origin, astrometry_param_source=PARAM_SOURCE_GAIA)
        return row
    if origin in FAILED_ORIGIN_TYPES and not candidate_check:
        reason = REASON_ASA_TYPE_FAILED
    elif origin not in VERIFIED_ORIGIN_TYPES and not candidate_check:
        reason = REASON_ASA_TYPE_UNVERIFIED
    elif not asa_staged:
        reason = REASON_ASA_NOT_STAGED
    elif asa_row is None:
        reason = REASON_ASA_MISSING
    elif asa_row.get("astro_pipeline") != ASA_PIPELINE_AGIS_DR4:
        reason = REASON_ASA_NOT_AGIS_DR4
    elif asa_row.get("astrometric_params") == PARAMS_2P:
        reason = REASON_ASA_TWO_PARAMETER
    elif asa_row.get("astrometric_params") not in SUPPORTED_PARAMS:
        reason = REASON_ASA_UNSUPPORTED
    else:
        # The ASA AGIS solution is the frame of the epoch astrometry, so calc_pos_al_eq75 sees an
        # all_source_astrometry origin for exactly these parameters.
        row.update({name: asa_row.get(name) for name in PARAMETERS},
                   astrometry_origin=ALLOWED_ORIGIN, astrometry_param_source=PARAM_SOURCE_ASA)
        return row
    row["astrometry_param_reason"] = reason
    return row


def _asa_rows(archive, ids, touched):
    """AllSourceAstrometry rows by source_id, or None when no verified copy is staged."""
    from . import fetch_bucket

    try:
        archive.index(ASA_DATASET)
    except fetch_bucket.Unavailable as exc:
        print(f"source_astrometry: {ASA_DATASET} not staged: {exc}")
        return None
    rows = {}
    for batch in archive.raw(ASA_DATASET, ids, list(ASA_NAMES), touched):
        for item in batch.select(list(ASA_NAMES)).to_pylist():
            if item["source_id"] in rows:
                raise ValueError(f"Duplicate {ASA_DATASET} rows for staged source astrometry")
            rows[item["source_id"]] = item
    return rows


def stage(data, archive, ids=None):
    """Write the per-source astrometry table; every requested ID must be found exactly once."""
    data = Path(data)
    if ids is None:
        all_ids, _ = roster.read_roster_sets(data / "candidates" / "candidates.parquet")
        ids = all_ids
    ids = sorted(set(ids))
    out = data / SOURCE_ASTROMETRY_FILE
    # A table from an earlier run must never stand in for this roster (fail closed).
    out.unlink(missing_ok=True)
    (data / RECEIPT).unlink(missing_ok=True)
    names = list(GAIA_SOURCE_NAMES)
    touched, asa_touched = set(), set()
    tables = read_rows(archive, ids, names, touched) if ids else []
    gaia_rows = [row for batch in tables for row in batch.to_pylist()]
    found = [row["source_id"] for row in gaia_rows]
    if len(found) != len(set(found)):
        raise ValueError("Duplicate GaiaSource rows for staged source astrometry")
    missing = sorted(set(ids) - set(found))
    if missing:
        raise ValueError(f"{len(missing)} sources absent from the verified {DATASET} copy, first {missing[0]}")
    # Only origin types that can use an ASA row are read (review r639 M2): with no verified type there is no
    # AllSourceAstrometry read at all, so a partially staged copy cannot turn ASA-6p stars NOT_TESTABLE.
    other = sorted(row["source_id"] for row in gaia_rows if row["astrometry_origin"] in VERIFIED_ORIGIN_TYPES)
    asa = _asa_rows(archive, other, asa_touched) if other else {}
    rows = [eq75_parameters(row, (asa or {}).get(row["source_id"]), asa_staged=asa is not None)
            for row in gaia_rows]
    table = pa.Table.from_pylist(rows, schema=SOURCE_ASTROMETRY_TABLE).sort_by("source_id")
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    pq.write_table(table, tmp, compression="zstd")
    tmp.replace(out)
    files = sorted({str(getattr(file, "path", file)) for file in touched})
    sources = [row["astrometry_param_source"] for row in rows]
    reasons = [row["astrometry_param_reason"] for row in rows if row["astrometry_param_reason"]]
    receipt = {"dataset": DATASET, "rows": table.num_rows, "requested": len(ids), "files": files,
               "prefix": getattr(archive, "prefix", None),
               "asa_dataset": ASA_DATASET, "asa_requested": len(other),
               "asa_staged": (asa is not None) if other else None,
               "asa_files": sorted({str(getattr(file, "path", file)) for file in asa_touched}),
               "param_source_counts": {key: sources.count(key) for key in (PARAM_SOURCE_GAIA, PARAM_SOURCE_ASA)},
               "not_testable_reasons": {key: reasons.count(key) for key in sorted(set(reasons))}}
    (data / RECEIPT).write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return receipt


def stage_route(data, archive):
    """Stage for a control or training sample from the routed archive.

    When the verified GaiaSource copy cannot serve the sample, no table is written, so every transit of
    the sample gets no offset with reason OFFSET_NO_SOURCE_ASTROMETRY (fail closed); the error is returned.
    """
    from . import fetch_bucket

    if not callable(getattr(archive, "raw", None)):
        (Path(data) / SOURCE_ASTROMETRY_FILE).unlink(missing_ok=True)
        return None
    try:
        return stage(data, archive)
    except fetch_bucket.ERRORS as exc:
        (Path(data) / SOURCE_ASTROMETRY_FILE).unlink(missing_ok=True)
        print(f"source_astrometry: not staged for {data}: {exc}")
        return {"error": str(exc)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    args = parser.parse_args(argv)
    from . import fetch_bucket

    prefix = os.environ.get("REBUILD_BUCKET_SOURCE", "").strip()
    if not prefix:
        (args.data / SOURCE_ASTROMETRY_FILE).unlink(missing_ok=True)
        print(f"source_astrometry: no verified bucket route; {SOURCE_ASTROMETRY_FILE} not written "
              "(Test 2 stays NOT_TESTABLE: source astrometry for Eq. 75 not staged)")
        return 0
    receipt = stage(args.data, fetch_bucket.Archive(fetch_bucket.GCS(), prefix))
    print(f"source_astrometry: {receipt['rows']} of {receipt['requested']} sources from "
          f"{len(receipt['files'])} {DATASET} files; parameter sources {receipt['param_source_counts']}, "
          f"NOT_TESTABLE reasons {receipt['not_testable_reasons']}")
    return 0
