"""Descriptive Gaia DR4 binary and eclipsing-binary membership per source (ebcol1, from ebmatch1).

Reads only the checksum-verified ESA bulk copies under v1_release/esa_full_staging through
cat1.fetch_bucket.Archive. Every requested source must fall in an indexed region of every product
(Archive.raw raises otherwise), so an absent row is a negative match in a fully read region, never
missing data shown as "no".

Descriptive only: no tier, test, threshold, score or ordering reads these columns
(guard: tests/test_dr4_binary.py). Absence from these DR4 tables is not evidence that a star is single.
"""

if __name__ == "__main__":
    from cat1.dr4_binary import main

    raise SystemExit(main())

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


OUT_FILE = "dr4_binary.parquet"
SUMMARY_FILE = "dr4_binary_summary.json"
# Columns read per ESA product, as in research/ebmatch1_report.md section "Inputs".
READ = {
    "VariEclipsingBinary": ("source_id", "frequency"),
    "NssTwoBodyOrbit": ("source_id", "solution_type"),
    "VariClassifierResult": ("source_id", "classifier_name", "classifier_best_class_name"),
    "GaiaSource": ("source_id", "astrometry_origin"),
}
# Rule 28: the raw ESA best-class string for eclipsing binaries. Source: research/ebmatch1_report.md section 3
# (ECL is the most frequent VariClassifierResult classifier_best_class_name among the run-list stars and agrees
# with GaiaSource phot_variable_best_class = ECL for the same 23,764 sources); the embedded IVOA header names the
# column "Name of the best class from this classifier" and does not define the codes. Descriptive only: it sets
# a descriptive column and cannot change any tier, test or released count other than this column's own.
ECL_CLASS = "ECL"
# technical: thread count for per-region range reads (I/O bound); ebmatch1 used 32 on the same box. It changes
# only wall time, never a row, since every region's rows are concatenated and filtered by source_id.
READ_THREADS = 32

HEADER = {
    "VariEclipsingBinary": "This table describes the properties of the eclipsing binaries resulting from the "
                           "variability analysis.",
    "frequency": "Frequency of geometric model of the eclipsing binary light curve",
    "NssTwoBodyOrbit": "This table contains non-single-star orbital models for sources compatible with an orbital "
                       "two-body solution. This covers astrometric binaries, spectroscopic binaries, eclipsing "
                       "binaries and certain combinations thereof.",
    "solution_type": "NSS model adopted",
    "VariClassifierResult": "Table with supervised variability classification results of all classifiers.",
    "classifier_best_class_name": "Name of the best class from this classifier",
    "astrometry_origin": "Flag indicating which module provided the astrometry for this source",
}
DESCRIPTIVE = ("Descriptive only; not used by any test or tier. "
               "Absence from these DR4 tables is not evidence that a star is single.")
SOURCE = "Verified ESA bulk copy, v1_release/esa_full_staging, via cat1.dr4_binary"
COLUMNS = {
    "gaia_dr4_veb": ("boolean", "True when the source has a VariEclipsingBinary row (IVOA header: "
                     f"\"{HEADER['VariEclipsingBinary']}\"). {DESCRIPTIVE}", f"VariEclipsingBinary. {SOURCE}"),
    "gaia_dr4_veb_period_d": ("d", "1 / frequency of the VariEclipsingBinary row (IVOA header for frequency, "
                              f"unit d**-1: \"{HEADER['frequency']}\"). Derived here; the table has no period "
                              f"column. Empty when the source has no row. {DESCRIPTIVE}",
                              f"VariEclipsingBinary.frequency. {SOURCE}"),
    "gaia_dr4_nss_solution_types": ("", "Sorted, semicolon-joined raw ESA solution_type values of all "
                                    "NssTwoBodyOrbit solutions of the source (IVOA header for the table: "
                                    f"\"{HEADER['NssTwoBodyOrbit']}\"; for solution_type: "
                                    f"\"{HEADER['solution_type']}\"). Empty when none. {DESCRIPTIVE}",
                                    f"NssTwoBodyOrbit.solution_type. {SOURCE}"),
    "gaia_dr4_vcr_ecl": ("boolean", f"True when classifier_best_class_name is {ECL_CLASS} for any classifier in "
                         f"VariClassifierResult (IVOA header for the table: \"{HEADER['VariClassifierResult']}\"; "
                         f"for the column: \"{HEADER['classifier_best_class_name']}\"). {DESCRIPTIVE}",
                         f"VariClassifierResult. {SOURCE}"),
    "gaia_dr4_astrometry_origin": ("", "Raw ESA GaiaSource astrometry_origin value (IVOA header: "
                                   f"\"{HEADER['astrometry_origin']}\"). The header does not define the codes. "
                                   f"{DESCRIPTIVE}", f"GaiaSource.astrometry_origin. {SOURCE}"),
    "gaia_dr4_known_binary_any": ("boolean", "gaia_dr4_veb or a non-empty gaia_dr4_nss_solution_types or "
                                  "gaia_dr4_vcr_ecl (union of research/ebmatch1_report.md section 5 row 1). "
                                  f"{DESCRIPTIVE}", f"Derived from the three columns above. {SOURCE}"),
}
SCHEMA = pa.schema([
    ("source_id", pa.int64()),
    ("gaia_dr4_veb", pa.bool_()),
    ("gaia_dr4_veb_period_d", pa.float64()),
    ("gaia_dr4_nss_solution_types", pa.string()),
    ("gaia_dr4_vcr_ecl", pa.bool_()),
    ("gaia_dr4_astrometry_origin", pa.string()),
    ("gaia_dr4_known_binary_any", pa.bool_()),
])
assert tuple(SCHEMA.names[1:]) == tuple(COLUMNS)


def read_product(arch, product, ids, threads=READ_THREADS):
    """All rows of `product` for `ids` from verified files; raises bucket.Unavailable on any gap."""
    from . import fetch_bucket as bucket, fetch_bulk as bulk  # lazy: cat1.ai_review imports this module

    names = list(READ[product])
    regions = arch.index(product).regions
    by_region = defaultdict(list)
    for sid in ids:
        region = bulk.longest_region(sid, regions)
        if region is None:
            raise bucket.Unavailable(f"No indexed {product} region for {sid}")
        by_region[region].append(sid)

    def one(item):
        touched = set()
        return list(arch.raw(product, item[1], names, touched)), touched

    tables, files = [], set()
    with ThreadPoolExecutor(threads) as pool:
        for tabs, touched in pool.map(one, sorted(by_region.items())):
            tables += tabs
            files |= touched
    schema = pa.schema([(name, pa.int64() if name == "source_id" else pa.string()) for name in names])
    if product == "VariEclipsingBinary":
        schema = schema.set(1, pa.field("frequency", pa.float64()))
    if any(t.schema.field("source_id").type != pa.int64() for t in tables):
        raise ValueError(f"{product}: source_id is not int64")
    table = pa.concat_tables([t.select(names).cast(schema) for t in tables]) if tables else schema.empty_table()
    table = table.filter(pc.is_in(table["source_id"], value_set=pa.array(ids, pa.int64())))
    return table, sorted((f.path, f.generation, f.md5) for f in files), len(by_region)


def per_star(ids, veb, nss, vcr, gs):
    """One row per id; raises on rows that cannot give one unambiguous value."""
    from .fetch_bucket import Unavailable

    period, origin = {}, {}
    for sid, frequency in zip(veb["source_id"].to_pylist(), veb["frequency"].to_pylist(), strict=True):
        if sid in period:
            raise ValueError(f"{sid}: more than one VariEclipsingBinary row")
        period[sid] = 1.0 / frequency if frequency is not None and math.isfinite(frequency) and frequency > 0 else None
    types = defaultdict(set)
    for sid, kind in zip(nss["source_id"].to_pylist(), nss["solution_type"].to_pylist(), strict=True):
        if not kind:
            raise ValueError(f"{sid}: NssTwoBodyOrbit solution without solution_type")
        types[sid].add(kind)
    ecl = {sid for sid, best in zip(vcr["source_id"].to_pylist(), vcr["classifier_best_class_name"].to_pylist(),
                                    strict=True) if best == ECL_CLASS}
    for sid, value in zip(gs["source_id"].to_pylist(), gs["astrometry_origin"].to_pylist(), strict=True):
        if sid in origin:
            raise ValueError(f"{sid}: more than one GaiaSource row")
        origin[sid] = value
    missing = [sid for sid in ids if sid not in origin]
    if missing:
        raise Unavailable(f"{len(missing)} sources have no GaiaSource row, first {missing[0]}")
    rows = []
    for sid in ids:
        row = dict(source_id=sid, gaia_dr4_veb=sid in period, gaia_dr4_veb_period_d=period.get(sid),
                   gaia_dr4_nss_solution_types=";".join(sorted(types[sid])) if sid in types else None,
                   gaia_dr4_vcr_ecl=sid in ecl, gaia_dr4_astrometry_origin=origin[sid])
        row["gaia_dr4_known_binary_any"] = row["gaia_dr4_veb"] or sid in types or row["gaia_dr4_vcr_ecl"]
        rows.append(row)
    return pa.Table.from_pylist(rows, schema=SCHEMA)


def counts(table):
    rows = table.to_pylist()
    return {
        "denominator": len(rows),
        "gaia_dr4_veb": sum(r["gaia_dr4_veb"] for r in rows),
        "gaia_dr4_veb_with_period": sum(r["gaia_dr4_veb_period_d"] is not None for r in rows),
        "gaia_dr4_nss_any": sum(r["gaia_dr4_nss_solution_types"] is not None for r in rows),
        "gaia_dr4_vcr_ecl": sum(r["gaia_dr4_vcr_ecl"] for r in rows),
        "gaia_dr4_known_binary_any": sum(r["gaia_dr4_known_binary_any"] for r in rows),
        "complement": sum(not r["gaia_dr4_known_binary_any"] for r in rows),
    }


def roster_ids(candidates, table12=None):
    """Distinct int64 source_ids of the candidate roster plus, when given, the old Table 12 rows."""
    column = pq.read_table(candidates, columns=["source_id"])["source_id"]
    if column.type != pa.int64() or column.null_count:
        raise ValueError(f"{candidates}: source_id must be non-null int64")
    roster = set(column.to_pylist())
    extra = set()
    if table12 is not None:
        with Path(table12).open(encoding="utf-8-sig", newline="") as handle:
            for row in csv.DictReader(handle):
                text = row["gaia_dr4_source_id"]
                if not text.isdecimal():
                    raise ValueError(f"{table12}: non-decimal gaia_dr4_source_id {text!r}")
                extra.add(int(text))
    return sorted(roster), sorted(extra - roster)


def build(arch, roster, extra=(), threads=READ_THREADS):
    ids = sorted(set(roster) | set(extra))
    reads, started = {}, time.monotonic()
    for product in READ:
        t0 = time.monotonic()
        table, files, regions = read_product(arch, product, ids, threads)
        reads[product] = dict(table=table, files=files, regions=regions, rows=table.num_rows,
                              seconds=round(time.monotonic() - t0, 1))
    table = per_star(ids, *(reads[p]["table"] for p in READ))
    in_roster = pc.is_in(table["source_id"], value_set=pa.array(roster, pa.int64()))
    summary = {
        "descriptive_only": DESCRIPTIVE,
        "code_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "ecl_class": ECL_CLASS,
        "products": {p: {k: v for k, v in r.items() if k not in ("table", "files")} | {"files": len(r["files"])}
                     for p, r in reads.items()},
        "files_read": [[p, *f] for p, r in reads.items() for f in r["files"]],
        "counts_roster": counts(table.filter(in_roster)),
        "counts_all_rows": counts(table),
        "read_seconds": round(time.monotonic() - started, 1),
    }
    return table, summary


def write(out, table, summary):
    out.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, out / OUT_FILE)
    summary = dict(summary, parquet_sha256=hashlib.sha256((out / OUT_FILE).read_bytes()).hexdigest())
    (out / SUMMARY_FILE).write_text(json.dumps(summary, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    return summary


def load(path, ids):
    """Per-source rows for every id; raises when the file or any id is missing (fail closed)."""
    path = Path(path)
    if not path.is_file():
        raise ValueError(f"{path}: Gaia DR4 binary columns not built (run python -m cat1.dr4_binary)")
    table = pq.read_table(path)
    if table.schema != SCHEMA:
        raise ValueError(f"{path}: schema does not match cat1.dr4_binary.SCHEMA")
    rows = {row.pop("source_id"): row for row in table.to_pylist()}
    missing = sorted(set(ids) - rows.keys())
    if missing:
        raise ValueError(f"{path}: {len(missing)} sources lack Gaia DR4 binary columns, first {missing[0]}")
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--candidates", type=Path, required=True,
                        help="Parquet with int64 source_id (D/candidates/candidates.parquet or the run list)")
    parser.add_argument("--table12", type=Path, help="old Table 12 CSV whose gaia_dr4_source_id rows are added")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--bucket-prefix", default=os.environ.get("REBUILD_BUCKET_SOURCE", "").strip())
    parser.add_argument("--threads", type=int, default=READ_THREADS)
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    if not args.bucket_prefix:
        parser.error("no verified bucket route: set --bucket-prefix or REBUILD_BUCKET_SOURCE")
    from . import fetch_bucket as bucket

    roster, extra = roster_ids(args.candidates, args.table12)
    arch = bucket.Archive(bucket.GCS(), args.bucket_prefix, workers=4)
    table, summary = build(arch, roster, extra, args.threads)
    summary = write(args.out, table, summary)
    print(json.dumps({"counts_roster": summary["counts_roster"], "counts_all_rows": summary["counts_all_rows"],
                      "read_seconds": summary["read_seconds"]}))
    return 0
