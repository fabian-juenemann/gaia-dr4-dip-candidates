"""Extract the DR4 astrometry of the novelty rosters from the staged complete GaiaSource copy (bucket reads only).

Output: one Parquet with `source_id, ra, dec, pmra, pmdec, ref_epoch` (the columns `cat1.novelty_dr4.read_positions`
reads) plus `esa_file`, for every roster source found, sorted by `source_id`. That Parquet is the `positions` input of the
novelty_dr4 contract (docs/PIPELINE.md, standalone event novelty: "List of DR4 Parquets covering both rosters").
Fail closed: the staged file set must equal the official `_data_file_sizes.txt` list with equal byte sizes, a source in
two files stops the job, and generations are listed again after the scan and must be unchanged. A roster source absent
from GaiaSource stays missing (no row) and is counted in the receipt. Nothing is written to the bucket.
"""

import os
if __name__ == "__main__":
    from tools.positions_extract import main

    raise SystemExit(main())

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

BUCKET = os.environ.get("GAIA_GCS_BUCKET", "your-gcs-bucket")
PREFIX = "v1_release/esa_full_staging/GaiaSource/"
COLUMNS = ["source_id", "ra", "dec", "pmra", "pmdec", "ref_epoch"]
# technical: thread count for column-projected range reads; the output is sorted, so it cannot change a result.
WORKERS = 16


def sha256(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def official_files(sizes_text):
    """Parse ESA `_data_file_sizes.txt` lines `./data/<rel>.parquet<TAB><bytes>` into {object name: bytes}."""
    files = {}
    for line in sizes_text.splitlines():
        if not line.strip():
            continue
        rel, size = line.split("\t")
        if not rel.startswith("./data/") or not rel.endswith(".parquet") or rel in files:
            raise ValueError(f"Unexpected official GaiaSource file entry: {line!r}")
        files[PREFIX + rel.removeprefix("./")] = int(size)
    if not files:
        raise ValueError("Empty official GaiaSource file list")
    return files


def check_staged(official, blobs):
    """Return {name: blob} for the official files; stop on a missing, resized or unknown staged object."""
    staged = {}
    for blob in blobs:
        if blob.name.endswith(".parquet.json") and blob.name.removesuffix(".json") in official:
            continue  # per-file staging receipt of an official file
        if blob.name not in official:
            raise ValueError(f"Unknown object in the staged GaiaSource copy: {blob.name}")
        staged[blob.name] = blob
    if missing := sorted(set(official) - set(staged)):
        raise ValueError(f"{len(missing)} official GaiaSource files are not staged, first {missing[0]}")
    if resized := sorted(name for name, blob in staged.items() if int(blob.size) != official[name]):
        raise ValueError(f"{len(resized)} staged GaiaSource files differ from the official size, first {resized[0]}")
    return staged


def read_ids(paths):
    ids = [pq.read_table(path, columns=["source_id"])["source_id"] for path in paths]
    for column in ids:
        if column.type != pa.int64() or column.null_count:
            raise ValueError("Roster source_id must be non-null int64")
    return pa.chunked_array([chunk for column in ids for chunk in column.chunks], type=pa.int64()).unique()


def scan(open_file, names, ids, workers=WORKERS):
    """Read the projected columns of every file and keep roster rows; stop on a source found twice."""
    def one(name):
        table = pq.read_table(open_file(name), columns=COLUMNS)
        if table.schema.field("source_id").type != pa.int64():
            raise ValueError(f"GaiaSource source_id is not int64 in {name}")
        hit = table.filter(pc.is_in(table["source_id"], value_set=ids))
        return hit.append_column("esa_file", pa.array([name.rsplit("/", 1)[-1]] * hit.num_rows, type=pa.string()))

    with ThreadPoolExecutor(workers) as pool:
        parts = list(pool.map(one, sorted(names)))
    table = pa.concat_tables(parts).sort_by("source_id")
    if len(pc.unique(table["source_id"])) != table.num_rows:
        raise ValueError("A roster source appears in more than one GaiaSource row")
    return table


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--roster", type=Path, action="append", required=True)
    parser.add_argument("--sizes", type=Path, required=True, help="local copy of the staged _index/_data_file_sizes.txt")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        from pyarrow import fs
        from cat1 import fetch_snapshots as snapshots
        from tools.backup_manifest import refuse_upload_root

        refuse_upload_root(args.out, args.receipt)
        for path in (args.out, args.receipt):
            if path.exists():
                raise ValueError(f"Refusing to overwrite {path}")
        store = snapshots.Bucket()
        official = official_files(args.sizes.read_text(encoding="ascii"))
        staged = check_staged(official, store.list(PREFIX + "data/"))
        ids = read_ids(args.roster)
        gcs = fs.GcsFileSystem()
        table = scan(lambda name: gcs.open_input_file(f"{BUCKET}/{name}"), staged, ids)
        again = {blob.name: int(blob.generation) for blob in store.list(PREFIX + "data/") if blob.name in staged}
        if again != {name: int(blob.generation) for name, blob in staged.items()}:
            raise ValueError("The staged GaiaSource copy changed during the scan")
        with args.out.open("xb") as stream:
            pq.write_table(table, stream)
        found = set(table["source_id"].to_pylist())
        receipt = dict(
            tool_sha256=sha256(__file__), sizes_sha256=sha256(args.sizes),
            rosters={str(path): sha256(path) for path in args.roster}, roster_sources=len(ids),
            found=len(found), missing=sorted(set(ids.to_pylist()) - found), files=len(staged),
            generations={name: int(blob.generation) for name, blob in sorted(staged.items())},
            output_sha256=sha256(args.out), output_bytes=args.out.stat().st_size)
        with args.receipt.open("x", encoding="utf-8") as stream:
            json.dump(receipt, stream, indent=1, sort_keys=True)
        print(f"positions {receipt['found']} of {receipt['roster_sources']} sources, {len(staged)} files, "
              f"sha256={receipt['output_sha256']}")
        return 0
    except (OSError, ValueError, KeyError) as exc:
        print(f"positions_extract: {exc}", file=sys.stderr)
        return 2

