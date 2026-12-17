"""Count release-roster overlap using only complete, verified ESA bucket copies."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.count_rvs_overlap import main

    raise SystemExit(main())

import argparse
import json
import re
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from cat1 import fetch_bucket as bucket
from cloud.seed_run import RUNS
from tools.backup_upload import BUCKET
from tools.run_class import RUN_MANIFEST_NAME, require_release_manifest_bytes


STAGING = f"{BUCKET}/v1_release/esa_full_staging"
MAX_ROSTER_BYTES = 64 * 1024**2


def roster_path(run):
    match = re.fullmatch(re.escape(RUNS) + r"([a-zA-Z0-9][a-zA-Z0-9._-]*)(?:/out)?/?", run)
    if not match:
        raise bucket.Unavailable("Expected the private release prefix for a run, optionally ending in /out.")
    return f"{RUNS}{match[1]}/out/candidates/candidates.parquet"


def manifest_path(run):
    match = re.fullmatch(re.escape(RUNS) + r"([a-zA-Z0-9][a-zA-Z0-9._-]*)(?:/out)?/?", run)
    if not match:
        raise bucket.Unavailable("Expected the private release prefix for a run, optionally ending in /out.")
    return f"{RUNS}{match[1]}/out/{RUN_MANIFEST_NAME}"


def check_run_manifest(store, path):
    try:
        body = store.small(path, MAX_ROSTER_BYTES)
        require_release_manifest_bytes(body, source=path)
    except (ValueError, *bucket.ERRORS) as exc:
        raise bucket.Unavailable("Release roster run manifest is missing, unreadable or not a RELEASE run.") from exc


def read_roster(store, path):
    try:
        body = store.small(path, MAX_ROSTER_BYTES)
        with pq.ParquetFile(pa.BufferReader(body)) as parquet:
            schema = parquet.schema_arrow
            if schema.names.count("source_id") != 1 or schema.field("source_id").type != pa.int64():
                raise ValueError("Invalid source_id schema")
            ids = parquet.read(columns=["source_id"])["source_id"]
        if not len(ids) or ids.null_count or pc.min(ids).as_py() <= 0 or pc.count_distinct(ids).as_py() != len(ids):
            raise ValueError("Invalid roster IDs")
    except bucket.ERRORS as exc:
        raise bucket.Unavailable("Release roster is missing, unreadable or invalid.") from exc
    return ids


def matching_sources(archive, product, ids):
    found = set()
    try:
        # Inspect the complete source_id projection, even for regions without any roster target.
        # A nonmatch is conclusive only if every indexed file was verified and read.
        for batch in archive.scan(product, ("source_id",), set()):
            sources = batch["source_id"]
            if sources.null_count or pc.any(pc.less_equal(sources, 0)).as_py():
                raise ValueError("Invalid staged source_id")
            found.update(sources.filter(pc.is_in(sources, value_set=ids)).to_pylist())
    except bucket.ERRORS as exc:
        raise bucket.Unavailable(f"{product} staged source coverage could not be verified.") from exc
    return found


def count(store, run):
    check_run_manifest(store, manifest_path(run))
    ids = read_roster(store, roster_path(run))
    archive = bucket.Archive(store, STAGING)
    rvs = matching_sources(archive, "RvsTwoBodyOrbit", ids)
    nss = matching_sources(archive, "NssTwoBodyOrbit", ids)
    return dict(roster_size=len(ids), rvs_sources=len(rvs), rvs_and_nss_sources=len(rvs & nss),
                rvs_only_sources=len(rvs - nss))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True, help="Private release bucket run prefix")
    args = parser.parse_args(argv)
    try:
        result = count(bucket.GCS(), args.run)
    except bucket.Unavailable as exc:
        # Only the public-facing stage description, never an exception containing IDs or rows.
        print(str(exc), file=sys.stderr)
        return 1
    print(json.dumps(result))
    return 0
