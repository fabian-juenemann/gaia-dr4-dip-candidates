"""Build complete catalogue-epoch TAP-equivalent 45 arcsec GaiaSource cones."""

if __name__ == "__main__":
    from cat1.campaign57k_fields import main

    raise SystemExit(main())

import argparse
from collections import defaultdict
from contextlib import contextmanager
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from scipy.spatial import cKDTree

from cloud.shards import json_bytes, sha
from . import artefact_tests as tests, campaign57k_inputs as inputs, esa_neighbours as sky
from . import fetch_esa_full as full
from .fetch_esa import FIELD_RADIUS_DEG


ROOT = "v1_release/campaign57k_inputs"
FIELD = f"{ROOT}/fields.parquet"
RECEIPT = f"{ROOT}/fields.json"
SCHEMA = pa.schema(list(tests.FIELD.items()))
CATALOGUE = [name for name in SCHEMA.names if name != "target_source_id"]
PRODUCT = full.PRODUCTS["GaiaSource"]
PRODUCT_KEY = f"v1_release/esa_full_staging/{PRODUCT.name}"
RADIUS = np.deg2rad(FIELD_RADIUS_DEG)


def local_index(snapshot, product):
    root = f"v1_release/esa_full_staging/{product.name}/_index"
    bodies = {name: snapshot.body(f"{root}/{name}") for name in full.INDEX_NAMES}
    regions = full.parse_indexes(bodies, product)
    return regions, {name: snapshot.used[f"{root}/{name}"]["sha256"] for name in bodies}


def verify_record(file, record):
    full.validate_stage_receipt(record, file)


@contextmanager
def local_original(snapshot, file):
    key = f"v1_release/esa_full_staging/{file.product.name}/{file.path}"
    record = inputs.json_object(snapshot.body(key + ".json"))
    verify_record(file, record)
    with (snapshot.root / key).open("rb") as stream:
        snapshot.verify(key, stream, record)
        if snapshot.used[key] != {name: record[name] for name in ("generation", "sha256")}:
            raise ValueError(f"Staged receipt refers to a different generation or SHA-256 for {key}")
        yield stream, record


def catalogue_batches(stream, ids=None):
    with pq.ParquetFile(stream) as parquet:
        schema = parquet.schema_arrow
        if (len(set(schema.names)) != len(schema) or not set(CATALOGUE) <= set(schema.names)
                or schema.field("source_id").type != pa.int64()
                or any(schema.field(name).type != pa.float64() for name in ("ra", "dec"))
                or any(not pa.types.is_floating(schema.field(name).type) for name in CATALOGUE[1:])):
            raise ValueError("Invalid GaiaSource astrometry/photometry schema")
        groups = list(full.candidate_groups(parquet, ids)) if ids is not None else None
        yield from parquet.iter_batches(columns=CATALOGUE, row_groups=groups)


class Cones:
    def __init__(self, centres):
        self.ids = np.array(sorted(centres), dtype=np.int64)
        self.tree = cKDTree(sky.unit_vectors(*np.array([centres[sid] for sid in self.ids]).T))

    def pairs(self, batch):
        ra, dec = (batch[name].to_numpy(zero_copy_only=False) for name in ("ra", "dec"))
        usable = np.flatnonzero(sky.valid_positions(ra, dec))
        xyz = sky.unit_vectors(ra[usable], dec[usable])
        chord = 2 * np.sin(RADIUS / 2) + sky.ANGLE_EPS
        distance, _ = self.tree.query(xyz, distance_upper_bound=chord)
        indices = np.flatnonzero(np.isfinite(distance))
        hits = self.tree.query_ball_point(xyz[indices], chord)
        for i, centres in zip(indices, hits, strict=True):
            points = self.tree.data[centres]
            angle = np.arctan2(np.linalg.norm(np.cross(xyz[i], points), axis=1), points @ xyz[i])
            for sid in self.ids[np.asarray(centres, dtype=np.int64)[angle <= RADIUS + sky.ANGLE_EPS]]:
                yield int(usable[i]), int(sid)


def build_fields(out, targets, target_sha, regions, hashes, originals):
    """originals(files) yields (indexed file, complete verified stream, stage receipt) in order."""
    out.mkdir(parents=True, exist_ok=True)
    field, receipt = out / "fields.parquet", out / "fields.json"
    if field.exists() or receipt.exists():
        raise ValueError("Choose a fresh field build directory")
    all_files = [file for region in sorted(regions) for file in regions[region]]
    centres, first = {}, {}
    routed = inputs.route(targets, regions)
    by_file = {file.path: ids for region, ids in routed.items() for file in regions[region]}

    def checked(files):
        for file, (served, stream, record) in zip(files, originals(files), strict=True):
            if file != served:
                raise ValueError("GaiaSource delivery is not in indexed file order")
            verify_record(file, record)
            yield file, stream, record

    seen_targets = set()
    for file, stream, record in checked([file for file in all_files if file.path in by_file]):
        first[file.path] = record
        ids = by_file[file.path]
        id_array = pa.array(ids, type=pa.int64())
        for batch in catalogue_batches(stream, ids):
            selected = batch.select(["source_id", "ra", "dec"]).filter(pc.is_in(batch["source_id"], value_set=id_array))
            for row in selected.to_pylist():
                sid, ra, dec = (row[name] for name in ("source_id", "ra", "dec"))
                if sid in seen_targets:
                    raise ValueError(f"Duplicate GaiaSource target {sid}")
                seen_targets.add(sid)
                if ra is not None and dec is not None and sky.valid_positions(ra, dec):
                    centres[sid] = (ra, dec)

    # Do not prune by source-ID cells: those do not bound the catalogue-epoch positions.
    cones = Cones(centres) if centres else None
    records, self_rows, count = {}, set(), 0
    temporary = field.with_suffix(".tmp")
    try:
        with pq.ParquetWriter(temporary, SCHEMA, compression="zstd") as writer:
            for file, stream, record in checked(all_files):
                if file.path in first and record != first[file.path]:
                    raise ValueError(f"GaiaSource generation or receipt changed between passes: {file.path}")
                records[file.path] = record
                for batch in catalogue_batches(stream):
                    hits = list(cones.pairs(batch)) if cones is not None else []
                    if not hits:
                        continue
                    found = pa.Table.from_batches([batch.take([i for i, _ in hits])])
                    ids = [sid for _, sid in hits]
                    source_ids = found["source_id"].to_pylist()
                    for target, source in zip(ids, source_ids, strict=True):
                        if source is None or source <= 0:
                            raise ValueError("Invalid GaiaSource identity in a field")
                        if target == source:
                            if target in self_rows:
                                raise ValueError(f"Duplicate GaiaSource field centre {target}")
                            self_rows.add(target)
                    found = found.append_column("target_source_id", pa.array(ids, type=pa.int64()))
                    writer.write_table(found.select(SCHEMA.names).cast(SCHEMA))
                    count += len(hits)
        if self_rows != centres.keys():
            raise ValueError("Field pass did not reproduce every catalogue centre")
        temporary.replace(field)
    finally:
        temporary.unlink(missing_ok=True)
    record = dict(version=1, status="COMPLETE", radius_arcsec=FIELD_RADIUS_DEG * 3600,
                  target_sha256=target_sha, source_index_sha256=hashes, source_files=records,
                  targets_without_centres=sorted(set(targets) - centres.keys()), rows=count, field_sha256=sha(field))
    full.write_json(receipt, record)
    return record


def read_fields(snapshot, targets, selected_ids):
    record = inputs.json_object(snapshot.body(RECEIPT))
    regions, hashes = local_index(snapshot, PRODUCT)
    expected = dict(version=1, status="COMPLETE", radius_arcsec=FIELD_RADIUS_DEG * 3600,
                    target_sha256=snapshot.used[inputs.TARGET]["sha256"], source_index_sha256=hashes)
    files = {f.path: f for entries in regions.values() for f in entries}
    rows_without = record.get("targets_without_centres")
    originals = record.get("source_files")
    if (json_bytes({k: record.get(k) for k in expected}) != json_bytes(expected)
            or not isinstance(originals, dict) or originals.keys() != files.keys()
            or not isinstance(rows_without, list) or any(type(sid) is not int or sid not in targets for sid in rows_without)
            or rows_without != sorted(set(rows_without))):
        raise ValueError("Invalid or incomplete 45 arcsec field receipt")
    for path, file in files.items():
        verify_record(file, originals[path])

    sources, fields = {}, defaultdict(dict)
    selected = pa.array(sorted(selected_ids), type=pa.int64())
    allowed = pa.array(sorted(targets), type=pa.int64())
    with (snapshot.root / FIELD).open("rb") as stream:
        snapshot.verify(FIELD, stream)
        with pq.ParquetFile(stream) as parquet:
            if (parquet.schema_arrow != SCHEMA or type(record.get("rows")) is not int
                    or parquet.metadata.num_rows != record["rows"]
                    or snapshot.used[FIELD]["sha256"] != record.get("field_sha256")):
                raise ValueError("45 arcsec field does not match its schema or receipt")
            for batch in parquet.iter_batches():
                target, source = batch["target_source_id"], batch["source_id"]
                if target.null_count or source.null_count or pc.any(pc.less_equal(source, 0)).as_py():
                    raise ValueError("Invalid field identities")
                if not pc.all(pc.is_in(target, value_set=allowed)).as_py():
                    raise ValueError("Foreign field target")
                keep = pc.or_(pc.equal(target, source), pc.is_in(target, value_set=selected))
                for row in batch.filter(keep).to_pylist():
                    sid, neighbour = row["target_source_id"], row["source_id"]
                    if sid == neighbour:
                        if sid in sources or not sky.valid_positions(tests.scalar(row["ra"]), tests.scalar(row["dec"])):
                            raise ValueError("Invalid or repeated field centre")
                        sources[sid] = row
                    elif neighbour in fields[sid]:
                        raise ValueError("Duplicate target and neighbour pair")
                    else:
                        fields[sid][neighbour] = row
    if sources.keys() != set(targets) - set(rows_without) or fields.keys() - sources.keys():
        raise ValueError("45 arcsec field coverage differs from its receipt")
    return sources, fields


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--pins", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    snapshot = inputs.Snapshot(args.root, args.pins)
    targets = inputs.read_targets(snapshot)
    regions, hashes = local_index(snapshot, PRODUCT)

    def originals(files):
        for file in files:
            with local_original(snapshot, file) as (stream, record):
                yield file, stream, record

    build_fields(args.out, targets, snapshot.used[inputs.TARGET]["sha256"], regions, hashes, originals)
