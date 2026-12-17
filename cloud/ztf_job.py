"""Prepare a private ZTF DR24 snapshot, or run the fixed target-free pilot."""

if __name__ == "__main__":
    from cloud.ztf_job import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
import math
import os
from pathlib import Path
import re
import time
from types import SimpleNamespace

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.spatial import cKDTree

from cat1 import config, fetch_routed
from cat1.archival import match, run, schema as s
from cat1.archival.adapters import ztf, ztf_hats as hats
from cloud.archival_job import Asset, Store, catalogue_fields, pin, read_json, stage, uri
from cloud.shards import json_bytes, sha
from tools.backup_upload import BUCKET

ROOT = f"{BUCKET}/v1_release/archival/ztf/dr24"


def prefix(run_id, kind):
    if kind not in ("pilot", "snapshot") or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", run_id):
        raise ValueError("Invalid ZTF run kind or name")
    return f"{ROOT}/{kind}/{run_id}"


def now():
    return datetime.now(timezone.utc)


class Output:
    def __init__(self, store, folder, scratch):
        self.store, self.folder, self.scratch = store, folder, scratch
        self.assets = {}

    def put(self, path, *, source=None):
        if path.name in self.assets:
            raise ValueError("Duplicate ZTF output asset")
        dest = f"{self.folder}/{path.name}"
        asset = dict(uri=dest, sha256=sha(path), retrieved_utc=now().isoformat())
        self.store.create(dest, path)
        self.assets[path.name] = dict(asset, **(source or {}))
        return asset

    def json(self, name, obj):
        path = self.scratch / name
        path.write_bytes(json_bytes(obj))
        return self.put(path)

    def complete(self, kind, public, *, inputs=None):
        manifest = self.json("manifest.json", dict(version=1, kind=kind, survey=ztf.SURVEY,
                                                   release=ztf.RELEASE, inputs=inputs,
                                                   source_metadata=public.metadata,
                                                   output_assets=dict(self.assets),
                                                   bytes_read=public.bytes_read))
        return self.json("complete.json", dict(status="COMPLETE", version=1, kind=kind, manifest=manifest,
                                               code_sha=os.environ.get("WORK_CODE_SHA")))


def scan(part, public, *, observe, path=None):
    """Scan once, streaming the projection to a local Parquet file when staging."""
    start, fetched = time.monotonic(), public.bytes_read
    writer, rows = None, 0
    try:
        with public.file(part.path) as stream:
            tag = stream.etag.removeprefix('"').removesuffix('"').lower()
            md5_etag = re.fullmatch(r"[a-f0-9]{32}", tag) is not None
            if hasattr(stream, "md5") and stream.md5 != part.md5:
                raise ValueError("Whole ZTF object does not match its published MD5")
            if md5_etag and tag != part.md5:
                raise ValueError("Single-part ZTF ETag does not match the published MD5")
            for batch in hats.batches(stream):
                if path is not None:
                    if writer is None:
                        writer = pq.ParquetWriter(path, batch.schema, compression="zstd")
                    writer.write_batch(batch)
                observe(batch)
                rows += batch.num_rows
            facts = dict(source_url=hats.URL + part.path, etag=stream.etag, upstream_md5=part.md5,
                         upstream_md5_verified_via_etag=md5_etag, source_bytes=stream.size, rows=rows,
                         member=part.member, order=part.order,
                         pixel=part.pixel, bytes_read=public.bytes_read - fetched,
                         elapsed_seconds=time.monotonic() - start)
    finally:
        if writer is not None:
            writer.close()
    if not rows:
        raise ValueError("Empty ZTF Parquet object advertised by inventory")
    return facts


def check_count(inv, cell, facts):
    got = sum(item["rows"] for item in facts if item["member"] == hats.PRIMARY)
    if got != inv.counts.get(cell, 0):
        raise ValueError("ZTF primary row count differs from the partition inventory")


def pilot(public, output):
    inv = hats.Inventory(public)
    controls = ztf.Controls()
    results = {}
    for label, cell in hats.PILOT_PIXELS.items():
        if cell not in inv.counts:
            raise ValueError("Fixed ZTF pilot partition is absent")
        started = time.monotonic()
        facts = []
        for part in inv.files({cell}):
            def observe(batch):
                if part.member == hats.PRIMARY:
                    for row in batch.to_pylist():
                        if ztf.object_position(row) is not None:
                            controls.add(cell, row, pilot=True)
            facts.append(scan(part, public, observe=observe))
        check_count(inv, cell, facts)
        results[label] = dict(order=cell[0], pixel=cell[1], files=facts,
                              bytes_read=sum(f["bytes_read"] for f in facts),
                              elapsed_seconds=time.monotonic() - started, scatter=controls.pilot(cell))
    output.json("pilot.json", dict(bytes_read=public.bytes_read, partitions=results))
    return output.complete("pilot", public)


def verified_pilot(store, args, scratch):
    source = uri(args.pilot_receipt)
    if not re.fullmatch(re.escape(ROOT) + r"/pilot/[a-z0-9][a-z0-9_-]{0,62}/complete\.json", source):
        raise ValueError("Use a completed private ZTF DR24 pilot")
    receipt = read_json(stage(store, source, pin(args.pilot_sha256), scratch / "pilot-receipt.json"))
    manifest = Asset.parse(receipt["manifest"])
    folder = source.rsplit("/", 1)[0]
    if (receipt.get("status") != "COMPLETE" or receipt.get("kind") != "pilot"
            or receipt.get("version") != 1 or manifest.uri != f"{folder}/manifest.json"):
        raise ValueError("Invalid ZTF pilot receipt")
    data = read_json(stage(store, manifest.uri, manifest.sha256, scratch / "pilot-manifest.json"))
    report = Asset.parse(data["output_assets"]["pilot.json"])
    if (data.get("kind") != "pilot" or data.get("survey") != ztf.SURVEY
            or data.get("release") != ztf.RELEASE or report.uri != f"{folder}/pilot.json"):
        raise ValueError("Invalid ZTF pilot manifest")
    result = read_json(stage(store, report.uri, report.sha256, scratch / "verified-pilot.json"))
    if {key: (value["order"], value["pixel"]) for key, value in result["partitions"].items()} != hats.PILOT_PIXELS:
        raise ValueError("ZTF pilot did not cover the fixed sample")
    return dict(uri=source, sha256=args.pilot_sha256)


def vectors(lon, lat):
    lon, lat = np.deg2rad(lon), np.deg2rad(lat)
    return np.column_stack((np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)))


def same_projection(left, right):
    """Compare Arrow-converted rows exactly, treating paired NaN floats as equal."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(same_projection(value, right[key]) for key, value in left.items())
    if isinstance(left, (list, tuple)):
        return len(left) == len(right) and all(same_projection(a, b) for a, b in zip(left, right, strict=True))
    return left == right or (isinstance(left, float) and math.isnan(left) and math.isnan(right))


class Collect:
    def __init__(self, *, bad_nights=(), crosswalk=None, counterpart_in_scope=None):
        self.hits = defaultdict(dict)
        self.oid_sources = defaultdict(set)
        self.crosswalk = crosswalk
        self.counterpart_in_scope = counterpart_in_scope
        self.bad_nights = frozenset(bad_nights)
        self.controls = ztf.Controls(bad_nights=self.bad_nights)
        self.matched_products = defaultdict(set)
        self.comparison_exclusions = Counter(geometry_conflict=0)

    def finish_cell(self, cell):
        self.controls.prune(cell, self.matched_products.pop(cell, ()))

    def observer(self, part, positions):
        """One vectorized spherical join per batch, then use non-matches as controls."""
        xyz = vectors([pos.ra for pos in positions], [pos.dec for pos in positions])
        tree = cKDTree(xyz) if len(positions) else None
        chord = 2 * math.sin(math.radians(ztf.MATCH_RADIUS / 3600) / 2)

        primary = part.member == hats.PRIMARY
        allowed = self.crosswalk.allowed(part) if primary and self.crosswalk is not None else set()

        def observe(batch):
            # A corrupt background position is neither a match nor a comparison star.
            valid = [(i, row, pos) for i, row in enumerate(batch.select(hats.OBJECT_COLUMNS).to_pylist())
                     if (pos := ztf.object_position(row)) is not None]
            if not valid:
                return
            indices, rows, coords = zip(*valid, strict=True)
            obj_xyz = vectors(*zip(*coords, strict=True))
            hit_lists = tree.query_ball_point(obj_xyz, chord) if tree is not None else [()] * len(rows)
            for index, row, obj, hits in zip(indices, rows, obj_xyz, hit_lists, strict=True):
                field, band, oid = ztf.object_key(row)
                peer = ztf.comparison_candidate(primary=primary, matched=hits, screen=allowed, objectid=row["objectid"],
                                                exclusions=self.comparison_exclusions)
                if not hits and not peer:
                    continue
                in_scope = not hits or self.counterpart_in_scope is None or self.counterpart_in_scope(row)
                if in_scope:
                    row["lightcurve"] = batch["lightcurve"][index].as_py()
                if peer:
                    self.controls.add(part.cell, row)
                for i in hits:
                    pos = positions[i]
                    self.oid_sources[oid].add(pos.source_id)
                    if in_scope:
                        self.matched_products[part.cell].add((field, band))
                    reasons = pos.uncertainty_reasons
                    if pos.uncertain and not reasons:
                        reasons = ("uncertain Gaia position",)
                    if any(np.linalg.norm(x - obj) <= chord for x in pos.neighbours):
                        reasons = (*reasons, ztf.NEAR_NEIGHBOUR)
                    products = self.hits[pos.source_id]
                    key = (field, band, oid)
                    old = products.get(key)
                    if old is not None and (not same_projection(old[0], row) or old[1].member == part.member == hats.PRIMARY):
                        raise ValueError("Conflicting ZTF object or margin duplicate")
                    if old is None or part.member == hats.PRIMARY:
                        products[key] = (row, part, reasons, in_scope)
        return observe

    def resolve(self, source_id, origins):
        products, flags = defaultdict(list), defaultdict(list)
        for (field, band, oid), (row, part, reasons, in_scope) in sorted(self.hits[source_id].items()):
            products[field, band].append((row, part, oid, reasons, in_scope))
        series, curves = [], []
        for (field, band), found in sorted(products.items()):
            if len(found) > 1:
                flags[band].append(dict(field_id=field, objectids=[r[2] for r in found],
                                        reason="multiple objects in the same field and quadrant"))
                continue
            row, part, oid, reasons, in_scope = found[0]
            if len(self.oid_sources[oid]) != 1:
                flags[band].append(dict(field_id=field, objectids=[oid], reason="ZTF object matches multiple candidate targets"))
                continue
            if not in_scope:
                continue
            curve = ztf.normalize(source_id, row, origins[part], bad_nights=self.bad_nights)
            if not len(curve):
                continue
            summary = ztf.photometry_summary(row, bad_nights=self.bad_nights)
            comp = self.controls.compare(part.cell, field, band, None if summary is None else summary[0])
            floor = ztf.comparison_floor(comp, None if summary is None else summary[0],
                                         screened=self.crosswalk is not None)
            series.append(dict(objectid=oid, field_id=field, instrument_band=band,
                               partition_order=part.order, partition_pixel=part.pixel,
                               target_mag=None if summary is None else summary[0],
                               association_uncertain=bool(reasons), association_reasons=list(reasons),
                               **(comp | floor)))
            curves.append(curve)
        return dict(series=series, flags=dict(flags)), curves


def split_outputs(output, targets, collect, origins, shard_count):
    contexts, windows, shards = {}, [], defaultdict(list)
    for sid in sorted({target.source_id for target in targets}):
        ctx, tables = collect.resolve(sid, origins)
        contexts[str(sid)] = ctx
        shard_index = next(i for i in range(shard_count) if run.Shard(i, shard_count).includes(sid))
        shards[shard_index].extend(tables)
        for item, table in zip(ctx["series"], tables, strict=True):
            field_id, band = item["field_id"], item["instrument_band"]
            times = ztf.coverage_times(table)
            windows.append(ztf.coverage_row(sid, field_id, band, min(times), max(times), item["target_mag"],
                                            item["comparison_scatter_fraction"]))

    def write(name, table):
        path = output.scratch / name
        pq.write_table(table, path, compression="zstd")
        return output.put(path)

    context = output.json("context.json", contexts)
    coverage = write("coverage.parquet", pa.Table.from_pylist(windows, schema=s.COVERAGE))
    curves, native = [], []
    for i in range(shard_count):
        table = pa.concat_tables(shards[i]) if shards[i] else pa.Table.from_pylist([], schema=ztf.NATIVE)
        native.append(write(f"native-{i:05d}.parquet", table))
        curves.append(write(f"curves-{i:05d}.parquet", table.select(s.LIGHT_CURVE.names)))
    output.json("survey.json", dict(shard_count=shard_count, survey=ztf.SURVEY,
                                    files=dict(coverage=coverage, curves=curves, context=context), native=native))


def snapshot_comparison(record, store, scratch, objects):
    from cat1.calibration import inputs as calibration
    from cloud.ztf_ka_job import ComparisonCrosswalk

    names = ("comparison_crosswalk", "candidates", "campaign", "pool")
    assets = {name: Asset.parse(record.get(name)) for name in names}
    quality = record.get("bad_nights")
    if quality != ztf.NO_BAD_NIGHTS:
        assets["bad_nights"] = Asset.parse(quality)
    comparison = dict(rule=ztf.COMPARISON_RULE, excluded_object_count=0,
                      **{f"{name}_sha256": asset.sha256 for name, asset in assets.items()})
    comparison.setdefault("bad_nights_sha256", ztf.NO_BAD_NIGHTS)
    expected = ztf.validate_comparison_inputs(config.ARCHIVAL_RULE["ka_passes"]["ztf"].get("comparison_inputs"))
    # Refuse different inputs before reading even their ID columns.
    ztf.require_comparison_inputs(config.ARCHIVAL_RULE, comparison | {
        "excluded_object_count": expected["excluded_object_count"]})
    paths = {name: stage(store, asset.uri, asset.sha256, scratch / name) for name, asset in assets.items()}
    roster = {s.source_id(row["source_id"]) for name in ("candidates", "campaign")
              for row in calibration.rows(paths[name], ("source_id",))}
    pool_ids = set(calibration.unique(calibration.rows(paths["pool"], ("source_id",))))
    crosswalk = ComparisonCrosswalk(paths["comparison_crosswalk"], objects, roster, roster | pool_ids)
    comparison["excluded_object_count"] = len(crosswalk.peer_denied)
    ztf.require_comparison_inputs(config.ARCHIVAL_RULE, comparison)
    nights = ztf.bad_night_mask(read_json(paths["bad_nights"])) if "bad_nights" in paths else ()
    return crosswalk, nights, comparison


def snapshot(output, args, store):
    from cat1.calibration import inputs as calibration
    from cloud.ztf_ka_job import METADATA, home_cell, native_cell, review_route, sums

    match.require_approved(config.ARCHIVAL_RULE, "ZTF")
    area = calibration.validate_ka_area(config.ARCHIVAL_RULE["ka_passes"]["ztf"].get("ka_area"))
    selected = {tuple(cell) for cell in area["cells"]}
    scratch = output.scratch
    pilot_ref = verified_pilot(store, args, scratch)
    input_ref = dict(uri=uri(args.inputs), sha256=pin(args.inputs_sha256))
    record = read_json(stage(store, input_ref["uri"], input_ref["sha256"], scratch / "inputs.json"))
    objects = record.get("complete_files")
    if (not isinstance(objects, dict) or not METADATA < objects.keys()
            or any(not isinstance(obj, dict) or set(obj) != {"bytes", "md5"}
                   or type(obj["bytes"]) is not int or obj["bytes"] <= 0
                   or not isinstance(obj["md5"], str) or not calibration.MD5.fullmatch(obj["md5"])
                   for obj in objects.values())):
        raise ValueError("Production ZTF needs the sizes and MD5s of complete staged bucket files")
    for key in objects.keys() - METADATA:
        native_cell(key)
    crosswalk, nights, comparison = snapshot_comparison(record, store, scratch, objects)
    used = SimpleNamespace(metadata=[], bytes_read=0)

    @contextmanager
    def whole_file(key):
        if key not in objects:
            raise ValueError("Missing complete staged ZTF bucket file pin")
        expected = objects[key]
        if used.bytes_read + expected["bytes"] > args.max_bytes:
            raise ValueError("Complete staged ZTF bucket read exceeds the byte cap")
        source = f"{ROOT}/complete-files/{key}"
        path = scratch / "complete-native-file"
        try:
            store.download(source, path)
            actual = sums(path)
            if any(actual[name] != expected[name] for name in ("bytes", "md5")):
                raise ValueError("Complete staged ZTF bucket file size or MD5 mismatch")
            used.bytes_read += actual["bytes"]
            used.metadata.append(dict(uri=source, **actual))
            yield path, dict(object_path=source, checksum=f'sha256:{actual["sha256"]}',
                             retrieved_utc=now(), served_by=s.BUCKET_COPY)
        finally:
            path.unlink(missing_ok=True)

    def metadata(key):
        with whole_file(key) as (path, _):
            return path.read_text(encoding="utf-8")

    assets = {name: Asset.parse(record[name]) for name in ("events", "gaia_fields", "gaia_fields_receipt")}
    paths = {name: stage(store, asset.uri, asset.sha256, scratch / name) for name, asset in assets.items()}
    targets = run.select_targets(pq.read_table(paths["events"]), run.Shard(0, 1))
    fields = catalogue_fields(paths["gaia_fields"], paths["gaia_fields_receipt"], {t.source_id for t in targets})
    inv = hats.Inventory(SimpleNamespace(get=metadata))
    positions = {}
    for target in {t.source_id: t for t in targets if t.ra is not None}.values():
        field = fields.get(target.source_id)
        if field is None:
            continue
        if (field.target["ra"], field.target["dec"]) != (target.ra, target.dec):
            raise ValueError("ZTF target and staged GaiaSource centre disagree")
        position = ztf.Position.from_field(target, field)
        positions[target.source_id] = position
    routes, _ = review_route(inv, positions, fields, dict(area=area, objects=objects))
    collect = Collect(bad_nights=nights, crosswalk=crosswalk,
                      counterpart_in_scope=lambda row: home_cell(inv, *ztf.object_position(row)) in selected)
    origins = {}
    for cell, positions in sorted(routes.items()):
        if not positions:
            continue
        facts = []
        for part in inv.files({cell}):
            observe = collect.observer(part, positions)
            with whole_file(part.path) as (path, origin), pq.ParquetFile(path) as parquet:
                for batch in hats.batches(parquet):
                    observe(batch)
                facts.append(dict(member=part.member, rows=parquet.metadata.num_rows))
                origins[part] = origin
        check_count(inv, cell, facts)
        collect.finish_cell(cell)
    split_outputs(output, targets, collect, origins, args.shard_count)
    return output.complete("snapshot", used, inputs=dict(
        pilot=pilot_ref, snapshot_inputs=input_ref, gaia_assets={name: record[name] for name in assets},
        comparison_inputs=comparison, comparison_exclusions=dict(collect.comparison_exclusions), ka_area=area))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="kind", required=True)
    for kind in ("pilot", "snapshot"):
        sub = subs.add_parser(kind)
        sub.add_argument("--run-id", required=True)
        sub.add_argument("--max-bytes", type=int, required=True)
        sub.add_argument("--work-dir", type=Path)
        if kind == "snapshot":
            sub.add_argument("--inputs", required=True)
            sub.add_argument("--inputs-sha256", required=True)
            sub.add_argument("--pilot-receipt", required=True)
            sub.add_argument("--pilot-sha256", required=True)
            sub.add_argument("--shard-count", type=int, required=True)
    args = parser.parse_args(argv)
    if args.kind == "snapshot":
        match.require_approved(config.ARCHIVAL_RULE, "ZTF")  # Before I/O, including creation of clients.
        if args.shard_count <= 0:
            parser.error("--shard-count must be positive")
    root = prefix(args.run_id, args.kind)
    with fetch_routed.private_workspace(prefix="ztf-", base=args.work_dir) as tmp:
        store = Store()
        output = Output(store, root, Path(tmp))
        completed = (pilot(hats.Public(args.max_bytes, selective=False), output) if args.kind == "pilot" else
                     snapshot(output, args, store))
    print(json_bytes(completed).decode(), end="")
    return 0
