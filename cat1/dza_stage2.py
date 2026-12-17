"""Read-only bucket reader for DZA stage-2 (G8) AF and epoch-astrometry rows."""

if __name__ == "__main__":
    from cat1.dza_stage2 import main

    raise SystemExit(main())

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import sys
import threading

import pyarrow as pa

from tools.backup_upload import release_prefix
from tools.run_class import RUN_CLASS_RELEASE
from . import AcquisitionProgress, egress, esa_gaps, fetch_bucket as bucket, fetch_bulk as bulk, fetch_esa as esa


DZA_STAGE2_PRODUCTS = {"af": "EpochPhotometryCcd", "ast": "EpochAstrometry"}
ENV_SOURCE = "REBUILD_DZA_STAGE2_SOURCE"
ENV_PLAN_SOURCE = "REBUILD_DZA_STAGE2_PLAN_SOURCE"
# technical: Gaia HEALPix level-12 region code depth (base pixel 0..11 in hex 0-9AB plus up to 12
# quadtree digits 0-3, matching fetch_bulk.region_code and fetch_dza.REGION); invalid codes raise
# IntegrityError and stop the job without writing any data value.
REGION_RE = re.compile(r"[0-9AB][0-3]{0,12}")
# technical: reuse fetch_bucket.MAX_FOOTER (64 MiB) to bound single streamed stage-2 JSON
# manifest/checkpoint/payload reads; hitting the cap aborts with an error and cannot change data.
MAX_OBJECT_BYTES = bucket.MAX_FOOTER
# technical: conservative upper bound (256 KiB/source) above the measured 100-source real pilot
# payload JSON maximum (af 39..154 KB, ast 59..229 KB, review r492) used solely for the manifest
# pre-check against MAX_OBJECT_BYTES; exceeding it aborts with IntegrityError and writes no data.
PAYLOAD_BYTES_PER_SOURCE_ESTIMATE = 256 * 1024


class IntegrityError(bucket.Unavailable):
    """Manifest, checkpoint, payload, receipt, or schema mismatch in DZA stage-2 output."""


def missing_tile_reason(product, region):
    return f"Missing DZA stage 2 manifest tile for {product} region {region}."


def missing_checkpoint_reason(product, tile_id):
    return f"Missing DZA stage 2 checkpoint for {product} tile {tile_id}."


def absent_receipt_reason(product, tile_id):
    return f"Absent DZA stage 2 receipt for {product} tile {tile_id}."


def failed_receipt_reason(product, tile_id, detail=None):
    suffix = f": {detail}" if detail else ""
    return f"Failed DZA stage 2 receipt for {product} tile {tile_id}{suffix}."


def integrity_error_reason(exc):
    return f"DZA stage-2 integrity error: {exc}"


# Single registry of every error reason produced by Reader.read_points.
# Only "no_region" (region is None) is declared as an expected gap; every other reason
# is undeclared and makes step dza / candidate-sources fail closed (exit non-zero).
STAGE2_REASON_KINDS = {
    "no_region": ("declared", esa_gaps.missing_stage2_reason),
    "missing_tile": ("undeclared", missing_tile_reason),
    "missing_checkpoint": ("undeclared", missing_checkpoint_reason),
    "absent_receipt": ("undeclared", absent_receipt_reason),
    "failed_receipt": ("undeclared", failed_receipt_reason),
    "integrity_error": ("undeclared", integrity_error_reason),
}


@dataclass(frozen=True)
class Manifest:
    sha256: str
    regions: frozenset
    tiles: dict


@dataclass(frozen=True)
class TileData:
    verified: bucket.Verified
    receipts: dict
    rows_by_source: dict


def _safe_rel_path(name):
    if not isinstance(name, str) or not name:
        raise IntegrityError(f"Invalid relative DZA stage-2 path: {name!r}")
    parts = PurePosixPath(name).parts
    if not parts or name.startswith("/") or any(p in ("", ".", "..") or "\\" in p for p in parts):
        raise IntegrityError(f"Unsafe relative DZA stage-2 path: {name!r}")
    return name


def _parse_json_object(raw, label):
    try:
        doc = json.loads(raw, object_pairs_hook=egress.unique_fields)
    except (UnicodeDecodeError, ValueError) as exc:
        raise IntegrityError(f"Invalid JSON in {label}: {exc}") from exc
    if not isinstance(doc, dict):
        raise IntegrityError(f"Expected JSON object in {label}")
    return doc


def check_manifest_payload_budget(manifest_or_tiles, *, max_object_bytes=MAX_OBJECT_BYTES,
                                  bytes_per_source=PAYLOAD_BYTES_PER_SOURCE_ESTIMATE):
    """Fail closed if the largest tile sources_count in a G8 index_manifest can exceed MAX_OBJECT_BYTES."""
    if isinstance(manifest_or_tiles, Path):
        try:
            raw = manifest_or_tiles.read_bytes()
        except OSError as exc:
            raise IntegrityError(f"Could not read DZA stage-2 manifest {manifest_or_tiles}: {exc}") from exc
        doc = _parse_json_object(raw, str(manifest_or_tiles))
        tiles = doc.get("tiles")
    elif isinstance(manifest_or_tiles, Manifest):
        tiles = manifest_or_tiles.tiles.values()
    elif isinstance(manifest_or_tiles, dict):
        tiles = manifest_or_tiles.get("tiles")
    else:
        tiles = manifest_or_tiles
    if tiles is None:
        raise IntegrityError("DZA stage-2 manifest is missing tiles list for payload pre-check")
    worst_tile_id = None
    max_sources = -1
    for entry in tiles:
        if not isinstance(entry, dict):
            raise IntegrityError("Invalid DZA stage-2 manifest tile entry in payload pre-check")
        count = entry.get("sources_count")
        if type(count) is not int or count < 0:
            raise IntegrityError(
                f"Invalid DZA stage-2 manifest sources_count for tile {entry.get('tile_id')!r}: {count!r}"
            )
        if count > max_sources:
            max_sources = count
            worst_tile_id = entry.get("tile_id")
    if max_sources < 0:
        raise IntegrityError("DZA stage-2 manifest has no tiles for payload pre-check")
    estimated_bytes = max_sources * bytes_per_source
    if estimated_bytes > max_object_bytes:
        raise IntegrityError(
            f"DZA stage-2 payload size pre-check failed: tile {worst_tile_id} has "
            f"sources_count={max_sources} (estimated {estimated_bytes} bytes > "
            f"MAX_OBJECT_BYTES={max_object_bytes}); raise payload read limit with a "
            f"Rule 28 record before running."
        )
    return dict(
        worst_tile_id=worst_tile_id,
        max_sources_count=max_sources,
        estimated_max_payload_bytes=estimated_bytes,
        max_object_bytes=max_object_bytes,
    )


def _read_object(store, path, limit):
    if hasattr(store, "small_verified"):
        return store.small_verified(path, limit)
    raw = store.small(path, limit)
    gen = (str(store.metadata[path][0])
           if hasattr(store, "metadata") and isinstance(store.metadata, dict) and path in store.metadata else "1")
    return raw, bucket.Verified(path, gen, hashlib.md5(raw).hexdigest(), len(raw))


def _check_id(value, name):
    if type(value) is not int or value <= 0 or value >= (1 << 63):
        raise IntegrityError(f"DZA stage-2 {name} must be positive int64: {value!r}")
    if name == "source_id" and value >= (12 << 59):
        raise IntegrityError(f"DZA stage-2 source_id out of Gaia HEALPix range: {value!r}")
    return value


def _check_scalar(val, dtype, label):
    if val is None:
        return None
    if dtype == esa.I:
        if type(val) is not int or not -(1 << 63) <= val < (1 << 63):
            raise IntegrityError(f"DZA stage-2 {label} must be int64")
        return val
    if dtype == esa.F:
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
            raise IntegrityError(f"DZA stage-2 {label} must be finite float")
        return float(val)
    if dtype == esa.B:
        if type(val) is not bool:
            raise IntegrityError(f"DZA stage-2 {label} must be bool")
        return val
    raise IntegrityError(f"Unsupported schema type {dtype} in {label}")


def _validate_rows(product, sid, raw_rows):
    schema = esa.SCHEMAS[product]
    expected_names = set(schema.names)
    optional = set(esa.EPOCH_OPTIONAL.get(product, ()))
    cleaned, seen_tids = [], set()
    for row in raw_rows:
        if not isinstance(row, dict):
            raise IntegrityError(f"DZA stage-2 {product} row is not an object for {sid}")
        missing = expected_names - optional - row.keys()
        extra = row.keys() - expected_names
        if missing or extra:
            raise IntegrityError(f"DZA stage-2 {product} schema mismatch for {sid}: missing={sorted(missing)}, extra={sorted(extra)}")
        if _check_id(row["source_id"], "source_id") != sid:
            raise IntegrityError(f"DZA stage-2 {product} row source_id mismatch for {sid}")
        tid = _check_id(row["transit_id"], "transit_id")
        if tid in seen_tids:
            raise IntegrityError(f"Duplicate DZA stage-2 {product} transit_id {tid} for {sid}")
        seen_tids.add(tid)
        out = {}
        for field in schema:
            val, dtype, label = row.get(field.name), field.type, f"{product}.{field.name}"
            if val is None:
                out[field.name] = None
            elif pa.types.is_list(dtype):
                if type(val) is not list:
                    raise IntegrityError(f"DZA stage-2 {label} must be list for {sid}")
                out[field.name] = [_check_scalar(x, dtype.value_type, label) for x in val]
            else:
                out[field.name] = _check_scalar(val, dtype, label)
        cleaned.append(out)
    # Enforce Arrow schema exactness without transforming stored BJD(TCB) - 2455197.5 times.
    if cleaned:
        try:
            pa.Table.from_pylist(cleaned, schema=schema)
        except (TypeError, ValueError, OverflowError, pa.ArrowException) as exc:
            raise IntegrityError(f"DZA stage-2 {product} Arrow schema error for {sid}: {exc}") from exc
    return sorted(cleaned, key=lambda r: (r["transit_id"], esa.json_text(r)))


class Reader:
    """Read-only verified reader for DZA stage-2 (G8) checkpoints and tile payloads."""

    def __init__(self, store, prefix, *, plan_prefix=None, workers=8):
        self.store = store
        self.prefix = release_prefix(prefix)
        self.plan_prefix = release_prefix(plan_prefix) if plan_prefix else self.prefix
        self.workers = workers
        self._manifest = None
        self._tiles = {}
        self._lock = threading.Lock()

    def manifest(self):
        if self._manifest is not None:
            return self._manifest
        path = f"{self.plan_prefix}/index_manifest.json"
        try:
            raw, _ = _read_object(self.store, path, MAX_OBJECT_BYTES)
        except bucket.MissingMetadata as exc:
            raise IntegrityError(f"Missing DZA stage-2 index_manifest.json at {path}") from exc
        except bucket.Unavailable as exc:
            raise IntegrityError(f"Could not read DZA stage-2 index_manifest.json: {exc}") from exc
        doc = _parse_json_object(raw, path)
        if doc.get("version") != 1 or doc.get("stage") != "index":
            raise IntegrityError(f"Invalid DZA stage-2 manifest version or stage in {path}")
        expected_cols = esa.dza_column_set_hash()
        if doc.get("column_set_sha256") != expected_cols:
            raise IntegrityError(f"DZA stage-2 manifest column_set_sha256 mismatch: {doc.get('column_set_sha256')!r}")
        raw_regions = doc.get("regions")
        if (type(raw_regions) is not list or not raw_regions or len(set(raw_regions)) != len(raw_regions)
                or any(not isinstance(r, str) or not REGION_RE.fullmatch(r) for r in raw_regions)):
            raise IntegrityError(f"Invalid DZA stage-2 manifest regions in {path}")
        regions = frozenset(raw_regions)
        raw_tiles, shard_count, shards = doc.get("tiles"), doc.get("shard_count"), doc.get("shards")
        if (type(raw_tiles) is not list or not raw_tiles or type(shard_count) is not int or shard_count < 1
                or type(shards) is not dict or set(shards) != {str(s) for s in range(shard_count)}):
            raise IntegrityError(f"Invalid DZA stage-2 manifest tiles or shards in {path}")
        tiles_by_id, tiles_by_key = {}, {}
        for entry in raw_tiles:
            if not isinstance(entry, dict):
                raise IntegrityError(f"Invalid DZA stage-2 manifest tile entry in {path}")
            tid, product, region, plan_sha = (entry.get(k) for k in ("tile_id", "product", "region", "plan_sha256"))
            if (product not in DZA_STAGE2_PRODUCTS or region not in regions or tid != f"{product}-{region}"
                    or tid in tiles_by_id or not isinstance(plan_sha, str) or not egress.HEX_SHA256.fullmatch(plan_sha)):
                raise IntegrityError(f"Invalid DZA stage-2 manifest tile metadata: {tid!r}")
            tiles_by_id[tid] = tiles_by_key[(product, region)] = entry
        assigned = [tid for s in range(shard_count) for tid in shards[str(s)]]
        if (len(assigned) != len(set(assigned)) or set(assigned) != set(tiles_by_id)
                or any(tiles_by_id[tid].get("shard") != s for s in range(shard_count) for tid in shards[str(s)])):
            raise IntegrityError(f"DZA stage-2 manifest shard assignment inconsistent in {path}")
        check_manifest_payload_budget(tiles_by_key.values())
        self._manifest = Manifest(hashlib.sha256(raw).hexdigest(), regions, tiles_by_key)
        return self._manifest

    def _load_tile(self, product, region):
        manifest = self.manifest()
        entry = manifest.tiles.get((product, region))
        if entry is None:
            return "missing_tile", None
        tile_id = entry["tile_id"]
        with self._lock:
            if tile_id in self._tiles:
                return self._tiles[tile_id]
        ckpt_path = f"{self.prefix}/checkpoints/{tile_id}.json"
        try:
            ckpt_raw, _ = _read_object(self.store, ckpt_path, MAX_OBJECT_BYTES)
        except bucket.MissingMetadata:
            missing = ("missing_checkpoint", tile_id)
            with self._lock:
                self._tiles[tile_id] = missing
            return missing
        except bucket.Unavailable as exc:
            raise IntegrityError(f"Could not read DZA stage-2 checkpoint {ckpt_path}: {exc}") from exc
        ckpt = _parse_json_object(ckpt_raw, ckpt_path)
        payload_obj, payload_sha = ckpt.get("payload_object"), ckpt.get("payload_sha256")
        if (ckpt.get("version") != 1 or ckpt.get("tile_id") != tile_id
                or ckpt.get("manifest_sha256") != manifest.sha256 or ckpt.get("plan_sha256") != entry["plan_sha256"]
                or not isinstance(payload_sha, str) or not egress.HEX_SHA256.fullmatch(payload_sha)
                or payload_obj != f"tiles/{tile_id}-{payload_sha[:16]}.result.json"
                or any(type(ckpt.get(k)) is not int or ckpt[k] < 0
                       for k in ("payload_bytes", "receipt_count", "row_count", "failed_sources", "bytes_read"))):
            raise IntegrityError(f"DZA stage-2 checkpoint metadata mismatch for {tile_id}")
        payload_path = f"{self.prefix}/{_safe_rel_path(payload_obj)}"
        try:
            payload_raw, verified = _read_object(self.store, payload_path, MAX_OBJECT_BYTES)
        except bucket.MissingMetadata as exc:
            raise IntegrityError(f"Missing DZA stage-2 payload object {payload_path} for {tile_id}") from exc
        except bucket.Unavailable as exc:
            raise IntegrityError(f"Could not read DZA stage-2 payload {payload_path}: {exc}") from exc
        if len(payload_raw) != ckpt["payload_bytes"] or hashlib.sha256(payload_raw).hexdigest() != payload_sha:
            raise IntegrityError(f"DZA stage-2 payload checksum or size mismatch for {tile_id}")
        payload = _parse_json_object(payload_raw, payload_path)
        receipts_raw, rows_raw = payload.get("receipts"), payload.get("rows")
        if (payload.get("version") != 1 or payload.get("tile_id") != tile_id or payload.get("product") != product
                or payload.get("region") != region or payload.get("plan_sha256") != entry["plan_sha256"]
                or type(receipts_raw) is not list or type(rows_raw) is not list
                or len(receipts_raw) != ckpt["receipt_count"] or len(rows_raw) != ckpt["row_count"]):
            raise IntegrityError(f"DZA stage-2 payload header or count mismatch for {tile_id}")
        receipts = {}
        for rec in receipts_raw:
            if not isinstance(rec, dict) or rec.get("product") != product:
                raise IntegrityError(f"Invalid DZA stage-2 receipt in {tile_id}")
            sid = _check_id(rec.get("source_id"), "source_id")
            if (sid in receipts or rec.get("status") not in ("RETURNED", "EMPTY", esa.FAILED)
                    or type(rec.get("rows")) is not int or rec["rows"] < 0):
                raise IntegrityError(f"Invalid or duplicate DZA stage-2 receipt for {tile_id}/{sid}")
            receipts[sid] = rec
        if sum(r["status"] == esa.FAILED for r in receipts.values()) != ckpt["failed_sources"]:
            raise IntegrityError(f"DZA stage-2 failed_sources mismatch for {tile_id}")
        grouped = defaultdict(list)
        for row in rows_raw:
            if not isinstance(row, dict):
                raise IntegrityError(f"DZA stage-2 non-object row in {tile_id}")
            sid = _check_id(row.get("source_id"), "source_id")
            if sid not in receipts:
                raise IntegrityError(f"DZA stage-2 row source_id {sid} has no receipt in {tile_id}")
            grouped[sid].append(row)
        optional = esa.EPOCH_OPTIONAL.get(product, ())
        for sid, rec in receipts.items():
            src_rows, status = grouped.get(sid, []), rec["status"]
            if status in (esa.FAILED, "EMPTY"):
                if src_rows or rec["rows"] != 0 or (status == "EMPTY" and rec.get("sha256") is not None):
                    raise IntegrityError(f"DZA stage-2 {status} receipt mismatch for {tile_id}/{sid}")
            else:
                if len(src_rows) != rec["rows"] or not src_rows:
                    raise IntegrityError(f"DZA stage-2 RETURNED row count mismatch for {tile_id}/{sid}")
                canonical = [dict.fromkeys(optional) | r for r in src_rows] if optional else src_rows
                if rec.get("sha256") != hashlib.sha256(esa.json_text(canonical).encode()).hexdigest():
                    raise IntegrityError(f"DZA stage-2 per-source row SHA-256 mismatch for {tile_id}/{sid}")
        tile_data = TileData(verified, receipts, dict(grouped))
        loaded = ("ok", tile_data)
        with self._lock:
            self._tiles[tile_id] = loaded
        return loaded

    def read_points(self, jobs, *, raise_on_integrity=False):
        if not jobs:
            return []
        product = jobs[0].product
        if product not in DZA_STAGE2_PRODUCTS or any(job.product != product for job in jobs):
            raise ValueError(f"DZA stage-2 reader expects one DZA product at a time, got {product!r}")
        try:
            manifest = self.manifest()
        except IntegrityError as exc:
            if raise_on_integrity:
                raise
            return [bucket.Answer([], error=integrity_error_reason(exc)) for _ in jobs]
        by_region = defaultdict(list)
        for job in jobs:
            by_region[bulk.longest_region(job.source_id, manifest.regions)].append(job)

        def read_region(item):
            region, planned = item
            if region is None:
                return [(job, bucket.Answer([], error=esa_gaps.missing_stage2_reason(product))) for job in planned]
            try:
                state, tile_or_id = self._load_tile(product, region)
            except IntegrityError as exc:
                if raise_on_integrity:
                    raise
                return [(job, bucket.Answer([], error=integrity_error_reason(exc))) for job in planned]
            if state == "missing_tile":
                return [(job, bucket.Answer([], error=missing_tile_reason(product, region))) for job in planned]
            if state == "missing_checkpoint":
                return [(job, bucket.Answer([], error=missing_checkpoint_reason(product, tile_or_id)))
                        for job in planned]
            tile = tile_or_id
            tile_id = manifest.tiles[(product, region)]["tile_id"]
            files, output = (tile.verified,), []
            for job in planned:
                rec = tile.receipts.get(job.source_id)
                if rec is None:
                    output.append((job, bucket.Answer([], files, error=absent_receipt_reason(product, tile_id))))
                elif rec["status"] == esa.FAILED:
                    output.append((job, bucket.Answer([], files, error=failed_receipt_reason(
                        product, tile_id, rec.get("reason")
                    ))))
                elif rec["status"] == "EMPTY":
                    output.append((job, bucket.Answer([], files)))
                else:
                    try:
                        rows = _validate_rows(product, job.source_id, tile.rows_by_source.get(job.source_id, ()))
                    except IntegrityError as exc:
                        if raise_on_integrity:
                            raise
                        output.append((job, bucket.Answer([], files, error=integrity_error_reason(exc))))
                    else:
                        output.append((job, bucket.Answer(rows, files)))
            return output

        results = {}
        with AcquisitionProgress(f"{product}/dza-stage2", len(jobs), enabled=len(jobs) > 1) as progress:
            with ThreadPoolExecutor(max_workers=self.workers) as pool:
                for chunk in pool.map(read_region, sorted(by_region.items(), key=lambda kv: kv[0] or "")):
                    for job, answer in chunk:
                        results[job] = answer
                        progress.complete(failed=bool(answer.error))
        return [results[job] for job in jobs]


def main(argv=None, *, archive=None):
    from . import fetch_routed

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--rebuild", action="store_true", help="Apply the declared rebuild gap policy.")
    parser.add_argument("--dza-source", type=str, default=None, help="Override REBUILD_DZA_STAGE2_SOURCE.")
    parser.add_argument("--dza-plan-source", type=str, default=None, help="Override REBUILD_DZA_STAGE2_PLAN_SOURCE.")
    parser.add_argument("--run-class", type=str, default=None, help="Override RUN_CLASS (PROBE or RELEASE).")
    args = parser.parse_args(argv)
    dza_source = (args.dza_source if args.dza_source is not None else os.environ.get(ENV_SOURCE, "")).strip() or None
    dza_plan = (args.dza_plan_source if args.dza_plan_source is not None
                else os.environ.get(ENV_PLAN_SOURCE, "")).strip() or None
    run_class = (args.run_class if args.run_class is not None else os.environ.get("RUN_CLASS", "")).strip()
    step_name = "candidate-dza"
    has_stage2 = bool(dza_source) or (archive is not None and archive.dza_prefix is not None)
    if dza_plan is not None and not has_stage2:
        print(f"{ENV_PLAN_SOURCE} (or --dza-plan-source) requires {ENV_SOURCE} (or --dza-source)", file=sys.stderr)
        return 2
    if run_class == RUN_CLASS_RELEASE and not has_stage2:
        print(f"RELEASE run requires {ENV_SOURCE} (or --dza-source) for step dza", file=sys.stderr)
        return 2
    declared = esa_gaps.declare(step_name, routed=True, dza_stage2=has_stage2) if args.rebuild else frozenset()
    if args.rebuild:
        esa_gaps.announce(step_name, declared)
    client = esa.Client(esa.DEFAULT_GB * esa.GB)
    if archive is None and (args.dza_source is not None or args.dza_plan_source is not None):
        prefix = os.environ.get("REBUILD_BUCKET_SOURCE")
        if not prefix:
            print("Candidate DZA stage-2 inputs require REBUILD_BUCKET_SOURCE", file=sys.stderr)
            return 2
        archive = bucket.Archive(bucket.GCS(), prefix, dza_prefix=dza_source, dza_plan_prefix=dza_plan)
    try:
        with esa_gaps.active_declaration(step_name, declared, dza_stage2=has_stage2):
            summary = fetch_routed.candidate_dza(args.data, client, archive=archive)
    except (IntegrityError, ValueError, OSError, pa.ArrowException) as exc:
        print(f"DZA stage-2 reader error: {exc}", file=sys.stderr)
        return 2
    try:
        return esa.rebuild_result(step_name, declared, summary)
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 3
