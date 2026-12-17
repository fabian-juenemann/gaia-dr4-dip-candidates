"""Offline DZA stage-2 replanner and Parquet-footer schema pre-check (no external HTTP)."""

if __name__ == "__main__":
    from tools.dza_replan import main

    raise SystemExit(main())

import argparse
import binascii
from bisect import bisect_left, bisect_right
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
from pathlib import Path, PurePosixPath
import resource
import threading
from time import monotonic, process_time

import pyarrow as pa
import pyarrow._parquet as _pq

from cat1 import dza_runlist, egress, fetch_bulk as bulk, fetch_dza as dza, fetch_esa as esa
from cloud import launch as cloud_launch
from tools.backup_manifest import open_regular


# technical: cap single streamed stage-1 plan JSON size (matches cat1/fetch_dza.py MAX_FOOTER)
# to fail closed on corrupt or oversized objects; cannot change any output number or data value.
MAX_PLAN_BYTES = 64 * 1024 * 1024
# technical: default thread pool width for reading stored stage-1 plan JSON files; cannot change
# deterministic output bytes, shard assignment, or science values.
DEFAULT_WORKERS = 16
# technical: spill validated stage-2 plans to a private scratch directory once total in-memory
# bytes exceed 128 MiB so large runs stay memory-bounded; cannot change any output bytes or values.
_IN_MEMORY_STAGE_BYTES = 128 * 1024 * 1024
MAX_SHARDS = cloud_launch.MAX_COUNT


def _canon_bytes(obj):
    return (json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")


def _safe_rel_path(name):
    parts = PurePosixPath(name).parts
    if not parts or name.startswith("/") or any(p in ("", ".", "..") or "\\" in p for p in parts):
        raise ValueError(f"Unsafe relative path: {name!r}")
    return parts


class _LocalPlanStore:
    """Create-only local checkpoint store matching cat1.fetch_dza_sharded.LocalCheckpointStore."""

    def __init__(self, root):
        self.root = Path(root)

    def read_bytes(self, name):
        cur = self.root
        if cur.is_symlink():
            raise ValueError(f"Symlink root refused: {cur}")
        for part in _safe_rel_path(name):
            cur = cur / part
            if cur.is_symlink():
                raise ValueError(f"Symlink path refused: {name}")
        if not cur.is_file():
            return None
        return cur.read_bytes()

    def write_create_only(self, name, data):
        path = self.root.joinpath(*_safe_rel_path(name))
        if any(parent.is_symlink() for parent in (path, *path.parents)):
            raise ValueError(f"Symlink path refused: {path}")
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as stream:
            stream.write(data)


def _assign_shards(tile_entries, shard_count):
    if type(shard_count) is not int or not 1 <= shard_count <= MAX_SHARDS:
        raise ValueError(f"shard_count must be between 1 and {MAX_SHARDS}")
    loads, buckets = [0] * shard_count, [[] for _ in range(shard_count)]
    for entry in sorted(tile_entries, key=lambda item: (-item["projected_bytes"], item["tile_id"])):
        target = min(range(shard_count), key=lambda idx: (loads[idx], idx))
        loads[target] += entry["projected_bytes"]
        buckets[target].append(entry["tile_id"])
        entry["shard"] = target
    return {str(idx): sorted(tile_ids) for idx, tile_ids in enumerate(buckets)}


def _plan_entry(tile_id, tile, plan_rel, plan_raw, plan_doc, index_bytes_read, *, plan_sha256=None):
    tile_rgs = sum(len(m["row_groups"]) for m in plan_doc["members"])
    tile_probe_rgs = sum(1 for m in plan_doc["members"] for rg in m["row_groups"] if rg["probe"])
    return dict(
        tile_id=tile_id, tile=tile.stem, product=tile.product, region=tile.region,
        plan_file=plan_rel, plan_sha256=plan_sha256 or hashlib.sha256(plan_raw).hexdigest(),
        sources_count=len(plan_doc["sources"]), unique_row_groups=tile_rgs,
        probe_row_groups=tile_probe_rgs, projected_bytes=plan_doc["projected_bytes"],
        projected_requests=plan_doc["projected_requests"], index_bytes_read=index_bytes_read,
    )


def _is_gs(value):
    return isinstance(value, str) and value.startswith("gs://")


def _normalize_gs_dza_prefix(url):
    from cat1 import fetch_dza_sharded as sharded

    prefix = cloud_launch.release_prefix(url.rstrip("/"))
    dza_root = f"{cloud_launch.BUCKET}/v1_release/dza/"
    if not prefix.startswith(dza_root):
        raise ValueError(f"DZA replan GCS path must live under {dza_root}: {url!r}")
    tail = prefix.removeprefix(dza_root)
    run_name = tail.split("/", 1)[0]
    if not run_name or run_name in sharded._RESERVED_DZA_SUBDIRS:
        raise ValueError(f"Refusing reserved or empty DZA prefix: {url!r}")
    return prefix


def _gs_run_prefix(url):
    prefix = _normalize_gs_dza_prefix(url)
    return prefix.removesuffix("/out/shards")


class GcsReadStore:
    """Read-only GCS plan store backed by the reviewed cat1.fetch_bucket.GCS client."""

    def __init__(self, prefix):
        self.root = _normalize_gs_dza_prefix(prefix)
        self._local = threading.local()

    def _gcs(self):
        try:
            return self._local.gcs
        except AttributeError:
            from cat1 import fetch_bucket

            client = fetch_bucket.GCS()
            self._local.gcs = client
            return client

    def read_bytes(self, name):
        from cat1 import fetch_bucket

        _safe_rel_path(name)
        try:
            return self._gcs().small(f"{self.root}/{name}", MAX_PLAN_BYTES)
        except fetch_bucket.MissingMetadata:
            return None


def _open_src_store(src, *, gcs_read_factory=None):
    if _is_gs(src):
        root = _normalize_gs_dza_prefix(src)
        return (gcs_read_factory or GcsReadStore)(root), f"gs:{root}"
    path = Path(src)
    return _LocalPlanStore(path), f"local:{path.resolve()}"


def _open_out_store(out, *, bucket_out_factory=None):
    if _is_gs(out):
        run_prefix = _gs_run_prefix(out)
        if bucket_out_factory is None:
            from cat1 import fetch_dza_sharded as sharded

            bucket_out_factory = sharded.BucketCheckpointStore
        store = bucket_out_factory(run_prefix)
        return store, f"gs:{run_prefix}/out/shards"
    path = Path(out)
    return _LocalPlanStore(path), f"local:{path.resolve()}"


def resolve_schemas(column_set="stage2", *, af_columns=None, ast_columns=None):
    if column_set == "stage2":
        schemas = {"af": esa.SCHEMAS["af"], "ast": esa.SCHEMAS["ast"]}
    elif column_set == "baseline":
        schemas = {"af": esa.SCHEMAS["af"], "ast": esa.LEGACY_AST_SCHEMA}
    else:
        raise ValueError(f"Unknown column_set: {column_set!r}")
    for product, override in (("af", af_columns), ("ast", ast_columns)):
        if override is not None:
            names = tuple(override)
            if not names or len(set(names)) != len(names) or "source_id" not in names:
                raise ValueError(f"Invalid column override for {product}: must be unique and include source_id")
            known = {f.name: f for f in esa.SCHEMAS[product]}
            extras = esa.EPOCH_EXTRAS.get(product, {})
            fields = []
            for name in names:
                if name in known:
                    fields.append(known[name])
                elif name in extras:
                    fields.append(pa.field(name, extras[name]))
                else:
                    raise ValueError(f"Unknown column {name!r} in override for {product}")
            schemas[product] = pa.schema(fields)
    return schemas


def resolve_columns(column_set="stage2", *, af_columns=None, ast_columns=None):
    schemas = resolve_schemas(column_set, af_columns=af_columns, ast_columns=ast_columns)
    return {product: tuple(schema.names) for product, schema in schemas.items()}


_STAT_SUM_KEYS = (
    "row_groups_total", "row_groups_missing_column", "row_groups_with_null_stats",
    "row_groups_all_null", "row_groups_with_min_max", "total_rows", "total_values", "total_nulls",
)


def _empty_col_stats():
    return {**dict.fromkeys(_STAT_SUM_KEYS, 0), "max_rg_null_fraction": 0.0, "min_value": None, "max_value": None}


def _update_col_stats(acc, rg, col_idx):
    acc["row_groups_total"] += 1
    acc["total_rows"] += rg.num_rows
    if col_idx is None:
        acc["row_groups_missing_column"] += 1
        return
    chunk = rg.column(col_idx)
    nval, stat = chunk.num_values, chunk.statistics
    acc["total_values"] += nval
    if stat is None:
        return
    if stat.has_null_count:
        acc["row_groups_with_null_stats"] += 1
        acc["total_nulls"] += stat.null_count
        if nval > 0:
            acc["row_groups_all_null"] += int(stat.null_count == nval)
            acc["max_rg_null_fraction"] = max(acc["max_rg_null_fraction"], stat.null_count / nval)
    if stat.has_min_max:
        lo, hi = float(stat.min), float(stat.max)
        if math.isfinite(lo) and math.isfinite(hi):
            acc["row_groups_with_min_max"] += 1
            acc["min_value"] = lo if acc["min_value"] is None else min(acc["min_value"], lo)
            acc["max_value"] = hi if acc["max_value"] is None else max(acc["max_value"], hi)


def _merge_col_stats(dst, src):
    for key in _STAT_SUM_KEYS:
        dst[key] += src[key]
    dst["max_rg_null_fraction"] = max(dst["max_rg_null_fraction"], src["max_rg_null_fraction"])
    if src["min_value"] is not None:
        dst["min_value"] = src["min_value"] if dst["min_value"] is None else min(dst["min_value"], src["min_value"])
    if src["max_value"] is not None:
        dst["max_value"] = src["max_value"] if dst["max_value"] is None else max(dst["max_value"], src["max_value"])


def _finalize_col_stats(stats):
    out = {}
    for col, acc in stats.items():
        denom = acc["total_values"] if acc["row_groups_with_null_stats"] == acc["row_groups_total"] else None
        out[col] = dict(
            acc,
            null_fraction=(acc["total_nulls"] / denom) if denom and denom > 0 else None,
        )
    return out


def _check_ast_stage2_precheck(columns_by_product, pre_planned_total, pre_all_total):
    """M-r441-2: fail closed if any required AST_STAGE2_COLUMNS entry is missing or all-null."""
    checked = [col for col in esa.AST_STAGE2_COLUMNS if col in columns_by_product["ast"]]
    for col in checked:
        for label, stats in (("planned", pre_planned_total[col]), ("all", pre_all_total[col])):
            if stats["row_groups_missing_column"] > 0:
                raise ValueError(
                    f"AST stage-2 pre-check failed: column {col!r} missing in "
                    f"{stats['row_groups_missing_column']} {label} row groups"
                )
            if stats["row_groups_total"] > 0 and stats["row_groups_all_null"] == stats["row_groups_total"]:
                raise ValueError(
                    f"AST stage-2 pre-check failed: column {col!r} is all-null in all "
                    f"{stats['row_groups_total']} {label} row groups"
                )


def _read_footer_metadata(footer_raw):
    reader = _pq.ParquetReader()
    reader.open(pa.BufferReader(b"PAR1" + footer_raw))
    return reader.metadata


def _empty_col_stats_list():
    # [rg_tot, rg_miss, rg_null_stats, rg_all_null, rg_mm, rows, vals, nulls, max_frac, min_v, max_v]
    return [0, 0, 0, 0, 0, 0, 0, 0, 0.0, None, None]


def _col_stats_list_to_dict(s):
    return {
        "row_groups_total": s[0],
        "row_groups_missing_column": s[1],
        "row_groups_with_null_stats": s[2],
        "row_groups_all_null": s[3],
        "row_groups_with_min_max": s[4],
        "total_rows": s[5],
        "total_values": s[6],
        "total_nulls": s[7],
        "max_rg_null_fraction": s[8],
        "min_value": s[9],
        "max_value": s[10],
    }


def _update_col_stats_pair(acc_all, acc_planned, rg, nrows, col_idx):
    acc_all[0] += 1
    acc_all[5] += nrows
    if acc_planned is not None:
        acc_planned[0] += 1
        acc_planned[5] += nrows
    if col_idx is None:
        acc_all[1] += 1
        if acc_planned is not None:
            acc_planned[1] += 1
        return
    chunk = rg.column(col_idx)
    nval, stat = chunk.num_values, chunk.statistics
    acc_all[6] += nval
    if acc_planned is not None:
        acc_planned[6] += nval
    if stat is None:
        return
    if stat.has_null_count:
        nc = stat.null_count
        acc_all[2] += 1
        acc_all[7] += nc
        if nval > 0:
            all_null = 1 if nc == nval else 0
            frac = nc / nval
            acc_all[3] += all_null
            if frac > acc_all[8]:
                acc_all[8] = frac
            if acc_planned is not None:
                acc_planned[2] += 1
                acc_planned[7] += nc
                acc_planned[3] += all_null
                if frac > acc_planned[8]:
                    acc_planned[8] = frac
        elif acc_planned is not None:
            acc_planned[2] += 1
            acc_planned[7] += nc
    if stat.has_min_max:
        lo, hi = float(stat.min), float(stat.max)
        if math.isfinite(lo) and math.isfinite(hi):
            acc_all[4] += 1
            cur_lo, cur_hi = acc_all[9], acc_all[10]
            acc_all[9] = lo if cur_lo is None or lo < cur_lo else cur_lo
            acc_all[10] = hi if cur_hi is None or hi > cur_hi else cur_hi
            if acc_planned is not None:
                acc_planned[4] += 1
                p_lo, p_hi = acc_planned[9], acc_planned[10]
                acc_planned[9] = lo if p_lo is None or lo < p_lo else p_lo
                acc_planned[10] = hi if p_hi is None or hi > p_hi else p_hi


def _valid_sorted_sources(sources):
    prev = 0
    limit = 12 << 59
    for sid in sources:
        if type(sid) is not int or not (prev < sid < limit):
            return False
        prev = sid
    return True


# technical: signed 64-bit integer range matching cat1/extract_packets.py:232 int64 validation;
# values outside this range fall through to esa.check_id and cannot change any result.
_I64_MIN = -(1 << 63)
_I64_MAX = (1 << 63) - 1


def _validate_member_schema(metadata, tile_id, name, target_cols, optional_cols,
                            precheck_keys, precheck_all, precheck_planned):
    schema = metadata.schema.to_arrow_schema()
    missing = sorted(target_cols - optional_cols - set(schema.names))
    invalid = [field.name for field in schema
               if field.name in target_cols and esa.is_id(field.name) and field.type != esa.I]
    errors = ([f"missing required columns {missing}"] if missing else []) + [
        f"{col} must be int64" for col in invalid]
    col_paths = tuple(metadata.schema.column(i).path for i in range(metadata.num_columns))
    source_cols = [i for i, path in enumerate(col_paths) if path == "source_id"]
    source_id_valid = schema.get_field_index("source_id") >= 0 and "source_id" not in invalid
    if "source_id" not in missing and (len(source_cols) != 1 or schema.get_field_index("source_id") < 0):
        errors.append("source_id must be a unique top-level Parquet column")
        source_id_valid = False
    schema_error = "; ".join(errors) or None
    if schema_error is not None or not source_id_valid:
        raise ValueError(f"Schema error in {tile_id}/{name}: {schema_error}")

    source_col, = source_cols
    top_names = tuple(path.split(".", 1)[0] for path in col_paths)
    target_col_indices = tuple(i for i, top in enumerate(top_names) if top in target_cols)
    col_indices = None
    if precheck_keys is not None:
        top_map = {top: i for i, top in enumerate(top_names)}
        col_indices = tuple(
            (precheck_all[col], precheck_planned[col], top_map.get(col))
            for col in precheck_keys
        )
    return metadata.schema, source_col, target_col_indices, col_indices


def _replan_member(item, tile_id, product, sources, target_cols, optional_cols, tile_size,
                   precheck_planned, precheck_all, *, precheck_keys=None, schema_cache=None):
    name, offset, size, data_end = item.get("name"), item.get("offset"), item.get("size"), item.get("data_end")
    if (not isinstance(name, str) or not name.endswith(".parquet")
            or type(offset) is not int or type(size) is not int or type(data_end) is not int
            or offset < 512 or size < 12 or not 0 < data_end < size or offset + size > tile_size):
        raise ValueError(f"Invalid member bounds in {tile_id}: {name!r}")
    b64 = item.get("footer_b64")
    if not isinstance(b64, str) or not b64:
        raise ValueError(f"Missing footer_b64 in {tile_id}/{name}")
    footer_raw = binascii.a2b_base64(b64, strict_mode=True)
    metadata = _read_footer_metadata(footer_raw)
    pq_schema = metadata.schema
    cached = None
    if schema_cache is not None:
        for entry in schema_cache:
            if pq_schema.equals(entry[0]):
                cached = entry
                break
    if cached is None:
        cached = _validate_member_schema(
            metadata, tile_id, name, target_cols, optional_cols,
            precheck_keys, precheck_all, precheck_planned,
        )
        if schema_cache is not None:
            schema_cache.append(cached)
    _, source_col, target_col_indices, col_indices = cached

    max_range = dza.MAX_RANGE
    max_range_m1 = max_range - 1
    row_groups = []
    for i in range(metadata.num_row_groups):
        group = metadata.row_group(i)
        nrows = group.num_rows
        if not nrows:
            continue
        stat = group.column(source_col).statistics
        probe = stat is None or not stat.has_min_max or stat.min > stat.max
        if probe:
            possible = list(sources)
        else:
            smin, smax = stat.min, stat.max
            if type(smin) is not int or not (_I64_MIN <= smin <= _I64_MAX):
                smin = esa.check_id(smin, "source_id")
            if type(smax) is not int or not (_I64_MIN <= smax <= _I64_MAX):
                smax = esa.check_id(smax, "source_id")
            left = bisect_left(sources, smin)
            right = bisect_right(sources, smax)
            possible = sources[left:right]
        if col_indices is not None:
            if possible:
                for acc_all, acc_planned, idx in col_indices:
                    _update_col_stats_pair(acc_all, acc_planned, group, nrows, idx)
            else:
                for acc_all, _acc_planned, idx in col_indices:
                    _update_col_stats_pair(acc_all, None, group, nrows, idx)
        if not possible:
            continue
        proj_bytes = 0
        reqs = 0
        for j in target_col_indices:
            sz = group.column(j).total_compressed_size
            proj_bytes += sz
            if sz > 0:
                reqs += (sz + max_range_m1) // max_range
        row_groups.append({
            "row_group": i, "sources": possible, "probe": bool(probe),
            "projected_bytes": proj_bytes, "requests": reqs,
        })
    return {
        "name": name, "offset": offset, "size": size, "data_end": data_end,
        "schema_error": None, "source_id_valid": True,
        "footer_b64": b64, "row_groups": row_groups,
    }


def _load_target_roster(target_roster, *, excluded_paths=()):
    """Load and validate a DZA large roster JSON for offline target-roster replanning."""
    from tools import dza_controls_roster as ctl_roster

    resolved = Path(target_roster).absolute()
    if any(part.is_symlink() for part in (resolved, *resolved.parents)):
        raise egress.Denied(f"Refusing symlink in target roster path: {target_roster}")
    with open_regular(Path(resolved.anchor), resolved.relative_to(resolved.anchor).as_posix()) as stream:
        raw = stream.read()
    roster = egress._parse_dza_roster(raw, pilot=False, large=True)
    controls = roster["calibration_controls"]
    candidates = roster["candidates"]
    if not controls:
        raise ValueError("Target roster has empty calibration_controls")
    if controls & candidates:
        raise ValueError(f"Target roster calibration_controls overlaps candidates ({len(controls & candidates)} sources)")
    excluded = set()
    for ex_path in excluded_paths:
        ex_ids, _ = ctl_roster._read_int64_source_ids(ex_path, label="exclusion Parquet", allow_duplicates=True)
        excluded.update(ex_ids)
    if controls & excluded:
        raise ValueError(f"Target roster calibration_controls overlaps exclusions ({len(controls & excluded)} sources)")
    return dict(
        roster_sha256=hashlib.sha256(raw).hexdigest(),
        controls=sorted(controls),
        candidates=sorted(candidates),
        target_ids=sorted(controls | candidates),
    )


def replan_tile(entry, plan_raw, columns_by_product, *, precheck_cols=esa.AST_STAGE2_COLUMNS, target_sources=None):
    tile_id = entry["tile_id"]
    if plan_raw is None:
        raise FileNotFoundError(f"Missing plan file: {entry['plan_file']}")
    if hashlib.sha256(plan_raw).hexdigest() != entry["plan_sha256"]:
        raise ValueError(f"Plan file SHA-256 mismatch for {tile_id}")
    plan_doc = json.loads(plan_raw, object_pairs_hook=egress.unique_fields)
    product, region = entry["product"], entry["region"]
    if product not in columns_by_product:
        raise ValueError(f"Unexpected product {product!r} in {tile_id}")
    tile = dza.Tile(product, region)
    tile_size = plan_doc.get("tile_size")
    sources = plan_doc.get("sources")
    members = plan_doc.get("members")
    if (plan_doc.get("version") != 1 or plan_doc.get("product") != product
            or plan_doc.get("region") != region or plan_doc.get("tile") != tile.stem
            or plan_doc.get("url") != tile.url or type(tile_size) is not int or tile_size < 1024
            or not isinstance(sources, list) or len(sources) != entry["sources_count"]
            or not _valid_sorted_sources(sources)
            or not isinstance(members, list) or not members):
        raise ValueError(f"Plan file metadata mismatch for {tile_id}")
    if target_sources is not None:
        plan_sources = list(target_sources)
        if not plan_sources or not _valid_sorted_sources(plan_sources):
            raise ValueError(f"Invalid target_sources for {tile_id}")
        tile_index_bytes = 0
    else:
        plan_sources = sources
        tile_index_bytes = entry["index_bytes_read"]

    target_cols = set(columns_by_product[product])
    optional_cols = set(esa.EPOCH_OPTIONAL.get(product, ()))
    precheck_keys = tuple(precheck_cols) if product == "ast" and precheck_cols else None
    pre_planned_raw = {c: _empty_col_stats_list() for c in precheck_keys} if precheck_keys else None
    pre_all_raw = {c: _empty_col_stats_list() for c in precheck_keys} if precheck_keys else None
    schema_cache = []
    new_members = [
        _replan_member(
            item, tile_id, product, plan_sources, target_cols, optional_cols, tile_size,
            pre_planned_raw, pre_all_raw, precheck_keys=precheck_keys, schema_cache=schema_cache,
        )
        for item in members
    ]
    pre_planned = {c: _col_stats_list_to_dict(v) for c, v in pre_planned_raw.items()} if pre_planned_raw else None
    pre_all = {c: _col_stats_list_to_dict(v) for c, v in pre_all_raw.items()} if pre_all_raw else None
    tile_bytes = sum(rg["projected_bytes"] for m in new_members for rg in m["row_groups"])
    tile_reqs = sum(rg["requests"] for m in new_members for rg in m["row_groups"])
    tile_probe = sum(1 for m in new_members for rg in m["row_groups"] if rg["probe"])
    new_doc = dict(
        version=1, tile=tile.stem, product=product, region=region, url=tile.url,
        tile_size=tile_size, sources=plan_sources, members=new_members,
        projected_bytes=tile_bytes, projected_requests=tile_reqs, probe_row_groups=tile_probe,
    )
    new_raw = _canon_bytes(new_doc)
    identical = new_raw == plan_raw
    new_entry = _plan_entry(
        tile_id, tile, entry["plan_file"], new_raw, new_doc, tile_index_bytes,
        plan_sha256=entry["plan_sha256"] if identical else None,
    )
    return new_entry, new_raw, identical, (pre_planned, pre_all)


def validate_stage1_manifest(manifest):
    """Return (shard_count, tiles) of a stored stage-1 index_manifest.json or stop."""
    shard_count, tiles = manifest.get("shard_count"), manifest.get("tiles")
    if (manifest.get("version") != 1 or manifest.get("stage") != "index"
            or type(shard_count) is not int or not 1 <= shard_count <= MAX_SHARDS
            or not isinstance(tiles, list) or len(tiles) != manifest.get("tile_count")
            or len({t["tile_id"] for t in tiles}) != len(tiles)):
        raise ValueError("Invalid stage-1 index_manifest.json")
    return shard_count, tiles


def roster_coverage(target_ids, manifests):
    """Map target sources to DZA regions and split them by af+ast tile coverage over one or more stage-1 manifests.

    A (product, region) tile present in two manifests is an error; each tile keeps the index of its manifest.
    """
    region_set, tile_map = set(), {}
    for pos, manifest in enumerate(manifests):
        src_regions = manifest.get("regions")
        if not isinstance(src_regions, list) or not src_regions:
            raise ValueError("Stage-1 index_manifest.json is missing regions inventory")
        region_set.update(src_regions)
        for tile in manifest["tiles"]:
            key = (tile["product"], tile["region"])
            if key in tile_map:
                raise ValueError(f"Tile {tile['tile_id']} is present in more than one stage-1 manifest")
            tile_map[key] = (pos, tile)
    by_region = defaultdict(list)
    for sid in target_ids:
        reg = bulk.longest_region(sid, region_set)
        if reg is None:
            raise ValueError(f"Target source_id {sid} has no matching DZA region in source manifest")
        by_region[reg].append(sid)
    prods = tuple(sorted(egress.DZA_PRODUCTS))
    covered, uncovered, uncovered_sources = [], [], []
    for reg in sorted(by_region):
        if all((prod, reg) in tile_map for prod in prods):
            covered.append(reg)
        else:
            uncovered.append(reg)
            uncovered_sources.extend(by_region[reg])
    return dict(by_region=by_region, tile_map=tile_map, products=prods, covered_regions=covered,
                uncovered_regions=uncovered, uncovered_sources=uncovered_sources)


def uncovered_message(coverage):
    return (f"Target roster has {len(coverage['uncovered_sources'])} source(s) in "
            f"{len(coverage['uncovered_regions'])} uncovered G8 region(s): {coverage['uncovered_regions'][:10]}")


def replan(src, out, *, column_set="stage2", af_columns=None, ast_columns=None,
           precheck_out=None, workers=DEFAULT_WORKERS, target_roster=None,
           excluded_paths=(), shard_count=None, allow_uncovered=False,
           gcs_read_factory=None, bucket_out_factory=None):
    """Recompute every tile plan and index_manifest.json offline from stored stage-1 plan files."""
    if type(workers) is not int or workers < 1:
        raise ValueError("workers must be a positive integer")
    schemas_by_product = resolve_schemas(column_set, af_columns=af_columns, ast_columns=ast_columns)
    columns_by_product = {product: tuple(schema.names) for product, schema in schemas_by_product.items()}
    column_set_sha256 = esa.dza_column_set_hash(schemas_by_product)
    srcs = list(src) if isinstance(src, (list, tuple)) else [src]
    if not srcs:
        raise ValueError("replan requires at least one --src")
    if len(srcs) > 1 and target_roster is None:
        raise ValueError("More than one --src requires --target-roster")
    opened = [_open_src_store(one, gcs_read_factory=gcs_read_factory) for one in srcs]
    src_stores = [store for store, _ in opened]
    out_store, out_key = _open_out_store(out, bucket_out_factory=bucket_out_factory)
    if out_key in {key for _, key in opened}:
        raise ValueError("Refusing to write replan output to the same location as --src")
    if len({key for _, key in opened}) != len(opened):
        raise ValueError("Duplicate --src location")

    t0, c0 = monotonic(), process_time()
    manifests, manifest_shas = [], []
    for store in src_stores:
        raw = store.read_bytes("index_manifest.json")
        if raw is None:
            raise FileNotFoundError("Missing stage-1 index_manifest.json")
        manifest_shas.append(hashlib.sha256(raw).hexdigest())
        manifests.append(json.loads(raw, object_pairs_hook=egress.unique_fields))
        if len(manifests) == 1:
            manifest_raw = raw
    manifest, source_manifest_sha = manifests[0], manifest_shas[0]
    src_shard_count, tiles = validate_stage1_manifest(manifest)
    for other in manifests[1:]:
        validate_stage1_manifest(other)
    run_list_shas = {m["scope_meta"]["run_list_sha256"] for m in manifests
                     if isinstance(m.get("scope_meta"), dict) and "run_list_sha256" in m["scope_meta"]}
    if len(run_list_shas) > 1:
        raise ValueError("Stage-1 manifests disagree on run_list_sha256")
    eff_shards = src_shard_count if shard_count is None else shard_count
    if type(eff_shards) is not int or not 1 <= eff_shards <= MAX_SHARDS:
        raise ValueError(f"shard_count must be between 1 and {MAX_SHARDS}")

    target_info, uncovered_regions, uncovered_sources = None, [], []
    covered_regions, covered_sources = None, None
    if target_roster is not None:
        target_info = _load_target_roster(target_roster, excluded_paths=excluded_paths)
        cov = roster_coverage(target_info["target_ids"], manifests)
        by_region, tile_map = cov["by_region"], cov["tile_map"]
        uncovered_regions, uncovered_sources = cov["uncovered_regions"], cov["uncovered_sources"]
        if uncovered_regions and not allow_uncovered:
            raise ValueError(uncovered_message(cov))
        cov_regs = cov["covered_regions"]
        if not cov_regs:
            raise ValueError("Target roster has zero covered G8 tiles")
        covered_regions = cov_regs
        covered_sources = sorted(sid for reg in cov_regs for sid in by_region[reg])
        work_items = [(tile_map[(prod, reg)][1], by_region[reg], tile_map[(prod, reg)][0])
                      for prod in cov["products"] for reg in cov_regs]
    else:
        work_items = [(entry, None, 0) for entry in tiles]

    stage_lock = threading.Lock()
    staged_mem = {}
    staged_bytes = 0
    stage_ctx = None
    stage_root = None
    try:
        def _stage_bytes(tile_id, raw):
            nonlocal staged_bytes, stage_ctx, stage_root
            with stage_lock:
                if stage_root is None and staged_bytes + len(raw) <= _IN_MEMORY_STAGE_BYTES:
                    staged_mem[tile_id] = raw
                    staged_bytes += len(raw)
                    return
                if stage_root is None:
                    from cat1 import fetch_routed

                    stage_ctx = fetch_routed.private_workspace(prefix="dza-replan-")
                    stage_root = Path(stage_ctx.__enter__())
                    for prev_id, prev_raw in staged_mem.items():
                        (stage_root / f"{prev_id}.plan.json").write_bytes(prev_raw)
                    staged_mem.clear()
                spill_root = stage_root
            (spill_root / f"{tile_id}.plan.json").write_bytes(raw)

        def _validate_and_stage(item):
            entry, tile_sources, store_pos = item
            plan_raw = src_stores[store_pos].read_bytes(entry["plan_file"])
            new_entry, new_raw, identical, pre = replan_tile(
                entry, plan_raw, columns_by_product, target_sources=tile_sources,
            )
            _stage_bytes(entry["tile_id"], new_raw)
            return new_entry, identical, pre

        # Pass 1 (L-r441-5): validate every tile and run the M-r441-2 pre-check before any create-only write.
        if workers == 1:
            results = [_validate_and_stage(item) for item in work_items]
        else:
            # Schedule heavier tiles first (ast tiles and larger projected_bytes) to reduce thread tail latency;
            # restore exact manifest tile order afterwards.
            order = sorted(
                range(len(work_items)),
                key=lambda idx: (
                    0 if work_items[idx][0].get("product") == "ast" else 1,
                    -int(work_items[idx][0].get("projected_bytes", 0)), idx,
                ),
            )
            with ThreadPoolExecutor(max_workers=workers) as pool:
                ordered_results = list(pool.map(_validate_and_stage, (work_items[idx] for idx in order)))
            results = [None] * len(work_items)
            for idx, item in zip(order, ordered_results, strict=True):
                results[idx] = item

        new_entries = [item[0] for item in results]
        identical_plans = sum(1 for item in results if item[1])
        pre_planned_total = {c: _empty_col_stats() for c in esa.AST_STAGE2_COLUMNS}
        pre_all_total = {c: _empty_col_stats() for c in esa.AST_STAGE2_COLUMNS}
        for _, _, (pre_p, pre_a) in results:
            if pre_p is not None:
                for col in esa.AST_STAGE2_COLUMNS:
                    _merge_col_stats(pre_planned_total[col], pre_p[col])
                    _merge_col_stats(pre_all_total[col], pre_a[col])
        _check_ast_stage2_precheck(columns_by_product, pre_planned_total, pre_all_total)

        shards = _assign_shards(new_entries, eff_shards)
        probe_total = sum(t["probe_row_groups"] for t in new_entries)
        if target_info is not None:
            src_meta = manifest.get("scope_meta") if isinstance(manifest.get("scope_meta"), dict) else {}
            new_scope = "candidates_and_controls"
            new_scope_meta = dict(
                scope=new_scope,
                run_list_sha256=src_meta.get("run_list_sha256", dza_runlist.RUNLIST_SHA256),
                roster_sha256=target_info["roster_sha256"],
                candidates_count=len(target_info["candidates"]),
                controls_count=len(target_info["controls"]),
                source_count=len(covered_sources),
                replan_source_manifest_sha256=source_manifest_sha,
                uncovered_regions=uncovered_regions,
                uncovered_source_count=len(uncovered_sources),
            )
            if len(manifest_shas) > 1:
                new_scope_meta["replan_source_manifest_sha256s"] = manifest_shas
            new_source_count = len(covered_sources)
            new_region_count = len(covered_regions)
            new_regions = covered_regions
            new_index_bytes = 0
        else:
            new_scope = manifest["scope"]
            new_scope_meta = manifest["scope_meta"]
            new_source_count = manifest["source_count"]
            new_region_count = manifest["region_count"]
            new_regions = manifest["regions"]
            new_index_bytes = manifest["index_bytes_read"]
        new_manifest = dict(
            version=1, stage="index", scope=new_scope, scope_meta=new_scope_meta,
            source_count=new_source_count, region_count=new_region_count,
            regions=new_regions, tile_count=len(new_entries),
            unique_row_groups=sum(t["unique_row_groups"] for t in new_entries),
            probe_row_groups=probe_total,
            projected_bytes=sum(t["projected_bytes"] for t in new_entries),
            projected_bytes_bound="upper_bound" if probe_total > 0 else "exact",
            projected_requests=sum(t["projected_requests"] for t in new_entries),
            index_bytes_read=new_index_bytes,
            column_set_sha256=column_set_sha256,
            shard_count=eff_shards, shards=shards, tiles=new_entries,
        )
        new_manifest_raw = _canon_bytes(new_manifest)

        # Pass 2: write validated plans and manifest create-only to out_store.
        def _write_staged(entry):
            if stage_root is None:
                staged_raw = staged_mem.pop(entry["tile_id"])
            else:
                staged_raw = (stage_root / f"{entry['tile_id']}.plan.json").read_bytes()
            out_store.write_create_only(entry["plan_file"], staged_raw)

        if workers == 1:
            for entry in new_entries:
                _write_staged(entry)
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                list(pool.map(_write_staged, new_entries))
        out_store.write_create_only("index_manifest.json", new_manifest_raw)
    finally:
        if stage_ctx is not None:
            stage_ctx.__exit__(None, None, None)
    new_manifest_sha = hashlib.sha256(new_manifest_raw).hexdigest()

    per_product = {}
    for prod in sorted({t["product"] for t in new_entries}):
        ptiles = [t for t in new_entries if t["product"] == prod]
        per_product[prod] = dict(
            tile_count=len(ptiles),
            unique_row_groups=sum(t["unique_row_groups"] for t in ptiles),
            probe_row_groups=sum(t["probe_row_groups"] for t in ptiles),
            projected_bytes=sum(t["projected_bytes"] for t in ptiles),
            projected_requests=sum(t["projected_requests"] for t in ptiles),
        )
    by_id = {t["tile_id"]: t for t in new_entries}
    shard_bytes = {str(s): sum(by_id[tid]["projected_bytes"] for tid in shards[str(s)]) for s in range(eff_shards)}
    precheck = dict(
        columns=_finalize_col_stats(pre_planned_total),
        all_row_groups=_finalize_col_stats(pre_all_total),
    )
    if precheck_out is not None:
        out_path = Path(precheck_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(_canon_bytes(precheck))

    wall_s = monotonic() - t0
    cpu_s = process_time() - c0
    peak_rss_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    summary = dict(
        column_set=column_set,
        column_set_sha256=column_set_sha256,
        columns={k: list(v) for k, v in columns_by_product.items()},
        source_manifest_sha256=source_manifest_sha,
        new_manifest_sha256=new_manifest_sha,
        byte_identical_manifest=new_manifest_raw == manifest_raw,
        byte_identical_plans=identical_plans,
        tile_count=len(new_entries),
        unique_row_groups=new_manifest["unique_row_groups"],
        probe_row_groups=probe_total,
        projected_bytes=new_manifest["projected_bytes"],
        projected_requests=new_manifest["projected_requests"],
        per_product=per_product,
        shard_count=eff_shards,
        shard_bytes=shard_bytes,
        min_shard_bytes=min(shard_bytes.values()),
        max_shard_bytes=max(shard_bytes.values()),
        **({"source_manifest_sha256s": manifest_shas} if len(manifest_shas) > 1 else {}),
        wall_s=round(wall_s, 4),
        cpu_s=round(cpu_s, 4),
        peak_rss_mb=round(peak_rss_mb, 2),
    )
    if target_info is not None:
        summary.update(
            target_roster_sha256=target_info["roster_sha256"],
            covered_region_count=len(covered_regions),
            covered_source_count=len(covered_sources),
            uncovered_regions=uncovered_regions,
            uncovered_sources=uncovered_sources,
        )
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--src", required=True, action="append",
                        help="Local shards dir or gs://.../out/shards prefix; repeat to union stage-1 manifests "
                             "(needs --target-roster; a tile in two sources is an error).")
    parser.add_argument("--out", required=True, help="Local output dir or create-only gs://... prefix.")
    parser.add_argument("--column-set", choices=("stage2", "baseline"), default="stage2")
    parser.add_argument("--af-columns", default=None, help="Optional comma-separated af column override.")
    parser.add_argument("--ast-columns", default=None, help="Optional comma-separated ast column override.")
    parser.add_argument("--precheck-out", type=Path, default=None, help="Optional JSON path for ast footer pre-check.")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--target-roster", type=Path, default=None,
                        help="Optional DZA large roster JSON to project offline onto stored G8 footers.")
    parser.add_argument("--exclude-parquet", type=Path, action="append", default=[],
                        help="Optional exclusion Parquet(s) that target calibration_controls must not overlap.")
    parser.add_argument("--shards", type=int, default=None, help="Optional shard count override (1..14).")
    parser.add_argument("--allow-uncovered", action="store_true",
                        help="Allow emitting covered-only plans while reporting uncovered_regions.")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    summary = replan(
        args.src[0] if len(args.src) == 1 else args.src, args.out, column_set=args.column_set,
        af_columns=args.af_columns.split(",") if args.af_columns else None,
        ast_columns=args.ast_columns.split(",") if args.ast_columns else None,
        precheck_out=args.precheck_out, workers=args.workers,
        target_roster=args.target_roster, excluded_paths=args.exclude_parquet,
        shard_count=args.shards, allow_uncovered=args.allow_uncovered,
    )
    print(json.dumps(summary, sort_keys=True))
    return 0
