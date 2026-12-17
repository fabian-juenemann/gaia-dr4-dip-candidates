"""Verify sharded DZA stage-2 row checkpoints and stage merged af/ast Parquets for calibration inputs."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.dza_controls_stage import main

    raise SystemExit(main())

import argparse
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import egress, fetch_dza_sharded as sharded, fetch_esa as esa
from cat1.calibration import inputs
from cat1.fetch_esa_full import CloudStore
from tools import build_calibration_inputs as build, dza_controls_roster as ctl_roster, dza_replan, stage_calibration_pool
from tools.backup_manifest import open_regular


# PROPOSED (rule 28, FP13 external path, 2026-12-10): no external literature source found
# for how many escaped Gaia source_id values to print in the containment-guard error
# message (searched docs/PREREGISTRATION.md, docs/CALIBRATION_PLAN.md,
# research/owner_answer*); chosen before any live control-star DZA read to match the
# 10-item preview slice in tools/dza_replan.py:629 (uncovered_regions[:10]).
# Display-only slice on an already-failing ValueError; cannot change pass/fail or data values.
REPORTED_ESCAPE_ID_LIMIT = 10


def _read_regular_file(path, label):
    resolved = Path(path).absolute()
    if any(part.is_symlink() for part in (resolved, *resolved.parents)):
        raise egress.Denied(f"Refusing symlink in {label} path: {path}")
    with open_regular(Path(resolved.anchor), resolved.relative_to(resolved.anchor).as_posix()) as stream:
        return stream.read()


def _require_sha256(value, label):
    if not isinstance(value, str) or not egress.HEX_SHA256.fullmatch(value):
        raise ValueError(f"Invalid or missing 64-hex SHA-256 for {label}")
    return value


def _require_replan_scope_meta(manifest):
    """Require replanned candidates_and_controls scope_meta with zero uncovered sources and 64-hex roster_sha256."""
    scope_meta = manifest.get("scope_meta")
    if not isinstance(scope_meta, dict):
        raise ValueError("Stage-1 index_manifest.json is missing required superset replan binding: scope_meta")
    if (manifest.get("scope") != sharded.SCOPE_CANDIDATES_CONTROLS
            or scope_meta.get("scope") != sharded.SCOPE_CANDIDATES_CONTROLS):
        raise ValueError(
            "Stage-1 index_manifest.json is missing required superset replan binding: "
            f"scope must be {sharded.SCOPE_CANDIDATES_CONTROLS!r}"
        )
    if "uncovered_source_count" not in scope_meta:
        raise ValueError(
            "Stage-1 index_manifest.json is missing required superset replan binding: uncovered_source_count"
        )
    uncovered = scope_meta["uncovered_source_count"]
    if type(uncovered) is not int or uncovered != 0 or scope_meta.get("uncovered_regions"):
        raise ValueError(
            f"Stage-1 index_manifest.json has invalid or non-zero uncovered_source_count: {uncovered!r}"
        )
    if "roster_sha256" not in scope_meta:
        raise ValueError(
            "Stage-1 index_manifest.json is missing required superset replan binding: roster_sha256"
        )
    return _require_sha256(scope_meta["roster_sha256"], "stage-1 manifest superset replan roster_sha256")


def verify_pool_superset_containment(
    pool_path, superset_roster_path, *, superset_roster_sha256,
    roster_summary_path, pool_manifest_path, pool_manifest_sha256,
    pool_sha256, expected_manifest_roster_sha256=None, allow_bootstrap=False,
):
    """Fail-closed post-POOLRUN containment, receipt, and exclusion-roster binding guard (M1, M3, L3, rule 16).

    allow_bootstrap=True accepts only an unmeasured bootstrap pool receipt and refuses a measured one
    (build._verify_pool_receipt_for_staging); the containment check itself is unchanged.
    """
    superset_sha = _require_sha256(superset_roster_sha256, "pinned superset roster")
    pm_sha = _require_sha256(pool_manifest_sha256, "pool manifest")
    expected_pool_sha = _require_sha256(pool_sha256, "post-POOLRUN pool Parquet")
    if expected_manifest_roster_sha256 is not None:
        if _require_sha256(expected_manifest_roster_sha256, "stage-1 manifest roster") != superset_sha:
            raise ValueError(
                "Stage-1 index_manifest roster_sha256 does not match pinned superset roster SHA-256"
            )

    roster_raw = _read_regular_file(superset_roster_path, "pinned superset roster")
    actual_roster_sha = hashlib.sha256(roster_raw).hexdigest()
    if actual_roster_sha != superset_sha:
        raise ValueError(
            f"Pinned superset roster SHA-256 mismatch: expected {superset_sha}, got {actual_roster_sha}"
        )
    roster = egress._parse_dza_roster(roster_raw, pilot=False, large=True)
    superset_ids = set(roster["calibration_controls"])
    if not superset_ids:
        raise ValueError("Pinned superset roster has empty calibration_controls")

    summary_raw = _read_regular_file(roster_summary_path, "superset roster summary")
    summary = json.loads(summary_raw, object_pairs_hook=egress.unique_fields)
    if not isinstance(summary, dict):
        raise ValueError("Superset roster summary must be a JSON object")
    if summary.get("sha256") != superset_sha:
        raise ValueError("Superset roster summary sha256 does not match pinned superset roster")
    if summary.get("calibration_controls_count") != len(superset_ids):
        raise ValueError("Superset roster summary control count does not match pinned superset roster")
    cand_sha = _require_sha256(summary.get("candidates_sha256"), "superset summary candidates_sha256")
    camp_sha = _require_sha256(summary.get("campaign_sha256"), "superset summary campaign_sha256")

    pm_path = Path(pool_manifest_path).absolute()
    if any(part.is_symlink() for part in (pm_path, *pm_path.parents)):
        raise egress.Denied(f"Refusing symlink in pool manifest path: {pool_manifest_path}")
    pm_raw = build._read_pool_manifest(pm_path)
    actual_pm_sha = hashlib.sha256(pm_raw).hexdigest()
    if actual_pm_sha != pm_sha:
        raise ValueError(f"Pool manifest SHA-256 mismatch: expected {pm_sha}, got {actual_pm_sha}")
    pm = json.loads(pm_raw, object_pairs_hook=egress.unique_fields)
    assets = pm.get("assets") if isinstance(pm, dict) else None
    expected_keys = {"version", "scope", "g_edges", "assets", "receipts"}
    expected_roles = {"candidates", "campaign", *build.POOL_ROLES}
    if (not isinstance(pm, dict) or set(pm) != expected_keys or pm.get("version") != 1
            or pm.get("scope") != build.POOL_SCOPE or not isinstance(assets, dict)
            or set(assets) != expected_roles):
        raise ValueError("Invalid or incomplete version-1 pool inventory manifest")
    pm_cand_sha = _require_sha256(
        assets["candidates"].get("sha256") if isinstance(assets["candidates"], dict) else None,
        "pool manifest candidates sha256",
    )
    pm_camp_sha = _require_sha256(
        assets["campaign"].get("sha256") if isinstance(assets["campaign"], dict) else None,
        "pool manifest campaign sha256",
    )
    if cand_sha != pm_cand_sha:
        raise ValueError(
            f"Exclusion candidates SHA-256 mismatch between superset summary ({cand_sha}) "
            f"and pool manifest ({pm_cand_sha})"
        )
    if camp_sha != pm_camp_sha:
        raise ValueError(
            f"Exclusion campaign SHA-256 mismatch between superset summary ({camp_sha}) "
            f"and pool manifest ({pm_camp_sha})"
        )

    receipt_path = build.pool_receipt_path(Path(pool_path))
    receipt_raw = _read_regular_file(receipt_path, "post-POOLRUN pool receipt")
    pool_receipt = json.loads(receipt_raw, object_pairs_hook=egress.unique_fields)
    build._verify_pool_receipt_for_staging(pool_receipt, expected_pool_sha, allow_bootstrap=allow_bootstrap)
    if pool_receipt.get("manifest_sha256") != pm_sha:
        raise ValueError(
            "Post-POOLRUN pool receipt manifest_sha256 does not match pinned pool_manifest.json"
        )

    pool_ids, actual_pool_sha = ctl_roster._read_int64_source_ids(
        pool_path, expected_sha256=expected_pool_sha, label="post-POOLRUN pool Parquet", allow_duplicates=False,
    )
    if not pool_ids:
        raise ValueError("Post-POOLRUN pool Parquet has zero control IDs")
    if type(pool_receipt.get("selected")) is not int or pool_receipt["selected"] != len(pool_ids):
        raise ValueError("Post-POOLRUN pool receipt selected count does not match pool Parquet row count")
    pool_set = set(pool_ids)
    escaped = sorted(pool_set - superset_ids)
    if escaped:
        shown = escaped[:REPORTED_ESCAPE_ID_LIMIT]
        raise ValueError(
            f"Post-POOLRUN pool containment failed: {len(escaped)} of {len(pool_set)} pool control ID(s) "
            f"escaped pinned superset roster (first IDs: {shown}); fail closed, no fallback DZA read"
        )
    return dict(
        status="CONTAINED",
        pool_sha256=actual_pool_sha,
        pool_receipt_sha256=hashlib.sha256(receipt_raw).hexdigest(),
        pool_control_count=len(pool_set),
        superset_roster_sha256=superset_sha,
        superset_control_count=len(superset_ids),
        escaped_count=0,
        pool_manifest_sha256=pm_sha,
        candidates_sha256=cand_sha,
        campaign_sha256=camp_sha,
    )


def _validate_target_object(product, obj_path):
    allowed = build.ROLE_PREFIX[product]
    if (not isinstance(obj_path, str) or not obj_path.startswith(allowed)
            or not obj_path.endswith(".parquet") or not inputs.OBJECT_PATH.fullmatch(obj_path)):
        raise ValueError(f"Staged {product} object must be a .parquet path under {allowed}: {obj_path!r}")
    return obj_path


def _write_create_only_parquet(path, table):
    dest = Path(path)
    if any(part.is_symlink() for part in (dest, *dest.parents)):
        raise egress.Denied(f"Refusing symlink in staged DZA Parquet path: {path}")
    dest.parent.mkdir(parents=True, exist_ok=True)
    with dest.open("xb") as stream:
        pq.write_table(table, stream, compression="zstd", store_schema=True)
    return build.hashes(dest)


def read_store_rows(rstore, tiles, manifest_sha, *, require_request_logs=True, keep_ids=None):
    """Verify every stage-2 checkpoint of one rows store and return its af/ast rows keyed by (source_id, transit_id).

    keep_ids=None keeps every row (single-store staging); a set keeps only rows of those source IDs (union staging).
    """
    rows_by_product = {prod: {} for prod in sorted(egress.DZA_PRODUCTS)}
    tiles_verified, reqlog_records = 0, 0
    for entry in tiles:
        tile_id, product = entry["tile_id"], entry["product"]
        if product not in egress.DZA_PRODUCTS:
            raise egress.Denied(f"Unexpected DZA product {product!r} in {tile_id}")
        ckpt_raw = rstore.read_bytes(f"checkpoints/{tile_id}.json")
        if ckpt_raw is None:
            raise FileNotFoundError(f"Missing stage-2 checkpoint for tile {tile_id}")
        ckpt = json.loads(ckpt_raw, object_pairs_hook=egress.unique_fields)
        if (ckpt.get("version") != 1 or ckpt.get("tile_id") != tile_id
                or ckpt.get("manifest_sha256") != manifest_sha
                or ckpt.get("plan_sha256") != entry["plan_sha256"]):
            raise ValueError(f"Stage-2 checkpoint binding mismatch for tile {tile_id}")
        if ckpt.get("failed_sources") != 0:
            raise ValueError(f"Tile {tile_id} has {ckpt.get('failed_sources')} failed source(s)")
        payload_raw = rstore.read_bytes(ckpt["payload_object"])
        if payload_raw is None:
            raise FileNotFoundError(f"Missing stage-2 payload {ckpt['payload_object']} for {tile_id}")
        if (len(payload_raw) != ckpt["payload_bytes"]
                or hashlib.sha256(payload_raw).hexdigest() != ckpt["payload_sha256"]):
            raise ValueError(f"Stage-2 payload hash or byte mismatch for tile {tile_id}")
        if require_request_logs or "request_log_objects" in ckpt:
            batches = ckpt.get("request_log_objects")
            if not isinstance(batches, list):
                raise ValueError(f"Missing durable request_log_objects in checkpoint for {tile_id}")
            sharded._verify_request_log_batches(
                rstore, tile_id, batches, ckpt.get("request_log_bytes", -1),
                ckpt.get("request_log_count", -1), set(),
            )
            if ckpt.get("bytes_read", 0) > 0 and ckpt.get("request_log_count", 0) <= 0:
                raise ValueError(f"Zero logged requests for non-empty DZA read on {tile_id}")
            reqlog_records += ckpt.get("request_log_count", 0)
        payload = json.loads(payload_raw, object_pairs_hook=egress.unique_fields)
        if (payload.get("version") != 1 or payload.get("tile_id") != tile_id
                or payload.get("product") != product or len(payload.get("rows", [])) != ckpt["row_count"]):
            raise ValueError(f"Stage-2 payload metadata mismatch for tile {tile_id}")
        schema_cols = esa.SCHEMAS[product].names
        dest_map = rows_by_product[product]
        for row in payload["rows"]:
            if keep_ids is not None and row["source_id"] not in keep_ids:
                continue
            key = (row["source_id"], row["transit_id"])
            clean = {col: row.get(col) for col in schema_cols}
            if key in dest_map:
                if dest_map[key] != clean:
                    raise ValueError(f"Conflicting duplicate {product} row for key {key}")
                continue
            dest_map[key] = clean
        tiles_verified += 1

    return rows_by_product, tiles_verified, reqlog_records


def stage_controls_dza(
    manifest_path, rows_store, out_dir, *,
    pool_path, pool_sha256, superset_roster_path, superset_roster_sha256,
    roster_summary_path, pool_manifest_path, pool_manifest_sha256,
    af_object=None, ast_object=None,
    require_request_logs=True, create=None, store=None, gcs_read_factory=None, allow_bootstrap=False,
):
    """Verify post-POOLRUN pool containment and every stage-2 checkpoint, merge af/ast Parquets, and optionally upload create-only."""
    if create is not None and store is not None:
        raise ValueError("Pass either create or store, not both")
    if bool(af_object is None) != bool(ast_object is None):
        raise ValueError("Pass both af_object and ast_object, or neither")

    mpath = Path(manifest_path).absolute()
    if any(part.is_symlink() for part in (mpath, *mpath.parents)):
        raise egress.Denied(f"Refusing symlink in manifest path: {manifest_path}")
    manifest_raw = mpath.read_bytes()
    manifest_sha = hashlib.sha256(manifest_raw).hexdigest()
    manifest = json.loads(manifest_raw, object_pairs_hook=egress.unique_fields)
    tiles = manifest.get("tiles")
    if (manifest.get("version") != 1 or manifest.get("stage") != "index"
            or manifest.get("column_set_sha256") != esa.dza_column_set_hash()
            or not isinstance(tiles, list) or not tiles):
        raise ValueError("Invalid or column-mismatched stage-1 index_manifest.json")
    manifest_roster_sha = _require_replan_scope_meta(manifest)
    containment = verify_pool_superset_containment(
        pool_path, superset_roster_path, superset_roster_sha256=superset_roster_sha256,
        roster_summary_path=roster_summary_path, pool_manifest_path=pool_manifest_path,
        pool_manifest_sha256=pool_manifest_sha256, pool_sha256=pool_sha256,
        expected_manifest_roster_sha256=manifest_roster_sha, allow_bootstrap=allow_bootstrap,
    )

    if not isinstance(rows_store, (str, Path)) and hasattr(rows_store, "read_bytes"):
        rstore = rows_store
    else:
        rstore, _ = dza_replan._open_src_store(rows_store, gcs_read_factory=gcs_read_factory)

    rows_by_product, tiles_verified, reqlog_records = read_store_rows(
        rstore, tiles, manifest_sha, require_request_logs=require_request_logs,
    )

    out_root = Path(out_dir)
    files, objects, assets = {}, {}, {}
    writer = (create if create is not None else stage_calibration_pool._cloud_create(CloudStore() if store is None else store)) if af_object else None
    for product, obj_path in (("af", af_object), ("ast", ast_object)):
        schema = esa.SCHEMAS[product]
        ordered = [rows_by_product[product][key] for key in sorted(rows_by_product[product])]
        table = pa.Table.from_pylist(ordered, schema=schema)
        local_path = out_root / f"{product}.parquet"
        sums = _write_create_only_parquet(local_path, table)
        files[product] = dict(path=str(local_path), rows=len(ordered), **sums)
        if obj_path is not None:
            _validate_target_object(product, obj_path)
            ref = build.put_piece(local_path, obj_path, writer)
            assets[product] = obj_path
            objects[obj_path] = {k: ref[k] for k in ("generation", "bytes", "sha256")}
    return dict(
        manifest_sha256=manifest_sha, containment=containment, tiles_verified=tiles_verified,
        request_log_records_verified=reqlog_records, files=files, assets=assets, objects=objects,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--rows-store", required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--pool-sha256", required=True)
    parser.add_argument("--superset-roster", type=Path, required=True)
    parser.add_argument("--superset-roster-sha256", required=True)
    parser.add_argument("--roster-summary", type=Path, required=True)
    parser.add_argument("--pool-manifest", type=Path, required=True)
    parser.add_argument("--pool-manifest-sha256", required=True)
    parser.add_argument("--af-object", default=None)
    parser.add_argument("--ast-object", default=None)
    parser.add_argument("--bootstrap", action="store_true",
                        help="Accept only an unmeasured bootstrap pool receipt for initial input staging")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out_dir)
    result = stage_controls_dza(
        args.manifest, args.rows_store, args.out_dir,
        pool_path=args.pool, pool_sha256=args.pool_sha256,
        superset_roster_path=args.superset_roster,
        superset_roster_sha256=args.superset_roster_sha256,
        roster_summary_path=args.roster_summary,
        pool_manifest_path=args.pool_manifest,
        pool_manifest_sha256=args.pool_manifest_sha256,
        af_object=args.af_object, ast_object=args.ast_object, allow_bootstrap=args.bootstrap,
    )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0
