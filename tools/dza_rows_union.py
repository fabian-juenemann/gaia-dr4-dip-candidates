"""Union of N pinned DZA/ESA stage-2 rows stores for one control pool: CTLRC containment, rest list, staged af/ast."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.dza_rows_union import main

    raise SystemExit(main())

import argparse
import hashlib
import json
from pathlib import Path

import pyarrow as pa

from cat1 import dza_runlist, egress, fetch_esa as esa
from tools import dza_controls_roster as ctl_roster, dza_controls_stage as ctl_stage, dza_replan

ENDPOINTS = ("dza", "esa_datalink")
ORIGIN_FIELDS = (pa.field("origin_store", pa.string()), pa.field("origin_endpoint", pa.string()))
STORE_KEYS = {"name", "endpoint", "rows_store", "manifest", "roster"}
PIN_KEYS = {"object", "generation", "sha256"}


def _pin(store, role):
    pin = store.get(role)
    if not isinstance(pin, dict) or set(pin) != PIN_KEYS:
        raise ValueError(f"Unpinned store {store.get('name')!r}: {role} needs exactly object, generation, sha256")
    if (not isinstance(pin["object"], str) or not pin["object"].startswith("v1_release/")
            or type(pin["generation"]) is not int or pin["generation"] <= 0):
        raise ValueError(f"Unpinned store {store.get('name')!r}: invalid {role} object or generation")
    ctl_stage._require_sha256(pin["sha256"], f"store {store.get('name')!r} {role}")
    return pin


def load_spec(path, expected_sha256):
    """Read the pinned store spec: {"version": 1, "stores": [{name, endpoint, rows_store, manifest pin, roster pin}]}."""
    raw = ctl_stage._read_regular_file(path, "store spec")
    if hashlib.sha256(raw).hexdigest() != ctl_stage._require_sha256(expected_sha256, "store spec"):
        raise ValueError("Store spec SHA-256 mismatch")
    spec = json.loads(raw, object_pairs_hook=egress.unique_fields)
    stores = spec.get("stores") if isinstance(spec, dict) else None
    if not isinstance(spec, dict) or set(spec) != {"version", "stores"} or spec["version"] != 1 or not stores:
        raise ValueError("Store spec must be {version: 1, stores: [...]} with at least one store")
    names = set()
    for store in stores:
        if not isinstance(store, dict) or set(store) != STORE_KEYS:
            raise ValueError(f"Unpinned store {store!r}: needs exactly {sorted(STORE_KEYS)}")
        if not isinstance(store["name"], str) or not store["name"] or store["name"] in names:
            raise ValueError(f"Store name missing or repeated: {store['name']!r}")
        names.add(store["name"])
        if store["endpoint"] not in ENDPOINTS:
            raise ValueError(f"Store {store['name']!r} endpoint must be one of {ENDPOINTS}")
        if not isinstance(store["rows_store"], str) or not store["rows_store"]:
            raise ValueError(f"Store {store['name']!r} has no rows_store")
        _pin(store, "manifest")
        _pin(store, "roster")
    return spec, hashlib.sha256(raw).hexdigest()


def _read_pinned(pins_root, pin, label):
    raw = ctl_stage._read_regular_file(Path(pins_root) / pin["object"], label)
    if hashlib.sha256(raw).hexdigest() != pin["sha256"]:
        raise ValueError(f"{label} SHA-256 mismatch for {pin['object']}")
    return raw


def store_held_ids(store, pins_root):
    """Verify one store's manifest and roster pins and their binding; return (manifest, manifest_sha, held IDs)."""
    name = store["name"]
    manifest_raw = _read_pinned(pins_root, store["manifest"], f"store {name!r} manifest")
    roster_raw = _read_pinned(pins_root, store["roster"], f"store {name!r} roster")
    manifest = json.loads(manifest_raw, object_pairs_hook=egress.unique_fields)
    if (manifest.get("version") != 1 or manifest.get("stage") != "index"
            or manifest.get("column_set_sha256") != esa.dza_column_set_hash()
            or not isinstance(manifest.get("tiles"), list) or not manifest["tiles"]):
        raise ValueError(f"Store {name!r}: invalid or column-mismatched index_manifest.json")
    roster = egress._parse_dza_roster(roster_raw, pilot=False, large=True)
    scope = manifest.get("scope")
    if scope == ctl_stage.sharded.SCOPE_CANDIDATES_CONTROLS:
        if ctl_stage._require_replan_scope_meta(manifest) != store["roster"]["sha256"]:
            raise ValueError(f"Store {name!r}: manifest roster_sha256 does not match the pinned roster")
        held = roster["calibration_controls"] | roster["candidates"]
    elif scope == "full_run_list":
        # The run-list manifest binds no roster SHA-256; bind by the release run-list cohort count instead.
        held = roster.get(dza_runlist.COHORT, frozenset())
        meta = manifest.get("scope_meta") or {}
        if not held or not (len(held) == manifest.get("source_count") == meta.get("source_count")):
            raise ValueError(f"Store {name!r}: run-list roster count does not match the full_run_list manifest")
    else:
        raise ValueError(f"Store {name!r}: unsupported manifest scope {scope!r}")
    if len(held) != manifest.get("source_count"):
        raise ValueError(f"Store {name!r}: roster holds {len(held)} IDs, manifest source_count {manifest.get('source_count')}")
    return manifest, hashlib.sha256(manifest_raw).hexdigest(), held


def read_pool(pool_path, pool_sha256):
    ids, sha = ctl_roster._read_int64_source_ids(
        pool_path, expected_sha256=ctl_stage._require_sha256(pool_sha256, "pool"), label="pool Parquet")
    if not ids:
        raise ValueError("Pool Parquet has zero source IDs")
    return ids, sha


def containment(pool_ids, held_by_store):
    """CTLRC: map every pool ID to the first store (spec order) whose roster holds it; return (origin map, missing IDs)."""
    origin, missing = {}, []
    for sid in pool_ids:
        owner = next((name for name, held in held_by_store if sid in held), None)
        if owner is None:
            missing.append(sid)
        else:
            origin[sid] = owner
    return origin, missing


def _create_json(path, value):
    dest = Path(path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    raw = dza_replan._canon_bytes(value)
    with dest.open("xb") as stream:
        stream.write(raw)
    return hashlib.sha256(raw).hexdigest()


def plan_rest(pool_path, pool_sha256, spec_path, spec_sha256, pins_root, out_dir):
    """Write the exact pool IDs held by no store as a DZA-format control roster plus a summary (create-only)."""
    spec, spec_sha = load_spec(spec_path, spec_sha256)
    pool_ids, pool_sha = read_pool(pool_path, pool_sha256)
    held = [(s["name"], store_held_ids(s, pins_root)[2]) for s in spec["stores"]]
    origin, rest = containment(pool_ids, held)
    rest_sha = _create_json(Path(out_dir) / "rest_roster.json", {"calibration_controls": rest, "candidates": []})
    summary = dict(
        pool_sha256=pool_sha, pool_count=len(pool_ids), spec_sha256=spec_sha,
        rest_roster_sha256=rest_sha, rest_count=len(rest),
        held_by_store={name: sum(1 for v in origin.values() if v == name) for name, _ in held},
    )
    _create_json(Path(out_dir) / "rest_summary.json", summary)
    return summary


def union_stage(pool_path, pool_sha256, spec_path, spec_sha256, pins_root, out_dir, *,
                af_object=None, ast_object=None, require_request_logs=True, gcs_read_factory=None, create=None):
    """Verify every store, refuse missing pool IDs and conflicting duplicates, write af/ast with origin columns."""
    if bool(af_object is None) != bool(ast_object is None):
        raise ValueError("Pass both af_object and ast_object, or neither")
    targets = {"af": af_object, "ast": ast_object}
    for product, obj in targets.items():
        if obj is not None:
            ctl_stage._validate_target_object(product, obj)
    spec, spec_sha = load_spec(spec_path, spec_sha256)
    pool_ids, pool_sha = read_pool(pool_path, pool_sha256)
    loaded = [(s, *store_held_ids(s, pins_root)) for s in spec["stores"]]
    _, missing = containment(pool_ids, [(s["name"], held) for s, _, _, held in loaded])
    if missing:
        raise ValueError(
            f"CTLRC failed: {len(missing)} of {len(pool_ids)} pool ID(s) held by no store "
            f"(first IDs: {missing[:ctl_stage.REPORTED_ESCAPE_ID_LIMIT]}); run plan-rest and read them first")
    keep = set(pool_ids)
    union = {prod: {} for prod in sorted(egress.DZA_PRODUCTS)}
    stores_report = []
    for store, manifest, manifest_sha, _held in loaded:
        rstore, _ = dza_replan._open_src_store(store["rows_store"], gcs_read_factory=gcs_read_factory)
        rows, tiles, reqlogs = ctl_stage.read_store_rows(
            rstore, manifest["tiles"], manifest_sha, require_request_logs=require_request_logs, keep_ids=keep)
        dups = 0
        for product, by_key in rows.items():
            for key, row in by_key.items():
                tagged = dict(row, origin_store=store["name"], origin_endpoint=store["endpoint"])
                if key in union[product]:
                    prior = union[product][key]
                    if {c: prior[c] for c in row} != row:
                        raise ValueError(
                            f"Conflicting duplicate {product} row for key {key} in stores "
                            f"{prior['origin_store']!r} and {store['name']!r}")
                    dups += 1
                    continue
                union[product][key] = tagged
        stores_report.append(dict(name=store["name"], endpoint=store["endpoint"], manifest_sha256=manifest_sha,
                                  roster_sha256=store["roster"]["sha256"], tiles_verified=tiles,
                                  request_log_records_verified=reqlogs, identical_duplicates_skipped=dups))
    files, without_rows, objects = {}, {}, {}
    writer = None
    if af_object is not None:
        writer = create or ctl_stage.stage_calibration_pool._cloud_create(ctl_stage.CloudStore())
    for product, by_key in union.items():
        schema = pa.schema(list(esa.SCHEMAS[product]) + list(ORIGIN_FIELDS))
        ordered = [by_key[key] for key in sorted(by_key)]
        local = Path(out_dir) / f"{product}.parquet"
        sums = ctl_stage._write_create_only_parquet(local, pa.Table.from_pylist(ordered, schema=schema))
        files[product] = dict(path=str(local), rows=len(ordered), **sums)
        without_rows[product] = len(keep - {key[0] for key in by_key})
        if writer is not None:
            ref = ctl_stage.build.put_piece(local, targets[product], writer)
            objects[targets[product]] = {k: ref[k] for k in ("generation", "bytes", "sha256")}
    return dict(pool_sha256=pool_sha, pool_count=len(pool_ids), spec_sha256=spec_sha, containment="CONTAINED",
                stores=stores_report, files=files, pool_ids_without_rows=without_rows,
                assets={p: o for p, o in targets.items() if o is not None}, objects=objects)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan-rest", "stage"))
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--pool-sha256", required=True)
    parser.add_argument("--stores", type=Path, required=True, help="pinned store spec JSON")
    parser.add_argument("--stores-sha256", required=True)
    parser.add_argument("--pins-root", type=Path, required=True,
                        help="local directory holding generation-pinned copies of every manifest and roster object")
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--af-object", default=None, help="stage only: create-only upload target for af.parquet")
    parser.add_argument("--ast-object", default=None, help="stage only: create-only upload target for ast.parquet")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out_dir)
    common = (args.pool, args.pool_sha256, args.stores, args.stores_sha256, args.pins_root, args.out_dir)
    if args.command == "plan-rest":
        if args.af_object or args.ast_object:
            parser.error("--af-object and --ast-object apply to stage only")
        result = plan_rest(*common)
    else:
        result = union_stage(*common, af_object=args.af_object, ast_object=args.ast_object)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0
