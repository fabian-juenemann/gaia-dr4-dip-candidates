"""Derive the ESA bulk object pins of a calibration_inputs request from a pool Parquet (job a8pf2).

docs/CALIBRATION_INPUTS.md asks every request to pin, for GaiaSource, EpochPhotometry, VariEclipsingBinary and
SpuriousSignal, the two published `_index/` files and each whole original in the pool IDs' longest matching index
regions, plus the GaiaGap indexes and its whole file, with generation, byte count and SHA-256 taken from the private
staging receipts. This tool does exactly that, offline:

- `--root` is a local mirror of the private bucket tree holding, per product, `_index/` (both indexes and
  `index_receipt.json`) and the per-file staging receipts `<path>.json`. No payload is read or needed.
- `--listing` is a TSV `name<TAB>generation<TAB>size` of the same bucket objects (for example
  `gcloud storage objects list ... --format="value[separator='\\t'](name,generation,size)"`). It gives the index
  files' generations, which no receipt records, and cross-checks every original's receipt generation and size.

Routing reuses the builder's own `indexed_regions` (tools/build_calibration_inputs.py), so the pins cover exactly the
originals the builder and the cloud roster read. Any routed region without a verified complete copy (missing or
invalid receipt, receipt generation or size not equal to the live listing) stops the tool with the region names.
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.esa_request_pins import main
    raise SystemExit(main())

import argparse
from collections import defaultdict
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import fetch_esa_full as esa
from tools.build_calibration_inputs import indexed_regions

BUCKET_ROOT = "v1_release/esa_full_staging"
POOL_PRODUCTS = ("GaiaSource", "EpochPhotometry", "VariEclipsingBinary", "SpuriousSignal")
GAP_PRODUCT = "GaiaGap"
# technical: how many failing regions an error message names; the count is always given in full.
SHOW = 10


ALL = object()


class Incomplete(ValueError):
    """A routed region or index has no verified complete bucket copy."""


def read_listing(path):
    return read_listing_lines(Path(path).read_text(encoding="utf-8").splitlines())


def read_listing_lines(lines):
    listing = {}
    for line in lines:
        if not line.strip():
            continue
        name, generation, size = line.split("\t")
        if name in listing or not generation.isdecimal() or not size.isdecimal():
            raise ValueError(f"Invalid or duplicate listing line: {line!r}")
        listing[name] = (generation, int(size))
    return listing


def pool_ids(path):
    column = pq.read_table(path, columns=["source_id"]).column("source_id")
    if column.type != pa.int64() or column.null_count or len(column) == 0:
        raise ValueError("The pool needs a nonempty, non-null int64 source_id column")
    return set(column.to_pylist())


def product_pins(root, listing, name, ids):
    """Return (objects, summary) for one product.

    ids is a set of pool IDs, ALL (every region, GaiaGap) or None (the two indexes only, no pool yet)."""
    product = esa.PRODUCTS[name]
    prefix = f"{BUCKET_ROOT}/{name}"
    folder = Path(root) / prefix
    try:
        indexed, hashes = esa.read_index_snapshot(folder / "_index", product)
        receipt = json.loads((folder / "_index" / esa.INDEX_RECEIPT).read_bytes())
    except (OSError, ValueError) as exc:
        raise Incomplete(f"{name}: no verified index snapshot: {exc}") from exc
    objects = {}
    for index_name in esa.INDEX_NAMES:
        key = f"{prefix}/_index/{index_name}"
        live = listing.get(key)
        if live is None or live[1] != receipt[index_name]["bytes"]:
            raise Incomplete(f"{name}: index {index_name} is not listed with the receipt's byte count")
        objects[key] = dict(generation=live[0], bytes=live[1], sha256=hashes[index_name])
    routed = {} if ids is None else indexed_regions(name, indexed, None if ids is ALL else ids)
    failed = defaultdict(list)
    for region in sorted(routed):
        for file in indexed[region]:
            key = f"{prefix}/{file.path}"
            try:
                record = json.loads((folder / f"{file.path}.json").read_bytes())
                esa.validate_stage_receipt(record, file)
            except (OSError, ValueError) as exc:
                failed[region].append(f"{file.path}: {exc}")
                continue
            if listing.get(key) != (record["generation"], file.size):
                failed[region].append(f"{file.path}: receipt generation or size differs from the live listing")
                continue
            objects[key] = dict(generation=record["generation"], bytes=file.size, sha256=record["sha256"])
    if failed:
        shown = "; ".join(f"{region}: {msgs[0]}" for region, msgs in sorted(failed.items())[:SHOW])
        raise Incomplete(f"{name}: {len(failed)} routed region(s) without a verified complete copy: {shown}")
    originals = [key for key in objects if "/_index/" not in key]
    summary = dict(index_regions=len(indexed), routed_regions=len(routed), originals=len(originals),
                   original_bytes=sum(objects[key]["bytes"] for key in originals))
    return objects, summary


def derive(pool, root, listing):
    """Pin the indexes and GaiaGap always; the region originals only for a pool (pool=None: no pool exists yet)."""
    ids = None if pool is None else pool_ids(pool)
    listing = read_listing(listing)
    objects, summary = {}, dict(pool_ids=None if ids is None else len(ids))
    for name in (*POOL_PRODUCTS, GAP_PRODUCT):
        pins, summary[name] = product_pins(root, listing, name, ALL if name == GAP_PRODUCT else ids)
        objects.update(pins)
    return dict(sorted(objects.items())), summary


def merge(request, objects):
    """Add derived pins to a request; an existing key must already carry the same pin."""
    current = request["objects"]
    clash = sorted(key for key in objects.keys() & current.keys() if current[key] != objects[key])
    if clash:
        raise ValueError(f"Request already pins {len(clash)} object(s) differently, first {clash[0]}")
    return dict(request, objects=dict(sorted({**current, **objects}.items())))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--pool", type=Path, help="Local copy of the pinned pool Parquet; omit to pin indexes and GaiaGap only")
    parser.add_argument("--root", type=Path, required=True, help="Local mirror of the bucket tree (indexes, receipts)")
    parser.add_argument("--listing", type=Path, required=True, help="TSV name, generation, size of the staged objects")
    parser.add_argument("--request", type=Path, help="Request JSON to fill")
    parser.add_argument("--out", type=Path, help="New request JSON (create-only); requires --request")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)  # integ22: integ21 F2 class, no unregistered output inside WORK_OUT
    if (args.request is None) != (args.out is None):
        parser.error("--request and --out go together")
    try:
        objects, summary = derive(args.pool, args.root, args.listing)
        if args.request is not None:
            filled = merge(json.loads(args.request.read_bytes()), objects)
            with args.out.open("x", encoding="utf-8") as stream:
                stream.write(json.dumps(filled, indent=2, sort_keys=True) + "\n")
    except (OSError, ValueError, pa.ArrowException) as exc:
        parser.exit(1, f"{parser.prog}: {exc}\n")
    print(json.dumps(dict(summary, pinned_objects=len(objects)), sort_keys=True))
    return 0

