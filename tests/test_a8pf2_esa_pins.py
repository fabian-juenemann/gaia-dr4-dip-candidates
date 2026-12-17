"""Job a8pf2: ESA bulk request pins derived from a pool Parquet (tools/esa_request_pins.py)."""

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cat1 import fetch_esa_full as esa
from cat1.fetch_bulk import region_code
from tools import esa_request_pins as pins

ROUTED_ID = 2**53 + 1  # region code 0001000000000, so region "0001"
UTC = "2026-12-05T00:00:00+00:00"
REAL = Path("/work/realdata/a8pf2")
DRAFTS = Path(__file__).resolve().parents[1] / "research" / "a8pf1_requests_DRAFT"
NAME = "VariEclipsingBinary"
PREFIX = f"{pins.BUCKET_ROOT}/{NAME}"


def stage(root, regions):
    """Write a staged index snapshot and receipts (no payloads); return the TSV listing lines."""
    product = esa.PRODUCTS[NAME]
    folder = root / PREFIX
    sums, sizes, listing = [], [], []
    for n, region in enumerate(regions):
        path = f"data/region={region}/sector_001/{NAME}_{region}_001_001.parquet"
        md5, size, generation = f"{n:032x}", 1000 + n, str(100 + n)
        sums.append(f"{md5} *./{path}\n")
        sizes.append(f"./{path}\t{size}\n")
        receipt = folder / f"{path}.json"
        receipt.parent.mkdir(parents=True)
        receipt.write_text(json.dumps(dict(
            version=1, status="VERIFIED", md5_verified=True, path=path, url=product.base + path, bytes=size,
            md5=md5, origin="ESA_BULK", retrieved_utc=UTC, sha256=f"{n:064x}", generation=generation)))
        listing.append(f"{PREFIX}/{path}\t{generation}\t{size}")
    index = folder / "_index"
    index.mkdir(parents=True)
    record = {}
    for name, lines in zip(esa.INDEX_NAMES, (sums, sizes), strict=True):
        body = "".join(lines).encode()
        (index / name).write_bytes(body)
        record[name] = esa.index_entry(product, name, body, UTC)
        listing.append(f"{PREFIX}/_index/{name}\t7{len(body)}\t{len(body)}")
    (index / esa.INDEX_RECEIPT).write_text(json.dumps(record))
    return listing


def test_unrouted_gap_ignored_unindexed_id_refused_and_index_only_mode(tmp_path):
    routed, other = region_code(ROUTED_ID)[:4], "0002"
    lines = stage(tmp_path, [routed, other])
    listing = pins.read_listing_lines(lines)
    (tmp_path / PREFIX / f"data/region={other}/sector_001/{NAME}_{other}_001_001.parquet.json").unlink()
    objects, summary = pins.product_pins(tmp_path, listing, NAME, {ROUTED_ID})
    assert summary == dict(index_regions=2, routed_regions=1, originals=1, original_bytes=1000)
    assert sorted(objects) == [f"{PREFIX}/_index/{n}" for n in esa.INDEX_NAMES] + [
        f"{PREFIX}/data/region={routed}/sector_001/{NAME}_{routed}_001_001.parquet"]
    # A pool without a published region is refused by the builder's own router.
    with pytest.raises(ValueError, match="No indexed"):
        pins.product_pins(tmp_path, listing, NAME, {5})
    # Index-only mode pins the two indexes and no original.
    assert len(pins.product_pins(tmp_path, listing, NAME, None)[0]) == 2


@pytest.mark.parametrize("defect", ["missing receipt", "stale generation"])
def test_routed_region_without_verified_complete_copy_stops(tmp_path, defect):
    routed = region_code(ROUTED_ID)[:4]
    lines = stage(tmp_path, [routed])
    path = f"{PREFIX}/data/region={routed}/sector_001/{NAME}_{routed}_001_001.parquet"
    listing = pins.read_listing_lines(lines)
    if defect == "missing receipt":
        (tmp_path / f"{path}.json").unlink()
    else:
        listing[path] = ("999", listing[path][1])
    with pytest.raises(pins.Incomplete, match=f"1 routed region.*{routed}"):
        pins.product_pins(tmp_path, listing, NAME, {ROUTED_ID})


def test_merge_refuses_a_different_existing_pin():
    key = f"{PREFIX}/_index/_MD5SUM.txt"
    request = dict(objects={key: dict(generation="1", bytes=2, sha256="a" * 64)})
    with pytest.raises(ValueError, match="differently"):
        pins.merge(request, {key: dict(generation="1", bytes=2, sha256="b" * 64)})


@pytest.mark.skipif(not (REAL / "listing_esa_full_staging.tsv").is_file(), reason="real staging mirror not on this box")
def test_real_bootstrap_pool_pins_match_live_listing_and_drafts():
    listing_path = REAL / "listing_esa_full_staging.tsv"
    pool = REAL / "calpool_bootstrap_20261210.parquet"
    objects, summary = pins.derive(pool, REAL, listing_path)
    assert summary["pool_ids"] == 14_000
    assert {k: (v["routed_regions"], v["originals"]) for k, v in summary.items() if k != "pool_ids"} == {
        "GaiaSource": (1685, 2678), "EpochPhotometry": (1685, 32255), "VariEclipsingBinary": (1685, 1685),
        "SpuriousSignal": (1685, 1685), "GaiaGap": (1, 1)}
    live = pins.read_listing(listing_path)
    assert all(live[key] == (pin["generation"], pin["bytes"]) for key, pin in objects.items())
    boot = json.loads((DRAFTS / "a8pB_bootstrap_request_DRAFT.json").read_bytes())["objects"]
    assert {k: v for k, v in boot.items() if k.startswith(pins.BUCKET_ROOT)} == objects
    # The release draft has no release pool yet: only the pool-independent pins.
    shared, _ = pins.derive(None, REAL, listing_path)
    assert len(shared) == 11
    release = json.loads((DRAFTS / "a8p_release_request_DRAFT.json").read_bytes())["objects"]
    assert {k: v for k, v in release.items() if k.startswith(pins.BUCKET_ROOT)} == shared
