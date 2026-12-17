"""Sharded, create-only producer for calibration high_sig24 and ordinary pool memberships."""

if __name__ == "__main__":
    from tools.calibration_pool_members import main

    raise SystemExit(main())

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import heapq
import json
import math
import os
from pathlib import Path
import re
import time
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from cat1 import fetch_esa_full as esa, fetch_routed
from cat1.calibration import cases, inputs, plan, scope
from cloud.launch import MAX_COUNT
from cloud.shards import attempt_prefix, json_bytes
from tools import build_calibration_inputs as build

OUTPUT_PREFIX_RE = re.compile(
    re.escape(inputs.BUCKET) + r"/v1_release/calibration/inputs_[A-Za-z0-9][A-Za-z0-9_.-]{0,62}"
)
MEMBERSHIP_SCHEMA = pa.schema([
    pa.field("source_id", pa.int64()),
    pa.field("g_bin", pa.int8()),
    pa.field("phot_g_mean_mag", pa.float64()),
])
ESA_PRODUCTS = ("GaiaSource", "SpuriousSignal", "VariEclipsingBinary")
# technical: 2^16-row Parquet write batch size matching PyArrow iter_batches default to bound merge RAM;
# cannot change any output value, row set, or sort order.
# Rule 28 record (2026-12-09): no literature optimum found (searched PyArrow ParquetWriter docs;
# chosen before full-sky run as 2^16 rows matching PyArrow iter_batches default batch size).
MERGE_BATCH_ROWS = 65_536
_K1_BRIGHT_FAINT_SPLIT = build.POOL_G_EDGES[2]  # G = 15 mag split (cat1/calibration/cases.py:518).


def validate_output_prefix(prefix: str) -> str:
    cleaned = prefix.rstrip("/") if isinstance(prefix, str) else ""
    if not OUTPUT_PREFIX_RE.fullmatch(cleaned) or ".." in cleaned.split("/"):
        raise ValueError(f"Output prefix must match {inputs.BUCKET}/v1_release/calibration/inputs_<run>: {prefix!r}")
    return cleaned


def resolve_code_sha(code_sha: str | None = None) -> str:
    candidate = code_sha or os.environ.get("WORK_CODE_SHA")
    if candidate:
        if not isinstance(candidate, str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", candidate):
            raise ValueError(f"Invalid code_sha: {candidate!r}")
        return candidate
    return inputs.digest(Path(__file__).resolve())


def create_verified(store, uri: str, path: Path) -> dict:
    sums = build.hashes(path)
    if not store.create(uri, path, sums):
        raise FileExistsError(f"Create-only target already exists: {uri}")
    generation = store.generation(uri, sums)
    if generation is None:
        raise ValueError(f"Missing generation after create-only upload: {uri}")
    return build.InputRef(uri.removeprefix(f"{inputs.BUCKET}/"), generation, sums["bytes"], sums["sha256"]).__dict__


def publish_pair(store, prefix: str, primary: Path, receipt: Path) -> dict:
    """Stage primary under attempt_prefix and commit create-only receipt last."""
    validated = validate_output_prefix(prefix)
    cloud_store = esa.CloudStore() if store is None else store
    primary_sums = build.hashes(primary)
    receipt_payload = plan.json_object(receipt.read_bytes())
    if (receipt_payload.get("sha256") != primary_sums["sha256"]
            or receipt_payload.get("bytes") != primary_sums["bytes"]):
        raise ValueError(f"Local receipt does not match primary file hashes: {primary.name}")
    commit_uri = f"{validated}/{receipt.name}"
    existing = cloud_store.get_json(commit_uri)
    if existing is not None:
        if not isinstance(existing, dict) or not isinstance(existing.get("primary"), dict):
            raise ValueError(f"Existing published receipt is malformed: {commit_uri}")
        prior_body = {k: v for k, v in existing.items() if k != "primary"}
        if prior_body != receipt_payload:
            raise ValueError(f"Existing published receipt does not match current binding: {commit_uri}")
        pin = _check_pin(cloud_store, existing["primary"], f"published {primary.name}")
        rel_attempts = f"{validated.removeprefix(f'{inputs.BUCKET}/')}/attempts/"
        if (not pin.object.startswith(rel_attempts) or not pin.object.endswith(f"/{primary.name}")
                or pin.sha256 != primary_sums["sha256"] or pin.bytes != primary_sums["bytes"]):
            raise ValueError(f"Existing published primary pin mismatch: {commit_uri}")
        return dict(existing, resumed=True)
    attempt_root = attempt_prefix(validated, uuid4().hex)
    primary_pin = create_verified(cloud_store, f"{attempt_root}/{primary.name}", primary)
    commit_payload = dict(receipt_payload, primary=primary_pin)
    with fetch_routed.private_workspace(prefix="calinp-pub-") as tmp:
        _put_json(cloud_store, commit_uri, commit_payload, Path(tmp), receipt.name)
    return dict(commit_payload, resumed=False)


def _put_json(store, uri: str, payload: dict, scratch: Path, name: str) -> dict:
    path = scratch / name
    path.write_bytes(json_bytes(payload))
    try:
        return create_verified(store, uri, path)
    finally:
        if path.exists():
            path.unlink()


def load_esa_indexes(store, scratch: Path):
    """Download and verify all three ESA _index snapshots and confirm identical region sets."""
    regs_by, hashes_by = {}, {}
    for name in ESA_PRODUCTS:
        product = esa.PRODUCTS[name]
        idx_dir = scratch / f"index_{name}"
        idx_dir.mkdir(parents=True, exist_ok=True)
        for fname in (*esa.INDEX_NAMES, esa.INDEX_RECEIPT):
            uri = f"{product.staging}/_index/{fname}"
            if not store.get(uri, idx_dir / fname):
                raise build.Missing(f"Missing ESA index object: {uri}")
        regs_by[name], hashes_by[name] = esa.read_index_snapshot(idx_dir, product)
    base = set(regs_by["GaiaSource"])
    for name in ESA_PRODUCTS[1:]:
        if set(regs_by[name]) != base:
            raise ValueError(f"ESA {name} region set differs from GaiaSource")
    return regs_by, hashes_by


def shard_regions(
    store, *, shard_index: int, shard_count: int, regions_by_product=None, subset: list[str] | None = None
) -> list[str]:
    """Deterministically assign ESA regions across shards balanced by compressed bytes."""
    if type(shard_count) is not int or not 1 <= shard_count <= MAX_COUNT:
        raise ValueError(f"shard_count must be between 1 and {MAX_COUNT}")
    if type(shard_index) is not int or not 0 <= shard_index < shard_count:
        raise ValueError(f"shard_index {shard_index} out of range for shard_count {shard_count}")
    if regions_by_product is None:
        with fetch_routed.private_workspace(prefix="calinp-idx-") as tmp:
            regions_by_product, _ = load_esa_indexes(store, Path(tmp))
    target = sorted(set(subset)) if subset is not None else sorted(regions_by_product["GaiaSource"])
    for region in target:
        if region not in regions_by_product["GaiaSource"]:
            raise ValueError(f"Unknown ESA region: {region}")
    units = [
        ([r], sum(e.size for name in ESA_PRODUCTS for e in regions_by_product[name][r])) for r in target
    ]
    return build.balance(units, shard_count)[0][shard_index]


def _fetch_verified(store, entry, scratch: Path) -> Path:
    uri = f"{entry.product.staging}/{entry.path}"
    dest = scratch / Path(entry.path).name
    if not store.get(uri, dest):
        raise build.Missing(f"Missing ESA staged file: {uri}")
    if dest.stat().st_size != entry.size or build.sha(dest, "md5") != entry.md5:
        raise ValueError(f"ESA size or MD5 mismatch for {entry.path}")
    return dest


def write_membership_parquet(rows: list[tuple[int, int, float]], out_path: Path) -> dict:
    rows.sort(key=lambda item: item[0])
    previous, bin_counts = 0, Counter()
    for sid, b, _ in rows:
        if sid <= previous:
            raise ValueError(f"Duplicate or non-increasing source_id {sid} in {out_path.name}")
        previous = sid
        bin_counts[b] += 1
    table = pa.table({
        "source_id": pa.array([r[0] for r in rows], type=pa.int64()),
        "g_bin": pa.array([r[1] for r in rows], type=pa.int8()),
        "phot_g_mean_mag": pa.array([r[2] for r in rows], type=pa.float64()),
    }, schema=MEMBERSHIP_SCHEMA)
    with out_path.open("xb") as stream:
        pq.write_table(table, stream, compression="zstd", store_schema=True)
    return {str(b): bin_counts.get(b, 0) for b in range(1, len(build.POOL_G_EDGES))}


def _sorted_int64_arrow(values: set[int]):
    if not values:
        return None
    arr = np.fromiter(values, dtype=np.int64, count=len(values))
    arr.sort()
    return pa.array(arr, type=pa.int64())


def project_region(gs_paths: list[Path], ss_paths: list[Path], veb_paths: list[Path], blocked: set[int], *, _blocked_arr=None):
    """Project one verified ESA region into sorted high_sig24 and ordinary membership rows."""
    veb_ids: set[int] = set()
    for path in veb_paths:
        with pq.ParquetFile(path) as pf:
            for batch in pf.iter_batches(columns=["source_id"]):
                col = batch[0]
                if col.null_count:
                    col = col.drop_null()
                if len(col):
                    veb_ids.update(col.to_pylist())
    min_cut, sig_map = min(cases.K1_SIG24), {}
    for path in ss_paths:
        with pq.ParquetFile(path) as pf:
            for batch in pf.iter_batches(columns=["source_id", "phot_g_scanangle_sig24"]):
                col = batch["phot_g_scanangle_sig24"]
                filt = batch.filter(pc.and_(pc.is_finite(col), pc.greater(col, min_cut)))
                if filt.num_rows:
                    for sid, sig in zip(filt[0].to_pylist(), filt[1].to_pylist(), strict=True):
                        if sid is not None:
                            sig_map[int(sid)] = float(sig)
    blocked_arr = _blocked_arr if _blocked_arr is not None else _sorted_int64_arrow(blocked)
    g_lo, g_hi = build.POOL_G_EDGES[0], build.POOL_G_EDGES[-1]
    high_sig24, ordinary = [], []
    for path in gs_paths:
        with pq.ParquetFile(path) as pf:
            for batch in pf.iter_batches(columns=["source_id", "phot_g_mean_mag", "phot_variable_flag"]):
                g_col = batch["phot_g_mean_mag"]
                mask = pc.and_(pc.is_finite(g_col), pc.and_(pc.greater(g_col, g_lo), pc.less_equal(g_col, g_hi)))
                if blocked_arr is not None:
                    mask = pc.and_(mask, pc.invert(pc.is_in(batch["source_id"], value_set=blocked_arr, skip_nulls=True)))
                filt = batch.filter(mask)
                if not filt.num_rows:
                    continue
                for sid, mag_raw, flag in zip(*(filt[i].to_pylist() for i in range(3)), strict=True):
                    inputs.checked_id(sid)
                    mag = float(mag_raw)
                    if not scope.in_design_range(mag):
                        continue
                    b = scope.g_bin(build.POOL_G_EDGES, mag)
                    if b is None:
                        raise ValueError(f"G magnitude {mag} failed bin assignment")
                    sig = sig_map.get(sid)
                    if sig is not None and math.isfinite(sig) and sig > cases.K1_SIG24[int(mag > _K1_BRIGHT_FAINT_SPLIT)]:
                        high_sig24.append((sid, b, mag))
                    if flag == "NON_VARIABLE" and sid not in veb_ids:
                        ordinary.append((sid, b, mag))
    return high_sig24, ordinary


def _iter_rows(path: Path):
    with pq.ParquetFile(path) as pf:
        for batch in pf.iter_batches(columns=["source_id", "g_bin", "phot_g_mean_mag"]):
            yield from zip(*(batch[i].to_pylist() for i in range(3)), strict=True)


def _merge_sorted(paths: list[Path], out_path: Path) -> tuple[int, dict]:
    previous, total, bin_counts = 0, 0, Counter()
    buf_sid, buf_bin, buf_mag = [], [], []

    def flush(writer):
        if not buf_sid:
            return
        writer.write_table(pa.table({
            "source_id": pa.array(buf_sid, type=pa.int64()),
            "g_bin": pa.array(buf_bin, type=pa.int8()),
            "phot_g_mean_mag": pa.array(buf_mag, type=pa.float64()),
        }, schema=MEMBERSHIP_SCHEMA))
        buf_sid.clear(), buf_bin.clear(), buf_mag.clear()

    with out_path.open("xb") as stream, pq.ParquetWriter(
        stream, MEMBERSHIP_SCHEMA, compression="zstd", store_schema=True
    ) as writer:
        for sid, b, mag in heapq.merge(*(_iter_rows(p) for p in paths), key=lambda row: row[0]):
            inputs.checked_id(sid)
            if sid <= previous:
                raise ValueError(f"Duplicate or out-of-order source_id {sid} during merge of {out_path.name}")
            if b != scope.g_bin(build.POOL_G_EDGES, mag) or b is None:
                raise ValueError(f"Stored g_bin {b} disagrees with GaiaSource G {mag} for {sid}")
            previous, total = sid, total + 1
            bin_counts[b] += 1
            buf_sid.append(sid), buf_bin.append(b), buf_mag.append(mag)
            if len(buf_sid) >= MERGE_BATCH_ROWS:
                flush(writer)
        flush(writer)
    return total, {str(b): bin_counts.get(b, 0) for b in range(1, len(build.POOL_G_EDGES))}


def _exclusions(candidates: Path, campaign: Path, expected):
    blocked, _ = build.exclusion_rosters(candidates, campaign, expected)
    digest = hashlib.sha256(json_bytes(dict(
        candidates_sha256=inputs.digest(candidates), campaign_sha256=inputs.digest(campaign), blocked_count=len(blocked),
    ))).hexdigest()
    return blocked, digest


def _check_pin(store, record: dict, label: str):
    pin = build.InputRef.from_record(record, label)
    if store.generation(f"{inputs.BUCKET}/{pin.object}") != pin.generation:
        raise ValueError(f"Pinned object missing or generation mismatch for {label}")
    return pin


def _download(store, record: dict, dest: Path, label: str) -> Path:
    pin = build.InputRef.from_record(record, label)
    uri = f"{inputs.BUCKET}/{pin.object}"
    if not store.get(uri, dest):
        raise build.Missing(f"Missing pinned {label}: {uri}")
    pin.verify(dest)
    return dest


def run_shard(
    store, out_prefix: str, *, shard_index: int, shard_count: int, candidates: Path, campaign: Path,
    expected=build.EXPECTED, code_sha: str | None = None, max_regions: int | None = None,
    regions_override: list[str] | None = None, workers: int = 1,
) -> dict:
    """Execute one resumable shard with per-region create-only checkpoints and shard merge."""
    if type(workers) is not int or workers < 1:
        raise ValueError("workers must be a positive integer")
    prefix, sha_code = validate_output_prefix(out_prefix), resolve_code_sha(code_sha)
    blocked, excl_sha = _exclusions(candidates, campaign, expected)
    shard_root = f"{prefix}/shards/s{shard_index:03d}-of-{shard_count:03d}"
    shard_receipt_uri, started = f"{shard_root}/shard_receipt.json", time.monotonic()

    with fetch_routed.private_workspace(prefix="calinp-shard-") as tmp:
        scratch = Path(tmp)
        regs_by, index_hashes = load_esa_indexes(store, scratch)
        binding = dict(code_sha=sha_code, g_edges=list(build.POOL_G_EDGES),
                       index_hashes=index_hashes, exclusions_sha256=excl_sha)
        assigned = shard_regions(store, shard_index=shard_index, shard_count=shard_count,
                                 regions_by_product=regs_by, subset=regions_override)
        existing = store.get_json(shard_receipt_uri)
        if existing is not None:
            if (existing.get("status") == "READY" and existing.get("regions") == assigned
                    and all(existing.get(k) == v for k, v in binding.items())):
                for role in ("high_sig24", "ordinary"):
                    _check_pin(store, existing["outputs"][role], f"shard {shard_index} {role}")
                return dict(existing, resumed=True)
            raise ValueError(f"Existing shard receipt does not match current binding: {shard_receipt_uri}")

        existing_urls = store.list_urls(f"{shard_root}/regions/**") if hasattr(store, "list_urls") else None
        done_by_region, pending = {}, []
        to_check = [
            region for region in assigned
            if existing_urls is None or f"{shard_root}/regions/{region}/done.json" in existing_urls
        ]

        def _load_done(region: str):
            done = store.get_json(f"{shard_root}/regions/{region}/done.json")
            if done is None:
                return None
            if done.get("status") != "DONE" or any(done.get(k) != v for k, v in binding.items()):
                raise ValueError(f"Existing checkpoint binding mismatch for region {region}")
            for role in ("high_sig24", "ordinary"):
                _check_pin(store, done["outputs"][role], f"region {region} {role}")
            return done

        if to_check:
            if workers == 1 or len(to_check) == 1:
                loaded = [(region, _load_done(region)) for region in to_check]
            else:
                with ThreadPoolExecutor(max_workers=min(workers, len(to_check))) as pool:
                    loaded = list(zip(to_check, pool.map(_load_done, to_check), strict=True))
            for region, done in loaded:
                if done is not None:
                    done_by_region[region] = done
        pending = [region for region in assigned if region not in done_by_region]
        skipped = len(done_by_region)
        to_run = pending if max_regions is None else pending[:max_regions]
        merge_dir = scratch / "shard_merge"
        merge_dir.mkdir(parents=True, exist_ok=True)
        blocked_arr = _sorted_int64_arrow(blocked)

        def process_one(region: str) -> dict:
            reg_dir = scratch / f"reg_{region}"
            reg_dir.mkdir(parents=True, exist_ok=True)
            try:
                gs = [_fetch_verified(store, e, reg_dir) for e in regs_by["GaiaSource"][region]]
                ss = [_fetch_verified(store, e, reg_dir) for e in regs_by["SpuriousSignal"][region]]
                veb = [_fetch_verified(store, e, reg_dir) for e in regs_by["VariEclipsingBinary"][region]]
                hs_rows, ord_rows = project_region(gs, ss, veb, blocked, _blocked_arr=blocked_arr)
                attempt = uuid4().hex
                attempt_root = attempt_prefix(f"{shard_root}/regions/{region}", attempt)
                hs_p, ord_p = reg_dir / "high_sig24.parquet", reg_dir / "ordinary.parquet"
                hs_bins, ord_bins = write_membership_parquet(hs_rows, hs_p), write_membership_parquet(ord_rows, ord_p)
                outputs = {
                    "high_sig24": create_verified(store, f"{attempt_root}/high_sig24.parquet", hs_p),
                    "ordinary": create_verified(store, f"{attempt_root}/ordinary.parquet", ord_p),
                }
                done = dict(version=1, status="DONE", region=region, shard_index=shard_index, shard_count=shard_count,
                            attempt=attempt, counts=dict(high_sig24=len(hs_rows), ordinary=len(ord_rows)),
                            by_bin=dict(high_sig24=hs_bins, ordinary=ord_bins), outputs=outputs, **binding)
                _put_json(store, f"{shard_root}/regions/{region}/done.json", done, reg_dir, "done.json")
                hs_p.replace(merge_dir / f"reg_{region}_hs.parquet")
                ord_p.replace(merge_dir / f"reg_{region}_ord.parquet")
                return done
            finally:
                for child in reg_dir.iterdir():
                    child.unlink()

        if workers == 1 or len(to_run) <= 1:
            for region in to_run:
                done_by_region[region] = process_one(region)
        else:
            work_order = sorted(
                to_run,
                key=lambda r: (-sum(e.size for prod in regs_by.values() for e in prod[r]), r),
            )
            with ThreadPoolExecutor(max_workers=min(workers, len(work_order))) as pool:
                for region, done in zip(work_order, pool.map(process_one, work_order), strict=True):
                    done_by_region[region] = done

        if len(done_by_region) < len(assigned):
            return dict(version=1, status="PARTIAL", shard_index=shard_index, shard_count=shard_count,
                        regions_done=len(done_by_region), regions_total=len(assigned), regions_skipped=skipped,
                        elapsed_seconds=round(time.monotonic() - started, 3), resumed=False, **binding)

        done_records = [done_by_region[r] for r in assigned]
        hs_parts, ord_parts, fetch_jobs = [None] * len(done_records), [None] * len(done_records), []
        for i, (region, rec) in enumerate(zip(assigned, done_records, strict=True)):
            for role, tag, target in (("high_sig24", "hs", hs_parts), ("ordinary", "ord", ord_parts)):
                local = merge_dir / f"reg_{region}_{tag}.parquet"
                if local.is_file():
                    build.InputRef.from_record(rec["outputs"][role], tag).verify(local)
                    target[i] = local
                else:
                    fetch_jobs.append((i, rec["outputs"][role], merge_dir / f"{tag}_{i}.parquet", tag, target))
        if fetch_jobs:
            if workers == 1 or len(fetch_jobs) == 1:
                for i, rec_out, dest, tag, target in fetch_jobs:
                    target[i] = _download(store, rec_out, dest, tag)
            else:
                with ThreadPoolExecutor(max_workers=min(workers, len(fetch_jobs))) as pool:
                    for (i, _, _, _, target), path in zip(
                        fetch_jobs,
                        pool.map(lambda j: _download(store, j[1], j[2], j[3]), fetch_jobs),
                        strict=True,
                    ):
                        target[i] = path
        shard_hs, shard_ord = merge_dir / "shard_high_sig24.parquet", merge_dir / "shard_ordinary.parquet"
        hs_n, hs_bins = _merge_sorted(hs_parts, shard_hs)
        ord_n, ord_bins = _merge_sorted(ord_parts, shard_ord)
        attempt_root = attempt_prefix(shard_root, uuid4().hex)
        outputs = {
            "high_sig24": create_verified(store, f"{attempt_root}/high_sig24.parquet", shard_hs),
            "ordinary": create_verified(store, f"{attempt_root}/ordinary.parquet", shard_ord),
        }
        receipt = dict(version=1, status="READY", shard_index=shard_index, shard_count=shard_count,
                       regions=assigned, regions_done=len(done_records), regions_skipped=skipped,
                       counts=dict(high_sig24=hs_n, ordinary=ord_n), by_bin=dict(high_sig24=hs_bins, ordinary=ord_bins),
                       outputs=outputs, elapsed_seconds=round(time.monotonic() - started, 3), **binding)
        _put_json(store, shard_receipt_uri, receipt, merge_dir, "shard_receipt.json")
        return dict(receipt, resumed=False)


def _verify_merge_receipt(
    store, prefix: str, receipt: dict, *, expected_binding: dict | None = None,
    shard_count: int | None = None, regions_total: int | None = None,
    shard_pins: list[dict] | None = None,
) -> dict:
    if not isinstance(receipt, dict) or receipt.get("version") != 1 or receipt.get("status") != "COMPLETE":
        raise ValueError(f"Invalid merge receipt under {prefix}")
    if expected_binding is not None and any(receipt.get(k) != v for k, v in expected_binding.items()):
        raise ValueError(f"Existing merge receipt does not match current binding: {prefix}/merge_receipt.json")
    if shard_count is not None and receipt.get("shard_count") != shard_count:
        raise ValueError(f"Existing merge receipt shard_count does not match: {prefix}/merge_receipt.json")
    if regions_total is not None and receipt.get("regions_total") != regions_total:
        raise ValueError(f"Existing merge receipt regions_total does not match: {prefix}/merge_receipt.json")
    if shard_pins is not None and receipt.get("shards") != shard_pins:
        raise ValueError(f"Existing merge receipt shard receipts do not match: {prefix}/merge_receipt.json")
    outputs, role_receipts = receipt.get("outputs"), receipt.get("role_receipts")
    if (not isinstance(outputs, dict) or set(outputs) != {"high_sig24", "ordinary"}
            or not isinstance(role_receipts, dict) or set(role_receipts) != {"high_sig24", "ordinary"}):
        raise ValueError(f"Existing merge receipt missing role pins: {prefix}/merge_receipt.json")
    attempt_rel = attempt_prefix(prefix, receipt.get("attempt")).removeprefix(f"{inputs.BUCKET}/")
    for role in ("high_sig24", "ordinary"):
        pin = _check_pin(store, outputs[role], f"merge {role}")
        rec_pin = _check_pin(store, role_receipts[role], f"merge {role} receipt")
        if pin.object != f"{attempt_rel}/{role}.parquet":
            raise ValueError(f"Merge output pin outside attempt prefix for {role}: {pin.object}")
        if rec_pin.object != f"{pin.object}.receipt.json":
            raise ValueError(f"Merge role receipt pin mismatch for {role}: {rec_pin.object}")
    return receipt


def read_merge_outputs(store, out_prefix: str) -> dict:
    """Read and verify final merge role pins strictly through merge_receipt.json."""
    prefix = validate_output_prefix(out_prefix)
    cloud_store = esa.CloudStore() if store is None else store
    uri = f"{prefix}/merge_receipt.json"
    receipt = cloud_store.get_json(uri)
    if receipt is None:
        raise build.Missing(f"Missing merge receipt: {uri}")
    return _verify_merge_receipt(cloud_store, prefix, receipt)


def merge_shards(
    store, out_prefix: str, *, shard_count: int, candidates: Path, campaign: Path,
    expected=build.EXPECTED, code_sha: str | None = None, regions_override: list[str] | None = None,
) -> dict:
    """Verify all shard receipts and stream-merge into resumable create-only membership Parquets."""
    prefix, sha_code = validate_output_prefix(out_prefix), resolve_code_sha(code_sha)
    _, excl_sha = _exclusions(candidates, campaign, expected)
    merge_receipt_uri, started = f"{prefix}/merge_receipt.json", time.monotonic()
    with fetch_routed.private_workspace(prefix="calinp-merge-") as tmp:
        scratch = Path(tmp)
        regs_by, index_hashes = load_esa_indexes(store, scratch)
        binding = dict(code_sha=sha_code, g_edges=list(build.POOL_G_EDGES),
                       index_hashes=index_hashes, exclusions_sha256=excl_sha)
        expected_regions = sorted(set(regions_override)) if regions_override is not None else sorted(regs_by["GaiaSource"])
        covered, shard_recs, shard_pins = [], [], []
        for idx in range(shard_count):
            uri = f"{prefix}/shards/s{idx:03d}-of-{shard_count:03d}/shard_receipt.json"
            rec = store.get_json(uri)
            if rec is None:
                raise ValueError(f"Missing shard receipt {idx}/{shard_count}: {uri}")
            if (rec.get("status") != "READY" or rec.get("shard_index") != idx
                    or rec.get("shard_count") != shard_count or any(rec.get(k) != v for k, v in binding.items())):
                raise ValueError(f"Invalid or mismatched shard receipt {idx}: {uri}")
            covered.extend(rec["regions"])
            shard_recs.append(rec)
            shard_pins.append(dict(shard_index=idx, outputs=rec["outputs"]))
        if len(covered) != len(set(covered)) or sorted(covered) != expected_regions:
            raise ValueError("Merged shards do not cover the exact expected ESA region set")
        existing = store.get_json(merge_receipt_uri)
        if existing is not None:
            _verify_merge_receipt(
                store, prefix, existing, expected_binding=binding,
                shard_count=shard_count, regions_total=len(expected_regions), shard_pins=shard_pins,
            )
            return dict(existing, resumed=True)
        hs_parts = [_download(store, rec["outputs"]["high_sig24"], scratch / f"s{idx}_hs.parquet", f"s{idx} hs")
                    for idx, rec in enumerate(shard_recs)]
        ord_parts = [_download(store, rec["outputs"]["ordinary"], scratch / f"s{idx}_ord.parquet", f"s{idx} ord")
                     for idx, rec in enumerate(shard_recs)]
        attempt = uuid4().hex
        attempt_root = attempt_prefix(prefix, attempt)
        outputs, role_receipts, counts, by_bin = {}, {}, {}, {}
        for role, parts in (("high_sig24", hs_parts), ("ordinary", ord_parts)):
            final_local = scratch / f"{role}.parquet"
            n_rows, bins = _merge_sorted(parts, final_local)
            if sum(1 for _ in build._pool_inventory(final_local, 1, set())) != n_rows:
                raise ValueError(f"Re-read count mismatch for {role}")
            role_uri = f"{attempt_root}/{role}.parquet"
            pin = create_verified(store, role_uri, final_local)
            rec_pin = _put_json(
                store, f"{role_uri}.receipt.json",
                dict(version=1, status="COMPLETE", role=role, attempt=attempt,
                     rows=n_rows, by_bin=bins, **pin, **binding),
                scratch, f"{role}.rec.json",
            )
            outputs[role], role_receipts[role], counts[role], by_bin[role] = pin, rec_pin, n_rows, bins
        report = dict(version=1, status="COMPLETE", attempt=attempt, shard_count=shard_count,
                      regions_total=len(expected_regions), counts=counts, by_bin=by_bin,
                      outputs=outputs, role_receipts=role_receipts, shards=shard_pins,
                      elapsed_seconds=round(time.monotonic() - started, 3), **binding)
        _put_json(store, merge_receipt_uri, report, scratch, "merge_receipt.json")
        return dict(report, resumed=False)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for name in ("shard", "merge"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--out-prefix", required=True)
        cmd.add_argument("--candidates", type=Path, required=True)
        cmd.add_argument("--campaign", type=Path, required=True)
        cmd.add_argument("--shard-count", type=int, default=int(os.environ.get("SHARD_COUNT", "1")))
        cmd.add_argument("--code-sha", default=None)
        cmd.add_argument("--regions", default=None, help="Comma-separated region subset for bounded probes")
        if name == "shard":
            cmd.add_argument("--shard-index", type=int, default=int(os.environ.get("SHARD_INDEX", "0")))
            cmd.add_argument("--max-regions", type=int, default=None)
            cmd.add_argument("--workers", type=int, default=1)
    args = parser.parse_args(argv)
    override = [r.strip() for r in args.regions.split(",") if r.strip()] if args.regions else None
    try:
        store = esa.CloudStore()
        result = (
            run_shard(store, args.out_prefix, shard_index=args.shard_index, shard_count=args.shard_count,
                      candidates=args.candidates, campaign=args.campaign, code_sha=args.code_sha,
                      max_regions=args.max_regions, regions_override=override, workers=args.workers)
            if args.action == "shard" else
            merge_shards(store, args.out_prefix, shard_count=args.shard_count, candidates=args.candidates,
                         campaign=args.campaign, code_sha=args.code_sha, regions_override=override)
        )
    except (OSError, ValueError, FileExistsError, pa.ArrowException, esa.IntegrityError) as exc:
        parser.exit(2, f"{exc}\n")
    print(json.dumps(result, sort_keys=True))
    return 0
