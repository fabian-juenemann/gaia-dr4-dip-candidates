"""Check reproducibility on a seeded sample of whole ESA regions in the private bucket."""

if __name__ == "__main__":
    from cat1.scan57k import main

    raise SystemExit(main())

import argparse
import base64
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, wait
from copy import deepcopy
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import gc
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import sys
from threading import Event, Lock, Thread
import time
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from cloud.shards import json_bytes, partition, sha
from tools.backup_upload import BUCKET, CREATE_ONLY, release_prefix, storage_upload_env
from . import detector_replay as replay, e2e_mark, fetch_routed, invflux, scan57k_cdn
from .detector_replay import _source_id_set
from .e2e_inject import EligibleRegionalInjections, RegionalInjections
from .fetch_bulk import FILE_PATH, ROOT, longest_region
from .fetch_esa_full import ESA_RECEIPT_ERA, CloudStore, verify_object
from .novelty_store import recorded_utc


TARGET = "v1_release/inputs/all57k_targets.parquet"
TARGET_SHA = "6899ec8e66a2e7e010052e04c5cd5e8faff2ddf22638a675b5c96684c944e372"
TARGET_COUNT, REGION_COUNT = 56380, 1785
STAGING = "v1_release/esa_full_staging"
EPOCH = "EpochPhotometry"
TABLES = replay.TABLES
INDEX = ("_MD5SUM.txt", "_data_file_sizes.txt")
INDEX_SHA = {product: dict(zip(INDEX, hashes)) for product, hashes in {
    EPOCH: ("7936c9bc6539b0c59c296fb204118fa5b2602d534b09a2eda7a513bbd37def4a",
            "9697a731c08230438002fe866668db235da8f2f8f1111e976c485f2b59552bcb"),
    "GaiaSource": ("e11269a14d9a318470d04a06c09e20aebbb2288561639a87021fe81f1ce26011",
                   "da6b16e5a96824df8024137eb492e4f0478c2b7fdcf1ef842a93cf1e0ceddd86"),
    "AllSourcePhotometry": ("328f010a9705f773fdd3c8a32f4f5b632c6b55d7fab22a533fca0ef847d2b862",
                            "0f6c6e0f066f56aa5d0da6c22e84ea7693c752d4d0d1fae760c7dbaf05b1d589"),
    "SpuriousSignal": ("8bb8258c5e7efb0e756020cee4bff5cd1993ca4974cc3188bdb3565a511ddc58",
                       "6997505e2d6b3b176c436f8b46767390434288b4238f9aa41c6c680264ade862"),
    "VariClassifierResult": ("4fe2314ace090a9dcd94dba3954a4b7cfb415b522ef93d5e7075864fceed31c8",
                             "bf1251352d93a5760de604e748f1661d5af336ad79aec579d72b68c46df71857"),
}.items()}
HEX_SHA = re.compile(r"[0-9a-f]{64}")
GENERATION = re.compile(r"[1-9][0-9]*")
INPUTS = pa.list_(pa.struct([("name", pa.string()), ("md5", pa.string())]))
V1_FLAGS = ("v1_spurious_flagged", "v1_cluster_flag", "v1_clean_non_clustered_dip")
FLAGS = ("in_gaia_source", "in_epoch_photometry", "in_clean", "v1_hit", *V1_FLAGS,
         "v21_scored", "v21_pre_cluster_accepted",
         "v21_cluster_vetoed", "v21_accepted")
SCHEMA = pa.schema([
    pa.field("source_id", pa.int64(), nullable=False), pa.field("region", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False), ("failure_reason", pa.string()),
    pa.field("code_sha", pa.string(), nullable=False), pa.field("staged_files", INPUTS, nullable=False),
    *((key, pa.bool_()) for key in FLAGS),
    ("v1_score", pa.float64()), ("v1_detection_json", pa.string()), ("v21_ensemble_score", pa.float64()),
    ("v21_tabular_score", pa.float64()), ("v21_waveform_score", pa.float64()), ("v21_record_json", pa.string()),
    ("v21_accepted_rank", pa.int64()), ("v21_accepted_t_peak", pa.float64()),
])
ROW_ERRORS = (OSError, ValueError, RuntimeError, TypeError, KeyError, pa.ArrowException)


def matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


# technical: overlap MD5 and SHA-256 hashing on 4 MiB blocks once a file is at least 4 MiB so
# small receipts pay zero thread overhead; both digests are mathematically identical to serial.
_PARALLEL_HASH_MIN_BYTES = 4 * 1024 * 1024


def fingerprint(path):
    size = path.stat().st_size
    md5, sha256 = hashlib.md5(usedforsecurity=False), hashlib.sha256()
    if size < _PARALLEL_HASH_MIN_BYTES:
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                md5.update(block)
                sha256.update(block)
        return dict(bytes=size, md5=md5.hexdigest(), sha256=sha256.hexdigest())
    with path.open("rb") as stream, ThreadPoolExecutor(max_workers=1) as pool:
        fut = None
        while block := stream.read(_PARALLEL_HASH_MIN_BYTES):
            if fut is not None:
                fut.result()
            fut = pool.submit(md5.update, block)
            sha256.update(block)
        if fut is not None:
            fut.result()
    return dict(bytes=size, md5=md5.hexdigest(), sha256=sha256.hexdigest())


class Store(replay.Archive):
    def get_json(self, name):
        store = CloudStore()
        try:
            observed = store.observe(f"{self.bucket}/{name}")
        except FileNotFoundError:
            return None
        if observed.size > 32 * 1024**2:
            raise ValueError(f"{name}: JSON object exceeds byte limit")
        data = json.loads(verify_object(observed, observed, read=store.stream))
        if not isinstance(data, dict):
            raise ValueError(f"{name}: expected a JSON object")
        return data

    def copy(self, pin, path):
        if path.exists():
            raise FileExistsError(path)
        self.run(pin.name, "cp", f"{self.bucket}/{pin.name}#{pin.generation}", str(path), "--do-not-decompress")

    def create(self, name, path, expected):
        encoded = base64.b64encode(bytes.fromhex(expected["md5"])).decode("ascii")
        command = replay.storage_command(replay.gcloud(), "cp", str(path), f"{self.bucket}/{name}",
                                         CREATE_ONLY, f"--content-md5={encoded}", "--verbosity=error")
        upload = replay.subprocess.run(command, capture_output=True, encoding="utf-8", env=storage_upload_env())
        try:
            # A race or interrupted publication can only be reused if the object is identical.
            pin = self.describe(name)
        except replay.ObjectMissing:
            if upload.returncode:
                raise RuntimeError(f"GCS cp failed for {name} (exit {upload.returncode})") from None
            raise
        if pin.size != expected["bytes"] or not pin.md5_hash or replay.md5_hex(pin.md5_hash) != expected["md5"]:
            raise ValueError(f"Existing object differs from create-only payload: {name}")
        return pin.generation


@dataclass(frozen=True)
class StagedFile:
    product: str
    path: str
    size: int
    md5: str

    @property
    def name(self):
        return f"{STAGING}/{self.product}/{self.path}"

    @property
    def url(self):
        return f"{ROOT}gdr4/{TABLES[self.product]}/{self.path}"

    def provenance(self):
        return dict(name=self.name, md5=self.md5)

    def receipt(self, store):
        record = store.get_json(self.name + ".json")
        expected = dict(path=self.path, url=self.url, bytes=self.size, md5=self.md5,
                        version=1, status="VERIFIED", md5_verified=True)
        if record is None:
            raise ValueError(f"Missing staging receipt: {self.name}")
        if (json_bytes({k: record.get(k) for k in expected}) != json_bytes(expected)
                or not matches(HEX_SHA, record.get("sha256"))
                or not matches(GENERATION, record.get("generation"))):
            raise ValueError(f"Mismatched staging receipt: {self.name}")
        try:
            recorded_utc(record.get("retrieved_utc"), not_before=ESA_RECEIPT_ERA, not_after=datetime.now(timezone.utc))
        except ValueError as exc:
            raise ValueError(f"Mismatched staging receipt: {self.name}") from exc
        return dict(**self.provenance(), bytes=self.size, sha256=record["sha256"],
                    generation=record["generation"])


def required_copy(store, record, path):
    pin = replay.Pin(record["name"], record["generation"], record["bytes"], record["md5"], record["sha256"])
    store.copy(pin, path)
    if fingerprint(path) != {key: record[key] for key in ("bytes", "md5", "sha256")}:
        raise ValueError(f"Size or digest mismatch: {pin.name}#{pin.generation}")
    return path


def parse_index(product, checksums, sizes):
    digests, regions = {}, defaultdict(list)
    for line in checksums.decode("ascii").splitlines():
        if not line.strip():
            continue
        md5, path = line.split(maxsplit=1)
        path = path.strip().removeprefix("*").removeprefix("./")
        if not path.lower().endswith(".parquet"):
            continue
        if not FILE_PATH.fullmatch(path) or not re.fullmatch(r"[a-fA-F0-9]{32}", md5) or path in digests:
            raise ValueError(f"{product}: invalid checksum index entry {line!r}")
        digests[path] = md5.lower()
    for line in sizes.decode("ascii").splitlines():
        if not line.strip():
            continue
        path, size = line.split("\t")
        path, size = path.strip().removeprefix("*").removeprefix("./"), size.strip()
        match = FILE_PATH.fullmatch(path)
        if not match or not size.isdecimal() or int(size) < 12 or path not in digests:
            raise ValueError(f"{product}: invalid size index entry {line!r}")
        regions[match[1]].append(StagedFile(product, path, int(size), digests.pop(path)))
    if digests or not regions:
        raise ValueError(f"{product}: incomplete index")
    return {region: sorted(files, key=lambda f: f.path) for region, files in regions.items()}


def staged_index(store, product, work):
    prefix = f"{STAGING}/{product}/_index"
    receipt = store.get_json(f"{prefix}/index_receipt.json")
    if receipt is None or set(receipt) != set(INDEX):
        raise ValueError(f"{product}: missing or invalid staged index receipt")
    bodies, hashes = {}, {}
    cutoff = datetime.now(timezone.utc)
    for key in INDEX:
        path = work / key
        try:
            entry = receipt[key]
            if (not isinstance(entry, dict) or entry.get("url") != f"{ROOT}gdr4/{TABLES[product]}/{key}"
                    or not matches(HEX_SHA, entry.get("sha256"))
                    or type(entry.get("bytes")) is not int or not 0 < entry["bytes"] <= 16_000_000):
                raise ValueError(f"{product}: invalid staged index record for {key}")
            try:
                recorded_utc(entry.get("retrieved_utc"), not_before=ESA_RECEIPT_ERA, not_after=cutoff)
            except ValueError as exc:
                raise ValueError(f"{product}: invalid staged index record for {key}") from exc
            pin = store.describe(f"{prefix}/{key}")
            if pin.size != entry["bytes"]:
                raise ValueError(f"{product}: index size mismatch for {key}")
            store.copy(pin, path)
            bodies[key] = path.read_bytes()
            hashes[key] = hashlib.sha256(bodies[key]).hexdigest()
            if len(bodies[key]) != entry["bytes"] or hashes[key] != entry["sha256"]:
                raise ValueError(f"{product}: staged index digest mismatch for {key}")
        finally:
            path.unlink(missing_ok=True)
    if hashes != INDEX_SHA[product]:
        raise ValueError(f"{product}: staged index differs from the scan plan pin")
    return parse_index(product, *(bodies[key] for key in INDEX)), hashes


def read_roster(path, expected_sha=TARGET_SHA, expected_count=TARGET_COUNT):
    if sha(path) != expected_sha:
        raise ValueError("Campaign roster SHA-256 mismatch")
    with pq.ParquetFile(path) as parquet:
        if parquet.schema_arrow.field("source_id").type != pa.int64():
            raise ValueError("Campaign roster source_id must be int64")
        # The pinned roster file can contain repeated rows. Its contract is a count of unique stars.
        ids = {replay.source_id(sid) for batch in parquet.iter_batches(columns=["source_id"])
               for sid in batch.column(0).to_pylist()}
    if len(ids) != expected_count:
        raise ValueError(f"Campaign roster has {len(ids)} unique IDs instead of {expected_count}")
    return sorted(ids)


def route(ids, epoch, expected_count=REGION_COUNT):
    targets = defaultdict(list)
    for sid in sorted(_source_id_set(ids, name="route ids")):
        region = longest_region(sid, epoch)
        if region is None:
            raise ValueError(f"No indexed region for target {sid}")
        targets[region].append(sid)
    if len(targets) != expected_count:
        raise ValueError(f"Expected {expected_count} target regions, found {len(targets)}")
    return targets


def regions_for_shard(targets, epoch, index, count):
    # EpochPhotometry dominates the byte budget. Use its pinned sizes even if other indexes are not ready.
    ordered = sorted(targets, key=lambda r: (-sum(f.size for f in epoch[r]), r))
    return partition(ordered, index, count)


def sample_regions(targets, size, seed):
    """Draw uniformly without replacement, before sharding or any regional work."""
    if not 1 <= size <= len(targets) or seed < 0:
        raise ValueError(f"Use 1 to {len(targets)} sample regions and a nonnegative seed")
    drawn = np.random.default_rng(seed).choice(sorted(targets), size=size, replace=False)
    return sorted(drawn.tolist())


def check_schema(path, product):
    schema = pq.read_schema(path)
    if len(schema.names) != len(set(schema.names)) or schema.field("source_id").type != pa.int64():
        raise ValueError(f"{path.name}: expected a unique int64 source_id")
    if product == EPOCH:
        typ = schema.field("transit_id").type
        while pa.types.is_list(typ) or pa.types.is_large_list(typ) or pa.types.is_fixed_size_list(typ):
            typ = typ.value_type
        if typ != pa.int64():
            raise ValueError(f"{path.name}: expected int64 EpochPhotometry transit_id")


def download_region(store, files, work, pool):
    # Check every receipt before downloading the first raw byte. Keep files ordered by original ESA path.
    records = list(pool.map(lambda f: f.receipt(store), files))
    needed = sum(f.size for f in files)
    headroom = max(2 * 1024**3, needed // 4)
    if shutil.disk_usage(work).free < needed + headroom:
        raise OSError(f"Insufficient scratch for {needed} staged bytes plus {headroom} replay bytes")
    paths = defaultdict(list)
    jobs = []
    for f, record in zip(files, records):
        path = work / f.product / f.path
        path.parent.mkdir(parents=True, exist_ok=True)
        paths[f.product].append(path)
        jobs.append((f, record, path))

    def copy(job):
        f, record, path = job
        required_copy(store, record, path)
        check_schema(path, f.product)

    futures = [pool.submit(copy, job) for job in jobs]
    try:
        for future in futures:
            future.result()
    finally:
        # No worker may still be writing when the region scratch directory is removed.
        for future in futures:
            future.cancel()
        wait(futures)
    return paths, records


def _matching_row_groups(parquet, ordered_ids):
    """Return (row_group_idx, scoped_ids) pairs whose source_id min/max stats overlap ordered_ids."""
    ordered_ids = sorted(ordered_ids)
    col_idx = parquet.schema_arrow.get_field_index("source_id")
    md = parquet.metadata
    out = []
    for rg_i in range(md.num_row_groups):
        rg = md.row_group(rg_i)
        if rg.num_rows == 0:
            continue
        st = rg.column(col_idx).statistics if col_idx >= 0 else None
        if st is not None and st.has_min_max and st.min <= st.max:
            lo = bisect_left(ordered_ids, st.min)
            hi = bisect_right(ordered_ids, st.max)
            if lo >= hi:
                continue
            out.append((rg_i, ordered_ids[lo:hi]))
        else:
            out.append((rg_i, ordered_ids))
    return out


def present(paths, ids):
    ordered = sorted(_source_id_set(ids, name="presence ids"))
    if not ordered:
        return set()
    found = set()
    for path in paths:
        with pq.ParquetFile(path) as parquet:
            for rg_i, sub in _matching_row_groups(parquet, ordered):
                values = pa.array(sub, type=pa.int64())
                column = parquet.read_row_group(rg_i, columns=["source_id"]).column(0)
                found.update(column.filter(pc.is_in(column, value_set=values, skip_nulls=True)).to_pylist())
    return found


def regional_injection(injections, overlap_rule):
    specs = tuple(replay._iterable(injections, "injections"))
    if not specs and overlap_rule is not None:
        raise ValueError("An overlap_rule requires injection specs")
    return RegionalInjections(specs, overlap_rule) if specs else None


class FrozenReplay:
    def __init__(self, store, pin, root, workers):
        self.store, self.pin, self.root, self.workers = store, pin, root, workers
        self.bundle = None

    def __call__(self, paths, work, region, ids, *, injections=(), overlap_rule=None):
        ids = _source_id_set(ids, name="replay ids")
        injected = regional_injection(injections, overlap_rule)
        hosts = set(injected.by_source) if injected is not None else set()
        batch = injected is not None and injected.is_batch
        v1, detections, v21, records, accepted, clean_file, native = self._score(
            paths, work, region, None if batch else ids | hosts, injected)
        if batch:
            baseline = work / "untouched"
            baseline.mkdir()
            _, baseline_v1, _, baseline_v21, _, _, _ = self._score(paths, baseline, region, None)
            injected.check_veto_isolation(baseline_v1, baseline_v21, detections, records)
        # Keep global vetoes and ranks as computed by the full-region replay.
        result = dict(gaia=present(paths["GaiaSource"], ids), epoch=present(paths[EPOCH], ids),
                      clean=present([clean_file], ids),
                      v1=list(target_records(detections.values(), ids).values()),
                      v21=list(target_records(records.values(), ids).values()),
                      accepted=list(target_records(accepted.values(), ids).values()),
                      context=dict(n_decoded=v1["n_decoded"], v1_n_eligible=v1["n_eligible"],
                                   v21_n_scored=v21["n_eligible_scanned"],
                                   v1_config_hash=v1["config_hash"], v1_threshold=v1["threshold_T"],
                                   v21_cut_config_hash=v21["cut_config_hash"],
                                   v21_threshold_primary=v21["threshold_primary"],
                                   v21_threshold_strict=v21["threshold_strict"]))
        if injected is not None:
            result["recovery"] = injected.recovery(region, detections, records, native)
        return result

    def _score(self, paths, work, region, ids, injected=None):
        ids = None if ids is None else _source_id_set(ids, name="score ids")
        out = work / "replay"
        clean_file = out / "clean_lightcurves.parquet"
        with replay.legacy_runtime(work, self.workers):
            overlay = {"transform_decoded": injected.apply_decoded} if injected is not None else {}
            v1 = replay.produce_v1(paths, out, region, None, self.workers, wave="scan57k", **overlay)
            detections = target_records(replay.read_json(out / "detections_v1.json"), ids)
            gc.collect()
            if self.bundle is None:
                # Defer the verified bundle until v1 finishes on the first region.
                pin_path = self.root / "bundle.pkl"
                try:
                    self.bundle = replay.load_v21_bundle(self.store, self.pin, pin_path)
                finally:
                    pin_path.unlink(missing_ok=True)
            if injected is not None:
                injected.validate_v21_width(self.bundle)
            native = {}
            if injected is not None and injected.active_sources:
                records, accepted, v21 = replay.score_v21(self.bundle, clean_file, region, native_events=native,
                                                          native_bounds_sources=injected.active_sources)
            else:
                records, accepted, v21 = replay.score_v21(self.bundle, clean_file, region)
            return v1, detections, v21, target_records(records, ids), target_records(accepted, ids), clean_file, native


def record_json(row):
    # Preserve exact integer values and ordinary JSON types. Represent nonfinite metadata as null.
    if isinstance(row, (np.generic, np.ndarray)):
        return record_json(row.tolist())
    if isinstance(row, dict):
        return {key: record_json(value) for key, value in row.items()}
    if isinstance(row, (tuple, list)):
        return [record_json(value) for value in row]
    if type(row) is float and not math.isfinite(row):
        return None
    return row


def target_records(records, ids=None):
    wanted, matches = None if ids is None else _source_id_set(ids, name="target ids"), {}
    for row in records:
        sid = replay.source_id(row["source_id"])
        if wanted is not None and sid not in wanted:
            continue
        if sid in matches or replay.source_id(row.get("source_id_str", sid)) != sid:
            raise ValueError(f"Duplicate or inconsistent detector source_id {sid}")
        matches[sid] = row
    return matches


def make_table(region, ids, files, code, result=None, failure=None):
    ids = sorted(_source_id_set(ids, name="table ids"))
    v1, v21, accepted = ({}, {}, {}) if result is None else (
        target_records(result[k], ids) for k in ("v1", "v21", "accepted"))
    inputs = [f.provenance() for f in files]
    rows = []
    for sid in ids:
        row = dict(source_id=sid, region=region, code_sha=code, staged_files=inputs, failure_reason=failure)
        if result is None:
            row["status"] = "FAILED"
        else:
            a, b, c = v1.get(sid, {}), v21.get(sid, {}), accepted.get(sid, {})
            gaia, epoch, clean = (sid in result[k] for k in ("gaia", "epoch", "clean"))
            row.update(status="COMPLETE" if gaia and epoch else "NO_DATA", in_gaia_source=gaia,
                       in_epoch_photometry=epoch, in_clean=clean, v1_hit=bool(a), v21_scored=bool(b),
                       v1_spurious_flagged=a.get("spurious_signal_flagged"), v1_cluster_flag=a.get("scan_epoch_cluster_flag"),
                       v1_clean_non_clustered_dip=a.get("has_clean_non_clustered_dip"), v1_score=a.get("max_score"),
                       v1_detection_json=json_bytes(record_json(a)).decode() if a else None,
                       v21_pre_cluster_accepted=b.get("pre_cluster_accepted", False),
                       v21_cluster_vetoed=b.get("tile_epoch_cluster_vetoed", False), v21_accepted=bool(c),
                       v21_ensemble_score=b.get("ensemble_score"), v21_tabular_score=b.get("tabular_score"),
                       v21_waveform_score=b.get("waveform_score"),
                       v21_record_json=json_bytes(record_json(b)).decode() if b else None,
                       v21_accepted_rank=c.get("rank"), v21_accepted_t_peak=c.get("t_peak"))
        rows.append(row)
    return pa.Table.from_pylist(rows, schema=SCHEMA)


def counts(table):
    states = Counter(table["status"].to_pylist())
    return dict(targets=table.num_rows, with_raw_data=states["COMPLETE"], no_data=states["NO_DATA"],
                failed=states["FAILED"],
                **{name: table[name].to_pylist().count(True)
                   for name in ("in_clean", "v1_hit", "v1_clean_non_clustered_dip", "v21_scored",
                                "v21_pre_cluster_accepted", "v21_cluster_vetoed", "v21_accepted")})


def validate_detection_fields(row):
    # Arrow enforces the types, including bool for v1 flags. False is a valid flag value.
    for active, field, check in (
        ("v1_hit", "v1_score", math.isfinite),
        ("v1_hit", "v1_detection_json", str.strip),
        *(("v1_hit", flag, None) for flag in V1_FLAGS),
        ("v21_scored", "v21_ensemble_score", math.isfinite),
        ("v21_scored", "v21_tabular_score", math.isfinite),
        ("v21_scored", "v21_waveform_score", math.isfinite),
        ("v21_scored", "v21_record_json", str.strip),
        ("v21_accepted", "v21_accepted_rank", lambda value: value >= 1),
        ("v21_accepted", "v21_accepted_t_peak", math.isfinite),
    ):
        value = row[field]
        valid = value is not None and (check is None or check(value)) if row[active] else value is None
        if not valid:
            raise ValueError(f"Invalid {field} for {active}={row[active]}")


def validate_rows(table, header, files, *, failed=False):
    if not table.schema.equals(SCHEMA) or table["source_id"].to_pylist() != header["source_ids"]:
        raise ValueError("Invalid regional output schema or target IDs")
    expected = [file.provenance() for file in files]
    science = set(SCHEMA.names) - {"source_id", "region", "code_sha", "staged_files", "status", "failure_reason"}
    for row in table.to_pylist():
        if (row["region"] != header["region"] or row["code_sha"] != header["code_sha"]
                or row["staged_files"] != expected):
            raise ValueError("Regional output provenance differs from its plan")
        if failed:
            if (row["status"] != "FAILED" or not row["failure_reason"]
                    or any(row[name] is not None for name in science)):
                raise ValueError("Invalid FAILED target row")
        else:
            expected_status = "COMPLETE" if row["in_gaia_source"] and row["in_epoch_photometry"] else "NO_DATA"
            mandatory_flags = set(FLAGS) - set(V1_FLAGS)
            if (row["status"] != expected_status or row["failure_reason"] is not None
                    or any(row[key] is None for key in mandatory_flags)
                    or (row["in_clean"] and expected_status == "NO_DATA")
                    or ((row["v1_hit"] or row["v21_scored"]) and not row["in_clean"])
                    or (row["v21_accepted"] and (not row["v21_pre_cluster_accepted"] or row["v21_cluster_vetoed"]))
                    or (row["v21_pre_cluster_accepted"] and not row["v21_scored"])):
                raise ValueError("Invalid completed target row")
            validate_detection_fields(row)


def resume(store, name, header, files, work):
    record = store.get_json(name + ".json")
    if record is None:
        return None
    records = record.get("verified_inputs")
    if (record.get("status") != "COMPLETE" or record.get("failure_reason", "missing") is not None
            or not isinstance(record.get("context"), dict)
            or json_bytes({k: record.get(k) for k in header}) != json_bytes(header)
            or not isinstance(records, list) or len(records) != len(files)):
        raise ValueError("Existing completion receipt differs from the region plan")
    for entry, f in zip(records, files):
        if (not isinstance(entry, dict) or entry.get("name") != f.name or entry.get("md5") != f.md5
                or type(entry.get("bytes")) is not int or entry["bytes"] != f.size
                or not matches(HEX_SHA, entry.get("sha256")) or not matches(GENERATION, entry.get("generation"))):
            raise ValueError(f"Invalid completion receipt input binding: {f.name}")
    output = record["parquet"]
    if (output["name"] != name or not matches(GENERATION, output["generation"])
            or not matches(HEX_SHA, output["sha256"]) or not re.fullmatch(r"[a-f0-9]{32}", output["md5"])
            or type(output["bytes"]) is not int or output["bytes"] <= 0):
        raise ValueError("Invalid completed Parquet binding")
    # Check that the unqualified object still points to this generation, not an old retained version.
    if store.describe(name).generation != output["generation"]:
        raise ValueError("Completed Parquet generation differs from its receipt")
    path = required_copy(store, output, work / "resume.parquet")
    table = pq.ParquetFile(path).read()
    validate_rows(table, header, files)
    if counts(table) != record.get("counts"):
        raise ValueError("Completed Parquet counts differ from receipt")
    return record


def publish(store, name, header, table, work, *, verified, context=None, failure=None):
    parquet = work / "output.parquet"
    pq.write_table(table, parquet)
    output = dict(name=name, **fingerprint(parquet))
    output["generation"] = store.create(name, parquet, output)
    record = dict(header, status="FAILED" if failure else "COMPLETE", failure_reason=failure,
                  counts=counts(table), verified_inputs=verified, context=context, parquet=output)
    path = work / "receipt.json"
    path.write_bytes(json_bytes(record))
    store.create(name + ".json", path, fingerprint(path))
    return record


def mirror_diagnostic(store, files, paths, work, region, ids, attempt):
    ids = sorted(_source_id_set(ids, name="mirror ids"))
    try:
        diagnostic = scan57k_cdn.compare(store, files, paths, work, region, ids)
    except Exception as exc:
        diagnostic = dict(status="error", reason=f"{type(exc).__name__}: {exc}")
    # Keep the diagnostic even if the VM times out before publishing its attempt summary.
    name = f"{attempt}/cdn77/{region}.json"
    try:
        path = work / "cdn77.json"
        path.write_bytes(json_bytes(diagnostic))
        store.create(name, path, fingerprint(path))
    except Exception as exc:
        return dict(diagnostic, publication_error=f"{type(exc).__name__}: {exc}")
    return dict(diagnostic, object=name)


def run_region(store, *, region, ids, catalogs, indexes, index_errors, code, pin, prefix,
               attempt, parent, out, pool, detector, compare_mirror):
    ids = sorted(_source_id_set(ids, name="region ids"))
    if not ids:
        raise ValueError("region ids must not be empty")
    parent = fetch_routed.workspace_base(parent, out)
    header = dict(version=1, region=region, source_ids=ids, target_sha256=TARGET_SHA,
                  code_sha=code, bundle=asdict(pin), index_sha256=indexes)
    files = [f for table in TABLES for f in catalogs.get(table, {}).get(region, ())]
    name = f"{prefix}/regions/{region}.parquet"
    verified, cross_check, stage = [], None, "plan"
    with fetch_routed.private_workspace(out, prefix=f"region-{region}-", base=parent) as scratch:
        work = Path(scratch)
        try:
            if index_errors:
                raise ValueError("; ".join(index_errors.values()))
            for table in TABLES:
                if table != "VariClassifierResult" and region not in catalogs[table]:
                    raise ValueError(f"No required {table} files in the staged index for {region}")
            stage = "resume"
            if record := resume(store, name, header, files, work):
                return record, "RESUMED", None
            stage = "staging"
            paths, verified = download_region(store, files, work, pool)
            stage = "replay"
            result = detector(paths, work, region, ids)
            if compare_mirror:
                cross_check = mirror_diagnostic(store, files, paths, work, region, ids, attempt)
            table = make_table(region, ids, files, code, result)
            validate_rows(table, header, files)
            stage = "publication"
            record = publish(store, name, header, table, work, verified=verified, context=result["context"])
            return record, "COMPLETE", cross_check
        except Exception as exc:
            failure = f"{stage}: {type(exc).__name__}: {exc}"
            table = make_table(region, ids, files, code, failure=failure)
            validate_rows(table, header, files, failed=True)
            failure_name = f"{attempt}/failed/{region}.parquet"
            try:
                record = publish(store, failure_name, header, table, work, verified=verified, failure=failure)
            except Exception as exc:
                # Preserve the rows in the VM's attempt outputs even if GCS rejected publication.
                local = out / "unpublished_failed" / f"{region}.parquet"
                local.parent.mkdir(exist_ok=True)
                pq.write_table(table, local)
                record = dict(status="FAILED", failure_reason=failure, counts=counts(table),
                              publication_error=str(exc), local_parquet=str(local.relative_to(out)))
            return record, "FAILED", cross_check


def scan(store, root, out, code, index, count, workers, downloads, *, sample_size, sample_seed):
    root = fetch_routed.workspace_base(root, out)
    replay.verify_vendor(replay.LEGACY)
    pins = replay.read_json(replay.LEGACY / "objects_9002.json")
    pin = replay.Pin(**next(row for row in pins if row["name"] == replay.BUNDLE))
    mirror_regions = set(scan57k_cdn.REGIONS.read_text(encoding="ascii").splitlines())
    prefix = f"v1_release/scan57k/{code}"
    attempt = f"{prefix}/attempts/{index}-of-{count}-{uuid4().hex}"
    started = time.monotonic()
    with fetch_routed.private_workspace(out, prefix="scan57k-", base=root) as scratch, ThreadPoolExecutor(downloads) as pool:
        parent = Path(scratch)
        roster = parent / "targets.parquet"
        store.copy(store.describe(TARGET), roster)
        ids = read_roster(roster)
        catalogs, indexes, index_errors = {}, {}, {}
        catalogs[EPOCH], indexes[EPOCH] = staged_index(store, EPOCH, parent)
        roster.unlink()
        targets = route(ids, catalogs[EPOCH])
        sampled = sample_regions(targets, sample_size, sample_seed)
        selected = regions_for_shard(sampled, catalogs[EPOCH], index, count)
        for product in (product for product in TABLES if product != EPOCH):
            try:
                catalogs[product], indexes[product] = staged_index(store, product, parent)
            except ROW_ERRORS as exc:
                index_errors[product] = str(exc)
        detector = FrozenReplay(store, pin, parent, workers)
        summary = dict(version=1, index=index, count=count, code_sha=code, target_sha256=TARGET_SHA,
                       attempt=attempt, assigned_regions=len(selected),
                       assigned_targets=sum(len(targets[region]) for region in selected),
                       sample=dict(seed=sample_seed, size=sample_size, population=len(targets),
                                   method="numpy.default_rng.choice", numpy_version=np.__version__,
                                   epoch_index_sha256=indexes[EPOCH], regions=sampled, shard_regions=selected,
                                   shard_epoch_bytes=sum(f.size for region in selected for f in catalogs[EPOCH][region])),
                       finished=False, complete=False, index_errors=index_errors, regions={})
        totals, states, reasons, cross_checks = Counter(), Counter(), Counter(), Counter()
        path = out / "summary.json"
        replay.write_json(path, summary)
        for region in selected:
            region_started = time.monotonic()
            record, status, cross_check = run_region(
                store, region=region, ids=targets[region], catalogs=catalogs, indexes=indexes,
                index_errors=index_errors, code=code, pin=pin, prefix=prefix, attempt=attempt,
                parent=parent, out=out, pool=pool, detector=detector, compare_mirror=region in mirror_regions)
            gc.collect()
            entry = dict(status=status, counts=record["counts"], reason=record["failure_reason"],
                         seconds=time.monotonic() - region_started,
                         verified_input_bytes=sum(f["bytes"] for f in record.get("verified_inputs", [])))
            if "parquet" in record:
                entry["parquet"] = record["parquet"]["name"]
            if "publication_error" in record:
                entry.update(publication_error=record["publication_error"], local_parquet=record["local_parquet"])
            if region in mirror_regions:
                entry["cdn77_cross_check"] = cross_check or dict(status="not_repeated" if status == "RESUMED" else "not_run")
                cross_checks[entry["cdn77_cross_check"]["status"]] += 1
            if status == "FAILED":
                reasons[entry["reason"].split(":", 1)[0]] += len(targets[region])
            summary["regions"][region] = entry
            totals.update(record["counts"])
            states[status] += 1
            summary.update(counts=dict(totals), region_states=dict(states), failed_targets_by_stage=dict(reasons),
                           cdn77_cross_check_counts=dict(cross_checks), wall_seconds=time.monotonic() - started)
            replay.write_json(path, summary)
            print(f"{region}: {status}, {len(targets[region])} targets"
                  + (f" ({entry['reason']})" if entry["reason"] else ""), flush=True)
        summary.update(finished=True, complete=not states["FAILED"], wall_seconds=time.monotonic() - started)
        replay.write_json(path, summary)
        store.create(attempt + "/summary.json", path, fingerprint(path))
    return int(bool(states["FAILED"]))


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if "--all-stars" in argv:
        return all_stars_main(argv)
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog="Use the same sample size and seed on every shard and retry. The full-campaign runtime "
               "estimate is not a sample budget. Measure time and peak RAM on a large region before sizing VMs. "
               "For the separate explicit whole-region mode, run with --all-stars --help.")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=min(8, os.cpu_count() or 1))
    parser.add_argument("--downloads", type=int, default=8, help="concurrent GCS copies inside one region")
    parser.add_argument("--sample-size", type=int, required=True, help="number of regions to draw before sharding")
    parser.add_argument("--sample-seed", type=int, required=True, help="nonnegative random seed recorded in the summary")
    args = parser.parse_args(argv)
    try:
        if ("SHARD_INDEX" in os.environ) != ("SHARD_COUNT" in os.environ):
            raise ValueError("Set SHARD_INDEX and SHARD_COUNT together")
        index, count = int(os.getenv("SHARD_INDEX", "0")), int(os.getenv("SHARD_COUNT", "1"))
        partition([], index, count)
        code = os.getenv("WORK_CODE_SHA", "")
        if not re.fullmatch(r"(?:[a-f0-9]{40}|[a-f0-9]{64})", code):
            raise ValueError("WORK_CODE_SHA must identify the launched Git snapshot")
        if args.workers < 1 or args.downloads < 1:
            raise ValueError("Use positive worker and download counts")
        args.work_dir = fetch_routed.workspace_base(args.work_dir, args.out)
        if not 1 <= args.sample_size <= REGION_COUNT or args.sample_seed < 0:
            raise ValueError(f"Use 1 to {REGION_COUNT} sample regions and a nonnegative seed")
        from tools.backup_manifest import OutputMembers, staged_output

        members = OutputMembers(optional=("summary.json",),
                                patterns=(r"unpublished_failed/[0-9A-F][0-3]{0,12}\.parquet",))
        with (fetch_routed.private_workspace(args.out, base=args.work_dir, prefix="scan57k-run-") as work,
              staged_output(args.out, members=members, diagnostics=(r"summary\.json",)) as output):
            output.mkdir(parents=True, exist_ok=True)
            return scan(Store(BUCKET), Path(work), output, code, index, count, args.workers, args.downloads,
                        sample_size=args.sample_size, sample_seed=args.sample_seed)
    except ROW_ERRORS as exc:
        print(f"scan57k setup or summary publication failed: {exc}", file=sys.stderr)
        return 2


REGION_CODE = re.compile(r"[0-9A-F][0-3]{0,12}")
ALL_STAR_FLAGS = ("v1_eligible", "v1_hit", "v1_clean_non_clustered_dip", "v21_scored",
                  "v21_pre_cluster_accepted", "v21_cluster_vetoed", "v21_accepted")
ALL_STAR_SCHEMA = pa.schema([
    pa.field("source_id", pa.int64(), nullable=False),
    pa.field("decode_status", pa.string(), nullable=False),
    *((key, pa.bool_()) for key in ALL_STAR_FLAGS),
    ("v1_detection_json", pa.string()), ("v21_record_json", pa.string()), ("v21_accepted_rank", pa.int64()),
])
DECODE_STATES = ("DECODED", "NO_EPOCH_PHOTOMETRY", "NOT_DECODED")
COUNT_KEYS = ("clean_stars", "stars_decoded", "no_epoch_photometry", "not_decoded", *ALL_STAR_FLAGS)


def plan_path(value):
    path = Path(value)

    def blocked(candidate):
        return any(part in {"access_tokens.db", "auth.json", "credentials.json"}
                   or part.startswith((".gcloud", ".env", ".credentials", ".gcs-worker-key"))
                   for part in map(str.lower, candidate.parts))

    if blocked(path) or blocked(path.resolve()):
        raise ValueError("A plan file cannot be a credential path")
    return path


def validate_region_pin(value, expected):
    if not value:
        raise ValueError("--regions must not be empty")
    if not matches(HEX_SHA, expected):
        raise ValueError("--regions-sha256 must be a lowercase SHA-256 pin")


def pinned_regions(store, value, destination, expected):
    validate_region_pin(value, expected)
    if value.startswith("gs://"):
        name = release_prefix(value).removeprefix(BUCKET + "/")
        plan_path(name)
        path = plan_path(destination)
        store.copy(store.describe(name), path)
    else:
        path = plan_path(value)
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError("Region list SHA-256 mismatch")
    regions = data.decode("ascii").splitlines()
    if any(not matches(REGION_CODE, region) for region in regions):
        raise ValueError("Invalid region code in region list")
    if not regions or len(regions) != len(set(regions)):
        raise ValueError("Region list is empty or contains duplicate entries")
    return regions


def vm_used_mb():
    # MemAvailable accounts for reclaimable cache. This is VM-wide and includes live worker processes.
    with open("/proc/meminfo", encoding="ascii") as stream:
        stats = {line.split(":", 1)[0]: int(line.split()[1]) for line in stream
                 if line.startswith(("MemTotal:", "MemAvailable:"))}
    return (stats["MemTotal"] - stats["MemAvailable"]) * 1024 / 1e6


def rss_mb():
    import resource  # The worker is Linux-only. Do not change the pinned mode's import requirements.

    return dict(peak_rss_mb=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024 / 1e6,
                max_reaped_child_rss_mb=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss * 1024 / 1e6)


class RegionProfile:
    """Record stage durations, cumulative process high-water marks and sampled whole-VM memory."""

    def __init__(self, region):
        self.region = region
        self.started = time.monotonic()
        self.stages = {}
        self.stage = None
        self.vm_peak = None
        self.stop = Event()
        self.lock = Lock()
        self.error = None
        self.thread = Thread(target=self.sample, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def sample(self):
        while not self.stop.wait(0.25):
            try:
                with self.lock:
                    if self.stage is not None:
                        self.vm_peak = max(self.vm_peak, vm_used_mb())
            except (OSError, KeyError, ValueError) as exc:
                self.error = exc
                return

    def phase(self, stage):
        with self.lock:
            now = time.monotonic()
            used = vm_used_mb()
            if self.stage is not None:
                self.stages[self.stage] = dict(wall_seconds=now - self.stage_started,
                                              sampled_vm_used_peak_mb=max(self.vm_peak, used), **rss_mb())
            self.stage, self.stage_started, self.vm_peak = stage, now, used
        if stage is not None:
            print(f"{self.region}: {stage}", flush=True)

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()
        self.phase(None)

    def report(self):
        if self.error is not None:
            raise ValueError("Could not sample VM memory") from self.error
        return dict(wall_seconds=time.monotonic() - self.started, **rss_mb(), stages=self.stages,
                    sampled_vm_used_peak_mb=max(record["sampled_vm_used_peak_mb"] for record in self.stages.values()))


def exact_ids(values):
    return _source_id_set(values, name="frozen detector coverage")


def mark_epoch_curves(clean_file, sources):
    """Read only the epoch columns for sources with native capture sidecars."""
    ordered = sorted(_source_id_set(sources, name="mark sources"))
    if not ordered:
        return {}
    columns = ["source_id", "transit_id", "g_transit_time", "g_transit_flux", "g_transit_flux_error"]
    curves = {}
    with pq.ParquetFile(clean_file) as decoded:
        for rg_i, sub in _matching_row_groups(decoded, ordered):
            values = pa.array(sub, type=pa.int64())
            for batch in decoded.iter_batches(columns=columns, row_groups=[rg_i]):
                keep = pc.is_in(batch.column(0), value_set=values, skip_nulls=True)
                matched = batch.filter(keep)
                if not matched.num_rows:
                    continue
                for row in matched.to_pylist():
                    sid = row["source_id"]
                    if sid in curves:
                        raise ValueError("Duplicate source in decoded mark evidence")
                    curves[sid] = row
    return curves


class WholeRegionReplay(FrozenReplay):
    def __call__(self, paths, work, region, phase, *, injections=(), overlap_rule=None, inverted_flux=False):
        """Engineering replay, optionally pairing untouched with injected or inverted-flux scores."""
        specs = tuple(replay._iterable(injections, "injections"))
        if not specs and overlap_rule is not None:
            raise ValueError("An overlap_rule requires injection specs")
        if inverted_flux and specs:
            raise ValueError("Cannot combine injections and inverted_flux in one replay")
        injected = EligibleRegionalInjections(specs, overlap_rule, paths.get(EPOCH, ())) if specs else None
        path = work / "fresh-marks.parquet"
        if path.exists():
            raise FileExistsError(path)
        batch = injected is not None and injected.is_batch
        result, marks, base_native = self._score_arm(paths, work, region, phase, e2e_mark.UNTOUCHED)
        if inverted_flux:
            inv_work = work / e2e_mark.INVERTED
            inv_work.mkdir()
            overlay = invflux.InvertedFluxOverlay()
            mirrored, mirrored_marks, _ = self._score_arm(
                paths, inv_work, region, lambda stage: phase("inverted_" + stage), e2e_mark.INVERTED,
                inverted=overlay)
            phase("invflux_evaluate")
            summary, event_rows = invflux.summarize_region(
                region, paths, untouched=result, untouched_marks=marks,
                inverted=mirrored, inverted_marks=mirrored_marks, overlay=overlay)
            result["inverted"] = mirrored
            result["invflux"] = summary
            result["invflux_events"] = event_rows
            marks.update(mirrored_marks)
        elif injected is not None:
            injected_work = work / e2e_mark.INJECTED
            injected_work.mkdir()
            treated, treated_marks, treated_native = self._score_arm(
                paths, injected_work, region, lambda stage: phase("injected_" + stage), e2e_mark.INJECTED,
                injected)
            injected.finalize(v1_eligible=treated["eligible"])
            if injected.zero_depth:
                check_zero_identity(work / "replay", injected_work / "replay", result, treated)
                expected_marks = {(e2e_mark.INJECTED, *key[1:]): dict(mark, treatment_arm=e2e_mark.INJECTED)
                                  for key, mark in marks.items()}
                if (json_bytes(record_json(base_native)) != json_bytes(record_json(treated_native))
                        or expected_marks != treated_marks):
                    raise ValueError("Zero-depth overlay changed native or materialized marks")
            keys = ("v1", "v21")
            scope = None if batch else injected.by_source
            treated_records = tuple(target_records(treated[key], scope) for key in keys)
            if batch:
                injected.check_veto_isolation(*(target_records(result[key]) for key in keys), *treated_records)
            treated["recovery"] = injected.recovery(region, *treated_records, treated_native)
            treated["affected_handoffs"] = deepcopy(injected.handoffs)
            treated["overlay_photometry"] = injected.overlay_photometry
            result["injected"] = treated
            marks.update(treated_marks)
        phase("write_marks")
        table = pa.Table.from_pylist([marks[key] for key in sorted(marks)], schema=e2e_mark.MARK_SCHEMA)
        with path.open("xb") as stream:
            pq.write_table(table, stream, use_compliant_nested_type=False)
        verified = pq.read_table(path)
        if verified.num_rows != len(marks) or not verified.equals(table, check_metadata=True):
            raise ValueError("Fresh marks Parquet does not match the materialized event keys and rows")
        result["marks_path"] = path
        return result

    def _score_arm(self, paths, work, region, phase, arm, injected=None, inverted=None):
        out = work / "replay"
        clean_file = out / "clean_lightcurves.parquet"
        observed, eligible = {}, []
        v1_native, v21_native = {}, {}

        def observe_decode(epochs, metadata):
            if observed:
                raise ValueError("Expected one frozen decode per region")
            observed.update(selected=exact_ids(metadata), epoch=exact_ids(pc.unique(epochs["source_id"]).to_pylist()))

        with replay.legacy_runtime(work, self.workers):
            phase("v1_prepare")
            if injected is not None:
                v1_hooks = dict(transform_decoded=injected.prepare_decoded, transform_eligible=injected.apply_v1)
            elif inverted is not None:
                v1_hooks = dict(transform_eligible=inverted.apply_v1)
            else:
                v1_hooks = {}
            v1 = replay.produce_v1(paths, out, region, None, self.workers, wave="scan57k", phase=phase,
                                   observe_decode=observe_decode, observe_eligible=eligible.append, native_events=v1_native,
                                   **v1_hooks)
            phase("v1_evidence")
            detections = replay.read_json(out / "detections_v1.json")
            with pq.ParquetFile(clean_file) as decoded:
                if decoded.schema_arrow.field("source_id").type != pa.int64():
                    raise ValueError("Decoded source_id must be int64")
                decoded_ids = exact_ids([sid for batch in decoded.iter_batches(columns=["source_id"])
                                         for sid in batch.column(0).to_pylist()])
            gc.collect()
            if self.bundle is None:
                phase("v21_bundle")
                pin_path = self.root / "bundle.pkl"
                try:
                    self.bundle = replay.load_v21_bundle(self.store, self.pin, pin_path)
                finally:
                    pin_path.unlink(missing_ok=True)
            if injected is not None:
                injected.validate_v21_width(self.bundle)
            if injected is not None:
                v21_hooks = dict(transform_eligible=injected.apply_v21)
            elif inverted is not None:
                v21_hooks = dict(transform_eligible=inverted.apply_v21)
            else:
                v21_hooks = {}
            records, accepted, v21 = replay.score_v21(self.bundle, clean_file, region, phase=phase,
                                                     native_events=v21_native, **v21_hooks)
        phase("materialize_marks")
        result = dict(**observed, decoded=decoded_ids, eligible=_source_id_set(eligible, name="v1_eligible"),
                      v1=detections, v21=records,
                      accepted=accepted, frozen_v1=v1, frozen_v21=v21)
        curves = mark_epoch_curves(clean_file, _source_id_set(v1_native, name="v1 native marks")
                                   | _source_id_set(v21_native, name="v2.1 native marks"))
        if inverted is not None:
            curves = {sid: inverted.mirror_curve_flux(sid, curve) for sid, curve in curves.items()}
        marks = e2e_mark.materialize_marks(
            region, treatment_arm=arm, v1_records=detections, v21_records=records,
            v1_native=v1_native, v21_native=v21_native, epoch_curves=curves)
        return result, marks, v21_native


def check_zero_identity(base, overlay, untouched, treated):
    """Compare deterministic payload bytes, not timestamps or profiling receipts."""
    for name in ("clean_lightcurves.parquet", "detections_lightcurves.parquet", "detections_v1.json"):
        if fingerprint(base / name) != fingerprint(overlay / name):
            raise ValueError(f"Zero-depth overlay changed payload: {name}")
    for key in ("selected", "epoch", "decoded", "eligible"):
        if untouched[key] != treated[key]:
            raise ValueError(f"Zero-depth overlay changed coverage: {key}")
    for key in ("v21", "accepted"):
        if json_bytes(record_json(untouched[key])) != json_bytes(record_json(treated[key])):
            raise ValueError(f"Zero-depth overlay changed v2.1 payload: {key}")


def index_records(records, population):
    # No filtering here. A detector row outside its eligible input is inconsistent evidence.
    population = _source_id_set(population, name="detector population")
    indexed = target_records(records, population)
    if len(indexed) != len(records):
        raise ValueError("Detector record outside its input population")
    return indexed


def whole_region_rows(result):
    clean, epoch, decoded, eligible = (_source_id_set(result[key], name=key)
                                       for key in ("selected", "epoch", "decoded", "eligible"))
    if not eligible <= decoded <= epoch <= clean:
        raise ValueError("Inconsistent clean, epoch, decoded or v1-eligible coverage")
    hits = index_records(result["v1"], eligible)
    scores = index_records(result["v21"], decoded)
    accepted = index_records(result["accepted"], scores)
    for sid in sorted(clean):
        v1, v21 = hits.get(sid), scores.get(sid)
        yield dict(source_id=sid, decode_status=("DECODED" if sid in decoded else
                   "NOT_DECODED" if sid in epoch else "NO_EPOCH_PHOTOMETRY"),
                   v1_eligible=sid in eligible if sid in decoded else None,
                   v1_hit=bool(v1) if sid in eligible else None,
                   v1_clean_non_clustered_dip=v1["has_clean_non_clustered_dip"] if v1 else None,
                   v21_scored=bool(v21) if sid in decoded else None,
                   v21_pre_cluster_accepted=v21["pre_cluster_accepted"] if v21 else None,
                   v21_cluster_vetoed=v21["tile_epoch_cluster_vetoed"] if v21 else None,
                   v21_accepted=v21["accepted"] if v21 else None,
                   v1_detection_json=json_bytes(record_json(v1)).decode() if v1 else None,
                   v21_record_json=json_bytes(record_json(v21)).decode() if v21 else None,
                   v21_accepted_rank=accepted[sid]["rank"] if sid in accepted else None)


def write_whole_region(path, result):
    with pq.ParquetWriter(path, ALL_STAR_SCHEMA) as writer:
        batch = []
        for row in whole_region_rows(result):
            batch.append(row)
            if len(batch) == 8192:
                writer.write_table(pa.Table.from_pylist(batch, schema=ALL_STAR_SCHEMA))
                batch.clear()
        if batch:
            writer.write_table(pa.Table.from_pylist(batch, schema=ALL_STAR_SCHEMA))


def validate_star(row, sid):
    decoded = row["decode_status"] == "DECODED"
    for field in ("v1_eligible", "v21_scored"):
        if (row[field] is not None) != decoded:
            raise ValueError("Scoring eligibility is inconsistent with decode status")
    hit, scanned = row["v1_hit"], row["v21_scored"]
    if ((hit is not None) != (row["v1_eligible"] is True)
            or (row["v1_detection_json"] is not None) != (hit is True)
            or (row["v1_clean_non_clustered_dip"] is not None) != (hit is True)
            or (row["v21_record_json"] is not None) != (scanned is True)):
        raise ValueError("Detector evidence is inconsistent with eligibility")
    if hit:
        v1 = json.loads(row["v1_detection_json"])
        if (replay.source_id(v1["source_id"]) != sid or not v1["all_events"]
                or row["v1_clean_non_clustered_dip"] is not v1["has_clean_non_clustered_dip"]):
            raise ValueError("Invalid v1 event coverage")
        # Native mark validity belongs to the event sidecar, not the lossy detector JSON.
    rank = row["v21_accepted_rank"]
    if scanned:
        v21 = json.loads(row["v21_record_json"])
        fields = {"v21_pre_cluster_accepted": "pre_cluster_accepted", "v21_cluster_vetoed": "tile_epoch_cluster_vetoed",
                  "v21_accepted": "accepted"}
        if (replay.source_id(v21["source_id"]) != sid or any(row[k] is not v21[v] for k, v in fields.items())
                or any(row[k] is None for k in fields)
                or row["v21_accepted"] != (row["v21_pre_cluster_accepted"] and not row["v21_cluster_vetoed"])
                or (rank is not None) != row["v21_accepted"] or (rank is not None and rank <= 0)):
            raise ValueError("Invalid v2.1 event coverage or acceptance evidence")
    elif any(row[name] is not None for name in ALL_STAR_FLAGS[4:]) or rank is not None:
        raise ValueError("Unscored v2.1 row has detector outcomes")


def count_whole_region(path):
    counts = dict.fromkeys(COUNT_KEYS, 0)
    ranks = set()
    last = 0
    with pq.ParquetFile(path) as parquet:
        if not parquet.schema_arrow.equals(ALL_STAR_SCHEMA):
            raise ValueError("Invalid all-stars Parquet schema")
        for batch in parquet.iter_batches(batch_size=8192):
            for row in batch.to_pylist():
                sid = replay.source_id(row["source_id"])
                state = row["decode_status"]
                if sid <= last or state not in DECODE_STATES:
                    raise ValueError("Invalid all-stars source order or decode status")
                last = sid
                validate_star(row, sid)
                if row["v21_accepted_rank"] is not None:
                    ranks.add(row["v21_accepted_rank"])
                counts["clean_stars"] += 1
                counts["stars_decoded" if state == "DECODED" else state.lower()] += 1
                for key in ALL_STAR_FLAGS:
                    counts[key] += row[key] is True
    if ranks != set(range(1, counts["v21_accepted"] + 1)):
        raise ValueError("Invalid v2.1 accepted rank coverage")
    return counts


def detector_context(result, counts):
    v1, v21 = result["frozen_v1"], result["frozen_v21"]
    if v1["validate_gate_passed"] is not True:
        raise ValueError("Missing successful frozen decode gate")
    for key, summary, field in (
        ("clean_stars", v1, "clean_selected"), ("stars_decoded", v1, "n_decoded"),
        ("v1_eligible", v1, "n_eligible"), ("v1_hit", v1, "n_detected_all"),
        ("v1_clean_non_clustered_dip", v1, "n_detected_clean_dips"),
        ("v21_scored", v21, "n_eligible_scanned"), ("v21_pre_cluster_accepted", v21, "n_pre_cluster_accepted"),
        ("v21_cluster_vetoed", v21, "n_vetoed_tile_epoch_cluster"), ("v21_accepted", v21, "n_accepted_total"),
    ):
        if type(summary[field]) is not int or counts[key] != summary[field]:
            raise ValueError(f"All-stars Parquet count differs from frozen detector output: {key}")
    return dict(gaia_source_rows=v1["total_stars_in_tile"], v1_config_hash=v1["config_hash"],
                v1_threshold=v1["threshold_T"], v21_cut_config_hash=v21["cut_config_hash"],
                v21_threshold_primary=v21["threshold_primary"], v21_threshold_strict=v21["threshold_strict"])


def check_detector_context(context, counts):
    if (type(context["gaia_source_rows"]) is not int or context["gaia_source_rows"] < counts["clean_stars"]
            or any(not isinstance(context[key], str) or not context[key] for key in ("v1_config_hash", "v21_cut_config_hash"))
            or any(type(context[key]) not in (int, float) or not math.isfinite(context[key])
                   for key in ("v1_threshold", "v21_threshold_primary", "v21_threshold_strict"))):
        raise ValueError("Missing or invalid frozen detector context")


def resume_whole_region(store, name, header, files, work):
    record = store.get_json(name + ".json")
    if record is None:
        return None
    inputs = record.get("input_files")
    if (record.get("status") != "COMPLETE" or not isinstance(record.get("detectors"), dict)
            or json_bytes({k: record[k] for k in header}) != json_bytes(header)
            or not isinstance(inputs, list) or len(inputs) != len(files)):
        raise ValueError("Existing all-stars receipt differs from the region plan")
    for entry, f in zip(inputs, files):
        if (not isinstance(entry, dict) or entry.get("name") != f.name or entry.get("md5") != f.md5
                or type(entry.get("bytes")) is not int or entry["bytes"] != f.size
                or not matches(HEX_SHA, entry.get("sha256")) or not matches(GENERATION, entry.get("generation"))):
            raise ValueError("Invalid verified input in all-stars receipt")
    for metrics in [record, *record["stages"].values()]:
        if any(type(metrics[key]) not in (int, float) or not math.isfinite(metrics[key]) or metrics[key] < 0
               for key in ("wall_seconds", "peak_rss_mb", "max_reaped_child_rss_mb", "sampled_vm_used_peak_mb")):
            raise ValueError("Invalid metrics in all-stars receipt")
    if not {"staging", "v1_prepare", "decode", "v1_score", "v1_evidence", "v21_load", "v21_score",
            "write_output", "check_output", "publish_parquet"} <= record["stages"].keys():
        raise ValueError("Missing stage metrics in all-stars receipt")
    output = record["parquet"]
    if (output["name"] != name or not matches(GENERATION, output["generation"])
            or not matches(HEX_SHA, output["sha256"]) or not matches(re.compile(r"[a-f0-9]{32}"), output["md5"])
            or type(output["bytes"]) is not int or output["bytes"] <= 0
            or store.describe(name).generation != output["generation"]):
        raise ValueError("Invalid or changed all-stars output binding")
    path = required_copy(store, output, work / "resume.parquet")
    counts = count_whole_region(path)
    if json_bytes(counts) != json_bytes(record["counts"]):
        raise ValueError("All-stars Parquet counts differ from receipt")
    check_detector_context(record["detectors"], counts)
    return record


def create_record(store, name, work, record):
    path = work / "receipt.json"
    path.write_bytes(json_bytes(record))
    store.create(name, path, fingerprint(path))


def input_transport(inputs):
    """Name the real input transport from the verified input names; fail closed outside the bucket staging copy."""
    names = [entry["name"] for entry in inputs]
    if not names or any(not name.startswith(f"{STAGING}/") for name in names):
        raise ValueError("Regional inputs must all be verified bucket copies under the staging prefix")
    return f"BUCKET_COPY {BUCKET}/{STAGING}/"


def replay_whole_region(store, files, work, pool, detector, region, phase, *, injections=(), overlap_rule=None,
                        inverted_flux=False):
    """Verified staging entry point for scratch replays, including realized O1 batches and inverted-flux arms."""
    work = fetch_routed.workspace_base(work)
    phase("staging")
    paths, inputs = download_region(store, files, work, pool)
    # The vendored harvester logs its frozen decoder provenance token as "transport=" (detector_replay.local_table).
    print(f"{region}: input_transport={input_transport(inputs)} ({len(inputs)} verified objects; "
          "the legacy decoder 'transport=' token is decoder provenance, not a transport)", flush=True)
    if inverted_flux:
        return detector(paths, work, region, phase, inverted_flux=True), inputs
    if injections or overlap_rule is not None:
        return detector(paths, work, region, phase, injections=injections, overlap_rule=overlap_rule), inputs
    return detector(paths, work, region, phase), inputs


def run_whole_region(store, region, catalogs, plan, prefix, parent, pool, detector, *, inverted_flux=False):
    header = dict(plan, region=region)
    name = f"{prefix}/regions/{region}.parquet"
    files = [f for table in TABLES for f in catalogs[table].get(region, ())]
    profile = RegionProfile(region)
    try:
        with fetch_routed.private_workspace(prefix=f"region-{region}-", base=parent) as scratch:
            work = Path(scratch)
            with profile:
                profile.phase("resume")
                for table in TABLES:
                    if table != "VariClassifierResult" and region not in catalogs[table]:
                        raise ValueError(f"No required {table} files in the staged index")
                if receipt := resume_whole_region(store, name, header, files, work):
                    return receipt, "RESUMED"
                result, inputs = (replay_whole_region(store, files, work, pool, detector, region, profile.phase,
                                                      inverted_flux=True) if inverted_flux else
                                  replay_whole_region(store, files, work, pool, detector, region, profile.phase))
                invflux_summary = result.pop("invflux", None)
                invflux_events = result.pop("invflux_events", None)
                profile.phase("write_output")
                path = work / "all-stars.parquet"
                write_whole_region(path, result)
                profile.phase("check_output")
                counts = count_whole_region(path)
                context = detector_context(result, counts)
                check_detector_context(context, counts)
                del result
                output = dict(name=name, **fingerprint(path))
                profile.phase("publish_parquet")
                invflux_extra = {}
                if inverted_flux:
                    inv_dir = work / "invflux_out"
                    inv_sum_path, inv_ev_path = invflux.write_invflux_outputs(inv_dir, invflux_summary, invflux_events)
                    inv_ev_name = f"{prefix}/regions/{region}.invflux.parquet"
                    inv_ev_out = dict(name=inv_ev_name, **fingerprint(inv_ev_path))
                    inv_ev_out["generation"] = store.create(inv_ev_name, inv_ev_path, inv_ev_out)
                    inv_sum_name = f"{prefix}/regions/{region}.invflux.json"
                    inv_payload = dict(header, **invflux_summary, detectors=context, input_files=inputs,
                                       events_parquet=inv_ev_out)
                    create_record(store, inv_sum_name, work, inv_payload)
                    invflux_extra = dict(invflux=invflux_summary, invflux_events_parquet=inv_ev_out,
                                         invflux_summary_object=inv_sum_name)
                output["generation"] = store.create(name, path, output)
            receipt = dict(header, status="COMPLETE", counts=counts, detectors=context,
                           input_files=inputs, parquet=output, **invflux_extra, **profile.report())
            create_record(store, name + ".json", work, receipt)
        return receipt, "COMPLETE"
    except Exception as exc:
        failure = dict(header, status="FAILED", failure_reason=f"{type(exc).__name__}: {exc}",
                       last_stage=next(reversed(profile.stages), None), stages=profile.stages)
        if profile.stages and profile.error is None:
            failure.update(profile.report())
        return failure, "FAILED"


def scan_regions(store, root, prefix, code, index, count, workers, downloads, *, regions_file, regions_sha,
                 expect_regions=None, inverted_flux=False):
    with (fetch_routed.private_workspace(prefix="scan-regions-", base=root) as scratch,
          ThreadPoolExecutor(downloads) as pool):
        parent = Path(scratch)
        regions = pinned_regions(store, regions_file, parent / "regions.txt", regions_sha)
        if expect_regions is not None and expect_regions != len(regions):
            raise ValueError("Region list differs from --expect-regions")
        replay.verify_vendor(replay.LEGACY)
        pins = replay.read_json(replay.LEGACY / "objects_9002.json")
        pin = replay.Pin(**next(row for row in pins if row["name"] == replay.BUNDLE))
        catalogs, indexes = {}, {}
        for product in TABLES:
            catalogs[product], indexes[product] = staged_index(store, product, parent)
        if any(region not in catalogs[EPOCH] for region in regions):
            raise ValueError("Region list contains a code not in the pinned EpochPhotometry index")
        selected = regions_for_shard(regions, catalogs[EPOCH], index, count)
        plan = dict(version=1, mode="all_stars_invflux" if inverted_flux else "all_stars", code_sha=code,
                    regions_sha256=regions_sha, bundle=asdict(pin), index_sha256=indexes,
                    **(dict(mirror_formula_id=invflux.MIRROR_FORMULA_ID) if inverted_flux else {}))
        plan_record = dict(plan, regions=regions)
        old_plan = store.get_json(f"{prefix}/plan.json")
        if old_plan is None:
            create_record(store, f"{prefix}/plan.json", parent, plan_record)
        elif json_bytes(old_plan) != json_bytes(plan_record):
            raise ValueError("Destination already belongs to a different all-stars plan")
        detector = WholeRegionReplay(store, pin, parent, workers)
        attempt = f"{prefix}/attempts/{index}-of-{count}-{uuid4().hex}"
        entries = {}
        for region in selected:
            print(f"{region}: scanning all clean stars", flush=True)
            record, status = (run_whole_region(store, region, catalogs, plan, prefix, parent, pool, detector,
                                               inverted_flux=True) if inverted_flux else
                              run_whole_region(store, region, catalogs, plan, prefix, parent, pool, detector))
            if status == "FAILED":
                entries[region] = record
                print(f"{region}: FAILED at {record['last_stage']}: {record['failure_reason']}", flush=True)
                create_record(store, f"{attempt}/failed/{region}.json", parent, record)
            else:
                entries[region] = dict(status=status, counts=record["counts"], summary=record["parquet"]["name"] + ".json")
                print(f"{region}: {status}", flush=True)
        complete = all(entry["status"] != "FAILED" for entry in entries.values())
        create_record(store, f"{attempt}/summary.json", parent, dict(plan, shard_index=index, shard_count=count,
                      assigned_regions=selected, complete=complete, regions=entries))
    return 0 if complete else 1


def all_stars_main(argv):
    parser = argparse.ArgumentParser(description="Scan every clean star in explicitly pinned whole regions on Spot VM shards.")
    parser.add_argument("--all-stars", action="store_true", required=True)
    parser.add_argument("--regions", required=True, help="ASCII region list file or private v1_release object URI")
    parser.add_argument("--regions-sha256", required=True)
    parser.add_argument("--expect-regions", type=int, help="require this many regions before sharding")
    parser.add_argument("--out", required=True, help="create-only private v1_release destination URI")
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=min(8, os.cpu_count() or 1))
    parser.add_argument("--downloads", type=int, default=8)
    parser.add_argument("--inverted-flux", action="store_true",
                        help="also run the FC2 inverted-flux mirror control arm and publish per-arm summaries")
    args = parser.parse_args(argv)
    try:
        if sys.platform != "linux" or os.getenv("GAIA_VM_WORKER") != "1" or os.getenv("GAIA_SPOT_SHARD") != "1":
            raise ValueError("Use cloud/launch.py with --spot and --shard-env, even for one region")
        index, count = (int(os.environ[name]) for name in ("SHARD_INDEX", "SHARD_COUNT"))
        partition([], index, count)
        code = os.getenv("WORK_CODE_SHA", "")
        if not re.fullmatch(r"(?:[a-f0-9]{40}|[a-f0-9]{64})", code):
            raise ValueError("WORK_CODE_SHA must identify the launched Git snapshot")
        if args.workers < 1 or args.downloads < 1 or args.expect_regions is not None and args.expect_regions < 1:
            raise ValueError("Use positive worker, download and expected region counts")
        validate_region_pin(args.regions, args.regions_sha256)
        prefix = release_prefix(args.out).removeprefix(BUCKET + "/")
        return scan_regions(Store(BUCKET), args.work_dir, prefix, code, index, count, args.workers, args.downloads,
                            regions_file=args.regions, regions_sha=args.regions_sha256,
                            expect_regions=args.expect_regions, inverted_flux=args.inverted_flux)
    except ROW_ERRORS as exc:
        print(f"scan_regions setup or summary publication failed: {exc}", file=sys.stderr)
        return 2
