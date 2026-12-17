"""Read original ESA Parquet ranges from a verified, generation-pinned staging snapshot."""

import base64
from bisect import bisect_left, bisect_right
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
import hashlib
import heapq
import io
import json
import os
import re
import threading

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from scipy.spatial import cKDTree

from tools.backup_upload import PROJECT, release_prefix
from . import AcquisitionProgress, fetch_bulk as bulk, fetch_esa as esa
from .fetch_esa_full import ESA_RECEIPT_ERA
from .mp_context import get_worker_context
from .novelty_store import recorded_utc


PRODUCTS = {
    "EpochPhotometry": "Photometry/EpochPhotometry",
    "GaiaSource": "GaiaSource",
    "GaiaSourceWithRv": "GaiaSourceWithRv",
    "NssTwoBodyOrbit": "Non-single_stars/NssTwoBodyOrbit",
    "RvsTwoBodyOrbit": "Spectroscopy/RvsTwoBodyOrbit",
    "VariClassifierResult": "Variability/VariClassifierResult",
    "VariEclipsingBinary": "Variability/VariEclipsingBinary",
    "VariEpochFlags": "Variability/VariEpochFlags",
    "SpuriousSignal": "SpuriousSignal",
    "AllSourceFlags": "All-source/AllSourceFlags",
    "AllSourcePhotometry": "All-source/AllSourcePhotometry",
    "AllSourceAstrometry": "All-source/AllSourceAstrometry",
    "CommandedScanLaw": "Auxiliary/CommandedScanLaw",
    "GaiaGap": "Auxiliary/GaiaGap",
}
ESA_BULK_LOOKUPS = {"phot": "EpochPhotometry", "source": "GaiaSource", "nss": "NssTwoBodyOrbit",
                    "rvs_orbit": "RvsTwoBodyOrbit",
                    "veb": "VariEclipsingBinary", "spurious_signal": "SpuriousSignal",
                    "all_source_photometry": "AllSourcePhotometry"}
DZA_LOOKUPS = {"af": "EpochPhotometryCcd", "ast": "EpochAstrometry"}
LOOKUPS = {**ESA_BULK_LOOKUPS, **DZA_LOOKUPS}
# ESA partition label columns (string healpix_id), measured on the staged files of every product (t2asa2,
# 2026-12-10): GaiaSource, GaiaSourceWithRv and AllSourceAstrometry carry a string healpix_id.
PARTITION_COLUMNS = {"GaiaSource": "healpix_id", "GaiaSourceWithRv": "healpix_id", "RvsTwoBodyOrbit": "healpix_id",
                     "AllSourceAstrometry": "healpix_id"}
RVS_PERIOD_COLUMNS = frozenset({"solution_id", "period", "period_error"})
MD5_INDEX, SIZE_INDEX = "_MD5SUM.txt", "_data_file_sizes.txt"
MAX_INDEX = 16_000_000
MAX_INDEX_RECEIPT = 16_384
MAX_FILE_RECEIPT = 16_384
MAX_FOOTER = 64 * 1024**2
# Rule 28 provenance (2026-12-08): operational I/O tuning constants (no scientific threshold or criterion).
# PRELOAD_MAX_BYTES: no source found, chosen before seeing DR4 data (checked Apache Arrow CacheOptions
# docs, default range_size_limit=32 MiB; 8 MiB caps per-worker range buffer RAM conservatively).
PRELOAD_MAX_BYTES = 8 * 1024 * 1024
# METADATA_CACHE_SIZE: chosen after seeing DR4 staging inventory (GaiaSource has 2,813 files;
# 4,096 is the smallest power of two above 2,813; no external literature source applicable).
METADATA_CACHE_SIZE = 4096
# SPECULATIVE_FOOTER_THRESHOLD / SPECULATIVE_FOOTER_BYTES: Apache Parquet format docs recommend a
# speculative tail read to fetch footer length and footer in one I/O without fixing a constant;
# 1 MiB / 64 KiB chosen before seeing DR4 data (no fixed source constant found).
SPECULATIVE_FOOTER_THRESHOLD = 1_048_576
SPECULATIVE_FOOTER_BYTES = 65_536
# Process-pool sizing: no source found, chosen before seeing DR4 data (WORKER_THREADS=4 stays
# strictly within requests' default HTTPAdapter pool_maxsize=10, avoiding any custom adapter).
MAX_WORKERS = 8
MIN_PARALLEL_ITEMS = 8
PARALLEL_CHUNK_SIZE = 4
WORKER_THREADS = 4
# technical: per-worker RSS budgets from whole-tree real-data probes on an 8-vCPU 7.7 GiB VM
# (field_50files ~600 MiB/worker, phot_100 ~2,560 MiB/worker); only caps process-pool concurrency
# to avoid OOM kills and cannot change any output row, receipt, or SHA-256.
WORKER_RAM_MIB = 768
PHOT_WORKER_RAM_MIB = 2560
SOURCE_FLAGS = ("phot_variable_flag", "phot_variable_best_class")
GAP_FILE = re.compile(r"data/(GaiaGap)_001\.parquet", re.ASCII)
ERRORS = (OSError, ValueError, TypeError, OverflowError, pa.ArrowException)


class Unavailable(ValueError):
    """Data cannot be proven complete or usable from this snapshot."""


class MissingMetadata(Unavailable):
    """The staged metadata object does not exist."""


class GCS:
    """Use only the cloud VM service account. Never discover local credential files."""

    def __init__(self):
        from google.auth.compute_engine import Credentials
        from google.cloud.storage import Client
        from google.api_core.exceptions import GoogleAPIError, NotFound
        from google.auth.exceptions import GoogleAuthError
        from google.cloud.storage.exceptions import DataCorruption
        from cat1.egress import RequestException

        self.make_client = lambda: Client(project=PROJECT, credentials=Credentials())
        self.client = None
        self._lock = threading.Lock()
        self.errors = GoogleAPIError, GoogleAuthError, RequestException, DataCorruption
        try:
            from google.resumable_media import DataCorruption as LegacyDataCorruption
        except ImportError:
            pass
        else:
            self.errors += (LegacyDataCorruption,)
        self.not_found = NotFound

    def blob(self, path, generation=None):
        bucket, key = path.removeprefix("gs://").split("/", 1)
        if self.client is None:
            with self._lock:
                if self.client is None:
                    self.client = self.make_client()
        return self.client.bucket(bucket).blob(key, generation=int(generation) if generation else None)

    def small(self, path, limit):
        return self.small_verified(path, limit)[0]

    def small_verified(self, path, limit):
        found = False
        try:
            blob = self.blob(path)
            blob.reload(timeout=30, retry=None)
            found = True
            if not 0 <= blob.size <= limit or blob.content_encoding not in (None, "identity"):
                raise Unavailable(f"Invalid staged metadata object: {path}")
            raw = self.blob(path, blob.generation).download_as_bytes(
                if_generation_match=int(blob.generation), raw_download=True, timeout=30, retry=None)
            if len(raw) != blob.size:
                raise Unavailable(f"Staged object size mismatch: {path}#{blob.generation}")
            md5_hex = hashlib.md5(raw).hexdigest()
            if blob.md5_hash is not None and base64.b64encode(bytes.fromhex(md5_hex)).decode() != blob.md5_hash:
                raise Unavailable(f"Staged object MD5 mismatch: {path}#{blob.generation}")
            return raw, Verified(path, str(blob.generation), md5_hex, len(raw))
        except self.not_found as exc:
            if found:
                raise Unavailable(f"Staged metadata generation disappeared: {path}#{blob.generation}") from exc
            raise MissingMetadata(f"No staged metadata: {path}") from exc
        except self.errors as exc:
            raise Unavailable(f"Could not read staged metadata: {path}: {exc}") from exc

    def stat(self, path, generation):
        try:
            blob = self.blob(path, generation)
            blob.reload(if_generation_match=int(generation), timeout=30)
        except self.errors as exc:
            raise Unavailable(f"Could not verify staged object: {path}#{generation}: {exc}") from exc
        return str(blob.generation), blob.size, blob.md5_hash, blob.content_encoding, blob.crc32c

    def read(self, path, generation, offset, length):
        try:
            return self.blob(path, generation).download_as_bytes(
                start=offset, end=offset + length - 1, raw_download=True,
                if_generation_match=int(generation), checksum=None, timeout=60)
        except self.errors as exc:
            raise Unavailable(f"Could not read staged range: {path}#{generation}: {exc}") from exc


@dataclass(frozen=True)
class Index:
    root: str
    regions: dict


@dataclass(frozen=True)
class Verified:
    path: str
    generation: str
    md5: str
    size: int

    def provenance(self):
        return dict(path=self.path, generation=self.generation, md5=self.md5)


class Ranges(io.RawIOBase):
    def __init__(self, store, file):
        self.store, self.file = store, file
        self.offset = 0
        self.saved = {}
        self.prefetched = []
        self.remember = False

    def clear_buffers(self):
        self.saved.clear()
        self.prefetched.clear()

    def preload(self, metadata, number, names):
        rg = metadata.row_group(number)
        if names is None:
            indices = range(rg.num_columns)
        else:
            wanted = set(names)
            indices = [i for i in range(metadata.num_columns) if metadata.schema.column(i).path in wanted]
        spans = []
        for i in indices:
            col = rg.column(i)
            start = col.dictionary_page_offset if col.dictionary_page_offset else col.data_page_offset
            size = col.total_compressed_size
            if size <= 0:
                continue
            end = start + size
            if not (0 <= start < end <= self.file.size):
                raise Unavailable(f"Incorrect range bounds for {self.file.path}#{self.file.generation}")
            if (start, size) not in self.saved and not any(ps <= start and end <= pe for ps, pe, _ in self.prefetched):
                spans.append((start, end))
        if len(spans) <= 1:
            return
        spans.sort()
        merged = [spans[0]]
        for start, end in spans[1:]:
            prev_s, prev_e = merged[-1]
            if start <= prev_e and max(end, prev_e) - prev_s <= PRELOAD_MAX_BYTES:
                if end > prev_e:
                    merged[-1] = (prev_s, end)
            else:
                merged.append((start, end))
        for start, end in merged:
            data = self.store.read(self.file.path, self.file.generation, start, end - start)
            if len(data) != end - start:
                raise Unavailable(f"Incorrect range size for {self.file.path}#{self.file.generation}")
            self.prefetched.append((start, end, data))

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.offset

    def seek(self, offset, whence=io.SEEK_SET):
        position = (0, self.offset, self.file.size)[whence] + offset
        if not 0 <= position <= self.file.size:
            raise Unavailable(f"Parquet seek outside {self.file.path}")
        self.offset = position
        return position

    def read(self, size=-1):
        if size < 0:
            raise Unavailable("Unbounded staged Parquet read")
        size = min(size, self.file.size - self.offset)
        if size == 0:
            return b""
        key = self.offset, size
        result = self.saved.get(key)
        if result is None:
            end = self.offset + size
            for start, stop, buf in self.prefetched:
                if start <= self.offset and end <= stop:
                    result = buf[self.offset - start:end - start]
                    break
        if result is None:
            result = self.store.read(self.file.path, self.file.generation, self.offset, size)
        if len(result) != size:
            raise Unavailable(f"Incorrect range size for {self.file.path}#{self.file.generation}")
        if self.remember:
            self.saved[key] = result
        self.offset += size
        return result


@dataclass
class Answer:
    rows: list
    files: tuple = ()
    error: str | None = None
    schema: pa.Schema | None = None


def bounds(region):
    shift = 35 + 2 * (13 - len(region))
    start = (int(region[0], 16) * 4**(len(region) - 1) + int(region[1:] or "0", 4)) << shift
    return start, start + (1 << shift)


def top_column(metadata, name):
    columns = [i for i in range(metadata.num_columns) if metadata.schema.column(i).path == name]
    if len(columns) != 1:
        raise Unavailable(f"Staged {name} must be a unique top-level Parquet column")
    return columns[0]


def min_max(group, column):
    stats = group.column(column).statistics
    if stats is not None and stats.has_min_max and stats.min <= stats.max:
        return stats.min, stats.max
    return None


def overlaps(intervals, low, high):
    """Whether a closed range intersects any half-open interval."""
    return any(a <= high and low < b for a, b in intervals)


def cone_bounds(ra, dec):
    """Conservative RA half-widths in degrees, including wrap and pole-touching cones."""
    radius = esa.FIELD_RADIUS_DEG + 1e-10  # Keep roundoff at a boundary for the exact geometry test.
    with np.errstate(divide="ignore", invalid="ignore"):
        half = np.rad2deg(np.arcsin(np.clip(np.sin(np.deg2rad(radius)) / np.cos(np.deg2rad(dec)), 0, 1)))
    return ra % 360, dec, np.where(np.abs(dec) + radius >= 90, 180, half), radius


def cone_overlap(group, ra_column, dec_column, cones):
    ra, dec, half, radius = cones
    dec_bounds = min_max(group, dec_column)
    if dec_bounds is None or not -90 <= dec_bounds[0] <= dec_bounds[1] <= 90:
        return True
    possible = (dec + radius >= dec_bounds[0]) & (dec - radius <= dec_bounds[1])
    if not possible.any():
        return False
    ra_bounds = min_max(group, ra_column)
    if ra_bounds is None or not 0 <= ra_bounds[0] <= ra_bounds[1] <= 360:
        return True
    low, high = ra_bounds
    middle = (low + high) / 2
    distance = np.abs((ra[possible] - middle + 180) % 360 - 180)
    return np.any(distance <= half[possible] + (high - low) / 2)


def groups(metadata, ids, intervals=None):
    ids = sorted(ids) if ids is not None else None
    column = top_column(metadata, "source_id")
    for number in range(metadata.num_row_groups):
        rg = metadata.row_group(number)
        if not rg.num_rows:
            continue
        if ids is None and intervals is None:
            yield number, ids
            continue
        limits = min_max(rg, column)
        if limits is None:
            yield number, ids
            continue
        low, high = (esa.check_id(value, "source_id") for value in limits)
        if intervals is not None and not overlaps(intervals, low, high):
            continue
        if ids is None:
            yield number, ids
        else:
            lo, hi = bisect_left(ids, low), bisect_right(ids, high)
            if lo < hi:
                yield number, ids[lo:hi]


def check_schema(schema, names, product=None):
    if product == "RvsTwoBodyOrbit" and len(set(schema.names)) != len(schema.names):
        raise Unavailable("Duplicate staged RvsTwoBodyOrbit columns")
    if schema.names.count("source_id") != 1 or schema.field("source_id").type != esa.I:
        raise Unavailable("Staged source_id must be int64")
    required = set(names) if names is not None else set(schema.names)
    rvs_period = product == "RvsTwoBodyOrbit" and (
        names is None or bool(required & {"period", "period_error"}))
    if rvs_period:
        # A period projection requires the full supported period schema, even for a partial read.
        required.update(RVS_PERIOD_COLUMNS)
    if missing := required - set(schema.names):
        raise Unavailable(f"Missing staged columns: {sorted(missing)}")
    for field in schema:
        dtype = field.type
        if (field.name == PARTITION_COLUMNS.get(product)
                and (pa.types.is_string(dtype) or pa.types.is_large_string(dtype))):
            continue  # ESA partition label, not a Gaia identifier projected into the output.
        while pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_fixed_size_list(dtype):
            dtype = dtype.value_type
        if esa.is_id(field.name) and dtype != esa.I:
            raise Unavailable(f"Staged {field.name} must be int64")
    if rvs_period:
        # Match the existing RVS projection exactly. Do not infer aliases from arbitrary columns.
        if schema.field("solution_id").type != esa.I:
            raise Unavailable("Staged RvsTwoBodyOrbit solution_id must be scalar int64")
        for name in ("period", "period_error"):
            field = schema.field(name)
            if field.type not in (pa.float32(), pa.float64()):
                raise Unavailable(f"Staged RvsTwoBodyOrbit {name} must be floating point")
            unit = (field.metadata or {}).get(b"unit")
            if unit is not None and not esa.unit_matches(unit.decode("ascii"), "days"):
                raise Unavailable(f"Staged RvsTwoBodyOrbit {name} is not in days")


def rows_for(job, raw):
    schema = esa.SCHEMAS[job.product]
    names = (raw[0].keys() if raw else ())
    if job.product in esa.CROSSMATCH:
        expected = set(names)
        if any(row.keys() != expected for row in raw):
            raise Unavailable(f"Inconsistent staged columns for {job.product}")
        if job.product == "rvs_orbit" and any(row.get("solution_id") is None for row in raw):
            raise Unavailable("Missing staged RvsTwoBodyOrbit solution_id")
    else:
        names = [name for name in schema.names if name != "target_source_id"]
    # Keep the partition out of both the ID checks and row_json, whatever its valid storage type.
    partition = PARTITION_COLUMNS.get(LOOKUPS.get(job.product))
    names = [name for name in names if name != partition]
    cleaned = [{name: esa.finite_or_null(row[name]) for name in names} for row in raw]
    if not cleaned:
        return []
    _, rows, _ = esa.project(job, dict.fromkeys(names, {}), cleaned)
    identity = "transit_id" if job.product in esa.DATA_PRODUCTS else "source_id"
    if job.product not in esa.CROSSMATCH and len({row[identity] for row in rows}) != len(rows):
        raise Unavailable(f"Duplicate {identity} in bucket {job.product} answer")
    return sorted(rows, key=lambda row: (row[identity], esa.json_text(row)))


class Archive:
    def __init__(self, store, prefix, workers=8, *, dza_prefix=None, dza_plan_prefix=None):
        self.store, self.prefix, self.workers = store, release_prefix(prefix), workers
        self.dza_prefix = release_prefix(dza_prefix) if dza_prefix else None
        self.dza_plan_prefix = release_prefix(dza_plan_prefix) if dza_plan_prefix else self.dza_prefix
        self.indexes = {}
        self.verified = {}
        self._dza_reader = None
        self.metadata = lru_cache(maxsize=METADATA_CACHE_SIZE)(self._metadata)

    def dza_reader(self):
        if self.dza_prefix is None:
            raise Unavailable("No DZA stage-2 bucket prefix is configured")
        if self._dza_reader is None:
            from . import dza_stage2

            self._dza_reader = dza_stage2.Reader(
                self.store, self.dza_prefix, plan_prefix=self.dza_plan_prefix, workers=self.workers
            )
        return self._dza_reader

    def index(self, product):
        if product not in self.indexes:
            try:
                self.indexes[product] = self._index(product)
            except ERRORS as exc:
                self.indexes[product] = str(exc)
        result = self.indexes[product]
        if isinstance(result, str):
            raise Unavailable(result)
        return result

    def _index(self, product):
        product_root = f"{self.prefix}/{PRODUCTS[product] if product == 'AllSourceFlags' else product}"
        root = f"{product_root}/_index"
        base = f"{bulk.ROOT}gdr4/{PRODUCTS[product]}/"
        try:
            body = self.store.small(f"{root}/index_receipt.json", MAX_INDEX_RECEIPT)
        except MissingMetadata:
            if product != "AllSourceFlags":
                raise
            # a084f40 stages under the product basename, but receipts use the full ESA path.
            product_root = f"{self.prefix}/{product}"
            root = f"{product_root}/_index"
            body = self.store.small(f"{root}/index_receipt.json", MAX_INDEX_RECEIPT)
        receipt = json.loads(body)
        if not isinstance(receipt, dict) or set(receipt) != {MD5_INDEX, SIZE_INDEX}:
            raise Unavailable(f"Invalid index receipt for {product}")
        bodies = {}
        cutoff = datetime.now(timezone.utc)
        for name, entry in receipt.items():
            body = self.store.small(f"{root}/{name}", MAX_INDEX)
            expected = dict(url=base + name, bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
            if not isinstance(entry, dict) or any(
                    type(entry.get(key)) is not type(value) or entry[key] != value
                    for key, value in expected.items()):
                raise Unavailable(f"Index receipt does not match {product}/{name}")
            try:
                recorded_utc(entry.get("retrieved_utc"), not_before=ESA_RECEIPT_ERA, not_after=cutoff)
            except ValueError as exc:
                raise Unavailable(f"Invalid index receipt UTC retrieval time for {product}/{name}") from exc
            bodies[name] = body.decode("ascii")
        digests, seen, regions = {}, set(), defaultdict(list)

        def lines(name):
            return (line for line in bodies[name].splitlines() if line.strip())

        for line in lines(MD5_INDEX):
            md5, path = line.split(maxsplit=1)
            path = path.strip().removeprefix("*").removeprefix("./")
            if path in digests or not re.fullmatch(r"[a-fA-F0-9]{32}", md5):
                raise Unavailable(f"Invalid checksum index entry for {product}: {line}")
            digests[path] = md5.lower()
        for line in lines(SIZE_INDEX):
            path, size = line.split("\t")
            path = path.removeprefix("./")
            if product == "CommandedScanLaw":
                from .scan_law import FILE_PATH

                match = FILE_PATH.fullmatch(path)
            elif product == "GaiaGap":
                match = GAP_FILE.fullmatch(path)
            else:
                match = bulk.FILE_PATH.fullmatch(path)
                if match and match[1][0] not in "0123456789AB":
                    match = None
            if (not match or path not in digests or path in seen
                    or not size.isdecimal() or int(size) < 12):
                raise Unavailable(f"Invalid size index entry for {product}: {line}")
            seen.add(path)
            regions[match[1]].append(bulk.BulkFile(path, int(size), digests[path]))
        if not regions or seen != digests.keys():
            raise Unavailable(f"Staged indexes disagree for {product}")
        return Index(product_root,
                     {key: sorted(files, key=lambda f: f.path) for key, files in sorted(regions.items())})

    def verify(self, product, file):
        path = f"{self.index(product).root}/{file.path}"
        if path not in self.verified:
            base = f"{bulk.ROOT}gdr4/{PRODUCTS[product]}/"
            record = json.loads(self.store.small(path + ".json", MAX_FILE_RECEIPT))
            expected = dict(version=1, status="VERIFIED", md5_verified=True, path=file.path,
                            url=base + file.path, bytes=file.size, md5=file.md5)
            generation = record.get("generation") if isinstance(record, dict) else None
            if (not isinstance(record, dict)
                    or any(type(record.get(k)) is not type(v) or record[k] != v for k, v in expected.items())
                    or not isinstance(generation, str) or not re.fullmatch(r"[1-9][0-9]*", generation)
                    or not re.fullmatch(r"[a-f0-9]{64}", str(record.get("sha256")))
                    or type(record.get("adopted", False)) is not bool):
                raise Unavailable(f"Invalid staged receipt: {path}")
            try:
                recorded_utc(record.get("retrieved_utc"), not_before=ESA_RECEIPT_ERA,
                             not_after=datetime.now(timezone.utc))
            except ValueError as exc:
                raise Unavailable(f"Invalid staged receipt UTC retrieval time: {path}") from exc
            gen, size, md5, encoding, crc32c = self.store.stat(path, generation)
            verified_composite = (record.get("adopted") and md5 is None and isinstance(crc32c, str)
                                  and re.fullmatch(r"[A-Za-z0-9+/]{5}[AQgw]==", crc32c)
                                  and record.get("crc32c") == crc32c)
            if (gen != generation or size != file.size or not (md5 == file.content_md5 or verified_composite)
                    or encoding not in (None, "identity")):
                raise Unavailable(f"Staged object does not match receipt: {path}#{generation}")
            self.verified[path] = Verified(path, generation, file.md5, file.size)
        return self.verified[path]

    def _metadata(self, file):
        reader = Ranges(self.store, file)
        tail_len = min(file.size, SPECULATIVE_FOOTER_BYTES) if file.size > SPECULATIVE_FOOTER_THRESHOLD else 8
        reader.seek(-tail_len, io.SEEK_END)
        tail = reader.read(tail_len)
        trailer = tail[-8:]
        size = int.from_bytes(trailer[:4], "little")
        if trailer[4:] != b"PAR1" or not 0 < size <= min(MAX_FOOTER, file.size - 12):
            raise Unavailable(f"Invalid Parquet footer: {file.path}")
        if size + 8 <= tail_len:
            footer = tail[tail_len - 8 - size:tail_len - 8]
        else:
            missing = size + 8 - tail_len
            reader.seek(-8 - size, io.SEEK_END)
            footer = reader.read(missing) + tail[:-8]
        return pq.read_metadata(pa.BufferReader(b"PAR1" + footer + trailer))

    def batches(self, product, file, names, ids=None, *, required=None, intervals=None):
        metadata = self.metadata(file)
        check_schema(metadata.schema.to_arrow_schema(), names if required is None else required, product)
        ranges = Ranges(self.store, file)
        with pq.ParquetFile(pa.PythonFile(ranges), metadata=metadata,
                            pre_buffer=False, page_checksum_verification=True) as parquet:
            for number, possible in groups(metadata, ids, intervals):
                values = None
                if possible is not None:
                    values = pa.array(possible, type=esa.I)
                    ranges.remember = True
                    found = pc.is_in(parquet.read_row_group(number, columns=["source_id"],
                                                            use_threads=False)["source_id"], value_set=values)
                    ranges.remember = False
                    if not pc.any(found).as_py():
                        ranges.clear_buffers()
                        continue
                ranges.preload(metadata, number, names)
                table = parquet.read_row_group(number, columns=names, use_threads=False)
                ranges.clear_buffers()
                yield table if values is None else table.filter(found)

    def raw(self, product, ids, names, touched, *, required=None):
        """Strict join lookup. An incomplete indexed region cannot establish even a negative match."""
        regions = self.index(product).regions
        by_region = defaultdict(list)
        for sid in sorted(set(ids)):
            region = bulk.longest_region(sid, regions)
            if region is None:
                raise Unavailable(f"No indexed {product} region for {sid}")
            by_region[region].append(sid)
        for region, selected in by_region.items():
            for entry in regions[region]:
                file = self.verify(product, entry)
                touched.add(file)
                yield from self.batches(product, file, names, selected, required=required)

    def points(self, jobs):
        if not jobs:
            return []
        product = jobs[0].product
        if product in DZA_LOOKUPS:
            if self.dza_prefix is None:
                from .esa_gaps import unregistered_reason

                return [Answer([], error=unregistered_reason(product)) for _ in jobs]
            return self.dza_reader().read_points(jobs)
        dataset = LOOKUPS[product]
        try:
            regions = self.index(dataset).regions
        except ERRORS as exc:
            return [Answer([], error=str(exc)) for _ in jobs]
        names = None if product in esa.CROSSMATCH else esa.SCHEMAS[product].names
        required = set(esa.SCHEMAS[product].names) - {"row_json"}
        if product in esa.CROSSMATCH and product != "nss":
            required.remove("solution_type")
        by_region = defaultdict(list)
        for job in jobs:
            by_region[bulk.longest_region(job.source_id, regions)].append(job)

        items = list(by_region.items())
        results = {}

        def record(result):
            for job, answer in result:
                results[job] = answer
                progress.complete(failed=bool(answer.error))

        with AcquisitionProgress(f"{product}/points", len(jobs), enabled=len(jobs) > 1) as progress:
            n_chunks = (len(items) + PARALLEL_CHUNK_SIZE - 1) // PARALLEL_CHUNK_SIZE
            ram_per_worker = PHOT_WORKER_RAM_MIB if dataset == "EpochPhotometry" else WORKER_RAM_MIB
            procs = _pool_workers(self.workers, n_chunks, ram_per_worker)
            if type(self.store) is GCS and len(items) >= MIN_PARALLEL_ITEMS and procs > 1:
                initargs = (self.prefix, dataset, self.index(dataset), names, required)
                try:
                    for result in _parallel_map(items, _init_points_worker, initargs, _run_points_chunk,
                                                max_workers=procs):
                        record(result)
                except (*ERRORS, BrokenProcessPool) as exc:
                    for job in jobs:
                        if job not in results:
                            results[job] = Answer([], error=str(exc))
                            progress.complete(failed=True)
            else:
                with ThreadPoolExecutor(max_workers=self.workers) as pool:
                    for result in pool.map(lambda item: _read_region(self, dataset, names, required, item), items):
                        record(result)
        return [results[job] for job in jobs]

    def gaps(self):
        """Return PHOTO rows from the one complete GaiaGap file, retaining OBMT units."""
        try:
            regions = self.index("GaiaGap").regions
            [entry] = regions.get("GaiaGap", ())
            file = self.verify("GaiaGap", entry)
            with pa.PythonFile(Ranges(self.store, file)) as stream:
                table = pq.read_table(stream, pre_buffer=False, page_checksum_verification=True)
            if set(esa.GAP_COLUMNS) - set(table.schema.names) or table.schema.field("processing_module").type != esa.S:
                raise Unavailable("Invalid staged GaiaGap schema")
            photo = table.filter(pc.equal(table["processing_module"], "PHOTO"))
            return Answer(photo.to_pylist(), (file,), schema=photo.schema)
        except ERRORS as exc:
            return Answer([], error=f"GaiaGap bulk input unavailable: {exc}")

    def scan(self, dataset, columns, touched, intervals=None, *, report_progress=False):
        selected = []
        for region, entries in self.index(dataset).regions.items():
            lo, hi = bounds(region)
            if intervals is None or overlaps(intervals, lo, hi - 1):
                selected.extend(entries)
        # Some consumers use stdout as a data interface, so logging is opt-in.
        with AcquisitionProgress(f"{dataset}/scan-files", len(selected), enabled=report_progress) as progress:
            for entry in selected:
                file = self.verify(dataset, entry)
                touched.add(file)
                yield from self.batches(dataset, file, columns, intervals=intervals)
                progress.complete()

    def fields(self, jobs):
        """Scan the complete coordinate snapshot once, without assuming sky and ID cells coincide."""
        active = [job for job in jobs if job.coordinates is not None]
        if not active:
            return [Answer([], error=job.unavailable or "Missing field coordinates") for job in jobs]
        touched, result = set(), defaultdict(list)
        columns = [name for name in esa.SCHEMAS["field"].names if name != "target_source_id"]
        error = None
        try:
            target_ra, target_dec = np.asarray([job.coordinates for job in active], dtype=float).T
            if not (((target_ra >= 0) & (target_ra <= 360)).all() and (np.abs(target_dec) <= 90).all()):
                raise Unavailable("Invalid Gaia field coordinates")
            geom = _field_geometry(target_ra, target_dec)
            inventory = [entry for entries in self.index("GaiaSource").regions.values() for entry in entries]
            with AcquisitionProgress("field/scan-files", len(inventory)) as progress:
                n_chunks = (len(inventory) + PARALLEL_CHUNK_SIZE - 1) // PARALLEL_CHUNK_SIZE
                procs = _pool_workers(self.workers, n_chunks, WORKER_RAM_MIB)
                if type(self.store) is GCS and len(inventory) >= MIN_PARALLEL_ITEMS and procs > 1:
                    initargs = (self.prefix, self.index("GaiaSource"), target_ra, target_dec, columns)
                    scanned = _parallel_map(inventory, _init_fields_worker, initargs, _run_fields_chunk,
                                            max_workers=procs)
                else:
                    scanned = (_scan_field_file(self, entry, columns, geom) for entry in inventory)
                for file, local_hits, item_error in scanned:
                    if file is not None:
                        touched.add(file)
                    if item_error is not None:
                        raise _rebuild_error(*item_error)
                    for target, row in local_hits:
                        result[active[target]].append(row)
                    progress.complete()
        except (*ERRORS, BrokenProcessPool) as exc:
            error = str(exc)
        files = ordered(touched)
        output = []
        for job in jobs:
            try:
                reason = error or (job.unavailable if job.coordinates is None else None)
                rows = rows_for(job, result[job]) if reason is None else []
                if len(rows) > esa.MAXREC:
                    raise Unavailable("Bucket cone exceeds the TAP MAXREC contract")
                output.append(Answer(rows, files, reason))
            except ERRORS as exc:
                output.append(Answer([], files, str(exc)))
        return output

    def pools(self, jobs):
        positive = jobs[0].product == "control_positive_pool"
        if any(job.pool is None for job in jobs):
            return [Answer([], error="No matching local pool specification") for _ in jobs]
        right = "VariEclipsingBinary" if positive else "AllSourceFlags"
        rhs = ("source_id", *esa.CONTROL_EPHEMERIS) if positive else (
            "source_id", *SOURCE_FLAGS, "has_epoch_photometry")
        lhs = ("source_id", "phot_g_mean_mag", "random_index") + (() if positive else SOURCE_FLAGS)
        heaps, touched = [[] for _ in jobs], set()
        intervals = None if any(job.pool[2] is None for job in jobs) else [
            job.pool[2:4] for job in jobs]
        order = 0
        try:
            self.index(right)
            self.index("GaiaSource")
            for batch in self.scan(right, rhs, touched, intervals, report_progress=True):
                batch = batch.filter(eligible(batch, positive))
                if intervals is not None:
                    mask = pa.array(np.zeros(batch.num_rows, dtype=bool))
                    for low, high in intervals:
                        mask = pc.or_(mask, pc.and_(pc.greater_equal(batch["source_id"], low),
                                                  pc.less(batch["source_id"], high)))
                    batch = batch.filter(mask)
                selected = {row["source_id"]: row for row in batch.to_pylist()}
                if len(selected) != batch.num_rows or any(not sid or sid < 0 for sid in selected):
                    raise Unavailable(f"Missing or duplicate {right} source_id")
                for source in self.raw("GaiaSource", selected, lhs, touched):
                    if not positive:
                        source = source.filter(non_variable(source))
                    for i, job in enumerate(jobs):
                        lower, upper, low, high, top = job.pool
                        mag, sid = source["phot_g_mean_mag"], source["source_id"]
                        mask = pc.is_finite(mag)
                        for column, bound, predicate in ((mag, lower, pc.greater_equal), (mag, upper, pc.less),
                                                         (sid, low, pc.greater_equal), (sid, high, pc.less)):
                            if bound is not None:
                                mask = pc.and_kleene(mask, predicate(column, bound))
                        candidates = source.filter(mask)
                        if not pa.types.is_integer(candidates.schema.field("random_index").type):
                            raise Unavailable("GaiaSource random_index must be integer")
                        index = candidates["random_index"]
                        if index.null_count:
                            raise Unavailable("TAP pool ordering with null random_index is not established")
                        # Rank at most TOP+1 from this batch before materializing rows.
                        ranks = pc.select_k_unstable(candidates, min(top + 1, candidates.num_rows),
                                                     sort_keys=[("random_index", "ascending")])
                        for row in candidates.take(ranks).to_pylist():
                            key, rank = row["source_id"], row["random_index"]
                            kept = {name: row[name] for name in ("source_id", "phot_g_mean_mag")}
                            if positive:
                                kept.update({name: selected[key][name] for name in esa.CONTROL_EPHEMERIS})
                            order += 1
                            item = (-rank, order, kept)
                            if len(heaps[i]) < top + 1:
                                heapq.heappush(heaps[i], item)
                            else:
                                heapq.heappushpop(heaps[i], item)
        except ERRORS as exc:
            return [Answer([], ordered(touched), str(exc)) for _ in jobs]
        files = ordered(touched)
        output = []
        for job, heap in zip(jobs, heaps, strict=True):
            top = job.pool[-1]
            ranked = sorted(heap, reverse=True)
            if len(ranked) > top and ranked[top - 1][0] == ranked[top][0]:
                output.append(Answer([], files, "TAP TOP boundary has a random_index tie"))
            else:
                try:
                    output.append(Answer(rows_for(job, [row for _, _, row in ranked[:top]]), files))
                except ERRORS as exc:
                    output.append(Answer([], files, str(exc)))
        return output


def ordered(files):
    return tuple(sorted(files, key=lambda file: file.path))


def vectors(ra, dec):
    lon, lat = np.deg2rad(ra), np.deg2rad(dec)
    c = np.where(np.abs(dec) == 90, 0, np.cos(lat))
    return np.column_stack((c * np.cos(lon), c * np.sin(lon), np.sin(lat)))


def non_variable(table):
    return pc.and_kleene(pc.equal(table[SOURCE_FLAGS[0]], "NON_VARIABLE"),
                          pc.is_null(table[SOURCE_FLAGS[1]]))


def eligible(table, positive):
    if not positive:
        flag = table["has_epoch_photometry"]
        return pc.and_kleene(non_variable(table), pc.equal(flag, True if flag.type == pa.bool_() else "true"))
    ref, frequency, phase, width = (table[name] for name in esa.CONTROL_EPHEMERIS)
    mask = pc.and_kleene(pc.is_finite(ref), pc.is_finite(phase))
    for cut in (pc.is_finite(frequency), pc.greater(frequency, 0), pc.greater(width, 0), pc.less(width, 1)):
        mask = pc.and_kleene(mask, cut)
    return mask


def _read_region(arch, dataset, names, required, item):
    region, planned = item
    touched, rows = set(), defaultdict(list)
    try:
        if region is None:
            raise Unavailable(f"No indexed {dataset} region")
        for batch in arch.raw(dataset, [job.source_id for job in planned], names, touched, required=required):
            for row in batch.to_pylist():
                rows[row["source_id"]].append(row)
    except ERRORS as exc:
        return [(job, Answer([], ordered(touched), str(exc))) for job in planned]
    output = []
    files = ordered(touched)
    for job in planned:
        try:
            answer = Answer(rows_for(job, rows[job.source_id]), files)
        except ERRORS as exc:
            answer = Answer([], files, str(exc))
        output.append((job, answer))
    return output


def _field_geometry(target_ra, target_dec):
    radius = np.deg2rad(esa.FIELD_RADIUS_DEG)
    chord = 2 * np.sin(radius / 2) + 1e-15
    centers = vectors(target_ra, target_dec)
    return radius, chord, centers, cKDTree(centers), cone_bounds(target_ra, target_dec)


def _rebuild_error(exc_type, message):
    if isinstance(exc_type, type) and issubclass(exc_type, ERRORS):
        try:
            return exc_type(message)
        except TypeError:
            pass
    return Unavailable(message)


def _scan_field_file(arch, entry, columns, geom):
    radius, chord, centers, tree, cones = geom
    file = None
    try:
        file = arch.verify("GaiaSource", entry)
        metadata = arch.metadata(file)
        check_schema(metadata.schema.to_arrow_schema(), columns, "GaiaSource")
        ra_column, dec_column = (top_column(metadata, name) for name in ("ra", "dec"))
        ranges = Ranges(arch.store, file)
        local_hits = []
        with pq.ParquetFile(pa.PythonFile(ranges), metadata=metadata,
                            pre_buffer=False, page_checksum_verification=True) as parquet:
            for number, _ in groups(metadata, None):
                if not cone_overlap(metadata.row_group(number), ra_column, dec_column, cones):
                    continue
                ranges.remember = True
                ranges.preload(metadata, number, ("ra", "dec"))
                coords = parquet.read_row_group(number, columns=["ra", "dec"], use_threads=False)
                ranges.remember = False
                ra, dec = (coords[name].to_numpy() for name in ("ra", "dec"))
                valid = np.flatnonzero(np.isfinite(ra) & np.isfinite(dec))
                xyz = vectors(ra[valid], dec[valid])
                distance, _ = tree.query(xyz, distance_upper_bound=chord)
                nearby = np.flatnonzero(np.isfinite(distance))
                nearest = tree.query_ball_point(xyz[nearby], chord)
                hits = []
                for index, choices in zip(nearby, nearest, strict=True):
                    for target in choices:
                        center = centers[target]
                        angle = np.arctan2(np.linalg.norm(np.cross(xyz[index], center)),
                                           xyz[index] @ center)
                        if angle <= radius:
                            hits.append((int(valid[index]), target))
                if hits:
                    ranges.preload(metadata, number, columns)
                    table = parquet.read_row_group(number, columns=columns, use_threads=False)
                    for row, (_, target) in zip(table.take([i for i, _ in hits]).to_pylist(), hits,
                                                strict=True):
                        local_hits.append((target, row))
                ranges.clear_buffers()
        return file, local_hits, None
    except ERRORS as exc:
        return file, [], (type(exc), str(exc))


def _available_ram_mib():
    try:
        with open("/proc/meminfo", encoding="ascii") as handle:
            info = {}
            for line in handle:
                parts = line.split()
                if len(parts) >= 2 and parts[0] in ("MemAvailable:", "MemTotal:"):
                    info[parts[0]] = int(parts[1]) // 1024
        return info.get("MemAvailable:", info.get("MemTotal:"))
    except OSError:
        return None


def _pool_workers(requested, n_chunks, per_worker_mib=WORKER_RAM_MIB):
    limit = min(os.cpu_count() or MAX_WORKERS, MAX_WORKERS, max(1, requested), max(1, n_chunks))
    avail = _available_ram_mib()
    if avail is not None and per_worker_mib > 0:
        limit = min(limit, max(1, avail // per_worker_mib))
    return limit


def _mp_context():
    return get_worker_context(preload=["cat1.fetch_bucket"])


def _parallel_map(items, initializer, initargs, runner, *, max_workers=MAX_WORKERS):
    chunks = [items[i:i + PARALLEL_CHUNK_SIZE] for i in range(0, len(items), PARALLEL_CHUNK_SIZE)]
    procs = min(os.cpu_count() or MAX_WORKERS, MAX_WORKERS, max(1, max_workers), len(chunks))
    pool = ProcessPoolExecutor(max_workers=procs, mp_context=_mp_context(),
                               initializer=initializer, initargs=initargs)
    try:
        for batch in pool.map(runner, chunks):
            yield from batch
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


_WORKER_STATE = {}


def _init_points_worker(prefix, dataset, index, names, required):
    arch = Archive(GCS(), prefix, workers=WORKER_THREADS)
    arch.indexes[dataset] = index
    _WORKER_STATE.clear()
    _WORKER_STATE.update(arch=arch, dataset=dataset, names=names, required=required)


def _run_points_chunk(chunk):
    st = _WORKER_STATE
    with ThreadPoolExecutor(max_workers=st["arch"].workers) as pool:
        return list(pool.map(
            lambda item: _read_region(st["arch"], st["dataset"], st["names"], st["required"], item), chunk))


def _init_fields_worker(prefix, index, target_ra, target_dec, columns):
    arch = Archive(GCS(), prefix, workers=WORKER_THREADS)
    arch.indexes["GaiaSource"] = index
    _WORKER_STATE.clear()
    _WORKER_STATE.update(arch=arch, columns=columns, geom=_field_geometry(target_ra, target_dec))


def _run_fields_chunk(entries):
    st = _WORKER_STATE
    with ThreadPoolExecutor(max_workers=st["arch"].workers) as pool:
        return list(pool.map(lambda entry: _scan_field_file(st["arch"], entry, st["columns"], st["geom"]), entries))
