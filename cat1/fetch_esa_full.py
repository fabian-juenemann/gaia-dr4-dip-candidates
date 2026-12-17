"""Stage complete, checksum-verified ESA bulk files, then extract rows for the release roster."""

if __name__ == "__main__":
    # Use the same Product, StagePolicy and ProductFile classes as the egress registry.
    # Running the worker here would define a second set of classes under __main__.
    from cat1.fetch_esa_full import cli

    raise SystemExit(cli())

import argparse
import base64
from bisect import bisect_left
from collections import Counter, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager, nullcontext, suppress
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from enum import Enum
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
from tempfile import TemporaryFile
from threading import Event, Thread
import time
from urllib.parse import quote

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from cat1 import AcquisitionProgress, egress

from cloud.launch import Job, cost_ceiling, estimate_cost, price_note, pricing
from cloud.seed_run import ERROR_PREFIX, OTHER_ERROR, missing_part
from cloud.shards import json_bytes, partition, sha
from tools.backup_upload import BUCKET, CREATE_ONLY, gcloud, storage_command, storage_upload_env
from .fetch_bulk import BASE, CHUNK, FILE_PATH, ROOT, TIMEOUT, BulkFile, longest_region
from .fetch_esa import is_id, retry_after
from . import esa_neighbours, fetch_esa, scan_law


ESA_RECEIPT_ERA = date(2026, 12, 5)
AUXILIARY = {
    "CommandedScanLaw": (scan_law.FILE_PATH, scan_law.N_FILES, (
        "5bfd7fc0f58e47c8228fdff3e1b1e5dccaf2bf242c61806f4af11266bce78809",
        "2c22b2a24f86bedcd54a2ea2c367e4dfd3e27f638a9a334c856cc5c3f36a1389",
    )),
    "GaiaGap": (re.compile(r"data/(GaiaGap)_001\.parquet", re.ASCII), 1, (
        "d170236e4b26c90d4152d2b352600b304a0edcc46c81dafa9258d424c08a142c",
        "a070d6d02d6b3ea9f3157aef9a10593d4d97f7cfffdd9e7178256b044942cbf4",
    )),
}
SSO_INDEX = (re.compile(r"data/bin=([0-9]{2})/SsoObservation_\1_[0-9]{3}\.parquet", re.ASCII), 80, (
    "7892811f7160efb9a4350c0f78ce5d141248064e88dc391193998123d9e01c7f",
    "63d597bfdd3b540de394ae0125a64ca47e0c2d285b481e19d4be4627c4d095fa",
))
DEFAULT_TARGETS = Path("/work/all57k_targets.parquet")


class StagePolicy(Enum):
    ROSTER_OR_COMPLETE = "roster or all regions"
    COMPLETE_THEN_EXTRACT = "all regions, then optional roster extraction"
    COMPLETE_STAGE_ONLY = "all regions, no roster extraction"
    NOT_SUPPORTED = "not staged by this worker"


@dataclass(frozen=True)
class Product:
    path: str
    stage_policy: StagePolicy

    @property
    def name(self):
        return self.path.rsplit("/", 1)[-1]

    @property
    def base(self):
        return f"{ROOT}gdr4/{self.path}/"

    @property
    def staging(self):
        return f"{BUCKET}/v1_release/esa_full_staging/{self.name}"

    @property
    def destination(self):
        return f"{BUCKET}/v1_release/esa_full/{self.name}"

    @property
    def neighbours(self):
        return self.name == "GaiaSource"


# Include products mentioned by the rebuild docs even if another route (or no route) serves them.
# Every new product must opt into a policy. Only supported products become CLI choices.
PRODUCT_RULES = {p.name: p for p in (
    Product("Photometry/EpochPhotometry", StagePolicy.ROSTER_OR_COMPLETE),
    Product("GaiaSource", StagePolicy.COMPLETE_THEN_EXTRACT),
    Product("GaiaSourceWithRv", StagePolicy.ROSTER_OR_COMPLETE),
    Product("Non-single_stars/NssTwoBodyOrbit", StagePolicy.ROSTER_OR_COMPLETE),
    Product("Spectroscopy/RvsTwoBodyOrbit", StagePolicy.COMPLETE_STAGE_ONLY),
    Product("Variability/VariClassifierResult", StagePolicy.ROSTER_OR_COMPLETE),
    Product("Variability/VariEclipsingBinary", StagePolicy.ROSTER_OR_COMPLETE),
    Product("Variability/VariEpochFlags", StagePolicy.ROSTER_OR_COMPLETE),
    Product("SpuriousSignal", StagePolicy.ROSTER_OR_COMPLETE),
    Product("All-source/AllSourceFlags", StagePolicy.COMPLETE_STAGE_ONLY),
    Product("All-source/AllSourcePhotometry", StagePolicy.ROSTER_OR_COMPLETE),
    # Eq. 75 parameters for non-ASA-origin stars (cat1/source_astrometry.py, owner T2NS 2026-12-10). Same policy
    # as GaiaSource: every region, because calibration controls come from any region and 1,776 of the 1,788
    # regions already hold run-list stars (research/t2asa1_report.md), so a roster stage would save almost nothing.
    Product("All-source/AllSourceAstrometry", StagePolicy.COMPLETE_THEN_EXTRACT),
    Product("Auxiliary/CommandedScanLaw", StagePolicy.COMPLETE_STAGE_ONLY),
    Product("Auxiliary/GaiaGap", StagePolicy.COMPLETE_STAGE_ONLY),
    Product("Solar_system/SsoObservation", StagePolicy.COMPLETE_STAGE_ONLY),
    Product("EpochAstrometry", StagePolicy.NOT_SUPPORTED),
    Product("EpochPhotometryCcd", StagePolicy.NOT_SUPPORTED),
    Product("Science_Alerts/ScienceAlerts", StagePolicy.NOT_SUPPORTED),
    # Single official file, staged once with its ESA checksum files (research/dr4extra1_report.md), not by this tool.
    Product("Performance_verification/GaiaExoplanetCandidates", StagePolicy.NOT_SUPPORTED),
    Product("Variability/VariSummary", StagePolicy.NOT_SUPPORTED),
)}
# Unlike the indexed products, the rebuild reads the separately staged, SHA-256-pinned ZIP.
PRODUCT_RULES["EventLog"] = Product("EventLog", StagePolicy.NOT_SUPPORTED)
PRODUCTS = {name: p for name, p in PRODUCT_RULES.items() if p.stage_policy != StagePolicy.NOT_SUPPORTED}
STAGE_ONLY_PRODUCTS = frozenset(name for name, p in PRODUCTS.items()
                                if p.stage_policy == StagePolicy.COMPLETE_STAGE_ONLY)
COMPLETE_STAGE_PRODUCTS = frozenset(name for name, p in PRODUCTS.items()
                                    if p.stage_policy in (StagePolicy.COMPLETE_STAGE_ONLY,
                                                          StagePolicy.COMPLETE_THEN_EXTRACT))
DEFAULT_PRODUCT = PRODUCTS["EpochPhotometry"]
DESTINATION = DEFAULT_PRODUCT.destination
STAGING = DEFAULT_PRODUCT.staging
INDEX_PREFIX = f"{STAGING}/_index"


@dataclass(frozen=True)
class ProductFile(BulkFile):
    product: Product

    @property
    def url(self):
        return self.product.base + self.path


INDEX_RECEIPT = "index_receipt.json"
INDEX_NAMES = ("_MD5SUM.txt", "_data_file_sizes.txt")
INDEX_LIMIT = 16_000_000  # Per index. The official files are currently under 4 MB each.
INT64 = pa.int64()
PROVENANCE = (pa.field("esa_file", pa.string(), nullable=False),
              pa.field("esa_file_md5", pa.string(), nullable=False))
RETRIES = 3
STANDARD_EUR_PER_GB_MONTH = Decimal("0.025")  # Frankfurt planning assumption, per decimal GB.
DEFAULT_POLL_SECONDS = 120
DEFAULT_MAX_RUN_SECONDS = 34_800  # Leave ten minutes before the launcher timeout for a 600m VM.


class IntegrityError(ValueError):
    pass


class StreamFailed(IntegrityError):
    """The transfer command failed, rather than a completed transfer failing verification."""


class TransferFailed(ValueError):
    pass


class ByteMismatch(IntegrityError):
    pass


def check_stop(stop):
    if stop.is_set():
        raise TransferFailed("Job interrupted")


class FollowDeadline:
    def __init__(self, stop, deadline):
        self.stop, self.deadline = stop, deadline

    def remaining(self):
        return max(0, self.deadline - time.monotonic())

    def is_set(self):
        if not self.remaining():
            self.stop.set()
        return self.stop.is_set()

    def wait(self, seconds):
        return self.stop.wait(min(seconds, self.remaining())) or self.is_set()


def new_session(purpose="bulk_complete_file", **kwargs):
    return egress.Session(purpose, **kwargs)


@contextmanager
def whole_response(session, url):
    with session.get(url, stream=True, timeout=TIMEOUT, allow_redirects=False,
                     headers={"Accept-Encoding": "identity"}) as response:
        response.raise_for_status()
        if (response.status_code != 200 or "Content-Range" in response.headers
                or response.headers.get("Content-Encoding", "identity").lower() != "identity"):
            raise IntegrityError(f"Expected whole identity HTTP 200 response, got {response.status_code}")
        yield response


def path_key(path):
    return path.removeprefix("*").removeprefix("./")


def index_pin(product):
    return SSO_INDEX if product == PRODUCTS["SsoObservation"] else AUXILIARY.get(product.name)


def parse_indexes(bodies, product=DEFAULT_PRODUCT):
    pin = index_pin(product)
    pattern = pin[0] if pin else FILE_PATH
    if pin and tuple(hashlib.sha256(bodies[name]).hexdigest() for name in INDEX_NAMES) != pin[2]:
        raise IntegrityError(f"ESA {product.name} indexes differ from the pinned release")
    md5s = {}
    for line in bodies[INDEX_NAMES[0]].decode("ascii").splitlines():
        if not line.strip():
            continue
        digest, raw = line.split(maxsplit=1)
        path = path_key(raw)
        if not pattern.fullmatch(path) or not re.fullmatch(r"[a-fA-F0-9]{32}", digest) or path in md5s:
            raise IntegrityError(f"Invalid or duplicate ESA checksum entry: {line!r}")
        md5s[path] = digest.lower()

    regions, seen = defaultdict(list), set()
    for line in bodies[INDEX_NAMES[1]].decode("ascii").splitlines():
        if not line.strip():
            continue
        raw, size = line.split("\t")
        path = path_key(raw)
        match = pattern.fullmatch(path)
        if (not match or not size.isdecimal() or int(size) < 12
                or path in seen or path not in md5s):
            raise IntegrityError(f"Invalid, duplicate or unchecksummed ESA file entry: {line!r}")
        seen.add(path)
        regions[match[1]].append(ProductFile(path, int(size), md5s[path], product))
    if not seen or seen != md5s.keys():
        raise IntegrityError("ESA size and checksum indexes must cover the same nonempty file set")
    if pin and (len(seen) != pin[1] or product.name in AUXILIARY and len(seen) != len(regions)):
        raise IntegrityError(f"Unexpected ESA {product.name} partition count")
    return {region: sorted(files, key=lambda file: file.path) for region, files in regions.items()}


def write_json(path, record):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_bytes(json_bytes(record))
    temporary.replace(path)


def retry_transfer(transfer, stop):
    for attempt in range(1, RETRIES + 2):
        check_stop(stop)
        try:
            return transfer()
        except (OSError, IntegrityError) as exc:
            retry = isinstance(exc, (egress.RequestException, IntegrityError))
            pause = 2 ** (attempt - 1)
            if isinstance(exc, egress.HTTPError):
                reply = exc.response
                retry = reply is not None and (reply.status_code == 429 or 500 <= reply.status_code < 600)
                if retry:
                    pause = max(pause, retry_after(reply.headers.get("Retry-After")))
            if not retry or attempt > RETRIES:
                raise TransferFailed(f"After {attempt} attempt(s): {exc}") from exc
            stop.wait(pause)


def fetch_index(session, name, stop, product=DEFAULT_PRODUCT):
    def collect():
        body = bytearray()
        with whole_response(session, product.base + name) as response:
            length = response.headers.get("Content-Length")
            if length is not None and (not length.isdecimal() or int(length) > INDEX_LIMIT):
                raise TransferFailed(f"Invalid Content-Length for {name}: {length}")
            for block in response.iter_content(CHUNK):
                check_stop(stop)
                body.extend(block)
                if len(body) > INDEX_LIMIT:
                    raise TransferFailed(f"{name} exceeds index byte limit")
            check_stop(stop)
            if length is not None and len(body) != int(length):
                raise IntegrityError(f"Content-Length mismatch for {name}: expected {length}, received {len(body)}")
        return body

    def transfer():
        try:
            return collect()
        except egress.Denied as exc:
            raise IntegrityError(f"Unverified ESA index {name}: {exc}") from exc

    return retry_transfer(transfer, stop)


def index_entry(product, name, body, retrieved):
    return dict(url=product.base + name, retrieved_utc=retrieved, bytes=len(body),
                sha256=hashlib.sha256(body).hexdigest())


def cached_index_bodies(cached, product):
    from .novelty_store import recorded_utc

    receipt = (cached / INDEX_RECEIPT).read_bytes()
    metadata = json.loads(receipt)
    if not isinstance(metadata, dict) or set(metadata) != set(INDEX_NAMES):
        raise IntegrityError("Malformed index receipt")
    bodies = {}
    cutoff = datetime.now(timezone.utc)
    for name in INDEX_NAMES:
        body = (cached / name).read_bytes()
        entry = metadata[name]
        retrieved = entry.get("retrieved_utc") if isinstance(entry, dict) else None
        try:
            recorded_utc(retrieved, not_before=ESA_RECEIPT_ERA, not_after=cutoff)
        except ValueError as exc:
            raise IntegrityError(f"Invalid cached index UTC retrieval time: {name}") from exc
        if type(entry.get("bytes")) is not int or index_entry(product, name, body, retrieved) != entry:
            raise IntegrityError(f"Cached index receipt does not match {name}")
        bodies[name] = body
    return bodies, metadata, hashlib.sha256(receipt).hexdigest()


def read_index_snapshot(cached, product=DEFAULT_PRODUCT):
    """Verify and parse a staged index snapshot without network access or writes."""
    bodies, metadata, receipt_sha = cached_index_bodies(cached, product)
    hashes = {name: entry["sha256"] for name, entry in metadata.items()}
    return parse_indexes(bodies, product), {**hashes, INDEX_RECEIPT: receipt_sha}


def authorize_stage(session, product, bodies, stop):
    if index_pin(product) is None:
        for name in INDEX_NAMES:
            fetch_index(session, name, stop, product)
    return session.authorize_bulk(product, bodies)


def load_indexes(out, cached=None, product=DEFAULT_PRODUCT, *, stop=None, authenticate=False):
    bodies, metadata = {}, {}
    stop = stop if stop is not None else Event()
    if cached is not None:
        bodies, metadata, _ = cached_index_bodies(cached, product)
        if authenticate:
            with new_session() as session:
                authorize_stage(session, product, bodies, stop)
    else:
        with new_session() as session:
            for name in INDEX_NAMES:
                body = fetch_index(session, name, stop, product)
                metadata[name] = index_entry(product, name, body, datetime.now(timezone.utc).isoformat())
                bodies[name] = body
            if authenticate:
                session.authorize_bulk(product, bodies)
    regions = parse_indexes(bodies, product)
    out.mkdir(parents=True, exist_ok=True)
    for name in INDEX_NAMES:
        (out / name).write_bytes(bodies[name])
    write_json(out / INDEX_RECEIPT, metadata)
    return regions, {name: entry["sha256"] for name, entry in metadata.items()}


def read_target_counts(path):
    with pq.ParquetFile(path) as parquet:
        schema = parquet.schema_arrow
        if schema.names.count("source_id") != 1 or schema.field("source_id").type != INT64:
            raise IntegrityError("Target Parquet must have exactly one int64 source_id")
        ids = Counter()
        for batch in parquet.iter_batches(columns=["source_id"]):
            ids.update(batch.column(0).to_pylist())
    if not ids or None in ids or min(ids) < 0:
        raise IntegrityError("Target source_id roster must be nonempty, non-null and nonnegative")
    return ids


def read_targets(path):
    return sorted(read_target_counts(path))


def target_regions(targets, regions):
    mapped, unmapped = defaultdict(list), []
    for sid in targets:
        region = longest_region(sid, regions)
        if region is None:
            unmapped.append(sid)
        else:
            mapped[region].append(sid)
    return mapped, unmapped


def totals(regions, names):
    return dict(regions=len(names), files=sum(len(regions[r]) for r in names),
                bytes=sum(file.size for r in names for file in regions[r]))


def verify_stream(blocks, file, path, stop):
    check_stop(stop)
    size = 0
    md5, sha256 = hashlib.md5(usedforsecurity=False), hashlib.sha256()
    with path.open("xb") if path is not None else nullcontext() as sink:
        for block in blocks:
            check_stop(stop)
            size += len(block)
            if size > file.size:
                raise ByteMismatch(f"Size mismatch: received more than {file.size} bytes")
            if sink is not None:
                sink.write(block)
            md5.update(block)
            sha256.update(block)
    check_stop(stop)
    if size != file.size:
        raise ByteMismatch(f"Size mismatch: expected {file.size}, received {size}")
    if path is not None and path.stat().st_size != file.size:
        raise OSError(f"Scratch size mismatch for {file.path}")
    if md5.hexdigest() != file.md5:
        raise ByteMismatch(f"MD5 mismatch: expected {file.md5}, got {md5.hexdigest()}")
    return sha256.hexdigest()


def download_verified(session, file, path, stop):
    def transfer():
        try:
            with whole_response(session, file.url) as response:
                length = response.headers.get("Content-Length")
                if length is not None and (not length.isdecimal() or int(length) != file.size):
                    raise IntegrityError(f"Size mismatch: expected {file.size}, Content-Length {length}")
                return verify_stream(response.iter_content(CHUNK), file, path, stop)
        except (OSError, TransferFailed, IntegrityError):
            path.unlink(missing_ok=True)
            raise

    return retry_transfer(transfer, stop)


def output_schema(schema, product=DEFAULT_PRODUCT):
    added = (*PROVENANCE, *esa_neighbours.FIELDS) if product.neighbours else PROVENANCE
    if len(set(schema.names)) != len(schema) or any(f.name in schema.names for f in added):
        raise IntegrityError("Duplicate or reserved field in ESA Parquet schema")
    if "source_id" not in schema.names:
        raise IntegrityError("ESA Parquet has no source_id")
    for field in schema:
        # ESA publishes the HEALPix partition label as text. It is not a Gaia source or transit ID.
        if product != DEFAULT_PRODUCT and field.name == "healpix_id" and pa.types.is_string(field.type):
            continue
        if field.name == "source_id" or is_id(field.name):
            typ = field.type
            while (pa.types.is_list(typ) or pa.types.is_large_list(typ) or pa.types.is_fixed_size_list(typ)):
                typ = typ.value_type
            if typ != INT64 or (field.name == "source_id" and field.type != INT64):
                raise IntegrityError(f"ESA Parquet {field.name} must use int64")
    if product.neighbours:
        esa_neighbours.check_schema(schema)
    return pa.schema([*schema, *added], metadata=schema.metadata)


def candidate_groups(parquet, ids):
    # Optional on-disk pruning only. Missing or inverted statistics never exclude data.
    ids = sorted(ids)
    column = next(i for i in range(len(parquet.schema)) if parquet.schema.column(i).path == "source_id")
    for i in range(parquet.num_row_groups):
        stats = parquet.metadata.row_group(i).column(column).statistics
        if stats is not None and stats.has_min_max and stats.min <= stats.max:
            lo = bisect_left(ids, stats.min)
            if lo == len(ids) or ids[lo] > stats.max:
                continue
        yield i


def extract(parquet, file, ids, values, writer, schema, counts, stop, sky=None):
    groups = list(candidate_groups(parquet, ids)) if sky is None else None
    neighbour_rows = 0
    for batch in parquet.iter_batches(row_groups=groups, use_threads=False):
        if stop.is_set():
            raise TransferFailed("Job interrupted")
        if not batch.num_rows:
            continue
        is_target = pc.is_in(batch["source_id"], value_set=values, skip_nulls=True)
        counts.update(batch["source_id"].filter(is_target).to_pylist())
        if sky is None:
            batch, extra = batch.filter(is_target), []
        else:
            batch, extra = sky.select(batch, is_target)
            neighbour_rows += batch.num_rows - pc.sum(is_target).as_py()
        if not batch.num_rows:
            continue
        provenance = [pa.repeat(pa.scalar(value, type=pa.string()), batch.num_rows)
                      for value in (file.path, file.md5)]
        writer.write_batch(pa.RecordBatch.from_arrays([*batch.columns, *provenance, *extra], schema=schema))
    return neighbour_rows


def fingerprint(path):
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, lambda: hashlib.md5(usedforsecurity=False)).hexdigest()
    return dict(bytes=path.stat().st_size, md5=digest)


def gcs_missing(stderr, url):
    # Describe can echo the JSON API's percent-encoded key, with the generation kept separate.
    candidates = {url}
    if url.startswith("gs://"):
        path, marker, generation = url.partition("#")
        bucket, _, key = path[5:].partition("/")
        if key:
            candidates.add(f"gs://{bucket}/{quote(key, safe='')}{marker}{generation}")
    suffix = " not found: 404."
    lines = []
    for line in stderr.splitlines():
        line = re.sub(r"^(ERROR:\s*)\(gcloud\.storage\.(?:cat|ls|objects\.describe)\)\s*",
                      r"\1", line.strip(), flags=re.IGNORECASE)
        diagnostic = ERROR_PREFIX.sub("", line)
        if (diagnostic[-len(suffix):].lower() == suffix and diagnostic[:-len(suffix)] in candidates
                and not OTHER_ERROR.search(diagnostic)):
            line = "No such object"
        lines.append(line)
    return missing_part("\n".join(lines), url)


def transfer_env():
    # File slots supply parallelism. Each SDK invocation handles only one object.
    return dict(storage_upload_env(), CLOUDSDK_STORAGE_PROCESS_COUNT="1", CLOUDSDK_STORAGE_THREAD_COUNT="1")


def run_gcloud(*args, timeout=None):
    limits = {} if timeout is None else {"timeout": timeout}
    return subprocess.run(storage_command(gcloud(), *args), capture_output=True, encoding="utf-8",
                          env=transfer_env(), **limits)


@dataclass(frozen=True)
class ObjectPin:
    """Exact GCS identity and server integrity fields, optionally bound to a committed SHA-256."""

    uri: str
    generation: str
    size: int
    encoding: str
    md5: str | None = None
    crc32c: str | None = None
    sha256: str | None = None

    def __post_init__(self):
        if (not isinstance(self.uri, str) or not re.fullmatch(
                r"gs://[a-z0-9][a-z0-9._-]*/(?:[A-Za-z0-9_.=+-]+/)*[A-Za-z0-9_.=+-]+", self.uri)
                or any(part.lower() in {".", "..", "access_tokens.db", "auth.json", "credentials.json"}
                       or part.lower().startswith((".gcloud", ".gcs-worker-key", ".env", ".credentials"))
                       for part in self.uri.split("/")[3:])
                or not isinstance(self.generation, str) or not re.fullmatch(r"[1-9][0-9]*", self.generation)
                or type(self.size) is not int or self.size <= 0 or self.encoding != "identity"
                or self.md5 is None and self.crc32c is None
                or self.sha256 is not None and (not isinstance(self.sha256, str)
                                                or not re.fullmatch(r"[0-9a-f]{64}", self.sha256))):
            raise IntegrityError(f"Invalid pinned object identity, size, encoding or digests: {self.uri}")
        for value, size in ((self.md5, 16), (self.crc32c, 4)):
            if value is not None:
                try:
                    decoded = base64.b64decode(value, validate=True)
                    if len(decoded) != size or base64.b64encode(decoded).decode("ascii") != value:
                        raise ValueError
                except (TypeError, ValueError) as exc:
                    raise IntegrityError(f"Invalid GCS server checksum: {self.uri}") from exc

    @classmethod
    def from_gcs(cls, metadata):
        """Only top-level GCS JSON API fields or their gcloud describe names."""
        if not isinstance(metadata, dict) or not {"bucket", "name", "generation", "size"} <= metadata.keys():
            raise IntegrityError("Incomplete GCS object metadata")
        if not isinstance(metadata["bucket"], str) or not isinstance(metadata["name"], str):
            raise IntegrityError("Invalid GCS bucket or object name type")
        size = str(metadata["size"])
        if not re.fullmatch(r"[1-9][0-9]*", size):
            raise IntegrityError("Invalid GCS server byte count")

        def field(api, cli):
            if api in metadata and cli in metadata and metadata[api] != metadata[cli]:
                raise IntegrityError("Conflicting GCS object metadata")
            return metadata.get(api, metadata.get(cli))

        encoding = field("contentEncoding", "content_encoding")
        return cls(f"gs://{metadata['bucket']}/{metadata['name']}", str(metadata["generation"]), int(size),
                   "identity" if encoding is None else encoding,
                   field("md5Hash", "md5_hash"), field("crc32c", "crc32c_hash"))

    @property
    def url(self):
        return f"{self.uri}#{self.generation}"


def verify_object(pin, observed, *, read=None, sink=None):
    """Check server evidence before reading, and verify exact raw bytes before exposing them."""
    if not isinstance(pin, ObjectPin) or not isinstance(observed, ObjectPin):
        raise IntegrityError("A complete GCS pin and server observation are required")
    if ((pin.uri, pin.generation, pin.size, pin.encoding)
            != (observed.uri, observed.generation, observed.size, observed.encoding)
            or any(expected is not None and expected != actual
                   for expected, actual in ((pin.md5, observed.md5), (pin.crc32c, observed.crc32c)))):
        raise IntegrityError(f"Pinned path, generation, size, encoding or server checksum mismatch: {pin.url}")
    if read is None:
        return pin
    checks = []
    if pin.sha256 is not None:
        checks.append((hashlib.sha256(), bytes.fromhex(pin.sha256)))
    if observed.md5 is not None:
        checks.append((hashlib.md5(), base64.b64decode(observed.md5)))
    if observed.crc32c is not None:
        from google_crc32c import Checksum
        checks.append((Checksum(), base64.b64decode(observed.crc32c)))
    size = 0
    body = bytearray() if sink is None else None
    with read(pin.url) as blocks:
        for block in blocks:
            size += len(block)
            if size > pin.size:
                raise IntegrityError(f"Pinned byte count exceeded: {pin.url}")
            for digest, _ in checks:
                digest.update(block)
            if body is not None:
                body.extend(block)
            else:
                sink.write(block)
    if size != pin.size or any(digest.digest() != expected for digest, expected in checks):
        raise IntegrityError(f"Pinned byte count or checksum mismatch: {pin.url}")
    return bytes(body) if body is not None else None


class CloudStore:
    def __init__(self, limit=None, *, executable=None):
        self.limit = limit
        self.executable = executable

    def command(self, *args):
        if self.executable is not None:
            return subprocess.run(storage_command(self.executable, *args), capture_output=True,
                                  encoding="utf-8", env=transfer_env(), timeout=120)
        if self.limit is None:
            return run_gcloud(*args)
        if self.limit.is_set():
            raise TransferFailed("Follow job interrupted or at its wall-clock limit")
        try:
            return run_gcloud(*args, timeout=self.limit.remaining())
        except subprocess.TimeoutExpired as exc:
            self.limit.stop.set()
            raise TransferFailed("Follow job reached its wall-clock limit") from exc

    def get(self, url, path):
        result = self.command("cp", "--verbosity=error", "--do-not-decompress", url, str(path))
        if result.returncode == 0:
            return True
        if gcs_missing(result.stderr, url):
            return False
        raise IntegrityError(f"Could not read {url}: {result.stderr.strip()}")

    def get_json(self, url):
        result = self.command("cat", "--verbosity=error", url)
        if result.returncode == 0:
            record = json.loads(result.stdout)
            if not isinstance(record, dict):
                raise IntegrityError(f"Expected a JSON object at {url}")
            return record
        if gcs_missing(result.stderr, url):
            return None
        raise IntegrityError(f"Could not read {url}: {result.stderr.strip()}")

    def list_urls(self, pattern):
        result = self.command("ls", "--verbosity=error", pattern)
        if result.returncode == 0:
            return set(result.stdout.splitlines())
        if gcs_missing(result.stderr, pattern):
            return set()
        raise IntegrityError(f"Could not list {pattern}: {result.stderr.strip()}")

    def generation(self, url, expected=None):
        result = self.command("objects", "describe", url, "--format=json", "--verbosity=error")
        if result.returncode:
            if gcs_missing(result.stderr, url):
                return None
            raise IntegrityError(f"Could not describe {url}: {result.stderr.strip()}")
        metadata = json.loads(result.stdout)
        generation = str(metadata.get("generation"))
        if not re.fullmatch(r"[1-9][0-9]*", generation):
            raise IntegrityError(f"Invalid object generation: {url}")
        if expected is not None:
            md5 = metadata.get("md5_hash")
            if md5 is None:
                md5 = metadata.get("md5Hash")
            encoded = base64.b64encode(bytes.fromhex(expected["md5"])).decode("ascii")
            if str(metadata.get("size")) != str(expected["bytes"]) or md5 not in (encoded, expected["md5"]):
                raise IntegrityError(f"Object size or MD5 does not match: {url}")
        return generation

    def object_metadata(self, url):
        result = self.command("objects", "describe", url, "--format=json", "--verbosity=error")
        if result.returncode:
            if gcs_missing(result.stderr, url):
                raise FileNotFoundError(f"Missing bucket object: {url}")
            raise IntegrityError(f"Could not describe pinned object: {url}")
        return json.loads(result.stdout)

    def observe(self, uri, generation=None):
        url = uri if generation is None else f"{uri}#{generation}"
        pin = ObjectPin.from_gcs(self.object_metadata(url))
        if pin.uri != uri or generation is not None and pin.generation != generation:
            raise IntegrityError(f"GCS returned another path or generation: {url}")
        return pin

    def create(self, url, path, expected, *, standard=False):
        """Return False only when GCS reports a failed create-only precondition."""
        encoded = base64.b64encode(bytes.fromhex(expected["md5"])).decode("ascii")
        flags = ("--storage-class=STANDARD",) if standard else ()
        result = self.command("cp", str(path), url, CREATE_ONLY, f"--content-md5={encoded}", *flags)
        if result.returncode == 0:
            return True
        # Some SDK error renderers use the HTTP reason phrase instead of the status number.
        if re.search(r"\b(?:HTTP(?:Error)?\s+412|PreconditionException:\s*412)\b"
                     r"|\b(?:412|Precondition Failed|FAILED_PRECONDITION)\s*:",
                     result.stderr, re.IGNORECASE):
            return False
        raise IntegrityError(f"Could not create {url}: {result.stderr.strip()}")

    def put(self, url, path, expected, *, standard=False):
        self.create(url, path, expected, standard=standard)
        # A previous attempt or a racing writer is acceptable only for identical size and MD5.
        generation = self.generation(url, expected)
        if generation is None:
            raise IntegrityError(f"Missing object after create: {url}")
        return generation

    @contextmanager
    def stream(self, url):
        # cp to stdout is streaming. Disable decompression and pin the GCS generation.
        if self.limit is not None and self.limit.is_set():
            raise TransferFailed("Follow job interrupted or at its wall-clock limit")
        command = storage_command(self.executable or gcloud(), "cp", "--verbosity=error",
                                  "--do-not-decompress", url, "-")
        with TemporaryFile() as errors, subprocess.Popen(
                command, stdout=subprocess.PIPE, stderr=errors, env=transfer_env()) as transfer:
            if self.limit is not None:
                # Bound both blocking pipe reads and transfer.wait(), without buffering a full file.
                done = Event()

                def watch():
                    # Completion wakes the watcher immediately. Poll the shared stop event
                    # because threading.Event cannot wait on two events at once.
                    while not done.is_set():
                        if self.limit.is_set():
                            with suppress(OSError):
                                transfer.kill()
                            return
                        done.wait(min(0.05, self.limit.remaining()))

                watcher = Thread(target=watch)
                watcher.start()

            def check_exit():
                code = transfer.wait()
                if self.limit is not None and self.limit.is_set():
                    raise TransferFailed("Follow job interrupted or at its wall-clock limit")
                if code:
                    errors.seek(0)
                    error = IntegrityError if self.limit is None else StreamFailed
                    raise error(f"Could not stream {url}: {errors.read().decode(errors='replace').strip()}")

            def read():
                block = transfer.stdout.read(CHUNK)
                if not block:
                    # Distinguish an interrupted or failed SDK stream from intact EOF with bad bytes.
                    check_exit()
                return block

            try:
                yield iter(read, b"")
            finally:
                if self.limit is not None:
                    done.set()
                    watcher.join()
                if transfer.poll() is None:
                    with suppress(OSError):
                        transfer.kill()


def publish_json(store, url, path, record, *, standard=False):
    write_json(path, record)
    return store.put(url, path, fingerprint(path), standard=standard)


def validate_pin(plan, pinned):
    if pinned is not None and json_bytes(plan) != json_bytes(pinned):
        raise IntegrityError("Plan differs from --expect-plan (target, index or totals)")


def make_plan(target_hash, targets, regions, hashes, product=DEFAULT_PRODUCT, *, all_regions=False):
    mapped, unmapped = target_regions(targets, regions)
    if all_regions or product.neighbours:
        # GaiaSource roster extraction also needs every region for the neighbour search.
        # The source_id partition does not bound the row's J2017.5 coordinates.
        mapped = {region: mapped.get(region, []) for region in regions}
    plan = dict(target_sha256=target_hash, index_sha256=hashes, official=totals(regions, regions),
                selected=dict(totals(regions, mapped), sources=len(targets), sources_without_region=len(unmapped)))
    if product != DEFAULT_PRODUCT:
        plan["product"] = product.name
    if all_regions:
        plan["all_regions"] = True
    return plan, mapped, unmapped


def shared_indexes(store, out, *, stage, index, stop, cache, check, product=DEFAULT_PRODUCT,
                   allow_fallback=False, follow_poll=None, authenticate=False):
    """Read the committed snapshot or publish one using create-only writes."""
    prefix = f"{product.staging}/_index"
    receipt_url = f"{prefix}/{INDEX_RECEIPT}"

    def read_snapshot():
        if store.get(receipt_url, out / INDEX_RECEIPT):
            for name in INDEX_NAMES:
                if not store.get(f"{prefix}/{name}", out / name):
                    raise IntegrityError(f"Missing staged index: {name}")
            return load_indexes(out, out, product, authenticate=authenticate, stop=stop)

    deadline = time.monotonic() + 900
    can_publish = stage and index == 0
    while True:
        check_stop(stop)
        if (snapshot := read_snapshot()) is not None:
            return snapshot
        if can_publish:
            regions, hashes = load_indexes(out, cache, product, stop=stop, authenticate=authenticate)
            check(regions, hashes)
            # An old wave or another publisher may have finished while we fetched the indexes.
            if allow_fallback and (snapshot := read_snapshot()) is not None:
                return snapshot
            for name in INDEX_NAMES:
                check_stop(stop)
                path = out / name
                store.put(f"{prefix}/{name}", path, fingerprint(path), standard=True)
            check_stop(stop)
            path = out / INDEX_RECEIPT
            try:
                store.put(receipt_url, path, fingerprint(path), standard=True)
            except IntegrityError:
                # Identical index bytes can have receipts with different retrieval timestamps.
                if allow_fallback and (snapshot := read_snapshot()) is not None:
                    return snapshot
                raise
            return regions, hashes
        if not stage:
            if follow_poll is None:
                raise IntegrityError("No complete stage index snapshot. Run stage first.")
            if stop.wait(follow_poll):
                raise TransferFailed("Follower stopped waiting for the stage index snapshot")
            continue
        if stop.wait(10) or time.monotonic() >= deadline:
            raise TransferFailed("Stage shard zero did not publish the index snapshot")
        # Give shard zero the first chance, but let a standalone retry fill a missing snapshot.
        can_publish = allow_fallback


def file_record(file, **fields):
    return dict(path=file.path, url=file.url, bytes=file.size, md5=file.md5, **fields)


def expected_stage(file):
    record = file_record(file, version=1, status="VERIFIED", md5_verified=True)
    if index_pin(file.product) is not None:
        record["origin"] = "ESA_BULK"
    return record


def validate_stage_receipt(record, file):
    """Verify the receipt payload against the ESA index without contacting storage."""
    from .novelty_store import recorded_utc

    expected = expected_stage(file)
    if (not isinstance(record, dict)
            or json_bytes({k: record.get(k) for k in expected}) != json_bytes(expected)
            or not isinstance(record.get("sha256"), str)
            or not re.fullmatch(r"[a-f0-9]{64}", record["sha256"])
            or type(record.get("adopted", False)) is not bool
            or not isinstance(record.get("generation"), str)
            or not re.fullmatch(r"[1-9][0-9]*", record["generation"])):
        raise IntegrityError(f"Invalid staged receipt or object: {file.path}")
    try:
        recorded_utc(record.get("retrieved_utc"), not_before=ESA_RECEIPT_ERA, not_after=datetime.now(timezone.utc))
    except ValueError as exc:
        raise IntegrityError(f"Invalid staged receipt or object: {file.path}") from exc
    return expected


def stage_receipt(store, file):
    url = f"{file.product.staging}/{file.path}"
    record = store.get_json(url + ".json")
    if record is None:
        return None
    expected = validate_stage_receipt(record, file)
    # Adopted objects are authenticated by the pinned stream, not by optional GCS MD5 metadata.
    if store.generation(url, None if record.get("adopted", False) else expected) != record["generation"]:
        raise IntegrityError(f"Invalid staged receipt or object: {file.path}")
    return record


def stage_file(store, session, file, path, stop):
    try:
        check_stop(stop)
        if (record := stage_receipt(store, file)) is not None:
            return record, True
        digest = download_verified(session, file, path, stop)
        retrieved = datetime.now(timezone.utc).isoformat()
        check_stop(stop)
        url = f"{file.product.staging}/{file.path}"
        expected = expected_stage(file)
        adopted = not store.create(url, path, expected, standard=True)
        if adopted:
            check_stop(stop)
            if (previous := stage_receipt(store, file)) is not None:
                if previous["sha256"] != digest:
                    raise IntegrityError(f"Racing staged receipt SHA-256 mismatch: {file.path}")
                return previous, True
        generation = store.generation(url, None if adopted else expected)
        if generation is None:
            raise IntegrityError(f"Missing object after create: {url}")
        if adopted:
            check_stop(stop)
            try:
                with store.stream(f"{url}#{generation}") as blocks:
                    digest = verify_stream(blocks, file, None, stop)
            except ByteMismatch as exc:
                return file_record(file, status="FAILED", md5_verified=False, reason="ORPHAN_MISMATCH",
                                   detail=str(exc)), False
            retrieved = datetime.now(timezone.utc).isoformat()
        record = dict(expected, sha256=digest, retrieved_utc=retrieved, generation=generation)
        if adopted:
            record["adopted"] = True
        try:
            publish_json(store, url + ".json", path.with_suffix(".json"), record, standard=True)
        except IntegrityError:
            # A race winner may have the same version and bytes but a different retrieval time.
            previous = stage_receipt(store, file)
            if previous is None or previous["sha256"] != digest:
                raise
            record = previous
        return record, False
    except (OSError, ValueError) as exc:
        return file_record(file, status="FAILED", md5_verified=False, reason=str(exc)), False
    finally:
        path.unlink(missing_ok=True)
        path.with_suffix(".json").unlink(missing_ok=True)


def fetch_staged(store, file, path, stop, record=None):
    check_stop(stop)
    if record is None:
        record = stage_receipt(store, file)
    if record is None:
        raise IntegrityError(f"No staging receipt: {file.path}")
    url = f"{file.product.staging}/{file.path}#{record['generation']}"
    check_stop(stop)
    with store.stream(url) as blocks:
        digest = verify_stream(blocks, file, path, stop)
    if digest != record["sha256"]:
        raise IntegrityError(f"Staged SHA-256 mismatch: {file.path}")
    return record


GAP_TAP_PATH = "tap/gaia_gap.parquet"
GAP_QUERY = "SELECT * FROM gaiadr4.gaia_gap"


def validate_tap_gap_receipt(receipt):
    from .novelty_store import recorded_utc

    expected = dict(version=1, status="COMPLETE", origin="ESA_TAP", path=GAP_TAP_PATH,
                    url=fetch_esa.TAP_URLS["esa"], query=GAP_QUERY, maxrec=fetch_esa.MAXREC)
    formats = dict(response_sha256=r"[a-f0-9]{64}", sha256=r"[a-f0-9]{64}",
                   md5=r"[a-f0-9]{32}", generation=r"[1-9][0-9]*")
    if (not isinstance(receipt, dict)
            or any(type(receipt.get(k)) is not type(v) or receipt[k] != v for k, v in expected.items())
            or any(not isinstance(receipt.get(k), str) or not re.fullmatch(pattern, receipt[k])
                   for k, pattern in formats.items())
            or type(receipt.get("bytes")) is not int or receipt["bytes"] <= 0
            or type(receipt.get("rows")) is not int or not 0 < receipt["rows"] < fetch_esa.MAXREC):
        raise IntegrityError("Invalid complete GaiaGap TAP receipt")
    try:
        recorded_utc(receipt.get("retrieved_utc"), not_before=ESA_RECEIPT_ERA, not_after=datetime.now(timezone.utc))
    except ValueError as exc:
        raise IntegrityError("Invalid complete GaiaGap TAP receipt") from exc


def tap_gap_export(session):
    """One unfiltered, untruncated ESA TAP export, only after both bulk indexes return 404."""
    url = fetch_esa.TAP_URLS["esa"]
    with session.post(url, data=dict(REQUEST="doQuery", LANG="ADQL", QUERY=GAP_QUERY, FORMAT=fetch_esa.GAP_FORMATS[url],
                                     MAXREC=fetch_esa.MAXREC),
                      headers={"Accept-Encoding": "identity"},
                      allow_redirects=False, stream=True, timeout=(10, 300)) as response:
        response.raise_for_status()
        if (response.status_code != 200 or "Content-Range" in response.headers
                or response.headers.get("Content-Encoding", "identity").lower() != "identity"):
            raise IntegrityError("Expected whole identity HTTP 200 from the Gaia gap TAP export")
        blocks = bytearray()
        for block in response.iter_content(CHUNK):
            blocks.extend(block)
            if len(blocks) > INDEX_LIMIT:
                raise IntegrityError("Gaia gap TAP export exceeded the byte limit")
    raw = bytes(blocks)
    metadata, rows = fetch_esa.votable_document(raw)
    fetch_esa.columns(metadata, fetch_esa.GAP_COLUMNS)
    if not rows or len(rows) >= fetch_esa.MAXREC:
        raise IntegrityError("Empty or potentially truncated Gaia gap TAP export")
    schema = fetch_esa.gap_schema(metadata, rows)
    return pa.Table.from_pylist(rows, schema=schema), dict(url=url, query=GAP_QUERY,
                                                          response_sha256=hashlib.sha256(raw).hexdigest(),
                                                          maxrec=fetch_esa.MAXREC)


def stage_tap_gap(store, work, product):
    from . import fetch_routed

    work = fetch_routed.workspace_base(work)
    url = f"{product.staging}/{GAP_TAP_PATH}"
    receipt = store.get_json(url + ".json")
    if receipt is not None:
        validate_tap_gap_receipt(receipt)
        if store.generation(url, receipt) != receipt["generation"]:
            raise IntegrityError("Gaia gap TAP object generation does not match its receipt")
        return receipt
    with new_session() as session:
        for name in INDEX_NAMES:
            with session.get(product.base + name, stream=True, allow_redirects=False, timeout=TIMEOUT,
                             headers={"Accept-Encoding": "identity"}) as response:
                if response.status_code != 404:
                    raise IntegrityError("TAP fallback requires HTTP 404 for both GaiaGap indexes")
    with new_session("gaia_gap_complete") as session:
        table, provenance = tap_gap_export(session)
    with fetch_routed.private_workspace(base=work) as temporary:
        path = Path(temporary) / "gaia_gap.parquet"
        pq.write_table(table, path, compression="zstd")
        digest = fingerprint(path)
        receipt = dict(version=1, status="COMPLETE", origin="ESA_TAP", path=GAP_TAP_PATH,
                       rows=table.num_rows, sha256=sha(path), retrieved_utc=datetime.now(timezone.utc).isoformat(),
                       generation=store.put(url, path, digest, standard=True), **digest, **provenance)
        validate_tap_gap_receipt(receipt)
        publish_json(store, url + ".json", path.with_suffix(".json"), receipt)
        return receipt


def expected_receipt(region, files, ids, index_hashes):
    return dict(version=1, region=region, status="COMPLETE", target_source_ids=ids,
                index_sha256=index_hashes, bytes_verified=sum(file.size for file in files),
                files=[file_record(file, status="VERIFIED", md5_verified=True) for file in files])


def read_complete(store, url, expected, parquet_url):
    record = store.get_json(url)
    if record is None:
        return None
    if json_bytes({k: record.get(k) for k in expected}) != json_bytes(expected):
        raise IntegrityError("Existing receipt does not match the region plan")
    counts = record.get("rows_per_source")
    ids = expected["target_source_ids"]
    neighbours = record.get("neighbour_rows") if "coordinate_epoch_jyear" in expected else 0
    if (not isinstance(counts, dict) or counts.keys() - {str(sid) for sid in ids}
            or any(type(n) is not int or n <= 0 for n in counts.values())
            or json_bytes(record.get("targets_without_rows")) != json_bytes(
                [sid for sid in ids if str(sid) not in counts])
            or type(neighbours) is not int or neighbours < 0
            or type(record.get("rows")) is not int or record["rows"] != sum(counts.values()) + neighbours):
        raise IntegrityError("Existing receipt has inconsistent source or row counts")
    result = record.get("parquet")
    if (not isinstance(result, dict) or type(result.get("bytes")) is not int or result["bytes"] <= 0
            or not re.fullmatch(r"[a-f0-9]{32}", str(result.get("md5")))
            or store.generation(parquet_url, result) is None):
        raise IntegrityError("Existing receipt has no matching region Parquet object")
    return record


def slots(pool, workers, files, work, task, stop):
    """Submit at most K files in the given order. Keep each slot until its consumer finishes."""
    remaining, pending = iter(files), deque()

    def enqueue(slot):
        if not stop.is_set() and (file := next(remaining, None)) is not None:
            path = work / f"raw-{slot}.parquet"
            pending.append((slot, file, path, pool.submit(task, slot, file, path)))

    try:
        for slot in range(workers):
            enqueue(slot)
        while pending:
            slot, file, path, future = pending.popleft()
            try:
                yield file, path, future
            finally:
                # The consumer can abandon a slot, but its transfer must finish before cleanup.
                if not future.cancel():
                    future.exception()
                path.unlink(missing_ok=True)
            enqueue(slot)
    finally:
        for _, _, _, future in pending:
            future.cancel()
        for _, _, path, future in pending:
            if not future.cancelled():
                future.exception()
            path.unlink(missing_ok=True)


def check_scratch(work, workers, files):
    peak = workers * max((file.size for file in files), default=0)
    free = shutil.disk_usage(work).free
    if peak > free * 4 // 5:
        raise IntegrityError(f"Insufficient scratch space at {work}: {workers} workers x largest file needs "
                             f"{peak:,} bytes, above 80% of {free:,} free bytes")


def stage_region(store, pool, sessions, work, region, files, stop):
    workers = len(sessions)
    task = lambda slot, file, path: stage_file(store, sessions[slot], file, path, stop)
    results, resumed = [], 0
    with closing(slots(pool, workers, files, work, task, stop)) as transfers:
        for _, _, future in transfers:
            record, skipped = future.result()
            results.append(record)
            resumed += skipped
            if stop.is_set():
                break
    incomplete = len(files) - sum(record["status"] == "VERIFIED" for record in results)
    receipt = dict(region=region, files=results, files_resumed=resumed, status="FAILED" if incomplete else "COMPLETE")
    if incomplete:
        receipt["reason"] = "Job interrupted" if stop.is_set() else f"{incomplete} file(s) could not be staged"
    return receipt, False


def extract_region(store, pool, workers, work, region, files, ids, index_hashes, stop, staged=None, *,
                   sky=None, neighbour_plan_sha=None):
    product = files[0].product
    expected = expected_receipt(region, files, ids, index_hashes)
    if sky is not None:
        expected.update(coordinate_epoch_jyear=esa_neighbours.EPOCH,
                        neighbour_radius_arcsec=esa_neighbours.RADIUS_ARCSEC,
                        neighbour_plan_sha256=neighbour_plan_sha)
    receipt = dict(expected, status="FAILED", files=[], bytes_verified=0)
    result, receipt_path = work / f"{region}.parquet", work / f"{region}.json"
    parquet_url = f"{product.destination}/{result.name}"
    receipt_url = f"{product.destination}/{receipt_path.name}"

    class RegionStop(Event):
        def is_set(self):
            return stop.is_set() or super().is_set()

    region_stop = RegionStop()
    try:
        check_stop(stop)
        previous = read_complete(store, receipt_url, expected, parquet_url)
        if previous is not None:
            return previous, True
        writer, input_schema, schema = None, None, None
        counts, values = Counter(), pa.array(ids, type=INT64)
        neighbour_rows = 0
        task = lambda _, file, path: fetch_staged(store, file, path, region_stop,
                                                   None if staged is None else staged[file])
        with ExitStack() as stack, closing(slots(pool, workers, files, work, task, region_stop)) as transfers:
            for file, path, future in transfers:
                if staged is not None and stop.is_set():
                    break
                verified = False
                try:
                    future.result()
                    verified = True
                    receipt["bytes_verified"] += file.size
                    check_stop(stop)
                    with pq.ParquetFile(path) as parquet:
                        candidate = parquet.schema_arrow
                        if writer is None:
                            input_schema = candidate.remove_metadata()
                            schema = output_schema(candidate, product)
                            writer = stack.enter_context(pq.ParquetWriter(
                                result, schema, compression="zstd", use_compliant_nested_type=False))
                        elif not candidate.remove_metadata().equals(input_schema, check_metadata=True):
                            raise IntegrityError("ESA field schema changed within the region")
                        if sky is None:
                            extract(parquet, file, ids, values, writer, schema, counts, stop)
                        else:
                            neighbour_rows += extract(parquet, file, ids, values, writer, schema, counts, stop, sky)
                    receipt["files"].append(file_record(file, status="VERIFIED", md5_verified=True))
                except (OSError, ValueError, pa.ArrowException) as exc:
                    receipt["files"].append(file_record(file, status="FAILED", md5_verified=verified,
                                                        reason=str(exc)))
                    region_stop.set()
                    if staged is not None:
                        receipt["_retryable"] = isinstance(exc, (StreamFailed, OSError))
                    break
        if stop.is_set():
            raise TransferFailed("Job interrupted before region publication")
        if receipt["files"] != expected["files"]:
            raise IntegrityError("Not all expected staged files were verified and extracted")
        completed = dict(expected, rows_per_source={str(sid): n for sid, n in counts.items()},
                         targets_without_rows=[sid for sid in ids if sid not in counts],
                         rows=sum(counts.values()) + neighbour_rows,
                         parquet=fingerprint(result))
        if sky is not None:
            completed["neighbour_rows"] = neighbour_rows
        check_stop(stop)
        store.put(parquet_url, result, completed["parquet"])
        publish_json(store, receipt_url, receipt_path, completed)
        return completed, False
    except (OSError, ValueError, pa.ArrowException) as exc:
        receipt["reason"] = str(exc)
        if staged is not None and isinstance(exc, (StreamFailed, OSError)):
            receipt["_retryable"] = True
        return receipt, False


def shard_names(regions, mapped, index, count):
    # Stable descending byte order makes round-robin shards approximately byte-balanced.
    return partition(sorted(mapped, key=lambda r: (-sum(f.size for f in regions[r]), r)), index, count)


def stage_marker(plan, regions, mapped, index, count, product=DEFAULT_PRODUCT):
    key = hashlib.sha256(json_bytes(plan)).hexdigest()
    url = f"{product.staging}/_stage/{key}/{index}-of-{count}.json"
    names = shard_names(regions, mapped, index, count)
    return url, dict(version=1, status="COMPLETE", plan_sha256=key, shard_index=index, shard_count=count,
                     selected=totals(regions, names), region_codes=names)


def require_stages(store, plan, regions, mapped, count, product=DEFAULT_PRODUCT):
    for index in range(count):
        url, expected = stage_marker(plan, regions, mapped, index, count, product)
        if json_bytes(store.get_json(url)) != json_bytes(expected):
            raise IntegrityError(f"Stage shard {index}/{count} has no matching completion marker")


def follow_regions(store, pool, regions, mapped, plan, stop, poll, staging_count, pending, process):
    markers = [stage_marker(plan, regions, mapped, i, staging_count) for i in range(staging_count)]
    retries = Counter()
    while pending and not stop.is_set():
        # Check markers first. A listing taken before the last marker could miss its final receipts.
        finished = True
        for url, expected in markers:
            marker = store.get_json(url)
            if marker is None:
                finished = False
            elif json_bytes(marker) != json_bytes(expected):
                raise IntegrityError(f"Invalid stage completion marker: {url}")
        staged_urls = store.list_urls(f"{STAGING}/data/**.parquet.json")
        complete_urls = store.list_urls(f"{DESTINATION}/*.json")
        for region in tuple(pending):
            if stop.is_set():
                return
            files = regions[region]
            receipt_url = f"{DESTINATION}/{region}.json"
            try:
                receipt = None
                if receipt_url in complete_urls:
                    expected = expected_receipt(region, files, mapped[region], plan["index_sha256"])
                    receipt = read_complete(store, receipt_url, expected, f"{DESTINATION}/{region}.parquet")
                if receipt is not None:
                    resumed = True
                else:
                    missing = [file.path for file in files if f"{STAGING}/{file.path}.json" not in staged_urls]
                    if not missing:
                        records = dict(zip(files, pool.map(lambda file: stage_receipt(store, file), files)))
                        missing = [file.path for file, record in records.items() if record is None]
                    if missing:
                        reason = "No staging receipt for: " + ", ".join(missing)
                        if not finished:
                            pending[region] = reason
                            continue
                        raise IntegrityError(reason)
                    receipt, resumed = process(region, records)
            except (OSError, ValueError, pa.ArrowException) as exc:
                receipt, resumed = dict(region=region, status="FAILED", files=[], reason=str(exc)), False
                if isinstance(exc, (StreamFailed, OSError)):
                    receipt["_retryable"] = True
            if receipt["status"] == "COMPLETE":
                del pending[region]
                yield region, receipt, resumed
            else:
                retryable = receipt.pop("_retryable", False)
                details = [f"{file['path']}: {file['reason']}" for file in receipt["files"] if "reason" in file]
                if details:
                    receipt["reason"] += ": " + ", ".join(details)
                pending[region] = receipt["reason"]
                if stop.is_set():
                    return
                if not finished and retryable and retries[region] < RETRIES:
                    retries[region] += 1
                    continue
                del pending[region]
                yield region, receipt, resumed
        if pending and stop.wait(poll):
            return


def scan_target_coordinates(store, pool, workers, work, regions, mapped, names, stop):
    coordinates = {}
    task = lambda _, file, path: fetch_staged(store, file, path, stop)
    with AcquisitionProgress("esa_full/coordinates/regions", sum(bool(mapped[region]) for region in names)) as progress:
        for region in names:
            ids = mapped[region]
            if not ids:
                continue
            files = regions[region]
            check_scratch(work, workers, files)
            values = pa.array(ids, type=INT64)
            with closing(slots(pool, workers, files, work, task, stop)) as transfers:
                for _, path, future in transfers:
                    future.result()
                    with pq.ParquetFile(path) as parquet:
                        esa_neighbours.check_schema(parquet.schema_arrow)
                        for batch in parquet.iter_batches(columns=esa_neighbours.COLUMNS,
                                                          row_groups=list(candidate_groups(parquet, ids)),
                                                          use_threads=False):
                            if stop.is_set():
                                raise TransferFailed("Job interrupted")
                            for row in batch.filter(pc.is_in(batch["source_id"], value_set=values,
                                                             skip_nulls=True)).to_pylist():
                                sid, ra, dec = row["source_id"], row["ra"], row["dec"]
                                point = [ra, dec]
                                if (row["ref_epoch"] != esa_neighbours.EPOCH or ra is None or dec is None
                                        or not (0 <= ra < 360 and -90 <= dec <= 90)
                                        or coordinates.get(sid, point) != point):
                                    raise IntegrityError(
                                        f"Invalid or inconsistent J2017.5 coordinates for target {sid}")
                                coordinates[sid] = point
            progress.complete()
    return coordinates


def prepare_neighbour_index(store, pool, workers, work, regions, mapped, plan, index, count, stop):
    key = hashlib.sha256(json_bytes(plan)).hexdigest()
    prefix = f"{PRODUCTS['GaiaSource'].destination}/_coordinates/{key}"

    def path_for(shard):
        return f"{prefix}/{shard}-of-{count}.json"

    def read(shard, record):
        names = shard_names(regions, mapped, shard, count)
        expected = {str(sid) for name in names for sid in mapped[name]}
        points = record.get("coordinates")
        if (record.get("version") != 1 or record.get("plan_sha256") != key
                or record.get("coordinate_epoch_jyear") != esa_neighbours.EPOCH
                or not isinstance(points, dict) or points.keys() != expected):
            raise IntegrityError(f"Incomplete or invalid GaiaSource target coordinates for shard {shard}/{count}")
        for sid, point in points.items():
            if (not isinstance(point, list) or len(point) != 2 or any(type(x) not in (int, float) for x in point)
                    or not (0 <= point[0] < 360 and -90 <= point[1] <= 90)):
                raise IntegrityError(f"Invalid coordinate checkpoint position for GaiaSource target {sid}")
        return {int(sid): point for sid, point in points.items()}

    url = path_for(index)
    record = store.get_json(url)
    if record is None:
        names = shard_names(regions, mapped, index, count)
        print(f"GaiaSource coordinate pass for shard {index}/{count}", flush=True)
        coords = scan_target_coordinates(store, pool, workers, work, regions, mapped, names, stop)
        record = dict(version=1, plan_sha256=key, coordinate_epoch_jyear=esa_neighbours.EPOCH,
                      coordinates={str(sid): point for sid, point in coords.items()})
        read(index, record)
        if stop.is_set():
            raise TransferFailed("Job interrupted before GaiaSource coordinate publication")
        publish_json(store, url, work / "coordinates.json", record)
    combined = read(index, record)
    pending = set(range(count)) - {index}
    if pending:
        print("Waiting for all GaiaSource coordinate shards before searching for neighbours", flush=True)
    while pending:
        for shard in sorted(pending):
            if (record := store.get_json(path_for(shard))) is not None:
                combined.update(read(shard, record))
                pending.remove(shard)
        if pending and stop.wait(10):
            raise TransferFailed("Job interrupted while waiting for GaiaSource target coordinates")
    return esa_neighbours.NeighbourIndex(combined)


def run(store, out, work_dir, *, action, regions, mapped, unmapped, workers, index, count, plan, stop, started,
        product=DEFAULT_PRODUCT, follow_poll=None, staging_count=None, order="index"):
    from . import fetch_routed

    work_dir = fetch_routed.workspace_base(work_dir, out)
    stage = action == "stage"
    names = shard_names(regions, mapped, index, count)
    reverse = stage and order == "reverse"
    if reverse:
        # Reverse traversal only, not the partition or canonical completion marker.
        names.reverse()
    unmapped = unmapped if index == 0 else []
    summary = dict(action=action, plan=plan, shard_index=index, shard_count=count, regions_wanted=len(names),
                   sources_wanted=len(unmapped) + sum(len(mapped[name]) for name in names),
                   sources_found=0, sources_absent=len(unmapped), sources_failed=0, sources_pending_extraction=0,
                   source_presence_evaluated=not stage, sources_without_region=unmapped,
                   regions_completed=0, regions_resumed=0, regions_failed=0, regions_not_processed=0,
                   files_wanted=sum(len(regions[r]) for r in names), files_verified=0, files_resumed=0,
                   bytes_verified=0, files_failed=0, files_not_processed=0)
    work_dir.mkdir(parents=True, exist_ok=True)
    if not stop.is_set():
        check_scratch(work_dir, workers, (file for region in names for file in regions[region]))
    pending = {}

    def save_summary():
        summary["regions_not_processed"] = len(pending)
        summary["files_not_processed"] += sum(len(regions[r]) for r in pending)
        summary["sources_failed"] += sum(len(mapped[region]) for region in pending)
        if follow_poll is not None:
            summary.update(follow=True, staging_shard_count=staging_count, pending_regions=pending)
        summary["stopped"] = stop.is_set() and (follow_poll is None or bool(pending))
        if stage and not summary["stopped"] and not summary["regions_failed"]:
            try:
                url, marker = stage_marker(plan, regions, mapped, index, count, product)
                publish_json(store, url, out / "stage_complete.json", marker, standard=True)
            except (OSError, ValueError) as exc:
                summary["marker_failed"] = str(exc)
                print(f"Stage completion marker: FAILED: {exc}", file=sys.stderr, flush=True)
        summary["wall_seconds"] = time.monotonic() - started
        write_json(out / "summary.json", summary)

    with ExitStack() as stack:
        purpose = "bulk_complete_file" if plan.get("all_regions") is True else "esa_selective_bulk"
        sessions = [stack.enter_context(new_session(purpose)) for _ in range(workers)] if stage else []
        if stage and purpose == "bulk_complete_file":
            bodies, _, _ = cached_index_bodies(out / "index", product)
            for session in sessions:
                if authorize_stage(session, product, bodies, stop) != regions:
                    raise IntegrityError("Stage inventory differs from the complete ESA manifest")
            if set(mapped) != set(regions) or any(mapped.values()):
                raise IntegrityError("Whole-product staging requires every region and no target selection")
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=workers))
        neighbour_args = {}
        if not stage and product.neighbours:
            if plan["selected"]["sources_without_region"]:
                raise IntegrityError("Cannot search for neighbours of GaiaSource targets with no indexed region")
            summary["neighbour_rows"] = 0
            try:
                with fetch_routed.private_workspace(out, prefix="esa-coordinates-", base=work_dir) as scratch:
                    sky = prepare_neighbour_index(
                        store, pool, workers, Path(scratch), regions, mapped, plan, index, count, stop)
            except TransferFailed:
                if not stop.is_set():
                    raise
                # The region loop below accounts for all unprocessed work and writes the stopped summary.
            else:
                neighbour_args = dict(sky=sky, neighbour_plan_sha=hashlib.sha256(json_bytes(plan)).hexdigest())

        def process(region, staged=None):
            files = regions[region][::-1] if reverse else regions[region]
            print(f"{action} {region}: {len(files)} files for {len(mapped[region])} sources", flush=True)
            with fetch_routed.private_workspace(out, prefix=f"esa-{region}-", base=work_dir) as scratch:
                try:
                    if stage:
                        return stage_region(store, pool, sessions, Path(scratch), region, files, stop)
                    return extract_region(store, pool, workers, Path(scratch), region, files, mapped[region],
                                          plan["index_sha256"], stop, staged, **neighbour_args)
                except (OSError, ValueError, pa.ArrowException) as exc:
                    return dict(region=region, status="FAILED", files=[], reason=str(exc)), False

        def batch():
            for region in names:
                if stop.is_set():
                    pending[region] = "Job stopped before processing"
                else:
                    yield region, *process(region)

        if follow_poll is None:
            results = batch()
        else:
            pending.update(dict.fromkeys(names, "Not checked before stop"))
            results = follow_regions(store, pool, regions, mapped, plan, stop, follow_poll, staging_count,
                                     pending, process)
        try:
            collect_results(results, summary, out, regions, mapped, stage)
        except Exception as exc:
            if follow_poll is not None and isinstance(exc, TransferFailed) and stop.is_set():
                print(f"{action}: {exc}", file=sys.stderr, flush=True)
            else:
                if follow_poll is not None:
                    save_summary()
                raise
    save_summary()
    print(json.dumps({k: v for k, v in summary.items() if k != "plan"}, sort_keys=True), flush=True)
    return 2 if summary["stopped"] else int(bool(summary["regions_failed"] or "marker_failed" in summary))


def collect_results(results, summary, out, regions, mapped, stage):
    phase = "stage" if stage else "extract"
    with AcquisitionProgress(f"esa_full/{phase}/regions", summary["regions_wanted"]) as progress:
        for region, receipt, resumed in results:
            record_region(summary, out, regions[region], mapped[region], region, receipt, resumed, stage)
            progress.complete(failed=receipt["status"] != "COMPLETE")


def record_region(summary, out, files, targets, region, receipt, resumed, stage):
    verified = [file for file in receipt["files"] if file["md5_verified"]]
    summary["files_verified"] += sum(f["status"] == "VERIFIED" for f in receipt["files"])
    summary["bytes_verified"] += sum(file["bytes"] for file in verified)
    summary["files_resumed"] += receipt.get("files_resumed", len(files) if resumed else 0)
    summary["files_failed"] += sum(f["status"] == "FAILED" for f in receipt["files"])
    summary["files_not_processed"] += len(files) - len(receipt["files"])
    if receipt["status"] == "COMPLETE":
        summary["regions_completed"] += 1
        summary["regions_resumed"] += int(resumed or receipt.get("files_resumed") == len(files))
        if stage:
            summary["sources_pending_extraction"] += len(targets)
        else:
            summary["sources_found"] += len(receipt["rows_per_source"])
            summary["sources_absent"] += len(receipt["targets_without_rows"])
            if "neighbour_rows" in receipt:
                summary["neighbour_rows"] += receipt["neighbour_rows"]
    else:
        summary["regions_failed"] += 1
        summary["sources_failed"] += len(targets)
        write_json(out / "failures" / f"{region}.json", receipt)
        print(f"{region}: FAILED: {receipt['reason']}", file=sys.stderr, flush=True)


def estimate(plan, regions, mapped, count, mbps, *, minutes=600, print_cost=True, spot=True):
    # Estimate one wave, not one charge per product.
    job = Job("esa-full", "true", "e2-standard-8", "europe-west3-a", f"{minutes}m", 200, DESTINATION, spot=spot)
    cost = estimate_cost(job)
    size = plan["selected"]["bytes"]
    shard_bytes = max(totals(regions, shard_names(regions, mapped, i, count))["bytes"] for i in range(count))
    day = size * Fraction(STANDARD_EUR_PER_GB_MONTH) / (10**9 * 30)
    if print_cost:
        print(f"VM and disk ceiling per {minutes}m wave: EUR {cost_ceiling(cost)} per VM, "
              f"EUR {cost_ceiling(count * cost)} total "
              f"({count} VMs, 200 GB disks). {price_note(job)}")
    print(f"Staging Standard europe-west3: EUR {cost_ceiling(day)}/day at full size "
          f"(assumed EUR {STANDARD_EUR_PER_GB_MONTH}/decimal GB per 30 days)")
    hours = shard_bytes / (mbps * 1e6 * 3600)
    rate = (f"at measured {mbps:.2f} MB/s per VM" if minutes == 600
            else f"if each VM sustains the local probe rate of {mbps:.2f} MB/s")
    print(f"ESA-only time {rate}: {size / (mbps * 1e6 * 3600):.2f} h on one VM, "
          f"{hours:.2f} h for the largest of {count} shards")
    print(f"Largest shard: {shard_bytes / 1e9:,.2f} GB, requires "
          f"{shard_bytes / (1e6 * minutes * 60):.2f} MB/s to finish in one {minutes}m wave before other work")
    return dict(wave_eur=cost_ceiling(count * cost), pricing=pricing(job), storage_eur_per_day=cost_ceiling(day),
                esa_hours_largest_shard=hours, esa_mb_per_second_per_vm=mbps, estimate_vms=count)


def product_out(out, product):
    return out if product == DEFAULT_PRODUCT else out / product.name


def product_indexes(args, product, targets, target_hash, pinned, store, stop, index, *, allow_fallback=False):
    snapshot = product_out(args.out, product) / "index"
    authenticate = args.action == "stage" and args.all_regions
    if args.dry_run:
        return load_indexes(snapshot, args.index_dir, product, stop=stop, authenticate=authenticate)
    if authenticate and args.index_dir is not None:
        # Even when a shared index already exists, reject a supplied cache that is not official.
        with new_session() as session:
            bodies, _, _ = cached_index_bodies(args.index_dir, product)
            authorize_stage(session, product, bodies, stop)
    snapshot.mkdir(parents=True, exist_ok=True)

    def check(regions, hashes):
        validate_pin(make_plan(target_hash, targets, regions, hashes, product,
                               all_regions=args.all_regions)[0], pinned)

    return shared_indexes(store, snapshot, stage=args.action == "stage", index=index, stop=stop,
                          cache=args.index_dir, check=check, product=product, allow_fallback=allow_fallback,
                          follow_poll=args.poll_seconds if args.follow else None, authenticate=authenticate)


def run_product(args, product, targets, target_hash, pinned, store, stop, index, count, estimate_vms, started,
                *, print_cost, indexes=None, staging_count=None):
    out = product_out(args.out, product)
    if product != DEFAULT_PRODUCT:
        print(f"Product: {product.name}", flush=True)
    if indexes is None:
        indexes = product_indexes(args, product, targets, target_hash, pinned, store, stop, index)
    regions, hashes = indexes
    plan, mapped, unmapped = make_plan(target_hash, targets, regions, hashes, product,
                                      all_regions=args.all_regions)
    validate_pin(plan, pinned)
    for label in ("official", "selected"):
        t = plan[label]
        print(f"{label}: {t['regions']:,} regions, {t['files']:,} files, {t['bytes']/1e9:,.1f} GB "
              f"({t['bytes']:,} bytes)", flush=True)
    if args.targets is not None:
        print(f"Targets: {len(targets):,} distinct source_ids, {len(unmapped):,} with no indexed region", flush=True)
    shard = totals(regions, shard_names(regions, mapped, index, count))
    print(f"Shard {index}/{count}: {shard['regions']:,} regions, {shard['files']:,} files, "
          f"{shard['bytes']/1e9:,.1f} GB", flush=True)
    write_json(out / "plan.json", plan)
    if args.dry_run:
        path = Path(__file__).resolve().parents[1] / "docs" / "esa_full_probe_20261205.json"
        probe = json.loads(path.read_bytes())["probe"]
        mbps = probe["bytes"] / probe["wall_seconds"] / 1e6
        if mbps != probe["mb_per_second"] or mbps <= 0:
            raise IntegrityError("Probe throughput does not match its saved measurement")
        minutes = 600 if product == DEFAULT_PRODUCT else 480
        write_json(out / "estimate.json", estimate(plan, regions, mapped, estimate_vms, mbps,
                                                   minutes=minutes, print_cost=print_cost, spot=args.spot))
        return 0
    if args.action == "extract" and not args.follow:
        if product.name in COMPLETE_STAGE_PRODUCTS:
            stage_plan, stage_mapped, _ = make_plan(None, [], regions, hashes, product, all_regions=True)
            require_stages(store, stage_plan, regions, stage_mapped, staging_count, product)
        else:
            require_stages(store, plan, regions, mapped, staging_count, product)
    return run(store, out, args.work_dir, action=args.action, regions=regions, mapped=mapped,
               unmapped=unmapped, workers=args.workers, index=index, count=count, plan=plan, stop=stop,
               started=started, product=product,
               follow_poll=args.poll_seconds if args.follow else None, staging_count=staging_count, order=args.order or "index")


def main(argv=None):
    from . import fetch_routed

    started = time.monotonic()
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("action", choices=("stage", "extract"))
    parser.add_argument("--product", choices=PRODUCTS, action="append",
                        help="ESA product (repeat to process in order, default EpochPhotometry)")
    parser.add_argument("--all-regions", action="store_true",
                        help="Stage every indexed ESA file (required for " + ", ".join(sorted(COMPLETE_STAGE_PRODUCTS)) + ")")
    target_options = parser.add_mutually_exclusive_group()
    target_options.add_argument("--targets", type=Path, help="Local Parquet with an int64 source_id")
    target_options.add_argument("--download-default-targets", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--out", type=Path, required=True, help="Local reports and saved ESA indexes")
    parser.add_argument("--work-dir", type=Path, help="Scratch filesystem, e.g. /dev/shm/esa, separate from --out")
    parser.add_argument("--workers", type=int, default=8, help="Concurrent full transfers per VM (default 8)")
    parser.add_argument("--order", choices=("index", "reverse"),
                        help="Stage only: traverse assigned regions and files in index or reverse order (default index)")
    parser.add_argument("--index-dir", type=Path, help="Reuse a locally saved index snapshot when initializing stage")
    parser.add_argument("--expect-plan", type=Path, help="Pin target Parquet, index hashes and plan totals")
    parser.add_argument("--dry-run", action="store_true", help="Save indexes and print the plan without data or GCS calls")
    parser.add_argument("--estimate-vms", type=int, help="Dry-run estimate only, defaults to SHARD_COUNT or 4")
    parser.add_argument("--on-demand", action="store_false", dest="spot",
                        help="Dry-run estimate only: use on-demand rates instead of Spot")
    parser.add_argument("--follow", action="store_true", help="Extract regions as complete staged receipts arrive")
    parser.add_argument("--poll-seconds", type=int, default=DEFAULT_POLL_SECONDS,
                        help="Follow poll interval in seconds (default: %(default)s)")
    parser.add_argument("--max-run-seconds", type=int, default=DEFAULT_MAX_RUN_SECONDS,
                        help="Follow wall-clock limit in seconds (default: %(default)s)")
    parser.add_argument("--staging-shard-count", type=int,
                        help="Number of staging shards, independent of extract workers (follow default: 4)")
    args = parser.parse_args(argv)
    if not args.spot and not args.dry_run:
        parser.error("--on-demand here is for --dry-run estimates only. Select provisioning at launch.")
    if args.all_regions and args.action != "stage":
        parser.error("--all-regions is for target-independent stage only")
    products = [PRODUCTS[name] for name in (args.product or [DEFAULT_PRODUCT.name])]
    uses_targets = args.targets is not None or args.download_default_targets
    for product in products:
        stage_required = product.name in STAGE_ONLY_PRODUCTS and args.action != "stage"
        invalid_stage = (product.name in COMPLETE_STAGE_PRODUCTS and args.action == "stage"
                         and (not args.all_regions or uses_targets))
        if stage_required or invalid_stage:
            parser.error(f"{product.name} requires stage --all-regions without --targets")
    if args.all_regions and uses_targets:
        parser.error("--all-regions is for target-independent stage only")
    if not uses_targets and not args.all_regions:
        parser.error("--targets is required unless staging with --all-regions")
    if args.download_default_targets and args.dry_run:
        parser.error("Set ESA_FULL_TARGETS to a local target Parquet for a dry-run")
    if args.order is not None and args.action != "stage":
        parser.error("--order is only available for stage")
    try:
        index, count = int(os.getenv("SHARD_INDEX", "0")), int(os.getenv("SHARD_COUNT", "1"))
        partition([], index, count)
        estimate_vms = args.estimate_vms if args.estimate_vms is not None else int(os.getenv("SHARD_COUNT", "4"))
        partition([], 0, estimate_vms)
        if ("SHARD_INDEX" in os.environ) != ("SHARD_COUNT" in os.environ):
            raise ValueError("Set SHARD_INDEX and SHARD_COUNT together")
        if args.workers < 1 or (not args.dry_run and args.work_dir is None):
            raise ValueError("Set positive --workers and supply --work-dir for execution")
        if args.work_dir is not None:
            args.work_dir = fetch_routed.workspace_base(args.work_dir, args.out)
        if args.index_dir is not None and not args.dry_run and args.action == "extract":
            raise ValueError("Extract must read the staged index snapshot")
        if args.follow and (args.action != "extract" or args.dry_run):
            raise ValueError("--follow is for extract execution only")
        if args.poll_seconds < 1 or args.max_run_seconds < 1:
            raise ValueError("Follow poll interval and wall-clock limit must be positive")
        if args.staging_shard_count is not None and args.action != "extract":
            raise ValueError("--staging-shard-count is for extract only")
        staging_count = args.staging_shard_count
        if staging_count is None:
            staging_count = 4 if args.follow else count
        partition([], 0, staging_count)
        if len(set(products)) != len(products):
            raise ValueError("Do not repeat the same --product")
        if len(products) > 1 and (args.index_dir is not None or args.expect_plan is not None):
            raise ValueError("--index-dir and --expect-plan apply to one product at a time")
        if args.follow and products != [DEFAULT_PRODUCT]:
            raise ValueError("--follow is for EpochPhotometry only")
        if any(product.name == "GaiaGap" for product in products) and (len(products) != 1 or count != 1):
            raise ValueError("Stage GaiaGap alone on one VM")
    except ValueError as exc:
        parser.error(str(exc))

    from tools.backup_manifest import OutputMembers, combined_output, staged_output

    per_product_files = (
        "plan.json", "estimate.json", "stage_complete.json", "summary.json", "tap_receipt.json",
        *(f"index/{name}" for name in (*INDEX_NAMES, INDEX_RECEIPT)),
    )
    layouts, diagnostics = [], []
    for product in products:
        region = {"CommandedScanLaw": r"rev[0-9]{5}-[0-9]{5}", "GaiaGap": "GaiaGap",
                  "SsoObservation": r"[0-9]{2}"}.get(product.name, r"[0-9A-F][0-3]{0,12}")
        failure = rf"failures/{region}\.json"
        prefix = "" if product == DEFAULT_PRODUCT else f"{re.escape(product.name)}/"
        members = OutputMembers(optional=per_product_files, patterns=(failure,))
        layouts.append(members if not prefix else members.under(product.name))
        diagnostics.extend(prefix + rule for rule in (r"plan\.json", r"summary\.json", failure))
    members = combined_output(*layouts)
    with (fetch_routed.private_workspace(args.out, args.index_dir, base=args.work_dir,
                                         prefix="esa-full-") as work,
          staged_output(args.out, members=members, diagnostics=tuple(diagnostics)) as output):
        args.work_dir, args.out = Path(work), output
        return run_selected(args, products, index=index, count=count,
                            estimate_vms=estimate_vms, staging_count=staging_count, started=started)


def run_selected(args, products, *, index, count, estimate_vms, staging_count, started):
    if args.download_default_targets:
        # The rebuild wrapper delegates the download so product selection is validated first.
        args.targets = args.work_dir / DEFAULT_TARGETS.name
        if not CloudStore().get(f"{BUCKET}/v1_release/inputs/{DEFAULT_TARGETS.name}", args.targets):
            raise IntegrityError("The default target roster is missing from the bucket")
    targets, target_hash = (read_targets(args.targets), sha(args.targets)) if args.targets is not None else ([], None)
    pinned = None
    if args.expect_plan is not None:
        raw = json.loads(args.expect_plan.read_bytes())
        if not isinstance(raw, dict):
            raise IntegrityError("Malformed --expect-plan")
        pinned = raw.get("plan", raw)
        if not isinstance(pinned, dict) or pinned.get("target_sha256") != target_hash:
            raise IntegrityError("Target Parquet SHA-256 differs from --expect-plan")
    interrupt = Event()
    limit = FollowDeadline(interrupt, started + args.max_run_seconds) if args.follow else None
    store, stop = CloudStore(limit), limit if limit is not None else interrupt
    old_handlers = {sig: signal.signal(sig, lambda *_: interrupt.set()) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        snapshots = {}
        if args.action == "stage" and not args.dry_run and products != [DEFAULT_PRODUCT]:
            # Finish index coordination before any product's data transfers can delay another shard.
            for product in products:
                if stop.is_set():
                    return 2
                try:
                    snapshots[product] = product_indexes(
                        args, product, targets, target_hash, pinned, store, stop, index, allow_fallback=True)
                except (egress.HTTPError, TransferFailed) as exc:
                    if stop.is_set():
                        return 2
                    # The verified index reader wraps terminal HTTP errors in TransferFailed.
                    http_error = exc if isinstance(exc, egress.HTTPError) else exc.__cause__
                    if (product.name != "GaiaGap" or pinned is not None or args.index_dir is not None
                            or not isinstance(http_error, egress.HTTPError)
                            or http_error.response is None or http_error.response.status_code != 404):
                        raise
                    args.work_dir.mkdir(parents=True, exist_ok=True)
                    receipt = stage_tap_gap(store, args.work_dir, product)
                    write_json(product_out(args.out, product) / "tap_receipt.json", receipt)
                    return 0
        status, estimated = 0, set()
        for product in products:
            if stop.is_set():
                return 2
            additional = product != DEFAULT_PRODUCT
            status = max(status, run_product(args, product, targets, target_hash, pinned, store, stop,
                                             index, count, estimate_vms,
                                             time.monotonic() if additional else started,
                                             print_cost=additional not in estimated,
                                             indexes=snapshots.get(product), staging_count=staging_count))
            estimated.add(additional)
        return status
    except TransferFailed as exc:
        if not args.follow or not stop.is_set():
            raise
        print(f"fetch_esa_full: {exc}", file=sys.stderr)
        return 2
    finally:
        for sig, handler in old_handlers.items():
            signal.signal(sig, handler)


def cli():
    try:
        return main()
    except (OSError, ValueError, egress.RequestException) as exc:
        print(f"fetch_esa_full: {exc}", file=sys.stderr)
        return 3
