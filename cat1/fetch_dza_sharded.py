"""Staged, sharded DZA run-list indexing and row fetching (closed until approved)."""

if __name__ == "__main__":
    from cat1.fetch_dza_sharded import main

    raise SystemExit(main())

import argparse
import base64
from collections import defaultdict
from contextlib import contextmanager
import hashlib
import io
import json
import math
from pathlib import Path, PurePosixPath
import re
import signal
import subprocess
import sys
import threading
from time import monotonic
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from cloud import launch as cloud_launch, shards as cloud_shards
from tools.backup_manifest import open_regular
from . import (AcquisitionProgress, dza_runlist, egress, fetch_bulk as bulk,
               fetch_dza as dza, fetch_dza_pilot as pilot, fetch_esa as esa, fetch_routed)


PRODUCTS = tuple(sorted(egress.DZA_PRODUCTS))
# Source: cloud/launch.py:64 (MAX_COUNT = 14, existing Compute Engine fleet bound).
MAX_SHARDS = cloud_launch.MAX_COUNT
# PROPOSED (rule 28, 2026-12-08): no source found in docs/PIPELINE.md, cloud/launch.py,
# cloud/shards.py, cat1/fetch_dza.py, or cat1/fetch_dza_pilot.py; bounded by MAX_SHARDS = 14;
# chosen before running on the full list.
DEFAULT_SHARD_COUNT = 8
# PROPOSED (rule 28, 2026-12-08): inherited from cat1/fetch_dza.py:46 DEFAULT_GB = 200;
# no source found for a per-shard DZA full-list byte cap in docs/PIPELINE.md or cloud/launch.py;
# chosen before running on the full list.
DEFAULT_MAX_BYTES_PER_SHARD = dza.DEFAULT_GB * esa.GB
# PROPOSED (rule 28, 2026-12-08): inherited from cloud/launch.py:775 default --max-eur = 2;
# no source found for a per-shard DZA cost cap in docs/PIPELINE.md or cloud/launch.py;
# chosen before running on the full list. No prices invented: rates are caller-supplied.
DEFAULT_MAX_COST_EUR_PER_SHARD = 2.0
# Rule 28 (principle 13, 2026-12-09): REQUEST_LOG_BATCH_RECORDS (K) and REQUEST_LOG_FLUSH_SECONDS (T)
# bound how many in-flight request-log attempts can remain un-flushed in GCS if a Spot VM terminates
# without running its SIGTERM shutdown flush (result-relevant: decides which requests could be missing
# from durable logs).
# Opened sources (2026-12-09):
#   1. Google Cloud Storage pricing (https://cloud.google.com/storage/pricing), section "Operation
#      charges": "For buckets located in a single region: Storage Class: Standard storage | Class A
#      operations, flat namespace (per 1,000 operations): $0.005". Section "Operations that fall into
#      each class": "JSON API or gRPC | Class A Operations: storage.*.insert".
#   2. Compute Engine Spot VMs (https://cloud.google.com/compute/docs/instances/spot), section
#      "Preemption process": "The shutdown period for Spot VMs is best effort and up to 30 seconds,
#      which is shorter than the shutdown period for other instances."
# Box measurement (2026-12-09, n=5 create-only gcloud storage cp uploads each to
# gs://your-gcs-bucket, europe-west3): 2.332 s median (490 B, 1 rec), 2.277 s median
# (24,500 B, 50 recs). One object per attempt (1.41M-1.70M reqs) would cost $7.04-$8.50 in Class A
# ops plus ~912-1,101 VM-hours (~201-242 EUR), breaching the 20 EUR G7 cap. Batches of K=200 / T=30 s
# cost ~$0.053-$0.060 in Class A ops and ~4.5-5.4 extra VM-hours (~1.0-1.2 EUR), keeping stage 2 well
# inside the 20 EUR G7 cap while bounding un-flushed hard-kill loss to <=200 attempts and <=30 s plus
# one request timeout (0 on graceful SIGTERM preemption flush, which completes in ~2.3-4.6 s inside
# the 30 s shutdown period).
# No source found for the specific numeric batch count 200 (searched 2026-12-09: GCS pricing page,
# GCP Spot VM docs, docs/PIPELINE.md, research/delegated_vote_20261209_g7.txt); both K=200 and T=30.0
# are PROPOSED values chosen after stage-1 index counts and before seeing any stage-2 row data.
REQUEST_LOG_BATCH_RECORDS = 200
REQUEST_LOG_FLUSH_SECONDS = 30.0

SCOPE_FULL = "full_run_list"
SCOPE_CANDIDATES_CONTROLS = "candidates_and_controls"
# ctlcov1: delta stage-1 index over only the listed control sources (no candidates), for control regions
# the full_run_list index never tiled; tools.dza_replan unions it with the full_run_list manifest.
SCOPE_CONTROLS_ONLY = "controls_only"
SCOPES = (SCOPE_FULL, SCOPE_CANDIDATES_CONTROLS, SCOPE_CONTROLS_ONLY)


class ShardCapStop(esa.VolumeStop):
    """Fail-closed stop when a shard would exceed its byte cap or cost cap."""


class _PreemptionStop(BaseException):
    """Internal signal unwind triggered by SIGTERM so pending request logs flush before exit."""


_sigterm_critical_depth = 0
_sigterm_deferred = False


@contextmanager
def _preemption_flush_guard(enabled, on_preempt):
    global _sigterm_deferred
    if not enabled or threading.current_thread() is not threading.main_thread():
        yield
        return

    def _on_sigterm(_signum, _frame):
        global _sigterm_deferred
        if _sigterm_critical_depth > 0:
            _sigterm_deferred = True
            return
        raise _PreemptionStop()

    _sigterm_deferred = False
    prev = signal.signal(signal.SIGTERM, _on_sigterm)
    try:
        yield
    except _PreemptionStop:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        _sigterm_deferred = False
        on_preempt()
        raise SystemExit(143)
    finally:
        signal.signal(signal.SIGTERM, prev)
        _sigterm_deferred = False


@contextmanager
def _block_sigterm():
    global _sigterm_critical_depth, _sigterm_deferred
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    has_mask = hasattr(signal, "pthread_sigmask")
    _sigterm_critical_depth += 1
    prev = None
    try:
        if has_mask:
            prev = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})
        yield
    finally:
        try:
            if prev is not None:
                signal.pthread_sigmask(signal.SIG_SETMASK, prev)
        finally:
            _sigterm_critical_depth -= 1
        if _sigterm_critical_depth == 0 and _sigterm_deferred:
            _sigterm_deferred = False
            raise _PreemptionStop()


_ATTEMPT_ID_RE = re.compile(r"[0-9a-f]{32}")


def _attempt_patterns(tile_id):
    base = re.escape(f"request_logs/{tile_id}-attempt-")
    return (
        re.compile(base + r"([0-9a-f]{32})\.open"),
        re.compile(base + r"([0-9a-f]{32})\.shutdown"),
        re.compile(base + r"([0-9a-f]{32})-b[0-9]{4,}-[0-9a-f]{16}\.jsonl"),
    )


class _RequestLogFlusher:
    """Create-only mid-tile and shutdown flusher for DZA stage-2 request logs."""

    def __init__(self, session, store, tile_id, *, batch_records, flush_seconds, clock,
                 manifest_sha256=None, plan_sha256=None, attempt_id=None):
        self.session, self.store, self.tile_id = session, store, tile_id
        self.batch_records, self.flush_seconds, self.clock = batch_records, flush_seconds, clock
        self.manifest_sha256, self.plan_sha256 = manifest_sha256, plan_sha256
        self.attempt_id = attempt_id or uuid4().hex
        if not isinstance(self.attempt_id, str) or not _ATTEMPT_ID_RE.fullmatch(self.attempt_id):
            raise ValueError(f"Invalid tile attempt_id: {self.attempt_id!r}")
        self.open_marker = f"request_logs/{self.tile_id}-attempt-{self.attempt_id}.open"
        self.shutdown_marker = f"request_logs/{self.tile_id}-attempt-{self.attempt_id}.shutdown"
        self.open_written = False
        self.shutdown_written = False
        self.cursor = session.dza_log_cursor()
        self.last_flush = clock()
        self.batches = []
        self.flushed_log_files = set()
        self._pending = []
        self._seq = 0

    def _batch_object(self, digest):
        return f"request_logs/{self.tile_id}-attempt-{self.attempt_id}-b{self._seq:04d}-{digest[:16]}.jsonl"

    def write_open_marker(self):
        raw = _canon_bytes(dict(
            version=1, tile_id=self.tile_id, attempt_id=self.attempt_id,
            manifest_sha256=self.manifest_sha256, plan_sha256=self.plan_sha256,
            log_batch_records=self.batch_records, log_flush_seconds=self.flush_seconds,
        ))
        with _block_sigterm():
            try:
                self.store.write_create_only(self.open_marker, raw)
            except FileExistsError:
                if self.store.read_bytes(self.open_marker) != raw:
                    raise ValueError(f"Conflicting create-only open marker {self.open_marker}")
            self.open_written = True
        return self.open_marker

    def write_shutdown_marker(self, *, signal_name="SIGTERM", reason="SIGTERM"):
        if not self.open_written or self.shutdown_written:
            return self.shutdown_marker if self.shutdown_written else None
        raw = _canon_bytes(dict(
            version=1, tile_id=self.tile_id, attempt_id=self.attempt_id,
            signal=signal_name, reason=reason,
            flushed_batch_count=len(self.batches),
            flushed_record_count=sum(b["count"] for b in self.batches),
            request_log_objects=list(self.batches),
        ))
        with _block_sigterm():
            try:
                self.store.write_create_only(self.shutdown_marker, raw)
            except FileExistsError:
                if self.store.read_bytes(self.shutdown_marker) != raw:
                    raise ValueError(f"Conflicting create-only shutdown marker {self.shutdown_marker}")
            self.shutdown_written = True
        return self.shutdown_marker

    def flush_if_due(self):
        pending = len(self._pending) + (self.session.dza_log_cursor() - self.cursor)
        if pending <= 0:
            return
        if pending >= self.batch_records or (self.clock() - self.last_flush) >= self.flush_seconds:
            self.flush()

    def flush(self):
        with _block_sigterm():
            records = self.session.dza_log_since(self.cursor)
            self.cursor = self.session.dza_log_cursor()
            if records:
                self._pending.extend(records)
            if not self._pending:
                self.last_flush = self.clock()
                return None
            raw = b"".join(_canon_bytes(dict(rec, log_file=name)) for name, rec in self._pending)
            digest = hashlib.sha256(raw).hexdigest()
            obj = self._batch_object(digest)
            try:
                self.store.write_create_only(obj, raw)
            except FileExistsError:
                if self.store.read_bytes(obj) != raw:
                    raise ValueError(f"Conflicting create-only request log object {obj}")
            count = len(self._pending)
            self.flushed_log_files.update(name for name, _ in self._pending)
            self._pending.clear()
            self.last_flush = self.clock()
            self._seq += 1
            entry = dict(object=obj, sha256=digest, bytes=len(raw), count=count)
            self.batches.append(entry)
            return entry


def require_large_index_approval():
    """Fail closed until DZA_LARGE_APPROVAL is pinned for stage 1 (index)."""
    if egress.DZA_LARGE_APPROVAL is None:
        raise egress.Denied(
            "DZA large index is disabled until DZA_LARGE_APPROVAL is pinned after owner go and reviews"
        )
    approval = egress.scoped_approval("dza_runlist_large")
    if approval.get("stage") != "index":
        raise egress.Denied("DZA stage 1 requires an index-stage approval")
    return approval


def require_large_rows_approval():
    """Fail closed until DZA_LARGE_ROWS_APPROVAL is pinned for stage 2 (rows)."""
    if egress.DZA_LARGE_ROWS_APPROVAL is None:
        raise egress.Denied(
            "DZA large rows is disabled until DZA_LARGE_ROWS_APPROVAL is pinned after stage-1 review and owner go"
        )
    approval = egress.scoped_approval("dza_runlist_large_rows")
    if approval.get("stage") != "rows":
        raise egress.Denied("DZA stage 2 requires a rows-stage approval")
    return approval


def _require_egress_session(session, expected_stage, *, _allow_fake_session_for_tests=False):
    if _allow_fake_session_for_tests:
        return
    if not isinstance(session, egress.Session):
        raise egress.Denied("DZA sharded runner requires an egress.Session")
    session.require_dza_large_stage(expected_stage)


def _canon_bytes(obj):
    return (json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")


def _safe_rel_path(name):
    parts = PurePosixPath(name).parts
    if not parts or name.startswith("/") or any(p in ("", ".", "..") or "\\" in p for p in parts):
        raise ValueError(f"Unsafe relative path: {name!r}")
    return parts


def _read_regular_bytes(root, rel_path):
    cur = Path(root)
    if cur.is_symlink():
        raise ValueError(f"Symlink root refused: {cur}")
    for part in _safe_rel_path(rel_path):
        cur = cur / part
        if cur.is_symlink():
            raise ValueError(f"Symlink path refused: {rel_path}")
    if not cur.is_file():
        raise FileNotFoundError(f"Missing regular file: {rel_path}")
    return cur.read_bytes()


def _write_create_only(path, raw):
    path = Path(path)
    if any(parent.is_symlink() for parent in (path, *path.parents)):
        raise ValueError(f"Symlink path refused: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as stream:
        stream.write(raw)


class LocalCheckpointStore:
    """Create-only local checkpoint store for offline tests and staging."""

    def __init__(self, root):
        self.root = Path(root)

    def read_bytes(self, name):
        try:
            return _read_regular_bytes(self.root, name)
        except FileNotFoundError:
            return None

    def write_create_only(self, name, data):
        _write_create_only(self.root.joinpath(*_safe_rel_path(name)), data)

    def list_prefix(self, prefix):
        if not isinstance(prefix, str) or not prefix:
            raise ValueError(f"Invalid listing prefix: {prefix!r}")
        trailing = prefix.endswith("/")
        parts = _safe_rel_path(prefix[:-1] if trailing else prefix)
        parent_parts, name_prefix = (parts, "") if trailing else (parts[:-1], parts[-1])
        cur = self.root
        if cur.is_symlink():
            raise ValueError(f"Symlink root refused: {cur}")
        for part in parent_parts:
            cur = cur / part
            if cur.is_symlink():
                raise ValueError(f"Symlink path refused: {prefix}")
            if not cur.exists():
                return []
        if not cur.is_dir():
            raise ValueError(f"Expected directory for prefix: {prefix}")
        found = []
        for child in sorted(cur.iterdir(), key=lambda p: p.name):
            if child.name.startswith(name_prefix):
                if child.is_symlink():
                    raise ValueError(f"Symlink path refused: {child}")
                if child.is_file():
                    found.append("/".join((*parent_parts, child.name)))
        return found


def _err_text(value):
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else (value or "")


_RESERVED_DZA_SUBDIRS = frozenset({"rosters", "pilot_claims"})


def _dza_checkpoint_prefix(value):
    prefix = cloud_launch.release_prefix(value)
    match = re.fullmatch(
        re.escape(f"{cloud_launch.BUCKET}/v1_release/dza/") + r"([a-zA-Z0-9][a-zA-Z0-9._-]*)",
        prefix,
    )
    if match and match.group(1) not in _RESERVED_DZA_SUBDIRS:
        return prefix
    return cloud_launch.shard_prefix(prefix)


class _DzaCheckpointStore(cloud_shards.Store):
    def __init__(self, run):
        self.root = f"{_dza_checkpoint_prefix(run)}/out/shards"
        self.executable = cloud_shards.gcloud()


class BucketCheckpointStore:
    """Create-only GCS bucket checkpoint store backed by cloud.shards.Store."""

    def __init__(self, run_prefix):
        self.store = _DzaCheckpointStore(run_prefix)

    def read_bytes(self, name):
        _safe_rel_path(name)
        with fetch_routed.private_workspace(prefix="dza-ckpt-get-") as tmp:
            target = Path(tmp) / "obj.bin"
            return target.read_bytes() if self.store.get(name, target) else None

    def write_create_only(self, name, data):
        _safe_rel_path(name)
        with fetch_routed.private_workspace(prefix="dza-ckpt-put-") as tmp:
            source = Path(tmp) / "obj.bin"
            source.write_bytes(data)
            try:
                self.store.put(name, source, capture_output=True)
            except subprocess.CalledProcessError as exc:
                if re.search(r"\b412\b", _err_text(exc.stderr) + "\n" + _err_text(exc.output)):
                    raise FileExistsError(f"Bucket checkpoint already exists: {name}") from exc
                raise

    def list_prefix(self, prefix):
        if not isinstance(prefix, str) or not prefix:
            raise ValueError(f"Invalid listing prefix: {prefix!r}")
        _safe_rel_path(prefix[:-1] if prefix.endswith("/") else prefix)
        pattern = f"{self.store.root}/{prefix}*"
        command = cloud_shards.storage_command(self.store.executable, "ls", pattern)
        result = cloud_shards.subprocess.run(command, capture_output=True, encoding="utf-8")
        if result.returncode:
            if cloud_shards.missing_part(result.stderr.replace("(gcloud.storage.ls)", "(gcloud.storage.cp)"), pattern):
                return []
            raise OSError(f"Could not list bucket prefix {pattern}: {result.stderr.strip()}")
        root_prefix = self.store.root + "/"
        found = []
        for line in result.stdout.splitlines():
            url = line.strip()
            if not url or url.endswith("/"):
                continue
            if not url.startswith(root_prefix):
                raise ValueError(f"Unexpected bucket listing entry: {url!r}")
            rel = url[len(root_prefix):]
            _safe_rel_path(rel)
            if rel.startswith(prefix):
                found.append(rel)
        return sorted(found)


class ShardRanges(dza.Ranges):
    """DZA range reader enforcing both a byte cap and a wall-plus-byte cost cap."""

    def __init__(self, session, max_bytes, *, max_cost_eur, eur_per_hour, eur_per_gb, clock=monotonic):
        if (type(max_bytes) is not int or max_bytes <= 0
                or not math.isfinite(max_cost_eur) or max_cost_eur <= 0
                or any(not math.isfinite(r) or r < 0 for r in (eur_per_hour, eur_per_gb))):
            raise ValueError("Invalid shard byte cap, cost cap, or costing rates")
        super().__init__(session, max_bytes)
        self.max_cost_eur, self.eur_per_hour, self.eur_per_gb = max_cost_eur, eur_per_hour, eur_per_gb
        self.clock, self.started = clock, clock()
        self.on_before_request = None
        self.on_request_done = None

    def current_cost(self, extra_bytes=0):
        return pilot.cost_eur(max(0.0, self.clock() - self.started), self.charged + extra_bytes,
                              self.eur_per_hour, self.eur_per_gb)

    def check_caps(self, extra_bytes=0):
        if self.charged + extra_bytes > self.maximum:
            raise ShardCapStop(f"DZA shard byte cap exceeded ({self.charged + extra_bytes} > {self.maximum})")
        cost = self.current_cost(extra_bytes)
        if cost > self.max_cost_eur:
            raise ShardCapStop(f"DZA shard cost cap exceeded ({cost:.6f} > {self.max_cost_eur:.6f} EUR)")

    def request(self, url, start, end, size=None):
        self.check_caps(end - start + 1)
        if self.on_before_request is not None:
            self.on_before_request()
        result = super().request(url, start, end, size=size)
        if self.on_request_done is not None:
            self.on_request_done()
        return result


def load_scope_sources(scope, run_list_path, *, controls_path=None):
    """Resolve source IDs for either the full run list or fixed candidates plus controls."""
    if scope not in SCOPES:
        raise ValueError(f"Unknown DZA large-run scope: {scope!r}")
    rl = dza_runlist.read(run_list_path)
    if scope == SCOPE_FULL:
        if controls_path is not None:
            raise ValueError("controls_path is only permitted for candidates_and_controls scope")
        return tuple(sorted(rl.strata)), dict(scope=scope, run_list_sha256=rl.sha256, source_count=len(rl.strata))
    if controls_path is None:
        raise ValueError(f"{scope} scope requires controls_path")
    cpath = Path(controls_path).absolute()
    with open_regular(Path(cpath.anchor), cpath.relative_to(cpath.anchor).as_posix()) as stream:
        raw = stream.read()
    pf = pq.ParquetFile(io.BytesIO(raw))
    if "source_id" not in pf.schema_arrow.names or pf.schema_arrow.field("source_id").type != pa.int64():
        raise ValueError("Controls Parquet requires an int64 source_id column")
    controls = set()
    for sid in pf.read(columns=["source_id"])["source_id"].to_pylist():
        if type(sid) is not int or not 0 < sid < 12 << 59:
            raise ValueError(f"Invalid control source_id: {sid!r}")
        controls.add(sid)
    if not controls:
        raise ValueError("Controls Parquet must contain at least one source_id")
    if scope == SCOPE_CONTROLS_ONLY:
        return tuple(sorted(controls)), dict(scope=scope, run_list_sha256=rl.sha256,
                                             controls_sha256=hashlib.sha256(raw).hexdigest(),
                                             controls_count=len(controls), source_count=len(controls))
    combined = tuple(sorted(rl.candidates | controls))
    meta = dict(scope=scope, run_list_sha256=rl.sha256, controls_sha256=hashlib.sha256(raw).hexdigest(),
                candidates_count=len(rl.candidates), controls_count=len(controls), source_count=len(combined))
    return combined, meta


class _CaptureFooterRanges:
    """Capture the exact trailer and footer bytes read by cat1.fetch_dza.member_plan."""

    def __init__(self, inner):
        self.inner, self.reads = inner, []

    @property
    def used(self):
        return self.inner.used

    def read(self, url, start, length, size):
        body = self.inner.read(url, start, length, size)
        self.reads.append(body)
        return body


def _row_group_metrics(metadata, number, product, schema_error):
    columns = {"source_id"} if schema_error else set(esa.SCHEMAS[product].names)
    group = metadata.row_group(number)
    chunks = [group.column(i) for i in range(group.num_columns)
              if group.column(i).path_in_schema.split(".")[0] in columns]
    proj_bytes = sum(chunk.total_compressed_size for chunk in chunks)
    reqs = sum((chunk.total_compressed_size + dza.MAX_RANGE - 1) // dza.MAX_RANGE
               for chunk in chunks if chunk.total_compressed_size > 0)
    return proj_bytes, reqs


def _plan_member(ranges, tile, total, member, ids):
    capture = _CaptureFooterRanges(ranges)
    plan = dza.member_plan(capture, tile, total, member, ids)
    if len(capture.reads) != 2:
        raise ValueError(f"Unexpected footer read count for {member.name}")
    footer_raw = capture.reads[1] + capture.reads[0]
    row_groups = []
    for number, (possible, probe) in sorted(plan.groups.items()):
        proj_bytes, reqs = _row_group_metrics(plan.metadata, number, tile.product, plan.schema_error)
        row_groups.append(dict(row_group=number, sources=list(possible), probe=bool(probe),
                               projected_bytes=proj_bytes, requests=reqs))
    return dict(name=member.name, offset=member.offset, size=member.size, data_end=plan.data_end,
                schema_error=plan.schema_error, source_id_valid=plan.source_id_valid,
                footer_b64=base64.b64encode(footer_raw).decode("ascii"), row_groups=row_groups)


def assign_shards(tile_entries, shard_count):
    """Deterministically assign whole tiles to N shards by projected bytes (no tile split)."""
    if type(shard_count) is not int or not 1 <= shard_count <= MAX_SHARDS:
        raise ValueError(f"shard_count must be between 1 and {MAX_SHARDS}")
    loads, buckets = [0] * shard_count, [[] for _ in range(shard_count)]
    for entry in sorted(tile_entries, key=lambda item: (-item["projected_bytes"], item["tile_id"])):
        target = min(range(shard_count), key=lambda idx: (loads[idx], idx))
        loads[target] += entry["projected_bytes"]
        buckets[target].append(entry["tile_id"])
        entry["shard"] = target
    return {str(idx): sorted(tile_ids) for idx, tile_ids in enumerate(buckets)}


def _plan_entry(tile_id, tile, plan_rel, plan_raw, plan_doc, index_bytes_read):
    tile_rgs = sum(len(m["row_groups"]) for m in plan_doc["members"])
    tile_probe_rgs = sum(1 for m in plan_doc["members"] for rg in m["row_groups"] if rg["probe"])
    return dict(
        tile_id=tile_id, tile=tile.stem, product=tile.product, region=tile.region,
        plan_file=plan_rel, plan_sha256=hashlib.sha256(plan_raw).hexdigest(),
        sources_count=len(plan_doc["sources"]), unique_row_groups=tile_rgs,
        probe_row_groups=tile_probe_rgs, projected_bytes=plan_doc["projected_bytes"],
        projected_requests=plan_doc["projected_requests"], index_bytes_read=index_bytes_read,
    )


def _verify_plan_checkpoint(store, ckpt_raw, tile_id, tile, selected):
    ckpt = json.loads(ckpt_raw, object_pairs_hook=egress.unique_fields)
    expected_sources_sha = hashlib.sha256(_canon_bytes(selected)).hexdigest()
    plan_rel = f"plans/{tile_id}.plan.json"
    if (ckpt.get("version") != 1 or ckpt.get("stage") != "index" or ckpt.get("tile_id") != tile_id
            or ckpt.get("product") != tile.product or ckpt.get("region") != tile.region
            or ckpt.get("plan_file") != plan_rel or ckpt.get("sources_sha256") != expected_sources_sha
            or type(ckpt.get("index_bytes_read")) is not int or ckpt["index_bytes_read"] < 0):
        raise ValueError(f"Plan checkpoint metadata mismatch for {tile_id}")
    plan_raw = store.read_bytes(plan_rel)
    if plan_raw is None:
        raise ValueError(f"Missing plan file for checkpointed tile {tile_id}")
    if (len(plan_raw) != ckpt.get("plan_bytes")
            or hashlib.sha256(plan_raw).hexdigest() != ckpt.get("plan_sha256")):
        raise ValueError(f"Plan file hash mismatch for {tile_id}")
    plan_doc = json.loads(plan_raw, object_pairs_hook=egress.unique_fields)
    if (plan_doc.get("version") != 1 or plan_doc.get("product") != tile.product
            or plan_doc.get("region") != tile.region or plan_doc.get("tile") != tile.stem
            or plan_doc.get("url") != tile.url or plan_doc.get("sources") != selected):
        raise ValueError(f"Plan file content mismatch for {tile_id}")
    entry = _plan_entry(tile_id, tile, plan_rel, plan_raw, plan_doc, ckpt["index_bytes_read"])
    if (entry["projected_bytes"] != ckpt.get("projected_bytes")
            or entry["projected_requests"] != ckpt.get("projected_requests")
            or entry["unique_row_groups"] != ckpt.get("unique_row_groups")
            or entry["probe_row_groups"] != ckpt.get("probe_row_groups")):
        raise ValueError(f"Plan checkpoint metrics mismatch for {tile_id}")
    return entry


def _validate_tile_worker(tile_worker, tile_workers):
    if (tile_worker is None) != (tile_workers is None):
        raise ValueError("--tile-worker and --tile-workers must be provided together")
    if tile_worker is None:
        return False
    if (type(tile_worker) is not int or type(tile_workers) is not int
            or tile_workers < 1 or not 0 <= tile_worker < tile_workers):
        raise ValueError("tile_worker and tile_workers must satisfy 0 <= tile_worker < tile_workers")
    return True


def stage_index(session, ids, store, *, shard_count=DEFAULT_SHARD_COUNT,
                max_bytes=DEFAULT_MAX_BYTES_PER_SHARD, max_cost_eur=DEFAULT_MAX_COST_EUR_PER_SHARD,
                eur_per_hour, eur_per_gb, scope=SCOPE_FULL, scope_meta=None, clock=monotonic,
                tile_worker=None, tile_workers=None, _allow_fake_session_for_tests=False):
    """Stage 1: read region inventory, tar indexes, and Parquet footers; write resumable tile plans.

    Projected byte totals are exact when Parquet row-group statistics are present and an upper
    bound when row groups lack statistics and must be probed (counted in probe_row_groups).
    """
    require_large_index_approval()
    _require_egress_session(session, "index", _allow_fake_session_for_tests=_allow_fake_session_for_tests)
    if scope not in SCOPES:
        raise ValueError("Invalid stage_index scope")
    worker_mode = _validate_tile_worker(tile_worker, tile_workers)
    unique_ids = sorted(set(ids))
    if not unique_ids or any(type(sid) is not int or not 0 < sid < 12 << 59 for sid in unique_ids):
        raise ValueError("stage_index requires non-empty valid Gaia source IDs")
    store = store if hasattr(store, "read_bytes") and hasattr(store, "write_create_only") else LocalCheckpointStore(store)
    ranges = ShardRanges(
        session, max_bytes, max_cost_eur=max_cost_eur,
        eur_per_hour=eur_per_hour, eur_per_gb=eur_per_gb, clock=clock,
    )
    ranges.select(PRODUCTS[0], unique_ids)
    before_inv = ranges.used
    inventory = dza.regions(ranges)
    inventory_bytes = ranges.used - before_inv
    by_region = defaultdict(list)
    for sid in unique_ids:
        region = bulk.longest_region(sid, inventory)
        if region is None:
            raise ValueError(f"Source {sid} has no matching DZA region in inventory")
        by_region[region].append(sid)

    all_tiles = [(product, region, selected)
                 for product in PRODUCTS
                 for region, selected in sorted(by_region.items())]
    work_tiles = ([item for pos, item in enumerate(all_tiles) if pos % tile_workers == tile_worker]
                  if worker_mode else all_tiles)
    phase = f"dza/sharded-index-{tile_worker}" if worker_mode else "dza/sharded-index"
    tile_entries, completed_tiles, skipped_tiles = [], [], []
    with AcquisitionProgress(phase, len(work_tiles)) as progress:
        for product, region, selected in work_tiles:
            tile, tile_id = dza.Tile(product, region), f"{product}-{region}"
            plan_rel = f"plans/{tile_id}.plan.json"
            ckpt_rel = f"plans/{tile_id}.ckpt.json"
            existing_ckpt = store.read_bytes(ckpt_rel)
            if existing_ckpt is not None:
                tile_entries.append(_verify_plan_checkpoint(store, existing_ckpt, tile_id, tile, selected))
                skipped_tiles.append(tile_id)
                progress.complete()
                continue
            ranges.check_caps(0)
            ranges.select(product, selected)
            before_tile = ranges.used
            total, members = dza.validate_index(dza.tar_index(ranges, tile), tile)
            planned = [_plan_member(ranges, tile, total, member, selected) for member in members]
            tile_index_bytes = ranges.used - before_tile
            tile_bytes = sum(rg["projected_bytes"] for m in planned for rg in m["row_groups"])
            tile_reqs = sum(rg["requests"] for m in planned for rg in m["row_groups"])
            tile_probe_rgs = sum(1 for m in planned for rg in m["row_groups"] if rg["probe"])
            plan_doc = dict(
                version=1, tile=tile.stem, product=product, region=region, url=tile.url,
                tile_size=total, sources=selected, members=planned,
                projected_bytes=tile_bytes, projected_requests=tile_reqs,
                probe_row_groups=tile_probe_rgs,
            )
            plan_raw = _canon_bytes(plan_doc)
            try:
                store.write_create_only(plan_rel, plan_raw)
            except FileExistsError:
                if store.read_bytes(plan_rel) != plan_raw:
                    raise ValueError(f"Conflicting create-only plan file {plan_rel}")
            entry = _plan_entry(tile_id, tile, plan_rel, plan_raw, plan_doc, tile_index_bytes)
            ckpt_doc = dict(
                version=1, stage="index", tile_id=tile_id, product=product, region=region,
                plan_file=plan_rel, plan_sha256=entry["plan_sha256"], plan_bytes=len(plan_raw),
                sources_sha256=hashlib.sha256(_canon_bytes(selected)).hexdigest(),
                unique_row_groups=entry["unique_row_groups"], probe_row_groups=entry["probe_row_groups"],
                projected_bytes=tile_bytes, projected_requests=tile_reqs,
                index_bytes_read=tile_index_bytes,
            )
            try:
                store.write_create_only(ckpt_rel, _canon_bytes(ckpt_doc))
            except FileExistsError:
                existing_ckpt = store.read_bytes(ckpt_rel)
                if existing_ckpt is None:
                    raise ValueError(f"Missing create-only checkpoint {ckpt_rel}")
                existing_entry = _verify_plan_checkpoint(store, existing_ckpt, tile_id, tile, selected)
                if existing_entry["plan_sha256"] != entry["plan_sha256"]:
                    raise ValueError(f"Conflicting create-only checkpoint {ckpt_rel}")
                tile_entries.append(existing_entry)
                skipped_tiles.append(tile_id)
                progress.complete()
                continue
            tile_entries.append(entry)
            completed_tiles.append(tile_id)
            progress.complete()

    if worker_mode:
        return dict(
            version=1, stage="index_worker", status="COMPLETE", scope=scope,
            scope_meta=scope_meta or {}, source_count=len(unique_ids),
            region_count=len(by_region), tile_worker=tile_worker, tile_workers=tile_workers,
            total_tiles=len(all_tiles), tile_count=len(tile_entries),
            completed_tiles=completed_tiles, skipped_tiles=skipped_tiles,
            index_bytes_read=inventory_bytes + sum(t["index_bytes_read"] for t in tile_entries),
        )

    shards = assign_shards(tile_entries, shard_count)
    probe_total = sum(t["probe_row_groups"] for t in tile_entries)
    manifest = dict(
        version=1, stage="index", scope=scope, scope_meta=scope_meta or {}, source_count=len(unique_ids),
        region_count=len(by_region), regions=sorted(inventory), tile_count=len(tile_entries),
        unique_row_groups=sum(t["unique_row_groups"] for t in tile_entries),
        probe_row_groups=probe_total,
        projected_bytes=sum(t["projected_bytes"] for t in tile_entries),
        projected_bytes_bound="upper_bound" if probe_total > 0 else "exact",
        projected_requests=sum(t["projected_requests"] for t in tile_entries),
        index_bytes_read=inventory_bytes + sum(t["index_bytes_read"] for t in tile_entries),
        column_set_sha256=esa.dza_column_set_hash(),
        shard_count=shard_count, shards=shards, tiles=tile_entries,
    )
    manifest_raw = _canon_bytes(manifest)
    try:
        store.write_create_only("index_manifest.json", manifest_raw)
    except FileExistsError:
        if store.read_bytes("index_manifest.json") != manifest_raw:
            raise ValueError("Conflicting create-only index_manifest.json")
    return dict(manifest, skipped_tiles=skipped_tiles)


def _reconstruct_member_plans(plan_doc):
    plans = []
    for item in plan_doc["members"]:
        footer_raw = base64.b64decode(item["footer_b64"].encode("ascii"), validate=True)
        metadata = pq.read_metadata(pa.BufferReader(b"PAR1" + footer_raw))
        groups = {}
        for rg in item["row_groups"]:
            num = rg["row_group"]
            if type(num) is not int or num < 0 or num in groups:
                raise ValueError(f"Duplicate or invalid row_group {num!r} in plan")
            groups[num] = (list(rg["sources"]), bool(rg["probe"]))
        member = dza.Member(item["name"], item["offset"], item["size"])
        plans.append(dza.MemberPlan(
            member, metadata, item["data_end"], groups, item["schema_error"], bool(item["source_id_valid"]), 0
        ))
    return plans


def _verify_plan_projected_bytes(tile_id, product, plan_doc, entry, member_plans):
    """Fail closed before HTTP if footer_b64 projected bytes under current esa.SCHEMAS disagree with the plan."""
    target_cols = set(esa.SCHEMAS[product].names)
    optional_cols = set(esa.EPOCH_OPTIONAL.get(product, ()))
    recomputed = 0
    for mp in member_plans:
        schema_names = set(mp.metadata.schema.to_arrow_schema().names)
        missing = sorted(target_cols - optional_cols - schema_names)
        if missing and not mp.schema_error:
            raise egress.Denied(
                f"Plan {tile_id}/{mp.member.name} footer is missing required {product} columns {missing}"
            )
        recomputed += dza.projected_bytes(mp, product)
    if recomputed != plan_doc.get("projected_bytes") or recomputed != entry.get("projected_bytes"):
        raise egress.Denied(
            f"Plan {tile_id} projected_bytes ({plan_doc.get('projected_bytes')}) differs from "
            f"footer_b64 recomputation under current esa.SCHEMAS ({recomputed})"
        )


def _has_non_null_value(value):
    if value is None:
        return False
    if isinstance(value, list):
        return any(item is not None for item in value)
    return True


def _check_ast_stage2_payload(tile_id, product, rows):
    """M-r441-2: stop if any of the 6 AST_STAGE2_COLUMNS is null in every row of the payload."""
    if product != "ast" or not rows:
        return False
    all_null = [
        col for col in esa.AST_STAGE2_COLUMNS
        if not any(_has_non_null_value(row.get(col)) for row in rows)
    ]
    if all_null:
        raise ValueError(
            f"AST stage-2 payload gate failed on {tile_id}: columns null in every row "
            f"({len(rows)} rows): {all_null}"
        )
    return True


def _parse_json_object(raw, label):
    try:
        doc = json.loads(raw, object_pairs_hook=egress.unique_fields)
    except (UnicodeDecodeError, ValueError) as exc:
        raise ValueError(f"Invalid JSON in {label}") from exc
    if not isinstance(doc, dict):
        raise ValueError(f"Expected JSON object in {label}")
    return doc


def _verify_request_log_batch_bytes(tile_id, obj, raw, seen_log_files):
    try:
        lines = raw.decode("utf-8").splitlines()
    except UnicodeDecodeError as exc:
        raise ValueError(f"Durable request log encoding invalid for {tile_id}") from exc
    for line in lines:
        rec = _parse_json_object(line, f"durable request log {obj}")
        log_file = rec.get("log_file")
        if (rec.get("dza_stage") != "rows" or not isinstance(log_file, str)
                or not log_file or log_file in seen_log_files):
            raise ValueError(f"Durable request log record invalid or duplicated for {tile_id}")
        seen_log_files.add(log_file)
    return dict(object=obj, sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw), count=len(lines))


def _verify_request_log_batches(store, tile_id, batches, expected_bytes, expected_count,
                                seen_log_files, *, obj_prefix=None):
    prefix = obj_prefix or f"request_logs/{tile_id}-"
    seen_objs, total_bytes, total_count = set(), 0, 0
    for batch in batches:
        if (type(batch) is not dict or set(batch) != {"object", "sha256", "bytes", "count"}
                or not isinstance(batch["object"], str)
                or not batch["object"].startswith(prefix) or not batch["object"].endswith(".jsonl")
                or batch["object"] in seen_objs
                or not isinstance(batch["sha256"], str) or not egress.HEX_SHA256.fullmatch(batch["sha256"])
                or type(batch["bytes"]) is not int or batch["bytes"] < 0
                or type(batch["count"]) is not int or batch["count"] < 0):
            raise ValueError(f"Checkpoint request log batch metadata mismatch for {tile_id}")
        seen_objs.add(batch["object"])
        reqlog_raw = store.read_bytes(batch["object"])
        if reqlog_raw is None:
            raise ValueError(f"Missing durable request log for {tile_id}")
        if len(reqlog_raw) != batch["bytes"] or hashlib.sha256(reqlog_raw).hexdigest() != batch["sha256"]:
            raise ValueError(f"Durable request log hash mismatch for {tile_id}")
        verified = _verify_request_log_batch_bytes(tile_id, batch["object"], reqlog_raw, seen_log_files)
        if verified["count"] != batch["count"]:
            raise ValueError(f"Durable request log count mismatch for {tile_id}")
        total_bytes += batch["bytes"]
        total_count += batch["count"]
    if total_bytes != expected_bytes or total_count != expected_count:
        raise ValueError(f"Durable request log totals mismatch for {tile_id}")


def _verify_open_marker(store, tile_id, attempt_id, open_obj):
    raw = store.read_bytes(open_obj)
    if raw is None:
        raise ValueError(f"Missing prior interrupted attempt open marker {open_obj}")
    doc = _parse_json_object(raw, f"prior interrupted attempt open marker {open_obj}")
    if (doc.get("version") != 1 or doc.get("tile_id") != tile_id or doc.get("attempt_id") != attempt_id
            or type(doc.get("log_batch_records")) is not int or doc["log_batch_records"] < 1):
        raise ValueError(f"Invalid prior interrupted attempt open marker {open_obj}")
    return doc


def _valid_shutdown_cause(doc):
    sig, reason = doc.get("signal"), doc.get("reason")
    if sig == "SIGTERM":
        return reason in (None, "SIGTERM")
    if sig is None:
        return isinstance(reason, str) and reason.startswith("exception:") and len(reason) > len("exception:")
    return False


def _verify_shutdown_marker(store, tile_id, attempt_id, shut_obj, verified_batches):
    raw = store.read_bytes(shut_obj)
    if raw is None:
        raise ValueError(f"Missing prior interrupted attempt shutdown marker {shut_obj}")
    doc = _parse_json_object(raw, f"prior interrupted attempt shutdown marker {shut_obj}")
    recorded = doc.get("request_log_objects")
    if (doc.get("version") != 1 or doc.get("tile_id") != tile_id or doc.get("attempt_id") != attempt_id
            or not _valid_shutdown_cause(doc) or type(recorded) is not list
            or any(type(b) is not dict or not isinstance(b.get("object"), str) for b in recorded)
            or doc.get("flushed_batch_count") != len(verified_batches)
            or doc.get("flushed_record_count") != sum(b["count"] for b in verified_batches)
            or sorted(recorded, key=lambda b: b["object"]) != sorted(verified_batches, key=lambda b: b["object"])):
        raise ValueError(f"Invalid prior interrupted attempt shutdown marker {shut_obj}")
    return doc


def _collect_prior_interrupted_attempts(store, tile_id, current_attempt_id, seen_log_files):
    open_re, shut_re, batch_re = _attempt_patterns(tile_id)
    opens, shuts, batches_by_attempt = {}, {}, defaultdict(list)
    for obj in store.list_prefix(f"request_logs/{tile_id}-"):
        if match := open_re.fullmatch(obj):
            opens[match[1]] = obj
        elif match := shut_re.fullmatch(obj):
            shuts[match[1]] = obj
        elif match := batch_re.fullmatch(obj):
            batches_by_attempt[match[1]].append(obj)
        else:
            raise ValueError(f"Unexpected request log object for {tile_id}: {obj}")
    orphan_ids = (set(shuts) | set(batches_by_attempt)) - set(opens)
    if orphan_ids:
        raise ValueError(f"Orphan prior interrupted attempt artifacts without open marker for {tile_id}")
    prior = []
    for aid in sorted(a for a in opens if a != current_attempt_id):
        open_obj = opens[aid]
        open_doc = _verify_open_marker(store, tile_id, aid, open_obj)
        verified_batches = []
        for batch_obj in sorted(batches_by_attempt[aid]):
            raw = store.read_bytes(batch_obj)
            if raw is None:
                raise ValueError(f"Missing prior interrupted attempt request log {batch_obj}")
            verified_batches.append(_verify_request_log_batch_bytes(tile_id, batch_obj, raw, seen_log_files))
        shut_obj = shuts.get(aid)
        if shut_obj is not None:
            _verify_shutdown_marker(store, tile_id, aid, shut_obj, verified_batches)
            shutdown_recorded, loss_bound = True, 0
        else:
            shutdown_recorded, loss_bound = False, open_doc["log_batch_records"]
        prior.append(dict(
            tile_id=tile_id, attempt_id=aid, open_marker=open_obj, shutdown_marker=shut_obj,
            shutdown_flush_recorded=shutdown_recorded, request_log_objects=verified_batches,
            request_log_bytes=sum(b["bytes"] for b in verified_batches),
            request_log_count=sum(b["count"] for b in verified_batches),
            unflushed_loss_bound=loss_bound,
        ))
    return prior


_PRIOR_ATTEMPT_KEYS = frozenset({
    "tile_id", "attempt_id", "open_marker", "shutdown_marker", "shutdown_flush_recorded",
    "request_log_objects", "request_log_bytes", "request_log_count", "unflushed_loss_bound",
})


def _verify_prior_interrupted_attempts(store, tile_id, prior, seen_log_files):
    if type(prior) is not list:
        raise ValueError(f"Checkpoint prior_interrupted_attempts mismatch for {tile_id}")
    seen_aids = set()
    for item in prior:
        if (type(item) is not dict or set(item) != _PRIOR_ATTEMPT_KEYS
                or item["tile_id"] != tile_id or not isinstance(item["attempt_id"], str)
                or not _ATTEMPT_ID_RE.fullmatch(item["attempt_id"]) or item["attempt_id"] in seen_aids
                or type(item["request_log_objects"]) is not list
                or type(item["request_log_bytes"]) is not int or item["request_log_bytes"] < 0
                or type(item["request_log_count"]) is not int or item["request_log_count"] < 0
                or type(item["shutdown_flush_recorded"]) is not bool
                or type(item["unflushed_loss_bound"]) is not int or item["unflushed_loss_bound"] < 0):
            raise ValueError(f"Checkpoint prior interrupted attempt metadata mismatch for {tile_id}")
        aid = item["attempt_id"]
        seen_aids.add(aid)
        if item["open_marker"] != f"request_logs/{tile_id}-attempt-{aid}.open":
            raise ValueError(f"Checkpoint prior interrupted attempt open marker mismatch for {tile_id}")
        open_doc = _verify_open_marker(store, tile_id, aid, item["open_marker"])
        _verify_request_log_batches(
            store, tile_id, item["request_log_objects"], item["request_log_bytes"],
            item["request_log_count"], seen_log_files,
            obj_prefix=f"request_logs/{tile_id}-attempt-{aid}-b",
        )
        if item["shutdown_flush_recorded"]:
            if item["shutdown_marker"] != f"request_logs/{tile_id}-attempt-{aid}.shutdown":
                raise ValueError(f"Checkpoint prior interrupted attempt shutdown marker mismatch for {tile_id}")
            _verify_shutdown_marker(store, tile_id, aid, item["shutdown_marker"], item["request_log_objects"])
            if item["unflushed_loss_bound"] != 0:
                raise ValueError(f"Checkpoint prior interrupted attempt loss bound mismatch for {tile_id}")
        else:
            if item["shutdown_marker"] is not None or item["unflushed_loss_bound"] != open_doc["log_batch_records"]:
                raise ValueError(f"Checkpoint prior interrupted attempt loss bound mismatch for {tile_id}")
    return prior


def _verify_checkpoint(store, ckpt_raw, entry, manifest_sha256, *, require_request_log=False):
    ckpt = json.loads(ckpt_raw, object_pairs_hook=egress.unique_fields)
    if (ckpt.get("version") != 1 or ckpt.get("tile_id") != entry["tile_id"]
            or ckpt.get("manifest_sha256") != manifest_sha256
            or ckpt.get("plan_sha256") != entry["plan_sha256"]
            or type(ckpt.get("failed_sources")) is not int or ckpt["failed_sources"] < 0
            or type(ckpt.get("bytes_read")) is not int or ckpt["bytes_read"] < 0):
        raise ValueError(f"Checkpoint metadata mismatch for {entry['tile_id']}")
    payload_raw = store.read_bytes(ckpt["payload_object"])
    if payload_raw is None:
        raise ValueError(f"Missing checkpoint payload for {entry['tile_id']}")
    if (len(payload_raw) != ckpt.get("payload_bytes")
            or hashlib.sha256(payload_raw).hexdigest() != ckpt.get("payload_sha256")):
        raise ValueError(f"Checkpoint payload hash mismatch for {entry['tile_id']}")
    payload = json.loads(payload_raw, object_pairs_hook=egress.unique_fields)
    if (payload.get("tile_id") != entry["tile_id"] or payload.get("plan_sha256") != entry["plan_sha256"]
            or len(payload.get("receipts", [])) != ckpt.get("receipt_count")
            or len(payload.get("rows", [])) != ckpt.get("row_count")):
        raise ValueError(f"Checkpoint payload content mismatch for {entry['tile_id']}")
    prior_attempts = []
    if require_request_log or "request_log_objects" in ckpt or "request_log_object" in ckpt:
        batches = ckpt.get("request_log_objects")
        if (type(batches) is not list
                or type(ckpt.get("request_log_bytes")) is not int or ckpt["request_log_bytes"] < 0
                or type(ckpt.get("request_log_count")) is not int or ckpt["request_log_count"] < 0):
            raise ValueError(f"Checkpoint request log metadata mismatch for {entry['tile_id']}")
        if ckpt["bytes_read"] > 0 and (ckpt["request_log_count"] <= 0 or not batches):
            raise ValueError(f"Checkpoint request_log_count must be > 0 when bytes_read > 0 for {entry['tile_id']}")
        seen_log_files = set()
        _verify_request_log_batches(
            store, entry["tile_id"], batches, ckpt["request_log_bytes"], ckpt["request_log_count"], seen_log_files,
        )
        if require_request_log or "prior_interrupted_attempts" in ckpt:
            prior_attempts = _verify_prior_interrupted_attempts(
                store, entry["tile_id"], ckpt.get("prior_interrupted_attempts"), seen_log_files,
            )
    return ckpt["failed_sources"], prior_attempts


def stage_rows(session, manifest_path, store, *, shard_index, eur_per_hour, eur_per_gb,
               max_bytes=DEFAULT_MAX_BYTES_PER_SHARD, max_cost_eur=DEFAULT_MAX_COST_EUR_PER_SHARD,
               clock=monotonic, plan_store=None, log_batch_records=REQUEST_LOG_BATCH_RECORDS,
               log_flush_seconds=REQUEST_LOG_FLUSH_SECONDS, _allow_fake_session_for_tests=False):
    """Stage 2: read planned row groups from verified plan files with per-tile checkpoints."""
    approval = require_large_rows_approval()
    _require_egress_session(session, "rows", _allow_fake_session_for_tests=_allow_fake_session_for_tests)
    if (type(log_batch_records) is not int or log_batch_records < 1
            or not isinstance(log_flush_seconds, (int, float)) or isinstance(log_flush_seconds, bool)
            or not math.isfinite(log_flush_seconds) or log_flush_seconds <= 0):
        raise ValueError("Invalid request-log flush batch size or interval")
    if plan_store is None:
        manifest_path = Path(manifest_path)
        plan_store = LocalCheckpointStore(manifest_path.parent)
        manifest_name = manifest_path.name
    else:
        manifest_name = str(manifest_path)
    manifest_raw = plan_store.read_bytes(manifest_name)
    if manifest_raw is None:
        raise FileNotFoundError(f"Missing stage-1 manifest: {manifest_name}")
    manifest_sha256 = hashlib.sha256(manifest_raw).hexdigest()
    if manifest_sha256 != approval["index_manifest_sha256"]:
        raise egress.Denied("Stage-1 index_manifest.json SHA-256 differs from DZA_LARGE_ROWS_APPROVAL")
    manifest = json.loads(manifest_raw, object_pairs_hook=egress.unique_fields)
    if manifest.get("projected_bytes") != approval["projected_bytes"]:
        raise egress.Denied("Stage-1 projected_bytes differs from DZA_LARGE_ROWS_APPROVAL")
    expected_col_hash = esa.dza_column_set_hash()
    if (approval.get("column_set_sha256") != expected_col_hash
            or manifest.get("column_set_sha256") != expected_col_hash):
        raise egress.Denied(
            "Stage-2 column_set_sha256 differs from current esa.SCHEMAS or DZA_LARGE_ROWS_APPROVAL"
        )
    scope_meta = manifest.get("scope_meta")
    if (manifest.get("scope") != approval["scope"]
            or manifest.get("source_count") != approval["source_count"]
            or manifest.get("shard_count") != approval["shard_count"]
            or (isinstance(scope_meta, dict) and "run_list_sha256" in scope_meta
                and scope_meta["run_list_sha256"] != approval["run_list_sha256"])
            or not isinstance(manifest.get("tiles"), list)
            or any(not isinstance(t, dict) or t.get("product") not in approval["products"]
                   for t in manifest["tiles"])):
        raise egress.Denied("Stage-1 manifest scope, source_count, shard_count, run_list_sha256, or products differs from DZA_LARGE_ROWS_APPROVAL")
    if isinstance(session, egress.Session):
        session.authorize_dza_large_manifest(manifest_raw)
    shard_count = manifest.get("shard_count")
    if (manifest.get("version") != 1 or manifest.get("stage") != "index"
            or type(shard_count) is not int or not 1 <= shard_count <= MAX_SHARDS
            or type(shard_index) is not int or not 0 <= shard_index < shard_count):
        raise ValueError("Invalid stage-1 manifest or shard_index")
    tiles_by_id = {entry["tile_id"]: entry for entry in manifest["tiles"]}
    shards = manifest["shards"]
    assigned = [tid for s in range(shard_count) for tid in shards[str(s)]]
    if (len(tiles_by_id) != len(manifest["tiles"]) or set(shards) != {str(s) for s in range(shard_count)}
            or len(assigned) != len(set(assigned)) or set(assigned) != set(tiles_by_id)
            or any(tiles_by_id[tid]["shard"] != s for s in range(shard_count) for tid in shards[str(s)])):
        raise ValueError("Manifest shard assignment is incomplete or splits tiles")

    ranges = ShardRanges(session, max_bytes, max_cost_eur=max_cost_eur,
                         eur_per_hour=eur_per_hour, eur_per_gb=eur_per_gb, clock=clock)
    shard_tiles = shards[str(shard_index)]
    completed_tiles, skipped_tiles, failed_total, prior_interrupted_attempts = [], [], 0, []
    ast_payload_checked = False
    active_flusher = [None]

    def _on_preempt():
        ranges.on_before_request = None
        ranges.on_request_done = None
        if active_flusher[0] is not None:
            active_flusher[0].flush()
            active_flusher[0].write_shutdown_marker()

    with _preemption_flush_guard(isinstance(session, egress.Session), _on_preempt), \
            AcquisitionProgress(f"dza/sharded-rows-{shard_index}", len(shard_tiles)) as progress:
        for tile_id in shard_tiles:
            entry = tiles_by_id[tile_id]
            ckpt_name = f"checkpoints/{tile_id}.json"
            existing = store.read_bytes(ckpt_name)
            if existing is not None:
                tile_failed, tile_prior = _verify_checkpoint(
                    store, existing, entry, manifest_sha256,
                    require_request_log=isinstance(session, egress.Session),
                )
                failed_total += tile_failed
                prior_interrupted_attempts.extend(tile_prior)
                skipped_tiles.append(tile_id)
                progress.complete(failed=tile_failed > 0)
                continue

            plan_raw = plan_store.read_bytes(entry["plan_file"])
            if plan_raw is None:
                raise FileNotFoundError(f"Missing plan file: {entry['plan_file']}")
            if hashlib.sha256(plan_raw).hexdigest() != entry["plan_sha256"]:
                raise ValueError(f"Plan file hash mismatch for {tile_id}")
            plan_doc = json.loads(plan_raw, object_pairs_hook=egress.unique_fields)
            tile = dza.Tile(entry["product"], entry["region"])
            if (plan_doc.get("version") != 1 or plan_doc.get("product") != entry["product"]
                    or plan_doc.get("region") != entry["region"] or plan_doc.get("tile") != tile.stem
                    or plan_doc.get("url") != tile.url):
                raise ValueError(f"Plan file metadata mismatch for {tile_id}")
            member_plans = _reconstruct_member_plans(plan_doc)
            _verify_plan_projected_bytes(tile_id, tile.product, plan_doc, entry, member_plans)

            ranges.check_caps(plan_doc["projected_bytes"])
            ranges.select(tile.product, plan_doc["sources"])
            flusher = (_RequestLogFlusher(
                session, store, tile_id, batch_records=log_batch_records,
                flush_seconds=log_flush_seconds, clock=clock,
                manifest_sha256=manifest_sha256, plan_sha256=entry["plan_sha256"],
            ) if isinstance(session, egress.Session) else None)
            active_flusher[0] = flusher
            if flusher is not None:
                flusher.write_open_marker()
            ranges.on_before_request = flusher.flush_if_due if flusher is not None else None
            ranges.on_request_done = flusher.flush_if_due if flusher is not None else None
            before_used = ranges.used
            try:
                try:
                    rows_map, errors_map, traces_map = dza.scan_tile(
                        ranges, tile, plan_doc["tile_size"], member_plans, plan_doc["sources"], {}
                    )
                finally:
                    ranges.on_before_request = None
                    ranges.on_request_done = None
                tile_used = ranges.used - before_used
                receipts, all_rows = [], []
                for sid in plan_doc["sources"]:
                    err = errors_map.get(sid)
                    src_rows = [] if err else rows_map[sid]
                    receipts.append(dza.receipt(tile.product, sid, tile.url, tile.region, src_rows, err, traces_map[sid], tile_used))
                    all_rows.extend(src_rows)
                tile_failed = sum(r["status"] == esa.FAILED for r in receipts)
                if not ast_payload_checked and _check_ast_stage2_payload(tile_id, tile.product, all_rows):
                    ast_payload_checked = True

                payload_raw = _canon_bytes(dict(
                    version=1, tile_id=tile_id, product=tile.product, region=tile.region,
                    plan_sha256=entry["plan_sha256"], receipts=receipts, rows=all_rows,
                ))
                payload_sha = hashlib.sha256(payload_raw).hexdigest()
                payload_obj = f"tiles/{tile_id}-{payload_sha[:16]}.result.json"
                try:
                    store.write_create_only(payload_obj, payload_raw)
                except FileExistsError:
                    if store.read_bytes(payload_obj) != payload_raw:
                        raise ValueError(f"Conflicting create-only payload object {payload_obj}")
                ckpt_doc = dict(
                    version=1, tile_id=tile_id, manifest_sha256=manifest_sha256, plan_sha256=entry["plan_sha256"],
                    payload_object=payload_obj, payload_sha256=payload_sha, payload_bytes=len(payload_raw),
                    receipt_count=len(receipts), row_count=len(all_rows), failed_sources=tile_failed, bytes_read=tile_used,
                )
                tile_prior = []
                if flusher is not None:
                    flusher.flush()
                    reqlog_count = sum(b["count"] for b in flusher.batches)
                    reqlog_bytes = sum(b["bytes"] for b in flusher.batches)
                    if tile_used > 0 and reqlog_count <= 0:
                        raise ValueError(f"Missing DZA request log entries for tile {tile_id}")
                    tile_prior = _collect_prior_interrupted_attempts(
                        store, tile_id, flusher.attempt_id, set(flusher.flushed_log_files),
                    )
                    ckpt_doc.update(
                        attempt_id=flusher.attempt_id,
                        open_marker=flusher.open_marker,
                        request_log_objects=list(flusher.batches),
                        request_log_bytes=reqlog_bytes,
                        request_log_count=reqlog_count,
                        prior_interrupted_attempts=tile_prior,
                    )
                store.write_create_only(ckpt_name, _canon_bytes(ckpt_doc))
            except Exception as exc:
                if flusher is not None:
                    try:
                        flusher.flush()
                        flusher.write_shutdown_marker(signal_name=None, reason=f"exception:{type(exc).__name__}")
                    except Exception as flush_exc:
                        active_flusher[0] = None
                        raise exc from flush_exc
                active_flusher[0] = None
                raise
            failed_total += tile_failed
            prior_interrupted_attempts.extend(tile_prior)
            active_flusher[0] = None
            completed_tiles.append(tile_id)
            progress.complete(failed=tile_failed > 0)

    return dict(
        stage="rows", status="COMPLETE" if failed_total == 0 else "FAILED",
        shard_index=shard_index, shard_count=shard_count, completed_tiles=completed_tiles,
        skipped_tiles=skipped_tiles, failed_sources=failed_total, bytes_charged=ranges.charged,
        bytes_used=ranges.used, cost_eur=ranges.current_cost(), manifest_sha256=manifest_sha256,
        prior_interrupted_attempts=prior_interrupted_attempts,
    )


def main(argv=None, *, session_factory=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="stage", required=True)
    p_idx = sub.add_parser("index")
    p_idx.add_argument("--scope", choices=SCOPES, default=SCOPE_FULL)
    p_idx.add_argument("--run-list", type=Path, required=True)
    p_idx.add_argument("--controls", type=Path, default=None)
    p_idx.add_argument("--checkpoint-dir", type=Path, default=None)
    p_idx.add_argument("--checkpoint-bucket", type=str, default=None)
    p_idx.add_argument("--shards", type=int, default=DEFAULT_SHARD_COUNT)
    p_idx.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_BYTES_PER_SHARD)
    p_idx.add_argument("--max-cost-eur", type=float, default=DEFAULT_MAX_COST_EUR_PER_SHARD)
    p_idx.add_argument("--eur-per-hour", type=float, required=True)
    p_idx.add_argument("--eur-per-gb", type=float, required=True)
    p_idx.add_argument("--tile-worker", type=int, default=None)
    p_idx.add_argument("--tile-workers", type=int, default=None)

    p_rows = sub.add_parser("rows")
    p_rows.add_argument("--manifest", type=str, required=True)
    p_rows.add_argument("--plan-bucket", type=str, default=None)
    p_rows.add_argument("--shard-index", type=int, required=True)
    p_rows.add_argument("--checkpoint-dir", type=Path, default=None)
    p_rows.add_argument("--checkpoint-bucket", type=str, default=None)
    p_rows.add_argument("--max-bytes-per-shard", type=int, default=DEFAULT_MAX_BYTES_PER_SHARD)
    p_rows.add_argument("--max-cost-eur-per-shard", type=float, default=DEFAULT_MAX_COST_EUR_PER_SHARD)
    p_rows.add_argument("--eur-per-hour", type=float, required=True)
    p_rows.add_argument("--eur-per-gb", type=float, required=True)

    args = parser.parse_args(argv)
    try:
        if args.stage == "index":
            require_large_index_approval()
            if bool(args.checkpoint_dir) == bool(args.checkpoint_bucket):
                parser.error("index requires exactly one of --checkpoint-dir or --checkpoint-bucket")
            try:
                _validate_tile_worker(args.tile_worker, args.tile_workers)
            except ValueError as exc:
                parser.error(str(exc))
            store = (LocalCheckpointStore(args.checkpoint_dir) if args.checkpoint_dir
                     else BucketCheckpointStore(args.checkpoint_bucket))
            ids, meta = load_scope_sources(args.scope, args.run_list, controls_path=args.controls)
            factory = (session_factory if session_factory is not None else lambda: egress.Session(
                "dza_range", request_log=egress.DZA_REQUEST_LOG, dza_mode="large", dza_stage="index"))
            with factory() as session:
                result = stage_index(
                    session, ids, store, shard_count=args.shards, max_bytes=args.max_bytes,
                    max_cost_eur=args.max_cost_eur, eur_per_hour=args.eur_per_hour,
                    eur_per_gb=args.eur_per_gb, scope=args.scope, scope_meta=meta,
                    tile_worker=args.tile_worker, tile_workers=args.tile_workers,
                )
        else:
            require_large_rows_approval()
            if bool(args.checkpoint_dir) == bool(args.checkpoint_bucket):
                parser.error("rows requires exactly one of --checkpoint-dir or --checkpoint-bucket")
            store = (LocalCheckpointStore(args.checkpoint_dir) if args.checkpoint_dir
                     else BucketCheckpointStore(args.checkpoint_bucket))
            plan_store = BucketCheckpointStore(args.plan_bucket) if args.plan_bucket else None
            factory = (session_factory if session_factory is not None else lambda: egress.Session(
                "dza_range", request_log=egress.DZA_REQUEST_LOG, dza_mode="large", dza_stage="rows"))
            with factory() as session:
                result = stage_rows(
                    session, args.manifest, store, shard_index=args.shard_index,
                    eur_per_hour=args.eur_per_hour, eur_per_gb=args.eur_per_gb,
                    max_bytes=args.max_bytes_per_shard, max_cost_eur=args.max_cost_eur_per_shard,
                    plan_store=plan_store,
                )
        print(json.dumps(result, sort_keys=True))
        return 0 if result.get("status", "COMPLETE") == "COMPLETE" else 1
    except (egress.Denied, ShardCapStop, esa.VolumeStop) as exc:
        print(str(exc), file=sys.stderr)
        return 2
