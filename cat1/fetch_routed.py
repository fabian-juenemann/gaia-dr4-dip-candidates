"""Verified bucket acquisition with explicitly gated historical recovery routes."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
from functools import lru_cache
import hashlib
from itertools import batched
import json
import math
import os
import re
from pathlib import Path
from shutil import copyfileobj
from tempfile import TemporaryDirectory, mkstemp
from threading import Event
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from tools import backup_manifest as boundaries
from tools.backup_upload import BUCKET, release_prefix
from . import (
    AcquisitionProgress, acquisition_step, calibration_receipt, egress, esa_gaps, event_log,
    fetch_bucket as bucket, fetch_dza, fetch_esa as esa,
)
from .esa_gaps import unregistered_reason


DEFAULT_SCRATCH_BASE = Path("/tmp")
_HEX64_RE = re.compile(r"[a-f0-9]{64}")
_GEN_RE = re.compile(r"[1-9][0-9]*")
_MD5_RE = re.compile(r"[a-f0-9]{32}")


def configured():
    prefix = os.environ.get("REBUILD_BUCKET_SOURCE")
    if not prefix:
        return None
    maximum = float(os.environ.get("DZA_MAX_GB", fetch_dza.DEFAULT_GB)) * esa.GB
    if not math.isfinite(maximum) or maximum < 0:
        raise ValueError("DZA_MAX_GB must be finite and nonnegative")
    dza_source = os.environ.get("REBUILD_DZA_STAGE2_SOURCE", "").strip() or None
    dza_plan = os.environ.get("REBUILD_DZA_STAGE2_PLAN_SOURCE", "").strip() or None
    return _configured(prefix, int(maximum), os.environ.get("WORK_OUT", "").strip(), dza_source, dza_plan)


@lru_cache(maxsize=1)
def _configured(prefix, maximum, work_out, dza_source=None, dza_plan=None):
    archive = bucket.Archive(bucket.GCS(), prefix, dza_prefix=dza_source, dza_plan_prefix=dza_plan)
    dza = fetch_dza.Lookup(release_prefix(f"{BUCKET}/v1_release/dza"), maximum, bucket_only=False,
                           request_log=os.path.join(work_out, "dza_request_log") if work_out else None)
    return Router(archive, dza)


def save(parts, job, rows, log, schema=None):
    log = dict(log, query=job.query, host=urlsplit(log["url"] or "").hostname)
    path = parts.request_path(job, log["endpoint"])
    if schema is None:
        schema = esa.SCHEMAS[job.product]
    table = pa.Table.from_pylist(rows, schema=schema)
    esa.write_table(path, table.replace_schema_metadata({**(schema.metadata or {}),
                                                          b"esa_receipt": esa.json_text(log).encode()}))
    return path


def evidence(parts, files, compact):
    if not compact or not files:
        return [file.provenance() for file in files]
    body = (esa.json_text([file.provenance() for file in files]) + "\n").encode()
    digest = hashlib.sha256(body).hexdigest()
    path = parts.out / "bucket_provenance" / f"{digest}.json"
    if not path.is_file():
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_bytes(body)
        tmp.replace(path)
    return dict(manifest=path.relative_to(parts.out).as_posix(), sha256=digest, files=len(files))


def bucket_receipt(parts, job, prefix, answer, files):
    status = esa.FAILED if answer.error else "RETURNED" if answer.rows else "EMPTY"
    rvs_unavailable = job.product == "rvs_orbit" and status == esa.FAILED
    nulls = sorted({key for row in answer.rows for key, value in row.items() if esa.has_null(value)})
    reason = answer.error or ("Verified bucket snapshot returned no rows." if not answer.rows else
                              "Bucket nulls: " + ", ".join(nulls) if nulls else None)
    if rvs_unavailable:
        reason = "NOT_AVAILABLE: " + reason
    proof = dict(endpoint="bucket", status=status, reason=reason, staged_files=files)
    log = dict(product=job.product, source_id=job.source_id, status=status,
               rows=None if rvs_unavailable else len(answer.rows),
               reason=reason, url=answer.files[0].path if len(answer.files) == 1 else prefix,
               utc=datetime.now(timezone.utc).isoformat(), bytes=None, sha256=None, endpoint="bucket",
               endpoint_query=esa.json_text(dict(sql=job.sql, source_id=job.source_id, staged_files=files)),
               endpoint_attempts=esa.json_text(dict(attempts=[proof], retryable=False)))
    return save(parts, job, answer.rows, log, answer.schema)


def _has_lookup(archive, product):
    if product not in bucket.LOOKUPS:
        return False
    return product not in bucket.DZA_LOOKUPS or getattr(archive, "dza_prefix", None) is not None


class Router:
    def __init__(self, archive, dza):
        self.archive, self.dza = archive, dza

    def run(self, parts, jobs, *, retry=True, probe_breakers=True, bucket_only=True):
        """Return verified bucket paths, with optional fallback for legacy callers."""
        jobs = list(jobs)
        if not jobs:
            return []
        product = jobs[0].product
        if any(job.product != product for job in jobs):
            raise ValueError("Route one product at a time")
        if product == "gaia_gap":
            answers = [self.archive.gaps()] * len(jobs) if self.archive is not None else unavailable_answers(jobs, configured=False)
            return save_bucket_answers(parts, self.archive, jobs, answers)
        if (bucket_only or product == "rvs_orbit"
                or not (egress.DZA_APPROVAL or egress.OWNER_GO["gaia_tap_candidate"])):
            if self.archive is not None:
                if _has_lookup(self.archive, product):
                    point_jobs = ([esa.tap_job(product, (sid,)) for job in jobs for sid in job.ids]
                                  if product not in esa.DATA_PRODUCTS else jobs)
                    return save_bucket_answers(parts, self.archive, point_jobs, self.archive.points(point_jobs))
                if product in esa.CONTROL_POOLS:
                    return save_bucket_answers(parts, self.archive, jobs, self.archive.pools(jobs), compact=True)
                if product == "field":
                    return save_bucket_answers(parts, self.archive, jobs, self.archive.fields(jobs), compact=True)
            return save_bucket_answers(parts, self.archive, jobs,
                                       unavailable_answers(jobs, configured=self.archive is not None))
        if self.archive is None and (product in bucket.ESA_BULK_LOOKUPS or product in esa.CONTROL_POOLS
                                     or product in {"field", "gaia_gap"}):
            return save_bucket_answers(parts, None, jobs, unavailable_answers(jobs, configured=False))
        if _has_lookup(self.archive, product):
            point_jobs = ([esa.tap_job(product, (sid,)) for job in jobs for sid in job.ids]
                          if product not in esa.DATA_PRODUCTS else jobs)
            return self._route(parts, point_jobs, self.archive.points(point_jobs), retry=retry, probe_breakers=probe_breakers,
                               batch_tap=product not in esa.DATA_PRODUCTS)
        if product == "field":
            return self._route(parts, jobs, self.archive.fields(jobs), retry=retry, probe_breakers=probe_breakers)
        if product in esa.CONTROL_POOLS:
            return self._route(parts, jobs, self.archive.pools(jobs), retry=retry, probe_breakers=probe_breakers)
        if product in egress.DZA_PRODUCTS:
            if self.dza is None:
                return save_bucket_answers(parts, self.archive, jobs, unavailable_answers(jobs, configured=False))
            return self._route(parts, jobs, None, retry=retry, probe_breakers=probe_breakers)
        return remote(parts, jobs, retry=retry, probe_breakers=probe_breakers)

    def _route(self, parts, jobs, answers, *, retry, probe_breakers, batch_tap=False):
        paths = [None] * len(jobs)
        history = [[] for _ in jobs]
        if answers is not None:
            compact = jobs[0].product in ("field", *esa.CONTROL_POOLS)
            manifests = {}
            for i, (job, answer) in enumerate(zip(jobs, answers, strict=True)):
                key = id(answer.files)
                if key not in manifests:
                    manifests[key] = evidence(parts, answer.files, compact)
                path = bucket_receipt(parts, job, self.archive.prefix, answer, manifests[key])
                log = parts.receipt(path)
                if log["status"] != esa.FAILED or job.product == "phot":
                    # EMPTY from a fully verified region or filter is authoritative.
                    # In the release route, even missing photometry cannot trigger a remote fallback.
                    paths[i] = path
                else:
                    history[i].extend(json.loads(log["endpoint_attempts"])["attempts"])
        pending = [i for i, path in enumerate(paths) if path is None]
        product = jobs[0].product
        if product in egress.DZA_PRODUCTS and pending and self.dza is not None:
            # Lookup protects its output parent too, so that parent must not be the scratch root.
            with private_workspace(parts.out, parts.work, prefix="dza-route-") as dza_dir:
                returned = self.dza(Path(dza_dir) / "esa", product, [jobs[i].source_id for i in pending])
            for i in pending:
                job = jobs[i]
                rows, log = returned[job.source_id]
                hop = {k: log.get(k) for k in ("endpoint", "status", "reason", "url", "endpoint_query", "bytes")}
                history[i].append(hop)
                log["endpoint_attempts"] = esa.json_text(dict(attempts=history[i], retryable=False))
                path = save(parts, job, rows, log)
                # DZA absence may reflect tile coverage, so only DZA rows suppress ESA.
                if log["status"] == "RETURNED":
                    paths[i] = path
            pending = [i for i in pending if paths[i] is None]
        if not pending:
            return paths
        if batch_tap:
            chunks = list(batched(pending, esa.CHUNK_IDS))
            fallback = [esa.tap_job(product, tuple(jobs[i].source_id for i in chunk)) for chunk in chunks]
        else:
            chunks = [(i,) for i in pending]
            fallback = [jobs[i] for i in pending]
        # Older DZA recovery bound DZA results to ESA's canonical slot.
        for job in fallback:
            canonical = parts.request_path(job, "esa")
            if job.product in esa.DATA_PRODUCTS and canonical.is_file():
                log = parts.receipt(canonical)
                if str(log.get("url") or "").startswith(fetch_dza.TILES + "/"):
                    canonical.unlink()
        for chunk, path in zip(chunks, remote(parts, fallback, retry=retry, probe_breakers=probe_breakers), strict=True):
            if path is None:
                continue
            log = parts.receipt(path)
            routing = json.loads(log.get("endpoint_attempts") or '{"attempts":[],"retryable":false}')
            previous = [hop for hop in routing["attempts"] if hop.get("endpoint") not in ("bucket", "dza")]
            local = [dict(hop, source_id=jobs[i].source_id) for i in chunk for hop in history[i]]
            if local:
                routing["attempts"] = local + previous
                log["endpoint_attempts"] = esa.json_text(routing)
                table = pq.read_table(path)
                metadata = {**(table.schema.metadata or {}), b"esa_receipt": esa.json_text(log).encode()}
                esa.write_table(path, table.replace_schema_metadata(metadata))
            paths[chunk[0]] = path
        return paths if not batch_tap else [path for path in paths if path is not None]

    def sources(self, data, client, only=None, limit=None, *, bucket_only=True, admit_verified_tiers=False):
        if admit_verified_tiers and not bucket_only:
            raise ValueError("Admitted non-fixed tier sources require bucket-only ESA acquisition")
        order = ("phot", "ast", "af", "source", "veb", "nss", "field", "gaia_gap", "rvs_orbit",
                 *esa.ARTEFACT_PRODUCTS)
        selected = tuple(p for p in order if only is None or p in only)
        ids, missing = esa.source_plan(data, selected, limit, admit_verified_tiers=admit_verified_tiers)
        with request_workspace(data / "esa", client, data) as parts:
            for product in selected:
                if product in esa.DATA_PRODUCTS:
                    jobs = [esa.Job(product, (sid,)) for sid in missing[product]]
                elif product == "gaia_gap":
                    jobs = [esa.tap_job(product)]
                elif product == "field":
                    coords = esa.field_coordinates(parts.out)
                    jobs = [esa.tap_job(product, (sid,), coords.get(sid)) for sid in missing[product]]
                else:
                    jobs = [esa.tap_job(product, chunk) for chunk in batched(ids, esa.CHUNK_IDS)]
                parts.merge(product, self.run(parts, jobs, retry=product in esa.DATA_PRODUCTS, bucket_only=bucket_only))
            return parts.finish()


def remote(parts, jobs, *, retry=True, probe_breakers=True):
    if jobs and jobs[0].product in esa.DATA_PRODUCTS:
        with ThreadPoolExecutor(max_workers=esa.WORKERS) as pool:
            paths = parts.run_jobs(jobs, pool=pool)
    else:
        paths = parts.run_jobs(jobs)
    if not retry:
        return paths
    return parts.retry(jobs, paths) if probe_breakers else parts.retry(jobs, paths, probe_breakers=False)


def run(parts, jobs, *, bucket_only=True):
    route = configured()
    if route:
        return route.run(parts, jobs, bucket_only=bucket_only)
    if not bucket_only:
        return remote(parts, jobs)
    return [bucket_receipt(parts, job, None, answer, None)
            for job, answer in zip(jobs, unavailable_answers(jobs, configured=False), strict=True)]


EVENT_PRODUCTS = ("source", "phot", "field", "ast", "af")
ARTEFACT_PRODUCTS = esa.ARTEFACT_PRODUCTS
CANDIDATE_PRODUCTS = (*EVENT_PRODUCTS, *ARTEFACT_PRODUCTS, "gaia_gap", "veb", "nss", "rvs_orbit")
CANDIDATE_REQUEST_PRODUCTS = (*CANDIDATE_PRODUCTS, event_log.PRODUCT)
SSO_UNAVAILABLE = "No complete ESA bulk SsoObservation input"
SSO_SOURCE = "bucket copy"
SSO_NO_MARKS = "No marked transit IDs; staged SSO copy not scanned."
SSO_SCHEMA = pa.schema([pa.field(name, dtype, nullable=False) for name, dtype in (
    ("transit_id", esa.I), ("esa_file", esa.S), ("esa_file_md5", esa.S), ("source", esa.S),
)])
SSO_CHUNK = 16 * 1024**2
SSO_BATCH = 65_536


def unavailable_answers(jobs, *, configured=True):
    return [bucket.Answer([], error=(unregistered_reason(job.product)
                                    if configured else f"No verified private bucket route for {job.product}."))
            for job in jobs]


def save_bucket_answers(parts, archive, jobs, answers, *, compact=False, report_single=False):
    manifests, paths = {}, []
    product = jobs[0].product if jobs else "bucket"
    with AcquisitionProgress(f"{product}/receipts", len(jobs),
                             enabled=report_single or len(jobs) > 1) as progress:
        for job, answer in zip(jobs, answers, strict=True):
            if not answer.error and not answer.files:
                raise ValueError(f"Missing verified bucket files for {job.product} {job.source_id}")
            if answer.files not in manifests:
                manifests[answer.files] = evidence(parts, answer.files, compact)
            paths.append(bucket_receipt(parts, job, getattr(archive, "prefix", None), answer, manifests[answer.files]))
            progress.complete(failed=bool(answer.error))
    return paths


def _candidate_roster_ids(data, *, admit_verified_tiers=False):
    from . import candidates as roster

    all_ids, fixed_ids = roster.read_roster_sets(data / "candidates/candidates.parquet")
    ids = sorted(all_ids)
    if admit_verified_tiers:
        from . import shortlist_scope

        admitted, all_verified_ids = shortlist_scope.read_shortlist_selection(
            data / "tiers/tiers.parquet",
            data_root=data,
            require_sign_columns=True,
            require_origin_flags=True,
        )
        fixed_rows, non_fixed_rows = shortlist_scope.partition_by_origin(admitted)
        roster.verify_tiers_roster_match(all_ids, fixed_ids, fixed_rows, all_verified_ids)
        if all_ids == fixed_ids:
            ids.extend(row["source_id"] for row in non_fixed_rows)
            if len(set(ids)) != len(ids):
                raise ValueError("Duplicate source IDs across candidates and verified tiers")
    ids.sort()
    return ids


@acquisition_step("esa")
def candidate_sources(data, client, archive=None, *, products=CANDIDATE_REQUEST_PRODUCTS,
                      admit_verified_tiers=False):
    """Use only the verified complete-file reader, including for previously packet-backed IDs."""
    if archive is None:
        route = configured()
        if route is None:
            raise ValueError("Candidate inputs require REBUILD_BUCKET_SOURCE")
        archive = route.archive
    ids = _candidate_roster_ids(data, admit_verified_tiers=admit_verified_tiers)
    if esa_gaps.active_step() == "candidate-sources" and not ids:
        raise ValueError("Candidate roster must be non-empty in rebuild mode")
    selected = tuple(p for p in CANDIDATE_PRODUCTS if p in products)
    expected_counts = {p: 1 if p == "gaia_gap" else len(ids) for p in selected}
    if event_log.PRODUCT in products:
        expected_counts[event_log.PRODUCT] = 1
    expected_counts = dict(sorted(expected_counts.items()))
    with request_workspace(data / "esa", client, data) as parts:
        if "field" in products and "source" not in products:
            source_rows = esa.read_input(parts.out / "source.parquet", [("source_id", esa.I)])
            candidate_receipts(data, "source", source_rows, ids)
        for product in selected:
            if product == "gaia_gap":
                jobs, answers = [esa.tap_job(product)], [archive.gaps()]
            elif product == "field":
                coords = esa.field_coordinates(parts.out)
                jobs = [esa.tap_job(product, (sid,), coords.get(sid)) for sid in ids]
                answers = archive.fields(jobs)
            else:
                jobs = [esa.Job(product, (sid,)) if product in esa.DATA_PRODUCTS else
                        esa.tap_job(product, (sid,)) for sid in ids]
                if _has_lookup(archive, product):
                    answers = archive.points(jobs)
                else:
                    answers = unavailable_answers(jobs)
            parts.merge(product, save_bucket_answers(parts, archive, jobs, answers, compact=product == "field",
                                                     report_single=True))
        if event_log.PRODUCT in products:
            parts.logs[event_log.PRODUCT] = [acquire_event_log(parts.out, archive.store)]
        result = parts.finish()
        if result["requests_by_product_this_plan"] != expected_counts:
            raise ValueError(
                f"Candidate ESA receipt counts do not match roster: "
                f"got {result['requests_by_product_this_plan']!r}, expected {expected_counts!r}"
            )
        return dict(result, expected_requests_this_plan=expected_counts)


@acquisition_step("dza")
def candidate_dza(data, client, archive=None, *, products=tuple(sorted(bucket.DZA_LOOKUPS)),
                  admit_verified_tiers=False):
    """Read DZA stage-2 af/ast rows for the candidate roster from verified bucket objects."""
    if archive is None:
        route = configured()
        if route is None:
            raise ValueError("Candidate DZA stage-2 inputs require REBUILD_BUCKET_SOURCE")
        archive = route.archive
    ids = _candidate_roster_ids(data, admit_verified_tiers=admit_verified_tiers)
    if esa_gaps.active_step() == "candidate-dza" and not ids:
        raise ValueError("Candidate roster must be non-empty in rebuild mode")
    selected = tuple(p for p in tuple(sorted(bucket.DZA_LOOKUPS)) if p in products)
    expected_counts = dict(sorted({p: len(ids) for p in selected}.items()))
    with request_workspace(data / "esa", client, data) as parts:
        # Verify and read all selected products before writing any output table (atomic fail-closed).
        fetched = []
        for product in selected:
            jobs = [esa.Job(product, (sid,)) for sid in ids]
            if archive.dza_prefix is not None:
                answers = archive.dza_reader().read_points(jobs, raise_on_integrity=True)
            else:
                answers = unavailable_answers(jobs)
            fetched.append((product, jobs, answers))
        for product, jobs, answers in fetched:
            parts.merge(product, save_bucket_answers(parts, archive, jobs, answers, report_single=True))
        result = parts.finish()
        if result["requests_by_product_this_plan"] != expected_counts:
            raise ValueError(
                f"Candidate DZA receipt counts do not match roster: "
                f"got {result['requests_by_product_this_plan']!r}, expected {expected_counts!r}"
            )
        return dict(result, expected_requests_this_plan=expected_counts)


def acquire_event_log(out, store):
    """Publish the verified ZIP locally and return the standard ESA acquisition receipt."""
    target = out / event_log.ESA_EVENT_LOG
    target.unlink(missing_ok=True)
    status, reason, rows, size, digest = esa.FAILED, None, None, None, None
    files = []
    with AcquisitionProgress("event_log/acquisition", 1) as progress:
        try:
            # Use the same generation-pinned VM bucket reader as other staged inputs.
            # The fixed source cannot be redirected by REBUILD_BUCKET_SOURCE.
            content = store.small(event_log.URI, event_log.ZIP_BYTES)
            verified = event_log.verify_archive(content)
            # atomic-publication: target
            with TemporaryDirectory(dir=target.parent, prefix=".event-log-") as temp:
                archive = Path(temp) / target.name
                archive.write_bytes(content)
                archive.replace(target)
            status, rows, size, digest = "RETURNED", len(verified.rows), len(content), event_log.SHA256
            files.append(verified.summary())
        except event_log.ERRORS as exc:
            reason = f"{event_log.UNAVAILABLE}: {exc}"
        progress.complete(failed=status == esa.FAILED)
    proof = dict(endpoint="bucket", status=status, reason=reason, staged_files=files)
    return dict(product=event_log.PRODUCT, source_id=None, status=status, rows=rows, reason=reason,
                url=event_log.URI, query=None, utc=datetime.now(timezone.utc).isoformat(), bytes=size,
                sha256=digest, endpoint="bucket", endpoint_attempts=esa.json_text(dict(attempts=[proof], retryable=False)))


def sso_scope(ids):
    if None in ids:
        raise ValueError("Marked rows must have an int64 transit_id")
    return dict(transits=len(ids), transit_ids_sha256=hashlib.sha256(esa.json_text(sorted(ids)).encode()).hexdigest())


def sso_sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def sso_inventory(bodies, product):
    from . import fetch_esa_full as full

    regions = full.parse_indexes(bodies, product)
    return {f"{product.staging}/{file.path}": file for region in sorted(regions) for file in regions[region]}


def sso_snapshot(store, product):
    from . import fetch_esa_full as full
    from .novelty_store import recorded_utc

    root = f"{product.staging}/_index"
    raw = store.small(f"{root}/{full.INDEX_RECEIPT}", bucket.MAX_INDEX_RECEIPT)
    metadata = json.loads(raw)
    if not isinstance(metadata, dict) or set(metadata) != set(full.INDEX_NAMES):
        raise ValueError("Malformed SsoObservation index receipt")
    bodies = {}
    cutoff = datetime.now(timezone.utc)
    for name in full.INDEX_NAMES:
        body = store.small(f"{root}/{name}", full.INDEX_LIMIT)
        entry = metadata[name]
        retrieved = entry.get("retrieved_utc") if isinstance(entry, dict) else None
        try:
            recorded_utc(retrieved, not_before=full.ESA_RECEIPT_ERA, not_after=cutoff)
        except ValueError as exc:
            raise ValueError(f"Invalid SsoObservation index receipt UTC time: {name}") from exc
        if type(entry.get("bytes")) is not int or full.index_entry(product, name, body, retrieved) != entry:
            raise ValueError(f"SsoObservation index receipt does not match {name}")
        bodies[name] = body
    return bodies, hashlib.sha256(raw).hexdigest()


def sso_staged_receipt(store, path, file):
    from . import fetch_esa_full as full

    record = json.loads(store.small(path + ".json", bucket.MAX_FILE_RECEIPT))
    full.validate_stage_receipt(record, file)
    generation, size, md5, encoding, _ = store.stat(path, record["generation"])
    if (generation != record["generation"] or size != file.size or encoding not in (None, "identity")
            or md5 != file.content_md5 and not (md5 is None and record.get("adopted"))):
        raise ValueError(f"Staged object does not match receipt: {path}")
    return record


def sso_read_file(store, path, file, record, scratch, stop):
    from . import fetch_esa_full as full

    generation = record["generation"]
    blocks = (store.read(path, generation, offset, min(SSO_CHUNK, file.size - offset))
              for offset in range(0, file.size, SSO_CHUNK))
    if full.verify_stream(blocks, file, scratch, stop) != record["sha256"]:
        raise ValueError(f"Staged SHA-256 mismatch: {path}")


def sso_scan_file(store, path, file, record, scratch, wanted, writer, stop):
    sso_read_file(store, path, file, record, scratch, stop)
    count = 0
    with pq.ParquetFile(scratch, page_checksum_verification=True) as parquet:
        schema = parquet.schema_arrow
        if schema.names.count("transit_id") != 1 or schema.field("transit_id").type != esa.I:
            raise ValueError(f"Staged transit_id must be int64: {path}")
        for group in range(parquet.num_row_groups):
            for batch in parquet.iter_batches(row_groups=[group], columns=["transit_id"],
                                              batch_size=SSO_BATCH, use_threads=False):
                ids = batch.column(0)
                if ids.null_count:
                    raise ValueError(f"Null staged transit_id: {path}")
                matched = pc.filter(ids, pc.is_in(ids, value_set=wanted))
                if (size := len(matched)):
                    writer.write_batch(pa.RecordBatch.from_arrays([
                        matched, pa.repeat(path, size), pa.repeat(file.md5, size), pa.repeat(SSO_SOURCE, size),
                    ], schema=SSO_SCHEMA))
                    count += size
    return count


def workspace_base(base, *protected):
    return boundaries.workspace_base(base, *protected)


@contextmanager
def private_workspace(*protected, prefix=None, base=None):
    """Allocate scratch outside caller data/output roots and the configured upload trees."""
    configured = os.environ.get(boundaries.RUN_SCRATCH)
    if configured is not None:
        root = boundaries.validate_run_scratch(configured, *protected)
        for name in ("TMPDIR", "TEMP", "TMP"):
            if value := os.environ.get(name):
                workspace_base(value, *protected)
    else:
        # Match the cloud runner's default without reusing tempfile's cached environment.
        root = next((value for name in ("TMPDIR", "TEMP", "TMP") if (value := os.environ.get(name))),
                    DEFAULT_SCRATCH_BASE)
        root = workspace_base(root, *protected)
    base = workspace_base(root if base is None else base, *protected)
    base.mkdir(parents=True, exist_ok=True)
    base = workspace_base(base, *protected)
    label = prefix or ""
    if not re.fullmatch(r"[A-Za-z0-9._-]*", label):
        raise ValueError("Unsafe private workspace label")
    with TemporaryDirectory(prefix=boundaries.SCRATCH_PREFIX + label, dir=base) as directory:
        # Also check the allocated path before making it available to an acquisition.
        yield str(workspace_base(directory, *protected))


class _TrackedShards(esa.Shards):
    def merge(self, product, paths):
        super().merge(product, paths)
        if product == "phot":
            calibration_receipt.record_phot_batch_from_logs(
                self.out, self.logs["phot"], writer="fetch_routed.Shards.merge", replace=True,
            )


@contextmanager
def request_workspace(out, client, *protected, retain=True):
    """Run request attempts outside the output tree and keep only selected receipts."""
    with private_workspace(out, *protected, prefix="esa-requests-") as directory:
        work = Path(directory)
        if retain:
            out.mkdir(parents=True, exist_ok=True)
            yield _TrackedShards(out, client, attempts=work)
        else:
            yield esa.Shards(work, client, attempts=work)


def publish_sso(selected, result, count):
    if pq.read_metadata(selected).num_rows != count:
        raise ValueError("SSO output row count differs from the verified scan")
    digest = sso_sha256(selected)
    # The private workspace may be on another filesystem. Only the verified selection is copied.
    # atomic-publication: result
    fd, name = mkstemp(prefix=".sso-publish-", suffix=".tmp", dir=result.parent)
    sibling = Path(name)
    try:
        with os.fdopen(fd, "wb") as target, selected.open("rb") as source:
            copyfileobj(source, target)
        if sso_sha256(sibling) != digest:
            raise ValueError("SSO publication copy SHA-256 differs from the verified scan")
        sibling.replace(result)
    finally:
        sibling.unlink(missing_ok=True)
    return digest


def scan_sso(store, product, ids, result, proof, *, data_root):
    # A kill can skip Python cleanup, so keep both scan files out of the publishable trees.
    with private_workspace(result.parent, data_root, prefix="sso-work-") as temp:
        store = bucket.GCS() if store is None else store
        wanted = pa.array(sorted(ids), type=esa.I)
        bodies, index_digest = sso_snapshot(store, product)
        inventory = sso_inventory(bodies, product)
        proof.update(index_receipt_sha256=index_digest, indexes={k: v.decode("ascii") for k, v in bodies.items()})
        receipts = {}
        with AcquisitionProgress("sso/verify-files", len(inventory)) as progress:
            for path, file in inventory.items():
                receipts[path] = sso_staged_receipt(store, path, file)
                progress.complete()
        scratch = Path(temp) / "input.parquet"
        selected = Path(temp) / "selected.parquet"
        count, stop = 0, Event()
        with (AcquisitionProgress("sso/scan-files", len(inventory)) as progress,
              pq.ParquetWriter(selected, SSO_SCHEMA, compression="zstd") as writer):
            for path, file in inventory.items():
                record = receipts[path]
                try:
                    count += sso_scan_file(store, path, file, record, scratch, wanted, writer, stop)
                except bucket.ERRORS as exc:
                    raise ValueError(f"SSO scan failed for {path}: {exc}") from exc
                scratch.unlink()
                proof["staged_files"].append(dict(path=path, md5=file.md5, bytes=file.size,
                                                  generation=record["generation"], sha256=record["sha256"]))
                progress.complete()
        digest = publish_sso(selected, result, count)
    return count, digest


def candidate_sso(data, client, *, store=None, rebuild_root=None):
    """Join marked transit IDs against the complete, verified private SSO copy."""
    from . import fetch_esa_full as full

    out = data / "esa"
    out.mkdir(parents=True, exist_ok=True)
    result = out / "sso.parquet"
    result.unlink(missing_ok=True)
    product = full.PRODUCTS["SsoObservation"]
    proof = dict(endpoint="bucket", source=SSO_SOURCE, staged_files=[])
    status, reason, rows, digest = esa.FAILED, None, None, None
    data_root = data if rebuild_root is None else rebuild_root
    try:
        ids = {row["transit_id"] for row in esa.read_input(data / "events/marked.parquet", [("transit_id", esa.I)])}
        proof.update(sso_scope(ids))
        if ids:
            # Only the VM service account is available to this reader. There is no ESA route.
            rows, digest = scan_sso(store, product, ids, result, proof, data_root=data_root)
            status = "RETURNED" if rows else "EMPTY"
            reason = None if rows else "Complete verified bucket copy has no matching transit IDs."
        else:
            with private_workspace(result.parent, data_root, prefix="sso-work-") as temp:
                selected = Path(temp) / "selected.parquet"
                pq.write_table(pa.Table.from_batches([], schema=SSO_SCHEMA), selected, compression="zstd")
                digest = publish_sso(selected, result, 0)
            rows = 0
            status, reason = "EMPTY", SSO_NO_MARKS
            proof["scan_skipped"] = True
    except (*bucket.ERRORS, KeyError) as exc:
        reason = f"{SSO_UNAVAILABLE}: {exc}"
        result.unlink(missing_ok=True)
        digest = None
    proof.update(status=status, reason=reason)
    log = dict(product="sso", source_id=None, status=status, rows=rows, reason=reason,
               url=product.staging, query=None, utc=datetime.now(timezone.utc).isoformat(), sha256=digest,
               endpoint="bucket", endpoint_attempts=esa.json_text(dict(attempts=[proof], retryable=False)))
    result = esa.finish_receipts(out, client, {"sso": [log]})
    if result["requests_by_product_this_plan"] != {"sso": 1}:
        raise ValueError("SSO acquisition did not record exactly one receipt")
    return dict(result, expected_requests_this_plan={"sso": 1})


def read_sso_matches(data, ids):
    """Check the receipt, indexed file coverage, marked scope and selected output together."""
    from . import fetch_esa_full as full

    root = data / "esa"
    product = full.PRODUCTS["SsoObservation"]
    try:
        fields = ("source_id", "status", "rows", "reason", "endpoint", "endpoint_attempts", "url", "sha256")
        [log] = esa.read_input(root / "log.parquet", [(key, esa.LOG_SCHEMA.field(key).type) for key in fields],
                               filters=[("product", "=", "sso")])
        if log["endpoint"] != "bucket" or log["url"] != product.staging or log["source_id"] is not None:
            raise ValueError("No staged SsoObservation receipt")
        if log["status"] == esa.FAILED:
            return set(), log["reason"] or SSO_UNAVAILABLE
        [proof] = json.loads(log["endpoint_attempts"])["attempts"]
        if (proof["source"] != SSO_SOURCE or proof["endpoint"] != "bucket" or proof["status"] != log["status"]
                or any(proof.get(key) != value for key, value in sso_scope(ids).items())):
            raise ValueError("SSO receipt scope differs from the current marked transits")
        if "scan_skipped" in proof:
            if (proof["scan_skipped"] is not True or ids or proof["staged_files"] != []
                    or "indexes" in proof or "index_receipt_sha256" in proof
                    or (log["status"], log["rows"], log["reason"], proof["reason"])
                    != ("EMPTY", 0, SSO_NO_MARKS, SSO_NO_MARKS)):
                raise ValueError("SSO scan can only be skipped for an empty marked set")
            records = {}
        else:
            bodies = {key: value.encode("ascii") for key, value in proof["indexes"].items()}
            if (set(bodies) != set(full.INDEX_NAMES)
                    or not re.fullmatch(r"[a-f0-9]{64}", proof["index_receipt_sha256"])):
                raise ValueError("SSO receipt is missing pinned indexes")
            inventory = sso_inventory(bodies, product)
            records = {record["path"]: record for record in proof["staged_files"]}
            if records.keys() != inventory.keys() or len(records) != len(proof["staged_files"]) or any(
                    record["md5"] != inventory[path].md5 or record["bytes"] != inventory[path].size
                    or not re.fullmatch(r"[1-9][0-9]*", record["generation"])
                    or not re.fullmatch(r"[a-f0-9]{64}", record["sha256"]) for path, record in records.items()):
                raise ValueError("SSO receipt does not cover the pinned inventory")
        result = root / "sso.parquet"
        if sso_sha256(result) != log["sha256"]:
            raise ValueError("SSO output SHA-256 differs from the receipt")
        matched = set()
        with pq.ParquetFile(result) as parquet:
            count = parquet.metadata.num_rows
            if (parquet.schema_arrow != SSO_SCHEMA or count != log["rows"]
                    or log["status"] != ("RETURNED" if count else "EMPTY")):
                raise ValueError("SSO output schema or row count differs from the receipt")
            for batch in parquet.iter_batches(batch_size=SSO_BATCH):
                for row in batch.to_pylist():
                    transit = row["transit_id"]
                    if (transit not in ids or row["source"] != SSO_SOURCE
                            or row["esa_file_md5"] != records[row["esa_file"]]["md5"]):
                        raise ValueError("SSO output row does not match its transit scope or staged file")
                    matched.add(transit)
        return matched, None
    except (*bucket.ERRORS, KeyError, AttributeError) as exc:
        return set(), f"{SSO_UNAVAILABLE}: {exc}"


def candidate_receipts(data, product, rows, ids, *, id_key="source_id", unavailable_statuses=(esa.FAILED,)):
    """Reject non-bucket, stale, mixed or incomplete merged candidate inputs."""
    root = data / "esa"
    path = root / "log.parquet"
    if not path.is_file():
        raise ValueError(f"Missing candidate bucket receipts for {product}")
    log = esa.read_input(path, [(k, esa.LOG_SCHEMA.field(k).type) for k in
                               ("source_id", "status", "endpoint", "rows", "endpoint_attempts")],
                         filters=[("product", "=", product)])
    ids = set(ids)
    counts = Counter(row[id_key] if id_key is not None else None for row in rows)
    prefix = f"{BUCKET}/v1_release/"
    seen, verified = {}, {}
    for row in log:
        sid = row["source_id"]
        if sid not in ids or sid in seen or row["endpoint"] != "bucket" or row["status"] not in (
                "RETURNED", "EMPTY", *unavailable_statuses):
            raise ValueError(f"Non-bucket, duplicate or foreign candidate {product} receipt for {sid}")
        seen[sid] = row["status"]
        # Older failed receipts recorded zero. Neither represents a measured zero-row result.
        unknown_rvs = product == "rvs_orbit" and row["status"] == esa.FAILED and row["rows"] is None
        if ((not unknown_rvs and row["rows"] != counts[sid])
                or (row["status"] == "RETURNED") != (counts[sid] > 0)):
            raise ValueError(f"Candidate {product} bucket receipt row count differs for {sid}")
        if row["status"] in unavailable_statuses:
            continue
        [hop] = json.loads(row["endpoint_attempts"])["attempts"]
        files = hop["staged_files"]
        if hop["endpoint"] != "bucket" or hop["status"] != row["status"]:
            raise ValueError(f"Candidate {product} has inconsistent bucket evidence for {sid}")
        if isinstance(files, dict):
            path = root / files["manifest"]
            name = files["sha256"]
            if not _HEX64_RE.fullmatch(name) or files["manifest"] != f"bucket_provenance/{name}.json":
                raise ValueError("Invalid candidate bucket manifest path")
            if name not in verified:
                content = path.read_bytes()
                if hashlib.sha256(content).hexdigest() != name:
                    raise ValueError("Candidate bucket manifest SHA-256 differs")
                manifest_files = json.loads(content)
                if not isinstance(manifest_files, list):
                    raise ValueError("Candidate bucket manifest file count differs")
                valid = bool(manifest_files) and all(
                    _GEN_RE.fullmatch(item["generation"])
                    and _MD5_RE.fullmatch(item["md5"])
                    and item["path"].startswith(prefix)
                    for item in manifest_files
                )
                verified[name] = (len(manifest_files), valid)
            file_count, valid = verified[name]
            if file_count != files["files"]:
                raise ValueError("Candidate bucket manifest file count differs")
            if not valid:
                raise ValueError(f"Candidate {product} has no verified staged-file evidence for {sid}")
        elif not files or any(not _GEN_RE.fullmatch(item["generation"])
                              or not _MD5_RE.fullmatch(item["md5"])
                              or not item["path"].startswith(prefix) for item in files):
            raise ValueError(f"Candidate {product} has no verified staged-file evidence for {sid}")
    if set(seen) != set(ids) or set(counts) - set(ids):
        raise ValueError(f"Candidate {product} bucket receipts do not cover the roster")
    return seen
