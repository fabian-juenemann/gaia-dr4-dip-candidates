"""Run or merge the owner-only legacy packet and training epoch checkpoints."""

if __name__ == "__main__":
    from cloud.shard_steps import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass
import hashlib
from itertools import batched
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import traceback
from urllib.parse import urlsplit
from zipfile import BadZipFile

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import (
    AcquisitionProgress,
    artefact_tests as artefacts,
    calibration_receipt,
    candidates,
    config as cfg,
    esa_gaps,
    event_log,
    events,
    fetch_bulk,
    fetch_esa as esa,
    fetch_routed,
    legacy_items as legacy,
    literature_mappings as lm,
    moving_objects,
    novelty,
    scan_law,
    training_set,
)
from cat1 import window_provenance as provenance
from cloud import c1_inputs, seed_run, shards
from tools.backup_upload import gcloud

PER_SOURCE_STEPS = ("esa", "events", "artefacts", "scan_law", "novelty")
# Chunk meta value when the events seed held no Eq. 75 source table (PROBE runs without a bucket source only).
SOURCE_ASTROMETRY_ABSENT = "absent"
# technical: per-shard checkpoint chunk size in sources to bound Spot preemption rework; cannot change merged outputs.
DEFAULT_CHUNK_SIZE = 250
ESA_SHARD_PRODUCTS = (
    "source", "phot", "field", "ast", "af", "gaia_gap", "veb", "nss", "rvs_orbit",
    "spurious_signal", "all_source_photometry",
)
_ESA_SORT_KEYS = {
    "source": ("source_id",),
    "phot": ("source_id", "transit_id"),
    "field": ("target_source_id", "source_id"),
    "ast": ("source_id", "transit_id"),
    "af": ("source_id", "transit_id"),
    "veb": ("source_id", "solution_id", "solution_type"),
    "nss": ("source_id", "solution_id", "solution_type"),
    "rvs_orbit": ("source_id", "solution_id", "solution_type"),
    "spurious_signal": ("source_id",),
    "all_source_photometry": ("source_id",),
}
_PER_SOURCE_FILES = {
    "esa": (*(f"{p}.parquet" for p in ESA_SHARD_PRODUCTS), "log.parquet", "meta.json"),
    "events": ("lightcurve.parquet", "marked.parquet", "sources.parquet", "meta.json"),
    "artefacts": ("tests.parquet", "scans.parquet", "meta.json"),
    "scan_law": ("angles.parquet", "meta.json"),
    "novelty": ("matches.parquet", "endpoints.parquet", "sources.parquet", "log.parquet", "snapshot_manifest.json"),
}

LEGACY_INPUTS = (
    *(f"ai_items_key/{name}.parquet" for name in ("key", "items", "transits")),
    *(f"controls/{cohort}/esa/source.parquet" for cohort in ("positive", "negative")),
    "controls/negative/candidates/candidates.parquet",
)
TRAINING_INPUTS = (
    "training_set/private/draw.parquet", "training_set/draw_manifest.json",
    "candidates/candidates.parquet",
    f"candidates/{provenance.TABLE}",
)
TRAINING_PREP = (
    "training_set/pool_jobs.json",
    *(f"training_set/exclusions/{name}.parquet" for name in ("campaign", "table-01", "table-02", "blind-pool")),
)
TRAINING_DOWNSTREAM = (
    "training_set/private/items.parquet", "training_set/manifest.json",
    "training_set/events/sources.parquet", "training_set/events/lightcurve.parquet",
)
MERGE_RECEIPT = "training_shards.json"
LEGACY_FILES = (*legacy.FILES, "result.json")
PRODUCTS = ("phot", "ast")
EPOCH_FILES = (*(f"{product}.parquet" for product in PRODUCTS), "bytes.json")
TAP_MIRROR_SUFFIXES = "|".join(re.escape(endpoint) for endpoint in (*esa.TAP_CHAIN, "bucket") if endpoint != "esa")
POOL_SHARD_NAME = re.compile(rf"control_(?:positive|negative)_pool-[0-9a-f]{{64}}"
                             rf"(?:-(?:{TAP_MIRROR_SUFFIXES}))?\.parquet")


def seed_copier(url, stage):
    if not re.fullmatch(re.escape(seed_run.RUNS) + r"[a-zA-Z0-9][a-zA-Z0-9._-]*/out/?", url):
        raise ValueError(f"seed URL must be {seed_run.RUNS}<run>/out")
    executable = gcloud()
    url = url.rstrip("/")

    def copy(name):
        part = stage / name
        part.parent.mkdir(parents=True, exist_ok=True)
        if not seed_run.copy_part(executable, f"{url}/{name}", part):
            raise ValueError(f"shard seed is missing {name}")
        seed_run.reject_symlink(part)
        if not part.is_file():
            raise ValueError(f"seed product is not a regular file: {name}")
    return copy


def restore_inputs(url, data, step, *, merge):
    """Fetch only the products needed for this stage from an immutable seed's out folder."""
    seed_run.require_absent(data)
    data.parent.mkdir(parents=True, exist_ok=True)
    with fetch_routed.private_workspace(data, prefix="shard-seed-") as tmp:
        stage = Path(tmp) / "data"
        copy = seed_copier(url, stage)
        names = LEGACY_INPUTS if step == "legacy_items" else TRAINING_INPUTS
        for name in names:
            copy(name)
        if step == "training_set" and merge:
            copy("scan_law/validation.json")
            for name in TRAINING_PREP:
                copy(name)
            draw = training_set.read_draw_manifest(stage / "training_set/draw_manifest.json")
            manifests = {}
            for pool in draw["pools"]:
                name = pool["shard"]
                if not POOL_SHARD_NAME.fullmatch(name):
                    raise ValueError("invalid training pool checkpoint name in seed")
                if pool["status"] != "MISSING":
                    request = f"training_set/esa/requests/{name}"
                    copy(request)
                    receipt = esa.Shards.receipt(stage / request)
                    manifests.update(seed_run.manifests_from_routing([receipt.get("endpoint_attempts")], request))
            for name, digest in sorted(manifests.items()):
                proof = f"training_set/esa/{name}"
                copy(proof)
                if shards.sha(stage / proof) != digest:
                    raise ValueError(f"seed bucket provenance digest mismatch: {proof}")
        seed_run.publish_directory(stage, data)


def continue_training(url, data, code):
    """Restore only the validated merged training inputs needed by inject and practice."""
    esa_gaps.announce("training_set", frozenset())
    out = data / "training_set"
    seed_run.require_absent(out)
    controls = tuple(f"controls/{kind}/sample.parquet" for kind in ("positive", "negative"))
    with fetch_routed.private_workspace(data, prefix="continue-training-") as tmp:
        stage = Path(tmp)
        copy = seed_copier(url, stage)
        copy(MERGE_RECEIPT)
        record = shards.read_json(stage / MERGE_RECEIPT)
        # Check the restored controls before installing anything into D.
        if (record["code_sha"] != code or type(record["fetch_rc"]) is not int or record["fetch_rc"] not in (0, 1)
                or record["inputs_sha256"]["candidates/candidates.parquet"]
                != shards.sha(data / "candidates/candidates.parquet")):
            raise ValueError("merged training seed does not match the candidate input or code")
        provenance_input = f"candidates/{provenance.TABLE}"
        audit = data / provenance_input
        if not audit.is_file() or record["inputs_sha256"].get(provenance_input) != shards.sha(audit):
            raise ValueError("merged training seed does not match local candidate event provenance")
        for name in (*TRAINING_INPUTS[:2], *TRAINING_PREP[1:], *TRAINING_DOWNSTREAM):
            copy(name)
        manifest = training_set.read_draw_manifest(stage / "training_set/manifest.json")
        exclusions = {row["path"]: row["sha256"] for row in manifest["exclusions"]}
        if (manifest["draw_sha256"] != record["inputs_sha256"]["training_set/private/draw.parquet"]
                or shards.sha(stage / TRAINING_INPUTS[1]) != record["inputs_sha256"][TRAINING_INPUTS[1]]
                or any(exclusions[path] != shards.sha(data / path) for path in controls)
                or any(exclusions[path] != shards.sha(stage / path) for path in TRAINING_PREP[1:])):
            raise ValueError("merged training seed does not match the draw or exclusion files")
        training_set.check_build(stage)
        seed_run.publish_directory(stage / "training_set", out)
    return int(bool(record["fetch_rc"] or manifest["shortfalls"]))


def make_plan(data, step, count, code_sha):
    files = LEGACY_INPUTS if step == "legacy_items" else TRAINING_INPUTS
    inputs = {name: shards.sha(data / name) for name in files}
    if step == "legacy_items":
        rows = legacy.intake(data, legacy.control_key(data))
        items = list(rows)
    else:
        roster = candidates.parquet_rows(data / "candidates/candidates.parquet", candidates.CANDIDATE_SCHEMA)
        provenance.require_candidates(data, roster)
        rows, _ = training_set.frozen_draw(data)
        items = sorted(training_set.unique_sources(rows))
    return shards.Plan(step, inputs, items, count, code_sha), rows


def legacy_verifier(items):
    def verify(code, stage):
        result = shards.read_json(stage / "result.json")
        entry = result["packet"]
        item = items[code]
        if (entry["source_id"] != item["row"]["source_id"] or entry["variant"] != item["variant"]
                or entry["marked_transit_ids"] != item["marked_ids"] or not isinstance(result["missing"], dict)):
            raise ValueError(f"{code}: historical checkpoint does not match the fixed intake")
        packet = stage / code
        packet.mkdir()
        for name in legacy.FILES:
            (stage / name).rename(packet / name)
        legacy.verify_packet(packet, entry)
        obs = legacy.read_json(packet / "observations.json")
        entries = {"af": legacy.read_json(packet / "raw_af.json"),
                   **{f"surveys/{key}": value for key, value in obs.get("surveys", {}).items()},
                   **{key: value for key, value in obs.items()
                      if isinstance(value, dict) and value.get("unavailable")}}
        return [f"{name}: {prod['unavailable']}" for name, prod in sorted(entries.items())
                if prod.get("unavailable")]

    return verify


def build_legacy(store, plan, items, index, root):
    def variant_order(code):
        return legacy.VARIANTS.index(items[code]["variant"])

    with ExitStack() as acquisition:
        variant, builder, pool = None, None, None

        def produce(code, stage):
            nonlocal variant, builder, pool
            item = items[code]
            if variant != item["variant"]:
                acquisition.close()
                variant = item["variant"]
                builder = acquisition.enter_context(legacy.legacy_builder(variant, root))
                pool = acquisition.enter_context(ThreadPoolExecutor(shards.request_cap(plan.count)))
            record, missing = legacy.build_one(builder, item, pool, stage)
            for name in legacy.FILES:
                (stage / code / name).rename(stage / name)
            (stage / code).rmdir()
            (stage / "result.json").write_bytes(shards.json_bytes(dict(packet=record, missing=missing)))

        return shards.build(store, plan, index, root, LEGACY_FILES, legacy_verifier(items), produce,
                            acquisition_key=variant_order)


def merge_legacy(store, plan, items, data):
    with fetch_routed.private_workspace(data, prefix="legacy-assembly-") as tmp:
        stage = Path(tmp)

        def consume(code, item):
            (item / code).rename(stage / code)
            (item / "result.json").rename(stage / f"{code}.json")

        def load(code, packets):
            shutil.copytree(stage / code, packets / code)
            result = shards.read_json(stage / f"{code}.json")
            return result["packet"], result["missing"]

        shards.merge(store, plan, data, LEGACY_FILES, legacy_verifier(items), consume)
        return legacy._build(data, load_packet=load)


def epoch_endpoint_matches(job, log):
    endpoint = log.get("endpoint", "esa")
    url = log.get("url")
    if endpoint == "esa":
        return (url == job.url and log.get("host") in (None, urlsplit(job.url).hostname)
                and log.get("endpoint_query") in (None, job.query))
    if endpoint is None:
        return (log.get("status") == esa.FAILED
                and all(log.get(name) is None for name in ("url", "host", "endpoint_query")))
    if endpoint == "aip" and isinstance(url, str):
        parsed = urlsplit(url)
        return (parsed.scheme == "https" and parsed.netloc == urlsplit(esa.AIP_DATALINK).netloc
                and log.get("host") == parsed.hostname and log.get("endpoint_query") == url)
    if endpoint == "bucket" and (job.product == "phot" or log.get("status") == esa.FAILED) and isinstance(url, str):
        return url.startswith("gs://")
    if endpoint == "dza" and isinstance(url, str):
        return url.startswith(fetch_routed.fetch_dza.TILES + "/")
    return False


def epoch_receipts(sid, stage, *, bucket_only=False, declared=frozenset()):
    reasons = []
    for product in PRODUCTS:
        path = stage / f"{product}.parquet"
        job = esa.Job(product, (sid,))
        with pq.ParquetFile(path) as part:
            log = esa.Shards.receipt(path)
            size = part.metadata.num_rows
            if (not part.schema_arrow.equals(esa.SCHEMAS[product], check_metadata=False)
                    or type(log.get("source_id")) is not int
                    or type(log.get("rows")) is not int
                    or any(log.get(key) != value for key, value in dict(
                        source_id=sid, product=product, query=job.query, rows=size).items())
                    or not epoch_endpoint_matches(job, log)
                    or (bucket_only and log.get("endpoint") != "bucket")
                    or bool(size) != (log.get("status") == "RETURNED")
                    or log.get("status") not in ("RETURNED", "EMPTY", esa.FAILED)
                    or (size and set(part.read(columns=["source_id"])["source_id"].to_pylist()) != {sid})):
                raise ValueError(f"{sid}: invalid {product} receipt or data")
            if log["status"] == esa.FAILED:
                if not isinstance(log.get("reason"), str) or not log["reason"]:
                    raise ValueError(f"{sid}: missing {product} failure reason")
                if (product, log["reason"]) not in declared:
                    reasons.append(f"{product}: {log['reason']}")
    epoch_bytes(stage)
    return reasons


def epoch_bytes(stage):
    used = shards.read_json(stage / "bytes.json")
    if type(used) is not int or used < 0:
        raise ValueError("invalid ESA checkpoint byte count")
    return used


def build_training(store, plan, index, root, maximum):
    # A single client makes one request at a time, within request_cap(count). The same
    # response budget is split across the workers, with any unused bytes available for merge TAP.
    base, remainder = divmod(maximum, plan.count)
    client = esa.Client(base + (index < remainder))
    route = fetch_routed.configured()
    declared = esa_gaps.declare("training_set/build", routed=route is not None)
    esa_gaps.announce("training_set/build", declared)
    used = 0

    def produce(sid, stage):
        client.budget.used = used
        with (esa_gaps.active_declaration("training_set/build", declared),
              fetch_routed.request_workspace(stage, client, root, retain=False) as parts):
            for product in PRODUCTS:
                job = esa.Job(product, (sid,))
                if route:
                    path, = route.run(parts, [job], bucket_only=True)
                else:
                    path = parts.run(job)
                    # Do not let per-item retries reopen breakers for every remaining product.
                    # Open breakers stay open while other eligible endpoints can still be tried.
                    path, = parts.retry([job], [path], probe_breakers=False)
                if path is None or client.budget.stopped:
                    raise esa.VolumeStop(f"{plan.folder(index)} exhausted its ESA budget at source {sid}")
                shutil.copyfile(path, stage / f"{product}.parquet")
        (stage / "bytes.json").write_bytes(shards.json_bytes(client.budget.used - used))

    def consume(sid, stage):
        nonlocal used
        used += epoch_bytes(stage)
        if used > client.budget.maximum:
            raise esa.VolumeStop(f"{plan.folder(index)} checkpoints exceed this launch's ESA budget")

    def verify(sid, stage):
        return epoch_receipts(sid, stage, bucket_only=bool(route), declared=declared)

    return shards.build(store, plan, index, root, EPOCH_FILES, verify, produce, consume=consume)


def merge_training(store, plan, data, prefix, maximum, bulk_maximum):
    route = fetch_routed.configured()
    build_declared = esa_gaps.declare("training_set/build", routed=route is not None)
    merge_declared = esa_gaps.declare("merge_training_set", routed=route is not None)
    esa_gaps.announce("merge_training_set", merge_declared)

    def verify(sid, stage):
        return epoch_receipts(sid, stage, bucket_only=bool(route), declared=build_declared)

    with fetch_routed.private_workspace(data, prefix="training-assembly-") as tmp:
        stage = Path(tmp)
        used = 0
        checkpoints = {}

        def consume(sid, part):
            nonlocal used
            used += epoch_bytes(part)
            for product in PRODUCTS:
                path = part / f"{product}.parquet"
                job = esa.Job(product, (sid,))
                name = esa.request_shard_name(job, esa.Shards.receipt(path).get("endpoint", "esa"))
                checkpoints[product, sid] = path.rename(stage / name)

        shards.merge(store, plan, data, EPOCH_FILES, verify, consume)
        if used > maximum:
            raise esa.VolumeStop("training_set checkpoints exceed the configured total ESA budget")

        def acquire(out, client, only):
            ids, missing = esa.source_plan(out, only, None)
            if ids != plan.items or any(missing[p] != ids for p in PRODUCTS):
                raise ValueError("training source plan changed after shard validation")
            client.budget.used = used
            with (esa_gaps.active_declaration("merge_training_set", merge_declared),
                  fetch_routed.request_workspace(out / "esa", client, data) as parts):
                jobs = [esa.tap_job("source", ids) for ids in batched(ids, esa.CHUNK_IDS)]
                parts.merge("source", route.run(parts, jobs, bucket_only=True) if route else
                            parts.run_jobs(jobs))
                for product in PRODUCTS:
                    paths = []
                    for sid in ids:
                        checkpoint = checkpoints[product, sid]
                        destination = parts.path / checkpoint.name
                        # atomic-publication: destination
                        with TemporaryDirectory(dir=destination.parent, prefix=".checkpoint-publish-") as tmp:
                            completed = Path(tmp) / checkpoint.name
                            shutil.copyfile(checkpoint, completed)
                            completed.rename(destination)
                        paths.append(destination)
                    parts.merge(product, paths)
                return parts.finish(declared=merge_declared)

        with esa_gaps.active_declaration("merge_training_set", merge_declared):
            return c1_inputs.fetch_events(data, esa.Client(maximum), prefix, bulk_maximum, acquire=acquire)


@dataclass(frozen=True)
class PerSourcePlan:
    step: str
    inputs: dict
    items: list
    count: int
    code_sha: str

    def __post_init__(self):
        if self.step not in PER_SOURCE_STEPS:
            raise ValueError(f"Unknown per-source shard step: {self.step!r}")
        shards.check_count(self.count)
        if not re.fullmatch(r"(?:[a-f0-9]{40}|[a-f0-9]{64})", self.code_sha):
            raise ValueError("invalid WORK_CODE_SHA")
        if (not self.items or any(type(x) is not int or x <= 0 for x in self.items)
                or self.items != sorted(set(self.items))):
            raise ValueError("per-source shard plan needs non-empty unique sorted positive int64 source_ids")

    def folder(self, index):
        shards.partition(self.items, index, self.count)
        return f"{self.step}/{index}-of-{self.count}"

    def selected(self, index):
        return shards.partition(self.items, index, self.count)

    def header(self, index):
        return dict(version=1, step=self.step, index=index, count=self.count,
                    code_sha=self.code_sha, inputs_sha256=self.inputs)

    def chunks(self, index, chunk_size):
        if type(chunk_size) is not int or chunk_size < 1:
            raise ValueError(f"chunk_size must be positive int, got {chunk_size!r}")
        selected = self.selected(index)
        return [selected[i:i + chunk_size] for i in range(0, len(selected), chunk_size)]


def _read_candidate_sids(data):
    cand_path = Path(data) / "candidates/candidates.parquet"
    if not cand_path.is_file():
        raise ValueError(f"Missing candidates/candidates.parquet in {data}")
    sids = pq.read_table(cand_path, columns=["source_id"])["source_id"].to_pylist()
    if not sids or any(type(s) is not int or s <= 0 for s in sids) or len(sids) != len(set(sids)):
        raise ValueError("candidates/candidates.parquet requires non-empty unique positive int64 source_ids")
    return sorted(sids)


def make_per_source_plan(data, step, count, code_sha):
    """Build a deterministic per-source shard plan hashed to the exact upstream inputs."""
    if step not in PER_SOURCE_STEPS:
        raise ValueError(f"Unknown per-source shard step: {step!r}")
    root = Path(data)
    items = _read_candidate_sids(root)
    req, opt = seed_run.PER_SOURCE_SEED_INPUTS[step]
    inputs = {}
    for rel in (*req, *opt):
        p = root / rel
        if p.is_file():
            inputs[rel] = shards.sha(p)
        elif rel == "candidates/candidates.parquet":
            raise ValueError(f"Missing required shard plan input: {rel}")
    return PerSourcePlan(step, inputs, items, count, code_sha)


def _write_filtered_parquet(src_path, dst_path, keep_ids, *, col="source_id"):
    tbl = pq.read_table(src_path)
    dst_path.parent.mkdir(parents=True, exist_ok=True)
    if col in tbl.schema.names and tbl.num_rows:
        mask = pa.compute.is_in(tbl[col], value_set=pa.array(sorted(keep_ids), type=pa.int64()))
        tbl = tbl.filter(mask)
    pq.write_table(tbl, dst_path, compression="zstd")


def _sort_key_tuple(row, keys):
    out = []
    for k in keys:
        v = row.get(k)
        out.append((1, "") if v is None else (0, v))
    return tuple(out)


def _prepare_artefacts_context(data, *, run_class=None, g7_record_path=None, per_bin=None):
    return artefacts.prepare_run(data, run_class=run_class, g7_record_path=g7_record_path, per_bin=per_bin)


def _produce_artefacts_chunk(ctx, chunk_ids, stage):
    cal = ctx["calibration"]
    tests_out, scans_out, non_pos, prov_counts = artefacts.evaluate_sources(ctx, chunk_ids)
    pq.write_table(pa.Table.from_pylist(tests_out, schema=artefacts.TEST_SCHEMA), stage / "tests.parquet", compression="zstd")
    pq.write_table(pa.Table.from_pylist(scans_out, schema=artefacts.SCAN_SCHEMA), stage / "scans.parquet", compression="zstd")
    meta = dict(
        calibration_sha256=ctx["calibration_sha256"], af_active=cal.k5 is not None, k1_active=cal.k1 is not None,
        event_log=ctx["event_log_context"].summary(), scan_law_validation=ctx["validation"],
        scan_angle_provenance=prov_counts, sources_with_non_positive_g_depth=non_pos,
        test4_regrouped_reference_sha256=ctx["test4_regrouped_reference_sha256"],
        test4_wide_digest=ctx["test4_wide_digest"],
    )
    (stage / "meta.json").write_bytes(shards.json_bytes(meta))


def _stage_filtered_esa(data, croot, chunk_ids):
    """Filter per-source ESA files and log.parquet to chunk_ids so candidate_receipts stays exact."""
    esa_src = data / "esa"
    esa_dst = croot / "esa"
    esa_dst.mkdir(parents=True, exist_ok=True)
    keep = set(chunk_ids)
    for prod in ESA_SHARD_PRODUCTS:
        p = esa_src / f"{prod}.parquet"
        if not p.is_file():
            continue
        if prod == "gaia_gap":
            shutil.copyfile(p, esa_dst / p.name)
        else:
            col = "target_source_id" if prod == "field" else "source_id"
            _write_filtered_parquet(p, esa_dst / p.name, chunk_ids, col=col)
    # PC1 = (a): per-source Eq. 75 astrometry follows the chunk like the per-source ESA products.
    astrometry = data / events.SOURCE_ASTROMETRY_FILE
    if astrometry.is_file():
        _write_filtered_parquet(astrometry, croot / events.SOURCE_ASTROMETRY_FILE, chunk_ids)
    log_path = esa_src / "log.parquet"
    if log_path.is_file():
        tbl = pq.read_table(log_path)
        sids = tbl["source_id"].to_pylist()
        mask = pa.array([sid is None or sid in keep for sid in sids], type=pa.bool_())
        pq.write_table(tbl.filter(mask), esa_dst / "log.parquet", compression="zstd")
    for extra in ("gaia-dr4-event-log.zip", "bucket_provenance"):
        ep = esa_src / extra
        if ep.exists():
            (esa_dst / extra).symlink_to(ep.resolve())
    batches_src = esa_src / calibration_receipt.PHOT_BATCHES
    chunk_phot = esa_dst / "phot.parquet"
    if batches_src.is_file() and chunk_phot.is_file():
        parent_batches = calibration_receipt._parse_batch_records(batches_src)
        chunk_phot_sha = calibration_receipt.file_sha256(chunk_phot)
        kept_batches = []
        for rec in parent_batches:
            kept_sources = {k: v for k, v in rec["sources"].items() if k.isdigit() and int(k) in keep}
            if kept_sources:
                kept_batches.append((rec["writer"], rec["origin"], kept_sources))
        if not kept_batches:
            kept_batches.append((parent_batches[0]["writer"], parent_batches[0]["origin"], {}))
        prev_sha = None
        for idx, (writer, origin, kept_sources) in enumerate(kept_batches):
            calibration_receipt.write_phot_batch(
                esa_dst,
                writer=writer,
                origin=origin,
                prev_phot_sha256=prev_sha,
                post_phot_sha256=chunk_phot_sha,
                sources=kept_sources,
                replace=(idx == 0),
            )
            prev_sha = chunk_phot_sha


def _produce_events_chunk(data, chunk_ids, stage):
    with fetch_routed.private_workspace(stage, prefix="ev-chunk-") as tmp:
        croot = Path(tmp) / "data"
        croot.mkdir()
        _write_filtered_parquet(data / "candidates/candidates.parquet", croot / "candidates/candidates.parquet", chunk_ids)
        prov_src = data / "candidates/event_provenance.parquet"
        if prov_src.is_file():
            _write_filtered_parquet(prov_src, croot / "candidates/event_provenance.parquet", chunk_ids)
        _stage_filtered_esa(data, croot, chunk_ids)
        summary = events.build(croot)
        for name in ("lightcurve.parquet", "marked.parquet", "sources.parquet"):
            shutil.copyfile(croot / "events" / name, stage / name)
        (stage / "meta.json").write_bytes(shards.json_bytes(dict(
            event_log=summary["event_log"], source_astrometry_sha256=_seed_source_astrometry_digest(data))))


def _seed_source_astrometry_digest(data):
    """SHA-256 of the seed's full Eq. 75 source table that the chunk filtered, or ABSENT."""
    path = Path(data) / events.SOURCE_ASTROMETRY_FILE
    return calibration_receipt.file_sha256(path) if path.is_file() else SOURCE_ASTROMETRY_ABSENT


def _require_seed_source_astrometry(data, run_class):
    """RELEASE or bucket-source events workers never build chunks without the esa-stage table (fail closed)."""
    if (Path(data) / events.SOURCE_ASTROMETRY_FILE).is_file():
        return
    if run_class == "RELEASE" or os.environ.get("REBUILD_BUCKET_SOURCE", "").strip():
        raise ValueError(
            f"events shard seed lacks {events.SOURCE_ASTROMETRY_FILE}; the esa stage must stage it before the events "
            f"fleet (RELEASE or REBUILD_BUCKET_SOURCE run), refusing chunks with '{events.OFFSET_NO_SOURCE_ASTROMETRY}'"
        )


def _produce_novelty_chunk(data, chunk_ids, stage, *, snapshot):
    snap = data / ".novelty_snapshot" if snapshot is None else Path(snapshot)
    with fetch_routed.private_workspace(stage, prefix="nov-chunk-") as tmp:
        croot = Path(tmp) / "data"
        croot.mkdir()
        _write_filtered_parquet(data / "candidates/candidates.parquet", croot / "candidates/candidates.parquet", chunk_ids)
        _stage_filtered_esa(data, croot, chunk_ids)
        rc = novelty.main(["--data", str(croot), "--snapshot", str(snap)])
        if rc != 0:
            raise ValueError(f"sharded novelty chunk failed with exit code {rc}")
        for name in _PER_SOURCE_FILES["novelty"]:
            shutil.copyfile(croot / "novelty" / name, stage / name)


def _produce_scan_law_chunk(data, chunk_ids, stage, *, archive=None, wanted_by_sid=None):
    if archive is None:
        route = fetch_routed.configured()
        if route is None:
            raise ValueError("Commanded scan-law inputs require REBUILD_BUCKET_SOURCE")
        archive = route.archive
    if wanted_by_sid is not None:
        wanted = [r for sid in chunk_ids for r in wanted_by_sid.get(sid, ())]
    else:
        keep = set(chunk_ids)
        wanted = [r for r in scan_law.requests_for(data, uniform=True, comparison=False) if r["source_id"] in keep]
    tracks, receipts = scan_law.staged_tracks(archive, scan_law.target_times(wanted))
    rows, report = scan_law.uniform_angles(wanted, tracks, None)
    pairs = []
    for r_in, r_out in zip(wanted, rows, strict=True):
        angle = r_out["scan_pos_angle"]
        measured = r_in["measured"]
        if measured and angle is not None:
            pairs.extend([angle, value, origin] for origin, values in measured.items() for value in values)
    if len(pairs) != report["n_pairs"]:
        raise ValueError(f"scan_law pair count mismatch: {len(pairs)} != {report['n_pairs']}")
    pq.write_table(pa.Table.from_pylist(rows, schema=scan_law.ANGLE_SCHEMA), stage / "angles.parquet", compression="zstd")
    (stage / "meta.json").write_bytes(shards.json_bytes(dict(
        pairs=pairs, matched_transits=report["n_matched_measured_transits"],
        unmatched=report["n_unmatched_measured_transits"],
        missing_matches=dict(sorted(report["misses"].items())),
        staged_files=receipts, input_error=None,
    )))


def _require_positive_max_gb(max_gb, label):
    if (max_gb is None or isinstance(max_gb, bool) or not isinstance(max_gb, (int, float))
            or not math.isfinite(max_gb) or max_gb <= 0):
        raise ValueError(f"{label} requires a finite positive max_gb, got {max_gb!r}")
    return float(max_gb)


def _produce_esa_chunk(data, chunk_ids, stage, *, max_gb=None, esa_runner=None):
    cap_gb = _require_positive_max_gb(max_gb, "sharded esa chunk")
    if int(cap_gb * esa.GB) < 1:
        raise ValueError(f"sharded esa chunk byte budget is below 1 byte (max_gb={cap_gb!r})")
    with fetch_routed.private_workspace(stage, prefix="esa-chunk-") as tmp:
        croot = Path(tmp) / "data"
        croot.mkdir()
        _write_filtered_parquet(data / "candidates/candidates.parquet", croot / "candidates/candidates.parquet", chunk_ids)
        prov_src = data / "candidates/event_provenance.parquet"
        if prov_src.is_file():
            _write_filtered_parquet(prov_src, croot / "candidates/event_provenance.parquet", chunk_ids)
        if esa_runner is not None:
            esa_runner(croot, chunk_ids)
        else:
            cmd = [sys.executable, "-B", "-m", "cat1.fetch_esa", "--data", str(croot),
                   "--max-gb", str(cap_gb), "candidate-sources", "--rebuild"]
            res = subprocess.run(cmd, capture_output=True, text=True)
            if res.returncode != 0:
                raise ValueError(f"sharded esa chunk failed (rc={res.returncode}): {res.stderr.strip()}")
        esa_out = croot / "esa"
        for prod in ESA_SHARD_PRODUCTS:
            p = esa_out / f"{prod}.parquet"
            if p.is_file():
                shutil.copyfile(p, stage / f"{prod}.parquet")
            else:
                pq.write_table(pa.Table.from_pylist([], schema=esa.SCHEMAS[prod]), stage / f"{prod}.parquet", compression="zstd")
        log_path = esa_out / "log.parquet"
        if log_path.is_file():
            shutil.copyfile(log_path, stage / "log.parquet")
        else:
            pq.write_table(pa.Table.from_pylist([], schema=esa.LOG_SCHEMA), stage / "log.parquet", compression="zstd")
        sum_path = esa_out / "summary.json"
        if sum_path.is_file():
            chunk_sum = json.loads(sum_path.read_text(encoding="utf-8"))
            meta = dict(
                declared_unavailability=chunk_sum.get("declared_unavailability", []),
                declared_by_step=chunk_sum.get("declared_by_step", {}),
                bytes_this_run=int(chunk_sum.get("bytes_this_run", 0)),
                max_bytes=int(chunk_sum.get("max_bytes", 0)),
                volume_stopped=bool(chunk_sum.get("volume_stopped", False)),
            )
        elif esa_runner is None:
            raise ValueError("sharded esa chunk did not produce esa/summary.json")
        else:
            meta = dict(
                declared_unavailability=[], declared_by_step={},
                bytes_this_run=0, max_bytes=int(cap_gb * esa.GB), volume_stopped=False,
            )
        (stage / "meta.json").write_bytes(shards.json_bytes(meta))


def _verify_per_source_chunk(step, chunk_ids, stage):
    keep = set(chunk_ids)
    names = _PER_SOURCE_FILES[step]
    for name in names:
        p = stage / name
        if not p.is_file():
            raise ValueError(f"Missing {step} chunk output {name}")
        if name.endswith(".parquet") and name not in ("gaia_gap.parquet", "log.parquet"):
            col = "target_source_id" if name == "field.parquet" else "source_id"
            tbl = pq.read_table(p, columns=[col])
            sids = set(tbl[col].to_pylist())
            if sids - keep:
                raise ValueError(f"{step}/{name} contains foreign source_id(s) outside chunk")


def _load_per_source_manifest(store, plan, index, destination, *, required):
    name = f"{plan.folder(index)}/manifest.json"
    if not store.get(name, destination):
        if required:
            raise ValueError(f"missing or incomplete shard {plan.folder(index)} (no manifest)")
        return None
    record = shards.read_json(destination)
    expected_hdr = plan.header(index)
    if (not isinstance(record, dict) or record.get("complete") is not True
            or shards.json_bytes({k: record.get(k) for k in expected_hdr}) != shards.json_bytes(expected_hdr)
            or shards.json_bytes(record.get("items")) != shards.json_bytes(plan.selected(index))
            or not isinstance(record.get("chunks"), list)):
        raise ValueError(f"invalid or incomplete shard {plan.folder(index)} (manifest does not match the plan)")
    return record


def _check_per_bin_key(store, folder, work, per_bin):
    """r618 L2: an artefacts shard folder reuses chunks only under the per_bin.json it was first built with.

    The chunk header holds code_sha and inputs_sha256 but not the per_bin hash, so a relaunch under the same
    SHARD_RUN_PREFIX and code SHA with another per_bin.json would reuse stale chunks. The key object is written
    create-only before the first chunk; a different per_bin.json (or None versus a file) refuses the build.
    """
    want = shards.json_bytes(dict(per_bin_sha256=None if per_bin is None else shards.sha(Path(per_bin))))
    path = work / "per_bin_key.json"
    name = f"{folder}/per_bin_key.json"
    if store.get(name, path):
        if path.read_bytes() != want:
            raise ValueError(f"shard {folder} was built with a different per_bin.json; use a new SHARD_RUN_PREFIX")
        return
    path.write_bytes(want)
    store.put(name, path)


def _check_same_per_bin_keys(store, plan, work):
    """r618 L2: refuse to merge artefacts shards built with different (or unrecorded) per_bin.json files."""
    keys = set()
    for i in range(plan.count):
        path = work / f"per-bin-key-{i}.json"
        if not store.get(f"{plan.folder(i)}/per_bin_key.json", path):
            raise ValueError(f"shard {plan.folder(i)} has no per_bin key")
        keys.add(path.read_bytes())
    if len(keys) != 1:
        raise ValueError("artefacts shards were built with different per_bin.json files")


def build_per_source_shard(
    store, plan, index, data, *, chunk_size=DEFAULT_CHUNK_SIZE, snapshot=None, archive=None,
    bucket_prefix=None, max_gb=None, run_class=None, g7_record_path=None, esa_runner=None, per_bin=None,
):
    """Run one sharded per-source step with create-only chunk checkpoints and full resume."""
    root = Path(data)
    step_max_gb = _require_positive_max_gb(max_gb, f"sharded {plan.step}") if plan.step == "esa" else max_gb
    folder = plan.folder(index)
    names = _PER_SOURCE_FILES[plan.step]
    if plan.step == "events":
        _require_seed_source_astrometry(root, run_class)
    with fetch_routed.private_workspace(root, prefix=f"ps-shard-{plan.step}-") as scratch:
        work = Path(scratch)
        man_path = work / "manifest.json"
        if plan.step == "artefacts":
            _check_per_bin_key(store, folder, work, per_bin)
        previous = _load_per_source_manifest(store, plan, index, man_path, required=False)
        if previous is not None:
            for ch in previous["chunks"]:
                c_idx = ch["chunk_index"]
                zp = work / f"check-{c_idx:05d}.zip"
                if not store.get(f"{folder}/chunks/{c_idx:05d}.zip", zp) or shards.sha(zp) != ch["sha256"]:
                    raise ValueError(f"incomplete shard {folder}: missing or corrupt chunk {c_idx}")
                c_stage = work / f"unpack-{c_idx:05d}"
                c_stage.mkdir()
                shards.unpack(zp, c_stage, dict(plan.header(index), chunk_index=c_idx, items=ch["items"]), names)
                _verify_per_source_chunk(plan.step, ch["items"], c_stage)
            return previous

        chunk_list = plan.chunks(index, chunk_size)
        art_ctx = None
        sl_wanted_by_sid = None
        records = []
        with AcquisitionProgress(f"{plan.step}/chunks", len(chunk_list)) as progress:
            for c_idx, chunk_ids in enumerate(chunk_list):
                c_dir = work / f"chunk-{c_idx:05d}"
                c_dir.mkdir()
                zp = c_dir / "chunk.zip"
                ckpt_name = f"{folder}/chunks/{c_idx:05d}.zip"
                header = dict(plan.header(index), chunk_index=c_idx, items=chunk_ids)
                if store.get(ckpt_name, zp):
                    shards.unpack(zp, c_dir, header, names)
                    _verify_per_source_chunk(plan.step, chunk_ids, c_dir)
                else:
                    if plan.step == "events":
                        _produce_events_chunk(root, chunk_ids, c_dir)
                    elif plan.step == "artefacts":
                        if art_ctx is None:
                            art_ctx = _prepare_artefacts_context(
                                root, run_class=run_class, g7_record_path=g7_record_path, per_bin=per_bin,
                            )
                        _produce_artefacts_chunk(art_ctx, chunk_ids, c_dir)
                    elif plan.step == "novelty":
                        _produce_novelty_chunk(root, chunk_ids, c_dir, snapshot=snapshot)
                    elif plan.step == "scan_law":
                        if sl_wanted_by_sid is None:
                            sl_wanted_by_sid = defaultdict(list)
                            for r in scan_law.requests_for(root, uniform=True, comparison=False):
                                sl_wanted_by_sid[r["source_id"]].append(r)
                        _produce_scan_law_chunk(root, chunk_ids, c_dir, archive=archive, wanted_by_sid=sl_wanted_by_sid)
                    elif plan.step == "esa":
                        chunk_max_gb = step_max_gb * len(chunk_ids) / len(plan.items)
                        _produce_esa_chunk(root, chunk_ids, c_dir, max_gb=chunk_max_gb, esa_runner=esa_runner)
                    _verify_per_source_chunk(plan.step, chunk_ids, c_dir)
                    shards.pack(zp, c_dir, header, names)
                    store.put(ckpt_name, zp)
                records.append(dict(chunk_index=c_idx, items=chunk_ids, sha256=shards.sha(zp), files=list(names)))
                progress.complete()

        manifest = dict(
            plan.header(index), complete=True, items=plan.selected(index), chunk_size=chunk_size,
            counts=dict(items=len(plan.selected(index)), chunks=len(records)), chunks=records,
        )
        man_path.write_bytes(shards.json_bytes(manifest))
        store.put(f"{folder}/manifest.json", man_path)
        return manifest


def merge_per_source_shards(store, plan, data):
    """Verify all shards/chunks and write deterministic byte-identical merged outputs."""
    root = Path(data)
    names = _PER_SOURCE_FILES[plan.step]
    with fetch_routed.private_workspace(root, prefix=f"ps-merge-{plan.step}-") as scratch:
        work = Path(scratch)
        manifests = [_load_per_source_manifest(store, plan, i, work / f"man-{i}.json", required=True)
                     for i in range(plan.count)]
        if plan.step == "artefacts":
            _check_same_per_bin_keys(store, plan, work)
        seen_sids = set()
        chunk_dirs = []
        for i, man in enumerate(manifests):
            folder = plan.folder(i)
            shard_chunk_sids = []
            for ch in man["chunks"]:
                c_idx, c_items = ch["chunk_index"], ch["items"]
                for sid in c_items:
                    if sid in seen_sids:
                        raise ValueError(f"duplicate source_id {sid} across shards in {plan.step}")
                    seen_sids.add(sid)
                shard_chunk_sids.extend(c_items)
                zp = work / f"s{i}-c{c_idx:05d}.zip"
                if not store.get(f"{folder}/chunks/{c_idx:05d}.zip", zp) or shards.sha(zp) != ch["sha256"]:
                    raise ValueError(f"incomplete shard {folder}: missing or corrupt chunk {c_idx}")
                c_dir = work / f"u-{i}-{c_idx:05d}"
                c_dir.mkdir()
                shards.unpack(zp, c_dir, dict(plan.header(i), chunk_index=c_idx, items=c_items), names)
                _verify_per_source_chunk(plan.step, c_items, c_dir)
                chunk_dirs.append((c_items, c_dir))
            if sorted(shard_chunk_sids) != plan.selected(i):
                raise ValueError(f"invalid shard {folder}: chunk items do not match shard items")
        if sorted(seen_sids) != plan.items:
            raise ValueError(f"incomplete shard union for {plan.step}")

        if plan.step == "events":
            _merge_events_chunks(chunk_dirs, root)
        elif plan.step == "artefacts":
            _merge_artefacts_chunks(chunk_dirs, root, len(plan.items))
        elif plan.step == "novelty":
            _merge_novelty_chunks(chunk_dirs, root, plan.items)
        elif plan.step == "scan_law":
            _merge_scan_law_chunks(chunk_dirs, root)
        elif plan.step == "esa":
            _merge_esa_chunks(chunk_dirs, root)
    return dict(step=plan.step, count=plan.count, items=len(plan.items))


def _merge_events_chunks(chunk_dirs, root):
    lc_by_sid, mk_by_sid, src_rows = defaultdict(list), defaultdict(list), []
    ev_log_summary = None
    astrometry_digests = set()
    for _, c_dir in chunk_dirs:
        meta = shards.read_json(c_dir / "meta.json")
        if ev_log_summary is None:
            ev_log_summary = meta["event_log"]
        elif meta["event_log"] != ev_log_summary:
            raise ValueError("Mismatched event_log summary across events shards")
        astrometry_digests.add(meta.get("source_astrometry_sha256"))
        for r in pq.read_table(c_dir / "lightcurve.parquet").to_pylist():
            lc_by_sid[r["source_id"]].append(r)
        for r in pq.read_table(c_dir / "marked.parquet").to_pylist():
            mk_by_sid[r["source_id"]].append(r)
        src_rows.extend(pq.read_table(c_dir / "sources.parquet").to_pylist())
    astrometry_entry = _chunk_source_astrometry_entry(astrometry_digests, root)
    src_rows.sort(key=lambda r: r["source_id"])
    ordered_sids = [r["source_id"] for r in src_rows]
    lightcurve = [r for sid in ordered_sids for r in lc_by_sid.get(sid, ())]
    marked = [r for sid in ordered_sids for r in mk_by_sid.get(sid, ())]
    summary = {
        "lightcurve": len(lightcurve), "marked": len(marked), "sources": len(src_rows),
        "event_log": ev_log_summary,
        "sources_with_marks": sum(r["n_marked"] > 0 for r in src_rows),
        "single_scan_sources": sum(r["n_distinct_scans"] == 1 for r in src_rows),
        "sources_with_two_or_more_scans": sum(r["n_distinct_scans"] >= 2 for r in src_rows),
        "mark_basis": dict(Counter(r["mark_basis"] for r in src_rows)),
        "dossier_event_transits_match": {
            label: sum(r["dossier_event_transits_match"] is val for r in src_rows)
            for label, val in (("match", True), ("mismatch", False), ("unavailable", None))
        },
    }
    out = root / "events"
    out.mkdir(parents=True, exist_ok=True)
    for name, rows in zip(events.OUTPUTS, (lightcurve, marked, src_rows), strict=True):
        pq.write_table(pa.Table.from_pylist(rows, schema=events.OUTPUTS[name]), out / f"{name}.parquet", compression="zstd")
    phot_batches = calibration_receipt.verify_phot_batches(root)
    ev_outputs = {f"{name}_sha256": calibration_receipt.file_sha256(out / f"{name}.parquet") for name in events.OUTPUTS}
    ev_inputs = {
        "candidates": calibration_receipt.digest_entry(root, "candidates/candidates.parquet", "candidates"),
        "esa_phot": {"sha256": phot_batches["phot_parquet_sha256"], "absent_reason": None},
        "esa_phot_batches": {"sha256": phot_batches["phot_batches_sha256"], "absent_reason": None},
        "esa_ast": calibration_receipt.digest_entry(root, "esa/ast.parquet", "esa_ast"),
        "esa_af": calibration_receipt.digest_entry(root, "esa/af.parquet", "esa_af"),
        "esa_source": calibration_receipt.digest_entry(root, "esa/source.parquet", "esa_source"),
        "esa_source_astrometry": astrometry_entry,
        "esa_gaia_gap": calibration_receipt.digest_entry(
            root, "esa/gaia_gap.parquet", "esa_gaia_gap", absent_reason="esa/gaia_gap.parquet not present on disk",
        ),
    }
    summary["provenance"] = {
        "scan_group_d": calibration_receipt.DEFAULT_SCAN_GROUP_D,
        "phot_batches_count": phot_batches["batch_count"],
        "phot_origin_counts": dict(Counter(r["origin"] for r in lightcurve)),
        "inputs": ev_inputs,
        "outputs": ev_outputs,
    }
    tmp_summary = (out / "summary.json").with_suffix(".tmp")
    tmp_summary.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp_summary.replace(out / "summary.json")


def _chunk_source_astrometry_entry(digests, root):
    """Provenance of the Eq. 75 table the chunks actually read: one digest for all chunks, matching the merge root."""
    if len(digests) != 1 or None in digests:
        raise ValueError(f"events chunks disagree on {events.SOURCE_ASTROMETRY_FILE}: {sorted(map(str, digests))}")
    digest = next(iter(digests))
    on_disk = _seed_source_astrometry_digest(root)
    if on_disk != digest:
        raise ValueError(f"{events.SOURCE_ASTROMETRY_FILE} in the merge root ({on_disk}) differs from the table "
                         f"the events chunks read ({digest})")
    if digest == SOURCE_ASTROMETRY_ABSENT:
        return {"sha256": None, "absent_reason": f"{events.SOURCE_ASTROMETRY_FILE} absent from every events chunk seed: "
                                                 f"{events.OFFSET_NO_SOURCE_ASTROMETRY}"}
    return {"sha256": digest, "absent_reason": None}


def _merge_artefacts_chunks(chunk_dirs, root, n_candidates):
    tests_rows, scans_rows = [], []
    prov_counts = Counter()
    non_pos = 0
    shared = None
    for _, c_dir in chunk_dirs:
        meta = shards.read_json(c_dir / "meta.json")
        key_meta = {
            k: meta[k] for k in (
                "calibration_sha256", "af_active", "k1_active", "event_log",
                "scan_law_validation", "test4_regrouped_reference_sha256", "test4_wide_digest",
            )
        }
        if shared is None:
            shared = key_meta
        elif key_meta != shared:
            raise ValueError("Mismatched calibration or scan_law metadata across artefacts shards")
        prov_counts.update(meta["scan_angle_provenance"])
        non_pos += meta["sources_with_non_positive_g_depth"]
        tests_rows.extend(pq.read_table(c_dir / "tests.parquet").to_pylist())
        scans_rows.extend(pq.read_table(c_dir / "scans.parquet").to_pylist())
    tests_rows.sort(key=lambda r: (r["source_id"], r["test_number"]))
    scans_rows.sort(key=lambda r: (r["source_id"], r["scan_index"]))
    cal, _ = artefacts.read_calibration(root)
    artefacts.write_run_outputs(
        root, tests_rows, scans_rows,
        calibration=cal,
        calibration_sha256=shared["calibration_sha256"],
        event_log_summary=shared["event_log"],
        validation=shared["scan_law_validation"],
        scan_angle_provenance=prov_counts,
        sources_with_non_positive_g_depth=non_pos,
        test4_regrouped_reference_sha256=shared["test4_regrouped_reference_sha256"],
        test4_wide_digest=shared["test4_wide_digest"],
        n_sources=n_candidates,
    )
    calibration_receipt.check_pipeline_provenance(root)


def _merge_novelty_chunks(chunk_dirs, root, ordered_sids):
    manifest_bytes = None
    log_bytes = None
    dr4_list, positional, endpoints = [], [], []
    combined = None
    for _, c_dir in chunk_dirs:
        mb = (c_dir / "snapshot_manifest.json").read_bytes()
        lb = (c_dir / "log.parquet").read_bytes()
        if manifest_bytes is None:
            manifest_bytes, log_bytes = mb, lb
        elif mb != manifest_bytes:
            raise ValueError("Mismatched snapshot_manifest.json across novelty shards")
        for r in pq.read_table(c_dir / "endpoints.parquet").to_pylist():
            if combined is None:
                combined = dict(snapshot_sha256=r["snapshot_sha256"], snapshot_retrieved_utc=r["snapshot_retrieved_utc"])
            endpoints.append(r)
        for r in pq.read_table(c_dir / "matches.parquet").to_pylist():
            base = {k: v for k, v in r.items() if k not in ("snapshot_sha256", "snapshot_retrieved_utc")}
            if base["catalogue"] == novelty.CATALOGUES["dr4_veb"]:
                dr4_list.append(base)
            else:
                for drop in ("forward_count", "reverse_count", "usable"):
                    base.pop(drop, None)
                positional.append(base)
    cat_order = {novelty.CATALOGUES[k]: idx for idx, k in enumerate(("dr4_veb", "vsx", "simbad"))}
    cat_to_key = {v: k for k, v in novelty.CATALOGUES.items()}
    endpoints.sort(key=lambda r: (r["source_id"], cat_order.get(r["catalogue"], 99)))
    missing_by_sid = defaultdict(dict)
    for r in endpoints:
        if r["missing_reason"] is not None:
            missing_by_sid[r["source_id"]][cat_to_key[r["catalogue"]]] = r["missing_reason"]
    matches = dr4_list + lm.resolve_positional_associations(positional)
    matches.sort(key=lambda r: (r["source_id"], r["catalogue"], r["match_id"],
                                r["separation_arcsec"] or 0, r["gaia_solution_id"] or 0))
    by_id = defaultdict(list)
    for r in matches:
        by_id[r["source_id"]].append(r)
    combined = combined or dict(snapshot_sha256=None, snapshot_retrieved_utc=None)
    summary = [novelty.source_summary(sid, by_id[sid], missing_by_sid.get(sid, {})) | combined for sid in ordered_sids]
    out = root / "novelty"
    out.mkdir(parents=True, exist_ok=True)
    esa.write_table(out / "matches.parquet", pa.Table.from_pylist([r | combined for r in matches], schema=novelty.MATCH_SCHEMA))
    esa.write_table(out / "endpoints.parquet", pa.Table.from_pylist(endpoints, schema=novelty.ENDPOINT_SCHEMA))
    (out / "log.parquet").write_bytes(log_bytes)
    (out / "snapshot_manifest.json").write_bytes(manifest_bytes)
    esa.write_table(out / "sources.parquet", pa.Table.from_pylist(summary, schema=novelty.SUMMARY_SCHEMA))


def _merge_scan_law_chunks(chunk_dirs, root):
    rows_by_sid, pairs, misses = defaultdict(list), [], Counter()
    matched = unmatched = 0
    staged_files = input_error = None
    for _, c_dir in chunk_dirs:
        meta = shards.read_json(c_dir / "meta.json")
        if staged_files is None:
            staged_files, input_error = meta["staged_files"], meta["input_error"]
        elif meta["staged_files"] != staged_files or meta["input_error"] != input_error:
            raise ValueError("Mismatched staged_files or input_error across scan_law shards")
        pairs.extend(tuple(p) for p in meta["pairs"])
        matched += meta["matched_transits"]
        unmatched += meta["unmatched"]
        misses.update(meta["missing_matches"])
        for r in pq.read_table(c_dir / "angles.parquet").to_pylist():
            rows_by_sid[r["source_id"]].append(r)
    rows = [r for sid in sorted(rows_by_sid) for r in rows_by_sid[sid]]
    report = scan_law.validation(pairs, matched_transits=matched, unmatched=unmatched, missing_matches=misses, error=input_error)
    failures = [report["reason"]] if not report["passed"] and report["n_pairs"] > 0 else []
    report.update(mode=scan_law.UNIFORM, staged_files=staged_files, input_error=input_error,
                  numeric_validation_failed=bool(failures))
    if failures:
        reason = " ".join(dict.fromkeys(failures))
        report.update(passed=False, reason=reason, numeric_validation_reason=reason)
        for r in rows:
            r.update(scan_pos_angle=None, provenance=None)
    report["angles_by_provenance"] = dict(Counter(r["provenance"] for r in rows if r["provenance"]))
    report["n_transits"] = len(rows)
    curves, marked = [pq.read_table(root / "events" / f"{n}.parquet").to_pylist() for n in ("lightcurve", "marked")]
    scan_law.require_event_origins(curves, candidate=True)
    scan_law.require_event_origins(marked, candidate=True)
    ev_summary_path = root / "events/summary.json"
    pre_stage1 = calibration_receipt.verify_events_outputs(root) if ev_summary_path.is_file() else None
    out = root / "scan_law"
    out.mkdir(parents=True, exist_ok=True)
    scan_law.write_result(out, rows, report)
    scan_law.apply_uniform(root, curves, marked)
    for name, values in (("lightcurve", curves), ("marked", marked)):
        esa.write_table(root / "events" / f"{name}.parquet", pa.Table.from_pylist(values, schema=events.OUTPUTS[name]))
    if pre_stage1 is not None:
        ev_summary = json.loads(ev_summary_path.read_text(encoding="utf-8"))
        ev_prov = ev_summary["provenance"]
        existing_mat = ev_prov.get("scan_law_materialized")
        prev_mat = existing_mat if isinstance(existing_mat, dict) else {}
        ev_prov["scan_law_materialized"] = {
            "pre_lightcurve_sha256": prev_mat.get("pre_lightcurve_sha256") or pre_stage1["outputs"]["lightcurve_sha256"],
            "pre_marked_sha256": prev_mat.get("pre_marked_sha256") or pre_stage1["outputs"]["marked_sha256"],
            "validation_sha256": calibration_receipt.file_sha256(out / "validation.json"),
            "angles_sha256": calibration_receipt.file_sha256(out / "angles.parquet"),
        }
        ev_prov["outputs"]["lightcurve_sha256"] = calibration_receipt.file_sha256(root / "events/lightcurve.parquet")
        ev_prov["outputs"]["marked_sha256"] = calibration_receipt.file_sha256(root / "events/marked.parquet")
        scan_law.write_json(ev_summary_path, ev_summary)


def _merge_esa_chunks(chunk_dirs, root):
    out = root / "esa"
    out.mkdir(parents=True, exist_ok=True)
    for prod in ESA_SHARD_PRODUCTS:
        rows = []
        for _, c_dir in chunk_dirs:
            rows.extend(pq.read_table(c_dir / f"{prod}.parquet").to_pylist())
        if prod == "gaia_gap":
            seen, dedup = set(), []
            for r in rows:
                key = json.dumps(r, sort_keys=True)
                if key not in seen:
                    seen.add(key)
                    dedup.append(r)
            rows = sorted(dedup, key=lambda r: json.dumps(r, sort_keys=True))
        else:
            rows.sort(key=lambda r: _sort_key_tuple(r, _ESA_SORT_KEYS[prod]))
        pq.write_table(pa.Table.from_pylist(rows, schema=esa.SCHEMAS[prod]), out / f"{prod}.parquet", compression="zstd")
    log_rows, seen_global = [], set()
    declared_pairs = set()
    declared_by_step = {}
    total_bytes = total_max_bytes = 0
    volume_stopped = False
    for _, c_dir in chunk_dirs:
        meta = shards.read_json(c_dir / "meta.json")
        for pair in meta.get("declared_unavailability", ()):
            declared_pairs.add(tuple(pair))
        for prod, step_name in meta.get("declared_by_step", {}).items():
            if prod in declared_by_step and declared_by_step[prod] != step_name:
                raise ValueError(f"Conflicting declared_by_step for {prod!r} across ESA shards")
            declared_by_step[prod] = step_name
        total_bytes += int(meta.get("bytes_this_run", 0))
        total_max_bytes += int(meta.get("max_bytes", 0))
        volume_stopped = volume_stopped or bool(meta.get("volume_stopped", False))
        for r in pq.read_table(c_dir / "log.parquet").to_pylist():
            if r["source_id"] is None:
                key = (r["product"], r["status"], r["reason"], r["query"])
                if key in seen_global:
                    continue
                seen_global.add(key)
            log_rows.append(r)
    steps_seen = set(declared_by_step.values())
    if steps_seen - {"candidate-sources"}:
        raise ValueError(f"Unexpected ESA declared_by_step attribution in shard merge: {sorted(steps_seen)}")
    logs_by_product = defaultdict(list)
    for r in log_rows:
        logs_by_product[r["product"]].append(r)
    has_decl = bool(declared_by_step or declared_pairs)
    declared_arg = esa_gaps.declare("candidate-sources", routed=True) if has_decl else frozenset()
    client = esa.Client(total_max_bytes)
    client.budget.used = total_bytes
    client.budget.stopped = volume_stopped
    (out / "log.parquet").unlink(missing_ok=True)
    (out / "summary.json").unlink(missing_ok=True)
    summary = esa.finish_receipts(out, client, logs_by_product, declared=declared_arg, step="candidate-sources")
    if logs_by_product.get("phot"):
        calibration_receipt.record_phot_batch_from_logs(
            out, logs_by_product["phot"], writer="shard_steps._merge_esa_chunks", replace=True,
        )
    if has_decl:
        rc = esa.rebuild_result("candidate-sources", declared_arg, summary)
    else:
        rc = esa_gaps.evaluate_plan("candidate-sources", frozenset(), summary, source="esa/log.parquet", allow_empty=True)[0]
    if rc != 0:
        raise ValueError(f"Merged ESA receipts contain undeclared failures (rc={rc})")
    return rc


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("build", "merge", "continue"))
    parser.add_argument("step", choices=("training_set", "legacy_items", *PER_SOURCE_STEPS))
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--bucket-prefix")
    parser.add_argument("--max-gb", type=float)
    parser.add_argument("--bulk-max-gb", type=float)
    parser.add_argument("--snapshot", type=Path)
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)
    parser.add_argument("--g7-record", type=Path, default=None)
    parser.add_argument("--calibration-uri")
    parser.add_argument("--calibration-sha256")
    parser.add_argument("--per-bin", dest="per_bin", type=Path, default=None,
                        help="Verified per_bin.json (calibrated_bins) for sharded artefacts, the file the tiers step uses.")
    args = parser.parse_args(argv)
    try:
        if (args.calibration_uri is None) != (args.calibration_sha256 is None):
            raise ValueError("--calibration-uri and --calibration-sha256 must be supplied together")
        cal_pin = None
        if args.calibration_uri is not None:
            if args.step != "artefacts":
                raise ValueError("calibration pin applies only to sharded artefacts")
            cal_pin = seed_run.calibration_pin(args.calibration_uri, args.calibration_sha256)
        if args.per_bin is not None and (args.step != "artefacts" or args.action != "build"):
            raise ValueError("--per-bin applies only to sharded artefacts builds")
        code = os.environ["WORK_CODE_SHA"]
        if not re.fullmatch(r"(?:[a-f0-9]{40}|[a-f0-9]{64})", code):
            raise ValueError("invalid WORK_CODE_SHA")
        if args.action == "continue":
            if args.step != "training_set":
                raise ValueError("continue applies only to training_set")
            return continue_training(os.environ["TRAINING_FROM"], args.data, code)
        merge = args.action == "merge"
        count = int(os.environ["SHARD_COUNT"])
        shards.check_count(count)
        index = None if merge else int(os.environ["SHARD_INDEX"])
        if not merge:
            shards.partition([], index, count)
        elif "SHARD_INDEX" in os.environ:
            raise ValueError("merge is a single VM job without SHARD_INDEX")
        if args.step in PER_SOURCE_STEPS:
            if not merge and args.step in ("esa", "scan_law"):
                _require_positive_max_gb(args.max_gb, f"{args.step} build")
            store = shards.Store(os.environ["SHARD_RUN_PREFIX"])
            seed_run.restore_step_inputs(os.environ["SEED_FROM"], args.data, args.step, calibration=cal_pin)
            plan = make_per_source_plan(args.data, args.step, count, code)
            if merge:
                merge_per_source_shards(store, plan, args.data)
            else:
                build_per_source_shard(
                    store, plan, index, args.data, chunk_size=args.chunk_size, snapshot=args.snapshot,
                    bucket_prefix=args.bucket_prefix, max_gb=args.max_gb,
                    run_class=os.environ.get("RUN_CLASS") or None, g7_record_path=args.g7_record,
                    per_bin=args.per_bin,
                )
            return 0
        if None in (args.bucket_prefix, args.max_gb, args.bulk_max_gb):
            raise ValueError("build and merge require the ESA bucket and byte-budgets")
        if args.step == "legacy_items" and not merge and (
                sys.platform != "linux" or os.environ.get("STAGE2B_VM_WORKER") != "1"):
            raise ValueError("legacy acquisition requires a Linux Stage 2B worker")
        prefix = fetch_bulk.release_prefix(args.bucket_prefix)
        maximum, bulk = map(c1_inputs.budget, (args.max_gb, args.bulk_max_gb))
        store = shards.Store(os.environ["SHARD_RUN_PREFIX"])
        restore_inputs(os.environ["SEED_FROM"], args.data, args.step, merge=merge)
        plan, rows = make_plan(args.data, args.step, count, code)
        if args.step == "training_set":
            if merge:
                rc = merge_training(store, plan, args.data, prefix, maximum, bulk)
                if rc <= 1:
                    (args.data / MERGE_RECEIPT).write_bytes(shards.json_bytes(dict(
                        version=1, code_sha=code, inputs_sha256=plan.inputs, count=count,
                        shard_run=os.environ["SHARD_RUN_PREFIX"], fetch_rc=rc)))
                return rc
            build_training(store, plan, index, args.data, maximum)
        elif merge:
            merge_legacy(store, plan, rows, args.data)
        else:
            build_legacy(store, plan, rows, index, args.data)
    except (OSError, ValueError, KeyError, TypeError, pa.ArrowException, BadZipFile, subprocess.SubprocessError) as exc:
        parser.exit(2, f"{args.step} {args.action}: {exc}\n")
    except Exception:
        # Exit 1 means a recorded shortfall, never an unexpected failure.
        traceback.print_exc()
        return 3
    return 0
