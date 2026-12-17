"""Preview or launch approved calibration input and literature staging jobs."""

if __name__ == "__main__":
    from cloud.calibration_inputs_job import main

    raise SystemExit(main())

import argparse
import base64
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import csv
from dataclasses import replace
from datetime import date, datetime, time as time_of_day, timezone
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import time
from types import MappingProxyType
from uuid import uuid4

import pyarrow as pa
from cat1 import egress, novelty_store

from cat1 import fetch_bulk, fetch_dza, fetch_esa, fetch_routed
from cat1.artefact_tests import checked_regular_file
from cat1.calibration import inputs, literature_truth as literature, plan
from cat1.calibration import literature_adapters as adapters
from cat1.calibration.scope import stamp_g_edges
from cat1.calibration.literature_adapters import (
    KEPLER_SOURCE_LABELS, KIRK2016, KIRK2016_DATASET, KIRK2016_OWNER_DECISION, KIRK2016_ROWS,
    PRODUCTION_CATALOGUES, PRODUCTION_CATALOGUES_D11B, VILLANOVA, kirk2016_filename, kirk2016_table,
)
from cat1.fetch_esa_full import IntegrityError, ObjectPin, verify_object
from cat1 import fetch_esa_full
from cat1.gcs_create_inproc import InprocStore
# Reads (describe, whole-object stream, ranged reads) run in process, without a gcloud start per object;
# shard piece creates go through piece_create (in-process create-only by default, a8fw); receipts, markers and
# failure records stay on the inherited create-only gcloud path. One name, so every caller and test stub shares it.
from cat1 import gcs_client
from cat1.rowgroup_read import rowgroup_read
from cloud import launch
from cloud.shards import attempt_prefix
from tools import build_calibration_inputs as build

CloudStore = gcs_client.ClientStore


# PROPOSED (proposed by the harness author, needs owner approval): default
# machine with an existing Spot ceiling and room for the planned shard fleet.
MACHINE, ZONE, DISK_GB, DEADLINE = "n2-standard-16", "europe-west3-a", 200, "360m"
REQUEST_LIMIT = build.REQUEST_LIMIT
RUN_LOGS = f"{inputs.BUCKET}/v1_release/runs/calibration-inputs"
# All calibration pool worker phases (worker, prepare, shards, merge) launch VMs
# running cloud/startup.sh (networked apt-get and pip install; the project has no
# Cloud NAT). Ephemeral external IP enables bootstrap only; application egress
# stays gated independently by dza_binding and egress.Session("dza_range").
WORKER_JOB = launch.Job("calibration-inputs", "", MACHINE, ZONE, DEADLINE, DISK_GB, RUN_LOGS, no_external_ip=False)
# Single shared declaration of all VM-launching phases in this module and whether
# each phase requests an ephemeral external IP (True -> no_external_ip=False) for
# cloud/startup.sh networked bootstrap (apt-get / pip; no Cloud NAT in project).
# Any undeclared phase or template/declaration disagreement fails closed.
PHASE_EXTERNAL_IP = MappingProxyType({
    "worker": True,
    "prepare": True,
    "shards": True,
    "merge": True,
    "attach-archives": True,
    "meta-handoff": True,
    "both": True,
    "snapshot": True,
    "build": True,
})


def phase_job_template(phase, *, machine=MACHINE, spot=True, deadline=None):
    """Build a single-VM Job template for attach-archives or meta-handoff phases."""
    defaults = {"attach-archives": MERGE_DEADLINE, "meta-handoff": PREPARE_DEADLINE}
    if phase not in defaults:
        raise ValueError(f"Unsupported single-VM auxiliary phase: {phase!r}")
    template = replace(WORKER_JOB, machine=machine)
    job = bootstrap_job_template(template, phase, max_run=defaults[phase] if deadline is None else deadline, spot=spot)
    launch.hourly_price(job)
    if launch.job_timeout(job) <= STARTUP_SECONDS:
        raise ValueError("Each deadline must leave worker time after the assumed 15 minute startup")
    return job


def parse_base_run_manifest(raw):
    """Validate a base-run pin document containing pinned A8m inputs.json and build_report.json."""
    doc = plan.json_object(raw)
    if set(doc) != {"manifest", "build_report"}:
        raise ValueError("Base run manifest must contain exact keys 'manifest' and 'build_report'")
    manifest_pin = build.InputRef.from_record(doc["manifest"], "base run manifest")
    report_pin = build.InputRef.from_record(doc["build_report"], "base run build_report")
    m_folder, _, m_name = manifest_pin.object.rpartition("/")
    r_folder, _, r_name = report_pin.object.rpartition("/")
    base_run = m_folder.removeprefix(build.ROOT + "/")
    if (m_name != inputs.MANIFEST or r_name != build.REPORT or m_folder != r_folder
            or not m_folder.startswith(build.ROOT + "/") or not build.RUN_ID.fullmatch(base_run)):
        raise ValueError("Base run manifest and build_report must pin the same calibration input run")
    return manifest_pin, report_pin


def base_run_pins(args, phase):
    """Extract and validate base run pins for attach-archives; reject them on all other phases."""
    path = getattr(args, "base_run_manifest", None)
    fields = (
        getattr(args, "base_manifest_object", None),
        getattr(args, "base_manifest_generation", None),
        getattr(args, "base_manifest_bytes", None),
        getattr(args, "base_manifest_sha256", None),
        getattr(args, "base_report_object", None),
        getattr(args, "base_report_generation", None),
        getattr(args, "base_report_bytes", None),
        getattr(args, "base_report_sha256", None),
    )
    if phase != "attach-archives":
        if path is not None or any(v is not None for v in fields):
            raise ValueError("Base run manifest options are only valid for --phase attach-archives")
        return None
    if path is not None:
        if any(v is not None for v in fields):
            raise ValueError("Supply either --base-run-manifest or explicit base manifest/report pin flags, not both")
        return parse_base_run_manifest(path.read_bytes())
    if any(v is None for v in fields):
        raise ValueError("--phase attach-archives requires --base-run-manifest or full base manifest/report pin flags")
    raw = build.json_bytes(dict(
        manifest=dict(object=fields[0], generation=fields[1], bytes=fields[2], sha256=fields[3]),
        build_report=dict(object=fields[4], generation=fields[5], bytes=fields[6], sha256=fields[7]),
    ))
    return parse_base_run_manifest(raw)


def require_phase_external_ip(template, phase):
    """Fail closed when a phase is undeclared or its Job template disagrees with PHASE_EXTERNAL_IP."""
    stage = "shards" if phase == "shard" else phase
    if stage not in PHASE_EXTERNAL_IP:
        raise ValueError(f"Undeclared VM phase for external IP policy: {phase!r}")
    expected_no_external_ip = not PHASE_EXTERNAL_IP[stage]
    if template.no_external_ip is not expected_no_external_ip:
        raise ValueError(
            f"Phase {phase!r} template no_external_ip={template.no_external_ip} "
            f"disagrees with declared PHASE_EXTERNAL_IP[{stage!r}]={PHASE_EXTERNAL_IP[stage]}"
        )
    return template


def bootstrap_job_template(base_job, phase, *, command=None, max_run=None, spot=None):
    """Build a phase VM Job template and verify its external-IP setting against PHASE_EXTERNAL_IP."""
    job = replace(
        base_job,
        command=base_job.command if command is None else command,
        max_run=base_job.max_run if max_run is None else max_run,
        spot=base_job.spot if spot is None else spot,
    )
    return require_phase_external_ip(job, phase)


def external_ip_argv(job, phase):
    """Return launch.main external-IP flags after verifying PHASE_EXTERNAL_IP."""
    require_phase_external_ip(job, phase)
    return ["--no-external-ip"] if job.no_external_ip else []
ROOT = Path(__file__).resolve().parents[1]
DISK_MARGIN = 20 * 10**9
STARTUP_SECONDS = 15 * 60
# PROPOSED: preparer and merge deadlines, not measured runtime bounds.
PREPARE_DEADLINE, MERGE_DEADLINE = "30m", "60m"
# technical: merge read threads. Piece-sized objects read in process took 0.0144, 0.0114 and 0.0126 s each
# (wall / objects) at 4, 8 and 16 threads (research/a8fast1_report.md), so 8 threads, one per vCPU of the
# n2-standard-8 merge VM. The count changes only the wall time, never a byte: every piece stays pinned and checked.
MERGE_IO_WORKERS = 8
DZA_CONCURRENCY = 1  # The existing synchronous DZA session.
CPU_FAMILY_METRICS = {"e2": "E2_CPUS", "n2": "N2_CPUS", "n2d": "N2D_CPUS"}
# PROPOSED (proposed by the harness author, needs owner approval): GCE label key for rollback discovery.
RUN_LABEL = "calibration-run"
MERGE_REASON = "serial merge exception (create-only claim, multi-object final publication and shared DZA budget)"


def cpu_family_metric(machine):
    return CPU_FAMILY_METRICS[machine.split("-")[0]]


def quota_line(limit, used, requested):
    return dict(limit=limit, already_in_use=used, requested=requested,
                total_with_existing=used + requested if used is not None else None)


def check_quota(metric, line):
    requested, used, limit = line["requested"], line["already_in_use"], line["limit"]
    if limit is not None and requested + (used if used is not None else 0) > limit:
        demand = f"{requested} units" if used is None else f"{requested} additional units ({used} already in use)"
        raise ValueError(f"{metric} requires {demand}, exceeds quota {limit}")


def live_phase_quota(executable, job, count, *, planned_shards=None):
    region = job.zone.rsplit("-", 1)[0]
    response = json.loads(subprocess.check_output(
        [executable, "compute", "regions", "describe", region, f"--project={launch.PROJECT}", "--format=json"],
        text=True))
    records = response.get("quotas") if isinstance(response, dict) else None
    if not isinstance(records, list) or not all(isinstance(row, dict) for row in records):
        raise ValueError(f"Invalid quota response for {region}")
    current = phase_quota(records, job, count)
    if planned_shards is not None:
        shard_job, shard_count = planned_shards
        if shard_job.zone.rsplit("-", 1)[0] != region:
            raise ValueError("Prepare and shards must use the same region for the quota check")
        try:
            current["planned_shards_limit_only"] = phase_quota(records, shard_job, shard_count, limit_only=True)
        except ValueError as exc:
            raise ValueError(f"Planned shards phase cannot fit live regional limits: {exc}") from exc
    return current


def phase_quota(records, job, count, *, limit_only=False):
    region = job.zone.rsplit("-", 1)[0]
    cpus = count * int(job.machine.rsplit("-", 1)[1])
    family = cpu_family_metric(job.machine)
    # E2 can use the shared CPUS quota when no separate E2 metric is exposed.
    if family == "E2_CPUS" and not any(row.get("metric") == family for row in records):
        family = "CPUS"
    requested = {"CPUS": cpus, family: cpus, "DISKS_TOTAL_GB": count * job.disk_gb}
    limits = {}
    for metric, amount in requested.items():
        matches = [row for row in records if row.get("metric") == metric]
        if len(matches) != 1:
            raise ValueError(f"Expected exactly one live {metric} quota for {region}")
        limit, used = matches[0].get("limit"), matches[0].get("usage")
        if any(type(value) not in (int, float) or not 0 <= value < math.inf for value in (limit, used)):
            raise ValueError(f"Invalid live {metric} quota for {region}")
        line = quota_line(limit, None if limit_only else used, amount)
        check_quota(metric, line)
        limits[metric] = line
    return dict(region=region, phase_vm_count=count, family_metric=family, limits=limits)


def fleet(machine, count, allow_over_10=False, shard_deadline=None, prepare_deadline=None, merge_deadline=None,
          *, spot=True):
    if type(count) is not int or count < 1 or (count > 10 and not allow_over_10):
        raise ValueError("--shards must be 1 to 10 unless --allow-over-10 is given")
    template = replace(WORKER_JOB, machine=machine, spot=spot)
    launch.hourly_price(template)
    cpus = int(machine.rsplit("-", 1)[1])
    family = cpu_family_metric(machine)
    # PROPOSED planning figures, not a live check. The family share of regional usage is unknown.
    regional = quota_line(200, 16, count * cpus)
    family_quota = quota_line(24 if family == "E2_CPUS" else None, None, count * cpus)
    disks = quota_line(20_000, None, count * DISK_GB)
    limits = {"CPUS": regional, family: family_quota, "DISKS_TOTAL_GB": disks}
    for metric, line in limits.items():
        check_quota(metric, line)
    family_quota["possible_share_of_regional_cpus_in_use"] = [0, regional["already_in_use"]]
    # PROPOSED: split the original non-startup allocation, rounding up to a minute.
    deadline = shard_deadline if shard_deadline is not None else (
        DEADLINE if count == 1 else
        f"{15 + math.ceil((launch.duration_seconds(DEADLINE) / 60 - 15) / count)}m")
    stage = "worker" if count == 1 else "shards"
    jobs = {stage: bootstrap_job_template(template, stage, max_run=deadline)}
    if count > 1:
        jobs.update(
            prepare=bootstrap_job_template(template, "prepare",
                                           max_run=PREPARE_DEADLINE if prepare_deadline is None else prepare_deadline),
            merge=bootstrap_job_template(template, "merge", spot=False,
                                         max_run=MERGE_DEADLINE if merge_deadline is None else merge_deadline),
        )
    elif prepare_deadline is not None or merge_deadline is not None:
        raise ValueError("Prepare and merge deadlines require multiple shards")
    for job in jobs.values():
        if launch.job_timeout(job) <= STARTUP_SECONDS:
            raise ValueError("Each deadline must leave worker time after the assumed 15 minute startup")
    quota = dict(planning_status="PROPOSED_UNVERIFIED", family_metric=family, cpus_per_vm=cpus,
                 peak_build_cpus=count * cpus, peak_boot_disk_gb=count * DISK_GB, planning_limits=limits,
                 note="Unknown usage or limits are not zero. Check live headroom before launch.")
    return jobs, quota


# PROPOSED planning allowance in EUR per hour for an ephemeral external IPv4
# address on a running Compute Engine VM (not a live quote; reused unchanged
# from docs/LITERATURE_TRUTH.md and LITERATURE_IPV4_EUR_PER_HOUR). The GCP
# external IPv4 rate recorded in cloud/setup_nat.sh:33 is USD 0.005/hour; it
# is booked conservatively at 1:1 in EUR (EUR 0.005 > USD 0.005).
EPHEMERAL_IPV4_EUR_PER_HOUR = Decimal("0.005")
LITERATURE_IPV4_EUR_PER_HOUR = EPHEMERAL_IPV4_EUR_PER_HOUR


def vm_ipv4_cost(job):
    if job.no_external_ip:
        return Fraction(0)
    return Fraction(EPHEMERAL_IPV4_EUR_PER_HOUR) * Fraction(launch.duration_seconds(job.max_run), 3600)


def vm_total_cost(job):
    return launch.estimate_cost(job) + vm_ipv4_cost(job)


def fleet_cost(jobs, count):
    return sum(vm_total_cost(j) * (count if stage == "shards" else 1) for stage, j in jobs.items())


# research/owner_go_20261212_a8m_bin3.json, run_id and request_sha256.
A8M_RUN = "a8m-bin3-1212"
A8M_REQUEST = "0c0982fa459980d29e48a54edc39c7a028aa6c529b7b066ff458a7a7ec6369a5"


def check_a8m_dispatch(args, request_sha256, jobs, phase):
    """Keep the one-time A8MERGE exception bound to this run across native submissions."""
    if args.run_id != A8M_RUN and request_sha256 != A8M_REQUEST:
        return
    # research/owner_answer_20261212_a8merge.txt, option (a), "maximum 60 min and EUR 0.58".
    # technical: 09_orchestrator/a8_kosten_20261212.md, 105 min row and Box 8 roster32.log.
    # 80 usable minutes cover 3555 s with headroom. Exhaustion stops the run, never drops rows.
    expected = {"prepare": ("30m", True), "shards": ("105m", True), "merge": ("60m", False)}
    if (args.run_id != A8M_RUN or request_sha256 != A8M_REQUEST or args.run_class != launch.RUN_CLASS_RELEASE
            or args.retry_missing or args.local_prepare or args.wait or args.shards != 20 or phase not in expected
            or any(j.machine != "n2-standard-8" for j in jobs.values())
            or {k: (j.max_run, j.spot) for k, j in jobs.items()} != expected):
        raise ValueError("A8m requires the approved Bin 3 run, request and one-shot fleet")
    # technical: same planning table. A separate probe and up to seven launcher hours are reserved
    # once for the whole run. The unused EUR 0.52 is unavailable to retries.
    reserve = Decimal("0.07") + Decimal("0.21") + Decimal("0.52")
    if (args.max_eur != Decimal("9.96") - reserve or fleet_cost(jobs, args.shards) > args.max_eur
            or vm_total_cost(jobs["merge"]) > Decimal("0.58")):
        raise ValueError("A8m fleet or standard merge exceeds its approved allocation")


# Phases that fetch public catalogues; all literature phases use an ephemeral IP for startup.sh bootstrap.
LITERATURE_FETCH_PHASES = ("snapshot", "both")
LITERATURE_JOB = launch.Job("literature-truth", "", "e2-standard-4", ZONE, "90m", 100,
                            f"{inputs.BUCKET}/v1_release/runs/literature", spot=True, no_external_ip=False)
LITERATURE_MAX_EUR = Decimal("0.32")
CATALOGUE_OMISSION_REASONS = {
    "kepler": "Villanova Kepler EB export unavailable for TESS-first staging.",
    "tess": "TESS was not requested for this snapshot.",
    "ztf": "ZTF S4 was not requested for this snapshot.",
}
LITERATURE_REQUESTS = "v1_release/inputs/literature_requests/"
CATALOGUE_LIMIT = 16 * 1024**2
HTTP_TIMEOUT = 60
KEPLER_EXPORT_URL = (
    "https://keplerebs.villanova.edu/results/?q=%7B%22sort%22:%22kic%22,%22kics%22:[],"
    "%22etvlong%22:true,%22campaign%22:[%22-2%22],%22cols%22:[%22sdepth%22,%22pdepth%22,%22incat%22,"
    "%22dec%22,%22kmag%22,%22ra%22,%22bjd0%22,%22flags%22,%22n%22,%22kic%22,%22p%22,%22morph%22,"
    "%22sep%22,%22pwidth%22,%22swidth%22,%22bjd0err%22,%22perr%22],%22etvshort%22:true,"
    "%22incat1%22:true,%22kois%22:[]%7D&format=html&perpage=all"
)
TESS_URL = ("https://archive.stsci.edu/hlsps/tess-ebs/"
            "hlsp_tess-ebs_tess_lcf-ffi_s0001-s0026_tess_v1.0_cat.csv")
VIZIER_MIRRORS = ("vizier.cfa.harvard.edu", "vizier.idia.ac.za")
KEPLER_APPROVAL_PREFIX = "Villanova html_all export owner approval: "
REVIEWED_KEPLER_EXPORT = dict(
    url=KEPLER_EXPORT_URL, headers=adapters.VILLANOVA_HEADER, rows=adapters.VILLANOVA_ROWS,
    format=adapters.VILLANOVA_FORMAT, owner_approval="2026-12-06",
    owner_approval_source="research/owner_answer_20261206_villanova_html.txt",
    owner_approval_source_sha256="f526af353cb5a34c0a4d134fe6830d993d98c5254052800ce3eede013dfa50f6",
)
REVIEWED_KIRK_FALLBACK = dict(
    owner_approval="2026-12-06", owner_approval_source=KIRK2016_OWNER_DECISION,
    owner_approval_source_sha256="fd9d86b56b817d147d338be2228b750dd16a51742e97fa96b93686f9aa371244",
)
TESS_ROWS, TESS_BYTES = 4584, 1_898_138
CATALOGUE_RECEIPT = "catalogue_receipt.json"
LITERATURE_MANIFEST = "literature_manifest.json"


class RequestBudget(egress.Session):
    def __init__(self, maximum, *, request_log=None):
        super().__init__("dza_range", request_log=request_log)
        self.maximum, self.calls = maximum, 0

    def _dza_get(self, *args, **kwargs):
        if self.calls >= self.maximum:
            raise fetch_esa.VolumeStop("DZA HTTP request cap reached")
        self.calls += 1
        return super()._dza_get(*args, **kwargs)


class DZA:
    """One HTTP request in flight, shared volume and request caps for AF and AST."""

    def __init__(self, spec, session):
        self.session = session
        self.ranges = fetch_dza.Ranges(session, spec["dza_max_bytes"])
        self.regions = None
        self.unavailable = None

    def usage(self):
        return dict(requests=self.session.calls, bytes=self.ranges.used, charged_bytes=self.ranges.charged,
                    max_requests=self.session.maximum, max_bytes=self.ranges.maximum)

    def __call__(self, product, ids):
        if product not in ("af", "ast"):
            raise ValueError("Only AF and epoch astrometry may use DZA")
        errors = (OSError, ValueError, TypeError, KeyError, tarfile.TarError, fetch_bulk.StreamError,
                  pa.ArrowException)
        rows, logs = {}, []
        try:
            self.ranges.select(product, ids)
        except egress.Denied as exc:
            return rows, [dict(product=product, status="FAILED", reason=str(exc), url=None,
                               sources=list(map(str, sorted(ids))))]
        if self.regions is None and self.unavailable is None:
            try:
                self.regions = fetch_dza.regions(self.ranges)
            except errors as exc:
                self.unavailable = str(exc), fetch_dza.REGIONS
        if self.unavailable is not None:
            reason, url = self.unavailable
            return rows, [dict(product=product, status="FAILED", reason=reason,
                               url=url, sources=list(map(str, sorted(ids))))]
        by_region = defaultdict(list)
        for sid in sorted(ids):
            by_region[fetch_bulk.longest_region(sid, self.regions) or ""].append(sid)
        for region, selected in sorted(by_region.items()):
            if not region:
                logs.append(dict(product=product, status="MISSING", reason="No matching DZA region",
                                 sources=list(map(str, selected))))
                continue
            tile = fetch_dza.Tile(product, region)
            before = self.usage()
            try:
                self.ranges.select(product, selected)
                index = fetch_dza.tar_index(self.ranges, tile)
                total, members = fetch_dza.validate_index(index, tile)
                work = [fetch_dza.member_plan(self.ranges, tile, total, m, selected) for m in members]
                found, rejected, traces = fetch_dza.scan_tile(self.ranges, tile, total, work, selected, {})
            except errors as exc:
                logs.append(dict(product=product, status="FAILED", reason=str(exc), url=tile.url,
                                 sources=list(map(str, selected)),
                                 requests=self.session.calls - before["requests"],
                                 bytes=self.ranges.used - before["bytes"]))
                if isinstance(exc, fetch_esa.VolumeStop):
                    self.unavailable = str(exc), None
                    remaining = [str(sid) for key in sorted(by_region) if key > region for sid in by_region[key]]
                    if remaining:
                        logs.append(dict(product=product, status="MISSING", reason=str(exc), sources=remaining))
                    break
                continue
            used = self.ranges.used - before["bytes"]
            for sid in selected:
                good = found.get(sid, ()) if sid not in rejected else ()
                log = fetch_dza.receipt(product, sid, tile.url, region, good, rejected.get(sid), traces[sid], used)
                # The per-source receipt refers to tile bytes, not additive source bytes.
                log["source_id"] = str(sid)
                logs.append(log)
                rows[sid] = [dict(row, served_by="dza_range", source_object=tile.url) for row in good]
        return rows, logs


class Bucket:
    def __init__(self, store, scratch):
        self.store, self.scratch = store, scratch

    def _binding(self, ref):
        # The unchanged request/receipt schema records generation, size and SHA-256.
        # Obtain GCS checksums only for that already fixed identity.
        if isinstance(ref, ObjectPin):
            return ref, self.store.observe(ref.uri, ref.generation)
        if not isinstance(ref, (build.InputRef, build.DigestRef)):
            raise ValueError("A pinned input reference is required")
        uri = f"{inputs.BUCKET}/{ref.object}"
        try:
            observed = self.store.observe(uri, ref.generation)
        except FileNotFoundError as exc:
            raise build.Missing(f"Unavailable bucket generation {ref.url}") from exc
        if isinstance(ref, build.DigestRef):
            if observed.size > REQUEST_LIMIT:
                raise ValueError(f"Oversize pinned object: {ref.url}")
            return replace(observed, uri=uri, generation=ref.generation, sha256=ref.sha256), observed
        return replace(observed, uri=uri, generation=ref.generation, size=ref.bytes, sha256=ref.sha256), observed

    def bind(self, ref):
        pin, observed = self._binding(ref)
        return verify_object(pin, observed)

    @contextmanager
    def read(self, ref, *, disk_margin=DISK_MARGIN):
        if isinstance(ref, build.InputRef) and ref.bytes > shutil.disk_usage(self.scratch).free - disk_margin:
            raise ValueError(f"Too little disk scratch to read {ref.object}")
        pin, observed = self._binding(ref)
        if pin.size > shutil.disk_usage(self.scratch).free - disk_margin:
            raise ValueError(f"Too little disk scratch to read {pin.uri}")
        with fetch_routed.private_workspace(base=self.scratch) as area:
            path = Path(area) / "pinned"
            with path.open("xb") as stream:
                verify_object(pin, observed, read=self.store.stream, sink=stream)
            yield path

    @contextmanager
    def read_rowgroups(self, ref, md5, ids, *, disk_margin=DISK_MARGIN):
        """Yield a row-group read of a pinned original, or None when its statistics are unusable (read whole).

        Fail closed: the bucket generation, size and encoding must equal the staging pin and the bucket md5
        metadata must equal the staged whole-file md5, else IntegrityError stops the shard.
        """
        if not isinstance(ref, build.InputRef):
            raise ValueError("A pinned input reference is required")
        if ref.bytes > shutil.disk_usage(self.scratch).free - disk_margin:
            raise ValueError(f"Too little disk scratch to read {ref.object}")
        uri = f"{inputs.BUCKET}/{ref.object}"
        try:
            observed = self.store.observe(uri, ref.generation)
        except FileNotFoundError as exc:
            raise build.Missing(f"Unavailable bucket generation {ref.url}") from exc
        staged = base64.b64encode(bytes.fromhex(md5)).decode("ascii")
        if ((observed.uri, observed.generation, observed.size, observed.encoding, observed.md5)
                != (uri, ref.generation, ref.bytes, "identity", staged)):
            raise IntegrityError(f"Pinned generation, size, encoding or staged MD5 mismatch: {ref.url}")
        with fetch_routed.private_workspace(base=self.scratch) as area:
            with rowgroup_read(self.store.copy_range, observed.url, ref.bytes, Path(area) / "pinned", ids,
                               Path(ref.object).name) as part:
                yield part

    def read_receipt(self, ref):
        size = ref.size if isinstance(ref, ObjectPin) else ref.bytes if isinstance(ref, build.InputRef) else None
        if size is None:
            raise ValueError("A bounded receipt pin is required")
        if size > REQUEST_LIMIT:
            raise ValueError("Oversize receipt")
        # A coordinator does not need the worker's bulk-data disk reserve.
        with self.read(ref, disk_margin=0) as path:
            return plan.json_object(path.read_bytes())

    def create(self, url, path, sums):
        if not self.store.create(url, path, sums):
            raise FileExistsError(f"Run ID is not fresh: {url}")
        return self.store.generation(url, sums)


@contextmanager
def local_read(root, pin):
    path = checked_regular_file(root, pin.object, "Local snapshot input")
    if path is None:
        raise build.Missing(f"Unavailable in offline snapshot: {pin.object}")
    pin.verify(path)
    yield path


# technical: measured read model for planning only (research/a8fast1_report.md, measured 2026-12-11 UTC on the
# shared e2-custom-16-32768 box against our bucket, read-only). Values are wall seconds per file or object with
# GCS_IO_WORKERS (4) threads, or MERGE_IO_WORKERS (8) for merge pieces; of two samples the slower is kept. It
# sizes forecasts and deadlines and cannot change a byte or a released number. The create cost is the a8pprobe gcloud proxy (bucket writes were not allowed).
MEASURED_READS = MappingProxyType(dict(
    measured_utc="2026-12-11", source="research/a8fast1_report.md", box="e2-custom-16-32768",
    object_seconds=0.0204, whole_MB_per_s=130.2,
    phot_rowgroup_seconds_per_file=1.213, phot_whole_seconds_per_file=1.682, phot_rowgroup_byte_fraction=0.295,
    gcloud_create_seconds_per_piece=1.7, merge_seconds_per_piece=0.0123))


def read_forecast(sizes, count, *, whole_file_reads=False):
    """Even-split forecast of shard and merge wall time from MEASURED_READS (not a bound)."""
    m = MEASURED_READS
    products = {product: f"v1_release/esa_full_staging/{product}/" for product in inputs.ESA_PRODUCTS.values()}
    originals = {key: size for key, size in sizes.items()
                 if any(key.startswith(prefix) for prefix in products.values()) and "/_index/" not in key}
    phot = {key: size for key, size in originals.items() if key.startswith(products["EpochPhotometry"])}
    other_seconds = sum(m["object_seconds"] + size / (m["whole_MB_per_s"] * 1e6)
                        for key, size in originals.items() if key not in phot)
    mode = "whole" if whole_file_reads else "rowgroup"
    phot_bytes = sum(phot.values()) * (1 if whole_file_reads else m["phot_rowgroup_byte_fraction"])
    download = (other_seconds + len(phot) * m[f"phot_{mode}_seconds_per_file"]) / count
    upload = len(originals) / count * m["gcloud_create_seconds_per_piece"]
    return dict(phot_read_mode=mode, originals=len(originals), phot_originals=len(phot),
                expected_read_bytes=round(sum(originals.values()) - sum(phot.values()) + phot_bytes),
                shard_download_side_seconds=round(download), shard_upload_side_seconds=round(upload),
                shard_wall_seconds=round(max(download, upload)),
                merge_piece_read_seconds=round(len(originals) * m["merge_seconds_per_piece"]),
                merge_io_workers=MERGE_IO_WORKERS, io_workers=build.GCS_IO_WORKERS, measured=dict(m),
                note="Even split over shards; the worst shard of the builder's balance is larger. "
                     "Merge time counts piece reads only, not the shared build.")


def estimate(spec=None, *, machine=MACHINE, count=1, allow_over_10=False, shard_deadline=None,
             prepare_deadline=None, merge_deadline=None, planned_shard_bytes=None, spot=True, whole_file_reads=False):
    jobs, quota = fleet(machine, count, allow_over_10, shard_deadline, prepare_deadline, merge_deadline, spot=spot)
    worker = jobs["worker" if count == 1 else "shards"]
    sizes = {key: pin.bytes for key, pin in sorted(spec["objects"].items())} if spec is not None else None
    dza_max_bytes = spec["dza_max_bytes"] if spec is not None else None
    dza_max_requests = spec["dza_max_requests"] if spec is not None else None
    dza_disabled = dza_max_bytes == 0 or dza_max_requests == 0
    # Charge all pinned assets for sizing, plus a small allowance for the input request.
    # This is an upper-volume scenario, not a measured runtime bound.
    scenario = None
    if sizes is not None:
        scenario = [
            round((sum(sizes.values()) + REQUEST_LIMIT) / speed + (len(sizes) + 1) * object_overhead + STARTUP_SECONDS
                  + (0 if dza_disabled else dza_max_bytes / dza_speed + dza_max_requests * latency))
            for speed, dza_speed, latency, object_overhead in ((120e6, 20e6, .1, .5), (30e6, 5e6, .5, 3))
        ]
    cap = launch.duration_seconds(worker.max_run)
    cutoff = launch.job_timeout(worker)

    def euro_ceiling(seconds):
        return launch.cost_ceiling(vm_total_cost(worker) * min(seconds, cap) / cap)

    def vm(job, cutoff, *, reason=None, **extra):
        return dict(machine=job.machine, deadline=job.max_run, startup_overhead_seconds=STARTUP_SECONDS,
                    worker_timeout_seconds=cutoff - STARTUP_SECONDS,
                    ipv4_eur_per_hour=str(EPHEMERAL_IPV4_EUR_PER_HOUR) if not job.no_external_ip else None,
                    estimated_eur_ceiling=launch.cost_ceiling(vm_total_cost(job)),
                    pricing=launch.pricing(job, reason=reason), **extra)

    workers = [vm(worker, cutoff, index=index,
                  planned_esa_bytes=planned_shard_bytes[index] if planned_shard_bytes is not None else None,
                  dza_concurrent_http_cap=DZA_CONCURRENCY // count) for index in range(count)]
    serial = {stage: vm(job, launch.job_timeout(job), reason=MERGE_REASON if stage == "merge" and spot else None)
              for stage, job in jobs.items() if stage in ("prepare", "merge")}
    pricing = dict(launch.pricing(worker), hours_per_month=720,
                   ipv4_eur_per_hour=str(EPHEMERAL_IPV4_EUR_PER_HOUR) if not worker.no_external_ip else None,
                   output_storage_eur_per_decimal_gb_month="0.025",
                   excludes=["retained bucket storage", "operations", "network/NAT", "taxes"])
    return dict(machine=machine, zone=ZONE, boot_disk_gb=DISK_GB, vm_deadline_seconds=cap,
                worker_timeout_seconds=cutoff - STARTUP_SECONDS, worker_cutoff_since_boot_seconds=cutoff,
                bucket_bytes_by_object=sizes,
                bucket_bytes_inventory=sum(sizes.values()) if sizes is not None else None,
                dza_requests=0 if dza_disabled else None, dza_bytes=0 if dza_disabled else None,
                dza_max_requests=dza_max_requests, dza_max_bytes=dza_max_bytes,
                requests_note="Actual DZA calls and bytes require tile/member/footer and coverage information.",
                assumed_bucket_MB_per_s=[30, 120], assumed_dza_MB_per_s=[5, 20],
                assumed_dza_seconds_per_request=[.1, .5], assumed_bucket_seconds_per_object=[.5, 3],
                assumed_setup_compute_and_output_seconds=STARTUP_SECONDS,
                capped_input_scenario_seconds=scenario,
                exceeds_worker_time_at_slow_assumptions=(scenario[1] > cutoff) if scenario else None,
                capped_input_scenario_eur=[euro_ceiling(t) for t in scenario] if scenario is not None else None,
                vm_deadline_eur=euro_ceiling(cap),
                shards=workers, serial_phases=serial, quota=quota,
                total=dict(machine=machine, vm_count=count + len(serial),
                           sum_vm_deadline_seconds=count * cap + sum(launch.duration_seconds(jobs[s].max_run)
                                                                     for s in serial),
                           critical_path_vm_deadline_seconds=cap + sum(
                               launch.duration_seconds(jobs[s].max_run) for s in serial),
                           startup_overhead_seconds=(count + len(serial)) * STARTUP_SECONDS,
                           ipv4_eur_per_hour=(str(EPHEMERAL_IPV4_EUR_PER_HOUR)
                                              if any(not j.no_external_ip for j in jobs.values()) else None),
                           estimated_eur_ceiling=launch.cost_ceiling(fleet_cost(jobs, count))),
                dza_concurrency=dict(existing_cap=DZA_CONCURRENCY, per_shard=DZA_CONCURRENCY // count,
                                     fleet_cap=DZA_CONCURRENCY, merge_cap=DZA_CONCURRENCY if count > 1 else 0,
                                     note="Integer division of the existing cap. Multi-shard fallback runs only in "
                                          "serial merge, after all bucket shard reads, with the original request "
                                          "and byte caps."),
                scenario_note="The whole-request scenario is not a forecast of shard or merge time.",
                measured_read_forecast=read_forecast(sizes, count, whole_file_reads=whole_file_reads)
                if sizes is not None else None,
                pricing=pricing)


def job_for(args, frozen, pin, *, template=WORKER_JOB, phase="worker", policy_phase=None, roster_pin=None, index=None,
            count=1, fleet_sha256=None, base_pins=None):
    if not pin.object.startswith(build.REQUESTS) or pin.bytes > REQUEST_LIMIT:
        raise ValueError(f"Use a reviewed request under {build.REQUESTS} of at most {REQUEST_LIMIT} bytes")
    if not build.RUN_ID.fullmatch(args.run_id):
        raise ValueError("Use a fresh single-component run ID")
    command = ["python", "-B", "-m", "cloud.calibration_inputs_job", "worker",
                      "--run-id", args.run_id, "--request-object", pin.object, "--generation", pin.generation,
                      "--request-sha256", pin.sha256, "--request-bytes", str(pin.bytes),
                      "--plan-sha256", frozen.sha256, "--owner-approval", args.owner_approval]
    if phase in ("attach-archives", "meta-handoff"):
        command.extend(("--phase", phase))
        if phase == "attach-archives":
            if base_pins is None:
                raise ValueError("--phase attach-archives requires pinned base manifest and build report")
            m_pin, r_pin = base_pins
            command.extend((
                "--base-manifest-object", m_pin.object, "--base-manifest-generation", m_pin.generation,
                "--base-manifest-bytes", str(m_pin.bytes), "--base-manifest-sha256", m_pin.sha256,
                "--base-report-object", r_pin.object, "--base-report-generation", r_pin.generation,
                "--base-report-bytes", str(r_pin.bytes), "--base-report-sha256", r_pin.sha256,
            ))
    elif phase != "worker":
        command.extend(("--phase", phase, "--shards", str(count), "--fleet-sha256", fleet_sha256))
    if roster_pin:
        command.extend(("--roster-generation", roster_pin.generation, "--roster-sha256", roster_pin.sha256,
                        "--roster-bytes", str(roster_pin.bytes)))
    if index is not None:
        command.extend(("--index", str(index)))
        if getattr(args, "gcs_write", "inproc") != "inproc":
            command.extend(("--gcs-write", args.gcs_write))
        if getattr(args, "upload_workers", build.UPLOAD_WORKERS) != build.UPLOAD_WORKERS:
            command.extend(("--upload-workers", str(args.upload_workers)))
    if getattr(args, "whole_file_reads", False):
        command.append("--whole-file-reads")
    job = bootstrap_job_template(template, phase if policy_phase is None else policy_phase, command=shlex.join(command))
    launch.validate_job(job)
    return job


def run_prefix(run_id):
    return f"{build.ROOT}/{run_id}"


def put_json(root, key, value, create):
    with fetch_routed.private_workspace(base=root) as work:
        path = Path(work) / "record.json"
        path.write_bytes(build.json_bytes(value))
        return build.put_piece(path, key, create)


def read_json_record(store, url):
    """Read a bounded JSON control record at a caller-supplied generation."""
    uri, _, generation = url.partition("#")
    if not re.fullmatch(r"[1-9][0-9]*", generation):
        raise ValueError("An exact control record generation is required")
    observed = store.observe(uri, generation)
    pin = replace(observed, uri=uri, generation=generation)
    if pin.size > REQUEST_LIMIT:
        raise ValueError(f"Oversize control record: {pin.url}")
    raw = verify_object(pin, observed, read=store.stream)
    return plan.json_object(raw), raw


def read_control(bucket, uri):
    """Discover a create-only control marker, then read only its observed generation."""
    try:
        pin = bucket.store.observe(uri)
    except FileNotFoundError as exc:
        raise build.Missing(f"Missing immutable record {uri}") from exc
    return bucket.read_receipt(pin)


def load_roster(bucket, pin, binding, count):
    with bucket.read(pin) as path:
        roster = plan.json_object(path.read_bytes())
    if build.roster_sha256(roster) != pin.sha256 or any(roster.get(k) != v for k, v in binding.items()):
        raise ValueError("Pinned roster does not match this run, code, plan, fleet or request")
    if roster.get("version") != 1 or [s["index"] for s in roster["shards"]] != list(range(count)):
        raise ValueError("Pinned roster does not match the requested shard count")
    return roster


def receipt_key(run_id, index):
    return f"{build.shard_prefix(run_id, index)}/receipt.json"


def load_receipts(bucket, run_id, count, roster_digest, *, require_all=True):
    store = bucket.store
    prefix = f"{inputs.BUCKET}/{run_prefix(run_id)}/shards"
    receipts = []
    seen = set()
    for path in sorted(store.list_urls(f"{prefix}/**")):
        # Only the fixed completion marker selects an attempt receipt.
        if not path.endswith("/receipt.json") or "/attempts/" in path.removeprefix(prefix):
            continue
        marker = read_control(bucket, path)
        if not isinstance(marker, dict) or type(marker.get("index")) is not int or marker["index"] < 0:
            raise ValueError(f"Invalid shard receipt index at {path}")
        index = marker["index"]
        if path != f"{inputs.BUCKET}/{receipt_key(run_id, index)}":
            raise ValueError(f"Duplicate or misplaced shard receipt at {path}")
        if index >= count:
            raise ValueError("Unexpected shard index")
        if index in seen:
            raise ValueError(f"Duplicate shard {index}")
        seen.add(index)
        if (set(marker) != {"version", "status", "index", "roster_sha256", "attempt", "receipt"}
                or type(marker["version"]) is not int or marker["version"] != 1 or marker["status"] != "READY"
                or marker["roster_sha256"] != roster_digest):
            raise ValueError(f"Invalid completion marker for shard {index}")
        base = attempt_prefix(build.shard_prefix(run_id, index), marker["attempt"])
        pin = build.InputRef.from_record(marker["receipt"], f"attempt receipt for shard {index}")
        if pin.object != f"{base}/receipt.json":
            raise ValueError(f"Unexpected attempt receipt path {pin.object}")
        receipt = bucket.read_receipt(pin)
        if any(receipt.get(key) != marker[key] for key in ("index", "roster_sha256", "attempt")):
            raise ValueError(f"Attempt receipt does not match completion marker for shard {index}")
        receipts.append(receipt)
    build.check_receipts(receipts, count=count, roster_digest=roster_digest, run_id=run_id, require_all=require_all)
    return receipts


def binding_for(run_id, pin, frozen, fleet_sha256, code, count, spec=None):
    if not isinstance(code, str) or not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", code):
        raise ValueError("Sharded builds require a pinned worker commit")
    if not isinstance(fleet_sha256, str) or not plan.SHA256.fullmatch(fleet_sha256):
        raise ValueError("Sharded builds require a pinned fleet plan")
    return dict(run_id=run_id, request=pin.parent(), code_sha=code, fleet_sha256=fleet_sha256, shard_count=count,
                plan_sha256=frozen.sha256, dza_approval=dza_binding(spec))


def create_phase_instances(executable, zone, run_label, commands, directory):
    """Roll back known successes promptly, then reconcile accepted creates by label."""
    creates, cleanup_attempted, deleted = {}, set(), set()
    phase_names = set()

    def delete(name):
        cleanup_attempted.add(name)
        try:
            subprocess.run([executable, "compute", "instances", "delete", name, f"--zone={zone}",
                            f"--project={launch.PROJECT}", "--quiet"], check=True)
        except (OSError, subprocess.SubprocessError) as exc:
            print(f"Could not roll back instance {name}: {exc}", file=sys.stderr, flush=True)
        else:
            deleted.add(name)

    def rollback_completed():
        for future, name in creates.items():
            if name in cleanup_attempted or not future.done() or future.cancelled() or future.exception() is not None:
                continue
            delete(name)

    def reconcile():
        if not phase_names:
            return
        try:
            visible = subprocess.check_output(
                [executable, "compute", "instances", "list", f"--project={launch.PROJECT}", f"--zones={zone}",
                 f"--filter=labels.{RUN_LABEL}={run_label}", "--format=value(name)"], text=True)
        except (OSError, subprocess.SubprocessError) as exc:
            print(f"Could not list instances for rollback of {run_label}: {exc}", file=sys.stderr, flush=True)
            return
        for name in sorted(phase_names.intersection(visible.splitlines()) - deleted):
            delete(name)

    # technical: reuse the e2-small limit from ERRORS_OPEN.md 2026-12-09T14:21Z ("above 4 shards").
    # Bound only local gcloud creates. Workers keep running in parallel across batches.
    batch_size = 4
    try:
        with ThreadPoolExecutor(max_workers=batch_size) as pool:
            for start in range(0, len(commands), batch_size):
                batch = []
                for command in commands[start:start + batch_size]:
                    name = command[4]
                    # Record the name before submitting in case of interruption before the future is stored.
                    phase_names.add(name)
                    future = pool.submit(subprocess.run, command, cwd=directory, check=True)
                    creates[future] = name
                    batch.append(future)
                failure = None
                for future in as_completed(batch):
                    if failure is None:
                        failure = future.exception()
                    if failure is not None:
                        rollback_completed()
                if failure is not None:
                    raise failure
    except BaseException:
        # A failed or interrupted CLI may have left an accepted server-side create.
        # Join the local creates before querying for instances that were not already deleted.
        rollback_completed()
        reconcile()
        raise


def run_prepare_phase(bucket, frozen, spec, binding, count, run):
    """Execute the prepare phase create-only writes identically on a VM or box-local."""
    root = bucket.scratch
    builder = build.Builder(root, frozen, spec, bucket.read)
    started = time.monotonic()
    put_json(root, f"{run}/claims/prepare.json", binding, bucket.create)
    roster = build.prepare_roster(builder, count, binding=binding)
    record = put_json(root, f"{run}/{build.ROSTER}", roster, bucket.create)
    marker = dict(roster=record, binding=binding, elapsed_seconds=round(time.monotonic() - started, 3),
                  planned_shard_bytes=[entry["planned_bytes"] for entry in roster["shards"]])
    put_json(root, f"{run}/prepared.json", marker, bucket.create)
    print(json.dumps(dict(status="PREPARED", roster=record), sort_keys=True), flush=True)
    return 0


def submit_sharded(args, phase, frozen, pin, jobs, sizing_options, spec, *, local_prepare=False):
    count = sizing_options["count"]
    retry = getattr(args, "retry_missing", False)
    wait = getattr(args, "wait", False)
    if local_prepare and (phase != "prepare" or retry):
        raise ValueError("--local-prepare is only valid for --phase prepare without --retry-missing")
    run_class = launch.validate_run_class(getattr(args, "run_class", None))
    launch.validate_output_prefix(jobs[phase].out, run_class)
    code, files = launch.snapshot(ROOT, False)
    launch.authorize_launch(ROOT, jobs[phase].out, run_class, sha=code)
    fleet_sha256 = hashlib.sha256(build.json_bytes(dict(count=count, machine=jobs[phase].machine,
                                                        deadlines={k: j.max_run for k, j in jobs.items()},
                                                        spot={k: j.spot for k, j in jobs.items()}))).hexdigest()
    binding = binding_for(args.run_id, pin, frozen, fleet_sha256, code, count, spec)
    run = run_prefix(args.run_id)
    if local_prepare:
        with fetch_routed.private_workspace(prefix="calibration-local-prepare-") as work:
            bucket = Bucket(CloudStore(), Path(work))
            prefix = f"{inputs.BUCKET}/{run}"
            if bucket.store.list_urls(f"{prefix}/**"):
                raise FileExistsError("Use a fresh calibration input run ID")
            put_json(bucket.scratch, f"{run}/dispatch/prepare.json", binding, bucket.create)
            return run_prepare_phase(bucket, frozen, spec, binding, count, run)
    startup = launch.git_output(ROOT, "cat-file", "blob", files[launch.STARTUP][1])
    launch.validate_startup(startup)
    if wait:
        launch.validate_wait_startup(startup)
    run_label = "cal-in-" + hashlib.sha256(args.run_id.encode("ascii")).hexdigest()[:16]
    executable = launch.gcloud()
    names = subprocess.check_output(
        [executable, "compute", "instances", "list", f"--project={launch.PROJECT}", "--format=value(name)"], text=True)
    active = [instance for instance in names.splitlines() if instance.startswith(f"{run_label}-")]
    if active:
        raise ValueError(f"Wait for VMs from this run to delete before submitting another phase: {', '.join(active)}")
    with fetch_routed.private_workspace(prefix="calibration-submit-") as work:
        bucket = Bucket(CloudStore(), Path(work))
        prefix = f"{inputs.BUCKET}/{run}"
        roster_pin, planned_shard_bytes = None, None
        indices = range(count) if phase == "shards" else (None,)
        dispatch = f"{run}/dispatch/{phase}.json"
        if phase == "prepare":
            if bucket.store.list_urls(f"{prefix}/**"):
                raise FileExistsError("Use a fresh calibration input run ID")
        else:
            marker = read_control(bucket, f"{prefix}/prepared.json")
            if not isinstance(marker, dict) or marker.get("binding") != binding:
                raise ValueError("Prepared marker does not match the reviewed run, code, fleet or request")
            roster_pin = build.InputRef.from_record(marker.get("roster"), "prepared marker roster")
            if roster_pin.object != f"{run}/{build.ROSTER}":
                raise ValueError("Prepared marker does not reference this run's roster")
            planned_shard_bytes = marker.get("planned_shard_bytes")
            if (not isinstance(planned_shard_bytes, list) or len(planned_shard_bytes) != count
                    or any(type(size) is not int or size < 0 for size in planned_shard_bytes)):
                raise ValueError("Prepared marker does not describe the reviewed shard count")
            if phase == "merge":
                load_receipts(bucket, args.run_id, count, roster_pin.sha256)
            if retry:
                if read_control(bucket, f"{inputs.BUCKET}/{dispatch}") != binding:
                    raise ValueError("Retry differs from the original shard dispatch")
                if bucket.store.generation(f"{prefix}/dispatch/merge.json") is not None:
                    raise ValueError("Cannot retry shards after merge dispatch")
                complete = load_receipts(bucket, args.run_id, count, roster_pin.sha256, require_all=False)
                indices = sorted(set(indices) - {record["index"] for record in complete})
        if retry and not indices:
            print(json.dumps(dict(mode="retry-missing", shard_indices=[], estimated_eur_ceiling="0.00",
                                  pricing=launch.pricing(jobs[phase]))), flush=True)
            if wait:
                return launch.wait_submission(executable, [], work, prefix, jobs[phase].max_run,
                                              name_pattern=f"{run_label}-.+")
            return 0
        submission_cost = vm_total_cost(jobs[phase]) * len(indices)
        if retry and submission_cost > args.max_eur:
            raise ValueError(f"Missing shard retry ceiling EUR {launch.cost_ceiling(submission_cost)} exceeds --max-eur {args.max_eur}")
        commands = []
        suffix = f"-{uuid4().hex}" if retry else ""
        for index in indices:
            label = f"s{index}" if index is not None else phase
            vm = replace(jobs[phase], name=f"{run_label}-{label}{suffix}")
            job = job_for(args, frozen, pin, template=vm, phase="shard" if index is not None else phase,
                          roster_pin=roster_pin, index=index, count=count, fleet_sha256=fleet_sha256)
            commands.append([*launch.create_command(executable, job, code, vm.name, run_class=run_class),
                             f"--labels={RUN_LABEL}={run_label}"])
        sizing = estimate(spec, planned_shard_bytes=planned_shard_bytes, **sizing_options)
        sizing["submission"] = dict(phase=phase, retry_missing=retry,
                                    shard_indices=list(indices) if phase == "shards" else [],
                                    estimated_eur_ceiling=launch.cost_ceiling(submission_cost),
                                    pricing=launch.pricing(jobs[phase], reason=MERGE_REASON if (
                                        phase == "merge" and sizing_options["spot"]) else None))
        sizing["quota"]["live_phase"] = live_phase_quota(
            executable, jobs[phase], len(commands), planned_shards=(jobs["shards"], count) if phase == "prepare" else None)
        print(json.dumps(sizing, indent=2), flush=True)
        with launch.staged_submission(ROOT, executable, code, files, startup) as directory:
            if not retry:
                put_json(bucket.scratch, dispatch, binding, bucket.create)
            if wait:
                return launch.wait_submission(executable, commands, directory, prefix, jobs[phase].max_run,
                                              name_pattern=f"{run_label}-.+")
            create_phase_instances(executable, jobs[phase].zone, run_label, commands, directory)
    return 0


def local_build(root, frozen, spec, mirror, count):
    def read(pin):
        return local_read(mirror, pin)

    builder = build.Builder(root, frozen, spec, read)
    if count == 1:
        builder.run()
        return builder, None
    roster = build.prepare_roster(builder, count, binding={})
    objects = root / "pieces"

    def create(url, path, _):
        destination = objects / url.removeprefix(inputs.BUCKET + "/")
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("xb") as target, path.open("rb") as source:
            shutil.copyfileobj(source, target)
        return "1"

    receipts = [build.project_shard(build.Builder(root, frozen, spec, read), roster, i, "preview", create,
                                    attempt=f"{i:032x}")
                for i in range(count)]
    builder = build.Builder(root, frozen, spec, lambda pin: local_read(
        objects if pin.object.startswith(f"{build.ROOT}/") else mirror, pin))
    build.merge_shards(builder, roster, receipts, "preview")
    return builder, roster


@egress.policy_gate
def read_approval_request(path):
    return path.read_bytes()


@egress.policy_gate
def approval_request_document(raw):
    return plan.json_object(raw)


@egress.policy_gate
def require_request_approval(recorded, supplied, *, label):
    if not recorded or recorded != supplied:
        raise egress.Denied(f"{label} approval must match the pinned request")


def submit(args):
    if getattr(args, "run_class", None) is not None:
        launch.validate_run_class(args.run_class)
    frozen = plan.read_plan()
    raw = read_approval_request(args.request) if args.request is not None else None
    spec = build.request(raw, frozen) if raw is not None else None
    options = dict(machine=getattr(args, "machine", MACHINE), count=getattr(args, "shards", 1),
                   allow_over_10=getattr(args, "allow_over_10", False),
                   shard_deadline=getattr(args, "shard_deadline", None),
                   prepare_deadline=getattr(args, "prepare_deadline", None),
                   merge_deadline=getattr(args, "merge_deadline", None),
                   spot=getattr(args, "spot", True))
    jobs, _ = fleet(**options)
    count = options["count"]
    phase = getattr(args, "phase", None) or ("worker" if count == 1 else "prepare")
    local_prepare = getattr(args, "local_prepare", False)
    retry = getattr(args, "retry_missing", False)
    if phase in ("attach-archives", "meta-handoff"):
        if count != 1:
            raise ValueError(f"--phase {phase} requires --shards 1")
        if retry or local_prepare:
            raise ValueError(f"--phase {phase} does not accept --retry-missing or --local-prepare")
        aux_job = phase_job_template(
            phase, machine=options["machine"], spot=options["spot"],
            deadline=options["merge_deadline"] if phase == "attach-archives" else options["prepare_deadline"],
        )
        jobs = {phase: aux_job}
    elif phase not in jobs:
        raise ValueError("Use the worker phase with one shard, or prepare, shards and merge with multiple shards")
    if retry and phase != "shards":
        raise ValueError("--retry-missing requires --phase shards with multiple shards")
    if local_prepare and (phase != "prepare" or count < 2):
        raise ValueError("--local-prepare requires --phase prepare with multiple shards")
    base_pins = base_run_pins(args, phase)
    if args.dry_run:
        output = stamp_g_edges(dict(mode="dry-run", phase=phase, seed=frozen.design["seed"], plan_sha256=frozen.sha256,
                                    requested=build.quotas(frozen.design), selection=None))
        if local_prepare:
            output["local_prepare"] = True
        roster = None
        if args.local_root is not None:
            if spec is None:
                raise ValueError("--local-root requires --request")
            with fetch_routed.private_workspace(prefix="calibration-preview-") as work:
                if phase == "attach-archives":
                    builder = build.Builder(Path(work), frozen, spec, lambda p: local_read(args.local_root, p))
                    code_sha = os.environ.get("WORK_CODE_SHA") or launch.git_output(
                        ROOT, "rev-parse", "HEAD").decode("ascii").strip()
                    build.attach_archives(builder, base_pins[0], base_pins[1], expected_code_sha=code_sha)
                    output["local_snapshot"] = build.publish(builder, "preview", lambda *_: "1")
                    output["selection"] = builder.selection
                    output["requested"] = build.quotas(frozen.design, builder.profile)
                elif phase == "meta-handoff":
                    builder = build.Builder(Path(work), frozen, spec, lambda p: local_read(args.local_root, p))
                    output["local_snapshot"] = build.publish_meta_handoff(builder, "preview", lambda *_: "1")
                else:
                    builder, roster = local_build(Path(work), frozen, spec, args.local_root, count)
                    output["local_snapshot"] = build.publish(builder, "preview", lambda *_: "1")
                    output["selection"] = builder.selection
                    output["requested"] = build.quotas(frozen.design, builder.profile)
        planned_shard_bytes = [s["planned_bytes"] for s in roster["shards"]] if roster else None
        output["estimate"] = (
            dict(machine=jobs[phase].machine, zone=ZONE, boot_disk_gb=DISK_GB,
                 deadline=jobs[phase].max_run,
                 ipv4_eur_per_hour=str(EPHEMERAL_IPV4_EUR_PER_HOUR) if not jobs[phase].no_external_ip else None,
                 estimated_eur_ceiling=launch.cost_ceiling(vm_total_cost(jobs[phase])),
                 pricing=launch.pricing(jobs[phase]))
            if phase in ("attach-archives", "meta-handoff")
            else estimate(spec, planned_shard_bytes=planned_shard_bytes,
                          whole_file_reads=getattr(args, "whole_file_reads", False), **options)
        )
        if retry:
            output["retry"] = dict(shard_indices=None, max_vm_count=count,
                                   pricing=launch.pricing(jobs[phase]),
                                   estimated_eur_ceiling=launch.cost_ceiling(vm_total_cost(jobs[phase]) * count),
                                   note="Upper bound before checking completion receipts. No cloud calls in dry-run.")
        print(json.dumps(output, indent=2, sort_keys=True))
        return 0
    if args.local_root is not None:
        raise ValueError("--local-root is only for --dry-run")
    run_class = launch.validate_run_class(getattr(args, "run_class", None))
    launch.validate_output_prefix(jobs[phase].out, run_class)
    require_request_approval(spec["owner_approval"] if spec is not None else None, args.owner_approval,
                             label="Calibration launch")
    if None in (args.request_object, args.generation, args.run_id, args.max_eur):
        raise ValueError("Launch requires a request object, pinned generation, run ID and EUR limit")
    pin = build.InputRef(args.request_object, args.generation, len(raw), hashlib.sha256(raw).hexdigest())
    check_a8m_dispatch(args, pin.sha256, jobs, phase)
    job = job_for(args, frozen, pin, template=jobs[phase], phase=phase if phase in ("attach-archives", "meta-handoff") else "worker",
                  policy_phase=phase, base_pins=base_pins)
    ceiling = vm_total_cost(jobs[phase]) if phase in ("attach-archives", "meta-handoff") else fleet_cost(jobs, count)
    if not retry and ceiling > args.max_eur:
        raise ValueError("VM and disk planning ceiling exceeds the approved EUR budget")
    if launch.git_output(ROOT, "show", "HEAD:docs/CALIBRATION_PLAN.md") != plan.PLAN_PATH.read_bytes():
        raise ValueError("The frozen plan must be the same file shipped from HEAD")
    if count > 1:
        return submit_sharded(args, phase, frozen, pin, jobs, options, spec, local_prepare=local_prepare)
    if phase == "worker":
        dza_binding(spec)
    sizing = (
        dict(phase=phase, machine=job.machine, deadline=job.max_run,
             estimated_eur_ceiling=launch.cost_ceiling(vm_total_cost(job)),
             quota=dict(live_phase=live_phase_quota(launch.gcloud(), job, 1)))
        if phase in ("attach-archives", "meta-handoff")
        else estimate(spec, **options)
    )
    if phase == "worker":
        sizing["quota"]["live_phase"] = live_phase_quota(launch.gcloud(), job, 1)
    print(json.dumps(sizing, indent=2), flush=True)
    wait = launch.wait_argv(args)
    return launch.main(["--job", job.name, "--cmd", job.command, "--machine", job.machine, "--zone", job.zone,
                        "--disk-gb", str(job.disk_gb), "--max-run", job.max_run, "--out", job.out,
                        "--max-eur", str(args.max_eur), *external_ip_argv(job, phase), "--run-class", run_class,
                        *launch.provisioning_argv(job),
                        *wait], **({"receipt_prefix": f"{inputs.BUCKET}/{run_prefix(args.run_id)}"} if wait else {}))


@egress.policy_gate
def dza_binding(spec):
    digest = None if spec is None else spec.get("dza_approval_sha256")
    if digest is None:
        return None
    approval = egress.scoped_approval("dza_range")
    if digest != approval["approval_sha256"]:
        raise egress.Denied("Reviewed request differs from the committed DZA approval")
    return {key: approval[key] for key in ("approval_sha256", "object", "generation", "bytes", "sha256")}


@contextmanager
def request_budget(spec, bucket, args):
    out = os.environ.get("WORK_OUT", "").strip()
    binding = dza_binding(spec)
    log = Path(out) / "dza_request_log" if out and binding and spec["dza_max_requests"] and spec["dza_max_bytes"] else None
    with RequestBudget(spec["dza_max_requests"], request_log=log) as session:
        yield session


# The exact store types that talk to the real bucket (integ23: a8fast1 made the worker build ClientStore).
REAL_STORES = (fetch_esa_full.CloudStore, gcs_client.ClientStore)


def piece_create(args, bucket):
    """Shard piece writer: in-process client (default) or the gcloud path kept as fallback (--gcs-write gcloud).

    The in-process client replaces only the real stores: the gcloud CloudStore and the in-process reader
    gcs_client.ClientStore that the worker builds since a8fast1. Any other store (an offline or test store, also one
    that replaces the module name CloudStore) keeps its own create, so it can never reach the real bucket through
    this path (a8fw, ERRORS_OPEN 00:28Z).
    """
    if getattr(args, "gcs_write", "inproc") == "gcloud" or type(bucket.store) not in REAL_STORES:
        return bucket.create
    store = InprocStore()
    # Build the client now (r670 LOW 2): a missing or broken google-cloud-storage stops the shard before its first
    # bucket read, not after the downloads at the first piece create.
    store.client
    return store.put


def sharded_worker(args, frozen, pin, spec, bucket, phase):
    count = args.shards
    if count < 2:
        raise ValueError("This worker phase requires multiple shards")
    # The piece writer (and its storage client) exists before any bucket read of this shard (r670 LOW 2).
    create = piece_create(args, bucket) if phase == "shard" else None
    binding = binding_for(args.run_id, pin, frozen, args.fleet_sha256, os.environ.get("WORK_CODE_SHA"), count, spec)
    run = run_prefix(args.run_id)
    stage = "shards" if phase == "shard" else phase
    if read_control(bucket, f"{inputs.BUCKET}/{run}/dispatch/{stage}.json") != binding:
        raise ValueError("Worker differs from the coordinator dispatch")
    root = bucket.scratch
    builder = build.Builder(root, frozen, spec, bucket.read)
    started = time.monotonic()
    if phase == "prepare":
        return run_prepare_phase(bucket, frozen, spec, binding, count, run)
    roster_pin = build.InputRef(f"{run}/{build.ROSTER}", args.roster_generation, args.roster_bytes, args.roster_sha256)
    roster = load_roster(bucket, roster_pin, binding, count)
    if phase == "shard":
        if args.index is None or not 0 <= args.index < count:
            raise ValueError("Invalid worker shard index")
        base = build.shard_prefix(args.run_id, args.index)
        target = receipt_key(args.run_id, args.index)
        if bucket.store.generation(f"{inputs.BUCKET}/{target}") is not None:
            raise FileExistsError(f"Shard {args.index} already has a completion receipt")
        attempt = uuid4().hex
        attempt_root = attempt_prefix(base, attempt)
        if not getattr(args, "whole_file_reads", False):
            builder.read_rowgroups = bucket.read_rowgroups
        try:
            receipt = build.project_shard(builder, roster, args.index, args.run_id, create,
                                          attempt=attempt,
                                          upload_workers=getattr(args, "upload_workers", build.UPLOAD_WORKERS))
        except Exception as exc:
            put_json(root, f"{attempt_root}/failure.json",
                     dict(version=1, status="FAILED", index=args.index, roster_sha256=roster_pin.sha256,
                          reason=str(exc)), bucket.create)
            raise
        receipt["elapsed_seconds"] = round(time.monotonic() - started, 3)
        receipt["verified_esa_bytes"] = sum(builder.bytes_read.values())
        receipt["pinned_unhashed_bytes"] = sum(builder.pinned_unhashed_bytes.values())
        record = put_json(root, f"{attempt_root}/receipt.json", receipt, bucket.create)
        marker = {key: receipt[key] for key in ("version", "status", "index", "roster_sha256", "attempt")}
        put_json(root, target, dict(marker, receipt=record), bucket.create)
        print(json.dumps(dict(status=receipt["status"], index=args.index, receipt=record), sort_keys=True),
              flush=True)
        return 0
    receipts = load_receipts(bucket, args.run_id, count, roster_pin.sha256)
    put_json(root, f"{run}/claims/merge.json", dict(roster_sha256=roster_pin.sha256), bucket.create)
    # Per-shard floor(1 / count) is zero. Keep the legacy serial fallback and
    # request order here so sharding does not independently exhaust DZA caps.
    with request_budget(spec, bucket, args) as session:
        dza = DZA(spec, session)
        builder.recover = dza
        build.merge_shards(builder, roster, receipts, args.run_id, io_workers=MERGE_IO_WORKERS)
        builder.dza_usage = dza.usage()
        report = build.publish(builder, args.run_id, bucket.create, context=dict(
            request=pin.parent(), code_sha=binding["code_sha"], screening_roster=roster_pin.parent()))
    return finish(report, f"{inputs.BUCKET}/{run}")


def worker(args):
    frozen = plan.read_plan()
    if args.plan_sha256 != frozen.sha256:
        raise ValueError("Worker plan differs from the reviewed build request")
    pin = build.InputRef(args.request_object, args.generation, args.request_bytes, args.request_sha256)
    job_for(args, frozen, pin)
    phase = getattr(args, "phase", "worker")
    if phase in ("worker", "attach-archives", "meta-handoff") and getattr(args, "shards", 1) != 1:
        raise ValueError(f"The {phase} phase accepts only one shard")
    base_pins = base_run_pins(args, phase)
    with fetch_routed.private_workspace(prefix="calibration-build-") as area:
        root = Path(area)
        bucket = Bucket(CloudStore(), root)
        with bucket.read(pin) as path:
            spec = build.request(read_approval_request(path), frozen)
        require_request_approval(spec["owner_approval"], args.owner_approval, label="Calibration worker")
        prefix = f"{inputs.BUCKET}/{build.ROOT}/{args.run_id}"
        if phase in ("prepare", "shard", "merge"):
            return sharded_worker(args, frozen, pin, spec, bucket, phase)
        if bucket.store.list_urls(f"{prefix}/**"):
            raise FileExistsError("Use a fresh calibration input run ID")
        if phase == "attach-archives":
            code_sha = os.environ.get("WORK_CODE_SHA")
            builder = build.Builder(root, frozen, spec, bucket.read)
            build.attach_archives(builder, base_pins[0], base_pins[1], expected_code_sha=code_sha)
            report = build.publish(builder, args.run_id, bucket.create, context=dict(
                request=pin.parent(), code_sha=code_sha,
                base_manifest=base_pins[0].parent(), base_report=base_pins[1].parent()))
            return finish(report, prefix)
        if phase == "meta-handoff":
            builder = build.Builder(root, frozen, spec, bucket.read)
            report = build.publish_meta_handoff(builder, args.run_id, bucket.create, context=dict(
                request=pin.parent(), code_sha=os.environ.get("WORK_CODE_SHA")))
            print(json.dumps(dict(status=report["status"], prefix=prefix, outputs=report["published"]),
                             sort_keys=True), flush=True)
            return 0
        with request_budget(spec, bucket, args) as session:
            dza = DZA(spec, session)
            builder = build.Builder(root, frozen, spec, bucket.read, recover=dza)
            builder.run()
            builder.dza_usage = dza.usage()
            report = build.publish(builder, args.run_id, bucket.create, context=dict(
                request=pin.parent(), code_sha=os.environ.get("WORK_CODE_SHA")))
    return finish(report, prefix)


def finish(report, prefix):
    print(json.dumps(dict(status=report["status"], prefix=prefix, manifest_sha256=report["input_manifest_sha256"],
                          outputs=report["published"]), sort_keys=True), flush=True)
    return 0 if report["status"] in ("READY", "READY_FOR_APPROVAL", "PARTIAL_LITERATURE", "BOOTSTRAP_ONLY") else 2


def literature_prefix(run_id):
    if not isinstance(run_id, str) or not build.RUN_ID.fullmatch(run_id):
        raise ValueError("Use a single-component literature run ID")
    return f"{inputs.BUCKET}/{literature.SNAPSHOTS}/{run_id}"


def literature_request(raw, phase):
    spec = approval_request_document(raw)
    needed = {"version", "owner_staging_approval"}
    if phase != "snapshot":
        needed |= {"assets", "catalogues"}
    elif "catalogues" in spec:
        needed.add("catalogues")
    if "kepler_source" in spec:
        needed.add("kepler_source")
    if spec.get("kepler_source") == KIRK2016:
        needed.add("villanova_outage")
    literature_request_approval(spec, needed)
    if type(spec["version"]) is not int or spec["version"] != 1:
        raise ValueError("Unsupported literature staging request version")
    if phase != "snapshot":
        literature.require_keys(spec["assets"], {*literature.GAIA_ROLES, *literature.ROSTERS}, "Literature Gaia assets")
        for role, record in spec["assets"].items():
            literature.require_keys(record, {"object", "generation", "bytes", "sha256"}, role)
            spec["assets"][role] = build.InputRef(**record)
        if len({pin.object for pin in spec["assets"].values()}) != len(spec["assets"]):
            raise ValueError("Duplicate bucket object URI in literature staging request")
        if not isinstance(spec["catalogues"], dict):
            raise ValueError("Literature catalogue maps must be an object")
        names = requested_catalogues(spec["catalogues"], allow_ztf=True)
        source = requested_kepler_source(spec, names)
        asset_objects = {pin.object for pin in spec["assets"].values()}
        for name, mapping in spec["catalogues"].items():
            if name == "kepler" and source == KIRK2016:
                literature.require_keys(mapping, set(), "Kirk 2016 uses fixed column maps")
                continue
            if name == "ztf":
                _, rows_pin, manifest_pin = ztf_s4_pins(mapping)
                base_mapping = {k: v for k, v in mapping.items() if k not in ("s4_rows", "s4_manifest")}
                literature.validate_catalogue_spec(name, base_mapping, data_key="layout")
                literature.validate_ztf_layout(base_mapping["layout"])
                if asset_objects & {rows_pin.object, manifest_pin.object}:
                    raise ValueError("Duplicate bucket object URI in literature staging request")
                asset_objects.update((rows_pin.object, manifest_pin.object))
                mapping["s4_rows"] = rows_pin
                mapping["s4_manifest"] = manifest_pin
                continue
            literature.validate_catalogue_spec(name, mapping, data_key="layout")
            if name == "kepler":
                literature.validate_villanova_layout(mapping, mapping["layout"])
            else:
                literature.validate_catalogue_csv(name, mapping["layout"])
    else:
        names = spec.get("catalogues", list(PRODUCTION_CATALOGUES))
        if not isinstance(names, list):
            raise ValueError("Snapshot catalogues must be a list of names")
        spec["catalogues"] = requested_catalogues(names)
        source = requested_kepler_source(spec, spec["catalogues"])
    if source == KIRK2016:
        kirk_fallback_approval(spec["owner_staging_approval"], spec["villanova_outage"])
    return spec


def requested_kepler_source(spec, names):
    source = spec.get("kepler_source", VILLANOVA)
    if source not in (VILLANOVA, KIRK2016) or ("kepler_source" in spec and "kepler" not in names):
        raise ValueError("Invalid kepler_source for the requested catalogue selection")
    return source if "kepler" in names else None


def ztf_s4_pins(mapping):
    """Validate and return (run_id, s4_rows InputRef, s4_manifest InputRef) for a ZTF S4 catalogue entry."""
    if not isinstance(mapping, dict) or not {"s4_rows", "s4_manifest"} <= mapping.keys():
        raise ValueError("ZTF S4 literature staging requires pinned s4_rows and s4_manifest objects")

    def to_ref(value, role):
        if isinstance(value, build.InputRef):
            return value
        literature.require_keys(value, {"object", "generation", "bytes", "sha256"}, role)
        return build.InputRef(**value)

    rows_pin = to_ref(mapping["s4_rows"], "ztf.s4_rows")
    manifest_pin = to_ref(mapping["s4_manifest"], "ztf.s4_manifest")
    prefix_parts = literature.ZTF_S4_PREFIX.split("/")
    row_parts = rows_pin.object.split("/")
    if (len(row_parts) != len(prefix_parts) + 2 or row_parts[:len(prefix_parts)] != prefix_parts
            or not build.RUN_ID.fullmatch(row_parts[-2]) or row_parts[-1] != adapters.ZTF_S4_FILE):
        raise ValueError(
            f"ZTF S4 rows must pin {literature.ZTF_S4_PREFIX}/<run_id>/{adapters.ZTF_S4_FILE}"
        )
    run_id = row_parts[-2]
    expected_manifest = f"{literature.ZTF_S4_PREFIX}/{run_id}/manifest.json"
    if manifest_pin.object != expected_manifest or manifest_pin.bytes > REQUEST_LIMIT:
        raise ValueError(f"ZTF S4 manifest must pin {expected_manifest} within {REQUEST_LIMIT} bytes")
    return run_id, rows_pin, manifest_pin


def verify_ztf_s4_manifest(bucket, run_id, rows_pin, manifest_pin):
    """Verify the pinned ZTF S4 manifest JSON and bind the immutable Parquet pin (fail closed)."""
    doc = bucket.read_receipt(bucket.bind(manifest_pin))
    out = doc.get("output") if isinstance(doc, dict) else None
    if (not isinstance(doc, dict) or doc.get("reconciliation") != "EXACT_MATCH"
            or doc.get("run_id") != run_id or not isinstance(out, dict)
            or out.get("ref") != f"{inputs.BUCKET}/{rows_pin.object}"
            or out.get("sha256") != rows_pin.sha256
            or out.get("bytes") != rows_pin.bytes
            or type(out.get("rows")) is not int or out["rows"] < 1):
        raise ValueError("ZTF S4 manifest failed EXACT_MATCH or output pin verification")
    bucket.bind(rows_pin)
    return dict(uri=f"{inputs.BUCKET}/{manifest_pin.object}", generation=manifest_pin.generation,
                bytes=manifest_pin.bytes, sha256=manifest_pin.sha256)


def requested_catalogues(names, *, allow_ztf=False):
    allowed = PRODUCTION_CATALOGUES_D11B if allow_ztf else PRODUCTION_CATALOGUES
    if (not names or not all(isinstance(name, str) and name in allowed for name in names)
            or len(set(names)) != len(names)):
        label = "Kepler, TESS and ZTF" if allow_ztf else "Kepler and TESS"
        raise ValueError(f"Request a nonempty selection of distinct {label} catalogue names")
    return tuple(name for name in allowed if name in names)


def omitted_catalogues(names):
    return {name: CATALOGUE_OMISSION_REASONS[name] for name in PRODUCTION_CATALOGUES_D11B if name not in names}


@egress.policy_gate
def kepler_export_approval():
    record = REVIEWED_KEPLER_EXPORT
    if record is None:
        raise egress.Denied("Villanova html_all URL, headers and complete row count require review before staging")
    if not isinstance(record, dict) or record.keys() != {"url", "headers", "rows", "format", *plan.DATED_APPROVAL_KEYS}:
        raise egress.Denied("Reviewed Villanova html_all requires a dated owner approval and source file SHA-256")
    approval = plan.verify_dated_approval(ROOT, {key: record[key] for key in plan.DATED_APPROVAL_KEYS},
                                          label="Villanova", prefix=KEPLER_APPROVAL_PREFIX,
                                          line_kind="export approval")
    if (type(record["rows"]) is not int or (record["url"], record["headers"], record["rows"], record["format"])
            != (KEPLER_EXPORT_URL, adapters.VILLANOVA_HEADER, adapters.VILLANOVA_ROWS, adapters.VILLANOVA_FORMAT)):
        raise egress.Denied("Invalid reviewed Villanova html_all request")
    return approval


@egress.policy_gate
def reviewed_kirk_fallback():
    return plan.verify_dated_approval(
        ROOT, REVIEWED_KIRK_FALLBACK, label="Kirk fallback", prefix="Owner message, received ",
        suffix=" 15:51 local time (verbatim, German; the owner quoted my question and answered):",
        line_kind="fallback decision",
    )


@egress.policy_gate
def validate_villanova_outage(outage, *, decision_date):
    literature.require_keys(outage, {"observed_utc", "error"}, "Kirk fallback villanova_outage")
    timestamp, error = outage["observed_utc"], outage["error"]
    try:
        observed = novelty_store.recorded_utc(timestamp, not_before=literature.canonical_date(decision_date),
                                              not_after=datetime.now(timezone.utc), seconds_z=True)
    except ValueError as exc:
        if "bounds" in str(exc):
            raise egress.Denied(
                "Kirk fallback observed_utc must be on or after the decision date and not in the future") from exc
        raise egress.Denied("Kirk fallback villanova_outage requires observed_utc as YYYY-MM-DDTHH:MM:SSZ") from exc
    if not isinstance(error, str) or not error.strip():
        raise egress.Denied("Kirk fallback villanova_outage requires the observed error")
    return observed


@egress.policy_gate
def kirk_fallback_approval(staging_approval, outage):
    approval = reviewed_kirk_fallback()
    decision_date = approval["owner_approval"]
    if literature.canonical_date(staging_approval) < literature.canonical_date(decision_date):
        raise egress.Denied("Literature staging approval predates the Kirk fallback decision")
    observed = validate_villanova_outage(outage, decision_date=decision_date)
    return approval, observed


@egress.policy_gate
def pinned_kirk_outage(outage):
    pin, committed = egress.check_kirk_fallback()
    if outage != committed:
        raise egress.Denied("Kirk request Villanova outage must match the committed pin")
    return pin


def kepler_export_status():
    try:
        kepler_export_approval()
    except egress.Denied:
        return "PROPOSED_UNVERIFIED"
    return "OWNER_APPROVED"


@egress.policy_gate
def literature_request_approval(spec, needed):
    if spec.keys() != needed:
        raise egress.Denied(f"Literature staging request: expected exactly {sorted(needed)}")
    staging_approval_date(spec["owner_staging_approval"])


@egress.policy_gate
def staging_approval_date(value):
    return literature.canonical_date(value)


@egress.policy_gate
def catalogue_requests(staging_approval, catalogues=PRODUCTION_CATALOGUES, *, kepler_source=VILLANOVA,
                       villanova_outage=None):
    names = requested_catalogues(catalogues, allow_ztf=True)
    if "kepler" in names and kepler_source not in (VILLANOVA, KIRK2016):
        raise egress.Denied("Invalid kepler_source for the requested catalogue selection")
    date = staging_approval_date(staging_approval)
    approval = None
    if "kepler" in names and kepler_source == VILLANOVA:
        _, approval = egress.check_villanova_export()
        if date < literature.canonical_date(approval["owner_approval"]):
            raise egress.Denied("Literature staging approval predates the Villanova html_all owner approval")
    elif "kepler" in names and kepler_source == KIRK2016:
        approval, _ = kirk_fallback_approval(staging_approval, villanova_outage)
        pinned_kirk_outage(villanova_outage)
    transfers = {"kepler": ("GET", KEPLER_EXPORT_URL, adapters.VILLANOVA_FORMAT, adapters.VILLANOVA_ROWS, None),
                 "tess": ("GET", TESS_URL, None, TESS_ROWS, TESS_BYTES)}
    return {name: transfers[name] for name in names if name in transfers and (name != "kepler" or kepler_source == VILLANOVA)}, approval


def response_length(response, url):
    headers = egress.CaseInsensitiveDict(response.headers)
    if (response.status_code != 200 or "Content-Range" in headers
            or headers.get("Content-Encoding", "identity").lower() != "identity"):
        raise ValueError(f"Expected a direct HTTP 200 identity response without Content-Range for {url}, "
                         f"got {response.status_code}")
    raw = headers.get("Content-Length")
    if raw is None:
        return None
    if not re.fullmatch(r"[0-9]+", raw):
        raise ValueError(f"Invalid Content-Length for {url}")
    size = int(raw)
    if not 0 < size <= CATALOGUE_LIMIT:
        raise ValueError(f"Content-Length outside the transfer cap for {url}")
    return size


def response_blocks(response, url, declared, expected_bytes=None):
    if declared is not None and expected_bytes is not None and declared != expected_bytes:
        raise ValueError(f"Incomplete or changed CSV byte count for {url}")
    size = 0
    for block in response.iter_content(chunk_size=65536):
        size += len(block)
        if size > CATALOGUE_LIMIT:
            raise ValueError(f"Complete catalogue exceeds the transfer cap: {url}")
        if declared is not None and size > declared:
            raise ValueError(f"Response size does not match Content-Length for {url}")
        yield block
    if declared is not None and size != declared:
        raise ValueError(f"Response size does not match Content-Length for {url}")
    if expected_bytes is not None and size != expected_bytes:
        raise ValueError(f"Incomplete or changed CSV byte count for {url}")


@egress.policy_gate
def require_catalogue_transfer(request):
    method, url, fmt, _, _ = request
    is_kepler = request == ("GET", KEPLER_EXPORT_URL, adapters.VILLANOVA_FORMAT, adapters.VILLANOVA_ROWS, None)
    if is_kepler:
        egress.check_villanova_export()
    elif (method, url, fmt) != ("GET", TESS_URL, None):
        raise egress.Denied("Unreviewed literature catalogue request")
    return is_kepler


def fetch_catalogue(request, out):
    is_kepler = require_catalogue_transfer(request)
    method, url, fmt, expected_rows, expected_bytes = request
    with egress.Session("calibration_literature") as session:
        with session.get(url, headers={"Accept-Encoding": "identity"}, allow_redirects=False,
                         stream=True, timeout=HTTP_TIMEOUT) as response:
            declared = response_length(response, url)
            content_type = egress.CaseInsensitiveDict(response.headers).get("Content-Type", "")
            if is_kepler and content_type.split(";", 1)[0].strip().lower() != "text/html":
                raise ValueError("Expected text/html for the Villanova export")
            with out.open("xb") as target:
                for block in response_blocks(response, url, declared, expected_bytes):
                    target.write(block)
            retrieved = datetime.now(timezone.utc).isoformat()
            status = response.status_code
    if is_kepler:
        rows = adapters.read_villanova_html(out)
        return dict(method=method, url=url, http_status=status, retrieved_utc=retrieved,
                    rows=len(rows), headers=list(adapters.VILLANOVA_HEADER), format=fmt,
                    bytes=out.stat().st_size, sha256=inputs.digest(out))
    with out.open(encoding="utf-8-sig", newline="") as stream:
        records = csv.reader(stream, strict=True)
        header = next(records, [])
        if len(header) < 2 or any("<" in key for key in header):
            raise ValueError(f"Expected a catalogue CSV, not a web page: {url}")
        count = 0
        for row in records:
            if len(row) != len(header):
                raise ValueError(f"Inconsistent catalogue CSV row width: {url}")
            count += 1
        if count != expected_rows:
            raise ValueError(f"Incomplete or changed CSV row count for {url}: {count}")
    return dict(method=method, url=url, http_status=status, retrieved_utc=retrieved, rows=count, headers=header)


@egress.policy_gate
def vizier_url(mirror, role):
    if mirror not in VIZIER_MIRRORS or role not in KIRK2016_ROWS:
        raise egress.Denied("Unreviewed VizieR mirror or table")
    # -out.all includes the catalogue's SIMBAD-derived _RA and _DE in degrees.
    return f"https://{mirror}/viz-bin/asu-tsv?-source={KIRK2016_DATASET}/{role}&-out.max=unlimited&-out.all"


@egress.policy_gate
def require_vizier_route(mirror, role, url):
    if url != vizier_url(mirror, role):
        raise egress.Denied("Unreviewed VizieR URL. Use the fixed HTTPS whole-table query.")


def fetch_vizier_table(mirror, role, url, out, *, session):
    require_vizier_route(mirror, role, url)
    with session.get(url, headers={"Accept-Encoding": "identity"}, allow_redirects=False,
                     stream=True, timeout=HTTP_TIMEOUT) as response:
        declared = response_length(response, url)
        with out.open("xb") as target:
            for block in response_blocks(response, url, declared):
                target.write(block)
        retrieved = datetime.now(timezone.utc).isoformat()
    _, rows = kirk2016_table(out, role)
    return dict(method="GET", url=url, mirror_host=mirror, http_status=200,
                retrieved_utc=retrieved, rows=len(rows))


def stage_kirk2016(bucket, prefix, root):
    for mirror in VIZIER_MIRRORS:
        with (fetch_routed.private_workspace(prefix="kirk2016-", base=root) as area,
              egress.Session("calibration_literature") as session):
            files = {role: Path(area) / kirk2016_filename(role) for role in KIRK2016_ROWS}
            try:
                tables = {role: fetch_vizier_table(mirror, role, vizier_url(mirror, role), out, session=session)
                          for role, out in files.items()}
            except egress.SSLError:
                raise
            except (egress.ConnectionError, egress.Timeout):
                if mirror == VIZIER_MIRRORS[-1]:
                    raise
                continue
            # Only publish raw bytes after all four tables pass, and never mix mirrors.
            for role, out in files.items():
                tables[role].update(literature_create(bucket, prefix, out))
            return dict(source=literature.kirk2016_source(), tables=tables)


def literature_sums(path):
    return dict(bytes=path.stat().st_size, sha256=inputs.digest(path), md5=build.sha(path, "md5"))


def literature_create(bucket, prefix, path):
    sums = literature_sums(path)
    uri = f"{prefix}/{path.name}"
    generation = bucket.create(uri, path, sums)
    if generation is None:
        raise ValueError(f"Missing generation after create-only upload: {uri}")
    return dict(uri=uri, generation=generation, **sums)


def write_json(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, sort_keys=True, indent=2, allow_nan=False)
        stream.write("\n")
    return path


def snapshot_literature(bucket, prefix, root, request_pin, *, staging_approval, catalogues=PRODUCTION_CATALOGUES,
                        kepler_source=VILLANOVA, villanova_outage=None):
    requests_by_name, kepler_approval = catalogue_requests(
        staging_approval, catalogues, kepler_source=kepler_source, villanova_outage=villanova_outage)
    use_kirk = "kepler" in catalogues and kepler_source == KIRK2016
    outage_pin = pinned_kirk_outage(villanova_outage) if use_kirk else None
    if bucket.store.list_urls(f"{prefix}/**"):
        raise FileExistsError("Use a fresh literature run ID")
    # Reserve the prefix before fetching, even if a concurrent worker starts.
    literature_create(bucket, prefix, write_json(root / "run_claim.json", request_pin.parent()))
    receipt = {}
    if use_kirk:
        receipt["kepler"] = stage_kirk2016(bucket, prefix, root)
        receipt["kepler"].update(fallback_approval=kepler_approval, villanova_outage=villanova_outage,
                                 villanova_outage_pin=outage_pin)
    for name, request in requests_by_name.items():
        out = root / (adapters.VILLANOVA_FILE if name == "kepler" else f"{name}.csv")
        receipt[name] = fetch_catalogue(request, out) | literature_create(bucket, prefix, out)
        out.unlink()
    if kepler_approval is not None and kepler_source == VILLANOVA:
        receipt["kepler"]["export_approval"] = kepler_approval
    if "kepler" in receipt:
        receipt["kepler"]["owner_staging_approval"] = staging_approval
    snapshot = dict(catalogues=receipt, catalogues_missing=omitted_catalogues(receipt))
    return literature_create(bucket, prefix, write_json(root / CATALOGUE_RECEIPT, snapshot))


LITERATURE_ERA = date(2026, 12, 5)


def catalogue_retrieved(record, *, lower, observed_utc=None):
    earliest = datetime.combine(max(lower, LITERATURE_ERA), time_of_day.min, timezone.utc)
    if observed_utc is not None:
        earliest = max(earliest, observed_utc)
    return novelty_store.recorded_utc(record.get("retrieved_utc"), not_before=earliest,
                                      not_after=datetime.now(timezone.utc))


@egress.policy_gate
def kirk2016_pins(record, prefix, spec):
    if not isinstance(record, dict) or record.get("source") != literature.kirk2016_source():
        raise ValueError("Build request Kepler source does not match the immutable snapshot")
    outage = spec.get("villanova_outage")
    approval, _ = kirk_fallback_approval(spec.get("owner_staging_approval"), outage)
    outage_pin = pinned_kirk_outage(outage)
    if record.get("villanova_outage_pin") != outage_pin:
        raise egress.Denied("Staged Kirk receipt must match the committed Villanova outage path and SHA-256")
    if record.get("fallback_approval") != approval or record.get("villanova_outage") != outage:
        raise egress.Denied("Kirk fallback approval and Villanova outage must match the immutable snapshot")
    _, observed = kirk_fallback_approval(record.get("owner_staging_approval"), record["villanova_outage"])
    staged = literature.canonical_date(record["owner_staging_approval"])
    tables = record.get("tables")
    literature.require_keys(tables, KIRK2016_ROWS, "Staged Kirk 2016 tables")
    mirrors, pins = set(), {}
    for role, table in tables.items():
        if not isinstance(table, dict):
            raise ValueError(f"Invalid staged Kirk 2016 {role} receipt")
        mirror = table.get("mirror_host")
        name = kirk2016_filename(role)
        if (mirror not in VIZIER_MIRRORS or not {"generation", "bytes", "sha256"} <= table.keys()
                or (table.get("method"), table.get("url"), table.get("http_status"), table.get("uri"),
                    table.get("rows")) != ("GET", vizier_url(mirror, role), 200, f"{prefix}/{name}", KIRK2016_ROWS[role])
                or type(table["bytes"]) is not int or not 0 < table["bytes"] <= CATALOGUE_LIMIT):
            raise ValueError(f"Invalid staged Kirk 2016 {role} receipt")
        catalogue_retrieved(table, lower=staged, observed_utc=observed)
        mirrors.add(mirror)
        pins[role] = build.InputRef(table["uri"].removeprefix(inputs.BUCKET + "/"), table["generation"],
                               table["bytes"], table["sha256"])
    if len(mirrors) != 1:
        raise ValueError("Kirk 2016 snapshot must come from one mirror")
    return pins


@egress.policy_gate
def require_villanova_receipt_approval(record, spec):
    for approval_date in (spec.get("owner_staging_approval"), record.get("owner_staging_approval")):
        _, approval = catalogue_requests(approval_date, ("kepler",))
        if record.get("export_approval") != approval:
            raise egress.Denied("Staged Villanova export approval does not match the reviewed owner record")


def build_literature(bucket, prefix, root, spec, *, snapshot_pin):
    source = requested_kepler_source(spec, spec["catalogues"])
    villanova_sha256 = egress.check_villanova_export()[0][0] if source == VILLANOVA else None
    if (not isinstance(snapshot_pin, ObjectPin) or snapshot_pin.uri != f"{prefix}/{CATALOGUE_RECEIPT}"
            or snapshot_pin.sha256 is None):
        raise ValueError("A catalogue receipt pin for this run with SHA-256 is required")
    claim = "build_claim.json"
    if any(bucket.store.generation(f"{prefix}/{name}") is not None for name in
           (claim, "literature.parquet", LITERATURE_MANIFEST, "literature_build_receipt.json")):
        raise FileExistsError("Literature build already attempted. Use a fresh literature run ID.")
    snapshot = bucket.read_receipt(snapshot_pin)
    receipt_pin = dict(uri=snapshot_pin.uri, generation=snapshot_pin.generation, sha256=snapshot_pin.sha256)
    if isinstance(snapshot, dict) and snapshot.keys() == set(PRODUCTION_CATALOGUES):
        snapshot = dict(catalogues=snapshot, catalogues_missing=omitted_catalogues(snapshot))
    literature.require_keys(snapshot, {"catalogues", "catalogues_missing"}, "Catalogue receipt")
    receipt, missing = snapshot["catalogues"], snapshot["catalogues_missing"]
    if not isinstance(receipt, dict):
        raise ValueError("Invalid staged catalogue receipt")
    inputs.validate_catalogue_completeness(receipt, missing)
    has_ztf = "ztf" in spec["catalogues"]
    if receipt.keys() != spec["catalogues"].keys() - {"ztf"}:
        raise ValueError("Build request must match the immutable snapshot catalogue selection. Use a fresh run ID to add Kepler.")
    ztf_rows_pin = ztf_manifest_record = ztf_mapping = None
    if has_ztf:
        ztf_spec = spec["catalogues"]["ztf"]
        ztf_run_id, ztf_rows_pin, ztf_manifest_pin = ztf_s4_pins(ztf_spec)
        ztf_mapping = {k: v for k, v in ztf_spec.items() if k not in ("s4_rows", "s4_manifest")}
        literature.validate_catalogue_spec("ztf", ztf_mapping, data_key="layout")
        literature.validate_ztf_layout(ztf_mapping["layout"])
        ztf_manifest_record = verify_ztf_s4_manifest(bucket, ztf_run_id, ztf_rows_pin, ztf_manifest_pin)
    manifest_missing = {k: v for k, v in missing.items() if not (has_ztf and k == "ztf")}
    manifest = dict(version=1, catalogues={}, catalogues_missing=manifest_missing)

    def copy(pin, local_file):
        with bucket.read(pin) as path:
            os.link(path, root / local_file)
        return dict(local_file=local_file, uri=f"{inputs.BUCKET}/{pin.object}",
                    generation=pin.generation, sha256=pin.sha256)

    pins = {}
    kirk_pins = kirk2016_pins(receipt["kepler"], prefix, spec) if source == KIRK2016 else {}
    for name, filename, url, rows, expected_bytes in (
            ("kepler", adapters.VILLANOVA_FILE, KEPLER_EXPORT_URL, adapters.VILLANOVA_ROWS, None),
            ("tess", "tess.csv", TESS_URL, TESS_ROWS, TESS_BYTES)):
        if name not in receipt or (name == "kepler" and kirk_pins):
            continue
        record = receipt[name]
        if name == "kepler" and isinstance(record, dict) and "source" in record:
            raise ValueError("Build request Kepler source does not match the immutable snapshot")
        if (not isinstance(record, dict) or not {"generation", "bytes", "sha256"} <= record.keys()
                or (record.get("method"), record.get("url"), record.get("http_status"),
                    record.get("uri"), record.get("rows")) != ("GET", url, 200, f"{prefix}/{filename}", rows)
                or (expected_bytes is not None and record["bytes"] != expected_bytes)):
            raise ValueError(f"Invalid staged {name} catalogue receipt")
        if name == "kepler":
            if record["sha256"] != villanova_sha256:
                raise ValueError("Staged Kepler Villanova receipt SHA-256 does not match the reviewed pin")
            if (record.get("headers") != list(adapters.VILLANOVA_HEADER)
                    or record.get("format") != adapters.VILLANOVA_FORMAT
                    or type(record["bytes"]) is not int or not 0 < record["bytes"] <= CATALOGUE_LIMIT):
                raise ValueError("Invalid staged kepler catalogue receipt HTML metadata")
            require_villanova_receipt_approval(record, spec)
            literature.validate_villanova_layout(spec["catalogues"][name], spec["catalogues"][name]["layout"])
        lower = literature.canonical_date(record["owner_staging_approval"]) if name == "kepler" else LITERATURE_ERA
        catalogue_retrieved(record, lower=lower)
        pins[name] = build.InputRef(record["uri"].removeprefix(inputs.BUCKET + "/"), record["generation"],
                               record["bytes"], record["sha256"])
    # Claim this build's names before reading inputs. A concurrent or interrupted
    # attempt must not leave outputs that another worker can mix with its own.
    literature_create(bucket, prefix, write_json(root / claim, receipt_pin))
    for name, pin in pins.items():
        mapping = dict(spec["catalogues"][name])
        layout = mapping.pop("layout")
        manifest["catalogues"][name] = dict(mapping, files={"catalog": dict(
            pin=copy(pin, adapters.VILLANOVA_FILE if name == "kepler" else f"{name}.csv"), layout=layout)})
    if kirk_pins:
        manifest["catalogues"]["kepler"] = literature.kirk2016_manifest_entry(
            {role: dict(pin=copy(pin, kirk2016_filename(role))) for role, pin in kirk_pins.items()})
    if ztf_rows_pin is not None:
        ztf_meta = dict(ztf_mapping)
        ztf_layout = ztf_meta.pop("layout")
        manifest["catalogues"]["ztf"] = dict(ztf_meta, files={"s4_rows": dict(
            pin=copy(ztf_rows_pin, adapters.ZTF_S4_FILE), layout=ztf_layout)})
    for role, pin in spec["assets"].items():
        manifest[role] = copy(pin, f"{role}.parquet")
    path = write_json(root / LITERATURE_MANIFEST, manifest)
    out = root / "literature.parquet"
    audit = literature.build(root, path, out, staging=True)
    records = {p.name: literature_create(bucket, prefix, p) for p in (out, path)}
    build_receipt = dict(audit=audit, outputs=records, catalogue_receipt=receipt_pin,
                         rule_comparison=audit["rule_comparison"])
    if ztf_manifest_record is not None:
        build_receipt["ztf_s4_manifest"] = ztf_manifest_record
    return literature_create(bucket, prefix, write_json(root / "literature_build_receipt.json", build_receipt))


def literature_job_template(args):
    # Owner answer research/owner_answer_20261206_literature_staging_go.txt item 2
    # ("wir haben genuegend ip adressen", SHA-256 f60397675620cc3bf377c67a2ffc9c10dcae73a0c056b9cdbbcb858c34894e0f):
    # all literature phases (including build-only) use an ephemeral external IP because
    # cloud/startup.sh runs apt-get and pip install and the project has no Cloud NAT.
    # Build-phase worker code still reads and writes only our bucket (no public HTTP fetches).
    return bootstrap_job_template(LITERATURE_JOB, args.phase, spot=getattr(args, "spot", True))


def catalogue_receipt_ref(args):
    generation, size, digest = (getattr(args, f"catalogue_receipt_{name}", None)
                                for name in ("generation", "bytes", "sha256"))
    if args.phase != "build":
        if any(value is not None for value in (generation, size, digest)):
            raise ValueError("Catalogue receipt arguments are only for a build-only phase")
        return None
    if None in (generation, size, digest) or size > REQUEST_LIMIT:
        raise ValueError("Build-only phases require a bounded catalogue receipt pin")
    uri = f"{literature_prefix(args.run_id)}/{CATALOGUE_RECEIPT}"
    return build.InputRef(uri.removeprefix(inputs.BUCKET + "/"), generation, size, digest)


def literature_job_for(args, pin):
    literature_prefix(args.run_id)
    if not pin.object.startswith(LITERATURE_REQUESTS) or pin.bytes > REQUEST_LIMIT:
        raise ValueError(f"Use a reviewed request under {LITERATURE_REQUESTS} of at most {REQUEST_LIMIT} bytes")
    cmd = shlex.join(("python", "-B", "-m", "cloud.calibration_inputs_job", "literature-worker",
                      "--phase", args.phase, "--run-id", args.run_id, "--request-object", pin.object,
                      "--generation", pin.generation, "--request-bytes", str(pin.bytes),
                      "--request-sha256", pin.sha256, "--owner-approval", args.owner_approval))
    receipt = catalogue_receipt_ref(args)
    if args.phase == "build":
        cmd += " " + shlex.join(("--catalogue-receipt-generation", receipt.generation,
                                   "--catalogue-receipt-bytes", str(receipt.bytes),
                                   "--catalogue-receipt-sha256", receipt.sha256))
    return replace(literature_job_template(args), command=cmd)


def literature_submit(args):
    if getattr(args, "run_class", None) is not None:
        launch.validate_run_class(args.run_class)
    catalogue_receipt_ref(args)
    template = literature_job_template(args)
    duration = launch.duration_seconds(template.max_run)
    vm_disk_cost = launch.estimate_cost(template)
    ipv4_cost = vm_ipv4_cost(template)
    cap = vm_disk_cost + ipv4_cost
    raw = read_approval_request(args.request) if args.request is not None else None
    spec = literature_request(raw, args.phase) if raw is not None else None
    names = requested_catalogues(spec["catalogues"], allow_ztf=args.phase != "snapshot") if spec is not None else PRODUCTION_CATALOGUES
    source = requested_kepler_source(spec or {}, names)
    blocked = {}
    if spec is not None or source is not None:
        try:
            if spec is not None:
                catalogue_requests(spec["owner_staging_approval"], names, kepler_source=source,
                                   villanova_outage=spec.get("villanova_outage"))
            else:
                egress.check_villanova_export()
        except egress.Denied as exc:
            blocked["kepler_snapshot_blocked"] = str(exc)
    transfers = []
    if args.phase in LITERATURE_FETCH_PHASES:
        if source == VILLANOVA and not blocked:
            transfers.append(dict(method="GET", url=KEPLER_EXPORT_URL, format=adapters.VILLANOVA_FORMAT,
                                  export_status="OWNER_APPROVED"))
        elif source == KIRK2016 and not blocked:
            transfers.extend(dict(method="GET", url=vizier_url(mirror, role), mirror_priority=priority,
                                  rows=KIRK2016_ROWS[role])
                             for priority, mirror in enumerate(VIZIER_MIRRORS, 1) for role in KIRK2016_ROWS)
        if "tess" in names:
            transfers.append({"method": "GET", "url": TESS_URL})
    print(json.dumps(dict(mode="dry-run" if args.dry_run else "submit", phase=args.phase,
                          prefix=literature_prefix(args.run_id or "run-id"),
                          catalogues=list(names), catalogues_missing=omitted_catalogues(names), transfers=transfers,
                          kepler_source=source, kepler_source_label=KEPLER_SOURCE_LABELS.get(source),
                          steps=(["Reserve a fresh snapshot and stage the requested whole tables and their receipt"]
                                 if args.phase in LITERATURE_FETCH_PHASES else []) + (
                                     ["Read private generation-pinned inputs and publish literature.parquet and manifest"]
                                     if args.phase != "snapshot" else []),
                          max_bytes_per_catalogue=CATALOGUE_LIMIT, machine=template.machine,
                          zone=template.zone, boot_disk_gb=template.disk_gb, max_minutes=duration // 60,
                          spot=template.spot, external_ip="none" if template.no_external_ip else "ephemeral",
                          pricing=launch.pricing(template),
                          ipv4_eur_per_hour=str(LITERATURE_IPV4_EUR_PER_HOUR) if ipv4_cost else None,
                          estimated_max_vm_disk_eur=launch.cost_ceiling(vm_disk_cost),
                          estimated_max_vm_disk_ipv4_eur=launch.cost_ceiling(cap),
                          excludes=["retained bucket storage", "operations", "data transfer", "taxes"],
                          bucket_writes="create-only (generation-match zero)") | blocked, indent=2), flush=True)
    if args.dry_run:
        if blocked and spec is not None:
            raise egress.Denied(blocked["kepler_snapshot_blocked"])
        return 0
    run_class = launch.validate_run_class(getattr(args, "run_class", None))
    if None in (args.request, args.request_object, args.generation, args.run_id, args.owner_approval, args.max_eur):
        raise ValueError("Literature launch requires a reviewed request, dated approval, fresh run ID and EUR limit")
    if not template.no_external_ip and not template.spot:
        raise ValueError("The literature staging approval for an external IP requires Spot")
    if cap > min(args.max_eur, LITERATURE_MAX_EUR):
        raise ValueError("Literature VM, disk and IPv4 ceiling exceeds the approved EUR budget")
    require_request_approval(spec["owner_staging_approval"], args.owner_approval, label="Literature launch")
    if blocked:
        raise egress.Denied(blocked["kepler_snapshot_blocked"])
    catalogue_requests(spec["owner_staging_approval"], names, kepler_source=source,
                       villanova_outage=spec.get("villanova_outage"))
    pin = build.InputRef(args.request_object, args.generation, len(raw), hashlib.sha256(raw).hexdigest())
    job = literature_job_for(args, pin)
    wait = launch.wait_argv(args)
    return launch.main(["--job", job.name, "--cmd", job.command, "--machine", job.machine, "--zone", job.zone,
                        "--disk-gb", str(job.disk_gb), "--max-run", job.max_run, "--out", job.out,
                        "--max-eur", str(min(args.max_eur, LITERATURE_MAX_EUR)), "--run-class", run_class,
                        *launch.provisioning_argv(job), *wait,
                        *external_ip_argv(job, args.phase)],
                       **({"receipt_prefix": literature_prefix(args.run_id)} if wait else {}))


def literature_worker(args):
    pin = build.InputRef(args.request_object, args.generation, args.request_bytes, args.request_sha256)
    literature_job_for(args, pin)
    prefix = literature_prefix(args.run_id)
    with fetch_routed.private_workspace(prefix="literature-truth-") as area:
        root = Path(area)
        bucket = Bucket(CloudStore(), root)
        with bucket.read(pin) as path:
            spec = literature_request(read_approval_request(path), args.phase)
        require_request_approval(spec["owner_staging_approval"], args.owner_approval, label="Literature worker")
        source = requested_kepler_source(spec, spec["catalogues"])
        catalogue_requests(spec["owner_staging_approval"], spec["catalogues"], kepler_source=source,
                           villanova_outage=spec.get("villanova_outage"))
        if args.phase in LITERATURE_FETCH_PHASES:
            snapshot_names = tuple(name for name in spec["catalogues"] if name != "ztf")
            record = snapshot_literature(bucket, prefix, root, pin, staging_approval=spec["owner_staging_approval"],
                                         catalogues=snapshot_names, kepler_source=source,
                                         villanova_outage=spec.get("villanova_outage"))
            if args.phase == "both":
                receipt = build.InputRef(record["uri"].removeprefix(inputs.BUCKET + "/"), record["generation"],
                                         record["bytes"], record["sha256"])
                with fetch_routed.private_workspace(prefix="builder-", base=root) as work:
                    record = build_literature(bucket, prefix, Path(work), spec, snapshot_pin=bucket.bind(receipt))
        else:
            record = build_literature(bucket, prefix, root, spec, snapshot_pin=bucket.bind(catalogue_receipt_ref(args)))
        print(json.dumps(record, sort_keys=True), flush=True)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="action", required=True)
    preview, remote = modes.add_parser("submit"), modes.add_parser("worker")
    for mode in (preview, remote):
        required = mode is remote
        for flag in ("run-id", "request-object", "generation", "owner-approval"):
            mode.add_argument(f"--{flag}", required=required)
        mode.add_argument("--gcs-write", choices=("gcloud", "inproc"), default="inproc",
                          help="shard piece writes: in-process client (default) or one gcloud process per piece")
        mode.add_argument("--upload-workers", type=int, default=build.UPLOAD_WORKERS,
                          help="concurrent shard piece creates")
    preview.add_argument("--dry-run", action="store_true")
    launch.wait_flag(preview)
    preview.add_argument("--run-class", help=f"explicit run class for live submit: {launch.RUN_CLASS_PROBE} or {launch.RUN_CLASS_RELEASE}")
    preview.add_argument("--request", type=Path)
    preview.add_argument("--local-root", type=Path)
    preview.add_argument("--max-eur", type=launch.parse_budget)
    preview.add_argument("--machine", default=MACHINE, help="machine type with a planning price for the selected mode")
    preview.add_argument("--shards", type=int, default=1)
    preview.add_argument("--allow-over-10", action="store_true", help="use only with separate owner go")
    preview.add_argument("--phase", choices=("worker", "prepare", "shards", "merge", "attach-archives", "meta-handoff"))
    preview.add_argument("--base-run-manifest", type=Path,
                         help="JSON file pinning base run manifest and build_report for --phase attach-archives")
    preview.add_argument("--local-prepare", action="store_true",
                         help="run --phase prepare directly on the cloud box instead of launching a prepare VM")
    preview.add_argument("--retry-missing", action="store_true",
                         help="relaunch only missing shards after the original shard VMs have deleted")
    launch.provisioning_flags(preview)
    preview.add_argument("--shard-deadline")
    preview.add_argument("--prepare-deadline")
    preview.add_argument("--merge-deadline")
    for mode in (preview, remote):
        mode.add_argument("--whole-file-reads", action="store_true",
                          help="force whole-file reads of EpochPhotometry originals (default: row-group reads)")
    remote.add_argument("--request-sha256", required=True)
    remote.add_argument("--request-bytes", type=int, required=True)
    remote.add_argument("--plan-sha256", required=True)
    remote.add_argument("--phase", choices=("worker", "prepare", "shard", "merge", "attach-archives", "meta-handoff"),
                        default="worker")
    remote.add_argument("--base-run-manifest", type=Path)
    for prefix_flag in ("base-manifest", "base-report"):
        remote.add_argument(f"--{prefix_flag}-object")
        remote.add_argument(f"--{prefix_flag}-generation")
        remote.add_argument(f"--{prefix_flag}-bytes", type=int)
        remote.add_argument(f"--{prefix_flag}-sha256")
    remote.add_argument("--shards", type=int, default=1)
    remote.add_argument("--index", type=int)
    remote.add_argument("--fleet-sha256")
    remote.add_argument("--roster-generation")
    remote.add_argument("--roster-sha256")
    remote.add_argument("--roster-bytes", type=int)
    literature_preview = modes.add_parser("literature-submit")
    literature_remote = modes.add_parser("literature-worker")
    for mode in (literature_preview, literature_remote):
        mode.add_argument("--phase", choices=("both", "snapshot", "build"), default="both")
        mode.add_argument("--catalogue-receipt-generation")
        mode.add_argument("--catalogue-receipt-bytes", type=int)
        mode.add_argument("--catalogue-receipt-sha256")
        for flag in ("run-id", "request-object", "generation", "owner-approval"):
            mode.add_argument(f"--{flag}", required=mode is literature_remote)
    literature_preview.add_argument("--dry-run", action="store_true")
    launch.wait_flag(literature_preview)
    literature_preview.add_argument("--run-class", help=f"explicit run class for live submit: {launch.RUN_CLASS_PROBE} or {launch.RUN_CLASS_RELEASE}")
    literature_preview.add_argument("--request", type=Path)
    literature_preview.add_argument("--max-eur", type=launch.parse_budget)
    launch.provisioning_flags(literature_preview)
    literature_remote.add_argument("--request-sha256", required=True)
    literature_remote.add_argument("--request-bytes", type=int, required=True)
    args = parser.parse_args(argv)
    try:
        return {"submit": submit, "worker": worker, "literature-submit": literature_submit,
                "literature-worker": literature_worker}[args.action](args)
    except (OSError, ValueError, csv.Error, subprocess.SubprocessError) as exc:
        parser.exit(2, f"{exc}\n")
