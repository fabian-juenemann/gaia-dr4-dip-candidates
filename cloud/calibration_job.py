"""Preview or submit the owner-gated calibration VM, or run its staged-input worker."""

if __name__ == "__main__":
    from cloud.calibration_job import main

    raise SystemExit(main())

import argparse
from dataclasses import replace
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import sys
from uuid import uuid4

from cat1.calibration import __main__ as calibration
from cat1 import fetch_routed
from cat1.calibration import inputs, ke_inputs, plan
from cat1.fetch_esa_full import CloudStore, IntegrityError, verify_object
from cloud import calibration_inputs_job, launch


ROOT = Path(__file__).resolve().parents[1]
RUNS = f"{inputs.BUCKET}/v1_release/runs/"
# Same calibration worker manifest byte budget as the rebuild preflight.
MANIFEST_LIMIT = 4 * 33_470 * 512 + 64 * 1024
# technical: single uncheckpointed A9 calibration VM defaults to standard (on-demand)
# provisioning so a planned multi-hour run cannot lose all progress to Spot preemption;
# provisioning mode only affects VM lifecycle and cannot change any calibration result.
DEFAULT_SPOT = False
# technical: 360m (6 h) gives planned 4 h A9 runs 50% headroom after startup.sh apt/pip
# bootstrap and launch.job_timeout's 15m save margin (sized with measured per-case unit
# time in research/perf/PERF_REGISTER.tsv); hitting the timeout aborts the VM and cannot
# write or alter any calibration outcome.
DEFAULT_MAX_RUN = "360m"
# technical: EUR 3 planning budget ceiling covers the default e2-standard-8 on-demand
# 360m VM and 80 GB boot disk ceiling (EUR 2.44); exceeding it refuses launch and cannot
# change any calibration result.
DEFAULT_MAX_EUR = "3"
# technical: 8 Spot shards split the planned 4 h A9 run into ~30m shards well under
# launch.MAX_COUNT=14; shard count only partitions execution and cannot change any result.
DEFAULT_SHARDS = 8
# technical: sharded A9 VMs write create-only 500-case checkpoints and resume on preemption,
# so Spot provisioning is safe per rule 22; provisioning mode cannot change any result.
DEFAULT_SHARD_SPOT = True
# technical: 60m per sharded Spot VM or merge VM gives headroom over ~30m shard runtime
# with 500-case checkpoints; hitting the timeout aborts the VM without altering results.
DEFAULT_SHARD_MAX_RUN = "60m"
RUN_LABEL = "calibration-run"


def stage_pinned(store, url, path, *, sha256, size=None, max_bytes=None):
    uri, _, generation = url.partition("#")
    if not inputs.GENERATION.fullmatch(generation) or not isinstance(sha256, str) or not inputs.SHA256.fullmatch(sha256):
        raise IntegrityError(f"Frozen staged calibration input requires a generation and SHA-256: {path.name}")
    try:
        observed = store.observe(uri, generation)
    except FileNotFoundError as exc:
        raise IntegrityError(f"Frozen staged calibration input is unavailable: {path.name}") from exc
    if max_bytes is not None and observed.size > max_bytes:
        raise IntegrityError(f"Frozen staged calibration input exceeds its byte limit: {path.name}")
    pin = replace(observed, uri=uri, generation=generation, sha256=sha256,
                  size=observed.size if size is None else size)
    with fetch_routed.private_workspace(base=path.parent, prefix="calibration-pinned-") as area:
        staged = Path(area) / path.name
        with staged.open("xb") as stream:
            verify_object(pin, observed, read=store.stream, sink=stream)
        staged.rename(path)


def approved_manifest(store, args, frozen, work):
    url = inputs.object_url(args.manifest_object, args.generation)
    path = work / inputs.MANIFEST
    stage_pinned(store, url, path, sha256=frozen.design["input_manifest_sha256"], max_bytes=MANIFEST_LIMIT)
    return ke_inputs.required_records(inputs.manifest(path, frozen, require_complete=True))


def read_asset(store, work, name, record):
    url = inputs.object_url(record["object"], record["generation"])
    stage_pinned(store, url, work / name, sha256=record["sha256"], size=record["bytes"])


def check_literature(store, work, records, *, g_edges):
    read_asset(store, work, "literature.parquet", records["literature.parquet"])
    inputs.verify_complete_literature(work, records, g_edges=g_edges)


class BucketCheckpointStore:
    """Create-only generation-pinned GCS checkpoint store for sharded A9 runs."""

    def __init__(self, store, prefix_url, work):
        if not isinstance(prefix_url, str) or not prefix_url.startswith(RUNS):
            raise ValueError("Checkpoint prefix must be under v1_release/runs/")
        prefix = prefix_url[len(inputs.BUCKET) + 1:].rstrip("/")
        if not inputs.OBJECT_PATH.fullmatch(prefix):
            raise ValueError("Invalid checkpoint prefix")
        self.store = store
        self.prefix = prefix
        self.work = Path(work)

    def _object_path(self, rel_path):
        return f"{self.prefix}/{calibration._check_rel_path(rel_path)}"

    def read_existing(self, rel_path):
        obj_path = self._object_path(rel_path)
        uri = f"{inputs.BUCKET}/{obj_path}"
        gen = self.store.generation(uri)
        if gen is None:
            return None
        observed = self.store.observe(uri, gen)
        with fetch_routed.private_workspace(base=self.work, prefix="cal-ckpt-read-") as area:
            staged = Path(area) / "blob"
            pin = replace(observed, uri=uri, generation=gen)
            with staged.open("xb") as stream:
                verify_object(pin, observed, read=self.store.stream, sink=stream)
            data = staged.read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        return data, dict(object=obj_path, generation=gen, bytes=len(data), sha256=digest)

    def read_pinned(self, obj_path, *, generation, sha256, size):
        if not isinstance(obj_path, str) or not obj_path.startswith(self.prefix + "/") or not inputs.OBJECT_PATH.fullmatch(obj_path):
            raise ValueError(f"Pinned checkpoint path outside prefix: {obj_path!r}")
        url = inputs.object_url(obj_path, generation)
        with fetch_routed.private_workspace(base=self.work, prefix="cal-ckpt-pin-") as area:
            dest = Path(area) / "blob"
            stage_pinned(self.store, url, dest, sha256=sha256, size=size)
            return dest.read_bytes()

    def create_bytes(self, rel_path, data):
        obj_path = self._object_path(rel_path)
        uri = f"{inputs.BUCKET}/{obj_path}"
        expected = dict(md5=hashlib.md5(data).hexdigest(), bytes=len(data))
        with fetch_routed.private_workspace(base=self.work, prefix="cal-ckpt-write-") as area:
            src = Path(area) / "blob"
            src.write_bytes(data)
            if not self.store.create(uri, src, expected):
                raise FileExistsError(uri)
        gen = self.store.generation(uri, expected)
        if gen is None:
            raise IntegrityError(f"Created checkpoint disappeared: {uri}")
        return dict(object=obj_path, generation=gen, bytes=len(data), sha256=hashlib.sha256(data).hexdigest())


def _shard_index_from_args(args):
    raw = getattr(args, "shard_index", None)
    if raw is None:
        env = os.environ.get("SHARD_INDEX")
        if env is None or not env.isdecimal():
            raise ValueError("Sharded worker requires --shard-index or SHARD_INDEX")
        return int(env)
    return raw


def worker(args):
    frozen = plan.read_plan(plan.PLAN_PATH, require_approval=True)
    if frozen.sha256 != args.plan_sha256:
        raise ValueError("VM plan differs from the launcher's approved plan")
    phase = getattr(args, "phase", "worker")
    workers = getattr(args, "workers", 1)
    chunk_size = getattr(args, "chunk_size", calibration.DEFAULT_CHUNK_SIZE)
    base_arg = args.out if getattr(args, "out", None) is not None else Path.cwd()
    with fetch_routed.private_workspace(base_arg, prefix="gaia-calibration-input-") as workdir:
        work = Path(workdir)
        store = CloudStore()
        records = approved_manifest(store, args, frozen, work)
        if sum(record["bytes"] for record in records.values()) >= shutil.disk_usage(work).free:
            raise ValueError("Staged calibration inputs exceed free VM scratch space")
        check_literature(store, work, records, g_edges=frozen.design["g_edges"])
        for name, record in sorted(records.items()):
            if name != "literature.parquet":
                read_asset(store, work, name, record)
        if phase == "shard":
            shards = getattr(args, "shards", None)
            ckpt = BucketCheckpointStore(store, getattr(args, "checkpoint_prefix", None), work)
            return calibration.execute_shard(
                frozen, work, shard_index=_shard_index_from_args(args), shard_count=shards,
                checkpoint_store=ckpt, workers=workers, chunk_size=chunk_size,
            )
        if phase == "merge":
            shards = getattr(args, "shards", None)
            ckpt = BucketCheckpointStore(store, getattr(args, "checkpoint_prefix", None), work)
            return calibration.execute(
                frozen, work, args.out, shard_count=shards, chunk_size=chunk_size,
                checkpoint_store=ckpt, merge_shards=True,
            )
        return calibration.execute(frozen, work, args.out, workers=workers)


def _resolve_defaults(args, phase):
    spot = getattr(args, "spot", None)
    max_run = getattr(args, "max_run", None)
    max_eur = getattr(args, "max_eur", None)
    default_spot = DEFAULT_SHARD_SPOT if phase == "shards" else DEFAULT_SPOT
    default_run = DEFAULT_SHARD_MAX_RUN if phase in ("shards", "merge") else DEFAULT_MAX_RUN
    return (default_spot if spot is None else spot,
            default_run if max_run is None else max_run,
            Decimal(DEFAULT_MAX_EUR) if max_eur is None else max_eur)


def job_for(args, frozen, *, phase=None):
    phase = getattr(args, "phase", "worker") if phase is None else phase
    if not args.out.startswith(RUNS) or not inputs.OBJECT_PATH.fullmatch(args.out[len(inputs.BUCKET) + 1:]):
        raise ValueError("Calibration output must be a literal prefix under v1_release/runs/")
    inputs.object_url(args.manifest_object, args.generation)
    spot, max_run, _ = _resolve_defaults(args, phase)
    workers = getattr(args, "workers", None)
    chunk_size = getattr(args, "chunk_size", calibration.DEFAULT_CHUNK_SIZE)
    base_cmd = [
        "python", "-B", "-m", "cloud.calibration_job", "worker",
        "--manifest-object", args.manifest_object, "--generation", args.generation,
        "--plan-sha256", frozen.sha256,
    ]
    if phase == "shards":
        shards = getattr(args, "shards", DEFAULT_SHARDS)
        if type(shards) is not int or not 1 <= shards <= launch.MAX_COUNT:
            raise ValueError(f"--shards must be between 1 and {launch.MAX_COUNT}")
        launch.shard_prefix(args.out)
        w = calibration.default_workers() if workers is None else workers
        if type(w) is not int or w < 1 or type(chunk_size) is not int or chunk_size < 1:
            raise ValueError("--workers and --chunk-size must be positive integers")
        ckpt = f"{args.out.rstrip('/')}/checkpoints"
        worker_cmd = shlex.join((
            *base_cmd, "--phase", "shard", "--shards", str(shards),
            "--workers", str(w), "--chunk-size", str(chunk_size), "--checkpoint-prefix", ckpt,
        ))
        name = "calibration-shard"
    elif phase == "merge":
        shards = getattr(args, "shards", DEFAULT_SHARDS)
        if type(shards) is not int or not 1 <= shards <= launch.MAX_COUNT:
            raise ValueError(f"--shards must be between 1 and {launch.MAX_COUNT}")
        ckpt = f"{args.out.rstrip('/')}/checkpoints"
        worker_cmd = shlex.join((
            *base_cmd, "--phase", "merge", "--shards", str(shards),
            "--chunk-size", str(chunk_size), "--checkpoint-prefix", ckpt,
        )) + ' --out "$WORK_OUT/calibration"'
        name = "calibration-merge"
    else:
        extra = ["--workers", str(workers)] if workers is not None and workers > 1 else []
        worker_cmd = shlex.join((*base_cmd, *extra)) + ' --out "$WORK_OUT/calibration"'
        name = "calibration"
    # External IP for apt/pip bootstrap in cloud/startup.sh when the project has no Cloud NAT
    # (research/owner_answer_20261206_literature_staging_go.txt item 2, SHA-256
    # f60397675620cc3bf377c67a2ffc9c10dcae73a0c056b9cdbbcb858c34894e0f).
    # The calibration worker itself reads only generation-pinned bucket objects via CloudStore.
    job = launch.Job(name, worker_cmd, args.machine, "europe-west3-a", max_run, args.disk_gb,
                     args.out, spot=spot, no_external_ip=False)
    launch.validate_job(job)
    return job


def _done_shard_indices(ckpt, frozen, *, shards, chunk_size, code_sha, require_all=False):
    done = []
    for i in range(shards):
        existing = ckpt.read_existing(f"shards/s{i:02d}/done.json")
        if existing is None:
            if require_all:
                raise ValueError(f"Missing completion receipt for shard {i}")
            continue
        doc = json.loads(existing[0].decode("utf-8"))
        b = doc.get("binding") if isinstance(doc, dict) else None
        if (not isinstance(doc, dict) or doc.get("version") != 1 or doc.get("status") != "COMPLETE"
                or doc.get("shard_index") != i or not isinstance(b, dict)
                or b.get("plan_sha256") != frozen.sha256
                or b.get("input_manifest_sha256") != frozen.design["input_manifest_sha256"]
                or b.get("code_sha") != code_sha
                or b.get("shard_count") != shards or b.get("chunk_size") != chunk_size):
            raise ValueError(f"Shard {i} completion receipt does not match this calibration run")
        done.append(i)
    return done


def submit(args):
    phase = getattr(args, "phase", "worker")
    frozen = plan.read_plan(plan.PLAN_PATH, require_approval=not args.dry_run)
    _, _, max_eur = _resolve_defaults(args, phase)
    job = job_for(args, frozen, phase=phase)
    shards = getattr(args, "shards", DEFAULT_SHARDS) if phase in ("shards", "merge") else 1
    vm_count = shards if phase == "shards" else 1
    cost = launch.estimate_cost(job) * vm_count
    over_budget = cost > max_eur
    if args.dry_run or (over_budget and not (phase == "shards" and getattr(args, "retry_missing", False))):
        euro = launch.cost_ceiling(cost)
        print(f"Estimated maximum VM and disk cost: EUR {euro}. {launch.price_note(job)}", flush=True)
        if over_budget:
            error = f"Estimated cost exceeds --max-eur {max_eur}"
            if args.dry_run:
                raise ValueError(error)
            print(error, file=sys.stderr)
            return 1
        print(f"Would run {vm_count} VM(s) for at most {launch.duration_seconds(job.max_run)} s; self-delete and deadline DELETE.")
        print(f"Would publish create-only under {job.out}")
        print(f"Owner approval: {frozen.approval or '(pending)'}. No cloud calls made.")
        return 0
    expected = launch.git_output(ROOT, "show", "HEAD:docs/CALIBRATION_PLAN.md")
    if expected != plan.PLAN_PATH.read_bytes():
        raise ValueError("The approved plan must be the same file shipped from HEAD")
    with fetch_routed.private_workspace(prefix="gaia-calibration-preflight-") as workdir:
        work = Path(workdir)
        store = CloudStore()
        records = approved_manifest(store, args, frozen, work)
        check_literature(store, work, records, g_edges=frozen.design["g_edges"])
        if phase == "shards":
            code, files = launch.snapshot(ROOT, False)
            launch.authorize_launch(ROOT, job.out, "RELEASE", shard=True, sha=code)
            startup = launch.git_output(ROOT, "cat-file", "blob", files[launch.STARTUP][1])
            launch.validate_startup(startup)
            if getattr(args, "wait", False):
                launch.validate_wait_startup(startup)
            ckpt = BucketCheckpointStore(store, f"{job.out.rstrip('/')}/checkpoints", work)
            indices = list(range(shards))
            retry = getattr(args, "retry_missing", False)
            if retry:
                done = set(_done_shard_indices(ckpt, frozen, shards=shards, chunk_size=args.chunk_size, code_sha=code))
                indices = [i for i in indices if i not in done]
                if not indices:
                    print("All calibration shards are already complete.", flush=True)
                    return 0
            retry_cost = launch.estimate_cost(job) * len(indices)
            if retry_cost > max_eur:
                print(f"Estimated cost exceeds --max-eur {max_eur}", file=sys.stderr)
                return 1
            executable = launch.gcloud()
            run_label = "cal-a9-" + hashlib.sha256(job.out.encode("utf-8")).hexdigest()[:16]
            suffix = f"-{uuid4().hex[:8]}" if retry else ""
            commands = [
                [*launch.create_command(executable, job, code, f"{run_label}-s{i:02d}{suffix}",
                                        shard=(i, shards), run_class="RELEASE"),
                 f"--labels={RUN_LABEL}={run_label}"]
                for i in indices
            ]
            with launch.staged_submission(ROOT, executable, code, files, startup) as directory:
                if getattr(args, "wait", False):
                    return launch.wait_submission(executable, commands, directory, job.out, job.max_run,
                                                  name_pattern=f"{run_label}-.+")
                calibration_inputs_job.create_phase_instances(executable, job.zone, run_label, commands, directory)
            return 0
        if phase == "merge":
            code, _ = launch.snapshot(ROOT, False)
            ckpt = BucketCheckpointStore(store, f"{job.out.rstrip('/')}/checkpoints", work)
            _done_shard_indices(ckpt, frozen, shards=shards, chunk_size=args.chunk_size, code_sha=code, require_all=True)
    # The shared launcher prints and checks cost before any upload, creates one VM with
    # a deadline, and uses startup.sh for self-delete and create-only uploads.
    return launch.main([
        "--job", job.name, "--cmd", job.command, "--machine", job.machine, "--zone", job.zone,
        "--max-run", job.max_run, "--disk-gb", str(job.disk_gb), "--out", job.out,
        "--max-eur", str(max_eur), "--run-class", "RELEASE",
        *launch.provisioning_argv(job), *launch.wait_argv(args),
        *(["--no-external-ip"] if job.no_external_ip else []),
    ])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("submit", "worker"):
        command = commands.add_parser(action)
        command.add_argument("--manifest-object", required=True, help="bucket-relative release object path")
        command.add_argument("--generation", required=True, help="immutable input manifest object generation")
        if action == "submit":
            command.add_argument("--phase", choices=("worker", "shards", "merge"), default="worker")
            command.add_argument("--out", default=RUNS + "calibration")
            command.add_argument("--shards", type=int, default=DEFAULT_SHARDS)
            command.add_argument("--workers", type=int, default=None)
            command.add_argument("--chunk-size", type=int, default=calibration.DEFAULT_CHUNK_SIZE)
            command.add_argument("--retry-missing", action="store_true")
            command.add_argument("--machine", default="e2-standard-8",
                                 help="machine type with a planning price for the selected mode")
            command.add_argument("--disk-gb", type=int, default=80)
            command.add_argument("--max-run", default=None)
            command.add_argument("--max-eur", type=launch.parse_budget, default=None)
            launch.provisioning_flags(command)
            command.set_defaults(spot=None)
            launch.wait_flag(command)
            command.add_argument("--dry-run", action="store_true")
        else:
            command.add_argument("--phase", choices=("worker", "shard", "merge"), default="worker")
            command.add_argument("--out", type=Path, default=None)
            command.add_argument("--plan-sha256", required=True)
            command.add_argument("--shards", type=int, default=None)
            command.add_argument("--shard-index", type=int, default=None)
            command.add_argument("--workers", type=int, default=1)
            command.add_argument("--chunk-size", type=int, default=calibration.DEFAULT_CHUNK_SIZE)
            command.add_argument("--checkpoint-prefix", default=None)
    args = parser.parse_args(argv)
    # No WORK_OUT refusal here (r657 H1): job_for builds the worker and merge commands with --out "$WORK_OUT/calibration"
    # and cat1/calibration/__main__.py registers that output (publish_output); submit takes a gs:// prefix.
    try:
        if args.action == "submit":
            return submit(args)
        if args.phase != "shard" and args.out is None:
            parser.error("--out is required unless --phase shard")
        summary = worker(args)
        print(f"Wrote {summary['row_count']} calibration rows.")
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    return 0
