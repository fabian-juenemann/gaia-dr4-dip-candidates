"""Launch, run and merge immutable tile shards for the campaign marked-transit replay."""

if __name__ == "__main__":
    from cloud.remark_job import main

    raise SystemExit(main())

import argparse
import base64
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import detector_replay as frozen, fetch_routed, remark
from cloud import launch
from cloud.shards import attempt_prefix, json_bytes
from tools.backup_upload import BUCKET, CREATE_ONLY, gcloud, storage_command, storage_upload_env, upload_stream


ROOT = "v1_release/remark"
FORMAT = 1
TARGET_MD5 = "b446d65094b12eecbbd04a8201050f0b"


def prefix(run):
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,40}", run):
        raise ValueError("Use a lowercase run name with 1 to 41 letters, digits or hyphens")
    return f"{ROOT}/{run}"


class Store(frozen.Archive):
    def __init__(self):
        super().__init__(BUCKET)

    def copy(self, pin, path):
        if path.exists():
            raise FileExistsError(path)
        self.run(pin.name, "cp", f"{self.bucket}/{pin.name}#{pin.generation}", str(path), "--do-not-decompress")

    def put(self, name, path):
        md5 = frozen.digest(path, "md5")
        encoded = base64.b64encode(bytes.fromhex(md5)).decode("ascii")
        command = storage_command(gcloud(), "cp", str(path), f"{BUCKET}/{name}",
                                  CREATE_ONLY, f"--content-md5={encoded}", "--verbosity=error")
        result = subprocess.run(command, env=storage_upload_env(), capture_output=True)
        try:
            pin = self.describe(name)
        except frozen.ObjectMissing:
            if result.returncode:
                raise RuntimeError(f"Create-only upload failed for {name} (exit {result.returncode})") from None
            raise
        # A retry cannot replace bytes. Accept an existing object only with identical contents.
        if pin.size != path.stat().st_size or not pin.md5_hash or frozen.md5_hex(pin.md5_hash) != md5:
            raise ValueError(f"Existing object differs from the create-only payload: {name}")
        return pin

    def get(self, name, path):
        pin = self.describe(name)
        return self.verified_copy(pin, path), pin


def plan_for(root, count, sha, pinned):
    if type(count) is not int or not 1 <= count <= remark.TARGET_COUNT:
        raise ValueError("Shard count must be positive and cannot exceed the number of campaign rows")
    if not isinstance(sha, str) or not remark.CODE_SHA.fullmatch(sha):
        raise ValueError("Expected a Git commit SHA")
    if (pinned.name != remark.TARGET or not pinned.md5_hash
            or frozen.md5_hex(pinned.md5_hash) != TARGET_MD5):
        raise ValueError("Target object does not match the pinned campaign MD5")
    target = frozen.Pin(pinned.name, pinned.generation, pinned.size, pinned.md5_hash, remark.TARGET_SHA)
    return dict(format=FORMAT, root=root, count=count, code_sha=sha, targets=asdict(target),
                bundle=asdict(remark.bundle_pin()), detector_configs=remark.CONFIGS,
                v1_eligibility_hash=remark.V1_ELIGIBILITY)


def get_plan(store, root, work):
    path, pin = store.get(f"{root}/plan.json", work / "plan.json")
    value = frozen.read_json(path)
    if value != plan_for(root, value["count"], value["code_sha"], frozen.Pin(**value["targets"])):
        raise ValueError("Invalid run plan or inconsistent frozen pins")
    return value, pin


def get_targets(store, plan, work):
    return remark.read_targets(store.verified_copy(frozen.Pin(**plan["targets"]), work / "targets.parquet"))


def assigned(targets, index, count):
    if not 0 <= index < count:
        raise ValueError("Shard index out of range")
    groups = defaultdict(list)
    for row in targets:
        groups[row["tile_id"]].append(row)
    return {tile: groups[tile] for tile in sorted(groups)[index::count]}


def shard_paths(root, index):
    return f"{root}/shards/{index:03d}.parquet", f"{root}/shards/{index:03d}.json"


def tile_job(store, targets, markers, sha, work):
    inputs, missing = {}, []
    with fetch_routed.private_workspace(prefix="tile-", base=work) as directory:
        def get(name):
            try:
                pin = store.describe(name)
            except frozen.ObjectMissing:
                missing.append(name)
                raise
            try:
                path = store.verified_copy(pin, Path(directory) / name.rsplit("/", 1)[1])
            except frozen.ObjectMissing as exc:
                raise RuntimeError(f"Cannot copy pinned generation {name}#{pin.generation}") from exc
            inputs[name] = asdict(pin)
            return path

        rows = remark.process_tile(targets, get, markers, sha)
    return rows, dict(objects=inputs, missing=sorted(missing), statuses=statuses(rows))


def statuses(rows):
    return dict(Counter(r["status"] for r in rows))


def validate_rows(rows, targets, sha):
    expected = {remark.identity(t) for t in targets}
    if len(rows) != len(expected) or {remark.identity(r) for r in rows} != expected:
        raise ValueError("Replay rows do not match the intended event coverage")
    for row in rows:
        if row["code_sha"] != sha or row["detector_config_hash"] != remark.CONFIGS.get(row["detector"]):
            raise ValueError("Mixed or incorrect detector or code pin")
        if row["status"] == remark.VERIFIED:
            route = remark.route(row)
            if (row["reason"] is not None or row["mark_basis"] != remark.REPLAYED
                    or route is None or row["detector"] != route[0]):
                raise ValueError("Invalid verified replay row")
            remark.validate_marks(row)
        elif (not row["status"] or not row["reason"] or any(row[k] is not None for k in (
                "mark_basis", "marked_times", "marked_transit_ids", "t_start", "t_end", "t_peak",
                "n_marked_transits"))):
            raise ValueError("Nonverified result contains marks or lacks diagnostics")


def write_rows(path, rows):
    pq.write_table(pa.Table.from_pylist(sorted(rows, key=remark.identity), schema=remark.SCHEMA),
                   path, compression="zstd")


def worker(store, root, index, work, sha):
    plan, plan_pin = get_plan(store, root, work)
    if sha != plan["code_sha"]:
        raise ValueError("VM code SHA differs from the immutable run plan")
    groups = assigned(get_targets(store, plan, work), index, plan["count"])
    frozen.verify_vendor(frozen.LEGACY)
    with frozen.legacy_runtime(work, 1), frozen.guard_legacy_readers():
        markers = remark.Markers.load(store, work / "bundle.pkl")
        def run_tile(tile):
            return tile_job(store, groups[tile], markers, sha, work)

        rows, tiles = [], {}
        with ThreadPoolExecutor(max_workers=2) as pool:
            for tile, (records, receipt) in zip(groups, pool.map(run_tile, groups), strict=True):
                rows.extend(records)
                tiles[tile] = receipt
                print(f"Tile {tile}: {receipt['statuses']}", flush=True)
    return publish_shard(store, root, index, plan, plan_pin, groups, rows, tiles, work)


def publish_shard(store, root, index, plan, plan_pin, groups, rows, tiles, work):
    _, receipt_name = shard_paths(root, index)
    attempt = uuid4().hex
    data_name = f"{attempt_prefix(f'{root}/shards/{index:03d}', attempt)}/shard.parquet"
    data = work / "shard.parquet"
    write_rows(data, rows)
    validate_rows(pq.read_table(data).to_pylist(), [t for group in groups.values() for t in group],
                  plan["code_sha"])
    pin = store.put(data_name, data)
    receipt = dict(format=FORMAT, plan=asdict(plan_pin), index=index, code_sha=plan["code_sha"], attempt=attempt,
                   data=asdict(pin), sha256=frozen.digest(data, "sha256"), statuses=statuses(rows), tiles=tiles)
    path = work / "receipt.json"
    path.write_bytes(json_bytes(receipt))
    store.put(receipt_name, path)
    return receipt["statuses"]


def verify_tiles(groups, records, receipts):
    if receipts.keys() != groups.keys():
        raise ValueError("Tile receipts do not cover the expected shard assignment")
    by_tile = defaultdict(list)
    for row in records:
        by_tile[row["tile_id"]].append(row)
    for tile, receipt in receipts.items():
        if receipt["statuses"] != statuses(by_tile[tile]):
            raise ValueError(f"Tile {tile} status counts disagree with its receipt")
        with_md5 = set()
        for name, value in receipt["objects"].items():
            pin = frozen.Pin(**value)
            if pin.name != name:
                raise ValueError(f"Tile {tile} has an invalid input receipt")
            if pin.md5_hash:
                frozen.md5_hex(pin.md5_hash)
                with_md5.add(name)
        for row in by_tile[tile]:
            if row["status"] == remark.VERIFIED:
                version = row["detector"]
                parent = remark.V1 if version == "v1" else remark.V21
                required = {f"{parent}/{tile}/detections_{version}.json",
                            f"{remark.V1}/{tile}/clean_lightcurves.parquet"}
                if not required <= with_md5:
                    raise ValueError(f"Tile {tile} verified replay is missing its input pins")


def merge(store, root, work):
    plan, plan_pin = get_plan(store, root, work)
    targets = get_targets(store, plan, work)
    rows, proofs = [], []
    for i in range(plan["count"]):
        data_name, receipt_name = shard_paths(root, i)
        receipt_path, pin = store.get(receipt_name, work / f"{i}.json")
        receipt = frozen.read_json(receipt_path)
        if "attempt" in receipt:
            data_name = f"{attempt_prefix(f'{root}/shards/{i:03d}', receipt['attempt'])}/shard.parquet"
        if (receipt["format"] != FORMAT or receipt["index"] != i or receipt["plan"] != asdict(plan_pin)
                or receipt["code_sha"] != plan["code_sha"] or receipt["data"]["name"] != data_name):
            raise ValueError(f"Unexpected shard receipt: {i}")
        data_pin = frozen.Pin(**(receipt["data"] | {"sha256": receipt["sha256"]}))
        path = store.verified_copy(data_pin, work / f"{i}.parquet")
        table = pq.read_table(path)
        if not table.schema.equals(remark.SCHEMA, check_metadata=True):
            raise ValueError(f"Unexpected replay schema in shard {i}")
        records = table.to_pylist()
        groups = assigned(targets, i, plan["count"])
        validate_rows(records, [t for group in groups.values() for t in group], plan["code_sha"])
        verify_tiles(groups, records, receipt["tiles"])
        if statuses(records) != receipt["statuses"]:
            raise ValueError(f"Shard {i} status counts differ from its receipt")
        rows.extend(records)
        proofs.append(asdict(pin))
    validate_rows(rows, targets, plan["code_sha"])
    data = work / "marks.parquet"
    write_rows(data, rows)
    pin = store.put(f"{root}/marks.parquet", data)
    manifest = dict(format=FORMAT, run_plan=plan, plan=asdict(plan_pin), shards=proofs,
                    events=len(rows), statuses=statuses(rows), data=asdict(pin),
                    sha256=frozen.digest(data, "sha256"))
    path = work / "manifest.json"
    path.write_bytes(json_bytes(manifest))
    store.put(f"{root}/manifest.json", path)
    return manifest


def commands(args, sha, executable):
    root = prefix(args.run)
    run_class = launch.validate_run_class(args.run_class)
    indices = range(args.count) if args.index is None else (args.index,)
    if not 1 <= args.count <= remark.TARGET_COUNT or any(not 0 <= i < args.count for i in indices):
        raise ValueError("Invalid shard count or index")
    out = f"{BUCKET}/{root}"
    launch.validate_output_prefix(out, run_class)
    code = f"{out}/code/{sha}.tar.gz"
    jobs = []
    for i in indices:
        name = f"remark-{args.run}-{i:03d}"
        cmd = shlex.join(["python", "-B", "-m", "cloud.remark_job", "worker", "--run", args.run,
                          "--index", str(i)])
        job = launch.Job(name, cmd, args.machine, args.zone, args.max_run, args.disk_gb, out,
                         spot=getattr(args, "spot", True))
        jobs.append((job, launch.create_command(executable, job, sha, name, code=code,
                                                detector_runtime=True, run_class=run_class) + ["--async"]))
    estimate = sum(launch.estimate_cost(j) for j, _ in jobs)
    if estimate > args.max_eur:
        ceiling = launch.cost_ceiling(estimate)
        raise ValueError(f"Estimated VM and disk ceiling EUR {ceiling} exceeds --max-eur {args.max_eur}. "
                         f"{launch.price_note(jobs[0][0])}")
    return root, code, estimate, [cmd for _, cmd in jobs]


def submit(args, work):
    repo = Path(__file__).resolve().parents[1]
    run_class = launch.validate_run_class(args.run_class)
    out = f"{BUCKET}/{prefix(args.run)}"
    launch.validate_output_prefix(out, run_class)
    sha, files = launch.snapshot(repo, allow_dirty=args.dry_run and run_class != launch.RUN_CLASS_RELEASE)
    launch.authorize_launch(repo, out, run_class, sha=sha)
    if not {"requirements-detector.txt", "cat1/remark.py", "cloud/remark_job.py"} <= files.keys():
        raise ValueError("Commit the replay job and detector runtime before launching")
    startup = launch.git_output(repo, "cat-file", "blob", files[launch.STARTUP][1])
    if not startup.startswith(b"#!/bin/bash\n") or b"\r" in startup:
        raise ValueError("The committed startup script must use LF")
    executable = ("gcloud.cmd" if os.name == "nt" else "gcloud") if args.dry_run else gcloud()
    root, code, estimate, jobs = commands(args, sha, executable)
    job = launch.Job("remark", "", args.machine, args.zone, args.max_run, args.disk_gb, f"{BUCKET}/{root}",
                     spot=args.spot)
    ceiling = launch.cost_ceiling(estimate)
    print(f"Estimated maximum VM and disk cost: EUR {ceiling} ({len(jobs)} VMs). {launch.price_note(job)}",
          flush=True)
    if args.dry_run:
        for job in jobs:
            print(job)
        return 0
    wait = getattr(args, "wait", False)
    if wait:
        launch.validate_wait_startup(startup)
    store = Store()
    if args.index is None:
        pinned = store.describe(remark.TARGET)
        plan = plan_for(root, args.count, sha, pinned)
        path = work / "new-plan.json"
        path.write_bytes(json_bytes(plan))
        store.put(f"{root}/plan.json", path)
    else:
        plan, _ = get_plan(store, root, work)
        if plan["count"] != args.count or plan["code_sha"] != sha:
            raise ValueError("Retry must use the original shard count and code SHA")
        try:
            store.describe(shard_paths(root, args.index)[1])
        except frozen.ObjectMissing:
            pass
        else:
            raise ValueError(f"Shard {args.index} already has a completion receipt")
    if not launch.code_present(executable, code):
        upload_stream(executable, code, lambda sink: launch.write_code_archive(sink, repo, files, commit=sha))
    staged = work / launch.STARTUP
    staged.parent.mkdir()
    staged.write_bytes(startup)
    if wait:
        return launch.wait_submission(executable, jobs, work, f"{BUCKET}/{root}", args.max_run,
                                      name_pattern=rf"remark-{re.escape(args.run)}-[0-9]{{3,5}}")
    for job in jobs:
        subprocess.run(job, cwd=work, check=True)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("launch", "worker", "merge"):
        cmd = sub.add_parser(action)
        cmd.add_argument("--run", required=True)
        if action in ("launch", "worker"):
            cmd.add_argument("--index", type=int, required=action == "worker")
        if action == "launch":
            cmd.add_argument("--count", type=int, required=True)
            cmd.add_argument("--machine", choices=("e2-standard-4", "e2-standard-8"), default="e2-standard-4")
            cmd.add_argument("--zone", default="europe-west3-a")
            cmd.add_argument("--max-run", default="45m")
            cmd.add_argument("--disk-gb", type=int, default=30)
            cmd.add_argument("--max-eur", type=launch.parse_budget, required=True)
            launch.provisioning_flags(cmd)
            launch.wait_flag(cmd)
            launch.run_class_flag(cmd)
            cmd.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    try:
        root = prefix(args.run)
        with fetch_routed.private_workspace(prefix="remark-") as work:
            if args.action == "launch":
                return submit(args, Path(work))
            elif args.action == "worker":
                print(worker(Store(), root, args.index, Path(work), os.environ["WORK_CODE_SHA"]))
            else:
                print(json.dumps(merge(Store(), root, Path(work))["statuses"], sort_keys=True))
    except (OSError, ValueError, RuntimeError, KeyError, subprocess.SubprocessError) as exc:
        parser.exit(2, f"remark job: {exc}\n")
