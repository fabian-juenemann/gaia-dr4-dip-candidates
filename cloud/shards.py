"""Immutable per-item checkpoints and manifest-verified shard assembly."""

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
from zipfile import ZipFile, ZipInfo

from cat1 import AcquisitionProgress
from cloud.launch import MAX_COUNT, shard_prefix
from cloud.seed_run import missing_part
from tools.backup_upload import CREATE_ONLY, gcloud, storage_command, storage_upload_env


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def json_bytes(record):
    return (json.dumps(record, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()


def read_json(path):
    return json.loads(path.read_bytes())


def attempt_prefix(root, attempt):
    """Resolve a shard payload prefix from its completion receipt."""
    if not isinstance(attempt, str) or not re.fullmatch(r"[a-f0-9]{32}", attempt):
        raise ValueError("Invalid shard attempt ID")
    return f"{root}/attempts/{attempt}"


class Store:
    def __init__(self, run):
        self.root = f"{shard_prefix(run)}/out/shards"
        self.executable = gcloud()

    def get(self, name, path):
        url = f"{self.root}/{name}"
        command = storage_command(self.executable, "cp", "--verbosity=error", "--do-not-decompress",
                                  url, path.as_posix())
        result = subprocess.run(command, capture_output=True, encoding="utf-8")
        if result.returncode == 0:
            return True
        if missing_part(result.stderr, url):
            return False
        raise ValueError(f"could not download {url}: {result.stderr.strip()}")

    def put(self, name, path, *, capture_output=False):
        command = storage_command(self.executable, "cp", path.as_posix(), f"{self.root}/{name}", CREATE_ONLY)
        if capture_output:
            subprocess.run(command, check=True, env=storage_upload_env(),
                           capture_output=True, encoding="utf-8", errors="replace")
        else:
            subprocess.run(command, check=True, env=storage_upload_env())


def check_count(count):
    if not 1 <= count <= MAX_COUNT:
        raise ValueError(f"SHARD_COUNT must be between 1 and {MAX_COUNT}")


def partition(items, index, count):
    check_count(count)
    if not 0 <= index < count:
        raise ValueError("SHARD_INDEX is outside SHARD_COUNT")
    return items[index::count]


def request_cap(count):
    check_count(count)
    return max(1, 4 // count)


@dataclass(frozen=True)
class Plan:
    step: str
    inputs: dict
    items: list
    count: int
    code_sha: str

    def __post_init__(self):
        if self.step not in ("training_set", "legacy_items"):
            raise ValueError("Unknown checkpoint step")
        check_count(self.count)
        if self.items != sorted(set(self.items)) or any(
                not re.fullmatch(r"[a-zA-Z0-9_-]+", str(item)) for item in self.items):
            raise ValueError("the shard plan needs unique, sorted item IDs")

    def folder(self, index):
        partition(self.items, index, self.count)
        return f"{self.step}/{index}-of-{self.count}"

    def header(self, index):
        return dict(version=1, step=self.step, index=index, count=self.count, code_sha=self.code_sha,
                    inputs_sha256=self.inputs)

    def selected(self, index):
        return partition(self.items, index, self.count)

    def manifest(self, index, records):
        failures = [dict(item=item, reason=reason) for item, _, reasons in records for reason in reasons]
        return dict(self.header(index), complete=True, items=self.selected(index),
                    counts=dict(items=len(records), failed_items=sum(bool(r[2]) for r in records)),
                    failures=failures, checkpoints=[dict(item=item, sha256=digest) for item, digest, _ in records])


def pack(path, stage, header, names):
    from tools.backup_manifest import check_output_members

    check_output_members(stage, names)
    # One object is the atomic checkpoint. There are no partially uploaded packet members to repair.
    with ZipFile(path, "w") as archive:
        archive.writestr("checkpoint.json", json_bytes(dict(
            header, files={name: sha(stage / name) for name in names})))
        for name in names:
            with (stage / name).open("rb") as source, archive.open(ZipInfo(name), "w", force_zip64=True) as sink:
                shutil.copyfileobj(source, sink)


def unpack(path, stage, header, names):
    # Extract only the expected exact names. Never interpret paths supplied by the ZIP.
    with ZipFile(path) as archive:
        if sorted(archive.namelist()) != sorted(["checkpoint.json", *names]):
            raise ValueError("unexpected checkpoint contents")
        record = json.loads(archive.read("checkpoint.json"))
        if (not isinstance(record, dict) or set(record) != {*header, "files"}
                or json_bytes({k: record[k] for k in header}) != json_bytes(header)):
            raise ValueError("checkpoint belongs to different inputs, code, shard or item")
        for name in names:
            target = stage / name
            with archive.open(name) as source, target.open("xb") as sink:
                shutil.copyfileobj(source, sink)
        if record["files"] != {name: sha(stage / name) for name in names}:
            raise ValueError("checkpoint file SHA-256 mismatch")


def get_manifest(store, plan, index, destination, *, required):
    name = f"{plan.folder(index)}/manifest.json"
    if not store.get(name, destination):
        if required:
            raise ValueError(f"missing or incomplete shard {plan.folder(index)} (no manifest)")
        return None
    record = read_json(destination)
    if (not isinstance(record, dict) or record.get("complete") is not True
            or json_bytes({k: record.get(k) for k in plan.header(index)}) != json_bytes(plan.header(index))
            or json_bytes(record.get("items")) != json_bytes(plan.selected(index))):
        raise ValueError(f"invalid or incomplete shard {plan.folder(index)} (manifest does not match the plan)")
    return record


def checkpoints(store, plan, index, root, names, verify, *, produce=None, consume=None, manifest=None,
                acquisition_key=None):
    from cat1 import fetch_routed

    folder = plan.folder(index)
    records = []
    selected = plan.selected(index)
    order = sorted(selected, key=acquisition_key) if acquisition_key is not None else selected
    with AcquisitionProgress(f"{plan.step}/checkpoints", len(order)) as progress:
        for item in order:
            with fetch_routed.private_workspace(prefix="checkpoint-", base=root) as scratch:
                stage = Path(scratch)
                path = stage / "part.zip"
                name = f"{folder}/items/{item}.zip"
                header = dict(plan.header(index), item=item)
                found = store.get(name, path)
                if found:
                    unpack(path, stage, header, names)
                elif manifest is not None or produce is None:
                    raise ValueError(f"incomplete shard {folder}: missing checkpoint for {item}")
                else:
                    try:
                        produce(item, stage)
                    except Exception:
                        try:
                            print(f"{folder}: acquisition failed; no checkpoint published "
                                  f"(item {progress.done + 1}/{len(order)})", flush=True)
                        except (OSError, ValueError):
                            pass  # Preserve the acquisition error if logging fails.
                        raise
                    pack(path, stage, header, names)
                reasons = verify(item, stage)
                if not found:
                    store.put(name, path)
                if consume is not None:
                    consume(item, stage)
                records.append((item, sha(path), reasons))
            progress.complete(failed=bool(reasons))
    # Acquisition can group live work by backend, but the manifest always follows the sorted plan.
    expected = plan.manifest(index, sorted(records) if acquisition_key is not None else records)
    if manifest is not None and json_bytes(manifest) != json_bytes(expected):
        raise ValueError(f"invalid shard {folder}: manifest counts, failures or checkpoint hashes differ")
    return expected


def build(store, plan, index, root, names, verify, produce, *, consume=None, acquisition_key=None):
    from cat1 import fetch_routed

    with fetch_routed.private_workspace(root, prefix="shard-") as scratch:
        stage = Path(scratch)
        path = stage / "manifest.json"
        previous = get_manifest(store, plan, index, path, required=False)
        result = checkpoints(store, plan, index, stage, names, verify,
                             produce=produce, consume=consume, manifest=previous,
                             acquisition_key=acquisition_key if previous is None else None)
        if previous is None:
            path.write_bytes(json_bytes(result))
            store.put(f"{plan.folder(index)}/manifest.json", path)
        else:
            print(f"{plan.folder(index)}: complete, skipped acquisition", flush=True)
        return result


def merge(store, plan, root, names, verify, consume):
    from cat1 import fetch_routed

    with fetch_routed.private_workspace(root, prefix="merge-shards-") as scratch:
        stage = Path(scratch)
        manifests = [get_manifest(store, plan, i, stage / f"{i}.json", required=True) for i in range(plan.count)]
        # Exact slice equality above implies the union is the full plan with no duplicates.
        return [checkpoints(store, plan, i, stage, names, verify, consume=consume, manifest=manifest)
                for i, manifest in enumerate(manifests)]
