"""Shard/merge wrapper for the ZTF eclipse-width truth run (plan task ZTFWRUN, research/ztfshard1_report.md).

The reviewed tool ``tools/ztf_eclipse_truth.py`` is called UNCHANGED as a subprocess. This module adds only:

- ``plan`` (offline, deterministic): EA (10,17] S4 subset, staged HATS cells from the two selection manifests,
  boundary groups (cells joined by any star whose match circle touches more than one staged cell), groups balanced
  over K shards by bytes. Writes ``ztf_truth_plan.json`` and ``ztf_s4_ea_10_17.parquet`` to a local directory.
- ``shard``: for its SHARD_INDEX, per group copies the partitions at a fixed generation, verifies size and MD5
  against the manifest, runs the tool, uploads the group Parquet and then ``done.json`` create-only as the
  checkpoint. A relaunch skips every group with ``done.json``.
- ``merge``: checks every group checkpoint, concatenates the kept rows, fails closed on a missing group or a
  duplicate source_id, recomputes the audit, writes ``ztf_width_truth.parquet`` plus a receipt with every input
  object (generation, bytes, SHA-256), and copies the Parquet create-only to the A8p ``ztf_truth`` prefix.
"""

from __future__ import annotations

if __name__ == "__main__":
    from cloud.ztf_truth_job import main

    raise SystemExit(main())

import argparse
from collections import Counter
from datetime import datetime, timezone
from functools import cached_property
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from cat1.calibration.literature_truth import ZTF_WIDTH_G_BINS
from cat1.fetch_routed import private_workspace
from cat1.healpix_cone import cone_pixels
from cat1.calibration.scope import CALIBRATION_G_EDGES, g_bin
from tools.backup_manifest import OutputMembers, staged_output
from tools.backup_upload import BUCKET, CREATE_ONLY, gcloud, release_prefix, storage_command, storage_upload_env
from tools.probes.zwp.partitions import map_positions_to_primary_cells
from tools.run_class import RELEASE_RUNS_PREFIX

REPO = Path(__file__).resolve().parents[1]
TOOL = REPO / "tools" / "ztf_eclipse_truth.py"
PLAN_KIND = "ztf_truth_shard_plan"
SUBSET_NAME = "ztf_s4_ea_10_17.parquet"
PLAN_NAME = "ztf_truth_plan.json"
OUT_NAME = "ztf_width_truth.parquet"
RECEIPT_NAME = "ztf_width_truth_receipt.json"
RECEIPT_KEY = b"ztf_truth_shard_receipt"
# Merge output contract: under the cloud runner (WORK_OUT) both files are staged and registered, so the run output
# boundary (tools/backup_manifest.py check_run_output) accepts and uploads them (job ztfmrgchk).
MERGE_OUTPUTS = OutputMembers(required=(OUT_NAME, RECEIPT_NAME))
# The A8p ztf_truth pin must start with v1_release/archival/ztf/ (tools/build_calibration_inputs.py ROLE_PREFIX).
PROMOTE_PREFIX = f"{BUCKET}/v1_release/archival/ztf/dr24/width_truth/"
# ZTFWRUN staged input contract, research/ztfshard1_report.md, "3. Launch", both --manifest lines:
# "selection_manifest_1500_ea_386_parts.json" and "selection_manifest_g10_15_933_parts_596_new.json".
EXPECTED_MANIFEST_URIS = tuple(f"{BUCKET}/v1_release/archival/ztf/dr24/lc_hats/manifests/{name}" for name in (
    "selection_manifest_1500_ea_386_parts.json",
    "selection_manifest_g10_15_933_parts_596_new.json",
))
# Reasons the tool decides from the S4 row alone, before any light-curve match (tools/ztf_eclipse_truth.py:806-822
# and the duplicate rule): identical in every group run, so the merge takes them once.
INPUT_ONLY_REASONS = frozenset({
    "not_ea_type", "outside_target_g_bins", "bright_ztf_rmag_below_reliable_limit", "invalid_ephemeris",
    "duplicate_source_id",
})
NO_MATCH = "no_ztf_lightcurve_match"
# technical: 2 GiB free-disk reserve on top of a group's bytes for the tool output and venv temp files; a shortfall
# stops the job with an error before any copy and cannot change a result.
DISK_RESERVE_BYTES = 2 * 1024 ** 3
HASH_CHUNK = 8 * 1024 ** 2


class JobError(RuntimeError):
    pass


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def file_digests(path: Path) -> tuple[str, str, int]:
    """Return (md5 hex, sha256 hex, bytes) in one pass."""
    md5, sha, size = hashlib.md5(), hashlib.sha256(), 0
    with path.open("rb") as stream:
        while chunk := stream.read(HASH_CHUNK):
            md5.update(chunk)
            sha.update(chunk)
            size += len(chunk)
    return md5.hexdigest(), sha.hexdigest(), size


def json_bytes(record) -> bytes:
    return (json.dumps(record, sort_keys=True, indent=1, allow_nan=False) + "\n").encode("utf-8")


def code_sha256(path: Path) -> str:
    return _sha256_bytes(path.read_bytes())


# ---------------------------------------------------------------------------------------------------- storage


def validate_uri(uri: str, *, prefix: str | None = None) -> str:
    # AGENTS.md, "Cloud first (short form)": "New data goes under `v1_release/`."
    try:
        uri = release_prefix(uri)
    except ValueError as exc:
        raise JobError(f"expected a GCS URI under {BUCKET}/v1_release/: {uri!r}") from exc
    if prefix is not None and not uri.startswith(prefix):
        raise JobError(f"GCS URI must start with {prefix}: {uri!r}")
    return uri


def validate_object_uri(uri: str) -> str:
    # Keep the release route and literal-name grammar of release_prefix, plus the '=' in staged HATS keys
    # (tools/ztf_stage/manifest.py, build_selection_manifest). Unlike a prefix, an object cannot end in '/'.
    root = f"{BUCKET}/v1_release/"
    name = uri.removeprefix(root)
    if (name == uri or not re.fullmatch(r"[a-zA-Z0-9_./=-]+", name)
            or any(part in ("", ".", "..") for part in name.split("/"))):
        raise JobError(f"expected a GCS URI under {root} with a literal object name: {uri!r}")
    return uri


class GcsStore:
    """gcloud CLI access with generation pins and create-only writes."""

    @cached_property
    def exe(self):
        return gcloud()

    def _run(self, *args, env=None):
        return subprocess.run(storage_command(self.exe, *args), capture_output=True, encoding="utf-8", env=env)

    def describe(self, uri: str) -> dict | None:
        uri = validate_object_uri(uri)
        result = self._run("objects", "describe", uri, "--format=json")
        if result.returncode == 0:
            record = json.loads(result.stdout)
            return {"generation": int(record["generation"]), "size": int(record["size"])}
        if re.search(r"\b404\b|matched no objects|No URLs matched|not found", result.stderr, re.IGNORECASE):
            return None
        raise JobError(f"could not describe {uri}: {result.stderr.strip()}")

    def download(self, uri: str, generation: int, dest: Path) -> None:
        uri = validate_object_uri(uri)
        result = self._run("cp", "--verbosity=error", f"{uri}#{generation}", dest.as_posix())
        if result.returncode != 0:
            raise JobError(f"could not download {uri}#{generation}: {result.stderr.strip()}")

    def create(self, path: Path, uri: str) -> int | None:
        """Upload create-only; return the new generation, or None when the object already exists."""
        uri = validate_object_uri(uri)
        result = self._run("cp", "--verbosity=error", path.as_posix(), uri, CREATE_ONLY, env=storage_upload_env())
        if result.returncode != 0:
            if self.describe(uri) is not None:
                return None
            raise JobError(f"could not upload {uri}: {result.stderr.strip()}")
        found = self.describe(uri)
        if found is None:
            raise JobError(f"uploaded object vanished: {uri}")
        return found["generation"]

    def list(self, uri: str) -> list[dict]:
        """List metadata for a literal release URI, without accepting a glob."""
        uri = validate_object_uri(uri)
        result = self._run("ls", "--json", uri)
        if result.returncode != 0:
            raise JobError(f"could not list {uri}: {result.stderr.strip()}")
        return json.loads(result.stdout)

    def read(self, uri: str, workdir: Path) -> tuple[bytes, int] | None:
        found = self.describe(uri)
        if found is None:
            return None
        with private_workspace(prefix="ztftruth-read-", base=workdir) as scratch:
            path = Path(scratch) / "object"
            self.download(uri, found["generation"], path)
            return path.read_bytes(), found["generation"]


def split_pin(value: str) -> tuple[str, int]:
    uri, sep, generation = value.rpartition("#")
    if not sep or not generation.isdigit():
        raise argparse.ArgumentTypeError(f"expected gs://...#<generation>, got {value!r}")
    return uri, int(generation)


# ---------------------------------------------------------------------------------------------------- plan


def require_manifest_set(uris) -> None:
    if sorted(uris) != list(EXPECTED_MANIFEST_URIS):
        raise JobError("expected the complete ZTF manifest set, exactly once per staged URI")


def manifest_set_sha256(pins: list[dict]) -> str:
    """Hash the manifest URI, generation, byte count and content digest pins in URI order."""
    return _sha256_bytes(json_bytes(sorted(pins, key=lambda pin: pin["uri"])))


def ea_subset(s4_rows: Path) -> pa.Table:
    """Keep S4 rows with ztf_type EA and Gaia G in a ZTF width bin (10, 17], in file order."""
    table = pq.read_table(s4_rows)
    keep = []
    for typ, g in zip(table.column("ztf_type").to_pylist(), table.column("gaia_g_mag").to_pylist(), strict=True):
        ok = typ == "EA" and g is not None and np.isfinite(g) and g_bin(CALIBRATION_G_EDGES, float(g)) in ZTF_WIDTH_G_BINS
        keep.append(ok)
    return table.filter(pa.array(keep, type=pa.bool_()))


def staged_partitions(manifests: list[dict]) -> dict[tuple[int, int], dict]:
    """Union of manifest partitions keyed by (order, pixel); shared entries must agree."""
    cells: dict[tuple[int, int], dict] = {}
    for manifest in manifests:
        for part in manifest["partitions"]:
            cell = (int(part["order"]), int(part["pixel"]))
            entry = {"object": part["gcs_object"], "bytes": int(part["bytes"]), "md5": part["md5"]}
            if not re.fullmatch(r"[0-9a-f]{32}", entry["md5"]) or entry["bytes"] <= 0:
                raise JobError(f"invalid manifest entry for cell {cell}")
            if cells.setdefault(cell, entry) != entry:
                raise JobError(f"manifests disagree on cell {cell}")
    return cells


def touched_cells(ra: np.ndarray, dec: np.ndarray, cells: set[tuple[int, int]], radius_arcsec: float) -> list[list]:
    """Staged cells each star's match circle touches (inclusive cone search, cat1.healpix_cone)."""
    orders = sorted({o for o, _ in cells})
    out = []
    for r, d in zip(ra, dec, strict=True):
        hit = {(o, int(p)) for o in orders for p in cone_pixels(float(r), float(d), radius_arcsec, o)
               if (o, int(p)) in cells}
        out.append(sorted(hit))
    return out


def boundary_groups(cells: list[tuple[int, int]], star_cells: list[list]) -> list[list[tuple[int, int]]]:
    """Connected components of cells joined by stars touching several cells; sorted, deterministic."""
    parent = {c: c for c in cells}

    def find(c):
        while parent[c] != c:
            parent[c] = parent[parent[c]]
            c = parent[c]
        return c

    for touched in star_cells:
        for other in touched[1:]:
            a, b = find(touched[0]), find(other)
            if a != b:
                parent[max(a, b)] = min(a, b)
    comps: dict[tuple[int, int], list] = {}
    for c in sorted(cells):
        comps.setdefault(find(c), []).append(c)
    return sorted(comps.values())


def balance(group_bytes: list[int], shard_count: int) -> list[int]:
    """Greedy largest-first assignment to the lightest shard (ties: lower index). Returns shard per group."""
    load = [0] * shard_count
    shard_of = [0] * len(group_bytes)
    for gi in sorted(range(len(group_bytes)), key=lambda i: (-group_bytes[i], i)):
        target = min(range(shard_count), key=lambda s: (load[s], s))
        shard_of[gi] = target
        load[target] += group_bytes[gi]
    return shard_of


def build_plan(s4_rows: Path, s4_rows_pin: tuple[str, int], manifest_paths: list[tuple[Path, tuple[str, int]]],
               subset_uri: str, shard_count: int, out_dir: Path) -> dict:
    from tools.ztf_eclipse_truth import MATCH_RADIUS_ARCSEC

    if shard_count < 1:
        raise JobError("shard count must be positive")
    subset_uri = validate_uri(subset_uri, prefix=PROMOTE_PREFIX)
    s4_uri = validate_uri(s4_rows_pin[0])
    manifest_paths = sorted(((path, (validate_uri(uri), gen)) for path, (uri, gen) in manifest_paths),
                            key=lambda item: item[1][0])
    require_manifest_set(uri for _, (uri, _) in manifest_paths)
    out_dir.mkdir(parents=True, exist_ok=False)
    subset = ea_subset(s4_rows)
    subset_path = out_dir / SUBSET_NAME
    pq.write_table(subset, subset_path)
    _, subset_sha, subset_bytes = file_digests(subset_path)

    manifests, manifest_pins = [], []
    for path, (uri, gen) in manifest_paths:
        data = path.read_bytes()
        manifests.append(json.loads(data))
        manifest_pins.append({"uri": uri, "generation": gen, "bytes": len(data), "sha256": _sha256_bytes(data)})
    parts = staged_partitions(manifests)

    ra = np.asarray(subset.column("ra").to_numpy(zero_copy_only=False), dtype=np.float64)
    dec = np.asarray(subset.column("dec").to_numpy(zero_copy_only=False), dtype=np.float64)
    sids = [int(s) for s in subset.column("source_id").to_pylist()]
    primary = map_positions_to_primary_cells(ra, dec, set(parts))
    star_cells = touched_cells(ra, dec, set(parts), MATCH_RADIUS_ARCSEC)
    comps = boundary_groups(list(parts), star_cells)
    group_of_cell = {c: gi for gi, comp in enumerate(comps) for c in comp}
    candidates: list[list[int]] = [[] for _ in comps]
    for sid, touched in zip(sids, star_cells, strict=True):
        if touched:
            candidates[group_of_cell[touched[0]]].append(sid)
    group_bytes = [sum(parts[c]["bytes"] for c in comp) for comp in comps]
    shard_of = balance(group_bytes, shard_count)
    groups = [{
        "id": f"g{gi:04d}", "shard": shard_of[gi], "bytes": group_bytes[gi],
        "cells": [list(c) for c in comp],
        "partitions": [parts[c] for c in comp],
        "candidate_source_ids": sorted(candidates[gi]),
    } for gi, comp in enumerate(comps)]
    s4_data = s4_rows.read_bytes()
    plan = {
        "kind": PLAN_KIND, "schema_version": 1,
        "tool": "tools/ztf_eclipse_truth.py", "tool_code_sha256": code_sha256(TOOL),
        "wrapper_code_sha256": code_sha256(Path(__file__)),
        "manifest_set_sha256": manifest_set_sha256(manifest_pins),
        "match_radius_arcsec": MATCH_RADIUS_ARCSEC,
        "inputs": {
            "s4_rows": {"uri": s4_uri, "generation": s4_rows_pin[1], "bytes": len(s4_data),
                        "sha256": _sha256_bytes(s4_data)},
            "manifests": manifest_pins,
        },
        "s4_subset": {"uri": subset_uri, "bytes": subset_bytes, "sha256": subset_sha, "rows": subset.num_rows,
                      "rule": "ztf_type == 'EA' and g_bin(CALIBRATION_G_EDGES, gaia_g_mag) in ZTF_WIDTH_G_BINS"},
        "counts": {
            "partitions": len(parts), "partition_bytes": sum(p["bytes"] for p in parts.values()),
            "groups": len(groups), "multi_cell_groups": sum(len(g["cells"]) > 1 for g in groups),
            "stars_with_staged_primary_cell": sum(c is not None for c in primary),
            "stars_touching_staged_cells": sum(bool(t) for t in star_cells),
            "stars_touching_several_cells": sum(len(t) > 1 for t in star_cells),
        },
        "shard_count": shard_count,
        "shards": [{"index": s, "groups": [g["id"] for g in groups if g["shard"] == s],
                    "bytes": sum(g["bytes"] for g in groups if g["shard"] == s)} for s in range(shard_count)],
        "groups": groups,
    }
    (out_dir / PLAN_NAME).write_bytes(json_bytes(plan))
    return plan


def load_plan(store, uri: str, sha256: str, workdir: Path) -> tuple[dict, int]:
    uri = validate_uri(uri)
    found = store.read(uri, workdir)
    if found is None:
        raise JobError(f"missing plan {uri}")
    data, generation = found
    if _sha256_bytes(data) != sha256:
        raise JobError(f"plan SHA-256 mismatch for {uri}")
    plan = json.loads(data)
    if plan.get("kind") != PLAN_KIND or plan.get("tool_code_sha256") != code_sha256(TOOL):
        raise JobError("plan kind or tool code SHA-256 does not match this checkout")
    if plan.get("wrapper_code_sha256") != code_sha256(Path(__file__)):
        raise JobError("plan wrapper code SHA-256 does not match this checkout")
    pins = plan.get("inputs", {}).get("manifests", [])
    require_manifest_set(pin["uri"] for pin in pins)
    if plan.get("manifest_set_sha256") != manifest_set_sha256(pins):
        raise JobError("plan manifest set SHA-256 does not match its manifest pins")
    return plan, generation


# ---------------------------------------------------------------------------------------------------- shard


def fetch_verified(store, uri: str, dest: Path, *, size: int, md5: str | None = None,
                   sha256: str | None = None) -> dict:
    """Copy one object at a fixed generation and verify size and MD5 or SHA-256 (fail closed)."""
    found = store.describe(uri)
    if found is None:
        raise JobError(f"missing input {uri}")
    if found["size"] != size:
        raise JobError(f"size mismatch for {uri}: {found['size']} != {size}")
    store.download(uri, found["generation"], dest)
    got_md5, got_sha, got_bytes = file_digests(dest)
    if got_bytes != size or (md5 is not None and got_md5 != md5) or (sha256 is not None and got_sha != sha256):
        raise JobError(f"checksum mismatch for {uri}")
    return {"uri": uri, "generation": found["generation"], "bytes": got_bytes, "md5": got_md5, "sha256": got_sha}


def run_tool(s4: Path, lcs: list[Path], out: Path, workers: int, log: Path) -> None:
    cmd = [sys.executable, "-B", "-m", "tools.ztf_eclipse_truth", "--s4", str(s4), "--lc", *map(str, lcs),
           "--out", str(out), "--workers", str(workers)]
    with log.open("wb") as sink:
        result = subprocess.run(cmd, cwd=REPO, stdout=sink, stderr=subprocess.STDOUT)
    if result.returncode != 0:
        raise JobError(f"tool exit {result.returncode}; see {log}")


def run_group(store, group: dict, subset: dict, checkpoints: str, workdir: Path, workers: int) -> str:
    done_uri = f"{checkpoints}/{group['id']}/done.json"
    if store.describe(done_uri) is not None:
        return "skipped"
    if shutil.disk_usage(workdir).free < group["bytes"] + DISK_RESERVE_BYTES:
        raise JobError(f"too little disk for {group['id']} ({group['bytes']} bytes)")
    attempt = secrets.token_hex(8)
    gdir = workdir / f"{group['id']}-{attempt}"
    gdir.mkdir()
    try:
        lcs, pins = [], []
        for i, part in enumerate(group["partitions"]):
            dest = gdir / f"part{i:03d}.parquet"
            pins.append(fetch_verified(store, f"{BUCKET}/{part['object']}", dest, size=part["bytes"], md5=part["md5"]))
            lcs.append(dest)
        out = gdir / "group.parquet"
        run_tool(subset["path"], lcs, out, workers, gdir / "tool.log")
        audit = json.loads(pq.read_schema(out).metadata[_audit_key()])
        _, out_sha, out_bytes = file_digests(out)
        parquet_uri = f"{checkpoints}/{group['id']}/{attempt}.parquet"
        generation = store.create(out, parquet_uri)
        if generation is None:
            raise JobError(f"attempt object already exists: {parquet_uri}")
        record = {
            "group": group["id"], "attempt": attempt, "shard": group["shard"],
            "parquet": {"uri": parquet_uri, "generation": generation, "bytes": out_bytes, "sha256": out_sha},
            "partitions": pins, "s4_subset": subset["pin"], "tool_audit": audit,
            "wrapper_code_sha256": code_sha256(Path(__file__)),
        }
        record_path = gdir / "done.json"
        record_path.write_bytes(json_bytes(record))
        if store.create(record_path, done_uri) is None:
            return "skipped"  # A concurrent attempt finished first; its checkpoint stands.
        return "done"
    finally:
        shutil.rmtree(gdir, ignore_errors=True)


def _audit_key() -> bytes:
    from tools.ztf_eclipse_truth import ZTF_TRUTH_AUDIT_KEY

    return ZTF_TRUTH_AUDIT_KEY


def run_shard(store, plan_uri: str, plan_sha: str, checkpoints: str, index: int, count: int, workdir: Path,
              workers: int) -> Counter:
    checkpoints = validate_uri(checkpoints, prefix=RELEASE_RUNS_PREFIX)
    plan, _ = load_plan(store, plan_uri, plan_sha, workdir)
    if count != plan["shard_count"] or not 0 <= index < count:
        raise JobError(f"shard {index}/{count} does not fit the plan's {plan['shard_count']} shards")
    sub = plan["s4_subset"]
    sdir = workdir / f"s4-{secrets.token_hex(4)}"
    sdir.mkdir()
    try:
        path = sdir / SUBSET_NAME
        pin = fetch_verified(store, sub["uri"], path, size=sub["bytes"], sha256=sub["sha256"])
        subset = {"path": path, "pin": pin}
        status = Counter()
        for group in plan["groups"]:
            if group["shard"] == index:
                result = run_group(store, group, subset, checkpoints, workdir, workers)
                status[result] += 1
                print(json.dumps({"group": group["id"], "status": result, "bytes": group["bytes"],
                                  "utc": datetime.now(timezone.utc).isoformat()}), flush=True)
        return status
    finally:
        shutil.rmtree(sdir, ignore_errors=True)


# ---------------------------------------------------------------------------------------------------- merge


def merge_audits(audits: list[dict]) -> dict:
    """Recompute the single-run audit from group audits (report ztfwprobe2 Sect. 5 item 3)."""
    static = {k: v for k, v in audits[0].items()
              if k not in ("created_utc", "kept_total", "rejected_total", "rejected_by_reason", "counts_by_bin")}
    for audit in audits[1:]:
        if {k: v for k, v in audit.items() if k in static} != static:
            raise JobError("group audits disagree on tool, inputs or configuration")
    bins = {}
    for label in audits[0]["counts_by_bin"]:
        rows = [a["counts_by_bin"][label] for a in audits]
        n_input = rows[0]["input"]
        if any(r["input"] != n_input for r in rows):
            raise JobError(f"group audits disagree on input count in bin {label}")
        reasons: Counter = Counter()
        for reason in {r for row in rows for r in row["rejected_by_reason"]} - {NO_MATCH}:
            values = [row["rejected_by_reason"].get(reason, 0) for row in rows]
            if reason in INPUT_ONLY_REASONS:
                if len(set(values)) != 1:
                    raise JobError(f"input-only reason {reason} differs between groups in bin {label}")
                reasons[reason] = values[0]
            else:
                reasons[reason] = sum(values)
        kept = sum(r["kept"] for r in rows)
        no_match = n_input - kept - sum(reasons.values())
        if no_match < 0:
            raise JobError(f"group outcomes exceed input rows in bin {label}")
        if no_match:
            reasons[NO_MATCH] = no_match
        bins[label] = {"input": n_input, "kept": kept, "rejected": n_input - kept,
                       "rejected_by_reason": dict(sorted((k, v) for k, v in reasons.items() if v))}
    overall: Counter = Counter()
    for row in bins.values():
        overall.update(row["rejected_by_reason"])
    kept_total = sum(row["kept"] for row in bins.values())
    return {**static, "created_utc": datetime.now(timezone.utc).isoformat(), "kept_total": kept_total,
            "rejected_total": static["total_input_rows"] - kept_total,
            "rejected_by_reason": dict(sorted(overall.items())), "counts_by_bin": bins}


def run_merge(store, plan_uri: str, plan_sha: str, checkpoints: str, out_dir: Path, promote_uri: str | None,
              workdir: Path) -> dict:
    from tools.ztf_eclipse_truth import ZTF_TRUTH_AUDIT_KEY

    checkpoints = validate_uri(checkpoints, prefix=RELEASE_RUNS_PREFIX)
    if promote_uri is not None:
        promote_uri = validate_uri(promote_uri, prefix=PROMOTE_PREFIX)
    plan_uri = validate_uri(plan_uri)
    plan, plan_gen = load_plan(store, plan_uri, plan_sha, workdir)
    tables, audits, records, done_pins = [], [], [], []
    for group in plan["groups"]:
        done_uri = f"{checkpoints}/{group['id']}/done.json"
        found = store.read(done_uri, workdir)
        if found is None:
            raise JobError(f"missing group checkpoint {done_uri}")
        data, gen = found
        record = json.loads(data)
        if record["group"] != group["id"] or len(record["partitions"]) != len(group["partitions"]):
            raise JobError(f"checkpoint {done_uri} does not match the plan")
        for pin, part in zip(record["partitions"], group["partitions"], strict=True):
            if pin["uri"] != f"{BUCKET}/{part['object']}" or pin["md5"] != part["md5"] or pin["bytes"] != part["bytes"]:
                raise JobError(f"checkpoint {done_uri} partition pin does not match the plan")
        if record["s4_subset"]["sha256"] != plan["s4_subset"]["sha256"]:
            raise JobError(f"checkpoint {done_uri} used another S4 subset")
        pq_pin = record["parquet"]
        with private_workspace(prefix="ztftruth-merge-", base=workdir) as scratch:
            path = Path(scratch) / "group.parquet"
            store.download(pq_pin["uri"], pq_pin["generation"], path)
            if file_digests(path)[1:] != (pq_pin["sha256"], pq_pin["bytes"]):
                raise JobError(f"group Parquet checksum mismatch {pq_pin['uri']}")
            table = pq.read_table(path)
        meta_audit = json.loads(table.schema.metadata[ZTF_TRUTH_AUDIT_KEY])
        if meta_audit != record["tool_audit"]:
            raise JobError(f"group audit mismatch {pq_pin['uri']}")
        extra = set(table.column("source_id").to_pylist()) - set(group["candidate_source_ids"])
        if extra:
            raise JobError(f"group {group['id']} kept stars outside its cells: {sorted(extra)[:5]}")
        tables.append(table.replace_schema_metadata(None))
        audits.append(meta_audit)
        records.append(record)
        done_pins.append({"uri": done_uri, "generation": gen, "sha256": _sha256_bytes(data)})

    merged = pa.concat_tables(tables)
    sids = merged.column("source_id").to_pylist()
    dups = sorted(s for s, n in Counter(sids).items() if n > 1)
    if dups:
        raise JobError(f"duplicate source_id across groups: {dups[:5]}")
    merged = merged.sort_by("source_id")
    audit = merge_audits(audits)
    if audit["kept_total"] != merged.num_rows:
        raise JobError("merged audit and table disagree on kept rows")
    subset_gens = {r["s4_subset"]["generation"] for r in records}
    if len(subset_gens) != 1:
        raise JobError("groups read different S4 subset generations")
    receipt = {
        "kind": "ztf_truth_shard_receipt", "created_utc": audit["created_utc"],
        "tool_code_sha256": plan["tool_code_sha256"],
        "wrapper_code_sha256": plan["wrapper_code_sha256"],
        "manifest_set_sha256": plan["manifest_set_sha256"],
        "plan": {"uri": plan_uri, "generation": plan_gen, "sha256": plan_sha},
        "inputs": {**plan["inputs"], "s4_subset": records[0]["s4_subset"],
                   "partitions": sorted((p for r in records for p in r["partitions"]), key=lambda p: p["uri"])},
        "group_checkpoints": [{"done": d, "parquet": r["parquet"]} for d, r in zip(done_pins, records, strict=True)],
        "kept_total": merged.num_rows,
        "risk3_input_provenance": "closed: every input object is listed with generation, bytes and SHA-256",
    }
    merged = merged.replace_schema_metadata({ZTF_TRUTH_AUDIT_KEY: json.dumps(audit, sort_keys=True).encode("utf-8"),
                                             RECEIPT_KEY: json.dumps(receipt, sort_keys=True).encode("utf-8")})
    with staged_output(out_dir, members=MERGE_OUTPUTS) as ready:
        ready.mkdir(parents=True, exist_ok=True)
        out = ready / OUT_NAME
        with out.open("xb") as sink:
            pq.write_table(merged, sink)
        _, out_sha, out_bytes = file_digests(out)
        result = {"receipt": receipt, "audit": audit, "output": {"sha256": out_sha, "bytes": out_bytes}}
        if promote_uri is not None:
            generation = store.create(out, promote_uri)
            if generation is None:
                raise JobError(f"promotion target already exists: {promote_uri}")
            result["a8p_pin"] = {"object": promote_uri.removeprefix(f"{BUCKET}/"), "generation": str(generation),
                                 "bytes": out_bytes, "sha256": out_sha}
        with (ready / RECEIPT_NAME).open("xb") as sink:
            sink.write(json_bytes(result))
    return result


# ---------------------------------------------------------------------------------------------------- CLI


def _env_int(name: str) -> int:
    value = os.environ.get(name)
    if value is None or not value.isdigit():
        raise JobError(f"{name} is not set (launch with --shard-env)")
    return int(value)


def main(argv=None, *, store=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("plan", help="offline deterministic plan")
    p.add_argument("--s4-rows", type=Path, required=True)
    p.add_argument("--s4-rows-pin", type=split_pin, required=True, help="gs://...#generation of --s4-rows")
    p.add_argument("--manifest", nargs=2, action="append", required=True, metavar=("PATH", "PIN"))
    p.add_argument("--subset-uri", required=True, help=f"where {SUBSET_NAME} will be uploaded, under {PROMOTE_PREFIX}")
    p.add_argument("--shards", type=int, required=True)
    p.add_argument("--out-dir", type=Path, required=True)
    for name in ("shard", "merge"):
        q = sub.add_parser(name)
        q.add_argument("--plan", required=True)
        q.add_argument("--plan-sha256", required=True)
        q.add_argument("--workdir", type=Path, default=Path(os.environ.get("TMPDIR") or "/tmp"))
    shard, merge = sub.choices["shard"], sub.choices["merge"]
    shard.add_argument("--checkpoints", default=None, help="default: $SHARD_RUN_PREFIX/checkpoints")
    shard.add_argument("--workers", type=int, default=os.cpu_count() or 1)
    merge.add_argument("--checkpoints", required=True)
    merge.add_argument("--out-dir", type=Path, default=Path(os.environ.get("WORK_OUT", "out")))
    merge.add_argument("--promote-uri", default=None, help=f"create-only A8p copy under {PROMOTE_PREFIX}")
    args = parser.parse_args(argv)

    if args.command == "plan":
        manifests = [(Path(path), split_pin(pin)) for path, pin in args.manifest]
        plan = build_plan(args.s4_rows, args.s4_rows_pin, manifests, args.subset_uri, args.shards, args.out_dir)
        plan_sha = code_sha256(args.out_dir / PLAN_NAME)
        print(json.dumps({"plan_sha256": plan_sha, "counts": plan["counts"],
                          "shard_bytes": [s["bytes"] for s in plan["shards"]]}, indent=1))
        subset_uri = plan["s4_subset"]["uri"]
        plan_uri = validate_uri(f"{subset_uri.rsplit('/', 1)[0]}/{PLAN_NAME}")
        for name, uri in ((SUBSET_NAME, subset_uri), (PLAN_NAME, plan_uri)):
            print(f"upload create-only: gcloud storage cp {args.out_dir / name} {uri} {CREATE_ONLY} --project=<project>")
        return 0
    store = store or GcsStore()
    args.workdir.mkdir(parents=True, exist_ok=True)
    if args.command == "shard":
        checkpoints = args.checkpoints
        if checkpoints is None:
            checkpoints = f"{os.environ.get('SHARD_RUN_PREFIX', '').rstrip('/')}/checkpoints"
        status = run_shard(store, args.plan, args.plan_sha256, checkpoints,
                           _env_int("SHARD_INDEX"), _env_int("SHARD_COUNT"), args.workdir, args.workers)
        print(json.dumps({"shard": os.environ["SHARD_INDEX"], "status": dict(status)}), flush=True)
        return 0
    result = run_merge(store, args.plan, args.plan_sha256, args.checkpoints, args.out_dir,
                       args.promote_uri, args.workdir)
    print(json.dumps({"kept_total": result["audit"]["kept_total"], "counts_by_bin": result["audit"]["counts_by_bin"],
                      "output": result["output"], "a8p_pin": result.get("a8p_pin")}, indent=1, sort_keys=True))
    return 0

