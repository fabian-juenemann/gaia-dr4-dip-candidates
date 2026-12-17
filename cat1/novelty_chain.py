"""Run DR4 event novelty inside the release rebuild, bound to the fresh tiers, roster and marks.

Two parts of the novelty_dr4 contract are kept apart:
- the static part (catalogue, campaign, DR4 and KE inputs) is known before H6. `freeze` writes it ahead
  with generation-pinned bucket URIs, and `check-static` verifies it against its SHA-256 pin;
- the run part (candidates, marks, tiers, non-fixed provenance) only exists after the H6 tier step.
  `run` binds those files of the same rebuild by SHA-256 and calls the unchanged novelty_dr4.run.
No rule of novelty_dr4 or of the kit changes here. Nothing is written to the bucket.
"""

if __name__ == "__main__":
    from cat1.novelty_chain import main

    raise SystemExit(main())

import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import sys

from . import fetch_snapshots as snapshots, novelty_dr4
from .campaign57k_inputs import json_object

# Keys of the static contract (docs/PIPELINE.md, standalone event novelty table; cat1/novelty_dr4.py:run).
STATIC_REQUIRED = ("campaign", "positions", "dr3_neighbourhood", "simbad_vsx", "external_index", "additional_dr4")
STATIC_OPTIONAL = ("dr4", "ephemerides", "candidate_lightcurve", "ke_input_manifest", "ke_record", "ke_summary",
                   "ke_cases", "ke_application_gaia", "ke_sha256")
# Produced by the rebuild itself; bound in the chain, never frozen ahead.
RUN_BOUND = ("candidates", "candidate_marks", "tiers", "tiers_sha256sums", "non_fixed_provenance")
# docs/PIPELINE.md: "Not accepted for kit evidence."
FORBIDDEN = ("candidate_windows",)
RUN_FILES = {
    "candidates": "candidates/candidates.parquet",
    "candidate_marks": "events/marked.parquet",
    "tiers": "tiers/tiers.parquet",
    "tiers_sha256sums": "tiers/SHA256SUMS",
}
LOCAL = re.compile(r"local:(?P<name>[^#]+)#sha256=(?P<sha>[0-9a-f]{64})")
HEX64 = re.compile(r"[0-9a-f]{64}")
OUTPUT_FILES = ("candidate_events.parquet", "campaign_events.parquet", "external_matches.parquet",
                "dr3_neighbourhood.parquet", "manifest.json")


def file_sha256(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _pinned(uri, field):
    if not isinstance(uri, str) or not re.fullmatch(re.escape(snapshots.ROOT) + r"[^#]+#[1-9][0-9]*", uri):
        raise ValueError(f"Static contract field {field} needs generation-pinned private bucket URIs")


def _uris(field, value):
    """Yield every bucket URI of one static field, in the shapes novelty_dr4.run reads."""
    if field == "ke_sha256":
        if not isinstance(value, dict) or not value or not all(
                isinstance(k, str) and isinstance(v, str) and HEX64.fullmatch(v) for k, v in value.items()):
            raise ValueError("ke_sha256 must map file names to SHA-256 values")
        return
    if field in ("positions", "dr3_neighbourhood", "ephemerides"):
        if not isinstance(value, list) or not value or len(set(value)) != len(value):
            raise ValueError(f"Static contract field {field} needs a nonempty list of distinct URIs")
        yield from ((field, item) for item in value)
    elif field in ("additional_dr4", "dr4"):
        if not isinstance(value, dict) or (field == "dr4" and not value):
            raise ValueError(f"Static contract field {field} needs a table map")
        for name, record in value.items():
            if not isinstance(record, dict) or set(record) != {"uri", "snapshot_date"}:
                raise ValueError(f"Static contract field {field}.{name} needs uri and snapshot_date")
            yield f"{field}.{name}", record["uri"]
    else:
        yield field, value


def check_static(contract):
    """Fail closed on a static contract that is incomplete, unpinned or carries run outputs."""
    if not isinstance(contract, dict):
        raise ValueError("Static novelty contract must be a JSON object")
    if bound := sorted(set(contract) & {*RUN_BOUND, *FORBIDDEN}):
        raise ValueError(f"Static novelty contract must not carry run-bound or forbidden keys: {bound}")
    if missing := [key for key in STATIC_REQUIRED if key not in contract]:
        raise ValueError(f"Static novelty contract lacks {missing}")
    if unknown := sorted(set(contract) - {*STATIC_REQUIRED, *STATIC_OPTIONAL}):
        raise ValueError(f"Unknown static novelty contract keys: {unknown}")
    if "dr4" not in contract:
        raise ValueError("Static novelty contract must freeze the DR4 inventory map (dr4)")
    for field, value in contract.items():
        for name, uri in _uris(field, value):
            _pinned(uri, name)
    # novelty_dr4.select_inventory stops inside H6 without these exact-ID tables; stop at freeze instead.
    if absent := sorted(novelty_dr4.EXTRAS - {*contract["dr4"], *contract["additional_dr4"]}):
        raise ValueError(f"Static novelty contract lacks the exact-ID DR4 tables {absent} in dr4 or additional_dr4")
    return contract


def read_static(path, sha256):
    if not HEX64.fullmatch(sha256 or ""):
        raise ValueError("Static novelty contract SHA-256 pin must be 64 lowercase hex digits")
    raw = Path(path).read_bytes()
    if hashlib.sha256(raw).hexdigest() != sha256:
        raise ValueError("Static novelty contract does not match its SHA-256 pin")
    return check_static(json_object(raw))


def freeze(store, draft):
    """Pin every unpinned bucket URI of a draft to its current generation and freeze the DR4 inventory."""
    def pin(uri):
        if not isinstance(uri, str) or not uri.startswith(snapshots.ROOT):
            raise ValueError(f"Expected a private bucket URI, got {uri!r}")
        if "#" in uri:
            store.pin(uri)
            return uri
        blob = store.find(snapshots.valid_name(uri.removeprefix(snapshots.ROOT)))
        if blob is None:
            raise ValueError(f"Static novelty input missing in the bucket: {uri}")
        return snapshots.pinned(blob)

    if not isinstance(draft, dict):
        raise ValueError("Draft novelty contract must be a JSON object")
    frozen = {}
    for field, value in draft.items():
        if field == "ke_sha256":
            frozen[field] = value
        elif isinstance(value, list):
            frozen[field] = [pin(item) for item in value]
        elif isinstance(value, dict):
            frozen[field] = {name: dict(record, uri=pin(record["uri"])) for name, record in value.items()}
        else:
            frozen[field] = pin(value)
    frozen.setdefault("dr4", novelty_dr4.current_inventory(store))
    return check_static(frozen)


class LocalBlob:
    def __init__(self, name, path, sha256):
        self.name, self.path, self.sha256 = name, Path(path), sha256
        self.size = self.path.stat().st_size


class BoundStore:
    """Serve the run-bound files of this rebuild by SHA-256 pin; delegate every bucket URI unchanged."""

    def __init__(self, bucket, local):
        self.bucket, self.local = bucket, dict(local)

    def __getattr__(self, name):
        return getattr(self.bucket, name)

    def pin(self, uri):
        if isinstance(uri, str) and uri.startswith("local:"):
            if uri not in self.local or not (match := LOCAL.fullmatch(uri)):
                raise ValueError(f"Unbound local novelty input {uri!r}")
            return LocalBlob(match["name"], self.local[uri], match["sha"])
        return self.bucket.pin(uri)

    def download(self, blob, path):
        if not isinstance(blob, LocalBlob):
            return self.bucket.download(blob, path)
        with blob.path.open("rb") as source, Path(path).open("xb") as target:
            shutil.copyfileobj(source, target)
        if file_sha256(path) != blob.sha256:
            raise ValueError(f"Run-bound novelty input changed after binding: {blob.name}")
        return Path(path)


def bind(data, static, *, non_fixed_provenance=None):
    """Return the full contract and the local URI map for this rebuild's run-bound files."""
    data = Path(data)
    contract, local = dict(static), {}

    def add(field, name, path):
        path = Path(path)
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"Missing run-bound novelty input {name}")
        uri = f"local:{name}#sha256={file_sha256(path)}"
        contract[field], local[uri] = uri, path

    for field, rel in RUN_FILES.items():
        add(field, f"D/{rel}", data / rel)
    if non_fixed_provenance is not None:
        add("non_fixed_provenance", f"provenance/{Path(non_fixed_provenance).name}", non_fixed_provenance)
    return contract, local


def verify_bound(contract, local):
    """Stop if any run-bound file changed between binding and the end of the chain."""
    for field in RUN_BOUND:
        uri = contract.get(field)
        if uri is None:
            continue
        if file_sha256(local[uri]) != LOCAL.fullmatch(uri)["sha"]:
            raise ValueError(f"Run-bound novelty input {field} changed during the chain")


def run_bound(store, data, static, work, out, *, non_fixed_provenance=None):
    contract, local = bind(data, static, non_fixed_provenance=non_fixed_provenance)
    novelty_dr4.run(BoundStore(store, local), contract, Path(work), Path(out))
    verify_bound(contract, local)
    receipt = json_object((Path(out) / "manifest.json").read_bytes())
    if receipt.get("inputs") != contract:
        raise ValueError("DR4 novelty manifest does not record the bound contract")
    if receipt.get("candidate_evidence_sha256") != {
            "candidates": LOCAL.fullmatch(contract["candidates"])["sha"],
            "candidate_marks": LOCAL.fullmatch(contract["candidate_marks"])["sha"]}:
        raise ValueError("DR4 novelty manifest does not bind this rebuild's roster and marks")
    return contract


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    freeze_cmd = sub.add_parser("freeze", help="Write the static contract ahead of H6 (bucket reads only)")
    freeze_cmd.add_argument("--draft", type=Path, required=True)
    freeze_cmd.add_argument("--out", type=Path, required=True)
    check_cmd = sub.add_parser("check-static")
    run_cmd = sub.add_parser("run")
    for cmd in (check_cmd, run_cmd):
        cmd.add_argument("--contract", type=Path, required=True)
        cmd.add_argument("--sha256", required=True)
    run_cmd.add_argument("--data", type=Path, required=True)
    run_cmd.add_argument("--work-dir", type=Path, required=True)
    run_cmd.add_argument("--out", type=Path, required=True)
    run_cmd.add_argument("--non-fixed-provenance", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.action == "freeze":
            frozen = snapshots.json_bytes(freeze(snapshots.Bucket(), json_object(args.draft.read_bytes())))
            with args.out.open("xb") as stream:
                stream.write(frozen)
            print(hashlib.sha256(frozen).hexdigest())
            return 0
        static = read_static(args.contract, args.sha256)
        if args.action == "check-static":
            return 0
        from . import fetch_routed
        from tools.backup_manifest import OutputMembers, staged_output

        if args.out.exists() or args.out.is_symlink():
            raise ValueError("Choose a fresh DR4 novelty output directory")
        work_base = fetch_routed.workspace_base(args.work_dir, args.out)
        work_base.mkdir(parents=True, exist_ok=True)
        with (fetch_routed.private_workspace(args.out, prefix="novelty-chain-", base=work_base) as work,
              staged_output(args.out, members=OutputMembers(required=OUTPUT_FILES)) as output):
            run_bound(snapshots.Bucket(), args.data, static, Path(work), Path(output),
                      non_fixed_provenance=args.non_fixed_provenance)
        return 0
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(f"novelty chain: {exc}", file=sys.stderr)
        return 2
