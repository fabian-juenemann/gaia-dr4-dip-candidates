"""Restore request caches or explicitly selected products from an earlier run."""

if __name__ == "__main__":
    from cloud.seed_run import main

    raise SystemExit(main())

import argparse
import hashlib
import json
from pathlib import Path
import re
from shutil import copyfile, copytree
import subprocess
import sys
from tempfile import TemporaryDirectory
import traceback

import pyarrow.parquet as pq

from cat1 import artefact_tests as artefacts, calibration_receipt, config
from cat1.calibration.scope import valid_test_result
from cat1.horizons_egress import (
    HORIZONS_MPCORB_SNAPSHOTS_PREFIX,
    HORIZONS_SEED_ALLOWLIST_PATTERNS,
    HORIZONS_SEED_FORBIDDEN_NAMES,
    is_forbidden_horizons_seed_path,
)
from cloud import link_approval
from tools.backup_manifest import ESA_EVENT_LOG, ESA_SOURCE_PRODUCTS, esa_request_pattern
from tools.backup_upload import BUCKET, gcloud, storage_command
from tools.run_class import (
    COMMIT_OID_RE,
    PROBE_RUNS_PREFIX,
    RUN_MANIFEST_NAME,
    manifest_stamp,
    require_release_manifest_bytes,
    require_run_manifest_bytes,
    validate_run_class,
)

RUNS = f"{BUCKET}/v1_release/runs/"
# Rule 28 (2026-12-09): canonical bucket path for the frozen release run list pinned by
# cat1/dza_runlist.py (RUNLIST_SHA256, RUNLIST_BYTES, RUNLIST_COUNTS; owner C90-C92, chosen after seeing DR4 data).
RUNLIST_URI = f"{BUCKET}/v1_release/inputs/runlist_20261207.parquet"
CACHE_DIRS = {"esa": "requests", "moving": "horizons"}
# Local route slots are recomputed against the current snapshot before consulting seeded ESA answers.
CACHE_NAMES = {"requests": re.compile(r"(?!.*-(?:bucket|dza)\.parquet$)" + esa_request_pattern(ESA_SOURCE_PRODUCTS)),
               "horizons": re.compile(r"[0-9a-f]{64}\.json")}
MPCORB = ("MPCORB.DAT.gz", "mpcorb.json")
NOVELTY_INPUTS = ("candidates/candidates.parquet", "esa/source.parquet", "esa/log.parquet")
# A run through controls does not upload the packet tables. Rebuild regenerates those separately.
CONTROL_LINK_FILES = ("link_changes.json", "link_change_decision.json")
CONTROL_SEED_REQUIRED = (
    *CONTROL_LINK_FILES,
    "candidates/candidates.parquet", "candidates/event_provenance.parquet",
    "candidates/test4_reference.parquet", "candidates/summary.json",
    "esa/source.parquet", "esa/field.parquet", "esa/log.parquet",
    "esa/gaia_gap.parquet", "esa/veb.parquet", "esa/nss.parquet", "esa/rvs_orbit.parquet", "novelty/sources.parquet",
    "events/sources.parquet", "events/marked.parquet", "events/lightcurve.parquet",
    "scan_law/validation.json", "scan_law/angles.parquet",
    "moving/moving.parquet", "tests/tests.parquet",
    *(f"controls/{kind}/{file}" for kind in ("positive", "negative") for file in (
        "sample.parquet", "summary.json", "candidates/candidates.parquet", "events/lightcurve.parquet",
        "esa/source.parquet", "esa/field.parquet", "esa/log.parquet",
    )),
)
ANGLE_INPUTS = ("esa/spurious_signal.parquet", "esa/all_source_photometry.parquet")
CONTROL_SEED_OPTIONAL = (
    artefacts.CALIBRATION_RECEIPT.as_posix(), artefacts.CALIBRATION_PIN.as_posix(),
    "tests/summary.json", "tests/scans.parquet",
    f"esa/{ESA_EVENT_LOG}", "esa/phot.parquet", "esa/phot_batches.jsonl",
    "esa/ast.parquet", "esa/af.parquet", "esa/summary.json", "esa/source_astrometry.parquet",
    *ANGLE_INPUTS,
    "novelty/log.parquet", "novelty/matches.parquet", "novelty/endpoints.parquet", "novelty/snapshot_manifest.json",
    "events/summary.json", "moving/summary.json",
    *(f"controls/{kind}/{file}" for kind in ("positive", "negative") for file in (
        "results.csv", "events/sources.parquet", "events/marked.parquet", "events/summary.json",
        "esa/phot.parquet", "esa/phot_batches.jsonl", "esa/ast.parquet", "esa/af.parquet",
        "scan_law/validation.json", "scan_law/angles.parquet", "moving/moving.parquet",
        "tests/tests.parquet", "tests/summary.json", *ANGLE_INPUTS,
    )),
)
# technical: 256 MiB bounds parsing and leaves 158 MiB beyond the measured H6P1F manifest for FP29 reply inventory; over-limit restores stop before reading or publishing.
PHASE1_MANIFEST_MAX_BYTES = 256 * 1024 * 1024
MOVING_SEED_REQUIRED = (
    *CONTROL_LINK_FILES,
    "candidates/candidates.parquet", "candidates/event_provenance.parquet",
    "candidates/test4_reference.parquet", "candidates/summary.json",
    "esa/source.parquet", "esa/field.parquet", "esa/log.parquet",
    "esa/gaia_gap.parquet", "esa/veb.parquet", "esa/nss.parquet", "esa/rvs_orbit.parquet",
    "esa/phot.parquet", "esa/phot_batches.jsonl",
    "novelty/sources.parquet",
    "events/sources.parquet", "events/marked.parquet", "events/lightcurve.parquet", "events/summary.json",
    "scan_law/validation.json", "scan_law/angles.parquet",
    "moving/moving.parquet",
)
MOVING_SEED_OPTIONAL = (
    f"esa/{ESA_EVENT_LOG}", "esa/ast.parquet", "esa/af.parquet", "esa/sso.parquet", "esa/summary.json",
    "esa/source_astrometry.parquet",
    *ANGLE_INPUTS,
    "novelty/log.parquet", "novelty/matches.parquet", "novelty/endpoints.parquet", "novelty/snapshot_manifest.json",
    "scan_law/requests.json",
    "ai_review/12_ai_review_v1.csv", "ai_review/12b_ai_review_texts.jsonl", "ai_review/12c_ai_review_summary.json",
    "ai_review/dr4_binary.parquet", "ai_review/dr4_binary_summary.json",
    "ai_review/SHA256SUMS",
    "moving/summary.json", "moving/objects.parquet", "moving/control.parquet",
    "moving/MPCORB.DAT.gz", "moving/mpcorb.json",
)
PER_SOURCE_SEED_INPUTS = {
    "esa": (
        ("candidates/candidates.parquet", "candidates/event_provenance.parquet"),
        ("candidates/summary.json", "candidates/test4_reference.parquet"),
    ),
    "events": (
        ("candidates/candidates.parquet", "candidates/event_provenance.parquet",
         "esa/source.parquet", "esa/phot.parquet", "esa/phot_batches.jsonl", "esa/log.parquet"),
        # esa/source_astrometry.parquet comes from the esa stage (PC1 = (a)); shard_steps requires it for RELEASE or
        # bucket-source events workers.
        ("esa/ast.parquet", "esa/af.parquet", "esa/gaia_gap.parquet", f"esa/{ESA_EVENT_LOG}", "esa/summary.json",
         "esa/source_astrometry.parquet"),
    ),
    "scan_law": (
        ("candidates/candidates.parquet", "events/lightcurve.parquet", "events/marked.parquet",
         "events/sources.parquet", "esa/source.parquet", "esa/log.parquet"),
        ("esa/ast.parquet", "events/summary.json"),
    ),
    "artefacts": (
        ("candidates/candidates.parquet", "candidates/event_provenance.parquet",
         "candidates/test4_reference.parquet", "candidates/summary.json",
         "events/lightcurve.parquet", "events/marked.parquet", "events/sources.parquet",
         "events/summary.json",
         "esa/source.parquet", "esa/field.parquet", "esa/log.parquet", "esa/gaia_gap.parquet",
         "esa/phot.parquet", "esa/phot_batches.jsonl",
         "scan_law/angles.parquet", "scan_law/validation.json", "moving/moving.parquet",
         artefacts.CALIBRATION_RECEIPT.as_posix(), artefacts.CALIBRATION_PIN.as_posix()),
        ("esa/ast.parquet", "esa/af.parquet", "esa/source_astrometry.parquet",
         "esa/summary.json", *ANGLE_INPUTS, f"esa/{ESA_EVENT_LOG}", "moving/summary.json"),
    ),
    "novelty": (
        ("candidates/candidates.parquet", "esa/source.parquet", "esa/log.parquet", "esa/veb.parquet"),
        (),
    ),
}
ERROR_PREFIX = re.compile(r"^ERROR:\s*(?:\(gcloud\.storage\.(?:cp|ls)\)\s*)?", re.IGNORECASE)
UNMATCHED_URLS = "The following URLs matched no objects or files:"
MISSING = re.compile(r"(?:One or more URLs matched no objects\.?|(?:No URLs matched|No such object|"
                     r"HTTP(?:Error)?\s+404(?: Not Found)?|404 Not Found)(?:[.:][^;]*)?)", re.IGNORECASE)
OTHER_ERROR = re.compile(r"\b(?:error:|fatal:|HTTP(?:Error)?\s+(?!404\b)[45]\d\d\b|"
                         r"(?:401 Unauthorized|403 Forbidden|5\d\d (?:Internal Server Error|Bad Gateway|"
                         r"Service Unavailable|Gateway Timeout))\b|"
                         r"permission denied|access denied|connection reset|checksum (?:error|mismatch)|"
                         r"(?:could not|failed to) (?:be copied|copy))", re.IGNORECASE)


def missing_part(stderr, source):
    # Every diagnostic must be an explicit absence. The SDK's unmatched-URL error lists the source on the next line.
    lines = iter(line.strip() for line in stderr.splitlines() if line.strip())
    found = False
    for line in lines:
        line = ERROR_PREFIX.sub("", line)
        if line == UNMATCHED_URLS:
            if next(lines, None) != source:
                return False
        elif not MISSING.fullmatch(line) or OTHER_ERROR.search(line):
            return False
        found = True
    return found


def copy_part(executable, source, destination, *, recursive=False):
    flags = ["--recursive"] if recursive else []
    # Keep gcloud's status and progress messages out of the error diagnostics.
    command = storage_command(executable, "cp", *flags, "--verbosity=error", "--do-not-decompress",
                              source, destination.as_posix())
    result = subprocess.run(command, capture_output=True, encoding="utf-8")
    if result.returncode == 0:
        return True
    if missing_part(result.stderr, source):
        print(f"Seed part missing, skipping {source}", flush=True)
        return False
    raise ValueError(f"could not copy seed part {source}: {result.stderr.strip()}")


def require_absent(folder):
    if folder.exists() or folder.is_symlink():
        raise ValueError(f"seed destination already exists: {folder}")


def publish_directory(source, destination):
    """Install the completed tree even when acquisition scratch is on another filesystem."""
    require_absent(destination)
    # atomic-publication: destination
    with TemporaryDirectory(prefix=".seed-publish-", dir=destination.parent) as directory:
        ready = Path(directory) / destination.name
        copytree(source, ready, symlinks=True)
        require_absent(destination)
        ready.replace(destination)


def reject_symlink(path):
    if path.is_symlink():
        raise ValueError(f"seed contains a symlink: {path}")


def select_cache(downloads, cache, copied):
    for path in downloads.rglob("*"):
        reject_symlink(path)
    files, skipped = [], []
    for path in downloads.iterdir():
        if copied and path.name == cache and path.is_dir():
            for child in path.iterdir():
                if CACHE_NAMES[cache].fullmatch(child.name) and child.is_file():
                    files.append(child)
                else:
                    skipped.append(child.relative_to(downloads).as_posix())
        else:
            skipped.append(path.name)
    return files, skipped


def list_prefix(executable, prefix):
    command = storage_command(executable, "ls", "--verbosity=error", prefix)
    result = subprocess.run(command, capture_output=True, encoding="utf-8")
    if result.returncode == 0:
        return [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if missing_part(result.stderr, prefix):
        print(f"Seed part missing, skipping {prefix}", flush=True)
        return None
    raise ValueError(f"could not list seed prefix {prefix}: {result.stderr.strip()}")


def select_horizons_urls(source, cache, listed):
    source_prefix = f"{source}/"
    cache_prefix = f"{source}/{cache}/"
    selected, skipped = [], []
    for raw_entry in listed:
        entry = raw_entry.strip()
        if not entry or entry == cache_prefix or entry == cache_prefix.rstrip("/"):
            continue
        if not entry.startswith(source_prefix):
            skipped.append(entry)
            continue
        rel = entry[len(source_prefix):]
        if is_forbidden_horizons_seed_path(rel) or rel.endswith("/") or not entry.startswith(cache_prefix):
            skipped.append(rel.rstrip("/"))
            continue
        if any(pattern.fullmatch(rel) for pattern in HORIZONS_SEED_ALLOWLIST_PATTERNS):
            selected.append((entry, Path(rel)))
        else:
            skipped.append(rel)
    return selected, skipped


def _unique_json_pairs(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"Duplicate JSON key: {key}")
        out[key] = value
    return out


def _verify_mpcorb_snapshot_pair(data_path, meta_path, expected_sha256):
    for path in (data_path, meta_path):
        reject_symlink(path)
        if not path.is_file():
            raise ValueError(f"seed snapshot is not a regular file: {path}")
    info = json.loads(meta_path.read_text(encoding="utf-8"), object_pairs_hook=_unique_json_pairs)
    with data_path.open("rb") as stream:
        observed_sha = hashlib.file_digest(stream, "sha256").hexdigest()
    if (not isinstance(info, dict) or info.get("file") != "MPCORB.DAT.gz"
            or info.get("sha256") != expected_sha256 or observed_sha != expected_sha256
            or type(info.get("bytes")) is not int or data_path.stat().st_size != info["bytes"]):
        raise ValueError(f"seed MPCORB snapshot failed SHA-256 verification: {expected_sha256}")
    return info


def restore_mpcorb_snapshot(mpcorb_sha256, folder, *, bucket=BUCKET):
    """Restore content-addressed (MPCORB.DAT.gz, mpcorb.json) into a fresh folder with SHA-256 check."""
    from cat1 import fetch_routed

    if not isinstance(mpcorb_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", mpcorb_sha256):
        raise ValueError(f"invalid MPCORB snapshot SHA-256: {mpcorb_sha256!r}")
    require_absent(folder)
    executable = gcloud()
    snap_prefix = f"{bucket}/{HORIZONS_MPCORB_SNAPSHOTS_PREFIX}{mpcorb_sha256}"
    folder.parent.mkdir(parents=True, exist_ok=True)
    with fetch_routed.private_workspace(folder, prefix="seed-mpcorb-") as directory:
        stage = Path(directory) / "install"
        stage.mkdir()
        targets = [stage / name for name in MPCORB]
        copied = [copy_part(executable, f"{snap_prefix}/{path.name}", path) for path in targets]
        if not all(copied):
            raise ValueError(f"content-addressed MPCORB snapshot incomplete: {snap_prefix}")
        info = _verify_mpcorb_snapshot_pair(targets[0], targets[1], mpcorb_sha256)
        publish_directory(stage, folder)
    return info


def seed_folder(url, folder, *, mpcorb_snapshot_sha256=None):
    from cat1 import fetch_routed

    require_absent(folder)
    executable = gcloud()
    source = f"{url}/{folder.name}"
    cache = CACHE_DIRS[folder.name]
    folder.parent.mkdir(parents=True, exist_ok=True)
    # Keep partial downloads outside the folders that rebuild.sh saves on exit.
    with fetch_routed.private_workspace(folder, prefix=f"seed-{folder.name}-") as directory:
        scratch = Path(directory)
        downloads, staging = scratch / "downloads", scratch / "install"
        downloads.mkdir()
        staging.mkdir()
        if folder.name == "moving":
            # List-first seeding for Horizons: zero recursive copy, zero content reads on forbidden names.
            listed = list_prefix(executable, f"{source}/{cache}/")
            files, skipped = [], []
            if listed is not None:
                selected, skipped = select_horizons_urls(source, cache, listed)
                for obj_url, relative in selected:
                    if is_forbidden_horizons_seed_path(relative.as_posix()):
                        raise ValueError(f"refusing forbidden Horizons seed member: {relative}")
                    target = downloads / relative
                    target.parent.mkdir(parents=True, exist_ok=True)
                    if copy_part(executable, obj_url, target):
                        reject_symlink(target)
                        if not target.is_file():
                            raise ValueError(f"seed cache file is not a regular file: {target}")
                        files.append((target, relative))
                if not files:
                    print(f"Seed part has no usable files, skipping {source}/{cache}/", flush=True)
        else:
            copied = copy_part(executable, f"{source}/{cache}/", downloads, recursive=True)
            cache_files, skipped = select_cache(downloads, cache, copied)
            files = [(path, path.relative_to(downloads)) for path in cache_files]
            if copied and not files:
                print(f"Seed part has no usable files, skipping {source}/{cache}/", flush=True)
        if folder.name == "moving":
            snapshot = [scratch / name for name in MPCORB]
            if mpcorb_snapshot_sha256 is not None:
                if not isinstance(mpcorb_snapshot_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", mpcorb_snapshot_sha256):
                    raise ValueError(f"invalid MPCORB snapshot SHA-256: {mpcorb_snapshot_sha256!r}")
                snap_source = f"{BUCKET}/{HORIZONS_MPCORB_SNAPSHOTS_PREFIX}{mpcorb_snapshot_sha256}"
                copied = [copy_part(executable, f"{snap_source}/{path.name}", path) for path in snapshot]
                if not all(copied):
                    raise ValueError(f"content-addressed MPCORB snapshot incomplete: {snap_source}")
                _verify_mpcorb_snapshot_pair(snapshot[0], snapshot[1], mpcorb_snapshot_sha256)
                for path in snapshot:
                    files.append((path, Path(path.name)))
            else:
                copied = [copy_part(executable, f"{source}/{path.name}", path) for path in snapshot]
                for path in snapshot:
                    reject_symlink(path)
                # The snapshot reader needs both files or neither.
                if all(copied):
                    for path in snapshot:
                        if not path.is_file():
                            raise ValueError(f"seed snapshot is not a regular file: {path}")
                        files.append((path, Path(path.name)))
                else:
                    skipped.extend(path.name for path in snapshot if path.exists())
                    if any(copied):
                        print("Seed MPCORB snapshot incomplete, skipping both files", flush=True)

        entries = []
        for path, relative in files:
            with path.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            entries.append((relative.as_posix(), digest))
            target = staging / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            path.replace(target)
        # Hash compact JSON of sorted (relative path, file SHA-256) pairs, encoded as UTF-8.
        listing = json.dumps(sorted(entries), separators=(",", ":")).encode("utf-8")
        manifest = dict(seed_from=url, file_count=len(entries), skipped_count=len(skipped),
                        sha256=hashlib.sha256(listing).hexdigest())
        record = staging / "seed.json"
        record.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        publish_directory(staging, folder)
    print(f"Seeded {folder.name} from {url}: {manifest['file_count']} files, SHA-256 {manifest['sha256']}, "
          f"{manifest['skipped_count']} skipped: {json.dumps(sorted(skipped))}", flush=True)


def calibration_pin(uri, digest):
    match = re.fullmatch(re.escape(BUCKET + "/") + r"(v1_release/[a-zA-Z0-9._=/+-]+)(?:#([1-9][0-9]*))?", uri)
    if not match or any(part in ("", ".", "..") for part in match[1].split("/")):
        raise ValueError("Calibration URI must name an object under the private v1_release prefix")
    if not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ValueError("Calibration SHA-256 must be 64 lowercase hexadecimal characters")
    return dict(uri=uri, sha256=digest)


def download_calibration(pin, *protected):
    from cat1 import fetch_routed

    with fetch_routed.private_workspace(*protected, prefix="calibration-download-") as directory:
        path = Path(directory) / artefacts.CALIBRATION_RECEIPT.name
        if not copy_part(gcloud(), pin["uri"], path):
            raise ValueError("Pinned calibration receipt is missing")
        reject_symlink(path)
        return path.read_bytes()


def _download_pinned_json(pin, filename, *protected):
    from cat1 import fetch_routed

    with fetch_routed.private_workspace(*protected, prefix="tier-cal-download-") as directory:
        path = Path(directory) / filename
        if not copy_part(gcloud(), pin["uri"], path):
            raise ValueError(f"Pinned {filename} is missing: {pin['uri']}")
        reject_symlink(path)
        raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != pin["sha256"]:
        raise ValueError(f"Pinned {filename} SHA-256 mismatch")
    try:
        parsed = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_json_pairs)
    except (UnicodeDecodeError, ValueError) as exc:
        raise ValueError(f"Pinned {filename} is not valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"Pinned {filename} must be a JSON object")
    return raw, parsed


def check_tier_calibration(approval_pin, per_bin_pin, *protected):
    """Download and verify pinned calibration approval and per-bin receipt JSON files."""
    app_raw, app_obj = _download_pinned_json(approval_pin, "approval.json", *protected)
    pb_raw, _ = _download_pinned_json(per_bin_pin, "per_bin.json", *protected)
    if app_obj.get("per_bin_sha256") != per_bin_pin["sha256"]:
        raise ValueError("Pinned calibration approval per_bin_sha256 does not match CALIBRATION_PER_BIN_SHA256")
    return app_raw, pb_raw


def install_tier_calibration(destination, approval_pin, per_bin_pin):
    """Install verified approval.json and per_bin.json create-only into destination."""
    from cat1 import fetch_routed

    dest = Path(destination)
    require_absent(dest)
    app_raw, pb_raw = check_tier_calibration(approval_pin, per_bin_pin, dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    with fetch_routed.private_workspace(dest, prefix="tier-cal-install-") as directory:
        stage = Path(directory) / "tier_calibration"
        stage.mkdir()
        (stage / "approval.json").write_bytes(app_raw)
        (stage / "per_bin.json").write_bytes(pb_raw)
        publish_directory(stage, dest)


def stage_runlist(destination, *, uri=RUNLIST_URI):
    """Download and verify the pinned release run list through cat1.dza_runlist.read."""
    from cat1 import dza_runlist, fetch_routed

    dest = Path(destination)
    if dest.name not in dza_runlist.RUNLIST_NAMES:
        raise ValueError(f"Run-list destination must end in one of {sorted(dza_runlist.RUNLIST_NAMES)}: {dest}")
    require_absent(dest)
    pin = calibration_pin(uri, dza_runlist.RUNLIST_SHA256)
    dest.parent.mkdir(parents=True, exist_ok=True)
    with fetch_routed.private_workspace(dest, prefix="seed-runlist-") as directory:
        staged = Path(directory) / dest.name
        if not copy_part(gcloud(), pin["uri"], staged):
            raise ValueError(f"Pinned release run list is missing: {pin['uri']}")
        reject_symlink(staged)
        verified = dza_runlist.read(staged, require_old_table=True)
        if verified.sha256 != dza_runlist.RUNLIST_SHA256:
            raise ValueError("Pinned release run-list SHA-256 mismatch")
        # atomic-publication: dest
        with TemporaryDirectory(prefix=".runlist-publish-", dir=dest.parent) as pub:
            ready = Path(pub) / dest.name
            copyfile(staged, ready)
            require_absent(dest)
            ready.replace(dest)
    return verified


def check_restored_tests(data, digest, settings):
    path = data / "tests/tests.parquet"
    if not path.is_file():
        return
    af_active = settings.k5 is not None
    artefacts.check_test_calibration(data, digest, settings)
    for row in pq.read_table(path, columns=["test_number", "result", "reason"]).to_pylist():
        number = row["test_number"]
        if number not in range(1, len(artefacts.NAMES) + 1) or not valid_test_result(number, row["result"], settings):
            raise ValueError(f"Unexpected restored {row['result']} outcome for Test {number} in {path}")
        if row["result"] == config.NOT_CALIBRATED:
            continue
        if number != 5:
            continue
        inactive = row["result"] == artefacts.NOT_TESTABLE and (row["reason"] or "").startswith(artefacts.AF_INACTIVE)
        if inactive == af_active:
            raise ValueError(f"Restored Test 5 activity does not match the calibration receipt in {path}")


TESTS_OVERRIDE_PREFIXES = ("tests/", "calibration/")


def restore_controls(url, data, *, calibration=None, tests_from=None):
    """Install the exact downstream inputs together, or leave D absent."""
    # The private storage helpers also use this module's missing-object classifier.
    from cat1 import controls, fetch_routed
    from cat1.fetch_esa_full import CloudStore, verify_object

    if tests_from is not None:
        if calibration is None:
            raise ValueError("--tests-from requires a pinned calibration receipt")
        if not re.fullmatch(re.escape(RUNS) + r"[a-zA-Z0-9][a-zA-Z0-9._-]*/out/?", tests_from):
            raise ValueError(f"TESTS_FROM must be {RUNS}<run>/out")
        tests_from = tests_from.rstrip("/")
    require_absent(data)
    executable = gcloud()
    data.parent.mkdir(parents=True, exist_ok=True)
    with fetch_routed.private_workspace(data, prefix="seed-controls-") as directory:
        stage = Path(directory) / "data"
        downloads = Path(directory) / "downloads"
        entries = []
        def copy(name, required, digest=None):
            path = downloads / name
            path.parent.mkdir(parents=True, exist_ok=True)
            base_url = tests_from if (tests_from is not None and name.startswith(TESTS_OVERRIDE_PREFIXES)) else url
            if not copy_part(executable, f"{base_url}/{name}", path):
                if required:
                    raise ValueError(f"seed through controls is missing {name}")
                return
            reject_symlink(path)
            if not path.is_file():
                raise ValueError(f"seed product is not a regular file: {name}")
            with path.open("rb") as stream:
                observed = hashlib.file_digest(stream, "sha256").hexdigest()
            if digest is not None and observed != digest:
                raise ValueError(f"seed bucket provenance digest mismatch: {name}")
            target = stage / name
            target.parent.mkdir(parents=True, exist_ok=True)
            path.replace(target)
            entries.append((name, observed))

        bucket = CloudStore(executable=executable)
        stage.mkdir()
        for name in CONTROL_LINK_FILES:
            observed = bucket.observe(f"{url}/{name}")
            if observed.size > 1024 * 1024:
                raise ValueError(f"seed link control exceeds byte limit: {name}")
            body = verify_object(observed, observed, read=bucket.stream)
            (stage / name).write_bytes(body)
            entries.append((name, hashlib.sha256(body).hexdigest()))
        link_approval.require_saved_decision(*(stage / name for name in CONTROL_LINK_FILES),
                                             repo=Path.cwd(), code_root=Path(__file__).resolve().parents[1])
        for name in (*CONTROL_SEED_REQUIRED[len(CONTROL_LINK_FILES):], *CONTROL_SEED_OPTIONAL):
            copy(name, name in CONTROL_SEED_REQUIRED)
        settings, digest = artefacts.read_calibration(stage, expected=calibration)
        artefacts.require_class_calibration(settings, digest)
        for root in (stage, *(stage / "controls" / kind for kind in ("positive", "negative"))):
            check_restored_tests(root, digest, settings)
        for log in (stage / name for name in CONTROL_SEED_REQUIRED if name.endswith("/esa/log.parquet")
                    or name == "esa/log.parquet"):
            for name, digest in provenance_manifests(log):
                copy((log.parent / name).relative_to(stage).as_posix(), True, digest)
        if tests_from is not None:
            calibration_receipt.check_pipeline_provenance(stage)
        summaries = [json.loads((stage / f"controls/{kind}/summary.json").read_text(encoding="utf-8"))
                     for kind in ("positive", "negative")]
        if any(not isinstance(summary, dict) or type(summary.get("complete")) is not bool for summary in summaries):
            raise ValueError("seed control summaries must record whether each cohort is complete")
        controls.read_scan_recurrence_counts(summaries[1])
        negative_schema = pq.read_schema(stage / "controls/negative/sample.parquet")
        if any(name not in negative_schema.names or negative_schema.field(name).type != controls.SAMPLE_SCHEMA.field(name).type
               for name in ("target_distinct_scans", "target_recurrence")):
            raise ValueError("Seed negative-control sample lacks the joint scan and recurrence targets")
        listing = json.dumps(sorted(entries), separators=(",", ":")).encode("utf-8")
        record = dict(seed_from=url, file_count=len(entries), sha256=hashlib.sha256(listing).hexdigest(),
                      controls_complete=all(summary["complete"] for summary in summaries))
        provenance = stage / "seed_controls"
        provenance.mkdir()
        (provenance / "seed.json").write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        publish_directory(stage, data)
    print(f"Restored {len(entries)} pre-classifier inputs from {url}: SHA-256 {record['sha256']}", flush=True)
    return 0 if record["controls_complete"] else 1


def _validate_seed_url(url, *, allow_probe=False):
    if not isinstance(url, str):
        raise ValueError(f"SEED_FROM must be {RUNS}<run>/out")
    if re.fullmatch(re.escape(RUNS) + r"[a-zA-Z0-9][a-zA-Z0-9._-]*/out/?", url):
        return url.rstrip("/")
    if allow_probe and re.fullmatch(
            re.escape(PROBE_RUNS_PREFIX) + r"[a-zA-Z0-9][a-zA-Z0-9._-]*(?:/[a-zA-Z0-9][a-zA-Z0-9._-]*)?/out/?",
            url):
        return url.rstrip("/")
    raise ValueError(f"SEED_FROM must be {RUNS}<run>/out")


def _verify_stage1_provenance(stage):
    """Verify Stage 1 events/summary.json outputs, phot batches, and every Stage 1 input digest (including G8 af/ast)."""
    stage1 = calibration_receipt.verify_events_outputs(stage)
    ev_inputs = stage1["provenance"]["inputs"]
    stage1_required = {"candidates", "esa_phot", "esa_phot_batches"}
    if not isinstance(ev_inputs, dict) or not stage1_required <= set(ev_inputs):
        raise ValueError("Phase 1 seed events/summary.json missing required Stage 1 input digests")
    for key in stage1_required:
        sha, _ = calibration_receipt.validate_digest_entry(ev_inputs[key], key)
        if sha is None:
            raise ValueError(f"Phase 1 seed Stage 1 input {key} cannot have sha256=null")
    for key, rel_path in calibration_receipt.STAGE1_INPUT_PATHS.items():
        if key not in ev_inputs:
            continue
        expected_sha, _ = calibration_receipt.validate_digest_entry(ev_inputs[key], key)
        path = calibration_receipt.checked_regular_file(stage, rel_path, f"Stage 1 {key}")
        if expected_sha is None:
            if path is not None:
                raise ValueError(f"Phase 1 seed {rel_path} present on disk but sha256=null in events/summary.json")
        else:
            if path is None:
                raise ValueError(f"Phase 1 seed missing {rel_path} required by events/summary.json")
            if calibration_receipt.file_sha256(path) != expected_sha:
                raise ValueError(f"Phase 1 seed {rel_path} SHA-256 mismatch against events/summary.json ({key})")
    for name in ("lightcurve", "marked"):
        rows = pq.read_table(stage / f"events/{name}.parquet", columns=["source_id", "origin"]).to_pylist()
        calibration_receipt.require_bulk_lightcurve_origins(rows)
    phot_batches = calibration_receipt.verify_phot_batches(stage)
    if phot_batches["phot_parquet_sha256"] != ev_inputs["esa_phot"]["sha256"]:
        raise ValueError("Phase 1 seed esa/phot.parquet SHA-256 differs from events/summary.json")
    if phot_batches["phot_batches_sha256"] != ev_inputs["esa_phot_batches"]["sha256"]:
        raise ValueError(f"Phase 1 seed esa/{calibration_receipt.PHOT_BATCHES} SHA-256 differs from events/summary.json")
    cand_summary = json.loads(
        (stage / "candidates/summary.json").read_text(encoding="utf-8"),
        object_pairs_hook=_unique_json_pairs,
    )
    t4_expected = cand_summary.get("test4_reference_sha256")
    if not isinstance(t4_expected, str) or not re.fullmatch(r"[a-f0-9]{64}", t4_expected):
        raise ValueError("Phase 1 seed candidates/summary.json missing valid test4_reference_sha256")
    if calibration_receipt.file_sha256(stage / "candidates/test4_reference.parquet") != t4_expected:
        raise ValueError("Phase 1 seed candidates/test4_reference.parquet SHA-256 mismatch")
    return stage1, cand_summary


# Rule 28 technical: h6p2bridge_1212b.sh:104-114 and RELEASE_REGISTER.md:684
# ("247 restored through moving"). One historical RELEASE only, never a version range.
_H6P1G_FIXED = dict(
    kind="H6P1G_MOVING_COMPATIBILITY", run_class="RELEASE",
    producer_sha="a28cff35de0a50a8ad808ee8b2e0e3a7383b2350",
    seed_from="gs://your-gcs-bucket/v1_release/runs/"
              "h6p1g-phase1-1212-20261212T083322.746409941Z-a28cff35/out",
    manifest_generation=1797074181779678,
    manifest_sha256="e340983b7b94b4bedad591b65090aab316ffcdb7761726b6d04646c2717f4454",
    file_count=247,
    restore_sha256="1381601d5caf8ffba71a4be9c4ab944850bf2e03ab699874770b578d8c5027fb",
)


def _h6p1g_admission(url, manifest_sha256, reader, run_class, path, pin):
    """Verify the independently pinned decision, never derive trust from the seed."""
    import os
    from tools.run_class import _loads_strict, verify_release_ledger

    if path is None and pin is None:
        if any(k in os.environ for k in ("H6P1G_COMPATIBILITY", "H6P1G_COMPATIBILITY_SHA256")):
            raise ValueError("Missing H6P1G compatibility arguments")
        return None
    fixed = _H6P1G_FIXED
    if (url != fixed["seed_from"] or manifest_sha256 != fixed["manifest_sha256"]
            or run_class != fixed["run_class"] or run_class != os.environ.get("RUN_CLASS")
            or os.environ.get("REBUILD_FROM_MOVING") != "1"
            or not isinstance(reader, str) or not COMMIT_OID_RE.fullmatch(reader)
            or reader != os.environ.get("WORK_CODE_SHA") or reader == fixed["producer_sha"]
            or not isinstance(pin, str) or not re.fullmatch("[a-f0-9]{64}", pin)
            or pin != os.environ.get("H6P1G_COMPATIBILITY_SHA256")
            or not isinstance(path, Path) or not path.is_absolute()
            or str(path) != os.environ.get("H6P1G_COMPATIBILITY")
            or not path.is_file() or path.is_symlink() or path.resolve(strict=True) != path):
        raise ValueError("H6P1G is restricted to the bound RELEASE successor")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != pin:
        raise ValueError("H6P1G compatibility digest mismatch")
    doc = _loads_strict(raw)
    _check_h6p1g_fields(doc, reader)
    verify_release_ledger(Path(__file__).resolve().parents[1], head_sha=reader)
    return dict(doc, compatibility_sha256=pin)


def _check_h6p1g_fields(doc, reader):
    fixed = _H6P1G_FIXED
    if (type(doc) is not dict or set(doc) != set(fixed) | {"reader_sha", "compatible", "evidence_sha256"}
            or any(type(doc[k]) is not type(v) or doc[k] != v for k, v in fixed.items())
            or doc["reader_sha"] != reader or doc["compatible"] is not True
            or type(doc["evidence_sha256"]) is not str
            or not re.fullmatch("[a-f0-9]{64}", doc["evidence_sha256"])):
        raise ValueError("H6P1G incompatible or incomplete producer evidence")


def _h6p1g_object(observed):
    # cat1/fetch_esa_full.py:542-560 ObjectPin stores the generation as decimal text.
    if (observed.uri != _H6P1G_FIXED["seed_from"] + "/" + RUN_MANIFEST_NAME
            or type(observed.generation) is not str
            or observed.generation != str(_H6P1G_FIXED["manifest_generation"])):
        raise ValueError("H6P1G manifest generation or URI mismatch")


def _h6p1g_inventory(entries, digest):
    if (len(entries) != _H6P1G_FIXED["file_count"]
            or len({name for name, _ in entries}) != len(entries)
            or digest != _H6P1G_FIXED["restore_sha256"]):
        raise ValueError("H6P1G restore inventory mismatch")


def restore_moving(url, data, *, manifest_sha256, expected_code_sha, expected_run_class,
                   h6p1g_compatibility=None, h6p1g_compatibility_sha256=None):
    """Restore verified Phase 1 outputs (candidates through moving) bound to code_sha and G8 inputs."""
    from cat1 import dza_runlist, fetch_routed
    from cat1.fetch_esa_full import CloudStore, verify_object

    if not isinstance(manifest_sha256, str) or not re.fullmatch(r"[a-f0-9]{64}", manifest_sha256):
        raise ValueError("Phase 2 seed requires a 64-hex manifest_sha256")
    if not isinstance(expected_code_sha, str) or not COMMIT_OID_RE.fullmatch(expected_code_sha):
        raise ValueError("Phase 2 seed requires a valid expected_code_sha (40 or 64 hex)")
    run_class = validate_run_class(expected_run_class)
    admission = _h6p1g_admission(url, manifest_sha256, expected_code_sha, run_class,
                                h6p1g_compatibility, h6p1g_compatibility_sha256)
    # code_sha is the producer in the original manifest and restore listing only.
    code_sha = expected_code_sha if admission is None else admission["producer_sha"]
    url = _validate_seed_url(url, allow_probe=(run_class == "PROBE"))
    require_absent(data)
    executable = gcloud()
    data.parent.mkdir(parents=True, exist_ok=True)
    with fetch_routed.private_workspace(data, prefix="seed-moving-") as directory:
        stage = Path(directory) / "data"
        downloads = Path(directory) / "downloads"
        stage.mkdir()
        bucket = CloudStore(executable=executable)
        observed_manifest = bucket.observe(f"{url}/{RUN_MANIFEST_NAME}")
        if admission is not None:
            _h6p1g_object(observed_manifest)
            # launch_h6p2.sh:92-95. Also verify the actual successful worker exit here.
            exit_pin = bucket.observe(url.removesuffix("/out") + "/exit_code.txt")
            if (exit_pin.generation != "1797074201764280" or exit_pin.size != len(b"0\n")
                    or verify_object(exit_pin, exit_pin, read=bucket.stream) != b"0\n"):  # h6proof42_1212.py:130
                raise ValueError("H6P1G missing successful completion")
        if observed_manifest.size > PHASE1_MANIFEST_MAX_BYTES:
            raise ValueError(f"Phase 1 {RUN_MANIFEST_NAME} exceeds byte limit")
        manifest_raw = verify_object(observed_manifest, observed_manifest, read=bucket.stream)
        if hashlib.sha256(manifest_raw).hexdigest() != manifest_sha256:
            raise ValueError(f"Phase 1 {RUN_MANIFEST_NAME} SHA-256 mismatch against pinned SEED_MANIFEST_SHA256")
        if run_class == "RELEASE":
            manifest = require_release_manifest_bytes(manifest_raw, source=f"{url}/{RUN_MANIFEST_NAME}")
        else:
            manifest = require_run_manifest_bytes(manifest_raw, source=f"{url}/{RUN_MANIFEST_NAME}")
        del manifest_raw
        expected_stamp = manifest_stamp(run_class)
        if manifest["run_class"] != expected_stamp:
            raise ValueError(
                f"Phase 1 seed run_class={manifest['run_class']!r} does not match expected {expected_stamp!r}"
            )
        if manifest["commit_sha"] is None or manifest["commit_sha"] != code_sha:
            raise ValueError(
                f"Phase 1 seed commit_sha={manifest['commit_sha']!r} does not match current code_sha={code_sha!r}"
            )
        manifest_files = manifest["files"]
        missing_required = [name for name in MOVING_SEED_REQUIRED if name not in manifest_files]
        if missing_required:
            raise ValueError(f"Phase 1 seed manifest missing required file(s): {missing_required}")

        entries = []
        entry_map = {}

        def copy_checked(name, *, extra_digest=None):
            meta = manifest_files.get(name)
            if meta is None:
                raise ValueError(f"Phase 1 seed file not listed in {RUN_MANIFEST_NAME}: {name}")
            path = downloads / name
            path.parent.mkdir(parents=True, exist_ok=True)
            if not copy_part(executable, f"{url}/{name}", path):
                raise ValueError(f"Phase 1 seed is missing {name}")
            reject_symlink(path)
            if not path.is_file():
                raise ValueError(f"Phase 1 seed product is not a regular file: {name}")
            size = path.stat().st_size
            with path.open("rb") as stream:
                observed = hashlib.file_digest(stream, "sha256").hexdigest()
            if size != meta["bytes"] or observed != meta["sha256"]:
                raise ValueError(f"Phase 1 seed manifest digest/size mismatch: {name}")
            if extra_digest is not None and observed != extra_digest:
                raise ValueError(f"Phase 1 seed bucket provenance digest mismatch: {name}")
            target = stage / name
            target.parent.mkdir(parents=True, exist_ok=True)
            path.replace(target)
            entries.append((name, observed))
            entry_map[name] = observed

        for name in CONTROL_LINK_FILES:
            meta = manifest_files[name]
            observed = bucket.observe(f"{url}/{name}")
            if observed.size > 1024 * 1024:
                raise ValueError(f"seed link control exceeds byte limit: {name}")
            body = verify_object(observed, observed, read=bucket.stream)
            digest = hashlib.sha256(body).hexdigest()
            if len(body) != meta["bytes"] or digest != meta["sha256"]:
                raise ValueError(f"Phase 1 seed manifest digest/size mismatch: {name}")
            (stage / name).write_bytes(body)
            entries.append((name, digest))
            entry_map[name] = digest
        link_approval.require_saved_decision(*(stage / name for name in CONTROL_LINK_FILES),
                                             repo=Path.cwd(), code_root=Path(__file__).resolve().parents[1])

        for name in MOVING_SEED_REQUIRED[len(CONTROL_LINK_FILES):]:
            copy_checked(name)
        for name in MOVING_SEED_OPTIONAL:
            if name in manifest_files:
                copy_checked(name)
        for name in sorted(manifest_files):
            if name.startswith("moving/horizons/"):
                rel = name.removeprefix("moving/")
                if not is_forbidden_horizons_seed_path(rel) and any(
                        p.fullmatch(rel) for p in HORIZONS_SEED_ALLOWLIST_PATTERNS):
                    copy_checked(name)
        for name, digest in provenance_manifests(stage / "esa/log.parquet"):
            copy_checked(f"esa/{name}", extra_digest=digest)
        del manifest, manifest_files

        listing = json.dumps(
            dict(commit_sha=code_sha, manifest_sha256=manifest_sha256, entries=sorted(entries)),
            separators=(",", ":"), sort_keys=True,
        ).encode("utf-8")
        restored = hashlib.sha256(listing).hexdigest()
        if admission is not None:
            _h6p1g_inventory(entries, restored)
        _, cand_summary = _verify_stage1_provenance(stage)
        if run_class == "RELEASE" and cand_summary.get("runlist_sha256") != dza_runlist.RUNLIST_SHA256:
            raise ValueError("Phase 1 seed candidates/summary.json runlist_sha256 does not match frozen RELEASE run list")

        g8_keys = sorted(
            k for k in entry_map
            if k in set(calibration_receipt.STAGE1_INPUT_PATHS.values())
            or k in {"esa/log.parquet", "events/summary.json"}
            or k.startswith("esa/bucket_provenance/")
        )
        g8_listing = json.dumps([[k, entry_map[k]] for k in g8_keys], separators=(",", ":")).encode("utf-8")
        record = dict(
            seed_from=url,
            commit_sha=code_sha,
            run_class=expected_stamp,
            manifest_sha256=manifest_sha256,
            g8_inputs_sha256=hashlib.sha256(g8_listing).hexdigest(),
            file_count=len(entries),
            sha256=restored,
        )
        if admission is not None:
            record["h6p1g_compatibility"] = dict(admission, exit_generation=exit_pin.generation)
        provenance = stage / "seed_moving"
        provenance.mkdir()
        (provenance / "seed.json").write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        publish_directory(stage, data)
    print(f"Restored {len(entries)} Phase 1 inputs from {url}: SHA-256 {record['sha256']} "
          f"(commit {code_sha[:12]}, g8_inputs {record['g8_inputs_sha256'][:12]})", flush=True)
    return 0


def restore_novelty_inputs(url, data):
    """Stage the roster, astrometry and its bucket receipts for the standalone snapshot job."""
    from cat1 import fetch_routed

    require_absent(data)
    executable = gcloud()
    data.parent.mkdir(parents=True, exist_ok=True)
    with fetch_routed.private_workspace(data, prefix="seed-novelty-") as directory:
        stage = Path(directory) / "data"
        for name in NOVELTY_INPUTS:
            path = stage / name
            path.parent.mkdir(parents=True, exist_ok=True)
            if not copy_part(executable, f"{url}/{name}", path):
                raise ValueError(f"snapshot seed is missing {name}")
            reject_symlink(path)
            if not path.is_file():
                raise ValueError(f"snapshot seed product is not a regular file: {name}")
        publish_directory(stage, data)


def restore_step_inputs(url, data, step, *, calibration=None):
    """Restore only the verified upstream products needed for a sharded per-source step."""
    from cat1 import fetch_routed

    if step not in PER_SOURCE_SEED_INPUTS:
        raise ValueError(f"Unknown per-source seed step: {step!r}")
    if calibration is not None and step != "artefacts":
        raise ValueError("calibration pin is only valid for sharded artefacts")
    if not re.fullmatch(re.escape(RUNS) + r"[a-zA-Z0-9][a-zA-Z0-9._-]*/out/?", url):
        raise ValueError(f"seed URL must be {RUNS}<run>/out")
    url = url.rstrip("/")
    require_absent(data)
    executable = gcloud()
    data.parent.mkdir(parents=True, exist_ok=True)
    required, optional = PER_SOURCE_SEED_INPUTS[step]
    cal_files = {artefacts.CALIBRATION_RECEIPT.as_posix(), artefacts.CALIBRATION_PIN.as_posix()}
    if calibration is not None:
        required = tuple(name for name in required if name not in cal_files)
    with fetch_routed.private_workspace(data, prefix=f"seed-{step}-") as directory:
        stage = Path(directory) / "data"
        stage.mkdir()
        for name in (*required, *optional):
            target = stage / name
            target.parent.mkdir(parents=True, exist_ok=True)
            if not copy_part(executable, f"{url}/{name}", target):
                if name in required:
                    raise ValueError(f"shard seed for {step} is missing {name}")
                continue
            reject_symlink(target)
            if not target.is_file():
                raise ValueError(f"seed product is not a regular file: {name}")
        if calibration is not None:
            content = download_calibration(calibration, data)
            artefacts.install_calibration(stage, content, calibration["sha256"], uri=calibration["uri"])
        esa_log = stage / "esa/log.parquet"
        if esa_log.is_file():
            for name, digest in provenance_manifests(esa_log):
                proof = stage / "esa" / name
                proof.parent.mkdir(parents=True, exist_ok=True)
                if not copy_part(executable, f"{url}/esa/{name}", proof):
                    raise ValueError(f"shard seed for {step} is missing esa/{name}")
                reject_symlink(proof)
                with proof.open("rb") as stream:
                    if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                        raise ValueError(f"seed bucket provenance digest mismatch: esa/{name}")
        publish_directory(stage, data)


def provenance_manifests(log):
    if "endpoint_attempts" not in pq.read_schema(log).names:
        return []
    routing = pq.read_table(log, columns=["endpoint_attempts"])["endpoint_attempts"].to_pylist()
    return manifests_from_routing(routing, log)


def manifests_from_routing(records, origin):
    """Validate compact bucket provenance references from log rows or embedded receipts."""
    manifests = {}
    for routing in records:
        if not routing:
            continue
        for hop in json.loads(routing)["attempts"]:
            proof = hop.get("staged_files")
            if hop.get("endpoint") != "bucket" or not isinstance(proof, dict):
                continue
            digest = proof.get("sha256")
            name = proof.get("manifest")
            if not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest) or (
                    name != f"bucket_provenance/{digest}.json"):
                raise ValueError(f"Invalid bucket provenance reference in {origin}")
            manifests[name] = digest
    return sorted(manifests.items())


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--through-controls", action="store_true", help="restore into a fresh pipeline data root")
    mode.add_argument("--through-moving", action="store_true", help="restore verified Phase 1 outputs (candidates through moving)")
    mode.add_argument("--for-novelty-snapshot", action="store_true", help="restore the roster, astrometry and receipts")
    mode.add_argument("--install-calibration", type=Path, metavar="DATA", help="install a verified calibration receipt")
    mode.add_argument("--check-calibration", action="store_true", help="verify a pinned receipt without installing it")
    mode.add_argument("--install-tier-calibration", type=Path, metavar="DIR", help="install verified approval and per-bin files")
    mode.add_argument("--check-tier-calibration", action="store_true", help="verify pinned approval and per-bin files")
    mode.add_argument("--stage-runlist", type=Path, metavar="DEST", help="stage and verify the pinned release run list")
    parser.add_argument("--calibration-uri")
    parser.add_argument("--calibration-sha256")
    parser.add_argument("--tests-from")
    parser.add_argument("--manifest-sha256")
    parser.add_argument("--expected-code-sha")
    parser.add_argument("--expected-run-class")
    parser.add_argument("--h6p1g-compatibility", type=Path)
    parser.add_argument("--h6p1g-compatibility-sha256")
    parser.add_argument("--validate-only", action="store_true")
    parser.add_argument("--approval-uri")
    parser.add_argument("--approval-sha256")
    parser.add_argument("--per-bin-uri")
    parser.add_argument("--per-bin-sha256")
    parser.add_argument("--mpcorb-snapshot-sha256")
    parser.add_argument("seed_from", nargs="?")
    parser.add_argument("folder", type=Path, nargs="?", help="local esa or moving folder, omit to validate only")
    args = parser.parse_args(argv)
    compat = args.h6p1g_compatibility
    compat_pin = args.h6p1g_compatibility_sha256
    if (compat is not None or compat_pin is not None) and (
            not args.through_moving or args.mpcorb_snapshot_sha256 is not None):
        parser.error("H6P1G compatibility requires only --through-moving")
    if (args.calibration_uri is None) != (args.calibration_sha256 is None):
        parser.error("--calibration-uri and --calibration-sha256 must be supplied together")
    calibration_only = args.check_calibration or args.install_calibration is not None
    pin = None
    if args.calibration_uri is not None:
        if not (calibration_only or args.through_controls):
            parser.error("Calibration options require --check-calibration, --install-calibration or --through-controls")
        try:
            pin = calibration_pin(args.calibration_uri, args.calibration_sha256)
        except ValueError as exc:
            parser.error(str(exc))
    tier_cal_only = args.check_tier_calibration or args.install_tier_calibration is not None
    tier_cal_vals = (args.approval_uri, args.approval_sha256, args.per_bin_uri, args.per_bin_sha256)
    if any(v is not None for v in tier_cal_vals) and not all(v is not None for v in tier_cal_vals):
        parser.error("--approval-uri, --approval-sha256, --per-bin-uri and --per-bin-sha256 must be supplied together")
    if tier_cal_only:
        if not all(v is not None for v in tier_cal_vals) or args.seed_from is not None or pin is not None:
            parser.error("Tier calibration check or install requires only the approval and per-bin URI/SHA-256 pins")
        try:
            app_pin = calibration_pin(args.approval_uri, args.approval_sha256)
            pb_pin = calibration_pin(args.per_bin_uri, args.per_bin_sha256)
            if args.check_tier_calibration:
                check_tier_calibration(app_pin, pb_pin)
            else:
                install_tier_calibration(args.install_tier_calibration, app_pin, pb_pin)
        except (OSError, ValueError) as exc:
            print(f"seed_run: {exc}", file=sys.stderr)
            return 2
        return 0
    if args.stage_runlist is not None:
        if args.seed_from is not None or pin is not None or any(v is not None for v in tier_cal_vals):
            parser.error("--stage-runlist takes only a destination path")
        try:
            verified = stage_runlist(args.stage_runlist)
            print(json.dumps(dict(sha256=verified.sha256, raw_rows=verified.raw_rows,
                                  distinct_sources=len(verified.strata), candidates=len(verified.candidates)),
                             sort_keys=True))
        except (OSError, ValueError) as exc:
            print(f"seed_run: {exc}", file=sys.stderr)
            return 2
        return 0
    if calibration_only:
        if pin is None or args.seed_from is not None:
            parser.error("Calibration check or install requires only the calibration URI and SHA-256")
        try:
            content = download_calibration(pin, args.install_calibration)
            if args.check_calibration:
                artefacts.verify_calibration(content, pin["sha256"])
            else:
                artefacts.install_calibration(args.install_calibration, content, pin["sha256"], uri=pin["uri"])
        except (OSError, ValueError) as exc:
            print(f"seed_run: {exc}", file=sys.stderr)
            return 2
        return 0
    if args.through_moving:
        if pin is not None or args.tests_from is not None or any(v is not None for v in tier_cal_vals):
            parser.error("--through-moving cannot be combined with calibration pins or --tests-from")
        if not args.manifest_sha256 or not re.fullmatch(r"[a-f0-9]{64}", args.manifest_sha256):
            parser.error("--through-moving requires --manifest-sha256 (64 lowercase hex characters)")
        if not args.expected_code_sha or not COMMIT_OID_RE.fullmatch(args.expected_code_sha):
            parser.error("--through-moving requires --expected-code-sha (40 or 64 lowercase hex characters)")
        try:
            run_class = validate_run_class(args.expected_run_class)
            seed_url = _validate_seed_url(args.seed_from, allow_probe=(run_class == "PROBE"))
            if (compat is not None or compat_pin is not None) and args.seed_from != seed_url:
                raise ValueError("Expected exact H6P1G seed URI")
            if args.validate_only:
                _h6p1g_admission(args.seed_from, args.manifest_sha256, args.expected_code_sha,
                                 run_class, compat, compat_pin)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
        if args.validate_only:
            if args.folder is not None:
                parser.error("--validate-only does not accept a destination folder")
            return 0
        if args.folder is None:
            parser.error("--through-moving requires a data destination")
        try:
            return restore_moving(
                seed_url, args.folder,
                manifest_sha256=args.manifest_sha256,
                expected_code_sha=args.expected_code_sha,
                expected_run_class=run_class,
                **({"h6p1g_compatibility": compat, "h6p1g_compatibility_sha256": compat_pin}
                   if compat is not None or compat_pin is not None else {}),
            )
        except (OSError, ValueError) as exc:
            print(f"seed_run: {exc}", file=sys.stderr)
            return 2
    if args.manifest_sha256 is not None or args.validate_only or args.expected_code_sha is not None or args.expected_run_class is not None:
        parser.error("--manifest-sha256, --expected-code-sha, --expected-run-class and --validate-only require --through-moving")
    if args.seed_from is None or not re.fullmatch(re.escape(RUNS) + r"[a-zA-Z0-9][a-zA-Z0-9._-]*/out/?", args.seed_from):
        parser.error(f"SEED_FROM must be {RUNS}<run>/out")
    if args.tests_from is not None and (not args.through_controls or pin is None):
        parser.error("--tests-from requires --through-controls with --calibration-uri and --calibration-sha256")
    if args.through_controls or args.for_novelty_snapshot:
        if args.folder is None:
            parser.error("this seed mode requires a data destination")
        try:
            if args.for_novelty_snapshot:
                restore_novelty_inputs(args.seed_from.removesuffix("/"), args.folder)
                return 0
            return restore_controls(args.seed_from.removesuffix("/"), args.folder,
                                    calibration=pin, tests_from=args.tests_from)
        except (OSError, ValueError) as exc:
            print(f"seed_run: {exc}", file=sys.stderr)
            return 2
        except Exception:
            # Exit 1 means an installed seed with explicitly incomplete controls.
            traceback.print_exc()
            return 3
    if args.folder is not None:
        if args.folder.name not in CACHE_DIRS:
            parser.error("seed destination must end in esa or moving")
        try:
            seed_folder(args.seed_from.removesuffix("/"), args.folder,
                        mpcorb_snapshot_sha256=args.mpcorb_snapshot_sha256)
        except (OSError, ValueError) as exc:
            print(f"seed_run: {exc}", file=sys.stderr)
            return 1
    return 0
