"""Publish a dated novelty snapshot, publish a sealed VSX-only base, or stage a validated snapshot for offline use."""

if __name__ == "__main__":
    from cloud.novelty_snapshot import main

    raise SystemExit(main())

import argparse
import base64
from datetime import date
import json
from pathlib import Path
import hashlib
import re
import subprocess
import sys

import pyarrow.parquet as pq

from cat1 import egress, fetch_routed, novelty_store as store, snapshot_novelty
from cat1.fetch_esa_full import CloudStore, ObjectPin, verify_object
from cloud.atlas_job import ROOT as ATLAS_ROOT
from cloud.seed_run import missing_part, require_absent
from tools.backup_upload import BUCKET, CREATE_ONLY, gcloud, storage_command, storage_upload_env
from tools.backup_manifest import OutputMembers, check_output_members, publish_output


ROOT = f"{BUCKET}/v1_release/snapshots"
SIMBAD_LOCK = f"{ROOT}/simbad_query.lock.json"
LOCK_RECORD = "simbad_query.lock-receipt.json"
SIMBAD_LOCK_RECORD = f"{ROOT}/{LOCK_RECORD}"
DATE_PATTERN = r"[0-9]{4}-[0-9]{2}-[0-9]{2}"
# Attempt 1 under B_vsx_<version>/ holds a truncated vsx.dat and an INCOMPLETE.txt marker; never read it.
VSX_MIRROR = store.vsx_mirror_paths(ROOT)[0].rsplit("/", 1)[0]
# technical: the tag only names a fresh non-dated prefix; it never enters a released value.
VSX_BASE_TAG = r"[a-z0-9]{1,32}"


def snapshot_date(value):
    if not isinstance(value, str) or not re.fullmatch(DATE_PATTERN, value):
        raise ValueError("Expected a valid snapshot date in YYYY-MM-DD format")
    return date.fromisoformat(value).isoformat()


def list_objects(executable, pattern):
    command = storage_command(executable, "ls", pattern)
    result = subprocess.run(command, capture_output=True, encoding="utf-8")
    if result.returncode:
        # The SDK absence diagnostics are the same as for cp except for the command prefix.
        if missing_part(result.stderr.replace("(gcloud.storage.ls)", "(gcloud.storage.cp)"), pattern):
            return []
        raise ValueError(f"Cannot list novelty snapshots: {result.stderr.strip()}")
    urls = result.stdout.splitlines()
    if any(not url.startswith(ROOT + "/") for url in urls):
        raise ValueError("Unexpected novelty snapshot listing")
    return urls


def published_dates(executable):
    dates = set()
    dated_manifest = re.compile(re.escape(ROOT) + rf"/({DATE_PATTERN})/" + re.escape(store.MANIFEST))
    for url in list_objects(executable, f"{ROOT}/*/{store.MANIFEST}"):
        if found := dated_manifest.fullmatch(url):
            try:
                dates.add(snapshot_date(found[1]))
            except ValueError:
                continue
    return sorted(dates, reverse=True)


def read_object(bucket, pin, path, *, limit):
    if not isinstance(pin, ObjectPin) or pin.size > limit:
        raise ValueError("A bounded novelty object pin is required")
    observed = bucket.observe(pin.uri, pin.generation)
    with path.open("xb") as stream:
        verify_object(pin, observed, read=bucket.stream, sink=stream)


def stage(destination, selected=None):
    with fetch_routed.private_workspace(destination, prefix="novelty-stage-") as directory:
        scratch = Path(directory)
        require_absent(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)
        if selected:
            selected = snapshot_date(selected.removeprefix(ROOT + "/").removesuffix("/"))
        executable = gcloud()
        bucket = CloudStore(executable=executable)
        dates = [selected] if selected else published_dates(executable)
        rejected = []
        for day in dates:
            url = f"{ROOT}/{day}"
            local = scratch / day
            local.mkdir()
            try:
                manifest_uri = f"{url}/{store.MANIFEST}"
                read_object(bucket, bucket.observe(manifest_uri), local / store.MANIFEST, limit=store.MANIFEST_LIMIT)
                manifest, _ = store.read_manifest(local, day=day)
                for name, item in manifest["files"].items():
                    uri = f"{url}/{name}"
                    pin = store.snapshot_asset_pin(uri, item, bucket.observe(uri))
                    read_object(bucket, pin, local / name, limit=item["bytes"])
                store.validate(local)
                check_output_members(local, (*manifest["files"], store.MANIFEST))
            except (OSError, ValueError) as exc:
                rejected.append(f"{day}: {exc}")
                continue
            publish_output(local, destination, members=OutputMembers(required=(*manifest["files"], store.MANIFEST)),
                           move=True)
            for reason in rejected:
                print(f"Skipped novelty snapshot {reason}", file=sys.stderr)
            print(f"Staged novelty snapshot {url}", flush=True)
            return
        if not selected and not dates:
            local = scratch / "snapshot"
            vsx = convert_from_mirror(executable, scratch, local)
            store.seal(local, vsx)
            manifest, _ = store.validate(local)
            publish_output(local, destination, members=OutputMembers(required=(*manifest["files"], store.MANIFEST)),
                           move=True)
            print(f"Staged VSX-only snapshot from {VSX_MIRROR}", flush=True)
            return
        details = f" ({'; '.join(rejected)})" if rejected else ""
        raise ValueError(f"No complete, valid novelty snapshot{details}. Select a valid date.")


def convert_from_mirror(executable, scratch, local, sources=None):
    pin = store.vsx_mirror_pin(ROOT)
    bucket = CloudStore(executable=executable)
    raw, checksums = scratch / "vsx.dat", scratch / "SHA256SUMS"
    _, sidecar = store.vsx_mirror_paths(ROOT)
    sidecar_pin = bucket.observe(sidecar)
    if sources is not None:
        sources.extend([sidecar_pin, pin])
    read_object(bucket, sidecar_pin, checksums, limit=store.VSX_CHECKSUM_LIMIT)
    snapshot_novelty.verify_vsx_checksum(checksums.read_text(encoding="utf-8"))
    read_object(bucket, pin, raw, limit=store.VSX_BYTES)
    local.mkdir()
    return snapshot_novelty.convert_vsx(raw, checksums, local / "vsx.parquet", store.utc_now())


def simbad_attempt(url):
    # Any object under a dated prefix counts, including a partial upload without a manifest.
    relative = url.removeprefix(ROOT + "/")
    return url in (SIMBAD_LOCK, SIMBAD_LOCK_RECORD) or bool(re.fullmatch(DATE_PATTERN, relative.partition("/")[0]))


def require_no_simbad_attempt(executable):
    if any(simbad_attempt(url) for url in list_objects(executable, f"{ROOT}/**")):
        raise ValueError("A dated SIMBAD snapshot or query lock already exists. Stop for owner reconciliation.")


def vsx_base_prefix(tag):
    if not isinstance(tag, str) or not re.fullmatch(VSX_BASE_TAG, tag):
        raise ValueError("VSX base tag must be 1 to 32 lowercase letters or digits")
    url = f"{ROOT}/vsxbase_{tag}"
    # A VSX-only base must never look like a SIMBAD attempt, or it would block the later SIMBAD publish.
    if simbad_attempt(f"{url}/{store.MANIFEST}"):
        raise ValueError("A VSX-only base must not use a dated or lock prefix")
    return url


def pin_record(pin, sha256):
    return dict(uri=pin.uri, generation=pin.generation, bytes=pin.size, md5=pin.md5, crc32c=pin.crc32c,
                sha256=sha256)


def publish_vsx(tag, receipt, dry_run=False):
    """Seal the verified VSX mirror as a VSX-only snapshot under a fresh non-dated prefix, create-only."""
    url = vsx_base_prefix(tag)
    if not dry_run:
        require_absent(receipt)
        receipt.parent.mkdir(parents=True, exist_ok=True)
    executable = gcloud()
    existing = list_objects(executable, f"{url}/**")
    if existing:
        raise ValueError(f"{url} already holds {len(existing)} object(s). Never overwrite; choose a new tag.")
    with fetch_routed.private_workspace(*(() if dry_run else (receipt,)), prefix="vsxbase-") as work:
        scratch, sources = Path(work), []
        local = scratch / "snapshot"
        vsx = convert_from_mirror(executable, scratch, local, sources)
        store.seal(local, vsx)
        manifest, _ = store.validate(local)
        names = (*manifest["files"], store.MANIFEST)
        check_output_members(local, names)
        sidecar, raw = sources
        record = dict(prefix=url, sources=[pin_record(sidecar, store.digest(scratch / "SHA256SUMS")),
                                           pin_record(raw, raw.sha256)], objects=[])
        for name in names:
            path = local / name
            print(f"PLAN {url}/{name} {path.stat().st_size} bytes sha256={store.digest(path)}", flush=True)
        if dry_run:
            print("Dry run: nothing written", flush=True)
            return record
        bucket = CloudStore(executable=executable)
        # The manifest is the commit marker and goes last; a partial prefix is never read and blocks reuse of the tag.
        for name in names:
            path = local / name
            create_object(executable, path, f"{url}/{name}")
            observed = bucket.observe(f"{url}/{name}")
            with path.open("rb") as stream:
                md5 = base64.b64encode(hashlib.file_digest(stream, "md5").digest()).decode("ascii")
            if observed.size != path.stat().st_size or observed.md5 != md5:
                raise ValueError(f"Created object differs from the sealed local bytes: {url}/{name}")
            record["objects"].append(pin_record(observed, store.digest(path)))
    with receipt.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(record, stream, indent=2, sort_keys=True)
        stream.write("\n")
    print(f"Published VSX-only snapshot {url}/{store.MANIFEST}#{record['objects'][-1]['generation']}", flush=True)
    return record


def create_object(executable, path, url):
    cmd = storage_command(executable, "cp", str(path), url, CREATE_ONLY)
    subprocess.run(cmd, check=True, env=storage_upload_env())


def copy_receipt(source, destination):
    if destination.name not in (LOCK_RECORD, store.MANIFEST):
        raise ValueError("Unexpected novelty snapshot receipt")
    publish_output(source, destination, members=OutputMembers(required=(destination.name,)))


def check_atlas_roster(executable, atlas_run, path, short_list_sha256):
    # ATLAS already writes this create-only identity before submitting any target.
    # Read the actual run pin, not a second assertion supplied by the SIMBAD caller.
    bucket = CloudStore(executable=executable)
    uri = f"{BUCKET}/{ATLAS_ROOT}/{atlas_run}/run.json"
    try:
        read_object(bucket, bucket.observe(uri), path, limit=store.ATLAS_IDENTITY_LIMIT)
    except FileNotFoundError as exc:
        raise ValueError("Missing frozen ATLAS run identity. No SIMBAD attempt made.") from exc
    identity = json.loads(path.read_bytes())
    if not isinstance(identity, dict) or identity.get("version") != 3 or identity.get("roster_sha256") != short_list_sha256:
        raise ValueError("SIMBAD short-list SHA-256 differs from the frozen ATLAS run identity")


def publish(day, receipt):
    approval = egress.verify_simbad_approval()
    if snapshot_date(day) != approval["date"]:
        raise ValueError("SIMBAD date differs from the committed snapshot date")
    for name in (store.MANIFEST, LOCK_RECORD, Path(SIMBAD_LOCK).name):
        previous = receipt / name
        if previous.exists() or previous.is_symlink():
            raise ValueError("A local SIMBAD manifest or lock record already exists. Stop for owner reconciliation.")
    with fetch_routed.private_workspace(receipt, prefix="novelty-build-") as work:
        executable = gcloud()
        require_no_simbad_attempt(executable)
        _publish_snapshot(day, receipt, approval, Path(work), executable)


def _publish_snapshot(day, receipt, approval, scratch, executable):
    export_raw, _ = egress.verify_att_export_receipt(approval, return_bytes=True)
    with egress.Session("simbad_shortlist") as session:
        check_atlas_roster(executable, approval["atlas_run"], scratch / "atlas_run.json", approval["sha256"])
        rows = session.approved_simbad_rows()
        not_sent_raw = session.approved_simbad_not_sent_bytes()
        local = scratch / "snapshot"
        vsx = convert_from_mirror(executable, scratch, local)
        simbad = snapshot_novelty._seal_simbad_rows(rows, approval["sha256"], local, session)
        claim = session.simbad_claim
        if claim is None:
            raise ValueError("No verifiable SIMBAD claim. Stop for owner reconciliation.")
        (local / store.EXPORT_RECEIPT).write_bytes(export_raw)
        (local / store.NOT_SENT_ASSET).write_bytes(not_sent_raw)
        receipt.mkdir(parents=True, exist_ok=True)
        record = scratch / LOCK_RECORD
        record.write_text(json.dumps(claim) + "\n", encoding="utf-8")
        copy_receipt(record, receipt / LOCK_RECORD)
        store.seal(local, vsx, simbad | claim)
        manifest, _ = store.validate(local)
        check_output_members(local, (*manifest["files"], store.MANIFEST))
        # The manifest is the commit marker. A partial date is never read and cannot be overwritten.
        url = f"{ROOT}/{day}"
        for name in (*manifest["files"], store.MANIFEST):
            create_object(executable, local / name, f"{url}/{name}")
        copy_receipt(local / store.MANIFEST, receipt / store.MANIFEST)
        if pq.read_table(local / "simbad_requests.parquet", columns=["status"])["status"][0].as_py() == "FAILED":
            raise ValueError("Frozen SIMBAD attempt failed. Do not retry without a new owner go.")
    print(f"Published private novelty snapshot {url}", flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    publish_args = sub.add_parser("publish")
    publish_args.add_argument("--date", required=True)
    publish_args.add_argument("--receipt", type=Path, required=True)
    vsx_args = sub.add_parser("publish-vsx")
    vsx_args.add_argument("--tag", required=True)
    vsx_args.add_argument("--receipt", type=Path, required=True)
    vsx_args.add_argument("--dry-run", action="store_true")
    stage_args = sub.add_parser("stage")
    stage_args.add_argument("--out", type=Path, required=True)
    stage_args.add_argument("--snapshot", help="Snapshot date or exact dated GCS prefix")
    args = parser.parse_args(argv)
    try:
        if args.action == "publish":
            publish(args.date, args.receipt)
        elif args.action == "publish-vsx":
            publish_vsx(args.tag, args.receipt, args.dry_run)
        else:
            stage(args.out, args.snapshot)
    except (OSError, ValueError, egress.RequestException, subprocess.SubprocessError) as exc:
        print(f"novelty_snapshot: {exc}", file=sys.stderr)
        return 2
    return 0
