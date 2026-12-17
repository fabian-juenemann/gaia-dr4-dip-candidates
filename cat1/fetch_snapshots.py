"""Verify and freeze the external catalogue intake on a private Compute Engine VM."""

import os
if __name__ == "__main__":
    from cat1.fetch_snapshots import main

    raise SystemExit(main())

import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sys
from urllib.parse import urlparse
from xml.etree import ElementTree

from cat1 import AcquisitionProgress, egress

from . import fetch_routed
from .snapshot_catalogues import (Asset, ESA, RELEASE_V1_EXCLUDED, SURVEYS, data_locations, not_staged_entry,
                                  records, split_index)


PROJECT = os.environ.get("GAIA_GCP_PROJECT", "your-gcp-project")
BUCKET = os.environ.get("GAIA_GCS_BUCKET", "your-gcs-bucket")
ROOT = f"gs://{BUCKET}/"
PREFIX = "v1_release/snapshots/"
CAP = 20_000_000_000
LIST = "https://gaia-dr4.eu-1.cdn77-storage.com/"
HASH = re.compile(r"[0-9a-f]{64}")
SHARD = re.compile(r"[A-Za-z0-9_-]+\.csv\.gz")
SAFE_PATH = re.compile(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*")


def utc():
    return datetime.now(timezone.utc).isoformat()


def valid_name(value):
    if not SAFE_PATH.fullmatch(value) or any(part in (".", "..") for part in value.split("/")):
        raise ValueError(f"Invalid relative object name {value!r}")
    return value


def json_bytes(data):
    return (json.dumps(data, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()


def parse_json(raw):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"Duplicate snapshot metadata key: {key}")
            result[key] = value
        return result

    data = json.loads(raw, object_pairs_hook=unique)
    if not isinstance(data, dict):
        raise ValueError("Snapshot metadata must be a JSON object")
    return data


def hashes(stream):
    sha, md5, size = hashlib.sha256(), hashlib.md5(usedforsecurity=False), 0
    for data in iter(lambda: stream.read(1024 * 1024), b""):
        size += len(data)
        sha.update(data)
        md5.update(data)
    return dict(bytes=size, sha256=sha.hexdigest(), md5=md5.hexdigest())


class Bucket:
    """Explicit VM identity and generation conditions. This adapter never deletes."""

    def __init__(self):
        from google.api_core.exceptions import NotFound, PreconditionFailed
        from google.auth.compute_engine import Credentials
        from google.cloud.storage import Client

        self.client = Client(project=PROJECT, credentials=Credentials())
        self.bucket = self.client.bucket(BUCKET)
        self.not_found, self.conflict = NotFound, PreconditionFailed

    def list(self, prefix):
        return list(self.client.list_blobs(self.bucket, prefix=prefix, timeout=60))

    def find(self, key):
        blob = self.bucket.blob(key)
        try:
            blob.reload(timeout=60)
        except self.not_found:
            return None
        return blob

    def pin(self, uri):
        m = re.fullmatch(re.escape(ROOT) + r"([^#]+)#([1-9][0-9]*)", uri)
        if not m:
            raise ValueError("Expected a generation-pinned URI in the private project bucket")
        blob = self.bucket.blob(valid_name(m[1]), generation=int(m[2]))
        blob.reload(if_generation_match=int(m[2]), timeout=60)
        return blob

    def download(self, blob, path):
        if blob.content_encoding not in (None, "identity"):
            raise ValueError(f"Unexpected object encoding for {blob.name}")
        generation = int(blob.generation)
        with path.open("wb") as stream:
            blob.download_to_file(stream, if_generation_match=generation, raw_download=True,
                                  checksum="crc32c", timeout=120)
        if path.stat().st_size != blob.size:
            raise ValueError(f"Object length mismatch for {blob.name}")
        return path

    def create(self, key, path):
        if not key.startswith(PREFIX):
            raise ValueError("Snapshot writes must stay below v1_release/snapshots/")
        blob = self.bucket.blob(valid_name(key))
        try:
            # The SDK may try to delete an object after a resumable checksum failure.
            # Compare exact stored bytes ourselves instead, without a delete path.
            blob.upload_from_filename(str(path), if_generation_match=0, checksum=None, timeout=120)
        except self.conflict:
            blob = self.find(key)
            if blob is None:
                raise ValueError(f"Create-only conflict without a readable object: {key}")
        return blob


def pinned(blob):
    return f"{ROOT}{blob.name}#{int(blob.generation)}"


def compare(store, blob, expected, scratch):
    if blob.size != expected["bytes"]:
        raise ValueError(f"Existing object length differs: {blob.name}")
    with store.download(blob, scratch).open("rb") as stream:
        actual = hashes(stream)
    if actual["sha256"] != expected["sha256"]:
        raise ValueError(f"Existing object SHA-256 differs: {blob.name}")


def stage_external(store, slug, item, root):
    """Resolve the seal and verify exact payload coverage, including reused DR3 bytes."""
    source, seal = store.pin(item["source"]), store.pin(item["manifest"])
    prefix = item["prefix"]
    if (not re.fullmatch(re.escape(ROOT + PREFIX + slug) + r"_[0-9]{8}/", prefix)
            or ROOT + source.name != prefix + "SOURCE.txt" or ROOT + seal.name != prefix + "SHA256SUMS"):
        raise ValueError(f"Unexpected snapshot prefix or metadata path for {slug}")
    source_bytes = store.download(source, root / "SOURCE.txt").read_bytes()
    metadata = parse_json(source_bytes)
    if metadata["catalogue"] != slug or metadata["version"] != SURVEYS[slug].version:
        raise ValueError(f"Unexpected snapshot identity for {slug}")
    checksums = {}
    for line in store.download(seal, root / "SHA256SUMS").read_text(encoding="ascii").splitlines():
        sha, name = line.split("  ", 1)
        if not HASH.fullmatch(sha) or name in checksums:
            raise ValueError("Invalid snapshot checksum manifest")
        checksums[valid_name(name)] = sha
    files = metadata["files"]
    if (set(checksums) != {*files, "SOURCE.txt"} or
            checksums["SOURCE.txt"] != hashlib.sha256(source_bytes).hexdigest()):
        raise ValueError("Snapshot seal disagrees with SOURCE.txt")
    if not SURVEYS[slug].limit >= sum(record["bytes"] for record in files.values()) > 0:
        raise ValueError("Invalid frozen catalogue byte count")
    expected = {asset.name for asset in SURVEYS[slug].files}
    if expected and set(files) != expected:
        raise ValueError("Frozen snapshot does not contain the pinned file inventory")
    if not expected and (len(files) != 3387 or "_MD5SUM.txt" not in files
                         or any(not SHARD.fullmatch(n) for n in files if n != "_MD5SUM.txt")):
        raise ValueError("Invalid frozen DR3 shard inventory")
    with AcquisitionProgress("snapshots/restore-files", len(files)) as progress:
        for name, row in sorted(files.items()):
            if checksums[name] != row["sha256"]:
                raise ValueError("Snapshot payload hash disagrees with seal")
            blob = store.pin(row["uri"])
            if ROOT + blob.name != prefix + name and not (
                    slug.startswith("gaia_dr3_") and blob.name.endswith("/" + name)):
                raise ValueError("Unexpected frozen payload location")
            target = root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            compare(store, blob, row, target)
            progress.complete()
    return files.keys(), dict(item, snapshot_date=metadata["snapshot_date"], terms=metadata["terms"],
                             landing=metadata["landing"], footprint=metadata["footprint"])


def existing_snapshot(store, slug, root, inventory):
    pattern = re.compile(re.escape(PREFIX + slug) + r"_[0-9]{8}/SHA256SUMS")
    candidates = sorted((b for b in inventory if pattern.fullmatch(b.name)), key=lambda b: b.name, reverse=True)
    if not candidates:
        return None
    seal = candidates[0]
    prefix = seal.name.removesuffix("SHA256SUMS")
    source = store.find(prefix + "SOURCE.txt")
    if source is None:
        raise ValueError(f"Sealed snapshot is missing provenance: {prefix}")
    selected = dict(manifest=pinned(seal), source=pinned(source), prefix=ROOT + prefix)
    stage_external(store, slug, selected, root)
    return selected


def from_bucket(store, spec, path):
    """Read an own bucket copy instead of downloading; every listed copy must match the content pins."""
    measured = None
    for uri in spec.bucket:
        store.download(store.pin(ROOT + uri), path)
        with path.open("rb") as stream:
            actual = hashes(stream)
        if (spec.size is not None and actual["bytes"] != spec.size or spec.md5 and actual["md5"] != spec.md5
                or spec.sha256 and actual["sha256"] != spec.sha256 or measured not in (None, actual)):
            raise ValueError(f"Bucket copy does not match its pinned content: {uri}")
        measured = actual
    return dict(measured, source_uris=[ROOT + uri for uri in spec.bucket], requested_url=spec.capture_url,
                resolved_url=None, retrieved_utc=spec.captured_utc, reused_verified_utc=utc())


def download(session, spec, path, limit):
    if spec.url is None:
        raise ValueError(f"No live URL for asset {spec.name}")
    retrieved = utc()
    limit = min(limit, spec.size) if spec.size is not None else limit
    if limit <= 0:
        raise ValueError("Snapshot byte allowance exhausted")
    kwargs = dict(stream=True, timeout=(15, 90), headers={"Accept-Encoding": "identity"})
    response = session.get(spec.url, **kwargs)
    with response:
        response.raise_for_status()
        if response.status_code != 200 or "Content-Range" in response.headers:
            raise ValueError("Expected a complete HTTP 200 catalogue object")
        resolved = urlparse(response.url)
        if resolved.scheme != "https" or not resolved.hostname or resolved.username:
            raise ValueError("Unsafe catalogue redirect")
        if "html" in response.headers.get("Content-Type", "").lower():
            raise ValueError("Catalogue endpoint returned HTML")
        length = response.headers.get("Content-Length")
        if length is not None and not 0 < int(length) <= limit:
            raise ValueError("Catalogue length exceeds pinned size or allowance")
        written = 0
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("wb") as stream:
            for block in response.iter_content(1024 * 1024):
                written += len(block)
                if written > limit:
                    raise ValueError("Catalogue transfer exceeded byte allowance")
                stream.write(block)
        if length is not None and response.headers.get("Content-Encoding") in (None, "identity") and written != int(length):
            raise ValueError("Truncated HTTP catalogue response")
        with path.open("rb") as stream:
            if not written or re.match(rb"\s*<(?:!doctype\s+html|html)", stream.read(512), re.I):
                raise ValueError("Empty catalogue or HTML masquerading as data")
            stream.seek(0)
            measured = hashes(stream)
        if spec.size is not None and written != spec.size or spec.md5 and measured["md5"] != spec.md5:
            raise ValueError(f"Size or provider MD5 mismatch: {spec.name}")
        return dict(measured, requested_url=spec.url, resolved_url=response.url, retrieved_utc=retrieved,
                    upstream_content_disposition=response.headers.get("Content-Disposition"))


def provider_md5(text):
    result = {}
    for line in text.splitlines():
        if not line.strip():
            continue
        match = re.fullmatch(r"([0-9a-fA-F]{32})\s+\*?(?:\./|data/)?([\w-]+\.csv\.gz)", line.strip())
        if not match or match[2] in result:
            raise ValueError("Invalid or duplicated ESA checksum line")
        result[match[2]] = match[1].lower()
    return result


def dr3_specs(session, slug, root):
    table = slug.removeprefix("gaia_dr3_")
    prefix = f"Gaia/gdr3/Variability/{table}/"
    marker, entries = "", {}
    while True:
        response = session.get(LIST, params={"prefix": prefix, "marker": marker}, timeout=(15, 90))
        response.raise_for_status()
        if len(response.content) > 2_000_000:
            raise ValueError("Oversized ESA inventory page")
        page = ElementTree.fromstring(response.content)
        if page.tag.split("}")[-1] != "ListBucketResult" or page.findtext("{*}Prefix") != prefix:
            raise ValueError("Unexpected ESA inventory response")
        keys = []
        for item in page.findall("{*}Contents"):
            key = item.findtext("{*}Key")
            if not key or not key.startswith(prefix) or key <= marker:
                raise ValueError("Unexpected or non-advancing ESA inventory key")
            keys.append(key)
            name = PurePosixPath(key).name
            if SHARD.fullmatch(name) or name == "_MD5SUM.txt":
                if name in entries:
                    raise ValueError("Duplicate ESA basename")
                entries[name] = (key.removeprefix(prefix), int(item.findtext("{*}Size")))
        if page.findtext("{*}IsTruncated") == "false":
            break
        if page.findtext("{*}IsTruncated") != "true" or not keys:
            raise ValueError("Invalid ESA pagination")
        marker = max(keys)
    if len(entries) != 3387 or "_MD5SUM.txt" not in entries or sum(n for _, n in entries.values()) != SURVEYS[slug].limit:
        raise ValueError("ESA DR3 listing does not match the pinned shard count and bytes")
    relative, size = entries.pop("_MD5SUM.txt")
    sums = Asset("_MD5SUM.txt", ESA + table + "/" + relative, size)
    receipt = download(session, sums, root / sums.name, size)
    checksums = provider_md5((root / sums.name).read_text(encoding="ascii"))
    if entries.keys() != checksums.keys():
        raise ValueError("ESA listing and provider MD5 inventory disagree")
    return [Asset(name, ESA + table + "/" + rel, size, md5=checksums[name])
            for name, (rel, size) in sorted(entries.items())], receipt


def reuse_candidates(inventory, specs):
    """Only reuse a complete, unambiguous original set with provider MD5 for every shard."""
    spec_map = {spec.name: spec for spec in specs}
    groups = {}
    for blob in inventory:
        basename = PurePosixPath(blob.name).name
        spec = spec_map.get(basename)
        if (spec and blob.size == spec.size
                and blob.md5_hash == base64.b64encode(bytes.fromhex(spec.md5)).decode()):
            groups.setdefault(blob.name.rsplit("/", 1)[0], {})[basename] = blob
    complete = [group for _, group in sorted(groups.items()) if group.keys() == spec_map.keys()]
    return complete[0] if complete else {}


def validate_rows(slug, root, metadata):
    survey, observed, count = SURVEYS[slug], {}, 0
    expected = {asset.name: asset.rows for asset in survey.files if asset.rows is not None}
    for path in data_locations(slug, root, metadata):
        name, n, unique = path.relative_to(root).as_posix(), 0, set()
        blanks = no_position = 0
        for identifier, ra, _, kind, dr3 in records(slug, path):
            unique.add(identifier)
            n += 1
            blanks += not kind or (slug.startswith("asassn") and dr3 is None)
            no_position += ra is None and dr3 is None
        if (n == 0 and not slug.startswith("gaia_dr3_")) or (name in expected and n != expected[name]):
            raise ValueError(f"Unexpected catalogue row count: {slug}/{name}: {n}")
        observed[name] = dict(rows=n, distinct_ids=len(unique), blanks=blanks, no_position=no_position)
        count += n
    if count <= 0 or count != survey.rows and slug != "asassn_v_avsd":
        raise ValueError(f"{slug} parsed {count} rows rather than {survey.rows}")
    return count, observed


def publish(store, slug, prefix, root, metadata, reused, summary):
    from tools.backup_manifest import check_output_members

    check_output_members(root, metadata)
    with fetch_routed.private_workspace(root, base=root.parent, prefix="snapshot-verify-") as work:
        return _publish(store, slug, prefix, root, metadata, reused, summary, Path(work) / "verify")


def _publish(store, slug, prefix, root, metadata, reused, summary, scratch):
    from tools.backup_manifest import check_output_members

    sum_key = prefix + "SHA256SUMS"
    if store.find(sum_key) is not None:
        raise ValueError(f"Snapshot is already sealed: {prefix}. Use its existing index or an unused date.")
    if store.find(prefix + "SOURCE.txt") is not None:
        raise ValueError(f"Snapshot prefix already has provenance: {prefix}")
    with AcquisitionProgress("snapshots/check-existing-files", len(metadata)) as progress:
        for name, meta in metadata.items():
            blob = reused.get(name) or store.find(prefix + name)
            if blob is not None:
                compare(store, blob, meta, scratch)
            progress.complete()
    with AcquisitionProgress("snapshots/publish-files", len(metadata)) as progress:
        for name, meta in metadata.items():
            blob = reused.get(name)
            if blob is None:
                blob = store.create(prefix + name, root / name)
                compare(store, blob, meta, scratch)
            meta["uri"] = pinned(blob)
            progress.complete()
    source = root / "SOURCE.txt"
    source.write_bytes(json_bytes(dict(catalogue=slug, files=metadata, **summary)))
    source_blob = store.create(prefix + source.name, source)
    source_sha = hashlib.sha256(source.read_bytes()).hexdigest()
    compare(store, source_blob, dict(bytes=source.stat().st_size, sha256=source_sha), scratch)
    manifest = root / "SHA256SUMS"
    sealed = {n: x["sha256"] for n, x in metadata.items()} | {"SOURCE.txt": source_sha}
    manifest.write_text("".join(f"{sha}  {name}\n" for name, sha in sorted(sealed.items())),
                        encoding="ascii", newline="\n")
    check_output_members(root, (*sealed, manifest.name))
    manifest_blob = store.create(sum_key, manifest)
    compare(store, manifest_blob, dict(bytes=manifest.stat().st_size,
                                      sha256=hashlib.sha256(manifest.read_bytes()).hexdigest()), scratch)
    return dict(manifest=pinned(manifest_blob), source=pinned(source_blob), prefix=ROOT + prefix)


def acquire(store, session, slug, root, inventory):
    if slug in RELEASE_V1_EXCLUDED:
        raise ValueError(f"{slug} is excluded from release v1.0.0 and is never staged")
    info = SURVEYS[slug]
    specs, metadata, reused = info.files, {}, {}
    previous = existing_snapshot(store, slug, root, inventory)
    if previous:
        return previous
    if slug.startswith("gaia_dr3_"):
        specs, metadata["_MD5SUM.txt"] = dr3_specs(session, slug, root)
        reused = reuse_candidates(inventory, specs)
    remain = info.limit - sum(row["bytes"] for row in metadata.values())
    with AcquisitionProgress("snapshots/acquire-files", len(specs)) as progress:
        for spec in specs:
            local = root / valid_name(spec.name)
            if spec.name in reused:
                with store.download(reused[spec.name], local).open("rb") as stream:
                    measured = hashes(stream)
                if measured["md5"] != spec.md5 or measured["bytes"] != spec.size or measured["bytes"] > remain:
                    raise ValueError("Verified reuse failed provider checks")
                row = dict(measured, requested_url=spec.url, resolved_url=None,
                           retrieved_utc=None, reused_verified_utc=utc())
            elif spec.bucket:
                row = from_bucket(store, spec, local)
                if row["bytes"] > remain:
                    raise ValueError("Snapshot byte allowance exhausted")
            else:
                row = download(session, spec, local, remain)
            metadata[spec.name] = row
            remain -= row["bytes"]
            progress.complete()
    count, checks = validate_rows(slug, root, metadata)
    day = min(row["retrieved_utc"] for row in metadata.values() if row["retrieved_utc"])[:10]
    prefix = f"{PREFIX}{slug}_{day.replace('-', '')}/"
    summary = dict(version=info.version, landing=info.landing, citation=info.citation,
                   terms=info.terms, footprint=info.footprint, published_rows=info.rows,
                   observed_rows=count, row_checks=checks, snapshot_date=day,
                   validated_utc=utc())
    return publish(store, slug, prefix, root, metadata, reused, summary)


def run(store, session, work_dir, out):
    if not sum(SURVEYS[slug].limit for slug in SURVEYS if slug not in RELEASE_V1_EXCLUDED) < CAP:
        raise ValueError("Catalogue preflight exceeds the strict 20 GB gate")
    work_dir = fetch_routed.workspace_base(work_dir, out)
    out.mkdir(parents=True, exist_ok=False)
    work_dir.mkdir(parents=True, exist_ok=True)
    folders = (PREFIX, "catalogs_v3/", "v1_release/catalogs_v3/")
    index = {}
    stage = "inventory"
    try:
        inventory = [blob for folder in folders for blob in store.list(folder)]
        for slug in SURVEYS:
            stage = slug
            if slug in RELEASE_V1_EXCLUDED:
                index[slug] = not_staged_entry(slug)
                continue
            with fetch_routed.private_workspace(out, prefix=slug + "-", base=work_dir) as work:
                index[slug] = acquire(store, session, slug, Path(work), inventory)
        stage = "index"
        split_index(index)
        content = json_bytes(index)
        sha = hashlib.sha256(content).hexdigest()
        with fetch_routed.private_workspace(out, base=work_dir) as work:
            path = Path(work) / "index.json"
            path.write_bytes(content)
            blob = store.create(f"{PREFIX}indexes/{sha}.json", path)
            compare(store, blob, dict(bytes=len(content), sha256=sha), Path(work) / "check")
        (out / "index.json").write_bytes(content)
        (out / "index_uri.txt").write_text(pinned(blob) + "\n", encoding="ascii")
    except Exception as exc:
        (out / "incomplete.json").write_bytes(json_bytes(dict(status="INCOMPLETE", failed_stage=stage,
                                                              error=str(exc), completed=index)))
        raise


def plan():
    """Offline listing of what a run would fetch or reuse and which slugs it leaves NOT_STAGED_RELEASE_V1."""
    rows = []
    for slug, survey in SURVEYS.items():
        if slug in RELEASE_V1_EXCLUDED:
            rows.append(dict(slug=slug, **not_staged_entry(slug)))
            continue
        assets = [dict(name=a.name, route="bucket copy" if a.bucket else "download",
                       source=list(a.bucket) if a.bucket else a.url, bytes=a.size) for a in survey.files]
        if not survey.files:
            assets = [dict(name="_MD5SUM.txt and 3,386 *.csv.gz shards", route="ESA listing then download",
                           source=f"{LIST}?prefix=Gaia/gdr3/Variability/{slug.removeprefix('gaia_dr3_')}/",
                           bytes=survey.limit)]
        rows.append(dict(slug=slug, status="STAGE", limit_bytes=survey.limit, assets=assets,
                         reuse=f"sealed {PREFIX}{slug}_<YYYYMMDD>/ if present"))
    return rows


def main(argv=None):
    from tools.backup_manifest import OutputMembers, staged_output

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--dry-run", action="store_true",
                        help="Print the planned assets and excluded slugs; no network, no bucket, no files.")
    args = parser.parse_args(argv)
    if args.dry_run:
        print(json_bytes(dict(planned=plan())).decode(), end="")
        return 0
    members = OutputMembers(optional=("index.json", "index_uri.txt", "incomplete.json"))
    with staged_output(args.out, members=members) as output:
        try:
            with (fetch_routed.private_workspace(args.out, base=args.work_dir, prefix="catalogues-") as work,
                  egress.Session("calibration_literature") as session):
                run(Bucket(), session, Path(work), output)
            return 0
        except Exception as exc:
            print(f"snapshots: {type(exc).__name__}: {exc}", file=sys.stderr)
            return 2
