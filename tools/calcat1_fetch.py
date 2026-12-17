"""Stage complete CDS catalogue files for CALCAT1. Whole-catalogue requests only."""

if __name__ == "__main__":
    from tools.calcat1_fetch import main
    raise SystemExit(main())

import argparse
from datetime import datetime, timezone
import gzip
from hashlib import file_digest
import json
import os
from pathlib import Path
import re
import subprocess
from urllib.error import HTTPError

from cat1 import egress
from tools.backup_manifest import refuse_upload_root
from tools.backup_upload import BUCKET, CREATE_ONLY, PROJECT

CATALOGUES = egress.CALCAT1_CATALOGUES
PREFIX = f"{BUCKET}/v1_release/archival/vizier"
# Inherited CALCAT1 combined byte cap, chosen after seeing DR4 data. No source found
# 2026-12-11 for complete download bytes (Christy section 3, Rowan Table 1, CDS File Summary).
CAP = 5 * 1024**3
# technical: 1 MiB I/O buffer bounds memory, never changes accepted bytes.
CHUNK = 1024**2
SEPARATOR = re.compile(r"^-{5,}\s*$", re.M)


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def file_summary(raw, ident):
    # CDS ReadMe, File Summary: Lrecl is a maximum, Records is a count.
    text = raw.decode("utf-8")
    if not text.lstrip().startswith(ident + " ") or "File Summary:" not in text:
        raise ValueError("Missing or incorrect CDS File Summary")
    blocks = SEPARATOR.split(text.split("File Summary:", 1)[1])
    if len(blocks) < 4 or blocks[1].split()[:3] != ["FileName", "Lrecl", "Records"]:
        raise ValueError("Malformed CDS File Summary")
    result = {}
    for line in blocks[2].splitlines():
        if not line.strip():
            continue
        parts = line.split()
        if len(parts) < 3 or not all(v.isdecimal() or v == "." for v in parts[1:3]):
            if line[:30].strip() == "":
                continue  # Wrapped Explanations column.
            raise ValueError("Unrecognised entry in CDS File Summary")
        name, width, count = parts[:3]
        if (name in result or not re.fullmatch(r"ReadMe|[a-zA-Z0-9][\w.-]*\.dat|lcs/\*", name)
                or (name != "ReadMe" and (count == "." or int(count) <= 0))
                or (name.endswith(".dat") and (width == "." or int(width) <= 0))):
            raise ValueError("Unsupported or incomplete entry in CDS File Summary")
        result[name] = tuple(None if n == "." else int(n) for n in (width, count))
    if "ReadMe" not in result or "table.dat" not in result:
        raise ValueError("CDS File Summary must list ReadMe and table.dat")
    return result


def copy_bytes(source, target, limit):
    total = 0
    while block := source.read(CHUNK):
        total += len(block)
        if total > limit:
            raise ValueError("Combined 5 GiB cap exceeded")
        target.write(block)
    return total


def get(url, path, limit):
    # technical: 60 s socket timeout fails the retrieval, never promotes partial bytes.
    with egress.Session("calcat1_complete") as session, session.get(url, timeout=60, stream=True) as response:
        if response.status_code == 404:
            raise HTTPError(url, 404, "CDS file not found", response.headers, None)
        if response.status_code != 200 or response.headers.get("Content-Encoding", "identity") != "identity":
            raise ValueError(f"Expected whole identity-encoded CDS file, got HTTP {response.status_code}")
        length = response.headers.get("Content-Length")
        if length is not None and int(length) > limit:
            raise ValueError("Combined 5 GiB cap exceeded")
        with path.open("xb") as target:
            size = copy_bytes(response.raw, target, limit)
        if size == 0 or (length is not None and size != int(length)):
            raise ValueError("HTTP byte count mismatch")
    return dict(bytes=size, sha256=digest(path), url=url, utc=datetime.now(timezone.utc).isoformat())


def verify_table(stream, width, records, *, limit=CAP):
    size = seen = longest = 0
    for line in iter(lambda: stream.readline(width + 2), b""):
        size += len(line)
        if size > limit:
            raise ValueError("Combined 5 GiB cap exceeded")
        extent = len(line) - 1
        if not line.endswith(b"\n") or not 0 < extent <= width:
            raise ValueError("Fixed-width byte layout disagrees with CDS File Summary")
        longest = max(longest, extent)
        seen += 1
    if seen != records or longest != width:
        raise ValueError("Table byte layout or row count disagrees with CDS File Summary")
    return size


def stage(ident, root, limit, *, download=get):
    root.mkdir()
    base = f"{egress.CALCAT1_BASE}/{ident}"
    raw = root / "ReadMe"
    files = {"ReadMe": download(f"{base}/ReadMe", raw, limit)}
    spec = file_summary(raw.read_bytes(), ident)
    logical = wire = files["ReadMe"]["bytes"]
    # The owner go covers the whole table, not the ReadMe's separate light-curve collection.
    name = "table.dat"
    path = root / name
    try:
        info = download(f"{base}/{name}", path, limit - wire)
    except HTTPError as exc:
        if exc.code != 404:
            raise
        compressed = root / f"{name}.gz"
        info = download(f"{base}/{name}.gz", compressed, limit - wire)
        with gzip.open(compressed, "rb") as source, path.open("xb") as target:
            copy_bytes(source, target, limit - logical)
    wire += info["bytes"]
    with path.open("rb") as stream:
        logical += verify_table(stream, *spec[name], limit=limit - logical)
    files[name] = dict(info, wire_bytes=info["bytes"], wire_sha256=info["sha256"],
                       bytes=path.stat().st_size, sha256=digest(path))
    return dict(catalogue=ident, code_sha=os.environ.get("WORK_CODE_SHA"), logical_bytes=logical,
                wire_bytes=wire, files=files)


def load_manifest(root, ident):
    doc = json.loads((root / "manifest.json").read_bytes())
    file_summary((root / "ReadMe").read_bytes(), ident)
    needed = set(egress.CALCAT1_FILES)
    if (doc["catalogue"] != ident or doc["files"].keys() != needed
            or not 0 < max(doc["logical_bytes"], doc["wire_bytes"]) <= CAP):
        raise ValueError("Incomplete staged catalogue manifest")
    for name in needed:
        path, item = root / name, doc["files"][name]
        if path.stat().st_size != item["bytes"] or digest(path) != item["sha256"]:
            raise ValueError("Staged catalogue byte count or SHA-256 disagrees with manifest")
    return doc


def publish(root, prefix, names, *, run=subprocess.run):
    for name in names:
        run(["gcloud", "storage", "cp", f"--project={PROJECT}", CREATE_ONLY,
             str(root / name), f"{prefix}/{name}"], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--attempt", required=True, help="Fresh immutable archive subdirectory")
    parser.add_argument("--resume", nargs="*", choices=CATALOGUES, default=(),
                        help="Reuse complete local checkpoints already verified from the same bucket attempt")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", args.attempt):
        parser.error("Use a lowercase run attempt label")
    refuse_upload_root(args.root)
    logical = wire = CAP
    for ident in reversed(CATALOGUES):  # Checkpoint the smaller catalogue before the larger one.
        root = args.root / ident
        root.parent.mkdir(parents=True, exist_ok=True)
        doc = load_manifest(root, ident) if ident in args.resume else stage(ident, root, min(logical, wire))
        logical -= doc["logical_bytes"]
        wire -= doc["wire_bytes"]
        if min(logical, wire) < 0:
            raise ValueError("Combined 5 GiB cap exceeded")
        print(f"{ident}: validated {len(doc['files'])} archive objects", flush=True)
        if ident not in args.resume:
            with (root / "manifest.json").open("x") as stream:
                json.dump(doc, stream, indent=2)
            publish(root, f"{PREFIX}/{ident}/{args.attempt}", [*doc["files"], "manifest.json"])
            print(f"{ident}: complete immutable archive checkpoint", flush=True)
