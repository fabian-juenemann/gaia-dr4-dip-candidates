"""Verify streamed GCS backup archives against their manifest without extracting them."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from cloud.verify_backup import main

    raise SystemExit(main())

import argparse
from contextlib import contextmanager, nullcontext
import gzip
import io
import json
from pathlib import Path
import re
import subprocess
import sys
import tarfile
from types import SimpleNamespace
import zlib

from tools.backup_manifest import CHUNK, check_location, digest_file, parse_manifest, write_lines
from tools.backup_upload import abort_upload, gcloud, storage_command, storage_prefix


PAX_RECORD_LENGTH = re.compile(rb"([0-9]+) ")


@contextmanager
def cat_object(executable, url):
    command = storage_command(executable, "cat", url)
    with subprocess.Popen(command, stdout=subprocess.PIPE) as process:
        try:
            yield process.stdout
        except BaseException:
            abort_upload(process)
            raise
        if process.wait():
            raise subprocess.CalledProcessError(process.returncode, command)


def list_objects(executable, prefix):
    command = storage_command(executable, "ls", prefix + "/")
    return subprocess.check_output(command, encoding="utf-8").splitlines()


class StrictTarInfo(tarfile.TarInfo):
    @classmethod
    def frombuf(cls, buf, encoding, errors):
        try:
            return super().frombuf(buf, encoding, errors)
        except tarfile.InvalidHeaderError as exc:
            # TarFile.next otherwise treats a bad header after a good one as EOF.
            raise ValueError(f"invalid tar header: {exc}") from exc

    def _proc_pax(self, archive):
        if self.size < 0:
            raise ValueError("negative PAX header size")
        stream = archive.fileobj

        def checked_read(size):
            archive.fileobj = stream
            data = stream.read(size)
            self._check_pax_block(data)
            return data

        # tarfile first reads the aligned PAX block, then reads the next header.
        # Check only that first read, without seeking or taking over PAX decoding.
        archive.fileobj = SimpleNamespace(read=checked_read)
        try:
            return super()._proc_pax(archive)
        finally:
            archive.fileobj = stream

    def _check_pax_block(self, data):
        padding = (-self.size) % tarfile.BLOCKSIZE
        if len(data) != self.size + padding:
            raise ValueError("truncated PAX header block")
        if data[self.size:] != b"\0" * padding:
            raise ValueError("nonzero PAX header padding")

        # The declared size must be filled by complete length-prefixed records.
        pos = 0
        while pos < self.size:
            match = PAX_RECORD_LENGTH.match(data, pos, self.size)
            if not match:
                raise ValueError("invalid PAX header records")
            start = match.end()
            end = pos + int(match[1])
            if (end < start + 3 or end > self.size or data[end - 1] != 0x0A
                    or data.find(b"=", start, end - 1) <= start):
                raise ValueError("invalid PAX header records")
            pos = end


class TarTail:
    """Track decoded bytes, including any tarfile reads ahead of its logical position."""

    def __init__(self, stream):
        self.stream = stream
        self.size = self.last_nonzero_end = 0

    def read(self, size):
        chunk = self.stream.read(size)
        if nonzero := chunk.rstrip(b"\0"):
            self.last_nonzero_end = self.size + len(nonzero)
        self.size += len(chunk)
        return chunk

    def check(self, offset):
        # Drain to EOF to validate the gzip trailer, if present.
        while self.read(CHUNK):
            pass
        tail_size = self.size - offset
        if tail_size < 2 * tarfile.BLOCKSIZE:
            raise ValueError("missing tar end blocks")
        if self.last_nonzero_end > offset:
            raise ValueError("nonzero tar end block or trailing tar data")
        if tail_size % tarfile.BLOCKSIZE:
            raise ValueError("partial tar padding block")


def scan_archive(source, url, expected, seen, report):
    decoded = gzip.GzipFile(fileobj=source) if url.endswith(".gz") else nullcontext(source)
    with decoded as stream:
        tracked = TarTail(stream)
        with tarfile.open(fileobj=tracked, mode="r|", tarinfo=StrictTarInfo) as archive:
            offset = scan_members(archive, url, expected, seen, report)
        tracked.check(offset)


def scan_members(archive, url, expected, seen, report):
    offset = 0
    for member in archive:
        offset = archive.offset
        name = member.name
        report["members"] += 1
        if name in seen:
            report["extra"].append({"path": name, "archive": url, "reason": "duplicate member"})
        elif name not in expected:
            report["extra"].append({"path": name, "archive": url, "reason": "not in manifest"})
        seen.add(name)
        source_file = archive.extractfile(member) if member.type in (tarfile.REGTYPE, tarfile.AREGTYPE) else None
        if source_file is None or member.sparse is not None:
            report["errors"].append(f"{url}: not a regular file: {name!r}")
            continue
        with source_file:
            digest, size = digest_file(source_file)
        padding = (-member.size) % tarfile.BLOCKSIZE
        if padding:
            # The extracted stream ends at the payload. Read its padding from the tar stream.
            slack = archive.fileobj.read(padding)
            if len(slack) != padding:
                raise ValueError(f"truncated tar member padding: {name!r}")
            if slack != b"\0" * padding:
                report["errors"].append(f"{url}: nonzero tar member padding: {name!r}")
        if entry := expected.get(name):
            if size != entry.size:
                report["size_differences"].append({"path": name, "expected": entry.size, "actual": size})
            if digest != entry.sha256:
                report["hash_differences"].append({"path": name, "expected": entry.sha256, "actual": digest})
    return offset


def verify_backup(executable, prefix):
    keys = ("missing", "extra", "size_differences", "hash_differences", "errors")
    report = {key: [] for key in keys}
    report.update(prefix=prefix, manifest_files=0, archives=0, members=0)
    errors = (OSError, ValueError, EOFError, subprocess.SubprocessError, tarfile.TarError, zlib.error)
    seen = set()
    expected = None
    try:
        prefix = storage_prefix(prefix)
        if executable is None:
            executable = gcloud()
        with cat_object(executable, f"{prefix}/manifest.tsv") as source:
            with io.TextIOWrapper(source, encoding="utf-8", newline="") as lines:
                expected = parse_manifest(lines)
        report["manifest_files"] = len(expected)
        objects = list_objects(executable, prefix)
        if f"{prefix}/manifest.excluded.txt" not in objects:
            report["errors"].append("missing manifest.excluded.txt")
        for url in sorted(set(objects)):
            name = url.removeprefix(prefix + "/")
            if not name.endswith((".tar", ".tar.gz")):
                continue
            if not url.startswith(prefix + "/") or not re.fullmatch(r"[a-zA-Z0-9._~-]+", name):
                report["errors"].append(f"unexpected archive URL: {url!r}")
                continue
            report["archives"] += 1
            try:
                with cat_object(executable, url) as source:
                    scan_archive(source, url, expected, seen, report)
            except errors as exc:
                report["errors"].append(f"{url}: {exc}")
    except errors as exc:
        report["errors"].append(str(exc))
    if expected is not None:
        report["missing"] = sorted(expected.keys() - seen)
    report["counts"] = {
        **{key: len(report[key]) for key in keys},
        **{key: report[key] for key in ("manifest_files", "archives", "members")},
    }
    report["status"] = "FAILED" if any(report[key] for key in keys) else "OK"
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gcs_prefix")
    parser.add_argument("out", type=Path)
    args = parser.parse_args(argv)
    try:
        check_location(args.out)
        report = verify_backup(None, args.gcs_prefix)
        write_lines(args.out, [json.dumps(report, indent=2, sort_keys=True)])
    except (OSError, ValueError) as exc:
        print(f"verify backup: {exc}", file=sys.stderr)
        return 1
    return int(report["status"] != "OK")
