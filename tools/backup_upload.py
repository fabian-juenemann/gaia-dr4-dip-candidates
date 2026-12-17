"""Stream manifest files to create-only GCS backup archives."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.backup_upload import main

    raise SystemExit(main())

import argparse
from collections import defaultdict
import hashlib
import io
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile

if __package__:
    from .backup_manifest import check_location, open_regular, parse_manifest, sidecar
else:
    from backup_manifest import check_location, open_regular, parse_manifest, sidecar

PROJECT = os.environ.get("GAIA_GCP_PROJECT", "your-gcp-project")
BUCKET = "gs://" + os.environ.get("GAIA_GCS_BUCKET", f"{PROJECT}-data")
PART_BYTES = 1024 ** 3
CREATE_ONLY = "--if-generation-match=0"


def gcloud():
    name = "gcloud.cmd" if sys.platform == "win32" else "gcloud"
    if executable := shutil.which(name):
        return executable
    raise ValueError(f"{name} not found on PATH")


def storage_prefix(value):
    value = value.removesuffix("/")
    if not re.fullmatch(r"gs://[a-z0-9][a-z0-9._-]*/[a-zA-Z0-9_./-]+", value):
        raise ValueError("expected a gs://bucket/path prefix without wildcards or spaces")
    if any(p in ("", ".", "..") for p in value[5:].split("/")):
        raise ValueError("invalid GCS prefix component")
    return value


def release_prefix(value):
    value = storage_prefix(value)
    if not value.startswith(f"{BUCKET}/v1_release/"):
        raise ValueError(f"uploads must go under {BUCKET}/v1_release/")
    return value


def storage_command(executable, *args):
    return [executable, "storage", *args, f"--project={PROJECT}"]


def storage_upload_env():
    # Composite uploads need temporary objects and permission to delete them.
    return dict(os.environ, CLOUDSDK_STORAGE_PARALLEL_COMPOSITE_UPLOAD_ENABLED="False")


def abort_upload(process):
    if sys.platform == "win32" and process.poll() is None:
        # gcloud.cmd launches a child. Stop the tree before the child can see EOF.
        subprocess.run(["taskkill.exe", "/T", "/F", "/PID", str(process.pid)],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
    if process.poll() is None:
        process.kill()


def upload_stream(executable, url, write):
    command = storage_command(executable, "cp", "-", url, CREATE_ONLY)
    with subprocess.Popen(command, stdin=subprocess.PIPE, bufsize=0, env=storage_upload_env()) as process:
        # A buffered writer handles short OS pipe writes. Do not send EOF on a producer error.
        with io.BufferedWriter(process.stdin) as sink:
            try:
                write(sink)
                sink.flush()
            except BaseException:
                abort_upload(process)
                try:
                    sink.close()
                except OSError:
                    pass
                raise
        if process.wait():
            raise subprocess.CalledProcessError(process.returncode, command)


def archive_parts(entries, limit=PART_BYTES):
    groups = defaultdict(list)
    for entry in entries:
        folder, sep, _ = entry.path.partition("/")
        if not sep:
            group = "root_files"
        elif re.fullmatch(r"[a-zA-Z0-9_.-]+", folder):
            group = f"folder-{folder}"
        else:
            group = f"folder-~{folder.encode('utf-8').hex()}"
        groups[group].append(entry)
    for group, files in sorted(groups.items()):
        part, size, number = [], 0, 1
        for entry in files:
            if part and size + entry.size > limit:
                yield f"{group}.part-{number:04d}.tar", part
                part, size, number = [], 0, number + 1
            part.append(entry)
            size += entry.size
        if part:
            yield f"{group}.part-{number:04d}.tar", part


class HashReader:
    def __init__(self, source):
        self.source = source
        self.digest = hashlib.sha256()

    def read(self, size):
        chunk = self.source.read(size)
        self.digest.update(chunk)
        return chunk


def write_archive(sink, root, entries):
    with tarfile.open(fileobj=sink, mode="w|") as archive:
        for entry in entries:
            with open_regular(root, entry.path, include_03=True) as source:
                info = tarfile.TarInfo(entry.path)
                info.size = entry.size
                reader = HashReader(source)
                try:
                    archive.addfile(info, reader)
                except OSError as exc:
                    raise OSError(f"{entry.path}: {exc}") from exc
                if source.read(1) or reader.digest.hexdigest() != entry.sha256:
                    raise ValueError(f"file differs from manifest: {entry.path}")


def read_local(path):
    check_location(path)
    with open_regular(path.parent.resolve(strict=True), path.name) as source:
        return source.read()


def upload_backup(executable, root, manifest, prefix):
    prefix = release_prefix(prefix)
    check_location(root, include_03=True)
    root = root.resolve(strict=True)
    if not root.is_dir():
        raise ValueError(f"not a directory: {root}")
    manifest_data = read_local(manifest)
    with io.StringIO(manifest_data.decode("utf-8"), newline="") as source:
        entries = parse_manifest(source)
    excluded_data = read_local(sidecar(manifest, "excluded"))
    unreadable = sidecar(manifest, "unreadable")
    if (unreadable.exists() or unreadable.is_symlink()) and read_local(unreadable):
        raise ValueError("manifest lists unreadable paths")
    for name, part in archive_parts(entries.values()):
        upload_stream(executable, f"{prefix}/{name}", lambda sink: write_archive(sink, root, part))
    upload_stream(executable, f"{prefix}/manifest.excluded.txt", lambda sink: sink.write(excluded_data))
    # Publish the manifest last. It is the input required by the verifier.
    upload_stream(executable, f"{prefix}/manifest.tsv", lambda sink: sink.write(manifest_data))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("gcs_prefix")
    args = parser.parse_args(argv)
    try:
        upload_backup(gcloud(), args.root, args.manifest, args.gcs_prefix)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"backup upload: {exc}", file=sys.stderr)
        return 1
    return 0
