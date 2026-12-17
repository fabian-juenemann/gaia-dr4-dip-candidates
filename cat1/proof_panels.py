"""Export unchanged proof panels from the withdrawn campaign for non-blind browsing."""

if __name__ == "__main__":
    from cat1.proof_panels import main

    raise SystemExit(main())

import argparse
import csv
import hashlib
from html import escape
import json
from pathlib import Path
import re
import stat
import io
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import candidates as roster_mod, shortlist_scope
from tools.backup_manifest import write_run_manifest
from tools.run_class import MANIFEST_RUN_CLASS_PROBE, RUN_CLASS_PROBE, require_run_manifest


PANEL_NAME = re.compile(r"(?:gold|silver)/[a-z0-9]+(?:_[a-z0-9]+)*_([1-9][0-9]{0,18})\.png")
PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
FIELDS = ("source_id", "candidate_class", "file", "sha256", "bytes", "old_zip_member", "missing_reason")
NO_PANEL = "No panel in the withdrawn campaign ZIP"

HTML_HEAD = """<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Gaia DR4 candidate proof panels</title>
<style>
body { font: 1rem system-ui, sans-serif; margin: 1rem; }
th, td { padding: .4rem; text-align: left; border-bottom: 1px solid #ccc; }
img { display: block; width: 144px; height: 84px; object-fit: contain; }
</style>
<h1>Gaia DR4 candidate proof panels</h1>
<p>These are panels from the withdrawn campaign. Text in the pictures uses old
labels and interpretations, not the current candidate class.</p>
<p><strong>Do not use these panels for blind human review.</strong>
They were made by the old campaign and were seen by the AI reviewers.</p>
<label for="search">Search by source ID or class</label>
<input id="search" type="search" autocomplete="off">
<table>
<thead><tr><th>source_id</th><th>candidate_class</th><th>Panel</th><th>Thumbnail</th></tr></thead>
<tbody id="panels">
"""
HTML_TAIL = """</tbody></table>
<script>
const search = document.getElementById('search');
const rows = document.getElementById('panels').rows;
search.addEventListener('input', () => {
  const query = search.value.trim().toLowerCase();
  for (const row of rows) {
    const id = row.cells[0].textContent;
    const label = row.cells[1].textContent.toLowerCase();
    row.hidden = !id.includes(query) && !label.includes(query);
  }
});
</script>
</html>
"""


def read_sources(path, with_classes=False, *, data_root=None):
    if with_classes:
        root = data_root
        if root is None and Path(path).parent.name in ("tables", "tiers"):
            root = Path(path).parent.parent
        rows = shortlist_scope.read_shortlist_classes(path, data_root=root)
        return {row["source_id"]: row["candidate_class"] for row in rows}
    fields = {"source_id": pa.int64()}
    with pq.ParquetFile(path) as parquet:
        schema = parquet.schema_arrow
        if len(set(schema.names)) != len(schema.names):
            raise ValueError(f"{path}: duplicate columns")
        for name, dtype in fields.items():
            if name not in schema.names or schema.field(name).type != dtype:
                raise ValueError(f"{path}: expected {name} as {dtype}")
        rows = parquet.read(columns=list(fields)).to_pylist()
    sources = {}
    for row in rows:
        source_id = row["source_id"]
        if source_id is None or source_id <= 0:
            raise ValueError(f"{path}: invalid source_id {source_id!r}")
        if source_id in sources:
            raise ValueError(f"{path}: duplicate source_id {source_id}")
        sources[source_id] = None
    return sources


def panel_members(archive):
    """Validate all member names and return the PNG members of each source, sorted by name.

    The withdrawn ZIP can hold two different panels of one source. Both are kept, none is chosen.
    """
    paths = set()
    panels = {}
    for member in archive.infolist():
        name = member.orig_filename
        if name in paths:
            raise ValueError(f"duplicate ZIP member {name!r}")
        paths.add(name)
        mode = stat.S_IFMT(member.external_attr >> 16)
        directory = name in ("gold/", "silver/") and mode in (0, stat.S_IFDIR)
        if member.filename != name or (mode not in (0, stat.S_IFREG) and not directory):
            raise ValueError(f"unsafe ZIP member {name!r}")
        if name == "INDEX.csv":
            continue
        if name in ("gold/", "silver/") and member.file_size == 0:
            continue  # plain directory records
        match = PANEL_NAME.fullmatch(name)
        if match is None:
            raise ValueError(f"unsafe or unexpected ZIP member {name!r}")
        source_id = int(match[1])
        if source_id > 2**63 - 1:
            raise ValueError(f"ZIP member {name!r} has a source_id outside int64")
        panels.setdefault(source_id, []).append(member)
    return {sid: sorted(members, key=lambda m: m.filename) for sid, members in panels.items()}


def copy_panel(archive, member, output):
    data = archive.read(member)
    if not data.startswith(PNG_SIGNATURE):
        raise ValueError(f"ZIP member {member.filename!r} has no PNG signature")
    from PIL import Image
    try:
        with Image.open(io.BytesIO(data)) as image:
            image.load()
    except Exception as exc:
        raise ValueError(f"ZIP member {member.filename!r} is not a complete PNG: {exc}") from exc
    output.write_bytes(data)
    return hashlib.sha256(data).hexdigest(), len(data)


def write_index(output, rows):
    with output.open("w", encoding="utf-8", newline="\n") as page:
        page.write(HTML_HEAD)
        for source_id, label, file, _, _, _, reason in rows:
            page.write(f"<tr><th scope=\"row\">{source_id}</th><td>{escape(label)}</td>")
            if file:
                page.write(
                    f'<td><a href="{file}">Open PNG</a></td><td>'
                    f'<img src="{file}" loading="lazy" width="144" height="84" '
                    f'alt="Proof panel for {source_id}"></td>'
                )
            else:
                page.write(f"<td>{escape(reason)}</td><td></td>")
            page.write("</tr>\n")
        page.write(HTML_TAIL)


def export_panels(zip_path, candidates_path, classes_path, out):
    cand_root = candidates_path.parent.parent if candidates_path.parent.name == "candidates" else candidates_path.parent
    class_root = classes_path.parent.parent if classes_path.parent.name in ("tables", "tiers") else classes_path.parent
    cand_manifest = require_run_manifest(cand_root)
    if class_root != cand_root:
        class_manifest = require_run_manifest(class_root)
        if class_manifest["run_class"] != cand_manifest["run_class"]:
            raise ValueError("Refusing to mix run classes between candidates and classes manifests")
    is_probe = cand_manifest["run_class"] == MANIFEST_RUN_CLASS_PROBE
    candidates = read_sources(candidates_path)
    all_cand_ids, fixed_cand_ids = roster_mod.read_roster_sets(candidates_path)
    if all_cand_ids != set(candidates):
        raise ValueError("Candidate roster changed during read")
    admitted, all_verified_ids = shortlist_scope.read_shortlist_selection(classes_path, data_root=class_root)
    fixed_rows, _ = shortlist_scope.partition_by_origin(admitted)
    fixed_ids = {row["source_id"] for row in fixed_rows}
    classes = {row["source_id"]: row["candidate_class"] for row in admitted}
    try:
        roster_mod.verify_tiers_roster_match(all_cand_ids, fixed_cand_ids, fixed_rows, all_verified_ids)
    except ValueError as exc:
        missing = sorted(fixed_cand_ids - fixed_ids)
        extra = sorted(fixed_ids - fixed_cand_ids)
        all_missing = sorted(all_cand_ids - all_verified_ids)
        all_extra = sorted(all_verified_ids - all_cand_ids)
        raise ValueError(
            f"candidate and class source_id sets differ: {exc} "
            f"(fixed missing {missing}, fixed extra {extra}; "
            f"all-roster missing {all_missing}, all-roster extra {all_extra})"
        ) from exc

    with ZipFile(zip_path) as archive:
        panels = panel_members(archive)
        for folder in (out.resolve(), *out.resolve().parents):
            if folder.name == "kit" or (folder / "answers.csv").exists():
                raise ValueError(f"old panels show old tiers and must never go into the blind kit: {out}")
        if out.is_symlink() or (out.exists() and (not out.is_dir() or any(out.iterdir()))):
            raise ValueError(f"output must be an absent or empty directory: {out}")
        out.parent.mkdir(parents=True, exist_ok=True)
        # atomic-publication: out
        with TemporaryDirectory(prefix=".proof-panels-", dir=out.parent) as temp:
            staging = Path(temp) / "panels"
            staging.mkdir()
            rows, checksums = [], []
            for source_id in sorted(classes):
                if source_id not in panels:
                    rows.append((str(source_id), classes[source_id], None, None, None, None, NO_PANEL))
                    continue
                members = panels[source_id]
                for k, member in enumerate(members, start=1):
                    file = f"{source_id}.png" if len(members) == 1 else f"{source_id}_{k}.png"
                    sha256, size = copy_panel(archive, member, staging / file)
                    rows.append((str(source_id), classes[source_id], file, sha256, size, member.filename, None))
                    checksums.append(f"{sha256}  {file}\n")

            with (staging / "panels.csv").open("w", encoding="utf-8", newline="") as manifest:
                writer = csv.writer(manifest, lineterminator="\n")
                writer.writerow(FIELDS)
                writer.writerows(rows)
            (staging / "SHA256SUMS").write_text("".join(checksums), encoding="ascii", newline="\n")
            write_index(staging / "index.html", rows)

            extras = sorted(m.filename for source_id in panels.keys() - classes.keys() for m in panels[source_id])
            summary = {
                "candidates": len(classes),
                "zip_members": len(archive.infolist()),
                "zip_panels": sum(len(members) for members in panels.values()),
                "sources_with_several_panels": sorted(str(s) for s in classes if len(panels.get(s, ())) > 1),
                "metadata_members": ["INDEX.csv"] if "INDEX.csv" in archive.namelist() else [],
                "panels_written": len(checksums),
                "missing_panels": sum(1 for s in classes if s not in panels),
                "extra_panels": len(extras),
                "extra_members": extras,
                **({"run_class": MANIFEST_RUN_CLASS_PROBE} if is_probe else {}),
            }
            (staging / "summary.json").write_text(
                json.dumps(summary, indent=2) + "\n", encoding="utf-8", newline="\n"
            )
            if is_probe:
                write_run_manifest(staging, RUN_CLASS_PROBE, commit_sha=cand_manifest["commit_sha"], hash_files=True)
            if out.exists():
                out.rmdir()
            staging.rename(out)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("zip", "candidates", "classes", "out"):
        parser.add_argument(f"--{option}", required=True, type=Path)
    args = parser.parse_args(argv)
    export_panels(args.zip, args.candidates, args.classes, args.out)
