"""Compare targets with the archived CDN77 mirror without feeding it into replay."""

from collections import Counter, defaultdict
from pathlib import Path
import pickle
import re

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import detector_replay as replay


REGIONS = Path(__file__).resolve().parents[1] / "inputs/scan57k_cdn77_regions.txt"


def target_payload(paths, ids):
    rows = defaultdict(Counter)
    values = pa.array(ids, type=pa.int64())
    for path in paths:
        with pq.ParquetFile(path) as parquet:
            schema = parquet.schema_arrow
            names = sorted(schema.names)
            if len(names) != len(set(names)) or schema.field("source_id").type != pa.int64():
                raise ValueError(f"{path.name}: invalid mirror compare schema")
            types = tuple(str(schema.field(name).type) for name in names)
            for batch in parquet.iter_batches(columns=names, batch_size=256):
                matched = batch.filter(pc.is_in(batch["source_id"], value_set=values, skip_nulls=True))
                for row in matched.to_pylist():
                    # Encoder only. Keep nested order, exact floats, integer IDs and duplicate rows.
                    rows[row["source_id"]][pickle.dumps((types, tuple(row[n] for n in names)), protocol=4)] += 1
    return rows


def compare(store, files, raw, work, region, ids):
    prefix = f"dr4_raw_cdn77/{region}/"
    manifest = store.get_json(prefix + "_mirror_manifest.json")
    if manifest is None or manifest.get("tile_id") != region:
        raise ValueError("Missing or invalid CDN77 mirror manifest")
    entries = {}
    for item in manifest["files"]:
        name = item["gcs_blob"]
        key = name.removeprefix(prefix)
        product, sep, leaf = key.partition("/")
        if (key == name or product not in replay.TABLES or not sep or key in entries
                or not re.fullmatch(r"[\w.=-]+\.parquet", leaf, re.ASCII)):
            raise ValueError(f"Invalid or duplicate CDN77 manifest entry: {name}")
        entries[key] = item
    if manifest.get("n_files", len(entries)) != len(entries):
        raise ValueError("CDN77 manifest file count mismatch")
    primary = {}
    for product, paths in raw.items():
        product_files = [f for f in files if f.product == product]
        for f, path in zip(product_files, paths, strict=True):
            key = f"{product}/{path.name}"
            if key in primary:
                raise ValueError(f"Ambiguous ESA basename in CDN77 comparison: {key}")
            primary[key] = f, path
    diff = replay.Differences()
    changed = set()
    for difference, keys in (("mirror_file_missing", primary.keys() - entries.keys()),
                             ("mirror_file_extra", entries.keys() - primary.keys())):
        for key in sorted(keys):
            diff.add(difference, file=key)
            changed.add(key.split("/")[0])
    alternatives = defaultdict(list)
    for key, entry in sorted(entries.items()):
        product = key.split("/")[0]
        try:
            pin = store.describe(entry["gcs_blob"])
        except replay.ObjectMissing:
            diff.add("mirror_object_missing", file=key)
            changed.add(product)
            continue
        recorded = entry.get("md5") or entry.get("md5_hash")
        object_md5 = replay.md5_hex(pin.md5_hash) if pin.md5_hash else None
        if int(entry["bytes"]) != pin.size or (recorded and object_md5 and replay.md5_hex(recorded) != object_md5):
            diff.add("mirror_manifest_mismatch", file=key)
        f, primary_path = primary.get(key, (None, None))
        if f is not None and pin.size == f.size and object_md5 == f.md5:
            alternatives[product].append(primary_path)
        else:
            changed.add(product)
            alternatives[product].append(pin)
            if f is not None:
                diff.add("whole_file_differs", file=key, esa_md5=f.md5, mirror_md5=object_md5)

    for product in sorted(changed):
        official = target_payload(raw.get(product, []), ids)
        mirror = defaultdict(Counter)
        for item in alternatives[product]:
            if isinstance(item, Path):
                selected = target_payload([item], ids)
            else:
                path = work / "cdn77-compare.parquet"
                try:
                    store.copy(item, path)
                    if (path.stat().st_size != item.size or
                            (item.md5_hash and replay.digest(path, "md5") != replay.md5_hex(item.md5_hash))):
                        raise ValueError(f"Downloaded CDN77 object failed integrity check: {item.name}")
                    selected = target_payload([path], ids)
                finally:
                    path.unlink(missing_ok=True)
            for sid, rows in selected.items():
                mirror[sid].update(rows)
        for sid in sorted(official.keys() & mirror.keys()):
            if official[sid] != mirror[sid]:
                diff.add("target_rows_differ", product=product, source_id=sid)
        for label, sources in (("target_only_in_staging", official.keys() - mirror.keys()),
                               ("target_only_in_mirror", mirror.keys() - official.keys())):
            for sid in sorted(sources):
                diff.add(label, product=product, source_id=sid)
    return diff.result(samples=diff.samples)
