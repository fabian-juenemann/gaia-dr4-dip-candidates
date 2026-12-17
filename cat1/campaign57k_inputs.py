"""Verify an offline, generation-pinned campaign snapshot against ESA extract receipts."""

from collections import Counter, defaultdict
import hashlib
import json
import math
import re

import pyarrow as pa
import pyarrow.parquet as pq

from . import events


TARGET = "v1_release/inputs/all57k_targets.parquet"
EXTRACT = "v1_release/esa_full/EpochPhotometry"
INDEX = "v1_release/esa_full_staging/EpochPhotometry/_index"
INDEX_NAMES = ("_MD5SUM.txt", "_data_file_sizes.txt")
ESA = "https://cdn.gea.esac.esa.int/Gaia/gdr4/Photometry/EpochPhotometry/"
FILE_PATH = re.compile(r"data/region=([0-9A-F][0-3]{0,12})/sector_[0-9]{3}/[\w.=-]+\.parquet", re.ASCII)
WINDOW = events.CAMPAIGN_WINDOW
BAND_FIELDS = [(band, name) for band in events.PHOT_BANDS for name in ("obs_time", "flux", "flux_error")]
TARGET_FIELDS = ["source_id", "event_id", "transit_id", "n_marked_transits", "sign", *WINDOW, "ra", "dec"]
PHOT_FIELDS = ["source_id", "transit_id", *(f"{band}_{name}" for band, name in BAND_FIELDS),
               "esa_file", "esa_file_md5"]
OPTIONAL_PHOT_FIELDS = ("g_n_obs", "phot_ccd_proc_flags", "transit_acq_flags", "transit_proc_flags",
                        "xp_ccd_info_flags", *(f"{band}_mag" for band in events.PHOT_BANDS))


def json_object(raw):
    def unique(pairs):
        record = {}
        for key, value in pairs:
            if key in record:
                raise ValueError(f"duplicate JSON key {key!r}")
            record[key] = value
        return record

    record = json.loads(raw, object_pairs_hook=unique)
    if not isinstance(record, dict):
        raise ValueError("expected a JSON object")
    return record


class Snapshot:
    """Local only. The supplied manifest attests the generations fetched by staging."""

    def __init__(self, root, pins_path):
        self.root = root
        manifest = pins_path.read_bytes()
        self.manifest_sha256 = hashlib.sha256(manifest).hexdigest()
        self.pins = json_object(manifest)["objects"]
        if not isinstance(self.pins, dict):
            raise ValueError("pins must contain an objects map")
        self.used = {}

    def verify(self, key, stream, fingerprint=None):
        pin = self.pins.get(key)
        if (not isinstance(pin, dict) or not re.fullmatch(r"[1-9][0-9]*", str(pin.get("generation")))
                or not re.fullmatch(r"[a-f0-9]{64}", str(pin.get("sha256")))):
            raise ValueError(f"missing or invalid generation/SHA-256 pin for {key}")
        sha = hashlib.sha256()
        md5 = hashlib.md5(usedforsecurity=False) if fingerprint is not None else None
        size = 0
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            size += len(block)
            sha.update(block)
            if md5 is not None:
                md5.update(block)
        if sha.hexdigest() != pin["sha256"]:
            raise ValueError(f"SHA-256 mismatch for {key}")
        if md5 is not None and (size != fingerprint["bytes"] or md5.hexdigest() != fingerprint["md5"]):
            raise ValueError(f"extract receipt checksum/size mismatch for {key}")
        self.used[key] = {k: str(pin[k]) for k in ("generation", "sha256")}
        stream.seek(0)

    def body(self, key):
        with (self.root / key).open("rb") as stream:
            self.verify(key, stream)
            return stream.read()


def required_columns(schema, columns, label):
    if len(set(schema.names)) != len(schema) or not set(columns) <= set(schema.names):
        raise ValueError(f"{label} lacks required columns or has duplicate names")
    for key in ("source_id", "transit_id"):
        if schema.field(key).type != pa.int64():
            raise ValueError(f"{label} {key} must be int64")


def number(value):
    if value is not None and type(value) not in (int, float):
        raise ValueError(f"not a numeric measurement: {value!r}")
    return value if value is not None and math.isfinite(value) else None


def read_targets(snapshot):
    with (snapshot.root / TARGET).open("rb") as stream:
        snapshot.verify(TARGET, stream)
        return parse_targets(stream)


def parse_targets(stream):
    parquet = pq.ParquetFile(stream)
    required_columns(parquet.schema_arrow, TARGET_FIELDS, TARGET)
    rows = parquet.read(columns=TARGET_FIELDS).to_pylist()
    keys, sources = set(), defaultdict(list)
    for row in rows:
        sid, eid, tid = (row[k] for k in ("source_id", "event_id", "transit_id"))
        if (sid is None or sid <= 0 or not isinstance(eid, str) or not eid or eid.strip() != eid
                or (tid is not None and tid <= 0)):
            raise ValueError(f"invalid campaign identity {(sid, eid, tid)!r}")
        if (sid, eid) in keys:
            raise ValueError(f"duplicate campaign event {(sid, eid)!r}")
        keys.add((sid, eid))
        count = row["n_marked_transits"]
        if count is not None and (type(count) is not int or count < 0):
            raise ValueError(f"invalid original marked count for {(sid, eid)!r}")
        if tid is not None and count not in (None, 1):
            raise ValueError(f"scalar transit_id is inconsistent with marked count for {(sid, eid)!r}")
        if row["sign"] not in ("dip", "brightening", "non_variable_dynamical", None):
            raise ValueError(f"invalid campaign sign for {(sid, eid)!r}: {row['sign']!r}")
        for name in (*WINDOW, "ra", "dec"):
            row[name] = number(row[name])
        start, _, end = (row[name] for name in WINDOW)
        if start is not None and end is not None and start > end:
            raise ValueError(f"inverted campaign window for {(sid, eid)!r}")
        sources[sid].append(row)
    if not sources:
        raise ValueError("empty campaign roster")
    return sources


def read_index(snapshot):
    bodies = {name: snapshot.body(f"{INDEX}/{name}").decode("ascii").splitlines() for name in INDEX_NAMES}
    md5s = {}
    for line in filter(str.strip, bodies[INDEX_NAMES[0]]):
        digest, path = line.split(maxsplit=1)
        path = path.removeprefix("*").removeprefix("./")
        if not FILE_PATH.fullmatch(path) or not re.fullmatch(r"[a-fA-F0-9]{32}", digest) or path in md5s:
            raise ValueError(f"invalid ESA MD5 index entry {line!r}")
        md5s[path] = digest.lower()
    regions, seen = defaultdict(list), set()
    for line in filter(str.strip, bodies[INDEX_NAMES[1]]):
        path, size = line.split("\t")
        path = path.removeprefix("*").removeprefix("./")
        match = FILE_PATH.fullmatch(path)
        if not match or path in seen or path not in md5s or not size.isdecimal() or int(size) < 12:
            raise ValueError(f"invalid ESA size index entry {line!r}")
        seen.add(path)
        regions[match[1]].append(dict(path=path, url=ESA + path, bytes=int(size), md5=md5s[path],
                                      status="VERIFIED", md5_verified=True))
    if not seen or seen != md5s.keys():
        raise ValueError("ESA index snapshots must cover the same nonempty file set")
    return {region: sorted(files, key=lambda file: file["path"]) for region, files in regions.items()}


def route(sources, regions):
    mapped = defaultdict(list)
    for sid in sorted(sources):
        hp = sid >> 35
        code = f"{hp >> 24:X}" + "".join(str((hp >> shift) & 3) for shift in range(22, -1, -2))
        region = next((code[:i] for i in range(len(code), 0, -1) if code[:i] in regions), None)
        if region is None:
            raise ValueError(f"no ESA region in the pinned index for source {sid}")
        mapped[region].append(sid)
    return dict(sorted(mapped.items()))


def read_region(snapshot, region, ids, files):
    """Return no measurements for unknown coverage, even when an orphan Parquet exists."""
    receipt_key = f"{EXTRACT}/{region}.json"
    parquet_key = f"{EXTRACT}/{region}.parquet"
    parquet_path = snapshot.root / parquet_key

    def unknown_receipt(reason):
        # Even when we cannot use an extract, a pinned local copy may not be missing.
        if parquet_key in snapshot.pins and not parquet_path.is_file():
            raise ValueError(f"pinned object missing on disk: {parquet_key}")
        return {}, reason

    try:
        body = snapshot.body(receipt_key)
    except FileNotFoundError as exc:
        if receipt_key in snapshot.pins:
            raise ValueError(f"pinned object missing on disk: {receipt_key}") from exc
        return unknown_receipt("missing extract receipt")
    receipt = json_object(body)
    if receipt.get("status") == "FAILED" and receipt.get("region") == region:
        return unknown_receipt("extract receipt reports failure")
    expected = dict(version=1, region=region, status="COMPLETE", target_source_ids=ids,
                    index_sha256={n: snapshot.used[f"{INDEX}/{n}"]["sha256"] for n in INDEX_NAMES},
                    bytes_verified=sum(file["bytes"] for file in files), files=files)
    # Canonical JSON comparison also distinguishes true from 1 and int64 IDs from floats.
    if json.dumps({k: receipt.get(k) for k in expected}, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError(f"{region}: extract receipt does not match the pinned region plan")
    counts = receipt.get("rows_per_source")
    if (not isinstance(counts, dict) or counts.keys() - {str(sid) for sid in ids}
            or any(type(n) is not int or n <= 0 for n in counts.values())
            or json.dumps(receipt.get("targets_without_rows")) != json.dumps([sid for sid in ids
                                                                              if str(sid) not in counts])
            or type(receipt.get("rows")) is not int or receipt["rows"] != sum(counts.values())):
        raise ValueError(f"{region}: inconsistent extract receipt counts")
    fingerprint = receipt.get("parquet")
    if (not isinstance(fingerprint, dict) or type(fingerprint.get("bytes")) is not int
            or fingerprint["bytes"] <= 0 or not re.fullmatch(r"[a-f0-9]{32}", str(fingerprint.get("md5")))):
        raise ValueError(f"{region}: invalid extract receipt fingerprint")
    try:
        stream = parquet_path.open("rb")
    except FileNotFoundError as exc:
        if parquet_key in snapshot.pins:
            raise ValueError(f"pinned object missing on disk: {parquet_key}") from exc
        return {}, "missing extract Parquet"
    phot, actual = defaultdict(dict), Counter()
    originals = {f["path"]: f["md5"] for f in files}
    with stream:
        snapshot.verify(parquet_key, stream, fingerprint)
        parquet = pq.ParquetFile(stream)
        required_columns(parquet.schema_arrow, PHOT_FIELDS, parquet_key)
        optional = [name for name in OPTIONAL_PHOT_FIELDS if name in parquet.schema_arrow.names]
        for batch in parquet.iter_batches(columns=[*PHOT_FIELDS, *optional]):
            for row in batch.to_pylist():
                sid = row["source_id"]
                if (str(sid) not in counts or row["esa_file"] not in originals
                        or originals[row["esa_file"]] != row["esa_file_md5"]):
                    raise ValueError(f"{region}: foreign source or original file in extract")
                events.add_transit(phot[sid], row, "EpochPhotometry")
                actual[str(sid)] += 1
    if actual != counts:
        raise ValueError(f"{region}: extract rows do not match receipt counts")
    return phot, None
