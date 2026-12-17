"""Recover campaign windows by lookup in the archived detector JSON generations."""

import os
if __name__ == "__main__":
    from cat1.recover_windows import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import re

import pyarrow as pa
import pyarrow.parquet as pq

from . import campaign57k_inputs as inputs, config as cfg


PROJECT = os.environ.get("GAIA_GCP_PROJECT", "your-gcp-project")
BUCKET = f"{PROJECT}-data"
PREFIX = "v1_release/inputs/all57k_recovered_detector_windows_v1"
PARQUET, RECEIPT = PREFIX + ".parquet", PREFIX + ".json"
LOCK = Path(__file__).resolve().parents[1] / "inputs" / "all57k_detector_generations.tsv"
PATHS = {"v21": "dr4_night_v21/tiles/{}/detections_v21.json",
         "v1": "dr4_v1_r2/calibrated/tiles/{}/detections_v1.json"}
FAMILY = {"v21": "v2.1", "v1": "v1_r2"}
EXPECTED = {"v2.1": 15069, "v1_r2": 908, "dynamical": 298}
EXPECTED_OBJECTS = 1804
ROSTER_SHA256 = "6899ec8e66a2e7e010052e04c5cd5e8faff2ddf22638a675b5c96684c944e372"
TOLERANCE = Decimal("0.000005")
RECOVERED = "RECOVERED"
DYNAMICAL = "DYNAMICAL_NO_WINDOW"
DYNAMICAL_REASON = "NSS/BH astrometric intake has no photometric detector event window"
MARK_BASIS = "RECOVERED_DETECTOR_WINDOW"
EVENT = re.compile(r"(?:b1:)?(v21|v1):([0-9A-B][0-3]*):([1-9][0-9]*):(ev)?(0|[1-9][0-9]*)", re.ASCII)
GEN = re.compile(r"[1-9][0-9]*", re.ASCII)
SHA = re.compile(r"[a-f0-9]{64}")
TIME = {"unit": f"days, {cfg.TIME_SCALE}"}
SCHEMA = pa.schema([
    ("source_id", pa.int64()), ("event_id", pa.string()),
    pa.field("t_start_gaia", pa.float64(), metadata=TIME),
    pa.field("t_end_gaia", pa.float64(), metadata=TIME),
    ("detector_family", pa.string()), ("source_object_path", pa.string()),
    ("object_generation", pa.string()),
    pa.field("match_residual_days", pa.float64(), metadata={"unit": "days"}),
    ("status", pa.string()), ("reason", pa.string()),
])


def sha256(body):
    return hashlib.sha256(body).hexdigest()


def event_key(row):
    return row["source_id"], row["event_id"]


def absent(row):
    return all(row[k] is None for k in ("t_start_gaia", "t_end_gaia", "transit_id"))


def location(row):
    sid, eid = event_key(row)
    match = EVENT.fullmatch(eid)
    if not match or match[3] != str(sid) or bool(match[4]) != (match[1] == "v1"):
        raise ValueError(f"invalid campaign detector event identity {eid!r}")
    family, tile, ordinal = match[1], match[2], int(match[5])
    return family, tile, ordinal


def read_roster(body):
    parquet = pq.ParquetFile(pa.BufferReader(body))
    fields = ["source_id", "event_id", "tile_id", "transit_id", "sign", *inputs.WINDOW]
    inputs.required_columns(parquet.schema_arrow, fields, inputs.TARGET)
    keys, missing = set(), []
    for row in parquet.read(columns=fields).to_pylist():
        sid, eid = key = event_key(row)
        if sid is None or sid <= 0 or not isinstance(eid, str) or not eid or key in keys:
            raise ValueError(f"invalid or duplicate roster key {key!r}")
        keys.add(key)
        row.update({name: inputs.number(row[name]) for name in inputs.WINDOW})
        if not absent(row):
            continue
        if row["sign"] == "non_variable_dynamical":
            if row["t_peak_gaia"] is not None:
                raise ValueError(f"dynamical row has a photometric peak {eid!r}")
        else:
            _, tile, _ = location(row)
            if row["t_peak_gaia"] is None or tile != row["tile_id"]:
                raise ValueError(f"missing peak or inconsistent tile for {eid!r}")
        missing.append(row)
    return missing


def source_id(value):
    # Accept decimal strings as written by some exports. Never coerce floats, even integral ones.
    if isinstance(value, str) and GEN.fullmatch(value) and len(value) <= 19:
        value = int(value)
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError(f"detector source_id must be an exact int64: {value!r}")
    return value


def detector_events(body, family, wanted):
    # Keep JSON's native integers and binary64 measurements. The archives may contain NaN outside
    # the event time fields. Only time fields on candidate events are interpreted here.
    records = json.loads(body)
    if not isinstance(records, list):
        raise ValueError("detector object must contain a JSON array")
    index = defaultdict(list)
    for i, record in enumerate(records):
        if not isinstance(record, dict):
            raise ValueError("invalid detector JSON record")
        sid = source_id(record.get("source_id"))
        if sid not in wanted:
            continue
        if family == "v21":
            index[sid].append((i, record))
        else:
            nested = record.get("all_events")
            if not isinstance(nested, list) or not all(isinstance(e, dict) for e in nested):
                raise ValueError(f"invalid detector v1 all_events for {sid}")
            for j, event in enumerate(nested):
                rank = event.get("event_rank", j)
                if type(rank) is not int or rank < 0:
                    raise ValueError(f"invalid detector v1 event rank for {sid}")
                if "source_id" in event and source_id(event["source_id"]) != sid:
                    raise ValueError(f"inconsistent nested detector source ID for {sid}")
                index[sid].append((rank, event))
    return index


def within_time_tolerance(a, b):
    """Compare times within the inclusive 5e-6 day serialization tolerance."""
    return abs(Decimal(str(a)) - Decimal(str(b))) <= TOLERANCE


def symmetric_window(start, end, peak, half_width):
    p = Decimal(str(peak))
    half = Decimal(half_width)
    return within_time_tolerance(start, p - half) and within_time_tolerance(end, p + half)


def synthetic(start, end, peak):
    return symmetric_window(start, end, peak, "0.5")


def matching_peak_residual(family, peak, target_peak):
    """Return the signed residual for compatible finite peaks, or None for a mismatch."""
    residual = Decimal(str(peak)) - Decimal(str(target_peak))
    if (family == "v21" and abs(residual) <= TOLERANCE) or (family == "v1" and peak == target_peak):
        return residual
    return None


def match_event(row, index, path, generation):
    sid, eid = event_key(row)
    family, _, ordinal = location(row)
    base = dict(source_id=sid, event_id=eid, detector_family=FAMILY[family],
                source_object_path=path, object_generation=generation)
    target_peak = row["t_peak_gaia"]
    matches = []
    for rank, event in index.get(sid, ()):
        peak = inputs.number(event.get("t_peak"))
        if peak is None:
            continue
        residual = matching_peak_residual(family, peak, target_peak)
        if residual is not None:
            matches.append((rank, event, peak, float(residual)))
    if not matches:
        return dict(base, status="NO_MATCH", reason="no exact source ID and compatible detector peak")
    if len(matches) != 1:
        return dict(base, status="AMBIGUOUS_MATCH", reason=f"{len(matches)} detector records match source ID and peak")
    rank, event, peak, residual = matches[0]
    base["match_residual_days"] = residual
    raw_id = event.get("event_id")
    local_id = str(ordinal) if family == "v21" else f"ev{ordinal}"
    id_ok = (raw_id is None or raw_id in (eid, eid.removeprefix("b1:"), local_id)
             or (family == "v21" and type(raw_id) is int and raw_id == ordinal))
    if rank != ordinal or not id_ok:
        return dict(base, status="EVENT_ID_MISMATCH", reason="detector event ordinal or ID differs from roster")
    start, end = (inputs.number(event.get(k)) for k in ("t_start", "t_end"))
    if start is None or end is None or start > end:
        return dict(base, status="INVALID_WINDOW", reason="missing, nonfinite or reversed detector endpoints")
    if synthetic(start, end, peak) or synthetic(start, end, target_peak):
        return dict(base, status="SYNTHETIC_WINDOW", reason="rejected peak plus or minus 0.5 day window")
    # Detector v2.1 may report a peak outside its trimmed interval. Do not shift the bounds.
    return dict(base, t_start_gaia=start, t_end_gaia=end, status=RECOVERED)


def recover(rows, read_blob, *, workers=8):
    """read_blob(path) returns generation and raw JSON bytes, once per tile object."""
    groups, output = defaultdict(list), []
    for row in rows:
        if row["sign"] == "non_variable_dynamical":
            sid, eid = event_key(row)
            output.append(dict(source_id=sid, event_id=eid, status=DYNAMICAL, reason=DYNAMICAL_REASON))
        else:
            family, tile, _ = location(row)
            groups[(family, PATHS[family].format(tile))].append(row)

    def tile_result(key):
        family, path = key
        targets = groups[key]
        generation, body = read_blob(path)
        if not isinstance(generation, str) or not GEN.fullmatch(generation):
            raise ValueError(f"invalid generation for {path}")
        index = detector_events(body, family, {r["source_id"] for r in targets})
        pin = dict(generation=generation, sha256=sha256(body), bytes=len(body))
        return path, pin, [match_event(r, index, path, generation) for r in targets]

    objects = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for path, pin, result in pool.map(tile_result, sorted(groups)):
            objects[path] = pin
            output.extend(result)
    return sorted(output, key=event_key), objects


def products(rows, objects, roster, roster_generation):
    stream = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), stream, compression="zstd")
    body = stream.getvalue()
    counts = dict(Counter(r["status"] for r in rows))
    families = dict(Counter(r.get("detector_family") or "dynamical" for r in rows))
    complete = not (counts.keys() - {RECOVERED, DYNAMICAL})
    receipt = dict(version=1, status="COMPLETE" if complete else "FAILED", time_scale=cfg.TIME_SCALE,
                   target=dict(path=inputs.TARGET, sha256=sha256(roster), generation=roster_generation),
                   parquet=dict(path=PARQUET, sha256=sha256(body), bytes=len(body), rows=len(rows)),
                   counts=counts, detector_family_counts=families, detector_objects=objects,
                   object_count=len(objects), object_bytes=sum(p["bytes"] for p in objects.values()))
    return body, receipt


def stage_into(snapshot, sources):
    """Overlay only a complete, receipted recovery for this exact staged roster."""
    if not any(path in snapshot.pins or (snapshot.root / path).exists() for path in (PARQUET, RECEIPT)):
        return
    receipt = inputs.json_object(snapshot.body(RECEIPT))
    body = snapshot.body(PARQUET)
    with pq.ParquetFile(pa.BufferReader(body)) as parquet:
        if not parquet.schema_arrow.equals(SCHEMA, check_metadata=True):
            raise ValueError("unexpected detector window recovery schema")
        rows = parquet.read().to_pylist()
    expected_target = dict(path=inputs.TARGET, **snapshot.used[inputs.TARGET])
    if (receipt.get("version") != 1 or receipt.get("status") != "COMPLETE"
            or receipt.get("time_scale") != cfg.TIME_SCALE or receipt.get("target") != expected_target
            or receipt.get("parquet") != dict(path=PARQUET, sha256=sha256(body), bytes=len(body), rows=len(rows))):
        raise ValueError("recovery receipt does not match the roster or recovered Parquet")

    targets = {event_key(r): r for group in sources.values() for r in group if absent(r)}
    objects = receipt.get("detector_objects")
    if not isinstance(objects, dict) or receipt.get("object_count") != len(objects):
        raise ValueError("invalid detector object map in recovery receipt")
    seen, used, statuses, families, overlays = set(), set(), Counter(), Counter(), []
    for row in rows:
        key = event_key(row)
        if key in seen or key not in targets:
            raise ValueError(f"duplicate or foreign recovery row {key!r}")
        seen.add(key)
        target = targets[key]
        status = row["status"]
        endpoints = row["t_start_gaia"], row["t_end_gaia"]
        family, path, generation, residual = (row[k] for k in
            ("detector_family", "source_object_path", "object_generation", "match_residual_days"))
        statuses[status] += 1
        families[family or "dynamical"] += 1
        if target["sign"] == "non_variable_dynamical":
            if (status != DYNAMICAL or row["reason"] != DYNAMICAL_REASON or target["t_peak_gaia"] is not None
                    or any(v is not None for v in (*endpoints, family, path, generation, residual))):
                raise ValueError(f"invalid dynamical recovery row {key!r}")
            overlays.append((target, dict(recovery_reason=DYNAMICAL_REASON)))
            continue
        detector, tile, _ = location(target)
        peak = target["t_peak_gaia"]
        start, end = map(inputs.number, endpoints)
        residual = inputs.number(residual)
        compatible = residual is not None and (within_time_tolerance(residual, 0) if detector == "v21"
                                               else residual == 0)
        if (status != RECOVERED or row["reason"] is not None or start is None or end is None or start > end
                or peak is None or family != FAMILY[detector] or path != PATHS[detector].format(tile)
                or not compatible or synthetic(start, end, peak)):
            raise ValueError(f"invalid recovered detector window {key!r}")
        pin = objects.get(path)
        if (not isinstance(pin, dict) or pin.get("generation") != generation
                or not GEN.fullmatch(str(generation)) or not SHA.fullmatch(str(pin.get("sha256")))
                or type(pin.get("bytes")) is not int or pin["bytes"] <= 0):
            raise ValueError(f"invalid recovery object pin for {path!r}")
        if snapshot.pins.get(path) != {k: pin[k] for k in ("generation", "sha256")}:
            raise ValueError(f"recovery object does not match the frozen detector pin for {path!r}")
        used.add(path)
        overlays.append((target, dict(t_start_gaia=start, t_end_gaia=end, recovered_window=True)))
    if (seen != targets.keys() or used != objects.keys() or receipt.get("counts") != dict(statuses)
            or receipt.get("detector_family_counts") != dict(families)
            or receipt.get("object_bytes") != sum(pin["bytes"] for pin in objects.values())):
        raise ValueError("recovery receipt does not cover the exact missing roster and detector objects")
    for target, overlay in overlays:
        target.update(overlay)


def read_lock(path):
    pins = {}
    for line in path.read_text(encoding="ascii").splitlines():
        if line.startswith("#"):
            continue
        family, tile, generation, size = line.split("\t")
        key = PATHS[family].format(tile)
        if key in pins or not GEN.fullmatch(generation) or not GEN.fullmatch(size):
            raise ValueError(f"invalid historical object pin for {key}")
        pins[key] = (generation, int(size))
    return pins


def publish(bucket, body, receipt_body):
    from google.api_core.exceptions import PreconditionFailed

    def create_or_verify(path, payload, content_type):
        try:
            bucket.blob(path).upload_from_string(payload, content_type=content_type,
                                                 if_generation_match=0, checksum="crc32c")
        except PreconditionFailed:
            existing = bucket.get_blob(path, timeout=60)
            if existing is None or not GEN.fullmatch(str(existing.generation)) or (
                    existing.download_as_bytes(if_generation_match=existing.generation, timeout=60,
                                               checksum="crc32c") != payload):
                raise ValueError(f"Existing recovery object differs from the create-only payload: {path}") from None

    # The final receipt makes the deterministic Parquet consumable. A retry
    # can adopt the exact orphan after comparing the pinned generation's bytes.
    create_or_verify(PARQUET, body, "application/vnd.apache.parquet")
    create_or_verify(RECEIPT, receipt_body, "application/json")


def run(bucket, out, *, workers, upload):
    blob = bucket.get_blob(inputs.TARGET, timeout=60)
    if blob is None or not GEN.fullmatch(str(blob.generation)):
        raise ValueError("missing campaign roster object or generation")
    roster = blob.download_as_bytes(if_generation_match=blob.generation, timeout=60, checksum="crc32c")
    if sha256(roster) != ROSTER_SHA256:
        raise ValueError("campaign roster SHA-256 differs from the audited input")
    rows = read_roster(roster)
    locations = [location(r) for r in rows if r["sign"] != "non_variable_dynamical"]
    counts = Counter(FAMILY[f] for f, _, _ in locations)
    counts["dynamical"] = len(rows) - len(locations)
    lock = read_lock(LOCK)
    needed = {PATHS[f].format(t) for f, t, _ in locations}
    if counts != EXPECTED or len(needed) != EXPECTED_OBJECTS or not needed <= lock.keys():
        raise ValueError("historical pins do not cover the expected campaign recovery cohorts")
    pins = {path: lock[path] for path in needed}

    def read_blob(path):
        generation, size = pins[path]
        source = bucket.blob(path, generation=int(generation))
        body = source.download_as_bytes(if_generation_match=int(generation), timeout=90, checksum="crc32c")
        if len(body) != size:
            raise ValueError(f"historical detector object byte count mismatch for {path}#{generation}")
        return generation, body

    out.mkdir(parents=True, exist_ok=False)
    result, objects = recover(rows, read_blob, workers=workers)
    body, receipt = products(result, objects, roster, str(blob.generation))
    receipt_body = (json.dumps(receipt, sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")
    (out / Path(PARQUET).name).write_bytes(body)
    (out / Path(RECEIPT).name).write_bytes(receipt_body)
    print(json.dumps({key: receipt[key] for key in ("counts", "parquet", "object_count", "object_bytes")},
                     sort_keys=True), flush=True)
    if receipt["counts"] != {RECOVERED: sum(EXPECTED.values()) - EXPECTED["dynamical"],
                              DYNAMICAL: EXPECTED["dynamical"]}:
        raise ValueError(f"window recovery is incomplete. See local row diagnostics in {out}")
    if upload:
        publish(bucket, body, receipt_body)


def main(argv=None):
    from tools.backup_manifest import OutputMembers, staged_output

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="Fresh local output directory")
    parser.add_argument("--workers", type=int, default=8, choices=range(1, 33), metavar="1..32")
    parser.add_argument("--publish", action="store_true", help="Create the Parquet and receipt in GCS")
    args = parser.parse_args(argv)
    # Imported only on the VM. Offline tests and the offline scorer do not need the GCS SDK.
    from google.auth.compute_engine import Credentials
    from google.cloud import storage

    members = OutputMembers(required=(Path(PARQUET).name, Path(RECEIPT).name))
    with staged_output(args.out, members=members) as output:
        run(storage.Client(project=PROJECT, credentials=Credentials()).bucket(BUCKET),
            output, workers=args.workers, upload=args.publish)
