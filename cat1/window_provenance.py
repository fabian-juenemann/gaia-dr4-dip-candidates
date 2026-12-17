"""Reconcile event inputs with archived detector records before marking."""

from collections import Counter, OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor
import json
import re
import subprocess
import threading

import pyarrow as pa
import pyarrow.parquet as pq

from . import campaign57k_inputs as inputs
from . import config as cfg
from . import recover_windows as archived


TABLE = "event_provenance.parquet"
TIMES = ("t_start", "t_peak", "t_end")
FIELDS = (*TIMES, "n_marked_transits", "transit_id", "listed_transit_ids")
FIELD_TYPES = [pa.float64()] * 3 + [pa.int64(), pa.int64(), pa.list_(pa.field("element", pa.int64()))]
DETECTOR = {"v21": "gcs_detector_v21", "v1": "gcs_detector_v1"}
DETECTOR_PREFIXES = ("v21:", "v1:")
CAMPAIGN_PREFIXES = (*DETECTOR_PREFIXES, "poolh:", "poolh_", "indep:")
POOL_H = "pool_h_transit_id"
REPLAY = "verified_detector_replay"
POOL_KEY = re.compile(r"(?:b1:)?poolh:[0-9A-B][0-3]*:([1-9][0-9]*):([1-9][0-9]*)", re.ASCII)
SOURCES = {*DETECTOR.values(), POOL_H, REPLAY, "legacy_list", "packet_genuine", "none"}
CANDIDATE_SOURCES = {*DETECTOR.values(), POOL_H, REPLAY, "none"}
COLUMNS = [
    ("source_id", pa.int64(), "none", "Exact Gaia DR4 source ID"),
    ("event_id", pa.string(), "none", "Exact reviewed or campaign event key, if available"),
    ("reference_event_id", pa.string(), "none", "Exact detector or pinned roster event key used for reconciliation"),
    ("event_sign", pa.string(), "none", "Event sign admitted for marking, null when no event is resolved or recovered"),
    ("event_window_source", pa.string(), "none", ", ".join(sorted(SOURCES))),
    ("status", pa.string(), "none", "match, mismatch, or no detector record"),
    ("reason", pa.string(), "none", "Changed fields, fallback evidence, or reason evidence was rejected"),
    ("gate_passed", pa.bool_(), "none", "False blocks event reconstruction"),
    ("object_path", pa.string(), "none", "Bucket-relative detector JSON or campaign roster path"),
    ("object_generation", pa.string(), "none", "Original bucket object generation"),
    ("object_sha256", pa.string(), "none", "SHA-256 of archived bytes"),
    *((prefix + name, typ, f"days, {cfg.TIME_SCALE}" if name in TIMES else
       "count" if name == "n_marked_transits" else "none", description)
      for prefix, description in (("", "Value admitted for marking"), ("prior_", "Value before the gate"))
      for name, typ in zip(FIELDS, FIELD_TYPES, strict=True)),
]
SCHEMA = pa.schema([pa.field(name, dtype, metadata={"unit": unit}) for name, dtype, unit, _ in COLUMNS])
TEST4_PINNED = "pinned_all57k"
TEST4_REFERENCE_SCHEMA = (SCHEMA.append(pa.field("replay_transit_ids", FIELD_TYPES[-1], metadata={"unit": "none"}))
                         .append(pa.field("reference_origin", pa.string(), metadata={"unit": "none"})))


class NoDetectorRecord(LookupError):
    """No detector evidence was identified for an event with no explicit detector key."""


def column_document():
    return ["## Event provenance Parquet", "",
            "One row per input event in candidate and campaign builds, including blocked events.", "",
            "| Column | Unit | Meaning |", "| --- | --- | --- |",
            *(f"| `{name}` | {unit} | {meaning} |" for name, _, unit, meaning in COLUMNS), ""]


def campaign_values(row):
    return dict(zip(FIELDS, [*(row[name] for name in inputs.WINDOW),
                             row["n_marked_transits"], row["transit_id"], None], strict=True))


def candidate_values(row):
    return dict(zip(FIELDS, [*(row[name] for name in TIMES), row["original_marked"],
                             row.get("transit_id"), row["listed_transit_ids"]], strict=True))


def key(row):
    return row["source_id"], row["event_id"]


def normalized_key(event_id):
    return (event_id or "").lower().removeprefix("b1:")


def is_campaign_key(event_id):
    return normalized_key(event_id).startswith(CAMPAIGN_PREFIXES)


def detector_location(row):
    eid = row.get("reference_event_id", row["event_id"])
    if normalized_key(eid).startswith(DETECTOR_PREFIXES):
        # Recognize the prefix case-insensitively, but require the original exact event key.
        return archived.location(dict(row, event_id=eid))
    return None


def original(index, row, family, ordinal):
    sid, eid = key(row)
    eid = row.get("reference_event_id", eid)
    ranked = [event for rank, event in index.get(sid, ()) if rank == ordinal]
    if not ranked:
        raise LookupError("no original detector row for exact source ID and event ordinal")
    if len(ranked) != 1:
        raise ValueError("ambiguous original detector event ordinal")
    event, = ranked
    raw_id = event.get("event_id")
    local_id = str(ordinal) if family == "v21" else f"ev{ordinal}"
    if raw_id is not None and not (raw_id in (eid, eid.removeprefix("b1:"), local_id)
                                   or (family == "v21" and type(raw_id) is int and raw_id == ordinal)):
        raise ValueError("original detector event ID differs")
    sign = event.get("sign")
    if sign not in ("dip", "brightening") or row["sign"] not in (None, sign):
        raise ValueError("original detector sign differs or is invalid")
    start, peak, end = (inputs.number(event.get(field)) for field in TIMES)
    count = event.get("n_marked_transits")
    if None in (start, peak, end) or start > end:
        raise ValueError("original detector times are missing, nonfinite or reversed")
    if type(count) is not int or not 0 < count < 2**63:
        raise ValueError("original detector marked count is invalid")
    # Detector v2.1 may report a peak outside the trimmed marked span.
    return dict(zip(FIELDS, [start, peak, end, count, None, None], strict=True)), sign


def differences(prior, value, family):
    def equal(name, a, b):
        if family == "v21" and name in TIMES and a is not None and b is not None:
            return archived.within_time_tolerance(a, b)
        return a == b
    return [name for name in FIELDS if not equal(name, prior[name], value[name])]


def pool_values(row):
    tid = row["transit_id"]
    match = POOL_KEY.fullmatch(row["event_id"])
    if type(tid) is not int or not 0 < tid < 2**63 or row["sign"] not in ("dip", "brightening"):
        raise ValueError("invalid Pool H transit identity or sign")
    if not match or match.groups() != (str(row["source_id"]), str(tid)):
        raise ValueError("Pool H transit ID differs from the original Pool H event key")
    peak = inputs.number(row["t_peak_gaia"])
    if peak is None:
        raise ValueError("Pool H transit has no finite peak time")
    return dict(zip(FIELDS, [peak, peak, peak, 1, tid, None], strict=True))


def dynamical(row):
    eid = row["event_id"] or ""
    return row["sign"] == "non_variable_dynamical" and eid.removeprefix("b1:").startswith("indep:")


def audit(rows, targets, read_blob, roster_pin, out, *, candidate=False, strict_candidate=False, raise_on_failed=True):
    """Write diagnostics first. Unless requested for diagnostics, reject any failed row."""
    groups, locations = defaultdict(list), {}
    result, report = {}, []
    for row in rows:
        identity = key(row)
        if identity in locations:
            raise ValueError(f"duplicate provenance key {identity!r}")
        try:
            location = None if row.get("replay") else detector_location(row)
        except ValueError as exc:
            location = exc
        locations[identity] = location
        if isinstance(location, tuple):
            family, tile, _ = location
            groups[(family, archived.PATHS[family].format(tile))].append(row)

    def load(group):
        family, path = group
        pin = dict(object_path=path)
        try:
            generation, body = read_blob(path)
            if not archived.GEN.fullmatch(str(generation)):
                raise ValueError("invalid object generation")
            pin.update(object_generation=str(generation), object_sha256=archived.sha256(body))
            return group, (pin, archived.detector_events(body, family, {r["source_id"] for r in groups[group]}))
        except (OSError, ValueError) as exc:
            return group, (pin, exc)

    with ThreadPoolExecutor(max_workers=8) as pool:
        objects = dict(pool.map(load, sorted(groups)))
    for row in rows:
        identity = key(row)
        prior = row["prior"]
        reference = row.get("reference_event_id", identity[1])
        roster = targets.get((identity[0], reference))
        location = locations[identity]
        source, pin, sign = "none", {}, row["sign"]
        value = dict.fromkeys(FIELDS)
        family = None
        try:
            if isinstance(location, ValueError):
                raise location
            if row.get("unresolved_proxy"):
                raise LookupError("campaign proxy does not identify a unique pinned roster event")
            if row.get("replay") is not None:
                replay, pin = row["replay"]
                if key(replay) != (identity[0], reference) or replay["sign"] != sign:
                    raise ValueError("Verified replay must match the selected roster identity and sign")
                value = {name: replay[name] for name in (*TIMES, "n_marked_transits")}
                value.update(transit_id=None, listed_transit_ids=replay["marked_transit_ids"])
                source = REPLAY
            elif location is not None:
                family, tile, ordinal = location
                pin, index = objects[family, archived.PATHS[family].format(tile)]
                if isinstance(index, FileNotFoundError):
                    raise LookupError("original detector object not staged") from index
                if isinstance(index, Exception):
                    raise ValueError(f"cannot verify original detector object: {index}")
                value, recovered_sign = original(index, dict(row, sign=row.get("detector_sign"))
                                                  if strict_candidate else row, family, ordinal)
                sign = recovered_sign
                source = DETECTOR[family]
                # An explicit legacy list remains useful only when its bounds and count
                # establish the same event, not when it describes a different selection.
                listed = prior["listed_transit_ids"]
                if (candidate and not strict_candidate and (row.get("fallback") or (None,))[0] == "legacy_list"
                        and listed and len(listed) == value["n_marked_transits"]
                        and differences(prior, value, family) == ["listed_transit_ids"]):
                    value["listed_transit_ids"] = listed
            elif roster is not None and (roster["transit_id"] is not None or POOL_KEY.fullmatch(reference)):
                pin = roster_pin
                value, sign = pool_values(roster), roster["sign"]
                if row["sign"] not in (None, sign):
                    raise ValueError("Pool H sign differs from exact roster event")
                source = POOL_H
            elif roster is not None and dynamical(roster) and (
                    all(roster[name] is None for name in inputs.WINDOW)
                    and roster["n_marked_transits"] in (None, 0)):
                pin = roster_pin
                value["n_marked_transits"] = roster["n_marked_transits"]
                sign = None if candidate and not strict_candidate else roster["sign"]
                reason = archived.DYNAMICAL_REASON
            elif (candidate and not strict_candidate and roster is None and row.get("fallback")
                  and not any(is_campaign_key(eid) for eid in (identity[1], reference))):
                source, reason = row["fallback"]
                value = prior
            elif any(is_campaign_key(eid) for eid in (identity[1], reference)):
                raise LookupError("no explained original detector, Pool H, or independent record for the exact event key")
            else:
                raise NoDetectorRecord(row.get("missing_reason")
                                       or "no explained original detector, Pool H, or reviewed legacy source")
            changes = differences(prior, value, family)
            if changes:
                status = "mismatch"
                reason = "Replaced differing " + ", ".join(changes)
                if source == "none" and roster is not None and dynamical(roster):
                    reason += ". " + archived.DYNAMICAL_REASON
            elif source in {*DETECTOR.values(), POOL_H, REPLAY}:
                status, reason = "match", None
            else:
                status = "no detector record"
            passed = True
        except (ValueError, LookupError) as exc:
            passed, reason = False, str(exc)
            status = "no detector record" if isinstance(exc, LookupError) else "mismatch"
            source, value = "none", dict.fromkeys(FIELDS)
            if strict_candidate and isinstance(exc, NoDetectorRecord):
                passed = True
                reason += ". No candidate marks admitted."
        result[identity] = (source, value, sign, reason)
        report.append(dict(source_id=identity[0], event_id=identity[1], event_window_source=source,
                           reference_event_id=reference, event_sign=sign if passed else None,
                           status=status, reason=reason, gate_passed=passed, **pin, **value,
                           **{"prior_" + name: prior[name] for name in FIELDS}))
    out.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(report, schema=SCHEMA), out, compression="zstd")
    if raise_on_failed and (failures := sum(not r["gate_passed"] for r in report)):
        raise ValueError(f"Event provenance gate failed for {failures} events. See {out}")
    return result, dict(Counter(r["status"] for r in report))


def require_candidates(data, rows):
    """Refuse an unvetted, incomplete, stale or failed roster before consuming event evidence."""
    path = data / "candidates" / TABLE
    if not path.is_file():
        raise ValueError(f"Missing candidate event provenance table: {path}")
    table = pq.read_table(path)
    if not table.schema.equals(SCHEMA, check_metadata=True):
        raise ValueError("Unexpected candidate event provenance schema")
    records = {key(r): r for r in table.to_pylist()}
    if len(records) != len(table) or set(records) != {key(row) for row in rows}:
        raise ValueError("Candidate event provenance keys do not match the roster")
    for row in rows:
        record = records[key(row)]
        if (record["gate_passed"] is not True or row["event_window_source"] not in CANDIDATE_SOURCES
                or record["event_window_source"] != row["event_window_source"]
                or record["event_sign"] != row["event_sign"]
                or any(record[name] != v for name, v in candidate_values(row).items())):
            raise ValueError(f"Candidate event provenance does not admit {key(row)!r}")


def snapshot_reader(snapshot):
    lock = archived.read_lock(archived.LOCK)

    def read(path):
        if path not in lock:
            raise ValueError(f"no historical detector generation pin for {path}")
        body = snapshot.body(path)
        generation = snapshot.used[path]["generation"]
        if lock[path] != (generation, len(body)):
            raise ValueError(f"historical generation or size differs for {path}")
        return generation, body

    return read


# technical: 256 MiB in-run cache cap bounds memory on full 46,337-star runs (all 3,576 locked detector blobs total 3,139.6 MiB) while holding the 237.5 MiB fixed-cohort working set; cannot change a result because evicted locked blobs are re-fetched at their pinned generation and byte-length verified identically.
GCS_CACHE_MAX_BYTES = 256 * 1024 * 1024


def gcs_reader(*, max_cache_bytes=GCS_CACHE_MAX_BYTES):
    """Cloud rebuild only. Stream generation-specific originals using the VM identity."""
    from tools.backup_upload import BUCKET, gcloud, storage_command

    if type(max_cache_bytes) is not int or max_cache_bytes < 0:
        raise ValueError(f"max_cache_bytes must be a non-negative int, got {max_cache_bytes!r}")
    executable, lock = gcloud(), archived.read_lock(archived.LOCK)
    cache, cache_lock, cached_bytes = OrderedDict(), threading.Lock(), 0

    def read(path):
        nonlocal cached_bytes
        url = f"{BUCKET}/{path}"
        try:
            if path == inputs.TARGET:
                # The roster has a separately checked historical SHA-256.
                command = storage_command(executable, "objects", "describe", url, "--format=json")
                meta = json.loads(subprocess.check_output(command, timeout=60))
                generation, size = str(meta["generation"]), int(meta["size"])
            elif path in lock:
                generation, size = lock[path]
            else:
                raise ValueError(f"no historical detector generation pin for {path}")
            if not archived.GEN.fullmatch(generation) or size <= 0:
                raise ValueError(f"invalid archived object metadata for {path}")
            cache_key = (path, generation)
            if max_cache_bytes:
                with cache_lock:
                    if cache_key in cache:
                        cache.move_to_end(cache_key)
                        return cache[cache_key]
            body = subprocess.check_output(
                storage_command(executable, "cat", f"{url}#{generation}"), timeout=180)
        except (KeyError, TypeError, subprocess.SubprocessError) as exc:
            raise OSError(f"could not read archived object {path}") from exc
        if len(body) != size:
            raise ValueError(f"archived object byte count mismatch for {path}#{generation}")
        if size <= max_cache_bytes:
            with cache_lock:
                if cache_key in cache:
                    cache.move_to_end(cache_key)
                else:
                    while cache and cached_bytes + size > max_cache_bytes:
                        _, (_, evicted) = cache.popitem(last=False)
                        cached_bytes -= len(evicted)
                    cache[cache_key] = (generation, body)
                    cached_bytes += size
        return generation, body

    return read
