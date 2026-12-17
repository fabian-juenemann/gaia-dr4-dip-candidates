"""Build the candidate roster and link each source to its reviewed event evidence."""

if __name__ == "__main__":
    from cat1.candidates import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
import csv
from decimal import Decimal
import hashlib
from hashlib import file_digest
import io
import json
import math
import os
from pathlib import Path
import re
from typing import NamedTuple

import pyarrow as pa
import pyarrow.parquet as pq

from . import config as cfg
from . import tiers
from .ai_review import COHORTS, TABLE_12_FILE, TIER_C_HOLD, TIERS
from .config import TIME_SCALE
from .extract_packets import F, I, LI, S, SCHEMAS


OLD_SOURCE_ID = "gaia_dr4_source_id"
OLD_COHORT = "discovery_cohort"
OLD_TIER = "final_catalog_tier"
OLD_TABLE12_FIELDS = (OLD_SOURCE_ID, OLD_COHORT, OLD_TIER)
OLD_ROSTER_FILES = {"01": "01_catalog_gold_v4.csv", "02": "02_catalog_silver_v4.csv", "12C": TABLE_12_FILE}
TIME_SYSTEMS = {TIME_SCALE, TIME_SCALE.replace(" ", ""),
                TIME_SCALE.replace("(TCB) -", " TCB minus")}
LEGACY_FIELDS = {
    "source_id", "t_start", "t_peak", "t_end", "time_scale", "n_marked",
    "marked_transit_ids", "window_file", "review_files", "reviewer", "note",
}
TIMES = ("t_start", "t_peak", "t_end")
PACKET_TIMES = ("event_start", "event_peak", "event_end")
PACKET_BOUNDS = ("packet_t_start", "packet_t_peak", "packet_t_end")
CAMPAIGN_PROXY = "all57k_targets.parquet:"
LEGACY_BOUNDS = ("legacy_t_start", "legacy_t_peak", "legacy_t_end")
DISPOSITION_FIELDS = ("withdrawn_disposition_conflict", "withdrawn_disposition_conflict_reason")
ORIGIN_FLAGS = ("in_fixed", "in_v21", "in_v1_delta")
ROSTER_RUNLIST = "runlist"
ROSTER_FIXED = "fixed"
ROSTER_MODES = (ROSTER_RUNLIST, ROSTER_FIXED)
TEST4_REFERENCE = "test4_reference.parquet"
CANDIDATE_SCHEMA = pa.schema([
    pa.field(name, dtype, metadata={"unit": f"days, {TIME_SCALE}"} if name in TIMES + PACKET_BOUNDS else None)
    for name, dtype in [
        ("source_id", I), ("in_fixed", pa.bool_()), ("in_v21", pa.bool_()), ("in_v1_delta", pa.bool_()),
        ("old_table", S), (DISPOSITION_FIELDS[0], pa.bool_()), (DISPOSITION_FIELDS[1], S),
        ("event_id", S), ("packet_run", S),
        ("packet_directory", S), ("packet_event_id", S), ("packet_event_sign", S),
        ("packet_n_marked", I), ("event_window_source", S), ("event_sign", S),
        *((name, F) for name in LEGACY_BOUNDS), ("legacy_time_scale", S),
        ("legacy_n_marked", I), ("legacy_marked_transit_ids", LI), ("legacy_window_file", S),
        ("detector_event_id", S), ("detector_n_marked", I),
        *((name, F) for name in TIMES + PACKET_BOUNDS), ("listed_transit_ids", LI),
        ("transit_id", I), ("original_marked", I),
        ("note", S), ("window_reason", S), ("sign_source", S),
        ("detector_sign", S), ("detector_sign_source", S), ("legacy_note_sign", S),
        ("has_review_packet", pa.bool_()), ("head_event_sign", S), ("claim_sign_disagreement", pa.bool_()),
    ]
])


def parquet_rows(path, schema, *, columns=None, filters=None):
    actual = pq.ParquetFile(path).schema_arrow
    if (len(actual) != len(schema)
            or dict(zip(actual.names, actual.types)) != dict(zip(schema.names, schema.types))):
        raise ValueError(f"Unexpected schema in {path}: {actual.remove_metadata()}")
    return pq.read_table(path, columns=columns, filters=filters).to_pylist()


def csv_rows(path, *columns):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        header = reader.fieldnames or []
        if not set(columns) <= set(header) or len(header) != len(set(header)):
            raise ValueError(f"Unexpected CSV header in {path}, expected {columns}")
        for row in reader:
            if None in row or None in row.values():
                raise ValueError(f"Malformed CSV row in {path}, line {reader.line_num}")
            yield row


def decimal_id(value, label):
    if isinstance(value, str) and re.fullmatch(r"[1-9][0-9]{0,18}", value):
        number = int(value)
        if number <= 2**63 - 1:
            return number
    raise ValueError(f"{label} must be a positive decimal int64 string, got {value!r}")


class TierCScope(NamedTuple):
    members: dict
    conflicts: dict
    mixed_tier_sources: int


def tier_c_scope(rows, *, check_counts=False):
    """Keep all unique Tier C holds and flag conflicting withdrawn dispositions."""
    cohorts = defaultdict(set)
    dispositions = defaultdict(set)
    total = holds = 0
    valid_cohorts = set(COHORTS.values()) | {"diagnostic_or_shallow_probes", "v3_v4_bright_followup"}
    for row in rows:
        total += 1
        sid = decimal_id(row[OLD_SOURCE_ID], OLD_SOURCE_ID)
        tier = row[OLD_TIER]
        if tier not in TIERS:
            raise ValueError(f"Unknown final tier in old Table 12: {tier!r}")
        dispositions[sid].add(tier)
        if tier == TIER_C_HOLD:
            holds += 1
            cohort = row[OLD_COHORT]
            if cohort not in valid_cohorts:
                raise ValueError(f"Unknown historical cohort in old Table 12: {cohort!r}")
            cohorts[sid].add(cohort)
    conflicts = {sid: "conflicting withdrawn Table 12 dispositions: " + ", ".join(sorted(dispositions[sid]))
                 for sid in cohorts if len(dispositions[sid]) != 1}
    members = {sid: next(iter(labels)) if len(labels) == 1 else "multiple_historical_cohorts"
               for sid, labels in cohorts.items()}
    actual = (total, holds, len(members), len(conflicts))
    expected = (cfg.OLD_12_ROWS, cfg.OLD_12C_ROWS, cfg.OLD_12C_COUNT, cfg.OLD_12C_WITH_CONFLICT)
    if check_counts and actual != expected:
        raise ValueError(f"Old Table 12 (rows, Tier C rows, admitted unique Tier C sources, "
                         f"unique Tier C sources with conflicting dispositions): {actual}, expected {expected}")
    return TierCScope(members, conflicts, sum(len(tiers) > 1 for tiers in dispositions.values()))


def disposition_fields(reason, *, in_fixed=True):
    if not in_fixed:
        return dict(zip(DISPOSITION_FIELDS, (None, None), strict=True))
    return dict(zip(DISPOSITION_FIELDS, (reason is not None, reason), strict=True))


def old_sources(folder, *, with_cohorts=False, conflicts=None):
    """Return one exact signed-int64 ID per candidate and its descriptive origin."""
    tables = {}
    for table, count in (("01", cfg.OLD_01_COUNT), ("02", cfg.OLD_02_COUNT)):
        columns = (OLD_SOURCE_ID, OLD_COHORT) if with_cohorts else (OLD_SOURCE_ID,)
        rows = list(csv_rows(folder / OLD_ROSTER_FILES[table], *columns))
        ids = {decimal_id(row[OLD_SOURCE_ID], OLD_SOURCE_ID): row.get(OLD_COHORT) for row in rows}
        if len(rows) != count or len(ids) != count:
            raise ValueError(f"Table {table} must contain exactly {count:,} unique source rows")
        if ids.keys() & tables.keys():
            raise ValueError("Old Tables 01 and 02 overlap")
        tables.update({sid: (table, cohort) if with_cohorts else table for sid, cohort in ids.items()})
    scope = tier_c_scope(csv_rows(folder / TABLE_12_FILE, *OLD_TABLE12_FIELDS), check_counts=True)
    if scope.members.keys() & tables.keys():
        raise ValueError("Old Table 12 Tier C sources overlap old Tables 01 and 02")
    if conflicts is not None:
        conflicts.update(scope.conflicts)
    tables.update({sid: ("12C", cohort) if with_cohorts else "12C" for sid, cohort in scope.members.items()})
    return tables


def ledger_events(path, sources):
    """Keep every recorded event identity until the shared resolver checks the source."""
    hits = defaultdict(set)
    for row in csv_rows(path, "source_id", "event_id"):
        sid = decimal_id(row["source_id"], "ledger source_id")
        event = row["event_id"]
        if not event or event != event.strip() or not event_key(event):
            raise ValueError(f"Invalid ledger event_id for {sid}")
        if sid in sources:
            hits[sid].add(event)
    return hits


def event_key(event):
    """Remove only the recorded, case-sensitive Wave B1 prefix, once."""
    return event.removeprefix("b1:")


def checked_times(values, scale, label, *, ignore_tdb=False):
    if all(value is None for value in values):
        return values
    if any(value is not None and (type(value) not in (int, float) or not math.isfinite(value))
           for value in values):
        raise ValueError(f"Invalid event times for {label}: {values!r}")
    if ignore_tdb and scale == "BJD(TDB), offset 0":
        return (None, None, None)
    if scale not in TIME_SYSTEMS:
        raise ValueError(f"Unexpected event time scale for {label}: {scale!r}")
    start, _, end = values
    if start is not None and end is not None and start > end:
        raise ValueError(f"Invalid event window for {label}: {values!r}")
    return values


def checked_count(value, label):
    if value is not None and (type(value) is not int or not 0 <= value < 2**63):
        raise ValueError(f"Invalid original marked count for {label}: {value!r}")
    return value


def legacy_events(path):
    doc = json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(doc, dict) or set(doc) != {"description", "sources"}
            or not isinstance(doc["description"], str) or not isinstance(doc["sources"], list)):
        raise ValueError(f"Unexpected legacy document schema in {path}")
    events = {}
    for event in doc["sources"]:
        if not isinstance(event, dict) or set(event) != LEGACY_FIELDS:
            raise ValueError(f"Unexpected legacy source schema in {path}")
        sid = decimal_id(event["source_id"], "legacy source_id")
        if sid in events:
            raise ValueError(f"Duplicate legacy source {sid}")
        for name in ("time_scale", "window_file", "reviewer", "note"):
            if event[name] is not None and not isinstance(event[name], str):
                raise ValueError(f"Invalid legacy {name} for {sid}")
        for name in ("marked_transit_ids", "review_files"):
            values = event[name]
            if values is not None and (not isinstance(values, list)
                                       or any(not isinstance(value, str) for value in values)):
                raise ValueError(f"Invalid legacy {name} for {sid}")
        ids = event["marked_transit_ids"]
        if ids is not None:
            ids = [decimal_id(value, "legacy transit ID") for value in ids]
            if len(ids) != len(set(ids)):
                raise ValueError(f"Duplicate legacy transit ID for {sid}")
        times = checked_times(tuple(event[name] for name in TIMES), event["time_scale"], sid,
                              ignore_tdb=event["time_scale"] == "BJD(TDB), offset 0" and bool(ids))
        if (ids or any(value is not None for value in times)) and not event["window_file"]:
            raise ValueError(f"Legacy event for {sid} has no campaign file provenance")
        checked_count(event["n_marked"], sid)
        events[sid] = dict(event, marked_transit_ids=ids, normalized_times=times)
    return events


def choose_packet(packets, event_id, sid, notes):
    key = event_key(event_id) if event_id is not None else None
    eligible = [row for row in packets if key is None or event_key(row["event_id"]) == key]
    if not eligible:
        if packets:
            notes.append(f"No packet for linked event {event_id}; other packet events not used.")
        return None
    if key is None and len({event_key(row["event_id"]) for row in eligible}) > 1:
        notes.append("Ambiguous packet events; no packet selected for historical comparison.")
        return None
    eligible.sort(key=lambda row: (row["run"], row["directory"]))
    first = eligible[0]
    if len(eligible) > 1 and eligible[1]["run"] == first["run"]:
        raise ValueError(f"Multiple eligible packets in first run {first['run']} for source {sid}")
    if event_id is None:
        notes.append("No ledger row; selected the first packet run.")
    for row in eligible[1:]:
        if any(row[key] != first[key] for key in (*PACKET_TIMES, "time_system")):
            details = ", ".join(f"{key}={row[key]!r}" for key in (*PACKET_TIMES, "time_system"))
            notes.append(f"Packet window differs in {row['run']}/{row['directory']}: {details}.")
    return first


def campaign_proxy(legacy):
    return bool(legacy and CAMPAIGN_PROXY in (legacy.get("window_file") or ""))


def proxy_matches(legacy, targets):
    """Find pinned matches for a legacy proxy without collapsing ambiguity."""
    from .recover_windows import within_time_tolerance
    from .window_provenance import campaign_values

    listed = legacy["marked_transit_ids"]
    if listed:
        peak = legacy["normalized_times"][1]
        matches = [target for target in targets if len(listed) == 1 and target["transit_id"] == listed[0]
                   and target["n_marked_transits"] == 1 and peak is not None and target["t_peak_gaia"] is not None
                   and within_time_tolerance(peak, target["t_peak_gaia"])]
    else:
        values = (*legacy["normalized_times"], legacy["n_marked"])
        matches = [target for target in targets if target["transit_id"] is None and all(
            campaign_values(target)[name] == value for name, value in zip((*TIMES, "n_marked_transits"), values))]
    return matches


def legacy_link(group, legacy):
    """Apply the existing explicit proxy or reviewed legacy peak match."""
    if campaign_proxy(legacy):
        label, matches = "campaign proxy", proxy_matches(legacy, group)
    else:
        label = "legacy peak"
        peak = legacy["normalized_times"][1]
        if peak is None:
            return EventLink(reason="no usable reviewed legacy peak")
        # A recorded peak can identify an existing roster row, never define a window.
        matches = [row for row in group if row["t_peak_gaia"] is not None
                   and round(Decimal(str(row["t_peak_gaia"])), 5) == round(Decimal(str(peak)), 5)]
    if len(matches) == 1:
        return EventLink(target=matches[0])
    return EventLink(reason=(f"ambiguous {label}: multiple pinned campaign events" if matches
                             else f"{label} does not match a pinned campaign event"))


class EventLink(NamedTuple):
    ledger_event: str | None = None
    target: dict | None = None
    reason: str | None = None


def resolve_event_link(group, ledger_ids=(), *, packets=(), legacy=None):
    """Resolve one normalized identity before comparing it to the pinned campaign."""
    from .window_provenance import is_campaign_key

    ledger_ids = set(ledger_ids)
    ledger_keys = {event_key(eid) for eid in ledger_ids}
    if len(ledger_keys) > 1:
        return EventLink(reason="ambiguous ledger: multiple reviewed event IDs")
    if ledger_keys:
        key, = ledger_keys
        # Preserve a spelling actually recorded in the ledger for the history columns.
        ledger_event = key if key in ledger_ids else "b1:" + key
    elif legacy:
        return legacy_link(group, legacy)
    else:
        packet_keys = {event_key(row["event_id"]) for row in packets}
        if len(packet_keys) > 1:
            return EventLink(reason="ambiguous packet events: multiple archived event IDs")
        if not packet_keys:
            return EventLink(reason="no reviewed event identity")
        key, = packet_keys
        ledger_event = None

    matches = [row for row in group if event_key(row["event_id"]) == key]
    if len(matches) > 1:
        return EventLink(reason="ambiguous pinned campaign events for one reviewed event ID")
    if matches:
        return EventLink(ledger_event, matches[0])
    # An explicit detector identity may be recovered by provenance, but never replaced.
    if legacy and ledger_event and not is_campaign_key(ledger_event):
        link = legacy_link(group, legacy)
        return link._replace(ledger_event=ledger_event)
    identity_source = "ledger" if ledger_event else "packet"
    return EventLink(ledger_event, reason=f"reviewed {identity_source} event ID has no pinned campaign match")


def resolve_non_fixed_event_link(group):
    """Link a non-fixed run-list source only when it has one unique pinned campaign event."""
    if not group:
        return EventLink(reason="no pinned campaign event for non-fixed run-list source")
    if len(group) > 1:
        return EventLink(reason="ambiguous pinned campaign events: multiple campaign events for non-fixed run-list source")
    return EventLink(target=group[0])


def candidate_row(sid, old_table, ledger_ids, packets, legacy, group=(), *, origin_flags=None):
    notes = []
    flags = ({"in_fixed": True, "in_v21": None, "in_v1_delta": None}
             if origin_flags is None else dict(origin_flags))
    if flags["in_fixed"]:
        ledger_event, target, reason = resolve_event_link(group, ledger_ids, packets=packets, legacy=legacy)
    else:
        ledger_event, target, reason = resolve_non_fixed_event_link(group)
    if target and flags["in_fixed"] and not ledger_event and not legacy:
        notes.append("Linked the unique pinned campaign event matching the archived packet event identity.")
    reference = target["event_id"] if target else ledger_event
    row = dict(source_id=sid, **flags, old_table=old_table, event_id=ledger_event or reference,
               detector_event_id=reference, detector_n_marked=target["n_marked_transits"] if target else None,
               window_reason=reason)
    # The packet link and its detector-looking fields are for comparisons only.
    packet = (None if not flags["in_fixed"] or (reason and reason.startswith("ambiguous "))
              else choose_packet(packets, ledger_event or reference, sid, notes))
    if packet:
        times = checked_times(tuple(packet[name] for name in PACKET_TIMES), packet["time_system"], sid)
        row.update(packet_event_id=packet["event_id"], packet_run=packet["run"],
                   packet_directory=packet["directory"], packet_event_sign=packet["event_sign"],
                   packet_n_marked=checked_count(packet["original_marked"], sid),
                   **dict(zip(PACKET_BOUNDS, times, strict=True)))
        if packet["event_unavailable"]:
            notes.append(packet["event_unavailable"])
    linked_legacy = False
    if flags["in_fixed"] and legacy:
        row.update(**{f"legacy_{key}": legacy[key] for key in (*TIMES, "time_scale", "n_marked",
                                                               "marked_transit_ids", "window_file")})
        linked_legacy = target is not None and legacy_link(group, legacy).target is target
        if linked_legacy and legacy["note"]:
            notes.append(legacy["note"])
        if legacy["review_files"]:
            notes.append("Campaign review files: " + ", ".join(legacy["review_files"]))
        if legacy["reviewer"]:
            notes.append("Campaign reviewer as recorded: " + legacy["reviewer"])
    detector_sign = target["sign"] if target else None
    detector_sign_source = "all57k_detector" if detector_sign is not None else None
    legacy_note_sign = tiers.extract_legacy_note_sign(legacy["note"]) if linked_legacy else None
    has_review_packet = bool(packets) if flags["in_fixed"] else False
    resolved = tiers.resolve_event_sign(tiers.RawSignInputs(
        detector_sign=detector_sign, detector_sign_source=detector_sign_source,
        legacy_note_sign=legacy_note_sign, old_table=old_table,
        has_review_packet=has_review_packet, event_resolved=(target is not None),
    ))
    row.update(
        event_sign=resolved.event_sign, sign_source=resolved.sign_source,
        detector_sign=resolved.detector_sign, detector_sign_source=resolved.detector_sign_source,
        legacy_note_sign=resolved.legacy_note_sign, has_review_packet=has_review_packet,
        head_event_sign=resolved.head_event_sign, claim_sign_disagreement=resolved.claim_sign_disagreement,
    )
    row["note"] = " ".join(notes) or None
    return row


def candidate_packets(data, sources):
    columns = ["run", "directory", "source_id", "event_id", *PACKET_TIMES, "time_system",
               "event_sign", "original_marked", "event_unavailable"]
    packets = defaultdict(list)
    keys = set()
    for row in parquet_rows(data / "packets" / "packets.parquet", SCHEMAS["packets"], columns=columns,
                            filters=[("source_id", "in", sorted(sources))]):
        key = (row["run"], row["directory"])
        event = row["event_id"]
        if not all(key) or not event or event != event.strip() or not event_key(event) or key in keys:
            raise ValueError(f"Invalid or duplicate packet identity: {key!r}")
        keys.add(key)
        packets[row["source_id"]].append(row)
    return packets


def pinned_targets(read_blob):
    from . import campaign57k_inputs as inputs, recover_windows as archived

    if read_blob is None:
        raise ValueError("Archived detector and campaign inputs are required")
    generation, body = read_blob(inputs.TARGET)
    digest = archived.sha256(body)
    if digest != archived.ROSTER_SHA256 or not archived.GEN.fullmatch(str(generation)):
        raise ValueError("Campaign roster generation or SHA-256 differs from the audited input")
    return (inputs.parse_targets(pa.BufferReader(body)),
            dict(object_path=inputs.TARGET, object_generation=str(generation), object_sha256=digest))


def build_test4_reference(out, sources, targets, read_blob, roster_pin, replayed):
    """Keep the pinned comparison and add every strictly admitted candidate event with marks."""
    from . import window_provenance as provenance

    reference = {key: row for key, row in targets.items() if key[0] in sources}
    path = out / TEST4_REFERENCE
    records = [dict(row, prior=provenance.campaign_values(row)) for row in reference.values()]
    provenance.audit(records, reference, read_blob, roster_pin, path)
    pinned = pq.read_table(path).to_pylist()
    for row in pinned:
        replay = replayed.get(provenance.key(row))
        row.update(reference_origin=provenance.TEST4_PINNED,
                   replay_transit_ids=(replay["marked_transit_ids"]
                                       if replay and replay["sign"] == row["event_sign"] else None))
    admitted = []
    for row in pq.read_table(out / provenance.TABLE).to_pylist():
        if row["gate_passed"] is not True:
            raise ValueError("Failed candidate audit cannot enter the Test 4 reference")
        if row["source_id"] in sources and row["event_window_source"] != "none" and (row["n_marked_transits"] or 0) > 0:
            admitted.append(dict(row, reference_origin=row["event_window_source"]))
    pq.write_table(pa.Table.from_pylist(pinned + admitted, schema=provenance.TEST4_REFERENCE_SCHEMA),
                   path, compression="zstd")

    def event_keys(rows):
        return {(r["source_id"], r["reference_event_id"] or r["event_id"]) for r in rows
                if r["event_window_source"] != "none" and (r["n_marked_transits"] or 0) > 0}

    def counts(keys):
        return {"sources": len({sid for sid, _ in keys}), "events": len(keys)}

    old, candidate_events = event_keys(pinned), event_keys(admitted)
    new = old | candidate_events
    by_origin = {origin: counts(event_keys(r for r in pinned + admitted if r["reference_origin"] == origin))
                 for origin in sorted({provenance.TEST4_PINNED, *provenance.DETECTOR.values(),
                                       provenance.POOL_H, provenance.REPLAY})}
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest(), {
            "pinned_only": counts(old), "complete": counts(new), "by_origin": by_origin,
            "added": {"sources": len({sid for sid, _ in new} - {sid for sid, _ in old}),
                      "events": len(new - old)},
        }


def resolve_targets(cli_targets=None, *, run_class=None):
    """Resolve --targets or ESA_FULL_TARGETS as one mechanism; refuse any subset on RELEASE."""
    env_set = "ESA_FULL_TARGETS" in os.environ
    env_raw = os.environ["ESA_FULL_TARGETS"] if env_set else ""
    active_class = run_class if run_class is not None else os.environ.get("RUN_CLASS")
    if active_class == "RELEASE" and (cli_targets is not None or env_set):
        raise ValueError("Target subset (--targets / ESA_FULL_TARGETS) is forbidden for --run-class RELEASE")
    if cli_targets is not None:
        if isinstance(cli_targets, str) and not cli_targets:
            raise ValueError("--targets must not be empty")
        cli_path = Path(cli_targets)
        if env_set:
            if not env_raw:
                raise ValueError("ESA_FULL_TARGETS is set but empty")
            if Path(env_raw) != cli_path:
                raise ValueError("Conflicting target subset between --targets and ESA_FULL_TARGETS")
        return cli_path
    if env_set:
        if not env_raw:
            raise ValueError("ESA_FULL_TARGETS is set but empty")
        return Path(env_raw)
    return None


def read_target_subset(path, universe=None, *, run_class=None):
    """Read a nonempty int64 source_id target Parquet and fail closed on RELEASE or unknown IDs."""
    active_class = run_class if run_class is not None else os.environ.get("RUN_CLASS")
    if active_class == "RELEASE":
        raise ValueError("Target subset (--targets / ESA_FULL_TARGETS) is forbidden for --run-class RELEASE")
    with pq.ParquetFile(Path(path)) as parquet:
        schema = parquet.schema_arrow
        if schema.names.count("source_id") != 1 or schema.field("source_id").type != I:
            raise ValueError("Target Parquet must have exactly one int64 source_id column")
        ids = set()
        for batch in parquet.iter_batches(columns=["source_id"]):
            values = batch.column(0).to_pylist()
            if any(sid is None or sid <= 0 for sid in values):
                raise ValueError("Target source_id roster must contain only positive int64 IDs")
            ids.update(values)
    if not ids:
        raise ValueError("Target source_id roster must be nonempty")
    ordered = sorted(ids)
    if universe is not None:
        unknown = sum(sid not in universe for sid in ordered)
        if unknown:
            raise ValueError(f"Target subset contains {unknown} source_id(s) outside the candidate roster")
    return ordered


def resolve_roster_mode(roster=None, runlist_path=None, *, run_class=None):
    """Resolve --roster runlist|fixed; PROBE/unset defaults to fixed, RELEASE requires runlist with --run-list."""
    active_class = run_class if run_class is not None else os.environ.get("RUN_CLASS")
    if roster is None:
        if runlist_path is not None:
            roster = ROSTER_RUNLIST
        elif active_class == "RELEASE":
            raise ValueError("RELEASE runs must use --roster runlist with --run-list")
        else:
            roster = ROSTER_FIXED
    if roster not in ROSTER_MODES:
        raise ValueError(f"Unknown roster mode {roster!r}; expected one of {ROSTER_MODES}")
    if active_class == "RELEASE" and roster != ROSTER_RUNLIST:
        raise ValueError("--roster fixed is forbidden for --run-class RELEASE; RELEASE runs must use --roster runlist")
    if roster == ROSTER_RUNLIST:
        if runlist_path is None or (isinstance(runlist_path, str) and not runlist_path):
            raise ValueError("--roster runlist requires --run-list")
        return roster, Path(runlist_path)
    if runlist_path is not None:
        raise ValueError("--run-list cannot be combined with --roster fixed")
    return roster, None


def load_verified_runlist(path):
    """Verify the frozen release run list via cat1.dza_runlist and return deduplicated origin flags."""
    from tools.backup_manifest import open_regular
    from . import dza_runlist

    verified = dza_runlist.read(path, require_old_table=True)
    resolved = Path(path).absolute()
    with open_regular(Path(resolved.anchor), resolved.relative_to(resolved.anchor).as_posix()) as stream:
        raw = stream.read(dza_runlist.RUNLIST_BYTES + 1)
    if len(raw) != dza_runlist.RUNLIST_BYTES or hashlib.sha256(raw).hexdigest() != verified.sha256:
        raise ValueError("Run-list bytes changed during verification")
    table = pq.read_table(io.BytesIO(raw), columns=["source_id", *ORIGIN_FLAGS, "old_table"])
    members = {}
    for sid, in_fixed, in_v21, in_v1_delta, old_val in zip(
        *(table[col].to_pylist() for col in ("source_id", *ORIGIN_FLAGS, "old_table")),
        strict=True,
    ):
        entry = {
            "in_fixed": in_fixed,
            "in_v21": in_v21,
            "in_v1_delta": in_v1_delta,
            "old_table": old_val,
        }
        if members.setdefault(sid, entry) != entry:
            raise ValueError(f"Conflicting duplicate run-list row for source {sid}")
    if len(members) != len(verified.strata):
        raise ValueError("Run-list unique source count mismatch after verification")
    if frozenset(sid for sid, entry in members.items() if entry["in_fixed"]) != verified.candidates:
        raise ValueError("Run-list in_fixed subset mismatch after verification")
    return verified, members


def split_roster_ids(rows, *, require_origin_flags=False):
    """Validate unique positive int64 source_id and return (all_ids, fixed_ids) from candidate rows."""
    all_ids, fixed_ids = set(), set()
    states = set()
    for row in rows:
        sid = row.get("source_id")
        if type(sid) is not int or sid <= 0 or sid in all_ids:
            raise ValueError(f"Invalid or duplicate candidate source_id: {sid!r}")
        all_ids.add(sid)
        if "in_fixed" in row and row["in_fixed"] is not None:
            if type(row["in_fixed"]) is not bool:
                raise ValueError(f"Candidate in_fixed must be bool for source {sid}, got {row['in_fixed']!r}")
            states.add("bool")
            if row["in_fixed"]:
                fixed_ids.add(sid)
        else:
            states.add("missing")
    if len(states) > 1:
        raise ValueError("Candidate roster mixes null and boolean in_fixed values")
    if "missing" in states:
        if require_origin_flags:
            raise ValueError("Candidate roster requires strict bool in_fixed column")
        if rows and any(row.get("old_table") is not None for row in rows):
            fixed_ids = {row["source_id"] for row in rows if row["old_table"] is not None}
        else:
            fixed_ids = set(all_ids)
    return all_ids, fixed_ids


def read_roster_sets(path, *, require_origin_flags=False):
    """Read candidates/candidates.parquet and return validated (all_ids, fixed_ids)."""
    path = Path(path)
    schema = pq.read_schema(path)
    if "source_id" not in schema.names or schema.field("source_id").type != I:
        raise ValueError(f"Unexpected input schema in {path}: expected source_id as int64")
    cols = ["source_id"]
    for col, dtype in (("in_fixed", pa.bool_()), ("old_table", S)):
        if col in schema.names:
            if schema.field(col).type != dtype:
                raise ValueError(f"Unexpected input schema in {path}: expected {col} as {dtype}")
            cols.append(col)
    rows = pq.read_table(path, columns=cols).to_pylist()
    return split_roster_ids(rows, require_origin_flags=require_origin_flags)


def verify_tiers_roster_match(all_ids, fixed_ids, fixed_tier_rows, all_verified_ids):
    """Check tiers/tiers.parquet in_fixed subset and (when non-fixed present) full release roster."""
    if {row["source_id"] for row in fixed_tier_rows} != fixed_ids:
        raise ValueError("Verified tiers/tiers.parquet fixed roster does not match candidates/candidates.parquet")
    if all_ids != fixed_ids and set(all_verified_ids) != all_ids:
        raise ValueError("Verified tiers/tiers.parquet full roster does not match candidates/candidates.parquet")


def build(data, old_tables, ledger, legacy, *, read_blob=None, replay_path=None, targets_path=None,
          roster=None, runlist_path=None, run_class=None):
    """Write the sorted candidate roster and count its evidence coverage."""
    from . import remark, window_provenance as provenance

    roster_mode, resolved_runlist = resolve_roster_mode(roster, runlist_path, run_class=run_class)
    conflicts = {}
    fixed_sources = old_sources(old_tables, conflicts=conflicts)
    verified_runlist = None
    if roster_mode == ROSTER_RUNLIST:
        verified_runlist, members = load_verified_runlist(resolved_runlist)
        if verified_runlist.candidates != set(fixed_sources):
            raise ValueError("Verified run list in_fixed subset does not match withdrawn Tables 01/02/12C")
        for sid, entry in members.items():
            if entry["in_fixed"]:
                if entry["old_table"] != fixed_sources[sid]:
                    raise ValueError(f"Run list old_table disagrees with withdrawn catalogue for {sid}")
            elif entry["old_table"] is not None:
                raise ValueError(f"Non-fixed run-list source {sid} has non-null old_table {entry['old_table']!r}")
        sources = {sid: entry["old_table"] for sid, entry in members.items()}
        origins = {sid: {flag: entry[flag] for flag in ORIGIN_FLAGS} for sid, entry in members.items()}
    else:
        sources = fixed_sources
        origins = {sid: {"in_fixed": True, "in_v21": None, "in_v1_delta": None} for sid in sources}
    if targets_path is not None:
        subset = read_target_subset(targets_path, sources, run_class=run_class)
        sources = {sid: sources[sid] for sid in subset}
        origins = {sid: origins[sid] for sid in subset}
        conflicts = {sid: conflicts[sid] for sid in subset if sid in conflicts}
    fixed_ids = {sid for sid, flags in origins.items() if flags["in_fixed"]}
    campaigns = legacy_events(legacy)
    packets = candidate_packets(data, fixed_ids)
    targets, roster_pin = pinned_targets(read_blob)
    events = ledger_events(ledger, fixed_ids)
    target_index = {provenance.key(row): row for group in targets.values() for row in group}
    rows = [
        candidate_row(
            sid,
            sources[sid],
            events.get(sid, ()),
            packets[sid],
            campaigns.get(sid) if origins[sid]["in_fixed"] else None,
            targets.get(sid, ()),
            origin_flags=origins[sid],
        ) | disposition_fields(conflicts.get(sid), in_fixed=origins[sid]["in_fixed"])
        for sid in sorted(sources)
    ]
    replayed, replay_pin = {}, None
    if replay_path is not None:
        replayed, hashes = remark.load_verified_with_hashes(replay_path)
        replay_pin = dict(object_path=replay_path.name, object_sha256=hashes["parquet"])
    out = data / "candidates"
    records, count_disagreements, list_disagreements = [], [], []
    for row in rows:
        sid, eid = provenance.key(row)
        reference = row["detector_event_id"]
        old = campaigns.get(sid) if row["in_fixed"] else None
        prior = dict.fromkeys(provenance.FIELDS)
        if old:
            prior.update(zip(TIMES, old["normalized_times"], strict=True))
            prior.update(n_marked_transits=old["n_marked"], listed_transit_ids=old["marked_transit_ids"])
            n, detector = old["n_marked"], row["detector_n_marked"]
            if n is not None and detector is not None and n != detector:
                count_disagreements.append(dict(source_id=sid, legacy_n_marked=n, detector_n_marked=detector))
            if n is not None and old["marked_transit_ids"] is not None and n != len(old["marked_transit_ids"]):
                list_disagreements.append(dict(source_id=sid, legacy_n_marked=n,
                                               legacy_list_size=len(old["marked_transit_ids"])))
        replay = replayed.get((sid, reference))
        records.append(dict(source_id=sid, event_id=eid, reference_event_id=reference,
                            missing_reason=row["window_reason"],
                            sign=row["event_sign"], detector_sign=row["detector_sign"],
                            prior=prior, replay=(replay, replay_pin) if replay else None))
    reconciled, counts = provenance.audit(
        records, target_index, read_blob, roster_pin,
        out / provenance.TABLE, candidate=True, strict_candidate=True)
    for row in rows:
        source, values, sign, reason = reconciled[provenance.key(row)]
        row.update({name: values[name] for name in (*TIMES, "transit_id", "listed_transit_ids")})
        row.update(event_window_source=source, original_marked=values["n_marked_transits"],
                   window_reason=reason if source == "none" else None)
        if source in provenance.DETECTOR.values() and row["detector_sign_source"] != "all57k_detector":
            resolved = tiers.resolve_event_sign(tiers.RawSignInputs(
                detector_sign=sign, detector_sign_source=source,
                legacy_note_sign=row["legacy_note_sign"], old_table=row["old_table"],
                has_review_packet=row["has_review_packet"], event_resolved=True,
            ))
            row.update(
                event_sign=resolved.event_sign, sign_source=resolved.sign_source,
                detector_sign=resolved.detector_sign, detector_sign_source=resolved.detector_sign_source,
                head_event_sign=resolved.head_event_sign, claim_sign_disagreement=resolved.claim_sign_disagreement,
            )
    # Owner FC3=(a) (2026-12-08, owner_answer_20261208_fc1_to_fc8.txt): keep the frozen Test 4
    # reference on the in_fixed cohort in both modes; wider 46,337 marks are side-result only.
    reference_digest, reference_counts = build_test4_reference(
        out, fixed_ids, target_index, read_blob, roster_pin, replayed)
    summary = {
        "candidates": len(rows),
        "roster_mode": roster_mode,
        "in_fixed": sum(row["in_fixed"] is True for row in rows),
        "in_v21": sum(row["in_v21"] is True for row in rows) if roster_mode == ROSTER_RUNLIST else None,
        "in_v1_delta": sum(row["in_v1_delta"] is True for row in rows) if roster_mode == ROSTER_RUNLIST else None,
        "old_table": dict(Counter(row["old_table"] for row in rows if row["old_table"] is not None)),
        "withdrawn_disposition_conflicts": len(conflicts),
        "selected_packets": sum(row.get("packet_run") is not None for row in rows),
        "campaign_transit_lists": sum(bool(row["listed_transit_ids"]) for row in rows),
        "no_window_or_list": sum(row["window_reason"] is not None for row in rows),
        "sign_source": dict(Counter(row["sign_source"] or "none" for row in rows)),
        "claim_sign_disagreements": sum(row["claim_sign_disagreement"] is True for row in rows),
        "event_window_source": dict(Counter(row["event_window_source"] for row in rows)),
        "event_provenance": counts,
        "test4_reference_sha256": reference_digest,
        "test4_reference": reference_counts,
        "legacy_detector_count_disagreements": count_disagreements,
        "legacy_list_size_disagreements": list_disagreements,
        **({"runlist_sha256": verified_runlist.sha256, "runlist_raw_rows": verified_runlist.raw_rows}
           if verified_runlist is not None else {}),
    }
    out = data / "candidates"
    out.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=CANDIDATE_SCHEMA),
                   out / "candidates.parquet", compression="zstd")
    (out / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return summary


def main(argv=None):
    from . import window_provenance as provenance

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--old-tables", type=Path, required=True)
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--legacy", type=Path, default=Path("inputs/legacy_windows.json"))
    parser.add_argument("--replay-marks", type=Path, help="Checksum-bound merged replay marks")
    parser.add_argument("--roster", choices=ROSTER_MODES, default=None,
                        help="Roster source: runlist (required for RELEASE) or fixed (default for PROBE/unset)")
    parser.add_argument("--run-list", type=Path, help="Verified release run-list Parquet (required for --roster runlist)")
    parser.add_argument("--targets", help="PROBE only: restrict roster to int64 source_id Parquet")
    args = parser.parse_args(argv)
    try:
        targets_path = resolve_targets(args.targets)
        roster_mode, runlist_path = resolve_roster_mode(args.roster, args.run_list)
    except ValueError as exc:
        parser.error(str(exc))
    print(json.dumps(build(args.data, args.old_tables, args.ledger, args.legacy,
                           read_blob=provenance.gcs_reader(), replay_path=args.replay_marks,
                           targets_path=targets_path, roster=roster_mode, runlist_path=runlist_path),
                     sort_keys=True))
