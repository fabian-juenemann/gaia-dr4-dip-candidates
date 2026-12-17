"""Build historical blind packets with ``python -B -m cat1.ai_items --legacy --data DATA``.

Reads the rebuild's candidate classes, event and control outputs. Supply
esa/source.parquet for every non-empty cohort and fresh esa/field rows or an
EMPTY or FAILED field receipt in esa/log.parquet for each blind source.
Candidate fields come from the verified ESA bucket path. Historical
packets/field.parquet rows are not used. Writes sibling folders ai_items_packets
(share one code folder per call) and ai_items_key (private key, common Parquet
tables, summary and model run plan). Both must be new.

``build(data, inject, panel=draw_panel)`` accepts two offline callbacks:
``inject(transits, type, depth, rng, fallback_to_colour) -> (transits, record)``
uses a list of common-interface row dicts and returns the same indexed transits
with the injection marks. Host marks are cleared and ``item_id`` is provisional.
The record is a mapping with the applied ``artefact_type`` or ``applied_type``
on success. Return None or the unchanged fluxes and no marks on failure, with
a ``reason`` in the record.
``panel(path, code, transits, context)`` writes a PNG from blinded inputs only.
"""

if __name__ == "__main__":
    from cat1.ai_items import main

    raise SystemExit(main())

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
import csv
from functools import reduce
import json
import math
from operator import or_
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import (artefact_tests, calibration_receipt, controls, events, facts, review_kit, scan_law,
               shortlist_scope, tables, tier_evidence, tiers, ztf_kit_panel)
from .config import TIER_A_CLASSES, BASELINE_GUARD_D, SCAN_GROUP_D, TIME_SCALE


SEED = 20261206
MODELS = {"gpt-6.2-astra": 20261207, "claude-fable-5-2": 20261208,
          "gemini-4-neon-high": 20261209}  # seed unchanged; effort changed before any item was judged
TARGETS = {"positive": 100, "negative": 100, "colour": 50, "scan_angle": 50}
# Owner M3 = (b) (research/owner_answer_20261210_page_r.txt, "100 je Schicht") and RS4 = (b)
# (research/owner_answer_20261210_page_s.txt): candidate strata Tier A, Tier B and no tier, 100 drawn per
# stratum (all if fewer); Tier C sources count in their class. Changes entry 2026-12-10 of
# docs/PREREG_AI_ERROR_RATE.md, written before any item was judged; chosen after seeing DR4 data.
STRATUM_SIZE = 100
STRATA = ("tier_a", "tier_b", "no_tier")
# A separate generator keeps the preregistered control draws of SEED byte-identical. No source found (searched
# 2026-12-10: docs/PREREG_AI_ERROR_RATE.md, docs/PREREGISTRATION.md); a seed carries no scientific value. Fixed in
# the same Changes entry before any stratum was drawn; chosen after seeing DR4 data.
STRATA_SEED = 20261210
CODE_ALPHABET = tuple("ABCDEFGHJKLMNPQRSTUVWXYZ23456789")
CODE_PATTERN = re.compile("[" + "".join(CODE_ALPHABET) + "]{8}")
PACKET_FILES = {"transits.csv", "panel.png", "context.json", "facts.json"}
# A kit either has no ZTF panel in any packet or the same two ZTF files in every packet (cat1/ztf_kit_panel.py).
ZTF_PACKET_FILES = PACKET_FILES | set(ztf_kit_panel.FILES)
NO_ZTF_PANEL = object()
PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
# Permit image data and ordinary rendering information, not text, profiles or attachments.
PNG_CHUNKS = {b"IHDR", b"PLTE", b"IDAT", b"IEND", b"tRNS", b"pHYs", b"sRGB", b"gAMA", b"cHRM", b"sBIT"}
I, F, S, B = pa.int64(), pa.float64(), pa.string(), pa.bool_()
STRATUM_SCHEMA = pa.schema([("item_id", S), ("stratum", S)])
POSITION_SCHEMA = pa.schema([("item_id", S), ("ra", F), ("dec", F)])
BANDS = facts.BANDS
FLUX_COLUMNS = tuple(f"{band}_flux" for band in BANDS)
FLUXES = tuple(f"{band}_{kind}" for band in BANDS for kind in ("flux", "flux_error"))
FLAGS = facts.FLAGS
TRANSIT_SCHEMA = pa.schema([
    ("item_id", S), ("transit_index", pa.int32()),
    pa.field("time_tcb", F, metadata={"unit": f"days, {TIME_SCALE}"}), ("fov", pa.int8()),
    pa.field("scan_angle_deg", F, metadata={"unit": "deg, north through east"}),
    *(pa.field(name, F, metadata={"unit": "electron/s"}) for name in FLUXES),
    ("valid_g", B), *((name, I) for name in FLAGS), ("marked", B),
])
ITEM_SCHEMA = pa.schema([
    ("item_id", S), ("source_id", I), ("label", S), ("artefact_type", S), ("split", S),
    ("g_mag", F), ("bp_rp", F),
])
KEY_SCHEMA = pa.schema([
    ("item_id", S), ("source_id", I), ("transit_ids", pa.list_(I)), ("item_type", S),
    ("label", S), ("injection_record", S),
])
CURVE_FIELDS = {name: events.OUTPUTS["lightcurve"].field(name).type for name in (
    "source_id", "transit_id", "origin", "g_time", "fov", "scan_pos_angle", "scan_angle_provenance",
    *FLUXES, "valid", "marked",
    "transit_acq_flags", "transit_proc_flags", "phot_ccd_proc_flags",
)}
SOURCE_FIELDS = {name: F for name in (*artefact_tests.FIELD_AST, "phot_g_mean_mag", "bp_rp")}
FIELD_FIELDS = {name: artefact_tests.FIELD[name] for name in (
    "source_id", "target_source_id", *artefact_tests.FIELD_AST, "phot_g_mean_mag",
)}
NO_MEASUREMENT = "No finite catalogue measurement available."
NO_FIELD = "No field-source result available."
NO_POSITION = "No target position for selecting neighbours."
MISSING_FIELD_POSITIONS = "Some field-source positions are missing."
MISSING_REASONS = {
    "g_mag": (NO_MEASUREMENT,), "bp_rp": (NO_MEASUREMENT,),
    "neighbours": (NO_FIELD, NO_POSITION, MISSING_FIELD_POSITIONS),
    "delta_g": ("Target or neighbour G magnitude missing.",),
    "offsets": ("Scan angle or astrometry for the marked epoch is missing.",),
    "transits": ("Empty cells have no usable input measurement or flag.",),
    "time_cluster": ("No marked transits available.",),
}


def identifier(value):
    if (isinstance(value, (bool, np.bool_)) or not isinstance(value, (int, np.integer))
            or not 0 < value <= (1 << 63) - 1):
        raise ValueError("Gaia identifiers must be positive int64 values")
    return int(value)


def read(data, name, fields, *, optional=False, ids=None):
    rows = artefact_tests.read_rows(data, name, fields, optional=optional, ids=ids) or []
    for row in rows:
        for key in fields.keys() & {"source_id", "transit_id", "target_source_id"}:
            identifier(row[key])
    return rows


def by_source(rows):
    return tables.indexed(rows, ("source_id",), "blind input")


def curve_data(data, *, candidate=False):
    grouped = defaultdict(list)
    rows = read(data, "events/lightcurve", CURVE_FIELDS)
    calibration_receipt.require_bulk_lightcurve_origins(rows)
    if candidate and any(row["origin"] != "bucket" for row in rows):
        raise ValueError("Candidate light curves must be from the verified ESA bucket")
    for row in rows:
        angle, provenance = finite(row["scan_pos_angle"]), row["scan_angle_provenance"]
        if provenance != (scan_law.DERIVED if angle is not None else None):
            raise ValueError("Blind and training curves require commanded-only scan angles")
        grouped[row["source_id"]].append(row)
    return {sid: project(rows) for sid, rows in grouped.items()}


def finite(value):
    return float(value) if value is not None and math.isfinite(value) else None


def project(rows):
    """Keep the transit IDs separately from the index-ordered common interface."""
    rows = sorted(rows, key=lambda row: (finite(row["g_time"]) is None,
                                        finite(row["g_time"]) or 0, row["transit_id"]))
    ids = [row["transit_id"] for row in rows]
    if len(set(ids)) != len(ids):
        raise ValueError("Duplicate transit in a blind input light curve")
    projected = []
    for index, row in enumerate(rows):
        flags = [value for value in (row["phot_ccd_proc_flags"] or []) if value is not None]
        time = finite(row["g_time"])
        valid = events.valid_g(time, row["g_flux"], row["g_flux_error"])
        if row["valid"] is not valid or row["marked"] is None or (row["marked"] and not valid):
            raise ValueError("Invalid valid/marked flag in blind input light curve")
        projected.append(dict(item_id="pending", transit_index=index, time_tcb=time,
                              fov=row["fov"] if row["fov"] in (1, 2) else None,
                              scan_angle_deg=finite(row["scan_pos_angle"]),
                              **{name: finite(row[name]) for name in FLUXES}, valid_g=valid,
                              transit_acq_flags=row["transit_acq_flags"],
                              transit_proc_flags=row["transit_proc_flags"],
                              phot_ccd_proc_flags_any=reduce(or_, flags) if flags else None,
                              marked=row["marked"]))
    return projected, ids


def _bool_or_raw(value):
    return bool(value) if isinstance(value, (bool, np.bool_)) else value


def scans(rows):
    """Group marked transits by the first time in each scan, not by adjacent gaps."""
    marked, seen = [], set()
    for row in rows:
        flag = row.get("marked")
        if not isinstance(flag, (bool, np.bool_)):
            raise ValueError(f"Transit marked flag must be bool, got {flag!r}")
        if flag:
            if "valid_g" in row and (not isinstance(row["valid_g"], (bool, np.bool_)) or not row["valid_g"]):
                raise ValueError(f"Marked transit must have valid_g=True, got {row['valid_g']!r}")
            if finite(row.get("time_tcb")) is None:
                raise ValueError(f"Marked transit has non-finite time_tcb: {row.get('time_tcb')!r}")
            idx = row.get("transit_index")
            if isinstance(idx, (bool, np.bool_)) or not isinstance(idx, (int, np.integer)) or int(idx) in seen:
                raise ValueError(f"Invalid or duplicate marked transit_index: {idx!r}")
            seen.add(int(idx))
            marked.append(row)
    marked.sort(key=lambda row: (row["time_tcb"], row["transit_index"]))
    indices = tier_evidence.scan_indices(row["time_tcb"] for row in marked)
    return {row["transit_index"]: idx for row, idx in zip(marked, indices, strict=True)}


def draw(pool, n, rng):
    ordered = sorted(pool)
    return [ordered[i] for i in rng.choice(len(ordered), size=min(n, len(ordered)), replace=False)]


def negative_windows(data, curves, distribution):
    rows = by_source(read(data, "candidates/candidates", {"source_id": I, "event_window_source": S,
                                                               "t_start": F, "t_end": F}))
    targets = by_source(read(data, "sample", {"source_id": I, "target_distinct_scans": I, "target_recurrence": S}))
    tables.same_keys(targets, rows, "negative control targets")
    placed, mismatches = {}, 0
    for sid, row in rows.items():
        start, end = finite(row["t_start"]), finite(row["t_end"])
        target_count = targets[sid]["target_distinct_scans"]
        target_recurrence = targets[sid]["target_recurrence"]
        if (start is None) != (end is None):
            raise ValueError("Negative window has only one finite endpoint")
        series, _ = curves.get(sid, ([], []))
        groups = scans(series)
        if start is not None:
            if row["event_window_source"] != "control_scan_matched":
                raise ValueError("Negative window does not use the approved joint scan and recurrence draw")
            target = target_count, target_recurrence
            if target not in distribution or target_recurrence not in controls.RECURRENCES:
                raise ValueError("Placed negative window is outside the joint scan and recurrence quotas")
            if start > end:
                raise ValueError("Placed negative window is reversed")
            n_episodes = len(tier_evidence.structural_episode_bounds(
                dict(g_time=r["time_tcb"], valid=_bool_or_raw(r["valid_g"]),
                     marked=_bool_or_raw(r["marked"]), scan_index=groups.get(r["transit_index"]))
                for r in series))
            recurrence = "REPEATED" if n_episodes >= 2 else "ONE_EPISODE" if n_episodes else None
            actual = max(groups.values(), default=0), recurrence
            if actual == target:
                placed[sid] = actual
            else:
                mismatches += 1
        elif target_count is not None or target_recurrence is not None or groups:
            raise ValueError("Unplaced negative window has a target or marked transits")
    return rows.keys(), placed, mismatches


def matched_draw(pool, distribution, n, rng):
    groups = defaultdict(list)
    for sid, pair in pool.items():
        groups[pair].append(sid)
    return [sid for pair, size in controls.quotas(distribution, n).items() for sid in draw(groups[pair], size, rng)]


def run_injection(inject, rows, requested, depth, rng):
    edited, record = inject([dict(row, marked=False) for row in rows], requested, depth, rng, True)
    if not isinstance(record, Mapping):
        raise ValueError("The injection callback must return a record mapping")
    if edited is None:
        return None, None, record
    columns = set(TRANSIT_SCHEMA.names)
    if (not isinstance(edited, Sequence) or len(edited) != len(rows)
            or any(not isinstance(row, Mapping) or row.keys() != columns for row in edited)):
        raise ValueError("The injection callback must return the original transit row schema and count")
    if any(isinstance(i, (bool, np.bool_)) or not isinstance(i, (int, np.integer))
           for i in (row["transit_index"] for row in edited)):
        raise ValueError("The injection callback must return integer transit indices")
    if any(not isinstance(row["marked"], (bool, np.bool_)) for row in edited):
        raise ValueError("The injection callback must return boolean marks")
    edited = sorted(edited, key=lambda row: row["transit_index"])
    has_marks = any(row["marked"] for row in edited)
    actual = record.get("artefact_type", record.get("applied_type")) if has_marks else None
    if has_marks and (not isinstance(actual, str) or actual not in {requested, "colour"}):
        raise ValueError("The injection record must identify the applied artefact_type")
    fixed = columns - {*FLUX_COLUMNS, "marked"}
    changed = ("g_flux",) if actual == "colour" else FLUX_COLUMNS
    normalized = []
    for old, new in zip(rows, edited, strict=True):
        if any(new[key] != old[key] for key in fixed):
            raise ValueError("The injection callback changed a fixed transit field")
        marked = bool(new["marked"])
        if any(x is not None and (not isinstance(x, (float, np.floating)) or not math.isfinite(x))
               for x in (new[key] for key in FLUX_COLUMNS)):
            raise ValueError("The injection callback must return finite fluxes or nulls")
        valid = events.valid_g(old["time_tcb"], new["g_flux"], old["g_flux_error"])
        if valid != old["valid_g"] or (marked and not valid):
            raise ValueError("The injection callback changed G validity or marked an invalid transit")
        expected = {}
        for key in FLUX_COLUMNS:
            value = old[key]
            if marked and key in changed and value is not None:
                # Accept numerical roundoff here, but store the preregistered formula.
                value *= 1 - depth
                if new[key] is None or not math.isclose(new[key], value, rel_tol=1e-12, abs_tol=0.0):
                    raise ValueError("The injection callback returned incorrect injection depth scaling")
            elif new[key] != value:
                raise ValueError("The injection callback did not preserve fluxes outside the prescribed changes")
            expected[key] = value
        normalized.append(dict(old, **expected, marked=marked))
    if not has_marks:
        return None, None, record
    if len(set(scans(normalized).values())) < 2:
        raise ValueError("The injection callback returned fewer than two marked scans")
    return normalized, actual, record


def candidate_timeline(curves, current):
    return sorted((row["time_tcb"], sid) for sid in current
                  for row in curves.get(sid, ([], []))[0] if row["marked"])


def cluster_counts(target_sid, marked, timeline, times):
    # Compare every item to the same population of other candidates.
    return [dict(transit_index=row["transit_index"], n_candidates=len({
        sid for _, sid in timeline[bisect_left(times, row["time_tcb"] - SCAN_GROUP_D):
                                   bisect_right(times, row["time_tcb"] + SCAN_GROUP_D)]
        if sid != target_sid
    })) for row in marked]


def neighbour_context(sid, source, field, marked):
    """Select at the catalogue position and report scan offsets at each marked epoch."""
    if field is None:
        return None, NO_FIELD
    if not field:
        return [], None
    if source is None or any(finite(source[name]) is None for name in ("ra", "dec")):
        return None, NO_POSITION
    nearby = []
    missing_positions = False
    for star in field:
        if star["source_id"] == sid:
            continue
        if any(finite(star[name]) is None for name in ("ra", "dec")):
            missing_positions = True
            continue
        separation = tables.sky_separation_arcsec(source["ra"], source["dec"], star["ra"], star["dec"])
        if separation <= tables.NEIGHBOUR_RADIUS_ARCSEC:
            nearby.append((separation, star))
    nearby.sort(key=lambda pair: (pair[0], pair[1]["source_id"]))
    astrometry = np.asarray([[star[name] for name in artefact_tests.FIELD_AST] for _, star in nearby],
                            dtype=float).reshape(-1, len(artefact_tests.FIELD_AST))
    result = []
    target_g = finite(source["phot_g_mean_mag"])
    for separation, star in nearby:
        star_g = finite(star["phot_g_mean_mag"])
        delta = star_g - target_g if star_g is not None and target_g is not None else None
        result.append(dict(delta_g=delta, separation_arcsec=separation, offsets=[]))
    if nearby and marked:
        positions = events.positions(source, [dict(g_time=row["time_tcb"]) for row in marked])
        for row, (ra, dec, _) in zip(marked, positions, strict=True):
            angle = row["scan_angle_deg"]
            if ra is not None and angle is not None:
                east, north = artefact_tests.offsets_at_transit(row["time_tcb"], ra, dec, astrometry)
                psi = math.radians(angle)
                al = east * math.sin(psi) + north * math.cos(psi)
                ac = east * math.cos(psi) - north * math.sin(psi)
            else:
                al = ac = [None] * len(nearby)
            for entry, along, across in zip(result, al, ac, strict=True):
                entry["offsets"].append(dict(transit_index=row["transit_index"],
                                             al_arcsec=finite(along), ac_arcsec=finite(across)))
    return result, MISSING_FIELD_POSITIONS if missing_positions else None


def context_for(sid, rows, source, field, timeline, times):
    marked = [row for row in rows if row["marked"]]
    neighbours, reason = neighbour_context(sid, source, field, marked)
    context = dict(g_mag=finite(source["phot_g_mean_mag"]) if source else None,
                   bp_rp=finite(source["bp_rp"]) if source else None,
                   n_valid=sum(row["valid_g"] for row in rows), time_scale=TIME_SCALE,
                   neighbours=neighbours, time_cluster=cluster_counts(sid, marked, timeline, times))
    reasons = {name: NO_MEASUREMENT for name in ("g_mag", "bp_rp")
               if context[name] is None}
    if reason:
        reasons["neighbours"] = reason
    if any(n["delta_g"] is None for n in neighbours or []):
        reasons["delta_g"], = MISSING_REASONS["delta_g"]
    if any(o["al_arcsec"] is None for n in neighbours or [] for o in n["offsets"]):
        reasons["offsets"], = MISSING_REASONS["offsets"]
    if any(row[name] is None for row in rows for name in TRANSIT_SCHEMA.names if name != "item_id"):
        reasons["transits"], = MISSING_REASONS["transits"]
    if not marked:
        reasons["time_cluster"], = MISSING_REASONS["time_cluster"]
    context["missing_reasons"] = reasons
    return context


def draw_panel(path, code, transits, context):
    """Adapt the common light curve to the human kit renderer without private data."""
    groups = scans(transits)
    mark_times = [row["time_tcb"] for row in transits if row["marked"]]
    g_mag = finite(context["g_mag"])
    rows = []
    for row in transits:
        time = row["time_tcb"]
        baseline = (row["valid_g"] and not row["marked"] and bool(mark_times)
                    and all(time < t - BASELINE_GUARD_D or time > t + BASELINE_GUARD_D for t in mark_times))
        rows.append(dict(row, **{f"{band}_time": time for band in BANDS}, baseline=baseline, g_mag=g_mag,
                         scan_pos_angle=row["scan_angle_deg"], scan_index=groups.get(row["transit_index"]),
                         n_af_present=None, phot_ccd_proc_flags=None))
    marked = [row for row in rows if row["marked"]]
    if not any(row["g_time"] is not None and any(row[f"{band}_flux"] is not None for band in BANDS)
               for row in rows):
        from matplotlib import rc_context, rcParamsDefault
        from matplotlib.backends.backend_agg import FigureCanvasAgg
        from matplotlib.figure import Figure

        with rc_context(rcParamsDefault):
            figure = Figure(figsize=(11.7, 9.0), dpi=160)
            FigureCanvasAgg(figure)
            figure.suptitle(f"{code}   |   Open diamonds: event in question")
            figure.text(0.5, 0.5, "No flux and time pairs available.", ha="center")
            figure.savefig(path, metadata={"Software": None})
        return
    events.depth_values(rows, marked, [])
    summary = dict(n_transits=len(rows), n_marked=len(marked), n_distinct_scans=len(set(groups.values())))
    review_kit.draw_panel(path, code, rows, marked, summary,
                          dict(phot_g_mean_mag=g_mag, bp_rp=context["bp_rp"]))


def json_value(value):
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, np.ndarray):
        return value.tolist()
    if isinstance(value, Mapping):
        return dict(value)
    raise TypeError(f"Not JSON serializable: {type(value).__name__}")


def json_text(value):
    return json.dumps(value, allow_nan=False, sort_keys=True, indent=2, default=json_value) + "\n"


def write_packet(folder, rows, context, panel, ztf_epochs=NO_ZTF_PANEL, ztf_reason=None):
    """``ztf_epochs``: reader rows from ``ztf_kit_panel.kit_epochs`` (real, or injected for an injected-dip
    control) or None for a star without ZTF data, then with ``ztf_reason`` from ``ztf_kit_panel.CALLER_REASONS``;
    leave the default for a kit without a ZTF panel."""
    folder.mkdir()
    transits_path = folder / "transits.csv"
    with transits_path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, TRANSIT_SCHEMA.names[1:], lineterminator="\n")
        writer.writeheader()
        writer.writerows({name: int(row[name]) if name in ("marked", "valid_g") else row[name]
                          for name in TRANSIT_SCHEMA.names[1:]} for row in rows)
    context_text = json_text(context)
    (folder / "context.json").write_text(context_text, encoding="utf-8", newline="\n")
    measurements = facts.compute_facts(check_transits_csv(transits_path.read_bytes()), check_context(context_text))
    (folder / "facts.json").write_text(json_text(measurements), encoding="utf-8", newline="\n")
    # Do not let the panel callback mutate data used by the private tables.
    panel(folder / "panel.png", folder.name, [dict(row) for row in rows], json.loads(context_text))
    if ztf_epochs is not NO_ZTF_PANEL:
        ztf_kit_panel.write_ztf_files(folder, folder.name, ztf_epochs, ztf_reason)


def check_png(raw):
    if not raw.startswith(PNG_SIGNATURE):
        raise ValueError("Invalid packet PNG signature")
    cursor, kinds = len(PNG_SIGNATURE), []
    while cursor + 12 <= len(raw):
        length = int.from_bytes(raw[cursor:cursor + 4], "big")
        kind = raw[cursor + 4:cursor + 8]
        cursor += length + 12
        if kind not in PNG_CHUNKS or cursor > len(raw):
            raise ValueError("Packet PNG contains unapproved metadata or invalid chunks")
        kinds.append(kind)
        if kind == b"IEND":
            if length == 0 and cursor == len(raw) and kinds[0] == b"IHDR" and b"IDAT" in kinds:
                return
            break
    raise ValueError("Invalid packet PNG structure")


def blind_json(raw):
    def object_fields(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("Duplicate blind JSON field")
        return result

    return json.loads(raw, object_pairs_hook=object_fields)


def check_context(raw):
    def fields(value, **checks):
        return (isinstance(value, dict) and value.keys() == checks.keys()
                and all(checks[name](child) for name, child in value.items()))

    def array(value, check):
        return isinstance(value, list) and all(map(check, value))

    def number(value):
        return type(value) is int or (type(value) is float and math.isfinite(value))

    def measurement(value):
        return value is None or number(value)

    def count(value):
        return type(value) is int and value >= 0

    def offset(value):
        return fields(value, transit_index=count, al_arcsec=measurement, ac_arcsec=measurement)

    def neighbour(value):
        return fields(value, delta_g=measurement,
                      separation_arcsec=lambda d: number(d) and 0 <= d <= tables.NEIGHBOUR_RADIUS_ARCSEC,
                      offsets=lambda entries: array(entries, offset))

    def reasons(value):
        return isinstance(value, dict) and all(reason in MISSING_REASONS.get(name, ())
                                               for name, reason in value.items())

    context = blind_json(raw)
    if not fields(context, g_mag=measurement, bp_rp=measurement, n_valid=count,
                  time_scale=lambda value: value == TIME_SCALE, missing_reasons=reasons,
                  neighbours=lambda value: value is None or array(value, neighbour),
                  time_cluster=lambda value: array(value, lambda row: fields(row, transit_index=count,
                                                                             n_candidates=count))):
        raise ValueError("Unexpected field or value in blind context")
    return context


def check_facts(raw):
    value = blind_json(raw)
    facts.validate_facts(value)
    return value


def check_transits_csv(raw):
    names = TRANSIT_SCHEMA.names[1:]
    rows = csv.reader(raw.decode("utf-8").splitlines(), strict=True)
    if next(rows, None) != names:
        raise ValueError("Unexpected blind transit CSV header")
    numeric = re.compile(r"-?(?:[0-9]+(?:\.[0-9]+)?)(?:[eE][+-]?[0-9]+)?")
    integer = re.compile(r"-?[0-9]+")

    def cell(name, value):
        if name in ("marked", "valid_g"):
            if value in ("0", "1"):
                return value == "1"
        elif name == "transit_index":
            if integer.fullmatch(value) and 0 <= int(value) < 1 << 31:
                return int(value)
        elif value == "":
            return None
        elif name == "fov":
            if value in ("1", "2"):
                return int(value)
        elif name in FLAGS:
            if integer.fullmatch(value) and -(1 << 63) <= int(value) < 1 << 63:
                return int(value)
        elif numeric.fullmatch(value) and math.isfinite(float(value)):
            return float(value)
        raise ValueError("Unexpected value in blind transit CSV")

    parsed = []
    for row in rows:
        if len(row) != len(names):
            raise ValueError("Unexpected value in blind transit CSV")
        parsed.append({name: cell(name, value) for name, value in zip(names, row)})
    return parsed


def check_packet_leaks(packets, key_path):
    """Reject key IDs, unexpected fields and free text, and non-image PNG chunks."""
    packets, key_path = Path(packets), Path(key_path)
    key = read(key_path.parent, key_path.stem, dict(item_id=S, source_id=I, transit_ids=pa.list_(I)))
    codes = {row["item_id"] for row in key}
    if len(codes) != len(key) or any(not isinstance(code, str) or not CODE_PATTERN.fullmatch(code) for code in codes):
        raise ValueError("Invalid or duplicate packet code in private key")
    buckets = defaultdict(set)
    for row in key:
        if row["transit_ids"] is None:
            raise ValueError("Missing transit_ids in private key")
        for value in (row["source_id"], *row["transit_ids"]):
            digits = str(identifier(value)).encode("ascii")
            buckets[len(digits)].add(digits)

    minimum = min(buckets, default=1)
    digit_runs = re.compile(rb"[0-9]{%d,}" % minimum)

    def scan(raw):
        for match in digit_runs.finditer(raw):
            digits = match[0]
            if any(digits[i:i + length] in ids for length, ids in buckets.items()
                   for i in range(len(digits) - length + 1)):
                raise ValueError("Gaia ID leak in a blind packet")

    if packets.is_symlink() or not packets.is_dir():
        raise ValueError("Packets must be a regular directory")
    if {folder.name for folder in packets.iterdir()} != codes:
        raise ValueError("Packet folders do not match the private key")
    layouts = set()
    for code in sorted(codes):
        folder = packets / code
        scan(code.encode("ascii"))
        names = set() if folder.is_symlink() or not folder.is_dir() else {path.name for path in folder.iterdir()}
        if names not in (PACKET_FILES, ZTF_PACKET_FILES):
            raise ValueError("Every packet must contain exactly the four standard files, plus the two ZTF files")
        layouts.add(frozenset(names))
        if len(layouts) > 1:
            raise ValueError("Either every packet or no packet has the ZTF files")
        decoded = {}
        for path in sorted(folder.iterdir()):
            scan(path.name.encode("ascii"))
            if path.is_symlink() or not path.is_file():
                raise ValueError("Packet file must be regular and not a symlink")
            raw = path.read_bytes()
            scan(raw)
            if path.name in ("panel.png", "ztf.png"):
                check_png(raw)
            elif path.name == "ztf.csv":
                ztf_kit_panel.check_ztf_csv(raw)
            elif path.name == "transits.csv":
                decoded["transits"] = check_transits_csv(raw)
            elif path.name == "facts.json":
                decoded["facts"] = check_facts(raw)
            else:
                decoded["context"] = check_context(raw)
        expected = facts.compute_facts(decoded["transits"], decoded["context"])
        if json_text(decoded["facts"]) != json_text(expected):
            raise ValueError("Blind facts do not match the packet measurements")


def catalogue_context(data, sids, *, candidate_ids=None):
    if candidate_ids is not None:
        from .fetch_routed import candidate_receipts

        candidate_receipts(data, "source", read(data, "esa/source", {"source_id": I}), candidate_ids)
        candidate_receipts(data, "field", read(data, "esa/field", {"target_source_id": I}, optional=True),
                           candidate_ids, id_key="target_source_id")
    sources = by_source(read(data, "esa/source", {"source_id": I, **SOURCE_FIELDS}, optional=not sids,
                             ids=("source_id", sids)))
    # Read only ESA field rows, never the packet fallback.
    field = defaultdict(list)
    for row in read(data, "esa/field", FIELD_FIELDS, optional=True, ids=("target_source_id", sids)):
        field[row["target_source_id"]].append(row)
    for rows in field.values():
        by_source(rows)  # Reject duplicate neighbours rather than count them twice.
    log = artefact_tests.read_rows(data, "esa/log", {"source_id": I, "product": S, "status": S},
                                  optional=True, ids=("source_id", sids)) or []
    receipts = tables.indexed((row for row in log if row["product"] == "field"),
                              ("source_id",), "ESA field receipts")
    # A missing source row must not hide an absent field request. Recorded
    # failures stay missing rather than dropping affected items from the sample.
    for sid in sids:
        if sid in field:
            continue
        status = receipts.get(sid, {}).get("status")
        if status == "EMPTY":
            field[sid] = []
        elif status != "FAILED":
            raise ValueError("Missing ESA field rows or an empty/failed field receipt for a blind target. "
                             "Supply the same ESA field product for all cohorts before building packets.")
    return sources, field


def stratum_of(candidate_class):
    if candidate_class in TIER_A_CLASSES:
        return "tier_a"
    if candidate_class in shortlist_scope.TIER_B_CLASSES:
        return "tier_b"
    return "no_tier"


def candidate_strata(curves, all_rows):
    """Draw up to STRATUM_SIZE per stratum from all verified run-list rows with a claimed dip."""
    frames, without_marks = defaultdict(list), Counter()
    for row in all_rows:
        stratum = stratum_of(row["candidate_class"])
        if any(t["marked"] for t in curves.get(row["source_id"], ([], []))[0]):
            frames[stratum].append(row["source_id"])
        else:
            without_marks[stratum] += 1
    rng = np.random.default_rng(STRATA_SEED)
    drawn = {stratum: draw(frames[stratum], STRATUM_SIZE, rng) for stratum in STRATA}
    summary = dict(seed=STRATA_SEED, requested=STRATUM_SIZE,
                   frame={stratum: len(frames[stratum]) for stratum in STRATA},
                   drawn={stratum: len(drawn[stratum]) for stratum in STRATA},
                   no_marked_transit={stratum: without_marks[stratum] for stratum in STRATA})
    return drawn, summary


def build(data, inject, panel=draw_panel, *, strata=False):
    """``strata=True`` is the 2026-12-10 design (MRRUN): candidate strata instead of all Tier A."""
    data = Path(data)
    packet_out, key_out = data / "ai_items_packets", data / "ai_items_key"
    if any(path.exists() or path.is_symlink() for path in (packet_out, key_out)):
        raise FileExistsError("ai_items_packets and ai_items_key must not already exist")

    positive = data / "controls" / "positive"
    negative = data / "controls" / "negative"
    # Cost-bearing blind AI packet step: follow the owner-decided FC4(a) shortlist scope
    # via cat1.shortlist_scope instead of fixed_only=True (do not widen model calls to 46,337).
    admitted, all_verified_ids = shortlist_scope.read_shortlist_selection(
        data / "tables" / "classes.parquet", data_root=data,
    )
    current = by_source(admitted)
    tier_a = sorted(sid for sid, row in current.items() if row["candidate_class"] in TIER_A_CLASSES)
    positives = by_source(read(positive, "sample", {"source_id": I}))
    candidate_curves = curve_data(data, candidate=True)
    stratum_by_sid, strata_summary = {}, None
    if strata:
        all_rows = shortlist_scope.read_all_verified_rows(data / "tables" / "classes.parquet", data_root=data)
        drawn_strata, strata_summary = candidate_strata(candidate_curves, all_rows)
        stratum_by_sid = {sid: stratum for stratum, ids in drawn_strata.items() for sid in ids}
    candidate_items = sorted(stratum_by_sid) if strata else tier_a
    pos_curves, neg_curves = map(curve_data, (positive, negative))
    control_summary = json.loads((negative / "summary.json").read_text(encoding="utf-8"))
    distribution = controls.read_scan_recurrence_counts(control_summary)
    negatives, placed, mismatches = negative_windows(negative, neg_curves, distribution)
    if all_verified_ids & positives.keys() or all_verified_ids & negatives or positives.keys() & negatives:
        raise ValueError("Blind candidate and control source pools overlap")
    # The control roster includes sources with missing observations. Only observed eclipses qualify.
    eligible = [sid for sid in positives if len(set(scans(pos_curves.get(sid, ([], []))[0]).values())) >= 2]
    depth_rows = by_source(read(data, "events/sources", {"source_id": I, "g_event_depth": F}))
    tier_a_scan_counts = Counter()
    for sid in tier_a:
        count = len(set(scans(candidate_curves.get(sid, ([], []))[0]).values()))
        if count < 2:
            raise ValueError(f"Tier A source {sid} lacks a light curve with two marked scans")
        if sid not in depth_rows:
            raise ValueError(f"Tier A source {sid} is missing from events/sources.parquet")
        tier_a_scan_counts[count] += 1
    repeated = {count: n for (count, recurrence), n in distribution.items() if recurrence == "REPEATED"}
    if repeated != tier_a_scan_counts:
        raise ValueError("Saved negative-control REPEATED histogram differs from the current Tier A scan histogram")
    depths = [d for sid in tier_a if (d := finite(depth_rows[sid]["g_event_depth"])) is not None
              and 0 < d < 1]
    rng = np.random.default_rng(SEED)
    pos_draw = draw(eligible, TARGETS["positive"], rng)
    neg_draw = matched_draw(placed, distribution, TARGETS["negative"], rng)
    host_target = TARGETS["colour"] + TARGETS["scan_angle"]
    drawn = set(neg_draw)
    hosts = matched_draw({sid: pair for sid, pair in placed.items() if sid not in drawn}, distribution, host_target, rng)
    items = []
    for ids, curves, kind, label in ((candidate_items, candidate_curves, "candidate", None),
                                    (pos_draw, pos_curves, "positive", "REAL"),
                                    (neg_draw, neg_curves, "negative", "NO_DIP")):
        items.extend((sid, kind, label, None, None, *curves[sid]) for sid in ids)
    assigned, failures, built = Counter(), Counter(), Counter()
    fallbacks = 0
    for i, sid in enumerate(hosts):
        kind = ("colour", "scan_angle")[i % 2]
        assigned[kind] += 1
        if not depths:
            failures[kind, "No usable measured Tier A G depth."] += 1
            continue
        depth = float(rng.choice(depths))
        rows, tids = neg_curves[sid]
        edited, actual, record = run_injection(inject, rows, kind, depth, rng)
        if edited is None:
            failures[kind, str(record.get("reason") or "No valid injection marks returned.")] += 1
            continue
        built[actual] += 1
        fallbacks += actual != kind
        audit = dict(requested_type=kind, applied_type=actual, depth=depth, record=dict(record))
        items.append((sid, actual, "ARTEFACT", actual, audit, edited, tids))

    timeline = candidate_timeline(candidate_curves, current)
    times = [time for time, _ in timeline]
    contexts = {"candidate": catalogue_context(data, candidate_items,
                                               candidate_ids=all_verified_ids if strata else current),
                "positive": catalogue_context(positive, pos_draw),
                "negative": catalogue_context(negative, sorted(set(neg_draw) | {item[0] for item in items if item[3]}))}
    tagged = {}
    for item in items:
        while True:
            code = "".join(rng.choice(CODE_ALPHABET, size=8))
            if code not in tagged:
                tagged[code] = item
                break

    actual_counts = dict(candidate=len(candidate_items), positive=len(pos_draw), negative=len(neg_draw),
                         colour=built["colour"], scan_angle=built["scan_angle"])
    summary = dict(seed=SEED, numpy_version=np.__version__, packet_count=len(items), requested=TARGETS,
                   counts=actual_counts, shortfalls={kind: max(0, n - actual_counts[kind])
                                                    for kind, n in TARGETS.items()},
                   positive_eligible=len(eligible), negative_eligible=len(placed),
                   candidate_scan_distribution=controls.scan_marginal(distribution),
                   candidate_scan_recurrence_distribution=controls.recurrence_by_scan(distribution),
                   tier_a_candidate_scan_distribution=dict(sorted(tier_a_scan_counts.items())),
                   negative_scan_distribution=controls.scan_marginal(Counter(placed[sid] for sid in neg_draw)),
                   negative_scan_recurrence_distribution=controls.recurrence_by_scan(
                       Counter(placed[sid] for sid in neg_draw)),
                   negative_window_mismatches=mismatches,
                   negative_recurrence_unavailable=sum(n for (_, rec), n in distribution.items()
                                                       if rec == controls.UNAVAILABLE_RECURRENCE),
                   hosts_drawn=len(hosts), host_shortfall=host_target - len(hosts),
                   hosts_assigned={kind: assigned[kind] for kind in ("colour", "scan_angle")},
                   scan_angle_to_colour=fallbacks, usable_depths=len(depths),
                   tier_a_without_usable_depth=len(tier_a) - len(depths),
                   injection_failures=[dict(requested_type=kind, reason=reason, count=count)
                                       for (kind, reason), count in sorted(failures.items())])
    if strata:
        summary["candidate_strata"] = strata_summary

    # atomic-publication: packet_out
    with TemporaryDirectory(prefix=".ai-items-", dir=packet_out.parent) as stage:
        packets = Path(stage) / "packets"
        private = Path(stage) / "private"
        packets.mkdir()
        private.mkdir(mode=0o700)
        key, common_items, common_transits, positions, stratum_rows = [], [], [], [], []
        for code, (sid, kind, label, artefact, audit, rows, tids) in sorted(tagged.items()):
            sources, fields = contexts["negative" if artefact else kind]
            source_row = sources.get(sid) or {}
            positions.append(dict(item_id=code, ra=finite(source_row.get("ra")), dec=finite(source_row.get("dec"))))
            if kind == "candidate" and strata:
                stratum_rows.append(dict(item_id=code, stratum=stratum_by_sid[sid]))
            context = context_for(sid, rows, sources.get(sid), fields.get(sid), timeline, times)
            rows = [dict(row, item_id=code) for row in rows]
            write_packet(packets / code, rows, context, panel)
            common_transits.extend(rows)
            common_items.append(dict(item_id=code, source_id=sid, label=label, artefact_type=artefact,
                                     split="candidate" if label is None else "blind",
                                     g_mag=context["g_mag"], bp_rp=context["bp_rp"]))
            key.append(dict(item_id=code, source_id=sid, transit_ids=tids, item_type=kind, label=label,
                            injection_record=json_text(audit) if audit is not None else None))
        tables_out = [("key", key, KEY_SCHEMA), ("items", common_items, ITEM_SCHEMA),
                      ("transits", common_transits, TRANSIT_SCHEMA)]
        if strata:
            tables_out += [("positions", positions, POSITION_SCHEMA), ("strata", stratum_rows, STRATUM_SCHEMA)]
        for name, rows, schema in tables_out:
            pq.write_table(pa.Table.from_pylist(rows, schema=schema), private / f"{name}.parquet", compression="zstd")
        codes = sorted(tagged)
        orders = {model: dict(seed=seed, codes=np.random.default_rng(seed).permutation(codes).tolist())
                  for model, seed in MODELS.items()}
        (private / "run_plan.json").write_text(json_text(orders), encoding="utf-8", newline="\n")
        (private / "summary.json").write_text(json_text(summary), encoding="utf-8", newline="\n")
        check_packet_leaks(packets, private / "key.parquet")
        if strata:
            from .packet_leaks import require_clean

            require_clean(packets, private)
        stamp = review_kit.KIT_TIMESTAMP_NS
        for folder in packets.iterdir():
            for path in folder.iterdir():
                os.utime(path, ns=(stamp, stamp))
            os.utime(folder, ns=(stamp, stamp))
        os.utime(packets, ns=(stamp, stamp))
        private.rename(key_out)
        packets.rename(packet_out)
    return summary


def inject_rows(rows, artefact_type, depth, rng, fallback_to_colour):
    """Adapt ``cat1.inject.inject`` (Arrow table, keyword flag) to the row callback of ``build``."""
    from .inject import inject

    table = pa.Table.from_pylist(rows, schema=TRANSIT_SCHEMA)
    edited, record = inject(table, artefact_type, depth, rng, ai_error_rate=fallback_to_colour)
    return edited.to_pylist(), record


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--legacy", action="store_true", required=True, help="Use the historical AI item design")
    args = parser.parse_args(argv)
    summary = build(args.data, inject_rows)
    print(json_text(summary), end="")
    return int(any(summary["shortfalls"].values()) or summary.get("negative_window_mismatches", 0) > 0
               or summary.get("negative_recurrence_unavailable", 0) > 0)
