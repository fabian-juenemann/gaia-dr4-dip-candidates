"""Build the offline blind self-review kit and its separate private key."""

if __name__ == "__main__":
    from cat1.review_kit import main

    raise SystemExit(main())

import argparse
from io import BytesIO
from collections import Counter, defaultdict
import csv
import hashlib
import html
import json
import math
import os
from pathlib import Path
import re
import secrets
import textwrap
from tempfile import TemporaryDirectory

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from tools.backup_manifest import write_run_manifest
from tools.run_class import (
    MANIFEST_RUN_CLASS_PROBE,
    RUN_CLASS_PROBE,
    RUN_MANIFEST_NAME,
    parse_run_manifest,
    require_run_manifest,
)
from . import facts, shortlist_scope, tiers
from .campaign57k_inputs import json_object
from .config import TIER_A_CLASSES, CLASSES, REVIEW_SEED, REVIEW_SIZE, SCAN_GROUP_D, TIME_SCALE


CATEGORIES = ("likely real", "unclear", "artefact")
REASONS = ("scan angle", "neighbour", "moving object", "calibration or time cluster",
           "too few points", "other")
CONFIDENCES = ("1", "2", "3")
ANSWER_FIELDS = ("code", "category", "reason", "other_reason", "confidence", "comment", "discussion")
KIT_SUPPORT = ("README.txt", "answers.csv", "protocol.html", "review.html")
PROTOCOL = Path(__file__).resolve().parents[1] / "docs" / "REVIEW_PROTOCOL.md"
MAX_ZOOMS = 6
ANGLE_PERIOD_DEG = 180
KIT_TIMESTAMP_NS = 946684800 * 10**9  # 2000-01-01 UTC, also representable in ZIP.
SELF_REVIEW = "self_review_shortlist"
MAX_SHORTLIST = 1000  # Operational panel limit, never a sampling or scientific cutoff.
SEED_LIMIT = 1 << 128
CONTROL_DRAW_SEED = 20261213
MIXED_ORDER_SEED = 20261214
CONTROL_SIZES = {"positive": 20, "negative": 20, "colour": 10, "scan_angle": 10}
I, F, S, B = pa.int64(), pa.float64(), pa.string(), pa.bool_()
BANDS = ("g", "bp", "rp")
LC_FIELDS = {"source_id": I, "transit_id": I, "marked": B, "baseline": B,
             "scan_pos_angle": F, "g_depth": F, "g_depth_error": F}
LC_FIELDS.update({f"{band}_{field}": F for band in BANDS for field in ("time", "flux", "flux_error")})
MARKED_FIELDS = {"source_id": I, "transit_id": I, "scan_index": I, "n_af_present": I}
EVENT_FIELDS = {"source_id": I, "n_transits": I, "n_marked": I, "n_distinct_scans": I}
PHOT_FIELDS = {"source_id": I, "phot_g_mean_mag": F, "bp_rp": F}
CLASS_SIGN_FIELDS = ("event_sign", "sign_source", "claim_sign_disagreement")
CLASS_FIELDS = {"source_id": I, "in_fixed": B, "candidate_class": S,
                "event_sign": S, "sign_source": S, "claim_sign_disagreement": B}
CANDIDATE_FIELDS = {"source_id": I, "event_id": S, "event_sign": S, "sign_source": S,
                    "claim_sign_disagreement": B}
SCAN_FIELDS = {"source_id": I, "single_scan_event": B, "n_distinct_scans": I}


README_TEXT = (
    "Open protocol.html, then review.html with all panels alongside it. Work offline.\n"
    "If browser storage is blocked, use the blank answers.csv in a text editor.\n"
    "Only return your own completed CSV. Keep each person's answers separate.\n\n"
    "Öffnen Sie protocol.html und dann review.html mit allen Bildern im selben Ordner.\n"
    "Arbeiten Sie offline. Ist der Browserspeicher gesperrt, nutzen Sie answers.csv\n"
    "in einem Texteditor. Geben Sie nur Ihre eigene ausgefüllte CSV zurück.\n"
)


def sha256_file(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def code_for(index):
    return f"R{index:03d}"


def read_parquet(path, fields, sources=None):
    with pq.ParquetFile(path) as file:
        schema = file.schema_arrow
        if len(set(schema.names)) != len(schema.names):
            raise ValueError(f"{path.name}: duplicate columns")
        for name, dtype in fields.items():
            if name not in schema.names or schema.field(name).type != dtype:
                raise ValueError(f"{path.name}: expected {name} as {dtype}")
        table = file.read(columns=list(fields))
    for name in ("source_id", "transit_id"):
        if name in fields and (table[name].null_count or pc.any(pc.less_equal(table[name], 0)).as_py()):
            raise ValueError(f"{path.name}: invalid {name}")
    if sources is not None:
        table = table.filter(pc.is_in(table["source_id"], value_set=pa.array(sources, type=I)))
    return table.to_pylist()


def unique_rows(rows, fields):
    indexed = {}
    for row in rows:
        key = tuple(row[name] for name in fields)
        if key in indexed:
            raise ValueError(f"duplicate row for {', '.join(fields)}")
        indexed[key] = row
    return indexed


def _verified_classes(path, *, data_root=None, require_sign_columns=False):
    return shortlist_scope.read_shortlist_classes(
        path, data_root=data_root, require_sign_columns=require_sign_columns,
    )


def sample_population(path, *, data_root=None):
    """Draw historical measurement items from current Tier A classes across all origins."""
    rows = _verified_classes(path, data_root=data_root)
    population = sorted(row["source_id"] for row in rows if row["candidate_class"] in TIER_A_CLASSES)
    size = min(len(population), REVIEW_SIZE)
    indices = np.random.default_rng(REVIEW_SEED).choice(len(population), size=size, replace=False)
    return population, [population[index] for index in indices]


class UnresolvedShortlist(ValueError):
    def __init__(self, audit):
        self.audit = audit
        detail = ", ".join(f"{reason}: {count}/{audit['roster_size']}"
                           for reason, count in sorted(audit["unresolved_by_reason"].items()))
        super().__init__(f"Shortlist incomplete against tables/classes.parquet, no kit written. {detail}")


def audit_shortlist(data, dr4_dir=None):
    """Partition the release roster without inferring any open DR4 class mapping."""
    from . import atlas_shortlist, candidates as roster_mod, novelty_dr4 as dr4

    policy = atlas_shortlist.CLAIM_SIGN_DISAGREEMENT_POLICY
    if policy not in atlas_shortlist.CLAIM_SIGN_DISAGREEMENT_POLICIES:
        raise ValueError(f"Unknown CLAIM_SIGN_DISAGREEMENT_POLICY: {policy!r}")
    candidate_path = data / "candidates/candidates.parquet"
    candidates = unique_rows(read_parquet(candidate_path, CANDIDATE_FIELDS), ("source_id",))
    all_cand_ids, fixed_cand_ids = roster_mod.read_roster_sets(candidate_path)
    admitted, all_verified_ids = shortlist_scope.read_shortlist_selection(
        data / "tables/classes.parquet", data_root=data, require_sign_columns=True,
    )
    fixed_rows, non_fixed_rows = shortlist_scope.partition_by_origin(admitted)
    non_fixed_ids = [row["source_id"] for row in non_fixed_rows]
    classes = unique_rows(admitted, ("source_id",))
    scans = unique_rows(read_parquet(data / "events/sources.parquet", SCAN_FIELDS), ("source_id",))
    all_keys = {(sid,) for sid in all_verified_ids}
    roster_ok = all_cand_ids == {k[0] for k in candidates}
    if roster_ok:
        try:
            roster_mod.verify_tiers_roster_match(all_cand_ids, fixed_cand_ids, fixed_rows, all_verified_ids)
        except ValueError:
            roster_ok = False
    if not roster_ok or not (classes.keys() <= scans.keys() <= all_keys):
        raise ValueError("Shortlist roster mismatch across classes.parquet, candidates.parquet and events/sources.parquet")

    eligible = []
    excluded, unresolved, dr4_counts = {}, {}, {}
    detector_sign_sources = tiers.DETECTOR_SIGN_SOURCES
    for key, row in classes.items():
        cls, event = row["candidate_class"], candidates.get(key)
        sid = key[0]
        n, single = (scans[key][field] for field in ("n_distinct_scans", "single_scan_event"))
        sign, sign_source, claim_dis = row["event_sign"], row["sign_source"], row["claim_sign_disagreement"]
        if event is not None and (
                event["event_sign"] != sign or event["sign_source"] != sign_source
                or type(event["claim_sign_disagreement"]) is not bool
                or event["claim_sign_disagreement"] is not claim_dis):
            unresolved[sid] = "candidates and classes disagree on event sign provenance (tiers.parquet)"
        elif cls not in CLASSES:
            unresolved[sid] = "unknown local candidate class (classes.parquet)"
        elif n is None or n < 0 or single is not ((n == 1) if n else None):
            unresolved[sid] = "missing or inconsistent scan classification (events/sources.parquet)"
        elif sign is None:
            expected_none = (("TIER_B", "UNCLASSIFIED") if n >= 2 else
                             ("SINGLE_EVENT_UNCONFIRMED", "UNCLASSIFIED") if single else ("UNCLASSIFIED",))
            if sign_source is not None or claim_dis or cls not in expected_none:
                unresolved[sid] = "missing event sign conflicts with class or sign metadata (tiers.parquet)"
            else:
                excluded[sid] = "missing event sign (tiers.parquet)"
        elif sign in ("brightening", "non_variable_dynamical"):
            if cls != "NOT_A_DIP":
                unresolved[sid] = "non-dip sign without a consistent exclusion (candidates and classes)"
            elif sign_source in detector_sign_sources:
                excluded[sid] = f"verified {sign} (candidates.parquet)"
            elif sign == "brightening" and sign_source == "legacy_note_fallback":
                excluded[sid] = "legacy note brightening (tiers.parquet)"
            else:
                unresolved[sid] = "invalid sign_source for non-dip sign (tiers.parquet)"
        elif sign != "dip":
            unresolved[sid] = "non-dip sign without a consistent exclusion (candidates and classes)"
        elif sign_source not in (detector_sign_sources | {"old_table_01_default"}):
            unresolved[sid] = "unverified dip sign (candidates.parquet)"
        else:
            if claim_dis:
                valid_dis = (("TIER_B", "NOT_A_DIP") if n >= 2 else
                             ("SINGLE_EVENT_UNCONFIRMED", "NOT_A_DIP") if single else ("UNCLASSIFIED", "NOT_A_DIP"))
                if sign_source not in detector_sign_sources or cls not in valid_dis:
                    unresolved[sid] = "claim sign disagreement conflicts with candidate class (tiers.parquet)"
                    continue
                if policy == "exclude" or cls == "NOT_A_DIP":
                    excluded[sid] = "claim sign disagreement (tiers.parquet)"
                    continue
                if policy == "unresolved":
                    unresolved[sid] = "claim sign disagreement (tiers.parquet)"
                    continue
            if cls == "NOT_A_DIP":
                unresolved[sid] = "dip sign conflicts with NOT_A_DIP (candidates and classes)"
            elif not n:
                if cls != "UNCLASSIFIED":
                    unresolved[sid] = "candidate class conflicts with marked scan count (classes and events/sources)"
                elif sign_source == "old_table_01_default":
                    excluded[sid] = "old Table 01 default without detector sign (tiers.parquet)"
                else:
                    unresolved[sid] = "dip without marked scans (events/sources.parquet)"
            elif cls not in (("SINGLE_EVENT_UNCONFIRMED",) if single else ("TIER_B", *TIER_A_CLASSES)):
                unresolved[sid] = "candidate class conflicts with marked scan count (classes and events/sources)"
            elif sign_source == "old_table_01_default" and cls not in TIER_A_CLASSES:
                excluded[sid] = "old Table 01 default without detector sign (tiers.parquet)"
            else:
                eligible.append(key)

    selected = []
    if eligible:
        dr4_dir = data / "novelty_dr4" if dr4_dir is None else dr4_dir
        evidence_path = dr4_dir / "candidate_events.parquet"
        status_col = "eb_explanation_status"
        complete_col = "dr4_inventory_complete"
        pruned_col = "dr4_vari_classifier_pruned"
        receipt_bytes = (dr4_dir / "manifest.json").read_bytes()
        receipt = json_object(receipt_bytes)
        evidence_bytes = evidence_path.read_bytes()
        evidence_file = BytesIO(evidence_bytes)
        evidence_file.name = evidence_path.name
        evidence_schema = pq.read_schema(evidence_file)
        metadata = evidence_schema.metadata or {}
        if (metadata.get(b"input_contract") != hashlib.sha256(receipt_bytes).hexdigest().encode("ascii")
                or not isinstance(receipt.get("inputs"), dict)
                or "candidate_windows" in receipt["inputs"]
                or receipt.get("candidate_evidence_sha256") != {
                    "candidates": sha256_file(candidate_path),
                    "candidate_marks": sha256_file(data / "events/marked.parquet"),
                }):
            raise ValueError("DR4 novelty manifest must bind the candidate roster and marks "
                             "without a candidate window override")
        if not isinstance(inventory := receipt.get("dr4"), dict):
            raise ValueError("DR4 novelty manifest lacks its product inventory")
        products = {name: f"dr4_{name}_match_count" for name in sorted(dr4.VARIABILITY | dr4.OTHER | inventory.keys())}
        evidence_file.seek(0)
        evidence_fields = {
            "source_id": I, "event_id": S, status_col: S, complete_col: B, pruned_col: B,
            **({"eb_prediction_status": S} if "eb_prediction_status" in evidence_schema.names else {}),
            **dict.fromkeys(products.values(), I),
        }
        evidence = unique_rows(read_parquet(evidence_file, evidence_fields), ("source_id",))
        if not (candidates.keys() <= evidence.keys() <= (candidates.keys() | classes.keys())) or any(
                evidence[key]["event_id"] != candidates[key]["event_id"] for key in candidates):
            raise ValueError("novelty_dr4/candidate_events.parquet: candidate event roster mismatch")

        from_campaign = set()
        if non_fixed_ids:
            nf_meta = shortlist_scope.verified_tiers_metadata(data, non_fixed_ids)
            missing_nf = [sid for sid in non_fixed_ids if (sid,) not in evidence]
            for sid in non_fixed_ids:
                if (sid,) in evidence:
                    expected_eid = nf_meta[sid]["event_id"]
                    if not expected_eid or evidence[(sid,)]["event_id"] != expected_eid:
                        raise ValueError("novelty_dr4/candidate_events.parquet: non-fixed event_id mismatch")
            if missing_nf:
                campaign_path = dr4_dir / "campaign_events.parquet"
                if campaign_path.is_file():
                    camp_bytes = campaign_path.read_bytes()
                    camp_file = BytesIO(camp_bytes)
                    camp_file.name = campaign_path.name
                    camp_schema = pq.read_schema(camp_file)
                    if (camp_schema.metadata or {}).get(b"input_contract") != hashlib.sha256(receipt_bytes).hexdigest().encode("ascii"):
                        raise ValueError("DR4 campaign events do not match their input contract")
                    camp_file.seek(0)
                    camp_fields = {
                        "source_id": I, "event_id": S, status_col: S, complete_col: B, pruned_col: B,
                        **({"eb_prediction_status": S} if "eb_prediction_status" in camp_schema.names else {}),
                        **dict.fromkeys(products.values(), I),
                    }
                    camp_by_key = unique_rows(read_parquet(camp_file, camp_fields), ("source_id", "event_id"))
                    for sid in missing_nf:
                        eid = nf_meta[sid]["event_id"]
                        if eid and (sid, eid) in camp_by_key:
                            evidence[(sid,)] = camp_by_key[(sid, eid)]
                            from_campaign.add(sid)

        nf_pins = receipt.get("non_fixed_event_inputs")
        nf_eb_verified = bool(from_campaign) and bool(nf_pins) and nf_pins == {
            "tiers_sha256": sha256_file(data / "tiers/tiers.parquet"),
            "tiers_sha256sums_sha256": sha256_file(data / "tiers/SHA256SUMS"),
            "marks_sha256": sha256_file(data / "events/marked.parquet"),
        }
        calibration = dr4.ke_calibration_from_manifest(receipt, data=data, candidate_roster=candidate_path, novelty=dr4_dir,
                                                       evidence_sha256=hashlib.sha256(evidence_bytes).hexdigest())
        for key in eligible:
            sid = key[0]
            if key not in evidence:
                unresolved[sid] = "missing DR4 evidence for non-fixed Tier A source (novelty_dr4)"
                continue
            entry = evidence[key]
            counts = {name: entry[column] for name, column in products.items()}
            dr4_counts[str(sid)] = counts
            status, eb = entry[status_col], counts[dr4.EB]
            single = scans[key]["single_scan_event"]
            if eb is None or eb < 0 or (eb == 0) != (status == dr4.NOT_APPLICABLE):
                unresolved[sid] = "missing or inconsistent EB evidence (candidate_events.parquet)"
            elif eb and sid in from_campaign and not nf_eb_verified:
                unresolved[sid] = "unverified non-fixed EB inputs (novelty_dr4)"
            elif (entry[complete_col] is not True or entry[pruned_col] is not False
                    or any(count is None or count < 0 for count in counts.values())):
                unresolved[sid] = "incomplete Gaia DR4 inventory (candidate_events.parquet)"
            elif any(count for name, count in counts.items() if name not in dr4.VARIABILITY):
                unresolved[sid] = "unmapped non-VARIABILITY DR4 product (candidate_events.parquet)"
            elif eb and counts["vari_classifier_result"]:
                unresolved[sid] = "open DR4 classifier coverage of an EB record (candidate_events.parquet)"
            elif any(count for name, count in counts.items() if name != dr4.EB):
                unresolved[sid] = "unresolved DR4 class or non-EB explanation (candidate_events.parquet)"
            elif not dr4.valid_eb_explanation(status, calibration, prediction=entry.get("eb_prediction_status")):
                unresolved[sid] = "missing or inconsistent EB evidence (candidate_events.parquet)"
            elif single and eb:
                excluded[sid] = "single-scan dip with a published DR4 EB (candidate_events.parquet)"
            elif not single and status == dr4.KNOWN_EXPLAINED:
                excluded[sid] = "multi-scan dip explained by a DR4 EB (candidate_events.parquet)"
            elif not single and status not in (dr4.NOT_APPLICABLE, dr4.KNOWN_NOT_EXPLAINED):
                unresolved[sid] = "undecided multi-scan EB explanation (candidate_events.parquet)"
            else:
                selected.append(sid)

    def reason_rows(dispositions):
        return [{"source_id": str(sid), "reason": reason} for sid, reason in sorted(dispositions.items())]

    origin_meta = shortlist_scope.verified_tiers_metadata(data, selected) if selected else {}
    totals = {"roster_size": len(classes), "excluded_by_reason": dict(sorted(Counter(excluded.values()).items())),
              "unresolved_by_reason": dict(sorted(Counter(unresolved.values()).items()))}
    details = {"excluded": reason_rows(excluded),
               "dr4_match_counts": {sid: dr4_counts[sid] for sid in sorted(dr4_counts, key=int)},
               "origin_provenance": {
                   str(sid): {col: origin_meta[sid][col] for col in shortlist_scope.ORIGIN_COLUMNS}
                   for sid in sorted(selected)
               }}
    if unresolved:
        raise UnresolvedShortlist({**totals, **details, "unresolved": reason_rows(unresolved)})
    if len(selected) > MAX_SHORTLIST:
        raise ValueError(f"Shortlist has {len(selected)}/{len(classes)} sources from tables/classes.parquet; "
                         f"panel limit is {MAX_SHORTLIST}. No panels were generated or sampled.")
    return sorted(selected), totals, details


def select_shortlist(data, dr4_dir=None):
    return audit_shortlist(data, dr4_dir)[0]


def finite(value):
    return value is not None and math.isfinite(value)


def panel_data(data, draw):
    events = data / "events"
    curves = read_parquet(events / "lightcurve.parquet", LC_FIELDS, draw)
    marks = read_parquet(events / "marked.parquet", MARKED_FIELDS, draw)
    summaries = unique_rows(read_parquet(events / "sources.parquet", EVENT_FIELDS, draw), ("source_id",))
    source_path = data / "esa" / "source.parquet"
    photometry = unique_rows(read_parquet(source_path, PHOT_FIELDS, draw), ("source_id",)) \
        if source_path.exists() else {}
    mark_index = unique_rows(marks, ("source_id", "transit_id"))
    unique_rows(curves, ("source_id", "transit_id"))
    grouped = defaultdict(list)
    for row in curves:
        if row["marked"] is None or row["baseline"] is None or (row["marked"] and row["baseline"]):
            raise ValueError("lightcurve.parquet: invalid marked/baseline values")
        mark = mark_index.pop((row["source_id"], row["transit_id"]), None)
        if bool(mark) != row["marked"]:
            raise ValueError("marked.parquet and lightcurve.parquet disagree")
        if mark:
            if not (finite(row["g_time"]) and finite(row["g_flux"]) and row["g_flux"] > 0
                    and finite(row["g_flux_error"]) and row["g_flux_error"] > 0):
                raise ValueError("marked transit lacks valid G photometry")
            if mark["scan_index"] is None or mark["scan_index"] < 1:
                raise ValueError("marked.parquet: invalid scan_index")
            if mark["n_af_present"] is not None and not 0 <= mark["n_af_present"] <= 9:
                raise ValueError("marked.parquet: invalid AF CCD count")
            row.update(scan_index=mark["scan_index"], n_af_present=mark["n_af_present"])
        grouped[row["source_id"]].append(row)
    if mark_index:
        raise ValueError("marked.parquet: transit missing from lightcurve.parquet")
    for source_id in draw:
        rows = sorted(grouped[source_id], key=lambda row: (
            row["g_time"] if finite(row["g_time"]) else math.inf, row["transit_id"]))
        marked = [row for row in rows if row["marked"]]
        scans = [row["scan_index"] for row in marked]
        scan_count = len(set(scans))
        summary = summaries.get((source_id,))
        if (summary is None or scan_count < 1 or scans != sorted(scans)
                or set(scans) != set(range(1, scan_count + 1))
                or (len(rows), len(marked), scan_count) != (
                    summary["n_transits"], summary["n_marked"], summary["n_distinct_scans"])):
            raise ValueError("events tables disagree on transit or scan counts for a selected source")
        yield rows, marked, summary, photometry.get((source_id,), {})


def plot_points(axis, points):
    for marked, fmt, color in ((False, ".", "#454545"), (True, "D", "#0068a0")):
        selected = [(x, y, error) for x, y, error, event in points if marked == event]
        for with_error in (True, False):
            subset = [(x, y, error) for x, y, error in selected
                      if (finite(error) and error > 0) == with_error]
            if subset:
                x, y, errors = zip(*subset)
                axis.errorbar(x, y, yerr=errors if with_error else None, fmt=fmt, color=color,
                              fillstyle="none" if marked else "full", markersize=5 if marked else 4,
                              elinewidth=0.7, capsize=1.5, zorder=3 if marked else 2)


def flux_points(rows, band):
    return [(row[f"{band}_time"], row[f"{band}_flux"], row[f"{band}_flux_error"], row["marked"])
            for row in rows if finite(row[f"{band}_time"]) and finite(row[f"{band}_flux"])]


def flux_axis(axis, points, limits, title, total=None, symlog=None):
    plot_points(axis, points)
    notes = []
    if not points:
        notes.append("no flux and time pairs")
        axis.set_yticks([])
    else:
        if total is not None and len(points) < total:
            notes.append("missing flux or time omitted")
        if any(not finite(error) or error <= 0 for _, _, error, _ in points):
            notes.append("no bar if error unavailable")
    if notes:
        title += " (" + " / ".join(notes) + ")"
    if symlog is not None:
        from matplotlib.ticker import FuncFormatter

        axis.set_xscale("symlog", linthresh=symlog)
        axis.xaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}"))
    axis.set(xlim=limits, ylabel="e⁻/s")
    axis.set_title(title, fontsize=11)
    if symlog is None:
        axis.ticklabel_format(axis="x", style="plain", useOffset=False)


def catalogue_lines(photometry, points):
    """Box lines for the catalogue mean G and BP-RP; a missing value never denies plotted epoch fluxes."""
    lines = []
    for label, field in (("Mean G magnitude (catalogue)", "phot_g_mean_mag"),
                         ("Mean BP-RP colour (catalogue)", "bp_rp")):
        value = photometry.get(field)
        lines.append(f"{label}: {value:.2f} mag" if finite(value) else f"{label}: not in input")
    if not finite(photometry.get("bp_rp")):
        plotted = [band.upper() for band in ("bp", "rp") if points[band]]
        lines.append("    (" + (" and ".join(plotted) + " epoch fluxes are plotted)" if plotted
                                 else "no BP or RP epoch fluxes either)"))
    return lines


def ccd_lines(marked):
    """AF CCD count per marked transit grouped by scan; n/a means absent from the input, 0 means zero."""
    by_scan = defaultdict(list)
    for row in marked:
        by_scan[row["scan_index"]].append("n/a" if row["n_af_present"] is None else str(row["n_af_present"]))
    absent = sum(row["n_af_present"] is None for row in marked)
    zero = sum(row["n_af_present"] == 0 for row in marked)
    text = "; ".join(f"scan {scan}: {', '.join(counts)}" for scan, counts in by_scan.items())
    lines = ["AF CCDs per marked transit, by scan in time order:", *textwrap.wrap(text, width=53),
             f"Count absent from input: {absent} of {len(marked)} marked transits"]
    if absent:
        lines.append("n/a: AF CCD count absent from the input, not zero")
    if zero:
        lines.append(f"0: the input reports zero AF CCDs ({zero} of {len(marked)} marked transits)")
    return lines


def zoom_window(transits, points):
    """Time window of one scan zoom: the scan plus the nearest unmarked G point before and after it."""
    first, last = min(transits), max(transits)
    others = [point[0] for point in points if not point[3]]
    before = [time for time in others if time < first]
    after = [time for time in others if time > last]
    low = min(first - SCAN_GROUP_D, max(before, default=math.inf))
    high = max(last + SCAN_GROUP_D, min(after, default=-math.inf))
    notes = [text for text, side in (("no earlier point", before), ("no later point", after)) if not side]
    return first, (low, high), notes


def draw_panel(path, code, rows, marked, summary, photometry):
    from matplotlib import rc_context, rcParamsDefault
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure

    scans = defaultdict(list)
    for row in marked:
        scans[row["scan_index"]].append(row["g_time"])
    points = {band: flux_points(rows, band) for band in BANDS}
    times = [point[0] for band in BANDS for point in points[band]]
    margin = max((max(times) - min(times)) * 0.015, SCAN_GROUP_D)
    full_limits = min(times) - margin, max(times) + margin
    zooms = list(scans.items())[:MAX_ZOOMS]
    details = [*catalogue_lines(photometry, points),
               f"Transits: {summary['n_transits']}    Marked transits: {summary['n_marked']}",
               f"Separate scans: {summary['n_distinct_scans']}", *ccd_lines(marked)]
    if len(scans) > MAX_ZOOMS:
        details.append(f"First {MAX_ZOOMS} scans enlarged. Others remain in the full view.")
    extra = max(0, len(details) - 9)

    # Control rendering independently of local matplotlibrc and omit PNG text chunks.
    with rc_context(rcParamsDefault):
        figure = Figure(figsize=(11.7, 9.0 + 0.20 * extra), dpi=160)
        FigureCanvasAgg(figure)
        figure.suptitle(f"{code}   |   Open diamonds: event in question", fontsize=15)
        ratios = [1.15, 0.95, 0.95, max(1.7, 0.22 * (5 + len(details)))]
        ratios += [1.15] * ((len(zooms) + 2) // 3)
        grid = figure.add_gridspec(len(ratios), 6, height_ratios=ratios, left=0.08, right=0.96,
                                   top=0.91, bottom=0.09, hspace=0.92, wspace=1.0)
        for index, band in enumerate(BANDS):
            axis = figure.add_subplot(grid[index, :])
            flux_axis(axis, points[band], full_limits, f"{band.upper()} flux", total=len(rows))
            if band != "rp":
                axis.tick_params(labelbottom=False)
            else:
                axis.set_xlabel(f"Time (days, {TIME_SCALE})")

        angle = figure.add_subplot(grid[3, :3])
        depth_rows = [row for row in rows if row["baseline"] or row["marked"]]
        depth_points = [(row["scan_pos_angle"] % ANGLE_PERIOD_DEG, row["g_depth"],
                         row["g_depth_error"], row["marked"]) for row in depth_rows
                        if finite(row["scan_pos_angle"]) and finite(row["g_depth"])]
        plot_points(angle, depth_points)
        angle.set(xlim=(0, ANGLE_PERIOD_DEG),
                  xlabel="Scan angle folded by half a turn (degrees)", ylabel="Depth (fraction)")
        angle_title = "G depth: baseline and event in question"
        if len(depth_points) < len(depth_rows):
            angle_title += "\nMissing angle or depth omitted"
        if any(not finite(error) or error <= 0 for _, _, error, _ in depth_points):
            angle_title += " | Error bar unavailable"
        angle.set_title(angle_title, fontsize=10)

        box = figure.add_subplot(grid[3, 3:])
        box.set_axis_off()
        box.text(0, 1, "\n".join(details), va="top", fontsize=9,
                 bbox={"facecolor": "#f2f2f2", "edgecolor": "#999999", "pad": 5})

        for index, (scan, transits) in enumerate(zooms):
            start = 2 * (index % 3)
            axis = figure.add_subplot(grid[4 + index // 3, start:start + 2])
            origin, (low, high), notes = zoom_window(transits, points["g"])
            subset = [(time - origin, *rest) for time, *rest in points["g"] if low <= time <= high]
            # technical: 20 % display margin on the symmetric log axis so edge markers are not clipped.
            limits = 1.2 * (low - origin), 1.2 * (high - origin)
            title = f"G zoom, scan {scan}" + ("\n" + ", ".join(notes) if notes else "")
            flux_axis(axis, subset, limits, title, symlog=SCAN_GROUP_D)
        figure.text(0.5, 0.036, f"Zoom: days from the first marked transit of the scan, linear within "
                                f"\u00b1{SCAN_GROUP_D:g} d, logarithmic beyond. Each zoom reaches the nearest "
                                f"unmarked G point before and after the scan ({TIME_SCALE}).",
                    ha="center", fontsize=8, wrap=True)
        figure.savefig(path, metadata={"Software": None})


def page(title, body):
    return f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src file:; base-uri 'none'; form-action 'none'">
<title>{title}</title>
<style>
body {{font: 1.05rem system-ui, sans-serif; max-width: 90rem; margin: auto; padding: 1rem}}
section {{max-width: 75ch}} img {{display: block; width: min(100%, 74rem); height: auto}}
label {{display: block; margin: .55rem 0}} button, select, input, textarea {{font: inherit}}
[hidden] {{display: none !important}}
textarea {{width: min(96%, 48rem)}} nav {{display: flex; flex-wrap: wrap; gap: .6rem}}
.measurements {{max-width: none; overflow-x: auto}}
.measurements table {{border-collapse: collapse; margin: .55rem 0; font-size: .85rem}}
.measurements caption {{text-align: left; font-weight: bold}}
.measurements th, .measurements td {{border-bottom: 1px solid #ccc; padding: .2rem .4rem; text-align: left}}
.measurements small {{display: block; font-weight: normal}}
@media print {{nav, form {{display: none}}}}
</style>
<body>
{body}
</body></html>
"""


def protocol_page():
    # Only the two reviewer-facing sections of the Markdown are exported.
    source, separator, _ = PROTOCOL.read_text(encoding="utf-8").partition("\n## Owner only\n")
    if not separator:
        raise ValueError("review protocol lacks the owner-only section boundary")
    sections = source.split("\n## ")[1:]
    if [section.splitlines()[0] for section in sections] != ["English", "Deutsch"]:
        raise ValueError("review protocol must have English and Deutsch sections")
    blocks = []
    for lang, section in zip(("en", "de"), sections):
        heading, body = section.split("\n", 1)
        blocks.append(f'<section lang="{lang}"><h2>{heading}</h2>')
        for paragraph in body.strip().split("\n\n"):
            lines = paragraph.splitlines()
            if all(line.startswith("- ") for line in lines):
                items = "".join(f"<li>{html.escape(line[2:])}</li>" for line in lines)
                blocks.append(f"<ul>{items}</ul>")
            else:
                blocks.append(f"<p>{html.escape(' '.join(lines))}</p>")
        blocks.append("</section>")
    return page("Review protocol / Prüfprotokoll", "<h1>Review protocol / Prüfprotokoll</h1>\n"
                + "\n".join(blocks))


def options(values):
    return '<option value="">Choose / Auswählen</option>' + "".join(
        f'<option value="{html.escape(value)}">{html.escape(label)}</option>' for value, label in values)


def facts_table(code, value):
    """Render only validated measurement records, preserving JSON scalar values."""
    facts.validate_facts(value)

    def cell(name, row):
        rendered = json.dumps(row[name], allow_nan=False)
        reason = row["missing_reasons"].get(name)
        note = f"<small>{html.escape(reason)}</small>" if reason else ""
        return f'<td data-field="{name}">{rendered}{note}</td>'

    def heading(name):
        unit = html.escape(value["units"][name])
        return f'<th scope="col">{name.replace("_", " ")}<small>{unit}</small></th>'

    def table(caption, names, records, show_scan=False):
        headers = ('<th scope="col">Scan</th>' if show_scan else "") + "".join(map(heading, names))
        lines = []
        for scan, row in records:
            prefix = f'<th scope="row">{scan}</th>' if show_scan else ""
            lines.append("<tr>" + prefix + "".join(cell(name, row) for name in names) + "</tr>")
        return (f"<table><caption>{caption}</caption><thead><tr>{headers}</tr></thead>"
                f"<tbody>{''.join(lines)}</tbody></table>")

    scans = list(enumerate(value["scans"], 1))
    crossings = [(scan, row) for scan, group in scans for row in group["transits"]]
    return (f'<section id="measurements-{html.escape(code)}" class="measurements" hidden>'
            + table("Item measurements", facts.ITEM_FIELDS, [(None, value)])
            + table("Marked scans", facts.SCAN_FIELDS, scans, show_scan=True)
            + table("Marked crossings", facts.CROSSING_FIELDS, crossings, show_scan=True)
            + table(f"Time-cluster counts within {SCAN_GROUP_D:g} d", facts.CLUSTER_FIELDS,
                    [(None, row) for row in value["time_cluster"]])
            + "</section>")


def review_page(codes, panel_hashes, measurements=None):
    categories = zip(CATEGORIES, ("likely real / wahrscheinlich echt", "unclear / unklar",
                                 "artefact / Artefakt"))
    reasons = zip(REASONS, ("scan angle / Scanwinkel", "neighbour / Nachbarquelle",
                           "moving object / bewegtes Objekt",
                           "calibration or time cluster / Kalibrierung oder zeitliche Häufung",
                           "too few points / zu wenige Messpunkte", "other / anderer Grund"))
    tables = "\n".join(facts_table(code, measurements[code]) for code in codes) if measurements is not None else ""
    # Keep saved answers scoped to the exact blinded evidence, including the tables.
    namespace = hashlib.sha256(("".join(panel_hashes) + tables).encode("utf-8")).hexdigest()
    body = f"""<h1>Review / Prüfung</h1>
<p>Work alone / Allein prüfen. <a href="protocol.html" target="_blank" rel="noopener">Protocol / Protokoll</a></p>
<nav>
<button id="prev" type="button">Previous / Zurück</button>
<label>Panel <select id="panel">{''.join(f'<option>{code}</option>' for code in codes)}</select></label>
<button id="next" type="button">Next / Weiter</button>
<button id="export" type="button">Export CSV / CSV speichern</button>
</nav>
<p id="status" role="status"></p>
<form id="answer">
<label>Category / Kategorie <select id="category" required>{options(categories)}</select></label>
<label>Reason for artefact / Grund für Artefakt <select id="reason">{options(reasons)}</select></label>
<label>Specify other reason / Anderen Grund angeben <input id="other_reason"></label>
<label>Confidence / Sicherheit <select id="confidence" required>{options(zip(CONFIDENCES, CONFIDENCES))}</select></label>
<label>Comment / Kommentar <textarea id="comment" rows="2"></textarea></label>
</form>
<img id="image" alt="Panel with light curves, event close-ups and scan angles">
{tables}
<noscript>Use answers.csv if scripting is disabled. / Falls Skripte deaktiviert sind, answers.csv verwenden.</noscript>
<script>
"use strict";
const codes = {json.dumps(codes)};
const storage = "panel-review-" + {json.dumps(namespace)};
const hasMeasurements = {json.dumps(measurements is not None)};
const fields = {json.dumps(ANSWER_FIELDS)};
const edit = fields.slice(1, -1);
""" + FORM_SCRIPT + """
</script>"""
    return page("Panel review / Panelprüfung", body)


FORM_SCRIPT = r"""
const el = id => document.getElementById(id);
let index = 0;
let records = {};
let storageOk = true;
let message = "";
try {
    const saved = JSON.parse(localStorage.getItem(storage));
    if (saved && saved.records && typeof saved.records === "object" && !Array.isArray(saved.records)) {
        records = saved.records;
        if (Number.isInteger(saved.index) && codes[saved.index]) index = saved.index;
    }
    persist();
} catch (_) {
    storageOk = false;
}
function persist() {
    try { localStorage.setItem(storage, JSON.stringify({index, records})); }
    catch (_) { storageOk = false; }
}
function complete(row) {
    return row && row.category && row.confidence &&
        (row.category !== "artefact" || row.reason &&
         (row.reason !== "other" || row.other_reason.trim()));
}
function status() {
    const done = codes.filter(code => complete(records[code])).length;
    const warning = storageOk ? "" :
        " Browser storage unavailable. Export before closing. / Browserspeicher nicht verfügbar. Vor dem Schließen die CSV speichern.";
    el("status").textContent = done + "/" + codes.length + " complete / fertig. " + message + warning;
}
function adjust() {
    const isArtefact = el("category").value === "artefact";
    el("reason").disabled = !isArtefact;
    el("reason").required = isArtefact;
    if (!isArtefact) el("reason").value = "";
    const isOther = isArtefact && el("reason").value === "other";
    el("other_reason").disabled = !isOther;
    el("other_reason").required = isOther;
    if (!isOther) el("other_reason").value = "";
}
function save() {
    adjust();
    records[codes[index]] = Object.fromEntries(edit.map(key => [key, el(key).value]));
    message = "";
    persist();
    status();
}
function show() {
    el("answer").hidden = !codes.length;
    el("image").hidden = !codes.length;
    el("prev").disabled = index === 0;
    el("next").disabled = index + 1 >= codes.length;
    el("export").disabled = !codes.length;
    if (hasMeasurements) {
        codes.forEach((code, position) => { el("measurements-" + code).hidden = position !== index; });
    }
    if (codes.length) {
        const code = codes[index];
        el("panel").value = code;
        el("image").src = code + ".png";
        const row = records[code] || {};
        for (const key of edit) el(key).value = row[key] || "";
        adjust();
    }
    persist();
    status();
}
function go(position) {
    save();
    index = position;
    show();
}
for (const key of edit) el(key).addEventListener("input", save);
el("answer").addEventListener("submit", event => event.preventDefault());
el("prev").onclick = () => go(index - 1);
el("next").onclick = () => go(index + 1);
el("panel").onchange = () => go(codes.indexOf(el("panel").value));
el("export").onclick = () => {
    save();
    if (!codes.every(code => complete(records[code]))) {
        message = "Finish every answer before export. / Vor dem Export alle Antworten ausfüllen.";
        status();
        return;
    }
    const quote = value => '"' + value.replaceAll('"', '""') + '"';
    const lines = [fields.join(",")];
    for (const code of codes) {
        lines.push(fields.map(key => quote(key === "code" ? code : records[code][key] || "")).join(","));
    }
    const url = URL.createObjectURL(new Blob([lines.join("\r\n") + "\r\n"], {type: "text/csv;charset=utf-8"}));
    const link = document.createElement("a");
    link.href = url;
    link.download = "review-answers.csv";
    document.body.append(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
};
show();
"""


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n", encoding="utf-8", newline="\n")


def mixed_sample(data, population, draw):
    # Keep private sampling fields on this side of the renderer. The same
    # opaque codes, PNG bytes and validated measurements go to both reviewers.
    from . import ai_items

    packets = data / "ai_items_packets"
    key_path = data / "ai_items_key" / "key.parquet"
    ai_items.check_packet_leaks(packets, key_path)
    key = ai_items.read(key_path.parent, key_path.stem,
                        {"item_id": S, "source_id": I, "item_type": S})
    by_source = ai_items.by_source(key)
    if (any(row["item_type"] not in {"candidate", *CONTROL_SIZES} for row in key)
            or {row["source_id"] for row in key if row["item_type"] == "candidate"} != set(population)):
        raise ValueError("AI item roster does not match the human review population")
    rng = np.random.default_rng(CONTROL_DRAW_SEED)
    selected = [by_source[source_id]["item_id"] for source_id in draw]
    for kind, size in CONTROL_SIZES.items():
        selected.extend(ai_items.draw([row["item_id"] for row in key if row["item_type"] == kind], size, rng))
    order = np.random.default_rng(MIXED_ORDER_SEED).permutation(selected).tolist()
    by_code = {row["item_id"]: row for row in key}
    mapping = [dict(code=code, source_id=str(by_code[code]["source_id"]),
                    item_type=by_code[code]["item_type"]) for code in order]
    counts = Counter(row["item_type"] for row in mapping)
    measurements = {code: ai_items.check_facts((packets / code / "facts.json").read_bytes()) for code in order}
    return order, mapping, measurements, {
        "control_draw_seed": CONTROL_DRAW_SEED, "mixed_order_seed": MIXED_ORDER_SEED,
        "control_shortfalls": {kind: size - counts[kind] for kind, size in CONTROL_SIZES.items()},
    }


def shuffled(population, seed):
    if type(seed) is not int or not 0 <= seed < SEED_LIMIT:
        raise ValueError("The review seed must be an unsigned 128-bit integer")
    return np.random.default_rng(seed).permutation(np.array(population, dtype=np.int64)).tolist()


def parse_seed(value):
    if (type(value) is not str or re.fullmatch(r"0|[1-9][0-9]{0,38}", value) is None
            or int(value) >= SEED_LIMIT):
        raise ValueError("The review seed must be a canonical unsigned 128-bit decimal string")
    return int(value)


def mapping_for(draw):
    return [dict(code=code_for(index), source_id=str(sid)) for index, sid in enumerate(draw, 1)]


def population_hash(population):
    return hashlib.sha256("".join(f"{sid}\n" for sid in population).encode("ascii")).hexdigest()


def build(data, *, seed=None, dr4_dir=None, legacy_kit=None):
    manifest = require_run_manifest(data)
    is_probe = manifest["run_class"] == MANIFEST_RUN_CLASS_PROBE
    kit, private = data / "kit", data / "kit_key"
    if any(path.exists() or path.is_symlink() for path in (kit, private)):
        raise FileExistsError("kit and kit_key must not already exist")
    totals, details = {}, {}
    if legacy_kit is None:
        diagnostic = data / "kit_unresolved"
        if diagnostic.exists() or diagnostic.is_symlink():
            raise FileExistsError("kit_unresolved already exists; use a fresh output directory")
        try:
            population, totals, details = audit_shortlist(data, dr4_dir)
        except UnresolvedShortlist as exc:
            # atomic-publication: diagnostic
            with TemporaryDirectory(dir=diagnostic.parent) as stage:
                owner = Path(stage) / "kit_unresolved"
                owner.mkdir(mode=0o700)
                write_json(owner / "unresolved.json", exc.audit)
                owner.rename(diagnostic)
            raise
        seed = secrets.randbits(128) if seed is None else seed
        draw = shuffled(population, seed)
    else:
        if legacy_kit not in ("measurement", "ai-mixed") or seed is not None or dr4_dir is not None:
            raise ValueError("Legacy kit requires an explicit mode, without a seed or DR4 evidence override")
        population, draw = sample_population(data / "tables/classes.parquet", data_root=data)
        seed = REVIEW_SEED
    mixed = legacy_kit == "ai-mixed"
    if mixed:
        packets, key_dir = data / "ai_items_packets", data / "ai_items_key"
        if not (packets.is_dir() and key_dir.is_dir()):
            raise ValueError("Mixed review requires both ai_items_packets and ai_items_key")
        codes, mapping, measurements, mixed_metadata = mixed_sample(data, population, draw)
    else:
        panels = list(panel_data(data, draw)) if draw else []
        mapping = mapping_for(draw)
        codes = [row["code"] for row in mapping]
        measurements, mixed_metadata = None, {}
    # atomic-publication: kit
    with TemporaryDirectory(dir=kit.parent) as stage:
        reviewed = Path(stage) / "kit"
        owner = Path(stage) / "kit_key"
        reviewed.mkdir()
        owner.mkdir(mode=0o700)
        if mixed:
            for code in codes:
                (reviewed / f"{code}.png").write_bytes((packets / code / "panel.png").read_bytes())
        else:
            for code, panel in zip(codes, panels, strict=True):
                draw_panel(reviewed / f"{code}.png", code, *panel)
        panel_hashes = [sha256_file(reviewed / f"{code}.png") for code in codes]
        (reviewed / "protocol.html").write_text(protocol_page(), encoding="utf-8", newline="\n")
        (reviewed / "review.html").write_text(
            review_page(codes, panel_hashes, measurements), encoding="utf-8", newline="\n")
        (reviewed / "README.txt").write_text(README_TEXT, encoding="utf-8", newline="\n")
        with (reviewed / "answers.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\n")
            writer.writerow(ANSWER_FIELDS)
            writer.writerows((code, *[""] * (len(ANSWER_FIELDS) - 1)) for code in codes)
        if is_probe:
            write_run_manifest(reviewed, RUN_CLASS_PROBE, commit_sha=manifest["commit_sha"], hash_files=True)
        hashes = {path.name: sha256_file(path) for path in sorted(reviewed.iterdir())}
        key = {
            "seed": str(seed) if legacy_kit is None else seed,
            "population_size": len(population), "numpy_version": np.__version__,
            "population_sha256": population_hash(population),
            "mapping": mapping, **mixed_metadata,
            "kit_sha256": hashes,
        }
        size = {"mode": SELF_REVIEW, "shortlist_size": len(draw)} if legacy_kit is None else {"sample_size": len(draw)}
        if legacy_kit is None:
            key.update(mode=SELF_REVIEW, **totals, **details)
        write_json(owner / "key.json", key)
        write_json(owner / "summary.json", {
            "population_size": len(population), **size, "kit_files": len(hashes),
            "panels": len(codes), **mixed_metadata, **totals,
            **({"run_class": MANIFEST_RUN_CLASS_PROBE} if is_probe else {}),
        })
        if is_probe:
            write_run_manifest(owner, RUN_CLASS_PROBE, commit_sha=manifest["commit_sha"], hash_files=True)
        for path in [*reviewed.iterdir(), reviewed]:
            os.utime(path, ns=(KIT_TIMESTAMP_NS, KIT_TIMESTAMP_NS))
        owner.rename(private)
        reviewed.rename(kit)


def check_self_review(data, dr4_dir=None):
    """Reopen the private key and every blinded file before release staging."""
    manifest = require_run_manifest(data)
    is_probe = manifest["run_class"] == MANIFEST_RUN_CLASS_PROBE
    population, totals, details = audit_shortlist(data, dr4_dir)
    private = data / "kit_key"
    if private.is_symlink() or private.stat().st_mode & 0o777 != 0o700:
        raise ValueError("Self-review key directory must be private (mode 0700)")
    key = json_object((private / "key.json").read_bytes())
    if set(key) != {
        "mode", "seed", "population_size", "numpy_version", "population_sha256", "mapping", "kit_sha256",
        *totals, *details,
    } or key["mode"] != SELF_REVIEW:
        raise ValueError("Expected a self-review shortlist key")
    audit = totals | details
    if json.dumps({name: key[name] for name in audit}, sort_keys=True) != json.dumps(audit, sort_keys=True):
        raise ValueError("Shortlist key does not match the roster audit")
    seed = parse_seed(key["seed"])
    if (type(key["population_size"]) is not int or key["population_size"] != len(population)
            or key["numpy_version"] != np.__version__ or key["population_sha256"] != population_hash(population)
            or key["mapping"] != mapping_for(shuffled(population, seed))):
        raise ValueError("Shortlist key does not match the population and recorded shuffle")
    codes = [row["code"] for row in key["mapping"]]
    folder = data / "kit"
    expected = {*KIT_SUPPORT, *(f"{code}.png" for code in codes), *((RUN_MANIFEST_NAME,) if is_probe else ())}
    hashes = key["kit_sha256"]
    if (folder.is_symlink() or not isinstance(hashes, dict) or hashes.keys() != expected
            or {path.name for path in folder.iterdir()} != expected):
        raise ValueError("Unexpected self-review kit file set")
    summary = json_object((private / "summary.json").read_bytes())
    expected_summary = {"mode": SELF_REVIEW, "population_size": len(population), "shortlist_size": len(codes),
                        "kit_files": len(expected), "panels": len(codes), **totals,
                        **({"run_class": MANIFEST_RUN_CLASS_PROBE} if is_probe else {})}
    if json.dumps(summary, sort_keys=True) != json.dumps(expected_summary, sort_keys=True):
        raise ValueError("Shortlist summary does not match the roster audit and kit counts")
    if is_probe:
        for stamp_dir in (folder, private):
            stamp_path = stamp_dir / RUN_MANIFEST_NAME
            if stamp_path.is_symlink() or not stamp_path.is_file():
                raise ValueError(f"PROBE kit directory missing {RUN_MANIFEST_NAME}: {stamp_dir}")
            if parse_run_manifest(stamp_path.read_bytes())["run_class"] != MANIFEST_RUN_CLASS_PROBE:
                raise ValueError(f"PROBE kit manifest does not carry {MANIFEST_RUN_CLASS_PROBE}: {stamp_path}")
    for name in sorted(expected):
        path = folder / name
        if path.is_symlink() or not path.is_file() or sha256_file(path) != hashes[name]:
            raise ValueError(f"Self-review kit file hash mismatch for {name}")
    with (folder / "answers.csv").open(encoding="utf-8", newline="") as stream:
        if list(csv.reader(stream, strict=True)) != [list(ANSWER_FIELDS), *(
            [code, *[""] * (len(ANSWER_FIELDS) - 1)] for code in codes
        )]:
            raise ValueError("Self-review answers must contain only neutral codes and blank fields")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--mode", choices=(SELF_REVIEW,), default=SELF_REVIEW)
    parser.add_argument("--seed", type=parse_seed, help="Replay the recorded private decimal seed")
    parser.add_argument("--dr4-dir", type=Path, help="Local verified novelty output; defaults to D/novelty_dr4")
    mode.add_argument("--legacy-kit", choices=("measurement", "ai-mixed"), help="Historical modes only")
    args = parser.parse_args(argv)
    try:
        build(args.data, seed=args.seed, dr4_dir=args.dr4_dir, legacy_kit=args.legacy_kit)
    except (OSError, ValueError) as exc:
        parser.exit(2, f"Review kit: {exc}\n")
