"""Offline ATLAS worklist export and receipt-checked descriptive table ingestion."""

if __name__ == "__main__":
    from cloud.atlas_tables import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import re
from statistics import median
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import candidates as roster_mod, config, events as gaia_events, fetch_esa, fetch_routed, shortlist_scope
from cat1.archival import run, schema as s
from cat1.archival.adapters.atlas import BANDS, EPOCHS, OUTSIDE_RANGE, SURVEY
from cat1.atlas_shortlist import DR4_COUNTS, selection
from cat1.novelty_dr4 import ke_calibration_from_manifest
from cloud import atlas_job as job
from cloud.archival_job import Asset, FIELD_COLUMNS, pin, read_json
from cloud.shards import sha
from tools.backup_upload import release_prefix
from tools.run_class import require_release_manifest

ROSTER = pa.schema([("source_id", s.I), ("ra", s.F), ("dec", s.F)])
ASSETS = dict(events="events.parquet", gaia_fields="gaia_fields.parquet", gaia_fields_receipt="gaia_fields_receipt.json")
DR4_COUNT = re.compile(r"dr4_([a-z][a-z0-9_]*)_match_count")
INVENTORY_FLAGS = ("dr4_inventory_complete", "dr4_vari_classifier_pruned")
TABLE = "atlas_descriptive.parquet"
ATLAS_STATUSES = ("COMPLETE", "FAILED", "STRANDED", "NOT_RUN")
METRICS = {
    "footprint": (s.S, "none"), "sensitivity_state": (s.S, "none"),
    "delivered_epochs": (s.I, "count"), "good_epochs": (s.I, "count"),
    "outside_requested_epochs": (s.I, "count"), "span_days": (s.F, "d"), "good_span_days": (s.F, "d"),
}
NATIVE_METRICS = {"native_finite_flux_epochs": (s.I, "count"), "native_median_diff_flux_ujy": (s.F, "uJy")}
DESCRIPTIVE = pa.schema([*s.fields((("source_id", s.I), ("atlas_band", s.S), ("atlas_status", s.S))),
                         *(pa.field(f"atlas_{name}", typ, metadata={"unit": unit})
                           for name, (typ, unit) in (METRICS | NATIVE_METRICS).items()),
                         pa.field("atlas_missing_reason", s.S)])


def rows(path, fields):
    with pq.ParquetFile(path) as file:
        schema = file.schema_arrow
        for name, typ in fields.items():
            if schema.names.count(name) != 1 or schema.field(name).type != typ:
                raise ValueError(f"Missing, ambiguous or mistyped {name} in {path}")
        return file.read(columns=list(fields)).to_pylist()


def by_source(path, **fields):
    result = {}
    for row in rows(path, {"source_id": s.I, **fields}):
        sid = s.source_id(row["source_id"])
        if sid in result:
            raise ValueError(f"Duplicate source in {path}")
        result[sid] = row
    return result


CLASS_SIGN_COLUMNS = ("event_sign", "sign_source", "claim_sign_disagreement")


def verified_classes(data, *, fc4_external_roster_go=None):
    """Shared ATT(a) external shortlist selector: Tier A only (fixed Tier A + verified non-fixed Tier A when go is True)."""
    class_rows = shortlist_scope.read_shortlist_classes(
        data / "tables/classes.parquet",
        data_root=data,
        require_sign_columns=True,
        external_roster=True,
        fc4_external_roster_go=fc4_external_roster_go,
    )
    return {row["source_id"]: row for row in class_rows}


def dr4_count_columns(manifest, schema):
    if not isinstance(manifest, dict) or any(type(manifest.get(flag)) is not bool for flag in INVENTORY_FLAGS):
        raise ValueError("Invalid DR4 inventory flags in manifest")
    outside = manifest.get("research_tables_outside_inventory", [])
    if (not isinstance(outside, list) or any(not isinstance(name, str) or name not in DR4_COUNTS for name in outside)
            or len(set(outside)) != len(outside) or (outside and manifest["dr4_inventory_complete"])):
        raise ValueError("Invalid DR4 tables outside inventory in manifest")
    inventory = manifest.get("dr4", {})
    if (not isinstance(inventory, dict) or any(not re.fullmatch(r"[a-z][a-z0-9_]*", name) for name in inventory)
            or inventory.keys() & set(outside)):
        raise ValueError("Invalid DR4 table inventory in manifest")
    counts = DR4_COUNTS | {name: f"dr4_{name}_match_count" for name in inventory}
    counts.update({match[1]: column for column in schema.names if (match := DR4_COUNT.fullmatch(column))})
    omitted = {counts[name] for name in outside if counts[name] not in schema.names}
    return counts, omitted


def build_inputs(data, novelty, *, fc4_external_roster_go=None, return_origin_counts=False, return_not_sent=False):
    if type(return_origin_counts) is not bool:
        raise ValueError(f"return_origin_counts must be bool, got {return_origin_counts!r}")
    if type(return_not_sent) is not bool:
        raise ValueError(f"return_not_sent must be bool, got {return_not_sent!r}")
    allow_external = shortlist_scope.resolve_external_roster_go(fc4_external_roster_go)
    admitted_all, all_verified_ids = shortlist_scope.read_shortlist_selection(
        data / "tables/classes.parquet", data_root=data, require_sign_columns=True,
    )
    admitted_all_ids = {row["source_id"] for row in admitted_all}
    all_fixed_rows, _ = shortlist_scope.partition_by_origin(admitted_all)
    all_fixed_by_sid = {row["source_id"]: row for row in all_fixed_rows}
    admitted, not_sent, ext_verified_ids = shortlist_scope.read_external_roster_selection(
        data / "tables/classes.parquet",
        data_root=data,
        require_sign_columns=True,
        fc4_external_roster_go=allow_external,
    )
    if ext_verified_ids != all_verified_ids:
        raise ValueError("Verified class rosters disagree across shortlist readers")
    fixed_rows, non_fixed_rows = shortlist_scope.partition_by_origin(admitted)
    not_sent.sort(key=lambda row: row["source_id"])
    fixed_ids = {row["source_id"] for row in fixed_rows}
    non_fixed_ids = [row["source_id"] for row in non_fixed_rows]
    classes = {row["source_id"]: row for row in admitted}
    candidate_path = data / "candidates/candidates.parquet"
    marks_path = data / "events/marked.parquet"
    candidates = by_source(candidate_path, event_id=s.S, event_sign=s.S, sign_source=s.S, claim_sign_disagreement=s.B)
    all_cand_ids, fixed_cand_ids = roster_mod.read_roster_sets(candidate_path)
    summaries = by_source(data / "events/sources.parquet", n_distinct_scans=s.I, n_marked=s.I,
                          t_first_marked=s.F, t_last_marked=s.F, g_event_depth=s.F)
    manifest_path = novelty / "manifest.json"
    evidence_path = novelty / "candidate_events.parquet"
    manifest = read_json(manifest_path)
    manifest_digest = sha(manifest_path).encode()
    evidence_bytes = evidence_path.read_bytes()
    evidence_file = BytesIO(evidence_bytes)
    schema = pq.read_schema(evidence_file)
    if (schema.metadata or {}).get(b"input_contract") != manifest_digest:
        raise ValueError("DR4 candidate events do not match their input contract")
    count_columns, omitted = dr4_count_columns(manifest, schema)
    evidence_file.seek(0)
    cand_evidence = by_source(evidence_file, event_id=s.S, novelty_class=s.S, eb_explanation_status=s.S,
                              dr4_inventory_complete=s.B, dr4_vari_classifier_pruned=s.B,
                              **({"eb_prediction_status": s.S} if "eb_prediction_status" in schema.names else {}),
                              **{column: s.I for column in count_columns.values() if column not in omitted})
    roster_ok = all_cand_ids == set(candidates)
    if roster_ok:
        try:
            roster_mod.verify_tiers_roster_match(all_cand_ids, fixed_cand_ids, all_fixed_rows, all_verified_ids)
        except ValueError:
            roster_ok = False
    if (not roster_ok
            or not (classes.keys() <= summaries.keys() <= all_verified_ids)
            or not (candidates.keys() <= cand_evidence.keys() <= (candidates.keys() | admitted_all_ids))):
        raise ValueError("Classes, candidates, event summaries and DR4 evidence have different rosters")
    if type(manifest.get("candidate_rows")) is not int or manifest["candidate_rows"] != len(cand_evidence):
        raise ValueError("DR4 manifest does not describe the candidate roster count")

    for sid, cls_row in all_fixed_by_sid.items():
        candidate = candidates[sid]
        if (cls_row["event_sign"] != candidate["event_sign"]
                or cls_row["sign_source"] != candidate["sign_source"]
                or type(candidate["claim_sign_disagreement"]) is not bool
                or cls_row["claim_sign_disagreement"] is not candidate["claim_sign_disagreement"]):
            raise ValueError("tables/classes.parquet and candidates.parquet disagree on event sign provenance")
        dr4_fixed = cand_evidence[sid]
        if candidate["event_id"] != dr4_fixed["event_id"]:
            raise ValueError("DR4 candidate evidence and rebuild have different event IDs")
        for flag in INVENTORY_FLAGS:
            if dr4_fixed[flag] is not manifest[flag]:
                raise ValueError(f"DR4 candidate evidence and manifest disagree on {flag}")

    event_ids = {sid: row["event_id"] for sid, row in candidates.items() if sid in classes}
    evidence = {sid: cand_evidence[sid] for sid in fixed_ids}
    for sid in non_fixed_ids:
        if sid in cand_evidence:
            evidence[sid] = cand_evidence[sid]
    from_campaign = set()
    if non_fixed_ids:
        nf_meta = shortlist_scope.verified_tiers_metadata(data, non_fixed_ids)
        for sid in non_fixed_ids:
            eid = nf_meta[sid]["event_id"]
            if not s.text(eid):
                raise ValueError("Non-fixed Tier A source lacks a verified event_id")
            if sid in candidates and candidates[sid]["event_id"] != eid:
                raise ValueError("DR4 candidate evidence and rebuild have different event IDs")
            event_ids[sid] = eid
        missing_nf = [sid for sid in non_fixed_ids if sid not in evidence]
        if missing_nf:
            campaign_path = novelty / "campaign_events.parquet"
            if not campaign_path.is_file():
                raise ValueError("Classes, candidates, event summaries and DR4 evidence have different rosters")
            camp_file = BytesIO(campaign_path.read_bytes())
            camp_schema = pq.read_schema(camp_file)
            if (camp_schema.metadata or {}).get(b"input_contract") != manifest_digest:
                raise ValueError("DR4 campaign events do not match their input contract")
            camp_file.seek(0)
            camp_fields = {
                "source_id": s.I, "event_id": s.S, "novelty_class": s.S, "eb_explanation_status": s.S,
                "dr4_inventory_complete": s.B, "dr4_vari_classifier_pruned": s.B,
                **({"eb_prediction_status": s.S} if "eb_prediction_status" in camp_schema.names else {}),
                **{column: s.I for column in count_columns.values() if column not in omitted},
            }
            camp_by_key = {}
            for row in rows(camp_file, camp_fields):
                key = (s.source_id(row["source_id"]), row["event_id"])
                if key in camp_by_key:
                    raise ValueError(f"Duplicate source/event in {campaign_path}")
                camp_by_key[key] = row
            for sid in missing_nf:
                key = (sid, event_ids[sid])
                if key not in camp_by_key:
                    raise ValueError("Classes, candidates, event summaries and DR4 evidence have different rosters")
                evidence[sid] = camp_by_key[key]
                from_campaign.add(sid)
    if not (classes.keys() <= evidence.keys() <= (candidates.keys() | classes.keys())):
        raise ValueError("Classes, candidates, event summaries and DR4 evidence have different rosters")

    eb_pins = manifest.get("candidate_event_inputs")
    eb_inputs_verified = bool(eb_pins) and eb_pins == {
        "windows_sha256": sha(candidate_path), "marks_sha256": sha(marks_path)}
    nf_pins = manifest.get("non_fixed_event_inputs")
    nf_eb_inputs_verified = bool(from_campaign) and bool(nf_pins) and nf_pins == {
        "tiers_sha256": sha(data / "tiers/tiers.parquet"),
        "tiers_sha256sums_sha256": sha(data / "tiers/SHA256SUMS"),
        "marks_sha256": sha(marks_path),
    }

    calibration = ke_calibration_from_manifest(manifest, data=data, candidate_roster=candidate_path, novelty=novelty,
                                               evidence_sha256=hashlib.sha256(evidence_bytes).hexdigest())
    decisions = Counter()
    for rec in not_sent:
        decisions[rec["reason"]] += 1
    selected = []
    for sid in sorted(classes):
        dr4 = evidence[sid] | dict.fromkeys(omitted)
        if event_ids[sid] != dr4["event_id"]:
            raise ValueError("DR4 candidate evidence and rebuild have different event IDs")
        for flag in INVENTORY_FLAGS:
            if dr4[flag] is not manifest[flag]:
                raise ValueError(f"DR4 candidate evidence and manifest disagree on {flag}")
        cls_row = classes[sid]
        decision = selection(
            cls_row["candidate_class"], cls_row["event_sign"],
            summaries[sid]["n_distinct_scans"], dr4,
            sign_source=cls_row["sign_source"],
            claim_sign_disagreement=cls_row["claim_sign_disagreement"],
            eb_inputs_verified=nf_eb_inputs_verified if sid in from_campaign else eb_inputs_verified,
            calibration=calibration, count_columns=count_columns,
        )
        decisions[decision] += 1
        if decision == "SELECTED":
            selected.append(sid)
        else:
            if decision not in shortlist_scope.TIER_A_SELECTION_NOT_SENT_REASONS:
                raise ValueError(f"Unsupported Tier A selection decision for not-sent.parquet: {decision!r}")
            not_sent.append(shortlist_scope.make_not_sent_record(cls_row, decision, label="tables/classes.parquet"))
    not_sent.sort(key=lambda row: row["source_id"])
    shortlist_scope.check_external_roster_coverage(selected, not_sent, all_verified_ids, label="build_inputs")

    positions = by_source(data / "esa/source.parquet", ra=s.F, dec=s.F)
    fields = rows(data / "esa/field.parquet", {name: s.I if name.endswith("source_id") else s.F
                                              for name in FIELD_COLUMNS})
    field_targets = {row["target_source_id"] for row in fields}
    if all_cand_ids != fixed_cand_ids and (data / "esa/log.parquet").is_file():
        log_source_ids = {
            row["source_id"]
            for row in fetch_esa.read_input(data / "esa/log.parquet", [("source_id", s.I)],
                                            filters=[("product", "=", "source")])
        }
        log_field_ids = {
            row["source_id"]
            for row in fetch_esa.read_input(data / "esa/log.parquet", [("source_id", s.I)],
                                            filters=[("product", "=", "field")])
        }
        source_roster = log_source_ids if classes.keys() <= log_source_ids <= all_verified_ids else set(classes)
        field_roster = log_field_ids if classes.keys() <= log_field_ids <= all_verified_ids else set(classes)
    elif all_cand_ids != fixed_cand_ids:
        source_roster = all_cand_ids
        field_roster = all_cand_ids
    else:
        source_roster = set(positions) if classes.keys() <= set(positions) <= admitted_all_ids else set(classes)
        field_roster = field_targets if classes.keys() <= field_targets <= admitted_all_ids else set(classes)
    fetch_routed.candidate_receipts(data, "source", list(positions.values()), source_roster)
    fetch_routed.candidate_receipts(data, "field", fields, field_roster, id_key="target_source_id")
    chosen = set(selected)
    marks, fields = marked_times(data, chosen), [row for row in fields if row["target_source_id"] in chosen]
    roster, events = [], []
    for sid in selected:
        position = positions.get(sid)
        event_id = event_ids[sid]
        if position is None or not s.position(position["ra"], position["dec"]) or not s.text(event_id):
            raise ValueError("Selected source lacks fixed ESA coordinates or a candidate event ID")
        event = summaries[sid]
        times = sorted(marks[sid])
        if (not times or len(times) != event["n_marked"] or len(set(times)) != len(times)
                or times[0] != event["t_first_marked"] or times[-1] != event["t_last_marked"]
                or max(gaia_events.scan_indices(times)) != event["n_distinct_scans"]):
            raise ValueError("Selected candidate event summary does not match its Gaia marks")
        depth = event["g_event_depth"]
        if depth is not None and not s.finite(depth):
            raise ValueError("Nonfinite Gaia event depth")
        roster.append(position)
        events.append(dict(position, event_id=event_id, marked_times_gaia=times, sign="dip",
                           depth=depth if s.positive(depth) else None))
    fields.sort(key=lambda row: (row["target_source_id"], row["source_id"]))
    if return_origin_counts or return_not_sent:
        origin_counts = {
            "inputs": shortlist_scope.count_by_origin(admitted),
            "selected": shortlist_scope.count_by_origin([classes[sid] for sid in selected]),
        }
        if return_origin_counts and return_not_sent:
            return roster, events, fields, decisions, origin_counts, not_sent
        if return_origin_counts:
            return roster, events, fields, decisions, origin_counts
        return roster, events, fields, decisions, not_sent
    return roster, events, fields, decisions


def marked_times(data, chosen):
    marks, keys = defaultdict(list), set()
    for row in rows(data / "events/marked.parquet", dict(source_id=s.I, transit_id=s.I, g_time=s.F, origin=s.S)):
        sid = s.source_id(row["source_id"])
        if sid not in chosen:
            continue
        key = sid, s.source_id(row["transit_id"])
        if key in keys or not s.finite(row["g_time"]) or row["origin"] != "bucket":
            raise ValueError("Duplicate, nonfinite or non-bucket Gaia mark for a selected source")
        keys.add(key)
        marks[sid].append(row["g_time"])
    return marks


def export(data, novelty, out, asset_prefix, retrieved_utc, *, fc4_external_roster_go=None):
    allow_external = shortlist_scope.resolve_external_roster_go(fc4_external_roster_go)
    require_release_manifest(data)
    # Launcher cleanup can upload WORK_OUT even when a command was intended to be offline.
    if out.resolve().is_relative_to(Path(os.environ.get("WORK_OUT") or "/work/out").resolve()):
        raise ValueError("ATLAS export must stay outside the launcher's automatic upload directory")
    if out.exists() or out.is_symlink():
        raise ValueError("ATLAS export requires a new output directory")
    prefix = release_prefix(asset_prefix)
    roster, events, fields, decisions, origin_counts, all_not_sent = build_inputs(
        data, novelty, fc4_external_roster_go=allow_external, return_origin_counts=True, return_not_sent=True,
    )
    not_sent = sorted(all_not_sent, key=lambda row: row["source_id"])
    go_record = (
        dict(shortlist_scope.FC4_EXTERNAL_ROSTER_GO_RECORD)
        if fc4_external_roster_go is None and allow_external
        else None
    )
    not_sent_by_reason = shortlist_scope.count_not_sent_by_reason(not_sent)
    not_sent_by_origin = shortlist_scope.count_by_origin(not_sent)
    # atomic-publication: out
    with TemporaryDirectory(prefix=".atlas-export-", dir=out.parent) as temp:
        stage = Path(temp) / "bundle"
        stage.mkdir(mode=0o700)
        pq.write_table(pa.Table.from_pylist(roster, schema=ROSTER), stage / "short-list.parquet")
        pq.write_table(
            pa.Table.from_pylist(not_sent, schema=shortlist_scope.not_sent_schema()),
            stage / "not-sent.parquet",
        )
        pq.write_table(pa.Table.from_pylist(events, schema=run.EVENTS), stage / ASSETS["events"])
        field_schema = pa.schema([(name, s.I if name.endswith("source_id") else s.F) for name in FIELD_COLUMNS])
        pq.write_table(pa.Table.from_pylist(fields, schema=field_schema), stage / ASSETS["gaia_fields"])
        (stage / ASSETS["gaia_fields_receipt"]).write_bytes(job.encode(dict(
            status="COMPLETE", field_sha256=sha(stage / ASSETS["gaia_fields"]), rows=len(fields),
            radius_arcsec=fetch_esa.FIELD_RADIUS_DEG * 3600)))
        context = {role: dict(uri=f"{prefix}/{name}", sha256=sha(stage / name), retrieved_utc=retrieved_utc)
                   for role, name in ASSETS.items()}
        (stage / "context.json").write_bytes(job.encode(context))
        pins = {name: sha(stage / name) for name in ("short-list.parquet", "not-sent.parquet", "context.json")}
        stars = job.shortlist(stage / "short-list.parquet", pins["short-list.parquet"])
        ns_checked = not_sent_roster(stage / "not-sent.parquet", pins["not-sent.parquet"])
        shortlist_scope.check_external_roster_coverage(
            [star.source_id for star in stars],
            ns_checked,
            [row["source_id"] for row in roster] + [row["source_id"] for row in not_sent],
            label="export",
        )
        if len(stars) + len(ns_checked) != sum(decisions.values()):
            raise ValueError("ATLAS export short-list.parquet and not-sent.parquet do not cover all decisions")
        # Exercise the worker's exact context validator against local bytes only.
        local = {Asset.parse(context[role]).uri: stage / name for role, name in ASSETS.items()}

        class LocalAssets:
            def download(self, uri, path):
                path.write_bytes(local[uri].read_bytes())

        grouped, cones, _, _ = job.context(stage / "context.json", pins["context.json"], LocalAssets(), stars, Path(temp))
        if grouped.keys() != cones.keys():
            raise ValueError("Selected source lacks a complete ESA GaiaSource cone")
        receipt = dict(inputs={"tables/classes.parquet": sum(decisions.values())},
                       inputs_by_origin=origin_counts["inputs"],
                       decisions=dict(decisions),
                       not_sent_by_reason=not_sent_by_reason,
                       not_sent_by_origin=not_sent_by_origin,
                       att_external_roster_record=dict(shortlist_scope.ATT_EXTERNAL_ROSTER_RECORD),
                       fc4_external_roster_go=allow_external,
                       fc4_external_roster_go_record=go_record,
                       outputs={"short-list.parquet": len(stars), "not-sent.parquet": len(not_sent),
                                "events.parquet": sum(map(len, grouped.values())),
                                "gaia_fields.parquet": sum(1 + len(cone.neighbours) for cone in cones.values())},
                       short_list_by_origin=origin_counts["selected"],
                       sha256=pins)
        (stage / "export.json").write_bytes(job.encode(receipt))
        stage.rename(out)
    return receipt


def band_values(evidence, native):
    if not isinstance(evidence, dict) or not METRICS.keys() <= evidence.keys():
        raise ValueError("ATLAS band evidence lacks descriptive fields")
    delivered, good, outside = (evidence[key] for key in ("delivered_epochs", "good_epochs", "outside_requested_epochs"))
    if (any(type(n) is not int or not 0 <= n < 2**63 for n in (delivered, good, outside)) or good > delivered
            or evidence["footprint"] != ("YES" if delivered else "UNKNOWN") or len(native) != delivered):
        raise ValueError("Invalid ATLAS band counts or footprint")
    state = evidence["sensitivity_state"]
    allowed = ({"NO_COVERAGE"} if not delivered and not outside else
               {"INSUFFICIENT_SENSITIVITY", "SENSITIVITY_INPUTS_PRESENT"} if good else {"INSUFFICIENT_SENSITIVITY"})
    span, good_span = evidence["span_days"], evidence["good_span_days"]
    if (state not in allowed or any(v is not None and (not s.finite(v) or v < 0) for v in (span, good_span))
            or (good_span is None) != (good == 0) or (not delivered and span is not None)
            or (good_span is not None and (span is None or good_span > span))):
        raise ValueError("Invalid ATLAS band spans or sensitivity state")
    missing = []
    if span is None:
        missing.append("span_days: no usable time for a delivered in-range epoch")
    if good_span is None:
        missing.append("good_span_days: no quality-accepted in-range epoch")
    flux = [v for v in native if s.finite(v)]
    # Median of the native delivered values, not the normalized light curve or a Gaia dip depth.
    mid = median(flux) if flux else None
    if not s.finite(mid):
        mid = None
        missing.append("native_median_diff_flux_ujy: no finite in-range native flux median")
    return {f"atlas_{key}": evidence[key] for key in METRICS} | {
        "atlas_native_finite_flux_epochs": len(flux), "atlas_native_median_diff_flux_ujy": mid,
        "atlas_status": "COMPLETE", "atlas_missing_reason": "; ".join(missing) or None}


def target_bands(target, sid, run_digest):
    receipt = read_json(target / "complete.json")
    if (not isinstance(receipt, dict) or receipt.get("status") != "COMPLETE"
            or receipt.get("run_sha256") != run_digest or not isinstance(receipt.get("outputs"), dict)
            or set(receipt["outputs"]) != job.PRODUCTS or not isinstance(receipt.get("raw"), dict)):
        raise ValueError("ATLAS target receipt does not match the pinned run")
    pin(receipt["raw"].get("sha256"))
    inspected = {"provenance.parquet", "band_evidence.json", "native_epochs.parquet"}
    data = {}
    for name, digest in receipt["outputs"].items():
        if name in inspected:
            data[name] = job.exact_bytes(target / name, digest)
        elif pin(digest) != sha(target / name):
            raise ValueError("ATLAS target product checksum mismatch")
    provenance = s.checked(pq.read_table(BytesIO(data["provenance.parquet"])), run.PROVENANCE).to_pylist()
    if not provenance or {(r["source_id"], r["survey"]) for r in provenance} != {(sid, SURVEY)}:
        raise ValueError("ATLAS target provenance does not match the pinned roster ordinal")
    evidence = worker_json(data["band_evidence.json"])
    if (not isinstance(evidence, dict) or evidence.get("scope") != "DESCRIPTIVE_ONLY"
            or not isinstance(evidence.get("bands"), dict) or set(evidence["bands"]) != set(BANDS)):
        raise ValueError("ATLAS band evidence is not descriptive or lacks the expected bands")
    native = s.checked(pq.read_table(BytesIO(data["native_epochs.parquet"])), EPOCHS)
    flux = defaultdict(list)
    for row in native.select(["source_id", "band", "adapter_flags", "diff_ujy"]).to_pylist():
        if row["source_id"] != sid:
            raise ValueError("ATLAS native epoch does not match the pinned roster ordinal")
        if row["band"] in BANDS and not row["adapter_flags"] & OUTSIDE_RANGE:
            flux[row["band"]].append(row["diff_ujy"])
    return {band: band_values(evidence["bands"][band], flux[band]) for band in BANDS}


class _LocalStore:
    """Read-only local mirror adapter for cloud.atlas_job.terminal_marker."""

    def __init__(self, root):
        self.root = root

    def read(self, key):
        try:
            return (self.root / key).read_bytes(), {}
        except FileNotFoundError:
            return None


def _marker_names(target):
    if not target.exists():
        return []
    if not target.is_dir():
        raise job.JobError(f"ATLAS target path is not a directory: {target.name}")
    return sorted(
        p.name for p in target.iterdir()
        if p.name == "failed.json" or (p.name.startswith("cancelled-") and p.name.endswith(".json"))
    )


def _submitted_task(store, target_rel):
    pending = store.read(f"{target_rel}/submitted.json")
    if pending is None:
        return None
    try:
        doc = worker_json(pending[0])
        if not isinstance(doc, dict) or set(doc) != {"task"}:
            raise ValueError
        return job.stored_task(pending)
    except (ValueError, KeyError, TypeError, job.JobError):
        raise job.JobError(f"Invalid ATLAS submitted checkpoint for {target_rel}") from None


def _unresolved_intent(store, target, target_rel, ordinal):
    if not target.exists():
        return None
    intent_files = {p.name for p in target.iterdir() if p.name.startswith("intent")}
    if not intent_files:
        return None
    expected = (job.encode({"ordinal": ordinal}), {})
    valid_markers = ({job.encode({"http_status": status}) for status in job.NOT_QUEUED}
                     | {job.encode({"reason": job.DEADLINE_BEFORE_POST})})
    attempt, unresolved, seen = 0, None, set()
    while True:
        name = f"intent-{attempt:03d}.json"
        existing = store.read(f"{target_rel}/{name}")
        if existing is None:
            break
        seen.add(name)
        if existing != expected:
            raise job.JobError(f"Invalid ATLAS submission intent {name} for {target_rel}")
        marker_name = f"intent-{attempt:03d}.not_submitted.json"
        marker = store.read(f"{target_rel}/{marker_name}")
        if marker is None:
            unresolved = name
            break
        seen.add(marker_name)
        if marker[1] != {} or marker[0] not in valid_markers:
            raise job.JobError(f"Invalid ATLAS not-submitted marker {marker_name} for {target_rel}")
        attempt += 1
    if intent_files != seen:
        raise job.JobError(f"Unexpected or orphaned ATLAS submission intent for {target_rel}")
    return unresolved


def _target_outcome(store, run_dir, ordinal, sid, run_digest):
    target_rel = f"targets/{ordinal:06d}"
    target = run_dir / target_rel
    markers = _marker_names(target)
    if (target / "complete.json").exists():
        if markers:
            raise job.JobError(f"Conflicting ATLAS completion receipt and terminal marker for {target_rel}")
        try:
            return target_bands(target, sid, run_digest), None, None
        except FileNotFoundError:
            return {}, "NOT_RUN", "A receipted ATLAS target product is absent"
    task = _submitted_task(store, target_rel)
    if task is None:
        if markers:
            raise job.JobError(f"Orphaned ATLAS terminal marker without submitted.json for {target_rel}")
        unresolved = _unresolved_intent(store, target, target_rel, ordinal)
        if unresolved is not None:
            return {}, "STRANDED", f"ATLAS submission intent {unresolved} is unresolved (a POST may have reached ATLAS)"
        return {}, "NOT_RUN", "ATLAS target completion receipt is absent"
    if markers and (target / "raw.txt").exists():
        raise job.JobError(f"Conflicting ATLAS raw photometry and terminal marker for {target_rel} task {task}")
    marker = job.terminal_marker(store, target_rel, task)
    _, next_n = job._cancelled_markers(store, target_rel, task)
    allowed = {"failed.json", f"cancelled-{task}.json", *(f"cancelled-{task}-{n}.json" for n in range(1, next_n))}
    if any(name not in allowed for name in markers):
        raise job.JobError(f"Conflicting ATLAS terminal marker for {target_rel} task {task}")
    if marker is not None:
        if marker.get("reason") not in job.TERMINAL_REASONS:
            raise job.JobError(f"Unknown ATLAS terminal marker reason for {target_rel} task {task}")
        return {}, "FAILED", f"ATLAS task {task} terminated: {marker['reason']}"
    return {}, "STRANDED", f"ATLAS task {task} submitted without completion receipt or terminal marker"


def not_sent_roster(path, digest):
    """Read and validate the pinned ATT=(a) not-sent.parquet roster (fail closed)."""
    expected_schema = shortlist_scope.not_sent_schema()
    table = pq.read_table(BytesIO(job.exact_bytes(Path(path), digest)))
    if table.schema != expected_schema:
        raise ValueError("not-sent.parquet schema mismatch")
    rows_out = table.to_pylist()
    seen = set()
    for row in rows_out:
        shortlist_scope.validate_not_sent_record(row)
        sid = row["source_id"]
        if sid in seen:
            raise ValueError(f"Duplicate source_id in not-sent.parquet: {sid}")
        seen.add(sid)
    return rows_out


def ingest(out, roster_path, roster_digest, run_dir=None, run_digest=None, *, not_sent_path=None, not_sent_digest=None):
    """Use exact roster order and pinned local receipts, never a best-effort survey join."""
    stars = job.shortlist(roster_path, roster_digest)
    if (not_sent_path is None) != (not_sent_digest is None):
        raise ValueError("Supply both not-sent.parquet and its SHA-256 together")
    not_sent_rows = not_sent_roster(not_sent_path, not_sent_digest) if not_sent_path is not None else []
    if {row["source_id"] for row in not_sent_rows} & {star.source_id for star in stars}:
        raise ValueError("not-sent.parquet overlaps short-list.parquet")
    run_missing = "No ATLAS run was supplied"
    if run_dir is not None:
        pin(run_digest)
        try:
            identity = worker_json(job.exact_bytes(run_dir / "run.json", run_digest))
        except FileNotFoundError:
            run_missing = "ATLAS run.json is absent from the staged output"
        else:
            if (not isinstance(identity, dict) or identity.get("version") != 3
                    or identity.get("roster_sha256") != roster_digest):
                raise ValueError("ATLAS run does not match the pinned short list")
            run_missing = None
    elif run_digest is not None:
        raise ValueError("Supply the staged ATLAS run directory with its run SHA-256")

    store = _LocalStore(run_dir) if run_missing is None else None
    result = []
    for ordinal, star in enumerate(stars):
        if run_missing is not None:
            evidence, status, reason = {}, "NOT_RUN", run_missing
        else:
            evidence, status, reason = _target_outcome(store, run_dir, ordinal, star.source_id, run_digest)
        for band in BANDS:
            result.append(dict(source_id=star.source_id, atlas_band=band, **evidence.get(band, {
                "atlas_status": status, "atlas_missing_reason": reason})))
    for rec in not_sent_rows:
        for band in BANDS:
            result.append({
                "source_id": rec["source_id"],
                "atlas_band": band,
                "atlas_status": rec["status"],
                "atlas_missing_reason": rec["reason"],
            })
    table_path = out / TABLE
    out.mkdir(parents=True, exist_ok=True)
    # atomic-publication: table_path
    with TemporaryDirectory(prefix=".atlas-table-", dir=table_path.parent) as temp:
        staged = Path(temp) / TABLE
        table = pa.Table.from_pylist(result, schema=DESCRIPTIVE)
        pq.write_table(table, staged, compression="zstd")
        seen = pq.read_table(staged)
        if not seen.equals(table, check_metadata=True):
            raise ValueError("ATLAS output did not round-trip")
        table_path.hardlink_to(staged)
    summary = {TABLE: seen.num_rows, "short-list.parquet": len(stars),
               "atlas_status": dict(Counter(seen["atlas_status"].to_pylist()))}
    if not_sent_path is not None:
        summary["not-sent.parquet"] = len(not_sent_rows)
    return summary


def worker_json(data):
    # Worker output is canonical, so re-encoding also rejects duplicate keys.
    value = json.loads(data)
    if job.encode(value) != data:
        raise ValueError("ATLAS JSON is not canonical worker output")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    exporter = sub.add_parser("export")
    exporter.add_argument("--data", type=Path, required=True)
    exporter.add_argument("--novelty", type=Path, help="Default: DATA/novelty_dr4")
    exporter.add_argument("--out", type=Path, required=True)
    exporter.add_argument("--asset-prefix", required=True, help="Private URI prefix for context descriptors only")
    exporter.add_argument("--retrieved-utc", required=True, help="UTC timestamp for the staged input snapshot")
    ingest_parser = sub.add_parser("ingest")
    ingest_parser.add_argument("--out", type=Path, required=True, help="Directory for the separate descriptive table")
    ingest_parser.add_argument("--short-list", type=Path, required=True)
    ingest_parser.add_argument("--short-list-sha256", required=True)
    ingest_parser.add_argument("--run-dir", type=Path, help="Local copy of the exact ATLAS run prefix, if available")
    ingest_parser.add_argument("--run-sha256", help="Pinned SHA-256 of the run.json at that prefix")
    ingest_parser.add_argument("--not-sent", type=Path, help="Pinned not-sent.parquet from atlas_tables export (ATT=(a))")
    ingest_parser.add_argument("--not-sent-sha256", help="Pinned SHA-256 of not-sent.parquet")
    args = parser.parse_args(argv)
    try:
        if args.action == "export":
            result = export(args.data, args.novelty or args.data / "novelty_dr4", args.out,
                            args.asset_prefix, args.retrieved_utc)
        else:
            from tools.backup_manifest import OutputMembers, staged_output

            with staged_output(args.out, members=OutputMembers(required=(TABLE,))) as output:
                extra = (
                    {"not_sent_path": args.not_sent, "not_sent_digest": args.not_sent_sha256}
                    if args.not_sent is not None or args.not_sent_sha256 is not None
                    else {}
                )
                result = ingest(output, args.short_list, args.short_list_sha256, args.run_dir, args.run_sha256, **extra)
    except (OSError, ValueError, TypeError, KeyError, job.JobError) as exc:
        parser.exit(1, f"ATLAS tables: {exc}\n")
    print(run.encode(result))
    return 0
