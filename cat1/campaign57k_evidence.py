"""Offline campaign evidence from verified ESA staging and prepared catalogue cones."""

from collections import Counter, defaultdict

import pyarrow as pa
import pyarrow.parquet as pq

from . import artefact_tests as tests, campaign57k_fields as fields, campaign57k_inputs as inputs
from . import config as cfg, events, fetch_esa_full as full, scan_law
from .extract_packets import LF


SCAN = full.PRODUCTS["CommandedScanLaw"]
GAP = full.PRODUCTS["GaiaGap"]
GAP_ROOT = f"v1_release/esa_full_staging/{GAP.name}"
MEASURED = {name: f"{fields.ROOT}/{name}.parquet" for name in ("esa/ast", "packets/ast")}


def load_tracks(snapshot, times):
    partitions, _ = fields.local_index(snapshot, SCAN)
    parts = defaultdict(list)
    for partition in sorted(partitions):
        for file in partitions[partition]:
            with fields.local_original(snapshot, file) as (stream, _):
                scan_law.read_samples(stream, times, parts, validate_all=True)
    return scan_law.tracks(parts)


def photo_rows(table):
    schema = table.schema
    for name, kind in tests.GAP.items():
        if schema.names.count(name) != 1:
            raise ValueError(f"Missing or duplicate GaiaGap column {name}")
        typ = schema.field(name).type
        is_number = pa.types.is_floating(typ) or pa.types.is_integer(typ)
        if (kind == tests.S and typ == tests.S or kind == "numeric" and is_number or
                kind == "selector" and (pa.types.is_integer(typ) or typ == tests.S or pa.types.is_null(typ))):
            continue
        raise ValueError(f"Invalid GaiaGap column type for {name}: {typ}")
    rows = table.select(list(tests.GAP)).to_pylist()
    if not rows or any(not isinstance(row["processing_module"], str) or not row["processing_module"].strip()
                       for row in rows):
        raise ValueError("Invalid complete GaiaGap table")
    return tests.validate_photo_gaps([row for row in rows if row["processing_module"] == "PHOTO"], schema)


def load_gaps(snapshot):
    bulk_keys = [f"{GAP_ROOT}/_index/{name}" for name in full.INDEX_NAMES]
    if any(key in snapshot.pins or (snapshot.root / key).exists() for key in bulk_keys):
        partitions, _ = fields.local_index(snapshot, GAP)
        [file] = [file for files in partitions.values() for file in files]
        with fields.local_original(snapshot, file) as (stream, _):
            gaps, unit = photo_rows(pq.read_table(stream))
        return gaps, unit, "ESA_BULK"
    key = f"{GAP_ROOT}/{full.GAP_TAP_PATH}"
    receipt = inputs.json_object(snapshot.body(key + ".json"))
    full.validate_tap_gap_receipt(receipt)
    with (snapshot.root / key).open("rb") as stream:
        snapshot.verify(key, stream, receipt)
        used = snapshot.used[key]
        if any(used[name] != receipt[name] for name in ("generation", "sha256")):
            raise ValueError("GaiaGap TAP generation or SHA-256 differs from its receipt")
        table = pq.read_table(stream)
        if receipt["rows"] != table.num_rows:
            raise ValueError("GaiaGap TAP row count differs from its receipt")
        gaps, unit = photo_rows(table)
    return gaps, unit, "ESA_TAP"


def measured_angles(snapshot, targets):
    by_source = defaultdict(dict)
    for origin, key in MEASURED.items():
        if key not in snapshot.pins and not (snapshot.root / key).exists():
            continue
        with (snapshot.root / key).open("rb") as stream:
            snapshot.verify(key, stream)
            columns = {**scan_law.KEY, "scan_pos_angle": LF}
            if origin == "packets/ast":
                columns.update(run=pa.string(), directory=pa.string())
            with pq.ParquetFile(stream) as parquet:
                schema = parquet.schema_arrow
                if any(schema.names.count(k) != 1 or schema.field(k).type != v for k, v in columns.items()):
                    raise ValueError(f"Invalid measured scan-angle schema for {key}")
                rows = parquet.read(columns=list(columns)).to_pylist()
        if origin == "packets/ast":
            if any(row["run"] is None or row["directory"] is None for row in rows):
                raise ValueError("Missing origin in measured packet astrometry")
            rows.sort(key=lambda row: (row["run"], row["directory"]))
        for row in rows:
            sid, tid = scan_law.transit_key(row)
            if sid is None or tid is None or sid <= 0 or tid <= 0:
                raise ValueError(f"Invalid measured scan-angle identity in {key}")
            if sid in targets:
                angle, _ = events.scan_angle(row)
                if angle is not None:
                    by_source[sid].setdefault(tid, {}).setdefault(origin, {})[angle] = None
    return by_source


def requests_for(source, curve, controls, *, attach_position=True):
    wanted = []
    for row in curve:
        measured = controls.get(row["transit_id"], {})
        if row["valid"] or measured:
            preferred = measured.get("esa/ast") or measured.get("packets/ast") or {}
            wanted.append(dict(row, measured=measured, scan_pos_angle=next(iter(preferred), None)))
    if attach_position:
        scan_law.position_requests(source, wanted)
    return wanted


class Evidence:
    def __init__(self, snapshot, targets, selected_ids):
        self.snapshot = snapshot
        self.fields_error = None
        try:
            self.sources, self.fields = fields.read_fields(snapshot, targets, selected_ids)
        except FileNotFoundError:
            self.sources, self.fields = {}, {}
            self.fields_error = "The complete bucket GaiaSource field input is unavailable."
        self.measured = measured_angles(snapshot, targets)
        try:
            self.gaps, self.gap_unit, self.gap_origin = load_gaps(snapshot)
        except FileNotFoundError:
            self.gaps, self.gap_unit, self.gap_origin = None, "rev", None

    def fit(self, controls, times):
        error = None
        try:
            self.tracks = load_tracks(self.snapshot, times)
        except FileNotFoundError:
            self.tracks = {}
            error = "The complete staged commanded scan law is unavailable."
        _, self.validation = scan_law.resolve(controls, self.tracks, error)

    def angles(self, sid, curve):
        passed = self.validation["passed"]
        rows = requests_for(self.sources.get(sid, {}), curve, self.measured.get(sid, {}), attach_position=passed)
        result = {}
        for row in rows:
            if row["scan_pos_angle"] is not None:
                angle, provenance, reason = row["scan_pos_angle"], scan_law.MEASURED, None
            elif passed:
                angle, _, _, _, reason = scan_law.derive(row, self.tracks)
                provenance = scan_law.DERIVED if angle is not None else None
            else:
                angle, provenance = None, None
                reason = "Commanded scan-law validation did not pass. " + self.validation["reason"]
            result[row["transit_id"]] = (angle, provenance, reason)
        return result

    def test1(self, evidence, angles, *, calibration=tests.Calibration()):
        curve = evidence.lightcurve
        resolved = [angles.get(r["transit_id"], (None, None, None)) for r in curve]
        rows = [dict(row, scan_pos_angle=state[0], scan_law_reason=state[2])
                for row, state in zip(curve, resolved, strict=True)]
        status, reason, details = tests.angle_test(rows, tests.scalar(evidence.summary["g_event_depth"]),
                                                   target=self.sources.get(evidence.summary["source_id"]),
                                                   calibration=calibration)
        return status, reason, dict(details, angle_provenance=Counter(p for _, p, _ in resolved if p))

    def xp_geometry(self, evidence, angles):
        sid = evidence.summary["source_id"]
        target = self.sources.get(sid)
        neighbours = self.fields.get(sid, {})
        if not (target and neighbours and evidence.marked):
            return set()
        astrometry = tests.numbers(list(neighbours.values()), *tests.FIELD_AST)
        flux = tests.numbers(list(neighbours.values()), "phot_g_mean_flux")[:, 0]
        shared = set()
        for row, (ra, dec, _) in zip(evidence.marked, events.positions(target, evidence.marked), strict=True):
            tid = row["transit_id"]
            angle = angles.get(tid, (None, None, None))[0]
            if ra is not None and dec is not None and angle is not None:
                east, north = tests.offsets_at_transit(row["g_time"], ra, dec, astrometry)
                if tests.xp_window_geometry(angle, east, north, flux, tests.scalar(target["phot_g_mean_flux"])):
                    shared.add(tid)
        return shared

    def test2(self, evidence, angles):
        sid = evidence.summary["source_id"]
        target = self.sources.get(sid)
        depth = tests.scalar(evidence.summary["g_event_depth"])
        if not evidence.marked:
            status, reason, details = tests.combine_scans([])
            return status, reason, dict(details, scans=[])
        if target is None:
            reason = self.fields_error or "No catalogue position for the target cone."
            scans = defaultdict(list)
            for row in evidence.marked:
                tid = row["transit_id"]
                scans[row["scan_index"]].append(dict(transit_id=str(tid), result=cfg.NOT_TESTABLE, reason=reason,
                                                     scan_angle_provenance=angles.get(tid, (None, None, None))[1]))
            return cfg.NOT_TESTABLE, reason, dict(scans=[
                dict(scan_index=scan, result=cfg.NOT_TESTABLE, reason=reason,
                     has_paired_astrometry=None, option2_no_paired_astrometry=False, transits=transits)
                for scan, transits in sorted(scans.items())])
        neighbours = self.fields.get(sid, {})
        rows = [neighbours[s] for s in sorted(neighbours)]
        astrometry = tests.numbers(rows, *tests.FIELD_AST)
        mag, flux = tests.numbers(rows, "phot_g_mean_mag", "phot_g_mean_flux").T
        depth_ready = tests.positive(depth)
        positions = (events.positions(target, evidence.marked) if rows and depth_ready
                     else [(None, None, None)] * len(evidence.marked))
        scans = defaultdict(list)
        baseline_ipd = tests.baseline_ipd_code(evidence.lightcurve)
        for row, (ra, dec, missing) in zip(evidence.marked, positions, strict=True):
            tid = row["transit_id"]
            angle, provenance, angle_reason = angles.get(tid, (None, None, None))
            if not depth_ready:
                status, reason, details = cfg.NOT_TESTABLE, tests.NON_POSITIVE_G_DEPTH, {}
            elif rows and (ra is None or dec is None):
                status, reason, details = cfg.NOT_TESTABLE, "The propagated candidate position is missing. " + str(missing), {}
            else:
                east, north = tests.offsets_at_transit(row["g_time"], ra, dec, astrometry)
                status, reason, details = tests.neighbour(tests.scalar(angle), east, north, mag, flux,
                                                          tests.scalar(target["phot_g_mean_flux"]), depth)
                if reason == "The marked transit has no scan angle." and angle_reason:
                    reason += " " + angle_reason
            if depth_ready:
                status, reason, details = tests.combine_neighbour(
                    (status, reason, details), row, target.get("phot_g_mean_mag"), baseline_ipd)
            scans[row["scan_index"]].append(dict(details, transit_id=str(tid), result=status, reason=reason,
                                                scan_angle_provenance=provenance))
        outcomes, reasons, scan_details = [], {}, []
        for scan, transits in sorted(scans.items()):
            status, reason = tests.scan_result((r["result"], r["reason"]) for r in transits)
            has_paired = (all(r.get("epoch_al_offset_arcsec") is not None for r in transits) if depth_ready else None)
            opt2 = (status == cfg.NOT_TESTABLE and has_paired is False
                    and any("paired epoch astrometry" in r["reason"].lower() for r in transits))
            outcomes.append(status)
            reasons.setdefault(status, reason)
            scan_details.append(dict(scan_index=scan, result=status, reason=reason,
                                     has_paired_astrometry=has_paired, option2_no_paired_astrometry=opt2,
                                     transits=transits))
        status, reason, details = tests.combine_scans(outcomes, reasons)
        return status, reason, dict(details, scans=scan_details, field_origin="esa_full_staging/GaiaSource")


def _scan_map(outcome):
    if outcome is None or len(outcome) < 3 or not isinstance(outcome[2], dict) or not isinstance(outcome[2].get("scans"), list):
        return None
    return {int(e["scan_index"]): e for e in outcome[2]["scans"] if isinstance(e, dict) and "scan_index" in e}


def _scan_outcome(outcome, by_scan, idx, *, allow_not_calibrated=False):
    if by_scan is not None:
        entry = by_scan.get(idx)
        return (cfg.NOT_TESTABLE, "Missing per-scan outcome.", None) if entry is None else (entry.get("result"), entry.get("reason") or "", entry)
    if outcome is None:
        return cfg.NOT_TESTABLE, "Missing test outcome.", None
    reason = outcome[1] if len(outcome) > 1 and isinstance(outcome[1], str) else ""
    if outcome[0] == cfg.NOT_CALIBRATED and allow_not_calibrated:
        return cfg.NOT_CALIBRATED, reason, None
    return cfg.NOT_TESTABLE, reason or "Missing per-scan outcomes.", None


def scan_outcomes_for_evidence(source_id, marked, test2_outcome, test4_outcome, test3_outcome=None, *,
                               test4_unknown_ref=False, test4_outside=None):
    """Build exact post-coverage per-scan outcomes for cat1/tier_evidence.py (fail-closed)."""
    if not marked:
        return []
    map2, map3, map4 = _scan_map(test2_outcome), _scan_map(test3_outcome), _scan_map(test4_outcome)
    records = []
    for idx in sorted({int(row["scan_index"]) for row in marked}):
        n_res, n_reason, n_entry = _scan_outcome(test2_outcome, map2, idx)
        m_res, _, _ = _scan_outcome(test3_outcome, map3, idx)
        tc_res, tc_reason, _ = _scan_outcome(test4_outcome, map4, idx, allow_not_calibrated=True)
        if test4_unknown_ref and tc_res == cfg.PASSED:
            tc_res, tc_reason = cfg.NOT_TESTABLE, "Test 4 reference photometry is incomplete."
        if test4_outside is not None:
            tc_res, tc_reason, _ = tests.apply_g_coverage((tc_res, tc_reason, {}), test4_outside)
        has_paired = n_entry.get("has_paired_astrometry") if n_entry is not None else None
        records.append(dict(
            source_id=int(source_id), scan_index=idx, neighbour_result=n_res,
            moving_object_result=m_res, time_cluster_result=tc_res, neighbour_reason=n_reason,
            option2_no_paired_astrometry=bool(n_entry.get("option2_no_paired_astrometry")) if n_entry is not None else False,
            has_paired_astrometry=None if has_paired is None else bool(has_paired),
        ))
    return records
