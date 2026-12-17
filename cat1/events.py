"""Reconstruct marked Gaia transits, light curves and per-source event measurements."""

if __name__ == "__main__":
    from cat1.events import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
import csv
from functools import lru_cache
import json
import math
from operator import itemgetter
from pathlib import Path
from statistics import median

from astropy import units as u
from astropy.coordinates import SkyCoord
from astropy.time import Time
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import calibration_receipt, config, event_log, remark, tier_evidence
from .calc_pos_al import calc_pos_al_eq75
from .candidates import CANDIDATE_SCHEMA, parquet_rows, split_roster_ids, verify_tiers_roster_match
from .extract_packets import B, F, I, LF, LI, PHOT_BANDS, S, SCHEMAS


# DR4 array shapes. The SM is slot zero in astrometry and CCD flags, not in af_flux.
AF_SLOTS = slice(1, 10)
AF_COUNT = 9
AST_COUNT = 10
ACQ_COUNT = 10
PROC_COUNT = 20
PHOT_FLAG_COUNT = 12
MEASURED_ANGLE = "measured_epoch_astrometry"
GAIA_EPOCH_JD = float(config.TIME_SCALE.rsplit(" - ", 1)[1])
# The outside-window count keeps its fixed sigma; K6 varies only Test 6.
OTHER_DIP_SIGMA = config.OTHER_DIP_SIGMA
OTHER_DIP_SHARE = config.BPRP_DEPTH_SHARE
ERROR_TABLES = {"g": "Gfov", "af": "Gccd", "bp": "Bp", "rp": "Rp"}
CAMPAIGN_WINDOW = ("t_start_gaia", "t_peak_gaia", "t_end_gaia")
# Rule 28: Per-transit Test 4 mask outcomes (docs/PREREGISTRATION.md:45-47,813-814 "Exclude definite masks from
# ... the photometric baseline"; cat1/artefact_tests.py transit_mask). No external literature source found for these
# tokens (checked 2026-12-08: docs/PREREGISTRATION.md, docs/CALIBRATION_PLAN.md); preregistered outcome set, emitted
# per transit after seeing DR4 data.
TEST4_MASK_RESULTS = (config.PASSED, config.FAILED, config.NOT_TESTABLE)
# Rule 28: C2 fail-closed uncertain mark defect tokens (AGENTS rule 16; docs/PREREGISTRATION.md:21-23,371-377).
# No external literature source found for these token names (checked 2026-12-08: docs/PREREGISTRATION.md,
# docs/CALIBRATION_PLAN.md, docs/design/TIER_CENTRAL_DESIGN.md); governance tokens chosen after seeing DR4 data.
UNCERTAIN_MARK_DEFECTS = (
    "absent_id", "invalid_photometry", "window_invalid_photometry", "window_missing_g_time", "missing_event_sign",
)
UNCERTAIN_MARK_STRUCT = pa.struct([
    pa.field("transit_id", I), pa.field("veto", S), pa.field("selection_basis", S),
    pa.field("defect", S), pa.field("reason", S),
])
# PC1 = (a): basis names of the predicted AL position behind epoch_al_offset_arcsec. Governance tokens,
# no threshold (rule 28: no external source applies to token names; chosen after seeing the DR4 data model).
OFFSET_BASIS_DR4 = "calculated_pos_al"
OFFSET_BASIS_EQ75 = "calc_pos_al_eq75"
OFFSET_NO_AST = "No epoch astrometry row for transit."
OFFSET_NO_CENTROID = "No centroid_pos_al in the epoch astrometry row."
OFFSET_NO_SOURCE_ASTROMETRY = "source astrometry for Eq. 75 not staged"
OFFSET_NO_PAIRED_AF = "No finite paired AF1 to AF9 measured and predicted AL positions."
# Per-source DR4 astrometry that calc_pos_al_eq75 needs (DR4 Section 25.1.1 gaia_source column names),
# read from the bucket copy of GaiaSource into esa/source_astrometry.parquet (cat1/source_astrometry.py).
# For a star whose gaia_source astrometry_origin is not all_source_astrometry the parameters come from
# AllSourceAstrometry (DR4 Section 25.2.1). The staged table (SOURCE_ASTROMETRY_TABLE) adds three columns:
# astrometry_param_source names the table the parameters came from,
# gaia_source_astrometry_origin keeps the gaia_source origin, and astrometry_param_reason names why no
# parameters could be used (then every parameter cell is null and Test 2 is NOT_TESTABLE).
SOURCE_ASTROMETRY_FILE = "esa/source_astrometry.parquet"
SOURCE_ASTROMETRY = pa.schema([
    ("source_id", I), *((name, F) for name in (
        "ra", "dec", "ref_epoch", "pmra", "pmdec", "parallax", "rv_used_in_astrometry", "pseudocolour",
        "nu_eff_used_in_astrometry")),
    ("astrometric_params", I), ("astrometry_origin", S),
])
SOURCE_ASTROMETRY_TABLE = pa.schema([
    *SOURCE_ASTROMETRY,
    ("astrometry_param_source", S), ("gaia_source_astrometry_origin", S), ("astrometry_param_reason", S),
])
SOURCE_INPUT = pa.schema([("source_id", I)] + [(name, F) for name in (
    "ra", "dec", "ref_epoch", "pmra", "pmdec", "parallax", "parallax_error", "ruwe",
    "phot_g_mean_mag", "phot_g_mean_flux", "phot_bp_mean_mag", "phot_rp_mean_mag", "bp_rp",
)])


def output_schema(fields):
    units = {"scan_pos_angle": "deg", "ra": "deg", "dec": "deg",
             "af_flux": "electron/s", "af_flux_error": "electron/s",
             "af_flux_error_renormalized": "electron/s", "epoch_al_offset_arcsec": "arcsec",
             "event_log_obmt_rev": "revolutions, Gaia On-Board Mission Time",
             "event_log_open_end_nearest_start_rev": "revolutions, Gaia On-Board Mission Time",
             "event_log_count": "count", "event_log_open_end_count": "count"}
    for band in PHOT_BANDS:
        units.update({f"{band}_time": f"days, {config.TIME_SCALE}",
                      f"{band}_flux": "electron/s", f"{band}_flux_error": "electron/s",
                      f"{band}_flux_error_renormalized": "electron/s", f"{band}_mag": "mag"})
    for name in ("t_first_marked", "t_last_marked"):
        units[name] = f"days, {config.TIME_SCALE}"
    return pa.schema([pa.field(name, dtype, metadata={"unit": units[name]} if name in units else
                               {"unit": "fraction"} if "_depth" in name else None)
                      for name, dtype in fields])


LIGHT_FIELDS = [
    ("source_id", I), ("transit_id", I), ("origin", S), ("fov", I), ("ccd_row", I),
    *((f"{band}_time", F) for band in PHOT_BANDS),
    *((f"{band}_{key}", F) for band in PHOT_BANDS for key in ("flux", "flux_error")),
    ("scan_pos_angle", F), ("scan_angle_provenance", S), ("scan_angle_reason", S), ("phot_ccd_proc_flags", LI),
    ("transit_acq_flags", I), ("transit_proc_flags", I), ("g_n_obs", I),
    ("xp_ccd_info_flags", LI), ("epoch_blended", B), ("epoch_multipeak", B),
    ("epoch_al_offset_arcsec", F), ("epoch_al_offset_basis", S), ("epoch_al_offset_reason", S),
    *((f"{band}_mag", F) for band in PHOT_BANDS),
    *((f"{band}_flux_error_renormalized", F) for band in PHOT_BANDS),
    ("af_flux_error_renormalized", LF),
    *((name, B) for name in ("valid", "in_window", "marked", "baseline")),
    *((f"{band}_{key}", F) for band in PHOT_BANDS
      for key in ("depth", "depth_error", "depth_error_published")),
    ("photometry_reason", S),
    ("test4_mask_result", S),
    ("test4_mask_reason", S),
]
OUTPUTS = {
    "lightcurve": output_schema(LIGHT_FIELDS),
    "marked": output_schema(LIGHT_FIELDS + [
        ("scan_index", I), ("mark_basis", S), ("test4_masked", B), ("n_af_present", I), ("n_af_bit7", I),
        ("af_flux", LF), ("af_flux_error", LF),
        ("ccd_acq_flags", LI), ("ccd_proc_flags", LI),
        ("af_reason", S), ("ra", F), ("dec", F), ("position_reason", S),
        *event_log.COLUMNS.items(),
    ]),
    "sources": output_schema([
        *((name, I) for name in ("source_id", "n_transits", "n_valid", "n_marked", "n_distinct_scans", "n_episodes")),
        ("recurrence", S),
        ("single_scan_event", B), ("n_baseline", I),
        *((f"{band}_{key}", F) for band in PHOT_BANDS for key in ("event_depth", "event_depth_error")),
        ("t_first_marked", F), ("t_last_marked", F), ("mark_basis", S),
        ("n_other_dip_transits", I), ("events_reason", S), ("dossier_event_transits_match", B),
        ("uncertain_mark_candidates", pa.list_(UNCERTAIN_MARK_STRUCT)),
    ]),
}


_INF = math.inf
_NEG_INF = -math.inf


def positive(value):
    return value is not None and 0 < value < _INF


def finite_value(value):
    return value if value is not None and _NEG_INF < value < _INF else None


def valid_g(time, flux, error):
    return finite_value(time) is not None and positive(flux) and positive(error)


def array(row, name, size):
    values = row.get(name)
    if values is not None and len(values) != size:
        raise ValueError(f"Transit {row['transit_id']} {name} has {len(values)} slots, expected {size}")
    return values


def scan_angle(ast):
    if ast is None:
        return None, "No epoch astrometry row for transit."
    values = array(ast, "scan_pos_angle", AST_COUNT)
    angles = [math.radians(x) for x in (values or [])[AF_SLOTS] if finite_value(x) is not None]
    if not angles:
        return None, "No finite AF1 to AF9 scan positions."
    x = math.fsum(map(math.cos, angles))
    y = math.fsum(map(math.sin, angles))
    if math.hypot(x, y) <= math.ulp(1.0) * len(angles):
        return None, "AF1 to AF9 circular mean is undefined."
    angle = math.degrees(math.atan2(y, x)) % 360.0
    return (angle if angle < 360.0 else 0.0), None


def epoch_al_offset_detail(ast, source_astrometry=None):
    """Median signed AF residual in arcsec, its predicted-position basis and the reason when unavailable.

    Like-for-like AL positions in mas, AF1 to AF9 slots. DR4 EpochAstrometry has no calculated_pos_al
    (DR4 Section 25.3.1), so the predicted position is computed by owner decision PC1 = (a)
    (research/owner_answer_20261209_pc1_pc2.txt) with cat1.calc_pos_al.calc_pos_al_eq75 from the epoch
    row and the per-source DR4 astrometry, and named calc_pos_al_eq75. A non-null calculated_pos_al
    array in the row is used as such. Every missing input gives None with a reason (fail closed).
    """
    if ast is None:
        return None, None, OFFSET_NO_AST
    measured = array(ast, "centroid_pos_al", AST_COUNT)
    if measured is None:
        return None, None, OFFSET_NO_CENTROID
    predicted = array(ast, "calculated_pos_al", AST_COUNT)
    basis = OFFSET_BASIS_DR4
    if predicted is None:
        if source_astrometry is None:
            return None, None, OFFSET_NO_SOURCE_ASTROMETRY
        if source_astrometry.get("astrometry_param_reason"):
            return None, None, f"{OFFSET_BASIS_EQ75} unavailable: {source_astrometry['astrometry_param_reason']}"
        result = calc_pos_al_eq75(ast, source_astrometry)
        if not result.available:
            return None, None, f"{OFFSET_BASIS_EQ75} unavailable: {result.reason}"
        predicted, basis = result.values_mas, OFFSET_BASIS_EQ75
    residuals = [x - y for x, y in zip(measured[AF_SLOTS], predicted[AF_SLOTS], strict=True)
                 if finite_value(x) is not None and finite_value(y) is not None]
    value = finite_value(median(residuals) / 1000) if residuals else None
    if value is None:
        return None, None, OFFSET_NO_PAIRED_AF
    return value, basis, None


def epoch_al_offset(ast, source_astrometry=None):
    """Median signed AF residual in arcsec, or None (see epoch_al_offset_detail)."""
    return epoch_al_offset_detail(ast, source_astrometry)[0]


def light_row(phot, ast, origin, start, end, *, measured_angles=True, source_astrometry=None):
    tid = phot["transit_id"]
    offset, offset_basis, offset_reason = epoch_al_offset_detail(ast or None, source_astrometry)
    if measured_angles:
        angle, reason = scan_angle(ast)
    else:
        angle, reason = None, "No epoch astrometry row for transit."
    flags = phot.get("phot_ccd_proc_flags")
    if flags is not None and len(flags) != PHOT_FLAG_COUNT:
        raise ValueError(f"Transit {tid} phot_ccd_proc_flags has {len(flags)} slots, expected {PHOT_FLAG_COUNT}")
    xp_flags = phot.get("xp_ccd_info_flags")
    if xp_flags is not None and len(xp_flags) != 2:
        raise ValueError(f"Transit {tid} xp_ccd_info_flags has {len(xp_flags)} slots, expected 2")
    fov = config.fov(tid)
    g_time = phot["g_obs_time"]
    g_time = g_time if g_time is not None and _NEG_INF < g_time < _INF else None
    g_flux = phot["g_flux"]
    g_flux = g_flux if g_flux is not None and _NEG_INF < g_flux < _INF else None
    g_flux_error = phot["g_flux_error"]
    g_flux_error = g_flux_error if g_flux_error is not None and _NEG_INF < g_flux_error < _INF else None
    g_mag = phot.get("g_mag")
    g_mag = g_mag if g_mag is not None and _NEG_INF < g_mag < _INF else None
    bp_time = phot["bp_obs_time"]
    bp_time = bp_time if bp_time is not None and _NEG_INF < bp_time < _INF else None
    bp_flux = phot["bp_flux"]
    bp_flux = bp_flux if bp_flux is not None and _NEG_INF < bp_flux < _INF else None
    bp_flux_error = phot["bp_flux_error"]
    bp_flux_error = bp_flux_error if bp_flux_error is not None and _NEG_INF < bp_flux_error < _INF else None
    bp_mag = phot.get("bp_mag")
    bp_mag = bp_mag if bp_mag is not None and _NEG_INF < bp_mag < _INF else None
    rp_time = phot["rp_obs_time"]
    rp_time = rp_time if rp_time is not None and _NEG_INF < rp_time < _INF else None
    rp_flux = phot["rp_flux"]
    rp_flux = rp_flux if rp_flux is not None and _NEG_INF < rp_flux < _INF else None
    rp_flux_error = phot["rp_flux_error"]
    rp_flux_error = rp_flux_error if rp_flux_error is not None and _NEG_INF < rp_flux_error < _INF else None
    rp_mag = phot.get("rp_mag")
    rp_mag = rp_mag if rp_mag is not None and _NEG_INF < rp_mag < _INF else None
    return {
        "source_id": phot["source_id"],
        "transit_id": tid,
        "origin": origin,
        "fov": fov if fov in (1, 2) else None,
        "ccd_row": config.ccd_row(tid),
        "scan_pos_angle": angle,
        "scan_angle_provenance": MEASURED_ANGLE if angle is not None else None,
        "scan_angle_reason": reason,
        "phot_ccd_proc_flags": flags,
        "transit_acq_flags": phot["transit_acq_flags"],
        "transit_proc_flags": phot["transit_proc_flags"],
        # DR4 §25.12.1 g_n_obs (int, 0 to 9); None when the input file lacks the column (CCD rule NOT_TESTABLE).
        "g_n_obs": phot.get("g_n_obs"),
        "xp_ccd_info_flags": xp_flags,
        "epoch_blended": ast.get("blended") if ast else None,
        "epoch_multipeak": ast.get("multipeak") if ast else None,
        "epoch_al_offset_arcsec": offset,
        "epoch_al_offset_basis": offset_basis,
        "epoch_al_offset_reason": offset_reason,
        "marked": False,
        "baseline": False,
        "g_time": g_time,
        "g_flux": g_flux,
        "g_flux_error": g_flux_error,
        "g_mag": g_mag,
        "bp_time": bp_time,
        "bp_flux": bp_flux,
        "bp_flux_error": bp_flux_error,
        "bp_mag": bp_mag,
        "rp_time": rp_time,
        "rp_flux": rp_flux,
        "rp_flux_error": rp_flux_error,
        "rp_mag": rp_mag,
        "valid": (g_time is not None and g_flux is not None and g_flux > 0
                  and g_flux_error is not None and g_flux_error > 0),
        "in_window": (g_time is not None and start is not None and end is not None
                      and start - config.WINDOW_PAD_D <= g_time <= end + config.WINDOW_PAD_D),
    }


def _uncertain_marks(rows, by_id, candidate, *, predicted_windows=False, replayed=None, replay_used=False):
    uncertain = []

    def add_list(ids, label, basis):
        for tid in sorted(set(ids) - by_id.keys()):
            uncertain.append(dict(
                transit_id=tid, veto="veto:uncertain_mark_absent_id", selection_basis=basis,
                defect="absent_id", reason=f"{label} transit ID {tid} absent from light curve.",
            ))
        for tid in sorted({t for t in ids if t in by_id and not by_id[t]["valid"]}):
            uncertain.append(dict(
                transit_id=tid, veto="veto:uncertain_mark_invalid_photometry", selection_basis=basis,
                defect="invalid_photometry", reason=f"{label} transit ID {tid} invalid in light curve.",
            ))

    if replayed is not None and not replay_used:
        if ((candidate["source_id"], candidate["event_id"]) == (replayed["source_id"], replayed["event_id"])
                and (candidate["event_sign"] is None or candidate["event_sign"] == replayed["sign"])):
            add_list(replayed["marked_transit_ids"], "Replayed detector", remark.REPLAYED)
    if not replay_used:
        tid = candidate.get("transit_id")
        ids = candidate["listed_transit_ids"]
        if tid is not None:
            add_list([tid], "Pool H", "CAMPAIGN_TRANSIT_LIST")
        elif candidate.get("event_window_source") == "verified_detector_replay":
            add_list(ids, "Replayed detector", remark.REPLAYED)
        elif ids:
            add_list(ids, "Campaign-listed", "CAMPAIGN_TRANSIT_LIST")
        elif predicted_windows or (candidate["t_start"] is not None and candidate["t_end"] is not None):
            count = None if predicted_windows else candidate["original_marked"]
            if predicted_windows or count is not None:
                eligible_n = sum(row["valid"] and row["in_window"] for row in rows)
                win_basis = ("WINDOW_ALL" if predicted_windows or eligible_n == count
                             else "WINDOW_FEWER" if eligible_n < count else "WINDOW_TOP_N")
                for row in rows:
                    if not row["valid"] and row["in_window"]:
                        uncertain.append(dict(
                            transit_id=row["transit_id"], veto="veto:uncertain_mark_window_invalid",
                            selection_basis=win_basis, defect="window_invalid_photometry",
                            reason="Invalid photometry for transit inside padded event window.",
                        ))
                    elif row["g_time"] is None:
                        uncertain.append(dict(
                            transit_id=row["transit_id"], veto="veto:uncertain_mark_window_invalid",
                            selection_basis=win_basis, defect="window_missing_g_time",
                            reason="Missing finite g_time leaves padded event window membership unknown.",
                        ))
                if win_basis == "WINDOW_TOP_N" and count and candidate["event_sign"] not in ("dip", "brightening"):
                    uncertain.append(dict(
                        transit_id=None, veto="veto:uncertain_mark_window_invalid",
                        selection_basis=win_basis, defect="missing_event_sign",
                        reason="Event sign missing; cannot rank window transits in the event direction.",
                    ))
    dedup = {(c["transit_id"], c["veto"], c["selection_basis"], c["defect"]): c for c in uncertain}
    return sorted(dedup.values(), key=lambda c: (c["transit_id"] is None, c["transit_id"] or 0,
                                                 c["veto"], c["defect"], c["selection_basis"] or ""))


def check_list(ids, by_id, label, reasons):
    if any(tid is None or tid <= 0 for tid in ids):
        raise ValueError(f"Invalid {label} transit ID")
    missing = sorted(set(ids) - by_id.keys())
    invalid = sorted({tid for tid in ids if tid in by_id and not by_id[tid]["valid"]})
    if missing:
        reasons.append(f"{label} transit IDs absent from light curve: {', '.join(map(str, missing))}.")
    if invalid:
        reasons.append(f"{label} transit IDs invalid in light curve: {', '.join(map(str, invalid))}.")


def mark(rows, by_id, candidate, reasons, *, predicted_windows=False):
    tid = candidate.get("transit_id")
    if tid is not None:
        if type(tid) is not int or not 0 < tid < 2**63 or candidate["original_marked"] != 1:
            raise ValueError(f"Invalid Pool H transit identity for source {candidate['source_id']}")
        check_list([tid], by_id, "Pool H", reasons)
        return ({tid} if tid in by_id and by_id[tid]["valid"] else set()), "CAMPAIGN_TRANSIT_LIST"
    ids = candidate["listed_transit_ids"]
    if candidate.get("event_window_source") == "verified_detector_replay":
        if not ids or len(ids) != candidate["original_marked"] or len(ids) != len(set(ids)):
            raise ValueError("Invalid verified replay membership in candidate roster")
        if any(tid not in by_id or not by_id[tid]["valid"] for tid in ids):
            check_list(ids, by_id, "Replayed detector", reasons)
            reasons.append("Exact verified replay could not be materialized from ESA photometry.")
            return set(), "NONE"
        return set(ids), remark.REPLAYED
    if ids:
        check_list(ids, by_id, "Campaign-listed", reasons)
        return {tid for tid in ids if tid in by_id and by_id[tid]["valid"]}, "CAMPAIGN_TRANSIT_LIST"
    if not predicted_windows and (candidate["t_start"] is None or candidate["t_end"] is None):
        reasons.append(candidate["window_reason"] or "No complete event window or campaign transit list.")
        return set(), "NONE"
    eligible = [row for row in rows if row["valid"] and row["in_window"]]
    if predicted_windows:
        if not eligible:
            reasons.append("No valid G transits inside any predicted primary eclipse window.")
            return set(), "NONE"
        return {row["transit_id"] for row in eligible}, "WINDOW_ALL"
    count = candidate["original_marked"]
    if count is None:
        reasons.append("Original marked count is missing; window selection cannot be applied.")
        return set(), "NONE"
    if count < 0:
        raise ValueError(f"Negative original_marked for source {candidate['source_id']}")
    if len(eligible) != count:
        reasons.append(f"Window contains {len(eligible)} valid transits; original_marked is {count}.")
    if len(eligible) <= count:
        basis = "WINDOW_ALL" if len(eligible) == count else "WINDOW_FEWER"
    else:
        basis = "WINDOW_TOP_N"
        sign = candidate["event_sign"]
        if count and sign not in ("dip", "brightening"):
            reasons.append("Event sign missing; cannot rank window transits in the event direction.")
            return set(), "NONE"
        pinned = set()
        if candidate.get("event_window_source") in ("gcs_detector_v21", "gcs_detector_v1"):
            for name in ("t_start", "t_end"):
                end = candidate[name]
                matches = sorted((abs(r["g_time"] - end), r["transit_id"]) for r in eligible
                                 if end - config.WINDOW_PAD_D <= r["g_time"] <= end + config.WINDOW_PAD_D)
                if matches and (len(matches) == 1 or matches[0][0] < matches[1][0]):
                    pinned.add(matches[0][1])
                else:
                    reasons.append(f"{name} has no unique valid endpoint match.")
            if len(pinned) > count:
                reasons.append("Matched endpoints exceed the original marked count.")
                return set(), "NONE"
        # Pin observed endpoints before ranking the remaining marks in the event direction.
        eligible.sort(key=lambda row: (row["transit_id"] not in pinned,
                                       row["g_flux"] if sign == "dip" else -row["g_flux"],
                                       row["g_time"], row["transit_id"]))
        eligible = eligible[:count]
    return {row["transit_id"] for row in eligible}, basis


def replay_selection(replayed, by_id, reasons):
    if replayed is None:
        return None
    ids = replayed["marked_transit_ids"]
    if not all(tid in by_id and by_id[tid]["valid"] for tid in ids):
        check_list(ids, by_id, "Replayed detector", reasons)
        reasons.append("Exact replay membership could not be materialized; using the existing marking rule.")
        return None
    return set(ids), remark.REPLAYED


def padded_window(row):
    # An explicit campaign list supersedes the window for both marking and baseline.
    if row["transit_id"] is not None:
        return None
    start, _, end = (row[field] for field in CAMPAIGN_WINDOW)
    if start is not None and end is not None and start <= end:
        return start - config.WINDOW_PAD_D, end + config.WINDOW_PAD_D
    return None


def select_event(target, curve, replayed=None):
    reasons = []
    if replayed is not None:
        if replayed["sign"] != target["sign"]:
            reasons.append("Detector replay sign differs from the event sign; using the existing marking rule.")
        else:
            selection = replay_selection(replayed, {row["transit_id"]: row for row in curve}, reasons)
            if selection is not None:
                ids, basis = selection
                return [row for row in curve if row["transit_id"] in ids], basis, None
    window = padded_window(target)
    tid = target["transit_id"]
    if window is None and tid is None:
        return [], "NONE", " ".join([*reasons, target.get("recovery_reason", "no event window")])
    start, _, end = (target[field] for field in CAMPAIGN_WINDOW)
    candidate = dict(source_id=target["source_id"], listed_transit_ids=target.get("listed_transit_ids"), transit_id=tid,
                     event_window_source=target["event_window_source"],
                     t_start=start, t_end=end, window_reason=None, original_marked=target["n_marked_transits"],
                     event_sign=target["sign"])
    rows = [dict(row, in_window=window is not None and row["g_time"] is not None
                 and window[0] <= row["g_time"] <= window[1]) for row in curve]
    ids, basis = mark(rows, {row["transit_id"]: row for row in rows}, candidate, reasons)
    marked = [row for row in rows if row["transit_id"] in ids]
    return marked, basis, " ".join(reasons) or ("no valid marked transits" if not marked else None)


def test4_reference_population(targets, curve, replayed=None):
    """Select each audited event's marks and union exact transit IDs for one source.

    Accepts marking evidence, not verdicts. Keep per-event selections and count
    a shared transit only once in the comparison population.
    """
    replayed = replayed or {}
    selections = [select_event(target, curve, replayed.get((target["source_id"], target["event_id"])))
                  for target in targets]
    union = {row["transit_id"]: row for marks, _, _ in selections for row in marks}
    return selections, union


def test4_wide_reference_marks(targets_by_source, lightcurves, replayed=None):
    """Build the FC3 wider Test 4 mark union across all run-list sources.

    Reuses test4_reference_population per source and deduplicates shared
    (source_id, transit_id) marks before assigning scan indices.
    """
    marked = {}
    for sid, targets in sorted(targets_by_source.items()):
        _, union = test4_reference_population(targets, lightcurves.get(sid, ()), replayed)
        ordered = sorted(union.values(), key=lambda row: (row["g_time"], row["transit_id"]))
        if ordered:
            marked[sid] = [
                dict(row, scan_index=scan)
                for row, scan in zip(ordered, scan_indices(row["g_time"] for row in ordered), strict=True)
            ]
    return marked


def scan_indices(times):
    """One-based rotation groups for marked transits sorted by G time."""
    return tier_evidence.scan_indices(times)


@lru_cache(maxsize=len(ERROR_TABLES))
def error_table(band):
    table = ERROR_TABLES[band]
    return read_error_table(Path(__file__).with_name("data") / f"AdditionalErrors{table}.csv", table)


def read_error_table(path, table):
    """Read the ESA coefficients from either bundled or separately pinned bytes."""
    with path.open(newline="", encoding="ascii") as stream:
        rows = list(csv.DictReader(stream))
    mags, additions = zip(*[(float(r[f"{table.lower()}_mag"]), float(r["AdditionalFluxError"]))
                            for r in rows], strict=True)
    if (len(mags) < 2 or not all(math.isfinite(x) for x in mags)
            or not all(b > a for a, b in zip(mags, mags[1:]))
            or not all(positive(x) for x in additions)):
        raise ValueError(f"Invalid ESA renormalization table {path.name}")
    return mags, tuple(map(math.log, additions))


def additional_flux_error(band, baseline_mag):
    """Interpolate log error at the actual tabulated centers, including the RP gap."""
    if finite_value(baseline_mag) is None:
        return None
    mags, log_errors = error_table(band)
    return math.exp(np.interp(baseline_mag, mags, log_errors))


def renormalized_flux_error(error, additional):
    return math.hypot(error, additional) if positive(error) and additional is not None else None


def clean_xp(row, band_index):
    acq, xp = row.get("transit_acq_flags"), array(row, "xp_ccd_info_flags", 2)
    return (acq is not None and not acq & config.XP_BAD_ACQ_MASKS[band_index]
            and xp is not None and xp[band_index] is not None
            and not xp[band_index] & config.XP_BAD_CCD_MASK)


def baseline_magnitude(rows, band, *, eligible=None):
    flux_key = f"{band}_flux"
    mag_key = f"{band}_mag"
    if eligible is None:
        mags = [
            mag for r in rows
            if r["baseline"]
            and (flux := r.get(flux_key)) is not None and 0 < flux < _INF
            and (mag := r.get(mag_key)) is not None and _NEG_INF < mag < _INF
        ]
    else:
        mags = [
            mag for r in rows
            if r["baseline"] and eligible(r)
            and (flux := r.get(flux_key)) is not None and 0 < flux < _INF
            and (mag := r.get(mag_key)) is not None and _NEG_INF < mag < _INF
        ]
    return median(mags) if mags else None


def _bool_or_raw(value):
    return bool(value) if isinstance(value, (bool, np.bool_)) else value


def episode_bounds(rows):
    """Return the bounds of marked runs split by strictly intervening valid unmarked G."""
    normalized = (
        row if (type(row.get("marked")) is bool and type(row.get("valid")) is bool) else {
            **row,
            **({"marked": _bool_or_raw(row["marked"])} if "marked" in row else {}),
            **({"valid": _bool_or_raw(row["valid"])} if "valid" in row else {}),
        }
        for row in rows
    )
    return list(tier_evidence.structural_episode_bounds(normalized))


def episodes(rows):
    n = len(episode_bounds(rows))
    if not n:
        return 0, None
    return n, "REPEATED" if n >= 2 else "ONE_EPISODE"


def weighted_depth(values):
    """Combine measured marked-transit depths and their positive uncertainties."""
    if not values:
        return None, None
    smallest = min(sigma for _, sigma in values)
    weights = [(smallest / sigma)**2 for _, sigma in values]
    total = math.fsum(weights)
    depth = math.fsum(d * (w / total) for (d, _), w in zip(values, weights, strict=True))
    return depth, smallest / math.sqrt(total)


def depth_values(rows, marked, reasons, *, masked=()):
    _hypot = math.hypot
    bp_acq_mask, rp_acq_mask = config.XP_BAD_ACQ_MASKS
    xp_ccd_mask = config.XP_BAD_CCD_MASK
    mags_by_band = {"g": [], "bp": [], "rp": []}
    flux_by_band = {"g": [], "bp": [], "rp": []}
    for r in rows:
        if not r["baseline"]:
            continue
        gf = r["g_flux"]
        if gf is not None and 0 < gf < _INF:
            flux_by_band["g"].append(gf)
            gm = r.get("g_mag")
            if gm is not None and _NEG_INF < gm < _INF:
                mags_by_band["g"].append(gm)
        acq = r.get("transit_acq_flags")
        xp = r.get("xp_ccd_info_flags")
        if xp is not None and len(xp) != 2:
            raise ValueError(f"Transit {r['transit_id']} xp_ccd_info_flags has {len(xp)} slots, expected 2")
        if acq is not None and xp is not None:
            xp0, xp1 = xp[0], xp[1]
            if not (acq & bp_acq_mask) and xp0 is not None and not (xp0 & xp_ccd_mask):
                bf = r["bp_flux"]
                if bf is not None and 0 < bf < _INF:
                    flux_by_band["bp"].append(bf)
                    bm = r.get("bp_mag")
                    if bm is not None and _NEG_INF < bm < _INF:
                        mags_by_band["bp"].append(bm)
            if not (acq & rp_acq_mask) and xp1 is not None and not (xp1 & xp_ccd_mask):
                rf = r["rp_flux"]
                if rf is not None and 0 < rf < _INF:
                    flux_by_band["rp"].append(rf)
                    rm = r.get("rp_mag")
                    if rm is not None and _NEG_INF < rm < _INF:
                        mags_by_band["rp"].append(rm)
    additions = {}
    band_specs = []
    for band in PHOT_BANDS:
        bmags = mags_by_band[band]
        add = additional_flux_error(band, median(bmags) if bmags else None)
        additions[band] = add
        flux = flux_by_band[band]
        if len(flux) >= config.MIN_BASELINE:
            center = median(flux)
            scatter = config.MAD_SCALE * (median(abs(x - center) for x in flux) / center)
            reason = None
            scatter_finite = _NEG_INF < scatter < _INF
        else:
            reason = f"{band}: {len(flux)} usable baseline transits, need {config.MIN_BASELINE}."
            center = scatter = None
            scatter_finite = False
            reasons.append(reason)
        band_specs.append((
            f"{band}_time", f"{band}_flux", f"{band}_flux_error",
            f"{band}_flux_error_renormalized", f"{band}_depth",
            f"{band}_depth_error_published", f"{band}_depth_error",
            center, scatter, reason, add, scatter_finite,
            f"{band}: no finite observation time.",
            f"{band}: flux is missing or not positive.",
            f"{band}: flux error is missing or not positive.",
            f"{band}: depth exceeds floating-point range.",
            f"{band}: no baseline magnitude for ESA error renormalization.",
            f"{band}: depth uncertainty outside floating-point range.",
        ))
    flag_checks = (
        ("phot_ccd_proc_flags", "No phot_ccd_proc_flags in epoch photometry."),
        ("transit_acq_flags", "No transit_acq_flags in epoch photometry."),
        ("transit_proc_flags", "No transit_proc_flags in epoch photometry."),
        ("xp_ccd_info_flags", "No xp_ccd_info_flags in epoch photometry."),
    )
    for row in rows:
        notes = []
        for (k_time, k_flux, k_err, k_renorm, k_depth, k_pub, k_adj,
             center, scatter, reason, add, scatter_finite,
             msg_time, msg_flux, msg_err, msg_range, msg_no_mag, msg_unc_range) in band_specs:
            flux = row[k_flux]
            error = row[k_err]
            pos_err = error is not None and 0 < error < _INF
            renormalized = _hypot(error, add) if pos_err and add is not None else None
            row[k_renorm] = renormalized
            depth = published = adjusted = None
            if row[k_time] is None:
                notes.append(msg_time)
            pos_flux = flux is not None and 0 < flux < _INF
            if not pos_flux:
                notes.append(msg_flux)
            if not pos_err:
                notes.append(msg_err)
            if reason:
                notes.append(reason)
            else:
                if pos_flux:
                    val = 1.0 - flux / center
                    if _NEG_INF < val < _INF:
                        depth = val
                    else:
                        notes.append(msg_range)
                if pos_err:
                    val = error / center
                    published = val if _NEG_INF < val < _INF else None
                    if renormalized is not None and 0 < renormalized < _INF and scatter_finite:
                        adj_val = max(renormalized / center, scatter)
                        adjusted = adj_val if _NEG_INF < adj_val < _INF else None
                    elif add is None:
                        notes.append(msg_no_mag)
                    else:
                        notes.append(msg_unc_range)
            row[k_depth] = depth
            row[k_pub] = published
            row[k_adj] = adjusted
        for name, msg in flag_checks:
            if row.get(name) is None:
                notes.append(msg)
        pflags = row["phot_ccd_proc_flags"]
        if pflags is not None and None in pflags:
            notes.append("Some epoch photometry CCD processing flag slots are null.")
        row["photometry_reason"] = " ".join(notes) or None
    result = {}
    for band in PHOT_BANDS:
        error_key = f"{band}_depth_error"
        calibrated = additions[band] is not None
        weight_key = error_key if calibrated else f"{band}_depth_error_published"
        depth_key = f"{band}_depth"
        values = [(r[depth_key], r[weight_key]) for r in marked
                  if (not masked or r["transit_id"] not in masked) and r[depth_key] is not None
                  and positive(r[weight_key])]
        depth, error = weighted_depth(values)
        if values:
            if not calibrated:
                error = None
                reasons.append(f"{band}: event depth error unavailable without baseline magnitude "
                               "for ESA error renormalization.")
            if len(values) < len(marked):
                reasons.append(f"{band}: event depth uses {len(values)} of {len(marked)} marked transits.")
        elif marked:
            reasons.append(f"{band}: no marked transit with a usable depth and uncertainty.")
        result[f"{band}_event_depth"] = depth
        result[f"{band}_event_depth_error"] = error
    return result


def ccd_values(af, phot_flags):
    values = {"af_flux": None, "af_flux_error": None, "ccd_acq_flags": None, "ccd_proc_flags": None,
              "n_af_present": None, "n_af_bit7": None}
    if af is None:
        return dict(values, af_reason="No epoch CCD photometry row for transit.")
    reasons = []
    af_flags = array(af, "phot_ccd_proc_flags", PHOT_FLAG_COUNT)
    for name, size in (("af_flux", AF_COUNT), ("af_flux_error", AF_COUNT),
                       ("ccd_acq_flags", ACQ_COUNT), ("ccd_proc_flags", PROC_COUNT)):
        values[name] = array(af, name, size)
        if values[name] is None:
            reasons.append(f"Missing {name} array.")
        elif name in ("af_flux", "af_flux_error"):
            values[name] = [finite_value(x) for x in values[name]]
    if values["af_flux"] is not None:
        present = [i for i, flux in enumerate(values["af_flux"]) if flux is not None]
        values["n_af_present"] = len(present)
        preferred = af_flags if phot_flags is None else phot_flags
        flags = preferred[AF_SLOTS] if preferred is not None else [None] * AF_COUNT
        if any(flags[i] is None for i in present):
            reasons.append("Missing epoch photometry processing flags for AF CCDs with flux.")
        elif present:
            values["n_af_bit7"] = sum(bool(flags[i] & config.BIT7) for i in present)
        if not present:
            reasons.append("No finite AF1 to AF9 fluxes.")
        elif any(values[name] is not None and any(x is None for x in values[name])
                 for name in ("af_flux", "af_flux_error", "ccd_acq_flags", "ccd_proc_flags")):
            reasons.append("Some CCD array slots are null.")
    if af_flags is not None and phot_flags is not None and af_flags != phot_flags:
        reasons.append("CCD and transit photometry processing flags differ; count uses transit flags.")
    return dict(values, af_reason=" ".join(reasons) or None)


def positions(source, marked):
    if not marked:
        return []
    names = ("ra", "dec", "ref_epoch", "pmra", "pmdec")
    if source is None:
        return [(None, None, "No ESA source row.")] * len(marked)
    missing = [name for name in names if finite_value(source[name]) is None]
    if missing:
        return [(None, None, "Cannot propagate without " + ", ".join(missing) + ".")] * len(marked)
    ra, dec, epoch, pmra, pmdec = (source[name] for name in names)
    ref = SkyCoord(ra=ra * u.deg, dec=dec * u.deg, frame="icrs")
    epochs = Time(GAIA_EPOCH_JD, [row["g_time"] for row in marked], format="jd", scale="tcb").jyear
    # Propagate the catalogued angular proper motion without parallax or perspective terms.
    result = ref.directional_offset_by(math.atan2(pmra, pmdec) * u.rad,
                                       math.hypot(pmra, pmdec) * (epochs - epoch) * u.mas)
    return [(float(ra), float(dec), None) for ra, dec in zip(result.ra.deg, result.dec.deg, strict=True)]


def _apply_batch_positions(batch_items):
    """Vectorized equivalent of positions() across many sources in build()."""
    names = ("ra", "dec", "ref_epoch", "pmra", "pmdec")
    valid_rows = []
    ras, decs, ref_epochs, pas, pms, gtimes = [], [], [], [], [], []
    for source, marked_rows in batch_items:
        if source is None:
            for row in marked_rows:
                row["ra"] = None
                row["dec"] = None
                row["position_reason"] = "No ESA source row."
            continue
        missing = [name for name in names if finite_value(source[name]) is None]
        if missing:
            msg = "Cannot propagate without " + ", ".join(missing) + "."
            for row in marked_rows:
                row["ra"] = None
                row["dec"] = None
                row["position_reason"] = msg
            continue
        ra, dec, epoch, pmra, pmdec = (source[name] for name in names)
        pa_rad = math.atan2(pmra, pmdec)
        pm_mas = math.hypot(pmra, pmdec)
        for row in marked_rows:
            valid_rows.append(row)
            ras.append(ra)
            decs.append(dec)
            ref_epochs.append(epoch)
            pas.append(pa_rad)
            pms.append(pm_mas)
            gtimes.append(row["g_time"])
    if not valid_rows:
        return
    ref = SkyCoord(ra=np.asarray(ras, dtype=float) * u.deg, dec=np.asarray(decs, dtype=float) * u.deg, frame="icrs")
    epochs = Time(GAIA_EPOCH_JD, gtimes, format="jd", scale="tcb").jyear
    result = ref.directional_offset_by(
        np.asarray(pas, dtype=float) * u.rad,
        np.asarray(pms, dtype=float) * (epochs - np.asarray(ref_epochs, dtype=float)) * u.mas,
    )
    for row, r_ra, r_dec in zip(valid_rows, result.ra.deg, result.dec.deg, strict=True):
        row["ra"] = float(r_ra)
        row["dec"] = float(r_dec)
        row["position_reason"] = None


def source_events(candidate, packet, phot, ast, af, source, origin, window_at=None, *, replayed=None,
                  measured_angles=True, gaps=None, _defer_positions=False, source_astrometry=None):
    from .artefact_tests import PhotoGaps, transit_mask

    gaps = gaps if gaps is not None else PhotoGaps(None)
    sid = candidate["source_id"]
    if phot or origin is not None:
        calibration_receipt.require_bulk_lightcurve_origins([dict(source_id=sid, origin=origin)])
    start, end = candidate["t_start"], candidate["t_end"]
    if start is not None and end is not None and not start <= end:
        raise ValueError(f"Invalid event window for source {sid}")
    # Exact lists do not mask the time between marks. Verified detector replay
    # retains its own window semantics.
    if (candidate["listed_transit_ids"] and candidate.get("event_window_source") != "verified_detector_replay"
            or candidate.get("transit_id") is not None):
        start = end = None
    def bounds(row):
        if window_at is None:
            return start, end
        time = finite_value(row["g_obs_time"])
        return (None, None) if time is None else window_at(time)

    rows = [light_row(row, ast.get(tid), origin, *bounds(row), measured_angles=measured_angles,
                      source_astrometry=source_astrometry)
            for tid, row in phot.items()]
    rows.sort(key=lambda row: (row["g_time"] is None, row["g_time"], row["transit_id"]))
    by_id = {row["transit_id"]: row for row in rows}
    reasons = []
    if not rows:
        reasons.append("No epoch photometry transits from the admitted ESA product.")
    elif not any(row["valid"] for row in rows):
        reasons.append("No valid G transits.")
    selection = None
    if replayed is not None and window_at is None:
        if ((sid, candidate["event_id"]) != (replayed["source_id"], replayed["event_id"])
                or (candidate["event_sign"] is not None and candidate["event_sign"] != replayed["sign"])):
            reasons.append("Replay does not match the selected candidate event identity or sign.")
        else:
            selection = replay_selection(replayed, by_id, reasons)
    replay_used = selection is not None
    if selection is None:
        selection = mark(rows, by_id, candidate, reasons, predicted_windows=window_at is not None)
    else:
        lo = replayed["t_start"] - config.WINDOW_PAD_D
        hi = replayed["t_end"] + config.WINDOW_PAD_D
        for row in rows:
            row["in_window"] = row["g_time"] is not None and lo <= row["g_time"] <= hi
    ids, basis = selection
    uncertain = _uncertain_marks(rows, by_id, candidate, predicted_windows=window_at is not None,
                                 replayed=replayed if window_at is None else None, replay_used=replay_used)
    marked = [row for row in rows if row["transit_id"] in ids]
    times = [row["g_time"] for row in marked]
    groups = dict(zip((row["transit_id"] for row in marked), tier_evidence.scan_indices(times), strict=True))
    scans = max(groups.values(), default=0)
    source_mag = (source or {}).get("phot_g_mean_mag")
    masked = set()
    for row in rows:
        t = row["g_time"]
        tid = row["transit_id"]
        is_marked = tid in ids
        row["marked"] = is_marked
        mask_result, mask_reason = transit_mask(row, gaps, source_mag, af=af.get(tid) if af else None)
        row["test4_mask_result"] = mask_result
        row["test4_mask_reason"] = mask_reason
        if row["valid"] and mask_result == config.FAILED:
            masked.add(tid)
        row["baseline"] = (
            tier_evidence.c5_baseline_state(
                mark_basis=basis, valid=row["valid"], marked=is_marked, in_window=row["in_window"],
                g_time=t, marked_times=times, test4_mask_result=mask_result,
            ) == "BASELINE"
        )
        if is_marked:
            row["scan_index"] = groups[tid]
    if masked & ids:
        reasons.append("Test 4 masks exclude affected marks from event depth but retain the marked transit IDs.")
    event_depth = depth_values(rows, marked, reasons, masked=masked)
    match = None
    if packet is not None and packet["event_transits"] is not None:
        dossier = packet["event_transits"]
        check_list(dossier, by_id, "Dossier-listed", reasons)
        match = set(dossier) == ids
        if not match:
            reasons.append("Dossier event transit set differs from reconstructed marks.")

    g_depth = event_depth["g_event_depth"]
    other = None
    if not marked:
        reasons.append("No marked transits; event times and depths unavailable.")
    n_baseline = sum(row["baseline"] for row in rows)
    if g_depth is None:
        reasons.append("Other dip transits cannot be counted without G event depth.")
    elif n_baseline < config.MIN_SIGMA_BASELINE:
        reasons.append("Other dip transits need at least 10 G baseline transits for a sigma decision.")
    elif event_depth["g_event_depth_error"] is None:
        reasons.append("Other dip transits cannot be counted without renormalized G depth errors.")
    else:
        other = sum(row["valid"] and not row["marked"] and not row["in_window"] and row["transit_id"] not in masked
                    and row["g_depth"] is not None and positive(row["g_depth_error"])
                    and row["g_depth"] >= max(OTHER_DIP_SIGMA * row["g_depth_error"], OTHER_DIP_SHARE * g_depth)
                    for row in rows)
    marked_rows = []
    if af:
        af_additional = additional_flux_error("af", baseline_magnitude(rows, "g"))
        _hypot = math.hypot
        for row in rows:
            epoch = af.get(row["transit_id"])
            if epoch is None:
                row["af_flux_error_renormalized"] = None
                continue
            errors = epoch.get("af_flux_error")
            if errors is None:
                row["af_flux_error_renormalized"] = None
                continue
            if len(errors) != AF_COUNT:
                raise ValueError(f"Transit {epoch['transit_id']} af_flux_error has {len(errors)} slots, expected {AF_COUNT}")
            if af_additional is None:
                row["af_flux_error_renormalized"] = [None] * AF_COUNT
            else:
                row["af_flux_error_renormalized"] = [
                    _hypot(e, af_additional) if e is not None and 0 < e < _INF else None for e in errors
                ]
    else:
        for row in rows:
            row["af_flux_error_renormalized"] = None
    pos_list = [(None, None, None)] * len(marked) if _defer_positions else positions(source, marked)
    for row, (ra, dec, reason) in zip(marked, pos_list, strict=True):
        ccd = ccd_values(af.get(row["transit_id"]), row["phot_ccd_proc_flags"])
        marked_rows.append(dict(row, **ccd, mark_basis=basis, test4_masked=row["transit_id"] in masked,
                                ra=ra, dec=dec, position_reason=reason))
    n_episodes, recurrence = episodes(rows)
    summary = dict(source_id=sid, n_transits=len(rows), n_valid=sum(row["valid"] for row in rows),
                   n_marked=len(marked), n_distinct_scans=scans, single_scan_event=(scans == 1) if marked else None,
                   n_episodes=n_episodes, recurrence=recurrence,
                   n_baseline=n_baseline, **event_depth,
                   t_first_marked=times[0] if times else None, t_last_marked=times[-1] if times else None,
                   mark_basis=basis, n_other_dip_transits=other, events_reason=" ".join(reasons) or None,
                   dossier_event_transits_match=match, uncertain_mark_candidates=uncertain)
    return rows, marked_rows, summary


def product_rows(data, product, sources, *, strict_bucket):
    schema = pa.schema([field for field in SCHEMAS[product] if field.name not in ("run", "directory")])
    path = data / "esa" / f"{product}.parquet"
    if product == "ast":
        from .fetch_esa import LEGACY_AST_SCHEMA, SCHEMAS as ESA_SCHEMAS
        names = set(pq.read_schema(path).names)
        if names == set(ESA_SCHEMAS["ast"].names):
            schema = ESA_SCHEMAS["ast"]
        elif names == set(LEGACY_AST_SCHEMA.names):
            schema = LEGACY_AST_SCHEMA
    rows = parquet_rows(path, schema, filters=[("source_id", "in", sorted(sources))])
    if strict_bucket:
        from .fetch_routed import candidate_receipts

        candidate_receipts(data, product, rows, sources)
    results = defaultdict(dict)
    for row in rows:
        add_transit(results[row["source_id"]], row, product)
    return results


def add_transit(rows, row, product):
    tid = row["transit_id"]
    if tid is None or tid <= 0 or tid in rows:
        raise ValueError(f"Invalid or duplicate {product} transit ID {tid} for source {row['source_id']}")
    rows[tid] = row


def bulk_source_ids(data):
    manifest = data / "esa" / "bulk_manifest.json"
    if not manifest.is_file():
        return set()
    entries = json.loads(manifest.read_text(encoding="utf-8"))
    return {sid for entry in entries for sid in entry["source_ids"]}


def phot_sources(data):
    log = data / "esa" / "log.parquet"
    if not log.is_file():
        return {}
    columns = ["source_id", "url", "query"]
    if "endpoint" in pq.read_schema(log).names:
        columns.append("endpoint")
    rows = pq.read_table(log, columns=columns,
                         filters=[("product", "=", "phot"), ("status", "=", "RETURNED")])
    result = {}
    for row in rows.to_pylist():
        if row.get("endpoint") in ("bucket", "dza"):
            result[row["source_id"]] = row["endpoint"]
        elif (row["url"] or "").startswith("https://xrootd01.desrc.tudastro.de:1095/data-gaia/tiles/"):
            if json.loads(row["query"]).get("endpoint") == "dza":
                result[row["source_id"]] = "dza"
    return result


def _non_fixed_event_rows(data, fixed_ids, *, all_candidates=None, non_fixed_provenance=None):
    """Build candidate-shaped event rows for verified non-fixed Tier A sources from tiers/tiers.parquet."""
    from . import shortlist_scope, window_provenance

    admitted, all_verified_ids = shortlist_scope.read_shortlist_selection(
        data / "tiers" / "tiers.parquet",
        data_root=data,
        require_sign_columns=True,
        require_origin_flags=True,
    )
    fixed_rows, non_fixed_rows = shortlist_scope.partition_by_origin(admitted)
    all_ids = set(fixed_ids) if all_candidates is None else set(all_candidates)
    verify_tiers_roster_match(all_ids, set(fixed_ids), fixed_rows, all_verified_ids)
    if all_candidates is not None and all_ids != set(fixed_ids):
        for tier_row in non_fixed_rows:
            sid = tier_row["source_id"]
            existing = all_candidates.get(sid)
            if (existing is None or existing.get("event_id") != tier_row.get("event_id")
                    or existing.get("event_sign") != tier_row.get("event_sign")):
                raise ValueError(f"Verified non-fixed tier row disagrees with candidates/candidates.parquet for {sid}")
        return []
    if not non_fixed_rows:
        return []
    prov_path = (data / "tiers" / window_provenance.TABLE) if non_fixed_provenance is None else Path(non_fixed_provenance)
    if not prov_path.is_file():
        raise ValueError(f"Missing verified non-fixed event provenance table: {prov_path}")
    prov_table = pq.read_table(prov_path)
    if not prov_table.schema.equals(window_provenance.SCHEMA, check_metadata=True):
        raise ValueError("Unexpected non-fixed event provenance schema")
    records = {}
    for rec in prov_table.to_pylist():
        key = window_provenance.key(rec)
        if key in records:
            raise ValueError(f"Duplicate non-fixed event provenance key {key!r}")
        records[key] = rec
    extra = []
    for tier_row in non_fixed_rows:
        sid, eid = tier_row["source_id"], tier_row.get("event_id")
        if not isinstance(eid, str) or not eid:
            raise ValueError(f"Verified non-fixed Tier A source {sid} lacks event_id")
        rec = records.get((sid, eid))
        if rec is None:
            raise ValueError(f"Non-fixed event provenance missing {(sid, eid)!r}")
        if (rec["gate_passed"] is not True
                or rec["event_window_source"] not in window_provenance.CANDIDATE_SOURCES
                or rec["event_window_source"] == "none"
                or rec["event_sign"] != tier_row["event_sign"]):
            raise ValueError(f"Non-fixed event provenance does not admit {(sid, eid)!r}")
        extra.append({
            "source_id": sid,
            "event_id": eid,
            "event_sign": tier_row["event_sign"],
            "event_window_source": rec["event_window_source"],
            "t_start": rec["t_start"],
            "t_end": rec["t_end"],
            "original_marked": rec["n_marked_transits"],
            "transit_id": rec["transit_id"],
            "listed_transit_ids": rec["listed_transit_ids"],
            "window_reason": rec["reason"],
        })
    return extra


def _phot_rows_from_table(data, table, sources, *, strict_bucket):
    schema = pa.schema([field for field in SCHEMAS["phot"] if field.name not in ("run", "directory")])
    if len(set(table.schema.names)) != len(table.schema.names):
        raise ValueError("esa/phot.parquet has duplicate columns")
    for field in schema:
        if field.name not in table.schema.names:
            raise ValueError(f"esa/phot.parquet missing column {field.name}")
        if table.schema.field(field.name).type != field.type:
            raise ValueError(f"esa/phot.parquet.{field.name}: expected {field.type}, got {table.schema.field(field.name).type}")
    projected = table.select(schema.names)
    source_set = set(sources)
    rows = [row for row in projected.to_pylist() if row["source_id"] in source_set]
    if strict_bucket:
        from .fetch_routed import candidate_receipts

        candidate_receipts(data, "phot", rows, sources)
    results = defaultdict(dict)
    for row in rows:
        add_transit(results[row["source_id"]], row, "phot")
    return results


def read_source_astrometry(data, sources):
    """Per-source DR4 astrometry for Eq. 75 by source_id; empty when the file is not staged (fail closed)."""
    path = data / SOURCE_ASTROMETRY_FILE
    if not path.is_file():
        return {}
    result = {}
    for row in parquet_rows(path, SOURCE_ASTROMETRY_TABLE, filters=[("source_id", "in", sorted(sources))]):
        if row["source_id"] in result:
            raise ValueError(f"Duplicate source astrometry row for {row['source_id']}")
        result[row["source_id"]] = row
    return result


def _rows_to_table(rows, schema):
    if not rows:
        return pa.Table.from_pylist([], schema=schema)
    try:
        cols = list(zip(*map(itemgetter(*schema.names), rows)))
    except KeyError:
        return pa.Table.from_pylist(rows, schema=schema)
    return pa.Table.from_arrays([pa.array(col, type=field.type) for col, field in zip(cols, schema, strict=True)], schema=schema)


def build(data, *, predicted_windows=None, candidate=True, gaps=None, event_log_context=None,
          admit_verified_tiers=False, non_fixed_provenance=None):
    """Write science-only events. Packet comparisons are built by a separate cloud step."""
    if admit_verified_tiers and not candidate:
        raise ValueError("admit_verified_tiers requires candidate (bucket-verified) mode")
    roster = parquet_rows(data / "candidates" / "candidates.parquet", CANDIDATE_SCHEMA)
    if candidate:
        from .window_provenance import require_candidates

        require_candidates(data, roster)
    if gaps is None:
        from .artefact_tests import PhotoGaps, load_gaps, read_log

        if (data / "esa" / "gaia_gap.parquet").exists():
            gaps = PhotoGaps(*load_gaps(data, read_log(data), candidate=candidate))
        else:
            gaps = PhotoGaps(None)
    all_ids, fixed_ids = split_roster_ids(roster)
    candidates = {row["source_id"]: row for row in roster}
    if set(candidates) != all_ids:
        raise ValueError("Candidate roster ID mismatch")
    if admit_verified_tiers:
        for row in _non_fixed_event_rows(data, fixed_ids, all_candidates=candidates,
                                         non_fixed_provenance=non_fixed_provenance):
            sid = row["source_id"]
            if sid in candidates:
                raise ValueError(f"Duplicate source_id across candidates and verified tiers: {sid}")
            candidates[sid] = row
    predicted_windows = predicted_windows or {}
    if predicted_windows.keys() - candidates.keys():
        raise ValueError("Predicted windows include a source outside the input population")
    phot_path = calibration_receipt.checked_regular_file(data, "esa/phot.parquet", "ESA photometry")
    if phot_path is not None:
        phot_table_sha = calibration_receipt.file_sha256(phot_path)
        phot_table = pq.read_table(phot_path)
        phot_product = _phot_rows_from_table(data, phot_table, candidates, strict_bucket=candidate)
    else:
        phot_table_sha = phot_table = None
        phot_product = product_rows(data, "phot", candidates, strict_bucket=candidate)
    products = [
        phot_product,
        product_rows(data, "ast", candidates, strict_bucket=candidate),
        product_rows(data, "af", candidates, strict_bucket=candidate),
    ]
    phot_batches = calibration_receipt.verify_phot_batches(
        data, _phot_table=phot_table, _phot_table_sha256=phot_table_sha,
    )
    del phot_table
    batch_origins = phot_batches["source_origins"]
    sources = {}
    rows = parquet_rows(data / "esa" / "source.parquet", SOURCE_INPUT,
                        filters=[("source_id", "in", sorted(candidates))])
    if candidate:
        from .fetch_routed import candidate_receipts

        candidate_receipts(data, "source", rows, candidates)
    for row in rows:
        sid = row["source_id"]
        if sid in sources:
            raise ValueError(f"Duplicate ESA source row for {sid}")
        sources[sid] = row
    source_astrometry = read_source_astrometry(data, candidates)
    lightcurve, marked, resolved = [], [], []
    batch_positions = []
    for sid, event in sorted(candidates.items()):
        phot, ast, af = [product.get(sid, {}) for product in products]
        if candidate:
            if sid in batch_origins and batch_origins[sid] != "bucket":
                raise ValueError(f"Candidate source {sid} requires bucket photometry, got {batch_origins[sid]!r}")
            origin = "bucket"
        else:
            origin = batch_origins.get(sid)
        # Epoch astrometry contributes optional blend diagnostics, not science angles.
        src = sources.get(sid)
        light_rows, marked_rows, record = source_events(event, None, phot, ast, af, src, origin,
                                                        predicted_windows.get(sid), measured_angles=False, gaps=gaps,
                                                        _defer_positions=True,
                                                        source_astrometry=source_astrometry.get(sid))
        lightcurve.extend(light_rows)
        if marked_rows:
            batch_positions.append((src, marked_rows))
            marked.extend(marked_rows)
        resolved.append(record)
    _apply_batch_positions(batch_positions)
    calibration_receipt.require_bulk_lightcurve_origins(lightcurve)
    calibration_receipt.require_bulk_lightcurve_origins(marked)
    log = event_log.load(data) if event_log_context is None else event_log_context
    for row in marked:
        row.update(log.annotations(row["transit_id"]))
    out = data / "events"
    out.mkdir(parents=True, exist_ok=True)
    for name, rows in zip(OUTPUTS, (lightcurve, marked, resolved), strict=True):
        pq.write_table(_rows_to_table(rows, OUTPUTS[name]), out / f"{name}.parquet", compression="zstd")
    ev_outputs = {f"{name}_sha256": calibration_receipt.file_sha256(out / f"{name}.parquet") for name in OUTPUTS}
    ev_inputs = {
        "candidates": calibration_receipt.digest_entry(data, "candidates/candidates.parquet", "candidates"),
        "esa_phot": {"sha256": phot_batches["phot_parquet_sha256"], "absent_reason": None},
        "esa_phot_batches": {"sha256": phot_batches["phot_batches_sha256"], "absent_reason": None},
        "esa_ast": calibration_receipt.digest_entry(data, "esa/ast.parquet", "esa_ast"),
        "esa_af": calibration_receipt.digest_entry(data, "esa/af.parquet", "esa_af"),
        "esa_source": calibration_receipt.digest_entry(data, "esa/source.parquet", "esa_source"),
        "esa_source_astrometry": calibration_receipt.digest_entry(
            data, SOURCE_ASTROMETRY_FILE, "esa_source_astrometry",
            absent_reason=f"{SOURCE_ASTROMETRY_FILE} not present on disk: {OFFSET_NO_SOURCE_ASTROMETRY}",
        ),
        "esa_gaia_gap": calibration_receipt.digest_entry(
            data, "esa/gaia_gap.parquet", "esa_gaia_gap", absent_reason="esa/gaia_gap.parquet not present on disk",
        ),
    }
    summary = {"lightcurve": len(lightcurve), "marked": len(marked), "sources": len(resolved),
               "event_log": log.summary(),
               "sources_with_marks": sum(row["n_marked"] > 0 for row in resolved),
               "single_scan_sources": sum(row["n_distinct_scans"] == 1 for row in resolved),
               "sources_with_two_or_more_scans": sum(row["n_distinct_scans"] >= 2 for row in resolved),
               "mark_basis": dict(Counter(row["mark_basis"] for row in resolved)),
               "dossier_event_transits_match": {
                   label: sum(row["dossier_event_transits_match"] is value for row in resolved)
                   for label, value in (("match", True), ("mismatch", False), ("unavailable", None))
               },
               "provenance": {
                   "scan_group_d": config.SCAN_GROUP_D,
                   "ccd_min_n_obs": config.ccd_rule_provenance(),
                   "phot_batches_count": phot_batches["batch_count"],
                   "phot_origin_counts": dict(Counter(row["origin"] for row in lightcurve)),
                   "inputs": ev_inputs,
                   "outputs": ev_outputs,
               }}
    tmp_summary = (out / "summary.json").with_suffix(".tmp")
    tmp_summary.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp_summary.replace(out / "summary.json")
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--check-provenance", action="store_true", help="Validate a restored candidate roster only")
    parser.add_argument("--admit-verified-tiers", action="store_true",
                        help="Widen the bucket-verified event roster with verified non-fixed Tier A sources from tiers/tiers.parquet")
    parser.add_argument("--if-non-fixed-admitted", action="store_true",
                        help="Verify tiers/tiers.parquet and exit 0 without rewriting events/ when no non-fixed Tier A rows exist")
    parser.add_argument("--non-fixed-provenance", type=Path,
                        help="Verified window_provenance Parquet for admitted non-fixed Tier A sources (defaults to DATA/tiers/event_provenance.parquet)")
    args = parser.parse_args(argv)
    if args.check_provenance:
        from .window_provenance import require_candidates

        require_candidates(args.data, parquet_rows(args.data / "candidates/candidates.parquet", CANDIDATE_SCHEMA))
        return
    if args.if_non_fixed_admitted:
        if not args.admit_verified_tiers:
            parser.error("--if-non-fixed-admitted requires --admit-verified-tiers")
        from . import shortlist_scope

        admitted, _ = shortlist_scope.read_shortlist_selection(
            args.data / "tiers/tiers.parquet",
            data_root=args.data,
            require_sign_columns=True,
            require_origin_flags=True,
        )
        _, non_fixed = shortlist_scope.partition_by_origin(admitted)
        if not non_fixed:
            return
    print(json.dumps(build(args.data, admit_verified_tiers=args.admit_verified_tiers,
                           non_fixed_provenance=args.non_fixed_provenance), sort_keys=True))
