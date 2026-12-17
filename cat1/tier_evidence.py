"""Pure Tier-A evidence core and C2 conservative veto: grouping, C5 baseline, and F1-F3."""

from bisect import bisect_right
import csv
from dataclasses import dataclass
from functools import lru_cache
import hashlib
import io
import json
import math
import numbers
from pathlib import Path
from statistics import median
from weakref import WeakKeyDictionary

from . import config

DECIDING_SCAN_TESTS = ("neighbour_result", "moving_object_result", "time_cluster_result")
# Governance tokens (TIER_CENTRAL_DESIGN.md C2/C3; PREREGISTRATION.md:991; artefact_tests.py:545; DECISIONS_OPEN.md D12).
WINDOW_MARK_BASES = frozenset(("WINDOW_ALL", "WINDOW_TOP_N", "WINDOW_FEWER"))
# Photometric signs defining a flux-ranking direction for WINDOW_TOP_N
# (docs/PREREGISTRATION.md:21-23,346-348,355-357,478; cat1/events.py:222-226).
WINDOW_TOP_N_EVENT_SIGNS = frozenset(("dip", "brightening"))
D12_INTERIM_REASON = "pooled calibration failure (D12 interim)"
CALIBRATION_STATUS_VALUES = frozenset((config.PASSED, config.FAILED, config.NOT_TESTABLE, config.NOT_CALIBRATED))
# Rule 28: C5 preregistered baseline rule (docs/PREREGISTRATION.md:30-31 "Baseline transits: valid, not marked,
# outside every event window, and more than 0.5 d from every marked transit", :813-814 "Exclude definite masks from
# ... the photometric baseline"); UNRESOLVED implements AGENTS rule 16 fail-closed handling.
# No external literature source found for these three state labels (checked 2026-12-08: docs/PREREGISTRATION.md,
# docs/CALIBRATION_PLAN.md, docs/design/TIER_CENTRAL_DESIGN.md); governance labels chosen after seeing DR4 data.
C5_BASELINE_STATES = ("BASELINE", "EXCLUDED", "UNRESOLVED")
KNOWN_MARK_BASES = frozenset((
    "WINDOW_ALL",
    "WINDOW_TOP_N",
    "WINDOW_FEWER",
    "CAMPAIGN_TRANSIT_LIST",
    "REPLAYED_DETECTOR_MARKS",
    "RECOVERED_DETECTOR_WINDOW",
    "FRESH_DETECTOR_MARKS",
    "NONE",
))
# Rule 28: ESA Gaia DR4 photometric error renormalization coefficients
# (https://www.cosmos.esa.int/web/gaia/dr4-coefficients-for-photometric-error-renormalization;
# docs/PREREGISTRATION.md:771-775; cat1/calibration/inputs.py:61-62 K1_ERRORS_SHA256).
# SHA-256 of checked-in cat1/data/AdditionalErrorsGfov.csv (1,249 B, 36 rows, 3.25..20.75 +/- 0.25 mag),
# added in commit 1ec85c33 (2026-12-06); pinned after DR4.
# No ESA ZIP hash, URL or retrieval date is recorded in this repository.
GFOV_TABLE_PATH = Path(__file__).with_name("data") / "AdditionalErrorsGfov.csv"
GFOV_TABLE_SHA256 = "ab1ace3f92c9f65d21ef4b0be7441d3fd6da8c5d452b4f6a5aa718004ee86bf3"
GFOV_TABLE_COLUMNS = ("gfov_mag", "AdditionalFluxError", "gfov_mag_lo", "gfov_mag_hi")
GFOV_TABLE_COLUMN_SET = frozenset(GFOV_TABLE_COLUMNS)
GFOV_TABLE_ROW_COUNT = 36
GFOV_TABLE_MAG_MIN = 3.25
GFOV_TABLE_MAG_MAX = 20.75
GFOV_TABLE_HALF_BIN = 0.25

# Named boolean rule (tierredesign1): all boolean keys in VetoInputs accept strictly Python bool
# (type(v) is bool). numpy.bool_, strings ("true"/"false"), and integers (1/0) raise ValueError.
STRICT_BOOL_RULE = "Python bool only; numpy.bool_, strings, and ints raise ValueError"


EVIDENCE_COLUMN_DESCRIPTIONS = {
    "baseline.median_mag": "Nominal median published G magnitude over C5 baseline rows with finite g_mag (docs/PREREGISTRATION.md:762-765).",
    "baseline.additional_flux_error": "Nominal ESA G FoV AdditionalFluxError looked up at baseline.median_mag.",
    "episode.sigma": "Nominal C5 episode fractional uncertainty max(s_B, median(u_j)) using baseline.additional_flux_error.",
    "episode.significance": "Nominal C5 episode significance D_E / episode.sigma used by decide().",
    "episode.conservative_sigma": "Separate conservative E2 uncertainty max(episode.sigma, sig_e_hi) populated when e2_ok is True, else None.",
    "episode.conservative_significance": "Separate conservative E2 significance min(episode.significance, s_e_hi) populated when e2_ok is True, else None; never raises a tier.",
    "clean_g_event_depth": "Nominal C5 inverse-variance weighted clean G event depth over marked transits in retained clean scans.",
    "clean_g_event_depth_error": "Nominal C5 inverse-variance weighted uncertainty on clean_g_event_depth.",
    "conservative_clean_g_event_depth_error": "Separate conservative E2 uncertainty max(clean_g_event_depth_error, err_hi) populated when e2_ok is True, else None.",
    "min_episode_significance": "Nominal minimum episode.significance across retained clean episodes.",
    "conservative_min_episode_significance": "Separate conservative minimum episode.conservative_significance populated when e2_ok is True, else None.",
}


@dataclass(frozen=True)
class VetoInputSpec:
    """Typed schema specification for one top-level key read by parse_veto_inputs."""

    key: str
    allowed_type: str
    allowed_values: str
    on_absent: str
    on_none: str
    default_safety_rationale: str


VETO_INPUT_SPECS = {
    s.key: s
    for s in (
        VetoInputSpec("source_id", "int/Integral (no bool)", "0 < int(v) < 2**63", "error", "error",
                      "Required int64 key; absent or None raises ValueError."),
        VetoInputSpec("transits", "list/tuple[dict]", "valid TransitRecord dicts with unique transit_id", "error", "error",
                      "Required photometry input; absent or None raises ValueError."),
        VetoInputSpec("scan_outcomes", "list/tuple/dict[dict]", "valid ScanOutcomeRecord dicts keyed by scan_index", "error", "error",
                      "Required scan outcomes; absent or None raises ValueError."),
        VetoInputSpec("mark_basis", "str | None", "KNOWN_MARK_BASES (unknown str vetoes)", "veto", "veto",
                      "Absent, None, or unknown mark_basis emits veto:provenance_unverified."),
        VetoInputSpec("provenance_verified", "Python bool | None", "True passes; False/None/absent vetoes", "veto", "veto",
                      "Absent, None, or False emits veto:provenance_unverified; non-bool raises ValueError."),
        VetoInputSpec("phot_g_mean_mag", "Real (no bool) | None", "finite Real passes; NaN/inf/None/absent vetoes", "veto", "veto",
                      "Absent, None, NaN, or inf emits veto:provenance_unverified; non-Real raises ValueError."),
        VetoInputSpec("event_sign", "str | None", "WINDOW_TOP_N requires dip or brightening", "veto", "veto",
                      "Absent, None, or non-photometric sign emits veto:uncertain_mark_window_invalid under WINDOW_TOP_N."),
        VetoInputSpec("calibration_status", "str | None", "PASSED passes; NOT_CALIBRATED/NOT_TESTABLE/FAILED/absent/None vetoes", "veto", "veto",
                      "Explicit calibration required (D12=(a) strict, Q1 NOT_CALIBRATED); absent/None emits veto:not_calibrated_bin."),
        VetoInputSpec("not_calibrated_bin", "Python bool | None", "True/None vetoes; absent defaults False", "optional_default", "veto",
                      "Absent False is safe because mandatory calibration_status vetoes unless explicitly PASSED; None/True vetoes."),
        VetoInputSpec("pooled_calibration_failed", "Python bool | None", "True/None vetoes D12; absent defaults False", "optional_default", "veto",
                      "Additive D12 interim veto trigger; cannot grant calibration without calibration_status=PASSED; None/True vetoes."),
        VetoInputSpec("d12_pooled_failure", "Python bool | None", "True/None vetoes D12; absent defaults False", "optional_default", "veto",
                      "Alias of pooled_calibration_failed; additive veto trigger only; None/True vetoes."),
        VetoInputSpec("verified_source_failed", "Python bool", "True forces FAILED; absent defaults False", "optional_default", "error",
                      "Additive upstream deciding failure override; True only makes status stricter (FAILED); None raises ValueError."),
        VetoInputSpec("verified_source_failure_reasons", "list/tuple[non-blank str]", "non-empty forces FAILED; blank raises ValueError; absent defaults ()", "optional_default", "error",
                      "Additive deciding failure reasons; non-empty only forces FAILED; None, non-str, or blank raises ValueError."),
        VetoInputSpec("gfov_table_missing", "Python bool | None", "True/None vetoes; absent defaults False", "optional_default", "veto",
                      "Additive veto flag; absent False still runs pinned SHA-256 + structural gfov table verification; None/True vetoes."),
        VetoInputSpec("gfov_table_path", "str | Path | None", "path verified against pinned SHA-256 + structure", "optional_default", "optional_default",
                      "Absent/None uses bundled cat1/data/AdditionalErrorsGfov.csv verified by pinned SHA-256 + structure."),
        VetoInputSpec("uncertain_mark_candidates", "list/tuple[dict]", "each entry adds veto:uncertain_mark_*; absent defaults ()", "optional_default", "error",
                      "Additive veto list only; absent () adds no pass path; None or wrong type raises ValueError."),
        VetoInputSpec("other_event_marked_times", "list/tuple[finite Real]", "G times of the other events' marked transits of the same source; absent defaults ()", "optional_default", "error",
                      "C5 source-wide baseline (PREREGISTRATION.md:30-31 'more than 0.5 d from every marked transit'); only removes baseline rows; None or wrong type raises ValueError."),
        VetoInputSpec("other_event_windows", "list/tuple[(finite Real, finite Real)]", "padded windows of the other events of the same source, lo <= hi; absent defaults ()", "optional_default", "error",
                      "C5 source-wide baseline (PREREGISTRATION.md:30-31 'outside every event window'); only removes baseline rows; None or wrong type raises ValueError."),
        VetoInputSpec("option2_no_paired_astrometry", "Python bool", "specializes NOT_TESTABLE scan veto code; absent defaults False", "optional_default", "error",
                      "Only specializes veto label on an already-unresolved NOT_TESTABLE scan; never lifts a veto; None raises ValueError."),
    )
}

VETO_INPUT_KEYS = frozenset(VETO_INPUT_SPECS)
TRANSIT_ROW_KEYS = frozenset((
    "source_id", "transit_id", "marked", "valid", "g_time",
    "g_flux", "g_flux_error", "g_mag", "in_window", "test4_mask_result",
))
SCAN_OUTCOME_KEYS = frozenset((
    "source_id", "scan_index", "neighbour_result", "moving_object_result",
    "time_cluster_result", "af_coherence_result", "neighbour_reason",
    "option2_no_paired_astrometry", "has_paired_astrometry",
))
UNCERTAIN_MARK_KEYS = frozenset((
    "transit_id", "veto", "selection_basis", "mark_basis", "defect", "kind", "reason",
))
CLOSED_SCHEMA_KEYS = {
    "parse_veto_inputs": VETO_INPUT_KEYS,
    "_parse_transit_row": TRANSIT_ROW_KEYS,
    "_parse_scan_outcomes": SCAN_OUTCOME_KEYS,
    "_parse_uncertain_mark": UNCERTAIN_MARK_KEYS,
    "_parse_gfov_error_csv": GFOV_TABLE_COLUMN_SET,
}


@dataclass(frozen=True)
class TransitRecord:
    """Validated per-transit record consumed by decision code."""

    transit_id: int
    marked: bool
    valid: bool | None
    g_time: float | None
    g_flux: float | None
    g_flux_error: float | None
    g_mag: float | None
    in_window: bool | None
    test4_mask_result: str | None


@dataclass(frozen=True)
class ScanOutcomeRecord:
    """Validated per-scan outcome record consumed by decision code."""

    scan_index: int
    neighbour_result: str | None
    moving_object_result: str | None
    time_cluster_result: str | None
    neighbour_reason: str
    option2_no_paired_astrometry: bool
    has_paired_astrometry: bool | None
    af_coherence_result: str | None = None


@dataclass(frozen=True)
class UncertainMarkRecord:
    """Validated uncertain mark candidate record consumed by decision code."""

    transit_id: int | None
    veto: str | None
    selection_basis: str | None
    mark_basis: str | None
    defect: str
    kind: str
    reason: str


@dataclass(frozen=True)
class VetoInputs:
    """Validated, immutable input boundary built exclusively by parse_veto_inputs."""

    source_id: int
    transits: tuple[TransitRecord, ...]
    scan_outcomes: tuple[ScanOutcomeRecord, ...]
    mark_basis: str | None
    mark_basis_ok: bool
    provenance_verified: bool
    phot_g_mean_mag: float | None
    event_sign: str | None
    calibration_status: str
    not_calibrated_bin: bool
    pooled_calibration_failed: bool
    d12_pooled_failure: bool
    verified_source_failed: bool
    verified_source_failure_reasons: tuple[str, ...]
    gfov_table_missing: bool
    gfov_table: tuple[tuple[float, ...], tuple[float, ...]] | None
    uncertain_mark_candidates: tuple[UncertainMarkRecord, ...]
    option2_no_paired_astrometry: bool
    other_event_marked_times: tuple[float, ...] = ()
    other_event_windows: tuple[tuple[float, float], ...] = ()


@dataclass(frozen=True)
class BaselineSummary:
    """C5 baseline summary; median_mag and additional_flux_error are nominal over published g_mag rows."""

    n_baseline: int
    transit_ids: tuple[int, ...]
    center_flux: float | None
    scatter: float | None
    median_mag: float | None
    additional_flux_error: float | None
    n_missing_g_mag: int
    n_unverified_mask: int


@dataclass(frozen=True)
class EpisodeSummary:
    """Clean episode summary; sigma/significance are nominal C5, conservative_* populated when e2_ok is True."""

    episode_index: int
    scan_indices: tuple[int, ...]
    original_scan_indices: tuple[int, ...]
    t_start: float
    t_end: float
    marked_transit_ids: tuple[int, ...]
    depth: float | None
    sigma: float | None
    significance: float | None
    conservative_sigma: float | None = None
    conservative_significance: float | None = None


@dataclass(frozen=True)
class EpisodeEvidence:
    """Affirmed F1-F3 evidence; nominal C5 stats decide F3, conservative_* stats populated separately when e2_ok is True."""

    source_id: int
    status: str
    status_ignoring_recurrence: str
    reasons: tuple[str, ...]
    vetoes: tuple[str, ...]
    baseline: BaselineSummary
    clean_scan_indices: tuple[int, ...]
    episodes: tuple[EpisodeSummary, ...]
    separator_transit_ids: tuple[int, ...]
    n_original_scans: int
    n_clean_scans: int
    n_clean_episodes: int
    clean_recurrence: str | None
    clean_g_event_depth: float | None
    clean_g_event_depth_error: float | None
    min_episode_significance: float | None
    conservative_clean_g_event_depth_error: float | None = None
    conservative_min_episode_significance: float | None = None


def _is_int_id(v):
    return isinstance(v, numbers.Integral) and not isinstance(v, bool) and 0 < int(v) < (1 << 63)


def _finite(v):
    if not isinstance(v, numbers.Real) or isinstance(v, bool):
        return None
    try:
        x = float(v)
    except OverflowError:
        return None
    return x if math.isfinite(x) else None


def _positive(v):
    x = _finite(v)
    return x if x is not None and x > 0.0 else None


def _strict_bool(v, name):
    if type(v) is not bool:
        raise ValueError(f"{name} must be Python bool ({STRICT_BOOL_RULE}), got {type(v).__name__}: {v!r}")
    return v


def _opt_flag(present, v, name, *, none_is_veto):
    if not present:
        return False
    if v is None:
        if none_is_veto:
            return True
        raise ValueError(f"{name} must be Python bool, not None")
    return _strict_bool(v, name)


def _opt_str(v, name):
    if v is None:
        return None
    if not isinstance(v, str):
        raise ValueError(f"{name} must be str or None, got {type(v).__name__}: {v!r}")
    return v


def _opt_real_finite(v, name):
    if v is None:
        return None
    if not isinstance(v, numbers.Real) or isinstance(v, bool):
        raise ValueError(f"{name} must be a real number or None, got {type(v).__name__}: {v!r}")
    return _finite(v)


def _opt_real_positive(v, name):
    x = _opt_real_finite(v, name)
    return x if x is not None and x > 0.0 else None


def _opt_row_bool(v, name):
    return None if v is None else _strict_bool(v, name)


def _reject_unknown_keys(mapping, allowed_keys, context):
    if not isinstance(mapping, dict):
        raise ValueError(f"{context} must be a dict, got {type(mapping).__name__}")
    unknown = set(mapping) - allowed_keys
    if unknown:
        bad = ", ".join(repr(k) for k in sorted(unknown, key=repr))
        raise ValueError(f"Unknown key(s) in {context}: {bad}")


def _parse_transit_row(row, sid, seen):
    _reject_unknown_keys(row, TRANSIT_ROW_KEYS, "transit row")
    tid = row.get("transit_id")
    if (("source_id" in row and (not _is_int_id(row["source_id"]) or int(row["source_id"]) != sid))
            or not _is_int_id(tid) or int(tid) in seen or type(row.get("marked")) is not bool):
        raise ValueError(f"Invalid transit key, source_id, or marked flag: {tid!r}")
    tid_i = int(tid)
    seen.add(tid_i)
    return TransitRecord(
        transit_id=tid_i,
        marked=row["marked"],
        valid=_opt_row_bool(row.get("valid"), "transit.valid"),
        g_time=_opt_real_finite(row.get("g_time"), "transit.g_time"),
        g_flux=_opt_real_positive(row.get("g_flux"), "transit.g_flux"),
        g_flux_error=_opt_real_positive(row.get("g_flux_error"), "transit.g_flux_error"),
        g_mag=_opt_real_finite(row.get("g_mag"), "transit.g_mag"),
        in_window=_opt_row_bool(row.get("in_window"), "transit.in_window"),
        test4_mask_result=_opt_str(row.get("test4_mask_result"), "transit.test4_mask_result"),
    )


def _parse_scan_outcomes(raw_out, sid):
    if not isinstance(raw_out, (list, tuple, dict)):
        raise ValueError(f"scan_outcomes must be a list, tuple, or dict, got {type(raw_out).__name__}")
    items = raw_out.items() if isinstance(raw_out, dict) else ((v.get("scan_index") if isinstance(v, dict) else None, v) for v in raw_out)
    seen, parsed = set(), []
    for idx, item in items:
        _reject_unknown_keys(item, SCAN_OUTCOME_KEYS, "scan outcome")
        if not _is_int_id(idx):
            raise ValueError(f"Invalid scan outcome or scan_index {idx!r} for source {sid}")
        i = int(idx)
        if (("source_id" in item and (not _is_int_id(item["source_id"]) or int(item["source_id"]) != sid))
                or ("scan_index" in item and (not _is_int_id(item["scan_index"]) or int(item["scan_index"]) != i))
                or i in seen):
            raise ValueError(f"Invalid, duplicate, or mismatched scan_index {idx!r} for source {sid}")
        seen.add(i)
        opt2 = _opt_row_bool(item.get("option2_no_paired_astrometry"), "scan.option2_no_paired_astrometry")
        parsed.append(ScanOutcomeRecord(
            scan_index=i,
            neighbour_result=_opt_str(item.get("neighbour_result"), "scan.neighbour_result"),
            moving_object_result=_opt_str(item.get("moving_object_result"), "scan.moving_object_result"),
            time_cluster_result=_opt_str(item.get("time_cluster_result"), "scan.time_cluster_result"),
            neighbour_reason=_opt_str(item.get("neighbour_reason"), "scan.neighbour_reason") or "",
            option2_no_paired_astrometry=bool(opt2),
            has_paired_astrometry=_opt_row_bool(item.get("has_paired_astrometry"), "scan.has_paired_astrometry"),
            af_coherence_result=_opt_str(item.get("af_coherence_result"), "scan.af_coherence_result"),
        ))
    return tuple(parsed)


def _parse_uncertain_mark(cand):
    _reject_unknown_keys(cand, UNCERTAIN_MARK_KEYS, "uncertain_mark_candidates entry")
    if cand.get("transit_id") is not None and not _is_int_id(cand["transit_id"]):
        raise ValueError(f"Invalid uncertain_mark_candidates entry: {cand!r}")
    tid = cand.get("transit_id")
    return UncertainMarkRecord(
        transit_id=None if tid is None else int(tid),
        veto=_opt_str(cand.get("veto"), "uncertain_mark.veto"),
        selection_basis=_opt_str(cand.get("selection_basis"), "uncertain_mark.selection_basis"),
        mark_basis=_opt_str(cand.get("mark_basis"), "uncertain_mark.mark_basis"),
        defect=_opt_str(cand.get("defect"), "uncertain_mark.defect") or "",
        kind=_opt_str(cand.get("kind"), "uncertain_mark.kind") or "",
        reason=_opt_str(cand.get("reason"), "uncertain_mark.reason") or "",
    )


def parse_veto_inputs(record):
    """Single closed-schema typed input boundary converting a raw source record into frozen VetoInputs."""
    _reject_unknown_keys(record, VETO_INPUT_KEYS, "verified_inputs")
    raw_sid = record.get("source_id")
    if not _is_int_id(raw_sid):
        raise ValueError(f"Invalid source_id: {raw_sid!r}")
    sid = int(raw_sid)

    if "transits" not in record or not isinstance(record["transits"], (list, tuple)):
        raise ValueError("transits must be a present list or tuple")
    seen_tids = set()
    transits = tuple(_parse_transit_row(row, sid, seen_tids) for row in record["transits"])

    if "scan_outcomes" not in record:
        raise ValueError("scan_outcomes must be present")
    scan_outcomes = _parse_scan_outcomes(record["scan_outcomes"], sid)

    raw_basis = record.get("mark_basis")
    mark_basis = _opt_str(raw_basis, "mark_basis")
    mark_basis_ok = mark_basis is not None and mark_basis in KNOWN_MARK_BASES

    raw_prov = record.get("provenance_verified")
    provenance_verified = False if raw_prov is None else _strict_bool(raw_prov, "provenance_verified")

    phot_g_mean_mag = _opt_real_finite(record.get("phot_g_mean_mag"), "phot_g_mean_mag")
    event_sign = _opt_str(record.get("event_sign"), "event_sign")

    raw_cal = record.get("calibration_status")
    if raw_cal is None:
        calibration_status = config.NOT_CALIBRATED
    elif isinstance(raw_cal, str) and raw_cal in CALIBRATION_STATUS_VALUES:
        calibration_status = raw_cal
    else:
        raise ValueError(f"Invalid calibration_status: {raw_cal!r}")

    not_calibrated_bin = _opt_flag("not_calibrated_bin" in record, record.get("not_calibrated_bin"),
                                   "not_calibrated_bin", none_is_veto=True)
    pooled_calibration_failed = _opt_flag("pooled_calibration_failed" in record, record.get("pooled_calibration_failed"),
                                          "pooled_calibration_failed", none_is_veto=True)
    d12_pooled_failure = _opt_flag("d12_pooled_failure" in record, record.get("d12_pooled_failure"),
                                   "d12_pooled_failure", none_is_veto=True)
    verified_source_failed = _opt_flag("verified_source_failed" in record, record.get("verified_source_failed"),
                                       "verified_source_failed", none_is_veto=False)
    option2_no_paired_astrometry = _opt_flag("option2_no_paired_astrometry" in record, record.get("option2_no_paired_astrometry"),
                                             "option2_no_paired_astrometry", none_is_veto=False)

    if "verified_source_failure_reasons" in record:
        raw_src_fails = record["verified_source_failure_reasons"]
        if not isinstance(raw_src_fails, (list, tuple)) or any(not isinstance(r, str) or not r.strip() for r in raw_src_fails):
            raise ValueError("verified_source_failure_reasons must be a list or tuple of non-blank str")
        src_fail_reasons = tuple(raw_src_fails)
    else:
        src_fail_reasons = ()
    if verified_source_failed and not src_fail_reasons:
        src_fail_reasons = ("deciding source-level failure",)

    if "uncertain_mark_candidates" in record:
        raw_unc = record["uncertain_mark_candidates"]
        if not isinstance(raw_unc, (list, tuple)):
            raise ValueError(f"uncertain_mark_candidates must be a list or tuple, got {type(raw_unc).__name__}")
        uncertain_marks = tuple(_parse_uncertain_mark(c) for c in raw_unc)
    else:
        uncertain_marks = ()

    other_times = _other_event_values(record.get("other_event_marked_times", ()), "other_event_marked_times", 1)
    other_windows = _other_event_values(record.get("other_event_windows", ()), "other_event_windows", 2)

    table_missing = _opt_flag("gfov_table_missing" in record, record.get("gfov_table_missing"),
                              "gfov_table_missing", none_is_veto=True)
    table = None
    raw_path = record.get("gfov_table_path")
    if raw_path is not None and not isinstance(raw_path, (str, Path)):
        raise ValueError(f"gfov_table_path must be str, Path, or None, got {type(raw_path).__name__}")
    if not table_missing:
        try:
            table = _default_gfov_table() if raw_path is None else read_gfov_error_table(raw_path)
        except (OSError, ValueError, KeyError, TypeError, csv.Error, UnicodeDecodeError):
            table_missing = True

    return VetoInputs(
        source_id=sid,
        transits=transits,
        scan_outcomes=scan_outcomes,
        mark_basis=mark_basis,
        mark_basis_ok=mark_basis_ok,
        provenance_verified=provenance_verified,
        phot_g_mean_mag=phot_g_mean_mag,
        event_sign=event_sign,
        calibration_status=calibration_status,
        not_calibrated_bin=not_calibrated_bin,
        pooled_calibration_failed=pooled_calibration_failed,
        d12_pooled_failure=d12_pooled_failure,
        verified_source_failed=verified_source_failed,
        verified_source_failure_reasons=src_fail_reasons,
        gfov_table_missing=table_missing,
        gfov_table=table,
        uncertain_mark_candidates=uncertain_marks,
        option2_no_paired_astrometry=option2_no_paired_astrometry,
        other_event_marked_times=other_times,
        other_event_windows=other_windows,
    )


def _other_event_values(raw, name, width):
    """Parse other-event C5 exclusions: finite times (width 1) or ordered (lo, hi) windows (width 2)."""
    if not isinstance(raw, (list, tuple)):
        raise ValueError(f"{name} must be a list or tuple, got {type(raw).__name__}")
    out = []
    for item in raw:
        vals = (item,) if width == 1 else tuple(item) if isinstance(item, (list, tuple)) and len(item) == 2 else None
        if vals is None or any(_opt_real_finite(v, name) is None for v in vals) or (width == 2 and vals[0] > vals[1]):
            raise ValueError(f"Invalid {name} entry: {item!r}")
        out.append(float(vals[0]) if width == 1 else (float(vals[0]), float(vals[1])))
    return tuple(out)


def _valid_g(r):
    return r.g_time is not None and r.g_flux is not None and r.g_flux_error is not None


def _row_validity(r):
    ok = _valid_g(r)
    if r.valid is True and ok:
        return "VALID"
    if r.valid is False and not ok:
        return "INVALID"
    return "UNKNOWN"


def _below_f3_floor(values):
    return any(v is None or v < config.TIER_A_EPISODE_MIN_SIGMA for v in values)


def _uncertain_mark_veto(cand, mark_basis):
    if cand.veto is not None and cand.veto.startswith("veto:"):
        return cand.veto
    basis = cand.selection_basis or cand.mark_basis or mark_basis
    tag = f"{cand.defect} {cand.kind} {cand.reason}".lower()
    if any(tok in tag for tok in ("absent", "missing_id", "not_in_phot")):
        return "veto:uncertain_mark_absent_id"
    if basis in WINDOW_MARK_BASES or any(tok in tag for tok in ("window", "event_sign")):
        return "veto:uncertain_mark_window_invalid"
    if any(tok in tag for tok in ("invalid_phot", "photometry", "g_flux", "g_time", "flux_error")):
        return "veto:uncertain_mark_invalid_photometry"
    return "veto:uncertain_mark_candidate"


def _scan_vetoes(out, srows, option2_flag):
    results = (None, None, None) if out is None else (out.neighbour_result, out.moving_object_result, out.time_cluster_result)
    n_reason = "" if out is None else out.neighbour_reason.lower()
    is_opt2 = results[0] == config.NOT_TESTABLE and (
        option2_flag or any(tok in n_reason for tok in ("paired epoch astrometry", "paired astrometry"))
        or (out is not None and (out.option2_no_paired_astrometry or out.has_paired_astrometry is False))
    )
    out_vetoes = ["veto:option2_no_paired_astrometry"] if is_opt2 else ["veto:unresolved_scan_outcome"]
    if is_opt2 and (any(res != config.PASSED for res in results[1:]) or any(r.test4_mask_result != config.PASSED for r in srows)):
        out_vetoes.append("veto:unresolved_scan_outcome")
    if any(res == config.NOT_CALIBRATED for res in results):
        out_vetoes.append("veto:not_calibrated_bin")
    return out_vetoes


def _e2_invariant(b_rows, episodes, scan_groups, center, scatter, table):
    """C2 Exception E2: DR4 ZP_G [25.6237, 25.6273] bounds on missing baseline g_mag."""
    tbl = _default_gfov_table() if table is None else table
    if (not isinstance(tbl, (list, tuple)) or len(tbl) != 2 or len(tbl[0]) < 2 or len(tbl[0]) != len(tbl[1])
            or any(_finite(m) is None for m in tbl[0]) or any(_finite(e) is None for e in tbl[1])
            or not all(b > a for a, b in zip(tbl[0], tbl[0][1:])) or not all(b < a for a, b in zip(tbl[1], tbl[1][1:]))):
        return False, {}, (), None
    bounds = [(r.g_mag, r.g_mag) if r.g_mag is not None else dr4_g_mag_interval(r.g_flux) for r in b_rows]
    add_hi = _lookup_gfov_error(float(median(a for a, _ in bounds)), tbl)
    add_lo = _lookup_gfov_error(float(median(b for _, b in bounds)), tbl)
    if add_hi is None or add_lo is None:
        return False, {}, (), None
    ep_stats, scan_sigs, depth_bounds = [], {}, []
    for ep in episodes:
        sd, su_hi = [], []
        for idx in ep.scan_indices:
            rows = [(_finite(1.0 - r.g_flux / center), _positive(math.hypot(r.g_flux_error, add_lo) / center),
                     _positive(math.hypot(r.g_flux_error, add_hi) / center)) for r in scan_groups[idx]]
            if any(None in tup for tup in rows):
                return False, {}, (), None
            depth_bounds.extend((d, max(scatter, u_lo), max(scatter, u_hi)) for d, u_lo, u_hi in rows)
            d_j, u_j_hi = float(median(d for d, _, _ in rows)), float(median(u_hi for _, _, u_hi in rows))
            sig_j = max(scatter, u_j_hi)
            scan_sigs[idx] = _finite(d_j / sig_j) if sig_j > 0.0 else None
            sd.append(d_j); su_hi.append(u_j_hi)
        d_e, sig_e_hi = float(median(sd)), max(scatter, float(median(su_hi)))
        ep_stats.append((sig_e_hi, _finite(d_e / sig_e_hi) if sig_e_hi > 0.0 else None))
    if not ep_stats or _below_f3_floor(s for _, s in ep_stats) or not depth_bounds:
        return False, scan_sigs, (), None
    smallest = min(s_lo for _, s_lo, _ in depth_bounds)
    num_lo = math.fsum(((smallest / s_hi) ** 2 if d > 0.0 else (smallest / s_lo) ** 2) * d for d, s_lo, s_hi in depth_bounds)
    if not (math.isfinite(num_lo) and num_lo > 0.0):
        return False, scan_sigs, (), None
    _, err_hi = weighted_depth([(d, s_hi) for d, _, s_hi in depth_bounds])
    return True, scan_sigs, tuple(ep_stats), err_hi


def scan_indices(times, window_d=config.SCAN_GROUP_D):
    """One-based anchored rotation groups for sorted finite G times."""
    limit = _finite(window_d)
    if limit is None or limit < 0.0:
        raise ValueError(f"window_d must be finite and non-negative, got {window_d!r}")
    out, scan, anchor, prev = [], 0, None, None
    for raw in times:
        t = _finite(raw)
        if t is None or (prev is not None and t < prev):
            raise ValueError(f"scan_indices requires sorted finite times, bad value {raw!r}")
        if anchor is None or t > anchor + limit:
            scan, anchor = scan + 1, t
        out.append(scan)
        prev = t
    return tuple(out)


def structural_episode_bounds(rows, *, window_d=config.SCAN_GROUP_D):
    """Flux-blind geometric episode bounds split by strictly intervening valid unmarked G."""
    limit = _finite(window_d)
    if limit is None or limit < 0.0:
        raise ValueError(f"window_d must be finite and non-negative, got {window_d!r}")
    marked, unmarked = [], []
    for pos, row in enumerate(rows):
        if type(row.get("marked")) is not bool:
            raise ValueError(f"Transit marked flag must be bool, got {row.get('marked')!r}")
        t = _finite(row.get("g_time"))
        if row["marked"]:
            if t is None:
                raise ValueError("Marked transit has non-finite g_time")
            tid = row.get("transit_id")
            if tid is not None and not _is_int_id(tid):
                raise ValueError(f"Invalid transit_id: {tid!r}")
            marked.append((t, None if tid is None else int(tid), pos, row.get("scan_index")))
        else:
            if type(row.get("valid")) is not bool:
                raise ValueError(f"Unmarked transit valid flag must be bool, got {row.get('valid')!r}")
            if row["valid"]:
                if t is None:
                    raise ValueError("Valid unmarked transit has non-finite g_time")
                unmarked.append(t)
    if not marked:
        return ()
    has_idx = [m[3] is not None for m in marked]
    if any(has_idx) and not all(has_idx):
        raise ValueError("Mixed present and missing scan_index values")
    if not all(has_idx):
        marked.sort(key=lambda m: (m[0], -1 if m[1] is None else m[1], m[2]))
        marked = [(t, tid, pos, g) for (t, tid, pos, _), g in zip(marked, scan_indices((m[0] for m in marked), window_d=limit), strict=True)]
    bounds = {}
    for t, _, _, g in marked:
        if not _is_int_id(g):
            raise ValueError(f"Invalid scan_index: {g!r}")
        gi = int(g)
        lo, hi = bounds.get(gi, (t, t))
        bounds[gi] = (min(lo, t), max(hi, t))
    ordered = [bounds[g] for g in sorted(bounds)]
    if any(p_hi >= n_lo for (_, p_hi), (n_lo, _) in zip(ordered, ordered[1:])):
        raise ValueError("Overlapping or out-of-order scan group bounds")
    unmarked.sort()
    runs = [ordered[0]]
    for (_, last), (first, end) in zip(ordered, ordered[1:]):
        idx = bisect_right(unmarked, last)
        runs.append((first, end)) if (idx < len(unmarked) and unmarked[idx] < first) else runs.__setitem__(-1, (runs[-1][0], end))
    return tuple(runs)


def _parse_gfov_error_csv(text, name):
    """Validate ESA G FoV CSV structure independently of SHA-256."""
    reader = csv.DictReader(io.StringIO(text, newline=""))
    if reader.fieldnames != list(GFOV_TABLE_COLUMNS):
        raise ValueError(f"Invalid ESA G FoV error table header in {name}: {reader.fieldnames!r}")
    rows = list(reader)
    for r in rows:
        if None in r or any(r[c] is None or not r[c].strip() for c in GFOV_TABLE_COLUMNS):
            raise ValueError(f"Truncated ESA G FoV error table {name}")
        _reject_unknown_keys(r, GFOV_TABLE_COLUMN_SET, f"ESA G FoV row in {name}")
    if len(rows) != GFOV_TABLE_ROW_COUNT:
        raise ValueError(f"Invalid ESA G FoV error table row count in {name}: {len(rows)} != {GFOV_TABLE_ROW_COUNT}")
    mags = tuple(float(r["gfov_mag"]) for r in rows)
    adds = tuple(float(r["AdditionalFluxError"]) for r in rows)
    los = tuple(float(r["gfov_mag_lo"]) for r in rows)
    his = tuple(float(r["gfov_mag_hi"]) for r in rows)
    if (not all(math.isfinite(x) for x in (*mags, *los, *his))
            or not all(_positive(x) is not None for x in adds)
            or mags[0] != GFOV_TABLE_MAG_MIN or mags[-1] != GFOV_TABLE_MAG_MAX
            or not all(b > a for a, b in zip(mags, mags[1:]))
            or not all(b < a for a, b in zip(adds, adds[1:]))
            or not all(lo == m - GFOV_TABLE_HALF_BIN and hi == m + GFOV_TABLE_HALF_BIN
                       for m, lo, hi in zip(mags, los, his, strict=True))):
        raise ValueError(f"Invalid ESA G FoV error table {name}")
    return mags, tuple(math.log(x) for x in adds)


def read_gfov_error_table(path=None):
    """Read and SHA-256 + structurally verify the pinned ESA G FoV error table."""
    table_path = GFOV_TABLE_PATH if path is None else Path(path)
    raw = table_path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    if digest != GFOV_TABLE_SHA256:
        raise ValueError(f"ESA G FoV error table SHA-256 mismatch for {table_path.name}: {digest}")
    return _parse_gfov_error_csv(raw.decode("ascii"), table_path.name)


@lru_cache(maxsize=1)
def _default_gfov_table():
    return read_gfov_error_table()


def _lookup_gfov_error(baseline_mag, table):
    mag = _finite(baseline_mag)
    if mag is None:
        return None
    mags, log_err = table
    if mag <= mags[0]:
        return math.exp(log_err[0])
    if mag >= mags[-1]:
        return math.exp(log_err[-1])
    i = bisect_right(mags, mag) - 1
    return math.exp(log_err[i] + (mag - mags[i]) / (mags[i + 1] - mags[i]) * (log_err[i + 1] - log_err[i]))


def additional_flux_error_gfov(baseline_mag):
    """Log-linear lookup of ESA G FoV additional error, clamped at table endpoints."""
    return _lookup_gfov_error(baseline_mag, _default_gfov_table())


def dr4_g_mag_interval(g_flux):
    """DR4 G VEGAMAG interval [v3.4, v3.5] from finite positive G flux."""
    flux = _positive(g_flux)
    if flux is None:
        raise ValueError(f"g_flux must be finite and positive, got {g_flux!r}")
    offset = -2.5 * math.log10(flux)
    return (config.GAIA_DR4_ZP_G_V34 + offset, config.GAIA_DR4_ZP_G_V35 + offset)


def weighted_depth(values):
    """Inverse-variance weighted mean depth and uncertainty over positive errors."""
    if not values:
        return None, None
    checked = [(_finite(d), _positive(s)) for d, s in values]
    if any(d is None or s is None for d, s in checked):
        raise ValueError("Invalid (depth, sigma) pair in weighted_depth")
    smallest = min(s for _, s in checked)
    weights = [(smallest / s) ** 2 for _, s in checked]
    total = math.fsum(weights)
    return math.fsum(d * (w / total) for (d, _), w in zip(checked, weights, strict=True)), smallest / math.sqrt(total)


def c5_baseline_state(*, mark_basis, valid, marked, in_window, g_time, marked_times, test4_mask_result):
    """Single C5 preregistered baseline predicate shared by cat1/events.py and cat1/tier_evidence.py."""
    if mark_basis == "NONE" or marked is True or test4_mask_result == config.FAILED or valid is False:
        return "EXCLUDED"
    if g_time is not None and (
        in_window is True
        or any(mt - config.BASELINE_GUARD_D <= g_time <= mt + config.BASELINE_GUARD_D for mt in marked_times)
    ):
        return "EXCLUDED"
    if valid is not True or in_window is not False or g_time is None:
        return "UNRESOLVED"
    return "BASELINE"


# A1MESS and A4MESS. Process-local identity state only. Loading and replay
# stay in the producer. This module has no access to the producer or its files.
@dataclass(frozen=True, eq=False)
class _Individual:
    sha256: str


# An opaque, process-local capability. Deserialising a row or copying a handle cannot
# issue a proof. No source inputs or mutable test dictionaries are retained here.
@dataclass(frozen=True, eq=False)
class _IndividualState:
    pin: str
    receipt: object
    tests: str
    series: str
    control: bool
    one: str
    four_result: str
    four_reason: str | None
    statuses: tuple[tuple[int, str], ...]
    building: VetoInputs | None = None
    episode: EpisodeEvidence | None = None


_individual_records = WeakKeyDictionary()


def _individual_require(ok, message):
    if not ok:
        raise ValueError(message)


def _individual_sha(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=False).encode("utf-8")).hexdigest()


def _individual_record(proof):
    if type(proof) is not _Individual or proof not in _individual_records:
        raise ValueError("Individual proof was not issued by this replay")
    state = _individual_records[proof]
    _individual_require(type(state) is _IndividualState and state.pin == proof.sha256,
                        "Individual proof changed")
    return state


def _individual_gap(proof, inp):
    # The producer binds the exact typed input only for the duration of this call.
    state = _individual_record(proof)
    return (type(inp) is VetoInputs and state.building is inp
            and inp.phot_g_mean_mag is not None and inp.calibration_status == config.NOT_CALIBRATED and state.four_result == config.PASSED)


def _evaluate_veto_inputs(inp, *, individual=None):
    """Evaluate C5 baseline and affirmed F1-F3 evidence strictly from validated VetoInputs."""
    vetoes = []
    add_veto = lambda code: vetoes.append(code) if code not in vetoes else None
    has_veto = lambda code: code in vetoes
    has_prov_veto = (not inp.mark_basis_ok or inp.gfov_table_missing or not inp.provenance_verified
                     or inp.phot_g_mean_mag is None)
    if has_prov_veto:
        add_veto("veto:provenance_unverified")
    # A4MESS (a): retain the actual calibration state. Only the exact transient
    # input of a source replay with passing individual K4 can resolve this gap.
    measured_gap = False
    if individual is not None:
        measured_gap = _individual_gap(individual, inp)
    if inp.not_calibrated_bin or (inp.calibration_status != config.PASSED and not measured_gap):
        add_veto("veto:not_calibrated_bin")
    if inp.pooled_calibration_failed or inp.d12_pooled_failure:
        add_veto(D12_INTERIM_REASON)
    for cand in inp.uncertain_mark_candidates:
        add_veto(_uncertain_mark_veto(cand, inp.mark_basis))

    marked_rows = [r for r in inp.transits if r.marked]
    unmarked_rows = [r for r in inp.transits if not r.marked]

    timed_marked = sorted((r for r in marked_rows if r.g_time is not None), key=lambda r: (r.g_time, r.transit_id))
    has_bad_mark_phot = len(timed_marked) != len(marked_rows)
    if has_bad_mark_phot:
        add_veto("veto:uncertain_mark_invalid_photometry")

    scan_groups, scan_bounds = {}, {}
    for row, idx in zip(timed_marked, scan_indices((r.g_time for r in timed_marked)), strict=True):
        scan_groups.setdefault(idx, []).append(row)
        lo, hi = scan_bounds.get(idx, (row.g_time, row.g_time))
        scan_bounds[idx] = (min(lo, row.g_time), max(hi, row.g_time))
    n_orig = len(scan_groups)

    outcomes = {}
    for item in inp.scan_outcomes:
        if item.scan_index not in scan_groups:
            raise ValueError(f"Mismatched scan_index {item.scan_index!r} for source {inp.source_id}")
        outcomes[item.scan_index] = item

    clean_scans, failed_scans = set(), set()
    for idx in range(1, n_orig + 1):
        out, srows = outcomes.get(idx), scan_groups[idx]
        results = (None, None, None) if out is None else (out.neighbour_result, out.moving_object_result, out.time_cluster_result)
        bad_phot = any(_row_validity(r) != "VALID" for r in srows)
        if bad_phot:
            has_bad_mark_phot = True
            add_veto("veto:uncertain_mark_invalid_photometry")
        if any(res == config.FAILED for res in results) or any(r.test4_mask_result == config.FAILED for r in srows):
            failed_scans.add(idx)
        elif not bad_phot and all(res == config.PASSED for res in results) and all(r.test4_mask_result == config.PASSED for r in srows):
            clean_scans.add(idx)
        elif not bad_phot:
            for code in _scan_vetoes(out, srows, inp.option2_no_paired_astrometry):
                add_veto(code)

    has_window_mark_veto = False
    if inp.mark_basis in WINDOW_MARK_BASES:
        if inp.mark_basis == "WINDOW_TOP_N" and inp.event_sign not in WINDOW_TOP_N_EVENT_SIGNS:
            has_window_mark_veto = True
            add_veto("veto:uncertain_mark_window_invalid")
        for row in unmarked_rows:
            if row.in_window is None or (_row_validity(row) != "VALID" and row.in_window is True):
                has_window_mark_veto = True
                add_veto("veto:uncertain_mark_window_invalid")

    # C5 single preregistered baseline (shared via c5_baseline_state). Source-wide: "outside every event window,
    # and more than 0.5 d from every marked transit" (docs/PREREGISTRATION.md:30-31), so the other events of a
    # multi-event source add their marks and padded windows (h6fix2, review r618 finding 1).
    marked_times = [r.g_time for r in timed_marked]
    exclusion_times = marked_times + list(inp.other_event_marked_times)
    b_rows, n_miss_mag, n_unver_mask = [], 0, 0
    for row in (unmarked_rows if marked_times else ()):
        validity = _row_validity(row)
        in_other = row.g_time is not None and any(lo <= row.g_time <= hi for lo, hi in inp.other_event_windows)
        state = c5_baseline_state(
            mark_basis=inp.mark_basis,
            valid=True if validity == "VALID" else False if validity == "INVALID" else None,
            marked=row.marked,
            in_window=True if in_other else row.in_window,
            g_time=row.g_time,
            marked_times=exclusion_times,
            test4_mask_result=row.test4_mask_result,
        )
        if state == "EXCLUDED":
            continue
        if state == "UNRESOLVED":
            add_veto("veto:unresolved_baseline_candidate")
            continue
        b_rows.append(row)
        if row.test4_mask_result != config.PASSED:
            n_unver_mask += 1
            add_veto("veto:unresolved_baseline_candidate")
        if row.g_mag is None:
            n_miss_mag += 1
            add_veto("veto:unresolved_baseline_g_mag")

    center = scatter = med_mag = add_err = None
    if len(b_rows) >= config.MIN_SIGMA_BASELINE:
        fluxes = [r.g_flux for r in b_rows]
        c_val = _positive(median(fluxes))
        s_val = _finite(config.MAD_SCALE * (float(median(abs(x - c_val) for x in fluxes)) / c_val)) if c_val else None
        if c_val is not None and s_val is not None and s_val >= 0.0:
            center, scatter = c_val, s_val
        mags = [r.g_mag for r in b_rows if r.g_mag is not None]
        if mags and not inp.gfov_table_missing and inp.gfov_table is not None:
            med_mag = float(median(mags))
            add_err = _lookup_gfov_error(med_mag, inp.gfov_table)
    baseline = BaselineSummary(len(b_rows), tuple(r.transit_id for r in b_rows), center, scatter, med_mag, add_err, n_miss_mag, n_unver_mask)

    gaps = [(idx, scan_bounds[idx][1], scan_bounds[idx + 1][0]) for idx in range(1, n_orig)]
    certified_gaps, unresolved_gaps, untimed_gap_veto = {}, set(), False
    for row in (unmarked_rows if gaps else ()):
        validity = _row_validity(row)
        if row.test4_mask_result == config.FAILED or validity == "INVALID":
            continue
        if row.g_time is None:
            untimed_gap_veto = True
            add_veto("veto:unresolved_gap_candidate")
            continue
        g_idx = next((g for g, lo, hi in gaps if lo < row.g_time < hi), None)
        if g_idx is None:
            continue
        if validity != "VALID" or row.test4_mask_result != config.PASSED:
            unresolved_gaps.add(g_idx)
            add_veto("veto:unresolved_gap_candidate")
        elif center is not None and scatter is not None:
            d_t = _finite(1.0 - row.g_flux / center)
            if d_t is not None and d_t < config.OTHER_DIP_SIGMA * scatter:
                certified_gaps.setdefault(g_idx, []).append((row.g_time, row.transit_id))

    orig_eps, cur = [], ([1] if n_orig else [])
    for idx in range(1, n_orig):
        orig_eps.append(tuple(cur)) if idx in certified_gaps else None
        cur = [idx + 1] if idx in certified_gaps else [*cur, idx + 1]
    if cur:
        orig_eps.append(tuple(cur))

    episodes, clean_pairs, clean_invalid, scan_sigs = [], [], False, {}
    for orig_scans in orig_eps:
        ep_clean = tuple(idx for idx in orig_scans if idx in clean_scans)
        if not ep_clean:
            continue
        ep_rows = [r for idx in ep_clean for r in scan_groups[idx]]
        scan_d, scan_u, ok = [], [], (center is not None and scatter is not None and add_err is not None)
        for idx in ep_clean:
            d_list, u_list = [], []
            for r in scan_groups[idx]:
                d_t = _finite(1.0 - r.g_flux / center) if ok else None
                u_t = _positive(math.hypot(r.g_flux_error, add_err) / center) if ok else None
                if d_t is None or u_t is None:
                    ok, clean_invalid = False, True
                    break
                d_list.append(d_t)
                u_list.append(u_t)
                clean_pairs.append((d_t, max(scatter, u_t)))
            if ok:
                d_j, u_j = float(median(d_list)), float(median(u_list))
                sig_j = max(scatter, u_j)
                scan_sigs[idx] = _finite(d_j / sig_j) if sig_j > 0.0 else None
                scan_d.append(d_j)
                scan_u.append(u_j)
        d_e = float(median(scan_d)) if ok and scan_d else None
        sig_e = max(scatter, float(median(scan_u))) if ok and scan_u else None
        s_e = _finite(d_e / sig_e) if d_e is not None and sig_e is not None and sig_e > 0.0 else None
        episodes.append(EpisodeSummary(len(episodes) + 1, ep_clean, orig_scans, ep_rows[0].g_time,
                                       ep_rows[-1].g_time, tuple(r.transit_id for r in ep_rows), d_e, sig_e, s_e))

    sep_tids = [tid for a, b in zip(episodes, episodes[1:])
                for g in range(a.original_scan_indices[-1], b.original_scan_indices[0])
                for _, tid in sorted(certified_gaps.get(g, ()))]
    c_depth, c_err = (weighted_depth(clean_pairs) if episodes and not clean_invalid and center is not None and scatter is not None and add_err is not None else (None, None))
    n_eps = len(episodes)
    rec = "REPEATED" if n_eps >= 2 else "ONE_EPISODE" if n_eps == 1 else None
    min_sig = min(e.significance for e in episodes) if episodes and all(e.significance is not None for e in episodes) else None
    e2_ok, e2_scan_sigs, e2_ep_stats, e2_err_hi = (False, {}, (), None)
    if (n_miss_mag > 0 and not has_veto("veto:unresolved_baseline_candidate")
            and med_mag is not None and add_err is not None and not inp.gfov_table_missing
            and center is not None and scatter is not None and not clean_invalid and len(clean_scans) >= 2 and episodes):
        e2_ok, e2_scan_sigs, e2_ep_stats, e2_err_hi = _e2_invariant(b_rows, episodes, scan_groups, center, scatter, inp.gfov_table)
    cons_c_err = cons_min_sig = None
    if e2_ok:
        episodes = [
            EpisodeSummary(
                ep.episode_index, ep.scan_indices, ep.original_scan_indices, ep.t_start, ep.t_end,
                ep.marked_transit_ids, ep.depth, ep.sigma, ep.significance,
                max(ep.sigma, sig_hi) if ep.sigma is not None and sig_hi is not None else None,
                min(ep.significance, s_hi) if ep.significance is not None and s_hi is not None else None,
            )
            for ep, (sig_hi, s_hi) in zip(episodes, e2_ep_stats, strict=True)
        ]
        cons_c_err = max(c_err, e2_err_hi) if c_err is not None and e2_err_hi is not None else None
        cons_sigs = [e.conservative_significance for e in episodes]
        cons_min_sig = min(cons_sigs) if cons_sigs and all(s is not None for s in cons_sigs) else None
    if e2_ok and n_eps >= 2:
        vetoes = [v for v in vetoes if v != "veto:unresolved_baseline_g_mag"]
    no_mark_veto = (not has_prov_veto and not inp.uncertain_mark_candidates and not has_bad_mark_phot and not has_window_mark_veto)
    ineligible_scans = no_mark_veto and (n_orig - len(failed_scans)) < 2
    n_live_eps = sum(1 for ep in orig_eps if any(idx not in failed_scans for idx in ep))
    ineligible_one_ep = (no_mark_veto and not has_veto("veto:unresolved_baseline_candidate")
                         and not has_veto("veto:unresolved_baseline_g_mag") and not has_veto("veto:unresolved_gap_candidate")
                         and len(b_rows) >= config.MIN_SIGMA_BASELINE and center is not None and scatter is not None and n_live_eps < 2)
    eff_scan_sigs = (
        {j: (None if scan_sigs.get(j) is None or e2_scan_sigs.get(j) is None else min(scan_sigs[j], e2_scan_sigs[j]))
         for j in scan_sigs}
        if (n_miss_mag > 0 and e2_ok) else scan_sigs
    )
    gap_safe_no_rec = not any(
        _below_f3_floor(eff_scan_sigs.get(j) for j in ep.scan_indices)
        for ep in episodes
        if len(ep.original_scan_indices) >= 2 and (untimed_gap_veto or any(g in unresolved_gaps for g in range(ep.original_scan_indices[0], ep.original_scan_indices[-1])))
    )

    def decide(active_vetoes, *, ignore_recurrence):
        if inp.verified_source_failure_reasons:
            return config.FAILED, inp.verified_source_failure_reasons
        if ineligible_scans:
            return config.FAILED, (f"fewer than 2 non-failed original marked scans ({n_orig - len(failed_scans)})",)
        if not ignore_recurrence and ineligible_one_ep:
            return config.FAILED, ("single episode: fewer than 2 separated episodes",)
        if active_vetoes:
            return config.NOT_TESTABLE, tuple(active_vetoes)
        fails = [msg for cond, msg in (
            (inp.mark_basis == "NONE", "mark_basis is NONE"),
            (len(b_rows) < config.MIN_SIGMA_BASELINE, f"n_baseline={len(b_rows)} < MIN_SIGMA_BASELINE={config.MIN_SIGMA_BASELINE}"),
            (len(b_rows) >= config.MIN_SIGMA_BASELINE and (center is None or scatter is None or add_err is None), "baseline stats unavailable"),
            (len(clean_scans) < 2, f"n_clean_scans={len(clean_scans)} < 2"),
            ((n_eps < 1) if ignore_recurrence else (n_eps < 2 or rec != config.TIER_A_RECURRENCE), f"clean_recurrence={rec!r} insufficient"),
            (c_depth is None or c_depth <= 0.0, "clean_g_event_depth is not finite positive"),
            (bool(episodes) and _below_f3_floor(e.significance for e in episodes), "episode significance below 5 sigma"),
        ) if cond]
        if fails:
            return config.FAILED, tuple(fails)
        return config.PASSED, ("affirmed F1-F3 evidence passed" + (" (ignoring recurrence)" if ignore_recurrence else ""),)

    status, reasons = decide(vetoes, ignore_recurrence=False)
    no_rec_vetoes = [v for v in vetoes if not (v == "veto:unresolved_gap_candidate" and gap_safe_no_rec)
                     and not (v == "veto:unresolved_baseline_g_mag" and e2_ok)]
    status_no_rec, _ = decide(no_rec_vetoes, ignore_recurrence=True)
    return EpisodeEvidence(inp.source_id, status, status_no_rec, reasons, tuple(vetoes), baseline, tuple(sorted(clean_scans)),
                           tuple(episodes), tuple(sep_tids), n_orig, len(clean_scans), n_eps, rec, c_depth, c_err, min_sig,
                           cons_c_err, cons_min_sig)


def evaluate_episode_evidence(verified_inputs):
    """Evaluate C5 baseline and affirmed F1-F3 Tier-A evidence (fail-closed on unverified inputs)."""
    return _evaluate_veto_inputs(parse_veto_inputs(verified_inputs))
