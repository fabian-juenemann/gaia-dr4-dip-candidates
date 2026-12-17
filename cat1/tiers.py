"""Authoritative release tier classifier: central C1/C3/C4 and hash-chain-verified class reader."""

if __name__ == "__main__":
    from cat1.tiers import main

    raise SystemExit(main())

from dataclasses import InitVar, dataclass
import hashlib
import inspect
import json
import math
import numbers
from pathlib import Path
import re
import stat
import tempfile
from types import MappingProxyType

import pyarrow as pa
import pyarrow.parquet as pq

from . import calibration_receipt
from . import config as cfg
from . import tier_evidence
from .calibration import scope

TEST_NAMES = calibration_receipt.TEST_NAMES
RESULTS = scope.TEST_RESULT_STATUSES

VALID_EVENT_SIGNS = cfg.VALID_EVENT_SIGNS
DETECTOR_SIGN_SOURCES = cfg.DETECTOR_SIGN_SOURCES
ALLOWED_SIGN_SOURCES = cfg.ALLOWED_SIGN_SOURCES
FORBIDDEN_SIGN_SOURCES = cfg.FORBIDDEN_SIGN_SOURCES
VALID_OLD_TABLES = frozenset({"01", "02", "12C"})
# Rule 28: Owner D12 = (a) strict (owner_answer_20261208_page_a.txt, 2026-12-08T01:17:05Z,
# sha256 88d5625b...): pooled calibration never grants a pass; pooled failure still demotes.
# Token shared verbatim with tier_evidence.D12_INTERIM_REASON.
D12_POOLED_FAILURE_REASON = tier_evidence.D12_INTERIM_REASON
D12_INTERIM_REASON = tier_evidence.D12_INTERIM_REASON
_HEX64 = re.compile(r"[0-9a-f]{64}")
_BRIGHTENING_RE = re.compile(r"\bbrightening\b", re.IGNORECASE)
_RAW_SIGN_KEYS = frozenset({
    "detector_sign", "detector_sign_source", "legacy_note_sign",
    "old_table", "has_review_packet", "event_resolved",
})
_K1_STATES = frozenset({None, "pending", "pending_strict", "dropped", "enabled"})
# Rule 28: owner decision OPEN-1 pending (D29), fail-closed default.
# No source found for enabled Test 1B NOT_CALIBRATED tier mapping (checked 2026-12-08:
# PREREGISTRATION.md, CALIBRATION_PLAN.md, TIER_DISPOSITION_DESIGN.md); PROPOSED Option A/B, after DR4.
OPEN1_TEST1B_NOT_CALIBRATED_CLASS = "TIER_B"
# Rule 28: K1 minimum matched stars (owner 2026-12-06 item 2, owner_answer_20261206_four_recommendations.md:14-15:
# "With fewer than 500 matched stars, K1 is INCONCLUSIVE"; cat1/calibration/plan.py:45); before K1 results.
K1_MIN_MATCHED = 500
# Rule 28: Detached receipt admission (CAL_RECEIPT_DESIGN.md R-Result; TIER_DISPOSITION_DESIGN.md s2.3 item 1:
# artefact_thresholds.json carries zero embedded approval record). No external standard for JSON keys (2026-12-08, after DR4).
_FORBIDDEN_EMBEDDED_APPROVAL_KEYS = frozenset({
    "approval", "approval_record", "approval_sha256", "approved", "approved_by",
    "owner_approval", "owner_approval_source", "owner_approval_source_sha256", "OWNER_APPROVED",
})
_BASE_CAL_KEYS = frozenset({"dpac_reproduced", "k1", "bprp_pass_sigma", "k5", "proposal_sha256", "proposed_choices", "g_coverage", "g_edges"})
_EXTRA_RECEIPT_KEYS = frozenset({"calibrated_bins", "pooled", "pooled_failed_tests", "pooled_only", "scope", "mode", "k1_matched_count", "ke", "ke_status", "ke_error"})
_CALIBRATED_TESTS, _REQUIRED_BIN_TESTS = ("K1", "K4", "K5", "K6"), ("K4", "K6")
_TEST_NUM_TO_CAL = {1: "K1", 4: "K4", 5: "K5", 6: "K6"}
_DETACHED_APPROVAL_KEYS = frozenset({"owner_approval", "owner_approval_source", "owner_approval_source_sha256", "payload_sha256"})
_ISO_DATE_OR_TS_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?: [0-9]{2}:[0-9]{2})?")
_ADMISSION_SEAL = object()
# Rule 28: Detector v2.1 development tiles (4 TRAIN, 1 VAL_SELECT, 2 VAL_CAL = 7 tiles)
# that remained in the 1,788-tile DR4 harvest.
# Source: legacy/detector_v21/v2_dr4_bundle_manifest_calibrated.json:152-177 (split_manifest.splits:
# TRAIN=["80203","8302","A232","B123"], VAL_SELECT=["801103"], VAL_CAL=["80102","B122"]);
# harvest worker loop: legacy/detector_v21/night_v21_worker_ew.py:475-560;
# owner decision FC8 = (a) (2026-12-08, owner_answer_20261208_fc1_to_fc8.txt,
# sha256 5f3accb71a6d7eb0f9cd7eba0205157b830293b9241a1e6798376eaf542b8e34).
# Chosen after seeing DR4 data; purely descriptive disclosure, never feeds classify().
V21_DEV_TILES = frozenset({"80203", "8302", "A232", "B123", "801103", "80102", "B122"})
V21_DEV_TILE_SPLITS = MappingProxyType({
    "80203": "TRAIN", "8302": "TRAIN", "A232": "TRAIN", "B123": "TRAIN",
    "801103": "VAL_SELECT", "80102": "VAL_CAL", "B122": "VAL_CAL",
})
# Rule 28: Gaia DR4 source_id HEALPix base-pixel bound (12 base pixels 0..B at bits 59..62;
# matches cat1/dza_runlist.py:81, cat1/fetch_bulk.py:45-50, cat1/fetch_bucket.py:195-198;
# ESA Gaia DR4 Data Model source_id specification: healpix_level_12 = floor(source_id / 2^35)).
_GAIA_MAX_SOURCE_ID = 12 << 59
_GAIA_TILE_RE = re.compile(r"^[0-9A-B][0-3]{0,12}$", re.ASCII)
# Rule 28: Closed set of FC3/FC8 descriptive disclosure columns that must never feed classify()
# (owner decisions FC3 = (a) and FC8 = (a), 2026-12-08, owner_answer_20261208_fc1_to_fc8.txt,
# sha256 5f3accb71a6d7eb0f9cd7eba0205157b830293b9241a1e6798376eaf542b8e34).
DESCRIPTIVE_DISCLOSURE_COLUMNS = frozenset({
    "test4_wide_status", "test4_wide_reason",
    "v21_dev_tile", "v21_dev_tile_reason",
    "has_out_of_window_dips", "has_out_of_window_dips_reason",
})

TIERS_COLUMNS = {
    "source_id": (pa.int64(), "decimal int64", "Unique Gaia DR4 signed int64 source identifier."),
    "in_fixed": (pa.bool_(), "boolean", f"True for the fixed candidate roster ({cfg.CANDIDATE_COUNT:,} in full release)."),
    "in_v21": (pa.bool_(), "boolean", "True for detector v2.1 run-list members."),
    "in_v1_delta": (pa.bool_(), "boolean", "True for detector v1-delta run-list members."),
    "event_id": (pa.string(), "none", "Verbatim pinned/reviewed event ID, or null when unresolved."),
    "event_link_source": (pa.string(), "none", "reviewed_fixed_link, non_fixed_evidence_selection, or null."),
    "candidate_class": (pa.string(), "none", "Final release class (one of cfg.CLASSES) after C3 ceiling clamp."),
    "class_reason": (pa.string(), "none", "Human-readable reason for candidate_class."),
    "c_pre": (pa.string(), "none", "Pre-amendment class from frozen classify_pre_amendment (one of cfg.CLASSES)."),
    "c_new": (pa.string(), "none", "Post-amendment class before C3 ceiling clamp (one of cfg.CLASSES)."),
    "ceiling_clamped": (pa.bool_(), "boolean", "True when C3 clamp reduced c_new to c_pre."),
    "ceiling_reason": (pa.string(), "none", "Clamp explanation when ceiling_clamped is True, else null."),
    "blocked_by_d12_interim": (pa.bool_(), "boolean", "True when D12=(a) strict pooled calibration failure blocked Tier A."),
    "event_sign": (pa.string(), "none", "dip, brightening, non_variable_dynamical, or null."),
    "sign_source": (pa.string(), "none", "all57k_detector, gcs_detector_v21, gcs_detector_v1, legacy_note_fallback, old_table_01_default, or null."),
    "detector_sign": (pa.string(), "none", "Raw detector sign (dip, brightening, non_variable_dynamical, or null)."),
    "detector_sign_source": (pa.string(), "none", "all57k_detector, gcs_detector_v21, gcs_detector_v1, or null."),
    "legacy_note_sign": (pa.string(), "none", "brightening from linked legacy note (independent of detector_sign), or null."),
    "measured_sign": (pa.string(), "none", "dip (clean_g_event_depth > 0), brightening (< 0), or null; Tier-A F4 and audit only."),
    "claim_sign_disagreement": (pa.bool_(), "boolean", "True iff detector_sign and legacy_note_sign are both non-null and differ (zero S_meas dependence)."),
    "tier_a_sign_disagreement": (pa.bool_(), "boolean", "True iff >= 2 distinct non-null values in {detector_sign, legacy_note_sign, measured_sign}; Tier-A F4 and audit only."),
    "sign_disagreement_reason": (pa.string(), "none", "Explanation of sign disagreement, or null."),
    "evidence_status": (pa.string(), "none", "Episode evidence status: PASSED, FAILED, NOT_TESTABLE, or null."),
    "evidence_reasons": (pa.string(), "none", "Semicolon-joined episode evidence reasons, or null."),
    "n_distinct_scans": (pa.int64(), "count", "Count of marked rotation groups."),
    "n_clean_scans": (pa.int64(), "count", "Count of F1-clean marked scans, or null."),
    "n_clean_episodes": (pa.int64(), "count", "Count of F2-separated clean episodes, or null."),
    "clean_recurrence": (pa.string(), "none", "REPEATED, ONE_EPISODE, or null."),
    "clean_g_event_depth": (pa.float64(), "fraction", "F1 inverse-variance weighted G depth over clean scans, or null."),
    "min_episode_significance": (pa.float64(), "sigma", "Minimum F3 episode significance S_E across retained clean episodes, or null."),
    "test4_wide_status": (pa.string(), "none", "FC3 descriptive Test 4 status over the wider 46,337 run-list population (PASSED, FAILED, NOT_TESTABLE, or null). Never feeds classify()."),
    "test4_wide_reason": (pa.string(), "none", "Reason for test4_wide_status, or null."),
    "v21_dev_tile": (pa.bool_(), "boolean", "FC8 descriptive flag: True if source lies on one of detector v2.1's 7 TRAIN/VAL_SELECT/VAL_CAL tiles (80203, 8302, A232, B123, 801103, 80102, B122), False otherwise, or null if unmapped. Never feeds classify()."),
    "v21_dev_tile_reason": (pa.string(), "none", "Reason when v21_dev_tile is null, else null."),
    "has_out_of_window_dips": (pa.bool_(), "boolean", "FC8 descriptive flag: True iff single-episode outcome (events/sources recurrence == ONE_EPISODE or candidate_class == SINGLE_EVENT_UNCONFIRMED) and n_other_dip_transits > 0, False when both inputs are known and not met, or null with reason when recurrence or n_other_dip_transits is unavailable. Never feeds classify()."),
    "has_out_of_window_dips_reason": (pa.string(), "none", "Reason when has_out_of_window_dips is null (carrying events_reason when present), else null."),
}
TIERS_SCHEMA = pa.schema([
    pa.field(name, dtype, nullable=True, metadata={"unit": unit})
    for name, (dtype, unit, _) in TIERS_COLUMNS.items()
])


@dataclass(frozen=True)
class RawSignInputs:
    detector_sign: str | None = None
    detector_sign_source: str | None = None
    legacy_note_sign: str | None = None
    old_table: str | None = None
    has_review_packet: bool = False
    event_resolved: bool = True


@dataclass(frozen=True)
class SignResolution:
    event_sign: str | None
    sign_source: str | None
    detector_sign: str | None
    detector_sign_source: str | None
    legacy_note_sign: str | None
    measured_sign: str | None
    claim_sign_disagreement: bool
    tier_a_sign_disagreement: bool
    sign_disagreement_reason: str | None
    head_event_sign: str | None


@dataclass(frozen=True)
class PreAmendmentInputs:
    head_event_sign: str | None
    n_distinct_scans: int
    g_event_depth: float | None
    recurrence: str | None
    pre_f5_tests: dict


@dataclass(frozen=True)
class AdmittedCalibrationReceipt:
    """Independently admitted per-bin calibration receipt for tiering."""

    calibration: calibration_receipt.Calibration
    receipt_sha256: str
    base_calibration_sha256: str
    g_edges: tuple[float, ...]
    calibrated_bins: MappingProxyType
    covered_max_g: MappingProxyType
    k1_state: str
    pooled_failed_tests: frozenset[str]
    owner_approval: str
    owner_approval_source: str
    owner_approval_source_sha256: str
    per_bin_sha256: str | None = None
    separate_scope_complete: bool = False
    _seal: InitVar[object] = None

    def __post_init__(self, _seal):
        if _seal is not _ADMISSION_SEAL:
            raise ValueError("AdmittedCalibrationReceipt must be created by admit_calibration_receipt")


@dataclass(frozen=True)
class VerifiedSourceTests:
    """Source-level test outcomes cross-checked against an admitted receipt and pre_f5_result."""

    tests: dict
    pre_f5_tests: dict
    pooled_calibration_failed: bool
    k1_state: str


@dataclass(frozen=True)
class TierAGateInputs:
    sign_resolution: SignResolution
    n_distinct_scans: int
    tests: dict
    episode_evidence: tier_evidence.EpisodeEvidence | None
    pre_inputs: PreAmendmentInputs | None = None
    photometry_coverage: str | None = None
    window_admitted: bool | None = None
    pooled_calibration_failed: bool = False
    k1_state: str | None = None
    receipt: AdmittedCalibrationReceipt | None = None
    phot_g_mean_mag: float | None = None


@dataclass(frozen=True)
class TierAGateDecision:
    eligible: bool
    tier_a_class: str | None
    reasons: tuple[str, ...]
    blocked_by_d12_interim: bool


@dataclass(frozen=True)
class CeilingResult:
    final_class: str
    c_pre: str
    c_new: str
    ceiling_clamped: bool
    ceiling_reason: str | None


@dataclass(frozen=True)
class TierDecision:
    candidate_class: str
    class_reason: str
    c_pre: str
    c_pre_reason: str
    c_new: str
    c_new_reason: str
    ceiling_clamped: bool
    ceiling_reason: str | None
    blocked_by_d12_interim: bool
    sign_resolution: SignResolution
    counterfactual: bool = False


def _is_int64_id(value):
    return isinstance(value, numbers.Integral) and not isinstance(value, bool) and 0 < int(value) < (1 << 63)


def _gaia_region_code(source_id):
    """Exact 13-character Gaia DR4 HEALPix level-12 quadtree code, or None if out of range."""
    if not isinstance(source_id, numbers.Integral) or isinstance(source_id, bool):
        return None
    sid = int(source_id)
    if not 0 < sid < _GAIA_MAX_SOURCE_ID:
        return None
    hp12 = sid >> 35
    return f"{hp12 >> 24:X}" + "".join(str((hp12 >> shift) & 3) for shift in range(22, -1, -2))


def v21_dev_tile_flag(source_id, *, tile_id=None):
    """FC8(a) descriptive disclosure: whether source lies on one of v2.1's 7 TRAIN/VAL tiles.

    Returns (bool | None, reason | None). Fails closed to (None, reason) when unmapped
    or when an explicit Gaia tile_id disagrees with source_id's HEALPix region.
    Never feeds classify().
    """
    code = _gaia_region_code(source_id)
    valid_tile = isinstance(tile_id, str) and _GAIA_TILE_RE.fullmatch(tile_id) is not None
    if valid_tile:
        if code is not None and not code.startswith(tile_id):
            return None, f"Provided tile_id {tile_id!r} disagrees with source_id HEALPix region {code!r}."
        return tile_id in V21_DEV_TILES, None
    if code is None:
        return None, "Source ID is missing or outside Gaia DR4 HEALPix range."
    return any(code.startswith(tile) for tile in V21_DEV_TILES), None


def has_out_of_window_dips_flag(recurrence, n_other_dip_transits, *, candidate_class=None, events_reason=None):
    """FC8(b) descriptive disclosure: single-episode outcome AND n_other_dip_transits > 0.

    Returns (bool | None, reason | None). Fails closed to (None, reason) whenever the
    single-episode state is unknown (missing recurrence without SINGLE_EVENT_UNCONFIRMED)
    or n_other_dip_transits is null, carrying events_reason verbatim when provided.
    Uses the exact same events/sources recurrence input across tiers and diagnostics.
    Never feeds classify().
    """
    if isinstance(n_other_dip_transits, bool):
        raise ValueError(f"n_other_dip_transits must be non-negative int or None, got {n_other_dip_transits!r}")
    if n_other_dip_transits is not None:
        if not isinstance(n_other_dip_transits, numbers.Integral) or int(n_other_dip_transits) < 0:
            raise ValueError(f"n_other_dip_transits must be non-negative int or None, got {n_other_dip_transits!r}")
    if recurrence is not None and recurrence not in ("ONE_EPISODE", "REPEATED"):
        raise ValueError(f"recurrence must be 'ONE_EPISODE', 'REPEATED', or None, got {recurrence!r}")
    if candidate_class is not None:
        validate_class(candidate_class)
    if events_reason is not None and not isinstance(events_reason, str):
        raise ValueError(f"events_reason must be str or None, got {events_reason!r}")
    ev_note = events_reason.strip() if isinstance(events_reason, str) and events_reason.strip() else None

    if recurrence == "ONE_EPISODE" or candidate_class == "SINGLE_EVENT_UNCONFIRMED":
        single_episode = True
    elif recurrence == "REPEATED":
        single_episode = False
    else:
        single_episode = None

    if single_episode is None:
        base = (
            "Recurrence and out-of-window dip count are unavailable."
            if n_other_dip_transits is None
            else "Recurrence is unavailable."
        )
        return None, f"{base} {ev_note}" if ev_note else base
    if n_other_dip_transits is None:
        base = "Out-of-window dip count (n_other_dip_transits) is unavailable."
        return None, f"{base} {ev_note}" if ev_note else base
    return bool(single_episode and int(n_other_dip_transits) > 0), None


def descriptive_disclosure_fields(
    source_id,
    *,
    recurrence=None,
    n_other_dip_transits=None,
    candidate_class=None,
    events_reason=None,
    tile_id=None,
    test4_wide_status=None,
    test4_wide_reason=None,
):
    """Build all FC3/FC8 descriptive disclosure fields from one shared definition for tiers and diagnostics.

    Never feeds classify().
    """
    v21_dev, v21_reason = v21_dev_tile_flag(source_id, tile_id=tile_id)
    has_oow, oow_reason = has_out_of_window_dips_flag(
        recurrence,
        n_other_dip_transits,
        candidate_class=candidate_class,
        events_reason=events_reason,
    )
    if test4_wide_status is None:
        t4_status = cfg.NOT_TESTABLE
        t4_reason = (
            test4_wide_reason.strip()
            if isinstance(test4_wide_reason, str) and test4_wide_reason.strip()
            else "Wide run-list Test 4 result was not supplied."
        )
    else:
        if test4_wide_status not in (cfg.PASSED, cfg.FAILED, cfg.NOT_TESTABLE):
            raise ValueError(f"Invalid test4_wide_status: {test4_wide_status!r}")
        if not isinstance(test4_wide_reason, str) or not test4_wide_reason.strip():
            raise ValueError("test4_wide_status requires a nonblank test4_wide_reason")
        t4_status = test4_wide_status
        t4_reason = test4_wide_reason
    return {
        "test4_wide_status": t4_status,
        "test4_wide_reason": t4_reason,
        "v21_dev_tile": v21_dev,
        "v21_dev_tile_reason": v21_reason,
        "has_out_of_window_dips": has_oow,
        "has_out_of_window_dips_reason": oow_reason,
    }


def populate_tier_descriptive_columns(row, *, event_source=None, test4_row=None, tile_id=None):
    """Return a copy of a tier row populated with all FC3/FC8 descriptive columns using shared helpers."""
    ev = event_source or {}
    t4 = test4_row or {}
    fields = descriptive_disclosure_fields(
        row["source_id"],
        recurrence=ev.get("recurrence"),
        n_other_dip_transits=ev.get("n_other_dip_transits"),
        candidate_class=row.get("candidate_class"),
        events_reason=ev.get("events_reason"),
        tile_id=tile_id,
        test4_wide_status=t4.get("test4_wide_status"),
        test4_wide_reason=t4.get("test4_wide_reason"),
    )
    return {**row, **fields}


def _finite_real(value, label):
    if value is None:
        return None
    if not isinstance(value, numbers.Real) or isinstance(value, bool):
        raise ValueError(f"{label} must be a real number or None, got {value!r}")
    x = float(value)
    return x if math.isfinite(x) else None


def validate_class(value):
    if value not in cfg.CLASSES:
        raise ValueError(f"unknown candidate class: {value!r}")


def extract_legacy_note_sign(note):
    """Sole parser for legacy brightening notes (docs/PREREGISTRATION.md:356-357)."""
    if note is None:
        return None
    if not isinstance(note, str):
        raise ValueError(f"legacy note must be str or None, got {type(note).__name__}")
    return "brightening" if _BRIGHTENING_RE.search(note) else None


def head_event_sign(detector_sign, legacy_note_sign, *, event_resolved=True):
    """HEAD 6434064/787509e priority sign for C3 classify_pre_amendment."""
    if type(event_resolved) is not bool:
        raise ValueError(f"event_resolved must be bool, got {event_resolved!r}")
    if detector_sign is not None and detector_sign not in VALID_EVENT_SIGNS:
        raise ValueError(f"invalid detector_sign: {detector_sign!r}")
    if legacy_note_sign is not None and legacy_note_sign not in VALID_EVENT_SIGNS:
        raise ValueError(f"invalid legacy_note_sign: {legacy_note_sign!r}")
    if not event_resolved:
        if detector_sign is not None:
            raise ValueError("detector_sign requires event_resolved=True")
        return None
    if detector_sign is not None:
        return detector_sign
    if legacy_note_sign == "brightening":
        return "brightening"
    return "dip"


def resolve_event_sign(raw_sign_inputs, *, clean_g_event_depth=None):
    """C4 sole sign function across cat1/, cloud/, tools/ (docs/PREREGISTRATION.md:354-357,544-545)."""
    if isinstance(raw_sign_inputs, dict):
        unknown = set(raw_sign_inputs) - _RAW_SIGN_KEYS
        if unknown:
            raise ValueError(f"Unknown key(s) in raw_sign_inputs: {sorted(unknown)}")
        raw = RawSignInputs(**raw_sign_inputs)
    elif isinstance(raw_sign_inputs, RawSignInputs):
        raw = raw_sign_inputs
    else:
        raise ValueError(f"raw_sign_inputs must be RawSignInputs or dict, got {type(raw_sign_inputs).__name__}")

    if type(raw.has_review_packet) is not bool or type(raw.event_resolved) is not bool:
        raise ValueError("has_review_packet and event_resolved must be Python bool")
    if raw.detector_sign is not None and raw.detector_sign not in VALID_EVENT_SIGNS:
        raise ValueError(f"invalid detector_sign: {raw.detector_sign!r}")
    if raw.detector_sign is not None:
        if raw.detector_sign_source not in DETECTOR_SIGN_SOURCES:
            raise ValueError(f"detector_sign requires detector_sign_source in {sorted(DETECTOR_SIGN_SOURCES)}, got {raw.detector_sign_source!r}")
    elif raw.detector_sign_source is not None:
        raise ValueError(f"detector_sign_source must be None when detector_sign is None, got {raw.detector_sign_source!r}")
    if raw.legacy_note_sign is not None and raw.legacy_note_sign not in VALID_EVENT_SIGNS:
        raise ValueError(f"invalid legacy_note_sign: {raw.legacy_note_sign!r}")
    if raw.old_table is not None and raw.old_table not in VALID_OLD_TABLES:
        raise ValueError(f"invalid old_table: {raw.old_table!r}")
    if not raw.event_resolved and raw.detector_sign is not None:
        raise ValueError("detector_sign requires event_resolved=True")

    if not raw.event_resolved:
        event_sign, sign_source = None, None
    elif raw.detector_sign is not None:
        event_sign, sign_source = raw.detector_sign, raw.detector_sign_source
    elif raw.legacy_note_sign == "brightening":
        event_sign, sign_source = "brightening", "legacy_note_fallback"
    elif raw.old_table == "01" and raw.has_review_packet is False:
        event_sign, sign_source = "dip", "old_table_01_default"
    else:
        event_sign, sign_source = None, None

    depth = _finite_real(clean_g_event_depth, "clean_g_event_depth")
    measured = "dip" if (depth is not None and depth > 0.0) else ("brightening" if (depth is not None and depth < 0.0) else None)
    claim_dis = bool(raw.detector_sign is not None and raw.legacy_note_sign is not None and raw.detector_sign != raw.legacy_note_sign)
    distinct = {x for x in (raw.detector_sign, raw.legacy_note_sign, measured) if x is not None}
    tier_a_dis = len(distinct) >= 2
    if claim_dis:
        extra = f", measured={measured}" if measured is not None else ""
        reason = f"claim sign disagreement: detector={raw.detector_sign}, legacy_note={raw.legacy_note_sign}{extra}"
    elif tier_a_dis:
        claim = raw.detector_sign or raw.legacy_note_sign
        reason = f"sign disagreement with measured clean G depth: claim={claim}, measured={measured}"
    else:
        reason = None
    return SignResolution(
        event_sign=event_sign,
        sign_source=sign_source,
        detector_sign=raw.detector_sign,
        detector_sign_source=raw.detector_sign_source,
        legacy_note_sign=raw.legacy_note_sign,
        measured_sign=measured,
        claim_sign_disagreement=claim_dis,
        tier_a_sign_disagreement=tier_a_dis,
        sign_disagreement_reason=reason,
        head_event_sign=head_event_sign(raw.detector_sign, raw.legacy_note_sign, event_resolved=raw.event_resolved),
    )


def classify_pre_amendment(sign, n_scans, tests, *, g_event_depth, recurrence):
    """Frozen reference copy of HEAD cat1/tables.py:602-640 (zero Amendment F1-F5 logic)."""
    if sign not in ("dip", "brightening", "non_variable_dynamical", None):
        raise ValueError(f"unexpected candidate input: {sign!r}, {n_scans!r}")
    if any(i in tests and tests[i]["result"] == cfg.NOT_CALIBRATED for i in (1, 2, 3)):
        raise ValueError("Invalid deciding-test result")
    if sign == "brightening":
        return "NOT_A_DIP", "event is a brightening"
    if sign == "non_variable_dynamical":
        return "NOT_A_DIP", "the detector describes a dynamical signal without a photometric event"
    if type(n_scans) is not int or n_scans < 0:
        raise ValueError(f"unexpected marked scan count: {n_scans!r}")
    if n_scans == 0:
        return "UNCLASSIFIED", "no marked transit times"
    if n_scans == 1:
        return "SINGLE_EVENT_UNCONFIRMED", "one marked rotation group"
    outcomes = {i: tests[i]["result"] for i in cfg.TIER_A_TESTS}
    if not set(outcomes.values()) <= set(RESULTS):
        raise ValueError("Invalid deciding-test result")
    failed = [TEST_NAMES[i - 1] for i, status in outcomes.items() if status == cfg.FAILED]
    blocked = [TEST_NAMES[i - 1] for i in (3, 4) if outcomes[i] == cfg.NOT_TESTABLE]
    uncovered = ["time_cluster not calibrated"] if outcomes[4] == cfg.NOT_CALIBRATED else []
    reasons = ([f"{name} failed" for name in failed]
               + [f"{name} not testable" for name in blocked] + uncovered)
    if g_event_depth is None or not math.isfinite(g_event_depth) or g_event_depth <= 0:
        reasons.append("no positive G depth")
    if recurrence != cfg.TIER_A_RECURRENCE:
        reasons.append("one episode: marked rotation groups without an intervening valid unmarked transit"
                       if recurrence == "ONE_EPISODE" else "recurrence unavailable")
    if reasons:
        return "TIER_B", "; ".join(reasons)
    if all(status == cfg.PASSED for status in outcomes.values()):
        return "TIER_A_COMPLETE", "repeated event with positive G depth, all deciding tests passed"
    partial = [f"test {i} {status.lower().replace('_', ' ')}" for i, status in outcomes.items()
               if status != cfg.PASSED]
    return "TIER_A_PARTIAL", ", ".join(["tests 3 and 4 passed", "no deciding test failed", *partial])


# Rule 28: Hardcoded SHA-256 of frozen classify_pre_amendment source (verified by G-D2;
# copied verbatim from HEAD 787509e cat1/tables.py:602-640).
PRE_AMENDMENT_CLASSIFY_SHA256 = "24313b1523a513c51e479a47f027289ca6ee03d9858571480f5073c582d2d544"


def verify_pre_amendment_integrity():
    """Verify frozen classify_pre_amendment source has not drifted from its pinned SHA-256."""
    actual = hashlib.sha256(inspect.getsource(classify_pre_amendment).encode("utf-8")).hexdigest()
    if actual != PRE_AMENDMENT_CLASSIFY_SHA256:
        raise ValueError(f"classify_pre_amendment SHA-256 mismatch: {actual} != {PRE_AMENDMENT_CLASSIFY_SHA256}")
    return actual


def apply_pre_amendment_ceiling(c_pre, c_new):
    """C3 single ceiling clamp: final_class = min_R(c_pre, c_new). Never aborts on valid classes."""
    validate_class(c_pre)
    validate_class(c_new)
    if cfg.CLASS_RANKS[c_new] > cfg.CLASS_RANKS[c_pre]:
        return CeilingResult(c_pre, c_pre, c_new, True, f"clamped to pre-amendment ceiling {c_pre} (from {c_new})")
    return CeilingResult(c_new, c_pre, c_new, False, None)


def _validate_sign_resolution(sr):
    if not isinstance(sr, SignResolution):
        raise ValueError(f"Expected SignResolution from resolve_event_sign, got {type(sr).__name__}: {sr!r}")
    if sr.sign_source in FORBIDDEN_SIGN_SOURCES:
        raise ValueError(f"Forbidden sign_source: {sr.sign_source!r}")
    if sr.event_sign is None:
        if sr.sign_source is not None:
            raise ValueError(f"sign_source must be None when event_sign is None, got {sr.sign_source!r}")
    else:
        if sr.event_sign not in VALID_EVENT_SIGNS or sr.sign_source not in ALLOWED_SIGN_SOURCES:
            raise ValueError(f"Invalid sign/sign_source pair: ({sr.event_sign!r}, {sr.sign_source!r})")


def _check_step_a1(n_scans, photometry_coverage, window_admitted):
    if type(n_scans) is not int or n_scans < 0:
        raise ValueError(f"unexpected marked scan count: {n_scans!r}")
    if (photometry_coverage == "UNKNOWN" or window_admitted is False) and n_scans >= 1:
        raise ValueError(
            f"Step A.1 invariant violated: n_scans={n_scans} >= 1 with "
            f"photometry_coverage={photometry_coverage!r}, window_admitted={window_admitted!r}"
        )


def _test_result_codes(tests):
    if not isinstance(tests, dict):
        raise ValueError(f"tests must be a dict, got {type(tests).__name__}")
    outcomes = {}
    for i in cfg.TIER_A_TESTS:
        if i not in tests:
            raise ValueError(f"Missing deciding-test result for test {i}")
        entry = tests[i]
        if not isinstance(entry, dict) or "result" not in entry:
            raise ValueError(f"Invalid deciding-test entry for test {i}")
        status = entry["result"]
        if status not in RESULTS:
            raise ValueError(f"Invalid deciding-test result for test {i}: {status!r}")
        if i in (2, 3) and status == cfg.NOT_CALIBRATED:
            raise ValueError(f"Invalid deciding-test result: test {i} cannot be NOT_CALIBRATED")
        outcomes[i] = status
    return outcomes


def _validated_outcomes(tests, *, k1_state=None):
    if k1_state not in _K1_STATES:
        raise ValueError(f"Invalid k1_state: {k1_state!r}")
    outcomes = _test_result_codes(tests)
    if k1_state in ("pending", "pending_strict") and outcomes[1] == cfg.PASSED:
        raise ValueError("Test 1 cannot be PASSED while K1 is pending")
    return outcomes


def _outcomes_for_policy(tests, *, k1_state, policy):
    if policy != "individual":
        return _validated_outcomes(tests, k1_state=k1_state)
    # A1MESS. The admitted A9 scope requires pending 1B. The checked
    # individual projection supplied 1A here, never a combined pass.
    if k1_state != "pending":
        raise ValueError("The individual scope requires pending K1")
    return _test_result_codes(tests)


# Rule 28, chosen after seeing DR4 data. K16REG (a), 2026-12-13,
# research/owner_answer_20261213a_h6arch_k16reg.txt, item 2, "beschreibende Farbregel",
# SHA-256 bab0d7a9508fdc5dd779e889df0cf4293fdfc6a658001f9e328aacfd321149d8.
# research/owner_answer_20261212_color_descriptive.txt, "keine sperre oder kriteriunm".
# Keep all measurements. Only the decision set loses Test 6, including at the
# pre-amendment ceiling and for D12. Never mutate the historical configuration.
def _deciders(policy):
    if policy == "historical":
        return cfg.TIER_A_TESTS
    if policy in ("colour64", "individual"):
        return tuple(i for i in cfg.TIER_A_TESTS if i != 6)
    raise ValueError(f"Unknown tier policy: {policy!r}")


def _original_tests(tests):
    """Require the original measured rows even on early dispositions."""
    for i in cfg.TIER_A_TESTS:
        row = tests.get(i)
        if not isinstance(row, dict):
            raise ValueError(f"Missing deciding-test row for test {i}")
        for prefix in ("", "pre_f5_"):
            if row.get(prefix + "result") not in RESULTS:
                raise ValueError(f"Invalid {prefix}result for test {i}")
            reason = row.get(prefix + "reason")
            if not isinstance(reason, str) or not reason.strip():
                raise ValueError(f"Missing {prefix}reason for test {i}")
            if reason == D12_POOLED_FAILURE_REASON:
                raise ValueError("Already projected D12 outcome")
        # artefact_tests._pre_f5_outcome: the only remapping on write is Test 1.
        original = cfg.NOT_TESTABLE if i == 1 and row["result"] == cfg.NOT_CALIBRATED else row["result"]
        if row["pre_f5_result"] != original or row["pre_f5_reason"] != row["reason"]:
            raise ValueError(f"Expected original producer outcome for test {i}")


def source_failed(tests, *, policy):
    """Build verified_source_failed from the original rows before episode evaluation."""
    deciding = _deciders(policy)
    if policy in ("colour64", "individual"):
        _original_tests(tests)
    return any(tests[i]["result"] == cfg.FAILED for i in deciding)


def _pre_amendment_result(pre_inputs, *, ignore_recurrence=False, policy="historical"):
    if not ignore_recurrence and policy == "historical":
        return classify_pre_amendment(
            pre_inputs.head_event_sign,
            pre_inputs.n_distinct_scans,
            pre_inputs.pre_f5_tests,
            g_event_depth=pre_inputs.g_event_depth,
            recurrence=pre_inputs.recurrence,
        )
    # Keep the frozen historical function intact. Only the control quota may
    # omit the pre-F recurrence check. Never synthesize a colour pass.
    sign, n_scans, tests, depth = (
        pre_inputs.head_event_sign, pre_inputs.n_distinct_scans, pre_inputs.pre_f5_tests, pre_inputs.g_event_depth
    )
    if sign in ("brightening", "non_variable_dynamical") or n_scans < 2:
        return classify_pre_amendment(sign, n_scans, tests, g_event_depth=depth, recurrence=pre_inputs.recurrence)
    if any(i in tests and tests[i]["result"] == cfg.NOT_CALIBRATED for i in (1, 2, 3)):
        raise ValueError("Invalid deciding-test result")
    outcomes = {i: tests[i]["result"] for i in _deciders(policy)}
    if not set(outcomes.values()) <= set(RESULTS):
        raise ValueError("Invalid deciding-test result")
    failed = [TEST_NAMES[i - 1] for i, st in outcomes.items() if st == cfg.FAILED]
    blocked = [TEST_NAMES[i - 1] for i in (3, 4) if outcomes[i] == cfg.NOT_TESTABLE]
    uncovered = ["time_cluster not calibrated"] if outcomes[4] == cfg.NOT_CALIBRATED else []
    reasons = [f"{n} failed" for n in failed] + [f"{n} not testable" for n in blocked] + uncovered
    if depth is None or not math.isfinite(depth) or depth <= 0:
        reasons.append("no positive G depth")
    if not ignore_recurrence and pre_inputs.recurrence != cfg.TIER_A_RECURRENCE:
        reasons.append("one episode: marked rotation groups without an intervening valid unmarked transit"
                       if pre_inputs.recurrence == "ONE_EPISODE" else "recurrence unavailable")
    if reasons:
        return "TIER_B", "; ".join(reasons)
    complete = all(st == cfg.PASSED for st in outcomes.values())
    if policy == "historical":  # Preserve the historical quota response.
        return ("TIER_A_COMPLETE" if complete else "TIER_A_PARTIAL"), "ok"
    # Match classify_pre_amendment's explanation for the actual deciding tests.
    if complete:
        return "TIER_A_COMPLETE", "repeated event with positive G depth, all deciding tests passed"
    partial = [f"test {i} {status.lower().replace('_', ' ')}" for i, status in outcomes.items()
               if status != cfg.PASSED]
    return "TIER_A_PARTIAL", ", ".join(["tests 3 and 4 passed", "no deciding test failed", *partial])


def _d12_blocked(pooled_calibration_failed, ev, tests, *, policy="historical"):
    if type(pooled_calibration_failed) is not bool:
        raise ValueError(f"pooled_calibration_failed must be bool, got {pooled_calibration_failed!r}")
    if pooled_calibration_failed:
        return True
    if ev is not None and D12_POOLED_FAILURE_REASON in ev.vetoes:
        return True
    return isinstance(tests, dict) and any(
        isinstance(tests.get(i), dict) and tests[i].get("reason") == D12_POOLED_FAILURE_REASON
        for i in _deciders(policy)
    )


def _reject_embedded_approval(obj, label):
    if isinstance(obj, dict):
        for key, val in obj.items():
            if key in _FORBIDDEN_EMBEDDED_APPROVAL_KEYS:
                raise ValueError(f"{label} must not embed approval record key {key!r}")
            _reject_embedded_approval(val, label)
    elif isinstance(obj, list):
        for item in obj:
            _reject_embedded_approval(item, label)


def _parse_json_obj(raw, label):
    if isinstance(raw, dict):
        obj, digest = dict(raw), hashlib.sha256(json.dumps(raw, sort_keys=True, allow_nan=False).encode("utf-8")).hexdigest()
    else:
        raw_bytes = raw.encode("utf-8") if isinstance(raw, str) else (bytes(raw) if isinstance(raw, (bytes, bytearray)) else None)
        if raw_bytes is None:
            raise ValueError(f"{label} must be dict, bytes, or UTF-8 str")
        digest = hashlib.sha256(raw_bytes).hexdigest()
        def unique(pairs):
            out = {}
            for k, v in pairs:
                if k in out:
                    raise ValueError(f"Duplicate JSON key in {label}: {k!r}")
                out[k] = v
            return out
        try:
            obj = json.loads(raw_bytes.decode("utf-8"), object_pairs_hook=unique,
                             parse_constant=lambda v: (_ for _ in ()).throw(ValueError(f"Non-finite JSON in {label}: {v!r}")))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Malformed JSON in {label}") from exc
        if not isinstance(obj, dict):
            raise ValueError(f"Expected JSON object in {label}")
    _reject_embedded_approval(obj, label)
    return obj, digest


def _validate_detached_approval(approval, expected_sha, per_bin_sha=None):
    if not isinstance(approval, dict) or (_DETACHED_APPROVAL_KEYS - set(approval)):
        raise ValueError("Unadmitted calibration receipt: valid detached owner approval required")
    ts, src, src_sha, pay_sha = (approval[k] for k in ("owner_approval", "owner_approval_source", "owner_approval_source_sha256", "payload_sha256"))
    if not isinstance(ts, str) or _ISO_DATE_OR_TS_RE.fullmatch(ts) is None or not isinstance(src, str) or not src.strip():
        raise ValueError("Invalid detached owner_approval date or source")
    if not isinstance(src_sha, str) or _HEX64.fullmatch(src_sha) is None:
        raise ValueError("Detached approval requires lowercase SHA-256 owner_approval_source_sha256")
    if not isinstance(pay_sha, str) or _HEX64.fullmatch(pay_sha) is None or pay_sha != expected_sha:
        raise ValueError("Detached approval payload_sha256 mismatch against receipt SHA-256")
    if per_bin_sha is not None:
        pb_pin = approval.get("per_bin_sha256")
        if not isinstance(pb_pin, str) or _HEX64.fullmatch(pb_pin) is None or pb_pin != per_bin_sha:
            raise ValueError("Detached approval per_bin_sha256 missing or mismatch")
    elif "per_bin_sha256" in approval:
        raise ValueError("Unexpected per_bin_sha256 without separate per_bin payload")
    return ts, src, src_sha


def _extract_pooled_failed_tests(pooled, pooled_failed_tests):
    failed = set()
    if pooled is not None:
        if not isinstance(pooled, dict):
            raise ValueError("pooled calibration block must be a JSON object")
        for name, entry in pooled.items():
            key = "targets_met" if isinstance(entry, dict) and "targets_met" in entry else ("passed" if isinstance(entry, dict) and "passed" in entry else None)
            if name not in _CALIBRATED_TESTS or key is None or type(entry[key]) is not bool:
                raise ValueError(f"Invalid pooled calibration entry for {name!r}")
            if not entry[key]:
                failed.add(name)
    if pooled_failed_tests is not None:
        if not isinstance(pooled_failed_tests, (list, tuple, set, frozenset)) or not set(pooled_failed_tests) <= set(_CALIBRATED_TESTS):
            raise ValueError("Invalid pooled_failed_tests collection")
        failed.update(pooled_failed_tests)
    return frozenset(failed)


def admit_calibration_receipt(
    *, data=None, receipt_bytes=None, receipt_sha256=None, per_bin=None, detached_approval=None, expected_pin=None,
) -> AdmittedCalibrationReceipt:
    """Admit a per-bin calibration receipt strictly via calibration_receipt and detached approval."""
    if (data is None) == (receipt_bytes is None):
        raise ValueError("Provide exactly one of data or receipt_bytes")
    if data is not None:
        calibration, base_sha = calibration_receipt.read_calibration(data, expected=expected_pin)
        calibration_receipt.require_class_calibration(calibration, base_sha)
        rec_path = calibration_receipt.checked_regular_file(data, calibration_receipt.CALIBRATION_RECEIPT, "calibration receipt")
        if rec_path is None or _parse_json_obj(rec_path.read_bytes(), "calibration receipt")[1] != base_sha:
            raise ValueError("Missing or mismatched calibration receipt SHA-256")
        raw_sha, meta = base_sha, {}
    else:
        if isinstance(receipt_bytes, dict):
            raise ValueError("receipt_bytes must be bytes or UTF-8 str")
        raw_obj, raw_sha = _parse_json_obj(receipt_bytes, "calibration receipt")
        if not isinstance(receipt_sha256, str) or _HEX64.fullmatch(receipt_sha256) is None or receipt_sha256 != raw_sha:
            raise ValueError("Calibration receipt SHA-256 mismatch")
        if unknown := set(raw_obj) - (_BASE_CAL_KEYS | _EXTRA_RECEIPT_KEYS):
            raise ValueError(f"Unknown calibration receipt key(s): {sorted(unknown)}")
        base_bytes = json.dumps({k: v for k, v in raw_obj.items() if k in _BASE_CAL_KEYS}, sort_keys=True, allow_nan=False).encode("utf-8")
        base_sha = hashlib.sha256(base_bytes).hexdigest()
        calibration = calibration_receipt.verify_calibration(base_bytes, base_sha)
        calibration_receipt.require_class_calibration(calibration, base_sha)
        meta = {k: v for k, v in raw_obj.items() if k in _EXTRA_RECEIPT_KEYS}

    per_bin_sha = None
    separate_scope_complete = False
    if per_bin is not None:
        per_bin_obj, per_bin_sha = _parse_json_obj(per_bin, "per-bin receipt")
        if unknown := set(per_bin_obj) - _EXTRA_RECEIPT_KEYS:
            raise ValueError(f"Unknown per-bin receipt key(s): {sorted(unknown)}")
        # A9 writes the bin coverage and explicit pooled failures together.
        # Retain admission of legacy inline metadata only for the historical path.
        separate_scope_complete = (not meta and "calibrated_bins" in per_bin_obj
                                   and isinstance(per_bin_obj.get("pooled_failed_tests"), list))
        meta.update(per_bin_obj)

    owner_approval, owner_src, owner_src_sha = _validate_detached_approval(detached_approval, raw_sha, per_bin_sha)
    if meta.get("pooled_only") is True or meta.get("scope") == "pooled" or meta.get("mode") == "pooled":
        raise ValueError("Pooled-only calibration receipt rejected: per-bin calibrated_bins required")
    if meta.get("calibrated_bins") is None:
        raise ValueError(f"{'Pooled-only' if ('pooled' in meta or 'pooled_failed_tests' in meta) else 'Ceiling-only'} calibration receipt rejected: per-bin calibrated_bins required")

    edges = scope.require_g_edges({"g_edges": calibration.g_edges})
    k1_state = "pending" if calibration.dpac_reproduced is None else ("enabled" if calibration.dpac_reproduced else "dropped")
    if (matched := meta.get("k1_matched_count")) is not None and (type(matched) is not int or matched < 0 or (matched < K1_MIN_MATCHED and k1_state == "enabled")):
        raise ValueError(f"Invalid k1_matched_count {matched!r} (< {K1_MIN_MATCHED} must stay pending)")

    raw_bins = meta["calibrated_bins"]
    required_keys = set(_REQUIRED_BIN_TESTS) | ({"K1"} if k1_state == "enabled" else set()) | ({"K5"} if calibration.k5 is not None else set())
    if not isinstance(raw_bins, dict) or not set(raw_bins) <= set(_CALIBRATED_TESTS) or (required_keys - set(raw_bins)):
        raise ValueError("calibrated_bins must explicitly cover all required calibrated tests (K1/K4/K5/K6)")
    cal_bins = {}
    for name in _CALIBRATED_TESTS:
        if name in raw_bins:
            scope.bin_coverage_outcome(name, edges[1], raw_bins[name], covered_max_g=edges[-1], g_edges=edges)
            cal_bins[name] = frozenset(int(b) for b in raw_bins[name])
        else:
            cal_bins[name] = frozenset()
    if k1_state != "enabled" and cal_bins["K1"]:
        raise ValueError(f"{k1_state.capitalize()} K1 cannot declare calibrated bins")

    return AdmittedCalibrationReceipt(
        calibration=calibration, receipt_sha256=raw_sha, base_calibration_sha256=base_sha, g_edges=edges,
        calibrated_bins=MappingProxyType(cal_bins), covered_max_g=MappingProxyType({"K1": None, **calibration.g_coverage}),
        k1_state=k1_state, pooled_failed_tests=_extract_pooled_failed_tests(meta.get("pooled"), meta.get("pooled_failed_tests")),
        owner_approval=owner_approval, owner_approval_source=owner_src, owner_approval_source_sha256=owner_src_sha,
        per_bin_sha256=per_bin_sha,
        separate_scope_complete=separate_scope_complete,
        _seal=_ADMISSION_SEAL,
    )


def _require_admitted_receipt(receipt):
    if not isinstance(receipt, AdmittedCalibrationReceipt):
        raise ValueError("Tiering requires an admitted per-bin calibration receipt from admit_calibration_receipt")
    return receipt


def _test1b_not_calibrated_blocks_tier_a():
    if OPEN1_TEST1B_NOT_CALIBRATED_CLASS not in ("TIER_B", "TIER_A_PARTIAL"):
        raise ValueError(f"Invalid OPEN1_TEST1B_NOT_CALIBRATED_CLASS: {OPEN1_TEST1B_NOT_CALIBRATED_CLASS!r}")
    return OPEN1_TEST1B_NOT_CALIBRATED_CLASS == "TIER_B"


def _check_coverage_outcome(test_num, result, reason, outside):
    if outside is None or result == cfg.FAILED:
        return result, reason
    if result == cfg.PASSED:
        raise ValueError(f"Forged pass for test {test_num}: {outside[1]}")
    return outside[0], outside[1]


# Rule 28. 2026-12-13, chosen after seeing DR4 data.
# research/owner_answer_20261213e_a1mess_a4mess.txt
# SHA-256 ecff0493c2288cf530e0bbf1f655ed2d7d5fddcf0f2f4a7e9eebe5550163480c
# A1MESS (a) "Gaia-Einzelprüfung verlangen", A4MESS (a) "Den einzelnen Befund
# und die Kalibrierung getrennt". cal63_rcpa_1212.md:13-15,28-31 and
# research/delegated_vote_20261212_rcpa.txt:6-7,14 "Only K4 qualifies, only in Bin 3".
# The pinned A9 inputs identify the tested scope, not an approval to run.
def _require_individual_scope(rec):
    _require_admitted_receipt(rec)
    if not (rec.separate_scope_complete
            and rec.receipt_sha256 == "5ddaa9907d713454cdb5744dfe49bd5549e384986970e7e362d8926e2615bd28"
            and rec.per_bin_sha256 == "e978b75693b1be11235aee97dac714fd829a307fa32a45ad52b689ddbeac441a"
            and rec.k1_state == "pending" and rec.calibration.k5 is None
            and rec.calibrated_bins["K4"] == {3}
            and rec.covered_max_g["K4"] == 15.99969482421875
            and rec.pooled_failed_tests == {"K1", "K5", "K6"}):
        raise ValueError("Individual evidence requires the pinned A9 calibration and scope")


def _check_individual(proof, *, tests, phot_g_mean_mag, receipt, episode_evidence=None):
    """Check original rows, admitted A9 identity and (if supplied) this exact episode."""
    rec = tier_evidence._individual_record(proof)
    _require_individual_scope(receipt)
    if receipt is not rec.receipt or rec.tests != tier_evidence._individual_sha((tests, phot_g_mean_mag)):
        raise ValueError("Foreign tests, G or receipt")
    if episode_evidence is not None and rec.episode is not episode_evidence:
        raise ValueError("Foreign episode")
    return json.loads(rec.one), dict(result=rec.four_result, reason=rec.four_reason)


def _individual_projection(tests, rec, mag, measured, effective, prior):
    """Apply the same measured source tests at both stages. Do not copy one stage into the other."""
    one, four = measured
    for i, observation in ((1, one), (4, four)):
        status, reason = observation["result"], observation["reason"]
        if (status not in (cfg.PASSED, cfg.FAILED, cfg.NOT_TESTABLE)
                or not isinstance(reason, str) or not reason.strip() or reason == D12_POOLED_FAILURE_REASON):
            raise ValueError(f"Invalid individual measurement for test {i}")
        row = tests[i]
        if (row["result"] == cfg.FAILED) != (status == cfg.FAILED):
            raise ValueError(f"Original test {i} and individual failure disagree")
        if i == 4:
            outside = scope.bin_coverage_outcome(
                i, mag, rec.calibrated_bins["K4"], covered_max_g=rec.covered_max_g["K4"], g_edges=rec.g_edges)
            if outside is None or status == cfg.FAILED:
                if row["result"] != status:
                    raise ValueError("Original K4 measurement disagrees")
                continue
            if (row["result"], row["reason"]) != outside[:2]:
                raise ValueError("Original K4 does not show only a coverage gap")
            if mag is None or not math.isfinite(mag):
                continue  # Missing G remains a veto, even with usable timing.
        # check_individual bound the same raw producer evidence to both stages.
        # A1 is now 1A alone. The receipt still marks 1B pending.
        for stage in (effective, prior):
            stage[i] = dict(result=status, reason=reason)


def _individual_prior(pre, verified):
    if pre is None:
        raise ValueError("Individual evidence requires original pre-amendment inputs")
    return PreAmendmentInputs(pre.head_event_sign, pre.n_distinct_scans, pre.g_event_depth,
                              pre.recurrence, verified)


def verify_source_tests_against_receipt(
    tests, *, phot_g_mean_mag, receipt, pre_f5_tests=None, policy="historical",
    individual=None, episode_evidence=None,
) -> VerifiedSourceTests:
    """Cross-check (source, test) rows against phot_g_mean_mag, admitted receipt, and pre_f5_result."""
    rec = _require_admitted_receipt(receipt)
    if phot_g_mean_mag is not None and (not isinstance(phot_g_mean_mag, numbers.Real) or isinstance(phot_g_mean_mag, bool)):
        raise ValueError(f"phot_g_mean_mag must be a real number or None, got {phot_g_mean_mag!r}")
    if not isinstance(tests, dict) or (set(cfg.TIER_A_TESTS) - set(tests)):
        raise ValueError("Missing deciding-test result(s) for tier-time cross-check")
    deciding = _deciders(policy)
    if policy == "individual":
        _require_individual_scope(rec)
        if individual is None:
            raise ValueError("Missing individual proof")
    elif individual is not None:
        raise ValueError("Unexpected individual proof for another policy")
    if policy in ("colour64", "individual"):
        if rec.per_bin_sha256 is None or not rec.separate_scope_complete:
            raise ValueError("Descriptive colour requires a separately pinned per-bin receipt")
        _original_tests(tests)
        if pre_f5_tests is not None:
            for i in cfg.TIER_A_TESTS:
                if i not in pre_f5_tests or pre_f5_tests[i].get("reason") != tests[i]["pre_f5_reason"]:
                    raise ValueError(f"Missing or conflicting pre_f5_reason for test {i}")

    eff_tests, verified_pre, pooled_failed = {}, {}, False
    for i in (n for n in range(1, 7) if n in cfg.TIER_A_TESTS or n in tests):
        row = tests[i]
        if not isinstance(row, dict) or row.get("result") not in RESULTS:
            raise ValueError(f"Invalid deciding-test entry for test {i}")
        result, reason = row["result"], row.get("reason") or f"test {i} {row['result']}"
        eff_res, eff_reason = result, reason

        has_row_pre, has_arg_pre = "pre_f5_result" in row, (pre_f5_tests is not None and i in pre_f5_tests)
        if not has_row_pre and not has_arg_pre:
            if i in cfg.TIER_A_TESTS:
                raise ValueError(f"Tier-time cross-check requires pre_f5_result for test {i}")
            pre_res, pre_reason = result, reason
        else:
            row_pre, arg_pre = (row.get("pre_f5_result") if has_row_pre else None), (pre_f5_tests[i].get("result") if has_arg_pre else None)
            if has_row_pre and has_arg_pre and row_pre != arg_pre:
                raise ValueError(f"Conflicting pre_f5_result for test {i}: {row_pre!r} != {arg_pre!r}")
            pre_res = arg_pre if has_arg_pre else row_pre
            pre_reason = pre_f5_tests[i].get("reason") if has_arg_pre else row.get("pre_f5_reason")
            if i in (1, 2, 3) and pre_res == cfg.NOT_CALIBRATED:
                raise ValueError(f"Illegal NOT_CALIBRATED pre_f5_result for test {i}")
            if pre_res is None or ("pre_f5_reason" in row and pre_res == cfg.PASSED and (not isinstance(pre_reason, str) or not pre_reason.strip())):
                if result == cfg.PASSED:
                    raise ValueError(f"Forged pass for test {i}: missing pre_f5_result or blank pre_f5_reason")
                pre_res, pre_reason = cfg.NOT_TESTABLE, f"missing pre_f5_result for test {i}"
            if pre_res not in RESULTS:
                raise ValueError(f"Invalid pre_f5_result for test {i}: {pre_res!r}")
            if pre_res == cfg.FAILED and result != cfg.FAILED:
                raise ValueError(f"Row B3 violated for test {i}: pre_f5_result is FAILED")
            if result == cfg.PASSED and pre_res != cfg.PASSED:
                raise ValueError(f"Forged pass for test {i}: result PASSED exceeds pre_f5_result {pre_res!r}")

        if i in (2, 3):
            if result == cfg.NOT_CALIBRATED:
                raise ValueError(f"Test {i} cannot be NOT_CALIBRATED")
        elif i == 1:
            test1a = row.get("test1a_result")
            if test1a is not None and (test1a not in (cfg.PASSED, cfg.FAILED, cfg.NOT_TESTABLE) or (test1a == cfg.FAILED and result != cfg.FAILED)):
                raise ValueError(f"Row B3 or invalid test1a_result: {test1a!r}")
            if rec.k1_state == "pending" and result in (cfg.PASSED, cfg.NOT_CALIBRATED):
                raise ValueError(f"Test 1 cannot be {result} while K1 is pending")
            if rec.k1_state == "dropped" and (result == cfg.NOT_CALIBRATED or (test1a is not None and result != test1a)):
                raise ValueError("Test 1 must match fixed Test 1A (never NOT_CALIBRATED) when K1 is dropped")
            if rec.k1_state == "enabled":
                eff_res, eff_reason = _check_coverage_outcome(
                    1, result, reason, scope.bin_coverage_outcome(1, phot_g_mean_mag, rec.calibrated_bins["K1"], covered_max_g=None, g_edges=rec.g_edges)
                )
        elif i == 5 and rec.calibration.k5 is None:
            if result != cfg.NOT_TESTABLE:
                raise ValueError(f"Inactive Test 5 cannot be {result!r}")
        else:
            cal_name = _TEST_NUM_TO_CAL[i]
            eff_res, eff_reason = _check_coverage_outcome(
                i, result, reason, scope.bin_coverage_outcome(i, phot_g_mean_mag, rec.calibrated_bins[cal_name], covered_max_g=rec.covered_max_g[cal_name], g_edges=rec.g_edges)
            )

        if (not (policy in ("colour64", "individual") and i == 6)
                and _TEST_NUM_TO_CAL.get(i) in rec.pooled_failed_tests
                and (i != 1 or rec.k1_state == "enabled") and (i != 5 or rec.calibration.k5 is not None)):
            pooled_failed = pooled_failed or (i in deciding)
            if eff_res not in (cfg.FAILED, cfg.NOT_CALIBRATED):
                eff_res, eff_reason = cfg.NOT_TESTABLE, D12_POOLED_FAILURE_REASON

        eff_tests[i] = {"result": eff_res, "reason": eff_reason}
        verified_pre[i] = {"result": pre_res, "reason": pre_reason or f"pre_f5 test {i} {pre_res}"}

    if policy == "individual":
        measured = _check_individual(individual, tests=tests, phot_g_mean_mag=phot_g_mean_mag,
                                     receipt=rec, episode_evidence=episode_evidence)
        _individual_projection(tests, rec, phot_g_mean_mag, measured, eff_tests, verified_pre)
    return VerifiedSourceTests(eff_tests, verified_pre, pooled_failed, rec.k1_state)


def read_verified_source_tests(data, candidates, *, magnitudes, receipt, calibration_data=None):
    """Read tests/tests.parquet via calibration_receipt.artefact_rows and cross-check per-bin coverage."""
    rec = _require_admitted_receipt(receipt)
    disk_cal, disk_sha = calibration_receipt.read_calibration(data if calibration_data is None else calibration_data)
    calibration_receipt.require_class_calibration(disk_cal, disk_sha)
    if disk_cal != rec.calibration or disk_sha != rec.base_calibration_sha256:
        raise ValueError("Disk calibration receipt does not match admitted receipt")
    tests_by_key, _ = calibration_receipt.artefact_rows(data, candidates, calibration_data=calibration_data, require_receipt=True)
    grouped = {sid: {} for sid in candidates}
    for (sid, num), row in tests_by_key.items():
        grouped[sid][num] = row
    return {sid: verify_source_tests_against_receipt(grouped[sid], phot_g_mean_mag=magnitudes.get(sid), receipt=rec) for sid in candidates}


def _apply_receipt_check(tests, *, receipt, phot_g_mean_mag, k1_state, pre_inputs, pooled_calibration_failed,
                         check_tests=True, policy="historical", episode_evidence=None, individual=None):
    if policy != "individual" and individual is not None:
        raise ValueError("Unexpected individual proof for another policy")
    if policy in ("colour64", "individual"):
        _require_admitted_receipt(receipt)
        if pooled_calibration_failed or (episode_evidence is not None
                                        and D12_POOLED_FAILURE_REASON in episode_evidence.vetoes):
            raise ValueError("Do not reuse a pooled veto. Recompute D12 from the admitted receipt.")
        if (episode_evidence is not None and "deciding source-level failure" in episode_evidence.reasons
                and not source_failed(tests, policy=policy)):
            raise ValueError("Episode evidence carries a source failure from a different policy")
    if receipt is None:
        if phot_g_mean_mag is not None:
            raise ValueError("phot_g_mean_mag requires an admitted calibration receipt")
        return tests, None, k1_state, pooled_calibration_failed
    rec = _require_admitted_receipt(receipt)
    if k1_state is not None and k1_state != rec.k1_state:
        raise ValueError(f"k1_state {k1_state!r} disagrees with admitted receipt {rec.k1_state!r}")
    if not check_tests and policy == "historical":
        return tests, None, rec.k1_state, pooled_calibration_failed
    checked = verify_source_tests_against_receipt(
        tests, phot_g_mean_mag=phot_g_mean_mag, receipt=rec, policy=policy,
        individual=individual, episode_evidence=episode_evidence,
        pre_f5_tests=pre_inputs.pre_f5_tests if pre_inputs is not None else None,
    )
    if not check_tests:
        return tests, None, rec.k1_state, pooled_calibration_failed
    return checked.tests, checked.pre_f5_tests, checked.k1_state, pooled_calibration_failed or checked.pooled_calibration_failed


def _evaluate_post_amendment_gates(inputs, outcomes, *, ignore_recurrence, policy="historical"):
    sr, ev, reasons = inputs.sign_resolution, inputs.episode_evidence, []
    add = lambda msg: reasons.append(msg) if msg and msg not in reasons else None
    deciding = _deciders(policy)
    blocked_by_d12 = _d12_blocked(inputs.pooled_calibration_failed, ev, inputs.tests, policy=policy)

    if sr.event_sign != "dip":
        add("event sign not measured" if sr.event_sign is None else f"event sign is {sr.event_sign}")
    if sr.measured_sign != "dip":
        add("no positive clean G depth")
    if sr.tier_a_sign_disagreement:
        add(sr.sign_disagreement_reason or "sign disagreement blocks Tier A")
    if inputs.n_distinct_scans < 2:
        add(f"n_distinct_scans={inputs.n_distinct_scans} < 2")

    for i in deciding:
        if outcomes[i] == cfg.FAILED:
            add(f"{TEST_NAMES[i - 1]} failed")
    for i in (3, 4):
        if outcomes[i] == cfg.NOT_TESTABLE:
            add(f"{TEST_NAMES[i - 1]} not testable")
    if outcomes[4] == cfg.NOT_CALIBRATED:
        add("time_cluster not calibrated")
    if outcomes[1] == cfg.NOT_CALIBRATED and _test1b_not_calibrated_blocks_tier_a():
        add("scan_angle not calibrated")
    if blocked_by_d12:
        add(D12_POOLED_FAILURE_REASON)

    if ev is None:
        add("episode evidence unavailable")
    else:
        if not isinstance(ev, tier_evidence.EpisodeEvidence):
            raise ValueError(f"episode_evidence must be EpisodeEvidence or None, got {type(ev).__name__}")
        if ev.n_clean_scans < 2:
            add(f"n_clean_scans={ev.n_clean_scans} < 2")
        ev_status = ev.status_ignoring_recurrence if ignore_recurrence else ev.status
        if ev_status != cfg.PASSED:
            for msg in ev.reasons:
                add(msg)
            if not ev.reasons:
                add(f"episode evidence {ev_status}")
        min_eps = 1 if ignore_recurrence else 2
        if ev.n_clean_episodes < min_eps:
            add(f"n_clean_episodes={ev.n_clean_episodes} < {min_eps}")
        if not ignore_recurrence and ev.clean_recurrence != cfg.TIER_A_RECURRENCE:
            add(f"clean_recurrence={ev.clean_recurrence!r} insufficient")
        if ev.clean_g_event_depth is None or not math.isfinite(ev.clean_g_event_depth) or ev.clean_g_event_depth <= 0.0:
            add("clean_g_event_depth is not finite positive")
        if (ev.min_episode_significance is None or not math.isfinite(ev.min_episode_significance)
                or tier_evidence._below_f3_floor((ev.min_episode_significance,))):
            add("episode significance below 5 sigma")

    if reasons:
        return None, tuple(reasons), blocked_by_d12
    tier_a_cls = "TIER_A_COMPLETE" if all(outcomes[i] == cfg.PASSED for i in deciding) else "TIER_A_PARTIAL"
    return tier_a_cls, (), blocked_by_d12


def tier_a_gates(inputs, *, ignore_recurrence=False, policy="historical", individual=None):
    """C1 single Tier-A gate predicate shared by classifier and negative-control quotas."""
    if not isinstance(inputs, TierAGateInputs):
        raise ValueError(f"inputs must be TierAGateInputs, got {type(inputs).__name__}")
    if type(ignore_recurrence) is not bool:
        raise ValueError(f"ignore_recurrence must be bool, got {ignore_recurrence!r}")
    _validate_sign_resolution(inputs.sign_resolution)
    _check_step_a1(inputs.n_distinct_scans, inputs.photometry_coverage, inputs.window_admitted)

    eff_tests, checked_pre, eff_k1, eff_pooled = _apply_receipt_check(
        inputs.tests, receipt=inputs.receipt, phot_g_mean_mag=inputs.phot_g_mean_mag,
        k1_state=inputs.k1_state, pre_inputs=inputs.pre_inputs, pooled_calibration_failed=inputs.pooled_calibration_failed,
        policy=policy, episode_evidence=inputs.episode_evidence, individual=individual,
    )
    eff_inputs = (
        inputs if inputs.receipt is None else TierAGateInputs(
            inputs.sign_resolution, inputs.n_distinct_scans, eff_tests, inputs.episode_evidence,
            inputs.pre_inputs, inputs.photometry_coverage, inputs.window_admitted,
            eff_pooled, eff_k1, inputs.receipt, inputs.phot_g_mean_mag,
        )
    )

    outcomes = _outcomes_for_policy(eff_inputs.tests, k1_state=eff_inputs.k1_state, policy=policy)

    pre = eff_inputs.pre_inputs
    if policy == "individual":
        pre = _individual_prior(pre, checked_pre)
    if pre is None:
        ev_depth = eff_inputs.episode_evidence.clean_g_event_depth if eff_inputs.episode_evidence is not None else None
        ev_rec = eff_inputs.episode_evidence.clean_recurrence if eff_inputs.episode_evidence is not None else None
        pre = PreAmendmentInputs(
            eff_inputs.sign_resolution.head_event_sign,
            eff_inputs.n_distinct_scans,
            ev_depth,
            ev_rec,
            checked_pre if checked_pre is not None else eff_inputs.tests,
        )
    c_pre, c_pre_reason = _pre_amendment_result(pre, ignore_recurrence=ignore_recurrence, policy=policy)
    tier_a_cls, reasons, blocked_by_d12 = _evaluate_post_amendment_gates(
        eff_inputs, outcomes, ignore_recurrence=ignore_recurrence, policy=policy)
    all_reasons = list(reasons)
    if c_pre not in cfg.TIER_A_CLASSES:
        msg = f"pre-amendment ceiling {c_pre} ({c_pre_reason})"
        if msg not in all_reasons:
            all_reasons.append(msg)
        return TierAGateDecision(False, None, tuple(all_reasons), blocked_by_d12)
    if tier_a_cls is None:
        return TierAGateDecision(False, None, tuple(all_reasons), blocked_by_d12)
    final_tier_a = apply_pre_amendment_ceiling(c_pre, tier_a_cls).final_class
    return TierAGateDecision(True, final_tier_a, (), blocked_by_d12)


def _unclassified_reason(events_reason):
    if events_reason is not None and not isinstance(events_reason, str):
        raise ValueError(f"events_reason must be str or None, got {events_reason!r}")
    ev_note = events_reason.strip() if isinstance(events_reason, str) and events_reason.strip() else None
    return f"no marked transit times ({ev_note})" if ev_note else "no marked transit times"


def classify(
    sign_resolution,
    n_scans,
    tests,
    *,
    g_event_depth,
    recurrence,
    episode_evidence,
    pre_inputs=None,
    photometry_coverage=None,
    window_admitted=None,
    pooled_calibration_failed=False,
    k1_state=None,
    receipt=None,
    phot_g_mean_mag=None,
    events_reason=None,
    policy="historical",
    individual=None,
):
    """Sole release classifier: Step A (frozen below-Tier-A) -> Step B (C1) -> Step C (C3 clamp)."""
    _validate_sign_resolution(sign_resolution)
    _check_step_a1(n_scans, photometry_coverage, window_admitted)
    if events_reason is not None and not isinstance(events_reason, str):
        raise ValueError(f"events_reason must be str or None, got {events_reason!r}")
    if episode_evidence is not None and not isinstance(episode_evidence, tier_evidence.EpisodeEvidence):
        raise ValueError(f"episode_evidence must be EpisodeEvidence or None, got {type(episode_evidence).__name__}")
    depth = _finite_real(g_event_depth, "g_event_depth")

    deciding = _deciders(policy)
    needs_tests = n_scans >= 2 and sign_resolution.event_sign not in ("brightening", "non_variable_dynamical")
    eff_tests, checked_pre, k1_state, pooled_calibration_failed = _apply_receipt_check(
        tests, receipt=receipt, phot_g_mean_mag=phot_g_mean_mag, k1_state=k1_state,
        pre_inputs=pre_inputs, pooled_calibration_failed=pooled_calibration_failed, check_tests=needs_tests,
        policy=policy, episode_evidence=episode_evidence, individual=individual,
    )
    if policy == "individual" and sign_resolution.event_sign in ("brightening", "non_variable_dynamical"):
        # head_event_sign and resolve_event_sign agree on both sign-only exits.
        if (sign_resolution.head_event_sign != sign_resolution.event_sign
                or pre_inputs is not None and pre_inputs.head_event_sign != sign_resolution.event_sign):
            raise ValueError("Inconsistent prior sign on a sign-only exit")
    if policy == "individual" and needs_tests:
        pre_inputs = _individual_prior(pre_inputs, checked_pre)

    blocked_by_d12 = _d12_blocked(pooled_calibration_failed, episode_evidence, eff_tests, policy=policy)

    # Step A: frozen below-Tier-A disposition chain.
    if sign_resolution.event_sign == "brightening":
        c_a, r_a, outcomes = "NOT_A_DIP", "event is a brightening", None
    elif sign_resolution.event_sign == "non_variable_dynamical":
        c_a, r_a, outcomes = "NOT_A_DIP", "the detector describes a dynamical signal without a photometric event", None
    elif n_scans == 0:
        c_a, r_a, outcomes = "UNCLASSIFIED", _unclassified_reason(events_reason), None
    elif n_scans == 1:
        r_a = "one marked rotation group" if sign_resolution.event_sign == "dip" else "event sign not measured"
        c_a, outcomes = "SINGLE_EVENT_UNCONFIRMED", None
    else:
        outcomes = _outcomes_for_policy(eff_tests, k1_state=k1_state, policy=policy)
        reasons = (
            [f"{TEST_NAMES[i - 1]} failed" for i in deciding if outcomes[i] == cfg.FAILED]
            + [f"{TEST_NAMES[i - 1]} not testable" for i in (3, 4) if outcomes[i] == cfg.NOT_TESTABLE]
            + (["time_cluster not calibrated"] if outcomes[4] == cfg.NOT_CALIBRATED else [])
            + (["scan_angle not calibrated"] if outcomes[1] == cfg.NOT_CALIBRATED and _test1b_not_calibrated_blocks_tier_a() else [])
        )
        if depth is None or depth <= 0.0:
            reasons.append("no positive G depth")
        if recurrence != cfg.TIER_A_RECURRENCE:
            reasons.append(
                "one episode: marked rotation groups without an intervening valid unmarked transit"
                if recurrence == "ONE_EPISODE"
                else "recurrence unavailable"
            )
        if sign_resolution.event_sign is None:
            reasons.append("event sign not measured")
        if blocked_by_d12 and reasons and D12_POOLED_FAILURE_REASON not in reasons:
            reasons.append(D12_POOLED_FAILURE_REASON)
        if reasons:
            c_a, r_a = "TIER_B", "; ".join(reasons)
        elif all(outcomes[i] == cfg.PASSED for i in deciding):
            c_a, r_a = "TIER_A_COMPLETE", "repeated event with positive G depth, all deciding tests passed"
        else:
            partial = [f"test {i} {outcomes[i].lower().replace('_', ' ')}" for i in deciding if outcomes[i] != cfg.PASSED]
            c_a, r_a = "TIER_A_PARTIAL", ", ".join(["tests 3 and 4 passed", "no deciding test failed", *partial])

    # Step B: Amendment F1-F4 & D12=(a) strict Tier-A gate.
    if cfg.CLASS_RANKS[c_a] >= cfg.CLASS_RANKS["TIER_A_PARTIAL"]:
        gate_inp = TierAGateInputs(
            sign_resolution=sign_resolution,
            n_distinct_scans=n_scans,
            tests=eff_tests,
            episode_evidence=episode_evidence,
            pre_inputs=pre_inputs,
            photometry_coverage=photometry_coverage,
            window_admitted=window_admitted,
            pooled_calibration_failed=pooled_calibration_failed,
            k1_state=k1_state,
        )
        tier_a_cls, gate_reasons, blocked_by_d12 = _evaluate_post_amendment_gates(
            gate_inp, outcomes, ignore_recurrence=False, policy=policy)
        if tier_a_cls is not None:
            c_new, r_new = tier_a_cls, r_a
        else:
            c_new, r_new = "TIER_B", "; ".join(gate_reasons)
    else:
        c_new, r_new = c_a, r_a

    # Step C: Single pre-amendment ceiling clamp (C3).
    pre = pre_inputs or PreAmendmentInputs(
        sign_resolution.head_event_sign, n_scans, depth, recurrence,
        checked_pre if checked_pre is not None else eff_tests,
    )
    c_pre, c_pre_reason = _pre_amendment_result(pre, policy=policy)
    ceiling = apply_pre_amendment_ceiling(c_pre, c_new)
    final_reason = f"{ceiling.ceiling_reason}; {c_pre_reason}" if ceiling.ceiling_clamped else r_new
    return TierDecision(
        candidate_class=ceiling.final_class,
        class_reason=final_reason,
        c_pre=c_pre,
        c_pre_reason=c_pre_reason,
        c_new=c_new,
        c_new_reason=r_new,
        ceiling_clamped=ceiling.ceiling_clamped,
        ceiling_reason=ceiling.ceiling_reason,
        blocked_by_d12_interim=blocked_by_d12,
        sign_resolution=sign_resolution,
    )


def classify_with_receipt(sign_resolution, n_scans, tests, *, receipt, phot_g_mean_mag, **kwargs):
    """Mandatory-receipt release classifier requiring an admitted per-bin calibration receipt."""
    _require_admitted_receipt(receipt)
    return classify(sign_resolution, n_scans, tests, receipt=receipt, phot_g_mean_mag=phot_g_mean_mag, **kwargs)


def classify_event(
    sign_resolution,
    event,
    tests,
    *,
    episode_evidence,
    pre_inputs=None,
    photometry_coverage=None,
    window_admitted=None,
    pooled_calibration_failed=False,
    k1_state=None,
    receipt=None,
    phot_g_mean_mag=None,
    events_reason=None,
):
    return classify(
        sign_resolution,
        event["n_distinct_scans"],
        tests,
        g_event_depth=event["g_event_depth"],
        recurrence=event["recurrence"],
        episode_evidence=episode_evidence,
        pre_inputs=pre_inputs,
        photometry_coverage=photometry_coverage,
        window_admitted=window_admitted,
        pooled_calibration_failed=pooled_calibration_failed,
        k1_state=k1_state,
        receipt=receipt,
        phot_g_mean_mag=phot_g_mean_mag,
        events_reason=event.get("events_reason") if events_reason is None else events_reason,
    )


def classify_counterfactual(
    n_scans,
    tests,
    *,
    g_event_depth,
    recurrence,
    episode_evidence,
    pre_inputs=None,
    pooled_calibration_failed=False,
    k1_state=None,
    receipt=None,
    phot_g_mean_mag=None,
    policy="historical",
    individual=None,
):
    """Non-release diagnostic helper for positive/negative controls (never enters tiers.parquet)."""
    clean_d = episode_evidence.clean_g_event_depth if episode_evidence is not None else g_event_depth
    sr = resolve_event_sign(
        RawSignInputs(detector_sign="dip", detector_sign_source="all57k_detector", event_resolved=True),
        clean_g_event_depth=clean_d,
    )
    dec = classify(
        sr,
        n_scans,
        tests,
        g_event_depth=g_event_depth,
        recurrence=recurrence,
        episode_evidence=episode_evidence,
        pre_inputs=pre_inputs,
        pooled_calibration_failed=pooled_calibration_failed,
        k1_state=k1_state,
        receipt=receipt,
        phot_g_mean_mag=phot_g_mean_mag,
        policy=policy, individual=individual,
    )
    return TierDecision(**{**dec.__dict__, "counterfactual": True})


def verify_in_fixed_roster(rows, fixed_source_ids, *, release_source_ids=None, expect_full_runlist=False):
    """Seed-roster check: verify exact int64 unique source_id, strict bool roster flags, in_fixed == fixed_source_ids, and release roster without filtering."""
    seen, fixed_in_rows = set(), set()
    v21_count = v1_delta_count = 0
    for row in rows:
        sid = row.get("source_id")
        if not _is_int64_id(sid) or int(sid) in seen:
            raise ValueError(f"Invalid or duplicate source_id in tiers rows: {sid!r}")
        sid_i = int(sid)
        seen.add(sid_i)
        for flag in ("in_fixed", "in_v21", "in_v1_delta"):
            if type(row.get(flag)) is not bool:
                raise ValueError(f"Roster flag {flag} must be Python bool for source {sid_i}, got {row.get(flag)!r}")
        if not (row["in_fixed"] or row["in_v21"] or row["in_v1_delta"]):
            raise ValueError(f"Roster flags cannot all be False for source {sid_i}")
        if row["in_fixed"]:
            fixed_in_rows.add(sid_i)
        if row["in_v21"]:
            v21_count += 1
        if row["in_v1_delta"]:
            v1_delta_count += 1
    expected = set()
    for s in fixed_source_ids:
        if not _is_int64_id(s):
            raise ValueError(f"Invalid source_id in fixed_source_ids: {s!r}")
        expected.add(int(s))
    if fixed_in_rows != expected:
        raise ValueError(
            f"in_fixed roster mismatch: rows have {len(fixed_in_rows)}, expected {len(expected)} fixed source_ids"
        )
    if release_source_ids is not None:
        expected_release = set()
        for s in release_source_ids:
            if not _is_int64_id(s):
                raise ValueError(f"Invalid source_id in release_source_ids: {s!r}")
            expected_release.add(int(s))
        if not (expected <= expected_release):
            raise ValueError("fixed_source_ids must be a subset of release_source_ids")
        if seen != expected_release:
            raise ValueError(
                f"release roster mismatch: rows have {len(seen)}, expected {len(expected_release)} release source_ids"
            )
    if expect_full_runlist:
        actual_counts = {
            "unique": len(seen),
            "in_fixed": len(fixed_in_rows),
            "in_v21": v21_count,
            "in_v1_delta": v1_delta_count,
        }
        if actual_counts != cfg.RUNLIST_COHORT_COUNTS:
            raise ValueError(
                f"full runlist cohort counts {actual_counts} differ from expected {cfg.RUNLIST_COHORT_COUNTS}"
            )


def _check_regular_file(path, label):
    path = Path(path)
    try:
        st = path.lstat()
    except FileNotFoundError as exc:
        raise ValueError(f"Missing required file {label}: {path}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        raise ValueError(f"{label} must be a regular non-symlink file: {path}")
    return path


def _sha256_bytes(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _parse_sha256sums(path):
    entries = {}
    for line in _check_regular_file(path, "SHA256SUMS").read_text(encoding="utf-8").splitlines():
        if not line:
            continue
        parts = line.split("  ", 1)
        if len(parts) != 2 or not _HEX64.fullmatch(parts[0]) or not parts[1] or "/" in parts[1] or parts[1] in entries:
            raise ValueError(f"Malformed SHA256SUMS entry in {path}: {line!r}")
        entries[parts[1]] = parts[0]
    if not entries:
        raise ValueError(f"Empty SHA256SUMS manifest: {path}")
    return entries


def write_tiers(out_dir, rows, summary, *, fixed_source_ids, release_source_ids=None,
                expect_full_runlist=False, unprocessed_disclosure=None):
    """Atomically write tiers.parquet, summary.json, unprocessed_disclosure.json, and SHA256SUMS."""
    out = Path(out_dir)
    verify_in_fixed_roster(
        rows, fixed_source_ids,
        release_source_ids=release_source_ids, expect_full_runlist=expect_full_runlist,
    )
    ordered = [dict(r) for r in sorted(rows, key=lambda r: int(r["source_id"]))]
    for row in ordered:
        for col in ("candidate_class", "c_pre", "c_new"):
            validate_class(row[col])
        ss = row.get("sign_source")
        if ss is not None and ss not in ALLOWED_SIGN_SOURCES:
            raise ValueError(f"Invalid sign_source in tiers output: {ss!r}")
        if "test4_wide_status" not in row and "test4_wide_reason" not in row:
            row["test4_wide_status"] = cfg.NOT_TESTABLE
            row["test4_wide_reason"] = "Wide run-list Test 4 result was not supplied to write_tiers."
        t4w = row.get("test4_wide_status")
        t4w_reason = row.get("test4_wide_reason")
        if t4w is None:
            if not isinstance(t4w_reason, str) or not t4w_reason.strip():
                raise ValueError(f"Null test4_wide_status requires a nonblank test4_wide_reason for source {row['source_id']}")
        else:
            if t4w not in (cfg.PASSED, cfg.FAILED, cfg.NOT_TESTABLE):
                raise ValueError(f"Invalid test4_wide_status in tiers output: {t4w!r}")
            if not isinstance(t4w_reason, str) or not t4w_reason.strip():
                raise ValueError(f"test4_wide_status requires a nonblank test4_wide_reason for source {row['source_id']}")
        if "v21_dev_tile" not in row and "v21_dev_tile_reason" not in row:
            row["v21_dev_tile"], row["v21_dev_tile_reason"] = v21_dev_tile_flag(row["source_id"])
        if "has_out_of_window_dips" not in row and "has_out_of_window_dips_reason" not in row:
            row["has_out_of_window_dips"] = None
            row["has_out_of_window_dips_reason"] = "Event recurrence and out-of-window dip count were not supplied to write_tiers."
        for flag_col, reason_col in (
            ("v21_dev_tile", "v21_dev_tile_reason"),
            ("has_out_of_window_dips", "has_out_of_window_dips_reason"),
        ):
            flag_val = row.get(flag_col)
            reason_val = row.get(reason_col)
            if flag_val is not None and type(flag_val) is not bool:
                raise ValueError(f"{flag_col} must be Python bool or None for source {row['source_id']}, got {flag_val!r}")
            if flag_val is None:
                if not isinstance(reason_val, str) or not reason_val.strip():
                    raise ValueError(f"Null {flag_col} requires a nonblank {reason_col} for source {row['source_id']}")
            elif reason_val is not None:
                raise ValueError(f"Non-null {flag_col} must have null {reason_col} for source {row['source_id']}, got {reason_val!r}")
        for k, v in row.items():
            if type(v) is float and not math.isfinite(v):
                raise ValueError(f"Non-finite float in tiers column {k} for source {row['source_id']}")
    out.mkdir(parents=True, exist_ok=True)
    manifest_path = out / "SHA256SUMS"
    # atomic-publication: manifest_path
    with tempfile.TemporaryDirectory(dir=manifest_path.parent, prefix=".tiers-") as scratch:
        stage = Path(scratch)
        pq.write_table(pa.Table.from_pylist(ordered, schema=TIERS_SCHEMA), stage / "tiers.parquet", compression="zstd")
        (stage / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        disclosure = {} if unprocessed_disclosure is None else unprocessed_disclosure
        (stage / "unprocessed_disclosure.json").write_text(
            json.dumps(disclosure, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        paths = sorted(stage.iterdir())
        digests = {p.name: _sha256_bytes(p) for p in paths}
        sums_text = "\n".join(f"{digests[p.name]}  {p.name}" for p in paths) + "\n"
        (stage / "SHA256SUMS").write_text(sums_text, encoding="utf-8")
        sums_sha = hashlib.sha256(sums_text.encode("utf-8")).hexdigest()
        for p in paths:
            p.replace(out / p.name)
        (stage / "SHA256SUMS").replace(manifest_path)
    return {"tiers_parquet_sha256": digests["tiers.parquet"], "sha256sums_sha256": sums_sha}


def read_verified_classes(path, *, data_root=None, fixed_only=False, expected_tiers_sha256sums_sha256=None):
    """Sole permitted reader of tiers/tiers.parquet or tables/classes.parquet with SHA256SUMS hash-chain verification."""
    if type(fixed_only) is not bool:
        raise ValueError(f"fixed_only must be bool, got {fixed_only!r}")
    target = _check_regular_file(path, "classes parquet")
    sums_path = _check_regular_file(target.parent / "SHA256SUMS", "SHA256SUMS")
    entries = _parse_sha256sums(sums_path)
    if target.name not in entries:
        raise ValueError(f"{target.name} missing from {sums_path}")
    actual_target_sha = _sha256_bytes(target)
    if actual_target_sha != entries[target.name]:
        raise ValueError(f"SHA-256 mismatch for {target.name}")

    if target.name == "tiers.parquet":
        sums_sha = _sha256_bytes(sums_path)
        if expected_tiers_sha256sums_sha256 is not None and sums_sha != expected_tiers_sha256sums_sha256:
            raise ValueError("tiers/SHA256SUMS SHA-256 mismatch")
    elif target.name == "classes.parquet":
        summary_path = _check_regular_file(target.parent / "summary.json", "tables/summary.json")
        if "summary.json" not in entries or _sha256_bytes(summary_path) != entries["summary.json"]:
            raise ValueError("tables/summary.json missing or SHA-256 mismatch in tables/SHA256SUMS")
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        pin_sums = summary.get("tiers_sha256sums_sha256")
        pin_parquet = summary.get("tiers_parquet_sha256")
        if not (isinstance(pin_sums, str) and _HEX64.fullmatch(pin_sums) and isinstance(pin_parquet, str) and _HEX64.fullmatch(pin_parquet)):
            raise ValueError("tables/summary.json missing valid tiers hash-chain pins")
        if expected_tiers_sha256sums_sha256 is not None and pin_sums != expected_tiers_sha256sums_sha256:
            raise ValueError("tables/summary.json tiers_sha256sums_sha256 mismatch")
        tiers_dir = (Path(data_root) / "tiers") if data_root is not None else (target.parent.parent / "tiers")
        tiers_sums = _check_regular_file(tiers_dir / "SHA256SUMS", "tiers/SHA256SUMS")
        if _sha256_bytes(tiers_sums) != pin_sums:
            raise ValueError("tables/classes.parquet hash chain stale against tiers/SHA256SUMS")
        tiers_entries = _parse_sha256sums(tiers_sums)
        tiers_pq = _check_regular_file(tiers_dir / "tiers.parquet", "tiers/tiers.parquet")
        if tiers_entries.get("tiers.parquet") != pin_parquet or _sha256_bytes(tiers_pq) != pin_parquet:
            raise ValueError("tables/classes.parquet hash chain mismatch against tiers/tiers.parquet")
    else:
        raise ValueError(f"Unsupported class table filename: {target.name!r}")

    try:
        table = pq.read_table(target)
    except (pa.ArrowInvalid, OSError) as exc:
        raise ValueError(f"{target.name}: unreadable or corrupt Parquet file: {exc}") from exc
    schema = table.schema
    if "source_id" not in schema.names or schema.field("source_id").type != pa.int64():
        raise ValueError(f"{target.name}: missing or non-int64 source_id column")
    if "candidate_class" not in schema.names or schema.field("candidate_class").type != pa.string():
        raise ValueError(f"{target.name}: missing or non-string candidate_class column")
    if fixed_only and ("in_fixed" not in schema.names or schema.field("in_fixed").type != pa.bool_()):
        raise ValueError(f"{target.name}: missing or non-bool in_fixed column required for fixed_only=True")

    rows = table.to_pylist()
    seen, out = set(), []
    for row in rows:
        sid = row["source_id"]
        if not _is_int64_id(sid) or int(sid) in seen:
            raise ValueError(f"{target.name}: invalid or duplicate source_id {sid!r}")
        seen.add(int(sid))
        validate_class(row["candidate_class"])
        if "sign_source" in row and row["sign_source"] is not None and row["sign_source"] not in ALLOWED_SIGN_SOURCES:
            raise ValueError(f"{target.name}: forbidden or unknown sign_source {row['sign_source']!r}")
        if fixed_only:
            if type(row["in_fixed"]) is not bool:
                raise ValueError(f"{target.name}: null or non-bool in_fixed for source {sid}")
            if not row["in_fixed"]:
                continue
        out.append(row)
    return out


def column_document():
    return [
        "## `D/tiers/tiers.parquet`", "",
        "Authoritative source-grain release classification table.", "",
        "| Column | Type | Unit | Meaning |", "| --- | --- | --- | --- |",
        *(f"| `{name}` | `{dtype}` (nullable) | {unit} | {desc} |" for name, (dtype, unit, desc) in TIERS_COLUMNS.items()),
        "",
    ]


# --- CLI block (python -m cat1.tiers; p10step owns only this CLI block) ---

# Rule 28: Rehearsal slice size from owner working rule 24 (5) (AGENTS.md:
# "rehearse the one-command rebuild early on about 100 sources"); process cap, not a science threshold.
REHEARSAL_COUNT = 100
# Rule 28: Rehearsal RNG seed (PROPOSED, docs/design/TIER_RUNLIST_DESIGN.md s8;
# no external literature source found, checked 2026-12-09 against PREREGISTRATION.md and CALIBRATION_PLAN.md;
# follows YYYYMMDD repo convention matching cfg.REVIEW_SEED = 20261205; rehearsal-only, never enters release tables).
REHEARSAL_SEED = 20261207
# technical: Parquet streaming batch size for CLI grouping; matches PyArrow default and cannot change results.
_CLI_BATCH_ROWS = 65_536
# Rule 28 (2026-12-09): Owner C90-C92 (research/owner_answer_20261209_goal_all_46k_calibrate_what_needed.txt
# and _calibrate_all_we_can.txt; chosen after seeing DR4 data):
# release v1.0.0 evaluates all 46,337 distinct run-list sources (cat1/dza_runlist.py RUNLIST_COUNTS[0]).
RELEASE_RUNLIST_COUNT = 46_337
# Rule 28 (2026-12-09): Fixed candidate roster size from cfg.CANDIDATE_COUNT (cat1/config.py:160,
# matching cat1/dza_runlist.py RUNLIST_COUNTS[1]).
RELEASE_FIXED_COUNT = cfg.CANDIDATE_COUNT


def draw_rehearsal_100(runlist_path, out_path, *, manifest_path=None, seed=REHEARSAL_SEED, count=REHEARSAL_COUNT):
    """Draw a deterministic stratified (fixed + non-fixed) target Parquet from a run-list Parquet."""
    import random

    if type(seed) is not int or type(count) is not int or count < 2:
        raise ValueError(f"seed must be int and count must be int >= 2, got seed={seed!r}, count={count!r}")
    src = _check_regular_file(runlist_path, "runlist parquet")
    out = Path(out_path)
    if out.exists() or out.is_symlink():
        raise ValueError(f"Refusing to overwrite existing rehearsal targets file (create-only): {out}")
    if manifest_path is not None and (Path(manifest_path).exists() or Path(manifest_path).is_symlink()):
        raise ValueError(f"Refusing to overwrite existing rehearsal manifest (create-only): {manifest_path}")
    schema = pq.read_schema(src)
    for col, expected_type in (("source_id", pa.int64()), ("in_fixed", pa.bool_())):
        if col not in schema.names or schema.field(col).type != expected_type:
            raise ValueError(f"runlist parquet requires {col} ({expected_type}): {src}")
    by_sid = {}
    with pq.ParquetFile(src) as pf:
        for batch in pf.iter_batches(batch_size=_CLI_BATCH_ROWS, columns=["source_id", "in_fixed"]):
            for sid, in_fixed in zip(batch.column(0).to_pylist(), batch.column(1).to_pylist(), strict=True):
                if not _is_int64_id(sid) or type(in_fixed) is not bool:
                    raise ValueError(f"Invalid source_id or in_fixed in runlist: ({sid!r}, {in_fixed!r})")
                sid_i = int(sid)
                if sid_i in by_sid and by_sid[sid_i] != in_fixed:
                    raise ValueError(f"Conflicting in_fixed flag for duplicate runlist source {sid_i}")
                by_sid[sid_i] = in_fixed
    fixed_ids = sorted(sid for sid, flag in by_sid.items() if flag)
    non_fixed_ids = sorted(sid for sid, flag in by_sid.items() if not flag)
    total = len(by_sid)
    if not fixed_ids or not non_fixed_ids or total < count:
        raise ValueError(f"Rehearsal draw requires both fixed and non-fixed sources and total >= {count}")
    n_fixed = max(1, min(len(fixed_ids), count - 1, round(count * len(fixed_ids) / total)))
    n_non_fixed = min(len(non_fixed_ids), count - n_fixed)
    n_fixed = count - n_non_fixed
    rng = random.Random(seed)
    selected = sorted(rng.sample(fixed_ids, n_fixed) + rng.sample(non_fixed_ids, n_non_fixed))
    out.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: out
    with tempfile.TemporaryDirectory(dir=out.parent, prefix=".rehearsal-") as scratch:
        staged = Path(scratch) / out.name
        pq.write_table(pa.table({"source_id": pa.array(selected, type=pa.int64())}), staged, compression="zstd")
        targets_sha = _sha256_bytes(staged)
        if out.exists() or out.is_symlink():
            raise ValueError(f"Refusing to overwrite existing rehearsal targets file: {out}")
        staged.replace(out)
    manifest = dict(stage="rehearsal_100_draw", denominator=total, source_file=str(src),
                    runlist_sha256=_sha256_bytes(src), targets_file=str(out), targets_sha256=targets_sha,
                    seed=seed, count=count, n_fixed=n_fixed, n_non_fixed=n_non_fixed, rehearsal_only=True)
    if manifest_path is not None:
        mp = Path(manifest_path)
        mp.parent.mkdir(parents=True, exist_ok=True)
        with mp.open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest


def _cli_read_outcome(result, reason, *, allowed=RESULTS, label="outcome"):
    """Fail-closed outcome normalizer matching artefact_tests.read_outcome semantics."""
    has_reason = isinstance(reason, str) and bool(reason.strip())
    if result == cfg.FAILED:
        return cfg.FAILED, reason if has_reason else f"Missing reason for FAILED {label}."
    if result in allowed and has_reason:
        return result, reason
    if result in allowed:
        return cfg.NOT_TESTABLE, f"Missing reason for {label} ({result})."
    return cfg.NOT_TESTABLE, f"Missing or invalid {label}: {result!r}."


def _cli_read_bulk_lightcurves(data, expected_sids):
    """Stream events/lightcurve.parquet and events/marked.parquet verifying bulk-only origins."""
    lc_path = _check_regular_file(Path(data) / "events/lightcurve.parquet", "events/lightcurve.parquet")
    mk_path = _check_regular_file(Path(data) / "events/marked.parquet", "events/marked.parquet")
    lc_schema, mk_schema = pq.read_schema(lc_path), pq.read_schema(mk_path)
    for label, sch in (("events/lightcurve.parquet", lc_schema), ("events/marked.parquet", mk_schema)):
        if "origin" not in sch.names or "source_id" not in sch.names:
            raise ValueError(f"{label} missing required origin or source_id column")
    with pq.ParquetFile(mk_path) as pf:
        for batch in pf.iter_batches(batch_size=_CLI_BATCH_ROWS, columns=["source_id", "origin"]):
            for sid, origin in zip(batch.column(0).to_pylist(), batch.column(1).to_pylist(), strict=True):
                if origin not in calibration_receipt.BULK_LIGHTCURVE_ORIGINS:
                    raise ValueError(f"Non-bulk transit origin {origin!r} in events/marked.parquet for source {sid}")
    req_lc = [
        "source_id", "transit_id", "origin", "marked", "valid", "g_time", "g_flux", "g_flux_error",
        "g_mag", "in_window", "test4_mask_result", "test4_mask_reason",
    ]
    if missing := [c for c in req_lc if c not in lc_schema.names]:
        raise ValueError(f"events/lightcurve.parquet missing required columns: {missing}")
    by_sid = {sid: [] for sid in expected_sids}
    with pq.ParquetFile(lc_path) as pf:
        for batch in pf.iter_batches(batch_size=_CLI_BATCH_ROWS, columns=req_lc):
            for row in batch.to_pylist():
                sid, origin = row["source_id"], row["origin"]
                if origin not in calibration_receipt.BULK_LIGHTCURVE_ORIGINS:
                    raise ValueError(f"Non-bulk transit origin {origin!r} in events/lightcurve.parquet for source {sid}")
                if sid not in by_sid:
                    raise ValueError(f"Foreign source_id {sid} in events/lightcurve.parquet")
                mask_res, _ = _cli_read_outcome(
                    row["test4_mask_result"], row["test4_mask_reason"],
                    allowed=calibration_receipt.RESULTS, label="test4_mask_result",
                )
                by_sid[sid].append(dict(
                    source_id=int(sid), transit_id=int(row["transit_id"]), marked=row["marked"], valid=row["valid"],
                    g_time=row["g_time"], g_flux=row["g_flux"], g_flux_error=row["g_flux_error"], g_mag=row["g_mag"],
                    in_window=row["in_window"], test4_mask_result=mask_res,
                ))
    return by_sid


def _cli_read_scan_outcomes(data, expected_sids):
    scans_path = _check_regular_file(Path(data) / "tests/scans.parquet", "tests/scans.parquet")
    scan_names = ("neighbour", "moving_object", "time_cluster", "af_coherence")
    req = ["source_id", "scan_index", *(f"{n}_{s}" for n in scan_names for s in ("result", "reason"))]
    if missing := [c for c in req if c not in pq.read_schema(scans_path).names]:
        raise ValueError(f"tests/scans.parquet missing required columns: {missing}")
    by_sid = {sid: [] for sid in expected_sids}
    with pq.ParquetFile(scans_path) as pf:
        for batch in pf.iter_batches(batch_size=_CLI_BATCH_ROWS, columns=req):
            for row in batch.to_pylist():
                sid = row["source_id"]
                if sid not in by_sid:
                    raise ValueError(f"Foreign source_id {sid} in tests/scans.parquet")
                norm = {
                    n: _cli_read_outcome(row[f"{n}_result"], row[f"{n}_reason"],
                                         allowed=RESULTS, label=f"{n}_result")
                    for n in scan_names
                }
                by_sid[sid].append(dict(
                    source_id=int(sid), scan_index=int(row["scan_index"]),
                    neighbour_result=norm["neighbour"][0], moving_object_result=norm["moving_object"][0],
                    time_cluster_result=norm["time_cluster"][0], af_coherence_result=norm["af_coherence"][0],
                    neighbour_reason=norm["neighbour"][1],
                ))
    return by_sid


def _cli_candidate_sign_inputs(row):
    if all(k in row for k in ("detector_sign", "detector_sign_source", "legacy_note_sign", "has_review_packet")):
        resolved = row["detector_sign"] is not None or row.get("event_id") is not None or row.get("event_sign") is not None
        return RawSignInputs(detector_sign=row["detector_sign"], detector_sign_source=row["detector_sign_source"],
                             legacy_note_sign=row["legacy_note_sign"], old_table=row.get("old_table"),
                             has_review_packet=bool(row["has_review_packet"]), event_resolved=resolved)
    sign, src = row.get("event_sign"), row.get("sign_source")
    if sign is None:
        return RawSignInputs(old_table=row.get("old_table"), event_resolved=False)
    if src in DETECTOR_SIGN_SOURCES:
        return RawSignInputs(detector_sign=sign, detector_sign_source=src, old_table=row.get("old_table"), event_resolved=True)
    if src == "legacy_note_fallback":
        return RawSignInputs(legacy_note_sign=sign, old_table=row.get("old_table"), event_resolved=True)
    if src == "old_table_01_default":
        return RawSignInputs(old_table="01", has_review_packet=False, event_resolved=True)
    return RawSignInputs(detector_sign=sign, detector_sign_source="all57k_detector", old_table=row.get("old_table"), event_resolved=True)


def _cli_cal_status(cal, mag, test4_result, admitted):
    if test4_result == cfg.NOT_CALIBRATED:
        return cfg.NOT_CALIBRATED
    if admitted is not None:
        out = scope.bin_coverage_outcome(4, mag, admitted.calibrated_bins["K4"], covered_max_g=admitted.covered_max_g["K4"], g_edges=admitted.g_edges)
        return cfg.PASSED if out is None else cfg.NOT_CALIBRATED
    if cal.g_coverage is None or cal.g_coverage.get("K4") is None:
        return cfg.NOT_CALIBRATED
    return cfg.NOT_CALIBRATED if (scope.design_range_outcome(mag, g_edges=cal.g_edges) is not None or mag > cal.g_coverage["K4"]) else cfg.PASSED


def _resolve_cli_run_class(root, run_class=None):
    import os
    from tools import run_class as rc_mod

    sources = []
    if run_class is not None:
        sources.append(("arg", rc_mod.validate_run_class(run_class)))
    env_rc = os.environ.get("RUN_CLASS")
    if env_rc:
        sources.append(("RUN_CLASS", rc_mod.validate_run_class(env_rc)))
    man_path = Path(root) / rc_mod.RUN_MANIFEST_NAME
    if man_path.exists() or man_path.is_symlink():
        if run_class == rc_mod.RUN_CLASS_RELEASE or env_rc == rc_mod.RUN_CLASS_RELEASE:
            manifest = rc_mod.require_release_manifest(root)
        else:
            manifest = rc_mod.require_run_manifest(root)
        mapped = (rc_mod.RUN_CLASS_RELEASE if manifest["run_class"] == rc_mod.MANIFEST_RUN_CLASS_RELEASE
                  else rc_mod.RUN_CLASS_PROBE)
        sources.append((rc_mod.RUN_MANIFEST_NAME, mapped))
    distinct = {val for _, val in sources}
    if len(distinct) > 1:
        raise ValueError(f"Conflicting run class across inputs: {sources}")
    return next(iter(distinct), None)


def build_tiers_from_data(data, out_dir=None, *, approval_path=None, per_bin_path=None, require_admitted=False,
                          rehearsal_100=False, rehearsal_seed=None, run_class=None, run_list_sha256=None):
    """Read verified candidate/event/test/calibration products, classify every source, and write tiers/ create-only."""
    from collections import Counter

    root = Path(data)
    out = root / "tiers" if out_dir is None else Path(out_dir)
    if out.exists() or out.is_symlink():
        raise ValueError(f"Refusing to overwrite existing tiers output directory (create-only): {out}")
    eff_run_class = _resolve_cli_run_class(root, run_class)
    if eff_run_class == "RELEASE":
        if rehearsal_100:
            raise ValueError("--rehearsal-100 is forbidden for RELEASE tiering")
        require_admitted = True
    if require_admitted and (approval_path is None or per_bin_path is None):
        raise ValueError("Admitted per-bin calibration requires both --approval and --per-bin")
    if rehearsal_100 and rehearsal_seed is None:
        rehearsal_seed = REHEARSAL_SEED

    cand_path = _check_regular_file(root / "candidates/candidates.parquet", "candidates/candidates.parquet")
    cand_rows = pq.read_table(cand_path).to_pylist()
    if not cand_rows:
        raise ValueError("candidates/candidates.parquet is empty")
    cand_cols = set(pq.read_schema(cand_path).names)
    cands_by_sid, fixed_sids = {}, []
    for row in cand_rows:
        sid = row.get("source_id")
        if not _is_int64_id(sid) or int(sid) in cands_by_sid:
            raise ValueError(f"Invalid or duplicate source_id in candidates/candidates.parquet: {sid!r}")
        sid_i = int(sid)
        if "in_fixed" in cand_cols:
            if type(row["in_fixed"]) is not bool:
                raise ValueError(f"Null or non-bool in_fixed in candidates/candidates.parquet for source {sid_i}")
            in_fixed = row["in_fixed"]
        elif row.get("old_table") in VALID_OLD_TABLES:
            in_fixed = True
        else:
            raise ValueError(f"candidates/candidates.parquet lacks in_fixed and has non-fixed old_table for source {sid_i}")
        for flag in ("in_v21", "in_v1_delta"):
            if flag in cand_cols and type(row[flag]) is not bool:
                raise ValueError(f"Null or non-bool {flag} in candidates/candidates.parquet for source {sid_i}")
        cands_by_sid[sid_i] = {**row, "_in_fixed": in_fixed}
        if in_fixed:
            fixed_sids.append(sid_i)
    ordered_sids = sorted(cands_by_sid)

    cand_summary_sha = None
    cand_sum_path = root / "candidates/summary.json"
    if cand_sum_path.is_file() and not cand_sum_path.is_symlink():
        cand_sum = json.loads(cand_sum_path.read_bytes().decode("utf-8"))
        if isinstance(cand_sum, dict) and cand_sum.get("run_list_sha256") is not None:
            cand_summary_sha = cand_sum["run_list_sha256"]
            if not isinstance(cand_summary_sha, str) or _HEX64.fullmatch(cand_summary_sha) is None:
                raise ValueError(f"Invalid run_list_sha256 in candidates/summary.json: {cand_summary_sha!r}")
    if run_list_sha256 is not None and (not isinstance(run_list_sha256, str) or _HEX64.fullmatch(run_list_sha256) is None):
        raise ValueError(f"Invalid --run-list-sha256: {run_list_sha256!r}")
    if run_list_sha256 is not None and cand_summary_sha is not None and run_list_sha256 != cand_summary_sha:
        raise ValueError("Conflicting run_list_sha256 between CLI and candidates/summary.json")
    eff_run_list_sha = run_list_sha256 or cand_summary_sha

    if eff_run_class == "RELEASE":
        if len(cands_by_sid) != RELEASE_RUNLIST_COUNT or len(fixed_sids) != RELEASE_FIXED_COUNT:
            raise ValueError(
                f"RELEASE tiering requires {RELEASE_RUNLIST_COUNT} run-list sources and {RELEASE_FIXED_COUNT} "
                f"fixed candidates, got total={len(cands_by_sid)}, in_fixed={len(fixed_sids)}"
            )
        if eff_run_list_sha is None:
            raise ValueError("RELEASE tiering requires run_list_sha256 (--run-list-sha256 or candidates/summary.json)")

    cal, cal_sha = calibration_receipt.read_calibration(root)
    calibration_receipt.require_class_calibration(cal, cal_sha)
    calibration_receipt.check_test_calibration(root, cal_sha, cal)
    admitted = None
    if approval_path is not None or per_bin_path is not None or require_admitted:
        if approval_path is None or per_bin_path is None:
            raise ValueError("Admitted per-bin calibration requires both --approval and --per-bin")
        approval_obj = json.loads(_check_regular_file(approval_path, "calibration approval").read_bytes().decode("utf-8"))
        per_bin_bytes = _check_regular_file(per_bin_path, "per-bin receipt").read_bytes()
        admitted = admit_calibration_receipt(data=root, per_bin=per_bin_bytes, detached_approval=approval_obj)
        _require_admitted_receipt(admitted)
    k1_state = admitted.k1_state if admitted is not None else (
        "pending" if cal.dpac_reproduced is None else ("enabled" if cal.dpac_reproduced else "dropped"))

    tests_path = _check_regular_file(root / "tests/tests.parquet", "tests/tests.parquet")
    if missing_t := [c for c in ("pre_f5_result", "pre_f5_reason") if c not in pq.read_schema(tests_path).names]:
        raise ValueError(f"tests/tests.parquet missing required columns: {missing_t}")
    tests_by_key, _ = calibration_receipt.artefact_rows(root, ordered_sids, require_receipt=True)
    tests_by_sid = {sid: {} for sid in ordered_sids}
    for (sid, num), row in tests_by_key.items():
        tests_by_sid[sid][num] = row

    ev_src_by_sid = {}
    for row in pq.read_table(_check_regular_file(root / "events/sources.parquet", "events/sources.parquet")).to_pylist():
        sid = row.get("source_id")
        if not _is_int64_id(sid) or int(sid) in ev_src_by_sid:
            raise ValueError(f"Invalid or duplicate source_id in events/sources.parquet: {sid!r}")
        ev_src_by_sid[int(sid)] = row
    if set(ev_src_by_sid) != set(ordered_sids):
        raise ValueError("events/sources.parquet source_id set does not match candidates/candidates.parquet")

    lc_by_sid = _cli_read_bulk_lightcurves(root, ordered_sids)
    scans_by_sid = _cli_read_scan_outcomes(root, ordered_sids)
    mags = {}
    esa_src_path = calibration_receipt.checked_regular_file(root, "esa/source.parquet", "esa/source.parquet")
    if esa_src_path is not None:
        with pq.ParquetFile(esa_src_path) as pf:
            if {"source_id", "phot_g_mean_mag"} <= set(pf.schema_arrow.names):
                for batch in pf.iter_batches(batch_size=_CLI_BATCH_ROWS, columns=["source_id", "phot_g_mean_mag"]):
                    for sid, mag in zip(batch.column(0).to_pylist(), batch.column(1).to_pylist(), strict=True):
                        if sid is not None:
                            mags[int(sid)] = mag

    tier_rows = []
    marginal_removed = Counter(dict.fromkeys(("F1_clean_scans", "F2_clean_separator", "F3_episode_5sigma", "F4_sign_rule", "D12_pooled_failure", "other"), 0))
    sequential_removed = Counter(dict.fromkeys(("F4_sign_rule", "F1_clean_scans", "F2_clean_separator", "F3_episode_5sigma", "D12_pooled_failure", "other"), 0))
    pre_ta_complete = pre_ta_partial = post_ta_complete = post_ta_partial = clamped_count = d12_count = 0

    for sid in ordered_sids:
        cand, ev_src, t_map = cands_by_sid[sid], ev_src_by_sid[sid], tests_by_sid[sid]
        n_scans = int(ev_src["n_distinct_scans"])
        mag = _finite_real(mags.get(sid), "phot_g_mean_mag")
        raw_sign = _cli_candidate_sign_inputs(cand)
        initial_sr = resolve_event_sign(raw_sign)
        ep_ev = None
        if n_scans >= 2:
            raw_unc = ev_src.get("uncertain_mark_candidates")
            uncertain = ([dict(transit_id=None, veto="veto:provenance_unverified", selection_basis=ev_src.get("mark_basis"),
                               defect="null_uncertain_mark_candidates", reason="Null uncertain_mark_candidates in events/sources.parquet.")]
                         if raw_unc is None else [{k: v for k, v in it.items() if k in tier_evidence.UNCERTAIN_MARK_KEYS} for it in raw_unc])
            ep_ev = tier_evidence.evaluate_episode_evidence(dict(
                source_id=sid, transits=lc_by_sid[sid], scan_outcomes=scans_by_sid[sid], mark_basis=ev_src.get("mark_basis"),
                provenance_verified=True, phot_g_mean_mag=mag, event_sign=initial_sr.event_sign,
                calibration_status=_cli_cal_status(cal, mag, t_map[4]["result"], admitted),
                verified_source_failed=any(t_map[i]["result"] == cfg.FAILED for i in cfg.TIER_A_TESTS),
                uncertain_mark_candidates=uncertain,
            ))
        sr = resolve_event_sign(raw_sign, clean_g_event_depth=ep_ev.clean_g_event_depth if ep_ev is not None else None)
        pre_tests = {}
        for i in cfg.TIER_A_TESTS:
            rt = t_map[i]
            can_nc = scope.allows_not_calibrated(i, cal)
            allowed = RESULTS if can_nc else calibration_receipt.RESULTS
            if rt["pre_f5_result"] == cfg.NOT_CALIBRATED and cfg.NOT_CALIBRATED not in allowed:
                raise ValueError(f"Illegal NOT_CALIBRATED pre_f5_result for test {i} on source {sid}.")
            pr, pr_rsn = _cli_read_outcome(
                rt["pre_f5_result"], rt["pre_f5_reason"], allowed=allowed, label=f"pre_f5_result[{i}]",
            )
            pre_tests[i] = {"result": cfg.NOT_TESTABLE if (i == 1 and pr == cfg.NOT_CALIBRATED) else pr,
                            "reason": pr_rsn}
        pre_inputs = PreAmendmentInputs(sr.head_event_sign, n_scans, ev_src.get("g_event_depth"), ev_src.get("recurrence"), pre_tests)
        dec = (classify_with_receipt(sr, n_scans, t_map, g_event_depth=ev_src.get("g_event_depth"), recurrence=ev_src.get("recurrence"),
                                     episode_evidence=ep_ev, pre_inputs=pre_inputs, receipt=admitted, phot_g_mean_mag=mag)
               if admitted is not None else
               classify(sr, n_scans, t_map, g_event_depth=ev_src.get("g_event_depth"), recurrence=ev_src.get("recurrence"),
                        episode_evidence=ep_ev, pre_inputs=pre_inputs, k1_state=k1_state))
        pre_ta_complete += dec.c_pre == "TIER_A_COMPLETE"
        pre_ta_partial += dec.c_pre == "TIER_A_PARTIAL"
        post_ta_complete += dec.candidate_class == "TIER_A_COMPLETE"
        post_ta_partial += dec.candidate_class == "TIER_A_PARTIAL"
        clamped_count += dec.ceiling_clamped
        d12_count += dec.blocked_by_d12_interim
        if dec.c_pre in cfg.TIER_A_CLASSES and dec.candidate_class not in cfg.TIER_A_CLASSES:
            hits = [
                ("F4_sign_rule", sr.event_sign != "dip" or sr.measured_sign != "dip" or sr.tier_a_sign_disagreement),
                ("F1_clean_scans", ep_ev is not None and ep_ev.n_clean_scans < 2),
                ("F2_clean_separator", ep_ev is not None and (ep_ev.n_clean_episodes < 2 or ep_ev.clean_recurrence != cfg.TIER_A_RECURRENCE)),
                ("F3_episode_5sigma", ep_ev is not None and (ep_ev.min_episode_significance is None or not math.isfinite(ep_ev.min_episode_significance)
                                                             or tier_evidence._below_f3_floor((ep_ev.min_episode_significance,)))),
                ("D12_pooled_failure", dec.blocked_by_d12_interim),
            ]
            for name, cond in hits:
                if cond:
                    marginal_removed[name] += 1
            if not any(cond for _, cond in hits):
                marginal_removed["other"] += 1
            sequential_removed[next((name for name, cond in hits if cond), "other")] += 1
        in_fixed, event_id = cand["_in_fixed"], cand.get("event_id")
        link_src = cand.get("event_link_source") or (("reviewed_fixed_link" if in_fixed else "non_fixed_evidence_selection") if event_id is not None else None)
        tier_rows.append(populate_tier_descriptive_columns(dict(
            source_id=sid, in_fixed=in_fixed, in_v21=bool(cand["in_v21"]) if "in_v21" in cand_cols else False,
            in_v1_delta=bool(cand["in_v1_delta"]) if "in_v1_delta" in cand_cols else False,
            event_id=event_id, event_link_source=link_src, candidate_class=dec.candidate_class, class_reason=dec.class_reason,
            c_pre=dec.c_pre, c_new=dec.c_new, ceiling_clamped=dec.ceiling_clamped, ceiling_reason=dec.ceiling_reason,
            blocked_by_d12_interim=dec.blocked_by_d12_interim, event_sign=sr.event_sign, sign_source=sr.sign_source,
            detector_sign=sr.detector_sign, detector_sign_source=sr.detector_sign_source, legacy_note_sign=sr.legacy_note_sign,
            measured_sign=sr.measured_sign, claim_sign_disagreement=sr.claim_sign_disagreement,
            tier_a_sign_disagreement=sr.tier_a_sign_disagreement, sign_disagreement_reason=sr.sign_disagreement_reason,
            evidence_status=ep_ev.status if ep_ev is not None else None,
            evidence_reasons="; ".join(ep_ev.reasons) if ep_ev is not None and ep_ev.reasons else None,
            n_distinct_scans=n_scans, n_clean_scans=ep_ev.n_clean_scans if ep_ev is not None else None,
            n_clean_episodes=ep_ev.n_clean_episodes if ep_ev is not None else None,
            clean_recurrence=ep_ev.clean_recurrence if ep_ev is not None else None,
            clean_g_event_depth=ep_ev.clean_g_event_depth if ep_ev is not None else None,
            min_episode_significance=ep_ev.min_episode_significance if ep_ev is not None else None,
        ), event_source=ev_src, test4_row=t_map.get(4)))

    total, n_fixed = len(tier_rows), len(fixed_sids)
    stage_label = "rehearsal_100/tiers" if rehearsal_100 else "tiers"
    def _class_block(stage_name, subset_rows):
        counts = dict.fromkeys(cfg.CLASSES, 0)
        for r in subset_rows:
            counts[r["candidate_class"]] += 1
        return dict(stage=stage_name, denominator=len(subset_rows), source_file="tiers/tiers.parquet", counts=counts)
    summary = dict(
        stage=stage_label, denominator=total, source_file="tiers/tiers.parquet",
        n_sources=total, n_fixed=n_fixed, n_non_fixed=total - n_fixed,
        run_class=eff_run_class, run_list_sha256=eff_run_list_sha,
        calibration_sha256=cal_sha, admitted_receipt_sha256=admitted.receipt_sha256 if admitted is not None else None,
        receipt_less_probe=(admitted is None),
        rehearsal_only=bool(rehearsal_100), rehearsal_seed=rehearsal_seed,
        class_counts=_class_block(stage_label, tier_rows),
        class_counts_fixed=_class_block(f"{stage_label} (in_fixed)", [r for r in tier_rows if r["in_fixed"]]),
        class_counts_non_fixed=_class_block(f"{stage_label} (non_fixed)", [r for r in tier_rows if not r["in_fixed"]]),
        per_rule_counts=dict(
            stage=f"{stage_label} (amendment F1-F4 / D12)", denominator=total,
            pre_amendment_tier_a_denominator=pre_ta_complete + pre_ta_partial, source_file="tiers/tiers.parquet",
            pre_amendment_tier_a_complete=pre_ta_complete, pre_amendment_tier_a_partial=pre_ta_partial,
            pre_amendment_tier_a_total=pre_ta_complete + pre_ta_partial,
            post_amendment_tier_a_complete=post_ta_complete, post_amendment_tier_a_partial=post_ta_partial,
            post_amendment_tier_a_total=post_ta_complete + post_ta_partial,
            ceiling_clamped_count=clamped_count, blocked_by_d12_interim_count=d12_count,
            removed_from_tier_a_by_rule=dict(marginal_removed),
            sequential_removals_from_tier_a=dict(sequential_removed),
        ),
    )
    disclosure = dict(stage="unprocessed_non_detector_sources", denominator=total,
                      source_file="tiers/tiers.parquet", policy="not processed: no detector hit")
    return summary | write_tiers(out, tier_rows, summary, fixed_source_ids=fixed_sids, unprocessed_disclosure=disclosure)


def main(argv=None):
    import argparse
    import sys
    import traceback

    argv = list(sys.argv[1:] if argv is None else argv)
    try:
        if argv and argv[0] == "draw-rehearsal":
            p = argparse.ArgumentParser(prog="python -m cat1.tiers draw-rehearsal")
            p.add_argument("--runlist", type=Path, required=True)
            p.add_argument("--out", type=Path, required=True)
            p.add_argument("--manifest", type=Path, default=None)
            p.add_argument("--seed", type=int, default=REHEARSAL_SEED)
            p.add_argument("--count", type=int, default=REHEARSAL_COUNT)
            a = p.parse_args(argv[1:])
            from tools.backup_manifest import refuse_upload_root
            refuse_upload_root(a.out)
            print(json.dumps(draw_rehearsal_100(a.runlist, a.out, manifest_path=a.manifest, seed=a.seed, count=a.count), sort_keys=True))
            return 0
        p = argparse.ArgumentParser(prog="python -m cat1.tiers", description=__doc__)
        p.add_argument("--data", type=Path, required=True)
        p.add_argument("--out", type=Path, default=None)
        p.add_argument("--approval", type=Path, default=None)
        p.add_argument("--per-bin", type=Path, default=None)
        p.add_argument("--require-admitted-receipt", action="store_true")
        p.add_argument("--run-class", choices=("PROBE", "RELEASE"), default=None)
        p.add_argument("--run-list-sha256", default=None)
        p.add_argument("--rehearsal-100", action="store_true")
        p.add_argument("--seed", type=int, default=None)
        a = p.parse_args(argv)
        from tools.backup_manifest import refuse_upload_root
        refuse_upload_root(a.out)
        print(json.dumps(build_tiers_from_data(a.data, a.out, approval_path=a.approval, per_bin_path=a.per_bin,
                                               require_admitted=a.require_admitted_receipt,
                                               rehearsal_100=a.rehearsal_100, rehearsal_seed=a.seed,
                                               run_class=a.run_class, run_list_sha256=a.run_list_sha256), sort_keys=True))
        return 0
    except (OSError, ValueError, KeyError, TypeError, pa.ArrowException) as exc:
        print(f"tiers: {exc}", file=sys.stderr)
        return 2
    except Exception:
        traceback.print_exc()
        return 3
