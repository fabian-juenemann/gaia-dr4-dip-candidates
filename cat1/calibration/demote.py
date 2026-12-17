"""Central S1 demote-only clamp with strict total orders over all nine output families.

Rule 28 provenance: Amendment A-2026-12-07-F (demote-only) and binding owner decision
D12 = (a), owner 2026-12-08 (research/owner_answer_20261208_page_a.txt: pooled result
never grants a pass; pooled failure still demotes). Changed after seeing DR4 data to
align with Thompson et al. 2018 Sect. 4, Christiansen et al. 2016 Sect. 1, Riello 2021 Sect. 4.6.
Missing or unverified pre_f5 clamps to min(per_bin, U_family) with an explicit reason so missing
evidence never invents a definite verdict (docs/CALIBRATION_PLAN.md:103,294,459;
docs/PREREGISTRATION.md:391,532,706).
"""

from types import MappingProxyType
from typing import NamedTuple

from cat1 import config


class _MissingType:
    __slots__ = ()
    def __repr__(self): return "MISSING"


MISSING = _MissingType()

REASON_PRE_F5_MISSING = "pre_f5 missing"
REASON_PRE_F5_UNVERIFIED = "pre_f5 unverified"
REASON_PRE_F5_NULL = "pre_f5 null"


class DemoteResult(NamedTuple):
    value: str | None
    reason: str | None


TIER_ORDER = ("NOT_A_DIP", "UNCLASSIFIED", "SINGLE_EVENT_UNCONFIRMED", "TIER_B", "TIER_A_PARTIAL", "TIER_A_COMPLETE")
TEST_STATUS_ORDER = (config.FAILED, config.NOT_CALIBRATED, config.NOT_TESTABLE, config.PASSED)
KA_OUTCOME_ORDER = (
    config.NOT_CALIBRATED, "BLENDED", "NO_MATCH", config.NOT_TESTABLE,
    "INSUFFICIENT_DATA", "INSUFFICIENT_SENSITIVITY", "NOT_COVERED", "NO_COVERAGE", "MATCH",
)
KA_SURVEY_ORDER = (
    config.NOT_CALIBRATED, "BLENDED", "NO_DIP_DETECTED", config.NOT_TESTABLE,
    "INSUFFICIENT_DATA", "INSUFFICIENT_SENSITIVITY", "NO_COVERAGE", "DIPS_DETECTED",
)
EB_EXPLANATION_ORDER = (
    "KNOWN_EXPLAINED", config.NOT_CALIBRATED, "PHASE_CONSISTENT",
    "NOT_DECIDABLE", "NOT_APPLICABLE", "KNOWN_NOT_EXPLAINED",
)
NOVELTY_CLASS_ORDER = ("KNOWN_EXPLAINED", "KNOWN_OTHER_VARIABLE", None, "NO_RECORD_FOUND", "KNOWN_NOT_EXPLAINED")
DEPTH_CHECK_ORDER = ("CONSISTENT", config.NOT_CALIBRATED, "NOT_CHECKED", "NOT_DECIDABLE", None, "EXCESS")
# Rule 28: SIGN_DISAGREEMENT (PROPOSED OPEN-5 Option A default, owner decision pending;
# docs/design/TIER_DISPOSITION_DESIGN.md s2.5, s4.1, s6.1) and UNMEASURED_EVENT_SIGN
# (s2.5 below-Tier-A old_table_01_default without detector sign) sit between NOT_A_DIP
# and NO_MARKED_SCAN in the demote-only shortlist total order.
SHORTLIST_ORDER = (
    "NOT_A_DIP", "SIGN_DISAGREEMENT", "UNKNOWN_EVENT_SIGN", "UNMEASURED_EVENT_SIGN", "NO_MARKED_SCAN",
    "DR4_INCOMPLETE", "DR4_VARIABILITY_CLASS_PRESENT", "DR4_EXPLANATION_PRESENT", "DR4_EXPLANATION_UNRESOLVED",
    "SELECTED",
)
REVIEW_KIT_ORDER = ("EXCLUDED", "UNRESOLVED", "SELECTED")

ORDERS = MappingProxyType({
    "tier": TIER_ORDER, "test_status": TEST_STATUS_ORDER, "ka": KA_OUTCOME_ORDER,
    "ka_survey": KA_SURVEY_ORDER, "eb_explanation": EB_EXPLANATION_ORDER,
    "novelty_class": NOVELTY_CLASS_ORDER, "depth_check": DEPTH_CHECK_ORDER,
    "shortlist": SHORTLIST_ORDER, "review_kit": REVIEW_KIT_ORDER,
})
RANKS = MappingProxyType({
    fam: MappingProxyType({val: rank for rank, val in enumerate(order)}) for fam, order in ORDERS.items()
})
UNDECIDED_MEMBERS = MappingProxyType({
    "tier": "TIER_B",
    "test_status": config.NOT_CALIBRATED,
    "ka": config.NOT_CALIBRATED,
    "ka_survey": config.NOT_CALIBRATED,
    "eb_explanation": config.NOT_CALIBRATED,
    "novelty_class": None,
    "depth_check": config.NOT_CALIBRATED,
    "shortlist": "DR4_EXPLANATION_UNRESOLVED",
    "review_kit": "UNRESOLVED",
})


def _validate_member(family, value, role):
    ranks = RANKS[family]
    if not (value is None or isinstance(value, str)) or value not in ranks:
        raise ValueError(f"Unmapped {family} value for {role}: {value!r}")
    return ranks[value]


def _clamp_with_undecided(family, per_bin, per_bin_rank, reason):
    undecided = UNDECIDED_MEMBERS[family]
    undecided_rank = RANKS[family][undecided]
    value = per_bin if per_bin_rank <= undecided_rank else undecided
    return DemoteResult(value, reason)


def demote_only(family, pre_f5, per_bin, *, pre_f5_verified: bool) -> DemoteResult:
    """Apply S1 min(pre_f5, per_bin); clamp missing/unverified to U_family and label null pre_f5."""
    if family not in ORDERS:
        raise ValueError(f"Unknown demote-only family: {family!r}")
    per_bin_rank = _validate_member(family, per_bin, "per_bin")
    if pre_f5 is MISSING:
        return _clamp_with_undecided(family, per_bin, per_bin_rank, REASON_PRE_F5_MISSING)
    pre_f5_rank = _validate_member(family, pre_f5, "pre_f5")
    if pre_f5_verified is not True:
        return _clamp_with_undecided(family, per_bin, per_bin_rank, REASON_PRE_F5_UNVERIFIED)
    if pre_f5_rank <= per_bin_rank:
        return DemoteResult(pre_f5, REASON_PRE_F5_NULL if pre_f5 is None else None)
    return DemoteResult(per_bin, None)


def demote_only_tier(pre_f5, per_bin, *, pre_f5_verified: bool):
    return demote_only("tier", pre_f5, per_bin, pre_f5_verified=pre_f5_verified)

def demote_only_test_status(pre_f5, per_bin, *, pre_f5_verified: bool):
    return demote_only("test_status", pre_f5, per_bin, pre_f5_verified=pre_f5_verified)

def demote_only_ka(pre_f5, per_bin, *, pre_f5_verified: bool):
    return demote_only("ka", pre_f5, per_bin, pre_f5_verified=pre_f5_verified)

def demote_only_ka_survey(pre_f5, per_bin, *, pre_f5_verified: bool):
    return demote_only("ka_survey", pre_f5, per_bin, pre_f5_verified=pre_f5_verified)

def demote_only_eb_explanation(pre_f5, per_bin, *, pre_f5_verified: bool):
    return demote_only("eb_explanation", pre_f5, per_bin, pre_f5_verified=pre_f5_verified)

def demote_only_novelty_class(pre_f5, per_bin, *, pre_f5_verified: bool):
    return demote_only("novelty_class", pre_f5, per_bin, pre_f5_verified=pre_f5_verified)

def demote_only_depth_check(pre_f5, per_bin, *, pre_f5_verified: bool):
    return demote_only("depth_check", pre_f5, per_bin, pre_f5_verified=pre_f5_verified)

def demote_only_shortlist(pre_f5, per_bin, *, pre_f5_verified: bool):
    return demote_only("shortlist", pre_f5, per_bin, pre_f5_verified=pre_f5_verified)

def demote_only_review_kit(pre_f5, per_bin, *, pre_f5_verified: bool):
    return demote_only("review_kit", pre_f5, per_bin, pre_f5_verified=pre_f5_verified)

FAMILY_FUNCTIONS = MappingProxyType({
    "tier": demote_only_tier, "test_status": demote_only_test_status, "ka": demote_only_ka,
    "ka_survey": demote_only_ka_survey, "eb_explanation": demote_only_eb_explanation,
    "novelty_class": demote_only_novelty_class, "depth_check": demote_only_depth_check,
    "shortlist": demote_only_shortlist, "review_kit": demote_only_review_kit,
})
