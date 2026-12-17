"""Select the internal ATLAS worklist from explicit Gaia/DR4 evidence only."""

from cat1 import config as cfg
from cat1.novelty_dr4 import (EB, KNOWN_EXPLAINED, KNOWN_NOT_EXPLAINED, NOT_APPLICABLE, OTHER, VARIABILITY,
                             valid_eb_explanation)

DR4_COUNTS = {name: f"dr4_{name}_match_count" for name in sorted(VARIABILITY | OTHER)}
CLASSIFIER = "vari_classifier_result"

# Rule 28: OPEN-5 PROPOSED fail-closed default for claim_sign_disagreement (detector "dip" +
# linked legacy "brightening", zero S_meas dependence); owner decision pending.
# Opened source: prereg_amendment_20261207_fable_rules.md:32-33 (sF4: "Where a legacy note and
# the measurement disagree, the source is flagged and stays below Tier A."); no source found
# prescribing shortlist/kit exclusion of detector-vs-legacy-note conflict (checked 2026-12-08
# across docs/PREREGISTRATION.md, prereg_amendment_20261207_fable_rules.md,
# source_check_20261207_amendment_F.md, owner_answer*). Chosen after seeing DR4 data
# (docs/design/TIER_DISPOSITION_DESIGN.md s2.5, s4.1, s6.1 OPEN-5).
CLAIM_SIGN_DISAGREEMENT_POLICIES = frozenset({"exclude", "retain", "unresolved"})
CLAIM_SIGN_DISAGREEMENT_POLICY = "exclude"  # PROPOSED Option A default; owner decision pending


def selection(
    candidate_class,
    sign,
    scans,
    dr4,
    *,
    sign_source,
    claim_sign_disagreement,
    eb_inputs_verified,
    calibration,
    count_columns=DR4_COUNTS,
):
    """Select dips only after unresolved DR4 matches have been ruled out.

    Negative evidence requires a complete, unpruned DR4 inventory. An explicitly
    rejected EB explanation is usable for multi-scan dips only. Other DR4 records
    without a decided explanation are not treated as absence of an explanation.
    """
    if CLAIM_SIGN_DISAGREEMENT_POLICY not in CLAIM_SIGN_DISAGREEMENT_POLICIES:
        raise ValueError(f"Unknown CLAIM_SIGN_DISAGREEMENT_POLICY: {CLAIM_SIGN_DISAGREEMENT_POLICY!r}")
    if candidate_class not in cfg.CLASSES:
        raise ValueError(f"Unknown candidate class: {candidate_class!r}")
    if type(scans) is not int or scans < 0:
        raise ValueError("Invalid events/sources n_distinct_scans")
    if type(claim_sign_disagreement) is not bool:
        raise ValueError("Invalid claim_sign_disagreement flag")
    if sign is None:
        if sign_source is not None or claim_sign_disagreement:
            raise ValueError("Invalid sign metadata for missing event sign")
        expected_none = ({"TIER_B", "UNCLASSIFIED"} if scans >= 2 else
                         {"SINGLE_EVENT_UNCONFIRMED", "UNCLASSIFIED"} if scans == 1 else {"UNCLASSIFIED"})
        if candidate_class not in expected_none:
            raise ValueError("Gaia class conflicts with missing event sign or scan count")
        return "UNKNOWN_EVENT_SIGN"
    if sign in ("brightening", "non_variable_dynamical"):
        allowed_non_dip = (cfg.DETECTOR_SIGN_SOURCES | {"legacy_note_fallback"}
                           if sign == "brightening" else cfg.DETECTOR_SIGN_SOURCES)
        if sign_source not in allowed_non_dip:
            raise ValueError("Invalid sign_source for non-dip event sign")
        if candidate_class != "NOT_A_DIP":
            raise ValueError("Gaia class conflicts with candidate event sign")
        return "NOT_A_DIP"
    if sign != "dip":
        raise ValueError("Unknown candidate event sign")
    if sign_source not in (cfg.DETECTOR_SIGN_SOURCES | {"old_table_01_default"}):
        raise ValueError("Invalid or forbidden sign_source for dip event")
    if claim_sign_disagreement:
        if sign_source not in cfg.DETECTOR_SIGN_SOURCES:
            raise ValueError("claim_sign_disagreement requires a detector sign_source")
        expected_dis = ({"TIER_B", "NOT_A_DIP"} if scans >= 2 else
                        {"SINGLE_EVENT_UNCONFIRMED", "NOT_A_DIP"} if scans == 1 else {"UNCLASSIFIED", "NOT_A_DIP"})
        if candidate_class not in expected_dis:
            raise ValueError("Gaia class conflicts with dip scan count or claim_sign_disagreement")
        if CLAIM_SIGN_DISAGREEMENT_POLICY in ("exclude", "unresolved"):
            return "SIGN_DISAGREEMENT"
        if candidate_class == "NOT_A_DIP":
            return "NOT_A_DIP"
    else:
        expected = ({"TIER_A_COMPLETE", "TIER_A_PARTIAL", "TIER_B"} if scans >= 2 else
                    {"SINGLE_EVENT_UNCONFIRMED"} if scans == 1 else {"UNCLASSIFIED"})
        if candidate_class not in expected:
            raise ValueError("Gaia class conflicts with dip scan count")
    if sign_source == "old_table_01_default" and candidate_class not in cfg.TIER_A_CLASSES:
        return "UNMEASURED_EVENT_SIGN"
    if not scans:
        return "NO_MARKED_SCAN"
    counts = {name: dr4.get(column) for name, column in count_columns.items()}
    if (dr4["dr4_inventory_complete"] is not True or dr4["dr4_vari_classifier_pruned"] is not False
            or any(type(n) is not int or n < 0 for n in counts.values())):
        return "DR4_INCOMPLETE"
    status = dr4["eb_explanation_status"]
    if not valid_eb_explanation(status, calibration, prediction=dr4.get("eb_prediction_status")) or (not counts[EB]) != (status == NOT_APPLICABLE):
        return "DR4_EXPLANATION_UNRESOLVED"
    if scans == 1:
        if any(counts[key] for key in VARIABILITY):
            return "DR4_VARIABILITY_CLASS_PRESENT"
        return "DR4_EXPLANATION_UNRESOLVED" if any(counts.values()) else "SELECTED"
    if (eb_inputs_verified and counts[EB] and status == KNOWN_NOT_EXPLAINED
            and dr4["novelty_class"] == KNOWN_NOT_EXPLAINED):
        # The classifier may duplicate the EB record. A hit in any other DR4
        # table is not adjudicated by rejecting the EB explanation.
        other = counts.keys() - {EB, CLASSIFIER}
        return "DR4_EXPLANATION_UNRESOLVED" if any(counts[key] for key in other) else "SELECTED"
    if counts[EB] and status == KNOWN_EXPLAINED:
        return "DR4_EXPLANATION_PRESENT"
    return "DR4_EXPLANATION_UNRESOLVED" if any(counts.values()) else "SELECTED"
