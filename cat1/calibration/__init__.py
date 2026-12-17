"""Section 12 calibration on staged, non-candidate controls."""

# Shared by the approval gate, preflight, scorer, and production receipt reader.
K1_PUBLISHED_CRITERION = "published-spurious-signal"
K1_PROPOSAL_SHA256 = "8c81f6d8d79abe742541d23b05731506cc2849d357c3b73cef1deba5e48578ca"
K1_ERRORS = "AdditionalErrorsGfov.csv"
K1_ERRORS_PREFIXES = ("v1_release/esa_full_staging/auxiliary/", "v1_release/inputs/", "v1_release/snapshots/")
K1_ERRORS_OBJECT = K1_ERRORS_PREFIXES[0] + K1_ERRORS

K1_PROPOSED_LABEL = "PROPOSED (proposed by the harness author, needs owner approval)"
K1_PROPOSED_CRITERION = (
    f"{K1_PROPOSED_LABEL}: Use the dated approval extension naming {K1_PUBLISHED_CRITERION} "
    "and the exact proposal SHA-256."
)
K1_PROPOSED_ERRORS_OBJECT = f"{K1_PROPOSED_LABEL}: Use {K1_ERRORS_OBJECT} as the default auxiliary path."
K1_PROPOSED_ERROR_LOOKUP = (
    f"{K1_PROPOSED_LABEL}: Look up errors using per-epoch g_mag instead of the item 9 baseline median, "
    "interpolate log error at the tabulated centers, and clamp to the endpoints."
)
K1_PROPOSED_ANGLE = (
    f"{K1_PROPOSED_LABEL}: "
    "Use the measured circular mean of CCD angles selected by the transit mask, or AF1 to AF9 when no mask is available."
)
K1_PROPOSED_PHASE = (
    f"{K1_PROPOSED_LABEL}: Use the Spearman correlation of observed G flux with "
    "cos(2 * (scan angle - ipd_gof_harmonic_phase)), angles in degrees before conversion to radians. "
    "Exact phase formula UNSOURCED."
)
K1_PROPOSED_INCOMPLETE_OUTCOME = (
    f"{K1_PROPOSED_LABEL}: Keep missing or invalid matched pairs or undefined Spearman INCONCLUSIVE, "
    "and report the tolerance status and counts on the common subset of complete pairs as a diagnostic only."
)
K1_PROPOSED_NEGATIVE_OUTCOME = (
    f"{K1_PROPOSED_LABEL}: Record each condition's input provenance. "
    "A tolerance violation gives FAIL only if at least one failing condition uses solely sourced, approved inputs. "
    "Otherwise report INCONCLUSIVE and leave Test 1B pending. Stand-in, UNSOURCED and comparison-only PROPOSED "
    "dependencies block only FAIL, not PASS. A positive receipt still requires the frozen K1 functional rate "
    "and count targets in group_report and a recommended setting in production_receipts. "
    "A comparison without recorded angle usage cannot issue a receipt."
)
K1_PROPOSED_CHOICES = (
    K1_PROPOSED_CRITERION, K1_PROPOSED_ERRORS_OBJECT, K1_PROPOSED_ERROR_LOOKUP,
    K1_PROPOSED_ANGLE, K1_PROPOSED_PHASE, K1_PROPOSED_INCOMPLETE_OUTCOME, K1_PROPOSED_NEGATIVE_OUTCOME,
)
