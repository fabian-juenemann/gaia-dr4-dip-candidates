"""Fixed preregistration settings and dated calibration design settings."""

# Data (Rule 28 records adjacent to each constant; values frozen in docs/PREREGISTRATION.md and Amendment F)
TIME_SCALE = "BJD(TCB) - 2455197.5"
# Rule 28: docs/PREREGISTRATION.md:21,592 ("apply the existing WINDOW_PAD_D = 0.0001 d once on each side").
# No source found prescribing 0.0001 d (checked 2026-12-07: S1 s1.1.4, DR4 s25.12.1, S5 s2.2); after DR4 summary numbers.
WINDOW_PAD_D = 0.0001
# Rule 28: docs/PREREGISTRATION.md:653,660 ("at most 0.20 d after its first mark"); S1 s1.1.4 ("by 106.5 minutes of time").
# No source found prescribing 0.20 d (checked 2026-12-07: S1 s1.1.4, S5 s2.2); after DR4 data, reaffirmed in F7.
SCAN_GROUP_D = 0.20            # transits within this time of the first one are one scan (rotation)
# Rule 28: docs/PREREGISTRATION.md:30 ("more than 0.5 d from every marked transit").
# No source found prescribing 0.5 d (checked 2026-12-07: S1 s1.1.4, S4 s2.6.2, S5 s2.2, S8 s3.1); after DR4 summary numbers.
BASELINE_GUARD_D = 0.5
# Rule 28: docs/PREREGISTRATION.md:31,760 ("At least 5 are needed", "Keep 5 for depth").
# No source found prescribing 5 (checked 2026-12-08: S5 s2.2, DR4 s15.2.3); after DR4 summary numbers.
MIN_BASELINE = 5
# Rule 28: docs/PREREGISTRATION.md:760; S5 Binnenfeld et al. 2026 s2.2 ("at least ten out-of-transit measurements").
# Chosen after seeing DR4 data, frozen in F3.
MIN_SIGMA_BASELINE = 10
# Rule 28: docs/PREREGISTRATION.md:33,765; S5 Binnenfeld et al. 2026 s2.2 ("sigma_G = 1.4826 MAD(F_G,oot)").
# Normal-consistency factor for MAD; frozen before rebuilt tests.
MAD_SCALE = 1.4826
# Rule 28: Frozen F2 (aliased in cat1/events.py); S5 s2.2 ("at least one such measurement between successive counted events"),
# S16 Ansdell et al. 2016 s2.2 ("at least 3sigma in depth"), S4 Hodgkin et al. 2021 s2.6.2 ("three times the standard deviation of the baseline").
# Applied by analogy after seeing DR4 data.
OTHER_DIP_SIGMA = 3.0
# Rule 28: Frozen Amendment A-2026-12-07-F sF3 (prereg_amendment_20261207_fable_rules.md:24: "Each counted episode must reach depth / sigma >= 5, Tier A only").
# S5 Binnenfeld et al. 2026 s2.2 ("median flux deficit exceeded 5sigma_G, where sigma_G = 1.4826 MAD(F_G,oot)") is the cited analogy; chosen after seeing DR4 data, demote-only.
TIER_A_EPISODE_MIN_SIGMA = 5.0
# Rule 28: Gaia DR4 Documentation s25.12.1 ("computed from the flux applying the DR4 zero-point detailed in Section 5.4.2.2")
# and ss5.4.2.2-5.4.2.3 Tables 5.1-5.2 ("v3.4 (Archive generation)" ZP_G = "25.6237", "v3.5 (Official standard)" ZP_G = "25.6273",
# Eq. 5.26 "G_true = G_archive + 0.0036"); DR3 s5.4.1 Eq. 5.45 Pogson relation. Official ESA DR4 docs (opened 2026-12-08); after DR4 schema.
GAIA_DR4_ZP_G_V34 = 25.6237
GAIA_DR4_ZP_G_V35 = 25.6273

# Test results
PASSED, FAILED, NOT_TESTABLE = "PASSED", "FAILED", "NOT_TESTABLE"
NOT_CALIBRATED = "NOT_CALIBRATED"
# Owner decision Q1, 2026-12-07, chosen after seeing candidate data. See docs/CALIBRATION_PLAN.md.
CALIBRATION_G_EDGES = (10, 13, 15, 16, 17)

# 1. Scan angle
ANGLE_GROUP_DEG = 10.0        # calibrated in K1
ANGLE_MIN_GROUPS = 5          # calibrated in K1
ANGLE_MIN_BASELINE = 10       # calibrated in K1
ANGLE_BASELINE_OPTIONS = (10, 15, 20)
ANGLE_NEAR_DEG = 10.0         # calibrated in K1
ANGLE_F_P = 0.001             # calibrated in K1
ANGLE_EPSL_END_D = 1693.14
ANGLE_DEPTH_SHARE = 0.5
ANGLE_SIGMA = 3.0
SPURIOUS_MIN_G = 40
SPURIOUS_MIN_CORR = 11
SPURIOUS_G_BOUNDARY = 15.0
SPURIOUS_BRIGHT_SIG24 = 7.984
SPURIOUS_BRIGHT_COMBINED_SIG24 = 5.469
SPURIOUS_BRIGHT_COMBINED_SIG35 = 3.715
SPURIOUS_FAINT_SIG24 = 7.206
SPURIOUS_CORR_SUSPECT = 0.8
SPURIOUS_CORR_INSPECT = 0.6
PHOT_PRIMARY_BIT = 1 << 1
SCAN_LAW_MAX_DISTANCE_DEG = 1.0
SCAN_LAW_MAX_DT_S = 60.0
SCAN_LAW_MAX_MEDIAN_DEG = 1.0
SCAN_LAW_MAX_P99_DEG = 5.0

# 2. Neighbour in the scan direction
NEIGHBOUR_AL_ARCSEC = 2.0
NEIGHBOUR_AC_ARCSEC = 2.5
NEIGHBOUR_DEPTH_SHARE = 0.5
BRIGHT_NEIGHBOUR_G = 12.0
BRIGHT_NEIGHBOUR_ARCSEC = 10.0
NEIGHBOUR_OFFSET_MIN_G = 13.0
NEIGHBOUR_OFFSET_ARCSEC = 0.3
IPD_CODE_MASK = 0xF
IPD_MULTIPLE_SOURCE_CODES = (1, 2, 3)

# 3. Moving objects
SSO_PREFILTER_ARCSEC = 120.0
SSO_MATCH_ARCSEC = 5.0
SSO_UNCERTAINTY_SIGMA = 3.0
SSO_UNCERTAINTY_CAP_ARCSEC = 30.0
SSO_MAX_V = 22.0
SSO_CONTROL_N = 200
SSO_CONTROL_ARCSEC = 60.0
SSO_CONTROL_SHARE = 0.95
SSO_CONTROL_SEED = 20261205
REPO_SCREEN_ARCSEC = 300.0
GAIA_HORIZONS_ID = "500@-139479"
# Rule 28: docs/TEST3_GAIA_POSITION_PROPOSAL.md:55 ("A valid input still gives no verdict while the limit is PROPOSED")
# and research/owner_answer_20261208_page_a.txt (D8 = (a) 0.50 arcsec recorded PRELIMINARY and not yet in force).
# Open owner decision D8 (chosen after seeing DR4 data; fails closed until final owner approval).
GAIA_SSO_STATUS_PROPOSED = "PROPOSED"
GAIA_SSO_STATUS_OWNER_APPROVED = "OWNER_APPROVED"

# Rule 28: Final owner approval D8 = (a) (research/owner_answer_20261208_page_b.txt,
# SHA-256 579ddb8874f8108f235f3c5a5b6f7c8df2145e98090821b95895439922a4e017:
# "D8 (Test-3-Grenze 0,50 Bogensekunden jetzt endgültig): Option (a) Jetzt endgültig bestätigen").
# Chosen after seeing DR4 data; 0.50 arcsec at 0.01 AU unchanged and verified at runtime.
GAIA_SSO_LIMIT_STATUS = {
    "status": GAIA_SSO_STATUS_OWNER_APPROVED,
    "approval_reference": "research/gaia_sso_accuracy_limit_approval_20261208.json",
    "approval_sha256": "132704f5148cb374eb15460eaba117e33cbd158864b40d66f7d49cad8c072d10",
}

# 4. Clustering in time
CLUSTER_ALLSKY_D = 0.25
CLUSTER_REGION_D = 1.0
CLUSTER_REGION_DEG = 5.0
CLUSTER_MIN_N = 3
CLUSTER_P = 0.00135
K4_MAX_FALSE_FLAG_RATE = 0.01
K4_MIN_NULL_N = 1000                  # Decision 11 null sample floor
MAY2015_OBMT = (2225.97, 2242.7)
MAY2015_G_TIME = (1953.33, 1957.53)
MAY2015_MIN_G = 12.5
AF_SATELLITE_EVENT = 1 << 8            # phot_ccd_proc_flags
AF_AC_TRIMMED = 1 << 12                # transit_acq_flags
AF_2D_WINDOW = 1 << 6
AF_1D_WINDOW = 1 << 5
AF_1D_FULL_AC = 1 << 4
# Per-transit CCD-count rule (job ccdmin1, 2026-12-10; research/ccdclaim_20261210.md). A G transit whose g_n_obs is
# below CCD_MIN_N_OBS is masked exactly like a Test 4 FAILED transit (artefact_tests.transit_mask); a missing g_n_obs
# is NOT_TESTABLE, never PASSED. The rule only demotes. None would mean "owner has not decided": then the rule is
# inactive, runs record "ccd_min_n_obs: undecided", and tools.run_class check-release refuses a RELEASE run.
# Rule 28 record (job ccdset1, 2026-12-10). Value 3: chosen after seeing DR4 data.
#   Owner source: research/owner_answer_20261210_page_g_rennen.txt (SHA-256
#   f9532e1fb6f5a2973d1108526e3c5fb010a916eb5c4f7cb91b3545da1f6c8c7a, recorded 2026-12-10T16:02:58Z), line 7,
#   verbatim "CCDMIN (Durchgänge mit nur 1 oder 2 CCDs): Option (a) Ausschließen unter 3 CCDs"; orchestrator reading
#   line 16: "CCD_MIN_N_OBS = 3, i.e. transits with g_n_obs 1 or 2 are masked like test-4 transits (downgrade only)".
#   Amendment: docs/PREREGISTRATION.md, "Amendment 2026-12-10, owner decision CCDMIN = (a)" (valid transit, line 20).
#   g_n_obs: GDR4 docs §25.12.1 epoch_photometry, "Number of CCD transits contributing to the transit averaged G
#   flux (g_flux and g_flux_error)." and "Note that the parameter range is not [1-10], but [0-9]".
#   Basis of the value 3: third-party claim, Zenodo 24912343 v3 (2026-12-07), note Sect. 3.1 "Transits measured on
#   only one or two CCDs were dropped, because in DR4 they are about 1 mag too faint and imitate dimmings.";
#   deposited lc_io.py lines 70-75 cut "g_n_obs < 3". No deposited measurement; unverified claim
#   (research/ccdclaim_20261210.md).
#   Alternative not chosen, 5: own detector v1, legacy/detector_v1/src/gaia_dipper/config.py:146-147
#   "min_g_transit_n_obs: int = 5"; detector v2.1 legacy/detector_v21/v2_dr4_bundle_manifest_calibrated.json
#   "min_g_transit_n_obs": 5.
#   ESA/DPAC: no source found (2026-12-10) stating a faint bias of few-CCD transits (DR4 known issues page, GDR4
#   §25.12.1, §5.4.1, §15.2.3.2, GDR3 §20.7.1, Evans et al. 2023 A&A 674 A4 Sect. 4: AF1-only transits have about
#   5 times larger G uncertainty, not a bias).
CCD_MIN_N_OBS = 3
# Record named in every LOW_G_N_OBS reason: the owner decision that set the value.
CCD_RULE_RECORD = "research/owner_answer_20261210_page_g_rennen.txt"


def ccd_rule_provenance():
    """Provenance value for run outputs: the decided threshold, or "undecided"."""
    return "undecided" if CCD_MIN_N_OBS is None else CCD_MIN_N_OBS

# 5. AF coherence. Set active only after K5 passes and its values are recorded.
AF_COHERENCE_ACTIVE = False
AF_INACTIVE_REASON = "INACTIVE pending K5."
BIT7 = 128
AF_MIN_CCDS = (8, 7)                 # calibrated in K5: (other rows, row 4)
AF_MIN_CCDS_ALTERNATIVE = (6, 5)     # calibrated in K5
AF_DEPTH_SIGMA = 3.0                 # calibrated in K5
AF_DEPTH_SHARE = 0.5
AF_MIN_CONSENSUS = 0.70              # calibrated in K5
AF_MAX_SCATTER_RATIO = None          # calibrated in K5; no numerical start proposed
K5_MIN_SIGNAL_RECOVERY = 0.80
K5_MAX_ARTEFACT_LEAKAGE = 0.05
K5_MAX_NULL_FALSE_FLAGS = 0.01
K5_MIN_SIGNAL_ARTEFACT_N = 500
K5_MIN_NULL_N = 1000
AF_ROW5_AC_LIMIT = 1200
# DR4 §25.12.1 and §25.12.2. These masks apply to different fields.
AF_PHOT_CAUSES = (1, 3, 5, 8)
AF_ACQ_CAUSES = (0, 1, 2, 3, 4, 5, 7)
AF_PROC_CAUSES = (4, 5, 7, 8, 9, 10, 12, 14)
AF_PROC_SECOND_CAUSES = (0, 1, 8)
AF_PROC_BIAS_FALLBACK = 13

# 6. BP and RP
BPRP_TESTABLE_SIGMA = 6.0
BPRP_FAIL_SIGMA = 3.0
BPRP_DEPTH_SHARE = 0.5
BPRP_PASS_SIGMA = 3.0          # calibrated in K6
BPRP_AL_ARCSEC = 2.06
BPRP_AC_ARCSEC = 1.41
BPRP_NEGLIGIBLE_DELTA_G = 5.0
MAG_LOG10_FLUX_FACTOR = 0.4
XP_BAD_CCD_MASK = 0b0011
XP_BAD_ACQ_MASKS = (0b1010, 0b0101)  # BP and RP, respectively.
XP_CROWDING_BIT = 1 << 12

# Seed-roster check counts for the fixed candidates (CANDIDATE_COUNT; from the withdrawn catalogue and
# 2026-12-06 Tier C audit). Release v1.0.0 evaluates all 46,337 run-list stars (owner C90-C92).
OLD_01_COUNT = 1_248
OLD_02_COUNT = 109
OLD_12_ROWS = 5_166
OLD_12C_ROWS = 3_040
# 5 of 3,025 unique Tier C hold sources in withdrawn Table 12 also have a
# FORMAL_REJECT row. Keep and flag them, as recorded in research/owner_answer_20261206_AtoD.txt.
OLD_12C_WITH_CONFLICT = 5
OLD_12C_COUNT = 3_025
OLD_CANDIDATE_COUNTS = {"01": OLD_01_COUNT, "02": OLD_02_COUNT, "12C": OLD_12C_COUNT}
CANDIDATE_COUNT = OLD_01_COUNT + OLD_02_COUNT + OLD_12C_COUNT
# Rule 28: Release run-list scope (owner C90 to C92, 2026-12-09,
# owner answer SHA-256 605d62b076018e9828843f742bae553b7033cdb6cf54502055308befa8ad5a23;
# docs/COMPETITOR_CROSSMATCH.md:3; cat1/dza_runlist.py:29-33).
# Measured from frozen runlist_20261207.parquet; chosen after seeing DR4 data.
RUNLIST_RAW_ROWS = 47_221
RUNLIST_UNIQUE_COUNT = 46_337
RUNLIST_V21_COUNT = 41_722
RUNLIST_V1_DELTA_COUNT = 3_437
RUNLIST_COHORT_COUNTS = {
    "unique": RUNLIST_UNIQUE_COUNT,
    "in_fixed": CANDIDATE_COUNT,
    "in_v21": RUNLIST_V21_COUNT,
    "in_v1_delta": RUNLIST_V1_DELTA_COUNT,
}

# Classes
TIER_A_CLASSES = ("TIER_A_COMPLETE", "TIER_A_PARTIAL")
CLASSES = ("NOT_A_DIP", "UNCLASSIFIED", "SINGLE_EVENT_UNCONFIRMED", "TIER_B", *TIER_A_CLASSES)
# Rule 28: Class rank lattice for C3 demote-only ceiling min_R(c_pre, c_new)
# (Amendment A-2026-12-07-F preamble: "demote-only: none of them can move a source into a higher class").
# No external literature source found for integer indices 0..5 (checked 2026-12-08: docs/PREREGISTRATION.md,
# docs/design/TIER_CENTRAL_DESIGN.md); governance invariant chosen after seeing DR4 data.
CLASS_RANKS = {
    "NOT_A_DIP": 0,
    "UNCLASSIFIED": 1,
    "SINGLE_EVENT_UNCONFIRMED": 2,
    "TIER_B": 3,
    "TIER_A_PARTIAL": 4,
    "TIER_A_COMPLETE": 5,
}
TIER_A_TESTS = (1, 2, 3, 4, 6)
# 2026-12-07 owner item 4, after DR4 access. Demote-only evidence requirements.
TIER_A_RECURRENCE = "REPEATED"
TEST2_EPOCH_ASTROMETRY_RULE = "finite_paired_epoch_astrometry_for_pass"
# Rule 28: Sign provenance vocabulary for C4 resolve_event_sign (docs/PREREGISTRATION.md:346-348,354-357,544-545:
# "The pinned all57k detector sign supersedes packet or legacy sign", "For sources without a review packet,
# an old Table 01 source gets event_sign = dip by default (sign_source = old_table_01_default)").
# No external literature source found for these internal provenance labels (checked 2026-12-08); chosen after DR4 data.
VALID_EVENT_SIGNS = frozenset({"dip", "brightening", "non_variable_dynamical"})
DETECTOR_SIGN_SOURCES = frozenset({"all57k_detector", "gcs_detector_v21", "gcs_detector_v1"})
ALLOWED_SIGN_SOURCES = DETECTOR_SIGN_SOURCES | frozenset({"legacy_note_fallback", "old_table_01_default"})
FORBIDDEN_SIGN_SOURCES = frozenset({"", "dip_default_fallback", "control_assumption"})

# Human review sample
REVIEW_SEED = 20261205
REVIEW_SIZE = 100

# Novelty
NOVELTY_RADIUS_ARCSEC = 2.0
SIMBAD_EPOCH = 2000.0
NOVELTY_G_EDGES = (13, 15, 17)
NOVELTY_CONFIDENCE = 0.95

# Owner decision 13. Starts only, calibrated in KA per survey.
KA_TIME_TOLERANCE_DAYS = 1.0
KA_FALLBACK_HALF_WIDTH_DAYS = 1.0
KA_MIN_IN_EVENT_POINTS = 3
KA_FEATURE_POINT_SIGNIFICANCE = 3.0
KA_MIN_DEPTH_SIGNIFICANCE = 5.0
KA_MIN_BASELINE_POINTS = 10
KA_SURVEY_MIN_DEPTH_FRACTION = 0.5
KA_DURATION_RATIO_BAND = (0.5, 2.0)
KA_DEPTH_RATIO_FACTORS = (0.5, 2.0)
KA_SURVEY_DURATION_DAYS = (0.1, None)  # No 40 d cap.
KA_NIGHT_GAP_MULTIPLIER = 3
KA_MAX_NIGHT_GAP_DAYS = 30.0
KA_MIN_PERIOD_MEASUREMENTS_PER_BAND = 50
KA_FRACTIONAL_PERIOD_DURATION = (0.01, 0.10)
KA_PERIOD_SEARCH = True
KA_MIN_RECURRENT_DIPS = 3
KA_PERIOD_FALSE_ALARM_LIMIT = 0.01
KA_PERIOD_MIN_PERMUTATIONS = 1000
KA_PERIOD_TAIL_SAMPLES = 10
KA_PERIOD_MIN_DAYS = 0.2
KA_PERIOD_SPAN_DIVISOR = 3
KA_PERIOD_DURATION_SAMPLES = 10
KA_ZTF_LUNAR_ALIAS_MAG = 20.5  # Source check for faint g/r, calibrated in KA.
KA_MAX_FALSE_MATCH = 0.01
KA_MIN_RECOVERY = 0.80

# Owner decision 2026-12-06. This is run scope, not a change to the frozen design or thresholds.
KA_SCOPE = {
    "ztf": None,
    "tess": "owner decision 2026-12-06: later, own cost estimate",
    "wise": "outside the Eq. 9 domain, no KA",
    "ps1": "owner decision 2026-12-06: later, own cost estimate",
    "ogle": "owner decision 2026-12-06: later, own cost estimate",
    "atlas": "descriptive only for the short list, no KA",
}


def ka_scope_reason(survey):
    if isinstance(survey, str) and survey in KA_SCOPE:
        return KA_SCOPE[survey]
    return "Survey is outside the configured KA run scope."


ARCHIVAL_DESCRIPTIVE_ONLY = frozenset({"atlas"})

# Rule 28: Owner decision ARCH = (a) (2026-12-09, research/owner_answer_20261209_page_p_zka_arch_nfl_fc7.txt,
# SHA-256 46fdbf48290e38e7c19e408d92f993544befa35df67fb681a73424b0a8ae34b4; chosen after seeing DR4 data):
# "ARCH (Archiv-Regel freigeben, damit ATLAS laufen darf): Option (a) Jetzt freigeben, nur beschreibende
# ATLAS-Nutzung". Status is OWNER_APPROVED for descriptive ATLAS use only; ka_passes stays empty for every
# survey so ZTF, TESS, and all KA-tracked surveys remain closed without a KA pass, and no Gaia tier changes.
ARCHIVAL_RULE = {
    "version": "2026-12-06-ka-start",
    "status": "OWNER_APPROVED",
    "approval_reference": (
        "research/owner_answer_20261209_page_p_zka_arch_nfl_fc7.txt "
        "(2026-12-09, ARCH=(a), sha256:46fdbf48290e38e7c19e408d92f993544befa35df67fb681a73424b0a8ae34b4)"
    ),
    "ka_passes": {},
    "time_tolerance_days": KA_TIME_TOLERANCE_DAYS,
    "min_in_event_points": KA_MIN_IN_EVENT_POINTS,
    "min_depth_significance": KA_MIN_DEPTH_SIGNIFICANCE,
    "depth_ratio_band": None,  # Computed per filter. A scalar band is only for legacy diagnostics.
    "depth_ratio_factors": KA_DEPTH_RATIO_FACTORS,
    "extinction_curve": None,  # Locally staged samples of the sourced continuous law, not a guessed curve.
    "duration_ratio_band": KA_DURATION_RATIO_BAND,
    "fallback_half_width_days": KA_FALLBACK_HALF_WIDTH_DAYS,
    "min_baseline_points": KA_MIN_BASELINE_POINTS,
    "feature_point_significance": KA_FEATURE_POINT_SIGNIFICANCE,
    "max_feature_gap_days": {},  # Optional per-survey overrides calibrated in KA.
    "night_gap_multiplier": KA_NIGHT_GAP_MULTIPLIER,
    "night_gap_cap_days": KA_MAX_NIGHT_GAP_DAYS,
    "survey_duration_days": KA_SURVEY_DURATION_DAYS,
    "survey_min_depth_fraction": KA_SURVEY_MIN_DEPTH_FRACTION,
    "min_recurrent_dips": KA_MIN_RECURRENT_DIPS,
    "periodic_search": KA_PERIOD_SEARCH,
    "min_period_measurements_per_band": KA_MIN_PERIOD_MEASUREMENTS_PER_BAND,
    "periodic_fractional_duration": KA_FRACTIONAL_PERIOD_DURATION,
    "periodic_false_alarm_limit": KA_PERIOD_FALSE_ALARM_LIMIT,
    "periodic_period_days": (KA_PERIOD_MIN_DAYS, None),  # Upper bound is T/3.
    "periodic_span_divisor": KA_PERIOD_SPAN_DIVISOR,
    "periodic_period_samples": None,  # Derived grid size. A KA sweep may specify a budget.
    "periodic_duration_samples": KA_PERIOD_DURATION_SAMPLES,
    "periodic_permutations": KA_PERIOD_MIN_PERMUTATIONS,
    "periodic_tail_samples": KA_PERIOD_TAIL_SAMPLES,
    "ztf_lunar_alias_mag": KA_ZTF_LUNAR_ALIAS_MAG,
}

# Dip cause hint (job dipcol1, owner DIPCAUSE = (a), 2026-12-10). Every numeric value of the decision draft
# 09_orchestrator/ctx_dip_cause_rules_DRAFT.md (2026-12-10 20:42Z, sha256:e76e3c151cf59954344b84158c29d4cf826023c2052fd7c19b72a564b98ce1a9)
# lives here, set to the draft's recommended option. Quotes are cited through that draft (sources: research note C1 to C31,
# dipchk1 F1 to F10 and M1 to M5, dipres2 S1 to S20); the journal-version re-check is still open. cat1/dip_cause.py refuses
# to run until status is OWNER_APPROVED and approval_reference names an existing research/owner_answer_*.txt file.
DIP_CAUSE_RULE = {
    "version": "owner-2026-12-10r",
    "status": "OWNER_APPROVED",
    "approval_reference": (
        "research/owner_answer_20261210_page_r.txt (2026-12-10, sha256:b0dda447c19107f6fdffb3fcffd68917b9ceb5d60afd5d038a905ee2557b05b5; "
        "O1 b, O2 a, O3 a, O4 c, O5 b, O6 a, O7 a, O8 a, O9 a, O10 a, all equal to the draft values below)"
    ),
    "values": {
        # Step 0, O1 (b). 3: Tzanidakis 2025 III.6 "must contain at least three detections within the identified dip"
        # (ZTF pipeline choice, no Gaia limit published). Chosen after seeing DR4 data, owner choice O1.
        "min_in_dip_epochs_g": 3,
        # Step 0, O1 (b). No source found; chosen by us, chosen after seeing DR4 data, owner choice O1.
        "min_in_dip_scans": 2,
        # Step 1a, O6 (a). Fabricius 2021 Sect. 3.3 clean cut "ipd_frac_multi_peak <=2"; fires above it. The complement
        # of a clean-sample cut as an artefact flag is chosen by us (dipres2 DC-G4), owner choice O6.
        "ipd_frac_multi_peak_max": 2,
        # Step 1a. Fabricius 2021 Sect. 3.2 "Values above 0.1 for sources with ruwe larger than 1.4 characterise resolved
        # doubles"; both must hold (Holl 2023 6.3: the amplitude alone tracks real variability).
        "ipd_gof_harmonic_amplitude_max": 0.1,
        "ruwe_max": 1.4,
        # Step 1b. Holl 2023 Sect. 2 "5.8 cycles yr-1, which is about 63.0 d per cycle". Window |1/P - 5.8/yr| <= 1/T_base:
        # no source found, chosen by us, chosen after seeing DR4 data, owner choice O7 (a).
        "precession_cycles_per_year": 5.8,
        # Step 1b. IAU Julian year in days (unit conversion for cycles per year; Holl 2023 gives no year length).
        "days_per_year": 365.25,
        # Step 1c, O5 (b): flag an in-dip epoch whose coincidence count (window +-0.5 d, Tzanidakis 2025 III.4, applied in
        # cat1/dip_features.py) exceeds median + 5 x 1.4826 x MAD over all in-dip epochs of the input population.
        # 5 and the MAD form: chosen by us, chosen after seeing DR4 data, owner choice O5. 1.4826: MAD to standard
        # deviation for a normal distribution (standard constant, no source opened).
        "coincidence_mad_factor": 5.0,
        "mad_to_sigma": 1.4826,
        # Step 2a. Clayton 2012 Sect. 2 "a sudden drop in brightness of more than three magnitudes"; fires above 3.0 mag of
        # G dimming. Minimum duration: no source found, chosen by us, chosen after seeing DR4 data, owner choice O8 (a).
        "rcb_min_depth_mag": 3.0,
        "rcb_min_duration_d": 30.0,
        # Step 2b. No source for a number, chosen by us, chosen after seeing DR4 data, owner choice O8 (a).
        "long_grey_min_duration_d": 100.0,
        # Steps 3 and 4b (DC-G1 and DC-G2 significance), O2 (a). Chosen by us, chosen after seeing DR4 data, owner choice
        # O2; matches the 3 sigma dip definition of Ansdell (dipres2 S7) and Riello 2021's 3 sigma illustration.
        "k_sigma": 3.0,
        # Step 3, DC-G5 veto, O3 (a). Riello 2021 Sect. 6 and 9.4 "a 5σ and a 3σ cut" as illustrations; chosen by us,
        # chosen after seeing DR4 data, owner choice O3.
        "cstar_n_sigma": 5.0,
        # Step 3. Fewer in-dip epochs with valid BP and RP make the colour outcome missing. No source found; chosen by us,
        # chosen after seeing DR4 data (draft step 3 "Missing").
        "colour_min_epochs": 3,
        # Step 3, descriptive flag "outside calibration". No source found; chosen by us, chosen after seeing DR4 data.
        "colour_calibration_max_delta_c_mag": 0.5,
        # Step 4a. Mas et al. 2025 Sect. 4.1 "light curves with dipping behaviour have M≥0.25" (on magnitudes).
        "dust_min_asymmetry_m": 0.25,
        # Step 4a. Mas et al. 2025 Sect. 3.2: at least 62 epochs for G 9.5 to 13.5 mag and 37 outside.
        "m_min_epochs_bright": 62,
        "m_min_epochs_other": 37,
        "m_bright_g_mag": (9.5, 13.5),
        # Step 4b, O4 (c): each event depth > k sigma and combined error <= 0.25 of the mean depth for "matching depth".
        # 0.25: no source found, chosen by us, chosen after seeing DR4 data, owner choice O4.
        "depth_match_max_rel_error": 0.25,
        # Step 4b block. Mowlavi 2023 Sect. 2.2.2, 2.2.5 "larger than 0.4 in phase".
        "eclipse_max_duration_phase": 0.4,
        # Step 4c. Panahi 2022 Sect. 2.4 / Gaia DR3 PT doc "transit_depth <40 mmag", as G dimming in mag.
        "transit_max_depth_mag": 0.040,
        # Step 6, O9 (a): any artefact-suspected event makes the source artefact-suspected. Owner choice O9.
        "source_aggregation": "any_artefact",
        # Step 4c, O10 (a): keep the transit test; ND-MISSING until its features exist. Owner choice O10.
        "transit_test": "keep_nd_missing",
    },
}

# Detector replay
DETECTOR_REPLAY_REGION = "9002"  # 51020 had no raw mirror; see PREREGISTRATION.md, Changes
DETECTOR_REPLAY_ATOL = 1e-8
DETECTOR_REPLAY_RTOL = 1e-7

# Gaia transit_id decoding (DR4 data model, see research/codex_T1_dr4_docs.md)
TRANSIT_OBMT_NS = 204800       # ns per unit of transit_id >> 17


def fov(transit_id):
    """Field of view from a 64-bit integer transit_id. 1 is preceding, 2 is following."""
    return 1 + ((int(transit_id) >> 15) & 3)


def ccd_row(transit_id):
    """CCD row 1 to 7 from a 64-bit integer transit_id."""
    return (int(transit_id) >> 12) & 7
