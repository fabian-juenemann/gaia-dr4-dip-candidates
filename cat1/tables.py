"""Build the release v1.0.0 catalogue tables from local pipeline products."""

if __name__ == "__main__":
    from cat1.tables import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
import csv
from dataclasses import dataclass
import hashlib
from itertools import combinations
import json
import math
from pathlib import Path
import re
import sys
import tempfile
from textwrap import fill

import pyarrow as pa
import pyarrow.parquet as pq

from tools.backup_manifest import write_run_manifest
from tools.run_class import (
    MANIFEST_RUN_CLASS_PROBE,
    MANIFEST_RUN_CLASS_RELEASE,
    RUN_CLASS_PROBE,
    RUN_CLASS_RELEASE,
    require_run_manifest,
)
from . import config as cfg
from .calibration_receipt import RESULTS, TEST_FIELDS, TEST_NAMES, artefact_rows, reject_nonfinite
from . import candidates as roster
from . import (
    dip_cause, dr4_binary, dza_runlist, esa_nss, event_log, fetch_esa, fetch_routed, literature_mappings as lm,
    novelty, scan_law, shortlist_scope, tier_evidence, tiers,
)
from .events import MEASURED_ANGLE, OUTPUTS as EVENT_OUTPUTS
from .ai_review import COHORTS, VERDICTS, source_id
from .columns_doc import column_document


CANDIDATES = "01_candidates_v1.csv"
NON_FIXED_REASON = "not in fixed withdrawn roster (non-fixed run-list source)"
PERIODS = "02_period_sources_v1.csv"
TRANSITS = "13_event_transits_v1.csv"
TESTS = "14_artefact_tests_v1.csv"
CLASSES_PARQUET = "classes.parquet"
DR4_BINARY = Path("ai_review") / dr4_binary.OUT_FILE
# Rule 28: Verbatim copier schema subset of cat1/tiers.py:TIERS_COLUMNS (docs/design/TIER_DISPOSITION_DESIGN.md s1;
# no external literature source found, checked 2026-12-08; internal pipeline schema chosen after seeing DR4 layout).
CLASSES_PARQUET_COLUMNS = (
    "source_id", "in_fixed", "in_v21", "in_v1_delta",
    "candidate_class", "class_reason",
    "event_sign", "sign_source", "detector_sign", "detector_sign_source",
    "legacy_note_sign", "measured_sign", "claim_sign_disagreement",
    "tier_a_sign_disagreement", "sign_disagreement_reason",
)
CLASSES_SCHEMA = pa.schema([
    pa.field(name, tiers.TIERS_COLUMNS[name][0], nullable=True, metadata={"unit": tiers.TIERS_COLUMNS[name][1]})
    for name in CLASSES_PARQUET_COLUMNS
])
_HEX64 = re.compile(r"[0-9a-f]{64}")
OLD_FILES = {
    "01": roster.OLD_ROSTER_FILES["01"],
    "02": roster.OLD_ROSTER_FILES["02"],
    "09": "09_external_novelty_audit_v4.csv",
    "11": "11_release_qa_occurrence_and_provenance_v4.json",
    "12": roster.OLD_ROSTER_FILES["12C"],
}
BANDS = ("g", "bp", "rp")
MARK_BASES = ("WINDOW_ALL", "WINDOW_TOP_N", "WINDOW_FEWER", "CAMPAIGN_TRANSIT_LIST",
              "REPLAYED_DETECTOR_MARKS", "NONE")
NEIGHBOUR_RADIUS_ARCSEC = 5.0
PERIOD_TOLERANCE = 0.01
# Compare the longer period to the shorter one, so inverse ratios are implicit.
SIMPLE_RATIOS = (1, 2, 3)
NSS = "nss_two_body_orbit"
RVS = "rvs_two_body_orbit"
VEB = "vari_eclipsing_binary"


@dataclass(frozen=True)
class PeriodFormula:
    numerator: str | int
    divisors: tuple[str, ...] = ()

    def evaluate(self, entry):
        value = entry[self.numerator] if isinstance(self.numerator, str) else self.numerator
        if value is not None:
            for divisor in self.divisors:
                value /= entry[divisor]
        return value

    def markdown(self):
        expression = str(self.numerator)
        for i, divisor in enumerate(self.divisors):
            left = f"({expression})" if i else expression
            expression = f"{left} / {divisor}"
        return f"`{expression}`"


@dataclass(frozen=True)
class PeriodQuantity:
    value_field: str
    period: PeriodFormula
    error: PeriodFormula
    reject_subnormal: bool = False

    @property
    def fields(self):
        return self.value_field, f"{self.value_field}_error"

    @property
    def eligibility(self):
        extra = " that is not subnormal" if self.reject_subnormal else ""
        return f"Published finite positive `{self.value_field}`{extra}"

    def convert(self, entry, product):
        value_field, error_field = self.fields
        value, error = entry[value_field], entry[error_field]
        context = f"{entry['source_id']}: {product}"
        if error is not None and (not math.isfinite(error) or error < 0):
            raise ValueError(f"{context}: invalid {error_field} (must be finite and nonnegative)")
        if value is None:
            return None, None
        if not math.isfinite(value) or value <= 0:
            raise ValueError(f"{context}: invalid {value_field} (must be finite and positive)")
        if self.reject_subnormal and value < sys.float_info.min:
            raise ValueError(f"{context}: subnormal {value_field}")
        period, period_error = self.period.evaluate(entry), self.error.evaluate(entry)
        if not math.isfinite(period) or (period_error is not None and not math.isfinite(period_error)):
            raise ValueError(f"{context}: nonfinite converted period or period error")
        return period, period_error


@dataclass(frozen=True)
class PeriodProduct:
    identifier: str
    stem: str
    quantity: PeriodQuantity
    solution_type_field: str | None = None
    solution_type_label: str | None = None
    optional_solution_id: bool = False
    conditional_on_registration: bool = False

    @property
    def fields(self):
        return self.quantity.fields + ((self.solution_type_field,) if self.solution_type_field else ())

    @property
    def eligibility(self):
        extra = ", regardless of `solution_type`" if self.solution_type_field else ""
        return self.quantity.eligibility + extra


PUBLISHED_PERIOD = PeriodQuantity("period", PeriodFormula("period"), PeriodFormula("period_error"))
# Divide twice rather than squaring the frequency, which can underflow to zero before division.
INVERSE_FREQUENCY = PeriodQuantity("frequency", PeriodFormula(1, ("frequency",)),
                                   PeriodFormula("frequency_error", ("frequency", "frequency")),
                                   reject_subnormal=True)

# ESA product names in precedence order. Only staged, checksum-matched products can supply rows.
PERIOD_PRODUCTS = {
    "NssTwoBodyOrbit": PeriodProduct(NSS, "nss", PUBLISHED_PERIOD, solution_type_field="solution_type"),
    "RvsTwoBodyOrbit": PeriodProduct(RVS, "rvs_orbit", PUBLISHED_PERIOD, conditional_on_registration=True),
    "VariEclipsingBinary": PeriodProduct(VEB, "veb", INVERSE_FREQUENCY,
                                        solution_type_label="photometric frequency", optional_solution_id=True),
}
PERIOD_UNAVAILABLE = (cfg.FAILED, "NOT_AVAILABLE")
PERIOD_TIE_BREAK = {
    "period_error_d": "smallest period error",
    "period_d": "shortest period",
    "solution_id": "smallest `solution_id`",
    "solution_type": "lexicographically first `solution_type`",
}
CROSSMATCH = {
    "STRICTLY_NOVEL_UNCATALOGUED": "NO_QUALIFYING_MATCH_IN_AUDIT",
    "NOVEL_IN_VSX_TNS_ZTF_CORROBORATED": "OTHER_CATALOGUE_MATCH_NOT_VSX_OR_TNS",
    "KNOWN_IN_VSX_OR_TNS": "VSX_OR_TNS_MATCH",
    "AUDIT_INCOMPLETE": "AUDIT_INCOMPLETE",
    "KNOWN_POSITIVE_CONTROL": "KNOWN_POSITIVE_CONTROL",
    "KNOWN_BLIND_EXOPLANET_RECOVERY": "KNOWN_EXOPLANET_CONTROL",
}
PRIOR_NOTE = {
    "PRE_DR4_ZENODO_PRIOR_ART_CITED": "PRE_DR4_DEPOSIT_CITED",
    "CONCURRENT_SAME_DAY_DEPOSIT_CITED": "SAME_DAY_DEPOSIT_CITED",
    "ZERO_PRIOR_ZENODO_OR_ARXIV_OVERLAP": "NO_SPECIAL_DEPOSIT_TAG_IN_OLD_EXPORT",
}
AUDIT_FLAGS = ("vsx_any", "chen2020_ztf", "asassn", "dr3_veb", "ogle", "simbad_any")
FORBIDDEN = re.compile(r"\b(?:gold|silver|certified|verified|discovery)\b", re.I)
# The wording rule covers labels the builder writes. Reasons, names, DOIs and diagnostics come from other
# steps or from outside and may use these words in their ordinary sense ("No verified Horizons position").
LABEL_SUFFIXES = ("_class", "_status", "_basis", "_cohort", "_source", "_type", "_origin")
EXTERNAL_TEXT = {"repo_screen_nearest", "historical_deposit_references", "conflicts_json",
                 "decision_values_json", "details_json", "solution_type", "period_solution_type"}


def label_column(name):
    return name == "class_reason" or (name.endswith(LABEL_SUFFIXES) and name not in EXTERNAL_TEXT)
ID = ("decimal int64", "Gaia DR4 source identifier.")
TIME = f"d, {cfg.TIME_SCALE}"
PERIOD_MEANING = (
    "Period of the named Gaia DR4 product. A DR4 solution period does not establish that the marked dip "
    "repeats with that period."
)
ESA_ASTROMETRY = {
    "ra_icrs_deg": ("deg", "ICRS right ascension.", "esa/source.ra"),
    "dec_icrs_deg": ("deg", "ICRS declination.", "esa/source.dec"),
    "ref_epoch": ("Julian year, TCB", "Reference epoch of the coordinates.", "esa/source.ref_epoch"),
    "phot_g_mean_mag": ("mag", "Gaia mean G magnitude.", "esa/source.phot_g_mean_mag"),
    "bp_rp": ("mag", "Gaia BP minus RP colour.", "esa/source.bp_rp"),
}
PERIOD_COLUMNS = {
    "period_d": ("d", PERIOD_MEANING, "Named period product in Table 02"),
    "period_error_d": ("d", "Published or propagated one-standard-deviation error.", "Named period product"),
    "period_source": ("", "ESA period product identifier: " + ", ".join(
        f"`{rule.identifier}` ({name})" for name, rule in PERIOD_PRODUCTS.items()) + ".", "Table 02"),
    "period_missing_reason": ("", "Why the period or its error is empty. For a selected period, also records "
                              "any unavailable higher-ranked receipts for that source.", "Table builder and esa/log"),
}
NOVELTY_COLUMNS = {
    "novelty_status": ("", "Novelty audit result. KNOWN_VARIABLE, KNOWN_OBJECT_NOT_VARIABLE or NO_MATCH. "
                       "Empty if checks are incomplete and none establishes a variable designation.", "novelty/sources"),
    "novelty_missing_reason": ("", "Why any part of the novelty audit is missing, even if another check found "
                              "variable evidence.", "novelty/sources"),
    "novelty_notes": ("", "Descriptive notes on positional ambiguity, VSX variability flags 1/2/3, SIMBAD "
                      "young-star context codes, blank main type, or candidate type tokens. Does not affect "
                      "novelty_status or coverage.", "novelty/sources"),
    "novelty_vsx_n_matches": ("count", f"Retained cone matches in {novelty.CATALOGUES[novelty.VSX]}. "
                              "Zero only after a completed check.", "novelty/sources"),
    "novelty_vsx_missing_reason": ("", f"Why the {novelty.CATALOGUES[novelty.VSX]} match count is empty.", "novelty/sources"),
    "novelty_vsx_n_usable": ("count", "Descriptive count of bidirectionally unique (1:1) VSX associations. Zero when ambiguous.", "novelty/sources"),
    "novelty_vsx_ambiguous": ("boolean", "Descriptive flag: True when VSX positional association is non-unique (forward or reverse count > 1).", "novelty/sources"),
    "novelty_vsx_n_ambiguous": ("count", "Descriptive count of non-unique (ambiguous) VSX cone associations.", "novelty/sources"),
    "novelty_vsx_n_flag0": ("count", "Descriptive count of retained VSX matches with variability_flag=0 (Variable).", "novelty/sources"),
    "novelty_vsx_n_flag1": ("count", "Descriptive count of retained VSX matches with variability_flag=1 (Suspected variable).", "novelty/sources"),
    "novelty_vsx_n_flag2": ("count", "Descriptive count of retained VSX matches with variability_flag=2 (Constant or non-existent).", "novelty/sources"),
    "novelty_vsx_n_flag3": ("count", "Descriptive count of retained VSX matches with variability_flag=3 (Possible duplicate).", "novelty/sources"),
    "novelty_vsx_n_usable_flag0": ("count", "Descriptive count of 1:1 VSX associations with variability_flag=0 (Variable).", "novelty/sources"),
    "novelty_vsx_n_usable_flag1": ("count", "Descriptive count of 1:1 VSX associations with variability_flag=1 (Suspected variable).", "novelty/sources"),
    "novelty_vsx_n_usable_flag2": ("count", "Descriptive count of 1:1 VSX associations with variability_flag=2 (Constant or non-existent).", "novelty/sources"),
    "novelty_vsx_n_usable_flag3": ("count", "Descriptive count of 1:1 VSX associations with variability_flag=3 (Possible duplicate).", "novelty/sources"),
    "novelty_simbad_n_matches": ("count", f"Retained cone matches in {novelty.CATALOGUES[novelty.SIMBAD]}. "
                                 "Zero only after a completed check.", "novelty/sources"),
    "novelty_simbad_missing_reason": ("", f"Why the {novelty.CATALOGUES[novelty.SIMBAD]} match count is empty.", "novelty/sources"),
    "novelty_simbad_n_usable": ("count", "Descriptive count of bidirectionally unique (1:1) SIMBAD associations. Zero when ambiguous.", "novelty/sources"),
    "novelty_simbad_ambiguous": ("boolean", "Descriptive flag: True when SIMBAD positional association is non-unique (forward or reverse count > 1).", "novelty/sources"),
    "novelty_simbad_n_ambiguous": ("count", "Descriptive count of non-unique (ambiguous) SIMBAD cone associations.", "novelty/sources"),
    "novelty_simbad_n_variable": ("count", "Retained SIMBAD matches with a preregistered AVS variable-star code (including Or*).", "novelty/sources"),
    "novelty_simbad_n_usable_variable": ("count", "Descriptive count of 1:1 SIMBAD associations with a preregistered AVS variable-star code.", "novelty/sources"),
    "novelty_simbad_n_usable_yso": ("count", "Descriptive count of 1:1 SIMBAD associations carrying a young-star context code (Y*O, TT*, Or*, Ae*).", "novelty/sources"),
    "novelty_simbad_n_usable_non_variable": ("count", "Descriptive count of 1:1 SIMBAD associations without a preregistered AVS variable-star code.", "novelty/sources"),
    "novelty_dr4_veb_n_matches": ("count", f"Matches in {novelty.CATALOGUES[novelty.DR4]}. "
                                  "Zero only after a completed check.", "novelty/sources"),
    "novelty_dr4_veb_missing_reason": ("", f"Why the {novelty.CATALOGUES[novelty.DR4]} match count is empty.", "novelty/sources"),
}
# Owner NOVREP = (a), 2026-12-10 (research/owner_answer_20261210_page_g_rennen.txt): descriptive "also reported in"
# columns from the dated tools/also_reported.py scan. They never change candidate_class, novelty_status or any
# threshold, and the blind self-review kit never reads them (tests/test_also_reported.py).
ALSO_REPORTED_MATCHES = ("ID", "POSITION")
ALSO_REPORTED_SCAN_COLUMNS = ("source_id", "also_reported_in", "also_reported_match")
ALSO_REPORTED_NOT_SUPPLIED = "competitor scan (tools/also_reported.py) not supplied to this table build"
ALSO_REPORTED_ENTRY = re.compile(r"zenodo:[0-9]+ \([0-9]{4}-[0-9]{2}-[0-9]{2}\)")
ALSO_REPORTED_SCAN_UTC = re.compile(r"[0-9]{8}T[0-9]{6}Z")  # tools/also_reported.py write_result stamp
ALSO_REPORTED_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")  # sidecar snapshot_date (tools/also_reported.py scan)
# Rule 28 (FP13, result-relevant: refuses a RELEASE scan, r619 L2). Release run-list freeze date 2026-12-07.
# Opened sources (2026-12-10): cat1/dza_runlist.py:27-31 "The private ctxdata/runlist_20261207.parquet snapshot",
# RUNLIST_NAMES {"runlist_20261207.parquet", ...} pinned by RUNLIST_SHA256; cloud/seed_run.py RUNLIST_URI
# .../v1_release/inputs/runlist_20261207.parquet. A RELEASE scan of a snapshot retrieved before this date is refused.
# A maximum age of the snapshot against the build date: no source found (search 2026-12-10 of docs/, research/ and
# the owner answers for a staleness limit of the competitor scan); none is set, the snapshot date is disclosed in
# tables/summary.json (also_reported_as_of, also_reported_statement) instead. Chosen after seeing DR4 data.
ALSO_REPORTED_RUNLIST_FREEZE = "2026-12-07"
ALSO_REPORTED_COLUMNS = {
    "also_reported_in": ("", "Descriptive only. Semicolon list of other groups' Zenodo deposits whose result or "
                         "candidate tables list this source, as `zenodo:<record> (<publication date>)`, oldest first. "
                         "Empty when none was found in the external snapshot retrieved on tables/summary.json also_reported_as_of "
                         "(earliest record retrieval date, not the scan run date), "
                         "or when also_reported_missing_reason is set. An entry is "
                         "not a confirmation and changes no class, novelty status or threshold.",
                         "tools/also_reported.py dated scan of v1_release/archival/extscan_<date>"),
    "also_reported_match": ("", "Descriptive only. One value per also_reported_in entry, same order: ID for an "
                            "exact int64 source_id match, POSITION for a spherical match within 1.0 arcsec "
                            "without an ID match (no epoch propagation; unique run-list source only).",
                            "tools/also_reported.py dated scan"),
    "also_reported_missing_reason": ("", "Why also_reported_in is empty without a completed scan. Empty when the "
                                     "scan was supplied.", "cat1/tables.py"),
}
WITHDRAWN_DISPOSITION_COLUMNS = {
    roster.DISPOSITION_FIELDS[0]: ("boolean", "True when a Tier C hold source also has a different "
                                    "withdrawn Table 12 disposition. Does not affect membership or class.",
                                    "candidates/candidates, checked against withdrawn Table 12"),
    roster.DISPOSITION_FIELDS[1]: ("none", "Conflicting withdrawn Table 12 dispositions. Empty if no conflict.",
                                    "candidates/candidates, checked against withdrawn Table 12"),
}

# Each value is (unit, meaning, provenance). The order is the CSV header order.
COLUMNS = {
    CANDIDATES: {
        "source_id": (*ID, "candidates/candidates or tiers/tiers"),
        "in_fixed": ("boolean", tiers.TIERS_COLUMNS["in_fixed"][2], "tiers/tiers"),
        "in_v21": ("boolean", tiers.TIERS_COLUMNS["in_v21"][2], "tiers/tiers"),
        "in_v1_delta": ("boolean", tiers.TIERS_COLUMNS["in_v1_delta"][2], "tiers/tiers"),
        "old_table": ("", "Withdrawn origin, 01, 02 or 12C (Table 12 Tier C hold). Empty for non-fixed run-list sources. Descriptive only.", "Old Tables 01, 02 and 12"),
        **WITHDRAWN_DISPOSITION_COLUMNS,
        "candidate_class": ("", "Class copied verbatim from verified tiers/tiers.parquet.", "tiers/tiers"),
        "class_reason": ("", "Reason copied verbatim from verified tiers/tiers.parquet.", "tiers/tiers"),
        **ESA_ASTROMETRY,
        "astrometry_missing_reason": ("", "Field-level reasons for absent coordinates or source photometry.", "esa/source"),
        "n_transits": ("count", "All transit rows, including invalid photometry.", "events/sources"),
        "n_marked_transits": ("count", "Transits selected by the event rules.", "events/sources"),
        "mark_basis": ("", "WINDOW_ALL selects all eligible in-window transits. WINDOW_TOP_N pins uniquely matched "
                       "endpoints only for detector windows and ranks the remaining transits by G flux in the event "
                       "direction. WINDOW_FEWER records a shortfall. CAMPAIGN_TRANSIT_LIST uses explicit "
                       "IDs, including Pool H. REPLAYED_DETECTOR_MARKS takes precedence when verified marking "
                       "can be replayed. NONE means no marking rule could be applied.", "events/sources"),
        "n_distinct_scans": ("count", "Rotation groups containing a marked transit.", "events/sources"),
        "n_episodes": ("count", "Marked episodes separated by at least one valid unmarked transit.", "events/sources"),
        "recurrence": ("none", "REPEATED for two or more episodes, ONE_EPISODE for one, null for no marks.", "events/sources"),
        "single_scan_event": ("", "True exactly when one rotation group was marked. Empty without marked transits.", "events/sources"),
        "t_first_event": (TIME, "G time of first marked transit.", "events/sources.t_first_marked"),
        "t_last_event": (TIME, "G time of last marked transit.", "events/sources.t_last_marked"),
        "event_span_days": ("d, difference of BJD(TCB) times", "Last minus first marked G time, not event duration.", "events/sources"),
        **{
            f"{band}_{key}": ("fraction", meaning, "events/sources")
            for band in BANDS for key, meaning in (
                ("event_depth", "Inverse-variance weighted relative depth in this band."),
                ("event_depth_error", "Error of the weighted relative depth in this band."),
            )
        },
        "event_missing_reason": ("", "Field-level reasons for absent timing, depth or other-dip count.", "events/sources"),
        **{
            f"{name}_{key}": ("", meaning, "tests/tests")
            for i, name in enumerate(TEST_NAMES, 1) for key, meaning in (
                ("result", "PASSED, FAILED, NOT_TESTABLE or NOT_CALIBRATED."
                 if i in (1, 4, 5, 6) else "PASSED, FAILED or NOT_TESTABLE."
                 + (" Finite paired epoch astrometry is required for a clean transit." if name == "neighbour" else "")),
                ("reason", "Reason for the test result."),
            )
        },
        "n_tests_passed": ("count", "Number of PASSED results across active tests only.", "tests/tests"),
        "n_other_dip_transits": ("count", "Other dips counted under the preregistration, outside the marked window.", "events/sources"),
        **PERIOD_COLUMNS,
        "period_solution_type": ("", "Published solution type of the selected NssTwoBodyOrbit period. "
                                 "Empty for other products or if not published.", "Table 02"),
        "brightest_neighbour_source_id": ("decimal int64", "Brightest non-target DR4 field source within 5 arcsec, by mean G.", "esa/field from verified ESA bucket"),
        "brightest_neighbour_sep_arcsec": ("arcsec", "Separation from the catalogue coordinates, without propagation to the event epoch.", "DR4 field and esa/source"),
        "brightest_neighbour_delta_g": ("mag", "Neighbour mean G minus candidate mean G.", "DR4 field and esa/source"),
        "n_neighbours_5arcsec": ("count", "Distinct non-target DR4 field sources within 5 arcsec.", "DR4 field and esa/source"),
        "neighbour_missing_reason": ("", "Why the count or brightest-neighbour metadata are empty.", "DR4 field and esa/source"),
        "old_candidate_cohort": ("", "Historical routing label, not a physical class. "
                                 "`multiple_historical_cohorts` means the admitted Tier C source has "
                                 "more than one routing label in withdrawn Table 12. See glossary.",
                                 "Old Tables 01, 02 and 12"),
        "ai_review_status": ("", "AI_REVIEW_PASSED only for a documented Tier A pair in the same historical review. Otherwise reports which verdicts exist.", "Old Tables 09 and 12"),
        "ai_review_basis": ("", "Provenance and scope of the historical verdicts or reason no pair is reported.", "Old Tables 09 and 12"),
        **NOVELTY_COLUMNS,
        **ALSO_REPORTED_COLUMNS,
        "historical_crossmatch_status": ("", "Historical audit only, not the live result or a literature priority statement.", "Old Table 01"),
        "historical_crossmatch_generated_utc": ("UTC", "Generation time of the historical audit, not the date of every underlying catalogue.", "Old Table 11"),
        "historical_crossmatch_radius_arcsec": ("arcsec", "Cone used by the old audit.", "Old Table 11"),
        "historical_vsx_mirror_date": ("date", "Date of the VSX mirror named in the audit. Live checks were limited.", "Old Table 11"),
        **{
            f"historical_match_{name}": ("", "Whether this specific field recorded a match in the old audit.", "Old Table 01")
            for name in AUDIT_FLAGS
        },
        "historical_deposit_note_status": ("", "Old source-specific deposit tag, not a search result or absence claim.", "Old Table 01"),
        "historical_deposit_references": ("", "DOI and arXiv identifiers cited in the old note, unassessed here. No historical physical claims copied.", "Old Table 01"),
        "historical_crossmatch_missing_reason": ("", "Field-level reasons for absent historical crossmatch or deposit metadata.", "Old Tables 01 and 11"),
    },
    PERIODS: {
        "source_id": (*ID, "Period product"),
        **PERIOD_COLUMNS,
        "solution_id": ("decimal int64", "Gaia solution identifier, when present.", "Named period product"),
        "solution_type": ("", "Published NssTwoBodyOrbit solution type, `photometric frequency` for "
                          "VariEclipsingBinary, or empty for RvsTwoBodyOrbit.", "Named period product"),
        "input_origin": ("", "Checksum-matched ESA bulk product. No TAP or packet periods or errors.", "Named period product"),
        "selected": ("", "True when this reported period was chosen for Table 01.", "Period precedence"),
        "selection_note": ("", "Why the period was or was not chosen.", "Period precedence"),
        "solution_missing_reason": ("", "Field-level reasons for missing solution metadata.", "Named period product"),
        "conflicts_json": ("d for periods, dimensionless for ratios", "Periods from other ESA period products "
                           "differing by over 1 percent and not within 1 percent of a 2:1 or 3:1 ratio.",
                           "Pairwise comparison within source"),
    },
    TRANSITS: {
        "source_id": (*ID, "events/marked"),
        "transit_id": ("decimal int64", "Gaia DR4 crossing identifier.", "events/marked"),
        "scan_index": ("count", "Rotation group index, starting at 1 in time order.", "events/marked"),
        "old_table": ("", "Withdrawn origin, 01, 02 or 12C (Table 12 Tier C hold). Descriptive only.", "candidates/candidates"),
        **WITHDRAWN_DISPOSITION_COLUMNS,
        **dr4_binary.COLUMNS,
        "time_bjd_tcb_minus_2455197_5": (TIME, "G field-of-view time.", "events/marked.g_time"),
        **{
            f"{band}_time_bjd_tcb_minus_2455197_5": (TIME, f"{band.upper()} CCD time.", f"events/marked.{band}_time")
            for band in ("bp", "rp")
        },
        "fov": ("", "Preceding or following field of view, empty if not decoded from the transit ID.", "events/marked"),
        "ccd_row": ("integer", "CCD row, 1 to 7.", "events/marked"),
        "scan_pos_angle_deg": ("deg", "Scan position angle, north through east. See scan_angle_provenance for the method.", "events/marked.scan_pos_angle"),
        "scan_angle_provenance": ("", "commanded_scan_law for a derived commanded angle, or measured_epoch_astrometry for a measured AF1 to AF9 circular mean. Empty if no angle.", "events/marked"),
        "event_log_obmt_rev": ("rev, Gaia OBMT", "AF1 acquisition time decoded from transit_id. Not UTC or BJD(TCB).", "events/marked.transit_id"),
        "event_log_status": ("", "BOUNDED_OVERLAP, POSSIBLE_SPAN_CONTEXT_ONLY, POSSIBLE_OPEN_END_ONLY, NO_OVERLAP, ESA_EVENT_LOG_UNAVAILABLE, or TRANSIT_OBMT_UNAVAILABLE.", "events/marked"),
        "event_log_ids": ("JSON array of event IDs", "Sorted bounded overlaps only (inclusive published OBMT start and end). Empty array means no bounded match. Blank means unavailable.", "ESA DR4 Event Log"),
        "event_log_count": ("count", "Number of IDs in event_log_ids. Blank means unavailable, not zero.", "ESA DR4 Event Log"),
        "event_log_has_fuzzy": ("boolean", "Any bounded overlap has fuzzy=true. Its bounds are not padded. Blank means unavailable.", "ESA DR4 Event Log"),
        "event_log_span_context_ids": ("JSON array of event IDs", "Sorted possible overlaps with inconsistent or unverified UTC spans. Not bounded matches. Blank means unavailable.", "ESA DR4 Event Log"),
        "event_log_has_open_end": ("boolean", "Any row with no end starts at or before the transit. Possible context only. Blank means unavailable.", "ESA DR4 Event Log"),
        "event_log_open_end_ids": ("JSON array of event IDs", f"At most {event_log.OPEN_END_DISPLAY_LIMIT} possible open-ended IDs, newest start first and highest ID first at ties. Blank means unavailable.", "ESA DR4 Event Log"),
        "event_log_open_end_count": ("count", "All possible open-ended rows starting at or before the transit. Blank means unavailable, not zero.", "ESA DR4 Event Log"),
        "event_log_open_end_has_fuzzy": ("boolean", "Any possible open-ended row has fuzzy=true, including outside the ID sample. Blank means unavailable.", "ESA DR4 Event Log"),
        "event_log_open_end_nearest_start_rev": ("rev, Gaia OBMT", "Nearest possible open-ended start at or before the transit. Blank means no such row or unavailable, as distinguished by status and count.", "ESA DR4 Event Log"),
        **{
            f"{band}_{key}": (unit, meaning, "events/marked")
            for band in BANDS for key, unit, meaning in (
                ("flux", "electron/s", "Transit flux in this band."),
                ("flux_error", "electron/s", "Published transit flux error in this band."),
                ("depth", "fraction", "One minus flux divided by the band baseline median."),
                ("depth_error", "fraction", "Larger of the ESA-renormalized relative error and the robust baseline spread."),
                ("depth_error_published", "fraction", "Relative depth error from the published flux error."),
            )
        },
        "n_af_ccds_present": ("count", "AF CCDs with finite flux, as counted by the event step.", "events/marked.n_af_present"),
        "n_af_bit7": ("count", "AF CCDs with finite flux carrying PhotPipe bit 7. Descriptive only.", "events/marked.n_af_bit7"),
        "n_af_ccds_clean": ("count", "AF measurements with finite flux and positive finite error after checking causal photometry and acquisition bits only. Empty if those flags or errors are unavailable.", "events/marked AF arrays"),
        "ccd_status": ("", "Clean if all present AF samples meet the clean rule. Flagged if any do not or cleanliness cannot be assessed. No per-CCD data if no AF samples are present. This is not test 5.", "events/marked AF arrays"),
        "phot_ccd_proc_flags": ("bit mask list", "SM, AF1 to AF9, BP, RP. Semicolon-delimited, null slots empty.", "events/marked"),
        "ccd_acq_flags": ("bit mask list", "SM and AF1 to AF9. Semicolon-delimited, null slots empty.", "events/marked"),
        "transit_acq_flags": ("bit mask", "Transit acquisition flags.", "events/marked"),
        "transit_proc_flags": ("bit mask", "Transit processing flags.", "events/marked"),
        "mark_basis": ("", "How this transit was selected.", "events/marked"),
        "origin": ("", "Verified ESA bucket for candidates. No packet rows are admitted.", "events/marked"),
        "repo_screen_n": ("count", "Repository two-body moving-object screen count, not the classification test.", "moving/moving"),
        "repo_screen_nearest": ("", "Nearest object in the repository screen, when reported.", "moving/moving"),
        "repo_screen_sep_arcsec": ("arcsec", "Separation to the nearest repository-screen object.", "moving/moving"),
        "missing_reason": ("", "Field-level reasons for missing transit values or array slots.", "events/marked and moving/moving"),
        "dip_cause_hint": ("", "Descriptive per-source dip cause hint, repeated on every transit row of the source: "
                           + ", ".join(f"`{x}`" for x in dip_cause.LABELS) + ". Never an input to tests, tiers or "
                           "counts. Empty only while DIP_CAUSE_RULE awaits owner approval. " + dip_cause.README,
                           "cat1/dip_cause.py on dip_features/features.parquet, esa/source and Table 02"),
        "dip_cause_reason": ("", "Step that fired with its values, or the not-decidable code ND-DATA, ND-MISSING "
                             "(features named), ND-CONFLICT or ND-NONE.", "cat1/dip_cause.py"),
    },
    TESTS: {
        "source_id": (*ID, "tests/tests"),
        "test_number": ("integer", "Test number from the preregistration.", "tests/tests"),
        "test_name": ("", "Name of the preregistered artefact test.", "tests/tests"),
        "result": ("", "PASSED, FAILED, NOT_TESTABLE or NOT_CALIBRATED. The last status identifies Test 1B, 4, 5 or 6 outside qualifying Gaia G coverage. Inactive Test 5 can retain a separate diagnostic decision.", "tests/tests"),
        "reason": ("", "Reason for the result.", "tests/tests"),
        "scan_angle_provenance": ("", "Angle origins available to the scan-angle and neighbour tests for valid and marked transits, respectively. Comma-separated measured_epoch_astrometry and/or commanded_scan_law. Empty if not applicable or no angles are available.", "tests/tests.scan_angle_provenance"),
        "decision_values_json": ("test-specific", "All upstream scalar diagnostics keyed by their upstream column names. Null means missing.", "tests/tests"),
        "details_json": ("test-specific", "Structured diagnostics, including Test 1A labels and K1 status, Test 2 scan indices, and Test 6 band eligibility, primary-photometry status and window sharing. JSON null means no structured diagnostics supplied.", "tests/tests.details_json"),
    },
    CLASSES_PARQUET: {
        name: (tiers.TIERS_COLUMNS[name][1], tiers.TIERS_COLUMNS[name][2], "tiers/tiers")
        for name in CLASSES_PARQUET_COLUMNS
    },
    **esa_nss.COLUMNS,
}


def period_pipeline_document():
    lines = [
        "Tables 01 and 02 use only checksum-matched ESA Gaia DR4 products for periods and name the source of each",
        "period. Table 01 uses the first eligible product in the order below. Table 02 lists all eligible periods,",
        "including those not selected for Table 01.", "",
        "| ESA product | Exported identifier | Eligible input | Period in days | Error in days if published |",
        "| --- | --- | --- | --- | --- |",
    ]
    for name, rule in PERIOD_PRODUCTS.items():
        eligibility = rule.eligibility
        if rule.conditional_on_registration:
            eligibility += ", only when the complete product is staged and registered"
        period, error = rule.quantity.period.markdown(), rule.quantity.error.markdown()
        lines.append(f"| {name} | `{rule.identifier}` | {eligibility} | {period} | {error} |")
    criteria = ", then the ".join(PERIOD_TIE_BREAK.values())
    statuses = " or ".join(f"`{status}`" for status in PERIOD_UNAVAILABLE)
    return "\n".join([
        *lines, "",
        fill(f"Within the first eligible product, rows are ranked by the {criteria}. Missing values sort last. "
             "Input row order never decides.", width=104), "",
        fill("Published errors must be finite and nonnegative. The builder rejects invalid published values and "
             "nonfinite converted results. Table 01 reports the published NSS solution type if it selects an NSS "
             "period. The selected period does not decide the class.", width=104), "",
        fill(f"If a higher-ranked receipt is {statuses} for a source, both tables retain its status and reason "
             "in `period_missing_reason` on the selected row even when a lower-ranked product supplies a period. "
             "When no period is selected, Table 01 reports unavailable receipts for all period products.", width=104),
    ])


def period_readme_document():
    products = [name + (" (only if the complete product is staged and registered)"
                        if rule.conditional_on_registration else "")
                for name, rule in PERIOD_PRODUCTS.items()]
    order = ", ".join(products[:-1]) + f", then {products[-1]}"
    return fill("Periods come only from staged, checksum-matched ESA Gaia DR4 products. Each period names its "
                f"source. The precedence order is {order}.", width=104)


PERIOD_DOCS = {"PIPELINE.md": period_pipeline_document, "README_WITHDRAWN.md": period_readme_document}
PERIOD_DOC_START = "<!-- BEGIN GENERATED PERIOD RULE -->"
PERIOD_DOC_END = "<!-- END GENERATED PERIOD RULE -->"


def update_period_document(document, generated):
    start, end = PERIOD_DOC_START + "\n", "\n" + PERIOD_DOC_END
    before, found_start, block = document.partition(start)
    _, found_end, after = block.partition(end)
    if not found_start or not found_end or document.count(start) != 1 or document.count(end) != 1:
        raise ValueError("Expected exactly one generated period-rule block")
    return before + start + generated + end + after


def candidate_audit_columns():
    return """## Candidate audit columns

| Column | Unit | Meaning |
| --- | --- | --- |
| `withdrawn_disposition_conflict` | boolean | True when a Tier C hold source also has a different withdrawn Table 12 disposition. Descriptive only. |
| `withdrawn_disposition_conflict_reason` | none | The conflicting withdrawn Table 12 dispositions. Null if no conflict. |
| `event_sign`, `sign_source` | none | Selected detector sign and provenance (`all57k_detector`, `gcs_detector_v21`, `gcs_detector_v1`, `legacy_note_fallback`, or `old_table_01_default` for old Table 01 without a review packet). Both are null when unmeasured or unresolved. |
| `detector_event_id`, `detector_n_marked` | none, count | Exact campaign reference and its recorded count before recovery. |
| `packet_event_id`, `packet_run`, `packet_directory`, `packet_event_sign`, `packet_n_marked` | none, count for count field | Historical comparison metadata, never used to mark transits. |
| `packet_t_start`, `packet_t_peak`, `packet_t_end` | days, BJD(TCB) minus 2455197.5 | Packet-reported bounds and peak for comparison. |
| `legacy_t_start`, `legacy_t_peak`, `legacy_t_end`, `legacy_time_scale` | days, original scale named per row | Unconverted legacy times and their scale, including full BJD(TDB) where applicable. |
| `legacy_window_file`, `legacy_n_marked`, `legacy_marked_transit_ids` | none, count for count field | Legacy provenance, reported count and exact int64 list. |
| `target_distinct_scans` | count | Per-negative-control assigned scan quota when a window was placed. |
| `target_recurrence` | none | Negative-control joint quota label in controls/sample and controls/results. Null with no placed window. |
| `recurrence` in control results | none | Realised episode label from the rebuilt marks. A mismatch with target_recurrence is not a matched control and cannot count toward Tier A. |
| `scan_pos_angle`, `scan_angle_provenance`, `scan_angle_reason` | angle in degrees north through east | Persisted commanded angle with origin or a missing reason, in both event tables. Shared by AI and training consumers. |
| `g_mag`, `bp_mag`, `rp_mag` | mag | Published epoch magnitudes, used only to look up flux-error coefficients at a baseline magnitude. In events/lightcurve and events/marked. |
| `g_flux_error_renormalized`, `bp_flux_error_renormalized`, `rp_flux_error_renormalized` | electron/s | Published epoch error plus the ESA additional error in quadrature. Null without a usable baseline magnitude or published error. In events/lightcurve and events/marked. |
| `af_flux_error_renormalized` | electron/s | Same correction for each AF1 to AF9 slot, using the ESA Gccd table and the G baseline magnitude. Null slots remain null. In events/lightcurve and events/marked. |
| `xp_ccd_info_flags` | bit mask list | Two epoch photometry flag slots in BP, RP order. Test 6 excludes a band epoch if bit 0 or 1 is set. In events/lightcurve and events/marked. |
| `epoch_blended`, `epoch_multipeak` | boolean | Optional DPAC epoch-astrometry blend indicators for Test 2. Null if unavailable. In events/lightcurve and events/marked. |
| `epoch_al_offset_arcsec` | arcsec | Signed median AF1 to AF9 measured-minus-calculated along-scan position, when both inputs are available. The calculated position is `calc_pos_al_eq75` (DR4 Eq. 75, owner decision PC1 (a)), computed from the epoch row and the source astrometry, because DR4 epoch astrometry has no `calculated_pos_al`. In events/lightcurve and events/marked. |
| `epoch_al_offset_basis` | none | Name of the calculated AL position behind `epoch_al_offset_arcsec`: `calc_pos_al_eq75` (computed by us with DR4 Eq. 75) or `calculated_pos_al` (a DR4 array, when present); empty when the offset is missing. In events/lightcurve and events/marked. |
| `epoch_al_offset_reason` | none | Why `epoch_al_offset_arcsec` is missing (for example `source astrometry for Eq. 75 not staged` or `calc_pos_al_eq75 unavailable: two_parameter_solution`); empty when present. In events/lightcurve and events/marked. |
| `test4_masked` | boolean | In events/marked. Deprecated read-only projection (true iff `test4_mask_result == FAILED`), excluding definite Test 4 masks from event depth while keeping detector identity and timing intact. |
| `g_n_obs` | count | DR4 epoch photometry `g_n_obs` (GDR4 §25.12.1, CCD transits contributing to the transit G flux, 0 to 9). Null if the input file lacks the column. When `CCD_MIN_N_OBS` is set, a transit below it gets `test4_mask_result = FAILED` (reason `LOW_G_N_OBS`) and a null value gives `NOT_TESTABLE`; while it is undecided the column is descriptive only. In events/lightcurve and events/marked. |
| `test4_mask_result`, `test4_mask_reason` | none | Per-transit Test 4 mask outcome (`PASSED`, `FAILED`, `NOT_TESTABLE`) and nonblank reason in events/lightcurve and events/marked. Arrow `nullable=True`; null outcomes read as `NOT_TESTABLE` with a reason, never `PASSED`. |
| `in_window`, `marked`, `baseline` | boolean | Transit selection flags in events/lightcurve and events/marked. `baseline` follows the single C5 preregistered baseline (`mark_basis != NONE`, valid unmarked transit outside padded event window and strictly farther than `BASELINE_GUARD_D = 0.5 d` from every marked transit, with `test4_mask_result != FAILED`; `NOT_TESTABLE` masks enter only the C2 status veto). |
| `photometry_reason`, `af_reason`, `position_reason` | none | Per-transit diagnostic reasons for missing photometry, AF arrays, or propagated coordinates in events/lightcurve and events/marked. |
| `n_af_present`, `af_flux`, `af_flux_error`, `ccd_proc_flags` | count, electron/s, electron/s, bit mask list | Per-transit AF1 to AF9 counts, fluxes, published flux errors, and 20-slot CCD processing flags in events/marked. |
| `events_reason`, `dossier_event_transits_match` | none, boolean | Per-source event reconstruction reasons and dossier marked-set match indicator in events/sources. |
| `uncertain_mark_candidates` | list of structs | Per-source C2 uncertain mark candidates in events/sources (`transit_id`, `veto`, `selection_basis`, `defect`, `reason`), empty list when clean. Arrow `nullable=True`; null reads as a fail-closed veto, never clean. |
| `pre_f5_result`, `pre_f5_reason` | none | Frozen pre-F5 source test outcome (`PASSED`, `FAILED`, `NOT_TESTABLE`, or `NOT_CALIBRATED` for calibrated Tests 4, 5, 6 only; zero Test 1/2/3 `NOT_CALIBRATED`) and nonblank reason in tests/tests (C3 / IF-5). Arrow `nullable=True`; null reads as `NOT_TESTABLE` with a reason. |
| `test4_wide_status`, `test4_wide_reason` | none | FC3 descriptive Test 4 beside-result (`PASSED`, `FAILED`, `NOT_TESTABLE`, or null on non-Test-4 rows) and reason over the wider 46,337 run-list comparison population in tests/tests (owner FC3=(a), 2026-12-08). Never alters frozen Test 4 or tiers. |
| `angle_f_p`, `angle_predicted_depth`, `angle_near_depth`, `angle_near_sigma` | dimensionless | Test 1B harmonic F-test p-value, predicted depth, nearby-angle median depth, and significance in tests/tests. |
| `angle_groups`, `angle_baseline_n`, `angle_near_n` | count | Test 1B scan-angle group, baseline, and nearby-angle transit counts in tests/tests. |
| `bp_marked_n`, `bp_baseline_n`, `rp_marked_n`, `rp_baseline_n` | count | Test 6 usable marked and baseline transit counts in BP and RP in tests/tests. |
| `n_passed_scans`, `n_failed_scans`, `n_not_testable_scans`, `required_unflagged_scans` | count | Scan-level quorum counts for Tests 2, 3, 4, and 5 in tests/tests. |
| `g_time_first` | days, BJD(TCB) minus 2455197.5 | Earliest marked G observation time in a rotation group in tests/scans. |
| `neighbour_result`, `moving_object_result`, `time_cluster_result`, `af_coherence_result` | none | Exact post-coverage per-scan outcomes (`PASSED`, `FAILED`, `NOT_TESTABLE`, `NOT_CALIBRATED`) in tests/scans. Arrow `nullable=True`; null reads as `NOT_TESTABLE` with a reason, never `PASSED`. |
| `neighbour_flagged`, `moving_object_flagged`, `time_cluster_flagged`, `af_coherence_flagged` | boolean | Deprecated read-only projections in tests/scans (`true` for `FAILED`, `false` for `PASSED`, null for `NOT_TESTABLE` or `NOT_CALIBRATED`). |
| `neighbour_reason`, `moving_object_reason`, `time_cluster_reason`, `af_coherence_reason` | none | Nonblank per-scan outcome reasons in tests/scans (never a silent blank). |

## Packet photometry comparison Parquet

| Column | Unit | Meaning |
| --- | --- | --- |
| `run`, `directory`, `event_id` | none | Historical packet identity and event label. |
| `source_id`, `transit_id` | none | Exact int64 source and transit identifiers. |
| `in_packet`, `in_esa` | none | Side presence in the outer join. |
| `status`, `esa_receipt_status`, `reason` | none | Join and difference status, verified lookup status, and explanation. |
| `differences` | none | List of field and reason pairs on matched IDs, empty if identical and null if unpaired. |
| `packet_*_obs_time`, `esa_*_obs_time` | days, BJD(TCB) minus 2455197.5 | G, BP and RP times on each side. |
| `packet_*_flux`, `esa_*_flux`, `packet_*_flux_error`, `esa_*_flux_error` | electron/s | Band flux and its published error on each side. |
| `packet_*_flags`, `esa_*_flags` | bit mask | Exact CCD and XP arrays and transit acquisition and processing masks on each side. |

The JSON summary counts packets, sources, verified lookup gaps, transit comparison statuses, changed fields,
and difference reasons. The same ESA transit may appear once per historical packet for a source.
""".splitlines() + [""]


def read_csv(path, required):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        fields = reader.fieldnames or []
        if not set(required) <= set(fields) or len(set(fields)) != len(fields):
            raise ValueError(f"{path}: unexpected CSV header: {fields}")
        rows = list(reader)
    if any(None in row or None in row.values() for row in rows):
        raise ValueError(f"{path}: malformed CSV row")
    return rows


PRODUCT_SCHEMAS = {
    "candidates/candidates": roster.CANDIDATE_SCHEMA,
    "events/lightcurve": EVENT_OUTPUTS["lightcurve"],
    "events/marked": EVENT_OUTPUTS["marked"],
    "events/sources": EVENT_OUTPUTS["sources"],
    "esa/log": fetch_esa.LOG_SCHEMA,
    **{f"esa/{name}": schema for name, schema in fetch_esa.SCHEMAS.items()},
    "tiers/tiers": tiers.TIERS_SCHEMA,
    "novelty/sources": novelty.SUMMARY_SCHEMA,
    "scan_law/angles": scan_law.ANGLE_SCHEMA,
}


def read_rows(data, product, required, *, ids=("source_id",), extras=False):
    path = data / f"{product}.parquet"
    schema = pq.read_schema(path)
    if len(set(schema.names)) != len(schema.names):
        raise ValueError(f"{product}: duplicate columns")
    expected = (set(required) | set(ids))
    if missing := expected - set(schema.names):
        raise ValueError(f"{product}: missing columns {sorted(missing)}")
    for key in sorted(expected):
        if key in ids:
            if product in PRODUCT_SCHEMAS:
                prod_schema = PRODUCT_SCHEMAS[product]
                if key not in prod_schema.names or prod_schema.field(key).type != pa.int64():
                    raise ValueError(f"{product}.{key}: id column not declared as int64 in producer schema")
            dtype = pa.int64()
        else:
            dtype = input_type(key, product)
        actual = schema.field(key).type
        if key not in ids and dtype == pa.int64() and pa.types.is_integer(actual):
            continue
        if (key not in ids and dtype == pa.list_(pa.int64()) and pa.types.is_list(actual)
                and pa.types.is_integer(actual.value_type)):
            continue
        if actual != dtype:
            raise ValueError(f"{product}.{key}: expected {dtype}, got {schema.field(key).type}")
    return pq.read_table(path, columns=None if extras else sorted(expected)).to_pylist()


def input_type(name, product=None):
    if product is not None:
        schema = PRODUCT_SCHEMAS.get(product)
        if schema is None:
            raise ValueError(f"{product}: no declared producer schema in PRODUCT_SCHEMAS")
        if name not in schema.names:
            raise ValueError(f"{product}.{name}: column not declared in producer schema")
        return schema.field(name).type
    matches = {schema.field(name).type for schema in PRODUCT_SCHEMAS.values() if name in schema.names}
    if len(matches) == 1:
        return next(iter(matches))
    if len(matches) > 1:
        raise ValueError(f"{name}: ambiguous column type across products; pass product=")
    raise ValueError(f"{name}: unknown column; pass product= with a declared producer schema")


def indexed(rows, fields, label):
    result = {}
    for row in rows:
        values = tuple(row[name] for name in fields)
        key = values[0] if len(values) == 1 else values
        if key in result:
            raise ValueError(f"{label}: duplicate key {key}")
        result[key] = row
    return result


def same_keys(rows, expected, label):
    if set(rows) != set(expected):
        missing, extra = set(expected) - set(rows), set(rows) - set(expected)
        raise ValueError(f"{label}: missing {len(missing)} rows, {len(extra)} unexpected rows")


def integer_id(value, label="identifier"):
    try:
        return int(source_id(value))
    except ValueError as exc:
        raise ValueError(f"{label}: {exc}") from exc


def count(value, label):
    if type(value) is not int or value < 0:
        raise ValueError(f"{label}: expected nonnegative integer, got {value!r}")
    return value


def number(value, label):
    if value is None or value == "":
        return None
    if type(value) not in (int, float, str):
        raise ValueError(f"{label}: expected number, got {value!r}")
    result = float(value)
    return result if math.isfinite(result) else None


def json_text(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":"))


def missing_fields(values, reasons, default):
    return "; ".join(f"{key}={reasons.get(key) or default}" for key, value in values.items()
                     if value is None or value == "")


CLASS_EVENT_FIELDS = ("n_distinct_scans", "g_event_depth", "recurrence")


def ai_status(selected, history):
    if selected:
        pair = tuple(selected[key] for key in ("primary_triage_verdict", "blind_secondary_verdict"))
        if pair in (("V4_CERTIFIED", "V4_CERTIFIED"), ("", "")):
            selected = None  # The inherited-catalogue placeholder or an empty pair is not a verdict.
        else:
            return status_from_pair(pair, "old Table 09 selected historical pair")
    if len(history) == 1:
        pair = tuple(history[0][key] for key in ("primary_triage_verdict", "blind_secondary_verdict"))
        return status_from_pair(pair, "only old Table 12 review row for this source")
    if history:
        presence = [any(VERDICTS[row[key]] for row in history) for key in
                    ("primary_triage_verdict", "blind_secondary_verdict")]
        return presence_status(*presence), "multiple old Table 12 reviews, no selected pair in Table 09"
    return "NO_PASS_RECORDED", "no historical pass verdict in the input tables"


def presence_status(primary, secondary):
    if primary and secondary:
        return "BOTH_PASSES_RECORDED"
    if primary:
        return "PRIMARY_ONLY"
    if secondary:
        return "SECONDARY_ONLY"
    return "NO_PASS_RECORDED"


def status_from_pair(pair, origin):
    primary, secondary = (VERDICTS[value] for value in pair)
    status = ("AI_REVIEW_PASSED" if primary == secondary == "TIER_A"
              else presence_status(bool(primary), bool(secondary)))
    return status, f"{origin}; primary={primary or 'not recorded'}; secondary={secondary or 'not recorded'}"


def old_catalog(folder):
    legacy = {}
    common = ("gaia_dr4_source_id", "discovery_cohort")
    extra = ("external_novelty_stratum", "prior_zenodo_arxiv_status", "prior_art_and_audit_note")
    for table in ("01", "02"):
        fields = common + (extra + tuple(f"in_{key}" for key in AUDIT_FLAGS) if table == "01" else ())
        rows = read_csv(folder / OLD_FILES[table], fields)
        for row in rows:
            sid = integer_id(row["gaia_dr4_source_id"])
            if sid in legacy:
                raise ValueError(f"duplicate source in old Tables 01/02: {sid}")
            cohort = row["discovery_cohort"]
            if cohort not in set(COHORTS.values()) | {"diagnostic_or_shallow_probes", "v3_v4_bright_followup"}:
                raise ValueError(f"unknown historical cohort: {cohort!r}")
            row["old_candidate_cohort"] = "dr4_ecl_priority" if cohort == "dr4_eb_crossverified" else cohort
            row["old_table"] = table
            row.update(roster.disposition_fields(None))
            legacy[sid] = row
    fields = ("gaia_dr4_source_id", "primary_triage_verdict", "blind_secondary_verdict")
    selected = {}
    for row in read_csv(folder / OLD_FILES["09"], fields):
        sid = integer_id(row[fields[0]], "old Table 09 source_id")
        if sid in selected:
            raise ValueError(f"old Table 09: duplicate key {sid}")
        selected[sid] = row
    history = defaultdict(list)
    historical = read_csv(folder / OLD_FILES["12"], (*fields, roster.OLD_COHORT, roster.OLD_TIER))
    scope = roster.tier_c_scope(historical)
    for sid, cohort in scope.members.items():
        if sid in legacy:
            raise ValueError("Old Table 12 Tier C sources overlap old Tables 01 and 02")
        legacy[sid] = {"old_table": "12C", "old_candidate_cohort": (
            "dr4_ecl_priority" if cohort == "dr4_eb_crossverified" else cohort),
            **roster.disposition_fields(scope.conflicts.get(sid))}
    for row in historical:
        history[integer_id(row[fields[0]])].append(row)
        if any(row[key] not in VERDICTS for key in fields[1:]):
            raise ValueError("unexpected review verdict in old Table 12")
    with (folder / OLD_FILES["11"]).open(encoding="utf-8-sig") as stream:
        qa = json.load(stream)
    audit = qa["external_novelty_11_catalog_2arcsec"]
    mirror = qa["gaiasd_1156_and_gaiafm_v32_advisory_qa"]["live_aavso_vsx_delta"]["vizier_mirror_fallback"]
    for sid, row in legacy.items():
        row["ai_review_status"], row["ai_review_basis"] = ai_status(selected.get(sid), history[sid])
        row.update(crossmatch_columns(row, audit, mirror))
    return legacy


def crossmatch_columns(row, audit, mirror):
    fields = {
        "historical_crossmatch_status": None,
        "historical_crossmatch_generated_utc": None,
        "historical_crossmatch_radius_arcsec": None,
        "historical_vsx_mirror_date": None,
        **{f"historical_match_{key}": None for key in AUDIT_FLAGS},
        "historical_deposit_note_status": None,
        "historical_deposit_references": None,
    }
    if row["old_table"] != "01":
        origin = "Table 12 Tier C rows" if row["old_table"] == "12C" else "Table 02"
        return fields | {"historical_crossmatch_missing_reason": f"not reported in old {origin}"}
    fields.update(
        historical_crossmatch_status=CROSSMATCH[row["external_novelty_stratum"]] if row["external_novelty_stratum"] else None,
        historical_crossmatch_generated_utc=audit["generated_utc"],
        historical_crossmatch_radius_arcsec=number(audit["radius_arcsec"], "audit radius"),
        historical_vsx_mirror_date=mirror["vizier_mirror_version_date"],
        historical_deposit_note_status=PRIOR_NOTE[row["prior_zenodo_arxiv_status"]] if row["prior_zenodo_arxiv_status"] else None,
    )
    for key in AUDIT_FLAGS:
        fields[f"historical_match_{key}"] = {"True": True, "False": False, "": None}[row[f"in_{key}"]]
    refs = re.findall(r"10\.\d+/[A-Za-z0-9._/-]+|arXiv:\d{4}\.\d+", row["prior_art_and_audit_note"])
    fields["historical_deposit_references"] = "; ".join(dict.fromkeys(ref.rstrip(".") for ref in refs))
    reasons = {"historical_deposit_references": "no DOI or arXiv identifier in old note"}
    return fields | {"historical_crossmatch_missing_reason": missing_fields(fields, reasons, "not recorded in old audit")}


def period_row(sid, product, period, error, solution, kind):
    missing = missing_fields({"solution_id": solution, "solution_type": kind}, {}, "not supplied by this product")
    return {
        "source_id": sid, "period_d": period, "period_error_d": error, "period_source": product,
        "period_missing_reason": None if error is not None else "period error not published in the input",
        "solution_id": solution, "solution_type": kind, "input_origin": "checksum-matched ESA bulk", "selected": False,
        "selection_note": "not first in precedence",
        "solution_missing_reason": missing, "conflicts_json": "[]",
    }


def unavailable_period_receipts(logs, sid, selected_source=None):
    reasons = []
    for name, rule in PERIOD_PRODUCTS.items():
        if rule.identifier == selected_source:
            break
        for receipt in logs[rule.stem, sid]:
            if receipt["status"] in PERIOD_UNAVAILABLE:
                reason = receipt["reason"] or "no reason supplied"
                reasons.append(f"{rule.stem} bucket input unavailable ({name}, {receipt['status']}): {reason}")
    return reasons


def period_inventory(data, candidates, logs, *, admitted=None):
    inventory = defaultdict(list)
    non_fixed_ids = (set(admitted) - set(candidates)) if admitted is not None else set()

    for product, rule in PERIOD_PRODUCTS.items():
        rows = read_rows(data, f"esa/{rule.stem}", rule.fields, ids=("source_id", "solution_id"))
        product_roster = candidates.keys() | {
            sid for (prod, sid) in logs if prod == rule.stem and sid in non_fixed_ids
        }
        fetch_routed.candidate_receipts(data, rule.stem, rows, product_roster, unavailable_statuses=PERIOD_UNAVAILABLE)
        seen = set()
        for entry in rows:
            sid = integer_id(entry["source_id"])
            solution = entry["solution_id"]
            if solution is not None or not rule.optional_solution_id:
                solution = integer_id(solution, "solution_id")
            kind = entry[rule.solution_type_field] if rule.solution_type_field else rule.solution_type_label
            period, error = rule.quantity.convert(entry, product)
            key = (sid, solution, kind, entry[rule.quantity.value_field])
            if key in seen:
                raise ValueError(f"{product}: duplicate period row {key}")
            seen.add(key)
            if period is not None:
                inventory[sid].append(period_row(sid, rule.identifier, period, error, solution, kind))

    selected = {}
    conflicts = 0
    ranks = {rule.identifier: rank for rank, rule in enumerate(PERIOD_PRODUCTS.values())}
    for sid, rows in inventory.items():
        rows.sort(key=lambda row: (ranks[row["period_source"]],
                                   tuple((row[field] is None, row[field]) for field in PERIOD_TIE_BREAK)))
        chosen = selected[sid] = rows[0]
        chosen.update(selected=True, selection_note="first eligible period")
        for row in rows[1:]:
            if row["period_source"] == chosen["period_source"]:
                row["selection_note"] = "ranked after the selected row within this product"
        if failures := unavailable_period_receipts(logs, sid, chosen["period_source"]):
            reason = chosen["period_missing_reason"]
            chosen["period_missing_reason"] = "; ".join(([reason] if reason else []) + failures)
        pairs = [[] for _ in rows]
        for (i, a), (j, b) in combinations(enumerate(rows), 2):
            if a["period_source"] == b["period_source"]:
                continue
            small, large = sorted((a["period_d"], b["period_d"]))
            ratio = large / small
            if any(r * (1 - PERIOD_TOLERANCE) <= ratio <= r * (1 + PERIOD_TOLERANCE) for r in SIMPLE_RATIOS):
                continue
            conflicts += 1
            for pos, other in ((i, b), (j, a)):
                pairs[pos].append({
                    "period_source": other["period_source"], "period_d": other["period_d"],
                    "solution_id": str(other["solution_id"]) if other["solution_id"] is not None else None,
                    "solution_type": other["solution_type"], "long_to_short_ratio": ratio,
                })
        for row, conflicts_for_row in zip(rows, pairs, strict=True):
            row["conflicts_json"] = json_text(conflicts_for_row)
    return inventory, selected, conflicts


FIELD_VALUES = ("ra", "dec", "phot_g_mean_mag")
NEIGHBOUR_VALUES = ("brightest_neighbour_source_id", "brightest_neighbour_sep_arcsec",
                    "brightest_neighbour_delta_g", "n_neighbours_5arcsec")
EVENT_VALUES = tuple(f"{band}_event_depth{suffix}" for band in BANDS for suffix in ("", "_error"))
TRANSIT_VALUES = tuple(f"{band}_{key}" for band in BANDS for key in
                       ("time", "flux", "flux_error", "depth", "depth_error", "depth_error_published"))
FLAGS = ("phot_ccd_proc_flags", "ccd_acq_flags", "transit_acq_flags", "transit_proc_flags")


def field_rows(data, candidates, *, admitted=None):
    esa = defaultdict(list)
    non_fixed_ids = (set(admitted) - set(candidates)) if admitted is not None else set()
    logs = defaultdict(list)
    for row in read_rows(data, "esa/log", ("product", "status", "reason")):
        sid = None if row["source_id"] is None else integer_id(row["source_id"])
        logs[row["product"], sid].append(row)
    field_roster = candidates.keys() | {
        sid for (prod, sid) in logs if prod == "field" and sid in non_fixed_ids
    }
    field = read_rows(data, "esa/field", FIELD_VALUES, ids=("source_id", "target_source_id"))
    fetch_routed.candidate_receipts(data, "field", field, field_roster, id_key="target_source_id")
    for row in field:
        esa[integer_id(row["target_source_id"])].append(row)
    result = {}
    for sid in field_roster:
        if esa[sid]:
            rows, reason = esa[sid], None
        elif any(r["status"] == "EMPTY" for r in logs["field", sid]):
            rows, reason = [], None
        else:
            rows, reason = [], "field data missing"
        indexed(rows, ("source_id",), f"field for {sid}")
        result[sid] = rows, reason
    return result, logs


def sky_separation_arcsec(ra1, dec1, ra2, dec2):
    r1, d1, r2, d2 = map(math.radians, (ra1, dec1, ra2, dec2))
    a = math.sin((d2 - d1) / 2)**2 + math.cos(d1) * math.cos(d2) * math.sin((r2 - r1) / 2)**2
    return math.degrees(2 * math.asin(math.sqrt(min(1, a)))) * 3600


def neighbours(sid, source, field):
    result = dict.fromkeys(NEIGHBOUR_VALUES)
    rows, reason = field
    nearby = []
    if reason is None and (source is None or any(source[key] is None for key in ("ra", "dec"))):
        reason = "candidate coordinates missing"
    if reason is None:
        for row in rows:
            nid = integer_id(row["source_id"])
            if nid == sid:
                continue
            if row["ra"] is None or row["dec"] is None:
                reason = "DR4 field positions incomplete"
                break
            sep = sky_separation_arcsec(source["ra"], source["dec"], row["ra"], row["dec"])
            if sep <= NEIGHBOUR_RADIUS_ARCSEC:
                nearby.append((row["phot_g_mean_mag"], sep, nid))
    if reason is None:
        result["n_neighbours_5arcsec"] = len(nearby)
        if not nearby:
            reason = "none found within 5 arcsec"
        elif any(g is None for g, _, _ in nearby):
            reason = "neighbour G magnitude missing; brightest neighbour not established"
        else:
            g, sep, nid = min(nearby)
            result.update(brightest_neighbour_source_id=nid, brightest_neighbour_sep_arcsec=sep)
            target_g = source["phot_g_mean_mag"]
            if target_g is None:
                reason = "candidate G magnitude missing; delta G unavailable"
            else:
                result["brightest_neighbour_delta_g"] = g - target_g
    return result | {"neighbour_missing_reason": reason}


def ccd_counts(row):
    present = row["n_af_present"]
    flux = row["af_flux"]
    if not flux:
        if present is not None:
            raise ValueError("AF count supplied without AF flux array")
        return None, None, "no per-CCD data", row["af_reason"] or "no per-CCD flux data"
    if len(flux) != 9:
        raise ValueError("af_flux: expected nine AF slots")
    slots = [i for i, f in enumerate(flux) if f is not None]
    if present != len(slots) or any(not math.isfinite(flux[i]) for i in slots):
        raise ValueError("n_af_present disagrees with finite AF fluxes")
    if not slots:
        return 0, 0, "no per-CCD data", None
    errors = row["af_flux_error"]
    phot, acq = (row[key] for key in FLAGS[:2])
    if errors is None or phot is None or acq is None:
        return present, None, "flagged", "AF flags or errors missing"
    if len(errors) != 9:
        raise ValueError("af_flux_error: expected nine AF slots")
    if any(errors[i] is None or math.isnan(errors[i]) or phot[i + 1] is None or acq[i + 1] is None
           for i in slots):
        return present, None, "flagged", "AF flags or errors missing for a CCD with flux"
    phot_mask = sum(1 << bit for bit in cfg.AF_PHOT_CAUSES)
    acq_mask = sum(1 << bit for bit in cfg.AF_ACQ_CAUSES)
    clean = sum(math.isfinite(errors[i]) and errors[i] > 0 and not (phot[i + 1] & phot_mask)
                and not (acq[i + 1] & acq_mask) for i in slots)
    return present, clean, "clean" if clean == present else "flagged", None


def export_transit(row, candidate, moving):
    if row["origin"] != "bucket":
        raise ValueError(f"unexpected transit origin: {row['origin']!r}")
    angle, provenance = row["scan_pos_angle"], row["scan_angle_provenance"]
    if (angle is None and provenance is not None
            or angle is not None and (not math.isfinite(angle) or provenance not in (MEASURED_ANGLE, scan_law.DERIVED))):
        raise ValueError(f"invalid scan angle or provenance for transit {row['transit_id']}")
    if row["mark_basis"] not in MARK_BASES[:-1]:
        raise ValueError(f"unexpected marked-transit basis: {row['mark_basis']!r}")
    if row["fov"] not in (None, 1, 2) or row["ccd_row"] not in range(1, 8):
        raise ValueError(f"invalid field of view or CCD row for transit {row['transit_id']}")
    fields = {key: row[key] for key in TRANSIT_VALUES if not key.endswith("_time")}
    fields.update(
        time_bjd_tcb_minus_2455197_5=row["g_time"],
        bp_time_bjd_tcb_minus_2455197_5=row["bp_time"],
        rp_time_bjd_tcb_minus_2455197_5=row["rp_time"],
        scan_pos_angle_deg=angle,
        scan_angle_provenance=provenance,
        fov={1: "preceding", 2: "following"}.get(row["fov"]),
        transit_acq_flags=row["transit_acq_flags"],
        transit_proc_flags=row["transit_proc_flags"],
        **{key: moving[key] for key in ("repo_screen_n", "repo_screen_nearest", "repo_screen_sep_arcsec")},
    )
    if (row["g_time"] is None or not math.isfinite(row["g_time"])
            or any(row[k] is None or not math.isfinite(row[k]) or row[k] <= 0 for k in ("g_flux", "g_flux_error"))):
        raise ValueError(f"marked transit {row['transit_id']} does not have valid G photometry")
    reasons = {"scan_pos_angle_deg": row["scan_angle_reason"], "scan_angle_provenance": row["scan_angle_reason"],
               "fov": "transit ID does not encode a known field of view"}
    status = row["event_log_status"]
    event_log.validate_annotations(row)
    for key in event_log.COLUMNS:
        value = row[key]
        fields[key] = json_text(value) if isinstance(value, list) else value
        reasons[key] = event_log.OBMT_UNAVAILABLE if key == "event_log_obmt_rev" else status
    if row["event_log_open_end_count"] == 0:
        reasons["event_log_open_end_nearest_start_rev"] = "no possible open-ended rows"
    extra_reasons = []
    for key, size in zip(FLAGS[:2], (12, 10), strict=True):
        values = row[key]
        if values is not None and len(values) != size:
            raise ValueError(f"{key}: expected {size} flag slots")
        fields[key] = None if values is None else ";".join("" if v is None else str(v) for v in values)
        if values is not None and any(v is None for v in values):
            extra_reasons.append(f"{key}=null Gaia flag slots")
        reasons[key] = "Gaia flag array not available"
    present, clean, status, ccd_reason = ccd_counts(row)
    fields.update(n_af_ccds_present=present, n_af_ccds_clean=clean, n_af_bit7=row["n_af_bit7"])
    reasons.update(n_af_ccds_present=ccd_reason, n_af_ccds_clean=ccd_reason,
                   n_af_bit7="Per-CCD photometry or its processing flag is unavailable.")
    for key in ("repo_screen_nearest", "repo_screen_sep_arcsec"):
        reasons[key] = "no object in the repository screen" if fields["repo_screen_n"] == 0 else "repository screen value unavailable"
    reasons["repo_screen_n"] = "repository screen not available"
    reason = missing_fields(fields, reasons, "value absent in upstream photometry or baseline")
    return fields | {
        "source_id": row["source_id"], "transit_id": row["transit_id"], "scan_index": row["scan_index"],
        "old_table": candidate["old_table"] if candidate is not None else None,
        **(
            {key: candidate[key] for key in roster.DISPOSITION_FIELDS}
            if candidate is not None and candidate.get("old_table") is not None
            else {roster.DISPOSITION_FIELDS[0]: None, roster.DISPOSITION_FIELDS[1]: NON_FIXED_REASON}
        ),
        "ccd_row": row["ccd_row"], "ccd_status": status, "mark_basis": row["mark_basis"], "origin": row["origin"],
        "missing_reason": "; ".join(filter(None, [reason, *extra_reasons])),
    }


def event_rows(data, candidates, *, admitted=None, run_class=None, g7_record_path=None):
    from . import moving_objects as mo

    summary = read_rows(data, "events/sources", (*EVENT_VALUES, "n_transits", "n_marked",
                        "n_distinct_scans", "n_episodes", "recurrence", "single_scan_event", "t_first_marked", "t_last_marked",
                        "mark_basis", "n_other_dip_transits", "events_reason"))
    events = indexed(summary, ("source_id",), "events/sources")
    allowed = candidates if admitted is None else admitted
    if not (set(candidates) <= set(events) <= set(allowed)):
        same_keys(events, candidates, "events/sources")
    marked = read_rows(data, "events/marked", (*TRANSIT_VALUES, *FLAGS, "origin", "fov", "ccd_row",
                       "scan_pos_angle", "scan_angle_provenance", "scan_angle_reason", "scan_index", "mark_basis",
                       "n_af_present", "n_af_bit7",
                       "af_flux", "af_flux_error", "af_reason", *event_log.COLUMNS), ids=("source_id", "transit_id"))
    mark_keys = indexed(marked, ("source_id", "transit_id"), "events/marked")
    moving = mo.load_moving_results(
        data,
        run_class=run_class,
        g7_record_path=g7_record_path,
        extra_columns={
            "repo_screen_n": pa.int64(),
            "repo_screen_nearest": pa.string(),
            "repo_screen_sep_arcsec": pa.float64(),
        },
        optional=False,
        require_test_columns=False,
    )
    same_keys(moving, mark_keys, "moving/moving")
    by_id = defaultdict(list)
    transits = []
    for row in sorted(marked, key=lambda x: (x["source_id"], x["g_time"] is None, x["g_time"], x["transit_id"])):
        sid, tid = integer_id(row["source_id"]), integer_id(row["transit_id"], "transit_id")
        if sid not in events:
            raise ValueError(f"marked row contains non-candidate source {sid}")
        by_id[sid].append(row)
        transits.append(export_transit(row, candidates.get(sid), moving[sid, tid]))
    for sid, event in events.items():
        rows = by_id[sid]
        n_scans = count(event["n_distinct_scans"], "n_distinct_scans")
        n_marked = count(event["n_marked"], "n_marked")
        n_episodes = count(event["n_episodes"], "n_episodes")
        times = [r["g_time"] for r in rows]
        expected_scans = tier_evidence.scan_indices(times)
        for row, expected in zip(rows, expected_scans, strict=True):
            if type(row["scan_index"]) is not int or row["scan_index"] != expected:
                raise ValueError(f"{sid}: scan_index does not match the fixed grouping rule")
        scan = expected_scans[-1] if expected_scans else 0
        if (n_marked != len(rows) or n_marked > count(event["n_transits"], "n_transits")
                or not (int(bool(n_scans)) <= n_episodes <= n_scans)
                or event["recurrence"] != ("REPEATED" if n_episodes >= 2 else "ONE_EPISODE" if n_episodes else None)
                or scan != n_scans or event["single_scan_event"] is not ((n_scans == 1) if n_scans else None)
                or event["t_first_marked"] != (times[0] if times else None)
                or event["t_last_marked"] != (times[-1] if times else None)
                or event["mark_basis"] not in MARK_BASES
                or any(r["mark_basis"] != event["mark_basis"] for r in rows)):
            raise ValueError(f"{sid}: inconsistent event summary and marked transits")
    return events, transits


def _non_fixed_historical():
    return {
        "old_candidate_cohort": None,
        "ai_review_status": None,
        "ai_review_basis": NON_FIXED_REASON,
        "historical_crossmatch_status": None,
        "historical_crossmatch_generated_utc": None,
        "historical_crossmatch_radius_arcsec": None,
        "historical_vsx_mirror_date": None,
        **{f"historical_match_{key}": None for key in AUDIT_FLAGS},
        "historical_deposit_note_status": None,
        "historical_deposit_references": None,
        "historical_crossmatch_missing_reason": NON_FIXED_REASON,
    }


NON_FIXED_NOVELTY_REASON = "not covered by novelty_source step (non-fixed run-list source)"
NON_FIXED_TIER_B_ACQUISITION_REASON = "not in FC4(a) acquisition roster (non-fixed Tier B)"


def _non_fixed_novelty(reason=NON_FIXED_NOVELTY_REASON):
    row = dict.fromkeys(NOVELTY_COLUMNS)
    for key in novelty.CATALOGUES:
        row[f"novelty_{key}_missing_reason"] = reason
    row["novelty_missing_reason"] = "; ".join(
        f"{novelty.CATALOGUES[key]}: {reason}" for key in novelty.CATALOGUES
    )
    return row


def candidate_row(candidate, tier_row, old, source, field, event, tests, period, logs,
                  *, source_acquired=None, non_fixed_tier_b=False):
    sid = tier_row["source_id"]
    old_table = candidate["old_table"] if candidate is not None else None
    cls, reason = tier_row["candidate_class"], tier_row["class_reason"]
    tiers.validate_class(cls)
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError(f"{sid}: missing class_reason in tiers/tiers.parquet")
    origin_flags = shortlist_scope.origin_record(tier_row)
    if source_acquired is None:
        source_acquired = source is not None or candidate is not None
    astro = {key: source[origin.split(".")[-1]] if source else None
             for key, (_, _, origin) in ESA_ASTROMETRY.items()}
    if source is not None:
        source_reason = "not published in ESA source row"
    elif source_acquired:
        source_reason = "no ESA source row"
    elif non_fixed_tier_b:
        source_reason = NON_FIXED_TIER_B_ACQUISITION_REASON
    else:
        source_reason = "not covered by ESA source step (non-fixed run-list source)"
    astro_reason = missing_fields(astro, {}, source_reason)
    if event is not None:
        first, last = event["t_first_marked"], event["t_last_marked"]
        measured = {key: event[key] for key in (*EVENT_VALUES, "n_other_dip_transits")}
        measured["g_event_depth"] = number(measured["g_event_depth"], "g_event_depth")
        measured.update(t_first_event=first, t_last_event=last, event_span_days=last - first if first is not None else None)
        reasons = {"n_other_dip_transits": "G event depth unavailable" if measured["g_event_depth"] is None
                   else (event["events_reason"] or "not supplied by event step")}
        event_reason = missing_fields(measured, reasons, event["events_reason"] or "not supplied by event step")
        event_meta = dict(
            n_transits=event["n_transits"], n_marked_transits=event["n_marked"], mark_basis=event["mark_basis"],
            n_distinct_scans=event["n_distinct_scans"], single_scan_event=event["single_scan_event"],
            n_episodes=event["n_episodes"], recurrence=event["recurrence"],
        )
    else:
        measured = dict.fromkeys((*EVENT_VALUES, "n_other_dip_transits", "t_first_event", "t_last_event", "event_span_days"))
        event_reason = (NON_FIXED_TIER_B_ACQUISITION_REASON if non_fixed_tier_b
                        else "not covered by events step (non-fixed run-list source)")
        event_meta = dict.fromkeys((
            "n_transits", "n_marked_transits", "mark_basis", "n_distinct_scans",
            "single_scan_event", "n_episodes", "recurrence",
        ))
    if tests is not None:
        test_fields = {f"{test['test_name']}_{key}": test[key] for test in tests.values() for key in ("result", "reason")}
        n_tests_passed = sum(t["result"] == cfg.PASSED for t in tests.values())
    else:
        test_reason = (NON_FIXED_TIER_B_ACQUISITION_REASON if non_fixed_tier_b
                       else "not covered by artefacts step (non-fixed run-list source)")
        test_fields = {
            f"{name}_{key}": (None if key == "result" else test_reason)
            for name in TEST_NAMES for key in ("result", "reason")
        }
        n_tests_passed = None
    if period is None:
        period_fields = dict.fromkeys(PERIOD_COLUMNS)
        has_period_logs = any(logs.get((rule.stem, sid)) for rule in PERIOD_PRODUCTS.values())
        if candidate is None and not has_period_logs:
            period_fields["period_missing_reason"] = (
                NON_FIXED_TIER_B_ACQUISITION_REASON if non_fixed_tier_b
                else "not covered by ESA period tables (non-fixed run-list source)"
            )
        else:
            period_fields["period_missing_reason"] = "; ".join(
                ["no period in supplied products", *unavailable_period_receipts(logs, sid)])
    else:
        period_fields = {key: period[key] for key in PERIOD_COLUMNS}
    period_fields["period_solution_type"] = period["solution_type"] if period and period["period_source"] == NSS else None
    if field is not None:
        neighbour_fields = neighbours(sid, source, field)
    else:
        neighbour_fields = dict.fromkeys(NEIGHBOUR_VALUES) | {
            "neighbour_missing_reason": (
                NON_FIXED_TIER_B_ACQUISITION_REASON if non_fixed_tier_b
                else "not covered by ESA field step (non-fixed run-list source)"
            ),
        }
    if old is not None:
        historical = {k: v for k, v in old.items()
                      if k.startswith(("historical_", "ai_review_")) or k == "old_candidate_cohort"}
    else:
        historical = _non_fixed_historical()
    disp_fields = (
        {key: candidate[key] for key in roster.DISPOSITION_FIELDS}
        if old is not None and candidate is not None
        else {roster.DISPOSITION_FIELDS[0]: None, roster.DISPOSITION_FIELDS[1]: NON_FIXED_REASON}
    )
    return dict(
        source_id=sid, **origin_flags, old_table=old_table, candidate_class=cls, class_reason=reason,
        **disp_fields, **astro, astrometry_missing_reason=astro_reason,
        **event_meta, **measured, event_missing_reason=event_reason, **test_fields,
        n_tests_passed=n_tests_passed, **period_fields, **neighbour_fields, **historical,
    )


def _check_positional_novelty(sid, row, prefix, all_keys, subkeys):
    total, miss = row[f"{prefix}_n_matches"], row[f"{prefix}_missing_reason"]
    usable, ambig, n_ambig = row[f"{prefix}_n_usable"], row[f"{prefix}_ambiguous"], row[f"{prefix}_n_ambiguous"]
    all_subs = [row[f"{prefix}_{key}"] for key in all_keys]
    subs = [row[f"{prefix}_{key}"] for key in subkeys]
    if total is None:
        if not miss or any(v is not None for v in (usable, ambig, n_ambig, *all_subs, *subs)):
            raise ValueError(f"{sid}: inconsistent missing {prefix} novelty fields")
        return True, 0, False, [0] * len(all_keys)
    if (miss is not None or type(total) is not int or total < 0
            or type(usable) is not int or usable < 0
            or type(n_ambig) is not int or n_ambig < 0
            or type(ambig) is not bool
            or any(type(v) is not int or v < 0 for v in (*all_subs, *subs))):
        raise ValueError(f"{sid}: invalid {prefix} novelty counts or types")
    if usable + n_ambig != total or ambig is not (n_ambig > 0):
        raise ValueError(f"{sid}: inconsistent {prefix} usable and ambiguous counts")
    if ambig and (usable != 0 or any(v != 0 for v in subs)):
        raise ValueError(f"{sid}: ambiguous {prefix} association must have zero usable subcounts")
    if usable not in (0, 1) or sum(subs) != usable:
        raise ValueError(f"{sid}: inconsistent {prefix} usable subcounts")
    if sum(all_subs) != total or any(u > a for u, a in zip(subs, all_subs)) or (not ambig and all_subs != subs):
        raise ValueError(f"{sid}: inconsistent {prefix} all-match subcounts")
    return False, total, ambig, all_subs


def _check_simbad_novelty(sid, row):
    prefix = "novelty_simbad"
    total, miss = row[f"{prefix}_n_matches"], row[f"{prefix}_missing_reason"]
    usable, ambig, n_ambig = row[f"{prefix}_n_usable"], row[f"{prefix}_ambiguous"], row[f"{prefix}_n_ambiguous"]
    n_var = row[f"{prefix}_n_variable"]
    u_var, u_yso, u_non_var = (
        row[f"{prefix}_n_usable_variable"],
        row[f"{prefix}_n_usable_yso"],
        row[f"{prefix}_n_usable_non_variable"],
    )
    if total is None:
        if not miss or any(v is not None for v in (usable, ambig, n_ambig, n_var, u_var, u_yso, u_non_var)):
            raise ValueError(f"{sid}: inconsistent missing {prefix} novelty fields")
        return True, 0, False, 0, 0
    if (miss is not None or type(total) is not int or total < 0
            or type(usable) is not int or usable < 0
            or type(n_ambig) is not int or n_ambig < 0
            or type(ambig) is not bool
            or any(type(v) is not int or v < 0 for v in (n_var, u_var, u_yso, u_non_var))):
        raise ValueError(f"{sid}: invalid {prefix} novelty counts or types")
    if usable + n_ambig != total or ambig is not (n_ambig > 0):
        raise ValueError(f"{sid}: inconsistent {prefix} usable and ambiguous counts")
    if ambig and (usable != 0 or any(v != 0 for v in (u_var, u_yso, u_non_var))):
        raise ValueError(f"{sid}: ambiguous {prefix} association must have zero usable subcounts")
    if usable not in (0, 1) or (u_var + u_non_var) != usable or u_yso > usable:
        raise ValueError(f"{sid}: inconsistent {prefix} usable subcounts")
    if not (u_var <= n_var <= total) or (not ambig and n_var != u_var):
        raise ValueError(f"{sid}: inconsistent {prefix} variable counts")
    return False, total, ambig, n_var, u_yso


def novelty_rows(data, candidates, *, admitted=None):
    path = data / "novelty" / "sources.parquet"
    if not path.is_file():
        raise ValueError(f"{path}: missing novelty summary (refusing placeholder)")
    table = pq.read_table(path)
    if table.schema != novelty.SUMMARY_SCHEMA:
        raise ValueError(f"{path}: unexpected or legacy novelty summary schema")
    if table.schema.field("source_id").type != pa.int64():
        raise ValueError(f"{path}: source_id must be signed int64")
    for sid in table["source_id"].to_pylist():
        lm.require_positive_int64(sid, "novelty source_id")
    rows = indexed(table.select(novelty.TABLE_SUMMARY_SCHEMA.names).to_pylist(), ("source_id",), "novelty/sources")
    allowed = candidates if admitted is None else admitted
    if not (set(candidates) <= set(rows) <= set(allowed)):
        same_keys(rows, candidates, "novelty/sources and candidates")
    for sid, row in rows.items():
        vsx_miss, vsx_total, vsx_ambig, (_, vsx_f1, vsx_f2, vsx_f3) = _check_positional_novelty(
            sid, row, "novelty_vsx",
            ("n_flag0", "n_flag1", "n_flag2", "n_flag3"),
            ("n_usable_flag0", "n_usable_flag1", "n_usable_flag2", "n_usable_flag3"),
        )
        sim_miss, sim_total, sim_ambig, sim_var_total, sim_usable_yso = _check_simbad_novelty(sid, row)
        dr4_total, dr4_reason = row["novelty_dr4_veb_n_matches"], row["novelty_dr4_veb_missing_reason"]
        if dr4_total is None:
            if not dr4_reason:
                raise ValueError(f"{sid}: missing dr4_veb novelty count without reason")
            dr4_miss, dr4_n = True, 0
        elif type(dr4_total) is not int or dr4_total < 0 or dr4_reason is not None:
            raise ValueError(f"{sid}: inconsistent dr4_veb novelty count and reason")
        else:
            dr4_miss, dr4_n = False, dr4_total

        status, reason, notes = row["novelty_status"], row["novelty_missing_reason"], row["novelty_notes"]
        incomplete = vsx_miss or sim_miss or dr4_miss
        has_positive = (vsx_total > 0) or (sim_var_total > 0) or (dr4_n > 0)
        has_any_match = (vsx_total > 0) or (sim_total > 0) or (dr4_n > 0)

        expected_reason = "; ".join(
            f"{novelty.CATALOGUES[key]}: {row[f'novelty_{key}_missing_reason']}"
            for key in novelty.CATALOGUES
            if row[f"novelty_{key}_missing_reason"] is not None
        ) or None
        if incomplete:
            if not reason:
                raise ValueError(f"{sid}: missing novelty_missing_reason on incomplete coverage")
            if reason != expected_reason:
                raise ValueError(f"{sid}: novelty_missing_reason does not match per-catalogue missing reasons")
        elif reason is not None:
            raise ValueError(f"{sid}: unexpected novelty_missing_reason on complete coverage")

        if has_positive:
            expected_status = lm.KNOWN_VARIABLE
        elif incomplete:
            expected_status = None
        elif has_any_match:
            expected_status = lm.KNOWN_OBJECT_NOT_VARIABLE
        else:
            expected_status = lm.NO_MATCH
        if status != expected_status:
            raise ValueError(f"{sid}: inconsistent novelty status and coverage")

        required_notes = []
        if vsx_ambig:
            required_notes.append("vsx_association_ambiguous")
        if sim_ambig:
            required_notes.append("simbad_association_ambiguous")
        for count_val, flag_code in ((vsx_f1, 1), (vsx_f2, 2), (vsx_f3, 3)):
            if count_val > 0:
                required_notes.append(lm.VSX_FLAG_REASONS[flag_code])
        if sim_usable_yso > 0:
            required_notes.append("simbad_yso_context:")
        if required_notes and (not notes or any(tok not in notes for tok in required_notes)):
            raise ValueError(f"{sid}: missing required novelty note for ambiguity, VSX flag or YSO context")
    return rows


def also_reported_rows(path, roster, *, runlist_sha256=None):
    """Read a dated tools/also_reported.py result and its JSON sidecar; any inconsistency stops the build.

    With runlist_sha256 (RELEASE builds), the sidecar must name that run list, so a scan of another run list is refused.
    """
    path = Path(path)
    payload = path.read_bytes()
    sidecar = json.loads(path.with_suffix(".json").read_text(encoding="utf-8"))
    if sidecar.get("csv_file") != path.name or sidecar.get("csv_sha256") != hashlib.sha256(payload).hexdigest():
        raise ValueError(f"{path.name}: scan CSV does not match its JSON sidecar")
    if runlist_sha256 is not None and sidecar.get("runlist_sha256") != runlist_sha256:
        raise ValueError(f"{path.name}: scan runlist_sha256 {sidecar.get('runlist_sha256')!r} differs from the "
                         f"verified run list {runlist_sha256}; rerun tools/also_reported.py on the release run list")
    scan_utc = str(sidecar.get("scan_utc"))
    if ALSO_REPORTED_SCAN_UTC.fullmatch(scan_utc) is None:
        raise ValueError(f"{path.name}: sidecar scan_utc {scan_utc!r} is not a YYYYMMDDTHHMMSSZ stamp")
    snapshot_date = str(sidecar.get("snapshot_date"))
    if ALSO_REPORTED_DATE.fullmatch(snapshot_date) is None:
        raise ValueError(f"{path.name}: sidecar snapshot_date {snapshot_date!r} is not a YYYY-MM-DD date; "
                         "rerun tools/also_reported.py")
    if runlist_sha256 is not None and snapshot_date < ALSO_REPORTED_RUNLIST_FREEZE:
        raise ValueError(f"{path.name}: snapshot retrieved {snapshot_date} predates the release run-list freeze "
                         f"{ALSO_REPORTED_RUNLIST_FREEZE}")
    reader = csv.DictReader(payload.decode("utf-8").splitlines())
    if tuple(reader.fieldnames or ()) != ALSO_REPORTED_SCAN_COLUMNS:
        raise ValueError(f"{path.name}: unexpected scan columns")
    rows = {}
    for row in reader:
        sid = integer_id(int(row["source_id"]), "also_reported source_id")
        entries, matches = row["also_reported_in"].split("; "), row["also_reported_match"].split("; ")
        if (sid in rows or sid not in roster or len(entries) != len(matches)
                or not all(ALSO_REPORTED_ENTRY.fullmatch(entry) for entry in entries)
                or not set(matches) <= set(ALSO_REPORTED_MATCHES)):
            raise ValueError(f"{path.name}: invalid, duplicate or off-roster row for {sid}")
        rows[sid] = {"also_reported_in": row["also_reported_in"], "also_reported_match": row["also_reported_match"],
                     "also_reported_missing_reason": None}
    meta = {"file": path.name, "csv_sha256": sidecar["csv_sha256"], "scan_utc": scan_utc,
            "run_date": f"{scan_utc[:4]}-{scan_utc[4:6]}-{scan_utc[6:8]}",
            "as_of": snapshot_date, "snapshot_dir": sidecar.get("snapshot_dir"),
            "runlist_sha256": sidecar.get("runlist_sha256"), "sources": len(rows)}
    return rows, meta


def _also_reported(rows, sid):
    if rows is None:
        return {"also_reported_in": None, "also_reported_match": None,
                "also_reported_missing_reason": ALSO_REPORTED_NOT_SUPPLIED}
    return rows.get(sid, {"also_reported_in": None, "also_reported_match": None,
                          "also_reported_missing_reason": None})


def _period_receipts_complete(logs, sid):
    """True when every ESA period product has a receipt for the source and none is unavailable."""
    receipts = [logs.get((rule.stem, sid), []) for rule in PERIOD_PRODUCTS.values()]
    return all(rows and all(r["status"] not in PERIOD_UNAVAILABLE for r in rows) for rows in receipts)


def dip_cause_columns(data, transits, sources, period_rows, selected, logs):
    """Add the descriptive dip_cause_hint and dip_cause_reason (per source) to every Table 13 row.

    PENDING_OWNER: no feature is read and the reason says the rule is not approved. Otherwise the feature table must
    exist and cover every Table 13 source (fail closed); cat1/dip_cause.py refuses an unapproved reference.
    """
    rule = cfg.DIP_CAUSE_RULE
    if rule.get("status") != dip_cause.APPROVED:
        hints = defaultdict(lambda: {"dip_cause_hint": None, "dip_cause_reason": dip_cause.PENDING_REASON})
    else:
        features = dip_cause.read_features(data)
        if lacking := {r["source_id"] for r in transits} - {int(r["source_id"]) for r in features}:
            raise ValueError(f"{dip_cause.FEATURES_PRODUCT}: no feature row for {len(lacking)} Table 13 source(s)")
        context = {}
        for sid in {int(r["source_id"]) for r in features}:
            complete = _period_receipts_complete(logs, sid)
            eclipse = any(r["period_source"] == VEB or "Eclipsing" in (r["solution_type"] or "")
                          for r in period_rows.get(sid, ()))
            context[sid] = dict(phot_g_mean_mag=(sources.get(sid) or {}).get("phot_g_mean_mag"),
                                period_d=selected[sid]["period_d"] if sid in selected else None,
                                period_unknown=sid not in selected and not complete,
                                eb_solution=True if eclipse else (False if complete else None))
        _, hints = dip_cause.classify(features, context, rule)
    for row in transits:
        hint = hints[row["source_id"]]
        row.update(dip_cause_hint=hint["dip_cause_hint"], dip_cause_reason=hint["dip_cause_reason"])
    return {"status": rule.get("status"), "version": rule.get("version"), "sha256": dip_cause.rule_sha256(rule)}


def build(data, old_tables, _historical_nss=None, *, targets_path=None, g7_record_path=None,
          also_reported_path=None):
    """Validate all inputs and compute table rows and release counts."""
    manifest = require_run_manifest(data)
    if targets_path is not None and manifest["run_class"] == MANIFEST_RUN_CLASS_RELEASE:
        raise ValueError("Target subset (--targets / ESA_FULL_TARGETS) is forbidden for RELEASE runs")
    old = old_catalog(old_tables)
    cand_path = data / "candidates" / "candidates.parquet"
    cand_schema_cols = set(pq.read_schema(cand_path).names) if cand_path.is_file() else set()
    origin_cols = tuple(col for col in roster.ORIGIN_FLAGS if col in cand_schema_cols)
    candidates = indexed(read_rows(data, "candidates/candidates", ("old_table", "event_sign",
                         "packet_run", "packet_directory", *roster.DISPOSITION_FIELDS, *origin_cols)),
                         ("source_id",), "candidates")
    all_cand_ids, fixed_cand_ids = roster.split_roster_ids(list(candidates.values()))
    if targets_path is not None:
        subset = roster.read_target_subset(targets_path, all_cand_ids | old.keys())
        old = {sid: old[sid] for sid in subset if sid in old}
    fixed_candidates = {sid: candidates[sid] for sid in fixed_cand_ids}
    non_fixed_candidates = {sid: candidates[sid] for sid in all_cand_ids - fixed_cand_ids}
    same_keys(fixed_candidates, old, "candidates (in_fixed) and withdrawn Tables 01/02/12C")
    for sid, row in fixed_candidates.items():
        integer_id(sid)
        if row["old_table"] != old[sid]["old_table"]:
            raise ValueError(f"{sid}: candidate old_table does not match old catalogue")
        if any(row[key] != old[sid][key] for key in roster.DISPOSITION_FIELDS):
            raise ValueError(f"{sid}: candidate disposition conflict fields do not match withdrawn Table 12")
    for sid, row in non_fixed_candidates.items():
        integer_id(sid)
        if row["old_table"] is not None:
            raise ValueError(f"{sid}: non-fixed candidate must have null old_table")
        if any(row[key] is not None for key in roster.DISPOSITION_FIELDS):
            raise ValueError(f"{sid}: non-fixed candidate must have null withdrawn disposition fields")
    tiers_pq = data / "tiers/tiers.parquet"
    tiers_sums = data / "tiers/SHA256SUMS"
    tier_rows = tiers.read_verified_classes(tiers_pq, data_root=data, fixed_only=False)
    tiers_sha256sums_sha256 = hashlib.sha256(tiers_sums.read_bytes()).hexdigest()
    tiers_parquet_sha256 = hashlib.sha256(tiers_pq.read_bytes()).hexdigest()
    tiers.read_verified_classes(tiers_pq, data_root=data, fixed_only=False,
                                expected_tiers_sha256sums_sha256=tiers_sha256sums_sha256)
    required_tier_cols = set(CLASSES_PARQUET_COLUMNS)
    for row in tier_rows:
        if not required_tier_cols <= row.keys():
            raise ValueError(f"tiers/tiers.parquet missing columns: {sorted(required_tier_cols - row.keys())}")
        for flag in ("in_fixed", "in_v21", "in_v1_delta", "claim_sign_disagreement"):
            if type(row[flag]) is not bool:
                raise ValueError(f"{row['source_id']}: tiers/tiers.parquet {flag} must be bool")
    admitted_rows = shortlist_scope.select_table01_rows(
        tier_rows, require_sign_columns=True, require_origin_flags=True, label="tiers/tiers.parquet",
    )
    fixed_tier_rows, non_fixed_tier_rows = shortlist_scope.partition_by_origin(admitted_rows)
    all_tiers = {row["source_id"]: row for row in tier_rows}
    admitted_tiers = {row["source_id"]: row for row in admitted_rows}
    fixed_tiers = {row["source_id"]: row for row in fixed_tier_rows}
    non_fixed_ids = {row["source_id"] for row in non_fixed_tier_rows}
    non_fixed_tier_b_ids = {
        row["source_id"] for row in non_fixed_tier_rows
        if row["candidate_class"] in shortlist_scope.TIER_B_CLASSES
    }
    # Seed-roster check: verify all fixed seed rows (CANDIDATE_COUNT) match candidates/candidates.parquet.
    same_keys(fixed_tiers, fixed_candidates, "tiers/tiers (in_fixed) and candidates (in_fixed)")
    if non_fixed_candidates:
        same_keys(all_tiers, candidates, "tiers/tiers and candidates")
        for sid, row in candidates.items():
            if all_tiers[sid]["event_sign"] != row["event_sign"]:
                raise ValueError(f"{sid}: tiers/tiers event_sign disagrees with candidates/candidates")
            for flag in origin_cols:
                if row[flag] is not None and all_tiers[sid][flag] != row[flag]:
                    raise ValueError(f"{sid}: tiers/tiers {flag} disagrees with candidates/candidates")
    else:
        for sid, row in fixed_candidates.items():
            if fixed_tiers[sid]["event_sign"] != row["event_sign"]:
                raise ValueError(f"{sid}: tiers/tiers event_sign disagrees with candidates/candidates")

    full_roster = candidates.keys() | admitted_tiers.keys()
    source_fields = tuple(origin.split(".")[-1] for _, _, origin in ESA_ASTROMETRY.values())
    sources = indexed(read_rows(data, "esa/source", source_fields), ("source_id",), "esa/source")
    if any(integer_id(sid) not in full_roster for sid in sources):
        raise ValueError("esa/source contains a non-candidate")
    fields, logs = field_rows(data, candidates, admitted=full_roster)
    source_roster = candidates.keys() | {
        sid for (prod, sid) in logs if prod == "source" and sid in non_fixed_ids
    }
    fetch_routed.candidate_receipts(data, "source", list(sources.values()), source_roster)
    if non_fixed_ids - candidates.keys():
        test_sids = {row["source_id"] for row in read_rows(data, "tests/tests", ())}
        test_roster = candidates.keys() | (test_sids & non_fixed_ids)
    else:
        test_roster = candidates
    tests, long_tests = artefact_rows(data, test_roster, require_receipt=True)
    run_class = RUN_CLASS_PROBE if manifest["run_class"] == MANIFEST_RUN_CLASS_PROBE else RUN_CLASS_RELEASE
    events, transits = event_rows(
        data, candidates, admitted=full_roster, run_class=run_class, g7_record_path=g7_record_path,
    )
    # Descriptive only (ebcol1): per-source Gaia DR4 binary columns; a transit source without a row fails closed.
    binary = dr4_binary.load(data / DR4_BINARY, {integer_id(row["source_id"]) for row in transits})
    transits = [row | binary[integer_id(row["source_id"])] for row in transits]
    period_rows, selected, conflicts = period_inventory(data, candidates, logs, admitted=full_roster)
    dip_cause_rule = dip_cause_columns(data, transits, sources, period_rows, selected, logs)
    audits = novelty_rows(data, candidates, admitted=full_roster)
    nss_orbits, nss_sources = esa_nss.build(data, candidates)
    also_reported, also_reported_meta = (
        also_reported_rows(also_reported_path, all_tiers.keys() | candidates.keys(),
                           runlist_sha256=(dza_runlist.RUNLIST_SHA256
                                           if manifest["run_class"] == MANIFEST_RUN_CLASS_RELEASE else None))
        if also_reported_path is not None else (None, None))
    classes_rows = [
        {col: row[col] for col in CLASSES_PARQUET_COLUMNS}
        for row in sorted(tier_rows, key=lambda r: r["source_id"])
    ]
    main_rows = [
        candidate_row(
            candidates.get(sid), admitted_tiers[sid], old.get(sid), sources.get(sid), fields.get(sid),
            events.get(sid),
            {i: tests[sid, i] for i in range(1, len(TEST_NAMES) + 1)} if (sid, 1) in tests else None,
            selected.get(sid), logs,
            source_acquired=sid in source_roster,
            non_fixed_tier_b=sid in non_fixed_tier_b_ids,
        ) | (audits[sid] if sid in audits else _non_fixed_novelty(
            NON_FIXED_TIER_B_ACQUISITION_REASON if sid in non_fixed_tier_b_ids else NON_FIXED_NOVELTY_REASON
        )) | _also_reported(also_reported, sid)
        for sid in sorted(admitted_tiers)
    ]
    tables = {
        CANDIDATES: main_rows, PERIODS: [r for sid in sorted(period_rows) for r in period_rows[sid]],
        TRANSITS: transits, TESTS: long_tests,
        esa_nss.ORBITS: nss_orbits, esa_nss.SOURCES: nss_sources,
        CLASSES_PARQUET: classes_rows,
    }
    summary = {
        "measured_error_rate": None,
        "error_rate_statement": "See mr_runs/pass1_gaia/report.json for the blind AI estimate on known-truth controls.",
        "tiers_sha256sums_sha256": tiers_sha256sums_sha256,
        "tiers_parquet_sha256": tiers_parquet_sha256,
        "rows": {name: len(rows) for name, rows in tables.items()},
        "roster_sources": len(candidates),
        "candidate_class": {cls: sum(r["candidate_class"] == cls for r in main_rows) for cls in cfg.CLASSES},
        "old_table": dict(Counter(r["old_table"] for r in main_rows if r["old_table"] is not None)),
        "in_fixed": len(fixed_tiers),
        "in_v21": sum(r["in_v21"] is True for r in tier_rows),
        "in_v1_delta": sum(r["in_v1_delta"] is True for r in tier_rows),
        "non_fixed_evaluated": len(non_fixed_candidates),
        "non_fixed_admitted": len(non_fixed_ids),
        "withdrawn_disposition_conflicts": sum(r[roster.DISPOSITION_FIELDS[0]] is True for r in main_rows),
        "ai_review_status": dict(Counter(r["ai_review_status"] for r in main_rows if r["ai_review_status"] is not None)),
        "test_results": {name: dict(Counter(
            "INACTIVE" if name == "af_coherence" and r["reason"].startswith(cfg.AF_INACTIVE_REASON) else r["result"]
            for r in long_tests if r["test_name"] == name))
                         for name in TEST_NAMES},
        "selected_period_sources": dict(Counter(r["period_source"] for r in selected.values())),
        "period_conflict_pairs": conflicts,
        "period_conflict_sources": sum(any(r["conflicts_json"] != "[]" for r in rows) for rows in period_rows.values()),
        "single_scan_events": sum(r["single_scan_event"] is True for r in main_rows),
        "also_reported_scan": also_reported_meta,
        "also_reported_sources": (None if also_reported is None else
                                  sum(r["also_reported_in"] is not None for r in main_rows)),
        "also_reported_as_of": None if also_reported_meta is None else also_reported_meta["as_of"],
        "also_reported_statement": (
            f"also_reported_in: {ALSO_REPORTED_NOT_SUPPLIED}" if also_reported_meta is None else
            f"also_reported_in: an empty cell means none found in the external snapshot "
            f"{also_reported_meta['snapshot_dir']} retrieved {also_reported_meta['as_of']} "
            f"(scan run {also_reported_meta['run_date']}, {also_reported_meta['file']})"),
        "dip_cause_rule": dip_cause_rule,
        "candidate_coordinate_rows": sum(r["ra_icrs_deg"] is not None and r["dec_icrs_deg"] is not None for r in main_rows),
        **esa_nss.summary(nss_orbits, nss_sources),
        **({"run_class": MANIFEST_RUN_CLASS_PROBE} if manifest["run_class"] == MANIFEST_RUN_CLASS_PROBE else {}),
    }
    return tables, summary


def write_tables(out, tables, summary):
    if any(out.glob("04_*")):
        raise ValueError(f"{out}: contains withdrawn table output. Build into a clean tables directory.")
    if CLASSES_PARQUET not in tables:
        raise ValueError("write_tables requires verified classes.parquet rows copied from tiers/tiers.parquet")
    for pin_key in ("tiers_sha256sums_sha256", "tiers_parquet_sha256"):
        pin_val = summary.get(pin_key)
        if not (isinstance(pin_val, str) and _HEX64.fullmatch(pin_val)):
            raise ValueError(f"write_tables requires valid 64-hex {pin_key} pin in summary")
    out.mkdir(parents=True, exist_ok=True)
    manifest_path = out / "SHA256SUMS"
    # atomic-publication: manifest_path
    with tempfile.TemporaryDirectory(dir=manifest_path.parent) as folder:
        stage = Path(folder)
        for name, rows in tables.items():
            fields = list(COLUMNS[name])
            if any(FORBIDDEN.search(field) for field in fields):
                raise ValueError(f"{name}: prohibited wording in CSV header")
            if name in esa_nss.SCHEMAS:
                esa_nss.write(stage / name, rows, name)
                continue
            if name == CLASSES_PARQUET:
                expected_cols = set(CLASSES_PARQUET_COLUMNS)
                for row in rows:
                    if set(row) != expected_cols:
                        raise ValueError(f"{name}: output row does not match documented columns")
                    tiers.validate_class(row["candidate_class"])
                    for flag in ("in_fixed", "in_v21", "in_v1_delta"):
                        if type(row[flag]) is not bool:
                            raise ValueError(f"{name}: {flag} must be bool for source {row['source_id']}")
                pq.write_table(pa.Table.from_pylist(rows, schema=CLASSES_SCHEMA), stage / CLASSES_PARQUET, compression="zstd")
                continue
            with (stage / name).open("w", encoding="utf-8", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields, lineterminator="\n")
                writer.writeheader()
                for row in rows:
                    if set(row) != set(fields):
                        raise ValueError(f"{name}: output row does not match documented columns")
                    if name == CANDIDATES:
                        tiers.validate_class(row["candidate_class"])
                    if any(FORBIDDEN.search(v) for k, v in row.items() if isinstance(v, str) and label_column(k)):
                        raise ValueError(f"{name}: prohibited wording for source {row['source_id']}")
                    if any(type(v) is float and not math.isfinite(v) for v in row.values()):
                        raise ValueError(f"{name}: nonfinite value for source {row['source_id']}")
                    writer.writerow(row)
        (stage / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n",
                                             encoding="utf-8", newline="\n")
        if summary.get("run_class") == MANIFEST_RUN_CLASS_PROBE:
            write_run_manifest(stage, RUN_CLASS_PROBE, hash_files=True)
        paths = sorted(stage.iterdir())
        sums = "\n".join(f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}" for path in paths)
        manifest = stage / "SHA256SUMS"
        manifest.write_text(sums + "\n", encoding="utf-8", newline="\n")
        for path in paths:
            path.replace(out / path.name)
        manifest.replace(manifest_path)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("data", "old-tables", "write-columns"):
        parser.add_argument(f"--{name}", type=Path)
    parser.add_argument("--write-period-docs", type=Path, metavar="DOCS_DIR",
                        help="regenerate the marked period-rule blocks in PIPELINE.md and README_WITHDRAWN.md")
    parser.add_argument("--nss", type=Path, help="Deprecated. Historical TAP extracts are not used.")
    population = parser.add_mutually_exclusive_group()
    population.add_argument("--expect-old-rows", metavar="01=N,02=M,12C=K",
                            help="fail unless the release holds exactly these counts by withdrawn origin")
    population.add_argument("--expect-withdrawn-roster", action="store_true",
                            help="require the configured production counts by withdrawn origin")
    population.add_argument("--expect-release-roster", action="store_true",
                            help="require the full release run-list roster and withdrawn in_fixed counts")
    parser.add_argument("--targets", help="PROBE only: restrict roster to int64 source_id Parquet")
    parser.add_argument("--g7-record", type=Path, default=None,
                        help="Optional bound G7 in-gap acceptance JSON record for RELEASE runs.")
    parser.add_argument("--also-reported", type=Path, default=None,
                        help="Dated tools/also_reported.py CSV (JSON sidecar next to it); descriptive columns only.")
    args = parser.parse_args(argv)
    inputs = (args.data, args.old_tables)
    if args.write_columns is not None or args.write_period_docs is not None:
        if (args.nss is not None or args.expect_old_rows is not None or args.expect_withdrawn_roster
                or args.expect_release_roster or args.targets is not None or args.g7_record is not None
                or args.also_reported is not None
                or any(value is not None for value in inputs)):
            parser.error("documentation generation does not take build inputs")
        if args.write_period_docs is not None:
            updated = {}
            for name, generate in PERIOD_DOCS.items():
                path = args.write_period_docs / name
                updated[path] = update_period_document(path.read_text(encoding="utf-8"), generate())
            for path, document in updated.items():
                path.write_text(document, encoding="utf-8", newline="\n")
        if args.write_columns is not None:
            args.write_columns.write_text(column_document(), encoding="utf-8", newline="\n")
    elif any(value is None for value in inputs):
        parser.error("--data and --old-tables are required")
    else:
        try:
            targets_path = roster.resolve_targets(args.targets)
        except ValueError as exc:
            parser.error(str(exc))
        if targets_path is not None and (args.expect_withdrawn_roster or args.expect_release_roster):
            parser.error("--targets / ESA_FULL_TARGETS cannot be combined with --expect-withdrawn-roster or --expect-release-roster")
        tables, summary = build(*inputs, targets_path=targets_path, g7_record_path=args.g7_record,
                                also_reported_path=args.also_reported)
        # Seed-roster check: verify withdrawn-origin counts (OLD_CANDIDATE_COUNTS) for the fixed seed candidates.
        expected = cfg.OLD_CANDIDATE_COUNTS if (args.expect_withdrawn_roster or args.expect_release_roster) else None
        if args.expect_old_rows:
            expected = {k: int(v) for k, v in (item.split("=") for item in args.expect_old_rows.split(","))}
        if expected is not None and summary["old_table"] != expected:
            raise ValueError(f"release population {summary['old_table']} differs from expected {expected}")
        if args.expect_release_roster:
            actual_release = {
                "unique": summary["roster_sources"],
                "classes": summary["rows"][CLASSES_PARQUET],
                "in_fixed": summary["in_fixed"],
                "in_v21": summary["in_v21"],
                "in_v1_delta": summary["in_v1_delta"],
            }
            expected_release = {
                "unique": cfg.RUNLIST_UNIQUE_COUNT,
                "classes": cfg.RUNLIST_UNIQUE_COUNT,
                "in_fixed": cfg.CANDIDATE_COUNT,
                "in_v21": cfg.RUNLIST_V21_COUNT,
                "in_v1_delta": cfg.RUNLIST_V1_DELTA_COUNT,
            }
            if actual_release != expected_release:
                raise ValueError(f"release roster {actual_release} differs from expected {expected_release}")
        write_tables(args.data / "tables", tables, summary)
        out = args.data / "novelty"
        out.mkdir(parents=True, exist_ok=True)
        shares = list(novelty.stratified_shares(tables[CANDIDATES]))
        novelty.write_table(out / "shares.parquet", pa.Table.from_pylist(shares, schema=novelty.SHARES_SCHEMA))
