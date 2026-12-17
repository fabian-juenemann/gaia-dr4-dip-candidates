# Release v1.0.0 table columns

This file documents the four core catalogue tables (`01`, `02`, `13`, and `14`) in release v1.0.0 (stage 1). Tables `15_runlist_classes_v1.csv`, `16_two_family_review_1914_v1.csv`, the exploratory shortlist, and `docs/OVERLAPS_1931_20261216.csv` are documented in `docs/COLUMNS_ADDENDUM.md`.

CSV identifiers are exact decimal strings. Reasons use field names where only some values are missing.

Test 4 uses inclusive ESA PHOTO gaps in OBMT, separate ESA flag checks, and a third-party May 2015
mask in all CCD rows and both fields of view for 1D windows or mean G >= 12.5.
Test 5 (AF coherence) is inactive pending K5 and does not count toward `n_tests_passed`.

Light curves come exclusively from complete, checksum-verified ESA Gaia DR4 bulk `EpochPhotometry` files. Per-CCD photometry and epoch astrometry for the artefact tests were retrieved via DZA range reads (the separate early DZA pilot roster is not a release table input).

## `01_candidates_v1.csv`

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `source_id` | decimal int64 | Gaia DR4 source identifier. | candidates/candidates or tiers/tiers |
| `in_fixed` | boolean | True for the fixed candidate roster (4,382 in full release). | tiers/tiers |
| `in_v21` | boolean | True for detector v2.1 run-list members. | tiers/tiers |
| `in_v1_delta` | boolean | True for detector v1-delta run-list members. | tiers/tiers |
| `old_table` | none | Withdrawn origin, 01, 02 or 12C (Table 12 Tier C hold). Empty for non-fixed run-list sources. Descriptive only. | Old Tables 01, 02 and 12 |
| `withdrawn_disposition_conflict` | boolean | True when a Tier C hold source also has a different withdrawn Table 12 disposition. Does not affect membership or class. | candidates/candidates, checked against withdrawn Table 12 |
| `withdrawn_disposition_conflict_reason` | none | Conflicting withdrawn Table 12 dispositions for fixed-roster Tier C sources; empty when a fixed-roster source has no conflict. For non-fixed run-list sources, contains `not in fixed withdrawn roster (non-fixed run-list source)` (and `withdrawn_disposition_conflict` is blank). | candidates/candidates, checked against withdrawn Table 12 |
| `candidate_class` | none | Class copied verbatim from frozen tier assignment. | tiers/tiers |
| `class_reason` | none | Reason copied verbatim from frozen tier assignment. | tiers/tiers |
| `ra_icrs_deg` | deg | ICRS right ascension. | esa/source.ra |
| `dec_icrs_deg` | deg | ICRS declination. | esa/source.dec |
| `ref_epoch` | Julian year, TCB | Reference epoch of the coordinates. | esa/source.ref_epoch |
| `phot_g_mean_mag` | mag | Gaia mean G magnitude. | esa/source.phot_g_mean_mag |
| `bp_rp` | mag | Gaia BP minus RP colour. | esa/source.bp_rp |
| `astrometry_missing_reason` | none | Field-level reasons for absent coordinates or source photometry. | esa/source |
| `n_transits` | count | All transit rows, including invalid photometry. | events/sources |
| `n_marked_transits` | count | Transits selected by the event rules. | events/sources |
| `mark_basis` | none | WINDOW_ALL selects all eligible in-window transits. WINDOW_TOP_N pins uniquely matched endpoints only for detector windows and ranks the remaining transits by G flux in the event direction. WINDOW_FEWER records a shortfall. CAMPAIGN_TRANSIT_LIST uses explicit IDs, including Pool H. REPLAYED_DETECTOR_MARKS takes precedence when verified marking can be replayed. NONE means no marking rule could be applied. | events/sources |
| `n_distinct_scans` | count | Rotation groups containing a marked transit. | events/sources |
| `n_episodes` | count | Marked episodes separated by at least one valid unmarked transit. | events/sources |
| `recurrence` | none | REPEATED for two or more episodes, ONE_EPISODE for one, null for no marks. | events/sources |
| `single_scan_event` | none | True exactly when one rotation group was marked. Empty without marked transits. | events/sources |
| `t_first_event` | d, BJD(TCB) - 2455197.5 | G time of first marked transit. | events/sources.t_first_marked |
| `t_last_event` | d, BJD(TCB) - 2455197.5 | G time of last marked transit. | events/sources.t_last_marked |
| `event_span_days` | d, difference of BJD(TCB) times | Last minus first marked G time, not event duration. | events/sources |
| `g_event_depth` | fraction | Inverse-variance weighted relative depth in this band. | events/sources |
| `g_event_depth_error` | fraction | Error of the weighted relative depth in this band. | events/sources |
| `bp_event_depth` | fraction | Inverse-variance weighted relative depth in this band. | events/sources |
| `bp_event_depth_error` | fraction | Error of the weighted relative depth in this band. | events/sources |
| `rp_event_depth` | fraction | Inverse-variance weighted relative depth in this band. | events/sources |
| `rp_event_depth_error` | fraction | Error of the weighted relative depth in this band. | events/sources |
| `event_missing_reason` | none | Field-level reasons for absent timing, depth or other-dip count. | events/sources |
| `scan_angle_result` | none | Outcome of the custom Test 1B (pending, no vote): `PASSED`, `FAILED`, `NOT_TESTABLE`, or `NOT_CALIBRATED`. Reads `NOT_TESTABLE` even when deciding Test 1A passed. | tests/tests |
| `scan_angle_reason` | none | Reason for the test result. | tests/tests |
| `neighbour_result` | none | PASSED, FAILED or NOT_TESTABLE. Finite paired epoch astrometry is required for a clean transit. | tests/tests |
| `neighbour_reason` | none | Reason for the test result. | tests/tests |
| `moving_object_result` | none | PASSED, FAILED or NOT_TESTABLE. | tests/tests |
| `moving_object_reason` | none | Reason for the test result. | tests/tests |
| `time_cluster_result` | none | Top-level Test 4 outcome: `PASSED`, `FAILED`, `NOT_TESTABLE`, or `NOT_CALIBRATED`. Outside `15 < G <= 15.99969` (exact float32 bound `15.99969482421875`, conservatively truncated to `15.9996`), `PASSED` and `NOT_TESTABLE` are masked to `NOT_CALIBRATED` (while `FAILED` is preserved), matching `test4_top_level` in `COLUMNS_ADDENDUM.md`, even where the star's individual pass counted for Tier A; see `15_runlist_classes_v1.csv` for the raw individual result. | tests/tests |
| `time_cluster_reason` | none | Reason for the test result. | tests/tests |
| `af_coherence_result` | none | PASSED, FAILED, NOT_TESTABLE or NOT_CALIBRATED. | tests/tests |
| `af_coherence_reason` | none | Reason for the test result. | tests/tests |
| `bp_rp_result` | none | PASSED, FAILED, NOT_TESTABLE or NOT_CALIBRATED. | tests/tests |
| `bp_rp_reason` | none | Reason for the test result. | tests/tests |
| `n_tests_passed` | count | Number of top-level `PASSED` results across active tests only. Does **not** include Test 1A (stored inside Table 14 `details_json`) or an individual Test 4 pass outside `15 < G <= 15.99969` (where `time_cluster_result` reads `NOT_CALIBRATED`). Consequently, a `TIER_A_COMPLETE` star outside `15 < G <= 15.99969` has `n_tests_passed = 2` (at most `3` inside `15 < G <= 15.99969`). See `15_runlist_classes_v1.csv` for extracted Test 1A and raw individual Test 4 columns. | tests/tests |
| `n_other_dip_transits` | count | Other dip transits counted outside the marked window under the release event rules. | events/sources |
| `period_d` | d | Period of the named Gaia DR4 product. A DR4 solution period does not establish that the marked dip repeats with that period. | Named period product in Table 02 |
| `period_error_d` | d | Published or propagated one-standard-deviation error. | Named period product |
| `period_source` | none | ESA period product identifier: `nss_two_body_orbit` (NssTwoBodyOrbit), `rvs_two_body_orbit` (RvsTwoBodyOrbit), `vari_eclipsing_binary` (VariEclipsingBinary). | Table 02 |
| `period_missing_reason` | none | Why the period or its error is empty. For a selected period, also records any unavailable higher-ranked receipts for that source. | Table builder and ingestion log |
| `period_solution_type` | none | Published solution type of the selected NssTwoBodyOrbit period. Empty for other products or if not published. | Table 02 |
| `brightest_neighbour_source_id` | decimal int64 | Brightest non-target DR4 field source within 5 arcsec, by mean G. | ESA DR4 field sources |
| `brightest_neighbour_sep_arcsec` | arcsec | Separation from the catalogue coordinates, without propagation to the event epoch. | DR4 field and esa/source |
| `brightest_neighbour_delta_g` | mag | Neighbour mean G minus candidate mean G. | DR4 field and esa/source |
| `n_neighbours_5arcsec` | count | Distinct non-target DR4 field sources within 5 arcsec. | DR4 field and esa/source |
| `neighbour_missing_reason` | none | Why the count or brightest-neighbour metadata are empty. | DR4 field and esa/source |
| `old_candidate_cohort` | none | Historical routing label, not a physical class. `multiple_historical_cohorts` means the admitted Tier C source has more than one routing label in withdrawn Table 12. See glossary. | Old Tables 01, 02 and 12 |
| `ai_review_status` | none | **Legacy v1 to v4 field (sets no class and is NOT the v1.0.0 two-model review).** `AI_REVIEW_PASSED` appears only where the withdrawn historical review recorded a paired Tier A verdict. | Old Tables 09 and 12 |
| `ai_review_basis` | none | **Legacy v1 to v4 field.** Provenance and scope of the withdrawn historical AI verdicts, or reason no pair is reported. | Old Tables 09 and 12 |
| `novelty_status` | none | Novelty audit result. KNOWN_VARIABLE, KNOWN_OBJECT_NOT_VARIABLE or NO_MATCH. Empty if checks are incomplete and none establishes a variable designation. | novelty/sources |
| `novelty_missing_reason` | none | Why any part of the novelty audit is missing, even if another check found variable evidence. | novelty/sources |
| `novelty_notes` | none | Descriptive notes on positional ambiguity, VSX variability flags 1/2/3, SIMBAD young-star context codes, blank main type, or candidate type tokens. Does not affect novelty_status or coverage. | novelty/sources |
| `novelty_vsx_n_matches` | count | Retained cone matches in B/vsx/vsx. Zero only after a completed check. | novelty/sources |
| `novelty_vsx_missing_reason` | none | Why the B/vsx/vsx match count is empty. | novelty/sources |
| `novelty_vsx_n_usable` | count | Descriptive count of bidirectionally unique (1:1) VSX associations. Zero when ambiguous. | novelty/sources |
| `novelty_vsx_ambiguous` | boolean | Descriptive flag: True when VSX positional association is non-unique (forward or reverse count > 1). | novelty/sources |
| `novelty_vsx_n_ambiguous` | count | Descriptive count of non-unique (ambiguous) VSX cone associations. | novelty/sources |
| `novelty_vsx_n_flag0` | count | Descriptive count of retained VSX matches with variability_flag=0 (Variable). | novelty/sources |
| `novelty_vsx_n_flag1` | count | Descriptive count of retained VSX matches with variability_flag=1 (Suspected variable). | novelty/sources |
| `novelty_vsx_n_flag2` | count | Descriptive count of retained VSX matches with variability_flag=2 (Constant or non-existent). | novelty/sources |
| `novelty_vsx_n_flag3` | count | Descriptive count of retained VSX matches with variability_flag=3 (Possible duplicate). | novelty/sources |
| `novelty_vsx_n_usable_flag0` | count | Descriptive count of 1:1 VSX associations with variability_flag=0 (Variable). | novelty/sources |
| `novelty_vsx_n_usable_flag1` | count | Descriptive count of 1:1 VSX associations with variability_flag=1 (Suspected variable). | novelty/sources |
| `novelty_vsx_n_usable_flag2` | count | Descriptive count of 1:1 VSX associations with variability_flag=2 (Constant or non-existent). | novelty/sources |
| `novelty_vsx_n_usable_flag3` | count | Descriptive count of 1:1 VSX associations with variability_flag=3 (Possible duplicate). | novelty/sources |
| `novelty_simbad_n_matches` | count | Retained cone matches in SIMBAD. Zero only after a completed check. | novelty/sources |
| `novelty_simbad_missing_reason` | none | Why the SIMBAD match count is empty. | novelty/sources |
| `novelty_simbad_n_usable` | count | Descriptive count of bidirectionally unique (1:1) SIMBAD associations. Zero when ambiguous. | novelty/sources |
| `novelty_simbad_ambiguous` | boolean | Descriptive flag: True when SIMBAD positional association is non-unique (forward or reverse count > 1). | novelty/sources |
| `novelty_simbad_n_ambiguous` | count | Descriptive count of non-unique (ambiguous) SIMBAD cone associations. | novelty/sources |
| `novelty_simbad_n_variable` | count | Retained SIMBAD matches with a catalogue-defined variable-star code (including Or*). Note: in frozen Table 01, the stage-1 SIMBAD check was not run (see `16_two_family_review_1914_v1.csv` and `docs/OVERLAPS_1931_20261216.csv` for the 1,931-star exploratory SIMBAD cross-match). | novelty/sources |
| `novelty_simbad_n_usable_variable` | count | Descriptive count of 1:1 SIMBAD associations with a catalogue-defined variable-star code. | novelty/sources |
| `novelty_simbad_n_usable_yso` | count | Descriptive count of 1:1 SIMBAD associations carrying a young-star context code (Y*O, TT*, Or*, Ae*). | novelty/sources |
| `novelty_simbad_n_usable_non_variable` | count | Descriptive count of 1:1 SIMBAD associations without a preregistered AVS variable-star code. | novelty/sources |
| `novelty_dr4_veb_n_matches` | count | Matches in gaiadr4.vari_eclipsing_binary. Zero only after a completed check. | novelty/sources |
| `novelty_dr4_veb_missing_reason` | none | Why the gaiadr4.vari_eclipsing_binary match count is empty. | novelty/sources |
| `also_reported_in` | none | Descriptive only. Semicolon list of other groups' Zenodo deposits whose result or candidate tables list this source, as `zenodo:<record> (<publication date>)`, oldest first. Empty when none was found in the external snapshot retrieved as of 2026-12-10 (earliest record retrieval date), or when also_reported_missing_reason is set. An entry is not a confirmation and changes no class, novelty status or threshold. | Dated external deposit snapshot (2026-12-10) |
| `also_reported_match` | none | Descriptive only. One value per also_reported_in entry, same order: ID for an exact int64 source_id match, POSITION for a spherical match within 1.0 arcsec without an ID match (no epoch propagation; unique run-list source only). | External deposit snapshot (2026-12-10) |
| `also_reported_missing_reason` | none | Why also_reported_in is empty without a completed scan. Empty when the scan was supplied. | Table builder |
| `historical_crossmatch_status` | none | Historical audit only, not the live result or a literature priority statement. | Old Table 01 |
| `historical_crossmatch_generated_utc` | UTC | Generation time of the historical audit, not the date of every underlying catalogue. | Old Table 11 |
| `historical_crossmatch_radius_arcsec` | arcsec | Cone used by the old audit. | Old Table 11 |
| `historical_vsx_mirror_date` | date | Date of the VSX mirror named in the audit. Live checks were limited. | Old Table 11 |
| `historical_match_vsx_any` | none | Whether this specific field recorded a match in the old audit. | Old Table 01 |
| `historical_match_chen2020_ztf` | none | Whether this specific field recorded a match in the old audit. | Old Table 01 |
| `historical_match_asassn` | none | Whether this specific field recorded a match in the old audit. | Old Table 01 |
| `historical_match_dr3_veb` | none | Whether this specific field recorded a match in the old audit. | Old Table 01 |
| `historical_match_ogle` | none | Whether this specific field recorded a match in the old audit. | Old Table 01 |
| `historical_match_simbad_any` | none | Whether this specific field recorded a match in the old audit. | Old Table 01 |
| `historical_deposit_note_status` | none | Old source-specific deposit tag, not a search result or absence claim. | Old Table 01 |
| `historical_deposit_references` | none | DOI and arXiv identifiers cited in the old note, unassessed here. No historical physical claims copied. | Old Table 01 |
| `historical_crossmatch_missing_reason` | none | Field-level reasons for absent historical crossmatch or deposit metadata. | Old Tables 01 and 11 |

## `02_period_sources_v1.csv`

For Tables 01 and 02, `period_source=rvs_two_body_orbit` means a published Gaia DR4 RVS orbital
period from the checksum-verified ESA Gaia DR4 bulk `RvsTwoBodyOrbit` product. The input joins on the int64 `source_id`. The named `solution_id`,
`period` and `period_error` supply the solution identifier, period and uncertainty. Periods and
uncertainties are in days. An unavailable RVS region contributes no period and is recorded as
`FAILED` (`NOT_AVAILABLE`, reason given, null row count) in the pipeline ingestion log. This is not a
verified absence of RVS solutions and does not prevent an independently available product from
supplying a period.

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `source_id` | decimal int64 | Gaia DR4 source identifier. | Period product |
| `period_d` | d | Period of the named Gaia DR4 product. A DR4 solution period does not establish that the marked dip repeats with that period. | Named period product in Table 02 |
| `period_error_d` | d | Published or propagated one-standard-deviation error. | Named period product |
| `period_source` | none | ESA period product identifier: `nss_two_body_orbit` (NssTwoBodyOrbit), `rvs_two_body_orbit` (RvsTwoBodyOrbit), `vari_eclipsing_binary` (VariEclipsingBinary). | Table 02 |
| `period_missing_reason` | none | Why the period or its error is empty. For a selected period, also records any unavailable higher-ranked receipts for that source. | Table builder and ingestion log |
| `solution_id` | decimal int64 | Gaia solution identifier, when present. | Named period product |
| `solution_type` | none | Published NssTwoBodyOrbit solution type, `photometric frequency` for VariEclipsingBinary, or empty for RvsTwoBodyOrbit. | Named period product |
| `input_origin` | none | Checksum-matched ESA bulk product. No TAP or packet periods or errors. | Named period product |
| `selected` | none | True when this reported period was chosen for Table 01. | Period precedence |
| `selection_note` | none | Why the period was or was not chosen. | Period precedence |
| `solution_missing_reason` | none | Field-level reasons for missing solution metadata. | Named period product |
| `conflicts_json` | d for periods, dimensionless for ratios | Periods from other ESA period products differing by over 1 percent and not within 1 percent of a 2:1 or 3:1 ratio. | Pairwise comparison within source |

## `13_event_transits_v1.csv`

Contains one row per marked Gaia transit across all sources with marked transits (155,610 rows; see `METHODS.md` §1 for distinct-source coverage). Note that the six per-source Gaia DR4 binary/astrometry columns (`gaia_dr4_veb`, `gaia_dr4_veb_period_d`, `gaia_dr4_nss_solution_types`, `gaia_dr4_vcr_ecl`, `gaia_dr4_astrometry_origin`, `gaia_dr4_known_binary_any`) are stored here (repeated on each marked transit of a star), not in `01_candidates_v1.csv`.

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `source_id` | decimal int64 | Gaia DR4 source identifier. | events/marked |
| `transit_id` | decimal int64 | Gaia DR4 crossing identifier. | events/marked |
| `scan_index` | count | Rotation group index, starting at 1 in time order. | events/marked |
| `old_table` | none | Withdrawn origin, 01, 02 or 12C (Table 12 Tier C hold). Descriptive only. | candidates/candidates |
| `withdrawn_disposition_conflict` | boolean | True when a Tier C hold source also has a different withdrawn Table 12 disposition. Does not affect membership or class. | candidates/candidates, checked against withdrawn Table 12 |
| `withdrawn_disposition_conflict_reason` | none | Conflicting withdrawn Table 12 dispositions for fixed-roster Tier C sources; empty when a fixed-roster source has no conflict. For non-fixed run-list sources, contains `not in fixed withdrawn roster (non-fixed run-list source)` (and `withdrawn_disposition_conflict` is blank). | candidates/candidates, checked against withdrawn Table 12 |
| `gaia_dr4_veb` | boolean | True when the source has a VariEclipsingBinary row (IVOA header: "This table describes the properties of the eclipsing binaries resulting from the variability analysis."). Descriptive only; not used by any test or tier. Absence from these DR4 tables is not evidence that a star is single. | VariEclipsingBinary (checksum-verified ESA DR4 bulk copy) |
| `gaia_dr4_veb_period_d` | d | 1 / frequency of the VariEclipsingBinary row (IVOA header for frequency, unit d**-1: "Frequency of geometric model of the eclipsing binary light curve"). Derived here; the table has no period column. Empty when the source has no row. Descriptive only; not used by any test or tier. Absence from these DR4 tables is not evidence that a star is single. | VariEclipsingBinary.frequency (checksum-verified ESA DR4 bulk copy) |
| `gaia_dr4_nss_solution_types` | none | Sorted, semicolon-joined raw ESA solution_type values of all NssTwoBodyOrbit solutions of the source (IVOA header for the table: "This table contains non-single-star orbital models for sources compatible with an orbital two-body solution. This covers astrometric binaries, spectroscopic binaries, eclipsing binaries and certain combinations thereof."; for solution_type: "NSS model adopted"). Empty when none. Descriptive only; not used by any test or tier. Absence from these DR4 tables is not evidence that a star is single. | NssTwoBodyOrbit.solution_type (checksum-verified ESA DR4 bulk copy) |
| `gaia_dr4_vcr_ecl` | boolean | True when classifier_best_class_name is ECL for any classifier in VariClassifierResult (IVOA header for the table: "Table with supervised variability classification results of all classifiers."; for the column: "Name of the best class from this classifier"). Descriptive only; not used by any test or tier. Absence from these DR4 tables is not evidence that a star is single. | Reduced local copy of ESA Gaia DR4 `VariClassifierResult` (see `METHODS.md` §8) |
| `gaia_dr4_astrometry_origin` | none | Raw ESA GaiaSource astrometry_origin value (IVOA header: "Flag indicating which module provided the astrometry for this source"). The header does not define the codes. Descriptive only; not used by any test or tier. Absence from these DR4 tables is not evidence that a star is single. | GaiaSource.astrometry_origin (checksum-verified ESA DR4 bulk copy) |
| `gaia_dr4_known_binary_any` | boolean | gaia_dr4_veb or a non-empty gaia_dr4_nss_solution_types or gaia_dr4_vcr_ecl. Descriptive only; not used by any test or tier. Absence from these DR4 tables is not evidence that a star is single. | Derived from the three columns above (checksum-verified ESA DR4 bulk copy) |
| `time_bjd_tcb_minus_2455197_5` | d, BJD(TCB) - 2455197.5 | G field-of-view time. | events/marked.g_time |
| `bp_time_bjd_tcb_minus_2455197_5` | d, BJD(TCB) - 2455197.5 | BP CCD time. | events/marked.bp_time |
| `rp_time_bjd_tcb_minus_2455197_5` | d, BJD(TCB) - 2455197.5 | RP CCD time. | events/marked.rp_time |
| `fov` | none | Preceding or following field of view, empty if not decoded from the transit ID. | events/marked |
| `ccd_row` | integer | CCD row, 1 to 7. | events/marked |
| `scan_pos_angle_deg` | deg | Scan position angle, north through east. See scan_angle_provenance for the method. | events/marked.scan_pos_angle |
| `scan_angle_provenance` | none | commanded_scan_law for a derived commanded angle, or measured_epoch_astrometry for a measured AF1 to AF9 circular mean. Empty if no angle. | events/marked |
| `event_log_obmt_rev` | rev, Gaia OBMT | AF1 acquisition time decoded from transit_id. Not UTC or BJD(TCB). | events/marked.transit_id |
| `event_log_status` | none | BOUNDED_OVERLAP, POSSIBLE_SPAN_CONTEXT_ONLY, POSSIBLE_OPEN_END_ONLY, NO_OVERLAP, ESA_EVENT_LOG_UNAVAILABLE, or TRANSIT_OBMT_UNAVAILABLE. | events/marked |
| `event_log_ids` | JSON array of event IDs | Sorted bounded overlaps only (inclusive published OBMT start and end). Empty array means no bounded match. Blank means unavailable. | ESA DR4 Event Log |
| `event_log_count` | count | Number of IDs in event_log_ids. Blank means unavailable, not zero. | ESA DR4 Event Log |
| `event_log_has_fuzzy` | boolean | Any bounded overlap has fuzzy=true. Its bounds are not padded. Blank means unavailable. | ESA DR4 Event Log |
| `event_log_span_context_ids` | JSON array of event IDs | Sorted possible overlaps with inconsistent or unverified UTC spans. Not bounded matches. Blank means unavailable. | ESA DR4 Event Log |
| `event_log_has_open_end` | boolean | Any row with no end starts at or before the transit. Possible context only. Blank means unavailable. | ESA DR4 Event Log |
| `event_log_open_end_ids` | JSON array of event IDs | At most 5 possible open-ended IDs, newest start first and highest ID first at ties. Blank means unavailable. | ESA DR4 Event Log |
| `event_log_open_end_count` | count | Cumulative count of all open-ended (no published end time) ESA DR4 Event Log entries starting at or before the transit; these are mission-wide open entries, not simultaneous satellite anomalies at this transit. Blank means unavailable, not zero. | ESA DR4 Event Log |
| `event_log_open_end_has_fuzzy` | boolean | Any possible open-ended row has fuzzy=true, including outside the ID sample. Blank means unavailable. | ESA DR4 Event Log |
| `event_log_open_end_nearest_start_rev` | rev, Gaia OBMT | Nearest possible open-ended start at or before the transit. Blank means no such row or unavailable, as distinguished by status and count. | ESA DR4 Event Log |
| `g_flux` | electron/s | Transit flux in this band. | events/marked |
| `g_flux_error` | electron/s | Published transit flux error in this band. | events/marked |
| `g_depth` | fraction | One minus flux divided by the band baseline median. | events/marked |
| `g_depth_error` | fraction | Larger of the ESA-renormalized relative error and the robust baseline spread. | events/marked |
| `g_depth_error_published` | fraction | Relative depth error from the published flux error. | events/marked |
| `bp_flux` | electron/s | Transit flux in this band. | events/marked |
| `bp_flux_error` | electron/s | Published transit flux error in this band. | events/marked |
| `bp_depth` | fraction | One minus flux divided by the band baseline median. | events/marked |
| `bp_depth_error` | fraction | Larger of the ESA-renormalized relative error and the robust baseline spread. | events/marked |
| `bp_depth_error_published` | fraction | Relative depth error from the published flux error. | events/marked |
| `rp_flux` | electron/s | Transit flux in this band. | events/marked |
| `rp_flux_error` | electron/s | Published transit flux error in this band. | events/marked |
| `rp_depth` | fraction | One minus flux divided by the band baseline median. | events/marked |
| `rp_depth_error` | fraction | Larger of the ESA-renormalized relative error and the robust baseline spread. | events/marked |
| `rp_depth_error_published` | fraction | Relative depth error from the published flux error. | events/marked |
| `n_af_ccds_present` | count | AF CCDs with finite flux, as counted by the event step. | events/marked.n_af_present |
| `n_af_bit7` | count | AF CCDs with finite flux carrying PhotPipe bit 7. Descriptive only. | events/marked.n_af_bit7 |
| `n_af_ccds_clean` | count | AF measurements with finite flux and positive finite error after checking causal photometry and acquisition bits only. Empty if those flags or errors are unavailable. | events/marked AF arrays |
| `ccd_status` | none | Clean if all present AF samples meet the clean rule. Flagged if any do not or cleanliness cannot be assessed. No per-CCD data if no AF samples are present. This is not test 5. | events/marked AF arrays |
| `phot_ccd_proc_flags` | bit mask list | SM, AF1 to AF9, BP, RP. Semicolon-delimited, null slots empty. | events/marked |
| `ccd_acq_flags` | bit mask list | SM and AF1 to AF9. Semicolon-delimited, null slots empty. | events/marked |
| `transit_acq_flags` | bit mask | Transit acquisition flags. | events/marked |
| `transit_proc_flags` | bit mask | Transit processing flags. | events/marked |
| `mark_basis` | none | How this transit was selected. | events/marked |
| `origin` | none | Checksum-verified ESA DR4 bulk archive. No packet rows are admitted. | events/marked |
| `repo_screen_n` | count | Repository two-body moving-object screen count, not the classification test. | moving/moving |
| `repo_screen_nearest` | none | Nearest object in the repository screen, when reported. | moving/moving |
| `repo_screen_sep_arcsec` | arcsec | Separation to the nearest repository-screen object. | moving/moving |
| `missing_reason` | none | Field-level reasons for missing transit values or array slots. | events/marked and moving/moving |
| `dip_cause_hint` | none | Descriptive per-source dip cause hint, repeated on every transit row of the source: `dust-like`, `eclipse-like`, `transit-like`, `artefact-suspected`, `other:RCB-like`, `other:long-grey-occultation`, `not decidable`. Never an input to tests, tiers or counts. The cause hint is a rule-based indication from sparse Gaia photometry, typically a few points per dip. It is not a classification and not a verdict. No error rate was measured for it, and the labels are uncalibrated rule outputs. The rules were written after seeing DR4 data and frozen before they were applied; every value without a published source is marked as chosen by us. Values such as `dust-like` or `eclipse-like` say that the listed signs point that way; they do not exclude other causes. `not decidable` is the expected result where data are missing or signs conflict, and the reason is given in its own column. Confirmation of any cause needs data this release does not use, such as spectra, infrared photometry or dense light curves. | Rule-based dip-cause module (uncalibrated) |
| `dip_cause_reason` | none | Step that fired with its values, or the not-decidable code ND-DATA, ND-MISSING (features named), ND-CONFLICT or ND-NONE. | cat1/dip_cause.py |

## `14_artefact_tests_v1.csv`

Contains exactly 6 rows per run-list star (`46,337 x 6 = 278,022` rows). Does **not** contain `candidate_class` (join with `15_runlist_classes_v1.csv` on `source_id`).

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `source_id` | decimal int64 | Gaia DR4 source identifier. | tests/tests |
| `test_number` | integer | Artefact test number (`1` to `6`, see `METHODS.md` §3). | tests/tests |
| `test_name` | none | Name of the artefact test (`scan_angle`, `neighbour`, `moving_object`, `time_cluster`, `af_coherence`, `bp_rp`). | tests/tests |
| `result` | none | `PASSED`, `FAILED`, `NOT_TESTABLE`, or `NOT_CALIBRATED`. `NOT_CALIBRATED` indicates either that the star lies outside calibrated Gaia G coverage (Tests 1B, 5, 6 outside `15 < G <= 16`; Test 4 outside `15 < G <= 15.99969`) or that calibration in `15 < G <= 16` did not meet its target (e.g., Test 6 / K6). Inactive Test 5 retains a diagnostic status only. | tests/tests |
| `reason` | none | Reason for the result. | tests/tests |
| `scan_angle_provenance` | none | Angle origins available to the scan-angle and neighbour tests for valid and marked transits, respectively. Comma-separated measured_epoch_astrometry and/or commanded_scan_law. Empty if not applicable or no angles are available. | tests/tests.scan_angle_provenance |
| `decision_values_json` | test-specific | All upstream scalar diagnostics keyed by their upstream column names. Null means missing. | tests/tests |
| `details_json` | test-specific | Structured diagnostics, including Test 1A labels and K1 status, Test 2 scan indices, Test 4 `unrestricted_result` / `bin_calibrated` / `flagged_scan_indices`, and Test 6 band eligibility, primary-photometry status and window sharing. JSON null means no structured diagnostics supplied. | tests/tests.details_json |

