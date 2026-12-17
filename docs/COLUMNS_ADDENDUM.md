# Column descriptions for added stage 1 tables

This addendum documents the tables added in release v1.0.0 alongside frozen Tables `01`, `02`, `13`, and `14` (which are documented in `docs/COLUMNS.md`; the legacy `COLUMNS_TABLES_12_13.md` file and legacy Table 12 are omitted from this release).

Read every `source_id` as a 64-bit integer or text string. Floating-point numbers and spreadsheets truncate precision. Times use `BJD(TCB) - 2455197.5` (days). Empty cells indicate a missing or not-applicable value.

## `15_runlist_classes_v1.csv` (46,337 rows)

One row per distinct source on the full release run list. Supplies the published class from the frozen individual rule, extracted decision-level test columns so readers can reproduce Tier A (together with Tests 2/3 and the episode and 5-sigma criteria in Tables 01 and 14), and exploratory follow-up bucket/decision columns so readers can filter all 46,337 stars (including the shallower, set-aside, and uninspected stars outside the 1,914-star visual review).

| Column | Type / Unit | Description |
| --- | --- | --- |
| `source_id` | int64 (text) | Exact Gaia DR4 source identifier (46,337 unique values). |
| `candidate_class` | string | Published class (`TIER_A_COMPLETE`, `TIER_A_PARTIAL`, `TIER_B`, `SINGLE_EVENT_UNCONFIRMED`, `NOT_A_DIP`, `UNCLASSIFIED`). |
| `event_sign` | string | Detector event sign (`dip`, `brightening`, `non_variable_dynamical`, or empty if `UNCLASSIFIED`). |
| `class_reason` | string | Machine-generated reason string explaining why the source received `candidate_class`. |
| `g_bin` | string | Gaia G-magnitude calibration bin (`10-13`, `13-15`, `15-16`, `16-17`, or `outside_10_17`; empty if `phot_g_mean_mag` is missing, 0 rows in v1.0.0). |
| `recurrence` | string | `REPEATED` (`>= 2` episodes), `ONE_EPISODE`, or empty (no marked transits). |
| `n_marked_transits` | int | Number of marked Gaia transits (0 if none). |
| `test1a_scan_angle` | string | Extracted deciding Test 1A outcome (`PASSED`, `FAILED`, `NOT_TESTABLE`) from Table 14 `details_json` (defaults to `NOT_TESTABLE` if Test 1 diagnostics are absent). |
| `test4_top_level` | string | Table 14 top-level Test 4 outcome (reads `NOT_CALIBRATED` for `PASSED`/`NOT_TESTABLE` outside `15 < G <= 15.99969`; `FAILED` outcomes remain `FAILED` outside that range to preserve adversarial vetoes). |
| `test4_unrestricted_result` | string | Raw individual Test 4 outcome (`PASSED`, `FAILED`, `NOT_TESTABLE`, or empty) prior to the Bin 3 calibration mask; this is the value counted under the published individual rule. |
| `test4_bin_calibrated` | int (0/1) | `1` if inside calibrated Bin 3 (`15 < G <= 15.99969482421875`, computed directly from `phot_g_mean_mag`), else `0`. Note: do not confuse this column with frozen Table 14 `details_json.bin_calibrated`, which is omitted on unmasked `PASSED`/`FAILED`/`NOT_TESTABLE` rows and equals `true` on the 7 Bin 3 stars in `(15.99969482421875, 16.0]` masked as `NOT_CALIBRATED`. |
| `followup_bucket` | string | Exploratory Triage Step 1 bucket from the saved 27,646-star triage read set (`26,989` post-exclusion pool [`26,841` review pool + `148` `E1_NEW_EB_LIKE`] plus `657` sampled/small-bucket excluded stars kept for spot-checks: `150` `A1_EB_IN_PHASE`, `150` `A2V_KNOWN_PULSATOR`, `150` `H1_TIME_CLUSTER`, `134` `H6_NOISE`, `42` `H3_FEW_CCDS`, `25` `A2R_REPORTED`, `6` `X1_NO_MARK`). All remaining `18,691` Triage Step 1 excluded stars read `excluded_triage_step1`. |
| `followup_decision` | string | Final automated triage outcome using exact uppercase action tokens: `plain_DROP` (18), `plain_LIFT` (2,836), `plain_ORDINARY` (11,330), `plain_SET_ASIDE` (879), `stage2_DROP` (1,558), `stage2_KEEP` (1,042), `stage2_SET_ASIDE` (968), `stage3_KEEP` (393), `stage3_REMOVE` (462), or empty (26,851). Note: the 18 re-included RS CVn stars (`>= 10%`) retain `followup_decision = stage3_REMOVE` while carrying `in_core_1535 = 1`. The frozen token prefixes `stage2_`/`stage3_` refer to exploratory Triage Steps 2 and 3, not release stage 2. |
| `in_core_1535` | int (0/1) | `1` if in the 1,535-star exploratory core list, else `0`. |
| `in_review_1914` | int (0/1) | `1` if in the 1,914-star two-model review (`16_two_family_review_1914_v1.csv`), else `0`. |
| `in_shortlist` | int (0/1) | `1` if in the 575-star shortlist (`17_exploratory_shortlist_575_v1.csv`), else `0`. |

## `16_two_family_review_1914_v1.csv` (1,914 rows)

Complete two-model visual screening across all 1,914 unique reviewed stars (100% coverage from both `gemini-4-neon-xhigh` and `claude-opus-5-5-xhigh`, 100% SIMBAD coverage, 100% 2026-12-16 public literature sweep). Exploratory only; alters no core catalogue class.

| Column | Type / Unit | Description |
| --- | --- | --- |
| `source_id` | int64 (text) | Exact Gaia DR4 source identifier. |
| `review_subset` | string | Source subset: `core_1518` (rendered exploratory core), `extended_380` (2 to 3% lifted + `E1_NEW_EB_LIKE`), or `tier_a_supplement_16` (2-panel uncatalogued Tier A). |
| `plot_format` | string | `3panel` (5.5 yr, `+-40 d`, `+-2 d`; 1,898 stars) or `2panel` (5.5 yr, `+-40 d`, no `+-2 d` zoom; 16 Tier A supplement stars). |
| `in_shortlist` | int (0/1) | `1` if included in `17_exploratory_shortlist_575_v1.csv`, else `0`. |
| `in_original_311` | int (0/1) | `1` if in the original 311 uncatalogued core shortlist, else `0`. |
| `shortlist_category` | string | `unusual`, `unusual_two_family`, `eclipse_like_ordinary`, or empty if not in the 575 shortlist. |
| `consensus` | string | Two-model screening agreement (`both_worth`, `single_worth_reader_a`, `single_worth_reader_b`, `worth_vs_artefact`, `both_unclear`, `ordinary_vs_unclear`, `both_ordinary`, `artefact_vs_other`, `both_artefact`). |
| `novelty_status` | string | 4-tier strict novelty: `unmatched_all_checked` (839), `simbad_star_only` (42), `generic_gaia_tag_only` (400), or `matched_known_or_published` (633). |
| `either_mentions_eclipse` | int (0/1) | `1` if either model's feature/reason matches case-insensitive `eclips\|binary` (**does not detect negation** such as `"not an eclipsing binary"`), else `0`. |
| `candidate_class` | string | Published class from the frozen individual rule. |
| `event_sign` | string | Detector event sign (`dip` or `brightening`). |
| `ra_icrs_deg`, `dec_icrs_deg` | float (deg) | Gaia DR4 ICRS coordinates at `ref_epoch`. |
| `ref_epoch` | float (yr) | Coordinate reference epoch (Julian year TCB, J2017.5). |
| `pmra`, `pmdec` | float (mas/yr) | Gaia DR4 proper motions (for epoch propagation). |
| `parallax`, `parallax_error` | float (mas) | Gaia DR4 parallax and uncertainty. |
| `ruwe` | float | Gaia DR4 renormalized unit weight error. |
| `phot_g_mean_mag`, `bp_rp` | float (mag) | Gaia DR4 mean G magnitude and BP minus RP colour. |
| `abs_g`, `distance_pc` | float (mag, pc) | `abs_g = G - 5 log10(distance_pc) + 5` (mag) and inverse-parallax `distance_pc = 1000 / parallax` (pc), computed only where `parallax / parallax_error >= 5` (**no zero-point or extinction correction**). |
| `g_depth`, `g_depth_error` | float (fraction) | Clean G-band relative depth (`1 - flux / median_baseline`; positive for dips) and uncertainty (from `dip_features/features.parquet`, falling back to `events/sources.parquet` `g_event_depth_error` when empty). |
| `maxsig` | float | Maximum per-transit G-band significance `|depth| / sigma` computed across marked transits in release `events/marked.parquet` (may differ slightly from the rounded exploratory triage value shown in PNG plot titles). |
| `duration_min_d` | float (d) | Minimum duration of marked event (capped at 120 d). |
| `t_first_event`, `t_last_event`, `t_deepest_event` | float (d) | First, last, and deepest-deviation marked G transit times (`BJD(TCB) - 2455197.5`). |
| `n_marked_transits`, `n_episodes`, `n_distinct_scans` | int | Marked transit count, episode count, and `0.20 d` scan-group count (`METHODS.md` §2). |
| `test1a_scan_angle`, `test2_neighbour`, `test3_moving_object`, `test4_time_cluster`, `test4_unrestricted_result` | string | Source-level outcomes for deciding Tests 1A, 2, 3, and 4 (both top-level and raw individual `unrestricted_result`). |
| `gaia_and_vsx_flags`, `dr4_special_tables`, `triage_flags`, `table01_also_reported_in` | string | Semicolon-separated project known-list/table flags, exploratory `triage_flags` (present for 1,913 of 1,914 stars: 1,518 core, 380 extended, 15 of 16 extra Tier A; 1 extra Tier A star lacks a triage row; enables directly reproducing the `435 -> 417` cascade step), and Table 01 2026-12-10 external deposit overlap. |
| `simbad_query_batch`, `simbad_query_date`, `simbad_matches_2arcsec`, `simbad_types`, `simbad_max_nbref` | string / int | SIMBAD 2 arcsec cross-match (Harvard CfA mirror, data through 2026-10-14, queried 2026-12-16). |
| `pubsweep_20261216_n`, `pubsweep_20261216_refs`, `in_gaia_table_mirror` | int / string | 2026-12-16 public Gaia DR4 literature/deposit sweep overlap (excluding official Gaia table mirror, tracked separately in `in_gaia_table_mirror`). |
| `reader_a_verdict`, `reader_a_feature`, `reader_a_reason`, `reader_a_model`, `reader_a_read_date` | string | Reader A (`gemini-4-neon-xhigh`) light-curve verdict, feature (<= 15 words), rationale (<= 30 words), model ID/effort, and fixed UTC completion-date stamp `2026-12-16` (note: Reader A's earliest batch was read just before the 02:36 UTC SIMBAD query; all 1,914 rows finished by 2026-12-16; any inline internal star keys in `feature`/`reason` were replaced with public Gaia DR4 `source_id` strings). |
| `reader_b_verdict`, `reader_b_feature`, `reader_b_reason`, `reader_b_model`, `reader_b_mode`, `reader_b_read_date`, `reader_b_key_repaired` | string / int | Reader B (`claude-opus-5-5-xhigh`) verdict, feature, rationale, model ID/effort, reading mode (`3panel`/`2panel`), fixed UTC completion-date stamp `2026-12-16`, and `1` for the 6 single-character OCR key typos repaired against the page manifest. Note on text edits: across Tables 16 and 17 together, 58 inline internal cross-star key tokens in `feature`/`reason` were replaced with public Gaia DR4 `source_id` strings, and 1 scoped single-digit OCR cross-star reference typo in `reader_b_reason` (verified against the paired adjacent-page batch) was corrected before substitution. |
| `pixel_audit_verdict` | string | Third-pass direct PNG pixel-audit verdict (`CLEAN`, `CAVEAT`, or `ARTEFACT`) where performed; empty otherwise. |
| `pixel_audit_note` | string | Concise English reason for `pixel_audit_verdict` (baseline, BP/G/RP, 0.074 d FoV-pair, edge/gap; any cross-referenced star uses its public Gaia DR4 `source_id`). |

## `17_exploratory_shortlist_575_v1.csv` (575 rows)

Subset of `16_two_family_review_1914_v1.csv` containing all 311 original `unmatched_all_checked` core shortlist stars plus 264 additional `unmatched_all_checked` stars with at least one `worth_closer_look` verdict and no `artefact_or_noise` verdict. Carries the same coordinates/astrometry, event-time, test, model, and pixel-audit columns as Table 16, **omitting** `in_shortlist` (always `1`), `shortlist_category` (renamed `category` below), `novelty_status` (all 575 are `unmatched_all_checked`), and the 7 empty/zero overlap columns (`gaia_and_vsx_flags`, `table01_also_reported_in`, `simbad_types`, `simbad_max_nbref`, `pubsweep_20261216_n`, `pubsweep_20261216_refs`, and `in_gaia_table_mirror`), and adding:

| Column | Type / Unit | Description |
| --- | --- | --- |
| `category` | string | Shortlist category (same values as `shortlist_category` in Table 16: `unusual`, `unusual_two_family`, or `eclipse_like_ordinary`). |
| `inclusion_basis` | string | Exact selection branch (`original_311_unusual`, `original_311_eclipse_like`, or `option_a_added_*`, where `option_a` denotes the symmetric two-model addition rule of `>= 1` `worth_closer_look` and `0` `artefact_or_noise` among `unmatched_all_checked` stars). |
| `shape_group_id`, `shape_group_name` | string | AI shape group `G1` to `G10` (for the 237 original unusual), `ORD_EB` (74), or `TF_NEW` (264 added). See `docs/GLOSSARY.md`. |
| `reader_a_mentions_eclipse` | int (0/1) | `1` if Reader A's feature/reason matches `eclips\|binary` (**does not detect negation**). |
| `stage_a_colour`, `stage_a_neighbour`, `stage_a_periodicity`, `triage_flags` | string | Exploratory triage diagnostics (`stage_a_*` for core 1,535; `triage_flags` present across core, extended 380, and 15 of 16 extra Tier A stars; also copied into Table 16). |
| `simbad_mirror`, `simbad_data_through`, `pubsweep_date` | string | Fixed provenance fields (`CfA`, `2026-10-14`, `2026-12-16`). |
| `atlas_label`, `atlas_covers_gaia_mark`, `atlas_low_at_gaia_mark` | string | Frozen ATLAS forced-photometry rule output (`ATLAS_DIP`, `ATLAS_NO_DIP`, `ATLAS_TOO_FEW`, or `ATLAS_MISSING`; `true`/`false`). Note: `ATLAS_DIP` does **not** confirm a Gaia event (of the 5 stored ATLAS star answers covering a Gaia mark within 0.5 d in `METHODS.md` §7, 0 lie inside the original 311 shortlist and 1 lies inside the expanded 575 shortlist). |
| `selection_basis` | string | Fixed provenance tag: `after_data_two_family_exploratory_triage`. |

## `docs/OVERLAPS_1931_20261216.csv` (1,092 rows, inside `documents_v1.zip`)

One row for every star among all 1,931 SIMBAD-queried stars (`1,535` core + `396` extended; equals `1,914` reviewed + `17` unrendered SIMBAD-excluded core stars) that matched at least one checked Gaia DR4 table, VSX, SIMBAD (2 arcsec), Table 01 `also_reported_in`, or the 2026-12-16 public literature sweep (excluding the official Gaia table mirror, tracked separately in `in_gaia_table_mirror`). Equals `1,075` matched stars inside Table 16 (`42` `simbad_star_only` + `400` `generic_gaia_tag_only` + `633` `matched_known_or_published`) plus `17` unrendered SIMBAD-excluded core stars (`1,931 - 1,092 = 839` `unmatched_all_checked`). None of the 575 shortlist stars appears in this 2026-12-16 primary-sweep file (for the 1 `NOT_A_DIP` brightening later matched by the 2026-12-17 delta sweep, see `docs/METHODS.md` §9 and `docs/HIGHLIGHTS.md` §2f).

| Column | Type | Description |
| --- | --- | --- |
| `source_id` | int64 (text) | Exact Gaia DR4 source identifier. |
| `in_core_1535`, `in_review_1914`, `in_609` | int (0/1) | Membership in the 1,535 core list, the 1,914 reviewed set, and Reader A's 609 core `worth_closer_look` tally (`G1`-`G10` out of 1,513). |
| `review_subset` | string | Subset (`core_1518`, `extended_380`, `tier_a_supplement_16`, or `core_unrendered`). |
| `candidate_class` | string | Published class from the frozen individual rule. |
| `gaia_and_vsx_flags` | string | Semicolon-separated project Gaia DR4 / VSX cross-match flags. |
| `simbad_query_batch`, `simbad_matches_2arcsec`, `simbad_types`, `simbad_other_types`, `simbad_max_nbref` | string / int | SIMBAD 2 arcsec CfA query metadata, main/other object types, and highest bibliography count. |
| `table01_also_reported_in` | string | 2026-12-10 Table 01 external Zenodo deposit overlap (if any). |
| `pubsweep_20261216_refs`, `pubsweep_20261216_titles` | string | Semicolon-separated DOIs/URLs and titles from the 2026-12-16 public sweep (excluding official Gaia mirror). |
| `in_gaia_table_mirror` | int (0/1) | `1` if also matched in the Hugging Face mirror of official Gaia tables (0 stars matched the mirror exclusively). |
| `sweep_date` | string | Fixed date `2026-12-16`. |

## `docs/HIGHLIGHTS.md` (inside `documents_v1.zip`)

Concise, curated guide to notable pixel-audited candidates (using exact Gaia DR4 `source_id`s), honest caveats, and illustrative instrument-artefact examples. Exploratory only; no candidate is presented as a confirmed astrophysical object.
