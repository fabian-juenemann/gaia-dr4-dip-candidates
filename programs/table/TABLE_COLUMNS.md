# Columns of the result table, release 2.0

File `stars_v2.csv`, UTF-8, comma as delimiter, one row for each star, sorted by `star`. Built by `build_table.py`, checked by `check_table.py`. The rules behind the calculated columns stand in `TABLE_RULES.md` and its additions 1, 2 and 3. The released table `stars.csv` has the same rows. `make_release_table.py` makes it from this file in the last step. It adds the 33 columns marked "Only in the release table" and changes a few texts and some forecasts, `TABLE_RULES_ADDITION_4.md` and `follow_up/TABLE_RULES_ADDITION_5.md` say which. "Neon" is short for Gemini 4 Neon, the second AI model, which read the finished reports.

**Empty cells.** A missing value stays empty. The reason stands in the one shared column `missing_reason`, as `column: reason`, several of them separated by ` | `. Columns with the same reason stand together, `column, column: reason`. A `*` at the end of a name covers all empty columns that begin with it, for example `report_*: not examined one by one`. Results of a check (`recalc_result`, `neighbour_check`, `novelty`, `next_dimming_quality`) also have their own reason column, which is always filled for examined stars.

**Beginnings of the names.** `gaia_` Gaia DR4 data. `report_` read by Neon from the report of the AI model that analysed the star. `recalc_` our own program, independent of that model. `list_` stored catalogues. `next_` forecast. `guide_` and `v1_` come from the guide and from the correction of release 1.0. `analysis_` who analysed the star and when.

**Times.** BJD(TDB) is the barycentric Julian date in the time scale TDB. UTC dates are TDB minus 69.184 seconds. The light travel time from the centre of the solar system to the Earth, up to 8.3 minutes, is not taken into account.

**Ranges.** Where a report prints a range, the number column holds the middle and `report_number_notes` holds the range.

## Who

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `star` | integer | Our star number, a whole number from 1. Key for all files of the release | star_numbers.csv |
| `source_id` | decimal int64 | Gaia DR4 source identifier. Read it as text | stars46337_v2.csv, checked against the Gaia source table |
| `gaia_name` | text | Official name, `Gaia DR4` and the identifier | same |
| `examined` | yes, no | yes: a finished report of an AI model exists | reports folder |
| `plain` | text | One or two plain sentences: what was seen and what is probably behind it. Only for examined stars. Only in the release table | Neon, checked by check_plain.py |
| `why` | text | Why the star is interesting, or that it is an ordinary case. Only in the release table | same |
| `ra_icrs_deg` | deg | ICRS right ascension at `ref_epoch` | Gaia source table |
| `dec_icrs_deg` | deg | ICRS declination at `ref_epoch` | Gaia source table |
| `ref_epoch` | Julian year, TCB | Epoch of the position | Gaia source table |
| `gaia_g_mag` | mag | Mean G brightness. A smaller number is brighter | Gaia source table |
| `gaia_bp_rp` | mag | Measured colour BP minus RP. A larger number is redder | Gaia source table |

## The star

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `bp_rp_corrected` | mag | Colour corrected for dust between us and the star, from a Gaia model | star file |
| `temperature_k` | K | Surface temperature from a Gaia model | star file |
| `temperature_source` | text | `xp` low resolution spectra, `rvs` high resolution spectra, `hot` model for hot stars. `xp` first, it exists for almost all | star file |
| `temperature_other_k` | K | Temperature from `rvs`, where both exist. A large difference is a warning | star file |
| `distance_pc` | parsec | Distance. Above 50,000 parsec it is doubtful, then `missing_reason` names it too | star file |
| `distance_source` | text | `model`: Gaia model distance. `parallax`: 1000 divided by the parallax, only where the parallax is at least 10 times its error | star file |
| `parallax_snr` | ratio | Parallax divided by its error. The smaller, the weaker any distance | star file |
| `radius_solar` | radius of the Sun | Radius from a Gaia single star model. Empty for distances above 50,000 parsec | star file |
| `luminosity_solar` | luminosity of the Sun | Light output from a Gaia single star model. Empty for distances above 50,000 parsec | star file |

## The marked event in Gaia

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `gaia_event_basis` | text | What time zero of the star file is: `strongest marked visit`, `first marked visit` (no marked visit passed the quality rule), or `no marked visit` (then the first visit) | star file |
| `gaia_event_bjd_tdb` | d, BJD(TDB) | Time of that Gaia visit. Empty without a marked visit | star file |
| `gaia_event_utc` | UTC | The same as a calendar date | calculated |
| `gaia_change_percent` | percent | Change of the G light at that visit against the median of the unmarked visits. Negative is dimmer, positive is brighter | star file |
| `gaia_change_error_percent` | percent | Larger of the published error and the scatter of the unmarked visits | star file |
| `gaia_n_visits` | count | Gaia visits in the star file | star file |
| `gaia_n_marked_visits` | count | Marked visits among them | star file |

## What the report says (read by Neon)

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `report_status` | text | `read and checked`, `read, some values refused`, `form refused`, `finished, not read yet` or `not examined` | forms, check program |
| `report_finding` | text | One sentence: what was seen and the most likely cause | form |
| `report_kind` | text | Kind of event: eclipsing, small body, dust, gas disc, spots, pulsation, outburst, measurement, other, undecided | form |
| `report_extras` | text list | third body, changing depth, extra event, second pair. Only when well supported or likely | form |
| `report_cause` | text | Best cause | form |
| `report_confidence` | text | How sure the report is of that cause: very high, high, moderate, low, not stated | form |
| `report_second_cause` | text | Best other cause | form |
| `report_weakest_point` | text | What speaks most against the best cause | form |
| `report_period_d` | d | Period in the report | form, converted by program |
| `report_period_error_d` | d | Its error | same |
| `report_period_status` | text | confirmed, possible or none, in the words of the report. Not our own check | form |
| `report_interval_d` | d | Time to the next dimming where it differs from the period | same |
| `report_event_bjd_tdb` | d, BJD(TDB) | Time of the event or reference time of the period. Time zero of the star file plus the printed number | calculated |
| `report_event_utc` | UTC | The same as a calendar date | calculated |
| `report_event_error_d` | d | Its error | form |
| `report_duration_d` | d | Duration of the event | form, converted |
| `report_duration_kind` | text | total, half depth, at least, at most, about, or not stated. In blind tests the kind (total or half depth) was named differently in 8 of 108 reports, the number itself was right | form |
| `report_depth_gaia_percent` | percent | Loss of light in Gaia as the report names it, normally at the deepest marked visit, sometimes a mean or a deeper unmarked visit | form, converted |
| `report_depth_full_percent` | percent | Loss of light at the middle of the event, from a fit or a better covered case | form, converted |
| `report_rise_percent` | percent | Largest gain of light the report names, only for a brightening. It can come from another telescope or be a calculated peak, our own Gaia value stands in `gaia_change_percent` | form, converted |
| `report_events` | count | Separate events of this kind seen in all | form |
| `report_false_alarm` | share of 1 | False alarm probability printed in the report | form |
| `report_telescopes` | text list | Surveys that show the event or its rhythm, according to the report | form |
| `report_number_notes` | text | Ranges and words such as `at least`, by column | form |
| `report_next_step` | text | Observation or check the report recommends most | form |
| `report_would_confirm` | text | Result that would support the cause | form |
| `report_would_contradict` | text | Result that would favour another cause | form |
| `report_check_notes` | text | What the check program refused in the form, with the reason | check program |
| `level` | 1 to 5, empty | How well the find is supported, after LEVEL_RULE.md: 1 recalculated, 2 strong candidate, 3 candidate, 4 known or explained, 5 no find. Only in the release table | build_levels.py |
| `level_reason` | text | Why this level, or "not examined one by one". Only in the release table | build_levels.py |
| `follow_up` | text | Follow-up checks that were made after the report, with their date. The report was not changed. Only in the release table | make_release_table.py |
| `level_before_follow_up` | 1 to 5 | The level before these checks. `level` is the newest one. Only in the release table | LEVEL_RULE.md |
| `neighbour_full_check` | text | Can a listed neighbour star within 45 arcseconds cause the Gaia event? `this star`, `no listed neighbour can do it`, `a neighbour is the likely source`, `cannot be decided`. This replaces the coarse first check in the `neighbour_check...` columns, which stays for comparison. Only in the release table | follow_up/NEIGHBOUR_ALL_RULE.md, public Gaia DR4 light curves of the neighbours |
| `neighbour_full_reason` | text | Why. Only in the release table | same |
| `neighbour_full_ground_mixing` | text | Can the light of a bright enough neighbour be mixed into the measurements of ASAS-SN and of TESS? They see a wider patch of sky than Gaia. Only in the release table | same |
| `follow_up_clock` | text | Second look at stars whose rhythm was almost the same in the first recalculation: `the clock of the report holds`, `a slightly different clock fits better`, `still undecided`. Empty: not needed. Only in the release table | follow_up/TABLE_RULES_ADDITION_5.md |
| `follow_up_clock_period_d` | d | The period of the better clock. Only in the release table | same |
| `follow_up_clock_chance` | share | How often a random time does as well. Only in the release table | same |
| `rv_result` | text | Does the velocity of the star follow the dimming? The words are explained in follow_up/RV_RULE.md and follow_up/RV_RULE_ADDITION_1.md. For stars that are not examined one by one the first period of a list is used, if there is one. Only in the release table | same rules, public Gaia DR4 epoch velocities |
| `rv_reason` | text | Why, with the main number. `period close to one year, be careful` stands at periods from 350 to 380 days, because the yearly rhythm of the measurements can look like a real one. Only in the release table | same |
| `rv_visits_used` | count | Gaia visits with a valid velocity. Only in the release table | same |
| `rv_visits_all` | count | All visits with an entry, valid or not. Only in the release table | Gaia DR4 |
| `rv_mean_km_s` | km/s | Mean velocity. Only in the release table | calculated |
| `rv_spread_km_s` | km/s | Spread of the single velocities (robust). Only in the release table | same |
| `rv_typical_error_km_s` | km/s | Typical error of one velocity. Only in the release table | Gaia DR4 |
| `rv_half_amplitude_km_s` | km/s | Half of the full swing in the rhythm of the dimming. Only in the release table | follow_up/RV_RULE.md |
| `rv_half_amplitude_error_km_s` | km/s | Its error. Only in the release table | same |
| `rv_period_used_d` | d | Period of the swing, the one of the report or twice as long. Only in the release table | same |
| `rv_chance` | share | How often chance alone would do as well. Only in the release table | same |
| `rv_mass_function_sun` | solar masses | Smallest possible mass of the unseen body, if only one star shines. Round orbit, for an oval orbit with its shape. Only in the release table | same |
| `rv_limit_km_s` | km/s | No swing seen: it is smaller than about this. Only in the release table | same |
| `rv_heavy_dark_companion` | text | `worth a look`: the unseen body is heavier than half a Sun, whatever the bright star weighs. A hint, no proof. Only in the release table | same |
| `rv_no_data_reason` | text | Why Gaia lists no velocity. Only in the release table | calculated |
| `public_spectra` | text | Public spectra of this star with their number, for example `LAMOST DR11: 3; GALAH DR4: 1`. They exist, we have not analysed them. Empty: no spectrum found in these two catalogues. Same star means closer than 2.5 arcseconds, so a fast moving star can be missed. Only in the release table | match_spectra.py, LAMOST DR11 v2.0 and GALAH DR4 |
| `public_spectra_best_sn` | ratio | Best signal to noise among them, in red light: `snrr` of LAMOST, `snr_px_ccd3` of GALAH. The two scales are not quite the same. Empty also where the catalogue gives no usable value. Only in the release table | same |
| `public_spectra_class` | text | What the LAMOST program says about its spectra: kind and spectral type, for a galaxy or a quasar the redshift. Made by a program there, not by us, and it can be wrong. Only in the release table | LAMOST DR11 v2.0 |
| `not_a_star` | text | Filled for an object that is no star: a public spectrum says quasar, or Gaia lists the core of a galaxy and measured no distance. Distance, temperature, size and luminosity are then empty. Empty here does not prove that the object is a star. Only in the release table | make_release_table.py |
| `old_archives` | text | Only for ten stars, a test. Did the star change in the same way long before Gaia? `earlier event`, `nothing seen, although it would have been visible` or `says nothing`, each with the archive and the years. ASAS-3 is a camera survey, DASCH are the photographic plates of Harvard. An earlier event is a hint, no proof. Empty: not asked. Only in the release table | follow_up/old_archives.py, follow_up/OLD_ARCHIVES_RULE.md with additions 1 and 2 |

## Our own recalculation

It confirms a repeated dimming, not its cause.

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `recalc_result` | text | confirmed, seen in two surveys, seen in one survey, undecided, not confirmed, `not possible` or `not done yet` | recheck_dimming.py |
| `recalc_reason` | text | Why | same |
| `recalc_period_d` | d | Period found by our program. It searched within 2 percent of the period of the report | same |
| `recalc_period_agrees` | yes, no | Does it agree with the report? | same |
| `recalc_period_difference_percent` | percent | Found period against the period of the report. A strict test calls a difference of a hundredth of a percent "another period". Changes no verdict and no level. Only in the release table | make_release_table.py |
| `recalc_events` | count | Separate dimmings that the first telescope saw. The other telescopes can have seen more, they are not counted here | same |
| `recalc_strength` | sigma | How clearly all of them together stand out | same |
| `recalc_strength_without_best` | sigma | The same without the strongest single dimming | same |
| `recalc_depth_percent` | percent | Mean loss of light in the first survey | same |
| `recalc_depth_error_percent` | percent | Its error | same |
| `recalc_first_telescope` | text | Survey that sets the clock alone | same |
| `recalc_second_telescope` | yes, no, not possible | Do the other surveys dim at the predicted time? | same |
| `recalc_second_strength` | sigma | How clearly the others show it together | same |
| `recalc_chance` | share of 1 | How often mixed up data reach the same strength by chance. The smallest value possible is 0.0099, that means none of 100 trials did | same |
| `recalc_all_telescopes` | text | Depth, strength and number of points for each survey | same |
| `recalc_note` | text | Hint at half or double the period | same |
| `recheck_without_tess_result` | text | Second recalculation without TESS, only for dimmings longer than one day: slow changes are removed from TESS data, so TESS can outvote Gaia there. Never replaces `recalc_result` and is not used for the forecast | recheck_dimming.py, run without TESS |
| `recheck_without_tess_period_d` | d | Period found in that run | same |

## Lists, other teams, new or known

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `list_status` | text | listed as eclipsing or transiting, listed as another variable, only in an unvetted list, only a listed star nearby, or in no compared list | stars46337_v2.csv |
| `list_entries` | text | Every list with the class it gives, own star only | same |
| `list_periods_d` | text, d | Every list with its period | same |
| `list_unvetted` | text | Entries in lists of mere candidates | same |
| `other_teams` | text | Public works of others that name this star, with what they say | reported_elsewhere_v6_final.csv, stars46337_v2.csv |
| `first_listed` | text | Only for stars whose rhythm another team reported too: `another team first`, `version 1.0 first` or `day not known`. Version 1.0 (17 December 2026) listed dimmings, not rhythms, so `version 1.0 first` means that the dimming stood there before the other team made the rhythm public. Only in the release table | first_reports.py |
| `first_listed_text` | text | The same as one sentence, with the names and days. Only in the release table | same |
| `novelty` | letter | A to E by the novelty rule. Only for examined stars | novelty.py |
| `novelty_text` | text | A no earlier report found, B possible new finding on a known star, C confirmed, D already reported, E not decided. Where our own checks do not fully support an A or B, the text names the gap: `but our own checks leave a gap: ...`. No gap means that the recalculation sees the dimming in two surveys, with a chance of at most 1 percent, and that no listed neighbour can cause it. The letter does not depend on this. This holds for `stars.csv`. In `stars_v2.csv` such a text still ends with `not checked yet` | same, gap from make_release_table.py |
| `novelty_credit` | text | Team that reported this very effect | same |
| `novelty_reason` | text | Why this letter | same |
| `novelty_compared_on` | date | State of the compared lists and works | build_table.py |

## Neighbours

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `neighbours_5arcsec` | count | Gaia DR4 sources within 5 arcseconds | Gaia field table |
| `neighbours_45arcsec` | count | Gaia DR4 sources within 45 arcseconds | Gaia field table |
| `neighbours_without_flux` | count | Those among them without a mean G flux in the stored table. They do have a G magnitude, but the neighbour rule works with fluxes | Gaia field table |
| `neighbour_nearest_bright_arcsec` | arcsec | Distance of the brightest neighbour within 5 arcseconds | Gaia field table |
| `neighbour_nearest_bright_delta_g` | mag | Its G brightness minus that of the star. Positive is fainter | Gaia field table |
| `neighbour_strongest_light_percent` | percent | Light of the brightest neighbour within 45 arcseconds, compared with the star (100 is equally bright). From mean G fluxes, from G magnitudes where the flux is missing | Gaia field table |
| `neighbour_strongest_arcsec` | arcsec | Its distance | Gaia field table |
| `neighbour_check` | text | `no listed neighbour can do it`, `this star`, `cannot be excluded`, `cannot be decided`, `not possible` | rule NEIGHBOUR19, step 0, and the full check of 19 stars |
| `neighbour_check_reason` | text | Why | same |
| `neighbour_check_with_magnitudes` | text | The same check, but a neighbour with a G magnitude and no mean flux gets its light from the magnitude. Added after the first build, when it showed that all 24,616 neighbours without a mean flux have a magnitude. `neighbour_check` keeps the rule as it was fixed before the first result, and only that one is used elsewhere | same, TABLE_RULES_ADDITION_2.md |

## What a closer look promised

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `payoff_score` | points | Points of our ranking of 22 December: how much a closer look promised before any analysis. No probability and no result | payoff_v7.csv |
| `payoff_reason` | text | What the ranking noted, for example why it held a star back | payoff_v7.csv |

## Next dimming

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `next_dimming_utc` | UTC | Middle of the next dimming after the date in `next_dimming_after` | next_dimming.py |
| `next_dimming_bjd_tdb` | d, BJD(TDB) | The same | same |
| `next_dimming_error_d` | d | Error (one sigma) | same |
| `next_window_start_utc` | UTC | Begin of the time in which it should be seen | same |
| `next_window_end_utc` | UTC | End of that time | same |
| `next_dimming_quality` | text | good, wide, `not predictable` | same |
| `next_dimming_reason` | text | Why | same, TABLE_RULES.md |
| `next_dimming_after` | date | Forecast counts from here | build_table.py |

## Guide for stars not examined

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `guide_group` | text | One of the four groups. A hint, not a finding | guide.csv, `group` |
| `guide_rank` | count | Place inside the group | guide.csv, `rank_in_group` |
| `guide_reason` | text | One sentence | guide.csv, `reason` |
| `guide_first_step` | text | What to do first | guide.csv, `what_to_do_first` |

## Change against release 1.0

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `v1_class` | text | `candidate_class` in release 1.0 | release 1.0 table 15 |
| `v1_reviewed` | yes, no | One of the 1,914 stars reviewed for release 1.0 | stars46337_v2.csv, `in_1914` |
| `v1_change` | text | stays, corrected, open, or withdrawn from the shortlist | correction.csv, `status` |
| `v1_old` | text | Old entry | correction.csv, `old_statement` |
| `v1_new` | text | New entry | correction.csv, `new_statement` |
| `v1_change_reason` | text | Why | correction.csv, `reason` |
| `v1_still_open` | text | What is still open | correction.csv, `still_open` |

## Where it comes from

| Column | Unit | Meaning | Source |
| --- | --- | --- | --- |
| `analysis_model` | text | Model that wrote the report: Claude Opus 5.6, Claude Opus 5.5 or GPT-6.3 Astra | case.json in the ZIP whose report equals the file in the reports folder |
| `analysis_effort` | text | Setting of the model as recorded there | same |
| `analysis_date_utc` | date | Day of the last recorded step of the analysis | same |
| `analysis_infrared` | yes, no | Did the model get the infrared file too? | same |
| `report_file` | text | File name of the report, `NNNNN.md` | reports folder |
| `missing_reason` | text | Reasons for empty cells, see above | build_table.py |
