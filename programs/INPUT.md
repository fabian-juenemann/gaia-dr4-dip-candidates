# Input for your own star

The upper part describes the star files. The part "Input of the large table, the guide and the correction" describes everything behind it.

One folder per star with three files. `fetch/get_star.py` loads them for a real star, `make_test_stars.py` writes five complete examples with invented stars. All CSV files use `;` between the columns and a point in decimal numbers. An empty field means unknown and stays unknown. Times are MJD in the time scale TDB, corrected to the centre of the solar system. The names of the output files, `kopf.txt`, `werte.txt` and `lesen.py`, are German for head, values and read. The AI models were given files with these names, so they stay.

## gaia.csv

One row for each visit of Gaia, sorted by time.

| Column | Meaning |
| --- | --- |
| `time` | Time of the visit in G |
| `g_flux`, `g_flux_error` | Mean G flux of the visit and its error, in electrons per second |
| `marked` | 1 if the visit was picked out as a strong deviation, else 0 |
| `sign` | `dip` or `bright` for a marked visit, may be empty |
| `mask_failed` | 1 if the quality check rejects the visit |
| `phot_bit7` | 1 if at least one detector reading was left out of the mean |
| `g_n_obs` | Number of detector readings in the mean |
| `scan` | Direction of the scan in degrees |
| `epoch_blended`, `epoch_multipeak` | 1 if the image was blended or had several peaks |
| `bp_flux`, `bp_flux_error`, `rp_flux`, `rp_flux_error` | The same for the blue and the red band |
| `bp_offset_s`, `rp_offset_s` | Seconds between G and that band |
| `bp_clean`, `rp_clean` | 1 if the colour value is usable |

Which visits are marked is your decision. In the release the detector of version 1.0 made the first choice. `fetch/get_star.py` marks a visit that deviates by at least 5 times the usual scatter, 5 times its error and 1 percent. It sets `mask_failed` to 1 if fewer than 3 detector readings stand behind the value. The check of the release looked at each reading and was stricter.

## series.csv

One row for each measurement of another telescope: `survey` (`asassn`, `ztf` or `tess`), `group` (a number for each series), `time`, `value`, `error`. ASAS-SN and ZTF come in magnitudes with an error. TESS comes as flux divided by its usual level, and its error is estimated from the scatter.

## facts.json

| Key | Meaning |
| --- | --- |
| `star` | Name of the star, never written into the star file |
| `as_of` | Date in the form YYYY-MM-DD. Forecasts in the star file start here |
| `series` | One entry for each series in series.csv: `survey`, `group`, `kind` (`V`, `g`, `zg`, `zr`, `zi`, `det`, `sap`), `scale` (`mag` or `flux`), `status` (`ok`, or a word that says why it is not used). TESS also needs `sector`, `provider` and `priority`. Only one series for each sector is used, the one with the smallest `priority` |
| `catalogue_periods` | Known periods: `source`, `role` (`eclipse`, `transit`, `rotation`, `orbit`), `period_d`, `error_d` |
| `stellar` | Known facts such as `temperature_k`, `radius_solar`, `distance_model_pc`. The function `stellar` in `starfile/write.py` lists all names it takes |
| `field` | Neighbours: `index`, `q` (light of the neighbour as a share of the light of both), `projected` (distance along the scan in milliarcseconds). Also position shifts at marked visits, see the function `field` in `starfile/write.py` |
| `main_row` | Optional. The visit that becomes t = 0, counted from 0. Without it the program takes the strongest mark |
| `earlier_periods`, `accepted_by_colour` | Optional. Results of earlier searches, and visits that were marked because of their colour |

`fetch/get_star.py` adds two keys that the star file does not use: `loaded` says what each source answered, `stars_within_45_arcsec` lists the neighbours in Gaia with their distance and their light compared with the star.

A series in which ZTF is too bright or too sparse for a safe use is left out by the program and says so in the star file.

# Input of the large table, the guide and the correction

`python make_test_lists.py FOLDER` writes a small invented example of every file named here. `table/make_inputs.py` puts such a folder together with your star files, reports and forms. The file names are those of the release. CSV files use `,` between the columns, those marked with (;) use `;`. All files must hold the same stars. An empty field means unknown or not found.

## Folders with one entry per star

`NNNNN` is the star number with five digits. `make_inputs.py` writes all of them.

| Place | Content |
| --- | --- |
| `reports/NNNNN.md` | The report. A star without one counts as not examined |
| `forms/NNNNN.json` | The checked form from `reading/check_form.py` |
| `stars/NNNNN/kopf.txt` | Head of the star file, only for `check_table.py` |
| `recheck/NNNNN/claims.csv`, `out.csv` (;) | Input and result of `recheck_dimming.py` for this star |
| `recheck_no_tess/NNNNN/` | The same for the second recalculation without TESS |

## Files in the folder `in`

| File | Read by | Content |
| --- | --- | --- |
| `star_numbers.csv` (;) | all | `number` from 1 without a gap, and `key`, any text that names the star. The other files call it `tkey` |
| `stars46337_v2.csv` | all | What the stored catalogues say, see below |
| `payoff_v7.csv` | table, guide | Our ranking before any analysis, see below. A star without a marked Gaia visit has no row |
| `15_runlist_classes_v1.csv` | table | `source_id` and `candidate_class` of version 1.0 |
| `basics.csv` | table | From the Gaia source table: `star`, `source_id`, `ra`, `dec`, `ref_epoch`, `phot_g_mean_mag`, `bp_rp` |
| `neighbours.jsonl` | table | One line per star: `star`, `known` (has the star itself a mean flux), `near`: for each Gaia source within 45 arcseconds, nearest at the start, its distance in arcseconds, its light divided by that of the star, and true if this comes from mean fluxes or false if from magnitudes |
| `facts_*.json`, `clock_*.json` | table | Values from the head of the star files, and the absolute times (MJD, TDB) of the Gaia visits. Written by `make_inputs.py` |
| `provenance.jsonl` | table | One line per stored analysis: `star`, `model`, `effort`, `infrared`, `utc`, and the SHA-256 of the report in `report` and `original`. May be empty, then the table says that the model is not recorded |
| `others/neighbour19.csv` (;) | table | Result of a full neighbour check: `rank` (the star number), `class_version_1`, `class_final`. May have no row |
| `others/reported_*.csv` | table, guide | Works of other teams, see below. May have no row |
| `16_two_family_review_1914_v1.csv` | correction | Table 16 of version 1.0: `source_id`, `reader_a_verdict`, `reader_a_feature`, `reader_a_reason`, the same for `reader_b`, `novelty_status`, `in_shortlist`, `pixel_audit_verdict` |
| `recheck_1914_v1.csv` (;) | correction | Our program check of version 1.0: `star`, `class`, `label_problem`, `proposed_wording`, `missing_check`, `check_first_reason`, `credit_to`, `all_lists_today` |

`build_correction.py` also wants a file with the SHA-256 of its four inputs, in the form that `sha256sum` writes.

## stars46337_v2.csv

| Column | Meaning |
| --- | --- |
| `tkey`, `source_id` | Key and Gaia number of the star |
| `match_class` | `E` listed as eclipsing or transiting, `V` as another variable, `C` only in an unchecked list, `N` only an entry close by, `0` in no list |
| `layer` | `VET` in a checked list, `GAIA` only in tables of Gaia, `WEAK` only unchecked or close by, `NONE` |
| `listed_classes` | Entries as `list=letter:class`, separated by a space, an upright bar and a space, for example `VSX=E:EA`. `VERSION` in `build_table.py` holds the known list names |
| `listed_periods_d` | Entries as `list=days` |
| `unvetted_lists` | Entries in unchecked lists as `list=C:class` |
| `near`, `near_or_open_lists` | Entries close by, as text with the distance, and as `list=letter:class:neighbour` or `:open` if it may be the star itself |
| `pub_best`, `pub_sources`, `pub_says`, `pub_exact_number` | Best hit in public works. `pub_best` starts with 1 dimming search, 2 lens, 3 list of eclipses, transits or orbits, 4 raw preselection, 5 star cluster list, 6 other subject |
| `pub_official_microlensing`, `gaia_multiple_star_entry`, `in_1914` | 1 or 0: official lens event, listed by Gaia as a multiple star, reviewed for version 1.0 |
| `gaia_dr4_tables` | Names of the Gaia tables with the star. Only `science_alerts` is used |
| `eb_period_d`, `orbit_period_d`, `ph_period_check` | Period of Gaia for eclipses and for the orbit, and `different` if a checked list has another one |
| `triage_known_tags` | What version 1.0 knew about the star, separated by `;` |
| `ev_t_first_marked` | Time of the earliest marked visit in the Gaia time scale, only for `check_table.py` |

## payoff_v7.csv

| Column | Meaning |
| --- | --- |
| `payoff`, `size_step`, `nights` | Points, step of the size, nights of outside data. They only set the order |
| `gate_reason`, `signs_text` | Notes in words |
| `side`, `size` | `dip` or `bright`, and the change as a share of 1 |
| `n_valid`, `evidence_gaia`, `colour` | Accepted Gaia visits, step of evidence, and `True` if the colours agree |
| `risk_reason` | What speaks for a false signal, separated by `; `. `MARKS` in `build_guide.py` holds the words that count |
| `simultaneous`, `repeats`, `repeats_strong`, `n_further`, `sharp` | Outside surveys (`asassn`, `ztf`, `tess`) with the same event within 3 hours, with repeats, with strong repeats, number of repeats, surveys with short dips |
| `source`, `period_source` | `secured` if no neighbour can make the signal or the period |
| `phase` | Place of the dip in the listed orbit, starts with `inside`, `outside` or `fits half` |
| `signs`, `c_secured`, `routes`, `notes` | Letters of the signs in section 4 of `GUIDE_RULE.md`, which changes are secured (`depth`, `timing`), way of the search, notes |
| `own_period`, `any_own`, `cross_sources` | Period found by our search, whether there is one, surveys that show it |
| `sees`, `surveys` | Surveys deep enough for an event of this size, and all surveys with data |

## Works of other teams

`reported_finished_v3.csv`, `reported_elsewhere_v6_final.csv`, `reported_elsewhere_v5_final2.csv` and `reported_elsewhere_v4.csv` have `number` (the star number), `mark`, `source`, `date`, `what_it_says`, `note`, `other_sources`. The table takes the row from the file that stands nearest to the start of this list. `reported_five_papers_v1.csv` has `number`, `mark`, `paper`, `what_it_says`. The marks: `OUT` the team explained the event, `MARK` and `ASK` it published the star as a candidate or with another result, `STAY` it only names the star, `NONE` nothing.

`newworks_20261223.csv` is optional and holds a later comparison: `number`, `source`, `date`, `what_it_says`, `list_class` and `period_d` (what the work reports, empty when it gives nothing firm) and `weak` (`yes` for a candidate, a failed test or another reading). A row with class, period and `weak` = `no` counts like an entry in a checked list. An optional column `effects` names what the work reports, with `|` between the words, for example `eclipsing|second pair`. Then the novelty rule counts these effects as reported.

`first_reports.csv` is made by `table/first_reports.py` from that list and a file with the first public day of each work. `make_release_table.py` takes it with `--first-reports` and fills `first_listed` and `first_listed_text`.

`newworks_guide_20261223.csv` is optional too, for `build_guide.py`: `number`, `mark` (`OUT` when the work explains the star), `source`, `what_it_says` and `pub_best` (`4 ...` a raw list of a search for dimming stars, `6 ...` a work on another subject). Such a star leaves the group `start here`.

## Input of the follow-up checks

`python make_test_follow_up.py FOLDER` writes a small invented example of the CSV files. They use `,` between the columns. `star` is always the star number.

| File | Read by | Content |
| --- | --- | --- |
| `RvsEpochParametersSingle.csv` | `build_rv.py`, `build_rv_oval.py` | One row per visit of Gaia: `star`, `obs_time_rv` (days, plus 2,455,197.5 gives BJD), `radial_velocity` and `radial_velocity_error` in km/s, `rv_validity_flag`, `rv_outlier_condition` (0 or empty is good). `fetch_rv.py` writes it with all columns of Gaia |
| `RvsEpochParametersDouble.csv` | the same | One row per visit with two sets of lines. Read are `star` and `transit_id`, the number of the visit |
| `neighbours_all.csv` | `build_levels.py`, `make_release_table.py` | Result of `neighbour_all.py judge`. Read are `result`, `result_with_magnitudes`, `reason` and `ground_mixing` |
| `spectra.csv` | `make_release_table.py` | One row per public spectrum, from `match_spectra.py`. Read are `survey`, the signal to noise in red light, `snrr` for LAMOST or `snr_px_ccd3` for GALAH, and from LAMOST `class`, `subclass` and the redshift `z` |
| `old_archives.json` | `make_release_table.py --archives` | Result of `old_archives.py judge`, any file name. Read are `result`, `clean_nights`, `first` and `last`. Not needed, without it the column `old_archives` stays empty |
| `timing.jsonl` | `make_release_table.py` | One answer of the AI model to `texts/timing_prompt.txt` per line. A star without a line counts as steady. Example in `example/texts` |

`neighbour_all.py gaia` reads two tables of Gaia DR4 in the Parquet format. `--field` has one row for each star within 45 arcseconds of a target, the target too: `target_source_id`, `source_id`, `ra`, `dec`, `ref_epoch`, `pmra`, `pmdec`, `phot_g_mean_mag`, `phot_g_mean_flux`. `--visits` has one row per visit of a target: `source_id`, `g_time`, `g_flux`, `g_flux_error_renormalized`, `g_flux_error`, `bp_flux`, `rp_flux`, `scan_pos_angle`, `valid`, `marked`. We made both ourselves from the public tables, those programs are not here.

## Extra files for check_table.py

Both are optional. `--list` is an older list of the same stars, made apart from the table: `star`, `source_id`, `time_mjd_tdb`, `change_percent`, `luminosity_solar`, `radius_solar`, with `;` between the columns. `--release1` is table 01 of version 1.0. We used both for the release, our list had other column names.

## Texts

`plain.jsonl` and `contradict.jsonl` hold one answer of the AI model per line, in the form that the prompts describe. `finds/NNNNN.json` is one find card, described in `texts/FIND_TASK.md`. A card may also have `follow_up`, values from the later checks. Examples are in `example/texts`.
