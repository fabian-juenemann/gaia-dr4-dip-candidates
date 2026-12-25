# Changes from release 2.0 to version 2.1.0

Release 2.0 was published on 23 December 2026 at 23:26 UTC. It gave 1,094 of 2,649 examined stars the letter A, "no earlier report found". On 24 and 25 December 2026 we opened 4,912 works of others, then also the large ZTF data set of Healy et al. Many of our stars had been reported before. Version 2.1.0 says so at every star.

The original data stay the basis. No measurement, period, depth, chance or cause of release 2.0 was changed. The published letter and level stay beside the new ones.

## What an earlier report means here

- Counted are reports that were public before release 2.0. Of all 46,337 candidates, 12,242 have one: 1,340 of 2,649 examined stars, 3,306 of 15,936 stars of the guide, 7,596 of 27,752 other candidates.
- Of the 1,340 examined stars, 1,321 were reported before version 1.0 (17 December 2026) and 19 between version 1.0 and release 2.0.
- For 708 of the 1,340 we found the first report only in the later search. For 632 release 2.0 already named that work.
- The first report is an own finding of another team at 388, an unsure hint at 68, and an unchecked automatic list at 884.
- Published letters of the 1,340: A 540 of 1,094, B 357 of 722, C 293 of 502, D 8 of 9, E 142 of 322.

The best earlier report of each star decides in which column it counts. The three columns add up to the total. The total alone says too little, please never quote it without the split.

| Group | Total | At least one own finding of another team | Else at least one unsure hint | Only unchecked automatic lists |
| --- | --- | --- | --- | --- |
| Examined stars | 1,340 | 551 | 79 | 710 |
| Published letter A | 540 | 194 | 29 | 317 |
| Published letter B | 357 | 156 | 24 | 177 |
| Published letter C | 293 | 150 | 10 | 133 |
| Published letter D | 8 | 7 | 1 | 0 |
| Published letter E | 142 | 44 | 15 | 83 |
| Published level 1 | 524 | 240 | 31 | 253 |
| The 160 finds of 2.0 | 82 | 30 | 4 | 48 |
| Guide stars | 3,306 | 990 | 123 | 2,193 |
| Guide group start here | 54 | 47 | 0 | 7 |
| All 46,337 candidates | 12,242 | 3,699 | 451 | 8,092 |

- The largest unchecked automatic list is that of V. B. Kostov et al. (public since 5 June 2025), candidates for eclipsing pairs from TESS. It names 5,068 of the 46,337 candidates. Release 2.0 already named it as a list, here it also counts as an earlier report. The vetted catalogue of the same authors is another list, it counts among the catalogues.
- The ZTF data set of B. F. Healy et al. (public since 28 November 2023) sorts stars by two programs. It counts as an unchecked automatic list only where both call the star eclipsing. Where they call it variable, it is only named in `known_before`.
- Three automatic lists of Y. Kochenin (GitHub YourKey/gaia-dr4-anomalies, 12 and 13 December 2026) add many stars. They count like every other unchecked automatic list. Two of them rest on the faintest single Gaia point of a star, so one bad point is enough to get into the list.
- An unchecked automatic list or an unsure hint alone changes no letter and no level. We tested it: without all these entries the letters and levels are the same.
- 762 examined stars stand in works that list another change of their light and report no dimming, for example as a rotating or pulsating star. They do not count as an earlier report. The column `known_before` shows them. By letter of version 2.1.0: A 129, B 218, C 342, D 12, E 61.

## Known before, and new from us

Two columns stand side by side for the 2,649 examined stars.

- `known_before` says what stood where before release 2.0, with name and day.
- `new_from_us` says what our analysis adds. 842 stars say "A confirmation, nothing more" (letters C and D). 1,498 stars name a new point or our own checks (letters A and B). At 309 stars it is not decided (letter E).
- `first_named_as_candidate` says who had the star first as eclipsing, transiting or dimming: a catalogue or list of variable stars 708, this catalogue 808, another team 246, an unchecked automatic list 721, nobody 122, an unsure hint of another team 44. It names version 1.0 of this catalogue only where no list and no work had the star as such before. 131 stars had been judged as no dimming by version 1.0. There the cell says "not named as a candidate by version 1.0, listed there as no dimming" and names another first one only where there is one. A copy of a list tells us no day of the single entry, the cell says so.
- At 243 stars (163 with letter A) our rhythm is that of an orbit in the Gaia DR4 table of ESA. We name the dimmings on it as new, not the rhythm.
- Third bodies: 159 stars show signs of one. At 123 of them a wide orbit already stands in the Gaia DR4 orbit table of ESA. There only the link to the dimmings can be ours. At 29 of them a list of candidate triple stars (A. Roberts, 20 December 2026 or before) names the pair and the orbit together. There we claim nothing about the third body, and where this effect was the reason for the letter, the letter is now D (17 stars). This list is no report of a dimming, so `earlier_report` does not count it.
- Where an earlier entry gives another simple multiple of our rhythm, `new_from_us` and `known_before` say which one, for example "a quarter of ours".

## Early releases of this catalogue

1,065 stars (218 examined, 847 of the guide) stood as candidates in an early release of 2 to 4 December 2026, before any report of a dimming by others that we know, unchecked lists included. Catalogues had some of them earlier as variable stars, the note says so. We withdrew these releases on 5 December 2026 to rework them. Only a few of these entries can still be checked in the public DOI record, for the others readers have only our word. So the columns `early_release` change no letter, no level and no statement about who was first.

## Our own result

Our result comes from our own analysis of the measurements, made without knowledge of these reports. The analysing model got a file without a star name. It was told to use no network and not to look for the identity of the star. We searched all 2,649 analysis reports for the names of the main works, authors and archives and found none.

`independent_confirmation` says how far an earlier report supports our rhythm. The limit is 1 percent everywhere. The same, double, half, triple and a third of our rhythm count as fitting. Every other rhythm counts as "rhythm differs". Where it is another simple multiple, for example five times ours, the sentence names it. For the letters NOVELTY_RULE.md knows only the same, double and half. So a star whose earlier entry gives three times or a third of our rhythm keeps the letter B, and the full rhythm is shown as ours. The words in `earlier_reports.csv` are the same: same, double or half, triple or third, other, not comparable.

| Value | Stars | Published letter A or B | Meaning |
| --- | --- | --- | --- |
| yes | 471 | 306 | Another team reported this very star as its own finding, with our rhythm |
| rhythm fits, but the authors doubt their own result | 34 | 15 | Their list has our rhythm, their own check doubts the entry |
| rhythm fits an unsure hint | 31 | 20 | Their work calls it a candidate or a first sign |
| rhythm fits an unchecked automatic list | 140 | 62 | Their list was made by a program. In some lists the entry or the one period was picked because it fits ours |
| rhythm fits, but their entry names a star close by | 22 | 16 | Their entry stands at a neighbour, probably the same signal |
| rhythm differs | 55 | 38 | They give another rhythm |
| rhythm not comparable | 587 | 440 | They give no rhythm of their own from dimmings, or we give none |
| all | 1,340 | 897 | |

- At 698 of 1,340 stars some earlier entry has a fitting rhythm. Only the 471 with "yes" are a plain confirmation.
- Most confirmations rest on catalogues that were made by programs: 344 of the 471 on the catalogue of J. Montes, whose author looked at 256 of its 100,000 entries, and 47 on that of IJspeert et al. (2024). `earlier_report_plain` says so at each of these stars. Such an entry confirms the rhythm. It does not show that a person looked at the star.
- Every star with a fitting rhythm names the report behind it in the columns `confirming_report_...`. At 220 stars this is a later report than the first one. It was always public before release 2.0.
- Our files for the analysis held values of the Gaia catalogue. At 236 of the 698 stars, and at 115 of the 471 with "yes", Gaia DR4 also gives this rhythm in its eclipse table or its orbit table. There our period is not fully separate. The column `rhythm_also_in_gaia_dr4` marks these stars.
- At 7 stars the other work gives only the orbit of the Gaia catalogue (1379, 2353, 2390, 4248, 4279, 11128, 14732). This counts as not comparable, not as a confirmation.

## Letters and levels

The frozen programs `novelty.py`, `build_levels.py` and `build_guide.py` ran without a change. As a control they gave back the published letters and levels of all 2,649 stars from the old input.

| Letter | Release 2.0 | Version 2.1.0 |
| --- | --- | --- |
| A, no checked earlier report found | 1,094 | 893 |
| B, known star, possible new finding | 722 | 605 |
| C, confirmed | 502 | 813 |
| D, this effect already reported | 9 | 29 |
| E, not decided | 322 | 309 |

Moves: A to B 25, A to C 165, A to E 11, B to C 114, B to D 18, B to E 10, E to C 32, E to D 2. All other letters stay.

| Level | Release 2.0 | Version 2.1.0 |
| --- | --- | --- |
| 1 | 764 | 541 |
| 2 | 932 | 825 |
| 3 | 365 | 364 |
| 4 | 511 | 842 |
| 5 | 77 | 77 |

Moves: 1 to 2 15, 1 to 4 208, 2 to 4 122, 3 to 4 1.

- 17 stars go to D because of the list of candidate triple stars.
- 17 stars go to E because the only fitting entry stands at a neighbour that cannot be told apart from our star (TABLE_RULES section 5): 65, 117, 160, 2567, 2706, 3004, 3601, 4196, 5051, 5206, 6490, 6566, 6692, 8706, 9091, 9475, 17676.
- 3067 goes to E, because C. Lenhart marked the star by hand as one with dimmings, but named no cause and no rhythm.

Of the 893 stars that keep the letter A, 22 have an unsure hint and 317 only an unchecked automatic list as an earlier entry. By point 5 of the rule such an entry does not make a star known, and it is named. Of the 541 stars on level 1, 303 have an earlier report (38 an own finding of another team, 18 an unsure hint, 247 only an unchecked automatic list) and 238 have none.

## The 160 finds of release 2.0

- 82 of 160 have an earlier report (30 an own finding of another team, 4 an unsure hint, 48 only an unchecked automatic list). For 36 of them release 2.0 already named that work, 46 are new to us.
- Confirmation: yes 21, rhythm fits, but the authors doubt their own result 4, rhythm fits an unchecked automatic list 6, rhythm fits, but their entry names a star close by 1, rhythm differs 5, rhythm not comparable 45.
- 8 go from letter A to B: 72, 156, 3114, 3558, 3629, 4540, 4783, 5188. The dimming star was known, the extra effect (a third body or changing depths) was not found in the other work. Where the orbit of the third body stands in the table of ESA, only its link to the dimmings is ours. Moves of levels: 1 to 4 2.
- New text in `novelty_reason` says that the wide orbit of a third star already stands in the Gaia DR4 orbit table of ESA at 91 examined stars. Not all of these belong to the 160.

## The new selection of finds

The column `find_status` holds our own preselection. AI and we made it, not astronomers. 53 stars are a find, 137 are also unusual, and 50 left, each with its reason. "Left" means: stood among the 160 finds of release 2.0 and is no longer in the preselection. Of the 53 finds, 23 have an earlier report (6 with an own finding of another team). Their letters are A 15, B 25, E 13. E means that it is not decided whether the star was known.

## Guide stars

All 54 stars of the group "start here" with an earlier report are marked, of 927 in that group. 219 guide stars would change their group by the frozen rule, 118 of them because every own finding of another team counts as an explanation there (see `ambiguities.csv`). Stars that Gaia saw brighter keep their group, because a list of eclipses does not confirm a brightening. The published group and rank stay in the table. The answer of the rule stands in `guide_group_2_1`. These stars have no analysis of their own in release 2.0, so nothing there is a confirmation.

At 8 guide stars (789, 832, 940, 1113, 1293, 12891, 14853, 15016) the work of the other team reports no dimming or rejects it. They have no earlier report, `known_before` names the work.

## The new list of earlier reports

`earlier_reports.csv` came out of a working list of ours of 25 December. This is what changed against that list. A spreadsheet cuts the 19 digits of `source_id`, please use `gaia_dr4` there. It is the same number as text.

- Days: for one GitHub project the old list gave the start of the project, 14 October 2026, instead of the day of the star, or the local day of the author instead of the UTC day. We read the history of the projects and took the first commit that names the star. First day later than before: examined 8, guide 23, other candidate 7. Example: stars 12930 and 15106 were first public on 24 November 2026 at 03:52 UTC, not on 23 November.
- Stars whose first report moved between the times, through a measured day or an added report: examined: before 1.0 to between 1.0 and 2.0, 5 stars (1345, 2390, 3239, 4216, 15109); examined: after 2.0 to before 1.0, 12 stars (1563, 1698, 1876, 2570, 3859, 4802, 4968, 6518, 9376, 15898, 16264, 17101); examined: between 1.0 and 2.0 to before 1.0, 9 stars (1747, 1940, 2220, 2499, 3206, 4248, 4839, 4919, 14572); guide: between 1.0 and 2.0 to before 1.0, 21 stars (1488, 1730, 2029, 2403, 2912, 3413, 4219, 7405, 7712, 7887, 9563, 11599, 12131, 12599, 14235, 14366, 14837, 16059, 16634, 16818, 17535); guide: before 1.0 to between 1.0 and 2.0, 1 stars (8878); other candidate: between 1.0 and 2.0 to before 1.0, 34 stars; other candidate: after 2.0 to before 1.0, 4 stars; other candidate: before 1.0 to between 1.0 and 2.0, 2 stars.
- Still uncertain days: examined 0, guide 0, other candidates 1. They are marked "start of the project, the star may have come later".
- Periods: at 67 stars the period stood in the work, but not in the old list. We looked it up and give the place in `period_place`. For star 8724 the only place is our own note of 23 December.
- No day lies before the work was public. 17 stars had such a day (three records of R. Clinton, and the projects osimon8/lmc-transits, carson-olaf/gaia-dr4-deep-dimming and CraigVG/wd-fading-gaia-dr4).
- Original authors: the collection of A.-Y. Zhou (doi:10.5281/zenodo.25402338) takes many stars from works of others. At 38 stars the original author is now named with the day of that work. We did not open these papers, the day basis says that the collection is our source. At 4 stars the collection names no source.
- Kinds: the catalogue of R. Awasthi is an automatic list by its own words, 26 rows of A.-Y. Zhou come from a file of stars still to be checked, and 3 stars of J. Wallner are not in the final list of the team. They no longer count as own findings.
- Missing entries: at 49 stars the old list lacked a report that release 2.0 itself had named. 7,513 stars were not in the old list at all, most of them stand only in the unchecked lists of Kostov et al. and Healy et al.
- Ten works had first been set aside as a whole. We read them again star by star. They add 704 entries at 549 stars, almost all from unchecked automatic lists. Two of them, Mas et al. (2026) and Schmidt (2019), we read only in a copy in the project calderlen/malca, not at the source. The day basis says so.
- Several periods: A. Yavuz gives several periods for one star. We now name the one that fits ours best, the same rhythm before double or half. This changed 71 entries at 43 stars, always in favour of the other work. With several periods to choose from, a chance fit is more likely, so such an entry stays a weak confirmation.
- Second entry close by: at 2,492 stars the unchecked TESS list of Kostov et al. (2025) has the star and another entry within 42 arcsec. TESS often cannot separate two stars that close, so their entry does not say for sure which of the two dims, and its words say so. This is about their entry, not about our result: `stars.csv` adds our own check of the neighbours there. It points to this star at 266 of the 309 examined stars, found no listed neighbour that could cause the dimming at 28, and could not decide at 15. No letter changed by this.
- J. Wallner: stars that his team put on hold now have the period of his final table. At star 3779 this is another rhythm than ours, before it had seemed to fit. At 2186 and 5048 it fits ours.
- Words: working notes were replaced by a clear statement of what the other team says.

`earlier_reports.csv` is the complete list: 16,015 rows, one for each star and work, 12,268 stars and 208 works. 15,918 rows were public before release 2.0. Names of authors and source lines come from the list of all compared works, those of the original authors behind the collection of A.-Y. Zhou were added to it.

## Changed texts

`text_changes.csv` holds each changed cell with the old text, the new text and the reason: 11,132 cells of 3,819 stars.

| Column | Cells |
| --- | --- |
| other_teams | 3,282 |
| missing_reason | 2,668 |
| novelty_reason | 1,343 |
| why | 755 |
| novelty_text | 716 |
| first_listed_text | 492 |
| first_listed | 456 |
| novelty | 377 |
| level_reason | 352 |
| level | 346 |
| guide_reason | 232 |
| guide_first_step | 73 |
| novelty_credit | 26 |
| plain | 13 |
| next_dimming_reason | 1 |

- `why`: 99 sentences said that we found no earlier entry, although the Gaia DR4 table of ESA has an orbit with our rhythm. They now say that only the orbit was known.
- `next_dimming_reason` was wrong at star 1975, the report does give an error of the time. The forecast columns stay as published. `ambiguities.csv` names further stars to look at.
- 13 sentences in `plain` had a wrong or incomplete number: 1456, 2047, 3322, 3475, 3716, 5962, 6732, 7243, 7585, 8514, 9267, 13486, 15448. Each was written again from the report of the star.
- No changed sentence in `why` has more than 26 words.
- 7 stars said "version 1.0 first", although another team was earlier. This is corrected.
- One change stands in all rows and not in the list: `novelty_compared_on` is now 2026-12-25.

## New columns

| Column | Meaning |
| --- | --- |
| novelty_2_0, level_2_0 | Letter and level as published in release 2.0 |
| guide_group_2_1 | Group that the frozen guide rule gives with the new reports |
| earlier_report | yes or no, public before release 2.0 |
| earlier_report_by, _day_utc, _source_apa7 | First report: author, day, source |
| earlier_report_day_basis | How the day is known |
| earlier_report_compared | Before version 1.0, or between version 1.0 and release 2.0 |
| earlier_report_kind, _says | Own finding, unsure hint or unvetted machine list, and what it says |
| earlier_report_period_d, _period_fits | Their rhythm, and whether it fits ours within 1 percent |
| earlier_report_period_place | Where we looked the period up, if the old list lacked it |
| earlier_report_first_own_finding | First own finding, if the first report is only a hint or an automatic list |
| earlier_report_more | Further earlier reports |
| independent_confirmation | See the table above. Only for examined stars |
| confirming_report_by, _day_utc, _says, _period_d, _fits, _period_place, _source_apa7 | The report whose rhythm fits. It can be the first report or a later one |
| rhythm_also_in_gaia_dr4 | Whether Gaia DR4 also gives our rhythm. Empty where we give none |
| earlier_report_named_in_2_0 | Whether release 2.0 already named the work for this star |
| earlier_report_note | One sentence on how our result and the report relate |
| earlier_report_plain | The same for the reader in plain words, filled for every star |
| later_report_by, _day_utc, _says, _source_apa7 | First report that came after release 2.0, 60 of 18,585 stars |
| known_before, new_from_us, first_named_as_candidate | See "Known before, and new from us". Only for examined stars |
| early_release, early_release_day_utc, early_release_note | See "Early releases of this catalogue" |
| tic | TESS number, known for 8,624 of 18,585 stars |

`candidates_46337.csv` holds all 46,337 candidates of version 1.0. Each original line is unchanged byte for byte, and the new columns follow. `TABLE_COLUMNS.md` explains every new or changed column of all files. An old value such as 13-15 in the column `g_bin` can turn into a date in a spreadsheet. We did not change it, please import that column as text.

## Published code and the programs that made release 2.0

The programs on the server made release 2.0. The published copies differ only in form:

- `build_levels.py`: other opening text, a second optional input, line ends and exit code.
- `build_guide.py`: other opening text, the number of stars as an argument instead of a fixed 18,585, another input folder.
- `novelty.py`: the same file, byte for byte.

We ran the published copies on the release data. They give back all 2,649 letters and levels and the group and rank of all 15,936 guide stars. One helper column, `level_before_follow_up`, differs at 3 stars (1332, 2843, 5030).

## What speaks against our work

- "No earlier report found" was wrong or too strong for 540 of 1,094 stars. 194 of them have at least one own finding of another team, 29 only an unsure hint, 317 only unchecked automatic lists.
- An unchecked automatic list with our rhythm proves little, because lists or single periods were partly picked for the fit (140 stars).
- A sentence such as "Independent confirmation" sounds stronger than it is where the other catalogue was made by a program.
- The search covers the works that we could find and read. An A still means "not found", not "new".
- After the search we found a gap: 52 GitHub projects had been opened, but not judged. 31 of them name our stars. Their reports are part of this version, and so are those of Healy et al. and of C. Lenhart (malca).
- For 5 stars (99, 102, 5250, 8047, 9390) the program would give a better letter because of an added report. We kept the published letter and level.
- `ambiguities.csv` lists these stars and all other points where the rules leave room, 22 entries in all, with the counts of both readings.
- The online app still shows the letters, levels and texts of version 2.0 until it gets an update.
