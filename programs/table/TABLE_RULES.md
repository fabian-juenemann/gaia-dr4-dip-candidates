# Rules of the result table, release 2.0

Written before the rules were applied to any star. The hash and the time stand in `TABLE_RULES.md.sha256`. A later change gets a new version, with the reason and what it changed.

**Known to the author before writing:** the layout of all sources, how often each source has a value, the wording of the lists, and the recalculation of four stars. No count of any result column.

## 1. Which report counts

The report in the reports folder that Neon read. Model, effort and date come from the ZIP whose report has the same SHA-256. A star with a ZIP but without a report in the folder is `finished, not read yet`.

## 2. Numbers

- A printed range: the column holds the middle, the note holds the range. Nothing else is calculated from the printed numbers. The units were already changed by the check program.
- Event time: time zero of the star file (MJD TDB plus 2,400,000.5) plus the printed number. The printed time is relative to that zero.
- Change measured by Gaia: value of the star file at time zero. Error: the larger of the published error and the scatter of the unmarked visits, as the star file prescribes. Stars without a marked visit get no event.
- Temperature: `xp` first, because it exists for almost all stars and comes from the same Gaia model as distance and colour. `rvs` only where `xp` is missing. `hot` only where both are missing. The column `temperature_other_k` shows `rvs` beside `xp`.
- Distance: Gaia model distance first, else 1000 divided by the parallax, which the star file gives only when the parallax is at least 10 times its error.

## 3. Recalculation

The result of `recheck_dimming.py` is copied, never changed. It counts only if it was made with the numbers that stand in the form now: period equal within 0.01 percent, duration within 10 percent, time within a tenth of the duration. Otherwise the star is `not done yet`. A report without period, time or duration is `not possible`.

Second telescope: `yes` for the results confirmed and seen in two surveys. `no` for seen in one survey when at least one other survey has points at the predicted times. Otherwise `not possible`.

## 4. Neighbours

Rule NEIGHBOUR19 of 22 December, step 0, unchanged, with the stored Gaia field table (radius 45 arcseconds, distances and mean fluxes). Needed light share of a neighbour: the size of the change minus two errors, for a brightening divided by 100.

| Answer | When |
| --- | --- |
| no listed neighbour can do it | A light share is known for every neighbour and all are below the needed share |
| cannot be excluded | At least one neighbour with known light reaches the needed share. The further steps of the rule were not run for this star |
| cannot be decided | None with known light reaches it, but at least one neighbour has no Gaia brightness. By the rule an unknown brightness counts as bright enough |
| not possible | No marked visit, or the change is smaller than two errors |

For the 19 stars with the full check its final class is used, with the class of the first version in the reason, because the rule was amended after results were seen. The stored test for a shift of the light centre is not used, it can never give a hit (finding E4). Never covered: a star that Gaia does not list, closer than about 1.5 arcseconds, and bright stars beyond 45 arcseconds.

## 5. New or known

`novelty.py` decides, after `NOVELTY_RULE_20261223.md`. It gets:

- **Kind.** Outburst becomes brightening. Small body, measurement and undecided become other, because the program has no such kinds. The extras are passed on.
- **Period.** Period and error of the report. A period the report calls `possible` is passed on too.
- **Evidence.** `yes`: recalculation confirmed or seen in two surveys, chance at most 0.01, and neighbour check `no listed neighbour can do it` or `this star`. `weak`: the report prefers a measurement effect, or the recalculation says not confirmed. Everything else `unchecked`.
- **Lists.** All own entries of the star in the stored lists, with version. Entries in unvetted lists are weak. An entry that cannot be told apart from a neighbour (`open`) has no class, so the answer cannot be A.
- **Words of the lists.** Only different spellings of the same class are translated: rotation_modulation to ROT, long_period_variable and Mira to LPV, SOLARLIKE to SOLAR_LIKE, RSCVN to RS, CEPII to CW, the four ATLAS classes for eclipsing pairs (CBF, CBH, DBF, DBH) to EB. A list that holds eclipsing pairs only and prints no class (Kepler EB, TESS EB) gets E. KELT gets VAR, SB9 gets SB. Everything else stays as printed. What the program does not know counts as saying too little.
- **Works of others.** From the comparison of 22 December, newest file first. OUT (this team explained the star) counts as a report of this very effect, and of the third body if the note names one. MARK and ASK (published as a candidate or with another result, not read) become an entry without a class, so the answer cannot be A. STAY (only named) becomes a weak entry. Stars outside these files: the search of 22 December for all 46,337 stars, classes 1 to 3 like MARK, 4 to 6 like STAY.

If the form has not been read yet, or was refused, there is no answer.

## 6. Next dimming

Only if the recalculation supports the period (confirmed, seen in two surveys or seen in one survey, and the period agrees) and the report prefers an eclipse, a small body or dust. Spots and pulsation keep no strict clock, so a date years ahead would promise too much. `next_dimming.py` gets time, period and both errors from the report, because our program gives no error of its period. Without one of them there is no forecast. For a range the error is at least half the range. Depth: full depth if given, else depth at the Gaia visit.

## 7. Texts

Line breaks become spaces, long dashes become hyphens. Nothing else is changed in the words of a form.
