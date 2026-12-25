# Neighbour check for all 2,649 examined stars

23 December 2026. Rule: `NEIGHBOUR_ALL_RULE.md` (SHA-256 e63e7532..., hashed 15:02 UTC, before the first neighbour light curve was loaded, not changed since. In the copy here only the words "Private project file." were taken out, so its SHA-256 is now 3cc77ee8...). Program: `neighbour_all.py` (selftest 23 of 23). Result: `neighbours_all.csv` (SHA-256 79734a64...), all neighbours in `detail.jsonl` next to it. One AI model, no astronomer has checked it. The answers hold for the marked Gaia event only.

## Counts (of 2,649)

| Result | Stars | With G magnitudes (shown only) | Recalculation "confirmed" (of 1,227) |
|---|---|---|---|
| this star | 1,191 | 1,880 | 532 |
| no listed neighbour can do it | 506 | 584 | 281 |
| a neighbour is the likely source | 4 | 4 | 0 |
| cannot be decided | 948 | 181 | 414 |

- Of the 2,043 stars open after step 0: 1,181 "this star", 4 "a neighbour is the likely source", 858 "cannot be decided".
- The table has 507 "no listed neighbour can do it", here 506. Two brightenings (50, 86) are "this star", because the old rule knows that class only for dips. One star (12753) is new, its neighbour without a mean flux has an own light curve.
- 26,412 neighbours were asked for in 2,173 public ESA files (whole columns, 95 GB). 24,598 have a light curve.
- Neighbours with enough light: 26,271. Out of reach 22,181, constant 1,676, open 2,410, hit 4.
- **The optics estimate is supported by measurement:** 19,500 of the 22,181 out of reach neighbours are also measured constant in the same passage. 1,029 of the 1,191 "this star" have both points for every neighbour, as NEIGHBOUR19 asked. The other 162 rest on the optics alone for at least one neighbour.

## Why 948 stars stay open

A star can have several reasons.

| Reason | Stars | Only reason |
|---|---|---|
| A neighbour has no mean G flux | 857 | 768 |
| Neighbour brighter than G 12, not measured well enough | 80 | 39 |
| Closer than 5 arcsec, not measured in the event | 51 | 18 |
| Within reach, not measured well enough | 48 | 4 |
| Within reach, not measured in the event | 24 | 1 |
| Constant, but its light can reach the window | 20 | 3 |
| Changes at the same time, other points speak against it | 20 | 2 |
| Closer than 5 arcsec, not measured well enough | 14 | 5 |
| Brighter than G 12, not measured in the event | 5 | 1 |
| No marked visit (star 1) | 1 | 1 |

**The missing flux is the main brake.** Gaia does list a G magnitude for these neighbours. In the 768 stars the neighbour would have to be brighter than about G 11 (median) to matter, and in 99 percent of them the listed magnitude is at least 1.9 mag fainter than that limit. In 15 of the 768 one of them is closer than 5 arcsec. The rule does not use these magnitudes because they have no flux and no error behind them. Whether to accept them is a decision for the leading AI model.

## The four hits: a common fault of the measurement is at least as likely

All four are brightenings of 0.9 to 7 percent, level 5 already.
- 36: the neighbour at 3.2 arcsec rose by 7.3 +- 2.2 percent, but two others at 33 and 45 arcsec rose in the same passage too. That points to the passage, not to a star.
- 509: neighbour at 22 arcsec, G 11.8, +0.22 +- 0.07 percent.
- 519: neighbour at 5.4 arcsec, G 12.6, +0.42 +- 0.10 percent, in both event visits. The strongest case.
- 520: neighbour at 3.3 arcsec, G 13.9, +0.64 +- 0.17 percent.

**No neighbour is proven to be the real source.** About 24 stars with at least one false signal are expected by chance (sum over all stars, from the unmarked visits), 24 stars have one. Nine of them are small brightenings with numbers from 501 to 538, which is also what a common fault of a passage looks like. Star 354: a neighbour at 26 arcsec changes in 7 of 10 event visits. Star 11400: one at 18 arcsec in 18 of 18 measured. Their light should not reach the star. Both deserve a look.

## Test 1: the 19 stars

- Same class: 11 of 19 (5, 34, 38, 106, 124, 151, 195, 205, 208, 218, 266).
- Different: 8 (18, 25, 72, 142, 181, 183, 212, 217), all "this star" before and "cannot be decided" here. All eight for one reason: a neighbour without a mean flux. NEIGHBOUR19 got limits for them from ZTF, other listed neighbours, AllWISE and DR3 (additions A and C), which are not used here. These are the same eight that were open in version 1.
- With G magnitudes 18 of 19 agree. Only star 18 stays open: the neighbour at 16.6 arcsec has G 13.5, ZTF had measured it constant.
- G change and points agree for every neighbour with a flux. One neighbour of star 266 is out of reach here and was open there (only one point), without effect on the class.

## Test 2: 20 stars with seed 20261223

Calculated again with separate code: G change from the star files, distances from the sky positions, share of light from the simple formula. The class agrees for 20 of 20, all counts for 18 of 20. Differences in 518 and 525 (class unchanged): two neighbours are constant only with the real scan angle, which the short check does not use, one lies at 9.8 against the limit 10 (grid of 0.1 arcsec), and the short check loses a neighbour with an empty time value. Both codes come from the same AI model and read the same loaded light curves.

## Ground mixing (2,648 stars with an event)

- ASAS-SN: yes 1,346, no 1,250, unknown 52. TESS: yes 2,114, no 477, unknown 57.
- Of the 532 confirmed stars that are "this star", 276 have a neighbour that could be mixed into the ASAS-SN data, 523 one for TESS. For them "this star" does **not** cover a period that is known only from there.

## Weak points

- Out of reach alone excludes a neighbour. The old rule asked for a second point. The weakest accepted case has a margin of 10, half of the stars have more than 280.
- The optics limit is a calculation, not a calibration of Gaia. Between 5 and 45 arcsec no measured profile was used.
- The own light curves of the closest neighbours (below 2.5 arcsec) can share light with the star and never give a hit.
- Not covered: stars Gaia does not list, bright stars beyond 45 arcsec, the second field of view.
- The rule was written with the step 0 counts known and with the wish for finer answers.
