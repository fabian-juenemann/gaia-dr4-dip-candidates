# Neighbour rule for all examined stars, steps that need only Gaia

Written 23 December 2026, 15:02:12 UTC. It continues NEIGHBOUR19 version 3 (`NEIGHBOUR_RULE_20261222.md`, `_v2_`, `_v3_`), which stays as it is. No star number, name or position of a neighbour is in this file.

## Known before writing

This rule was written **after** the coarse step 0 was known for all stars, and after the full check of 19 stars. Known were:
- Step 0 of the table for 2,649 examined stars: 2,043 "cannot be excluded", 507 "no listed neighbour can do it", 82 "cannot be decided", 16 "this star", 1 "not possible". With G magnitudes: 586 "no listed neighbour can do it", 3 "cannot be decided".
- The reasons of the first four stars of the table, and the reasons and classes of the 19 (star 34: a neighbour at 1.4 arcsec, star 38: one at 3.3 arcsec, star 266: one at 0.6 arcsec and two that are 36 and 81 times brighter than the star).
- In the neighbour table all 4,502,553 rows have a G magnitude, 56,245 have no mean G flux.
- That the wish of the leading AI model is a finer answer for the 2,043 stars. The author therefore had a reason to be too generous, and the limits below carry extra safety factors for that.

Not known: any brightness change of a neighbour, any count of stars per class under this rule, and how the limits below divide the neighbours. No limit is changed after the first result. If one has to be, a new version with its own hash says why and gives the counts before and after.

## Question

Does the marked Gaia event come from this star or from another star that Gaia lists within 45 arcsec? "This star" means everything inside the resolution of Gaia, so also a companion that Gaia does not list. The answer holds for the Gaia event only, not for periods found in other telescopes.

## Data

- Event: stored Gaia DR4 visits (`events/lightcurve.parquet`, the table used for the 19). Main visit, event visits, y (change of G) and sigma as in NEIGHBOUR19.
- Neighbours: stored Gaia DR4 table, 45 arcsec (`field.parquet`). q = mean G flux of the neighbour divided by that of the star. need = |y| - 2 sigma.
- Own light curves of the neighbours: public ESA files of DR4 epoch photometry, whole columns of whole files.

## Step 0. Enough light (unchanged)

D = need / q. Dip: D above 1 means "too faint". Brightening: D of 100 or more means "too faint".

## Step 1. Can its light reach the window (new)

Gaia measures G in a window of 12 by 12 pixels (18 by 12 for G brighter than 16): 0.71 or 1.06 arcsec along and 2.12 arcsec across the scan (Gaia Collaboration, Prusti et al. 2016, A&A 595, A1; Fabricius et al. 2016, A&A 595, A3). A star far outside gives only the far wings of its image. The upper limit w for that share is the one of NEIGHBOUR19 point 3: diffraction of a 1.45 by 0.5 m mirror, enlarged ten times on the axes and five times elsewhere. New here: w is taken for the **worst scan direction** (wmax), so the scan angle is not needed. It is about 0.012 at 5 arcsec, 0.003 at 10, 0.0007 at 20 and 0.00014 at 45 arcsec.

A neighbour is **out of reach** if all of these hold:
1. Separation at least 5 arcsec, at the reference epoch and at the time of the event. Reason: the largest distance at which two windows can touch is 2.4 arcsec in G and 4.1 arcsec in BP and RP (3.5 by 2.1 arcsec). Closer pairs can share or cut a window, or a visit can be given to the wrong one of the two. The optics model does not cover that.
2. D / wmax at least 10 for a dip, at least 1,000 for a brightening. The neighbour would need ten times more light than it has, although w is already enlarged five to ten times. For a brightening it would have to become 1,000 times brighter.
3. **The neighbour is fainter than G 12.** Very bright neighbours saturate the detectors. Charge trails and stray images are then not described by the optics model. For them the optics alone never decide.

All other neighbours with enough light stay **possible** and go to step 2.

## Step 2. The points of NEIGHBOUR19, as far as Gaia gives them (unchanged)

- own_gaia (point 1): change of the neighbour in the same passage (within 5 seconds). S if change + 3 errors is below the change it needs, N if it changes by enough in the same direction, separation at least 2.5 arcsec for N.
- reach (point 3): D / w above 1 (dip) or 100 (brightening), with the real scan angle.
- depth (point 5): only BP plus RP. It gives S or N as before.
- scan_angle counter point: as before.
- Votes over several event visits: as before.

A possible neighbour is **constant** (excluded) with at least two S points, not only reach and depth, and no N point. A possible neighbour is a **hit** with two N points and no S, or N in its own light curve and no S. Everything else is **open**.

The own light curve is also looked at for neighbours that are out of reach. If one of them changes by enough in the same passage (N), it counts as open, not as excluded. Its light should not reach the star, but a common fault of the measurement is possible.

## Missing brightness

A neighbour without a mean G flux gets its flux from the median of its own Gaia light curve, if that has at least 10 values. Without that its brightness is missing: it stays open and the star is never "this star". The G magnitudes that the table holds for these neighbours have no flux and no error behind them, so they are not used for the result.

A **second column** (`result_with_magnitudes`) shows the answer with the flux from the G magnitude, times 2 as a margin (the margin of NEIGHBOUR19 version 2, addition A). It is shown only.

## Result per star

- **no listed neighbour can do it**: dip, all listed neighbours are too faint (step 0). Class of the old rule, kept apart from "this star".
- **this star**: every neighbour with enough light is out of reach or constant.
- **a neighbour is the likely source**: at least one hit.
- **cannot be decided**: everything else, with the reason and the number of open neighbours. Also if need is not above 0 or there is no usable marked visit.

## Ground mixing (second question)

Can ASAS-SN or TESS data of the star hold the light of a neighbour that is bright enough? The change to explain is the smaller one of need and the depth of the recalculation (`recalc_depth_percent`), if there is one.
- ASAS-SN: yes, if a neighbour within 16 arcsec has q of at least this change, or if q times its light share in the 16 arcsec aperture (image width 16 arcsec) reaches it from farther out.
- TESS: yes, if a neighbour within 42 arcsec has q of at least this change.
- A neighbour without a mean flux that would decide the answer gives "unknown". "no" holds only for listed neighbours within 45 arcsec. For a brightening every neighbour counts that is at most 100 times fainter than needed.

## Differences from NEIGHBOUR19

| Difference | Direction | Reason |
|---|---|---|
| Out of reach alone excludes a neighbour. Before, a second point was needed | looser | Worst scan direction, ten times margin, not below 5 arcsec, not for G brighter than 12. Stars with hundreds of neighbours otherwise stay open because of light that cannot arrive |
| Out of reach neighbours that change at the same time stay open | same as before | An N point was never overruled |
| No ZTF, no ASAS-SN and TESS depth, no light centre | mostly stricter | Not Gaia photometry. Fewer points for the star. Also fewer counter points, a possible weakness. The light centre works only inside the window, where reach never speaks for the star |
| No limits from ZTF, AllWISE, DR3 for a missing brightness (additions A, C) | stricter | Not loaded for all stars |

## Test plan, fixed now

1. The 19 stars against their known final class. Every difference is explained by one of the rows above or it is an error.
2. 20 stars drawn with seed 20261223 from the stars with at least one neighbour of enough light, checked against the values.
3. How often an unmarked visit of a neighbour would give N by chance.

## What this cannot exclude

Stars that Gaia does not list (mostly closer than about 1.5 arcsec), bright stars beyond 45 arcsec, a star from the second field of view of Gaia that falls into the same window by chance (one visit only, more light and not less), and faults of the measurement itself.
