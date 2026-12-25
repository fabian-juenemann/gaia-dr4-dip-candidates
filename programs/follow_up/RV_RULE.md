# Velocities from Gaia DR4: what they say about each star

Written by the leading AI model, 2026-12-23T15:03Z, while the files were still loading and before any velocity of our stars was looked at. Known when writing: the names of the columns, and that three stars of a probe have 16, 45 and 33 rows.

**Data.** Tables RvsEpochParametersSingle and RvsEpochParametersDouble of Gaia DR4. Used are visits that Gaia marks as valid and not as outlier, with a velocity and an error above zero. Period and time of the dimming come from the checked form. A period without a time is used for the free phase only.

**Tests.** v(t) is fitted with weights 1/error². The F test compares a constant with a sine of known period, so it does not depend on errors that are all too small or too large by the same factor.
- *Fixed phase:* the velocity must cross its mean at the time of the dimming, as it does when one star passes in front of the other on a round orbit. Both signs are allowed, because the dimming can be the first or the second eclipse.
- *Free phase:* any phase. This also catches stretched orbits, but spots and pulsation too.
- Both are tried with the period of the report and with twice this period. The limit for the chance is 0.0001 for each try.

| Result | When (the first line that fits) |
| --- | --- |
| no velocities in Gaia DR4 | no row at all |
| two sets of lines | at least 3 valid visits in the Double table. Two stars shine, both visible |
| too few measurements | fewer than 8 used visits, or all within one tenth of the period |
| moves in the rhythm of the dimming | fixed phase passes, and the size of the movement is at least 5 times its error |
| moves in this rhythm, other phase | only the free phase passes |
| velocity changes, rhythm not shown | a constant velocity fits with a chance below 0.000001, with 1 km/s added to every error in quadrature |
| no change seen | everything else |

**Numbers per star.** Visits used, mean velocity, spread (1.4826 times the median distance from the median), typical error, half amplitude K with error, best period of the two, mass function f = 1.0361e-7 K³ P (km/s, days, sun masses, round orbit). For "no change seen" the largest K that still fits (K plus two errors of the fixed phase, without a period three times the spread).

**Heavy dark companion, worth a look:** movement in the rhythm (one of the two phases), only one set of lines, and f above 0.5 sun masses. Then the unseen body is heavier than that, whatever the bright star weighs. It is a hint, not a proof: Gaia mixes the lines of two similar stars, and that can fake or hide a movement.

**Small bodies:** a companion of star size on an orbit of less than a year would move the star by more than 10 km/s. So "no change seen" with a limit below 5 km/s speaks for a small body or for no orbit at all.

**Level rule.** The levels stay as they are. Velocities stand in columns of their own.

**Made exact at 15:29Z, before any result per star:** "valid" is rv_validity_flag true. "Not an outlier" is rv_outlier_condition zero or empty, the field of the data model that speaks about the velocity alone (outlier_status also covers line width and magnitude). obs_time_rv is a barycentric time (TCB) minus 2,455,197.5 days, the difference to TDB is about 20 seconds and is left out. Seen before this: only the distribution of the flags over all visits of all 18,585 stars.
