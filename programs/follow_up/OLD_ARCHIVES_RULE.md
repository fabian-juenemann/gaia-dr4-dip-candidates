# Old archives test: choice of stars and rule for a result

Written on 23 December 2026 before the first position was sent. Permission: a written yes of the publisher of this catalogue
(ten stars, positions only). The question: did a star show an earlier change like the one Gaia saw,
decades or years before Gaia started in July 2014?

## The ten stars

Pool: twelve bright candidates with a large change, named by the leading AI model from the 66 finds
without a rhythm. Cut: the strongest neighbour within 45 arcsec may give at most 100 percent of the
star's light, because old plates and small cameras blend such pairs. This removes 1812 (129.5 percent)
and 3854 (100.2 percent). No archive value was known when the cut was made.

| star | direction | our change, percent | length D used, days | origin of the length |
| --- | --- | --- | --- | --- |
| 50 | brighter | 80.2 | 330 | report, at least |
| 78 | darker | 12.0 | 335 | report |
| 3716 | darker | 17.7 | 1000 | assumed, the report says several years |
| 18080 | darker | 11.3 | 300 | report |
| 46 | darker | 14.6 | 670 | report |
| 1350 | darker | 33.4 | 108 | report |
| 309 | brighter | 25.5 | 121 | report |
| 10056 | darker | 15.3 | 184 | report, half depth |
| 1456 | darker | 16.5 | 120 | report |
| 15448 | darker | 30.6 | 100 | assumed, the report gives irregular fades |

Change in magnitudes: 2.5 log10 of the light ratio, called E. The largest change in the report is used.

## Which archive for which star

- DASCH DR7: all ten.
- ASAS-3: the seven south of +28 degrees (78, 18080, 46, 1350, 309, 1456, 15448).
- Catalina CSDR3 over plain HTTP: only stars with an estimated V of 13.0 or fainter, because brighter
  ones are saturated: 1350, 10056, 15448.

## Clean measurements

- Everything after 25 July 2014 is dropped.
- DASCH: a point is dropped for the standard AFLAGS of daschlab (bits 7, 12, 13, 14, 16) and for
  bits 8, 9, 10, 11, 25, 26, 29, 30, 31; for BFLAGS bits 4, 5, 6; for a local error above 0.3 mag; for
  a position more than 20 arcsec off its median; for a plate with a colour filter, grating, spectrum,
  Pickering wedge or trailing. Blend flags (AFLAGS 21, 22, 23) stay in, but do not count as proof, see
  below. Each plate series with at least 10 clean points gets its own zero point, others are dropped.
- ASAS-3: grade A and B only. Aperture by brightness: 11 to 12 mag second smallest, fainter the
  smallest, 10 to 11 the third. One zero point per data set.
- Catalina: blend flag 0.
- Points of one night are combined to one value (median). A night is one measurement.

## Comparison stars

Up to 7 stars near our star, within 0.7 mag, from the same single catalogue query. Each plate or night
is corrected by the median deviation of the comparison stars. Plates with fewer than 3 of them are
dropped. With fewer than 5 comparison stars in total the archive says nothing.

## Earlier event

Windows of 0.5, 1 and 2 times D slide over the data. The scatter s is 1.4826 times the median absolute
deviation of the star's own nights. A window counts when route A or route B holds, and all of 1 to 5.

- Route A, single nights: at least 3 nights, each off by at least 3 s and at least half of E, and these
  are at least half of the nights in the window.
- Route B, average: at least 5 nights, the median is off by at least half of E and at least 0.07 mag
  (DASCH), 0.04 (ASAS-3) or 0.05 (Catalina), and by at least 5 times its error. The error contains the
  extra slow noise measured on the comparison stars with the same window.

1. The nights span at least a tenth of the window.
2. The comparison stars themselves moved by less than half as much in the same window.
3. Before and after, between 1 D and 1 D plus the larger of 5 D and 5 years away, there are at least
   3 nights each, and their median is less than half as far off. This removes long false trends.
4. DASCH: at least 3 nights in the window carry no blend flag.
5. The same search on the comparison stars, with the same limits, finds a hit in at most one of them.

A window with route A or B that fails one of 1 to 5 is called "unclear", with the failed point named.
The opposite direction is searched in the same way and reported apart, it is never an earlier event of
the same kind.

## Nothing seen, or says nothing

Our own change (size E, length D, box shape) is put into the real measurements at 200 random times
between the first and the last clean night. The share found by the same rule is the visible share.

- "nothing seen, although it would have been visible": no hit and visible share at least 50 percent.
- "says nothing": no hit and visible share below 50 percent, or too few clean nights.

## Limits of this rule, known beforehand

Plates are mostly blue, Gaia is broad and red: the size in blue can differ. Upper limits on plates are
not used. A zero point per series can hide a change that lasts as long as the series. A hit is a hint
for a look at the plate itself, not a proof. Nothing here is changed after the first query except the
reading of file formats; every such change is listed in an addition.
