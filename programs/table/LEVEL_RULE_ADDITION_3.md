# Addition 3 to the level rule: the full neighbour check

Written 2026-12-23T15:20Z, before any result of the full neighbour check was seen, except its rule (NEIGHBOUR_ALL_RULE.md, 15:02 UTC). Known: the levels after the first check (1: 204, 2: 1,543, 3: 372, 4: 453, 5: 77), and that 612 stars of level 2 miss level 1 only because a neighbour is not ruled out. So the direction of the change is known: level 1 can grow. That is why the first level stays in the table next to the new one.

1. Where LEVEL_RULE.md asks for the neighbour, the result of the full check counts: "no listed neighbour can do it" or "this star".
2. New condition for level 1, stricter than before: the clock must belong to this star too. ASAS-SN and TESS see a wide patch of sky. If their light can be mixed with that of a bright enough neighbour (column of the full check says "yes" or "unknown"), Gaia or ZTF must be the first or the second telescope of the recalculation. Otherwise the star stays at level 2 with the reason "the rhythm rests on telescopes that also see a neighbour".
3. "A neighbour is the likely source": level 5, whatever else holds, with that reason. The dimming may be real, but it is no find for this star.
4. "Cannot be decided" counts like before: no level 1.
5. Velocities from Gaia change no level. They stand in columns of their own.
6. The table shows level_before_follow_up and level. Point 2 can also take level 1 away from a star.

Nobody changes these lines after the count.

**Made exact at 15:21Z, still before any result of the check:** in point 2 "Gaia or ZTF must be the first or the second telescope" means that Gaia or ZTF sets the clock (recalc_first_telescope) or shows the dimming at the predicted times with at least 3 sigma (recalc_all_telescopes). Counted before: 1,226 of the 1,227 confirmed stars meet this.

**Which column, said at 15:24Z, after the first counts of the check were seen:** the check gives two answers for each star, one that calls a neighbour without a measured flux undecidable (this star 1,191, cannot be decided 948), and one that uses the listed magnitude of such a neighbour, taken twice as bright (this star 1,880, cannot be decided 181). Point 1 did not say which one counts. LEVEL_RULE.md names the magnitudes column of the first check and gives the reason, so its counterpart is used here. This is the choice that lifts more stars. The reason column of the table names every star that needed it, and FINDINGS_LOG gives the number of level 1 for both.
