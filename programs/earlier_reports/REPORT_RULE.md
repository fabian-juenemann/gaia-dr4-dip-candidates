# Which report of others counts, and what it changes

This rule belongs to version 2.1. It was written on 25 December 2026, after release 2.0 was public and after we knew that others had named many of its stars before us. So it was not written blind. The two rules it feeds, `table/NOVELTY_RULE.md` and `table/LEVEL_RULE.md` with its additions, are older and were not changed.

1. **Day.** A report counts as earlier when it was public before release 2.0, which came out on 23 December 2026 at 23:26 UTC. What counts is the day on which the star first stood in the work, not the day on which the project began. If only the day is known, the beginning of that day is taken, in favour of the others.
2. **What a report is.** A paper, a data set, a list or a project that names this very star with a dimming. A work that names the star only as variable, or with another change of its light, is no earlier report. It stands in the column `known_before`.
3. **Three kinds.** `own finding`: the team says itself that the star dims. `unsure hint`: the team calls it unsure or a first sign. `unvetted machine list`: a program made the list and nobody checked the entry.
4. **Rhythm.** Two rhythms fit when they are the same, double, half, triple or a third within 1 percent. We compare with the rhythm of our report and with that of our recalculation.
5. **Independent confirmation.** Plain `yes` needs an own finding of another team at this very star with a fitting rhythm, and no doubt of the authors about their own result. The strongest kind of report counts, among equals the first one. Everything less gets its own words.
6. **Order.** The first report is the one with the earliest day. On the same time an own finding comes before a list.
7. **Letters.** An own finding goes into `table/novelty.py` as an entry of a list, with its class and its rhythm. A hint or a machine list goes in as a weak entry: it is named, but it does not make a star known. A work that describes a third body goes in as a report of that effect.
8. **A star close by.** If the entry names a neighbour some seconds of arc away, it says too little about our star. The letter then becomes E.
9. **Never up.** An earlier report of others never gives a star a better letter or a better level than release 2.0 did.

The same work is often found twice, for example on Zenodo and on GitHub. Each address is a row of its own in `earlier_reports.csv`, but it is one team.
