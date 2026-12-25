# Levels 1 to 5 and the reading list for the highlights

Written 2026-12-23T13:52Z, before any star got a level and before any level was counted. Known when writing: the results of the recalculation for the first 748 stars, the answers A to E for 720 stars, no count of a combination of both. Basis: section 2 of the work order.

A level is given to every star examined one by one. The first line that fits decides.

| Level | Name | When |
| --- | --- | --- |
| 5 | No find | The report prefers the measurement or no cause at all (kind measurement or undecided) |
| 4 | Known or explained | New or known is C (confirmed) or D (already reported) |
| 1 | Recalculated | All of this: our own program says "confirmed" (one telescope sets the clock, others dim at the predicted times, chance at most 1 percent), its period agrees with the report, no listed neighbour can cause the dimming (neighbour_check_with_magnitudes is "no listed neighbour can do it" or "this star"), new or known is A or B |
| 2 | Strong candidate | The report calls its cause very likely or likely (confidence very high or high), and either our program sees the repeated dimming ("confirmed", "seen in two surveys" or "seen in one survey") or the report names at least two telescopes that show the event |
| 3 | Candidate | Everything else |

**Reasons.** Doubt comes first, so level 5 and 4 are tested before 1. Level 1 is about the measurement, not about the cause. A star without a period can reach level 2 at most, because nothing can be predicted there. The magnitudes column of the neighbour check is used because a missing flux is no light source. E (not decided) can reach level 2 or 3, never 1. "Seen in one survey" is enough for level 2, because the word there is candidate.

**Reading list for the highlights.** Taken in this order, the leading AI model or a helper reads the full reports:

1. All stars of level 1, 2 and 3 that carry something unusual in the form: kind dust, small body, outburst, other or gas disc, or at least one entry in extras.
2. Neon gives each of them two marks from 0 to 10 from the form alone: how unusual for an astronomer, how good to tell to a layperson, each with one sentence. The marks choose what is read, nothing else. They do not appear in the release.
3. Read in full are the 40 with the highest sum, ties by level, then by our star number. Well supported finds stand before spectacular ones in the final list.

Nobody changes these lines after the count. If the outcome looks odd, that is reported.
