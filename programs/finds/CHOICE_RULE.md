# How the at most 100 finds of version 2.1 are chosen

Written 2026-12-25T13:09:38Z, before any result of the sceptic round was known. The publisher's yes of the same day: 100 is an upper limit and no goal.

1. Stars that the sceptic round removes are out. A star that needs a correction stays only with the corrected words.
2. A new card counts as well supported when it is "show" and the strongest objection of the sceptic round weighs 3 or less. With 4 or 5 it becomes "show with care". Old cards keep their verdict, they went through the sceptic round of 23 December.
3. First come all well supported stars.
4. Free places go to the "show with care" stars by interest, 5 before 4. Interest 3 or less does not fill a place. Every star, old and new, gets its interest from 1 to 5 by the same reader with the same scale, without seeing how many places are left.
5. Ties at the last place: more telescopes that saw the effect, then more events, then the smaller star number.
6. If more than 100 are well supported, the same order (interest, telescopes, events, number) decides.
7. If fewer remain, the list is shorter. Nobody lowers a limit to reach 100.
8. Everybody else of the 160 of version 2.0 and of the new cards gets the mark "also unusual" in stars.csv, except stars that left because others had published the same effect or because the effect did not hold. These get their reason.

## Addition of 25 December 2026: only interest 4 or 5

Recorded 2026-12-25T14:25Z, after the result of points 1 to 8 was known. The publisher decided this, the leading AI model passed this on.

Points 1 to 8 gave 100 finds, 49 of them with interest 2 or 3. The publisher looked at the list in two groups and then set the limit at interest 4. The values of interest were given before that by one reader and were not changed.

9. A find is every star with interest 4 or 5 that the sceptic round did not remove. This replaces points 3, 4, 6 and 7. The verdict no longer decides who is in. So 54, 142, 309, 4654 and 7617 come in, which had no free place before. The result is 56 cards.
10. Order: interest 5 before 4, then "show" before "show with care", then as in point 5: telescopes, events, star number.
11. The other 49 of the former 100 get "also unusual" in stars.csv. Point 8 stays as it is for all others.
12. The list is only our own preselection of the cases we find most interesting. Many other interesting stars stand in the full table. The page of the finds says so.

## Addition 3 of 25 December 2026: our own checks must support a find

Recorded 2026-12-25T14:34Z, after the 56 cards were known and after a proofreader had pointed at star 11728. The leading AI model set this rule. It can only take cards out. No limit was moved to reach a number.

13. A star leaves the list when none of our own checks supports it. That means all three: the recalculation is undecided or was not possible, a neighbour is not excluded (column neighbour_full_check "cannot be decided"), and only one telescope saw the effect.
14. A star that is hit by two of the three leaves too when its rhythm is open by more than a factor of two and the card tells this rhythm as its main point. Point 14 was written for 11728 (3.39 or 0.77 days) and hits no other card.
15. Whoever leaves by point 13 or 14 gets "also unusual". The values stand in own_checks.csv, taken by program from the final table (telescopes from interest.csv); only the second rhythm of 11728 is entered by hand from its report.

## Addition 4 of 25 December 2026: others had named the main effect before

Recorded 2026-12-25T15:41Z, after the last table was read. The leading AI model decided this on the publisher's strict rule that stars which others named first are not in the list. This is the last addition.

16. A star leaves the list when an entry of others, also an unchecked automatic one, already describes what the card tells as its main effect. It gets "also unusual". Such stars stand in named_before.csv with the reason. This hits 3040: V. Mathur (Zenodo, 11 December 2026) had already listed its groups of fadings and sorted the star with those dimmed by dust.
17. All 54 cards were checked for this. A program (check_named.py) collected every entry of others that speaks of a dimming or gives our rhythm. Then all 54 rows and cards were read. An entry that only gives the star, a class, a rhythm, an orbit or a single faint point does not count when the card tells something else as its main effect, such as eclipses that change, a second pair or a third star. No further star was taken out. The two closest cases are 1467 and 445, they were named to the leading AI model.

Note on point 8, 2026-12-25T15:58Z: a new card that the sceptic round removed was never among the 160 of version 2.0, so it did not leave anything. 2577, 3451, 4133 and 9708 therefore get no entry in find_status.csv. choice.csv keeps them.
