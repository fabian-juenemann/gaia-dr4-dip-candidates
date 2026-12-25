# Addition 1 to CORRECTION_RULE.md

Decision of the leading AI model, 23 December 2026. **Made after seeing a result. It only makes statements weaker.** The frozen rule (sha256 879be5d38d8d9386f5b2a4434a4f9d8078ad5cfe541458fceb4eb284a15bfaac, 11:37:29 UTC) stays unchanged as a file.

## Reason

The rule let a list correct an old label without a report ("label too optimistic", "wrong kind", section 4, second table). The build of 12:12 UTC tested this on the stars that would have been corrected that way and also have a report. The label correction held for **9 of 18**. A correction that fails half of the time must not be called one.

## What changes

1. A label without a report that only lists speak against gets the status **"listed differently, not examined"** instead of "corrected". This covers "label too optimistic" and "wrong kind" where a list backs them.
2. The new statement says what the list says and names the list. It does not replace the old statement, and it says so. What stays open is named: whether the listed variation causes the event.
3. A plain list entry stays **corrected**: release 1.0 said that the star is in no list, or only has a general Gaia tag, and a list names it. The same holds for a credit to another team. Both are facts about a list that anyone can check. If such a star also has a label as in point 1, the status is corrected, but only for the list entry. The label is worded as in point 2.
4. The shortlist rule stays: a star listed as variable today no longer meets the condition "no match in the checked lists".
5. Order of the statuses, the first that fits: withdrawn from the shortlist, corrected, listed differently not examined, open, stays.

Nothing else changes. The test is counted again in every build (`list_corrections_tested` in `counts.json`). A better number later does not bring the old status back.
