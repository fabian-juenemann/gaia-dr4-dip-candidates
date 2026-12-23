# How the 1,914 stars of release 1.0 are corrected, rule version 1

Fixed before the program was run once. A program applies it, no expert checks it. The hash and the UTC time stand in `CORRECTION_RULE.md.sha256`. After that the rule is not changed. An error in the program may be repaired, and the counts before and after are then named.

**Known to the author before writing:** the totals of the recheck of 22 December (1,398, 305, 170, 41, in the 305 there are 278 with a proposed wording), how these classes split over old catalogue status, today's list class and shortlist, that 456 of the 1,914 had a finished report and 31 of these a form at 11:37 UTC, and the wording of 17 single rows with a credit or a lens. No status of this rule was counted or looked up before.

## 1. What release 1.0 said about a star

Its table 16 makes up to three statements. Each is judged alone.

1. **Catalogue statement** (`novelty_status`): not found in the checked lists (also "plain star in SIMBAD only"), only a general Gaia tag, or known or published.
2. **Reading of the Gaia curve** by two AI models. Their common claim is the label both gave, or the label of one when the other said unclear. Two different labels, or both unclear: no common claim. Meaning of the labels then: *worth a closer look* = the event looks real and no ordinary cause is visible; *ordinary known type* = a common kind of variable star, nothing unusual; *artefact or noise* = no event of the star.
3. **Place on the shortlist** of 575 stars "with no match in the checked lists".

## 2. Which evidence beats which

1. **The report of a star examined one by one in this campaign** decides what the event is. Its form in `neon_v3/full` is used if it was accepted by the check program. If there is none yet, a hand reading of the same fields from the report may stand in for it (`hand_read.csv`, marked as such). A report without either is not guessed at: the row is open with the reason "report not read yet".
2. **The frozen list table of 22 December 2026** (`stars46337_v2.csv`, sha256 3c19307f...) decides whether a star is listed as variable. Listed = `match_class` E (eclipsing or transiting) or V (other variable). Only an unvetted list (C) or only a listed star nearby (N) does not make a star listed. A results list or microlensing list of another team, and the official Gaia microlensing table, count here too.
3. **The old text** stays when nothing above speaks against it.

The reports were written without any list. So a report never decides whether a star is listed, and a list never overrules what a report says about the event.

**The recheck of 22 December** (`recheck_1914_v1.csv`, own fixed rules) is a program reading of stored data and no fourth kind of evidence. It agreed with the reports on only 38 of 59 old labels, and its rule for "measurement effect or neighbour" held for 1 of 17 stars. It is used for two things only: it may **lower** a claim when a list backs it, and it may mark a star as **open**. It never makes a star more interesting than release 1.0 did. Reason: missing or weak evidence must not improve a result.

## 3. Reading the report

- **Cause named** = the kind is not "undecided" and the confidence in the cause is very high, high or moderate. With low or no stated confidence the report has **no firm cause**.
- **Ordinary cause** = eclipsing, spots or pulsation, and none of the extras (third body, changing depth, extra event, second pair).
- **Measurement** = kind "measurement": the measurement, the processing or a neighbour in the image, not the star.
- **Other cause** = every other kind, and every ordinary kind with an extra.

## 4. Judging

**Catalogue statement.** Wrong today if it says "not found" and the star is listed, or if it says "only a general Gaia tag" and the star is listed as eclipsing or in a vetted list outside Gaia. "Known or published" is never wrong because our lists lack the star today: release 1.0 also used SIMBAD and papers, which the table does not hold. A credit to another team that release 1.0 did not name (`credit_to`) is added.

**Reading, with a report.**

| Old common claim | Measurement | Ordinary cause | Other cause | No firm cause |
| --- | --- | --- | --- | --- |
| worth a closer look | corrected | corrected if the star is listed with the same family (E for eclipsing, V for spots or pulsation), else stays | stays | stays |
| ordinary known type | corrected | stays, but corrected if both speak of different families (eclipse or binary against spots, rotation or pulsation) | corrected | open |
| artefact or noise | stays | corrected | corrected | open |
| no common claim | corrected | stays, report added | stays, report added | stays |

"Stays" in the last column becomes open if the recheck had marked the star as undecided or suspicious, or if the report leans to a measurement effect without being sure.

**Reading, without a report.**

| Recheck of 22 December | Result here |
| --- | --- |
| stays | stays |
| label too optimistic | corrected if the star is listed, or stands in the official Gaia microlensing table, or in a results list of another team. Wording: the known variation **may** explain the event. Else open |
| overlooked something | open, the hint is named |
| wrong kind | corrected if the star is listed, the listed kind is named. Else open |
| undecided | open, the missing check is named |
| check first (suspicious) | open. No star leaves for this reason |

**Shortlist.** A star is *withdrawn from the shortlist* only if it was on it and (a) its report names a measurement effect, or (b) it is listed as variable today, so that the condition "no match in the checked lists" no longer holds. It stays in the table of the 1,914 with its reason. Nothing else removes a star.

**One status per star**, the first that fits: withdrawn from the shortlist, corrected, open, stays. If a corrected or withdrawn star still has an open check, the new statement names it.

## 5. Wording

- Every row has the old statement in plain words, the new one, the reason and the source. "Stays" means that the old statement is not contradicted. If a report exists its finding is added.
- **Open** is worded as "Open:" plus what is missing. It never says which way it will turn out.
- A finding from a report is introduced with "One AI examined this star" and carries the confidence word of the report. No astronomer checked it.
- "In none of the lists compared on 22 December 2026" is the strongest catalogue statement. The words discovery, discovered, new star and first are not used. A finding sentence that holds one of them is replaced by the kind of event alone.
- Without a report the row says so.
- A missing value stays empty and the reason stands beside it.
