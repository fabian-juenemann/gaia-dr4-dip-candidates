# Guide for the stars nobody examined: the rule

Version 1. Written and frozen before anyone counted how many stars fall into which group. The sha256 and the UTC time stand in `GUIDE_RULE.md.sha256`. After that nothing in this file changes. If a result looks odd, it is reported in `GUIDE_CHECK.md`, the rule stays.

A group is a hint where to look, **not a finding**. A program assigned it from stored values. No person and no AI looked at these stars one by one.

## 1. What was known when this was written

Not a blind rule. Known were:

- how often each column is empty, and which values and combinations of values occur (without counts),
- the published report on the payoff score (`PAYOFF_RANKING_20261222.md`): how many stars have which points, how many pass its gate, the chance checks, and its test on 526 finished stars (upper third 62 percent worthwhile, lower third 22 percent; the gate loses good stars that no outside survey could see),
- finding E175 of the findings log (241 known eclipsing stars carry the mark that the Gaia dip lies off the listed eclipse), and a few single examples from the report.

Not known: the size of the four groups, any count of the conditions below on the 15,936 stars, and any comparison of the groups with the finished reports.

## 2. Sources

| Short name | File | sha256 starts with |
| --- | --- | --- |
| numbers | `star_numbers.csv`, 18,585 stars | 89ac5a46 |
| score | `payoff_v7.csv`, one row for 15,745 stars, 2,840 have none | 7f4142e9 |
| lists | `stars46337_v2.csv`, one row for every star | 3c19307f |
| other teams | `reported_elsewhere_v6_final.csv` (2,498 rows) and `reported_five_papers_v1.csv` (5 rows) | dbd0beee, 5e205e06 |
| examined | the finished reports in `reports_all/NNNNN.md` at the time of the run | changes until tonight |

No new measurement, no web search, no reading of a report.

## 3. Words used below

- **Examined**: a finished report exists. These stars are not in the guide.
- **Clean Gaia event**: the risk text of the score names none of: time cluster, moving object, other instrument shows the opposite, neighbour test failed, bright neighbour within 2 arcsec, scan direction. These are the marks to which the score gives 2 or 3 risk points. The marks with 1 point (light neighbour within 5 arcsec, blend flag, neighbours not measured) do not count against the star.
- **Accepted Gaia event**: clean, and either at least two accepted Gaia visits, or one accepted visit whose colours agree (`n_valid` at least 1 and `evidence_gaia` at least 1). This is the lowest evidence step of the score.
- **Clear signal**: at least one of
  - **G**: at least two accepted Gaia visits (`n_valid` at least 2), clean. Two visits, because one can be a single measuring error.
  - **S**: another telescope saw the same event within 3 hours (`simultaneous`), clean. By chance about 20 such dips are expected among 233 found.
  - **R**: strong repeats (`repeats_strong`: at least 3 further events and at least 4 times as many as in the opposite direction) in ZTF, or in at least two outside surveys, and the source of the signal is `secured` (no neighbour can make it). ASAS-SN alone or TESS alone is not enough: in the mirror test for simple repeats 15.8 and 6.1 percent of the stars with a dip show more brightenings than dips, in ZTF 1.4 percent. And for stars in no list about half of the strong repeats could be chance when all surveys are counted alike (743 against 373 in the mirror test).
- **Outside support**: an outside survey (ASAS-SN, ZTF, TESS) shows repeats of the event size (`repeats`), or the listed or an own period was found there (`cross_sources` names it and it is not only there because of the match within 3 hours).
- **Listed**: `layer` is VET (a checked list independent of Gaia) or GAIA (only Gaia's own tables). Kind E = eclipsing or transiting, kind V = other variable.
- **Named only**: not listed, but somebody names the star. The kinds, tested in this order, first hit counts:
  1. *explained by another team*: mark OUT in the check of other teams
  2. *lens*: official microlensing event, or `pub_best` 2
  3. *unchecked*: only in an unchecked candidate list (`match_class` C), or `pub_best` 1 (dimming search), 3 (list with eclipse, transit or orbit) or 4 (raw preselection of a dimming search), or an entry in Gaia's table of science alerts
  4. *double star*: Gaia lists it as a multiple star, nothing about eclipses
  5. *other work*: `pub_best` 6, or mark MARK or ASK in the check of other teams
  6. *open*: `match_class` N and an entry close by of which nobody can say whether it is this star
  7. *near*: `match_class` N and the entry close by belongs to another star
- **In no list**: none of the above. This is `layer` NONE without the marks 1 to 5. A star cluster list does not count, it says nothing about brightness. An unchecked candidate close by (TESS Kostov, ZTF suspected) does not count either, as in the layer of the table, but the sentence names it. "In no list" means: in none of the lists we stored until 22 December 2026. It does not mean new.

## 4. The order of the tests

The first test that fits decides. So every star has exactly one group.

**Test 1. No row in the score.** No Gaia visit of the star reached our limit for a strong change. Group **too little data**.

**Test 2. Listed stars.**

1. Another team already explained the odd point (mark OUT): **known, our data only confirm it**.
2. At least one *counted sign* that something does not fit: **known, but something does not fit**. The signs, with the letter of the score:

| Sign | Meaning | Counts only if |
| --- | --- | --- |
| a | Gaia dip outside the published or measured eclipse | accepted Gaia event |
| b | our own period differs from the listed one, not a half, double or triple | `period_source` secured |
| d | sharp repeated dips, the listed kind cannot make them | `source` secured |
| e | much deeper than the published model | accepted Gaia event |
| f | eclipse depth changes from season to season | depth in `c_secured` |
| g | eclipse times drift | timing in `c_secured` |
| h | published eclipse period and orbit period do not belong together | always, it compares two lists |
| p | Gaia's eclipse period differs from a checked list (`ph_period_check` = different) | always, it compares two lists |
| l | dimming of 20 days or more in a star listed as eclipsing (route E, not marked as repeating) | clean Gaia event |
| m | listed as a microlensing event, but we see a dip | clear signal |

   Sign c (extra dips, second period) never counts alone: in the chance check it was not more frequent than chance.

3. Listed microlensing event, and we see an accepted brightening or outside support: **known, our data only confirm it**.
4. An open hint: the dip lies outside the only published eclipse and no second eclipse is published, or one of the signs a, b, d, e, f, g is there but does not meet its condition. Nobody can say from our data whether something is wrong. **Too little data**.
5. The data fit the entry: **known, our data only confirm it**. Kind E: the dip lies inside the eclipse, or it fits half the published period (half or double counts as a correction, see `NOVELTY_RULE_20261223.md`), or outside support, or an accepted dip whose phase cannot be tested. Kind V: outside support, because a single event says nothing about a listed variation.
6. Otherwise **too little data**.

**Test 3. Stars that are not listed.**

1. No clear signal: **too little data**.
2. Clear signal, named only: *explained* and *unchecked* go to **known, our data only confirm it**. *Lens* goes there with a brightening, with a dip to **known, but something does not fit**. *Double star* and *other work* go to **known, but something does not fit**, because the entry says nothing about the event we see. *Open* goes to **too little data**.
3. *Near*: only G counts, because the outside surveys may have measured the listed neighbour. With G **start here**, else **too little data**.
4. In no list: **start here**.

**Why unchecked entries are not in "start here".** Such an entry does not prove anything, and by our rule for new or known it does not make a star known. But the sentence "in no list" would be false. We take the more careful side: they stand at the front of the third group, and their sentence says that nobody has checked them.

**Artefact or neighbour.** There is no fifth group. A star whose event looks like a measuring effect or like light of a neighbour goes to "too little data", and the sentence says so.

## 5. Missing values

- No row in the score: test 1.
- An empty sign, phase, repeat or match within 3 hours means "not found or not testable". It never counts for a star.
- No row in the check of other teams (it covered only the working list) means "not checked". The column `basis` says so. It changes no group.
- Nothing is filled in or estimated.

## 6. Order inside the groups

`rank_in_group` starts at 1 in every group. Order: points of score version 7 (high first), then size step, then nights of outside data, then star number. These are the tie rules of the score, only the random order at the end is replaced by the star number. In the third group the *unchecked* entries come first, because a check brings most there. Stars without a score stand last, by number.

Why the score: it is the only order that was ever tested against finished reports. It is rough. Inside the stars with a match within 3 hours it did not separate at all.

## 7. The sentence and the first step

The program builds both from the values of the star, with fixed texts. For "too little data" the first reason that applies is named: no strong mark, time cluster, moving object, other instrument opposite, neighbour, scan direction, entry close by, open hint, no accepted visit, one visit without agreeing colours, one visit only, otherwise "does not decide". The column `basis` holds every value the rule used.

## 8. The test on examined stars, fixed now

The same rule is applied to the examined stars as if nobody had examined them. For every star with a finished form, the groups are compared with the form fields kind, period_status, surveys and extras. Shares come with a 95 percent range (Wilson). Expected if the guide is useful:

1. "Start here" has fewer reports that end with *measurement* or *undecided* than "too little data".
2. "Known, our data only confirm it" has the largest share of confirmed periods, and a smaller share of reports with at least one entry in *extras* than "known, but something does not fit".
3. "Too little data" has the smallest share of confirmed periods.

An expectation that fails is reported as failed. The examined stars are no random sample: they were chosen by the old order and by the same score, so the shares do not carry over to the open stars.

## 9. What this guide cannot do

- It uses machine marks. A clear signal can still be an effect nobody thought of.
- Long dimmings without a mark in the score are not seen. The infrared data are not used.
- Periods above 100 days could not be found by our search.
- For stars listed only by Gaia, a dip inside Gaia's own eclipse is partly circular: both come from the same measurements.
