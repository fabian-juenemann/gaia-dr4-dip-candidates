# How we worked

**The way from Gaia's data to our list, told without technical words.** It also says what we improved and where the limits are. No astronomer has checked the results yet.

## From two billion stars to 2,649

1. **The first search.** Gaia measured about two billion stars again and again. We took 67.5 million that were bright enough and cleanly measured. Programs looked for sudden changes in their light. With stars from our own earlier lists this gave 46,337.
2. **A closer look at 18,585.** We chose stars with deep, long or unusual changes, and stars that got brighter. About 9,000 known variable stars came in on purpose, because they can still do something new. We left out 357 stars that other teams had named in lists made from Gaia DR4. Another 71 stayed, because version 1.0 had them.
3. **One by one: 2,649.** Strong evidence came first, then stars where something rare seemed possible. When the budget was used up, we stopped. The other 15,936 stand in the guide.

So our numbers do not show how common a cause is.

## What the AI got and did

For each star a program built one file with measurements from Gaia and, where they exist, from ASAS-SN, ZTF and TESS. Most stars also had infrared data. All files together hold about 112 million measurements.

One AI model examined each star. It did not get the star's name or position and was not allowed to search the web. The task was open: what happened here, what explains it best, what speaks against it, what should be checked next? The model calculated with small programs of its own and wrote a report.

## Why one AI model for each star

In version 1.0 two AI models looked at every star. This time I used two again, GPT-6.3 Astra for 240 stars and Claude Opus 5.6 for 2,409, but only one for each star. Both are strong at this task. In a small test on the same stars, Opus matched the results of Astra: the same kind of cause and almost the same rhythm. In my set-up Opus was also faster, about 12 minutes for a star instead of 20, and it needed only about a tenth of the tokens. Opus ran at effort high, Astra at xhigh. So most of the stars went to Opus.

The model gets all measurements we collected for a star. Its task asks it to calculate wherever that is possible and to give good reasons for what it says. You can read the whole task in `programs/ask/`. I did not write it in one go. I tested different versions of the task on the same four stars, and one of them had a false value planted in it on purpose. Version 4 missed it at first. Version 5, together with a short guide to the data, found it right away. So I stayed with version 5. Separate programs then calculated the main results again.

It is still an AI, and mistakes can happen. A second model for every star would have cost more than I can pay, and it would not replace a person who knows the field. I am not that person. So I ask everyone who is: please have a look at these stars and write to me. I would be very happy about it.

## What the second AI did

Gemini 4 Neon read all 2,649 reports and copied the facts into a form. A program checked that the numbers really stand in the report.

We tested this first with 100 reports Neon had not seen. Another AI model had written down the right answers before. Neon named the right cause in all 100 and made up no number. It also wrote the short plain sentences in the table.

Then 178 reports with something unusual were read again line by line, also by AI. 160 became the finds of version 2.0, 18 were left out. For version 2.1 the choice was made again and more strictly. Another 169 reports were read in full, and two more readers asked of every new story what speaks against it. A separate reader then gave each story an interest from 1 to 5, on a scale written before. Those with 4 or 5 were read once more against the reports, and two left because none or almost none of our own checks supports them. The 53 that remained are in `FINDS.md`. This is a preselection by us and by AI, not a judgement by astronomers.

## What programs calculated again

- **The rhythm.** One telescope alone sets the clock. Do others see the star get darker at the predicted times, or could it be chance?
- **The neighbours.** Could a listed star nearby cause the change? We looked at their Gaia light curves too.
- **The velocities.** Two stars that circle each other move towards us and away in the same rhythm. Gaia measures that for brighter stars.
- **The next dimming.** Where the rhythm is good enough, there is a date.

The reports were not changed afterwards. The results stand in the table and in the ZIP of each star, in the folder `follow_up_20261223`:

| Check | Result for the 2,649 stars |
| --- | --- |
| The rhythm | 1,227 confirmed, 157 seen in two surveys, 377 seen in one survey, 321 undecided, 3 not confirmed, 564 not possible |
| The neighbours | for 2,464 stars no listed neighbour can cause the change, for 181 it stays open, for 4 a neighbour is the likely source |
| The velocities | 1,114 stars have enough of them. 326 move as two stars on a round path, 51 fit an oval path, 20 move in the rhythm with another timing, 20 show the light of two stars, 446 change in another way, 251 show no change |
| The next dimming | 1,275 stars have a date |

We also looked for more public data:

- **Spectra** exist for 244 of the 2,649 stars, 189 in LAMOST DR11 and 56 in GALAH DR4, one star is in both. We did not analyse them. The column `public_spectra` names the stars.
- **Old sky surveys** could show earlier events. We tried it with ten finds, in ASAS-3 (2000 to 2009) and on the photographic plates of Harvard (1889 to 1989). 18080 had already got darker around 2007, only just above the limit of our test. 1350 did so in 2003, 2007 and 2008. For five stars we saw nothing, although a similar event would have shown in at least half of the cases. For three the archives say nothing.

## How the levels came about

A rule gives each examined star a level from 1, well supported, to 5, no find or not decided. We wrote it before we counted. What happened later:

- At first 204 stars had level 1. Many others missed it only because the first neighbour check was coarse. After a full check it was 800.
- For some neighbours Gaia gives only a listed brightness. We used it, taken twice as bright to be careful. We chose this after we had seen the first counts, and it lifts more stars. Without it, level 1 would hold 521 stars today.
- Nine stars lost level 1, because their report called the rhythm only possible. So 791 were left.
- The comparison with other teams on 23 December took 27 more stars out of level 1. Others had reported the same, or their lists raised a doubt. So 764 were left in version 2.0.
- The deeper search of 24 and 25 December took 223 more stars out of level 1, because others had reported them earlier. So 541 are left. No star got a better level. The rules stayed the same, only the list of known reports grew.

A level speaks about the measurement, not about the cause.

## The second search for earlier reports

Version 2.0 compared our stars with star lists and about 1,600 public works. That was not enough. On 24 and 25 December 2026 programs opened 4,912 works on Zenodo, GitHub and arXiv, about 2.5 million files, and searched them for all 46,337 stars.

1. **Finding the star.** By Gaia number, by TESS number or by place in the sky, at most 2 arcseconds apart.
2. **Reading what the work says.** An own report of a dimming, an unsure hint, an automatic list nobody checked, a copy of a known list, or only the name. Only the first counts as a full report. Hints and unchecked lists are named, but they do not make a star known.
3. **Finding the first public day.** For Zenodo the day of the version, for papers the day they went online, for GitHub the first day the star stands in the project.
4. **Comparing the rhythm.** Same, half, double, a third or three times ours, different, or not comparable.
5. **Applying the same rules again.** The rules for letters and levels are those of version 2.0. With the old list of reports they give back every published letter and level.
6. **Checking twice.** A second program, written separately, calculated all numbers again.

For these stars our result is an independent confirmation. The AI model worked without the name of the star and without the web. But its file held values from Gaia, and at 236 of the 698 stars with a fitting rhythm (115 of the 471 confirmed ones) Gaia lists that rhythm too. There the two results are not fully separate.

## What we improved on the way

- **More data than in version 1.0.** There the AI models saw only a picture of the Gaia light curve. Now they had the measurements of several telescopes, and programs calculated the results again. So we went through all 1,914 entries of version 1.0 once more. 64 are corrected and 18 are withdrawn from the shortlist. An even earlier release was withdrawn.
- **We only correct what we examined.** For 132 entries of version 1.0 another list describes the star differently, but we have not examined these stars one by one. So we do not decide who is right. `correction.csv` marks them as "listed differently, not examined".
- **Tested programs.** A second AI model searched the recalculation for faults. It found 13 in early versions, and all were repaired before the final run. The programs come with invented stars and 17 tests, so that everyone can check them.
- **Reports read twice.** The 178 most unusual reports were read again word by word. In 26 a small detail did not fit, such as 16 cycles in the text and 15 in the list below it. The reports stay as the AI wrote them. The columns of `stars.csv` that begin with `report_` are copied from them, and the main values were calculated again by separate programs.

## Where the limits are

- **The rhythm is calculated, the cause is an interpretation.** Often only a spectrum can decide.
- **No expert has looked at the results yet.** This is the step that is still missing, and you are welcome to take it.
- **The first search looked for short changes.** Slow fading can be missing.
- **Neighbour stars.** For 2,464 of the 2,649 stars no listed neighbour can cause the change. For about 770 the answer rests on a listed brightness. Stars that Gaia does not list were not checked.
- **TESS data can hide long dimmings,** because slow changes are removed from them.
- **"No earlier report found" does not mean new.** We compared the stars with star lists and 4,912 public works. Nobody can read everything: very large files, files that are not open and tables that stand only in a journal can be missing. `OTHER_TEAMS.md` says where we looked. For 893 of the 2,649 stars we found no checked earlier report. 539 of these have no list entry and no finding or hint in another work, 354 only in lists or hints that nobody has checked.
- **The guide is a hint where to look first,** no judgement about a star.

Do you see a mistake? Please write to us, the address stands in the README.
