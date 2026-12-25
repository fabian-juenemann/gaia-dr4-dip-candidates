# Gaia DR4 dip candidate catalogue, version 2.1

**Stars that suddenly get darker: 18,585 candidates from Gaia DR4, 2,649 of them examined one by one. Data and programs are open to everyone.**

All stars here are candidates. AI models examined them and programs recalculated the results. No astronomer has checked them yet. If you are one, I would be very happy about your opinion.

> **New in version 2.1:** After version 2.0 I searched 4,912 public works of others for our stars. For 551 of the 2,649 examined stars others had reported a finding of their own before. 789 more stand only in unsure hints or in automatic lists that nobody has checked. Each now carries the name of the team, the day and the source. Where the rhythm fits, our result is an independent confirmation. The table also shows what was known before, what our analysis adds, and where this catalogue named the star first. [Read more](#found-on-our-own-reported-earlier-by-others)

## The results

| How the numbers fit together | Stars |
| --- | ---: |
| Programs searched the light of | 67.5 million |
| Their light changed suddenly, published in version 1.0 | 46,337 |
| Chosen from them, with data from more telescopes added | 18,585 |
| Examined in depth, one by one | 2,649 |
| **Best supported:** all three checks passed, and in no checked list or report of others | **541** |
| **Most interesting to us:** our own preselection, told as short stories | **53** |

The last two rows answer different questions. The 541 are the best supported, and most of them are ordinary pairs of stars. The 53 are the cases that we found most interesting, and some of them rest on little data. 12 stars are both. For 32 of the 53 our program could not confirm the rhythm. For 16 it could not start, mostly because the star changed only once or without a rhythm. For 16 the result stayed undecided, often because the program expects a steady rhythm and equal depth, while exactly these eclipses change or shift. The strongest doubt stands on each card.

**541 stars passed all three checks and show something that I found in no checked list or report of others.** A separate program calculated the rhythm of the report again and confirmed it. A second telescope saw the star get darker at the predicted times. No listed neighbour star can be the cause. For 75 of these stars I found no entry in a list and no finding or hint in another work, and 152 stand only in lists or hints that nobody has checked yet. The other 314 are known, but without what we see, for example another rhythm or a third body.

The table gives each examined star a level: 1 all three checks passed, and in no checked list or report of others (541 stars), 2 strong candidate (825), 3 candidate with an open cause (364), 4 already known (842), 5 no find or not decided (77).

**For 551 examined stars others had reported a finding of their own before version 2.0.** 79 more stand in an unsure hint, and 710 only in automatic lists that nobody has checked. I did not know that for most of them. It came out in a second, much deeper search after the release. For 471 stars the rhythm fits a finding of others, so two analyses agree. The section "Found on our own, reported earlier by others" below explains it.

**377 stars move in the rhythm of their dimming.** They come towards us and move away again, as two stars do that circle each other. Gaia measured this with a different instrument than the brightness. For 326 of them a round orbit fits. The other 51 need an oval one, which is weaker support.

**1,275 stars have a date for their next dimming.** Anyone with a suitable telescope can test these predictions, from 28 December 2026 on.

**53 stars are told as short stories in `FINDS.md`.** This is only our own preselection: the cases that we found most interesting, chosen by us and not by astronomers. **Many more interesting stars stand in the full list.** 436 of the examined stars show something rarer than a plain pair, for example dust, a disc of gas, a third body, an outburst or eclipses that change over the years. In `stars.csv` the column `report_extras` names what is special about a star, and `find_status` marks 137 more that came close. Each story has its numbers and its strongest doubt, and says what was known before and what is new. The star number leads to the row in `stars.csv` and to the full report.

**The selection is new in version 2.1, and stricter.** Version 2.0 told 160 stories. Now a star is only there if our analysis shows something remarkable that we found in no earlier report. 9 stories are new. 116 left the list, because others had described the same before, because the evidence was too weak, or because other cases are more striking. All of these stars keep their row and their report in the catalogue. Five of the 53:

- **4839, the eclipses that may one day stop.** Two stars much like our Sun hide each other every 26 days. The eclipses grew deeper for years and are now fading, probably because a third body, whose orbit Gaia lists, slowly tilts the pair.
- **1410, an eclipse that took 66 days.** A cool giant probably slid in front of its hotter partner and hid it completely for about 18 days. One full round probably takes more than eight years.
- **1938, perhaps the naked core of a robbed star.** Every 11.5 days a small, very hot body disappears behind a larger, cooler star. It is too small for a normal star and too large for an ordinary white dwarf, so its partner may once have taken its outer layers.
- **3303, did two worlds break apart?** This star once lost about 6.5 percent of its light. In the same months its infrared glow rose by a third and stayed up for years. It looks like fresh dust, perhaps from two worlds that broke apart.
- **542, the one-time flash that came back.** A star list calls it a gravitational lens, an event that should not repeat. But one telescope saw two more brightenings, so a hot star probably throws out gas.

**What most likely makes the light change**

| Most likely cause | Stars | One of them |
| --- | ---: | --- |
| Two stars cover each other | 1,926 | 4783: the eclipses became three to four times deeper within ten years |
| Two stars cover each other, probably with a third body in the system | 153 | 72: every 80 days a giant seems to hide the whole pair |
| Two pairs of stars in one point of light, probably four stars | 35 | 9492: two rhythms, one early when the other is late |
| Dark spots on the star | 192 | 5030: a giant that also seems to have a heavy, almost dark companion |
| Dust passes in front of the star | 115 | 1467: the dust came back after eight years |
| A hot star builds a disc of gas | 93 | 3716: darker in visible light and much brighter in infrared |
| The star swells and shrinks | 30 | 369: a red giant with a rhythm of about 56 days, 14 percent brighter at one peak |
| An outburst | 10 | 1145: it flared up, and afterwards its fine trembling was gone |
| A small dark body passes in front | 9 | 15151: a Sun-like star lost about 0.8 percent of its light twice, perhaps to a body the size of Jupiter |
| Rare changes in or around the star | 5 | 1350: a red giant lost about half of its visible light twice |
| Gravity of a passing object magnifies the light | 3 | 328: about five times brighter for a while |
| A quasar, the bright centre of a far galaxy | 1 | 396: its light travelled for about 8 billion years |

These are 2,572 stars. For another 57 the change most likely came from the measurement itself, for example when the light of a neighbour slipped in. For 20 no explanation was clearly better than the others.

## 873 stars that are worth your time

**I would have liked to examine these stars myself.** They show a clear signal, and I found no earlier report of them. Version 2.0 had 927 stars here. 54 of them left this group, because the later search found an earlier report. I have good reason to think that there is more to find: of the 618 examined stars without a list entry and without a finding or hint in another work, 384 reached level 1 or 2. I took the stars with the strongest evidence first, so the share may be lower for the next ones.

But I have to stop here. I am a private person without a data centre, and I cannot go on paying for the cloud servers. So I pass the list on. `observing_list.csv` gives a reason and a first step for each of these stars, and the star card has all measurements. Bring your own AI model, or just start with your own eyes. If you find something, I would love to hear about it.

The other 15,063 stars that are not examined yet have their place in the guide too. Most of them are known variable stars or have too little data so far. For 1,455 of all 15,936, two AI models had looked at a picture of the Gaia light curve for version 1.0. The column `v1_reviewed` marks them.

## Found on our own, reported earlier by others

Version 2.0 said of 1,094 stars that no earlier report was found. That was true for the search I had done until then. After the release I searched much deeper, on 24 and 25 December 2026: programs opened 4,912 public works on Zenodo, GitHub and arXiv and compared them with all 46,337 stars. **For 194 of the 1,094 stars somebody else had been earlier with a finding of their own.** 29 more stand in an unsure hint, and 317 only in automatic lists that nobody has checked. I am sorry that I had missed them, and I am glad to name these people now.

**Where the rhythm fits, our result is an independent confirmation, not a first find.** The AI model got each star without its name, was not allowed to search the web and did not know of the other report. For 471 of the 1,340 stars with any earlier entry the rhythm of a finding by others is the same, or a simple multiple of it such as half or double. For the rest it differs, only an unchecked list or an unsure report has it, or the two cannot be compared. "Independent" means our own analysis. It does not always mean other measurements, because many teams use the same public surveys. And 344 of the 471 confirmations rest on one large catalogue that was made by programs, the one of J. Montes. So it means that two calculations agree, not that two people looked at the star. For 115 of them Gaia's own tables give this rhythm too. Our files held Gaia's values, so there our rhythm is not fully separate.

**Where this catalogue was first, it says so too.** Version 1.0 made all 46,337 stars public as candidates on 17 December 2026. For 19 of the examined stars with an earlier report, the other report came after that day, and for 7 more it came after version 2.0. Where no older list had such a star either, `stars.csv` says that this catalogue named it first as a candidate. Version 1.0 showed the dimming, not the rhythm. So where another team was first with the rhythm, that stands beside it. A first, early release was public from 2 to 5 December 2026. It named 1,357 of the stars as candidates. I withdrew it for two reasons: I had not checked thoroughly enough and could not rule out wrong claims, and it held personal data that did not belong there. I preferred to start again properly, and version 1.0 is the result. All of these stars are in it too, judged by stricter rules. The files of the early release are no longer public, so for most of these stars you cannot check that day. 1,065 of them were in no older list or work. They carry a mark in a column of their own, `early_release`, and I do not count them here.

Each of these stars now carries the name of the team, the day, the rhythm they gave and the source in APA 7 style. What version 2.0 had said stands beside it.

**What stood there before, and what our analysis adds.** An entry in a list is not the same as an examination. For 952 of these stars the first report was only an unsure hint or an automatic list that nobody had checked. Most of the others stand as one row in a large catalogue, with a rhythm and few words more. We looked at each star one by one: with several telescopes, with its neighbours, with the most likely cause and with what speaks against it. So `stars.csv` now has two columns side by side, `known_before` and `new_from_us`. Where another team had found the same as we did, the second one says so: a confirmation, nothing more. Four examples:

| Star | What stood there before | What our analysis adds |
| --- | --- | --- |
| 72 | J. Montes, 7 December 2026: one of 100,000 pairs in a catalogue, with a rhythm of 80.16 days | A second, close pair hides in the same light, with eclipses every 1.62 days. They seem to vanish while a giant passes in front. So these are probably three stars |
| 4783 | J. Montes, 7 December 2026: a pair of stars in the same catalogue, with our rhythm of 6.58 days | Within about ten years the eclipses became three to four times deeper. The orbit seems to be tilting |
| 3114 | IJspeert et al. 2024: a pair of stars with half our rhythm, and the authors' own check doubts the result | The eclipses come up to an hour early or late, in a pattern of 376 days. That fits an orbit that Gaia lists, so a third star probably circles the pair |
| 5188 | IJspeert et al. 2024: a pair of stars with half our rhythm, and the authors' own check doubts the result | Within about seven years each eclipse grew from about 5 to almost 6 hours. Something seems to tilt the orbit |

| What the table says about an examined star | Version 2.0 | Version 2.1 |
| --- | ---: | ---: |
| A, no checked earlier report found | 1,094 | 893 |
| B, known star, possible new finding | 722 | 605 |
| C, reported by others, our result confirms it | 502 | 813 |
| D, this very effect was already reported | 9 | 29 |
| E, not decided | 322 | 309 |

## What changed

**Changes since version 2.0:** the earlier reports by others, the letters and levels that follow from them, and 13 short sentences with a wrong or incomplete number. No measurement and no calculated rhythm was changed. `CHANGES.md` lists everything.

**Changes since version 1.0:** I went through all 1,914 entries again. 64 are corrected, 18 are withdrawn from the shortlist and 246 are still open. `correction.csv` gives the reason for each. Versions 1.0.0, 1.0.1 and 2.0.0 stay available.

## What is in this release

Version 2.1 is the current version. The large files are on [Zenodo](https://doi.org/10.5281/zenodo.25324446), and this link always leads to the newest version. Texts and programs are also on [GitHub](https://github.com/fabian-juenemann/gaia-dr4-dip-candidates).

| File | What it holds |
| --- | --- |
| `FINDS.md` | our preselection of 53 stars, each with its numbers and the strongest doubt |
| `stars.csv` | one row for each of the 18,585 stars, columns explained in `TABLE_COLUMNS.md` |
| `earlier_reports.csv` | all earlier reports by others that we know of, for all 46,337 stars: who, when, what they said, source |
| `works_compared.csv` | every work of others that we looked at, 5,962 in all, with its source in APA 7 style |
| `candidates_46337.csv` | the list of version 1.0 with all its columns, and the earlier reports beside it |
| `observing_list.csv` | the 1,275 dates, and 873 good stars to begin with |
| `star_cards_*.zip` | the measurements of all 18,585 stars, one card for each |
| `star_reports_*.zip` | one ZIP for each of the 2,649 examined stars: measurements, all calculations, report and later checks |
| `all_reports.zip` | only the reports, to read or search |
| `where_is_my_star.csv` | which file holds which star |
| `CHANGES.md` | what changed since version 2.0, with all numbers |
| `correction.csv` | what changed since version 1.0 |
| `programs.zip`, on GitHub `programs/` | all programs |
| `METHOD.md` | how the work was done and where the limits are |
| `DATA_SOURCES.md`, `OTHER_TEAMS.md` | sources, credits and the work of other teams |

## Everything is open source

You can follow every step and use every program for stars of your own.

| Step | Where to find it |
| --- | --- |
| Search for sudden changes: my detector, a neural network together with decision trees | `programs/detector_1_0/`. The trained model, 603 MB, is in [version 1.0.1](https://doi.org/10.5281/zenodo.25384688) |
| Collect the measurements of a star | `programs/fetch/` and `programs/starfile/` |
| The task for the AI model, word for word | `programs/ask/` |
| Check the rhythm, the neighbours and the velocities, calculate the next dimming | `programs/recheck/` and `programs/follow_up/` |
| The table, the levels and the guide, each with its rule | `programs/table/` and `programs/guide/` |
| What the AI models wrote | `all_reports.zip` |

**The calculations for each star are included.** The ZIP of an examined star holds four parts, so you can check a result yourself or go on from there:

- `input/` the measurements the AI model got
- `work/` the scripts it wrote for this star, with their results and pictures
- `report.md` what it concluded from them
- `follow_up_20261223/` the later checks by separate programs, with their data

Only the technical logs of the AI runs, caches and duplicate files are left out.

Five invented stars let you try the programs without a download. The programs are under the Apache License 2.0. The trained model and the results are free for non-commercial use, under CC BY-NC 4.0.

## How it was done

Programs searched 67.5 million stars and chose 46,337 with sudden changes. From these came the 18,585. Then one AI model examined each star alone, without knowing its name or position. Claude Opus 5.6 did 2,409 stars and GPT-6.3 Astra 240. Gemini 4 Neon copied the results into the table, and programs checked and recalculated them. "We" in the other files means me and these AI models.

Mean number of tokens for one star:

| Model | New input | Read from the cache | Output | Stars counted |
| --- | ---: | ---: | ---: | ---: |
| Claude Opus 5.6, effort high | 100,900 | 643,500 | 30,900 | 2,095 |
| GPT-6.3 Astra, effort xhigh | 196,200 | 7,138,500 | 42,200 | 240 |

## Good to know

- **The rhythm is calculated, the cause is an interpretation.** Often a spectrum could settle it. For every examined star the table says what would help most.
- **"No earlier report found" does not mean new.** It only says that I did not find one. Version 2.0 showed how easily that happens: two days later, 194 of its 1,094 stars with this note turned out to have one, and 346 more at least an unsure hint or an entry in an unchecked automatic list. By now programs have compared the stars with the lists in `DATA_SOURCES.md` and with 4,912 public works. No person has read all of them, and very large files or files that are not open are still missing. If you know an earlier report, please write to me, and I will name it. `OTHER_TEAMS.md` says where I looked and what I could not read.
- **The reports stay as the AI wrote them,** small mistakes included. The main values were calculated again by separate programs. In `stars.csv` these columns begin with `recalc_`, `rv_` and `next_`.
- **`METHOD.md` has the limits in detail,** also how many stars would pass a stricter count.

## The 3D documentary: When Stars Grow Dark

**[Fly to the stars in your browser](https://fabian-juenemann.github.io/when-stars-grow-dark/).** You can visit stars that dim, watch eclipsing pairs circle each other and see which explanations are possible. It is built on official scientific data and published depictions. Where something is imagined, it says so.

A lot of work went into it. I made it to open this subject up to more people. Its [source code](https://github.com/fabian-juenemann/when-stars-grow-dark) is open, and so is the [Salt Engine](https://github.com/fabian-juenemann/salt-engine), the 3D engine it runs on.

If you like it, please share it. I am not on social media myself, so every share helps.

## About this project

I am not an astronomer. I bring experience from many other fields, but this one was new to me. When ESA published Gaia DR4 in December 2026, I wanted to know what a private person can find in it with machine learning and AI, and what kind of pipeline I could build for that. Building it, from Gaia's data to this list, became a big part of the project. I worked from my private laptop, with rented servers in the cloud. I did it out of interest, and because I would like to contribute something to astronomy. This list is my contribution.

I have a passion for complex IT systems, machine learning, agentic AI and astronomy. In this project all of it came together.

Most of my work went into the pipeline. It takes this huge dataset, adds measurements from other telescopes and entries from many catalogues, and then filters and sorts the stars. At one point 20 cloud machines worked on it in parallel. As a private person I had to make compromises because of the cost, and I have tried to name them openly.

What surprised me most was the effort, the very steep learning curve, how many catalogues and sources there are, and the sheer amount of data. I am no expert at classifying stars, and I learned an incredible amount in these weeks.

2,649 stars were examined one by one, each with its measurements, a full report and the doubts. A separate program recalculated the rhythms wherever that was possible, and more than a thousand stars have a date on which anyone can test the prediction. I took great care so that others can build on this work, and I would be delighted if it helps someone to find something new.

I have great respect for the scientific work behind it. The people of Gaia built a space telescope, measured around two billion stars again and again, and then gave the data to everyone. Others spent years on the catalogues and papers I learned from. Without them I could not have done any of this.

## Please write to me

If you know better, please tell me. I would love to learn from you. I do not know anyone who works in this field or shares this interest, so I am happy about every message, whether it is a question, a correction or you simply want to talk about it: **gaia@fabian-juenemann.com**

**Please keep me in the loop.** Are you looking at one of these stars again, observing it with a telescope or writing about it? Then I would love to hear how its story goes on. And if this catalogue helped you, I would be very happy if you cite it.

## Licence and thanks

Results and texts: CC BY-NC 4.0, free to use with credit, not for commercial use. Programs: Apache License 2.0. The measurements belong to the teams that made them. The ASAS-SN measurements are not covered by my licence, see `DATA_SOURCES.md`. To cite this work, please use the Zenodo record.

Thank you to the people behind Gaia, ASAS-SN, ZTF, TESS, WISE, 2MASS, LAMOST, GALAH, ASAS-3 and DASCH, and to the astronomers whose lists and papers made this work possible.

*Dedicated to Neimante.*
