# Gaia DR4 dip candidate catalogue, version 2.0

**Stars that suddenly get darker: 18,585 candidates from Gaia DR4, 2,649 of them examined one by one. Data and programs are open to everyone.**

I am not an astronomer. I bring experience from many other fields, but this one was new to me. When ESA published Gaia DR4 in December 2026, I wanted to know what a private person can find in it with machine learning and AI, and what kind of pipeline I could build for that. Building it, from Gaia's data to this list, became a big part of the project. I worked from my private laptop, with rented servers in the cloud. I did it out of interest, and because I would like to contribute something to astronomy. This list is my contribution.

I have great respect for the scientific work behind it. The people of Gaia built a space telescope, measured around two billion stars again and again, and then gave the data to everyone. Others spent years on the catalogues and papers I learned from. Without them I could not have done any of this.

All stars here are candidates. AI models examined them and programs recalculated the results. No astronomer has checked them yet. If you are one, I would be very happy about your opinion.

## The results

| How the numbers fit together | Stars |
| --- | ---: |
| Programs searched the light of | 67.5 million |
| Their light changed suddenly, published in version 1.0 | 46,337 |
| Chosen from them, with data from more telescopes added | 18,585 |
| Examined in depth, one by one | 2,649 |
| **Best supported:** all three checks passed, and something new | **764** |
| **Most unusual:** the finds, told as short stories | **160** |

The last two rows answer different questions. The 764 are the best supported, and most of them are ordinary pairs of stars. The 160 are the most unusual, and some of them rest on little data. 34 stars are both.

**764 stars passed all three checks and show something that the lists I compared do not have.** A separate program calculated the rhythm of the report again and confirmed it. A second telescope saw the star get darker at the predicted times. No listed neighbour star can be the cause. 165 of these stars are in none of the lists, and 186 only in lists of candidates that nobody has checked yet. The other 413 are listed, but without what we see, for example another rhythm or a third body.

**75 examined stars were reported by other teams with the same rhythm.** So two independent results agree. For 21 of them version 1.0 of this catalogue had listed the dimming first. `OTHER_TEAMS.md` names the teams and the days.

**377 stars move in the rhythm of their dimming.** They come towards us and move away again, as two stars do that circle each other. Gaia measured this with a different instrument than the brightness. For 326 of them a round orbit fits. The other 51 need an oval one, which is weaker support.

**1,275 stars have a date for their next dimming.** Anyone with a suitable telescope can test these predictions, from 28 December 2026 on.

**160 finds are told as short stories in `FINDS.md`.** 436 of the examined stars show something rarer than a plain pair, for example dust, a disc of gas, a third body, an outburst or eclipses that change over the years. The most unusual reports were read again word by word, 178 in all, with one question in mind: what speaks against it? 160 remained. Each story has its numbers and its strongest doubt. The star number leads to the row in `stars.csv` and to the full report. Six of the 160 had been published before by professional teams. They are marked, and our results agree with theirs. Five of the finds:

- **229, probably four stars behind one point of light.** Two pairs of stars eclipse each other in different rhythms. When the eclipses of one pair come early, those of the other come late. So the two pairs probably circle each other. Professional astronomers had published both rhythms in 2023, and our result agrees.
- **4839, the eclipses that may one day stop.** Two stars much like our Sun hide each other every 26 days. The eclipses grew deeper for years and are now fading, probably because an unseen third body slowly tilts the orbit.
- **7921, the star that slips behind dust.** Nine times it faded for weeks, about every 536 days, probably behind a ring of dust.
- **15151, perhaps a body the size of Jupiter.** A Sun-like star lost about 0.8 percent of its light twice. A planet, a brown dwarf or a very small star may have passed in front of it. If the rhythm is right, the next chance to see it comes between 12 and 17 July 2027, most likely on 16 July.
- **1350, a red giant that dims again and again.** It lost about half of its visible light twice. An old sky survey shows three more fadings, in 2003, 2007 and 2008.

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
| A small dark body passes in front | 9 | 15151, see above |
| Rare changes in or around the star | 5 | 1350, see above |
| Gravity of a passing object magnifies the light | 3 | 328: about five times brighter for a while |
| A quasar, the bright centre of a far galaxy | 1 | 396: its light travelled for about 8 billion years |

These are 2,572 stars. For another 57 the change most likely came from the measurement itself, for example when the light of a neighbour slipped in. For 20 no explanation was clearly better than the others.

The table gives each examined star a level: 1 all three checks passed and something new (764 stars), 2 strong candidate (932), 3 candidate with an open cause (365), 4 already known (511), 5 no find or not decided (77).

## The 3D documentary: When Stars Grow Dark

**[Fly to the stars in your browser](https://fabian-juenemann.github.io/when-stars-grow-dark/).** You can visit stars that dim, watch eclipsing pairs circle each other and see which explanations are possible. It is built on official scientific data and published depictions. Where something is imagined, it says so.

A lot of work went into it. I made it to open this subject up to more people. Its [source code](https://github.com/fabian-juenemann/when-stars-grow-dark) is open, and so is the [Salt Engine](https://github.com/fabian-juenemann/salt-engine), the 3D engine it runs on.

If you like it, please share it. I am not on social media myself, so every share helps.

## What is in this release

Version 2.0 is the current version. The large files are on [Zenodo](https://doi.org/10.5281/zenodo.25324446), and this link always leads to the newest version. Texts and programs are also on [GitHub](https://github.com/fabian-juenemann/gaia-dr4-dip-candidates).

| File | What it holds |
| --- | --- |
| `FINDS.md` | the 160 finds, each with its numbers and the strongest doubt |
| `stars.csv` | one row for each of the 18,585 stars, columns explained in `TABLE_COLUMNS.md` |
| `observing_list.csv` | the 1,275 dates, and 927 good stars to begin with |
| `star_cards_*.zip` | the measurements of all 18,585 stars, one card for each |
| `star_reports_*.zip` | one ZIP for each of the 2,649 examined stars: measurements, all calculations, report and later checks |
| `all_reports.zip` | only the reports, to read or search |
| `where_is_my_star.csv` | which file holds which star |
| `correction.csv` | what changed since version 1.0 |
| `programs.zip`, on GitHub `programs/` | all programs |
| `METHOD.md` | how the work was done and where the limits are |
| `DATA_SOURCES.md`, `OTHER_TEAMS.md` | sources, credits and the work of other teams |

## 927 stars that are worth your time

**I would have liked to examine these stars myself.** They show a clear signal and are in none of the lists I compared. I have good reason to think that there is more to find: of the 840 examined stars that are in no list either, 585 reached level 1 or 2. I took the stars with the strongest evidence first, so the share may be lower for the next ones.

But I have to stop here. I am a private person without a data centre, and I cannot go on paying for the cloud servers. So I pass the list on. `observing_list.csv` gives a reason and a first step for each of these stars, and the star card has all measurements. Bring your own AI model, or just start with your own eyes. If you find something, I would love to hear about it.

The other 15,009 stars that are not examined yet have their place in the guide too. Most of them are known variable stars or have too little data so far. For 1,455 of all 15,936, two AI models had looked at a picture of the Gaia light curve for version 1.0. The column `v1_reviewed` marks them.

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
- **"In no list" does not mean new.** But I took great care to find out. Every examined star was compared with the star lists in `DATA_SOURCES.md`, with 835 public projects on GitHub, 401 works on Zenodo and 394 papers on arXiv. I tried to read every public GitHub project about Gaia DR4 that was changed in December 2026. So a star that I still missed was hard to find. It can happen all the same: some earlier reports turned up only on the last evening. If you know one, please write to me, and I will name it. `OTHER_TEAMS.md` says where I looked and what I could not read.
- **The reports stay as the AI wrote them,** small mistakes included. The main values were calculated again by separate programs. In `stars.csv` these columns begin with `recalc_`, `rv_` and `next_`.
- **`METHOD.md` has the limits in detail,** also how many stars would pass a stricter count.

**Changes since version 1.0:** I went through all 1,914 entries again. 64 are corrected, 18 are withdrawn from the shortlist and 246 are still open. `correction.csv` gives the reason for each. Version 1.0 stays available.

## About this project

I have a passion for complex IT systems, machine learning, agentic AI and astronomy. In this project all of it came together.

Most of my work went into the pipeline. It takes this huge dataset, adds measurements from other telescopes and entries from many catalogues, and then filters and sorts the stars. At one point 20 cloud machines worked on it in parallel. As a private person I had to make compromises because of the cost, and I have tried to name them openly.

What surprised me most was the effort, the very steep learning curve, how many catalogues and sources there are, and the sheer amount of data. I am no expert at classifying stars, and I learned an incredible amount in these weeks.

2,649 stars were examined one by one, each with its measurements, a full report and the doubts. A separate program recalculated the rhythms wherever that was possible, and more than a thousand stars have a date on which anyone can test the prediction. I took great care so that others can build on this work, and I would be delighted if it helps someone to find something new.

## Please write to me

If you know better, please tell me. I would love to learn from you. I do not know anyone who works in this field or shares this interest, so I am happy about every message, whether it is a question, a correction or you simply want to talk about it: **gaia@fabian-juenemann.com**

**Please keep me in the loop.** Are you looking at one of these stars again, observing it with a telescope or writing about it? Then I would love to hear how its story goes on. And if this catalogue helped you, I would be very happy if you cite it.

## Licence and thanks

Results and texts: CC BY-NC 4.0, free to use with credit, not for commercial use. Programs: Apache License 2.0. The measurements belong to the teams that made them. The ASAS-SN measurements are not covered by my licence, see `DATA_SOURCES.md`. To cite this work, please use the Zenodo record.

Thank you to the people behind Gaia, ASAS-SN, ZTF, TESS, WISE, 2MASS, LAMOST, GALAH, ASAS-3 and DASCH, and to the astronomers whose lists and papers made this work possible.

*Dedicated to Neimante.*
