# How the finds of version 2.1 were chosen

`FINDS.md` on Zenodo shows the stars that we find most interesting ourselves. AI models read the reports, wrote the cards and rated the interest. No astronomer has chosen or checked them. So the list is a matter of taste to a degree, and these files show how it came about.

| File | Content |
| --- | --- |
| [FINDS_RULE.md](FINDS_RULE.md) | When a star may be a find at all: the effect is unusual, the evidence carries it, nobody had it before, our own checks do not speak against it. With all additions, their times and what was known by then |
| [INTEREST_SCALE.md](INTEREST_SCALE.md) | The scale from 1 to 5 for how striking a star is |
| [CHOICE_RULE.md](CHOICE_RULE.md) | The last choice and the order, with its later changes |
| `choose_finds.py` | Applies the choice rule to a list of stars. `python finds/choose_finds.py --selftest` tries it with invented ones |

**Not written blind.** Some points were added after we had seen which stars they would hit. The rule files say so at each place. The program cannot repeat the choice from the public files alone, because the marks of the readers and of the sceptic round are not part of the release.

In the rules "the leading AI model" is the one that led the work, and "the publisher" is the person who publishes this catalogue. Some files named there are not here.
