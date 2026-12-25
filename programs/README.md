# Programs of version 2.1

**New in version 2.1:** `earlier_reports/` shows how the reports of others changed letters and levels, and `finds/` how the finds were chosen. Everything else is as in release 2.0, so these pages still speak of release 2.0.

**All stars of the release are candidates only. No astronomer has checked them.**

**What is this?** Some stars suddenly get darker for a while. Another star, a cloud of dust or a planet can pass in front of them. Sometimes only the measurement is wrong. The space telescope Gaia measured such changes. These programs collect all measurements of one star in one small folder, give it to an AI model with a fixed task, and then calculate again whether a repeated dimming that the AI reports really stands in the data.

**What do I get?** Five invented stars to try everything, the program that builds the star files, our task for the AI model, the check of its answers, our own recalculation, a forecast of the next dimming, a program that loads the public measurements of any star, the programs and rules behind the large table, the guide, the correction of version 1.0, the levels, the plain texts and the follow-up checks of 23 December 2026, and the detector of version 1.0.

**Who is it for?** For everyone who wants to check how release 2.0 was made, or who wants to do the same with a star of their own.

## First command

You need Python 3.11. In this folder, on Linux or macOS:

```
python3.11 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
python run_all.py
```

On Windows the second line is `.venv\Scripts\activate`. We have tried it on Linux only.

The last command takes about half a minute and sends nothing anywhere. At the end you should see exactly these lines:

```
star    report says   period in report  recalculation       period found  depth percent  next dimming
TEST-1  eclipsing     4.1837            confirmed           4.183562      19.46          2026-12-31T09:48:49Z
TEST-2  dust          -                 not possible        -             -              -
TEST-3  spots         11.42             seen in one survey  11.42         5.10           -
TEST-4  measurement   -                 not possible        -             -              -
TEST-5  eclipsing     6.3               undecided           6.304004      0.21           -

ALL THE SAME: 5 star files and 5 table rows are identical to example/expected.
RUN OK: 34 steps went through, and stars_v2.csv, levels.csv, guide.csv, correction.csv, velocities.csv, levels_2.csv, stars.csv, earlier.csv and letters_2_1.csv are identical too.
```

Times are in days, `depth percent` is the loss of light that our program found. A dash means there is no value. All results are in the new folder `work`. The small table is `work/table.csv`, the large one is `work/stars_v2.csv`, and `work/stars.csv` is the same table after the follow-up checks, with all columns of the release. To run it again, give another folder name: `python run_all.py work2`.

The tests take about two minutes: `python tests/test_all.py`. The last line must be `TESTS OK 18 of 18`.

## Go on where we stopped

Most stars of the release have not been examined by anyone. These steps take one of them from the list to a forecast. You need `stars.csv` and the star cards from the data of the release. We use star 123 as an example, put in your own number.

**1. Choose a star.** In `stars.csv` of version 2.1 the group `start here` in the column `guide_group_2_1` holds the stars where a first look promises most. This prints them, the best first:

```
python -c "import csv; [print(r['star'], r['guide_reason'], r['guide_first_step']) for r in sorted(csv.DictReader(open('stars.csv', encoding='utf-8')), key=lambda r: int(r['guide_rank'] or 0)) if r['guide_group_2_1'] == 'start here']"
```

**2. Take its star card.** A star card holds all measurements we had of the star. Each file `star_cards_...zip` holds 1,000 stars, `where_is_my_star.csv` names the right one:

```
python -m zipfile -e star_cards_00001_01000.zip cards
```

**3. Look at it.** Read `cards/00123/kopf.txt` and print the measurements: go to the folder `cards/00123` and type `python lesen.py 0 3`. Or give the card to an AI model that can run programs:

```
python ask/ask_model.py star cards/00123 my_run
```

Give the model the text of `my_run/prompt.txt`, let it work in the folder `my_run`, and save its answer as `my_run/00123.md`. More on this below. Then bring the facts of the report into the form. You can fill it in yourself, or a model does it:

```
python ask/ask_model.py read my_run/00123.md my_reading
mkdir my_forms
python reading/check_form.py my_run/00123.md my_reading/answer.json my_forms/00123.json
```

The second command makes a folder, the third one wants the answer to `my_reading/prompt.txt` in `my_reading/answer.json`.

**4. Calculate again.** Does the repeated dimming really stand in the measurements?

```
python recheck/make_lists.py claims my_forms my_claims.csv
python recheck/export_points.py my_points.csv cards/00123
python recheck/recheck_dimming.py my_points.csv my_claims.csv my_recheck.csv
```

`my_recheck.csv` holds the answer in the column `verdict`. Only `confirmed` means that one telescope predicted the dimmings and others saw them. A report without a period cannot be tested. The program then says `undecided` and names what is missing, `stars.csv` says `not possible`.

**5. When does it dim next?** This needs a period that stood the test. A single dimming gives no date.

```
python recheck/make_lists.py forecast my_forms cards stars.csv my_recheck.csv my_forecast.csv
python recheck/next_dimming.py my_forecast.csv my_next.csv --after 2027-01-01 --count 3
```

Then look at the star at that time, or load newer measurements with `fetch/get_star.py`, see "Your own star". The tests go through these steps with the invented star TEST-1 in the place of a star card. A result is a candidate until an astronomer has checked it.

## The five invented stars

| Star | What we put in | What comes out |
| --- | --- | --- |
| TEST-1 | Two stars that eclipse each other every 4.1837 days | Confirmed. One telescope alone predicts the eclipses, the others see them |
| TEST-2 | One single long dimming, as dust could make it | No period, so there is nothing to recalculate |
| TEST-3 | A star with dark spots that turns in 11.42 days | Seen in one survey only, although Gaia shows it too. See the limits below |
| TEST-4 | A quiet star with one faulty Gaia value | No period, the report calls it a faulty measurement |
| TEST-5 | A quiet star with a report that claims a wrong period on purpose | Undecided. The recalculation does not support the claim |

The five reports in `example/reports` and the filled forms in `example/answers` are made up too. An AI assistant wrote them to fit the invented stars, while it built these programs. They are not answers to our task, so they say nothing about how well an AI model solves it. The same holds for the plain sentences and the card in `example/texts`, and for the catalogue entries that `make_test_lists.py` invents: no catalogue has these stars.

`make_test_follow_up.py` also invents velocities, neighbours and public spectra for them. They are there to try the programs and do not tell the same story as the light.

| Star | Velocities we put in | What comes out |
| --- | --- | --- |
| TEST-1 | A round orbit of 4.1837 days | Moves in the rhythm of the dimming |
| TEST-2 | Only 6 usable visits | Too few measurements |
| TEST-3 | An oval orbit of 11.42 days | Moves in the rhythm of the dimming, oval orbit |
| TEST-4 | No movement | No change seen. It also gets an invented public spectrum that says quasar, so the released table takes out its temperature, size and distance |
| TEST-5 | Two stars that both shine | Two sets of lines |

TEST-5 also gets an invented neighbour that changed at the same moment. So its level goes from 3 (candidate) to 5 (no find).

## How one star goes to an AI model

```
python ask/ask_model.py star work/stars/TEST-1 my_run
```

This makes the folder `my_run` with the star file in `input`, an empty folder `work` and the complete task in `prompt.txt`. Nothing is sent. Start an AI model that can run programs in this folder and give it the text of `prompt.txt`. It answers with a report. With `--command "..."` the program starts your own command line client for you. An AI model that can run programs can also change files, so use a container or a computer without private data. A run can cost money.

```
python ask/ask_model.py read example/reports/TEST-1.md my_reading
```

This prepares the second question: a model copies the facts of a finished report into a form. `reading/check_form.py` then checks that every number really stands in the report. What does not is thrown out.

## From the reports to the release

`run_all.py` does these steps for the five invented stars. The rules stand in files of their own. They were written before the results they judge were counted, and most of them say what their author knew already. Later changes stand in the additions, with the reason and what was known by then.

| Step | Program | Rule |
| --- | --- | --- |
| Large table, one row per star | `table/build_table.py`, checked by `table/check_table.py` | `table/TABLE_RULES.md` and additions 1, 2 and 3. Columns: `table/TABLE_COLUMNS.md` |
| New or already known | `table/novelty.py` | `table/NOVELTY_RULE.md` |
| Second recalculation without TESS | `recheck/make_lists.py without_tess`, then `recheck/recheck_dimming.py` | addition 2 |
| Levels 1 to 5, before the follow-up | `table/build_levels.py` | `table/LEVEL_RULE.md`. Additions 1 and 2 only say which reports were read in full |
| Guide for stars not examined one by one | `guide/build_guide.py`, checked by `guide/check_guide.py` | `guide/GUIDE_RULE.md` |
| Correction of version 1.0 | `correction/build_correction.py`, checked by `correction/check_correction.py` | `correction/CORRECTION_RULE.md` and addition 1 |
| Plain sentences, objections, marks | `texts/make_prompt.py` writes the question, an AI model answers it, `texts/check_plain.py` checks the sentences | `texts/plain_prompt.txt`, `contradict_prompt.txt`, `marks_prompt.txt` |
| Find cards | written by an AI model that reads the full report, checked by `texts/check_finds.py` | `texts/FIND_TASK.md` |

About the guide: The rule was written before we noticed that 1,455 of these stars had a short look for version 1.0, so its title says nobody examined. The column `v1_reviewed` marks them.

The rule files are unchanged copies, except `NOVELTY_RULE.md`, `TABLE_COLUMNS.md`, `FIND_TASK.md`, `NEIGHBOUR_ALL_RULE.md`, `NEIGHBOUR_ALL_CHECK.md` and `OLD_ARCHIVES_RULE.md`, where private links, names, paths and a note were taken out or a sentence was fitted to this folder. So the rules speak of files and folders of ours that are not here. "Neon" in them is short for Gemini 4 Neon, the second AI model, which read finished reports and filled the forms. "The leading AI model" is the one that led the work, "the publisher" is the person who publishes this catalogue. For version 2.1 these two words were put into the rule files in the place of others, so their checksums differ from version 2.0. The rules themselves are the same. In the programs we took out private paths and the reading of our private store, and the number of stars is now an argument.

For your own stars you need the files that [INPUT.md](INPUT.md) describes. `table/make_inputs.py` puts them together, and `run_all.py` shows every command in its order.

## Earlier reports by others, new in version 2.1

On 24 and 25 December 2026 we compared the stars with thousands of public works of other people. Many stars had been named before. `earlier_reports/first_reports.py` works out who was first, and `earlier_reports/new_letters.py` gives the letters and levels again. The rules of release 2.0 stay as they are, only their input grows. `run_all.py` does both for the five invented stars. See [earlier_reports/README.md](earlier_reports/README.md).

## The follow-up checks

After the first table was ready we looked at the examined stars again, with public data of Gaia and of older surveys. These programs are in `follow_up`. The report of a star was not changed. The table shows the level before and after.

| Question | Program | Rule |
| --- | --- | --- |
| Did a neighbour star make the dimming? We look whether it changed at the same moment, and whether its light can reach the star at all | `follow_up/neighbour_all.py` | `follow_up/NEIGHBOUR_ALL_RULE.md`, results in `NEIGHBOUR_ALL_CHECK.md` |
| Does the star move to and fro in the rhythm of its dimming? That can mean that something orbits it | `follow_up/build_rv.py`, then `build_rv_oval.py` for oval orbits and for stars not examined one by one | `follow_up/RV_RULE.md` and addition 1 |
| Was the rhythm of the report only just missed? | `follow_up/recheck_fixed.py` | `follow_up/TABLE_RULES_ADDITION_5.md` |
| Which level does the star have now? | `table/build_levels.py` with the result of the neighbour check | `table/LEVEL_RULE_ADDITION_3.md` and 4 |
| Which forecasts have to go or need a wider window? | `table/make_release_table.py`, with the answers of an AI model to `texts/timing_prompt.txt` | `table/TABLE_RULES_ADDITION_4.md` |
| Who reported the rhythm of a star first, version 1.0 or another team? | `table/first_reports.py`, then `table/make_release_table.py` | explained at the top of the program |
| Is there a public spectrum of the star? Is it a star at all? | `follow_up/match_spectra.py`, then `table/make_release_table.py` | none, it only makes a list. The table names the spectra and what the catalogue says about them, we have not analysed them. If a spectrum says quasar, the values that hold only for a star are taken out |
| Did the star get darker or brighter in earlier decades too? We tried ten stars, with the sky survey ASAS-3 (2000 to 2009) and the photographic plates of Harvard (DASCH, 1889 to 1989) | `follow_up/old_archives.py` | `follow_up/OLD_ARCHIVES_RULE.md` and additions 1 and 2 |

`old_archives.py` asks one question at a time and waits before each, 3 seconds at ASAS-3 and 100 at DASCH, because DASCH often refused when we were faster and sometimes even then. If you use the data, please cite Pojmanski 1997 or a later ASAS paper for ASAS-3, and for DASCH Grindlay et al. 2012 with its [thanks to the funders](https://dasch.cfa.harvard.edu/citing/). It tells the archive where the star stands. It knows only the ten stars of the rule. The Catalina survey gave us no light curves, so it is not in the program. At star 15448 we stopped loading early, because none of its measurements on the plates was clean.

`make_release_table.py` is the last step. It puts everything together to `stars.csv`. If the stored measurements of a star cannot be used, write its number into a text file and give it with `--no-series`. The guide then tells the reader to fetch new data first.

**Do not start these by accident, they load very much.** `fetch_rv.py` reads whole public Gaia files, about 320 GB. `neighbour_all.py esa` loaded 95 GB for our 2,649 stars. `match_spectra.py` loads two whole catalogues. `run_all.py` and the tests start none of them. They do not ask the old archives either.

## What you cannot repeat

The star cards of all 18,585 stars and the reports of the 2,649 examined stars are part of the data of the release. With them you can do more than with this folder alone:

- look at every star, give it to an AI model again, or compare our reports with the measurements,
- recalculate every period, `recheck/` needs only the card and the claim of the report,
- calculate new forecasts with the time of the Gaia event in `stars.csv`.

The cards themselves you cannot build again from this folder. They were made with newer library versions, with the marks of our detector and with facts from several catalogues. `fetch/` loads the measurements as they are today, without some of these facts. In the cards a series with broken numbers was taken out. And these you cannot repeat:

- **The large table of the release.** It needs files that are not public: our copies of the catalogues, the Gaia tables around each star, the ranking of 22 December 2026 and the notes on works of other teams. INPUT.md describes each file.
- **The guide of the release.** It needs the same ranking and the same lists.
- **The correction of version 1.0.** It needs table 16 of version 1.0, our program check of 22 December and the same lists. `correction/INPUT_SHA256.txt` holds the checksums of the four files we used.
- **The ranking and the full neighbour check of 19 stars.** Their programs are not here. Their results come in as files.
- **The released table `stars.csv`.** The program is here, but not all of its input: the forms, the answers of the AI models and our tables from Gaia are missing. On 23 December 2026 we ran the follow-up checks, the levels and this last step of this folder on our files. The result was the same as our table of that day, byte for byte. The 33 columns marked "Only in the release table" come from this last step.
- **Everything an AI model wrote.** Asked again, a model writes other reports, forms, sentences, marks and cards. Only the checks give the same result every time.

## Your own star

`fetch/get_star.py` loads the public measurements of one star and writes the three files that [INPUT.md](INPUT.md) describes. Give it a star number of the release, or the Gaia DR4 number of any star and a name of your own:

```
python fetch/get_star.py my_raw --star 123 --table stars.csv
python fetch/get_star.py my_raw --id GAIA_DR4_NUMBER --name my-star
python -m starfile.build my_raw my_stars
```

Then go on with step 3 above, with `my_stars` in the place of `cards`. For step 5 give `my_raw` in the place of `stars.csv`.

| Source | What is loaded | How |
| --- | --- | --- |
| Gaia DR4 | all visits, brightness, distance, temperature, period in the list of eclipsing stars | query to the ESA archive, and a part of the public file for that piece of sky, about 100 to 200 MB |
| ASAS-SN Sky Patrol V3 | V and g | one question with the older Gaia DR3 number, which Gaia itself names |
| ZTF, data release 24 | three colours, only the northern sky | a part of the public file at IRSA, up to about 60 MB |
| TESS | up to 8 sectors, light curves of SPOC, TESS-SPOC or QLP | search and files at MAST |
| NEOWISE, only with `--infrared` | infrared pictures | public files at IRSA, up to about 250 MB. `python fetch/add_infrared.py my_raw/my-star my_stars/my-star` then adds them to the star file |

You need no account and no key. The program asks one question at a time and waits between them. It tells the archives which star you look at, because it has to ask for it. If one source does not answer, it says so and goes on, then try again later. Please cite the sources, see [SOURCES_AND_LICENCE.md](SOURCES_AND_LICENCE.md).

What this does not do: it marks strong deviations by a simple rule, not with our detector. Look at the column `marked` in `gaia.csv` and change it if you know better. It loads no list of known variable stars except the one of Gaia, no scan direction, no marks for blended images and no position shifts. The ZTF values are those that the archive has corrected to the Sun, which can be 4 seconds off. ESA also offers single light curves without a file, but on 23 December 2026 that service did not answer us, so we use the files. We tried the program with one real star that is not in our list, the eclipsing pair UX Ursae Majoris. It took four minutes, most of it for the infrared data. Gaia, ASAS-SN, ZTF and TESS all show its known eclipse every 0.19667 days at the same moment, so the times fit together. The southern sky and a star without any TESS data we have not tried for real. All other tests use invented answers.

`fetch/get_star.py` is new, made from the programs that loaded our data. The star files of the release were not made with it.

## What is where

| Place | Content |
| --- | --- |
| `make_test_stars.py`, `make_test_lists.py`, `make_test_follow_up.py`, `run_all.py` | The invented stars, their invented catalogue entries, velocities, neighbours and spectra, and the one command for everything |
| `starfile/` | Builds the star file: `kopf.txt` (overview), `werte.txt` (every measurement), `lesen.py` (prints pages) |
| `fetch/` | `get_star.py` loads the public measurements of one star. `add_infrared.py` adds the infrared values to a star file. `invented_answers.py` tries the program without the internet |
| `ask/` | The task for the AI model, and the program that prepares it |
| `reading/` | The form for the facts of a report, and its check |
| `recheck/` | Recalculation, and forecast of the next dimming |
| `table/` | `small_table.py` joins the results of a few stars and needs no catalogue. The large table with its rules, columns, check, input collector, new or known, levels, and the last step to the released table |
| `guide/` | The guide for stars not examined one by one, its rule and its check |
| `correction/` | The correction of version 1.0, its rule and its check |
| `follow_up/` | The checks of 23 December 2026 with their rules: neighbours, velocities, second look at the rhythm, public spectra, old archives |
| `texts/` | Questions and checks for the plain sentences and the find cards, and the question about the timing |
| `earlier_reports/` | New in version 2.1: who reported a star before us, and what that changes |
| `finds/` | New in version 2.1: the rules for the finds and the program for the last choice |
| `detector_1_0/` | The detector of version 1.0 with its own README |
| `example/`, `tests/` | Example reports, example texts, expected results, tests |
| `tools/scan.py` | Looks for private things before a publication. Use it on a fresh copy, because the results in `work` hold paths of your computer |

## Honest limits

- **Made with AI.** AI models wrote the star reports and most of these programs. No astronomer has checked them. The stars of the release are candidates, not discoveries.
- **A report cannot be repeated word for word.** The same model writes another text the next time and can come to another result. The star files, the check, the recalculation and the table give the same result every time.
- **The task was German.** For the release the models got the main task and the explanation at the top of the star file in German. Here you find an English translation that an AI model made. The sentences about our own computer are taken out. There the models had Python with NumPy, SciPy, pandas, Astropy, Matplotlib, scikit-learn, statsmodels, SymPy, emcee, lmfit, h5py, batman, celerite2 and dynesty. Results with the text here can differ.
- **The recalculation confirms a repeated dimming, not its cause.** Spots pass as well as an eclipse.
- **A movement in the rhythm is no proof.** Spots and pulsation can move the lines too. Gaia mixes the lines of two similar stars, and that can fake or hide a movement.
- **Two sets of lines.** The rule asks for valid visits. Our program counts every visit in that Gaia table and does not read the two flags there. In the release this changes no result. Only for two stars that were not examined one by one the number of visits in the text is one too high.
- **Long dimmings and TESS.** Slow changes were taken out of the TESS data. A dimming that lasts several days is then missing there, and because TESS has very many points it can outvote another telescope that does see it. TEST-3 shows this: Gaia sees the wave clearly, and still the result is only `seen in one survey`. The second recalculation without TESS confirms it. The large table shows both results side by side.
- **The same files as before?** We compared 300 real stars. With the same library versions on the same computer this cleaned version and the original program gave exactly the same measurements and calculated values, 300 of 300. The files of the release were made with newer versions (NumPy 2.5.5, SciPy 1.18.1, Astropy 8.0.3) on another computer. Against them the measurements agree in 300 of 300 up to the last digit that a computer stores. In 184 of 300 all other numbers agree to one part in a million. In 116 at least one search result differs. In four stars that we looked at closely, 5 of 9 such differences were between periods that fit equally well. The code was the same, so versions or computer are the likely reason, but we have not proven it.
- **Left out:** the translation of catalogue entries, the program that made the extra file with infrared data for the release, a guard for three stars with broken TESS data, our own queue for many stars, and the program that sent many questions to an AI model at once.

## Version 1.0

Version 1.0.0 stays available under its own tag and is not changed. Its detector chose the stars, so it belongs to version 2.0 too. A copy stands in [detector_1_0](detector_1_0/README.md). Only the download address of the trained model was corrected there. The other programs here do not need it.

## Licence

See [SOURCES_AND_LICENCE.md](SOURCES_AND_LICENCE.md). The programs stand under the Apache License 2.0, the results of release 2.0 under CC BY-NC 4.0.
