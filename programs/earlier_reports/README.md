# Earlier reports by others, new in version 2.1

After release 2.0 we looked for everybody who had named one of our stars before us, and gave them the credit. This folder shows how their reports changed the table.

| Program | What it does |
| --- | --- |
| `first_reports.py` | Takes `earlier_reports.csv` and `stars.csv` of the release and works out who was first, whether the rhythm fits, and whether it is an independent confirmation. With `--check` it compares the result with the columns of `stars.csv` |
| `new_letters.py` | Gives the letters and levels again, with the two unchanged rules of release 2.0 and the reports as new input |
| `apa7.py` | Writes a source in APA 7 style from the public entry of a work |
| `make_test_reports.py` | Invents reports for the five invented stars |

The rule is [REPORT_RULE.md](REPORT_RULE.md). Try it with the files of the release:

```
python earlier_reports/first_reports.py --check earlier_reports.csv stars.csv
```

## What is not here

- **The search itself.** Programs of ours opened the public works and looked for the numbers and positions of our stars. They hold parts of our own store, so they are not here. `METHOD.md` describes the search, and `works_compared.csv` of the release names every work, so you can open each one yourself.
- **The reading.** What a team says about its star was read from its own words, by AI models and programs. No person has read all works.
- **The last step to the released table.** `new_letters.py` needs our forms and lists, which are not public in full. Everything `first_reports.py` needs is public.
- **Third bodies.** Some works name a third body at a star without reporting its dimming. They do not stand in `earlier_reports.csv`. In the released table they led to the letter D at 20 stars, which `new_letters.py` alone does not give. All other letters and levels came out the same when we tried it on our files.
