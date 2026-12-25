"""One command for everything: invents five stars, builds their star files, recalculates, makes the tables, the guide, the
correction and the levels, checks the texts, does the follow-up checks, makes the released table, compares.

python run_all.py [WORK_FOLDER]          WORK_FOLDER must not exist yet, default is work
Nothing leaves this computer. No AI model is asked: the reports in example/reports and the texts in example/texts are
made up, see the README. At the end every star file and every cell of the result files is compared with example/expected.
The last line starts with RUN OK only if every step and every check went through.
"""
import csv, hashlib, json, os, subprocess, sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
AFTER = "2027-01-01"      # the forecast starts here, fixed, so that the result does not depend on today
COMPARED = "2026-12-22"   # state of the lists, here only an invented date
N = 5
RESULTS = ("stars_v2.csv", "levels.csv", "guide.csv", "correction.csv", "velocities.csv", "levels_2.csv", "stars.csv", "earlier.csv", "letters_2_1.csv")      # beside the small table
STEPS = 34

def run(title, *command):
    print(f"\n{title}", flush=True)
    env = {**os.environ, "OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "1", "PYTHONDONTWRITEBYTECODE": "1", "PYTHONUTF8": "1",
           "NPY_DISABLE_CPU_FEATURES": "AVX512F AVX512CD AVX512_KNL AVX512_KNM AVX512_SKX AVX512_CLX AVX512_CNL AVX512_ICL AVX512_SPR"}      # else the last digit depends on the processor
    if subprocess.run([sys.executable, *map(str, command)], cwd=HERE, env=env).returncode:
        raise SystemExit(f"Stopped: {title}")

def table(path, delimiter=","):
    with open(path, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh, delimiter=delimiter))

def star_files(folder):
    """Counts, and a checksum over all measurements, for each star file."""
    for d in sorted(folder.iterdir()):
        pages = [json.loads(x) for x in (d / "werte.txt").open(encoding="ascii")]
        visits = next(json.loads(x)["gaia"]["visits"] for x in (d / "kopf.txt").open(encoding="utf-8") if x.startswith('{"gaia"'))
        yield dict(star=d.name, visits=len(visits), marked=sum(x[4] for x in visits), pages=len(pages), measurements=sum(len(p["rows"]) for p in pages),
                   sha256_werte=hashlib.sha256((d / "werte.txt").read_bytes()).hexdigest())

def differences(name, found, expected):
    if [r["star"] for r in found] != [r["star"] for r in expected]:
        return [f"{name}: other stars than expected"]
    return [f"{name} {a['star']} {k}: found {a.get(k)!r}, expected {b[k]!r}" for a, b in zip(found, expected) for k in b if str(a.get(k)) != b[k]]

def short(rows):
    """The few columns that also stand in the README."""
    out = ["star    report says   period in report  recalculation       period found  depth percent  next dimming"]
    for r in rows:
        out.append(f"{r['star']:<8}{r['report_kind']:<14}{r['report_period_d'] or '-':<18}{r['recalc_result']:<20}{r['recalc_period_d'] or '-':<14}"
                   f"{r['recalc_depth_percent'] or '-':<15}{r['next_dimming_utc'] or '-'}")
    return "\n".join(out)

def main():
    work = Path(sys.argv[1] if len(sys.argv) > 1 else "work").resolve()
    if work.exists():
        raise SystemExit(f"{work} exists already. Give another name or delete it yourself.")
    raw, stars, forms = work / "raw", work / "stars", work / "forms"
    run("1. Invent five stars", "make_test_stars.py", raw)
    run("2. Build their star files", "-m", "starfile.build", raw, stars)
    run("3. Prepare the question to an AI model for TEST-1", "ask/ask_model.py", "star", stars / "TEST-1", work / "ask_TEST-1")
    forms.mkdir()
    for a in sorted((HERE / "example/answers").glob("*.json")):
        run(f"4. Check the form of {a.stem} against its report", "reading/check_form.py", f"example/reports/{a.stem}.md", a, forms / a.name)
    run("5. List what the reports claim", "recheck/make_lists.py", "claims", forms, work / "claims.csv")
    run("6. Collect the measurements", "recheck/export_points.py", work / "points.csv", *sorted(stars.iterdir()))
    run("7. Recalculate every claimed period", "recheck/recheck_dimming.py", work / "points.csv", work / "claims.csv", work / "recheck.csv")
    run("8. Prepare the forecast", "recheck/make_lists.py", "forecast", forms, stars, raw, work / "recheck.csv", work / "forecast_input.csv")
    run("9. Forecast the next dimming", "recheck/next_dimming.py", work / "forecast_input.csv", work / "forecast.csv", "--after", AFTER, "--count", "1")
    run("10. Join everything to one table", "table/small_table.py", stars, forms, work / "recheck.csv", work / "forecast.csv", work / "table.csv")
    lists, big = work / "lists", work / "big"
    facts, texts = big / "in", HERE / "example/texts"
    run("11. Invent catalogue entries", "make_test_lists.py", lists)
    run("12. Take out TESS for dimmings longer than one day", "recheck/make_lists.py", "without_tess", work / "claims.csv", work / "points.csv", work / "claims_no_tess.csv", work / "points_no_tess.csv")
    run("13. Recalculate these a second time", "recheck/recheck_dimming.py", work / "points_no_tess.csv", work / "claims_no_tess.csv", work / "recheck_no_tess.csv")
    run("14. Collect the input of the large table", "table/make_inputs.py", lists, raw, stars, "example/reports", forms, big, "--recheck", work / "claims.csv", work / "recheck.csv",
        "--recheck-no-tess", work / "claims_no_tess.csv", work / "recheck_no_tess.csv")
    (big / "nobody").mkdir()      # an empty folder of reports: the guide is made as if nobody had examined the five stars
    run("15. Build the guide", "guide/build_guide.py", "--in", facts, "--count", N, "--reports", big / "nobody", "--rule", "guide/GUIDE_RULE.md", "--out", work / "guide.csv")
    run("16. Check the guide", "guide/check_guide.py", "--in", facts, "--count", N, "--reports", big / "nobody", "--guide", work / "guide.csv")
    run("17. Build the correction", "correction/build_correction.py", facts, big / "forms", big / "reports", work / "correction", "--sums", facts / "SHA256SUMS")
    run("18. Check the correction", "correction/check_correction.py", work / "correction/correction.csv", facts, big / "forms", big / "reports", "--count", N)
    (work / "correction.csv").write_bytes((work / "correction/correction.csv").read_bytes())
    run("19. Build the guide for the large table, all five stars have a report", "guide/build_guide.py", "--in", facts, "--count", N, "--reports", big / "reports", "--rule", "guide/GUIDE_RULE.md", "--out", big / "guide.csv")
    same = ("--count", N, "--forms", big / "forms", "--recheck", big / "recheck", "--recheck-no-tess", big / "recheck_no_tess", "--reports", big / "reports",
            "--guide", big / "guide.csv", "--correction", work / "correction.csv")
    run("20. Build the large table", "table/build_table.py", "build", big, *same, "--after", AFTER, "--compared", COMPARED)
    run("21. Check the large table", "table/check_table.py", big, *same, "--stars", big / "stars", "--known", facts / "stars46337_v2.csv", "--seed", 1)
    (work / "stars_v2.csv").write_bytes((big / "stars_v2.csv").read_bytes())
    run("22. Give the levels", "table/build_levels.py", work / "stars_v2.csv", big / "forms", work / "levels.csv")
    for name in ("plain", "contradict", "marks"):
        run(f"23. Prepare the question of {name}_prompt.txt", "texts/make_prompt.py", f"texts/{name}_prompt.txt", big / "forms", work / "stars_v2.csv", work / f"ask_{name}.txt",
            *(("--reports", big / "reports") if name == "contradict" else ()))
    run("24. Check the plain sentences", "texts/check_plain.py", texts / "plain.jsonl", big / "forms")
    run("25. Check the find card", "texts/check_finds.py", texts / "finds", big / "reports", texts / "contradict.jsonl")
    after = work / "follow_up"
    run("26. Invent velocities, the result of the neighbour check and public spectra", "make_test_follow_up.py", after)
    run("27. Compare the velocities with the dimmings", "follow_up/build_rv.py", after, work / "stars_v2.csv", after / "velocities_first.csv")
    run("28. Try oval orbits", "follow_up/build_rv_oval.py", after, work / "stars_v2.csv", after / "velocities_first.csv", work / "velocities.csv")
    run("29. Second look at rhythms that were almost the same", "follow_up/recheck_fixed.py", work / "stars_v2.csv", big / "recheck", work / "points.csv", after / "clock.csv")
    run("30. Give the levels again, now with the neighbour check", "table/build_levels.py", work / "stars_v2.csv", big / "forms", work / "levels_2.csv", after / "neighbours_all.csv")
    run("31. Make the released table", "table/make_release_table.py", work / "stars_v2.csv", work / "correction.csv", work / "release", "--plain", texts / "plain.jsonl", "--timing", texts / "timing.jsonl",
        "--levels-before", work / "levels.csv", "--levels", work / "levels_2.csv", "--neighbours", after / "neighbours_all.csv", "--clock", after / "clock.csv", "--velocities", work / "velocities.csv",
        "--spectra", after / "spectra.csv")
    (work / "stars.csv").write_bytes((work / "release/stars.csv").read_bytes())
    run("32. Invent earlier reports of others", "earlier_reports/make_test_reports.py", work / "earlier_reports.csv")
    run("33. Who was first?", "earlier_reports/first_reports.py", work / "earlier_reports.csv", work / "stars.csv", work / "earlier.csv")
    run("34. Give letters and levels again with these reports", "earlier_reports/new_letters.py", work / "stars.csv", work / "earlier_reports.csv", big / "work", big / "forms", after / "neighbours_all.csv", work / "letters_2_1.csv")
    files = [{k: str(v) for k, v in r.items()} for r in star_files(stars)]
    rows = table(work / "table.csv")
    print("\n" + short(rows))
    if os.environ.get("WRITE_EXPECTED") == "1":      # only for us, when a program was changed on purpose
        with open(HERE / "example/expected/star_files.csv", "w", encoding="utf-8", newline="") as fh:
            w = csv.DictWriter(fh, files[0], lineterminator="\n")
            w.writeheader()
            w.writerows(files)
        for name in ("table.csv", *RESULTS):
            (HERE / "example/expected" / name).write_bytes((work / name).read_bytes())
        print("\nNew expected results were written. Nothing was compared.")
        return
    bad = differences("star_files.csv", files, table(HERE / "example/expected/star_files.csv"))
    for name in ("table.csv", *RESULTS):
        bad += differences(name, table(work / name), table(HERE / "example/expected" / name))
    print()
    if bad:
        print("\n".join(bad))
        raise SystemExit(f"NOT THE SAME: {len(bad)} values differ from example/expected. Other library versions can change last digits.")
    print(f"ALL THE SAME: {len(files)} star files and {len(rows)} table rows are identical to example/expected.")
    print(f"RUN OK: {STEPS} steps went through, and {', '.join(RESULTS[:-1])} and {RESULTS[-1]} are identical too.")

if __name__ == "__main__":
    main()
