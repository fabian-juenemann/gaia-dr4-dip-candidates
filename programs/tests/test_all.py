"""Tests with made-up data only.   python tests/test_all.py

Compares the star files with the invented input, checks that wrong input is refused, and runs the self-tests of the programs.
"""
import csv, json, math, os, shutil, statistics, subprocess, sys, tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
os.environ.update(OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1", PYTHONDONTWRITEBYTECODE="1", PYTHONUTF8="1")
sys.dont_write_bytecode = True
import run_all      # noqa: E402
from starfile import build, write      # noqa: E402

def program(*command, cwd=HERE):
    return subprocess.run([sys.executable, *map(str, command)], cwd=cwd, capture_output=True, text=True, encoding="utf-8")

def head(folder):
    out = {}
    for line in (folder / "kopf.txt").open(encoding="utf-8"):
        if line.startswith("{"):
            out.update(json.loads(line))
    return out

def table(path):
    with open(path, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh, delimiter=";"))

def refused(action, text):
    try:
        action()
    except Exception as x:
        assert text in str(x), f"other message: {x}"
    else:
        raise AssertionError(f"not refused: {text}")

def test_values_come_from_the_input(work):
    """Every Gaia value in werte.txt, calculated again from gaia.csv in the simplest way."""
    for star in ("TEST-1", "TEST-4"):
        rows, h = table(work / "raw" / star / "gaia.csv"), head(work / "stars" / star)
        zero = float(rows[h["zero"]["row"]]["time"])
        pages = [json.loads(x) for x in (work / "stars" / star / "werte.txt").open()]
        got = [r for p in pages if p["ref"] == "base.1" for r in p["rows"]]
        search = next(t for t in h["tracks"] if t["ref"] == "base.1")["train"]
        middle = statistics.median(float(r["g_flux"]) for r in rows[:search])
        assert len(got) == len(rows)
        for i, t, y, e in got:
            assert abs(t - (float(rows[i]["time"]) - zero)) < 1e-8
            assert abs(y - (float(rows[i]["g_flux"]) / middle - 1)) < 1e-9
        assert sum(len(p["rows"]) for p in pages if p["ref"] != "base.1") == sum(t["n_all"] for t in h["tracks"] if t.get("n_all") and t["ref"] != "base.1")

def test_marks_and_periods(work):
    h = {n: head(work / "stars" / n) for n in (f"TEST-{i}" for i in range(1, 6))}
    marked = {n: [v for v in x["gaia"]["visits"] if v[4]] for n, x in h.items()}
    assert len(marked["TEST-4"]) == 1 and marked["TEST-4"][0][6] is True and marked["TEST-4"][0][7] == 2      # a rejected detector reading
    assert abs(marked["TEST-4"][0][10][0]) < 0.03 and abs(marked["TEST-4"][0][11][0]) < 0.03                 # BP and RP did not dim
    assert len(marked["TEST-5"]) == 1 and abs(marked["TEST-5"][0][2]) < 0.01
    search = lambda n, ref: next(s for s in h[n]["search"] if s["ref"] == ref)
    assert abs(search("TEST-3", "base.1")["wave"]["period_d"] - 11.42) < 0.01
    assert abs(2 * search("TEST-1", "asassn.2")["dip"]["period_d"] - 4.1837) < 0.001                         # two eclipses in one orbit

def test_deterministic(work):
    build.build(work / "raw/TEST-4", work / "again")
    for name in ("kopf.txt", "werte.txt"):
        assert (work / "again" / name).read_bytes() == (work / "stars/TEST-4" / name).read_bytes()

def test_page_printer(work):
    r = program("-B", "lesen.py", 0, 0, cwd=work / "stars/TEST-4")
    assert r.returncode == 0 and "base.1" in r.stdout, r.stderr
    assert program("-B", "lesen.py", 5000, 5000, cwd=work / "stars/TEST-4").returncode != 0

def test_wrong_input_is_refused(work):
    def changed(edit):
        bad = work / "bad"
        shutil.rmtree(bad, ignore_errors=True)
        shutil.copytree(work / "raw/TEST-4", bad)
        edit(bad)
        return lambda: build.build(bad, work / "never")
    def gaia(old, new):
        return changed(lambda d: (d / "gaia.csv").write_text((d / "gaia.csv").read_text().replace(old, new, 1)))
    def facts(**new):
        return changed(lambda d: (d / "facts.json").write_text(json.dumps(json.loads((d / "facts.json").read_text()) | new)))
    refused(gaia("g_flux_error", "something"), "missing columns")
    refused(gaia(";1;dip;", ";0;dip;"), "only at marked visits")
    refused(gaia(";1;dip;", ";yes;dip;"), "only 0, 1 or empty")
    refused(facts(series=[]), "does not describe")
    refused(changed(lambda d: (d / "facts.json").write_text("{}")), "missing")
    refused(lambda: write.guard(b"1234567890" + b"123456"), "")
    assert not (work / "never").exists()

def test_prompt(work):
    """The model gets the star file and the task, never the truth or the raw input."""
    run = work / "run"
    r = program("ask/ask_model.py", "star", work / "stars/TEST-2", run)
    assert r.returncode == 0 and "Nothing was sent" in r.stdout, r.stderr
    assert sorted(p.name for p in run.rglob("*")) == ["input", "kopf.txt", "lesen.py", "prompt.txt", "werte.txt", "work"]
    text = (run / "prompt.txt").read_text(encoding="utf-8")
    assert "infrared" not in text and "What happened at this star?" in text and "dust dip" not in text
    assert program("ask/ask_model.py", "star", work / "stars/TEST-2", run).returncode != 0      # never overwrites
    echo = work / "echo.py"
    echo.write_text("import sys; print(len(sys.stdin.buffer.read()))")
    r = program("ask/ask_model.py", "star", work / "stars/TEST-2", work / "run2", "--command", f'"{sys.executable}" "{echo}"')
    assert r.returncode == 0 and int((work / "run2/report.md").read_text()) == len(text.encode()), r.stderr
    r = program("ask/ask_model.py", "read", "example/reports/TEST-1.md", work / "read1")
    assert r.returncode == 0 and "STAR TEST-1\nREPORT" in (work / "read1/prompt.txt").read_text(encoding="utf-8"), r.stderr

def test_form_with_an_invented_number(work):
    form = json.loads((HERE / "example/answers/TEST-1.json").read_text(encoding="utf-8"))
    form["numbers"][0]["value"] = "4.2837"
    (work / "wrong.json").write_text(json.dumps(form))
    program("reading/check_form.py", "example/reports/TEST-1.md", work / "wrong.json", work / "wrong_out.json")
    out = json.loads((work / "wrong_out.json").read_text())
    assert "period" not in out["values"] and any("period" in e for e in out["errors"]) and "t0" in out["values"]

def test_who_gets_a_forecast(work):
    (work / "f1").mkdir()
    program("reading/check_form.py", "example/reports/TEST-1.md", "example/answers/TEST-1.json", work / "f1/TEST-1.json")
    form = json.loads((work / "f1/TEST-1.json").read_text())
    for verdict, agrees, kind, word in (("confirmed", "yes", "eclipsing", "periodic"), ("seen in one survey", "yes", "dust", "periodic"),
                                        ("confirmed", "no", "eclipsing", "single"), ("undecided", "yes", "eclipsing", "single"), ("confirmed", "yes", "spots", "single")):
        form["fields"]["kind"] = kind
        (work / "f1/TEST-1.json").write_text(json.dumps(form))
        (work / "r.csv").write_text(f"star;verdict;agrees\nTEST-1;{verdict};{agrees}\n")
        r = program("recheck/make_lists.py", "forecast", work / "f1", work / "stars", work / "raw", work / "r.csv", work / "in.csv")
        assert r.returncode == 0, r.stderr
        row = table(work / "in.csv")[0]
        truth = table(work / "raw/truth.csv")[0]
        turns = (float(row["t0_bjd_tdb"]) - 2400000.5 - float(truth["centre"])) / float(truth["period"])
        assert row["evidence"] == word and abs(turns - round(turns)) < 1e-3

def test_readme_shows_the_expected_numbers(work):
    rows = run_all.table(HERE / "example/expected/table.csv")
    assert run_all.short(rows) in (HERE / "README.md").read_text(encoding="utf-8")

def test_texts_with_a_fault(work):
    """An invented number, a missing word of doubt and a wrong quote are found, the good examples pass."""
    texts, forms, reports = HERE / "example/texts", work / "f2", work / "r2"
    forms.mkdir(), reports.mkdir()
    program("reading/check_form.py", "example/reports/TEST-1.md", "example/answers/TEST-1.json", forms / "00001.json")
    shutil.copyfile(HERE / "example/reports/TEST-1.md", reports / "00001.md")
    good = (texts / "plain.jsonl").read_text(encoding="utf-8").splitlines()[0]
    for old, new, fault in (("", "", ""), ("24 percent", "37 percent", "plain number 37"), ("Very likely two", "Two", "plain no doubt word")):
        (work / "plain.jsonl").write_text(good.replace(old, new) + "\n", encoding="utf-8")
        r = program("texts/check_plain.py", work / "plain.jsonl", forms)
        assert (r.returncode != 0) == bool(fault) and fault in r.stdout, r.stdout + r.stderr
    (work / "cards").mkdir()
    card = json.loads((texts / "finds/00001.json").read_text(encoding="utf-8"))
    for quote, fault in ((card["numbers"][0]["quote"], ""), ("The dimming repeats every 4.18 d.", "quote not in report")):
        card["numbers"][0]["quote"] = quote
        (work / "cards/00001.json").write_text(json.dumps(card), encoding="utf-8")
        r = program("texts/check_finds.py", work / "cards", reports, texts / "contradict.jsonl")
        assert (r.returncode != 0) == bool(fault) and fault in r.stdout, r.stdout + r.stderr
    card = json.loads((texts / "finds/00001.json").read_text(encoding="utf-8"))
    del card["follow_up"][0]["source"]
    (work / "cards/00001.json").write_text(json.dumps(card), encoding="utf-8")
    assert "follow_up needs" in program("texts/check_finds.py", work / "cards", reports, texts / "contradict.jsonl").stdout

def commas(path):
    with open(path, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))

def write_commas(path, rows):
    with open(path, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, rows[0], lineterminator="\n")
        w.writeheader()
        w.writerows(rows)

def test_velocities_find_what_was_put_in(work):
    """Size and shape of the invented orbits come back. A star without a report is tried with the period of a list."""
    rv, stars = work / "rv", commas(HERE / "example/expected/stars_v2.csv")
    assert program("make_test_follow_up.py", rv).returncode == 0
    truth = {r["star"]: r for r in commas(rv / "truth_velocities.csv")}
    def result(name, rows):
        write_commas(work / f"{name}.csv", rows)
        for command in (("follow_up/build_rv.py", rv, work / f"{name}.csv", work / f"{name}_1.csv"), ("follow_up/build_rv_oval.py", rv, work / f"{name}.csv", work / f"{name}_1.csv", work / f"{name}_2.csv")):
            r = program(*command)
            assert r.returncode == 0, r.stderr
        return {r["star"]: r for r in commas(work / f"{name}_1.csv")}, {r["star"]: r for r in commas(work / f"{name}_2.csv")}
    round_only, both = result("rv_all", stars)
    assert [both[n]["rv_result"] for n in "12345"] == ["moves in the rhythm of the dimming", "too few measurements", "moves in the rhythm of the dimming, oval orbit", "no change seen", "two sets of lines"]
    assert not round_only["3"]["rv_result"].startswith("moves in the rhythm of the dimming")      # a round orbit alone does not explain it
    for n in "13":
        assert abs(float(both[n]["rv_half_amplitude_km_s"]) - float(truth[n]["half_amplitude_km_s"])) < 4 * float(both[n]["rv_half_amplitude_error_km_s"]) and float(both[n]["rv_period_used_d"]) == float(truth[n]["period_d"])
    assert abs(float(both["3"]["rv_reason"].split("shape ")[1]) - float(truth["3"]["shape"])) < 0.15
    assert both["2"]["rv_visits_used"] == "6" and both["2"]["rv_visits_all"] == "8"      # the invalid visit and the outlier are not used
    nobody = result("rv_open", [{**r, "examined": "no"} if r["star"] == "1" else r for r in stars])[1]
    assert nobody["1"]["rv_result"] == "moves in the rhythm of a listed period"

def test_second_look(work):
    """TEST-5 is quiet. With an almost equal period it is looked at again, and the second look does not support the claim either."""
    folder = work / "claims/00005"
    folder.mkdir(parents=True)
    stars = commas(HERE / "example/expected/stars_v2.csv")
    (folder / "claims.csv").write_text("star;period_d;period_err;t0;duration_d\nTEST-5;6.3;0.01;0;0.3\n")
    assert program("recheck/export_points.py", work / "points.csv", work / "stars/TEST-5").returncode == 0
    for agrees, period, want in (("no", "6.304004", ["still undecided"]), ("no", "6.32", []), ("yes", "6.304004", [])):
        write_commas(work / "close.csv", [{**r, "recalc_period_agrees": agrees, "recalc_period_d": period} if r["star"] == "5" else r for r in stars])
        r = program("follow_up/recheck_fixed.py", work / "close.csv", work / "claims", work / "points.csv", work / "second.csv")
        assert r.returncode == 0 and [x["follow_up_clock"] for x in commas(work / "second.csv")] == want, r.stdout + r.stderr

def test_released_table(work):
    """The columns stand as documented, the list of unusable series works, a star with a report on it and a private path are refused."""
    expected, texts, near = HERE / "example/expected", HERE / "example/texts", work / "near"
    assert program("make_test_follow_up.py", near).returncode == 0
    (work / "clock.csv").write_text("star,follow_up_clock,clock_period_d,chance\n")
    def release(name, rows, levels, *more):
        write_commas(work / f"{name}.csv", rows), write_commas(work / f"{name}_levels.csv", levels)
        return program("table/make_release_table.py", work / f"{name}.csv", expected / "correction.csv", work / name, "--plain", texts / "plain.jsonl", "--timing", texts / "timing.jsonl",
                       "--levels-before", expected / "levels.csv", "--levels", work / f"{name}_levels.csv", "--neighbours", near / "neighbours_all.csv", "--clock", work / "clock.csv",
                       "--velocities", expected / "velocities.csv", "--spectra", near / "spectra.csv", *more)
    stars, levels = commas(expected / "stars_v2.csv"), commas(expected / "levels_2.csv")
    r = release("same", stars, levels)
    assert r.returncode == 0 and (work / "same/stars.csv").read_bytes() == (expected / "stars.csv").read_bytes(), r.stderr
    documented = [x.split("`")[1] for x in (HERE / "table/TABLE_COLUMNS.md").read_text(encoding="utf-8").splitlines() if x.startswith("| `")]
    assert list(commas(work / "same/stars.csv")[0]) == documented
    (work / "list.txt").write_text("4\n")
    assert "has a report" in release("examined", stars, levels, "--no-series", work / "list.txt").stderr
    r = release("open", [{**r, "examined": "no"} if r["star"] == "4" else r for r in stars], [x for x in levels if x["star"] != "4"], "--no-series", work / "list.txt")
    steps = {x["star"]: x["guide_first_step"] for x in commas(work / "open/stars.csv")}
    assert r.returncode == 0 and steps["4"].startswith("We could not use") and not any(steps[n] for n in "1235"), r.stderr
    assert "must not be published" in release("path", [{**r, "report_cause": "see /" + "var/x"} for r in stars], levels).stderr

def test_download_with_invented_answers(work):
    """fetch/get_star.py with invented archives: the values come back, everything that must stay out stays out, faults are named."""
    out, period, zero, depth = work / "loaded", 4.1837, 57301.2, 0.25
    def light(t):
        away = abs((t - zero + period / 2) % period - period / 2)
        return 1 - depth * min(1, max(0, (0.15 - away) / 0.05))
    r = program("fetch/invented_answers.py", out)
    assert r.returncode == 0 and "no answer: none" in r.stdout, r.stdout + r.stderr
    visits, points, facts = table(out / "INVENTED/gaia.csv"), table(out / "INVENTED/series.csv"), json.loads((out / "INVENTED/facts.json").read_text())
    marked = [v for v in visits if v["marked"] == "1"]
    assert marked == [v for v in visits if light(float(v["time"])) < 0.8] and len(marked) == 3 and all(v["sign"] == "dip" for v in marked)      # so the time scale is right too
    assert [v["g_flux"] for v in visits if v["phot_bit7"] == "1"] == ["3000"] and sum(v["bp_clean"] == "0" for v in visits) == 1
    assert max(abs(float(v["g_flux"]) / 5000 - light(float(v["time"]))) for v in visits if v["phot_bit7"] == "0") < 0.006
    series = {(d["survey"], d["kind"]): [(float(p["time"]), float(p["value"])) for p in points if (p["survey"], p["group"]) == (d["survey"], str(d["group"]))] for d in facts["series"]}
    assert {k: len(v) for k, v in series.items()} == {("asassn", "V"): 800, ("asassn", "g"): 1000, ("ztf", "zg"): 1198, ("ztf", "zr"): 599, ("tess", "det"): 624}
    for (survey, kind), p in series.items():
        share = [y if survey == "tess" else 10 ** (-0.4 * (y - (13 if survey == "asassn" else 14))) for _, y in p]
        away = [abs(s - light(t)) for (t, _), s in zip(p, share)]
        assert statistics.median(away) < 0.02 and sorted(away)[int(0.98 * len(away))] < 0.05, (survey, kind)
    assert abs(facts["catalogue_periods"][0]["period_d"] - period) < 1e-9 and facts["stars_within_45_arcsec"] == [dict(distance_arcsec=9.0, light_compared_with_star=0.1)]
    r = program("-m", "starfile.build", out, work / "loaded_stars")
    assert r.returncode == 0 and "40 Gaia visits" in r.stdout, r.stdout + r.stderr
    r = program("fetch/add_infrared.py", out / "INVENTED", work / "loaded_stars/INVENTED")
    text = (work / "loaded_stars/INVENTED/infrarot.txt").read_text()
    assert r.returncode == 0 and len(table(out / "INVENTED/infrared.csv")) == 77 and ";5;" not in text and "5700" not in text, r.stderr
    assert program("ask/ask_model.py", "star", work / "loaded_stars/INVENTED", work / "loaded_run").returncode == 0 and "infrared" in (work / "loaded_run/prompt.txt").read_text(encoding="utf-8")
    r = program("fetch/invented_answers.py", work / "silent", "--silent", "ztf")
    state = json.loads((work / "silent/INVENTED/facts.json").read_text())
    assert "no answer: ztf" in r.stdout and "no usable answer" in state["loaded"]["ztf"] and "ztf" not in {d["survey"] for d in state["series"]}
    r = program("fetch/invented_answers.py", work / "wrong", "--wrong-place")
    assert "more than 5 arcseconds" in r.stderr and not (work / "wrong").exists()

def test_go_on_where_we_stopped(work):
    """The steps of the README from a star card to a forecast. TEST-1 stands in for a star card, the expected table for stars.csv."""
    home, expected = work / "go_on", HERE / "example/expected"
    shutil.copytree(work / "stars/TEST-1", home / "cards/00001")
    (home / "my_forms").mkdir()
    def step(*command):
        r = program(HERE / command[0], *command[1:], cwd=home)
        assert r.returncode == 0, f"{command[0]}: {r.stdout}{r.stderr}"
    step("ask/ask_model.py", "star", "cards/00001", "my_run")
    shutil.copyfile(HERE / "example/reports/TEST-1.md", home / "my_run/00001.md")      # in the place of the answer of a model
    step("ask/ask_model.py", "read", "my_run/00001.md", "my_reading")
    shutil.copyfile(HERE / "example/answers/TEST-1.json", home / "my_reading/answer.json")
    step("reading/check_form.py", "my_run/00001.md", "my_reading/answer.json", "my_forms/00001.json")
    step("recheck/make_lists.py", "claims", "my_forms", "my_claims.csv")
    step("recheck/export_points.py", "my_points.csv", "cards/00001")
    step("recheck/recheck_dimming.py", "my_points.csv", "my_claims.csv", "my_recheck.csv")
    step("recheck/make_lists.py", "forecast", "my_forms", "cards", expected / "stars.csv", "my_recheck.csv", "my_forecast.csv")
    step("recheck/next_dimming.py", "my_forecast.csv", "my_next.csv", "--after", "2027-01-01", "--count", "1")
    want = next(r for r in commas(expected / "table.csv") if r["star"] == "TEST-1")
    assert table(home / "my_recheck.csv")[0]["verdict"] == "confirmed" and table(home / "my_next.csv")[0]["centre_utc"] == want["next_dimming_utc"]

def test_old_archives(work):
    """Invented light curves in the place of the plates. Without answers on the disk nothing is judged, a star outside the rule is refused before any question."""
    r = program("follow_up/old_archives.py", "--selftest")
    assert r.returncode == 0 and "SELFTEST OK" in r.stdout, r.stdout + r.stderr
    (work / "old").mkdir()
    r = program("follow_up/old_archives.py", "judge", work / "old", work / "old.json")
    assert r.returncode == 0 and r.stdout.count("not loaded") == 17 and json.loads((work / "old.json").read_text()) == {}, r.stderr
    r = program("follow_up/old_archives.py", "fetch", "asas", HERE / "example/expected/stars.csv", work / "old", "--star", "50")
    assert r.returncode == 1 and "not in the rule" in r.stderr and not any((work / "old").iterdir()), r.stderr

def test_selftests(work):
    for name in ("reading/check_form.py", "recheck/recheck_dimming.py", "recheck/next_dimming.py", "tools/scan.py", "table/novelty.py", "table/build_table.py",
                 "table/check_table.py", "table/build_levels.py", "guide/build_guide.py", "guide/check_guide.py", "correction/build_correction.py",
                 "correction/check_correction.py", "table/make_release_table.py", "follow_up/build_rv.py", "follow_up/build_rv_oval.py", "follow_up/recheck_fixed.py",
                 "follow_up/neighbour_all.py", "follow_up/match_spectra.py"):
        r = program(name, "--selftest")
        assert r.returncode == 0, f"{name}: {r.stdout}{r.stderr}"
        print("   ", name, r.stdout.strip().splitlines()[-1])

def test_earlier_reports(work):
    """The day decides, a list does not make a star known, and a report of others never lifts a star."""
    r = program("earlier_reports/first_reports.py", "--check", HERE / "earlier_reports/README.md", HERE / "README.md")
    assert r.returncode != 0      # not a table
    reports = work / "reports_of_others.csv"
    assert program("earlier_reports/make_test_reports.py", reports).returncode == 0
    r = program("earlier_reports/first_reports.py", reports, "example/expected/stars.csv", work / "first.csv")
    assert r.returncode == 0, r.stderr
    got = {x["star"]: x for x in run_all.table(work / "first.csv")}
    assert [got[n]["earlier_report"] for n in "12345"] == ["yes", "yes", "no", "no", "yes"]
    assert [got[n]["independent_confirmation"] for n in "125"] == ["yes", "rhythm not comparable", "yes"] and got["1"]["earlier_report_period_fits"] == "double or half"
    sys.path.insert(0, str(HERE / "earlier_reports"))
    import first_reports, new_letters
    assert first_reports.fit([10.0], "10.09") == "same" and first_reports.fit([10.0], "10.11") == "other" and first_reports.fit([], "3") == "not comparable"
    assert not first_reports.before({"day_utc": "2026-12-23 23:26"}) and first_reports.before({"day_utc": "2026-12-23 23:25"}) and first_reports.before({"day_utc": "2026-12-23"})
    base = dict(star="1", who="X", work="w", day_utc="2026-12-20", period_d="2")
    assert [new_letters.entry({**base, "kind": k, "what_they_said": s})[3:] for k, s in (("own finding", "new eclipsing pair"), ("unsure hint", "eclipse candidate"), ("own finding", "eclipsing pair 30 arcsec away"))] == [["ECL", "2", "no"], ["", "", "yes"], ["", "", "no"]]
    old, new = (run_all.table(HERE / "example/expected" / n) for n in ("levels_2.csv", "letters_2_1.csv"))
    assert all(int(b["level"]) >= int(a["level"]) for a, b in zip(old, new)) and len(new) == 5
    r = program("finds/choose_finds.py", "--selftest")
    assert r.returncode == 0 and "SELFTEST OK" in r.stdout, r.stderr

def main():
    tests = [(k, f) for k, f in globals().items() if k.startswith("test_")]
    with tempfile.TemporaryDirectory() as t:
        work = Path(t)
        for command in (("make_test_stars.py", work / "raw"), ("-m", "starfile.build", work / "raw", work / "stars")):
            r = program(*command)
            assert r.returncode == 0, r.stderr
        for name, f in tests:
            f(work)
            print("ok", name, flush=True)
    print(f"TESTS OK {len(tests)} of {len(tests)}")

if __name__ == "__main__":
    main()
