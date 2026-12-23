"""The last step: the released table stars.csv from the checked table stars_v2.csv.

python table/make_release_table.py STARS_V2.csv CORRECTION.csv OUT --plain PLAIN.jsonl --timing TIMING.jsonl --levels-before LEVELS.csv
       --levels LEVELS_2.csv --neighbours NEIGHBOURS_ALL.csv --clock FIXED.csv --velocities VELOCITIES.csv
       --spectra SPECTRA.csv [--archives OLD_ARCHIVES.json] [--no-series LIST.txt] [--new-works NEWWORKS.csv] [--first-reports FIRST.csv]
       [--second-reading SECOND_READING.json] [--day YYYY-MM-DD]
python table/make_release_table.py --selftest
1. Adds the plain sentences (columns plain and why, checked by texts/check_plain.py) behind the star number columns.
2. Adds the columns level and level_reason (LEVEL_RULE.md with its additions) behind the columns of the report.
3. Gives the stars of LIST.txt another first step in the guide. The list is optional: one star number per line, for stars whose stored
   outside series cannot be used. Without it the guide would tell the reader to fold a series that nobody should fold.
4. Adds recalc_period_difference_percent, because "another period fits better" can mean a difference of a hundredth of a percent.
5. Takes back or widens forecasts whose clock is not steady (TABLE_RULES_ADDITION_4.md). TIMING.jsonl holds the answers to texts/timing_prompt.txt.
6. Adds the follow-up checks: full neighbour check, second look at close rhythms (TABLE_RULES_ADDITION_5.md), velocities from Gaia
   (RV_RULE.md), the level before, and a column that says which checks were done on --day. The columns of the first checks stay as they were.
7. Says which stars have a public spectrum (follow_up/match_spectra.py). Nobody of us looked at these spectra.
8. Makes three texts true to the finished checks: novelty_text without "not checked yet", "brightening" in the level reason of a star that got
   brighter, and a caution where the velocities follow a period close to one year. No letter, level or number changes.
9. Says what a look into old sky archives gave (follow_up/old_archives.py judge). Without --archives this column stays empty.
10. With --new-works: a star that a work found later reports with our period no longer gets a sentence that says "no earlier entry".
    It is the same file that build_table.py reads as others/newworks_20261223.csv. With --second-reading: forecasts and plain sentences that
    a second reader corrected against the report. The DOI of each Zenodo work is written in full.
11. Refuses paths, keys, mail addresses and long dashes in any cell.
Writes stars.csv, correction.csv, plain_sentences.json (English and German) and counts.json.
"""
import argparse, collections, csv, datetime, json, re, sys, tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "recheck"), str(HERE.parent / "tools")]
import next_dimming      # noqa: E402
from scan import RULES      # noqa: E402

STEP = "We could not use the stored outside series of this star. Fetch the public data anew before folding anything."
FORBIDDEN = [re.compile(RULES[k]) for k in ("e-mail", "path", "storage", "key")] + [re.compile("[\u2012-\u2015]")]


def read(path, sep=","):
    with open(path, encoding="utf-8", newline="") as h:
        return list(csv.DictReader(h, delimiter=sep))


def write(path, rows, columns):
    for r in rows:
        for c in columns:
            if any(x.search(r[c]) for x in FORBIDDEN):
                raise SystemExit(f"REFUSED {path.name}: column {c} of star {r['star']} holds something that must not be published")
    with open(path, "w", encoding="utf-8", newline="") as h:
        w = csv.DictWriter(h, columns, lineterminator="\n")
        w.writeheader(), w.writerows(rows)


def clock(r, x):
    """Forecast of one star after TABLE_RULES_ADDITION_4.md. x is the answer about the timing or None."""
    if not r["next_dimming_utc"]:
        return
    why = "the report calls the period possible, not confirmed" if r["report_period_status"] != "confirmed" else "the report finds that the dimmings stopped or do not keep the rhythm" if x and x["clock"] == "clock fails" else ""
    if why:
        for c in r:
            if c.startswith("next_") and c != "next_dimming_after":
                r[c] = ""
        r["next_dimming_quality"], r["next_dimming_reason"] = "not predictable", why
    elif x and x["clock"] == "shifts":
        h = x["largest_shift_hours"]
        if h:
            for c, way in (("next_window_start_utc", -1), ("next_window_end_utc", 1)):
                t = datetime.datetime.strptime(r[c], "%Y-%m-%dT%H:%M:%SZ") + datetime.timedelta(hours=way * float(h))
                r[c] = t.strftime("%Y-%m-%dT%H:%M:%SZ")
            r["next_dimming_reason"] += f"; the report finds dimmings up to {float(h):.2g} hours early or late, the window is wider by this"
        else:
            r["next_dimming_quality"] = "wide"
            r["next_dimming_reason"] += "; the report finds that the dimmings come early or late without a size, the window can be too narrow"


def forecast(r, day):
    """Forecast for a star whose clock held in the second look on that day."""
    num = lambda c: float(r[c]) if r[c] else None
    p = next_dimming.predict_star(dict(star=r["star"], evidence="periodic", t0_bjd_tdb=num("report_event_bjd_tdb"), t0_err=num("report_event_error_d"), period_d=num("report_period_d"),
                                       period_err=num("report_period_error_d"), duration_d=num("report_duration_d"), depth_percent=num("report_depth_full_percent") or num("report_depth_gaia_percent")),
                                  next_dimming.utc_to_bjd(r["next_dimming_after"]), 1)[0]
    r["next_dimming_utc"], r["next_window_start_utc"], r["next_window_end_utc"] = p["centre_utc"], p["window_start_utc"], p["window_end_utc"]
    r["next_dimming_bjd_tdb"], r["next_dimming_error_d"], r["next_dimming_quality"] = p["centre_bjd"][:-1], f"{float(p['error_d']):.4g}" if p["error_d"] else "", p["quality"]
    said = [{"missing t0_err": "the report gives no error of the time", "missing period_err": "the report gives no error of the period", "2*error >= period/4": "the error has grown too large by now"}.get(x, x) for x in p["reason"].split(", ") if x]
    r["next_dimming_reason"] = "; ".join(said + [f"clock of the report, held in the second look of {day.day} {day:%B %Y}"])


def own_checks(r):
    """What our finished checks leave open for "new or known". The evidence rule of TABLE_RULES.md, section 5, with the full neighbour check."""
    recalc, near = r["recalc_result"], r["neighbour_full_check"]
    say = {"not possible": "the recalculation was not possible", "seen in one survey": "the recalculation sees it in one survey only", "undecided": "the recalculation is undecided", "not confirmed": "the recalculation does not confirm it"}
    gaps = [say[recalc]] if recalc in say else ["chance is not ruled out in the recalculation"] if float(r["recalc_chance"] or 1) > .01 else []
    if near not in ("no listed neighbour can do it", "this star"):
        gaps.append("a neighbour may be the source" if near == "a neighbour is the likely source" else "a neighbour is not ruled out")
    return gaps


def spectra(path):
    """{star: (surveys with the number of spectra, best signal to noise, automatic class of LAMOST)}. Red light: snrr of LAMOST, snr_px_ccd3 of GALAH. Values of zero or below mean missing."""
    count, best, kind = collections.defaultdict(collections.Counter), {}, collections.defaultdict(set)
    for r in read(path):
        n = r["star"]
        count[n][" ".join(r["survey"].split()[:2])] += 1
        if r.get("class"):
            kind[n].add(f"{r['class']} {r['subclass']}".removesuffix(" Non").strip() if r["class"] == "STAR" else f"{r['class']}, redshift {float(r['z']):.1f}")
        x = float(r.get("snrr") or r.get("snr_px_ccd3") or "nan")
        if x > 0:
            best[n] = max(x, best.get(n, 0))
    return {n: ("; ".join(f"{k}: {c[k]}" for k in sorted(c, reverse=True)), f"{best[n]:.1f}" if n in best else "", "; ".join(sorted(kind[n]))) for n, c in count.items()}


SPECTRA = ["public_spectra", "public_spectra_best_sn", "public_spectra_class", "not_a_star"]
STELLAR = "bp_rp_corrected temperature_k temperature_source distance_pc distance_source radius_solar luminosity_solar".split()


ARCHIVES = {"asas": "ASAS-3", "dasch": "DASCH plates"}
OLD = [("earlier event", "earlier event"), ("nothing seen", "nothing seen, although it would have been visible"), ("says nothing", "says nothing")]


def old_archives(path):
    """{star: text}. The strongest answer comes first, each with its archive and the years of its clean nights."""
    year = lambda jd: (datetime.datetime(2000, 1, 1, 12) + datetime.timedelta(days=jd - 2451545)).year
    data, out = json.loads(path.read_text(encoding="utf-8")), {}
    for n in {k.split("_")[1] for k in data}:
        found = {k: data[f"{k}_{n}"] for k in ARCHIVES if f"{k}_{n}" in data}
        out[n] = "; ".join(f"{word}: " + " and ".join(f"{ARCHIVES[k]}" + (f" {year(x['first'])} to {year(x['last'])}" if x["clean_nights"] else ", too few clean measurements") for k, x in found.items() if x["result"] == short)
                           for short, word in OLD if any(x["result"] == short for x in found.values()))
        if {x["result"] for x in found.values()} - {short for short, _ in OLD}:
            raise SystemExit(f"REFUSED: unknown result of the old archives for star {n}")
    return out


def not_a_star(row):
    """Words for an object that is no star, else nothing. A spectrum decides. Without one: Gaia lists a galaxy core and measured no distance."""
    if row["public_spectra_class"].startswith("QSO") and "STAR" not in row["public_spectra_class"]:
        return "quasar, by a public spectrum"
    listed = "): AGN" in row["list_entries"] and row["parallax_snr"] and float(row["parallax_snr"]) < 5
    return "probably the core of a galaxy: Gaia lists it so and measured no distance" if listed else ""


SPECIAL = {("1404", "why"): ("A possible triple system where we found no earlier entry.", "A possible triple system. Another team already lists the pair."),
           ("1558", "why"): ("Here we found no earlier entry for a wide, unequal pair.", "Another team found the same rhythm of this wide, unequal pair.")}
NO_ENTRY = r"\b([Ww])e found no earlier entry(?: for (?:it|this pair|this star|this system))?"
NOW = {False: "nother team found the same rhythm", True: "nother team already lists the pair", None: "nother team already lists this star"}


def found_by_others(n, words, only_pair):
    """The sentences of Neon said "no earlier entry". A work of 23 December has the star, so they must say so."""
    for field in ("plain", "why"):
        t = words[field]
        if (n, field) in SPECIAL:
            old, new = SPECIAL[n, field]
            if t.count(old) != 1:
                raise SystemExit(f"REFUSED: star {n}, {field}: special sentence not found")
            t = t.replace(old, new)
        words[field] = re.sub(NO_ENTRY, lambda m: "Aa"[m[1] == "w"] + NOW[only_pair], t)
        if "no earlier entry" in words[field]:
            raise SystemExit(f"REFUSED: star {n}, {field} still says that there is no earlier entry")


NEW = ("follow_up level_before_follow_up neighbour_full_check neighbour_full_reason neighbour_full_ground_mixing follow_up_clock follow_up_clock_period_d follow_up_clock_chance").split()


def main(a):
    kept, fix, level = read(a.table), read(a.correction), {r["star"]: r for r in read(a.levels)}
    lines = lambda path: {(x := json.loads(l))["star"]: x for l in open(path, encoding="utf-8")}
    words, late = lines(a.plain), lines(a.timing)
    before, near, fixed, rv = ({r["star"]: r for r in read(p)} for p in (a.levels_before, a.neighbours, a.clock, a.velocities))
    no_series = set(a.no_series.read_text(encoding="utf-8").split()) if a.no_series else set()
    if no_series - {r["star"] for r in kept}:
        raise SystemExit("REFUSED: the list of stars without a usable series names a star that is not in the table")
    speed = [c for c in next(iter(rv.values())) if c != "star"]
    light = spectra(a.spectra)
    archives = old_archives(a.archives) if a.archives else {}
    reported = {r["number"]: bool(r["period_d"]) or r["list_class"] != "SB" for r in sorted(read(a.new_works), key=lambda r: bool(r["period_d"]) or r["list_class"] != "SB") if r["weak"] == "no"} if a.new_works else {}  # a list of spectra reports no rhythm
    first = {r["star"]: r for r in read(a.first_reports)} if a.first_reports else {}
    again = json.loads(a.second_reading.read_text(encoding="utf-8")) if a.second_reading else dict(sentences={}, no_forecast={}, wide={}, guide={})
    group_wise = len({r["guide_rank"] for r in kept if r["guide_rank"]}) < sum(bool(r["guide_rank"]) for r in kept)
    for r in kept:
        if r["star"] in no_series:
            if r["examined"] == "yes":
                raise SystemExit(f"REFUSED: star {r['star']} has a report, so its series were used")
            r["guide_first_step"] = STEP
        n, done = r["star"], []
        r.update(dict.fromkeys(NEW, "")), r.update({c: rv[n][c] for c in speed})
        if n in near:
            r["neighbour_full_check"], r["neighbour_full_reason"], r["neighbour_full_ground_mixing"] = near[n]["result_with_magnitudes"], near[n]["reason"], near[n]["ground_mixing"]
            if near[n]["result"] != near[n]["result_with_magnitudes"]:
                r["neighbour_full_reason"] += "; decided with the listed magnitude of these neighbours, taken twice as bright"
            r["level_before_follow_up"] = before[n]["level"]
            done = ["neighbours", "velocities"]
        if n in fixed:
            r["follow_up_clock"], r["follow_up_clock_period_d"], r["follow_up_clock_chance"] = (fixed[n][c] for c in ("follow_up_clock", "clock_period_d", "chance"))
            done.append("second look at the rhythm")
            if fixed[n]["follow_up_clock"] == "the clock of the report holds" and r["report_kind"] in ("eclipsing", "small body", "dust"):
                forecast(r, a.day)
        r["old_archives"] = archives.get(n, "")
        if r["old_archives"]:
            done.append("old sky archives")
        r["follow_up"] = f"{a.day}: " + ", ".join(done) if done else ""
        clock(r, late.get(n))
        found, said = r["recalc_period_d"], r["report_period_d"]
        r["recalc_period_difference_percent"] = f"{100 * (float(found) / float(said) - 1):+.3g}" if found and said else ""
        x, w = level.get(r["star"]), words.get(r["star"], {})
        if n in reported and w:
            found_by_others(n, w, r["novelty"] == "B" if reported[n] else None)
        r["plain"], r["why"] = w.get("plain", ""), w.get("why", "")
        if n in again["guide"]:
            r["guide_reason"], r["guide_first_step"] = again["guide"][n]
        for o in again["sentences"].get(n, []):
            if o["field"] in ("plain", "why"):
                if r[o["field"]].count(o["old"]) != 1:
                    raise SystemExit(f"REFUSED: second reading, star {n}, {o['field']}: old text not found once")
                r[o["field"]] = r[o["field"]].replace(o["old"], o["new"])
            w[o["field"]] = w[o["field"]].replace(o["old"], o["new"])
        if n in again["no_forecast"]:
            for c in r:
                if c.startswith("next_") and c != "next_dimming_after":
                    r[c] = ""
            r["next_dimming_quality"], r["next_dimming_reason"] = "not predictable", again["no_forecast"][n]
        if n in again["wide"]:
            r["next_dimming_quality"] = "wide"
            r["next_dimming_reason"] += "; " + again["wide"][n]
        r["first_listed"], r["first_listed_text"] = (first[n][c] for c in ("first_listed", "first_listed_text")) if n in first else ("", "")
        for c in ("other_teams", "first_listed_text", "novelty_credit", "novelty_reason"):
            r[c] = re.sub(r"\bZenodo (\d{7,8})\b", r"doi:10.5281/zenodo.\1", r[c])
        r["level"], r["level_reason"] = (x["level"], x["level_reason"]) if x else ("", "not examined one by one")
        r.update(zip(SPECTRA, light.get(n, ("", "", ""))))
        r["not_a_star"] = not_a_star(r)
        if r["not_a_star"]:
            r.update(dict.fromkeys(STELLAR, ""))
            r["missing_reason"] = " | ".join(x for x in (r["missing_reason"], ", ".join(STELLAR) + ": not a star, values calculated for a star do not hold") if x)
        if r["novelty_text"].endswith(", not checked yet"):
            gaps = own_checks(r)
            r["novelty_text"] = r["novelty_text"].removesuffix(", not checked yet") + (", but our own checks leave a gap: " + " and ".join(gaps) if gaps else "")
        if float(r["gaia_change_percent"] or 0) > 0:
            r["level_reason"] = r["level_reason"].replace("dimming", "brightening")
        if r["rv_period_used_d"] and 350 <= float(r["rv_period_used_d"]) <= 380:
            r["rv_reason"] += "; period close to one year, be careful"
        if (r["examined"] == "yes") != bool(x):
            raise SystemExit(f"REFUSED: star {r['star']} has a level without a report or the other way round")
    columns = [c for c in kept[0] if c not in ("level", "level_reason", "plain", "why", "recalc_period_difference_percent", "first_listed", "first_listed_text")]
    columns[columns.index("other_teams") + 1:columns.index("other_teams") + 1] = ["first_listed", "first_listed_text"]
    at = columns.index("report_check_notes") + 1
    columns = columns[:at] + ["level", "level_reason"] + columns[at:]
    columns.insert(columns.index("recalc_period_agrees") + 1, "recalc_period_difference_percent")
    columns[columns.index("examined") + 1:columns.index("examined") + 1] = ["plain", "why"]
    columns = [c for c in columns if c not in NEW + speed + SPECTRA + ["old_archives"]]
    at = columns.index("level_reason") + 1
    columns[at:at] = NEW + speed + SPECTRA + ["old_archives"]
    out = a.out
    out.mkdir(parents=True, exist_ok=True)
    write(out / "stars.csv", kept, columns), write(out / "correction.csv", fix, list(fix[0]))
    app = {"_meta": {"stars": len(words), "columns": ["plain", "why", "plain_de", "why_de"], "made by": "Gemini 4 Neon from the checked forms, checked by a program", "warning": "Candidates, not discoveries. No astronomer has checked them"},
           "stars": {r["source_id"]: [words[r["star"]][k] for k in ("plain", "why", "plain_de", "why_de")] for r in kept if r["star"] in words}}
    (out / "plain_sentences.json").write_text(json.dumps(app, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    ranks = collections.defaultdict(list)
    for r in kept:
        if r["guide_rank"]:
            ranks[r["guide_group"] if group_wise else ""].append(int(r["guide_rank"]))
    if any(sorted(v) != list(range(1, len(v) + 1)) for v in ranks.values()):
        raise SystemExit("REFUSED: guide ranks have a gap")
    count = lambda c: dict(collections.Counter(r[c] for r in kept if r[c]).most_common())
    result = {"rows": len(kept), "columns": len(columns), "with plain sentences": len(words), "examined": len(level), "levels": count("level"), "levels before the follow-up": count("level_before_follow_up"), "neighbours": count("neighbour_full_check"), "second look": count("follow_up_clock"), "velocities": {k: dict(collections.Counter(r["rv_result"] for r in kept if r["examined"] == k).most_common()) for k in ("yes", "no")}, "forecasts": sum(bool(r["next_dimming_utc"]) for r in kept), "forecast quality": count("next_dimming_quality"), "novelty": count("novelty"), "stars with a public spectrum": {k: sum(bool(r["public_spectra"]) for r in kept if r["examined"] == k) for k in ("yes", "no")},
              "recalc_result": {k: v for k, v in collections.Counter(r["recalc_result"] for r in kept if r["star"] in level).items()}, "guide_group": count("guide_group"),
              "not a star": count("not_a_star"), "old archives": count("old_archives"), "correction rows": len(fix), "correction": dict(collections.Counter(r["status"] for r in fix))}
    (out / "counts.json").write_text(json.dumps(result, indent=1), encoding="utf-8")
    print(json.dumps(result)), print("RELEASE TABLE OK")


def selftest():
    row = dict(star="1", report_period_status="confirmed", next_dimming_utc="2027-01-02T12:00:00Z", next_window_start_utc="2027-01-02T10:00:00Z", next_window_end_utc="2027-01-02T14:00:00Z",
               next_dimming_after="2027-01-01", next_dimming_quality="good", next_dimming_reason="x")
    def after(answer, **new):
        r = {**row, **new}
        clock(r, answer)
        return r
    late = dict(clock="shifts", largest_shift_hours=3)
    assert after(None) == row and after(dict(clock="steady", largest_shift_hours=None)) == row
    r = after(late)
    assert (r["next_window_start_utc"], r["next_window_end_utc"], r["next_dimming_utc"]) == ("2027-01-02T07:00:00Z", "2027-01-02T17:00:00Z", row["next_dimming_utc"]) and "3 hours" in r["next_dimming_reason"]
    r = after({**late, "largest_shift_hours": None})
    assert r["next_dimming_quality"] == "wide" and r["next_window_end_utc"] == row["next_window_end_utc"]
    for r in (after(dict(clock="clock fails", largest_shift_hours=None)), after(None, report_period_status="possible")):
        assert r["next_dimming_quality"] == "not predictable" and not r["next_dimming_utc"] and not r["next_window_end_utc"] and r["next_dimming_after"]
    assert after(late, next_dimming_utc="")["next_dimming_reason"] == "x"
    held = dict(row, report_event_bjd_tdb="2458000.5", report_event_error_d="0.001", report_period_d="10", report_period_error_d="0.00001", report_duration_d="0.2", report_depth_full_percent="", report_depth_gaia_percent="4")
    forecast(held, datetime.date(2026, 12, 23))
    turns = (float(held["next_dimming_bjd_tdb"]) - 2458000.5) / 10
    assert abs(turns - round(turns)) < 1e-4 and held["next_dimming_reason"].endswith("second look of 23 December 2026"), held
    for text in ("a" + "@b.org", "/" + "var/x", "g" + "s://x", "3 \u2013 4"):
        assert any(x.search(text) for x in FORBIDDEN), text
    assert not any(x.search("Gaia 0.1829 (318.3 sigma, 10), 3 km/s, 2026-12-31T09:48:49Z") for x in FORBIDDEN)
    sure = dict(recalc_result="confirmed", recalc_chance="0.0099", neighbour_full_check="this star")
    assert own_checks(sure) == [] and own_checks({**sure, "recalc_chance": ""}) == ["chance is not ruled out in the recalculation"]
    assert own_checks({**sure, "recalc_result": "undecided", "neighbour_full_check": "cannot be decided"}) == ["the recalculation is undecided", "a neighbour is not ruled out"]
    thing = dict(public_spectra_class="", list_entries="Gaia DR4 (variability class): AGN", parallax_snr="1.2")
    assert not_a_star(thing).startswith("probably the core") and not_a_star({**thing, "parallax_snr": "9"}) == "" == not_a_star({**thing, "parallax_snr": ""})
    assert not_a_star({**thing, "public_spectra_class": "QSO, redshift 1.0"}).startswith("quasar") and not not_a_star({**thing, "list_entries": "", "public_spectra_class": "QSO, redshift 1.0; STAR F5"})
    with tempfile.TemporaryDirectory() as t:
        path, night = Path(t) / "old.json", dict(clean_nights=9, first=2451545, last=2455000)
        path.write_text(json.dumps({"dasch_7": dict(clean_nights=0, result="says nothing"), "asas_7": {**night, "result": "earlier event"}}), encoding="utf-8")
        assert old_archives(path) == {"7": "earlier event: ASAS-3 2000 to 2009; says nothing: DASCH plates, too few clean measurements"}
    print("SELFTEST OK 22")


if __name__ == "__main__":
    if sys.argv[1:] == ["--selftest"]:
        sys.exit(selftest())
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for x in ("table", "correction", "out"):
        p.add_argument(x, type=Path)
    for x in ("--plain", "--timing", "--levels-before", "--levels", "--neighbours", "--clock", "--velocities", "--spectra"):
        p.add_argument(x, type=Path, required=True)
    p.add_argument("--archives", type=Path), p.add_argument("--no-series", type=Path), p.add_argument("--new-works", type=Path), p.add_argument("--second-reading", type=Path), p.add_argument("--day", type=datetime.date.fromisoformat, default=datetime.date(2026, 12, 23))
    p.add_argument("--first-reports", type=Path, help="output of first_reports.py: who reported the rhythm first")
    main(p.parse_args())
