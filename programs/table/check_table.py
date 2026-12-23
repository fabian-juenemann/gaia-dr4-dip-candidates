"""check_table.py - Second look at the result table. Shares no code with build_table.py and trusts none of its helper files, except provenance.jsonl
for the model names.

python table/check_table.py OUT --count N --forms DIR [DIR ...] --recheck DIR [DIR ...] --recheck-no-tess DIR --reports DIR --stars DIR [DIR ...]
               --known stars46337_v2.csv --guide FILE --correction FILE --seed N
               [--list older_list.csv] [--release1 01_candidates_v1.csv]
1 counts rows, stars and filled cells, 2 looks for impossible values, 3 compares whole columns with sources the table
was not built from, 4 compares 20 stars cell by cell with the raw files. Prints counts and star numbers only.
--stars holds NNNNN/kopf.txt for each star. older_list.csv is a list of the same stars with event time and size that was made before
and independently of the table, 01_candidates_v1.csv is the table of release 1.0. Without them their tests are left out, and the
program says so. INPUT.md describes all files.
"""
import argparse, collections, csv, hashlib, json, math, random, re, sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tools"))
sys.dont_write_bytecode = True
from scan import RULES      # noqa: E402

FAULTS, DONE = [], collections.Counter()


def rows_of(path, d=","):
    with open(path, encoding="utf-8-sig", newline="") as h:
        yield from csv.DictReader(h, delimiter=d)


def test(name, good, star="", got="", right=""):
    DONE[name] += 1
    if not good:
        FAULTS.append((name, star, str(got)[:60], str(right)[:60]))


def close(a, b, rel=1e-4, absolute=1e-9):
    return a != "" and b not in ("", None) and math.isclose(float(a), float(b), rel_tol=rel, abs_tol=absolute)


def date(jd):
    """Calendar date of a Julian date in TDB, minus 69.184 s, counted from 2000-01-01 12:00."""
    t = datetime(2000, 1, 1, 12) + timedelta(days=jd - 2451545.0, seconds=-69.184)
    return t


def pixel(p, side=4096):
    """Centre of a sky pixel (HEALPix, nested order) in degrees. A Gaia number divided by 2^35 is the pixel of its star."""
    face, p = divmod(p, side * side)
    x, y = (sum((p >> (2 * b + k) & 1) << b for b in range(12)) for k in (0, 1))
    ring = (2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4)[face] * side - x - y - 1
    n = min(ring, side, 4 * side - ring)
    z = 1 - n * n / 3 / side ** 2 if ring < side else n * n / 3 / side ** 2 - 1 if ring > 3 * side else (2 * side - ring) * 2 / 3 / side
    shift = (ring - side) & 1 if side <= ring <= 3 * side else 0
    turn = ((1, 3, 5, 7, 0, 2, 4, 6, 1, 3, 5, 7)[face] * n + x - y + 1 + shift) // 2
    return math.degrees((turn - (shift + 1) / 2) * math.pi / 2 / n) % 360, math.degrees(math.asin(z))


def apart(a, b):
    """Distance of two positions in arcminutes."""
    (l1, b1), (l2, b2) = (map(math.radians, x) for x in (a, b))
    return 60 * math.degrees(2 * math.asin(math.sqrt(math.sin((b1 - b2) / 2) ** 2 + math.cos(b1) * math.cos(b2) * math.sin((l1 - l2) / 2) ** 2)))


# Gaia DR4 covers 25 July 2014 to 20 January 2020, both days included. Model distances end near 100,000 parsec.
LIMITS = {"ra_icrs_deg": (0, 360), "dec_icrs_deg": (-90, 90), "ref_epoch": (2017.5, 2017.5), "gaia_g_mag": (2, 21.5), "gaia_bp_rp": (-1, 8), "bp_rp_corrected": (-1.5, 8),
          "temperature_k": (2000, 60000), "temperature_other_k": (2000, 60000), "distance_pc": (5, 100000), "parallax_snr": (-50, 1e5), "radius_solar": (.005, 1500),
          "luminosity_solar": (1e-4, 1e7), "gaia_event_bjd_tdb": (2456863, 2458869.5), "gaia_change_percent": (-100, 1e5), "gaia_change_error_percent": (0, 1000),
          "report_period_d": (.01, 20000), "report_interval_d": (.001, 20000), "report_duration_d": (1e-4, 10000), "report_depth_gaia_percent": (0, 100),
          "report_depth_full_percent": (0, 100), "report_rise_percent": (0, 1e5), "report_events": (1, 1e5), "report_false_alarm": (0, 1), "report_event_bjd_tdb": (2450000, 2465000),
          "recalc_period_d": (.01, 20000), "recalc_chance": (0, 1), "recalc_depth_percent": (-100, 100), "neighbours_45arcsec": (0, 5000), "neighbours_5arcsec": (0, 200),
          "neighbour_nearest_bright_arcsec": (0, 5), "neighbour_strongest_arcsec": (0, 45.001), "gaia_n_visits": (1, 500), "gaia_n_marked_visits": (0, 500)}
WORDS = {"examined": {"yes", "no"}, "report_kind": {"eclipsing", "small body", "dust", "gas disc", "spots", "pulsation", "outburst", "measurement", "other", "undecided"},
         "report_status": {"read and checked", "read, some values refused", "form refused", "finished, not read yet", "not examined"},
         "report_confidence": {"very high", "high", "moderate", "low", "not stated"}, "report_period_status": {"confirmed", "possible", "none"},
         "recalc_result": {"confirmed", "seen in two surveys", "seen in one survey", "undecided", "not confirmed", "not possible", "not done yet"},
         "recalc_second_telescope": {"yes", "no", "not possible"}, "novelty": set("ABCDE"), "next_dimming_quality": {"good", "wide", "not predictable"},
         "neighbour_check": {"no listed neighbour can do it", "this star", "cannot be excluded", "cannot be decided", "not possible"},
         "neighbour_check_with_magnitudes": {"no listed neighbour can do it", "this star", "cannot be excluded", "cannot be decided", "not possible"},
         "recheck_without_tess_result": {"confirmed", "seen in two surveys", "seen in one survey", "undecided", "not confirmed"},
         "analysis_model": {"Claude Opus 5.6", "Claude Opus 5.5", "GPT-6.3 Astra"}, "v1_reviewed": {"yes", "no"}, "distance_source": {"model", "parallax"},
         "list_status": {"listed as eclipsing or transiting", "listed as another variable", "only in an unvetted list", "only a listed star nearby", "in no compared list"}}
PRIVATE = [re.compile(RULES[k]) for k in ("digits", "e-mail", "path", "storage", "key")]
GERMAN = re.compile(RULES["German"])


def private(text):
    """Something that looks like a path, a key, a mail address or a Gaia number, or None."""
    return next((m for r in PRIVATE if (m := r.search(text))), None)


def whole(table, a):
    """Counts and limits over all rows."""
    doc = [m[1] for x in Path(__file__).with_name("TABLE_COLUMNS.md").read_text(encoding="utf-8").splitlines()
           if (m := re.match(r"\| `(\w+)` \|", x)) and "Only in the release table" not in x]
    columns = list(table[0])
    print("rows", len(table), "different stars", len({r["star"] for r in table}), "different Gaia names", len({r["source_id"] for r in table}), "columns", len(columns))
    test(f"{a.count} rows, numbers 1 to {a.count} once", [int(r["star"]) for r in table] == list(range(1, a.count + 1)))
    test("Gaia names once", len({r["source_id"] for r in table}) == a.count)
    test("columns as documented", columns == doc)
    filled = collections.Counter(c for r in table for c in columns if r[c] != "")
    said = json.loads((a.out / "stars_v2.json").read_text())["filled"]
    test("filled cells as the builder says", all(filled[c] == said[c] for c in columns))
    print("filled cells:", ", ".join(f"{c} {filled[c]}" for c in columns))
    for r in table:
        n, why = r["star"], []
        for part in r["missing_reason"].split(" | "):
            why += [x.strip() for x in part.split(": ")[0].split(",")]
        for c in columns:
            v = r[c]
            if v == "":
                if c != "missing_reason":
                    test("every empty cell has a reason", c in why or any(w.endswith("*") and c.startswith(w[:-1]) for w in why), n, c)
                continue
            if c in LIMITS:
                test("values inside their limits", LIMITS[c][0] <= float(v) <= LIMITS[c][1], n, f"{c} {v}")
            if c in WORDS:
                test("known words only", v in WORDS[c], n, f"{c} {v}")
            if c not in ("source_id", "gaia_name"):
                m = private(v)
                test("no path, key, mail or Gaia number in the text", not m, n, f"{c} {m and re.sub(r'[0-9]{9,}', '#', m[0])}")
            test("no long dash", "\u2014" not in v and "\u2013" not in v, n, c)
            if c.startswith(("report_", "novelty", "recalc_", "guide_", "neighbour", "next_", "v1_", "missing")):
                m = GERMAN.search(v)
                test("English only", not m, n, f"{c} {m and m[0]}")
        test("Gaia name holds the number", r["gaia_name"] == "Gaia DR4 " + r["source_id"], n)
        for jd, utc in (("gaia_event_bjd_tdb", "gaia_event_utc"), ("report_event_bjd_tdb", "report_event_utc"), ("next_dimming_bjd_tdb", "next_dimming_utc")):
            if r[jd]:
                test("calendar date fits the Julian date", abs((datetime.fromisoformat(r[utc][:-1]) - date(float(r[jd]))).total_seconds()) < 2, n, r[utc])
        if r["examined"] == "no":
            test("nothing claimed for stars not examined", not any(r[c] for c in columns if c.startswith(("report_", "recalc_", "recheck_", "analysis_")) and c != "report_status") and not r["novelty"], n)
        if r["next_dimming_utc"]:
            ok = r["recalc_result"] in ("confirmed", "seen in two surveys", "seen in one survey") and r["recalc_period_agrees"] == "yes"
            test("forecast only with a supported period", ok, n)
            if r["next_window_start_utc"]:
                test("window lies around the forecast and ends after the start date", r["next_window_start_utc"] < r["next_dimming_utc"] < r["next_window_end_utc"] > r["next_dimming_after"], n)
        if r["novelty"] == "A":
            test("A only without an own list entry", not r["list_entries"], n)
        if r["novelty"] == "D":
            test("D only with a named team", bool(r["novelty_credit"]), n)
        if r["report_depth_gaia_percent"] and r["gaia_change_percent"] and r["report_kind"] != "outburst":
            DONE["report depth and Gaia change compared"] += 1
            DONE["of these within 30 percent"] += abs(float(r["report_depth_gaia_percent"]) + float(r["gaia_change_percent"])) <= .3 * float(r["report_depth_gaia_percent"])
    far = [float(r["distance_pc"]) for r in table if r["distance_pc"]]
    print("to look at: distances above 20,000 parsec", sum(x > 20000 for x in far), "above 50,000", sum(x > 50000 for x in far), "largest", max(far))
    for c in WORDS:
        print(c, dict(collections.Counter(r[c] for r in table if r[c]).most_common()))


def outside(table, a):
    """Whole columns against sources the table was not built from."""
    mine = {r["star"]: r for r in table}
    for name in ("list", "release1"):
        if not getattr(a, name):
            print(f"--{name} was not given, its tests are left out")
    for x in rows_of(a.list, ";") if a.list else ():
        r = mine[x["star"]]
        n = r["star"]
        test("Gaia name against the older star list", x["source_id"] == r["source_id"], n)
        if x["time_mjd_tdb"] and r["gaia_event_basis"] == "strongest marked visit":
            test("event time against the older star list", close(float(x["time_mjd_tdb"]) + 2400000.5, r["gaia_event_bjd_tdb"], 0, 1e-4), n, r["gaia_event_bjd_tdb"])
            test("change against the older star list", close(x["change_percent"], r["gaia_change_percent"], .02, .02), n, r["gaia_change_percent"], x["change_percent"])
        for c in ("luminosity_solar", "radius_solar"):
            if r["distance_pc"] and float(r["distance_pc"]) > 50000:
                test("no radius or luminosity, but a warning, above 50,000 parsec", not r[c] and "distance_pc, radius_solar" in r["missing_reason"], n, r[c])
                continue
            test("radius and luminosity against the older star list", (not r[c]) == (not x[c]) and (not r[c] or close(x[c], r[c], 1e-3)), n, r[c], x[c])
    known = {x["source_id"]: x for x in rows_of(a.known)}
    old = {x["source_id"]: x for x in rows_of(a.release1)} if a.release1 else {}
    for n, r in mine.items():
        x = old.get(r["source_id"])
        if x:
            for c, k, e in (("ra_icrs_deg", "ra_icrs_deg", 1e-9), ("dec_icrs_deg", "dec_icrs_deg", 1e-9), ("gaia_g_mag", "phot_g_mean_mag", 1e-4), ("gaia_bp_rp", "bp_rp", 1e-3)):
                test(f"{c} against release 1.0", (not r[c] and not x[k]) or close(r[c], x[k], 0, e), n, r[c] and c, "")
            if x["n_neighbours_5arcsec"]:
                test("neighbours within 5 arcsec against release 1.0", r["neighbours_5arcsec"] == x["n_neighbours_5arcsec"], n, r["neighbours_5arcsec"], x["n_neighbours_5arcsec"])
            if x["brightest_neighbour_sep_arcsec"]:
                test("brightest neighbour against release 1.0", close(r["neighbour_nearest_bright_arcsec"], x["brightest_neighbour_sep_arcsec"], .002, .002)
                     and close(r["neighbour_nearest_bright_delta_g"], x["brightest_neighbour_delta_g"], 0, .005), n, r["neighbour_nearest_bright_delta_g"], x["brightest_neighbour_delta_g"])
        away = apart(pixel(int(r["source_id"]) >> 35), (float(r["ra_icrs_deg"]), float(r["dec_icrs_deg"])))   # a pixel is 0.9 arcminutes wide
        test("position lies in the sky pixel of the Gaia number", away < 2, n, f"{away:.2f} arcminutes")
        k = known[r["source_id"]]
        if k["ev_t_first_marked"] and r["gaia_event_basis"] == "first marked visit":
            tdb = float(k["ev_t_first_marked"]) + 2455197.5   # TCB runs ahead of TDB by about 20 seconds at that time
            test("first marked visit against the event table", abs(tdb - 1.550519768e-8 * (tdb - 2443144.5003725) - float(r["gaia_event_bjd_tdb"])) < 2e-5, n)
        test("list status against the stored class", (k["match_class"] in "EV") == bool(r["list_entries"]) or "SB9" in r["list_entries"], n, r["list_status"], r["list_entries"])
        test("reviewed stars of release 1.0", (k["in_1914"] in ("1", "1.0")) == (r["v1_reviewed"] == "yes"), n)
    folders = {int(x.parent.name) for d in a.stars for x in d.glob("[0-9]*/kopf.txt")} | {int(p.stem) for p in a.reports.glob("[0-9]*.md")}
    done = {int(n) for n, r in mine.items() if r["examined"] == "yes"}
    wrote = {}
    for z in map(json.loads, open(a.out / "in/provenance.jsonl")):
        wrote.update({z["report"]: z["model"], z["original"]: z["model"]})
    short = {"claude-opus-5-6": "Claude Opus 5.6", "claude-opus-5-5": "Claude Opus 5.5", "gpt-6.3-astra": "GPT-6.3 Astra"}
    for p in a.reports.glob("[0-9]*.md"):
        model = short.get(wrote.get(hashlib.sha256(p.read_bytes()).hexdigest()), "")
        test("model of the ZIP that holds the very report", mine[str(int(p.stem))]["analysis_model"] == model, int(p.stem), mine[str(int(p.stem))]["analysis_model"], model)
    for n, r in mine.items():
        for c, folder in (("recalc_result", a.recheck[0]), ("recheck_without_tess_result", a.recheck_no_tess)):
            if r[c] and r[c] not in ("not possible", "not done yet"):
                o = next(rows_of(folder / f"{int(n):05d}/out.csv", ";"))
                test(f"{c} against its own folder", r[c] == o["verdict"] and (c == "recalc_result" or "TESS" not in o["surveys"] and float(r["report_duration_d"]) > 1
                     and (not r["recheck_without_tess_period_d"] and o["period_found"] in ("", "nan") or close(r["recheck_without_tess_period_d"], o["period_found"], 1e-6))), n, r[c], o["verdict"])
        if r["neighbour_check"] != "cannot be decided":
            test("both neighbour checks agree where nothing was undecided", r["neighbour_check"] == r["neighbour_check_with_magnitudes"], n)
    print("examined", len(done), "reports in the folder", len(list(a.reports.glob("[0-9]*.md"))), "star folders", len(folders), "examined without a folder", len(done - folders))
    test("every report belongs to an examined star", {int(p.stem) for p in a.reports.glob("[0-9]*.md")} <= done)
    for name, path, column in (("guide", a.guide, "guide_group"), ("correction", a.correction, "v1_change")):
        if path.exists():
            stars = {x["star"] for x in rows_of(path) if x["star"]}
            here = {n for n, r in mine.items() if r[column]}
            print(name, "rows with a star", len(stars), "in the table", len(here))
            test(f"{name} complete", stars == here)
    groups = collections.Counter((r["examined"], bool(r["guide_group"])) for r in table)
    print("examined / has a guide group:", dict(groups))


NUMBER = {"report_period_d": "period", "report_period_error_d": "period_err", "report_interval_d": "interval", "report_event_error_d": "t0_err", "report_duration_d": "duration",
          "report_depth_gaia_percent": "depth", "report_depth_full_percent": "depth_full", "report_rise_percent": "rise", "report_events": "events", "report_false_alarm": "false_alarm"}
TEXT = {"report_cause": "cause_first", "report_second_cause": "cause_second", "report_weakest_point": "weakest_point", "report_next_step": "next_step",
        "report_would_confirm": "would_confirm", "report_would_contradict": "would_contradict"}
plain = lambda x: re.sub(r"[\s\u2013\u2014-]+", " ", x or "").strip()


def one_star(r, a, lookup):
    """Every cell of one star against its raw files."""
    n, five, before = r["star"], f"{int(r['star']):05d}", len(FAULTS)
    say = lambda c, good, right="": test("chosen stars, cell by cell", good, n, f"{c} {r[c]}", right)
    head = next((d / five / "kopf.txt" for d in a.stars if (d / five / "kopf.txt").exists()), None)
    if head:
        lines = head.read_text(encoding="utf-8").splitlines()
        doc = {k: v for x in lines if x.startswith("{") for k, v in json.loads(x).items()}
        s, visits, row = doc["stellar"], doc["gaia"]["visits"], doc["zero"]["row"]
        say("gaia_n_visits", int(r["gaia_n_visits"]) == len(visits)), say("gaia_n_marked_visits", int(r["gaia_n_marked_visits"]) == sum(v[4] for v in visits))
        if r["gaia_event_bjd_tdb"]:
            say("gaia_change_percent", close(r["gaia_change_percent"], 100 * visits[row][2], 1e-3))
            say("gaia_change_error_percent", close(r["gaia_change_error_percent"], 100 * max(visits[row][3], doc["gaia"]["control_n_floor"]["G"][1]), .01))
        temperature, model = s["temperature_k"] or {}, r["distance_source"] != "parallax"
        for c, k, v in (("bp_rp_corrected", "bp_rp_0", 0), ("temperature_k", "temperature_k", temperature.get(r["temperature_source"])), ("parallax_snr", "parallax_snr", 0),
                        ("distance_pc", "distance_model_pc" if model else "parallax_proxy_pc", 0), ("radius_solar", "radius_solar", 0), ("luminosity_solar", "luminosity_solar", 0)):
            if k in s and not (k[:6] in ("radius", "lumino") and (s["distance_model_pc"] or 0) > 50000):   # older star files have fewer entries
                v = v if k == "temperature_k" else s[k]
                say(c, (r[c] == "" and v is None) or close(r[c], v, 1e-3), v)
        light, dark = max([p["q"] / (1 - p["q"]) for p in doc["field"]["pairs"]], default=0), int(r["neighbours_without_flux"])
        say("neighbour_strongest_light_percent", close(r["neighbour_strongest_light_percent"] or 0, 100 * light, .01), 100 * light)
        say("neighbours_45arcsec", int(r["neighbours_45arcsec"]) == len(doc["field"]["pairs"]))
        if r["neighbour_check"] in ("no listed neighbour can do it", "cannot be excluded", "cannot be decided") and "full check" not in r["neighbour_check_reason"]:
            y, e = visits[row][2], max(visits[row][3], doc["gaia"]["control_n_floor"]["G"][1])
            need = (abs(y) - 2 * e) / (1 if y < 0 else 100)
            right = "cannot be excluded" if light >= need else "cannot be decided" if dark else "no listed neighbour can do it"
            say("neighbour_check", r["neighbour_check"] == right or dark and light >= need and r["neighbour_check"] == "cannot be decided", right)
            say("neighbour_check_with_magnitudes", r["neighbour_check_with_magnitudes"] == ("cannot be excluded" if light >= need else "no listed neighbour can do it"))
    form = next((d / f"{five}.json" for d in a.forms if (d / f"{five}.json").exists()), None)
    if r["report_status"].startswith("read"):
        x = json.loads(form.read_text(encoding="utf-8"))
        v, f = x["values"], x["fields"]
        for c, k in NUMBER.items():
            say(c, close(r[c], (v[k]["low"] + v[k]["high"]) / 2, 1e-6) if k in v else r[c] == "", v.get(k))
        for c, k in TEXT.items():
            say(c, plain(r[c]) == plain((f[k] or {}).get("text")))
        say("report_finding", plain(r["report_finding"]) == plain(f["finding"])), say("report_kind", r["report_kind"] == f["kind"])
        say("report_extras", r["report_extras"] == ", ".join(f["extras"])), say("report_telescopes", r["report_telescopes"] == ", ".join(f["surveys"]))
        say("report_confidence", r["report_confidence"] == (f["confidence"] or {}).get("level", "")), say("report_period_status", r["report_period_status"] == (f["period_status"] or {}).get("level", ""))
        if "t0" in v and r["gaia_event_bjd_tdb"]:
            say("report_event_bjd_tdb", close(float(r["report_event_bjd_tdb"]) - float(r["gaia_event_bjd_tdb"]), (v["t0"]["low"] + v["t0"]["high"]) / 2, 0, 3e-5))
        say("recalc_result", (r["recalc_result"] == "not possible") == (not {"period", "t0", "duration"} <= v.keys() or "rise" in v and "depth" not in v and "depth_full" not in v or sum(v["duration"][k] for k in ("low", "high")) * 2 >= sum(v["period"][k] for k in ("low", "high"))))
        out = next((d / five / "out.csv" for d in a.recheck if (d / five / "out.csv").exists()), None)
        if out and r["recalc_result"] not in ("not possible", "not done yet"):
            o = next(rows_of(out, ";"))
            for c, k in (("recalc_result", "verdict"), ("recalc_reason", "reason"), ("recalc_period_agrees", "agrees"), ("recalc_first_telescope", "first_survey"), ("recalc_note", "half_or_double")):
                say(c, r[c] == o[k], o[k])
            for c, k, m in (("recalc_period_d", "period_found", 1), ("recalc_events", "n_events", 1), ("recalc_strength", "sigma", 1), ("recalc_depth_percent", "depth", 100),
                            ("recalc_chance", "false_alarm", 1), ("recalc_second_strength", "others_sigma", 1), ("recalc_strength_without_best", "sigma_without_best_event", 1)):
                say(c, r[c] == "" if o[k] in ("", "nan") else close(r[c], m * float(o[k]), 1e-5), o[k])
        if r["next_dimming_bjd_tdb"]:
            p, t0 = float(r["report_period_d"]), float(r["report_event_bjd_tdb"])
            turns = (float(r["next_dimming_bjd_tdb"]) - t0) / p
            say("next_dimming_bjd_tdb", abs(turns - round(turns)) * p < 1e-3 * max(1, turns) ** .5, turns)
            say("next_dimming_error_d", close(r["next_dimming_error_d"], math.hypot(float(r["report_event_error_d"]), round(turns) * float(r["report_period_error_d"])), .01))
    for c, k in (("guide_group", "group"), ("guide_reason", "reason"), ("guide_first_step", "what_to_do_first"), ("guide_rank", "rank_in_group")):
        say(c, plain(r[c]) == plain(lookup["guide"].get(n, {}).get(k)))
    for c, k in (("v1_change", "status"), ("v1_old", "old_statement"), ("v1_new", "new_statement"), ("v1_change_reason", "reason"), ("v1_still_open", "still_open")):
        say(c, plain(r[c]) == plain(lookup["correction"].get(n, {}).get(k)))
    k = lookup["known"][r["source_id"]]
    for x in filter(None, k["listed_classes"].split(" | ")):
        say("list_entries", x.split("=")[0] in r["list_entries"] and x.split(":", 1)[1] in r["list_entries"], x)
    return len(FAULTS) - before


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("out", type=Path), p.add_argument("--count", type=int, required=True)
    for x in ("--forms", "--recheck", "--stars"):
        p.add_argument(x, type=Path, nargs="+", required=True)
    for x in ("--recheck-no-tess", "--reports", "--known", "--guide", "--correction"):
        p.add_argument(x, type=Path, required=True)
    for x in ("--list", "--release1"):
        p.add_argument(x, type=Path)
    p.add_argument("--seed", type=int, required=True)
    a = p.parse_args()
    table = list(rows_of(a.out / "stars_v2.csv"))
    whole(table, a)
    outside(table, a)
    read = [r for r in table if r["report_status"].startswith("read")]
    again = [r for r in read if r["recalc_result"] not in ("not possible", "not done yet")]
    rest = [r for r in table if not r["report_status"].startswith("read")]
    draw = random.Random(a.seed)
    chosen = {r["star"]: r for r in [*draw.sample(again, min(7, len(again))), *draw.sample(read, min(8, len(read)))]}
    want = min(20, len(chosen) + len(rest))
    while len(chosen) < want:
        r = draw.choice(rest)
        chosen[r["star"]] = r
    lookup = {k: {x["star"]: x for x in rows_of(f) if x["star"]} if f.exists() else {} for k, f in (("guide", a.guide), ("correction", a.correction))}
    lookup["known"] = {x["source_id"]: x for x in rows_of(a.known)}
    print(f"{len(chosen)} stars cell by cell, faults per star:", {n: one_star(r, a, lookup) for n, r in chosen.items()})
    bad = collections.Counter(f[0] for f in FAULTS)
    for name, count in DONE.items():
        print(f"{name}: {count}" + (f", faults {bad[name]}" if "compared" not in name and "of these" not in name else ""))
    for name in bad:
        print("  ", name, [f[1:] for f in FAULTS if f[0] == name][:8])
    print("CHECK", "OK" if not FAULTS else f"FOUND {len(FAULTS)} FAULTS")
    sys.exit(bool(FAULTS))


def selftest():
    assert close("1.0", 1.00001) and not close("", 1) and date(2451545.0).isoformat() == "2000-01-01T11:58:50.816000"
    assert private("123456" + "7890123") and private("a" + "@b.org") and not private("Gaia at 123.4 d") and GERMAN.search("ni" + "cht") and not GERMAN.search("a star")
    assert plain("a \u2014 b\n c") == plain("a - b c")
    near = lambda a, b: all(abs(x - y) < 1e-9 for x, y in zip(a, b))
    assert near(pixel(0, 1), (45, math.degrees(math.asin(2 / 3)))) and near(pixel(4, 1), (0, 0)) and near(pixel(11, 1), (315, -math.degrees(math.asin(2 / 3))))
    assert abs(apart((359.5, 0), (.5, 0)) - 60) < 1e-6
    test("x", False, 1)
    assert FAULTS and DONE["x"] == 1
    print("SELFTEST OK 15")


if __name__ == "__main__":
    selftest() if sys.argv[1:] == ["--selftest"] else main()
