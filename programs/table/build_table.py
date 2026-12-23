"""build_table.py - The result table of release 2.0, one row for each star.

python table/build_table.py build OUT --count N --forms DIR [DIR ...] --recheck DIR [DIR ...] --recheck-no-tess DIR --reports DIR
                                  --guide FILE --correction FILE --after YYYY-MM-DD --compared YYYY-MM-DD
python table/build_table.py --selftest
OUT/in holds the stored facts of all stars, see INPUT.md. table/make_inputs.py makes this folder for stars of your own. For the
release our own program filled it from our private store, that part is not here. --count is the number of stars, the program stops
if there are more or fewer. No network is needed.
Columns: TABLE_COLUMNS.md, rules: TABLE_RULES.md, both beside this file. A missing value stays empty and gets a reason.
"""
import argparse, collections, csv, hashlib, json, math, re, sys, tempfile
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
RECHECK = HERE.parent / "recheck"
sys.path[:0] = [str(HERE), str(RECHECK)]
sys.dont_write_bytecode = True
import next_dimming, novelty      # noqa: E402


# ---------------------------------------------------------------- small helpers

def table(path, delimiter=","):
    with open(path, encoding="utf-8-sig", newline="") as h:
        return list(csv.DictReader(h, delimiter=delimiter))


def clean(text):
    """One line, no long dashes."""
    return " ".join(re.sub(r"\s*[\u2013\u2014]\s*", " - ", str(text or "")).split())


def num(x, digits=7):
    """A number as short text without an exponent for usual sizes, empty when there is none."""
    if x is None or x == "" or not math.isfinite(float(x)):
        return ""
    x = float(f"{float(x):.{digits}g}")
    return str(int(x)) if x == int(x) and abs(x) < 1e15 else repr(x) if abs(x) >= 1e-4 else f"{x:.{digits}g}"


def utc(bjd):
    return next_dimming.bjd_to_utc(bjd)


class Row(dict):
    """Cells of one star. An empty cell needs a reason."""
    def __init__(s, star):
        super().__init__(star=str(star))
        s.why = {}

    def put(s, column, value, reason=""):
        s[column] = value if isinstance(value, str) else num(value)
        if not s[column]:
            s.why.setdefault(reason or "?", []).append(column)

    def group(s, prefix, reason):
        """One reason for all cells of a group that are not filled."""
        s.why.setdefault(reason, []).append(prefix + "*")

    def finish(s, columns):
        named = {c for cs in s.why.values() for c in cs}
        free = tuple(c[:-1] for c in named if c.endswith("*"))
        for c in columns:
            if not s.get(c) and c not in named and not c.startswith(free or ("\0",)) and c != "missing_reason":
                raise ValueError(f"star {s['star']}: {c} is empty without a reason")
        if "?" in s.why:
            raise ValueError(f"star {s['star']}: no reason for {s.why['?']}")
        s["missing_reason"] = " | ".join(f"{', '.join(cs)}: {why}" for why, cs in s.why.items())
        return [s.get(c, "") for c in columns]


def columns_of(doc):
    """All documented columns, without those added later, "Only in the release table"."""
    lines = [x for x in doc.read_text(encoding="utf-8").splitlines() if "Only in the release table" not in x]
    return re.findall(r"^\| `(\w+)` \|", "\n".join(lines), re.M)


# ---------------------------------------------------------------- facts of all stars

FAR = 50000   # parsec
BASIS = {"primary": "strongest marked visit", "first_mark": "first marked visit", "first_visit": "no marked visit"}
KNOWN_AS = {"E": "listed as eclipsing or transiting", "V": "listed as another variable", "C": "only in an unvetted list",
            "N": "only a listed star nearby", "0": "in no compared list"}


def star_cells(r, f, basic, old, known, payoff, near):
    """Everything that needs no report. Returns the time zero as BJD(TDB)."""
    for c, k, digits in (("ra_icrs_deg", "ra", 15), ("dec_icrs_deg", "dec", 15), ("ref_epoch", "ref_epoch", 6), ("gaia_g_mag", "phot_g_mean_mag", 7),
                         ("gaia_bp_rp", "bp_rp", 5)):
        r.put(c, num(basic[k], digits), "no Gaia value")
    no = "no Gaia model value"
    temp = f["temperature_k"] or {}
    kind = next((k for k in ("xp", "rvs", "hot") if temp.get(k)), "")
    r.put("bp_rp_corrected", num(f["bp_rp_0"], 5), no)
    r.put("temperature_k", num(temp.get(kind), 5), no)
    r.put("temperature_source", kind, no)
    r.put("temperature_other_k", num(temp.get("rvs") if kind == "xp" else None, 5), "no second value")
    model, parallax = f["distance_model_pc"], f["parallax_proxy_pc"]
    r.put("distance_pc", num(model or parallax, 5), "no model distance and parallax below 10 times its error")
    r.put("distance_source", "model" if model else "parallax" if parallax else "", "no distance")
    r.put("parallax_snr", num(f["parallax_snr"], 4), no)
    far, doubt = (model or 0) > FAR, "the model distance is above 50,000 parsec and doubtful, so radius and luminosity are not given"
    if far:   # a warning for a filled cell
        r.why[doubt] = ["distance_pc"]
    for c in ("radius_solar", "luminosity_solar"):
        r.put(c, "" if far else num(f[c], 4), doubt if far else no)
    marked = f["zero_kind"] != "first_visit"
    r.put("gaia_event_basis", BASIS[f["zero_kind"]])
    r.put("gaia_event_bjd_tdb", f"{f['zero']:.5f}" if marked else "", "no marked visit")
    r.put("gaia_event_utc", utc(f["zero"]) if marked else "", "no marked visit")
    error = max(f["formal"], f["floor"])
    r.put("gaia_change_percent", num(100 * f["change"], 5) if marked else "", "no marked visit")
    r.put("gaia_change_error_percent", num(100 * error, 3) if marked else "", "no marked visit")
    r.put("gaia_n_visits", str(f["n_visits"])), r.put("gaia_n_marked_visits", str(f["n_marked"]))
    r.put("list_status", KNOWN_AS[known["match_class"]])
    own = [x for x in entries(known) if x["status"] == "self"]
    show = lambda x, y: f"{x['name']} ({x['version']}): {y}"
    r.put("list_entries", "; ".join(show(x, x["class"] or "no class printed") for x in own if x["vetted"]), "no own entry")
    r.put("list_periods_d", "; ".join(dict.fromkeys(show(x, num(p)) for x in own for p in x["periods"])), "no period listed")
    r.put("list_unvetted", known["unvetted_lists"].replace("=C:", " ").replace(" | ", "; ").strip(), "none")
    lit = [x for x in near if x[1] is not None]
    top, close = max(lit, key=lambda x: x[1], default=None), max((x for x in lit if x[0] <= 5), key=lambda x: x[1], default=None)
    alone = "no neighbour within 5 arcseconds"
    r.put("neighbours_5arcsec", str(sum(x[0] <= 5 for x in near)))
    r.put("neighbour_nearest_bright_arcsec", num(close[0], 4) if close else "", alone)
    r.put("neighbour_nearest_bright_delta_g", f"{-2.5 * math.log10(close[1]):.3f}" if close else "", alone)
    r.put("neighbours_45arcsec", str(len(near))), r.put("neighbours_without_flux", str(sum(not x[2] for x in near)))
    r.put("neighbour_strongest_light_percent", num(100 * top[1], 4) if top else "", "no neighbour within 45 arcseconds")
    r.put("neighbour_strongest_arcsec", num(top[0], 4) if top else "", "no neighbour within 45 arcseconds")
    unscored = "no marked visit passed the quality rule, so there is no score"
    r.put("payoff_score", payoff["payoff"] if payoff else "", unscored)
    r.put("payoff_reason", clean(payoff["gate_reason"] or payoff["signs_text"]) if payoff else "", "nothing noted" if payoff else unscored)
    r.put("v1_class", old["candidate_class"], "no class in release 1.0")
    r.put("v1_reviewed", "yes" if known["in_1914"] in ("1", "1.0") else "no")


def neighbour_check(r, f, near, full):
    """Step 0 of rule NEIGHBOUR19: which listed neighbours have enough light to make the change?

    The rule uses mean fluxes and counts a neighbour without one as bright enough. The second answer takes the light of
    those neighbours from the G magnitude (TABLE_RULES_ADDITION_2.md). It is shown only and used for nothing else."""
    size = abs(f["change"]) - 2 * max(f["formal"], f["floor"])
    need = size if f["change"] < 0 else size / 100
    enough = [x for x in near if x[2] and x[1] >= need]
    dark = [x for x in near if not x[2]]
    bright = sum(x[1] is None or x[1] >= need for x in dark)
    if full:
        answer = full["class_final"]
        why = "full check of 19 stars on 22 December, first version of the rule: " + full["class_version_1"]
    elif f["zero_kind"] == "first_visit":
        answer, why = "not possible", "no marked Gaia visit"
    elif size <= 0:
        answer, why = "not possible", "the change at the marked visit is smaller than two errors"
    elif enough:
        answer = "cannot be excluded"
        why = (f"{len(enough)} of {len(near)} listed neighbours have enough light, the nearest of them at {num(enough[0][0], 3)} arcseconds; "
               "further steps were not run for this star")
    elif dark:
        answer = "cannot be decided"
        why = (f"{len(dark)} of {len(near)} listed neighbours have no mean flux in the stored table, which the rule counts as bright enough, the others are too "
               f"faint; by G magnitude {bright} of the {len(dark)} would have enough light")
    else:
        answer = "no listed neighbour can do it"
        why = (f"all {len(near)} are fainter than the {num(100 * need, 3)} percent of the light of the star that are needed" if near
               else "Gaia lists no neighbour within 45 arcseconds")
    second = answer
    if answer == "cannot be decided" and not full and all(x[1] for x in dark):
        second = "cannot be excluded" if bright else "no listed neighbour can do it"
    r.put("neighbour_check", answer), r.put("neighbour_check_reason", why), r.put("neighbour_check_with_magnitudes", second)


# ---------------------------------------------------------------- report and recalculation

VALUE = {"period": "report_period_d", "period_err": "report_period_error_d", "interval": "report_interval_d", "t0_err": "report_event_error_d",
         "duration": "report_duration_d", "depth": "report_depth_gaia_percent", "depth_full": "report_depth_full_percent",
         "rise": "report_rise_percent", "events": "report_events", "false_alarm": "report_false_alarm"}


def middle(v):
    return (v["low"] + v["high"]) / 2


def report_cells(r, doc, zero):
    """The form that the reading model filled. Only values that passed the check program are used."""
    x, values, refused = doc["fields"], doc["values"], {}
    for e in doc["errors"]:
        refused[e.split(":")[0]] = clean(e.split(":", 1)[-1])
    lost = lambda k: f"refused by the check, {refused[k]}" if k in refused else "not given in the report"
    text = lambda k: clean((x[k] or {}).get("text"))
    r.put("report_status", "read, some values refused" if doc["errors"] else "read and checked")
    r.put("report_finding", clean(x["finding"])), r.put("report_kind", x["kind"])
    r.put("report_extras", ", ".join(x["extras"]), "none named")
    for c, k in (("report_confidence", "confidence"), ("report_period_status", "period_status")):
        r.put(c, (x[k] or {}).get("level", ""), lost(k))
    for c, k in (("report_cause", "cause_first"), ("report_second_cause", "cause_second"), ("report_weakest_point", "weakest_point"),
                 ("report_next_step", "next_step"), ("report_would_confirm", "would_confirm"), ("report_would_contradict", "would_contradict")):
        r.put(c, text(k), lost(k))
    notes = []
    for k, c in VALUE.items():
        v = values.get(k)
        r.put(c, num(middle(v)) if v else "", lost(k))
        notes += [f"{c}: range {num(v['low'])} to {num(v['high'])}"] if v and v["low"] != v["high"] else []
        how = "from the last digits in brackets" if v and v["how"] == "bracket" else v["how"] if v else ""
        notes += [f"{c}: {how}"] if how and k != "duration" else []
    t = values.get("t0")
    at = zero + middle(t) if t else None
    r.put("report_event_bjd_tdb", f"{at:.5f}" if t else "", lost("t0")), r.put("report_event_utc", utc(at) if t else "", lost("t0"))
    notes += [f"report_event_bjd_tdb: range of {num(t['high'] - t['low'])} days"] if t and t["low"] != t["high"] else []
    r.put("report_duration_kind", (values["duration"]["how"] or "not stated") if "duration" in values else "", lost("duration"))
    r.put("report_telescopes", ", ".join(x["surveys"]), "none named")
    r.put("report_number_notes", "; ".join(notes), "nothing to note")
    r.put("report_check_notes", clean("; ".join(doc["errors"])), "nothing refused")


def same_claim(claim, v):
    """Was the recalculation made with the numbers that stand in the form now?"""
    p, t, d = (middle(v[k]) for k in ("period", "t0", "duration"))
    return (abs(float(claim["period_d"]) / p - 1) <= 1e-4 and abs(float(claim["duration_d"]) / d - 1) <= .1
            and abs(float(claim["t0"]) - t) <= .1 * d)


def brightening(v):
    """True when the report gives a brightening and no depth. recheck_dimming.py looks for dimmings only."""
    return "rise" in v and not {"depth", "depth_full"} & v.keys()


def too_wide(v):
    """True when the dark phase lasts half the period or longer. recheck_dimming.py needs a star that is bright most of the time."""
    return {"period", "duration"} <= v.keys() and middle(v["duration"]) >= middle(v["period"]) / 2


def stored_result(star, v, folders):
    """Result of recheck_dimming.py for the numbers that stand in the form now, or None and why there is none."""
    missing = [w for k, w in (("period", "period"), ("t0", "time"), ("duration", "duration")) if k not in v]
    if missing:
        return None, "the report gives no " + " and no ".join(missing)
    if brightening(v):
        return None, "the report gives a brightening, our recalculation looks for dimmings only"
    if too_wide(v):
        return None, "the dark phase lasts half the period or longer, our recalculation looks for short dimmings only"
    how = "the recalculation has not been run for this star"
    for d in folders:
        place = d / f"{star:05d}"
        if (place / "out.csv").exists() and (place / "claims.csv").exists():
            if same_claim(table(place / "claims.csv", ";")[0], v):
                return table(place / "out.csv", ";")[0], ""
            how = "the numbers of the report were read again, the stored recalculation used other ones"
        elif (d / "runs.jsonl").exists():
            faults = [j["how"] for j in map(json.loads, open(d / "runs.jsonl")) if j["star"] == star and j["how"] != "ok"]
            how = "the recalculation stopped: " + clean(faults[-1]) if faults else how
    return None, how


def without_tess(r, star, v, folder):
    """The second recalculation, for dimmings longer than one day. Stands beside the first one and changes nothing."""
    o, how = stored_result(star, v, [folder])
    if o and "TESS" in o["surveys"]:
        raise ValueError(f"star {star}: the recalculation without TESS used TESS")
    if not o and "duration" in v and middle(v["duration"]) <= 1:
        how = "only for dimmings longer than one day"
    r.put("recheck_without_tess_result", o["verdict"] if o else "", how)
    r.put("recheck_without_tess_period_d", num(o["period_found"] or None) if o else "", "no period found again" if o else how)


def recalc_cells(r, star, v, folders):
    """Copies the result of recheck_dimming.py. Returns it, or None."""
    o, how = stored_result(star, v, folders)
    if o is None:
        r.put("recalc_result", "not done yet" if {"period", "t0", "duration"} <= v.keys() and not brightening(v) and not too_wide(v) else "not possible")
        r.put("recalc_reason", how)
        r.group("recalc_", "see recalc_reason")
        return None
    others = re.findall(r"([\w-]+) \S+ \(\S+ sigma, (\d+)\)", o["surveys"])
    others = [n for s, n in others if s != o["first_survey"] and int(n)]
    second = "yes" if o["verdict"] in ("confirmed", "seen in two surveys") else "no" if o["verdict"] == "seen in one survey" and others else "not possible"
    r.put("recalc_result", o["verdict"]), r.put("recalc_reason", clean(o["reason"])), r.put("recalc_second_telescope", second)
    for c, k, f in (("recalc_period_d", "period_found", 1), ("recalc_events", "n_events", 1), ("recalc_strength", "sigma", 1),
                    ("recalc_strength_without_best", "sigma_without_best_event", 1), ("recalc_depth_percent", "depth", 100),
                    ("recalc_depth_error_percent", "depth_err", 100), ("recalc_second_strength", "others_sigma", 1),
                    ("recalc_chance", "false_alarm", 1)):
        r[c] = num(float(o[k]) * f) if o[k] else ""
    for c, k in (("recalc_period_agrees", "agrees"), ("recalc_first_telescope", "first_survey"), ("recalc_all_telescopes", "surveys"),
                 ("recalc_note", "half_or_double")):
        r[c] = clean(o[k])
    r.group("recalc_", "not reached or nothing to note, see recalc_reason")
    return o


# ---------------------------------------------------------------- lists and works of others

VERSION = {"VSX": "copy of 2026-10-18", "VSX from Gaia DR3": "copy of 2026-10-18", "ASAS-SN": "II/366 of 2021", "ASAS-SN g": "Christy et al. 2023",
           "ATLAS": "DR1, 2018", "WISE": "Chen et al. 2018", "Kepler EB": "Kirk et al. 2016", "ZTF": "Chen et al. 2020",
           "ZTF suspected": "Chen et al. 2020", "OGLE": "copy of 2026-12-03", "GCVS": "copy of 2026-12-03", "ASAS-3": "II/264",
           "KELT": "Oelkers et al. 2018", "KELT rounded": "Oelkers et al. 2018", "TESS EB Prsa": "Prsa et al. 2022",
           "TESS EB Kostov new": "Kostov et al. 2025", "TESS EB Kostov known": "Kostov et al. 2025", "TESS Kostov unvetted": "Kostov et al. 2025",
           "SB9": "copy of 2026-12-03", "TOI KOI K2": "copy of 2026-12-03"}
WORD = {"ROTATION_MODULATION": "ROT", "LONG_PERIOD_VARIABLE": "LPV", "MIRA": "LPV", "SOLARLIKE": "SOLAR_LIKE", "RSCVN": "RS", "CEPII": "CW",
        "CBF": "EB", "CBH": "EB", "DBF": "EB", "DBH": "EB"}
SILENT = {"Kepler EB": "E", "TESS EB Prsa": "E", "TESS EB Kostov new": "E", "TESS EB Kostov known": "E", "KELT": "VAR", "KELT rounded": "VAR", "SB9": "SB"}
KIND = {"outburst": "brightening", "small body": "other", "measurement": "other", "undecided": "other"}


def entries(known):
    """Every stored list entry of one star: name, version, class as printed, periods, own star or open, vetted or not."""
    periods, out = {}, []
    for x in filter(None, known["listed_periods_d"].split(" | ")):
        name, p = x.rsplit("=", 1)
        periods.setdefault(name, []).append(p)
    for field in ("listed_classes", "unvetted_lists", "near_or_open_lists"):
        for x in filter(None, known[field].split(" | ")):
            name, rest = x.split("=", 1)
            code, _, kind = rest.partition(":")
            status = "self"
            if field == "near_or_open_lists":
                kind, _, status = kind.rpartition(":")
            version = name[5:8] if name.startswith("Gaia DR") else VERSION[name]
            out.append({"name": name, "version": version, "class": kind, "status": status, "vetted": code != "C",
                        "periods": periods.get(name, []) if status == "self" else []})
    return out


def list_rows(star, known, others):
    """Rows for novelty.py, by section 5 of TABLE_RULES.md."""
    rows = []
    for x in entries(known):
        if x["status"] == "neighbour":
            continue
        kind = SILENT.get(x["name"], "") if not x["class"] else "/".join(WORD.get(k.upper(), k) for k in x["class"].split("/"))
        weak = "no" if x["vetted"] else "yes"
        for p in [p for p in x["periods"] if float(p) > 0] or [""]:
            rows.append([star, x["name"], x["version"], "" if x["status"] == "open" else kind, p, weak])
    rows += [[star, clean(o["source"]), o["date"], "", "", "yes" if o["mark"] == "STAY" else "no"] for o in others if o["mark"] in ("MARK", "ASK", "STAY")]
    rows += [[star, clean(o["source"]), o["date"], *o["row"]] for o in others if o["mark"] == "NEW"]
    return rows


def works(folder, known):
    """What other teams wrote, by star: list of mark, source, says, date. The newest comparison wins."""
    out = {}
    for name in ("reported_finished_v3.csv", "reported_elsewhere_v6_final.csv", "reported_elsewhere_v5_final2.csv", "reported_elsewhere_v4.csv"):
        for x in table(folder / name):
            also = f"; also named by {x['other_sources']}" if x["other_sources"] else ""
            out.setdefault(int(x["number"]), [dict(mark=x["mark"], source=re.sub(r", stored match \w+", "", x["source"]), date=x["date"],
                                                   says=x["what_it_says"], more=also, third="third star" in x["note"] or "triple" in x["what_it_says"])])
    for x in table(folder / "reported_five_papers_v1.csv"):
        out.setdefault(int(x["number"]), []).append(dict(mark=x["mark"], source=x["paper"], date="read 2026-12-22", says=x["what_it_says"], more="", third=False))
    for x in table(folder / "newworks_20261223.csv") if (folder / "newworks_20261223.csv").exists() else []:
        out.setdefault(int(x["number"]), []).append(dict(mark="NEW", source=x["source"], date=x["date"], says=x["what_it_says"], more="", third=False,
                                                         row=(x["list_class"], x["period_d"], x["weak"]), effects=[e for e in (x.get("effects") or "").split("|") if e]))
    for n, k in known.items():
        if n not in out and k["pub_best"]:
            zenodo = [f"Zenodo {z[1:]}" for z in k["pub_sources"].split("|") if re.fullmatch(r"z\d+", z)]
            out[n] = [dict(mark="MARK" if k["pub_best"][0] in "123" else "STAY", source=", ".join(zenodo) or "public work found by number", date="2026-12-22",
                           says=k["pub_says"], more="", third=False)]
    return {n: [o for o in x if o["mark"] != "NONE"] for n, x in out.items()}


BASE = {"A": "in none of the compared lists and works", "B": "the lists have the star, but not this", "C": "same kind as in the list, and the same period where it gives one",
        "D": "another team described this effect", "E": "the lists or works say too little, or our own evidence is too weak"}


def novelty_all(rows, forms, checks, known, others, work):
    """Runs novelty.py over all stars with a form."""
    findings, lists, reports = [novelty.F_COLS], [novelty.L_COLS], [novelty.R_COLS]
    for n, doc in forms.items():
        x, v, o = doc["fields"], doc["values"], checks[n]
        kind = KIND.get(x["kind"], x["kind"])
        sure = o and o["verdict"] in ("confirmed", "seen in two surveys") and float(o["false_alarm"] or 1) <= .01
        clear = rows[n]["neighbour_check"] in ("no listed neighbour can do it", "this star")
        evidence = "weak" if x["kind"] == "measurement" or o and o["verdict"] == "not confirmed" else "yes" if sure and clear else "unchecked"
        findings.append([n, kind, rows[n]["report_period_d"], rows[n]["report_period_error_d"], ",".join(x["extras"]), evidence])
        lists += list_rows(n, known[n], others.get(n, []))
        for w in others.get(n, []):
            reports += [[n, w["source"], e] for e in w.get("effects", ())]
            if w["mark"] == "OUT":
                reports += [[n, w["source"], kind]] + ([[n, w["source"], "third body"]] if w["third"] else [])
    for name, data in (("findings", findings), ("lists", lists), ("reports", reports)):
        with open(work / f"novelty_{name}.csv", "w", encoding="utf-8", newline="") as h:
            csv.writer(h, delimiter=";", lineterminator="\n").writerows(data)
    out, _ = novelty.run(*(work / f"novelty_{x}.csv" for x in ("findings", "lists", "reports", "answers")), print_counts=False)
    return {int(x["star"]): x for x in out}


# ---------------------------------------------------------------- next dimming

WORDS = {"missing t0_bjd_tdb": "the report gives no time", "missing t0_err": "the report gives no error of the time",
         "missing period_err": "the report gives no error of the period", "missing period_d": "the report gives no period",
         "2*error >= period/4": "the error has grown too large by now", "missing duration_d": "no duration", "missing depth": "no depth"}


def next_cells(r, doc, o, zero, after):
    v = doc["values"]
    half = lambda k: (v[k]["high"] - v[k]["low"]) / 2 if k in v else 0
    error = lambda e, k: max(middle(v[e]), half(k)) if e in v else None
    why = ""
    if not o or o["verdict"] not in ("confirmed", "seen in two surveys", "seen in one survey") or o["agrees"] != "yes":
        why = "our recalculation does not support the period: " + r["recalc_result"]
    elif doc["fields"]["kind"] not in ("eclipsing", "small body", "dust"):
        why = f"{doc['fields']['kind']} keeps no strict clock"
    if why:
        r.put("next_dimming_quality", "not predictable"), r.put("next_dimming_reason", why)
        return r.group("next_", "see next_dimming_reason")
    depth = v.get("depth_full") or v.get("depth")
    star = dict(star=r["star"], evidence="periodic", t0_bjd_tdb=zero + middle(v["t0"]), t0_err=error("t0_err", "t0"), period_d=middle(v["period"]),
                period_err=error("period_err", "period"), duration_d=middle(v["duration"]), depth_percent=middle(depth) if depth else None)
    p = next_dimming.predict_star(star, next_dimming.utc_to_bjd(after), 1)[0]
    for c, k in (("next_dimming_utc", "centre_utc"), ("next_dimming_bjd_tdb", "centre_bjd"), ("next_window_start_utc", "window_start_utc"),
                 ("next_window_end_utc", "window_end_utc")):
        r[c] = p[k][:-1] if k == "centre_bjd" else p[k]
    r["next_dimming_error_d"] = num(p["error_d"], 4)
    r.put("next_dimming_quality", p["quality"])
    said = [WORDS.get(x, x) for x in p["reason"].split(", ") if x]
    r.put("next_dimming_reason", "; ".join(said + [f"clock of the report, recalculation: {o['verdict']}"] + ([clean(o["half_or_double"])] if o["half_or_double"] else [])))
    r.group("next_", "see next_dimming_reason")


# ---------------------------------------------------------------- all together

MODEL = {"claude-opus-5-6": "Claude Opus 5.6", "claude-opus-5-5": "Claude Opus 5.5", "gpt-6.3-astra": "GPT-6.3 Astra"}


def load(folder):
    """Facts of all stars by star number."""
    numbers = {x["key"]: int(x["number"]) for x in table(folder / "star_numbers.csv", ";")}
    known = {numbers[x["tkey"]]: x for x in table(folder / "stars46337_v2.csv") if x["tkey"] in numbers}
    payoff = {numbers[x["tkey"]]: x for x in table(folder / "payoff_v7.csv") if x["tkey"] in numbers}
    ids = {x["source_id"]: n for n, x in known.items()}
    old = {ids[x["source_id"]]: x for x in table(folder / "15_runlist_classes_v1.csv") if x["source_id"] in ids}
    basic = {int(x["star"]): x for x in table(folder / "basics.csv")}
    if any(basic[n]["source_id"] != x["source_id"] for n, x in known.items()):
        raise ValueError("Gaia names differ between the lists and the Gaia table")
    facts = {}
    for p in sorted(folder.glob("facts_*.json")):
        clock = json.loads((folder / p.name.replace("facts", "clock")).read_text())
        for key, f in json.loads(p.read_text()).items():
            at = clock[key][f["zero_row"]]
            if len(clock[key]) != len(f["times"]) or any(abs(a - at - t) > 1e-5 for a, t in zip(clock[key], f["times"])):
                raise ValueError(f"times of {key} do not fit its star file")
            facts[numbers[key]] = f | {"zero": at + 2400000.5}
    near = {x["star"]: x["near"] for x in map(json.loads, open(folder / "neighbours.jsonl"))}
    if not set(numbers.values()) == set(known) == set(old) == set(basic) == set(facts) == set(near):
        raise ValueError("the sources do not hold the same stars: " + str([len(x) for x in (numbers, known, old, basic, facts, near)]))
    return known, payoff, old, basic, facts, near


def extra(path, need):
    """Rows of another builder by star. The file may be missing, its columns may not."""
    if not path or not path.exists():
        return None
    rows = table(path)
    if rows and not set(need) <= rows[0].keys():
        raise ValueError(f"{path} lacks {set(need) - rows[0].keys()}")
    return {int(x["star"]): x for x in rows if x["star"]}


GUIDE = {"guide_group": "group", "guide_rank": "rank_in_group", "guide_reason": "reason", "guide_first_step": "what_to_do_first"}
CHANGE = {"v1_change": "status", "v1_old": "old_statement", "v1_new": "new_statement", "v1_change_reason": "reason", "v1_still_open": "still_open"}


def build(a):
    folder, work, columns = a.out / "in", a.out / "work", columns_of(HERE / "TABLE_COLUMNS.md")
    work.mkdir(exist_ok=True)
    known, payoff, old, basic, facts, near = load(folder)
    stars = sorted(known)
    if stars != list(range(1, a.count + 1)):
        raise ValueError(f"{len(stars)} stars, expected {a.count}")
    full = {int(x["rank"]): x for x in table(folder / "others/neighbour19.csv", ";")}
    zips = [json.loads(x) for x in open(folder / "provenance.jsonl")]
    by_text = {z[k]: z for z in zips for k in ("report", "original")}
    by_star = {z["star"]: z for z in sorted(zips, key=lambda z: (z["model"] == "claude-opus-5-6", z["utc"]))}
    texts = {int(p.stem): hashlib.sha256(p.read_bytes()).hexdigest() for p in a.reports.glob("[0-9]*.md")}
    raw = {}
    for d in a.forms[::-1]:
        raw |= {int(p.stem): json.loads(p.read_text(encoding="utf-8")) for p in d.glob("[0-9]*.json")}
    forms = {n: x for n, x in raw.items() if x["fields"] and x["fields"]["kind"]}
    guide, change, others = extra(a.guide, GUIDE.values()), extra(a.correction, CHANGE.values()), works(folder / "others", known)
    rows, checks = {}, {}
    for n in stars:
        r = rows[n] = Row(n)
        k, f = known[n], facts[n]
        r.put("source_id", k["source_id"]), r.put("gaia_name", "Gaia DR4 " + k["source_id"])
        star_cells(r, f, basic[n], old[n], k, payoff.get(n), near[n])
        neighbour_check(r, f, near[n], full.get(n))
        said = [f"{o['source']}: {o['says']}{o['more']}" for o in others.get(n, [])]
        r.put("other_teams", clean("; ".join(said)), "no hit in the works compared")
        done = n in texts or n in by_star
        r.put("examined", "yes" if done else "no")
        r["next_dimming_after"], r["novelty_compared_on"] = a.after, a.compared
        if not done:
            r["report_status"] = "not examined"
            for g in ("report_", "recalc_", "recheck_", "novelty", "next_", "analysis_"):
                r.group(g, "not examined one by one")
        else:
            z = by_text.get(texts[n]) if n in texts else by_star[n]
            r.put("analysis_model", MODEL[z["model"]] if z else "", "the report belongs to no stored ZIP")
            r.put("analysis_effort", z["effort"] if z else "", "the report belongs to no stored ZIP")
            r.put("analysis_date_utc", z["utc"][:10] if z else "", "the report belongs to no stored ZIP")
            r.put("analysis_infrared", ("yes" if z["infrared"] else "no") if z else "", "the report belongs to no stored ZIP")
            r.put("report_file", f"{n:05d}.md")
            if n in forms:
                report_cells(r, forms[n], f["zero"])
                checks[n] = recalc_cells(r, n, forms[n]["values"], a.recheck)
                without_tess(r, n, forms[n]["values"], a.recheck_no_tess)
                next_cells(r, forms[n], checks[n], f["zero"], a.after)
            else:
                r["report_status"] = "form refused" if n in raw else "finished, not read yet"
                for g in ("report_", "recalc_", "recheck_", "novelty", "next_"):
                    r.group(g, r["report_status"])
        for source, names, prefix in ((guide, GUIDE, "guide_"), (change, CHANGE, "v1_")):
            x = (source or {}).get(n)
            for c, name in names.items():
                r[c] = clean(x[name]) if x else ""
            r.group(prefix, "not built yet" if source is None else "nothing to say" if x else "examined one by one" if prefix == "guide_" and done
                    else "no entry in guide.csv" if prefix == "guide_" else "not one of the reviewed stars of release 1.0")
    answers = novelty_all(rows, forms, checks, known, others, work)
    for n, x in answers.items():
        r = rows[n]
        r.put("novelty", x["answer_letter"]), r.put("novelty_text", x["answer_text"])
        r.put("novelty_credit", clean(x["credit"]), "no other team with this very effect")
        r.put("novelty_reason", clean(BASE[x["answer_letter"]] + ("; " + x["note"] if x["note"] else "")))
    lines = [rows[n].finish(columns) for n in stars]
    unknown = {c for r in rows.values() for c in r} - set(columns)
    if unknown:
        raise ValueError(f"columns that TABLE_COLUMNS.md does not know: {unknown}")
    part = a.out / "stars_v2.part"
    with open(part, "w", encoding="utf-8", newline="") as h:
        csv.writer(h, lineterminator="\n").writerows([columns, *lines])
    part.rename(a.out / "stars_v2.csv")
    count = {c: sum(1 for x in lines if x[i]) for i, c in enumerate(columns)}
    sums = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in [RECHECK / "next_dimming.py"] + [HERE / x for x in ("build_table.py", "novelty.py",
            "TABLE_COLUMNS.md", "TABLE_RULES.md", "TABLE_RULES_ADDITION_1.md", "TABLE_RULES_ADDITION_2.md", "TABLE_RULES_ADDITION_3.md")] + [a.out / "stars_v2.csv"]}
    note = dict(built_utc=datetime.now(timezone.utc).isoformat(timespec="seconds"), stars=len(lines), columns=len(columns), arguments={k: str(v) for k, v in vars(a).items()},
                reports=len(texts), zips=len(zips), forms=len(raw), forms_used=len(forms), recalculations_used=sum(map(bool, checks.values())),
                without_tess_used=sum(bool(r.get("recheck_without_tess_result")) for r in rows.values()),
                guide=guide and len(guide), correction=change and len(change), neighbours_by_magnitude=dict(collections.Counter(f"{r['neighbour_check']} -> {r['neighbour_check_with_magnitudes']}" for r in rows.values())), filled=count, sha256=sums)
    (a.out / "stars_v2.json").write_text(json.dumps(note, indent=1))
    print({k: v for k, v in note.items() if k not in ("filled", "sha256", "arguments")})
    return rows


def selftest():
    """Six made-up stars through the whole program."""
    lines = lambda path, rows, d=",": csv.writer(open(path, "w", encoding="utf-8", newline=""), delimiter=d, lineterminator="\n").writerows(rows)
    grid = lambda path, rows, d=",": lines(path, [list(rows[0]), *[list(x.values()) for x in rows]], d)
    with tempfile.TemporaryDirectory() as t:
        t = Path(t)
        for d in ("in/others", "reports", "forms", "recheck/00001", "slow/00001"):
            (t / d).mkdir(parents=True)
        i = t / "in"
        grid(i / "star_numbers.csv", [dict(number=n, key=f"T{n}", card_sha256="") for n in range(1, 7)], ";")
        known = dict(match_class="0", listed_classes="", listed_periods_d="", unvetted_lists="", near_or_open_lists="", pub_best="", pub_sources="", pub_says="", in_1914="0")
        lists = {1: dict(match_class="E", listed_classes="VSX=E:EA | Gaia DR4 EB=E:EB", listed_periods_d="VSX=8.0 | Gaia DR4 EB=4.0"),
                 4: dict(match_class="N", near_or_open_lists="VSX=E:EA::open | VSX=V:L:neighbour"), 5: dict(match_class="V", listed_classes="Gaia DR4 rotation_modulation=V:rotation_modulation")}
        grid(i / "stars46337_v2.csv", [dict(tkey=f"T{n}", source_id=str(1000 + n), **(known | lists.get(n, {}))) for n in range(1, 7)])
        grid(i / "payoff_v7.csv", [dict(tkey=f"T{n}", payoff=n, gate_reason="", signs_text="x") for n in (1, 3, 4, 5, 6)])
        grid(i / "15_runlist_classes_v1.csv", [dict(source_id=str(1000 + n), candidate_class="TIER_B") for n in range(1, 7)])
        grid(i / "basics.csv", [dict(star=n, source_id=str(1000 + n), ra="10.5", dec="-3.25", ref_epoch="2017.5", phot_g_mean_mag="15.123", bp_rp="") for n in range(1, 7)])
        f = dict(zero_kind="primary", zero_row=1, times=[-10., 0., 5.], n_visits=3, n_marked=1, change=-.2, formal=.001, floor=.002, linked=True, q=[], bp_rp_0=1.1,
                 distance_model_pc=500., parallax_proxy_pc=None, parallax_snr=12., radius_solar=1., luminosity_solar=1., temperature_k=dict(xp=5000., rvs=5100.))
        facts = {f"T{n}": dict(f) for n in range(1, 7)}
        facts["T2"] |= dict(zero_kind="first_visit", zero_row=0, times=[0., 10., 15.], n_marked=0, distance_model_pc=None, temperature_k={})
        facts["T3"] |= dict(distance_model_pc=60000.)
        (i / "facts_00.json").write_text(json.dumps(facts))
        (i / "clock_00.json").write_text(json.dumps({k: [58000., 58010., 58015.] for k in facts}))
        near = {1: [[10., .05, True]], 3: [[2., .5, True]], 4: [[3., .01, False]], 5: []}
        (i / "neighbours.jsonl").write_text("".join(json.dumps(dict(star=n, known=True, near=near.get(n, []))) + "\n" for n in range(1, 7)))
        lines(i / "others/neighbour19.csv", [["rank", "class_version_1", "class_final"], [6, "cannot be decided", "this star"]], ";")
        head = ["number", "mark", "source", "date", "what_it_says", "note", "other_sources"]
        for name, rows in (("reported_finished_v3", [[6, "OUT", "Team X", "2026-12-01", "eclipses", "", ""], [5, "NONE"] + [""] * 5]), ("reported_elsewhere_v6_final", []),
                           ("reported_elsewhere_v5_final2", []), ("reported_elsewhere_v4", [])):
            lines(i / f"others/{name}.csv", [head, *rows])
        lines(i / "others/reported_five_papers_v1.csv", [["number", "mark", "paper", "what_it_says"]])
        for n in (1, 4, 5, 6):
            (t / f"reports/{n:05d}.md").write_text(f"report {n}")
        sha = lambda n: hashlib.sha256(f"report {n}".encode()).hexdigest()
        zips = [dict(zip=f"a/{n}", star=n, model=m, effort="high", infrared=True, utc="2026-12-22T10:00:00", report=sha(n), original="") for n, m in
                ((1, "gpt-6.3-astra"), (3, "claude-opus-5-6"), (4, "claude-opus-5-6"), (5, "claude-opus-5-6"), (6, "claude-opus-5-5"))]
        (i / "provenance.jsonl").write_text("".join(json.dumps(z) + "\n" for z in zips))
        say = lambda x: dict(text=x, quote="")
        form = dict(finding="It dims \u2014 often.", kind="eclipsing", extras=[], cause_first=say("a pair"), cause_second=None, weakest_point=say("few data"), confidence=dict(level="high"),
                    period_status=dict(level="confirmed"), next_step=say("spectrum"), would_confirm=None, would_contradict=None, surveys=["Gaia"], missing=[])
        v = lambda a, b=None, how="": dict(low=a, high=a if b is None else b, how=how)
        values = dict(period=v(4.0001), period_err=v(.0001), t0=v(.5), t0_err=v(.01), duration=v(.2, .3, "total"), depth=v(20))
        for n, fields, val, err in ((1, form, values, []), (4, form | dict(kind="measurement"), {}, ["rise: quote not in report"]), (5, form | dict(kind="dust"), values, []), (6, form, {}, [])):
            (t / f"forms/{n:05d}.json").write_text(json.dumps(dict(star=n, fields=fields, values=val, errors=err)))
        lines(t / "recheck/00001/claims.csv", [["star", "period_d", "period_err", "t0", "duration_d"], [1, 4.0001, .0001, .5, .25]], ";")
        o = dict(star=1, verdict="confirmed", reason="ok", first_survey="ASAS-SN", period_claimed=4, period_found=4.0002, agrees="yes", depth=.2, depth_err=.01, sigma=20, n_inside=50, n_events=9,
                 sigma_without_best_event=18, false_alarm=.0099, clock_error_at_others_d=.1, others_depth=.2, others_err=.01, others_sigma=20, others_n=3, half_or_double="",
                 surveys="ASAS-SN 0.2 (20 sigma, 50), Gaia 0.2 (20 sigma, 3)", dropped="")
        grid(t / "recheck/00001/out.csv", [o], ";")
        lines(t / "slow/00001/claims.csv", [["star", "period_d", "period_err", "t0", "duration_d"], [1, 4.0001, .0001, .5, .25]], ";")
        grid(t / "slow/00001/out.csv", [o | dict(verdict="undecided", period_found=8.0004)], ";")
        a = argparse.Namespace(count=6, out=t, forms=[t / "forms"], recheck=[t / "recheck"], recheck_no_tess=t / "slow", reports=t / "reports", guide=t / "none.csv", correction=t / "none.csv", after="2027-01-01", compared="2026-12-22")
        build(a)
        back = {int(x["star"]): x for x in table(t / "stars_v2.csv")}
        x = back[1]
        want = [(x["analysis_model"], "GPT-6.3 Astra"), (x["report_finding"], "It dims - often."), (x["report_duration_d"], "0.25"), (x["report_event_bjd_tdb"], "2458011.00000"),
                (x["neighbour_check"], "no listed neighbour can do it"), (x["recalc_second_telescope"], "yes"), (x["recalc_depth_percent"], "20"), (x["novelty"], "C"),
                (x["next_dimming_utc"][:4], "2027"), (x["next_dimming_quality"], "wide"), (x["gaia_change_percent"], "-20"), (x["gaia_event_utc"], "2017-09-13T23:58:51Z"),
                ("report_duration_d: range 0.2 to 0.3" in x["report_number_notes"], True), (x["temperature_other_k"], "5100"),
                (back[2]["examined"], "no"), ("report_*, recalc_*" in back[2]["missing_reason"], True), (back[2]["gaia_event_utc"], ""), (back[2]["neighbour_check"], "not possible"),
                (back[3]["report_status"], "finished, not read yet"), (back[3]["neighbour_check"], "cannot be excluded"), (back[3]["neighbour_nearest_bright_delta_g"], "0.753"), (back[2]["payoff_score"], ""), (back[3]["novelty"], ""),
                (back[4]["neighbour_check"], "cannot be decided"), ("by G magnitude 0 of the 1" in back[4]["neighbour_check_reason"], True), (back[4]["neighbours_without_flux"], "1"), (back[4]["novelty"], "E"), (back[4]["recalc_result"], "not possible"), (back[4]["report_status"], "read, some values refused"),
                (back[5]["recalc_result"], "not done yet"), (back[5]["novelty"], "B"), (back[5]["novelty_text"][-15:], "not checked yet"), (back[5]["other_teams"], ""),
                (back[6]["neighbour_check"], "this star"), (back[6]["novelty"], "D"), (back[6]["novelty_credit"], "Team X"), (back[6]["analysis_model"], "Claude Opus 5.5")]
        want += [(x["recheck_without_tess_result"], "undecided"), (x["recheck_without_tess_period_d"], "8.0004"), (x["recalc_result"], "confirmed"), (x["radius_solar"], "1"),
                 ("recheck_without_tess_result, recheck_without_tess_period_d: only for dimmings longer than one day" in back[5]["missing_reason"], True),
                 (back[3]["distance_pc"] + back[3]["radius_solar"], "60000"), ("distance_pc, radius_solar, luminosity_solar: the model distance is above" in back[3]["missing_reason"], True),
                 (back[4]["neighbour_check_with_magnitudes"], "no listed neighbour can do it"), (back[3]["neighbour_check_with_magnitudes"], "cannot be excluded")]
        for k, (got, right) in enumerate(want):
            assert got == right, (k, got, right)
        assert utc(2458011.0) == "2017-09-14T11:58:51Z" and num(.00001234) == "1.234e-05" and num(1332.0) == "1332" and num(float("nan")) == ""
        a.count = 7
        try:
            build(a)
            raise SystemExit("a missing star was not noticed")
        except ValueError:
            pass
    print("SELFTEST OK", len(want) + 5)

def arguments():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    s = p.add_subparsers(dest="what", required=True)
    b = s.add_parser("build")
    b.add_argument("out", type=Path), b.add_argument("--count", type=int, required=True)
    for x in ("--forms", "--recheck"):
        b.add_argument(x, type=Path, nargs="+", required=True)
    for x in ("--recheck-no-tess", "--reports", "--guide", "--correction"):
        b.add_argument(x, type=Path, required=True)
    for x in ("--after", "--compared"):
        b.add_argument(x, required=True)
    return p.parse_args()


if __name__ == "__main__":
    if sys.argv[1:] == ["--selftest"]:
        selftest()
    else:
        build(arguments())
