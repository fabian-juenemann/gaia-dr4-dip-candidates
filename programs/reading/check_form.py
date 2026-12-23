"""Check a filled form (read_report_prompt.txt) against its report and turn the numbers into days and percent.

check_form.py REPORT.md ANSWER.json OUT.json | --selftest
A number survives only if its quote stands in the report word for word and holds the printed value.
"""
import copy, json, re, sys
from pathlib import Path

KINDS = {"eclipsing", "small body", "dust", "gas disc", "spots", "pulsation", "outburst", "measurement", "other", "undecided"}
EXTRAS = {"third body", "changing depth", "extra event", "second pair"}
SURVEYS = {"Gaia", "ASAS-SN", "ZTF", "TESS", "NEOWISE", "ATLAS"}
HOW = {"total", "half depth", "at least", "at most", "about", ""}
CONFIDENCE = {"very high", "high", "moderate", "low", "not stated"}
PERIOD_STATUS = {"confirmed", "possible", "none"}
TIMES = {"d": 1, "day": 1, "days": 1, "h": 1 / 24, "hour": 1 / 24, "hours": 1 / 24, "min": 1 / 1440, "minutes": 1 / 1440,
         "month": 30.44, "months": 30.44, "week": 7, "weeks": 7, "yr": 365.25, "year": 365.25, "years": 365.25}
SHARE = {"percent": 1, "%": 1, "ppt": .1, "fraction": 100}
NAMES = {"period", "period_err", "interval", "t0", "t0_err", "duration", "depth", "depth_full", "rise", "events", "false_alarm"}
KEYS = {"star", "finding", "kind", "extras", "cause_first", "cause_second", "weakest_point",
        "confidence", "period_status", "next_step", "would_confirm", "would_contradict",
        "numbers", "surveys", "missing"}
CHARS = str.maketrans("\u00a0\u2009\u202f\u2018\u2019\u2032\u201c\u201d\u2212\u2010\u2011\u2012\u2013\u2014\u00d7|",
                      "   '''" + '""' + "------x ", "*_`")
POWER = str.maketrans("\u207b\u2070\u00b9\u00b2\u00b3\u2074\u2075\u2076\u2077\u2078\u2079", "-0123456789")
NUM = r"\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?|\.\d+"
WORDS = {w: i for i, w in enumerate(
    "one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty".split(), 1)}
ONE = re.compile(rf"(?:({NUM})\s*x\s*)?10\^\{{?(-?\d+)\}}?|({NUM})(?:e([+-]?\d+))?", re.I)


def norm(s):
    s = re.sub("10([\u207b\u2070\u00b9\u00b2\u00b3\u2074-\u2079]+)", lambda m: "10^" + m[1].translate(POWER), s)
    return " ".join(s.translate(CHARS).split())


def numbers(s):
    """All numbers of a printed value with their text. A minus before the first one counts, one between two is a range."""
    out = []
    for m in ONE.finditer(s):
        if m[2] is not None:
            v = float((m[1] or "1").replace(",", "")) * 10 ** int(m[2])
        else:
            v = float(m[3].replace(",", "")) * 10 ** int(m[4] or 0)
        before = s[:m.start()].rstrip()
        out.append((-v if before.endswith("-") and not re.search(r"\d\s*%?\s*-$", before) else v, m[0]))
    return out


def asymmetric(s):
    """True for an asymmetric error such as +0.005/-0.004 after norm()."""
    ms = list(ONE.finditer(s))
    if len(ms) != 2:
        return False
    a, b = s[:ms[0].start()].strip(), s[ms[0].end():ms[1].start()].strip()
    return {a, b[-1:]} == {"+", "-"} and b[:-1].strip() in ("", "/", ",")


def number(it, rep, period):
    """(low, high) in days, percent or as printed, or a reason why the number does not count."""
    q, name, unit = norm(it["quote"]), it["name"], it["unit"].strip().lower()
    if len(it["quote"]) < 15 or len(q) < 8 or q not in rep:   # the bars of a table row count, norm takes them out
        return "quote not in report"
    val = norm(it["value"])
    word = val.lower()
    if name == "events" and word not in WORDS and not re.search(rf"(?<![\d.,]){re.escape(word)}(?![\d.,]*\d)", q):   # the report writes "two events", the form says 2
        if word == "1" and re.search(r"\b(once|single|only event)\b", q, re.I):
            return 1, 1
        word = next((w for w, i in WORDS.items() if str(i) == word and re.search(rf"\b{w}\b", q, re.I)), word)
    got = [(WORDS[w], w) for w in re.split(r" (?:to|or) ", word) if w in WORDS] if set(re.split(r" (?:to|or) ", word)) <= WORDS.keys() else numbers(val)
    if not 1 <= len(got) <= 2:
        return "not one number or one range"
    for _, text in got:
        if not re.search(r"(?<![\d.])(?<!\d,)" + re.escape(text) + r"(?![\d^]|\.\d|,\d)", q, re.I) or text in WORDS and not re.search(rf"\b{text}\b", q, re.I):
            return "value not in quote"
    v = [x for x, _ in got]
    if name in ("period_err", "t0_err") and asymmetric(val):
        v = [max(abs(x) for x in v)]
    if name in ("depth", "depth_full", "rise"):
        v = [abs(x) for x in v]
        if unit == "mag":
            v = [100 * (1 - 10 ** (-.4 * x)) if name != "rise" else 100 * (10 ** (.4 * x) - 1) for x in v]
        elif unit in SHARE:
            v = [x * SHARE[unit] for x in v]
        else:
            return "unknown unit"
        if name != "rise" and max(v) > 100:
            return "depth above 100 percent"
    elif name == "events":
        if unit in TIMES or unit in SHARE or unit == "mag":   # a word like eclipses or cycles is fine
            return "unknown unit"
        if not all(1 <= x <= 100000 and x == int(x) for x in v):
            return "must be a whole number from 1 to 100000"
        v = [int(x) for x in v]
    elif name == "false_alarm":
        v = [x * SHARE.get(unit, 100) / 100 for x in v]   # a share of 1, also when percent is printed
        if max(v) > 1:
            return "chance above 1"
    else:
        if unit == "cycle" and period and name == "duration":
            v = [x * period for x in v]
        elif unit in TIMES:
            v = [x * TIMES[unit] for x in v]
        elif not (unit == "" and name in ("t0", "t0_err")):
            return "unknown unit"
    if name not in ("t0", "t0_err") and min(v) < 0 or name in ("period", "interval", "duration", "depth", "depth_full", "rise") and min(v) == 0:
        return "must be positive"
    return min(v), max(v)


def bracket(it, factor):
    """6.501938(9) means an error of 0.000009. The last digits of the value carry it."""
    text = norm(it["value"])
    m = re.search(r"(?<![\d.])" + re.escape(text) + r"\s?\((\d{1,3})\)", norm(it["quote"]))
    return int(m[1]) * 10 ** -len(text.partition(".")[2]) * factor if m else None


def layout(a):
    if not isinstance(a, dict) or a.keys() != KEYS:
        return "keys"
    block = lambda b: isinstance(b, dict) and b.keys() == {"text", "quote"} and all(isinstance(x, str) for x in b.values())
    level = lambda b, ok: isinstance(b, dict) and b.keys() == {"level", "quote"} and all(isinstance(x, str) for x in b.values()) and b["level"] in ok
    words = lambda x, ok=None: isinstance(x, list) and all(isinstance(y, str) and (ok is None or y in ok) for y in x)
    item = lambda x: (isinstance(x, dict) and x.keys() == {"name", "value", "unit", "how", "quote"}
                      and all(isinstance(y, str) for y in x.values()) and x["name"] in NAMES and x["how"] in HOW)
    for name, ok in (("star", isinstance(a["star"], str) and a["star"].strip()), ("kind", a["kind"] in KINDS if isinstance(a["kind"], str) else False),
                     ("finding", isinstance(a["finding"], str) and 0 < len(a["finding"]) <= 330), ("extras", words(a["extras"], EXTRAS)),
                     ("surveys", words(a["surveys"], SURVEYS)), ("missing", words(a["missing"])), ("cause_first", block(a["cause_first"])),
                     ("weakest_point", block(a["weakest_point"])), ("cause_second", a["cause_second"] is None or block(a["cause_second"])),
                     ("confidence", level(a["confidence"], CONFIDENCE)), ("period_status", level(a["period_status"], PERIOD_STATUS)),
                     ("next_step", a["next_step"] is None or block(a["next_step"])),
                     ("would_confirm", a["would_confirm"] is None or block(a["would_confirm"])),
                     ("would_contradict", a["would_contradict"] is None or block(a["would_contradict"])),
                     ("numbers", isinstance(a["numbers"], list) and all(map(item, a["numbers"])))):
        if not ok:
            return name
    if len({x["name"] for x in a["numbers"]}) != len(a["numbers"]):
        return "a name twice"
    return "long number" if re.search(r"\d{12,}", json.dumps(a, ensure_ascii=False)) else ""


def check(report, form):
    bad = layout(form)
    if bad:
        return {"star": form.get("star") if isinstance(form, dict) else None, "accepted": False, "errors": ["layout: " + bad], "fields": None, "values": {}}
    rep, f, errors, values = norm(report), copy.deepcopy(form), [], {}
    for k in ("cause_first", "cause_second", "weakest_point", "next_step", "would_confirm", "would_contradict"):
        if f[k] and (len(f[k]["quote"]) < 15 or len(norm(f[k]["quote"])) < 8 or norm(f[k]["quote"]) not in rep):
            errors.append(k + ": quote not in report")
            f[k] = None
    for k, empty in (("confidence", "not stated"), ("period_status", "none")):
        q = f[k]["quote"]
        if not (q == "" and f[k]["level"] == empty) and (len(q) < 15 or len(norm(q)) < 8 or norm(q) not in rep):
            errors.append(k + ": quote not in report")
            f[k] = None
    for it in sorted(f["numbers"], key=lambda x: x["name"] != "period"):
        r = number(it, rep, values.get("period", {}).get("high"))
        if isinstance(r, str):
            errors.append(f"{it['name']}: {r}")
        else:
            values[it["name"]] = {"low": r[0], "high": r[1], "how": it["how"]}
    for it in f["numbers"]:
        if it["name"] in ("period", "t0") and it["name"] in values and it["name"] + "_err" not in values:
            e = bracket(it, TIMES.get(it["unit"].strip().lower(), 1))
            if e:
                values[it["name"] + "_err"] = {"low": e, "high": e, "how": "bracket"}
    p = values.get("period")
    if p and "duration" in values and values["duration"]["low"] >= p["high"]:
        errors.append("duration: not shorter than the period")
        del values["duration"]
    if p and "period_err" in values and values["period_err"]["low"] >= p["low"]:
        errors.append("period_err: not smaller than the period")
        del values["period_err"]
    if p and "interval" in values and values["interval"]["low"] > 1.01 * p["high"]:
        errors.append("interval: larger than 1.01 times period")
        del values["interval"]
    if "depth" in values and "depth_full" in values and values["depth_full"]["high"] < 0.7 * values["depth"]["low"]:
        errors.append("depth_full: smaller than 0.7 times depth")
        del values["depth_full"]
    ps = f["period_status"]
    if ps and (ps["level"] == "none") == bool(p):
        errors.append("period_status: none with period" if p else "period_status: without period")
        f["period_status"] = None
    for s in [s for s in f["surveys"] if re.sub(r"\W", "", s.lower()) not in re.sub(r"[\s-]", "", rep.lower())]:   # also asassn.1
        errors.append("surveys: " + s + " not in report")
        f["surveys"].remove(s)
    return {"star": f["star"], "accepted": True, "errors": errors, "fields": f, "values": values}


def selftest():
    rep = ("# Invented star\n**Gaia** and TESS show eclipses every **14.500 \u00b1 0.002 d**. One eclipse lasts about 6.3 h in total.\n"
           "| A, marked | 0.000 | G \u22121.92 / \u22121.82 % |\n| B | 7.2 | 238 ppt |\nThe fade took 86\u2013125 d, the dips reach \u221211% to \u221217%.\n"
           "The formal error is ~10\u207b\u2076 d and the chance is 1.2 \u00d7 10^-3 in all. The loss of flux is 0.238 in g. It lasts 0.2 of a cycle.\n"
           "It lost the disc over about three years. It lost the stone disc over about three years.\n"
           "The clock is 6.501938(9) \u00d7 n days, by chance in 1.2 % of all cases.\n"
           "The alarm sits at t = \u221235.0 d. Spots are the second choice here.\n"
           "Consecutive dips sit 7.25 d apart, though another gap is 15.0 d. The fitted full depth is 25 percent, never 10 percent.\n"
           "At least fourteen separate dimmings were seen, at most 120 in all, not 100001.\n"
           "We have high confidence in an eclipsing pair. A period of 14.500 d is possible.\n"
           "Next, take a spectrum at minimum. Deep radial velocity shifts would confirm a binary, flat velocities would favour dust.\n"
           "Uncertainties are +0.005/-0.004 d on the period and +0.003/\u22120.007 d on t0.\n")
    base = dict(star="1", finding="Eclipses.", kind="eclipsing", extras=[], surveys=["Gaia", "TESS"], missing=[], cause_second=None,
                cause_first=dict(text="pair", quote="Gaia and TESS show eclipses every"), weakest_point=dict(text="x", quote="Spots are the second choice"),
                confidence=dict(level="not stated", quote=""), period_status=dict(level="none", quote=""),
                next_step=None, would_confirm=None, would_contradict=None, numbers=[])
    n = lambda name, value, unit, quote, how="": dict(name=name, value=value, unit=unit, how=how, quote=quote)
    per = n("period", "14.500", "d", "eclipses every **14.500 \u00b1 0.002 d**")
    ps_ok = dict(level="confirmed", quote="eclipses every **14.500 \u00b1 0.002 d**")
    one = lambda *x, first=(): check(rep, {**base, **({"period_status": ps_ok} if x[0] == "period" or any(y["name"] == "period" for y in first) else {}), "numbers": [*first, n(*x)]})
    near = lambda r, name, lo, hi: name in r["values"] and abs(r["values"][name]["low"] - lo) < 1e-6 and abs(r["values"][name]["high"] - hi) < 1e-6
    no = lambda r, name: r["accepted"] and name not in r["values"] and bool(r["errors"])
    ok = lambda r: r["accepted"] and not r["errors"]
    bad_field = lambda r, k: r["accepted"] and r["fields"][k] is None and bool(r["errors"])
    cases = {
        "period": near(check(rep, {**base, "period_status": ps_ok, "numbers": [per]}), "period", 14.5, 14.5),
        "hours": near(one("duration", "6.3", "h", "One eclipse lasts about 6.3 h in total"), "duration", .2625, .2625),
        "ppt": near(one("depth", "238", "ppt", "| B | 7.2 | 238 ppt |"), "depth", 23.8, 23.8),
        "fraction": near(one("depth", "0.238", "fraction", "The loss of flux is 0.238 in g"), "depth", 23.8, 23.8),
        "negative table row": near(one("depth", "\u22121.92", "percent", "| A, marked | 0.000 | G \u22121.92 / \u22121.82 % |"), "depth", 1.92, 1.92),
        "range": near(one("duration", "86\u2013125", "d", "The fade took 86\u2013125 d, the dips"), "duration", 86, 125),
        "negative range": near(one("depth", "\u221211% to \u221217%", "percent", "the dips reach \u221211% to \u221217%."), "depth", 11, 17),
        "power": near(one("period_err", "10\u207b\u2076", "d", "The formal error is ~10\u207b\u2076 d and"), "period_err", 1e-6, 1e-6),
        "times power": near(one("false_alarm", "1.2 \u00d7 10^-3", "", "the chance is 1.2 \u00d7 10^-3 in all"), "false_alarm", .0012, .0012),
        "cycle": near(one("duration", "0.2", "cycle", "It lasts 0.2 of a cycle", first=[per]), "duration", 2.9, 2.9),
        "cycle without period": no(one("duration", "0.2", "cycle", "It lasts 0.2 of a cycle"), "duration"),
        "negative time": near(one("t0", "\u221235.0", "d", "The alarm sits at t = \u221235.0 d"), "t0", -35, -35),
        "part of a number": no(one("period", "4.500", "d", "eclipses every **14.500 \u00b1 0.002 d**"), "period"),
        "cut number": no(one("period", "14", "d", "eclipses every **14.500 \u00b1 0.002 d**"), "period"),
        "bracket": near(one("period", "6.501938", "d", "The clock is 6.501938(9) \u00d7 n days"), "period_err", 9e-6, 9e-6),
        "chance in percent": near(one("false_alarm", "1.2", "percent", "by chance in 1.2 % of all cases"), "false_alarm", .012, .012),
        "chance above 1": no(one("false_alarm", "1.2", "", "by chance in 1.2 % of all cases"), "false_alarm"),
        "number word": near(one("duration", "three", "yr", "It lost the disc over about three years"), "duration", 1095.75, 1095.75),
        "part of a word": no(one("duration", "one", "yr", "It lost the stone disc over about three"), "duration"),
        "invented quote": no(one("period", "14.5", "d", "a period of 14.5 d was found"), "period"),
        "wrong unit": no(one("duration", "6.3", "percent", "One eclipse lasts about 6.3 h in total"), "duration"),
        "too deep": no(one("depth", "238", "percent", "| B | 7.2 | 238 ppt |"), "depth"),
        "longer than period": no(one("duration", "86\u2013125", "d", "The fade took 86\u2013125 d, the dips", first=[per]), "duration"),
        "twice": not check(rep, {**base, "numbers": [per, per]})["accepted"],
        "kind": not check(rep, {**base, "kind": "comet"})["accepted"],
        "key": not check(rep, {**base, "x": 1})["accepted"],
        "identifier": not check(rep, {**base, "finding": "123456" + "7890123"})["accepted"],
        "survey": check(rep, {**base, "surveys": ["Gaia", "ATLAS"]})["fields"]["surveys"] == ["Gaia"],
        "cause": check(rep, {**base, "cause_first": dict(text="x", quote="never printed anywhere")})["fields"]["cause_first"] is None,
        "interval": near(one("interval", "7.25", "d", "Consecutive dips sit 7.25 d apart", first=[per]), "interval", 7.25, 7.25),
        "interval unit": no(one("interval", "7.25", "percent", "Consecutive dips sit 7.25 d apart"), "interval"),
        "interval too large": no(one("interval", "15.0", "d", "though another gap is 15.0 d.", first=[per]), "interval"),
        "depth_full": near(one("depth_full", "25", "percent", "The fitted full depth is 25 percent", first=[n("depth", "238", "ppt", "| B | 7.2 | 238 ppt |")]), "depth_full", 25, 25),
        "depth_full too deep": no(one("depth_full", "238", "percent", "| B | 7.2 | 238 ppt |"), "depth_full"),
        "depth_full too small": no(one("depth_full", "10", "percent", "The fitted full depth is 25 percent, never 10 percent.", first=[n("depth", "238", "ppt", "| B | 7.2 | 238 ppt |")]), "depth_full"),
        "events word": one("events", "fourteen", "", "At least fourteen separate dimmings were seen", "at least")["values"].get("events") == {"low": 14, "high": 14, "how": "at least"},
        "events count": one("events", "120", "", "separate dimmings were seen, at most 120 in all", "at most")["values"].get("events") == {"low": 120, "high": 120, "how": "at most"},
        "events digit for word": one("events", "14", "", "At least fourteen separate dimmings were seen", "at least")["values"].get("events") == {"low": 14, "high": 14, "how": "at least"},
        "events other word": no(one("events", "13", "", "At least fourteen separate dimmings were seen"), "events"),
        "range in words": near((lambda t: check(t, {**base, "numbers": [n("duration", "four to five", "h", "It probably lasts four to five hours in total.")]}))(rep + " It probably lasts four to five hours in total."), "duration", 4 / 24, 5 / 24),
        "events once": (lambda t: check(t, {**base, "numbers": [n("events", "1", "", "The star faded once by two percent")]})["values"].get("events"))(rep + " The star faded once by two percent.") == {"low": 1, "high": 1, "how": ""},
        "events with a word as unit": one("events", "120", "eclipses", "separate dimmings were seen, at most 120 in all")["values"].get("events", {}).get("low") == 120,
        "events part of a number": no(one("events", "12", "", "separate dimmings were seen, at most 120 in all"), "events"),
        "survey spelled asassn": check(rep + " See asassn.1 at day 3.", {**base, "surveys": ["ASAS-SN"]})["errors"] == [] and check(rep.replace("ASAS-SN", ""), {**base, "surveys": ["ASAS-SN"]})["errors"] != [],
        "events unit": no(one("events", "120", "d", "separate dimmings were seen, at most 120 in all"), "events"),
        "events decimal": no(one("events", "6.3", "", "One eclipse lasts about 6.3 h in total"), "events"),
        "events too large": no(one("events", "100001", "", "at most 120 in all, not 100001."), "events"),
        "confidence": ok(check(rep, {**base, "confidence": dict(level="high", quote="We have high confidence in an eclipsing pair.")})),
        "confidence level": not check(rep, {**base, "confidence": dict(level="certain", quote="We have high confidence in an eclipsing pair.")})["accepted"],
        "confidence empty quote": bad_field(check(rep, {**base, "confidence": dict(level="high", quote="")}), "confidence"),
        "period_status possible": ok(check(rep, {**base, "period_status": dict(level="possible", quote="A period of 14.500 d is possible."), "numbers": [per]})),
        "period_status level": not check(rep, {**base, "period_status": dict(level="likely", quote="A period of 14.500 d is possible."), "numbers": [per]})["accepted"],
        "period_status quote": bad_field(check(rep, {**base, "period_status": dict(level="confirmed", quote="invented period status quote"), "numbers": [per]}), "period_status"),
        "followup": ok(check(rep, {**base, "next_step": dict(text="spectrum", quote="Next, take a spectrum at minimum."),
                                   "would_confirm": dict(text="rv", quote="Deep radial velocity shifts would confirm a binary"),
                                   "would_contradict": dict(text="dust", quote="flat velocities would favour dust.")})),
        "followup bad quote": bad_field(check(rep, {**base, "next_step": dict(text="spectrum", quote="never printed in this report")}), "next_step"),
        "missing new key": not check(rep, {k: v for k, v in base.items() if k != "would_contradict"})["accepted"],
        "status none with period": bad_field(check(rep, {**base, "numbers": [per]}), "period_status"),
        "status without period": bad_field(check(rep, {**base, "period_status": ps_ok}), "period_status"),
        "asym err": near(one("period_err", "+0.005/-0.004", "d", "Uncertainties are +0.005/-0.004 d on the period"), "period_err", .005, .005),
        "asym err unicode": near(one("t0_err", "+0.003/\u22120.007", "d", "and +0.003/\u22120.007 d on t0."), "t0_err", .007, .007),
        "asym err bad": no(one("period_err", "+0.005/-0.009", "d", "Uncertainties are +0.005/-0.004 d on the period"), "period_err"),
    }
    wrong = [k for k, v in cases.items() if not v]
    print("SELFTEST", "FAIL " + ", ".join(wrong) if wrong else f"OK {len(cases)}")
    return bool(wrong)


if __name__ == "__main__":
    if sys.argv[1:] == ["--selftest"]:
        sys.exit(selftest())
    report, answer, out = map(Path, sys.argv[1:])
    result = check(report.read_text(encoding="utf-8"), json.loads(answer.read_text(encoding="utf-8")))
    out.write_text(json.dumps(result, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    sys.exit(not result["accepted"])
