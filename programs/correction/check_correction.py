"""Second, independent check of correction.csv. Shares no code with build_correction.py.

python correction/check_correction.py CORRECTION.csv IN FORMS REPORTS --count N [--hand FILE] [--show]     or     --selftest
--count is the number of stars in the table, 1914 for release 1.0.
Works out the status of every star again from the raw files, tests the whole table, then compares 25 random rows
(seed 20261223) with their sources. --show prints these 25 rows for reading. Exit 1 when anything differs.
"""
import csv, json, random, re, sys
from collections import Counter
from pathlib import Path

SEED, SAMPLE = 20261223, 25
LISTED = "listed differently, not examined"  # CORRECTION_RULE_ADDITION_1.md
ALLOWED = {"stays", "corrected", "open", "withdrawn from the shortlist", LISTED}
WORDS = {"worth_closer_look": "worth a closer look", "ordinary_known_type": "ordinary known type",
         "artefact_or_noise": "artefact or noise", "unclear": "unclear"}
FORBIDDEN = ("discover", "new star", "novel")
# report class -> verdict for each old claim, typed from the table in CORRECTION_RULE.md
GRID = {"worth_closer_look": {"M": "corrected", "S": "corrected", "O": "stays", "X": "stays", "?": "stays"},
        "ordinary_known_type": {"M": "corrected", "S": "stays", "O": "stays", "X": "corrected", "?": "open"},
        "artefact_or_noise": {"M": "stays", "S": "corrected", "O": "corrected", "X": "corrected", "?": "open"},
        "": {"M": "corrected", "S": "stays", "O": "stays", "X": "stays", "?": "stays"}}


def load(path, sep=","):
    csv.field_size_limit(1 << 30)
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle, delimiter=sep))


def letters(text):
    return re.sub(r"[^a-z0-9]", "", (text or "").lower())


def claim_of(row):
    pair = {row["reader_a_verdict"], row["reader_b_verdict"]} - {"unclear"}
    return pair.pop() if len(pair) == 1 else ""


def readers_named(row):
    """E, V or empty: the kind of variable star in the words of the reader(s) with the label ordinary."""
    said = ""
    for who in ("reader_a", "reader_b"):
        if row[who + "_verdict"] == "ordinary_known_type":
            said += " " + row[who + "_feature"] + " " + row[who + "_reason"]
    said, hits = said.lower(), {"E": 0, "V": 0}
    for m in re.finditer(r"eclips|binary|spot|rotat|pulsat|modulat", said):
        ahead = said[max(0, m.start() - 40):m.start()]
        if not re.search(r"\b(no|not|without|nor|non)\b(\W+\w+){0,2}\W+$", ahead):
            hits["E" if m[0] in ("eclips", "binary") else "V"] += 1
    return "E" if hits["E"] and not hits["V"] else "V" if hits["V"] and not hits["E"] else ""


def expected(row, check, table, form):
    """Status by the rule. form: None, "unread" or the raw form."""
    kind_of_list, claim = table["match_class"], claim_of(row)
    listed = kind_of_list in "EV"
    old = row["novelty_status"]
    list_error = listed and old != "matched_known_or_published" and not (old == "generic_gaia_tag_only" and kind_of_list == "V" and table["layer"] != "VET")
    doubt, leaves = check["class"] in ("undecided", "check first"), False
    if form is None:
        problem = check["label_problem"]
        if doubt or problem == "overlooked":
            verdict = "open"
        elif problem == "too optimistic":
            verdict = LISTED if listed or table["pub_official_microlensing"] == "1" or table["pub_best"][:1] == "1" else "open"
        elif problem == "wrong kind":
            verdict = LISTED if listed else "open"
        else:
            verdict = "stays"
    elif form == "unread":
        verdict = "open"
    else:
        level = (form.get("confidence") or {}).get("level")
        sure = form["kind"] != "undecided" and level in ("very high", "high", "moderate")
        family = {"eclipsing": "E", "spots": "V", "pulsation": "V"}.get(form["kind"])
        plain_kind = family and not form.get("extras")
        letter = "?" if not sure else "M" if form["kind"] == "measurement" else "X" if not plain_kind else "S" if family == kind_of_list else "O"
        verdict, leaves = GRID[claim][letter], letter == "M"
        if letter in "SO" and claim == "ordinary_known_type" and readers_named(row) not in ("", family):
            verdict = "corrected"
        if letter == "?" and claim in ("", "worth_closer_look") and (doubt or form["kind"] == "measurement"):
            verdict = "open"
        if letter == "?" and claim == "artefact_or_noise" and form["kind"] == "measurement":
            verdict = "stays"
    if row["in_shortlist"] == "1" and (list_error or leaves):
        return "withdrawn from the shortlist"
    return "corrected" if list_error or check["credit_to"] else verdict


def problems_of(out, row, check, table, form, report):
    """Everything in one output row that its sources do not carry."""
    bad, new = [], out["new_statement"]
    if out["status"] != expected(row, check, table, form):
        bad.append(f"status, expected {expected(row, check, table, form)}")
    for who, name in (("reader_a_verdict", "Reader A: "), ("reader_b_verdict", "Reader B: ")):
        if name + WORDS[row[who]] + "." not in out["old_statement"]:
            bad.append("old label")
    if ("On the shortlist" in out["old_statement"]) != (row["in_shortlist"] == "1"):
        bad.append("shortlist")
    if (table["match_class"] in "EV") != ("Listed as variable" in new):
        bad.append("list sentence")
    if table["match_class"] in "EV":
        for name in re.findall(r"(?:^|; )([^;]+?) \((?:eclipsing|other|orbit)", check["all_lists_today"]):
            if name not in new:
                bad.append("list name " + name)
    if isinstance(form, dict):
        level = (form.get("confidence") or {}).get("level")
        pieces = re.split(r"[^\x00-\x7f]+", form["finding"])  # the builder writes special signs in plain letters
        if any(letters(p) not in letters(new) for p in pieces) and "The event points to" not in new:
            bad.append("finding")
        if form["kind"] != "undecided" and f"Confidence in the cause: {level or 'not stated'}." not in new:
            bad.append("confidence")
        quote = (form.get("cause_first") or {}).get("quote")
        if quote and letters(quote) not in letters(report):
            bad.append("quote not in the report")
    elif form is None and "Not examined one by one." not in new:
        bad.append("does not say that nobody examined it")
    if out["status"] == LISTED:
        if isinstance(form, dict) or "The old label is not replaced." not in new or not ("Listed as variable: " in new or "Named in a results list" in new):
            bad.append("list wording")
        if not out["still_open"] or "corrected" in new + out["reason"]:
            bad.append("list says too much")
    if form is None and check["label_problem"] in ("too optimistic", "wrong kind") and re.search("was too optimistic|replaces", out["reason"] + new):
        bad.append("label replaced without a report")
    if check["credit_to"] and "Another team names the star" not in new:
        bad.append("credit")
    if out["status"] == "open" and not (out["still_open"] and "Open: " in new):
        bad.append("open without what is open")
    if not (out["reason"] and out["source"] and out["old_statement"] and (out["star"] or out["star_missing_reason"])):
        bad.append("empty field")
    text = " ".join(v for k, v in out.items() if k != "release1_source_id")
    if any(w in text.lower() for w in FORBIDDEN):
        bad.append("forbidden word")
    if re.search(r"\d{15,}|[\u2013\u2014]", text):
        bad.append("long number or long dash")
    return bad


def main(argv):
    show, hand = "--show" in argv, argv[argv.index("--hand") + 1] if "--hand" in argv else None
    count = int(argv[argv.index("--count") + 1])
    table_path, folder, forms, reports = argv[0], Path(argv[1]), Path(argv[2]), Path(argv[3])
    out, old = load(table_path), {r["source_id"]: r for r in load(folder / "16_two_family_review_1914_v1.csv")}
    check = {r["star"]: r for r in load(folder / "recheck_1914_v1.csv", ";")}
    table = {r["source_id"]: r for r in load(folder / "stars46337_v2.csv")}
    number = {r["key"]: r["number"] for r in load(folder / "star_numbers.csv", ";")}
    by_hand = {r["star"]: {"kind": r["kind"], "extras": [x for x in r["extras"].split("; ") if x], "finding": r["finding"],
                           "confidence": {"level": r["confidence"]}} for r in (load(hand) if hand else [])}
    faults = []
    if len(out) != count or len({r["release1_source_id"] for r in out}) != count or len({r["star"] for r in out}) != count:
        faults.append(f"not {count} different stars")
    if {r["release1_source_id"] for r in out} != set(old):
        faults.append("other stars than in table 16")
    tally = Counter(r["status"] for r in out)
    if set(tally) - ALLOWED or sum(tally.values()) != count:
        faults.append("statuses do not add up")
    facts, bad_rows = {}, Counter()
    for r in out:
        key, star = r["release1_source_id"], r["star"]
        if number[table[key]["tkey"]] != star:
            faults.append(f"star {star}: wrong number")
        name, form, report = f"{int(star):05d}", None, ""
        if (reports / (name + ".md")).exists():
            report = (reports / (name + ".md")).read_text(encoding="utf-8")
            stored = json.loads((forms / (name + ".json")).read_text(encoding="utf-8")) if (forms / (name + ".json")).exists() else {}
            form = stored["fields"] if stored.get("accepted") else by_hand.get(star, "unread")
        facts[star] = (r, old[key], check[star], table[key], form, report)
        for p in problems_of(*facts[star]):
            bad_rows[p.split(",")[0]] += 1
            if sum(bad_rows.values()) <= 12:
                print("star", star, p)
    sample = random.Random(SEED).sample(sorted(facts, key=int), min(SAMPLE, count))
    good = sum(not problems_of(*facts[s]) for s in sample)
    print("rows", len(out), "statuses", dict(tally), "sum", sum(tally.values()))
    print("rows with a problem by kind:", dict(bad_rows) or "none")
    print("whole table:", faults or "no fault")
    print(f"random rows equal to their sources: {good} of {len(sample)}, stars", " ".join(sample))
    if show:
        for s in sample:
            r, o, c, t, form, report = facts[s]
            print(f"\n== {s} | {r['status']}\n OLD {r['old_statement']}\n NEW {r['new_statement']}\n WHY {r['reason']}\n SRC {r['source']}")
            print(" raw:", c["class"], "|", c["label_problem"], "|", c["missing_check"], "|", t["match_class"], t["layer"], t["listed_classes"][:90])
            if isinstance(form, dict):
                print(" form:", form["kind"], form["extras"], "| report says:", ((form.get("cause_first") or {}).get("quote") or "")[:260])
    return 1 if faults or bad_rows else 0


def selftest():
    row = {"reader_a_verdict": "worth_closer_look", "reader_b_verdict": "unclear", "novelty_status": "unmatched_all_checked", "in_shortlist": "1"}
    check = {"class": "stays", "label_problem": "", "credit_to": "", "all_lists_today": "OGLE (eclipsing or transit)"}
    none = {"match_class": "0", "layer": "NONE", "pub_official_microlensing": "0", "pub_best": ""}
    ogle = {**none, "match_class": "E", "layer": "VET"}
    form = {"kind": "measurement", "extras": [], "finding": "A jump", "confidence": {"level": "high"}}
    good = {"star": "7", "star_missing_reason": "", "status": "stays", "reason": "r", "source": "s", "still_open": "", "release1_source_id": "1",
            "old_statement": "Reader A: worth a closer look. Reader B: unclear. On the shortlist of 575.", "new_statement": "Not examined one by one."}
    ordinary = {**row, "reader_a_verdict": "ordinary_known_type", "reader_a_feature": "spots", "reader_a_reason": "not an eclipse", "in_shortlist": "0"}
    tests = [expected(row, check, none, None) == "stays", expected(row, check, ogle, None) == "withdrawn from the shortlist",
             expected(row, check, none, form) == "withdrawn from the shortlist", expected(row, {**check, "class": "check first"}, none, None) == "open",
             expected(row, check, none, "unread") == "open", expected(ordinary, check, none, {**form, "kind": "eclipsing"}) == "corrected",
             expected(ordinary, check, none, {**form, "kind": "spots"}) == "stays", readers_named(ordinary) == "V",
             expected({**row, "in_shortlist": "0"}, {**check, "label_problem": "too optimistic"}, none, None) == "open",
             expected({**row, "in_shortlist": "0", "novelty_status": "matched_known_or_published"}, {**check, "label_problem": "too optimistic"}, ogle, None) == LISTED,
             expected({**row, "in_shortlist": "0"}, {**check, "label_problem": "wrong kind"}, ogle, None) == "corrected",
             problems_of(good, row, check, none, None, "") == [], problems_of({**good, "status": "open"}, row, check, none, None, "") != [],
             "forbidden word" in problems_of({**good, "reason": "a discovery"}, row, check, none, None, ""),
             "list sentence" in problems_of(good, row, check, ogle, None, ""),
             "finding" not in problems_of({**good, "new_statement": "e about 0.6 in G"}, row, check, none, {**form, "finding": "e \u2248 0.6 in G"}, ""),
             "finding" in problems_of({**good, "new_statement": "e about 0.6 in G"}, row, check, none, {**form, "finding": "e \u2248 0.7 in G"}, "")]
    print(f"{sum(tests)} of {len(tests)} tests passed")
    return 0 if all(tests) else 1


if __name__ == "__main__":
    sys.exit(selftest() if sys.argv[1:] == ["--selftest"] else main(sys.argv[1:]))
