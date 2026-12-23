"""Build the correction of the 1,914 stars of release 1.0, one row per star, by CORRECTION_RULE.md
and CORRECTION_RULE_ADDITION_1.md.

python correction/build_correction.py IN FORMS REPORTS OUT --sums FILE [--hand FILE]     or     --selftest
IN       folder with the four stored inputs (names in FILES)
--sums   SHA-256 of the four inputs, in the form of sha256sum. The program stops if one differs. INPUT_SHA256.txt beside this
         file holds those of the release. The files themselves are private, INPUT.md describes them.
FORMS    one JSON per star read from its report (NNNNN.json), REPORTS the reports themselves (NNNNN.md)
OUT      gets correction.csv, counts.json and CORRECTION_TEXT.md. Run it again when more forms are there.
--hand   CSV star,kind,extras,confidence,finding for reports without a form, read by hand
A missing value stays empty and its reason stands in the row. The program prints counts only.
"""
import argparse, collections, csv, hashlib, json, os, re, sys
from pathlib import Path

FILES = ("16_two_family_review_1914_v1.csv", "recheck_1914_v1.csv", "star_numbers.csv", "stars46337_v2.csv")
WHOLE = 1914      # the text for readers speaks about the whole table of release 1.0, so it is written for that one only
OUT_COLUMNS = ["star", "star_missing_reason", "release1_source_id", "status", "old_statement", "new_statement",
               "reason", "source", "examined_one_by_one", "still_open"]
LISTED = "listed differently, not examined"
STATUSES = ["stays", "corrected", "open", "withdrawn from the shortlist", LISTED]
LABEL = {"worth_closer_look": "worth a closer look", "ordinary_known_type": "ordinary known type",
         "artefact_or_noise": "artefact or noise", "unclear": "unclear"}
OLD_LIST = {"unmatched_all_checked": "in none of the checked lists", "simbad_star_only": "only a plain star in SIMBAD",
            "generic_gaia_tag_only": "only a general Gaia tag", "matched_known_or_published": "known or published"}
FAMILY = {"eclipsing": "E", "spots": "V", "pulsation": "V"}
KIND = {"eclipsing": "an eclipse by another star", "small body": "a crossing by a dark, perhaps small body",
        "dust": "crossing dust", "gas disc": "a gas disc of the star", "spots": "spots or rotation",
        "pulsation": "pulsation", "outburst": "an outburst", "measurement": "a measurement effect or a neighbour in the image",
        "other": "another cause", "undecided": "no preferred cause"}
EXTRA = {"third body": "a likely third body", "extra event": "an extra event", "second pair": "a second eclipsing pair"}
FIRM = {"very high", "high", "moderate"}
BANNED = re.compile(r"\b(discover\w*|new star\w*|first)\b", re.I)
LISTS = {"ASAS-SN g": "ASAS-SN", "ZTF": "ZTF (Chen 2020)", "TESS EB Kostov new": "TESS eclipsing binary list",
         "TESS EB Kostov known": "TESS eclipsing binary list", "TESS EB Prsa": "TESS eclipsing binary list",
         "Kepler EB": "Kepler eclipsing binary list", "TOI KOI K2": "planet candidate lists",
         "VSX from Gaia DR3": "VSX copy of Gaia DR3"}
CHECKS = {"second telescope": "no second telescope shows the event",
          "look at the flagged visits": "the flagged Gaia visits need a look",
          "neighbour check": "a neighbour star has not been ruled out as the source"}
WRONG = {"too_optimistic": "too optimistic", "overlooked": "overlooked something", "other_kind": "another kind of variable star",
         "real_after_all": "finds a real event", "measurement": "names a measurement effect", "listed": "a list names the star as variable",
         "credit": "did not name this other team"}
TEXT = """# Correction of release 1.0

Release 1.0 judged 1,914 stars with two AI models that saw only a picture of the Gaia brightness curve. We went through every entry again. {examined} stars now have their own report, written by one AI from the data of Gaia and other telescopes. The others were compared with lists of variable stars.

| Result | Stars |
| --- | ---: |
| Stays | {stays} |
| Corrected | {corrected} |
| Listed differently, not examined | {listed_differently} |
| Open | {open} |
| Withdrawn from the shortlist of 575 | {withdrawn} |

**What was wrong.** By their reports, {too_optimistic} labels were too optimistic and {kind_wrong} missed something or named the wrong kind. {listed} stars stood in lists that release 1.0 did not name. A star can count twice.

**Listed differently, not examined.** Lists speak against the old label, but no report has tested it. We first called these corrected. Reports then confirmed only 9 of 18 such cases (now {held} of {tested}), so we took that back.

**How it came about.** The models saw no other telescope and no list. We compared more lists only later.

**Known variable stars.** Of all {stars} stars in our search, {listed_all} stand in lists of variable stars, {not_listed} do not. For release 1.0 we had counted {then} as unlisted. {then_listed} of them are listed after all, {then_gaia} only in Gaia's own tables.

**Please keep in mind.** AI and programs did this, no astronomer checked it. A star in no list may still be known.
"""
KNOWN_THEN = {"dr4_binary_any", "period", "vsx_run", "also_reported", "historical"}


def plain(text):
    """Typographic characters to plain ones, no long dashes."""
    text = re.sub("\\s*\u2014\\s*", ", ", text)
    for a, b in {"\u2013": "-", "\u2212": "-", "\u2010": "-", "\u2011": "-", "\u00d7": "x", "\u2248": "about ", "\u00b1": "+/-",
                 "\u2019": "'", "\u2018": "'", "\u201c": '"', "\u201d": '"', "\u00a0": " ", "\u202f": " ", "\u2009": " "}.items():
        text = text.replace(a, b)
    return " ".join(text.replace("**", "").split())


def named_family(text):
    """Which family the readers named: E for eclipse or binary, V for spots, rotation, pulsation, "" for both or none."""
    text, no = text.lower(), r"(?:\b(?:no|not|without|nor|non)\b(?:\W+\w+){0,2}\W+)$"
    says = lambda words: any(not re.search(no, text[max(0, m.start() - 40):m.start()]) for m in re.finditer(words, text))
    pair, spots = says(r"eclips|binary"), says(r"spot|rotat|pulsat|modulat")
    return "E" if pair and not spots else "V" if spots and not pair else ""


def common_claim(a, b):
    """The label both readers gave, or the label of one when the other said unclear. Otherwise empty."""
    if a == b:
        return "" if a == "unclear" else a
    return b if a == "unclear" else a if b == "unclear" else ""


def list_names(classes):
    """"Gaia DR4 class=E:ECL | VSX=V:RS" becomes "VSX (other variable); Gaia DR4 (eclipsing or transiting)"."""
    found = {}
    for part in classes.split(" | "):
        name, _, what = part.partition("=")
        if name:
            for release in ("Gaia DR3", "Gaia DR4"):
                name = release if name.startswith(release) else name
            found.setdefault(LISTS.get(name, name), set()).add(
                {"E": "eclipsing or transiting", "V": "other variable", "O": "orbit"}.get(what[:1], "listed"))
    order = sorted(found, key=lambda n: (n.startswith("Gaia"), n))
    return "; ".join(f"{n} ({' and '.join(sorted(found[n]))})" for n in order)


def answer(report):
    """What the report says about the event, in the four classes of the rule."""
    if report["kind"] == "undecided" or report["confidence"] not in FIRM:
        return "no firm cause"
    if report["kind"] == "measurement":
        return "measurement"
    return "ordinary" if report["kind"] in FAMILY and not report["extras"] else "other"


def judge_with_report(claim, report, star, doubt):
    """Section 4, table for stars with a report. Returns verdict and reason."""
    says, kind = answer(report), KIND[report["kind"]]
    old = LABEL.get(claim, "")
    if says == "no firm cause":
        if claim in ("ordinary_known_type", "artefact_or_noise"):
            if claim == "artefact_or_noise" and report["kind"] == "measurement":
                return "stays", "The report leans to a measurement effect, as the old label did."
            return "open", f'The old label was "{old}", the report finds no firm cause.'
        if doubt or report["kind"] == "measurement":
            return "open", "The report finds no firm cause and an earlier doubt remains."
        return "stays", "The report finds no firm cause and does not contradict the old label."
    if says == "measurement":
        if claim == "artefact_or_noise":
            return "stays", "The report agrees with the old label."
        return "corrected", "The report names a measurement effect or a neighbour in the image as the cause, not this star."
    if claim == "artefact_or_noise":
        return "corrected", f'The old label was "{old}", the report finds a real event: {kind}.'
    if claim == "worth_closer_look":
        if says == "ordinary" and star["match_class"] == FAMILY[report["kind"]]:
            return "corrected", f'The old label "{old}" was too optimistic: the report finds {kind}, and lists name the star as such a variable.'
        return "stays", "The report does not contradict the old label and adds a cause."
    if claim == "ordinary_known_type":
        if says == "other":
            extra = f" with {' and '.join(EXTRA.get(x, x) for x in report['extras'])}" if report["extras"] else ""
            return "corrected", f'The old label "{old}" overlooked something: the report finds {kind}{extra}.'
        named = named_family(star["ordinary_text"])
        if named and named != FAMILY[report["kind"]]:
            return "corrected", f"The readers named another kind of variable star, the report finds {kind}."
        return "stays", "The report agrees with the old label."
    return "stays", "The two readers made no common claim, the report adds a cause."


def judge_without_report(star):
    """Section 4, table for stars without a report. Returns verdict, reason and what is open."""
    listed, problem = star["match_class"] in ("E", "V"), star["label_problem"]
    named_elsewhere = star["lens"] or star["dimming_list"]
    cause = "whether the listed variation causes the event"
    hint = star["proposed_wording"].split(": ", 1)[-1]
    if star["recheck"] == "undecided":
        missing = "; ".join(CHECKS[c] for c in star["missing_check"].split("; "))
        return "open", "The stored data do not settle the event.", missing
    if star["recheck"] == "check first":
        what = "a neighbour star" if "neighbour" in star["check_first_reason"] else "a measurement effect"
        return "open", f"A program check suspects {what}. Its rule failed a test on finished stars, so nothing is concluded.", f"whether {what} causes the event"
    if problem == "too optimistic":
        if listed or named_elsewhere:
            return LISTED, "Others already name this star, which may explain the event. No report has tested this, so the old label is not replaced.", cause
        return "open", "A program check found the old label too optimistic, but no list backs it.", "a look at this star"
    if problem == "wrong kind":
        if listed:
            return LISTED, "The lists give another kind than the two readers did. No report has tested this, so the old label is not replaced.", cause
        return "open", f"A program check points to another kind ({hint}), but no list backs it.", "a look at this star"
    if problem == "overlooked":
        return "open", f"A program check found a hint that the old label missed something ({hint}). A hint is no finding.", "a look at this star"
    return "stays", "Nothing in the lists contradicts the old statement.", ""


def judge(star, report):
    """One output row. report: None = no report, "unread" = report without a form, else the form as a dict."""
    a, b = star["reader_a"], star["reader_b"]
    claim, listed = common_claim(a, b), star["match_class"] in ("E", "V")
    listed_wrong = listed and (star["novelty_status"] in ("unmatched_all_checked", "simbad_star_only") or
                               star["novelty_status"] == "generic_gaia_tag_only" and (star["match_class"] == "E" or star["layer"] == "VET"))
    doubt = star["recheck"] in ("undecided", "check first")
    old = f"Two AI models read the Gaia curve. Reader A: {LABEL[a]}. Reader B: {LABEL[b]}. Catalogue check: {OLD_LIST[star['novelty_status']]}."
    old += " A later check of the picture called it an artefact." if star["pixel"] == "ARTEFACT" else ""
    old += " On the shortlist of 575." if star["shortlist"] else ""
    left, source = "", ["release 1.0 table 16"]
    if report is None:
        verdict, reason, left = judge_without_report(star)
        new = ["Not examined one by one."]
        if verdict == LISTED:
            new.append("The lists may explain the event." if star["label_problem"] == "too optimistic" else "The lists give another kind than the two readers did.")
            new.append("The old label is not replaced.")
            if not listed:
                known = ", ".join("Zenodo " + z for z in re.findall(r"z(\d{8})", star["pub_sources"])) or "its name is missing in our records"
                new.append(f"Named in a results list of another team ({known}).")
        elif verdict == "stays":
            new.append("The old statement on the event stays.")
        source += ["recheck of 22 December 2026"] if verdict != "stays" else []
    elif report == "unread":
        verdict, reason, left = "open", "Report not read yet.", "the report of this star has to be read"
        new, source = ["A report exists."], source + [f"report {star['star']:05d}"]
    else:
        verdict, reason = judge_with_report(claim, report, star, doubt)
        finding = plain(report["finding"] or "")
        if not finding or BANNED.search(finding):
            finding = f"The event points to {KIND[report['kind']]}."
        sure = report["confidence"] or "not stated"
        new = ["One AI examined this star: " + finding.rstrip(".") + ".",
               "The report prefers no cause." if report["kind"] == "undecided" else f"Confidence in the cause: {sure}."]
        source += [f"report {star['star']:05d}, " + ("read by hand" if report.get("hand") else "form read by Neon")]
        if verdict == "open":
            left = "the cause of the event"
        elif "neighbour" in star["missing_check"] + star["check_first_reason"] and report["kind"] != "measurement":
            left = CHECKS["neighbour check"]
    names, reasons = list_names(star["listed_classes"]), [reason]
    if listed:
        new.append(f"Listed as variable: {names}.")
    elif star["match_class"] == "0" and star["novelty_status"] != "matched_known_or_published":
        new.append("In none of the lists compared on 22 December 2026.")
    elif star["match_class"] == "0":
        new.append("In none of the variable star lists compared on 22 December 2026. Release 1.0 found it in SIMBAD, a paper or another list.")
    else:
        new.append("Only in an unvetted candidate list." if star["match_class"] == "C" else "Only near another listed star.")
    source.append("star lists of 22 December 2026" + (f": {names}" if listed else ""))
    if listed_wrong:
        reasons.append(f'The catalogue check said "{OLD_LIST[star["novelty_status"]]}", but a list names the star as variable.')
    if star["credit_to"]:
        where = star["credit_to"].split(": ", 1)[1]
        kind = "dimming search" if star["credit_to"].startswith("dimming") else "list of eclipses, transits or orbits"
        name = "its name is missing in our records" if "source key" in where else where
        new.append(f"Another team names the star in a {kind} ({name}).")
        reasons.append("Release 1.0 did not name this other team.")
        source.append(name if name != where else where)
    report_says_no = isinstance(report, dict) and answer(report) == "measurement"
    if star["shortlist"] and (listed_wrong or report_says_no):
        status = "withdrawn from the shortlist"
        reasons.append("It no longer meets the condition of the shortlist." if listed_wrong else "A measurement effect does not belong on the shortlist.")
        new.append("No longer on the shortlist, still in the table.")
    elif verdict == "corrected" or listed_wrong or star["credit_to"]:
        status = "corrected"
    else:
        status = verdict
    if left:
        new.append(f"Open: {left}.")
    return {"star": star["star"] or "", "star_missing_reason": "" if star["star"] else "this star has no number of ours",
            "release1_source_id": star["source_id"], "status": status, "old_statement": old, "new_statement": " ".join(new),
            "reason": " ".join(reasons), "source": "; ".join(source),
            "examined_one_by_one": "no" if report is None else "report not read yet" if report == "unread" else "yes", "still_open": left}


def rows(path, delimiter=","):
    csv.field_size_limit(10 ** 9)
    with open(path, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f, delimiter=delimiter))


def star_facts(t16, check, table, number):
    """The fields of one star that the rule needs, from the three stored tables."""
    ordinary = " ".join(t16[f"reader_{r}_{f}"] for r in "ab" for f in ("feature", "reason")
                        if t16[f"reader_{r}_verdict"] == "ordinary_known_type")
    return {"star": number, "source_id": t16["source_id"], "reader_a": t16["reader_a_verdict"], "reader_b": t16["reader_b_verdict"],
            "ordinary_text": ordinary, "novelty_status": t16["novelty_status"], "shortlist": t16["in_shortlist"] == "1",
            "pixel": t16["pixel_audit_verdict"], "recheck": check["class"], "label_problem": check["label_problem"],
            "proposed_wording": check["proposed_wording"], "missing_check": check["missing_check"],
            "check_first_reason": check["check_first_reason"], "credit_to": check["credit_to"],
            "match_class": table["match_class"], "layer": table["layer"], "listed_classes": table["listed_classes"],
            "lens": table["pub_official_microlensing"] == "1", "dimming_list": table["pub_best"].startswith("1 "),
            "pub_sources": table["pub_sources"]}


def read_reports(forms, reports, hand):
    """Star number to its form. "unread" when the report has neither an accepted form nor a hand reading."""
    by_hand = {}
    for r in rows(hand) if hand else []:
        by_hand[int(r["star"])] = {"kind": r["kind"], "extras": [x for x in r["extras"].split("; ") if x],
                                   "confidence": r["confidence"], "finding": r["finding"], "hand": True}
    out = {}
    for name in sorted(os.listdir(reports)):
        if not re.fullmatch(r"\d{5}\.md", name):
            continue
        n, path = int(name[:5]), Path(forms) / (name[:5] + ".json")
        d = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        f = d.get("fields") or {}
        if d.get("accepted") and f.get("kind"):
            out[n] = {"kind": f["kind"], "extras": f.get("extras") or [], "finding": f.get("finding"),
                      "confidence": (f.get("confidence") or {}).get("level")}
        else:
            out[n] = by_hand.get(n, "unread")
        if isinstance(out[n], dict) and out[n]["kind"] not in KIND:
            raise ValueError(f"star {n}: unknown kind")
    return out


def known_counts(table):
    """Known variable stars among all stars of the table, and what became of those counted as unknown for release 1.0."""
    listed = [r for r in table if r["match_class"] in ("E", "V")]
    then = [r for r in table if not set(r["triage_known_tags"].split(";")) & KNOWN_THEN]
    return {"stars": len(table), "listed": len(listed), "listed_eclipsing": sum(r["match_class"] == "E" for r in listed),
            "listed_other": sum(r["match_class"] == "V" for r in listed), "not_listed": len(table) - len(listed),
            "not_listed_only_unvetted": sum(r["match_class"] == "C" for r in table),
            "not_listed_only_near": sum(r["match_class"] == "N" for r in table), "in_none": sum(r["match_class"] == "0" for r in table),
            "listed_only_by_gaia": sum(r["layer"] == "GAIA" for r in listed), "unknown_for_release_1": len(then),
            "of_these_listed_now": sum(r["match_class"] in ("E", "V") for r in then),
            "of_these_only_by_gaia": sum(r["match_class"] in ("E", "V") and r["layer"] == "GAIA" for r in then),
            "known_then_not_listed_now": sum(r["match_class"] not in ("E", "V") for r in table if set(r["triage_known_tags"].split(";")) & KNOWN_THEN)}


def reader_text(counts):
    """The short text for readers. Every number comes from the counts."""
    status, wrong, known = counts["status"], counts["what_was_wrong"], counts["known_variables"]
    text = TEXT.format(**{k: f"{v:,}" for k, v in {
        "examined": counts["examined_one_by_one"].get("yes", 0), "stays": status.get("stays", 0), "corrected": status.get("corrected", 0),
        "open": status.get("open", 0), "listed_differently": status.get(LISTED, 0), "withdrawn": status.get(STATUSES[3], 0), "too_optimistic": wrong["too_optimistic"],
        "kind_wrong": counts["missed_or_other_kind"], "listed": wrong["listed"],
        "held": counts["list_corrections_tested"]["held"], "tested": counts["list_corrections_tested"]["tested"], "stars": known["stars"], "listed_all": known["listed"],
        "not_listed": known["not_listed"], "then": known["unknown_for_release_1"], "then_listed": known["of_these_listed_now"],
        "then_gaia": known["of_these_only_by_gaia"]}.items()})
    if len(re.findall(r"[A-Za-z0-9][\w,'.-]*", text)) > 250:
        raise ValueError("text too long")
    return text


def build(folder, forms, reports, out, hand, sums):
    folder, out = Path(folder), Path(out)
    wanted = {name.strip().lstrip("*"): code for code, _, name in (x.partition(" ") for x in Path(sums).read_text(encoding="utf-8").splitlines() if x)}
    for name in FILES:
        want = wanted.get(name)
        if hashlib.sha256((folder / name).read_bytes()).hexdigest() != want:
            sys.exit(f"wrong input: {name}")
    key = {r["number"]: r["key"] for r in rows(folder / "star_numbers.csv", ";")}
    table = rows(folder / "stars46337_v2.csv")
    by_key, by_id = {r["tkey"]: r for r in table}, {r["source_id"]: r for r in table}
    check = {by_key[key[r["star"]]]["source_id"]: r for r in rows(folder / "recheck_1914_v1.csv", ";")}
    texts, result, before, tested = read_reports(forms, reports, hand), [], [], []
    for t in rows(folder / "16_two_family_review_1914_v1.csv"):
        c = check[t["source_id"]]
        star = star_facts(t, c, by_id[t["source_id"]], int(c["star"]))
        result.append(judge(star, texts.get(star["star"])))
        alone = judge(star, None)
        before.append((c["class"], c["proposed_wording"] != "", alone["status"]))
        if isinstance(texts.get(star["star"]), dict) and judge_without_report(star)[0] == LISTED:
            tested.append(any(WRONG[k] in result[-1]["reason"] for k in WRONG if k not in ("listed", "credit")))
    order = sorted(range(len(result)), key=lambda i: result[i]["star"])
    count = lambda items: dict(sorted(collections.Counter(items).items()))
    counts = {"rows": len(result), "status": count(r["status"] for r in result),
              "examined_one_by_one": count(r["examined_one_by_one"] for r in result),
              "status_by_examined": count(f"{r['examined_one_by_one']} | {r['status']}" for r in result),
              "recheck_classes": count(b[0] for b in before), "recheck_with_proposal": sum(b[1] for b in before),
              "recheck_to_status": count(f"{b[0]} | {r['status']}" for b, r in zip(before, result)),
              "examined_stars_lists_alone_against_report": count(f"{b[2]} | {r['status']}" for b, r in zip(before, result) if r["examined_one_by_one"] == "yes"),
              "list_corrections_tested": {"tested": len(tested), "held": sum(tested)},
              "shortlist": count(r["status"] for r in result if "On the shortlist" in r["old_statement"]),
              "what_was_wrong": {code: sum(words in r["reason"] and r["status"] in (STATUSES[1], STATUSES[3]) for r in result) for code, words in WRONG.items()},
              "known_variables": known_counts(table),
              "input_sha256": {name: wanted[name] for name in FILES}}
    missed = [WRONG[k] for k in ("overlooked", "other_kind", "real_after_all", "measurement")]
    counts["missed_or_other_kind"] = sum(any(w in r["reason"] for w in missed) for r in result if r["status"] in (STATUSES[1], STATUSES[3]))
    out.mkdir(parents=True, exist_ok=True)
    with open(out / "correction.tmp", "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, OUT_COLUMNS, lineterminator="\n")
        w.writeheader()
        w.writerows(result[i] for i in order)
    os.replace(out / "correction.tmp", out / "correction.csv")
    counts["correction_sha256"] = hashlib.sha256((out / "correction.csv").read_bytes()).hexdigest()
    if len(result) == WHOLE:
        (out / "CORRECTION_TEXT.md").write_text(reader_text(counts), encoding="utf-8", newline="\n")
    else:
        print(f"{len(result)} stars and not {WHOLE}, so the text for readers is not written.")
    (out / "counts.json").write_text(json.dumps(counts, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(counts, indent=1))
    if counts["examined_one_by_one"].get("report not read yet"):
        print("NOT FINAL: some reports have no form yet. Run again later.")


def selftest():
    base = {"star": 7, "source_id": "1", "reader_a": "worth_closer_look", "reader_b": "unclear", "ordinary_text": "",
            "novelty_status": "unmatched_all_checked", "shortlist": False, "pixel": "", "recheck": "stays", "label_problem": "",
            "proposed_wording": "", "missing_check": "", "check_first_reason": "", "credit_to": "", "match_class": "0",
            "layer": "NONE", "listed_classes": "", "lens": False, "dimming_list": False, "pub_sources": ""}
    rep = {"kind": "eclipsing", "extras": [], "confidence": "high", "finding": "Two eclipses \u2014 seen by Gaia"}
    go = lambda s=None, r=None: judge({**base, **(s or {})}, {**rep, **r} if isinstance(r, dict) else r)
    E = {"match_class": "E", "layer": "VET", "listed_classes": "OGLE=E:ECL"}
    ordinary = {"reader_a": "ordinary_known_type", "ordinary_text": "typical spot modulation"}
    fix = lambda problem, **more: {"recheck": "stays but correct", "label_problem": problem, "proposed_wording": "hint: x", **more}
    tests = {
        "stays without report": go()["status"] == "stays",
        "listed now": go(E)["status"] == "corrected" and "OGLE (eclipsing or transiting)" in go(E)["new_statement"],
        "listed on shortlist": go({**E, "shortlist": True})["status"] == "withdrawn from the shortlist",
        "gaia tag stays": go({"novelty_status": "generic_gaia_tag_only", "match_class": "V", "layer": "GAIA", "listed_classes": "Gaia DR4 class=V:X"})["status"] == "stays",
        "suspicious never leaves": go({"recheck": "check first", "check_first_reason": "may be light of a neighbour", "shortlist": True})["status"] == "open",
        "undecided": "no second telescope" in go({"recheck": "undecided", "missing_check": "second telescope"})["new_statement"],
        "hint is no upgrade": go(fix("overlooked"))["status"] == "open",
        "optimistic needs a list": go(fix("too optimistic"))["status"] == "open" and go(fix("too optimistic", novelty_status="matched_known_or_published", **E))["status"] == LISTED,
        "list does not replace a label": "The old label is not replaced." in go(fix("wrong kind", novelty_status="matched_known_or_published", **E))["new_statement"],
        "list entry stays corrected": go(fix("too optimistic", **E))["status"] == "corrected" and go(fix("too optimistic", **E))["still_open"] != "",
        "list is named": "Zenodo 12345678" in go(fix("too optimistic", dimming_list=True, pub_sources="p1|z12345678"))["new_statement"],
        "wrong kind needs a list": go(fix("wrong kind"))["status"] == "open",
        "measurement on shortlist": go({"shortlist": True}, {"kind": "measurement"})["status"] == "withdrawn from the shortlist",
        "unsure measurement": go({"shortlist": True}, {"kind": "measurement", "confidence": "low"})["status"] == "open",
        "report settles a doubt": go({"recheck": "undecided", "missing_check": "second telescope"}, {})["status"] == "stays",
        "neighbour stays named": go({"recheck": "undecided", "missing_check": "neighbour check"}, {})["still_open"] != "",
        "doubt without cause": go({"recheck": "undecided", "missing_check": "second telescope"}, {"kind": "undecided"})["status"] == "open",
        "same family as list": go({**E, "novelty_status": "matched_known_or_published"}, {})["status"] == "corrected",
        "extra is not explained": go({**E, "novelty_status": "matched_known_or_published"}, {"extras": ["third body"]})["status"] == "stays",
        "ordinary overlooked": go(ordinary, {"kind": "dust"})["status"] == "corrected",
        "ordinary other family": go(ordinary, {})["status"] == "corrected",
        "ordinary same family": go(ordinary, {"kind": "spots"})["status"] == "stays",
        "ordinary no cause": go(ordinary, {"confidence": None})["status"] == "open",
        "artefact but real": go({"reader_a": "artefact_or_noise"}, {})["status"] == "corrected",
        "artefact agreed": go({"reader_a": "artefact_or_noise"}, {"kind": "measurement"})["status"] == "stays",
        "unread": go(None, "unread")["status"] == "open",
        "no long dash": "\u2014" not in go(None, {})["new_statement"],
        "banned word": "discover" not in go(None, {"finding": "We discovered a star"})["new_statement"],
        "credit": "Zenodo 1" in go({"credit_to": "eclipse, transit or orbit list: Zenodo 1"})["new_statement"],
        "negation": named_family("not an eclipsing binary, slow rotation") == "V",
        "no number": judge({**base, "star": None}, None)["star_missing_reason"] != "",
        "known counts": known_counts([{"match_class": "E", "layer": "GAIA", "triage_known_tags": ""}, {"match_class": "0", "layer": "NONE", "triage_known_tags": "vsx_run"}])["of_these_listed_now"] == 1}
    bad = [k for k, ok in tests.items() if not ok]
    print(f"{len(tests) - len(bad)} of {len(tests)} tests passed", bad)
    sys.exit(bool(bad))


if __name__ == "__main__":
    if sys.argv[1:] == ["--selftest"]:
        selftest()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("folder", "forms", "reports", "out"):
        p.add_argument(name)
    p.add_argument("--hand"), p.add_argument("--sums", required=True)
    a = p.parse_args()
    build(a.folder, a.forms, a.reports, a.out, a.hand, a.sums)
