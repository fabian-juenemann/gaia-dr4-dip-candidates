#!/usr/bin/env python3
"""Propose whether each star finding is new, confirmed, already reported, or undecided.

The reports file holds only works that were read and describe this very effect of the star.
"""
import argparse, csv, math, random, re, tempfile
from pathlib import Path

SEED = 42
KINDS = {"eclipsing", "dust", "gas disc", "spots", "pulsation", "brightening", "other"}
EXTRAS = {"third body", "changing depth", "extra event", "second pair"}
EFFECTS, YES_NO = KINDS | EXTRAS, {"yes", "no"}
EVIDENCE = {"yes", "unchecked", "weak"}      # own checks passed, still to do, or not good enough
# Two periods count as equal within 3 errors or within this share, because lists round their periods.
PERIOD_TOLERANCE = 0.01
# Exact list classes. Anything else, also ELL, YSO or VAR, says too little for a decision.
CLASS_MAP = {**dict.fromkeys(("E", "EA", "EB", "EW", "EC", "ED", "ESD", "ECL"), "eclipsing"),
             **dict.fromkeys(("BE", "GCAS"), "gas disc"), **dict.fromkeys(("UXOR", "RCB"), "dust"),
             **dict.fromkeys(("RS", "ROT", "BY", "SOLAR_LIKE"), "spots"),
             **dict.fromkeys(("LPV", "SR", "SRA", "SRB", "SRD", "M", "DSCT", "GDOR", "RRAB", "RRC", "DCEP",
                             "DCEPS", "RR", "RRD", "SRC", "HADS",
                             "CEP", "BCEP", "SPB", "CW"), "pulsation"),
             **dict.fromkeys(("UV", "UG", "UGSU", "UGSS", "UGZ", "CV", "N", "NA", "NB", "NC", "NR"), "brightening")}
# Additions to a class that say how an eclipsing pair is built, not what kind of star it is.
QUALIFIERS = {"D", "DM", "DS", "DW", "GS", "K", "KE", "KW", "PN", "SD", "WD", "AR", "STAR"}
ANSWERS = {"A": "no earlier report found", "B": "possible new finding on a known star",
           "C": "confirmed", "D": "already reported", "E": "not decided"}
F_COLS = ["star", "kind", "period_d", "period_err", "extras", "evidence_ok"]
L_COLS = ["star", "list_name", "list_version", "list_class", "list_period_d", "weak"]
R_COLS = ["star", "source", "effect"]
OUT_COLS = ["star", "answer_letter", "answer_text", "listed_as",
            "listed_period_d", "lists", "credit", "note"]

def read_csv(path, required, non_empty=(), num_cols=(), allowed=None):
    """Read a semicolon CSV and validate required columns, numbers, and vocabulary."""
    rows = []
    with open(path, "r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh, delimiter=";")
        missing = [c for c in required if c not in (reader.fieldnames or ())]
        if missing:
            raise ValueError(f"{path}: missing columns: {', '.join(missing)}")
        for ln, raw in enumerate(reader, start=2):
            if None in raw or any(v is None for v in raw.values()):
                raise ValueError(f"{path} line {ln}: wrong column count")
            row = {c: raw[c].strip() for c in required}
            if any(not row[c] for c in non_empty):
                raise ValueError(f"{path} line {ln}: empty required field")
            for col in num_cols:
                txt = row[col + "_raw"] = row[col]
                if txt == "":
                    row[col] = None
                    continue
                try:
                    val = float(txt)
                except ValueError as exc:
                    raise ValueError(f"{path} line {ln}: bad number in {col}: {txt!r}") from exc
                if not math.isfinite(val) or (val < 0 if col == "period_err" else val <= 0):
                    raise ValueError(f"{path} line {ln}: invalid {col}: {txt!r}")
                row[col] = val
            for col, valid in (allowed or {}).items():
                if col == "extras":
                    items = [x.strip().lower() for x in row[col].split(",")] if row[col] else []
                    if any(x not in valid for x in items):
                        raise ValueError(f"{path} line {ln}: invalid extras: {row[col]!r}")
                    row[col] = list(dict.fromkeys(items))
                else:
                    row[col] = row[col].lower()
                    if row[col] not in valid:
                        raise ValueError(f"{path} line {ln}: invalid {col}: {row[col]!r}")
            rows.append(row)
    return rows

def class_kinds(text):
    """Kinds named by a list class such as EA/RS or BE|GCAS, and whether every part of it is understood."""
    parts = [p for p in re.split(r"[/+|,\s]+", text.upper().replace(":", "")) if p and p not in QUALIFIERS]
    return {CLASS_MAP[p] for p in parts if p in CLASS_MAP}, all(p in CLASS_MAP for p in parts)

def same_period(period, perr, listed):
    return abs(period - listed) <= max(3.0 * perr, PERIOD_TOLERANCE * listed)

def compare(row, kind, period, perr):
    """What one list row says about the finding. Kind and period must fit in the same row."""
    (kinds, clear), listed = class_kinds(row["list_class"]), row["list_period_d"]
    if not row["list_version"] or not row["list_class"]:
        return "incomplete"
    if kind not in kinds:
        return "other kind" if kinds and clear else "loose"
    if listed is None:
        return "same, no period listed"
    if period is None:
        return "no own period"
    if same_period(period, perr or 0.0, listed):
        return "same"
    return "corrected" if any(same_period(period, perr or 0.0, f * listed) for f in (0.5, 2.0)) else "other period"

# The row that fits best decides.
STATES = ["same", "corrected", "no own period", "other period", "same, no period listed", "incomplete",
          "other kind", "loose"]
NOTES = {"corrected": "period corrected", "no own period": "missing period, cannot compare",
         "other period": "period differs from listed period", "other kind": "kind differs from listed class",
         "loose": "loose list class", "incomplete": "list class or version missing"}

def classify_one(finding, list_rows, report_rows):
    """Classify one star finding against list entries and earlier reports."""
    kind, extras = finding["kind"], finding["extras"]
    strong = [r for r in list_rows if r["weak"] == "no"]
    reported = {r["effect"] for r in report_rows}
    new_extras = [x for x in extras if x not in reported]
    ranked = sorted(strong, key=lambda r: STATES.index(compare(r, kind, finding["period_d"], finding["period_err"])))
    best = ranked[0] if ranked else {"list_class": "", "list_period_d_raw": ""}
    state = compare(best, kind, finding["period_d"], finding["period_err"]) if ranked else "unlisted"
    # A row without class or version might be the one that knows the finding.
    gap = state not in ("same", "corrected") and any(not r["list_version"] or not r["list_class"] for r in strong)
    notes = [NOTES[state] + (f" {best['list_class']}" if state == "loose" else "")] if state in NOTES else []
    if gap and state != "incomplete":
        notes.append(NOTES["incomplete"])
    if list_rows and not strong:
        notes.append("weak only: " + ", ".join(dict.fromkeys(r["list_name"] for r in list_rows)))
    # Different spellings of eclipsing, such as EB and ECL, are no disagreement. They stand together, joined by "=".
    classes = {}
    for text in dict.fromkeys(r["list_class"] or "(empty)" for r in strong):
        classes.setdefault("eclipsing" if class_kinds(text) == ({"eclipsing"}, True) else text, []).append(text)
    if len(classes) > 1:
        notes.append("lists disagree: " + ", ".join("=".join(same) for same in classes.values()))
    if state == "unlisted" and not report_rows:
        ans = "A"
    elif kind in reported and not new_extras:
        ans = "D"
    elif gap or (kind == "other" and not new_extras):
        ans = "E"
    elif state == "unlisted" or new_extras or state in ("other kind", "other period"):
        ans = "B"
    elif state in ("same", "corrected", "same, no period listed"):
        ans = "D" if extras else "C"      # extras left here are all reported by others
    else:
        ans = "E"
    if ans == "B" and new_extras:
        notes.append("unreported extras: " + ", ".join(new_extras))
    if ans == "B" and reported:
        notes.append("part already reported" if reported & {kind, *extras} else
                     "other effect reported by " + ", ".join(dict.fromkeys(r["source"] for r in report_rows)))
    text = ANSWERS[ans]
    if finding["evidence_ok"] == "weak" and ans != "E":
        notes.append(f"would be {ans}, own evidence too weak")
        ans, text = "E", ANSWERS["E"]
    elif finding["evidence_ok"] == "unchecked" and ans in ("A", "B"):
        text += ", not checked yet"
    return {"star": finding["star"], "answer_letter": ans, "answer_text": text, "listed_as": best["list_class"],
            "listed_period_d": best["list_period_d_raw"],
            "lists": ", ".join(dict.fromkeys(f"{r['list_name']} {r['list_version']}".strip() for r in strong)),
            "credit": ", ".join(dict.fromkeys(r["source"] for r in report_rows if r["effect"] in (kind, *extras))),
            "note": "; ".join(notes)}

def run(findings_path, lists_path, reports_path, output_path, print_counts=True):
    """Read input CSVs, classify every finding, write output CSV, and print counts."""
    findings = read_csv(findings_path, F_COLS, ("star",), ("period_d", "period_err"),
                        {"kind": KINDS, "extras": EXTRAS, "evidence_ok": EVIDENCE})
    lists = read_csv(lists_path, L_COLS, ("star", "list_name"), ("list_period_d",), {"weak": YES_NO})
    reports = read_csv(reports_path, R_COLS, ("star", "source"), (), {"effect": EFFECTS})
    by_list, by_rep = {}, {}
    for r in lists:
        by_list.setdefault(r["star"], []).append(r)
    for r in reports:
        by_rep.setdefault(r["star"], []).append(r)
    out = [classify_one(f, by_list.get(f["star"], []), by_rep.get(f["star"], [])) for f in findings]
    with open(output_path, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=OUT_COLS, delimiter=";")
        w.writeheader()
        w.writerows(out)
    counts = {k: sum(r["answer_letter"] == k for r in out) for k in ANSWERS}
    if print_counts:
        for k, txt in ANSWERS.items():
            print(f"{k} ({txt}): {counts[k]}")
    return out, counts

def selftest():
    """Build artificial CSVs, assert all answers and edge cases, and test bad input."""
    random.seed(SEED)
    f_rows = [
        "S_A;eclipsing;1.5;0.01;;yes", "S_B;dust;10.0;0.1;;yes", "S_C;eclipsing;2.01;0.01;;yes",
        "S_D;dust;5.0;0.1;;yes", "S_E;spots;3.0;0.05;;weak", "S_HALF;eclipsing;2.0;0.01;;yes",
        "S_DBL;eclipsing;4.0;0.01;;yes", "S_WEAK;spots;1.2;0.01;;yes", "S_BE_C;gas disc;;;;yes",
        "S_BE_VE;gas disc;;;;yes", "S_BE_VB;gas disc;;;extra event;yes",
        "S_2EX;eclipsing;2.0;0.01;third body, changing depth;yes",
        "S_ROUND;eclipsing;2.0040;0.0001;;yes", "S_COMB;eclipsing;;;;yes", "S_ELL;eclipsing;;;;yes",
        "S_OTHER;other;;;third body;yes", "S_REPB;dust;10.0;0.1;;yes",
        "S_POOL;eclipsing;5.0;0.01;;yes", "S_UNCH;dust;10.0;0.1;;unchecked", "S_WEAKC;eclipsing;2.0;0.01;;weak",
        "S_NOVER;eclipsing;2.0;0.01;;yes", "S_SPACE;dust;2.0;0.01;;yes", "S_FLARE;brightening;;;;yes",
        "S_HIDE;eclipsing;5.0;0.01;;yes", "S_YSO;dust;10.0;0.1;;yes", "S_GAP;eclipsing;5.0;0.01;;yes",
        "S_NOERR;eclipsing;2.005;;;yes", "S_SD;eclipsing;;;;unchecked",
        "S_DIFF;eclipsing;3.1;0.0001;;yes",
        "S_MISSP;eclipsing;;;;yes", "S_DISAG;eclipsing;2.0;0.01;;yes",
    ]
    l_rows = [
        "S_B;VSX;2025;EA;2.0;no", "S_C;VSX;2025;EA;2.0;no", "S_HALF;VSX;2025;EA;4.0;no",
        "S_DBL;VSX;2025;EB;2.0;no", "S_WEAK;ASAS;v3;ROT;1.2;yes", "S_BE_C;BeSS;2024;BE;;no",
        "S_BE_VE;VSX;2025;VAR;;no", "S_BE_VB;VSX;2025;VAR;;no", "S_2EX;VSX;2025;EA;2.0;no",
        "S_ROUND;VSX;2025;EA;2.0;no", "S_COMB;VSX;2025;RS|EA:;;no", "S_ELL;VSX;2025;ELL;;no",
        "S_OTHER;VSX;2025;EA;;no", "S_REPB;VSX;2025;EA;2.0;no",
        "S_POOL;VSX;2025;EA;2.0;no", "S_POOL;ASAS;v3;ROT;5.0;no", "S_UNCH;VSX;2025;EA;2.0;no",
        "S_WEAKC;VSX;2025;EA;2.0;no", "S_NOVER;VSX;;EA;2.0;no", "S_SPACE;VSX;2025;EA + RS;2.0;no",
        "S_FLARE;VSX;2025;UV;;no",
        "S_HIDE;VSX;2025;EA;2.0;no", "S_HIDE;GCVS;v5;EA;;no", "S_YSO;VSX;2025;ROT+YSO;2.0;no",
        "S_GAP;VSX;2025;EA;2.0;no", "S_GAP;ASAS;;EA;5.0;no", "S_NOERR;VSX;2025;EA;2.0;no", "S_SD;GCVS;v5;EA/SD;;no",
        "S_DIFF;VSX;2025;EA;2.0;no",
        "S_MISSP;VSX;2025;EA;2.0;no", "S_DISAG;GCVS;v5;VAR;;no", "S_DISAG;VSX;2025;EA;2.0;no",
    ]
    r_rows = ["S_D;Kim 2024;dust", "S_2EX;Lee 2023;third body", "S_OTHER;Lee 2023;third body", "S_REPB;Kim 2024;dust"]
    expected = [
        ("S_A", "A", ""), ("S_B", "B", "kind differs"), ("S_C", "C", ""), ("S_D", "D", ""),
        ("S_E", "E", "would be A"), ("S_HALF", "C", "period corrected"), ("S_DBL", "C", "period corrected"),
        ("S_WEAK", "A", "ASAS"), ("S_BE_C", "C", ""), ("S_BE_VE", "E", "VAR"), ("S_BE_VB", "B", "VAR"),
        ("S_2EX", "B", "part already reported"), ("S_MISSP", "E", "missing period"),
        ("S_ROUND", "C", ""), ("S_COMB", "C", ""), ("S_ELL", "E", "ELL"), ("S_OTHER", "E", ""),
        ("S_DIFF", "B", "period differs"), ("S_REPB", "D", ""), ("S_POOL", "B", "period differs"),
        ("S_UNCH", "B", ""), ("S_WEAKC", "E", "would be C"), ("S_NOVER", "E", "version missing"),
        ("S_SPACE", "B", "kind differs"), ("S_FLARE", "C", ""),
        ("S_HIDE", "B", "period differs"), ("S_YSO", "E", "loose"), ("S_GAP", "E", "version missing"),
        ("S_NOERR", "C", ""), ("S_SD", "C", ""), ("S_DISAG", "C", "VAR"),
    ]
    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        fp, lp, rp, op = d / "f.csv", d / "l.csv", d / "r.csv", d / "out.csv"
        for p, cols, rows in ((fp, F_COLS, f_rows), (lp, L_COLS, l_rows), (rp, R_COLS, r_rows)):
            p.write_text("\n".join([";".join(cols), *rows]), encoding="utf-8")
        out, counts = run(fp, lp, rp, op, print_counts=False)
        res = {r["star"]: r for r in out}
        for s, ans, sub in expected:
            assert res[s]["answer_letter"] == ans and sub in res[s]["note"], s
        assert res["S_D"]["credit"] == "Kim 2024" and res["S_2EX"]["credit"] == "Lee 2023"
        assert res["S_BE_C"]["listed_as"] == "BE" and res["S_WEAK"]["listed_as"] == ""
        assert res["S_DISAG"]["listed_as"] == "EA" and "EA" in res["S_DISAG"]["note"]
        assert counts == {"A": 2, "B": 8, "C": 10, "D": 2, "E": 9} and len(read_csv(op, OUT_COLS)) == 31
        assert res["S_UNCH"]["answer_text"].endswith("not checked yet") and res["S_REPB"]["credit"] == "Kim 2024"
        n = len(expected) + 5
        bad = d / "bad.csv"
        for text, cols, nums in (
            (";".join(F_COLS) + "\nX;dust;oops;0.1;;yes", F_COLS, ("period_d", "period_err")),
            ("star;source\nX;Kim", R_COLS, ()),
        ):
            bad.write_text(text, encoding="utf-8")
            try:
                read_csv(bad, cols, ("star",), nums)
                assert False, "expected ValueError"
            except ValueError:
                n += 1
    print(f"SELFTEST OK {n}")

if __name__ == "__main__":
    random.seed(SEED)
    ap = argparse.ArgumentParser(description="Classify star findings as new or confirmed.")
    ap.add_argument("files", nargs="*", help="findings.csv lists.csv reports.csv output.csv")
    ap.add_argument("--selftest", action="store_true", help="run built-in self-test")
    args = ap.parse_args()
    if args.selftest:
        selftest()
    elif len(args.files) != 4:
        ap.error("provide 4 paths: findings.csv lists.csv reports.csv output.csv (or --selftest)")
    else:
        run(*args.files)
