"""Levels 1 to 5 after LEVEL_RULE.md.

python table/build_levels.py STARS_V2.csv FORMS_FOLDER OUT.csv [NEIGHBOURS_ALL.csv]     or     --selftest

Without the fourth file these are the levels before the follow-up, LEVEL_RULE.md alone. With it, the result of
follow_up/neighbour_all.py, the follow-up counts: LEVEL_RULE_ADDITION_3.md and 4.

Writes star, level, level_reason, special for every examined star with a form. "special" says yes when the star belongs
on the reading list. Nothing else is judged here.
"""
import collections, csv, json, re, sys
from pathlib import Path

RARE = {"dust", "small body", "outburst", "other", "gas disc"}
SEEN = {"confirmed", "seen in two surveys", "seen in one survey"}


def own_clock(r):
    """Gaia or ZTF, which see the star alone, set the clock or show the dimming with 3 sigma."""
    return r["recalc_first_telescope"] in ("Gaia", "ZTF") or any(float(x) >= 3 for x in re.findall(r"(?:Gaia|ZTF) [-\d.]+ \(([-\d.]+) sigma", r["recalc_all_telescopes"]))


def level(r, form, near=None, follow_up=True):
    """(level, reason) of one row of the table and its form. near is its row of the full neighbour check."""
    kind, new = form["kind"], r["novelty"]
    if near and near["result_with_magnitudes"] == "a neighbour is the likely source":
        return 5, "a neighbour star is the likely source of the dimming"
    sure = (form["confidence"] or {}).get("level") in ("very high", "high")
    if kind in ("measurement", "undecided"):
        return 5, "the report prefers the measurement as cause" if kind == "measurement" else "the report prefers no cause"
    if new in ("C", "D"):
        return 4, "a list or another team already has this" if new == "C" else "already reported by another team"
    missing = [w for w, ok in (("the recalculation does not confirm it", r["recalc_result"] == "confirmed" and r["recalc_period_agrees"] == "yes"),
                               ("the report calls the rhythm only possible", not follow_up or r["report_period_status"] == "confirmed" or r["recalc_result"] != "confirmed"),
                               ("a neighbour is not ruled out", (near["result_with_magnitudes"] if near else r["neighbour_check_with_magnitudes"]) in ("no listed neighbour can do it", "this star")),
                               ("the rhythm rests on telescopes that also see a neighbour", not near or near["ground_mixing"] == "ASAS-SN no, TESS no" or own_clock(r) or r["recalc_result"] != "confirmed"),
                               ("new or known is not decided", new in ("A", "B"))) if not ok]
    if not missing:
        return 1, "recalculated, seen by a second telescope, no listed neighbour can do it"
    two = len(form["surveys"]) >= 2
    if sure and (r["recalc_result"] in SEEN or two):
        return 2, "cause likely, but " + " and ".join(missing)
    return 3, "cause not sure enough" if not sure else "only one telescope shows it and it is not recalculated"


def main(table, forms, out, neighbours=None):
    near = {r["star"]: r for r in csv.DictReader(open(neighbours, encoding="utf-8", newline=""))} if neighbours else {}
    count, special = collections.Counter(), 0
    with open(table, encoding="utf-8", newline="") as h, open(out, "w", encoding="utf-8", newline="") as o:
        w = csv.writer(o, lineterminator="\n")
        w.writerow(["star", "level", "level_reason", "special"])
        for r in csv.DictReader(h):
            p = Path(forms) / f"{int(r['star']):05d}.json"
            if not p.exists():
                continue
            f = json.loads(p.read_text(encoding="utf-8"))["fields"]
            n, why = level(r, f, near.get(r["star"]), bool(neighbours))
            s = n <= 3 and (f["kind"] in RARE or bool(f["extras"]))
            w.writerow([r["star"], n, why, "yes" if s else "no"])
            count[n] += 1
            special += s
    print("levels", dict(sorted(count.items())), "of", sum(count.values()), "| on the reading list", special)


def selftest():
    r = dict(novelty="A", report_period_status="confirmed", recalc_result="confirmed", recalc_period_agrees="yes", neighbour_check_with_magnitudes="this star")
    f = dict(kind="eclipsing", confidence=dict(level="high"), surveys=["Gaia", "ZTF"])
    t = [(level(r, f)[0], 1), (level({**r, "novelty": "C"}, f)[0], 4), (level(r, {**f, "kind": "measurement"})[0], 5), (level({**r, "novelty": "E"}, f)[0], 2),
         (level({**r, "recalc_period_agrees": "no"}, f)[0], 2), (level({**r, "neighbour_check_with_magnitudes": "cannot be excluded"}, f)[0], 2),
         (level({**r, "recalc_result": "not possible"}, {**f, "surveys": ["Gaia"]})[0], 3), (level({**r, "recalc_result": "undecided"}, {**f, "confidence": dict(level="low")})[0], 3),
         (level(r, {**f, "confidence": None})[0], 1), (level({**r, "novelty": "D"}, {**f, "kind": "undecided"})[0], 5)]
    free, seen = dict(result_with_magnitudes="this star", ground_mixing="ASAS-SN yes, TESS yes"), dict(recalc_first_telescope="ASAS-SN", recalc_all_telescopes="ASAS-SN 0.1 (9.0 sigma, 9), Gaia 0.1 (5.0 sigma, 3)")
    q = {**r, **seen, "neighbour_check_with_magnitudes": "cannot be excluded"}
    t += [(level(q, f, free)[0], 1), (level({**q, "recalc_all_telescopes": "ASAS-SN 0.1 (9.0 sigma, 9), Gaia 0.0 (1.0 sigma, 3)"}, f, free)[0], 2), (level(q, f, {**free, "result_with_magnitudes": "a neighbour is the likely source"})[0], 5),
          (level(q, f, {**free, "result_with_magnitudes": "cannot be decided"})[0], 2)]
    t += [(level({**r, "report_period_status": "possible"}, f)[0], 2), (level({**r, "report_period_status": "possible"}, f, follow_up=False)[0], 1)]
    bad = [i for i, (a, b) in enumerate(t) if a != b]
    print("SELFTEST", "OK" if not bad else f"FAILED {bad}", len(t))
    sys.exit(bool(bad))


if __name__ == "__main__":
    selftest() if sys.argv[1:] == ["--selftest"] else main(*sys.argv[1:])
