"""Which stars become a find, and in which order?   CHOICE_RULE.md, points 1, 2, 5, 9, 10, 13 and 14.

python finds/choose_finds.py STARS.csv OUT.csv     or     --selftest

STARS.csv has one row for each star with a finished card and these columns:
star, status (stays or new), verdict (show or show with care), sceptic (keep, keep after correction, remove or empty), weight (1 to 5 or empty),
interest (1 to 5), telescopes, events, recalculation (recalc_result of stars.csv), neighbour (neighbour_full_check), rhythm_d, other_rhythm_d.
A program cannot say how interesting a star is: interest, verdict and weight come from AI models that read the reports. This program only applies the rule to them.
"""
import csv, sys

NEEDED = "star status verdict sceptic weight interest telescopes events recalculation neighbour rhythm_d other_rhythm_d".split()
LEAST = 4      # point 9: a find needs interest 4 or 5


def unsupported(r):
    """Points 13 and 14: none of our own checks supports it, or only one does and the rhythm is open."""
    against = [r["recalculation"] in ("undecided", "not possible"), r["neighbour"] == "cannot be decided", int(r["telescopes"]) == 1]
    if all(against):
        return "none of our own checks supports it"
    if sum(against) == 2 and r["rhythm_d"] and r["other_rhythm_d"]:
        a, b = sorted((float(r["rhythm_d"]), float(r["other_rhythm_d"])))
        if b / a > 2:
            return "two of three own checks do not support it, and its rhythm is open"
    return ""


def choose(rows):
    """Adds verdict_now, result and place to every row, and returns the finds in their order."""
    if len({r["star"] for r in rows}) != len(rows):
        raise SystemExit("a star stands there twice")
    for r in rows:
        if r["verdict"] not in ("show", "show with care") or r["status"] not in ("stays", "new") or r["sceptic"] not in ("", "keep", "keep after correction", "remove") or not 1 <= int(r["interest"]) <= 5:
            raise SystemExit(f"star {r['star']}: a value that the rule does not know")
        if r["status"] == "new" and not r["sceptic"]:
            raise SystemExit(f"star {r['star']}: a new card needs the sceptic round")
        r["verdict_now"] = "show with care" if r["status"] == "new" and int(r["weight"]) >= 4 else r["verdict"]
        r["place"], r["result"] = "", "removed by the sceptic round" if r["sceptic"] == "remove" else f"interest below {LEAST}" if int(r["interest"]) < LEAST else unsupported(r) or "find"
    finds = sorted((r for r in rows if r["result"] == "find"), key=lambda r: (-int(r["interest"]), r["verdict_now"] != "show", -int(r["telescopes"]), -int(r["events"]), int(r["star"])))
    for n, r in enumerate(finds, 1):
        r["place"] = n
    return finds


def selftest():
    row = lambda star, **k: dict(star=star, status="new", verdict="show", sceptic="keep", weight="2", interest="4", telescopes="2", events="5", recalculation="confirmed", neighbour="this star", rhythm_d="", other_rhythm_d="") | k
    rows = [row("1"), row("2", interest="5", weight="5"), row("3", interest="5"), row("4", interest="3"), row("5", sceptic="remove"), row("6", telescopes="3"), row("7", status="stays", sceptic="", weight="", events="9"),
            row("8", recalculation="undecided", neighbour="cannot be decided", telescopes="1"), row("9", recalculation="not possible", neighbour="cannot be decided", rhythm_d="3.39", other_rhythm_d="0.77")]
    assert [r["star"] for r in choose(rows)] == ["3", "2", "6", "7", "1"]
    assert [r["result"] for r in rows[7:]] == ["none of our own checks supports it", "two of three own checks do not support it, and its rhythm is open"] and rows[1]["verdict_now"] == "show with care"
    print("SELFTEST OK 2")


def main(source, out):
    with open(source, encoding="utf-8", newline="") as h:
        rows = list(csv.DictReader(h))
    if not rows or set(NEEDED) - set(rows[0]):
        raise SystemExit("columns are missing")
    finds = choose(rows)
    with open(out, "w", encoding="utf-8", newline="") as h:
        w = csv.DictWriter(h, ["place", "result", "verdict_now", *NEEDED], lineterminator="\n", extrasaction="ignore")
        w.writeheader()
        w.writerows(finds + [r for r in rows if r["result"] != "find"])
    print(f"stars {len(rows)}, finds {len(finds)}, well supported {sum(r['verdict_now'] == 'show' for r in finds)}")


if __name__ == "__main__":
    selftest() if sys.argv[1:] == ["--selftest"] else sys.exit(__doc__) if len(sys.argv) != 3 else main(*sys.argv[1:])
