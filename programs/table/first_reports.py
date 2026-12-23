#!/usr/bin/env python3
"""Who reported the rhythm of a star first: version 1.0 of this catalogue or another team?

first_reports.py WORKS.csv DATES.json OUT.csv
WORKS.csv  the later works (newworks_20261223.csv), only rows with weak = no count. A list of spectra (class SB without a period) reports no rhythm
DATES.json {"work": {"star": "YYYY-MM-DDTHH:MM"}}: first public time of the rhythm in that work, or of the work itself, in UTC
OUT.csv    star; first_listed (one of three fixed words); first_listed_text (one sentence for the table and the card)

Version 1.0 listed dimmings, not rhythms. So "version 1.0 first" means: the dimming stood in version 1.0 before the other team
made the rhythm public. It never means that we published the rhythm first.
"""
import csv, json, sys
from datetime import date

V1 = "2026-12-17T16:51"          # Zenodo, record 25324447, created, UTC
MONTH = "January February March April May June July August September October November December".split()


def day(t):
    d = date.fromisoformat(t[:10])
    return f"{d.day} {MONTH[d.month - 1]} {d.year}"


def build(works, dates):
    seen = {}
    for r in works:
        if r["weak"] == "no" and (r["period_d"] or r["list_class"] != "SB"):
            seen.setdefault(int(r["number"]), {})[r["source"]] = dates.get(r["source"], {}).get(r["number"], "")
    out = []
    for n, w in sorted(seen.items()):
        known = sorted((t, s) for s, t in w.items() if t)
        open_ = sorted(s for s, t in w.items() if not t)
        before, after = [x for x in known if x[0] < V1], [x for x in known if x[0] >= V1]
        say = lambda v: " and ".join(f"{s} ({day(t)})" for t, s in v)
        if before:
            word, text = "another team first", f"The rhythm was reported before our version 1.0 by {say(before)}. Our result confirms it."
            if after:
                text += f" Later also by {say(after)}."
        elif open_:
            word, text = "day not known", f"The same rhythm stands in {' and '.join(open_)}. We could not find out since when." + (f" Later also in {say(after)}." if after else "")
        else:
            word = "version 1.0 first"
            text = f"The dimming was first listed in version 1.0 of this catalogue on {day(V1)}. The rhythm was reported after that by {say(after)}. Our result agrees."
        out.append(dict(star=n, first_listed=word, first_listed_text=text))
    return out


def selftest():
    w = [dict(number=str(n), source=s, weak=k, period_d="" if n > 4 else "2.5", list_class="SB" if n == 6 else "ECL") for n, s, k in ((1, "A", "no"), (1, "B", "no"), (2, "B", "no"), (3, "C", "no"), (4, "A", "yes"), (5, "C", "no"), (5, "B", "no"), (6, "A", "no"))]
    d = {"A": {"1": "2026-12-11T10:00"}, "B": {"1": "2026-12-19T00:00", "2": V1, "5": "2026-12-20T00:00"}}
    r = {x["star"]: x for x in build(w, d)}
    assert set(r) == {1, 2, 3, 5}
    assert r[1]["first_listed"] == "another team first" and "A (11 December 2026)" in r[1]["first_listed_text"] and "Later also by B (19 December 2026)" in r[1]["first_listed_text"]
    assert r[2]["first_listed"] == "version 1.0 first" and "reported after that by B (17 December 2026)" in r[2]["first_listed_text"]
    assert r[3]["first_listed"] == r[5]["first_listed"] == "day not known"
    print("SELFTEST OK")


if __name__ == "__main__":
    if sys.argv[1:] == ["--selftest"]:
        sys.exit(selftest())
    rows = build(csv.DictReader(open(sys.argv[1], encoding="utf-8")), json.load(open(sys.argv[2], encoding="utf-8")))
    with open(sys.argv[3], "w", encoding="utf-8", newline="") as h:
        c = csv.DictWriter(h, list(rows[0]), lineterminator="\n")
        c.writeheader(), c.writerows(rows)
    print(len(rows), {k: sum(r["first_listed"] == k for r in rows) for k in ("another team first", "version 1.0 first", "day not known")})
