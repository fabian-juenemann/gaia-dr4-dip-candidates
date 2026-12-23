"""Second look at stars whose rhythm was almost the same. Rule: TABLE_RULES_ADDITION_5.md.

python follow_up/recheck_fixed.py STARS_V2.csv RECHECK_FOLDER POINTS.csv OUT.csv     or     --selftest
RECHECK_FOLDER has one folder NNNNN per star with claims.csv, the input of the first recalculation (table/make_inputs.py writes it).
POINTS.csv comes from recheck/export_points.py. Without a star that needs a second look OUT.csv has only its header.
"""
import collections, csv, os, sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
import numpy as np
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "recheck"))
import recheck_dimming as r      # noqa: E402

COLUMNS = "star follow_up_clock clock_period_d strength_report_clock strength_other_clock others_at_report_clock others_at_other_clock chance".split()


def compare(first, P, T0, D, Pf, t, f, fe, series, survey, tries=500):
    names, sid = np.unique([f"{a}:{b}" for a, b in zip(survey, series)], return_inverse=True)
    home = {i: survey[sid == i][0] for i in range(names.size)}
    t, y, e, s, _ = r.prepare(t, f, fe, sid, P, T0, D)
    one = np.array([home[i] for i in s]) == first
    t2, y2, e2 = t[~one], y[~one], e[~one]
    TB = T0 + round((float(np.median(t[one])) - T0) / P) * P
    out = {}
    for name, (p, c) in {"A": (P, T0), "B": (Pf, TB)}.items():
        depth = r.window_depth(t[one], y[one], e[one], p, c, D)["depth"]
        h = r.others_see_it(t2, y2, e2, p, c, D, depth) if t2.size >= 20 else None
        chance = 1.0
        if h:
            g = np.random.default_rng(42)
            chance = float(np.mean([np.nan_to_num(r.window_depth(t2, y2, e2, p, c + x, D)["sigma"], nan=-9) >= h["sigma"] for x in g.uniform(D, p - D, tries)]))
        out[name] = (np.nan_to_num(r.window_depth(t, y, e, p, c, D)["sigma"], nan=-9), h["sigma"] if h else None, chance)
    (a, ha, ca), (b, hb, cb) = out["A"], out["B"]
    word = "the clock of the report holds" if ha and ca <= .01 and a >= b else "a slightly different clock fits better" if hb and cb <= .01 and b > a else "still undecided"
    return dict(follow_up_clock=word, clock_period_d=f"{P if word.startswith('the') else Pf:.7g}" if word[0] != "s" else "", strength_report_clock=f"{a:.1f}", strength_other_clock=f"{b:.1f}",
                others_at_report_clock=f"{ha:.1f}" if ha else "", others_at_other_clock=f"{hb:.1f}" if hb else "", chance=f"{(ca if a >= b else cb):.3f}")


def star(job):
    n, c, rows, first, Pf = job
    col = lambda k: np.array([float(x[k]) for x in rows])
    return {"star": n, **compare(first, float(c["period_d"]), float(c["t0"]), float(c["duration_d"]), Pf, col("t"), col("flux"), col("flux_err"), np.array([x["series"] for x in rows]), np.array([x["survey"] for x in rows]))}


def difference(x):
    """Percent between the found period and that of the report, rounded to three digits as in the released table."""
    a, b = x["recalc_period_d"], x["report_period_d"]
    return abs(float(f"{100 * (float(a) / float(b) - 1):.3g}")) if a and b else 9e9


def main(table, folder, points, out):
    X = [x for x in csv.DictReader(open(table, encoding="utf-8", newline="")) if x["recalc_result"] == "undecided" and x["recalc_period_agrees"] == "no" and difference(x) < .1]
    claim = {x["star"]: r.read(Path(folder) / f"{int(x['star']):05d}" / "claims.csv", ("star", "period_d", "t0", "duration_d"))[0] for x in X}
    data = {c["star"]: [] for c in claim.values()}      # the measurements know a star by its name
    with open(points, encoding="utf-8", newline="") as h:
        for x in csv.DictReader(h, delimiter=";"):
            if x["star"] in data:
                data[x["star"]].append(x)
    with ProcessPoolExecutor(min(8, os.cpu_count() or 1)) as p:
        rows = list(p.map(star, [(x["star"], claim[x["star"]], data[claim[x["star"]]["star"]], x["recalc_first_telescope"], float(x["recalc_period_d"])) for x in X]))
    with open(out, "w", encoding="utf-8", newline="") as h:
        w = csv.DictWriter(h, COLUMNS, lineterminator="\n")
        w.writeheader(), w.writerows(rows)
    print("FIXED", len(rows), dict(collections.Counter(x["follow_up_clock"] for x in rows)))


def selftest():
    g, bad = np.random.default_rng(3), []
    for true, want in ((10.0, "the clock of the report holds"), (10.004, "a slightly different clock fits better"), (None, "still undecided")):
        t = np.concatenate([np.sort(g.uniform(0, 3000, 900)), np.sort(g.uniform(0, 3000, 700))])
        v = np.repeat(["ZTF", "ASAS-SN"], [900, 700])
        dim = np.where(np.abs(r.offset(t, true, 1500 if true == 10.004 else 0)) < .2, .1, 0) if true else 0 * t
        dim = dim if true else np.where((v == "ZTF") & (np.abs(r.offset(t, 10., 0)) < .2), .1, 0)
        k = compare("ZTF", 10., 0., .4, 10.004, t, 1 - dim + g.normal(0, .01, t.size), np.full(t.size, .01), np.repeat(["a", "b"], [900, 700]), v, 200)
        bad += [] if k["follow_up_clock"] == want else [(want, k)]
    print("SELFTEST", "OK" if not bad else ("FAILED", bad))
    sys.exit(bool(bad))


if __name__ == "__main__":
    selftest() if sys.argv[1:] == ["--selftest"] else main(*sys.argv[1:])
