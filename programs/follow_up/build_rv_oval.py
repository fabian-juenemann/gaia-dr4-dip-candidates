"""Oval orbits, and the stars not examined one by one. Rule: RV_RULE_ADDITION_1.md.

python follow_up/build_rv_oval.py RV_FOLDER STARS_V2.csv FIRST.csv OUT.csv     or     --selftest
FIRST.csv is the result of build_rv.py. OUT.csv holds all stars of the table.
"""
import collections, csv, os, re, sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
import numpy as np
import build_rv as b

E, W, TRIES = np.arange(0, .85, .1), np.radians(np.arange(0, 360, 15)), 20000


def shapes(t, P, t0):
    """Velocity curves of unit size on the grid: one row for each shape and direction."""
    rows, tag = [], []
    for e in E:
        for w in W if e else W[:1] * 0 + np.radians([0.0]):
            nu = np.pi / 2 - w                                   # true anomaly at the dimming
            ecc = 2 * np.arctan2(np.sqrt(1 - e) * np.sin(nu / 2), np.sqrt(1 + e) * np.cos(nu / 2))
            m = np.mod(2 * np.pi * (t - t0) / P + ecc - e * np.sin(ecc) + np.pi, 2 * np.pi) - np.pi
            x = m + e * np.sin(m)
            for _ in range(30):
                x -= (x - e * np.sin(x) - m) / (1 - e * np.cos(x))
            f = 2 * np.arctan2(np.sqrt(1 + e) * np.sin(x / 2), np.sqrt(1 - e) * np.cos(x / 2))
            rows.append(np.cos(f + w) + e * np.cos(w)), tag.append((P, float(e), float(w)))
    return np.array(rows), tag


def oval(t, v, err, period, t0, tries=TRIES):
    B, tag = zip(*(shapes(t, m * period, t0) for m in (1, 2)))
    B, tag = np.vstack(B), sum(tag, [])
    w = err ** -2.0
    v = v - (w * v).sum() / w.sum()

    def gain(wv, ww):
        """Drop of chi square for each curve, for many orders of the measurements at once. Columns are orders."""
        s = ww.sum(0)
        bw = B @ ww
        cross = B @ wv - bw * wv.sum(0) / s
        norm = (B ** 2) @ ww - bw ** 2 / s
        return cross ** 2 / np.maximum(norm, 1e-12), cross / np.maximum(norm, 1e-12), norm
    g, k, norm = gain((w * v)[:, None], w[:, None])
    i, flat = int(g.argmax()), float((w * v ** 2).sum())
    rest = max(flat - float(g[i, 0]), 1e-12)
    rng, worse, done = np.random.default_rng(42), 0, 0
    while done < tries:
        p = np.argsort(rng.random((len(t), 1000)), axis=0)
        worse += int((gain((w * v)[p], w[p])[0].max(0) >= g[i, 0]).sum())
        done += 1000
        if worse > 20:
            break
    K, eK = abs(float(k[i, 0])), float(np.sqrt(rest / max(len(t) - 5, 1) / norm[i, 0]))
    return dict(chance=(worse + 1) / (done + 1), P=tag[i][0], e=tag[i][1], K=K, eK=eK)


def listed_periods(text):
    """Periods of a cell such as 'Gaia DR4 EB (DR4): 3.53263; VSX from X (copy of 2026-10-18): 4.99672': only numbers right after a colon."""
    return [float(x) for x in re.findall(r": (\d+\.?\d*(?:[eE][-+]?\d+)?)(?=;|,|\s|$)", text)]


def one(job):
    n, use, period, t0 = job
    return n, oval(*(np.array(c) for c in use), period, t0)


def main(folder, table, first, out):
    folder = Path(folder)
    first = {r["star"]: r for r in csv.DictReader(open(first, encoding="utf-8", newline=""))}
    stars = list(csv.DictReader(open(table, encoding="utf-8", newline="")))
    one_set, two_sets = collections.defaultdict(list), collections.defaultdict(set)
    count_all = collections.Counter()
    for r in csv.DictReader(open(folder / "RvsEpochParametersSingle.csv", encoding="utf-8", newline="")):
        count_all[r["star"]] += 1
        if b.good(r):
            one_set[r["star"]].append((float(r["obs_time_rv"]), float(r["radial_velocity"]), float(r["radial_velocity_error"])))
    for r in csv.DictReader(open(folder / "RvsEpochParametersDouble.csv", encoding="utf-8", newline="")):
        two_sets[r["star"]].add(r["transit_id"])
    info = {s["star"]: s for s in stars}
    jobs = [(n, list(zip(*one_set[n])), float(info[n]["report_period_d"]), float(info[n]["report_event_bjd_tdb"]) - 2455197.5) for n, r in first.items()
            if r["rv_result"] in ("velocity changes, rhythm not shown", "moves in this rhythm, other phase") and info[n]["report_period_d"] and info[n]["report_event_bjd_tdb"] and len(one_set[n]) >= 12]
    with ProcessPoolExecutor(min(8, os.cpu_count() or 1)) as p:
        found = dict(p.map(one, jobs, chunksize=4))
    hits = 0
    for n, x in found.items():
        if x["chance"] <= 1e-4 and x["K"] >= 5 * x["eK"]:
            hits += 1
            f = 1.0361e-7 * x["K"] ** 3 * x["P"] * (1 - x["e"] ** 2) ** 1.5
            first[n] |= dict(rv_result="moves in the rhythm of the dimming, oval orbit", rv_reason=f"half amplitude {x['K']:.3g} km/s, shape {x['e']:.1f}", rv_half_amplitude_km_s=f"{x['K']:.5g}", rv_half_amplitude_error_km_s=f"{x['eK']:.5g}",
                             rv_period_used_d=f"{x['P']:.7g}", rv_chance=f"{x['chance']:.2g}", rv_mass_function_sun=f"{f:.5g}", rv_limit_km_s="", rv_heavy_dark_companion="worth a look" if f > .5 else "no")
    rows = []
    for s in stars:
        n = s["star"]
        if n in first:
            rows.append(first[n])
            continue
        use = one_set[n]
        listed = listed_periods(s["list_periods_d"])[:1]
        r = b.judge(*(np.array([u[i] for u in use]) for i in range(3)), listed[0] if listed and listed[0] > .05 else None, None) if count_all[n] else dict(rv_result="no velocities in Gaia DR4")
        if r["rv_result"] == "moves in this rhythm, other phase":
            r["rv_result"] = "moves in the rhythm of a listed period"
        if len(two_sets[n]) >= 3:
            r |= dict(rv_result="two sets of lines", rv_reason=f"{len(two_sets[n])} visits show two stars", rv_heavy_dark_companion="no")
        rows.append({"star": n, "rv_visits_all": count_all[n] or "", **{k: f"{x:.5g}" if isinstance(x, float) else x for k, x in r.items()}})
    with open(out, "w", encoding="utf-8", newline="") as h:
        w = csv.DictWriter(h, b.COLUMNS, restval="", lineterminator="\n")
        w.writeheader(), w.writerows(rows)
    c = lambda k: dict(collections.Counter(r["rv_result"] for r in rows if (info[r["star"]]["examined"] == "yes") == k).most_common())
    print("OVAL tried", len(jobs), "hits", hits, "| examined", c(True), "| not examined", c(False))
    print("HEAVY examined", [r["star"] for r in rows if r.get("rv_heavy_dark_companion") == "worth a look" and info[r["star"]]["examined"] == "yes"], "not examined", len([r for r in rows if r.get("rv_heavy_dark_companion") == "worth a look" and info[r["star"]]["examined"] != "yes"]))


def selftest():
    g, bad = np.random.default_rng(5), []
    t = np.sort(g.uniform(1600, 3700, 35))
    err = g.uniform(1, 3, 35)
    curve, tag = shapes(t, 17.3, 2000.)
    for e in (0.0, .3, .6):
        i = [k for k, x in enumerate(tag) if abs(x[1] - e) < .01][0]
        r = oval(t, 7 + 25 * curve[i] + g.normal(0, err), err, 17.3, 2000., 20000)
        bad += [] if r["chance"] <= 1e-4 and abs(r["e"] - e) <= .15 and abs(r["K"] - 25) < 5 else [(e, r)]
    bad += [] if listed_periods("Gaia DR4 EB (DR4): 3.53263; VSX from Gaia DR3 (copy of 2026-10-18): 4.99672") == [3.53263, 4.99672] and not listed_periods("") else ["listed periods"]
    false = sum(oval(t, g.normal(0, err), err, float(P), 2000., 1000)["chance"] <= .01 for P in g.uniform(2, 200, 300))
    print("SELFTEST", "OK" if not bad and false <= 9 else ("FAILED", bad), "quiet stars with a chance below 1 percent:", false, "of 300, expected 3")
    sys.exit(bool(bad) or false > 9)


if __name__ == "__main__":
    selftest() if sys.argv[1:] == ["--selftest"] else main(*sys.argv[1:])
