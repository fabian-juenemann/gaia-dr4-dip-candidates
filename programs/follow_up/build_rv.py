"""Does the velocity of a star follow its dimming? Rule: RV_RULE.md, for the examined stars.

python follow_up/build_rv.py RV_FOLDER STARS_V2.csv OUT.csv     or     --selftest
RV_FOLDER holds RvsEpochParametersSingle.csv and RvsEpochParametersDouble.csv, as fetch_rv.py writes them.
"""
import collections, csv, json, sys
from pathlib import Path
import numpy as np
from scipy.stats import chi2, f as fdist

LIMIT, TIMES = 1e-4, (1, 2)
COLUMNS = "star rv_result rv_reason rv_visits_used rv_visits_all rv_mean_km_s rv_spread_km_s rv_typical_error_km_s rv_half_amplitude_km_s rv_half_amplitude_error_km_s rv_period_used_d rv_chance rv_mass_function_sun rv_limit_km_s rv_heavy_dark_companion rv_no_data_reason".split()


def fit(v, w, *basis):
    """Weighted least squares. Returns coefficients, covariance scaled by the rest, chi square."""
    a = np.column_stack([np.ones_like(v), *basis])
    c = np.linalg.pinv(a.T @ (a * w[:, None]))
    x = c @ (a.T @ (v * w))
    rest = float((w * (v - a @ x) ** 2).sum())
    return x, c * rest / max(len(v) - a.shape[1], 1), rest


def judge(t, v, e, period, t0):
    """Result words and numbers for one star with one set of lines."""
    r = dict(rv_visits_used=len(v))
    if len(v):
        r |= dict(rv_mean_km_s=float(np.average(v, weights=e ** -2.0)), rv_spread_km_s=1.4826 * float(np.median(abs(v - np.median(v)))), rv_typical_error_km_s=float(np.median(e)))
    if len(v) < 8 or period and np.ptp(t) < period / 10:
        return r | dict(rv_result="too few measurements", rv_reason=f"{len(v)} usable visits" if len(v) < 8 else "all visits within a tenth of the period")
    w, best, tries, n = e ** -2.0, None, [], len(v)
    flat = fit(v, w)[2]
    if period:
        for m in TIMES:
            p = 2 * np.pi * (t - (t0 or 0)) / (m * period)
            for kind, basis in (("fixed", [np.sin(p)]), ("free", [np.sin(p), np.cos(p)])):
                if kind == "fixed" and t0 is None:
                    continue
                x, cov, rest = fit(v, w, *basis)
                k = len(basis)
                chance = float(fdist.sf((flat - rest) / k / max(rest / (n - 1 - k), 1e-300), k, n - 1 - k))
                size = float(np.hypot(*x[1:])) if k == 2 else float(abs(x[1]))
                error = float(np.sqrt(np.trace(cov[1:, 1:]) / k))
                tries.append(dict(kind=kind, P=m * period, K=size, eK=error, chance=chance))
        for kind, word in (("fixed", "moves in the rhythm of the dimming"), ("free", "moves in this rhythm, other phase")):
            good = [x for x in tries if x["kind"] == kind and x["chance"] < LIMIT and (kind == "free" or x["K"] >= 5 * x["eK"])]
            if good and not best:
                best = min(good, key=lambda x: x["chance"])
                f = 1.0361e-7 * best["K"] ** 3 * best["P"]
                r |= dict(rv_result=word, rv_reason=f"half amplitude {best['K']:.3g} km/s", rv_half_amplitude_km_s=best["K"], rv_half_amplitude_error_km_s=best["eK"], rv_period_used_d=best["P"],
                          rv_chance=best["chance"], rv_mass_function_sun=f, rv_heavy_dark_companion="worth a look" if f > .5 else "no")
    if best:
        return r
    wide = 1 / (e ** 2 + 1)
    chance = float(chi2.sf(fit(v, wide)[2], n - 1))
    fixed = [x for x in tries if x["kind"] == "fixed" and x["P"] == period]
    limit = fixed[0]["K"] + 2 * fixed[0]["eK"] if fixed else 3 * r["rv_spread_km_s"]
    if chance < 1e-6:
        return r | dict(rv_result="velocity changes, rhythm not shown", rv_reason="a constant velocity does not fit", rv_chance=chance)
    return r | dict(rv_result="no change seen", rv_reason=f"movement below about {limit:.2g} km/s", rv_limit_km_s=limit)


def good(r):
    """A visit that Gaia calls valid. The flags are words or numbers, depending on the reader."""
    yes = lambda x: str(x).strip().lower() in ("true", "1", "t")
    try:
        v, e = float(r["radial_velocity"]), float(r["radial_velocity_error"])
    except (ValueError, KeyError):
        return False
    return yes(r["rv_validity_flag"]) and np.isfinite(v) and np.isfinite(e) and e > 0 and float(r.get("rv_outlier_condition") or 0) == 0


def main(folder, table, out):
    folder = Path(folder)
    one, two = collections.defaultdict(list), collections.defaultdict(list)
    for name, d in (("RvsEpochParametersSingle", one), ("RvsEpochParametersDouble", two)):
        for r in csv.DictReader(open(folder / f"{name}.csv", encoding="utf-8", newline="")):
            d[int(r["star"])].append(r)
    count, rows = collections.Counter(), []
    for s in csv.DictReader(open(table, encoding="utf-8", newline="")):
        if s["examined"] != "yes":
            continue
        n = int(s["star"])
        period = float(s["report_period_d"]) if s["report_period_d"] else None
        t0 = float(s["report_event_bjd_tdb"]) - 2455197.5 if s["report_event_bjd_tdb"] else None
        use = [r for r in one[n] if good(r)]
        t, v, e = (np.array([float(r[k]) for r in use]) for k in ("obs_time_rv", "radial_velocity", "radial_velocity_error"))
        double = len({r["transit_id"] for r in two[n]})      # every visit in this table counts, its own two flags are not read, see the README
        if not one[n] and not two[n]:
            r = dict(rv_result="no velocities in Gaia DR4", rv_no_data_reason="too faint, too hot or too cool for Gaia" if float(s["gaia_g_mag"] or 99) > 12 else "Gaia gives none")
        else:
            r = judge(t, v, e, period, t0)
            if double >= 3:
                r |= dict(rv_result="two sets of lines", rv_reason=f"{double} visits show two stars", rv_heavy_dark_companion="no")
        rows.append({"star": n, "rv_visits_all": len(one[n]) or "", **{k: f"{x:.5g}" if isinstance(x, float) else x for k, x in r.items()}})
        count[r["rv_result"]] += 1
    with open(out, "w", encoding="utf-8", newline="") as h:
        w = csv.DictWriter(h, COLUMNS, restval="", lineterminator="\n")
        w.writeheader(), w.writerows(rows)
    print("RV", dict(count.most_common()), "| heavy dark companion worth a look:", [r["star"] for r in rows if r.get("rv_heavy_dark_companion") == "worth a look"])


def selftest():
    g = np.random.default_rng(7)
    t = np.sort(g.uniform(1600, 3700, 30))
    e = g.uniform(1, 3, 30)
    noise = g.normal(0, e)
    sine = lambda P, K, shift=0: -K * np.sin(2 * np.pi * (t - 2000) / P + shift)
    want = [("moves in the rhythm of the dimming", sine(12.3, 30), 12.3, 2000), ("moves in the rhythm of the dimming", sine(24.6, 25), 12.3, 2000), ("moves in this rhythm, other phase", sine(12.3, 30, 1.5), 12.3, 2000),
            ("velocity changes, rhythm not shown", sine(77.7, 40), 12.3, 2000), ("no change seen", 0 * t, 12.3, 2000), ("no change seen", 0 * t, None, None)]
    bad = [(w, r["rv_result"]) for w, v, P, T in want if (r := judge(t, 5 + v + noise, e, P, T))["rv_result"] != w]
    bad += [] if judge(t[:5], noise[:5], e[:5], 12.3, 2000)["rv_result"] == "too few measurements" else ["few"]
    k = judge(t, 5 + sine(12.3, 30) + noise, e, 12.3, 2000)
    bad += [] if abs(k["rv_half_amplitude_km_s"] - 30) < 3 else [k]
    false = sum(judge(t, g.normal(0, e), e, float(P), 2000)["rv_result"] != "no change seen" for P in g.uniform(1, 200, 3000))
    print("SELFTEST", "OK" if not bad and false <= 5 else ("FAILED", bad), "false hits among 3000 quiet stars:", false)
    sys.exit(bool(bad) or false > 5)


if __name__ == "__main__":
    selftest() if sys.argv[1:] == ["--selftest"] else main(*sys.argv[1:])
