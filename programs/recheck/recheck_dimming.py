"""recheck_dimming.py - Does the claimed repeated dimming really stand in the measurements?

Independent of the earlier analysis. Two CSV files with ; as delimiter:
  points: star;series;survey;t;flux;flux_err      (days, relative flux, each series has its own zero point)
  claims: star;period_d;period_err;t0;duration_d            (what the earlier analysis says)
Usage: recheck_dimming.py points.csv claims.csv out.csv      or      recheck_dimming.py --selftest
One survey, the first one, sets the clock alone. The others are asked whether they dim when that clock says so.
Verdicts: confirmed (predicted by one survey, seen in others), seen in two surveys (the first clock is too loose
for a prediction, but both dim at the claimed times), seen in one survey, not confirmed, undecided.
It confirms a repeated dimming, not its cause: a spotted or pulsating star passes as well as an eclipsing pair.
"""
import csv, math, sys
import numpy as np

# Limits, fixed before any star was judged.
MIN_SIGMA, MIN_OTHER_SIGMA, MIN_REST_SIGMA, MAX_FALSE_ALARM, MIN_POINTS = 7.0, 4.0, 3.0, 0.01, 10
TRIALS, SEED = 100, 42
GROUND = {"ASAS-SN", "ZTF", "ATLAS"}      # telescopes on Earth share the rhythm of day and night
OUT = ["star", "verdict", "reason", "first_survey", "period_claimed", "period_found", "agrees", "depth", "depth_err",
       "sigma", "n_inside", "n_events", "sigma_without_best_event", "false_alarm", "clock_error_at_others_d",
       "others_depth", "others_err", "others_sigma", "others_n", "half_or_double", "surveys", "dropped"]

def offset(t, P, T0):
    """Days to the nearest predicted centre, between -P/2 and P/2."""
    return (np.asarray(t) - T0 + P / 2) % P - P / 2

def prepare(t, f, fe, s, P, T0, D):
    """Bring every series to baseline 0, drop bright outliers, enlarge errors that are too small."""
    keep, dropped = [], []
    for sid in np.unique(s):
        i = np.flatnonzero((s == sid) & np.isfinite(t) & np.isfinite(f) & np.isfinite(fe) & (fe > 0) & (f > 0))
        out = np.abs(offset(t[i], P, T0)) > D
        if out.sum() < 5:
            dropped.append(int(sid))
            continue
        base = np.median(f[i][out])
        y, e = f[i] / base - 1, fe[i] / base
        spread = 1.4826 * np.median(np.abs(y[out] - np.median(y[out])))
        good = y <= 5 * max(spread, np.median(e))
        i, y, e, out = i[good], y[good], e[good], out[good]
        extra = max(0.0, 1.4826 ** 2 * np.median(y[out] ** 2) - np.median(e[out]) ** 2)
        keep.append((t[i], y, np.sqrt(e ** 2 + extra), np.full(i.size, sid)))
    if not keep:
        return *(np.empty(0) for _ in range(4)), dropped
    t, y, e, s = (np.concatenate(c) for c in zip(*keep))
    o = np.argsort(t, kind="stable")
    return t[o], y[o], e[o], s[o].astype(int), dropped

def window_depth(t, y, e, P, T0, D, use=None):
    """Depth in the predicted window against the light beside it. A dimming is positive."""
    x = np.abs(offset(t, P, T0))
    a, b = x <= D / 2, (x > D) & (x <= max(3 * D, 0.2 * P))
    if use is not None:
        a, b = a & use, b & use
    if b.any():                       # far too low points beside the window do not belong to the undisturbed light
        middle = np.median(y[b])
        b &= y >= middle - 5 * max(1.4826 * np.median(np.abs(y[b] - middle)), np.median(e[b]))
    r = {"depth": math.nan, "err": math.nan, "sigma": math.nan, "n": int(a.sum()), "beside": int(b.sum()),
         "events": np.unique(np.round((t[a] - T0) / P)).size}
    if a.any() and b.any():
        wa, wb = 1 / e[a] ** 2, 1 / e[b] ** 2
        r["depth"] = float((wb * y[b]).sum() / wb.sum() - (wa * y[a]).sum() / wa.sum())
        r["err"] = float(math.sqrt(1 / wa.sum() + 1 / wb.sum()))
        r["sigma"] = r["depth"] / r["err"]
    return r

def without_best_event(t, y, e, P, T0, D):
    """Significance after the strongest single event is taken out. One event is no repetition."""
    inside, cycle = np.abs(offset(t, P, T0)) <= D / 2, np.round((t - T0) / P)
    best = min(np.unique(cycle[inside]), key=lambda c: (y / e ** 2)[inside & (cycle == c)].sum(), default=None)
    return window_depth(t, y, e, P, T0, D, use=cycle != best)["sigma"]

def without_extreme_point(t, y, e, P, T0, D):
    """Significance after the most helpful point is taken out, inside or beside the window."""
    x, result = np.abs(offset(t, P, T0)), []
    for zone, sign in ((x <= D / 2, 1), ((x > D) & (x <= max(3 * D, 0.2 * P)), -1)):
        use, i = np.ones(t.size, bool), np.flatnonzero(zone)
        if i.size:
            use[i[np.argmin(sign * y[i] / e[i] ** 2)]] = False
        result.append(window_depth(t, y, e, P, T0, D, use=use)["sigma"])
    return min(result)

def period_grid(P, D, span, width=0.02, cap=20000):
    """Build a period grid around P with phase drift at most D/4 over span."""
    if isinstance(cap, bool) or not isinstance(cap, (int, np.integer)) or cap < 1:
        raise ValueError("cap must be a positive integer")
    if (not all(np.ndim(v) == 0 and np.isfinite(v) for v in (P, D, span, width))
            or P <= 0.0 or D <= 0.0 or span <= 0.0 or not (0.0 < width < 1.0)):
        raise ValueError("require finite P > 0, D > 0, span > 0, and 0 < width < 1")
    lo, hi = P * (1.0 - width), P * (1.0 + width)
    if D >= lo:
        raise ValueError("duration D must be smaller than shortest period P*(1-width)")
    n = max(1, int(np.ceil((hi - lo) / (P * D / (4.0 * span))))) + 1
    if n > cap:
        raise ValueError(f"period grid needs {n} periods, exceeding cap {cap}")
    return np.linspace(lo, hi, n, dtype=float), float((hi - lo) / (n - 1))

def box_search(t, y, e, periods, D):
    """Run box least squares for fixed duration D across trial periods."""
    t, y, e, periods = (np.asarray(a, dtype=float) for a in (t, y, e, periods))
    if any(a.ndim != 1 for a in (t, y, e, periods)) or np.ndim(D) != 0:
        raise ValueError("t, y, e, periods must be 1D arrays and D a scalar")
    if not (t.size == y.size == e.size) or t.size < 4 or periods.size == 0:
        raise ValueError("t, y, e must match with >= 4 points and periods non-empty")
    if (not all(np.all(np.isfinite(a)) for a in (t, y, e, periods, D))
            or np.any(e <= 0.0) or D <= 0.0 or np.any(periods <= D)):
        raise ValueError("inputs must be finite with e > 0, D > 0, and periods > D")
    # Subtract weighted mean so undisturbed flux is centred at zero.
    w = 1.0 / (e * e)
    total_w = float(np.sum(w))
    wy = w * (y - float(np.sum(w * y)) / total_w)
    t0 = float(np.min(t))
    dt = t - t0
    best_score, best_centre = np.zeros(periods.size), np.full(periods.size, np.nan)
    for i, p in enumerate(periods):
        n_bins = int(np.ceil(p / (D / 4.0)))
        bins = (((dt / p) % 1.0) * n_bins).astype(np.intp) % n_bins
        bw = np.bincount(bins, weights=w, minlength=n_bins)
        bwy = np.bincount(bins, weights=wy, minlength=n_bins)
        bn = np.bincount(bins, minlength=n_bins)
        # Slide a 4-bin cyclic window using cumulative sums.
        arr = np.vstack((bw, bwy, bn))
        cs = np.cumsum(np.hstack((np.zeros((3, 1)), arr, arr[:, :3])), axis=1)
        win_w, win_wy, win_n = cs[:, 4:] - cs[:, :-4]
        frac = 1.0 - win_w / total_w
        valid = np.flatnonzero((win_n >= 3) & (win_w > 0.0) & (frac > 0.0))
        if valid.size > 0:
            scores = -win_wy[valid] / (np.sqrt(win_w[valid]) * np.sqrt(frac[valid]))
            k = int(np.argmax(scores))
            if scores[k] > 0.0:
                best_score[i] = float(scores[k])
                best_centre[i] = t0 + ((int(valid[k]) + 2.0) % n_bins) * (p / n_bins)
    return best_score, best_centre

def false_alarm(t, y, e, P, T0, D, periods, score):
    """How often noise alone reaches the score. First the dimming, and a second one of the same rhythm if
    there is one, are replaced by light from beside them. Then the time line is cut into cells at gaps and
    every cell gets the light of a randomly chosen cell. Noise inside a cell, which is longer than the
    dimming or a single night, stays together. With fewer than 8 cells no statement is possible: 1."""
    rng, y, e = np.random.default_rng(SEED), y.copy(), e.copy()
    masked = np.zeros(t.size, bool)
    def blank(centre):
        x = np.abs(offset(t, P, centre))
        for m in (masked | (x <= D), masked | (x <= D / 2)):
            if (~m).sum() >= 5:
                out = np.flatnonzero(~m)          # neighbouring points stay together
                pick = out[(rng.integers(out.size) + np.arange(m.sum())) % out.size]
                y[m], e[m] = y[pick], e[pick]
                masked[m] = True
                return
    blank(T0)
    second, centre = box_search(t, y, e, np.array([P]), D)
    if second[0] > 5:
        blank(centre[0])
    longest, cells, start = max(1.5 * D, min(5 * D, float(np.ptp(t)) / 20)), [], 0
    for i in range(1, t.size + 1):
        if i == t.size or t[i] - t[i - 1] > D / 2 or t[i] - t[start] > longest:
            cells.append(np.arange(start, i))
            start = i
    if len(cells) < 8:
        return 1.0
    size = np.array([c.size for c in cells])
    def lend(cell):
        """Light of a random cell of at least this size, or of several cells in a row. Nothing is copied twice."""
        big = np.flatnonzero(size >= cell.size)
        if big.size >= 3:
            return cells[rng.choice(big)][:cell.size]
        start = rng.integers(t.size)
        return (start + np.arange(cell.size)) % t.size
    hits = 0
    for k in range(1, TRIALS + 1):
        donor = np.concatenate([lend(c) for c in cells])
        hits += box_search(t, y[donor], e[donor], periods, D)[0].max() >= score
        if hits == 3:
            break
    return (hits + 1) / (k + 1)

def fit_clock(t, y, e, P, T0, D, step):
    """Period and centre from one survey alone, near P. Returns P, centre, and the 2 sigma range of both."""
    w = 1 / e ** 2
    z = w * (y - (w * y).sum() / w.sum())
    ref = T0 + round((float(np.average(t, weights=w)) - T0) / P) * P
    periods, shifts = P + step * np.linspace(-2, 2, 81), D * np.linspace(-1, 1, 21)
    score = np.zeros((81, 21))
    for i, p in enumerate(periods):
        x = offset(t, p, ref)
        for j, d in enumerate(shifts):
            m = np.abs(x - d) <= D / 2
            score[i, j] = -z[m].sum() / math.sqrt(w[m].sum()) if m.any() else 0
    i, j = np.unravel_index(score.argmax(), score.shape)
    ok = score > math.sqrt(max(score[i, j] ** 2 - 4, 0))
    if score[i, j] <= 0 or ok[0].any() or ok[-1].any():
        return periods[i], ref + shifts[j], math.inf, D     # the clock is not held on both sides
    return periods[i], ref + shifts[j], np.ptp(periods[ok.any(1)]) / 2, max(np.ptp(shifts[ok.any(0)]) / 2, D / 20)

def others_see_it(t, y, e, P, T0, D, depth):
    """At least two events, not carried by one event or one point, and a similar depth."""
    w = window_depth(t, y, e, P, T0, D)
    rest = min(without_extreme_point(t, y, e, P, T0, D), without_best_event(t, y, e, P, T0, D))
    good = (w["n"] >= 3 and w["beside"] >= 5 and w["events"] >= 2 and w["sigma"] >= MIN_OTHER_SIGMA
            and rest >= MIN_REST_SIGMA and 1 / 3 < w["depth"] / depth < 3)
    return w if good else None

RANK = ["confirmed", "seen in two surveys", "seen in one survey", "undecided", "not confirmed"]

def check_star(claim, t, f, fe, series, survey):
    """All steps for one star. Returns one row for the output."""
    P, perr, T0, D = (claim[k] for k in ("period_d", "period_err", "t0", "duration_d"))
    row = dict.fromkeys(OUT, "")
    row.update(star=claim["star"], period_claimed=P)
    names, sid = np.unique([f"{a}:{b}" for a, b in zip(survey, series)], return_inverse=True)
    home = {i: survey[sid == i][0] for i in range(names.size)}
    t, y, e, s, dropped = prepare(t, f, fe, sid, P, T0, D)
    row["dropped"] = ",".join(names[i] for i in dropped)
    sv = np.array([home[i] for i in s])
    alone = {v: window_depth(t[sv == v], y[sv == v], e[sv == v], P, T0, D)
             for v in sorted(set(sv)) if (sv == v).sum() >= 20}
    row["surveys"] = ", ".join(f"{v} {w['depth']:.4f} ({w['sigma']:.1f} sigma, {w['n']})" for v, w in alone.items())
    if not alone:
        return row | {"verdict": "undecided", "reason": "no survey with 20 usable points"}
    # The longest survey that sees the dimming clearly comes first. If it fails, the next one is asked.
    strong = [v for v, w in alone.items() if w["sigma"] >= MIN_SIGMA]
    order = (sorted(strong, key=lambda v: -np.ptp(t[sv == v])) if strong
             else [max(alone, key=lambda v: np.nan_to_num(alone[v]["sigma"], nan=-99))])
    results = [ask(row, first, alone, sv, t, y, e, P, perr, T0, D) for first in order]
    return min(results, key=lambda r: RANK.index(r["verdict"]))

def ask(row, first, alone, sv, t, y, e, P, perr, T0, D):
    """One survey sets the clock, the others answer."""
    one, w = sv == first, alone[first]
    t1, y1, e1 = t[one], y[one], e[one]
    try:
        periods, step = period_grid(P, D, float(np.ptp(t1)))
    except ValueError as x:
        return row | {"verdict": "undecided", "reason": str(x), "first_survey": first}
    # Single far too low points must not steer the search.
    floor = -3 * max(np.nan_to_num(w["depth"]), 0) - 5 * float(np.median(e1))
    score = box_search(t1, np.maximum(y1, floor), e1, periods, D)[0]
    b = int(score.argmax())
    Pf = float(periods[b])
    agrees = abs(Pf - P) <= max(2 * step, 3 * perr)
    rest = without_best_event(t1, y1, e1, P, T0, D)
    alarm = false_alarm(t1, np.maximum(y1, floor), e1, P, T0, D, periods, float(score[b])) if w["sigma"] > 3 else 1.0
    mid = window_depth(t1, y1, e1, P, T0 + P / 2, D)
    odd, even = (window_depth(t1, y1, e1, 2 * P, T0 + k * P, D) for k in (0, 1))
    note = ""
    if mid["sigma"] > 5 and abs(mid["depth"] - w["depth"]) < 3 * math.hypot(mid["err"], w["err"]):
        note = "half the period fits as well"
    elif abs(odd["depth"] - even["depth"]) > 5 * math.hypot(odd["err"], even["err"]):
        note = "two different depths, double period likely"
    row = row | dict(first_survey=first, period_found=f"{Pf:.7g}", agrees="yes" if agrees else "no", depth=f"{w['depth']:.5f}",
               depth_err=f"{w['err']:.5f}", sigma=f"{w['sigma']:.1f}", n_inside=w["n"], n_events=w["events"],
               sigma_without_best_event=f"{rest:.1f}", false_alarm=f"{alarm:.4f}", half_or_double=note)
    fails = [text for bad, text in (
        (not w["sigma"] >= MIN_SIGMA, f"weaker than {MIN_SIGMA:g} sigma"),
        (not rest >= MIN_REST_SIGMA, "rests on one single event"),
        (alarm >= MAX_FALSE_ALARM, "noise alone could do it, or too few data to tell"),
        (not agrees, f"another period fits better, {Pf:.6g} d")) if bad]
    if fails:
        no = w["n"] >= MIN_POINTS and w["events"] >= 2 and w["sigma"] < 3 and score[b] < MIN_SIGMA
        return row | {"verdict": "not confirmed" if no else "undecided", "reason": ", ".join(fails)}
    row.update(verdict="seen in one survey", reason="no other survey shows it well enough")
    t2, y2, e2 = t[~one], y[~one], e[~one]
    if t2.size < 20:
        return row
    P1, T1, dP, dT = fit_clock(t1, np.maximum(y1, floor), e1, Pf, T0 + round((float(np.median(t1)) - T0) / P) * P, D, step)
    loose = dT + dP * float(np.median(np.abs(t2 - T1))) / P1
    row["clock_error_at_others_d"] = f"{loose:.3g}"
    for clock, verdict, reason in (((P1, T1), "confirmed", f"{first} alone predicts it, the others see it"),
                                   ((P, T0), "seen in two surveys", "both dim at the claimed times")):
        if clock == (P1, T1) and loose > D / 2:
            continue
        h = others_see_it(t2, y2, e2, *clock, D, w["depth"])
        if h and set(alone) <= GROUND and min(abs(P * k - 1) for k in (0.5, 1, 2, 3, 4)) < 0.005:
            verdict, reason = "undecided", "a rhythm of the Earth's day cannot be ruled out from the ground"
        if h:
            return row | {"verdict": verdict, "reason": reason, "others_depth": f"{h['depth']:.5f}",
                          "others_err": f"{h['err']:.5f}", "others_sigma": f"{h['sigma']:.1f}", "others_n": h["n"]}
    return row

def read(path, columns):
    with open(path, encoding="utf-8-sig", newline="") as fh:
        rows = list(csv.DictReader(fh, delimiter=";"))
    if not rows or any(c not in rows[0] for c in columns):
        raise SystemExit(f"{path}: needs the columns {', '.join(columns)}")
    return rows

def main(points, claims, out):
    data = {}
    for r in read(points, ("star", "series", "survey", "t", "flux", "flux_err")):
        data.setdefault(r["star"], []).append(r)
    result = []
    for c in read(claims, ("star", "period_d", "period_err", "t0", "duration_d")):
        empty = [k for k in ("period_d", "period_err", "t0", "duration_d") if not c[k].strip()]
        if empty or c["star"] not in data:
            why = "missing " + ", ".join(empty) if empty else "no measurements"
            result.append(dict.fromkeys(OUT, "") | {"star": c["star"], "verdict": "undecided", "reason": why})
            continue
        c.update({k: float(c[k]) for k in ("period_d", "period_err", "t0", "duration_d")})
        if not (0 < c["duration_d"] < c["period_d"] / 2 and c["period_err"] >= 0):
            raise SystemExit(f"{c['star']}: impossible period, error or duration")
        rows = data[c["star"]]
        result.append(check_star(c, *(np.array([float(r[k]) for r in rows]) for k in ("t", "flux", "flux_err")),
                                 *(np.array([r[k] for r in rows]) for k in ("series", "survey"))))
    with open(out, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, OUT, delimiter=";", lineterminator="\n")
        w.writeheader()
        w.writerows(result)

def selftest():
    rng = np.random.default_rng(SEED)
    P, T0, D = 7.3, 3.0, 0.4
    A, B = np.sort(rng.uniform(0, 1500, 1500)), np.arange(400, 480, 0.05)      # uneven and even sampling
    noise = lambda T: rng.normal(0, 0.012, T.size)
    dip = lambda T, depth=0.05, P=P, T0=T0: -depth * (np.abs(offset(T, P, T0)) <= D / 2)
    def run(parts, P=P, perr=0.0005, T0=T0):
        """parts: (survey, times, change of light, zero point). A series of 4 points is always added."""
        parts = [*parts, ("C", np.array([1.0, 2.0, 5.0, 6.0]), np.zeros(4), 1.0)]
        t, S = np.concatenate([p[1] for p in parts]), np.concatenate([[p[0]] * p[1].size for p in parts])
        f = np.concatenate([(1 + p[2]) * p[3] for p in parts])
        claim = {"star": "x", "period_d": P, "period_err": perr, "t0": T0, "duration_d": D}
        return check_star(claim, t, f, np.full(t.size, 0.01), np.full(t.size, "1"), S)
    a, b = ("A", A, noise(A) + dip(A), 1.0), ("B", B, noise(B) + dip(B), 80.0)
    flat_a, flat_b = ("A", A, noise(A), 1.0), ("B", B, noise(B), 80.0)
    r = run([a, b])                                             # same series name in both surveys
    assert r["verdict"] == "confirmed" and abs(float(r["depth"]) - 0.05) < 0.006 and r["dropped"] == "C:1", r
    far = np.arange(5000, 5070, 0.05)                           # two short surveys far apart
    r = run([b, ("F", far, noise(far) + dip(far), 1.0)])
    assert r["verdict"] == "seen in two surveys", r
    assert run([b])["verdict"] == "seen in one survey"          # evenly sampled, noise test must pass
    assert run([a])["verdict"] == "seen in one survey"
    assert run([a, flat_b])["verdict"] == "seen in one survey"
    assert run([a, ("B", B, noise(B) + dip(B, T0=T0 + 2), 1.0)])["verdict"] == "seen in one survey"  # other times
    bad = flat_b[2].copy()
    bad[np.argmin(np.abs(offset(B, P, T0)))] = -0.9
    assert run([a, ("B", B, bad, 80.0)])["verdict"] == "seen in one survey"             # one bad point
    assert run([flat_a, flat_b])["verdict"] == "not confirmed"
    once = -0.05 * (np.abs(B - (T0 + 60 * P)) <= D / 2)
    assert run([("B", B, noise(B) + once, 1.0)])["verdict"] in ("undecided", "not confirmed")
    assert run([("A", A, noise(A) + 0.05 * A / 1500, 1.0)])["verdict"] in ("undecided", "not confirmed")
    assert run([a, b], P=2 * P)["half_or_double"] == "half the period fits as well"
    r = run([a, b], P=1.01 * P)
    assert r["agrees"] == "no" and r["verdict"] == "undecided", r
    day = np.arange(200) + rng.uniform(-0.15, 0.15, 200)        # every eclipse falls into the daytime
    assert run([("A", day, noise(day), 1.0)], P=1.0, T0=0.5)["verdict"] == "undecided"
    two = [(n, T, noise(T) + dip(T, 0.05, 8.0) + dip(T, 0.049, 8.0, T0 + 3.1), 1.0) for n, T in (("A", A), ("B", B))]
    assert run(two, P=8.0)["verdict"] == "confirmed"                                    # second eclipse
    assert run([("A", A, -1.5 + noise(A), 1.0)])["verdict"] == "undecided"              # negative zero point
    slow = np.convolve(rng.normal(0, 0.012, B.size + 7), np.ones(8) / 8 ** 0.5, "valid")
    assert run([("B", B, slow, 1.0)])["verdict"] in ("undecided", "not confirmed")      # slow noise
    third = [(n, T, noise(T) + dip(T, 0.05, 8.0) + dip(T, 0.053, 8.0, T0 + 3.1), 1.0) for n, T in (("A", A), ("B", B))]
    assert run(third, P=8.0)["verdict"] == "confirmed"          # the other eclipse is the deeper one
    glitch = a[2].copy()
    glitch[[100, 700]] = -6.0, -0.9
    assert run([("A", A, glitch, 1.0), b])["verdict"] == "confirmed"                    # two bad low points
    few = T0 + P * np.arange(60, 90)
    few = np.concatenate([few[:10], few[10:] + 3.0, [few[29] + 1.0]])
    lone = np.append(np.zeros(30), 0.048)                       # one bright point beside the window
    assert run([a, ("B", few, lone, 1.0)])["verdict"] == "seen in one survey"
    short = np.arange(0, 10, 0.05)
    full = noise(short) + dip(short, 0.05, 1.0, 0.0) + dip(short, 0.05, 1.0, 0.5)
    run([("A", short, full, 1.0)], P=1.0, T0=0.0)               # no undisturbed light left, must not crash
    night = np.concatenate([T0 + 3 * P * k + np.linspace(-0.12, 0.12, 5) for k in range(4)])
    assert run([("A", night, -0.05 + noise(night), 1.0)])["verdict"] in ("undecided", "not confirmed")   # 4 nights
    # Reviews of the third round.
    two_bad = noise(B[::20])
    two_bad[np.argsort(np.abs(B[::20] - (T0 + 60 * P)))[:2]] = -0.5
    assert run([a, ("B", B[::20], two_bad, 1.0)])["verdict"] == "seen in one survey"    # two bad points, one event
    low = a[2].copy()
    low[np.flatnonzero(np.abs(offset(A, P, T0)) > 1.5 * D)[::45]] = -0.95
    run([("A", A, low, 1.0), b])                                # many bad low points, must not crash
    r = run([("A", A[::3], a[2][::3], 1.0), b], P=P + 0.0004)   # claim a little off
    assert r["verdict"] in ("confirmed", "seen in two surveys"), r
    dawn = [(n, T, noise(T) + dip(T, 0.03, 1.0, 0.0), 1.0) for n, T in (("ASAS-SN", A), ("ZTF", A + 0.01))]
    assert run(dawn, P=1.0, T0=0.0)["verdict"] == "undecided"   # rhythm of the Earth's day
    mixed = np.sort(np.concatenate([np.arange(150) * 3.0, *(500 + 9 * k + np.arange(80) / 960 for k in range(10))]))
    assert run([("A", mixed, noise(mixed) + dip(mixed, 0.08), 1.0), b])["verdict"] != "not confirmed"
    print("SELFTEST OK 26")

if __name__ == "__main__":
    if sys.argv[1:] == ["--selftest"]:
        selftest()
    elif len(sys.argv) == 4:
        main(*sys.argv[1:])
    else:
        raise SystemExit(__doc__)
