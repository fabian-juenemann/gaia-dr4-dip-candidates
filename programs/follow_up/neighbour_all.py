"""Can a listed neighbour be the source of the marked Gaia event? Rule: NEIGHBOUR_ALL_RULE.md, for all examined stars.

python follow_up/neighbour_all.py gaia OUT --table STARS_V2.csv --field FIELD.parquet --visits LIGHTCURVE.parquet
    Events and neighbours of the examined stars, from tables of Gaia DR4 that you have already. INPUT.md names the columns.
python follow_up/neighbour_all.py esa OUT [--levels LEVELS.csv]
    Own Gaia light curves of the neighbours. Whole columns of whole public ESA files, never one star.
    CAREFUL: for our 2,649 stars this loaded 95 GB. With --levels the confirmed stars of level 2 come before the others.
python follow_up/neighbour_all.py judge OUT
    neighbours_all.csv (one line per star) and detail.jsonl (one line per star with all neighbours).
python follow_up/neighbour_all.py --selftest     invented data only
All three use the same folder OUT. Files that are loaded already are not loaded again. gaia and esa need pyarrow. Event, share of light and
points are the code of our earlier check of 19 stars, which the rule calls NEIGHBOUR19.
"""
import argparse, csv, json, math, os, pickle, re, sys, time
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import numpy as np

ESA = "https://cdn.gea.esac.esa.int/Gaia/gdr4/Photometry/EpochPhotometry/"
LC = ["g_time", "g_flux", "g_flux_error_renormalized", "g_flux_error", "bp_flux", "rp_flux", "scan_pos_angle", "valid", "marked"]
NB = ["source_id", "ra", "dec", "ref_epoch", "pmra", "pmdec", "phot_g_mean_mag", "phot_g_mean_flux"]
NEAR, BRIGHT, MARGIN, THREADS = 5.0, 12.0, 10.0, 12
ANSWERS = ("no listed neighbour can do it", "this star", "a neighbour is the likely source", "cannot be decided")


def tdb(t): return t - 1.550519768e-8 * (t + 2455197.5 - 2443144.5003725)
def mad(x): x = np.asarray(x, float); return 1.4826 * float(np.median(abs(x - np.median(x)))) if len(x) else float("nan")
def arr(x): return np.array([np.nan if v is None else v for v in x], float)
def rnd(x, k=5): return None if x is None or not np.isfinite(x) else float(f"{x:.{k}g}")


# ---------- the event of the star ----------
def event(s):
    """Main visit, event visits, change and error, as in NEIGHBOUR19."""
    L = s["lc"]
    t, f = tdb(arr(L["g_time"])), arr(L["g_flux"])
    ok, mk = np.array(L["valid"], bool) & np.isfinite(f), np.array(L["marked"], bool)
    e, e2 = arr(L["g_flux_error_renormalized"]), arr(L["g_flux_error"])
    e, b = np.where(np.isfinite(e), e, e2), ok & ~mk
    if b.sum() < 5:
        raise ValueError("fewer than 5 usable unmarked visits")
    F0 = float(np.median(f[b]))
    y, e = f / F0 - 1, e / F0
    sig = np.fmax(e, mad(y[b]))
    i = int(np.nanargmin(abs(t - s["zero"]))) if np.isfinite(s["zero"]) else 0
    if not (abs(t[i] - s["zero"]) < 2e-3 and ok[i] and mk[i]):
        c = np.where(ok & mk)[0]
        if not len(c):
            raise ValueError("no marked visit with a usable G value")
        i = int(c[np.argmax(abs(y[c]) / sig[c])])
    sg = 1 if y[i] > 0 else -1
    ev = np.where(ok & mk & (y * sg > 0) & (abs(y) >= .5 * abs(y[i])))[0]
    return dict(i=i, t=t, y=y, s=sig, ok=ok, mk=mk, sign=sg, ev=ev, need=float(abs(y[i]) - 2 * sig[i]))


# ---------- how much light of a neighbour can reach the window ----------
def share(x, y, h):
    """Upper limit of the share of a neighbour's light in the G window. x along, y across the scan, arcsec (NEIGHBOUR19 point 3)."""
    sa, sc = .106 / 2.3548, .40 / 2.3548
    P = lambda u, H, s: .5 * (math.erf((H - u) / s / 2 ** .5) + math.erf((H + u) / s / 2 ** .5))
    w, f = P(x, h, sa) * P(y, 1.0608, sc), .0072 / max(math.hypot(x, y), 1e-3) ** 3
    if abs(y) < 1.5: f += .0066 / max(x * x, 1e-6)
    if abs(x) < 1.0: f += .057 / max(y * y, 1e-6)
    return min(1., w + 5 * f)


_worst = {}
def share_worst(r, h):
    """The largest share over all scan directions, never smaller for a closer neighbour."""
    if h not in _worst:
        g = np.arange(0, 60, .1)
        a = np.radians(np.r_[np.arange(0, 90, .5), 90])
        w = np.array([max(share(q * math.sin(b), q * math.cos(b), h) for b in a) for q in g])
        _worst[h] = np.maximum.accumulate(w[::-1])[::-1]
    return float(_worst[h][min(int(r / .1), 599)])


def votes(v, main):
    """v: visit -> S, N or open"""
    if not v: return "no data"
    s, n = [k for k in v if v[k] == "S"], [k for k in v if v[k] == "N"]
    if (v.get(main) == "S" or s and len(s) >= .5 * len(v)) and not n: return "S"
    if (v.get(main) == "N" or n and len(n) >= .5 * len(v)) and not s: return "N"
    return "open"


def own_gaia(E, L, FT, sep):
    """Point 1: the neighbour's own light in the same passage. Gives the vote, the numbers and the chance of an N in a normal visit."""
    t, f, e = tdb(L[0]), L[1], L[2]
    m = np.isfinite(t) & np.isfinite(f)
    t, f, e = t[m], f[m], e[m]
    if len(t) < 10: return "no data", None
    tm = E["t"][E["mk"] & np.isfinite(E["t"])]
    hit = np.min(abs(t[:, None] - tm[None, :]), axis=1) * 86400 <= 5
    if (~hit).sum() < 8: return "no data", None
    m0, sg, v, main = float(np.median(f[~hit])), E["sign"], {}, None
    if not m0 > 0: return "no data", None
    ns = mad(f[~hit] / m0)
    err = np.fmax(e / m0, ns)
    change = (f / m0 - 1) * sg
    enough = lambda k, j: change[k] > 3 * err[k] and change[k] * m0 >= abs(E["y"][j]) * FT - 3 * math.hypot(err[k] * m0, E["s"][j] * FT)
    for j in E["ev"]:
        k = np.where(abs(t - E["t"][j]) * 86400 <= 5)[0]
        if not len(k): continue
        k = k[0]
        D = (abs(E["y"][j]) - 2 * E["s"][j]) * FT / m0
        v[int(j)] = "S" if D > 0 and change[k] + 3 * err[k] < D else "N" if enough(k, j) and sep >= 2.5 else "open"
        if j == E["i"] or main is None:
            main = dict(main_visit=bool(j == E["i"]), change=rnd(change[k] * sg), error=rnd(err[k]), needed=rnd(D * sg))
    if not v: return "no data", dict(values=len(t), measured_in_event=0)
    chance = float(np.mean([bool(enough(k, E["i"])) for k in np.where(~hit)[0]])) if sep >= 2.5 else 0.
    return votes(v, E["i"]), dict(main, values=len(t), measured_in_event=len(v), S=sum(x == "S" for x in v.values()), N=sum(x == "N" for x in v.values()), chance_N=rnd(chance, 3))


# ---------- one star ----------
def place(s):
    """Neighbours with position, motion and light ratio q (None without a mean flux). The star itself is left out."""
    T = next(r for r in s["field"] if r["source_id"] == s["sid"])
    ok = lambda x: x is not None and x == x
    out, c0 = [], math.cos(math.radians(T["dec"]))
    for r in s["field"]:
        if r["source_id"] == s["sid"]: continue
        x, y = ((r["ra"] - T["ra"] + 180) % 360 - 180) * c0 * 3600, (r["dec"] - T["dec"]) * 3600
        mv = [((r[k] if ok(r[k]) else 0) - (T[k] if ok(T[k]) else 0)) / 1e3 for k in ("pmra", "pmdec")]
        f = r["phot_g_mean_flux"]
        q = f / T["phot_g_mean_flux"] if ok(f) and f > 0 else None
        qm = 2 * 10 ** (-.4 * (r["phot_g_mean_mag"] - T["phot_g_mean_mag"])) if ok(r["phot_g_mean_mag"]) else None
        out.append(dict(sid=r["source_id"], x=x, y=y, mx=mv[0], my=mv[1], sep=math.hypot(x, y), q=q, qm=qm, g=r["phot_g_mean_mag"] if ok(r["phot_g_mean_mag"]) else None))
    return T, sorted(out, key=lambda d: d["sep"])


def limit(E): return 1. if E["sign"] < 0 else 100.
def enough_light(E, q): return q is None or max(0., E["need"]) / q <= limit(E)


def judge(s, light, depth=None):
    """The answer for one star. light: source -> (time, flux, error) of the neighbours."""
    T, N = place(s)
    asked = dict(neighbours_listed=len(N))
    try:
        E = event(s)
    except ValueError as why:
        return dict(asked, result=ANSWERS[3], reason=str(why), result_with_magnitudes=ANSWERS[3], asassn_mixing="unknown", tess_mixing="unknown"), []
    i, sg, ev, need, lim = E["i"], E["sign"], E["ev"], E["need"], limit(E)
    FT, h = T["phot_g_mean_flux"], .0589328 * (6 if T["phot_g_mean_mag"] > 16 else 9)
    psi = np.radians(arr(s["lc"]["scan_pos_angle"]))
    yrs = (E["t"] + 2455197.5 - 2451545) / 365.25 + 2000 - T["ref_epoch"]
    un = E["ok"] & ~E["mk"]
    xp = arr(s["lc"]["bp_flux"]) + arr(s["lc"]["rp_flux"])
    ux = un & np.isfinite(xp)
    xpy = xp / np.median(xp[ux]) - 1 if ux.sum() > 10 else xp * np.nan
    for d in N:
        X, Y = d["x"] + d["mx"] * yrs, d["y"] + d["my"] * yrs
        d["al"], d["ac"] = X * np.sin(psi) + Y * np.cos(psi), X * np.cos(psi) - Y * np.sin(psi)
        d["close"] = min(d["sep"], float(np.hypot(X[i], Y[i])))
    blend = sum((d["q"] or 0) for d in N if abs(d["al"][i]) <= 1.77 and abs(d["ac"][i]) <= 1.06)
    dirs = []
    for a in (np.degrees(psi[j]) % 180 for j in ev if np.isfinite(psi[j])):
        if all(min(abs(a - b), 180 - abs(a - b)) > 10 for b in dirs): dirs.append(a)
    seen = [j for j in ev if np.isfinite(psi[j])]

    def state(d, q):
        """too faint, out of reach, constant, hit or open, with the points"""
        if q is not None and not enough_light(E, q): return "too faint", {}, None
        L = light.get(d["sid"])
        pt, det = {}, None
        pt["own_gaia"], det = own_gaia(E, L, FT, d["sep"]) if L is not None else ("no data", None)
        if q is None: return "open", pt, det
        Dj = lambda j: max(0., abs(E["y"][j]) - 2 * E["s"][j]) / q
        pt["reach"] = votes({int(j): "S" if Dj(j) / share(d["al"][j], d["ac"][j], h) > lim else "open" for j in ev if np.isfinite(d["al"][j])}, i)
        pt["depth"] = "no data"
        if np.isfinite(d["al"][i]) and abs(d["al"][i]) <= 1.77 and abs(d["ac"][i]) <= 1.06 and np.isfinite(xpy[i]):
            y0, w0 = abs(E["y"][i]), share(d["al"][i], d["ac"][i], h)
            st, nb, a, e = y0 / (1 + blend), (min(y0 / w0, q) if sg < 0 else y0 / w0) / (1 + blend), xpy[i] * sg, mad(xpy[ux])
            pt["depth"] = "open" if a < 5 * e or nb < 2 * st else "S" if st / 1.6 <= a <= 1.6 * st and a + 3 * e < nb / 1.5 else "N" if a - 3 * e > 1.6 * st and a >= .5 * nb else "open"
        inw = (abs(d["al"]) <= h) & (abs(d["ac"]) <= 1.26)
        uw = inw[un & np.isfinite(psi)]
        pt["scan_angle"] = "N" if len(seen) >= 3 and len(dirs) >= 3 and inw[seen].all() and len(uw) and uw.mean() < .1 else "open"
        S, Nn = [k for k in pt if pt[k] == "S"], [k for k in pt if pt[k] == "N"]
        far = d["close"] >= NEAR and d["g"] is not None and d["g"] >= BRIGHT and need > 0 and need / q / share_worst(d["close"], h) >= MARGIN * lim
        if not S and (len(Nn) >= 2 or "own_gaia" in Nn): return "hit", pt, det
        if far and not Nn: return "out of reach", pt, det
        return "constant" if len(S) >= 2 and set(S) != {"reach", "depth"} and not Nn else "open", pt, det

    def why_open(d, pt):
        if "N" in pt.values(): return "changes at the same time but other points speak against it" if pt["own_gaia"] == "N" else "has a point against the star"
        if d["now"] is None: return "without a brightness"
        if pt["own_gaia"] == "S": return "constant, but its light can reach the window"
        return ("closer than 5 arcsec" if d["close"] < NEAR else "brighter than G 12" if d["g"] is not None and d["g"] < BRIGHT else "within reach") + (" and not measured in the event" if pt["own_gaia"] == "no data" else " and not measured well enough")

    def answer(st):
        c = Counter(st)
        if sg < 0 and c["too faint"] == len(st): return ANSWERS[0]
        return ANSWERS[2] if c["hit"] else ANSWERS[3] if c["open"] or need <= 0 else ANSWERS[1]

    detail, st1, st2, opens = [], [], [], Counter()
    for d in N:
        d["now"] = d["q"]
        L = light.get(d["sid"])
        if d["now"] is None and L is not None and np.isfinite(L[1]).sum() >= 10 and np.nanmedian(L[1]) > 0:
            d["now"] = float(np.nanmedian(L[1])) / FT
        a, pt, det = state(d, d["now"])
        b = a if d["now"] is not None else state(d, d["qm"])[0]
        st1.append(a), st2.append(b)
        if a == "open": opens[why_open(d, pt)] += 1
        if a != "too faint":
            detail.append(dict(sep=rnd(d["sep"], 4), g=rnd(d["g"], 5), q=rnd(d["now"]), flux_given=d["q"] is not None, change_needed=rnd(need / d["now"]) if d["now"] else None,
                               wmax=rnd(share_worst(d["close"], h), 3), state=a, state_with_magnitude=b, points=pt, own=det))
    c, res = Counter(st1), answer(st1)
    n_enough = len(st1) - c["too faint"]
    possible = n_enough - c["out of reach"]
    if res == ANSWERS[0]:
        why = f"all {len(N)} listed neighbours are too faint" if N else "Gaia lists no neighbour within 45 arcsec"
    elif res == ANSWERS[1]:
        why = f"{n_enough} neighbours have enough light: {c['out of reach']} too far for their light to reach the window, {c['constant']} constant in the same passage" if n_enough else "no listed neighbour has enough light"
    elif res == ANSWERS[2]:
        why = f"{c['hit']} neighbour(s) changed by enough in the same passage"
    else:
        why = "; ".join(f"{n} {k}" for k, n in opens.most_common()) or "the change of the main visit is below twice its error"
    # can the ground data hold another star
    want = max(0., min(need, depth) if depth else need) / (1. if sg < 0 else 100.)
    def mixed(inside):
        known = [d for d in N if d["now"] is not None and inside(d, d["now"])]
        return "yes" if known else "unknown" if any(d["now"] is None and inside(d, 9e9) for d in N) else "no"
    asas = mixed(lambda d, q: (d["sep"] <= 16 or q < 9e8 and share_asassn(d["sep"]) * q >= want) and q >= want)
    tess = mixed(lambda d, q: d["sep"] <= 42 and q >= want)
    own = [x["own"] for x in detail if x["own"] and "chance_N" in x["own"]]
    return dict(asked, result=res, reason=why, neighbours_enough_light=n_enough, neighbours_out_of_reach=c["out of reach"], neighbours_possible=possible, neighbours_constant=c["constant"], neighbours_open=c["open"],
                neighbours_hit=c["hit"], neighbours_without_flux=sum(d["now"] is None for d in N), result_with_magnitudes=answer(st2), ground_mixing=f"ASAS-SN {asas}, TESS {tess}", asassn_mixing=asas, tess_mixing=tess,
                event_kind="dip" if sg < 0 else "brightening", change=rnd(float(E["y"][i])), change_error=rnd(float(E["s"][i])), event_visits=len(ev), measured_in_same_passage=len(own),
                chance_of_a_false_hit=rnd(1 - math.prod(1 - x["chance_N"] for x in own), 3)), detail


_a = {}
def share_asassn(s):
    """Share of a star's light in the 16 arcsec aperture of ASAS-SN at distance s, relative to the target."""
    k = round(s, 1)
    if k not in _a:
        g = np.linspace(-16, 16, 81)
        X, Y = np.meshgrid(g, g)
        f = lambda d: np.exp(-((X - d) ** 2 + Y ** 2) / 2 / (16 / 2.3548) ** 2)[X ** 2 + Y ** 2 <= 256].sum()
        _a[k] = float(f(k) / f(0))
    return _a[k]


# ---------- loading ----------
def save(path, o):
    pickle.dump(o, open(str(path) + ".part", "wb"), 5)
    os.replace(str(path) + ".part", path)


def load_gaia(out, table, field, visits):
    import pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc
    pa.set_cpu_count(4)
    stars = {int(r["star"]): r for r in csv.DictReader(open(table, encoding="utf-8", newline="")) if r["examined"] == "yes"}
    number = {int(r["source_id"]): n for n, r in stars.items()}
    ids = pa.array(sorted(number), pa.int64())
    F = defaultdict(list)
    P = pq.ParquetFile(field)
    for b in P.iter_batches(batch_size=1 << 18, columns=NB + ["target_source_id"], use_threads=False):
        for r in b.filter(pc.is_in(b["target_source_id"], value_set=ids)).to_pylist():
            F[number[r.pop("target_source_id")]].append(r)
    V = {}
    for b in pq.ParquetFile(visits).iter_batches(batch_size=1 << 18, columns=["source_id"] + LC, use_threads=False):
        b = b.filter(pc.is_in(b["source_id"], value_set=ids))
        for r in b.to_pylist():
            d = V.setdefault(number[r["source_id"]], {c: [] for c in LC})
            for c in LC: d[c].append(r[c])
    save(out / "gaia.pkl", {n: dict(sid=int(r["source_id"]), zero=float(r["gaia_event_bjd_tdb"] or "nan") - 2455197.5, field=F[n], lc=V.get(n, {c: [] for c in LC}),
                                    depth=float(r["recalc_depth_percent"]) / 100 if r["recalc_depth_percent"] else None, recalc=r["recalc_result"]) for n, r in stars.items()})
    print("gaia: stars", len(stars), "with neighbours table", len(F), "with visits", len(V), flush=True)


def region(s):
    h = s >> 35
    return f"{h >> 24:X}" + "".join(str((h >> k) & 3) for k in range(22, -1, -2))


def load_esa(out, levels):
    import pyarrow as pa, pyarrow.parquet as pq, pyarrow.compute as pc
    from fetch_rv import web, Remote
    G = pickle.load(open(out / "gaia.pkl", "rb"))
    level = {int(r["star"]): r["level"] for r in csv.DictReader(open(levels, encoding="utf-8", newline=""))} if levels else {}
    first, want = set(), set()
    for n, s in G.items():
        try:
            E = event(s)
        except ValueError:
            continue
        w = {d["sid"] for d in place(s)[1] if enough_light(E, d["q"])}
        want |= w
        if level.get(n) == "2" and s["recalc"] == "confirmed": first |= w
    files = [(p.removeprefix("./"), int(z)) for p, z in (l.split("\t") for l in web(ESA + "_data_file_sizes.txt").decode().splitlines())]
    reg = defaultdict(list)
    for p, z in files: reg[re.search(r"region=([0-9A-F][0-3]*)/", p)[1]].append((p, z))
    by = defaultdict(list)
    for x in want:
        c = region(x)
        r = next((c[:i] for i in range(len(c), 0, -1) if c[:i] in reg), None)
        if r: by[r].append(x)
    parts = out / "esa"
    parts.mkdir(exist_ok=True)
    foot = pickle.load(open(out / "foot.pkl", "rb")) if (out / "foot.pkl").exists() else {}
    def rng(p, z):
        t = web(ESA + p, (z - 65536, z - 1))
        k = int.from_bytes(t[-8:-4], "little")
        if k + 8 > len(t): t = web(ESA + p, (z - 8 - k, z - 1))
        m = pq.read_metadata(pa.BufferReader(b"PAR1" + t[-8 - k:]))
        c = m.schema.names.index("source_id")
        st = [m.row_group(i).column(c).statistics for i in range(m.num_row_groups)]
        return p, min(x.min for x in st), max(x.max for x in st)
    begin = time.time()
    with ThreadPoolExecutor(THREADS) as pool:
        for p, a, b in pool.map(lambda x: rng(*x), [x for r in by for x in reg[r] if x[0] not in foot]): foot[p] = (a, b)
    save(out / "foot.pkl", foot)
    todo = []
    for r, xs in by.items():
        xs = sorted(xs)
        for p, z in reg[r]:
            mine = xs[bisect_left(xs, foot[p][0]):bisect_right(xs, foot[p][1])]
            if mine: todo.append((not first & set(mine), p, z, mine))
    todo.sort()
    left = [x for x in todo if not (parts / (x[1].rsplit("/", 1)[1] + ".pkl")).exists()]
    print("esa: neighbours asked", len(want), "files", len(todo), "of", len(files), "left", len(left), "first group", sum(not x[0] for x in left), "contents read in s", round(time.time() - begin), flush=True)
    def one(job):
        _, p, z, mine = job
        f = Remote(ESA + p, z)
        q = pq.ParquetFile(pa.PythonFile(f, "r"))
        keep = pc.indices_nonzero(pc.is_in(q.read(columns=["source_id"], use_threads=False).column(0), value_set=pa.array(mine, pa.int64())))
        t = [q.read(columns=[c], use_threads=False).column(0).take(keep).to_numpy(zero_copy_only=False) for c in ("source_id", "g_obs_time", "g_flux", "g_flux_error")]
        save(parts / (p.rsplit("/", 1)[1] + ".pkl"), {int(x): tuple(np.asarray(c[t[0] == x], float) for c in t[1:]) for x in np.unique(t[0])})
        return f.loaded
    begin, size = time.time(), 0
    with ThreadPoolExecutor(THREADS) as pool:
        for n, job in enumerate(as_completed([pool.submit(one, x) for x in left]), 1):
            size += job.result()
            if n % 100 == 0 or n == len(left): print(time.strftime("%H:%M:%S"), "esa file", n, "of", len(left), round(size / 1e9, 1), "GB", round((time.time() - begin) / 60, 1), "min", flush=True)
    print("ESA DONE", flush=True)


def run_judge(out):
    G = pickle.load(open(out / "gaia.pkl", "rb"))
    light = {}
    for p in sorted((out / "esa").glob("*.pkl")):
        for x, v in pickle.load(open(p, "rb")).items():
            light[x] = v if x not in light else tuple(np.r_[a, b] for a, b in zip(light[x], v))
    rows = []
    with open(out / "detail.jsonl.part", "w", encoding="utf-8") as h:
        for n in sorted(G):
            r, d = judge(G[n], light, G[n]["depth"])
            rows.append(dict(star=n, **r))
            h.write(json.dumps(dict(star=n, answer=r, neighbours=d)) + "\n")
    os.replace(out / "detail.jsonl.part", out / "detail.jsonl")
    lead = ["star", "result", "reason", "neighbours_possible", "neighbours_constant", "neighbours_open", "ground_mixing"]
    cols = lead + [c for c in max(rows, key=len) if c not in lead]
    with open(out / "neighbours_all.csv.part", "w", encoding="utf-8", newline="") as h:
        w = csv.DictWriter(h, cols, lineterminator="\n", restval="")
        w.writeheader(), w.writerows(rows)
    os.replace(out / "neighbours_all.csv.part", out / "neighbours_all.csv")
    print("light curves", len(light), "stars", len(rows))
    for c in ("result", "result_with_magnitudes", "ground_mixing"): print(c, dict(Counter(r.get(c) for r in rows)))


# ---------- test with invented data ----------
def selftest():
    rng = np.random.default_rng(1)
    t = np.sort(rng.uniform(100, 1900, 60))
    def star(near, dip=-.10, marks=(30,), g=16.5):
        f = 1000 * (1 + rng.normal(0, .002, 60))
        for m in marks: f[m] = 1000 * (1 + dip)
        T = dict(source_id=1, ra=10., dec=0., ref_epoch=2017.5, pmra=0., pmdec=0., phot_g_mean_mag=g, phot_g_mean_flux=1000.)
        field = [T] + [dict(T, source_id=k + 2, ra=10 + x / 3600, dec=y / 3600, phot_g_mean_flux=q and 1000 * q, phot_g_mean_mag=(g - 2.5 * math.log10(q)) if q else gm) for k, (x, y, q, gm) in enumerate(near)]
        n = len(t)
        return dict(sid=1, zero=tdb(t[marks[0]]), field=field, lc=dict(g_time=list(t), g_flux=list(f), g_flux_error_renormalized=[2.] * n, g_flux_error=[2.] * n, bp_flux=[500.] * n, rp_flux=[500.] * n,
                    scan_pos_angle=[90.] * n, valid=[True] * n, marked=[k in marks for k in range(n)]))
    def curve(q, dip=0., noise=.003):
        f = 1000 * q * (1 + rng.normal(0, noise, 60))
        f[30] = 1000 * q * (1 + dip)
        return t.copy(), f, 1000 * q * noise * np.ones(60)
    r = lambda s, light=None, **k: judge(s, light or {}, **k)[0]
    n = None
    checks = {
        "no neighbour": (r(star([]))["result"], ANSWERS[0]),
        "too faint": (r(star([(3, 0, .05, n)]))["result"], ANSWERS[0]),
        "far, normal light: out of reach": (r(star([(30, 0, 1., n)]))["result"], ANSWERS[1]),
        "far, but G 11.5: open": (r(star([(30, 0, 100., n)]))["result"], ANSWERS[3]),
        "far, G 11.5, constant, but could reach": (r(star([(0, 30, 100., n)]), {2: curve(100., noise=.0001)})["result"], ANSWERS[1]),
        "3 arcsec, no data: open": (r(star([(3, 0, .5, n)]))["result"], ANSWERS[3]),
        "3 arcsec, constant": (r(star([(3, 0, .5, n)]), {2: curve(.5)})["result"], ANSWERS[1]),
        "0.3 arcsec, constant, inside the window": (r(star([(.3, 0, .5, n)]), {2: curve(.5)})["result"], ANSWERS[3]),
        "3 arcsec across, bright, dims itself": (r(star([(0, 3, 30., n)], dip=-.02), {2: curve(30., -.4, .002)})["result"], ANSWERS[2]),
        "far neighbour dims too: open": (r(star([(30, 0, 1., n)]), {2: curve(1., -.3)})["result"], ANSWERS[3]),
        "no flux: open": (r(star([(30, 0, None, 20.)]))["result"], ANSWERS[3]),
        "no flux, with magnitude": (r(star([(30, 0, None, 20.)]))["result_with_magnitudes"], ANSWERS[0]),
        "no flux, own light curve": (r(star([(30, 0, None, 16.5)]), {2: curve(1.)})["result"], ANSWERS[1]),
        "brightening, faint neighbour far": (r(star([(30, 0, .05, n)], dip=.10))["result"], ANSWERS[1]),
        "brightening, 3 arcsec": (r(star([(3, 0, .05, n)], dip=.10))["result"], ANSWERS[3]),
        "no marked visit": (r(dict(star([]), zero=float("nan"), lc=dict(star([])["lc"], marked=[False] * 60)))["result"], ANSWERS[3]),
        "mixing none": (r(star([(30, 0, .05, n)]))["ground_mixing"], "ASAS-SN no, TESS no"),
        "mixing far": (r(star([(30, 0, 1., n)]))["ground_mixing"], "ASAS-SN no, TESS yes"),
        "mixing near": (r(star([(10, 0, 1., n)]))["ground_mixing"], "ASAS-SN yes, TESS yes"),
        "mixing by the smaller ground depth": (r(star([(10, 0, .05, n)]), depth=.03)["asassn_mixing"], "yes"),
        "mixing unknown": (r(star([(10, 0, None, 20.)]))["asassn_mixing"], "unknown"),
        "worst share falls": (all(share_worst(a, .35) >= share_worst(a + 1, .35) for a in range(44)), True),
        "worst share is the largest": (all(share_worst(6, .35) >= share(6 * math.sin(a), 6 * math.cos(a), .35) for a in np.linspace(0, 3.1, 50)), True),
    }
    bad = {k: v for k, v in checks.items() if v[0] != v[1]}
    print("SELFTEST", "OK" if not bad else "FAILED", len(checks) - len(bad), "of", len(checks), bad or "")
    return bool(bad)


if __name__ == "__main__":
    if sys.argv[1:] == ["--selftest"]: sys.exit(selftest())
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("step", choices=("gaia", "esa", "judge")), p.add_argument("out", type=Path)
    for x in ("--table", "--field", "--visits", "--levels"): p.add_argument(x, type=Path)
    a = p.parse_args()
    if a.step == "gaia" and not (a.table and a.field and a.visits): p.error("gaia needs --table, --field and --visits")
    a.out.mkdir(parents=True, exist_ok=True)
    if a.step == "gaia": load_gaia(a.out, a.table, a.field, a.visits)
    elif a.step == "esa": load_esa(a.out, a.levels)
    else: run_judge(a.out)

