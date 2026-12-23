"""Did a star get darker or brighter in earlier decades too? Rule: OLD_ARCHIVES_RULE.md and additions 1 and 2.

python follow_up/old_archives.py fetch dasch|asas STARS.csv RAW [--star N]
python follow_up/old_archives.py judge RAW OUT.json
python follow_up/old_archives.py --selftest [full]
STARS.csv is the table stars.csv of the release. fetch asks the archive, one question at a time, and stores the answers in the
folder RAW. It tells the archive where the star stands. Finished stars are left out when it is started again. It stops when the
archive refuses. judge reads the folder and asks nobody. RAW holds sky positions, so do not publish it.
"""
import csv, io, json, math, re, sys, tempfile, time, urllib.error, urllib.parse, urllib.request
from pathlib import Path
import numpy as np

# star: (direction, percent, length in days), see the table in the rule
STARS = {50: (-1, 80.2, 330), 78: (1, 12.0, 335), 3716: (1, 17.7, 1000), 18080: (1, 11.3, 300),
         46: (1, 14.6, 670), 1350: (1, 33.4, 108), 309: (-1, 25.5, 121), 10056: (1, 15.3, 184),
         1456: (1, 16.5, 120), 15448: (1, 30.6, 100)}
USE = {"dasch": list(STARS), "asas": [78, 18080, 46, 1350, 309, 1456, 15448]}
FLOOR = {"dasch": 0.07, "asas": 0.04}
JD_END = 2456863.5                         # 25 July 2014, the start of Gaia
NCOMP, MINCOMP = 7, 5
AGENT = "lightcurve-client/1.0"
PAUSE = {"dasch": 100, "asas": 3}          # seconds before each question. DASCH refused at shorter pauses, and sometimes even then


def size_mag(star):
    sign, pct, _ = STARS[star]
    return abs(2.5 * math.log10(1 + pct / 100 if sign < 0 else 1 - pct / 100))


# ---------------------------------------------------------------- the rule
# A light curve is a dict of arrays: t (JD), m (mag), key (plate or night), group (zero point), blend

def mad(x):
    return 1.4826 * np.median(np.abs(x - np.median(x)))


def residual(lc, min_group=10):
    r = np.full(len(lc["t"]), np.nan)
    for g in np.unique(lc["group"]):
        k = lc["group"] == g
        if k.sum() >= min_group:
            r[k] = lc["m"][k] - np.median(lc["m"][k])
    return r


def key_map(lc):
    r = residual(lc)
    out = {}
    for k, v in zip(lc["key"], r):
        if np.isfinite(v):
            out.setdefault(k, []).append(v)
    return {k: float(np.median(v)) for k, v in out.items()}


def nights(lc, comps):
    """Corrected nightly values: t, y, shift of comparison stars, clean-of-blend flag."""
    r = residual(lc)
    t, y, c, b = [], [], [], []
    for i in np.flatnonzero(np.isfinite(r)):
        v = [m[lc["key"][i]] for m in comps if lc["key"][i] in m]
        if len(v) < 3:
            continue
        cm = float(np.median(v))
        t.append(lc["t"][i]); y.append(r[i] - cm); c.append(cm); b.append(not lc["blend"][i])
    if not t:
        return tuple(np.array([]) for _ in range(4))
    t, y, c, b = map(np.array, (t, y, c, b))
    n = np.floor(t - 0.0).astype(int)
    u = np.unique(n)
    return (np.array([t[n == q].mean() for q in u]), np.array([np.median(y[n == q]) for q in u]),
            np.array([np.median(c[n == q]) for q in u]), np.array([b[n == q].any() for q in u]))


def offsets(t, y, w, nmin=5):
    out, j = [], np.searchsorted(t, t + w, "right")
    for i in range(len(t)):
        if j[i] - i >= nmin:
            out.append((np.median(y[i:j[i]]), j[i] - i))
    return out


def slow_noise(compdata, w):
    var, expect = [], []
    for t, y, _, _ in compdata:
        if len(t) < 20:
            continue
        s = mad(y)
        o = offsets(t, y, w)
        if len(o) < 5:
            continue
        var.append(np.median(np.abs([q[0] for q in o])) * 1.4826)
        expect.append(np.median([1.2533 * s / math.sqrt(q[1]) for q in o]))
    if not var:
        return 0.0
    return math.sqrt(max(0.0, float(np.median(var)) ** 2 - float(np.median(expect)) ** 2))


def steps_back(med, err, side, s, e):
    """Point 3: the time next to the window is clearly back at the usual brightness."""
    if len(side) < 5:
        return False
    other = float(np.median(side))
    return other < med / 2 and med - other >= max(e / 2, 3 * math.hypot(err, 1.2533 * s / math.sqrt(len(side))))


def search(data, sign, e, d, floor, noise, only=None):
    """All windows with route A or B, best first. Each names the failed points."""
    t, y0, c, b = data
    if len(t) < 10:
        return []
    y, c = y0 * sign, c * sign
    s = max(mad(y), 1e-4)
    far = max(5 * d, 5 * 365.25)
    big = np.concatenate([[0], np.cumsum(y >= max(3 * s, e / 2))])
    half = np.concatenate([[0], np.cumsum(y >= max(e / 2, floor))])
    hits = []
    for f in (0.5, 1.0, 2.0):
        w = f * d
        j = np.searchsorted(t, t + w, "right")
        idx, count = np.arange(len(t)), j - np.arange(len(t))
        # fast filter: a median above half of E needs half of the nights above it
        maybe = ((big[j] - big[idx] >= np.maximum(3, count / 2)) |
                 ((count >= 5) & (half[j] - half[idx] >= count / 2)))
        for i in np.flatnonzero(maybe):
            n = j[i] - i
            if n < 3 or (only and (t[i] > only[1] or t[j[i] - 1] < only[0])):
                continue
            seg = y[i:j[i]]
            med = float(np.median(seg))
            strong = int((seg >= max(3 * s, e / 2)).sum())
            err = math.sqrt((1.2533 * s) ** 2 / n + noise[f] ** 2)
            a = strong >= 3 and strong >= n / 2
            bb = n >= 5 and med >= max(e / 2, floor) and med / err >= 5
            if not (a or bb):
                continue
            fail = []
            if t[j[i] - 1] - t[i] < 0.1 * w:
                fail.append(1)
            if np.median(c[i:j[i]]) >= med / 2:
                fail.append(2)
            t0, t1 = t[i], t[j[i] - 1]
            before = y[(t < t0 - d) & (t > t0 - d - far)]
            after = y[(t > t1 + d) & (t < t1 + d + far)]
            if not all(steps_back(med, err, q, s, e) for q in (before, after)):
                fail.append(3)
            if b[i:j[i]].sum() < 3:
                fail.append(4)
            hits.append(dict(t0=float(t0), t1=float(t1), n=int(n), off=med, z=med / err,
                             route=("A" if a else "") + ("B" if bb else ""), strong=strong,
                             fail=fail, window=f))
    hits.sort(key=lambda h: (len(h["fail"]) > 0, -h["z"]))
    keep = []
    for h in hits:
        if all(h["t1"] < k["t0"] or h["t0"] > k["t1"] for k in keep):
            keep.append(h)
    return keep


def judge(target, comps, sign, e, d, floor, ninj=200, seed=1):
    maps = [key_map(c) for c in comps]
    data = nights(target, maps)
    out = dict(clean_nights=int(len(data[0])), comps=len(comps))
    if len(comps) < MINCOMP or len(data[0]) < 10:
        out.update(result="says nothing", why="too few comparison stars or clean nights")
        return out
    compdata = [nights(c, maps[:i] + maps[i + 1:]) for i, c in enumerate(comps)]
    noise = {f: slow_noise(compdata, f * d) for f in (0.5, 1.0, 2.0)}
    out.update(first=float(data[0][0]), last=float(data[0][-1]), scatter=float(mad(data[1])),
               slow_noise=noise)
    for name, sg in (("same", sign), ("opposite", -sign)):
        h = search(data, sg, e, d, floor, noise)
        cn = sum(any(not q["fail"] for q in search(cd, sg, e, d, floor, noise)) for cd in compdata)
        if cn > 1:
            for q in h:
                q["fail"].append(5)
        out[name] = h[:6]
        out[name + "_comps_with_hit"] = cn
    rng = np.random.default_rng(seed)
    found = 0
    for t0 in rng.uniform(data[0][0], data[0][-1], ninj):
        x = dict(target)
        x["m"] = target["m"] + sign * e * ((target["t"] >= t0) & (target["t"] < t0 + d))
        dx = nights(x, maps)
        found += any(not q["fail"] for q in search(dx, sign, e, d, floor, noise, (t0, t0 + d)))
    out["visible_share"] = found / ninj
    if any(not q["fail"] for q in out["same"]):
        out["result"] = "earlier event"
    elif out["same"]:
        out["result"] = "unclear"
    else:
        out["result"] = "nothing seen" if out["visible_share"] >= 0.5 else "says nothing"
    return out


# ---------------------------------------------------------------- invented light curves

def invent(rng, kind, archive, e, d, sign):
    if archive == "dasch":
        t = np.sort(np.concatenate([rng.uniform(2411000, 2434500, 900), rng.uniform(2441000, 2447500, 250)]))
        s, groups = 0.13, rng.integers(0, 5, len(t))
    else:
        t = np.concatenate([2451900 + 365.25 * y + np.sort(rng.uniform(0, 230, 60)) for y in range(9)])
        s, groups = 0.05, np.zeros(len(t), int)
    shared = rng.normal(0, 0.05, len(t)) + 0.06 * np.sin(2 * np.pi * (t - t[0]) / 9000)
    if kind == "shared":
        q = t[len(t) // 3]
        shared = shared + sign * e * ((t > q) & (t < q + d))
    def one():
        m = 12 + np.array([0, .1, -.1, .2, .05])[groups] + shared + rng.normal(0, s, len(t))
        bad = rng.random(len(t)) < 0.02
        m[bad] += rng.normal(0, 0.6, bad.sum())
        k = rng.random(len(t)) < 0.85
        return dict(t=t[k], m=m[k], key=np.arange(len(t))[k], group=groups[k], blend=rng.random(k.sum()) < .3)
    target, comps = one(), [one() for _ in range(7)]
    if kind == "event":
        q = target["t"][int(0.37 * len(target["t"]))]      # inside an observing season, not at its edge
        target["m"] = target["m"] + sign * e * ((target["t"] > q) & (target["t"] < q + d))
    if kind == "trend":
        target["m"] = target["m"] + sign * e * 1.5 * (target["t"] - t[0]) / (t[-1] - t[0])
    return target, comps


def try_reading():
    """The readers with invented files: bad points, late points, blends and doubles are treated as the rule says."""
    good = dict(date_jd=2430000.5, magcal_magdep=12.0, series="ac", plate_number=1, exposure_number=0, ra_deg=10.0, dec_deg=5.0,
                aflags=0, bflags=0, magcal_local_rms=0.1)
    lines = [good, good, dict(good, plate_number=2, aflags=1 << 20), dict(good, plate_number=3, aflags=1 << 6),
             dict(good, plate_number=4, bflags=1 << 3), dict(good, plate_number=5, magcal_local_rms=0.4),
             dict(good, plate_number=6, series="dny"), dict(good, plate_number=7, dec_deg=5.01),
             dict(good, plate_number=8, date_jd=2457000), dict(good, plate_number=9, magcal_magdep="")]
    asas = ("#dataset= 1 ; 1 F\n#cmag_2= 11.500\n"
            " 3547.6 11.0 11.1 11.2 11.3 11.4 0.04 0.05 0.04 0.04 0.05 A 1\n 3548.6 11.0 11.1 11.2 11.3 11.4 0.04 0.05 0.04 0.04 0.05 D 2\n")
    with tempfile.TemporaryDirectory() as folder:
        p = Path(folder) / "x"
        p.write_text(json.dumps([",".join(good)] + [",".join(str(r[k]) for k in good) for r in lines]))
        count = {}
        lc = read_dasch(p, count)
        assert lc["key"] == ["ac1_0", "ac2_0"] and list(lc["blend"]) == [False, True] and count["measured"] == 9, lc
        p.write_text(asas)
        lc = read_asas(p)
        assert list(lc["m"]) == [11.1] and list(lc["key"]) == [2453547], lc


def selftest(n=3, cases=(0, 3)):
    """Invented light curves: the event is found, quiet stars, shared jumps and slow trends give no false hit. full takes about 7 minutes."""
    try_reading()
    every = (("dasch", 0.40, 300, 1), ("dasch", 0.20, 1000, 1), ("dasch", 0.64, 330, -1),
             ("asas", 0.17, 300, 1), ("asas", 0.20, 120, 1), ("asas", 0.25, 121, -1))
    for archive, e, d, sign in (every[i] for i in cases):
        row = {}
        for kind in ("event", "quiet", "shared", "trend"):
            rng = np.random.default_rng(7)
            row[kind] = sum(judge(*invent(rng, kind, archive, e, d, sign), sign, e, d, FLOOR[archive], ninj=10)["result"]
                            == "earlier event" for _ in range(n))
        print(archive, "size", e, "days", d, "hits of", n, row, flush=True)
        assert row["event"] >= (0.8 if e >= 0.25 else 0.5) * n and max(row["quiet"], row["shared"], row["trend"]) <= n / 20
    print("SELFTEST OK", len(cases))


# ---------------------------------------------------------------- network

class Stop(Exception):
    pass


def request(url, pause, data=None, headers=None):
    for wait in (300, 900, None):
        time.sleep(pause)
        try:
            q = urllib.request.Request(url, data=data, headers={"User-Agent": AGENT, **(headers or {})})
            with urllib.request.urlopen(q, timeout=90) as r:
                return r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as x:
            if x.code != 429 or wait is None:
                raise Stop(f"HTTP {x.code}")
            print("the archive says too fast, waiting", wait, "seconds", flush=True)
            time.sleep(wait)
        except Exception as x:
            raise Stop(type(x).__name__)


def save(raw, archive, star, name, text):
    (raw / f"{archive}_{star}_{name}").write_text(text, encoding="utf-8")


def positions(stars):
    with open(stars, encoding="utf-8", newline="") as f:
        return {int(r["star"]): tuple(float(r[k]) for k in ("ra_icrs_deg", "dec_icrs_deg", "gaia_g_mag", "gaia_bp_rp"))
                for r in csv.DictReader(f) if int(r["star"]) in STARS}


def sep(ra1, de1, ra2, de2):
    return 3600 * math.hypot((ra1 - ra2) * math.cos(math.radians(de1)), de1 - de2)


DASCH = "https://api.starglass.cfa.harvard.edu/public/dasch/dr7/"


def dasch_post(name, body):
    txt = request(DASCH + name, PAUSE["dasch"], json.dumps(body).encode(),
                  {"Content-Type": "application/json", "Accept": "application/json"})
    v = json.loads(txt)
    if not isinstance(v, list):
        raise Stop("unexpected answer: " + ", ".join(sorted(v)) if isinstance(v, dict) else "unexpected answer")
    return txt, list(csv.DictReader(io.StringIO("\n".join(v))))


def gaia_to_v(g, c):
    return g + 0.0176 + 0.00686 * c + 0.1732 * c * c


def choose_dasch(rows, place):
    """Our entries (within 10 arcsec, at most 2) and the comparison stars, nearest first."""
    ra, de, g, col = place
    cat = []
    for r in rows:
        m = float(r["stdmag"] or 99)
        cat.append((sep(ra, de, float(r["ra_deg"]), float(r["dec_deg"])), m, int(r["num_matches"] or 0), r))
    cat.sort(key=lambda q: q[0])
    ours = [q for q in cat if q[0] <= 10][:2]
    if len(ours) == 2 and abs(ours[1][1] - ours[0][1]) > 1:        # another, fainter star, not a split source
        ours = ours[:1]
    # plates are blue: B from Gaia (V plus a rough B - V) when the catalogue has no magnitude
    known = [q[1] for q in ours if q[1] < 30]
    mag = known[0] if known else gaia_to_v(g, col) + 0.8 * col
    comps = []
    for d, m, n, r in cat:
        if d < 30 or abs(m - mag) > 0.7 or n < 100:
            continue
        x, y = float(r["ra_deg"]), float(r["dec_deg"])
        if any(q[3] is not r and q[1] < m + 2 and sep(x, y, float(q[3]["ra_deg"]), float(q[3]["dec_deg"])) < 20
               for q in cat):
            continue
        comps.append((d, m, n, r))
    return ours, comps[:NCOMP], mag


def fetch_dasch(raw, star, place):
    ra, de, _, _ = place
    best = None
    # the answer may hold 6 MB at most, so the denser ATLAS list cannot go as far out
    for refcat, radii in (("apass", (600, 1800, 3400)), ("atlas", (600, 1200))):
        for radius in radii:
            txt, rows = dasch_post("querycat", dict(refcat=refcat, ra_deg=ra, dec_deg=de, radius_arcsec=radius))
            ours, comps, mag = choose_dasch(rows, place)
            if not any(q[1] < 30 for q in ours):
                break
            best = (refcat, radius, txt, ours, comps, mag)
            if len(comps) >= NCOMP:
                break
        if best:
            break
    if not best:
        print("dasch star", star, "no entry with a magnitude in either list", flush=True)
        return
    refcat, radius, txt, ours, comps, mag = best
    save(raw, "dasch", star, f"cat_{refcat}.json", txt)
    print("dasch star", star, refcat, "radius", radius, "our entries", [(round(q[0], 1), q[1], q[2]) for q in ours],
          "magnitude used", round(mag, 2), "comparison stars", len(comps), flush=True)
    for name, group in (("t", ours), ("c", comps)):
        for i, q in enumerate(group):
            if (raw / f"dasch_{star}_{name}{i}.json").exists():
                continue
            txt, lc = dasch_post("lightcurve", dict(refcat=refcat, ref_number=int(q[3]["ref_number"]),
                                                    gsc_bin_index=int(q[3]["gsc_bin_index"])))
            save(raw, "dasch", star, f"{name}{i}.json", txt)
            print("  ", name, i, "rows", len(lc), flush=True)


ASAS = "https://www.astrouw.edu.pl/cgi-asas/"
ASAS_ROW = re.compile(r"asas_variable/((\d\d)(\d\d)(\d\d)([+-]\d\d)(\d\d\.\d)),asas3[^>]*>[^<]*</a>"
                      r"\s+([\d.]+)\s+([\d.]+)\s+(\d+)")


def fetch_asas(raw, star, place):
    ra, de, _, _ = place
    for radius in (900, 1800, 3400):
        body = urllib.parse.urlencode(dict(source="asas3", coo=f"{ra / 15:.6f} {de:.5f}", equinox=2000, nmin=4,
                                           box=radius, submit="Search")).encode()
        txt = request(ASAS + "asas_cat_input", PAUSE["asas"], body)
        save(raw, "asas", star, "list.html", txt)
        cat = {}
        for name, h, m, s, d, dm, mag, err, n in ASAS_ROW.findall(txt):
            x = 15 * (int(h) + int(m) / 60 + (int(s) + 0.5) / 3600)
            y = (-1 if d[0] == "-" else 1) * (abs(int(d)) + float(dm) / 60)
            if name not in cat or int(n) > cat[name][2]:      # one name can have several data sets
                cat[name] = (sep(ra, de, x, y), float(mag), int(n), name, x, y)
        cat = sorted(cat.values())
        ours = [q for q in cat if q[0] <= 25][:1]
        if not ours:
            print("asas star", star, "not in the list, nearest", [q[:3] for q in cat[:2]], flush=True)
            return
        mag = ours[0][1]
        comps = [q for q in cat if q[0] > 45 and abs(q[1] - mag) <= 0.7 and q[2] >= 150 and not any(
            o is not q and o[2] >= 50 and o[1] < q[1] + 2 and sep(q[4], q[5], o[4], o[5]) < 45 for o in cat)][:NCOMP]
        if len(comps) >= NCOMP:
            break
    print("asas star", star, "radius", radius, "our entry", round(ours[0][0], 1), mag, ours[0][2],
          "comparison stars", len(comps), "magnitudes", [q[1] for q in comps], flush=True)
    for name, group in (("t", ours), ("c", comps)):
        for i, q in enumerate(group):
            save(raw, "asas", star, f"{name}{i}.txt", request(ASAS + "asas_cgi_get_data?" + q[3] + ",asas3", PAUSE["asas"]))


# ---------------------------------------------------------------- reading

def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return math.nan


A_BAD = sum(1 << (b - 1) for b in (7, 8, 9, 10, 11, 12, 13, 14, 16, 25, 26, 29, 30, 31))
A_BLEND = sum(1 << (b - 1) for b in (21, 22, 23))
B_BAD = sum(1 << (b - 1) for b in (4, 5, 6))


def pack(rows):
    """rows of (t, m, key, group, blend)"""
    rows = sorted(r for r in rows if r[0] < JD_END)
    t, m, k, g, b = zip(*rows) if rows else ([],) * 5
    return dict(t=np.array(t, float), m=np.array(m, float), key=list(k), group=np.array(g, dtype=object),
                blend=np.array(b, bool))


def read_dasch(path, count=None):
    with open(path) as f:
        rows = list(csv.DictReader(io.StringIO("\n".join(json.load(f)))))
    good = [r for r in rows if 0 < num(r["magcal_magdep"]) < 50]
    if count is not None:
        count.update(rows=len(rows), measured=len(good))
        for b in range(1, 32):
            if (A_BAD >> (b - 1)) & 1:
                count[f"flag{b}"] = sum((int(r["aflags"]) >> (b - 1)) & 1 for r in good)
    if not good:
        return pack([])
    ra, de = np.median([num(r["ra_deg"]) for r in good]), np.median([num(r["dec_deg"]) for r in good])
    out, seen = [], set()
    for r in good:
        if int(r["aflags"]) & A_BAD or int(r["bflags"]) & B_BAD or num(r["magcal_local_rms"]) > 0.3:
            continue
        if r["series"] in ("dny", "dnr", "dsy", "dsr") or sep(ra, de, num(r["ra_deg"]), num(r["dec_deg"])) > 20:
            continue
        key = f'{r["series"]}{r["plate_number"]}_{r["exposure_number"]}'
        if key in seen:
            continue
        seen.add(key)
        out.append((num(r["date_jd"]), num(r["magcal_magdep"]), key, r["series"], bool(int(r["aflags"]) & A_BLEND)))
    if count is not None:
        count["clean"] = len(out)
    return pack(out)


def read_asas(path, count=None):
    out, field, mags, total = [], "", {}, 0
    with open(path) as f:
        for line in f:
            if line.startswith("#dataset="):
                field = line.strip()
                mags = {}
            elif line.startswith("#cmag_"):
                a, b = line[6:].split("=")
                mags[int(a)] = num(b)
            elif line.strip() and not line.startswith("#"):
                c = line.split()
                total += 1
                v = mags.get(2, 12.0)
                ap = 4 if v < 9 else 3 if v < 10 else 2 if v < 11 else 1 if v < 12 else 0
                if len(c) >= 13 and c[11] in "AB" and 0 < num(c[1 + ap]) < 25:
                    t = 2450000 + num(c[0])
                    out.append((t, num(c[1 + ap]), int(t), field, False))
    if count is not None:
        count.update(rows=total, clean=len(out))
    return pack(out)


def load(raw, archive, star):
    count, read = {}, {"dasch": read_dasch, "asas": read_asas}[archive]
    names = lambda c: sorted(p for p in raw.iterdir() if re.match(rf"{archive}_{star}_{c}\d", p.name))
    t = [read(p, count if i == 0 else None) for i, p in enumerate(names("t"))]
    c = [read(p) for p in names("c")]
    if not t:
        return None, [], count
    first = t[0]
    if len(t) > 1:                      # split source: plates missing in the first entry come from the second
        rows = lambda x: list(zip(x["t"], x["m"], x["key"], x["group"], x["blend"]))
        have = set(first["key"])
        more = [r for r in rows(t[1]) if r[2] not in have]
        count["from_second_entry"] = len(more)
        first = pack(rows(first) + more)
    return first, c, count


def judge_all(raw, out):
    result, year = {}, lambda j: round(2000 + (j - 2451545) / 365.25, 2)
    for archive, stars in USE.items():
        for star in stars:
            if not (raw / f"{archive}_{star}_done").exists():
                print(archive, star, "not loaded")
                continue
            t, c, count = load(raw, archive, star)
            sign, _, d = STARS[star]
            r = judge(t, c, sign, size_mag(star), d, FLOOR[archive]) if t else dict(result="says nothing", why="no light curve")
            result[f"{archive}_{star}"] = {**r, "count": count}
            print(archive, star, "|", r["result"], r.get("why", ""), "| nights", r.get("clean_nights"), "years",
                  *(year(r[k]) for k in ("first", "last") if k in r), "visible share", r.get("visible_share"))
            for kind in ("same", "opposite"):
                for h in r.get(kind, []):
                    print("    ", kind, "direction", year(h["t0"]), "to", year(h["t1"]), "nights", h["n"], "off by", round(h["off"], 3),
                          "mag, times the error", round(h["z"], 1), "failed points", h["fail"])
            sys.stdout.flush()
    out.write_text(json.dumps(result, indent=1, default=float) + "\n", encoding="utf-8")


def main():
    a = sys.argv[1:]
    if a[:1] == ["--selftest"]:
        return selftest(20, range(6)) if a[1:] == ["full"] else selftest()
    if len(a) == 3 and a[0] == "judge":
        return judge_all(Path(a[1]), Path(a[2]))
    if len(a) not in (4, 6) or a[0] != "fetch" or a[1] not in USE or len(a) == 6 and a[4] != "--star":
        sys.exit(__doc__)
    archive, places, raw = a[1], positions(a[2]), Path(a[3])
    raw.mkdir(parents=True, exist_ok=True)
    for star in [int(a[5])] if len(a) == 6 else USE[archive]:
        if star not in USE[archive]:
            sys.exit(f"star {star} is not in the rule for {archive}")
        done = raw / f"{archive}_{star}_done"
        if done.exists():
            continue
        try:
            {"dasch": fetch_dasch, "asas": fetch_asas}[archive](raw, star, places[star])
        except Stop as x:
            sys.exit(f"{archive} star {star} stopped: {x}")
        done.touch()


if __name__ == "__main__":
    main()
