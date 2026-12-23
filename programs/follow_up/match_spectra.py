"""Which stars of a table stand in public catalogues of spectra.

python follow_up/match_spectra.py STARS_V2.csv OUT_FOLDER     or     --selftest
CAREFUL: this loads two whole catalogues. Needs pyarrow.

Whole public files only, read as a stream: LAMOST DR11 v2.0 (low resolution, one row for each spectrum) and GALAH DR4 (one row for each star).
Nothing about your stars leaves your computer. Same star = closer than 2.5 arcsec. Fast moving stars can be missed.
Writes spectra.csv with the star number and the values of the catalogue as they are. It judges nothing.
"""
import csv, gzip, io, math, sys, time, urllib.request
from collections import Counter, defaultdict
from pathlib import Path
import numpy as np

LAMOST = "https://www.lamost.org/dr11/v2.0/catdl?name=dr11_v2.0_LRS_catalogue.csv.gz"
GALAH = "https://cloud.datacentral.org.au/teamdata/GALAH/public/GALAH_DR4/catalogs/galah_dr4_allstar_240705.fits"


class Sky:
    def __init__(self, rows):
        self.n = np.array([int(r["star"]) for r in rows])
        self.xyz = self.unit(*(np.array([float(r[c]) for r in rows]) for c in ("ra_icrs_deg", "dec_icrs_deg")))
        o = np.argsort(self.xyz[:, 2])
        self.n, self.xyz = self.n[o], self.xyz[o]

    @staticmethod
    def unit(ra, dec):
        a, d = np.radians(ra), np.radians(dec)
        return np.column_stack([np.cos(d) * np.cos(a), np.cos(d) * np.sin(a), np.sin(d)])

    def match(self, ra, dec, limit=2.5):
        """Index in the catalogue, our star number, distance in arcsec."""
        p = self.unit(np.asarray(ra, float), np.asarray(dec, float))
        r = 2 * math.sin(math.radians(limit / 3600) / 2)
        a, b = np.searchsorted(self.xyz[:, 2], p[:, 2] - r), np.searchsorted(self.xyz[:, 2], p[:, 2] + r)
        out = []
        for i in np.flatnonzero(b > a):
            d = np.sqrt(((self.xyz[a[i]:b[i]] - p[i]) ** 2).sum(1))
            k = int(d.argmin())
            if d[k] <= r:
                out.append((int(i), int(self.n[a[i] + k]), math.degrees(2 * math.asin(d[k] / 2)) * 3600))
        return out


def web(url):
    return urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "python-urllib"}), timeout=120)


def lamost(sky, write):
    import pyarrow.csv as pc
    t, total = time.time(), 0
    want = "obsdate mjd planid spid fiberid snrg snrr class subclass z z_err gaia_source_id gaia_g_mean_mag fibermask".split()
    with gzip.GzipFile(fileobj=web(LAMOST)) as g:
        for b in pc.open_csv(io.BufferedReader(g, 1 << 22), parse_options=pc.ParseOptions(delimiter=","), read_options=pc.ReadOptions(block_size=1 << 26), convert_options=pc.ConvertOptions(strings_can_be_null=True)):
            total += b.num_rows
            names = b.schema.names
            c = {k: b.column(names.index(k)).to_pylist() for k in want if k in names} if (hit := sky.match(b.column(names.index("ra")).to_numpy(zero_copy_only=False), b.column(names.index("dec")).to_numpy(zero_copy_only=False))) else {}
            for i, n, d in hit:
                write("LAMOST DR11 v2.0", n, d, {k: v[i] for k, v in c.items() if k != "gaia_source_id"})
    print("LAMOST rows", total, round((time.time() - t) / 60, 1), "min", flush=True)


def galah(sky, write):
    t, h, cards = time.time(), web(GALAH), []
    for turn in range(2):                            # empty first part, then the table
        cards = []
        while not any(c.startswith("END ") or c.strip() == "END" for c in cards):
            block = h.read(2880).decode("ascii")
            cards += [block[i:i + 80] for i in range(0, 2880, 80)]
    v = {c[:8].strip(): c[10:].split("/")[0].strip().strip("'").strip() for c in cards if c[8:10] == "= "}
    code = {"D": ">f8", "E": ">f4", "J": ">i4", "K": ">i8", "I": ">i2", "B": "u1", "L": "S1"}
    dt = []
    for i in range(1, int(v["TFIELDS"]) + 1):
        f = v[f"TFORM{i}"]
        k = int(f[:-1] or 1)
        dt.append((v[f"TTYPE{i}"], f"S{k}") if f[-1] == "A" else (v[f"TTYPE{i}"], code[f[-1]]) if k == 1 else (v[f"TTYPE{i}"], code[f[-1]], (k,)))
    dt = np.dtype(dt)
    assert dt.itemsize == int(v["NAXIS1"])
    left, want = int(v["NAXIS2"]), [c for c in "mjd rv_comp_1 e_rv_comp_1 rv_comp_2 e_rv_comp_2 rv_gaia_dr3 teff logg fe_h vsini flag_sp snr_px_ccd3 mass age sb2_rv_50 ruwe".split() if c in dt.names]
    while left:
        m = min(left, 20000)
        a = np.frombuffer(h.read(m * dt.itemsize), dt)
        left -= m
        for i, n, d in sky.match(a["ra"], a["dec"]):
            write("GALAH DR4", n, d, {c: a[c][i].item() for c in want})
    print("GALAH rows", v["NAXIS2"], round((time.time() - t) / 60, 1), "min", flush=True)


def main(table, out):
    rows = list(csv.DictReader(open(table, encoding="utf-8", newline="")))
    sky, found = Sky(rows), []
    write = lambda survey, n, d, x: found.append({"star": n, "survey": survey, "distance_arcsec": round(d, 2), **x})
    for job in (galah, lamost):
        try:
            job(sky, write)
        except Exception as e:
            print("FAILED", job.__name__, repr(e)[:300], flush=True)
    Path(out).mkdir(parents=True, exist_ok=True)
    keys = list(dict.fromkeys(k for r in found for k in r))
    with open(Path(out) / "spectra.csv", "w", encoding="utf-8", newline="") as h:
        w = csv.DictWriter(h, keys, restval="", lineterminator="\n")
        w.writeheader(), w.writerows(sorted(found, key=lambda r: (r["star"], r["survey"])))
    looked = {int(r["star"]) for r in rows if r["examined"] == "yes"}
    many = Counter((r["star"], r["survey"]) for r in found)
    for s in sorted({r["survey"] for r in found}):
        a = {r["star"] for r in found if r["survey"] == s}
        print("SPECTRA", s, "stars", len(a), "examined", len(a & looked), "examined with 3 or more", sum(k[1] == s and k[0] in looked and c >= 3 for k, c in many.items()))
    print("DONE examined with any", len({r["star"] for r in found} & looked))


def selftest():
    """Invented places on the sky: each one is found again after a shift of 2 arcsec, and not after one of 3."""
    g = np.random.default_rng(4)
    ra, dec = g.uniform(0, 360, 500), np.degrees(np.arcsin(g.uniform(-1, 1, 500)))
    sky, all_of = Sky([dict(star=i + 1, ra_icrs_deg=a, dec_icrs_deg=d) for i, (a, d) in enumerate(zip(ra, dec))]), list(range(1, 501))
    near, far = sky.match(ra, dec + 2 / 3600), sky.match(ra, dec + 3 / 3600)
    ok = [n for _, n, _ in near] == all_of and all(i + 1 == n and abs(d - 2) < 1e-3 for i, n, d in near) and not far
    print("SELFTEST", "OK" if ok else "FAILED", len(near), "of 500")
    sys.exit(not ok)


if __name__ == "__main__":
    selftest() if sys.argv[1:] == ["--selftest"] else main(*sys.argv[1:])
