"""Tries get_star.py without the internet: every archive is replaced by invented answers in the form of the real ones.

python fetch/invented_answers.py OUT_FOLDER [--silent asassn|ztf|tess] [--wrong-place]
The invented star is a pair that eclipses every 4.1837 days and loses a quarter of its light. Each answer also holds measurements that must
not be used: another star, a bad quality mark, a value without a detection. --silent lets one archive fail.
"""
import argparse, io, json
from pathlib import Path
import numpy as np
import get_star, sources, web

RA, DEC, PERIOD, ZERO, DEPTH = 45.25, 10.5, 4.1837, 57301.2, 0.25
ID = sources.sky_tile(12, RA, DEC) << 35 | 8
REGION = f"{ID >> 59:X}" + "".join(str((ID >> 35 >> k) & 3) for k in range(22, 16, -2))
STEP = 1 / 3600      # one arcsecond


def light(t):
    """Share of the usual light at a time in MJD (TDB)."""
    away = np.abs((np.asarray(t, float) - ZERO + PERIOD / 2) % PERIOD - PERIOD / 2)
    return 1 - DEPTH * np.clip((0.15 - away) / 0.05, 0, 1)


def file(table):
    import pyarrow as pa, pyarrow.parquet as pq
    h = io.BytesIO()
    pq.write_table(pa.table(table), h, row_group_size=200)
    return h.getvalue()


def gaia_days():
    """Visits in MJD (TDB). Two of them fall into an eclipse."""
    return np.sort(np.r_[np.random.default_rng(5).uniform(57000, 58800, 40), ZERO + 10 * PERIOD + 0.01, ZERO + 200 * PERIOD])


def gaia_file():
    t = gaia_days()
    t = t[light(t) > 0.99].tolist() + t[light(t) < 0.8].tolist()      # not sorted, get_star.py has to do it
    n = len(t)
    days = np.array(t) - 55197.0
    days = days + 1.550519768e-8 * (days + 2455197.5 - 2443144.5003725)      # back to the time scale of Gaia
    flux = 5000 * light(t) * (1 + np.random.default_rng(6).normal(0, 0.001, n))
    flags = [[0] * 12 for _ in t]
    flags[0][4], flux[0] = 128, 3000.0      # a detector was left out here: low, but not marked
    row = lambda shift, f: {"obs_time": days + shift / 86400, "flux": f, "flux_error": f * 0.002}
    bands = {f"{b}_{k}": v for b, s, share in (("g", 0, 1), ("bp", 36, 0.45), ("rp", 42, 0.7)) for k, v in row(s, flux * share).items()}
    mine = {"source_id": [ID] * n, "g_n_obs": [9] * n, "transit_acq_flags": [0b1010] + [0] * (n - 1), "phot_ccd_proc_flags": flags, "xp_ccd_info_flags": [[0, 0] for _ in t], **bands}
    other = lambda k: {c: [k] * 300 if c == "source_id" else [list(v)[1]] * 300 for c, v in mine.items()}      # a star before and one behind in the file
    before, behind = other(ID - 1), other(ID + 1)
    return file({c: list(before[c]) + list(mine[c]) + list(behind[c]) for c in mine})


def nights(first, last, step, seed):
    r = np.random.default_rng(seed)
    t = np.arange(first, last, step)
    return t + r.uniform(-0.1, 0.1, len(t)), r


def asassn():
    out = ["# format: SP3-CSV 1", "# release_id: invented", "# object: " + json.dumps(dict(ra=RA, dec=DEC, reference_epoch=2015.5)), "bjd,mag,mag_err,limit,quality,detected,band"]
    for band, first, last, seed in (("V", 56700, 58300, 1), ("g", 58100, 60100, 2)):
        t, r = nights(first, last, 2.0, seed)
        for a, y in zip(t, 13.0 - 2.5 * np.log10(light(t)) + r.normal(0, 0.01, len(t))):
            out.append(f"{a + 2400000.5:.6f},{y:.4f},0.0100,16.5,0,1,{band}")
        out += [f"{first + 2400000.6},9.0,0.01,16.5,1,1,{band}", f"{first + 2400000.7},9.0,0.01,16.5,0,0,{band}", f"{first + 2400000.8},,,16.5,0,0,{band}"]      # bad quality, no detection, no value
    return "\n".join(out).encode()


def ztf():
    rows = []
    for kind, shift, off, seed in ((1, 0, 0, 3), (1, 0.05, 0.5, 4), (2, 0, 0.3, 5), (2, -3, 6, 6)):      # the last one is another star 6 arcseconds away
        t, r = nights(58200, 60000, 3.0, seed)
        lc = dict(hmjd=t.tolist(), mag=(14 + shift - 2.5 * np.log10(light(t + 69.184 / 86400)) + r.normal(0, 0.01, len(t))).tolist(), magerr=[0.01] * len(t), catflags=[0] * (len(t) - 1) + [32768])
        lc["mag"][-1] = 5.0
        rows.append((sources.sky_tile(29, RA, DEC + off * STEP), len(rows), kind, RA, DEC + off * STEP, lc))
    rows.sort(key=lambda x: x[0])
    return file(dict(zip(("_healpix_29", "objectid", "filterid", "objra", "objdec", "lightcurve"), map(list, zip(*rows)))))


def tess():
    from astropy.io import fits
    t = np.arange(1700.0, 1713.0, 2 / 1440)
    y = 900 * light(t + 56999.5) * (1 + np.random.default_rng(7).normal(0, 0.002, len(t)))
    bad = np.zeros(len(t), int)
    y[5], bad[5], y[9] = 9e5, 1, np.nan
    h = fits.BinTableHDU.from_columns([fits.Column("TIME", "D", array=t), fits.Column("PDCSAP_FLUX", "E", array=y), fits.Column("QUALITY", "J", array=bad)])
    h.header["BJDREFI"], h.header["BJDREFF"] = 2457000, 0.0
    out = io.BytesIO()
    fits.HDUList([fits.PrimaryHDU(), h]).writeto(out)
    return out.getvalue()


def neowise():
    t, r = nights(57000, 57010, 0.13, 8)
    n = len(t)
    return file(dict(ra=[RA] * n + [RA], dec=[DEC] * n + [DEC + 5 * STEP], mjd=[*t, 57001.0], w1mpro=[*r.normal(11, 0.02, n), 5.0], w1sigmpro=[0.02] * (n + 1), w2mpro=[*r.normal(11, 0.03, n), 5.0], w2sigmpro=[0.03] * n + [None],
                     cc_flags=["0000"] * (n + 1), nb=[1] * (n + 1), qual_frame=[10] * (n + 1), qi_fact=[1.0] * (n + 1), saa_sep=[50.0] * (n + 1), moon_masked=["00"] * (n + 1)))


def catalogue(text):
    if "dr3_neighbourhood" in text:
        rows = [dict(dr3_source_id=77, angular_distance=900.0, magnitude_difference=0.1), dict(dr3_source_id=ID, angular_distance=0.2, magnitude_difference=0.0)]
    elif "ap_xp" in text:
        rows = [dict(teff_gspphot=6100.0, logg_gspphot=4.3, distance_gspphot=480.0, ag_gspphot=0.1, ebpminrp_gspphot=0.05, mass_flame=None, radius_flame=1.2, lum_flame=1.8)]
    elif "eclipsing" in text:
        rows = [dict(frequency=1 / PERIOD, frequency_error=1e-6)]
    elif "CONTAINS" in text:
        rows = [dict(ra=RA, dec=DEC, phot_g_mean_mag=13.0, source_id=ID), dict(ra=RA, dec=DEC + 9 * STEP, phot_g_mean_mag=15.5, source_id=ID + 1)]
    else:
        rows = [dict(source_id=ID, ra=RA, dec=DEC, ref_epoch=2017.5, pmra=20.0, pmdec=-10.0, parallax=2.0, parallax_error=0.02, phot_g_mean_mag=13.0, phot_g_mean_flux=5000.0, bp_rp=0.8)]
    return json.dumps(dict(metadata=[dict(name=k) for k in rows[0]], data=[list(r.values()) for r in rows])).encode()


def listing(key, size):
    return f"<ListBucketResult><Contents><Key>{key}</Key><LastModified>x</LastModified><Size>{size}</Size></Contents></ListBucketResult>".encode()


def answers(silent):
    """A function that stands in for web.ask."""
    gaia, sky, infrared, space = gaia_file(), ztf(), neowise(), tess()
    tile = sources.sky_tile(4, RA, DEC)
    folder = f"dataset/Norder=4/Dir=0/Npix={tile}/part0.snappy.parquet"
    address = dict(asassn=sources.ASASSN, ztf=sources.ZTF.split("/ztf/")[0], tess=sources.MAST.split("/api/")[0])
    def ask(url, form=None, span=None, wait=0):
        if silent and url.startswith(address[silent]):
            raise web.NoAnswer(f"{web.host(url)}: invented fault")
        cut = lambda b: b[span[0]:span[1] + 1] if span else b
        if url == sources.GAIA_QUERY:
            return catalogue(form["QUERY"])
        if url.startswith(sources.GAIA_FILES):
            return cut(gaia) if f"region={REGION}/" in url else f"./region=0/a.parquet\t9\n./region={REGION}/a.parquet\t{len(gaia)}\n".encode()
        if url.startswith(sources.ASASSN):
            assert url.endswith(f"Gaia%20DR3%20{ID}/lc?format=csv&exclude_quality=0x617"), "the nearest DR3 number must be asked"
            return asassn()
        if url == sources.ZTF + "partition_info.csv":
            return f"Norder,Dir,Npix,num_rows\n4,0,{tile},4\n5,0,1,9\n".encode()
        if url == sources.ZTF + folder:
            return cut(sky)
        if url.startswith(address["ztf"]):
            return listing("ztf/" + sources.ZTF.split("/ztf/")[1] + folder, len(sky))
        if url == sources.MAST:
            q = json.loads(form["request"])
            rows = [dict(ID=5, dstArcSec=0.3, disposition="DUPLICATE"), dict(ID=12, dstArcSec=0.4), dict(ID=13, dstArcSec=2.0)]
            if q["service"].endswith("Filtered"):
                assert q["params"]["filters"][-1]["values"][0] == "12"
                rows = [dict(provenance_name=p, sequence_number=9, t_min=58699, t_max=58712, dataURL=f"mast:X/{p}{e}") for p in ("QLP", "SPOC") for e in ("_lc.fits", "_dvt.fits")]
            return json.dumps(dict(status="COMPLETE", data=rows)).encode()
        if url.startswith(sources.MAST_FILE):
            assert url.endswith("mast:X/SPOC_lc.fits"), "SPOC comes before QLP"
            return space
        if url.startswith(sources.NEOWISE):
            if "?" not in url:
                return cut(infrared)
            key = web.urllib.parse.parse_qs(url.split("?")[1])["prefix"][0]
            return listing(key, len(infrared)) if "/year1/" in key else b"<ListBucketResult></ListBucketResult>"
        raise AssertionError("an address nobody expected: " + url)
    return ask


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("out", type=Path), a.add_argument("--silent", choices=("asassn", "ztf", "tess")), a.add_argument("--wrong-place", action="store_true")
    a = a.parse_args()
    web.ask = answers(a.silent)
    silent = get_star.get(a.out, "INVENTED", str(ID), (RA, DEC + (10 * STEP if a.wrong_place else 0)), infrared=True)
    print("no answer:", ", ".join(silent) or "none")


if __name__ == "__main__":
    main()
