"""One function for each public source. Each one returns the measurements of one star in the form of INPUT.md.

Gaia     ESA, Gaia DR4: catalogue values by a query, all visits from the public file that holds the piece of sky
ASAS-SN  Sky Patrol V3, public light curve of one star, asked with its Gaia DR3 number
ZTF      data release 24, public file of the archive IRSA for the piece of sky
TESS     archive MAST, ready-made light curves of SPOC, TESS-SPOC and QLP
NEOWISE  infrared, public files of the archive IRSA for the piece of sky
All times are turned into MJD in TDB. The Gaia, ZTF and NEOWISE files are large. Only the needed parts are read, together
one to a few hundred megabytes for one star.
"""
import csv, io, json, math, re, urllib.parse, warnings
import numpy as np
import web

GAIA_QUERY = "https://gea.esac.esa.int/tap-server/tap/sync"
GAIA_FILES = "https://cdn.gea.esac.esa.int/Gaia/gdr4/Photometry/EpochPhotometry/"
ASASSN = "https://asassn-v3.ifa.hawaii.edu/v3/stars/"
ZTF = "https://ipac-irsa-ztf.s3.amazonaws.com/ztf/enhanced/dr24/lc/hats/ztf_dr24_lc-hats/"
MAST = "https://mast.stsci.edu/api/v0/invoke"
MAST_FILE = "https://mast.stsci.edu/api/v0.1/Download/file?uri="
NEOWISE = "https://nasa-irsa-wise.s3.us-west-2.amazonaws.com/"
NEOWISE_YEARS = [f"year{i}" for i in range(1, 12)] + ["addendum"]
ASASSN_BAD = 0x617      # quality bits of Sky Patrol V3 that we leave out, as in the release


# ---------- small helpers ----------

def number(x):
    try:
        x = float(x)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def moved(star, year):
    """Place of the star in another year. Stars move a little every year."""
    dt = (year - star["ref_epoch"]) / 3.6e6
    dec = star["dec"] + (star["pmdec"] or 0) * dt
    return (star["ra"] + (star["pmra"] or 0) * dt / math.cos(math.radians(star["dec"]))) % 360, dec


def distance(ra, dec, ra2, dec2):
    """Arcseconds between two places."""
    a, b, c, d = (np.radians(np.asarray(x, float)) for x in (ra, dec, ra2, dec2))
    h = np.sin((b - d) / 2) ** 2 + np.cos(b) * np.cos(d) * np.sin((a - c) / 2) ** 2
    return np.degrees(2 * np.arcsin(np.sqrt(h))) * 3600


def sky_tile(order, ra, dec):
    """Number of the piece of sky in the HEALPix scheme (nested), Gorski et al. 2005. Archives sort their files by it."""
    n, z, turn = 1 << order, math.sin(math.radians(dec)), (ra % 360) / 90
    if abs(z) <= 2 / 3:
        down, up = math.floor(n * (0.5 + turn - 0.75 * z)), math.floor(n * (0.5 + turn + 0.75 * z))
        a, b = down >> order, up >> order
        face = (a & 3) + 4 if a == b else a & 3 if a < b else (b & 3) + 8
        x, y = up & (n - 1), n - (down & (n - 1)) - 1
    else:
        quarter = min(int(turn), 3)
        size = n * math.sqrt(3) * math.cos(math.radians(dec)) / math.sqrt(1 + abs(z))
        down, up = min(int((turn - quarter) * size), n - 1), min(int((1 - turn + quarter) * size), n - 1)
        face, x, y = (quarter, n - up - 1, n - down - 1) if z > 0 else (quarter + 8, down, up)
    return face * n * n + sum(((x >> k) & 1) << 2 * k | ((y >> k) & 1) << 2 * k + 1 for k in range(order))


def scatter(y):
    return 1.4826 * float(np.median(np.abs(y - np.median(y))))


def parquet(url, size):
    import pyarrow as pa, pyarrow.parquet as pq
    return pq.ParquetFile(pa.PythonFile(web.Remote(url, size), "r"), pre_buffer=True)


def groups_with(file, column, spans):
    """The parts of a large file that can hold a value from one of the spans (low, high)."""
    m = file.metadata
    at = [m.schema.column(i).path for i in range(m.num_columns)].index(column)
    for i in range(m.num_row_groups):
        s = m.row_group(i).column(at).statistics
        if s is None or not s.has_min_max or any(s.max >= low and s.min <= high for low, high in spans):
            yield i


# ---------- Gaia ----------

def query(text):
    answer = web.ask(GAIA_QUERY, form=dict(REQUEST="doQuery", LANG="ADQL", FORMAT="json", QUERY=text))
    try:
        d = json.loads(answer)
        names = [c["name"].lower() for c in d["metadata"]]
        return [dict(zip(names, r)) for r in d["data"]]
    except (ValueError, KeyError, TypeError):
        raise web.NoAnswer("the Gaia archive sent something else than a table") from None


def gaia_star(gaia_id):
    """Place, movement, brightness and known values of the star."""
    rows = query("SELECT source_id,ra,dec,ref_epoch,pmra,pmdec,parallax,parallax_error,phot_g_mean_mag,phot_g_mean_flux,bp_rp FROM gaiadr4.gaia_source "
                 f"WHERE source_id={gaia_id}")
    if not rows:
        raise web.NotThere("Gaia DR4 has no star with this number")
    star = rows[0]
    old = query(f"SELECT dr3_source_id,angular_distance,magnitude_difference FROM gaiadr4.dr3_neighbourhood WHERE source_id={gaia_id}")
    old.sort(key=lambda r: (number(r["angular_distance"]) if number(r["angular_distance"]) is not None else 999, abs(number(r["magnitude_difference"]) or 0)))
    star["dr3"] = str(old[0]["dr3_source_id"]) if old else None      # Gaia numbers can change from one release to the next
    model = query("SELECT teff_gspphot,logg_gspphot,distance_gspphot,ag_gspphot,ebpminrp_gspphot,mass_flame,radius_flame,lum_flame FROM gaiadr4.ap_xp "
                  f"WHERE source_id={gaia_id}")
    star["model"] = {k: number(v) for k, v in model[0].items()} if model else {}
    star["eclipses"] = query(f"SELECT frequency,frequency_error FROM gaiadr4.vari_eclipsing_binary WHERE source_id={gaia_id}")
    near = query("SELECT ra,dec,phot_g_mean_mag,source_id FROM gaiadr4.gaia_source WHERE 1=CONTAINS(POINT('ICRS',ra,dec),"
                 f"CIRCLE('ICRS',{star['ra']:.8f},{star['dec']:.8f},0.0125))")
    star["near"] = sorted((round(float(distance(star["ra"], star["dec"], r["ra"], r["dec"])), 2), round(10 ** (0.4 * (star["phot_g_mean_mag"] - r["phot_g_mean_mag"])), 5))
                          for r in near if str(r["source_id"]) != str(gaia_id) and number(r["phot_g_mean_mag"]) and number(star["phot_g_mean_mag"]))
    return star


def known_facts(star):
    """The part `stellar` of facts.json. Only what the Gaia archive gives, everything else stays unknown."""
    m, out = star["model"], {}
    par, err = number(star["parallax"]), number(star["parallax_error"])
    snr = par / err if par is not None and err else None
    colour, mag = number(star["bp_rp"]), number(star["phot_g_mean_mag"])
    if snr is not None:
        out["parallax_snr"] = snr
        if snr >= 10:
            out["parallax_proxy_pc"] = 1000 / par
            if mag is not None and m.get("ag_gspphot") is not None:
                out["m_g_0"] = mag + 5 * math.log10(par / 100) - m["ag_gspphot"]
    if colour is not None and m.get("ebpminrp_gspphot") is not None:
        out["bp_rp_0"] = colour - m["ebpminrp_gspphot"]
    for ours, theirs in (("radius_solar", "radius_flame"), ("luminosity_solar", "lum_flame"), ("mass_solar", "mass_flame"), ("distance_model_pc", "distance_gspphot")):
        if m.get(theirs) is not None:
            out[ours] = m[theirs]
    for ours, theirs in (("temperature_k", "teff_gspphot"), ("logg", "logg_gspphot")):
        if m.get(theirs) is not None:
            out[ours] = dict(xp=m[theirs])
    return out


def known_periods(star):
    """Period of the Gaia list of eclipsing stars. Other catalogues are not asked."""
    out = []
    for r in star["eclipses"]:
        f, e = number(r["frequency"]), number(r["frequency_error"])
        if f and f > 0:
            out.append(dict(source="ecl", role="eclipse", period_d=1 / f, error_d=e / f ** 2 if e else None))
    return out


def tdb_from_tcb(t):
    """Gaia counts days in the time scale TCB from BJD 2455197.5. TCB runs a little faster than TDB. The result is MJD in TDB."""
    return t - 1.550519768e-8 * (t + 2455197.5 - 2443144.5003725) + 55197.0


def gaia_visits(gaia_id):
    """Every visit with a usable G value, as rows of gaia.csv. The marks are made by a simple rule, see mark()."""
    gaia_id = int(gaia_id)
    tile = gaia_id >> 35      # a Gaia number holds the piece of sky
    code = f"{tile >> 24:X}" + "".join(str((tile >> k) & 3) for k in range(22, -1, -2))
    files = {}
    for line in web.ask(GAIA_FILES + "_data_file_sizes.txt").decode().splitlines():
        name, size = line.split("\t")
        files.setdefault(re.search(r"region=([0-9A-F][0-3]*)/", name)[1], []).append((name.removeprefix("./"), int(size)))
    region = next((code[:i] for i in range(len(code), 0, -1) if code[:i] in files), None)
    names = ("transit_acq_flags phot_ccd_proc_flags xp_ccd_info_flags g_n_obs g_obs_time g_flux g_flux_error bp_obs_time bp_flux bp_flux_error "
             "rp_obs_time rp_flux rp_flux_error").split()
    rows = []
    for name, size in files.get(region, ()):
        f = parquet(GAIA_FILES + name, size)
        for g in groups_with(f, "source_id", [(gaia_id, gaia_id)]):
            keep = np.flatnonzero(f.read_row_group(g, columns=["source_id"]).column(0).to_numpy(zero_copy_only=False) == gaia_id)
            if len(keep):
                rows += f.read_row_group(g, columns=names).slice(int(keep[0]), int(keep[-1] - keep[0]) + 1).take(keep - keep[0]).to_pylist()
        if rows:      # a star stands in one file only
            break
    if not rows:
        raise web.NotThere("Gaia DR4 has no light curve of this star")
    out = []
    for r in rows:
        if number(r["g_obs_time"]) is None or not (number(r["g_flux"]) or 0) > 0 or not (number(r["g_flux_error"]) or 0) > 0:
            continue
        ccds, xp, acq = r["phot_ccd_proc_flags"], r["xp_ccd_info_flags"], r["transit_acq_flags"]
        v = dict(time=tdb_from_tcb(r["g_obs_time"]), g_flux=r["g_flux"], g_flux_error=r["g_flux_error"], g_n_obs=r["g_n_obs"], scan=None, epoch_blended=None, epoch_multipeak=None,
                 phot_bit7=None if ccds is None else int(any(x is not None and x & 128 for x in ccds[1:10])), mask_failed=int((r["g_n_obs"] or 0) < 3))
        for b, i, bad in (("bp", 0, 0b1010), ("rp", 1, 0b0101)):
            t, y, e = (number(r[f"{b}_{k}"]) for k in ("obs_time", "flux", "flux_error"))
            v.update({b + "_flux": y, b + "_flux_error": e, b + "_offset_s": None if t is None else (t - r["g_obs_time"]) * 86400,
                      b + "_clean": None if acq is None or xp is None else int(not (acq & bad or xp[i] & 0b11))})
        out.append(v)
    return mark(sorted(out, key=lambda v: v["time"]))


def mark(visits):
    """Marks strong deviations: at least 5 times the usual scatter, at least 5 times the error, at least 1 percent, and a clean measurement.
    This is a plain rule for a first look. It is not the detector of version 1.0, which chose the visits in the release."""
    good = [v for v in visits if v["phot_bit7"] == 0 and not v["mask_failed"]]
    y = np.array([v["g_flux"] for v in good] or [v["g_flux"] for v in visits])
    usual = float(np.median(y))
    limit = max(5 * scatter(y), 0.01 * usual)
    for v in visits:
        away = v["g_flux"] - usual
        v["marked"] = int(v in good and abs(away) >= max(limit, 5 * v["g_flux_error"]))
        v["sign"] = ("dip" if away < 0 else "bright") if v["marked"] else ""
    return visits


# ---------- telescopes on the ground ----------

def asassn(star):
    """Two series, V and g. Values without a detection and values with a bad quality are left out."""
    if not star["dr3"]:
        raise web.NotThere("Gaia DR4 names no DR3 number for this star, and ASAS-SN asks for one")
    text = web.ask(f"{ASASSN}{urllib.parse.quote('Gaia DR3 ' + star['dr3'])}/lc?format=csv&exclude_quality={ASASSN_BAD:#x}").decode("utf-8")
    head, body = {}, []
    for line in text.splitlines():
        if line.startswith("#"):
            k, _, v = line[1:].partition(":")
            head[k.strip()] = v.strip()
        elif line.strip():
            body.append(line)
    place = json.loads(head.get("object", "{}"))
    if {"ra", "dec"} <= place.keys():
        there = moved(star, number(place.get("reference_epoch")) or 2016.0)
        if distance(*there, float(place["ra"]), float(place["dec"])) > 3:
            raise web.NoAnswer("ASAS-SN answered with a star at another place")
    points = {"V": [], "g": []}
    for r in csv.DictReader(body):
        t, y, e = number(r["bjd"]), number(r["mag"]), number(r["mag_err"])
        if r["band"] in points and r["detected"] in ("1", "true", "True") and None not in (t, y, e) and e > 0 and not int(r.get("quality") or 0) & ASASSN_BAD:
            points[r["band"]].append((t - 2400000.5, y, e))      # these times are BJD in TDB already
    note = "release " + head["release_id"] if "release_id" in head else ""
    return [dict(survey="asassn", group=i, kind=k, scale="mag", status="ok", points=sorted(points[k])) for i, k in enumerate("Vg", 1) if points[k]], note


def ztf(star):
    """One series for each colour. ZTF keeps a separate curve for each part of its camera, they are moved to the same mean brightness."""
    from astropy.time import Time
    if star["dec"] < -31:
        raise web.NotThere("ZTF does not see this part of the sky")
    ra, dec = moved(star, 2021.5)
    tiles = {(int(r["Norder"]), int(r["Npix"])): int(r["Dir"]) for r in csv.DictReader(io.StringIO(web.ask(ZTF + "partition_info.csv").decode()))}
    here = next(((o, p, tiles[o, p]) for o in sorted({k[0] for k in tiles}, reverse=True) if (o, p := sky_tile(o, ra, dec)) in tiles), None)
    if not here:
        raise web.NotThere("ZTF has no file for this piece of sky")
    name = "dataset/Norder=%d/Dir=%d/Npix=%d/part0.snappy.parquet" % (here[0], here[2], here[1])
    f = parquet(ZTF + name, size_of(ZTF.split("/ztf/")[0] + "/", "ztf/" + ZTF.split("/ztf/")[1] + name))
    curves = {}
    step = 2.5 / 3600      # the file is sorted by the piece of sky, so look where the star and the points around it are
    around = [sky_tile(29, ra + a * step / math.cos(math.radians(dec)), dec + b * step) for a in (-1, 0, 1) for b in (-1, 0, 1)]
    for g in groups_with(f, "_healpix_29", [(x, x) for x in around]):
        t = f.read_row_group(g, columns=["objra", "objdec"])
        keep = np.flatnonzero(distance(t["objra"].to_numpy(zero_copy_only=False).astype(float), t["objdec"].to_numpy(zero_copy_only=False).astype(float), ra, dec) <= 2.5)
        if len(keep):
            for r in f.read_row_group(g, columns=["objectid", "filterid", "lightcurve"]).take(keep).to_pylist():
                lc = r["lightcurve"]
                lc = lc if isinstance(lc, dict) else {k: [x[k] for x in lc] for k in ("hmjd", "mag", "magerr", "catflags")}
                p = [(t, y, e) for t, y, e, bad in zip(lc["hmjd"], lc["mag"], lc["magerr"], lc["catflags"]) if not bad and y is not None and (e or 0) > 0]
                curves.setdefault({1: "zg", 2: "zr", 3: "zi"}[int(r["filterid"])], []).append(p)
    out = []
    for i, kind in enumerate(("zg", "zr", "zi"), 1):
        parts = sorted(curves.get(kind, []), key=len, reverse=True)
        if not parts or not parts[0]:
            continue
        usual = float(np.median([p[1] for p in parts[0]]))
        points = list(parts[0])
        for p in parts[1:]:
            if len(p) >= 15:      # a short curve has no safe mean, so it is left out
                shift = usual - float(np.median([x[1] for x in p]))
                points += [(t, y + shift, e) for t, y, e in p]
        t = Time([p[0] for p in points], format="mjd", scale="utc").tdb.mjd      # corrected to the Sun by ZTF, up to 4 seconds from the exact centre
        out.append(dict(survey="ztf", group=i, kind=kind, scale="mag", status="ok", points=sorted((float(a), y, e) for a, (_, y, e) in zip(t, points))))
    return out, "data release 24"


def size_of(bucket, key):
    """Size of a file in a public store."""
    text = web.ask(bucket + "?" + urllib.parse.urlencode({"list-type": 2, "prefix": key})).decode()
    m = re.search(r"<Key>" + re.escape(key) + r"</Key>.*?<Size>(\d+)</Size>", text, re.S)
    if not m:
        raise web.NotThere("the archive has no file for this piece of sky")
    return int(m[1])


# ---------- TESS ----------

def mast(service, params):
    ask = dict(service=service, format="json", params=params, pagesize=500, page=1, removenullcolumns=True, timeout=40)
    try:
        d = json.loads(web.ask(MAST, form=dict(request=json.dumps(ask))))
    except ValueError:
        raise web.NoAnswer("MAST sent something else than a table") from None
    if str(d.get("status")).upper() != "COMPLETE":
        raise web.NoAnswer("MAST did not finish the search")
    return d["data"]


TEAMS = {"SPOC": 0, "TESS-SPOC": 1, "QLP": 2}      # which light curve we take when several teams made one


def tess(star, marks, most=8):
    """One series for each observing period of TESS (sector), as a share of the usual light, middle of 30 minutes each."""
    from astropy.io import fits
    ra, dec = moved(star, 2000.0)      # the TESS catalogue gives places for the year 2000
    found = [r for r in mast("Mast.Catalogs.Tic.Cone", dict(ra=round(ra, 6), dec=round(dec, 6), radius=0.002))
             if str(r.get("disposition") or "").upper() not in ("DUPLICATE", "SPLIT") and (number(r.get("dstArcSec")) or 0) <= 3]
    if not found:
        raise web.NotThere("the TESS catalogue has no star here")
    tic = str(min(found, key=lambda r: number(r.get("dstArcSec")) or 0)["ID"])
    rows = mast("Mast.Caom.Filtered", dict(columns="obs_id,provenance_name,sequence_number,t_min,t_max,dataURL,target_name", filters=[
        dict(paramName="obs_collection", values=["TESS", "HLSP"]), dict(paramName="dataproduct_type", values=["timeseries"]),
        dict(paramName="provenance_name", values=list(TEAMS)), dict(paramName="target_name", values=[tic, tic.zfill(16)])]))
    best = {}
    for r in rows:
        url, sector, team = str(r.get("dataURL")), int(number(r.get("sequence_number")) or 0), TEAMS.get(r.get("provenance_name"))
        if url.endswith(".fits") and sector and team is not None and not re.search("dvt|dvs|fast-lc|_tp.fits|_cbv", url.lower()):
            best[sector] = min(best.get(sector, (9,)), (team, url, number(r.get("t_min")) or 0, number(r.get("t_max")) or 0))
    if not best:
        raise web.NotThere("no ready-made TESS light curve")
    order = sorted(best, key=lambda s: (not any(best[s][2] - 1.5 <= m <= best[s][3] + 1.5 for m in marks), best[s][0], s))      # sectors with a marked Gaia visit first
    out = []
    for sector in sorted(order[:most]):
        team, url = best[sector][:2]
        with warnings.catch_warnings(), fits.open(io.BytesIO(web.ask(MAST_FILE + urllib.parse.quote(url, safe=":/"))), memmap=False) as h:
            warnings.simplefilter("ignore")
            d, names = h[1].data, {n.upper(): n for n in h[1].columns.names}
            zero = h[1].header.get("BJDREFI", 2457000) + h[1].header.get("BJDREFF", 0.0) - 2400000.5
            clean = next((names[k] for k in ("PDCSAP_FLUX", "KSPSAP_FLUX", "DET_FLUX") if k in names), None)      # slow changes are taken out here
            column = clean or names.get("SAP_FLUX")
            if not column:
                continue
            t, y = np.asarray(d[names["TIME"]], float), np.asarray(d[column], float)
            ok = np.isfinite(t) & np.isfinite(y) & (y > 0) & (np.asarray(d[names["QUALITY"]]) == 0 if "QUALITY" in names else True)
        if ok.sum() < 30:
            continue
        t, y = t[ok] + zero, y[ok] / np.median(y[ok])
        half_hour = np.floor(t * 48)
        points = [(float(np.median(t[half_hour == b])), float(np.median(y[half_hour == b])), None) for b in np.unique(half_hour)]
        out.append(dict(survey="tess", group=len(out) + 1, kind="det" if clean else "sap", scale="flux", status="ok", sector=sector, provider=team, priority=team, points=points))
    if not out:
        raise web.NotThere("no usable TESS light curve")
    return out, f"{len(out)} of {len(best)} sectors"


# ---------- infrared ----------

INFRARED = "mjd w1mpro w1sigmpro w2mpro w2sigmpro cc_flags nb qual_frame qi_fact saa_sep moon_masked".split()


def neowise(star):
    """Single pictures of NEOWISE within 3 arcseconds, with their quality marks. Nothing is thrown away. Times are MJD in UTC at the satellite."""
    ra, dec = moved(star, 2019.0)
    tile, out = sky_tile(5, ra, dec), []
    for year in NEOWISE_YEARS:
        folder = f"wise/neowiser/catalogs/p1bs_psd/healpix_k5/{year}/neowiser-healpix_k5-{year}.parquet/healpix_k0={tile >> 10}/healpix_k5={tile}/part0.snappy.parquet"
        try:
            f = parquet(NEOWISE + folder, size_of(NEOWISE, folder))
        except web.NotThere:
            continue
        for g in groups_with(f, "dec", [(dec - 0.001, dec + 0.001)]):
            t = f.read_row_group(g, columns=["ra", "dec"])
            keep = np.flatnonzero(distance(t["ra"].to_numpy(zero_copy_only=False), t["dec"].to_numpy(zero_copy_only=False), ra, dec) <= 3)
            if len(keep):
                out += f.read_row_group(g, columns=INFRARED).take(keep).to_pylist()
    if not out:
        raise web.NotThere("NEOWISE has nothing at this place")
    return sorted(out, key=lambda r: r["mjd"])
