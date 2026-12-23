"""Loads the public measurements of one star and writes the three files that starfile.build reads.

python fetch/get_star.py RAW_FOLDER --star NUMBER --table stars.csv [--infrared]
python fetch/get_star.py RAW_FOLDER --id GAIA_DR4_NUMBER --name NAME [--ra DEGREES --dec DEGREES] [--infrared]
   more: --without ztf tess      leave out sources       --tess-sectors 8      how many TESS sectors at most
Then: python -m starfile.build RAW_FOLDER STARS_FOLDER

Writes RAW_FOLDER/NAME/gaia.csv, series.csv and facts.json, with --infrared also infrared.csv. NAME is your own word for the star.
With --star it is the star number with five digits. The place in the sky comes from Gaia. If you give --ra and --dec too, the program
stops when Gaia has the star somewhere else, so a typing mistake in the long number is noticed.
Only the Gaia archive is needed. If another source does not answer or has nothing, the program says so, writes that into
facts.json and goes on. The exit code is 0 only when every source answered. Needs the internet. It sends the place or the public
catalogue number of this one star to the archives, and nothing else.
"""
import argparse, csv, datetime, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sources, web      # noqa: E402

GAIA = ("time g_flux g_flux_error marked sign mask_failed phot_bit7 g_n_obs scan epoch_blended epoch_multipeak bp_flux bp_flux_error bp_offset_s bp_clean "
        "rp_flux rp_flux_error rp_offset_s rp_clean").split()


def write(path, columns, rows):
    with open(path, "w", encoding="utf-8", newline="") as h:
        w = csv.writer(h, delimiter=";", lineterminator="\n")
        w.writerow(columns)
        w.writerows([["" if x is None else f"{x:.10g}" if isinstance(x, float) and c not in ("time", "mjd") else f"{x:.7f}" if isinstance(x, float) else x for c, x in zip(columns, r)] for r in rows])


def gaia_number(table, star):
    with open(table, encoding="utf-8", newline="") as h:
        for r in csv.DictReader(h):
            if r["star"] == str(star):
                return r["source_id"]
    raise SystemExit(f"{table} has no star {star}")


def get(raw, name, gaia_id, place=None, without=(), sectors=8, infrared=False):
    """Loads one star. Returns the sources that did not answer."""
    out = raw / name
    if out.exists():
        raise SystemExit(f"{out} exists already. Give another folder or delete it yourself.")
    try:
        star = sources.gaia_star(gaia_id)
        if place and sources.distance(star["ra"], star["dec"], *place) > 5:
            raise SystemExit("Gaia has the star with this number more than 5 arcseconds from the place you gave. Please check both.")
        visits = sources.gaia_visits(gaia_id)
    except (web.NotThere, web.NoAnswer) as e:
        raise SystemExit(f"Stopped, nothing was written: {e}")
    print("gaia:", len(visits), "visits,", sum(v["marked"] for v in visits), "marked", flush=True)
    series, points, state, silent, picture = [], [], {"gaia": "Gaia DR4"}, [], None
    jobs = dict(asassn=lambda: sources.asassn(star), ztf=lambda: sources.ztf(star), tess=lambda: sources.tess(star, [v["time"] for v in visits if v["marked"]], sectors))
    if infrared:
        jobs["infrared"] = lambda: sources.neowise(star)
    for source, job in jobs.items():
        if source in without:
            state[source] = "not asked"
        else:
            try:
                found = job()
                if source == "infrared":
                    picture, state[source] = found, "NEOWISE single exposures"
                    print("infrared:", len(found), "pictures", flush=True)
                    continue
                found, state[source] = found[0], found[1] or "ok"
                for d in found:
                    p = d.pop("points")
                    points += [(d["survey"], d["group"], *x) for x in p]
                    print(f"{source}: {d['kind']}{' sector %d' % d['sector'] if 'sector' in d else ''}, {len(p)} measurements", flush=True)
                series += found
                if found:
                    continue
                state[source] = "nothing usable"
            except web.NotThere as e:
                state[source] = f"nothing: {e}"
            except (web.NoAnswer, KeyError, ValueError, OSError) as e:      # one source must not spoil the others
                state[source] = f"no usable answer: {type(e).__name__} {e}" if not isinstance(e, web.NoAnswer) else f"no usable answer: {e}"
                silent.append(source)
        print(f"{source}: {state[source]}", flush=True)
    out.mkdir(parents=True)
    write(out / "gaia.csv", GAIA, [[v[c] for c in GAIA] for v in visits])
    write(out / "series.csv", ["survey", "group", "time", "value", "error"], points)
    if picture:
        write(out / "infrared.csv", sources.INFRARED, [[r[c] for c in sources.INFRARED] for r in picture])
    near = star["near"]
    facts = dict(star=name, as_of=datetime.datetime.now(datetime.timezone.utc).date().isoformat(),
                 note="Loaded by fetch/get_star.py. The marks follow a simple rule, not the detector of version 1.0. Blended images, scan direction and position shifts were not loaded.",
                 loaded=state, stars_within_45_arcsec=[dict(distance_arcsec=a, light_compared_with_star=b) for a, b in near],
                 stellar=sources.known_facts(star), field=dict(field_linked=False, neighbours=[]), catalogue_periods=sources.known_periods(star), series=series)
    (out / "facts.json").write_text(json.dumps(facts, indent=1) + "\n", encoding="utf-8", newline="\n")
    print("written:", out)
    return silent


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("raw", type=Path), a.add_argument("--star", type=int), a.add_argument("--table", type=Path), a.add_argument("--id"), a.add_argument("--name")
    a.add_argument("--ra", type=float), a.add_argument("--dec", type=float), a.add_argument("--without", nargs="*", default=[], choices=("asassn", "ztf", "tess"))
    a.add_argument("--tess-sectors", type=int, default=8), a.add_argument("--infrared", action="store_true")
    a = a.parse_args()
    if (a.star is None) == (a.id is None) or a.star is not None and not a.table or a.id and not a.name or (a.ra is None) != (a.dec is None):
        raise SystemExit(__doc__)
    gaia_id = a.id or gaia_number(a.table, a.star)
    if not gaia_id.isdigit():
        raise SystemExit("A Gaia number has digits only.")
    silent = get(a.raw, a.name or f"{a.star:05d}", gaia_id, None if a.ra is None else (a.ra, a.dec), a.without, a.tess_sectors, a.infrared)
    if silent:
        raise SystemExit(f"NOT COMPLETE: no usable answer from {', '.join(silent)}. Try again later with a new folder.")


if __name__ == "__main__":
    main()
