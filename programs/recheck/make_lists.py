"""Turns checked reading forms into the inputs of the recalculation and of the forecast.

python recheck/make_lists.py claims FORMS OUT.csv
    One line per star with period, its error, time of the dimming and duration in days, as the report states them.
    A range counts with its middle. A missing period error counts as 0, then only the step of the search grid
    decides whether two periods agree. Any other missing value stays empty, and the recalculation names it.
python recheck/make_lists.py forecast FORMS STARS RAW RECHECK.csv OUT.csv
    Input of next_dimming.py. STARS holds the star files. They hold no absolute time, so the date of t = 0
    comes from the folder RAW they were built from. For a star of the release give stars.csv instead of RAW. The names
    are then the star numbers, 00123 or 123. A star counts as periodic only if the recalculation has seen
    the period in at least one survey, and only for an eclipse, a small body or dust. Spots and pulsation keep no
    strict clock, a date years ahead would promise too much. All others get the word single and no forecast.
python recheck/make_lists.py without_tess CLAIMS.csv POINTS.csv CLAIMS_OUT.csv POINTS_OUT.csv
    Input of the second recalculation without TESS. Only claims with a dimming longer than one day and only stars
    that have TESS data are kept. Slow changes are taken out of the TESS data, so TESS can outvote the others there.
FORMS holds one NAME.json per star from reading/check_form.py.
"""
import csv, json, sys
from pathlib import Path

SEEN = {"confirmed", "seen in two surveys", "seen in one survey"}
CLOCK = {"eclipsing", "small body", "dust"}

def no_forecast(form, check):
    """Why a star gets no forecast, or an empty text. check is its row from the recalculation."""
    if "period" not in form["values"]:
        return "the report gives no period"
    if check["verdict"] not in SEEN or check["agrees"] != "yes":
        return "the recalculation does not support the period: " + check["verdict"]
    if form["fields"]["kind"] not in CLOCK:
        return "no strict clock: " + form["fields"]["kind"]
    return ""

def forms(folder):
    for f in sorted(Path(folder).glob("*.json")):
        yield f.stem, json.loads(f.read_text(encoding="utf-8"))

def middle(v, name):
    return (v[name]["low"] + v[name]["high"]) / 2 if name in v else ""

def write(path, header, rows):
    with open(path, "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, delimiter=";", lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)

def claims(folder, out):
    values = [(n, form["values"]) for n, form in forms(folder)]
    write(out, ["star", "period_d", "period_err", "t0", "duration_d"],
          [[n, middle(v, "period"), middle(v, "period_err") if "period_err" in v else 0 if "period" in v else "", middle(v, "t0"),
            middle(v, "duration")] for n, v in values])

def without_tess(claims_in, points, claims_out, points_out):
    with open(points, encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh, delimiter=";"))
    tess = {r["star"] for r in rows if r["survey"] == "TESS"}
    with open(claims_in, encoding="utf-8", newline="") as fh:
        keep = [r for r in csv.DictReader(fh, delimiter=";") if r["period_d"] and r["t0"] and r["duration_d"] and float(r["duration_d"]) > 1 and r["star"] in tess]
    stars = {r["star"] for r in keep}
    write(claims_out, ["star", "period_d", "period_err", "t0", "duration_d"], [r.values() for r in keep])
    write(points_out, list(rows[0]), [r.values() for r in rows if r["star"] in stars and r["survey"] != "TESS"])
    print(len(keep), "claims for the second recalculation")

def zero_time(raw, name, visit):
    """BJD (TDB) of the visit that is t = 0 in the star file."""
    if raw.is_file():      # the table of the release
        with open(raw, encoding="utf-8", newline="") as fh:
            found = next((r["gaia_event_bjd_tdb"] for r in csv.DictReader(fh) if r["star"] == name.lstrip("0")), "")
        if not found:
            raise SystemExit(f"{raw} gives no time of the Gaia event for star {name}, so no date can be calculated")
        return float(found)
    with open(raw / name / "gaia.csv", encoding="utf-8", newline="") as fh:
        return 2400000.5 + float(list(csv.DictReader(fh, delimiter=";"))[visit]["time"])

def forecast(folder, stars, raw, recheck, out):
    with open(recheck, encoding="utf-8", newline="") as fh:
        check = {r["star"]: r for r in csv.DictReader(fh, delimiter=";")}
    rows = []
    for n, form in forms(folder):
        v = form["values"]
        zero = next(json.loads(x)["zero"]["row"] for x in (Path(stars) / n / "kopf.txt").open(encoding="utf-8")
                    if x.startswith('{"zero"'))
        t0 = middle(v, "t0")
        rows.append([n, "" if t0 == "" else f"{zero_time(Path(raw), n, zero) + t0:.6f}", middle(v, "t0_err"), middle(v, "period"),
                     middle(v, "period_err"), middle(v, "duration"), middle(v, "depth_full" if "depth_full" in v else "depth"),
                     "single" if no_forecast(form, check[n]) else "periodic"])
    write(out, ["star", "t0_bjd_tdb", "t0_err", "period_d", "period_err", "duration_d", "depth_percent", "evidence"], rows)

if __name__ == "__main__":
    if sys.argv[1:2] == ["claims"] and len(sys.argv) == 4:
        claims(*sys.argv[2:])
    elif sys.argv[1:2] == ["forecast"] and len(sys.argv) == 7:
        forecast(*sys.argv[2:])
    elif sys.argv[1:2] == ["without_tess"] and len(sys.argv) == 6:
        without_tess(*sys.argv[2:])
    else:
        raise SystemExit(__doc__)
