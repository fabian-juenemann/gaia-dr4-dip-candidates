"""Turns star files into one table of measurements for the recalculation.

python recheck/export_points.py OUT.csv STAR_FOLDER [STAR_FOLDER ...]     each folder holds werte.txt and kopf.txt of one star
Output with ; as delimiter: star;series;survey;t;flux;flux_err. The name of the folder is the name of the star.
Times stay relative to the zero of the star. Only series marked "ok" are used. The files hold TESS with slow trends
removed, so TESS says little about dimmings that last longer than a few days.
"""
import argparse, csv, json
from pathlib import Path

SURVEY = {"base": "Gaia", "asassn": "ASAS-SN", "ztf": "ZTF", "tess": "TESS"}

def star_rows(folder):
    """All good measurements of one star. Unknown series names and missing rows stop the program."""
    star = folder.name
    tracks = [json.loads(x)["tracks"] for x in (folder / "kopf.txt").open(encoding="utf-8") if x.startswith('{"tracks"')]
    if len(tracks) != 1:
        raise ValueError(f"{star}: {len(tracks)} track lists")
    left = {t["ref"]: t["n"] for t in tracks[0] if t["state"] == "ok"}
    for line in (folder / "werte.txt").open(encoding="ascii"):
        page = json.loads(line)
        ref = page["ref"]
        if ref not in left:
            continue
        left[ref] -= len(page["rows"])
        for _, t, change, err in page["rows"]:
            yield star, ref, SURVEY[ref.split(".")[0]], t, 1 + change, err
    if any(left.values()):
        raise ValueError(f"{star}: number of measurements differs from the file header")

if __name__ == "__main__":
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("out"), a.add_argument("folders", nargs="+", type=Path)
    a = a.parse_args()
    with open(a.out, "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, delimiter=";", lineterminator="\n")
        w.writerow(["star", "series", "survey", "t", "flux", "flux_err"])
        for f in a.folders:
            w.writerows(star_rows(f))
