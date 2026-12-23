"""Adds the infrared measurements to a finished star file, so that ask/ask_model.py gives them to the model as well.

python fetch/add_infrared.py RAW_FOLDER/NAME STARS_FOLDER/NAME
Reads infrared.csv and gaia.csv from the first folder and writes infrarot.txt into the second. Times become days from the same zero as in
kopf.txt, so no absolute time goes into the file.
"""
import csv, json, sys
from pathlib import Path

HEAD = """Infrared measurements of this star, one line per picture, sorted by time.
Source: NEOWISE-R single exposures (archive IRSA), all pictures within 3 arcseconds. 2MASS and AllWISE were not asked.
time: days from the zero of kopf.txt. Here the zero is taken as MJD in UTC at the satellite. The times of kopf.txt are corrected to the centre
of the solar system, so the two can differ by up to 10 minutes.
w1mpro, w2mpro: magnitudes at 3.4 and 4.6 micrometres, a larger number is fainter. w1sigmpro, w2sigmpro: their errors. Empty: no safe value.
A clean picture has: cc_flags 0000, nb 1, qual_frame above 0, qi_fact above 0, saa_sep above 5, moon_masked 00. Nothing was left out here.
The images are about 6 arcseconds wide, so the light of close neighbours is mixed in. W1 brighter than 8 and W2 brighter than 7 are saturated.
"""


def main(raw, star):
    with open(raw / "gaia.csv", encoding="utf-8", newline="") as h:
        first = float(next(csv.DictReader(h, delimiter=";"))["time"])
    visits = next(json.loads(x)["gaia"]["visits"] for x in open(star / "kopf.txt", encoding="utf-8") if x.startswith('{"gaia"'))
    zero = first - visits[0][1]
    with open(raw / "infrared.csv", encoding="utf-8", newline="") as h:
        rows = list(csv.DictReader(h, delimiter=";"))
    names = [c for c in rows[0] if c != "mjd"]
    lines = [";".join(["time", *names])] + [";".join([f"{float(r['mjd']) - zero:.6f}", *(r[c] for c in names)]) for r in rows]
    with open(star / "infrarot.txt", "x", encoding="ascii", newline="\n") as h:
        h.write(HEAD + "\n".join(lines) + "\n")
    print(len(rows), "infrared pictures added to", star)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    main(*map(Path, sys.argv[1:]))
