"""Puts everything together that the large table reads, for stars of your own.

python table/make_inputs.py LISTS RAW STARS REPORTS FORMS OUT --recheck CLAIMS.csv RESULT.csv --recheck-no-tess CLAIMS.csv RESULT.csv
LISTS    catalogue entries and other stored facts of the stars, see INPUT.md. make_test_lists.py writes an invented example
RAW      the input of the star files, for the absolute times. STARS holds the star files themselves
REPORTS  one NAME.md per star, FORMS one NAME.json per star from reading/check_form.py
OUT      gets in, stars, reports, forms, recheck and recheck_no_tess. It must not exist yet
The programs for the large table know a star by its number and not by its name. LISTS/star_numbers.csv says which is which.
A star without a report counts as not examined.
"""
import argparse, csv, json, shutil
from pathlib import Path

STELLAR = ("bp_rp_0", "distance_model_pc", "parallax_proxy_pc", "parallax_snr", "radius_solar", "luminosity_solar", "temperature_k")


def rows_of(path):
    with open(path, encoding="utf-8", newline="") as h:
        return list(csv.DictReader(h, delimiter=";"))


def facts_of(head):
    """What the table needs from the head of one star file."""
    zero, s, visits = head["zero"], head["stellar"], head["gaia"]["visits"]
    v = visits[zero["row"]]
    return dict(zero_kind=zero["kind"], zero_row=zero["row"], times=[x[1] for x in visits], n_visits=len(visits), n_marked=sum(x[4] for x in visits),
                change=v[2], formal=v[3], floor=head["gaia"]["control_n_floor"]["G"][1], **{k: s.get(k) for k in STELLAR})


def head_of(path):
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("{"):
            out.update(json.loads(line))
    return out


def split(claims, result, number, out):
    """One folder per star with the claim and the result. Only for claims with period, time and duration."""
    out.mkdir()
    found = {r["star"]: r for r in rows_of(result)}
    for c in rows_of(claims):
        if not (c["period_d"] and c["t0"] and c["duration_d"]):
            continue
        place = out / f"{number[c['star']]:05d}"
        place.mkdir()
        for name, row in (("claims.csv", c), ("out.csv", found[c["star"]])):
            with open(place / name, "w", encoding="utf-8", newline="") as h:
                w = csv.DictWriter(h, row, delimiter=";", lineterminator="\n")
                w.writeheader()
                w.writerow(row)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for x in ("lists", "raw", "stars", "reports", "forms", "out"):
        p.add_argument(x, type=Path)
    for x in ("--recheck", "--recheck-no-tess"):
        p.add_argument(x, type=Path, nargs=2, required=True, metavar=("CLAIMS", "RESULT"))
    a = p.parse_args()
    number = {r["key"]: int(r["number"]) for r in rows_of(a.lists / "star_numbers.csv")}
    shutil.copytree(a.lists, a.out / "in")
    for x in ("stars", "reports", "forms"):
        (a.out / x).mkdir()
    facts, clock = {}, {}
    for name, n in number.items():
        (a.out / f"stars/{n:05d}").mkdir()
        shutil.copyfile(a.stars / name / "kopf.txt", a.out / f"stars/{n:05d}/kopf.txt")
        facts[name] = facts_of(head_of(a.stars / name / "kopf.txt"))
        clock[name] = [float(r["time"]) for r in rows_of(a.raw / name / "gaia.csv")]
        for folder, to, kind in ((a.reports, "reports", "md"), (a.forms, "forms", "json")):
            if (folder / f"{name}.{kind}").exists():
                shutil.copyfile(folder / f"{name}.{kind}", a.out / to / f"{n:05d}.{kind}")
    for name, content in (("facts_00.json", facts), ("clock_00.json", clock)):
        (a.out / "in" / name).write_text(json.dumps(content), encoding="utf-8")
    split(*a.recheck, number, a.out / "recheck")
    split(*a.recheck_no_tess, number, a.out / "recheck_no_tess")
    print(f"{len(number)} stars in", a.out)


if __name__ == "__main__":
    main()
