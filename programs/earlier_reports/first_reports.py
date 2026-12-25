"""Who reported a star before us?   REPORT_RULE.md, points 1 to 6. Works with the public files of the release.

python earlier_reports/first_reports.py EARLIER_REPORTS.csv STARS.csv OUT.csv        one row per star
python earlier_reports/first_reports.py --check EARLIER_REPORTS.csv STARS.csv        compares with the columns of stars.csv of version 2.1

EARLIER_REPORTS.csv is earlier_reports.csv of the release: one row for every star and work.
"""
import collections, csv, sys

PUBLIC = "2026-12-23T23:26"      # release 2.0 became public, UTC
OUT = "star earlier_report earlier_report_by earlier_report_day_utc earlier_report_kind earlier_report_says earlier_report_period_d earlier_report_period_fits independent_confirmation".split()
FACTORS = (("same", (1,)), ("double or half", (2, .5)), ("triple or third", (3, 1 / 3)))
csv.field_size_limit(10 ** 9)


def read(path):
    with open(path, encoding="utf-8", newline="") as h:
        return list(csv.DictReader(h))


def fit(ours, period):
    """Point 4: the two rhythms are the same, or a simple multiple, within 1 percent."""
    if not period or not ours:
        return "not comparable"
    for word, factors in FACTORS:
        if any(abs(float(period) / p / f - 1) <= .01 for p in ours for f in factors):
            return word
    return "other"


def before(r):
    """Point 1. A day without a time counts as the beginning of that day."""
    return bool(r["day_utc"]) and r["day_utc"].replace(" ", "T") < PUBLIC


def confirmation(reports, fits):
    """Point 5. Whether the authors doubt their result, or name a star close by, stands in their words."""
    good = [r for r, f in zip(reports, fits) if f in ("same", "double or half", "triple or third")]
    beside = lambda r: "arcsec away" in r["what_they_said"] or "false planet signal" in r["what_they_said"]
    doubt, trial = (lambda r: "doubts the result" in r["what_they_said"]), (lambda r: "automatic list" in r["what_they_said"])
    here = [r for r in good if not beside(r)]
    own = [r for r in here if r["kind"] == "own finding" and not trial(r)]
    for word, some in (("yes", [r for r in own if not doubt(r)]), ("rhythm fits, but the authors doubt their own result", own), ("rhythm fits an unsure hint", [r for r in here if r["kind"] == "unsure hint"]),
                       ("rhythm fits an unchecked automatic list", here), ("rhythm fits, but their entry names a star close by", good), ("rhythm differs", "other" in fits)):
        if some:
            return word
    return "rhythm not comparable"


def one(star, reports):
    reports = sorted((r for r in reports if before(r)), key=lambda r: (r["day_utc"], r["kind"] != "own finding"))
    if not reports:
        return dict.fromkeys(OUT, "") | dict(star=star["star"], earlier_report="no"), reports
    ours = [float(star[k]) for k in ("report_period_d", "recalc_period_d") if star[k]]
    fits, first = [fit(ours, r["period_d"]) for r in reports], reports[0]
    return dict(zip(OUT, (star["star"], "yes", first["who"], first["day_utc"], first["kind"], first["what_they_said"], first["period_d"], fits[0], confirmation(reports, fits) if star["examined"] == "yes" else "not examined"))), reports


def main(reports_path, stars_path, out=None):
    by_star, rows, different, seen = collections.defaultdict(list), [], collections.Counter(), collections.defaultdict(list)
    for r in read(reports_path):
        by_star[r["star"]].append(r)
    for s in read(stars_path):
        row, mine = one(s, by_star[s["star"]])
        rows.append(row)
        if out:
            continue
        # two reports of the same day: the order inside that day needs the exact time, which not every work has
        day = {r["who"] for r in mine if r["day_utc"][:10] == row["earlier_report_day_utc"][:10]}
        for k in ("earlier_report", "earlier_report_day_utc", "earlier_report_by", "earlier_report_kind", "earlier_report_period_fits", "independent_confirmation"):
            a, b = row[k], s[k]
            if k == "earlier_report_day_utc":
                a, b = a[:10], b[:10]
            if a != b and not (k == "earlier_report_by" and b in day) and not (k == "independent_confirmation" and row["earlier_report"] == "no"):
                different[k] += 1
                seen[k].append(s["star"])
    if out:
        with open(out, "w", encoding="utf-8", newline="") as h:
            w = csv.DictWriter(h, OUT, lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
    count = collections.Counter(r["earlier_report"] for r in rows)
    print(f"stars {len(rows)}, with an earlier report {count['yes']}")
    if not out:
        for k, n in different.items():
            print(f"different in {k}: {n}, stars {', '.join(seen[k][:12])}")
        print("CHECK", "OK" if not different else "DIFFERENT")
        return bool(different)


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    sys.exit(main(*sys.argv[2:]) if sys.argv[1] == "--check" else main(*sys.argv[1:]))
