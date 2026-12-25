"""Invents earlier reports for the five invented stars.   python earlier_reports/make_test_reports.py OUT.csv

The columns are those of earlier_reports.csv of the release. No team and no work here is real.
"""
import csv, sys

HEAD = "star source_id who day_utc day_basis before_release_2_0 kind what_they_said period_d period_fits_ours work source_apa7".split()
ROWS = [("1", "Invented Team B", "2026-12-20", "yes", "own finding", "new eclipsing pair", "2.09185", "double or half"),       # half our rhythm, a day before release 2.0
        ("1", "Invented Team C", "2026-12-24", "no", "own finding", "new eclipsing pair", "4.1837", "same"),                    # the day after, does not count
        ("2", "Invented Team D", "2026-12-19", "yes", "unvetted machine list", "in an unchecked automatic list of repeating dips", "", "not comparable"),
        ("3", "Invented Team B", "2026-12-23 23:40", "no", "own finding", "new eclipsing pair", "11.42", "same"),               # 14 minutes too late
        ("5", "Invented Team E", "2026-12-21", "yes", "own finding", "new eclipsing pair", "6.3", "same")]

if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    with open(sys.argv[1], "x", encoding="utf-8", newline="") as h:
        w = csv.writer(h, lineterminator="\n")
        w.writerow(HEAD)
        for star, who, day, early, kind, says, period, fits in ROWS:
            w.writerow([star, 1000 + int(star), who, day, "invented", early, kind, says, period, fits, "invented:" + who[-1], f"{who}. (2026). An invented list [Data set]."])
    print(f"invented reports: {len(ROWS)}")
