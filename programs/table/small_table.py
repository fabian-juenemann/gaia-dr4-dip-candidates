"""Joins the results of a few stars of your own to one table.

python table/small_table.py STARS FORMS RECHECK.csv FORECAST.csv OUT.csv
STARS holds the star files, FORMS one NAME.json per star from reading/check_form.py. This program only joins. It has the
column names, units and rules for empty cells of the large result table, but only the columns that need no catalogue of ours.
A missing value stays empty and gets its reason in the column missing_reason. A star at the end of a name, as in
recalc_*, covers all empty columns that begin with it.
"""
import csv, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "recheck"))
from make_lists import no_forecast      # noqa: E402

COLUMNS = ["star", "gaia_event_basis", "gaia_change_percent", "gaia_change_error_percent", "gaia_n_visits", "gaia_n_marked_visits",
           "report_kind", "report_cause", "report_confidence", "report_period_status", "report_period_d", "report_period_error_d",
           "report_duration_d", "report_depth_gaia_percent", "recalc_result", "recalc_reason", "recalc_period_d", "recalc_period_agrees",
           "recalc_events", "recalc_strength", "recalc_depth_percent", "recalc_first_telescope", "recalc_all_telescopes",
           "next_dimming_utc", "next_window_start_utc", "next_window_end_utc", "next_dimming_quality", "next_dimming_reason", "missing_reason"]
BASIS = {"primary": "strongest marked visit", "first_mark": "first marked visit", "first_visit": "no marked visit"}
MAY_BE_EMPTY = {"next_dimming_reason", "missing_reason"}

def rows_of(path):
    with open(path, encoding="utf-8", newline="") as fh:
        return {r["star"]: r for r in csv.DictReader(fh, delimiter=";")}

def percent(x):
    return "" if x in ("", None) else f"{100 * float(x):.2f}"

def one(star, folder, form, check, forecast):
    head = {}
    for line in (folder / "kopf.txt").open(encoding="utf-8"):
        if line.startswith("{"):
            head.update(json.loads(line))
    zero, visits, floor = head["zero"], head["gaia"]["visits"], head["gaia"]["control_n_floor"]["G"][1]
    v, f = form["values"], form["fields"]
    if f is None:
        raise SystemExit(f"{star}: the form was refused, {form['errors']}")
    mid = lambda k: f"{(v[k]['low'] + v[k]['high']) / 2:.7g}" if k in v else ""
    seen = visits[zero["row"]]
    missing = [word for k, word in (("period", "period"), ("t0", "time"), ("duration", "duration")) if k not in v]
    reason = "the report gives no " + " and no ".join(missing) if missing else check["reason"]
    ahead_reason = no_forecast(form, check) or forecast["reason"]
    row = dict(star=star, gaia_event_basis=BASIS[zero["kind"]], gaia_n_visits=len(visits), gaia_n_marked_visits=sum(x[4] for x in visits),
               gaia_change_percent=percent(seen[2]) if seen[4] else "", gaia_change_error_percent=percent(max(seen[3], floor or 0)) if seen[4] else "",
               report_kind=f["kind"], report_cause=f["cause_first"]["text"] if f["cause_first"] else "",
               report_confidence=f["confidence"]["level"] if f["confidence"] else "",
               report_period_status=f["period_status"]["level"] if f["period_status"] else "",
               report_period_d=mid("period"), report_period_error_d=mid("period_err"), report_duration_d=mid("duration"), report_depth_gaia_percent=mid("depth"),
               recalc_result="not possible" if missing else check["verdict"], recalc_reason=reason, recalc_period_d=check["period_found"],
               recalc_period_agrees=check["agrees"], recalc_events=check["n_events"], recalc_strength=check["sigma"], recalc_depth_percent=percent(check["depth"]),
               recalc_first_telescope=check["first_survey"], recalc_all_telescopes=check["surveys"],
               next_dimming_utc=forecast["centre_utc"], next_window_start_utc=forecast["window_start_utc"], next_window_end_utc=forecast["window_end_utc"],
               next_dimming_quality=forecast["quality"], next_dimming_reason=ahead_reason)
    empty = [c for c in COLUMNS if row.get(c, "") == "" and c not in MAY_BE_EMPTY]
    why = [c + ": " + ("no marked visit" if c.startswith("gaia_") else "not in the report, or refused by the check of the form")
           for c in empty if c.startswith(("gaia_", "report_"))]
    why += [f"{p}*: see {name}" for p, name in (("recalc_", "recalc_reason"), ("next_", "next_dimming_reason")) if any(c.startswith(p) for c in empty)]
    return row | {"missing_reason": " | ".join(why)}

def main(stars, forms, recheck, forecast, out):
    check, ahead = rows_of(recheck), rows_of(forecast)
    names = sorted(p.stem for p in Path(forms).glob("*.json"))
    rows = [one(n, Path(stars) / n, json.loads((Path(forms) / f"{n}.json").read_text(encoding="utf-8")), check[n], ahead[n]) for n in names]
    with open(out, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, COLUMNS, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    print(f"{len(rows)} stars in", out)

if __name__ == "__main__":
    if len(sys.argv) != 6:
        raise SystemExit(__doc__)
    main(*sys.argv[1:])
