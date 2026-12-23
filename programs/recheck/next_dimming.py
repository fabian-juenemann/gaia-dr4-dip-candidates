"""next_dimming.py - Predict when periodically dimming stars dim next.

Converts BJD_TDB to UTC by subtracting 69.184 s (TDB - UTC since 2017).
The light travel time from the Solar System barycentre to the observer
(up to 8.3 minutes) is ignored.
"""

import argparse
import csv
import math
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
import numpy as np

SEED = 42
DELIMITER = ";"
JD_UNIX_EPOCH = 2440587.5
UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
TDB_MINUS_UTC_S = 69.184
REQUIRED_COLS = ("star", "t0_bjd_tdb", "t0_err", "period_d", "period_err", "duration_d",
                 "depth_percent", "evidence")
NUM_COLS = ("t0_bjd_tdb", "t0_err", "period_d", "period_err", "duration_d", "depth_percent")
OUTPUT_COLS = ("star", "rank", "centre_bjd", "centre_utc", "error_d", "window_start_utc",
               "window_end_utc", "depth_percent", "quality", "reason")

def utc_to_bjd(text):
    dt = datetime.fromisoformat(text.strip())
    dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return JD_UNIX_EPOCH + ((dt - UNIX_EPOCH).total_seconds() + TDB_MINUS_UTC_S) / 86400.0

def bjd_to_utc(bjd):
    sec = round((bjd - JD_UNIX_EPOCH) * 86400.0 - TDB_MINUS_UTC_S)
    return (UNIX_EPOCH + timedelta(seconds=sec)).strftime("%Y-%m-%dT%H:%M:%SZ")

def read_stars(path):
    with open(path, "r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle, delimiter=DELIMITER)
        missing = [c for c in REQUIRED_COLS if c not in (reader.fieldnames or ())]
        if missing:
            raise ValueError(f"Missing required columns: {', '.join(missing)}")
        stars = []
        for row_num, raw_row in enumerate(reader, start=2):
            if None in raw_row or any(raw_row[c] is None for c in REQUIRED_COLS):
                raise ValueError(f"Row {row_num}: wrong number of columns")
            name = raw_row["star"].strip()
            if not name:
                raise ValueError(f"Row {row_num}: empty star name")
            evidence = raw_row["evidence"].strip()
            if evidence not in ("periodic", "single"):
                raise ValueError(f"Row {row_num}: invalid evidence {evidence!r}")
            star = {"star": name, "evidence": evidence}
            for col in NUM_COLS:
                text = raw_row[col].strip()
                if text == "":
                    star[col] = None
                    continue
                val = float(text)
                if not math.isfinite(val):
                    raise ValueError(f"Row {row_num}: non-finite number in {col}: {text!r}")
                star[col] = val
            for col in ("t0_err", "period_err"):
                if star[col] is not None and star[col] < 0:
                    raise ValueError(f"Row {row_num}: negative {col}")
            if star["duration_d"] is not None and star["duration_d"] <= 0:
                raise ValueError(f"Row {row_num}: non-positive duration_d")
            if star["depth_percent"] is not None and not (0 <= star["depth_percent"] <= 100):
                raise ValueError(f"Row {row_num}: depth_percent out of range 0..100")
            stars.append(star)
    return stars

def predict_star(star, after_bjd, count):
    depth = "" if star["depth_percent"] is None else f"{star['depth_percent']:g}"
    base_notes = ["missing depth"] if star["depth_percent"] is None else []
    blockers = []
    if star["evidence"] == "single":
        blockers.append("single event evidence")
    else:
        for col in ("t0_bjd_tdb", "period_d", "t0_err", "period_err"):
            if star[col] is None:
                blockers.append(f"missing {col}")
        if star["period_d"] is not None and star["period_d"] <= 0:
            blockers.append("non-positive period_d")
    if blockers:
        return [{
            "star": star["star"], "rank": "", "centre_bjd": "", "centre_utc": "", "error_d": "",
            "window_start_utc": "", "window_end_utc": "", "depth_percent": depth,
            "quality": "not predictable", "reason": ", ".join(blockers + base_notes),
        }]
    t0, t0_err = star["t0_bjd_tdb"], star["t0_err"]
    period, p_err, dur = star["period_d"], star["period_err"], star["duration_d"]
    start_n = math.ceil((after_bjd - t0) / period)
    # Report the previous centre first if its window is still open on the target date.
    if dur is not None:
        prev_n = start_n - 1
        prev_err = math.hypot(t0_err, prev_n * p_err)
        prev_ok = 2.0 * prev_err < dur / 2.0 or 2.0 * prev_err < period / 4.0
        if prev_ok and t0 + prev_n * period + dur / 2.0 + 2.0 * prev_err >= after_bjd:
            start_n = prev_n
    rows = []
    for rank in range(1, count + 1):
        n = start_n + rank - 1
        centre = t0 + n * period
        err = math.hypot(t0_err, n * p_err)
        notes = base_notes + (["missing duration_d"] if dur is None else [])
        if dur is not None and 2.0 * err < dur / 2.0:
            quality = "good"
        elif 2.0 * err < period / 4.0:
            quality = "wide"
        else:
            quality = "not predictable"
            notes.insert(0, "2*error >= period/4")
        c_bjd = c_utc = w_start = w_end = ""
        if quality != "not predictable":
            c_bjd, c_utc = f"{centre:.6f}", bjd_to_utc(centre)
            if dur is not None:
                half_win = dur / 2.0 + 2.0 * err
                w_start, w_end = bjd_to_utc(centre - half_win), bjd_to_utc(centre + half_win)
        rows.append({
            "star": star["star"], "rank": str(rank), "centre_bjd": c_bjd, "centre_utc": c_utc,
            "error_d": f"{err:.6f}", "window_start_utc": w_start, "window_end_utc": w_end,
            "depth_percent": depth, "quality": quality, "reason": ", ".join(notes),
        })
    return rows

def write_rows(path, rows):
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=OUTPUT_COLS, delimiter=DELIMITER, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)

def selftest():
    rng = np.random.default_rng(SEED)
    after_bjd = utc_to_bjd("2024-02-28T00:00:00Z")
    rand_p, rand_depth = float(rng.uniform(5.0, 15.0)), round(float(rng.uniform(0.5, 5.0)), 2)
    hdr = DELIMITER.join(REQUIRED_COLS)
    lines = [
        hdr,
        "good_leap;2460368.0;0.001;2.0;0.0001;0.2;1.5;periodic",
        f"open_now;{after_bjd - 0.1:.9f};0.01;10.0;0.001;0.5;2.5;periodic",
        f"t0_future;{after_bjd + 25.0:.9f};0.01;10.0;0.005;0.4;1.0;periodic",
        f"zero_perr_wide;{after_bjd - 5.0:.9f};1.0;20.0;0.0;0.5;1.2;periodic",
        f"zero_perr_bad;{after_bjd - 5.0:.9f};3.0;20.0;0.0;0.5;1.2;periodic",
        f"very_long;{after_bjd - 1000.0:.9f};5.0;20000.0;10.0;100.0;4.0;periodic",
        f"no_duration;{after_bjd - 2.0:.9f};0.001;10.0;0.001;;;periodic",
        f"single_ev;{after_bjd - 5.0:.9f};0.01;;0.0;0.3;3.0;single",
        f"bad_period;{after_bjd - 5.0:.9f};0.01;-3.0;0.001;0.3;1.0;periodic",
        f"no_period;{after_bjd - 5.0:.9f};0.01;;0.001;0.3;1.0;periodic",
        f"no_err;{after_bjd - 5.0:.9f};0.01;10.0;;0.3;1.0;periodic",
        f"rand_star;{after_bjd - 1.5:.9f};0.002;{rand_p:.6f};0.0002;0.3;{rand_depth};periodic",
    ]
    with tempfile.TemporaryDirectory() as tmp:
        in_path, out_path = Path(tmp) / "in.csv", Path(tmp) / "out.csv"
        in_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        all_rows = [r for s in read_stars(in_path) for r in predict_star(s, after_bjd, 3)]
        write_rows(out_path, all_rows)
        with open(out_path, "r", encoding="utf-8", newline="") as handle:
            rdr = csv.DictReader(handle, delimiter=DELIMITER)
            out_cols, out_rows = tuple(rdr.fieldnames or ()), list(rdr)
        by = {}
        for row in out_rows:
            by.setdefault(row["star"], []).append(row)
        zb, nd = by["zero_perr_bad"][0], by["no_duration"][0]
        checks = 0
        for cond, msg in (
            (out_cols == OUTPUT_COLS, "output header"),
            (by["good_leap"][0]["centre_utc"] == "2024-02-29T11:58:51Z", "leap day + TDB offset"),
            (by["good_leap"][0]["quality"] == "good" and not by["good_leap"][0]["reason"], "good"),
            (by["good_leap"][1]["centre_utc"] == "2024-03-02T11:58:51Z", "post leap day"),
            (float(by["open_now"][0]["centre_bjd"]) < after_bjd, "open window reported first"),
            (by["open_now"][0]["window_end_utc"] >= "2024-02-28T00:00:00Z", "open window spans date"),
            (abs(float(by["t0_future"][0]["centre_bjd"]) - (after_bjd + 5.0)) < 1e-5, "t0 after date"),
            (abs(float(by["t0_future"][0]["error_d"]) - math.hypot(0.01, 0.01)) < 1e-5, "neg n err"),
            (by["zero_perr_wide"][0]["quality"] == "wide", "zero period_err wide"),
            (zb["quality"] == "not predictable" and zb["centre_utc"] == "", "zero period_err bad"),
            (by["very_long"][0]["centre_utc"] == "2076-03-06T00:00:00Z", "very long period"),
            (nd["quality"] == "wide" and nd["window_start_utc"] == "", "missing duration"),
            ("missing duration_d" in nd["reason"] and nd["depth_percent"] == "", "missing reasons"),
            (len(by["single_ev"]) == 1 and not by["single_ev"][0]["centre_bjd"], "single evidence"),
            (len(by["bad_period"]) == 1 and not by["bad_period"][0]["centre_utc"], "bad period"),
            (len(by["no_period"]) == 1 and not by["no_period"][0]["centre_utc"], "missing period"),
            (len(by["no_err"]) == 1 and not by["no_err"][0]["centre_utc"], "missing error"),
            (len(by["rand_star"]) == 3 and by["rand_star"][0]["quality"] == "good", "random star"),
        ):
            assert cond, msg
            checks += 1
        for i, text in enumerate((
            "star;t0_bjd_tdb\na;2460000\n",
            f"{hdr}\na;bad;0.01;10;0.001;0.2;1.0;periodic\n",
            f"{hdr}\na;2460000;0.01;10;0.001;0.2;1.0;maybe\n",
            f"{hdr}\na;2460000;-0.01;10;0.001;0.2;1.0;periodic\n",
        )):
            bad_path = Path(tmp) / f"bad_{i}.csv"
            bad_path.write_text(text, encoding="utf-8")
            try:
                read_stars(bad_path)
                assert False, f"bad input {i} did not fail"
            except ValueError:
                checks += 1
        try:
            utc_to_bjd("2025-02-29")
            assert False, "non-leap date did not fail"
        except ValueError:
            checks += 1
    print(f"SELFTEST OK {checks}")

def main():
    ap = argparse.ArgumentParser(description="Predict next dimming windows for periodic stars.")
    ap.add_argument("input", nargs="?", help="Input CSV path (semicolon-delimited)")
    ap.add_argument("output", nargs="?", help="Output CSV path (semicolon-delimited)")
    ap.add_argument("--after", help="UTC date (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ)")
    ap.add_argument("--count", type=int, default=3, help="Dimmings per star (default: 3)")
    ap.add_argument("--selftest", action="store_true", help="Run self-test and exit")
    args = ap.parse_args()
    if args.selftest:
        selftest()
        return
    if not args.input or not args.output or not args.after or args.count < 1:
        ap.error("Provide input, output, --after DATE, and --count >= 1 (or --selftest)")
    after_bjd = utc_to_bjd(args.after)
    rows = [r for s in read_stars(args.input) for r in predict_star(s, after_bjd, args.count)]
    write_rows(args.output, rows)

if __name__ == "__main__":
    main()
