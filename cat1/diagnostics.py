"""Describe the verified release run-list roster (46,337 sources) using only local rebuild products."""

if __name__ == "__main__":
    from cat1.diagnostics import main

    raise SystemExit(main())

import argparse
from collections import Counter
import csv
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

from astropy.coordinates import SkyCoord
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from tools.backup_manifest import write_run_manifest
from tools.run_class import MANIFEST_RUN_CLASS_PROBE, RUN_CLASS_PROBE, require_run_manifest
from . import config, events, scan_law, tiers
from .artefact_tests import apply_scan_law, index, read_rows


TABLE = "15_candidate_diagnostics_v1.csv"
TRANSITS = "marked_transits.parquet"
BANDS = events.PHOT_BANDS
KEY = {"source_id": pa.int64(), "transit_id": pa.int64()}
F, S = pa.float64(), pa.string()
SOURCE_FIELDS = ("ra", "dec", "parallax", "parallax_error", "bp_rp", "phot_g_mean_mag")
PHOTOMETRY = {f"{band}_{name}": F for band in BANDS for name in ("time", "flux", "flux_error")}
ANGLES = (scan_law.MEASURED, scan_law.DERIVED)
WEEK_DAYS = 7
SCAN_ANGLE_MODULO_DEG = 180
ANGLE_BIN_DEG = 10
CMD_NOTE = "No extinction correction. No pinned random DR4 reference sample in this rebuild."
NO_EVENT_PRODUCT_REASON = "Not in events roster: no event product for this source."
PLOTS = ("d1_colour_magnitude.png", "d2_galactic_sky.png", "d2_marked_weeks.png", "d2_scan_angles.png")

COLUMNS = {
    "source_id": ("decimal int64", "Gaia DR4 source identifier.", "tables/classes"),
    "candidate_class": ("none", "Unchanged candidate class, included for figure colour.", "tables/classes"),
    "parallax": ("mas", "Catalogue parallax, including negative values.", "esa/source"),
    "parallax_error": ("mas", "Catalogue parallax standard error.", "esa/source"),
    "parallax_over_error": ("ratio", "Parallax divided by its finite, positive error.", "esa/source"),
    "bp_rp": ("mag", "Catalogue BP minus RP colour.", "esa/source"),
    "phot_g_mean_mag": ("mag", "Catalogue mean G magnitude.", "esa/source"),
    "ruwe": ("dimensionless", "Catalogue renormalised unit weight error, if present.", "esa/source"),
    "m_g": ("mag", "G + 5 log10(parallax in mas) - 10, only for parallax/error >= 5. No extinction correction.", "esa/source"),
    "galactic_l_deg": ("deg", "Galactic longitude in [0, 360).", "esa/source ICRS ra, dec via Astropy"),
    "galactic_b_deg": ("deg", "Galactic latitude in [-90, 90].", "esa/source ICRS ra, dec via Astropy"),
    "n_marked": ("count", "Marked transits, including those with missing diagnostic values.", "events/sources and events/marked"),
    "median_bp_over_g_depth": ("ratio", "Median of the signed per-transit BP/G depth ratios.", "events/marked and events/lightcurve"),
    "median_rp_over_g_depth": ("ratio", "Median of the signed per-transit RP/G depth ratios.", "events/marked and events/lightcurve"),
    "n_ratio_transits": ("count", "Size of the common set used for both medians.", TRANSITS),
    "v21_dev_tile": ("boolean", "True if the source lies on one of detector v2.1's 7 TRAIN/VAL_SELECT/VAL_CAL tiles (80203, 8302, A232, B123, 801103, 80102, B122), False otherwise, or empty with reason if unmapped. Descriptive only.", "source_id Gaia DR4 HEALPix region"),
    "has_out_of_window_dips": ("boolean", "True iff single-episode outcome (events/sources recurrence == ONE_EPISODE or candidate_class == SINGLE_EVENT_UNCONFIRMED) and n_other_dip_transits > 0, False when both inputs are known and not met, or empty with reason when recurrence or n_other_dip_transits is unavailable. Descriptive only.", "events/sources and tables/classes"),
    "missing_reason": ("JSON object", "Reason keyed by each empty diagnostic field. Empty if none are missing.", "diagnostics"),
}
TRANSIT_COLUMNS = {
    "source_id": ("int64", COLUMNS["source_id"][1], "events/marked"),
    "transit_id": ("int64", "Gaia transit identifier.", "events/marked"),
    "g_time": (f"d, {config.TIME_SCALE}", "Marked transit G observation time.", "events/marked"),
    "scan_angle_deg": ("deg", "Scan position angle reduced modulo 180 degrees.", "events/lightcurve and scan_law/angles"),
    "scan_angle_provenance": ("none", "measured_epoch_astrometry or commanded_scan_law. Empty without an angle.", "events/lightcurve and scan_law/angles"),
    **{f"{band}_depth": ("fraction", "1 minus transit flux divided by the band baseline median.", "events/marked and events/lightcurve")
       for band in BANDS},
    **{f"{band}_depth_error": ("fraction", "Approximate propagated one-sigma depth error.", "events/marked and events/lightcurve")
       for band in BANDS},
    "bp_over_g_depth": ("ratio", "Signed BP/G depth for a complete same-transit triplet with nonzero G depth.", "This transit"),
    "rp_over_g_depth": ("ratio", "Signed RP/G depth for the same triplet.", "This transit"),
    "missing_reason": COLUMNS["missing_reason"],
}
TRANSIT_SCHEMA = pa.schema([
    pa.field(name, KEY.get(name, S if name in ("scan_angle_provenance", "missing_reason") else F),
             metadata={"unit": unit})
    for name, (unit, _, _) in TRANSIT_COLUMNS.items()
])


def column_document():
    lines = []
    for name, columns in ((TABLE, COLUMNS), (TRANSITS, TRANSIT_COLUMNS)):
        lines += [f"## `diagnostics/{name}`", "",
                  "| Column | Unit | Meaning | Source |", "| --- | --- | --- | --- |"]
        lines += [f"| `{key}` | {unit} | {meaning} | {source} |"
                  for key, (unit, meaning, source) in columns.items()]
        lines.append("")
    return lines


def reasons_json(reasons):
    return json.dumps(reasons, sort_keys=True, allow_nan=False) if reasons else None


def source_values(source, reasons, *, has_ruwe):
    result = {}
    for name in (*SOURCE_FIELDS[2:], "ruwe"):
        value = events.finite_value(source.get(name)) if source is not None else None
        if value is None:
            reasons[name] = (
                "Column not present in the pinned ESA source schema." if name == "ruwe" and not has_ruwe else
                "No pinned ESA source row." if source is None else "Catalogue value missing or nonfinite."
            )
        result[name] = value
    ratio = absolute = None
    parallax, error, g = (result[k] for k in ("parallax", "parallax_error", "phot_g_mean_mag"))
    if parallax is None or not events.positive(error):
        reasons["parallax_over_error"] = "Requires a finite parallax and finite positive parallax error."
    else:
        ratio = events.finite_value(parallax / error)
        if ratio is None:
            reasons["parallax_over_error"] = "Ratio outside floating-point range."
    if ratio is None:
        reasons["m_g"] = "Parallax/error is unavailable."
    elif ratio < 5:
        reasons["m_g"] = "Parallax/error below 5."
    elif g is None:
        reasons["m_g"] = "Catalogue G magnitude is unavailable."
    else:
        absolute = g + 5 * math.log10(parallax) - 10
    result.update(parallax_over_error=ratio, m_g=absolute)
    return result


def galactic_positions(sources):
    positions = {}
    for sid, row in sources.items():
        ra, dec = (events.finite_value(row[k]) for k in ("ra", "dec"))
        if ra is not None and dec is not None and 0 <= ra < 360 and -90 <= dec <= 90:
            positions[sid] = (ra, dec)
    if not positions:
        return {}
    ra, dec = zip(*positions.values(), strict=True)
    galactic = SkyCoord(ra=list(ra), dec=list(dec), unit="deg", frame="icrs").galactic
    return dict(zip(positions, zip(galactic.l.deg.tolist(), galactic.b.deg.tolist(), strict=True), strict=True))


def _finite_median(values):
    """Return the median of nonempty finite values without midpoint overflow."""
    ordered = sorted(values)
    middle = len(ordered) // 2
    hi = ordered[middle]
    if len(ordered) % 2:
        return hi
    lo = ordered[middle - 1]
    total = lo + hi
    # An overflowing sum implies matching signs, so the difference is finite.
    return total / 2 if math.isfinite(total) else lo + (hi - lo) / 2


def baseline_stats(rows):
    """Keep the upstream baseline flags and estimate a median per band."""
    result = {}
    for band in BANDS:
        pairs = [(r[f"{band}_flux"], r[f"{band}_flux_error"]) for r in rows
                 if r["baseline"] and events.finite_value(r[f"{band}_time"]) is not None
                 and events.positive(r[f"{band}_flux"])]
        if not pairs:
            result[band] = (None, None)
            continue
        fluxes, errors = zip(*pairs, strict=True)
        center = _finite_median(fluxes)
        noises = [error for error in errors if events.positive(error)]
        noise = _finite_median(noises) if noises else 0.0
        scatter = config.MAD_SCALE * _finite_median(abs(f - center) for f in fluxes)
        sigma = (noise if len(fluxes) == 1
                 else math.sqrt(math.pi / 2) / math.sqrt(len(fluxes)) * max(noise, scatter))
        result[band] = (center, sigma if events.positive(sigma) else None)
    return result


def transit_values(row, baselines):
    values = {k: row[k] for k in KEY}
    reasons = {}
    time = events.finite_value(row["g_time"])
    angle = events.finite_value(row["scan_pos_angle"])
    folded = None
    if time is None:
        reasons["g_time"] = "No finite marked G observation time."
    if angle is None:
        angle_reason = " ".join(dict.fromkeys(filter(None, (row["scan_angle_reason"], row["scan_law_reason"]))))
        reasons["scan_angle_deg"] = reasons["scan_angle_provenance"] = angle_reason or "No available scan angle."
    else:
        folded = angle % SCAN_ANGLE_MODULO_DEG
        # A tiny negative angle can round to the excluded upper endpoint.
        if folded >= SCAN_ANGLE_MODULO_DEG:
            folded = 0.0
    values.update(g_time=time, scan_angle_deg=folded,
                  scan_angle_provenance=row["scan_angle_provenance"] if angle is not None else None)
    for band, (center, center_error) in baselines.items():
        depth_key, error_key = f"{band}_depth", f"{band}_depth_error"
        depth = depth_error = None
        flux = events.finite_value(row[f"{band}_flux"])
        error = row[f"{band}_flux_error"]
        if events.finite_value(row[f"{band}_time"]) is None or flux is None:
            reasons[depth_key] = "Band observation time or flux missing or nonfinite."
        elif center is None:
            reasons[depth_key] = "No usable out-of-event baseline flux in this band."
        else:
            depth = events.finite_value(1 - flux / center)
            if depth is None:
                reasons[depth_key] = "Depth outside floating-point range."
        if depth is None:
            reasons[error_key] = reasons[depth_key]
        elif not events.positive(error):
            reasons[error_key] = "No finite positive transit flux error."
        elif center_error is None:
            reasons[error_key] = "No usable estimate of the baseline median uncertainty."
        else:
            depth_error = events.finite_value(math.hypot(error / center, (flux / center) * (center_error / center)))
            if depth_error is None:
                reasons[error_key] = "Depth error outside floating-point range."
        values.update({depth_key: depth, error_key: depth_error})
    g, bp, rp = (values[f"{band}_depth"] for band in BANDS)
    ratios = (None, None)
    if any(d is None for d in (g, bp, rp)):
        reason = "Requires usable G, BP and RP depths in the same transit."
    elif g == 0:
        reason = "G depth is zero."
    else:
        ratios = tuple(events.finite_value(d / g) for d in (bp, rp))
        reason = "Depth ratio outside floating-point range." if None in ratios else None
    for name, ratio in zip(("bp_over_g_depth", "rp_over_g_depth"), ratios, strict=True):
        values[name] = ratio if reason is None else None
        if reason is not None:
            reasons[name] = reason
    return dict(values, missing_reason=reasons_json(reasons))


def build(data):
    require_run_manifest(data)
    # Owner C90-C92 (2026-12-09): evaluate all 46,337 verified run-list rows alike.
    class_rows = tiers.read_verified_classes(
        data / "tables/classes.parquet", data_root=data, fixed_only=False,
    )
    classes = index(
        [{"source_id": row["source_id"], "candidate_class": row["candidate_class"]} for row in class_rows],
        "source_id",
    )
    has_ruwe = "ruwe" in pq.read_schema(data / "esa/source.parquet").names
    fields = (*SOURCE_FIELDS, "ruwe") if has_ruwe else SOURCE_FIELDS
    sources = index(read_rows(data, "esa/source", {"source_id": pa.int64(), **dict.fromkeys(fields, F)}), "source_id")
    event_sources = index(read_rows(data, "events/sources", {
        "source_id": pa.int64(), "n_marked": pa.int64(),
        "recurrence": S, "n_other_dip_transits": pa.int64(),
        "events_reason": S,
    }, optional_columns=("recurrence", "n_other_dip_transits", "events_reason")), "source_id")
    if sources.keys() - classes.keys() or event_sources.keys() - classes.keys():
        raise ValueError("ESA or event source IDs do not match the candidate roster.")

    angle_fields = {"scan_pos_angle": F, "scan_angle_reason": S}
    curve_fields = {**KEY, **PHOTOMETRY, **angle_fields, "baseline": pa.bool_(), "marked": pa.bool_()}
    lc = read_rows(data, "events/lightcurve", curve_fields)
    marked = read_rows(data, "events/marked", {**KEY, **PHOTOMETRY, "scan_angle_reason": S})
    curve_keys = index(lc, *KEY)
    mark_keys = index(marked, *KEY)
    for (sid, tid), row in curve_keys.items():
        if sid not in event_sources or tid <= 0 or None in (row["baseline"], row["marked"]) or (
                row["baseline"] and row["marked"]):
            raise ValueError("Invalid light-curve identity or baseline/marked flags.")
    if mark_keys.keys() != {key for key, row in curve_keys.items() if row["marked"]}:
        raise ValueError("Marked light-curve and event identities differ.")
    # This resolver only annotates the in-memory rows. It does not evaluate tests or write verdicts.
    apply_scan_law(data, lc, marked)
    curves = index(lc, "source_id", multiple=True)
    marks = index(sorted(marked, key=lambda row: (row["source_id"], row["transit_id"])), "source_id", multiple=True)
    sky = galactic_positions(sources)

    candidates, transits = [], []
    for sid in sorted(classes):
        reasons = {}
        values = source_values(sources.get(sid), reasons, has_ruwe=has_ruwe)
        l, b = sky.get(sid, (None, None))
        if l is None:
            reasons["galactic_l_deg"] = reasons["galactic_b_deg"] = (
                "No pinned ESA source row." if sid not in sources else "Missing or invalid catalogue ICRS ra/dec."
            )
        ev_src = event_sources.get(sid)
        if ev_src is None:
            details = []
            n_marked = n_ratio_transits = None
            reasons["n_marked"] = reasons["n_ratio_transits"] = NO_EVENT_PRODUCT_REASON
            for band in ("bp", "rp"):
                field = f"median_{band}_over_g_depth"
                values[field] = None
                reasons[field] = NO_EVENT_PRODUCT_REASON
            disc = tiers.descriptive_disclosure_fields(
                sid,
                recurrence=None,
                n_other_dip_transits=None,
                candidate_class=classes[sid]["candidate_class"],
                events_reason=NO_EVENT_PRODUCT_REASON,
            )
        else:
            base = baseline_stats(curves.get(sid, ()))
            details = [transit_values(row, base) for row in marks.get(sid, ())]
            if len(details) != ev_src["n_marked"]:
                raise ValueError(f"{sid}: events/sources marked count disagrees with events/marked.")
            used = [row for row in details if row["bp_over_g_depth"] is not None]
            n_marked, n_ratio_transits = len(details), len(used)
            for band in ("bp", "rp"):
                field = f"median_{band}_over_g_depth"
                values[field] = _finite_median(row[f"{band}_over_g_depth"] for row in used) if used else None
                if not used:
                    reasons[field] = "No marked transits." if not details else "No complete triplet with finite depth ratios."
            disc = tiers.descriptive_disclosure_fields(
                sid,
                recurrence=ev_src.get("recurrence"),
                n_other_dip_transits=ev_src.get("n_other_dip_transits"),
                candidate_class=classes[sid]["candidate_class"],
                events_reason=ev_src.get("events_reason"),
            )
        if disc["v21_dev_tile"] is None:
            reasons["v21_dev_tile"] = disc["v21_dev_tile_reason"]
        if disc["has_out_of_window_dips"] is None:
            reasons["has_out_of_window_dips"] = disc["has_out_of_window_dips_reason"]
        candidates.append(dict(classes[sid], **values, galactic_l_deg=l, galactic_b_deg=b,
                               n_marked=n_marked, n_ratio_transits=n_ratio_transits,
                               v21_dev_tile=disc["v21_dev_tile"],
                               has_out_of_window_dips=disc["has_out_of_window_dips"],
                               missing_reason=reasons_json(reasons)))
        transits.extend(details)
    return candidates, transits


def distribution(candidates, transits):
    weeks = Counter(math.floor(r["g_time"] / WEEK_DAYS) for r in transits if r["g_time"] is not None)
    time_bins = [dict(start_gaia_day=w * WEEK_DAYS, stop_gaia_day=(w + 1) * WEEK_DAYS, count=weeks[w])
                 for w in range(min(weeks), max(weeks) + 1)] if weeks else []
    top = sorted((b for b in time_bins if b["count"]), key=lambda b: (-b["count"], b["start_gaia_day"]))[:10]
    n_angle_bins = SCAN_ANGLE_MODULO_DEG // ANGLE_BIN_DEG
    angles = Counter()
    for row in transits:
        angle = row["scan_angle_deg"]
        if angle is None:
            continue
        provenance = row["scan_angle_provenance"]
        if not (0 <= angle < n_angle_bins * ANGLE_BIN_DEG and provenance in ANGLES):
            raise ValueError(f"Invalid scan angle or provenance for binning: {angle!r}, {provenance!r}")
        angles[int(angle // ANGLE_BIN_DEG), provenance] += 1
    angle_bins = [dict(start_deg=i * ANGLE_BIN_DEG, stop_deg=(i + 1) * ANGLE_BIN_DEG,
                       counts={label: angles[i, label] for label in ANGLES})
                  for i in range(n_angle_bins)]
    return {
        "n_candidates": len(candidates),
        "n_cmd_plotted": sum(r["m_g"] is not None and r["bp_rp"] is not None for r in candidates),
        "cmd_background": None, "cmd_note": CMD_NOTE,
        "n_sky_plotted": sum(r["galactic_l_deg"] is not None for r in candidates),
        "n_marked": len(transits),
        "n_ratio_transits": sum(r["n_ratio_transits"] for r in candidates if r["n_ratio_transits"] is not None),
        "time_scale": config.TIME_SCALE, "time_bin_width_days": WEEK_DAYS, "time_bin_origin_gaia_day": 0,
        "n_missing_time": len(transits) - sum(weeks.values()), "time_bins": time_bins, "top_10_weeks": top,
        "scan_angle_modulo_deg": SCAN_ANGLE_MODULO_DEG, "scan_angle_bin_width_deg": ANGLE_BIN_DEG,
        "n_missing_angle": len(transits) - sum(angles.values()), "scan_angle_bins": angle_bins,
    }


def plot(out, candidates, summary):
    from matplotlib import rc_context, rcParamsDefault
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure

    def figure(*, projection=None):
        fig = Figure(figsize=(8, 4.9), dpi=140)
        FigureCanvasAgg(fig)
        fig.subplots_adjust(left=0.12, right=0.97, top=0.89, bottom=0.19)
        return fig, fig.add_subplot(projection=projection)

    def save(fig, ax, name, title, note, empty=False):
        ax.set_title(title, pad=13)
        if empty:
            ax.text(0.5, 0.5, "No values available", ha="center", va="center", transform=ax.transAxes,
                    bbox={"facecolor": "white", "edgecolor": "none"})
        fig.text(0.12, 0.04, note, fontsize=9, color="#404040")
        fig.savefig(out / name, metadata={"Software": "cat1.diagnostics", "Description": note})
        fig.clear()

    with rc_context(rc=rcParamsDefault):
        fig, ax = figure()
        colours = ("#6c757d", "#9467bd", "#0072b2", "#e69f00", "#009e73", "#56b4e9")
        for label, colour in zip(config.CLASSES, colours, strict=True):
            rows = [r for r in candidates if r["candidate_class"] == label
                    and r["m_g"] is not None and r["bp_rp"] is not None]
            if rows:
                ax.scatter([r["bp_rp"] for r in rows], [r["m_g"] for r in rows],
                           label=label, color=colour, s=12, alpha=0.8, edgecolors="none")
        if summary["n_cmd_plotted"]:
            ax.legend(fontsize=8, loc="best")
        ax.set(xlabel="BP - RP (mag)", ylabel="Absolute G magnitude (mag)")
        ax.invert_yaxis()
        save(fig, ax, PLOTS[0], "D1  Candidate colour-magnitude diagram", CMD_NOTE, not summary["n_cmd_plotted"])

        fig, ax = figure(projection="aitoff")
        rows = [r for r in candidates if r["galactic_l_deg"] is not None]
        l = [-((r["galactic_l_deg"] + 180) % 360 - 180) for r in rows]
        ax.scatter(np.radians(l), np.radians([r["galactic_b_deg"] for r in rows]),
                   color="#0072b2", s=10, alpha=0.65, edgecolors="none")
        ax.set_xticklabels([f"{d}°" for d in (150, 120, 90, 60, 30, 0, 330, 300, 270, 240, 210)])
        ax.grid(True, alpha=0.4)
        save(fig, ax, PLOTS[1], "D2  Galactic sky distribution",
             f"Galactic longitude increases leftward. {len(rows)} of {len(candidates)} candidates plotted.", not rows)

        fig, ax = figure()
        bins = summary["time_bins"]
        ax.bar([b["start_gaia_day"] for b in bins], [b["count"] for b in bins],
               width=WEEK_DAYS, align="edge", color="#0072b2")
        ax.set(xlabel=f"Gaia time (days, {config.TIME_SCALE})", ylabel="Marked transits")
        save(fig, ax, PLOTS[2], "D2  Marked transit times",
             f"7-day bins from Gaia day 0. Missing marked G times: {summary['n_missing_time']}.", not bins)

        fig, ax = figure()
        bins = summary["scan_angle_bins"]
        x = [b["start_deg"] for b in bins]
        measured, commanded = ([b["counts"][label] for b in bins] for label in ANGLES)
        ax.bar(x, measured, width=ANGLE_BIN_DEG, align="edge", color="#0072b2", label="Measured epoch astrometry")
        ax.bar(x, commanded, width=ANGLE_BIN_DEG, align="edge", color="#e69f00", bottom=measured,
               label="Commanded scan law")
        ax.set(xlim=(0, 180), xticks=range(0, 181, 30), xlabel="Scan angle modulo 180 (deg)", ylabel="Marked transits")
        ax.legend(fontsize=8)
        save(fig, ax, PLOTS[3], "D2  Marked transit scan angles",
             f"10-degree bins. Missing marked angles: {summary['n_missing_angle']}.", not any(measured + commanded))


def write(out, candidates, transits, *, run_class=None):
    if out.is_symlink() or (out.exists() and (not out.is_dir() or any(out.iterdir()))):
        raise ValueError(f"Diagnostics output must be absent or empty: {out}")
    summary = distribution(candidates, transits)
    if run_class == MANIFEST_RUN_CLASS_PROBE:
        summary["run_class"] = MANIFEST_RUN_CLASS_PROBE
    # atomic-publication: out
    with TemporaryDirectory(prefix=".diagnostics-", dir=out.parent) as temp:
        stage = Path(temp) / "diagnostics"
        stage.mkdir()
        with (stage / TABLE).open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=COLUMNS, lineterminator="\n")
            writer.writeheader()
            for row in candidates:
                for field, value in row.items():
                    if isinstance(value, (float, np.floating)) and not math.isfinite(value):
                        raise ValueError(f"{TABLE}: nonfinite value for {field} in source {row['source_id']}")
                writer.writerow(row)
        pq.write_table(pa.Table.from_pylist(transits, schema=TRANSIT_SCHEMA), stage / TRANSITS, compression="zstd")
        (stage / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True, allow_nan=False) + "\n",
                                           encoding="utf-8", newline="\n")
        plot(stage, candidates, summary)
        if run_class == MANIFEST_RUN_CLASS_PROBE:
            write_run_manifest(stage, RUN_CLASS_PROBE, hash_files=True)
        if out.exists():
            out.rmdir()
        stage.rename(out)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", required=True, type=Path)
    args = parser.parse_args(argv)
    manifest = require_run_manifest(args.data)
    write(args.data / "diagnostics", *build(args.data), run_class=manifest["run_class"])
