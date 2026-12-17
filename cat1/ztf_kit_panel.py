"""The ZTF panel of one blind measurement kit item: ztf.csv and ztf.png, one code path for every class.

The kit builder calls ``kit_epochs`` with the star's real ZTF DR24 reader rows (``ztf.normalize``) and, only for
an injected-dip known-truth control, the Gaia ``InjectionSpec``; then ``write_ztf_files`` serializes whatever came
back. Candidates, decoy controls and injected controls therefore share the columns, row order, number format,
missing-value display and plot code. An item without ZTF data carries one reason from ``REASONS`` (missing stays
missing with a reason, review r668 M2); the reason row in ztf.csv and the PNG text depend only on the reason, never
on the class. The injection record goes only to the private key, never into the item folder.
"""

import csv
import io
import math

from .config import TIME_SCALE
from .ztf_inject import BANDS, inject_ztf

FILES = ("ztf.csv", "ztf.png")
FIELDS = ("time_tcb", "band", "mag", "mag_error", "quality_ok", "missing_reason")
# Why an item shows no ZTF epoch. The first two are told by the caller (epochs None); the third follows from a matched
# object without a g or r epoch. The 2 arcsec is the reader's association radius, ztf.MATCH_RADIUS.
REASONS = {
    "NOT_IN_STAGED_COPY": "Star lies outside our staged ZTF DR24 copy; ZTF may have observed it.",
    "NO_ZTF_MATCH_2ARCSEC": "No ZTF DR24 object within 2 arcsec in our staged copy.",
    "NO_USABLE_G_R_EPOCH": "ZTF DR24 object matched, but no g or r epoch.",
}
CALLER_REASONS = ("NOT_IN_STAGED_COPY", "NO_ZTF_MATCH_2ARCSEC")
COLOURS = {"g": "#1b7837", "r": "#b2182b"}


def kit_epochs(epochs, spec=None):
    """Return (epochs, private_record). Real data pass unchanged; a spec injects the Gaia dip (private)."""
    if spec is None or epochs is None:
        return epochs, None
    return inject_ztf(epochs, spec)


def _number(value):
    return "" if value is None or not math.isfinite(value) else repr(float(value))


def panel_rows(epochs):
    """g and r epochs as (time, band, mag, error, quality) sorted by time, band, then values."""
    if epochs is None or epochs.num_rows == 0:
        return []
    columns = [epochs[name].to_pylist() for name in ("time_gaia", "instrument_band", "mag", "error", "quality_mask")]
    rows = [(float(t), band, mag, error, bool(good)) for t, band, mag, error, good in zip(*columns, strict=True)
            if band in BANDS]
    # Sort on the time and band, never on a value an injection changed, so injected and real rows keep one order.
    return sorted(rows, key=lambda row: (row[0], row[1]))


def missing_reason(epochs, rows, reason):
    """The reason for an item without g/r rows, None for an item with rows; refuse an unknown or contradictory one."""
    if rows:
        if reason is not None:
            raise ValueError("A ZTF missing reason was given for an item with g/r epochs")
        return None
    if epochs is None:
        if reason not in CALLER_REASONS:
            raise ValueError(f"No ZTF epochs: reason must be one of {CALLER_REASONS}")
        return reason
    if reason not in (None, "NO_USABLE_G_R_EPOCH"):
        raise ValueError("A matched ZTF object without g/r epochs has reason NO_USABLE_G_R_EPOCH")
    return "NO_USABLE_G_R_EPOCH"


def csv_text(rows, reason=None):
    stream = io.StringIO()
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(FIELDS)
    writer.writerows((_number(t), band, _number(mag), _number(error), int(good), "")
                     for t, band, mag, error, good in rows)
    if reason is not None:
        writer.writerow(("", "", "", "", "", reason))
    return stream.getvalue()


def check_ztf_csv(raw):
    """Strict reader for ztf.csv: the exact header, then either g/r rows (finite numbers or empty, quality 0 or 1,
    empty reason) or exactly one row with only a known missing reason. Returns the g/r rows."""
    lines = list(csv.reader(raw.decode("utf-8").splitlines(), strict=True))
    if not lines or tuple(lines[0]) != FIELDS:
        raise ValueError("Unexpected ZTF panel CSV header")
    if len(lines) == 2 and len(lines[1]) == len(FIELDS) and lines[1][-1] != "":
        if lines[1][-1] not in REASONS or any(lines[1][:-1]):
            raise ValueError("Unexpected ZTF missing reason row")
        return []
    if len(lines) == 1:
        raise ValueError("ZTF panel CSV without rows needs a missing reason")
    parsed = []
    for row in lines[1:]:
        if (len(row) != len(FIELDS) or row[1] not in BANDS or row[4] not in ("0", "1") or row[0] == ""
                or row[5] != ""):
            raise ValueError("Unexpected value in ZTF panel CSV")
        values = []
        for cell in (row[0], row[2], row[3]):
            value = None if cell == "" else float(cell)
            if value is not None and (not math.isfinite(value) or repr(value) != cell):
                raise ValueError("Unexpected number in ZTF panel CSV")
            values.append(value)
        parsed.append((values[0], row[1], values[1], values[2], row[4] == "1"))
    return parsed


def no_data_text(reason):
    return f"No ZTF epochs shown. Reason: {reason}. {REASONS[reason]}"


def draw(path, code, rows, reason=None):
    from matplotlib import rc_context, rcParamsDefault
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure

    # Control rendering independently of local matplotlibrc and omit PNG text chunks.
    with rc_context(rcParamsDefault):
        figure = Figure(figsize=(11.7, 6.0), dpi=160)
        FigureCanvasAgg(figure)
        figure.suptitle(f"{code}   |   ZTF DR24 PSF magnitudes (filled: quality flag clean, open: flagged)",
                        fontsize=13)
        if not rows:
            figure.text(0.5, 0.5, no_data_text(reason), ha="center")
        else:
            times = [row[0] for row in rows]
            margin = max((max(times) - min(times)) * 0.015, 1.0)
            limits = min(times) - margin, max(times) + margin
            axes = figure.subplots(len(BANDS), 1, sharex=True)
            for axis, band in zip(axes, BANDS, strict=True):
                points = [row for row in rows if row[1] == band and row[2] is not None]
                for good in (True, False):
                    subset = [row for row in points if row[4] == good]
                    if subset:
                        axis.errorbar([row[0] for row in subset], [row[2] for row in subset],
                                      yerr=[row[3] if row[3] is not None and row[3] > 0 else 0 for row in subset],
                                      fmt=".", color=COLOURS[band], fillstyle="full" if good else "none",
                                      markersize=4, elinewidth=0.5, capsize=0)
                axis.set_title(f"ZTF {band}" + ("" if points else " (no epochs)"), fontsize=11)
                axis.set(xlim=limits, ylabel="mag")
                if points:
                    axis.invert_yaxis()
                else:
                    axis.set_yticks([])
                axis.ticklabel_format(axis="x", style="plain", useOffset=False)
            axes[-1].set_xlabel(f"Time (days, {TIME_SCALE})")
        figure.savefig(path, metadata={"Software": None})


def write_ztf_files(folder, code, epochs, reason=None):
    """Write ztf.csv and ztf.png for one item from reader rows (real or already injected), or from None with the
    caller's reason (NOT_IN_STAGED_COPY or NO_ZTF_MATCH_2ARCSEC)."""
    rows = panel_rows(epochs)
    reason = missing_reason(epochs, rows, reason)
    (folder / FILES[0]).write_text(csv_text(rows, reason), encoding="utf-8", newline="\n")
    draw(folder / FILES[1], code, rows, reason)
