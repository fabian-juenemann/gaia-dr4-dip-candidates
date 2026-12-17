"""Verified Gaia DR4 Event Log context, never a photometry mask."""

from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import io
import math
from statistics import median
from zipfile import BadZipFile, ZipFile
from zlib import error as ZlibError

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from tools.backup_manifest import ESA_EVENT_LOG
from tools.backup_upload import BUCKET


PRODUCT = "event_log"
URI = f"{BUCKET}/v1_release/esa_full_staging/EventLog/{ESA_EVENT_LOG}"
# Pinned observations, not tolerances: real_archive_verify_21ea317_20261207.txt,
# el_verify_0625c60_20261207.txt, and ESA excerpts item 5.
SHA256 = "7264b2f90a1ac923de6b4734ef4cdcc3401d99b59ead74feef483be6ab56bca8"
ZIP_BYTES = 196_377
ROW_COUNT = 2_119
MEMBER = "gaia-dr4-event-log/gaia-dr4-event-log_261202.parquet"
UNAVAILABLE = "ESA_EVENT_LOG_UNAVAILABLE"
OBMT_UNAVAILABLE = "TRANSIT_OBMT_UNAVAILABLE"
BOUNDED = "BOUNDED_OVERLAP"
OPEN_ONLY = "POSSIBLE_OPEN_END_ONLY"
SPAN_ONLY = "POSSIBLE_SPAN_CONTEXT_ONLY"
SPAN_INCONSISTENT = "SPAN_INCONSISTENT"
SPAN_UNVERIFIED = "SPAN_UNVERIFIED"
NO_OVERLAP = "NO_OVERLAP"
# Pinned start extrema rounded outwards, chosen after seeing DR4 data (ESA excerpts item 5).
OBMT_RANGE_REV = (1078, 9101)
# Event Log ECSV header utc_start/utc_end: "approximate UTC", minute format
# (quoted from research/eventlog_time_sources_20261207.md, not reopened).
# One displayed minute for the span floor and for each endpoint, chosen after seeing DR4 data.
SPAN_ABS_SECONDS = timedelta(minutes=1).total_seconds()
# Day-like values occur in the pinned extract. No source found for a mission margin (same dated search).
# Chosen after seeing DR4 data: one full day for range validation only, not for bounded agreement.
UTC_RANGE_MARGIN = timedelta(days=1)
# Lindegren et al. (2018), Sect. 2.1: "nominal revolutions of exactly 21 600 s (6 h) onboard time"
# (quoted from research/eventlog_time_sources_20261207.md, not reopened).
MIN_UTC_SPAN_SECONDS = 21_600  # One revolution, chosen as the duration floor after seeing DR4 data.
# No source found, chosen after seeing DR4 data (2026-12-07 search in EVENT_LOG_DESIGN.md).
SPAN_REL, MIN_COMPARABLE = 0.0001, 12
# No source found, chosen after seeing DR4 data (2026-12-07 search in EVENT_LOG_DESIGN.md).
MAX_MEDIAN_UNIT_ERROR, MAX_MEDIAN_EPOCH_ERROR_SECONDS = 0.005, 120
# Exact pinned Parquet OBMT endpoint pair for event 41800 (ESA excerpts item 5), selected after seeing DR4 data.
ANCHOR_ID, ANCHOR_REV = 41800, (2118.296630859375, 2122.296630859375)
# Exact pinned UTC endpoint pair for event 41800 (ESA excerpts item 5), selected after seeing DR4 data.
ANCHOR_UTC = (datetime(2015, 4, 11, 10, tzinfo=timezone.utc), datetime(2015, 4, 12, 10, tzinfo=timezone.utc))
# Display cap only. No source found in the 2026-12-07 Event Log search, chosen after seeing DR4 data.
OPEN_END_DISPLAY_LIMIT = 5
ERRORS = (OSError, ValueError, BadZipFile, pa.ArrowException, ZlibError, EOFError)
COLUMNS = {
    "event_log_obmt_rev": pa.float64(),
    "event_log_status": pa.string(),
    "event_log_ids": pa.list_(pa.int64()),
    "event_log_count": pa.int64(),
    "event_log_has_fuzzy": pa.bool_(),
    "event_log_span_context_ids": pa.list_(pa.int64()),
    "event_log_has_open_end": pa.bool_(),
    "event_log_open_end_ids": pa.list_(pa.int64()),
    "event_log_open_end_count": pa.int64(),
    "event_log_open_end_has_fuzzy": pa.bool_(),
    "event_log_open_end_nearest_start_rev": pa.float64(),
}


@dataclass(frozen=True)
class Event:
    event_id: int
    scope: str
    event: str
    obmt_start: float
    obmt_end: float | None
    fuzzy: bool
    span_status: str | None = None
    utc_window: tuple[float, float] | None = None

    def __post_init__(self):
        # A nullable floating endpoint may be encoded as Parquet null or IEEE NaN.
        if type(self.obmt_end) is float and math.isnan(self.obmt_end):
            object.__setattr__(self, "obmt_end", None)
        if self.obmt_end is None and (self.span_status is not None or self.utc_window is not None):
            raise ValueError("Open-ended Event Log row cannot have span context")


def quantisation(rev, dtype, seconds_per_rev=None):
    """Half the adjacent-value step in seconds for rounding OBMT revolutions to nearest."""
    if seconds_per_rev is None:
        from .artefact_tests import OBMT_REV_NS

        seconds_per_rev = OBMT_REV_NS / 1e9
    # The pinned OBMT fields are float32 (ESA excerpts item 5). Compute from storage, not Python's widened value.
    # No source found for the /2 half-step round-to-nearest factor (2026-12-08 offline check of local Python
    # 3.12.3 sys.float_info/math.ulp, NumPy 2.5.5 numpy.spacing/numpy.float32/numpy.finfo/numpy.ndarray.astype,
    # PyArrow Parquet docs, research/eventlog_time_sources_20261207.md, and research/esa_doc_excerpts_20261207.md;
    # IEEE 754-2019 not reopened offline, no network access); chosen after seeing DR4 data as the symmetric
    # midpoint bound under round-to-nearest float32 storage (conservative compared with a full-step bound).
    return float(np.spacing(dtype(rev))) * seconds_per_rev / 2


def verify_archive(content):
    from .artefact_tests import OBMT_REV_NS

    # Do not open any member before verifying the complete staged archive.
    if hashlib.sha256(content).hexdigest() != SHA256:
        raise ValueError("Event Log ZIP SHA-256 differs from the pinned bucket copy")
    if len(content) != ZIP_BYTES:
        raise ValueError("Event Log ZIP size differs from the pinned bucket copy")
    columns = ("event_id", "scope", "event", "obmt_start", "obmt_end", "fuzzy", "utc_start", "utc_end")
    with ZipFile(io.BytesIO(content)) as archive:
        if archive.namelist().count(MEMBER) != 1:
            raise ValueError("Event Log ZIP does not have exactly one pinned Parquet member")
        try:
            member_bytes = archive.read(MEMBER)
        except RuntimeError as exc:
            raise ValueError(f"Cannot read Event Log ZIP member {MEMBER}: {exc}") from exc
        table = pq.ParquetFile(io.BytesIO(member_bytes)).read(columns=columns)
    if len(table.column_names) != len(columns) or set(table.column_names) != set(columns) or table.num_rows != ROW_COUNT:
        raise ValueError("Event Log member schema or row count differs from the pinned copy")
    if any(not predicate(table.schema.field(column).type) for column, predicate in (
            ("event_id", pa.types.is_integer), ("scope", pa.types.is_string), ("event", pa.types.is_string),
            ("obmt_start", pa.types.is_floating), ("obmt_end", pa.types.is_floating),
            ("fuzzy", pa.types.is_boolean), ("utc_start", pa.types.is_timestamp), ("utc_end", pa.types.is_timestamp))):
        raise ValueError("Invalid Event Log schema field type")
    seconds_per_rev = OBMT_REV_NS / 1e9
    margin_rev = UTC_RANGE_MARGIN.total_seconds() / seconds_per_rev
    utc_lo, utc_hi = OBMT_RANGE_REV[0] - margin_rev, OBMT_RANGE_REV[1] + margin_rev
    start_dtype, end_dtype = (table.schema.field(name).type.to_pandas_dtype() for name in ("obmt_start", "obmt_end"))
    rows, ids, ratios, epoch_errors, inconsistent, unverified = [], set(), [], [], {}, []
    anchor_ok = False
    complete = 0

    def to_rev(utc, name, event_id):
        if utc is None:
            return None
        rev = ANCHOR_REV[0] + (utc - ANCHOR_UTC[0]).total_seconds() / seconds_per_rev
        if not utc_lo <= rev <= utc_hi:
            raise ValueError(f"Event Log UTC {name} outside the pinned mission range for event {event_id}")
        return rev

    for data in table.to_pylist():
        utc_start, utc_end = data.pop("utc_start"), data.pop("utc_end")
        row = Event(**data)
        start, end = row.obmt_start, row.obmt_end
        if (type(row.event_id) is not int or row.event_id in ids or type(row.fuzzy) is not bool
                or not all(isinstance(s, str) and s.strip() for s in (row.scope, row.event))
                or type(start) not in (int, float) or not math.isfinite(start)
                or end is not None and (type(end) not in (int, float) or not math.isfinite(end) or end < start)):
            raise ValueError("Invalid Event Log row")
        if not OBMT_RANGE_REV[0] <= start <= OBMT_RANGE_REV[1]:
            raise ValueError("Event Log OBMT start outside the pinned mission range")
        if end is not None and not OBMT_RANGE_REV[0] <= end <= OBMT_RANGE_REV[1]:
            raise ValueError("Event Log OBMT end outside the pinned mission range")
        if any(t is not None and (not isinstance(t, datetime) or t.utcoffset() != timedelta(0))
               for t in (utc_start, utc_end)):
            raise ValueError(f"Invalid Event Log UTC endpoint for event {row.event_id}")
        utc_seconds = (utc_end - utc_start).total_seconds() if None not in (utc_start, utc_end) else None
        if utc_seconds is not None and utc_seconds < 0:
            raise ValueError(f"Reversed Event Log UTC interval for event {row.event_id}")
        utc_start_rev = to_rev(utc_start, "start", row.event_id)
        utc_end_rev = to_rev(utc_end, "end", row.event_id)
        start_error = abs(start - utc_start_rev) * seconds_per_rev if utc_start_rev is not None else None
        if row.event_id == ANCHOR_ID:
            anchor_ok = (start, end) == ANCHOR_REV and (utc_start, utc_end) == ANCHOR_UTC
        elif start_error is not None:
            epoch_errors.append(start_error)
        if end is not None:
            if utc_seconds is None:
                unverified.append(row.event_id)
                row = Event(**data, span_status=SPAN_UNVERIFIED)
            else:
                complete += 1
                obmt_seconds = (end - start) * seconds_per_rev
                delta = abs(obmt_seconds - utc_seconds)
                start_quant = quantisation(start, start_dtype, seconds_per_rev)
                end_quant = quantisation(end, end_dtype, seconds_per_rev)
                end_error = abs(end - utc_end_rev) * seconds_per_rev
                # The ECSV OBMT fields say "a typical accuracy of a few seconds"
                # (quoted from research/eventlog_time_sources_20261207.md, not reopened). Use the full
                # displayed UTC minute with quantisation, not a day of latitude for midnight labels.
                if (delta > SPAN_ABS_SECONDS + SPAN_REL * utc_seconds + start_quant + end_quant
                        or start_error > SPAN_ABS_SECONDS + start_quant or end_error > SPAN_ABS_SECONDS + end_quant):
                    inconsistent[row.event_id] = delta
                    row = Event(**data, span_status=SPAN_INCONSISTENT, utc_window=(utc_start_rev, utc_end_rev))
                if utc_seconds >= MIN_UTC_SPAN_SECONDS and row.event_id != ANCHOR_ID:
                    ratios.append(obmt_seconds / utc_seconds)
        ids.add(row.event_id)
        rows.append(row)
    count = len(ratios)
    if count < MIN_COMPARABLE:
        raise ValueError(f"Event Log OBMT has {count} comparable non-anchor rows out of {complete} complete pairs. "
                         f"Need at least {MIN_COMPARABLE}")
    if not anchor_ok:
        raise ValueError(f"Event Log OBMT epoch anchor {ANCHOR_ID} does not match the pinned UTC and OBMT endpoints")
    # Every unit comparison also has a start residual, so the minimum above ensures a nonempty epoch sample.
    unit_error, epoch_error = median(abs(value - 1) for value in ratios), median(epoch_errors)
    if unit_error > MAX_MEDIAN_UNIT_ERROR:
        raise ValueError(f"Event Log OBMT unit median relative error {unit_error:.6g} over {count} rows")
    if epoch_error > MAX_MEDIAN_EPOCH_ERROR_SECONDS:
        raise ValueError(f"Event Log OBMT epoch median error {epoch_error:.6g} s over {len(epoch_errors)} rows")
    checks = dict(comparable_rows=count, complete_pairs=complete, median_span_ratio=median(ratios),
                  epoch_rows=len(epoch_errors),
                  median_unit_error=unit_error, median_epoch_error_seconds=epoch_error,
                  bounded_rows=complete - len(inconsistent), open_end_rows=len(rows) - complete - len(unverified),
                  span_inconsistent_count=len(inconsistent), span_inconsistent_ids=sorted(inconsistent),
                  max_span_error_seconds=max(inconsistent.values(), default=None),
                  span_unverified_count=len(unverified), span_unverified_ids=sorted(unverified))
    return EventLog(tuple(sorted(rows, key=lambda row: row.event_id)), verification=checks)


@dataclass(frozen=True)
class EventLog:
    rows: tuple[Event, ...] | None = None
    reason: str | None = None
    verification: dict | None = None
    _bounded: tuple[Event, ...] = field(init=False, repr=False)
    _span_context: tuple[Event, ...] = field(init=False, repr=False)
    _open: tuple[Event, ...] = field(init=False, repr=False)
    _open_starts: tuple[float, ...] = field(init=False, repr=False)
    _first_fuzzy_open: float = field(init=False, repr=False)

    def __post_init__(self):
        rows = self.rows or ()
        bounded = sorted((row for row in rows if row.obmt_end is not None and row.span_status is None),
                         key=lambda row: row.event_id)
        open_rows = sorted((row for row in rows if row.obmt_end is None),
                           key=lambda row: (row.obmt_start, row.event_id))
        object.__setattr__(self, "_bounded", tuple(bounded))
        object.__setattr__(self, "_span_context", tuple(sorted((row for row in rows if row.span_status),
                                                               key=lambda row: row.event_id)))
        object.__setattr__(self, "_open", tuple(open_rows))
        object.__setattr__(self, "_open_starts", tuple(row.obmt_start for row in open_rows))
        object.__setattr__(self, "_first_fuzzy_open", next((row.obmt_start for row in open_rows if row.fuzzy), math.inf))

    def summary(self):
        if self.rows is None:
            return dict(status=UNAVAILABLE, reason=self.reason)
        return dict(status="VERIFIED", path=URI, sha256=SHA256, member=MEMBER, rows=len(self.rows),
                    verification=self.verification)

    def annotations(self, transit_id):
        obmt = transit_revolutions(transit_id)
        result = dict.fromkeys(COLUMNS)
        result["event_log_obmt_rev"] = obmt
        if self.rows is None or obmt is None:
            result["event_log_status"] = UNAVAILABLE if self.rows is None else OBMT_UNAVAILABLE
            return result
        matches = [row for row in self._bounded if row.obmt_start <= obmt <= row.obmt_end]
        span_ids = [row.event_id for row in self._span_context if matches_time(row, [obmt])]
        n_open = bisect_right(self._open_starts, obmt)
        recent = self._open[max(0, n_open - OPEN_END_DISPLAY_LIMIT):n_open]
        result.update(event_log_status=match_status(matches, span_ids, n_open), event_log_span_context_ids=span_ids,
                      event_log_ids=[row.event_id for row in matches], event_log_count=len(matches),
                      event_log_has_fuzzy=any(row.fuzzy for row in matches),
                      event_log_has_open_end=bool(n_open), event_log_open_end_count=n_open,
                      event_log_open_end_ids=[row.event_id for row in reversed(recent)],
                      event_log_open_end_has_fuzzy=self._first_fuzzy_open <= obmt,
                      event_log_open_end_nearest_start_rev=recent[-1].obmt_start if recent else None)
        return result

    def failure_context(self, transit_ids):
        if self.rows is None:
            return f"ESA DR4 Event Log context unavailable ({self.reason})."
        times = {transit_revolutions(tid) for tid in transit_ids}
        known = sorted(times - {None})
        n_open = bisect_right(self._open_starts, known[-1]) if known else 0
        labels = [event_label(row) for row in self._bounded if matches_time(row, known)]
        span = [f"{event_label(row)} [{row.span_status}]" for row in self._span_context if matches_time(row, known)]
        context = []
        if labels:
            context.append(f"ESA DR4 Event Log context (not a mask): {'; '.join(labels)}.")
        if span:
            context.append(f"ESA DR4 Event Log possible span context (not a mask): {', '.join(span)}.")
        if n_open:
            nearest = self._open[n_open - 1]
            context.append(f"ESA DR4 Event Log possible open-ended rows (not a mask): {n_open}. "
                           f"Nearest: {event_label(nearest)} at OBMT {nearest.obmt_start:.9g} rev.")
        elif not labels and not span and known and None not in times:
            context.append("No ESA DR4 Event Log overlap at the failing OBMT times.")
        if None in times:
            context.append("ESA DR4 Event Log overlap is unknown for failing transits without OBMT.")
        return " ".join(context)


def matches_time(row, known):
    observed = (row.obmt_start, row.obmt_end)
    # Neither clock wins when they disagree. Do not fill a gap between disjoint intervals.
    for start, end in (observed, row.utc_window) if row.utc_window is not None else (observed,):
        i = bisect_left(known, start)
        if i < len(known) and known[i] <= end:
            return True
    return False


def match_status(bounded, span, n_open):
    return BOUNDED if bounded else SPAN_ONLY if span else OPEN_ONLY if n_open else NO_OVERLAP


def validate_annotations(row):
    """Reject contradictory stored context before Table 13 fills missing reasons."""
    keys = ("status", "obmt_rev", "ids", "count", "has_fuzzy", "span_context_ids", "has_open_end",
            "open_end_ids", "open_end_count", "open_end_has_fuzzy", "open_end_nearest_start_rev")
    status, obmt, ids, n, fuzzy, span, has_open, open_ids, n_open, open_fuzzy, nearest = (
        row[f"event_log_{key}"] for key in keys)
    error = ValueError(f"events/marked: missing or invalid Event Log fields for status {status!r}")

    def finite(value):
        return type(value) in (float, int) and math.isfinite(value)

    if status in (UNAVAILABLE, OBMT_UNAVAILABLE):
        if any(row[f"event_log_{key}"] is not None for key in keys[2:]) or (
                obmt is not None and (status == OBMT_UNAVAILABLE or not finite(obmt))):
            raise error
        return
    if (not finite(obmt) or any(type(value) is not bool for value in (fuzzy, has_open, open_fuzzy))
            or any(type(value) is not int or value < 0 for value in (n, n_open))
            or any(not isinstance(values, list) or any(type(i) is not int for i in values)
                   for values in (ids, span, open_ids))):
        raise error
    if (status != match_status(n, span, n_open) or len(ids) != n or len(open_ids) != min(n_open, OPEN_END_DISPLAY_LIMIT)
            or ids != sorted(ids) or span != sorted(span) or len(set(ids + span + open_ids)) != n + len(span) + len(open_ids)
            or (not n and fuzzy) or has_open != bool(n_open) or (not n_open and open_fuzzy)
            or (n_open and (not finite(nearest) or nearest > obmt)) or (not n_open and nearest is not None)):
        raise error


def event_label(row):
    qualifiers = (["fuzzy"] if row.fuzzy else []) + (["open end, possible overlap"] if row.obmt_end is None else [])
    suffix = f" [{', '.join(qualifiers)}]" if qualifiers else ""
    return f"{row.event_id} ({row.scope}) {' '.join(row.event.split())}{suffix}"


def transit_revolutions(transit_id):
    from .artefact_tests import transit_obmt

    if type(transit_id) is not int or not 0 < transit_id < 2**63:
        return None
    return transit_obmt(transit_id, "rev")


def load(data):
    """Reopen the rebuild's receipt and recheck the archived bytes before using rows."""
    root = data / "esa"
    try:
        log_path = root / "log.parquet"
        if not log_path.is_file():
            raise ValueError("Missing Event Log acquisition receipt in esa/log.parquet")
        receipts = pq.read_table(log_path, filters=[("product", "=", PRODUCT)]).to_pylist()
        if len(receipts) != 1:
            raise ValueError("Expected one Event Log acquisition receipt in esa/log.parquet")
        [receipt] = receipts
        if receipt["endpoint"] != "bucket" or receipt["url"] != URI or receipt["source_id"] is not None:
            raise ValueError("Event Log acquisition receipt is not for the pinned bucket copy")
        if receipt["status"] == "FAILED":
            return EventLog(reason=receipt["reason"] or "Event Log acquisition failed")
        if (receipt["status"] != "RETURNED" or receipt["sha256"] != SHA256
                or receipt["bytes"] != ZIP_BYTES or receipt["rows"] != ROW_COUNT):
            raise ValueError("Event Log acquisition receipt does not match the archive pin")
        path = root / ESA_EVENT_LOG
        if not path.is_file() or path.is_symlink():
            raise ValueError(f"Missing or nonregular Event Log ZIP: esa/{ESA_EVENT_LOG}")
        with path.open("rb") as stream:
            return verify_archive(stream.read(ZIP_BYTES + 1))
    except (*ERRORS, KeyError) as exc:
        return EventLog(reason=str(exc))
