"""Capture fresh detector marks without re-scoring or using roster membership."""

from collections.abc import Mapping
import math

import numpy as np
import pyarrow as pa

from . import config, events


V1, V21 = "v1", "v2.1"
CAPTURED, MARKED, UNMARKED = "CAPTURED", "MARKED", "UNMARKED"
FRESH_MARK_BASIS = "FRESH_DETECTOR_MARKS"
UNTOUCHED, INJECTED, INVERTED = "untouched", "injected", "inverted"
ARMS = (UNTOUCHED, INJECTED, INVERTED)
KEY_FIELDS = ("treatment_arm", "region", "detector", "source_id", "ordinal")
TIME_UNITS = {"unit": f"days, {config.TIME_SCALE}"}
MARK_SCHEMA = pa.schema([
    ("treatment_arm", pa.string()), ("region", pa.string()), ("detector", pa.string()), ("source_id", pa.int64()),
    ("ordinal", pa.int64()), ("sign", pa.string()),
    *(pa.field(name, pa.float64(), metadata=TIME_UNITS) for name in ("t_start", "t_end", "t_peak")),
    ("n_detector_marked", pa.int64()), ("marked_transit_ids", pa.list_(pa.int64())),
    pa.field("marked_times", pa.list_(pa.float64()), metadata=TIME_UNITS),
    ("mark_status", pa.string()), ("mark_basis", pa.string()), ("mark_reason", pa.string()),
])


def _integer(value, minimum=0):
    if isinstance(value, (int, np.integer)) and not isinstance(value, (bool, np.bool_)):
        value = int(value)
        if minimum <= value < 2**63:
            return value
    return None


def _number(value):
    if isinstance(value, (int, float, np.integer, np.floating)) and not isinstance(value, (bool, np.bool_)):
        try:
            number = float(value)
        except OverflowError:
            return None
        if math.isfinite(number) and number == value:
            return number
    return None


def _array(value):
    return (value if isinstance(value, (list, tuple)) or isinstance(value, np.ndarray) and value.ndim == 1
            else None)


def _flag(value):
    if not isinstance(value, (bool, np.bool_)):
        raise ValueError("Missing or invalid final detector admission flag")
    return bool(value)


def _unmarked(row, reason):
    return dict(row, mark_status=UNMARKED, mark_basis="NONE", mark_reason=reason,
                marked_transit_ids=[], marked_times=[])


def _scored_window_matches(payload, scored_curve, ids, times, start, end, peak):
    """Check native v2.1 indices against its actual scoring arrays, never reconstruct IDs."""
    if not isinstance(scored_curve, Mapping):
        return False
    scored_ids, scored_times = (_array(scored_curve.get(name)) for name in ("tid", "t"))
    indices = _array(payload.get("marked_indices"))
    i, j = (_integer(payload.get(name)) for name in ("i", "j"))
    if (scored_ids is None or scored_times is None or len(scored_ids) != len(scored_times)
            or i is None or j is None or not i <= j < len(scored_times)
            or indices is None or len(indices) != len(ids)):
        return False
    window_times = [_number(scored_times[k]) for k in range(i, j + 1)]
    if (None in window_times or window_times != sorted(window_times)
            or not window_times[0] <= start <= end <= window_times[-1] or peak not in window_times):
        return False
    prev = i - 1
    for index, tid, time in zip(indices, ids, times, strict=True):
        k = _integer(index)
        if k is None or not prev < k <= j or _integer(scored_ids[k], 1) != tid or window_times[k - i] != time:
            return False
        prev = k
    return True


def capture_event(region, detector, source_id, ordinal, payload, *, treatment_arm=UNTOUCHED, scored_curve=None):
    """Snapshot one admitted native payload without mutation. CAPTURED is not a usable mark."""
    sid, ordinal = _integer(source_id, 1), _integer(ordinal)
    if (treatment_arm not in ARMS
            or not isinstance(region, str) or not region.strip() or detector not in (V1, V21)
            or sid is None or ordinal is None or (detector == V21 and ordinal != 0)):
        raise ValueError("Invalid fresh event key")
    native = payload if isinstance(payload, Mapping) else {}
    sign = native.get("sign")
    sign = sign if isinstance(sign, str) and sign in ("dip", "brightening") else None
    start, end, peak = (_number(native.get(name)) for name in ("t_start", "t_end", "t_peak"))
    count = _integer(native.get("n_marked_transits"))
    row = dict(treatment_arm=treatment_arm, region=region, detector=detector, source_id=sid, ordinal=ordinal, sign=sign,
               t_start=start, t_end=end, t_peak=peak, n_detector_marked=count)
    ids, times = (_array(native.get(name)) for name in ("marked_transit_ids", "marked_times"))
    if not native or ids is None or times is None or not len(ids) or not len(times):
        return _unmarked(row, "MISSING_NATIVE_MARKS")
    if sign is None:
        return _unmarked(row, "INVALID_SIGN")
    distinct_field = "n_distinct_transit_ids" if detector == V1 else "n_distinct_marked_tids"
    if _integer(native.get(distinct_field)) != count:
        return _unmarked(row, "MARK_COUNT_MISMATCH")
    ids, times, reason = _ordered_marks(ids, times, count)
    if reason:
        return _unmarked(row, reason)
    if (start != times[0] or end != times[-1] or peak is None or (detector == V1 and peak not in times)):
        return _unmarked(row, "INVALID_NATIVE_BOUNDS_OR_PEAK")
    if detector == V21 and not _scored_window_matches(native, scored_curve, ids, times, start, end, peak):
        return _unmarked(row, "V21_SCORING_WINDOW_MISMATCH")
    return dict(row, mark_status=CAPTURED, mark_basis=None, mark_reason=None,
                marked_transit_ids=ids, marked_times=times)


def _ordered_marks(ids, times, count):
    ids, times, count = _array(ids), _array(times), _integer(count, 1)
    if ids is None or times is None or count != len(ids) or count != len(times):
        return [], [], "MARK_COUNT_MISMATCH"
    ids = [_integer(tid, 1) for tid in ids]
    if None in ids or len(set(ids)) != count:
        return [], [], "INVALID_MARK_IDS"
    times = [_number(time) for time in times]
    if None in times or times != sorted(times):
        return [], [], "INVALID_MARK_TIMES"
    return ids, times, None


def _curve_index(curve, sid):
    if not isinstance(curve, Mapping) or _integer(curve.get("source_id"), 1) != sid:
        return None
    columns = [_array(curve.get(name)) for name in (
        "transit_id", "g_transit_time", "g_transit_flux", "g_transit_flux_error")]
    if any(col is None for col in columns) or len({len(col) for col in columns}) != 1:
        return None
    index = {}
    for tid, time, flux, error in zip(*columns, strict=True):
        tid = _integer(tid, 1)
        if tid is None or tid in index:
            return None
        index[tid] = (time, flux, error)
    return index


def _check_membership(row, index):
    for tid, time in zip(row["marked_transit_ids"], row["marked_times"], strict=True):
        g = index.get(tid)
        if g is None:
            return "MARK_ID_ABSENT_FROM_CURVE"
        epoch, flux, error = map(_number, g)
        if not events.valid_g(epoch, flux, error):
            return "INVALID_MARK_G"
        if time != epoch:
            return "MARK_TIME_MISMATCH"
    return None


def _same_summary(mark, record):
    """Bind the native sidecar to the final detector row without taking marks from it."""
    digits = 5 if mark["detector"] == V21 else None
    bounds = (mark["t_start"], mark["t_end"])
    if digits is not None:
        bounds = tuple(round(time, digits) for time in bounds)
    return (isinstance(record.get("sign"), str) and mark["sign"] == record["sign"]
            and mark["n_detector_marked"] == _integer(record.get("n_marked_transits"))
            and mark["t_peak"] == _number(record.get("t_peak"))
            and bounds == tuple(_number(record.get(name)) for name in ("t_start", "t_end")))


def materialize_marks(region, *, v1_records, v21_records, v1_native, v21_native, epoch_curves,
                      treatment_arm=UNTOUCHED):
    """Return marks by full key for a single completed treatment arm."""
    if treatment_arm not in ARMS or not isinstance(region, str) or not region.strip():
        raise ValueError("Invalid fresh arm or region key")
    if not all(isinstance(value, Mapping) for value in (v1_native, v21_native, epoch_curves)):
        raise ValueError("Expected source-keyed native sidecars and epoch curves")
    if any(_integer(sid, 1) is None for mapping in (v1_native, v21_native, epoch_curves) for sid in mapping):
        raise ValueError("Invalid source key in native sidecar or epoch curves")
    result = {}
    for detector, records in ((V1, v1_records), (V21, v21_records)):
        seen = set()
        if _array(records) is None:
            raise ValueError("Missing final detector records")
        for record in records:
            if not isinstance(record, Mapping):
                raise ValueError("Invalid final detector record")
            sid = _integer(record.get("source_id"), 1)
            if sid is None or sid in seen or record.get("tile_id") != region:
                raise ValueError("Invalid, duplicate or wrong-region final detector record")
            seen.add(sid)
            if detector == V1:
                if _flag(record.get("spurious_signal_flagged")):
                    continue
                all_events = _array(record.get("all_events"))
                count = _integer(record.get("n_events"), 1)
                if all_events is None or count != len(all_events):
                    raise ValueError("Missing or inconsistent final v1 event ordinals")
                admitted = []
                for ordinal, event in enumerate(all_events):
                    if not isinstance(event, Mapping) or _integer(event.get("event_rank")) != ordinal:
                        raise ValueError("Missing or inconsistent final v1 event ordinal")
                    if not _flag(event.get("scan_epoch_cluster_flag")):
                        admitted.append((ordinal, event))
                native = _array(v1_native.get(sid))
                scored = None
            else:
                if not _flag(record.get("accepted")):
                    continue
                admitted = [(0, record)]
                sidecar = v21_native.get(sid)
                native = [sidecar.get("event")] if isinstance(sidecar, Mapping) else None
                scored = sidecar if native is not None else None
            if not admitted:
                continue
            curve = epoch_curves.get(sid)
            index = _curve_index(curve, sid)
            for ordinal, event in admitted:
                payload = native[ordinal] if native is not None and ordinal < len(native) else None
                row = capture_event(region, detector, sid, ordinal, payload,
                                    treatment_arm=treatment_arm, scored_curve=scored)
                if row["mark_status"] == CAPTURED:
                    reason = None
                    if detector == V1 and len(native) != count:
                        reason = "V1_NATIVE_ORDINAL_COUNT_MISMATCH"
                    elif not _same_summary(row, event):
                        reason = "NATIVE_EVENT_SUMMARY_MISMATCH"
                    elif index is None:
                        reason = "MISSING_EPOCH_CURVE" if curve is None else "INVALID_EPOCH_CURVE"
                    else:
                        reason = _check_membership(row, index)
                    row = _unmarked(row, reason) if reason else dict(row, mark_status=MARKED, mark_basis=FRESH_MARK_BASIS)
                result[tuple(row[field] for field in KEY_FIELDS)] = row
    return result


def measure_event(mark, phot, *, origin, ast=None, af=None, source=None, measured_angles=True, gaps=None):
    """Hand one materialized mark to production measurement, with no candidate fallback inputs."""
    key = tuple(mark[field] for field in KEY_FIELDS)
    sid = mark["source_id"]
    if mark["mark_status"] not in (MARKED, UNMARKED):
        raise ValueError("Expected a materialized fresh mark")
    if not isinstance(phot, Mapping) or any(
        not isinstance(row, Mapping) or _integer(tid, 1) is None
        or _integer(row.get("transit_id"), 1) != tid or _integer(row.get("source_id"), 1) != sid
        for tid, row in phot.items()
    ):
        mark = _unmarked(mark, "INVALID_MEASUREMENT_CURVE")
        phot = {}
    exact = None
    if mark["mark_status"] == MARKED:
        ids, times, reason = _ordered_marks(mark.get("marked_transit_ids"), mark.get("marked_times"),
                                            mark.get("n_detector_marked"))
        if not reason:
            start, end, peak = (_number(mark.get(name)) for name in ("t_start", "t_end", "t_peak"))
            if mark.get("sign") not in ("dip", "brightening"):
                reason = "INVALID_SIGN"
            elif start != times[0] or end != times[-1] or peak is None or (mark["detector"] == V1 and peak not in times):
                reason = "INVALID_NATIVE_BOUNDS_OR_PEAK"
            else:
                index = {tid: (r.get("g_obs_time"), r.get("g_flux"), r.get("g_flux_error")) for tid, r in phot.items()}
                mark = dict(mark, marked_transit_ids=ids, marked_times=times)
                reason = _check_membership(mark, index)
        if reason:
            mark = _unmarked(mark, reason)
        else:
            exact = dict(mark, event_id=key)
    # Keep candidate bounds, counts and lists absent. Even a failed exact handoff cannot use window rules.
    candidate = dict(source_id=sid, event_id=key, event_sign=mark["sign"], t_start=None, t_end=None,
                     listed_transit_ids=None, original_marked=None, window_reason=mark["mark_reason"])
    light, marked, summary = events.source_events(candidate, None, phot, ast or {}, af or {}, source, origin,
                                                  replayed=exact, measured_angles=measured_angles, gaps=gaps)
    if exact is not None:
        by_id = {row["transit_id"]: row for row in marked}
        if set(by_id) != set(mark["marked_transit_ids"]):
            raise RuntimeError("Production exact membership differs from materialized fresh marks")
        marked = [by_id[tid] for tid in mark["marked_transit_ids"]]
        for row in [summary, *marked]:
            row["mark_basis"] = FRESH_MARK_BASIS
    return mark, light, marked, summary
