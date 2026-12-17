"""Private in-memory comparison of frozen control inputs, with no execution authority.

The caller supplies independently admitted roster, raw target counts, original
bytes and prior SHA-256 pins. Nothing here proves placement or permits use.
"""
from collections import Counter
import hashlib
import json
import math
import struct

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import controls as c, tiers


def _require(ok, reason):
    if not ok:
        raise ValueError(reason)


def inspect_targets(quota_counts):
    """Retain even an empty historical target (PREREGISTRATION.md:1342-1345)."""
    _require(isinstance(quota_counts, dict) and set(quota_counts) == {"historical", "colour64"},
             "both raw target histograms required")
    result = {}
    for policy, hist in quota_counts.items():
        _require(isinstance(hist, dict), "missing target")
        for key, n in hist.items():
            _require(type(key) is tuple and len(key) == 2 and type(key[0]) is int and key[0] >= 2
                     and key[1] in (*c.RECURRENCES, c.UNAVAILABLE_RECURRENCE)
                     and type(n) is int and n > 0, "invalid target")
        # controls.py:94-98 and scan_matched_windows. Round the two parts separately.
        result[policy] = dict(raw=dict(hist), requested=c.negative_pool_quotas(hist, c.SIZE),
                              unavailable=sum(v for (_, r), v in hist.items()
                                              if r == c.UNAVAILABLE_RECURRENCE))
    return result


def common_distribution(quota_counts):
    """Narrow question only: can we check one identical, complete design for both?"""
    targets = inspect_targets(quota_counts)
    old, new = targets["historical"], targets["colour64"]
    _require(old["raw"] and new["raw"], "empty target cannot support a joint control check")
    _require(old["raw"] == new["raw"], "different raw targets, no joint check")
    _require(not old["unavailable"], "unavailable recurrence prevents completeness")
    return old["raw"]


def _unique(items):
    result = {}
    for key, value in items:
        _require(key not in result, "duplicate manifest key")
        result[key] = value
    return result


def _rows(blob, schema, size):
    reader = pq.ParquetFile(pa.BufferReader(blob))
    _require(reader.schema_arrow.equals(schema, check_metadata=True)
             and reader.metadata.num_rows == size, "schema or size mismatch")
    return reader.read().to_pylist()


def _same(actual, expected):
    return type(actual) is type(expected) and actual == expected


def _fields(row, expected):
    _require(type(row) is dict and all(k in row and _same(row[k], v) for k, v in expected.items()),
             "inconsistent draw or manifest fields")


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _check_draw(candidate_ids, matching, blobs):
    """Cross-check the output of controls.run_draw_only without calling any draw function."""
    m = json.loads(blobs["manifest"], object_pairs_hook=_unique)
    n = len(c.KINDS) * c.SIZE
    _fields(m, dict(complete=True, seed=c.SEED, size=c.SIZE, rows=n, file=c.DRAWN_NAME,
                    sha256=_sha(blobs["draw"])))
    ids = set(candidate_ids)
    _require(ids and len(ids) == len(candidate_ids) and all(tiers._is_int64_id(i) for i in ids),
             "invalid roster")
    _require(len(matching) == len(ids) and all(tiers._is_int64_id(row["source_id"])
             and type(row["phot_g_mean_mag"]) is float and math.isfinite(row["phot_g_mean_mag"])
             for row in matching) and {row["source_id"] for row in matching} == ids,
             "complete matching coverage required")
    _fields(m["inputs"], c.input_digests(ids, matching))
    rows = _rows(blobs["draw"], c.DRAWN_SCHEMA, n)
    drawn = [row["source_id"] for row in rows]
    _require(all(tiers._is_int64_id(i) for i in drawn) and len(set(drawn)) == n
             and ids.isdisjoint(drawn), "draw identity or exclusion mismatch")
    _fields(m, dict(ids_int64le_sha256=_sha(b"".join(struct.pack("<q", i) for i in drawn))))
    _require(set(m["kinds"]) == set(c.KINDS), "wrong groups")
    by_kind = {}
    for j, kind in enumerate(c.KINDS):
        part = rows[j * c.SIZE:(j + 1) * c.SIZE]
        request = c.quotas(Counter(c.stratum(r, kind) for r in matching), c.SIZE)
        report = m["kinds"][kind]
        _fields(report, dict(drawn=c.SIZE, pool_failures=0))
        index = 0
        for (key, slots), stratum in zip(sorted(request.items()), report["strata"], strict=True):
            cell = key[1] if kind == "negative" else None
            _fields(stratum, dict(magnitude_bin=key[0], healpix6=cell, requested=slots, drawn=slots))
            pool = stratum["eligible_pool"]
            _require(type(pool) is int and pool >= slots, "incomplete pool")
            for _ in range(slots):
                _fields(part[index], dict(kind=kind, draw_index=index + 1,
                                          magnitude_bin=key[0], healpix6=cell))
                index += 1
        by_kind[kind] = part
    return by_kind


def check_fixed_inputs(*, quota_counts, candidate_ids, matching, blobs, expected_sha256):
    """Return requested slots only. No window, recovery, classification or selection output."""
    raw = common_distribution(quota_counts)
    _require(sum(raw.values()) <= len(candidate_ids), "target exceeds roster")
    _require(set(blobs) == set(expected_sha256) == {"manifest", "draw", *c.KINDS},
             "missing independent pins")
    for key, blob in blobs.items():
        _require(type(blob) is bytes and _sha(blob) == expected_sha256[key], "pin mismatch")
    drawn = _check_draw(candidate_ids, matching, blobs)
    placed = Counter()
    for kind in c.KINDS:
        samples = _rows(blobs[kind], c.SAMPLE_SCHEMA, c.SIZE)
        for row, frozen in zip(samples, drawn[kind], strict=True):
            _fields(row, {k: v for k, v in frozen.items() if k != "kind"})
            key = (row["magnitude_bin"],) + ((row["healpix6"],) if kind == "negative" else ())
            _require(c.stratum(row, kind) == key, "wrong sample stratum")
            n, recurrence = row["target_distinct_scans"], row["target_recurrence"]
            days, marked = row["drawn_window_days"], row["original_marked"]
            if kind == "positive":
                _require(c.valid_ephemeris(row) and (n, recurrence, days, marked) == (None,) * 4,
                         "invalid positive sample")
            else:
                _require(type(n) is int and n >= 2 and recurrence in c.RECURRENCES
                         and type(marked) is int and marked >= n and days is not None
                         and math.isfinite(days) and days > 0, "missing or invalid target metadata")
                placed[n, recurrence] += 1
    requested = c.negative_pool_quotas(raw, c.SIZE)
    _require(dict(placed) == requested, "sample targets differ from requested slots")
    return requested
