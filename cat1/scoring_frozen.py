"""Replay the earlier control identities from the fixed inputs, never replace an ID."""
from collections import Counter
import json
import math

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import controls as c, scoring_targets as fixed, tiers
from .scoring_pair import _check, _digest


# technical: ctl_objekte50_1212.txt:6-7,43,47. Exact "controls_drawn.json", "controls_drawn.parquet",
# "control_negative_pool.parquet" and "control_positive_pool.parquet" generations, lengths and MD5s.
_PREFIX = "v1_release/controls/ctl400_draw_20261210/draw"
_FILES = {
    "manifest": ("controls_drawn.json", "1796932928219761", 732362, "qtpV+hnaPm/Sm2WPQy8aiw=="),
    "draw": ("controls_drawn.parquet", "1796932928182185", 6148, "HOGJdbhpQDvMJ4KubDsgJQ=="),
    "negative": ("negative/esa/control_negative_pool.parquet", "1796932928758540", 4559470,
                 "e+e0TYcbQc5TLiD4iEQ1zw=="),
    "positive": ("positive/esa/control_positive_pool.parquet", "1796932928196902", 247837,
                 "EjrNgqPnmIsIlz9BpOpC4g=="),
}


def read_fixed():
    from tools.backup_upload import BUCKET, gcloud
    from .fetch_esa_full import CloudStore, ObjectPin, verify_object

    # Rule 28. dc1cd631:requirements-cloud.txt line 1 "numpy==2.5.5".
    # startup.sh:279-283 installs that exact requirement. The stored ordered
    # identities must additionally reproduce, including exclusions and all pool counts.
    _check(np.__version__ == "2.5.5", "unexpected replay version")
    bucket = CloudStore(executable=gcloud())
    pins = {k: ObjectPin(f"{BUCKET}/{_PREFIX}/{name}", generation, size, "identity", md5=md5)
            for k, (name, generation, size, md5) in _FILES.items()}
    blobs = {k: verify_object(pin, bucket.observe(pin.uri), read=bucket.stream) for k, pin in pins.items()}
    # research/owner_go_20261210_ctl400.json, "draw_objects". The old data identity
    # grants no new service request or authority to classify stars.
    _check(fixed._sha(blobs["manifest"]) == "b1f2b0b867a96e227f0cbe987ab960401f16f67ae8fa0a85f9d9ae74778e0ab2"
           and fixed._sha(blobs["draw"]) == "fcefd0af48f32e2a6d91f37156db404eaacef40346027107a04e35dea4c262b1",
           "unexpected roster or manifest")
    return blobs


def _pool(blob, kind, requested):
    reader = pq.ParquetFile(pa.BufferReader(blob))
    schema = c.esa.SCHEMAS[f"control_{kind}_pool"]
    _check(reader.schema_arrow.equals(schema) and reader.metadata.num_rows <= c.POOL_LIMIT * len(requested),
           "pool schema or row count differs")
    pools = {key: [] for key in requested}
    seen = set()
    for r in reader.read().to_pylist():
        _check(tiers._is_int64_id(r["source_id"]) and type(r["phot_g_mean_mag"]) is float
               and math.isfinite(r["phot_g_mean_mag"]), "invalid pool identity or G")
        _check(r["source_id"] > 0 and r["source_id"] not in seen, "duplicate or invalid control identity")
        seen.add(r["source_id"])
        key = c.stratum(r, kind)
        _check(key in pools and len(pools[key]) < c.POOL_LIMIT, "unexpected pool stratum")
        pools[key].append(r)
    reader.close()
    return pools


def verify_draw(blobs, ids, matching):
    """Match both frozen cohorts and retain the original state after the negative draw."""
    _check(set(blobs) == set(_FILES), "incomplete fixed control inputs")
    fixed_rows = fixed._check_draw(ids, matching, blobs)
    manifest = json.loads(blobs["manifest"], object_pairs_hook=fixed._unique)
    _check(manifest["inputs"]["source"] == "runlist_gaiasource", "unsupported source")
    prepared, receipts = {}, {}
    bit_generators = {}
    for kind in c.KINDS:
        requested = c.quotas(Counter(c.stratum(r, kind) for r in matching), c.SIZE)
        pools = _pool(blobs[kind], kind, requested)
        rng = np.random.default_rng(c.SEED)
        # Verification only. Use no other random operation before window placement.
        rows, strata = c.draw(kind, pools, requested, ids, rng)
        _check(_digest(strata) == _digest(manifest["kinds"][kind]["strata"]), "changed pool or exclusions")
        for r, frozen in zip(rows, fixed_rows[kind], strict=True):
            fixed._fields(dict(r, kind=kind), frozen)
        prepared[kind] = rows, strata, 0, rng
        receipts[kind] = _digest([rows, strata, rng.bit_generator.state])
        bit_generators[kind] = type(rng.bit_generator).__name__
    return prepared, dict(draw_sha256={k: fixed._sha(blob) for k, blob in blobs.items()},
                          ordered_ids_sha256=manifest["ids_int64le_sha256"], state=receipts,
                          numpy_version=np.__version__, bit_generators=bit_generators, seed=c.SEED)
