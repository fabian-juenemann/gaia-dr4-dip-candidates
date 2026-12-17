"""Pure preparation and publication contract for a bounded calibration screening pool.

The caller supplies generation-pinned reads and a create-only sink. No cloud
client, public client, candidate measurements or implicit source discovery.
"""

if __name__ == "__main__":
    from tools.build_calibration_inputs import main

    raise SystemExit(main())

import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
import hashlib
import heapq
import io
from itertools import groupby, repeat
import json
import math
import os
from pathlib import Path
import re
import shutil
import stat
import struct
import tempfile
import threading
import time

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from cat1 import artefact_tests as rules, campaign57k_evidence, controls, events
from cat1 import config, fetch_esa, fetch_esa_full as esa, novelty_dr4
from cat1.archival import schema as archive_schema
from cat1.calibration import K1_PROPOSED_CHOICES, cases, evaluate, extinction as ka_extinction, inputs, literature_truth, metrics, plan
from cat1.calibration.scope import CALIBRATION_G_EDGES, g_bin, in_design_range, require_g_edges, stamp_g_edges
from cat1.novelty_store import recorded_utc
from cloud.shards import attempt_prefix, json_bytes


ROOT = "v1_release/calibration/inputs"
RUN_ID = re.compile(r"[a-z0-9][a-z0-9_.-]{0,62}")
REQUESTS = "v1_release/inputs/calibration_requests/"
# technical: upper bound on JSON calibration request/receipt size (32 MiB, shared with cloud/calibration_inputs_job.py);
# exceeding it aborts with ValueError and never alters any science result.
REQUEST_LIMIT = 32 * 1024**2
CAMPAIGN = inputs.CAMPAIGN_OBJECT
GAP_ROOT = "v1_release/esa_full_staging/GaiaGap"
REPORT = "build_report.json"
META_REPORT = "meta_build_report.json"
META_HANDOFF_STATUS = "META_HANDOFF"
CODE_SHA = re.compile(r"[a-f0-9]{40}|[a-f0-9]{64}")
# technical: bounded GCS I/O concurrency for shard projection and merge (FP13);
# 4 threads overlap GCS download/upload latency without raising peak memory or
# changing deterministic row, table, or manifest bytes (results commit in sorted route order).
GCS_IO_WORKERS = 4
# technical: 8 concurrent piece creates per shard; a8fw measured the per-create wall time at 1 and 8 workers
# (research/a8fw_report.md); it changes only write concurrency, every piece is still checked by size and MD5.
UPLOAD_WORKERS = 8
COHORT_ROSTER = "cohort_roster.json"
POST_KA_POOL_RECEIPT = "pool_receipt_post_ka.json"
# Seed-roster and campaign exclusion check counts (fixed seed CANDIDATE_COUNT + 56,380 campaign distinct IDs).
EXPECTED = (novelty_dr4.KE_CANDIDATE_COUNT, 56_380)
POOL_LIMIT = 25_000  # Single-worker operational memory bound, not a cohort quota.
# Owner decision D1 = (a), 2026-12-08 (research/owner_answer_20261208_page_a.txt,
# full SHA-256 4b9d3864cd0a46c07300012dd30ce3282895e9488e8ecfd4d03343df05d3975e,
# recorded 2026-12-08T01:17:05Z): raising POOL_LIMIT to 27,500 or splitting across
# machines requires a memory measurement; above 27,500 fails closed without raising the ceiling.
D1_POOL_CEILING = 27_500
POOL_CEILING_EXCEEDED = "EXCEEDS_D1_POOL_CEILING"
# Every POOL_LIMIT use site is listed and classified in tests/test_tiera3.py (class guard).
ADMISSION_UNMEASURED = "ADMISSION_UNMEASURED"
ADMISSION_DEFERRED_TO_KA_STAGING = "ADMISSION_DEFERRED_TO_KA_STAGING"
SUPPLY_COMPLETE = "SUPPLY_COMPLETE"
PARTIAL_NOT_CALIBRATED = "PARTIAL_NOT_CALIBRATED"
# PROPOSED pool screening, not calibration cohort sizes or test thresholds.
POOL_SEED = 20_261_207
POOL_SCOPE = "all-indexed-dr4-sky"
# Owner decision Q1, 2026-12-07, chosen after seeing candidate data. See docs/CALIBRATION_PLAN.md.
POOL_G_EDGES = CALIBRATION_G_EDGES
# Owner decision K-a 3 = (a), 2026-12-08 (research/owner_answer_20261208_a8_d11_ka3.txt, chosen
# after seeing DR4 data, before any calibration result; D11-W = (b) same-day waiver): pool caps
# derive from cohort demand in derive_pool_caps(); old 20/10/70 split and admission minimums are dropped.
POOL_ROLES = cases.STRATA
NON_LITERATURE_ROLES = ("high_sig24", "ordinary")
CODE_SHA_RE = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
POOL_ESA_PRODUCTS = {"gaia_source": "GaiaSource", "vari_eclipsing_binary": "VariEclipsingBinary",
                     "spurious_signal": "SpuriousSignal"}
POOL_RECEIPTS = (*POOL_ESA_PRODUCTS, "literature")
POOL_MANIFEST_LIMIT = 1024**2
UNSCREENED = object()
# PC1 = (a), job t2cal1: the producer carries the per-star Eq. 75 columns (inputs.SOURCE_OFFSET, the
# cat1.source_astrometry column set) from the same verified GaiaSource files, so cat1.calibration.inputs.load
# passes them to events.light_row like the candidate path; an original without them gives no offset (fail closed).
OPTIONAL = {
    "sources.parquet": ("phot_proc_flag", inputs.K1_PHASE,
                        *(name for name in inputs.SOURCE_OFFSET if name not in inputs.SOURCE)),
    "eb.parquet": (*novelty_dr4.ESA_DEPTH_FIELDS, *novelty_dr4.ESA_DEPTH_ERROR_FIELDS),
    "spurious.parquet": (*rules.SPURIOUS_VALUES[1:],
                         *(name for name in inputs.K1_PUBLISHED[1:] if name not in rules.SPURIOUS_VALUES)),
}
COLUMNS = {"sources.parquet": inputs.SOURCE, "phot.parquet": inputs.PHOT, "eb.parquet": inputs.EPHEMERIS,
           "spurious.parquet": inputs.SPURIOUS, inputs.K1_FLAGS: (*inputs.KEY, inputs.K1_CCD_MASK)}
ROLE_PREFIX = {
    "candidates": ("v1_release/runs/", "v1_release/inputs/"),
    "pool": ("v1_release/inputs/",),
    "literature": ("v1_release/inputs/", "v1_release/snapshots/"),
    "ztf_truth": ("v1_release/inputs/", "v1_release/snapshots/", "v1_release/archival/ztf/"),
    "k024": ("v1_release/inputs/", "v1_release/esa_full/"),
    "k1_gfov_errors": inputs.K1_ERRORS_PREFIXES,
    "af": ("v1_release/inputs/", "v1_release/esa_full/"),
    "ast": ("v1_release/inputs/", "v1_release/esa_full/"),
    "extinction": ("v1_release/inputs/", "v1_release/snapshots/"),
}


class Missing(ValueError):
    """No permitted source was declared or the pinned object is absent."""


class PoolCeilingExceeded(ValueError):
    """Derived pool cap total exceeds owner D1 technical ceiling (fails closed)."""
    status = POOL_CEILING_EXCEEDED

    def __init__(self, total, ceiling=D1_POOL_CEILING, *, derived=None):
        self.total = total
        self.ceiling = ceiling
        self.derived = derived
        # Name the strata and bins whose cap was raised above base demand (measured admission), so the
        # operator sees which staged prefix pushed the release build over D1.
        self.raised = [
            f"{row['stratum']} bin {row['g_bin']} cap {row['cap']} > demand {row['demand']}"
            for row in (derived or {}).get("table", ()) if row["cap"] > row["demand"]
        ]
        super().__init__(
            f"{self.status}: derived pool total {total} exceeds owner D1 technical ceiling "
            f"{ceiling} (POOL_LIMIT={POOL_LIMIT}); raising the ceiling requires a new owner decision under D1; "
            f"raised strata: {'; '.join(self.raised) or 'none (base demand alone)'}"
        )


@dataclass(frozen=True)
class InputRef:
    """Reviewed request or manifest fields, materialized as an ObjectPin before cloud reads."""
    object: str
    generation: str
    bytes: int
    sha256: str

    def __post_init__(self):
        inputs.object_url(self.object, self.generation)
        if type(self.bytes) is not int or self.bytes <= 0 or not isinstance(self.sha256, str) or not (
                plan.SHA256.fullmatch(self.sha256)):
            raise ValueError(f"Invalid byte count or SHA-256 for {self.object}")

    @classmethod
    def from_record(cls, record, label):
        if not isinstance(record, dict) or set(record) != {"object", "generation", "bytes", "sha256"}:
            raise ValueError(f"Invalid {label} pin: expected object, generation, bytes and SHA-256")
        try:
            return cls(**record)
        except ValueError as exc:
            raise ValueError(f"Invalid {label} pin: {exc}") from exc

    @property
    def url(self):
        return inputs.object_url(self.object, self.generation)

    def verify(self, path):
        if path.stat().st_size != self.bytes or inputs.digest(path) != self.sha256:
            raise ValueError(f"Pinned size or SHA-256 mismatch for {self.object}")

    def parent(self, md5=None, **extra):
        return dict(object=self.object, generation=self.generation,
                    checksum=f"md5:{md5}" if md5 else f"sha256:{self.sha256}", **extra)


@dataclass(frozen=True)
class DigestRef:
    """Object reference pinned by object, generation and SHA-256 (e.g. build_report context.request)."""
    object: str
    generation: str
    sha256: str

    def __post_init__(self):
        inputs.object_url(self.object, self.generation)
        if not isinstance(self.sha256, str) or not plan.SHA256.fullmatch(self.sha256):
            raise ValueError(f"Invalid SHA-256 for {self.object}")

    @classmethod
    def from_parent(cls, record, label):
        if (not isinstance(record, dict) or set(record) != {"object", "generation", "checksum"}
                or not isinstance(record["checksum"], str) or not record["checksum"].startswith("sha256:")):
            raise ValueError(f"Invalid {label} reference: expected object, generation and sha256 checksum")
        try:
            return cls(record["object"], record["generation"], record["checksum"].removeprefix("sha256:"))
        except ValueError as exc:
            raise ValueError(f"Invalid {label} reference: {exc}") from exc

    @property
    def url(self):
        return inputs.object_url(self.object, self.generation)

    def verify(self, path):
        if path.stat().st_size > REQUEST_LIMIT or inputs.digest(path) != self.sha256:
            raise ValueError(f"Pinned size limit or SHA-256 mismatch for {self.object}")

    def parent(self):
        return dict(object=self.object, generation=self.generation, checksum=f"sha256:{self.sha256}")


# Keep the offline builder API used by other jobs. This is not a complete GCS pin.
Pin = InputRef

def request(raw, frozen):
    value = plan.json_object(raw)
    fields = {"version", "owner_approval", "plan_sha256", "objects", "assets", "archives",
              "dza_max_bytes", "dza_max_requests"}
    if (set(value) - {"dza_approval_sha256", "bootstrap"} != fields or type(value["version"]) is not int or value["version"] != 1
            or value["plan_sha256"] != frozen.sha256):
        raise ValueError("Request must use version 1 and pin the exact frozen plan")
    bootstrap = value.get("bootstrap", False)
    if type(bootstrap) is not bool:
        raise ValueError("Invalid bootstrap flag in the reviewed request")
    value["bootstrap"] = bootstrap
    dza_approval = value.get("dza_approval_sha256")
    if dza_approval is not None and (not isinstance(dza_approval, str) or not plan.SHA256.fullmatch(dza_approval)):
        raise ValueError("Invalid DZA approval digest in the reviewed request")
    approved = value["owner_approval"]
    if approved is not None and (not isinstance(approved, str) or date.fromisoformat(approved).isoformat() != approved):
        raise ValueError("Use a dated owner approval for this specific build request")
    for name in ("dza_max_bytes", "dza_max_requests"):
        if type(value[name]) is not int or value[name] < 0:
            raise ValueError(f"Invalid {name}")
    if not all(isinstance(value[key], dict) for key in ("objects", "assets", "archives")):
        raise ValueError("Request inventories must be objects")
    if any(not isinstance(obj, dict) or set(obj) != {"generation", "bytes", "sha256"}
           for obj in value["objects"].values()):
        raise ValueError("Each object requires generation, bytes and SHA-256")
    value["objects"] = {key: InputRef(key, **data) for key, data in value["objects"].items()}
    for key in value["objects"]:
        if not key.startswith(("v1_release/esa_full_staging/", "v1_release/esa_full/", "v1_release/snapshots/",
                               "v1_release/inputs/", "v1_release/archival/", "v1_release/runs/")):
            raise ValueError(f"Not an allowed bucket source: {key}")
    for role, key in value["assets"].items():
        if (role not in ROLE_PREFIX or not isinstance(key, str) or key not in value["objects"]
                or not key.startswith(ROLE_PREFIX[role])):
            raise ValueError(f"Invalid source pin for {role}")
    if (key := value["assets"].get("k1_gfov_errors")) is not None and (
            value["objects"][key].sha256 != inputs.K1_ERRORS_SHA256):
        raise ValueError(f"Expected a pinned exact ESA {inputs.K1_ERRORS} bucket copy")
    if (pool_key := value["assets"].get("pool")) is not None and f"{pool_key}.receipt.json" not in value["objects"]:
        raise ValueError(f"Pinned pool {pool_key} requires its sibling receipt {pool_key}.receipt.json in objects")
    if set(value["archives"]) - (set(frozen.design["surveys"]) - {"atlas"}):
        raise ValueError("Only plan surveys are eligible, and never ATLAS")
    for survey, group in value["archives"].items():
        if (reason := inputs.ka_reason(survey)) is not None:
            raise ValueError(f"KA/{survey} is NOT_RUN: {reason}")
        prefix = f"v1_release/archival/{survey}/"
        if (not isinstance(group, dict) or set(group) != {"inventory", *inputs.archive_files(survey)}
                or any(not isinstance(k, str) or k not in value["objects"] for k in group.values())
                or not all(group[k].startswith(prefix) for k in group if not k.endswith("_field.parquet"))
                or not group[f"{survey}_field.parquet"].startswith(
                    (prefix, "v1_release/esa_full/GaiaSource/", "v1_release/inputs/"))):
            raise ValueError(f"Invalid complete-partition projection for {survey}")
    return value


def _read_checked_source_ids_np(path):
    """Read and validate positive signed int64 source_id column as a 1D NumPy int64 array."""
    path = Path(path)
    with pq.ParquetFile(path) as parquet:
        schema = parquet.schema_arrow
        if "source_id" not in schema.names or len(set(schema.names)) != len(schema.names):
            raise ValueError(f"Invalid {path.name} columns, missing ['source_id']")
        if schema.field("source_id").type != pa.int64():
            raise ValueError(f"{path.name} source_id must use signed int64")
        batches = [batch.column(0) for batch in parquet.iter_batches(columns=["source_id"])]
        col = pa.chunked_array(batches, type=pa.int64())
        if col.null_count:
            raise ValueError("Expected a positive signed int64 Gaia identifier")
        if len(col) == 0:
            return np.empty(0, dtype=np.int64)
        arr = col.combine_chunks().to_numpy(zero_copy_only=False)
        if int(arr.min()) <= 0:
            raise ValueError("Expected a positive signed int64 Gaia identifier")
        return arr


def exclusion_rosters(candidate, campaign, expected):
    cand_arr = _read_checked_source_ids_np(candidate)
    camp_arr = _read_checked_source_ids_np(campaign)
    cand_set = set(cand_arr.tolist())
    camp_set = set(camp_arr.tolist())
    if len(cand_arr) != len(cand_set) or (len(cand_arr), len(camp_set)) != expected:
        raise ValueError("Wrong size or duplicate items in the exclusion rosters")
    return cand_set | camp_set, camp_set


def exclusions(candidate, campaign, pool, expected=EXPECTED):
    blocked, campaign_ids = exclusion_rosters(candidate, campaign, expected)
    pool_ids = set(inputs.unique(inputs.rows(pool, ("source_id",))))
    return pool_ids - blocked, blocked, campaign_ids


def pool_order(source_id):
    """Rank by SHA-256(u64be seed || i64be ID), then by numerical ID."""
    return hashlib.sha256(struct.pack(">Qq", POOL_SEED, source_id)).digest(), source_id


class _Int64Spool:
    """Disk-backed int64 stream so overflow IDs never grow heap memory with whole-sky strata."""

    def __init__(self):
        self._files = {}

    def append(self, key, sid):
        handle = self._files.get(key)
        if handle is None:
            handle = tempfile.TemporaryFile()
            self._files[key] = handle
        handle.write(struct.pack("<q", sid))

    def iter_ids(self, key):
        handle = self._files.get(key)
        if handle is None:
            return
        handle.seek(0)
        chunk = io.DEFAULT_BUFFER_SIZE - (io.DEFAULT_BUFFER_SIZE % 8)
        while data := handle.read(chunk):
            for (sid,) in struct.iter_unpack("<q", data):
                yield sid

    def close(self):
        for handle in self._files.values():
            handle.close()
        self._files.clear()


def _resolve_covered_max_g(covered_max_g, test, b):
    if covered_max_g is None:
        return None
    if isinstance(covered_max_g, dict):
        if test in covered_max_g:
            val = covered_max_g[test]
            return val.get(b) if isinstance(val, dict) else val
        return covered_max_g.get(b)
    return covered_max_g


def _min_prefix_for_predicate(indexed_cases, predicate):
    """Smallest 1-based pool_order prefix length where predicate(prefix_cases) is True, or None."""
    if predicate([]):
        return 0
    if not indexed_cases:
        return None
    all_cases = [case for _, case in indexed_cases]
    if not predicate(all_cases):
        return None
    lo, hi = 0, len(indexed_cases) - 1
    while lo < hi:
        mid = (lo + hi) // 2
        if predicate(all_cases[:mid + 1]):
            hi = mid
        else:
            lo = mid + 1
    return indexed_cases[lo][0]


def _min_prefix_for_ke_disjoint(real_indexed, depth_indexed, predicate):
    """Smallest 1-based pool_order prefix length where predicate(real_prefix, depth_prefix) is True."""
    if predicate([], []):
        return 0
    positions = sorted({pos for pos, _ in real_indexed} | {pos for pos, _ in depth_indexed})
    if not positions:
        return None
    real_sorted = sorted(real_indexed, key=lambda item: item[0])
    depth_sorted = sorted(depth_indexed, key=lambda item: item[0])
    r_pos = [pos for pos, _ in real_sorted]
    r_cases = [case for _, case in real_sorted]
    d_pos = [pos for pos, _ in depth_sorted]
    d_cases = [case for _, case in depth_sorted]

    def ok_at(prefix_len):
        return predicate(
            r_cases[:bisect_right(r_pos, prefix_len)],
            d_cases[:bisect_right(d_pos, prefix_len)],
        )

    if not ok_at(positions[-1]):
        return None
    lo, hi = 0, len(positions) - 1
    while lo < hi:
        mid = (lo + hi) // 2
        if ok_at(positions[mid]):
            hi = mid
        else:
            lo = mid + 1
    return positions[lo]


def _literature_acceptance(staged):
    """Pool-side view of the shared rule inputs.literature_acceptance (COMPLETE or verified LITAMD)."""
    if staged is None:
        return False, None, "Staged calibration inputs were not provided at pool build"
    return inputs.literature_acceptance(staged.literature_catalogues_missing, staged.literature_status)


def _literature_complete(staged):
    return _literature_acceptance(staged)[0]


def _ka_survey_admission_status(design, staged):
    """Record per-survey KA admission status without requiring KA inputs at pool build."""
    status = {}
    staged_surveys = staged.surveys if staged is not None else {}
    for survey in design["surveys"]:
        if (reason := inputs.ka_reason(survey)) is not None:
            status[survey] = dict(status="NOT_RUN", reason=reason)
        elif survey in staged_surveys:
            status[survey] = dict(status="MEASURED", reason=None)
        elif staged is not None:
            status[survey] = dict(
                status=ADMISSION_DEFERRED_TO_KA_STAGING,
                reason=f"KA/{survey} archival inputs are staged downstream of the pool; "
                       "admission is measured after KA staging",
            )
        else:
            status[survey] = dict(
                status=ADMISSION_UNMEASURED,
                reason="Staged calibration inputs were not provided at pool build",
            )
    return status


def _expected_admission_keys(design):
    """Return every (test, survey, cohort, bin) with demand > 0 in cases.test_stratum_demands."""
    bins = cases.design_bins(design)
    test_demands, _ = cases.test_stratum_demands(design)
    active_ka = [s for s in design["surveys"] if inputs.ka_reason(s) is None]
    expected = {}
    for test in plan.PLANS:
        surveys = active_ka if test == "KA" else [None]
        cohorts = (*cases.COHORTS[test], "background") if test == "K4" else cases.COHORTS[test]
        keys = set()
        for survey in surveys:
            for cohort in cohorts:
                if test == "KA" and survey in cases.KA_ANY_TIME_ONLY_SURVEYS and cohort == cases.REAL:
                    continue
                stratum = cases.cohort_stratum(test, cohort)
                quotas_by_bin = cases.cohort_quotas(design, dict.fromkeys(bins, 1), test, cohort)
                for b in bins:
                    if test_demands[test][stratum][b] > 0 and quotas_by_bin.get(b, 0) > 0:
                        keys.add((test, survey, cohort, b))
        expected[test] = keys
    return expected


def _admission_coverage(design, admission, ka_status, not_calibrated, *, literature_complete):
    """Compute admission_measured and per-test completion strictly from demand coverage."""
    expected_by_test = _expected_admission_keys(design)
    records = admission.values() if isinstance(admission, dict) else (admission or ())
    measured_keys = {
        (rec["test"], rec["survey"], rec["cohort"], rec["g_bin"])
        for rec in records if rec.get("status", "MEASURED") == "MEASURED"
    }
    measured_tests, pool_complete_for, deferred_tests, unmeasured_tests = [], [], [], []
    all_expected = set()
    for test in plan.PLANS:
        exp = expected_by_test[test]
        all_expected.update(exp)
        if not exp:
            continue
        missing = exp - measured_keys
        if not missing:
            if literature_complete:
                measured_tests.append(test)
                if not not_calibrated.get(test):
                    pool_complete_for.append(test)
            else:
                unmeasured_tests.append(test)
        elif (test == "KA" and literature_complete
              and all((ka_status or {}).get(s, {}).get("status") == ADMISSION_DEFERRED_TO_KA_STAGING
                      for _, s, _, _ in missing)):
            deferred_tests.append(test)
        else:
            unmeasured_tests.append(test)
    admission_measured = bool(all_expected) and not (all_expected - measured_keys) and bool(literature_complete)
    return dict(
        admission_measured=admission_measured,
        measured_tests=measured_tests,
        pool_complete_for=pool_complete_for,
        deferred_tests=deferred_tests,
        unmeasured_tests=unmeasured_tests,
    )


def measure_admission_rates(staged, design, uncapped_by_stratum_bin, *, covered_max_g=None,
                            coverage_policy=None, overflow_eligible=None, overflow_iter=None):
    """Measure admission rates via the real cases.draw_bin / k4_draw_bin predicates (K-a 3, M1)."""
    bins = cases.design_bins(design)
    overflow_eligible = overflow_eligible or {}
    background, _ = cases.Background.build(staged, design)
    archive_screens_by_survey = {
        survey: {
            sid: cases.archive_screen(staged.surveys[survey], sid,
                                      historical=survey in cases.KA_ANY_TIME_ONLY_SURVEYS)
            for sid in staged.surveys[survey].measurements if sid not in staged.excluded
        }
        for survey in staged.surveys
    }
    valid_cache, k4_valid_cache = {}, {}

    def valid_for(test, sid):
        if sid not in valid_cache:
            valid_cache[sid] = cases.valid_rows(staged.lightcurves.get(sid, ()))
        if test != "K4":
            return valid_cache[sid]
        if sid not in k4_valid_cache:
            k4_valid_cache[sid] = [
                row for row in valid_cache[sid]
                if cases.transit_mask(staged, background.gaps, sid, row)[0] != rules.FAILED
            ]
        return k4_valid_cache[sid]

    def choose_case(test, survey, cohort, sid):
        if sid in staged.excluded or sid not in staged.sources:
            return None
        valid = valid_for(test, sid)
        if not valid:
            return None
        source = staged.sources[sid]
        if cohort == "background":
            if source["phot_variable_flag"] != "NON_VARIABLE" or sid in staged.ephemerides:
                return None
            row = valid[int(cases.rng(design["seed"], "K4", "background", sid).integers(len(valid)))]
            return cases.Case("K4", "background", sid, source["phot_g_mean_mag"],
                              (row["transit_id"],), row["g_time"])
        screens = None if survey is None else archive_screens_by_survey[survey]
        return cases.choose(staged, design, test, survey, cohort, sid,
                            source["phot_g_mean_mag"], valid, background, archive_screens=screens)

    def stream_overflow(stratum, b):
        if overflow_iter is None:
            return ()
        return overflow_iter((stratum, b))

    staged_in_top = {
        key: [(pos, sid) for pos, sid in enumerate(sids, start=1)
              if sid in staged.sources and sid not in staged.excluded]
        for key, sids in uncapped_by_stratum_bin.items()
    }
    lit_complete = _literature_complete(staged)
    # M1: derive limited_g strictly from coverage_policy, matching cases.build.
    limited_g = coverage_policy is not None
    admission = {}
    lit_indexed_by = {}

    def record_entry(label, test, survey, cohort, stratum, b, *, eligible_n, admitted_n,
                     demand, prefix_cap, meets_demand, limit_b=None):
        rate_cap = ((demand * eligible_n + admitted_n - 1) // admitted_n
                    if admitted_n > 0 and demand > 0 else None)
        admission[label, stratum, b] = dict(
            label=label, test=test, survey=survey, cohort=cohort, stratum=stratum, g_bin=b,
            eligible=eligible_n, admitted=admitted_n,
            pass_rate=admitted_n / eligible_n if eligible_n else None,
            demand=demand, meets_demand=meets_demand,
            rate_derived_cap=rate_cap, prefix_cap=prefix_cap,
            covered_max_g=limit_b, status="MEASURED",
        )

    # Pass 1: measure all literature-stratum cohorts only when literature is complete (L2).
    for test in (plan.PLANS if lit_complete else ()):
        surveys = ([s for s in design["surveys"] if inputs.ka_reason(s) is None and s in staged.surveys]
                   if test == "KA" else [None])
        for survey in surveys:
            if test == "K4":
                real_q = cases.cohort_quotas(design, staged.control_g, "K4", cases.REAL)
                shuf_q = cases.cohort_quotas(design, staged.control_g, "K4", cases.SHUFFLED)
                choose_k4_shuf = lambda sid: choose_case("K4", None, cases.SHUFFLED, sid)
                for b in bins:
                    req_r, req_p = real_q.get(b, 0), shuf_q.get(b, 0)
                    sids = uncapped_by_stratum_bin.get((cases.STRATUM_LITERATURE, b), ())
                    over_elig = overflow_eligible.get((cases.STRATUM_LITERATURE, b), 0)
                    explicit_limit = _resolve_covered_max_g(covered_max_g, "K4", b)
                    indexed = [
                        (pos, c) for pos, sid in staged_in_top.get((cases.STRATUM_LITERATURE, b), ())
                        if (c := choose_case("K4", None, cases.REAL, sid)) is not None
                    ]
                    lit_indexed_by["K4", b] = indexed
                    prefix_cap = _min_prefix_for_predicate(
                        indexed,
                        lambda pool_b, _b=b, _rr=req_r, _rp=req_p, _lim=explicit_limit: cases.k4_bin_meets_demand(
                            staged, design, _b, pool_b, _rr, _rp, limited=limited_g,
                            covered_max_g=_lim, choose_shuffled=choose_k4_shuf,
                        )[0],
                    )
                    in_top = sum(
                        1 for _, c in indexed
                        if (explicit_limit is None or c.mag <= explicit_limit) and choose_k4_shuf(c.sid) is not None
                    )
                    over_adm = sum(
                        1 for sid in stream_overflow(cases.STRATUM_LITERATURE, b)
                        if (c := choose_case("K4", None, cases.REAL, sid)) is not None
                        and (explicit_limit is None or c.mag <= explicit_limit)
                        and choose_k4_shuf(sid) is not None
                    )
                    eligible_n = len(sids) + over_elig
                    admitted_n = in_top + over_adm
                    if prefix_cap is None and req_p > 0 and over_elig > 0 and admitted_n >= req_p:
                        prefix_cap = len(sids)
                    meets = prefix_cap is not None
                    record_entry("K4/real", "K4", None, cases.REAL, cases.STRATUM_LITERATURE, b,
                                 eligible_n=eligible_n, admitted_n=admitted_n, demand=req_r,
                                 prefix_cap=prefix_cap, meets_demand=meets, limit_b=explicit_limit)
                    record_entry("K4/shuffled", "K4", None, cases.SHUFFLED, cases.STRATUM_LITERATURE, b,
                                 eligible_n=eligible_n, admitted_n=admitted_n, demand=req_p,
                                 prefix_cap=prefix_cap, meets_demand=meets, limit_b=explicit_limit)
                continue

            if test == "KE":
                q_real = cases.cohort_quotas(design, staged.control_g, "KE", cases.REAL)
                q_art = cases.cohort_quotas(design, staged.control_g, "KE", cases.ARTEFACT)
                q_depth = cases.cohort_quotas(design, staged.control_g, "KE", cases.DEPTH)
                choose_ke_art = lambda sid: choose_case("KE", None, cases.ARTEFACT, sid)
                for b in bins:
                    sids = uncapped_by_stratum_bin.get((cases.STRATUM_LITERATURE, b), ())
                    over_elig = overflow_eligible.get((cases.STRATUM_LITERATURE, b), 0)
                    eligible_n = len(sids) + over_elig
                    lit_top = staged_in_top.get((cases.STRATUM_LITERATURE, b), ())
                    real_idx = [
                        (pos, c) for pos, sid in lit_top
                        if (c := choose_case("KE", None, cases.REAL, sid)) is not None
                    ]
                    art_idx = [
                        (pos, c) for pos, sid in lit_top
                        if (c := choose_case("KE", None, cases.ARTEFACT, sid)) is not None
                    ]
                    depth_idx = [
                        (pos, c) for pos, sid in lit_top
                        if (c := choose_case("KE", None, cases.DEPTH, sid)) is not None
                    ]
                    over_r = over_a = over_d = over_u = 0
                    for sid in stream_overflow(cases.STRATUM_LITERATURE, b):
                        cr = choose_case("KE", None, cases.REAL, sid) is not None
                        ca = choose_case("KE", None, cases.ARTEFACT, sid) is not None
                        cd = choose_case("KE", None, cases.DEPTH, sid) is not None
                        over_r += int(cr)
                        over_a += int(ca)
                        over_d += int(cd)
                        over_u += int(cr or cd)
                    for cohort, idx_list, demand, over_c in (
                        (cases.REAL, real_idx, q_real.get(b, 0), over_r),
                        (cases.ARTEFACT, art_idx, q_art.get(b, 0), over_a),
                        (cases.DEPTH, depth_idx, q_depth.get(b, 0), over_d),
                    ):
                        pc_val = _min_prefix_for_predicate(
                            idx_list,
                            lambda pool_b, _c=cohort, _b=b, _d=demand: cases.draw_bin_meets_demand(
                                staged, design, "KE", None, _c, _b, pool_b, _d
                            )[0],
                        )
                        adm_n = len(idx_list) + over_c
                        if pc_val is None and demand > 0 and over_elig > 0 and adm_n >= demand:
                            pc_val = len(sids)
                        record_entry(f"KE/{cohort}", "KE", None, cohort, cases.STRATUM_LITERATURE, b,
                                     eligible_n=eligible_n, admitted_n=adm_n, demand=demand,
                                     prefix_cap=pc_val, meets_demand=pc_val is not None)
                    d1, d2 = q_real.get(b, 0), q_depth.get(b, 0)
                    total_d = d1 + d2
                    disjoint_pc = _min_prefix_for_ke_disjoint(
                        real_idx, depth_idx,
                        lambda rp, dp, _b=b, _d1=d1, _d2=d2: cases.ke_disjoint_bin_meets_demand(
                            staged, design, _b, rp, dp, _d1, _d2, choose_artefact=choose_ke_art
                        )[0],
                    )
                    union_n = len({p for p, _ in real_idx} | {p for p, _ in depth_idx}) + over_u
                    if (disjoint_pc is None and total_d > 0 and over_elig > 0
                            and len(real_idx) + over_r >= d1 and len(depth_idx) + over_d >= d2 and union_n >= total_d):
                        disjoint_pc = len(sids)
                    record_entry("KE/real+depth", "KE", None, "real+depth", cases.STRATUM_LITERATURE, b,
                                 eligible_n=eligible_n, admitted_n=union_n, demand=total_d,
                                 prefix_cap=disjoint_pc, meets_demand=disjoint_pc is not None)
                continue

            for cohort in cases.COHORTS[test]:
                if cases.cohort_stratum(test, cohort) != cases.STRATUM_LITERATURE:
                    continue
                if survey in cases.KA_ANY_TIME_ONLY_SURVEYS and cohort == cases.REAL:
                    continue
                quotas_by_bin = cases.cohort_quotas(design, staged.control_g, test, cohort)
                label = "/".join(filter(None, (test, survey, cohort)))
                for b in bins:
                    demand = quotas_by_bin.get(b, 0)
                    sids = uncapped_by_stratum_bin.get((cases.STRATUM_LITERATURE, b), ())
                    over_elig = overflow_eligible.get((cases.STRATUM_LITERATURE, b), 0)
                    explicit_limit = (_resolve_covered_max_g(covered_max_g, test, b)
                                      if test in literature_truth.G_TESTS else None)
                    indexed = [
                        (pos, c) for pos, sid in staged_in_top.get((cases.STRATUM_LITERATURE, b), ())
                        if (c := choose_case(test, survey, cohort, sid)) is not None
                    ]
                    if test in literature_truth.G_TESTS and cohort == cases.REAL:
                        lit_indexed_by[test, b] = indexed
                    pc_val = _min_prefix_for_predicate(
                        indexed,
                        lambda pool_b, _t=test, _s=survey, _c=cohort, _b=b, _d=demand, _lim=explicit_limit: (
                            cases.draw_bin_meets_demand(
                                staged, design, _t, _s, _c, _b, pool_b, _d, covered_max_g=_lim
                            )[0]
                        ),
                    )
                    in_top = sum(1 for _, c in indexed if explicit_limit is None or c.mag <= explicit_limit)
                    over_adm = sum(
                        1 for sid in stream_overflow(cases.STRATUM_LITERATURE, b)
                        if (c := choose_case(test, survey, cohort, sid)) is not None
                        and (explicit_limit is None or c.mag <= explicit_limit)
                    )
                    eligible_n = len(sids) + over_elig
                    admitted_n = in_top + over_adm
                    if pc_val is None and demand > 0 and over_elig > 0 and admitted_n >= demand:
                        pc_val = len(sids)
                    record_entry(label, test, survey, cohort, cases.STRATUM_LITERATURE, b,
                                 eligible_n=eligible_n, admitted_n=admitted_n, demand=demand,
                                 prefix_cap=pc_val, meets_demand=pc_val is not None, limit_b=explicit_limit)

    # Derive effective covered_max_g per (G_TEST, bin) from the exact literature prefix that will be selected.
    test_demands, _ = cases.test_stratum_demands(design)
    lit_caps = {}
    for b in bins:
        cap = max((test_demands[t][cases.STRATUM_LITERATURE][b] for t in plan.PLANS), default=0)
        for rec in admission.values():
            if rec["stratum"] == cases.STRATUM_LITERATURE and rec["g_bin"] == b and rec.get("meets_demand"):
                if rec["prefix_cap"] is not None and int(rec["prefix_cap"]) > cap:
                    cap = int(rec["prefix_cap"])
        lit_caps[b] = cap

    effective_covered_max_g = {}
    for test in literature_truth.G_TESTS:
        real_q = cases.cohort_quotas(design, staged.control_g, test, cases.REAL)
        shuf_q = cases.cohort_quotas(design, staged.control_g, "K4", cases.SHUFFLED) if test == "K4" else {}
        for b in bins:
            explicit_limit = _resolve_covered_max_g(covered_max_g, test, b)
            derived_limit = None
            if limited_g:
                selected_lit = [c for pos, c in lit_indexed_by.get((test, b), ()) if pos <= lit_caps[b]]
                if test == "K4":
                    ok, rb, _, _, _ = cases.k4_bin_meets_demand(
                        staged, design, b, selected_lit, real_q.get(b, 0), shuf_q.get(b, 0),
                        limited=True, covered_max_g=explicit_limit,
                    )
                else:
                    ok, rb, _ = cases.draw_bin_meets_demand(
                        staged, design, test, None, cases.REAL, b, selected_lit, real_q.get(b, 0),
                        covered_max_g=explicit_limit,
                    )
                if ok and rb:
                    derived_limit = max(c.mag for c in rb)
            if derived_limit is not None and explicit_limit is not None:
                effective_covered_max_g[test, b] = min(derived_limit, explicit_limit)
            elif derived_limit is not None:
                effective_covered_max_g[test, b] = derived_limit
            else:
                effective_covered_max_g[test, b] = explicit_limit

    # Pass 2: measure high_sig24 and ordinary cohorts using draw_bin_meets_demand with effective covered_max_g.
    for test in plan.PLANS:
        surveys = ([s for s in design["surveys"] if inputs.ka_reason(s) is None and s in staged.surveys]
                   if test == "KA" else [None])
        cohorts = (*cases.COHORTS[test], "background") if test == "K4" else cases.COHORTS[test]
        for survey in surveys:
            for cohort in cohorts:
                stratum = cases.cohort_stratum(test, cohort)
                if stratum == cases.STRATUM_LITERATURE:
                    continue
                quotas_by_bin = cases.cohort_quotas(design, staged.control_g, test, cohort)
                label = "/".join(filter(None, (test, survey, cohort)))
                for b in bins:
                    demand = quotas_by_bin.get(b, 0)
                    sids = uncapped_by_stratum_bin.get((stratum, b), ())
                    over_elig = overflow_eligible.get((stratum, b), 0)
                    limit_b = (effective_covered_max_g.get((test, b))
                               if (test in literature_truth.G_TESTS and cohort != "background") else None)
                    indexed = [
                        (pos, c) for pos, sid in staged_in_top.get((stratum, b), ())
                        if (c := choose_case(test, survey, cohort, sid)) is not None
                    ]
                    pc_val = _min_prefix_for_predicate(
                        indexed,
                        lambda pool_b, _t=test, _s=survey, _c=cohort, _b=b, _d=demand, _lim=limit_b: (
                            cases.draw_bin_meets_demand(
                                staged, design, _t, _s, _c, _b, pool_b, _d, covered_max_g=_lim
                            )[0]
                        ),
                    )
                    in_top = sum(1 for _, c in indexed if limit_b is None or c.mag <= limit_b)
                    over_adm = sum(
                        1 for sid in stream_overflow(stratum, b)
                        if (c := choose_case(test, survey, cohort, sid)) is not None
                        and (limit_b is None or c.mag <= limit_b)
                    )
                    eligible_n = len(sids) + over_elig
                    admitted_n = in_top + over_adm
                    if pc_val is None and demand > 0 and over_elig > 0 and admitted_n >= demand:
                        pc_val = len(sids)
                    record_entry(label, test, survey, cohort, stratum, b,
                                 eligible_n=eligible_n, admitted_n=admitted_n, demand=demand,
                                 prefix_cap=pc_val, meets_demand=pc_val is not None, limit_b=limit_b)
    return admission


def _check_g_bin(g_bin, bins):
    if g_bin is not None and (type(g_bin) is not int or g_bin not in bins):
        raise ValueError(f"g_bin must be one of the design G bins {list(bins)}, got {g_bin!r}")


def pool_id_limit(g_bin_scope):
    """Operational ID limit of one pool: D1_POOL_CEILING for a per-bin pool, POOL_LIMIT for the single pool.

    Owner D1 = (a) first branch (research/owner_answer_20261208_page_a.txt): raise the technical ceiling from
    25,000 to 27,500 for the per-bin pool (job tiera3, owner go research/owner_answer_20261211_tier_a_go.txt);
    the single all-bin pool keeps POOL_LIMIT. A g_bin_scope outside the design bins is refused (fail closed).
    """
    if g_bin_scope is None:
        return POOL_LIMIT
    _check_g_bin(g_bin_scope, range(1, len(POOL_G_EDGES)))
    return D1_POOL_CEILING


def _pool_limit_name(g_bin_scope):
    return "POOL_LIMIT" if g_bin_scope is None else f"D1_POOL_CEILING (per-bin pool g_bin {g_bin_scope})"


def _staging_pool_limit(builder, count, pool_receipt=None):
    """Staging bound for a screened pool of count IDs; reads the pinned receipt's g_bin_scope only above POOL_LIMIT."""
    if count <= POOL_LIMIT:
        return POOL_LIMIT
    if pool_receipt is None:
        _, _, pool_receipt = _read_pinned_pool_receipt(builder)
    return pool_id_limit(pool_receipt.get("g_bin_scope"))


def derive_pool_caps(design=None, *, admission=None, g_bin=None):
    """Derive per-bin and per-stratum pool caps from frozen cohort demand (K-a 3 = (a), D11-A = (a)).

    Zero free parameters: base demand comes from cat1/calibration/cases.py; when input-only
    admission measurements are supplied, each cap is the smallest count that still meets the
    demand after measured admission losses. Fails closed with PoolCeilingExceeded if total > D1_POOL_CEILING.
    With g_bin (per-bin pool, owner D1 = (a) "split the work over two machines"), every other bin gets
    cap 0 and keeps its frozen demand, so it reports NOT_CALIBRATED in this pool; D1 applies to this pool.
    """
    if design is None:
        design = plan.read_plan().design
    edges = require_g_edges(design)
    if any(type(design.get(k)) is not int or design[k] < 0
           for k in ("cases_per_cohort", "null_cases_per_cohort", "k5_null_cases")):
        raise ValueError("Calibration design cohort sizes must be non-negative integers")
    bins = cases.design_bins(design)
    _check_g_bin(g_bin, bins)
    test_demands, test_reasons = cases.test_stratum_demands(design)
    caps, table = {}, []
    for stratum in POOL_ROLES:
        stratum_caps = []
        contributors = sorted(
            {(size, label) for test in plan.PLANS for size, label in test_reasons[test][stratum] if size > 0},
            key=lambda item: (-item[0], item[1]),
        )
        for b in bins:
            demand = max((test_demands[test][stratum][b] for test in plan.PLANS), default=0)
            in_scope = g_bin is None or b == g_bin
            cap = demand if in_scope else 0
            admission_driver = None
            if admission is not None and in_scope:
                for rec in admission.values():
                    if rec["stratum"] != stratum or rec["g_bin"] != b or not rec.get("meets_demand"):
                        continue
                    needed = rec.get("prefix_cap")
                    if needed is None:
                        needed = rec.get("rate_derived_cap")
                    if needed is None and rec.get("pass_rate"):
                        needed = math.ceil(rec["demand"] / rec["pass_rate"])
                    if needed is not None and int(needed) > cap:
                        cap = int(needed)
                        admission_driver = (
                            f"{rec.get('label', rec.get('cohort'))} "
                            f"(admitted={rec['admitted']}/{rec['eligible']}, "
                            f"pass_rate={rec['pass_rate']:.4f}, needed={cap})"
                        )
            stratum_caps.append(cap)
            drivers = ", ".join(label for size, label in contributors if size == demand)
            all_terms = "; ".join(label for _, label in contributors) or "none"
            derivation = (
                f"max per-bin {stratum} demand (1 parent/case): {drivers or 'none'} "
                f"[all cohorts: {all_terms}]"
            )
            if admission_driver is not None:
                derivation += f"; measured admission driver: {admission_driver}"
            if not in_scope:
                derivation = f"outside per-bin pool g_bin {g_bin}: cap 0, demand kept (NOT_CALIBRATED here)"
            table.append(dict(
                g_bin=b, g_range=f"({edges[b - 1]}, {edges[b]}]", stratum=stratum,
                demand=demand, cap=cap, derivation=derivation,
            ))
        caps[stratum] = tuple(stratum_caps)
    total = sum(cap for row_caps in caps.values() for cap in row_caps)
    result = dict(caps=caps, table=table, total=total, test_demands=test_demands, g_bin=g_bin)
    if total > D1_POOL_CEILING:
        raise PoolCeilingExceeded(total, D1_POOL_CEILING, derived=result)
    return result


def _blocked_int64_arrow(blocked):
    if not blocked:
        return None
    arr = np.fromiter(blocked, dtype=np.int64, count=len(blocked))
    arr.sort()
    return pa.array(arr, type=pa.int64())


def _pool_inventory(path, priority, blocked, input_counts=None, *, _blocked_arr=None):
    """Verify each stored bin against the pinned projection of GaiaSource mean G."""
    n_edges = len(POOL_G_EDGES)
    edges_arr = np.asarray(POOL_G_EDGES, dtype=np.float64)
    blocked_arr = _blocked_arr if _blocked_arr is not None else _blocked_int64_arrow(blocked)
    with pq.ParquetFile(path) as parquet:
        schema = parquet.schema_arrow
        columns = ["source_id", "g_bin", "phot_g_mean_mag"]
        if (schema.names != columns or schema.types[:2] != [pa.int64(), pa.int8()]
                or not pa.types.is_floating(schema.types[2])):
            raise ValueError(f"{path.name} must contain only source_id int64, g_bin int8 and floating Gaia G, in that order")
        previous = 0
        for batch in parquet.iter_batches(columns=columns):
            if batch.num_rows == 0:
                continue
            sid_col = batch[0]
            if sid_col.null_count:
                raise ValueError("Expected a positive signed int64 Gaia identifier")
            sids = sid_col.to_numpy(zero_copy_only=False)
            if int(sids[0]) <= previous:
                if int(sids[0]) <= 0:
                    raise ValueError("Expected a positive signed int64 Gaia identifier")
                raise ValueError(f"{path.name} membership IDs must be individually unique and sorted")
            if sids.size > 1:
                bad_order = sids[1:] <= sids[:-1]
                if bool(np.any(bad_order)):
                    first_bad = int(np.flatnonzero(bad_order)[0]) + 1
                    if int(sids[first_bad]) <= 0:
                        raise ValueError("Expected a positive signed int64 Gaia identifier")
                    raise ValueError(f"{path.name} membership IDs must be individually unique and sorted")
            previous = int(sids[-1])
            if input_counts is not None:
                bin_col = batch[1]
                raw_bins = (bin_col.drop_null() if bin_col.null_count else bin_col).to_numpy(zero_copy_only=False)
                valid_bins = raw_bins[(raw_bins >= 1) & (raw_bins < n_edges)]
                if valid_bins.size:
                    hist = np.bincount(valid_bins, minlength=n_edges)
                    for b in range(1, n_edges):
                        if c := int(hist[b]):
                            input_counts[priority, b] += c
            if blocked_arr is not None:
                is_blocked = pc.is_in(sid_col, value_set=blocked_arr, skip_nulls=True)
                if pc.any(is_blocked).as_py():
                    batch = batch.filter(pc.invert(is_blocked))
                    if batch.num_rows == 0:
                        continue
                    sids = batch[0].to_numpy(zero_copy_only=False)
            bin_col = batch[1]
            if bin_col.null_count:
                raise ValueError(f"{path.name} membership is outside the proposed G bins")
            bins = bin_col.to_numpy(zero_copy_only=False)
            if bool(np.any((bins < 1) | (bins >= n_edges))):
                raise ValueError(f"{path.name} membership is outside the proposed G bins")
            mag_col = batch[2]
            if mag_col.null_count:
                raise ValueError(f"{path.name} stored G bin does not match GaiaSource mean G")
            # Owner decision Q1, 2026-12-07, chosen after seeing candidate data.
            mags = mag_col.to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
            if not bool(np.all(np.isfinite(mags) & (mags > edges_arr[0]) & (mags <= edges_arr[-1]))):
                raise ValueError(f"{path.name} stored G bin does not match GaiaSource mean G")
            computed = np.searchsorted(edges_arr, mags, side="left")
            if not bool(np.array_equal(bins, computed)):
                raise ValueError(f"{path.name} stored G bin does not match GaiaSource mean G")
            yield from zip(sids.tolist(), repeat(priority), bins.tolist())


def _evaluate_pool_supply(counts, test_demands, *, admission=None):
    """Report NOT_CALIBRATED for every (test, g_bin) where supply or admitted supply < demand."""
    selected_by = {role: {row["g_bin"]: row["selected"] for row in rows} for role, rows in counts.items()}
    test_bin_supply, not_calibrated = {}, {}
    for test, by_stratum in test_demands.items():
        bins = sorted(next(iter(by_stratum.values())))
        test_bin_supply[test] = {}
        short_bins = []
        for b in bins:
            demands_b = {s: by_stratum[s][b] for s in POOL_ROLES if by_stratum[s][b] > 0}
            selected_b = {s: selected_by[s].get(b, 0) for s in demands_b}
            shortfalls = [
                dict(stratum=s, demand=need, selected=selected_b[s], deficit=need - selected_b[s])
                for s, need in demands_b.items() if selected_b[s] < need
            ]
            if admission is not None:
                for rec in admission.values():
                    if rec["test"] != test or rec["g_bin"] != b:
                        continue
                    sel_n = selected_by[rec["stratum"]].get(b, 0)
                    if not rec["meets_demand"] or (rec["prefix_cap"] is not None and rec["prefix_cap"] > sel_n):
                        shortfalls.append(dict(
                            stratum=rec["stratum"], cohort=rec["cohort"], demand=rec["demand"],
                            admitted=rec["admitted"], eligible=rec["eligible"],
                            pass_rate=rec["pass_rate"], deficit=max(0, rec["demand"] - rec["admitted"]),
                        ))
            status = config.NOT_CALIBRATED if shortfalls else "SUPPLY_MET"
            if shortfalls:
                short_bins.append(b)
            test_bin_supply[test][str(b)] = dict(
                status=status, demands=demands_b, selected=selected_b, shortfalls=shortfalls,
            )
        not_calibrated[test] = short_bins
    return test_bin_supply, not_calibrated


def _merged_pool_entries(inventories, blocked, input_counts, available, eligible):
    """Yield deduplicated (sid, role, bin_) across strata after exclusion and priority rules."""
    roles = POOL_ROLES
    blocked_arr = _blocked_int64_arrow(blocked)
    entries = heapq.merge(*(
        _pool_inventory(inventories[role], priority, blocked, input_counts, _blocked_arr=blocked_arr)
        for priority, role in enumerate(roles)
    ))
    for sid, rows in groupby(entries, key=lambda row: row[0]):
        group = list(rows)
        _, priority, bin_ = group[0]
        if any(other_bin != bin_ for _, _, other_bin in group):
            raise ValueError("Pool memberships disagree on the G bin for the same source")
        memberships = {roles[p] for _, p, _ in group}
        if {"literature", "ordinary"} <= memberships:
            raise ValueError("Pool memberships contradict each other: literature and ordinary must be disjoint")
        for member in memberships:
            available[member, bin_] += 1
        role = roles[priority]
        eligible[role, bin_] += 1
        yield sid, role, bin_


def load_bootstrap_caps(path, expected_sha256):
    """Read pinned bootstrap staging caps {stratum: [cap per G bin]}; a staging size, not a calibration value."""
    if not isinstance(expected_sha256, str) or not plan.SHA256.fullmatch(expected_sha256):
        raise ValueError("Bootstrap caps need a 64-hex --bootstrap-caps-sha256 pin")
    path = Path(path)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_size > POOL_MANIFEST_LIMIT:
        raise ValueError("Bootstrap caps must be a regular non-symlink file of at most 1 MiB")
    raw = path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    if digest != expected_sha256:
        raise ValueError("Bootstrap caps SHA-256 does not match the pin")
    value = json.loads(raw)
    n_bins = len(POOL_G_EDGES) - 1
    if (not isinstance(value, dict) or set(value) != set(POOL_ROLES)
            or any(not isinstance(v, list) or len(v) != n_bins or any(type(c) is not int or c < 0 for c in v)
                   for v in value.values())):
        raise ValueError(f"Bootstrap caps must map exactly {sorted(POOL_ROLES)} to {n_bins} non-negative integers")
    return dict(caps={role: tuple(value[role]) for role in POOL_ROLES}, sha256=digest, source=str(path))


def _apply_bootstrap_caps(derived, bootstrap_caps):
    """Replace base caps by pinned bootstrap caps: each >= base demand, total <= pool_id_limit (fail closed)."""
    caps = bootstrap_caps["caps"]
    low = [f"{role} bin {b}: {cap} < {base}" for role in POOL_ROLES
           for b, (cap, base) in enumerate(zip(caps[role], derived["caps"][role], strict=True), start=1) if cap < base]
    if low:
        raise ValueError(f"Bootstrap caps below base demand: {'; '.join(low)}")
    if (g_bin := derived.get("g_bin")) is not None:
        outside = [f"{role} bin {b}: {cap}" for role in POOL_ROLES
                   for b, cap in enumerate(caps[role], start=1) if b != g_bin and cap != 0]
        if outside:
            raise ValueError(f"Bootstrap caps outside per-bin pool g_bin {g_bin} must be 0: {'; '.join(outside)}")
    total = sum(sum(v) for v in caps.values())
    if total > (limit := pool_id_limit(g_bin)):
        raise ValueError(f"Bootstrap caps total {total} exceeds {_pool_limit_name(g_bin)} {limit}")
    return dict(derived, caps=caps)


def _rank_pool(inventories, blocked, *, design=None, staged=None, covered_max_g=None, coverage_policy=None,
               bootstrap_caps=None, g_bin=None):
    """Stream memberships with bounded O(D1_POOL_CEILING) heaps and measure admission losses.

    g_bin restricts ranking to one G bin (per-bin pool); per-cell heaps in pool_order make its members
    equal to that bin's members of a single build with the same caps (tests/test_perbin1.py).
    """
    roles = POOL_ROLES
    n_bins = len(POOL_G_EDGES) - 1
    if bootstrap_caps is not None and staged is not None:
        raise ValueError("bootstrap_caps is valid only for a bootstrap pool without staged inputs")
    # The single build keeps its exact derive_pool_caps call; only a per-bin build passes g_bin.
    scope = {} if g_bin is None else dict(g_bin=g_bin)
    input_counts, available, eligible = Counter(), Counter(), Counter()
    stream = _merged_pool_entries(inventories, blocked, input_counts, available, eligible)
    admission = None
    if staged is not None:
        eff_design = plan.read_plan().design if design is None else design
        base_derived = derive_pool_caps(eff_design, **scope)
        base_caps = base_derived["caps"]
        if any(len(base_caps[role]) != n_bins for role in roles):
            raise ValueError("Pool strata must specify one cap per design G bin")
        base_total = base_derived["total"]
        # Any cell needing more than max_prefix - 1 stars pushes total > D1_POOL_CEILING.
        # Bounded per-cell heaps keep RAM O(D1_POOL_CEILING) regardless of whole-sky stratum size.
        max_prefix = {
            (role, b): max(base_caps[role][b - 1], D1_POOL_CEILING - (base_total - base_caps[role][b - 1])) + 1
            for role in roles for b in range(1, n_bins + 1)
        }
        ranked = {(role, b): [] for role in roles for b in range(1, n_bins + 1)}
        overflow_eligible = Counter()
        spool = _Int64Spool()
        try:
            for sid, role, bin_ in stream:
                if g_bin is not None and bin_ != g_bin:
                    continue
                key = role, bin_
                limit = max_prefix[key]
                digest, _ = pool_order(sid)
                score = -int.from_bytes(digest, "big"), -sid
                heap = ranked[key]
                if len(heap) < limit:
                    heapq.heappush(heap, score)
                elif score > heap[0]:
                    _, neg_evicted = heapq.heapreplace(heap, score)
                    evicted = -neg_evicted
                    overflow_eligible[key] += 1
                    if evicted in staged.sources:
                        spool.append(key, evicted)
                else:
                    overflow_eligible[key] += 1
                    if sid in staged.sources:
                        spool.append(key, sid)
            top_ids = {
                key: [-neg for _, neg in sorted(heap, reverse=True)]
                for key, heap in ranked.items()
            }
            del ranked
            admission = measure_admission_rates(
                staged, eff_design, top_ids,
                covered_max_g=covered_max_g, coverage_policy=coverage_policy,
                overflow_eligible=overflow_eligible, overflow_iter=spool.iter_ids,
            )
        finally:
            spool.close()
        derived = derive_pool_caps(eff_design, admission=admission, **scope)
        caps = derived["caps"]
        if any(len(caps[role]) != n_bins for role in roles):
            raise ValueError("Pool strata must specify one cap per design G bin")
        selected_by_key = {
            (role, b): top_ids[role, b][:caps[role][b - 1]]
            for role in roles for b in range(1, n_bins + 1)
        }
        ordered_ids = sorted((sid for sids in selected_by_key.values() for sid in sids), key=pool_order)
    else:
        derived = derive_pool_caps(design, **scope)
        if bootstrap_caps is not None:
            derived = _apply_bootstrap_caps(derived, bootstrap_caps)
        caps = derived["caps"]
        if any(len(caps[role]) != n_bins for role in roles):
            raise ValueError("Pool strata must specify one cap per design G bin")
        ranked = {(role, b): [] for role in roles for b in range(1, n_bins + 1)}
        for sid, role, bin_ in stream:
            key = role, bin_
            cap = caps[role][bin_ - 1]
            if cap == 0:
                continue
            digest, _ = pool_order(sid)
            # A min heap on reversed rank keeps the worst retained item at the root.
            score = -int.from_bytes(digest, "big"), -sid
            heap = ranked[key]
            if len(heap) < cap:
                heapq.heappush(heap, score)
            elif score > heap[0]:
                heapq.heapreplace(heap, score)
        selected_by_key = {key: [-neg for _, neg in heap] for key, heap in ranked.items()}
        ordered_ids = [-neg for _, neg in sorted((item for heap in ranked.values() for item in heap), reverse=True)]

    demand_by = {(row["stratum"], row["g_bin"]): row["demand"] for row in derived["table"]}

    def stratum_row(priority, role, b, cap):
        selected = len(selected_by_key[role, b])
        demand = demand_by.get((role, b), cap)
        # r687 LOW 1: raised bootstrap caps are a staging size; demand and shortfall stay on the base demand.
        need = demand if bootstrap_caps is not None else cap
        row = dict(
            g_bin=b, input_count=input_counts[priority, b],
            available=available[role, b], eligible=eligible[role, b],
            selected=selected, demand=demand, cap=cap,
            shortfall=max(0, need - selected),
            # A bin outside a per-bin pool never meets its demand in this pool (fail closed).
            meets_demand=selected >= need and (g_bin is None or b == g_bin),
        )
        if bootstrap_caps is not None:
            row["meets_staging_cap"] = selected >= cap
        return row

    counts = {
        role: [stratum_row(priority, role, b, cap) for b, cap in enumerate(caps[role], start=1)]
        for priority, role in enumerate(roles)
    }
    supply_by_stage = []
    for role in roles:
        for row in counts[role]:
            entry = dict(
                g_bin=row["g_bin"], stratum=role,
                input_count=row["input_count"], after_exclusion=row["available"],
                after_priority=row["eligible"], selected=row["selected"],
                demand=row["demand"], cap=row["cap"],
                shortfall=row["shortfall"], meets_demand=row["meets_demand"],
            )
            if "meets_staging_cap" in row:
                entry["meets_staging_cap"] = row["meets_staging_cap"]
            if admission is not None:
                entry["admission_by_cohort"] = {
                    rec["label"]: dict(
                        eligible=rec["eligible"], admitted=rec["admitted"], pass_rate=rec["pass_rate"],
                        demand=rec["demand"], rate_derived_cap=rec["rate_derived_cap"],
                        prefix_cap=rec["prefix_cap"], meets_demand=rec["meets_demand"],
                    )
                    for rec in admission.values() if rec["stratum"] == role and rec["g_bin"] == row["g_bin"]
                }
            supply_by_stage.append(entry)
    test_bin_supply, not_calibrated = _evaluate_pool_supply(counts, derived["test_demands"], admission=admission)
    if not ordered_ids:
        raise ValueError("Pool screening count is outside its operational cap: 0 selected IDs")
    # A per-bin pool may hold up to D1_POOL_CEILING, which derive_pool_caps already enforces with
    # PoolCeilingExceeded; a derived need between POOL_LIMIT and D1 therefore always writes its pool.
    if len(ordered_ids) > (limit := pool_id_limit(g_bin)):
        raise ValueError(
            f"Pool screening count {len(ordered_ids)} exceeds {_pool_limit_name(g_bin)} {limit} "
            f"(only a per-bin pool (--g-bin) may hold up to D1_POOL_CEILING {D1_POOL_CEILING})"
        )
    return ordered_ids, counts, derived, supply_by_stage, test_bin_supply, not_calibrated, admission


def _read_pool_manifest(manifest):
    def check(info):
        if not stat.S_ISREG(info.st_mode) or info.st_size > POOL_MANIFEST_LIMIT:
            raise ValueError("Pool inventory manifest must be a regular non-symlink file of at most 1 MiB")

    check(manifest.lstat())
    # Do not follow a replacement symlink or block on a replacement FIFO.
    with os.fdopen(os.open(manifest, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        check(os.fstat(stream.fileno()))
        raw = stream.read(POOL_MANIFEST_LIMIT + 1)
    if len(raw) > POOL_MANIFEST_LIMIT:
        raise ValueError("Pool inventory manifest exceeds 1 MiB")
    return raw


def _check_pool_receipt(label, pin, path):
    try:
        receipt = plan.json_object(path.read_bytes())
        role = label.removeprefix("receipts/")
        if role == "literature":
            audit = receipt.get("audit")
            missing, status = inputs.literature_completeness(audit)
            inputs.require_complete_literature(missing, status)
            if status == inputs.KEPLER_PRESENCE_ONLY and not inputs.is_litamd_kepler_presence_audit(audit):
                raise ValueError(f"Refusing KEPLER_PRESENCE_ONLY literature receipt ({inputs.PRE_LITAMD_REASON})")
            allowed = (inputs.COMPLETE, inputs.KEPLER_PRESENCE_ONLY)
            if (status not in allowed or audit.get("literature_status") != status
                    or receipt.get("status", inputs.COMPLETE) not in (inputs.COMPLETE, status)
                    or any(not isinstance(entry, dict) for entry in audit["catalogues"].values())):
                raise ValueError("Expected a complete literature build audit (or approved KEPLER_PRESENCE_ONLY)")
            inputs.verify_literature_edges(audit, POOL_G_EDGES)
        else:
            product = esa.PRODUCTS[POOL_ESA_PRODUCTS[role]]
            if set(receipt) != set(esa.INDEX_NAMES):
                raise ValueError("Expected both official index entries")
            now = datetime.now(timezone.utc)
            for name in esa.INDEX_NAMES:
                entry = receipt[name]
                if (not isinstance(entry, dict) or set(entry) != {"url", "retrieved_utc", "bytes", "sha256"}
                        or entry["url"] != product.base + name or type(entry["bytes"]) is not int
                        or not 0 < entry["bytes"] <= esa.INDEX_LIMIT
                        or not isinstance(entry["sha256"], str) or not plan.SHA256.fullmatch(entry["sha256"])):
                    raise ValueError(f"Invalid {product.name} index entry for {name}")
                recorded_utc(entry["retrieved_utc"], not_before=esa.ESA_RECEIPT_ERA, not_after=now)
    except ValueError as exc:
        raise ValueError(f"Invalid pool {label} evidence ({pin.object}): {exc}") from exc


def _pool_assets(root, manifest, expected_sha256, *, receipt_paths=None):
    if not isinstance(expected_sha256, str) or not plan.SHA256.fullmatch(expected_sha256):
        raise ValueError("The reviewed pool inventory manifest SHA-256 is required")
    raw = _read_pool_manifest(manifest)
    if hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError("Pool inventory manifest SHA-256 mismatch")
    spec = plan.json_object(raw)
    keys = {"version", "scope", "g_edges", "assets", "receipts"}
    roles = {"candidates", "campaign", *POOL_ROLES}
    if (set(spec) != keys or type(spec["version"]) is not int or spec["version"] != 1
            or spec["scope"] != POOL_SCOPE or not isinstance(spec["assets"], dict)
            or set(spec["assets"]) != roles or not isinstance(spec["receipts"], dict)
            or set(spec["receipts"]) != set(POOL_RECEIPTS)):
        raise ValueError("Incomplete or invalid pool inventory manifest")
    try:
        require_g_edges(spec)
    except ValueError as exc:
        raise ValueError("Pool inventory manifest must bind the current calibration G edges") from exc
    pins = {}
    entries = ((kind, role, record) for kind in ("assets", "receipts") for role, record in spec[kind].items())
    for kind, role, record in entries:
        is_asset = kind == "assets"
        label = f"{kind}/{role}"
        pin = InputRef.from_record(record, label)
        prefixes = (ROLE_PREFIX["candidates"] if role == "candidates" else
                    ("v1_release/inputs/", "v1_release/calibration/inputs_") if is_asset and role in POOL_ROLES else
                    ("v1_release/inputs/",) if is_asset else
                    ("v1_release/inputs/", "v1_release/esa_full_staging/", "v1_release/snapshots/"))
        suffix = ".parquet" if is_asset else ".json"
        if (not pin.object.startswith(prefixes) or not pin.object.endswith(suffix)
                or (role == "campaign" and pin.object != CAMPAIGN)
                or Path(pin.object).name in {"auth.json", "access_tokens.db"}):
            raise ValueError(f"Invalid bucket path for pool {label}")
        if not is_asset and role in POOL_ESA_PRODUCTS:
            product = esa.PRODUCTS[POOL_ESA_PRODUCTS[role]]
            if pin.url.split("#", 1)[0] != f"{product.staging}/_index/{esa.INDEX_RECEIPT}":
                raise ValueError(f"Invalid bucket path for pool {label}: expected the {product.name} index receipt")
        pins[label] = pin
    if len({pin.object for pin in pins.values()}) != len(pins):
        raise ValueError("Pool manifest repeats a bucket object")
    assets = {}
    for label, pin in pins.items():
        path = rules.checked_regular_file(root, pin.object, "Pool inventory input")
        if path is None:
            raise Missing(f"Missing pinned pool inventory input: {pin.object}")
        pin.verify(path)
        if label.startswith("assets/"):
            assets[label.removeprefix("assets/")] = path
        else:
            _check_pool_receipt(label, pin, path)
            if receipt_paths is not None:
                receipt_paths[label.removeprefix("receipts/")] = path
    return assets


def _resolve_code_sha(code_sha=None):
    candidate = code_sha or os.environ.get("WORK_CODE_SHA")
    if not isinstance(candidate, str) or not CODE_SHA_RE.fullmatch(candidate):
        raise ValueError(f"Expected a 40- or 64-hex code_sha for prebuilt membership reuse, got {candidate!r}")
    return candidate


def _exclusions_digest(candidates_path, campaign_path, blocked_count):
    return hashlib.sha256(json_bytes(dict(
        candidates_sha256=inputs.digest(candidates_path),
        campaign_sha256=inputs.digest(campaign_path),
        blocked_count=blocked_count,
    ))).hexdigest()


def _esa_index_hashes_from_receipts(receipt_paths):
    index_hashes = {}
    for role, esa_name in POOL_ESA_PRODUCTS.items():
        rec_path = receipt_paths[role]
        rec = plan.json_object(rec_path.read_bytes())
        index_hashes[esa_name] = {
            **{name: rec[name]["sha256"] for name in esa.INDEX_NAMES},
            esa.INDEX_RECEIPT: inputs.digest(rec_path),
        }
    return index_hashes


def verify_non_literature_cache(
    root,
    merge_receipt_path,
    *,
    expected_code_sha,
    expected_index_hashes,
    expected_exclusions_sha256,
    manifest_assets=None,
):
    """Verify prebuilt high_sig24 and ordinary memberships against code_sha, ESA indexes and exclusions."""
    sha_code = _resolve_code_sha(expected_code_sha)
    receipt = plan.json_object(_read_pool_manifest(Path(merge_receipt_path)))
    if receipt.get("version") != 1 or receipt.get("status") != "COMPLETE":
        raise ValueError("Prebuilt non-literature merge receipt must have version=1 and status='COMPLETE'")
    try:
        require_g_edges(receipt)
    except ValueError as exc:
        raise ValueError("Prebuilt non-literature merge receipt must bind the current calibration G edges") from exc
    if receipt.get("code_sha") != sha_code:
        raise ValueError(
            f"Prebuilt non-literature code_sha mismatch: {receipt.get('code_sha')!r} != {sha_code!r}"
        )
    if receipt.get("index_hashes") != expected_index_hashes:
        raise ValueError("Prebuilt non-literature index_hashes do not match staged ESA index snapshots")
    if receipt.get("exclusions_sha256") != expected_exclusions_sha256:
        raise ValueError("Prebuilt non-literature exclusions_sha256 does not match exclusion rosters")
    outputs = receipt.get("outputs")
    if not isinstance(outputs, dict) or set(outputs) != set(NON_LITERATURE_ROLES):
        raise ValueError("Prebuilt non-literature merge receipt must pin high_sig24 and ordinary outputs")
    paths, pins = {}, {}
    for role in NON_LITERATURE_ROLES:
        pin = InputRef.from_record(outputs[role], f"prebuilt/{role}")
        if not pin.object.startswith(("v1_release/calibration/", "v1_release/inputs/")) or not pin.object.endswith(".parquet"):
            raise ValueError(f"Invalid bucket path for prebuilt {role} membership: {pin.object}")
        if manifest_assets is not None:
            target = manifest_assets[role]
        else:
            target = rules.checked_regular_file(root, pin.object, f"Prebuilt {role} membership")
            if target is None:
                raise Missing(f"Missing prebuilt {role} membership: {pin.object}")
        pin.verify(target)
        paths[role] = target
        pins[role] = pin.__dict__
    return dict(
        code_sha=sha_code,
        index_hashes=expected_index_hashes,
        exclusions_sha256=expected_exclusions_sha256,
        paths=paths,
        outputs=pins,
        counts=receipt.get("counts"),
    )


def prebuild_non_literature(root, merge_receipt_path, candidates, campaign, *, code_sha=None, expected=None):
    """Verify pre-CPLa high_sig24 and ordinary shards locally on the box without requiring literature."""
    root_path = Path(root)
    sha_code = _resolve_code_sha(code_sha)
    index_hashes = {}
    for esa_name in POOL_ESA_PRODUCTS.values():
        product = esa.PRODUCTS[esa_name]
        rel_idx = product.staging.removeprefix(f"{inputs.BUCKET}/") + "/_index"
        for fname in (*esa.INDEX_NAMES, esa.INDEX_RECEIPT):
            if rules.checked_regular_file(root_path, f"{rel_idx}/{fname}", f"ESA {esa_name} index") is None:
                raise Missing(f"Missing staged ESA index file: {rel_idx}/{fname}")
        _, index_hashes[esa_name] = esa.read_index_snapshot(root_path / rel_idx, product)
    blocked, _ = exclusion_rosters(candidates, campaign, EXPECTED if expected is None else expected)
    excl_sha = _exclusions_digest(candidates, campaign, len(blocked))
    verified = verify_non_literature_cache(
        root_path, merge_receipt_path,
        expected_code_sha=sha_code, expected_index_hashes=index_hashes, expected_exclusions_sha256=excl_sha,
    )
    blocked_arr = _blocked_int64_arrow(blocked)
    n_bins = len(POOL_G_EDGES) - 1
    role_counts = {}
    for priority, role in enumerate(NON_LITERATURE_ROLES, start=1):
        input_counts = Counter()
        by_bin = Counter()
        kept = 0
        for _, _, b in _pool_inventory(verified["paths"][role], priority, blocked, input_counts, _blocked_arr=blocked_arr):
            by_bin[b] += 1
            kept += 1
        input_total = sum(input_counts.values())
        if input_total != kept:
            raise ValueError(f"Prebuilt {role} membership contains excluded IDs ({input_total - kept} blocked)")
        rec_counts = verified["counts"]
        if isinstance(rec_counts, dict) and role in rec_counts and (
                type(rec_counts[role]) is not int or rec_counts[role] != kept):
            raise ValueError(f"Prebuilt {role} row count mismatch: receipt={rec_counts[role]} != verified={kept}")
        role_counts[role] = dict(
            input_count=input_total,
            after_exclusion=kept,
            by_bin={str(b): by_bin.get(b, 0) for b in range(1, n_bins + 1)},
        )
    return dict(
        stage="non_literature_prebuild",
        status="READY",
        code_sha=sha_code,
        g_edges=list(POOL_G_EDGES),
        exclusions_sha256=excl_sha,
        index_hashes=index_hashes,
        outputs=verified["outputs"],
        counts=role_counts,
    )


def pool_receipt_path(pool_path):
    """Return the canonical sibling receipt path written next to a pool Parquet."""
    return Path(f"{pool_path}.receipt.json")


def _write_pool_receipt(receipt_path, receipt):
    if receipt_path.exists() or receipt_path.is_symlink():
        raise FileExistsError(receipt_path)
    raw = json_bytes(receipt)
    # atomic-publication: receipt_path
    with tempfile.NamedTemporaryFile(dir=receipt_path.parent, prefix=".pool-receipt-", suffix=".json") as work:
        work.write(raw)
        work.flush()
        os.link(work.name, receipt_path)


def pool_receipt_status(receipt):
    """Single source-of-truth invariant for pool receipt status and completeness (rule 16).

    Every writer (build_pool, measure_ka_admission) and reader (pool_receipt_complete,
    prepare_roster) calls this function:
    - non-dict, incomplete literature, or non-empty unmeasured_tests -> (ADMISSION_UNMEASURED, False)
    - admission_measured is not True:
        - deferred_tests non-empty (only deferred tests missing):
            - measured test shortfall -> (PARTIAL_NOT_CALIBRATED, False)
            - otherwise -> (ADMISSION_DEFERRED_TO_KA_STAGING, False)
        - otherwise -> (ADMISSION_UNMEASURED, False)
    - admission_measured is True:
        - deferred_tests non-empty -> (ADMISSION_DEFERRED_TO_KA_STAGING, False)
        - empty admission_rates -> (ADMISSION_UNMEASURED, False)
        - missing/non-empty not_calibrated_bins or has_shortfall is not False -> (PARTIAL_NOT_CALIBRATED, False)
        - otherwise -> (SUPPLY_COMPLETE, True)
    """
    if not isinstance(receipt, dict) or receipt.get("bootstrap") is True:
        return ADMISSION_UNMEASURED, False
    lit_status = receipt.get("literature_status")
    if receipt.get("literature_complete") is False or (
            lit_status is not None
            and not inputs.literature_accepted(receipt.get("literature_catalogues_missing", {}), lit_status)):
        return ADMISSION_UNMEASURED, False
    unmeasured = receipt.get("unmeasured_tests") or []
    deferred = receipt.get("deferred_tests") or []
    not_cal = receipt.get("not_calibrated_bins")
    measured_tests = receipt.get("measured_tests")
    complete_for = receipt.get("pool_complete_for")
    rates = receipt.get("admission_rates")
    measured_in_rates = (
        {r.get("test") for r in rates if isinstance(r, dict) and r.get("status", "MEASURED") == "MEASURED"}
        if rates is not None else None
    )
    if measured_tests is not None:
        if (not isinstance(measured_tests, list)
                or set(measured_tests) & (set(deferred) | set(unmeasured))
                or (measured_in_rates is not None and not set(measured_tests) <= measured_in_rates)):
            return ADMISSION_UNMEASURED, False
    if complete_for is not None:
        if (not isinstance(complete_for, list)
                or set(complete_for) & (set(deferred) | set(unmeasured))
                or (isinstance(not_cal, dict) and any(not_cal.get(t) for t in complete_for))
                or (measured_in_rates is not None and not set(complete_for) <= measured_in_rates)):
            return ADMISSION_UNMEASURED, False
    if unmeasured or (deferred and (not isinstance(deferred, list) or set(deferred) - {"KA"})):
        return ADMISSION_UNMEASURED, False
    if receipt.get("admission_measured") is not True:
        if deferred and ("admission_rates" not in receipt or rates):
            if (isinstance(not_cal, dict) and any(not_cal.values())) or receipt.get("has_shortfall") is True:
                return PARTIAL_NOT_CALIBRATED, False
            return ADMISSION_DEFERRED_TO_KA_STAGING, False
        return ADMISSION_UNMEASURED, False
    if deferred:
        return ADMISSION_DEFERRED_TO_KA_STAGING, False
    if "admission_rates" in receipt and not rates:
        return ADMISSION_UNMEASURED, False
    if (not isinstance(not_cal, dict) or not not_cal
            or any(not_cal.values()) or receipt.get("has_shortfall") is not False):
        return PARTIAL_NOT_CALIBRATED, False
    return SUPPLY_COMPLETE, True


def pool_receipt_complete(receipt, *, test=None):
    """Return True only for a complete pool receipt (or a single measured complete test)."""
    status, complete = pool_receipt_status(receipt)
    if test is None:
        return (
            complete
            and receipt.get("supply_status") == status == SUPPLY_COMPLETE
            and receipt.get("pool_complete") is True
        )
    if (status == ADMISSION_UNMEASURED
            or receipt.get("supply_status") != status
            or test in (receipt.get("deferred_tests") or ())
            or test in (receipt.get("unmeasured_tests") or ())):
        return False
    complete_for = receipt.get("pool_complete_for")
    not_cal = receipt.get("not_calibrated_bins")
    if (not isinstance(complete_for, list) or test not in complete_for
            or not isinstance(not_cal, dict) or test not in not_cal or not_cal[test]):
        return False
    rates = receipt.get("admission_rates")
    if rates is not None and not any(
            isinstance(r, dict) and r.get("test") == test and r.get("status", "MEASURED") == "MEASURED"
            for r in rates):
        return False
    return True


def _verify_pool_receipt_for_staging(receipt, expected_pool_sha256, *, allow_bootstrap=False):
    """Require a valid measured pool receipt; refuse unmeasured/tampered, allow per-bin D9 shortfalls (M1/L1)."""
    if not isinstance(receipt, dict) or receipt.get("pool_sha256") != expected_pool_sha256:
        raise ValueError("Pool receipt SHA-256 does not match the pinned pool Parquet")
    status, complete = pool_receipt_status(receipt)
    if receipt.get("supply_status") != status:
        raise ValueError(f"Pool receipt supply_status mismatch: {receipt.get('supply_status')!r} != {status!r}")
    if status == ADMISSION_UNMEASURED:
        if (allow_bootstrap and receipt.get("bootstrap") is True
                and receipt.get("admission_measured") is False
                and receipt.get("pool_complete") is False):
            return receipt
        raise ValueError(f"Pool receipt is not complete for staging ({status})")
    if allow_bootstrap:
        raise ValueError(f"Bootstrap staging requires an unmeasured bootstrap pool receipt, got {status}")
    if complete:
        return receipt
    if status in (ADMISSION_DEFERRED_TO_KA_STAGING, PARTIAL_NOT_CALIBRATED):
        measured = receipt.get("measured_tests")
        complete_for = receipt.get("pool_complete_for")
        covered = (set(measured) if isinstance(measured, list) else set()) | (
            set(complete_for) if isinstance(complete_for, list) else set()
        )
        non_ka = {t for t in plan.PLANS if t != "KA"}
        not_cal = receipt.get("not_calibrated_bins")
        if (non_ka <= covered and not (receipt.get("unmeasured_tests") or ())
                and isinstance(not_cal, dict) and non_ka <= not_cal.keys()):
            return receipt
    raise ValueError(f"Pool receipt is not complete for staging ({status})")


def _read_pinned_pool_receipt(builder):
    """Read and verify the pinned sibling pool receipt for assets['pool'] (L1/L2)."""
    pool_pin = builder.role("pool")
    receipt_key = f"{pool_pin.object}.receipt.json"
    receipt_pin = builder.pin(receipt_key)
    receipt = _verify_pool_receipt_for_staging(
        plan.json_object(builder.body(receipt_key)),
        pool_pin.sha256,
        allow_bootstrap=bool(builder.spec.get("bootstrap")),
    )
    return pool_pin, receipt_pin, receipt


def measure_ka_admission(staged, design=None, *, pool_receipt=None, out_receipt=None):
    """Measure KA admission on the fixed pool after KA staging (D9 / rule 16, no resizing)."""
    if design is None:
        design = plan.read_plan().design
    edges, bins = require_g_edges(design), cases.design_bins(design)
    lit_complete, lit_approval, lit_reason = _literature_acceptance(staged)
    ka_status = _ka_survey_admission_status(design, staged)
    background, _ = cases.Background.build(staged, design)
    valid_cache, by_bin = {}, {b: [] for b in bins}
    for sid, src in sorted(staged.sources.items()):
        if sid not in staged.excluded and (b := g_bin(edges, src["phot_g_mean_mag"])) in by_bin:
            by_bin[b].append(sid)
    admission, bin_supply, not_cal_by_survey, all_short = {}, {}, {}, set()
    for survey, info in ka_status.items():
        if info["status"] != "MEASURED":
            continue
        hist = survey in cases.KA_ANY_TIME_ONLY_SURVEYS
        screens = {sid: cases.archive_screen(staged.surveys[survey], sid, historical=hist)
                   for sid in staged.surveys[survey].measurements if sid not in staged.excluded}
        s_bins = {str(b): dict(status="SUPPLY_MET", shortfalls=[]) for b in bins}
        for cohort in cases.COHORTS["KA"]:
            stratum = cases.cohort_stratum("KA", cohort)
            if (hist and cohort == cases.REAL) or (stratum == cases.STRATUM_LITERATURE and not lit_complete):
                continue
            quotas_by_bin, label = cases.cohort_quotas(design, staged.control_g, "KA", cohort), f"KA/{survey}/{cohort}"
            for b in bins:
                demand = quotas_by_bin.get(b, 0)
                elig_sids = [
                    sid for sid in by_bin[b]
                    if ((sid in staged.ephemerides and sid in staged.literature)
                        if stratum == cases.STRATUM_LITERATURE
                        else (staged.sources[sid]["phot_variable_flag"] == "NON_VARIABLE" and sid not in staged.ephemerides))
                ]
                pool_b = []
                for sid in elig_sids:
                    valid = valid_cache.setdefault(sid, cases.valid_rows(staged.lightcurves.get(sid, ())))
                    if valid and (c := cases.choose(staged, design, "KA", survey, cohort, sid,
                                                    staged.sources[sid]["phot_g_mean_mag"], valid,
                                                    background, archive_screens=screens)) is not None:
                        pool_b.append(c)
                ok, _, _ = cases.draw_bin_meets_demand(staged, design, "KA", survey, cohort, b, pool_b, demand)
                elig_n, adm_n = len(elig_sids), len(pool_b)
                pass_rate = adm_n / elig_n if elig_n else None
                rate_cap = (demand * elig_n + adm_n - 1) // adm_n if adm_n > 0 and demand > 0 else None
                admission[label, stratum, b] = dict(
                    label=label, test="KA", survey=survey, cohort=cohort, stratum=stratum, g_bin=b,
                    eligible=elig_n, admitted=adm_n, pass_rate=pass_rate, demand=demand, meets_demand=ok,
                    rate_derived_cap=rate_cap, prefix_cap=None, covered_max_g=None, status="MEASURED",
                )
                if not ok:
                    s_bins[str(b)]["status"] = config.NOT_CALIBRATED
                    s_bins[str(b)]["shortfalls"].append(dict(
                        survey=survey, stratum=stratum, cohort=cohort, demand=demand, admitted=adm_n,
                        eligible=elig_n, pass_rate=pass_rate, deficit=max(0, demand - adm_n),
                    ))
        short_bins = [b for b in bins if s_bins[str(b)]["status"] == config.NOT_CALIBRATED]
        all_short.update(short_bins)
        bin_supply[survey], not_cal_by_survey[survey] = s_bins, short_bins
    ka_rates = sorted(admission.values(), key=lambda r: (r["test"], r["survey"] or "", r["cohort"], r["g_bin"]))
    result = stamp_g_edges(dict(
        ka_admission_status=ka_status, admission_rates=ka_rates, by_survey=bin_supply,
        not_calibrated_bins_by_survey=not_cal_by_survey, not_calibrated_bins=sorted(all_short),
        has_shortfall=bool(all_short), literature_status=staged.literature_status,
        literature_catalogues_missing=staged.literature_catalogues_missing, literature_complete=lit_complete,
        literature_approval=lit_approval, literature_acceptance_reason=lit_reason,
    ))
    if pool_receipt is not None:
        merged = dict(pool_receipt, ka_admission_status=ka_status, literature_status=staged.literature_status,
                      literature_catalogues_missing=staged.literature_catalogues_missing, literature_complete=lit_complete,
                      literature_approval=lit_approval, literature_acceptance_reason=lit_reason)
        existing = [r for r in (pool_receipt.get("admission_rates") or ()) if r.get("test") != "KA"]
        merged["admission_rates"] = sorted(
            [*existing, *ka_rates], key=lambda r: (r["test"], r["survey"] or "", r["cohort"], r["g_bin"]),
        )
        tbs = {t: {b: dict(v) for b, v in rows.items()} for t, rows in (pool_receipt.get("test_bin_supply") or {}).items()}
        not_cal = {t: list(v) for t, v in (pool_receipt.get("not_calibrated_bins") or {}).items()}
        ka_short = set(not_cal.get("KA", ())) | all_short
        if "KA" in tbs:
            for b in bins:
                entry = dict(tbs["KA"][str(b)])
                sf = [*entry.get("shortfalls", ()), *(s for sb in bin_supply.values() for s in sb[str(b)]["shortfalls"])]
                entry["shortfalls"] = sf
                if sf:
                    entry["status"] = config.NOT_CALIBRATED
                    ka_short.add(b)
                elif any(v["status"] == ADMISSION_DEFERRED_TO_KA_STAGING for v in ka_status.values()):
                    entry["status"] = ADMISSION_DEFERRED_TO_KA_STAGING
                else:
                    entry["status"] = "SUPPLY_MET" if lit_complete else ADMISSION_UNMEASURED
                tbs["KA"][str(b)] = entry
        if "KA" in tbs or "KA" in not_cal or ka_short:
            not_cal["KA"] = sorted(ka_short)
        merged.update(test_bin_supply=tbs, not_calibrated_bins=not_cal, has_shortfall=any(not_cal.values()),
                      **_admission_coverage(design, merged["admission_rates"], ka_status, not_cal,
                                            literature_complete=lit_complete))
        merged["supply_status"], merged["pool_complete"] = pool_receipt_status(merged)
        result["pool_receipt"] = merged
        if out_receipt is not None:
            _write_pool_receipt(Path(out_receipt), merged)
    return result


def _merge_cohort_shortfalls_into_receipt(receipt, cohort_not_cal, selection, design):
    """Merge per-bin cohort-draw NOT_CALIBRATED shortfalls into the post-KA pool receipt.

    Preregistered rules (docs/CALIBRATION_PLAN.md, D11-A and K-a 3, lines 515-525):
    - "one missing case in a bin cohort still marks that bin NOT_CALIBRATED"
    - "where supply is below demand, the affected test and bin are reported NOT_CALIBRATED without lowering demand"
    Recomputes pool_complete_for and delegates whole-run status strictly to pool_receipt_status().
    """
    merged = dict(receipt)
    not_cal = {t: list(v) for t, v in (receipt.get("not_calibrated_bins") or {}).items()}
    for test, short_bins in cohort_not_cal.items():
        not_cal[test] = sorted(set(not_cal.get(test, ())) | set(short_bins))
    tbs = {t: {b: dict(v) for b, v in rows.items()} for t, rows in (receipt.get("test_bin_supply") or {}).items()}
    for key, rows in selection.items():
        if not isinstance(rows, list):
            continue
        test = key.split("/", 1)[0]
        if test not in tbs:
            continue
        for row in rows:
            if row.get("draw_status") != "SUPPLY_SHORTFALL":
                continue
            b_str = str(row["g_bin"])
            if b_str not in tbs[test]:
                continue
            entry = dict(tbs[test][b_str])
            entry["status"] = config.NOT_CALIBRATED
            cohort_sf = list(entry.get("cohort_shortfalls", ()))
            cohort_sf.append(dict(
                cohort_key=key, g_bin=row["g_bin"], requested=row["requested"],
                eligible_pool=row["eligible_pool"], drawn=row["drawn"],
                draw_status=row["draw_status"], calibration_status=config.NOT_CALIBRATED,
            ))
            entry["cohort_shortfalls"] = cohort_sf
            tbs[test][b_str] = entry
    lit_complete = bool(merged.get("literature_complete", True))
    ka_status = merged.get("ka_admission_status")
    merged.update(
        test_bin_supply=tbs,
        not_calibrated_bins=not_cal,
        has_shortfall=any(not_cal.values()),
        **_admission_coverage(design, merged.get("admission_rates"), ka_status, not_cal,
                              literature_complete=lit_complete),
    )
    merged["supply_status"], merged["pool_complete"] = pool_receipt_status(merged)
    return merged


def load_staged_for_pool(staged_inputs, staged_manifest_sha256=None, *, frozen=None):
    """Load hash-pinned staged calibration inputs for pool admission measurement.

    Fails closed with Missing prefixed ADMISSION_UNMEASURED when staged inputs are absent.
    """
    if staged_inputs is None:
        raise Missing(
            f"{ADMISSION_UNMEASURED}: staged calibration inputs directory is required to measure admission at pool build"
        )
    staged_dir = Path(staged_inputs)
    manifest_path = staged_dir / inputs.MANIFEST
    if not staged_dir.is_dir() or not manifest_path.is_file():
        raise Missing(
            f"{ADMISSION_UNMEASURED}: missing staged calibration inputs or {inputs.MANIFEST} in {staged_dir}"
        )
    if frozen is None:
        frozen = plan.read_plan()
    pin = staged_manifest_sha256 or frozen.design.get("input_manifest_sha256")
    if not isinstance(pin, str) or not plan.SHA256.fullmatch(pin):
        raise Missing(
            f"{ADMISSION_UNMEASURED}: a pinned SHA-256 for staged {inputs.MANIFEST} is required"
        )
    pinned_plan = plan.Plan(dict(frozen.design, input_manifest_sha256=pin), frozen.sha256, frozen.approval)
    records = inputs.manifest(manifest_path, pinned_plan, require_complete=False)
    missing_base = sorted(inputs.BASE_FILES - records.keys())
    if missing_base:
        raise Missing(
            f"{ADMISSION_UNMEASURED}: staged inputs missing base files: {', '.join(missing_base)}"
        )
    return inputs.load(staged_dir, pinned_plan, records)


def build_pool(root, manifest, manifest_sha256, out, *, staged=None, staged_inputs=None,
               staged_manifest_sha256=None, covered_max_g=None, coverage_policy=None, bootstrap=False,
               non_literature_receipt=None, expected_code_sha=None, bootstrap_caps=None,
               bootstrap_caps_sha256=None, g_bin=None):
    """Build the PROPOSED local screening roster; never publish or score it.

    g_bin builds the pool and receipt of one G bin only (owner D1 = (a), split over machines); the
    receipt names it in g_bin_scope and every other bin stays NOT_CALIBRATED in that receipt.
    """
    if type(bootstrap) is not bool:
        raise ValueError("bootstrap must be a boolean")
    _check_g_bin(g_bin, range(1, len(POOL_G_EDGES)))
    if bootstrap_caps is not None and not bootstrap:
        raise ValueError("bootstrap_caps is valid only with bootstrap=True")
    if bootstrap_caps is None and bootstrap_caps_sha256 is not None:
        raise ValueError("bootstrap_caps_sha256 requires bootstrap_caps")
    caps_pin = load_bootstrap_caps(bootstrap_caps, bootstrap_caps_sha256) if bootstrap_caps is not None else None
    receipt_path = pool_receipt_path(out)
    if out.exists() or out.is_symlink():
        raise FileExistsError(out)
    if receipt_path.exists() or receipt_path.is_symlink():
        raise FileExistsError(receipt_path)
    if staged is not None and staged_inputs is not None:
        raise ValueError("Pass either staged or staged_inputs, not both")
    if bootstrap and (staged is not None or staged_inputs is not None):
        raise ValueError("Pass either staged/staged_inputs or bootstrap=True, not both")
    if non_literature_receipt is None and expected_code_sha is not None:
        raise ValueError("expected_code_sha requires non_literature_receipt")
    if staged is None and staged_inputs is not None:
        staged = load_staged_for_pool(staged_inputs, staged_manifest_sha256)
    receipt_paths = {} if non_literature_receipt is not None else None
    assets = _pool_assets(root, manifest, manifest_sha256, receipt_paths=receipt_paths)
    blocked, _ = exclusion_rosters(assets["candidates"], assets["campaign"], EXPECTED)
    if non_literature_receipt is not None:
        verify_non_literature_cache(
            root, non_literature_receipt,
            expected_code_sha=_resolve_code_sha(expected_code_sha),
            expected_index_hashes=_esa_index_hashes_from_receipts(receipt_paths),
            expected_exclusions_sha256=_exclusions_digest(assets["candidates"], assets["campaign"], len(blocked)),
            manifest_assets=assets,
        )
    eff_design = plan.read_plan().design
    ordered, counts, derived, supply_by_stage, test_bin_supply, not_calibrated, admission = _rank_pool(
        assets, blocked, design=eff_design, staged=staged,
        covered_max_g=covered_max_g, coverage_policy=coverage_policy, bootstrap_caps=caps_pin, g_bin=g_bin)
    table = pa.table({"source_id": pa.array(ordered, type=pa.int64())})
    # Verify a complete sibling before publishing with an atomic no-clobber link.
    # atomic-publication: out
    with tempfile.NamedTemporaryFile(dir=out.parent, prefix=".pool-", suffix=".parquet") as work:
        pq.write_table(table, work.name)
        reopened = pq.read_table(work.name)
        if not reopened.equals(table):
            raise ValueError("Written pool did not match the selected IDs and order")
        output_sha256 = inputs.digest(Path(work.name))
        has_shortfall = any(not_calibrated.values())
        admission_rates = (
            sorted(admission.values(), key=lambda r: (r["test"], r["survey"] or "", r["cohort"], r["g_bin"]))
            if admission is not None else None
        )
        lit_complete, lit_approval, lit_reason = _literature_acceptance(staged)
        lit_status = staged.literature_status if staged is not None else inputs.UNVERIFIED
        lit_missing = staged.literature_catalogues_missing if staged is not None else None
        ka_status = _ka_survey_admission_status(eff_design, staged)
        coverage = _admission_coverage(
            eff_design, admission, ka_status, not_calibrated, literature_complete=lit_complete
        )
        if staged is not None:
            for test in coverage["deferred_tests"]:
                for entry in test_bin_supply.get(test, {}).values():
                    if entry["status"] == "SUPPLY_MET":
                        entry["status"] = ADMISSION_DEFERRED_TO_KA_STAGING
            for test in coverage["unmeasured_tests"]:
                for entry in test_bin_supply.get(test, {}).values():
                    if entry["status"] == "SUPPLY_MET":
                        entry["status"] = ADMISSION_UNMEASURED
        receipt = stamp_g_edges(dict(
            status="PROPOSED", stage="pool_screening", scope=POOL_SCOPE, seed=POOL_SEED,
            bootstrap=bootstrap, g_bin_scope=g_bin,
            manifest_sha256=manifest_sha256, pool_sha256=output_sha256, selected=reopened.num_rows,
            cap=pool_id_limit(g_bin), derived_pool_total=derived["total"], derived_caps=derived["table"],
            strata=counts, supply_by_stage=supply_by_stage,
            admission_measured=coverage["admission_measured"], admission_rates=admission_rates,
            measured_tests=coverage["measured_tests"],
            pool_complete_for=coverage["pool_complete_for"],
            deferred_tests=coverage["deferred_tests"],
            unmeasured_tests=coverage["unmeasured_tests"],
            ka_admission_status=ka_status,
            literature_status=lit_status,
            literature_catalogues_missing=lit_missing,
            literature_complete=lit_complete,
            literature_approval=lit_approval,
            literature_acceptance_reason=lit_reason,
            coverage_policy_applied=coverage_policy is not None,
            coverage_policy=coverage_policy,
            test_bin_supply=test_bin_supply, not_calibrated_bins=not_calibrated,
            has_shortfall=has_shortfall,
            stratum_sources={role: assets[role].name for role in counts},
        ))
        if caps_pin is not None:
            receipt.update(bootstrap_caps={role: list(v) for role, v in caps_pin["caps"].items()},
                           bootstrap_caps_sha256=caps_pin["sha256"], bootstrap_caps_source=caps_pin["source"])
        supply_status, pool_complete = pool_receipt_status(receipt)
        receipt["supply_status"] = supply_status
        receipt["pool_complete"] = pool_complete
        os.link(work.name, out)
    _write_pool_receipt(receipt_path, receipt)
    return receipt


def _parser():
    parser = argparse.ArgumentParser(description="Build a proposed pool from a reviewed offline inventory.")
    parser.add_argument("--root", type=Path, required=True, help="Local copy of the private bucket tree")
    parser.add_argument("--manifest", type=Path, default=None)
    parser.add_argument("--manifest-sha256", default=None)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--staged-inputs", type=Path, default=None,
                        help="Local directory holding staged calibration inputs (inputs.json and Parquet files)")
    parser.add_argument("--staged-manifest-sha256", default=None,
                        help="Pinned SHA-256 of inputs.json in --staged-inputs")
    parser.add_argument("--bootstrap", action="store_true",
                        help="Build an unmeasured bootstrap pool for initial input staging only")
    parser.add_argument("--bootstrap-caps", type=Path, default=None,
                        help="Pinned JSON {stratum: [cap per G bin]} for a larger bootstrap prefix (--bootstrap only)")
    parser.add_argument("--bootstrap-caps-sha256", default=None, help="Pinned SHA-256 of --bootstrap-caps")
    parser.add_argument("--g-bin", type=int, default=None, choices=range(1, len(POOL_G_EDGES)),
                        help="Build the pool and receipt of this one G bin only (owner D1 = (a) per-bin split)")
    parser.add_argument("--prebuild-non-literature", action="store_true",
                        help="Verify prebuilt high_sig24 and ordinary shards before CPLa without writing a pool")
    parser.add_argument("--non-literature-receipt", type=Path, default=None,
                        help="Local merge_receipt.json from calibration_pool_members to verify code_sha and index_hashes")
    parser.add_argument("--code-sha", default=None,
                        help="Expected 40- or 64-hex code_sha binding prebuilt non-literature shards")
    parser.add_argument("--candidates", type=Path, default=None,
                        help="Candidates exclusion roster Parquet (used only with --prebuild-non-literature)")
    parser.add_argument("--campaign", type=Path, default=None,
                        help="Campaign exclusion roster Parquet (used only with --prebuild-non-literature)")
    return parser


def main(argv=None):
    parser = _parser()
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    try:
        if args.prebuild_non_literature:
            if any(v is not None for v in (args.manifest, args.manifest_sha256, args.out,
                                           args.staged_inputs, args.staged_manifest_sha256)):
                raise ValueError("--prebuild-non-literature does not accept --manifest, --out or --staged-inputs")
            if args.bootstrap or args.bootstrap_caps is not None or args.g_bin is not None:
                raise ValueError("--prebuild-non-literature does not accept --bootstrap, --bootstrap-caps or --g-bin")
            if args.non_literature_receipt is None or args.candidates is None or args.campaign is None:
                raise ValueError("--prebuild-non-literature requires --non-literature-receipt, --candidates and --campaign")
            report = prebuild_non_literature(
                args.root, args.non_literature_receipt, args.candidates, args.campaign, code_sha=args.code_sha,
            )
        else:
            if args.candidates is not None or args.campaign is not None:
                raise ValueError("--candidates and --campaign are only valid with --prebuild-non-literature")
            if args.manifest is None or args.manifest_sha256 is None or args.out is None:
                raise ValueError("--manifest, --manifest-sha256 and --out are required")
            if args.bootstrap_caps is not None and not args.bootstrap:
                raise ValueError("--bootstrap-caps is valid only with --bootstrap")
            if args.bootstrap:
                if args.staged_inputs is not None or args.staged_manifest_sha256 is not None:
                    raise ValueError("Pass either --staged-inputs or --bootstrap, not both")
                staged = None
            else:
                staged = load_staged_for_pool(args.staged_inputs, args.staged_manifest_sha256)
            report = build_pool(
                args.root, args.manifest, args.manifest_sha256, args.out,
                staged=staged, bootstrap=args.bootstrap,
                non_literature_receipt=args.non_literature_receipt, expected_code_sha=args.code_sha,
                bootstrap_caps=args.bootstrap_caps, bootstrap_caps_sha256=args.bootstrap_caps_sha256,
                g_bin=args.g_bin,
            )
    except (OSError, ValueError, pa.ArrowException) as exc:
        parser.exit(2, f"{exc}\n")
    print(json.dumps(report, sort_keys=True))


def sha(path, name):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, name).hexdigest()


def project(path, required, optional=(), *, ids=None, key="source_id", excluded=()):
    """Filter by exact int64 keys before reading candidate values into Python."""
    with pq.ParquetFile(path) as source:
        original = source.schema_arrow
        columns = [*required, *(name for name in optional if name in original.names)]
        if len(set(original.names)) != len(original.names) or not set(columns) <= set(original.names):
            raise ValueError(f"Missing or duplicate required columns in {path.name}")
        schema = pa.schema([original.field(name) for name in columns], metadata=original.metadata)
        for name in set(columns) & {"source_id", "target_source_id", "transit_id"}:
            if schema.field(name).type != pa.int64():
                raise ValueError(f"{path.name} {name} must be signed int64")
        if excluded:
            contaminated = {row["target_source_id"] for row in inputs.rows(
                path, ("target_source_id", "source_id"), ids=ids, id_key=key) if row["source_id"] in excluded}
            ids = ids - contaminated
        if ids is not None and not ids:
            return schema.empty_table()
        ordered = sorted(ids) if ids is not None else None
        groups = list(esa.candidate_groups(source, ordered)) if ordered is not None and key == "source_id" else None
        wanted = pa.array(ordered, type=pa.int64()) if ordered is not None else None
        batches = []
        for batch in source.iter_batches(columns=columns, row_groups=groups):
            if wanted is not None:
                batch = batch.filter(pc.is_in(batch[key], value_set=wanted, skip_nulls=True))
            if batch.num_rows:
                batches.append(batch)
        return pa.Table.from_batches(batches, schema=schema)


def add_origins(table, pin, md5=None):
    fields = {"served_by": "bucket_copy", "source_object": pin.url}
    if md5:
        product_path = pin.object.split("/", 3)[-1]
        fields.update(esa_file=product_path, esa_file_md5=md5)
    for key, value in fields.items():
        table = table.append_column(key, pa.array([value] * len(table), type=pa.string()))
    return table


def merge_ztf_width_truth(
    base_table,
    ztf_table,
    g_edges,
    *,
    allowed_bins=literature_truth.ZTF_WIDTH_G_BINS,
    ids=None,
    source_g_mags=None,
):
    """Wire measured-width ZTF truth across Q1 bins (10, 17] behind windowed catalogues (r > 12.5 in (10, 13]).

    Priority order (owner C91 & Amendment LITAMD points 3-4, 2026-12-09):
      1. tess (space photometry, prim_width_pf eclipse width and morphology screen)
      2. ztf_dr24_width (ZTF-Chen2020+DR24-width, Q1 bins (13, 15], (15, 16], (16, 17], and (10, 13] iff r > 12.5)
      3. kepler_presence_only (null windows under Amendment LITAMD point 3; never blocks a windowed row)
      4. ztf_presence_only (null windows under delegated vote ZW; never blocks a windowed row)
    Existing windowed TESS rows stay unchanged; rows outside allowed_bins or bin 1 with r <= 12.5 are skipped.
    """
    edges = require_g_edges({"g_edges": g_edges})
    allowed = tuple(allowed_bins)
    base_rows = base_table.to_pylist()
    by_sid = {}
    for row in base_rows:
        sid = row["source_id"]
        if sid in by_sid:
            raise ValueError(f"Duplicate source_id {sid} in base literature table")
        by_sid[sid] = row

    counts = Counter(
        input_rows=len(ztf_table),
        kept=0,
        added_new=0,
        upgraded_from_kepler_presence_only=0,
        upgraded_from_ztf_presence_only=0,
        lower_priority_than_kepler_or_tess=0,
        already_has_ztf_width=0,
        outside_allowed_bins=0,
        bright_ztf_rmag_below_reliable_limit=0,
        not_in_pool_ids=0,
    )
    per_bin = {f"{edges[b - 1]}-{edges[b]}": Counter(kept=0, lower_priority=0) for b in allowed}
    seen_ztf = set()
    out_schema = base_table.schema
    if "ztf_rmag" in ztf_table.schema.names and "ztf_rmag" not in out_schema.names:
        out_schema = out_schema.append(pa.field("ztf_rmag", pa.float64(), nullable=True))
    out_cols = list(out_schema.names)
    for row in ztf_table.to_pylist():
        sid = row["source_id"]
        if sid in seen_ztf:
            raise ValueError(f"Duplicate source_id {sid} in ZTF measured-width truth table")
        seen_ztf.add(sid)
        if ids is not None and sid not in ids:
            counts["not_in_pool_ids"] += 1
            continue
        ztf_g = row.get("gaia_g_mag")
        src_g = source_g_mags.get(sid) if source_g_mags is not None else None
        g_val = src_g if src_g is not None else ztf_g
        ztf_rmag = row.get("ztf_rmag")
        rej = literature_truth.ztf_width_bin_rejection(
            g_val, ztf_rmag, g_edges=edges, allowed_bins=allowed,
        )
        ztf_g_rej = (
            literature_truth.ztf_width_bin_rejection(
                ztf_g, ztf_rmag, g_edges=edges, allowed_bins=allowed,
            )
            if inputs.finite(ztf_g) else None
        )
        if rej == "outside_allowed_g_bins" or ztf_g_rej == "outside_allowed_g_bins":
            counts["outside_allowed_bins"] += 1
            continue
        if rej == "bright_ztf_rmag_not_above_reliable_limit" or ztf_g_rej == "bright_ztf_rmag_not_above_reliable_limit":
            counts["bright_ztf_rmag_below_reliable_limit"] += 1
            continue
        b = g_bin(edges, float(g_val))
        if row.get("reference") != literature_truth.ZTF_WIDTH_REFERENCE:
            raise ValueError(
                f"ZTF width truth row {sid} must carry reference {literature_truth.ZTF_WIDTH_REFERENCE!r}, "
                f"got {row.get('reference')!r}"
            )
        meta, has_window = literature_truth.literature_window_policy(row, g_mag=g_val, g_edges=edges)
        if meta["truth_catalogue"] != "ztf" or meta["truth_type"] != "EA" or not has_window:
            raise ValueError(f"Invalid ZTF measured-width truth row for source_id {sid}")
        lbl = f"{edges[b - 1]}-{edges[b]}"
        existing = by_sid.get(sid)
        if existing is not None:
            ex_meta, ex_has_window = literature_truth.literature_window_policy(existing, g_mag=g_val, g_edges=edges)
            ex_cat = ex_meta["truth_catalogue"]
            if ex_has_window:
                if ex_cat in ("kepler", "tess"):
                    counts["lower_priority_than_kepler_or_tess"] += 1
                    per_bin[lbl]["lower_priority"] += 1
                    continue
                if ex_cat == "ztf" and existing.get("reference") == literature_truth.ZTF_WIDTH_REFERENCE:
                    counts["already_has_ztf_width"] += 1
                    continue
                raise ValueError(f"Unexpected windowed existing literature catalogue {ex_cat!r} for source_id {sid}")
            if ex_cat == "kepler":
                counts["upgraded_from_kepler_presence_only"] += 1
            elif ex_cat == "ztf":
                counts["upgraded_from_ztf_presence_only"] += 1
            else:
                counts[f"upgraded_from_{ex_cat}_presence_only"] += 1
        else:
            counts["added_new"] += 1
        by_sid[sid] = {col: row.get(col) for col in out_cols}
        counts["kept"] += 1
        per_bin[lbl]["kept"] += 1

    ordered = [{col: by_sid[sid].get(col) for col in out_cols} for sid in sorted(by_sid)]
    merged = pa.Table.from_pylist(ordered, schema=out_schema)
    if base_table.schema.metadata:
        merged = merged.replace_schema_metadata(base_table.schema.metadata)
    summary = {
        "reference": literature_truth.ZTF_WIDTH_REFERENCE,
        "priority_order": ["tess", "ztf_dr24_width", "kepler_presence_only", "ztf_presence_only"],
        "allowed_g_bins": list(allowed),
        "bright_g_bins_requiring_rmag": list(literature_truth.ZTF_WIDTH_BRIGHT_G_BINS),
        "min_ztf_rmag_bright_bin": literature_truth.ZTF_WIDTH_MIN_RMAG,
        "counts": dict(counts),
        "per_bin": {k: dict(v) for k, v in per_bin.items()},
        "ztf_purity_disclosure": literature_truth.ztf_purity_disclosure(),
    }
    return merged, summary


def write_parquet(folder, name, table, keys=()):
    if keys:
        table = table.sort_by([(key, "ascending") for key in keys])
    path = folder / name
    with path.open("xb") as stream:
        pq.write_table(table, stream, compression="zstd", store_schema=True)
    return path


def gaps(path):
    raw = pq.read_table(path)
    # Reuse the production check while retaining the original PHOTO metadata.
    rows, _ = campaign57k_evidence.photo_rows(raw)
    if not rows:
        raise Missing("No PHOTO rows in the complete staged GaiaGap table")
    return pa.Table.from_pylist(rows, schema=pa.schema([raw.schema.field(n) for n in rules.GAP]))


def indexed_regions(product, indexed, ids, *, sparse=False):
    if ids is None:
        return dict.fromkeys(indexed)
    routed = defaultdict(set)
    for sid in sorted(ids):
        region = esa.longest_region(sid, indexed)
        if region is not None:
            routed[region].add(sid)
        elif not sparse:
            raise ValueError(f"No indexed {product} region for {sid}")
    return routed


class Builder:
    def __init__(self, work, frozen, spec, read, *, recover=None, expected=EXPECTED, bulk=None):
        self.work, self.frozen, self.spec, self.read = work, frozen, spec, read
        self.recover, self.expected = recover, expected
        self.bulk = bulk
        self.parents = {}
        self.read_pins = {}
        self.bytes_read = Counter()
        # Bytes fetched under the generation pin by row-group range reads; never hashed, so never counted as verified
        # (r671 LOW 2).
        self.pinned_unhashed_bytes = Counter()
        # Optional row-group reader of EpochPhotometry originals (set by the shard worker) and the
        # per-original read mode records that receipts and the build report carry.
        self.read_rowgroups = None
        self.read_modes = {}
        self._io_lock = threading.Lock()
        self.missing = {}
        self.selection = None
        self.cohort_sha256 = None
        self.cohort_ids = None
        self.pool_size = None
        self.dza_receipts = {}
        self.dza_targets = {}
        self.dza_usage = None
        self.profile = None
        self.archives = {}
        self.coverage = {}
        self.component_seconds = {}
        self.k1_coverage = dict(status="NOT_PREPARED", required_matched=plan.K1_MIN_MATCHED)
        self.literature_catalogues_missing = None
        self.literature_status = inputs.UNVERIFIED
        self.literature_kepler_source = None
        self.ztf_truth_merge = None
        self.ka_admission = None
        self.not_calibrated_bins = None
        self.supply_status = None

    @property
    def flags_requested(self):
        prefix = f"v1_release/esa_full_staging/{inputs.K1_FLAGS_PRODUCT}/"
        return "k1_gfov_errors" in self.spec["assets"] and any(key.startswith(prefix) for key in self.spec["objects"])

    def pin(self, key):
        if key not in self.spec["objects"]:
            raise Missing(f"No pinned bucket source for {key}")
        return self.spec["objects"][key]

    def indexed_pin(self, key, size):
        pin = self.pin(key)
        if pin.bytes != size:
            raise ValueError(f"Pinned byte count disagrees with official ESA index for {key}")
        return pin

    def role(self, name):
        key = self.spec["assets"].get(name)
        if key is None:
            raise Missing(f"No reviewed bucket pin for {name}")
        return self.pin(key)

    @contextmanager
    def open(self, pin):
        with self.read(pin) as path:
            with self._io_lock:
                self.read_pins[pin.object] = pin
                self.bytes_read[pin.object] += pin.bytes
            yield path

    def body(self, key):
        with self.open(self.pin(key)) as path:
            return path.read_bytes()

    def save(self, name, table, parents, keys=()):
        write_parquet(self.work, name, table, keys)
        self.parents[name] = parents

    def copy(self, name, pin, source):
        with source.open("rb") as stream, (self.work / name).open("xb") as output:
            shutil.copyfileobj(stream, output)
        self.parents[name] = [pin.parent()]

    def capture(self, name, fn, *args):
        started = time.monotonic()
        try:
            return fn(*args)
        except Missing as exc:
            self.missing[name] = str(exc)
            return None
        finally:
            self.component_seconds[name] = round(time.monotonic() - started, 3)

    def indexes(self, product_name):
        product = esa.PRODUCTS[product_name]
        prefix = product.staging.removeprefix(inputs.BUCKET + "/")
        index = {name: self.body(f"{prefix}/_index/{name}") for name in esa.INDEX_NAMES}
        return prefix, esa.parse_indexes(index, product)

    def originals(self, product_name, ids=None, *, sparse=False):
        prefix, indexed = self.indexes(product_name)
        routed = indexed_regions(product_name, indexed, ids, sparse=sparse)
        files = [(f, routed[region]) for region in sorted(routed) for f in indexed[region]]
        if not files:
            raise Missing(f"No matching {product_name} indexed regions for the reviewed pool")
        # Fail before any payload if any required original was not pinned.
        pins = [self.indexed_pin(f"{prefix}/{f.path}", f.size) for f, _ in files]
        for (f, wanted), pin in zip(files, pins, strict=True):
            with self.open(pin) as local:
                if sha(local, "md5") != f.md5:
                    raise ValueError(f"Official ESA MD5 mismatch for {f.path}")
                yield local, wanted, pin, f.md5

    def esa_table(self, name, ids):
        if self.bulk is not None:
            return self.bulk(name, ids)
        tables, parents = [], []
        flags = name == inputs.K1_FLAGS
        product = inputs.K1_FLAGS_PRODUCT if flags else inputs.ESA_PRODUCTS[name]
        for local, subset, pin, md5 in self.originals(product, ids, sparse=flags):
            table = project(local, COLUMNS[name], OPTIONAL.get(name, ()), ids=subset)
            tables.append(add_origins(table, pin, md5))
            parents.append(pin.parent(md5))
        return pa.concat_tables(tables, promote_options="permissive"), parents

    def photo_gaps(self):
        key = f"{GAP_ROOT}/{esa.GAP_TAP_PATH}"
        # A previous complete TAP snapshot is allowed only as a bucket copy.
        # Do not silently downgrade an incomplete or invalid bulk pin set.
        if any(key.startswith(f"{GAP_ROOT}/_index/") for key in self.spec["objects"]):
            [(table, pin, md5)] = [(gaps(path), pin, md5) for path, _, pin, md5 in self.originals("GaiaGap")]
            self.save("gaps.parquet", add_origins(table, pin), [pin.parent(md5)])
        else:
            pin = self.pin(key)
            receipt = plan.json_object(self.body(key + ".json"))
            esa.validate_tap_gap_receipt(receipt)
            if (receipt["generation"], receipt["sha256"], receipt["bytes"]) != (pin.generation, pin.sha256, pin.bytes):
                raise ValueError("GaiaGap receipt does not match the pinned bucket object")
            with self.open(pin) as path:
                if pq.ParquetFile(path).metadata.num_rows != receipt["rows"] or sha(path, "md5") != receipt["md5"]:
                    raise ValueError("GaiaGap payload does not match its complete staged receipt")
                self.save("gaps.parquet", add_origins(gaps(path), pin), [pin.parent(receipt["md5"])])

    def literature(self, ids):
        pin = self.role("literature")
        with self.open(pin) as path:
            try:
                audit, schema_names = inputs.literature_audit_and_schema(path)
                missing, status = inputs.literature_completeness(audit, schema_names=schema_names)
                if status == inputs.KEPLER_PRESENCE_ONLY and (
                    audit.get("literature_status") != inputs.KEPLER_PRESENCE_ONLY
                    or audit.get("kepler_before_tess_dedup_enabled") is not False
                ):
                    raise ValueError(
                        f"KEPLER_PRESENCE_ONLY audit has inconsistent derived labels ({inputs.PRE_LITAMD_REASON})"
                    )
                source = literature_truth.reported_kepler_source(audit)
                inputs.verify_literature_edges(audit, self.frozen.design["g_edges"])
            except ValueError as exc:
                self.selection = dict(status="NOT_RUN", reason=str(exc))
                raise Missing(str(exc)) from exc
            table = project(path, inputs.LITERATURE, ("catalogue", *inputs.LITERATURE_CYCLE_FIELDS, "ztf_rmag"), ids=ids)
        out_table = add_origins(table, pin)
        parents = [pin.parent()]
        if "ztf_truth" in self.spec["assets"]:
            ztf_pin = self.role("ztf_truth")
            with self.open(ztf_pin) as ztf_path:
                ztf_proj = project(ztf_path, (*inputs.LITERATURE, "gaia_g_mag"), ("catalogue", "ztf_rmag"), ids=ids)
            source_g_mags = None
            if "sources.parquet" in self.parents:
                source_g_mags = {
                    r["source_id"]: r["phot_g_mean_mag"]
                    for r in inputs.rows(self.work / "sources.parquet", ("source_id", "phot_g_mean_mag"))
                }
            out_table, self.ztf_truth_merge = merge_ztf_width_truth(
                out_table,
                add_origins(ztf_proj, ztf_pin),
                self.frozen.design["g_edges"],
                ids=ids,
                source_g_mags=source_g_mags,
            )
            parents.append(ztf_pin.parent())
        self.save("literature.parquet", out_table, parents, ("source_id",))
        self.literature_catalogues_missing = missing
        self.literature_status = status
        self.literature_kepler_source = source

    def phot(self, ids):
        table, parents = self.esa_table("phot.parquet", ids)
        if "k1_gfov_errors" in self.spec["assets"]:
            self.save("phot.parquet", table, parents, inputs.KEY)
            return table
        ref = self.capture("phot.parquet:dpac_k024_flux", self.role, "k024")
        if ref is not None:
            def predictions():
                with self.open(ref) as path:
                    data = project(path, (*inputs.KEY, "dpac_k024_flux", "reference"), ids=ids)
                rows = inputs.unique(data.to_pylist(), inputs.KEY)
                if any(not inputs.finite(r["dpac_k024_flux"]) or not isinstance(r["reference"], str)
                       or not r["reference"].strip() for r in rows.values()):
                    raise ValueError("Independent K024 predictions must cite their derivation")
                return rows
            if (by_key := self.capture("phot.parquet:dpac_k024_flux", predictions)) is not None:
                keys = zip(*(table[key].to_pylist() for key in inputs.KEY), strict=True)
                values = [by_key.get(key, {}).get("dpac_k024_flux") for key in keys]
                found = sum(v is not None for v in values)
                self.coverage["phot.parquet:dpac_k024_flux"] = dict(matched_transits=found, projected_transits=len(table))
                if found:
                    table = table.append_column("dpac_k024_flux", pa.array(values, type=pa.float64()))
                    parents.append(ref.parent(kind="independent_k024_reference"))
                else:
                    self.missing["phot.parquet:dpac_k024_flux"] = "No independent predictions match projected transits"
        self.save("phot.parquet", table, parents, inputs.KEY)
        return table

    def epoch(self, product, keys):
        name = f"{product}.parquet"
        schema = (fetch_esa.SCHEMAS[product].append(pa.field("af2_ac", rules.AF_FIELDS["af2_ac"]))
                  if product == "af" else fetch_esa.SCHEMAS[product])
        # PC1 = (a), job t2cal1: ast.parquet always carries the Eq. 75 epoch columns (null when the pinned
        # copy or DZA row lacks them, which gives Test 2 no offset with a named reason, never a softer result).
        fields = inputs.AF if product == "af" else (*inputs.AST, *inputs.AST_OFFSET)
        optional = rules.AF_OPTIONAL if product == "af" else inputs.AST_OFFSET
        required = tuple(key for key in fields if key not in optional)
        schema = pa.schema([schema.field(key) for key in fields] +
                           [pa.field(key, pa.string()) for key in ("served_by", "source_object")])
        rows, parents = {}, []
        if product in self.spec["assets"]:
            pin = self.role(product)
            try:
                with self.open(pin) as path:
                    table = project(path, required, tuple(key for key in fields if key not in required),
                                    ids={key[0] for key in keys})
                for key, row in inputs.unique(add_origins(table, pin).to_pylist(), inputs.KEY).items():
                    if key in keys:
                        rows[key] = row
                parents.append(pin.parent())
            except Missing as exc:
                self.coverage[f"{product}_bucket_copy"] = str(exc)
        def usable(row):
            if product == "ast":
                return events.scan_angle(row)[0] is not None
            return any(inputs.finite(f) and f > 0 and inputs.finite(e) and e > 0
                       for f, e in zip(row.get("af_flux") or (), row.get("af_flux_error") or ()))
        needed = {sid for sid, _ in keys - {key for key, row in rows.items() if usable(row)}}
        self.dza_targets[product] = len(needed)
        if needed and self.recover is not None and self.spec["dza_max_bytes"] and self.spec["dza_max_requests"]:
            recovered, logs = self.recover(product, needed)
            if recovered.keys() - needed:
                raise ValueError("Unexpected returned DZA source")
            self.dza_receipts[product] = logs
            for key, row in inputs.unique((r for sid in sorted(recovered) for r in recovered[sid]), inputs.KEY).items():
                if key[0] not in needed:
                    raise ValueError("DZA returned a source outside the approved controls")
                if key in keys and (key not in rows or not usable(rows[key])) and usable(row):
                    source = row.get("source_object")
                    if row.get("served_by") != "dza_range" or not isinstance(source, str) or not source.strip():
                        raise ValueError(f"Invalid DZA row provenance for {product}")
                    rows[key] = row
        count = sum(usable(row) for row in rows.values())
        self.coverage[name] = dict(required_transits=len(keys), usable_transits=count,
                                   uncovered_transits=len(keys) - count)
        if not count:
            raise Missing("No usable bucket or permitted DZA rows for the screened transits")
        self.save(name, pa.Table.from_pylist(list(rows.values()), schema=schema), parents, inputs.KEY)

    def arc(self, survey, ids, excluded):
        if inputs.EXTINCTION not in self.parents:
            raise Missing("No staged sourced extinction curve")
        group = self.spec["archives"].get(survey)
        if group is None:
            raise Missing("No reviewed complete public partition inventory and control projection")
        inv_pin = self.pin(group["inventory"])
        record = plan.json_object(self.body(inv_pin.object))
        require_g_edges(record)
        names = inputs.archive_files(survey)
        partition_keys = record.get("partitions")
        expected = {name: self.pin(group[name]).sha256 for name in names}
        if (set(record) != {"version", "scope", "survey", "partitions", "projections",
                               "pool_sha256", "ka_area", "comparison_inputs", "g_edges"}
                or type(record["version"]) is not int or record["version"] != 2
                or record["scope"] != "COMPLETE_PUBLIC_PARTITIONS" or record["survey"] != survey
                or record["pool_sha256"] != self.role("pool").sha256 or record["projections"] != expected
                or not isinstance(partition_keys, list) or not partition_keys
                or any(not isinstance(key, str) or not key.startswith(f"v1_release/archival/{survey}/")
                       or key in group.values() for key in partition_keys)
                or len(set(partition_keys)) != len(partition_keys)):
            raise ValueError(f"Inventory does not attest a complete {survey} public partition projection")
        area = inputs.validate_ka_area(record["ka_area"])
        from cat1.archival.adapters.ztf import validate_comparison_inputs

        comparison = validate_comparison_inputs(record["comparison_inputs"], allow_missing=True)
        rosters = dict(candidates=self.role("candidates"), campaign=self.pin(CAMPAIGN), pool=self.role("pool"))
        for role, roster in rosters.items():
            if comparison[f"{role}_sha256"] != roster.sha256:
                raise ValueError(f"KA {role}_sha256 differs from the input builder roster pin")
        # Read and checksum the complete pinned partitions themselves. Never use public endpoints.
        partition_parents = []
        for key in sorted(partition_keys):
            pin = self.pin(key)
            with self.open(pin):
                partition_parents.append(pin.parent())
        columns = (inputs.ARCHIVE_LIGHT, inputs.ARCHIVE_COVERAGE, inputs.ARCHIVE_FIELD)
        tables = []
        for i, (name, required) in enumerate(zip(names, columns, strict=True)):
            pin = self.pin(group[name])
            if i == 1:
                required = (*required, "magnitude_limits_are_proxies", "partial_inventory",
                            *(key for key, _ in inputs.KA_FLOOR_FIELDS))
            optional = tuple(key for key, _ in (*archive_schema.COVERAGE_MAG_FIELDS,
                                                 *archive_schema.COVERAGE_SCOPE_FIELDS)
                             if key not in required) if i == 1 else ()
            with self.open(pin) as path:
                table = project(path, required, optional, ids=ids, key="target_source_id" if i == 2 else "source_id",
                                excluded=excluded if i == 2 else ())
            if i == 1:
                if plan.json_object((table.schema.metadata or {}).get(inputs.KA_CELL_METADATA, b"{}")) != area:
                    raise ValueError("KA cell scope differs between the inventory and coverage projection")
                if inputs.ka_comparison_inputs(table.schema) != record["comparison_inputs"]:
                    raise ValueError("KA comparison inputs differ between the inventory and coverage projection")
                if any(row["magnitude_limits_are_proxies"] is not False or row["partial_inventory"] is not True
                       for row in table.select(["magnitude_limits_are_proxies", "partial_inventory"]).to_pylist()):
                    raise ValueError("ZTF KA coverage must use hard magnitude vetoes and a partial inventory")
                self.coverage["KA/ztf_floor_not_testable_by_band"] = inputs.ka_floor_summary(
                    (row for batch in table.select(["instrument_band", "comparison_scatter_fraction",
                                                    *(key for key, _ in inputs.KA_FLOOR_FIELDS)]).to_batches()
                     for row in batch.to_pylist()), comparison=comparison)
            if i == 0:
                origins = {(f"{inputs.BUCKET}/{p['object']}", p["checksum"]) for p in partition_parents}
                for batch in table.select(["survey", "served_by", "object_path", "checksum"]).to_batches():
                    if any(not isinstance(row_survey, str) or row_survey.lower() != survey or served_by != "bucket_copy"
                           or not isinstance(obj, str) or not isinstance(checksum, str) or (obj, checksum) not in origins
                           for row_survey, served_by, obj, checksum in zip(
                               *(column.to_pylist() for column in batch.columns), strict=True)):
                        raise ValueError(f"Invalid native partition provenance in {name}")
                parents = [dict(p, kind=inputs.NATIVE_PARTITION) for p in partition_parents]
            else:
                table = add_origins(table, pin)
                parents = partition_parents
                if i == 1:
                    parents = [*parents, *(rosters[role].parent(kind=kind)
                                           for role, kind in inputs.KA_ROSTER_LINEAGE.items())]
            tables.append((name, table, [pin.parent(), inv_pin.parent(), *parents]))
        for asset in tables:
            self.save(*asset)
        self.archives[survey] = "STAGED"
        self.coverage[f"KA/{survey}"] = area

    def save_exclusions(self, candidate, candidate_path, campaign, campaign_ids):
        self.copy("candidates.parquet", candidate, candidate_path)
        self.save(inputs.CAMPAIGN_EXCLUSION,
                  pa.table({"source_id": pa.array(sorted(campaign_ids), type=pa.int64())}),
                  [campaign.parent()])

    def screen(self, *, copy=True):
        candidate = self.capture("candidates.parquet", self.role, "candidates")
        campaign = self.capture("campaign_exclusion", self.pin, CAMPAIGN)
        pool = self.capture("screening_pool", self.role, "pool")
        if None not in (candidate, campaign, pool):
            def shortlist():
                with self.open(candidate) as c, self.open(campaign) as t, self.open(pool) as p:
                    ids, excluded, campaign_ids = exclusions(c, t, p, self.expected)
                    if copy:
                        self.save_exclusions(candidate, c, campaign, campaign_ids)
                return ids, excluded
            return self.capture("screening_pool", shortlist)
        return None

    def run(self, *, selection=UNSCREENED):
        if selection is UNSCREENED:
            selection = self.screen()
        elif selection is not None:
            candidate = self.role("candidates")
            campaign = self.pin(CAMPAIGN)
            with self.open(candidate) as c, self.open(campaign) as t:
                excluded, campaign_ids = exclusion_rosters(c, t, self.expected)
                if excluded != selection[1] or excluded & selection[0]:
                    raise ValueError("Screened selection does not match the pinned exclusion rosters")
                self.save_exclusions(candidate, c, campaign, campaign_ids)
        self.capture("gaps.parquet", self.photo_gaps)
        def k1_errors():
            pin = self.role("k1_gfov_errors")
            with self.open(pin) as path:
                events.read_error_table(path, "Gfov")
                self.copy(inputs.K1_ERRORS, pin, path)
        self.capture(inputs.K1_ERRORS, k1_errors)
        gaia = {}
        edges = require_g_edges(self.frozen.design)
        if selection is None:
            for name in inputs.BASE_FILES - self.parents.keys():
                self.missing.setdefault(name, "A complete exclusion roster and reviewed pool are required")
        else:
            ids, excluded = selection
            self.pool_size = len(ids)
            if not 0 < len(ids) <= (limit := _staging_pool_limit(self, len(ids))):
                raise ValueError(f"Use a nonempty screened source pool of at most {limit} IDs")
            for name in ("sources.parquet", "eb.parquet", "spurious.parquet"):
                if (asset := self.capture(name, self.esa_table, name, ids)) is not None:
                    if name == "eb.parquet":
                        fields = set(asset[0].column_names)
                        if not (fields & set(novelty_dr4.ESA_DEPTH_FIELDS) and
                                fields & set(novelty_dr4.ESA_DEPTH_ERROR_FIELDS)):
                            self.missing["eb.parquet:depth_and_error"] = (
                                "Staged ESA EB rows lack the published depth or error columns")
                    self.save(name, *asset, ("source_id",))
            self.capture("literature.parquet", self.literature, ids)
            if "sources.parquet" in self.parents:
                gaia = inputs.unique(inputs.rows(self.work / "sources.parquet", inputs.SOURCE))
                gaia = {sid: row for sid, row in gaia.items() if in_design_range(row["phot_g_mean_mag"])}
            phot = self.capture("phot.parquet", self.phot, set(gaia)) if gaia else None
            if self.flags_requested and gaia:
                if (asset := self.capture(inputs.K1_FLAGS, self.esa_table, inputs.K1_FLAGS, set(gaia))) is not None:
                    self.save(inputs.K1_FLAGS, *asset, inputs.KEY)
            if phot is not None:
                valid = {(p["source_id"], p["transit_id"]) for p in phot.select(
                    [*inputs.KEY, "g_obs_time", "g_flux", "g_flux_error"]).to_pylist()
                         if events.valid_g(p["g_obs_time"], p["g_flux"], p["g_flux_error"])}
                valid_ids = {sid for sid, _ in valid}
                if "eb.parquet" in self.parents:
                    eb_ids = {r["source_id"] for r in inputs.rows(self.work / "eb.parquet", ("source_id",))}
                    self.profile = dict(Counter(g_bin(edges, row["phot_g_mean_mag"])
                                                for sid, row in gaia.items() if sid in valid_ids - eb_ids
                                                and row["phot_variable_flag"] == "NON_VARIABLE"))
                self.capture("af.parquet", self.epoch, "af", valid)
                self.capture("ast.parquet", self.epoch, "ast", valid)
            else:
                for name in ("phot.parquet", "af.parquet", "ast.parquet"):
                    self.missing.setdefault(name, "No verified usable GaiaSource and EpochPhotometry scope")
            def extinction():
                pin = self.role("extinction")
                with self.open(pin) as path:
                    ka_extinction.read_curve(path.read_bytes())
                    self.copy(inputs.EXTINCTION, pin, path)
            self.capture(inputs.EXTINCTION, extinction)

        for survey in self.frozen.design["surveys"]:
            if (reason := inputs.ka_reason(survey)) is not None:
                self.missing[f"KA/{survey}"] = reason
            elif gaia:
                self.capture(f"KA/{survey}", self.arc, survey, set(gaia), excluded)
            else:
                self.missing[f"KA/{survey}"] = "No verified usable GaiaSource scope"
            if survey not in self.archives:
                self.archives[survey] = "NOT_RUN"
                self.missing.setdefault(f"KA/{survey}", "No complete staged control group")
                for name in inputs.archive_files(survey):
                    self.missing[name] = self.missing[f"KA/{survey}"]
        self.missing.setdefault("KA/atlas", "Owner permission does not cover forced photometry of controls")
        if "k1_gfov_errors" in self.spec["assets"]:
            self.missing["phot.parquet:dpac_k024_flux"] = evaluate.K1_LEGACY_UNAVAILABLE
        for name in (inputs.EXTINCTION, "phot.parquet:dpac_k024_flux"):
            if name not in self.parents and (name == inputs.EXTINCTION or "phot.parquet" not in self.parents):
                self.missing.setdefault(name, "No usable reviewed bucket source")

    def verify_selection(self, records):
        if not inputs.BASE_FILES <= records.keys():
            return False
        if self.profile == {}:
            self.missing["cohorts"] = "No non-variable controls with usable G photometry for magnitude matching"
            return False
        staged = inputs.load(self.work, self.frozen, records)
        _, _, pool_receipt = _read_pinned_pool_receipt(self)
        self.ka_admission = measure_ka_admission(staged, self.frozen.design, pool_receipt=pool_receipt)
        if isinstance(self.ka_admission, dict) and isinstance(self.ka_admission.get("pool_receipt"), dict):
            merged = self.ka_admission["pool_receipt"]
            self.not_calibrated_bins = {
                t: list(v) for t, v in sorted((merged.get("not_calibrated_bins") or {}).items())
            }
            self.supply_status = merged.get("supply_status")
        if "k1_gfov_errors" in self.spec["assets"] and not self.k1_preflight(records, staged):
            return False
        self.profile = staged.control_g
        try:
            inputs.require_complete_literature(staged.literature_catalogues_missing, staged.literature_status)
        except (ValueError, OSError) as exc:
            self.selection = dict(status="NOT_RUN", reason=str(exc))
            if staged.literature_status == inputs.UNVERIFIED:
                self.missing["literature.parquet:catalogues"] = str(exc)
                return False
            return True  # Publish a reviewable partial package, without selecting cohorts.
        if self.spec.get("bootstrap"):
            self.selection = dict(
                status="BOOTSTRAP_ONLY",
                reason="Unmeasured bootstrap pool staged for admission measurement only",
            )
            return True
        try:
            # The input checksum must be available before the owner can approve
            # the literature pin and G rule. Do not execute that rule here.
            batch, background, self.selection = cases.build(staged, self.frozen.design, defer_magnitude=True)
            cohort_not_cal = cases.deferred_audit_summary(self.selection)
        except ValueError as exc:
            # A build with no OK bin in any list key or an inconsistent audit must not be runnable.
            self.missing["cohorts"] = str(exc)
            return False
        if not (isinstance(self.ka_admission, dict) and isinstance(self.ka_admission.get("pool_receipt"), dict)):
            raise ValueError("Missing merged post-KA pool receipt after admission measurement")
        merged = _merge_cohort_shortfalls_into_receipt(
            self.ka_admission["pool_receipt"], cohort_not_cal, self.selection, self.frozen.design
        )
        self.ka_admission["pool_receipt"] = merged
        self.not_calibrated_bins = {t: list(v) for t, v in sorted(merged["not_calibrated_bins"].items())}
        self.supply_status = merged["supply_status"]
        self.cohort_ids = [*background.ids, *(case.id for case in batch)]
        self.cohort_sha256 = hashlib.sha256(json_bytes(self.cohort_ids)).hexdigest()
        return True

    def k1_preflight(self, records, staged):
        """Report count coverage without comparing values or qualifying K1."""
        for name, fields in (("sources.parquet", (inputs.K1_PHASE,)), ("spurious.parquet", inputs.K1_PUBLISHED)):
            absent = set(fields) - set(pq.ParquetFile(self.work / name).schema_arrow.names)
            if absent:
                self.missing[f"K1/{name}"] = f"Missing required published K1 columns: {', '.join(sorted(absent))}"
        if (not inputs.K1_REQUIRED <= records.keys()
                or any(name.startswith("K1/") for name in self.missing)
                or inputs.K1_FLAGS in self.missing):
            self.k1_coverage["status"] = "INCOMPLETE"
            return False
        published = inputs.unique(inputs.screened_k1_rows(
            self.work, records, "spurious.parquet", inputs.K1_PUBLISHED, ids=staged.sources, excluded=staged.excluded))
        settings, proposal_sha = evaluate.read_k1_published_proposal(evaluate.K1_PROPOSAL_PATH)
        scope = evaluate.k1_eligible_scope(published, settings)
        provider = evaluate.K1FitProvider(self.work, records, staged.excluded)
        angle_counts = {}
        matched = [sid for sid, data, _ in provider.selected_epochs(scope, angle_counts=angle_counts)
                   if len(data) == published[sid][inputs.K1_PUBLISHED_N]]
        self.k1_coverage.update(
            status="COUNTS_ONLY", screened_sources=len(staged.sources), input_stars=len(published),
            eligible=len(scope), matched=len(matched), minimum_matched_met=len(matched) >= plan.K1_MIN_MATCHED,
            matched_fraction=metrics.rate(len(matched), len(scope)), proposal_sha256=proposal_sha,
            ccd_mask_staged=inputs.K1_FLAGS in records, angle_usage=evaluate.k1_angle_usage(angle_counts.values()),
            matched_angle_usage=evaluate.k1_angle_usage(angle_counts[sid] for sid in matched),
            proposed_choices=list(K1_PROPOSED_CHOICES))
        return True

    def report(self):
        derived = derive_pool_caps(self.frozen.design)
        has_shortfall = bool(
            "cohorts" in self.missing
            or (isinstance(self.ka_admission, dict) and self.ka_admission.get("has_shortfall"))
            or (isinstance(self.not_calibrated_bins, dict) and any(self.not_calibrated_bins.values()))
            or (isinstance(self.selection, dict) and any(
                row.get("draw_status") == "SUPPLY_SHORTFALL"
                for rows in self.selection.values() if isinstance(rows, list)
                for row in rows if isinstance(row, dict)
            ))
        )
        return stamp_g_edges(dict(version=1, plan_sha256=self.frozen.sha256, seed=self.frozen.design["seed"],
                    owner_approval=self.spec["owner_approval"], pool_size=self.pool_size,
                    derived_pool_total=derived["total"], derived_caps=derived["table"],
                    has_shortfall=has_shortfall, not_calibrated_bins=self.not_calibrated_bins,
                    supply_status=self.supply_status, ka_admission=self.ka_admission,
                    bytes_verified_by_object=dict(self.bytes_read),
                    pinned_unhashed_bytes_by_object=dict(self.pinned_unhashed_bytes),
                    esa_read_modes=dict(sorted(self.read_modes.items())),
                    upstream_reads={key: p.parent() for key, p in self.read_pins.items()},
                    control_g_bin_counts=self.profile, quotas=quotas(self.frozen.design, self.profile),
                    selection=self.selection, cohort_sha256=self.cohort_sha256,
                    literature_catalogues_missing=self.literature_catalogues_missing,
                    literature_kepler_source=self.literature_kepler_source,
                    literature_status=self.literature_status,
                    literature_ztf_width_merge=self.ztf_truth_merge,
                    literature_dedup={
                        inputs.COMPLETE: "Kepler before TESS",
                        inputs.PARTIAL: "No Kepler-before-TESS deduplication",
                        inputs.KEPLER_PRESENCE_ONLY: "No Kepler rows entered; no Kepler-before-TESS deduplication",
                    }.get(self.literature_status),
                    missing={key: dict(status="MISSING", reason=reason) for key, reason in self.missing.items()},
                    archives=self.archives, dza_source_counts=self.dza_targets, dza=self.dza_usage,
                    transit_coverage=self.coverage, component_seconds=self.component_seconds,
                    k1_published=self.k1_coverage))


def quotas(design, profile=None):
    bins = range(1, len(design["g_edges"]))
    usable = {i: n for i, n in (profile or {}).items() if i in bins}
    per_bin = cases.is_per_bin_design(design)
    result = {}
    for test, cohorts in cases.COHORTS.items():
        for survey in ([key for key in design["surveys"] if inputs.ka_reason(key) is None]
                       if test == "KA" else (None,)):
            for cohort in (*cohorts, "background", "shuffle_parents") if test == "K4" else cohorts:
                name = "/".join(filter(None, (test, survey, cohort)))
                size = cases.cohort_size(design, test, cases.SHUFFLED if cohort == "shuffle_parents" else cohort)
                if per_bin:
                    by_bin = controls.per_bin_quotas(bins, size)
                    result[name] = dict(requested=size * len(bins), requested_per_bin=size,
                                        by_bin={i: by_bin[i] for i in bins})
                else:
                    by_bin = controls.quotas(dict(sorted(usable.items())), size) if usable else {}
                    result[name] = dict(requested=size, by_bin={i: by_bin.get(i, 0) if usable else None
                                                               for i in bins})
    return result


def publish(builder, run_id, create, *, context=None):
    """The create callback must enforce the zero-generation precondition."""
    if not RUN_ID.fullmatch(run_id):
        raise ValueError("Use a fresh single-component run ID")
    prefix = f"{ROOT}/{run_id}"
    root = builder.work
    checks = {}

    def put(name, upstream=None, digest=None):
        path = root / name
        sums = digest or hashes(path)
        key = f"{prefix}/{name}"
        generation = create(f"{inputs.BUCKET}/{key}", path, sums)
        inputs.object_url(key, generation)
        checks[name] = dict(sums, generation=generation)
        return dict(object=key, generation=generation, bytes=sums["bytes"], sha256=sums["sha256"],
                    upstream=upstream)

    dza_parent = None
    dza_name = "dza_receipts.json"
    if builder.dza_receipts:
        with (root / dza_name).open("xb") as stream:
            stream.write(json_bytes(dict(usage=builder.dza_usage, products=builder.dza_receipts)))
        dza_parent = dict(object=f"{prefix}/{dza_name}", generation="1",
                          checksum=f"sha256:{inputs.digest(root / dza_name)}")

    prepared, local = {}, {}
    for name, parents in sorted(builder.parents.items()):
        if dza_parent and name in {f"{p}.parquet" for p in builder.dza_receipts}:
            parents = [*parents, dza_parent]
        if not parents:
            raise ValueError(f"No lineage for {name}")
        prepared[name] = hashes(root / name)
        local[name] = dict(object=f"{prefix}/{name}", generation="1", upstream=parents,
                           **{key: prepared[name][key] for key in ("bytes", "sha256")})
    started = time.monotonic()
    ready = builder.verify_selection(local)
    builder.component_seconds["cohort_draw_and_input_validation"] = round(time.monotonic() - started, 3)

    if dza_parent:
        rec = put(dza_name)
        dza_parent["generation"] = rec["generation"]
    records = {name: put(name, rec["upstream"], prepared[name]) for name, rec in local.items()}
    is_bootstrap = bool(builder.spec.get("bootstrap"))
    manifest_body = dict(
        version=3, files=records, literature_status=builder.literature_status,
        literature_catalogues_missing=builder.literature_catalogues_missing,
    )
    if is_bootstrap:
        manifest_body["bootstrap"] = True
    manifest_bytes = json_bytes(stamp_g_edges(manifest_body)) if ready else None
    if manifest_bytes is not None:
        with (root / inputs.MANIFEST).open("xb") as stream:
            stream.write(manifest_bytes)
        digest = inputs.digest(root / inputs.MANIFEST)
        manifest_fingerprint = hashes(root / inputs.MANIFEST)
        inputs.manifest(root / inputs.MANIFEST, plan.Plan(
            dict(builder.frozen.design, input_manifest_sha256=digest), builder.frozen.sha256, None))
    else:
        digest = manifest_fingerprint = None
    cohort_roster = None
    if ready and builder.cohort_ids is not None:
        with (root / COHORT_ROSTER).open("xb") as stream:
            stream.write(json_bytes(builder.cohort_ids))
        cohort_roster = put(COHORT_ROSTER)
    post_ka_receipt = None
    if isinstance(builder.ka_admission, dict) and isinstance(builder.ka_admission.get("pool_receipt"), dict):
        post_ka_path = root / POST_KA_POOL_RECEIPT
        _write_pool_receipt(post_ka_path, builder.ka_admission["pool_receipt"])
        pool_pin = builder.role("pool")
        receipt_pin = builder.pin(f"{pool_pin.object}.receipt.json")
        post_ka_receipt = put(POST_KA_POOL_RECEIPT, upstream=[pool_pin.parent(), receipt_pin.parent()])
    deferred = ready and any(builder.selection.get(test, {}).get("status") == "PENDING_MAGNITUDE_APPROVAL"
                             for test in literature_truth.G_TESTS)
    status = "INCOMPLETE"
    if ready and builder.selection.get("status") == "NOT_RUN":
        status = "PARTIAL_LITERATURE"
    elif ready and is_bootstrap and builder.selection.get("status") == "BOOTSTRAP_ONLY":
        status = "BOOTSTRAP_ONLY"
    elif ready and (deferred or builder.literature_status == inputs.KEPLER_PRESENCE_ONLY):
        status = "READY_FOR_APPROVAL"
    elif ready and builder.literature_status == inputs.COMPLETE:
        status = "READY"
    report = dict(builder.report(), status=status,
                  files=checks, input_manifest_sha256=digest, input_manifest_checksums=manifest_fingerprint,
                  cohort_roster=cohort_roster, pool_receipt_post_ka=post_ka_receipt,
                  written_utc=datetime.now(timezone.utc).isoformat(), context=context)
    with (root / REPORT).open("xb") as stream:
        stream.write(json_bytes(report))
    put(REPORT)
    if ready:
        put(inputs.MANIFEST)
    return dict(report, published=checks)


def hashes(path):
    sha256, md5 = hashlib.sha256(), hashlib.md5(usedforsecurity=False)
    total = 0
    with path.open("rb") as stream:
        while chunk := stream.read(1 << 20):
            total += len(chunk)
            sha256.update(chunk)
            md5.update(chunk)
    return dict(bytes=total, sha256=sha256.hexdigest(), md5=md5.hexdigest())


ROSTER = "screening_roster.json"


def balance(units, count):
    """Assign indivisible regional components largest first with stable ties."""
    by_bytes = all(weight is not None for _, weight in units)
    weights = [(ids, weight if by_bytes else len(ids)) for ids, weight in units]
    totals, groups = [0] * count, [[] for _ in range(count)]
    for ids, weight in sorted(weights, key=lambda unit: (-unit[1], unit[0][0])):
        index = min(range(count), key=lambda i: (totals[i], i))
        groups[index].extend(ids)
        totals[index] += weight
    return [sorted(ids) for ids in groups], totals


def prepare_roster(builder, count, *, binding):
    """Screen once, then co-locate IDs that share an ESA read in any product."""
    selection = builder.screen(copy=False)
    if selection is None:
        raise Missing("A complete exclusion roster and reviewed pool are required")
    _, receipt_pin, pool_receipt = _read_pinned_pool_receipt(builder)
    not_calibrated_bins = {
        test: list(bins) for test, bins in sorted((pool_receipt.get("not_calibrated_bins") or {}).items())
    }
    ids, excluded = selection
    if not 0 < len(ids) <= (limit := _staging_pool_limit(builder, len(ids), pool_receipt)):
        raise ValueError(f"Use a nonempty screened source pool of at most {limit} IDs")
    parents = {sid: sid for sid in ids}

    def root(sid):
        while sid != parents[sid]:
            parents[sid] = parents[parents[sid]]
            sid = parents[sid]
        return sid

    products = dict(inputs.ESA_PRODUCTS)
    if builder.flags_requested:
        products[inputs.K1_FLAGS] = inputs.K1_FLAGS_PRODUCT
    routes = []
    for name, product in products.items():
        flags = name == inputs.K1_FLAGS
        indexes = builder.capture(name, builder.indexes, product) if flags else builder.indexes(product)
        if indexes is None:
            continue
        prefix, indexed = indexes
        # Flags are sparse. Photometry requires a route only for usable GaiaSource IDs.
        by_region = indexed_regions(product, indexed, ids, sparse=flags or name == "phot.parquet")
        for region, subset in sorted(by_region.items()):
            selected = sorted(subset)
            for sid in selected[1:]:
                a, b = root(selected[0]), root(sid)
                parents[max(a, b)] = min(a, b)
            files = [dict(object=f"{prefix}/{entry.path}", md5=entry.md5, bytes=entry.size)
                     for entry in indexed[region]]
            if name != "phot.parquet" and not flags:
                for entry in files:
                    builder.indexed_pin(entry["object"], entry["bytes"])
            routes.append(dict(name=name, region=region, ids=selected, files=files))
    components, weights = defaultdict(list), Counter()
    for sid in sorted(ids):
        components[root(sid)].append(sid)
    for route in routes:
        weights[root(route["ids"][0])] += sum(f["bytes"] for f in route["files"])
    groups, totals = balance([(sids, weights[key]) for key, sids in components.items()], count)
    assignment = {sid: index for index, group in enumerate(groups) for sid in group}
    shards = [dict(index=i, ids=group, planned_bytes=totals[i], routes=[]) for i, group in enumerate(groups)]
    for route in routes:
        shards[assignment[route["ids"][0]]]["routes"].append(route)
    return dict(version=1, **binding, seed=builder.frozen.design["seed"], excluded=sorted(excluded),
                balance_unit="planned_bytes", shards=shards,
                pool_receipt=dict(receipt_pin.parent(), supply_status=pool_receipt["supply_status"],
                                  pool_complete=bool(pool_receipt.get("pool_complete"))),
                not_calibrated_bins=not_calibrated_bins,
                upstream=[pin.parent() for _, pin in sorted(builder.read_pins.items())])


def roster_sha256(roster):
    return hashlib.sha256(json_bytes(roster)).hexdigest()


def put_piece(path, key, create):
    checks = hashes(path)
    generation = create(f"{inputs.BUCKET}/{key}", path, checks)
    return InputRef(key, generation, checks["bytes"], checks["sha256"]).__dict__


def shard_prefix(run_id, index):
    if not RUN_ID.fullmatch(run_id) or type(index) is not int or index < 0:
        raise ValueError("Invalid run ID or shard index")
    return f"{ROOT}/{run_id}/shards/{index}"


def route_files(shard):
    for i, route in enumerate(shard["routes"]):
        for j, entry in enumerate(route["files"]):
            yield f"part-{i}-{j}.arrow", route, entry


def _map_io(fn, items, io_workers):
    if type(io_workers) is not int or io_workers < 1:
        raise ValueError("io_workers must be a positive integer")
    if io_workers == 1 or len(items) <= 1:
        return [fn(item) for item in items]
    with ThreadPoolExecutor(max_workers=min(io_workers, len(items))) as pool:
        return list(pool.map(fn, items))


def project_shard(builder, roster, index, run_id, create, *, attempt, io_workers=GCS_IO_WORKERS,
                  upload_workers=UPLOAD_WORKERS):
    """Only read pinned originals for this shard. Shared assets are read once in merge."""
    for workers in (io_workers, upload_workers):
        if type(workers) is not int or workers < 1:
            raise ValueError("io_workers and upload_workers must be positive integers")
    shard = roster["shards"][index]
    base = attempt_prefix(shard_prefix(run_id, index), attempt)
    gaia, output, phot_routed, missing_flags, reads = set(), {}, set(), {}, {}
    require_g_edges(builder.frozen.design)
    all_items = list(route_files(shard))
    source_items = [item for item in all_items if item[1]["name"] == "sources.parquet"]
    other_items = [item for item in all_items if item[1]["name"] != "sources.parquet"]

    def prepare_item(item):
        name, route, entry = item
        asset, ids = route["name"], set(route["ids"])
        if asset in {"phot.parquet", inputs.K1_FLAGS}:
            ids &= gaia
            if not ids:
                return ("skip", name, None, None, None)
        try:
            pin = builder.indexed_pin(entry["object"], entry["bytes"])
            read = None
            if asset == "phot.parquet" and builder.read_rowgroups is not None:
                with builder.read_rowgroups(pin, entry["md5"], ids) as part:
                    if part is not None:
                        table = project(part.file, COLUMNS[asset], OPTIONAL.get(asset, ()), ids=ids)
                        read = dict(mode="rowgroup", row_groups=list(part.row_groups), bytes_read=part.bytes_read)
                        with builder._io_lock:
                            builder.read_pins[pin.object] = pin
                            builder.pinned_unhashed_bytes[pin.object] += part.bytes_read
            if read is None:
                with builder.open(pin) as local:
                    if sha(local, "md5") != entry["md5"]:
                        raise ValueError(f"Official ESA MD5 mismatch for {pin.object}")
                    table = project(local, COLUMNS[asset], OPTIONAL.get(asset, ()), ids=ids)
                read = dict(mode="whole", row_groups=None, bytes_read=pin.bytes)
        except Missing as exc:
            if asset != inputs.K1_FLAGS:
                raise
            return ("missing_flag", name, str(exc), None, None)
        extra = None
        if asset == "sources.parquet":
            extra = {row["source_id"] for row in table.select(["source_id", "phot_g_mean_mag"]).to_pylist()
                     if in_design_range(row["phot_g_mean_mag"])}
        elif asset == "phot.parquet":
            extra = ids
        # A Parquet rewrite can change list child names in the projected Arrow schema.
        path = builder.work / name
        with path.open("xb") as stream, pa.ipc.new_file(
                stream, table.schema, options=pa.ipc.IpcWriteOptions(compression="zstd")) as writer:
            writer.write_table(table)
        return ("ok", name, path, extra, read)

    def run_phase(items, *, collect_gaia):
        uploads = ThreadPoolExecutor(max_workers=upload_workers)
        pending, handed, errors = {}, {}, []

        def upload(name, payload):
            try:
                # After the first failure no further create starts; only creates already in flight finish.
                if errors:
                    raise ValueError(f"Shard stopped before the upload of {name}")
                return put_piece(payload, f"{base}/{name}", create)
            except BaseException as exc:
                # list.append is atomic, so errors[0] is the first real failure, re-raised below.
                errors.append(exc)
                raise
            finally:
                if payload.exists():
                    payload.unlink()

        def consume(result):
            kind, name, payload, extra, read = result
            if kind == "missing_flag":
                missing_flags[name] = payload
            elif kind == "ok":
                reads[name] = read
                handed[name] = payload
                pending[name] = uploads.submit(upload, name, payload)
                if extra:
                    (gaia if collect_gaia else phot_routed).update(extra)
            # The first failed upload stops the shard.
            if errors:
                raise errors[0]

        try:
            if io_workers == 1 or len(items) <= 1:
                for item in items:
                    consume(prepare_item(item))
            else:
                pool = ThreadPoolExecutor(max_workers=min(io_workers, len(items)))
                futures = [pool.submit(prepare_item, item) for item in items]
                try:
                    for future in futures:
                        consume(future.result())
                finally:
                    for future in futures:
                        future.cancel()
                    pool.shutdown(wait=True, cancel_futures=True)
                    for future in futures:
                        if future.done() and not future.cancelled() and future.exception() is None:
                            kind, name, payload, _, _ = future.result()
                            # Payloads handed to an upload are cleaned by the upload pool below.
                            if kind == "ok" and name not in handed and payload.exists():
                                payload.unlink()
            for future in pending.values():
                wait([future])
                if errors:
                    raise errors[0]
            for name, future in pending.items():
                output[name] = future.result()
        finally:
            uploads.shutdown(wait=True, cancel_futures=True)
            for payload in handed.values():
                if payload.exists():
                    payload.unlink()

    # Read GaiaSource first so phot.parquet and K1 flags filter against the full GaiaSource scope.
    run_phase(source_items, collect_gaia=True)
    run_phase(other_items, collect_gaia=False)
    if gaia - phot_routed:
        raise ValueError(f"No indexed EpochPhotometry region for {min(gaia - phot_routed)}")
    receipt = stamp_g_edges(dict(version=1, index=index, status="READY", roster_sha256=roster_sha256(roster),
                                 files=output, reads=reads, attempt=attempt))
    if missing_flags:
        receipt["missing_flags"] = missing_flags
    return receipt


READ_MODES = ("whole", "rowgroup")


def check_read_modes(receipt, index):
    """Every shard output names how its original was read: whole, or the row-group indices and bytes read."""
    reads = receipt.get("reads")
    if not isinstance(reads, dict) or reads.keys() != receipt["files"].keys():
        raise ValueError(f"Missing or extra read modes in shard {index}")
    for name, read in reads.items():
        groups = read.get("row_groups") if isinstance(read, dict) else None
        if (not isinstance(read, dict) or read.get("mode") not in READ_MODES
                or type(read.get("bytes_read")) is not int or read["bytes_read"] < 0
                or (read["mode"] == "whole") != (groups is None)
                or groups is not None and (not isinstance(groups, list) or any(
                    type(g) is not int or g < 0 for g in groups) or groups != sorted(set(groups)))):
            raise ValueError(f"Invalid read mode for shard output {index}/{name}")


def check_receipts(receipts, *, count, roster_digest, run_id, require_all=True):
    by_index = {}
    for receipt in receipts:
        if not isinstance(receipt, dict):
            raise ValueError("Invalid shard receipt")
        index = receipt.get("index")
        if type(index) is not int or not 0 <= index < count:
            raise ValueError("Unexpected shard index")
        if index in by_index:
            raise ValueError(f"Duplicate shard {index}")
        if receipt.get("status") != "READY":
            raise ValueError(f"Failed shard {index}")
        if receipt.get("roster_sha256") != roster_digest:
            raise ValueError(f"Shard {index} belongs to another roster")
        if type(receipt.get("version")) is not int or receipt["version"] != 1 or not isinstance(
                receipt.get("files"), dict):
            raise ValueError(f"Invalid receipt for shard {index}")
        require_g_edges(receipt)
        missing_flags = receipt.get("missing_flags", {})
        if (not isinstance(missing_flags, dict) or set(missing_flags) & receipt["files"].keys()
                or any(not isinstance(reason, str) or not reason.strip() for reason in missing_flags.values())):
            raise ValueError(f"Invalid missing flag projections in shard {index}")
        check_read_modes(receipt, index)
        prefix = attempt_prefix(shard_prefix(run_id, index), receipt.get("attempt"))
        pins = {name: InputRef.from_record(record, f"shard output {index}/{name}")
                for name, record in receipt["files"].items()}
        for name, pin in pins.items():
            if pin.object != f"{prefix}/{name}":
                raise ValueError(f"Unexpected shard output path {pin.object}")
        by_index[index] = pins
    if require_all:
        if missing := sorted(set(range(count)) - by_index.keys()):
            raise ValueError(f"Missing shards: {missing}")
    return by_index


def merge_shards(builder, roster, receipts, run_id, *, io_workers=GCS_IO_WORKERS):
    """Verify and reassemble original-file projections for the shared build."""
    receipts = tuple(receipts)
    by_index = check_receipts(receipts, count=len(roster["shards"]), roster_digest=roster_sha256(roster), run_id=run_id)
    unavailable = {(receipt["index"], name): reason for receipt in receipts
                   for name, reason in receipt.get("missing_flags", {}).items()}
    read_modes = {(receipt["index"], name): read for receipt in receipts for name, read in receipt["reads"].items()}
    files = defaultdict(list)
    for shard in roster["shards"]:
        index = shard["index"]
        allowed = set()
        for name, route, entry in route_files(shard):
            allowed.add(name)
            files[route["name"]].append((route["region"], entry["object"], index, name, route["ids"],
                                         entry["md5"], entry["bytes"]))
        if by_index[index].keys() - allowed:
            raise ValueError(f"Unexpected shard output in shard {index}")
    consumed = set()

    def bulk(name, ids):
        flags = name == inputs.K1_FLAGS
        tables, parents, covered, missing_originals, work_items = [], [], set(), [], []
        routes = sorted(files[name])
        if flags:
            # Sparse coverage alone cannot tell an unrouted ID from an omitted route.
            # Reconcile the mask routes against the same pinned official indexes.
            prefix, indexed = builder.indexes(inputs.K1_FLAGS_PRODUCT)
            routed = indexed_regions(inputs.K1_FLAGS_PRODUCT, indexed, ids, sparse=True)
            expected = [(region, f"{prefix}/{entry.path}", entry.md5, entry.size, wanted)
                        for region, wanted in sorted(routed.items()) for entry in indexed[region]]
            actual = [(region, key, md5, size, wanted) for region, key, _, _, selected, md5, size in routes
                      if (wanted := ids.intersection(selected))]
            if actual != expected:
                raise ValueError("K1 flag routes do not match the pinned official ESA indexes")
            if not expected:
                raise Missing(f"No matching {inputs.K1_FLAGS_PRODUCT} indexed regions for the reviewed pool")
        # Match the original region/sector order before permissive schema promotion,
        # then let Builder save in its canonical int64 source_id and transit_id order.
        for _, key, index, name_in_shard, selected, md5, size in routes:
            wanted = ids.intersection(selected)
            if not wanted:
                continue
            covered.update(wanted)
            part = index, name_in_shard
            if flags and part in unavailable:
                missing_originals.append(unavailable.pop(part))
                continue
            pin = by_index[index].get(name_in_shard)
            if pin is None:
                raise ValueError(f"Missing shard output {index}/{name_in_shard}")
            work_items.append((key, index, name_in_shard, wanted, md5, size, pin, part))

        def load_part(item):
            _, index, name_in_shard, wanted, _, _, pin, _ = item
            with builder.open(pin) as path, path.open("rb") as stream:
                try:
                    with pa.ipc.open_file(stream) as reader:
                        table = reader.read_all()
                except pa.ArrowException as exc:
                    raise ValueError(f"Invalid Arrow IPC in shard output {index}/{name_in_shard}: {exc}") from exc
            if table.column_names.count("source_id") != 1:
                raise ValueError(f"Shard output {index}/{name_in_shard} must have exactly one source_id column")
            if missing := set(COLUMNS[name]) - set(table.column_names):
                raise ValueError(f"Shard output {index}/{name_in_shard} is missing columns: {', '.join(sorted(missing))}")
            column = table["source_id"]
            if column.type != pa.int64() or set(column.to_pylist()) - wanted:
                raise ValueError(f"Shard {index} contains rows outside its assigned IDs")
            if flags and (table.column_names.count("transit_id") != 1 or table["transit_id"].type != pa.int64()):
                raise ValueError(f"Shard output {index}/{name_in_shard} must have exactly one int64 transit_id column")
            return table

        loaded = _map_io(load_part, work_items, io_workers)
        for (key, _, _, _, md5, size, _, part), table in zip(work_items, loaded, strict=True):
            upstream = builder.indexed_pin(key, size)
            builder.read_pins[key] = upstream
            read = read_modes[part]
            if read["mode"] == "whole":
                builder.bytes_read[key] += upstream.bytes
            else:
                builder.pinned_unhashed_bytes[key] += read["bytes_read"]
            builder.read_modes[key] = read
            parents.append(upstream.parent(md5))
            tables.append(add_origins(table, upstream, md5))
            consumed.add(part)
        if missing_originals:
            raise Missing(missing_originals[0])
        if not flags and ids - covered:
            raise ValueError(f"No indexed {inputs.ESA_PRODUCTS[name]} region for {min(ids - covered)}")
        return pa.concat_tables(tables, promote_options="permissive"), parents

    ids = set()
    excluded = set(roster["excluded"])
    for shard in roster["shards"]:
        assigned = set(shard["ids"])
        if len(assigned) != len(shard["ids"]) or (ids | excluded) & assigned:
            raise ValueError("Repeated or excluded source in shard roster")
        ids.update(assigned)
    builder.bulk = bulk
    # Keep literature and other shared inputs on the same pinned build path
    # as a single worker. Only the ESA bulk projections come from shards.
    builder.run(selection=(ids, excluded))
    if unavailable or consumed != {(index, name) for index, records in by_index.items() for name in records}:
        raise ValueError("Shard outputs do not match the pinned routing and usable Gaia sources")
    return builder


def _verify_attach_base_request(builder, base_context):
    """Verify the pinned base request against its SHA-256 and require identical non-archive objects and assets."""
    base_req_ref = DigestRef.from_parent(base_context.get("request"), "base run request")
    if not base_req_ref.object.startswith(REQUESTS):
        raise ValueError(f"Base run request must live under {REQUESTS}: {base_req_ref.object}")
    with builder.read(base_req_ref) as path:
        base_req_raw = path.read_bytes()
    if len(base_req_raw) > REQUEST_LIMIT or hashlib.sha256(base_req_raw).hexdigest() != base_req_ref.sha256:
        raise ValueError(f"Pinned size limit or SHA-256 mismatch for {base_req_ref.object}")
    with builder._io_lock:
        builder.read_pins[base_req_ref.object] = base_req_ref
        builder.bytes_read[base_req_ref.object] += len(base_req_raw)
    base_spec = request(base_req_raw, builder.frozen)
    if base_spec["archives"]:
        first = sorted(base_spec["archives"])[0]
        raise ValueError(f"Base request must not declare archives: {first}")
    for role in sorted(base_spec["assets"].keys() | builder.spec["assets"].keys()):
        if base_spec["assets"].get(role) != builder.spec["assets"].get(role):
            raise ValueError(f"Base request asset differs from attach-archives request: {role}")
    archive_objects = set()
    for survey, group in sorted(builder.spec["archives"].items()):
        archive_objects.update(group.values())
        inv_pin = builder.pin(group["inventory"])
        with builder.read(inv_pin) as path:
            inv_record = plan.json_object(path.read_bytes())
        partition_keys = inv_record.get("partitions")
        if (not isinstance(partition_keys, list) or not partition_keys
                or any(not isinstance(key, str) or not key.startswith(f"v1_release/archival/{survey}/")
                       or key in group.values() for key in partition_keys)
                or len(set(partition_keys)) != len(partition_keys)):
            raise ValueError(f"Inventory does not attest a complete {survey} public partition projection")
        archive_objects.update(partition_keys)
    attach_objects = {
        key: pin for key, pin in builder.spec["objects"].items()
        if key not in archive_objects or key in base_spec["objects"]
    }
    for key in sorted(base_spec["objects"].keys() | attach_objects.keys()):
        if base_spec["objects"].get(key) != attach_objects.get(key):
            raise ValueError(f"Base request object differs from attach-archives request: {key}")


def attach_archives(builder, base_manifest_pin, base_report_pin, *, expected_code_sha):
    """Reuse a verified base run by SHA-256 and code_sha, projecting only archives."""
    if not isinstance(expected_code_sha, str) or not CODE_SHA.fullmatch(expected_code_sha):
        raise ValueError("attach-archives requires a pinned worker code_sha")
    if not isinstance(base_manifest_pin, InputRef) or not isinstance(base_report_pin, InputRef):
        raise ValueError("attach-archives requires pinned base manifest and build report references")
    base_folder, _, manifest_name = base_manifest_pin.object.rpartition("/")
    report_folder, _, report_name = base_report_pin.object.rpartition("/")
    base_run = base_folder.removeprefix(ROOT + "/")
    if (manifest_name != inputs.MANIFEST or report_name != REPORT or base_folder != report_folder
            or not base_folder.startswith(ROOT + "/") or not RUN_ID.fullmatch(base_run)):
        raise ValueError("Base run manifest and build report must come from the same calibration input run")
    with builder.open(base_manifest_pin) as path:
        base_manifest = plan.json_object(path.read_bytes())
    with builder.open(base_report_pin) as path:
        base_report = plan.json_object(path.read_bytes())
    require_g_edges(base_manifest)
    require_g_edges(base_report)
    if (type(base_manifest.get("version")) is not int or base_manifest["version"] != 3
            or type(base_report.get("version")) is not int or base_report["version"] != 1):
        raise ValueError("Unsupported base manifest or build report version")
    if base_report.get("input_manifest_sha256") != base_manifest_pin.sha256:
        raise ValueError("Base build report does not match the pinned base manifest SHA-256")
    if base_report.get("plan_sha256") != builder.frozen.sha256 or base_report.get("seed") != builder.frozen.design["seed"]:
        raise ValueError("Base run plan_sha256 or seed differs from the frozen calibration plan")
    base_context = base_report.get("context")
    if not isinstance(base_context, dict) or base_context.get("code_sha") != expected_code_sha:
        raise ValueError("Base run code_sha does not match current worker code_sha")
    base_files = base_manifest.get("files")
    report_files = base_report.get("files")
    base_upstream = base_report.get("upstream_reads")
    if not (isinstance(base_files, dict) and isinstance(report_files, dict) and isinstance(base_upstream, dict)):
        raise ValueError("Base manifest or build report is missing files or upstream_reads")
    archive_names = {name for survey in builder.frozen.design["surveys"] for name in inputs.archive_files(survey)}
    allowed_base = {*inputs.BASE_FILES, "candidates.parquet", *inputs.K1_REQUIRED, inputs.K1_FLAGS, inputs.EXTINCTION}
    if not (inputs.BASE_FILES | {"candidates.parquet", inputs.CAMPAIGN_EXCLUSION}) <= base_files.keys():
        raise ValueError("Base manifest is missing required base calibration files")
    if archive_names & base_files.keys() or base_files.keys() - allowed_base:
        raise ValueError("Base manifest contains unexpected or pre-existing archive files")
    if ("k1_gfov_errors" in builder.spec["assets"]) != (inputs.K1_ERRORS in base_files):
        raise ValueError("Base run K1 error table availability differs from the attach-archives request")
    if ("extinction" in builder.spec["assets"]) != (inputs.EXTINCTION in base_files):
        raise ValueError("Base run extinction curve availability differs from the attach-archives request")
    pool_pin = builder.role("pool")
    receipt_pin = builder.pin(f"{pool_pin.object}.receipt.json")
    post_ka_upstream = (base_report.get("pool_receipt_post_ka") or {}).get("upstream")
    if not isinstance(post_ka_upstream, list) or pool_pin.parent() not in post_ka_upstream:
        raise ValueError(f"Base run pool pin mismatch for {pool_pin.object}")
    if pool_pin.object in base_upstream and base_upstream[pool_pin.object] != pool_pin.parent():
        raise ValueError(f"Base run upstream pin mismatch for {pool_pin.object}")
    required_pins = [
        receipt_pin,
        builder.role("candidates"),
        builder.pin(CAMPAIGN),
        *(builder.role(role) for role in sorted(builder.spec["assets"]) if role not in ("pool", "candidates")),
    ]
    for pin in required_pins:
        if base_upstream.get(pin.object) != pin.parent():
            raise ValueError(f"Base run upstream pin mismatch for {pin.object}")
    shard_prefix_base = f"{base_folder}/shards/"
    for key, record in base_upstream.items():
        if key.startswith(shard_prefix_base):
            continue
        pin = builder.spec["objects"].get(key)
        if pin is None or pin.parent() != record:
            raise ValueError(f"Base run upstream object {key} differs from the attach-archives request")
    _verify_attach_base_request(builder, base_context)
    for name, rec in sorted(base_files.items()):
        if (not isinstance(rec, dict) or not {"object", "generation", "bytes", "sha256", "upstream"} <= rec.keys()
                or not isinstance(rec["upstream"], list) or not rec["upstream"]):
            raise ValueError(f"Invalid base manifest file entry for {name}")
        pin = InputRef(rec["object"], rec["generation"], rec["bytes"], rec["sha256"])
        if pin.object != f"{base_folder}/{name}":
            raise ValueError(f"Base manifest file {name} points outside the pinned base run")
        rep_rec = report_files.get(name)
        if not isinstance(rep_rec, dict) or any(rep_rec.get(k) != rec[k] for k in ("bytes", "generation", "sha256")):
            raise ValueError(f"Base build report disagrees with base manifest for {name}")
        with builder.open(pin) as src:
            dst = builder.work / name
            with src.open("rb") as inp, dst.open("xb") as out:
                shutil.copyfileobj(inp, out)
        copied = hashes(dst)
        if copied["bytes"] != pin.bytes or copied["sha256"] != pin.sha256:
            raise ValueError(f"Copied base file failed SHA-256 verification: {name}")
        builder.parents[name] = [dict(parent) for parent in rec["upstream"]]
    selection = builder.screen(copy=False)
    if selection is None:
        raise Missing("A complete exclusion roster and reviewed pool are required")
    ids, excluded = selection
    if len(ids) != base_report.get("pool_size") or not 0 < len(ids) <= _staging_pool_limit(builder, len(ids)):
        raise ValueError("Screened pool size differs from the base run")
    builder.pool_size = len(ids)
    gaia = inputs.unique(inputs.rows(builder.work / "sources.parquet", inputs.SOURCE))
    gaia = {sid: row for sid, row in gaia.items() if in_design_range(row["phot_g_mean_mag"])}
    if not set(gaia) <= ids or set(gaia) & excluded:
        raise ValueError("Base sources.parquet contains IDs outside the screened pool")
    raw_profile = base_report.get("control_g_bin_counts")
    builder.profile = {int(k): v for k, v in raw_profile.items()} if isinstance(raw_profile, dict) else {}
    builder.literature_status = base_manifest["literature_status"]
    builder.literature_catalogues_missing = base_manifest["literature_catalogues_missing"]
    builder.literature_kepler_source = base_report.get("literature_kepler_source")
    builder.ztf_truth_merge = base_report.get("literature_ztf_width_merge")
    builder.dza_targets = dict(base_report.get("dza_source_counts") or {})
    builder.dza_usage = base_report.get("dza")
    for key, value in (base_report.get("transit_coverage") or {}).items():
        if not key.startswith("KA/"):
            builder.coverage[key] = value
    for key, entry in (base_report.get("missing") or {}).items():
        if key.startswith("KA/") or key in archive_names:
            continue
        if isinstance(entry, dict) and isinstance(entry.get("reason"), str):
            builder.missing[key] = entry["reason"]
    for survey in builder.frozen.design["surveys"]:
        if (reason := inputs.ka_reason(survey)) is not None:
            builder.missing[f"KA/{survey}"] = reason
        elif gaia:
            builder.capture(f"KA/{survey}", builder.arc, survey, set(gaia), excluded)
        else:
            builder.missing[f"KA/{survey}"] = "No verified usable GaiaSource scope"
        if survey not in builder.archives:
            builder.archives[survey] = "NOT_RUN"
            builder.missing.setdefault(f"KA/{survey}", "No complete staged control group")
            for name in inputs.archive_files(survey):
                builder.missing[name] = builder.missing[f"KA/{survey}"]
    builder.missing.setdefault("KA/atlas", "Owner permission does not cover forced photometry of controls")
    if "k1_gfov_errors" in builder.spec["assets"]:
        builder.missing["phot.parquet:dpac_k024_flux"] = evaluate.K1_LEGACY_UNAVAILABLE
    return builder


def publish_meta_handoff(builder, run_id, create, *, context=None):
    """Publish screened sources.parquet, literature.parquet and meta_build_report.json early for ZKA overlap."""
    if not RUN_ID.fullmatch(run_id):
        raise ValueError("Use a fresh single-component run ID")
    require_g_edges(builder.frozen.design)
    selection = builder.screen(copy=False)
    if selection is None:
        raise Missing("A complete exclusion roster and reviewed pool are required")
    ids, _ = selection
    if not 0 < len(ids) <= (limit := _staging_pool_limit(builder, len(ids))):
        raise ValueError(f"Use a nonempty screened source pool of at most {limit} IDs")
    builder.pool_size = len(ids)
    asset = builder.capture("sources.parquet", builder.esa_table, "sources.parquet", ids)
    if asset is None:
        raise Missing(builder.missing.get("sources.parquet", "Unable to project sources.parquet for meta-handoff"))
    builder.save("sources.parquet", *asset, ("source_id",))
    builder.capture("literature.parquet", builder.literature, ids)
    if "literature.parquet" not in builder.parents:
        raise Missing(builder.missing.get("literature.parquet", "Unable to project literature.parquet for meta-handoff"))
    prefix = f"{ROOT}/{run_id}"
    checks = {}
    for name in ("sources.parquet", "literature.parquet"):
        path = builder.work / name
        sums = hashes(path)
        key = f"{prefix}/{name}"
        generation = create(f"{inputs.BUCKET}/{key}", path, sums)
        inputs.object_url(key, generation)
        checks[name] = dict(sums, generation=generation)
    report = stamp_g_edges(dict(
        version=1,
        status=META_HANDOFF_STATUS,
        plan_sha256=builder.frozen.sha256,
        seed=builder.frozen.design["seed"],
        owner_approval=builder.spec["owner_approval"],
        pool_size=builder.pool_size,
        upstream_reads={key: p.parent() for key, p in builder.read_pins.items()},
        files=checks,
        literature_catalogues_missing=builder.literature_catalogues_missing,
        literature_kepler_source=builder.literature_kepler_source,
        literature_status=builder.literature_status,
        literature_ztf_width_merge=builder.ztf_truth_merge,
        component_seconds=builder.component_seconds,
        written_utc=datetime.now(timezone.utc).isoformat(),
        context=context,
    ))
    report_path = builder.work / META_REPORT
    with report_path.open("xb") as stream:
        stream.write(json_bytes(report))
    report_sums = hashes(report_path)
    report_key = f"{prefix}/{META_REPORT}"
    report_gen = create(f"{inputs.BUCKET}/{report_key}", report_path, report_sums)
    inputs.object_url(report_key, report_gen)
    checks[META_REPORT] = dict(report_sums, generation=report_gen)
    return dict(report, published=checks)
