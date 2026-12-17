"""Dependency-light calibration receipt validation and artefact test row reader."""

if __name__ == "__main__":
    from cat1.calibration_receipt import main

    raise SystemExit(main())

import argparse
from collections import Counter
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
import hashlib
import json
import math
from numbers import Integral, Real
from pathlib import Path
import re
import stat
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import config as cfg, tier_evidence
from .calibration import K1_PROPOSAL_SHA256, K1_PROPOSED_CHOICES
from .calibration.scope import (
    KEActivity, TEST_RESULT_STATUSES, _validate_calibrated_bins, require_g_edges, valid_activity, valid_test_result,
)


PASSED, FAILED, NOT_TESTABLE = cfg.PASSED, cfg.FAILED, cfg.NOT_TESTABLE
RESULTS = tuple(status for status in TEST_RESULT_STATUSES if status != cfg.NOT_CALIBRATED)
G_COVERAGE_TESTS = ("K4", "K5", "K6")
TEST_NAMES = ("scan_angle", "neighbour", "moving_object", "time_cluster", "af_coherence", "bp_rp")
TEST_FIELDS = ("source_id", "test_number", "test_name", "result", "reason")
HALF_TURN_DEG = 180
AF_CCD_COUNT_PAIR_SIZE = 2

# Rule 28: Bulk-only light-curve origin allowlist for candidate science photometry
# (docs/PREREGISTRATION.md:538-539 "Candidate photometry, fields, source and epoch astrometry,
# and AF may only use complete, checksum-verified ESA bucket inputs."; cat1/events.py:713,815
# origin tokens "bucket" and "esa_bulk"; docs/design/TIER_PIPELINE_DESIGN.md s2.2-2.3).
# No external literature source found for these repository origin tokens (checked 2026-12-08:
# docs/PREREGISTRATION.md, docs/CALIBRATION_PLAN.md, cat1/events.py); pipeline provenance
# labels chosen after seeing DR4 staging layout.
BULK_LIGHTCURVE_ORIGINS = frozenset({"bucket", "esa_bulk"})

CALIBRATION_RECEIPT = Path("calibration/artefact_thresholds.json")
CALIBRATION_PIN = CALIBRATION_RECEIPT.with_name("pin.json")

# Rule 28: Append-safe photometry batch ledger and stage-to-stage provenance paths
# (docs/design/TIER_PIPELINE_DESIGN.md s2.3; docs/PREREGISTRATION.md:538-539).
# No external literature source found for these pipeline manifest filenames/keys (checked
# 2026-12-08: docs/PREREGISTRATION.md, docs/CALIBRATION_PLAN.md); operational provenance
# schema chosen after seeing DR4 rebuild staging layout.
PHOT_BATCHES = "phot_batches.jsonl"
DEFAULT_SCAN_GROUP_D = tier_evidence.scan_indices.__defaults__[0]
EVENT_OUTPUT_NAMES = ("lightcurve", "marked", "sources")
TEST_OUTPUT_NAMES = ("tests", "scans")
STAGE1_INPUT_PATHS = {
    "candidates": "candidates/candidates.parquet",
    "esa_phot": "esa/phot.parquet",
    "esa_phot_batches": f"esa/{PHOT_BATCHES}",
    "esa_ast": "esa/ast.parquet",
    "esa_af": "esa/af.parquet",
    "esa_source": "esa/source.parquet",
    "esa_source_astrometry": "esa/source_astrometry.parquet",
    "esa_gaia_gap": "esa/gaia_gap.parquet",
}
STAGE2_INPUT_PATHS = {
    "events_lightcurve": f"events/{EVENT_OUTPUT_NAMES[0]}.parquet",
    "events_marked": f"events/{EVENT_OUTPUT_NAMES[1]}.parquet",
    "events_sources": f"events/{EVENT_OUTPUT_NAMES[2]}.parquet",
    "events_summary": "events/summary.json",
    "esa_ast": "esa/ast.parquet",
    "esa_af": "esa/af.parquet",
    "esa_field": "esa/field.parquet",
    "esa_source": "esa/source.parquet",
    "esa_gaia_gap": "esa/gaia_gap.parquet",
    "esa_log": "esa/log.parquet",
    "esa_spurious_signal": "esa/spurious_signal.parquet",
    "esa_all_source_photometry": "esa/all_source_photometry.parquet",
    "esa_xpc": "esa/xpc.parquet",
    "moving": "moving/moving.parquet",
    "scan_law_validation": "scan_law/validation.json",
    "scan_law_angles": "scan_law/angles.parquet",
    "test4_reference": "candidates/test4_reference.parquet",
}
STAGE2_GAP_KEYS = frozenset({"esa_gaia_gap", "esa_log", "test4_reference"})
STAGE2_COMPARISON_INPUT_PATHS = {
    "comparison_candidates": "candidates/candidates.parquet",
    "comparison_events_lightcurve": f"events/{EVENT_OUTPUT_NAMES[0]}.parquet",
    "comparison_events_marked": f"events/{EVENT_OUTPUT_NAMES[1]}.parquet",
    "comparison_events_sources": f"events/{EVENT_OUTPUT_NAMES[2]}.parquet",
    "comparison_esa_source": "esa/source.parquet",
    "comparison_esa_af": "esa/af.parquet",
}
STAGE2_REQUIRED_COMPARISON_KEYS = frozenset({
    "comparison_candidates",
    "comparison_events_lightcurve",
    "comparison_events_marked",
    "comparison_events_sources",
})
STAGE2_EXTRA_DIGEST_KEYS = frozenset({"test4_wide"})
STAGE2_REQUIRED_DIGEST_KEYS = (frozenset(STAGE2_INPUT_PATHS) - {"scan_law_angles"}) | STAGE2_EXTRA_DIGEST_KEYS
_HEX64 = re.compile(r"[a-f0-9]{64}")
_HEX32 = re.compile(r"[a-f0-9]{32}")
_BATCH_KEYS = frozenset({
    "batch_index", "writer", "origin", "prev_phot_parquet_sha256", "post_phot_parquet_sha256", "sources",
})
_BATCH_SOURCE_KEYS = frozenset({"row_count", "source_phot_sha256", "origin_file_md5", "origin_file_ref"})
_CORE_STAGE3_KEYS = frozenset({
    "events_lightcurve", "events_marked", "events_sources", "events_summary",
})


def _positive_finite(value):
    return math.isfinite(value) and value > 0


def validate_k6_sigma(value):
    if type(value) not in (int, float) or not _positive_finite(value):
        raise ValueError("Invalid K6 pass sigma.")


def valid_af_threshold(value):
    return isinstance(value, Real) and not isinstance(value, bool) and _positive_finite(value)


@dataclass(frozen=True)
class K1Thresholds:
    min_baseline: int = cfg.ANGLE_MIN_BASELINE
    group_deg: float = cfg.ANGLE_GROUP_DEG
    min_groups: int = cfg.ANGLE_MIN_GROUPS
    near_deg: float = cfg.ANGLE_NEAR_DEG
    f_p: float = cfg.ANGLE_F_P

    def __post_init__(self):
        if (type(self.min_baseline) is not int or self.min_baseline not in cfg.ANGLE_BASELINE_OPTIONS
                or type(self.min_groups) is not int or self.min_groups < 1
                or any(type(value) not in (int, float) for value in (self.group_deg, self.near_deg, self.f_p))
                or not 0 < self.group_deg <= HALF_TURN_DEG
                or not 0 < self.near_deg <= HALF_TURN_DEG / 2
                or not 0 < self.f_p < 1):
            raise ValueError("Invalid K1 thresholds.")


@dataclass(frozen=True)
class AFRule:
    """K5 settings. A missing scatter ceiling means report the ratio without a verdict."""

    min_ccds: tuple = cfg.AF_MIN_CCDS
    sigma: float = cfg.AF_DEPTH_SIGMA
    min_consensus: float = cfg.AF_MIN_CONSENSUS
    max_scatter_ratio: float | None = cfg.AF_MAX_SCATTER_RATIO

    def __post_init__(self):
        if (not isinstance(self.min_ccds, tuple) or len(self.min_ccds) != AF_CCD_COUNT_PAIR_SIZE or
                not all(isinstance(n, Integral) and not isinstance(n, bool) and n > 0 for n in self.min_ccds)):
            raise ValueError("AF min_ccds must be a pair of positive integers.")
        if not valid_af_threshold(self.sigma):
            raise ValueError("AF sigma must be finite and positive.")
        if not valid_af_threshold(self.min_consensus) or self.min_consensus > 1:
            raise ValueError("AF min_consensus must be in (0, 1].")
        if self.max_scatter_ratio is not None and not valid_af_threshold(self.max_scatter_ratio):
            raise ValueError("AF max_scatter_ratio must be finite and positive when set.")


def k5_receipt_rule(record, *, max_g):
    """Validate the selected K5 settings and recompute every pass gate from counts."""
    if (not isinstance(record, dict) or set(record) != {"calibration", "max_g", "settings", "outcome_counts", "g_edges"}
            or record["calibration"] != "K5" or record["max_g"] != max_g):
        raise ValueError("Invalid K5 receipt.")
    require_g_edges(record)
    settings = record["settings"]
    if (not isinstance(settings, dict) or set(settings) != asdict(AFRule()).keys()
            or settings["min_ccds"] not in (list(cfg.AF_MIN_CCDS), list(cfg.AF_MIN_CCDS_ALTERNATIVE))
            or not valid_af_threshold(settings["max_scatter_ratio"])):
        raise ValueError("Invalid K5 receipt settings.")
    rule = AFRule(**(settings | {"min_ccds": tuple(settings["min_ccds"])}))
    counts = record["outcome_counts"]
    cohorts = ("real", "injected", "artefact", "null")
    if not isinstance(counts, dict) or set(counts) != set(cohorts):
        raise ValueError("Invalid K5 receipt cohorts.")
    for name in cohorts:
        row = counts[name]
        minimum = cfg.K5_MIN_NULL_N if name == "null" else cfg.K5_MIN_SIGNAL_ARTEFACT_N
        if (not isinstance(row, dict) or set(row) - set(RESULTS)
                or any(type(n) is not int or n < 0 for n in row.values()) or sum(row.values()) < minimum):
            raise ValueError("Invalid K5 receipt counts.")
    signal = Counter(counts["real"]) + Counter(counts["injected"])
    artefacts, null = map(Counter, (counts["artefact"], counts["null"]))
    if (signal[PASSED] / signal.total() < cfg.K5_MIN_SIGNAL_RECOVERY
            or (artefacts[PASSED] + artefacts[NOT_TESTABLE]) / artefacts.total() > cfg.K5_MAX_ARTEFACT_LEAKAGE
            or (null[FAILED] + null[NOT_TESTABLE]) / null.total() > cfg.K5_MAX_NULL_FALSE_FLAGS):
        raise ValueError("K5 receipt does not pass its control gates.")
    return rule


@dataclass(frozen=True)
class Calibration:
    # None is pending. False drops 1B altogether. True enables a calibrated 1B.
    dpac_reproduced: bool | None = None
    k1: K1Thresholds | None = None
    bprp_pass_sigma: float | None = None
    k5: AFRule | None = None
    proposal_sha256: str | None = None
    proposed_choices: tuple[str, ...] | None = None
    g_coverage: dict | None = None
    g_edges: tuple[float, ...] | None = None

    # Separate receipt families use the same effective activity contract. These
    # fields are not part of the artefact_thresholds.json wire format.
    ka: dict | None = field(default=None, kw_only=True)
    ke: KEActivity | None = field(default=None, kw_only=True)
    calibrated_bins: Mapping | None = field(default=None, kw_only=True)

    def __post_init__(self):
        if self.ke is not None and not valid_activity(self.ke):
            raise ValueError("KE calibration requires admitted activity.")
        if self.ka is not None:
            require_g_edges(self.ka)
        if self.calibrated_bins is not None:
            if not isinstance(self.calibrated_bins, Mapping) or set(self.calibrated_bins) - {"K1", "K4", "K5", "K6"}:
                raise ValueError("Invalid calibrated_bins mapping.")
            edges = self.g_edges if self.g_edges is not None else cfg.CALIBRATION_G_EDGES
            for key, bins in self.calibrated_bins.items():
                validated = _validate_calibrated_bins(bins, edges)
                if key == "K1" and validated and self.dpac_reproduced is not True:
                    raise ValueError("Non-enabled K1 cannot declare calibrated bins.")
        if (self.dpac_reproduced is not None and type(self.dpac_reproduced) is not bool
                or (self.dpac_reproduced is True) != (self.k1 is not None)):
            raise ValueError("K1 thresholds require a positive DPAC reproduction verdict.")
        if self.bprp_pass_sigma is not None:
            validate_k6_sigma(self.bprp_pass_sigma)
        if self.k5 is not None and (not isinstance(self.k5, AFRule)
                                    or not valid_af_threshold(self.k5.max_scatter_ratio)):
            raise ValueError("Invalid calibrated K5 settings.")
        if self.dpac_reproduced is None:
            if self.proposal_sha256 is not None or self.proposed_choices is not None:
                raise ValueError("Published K1 provenance requires a verdict.")
        elif self.proposal_sha256 != K1_PROPOSAL_SHA256 or self.proposed_choices != K1_PROPOSED_CHOICES:
            raise ValueError("Published K1 provenance must match the pinned proposal SHA-256 and proposed choices.")
        if self.g_coverage is not None:
            try:
                require_g_edges({"g_edges": self.g_edges})
            except ValueError as exc:
                raise ValueError("Invalid calibration G edges.") from exc
            if (not isinstance(self.g_coverage, dict) or set(self.g_coverage) != set(G_COVERAGE_TESTS)
                    or any(v is not None and (type(v) not in (int, float)
                                              or not self.g_edges[0] < v <= self.g_edges[-1])
                           for v in self.g_coverage.values())):
                raise ValueError("Invalid K4/K5/K6 calibration G coverage.")
        elif self.g_edges is not None:
            raise ValueError("Calibration G edges require g_coverage.")
        for test, setting in (("K5", self.k5), ("K6", self.bprp_pass_sigma)):
            if setting is not None and (self.g_coverage is None or self.g_coverage[test] is None):
                raise ValueError(f"{test} settings require a numeric g_coverage limit.")


def parse_calibration(content):
    settings = json.loads(content)
    if not isinstance(settings, dict):
        raise ValueError("Calibration settings must be a JSON object.")
    if unknown := settings.keys() - (asdict(Calibration()).keys() - {"ka", "ke", "calibrated_bins"}):
        raise ValueError(f"Unknown calibration settings: {', '.join(sorted(unknown))}")
    if not isinstance(settings.get("g_coverage"), dict):
        raise ValueError("Calibration receipt requires an explicit g_coverage object.")
    settings["g_edges"] = require_g_edges(settings)
    if settings.get("k1") is not None:
        if not isinstance(settings["k1"], dict):
            raise ValueError("K1 thresholds must be a JSON object.")
        if settings["k1"].keys() != asdict(K1Thresholds()).keys():
            raise ValueError("Provide every calibrated K1 threshold explicitly.")
        settings["k1"] = K1Thresholds(**settings["k1"])
    if settings.get("k5") is not None:
        settings["k5"] = k5_receipt_rule(settings["k5"], max_g=settings["g_edges"][-1])
    if "proposal_sha256" in settings or "proposed_choices" in settings:
        if settings.get("proposal_sha256") is None or not isinstance(settings.get("proposed_choices"), list):
            raise ValueError("Published K1 provenance requires a proposal SHA-256 and proposed choices.")
        settings["proposed_choices"] = tuple(settings["proposed_choices"])
    return Calibration(**settings)


def load_per_bin_calibrated_bins(per_bin, *, g_edges=cfg.CALIBRATION_G_EDGES):
    """Parse and validate calibrated_bins from a per_bin.json path, bytes, or mapping (fail closed)."""
    edges = require_g_edges({"g_edges": g_edges})
    if isinstance(per_bin, Mapping):
        obj = per_bin
    else:
        if isinstance(per_bin, Path):
            if per_bin.is_symlink() or not per_bin.is_file():
                raise ValueError(f"Per-bin receipt must be an existing regular file: {per_bin}")
            raw_bytes = per_bin.read_bytes()
        elif isinstance(per_bin, (bytes, bytearray)):
            raw_bytes = bytes(per_bin)
        elif isinstance(per_bin, str):
            raw_bytes = per_bin.encode("utf-8")
        else:
            raise ValueError(f"Unsupported per_bin input type: {type(per_bin).__name__}")
        def unique(pairs):
            out = {}
            for k, v in pairs:
                if k in out:
                    raise ValueError(f"Duplicate JSON key in per-bin receipt: {k!r}")
                out[k] = v
            return out
        try:
            obj = json.loads(
                raw_bytes.decode("utf-8"),
                object_pairs_hook=unique,
                parse_constant=lambda v: (_ for _ in ()).throw(ValueError(f"Non-finite JSON in per-bin receipt: {v!r}")),
            )
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("Malformed JSON in per-bin receipt") from exc
        if not isinstance(obj, dict):
            raise ValueError("Per-bin receipt must be a JSON object")
    raw_bins = obj.get("calibrated_bins")
    if not isinstance(raw_bins, Mapping) or set(raw_bins) - {"K1", "K4", "K5", "K6"}:
        raise ValueError("Per-bin receipt requires a valid calibrated_bins mapping (K1/K4/K5/K6).")
    return {key: tuple(sorted(_validate_calibrated_bins(val, edges))) for key, val in raw_bins.items()}


def load_calibration(data, path=None):
    """Read settings for diagnostics. Production uses a verified receipt."""
    source = path if path is not None else Path(data) / CALIBRATION_RECEIPT
    return parse_calibration(source.read_bytes()) if path is not None or source.is_file() else Calibration()


def verify_calibration(content, digest):
    if not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ValueError("Calibration requires a lowercase SHA-256 pin.")
    if hashlib.sha256(content).hexdigest() != digest:
        raise ValueError("Calibration receipt SHA-256 mismatch.")
    return parse_calibration(content)


def read_calibration(data, *, expected=None):
    """Return production settings and the verified digest, or pending settings if neither file exists."""
    receipt, pin = (Path(data) / name for name in (CALIBRATION_RECEIPT, CALIBRATION_PIN))
    if all(not path.exists() and not path.is_symlink() for path in (receipt, pin)) and expected is None:
        return Calibration(), None
    if any(not path.is_file() or path.is_symlink() for path in (receipt, pin)) or receipt.parent.is_symlink():
        raise ValueError("Both the calibration receipt and its pin are required.")
    record = json.loads(pin.read_bytes())
    if (not isinstance(record, dict) or record.keys() != {"uri", "sha256"}
            or (record["uri"] is not None and not isinstance(record["uri"], str))):
        raise ValueError("Invalid calibration pin.")
    if expected is not None and record != expected:
        raise ValueError("Restored calibration pin does not match the requested receipt.")
    return verify_calibration(receipt.read_bytes(), record["sha256"]), record["sha256"]


def require_class_calibration(calibration, digest):
    """Reject pending settings before computing or publishing any rule-based class."""
    if digest is None or calibration.g_coverage is None:
        raise ValueError("Rule-based classes require a pinned calibration receipt with g_coverage.")


def install_calibration(data, content, digest, *, uri=None):
    """Validate before atomically installing the receipt and pin together."""
    verify_calibration(content, digest)
    pin = dict(uri=uri, sha256=digest)
    folder = Path(data) / CALIBRATION_RECEIPT.parent
    if folder.exists() or folder.is_symlink():
        read_calibration(data, expected=pin)
        return
    folder.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: folder
    with TemporaryDirectory(prefix=".calibration-", dir=folder.parent) as scratch:
        stage = Path(scratch) / folder.name
        stage.mkdir()
        (stage / CALIBRATION_RECEIPT.name).write_bytes(content)
        (stage / CALIBRATION_PIN.name).write_text(json.dumps(pin, sort_keys=True) + "\n", encoding="utf-8")
        stage.rename(folder)


def checked_regular_file(root, relative, label):
    """Return a regular file path or None if absent, checking from the root down."""
    relative = Path(relative)
    if relative.anchor or not relative.parts or ".." in relative.parts:
        raise ValueError(f"{label} requires a relative file path within its root: {relative}")
    current = Path(root)
    for part in (*relative.parts, None):
        try:
            mode = current.lstat().st_mode
        except FileNotFoundError:
            return None
        if stat.S_ISLNK(mode) or getattr(current, "is_junction", lambda: False)():
            raise ValueError(f"{label} must not be a symlink or junction: {current}")
        if part is None:
            if not stat.S_ISREG(mode):
                raise ValueError(f"{label} must be a regular file: {current}")
            return current
        if not stat.S_ISDIR(mode):
            raise ValueError(f"{label} path component must be a directory: {current}")
        current /= part


def check_test_calibration(data, digest, calibration):
    """Reject mixed test products. Legacy uncalibrated summaries did not record a pin."""
    path = checked_regular_file(data, "tests/summary.json", "Artefact test summary")
    summary = json.loads(path.read_bytes()) if path is not None else {}
    activity = {"af_active": calibration.k5 is not None, "k1_active": calibration.k1 is not None}
    # Legacy summaries may omit a record of inactivity, but never of activity.
    if (not isinstance(summary, dict) or summary.get("calibration_sha256") != digest
            or any(summary.get(name) is not active for name, active in activity.items()
                   if active or name in summary)):
        raise ValueError(f"Artefact test calibration differs from the verified receipt in {data}.")
    if digest is not None and summary.get("test2_rule") != cfg.TEST2_EPOCH_ASTROMETRY_RULE:
        raise ValueError(f"Artefact tests in {data} must be rebuilt with the finite paired epoch astrometry rule.")


def reject_nonfinite(value, context, field):
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"{context}, field {field}: non-finite float {value!r}")
    if isinstance(value, dict):
        for key, child in value.items():
            reject_nonfinite(child, context, f"{field}.{key}")
    elif isinstance(value, list):
        for index, child in enumerate(value):
            reject_nonfinite(child, context, f"{field}[{index}]")


def _json_text(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _read_test_rows(data):
    product = "tests/tests"
    path = Path(data) / f"{product}.parquet"
    schema = pq.read_schema(path)
    if len(set(schema.names)) != len(schema.names):
        raise ValueError(f"{product}: duplicate columns")
    expected = set(TEST_FIELDS)
    if missing := expected - set(schema.names):
        raise ValueError(f"{product}: missing columns {sorted(missing)}")
    for key in expected:
        actual = schema.field(key).type
        if key == "source_id":
            if actual != pa.int64():
                raise ValueError(f"{product}.{key}: expected {pa.int64()}, got {actual}")
        elif key == "test_number":
            if not pa.types.is_integer(actual):
                raise ValueError(f"{product}.{key}: expected {pa.int64()}, got {actual}")
        elif actual != pa.string():
            raise ValueError(f"{product}.{key}: expected {pa.string()}, got {actual}")
    return pq.read_table(path).to_pylist()


def _indexed(rows, fields, label):
    result = {}
    for row in rows:
        values = tuple(row[name] for name in fields)
        key = values[0] if len(values) == 1 else values
        if key in result:
            raise ValueError(f"{label}: duplicate key {key}")
        result[key] = row
    return result


def _same_keys(rows, expected, label):
    if set(rows) != set(expected):
        missing, extra = set(expected) - set(rows), set(rows) - set(expected)
        raise ValueError(f"{label}: missing {len(missing)} rows, {len(extra)} unexpected rows")


def _colour_receipt(receipt):
    """Constrain the comparison to the admitted A9 regime, never an inline receipt."""
    from . import tiers

    # Rule 28, chosen after seeing DR4 data. K16REG (a), 2026-12-13,
    # research/owner_answer_20261213a_h6arch_k16reg.txt, item 2, "beschreibende Farbregel",
    # SHA-256 bab0d7a9508fdc5dd779e889df0cf4293fdfc6a658001f9e328aacfd321149d8.
    # research/delegated_vote_20261212_rcpa.txt:14 "Test 1b stays pending".
    # calibration/__main__.py writes calibrated_bins and pooled_failed_tests separately.
    rec = tiers._require_admitted_receipt(receipt)
    if not rec.separate_scope_complete or not _is_hex64(rec.per_bin_sha256):
        raise ValueError("Comparison requires separate per-bin admission with explicit pooled failures")
    if rec.k1_state != "pending" or rec.calibration.k5 is not None:
        raise ValueError("Unsupported comparison regime for K1 or K5")
    return rec


def _colour_pins(receipt):
    # technical: identical keys in the summary and both Parquet footers bind
    # the exact producer inputs, including files with no scan rows.
    return {"calibration_sha256": receipt.base_calibration_sha256, "per_bin_sha256": receipt.per_bin_sha256}


def check_colour_producer(data, receipt, *, comparison_data=None):
    """Check both original input pins and all Stage 1 and Stage 2 digests."""
    from . import tiers

    rec = _colour_receipt(receipt)
    pins = _colour_pins(rec)
    path = checked_regular_file(data, "tests/summary.json", "comparison producer summary")
    if path is None:
        raise ValueError("Missing comparison producer summary")
    summary, summary_pin = tiers._parse_json_obj(path.read_bytes(), "comparison producer summary")
    if any(summary.get(name) != pin for name, pin in pins.items()):
        raise ValueError("Comparison producer and classifier used different calibration")
    evidence = check_pipeline_provenance(data, comparison_data=comparison_data)
    if (evidence["calibration_sha256"] != rec.base_calibration_sha256
            or evidence["tests_outputs"] != summary.get("output_digests")):
        raise ValueError("Comparison producer differs from verified pipeline provenance")
    for product in TEST_OUTPUT_NAMES:
        output = checked_regular_file(data, f"tests/{product}.parquet", product)
        if output is None:
            raise ValueError(f"Missing comparison product {product}")
        metadata = pq.read_schema(output).metadata or {}
        if any(metadata.get(name.encode()) != pin.encode() for name, pin in pins.items()):
            raise ValueError(f"Missing or conflicting producer metadata for {product}")
    if file_sha256(path) != summary_pin:
        raise ValueError("Comparison producer summary changed during verification")
    return dict(evidence, per_bin_sha256=rec.per_bin_sha256)


def colour_artefact_rows(data, candidates, *, receipt, calibration_data=None):
    """Return original, unprojected tests and the normal report for the paired comparison."""
    from . import tiers

    evidence = check_colour_producer(data, receipt, comparison_data=calibration_data)
    tests, report = artefact_rows(data, candidates, calibration_data=calibration_data, require_receipt=True)
    # artefact_tests._pre_f5_outcome preserves both fields when K1 is pending.
    # Refuse already projected decisions, including inactive or unmeasurable rows.
    for row in tests.values():
        if (row["reason"] == tiers.D12_POOLED_FAILURE_REASON or not row["reason"].strip()
                or row.get("pre_f5_result") != row["result"] or row.get("pre_f5_reason") != row["reason"]):
            raise ValueError("Missing or inconsistent original pre-F5 outcome")
    if file_sha256(Path(data) / "tests/tests.parquet") != evidence["tests_outputs"]["tests_sha256"]:
        raise ValueError("Comparison test product changed while reading")
    return tests, report


def artefact_rows(data, candidates, *, calibration_data=None, require_receipt=False):
    calibration, digest = read_calibration(data if calibration_data is None else calibration_data)
    if require_receipt:
        require_class_calibration(calibration, digest)
    af_active = calibration.k5 is not None
    check_test_calibration(data, digest, calibration)
    rows = _read_test_rows(data)
    tests = _indexed(rows, ("source_id", "test_number"), "artefact tests")
    expected = {(sid, i) for sid in candidates for i in range(1, len(TEST_NAMES) + 1)}
    _same_keys(tests, expected, "artefact tests")
    output = []
    for (sid, i), row in sorted(tests.items()):
        if (row["test_name"] != TEST_NAMES[i - 1] or not valid_test_result(i, row["result"], calibration)
                or not row["reason"]):
            raise ValueError(f"invalid artefact test row for source {sid}, test {i}")
        if i == 5:
            inactive = row["result"] == cfg.NOT_TESTABLE and row["reason"].startswith(cfg.AF_INACTIVE_REASON)
            if inactive == af_active:
                raise ValueError(f"invalid {'active' if af_active else 'inactive'} Test 5 row for source {sid}")
        metrics = {k: v for k, v in row.items() if k not in (*TEST_FIELDS, "details_json", "scan_angle_provenance")}
        if any(v is not None and type(v) not in (bool, int, float, str) for v in metrics.values()):
            raise ValueError(f"non-scalar artefact test metric for source {sid}, test {i}")
        context = f"source_id {sid}, test {i}"
        for field_name, value in metrics.items():
            reject_nonfinite(value, context, field_name)
        detail = json.loads(row["details_json"]) if row.get("details_json") else None
        reject_nonfinite(detail, context, "details_json")
        output.append({k: row[k] for k in TEST_FIELDS} | {
            "scan_angle_provenance": row.get("scan_angle_provenance"),
            "decision_values_json": _json_text(metrics), "details_json": _json_text(detail),
        })
    return tests, output


def _is_hex64(value):
    return isinstance(value, str) and bool(_HEX64.fullmatch(value))


def _is_hex32(value):
    return isinstance(value, str) and bool(_HEX32.fullmatch(value))


def _is_nonempty_str(value):
    return isinstance(value, str) and bool(value.strip())


def _is_int64_id(value):
    if type(value) is int:
        return 0 < value < (1 << 63)
    return isinstance(value, Integral) and not isinstance(value, bool) and 0 < int(value) < (1 << 63)


def require_bulk_lightcurve_origins(rows):
    """Fail closed if any light-curve row uses a non-bulk origin (AGENTS data sources rule)."""
    for row in rows:
        origin = row.get("origin")
        if origin not in BULK_LIGHTCURVE_ORIGINS:
            raise ValueError(
                f"Non-bulk light-curve origin (packet or unknown, requires verified ESA bucket or bulk file) "
                f"for {row.get('source_id')}: {origin!r}"
            )


def file_sha256(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def digest_entry(root, relative, label, *, absent_reason=None):
    """Return a typed {sha256, absent_reason} provenance record, failing closed on unexplained absence."""
    path = checked_regular_file(root, relative, label)
    if path is not None:
        return {"sha256": file_sha256(path), "absent_reason": None}
    if not _is_nonempty_str(absent_reason):
        raise ValueError(f"Missing required input {label} ({relative}) without an explicit absent_reason.")
    return {"sha256": None, "absent_reason": absent_reason.strip()}


def validate_digest_entry(entry, label):
    if not isinstance(entry, dict) or set(entry) != {"sha256", "absent_reason"}:
        raise ValueError(f"Malformed provenance digest entry for {label}.")
    sha, reason = entry["sha256"], entry["absent_reason"]
    if (sha is None) == (reason is None):
        raise ValueError(f"Provenance digest entry for {label} must set exactly one of sha256 or absent_reason.")
    if sha is not None and not _is_hex64(sha):
        raise ValueError(f"Invalid SHA-256 in provenance digest entry for {label}: {sha!r}")
    if reason is not None and not _is_nonempty_str(reason):
        raise ValueError(f"Blank absent_reason in provenance digest entry for {label}.")
    return sha, reason


def _canon_phot_value(value):
    if value is None:
        return "null"
    t = type(value)
    if t is float:
        if math.isfinite(value):
            return value.hex()
        if math.isnan(value):
            return "NaN"
        return "+Inf" if value > 0 else "-Inf"
    if t is int:
        return value
    if t is list:
        return [item if type(item) is int else _canon_phot_value(item) for item in value]
    if t is str:
        return ["s", value]
    if t is bool:
        return "true" if value else "false"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, Integral):
        return int(value)
    if isinstance(value, Real):
        x = float(value)
        if math.isnan(x):
            return "NaN"
        if math.isinf(x):
            return "+Inf" if x > 0 else "-Inf"
        return x.hex()
    if isinstance(value, str):
        return ["s", value]
    if isinstance(value, (list, tuple)):
        return [_canon_phot_value(item) for item in value]
    raise ValueError(f"Unsupported photometry value type for digest: {type(value).__name__}")


def _canon_phot_json_column(col):
    """Canonicalize an Arrow column into _json_text(_canon_phot_value(x))-identical JSON strings."""
    typ = col.type
    if pa.types.is_integer(typ):
        vals = col.to_pylist()
        if col.null_count == 0:
            return list(map(str, vals))
        return ['"null"' if x is None else str(x) for x in vals]
    if pa.types.is_floating(typ):
        vals = col.to_pylist()
        _hex = float.hex
        has_nonfinite = bool(pc.any(pc.is_nan(col)).as_py()) or bool(pc.any(pc.is_inf(col)).as_py())
        if not has_nonfinite:
            if col.null_count == 0:
                return [f'"{_hex(x)}"' for x in vals]
            return ['"null"' if x is None else f'"{_hex(x)}"' for x in vals]
        _isfinite, _isnan = math.isfinite, math.isnan
        return [
            '"null"' if x is None else (
                f'"{_hex(x)}"' if _isfinite(x) else ('"NaN"' if _isnan(x) else ('"+Inf"' if x > 0 else '"-Inf"'))
            )
            for x in vals
        ]
    if pa.types.is_list(typ) and pa.types.is_integer(typ.value_type):
        vals = col.to_pylist()
        child_nulls = sum(chunk.values.null_count for chunk in col.chunks)
        cache = {}
        out = []
        if col.null_count == 0 and child_nulls == 0:
            for row in vals:
                key = tuple(row)
                s = cache.get(key)
                if s is None:
                    s = "[" + ",".join(map(str, row)) + "]"
                    cache[key] = s
                out.append(s)
            return out
        for row in vals:
            if row is None:
                out.append('"null"')
            else:
                key = tuple(row)
                s = cache.get(key)
                if s is None:
                    s = "[" + ",".join('"null"' if x is None else str(x) for x in row) + "]"
                    cache[key] = s
                out.append(s)
        return out
    return [_json_text(_canon_phot_value(x)) for x in col.to_pylist()]


def _index_phot_table(table):
    """Validate source_id/transit_id columns and return pre-encoded row JSON strings for per-source hashing."""
    col_index = {name: i for i, name in enumerate(table.column_names)}
    columns = sorted(col_index)
    n_rows = table.num_rows
    if n_rows == 0:
        return {}, "", [], [], True
    if "source_id" not in col_index:
        raise ValueError("Invalid source_id in esa/phot.parquet: None")
    sid_col = table.column(col_index["source_id"])
    sids = sid_col.to_pylist()
    sids_valid = (
        pa.types.is_signed_integer(sid_col.type)
        and sid_col.null_count == 0
        and pc.min(sid_col).as_py() > 0
    )
    idx_by_sid = {}
    if sids_valid:
        for i, sid in enumerate(sids):
            idx_by_sid.setdefault(sid, []).append(i)
    else:
        for i, sid in enumerate(sids):
            if not _is_int64_id(sid):
                raise ValueError(f"Invalid source_id in esa/phot.parquet: {sid!r}")
            idx_by_sid.setdefault(int(sid), []).append(i)
    if "transit_id" in col_index:
        tid_col = table.column(col_index["transit_id"])
        tids = tid_col.to_pylist()
        tids_valid = (
            pa.types.is_signed_integer(tid_col.type)
            and tid_col.null_count == 0
            and pc.min(tid_col).as_py() > 0
        )
    else:
        tids = [None] * n_rows
        tids_valid = False
    json_cols = [_canon_phot_json_column(table.column(col_index[name])) for name in columns]
    row_json_vals = [",".join(row) for row in zip(*json_cols)]
    cols_prefix = '{"columns":' + _json_text(columns) + ',"rows":['
    return idx_by_sid, cols_prefix, tids, row_json_vals, tids_valid


def _source_phot_sha256_indexed(sid, idxs, cols_prefix, tids, row_json_vals, tids_valid):
    """Compute source_phot_sha256 from pre-encoded row JSON strings, byte-identical to source_phot_sha256."""
    if not _is_int64_id(sid):
        raise ValueError(f"Invalid int64 source_id for source_phot_sha256: {sid!r}")
    sid = int(sid)
    if not idxs:
        body = f'{{"columns":[],"rows":[],"source_id":{sid}}}'
        return hashlib.sha256(body.encode("utf-8")).hexdigest()
    if tids_valid:
        pairs = sorted((tids[i], i) for i in idxs)
        prev = None
        for tid, _ in pairs:
            if tid == prev:
                raise ValueError(f"Duplicate transit_id {tid} for source {sid}.")
            prev = tid
    else:
        seen = set()
        pairs = []
        for i in idxs:
            tid = tids[i]
            if not _is_int64_id(tid):
                raise ValueError(f"Invalid or non-positive transit_id for source {sid}: {tid!r}")
            tid_i = int(tid)
            if tid_i in seen:
                raise ValueError(f"Duplicate transit_id {tid_i} for source {sid}.")
            seen.add(tid_i)
            pairs.append((tid_i, i))
        pairs.sort()
    fov, ccd_row = cfg.fov, cfg.ccd_row
    rows_str = ",".join(f"[{tid},{fov(tid)},{ccd_row(tid)},[{row_json_vals[i]}]]" for tid, i in pairs)
    body = f'{cols_prefix}{rows_str}],"source_id":{sid}}}'
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def source_phot_sha256(source_id, rows):
    """Compute canonical all-column SHA-256 over one source's PHOT rows sorted by int64 transit_id."""
    if not _is_int64_id(source_id):
        raise ValueError(f"Invalid int64 source_id for source_phot_sha256: {source_id!r}")
    sid = int(source_id)
    by_tid = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError(f"Photometry row for source {sid} must be a dict.")
        row_sid = row.get("source_id")
        if not _is_int64_id(row_sid) or int(row_sid) != sid:
            raise ValueError(f"Photometry row source_id {row_sid!r} does not match {sid}.")
        tid = row.get("transit_id")
        if not _is_int64_id(tid):
            raise ValueError(f"Invalid or non-positive transit_id for source {sid}: {tid!r}")
        tid_i = int(tid)
        if tid_i in by_tid:
            raise ValueError(f"Duplicate transit_id {tid_i} for source {sid}.")
        by_tid[tid_i] = row
    columns = sorted({key for row in by_tid.values() for key in row})
    payload = {
        "source_id": sid,
        "columns": columns,
        "rows": [
            [tid, cfg.fov(tid), cfg.ccd_row(tid), [_canon_phot_value(by_tid[tid].get(col)) for col in columns]]
            for tid in sorted(by_tid)
        ],
    }
    return hashlib.sha256(_json_text(payload).encode("utf-8")).hexdigest()


def _validate_origin_refs(md5_val, ref_val, row_count, label):
    if row_count == 0 and md5_val is None and ref_val is None:
        return
    md5s = [md5_val] if isinstance(md5_val, str) else md5_val
    refs = [ref_val] if isinstance(ref_val, str) else ref_val
    if (not isinstance(md5s, list) or not md5s or not all(_is_hex32(x) for x in md5s)
            or not isinstance(refs, list) or not refs or not all(_is_nonempty_str(x) for x in refs)):
        raise ValueError(f"Invalid origin_file_md5 or origin_file_ref for {label}.")


def _parse_batch_records(path):
    text = Path(path).read_text(encoding="utf-8")
    raw_lines = [line for line in text.splitlines() if line.strip()]
    if not raw_lines:
        raise ValueError(f"Empty photometry batch ledger: {path}")
    records = []
    for idx, line in enumerate(raw_lines):
        try:
            rec = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Corrupt JSON at line {idx + 1} of {path}: {exc}") from exc
        if not isinstance(rec, dict) or set(rec) != _BATCH_KEYS:
            raise ValueError(f"Malformed photometry batch record at index {idx} in {path}.")
        if type(rec["batch_index"]) is not int or rec["batch_index"] != idx:
            raise ValueError(f"Non-sequential batch_index at line {idx + 1} in {path}: {rec['batch_index']!r}")
        if not _is_nonempty_str(rec["writer"]) or not _is_hex64(rec["post_phot_parquet_sha256"]):
            raise ValueError(f"Invalid writer or post_phot_parquet_sha256 in batch {idx} of {path}.")
        prev = rec["prev_phot_parquet_sha256"]
        if idx > 0 and prev != records[-1]["post_phot_parquet_sha256"]:
            raise ValueError(f"Broken phot_batches chain at batch {idx}: prev digest mismatch.")
        if prev is not None and not _is_hex64(prev):
            raise ValueError(f"Invalid prev_phot_parquet_sha256 in batch {idx} of {path}.")
        if not isinstance(rec["sources"], dict):
            raise ValueError(f"Batch {idx} sources must be a dict in {path}.")
        records.append(rec)
    return records


def write_phot_batch(esa_dir, *, writer, origin, prev_phot_sha256, post_phot_sha256, sources, replace=False):
    """Write or append an immutable chained batch record to esa/phot_batches.jsonl."""
    esa_dir = Path(esa_dir)
    if not _is_nonempty_str(writer) or not _is_hex64(post_phot_sha256):
        raise ValueError("Invalid photometry batch writer or post_phot_parquet_sha256.")
    if prev_phot_sha256 is not None and not _is_hex64(prev_phot_sha256):
        raise ValueError("Invalid prev_phot_parquet_sha256.")
    path = esa_dir / PHOT_BATCHES
    existing = []
    prior_sids = set()
    if not replace and path.is_file():
        existing = _parse_batch_records(path)
        if existing[-1]["post_phot_parquet_sha256"] != prev_phot_sha256:
            raise ValueError("Cannot append photometry batch: prev_phot_parquet_sha256 differs from chain tip.")
        for rec in existing:
            prior_sids.update(rec["sources"])
    elif replace and prev_phot_sha256 is not None:
        raise ValueError("Replacing phot_batches.jsonl requires prev_phot_parquet_sha256=None.")
    normalized = {}
    for raw_sid, entry in sorted(sources.items(), key=lambda item: int(item[0])):
        sid_i = int(raw_sid)
        if not _is_int64_id(sid_i):
            raise ValueError(f"Invalid source_id in photometry batch: {raw_sid!r}")
        key = str(sid_i)
        if key in prior_sids:
            raise ValueError(f"Overlapping source_id {sid_i} across photometry batches.")
        if not isinstance(entry, dict) or set(entry) != _BATCH_SOURCE_KEYS:
            raise ValueError(f"Malformed photometry batch source entry for {sid_i}.")
        if type(entry["row_count"]) is not int or entry["row_count"] < 0 or not _is_hex64(entry["source_phot_sha256"]):
            raise ValueError(f"Invalid row_count or source_phot_sha256 for source {sid_i}.")
        normalized[key] = entry
    record = {
        "batch_index": len(existing),
        "writer": writer,
        "origin": origin,
        "prev_phot_parquet_sha256": prev_phot_sha256,
        "post_phot_parquet_sha256": post_phot_sha256,
        "sources": normalized,
    }
    lines = [_json_text(rec) for rec in (*existing, record)]
    tmp = path.with_suffix(".jsonl.tmp")
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    tmp.replace(path)
    return record


def _receipt_staged_files(esa_dir, log_row, *, manifest_cache=None):
    attempts_raw = log_row.get("endpoint_attempts")
    if not attempts_raw:
        return []
    attempts = json.loads(attempts_raw).get("attempts") or []
    if not attempts:
        return []
    files = attempts[0].get("staged_files")
    if isinstance(files, dict) and "manifest" in files:
        key = (files["manifest"], files.get("sha256"))
        if manifest_cache is not None and key in manifest_cache:
            return manifest_cache[key]
        manifest_path = checked_regular_file(esa_dir, files["manifest"], "bucket provenance manifest")
        if manifest_path is None:
            raise ValueError(f"Missing bucket provenance manifest: {files['manifest']}")
        body = manifest_path.read_bytes()
        if hashlib.sha256(body).hexdigest() != files.get("sha256"):
            raise ValueError(f"Bucket provenance manifest SHA-256 mismatch: {files['manifest']}")
        parsed = json.loads(body)
        if manifest_cache is not None:
            manifest_cache[key] = parsed
        return parsed
    return files if isinstance(files, list) else []


def _collapse_refs(values):
    unique = sorted(dict.fromkeys(values))
    if not unique:
        return None
    return unique[0] if len(unique) == 1 else unique


def record_phot_batch_from_logs(esa_dir, logs, *, writer, replace=True):
    """Hash esa/phot.parquet per source and record a batch entry from routed phot receipts."""
    esa_dir = Path(esa_dir)
    phot_path = checked_regular_file(esa_dir, "phot.parquet", "ESA photometry")
    if phot_path is None:
        raise ValueError(f"Missing esa/phot.parquet in {esa_dir}")
    idx_by_sid, cols_prefix, tids, row_json_vals, tids_valid = _index_phot_table(pq.read_table(phot_path))
    log_by_sid = {}
    endpoints = set()
    for log_row in logs:
        if log_row.get("status") != "FAILED":
            if log_row.get("source_id") is not None:
                log_by_sid[int(log_row["source_id"])] = log_row
            if log_row.get("endpoint"):
                endpoints.add(log_row["endpoint"])
    if len(endpoints) > 1:
        raise ValueError(f"Mixed photometry batch endpoints: {sorted(endpoints)}")
    origin = next(iter(endpoints), "bucket")
    manifest_cache = {}
    collapsed_cache = {}
    sources = {}
    for sid, idxs in sorted(idx_by_sid.items()):
        log_row = log_by_sid.get(sid)
        if log_row is None:
            raise ValueError(f"Missing photometry receipt for source {sid} in {writer}.")
        staged = _receipt_staged_files(esa_dir, log_row, manifest_cache=manifest_cache)
        cached = any(staged is value for value in manifest_cache.values())
        if cached and id(staged) in collapsed_cache:
            md5_val, ref_val = collapsed_cache[id(staged)]
        else:
            md5_val = _collapse_refs([f["md5"] for f in staged if isinstance(f, dict) and f.get("md5")])
            ref_val = _collapse_refs([f["path"] for f in staged if isinstance(f, dict) and f.get("path")])
            if cached:
                collapsed_cache[id(staged)] = (md5_val, ref_val)
        if ref_val is None and log_row.get("url"):
            ref_val = log_row["url"]
        sources[sid] = {
            "row_count": len(idxs),
            "source_phot_sha256": _source_phot_sha256_indexed(
                sid, idxs, cols_prefix, tids, row_json_vals, tids_valid,
            ),
            "origin_file_md5": md5_val,
            "origin_file_ref": ref_val,
        }
    return write_phot_batch(
        esa_dir,
        writer=writer,
        origin=origin,
        prev_phot_sha256=None,
        post_phot_sha256=file_sha256(phot_path),
        sources=sources,
        replace=replace,
    )


def verify_phot_batches(data, *, _phot_table=None, _phot_table_sha256=None):
    """Verify esa/phot_batches.jsonl chain, bulk-only origins, disjoint sources, and per-source digests."""
    data = Path(data)
    phot_path = checked_regular_file(data, "esa/phot.parquet", "ESA photometry")
    if phot_path is None:
        raise ValueError(f"Missing esa/phot.parquet in {data}")
    batches_path = checked_regular_file(data, f"esa/{PHOT_BATCHES}", "ESA photometry batch ledger")
    if batches_path is None:
        raise ValueError(f"Missing esa/{PHOT_BATCHES} in {data}")
    records = _parse_batch_records(batches_path)
    if records[0]["prev_phot_parquet_sha256"] is not None:
        raise ValueError("Photometry batch chain does not start from an empty file (prev_phot_parquet_sha256 != null).")
    actual_phot_sha = file_sha256(phot_path)
    if records[-1]["post_phot_parquet_sha256"] != actual_phot_sha:
        raise ValueError("esa/phot.parquet SHA-256 differs from final esa/phot_batches.jsonl batch.")
    source_origins, source_entries = {}, {}
    for rec in records:
        origin = rec["origin"]
        if origin not in BULK_LIGHTCURVE_ORIGINS:
            raise ValueError(
                f"Non-bulk origin {origin!r} in esa/{PHOT_BATCHES} batch {rec['batch_index']} "
                f"(allowed: {sorted(BULK_LIGHTCURVE_ORIGINS)})."
            )
        for key, entry in rec["sources"].items():
            if not isinstance(key, str) or not key.isdigit():
                raise ValueError(f"Invalid source_id key in esa/{PHOT_BATCHES}: {key!r}")
            sid = int(key)
            if not _is_int64_id(sid) or str(sid) != key:
                raise ValueError(f"Non-canonical source_id key in esa/{PHOT_BATCHES}: {key!r}")
            if sid in source_entries:
                raise ValueError(f"Duplicate/overlapping source_id {sid} across esa/{PHOT_BATCHES} batches.")
            if not isinstance(entry, dict) or set(entry) != _BATCH_SOURCE_KEYS:
                raise ValueError(f"Malformed source entry for {sid} in esa/{PHOT_BATCHES}.")
            rc = entry["row_count"]
            if type(rc) is not int or rc < 0 or not _is_hex64(entry["source_phot_sha256"]):
                raise ValueError(f"Invalid row_count or source_phot_sha256 for source {sid} in esa/{PHOT_BATCHES}.")
            _validate_origin_refs(entry["origin_file_md5"], entry["origin_file_ref"], rc, f"source {sid}")
            source_origins[sid] = origin
            source_entries[sid] = entry
    if _phot_table is not None and _phot_table_sha256 == actual_phot_sha:
        table = _phot_table
    else:
        try:
            table = pq.read_table(phot_path)
        except (pa.ArrowInvalid, OSError) as exc:
            raise ValueError(f"Unreadable or corrupt esa/phot.parquet: {exc}") from exc
    idx_by_sid, cols_prefix, tids, row_json_vals, tids_valid = _index_phot_table(table)
    unaccounted = set(idx_by_sid) - set(source_entries)
    if unaccounted:
        raise ValueError(f"esa/phot.parquet contains sources missing from esa/{PHOT_BATCHES}: {sorted(unaccounted)[:5]}")
    for sid, entry in source_entries.items():
        idxs = idx_by_sid.get(sid, ())
        if len(idxs) != entry["row_count"]:
            raise ValueError(
                f"esa/phot.parquet row count mismatch for source {sid}: got {len(idxs)}, expected {entry['row_count']}."
            )
        actual = _source_phot_sha256_indexed(sid, idxs, cols_prefix, tids, row_json_vals, tids_valid)
        if actual != entry["source_phot_sha256"]:
            raise ValueError(f"source_phot_sha256 mismatch for source {sid}: tampered or stale photometry.")
    return {
        "phot_parquet_sha256": actual_phot_sha,
        "phot_batches_sha256": file_sha256(batches_path),
        "batch_count": len(records),
        "source_origins": source_origins,
        "source_digests": {sid: entry["source_phot_sha256"] for sid, entry in source_entries.items()},
    }


def verify_events_outputs(data, *, expected_scan_group_d=DEFAULT_SCAN_GROUP_D):
    """Verify Stage 1 events/summary.json provenance outputs against on-disk events/*.parquet files."""
    data = Path(data)
    summary_path = checked_regular_file(data, "events/summary.json", "Stage 1 events summary")
    if summary_path is None:
        raise ValueError(f"Missing events/summary.json in {data}")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    prov = summary.get("provenance") if isinstance(summary, dict) else None
    if not isinstance(prov, dict) or not {"inputs", "outputs", "scan_group_d"} <= set(prov):
        raise ValueError(f"Missing or malformed provenance block in events/summary.json ({data}).")
    scan_d = prov["scan_group_d"]
    if type(scan_d) not in (int, float) or not math.isfinite(scan_d) or float(scan_d) != float(expected_scan_group_d):
        raise ValueError(f"events/summary.json scan_group_d mismatch: got {scan_d!r}, expected {expected_scan_group_d!r}.")
    outputs = prov["outputs"]
    expected_keys = {f"{name}_sha256" for name in EVENT_OUTPUT_NAMES}
    if not isinstance(outputs, dict) or set(outputs) != expected_keys:
        raise ValueError("Malformed events/summary.json provenance outputs.")
    actual_outputs = {}
    for name in EVENT_OUTPUT_NAMES:
        key = f"{name}_sha256"
        expected_sha = outputs[key]
        if not _is_hex64(expected_sha):
            raise ValueError(f"Invalid SHA-256 for events/{name}.parquet in events/summary.json.")
        path = checked_regular_file(data, f"events/{name}.parquet", f"events {name}")
        if path is None:
            raise ValueError(f"Missing events/{name}.parquet in {data}")
        actual = file_sha256(path)
        if actual != expected_sha:
            raise ValueError(f"events/{name}.parquet SHA-256 mismatch against events/summary.json.")
        actual_outputs[key] = actual
    return {
        "events_summary_sha256": file_sha256(summary_path),
        "provenance": prov,
        "outputs": actual_outputs,
    }


def _check_input_file(root, key, rel_path, entry, *, bundle_manifest, full_rebuild, excused):
    sha, reason = validate_digest_entry(entry, key)
    path = checked_regular_file(root, rel_path, key)
    if sha is None:
        if path is not None:
            raise ValueError(f"Input {key} ({rel_path}) appeared on disk after Stage recorded absent_reason: {reason!r}")
        return
    if path is not None:
        actual = file_sha256(path)
        if actual != sha:
            raise ValueError(f"Input {key} ({rel_path}) SHA-256 mismatch against recorded provenance.")
        return
    if key in _CORE_STAGE3_KEYS:
        raise ValueError(f"Missing core Stage 3 input {key} ({rel_path}).")
    if full_rebuild:
        raise ValueError(f"Missing verified input {key} ({rel_path}) is forbidden in full rebuild mode.")
    if not isinstance(bundle_manifest, dict) or key not in bundle_manifest:
        raise ValueError(f"Missing on-disk input {key} ({rel_path}) has no verified absent_reason in bundle_manifest.")
    m_entry = bundle_manifest[key]
    if not isinstance(m_entry, dict) or not _is_nonempty_str(m_entry.get("absent_reason")):
        raise ValueError(f"Invalid or blank absent_reason in bundle_manifest for {key}.")
    if m_entry.get("sha256") != sha:
        raise ValueError(f"bundle_manifest SHA-256 mismatch for absent input {key}.")
    excused[key] = m_entry["absent_reason"].strip()


def check_pipeline_provenance(
    data,
    *,
    expected_scan_group_d=DEFAULT_SCAN_GROUP_D,
    bundle_manifest=None,
    full_rebuild=None,
    rehearsal_only=False,
    comparison_data=None,
):
    """Stage 3 fail-closed provenance verification across Stage 1, Stage 2, and bulk photometry batches."""
    data = Path(data)
    gap_root = data if comparison_data is None else Path(comparison_data)
    if type(expected_scan_group_d) not in (int, float) or not _positive_finite(expected_scan_group_d):
        raise ValueError(f"Invalid expected_scan_group_d: {expected_scan_group_d!r}")
    if not rehearsal_only and float(expected_scan_group_d) != float(DEFAULT_SCAN_GROUP_D):
        raise ValueError(
            f"Non-default scan_group_d ({expected_scan_group_d}) is forbidden outside rehearsal_only=True."
        )
    if bundle_manifest is not None and not isinstance(bundle_manifest, dict):
        raise ValueError("bundle_manifest must be a dict or None.")
    if full_rebuild is None:
        full_rebuild = bundle_manifest is None
    if type(full_rebuild) is not bool:
        raise ValueError("full_rebuild must be a bool or None.")

    excused = {}
    stage1 = verify_events_outputs(data, expected_scan_group_d=expected_scan_group_d)
    ev_inputs = stage1["provenance"]["inputs"]
    stage1_required = {"candidates", "esa_phot", "esa_phot_batches"}
    if not isinstance(ev_inputs, dict) or not stage1_required <= set(ev_inputs):
        raise ValueError("events/summary.json provenance.inputs missing required Stage 1 keys.")
    for key in stage1_required:
        sha, _ = validate_digest_entry(ev_inputs[key], key)
        if sha is None:
            raise ValueError(f"Required Stage 1 input {key} cannot have sha256=null.")
    for key, rel_path in STAGE1_INPUT_PATHS.items():
        if key in ev_inputs:
            _check_input_file(data, key, rel_path, ev_inputs[key],
                              bundle_manifest=bundle_manifest, full_rebuild=full_rebuild, excused=excused)

    # Verify BULK_LIGHTCURVE_ORIGINS on persisted event tables.
    for name in ("lightcurve", "marked"):
        try:
            rows = pq.read_table(data / f"events/{name}.parquet", columns=["source_id", "origin"]).to_pylist()
        except (pa.ArrowInvalid, OSError) as exc:
            raise ValueError(f"Unreadable or corrupt events/{name}.parquet: {exc}") from exc
        require_bulk_lightcurve_origins(rows)

    phot_batches = None
    if "esa_phot" not in excused and "esa_phot_batches" not in excused:
        phot_batches = verify_phot_batches(data)
        if phot_batches["phot_parquet_sha256"] != ev_inputs["esa_phot"]["sha256"]:
            raise ValueError("esa/phot.parquet SHA-256 differs from events/summary.json.")
        if phot_batches["phot_batches_sha256"] != ev_inputs["esa_phot_batches"]["sha256"]:
            raise ValueError(f"esa/{PHOT_BATCHES} SHA-256 differs from events/summary.json.")

    # Verify Stage 2 tests/summary.json, outputs, and every Stage 2 input digest.
    tests_summary_path = checked_regular_file(data, "tests/summary.json", "Stage 2 tests summary")
    if tests_summary_path is None:
        raise ValueError(f"Missing tests/summary.json in {data}")
    tests_summary = json.loads(tests_summary_path.read_text(encoding="utf-8"))
    if not isinstance(tests_summary, dict):
        raise ValueError("Malformed tests/summary.json.")
    t_scan_d = tests_summary.get("scan_group_d")
    if type(t_scan_d) not in (int, float) or float(t_scan_d) != float(expected_scan_group_d):
        raise ValueError(f"tests/summary.json scan_group_d mismatch: got {t_scan_d!r}, expected {expected_scan_group_d!r}.")
    if tests_summary.get("test2_rule") != cfg.TEST2_EPOCH_ASTROMETRY_RULE:
        raise ValueError(f"Invalid or missing test2_rule in tests/summary.json: {tests_summary.get('test2_rule')!r}")
    if not _is_hex64(tests_summary.get("test4_regrouped_reference_sha256")):
        raise ValueError("Missing or invalid test4_regrouped_reference_sha256 in tests/summary.json.")
    out_digests = tests_summary.get("output_digests")
    expected_out_keys = {f"{name}_sha256" for name in TEST_OUTPUT_NAMES}
    if not isinstance(out_digests, dict) or set(out_digests) != expected_out_keys:
        raise ValueError("Missing or malformed output_digests in tests/summary.json.")
    actual_test_outputs = {}
    for name in TEST_OUTPUT_NAMES:
        key = f"{name}_sha256"
        if not _is_hex64(out_digests[key]):
            raise ValueError(f"Invalid SHA-256 for tests/{name}.parquet in tests/summary.json.")
        path = checked_regular_file(data, f"tests/{name}.parquet", f"tests {name}")
        if path is None:
            raise ValueError(f"Missing tests/{name}.parquet in {data}")
        actual = file_sha256(path)
        if actual != out_digests[key]:
            raise ValueError(f"tests/{name}.parquet SHA-256 mismatch against tests/summary.json.")
        actual_test_outputs[key] = actual

    in_digests = tests_summary.get("input_digests")
    if not isinstance(in_digests, dict) or not STAGE2_REQUIRED_DIGEST_KEYS <= set(in_digests):
        missing = sorted(STAGE2_REQUIRED_DIGEST_KEYS - (set(in_digests) if isinstance(in_digests, dict) else set()))
        raise ValueError(f"tests/summary.json input_digests missing required keys: {missing}")
    stage2_required_present = {"events_lightcurve", "events_marked", "events_sources", "events_summary", "test4_reference"}
    for key in stage2_required_present:
        sha, _ = validate_digest_entry(in_digests[key], key)
        if sha is None:
            raise ValueError(f"Required Stage 2 input {key} cannot have sha256=null.")
    if in_digests["events_summary"].get("sha256") != stage1["events_summary_sha256"]:
        raise ValueError("Stage 2 events_summary SHA-256 does not match events/summary.json.")
    for name in EVENT_OUTPUT_NAMES:
        if in_digests[f"events_{name}"].get("sha256") != stage1["outputs"][f"{name}_sha256"]:
            raise ValueError(f"Stage 2 events_{name} SHA-256 does not match events/summary.json.")
    scan_mat = stage1["provenance"].get("scan_law_materialized")
    if scan_mat is not None:
        if (not isinstance(scan_mat, dict)
                or in_digests["scan_law_validation"].get("sha256") != scan_mat.get("validation_sha256")
                or ("scan_law_angles" in in_digests
                    and in_digests["scan_law_angles"].get("sha256") != scan_mat.get("angles_sha256"))):
            raise ValueError("Stage 2 scan_law digests do not match Stage 1 scan_law_materialized record.")
    for key in STAGE2_EXTRA_DIGEST_KEYS:
        validate_digest_entry(in_digests[key], key)
    if comparison_data is None and any(key in in_digests for key in STAGE2_COMPARISON_INPUT_PATHS):
        raise ValueError("tests/summary.json contains comparison_* input_digests; pass comparison_data to verify.")
    for key, rel_path in STAGE2_INPUT_PATHS.items():
        if key in in_digests:
            _check_input_file(gap_root if key in STAGE2_GAP_KEYS else data, key, rel_path, in_digests[key],
                              bundle_manifest=bundle_manifest, full_rebuild=full_rebuild, excused=excused)
    if comparison_data is not None:
        missing_cmp = sorted(set(STAGE2_COMPARISON_INPUT_PATHS) - set(in_digests))
        if missing_cmp:
            raise ValueError(f"tests/summary.json input_digests missing comparison keys: {missing_cmp}")
        for key in STAGE2_REQUIRED_COMPARISON_KEYS:
            sha, _ = validate_digest_entry(in_digests[key], key)
            if sha is None:
                raise ValueError(f"Required Stage 2 comparison input {key} cannot have sha256=null.")
        for key, rel_path in STAGE2_COMPARISON_INPUT_PATHS.items():
            _check_input_file(gap_root, key, rel_path, in_digests[key],
                              bundle_manifest=bundle_manifest, full_rebuild=full_rebuild, excused=excused)

    calibration, cal_digest = read_calibration(gap_root)
    check_test_calibration(data, cal_digest, calibration)
    return {
        "scan_group_d": float(expected_scan_group_d),
        "events_outputs": stage1["outputs"],
        "tests_outputs": actual_test_outputs,
        "stage1_inputs": ev_inputs,
        "stage2_inputs": in_digests,
        "test4_regrouped_reference_sha256": tests_summary["test4_regrouped_reference_sha256"],
        "phot_batches": phot_batches,
        "absent_excused": excused,
        "calibration_sha256": cal_digest,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description="Verify Stage 1/2/3 pipeline provenance.")
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--comparison-data", type=Path, default=None)
    parser.add_argument("--controls", action="store_true",
                        help="Verify controls/positive and controls/negative against --data as comparison_data.")
    args = parser.parse_args(argv)
    if args.controls and args.comparison_data is not None:
        parser.error("--controls cannot be combined with --comparison-data")
    if args.controls:
        reports = {
            kind: check_pipeline_provenance(args.data / "controls" / kind, comparison_data=args.data)
            for kind in ("positive", "negative")
        }
        print(json.dumps(reports, sort_keys=True))
    else:
        report = check_pipeline_provenance(args.data, comparison_data=args.comparison_data)
        print(json.dumps(report, sort_keys=True))
    return 0
