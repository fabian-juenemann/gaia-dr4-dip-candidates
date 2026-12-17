"""Read the owner gate and the machine-readable design from the frozen plan."""

from dataclasses import dataclass
from datetime import date, datetime
import hashlib
import json
import math
from pathlib import Path
import re

from cat1 import artefact_tests, config
from cat1.archival.match import KA_ANY_TIME_ONLY_SURVEYS

from . import K1_PROPOSAL_SHA256, K1_PUBLISHED_CRITERION
from .scope import g_bin as g_bin, require_g_edges


PLAN_PATH = Path(__file__).resolve().parents[2] / "docs" / "CALIBRATION_PLAN.md"
# Exact pre-Q1 bytes, including the dated K1 criterion note.
FROZEN_PLAN_SIZE = 31_099
FROZEN_PLAN_SHA256 = "f2f37db29acad9334b4fe43c024e1bd85f66a7275e6f8e3c4bb2c8d2deb6050b"
# Owner decision Q1, 2026-12-07, chosen after seeing candidate data. Not run authorization.
Q1_AMENDMENT_SIZE = 3_064
Q1_AMENDMENT_SHA256 = "b0d245d4813ee28eac52e10a24dc4ac80386afca388ac1f4657ac206b648ad9d"
# Owner decisions D11-A, D11-W, K-a 3 (2026-12-08, chosen after seeing DR4 data, before any
# calibration result; research/owner_answer_20261208_a8_d11_ka3.txt). Not run authorization.
D11_AMENDMENT_SIZE = 4_435
D11_AMENDMENT_SHA256 = "d4f0b3b4beee27758e077e19316d4eb308acba89bbfb7ea7fe4373ea8660c0a1"
# Owner decision D12b = (a) (2026-12-09, chosen after seeing DR4 data, before any calibration result;
# research/owner_answer_20261209_d12b_per_bin_shortfall.txt). Not run authorization.
D12B_AMENDMENT_SIZE = 717
D12B_AMENDMENT_SHA256 = "1862d1ea4fb54f796904066ad410845e0dcc73bcead8644e1a1ddb834a80af25"
COHORT_SIZE_SCOPE_PER_BIN = "per_g_bin"
PLANS = ("K1", "K4", "K5", "K6", "KA", "KE")
TARGETS = {"recovery": 0.80, "artefact_pass": 0.05, "null_false_flag": 0.01}
MIN_CASES = 500
MIN_NULL = 1_000
MAX_NULL = 2_000
ALLOWED = {
    "K1": ("ANGLE_GROUP_DEG", "ANGLE_MIN_GROUPS", "ANGLE_MIN_BASELINE", "ANGLE_NEAR_DEG", "ANGLE_F_P"),
    "K4": (),
    "K5": ("AF_MIN_CCDS", "AF_DEPTH_SIGMA", "AF_MIN_CONSENSUS", "AF_MAX_SCATTER_RATIO"),
    "K6": ("BPRP_PASS_SIGMA",),
    "KA": ("ARCHIVAL_RULE",),
    "KE": (),
}
SHA256 = re.compile(r"[0-9a-f]{64}")
SLUG = re.compile(r"[a-z][a-z0-9_-]{0,62}")
APPROVAL = re.compile(r"\n## Calibration owner approval\n\n"
                      r"Owner approval: ([0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2})\n"
                      r"input_manifest_sha256: ([^\n]*)\n"
                      r"k1_reproduction_approved: (true|false)\n"
                      rf"(?:k1_reproduction_criterion: ({K1_PUBLISHED_CRITERION}) sha256=({SHA256.pattern})\n)?")
K1_MIN_MATCHED = 500  # Owner decisions 2026-12-06 at 10:11 (item 2c) and 14:04 (item 2).
DESIGN = re.compile(r"^```json calibration-design-20261206\n(.*?)^```$", re.MULTILINE | re.DOTALL)
Q1_DESIGN = re.compile(r"^```json calibration-design-20261207\n(.*?)^```$", re.MULTILINE | re.DOTALL)
D11_DESIGN = re.compile(r"^```json calibration-design-20261208\n(.*?)^```$", re.MULTILINE | re.DOTALL)
DESIGN_KEYS = {"seed", "cases_per_cohort", "g_edges", "depths", "durations_days", "surveys",
               "threshold_sets", "input_manifest_sha256", "k1_max_relative_rmse", "k1_reproduction_approved",
               "null_cases_per_cohort", "k5_null_cases", "ka_historical_durations_days", "cohort_size_scope"}
DATED_APPROVAL_KEYS = {"owner_approval", "owner_approval_source", "owner_approval_source_sha256"}


def canonical_date(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise ValueError("Expected YYYY-MM-DD")
    return date.fromisoformat(value)


def verify_dated_approval(root, record, *, label, prefix, line_kind, suffix=""):
    if (not isinstance(record, dict) or record.keys() != DATED_APPROVAL_KEYS
            or not isinstance(record["owner_approval_source"], str)
            or not record["owner_approval_source"].strip()):
        raise ValueError(f"{label} requires a dated owner approval and source file SHA-256")
    try:
        canonical_date(record["owner_approval"])
    except ValueError as exc:
        raise ValueError(f"Invalid dated owner approval for {label}") from exc
    source = artefact_tests.checked_regular_file(root, record["owner_approval_source"], f"{label} owner approval source")
    if source is None:
        raise ValueError(f"Missing {label} owner approval source file")
    content = source.read_bytes()
    if hashlib.sha256(content).hexdigest() != record["owner_approval_source_sha256"]:
        raise ValueError(f"{label} owner approval source SHA-256 mismatch")
    lines = [line for line in content.decode("utf-8").splitlines() if line.startswith(prefix)]
    if lines != [prefix + record["owner_approval"] + suffix]:
        raise ValueError(f"{label} owner approval source must contain the canonical dated {line_kind}")
    return record.copy()


def json_value(raw):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"Duplicate JSON key: {key}")
            result[key] = value
        return result

    def nonfinite(value):
        raise ValueError(f"Non-finite JSON value: {value}")

    return json.loads(raw, object_pairs_hook=unique, parse_constant=nonfinite)


def json_object(raw):
    result = json_value(raw)
    if not isinstance(result, dict):
        raise ValueError("Expected a JSON object")
    return result


def number(value):
    return type(value) in (float, int) and math.isfinite(value)


def checked_values(values, predicate, name):
    if not isinstance(values, list) or not values or not all(predicate(v) for v in values):
        raise ValueError(f"Invalid {name}")


def validate_sets(sets):
    if not isinstance(sets, list):
        raise ValueError("threshold_sets must be an ordered list")
    names = {"current"}
    for item in sets:
        if (not isinstance(item, dict) or set(item) != {"name", "overrides"}
                or not isinstance(item["name"], str) or not SLUG.fullmatch(item["name"])
                or item["name"] in names or not isinstance(item["overrides"], dict)
                or not item["overrides"] or set(item["overrides"]) - set(PLANS)):
            raise ValueError("Invalid or repeated threshold set")
        names.add(item["name"])
        for test, values in item["overrides"].items():
            if not isinstance(values, dict) or not values or set(values) - set(ALLOWED[test]):
                raise ValueError(f"Invalid threshold key for {test}")
            for key, value in values.items():
                if key == "ARCHIVAL_RULE":
                    if not isinstance(value, dict) or not value or set(value) - (
                        config.ARCHIVAL_RULE.keys() - {"status", "version", "approval_reference", "ka_passes",
                                                       "extinction_curve"}
                    ):
                        raise ValueError("KA overrides must be archival settings, not an approval")
                    continue
                if key == "AF_MIN_CCDS":
                    if value not in (list(config.AF_MIN_CCDS), list(config.AF_MIN_CCDS_ALTERNATIVE)) or not all(
                            type(n) is int for n in value):
                        raise ValueError(f"Invalid threshold value for {key}")
                    continue
                integer = type(getattr(config, key)) is int
                if (not number(value) or value <= 0 or (integer and type(value) is not int)
                        or (key == "ANGLE_MIN_BASELINE" and value not in config.ANGLE_BASELINE_OPTIONS)
                        or (key == "ANGLE_GROUP_DEG" and value > artefact_tests.HALF_TURN_DEG)
                        or (key == "ANGLE_NEAR_DEG" and value > artefact_tests.HALF_TURN_DEG / 2)
                        or (key == "AF_MIN_CONSENSUS" and value > 1)
                        or (key == "ANGLE_F_P" and value >= 1)):
                    raise ValueError(f"Invalid threshold value for {key}")


@dataclass(frozen=True)
class Plan:
    design: dict
    sha256: str
    approval: str | None
    k1_criterion: str | None = None
    k1_proposal_sha256: str | None = None

    @property
    def k1_published_enabled(self):
        return (self.approval is not None and self.design["k1_reproduction_approved"] is True
                and self.k1_criterion == K1_PUBLISHED_CRITERION
                and self.k1_proposal_sha256 == K1_PROPOSAL_SHA256)

    def settings(self, test=None):
        yield "current", {}
        for item in self.design["threshold_sets"]:
            if test is None or test in item["overrides"]:
                yield item["name"], item["overrides"]


def read_plan(path=PLAN_PATH, *, require_approval=False):
    raw = path.read_bytes()
    q1_end = FROZEN_PLAN_SIZE + Q1_AMENDMENT_SIZE
    d11_end = q1_end + D11_AMENDMENT_SIZE
    end = d11_end + D12B_AMENDMENT_SIZE
    frozen, amendment, d11_amendment, d12b_amendment, append = (
        raw[:FROZEN_PLAN_SIZE], raw[FROZEN_PLAN_SIZE:q1_end], raw[q1_end:d11_end],
        raw[d11_end:end], raw[end:],
    )
    if hashlib.sha256(frozen).hexdigest() != FROZEN_PLAN_SHA256:
        raise ValueError("Calibration frozen plan bytes have changed")
    if hashlib.sha256(amendment).hexdigest() != Q1_AMENDMENT_SHA256:
        raise ValueError("Calibration requires the pinned dated Q1 amendment")
    if hashlib.sha256(d11_amendment).hexdigest() != D11_AMENDMENT_SHA256:
        raise ValueError("Calibration requires the pinned dated D11 amendment")
    if hashlib.sha256(d12b_amendment).hexdigest() != D12B_AMENDMENT_SHA256:
        raise ValueError("Calibration requires the pinned dated D12b amendment")
    approval = criterion = proposal_sha = None
    if append or require_approval:
        error = ("Calibration requires exactly one dated 'Owner approval: YYYY-MM-DD HH:MM' block "
                 "with input_manifest_sha256 and k1_reproduction_approved appended to docs/CALIBRATION_PLAN.md. "
                 "Only a true K1 flag may name the published-spurious-signal criterion with its proposal SHA-256.")
        match = APPROVAL.fullmatch(append.decode("utf-8"))
        if match is None:
            raise ValueError(error)
        approval, digest, k1, criterion, proposal_sha = match.groups()
        if criterion is not None and k1 != "true":
            raise ValueError(error)
        try:
            datetime.fromisoformat(approval)
        except ValueError as exc:
            raise ValueError(error) from exc
        if not SHA256.fullmatch(digest):
            raise ValueError("Approved calibration requires a frozen input_manifest_sha256")
    blocks = DESIGN.findall(frozen.decode("utf-8"))
    amended = Q1_DESIGN.findall(amendment.decode("utf-8"))
    d11_blocks = D11_DESIGN.findall(d11_amendment.decode("utf-8"))
    if len(blocks) != 1 or len(amended) != 1 or len(d11_blocks) != 1:
        raise ValueError("Expected one original design, one dated Q1 design, and one dated D11 design")
    q1 = json_object(amended[0])
    if dict(json_object(blocks[0]), g_edges=q1.get("g_edges")) != q1:
        raise ValueError("The dated Q1 design may only amend G edges")
    d = json_object(d11_blocks[0])
    if dict(q1, cohort_size_scope=COHORT_SIZE_SCOPE_PER_BIN) != d:
        raise ValueError("The dated D11 design may only add cohort_size_scope='per_g_bin'")
    if set(d) != DESIGN_KEYS:
        raise ValueError("Unexpected calibration design keys")
    if type(d["seed"]) is not int or not 0 <= d["seed"] < 2**64:
        raise ValueError("Invalid calibration seed")
    if type(d["cases_per_cohort"]) is not int or d["cases_per_cohort"] != MIN_CASES:
        raise ValueError(f"Exactly {MIN_CASES} sources per signal or artefact cohort are required")
    if (type(d["null_cases_per_cohort"]) is not int
            or not MIN_NULL <= d["null_cases_per_cohort"] <= MAX_NULL
            or type(d["k5_null_cases"]) is not int or d["k5_null_cases"] != config.K5_MIN_NULL_N):
        raise ValueError("Null cohort sizes do not match Decision 11 or the K5 amendment")
    checked_values(d["g_edges"], number, "G edges")
    require_g_edges(d)
    checked_values(d["depths"], lambda value: number(value) and 0 < value < 1, "injection depths")
    checked_values(d["durations_days"], lambda value: number(value) and value > 0, "injection durations")
    historical = d["ka_historical_durations_days"]
    if not isinstance(historical, dict) or set(historical) != KA_ANY_TIME_ONLY_SURVEYS:
        raise ValueError("Historical KA durations must identify the any-time surveys")
    for survey, durations in historical.items():
        checked_values(durations, lambda value: number(value) and value > 0, f"{survey} injection durations")
    checked_values(d["surveys"], lambda value: isinstance(value, str) and SLUG.fullmatch(value), "surveys")
    if len(set(d["surveys"])) != len(d["surveys"]):
        raise ValueError("Repeated survey in calibration design")
    # Validate the legacy frozen design key, but never use it to qualify K1.
    if not number(d["k1_max_relative_rmse"]) or not 0 < d["k1_max_relative_rmse"] < 1:
        raise ValueError("Invalid legacy K024 validation tolerance")
    if d["input_manifest_sha256"] is not None or d["k1_reproduction_approved"] is not False:
        raise ValueError("The frozen design must leave the input manifest and K1 approval pending")
    validate_sets(d["threshold_sets"])
    if approval is not None:
        d.update(input_manifest_sha256=digest, k1_reproduction_approved=k1 == "true")
    return Plan(d, hashlib.sha256(raw).hexdigest(), approval, criterion, proposal_sha)
