"""Shared Q1 magnitude, receipt and result contract."""

from bisect import bisect_left
from math import inf
from dataclasses import InitVar, dataclass, field
from types import MappingProxyType
from numbers import Integral, Real
from weakref import WeakValueDictionary, finalize

from cat1 import config

# Rule 28: Q1 edges (10, 13, 15, 16, 17) set by owner decision Q1 (2026-12-07,
# after seeing DR4 candidate data); G=13, 16 from Riello et al. 2021 Sect. 4.6,
# G=15 K1 only from ESA DR4 Sect. 15.19.5 Table 15.11, G=10, 17 no source found.
CALIBRATION_G_EDGES = config.CALIBRATION_G_EDGES
G_TESTS = ("K4", "K5", "K6")
TEST_ALIAS = MappingProxyType({
    1: "K1", 4: "K4", 5: "K5", 6: "K6",
    "K1": "K1", "K4": "K4", "K5": "K5", "K6": "K6", "KA": "KA", "KE": "KE",
})
NOT_CALIBRATED_TESTS = frozenset((1, 4, 5, 6))
TEST_RESULT_STATUSES = (config.PASSED, config.FAILED, config.NOT_TESTABLE, config.NOT_CALIBRATED)


def normalize_test_id(test):
    """Map canonical int (1, 4, 5, 6) or str ('K1'..'KE') test IDs; reject bool and unknown values."""
    if isinstance(test, bool):
        raise ValueError(f"Boolean is not a calibration test ID: {test!r}")
    if isinstance(test, Integral):
        key = int(test)
    elif isinstance(test, str):
        key = test
    else:
        raise ValueError(f"Unsupported calibration test ID: {test!r}")
    if key not in TEST_ALIAS:
        raise ValueError(f"Unknown calibration test ID: {test!r}")
    return TEST_ALIAS[key]


def _valid_edges(edges):
    return (isinstance(edges, (tuple, list)) and len(edges) > 1
            and all(type(value) in (int, float) and -inf < value < inf for value in edges)
            and all(lo < hi for lo, hi in zip(edges, edges[1:])))


if type(CALIBRATION_G_EDGES) is not tuple or not _valid_edges(CALIBRATION_G_EDGES):
    raise ValueError(f"Invalid CALIBRATION_G_EDGES: {CALIBRATION_G_EDGES!r}")

_G_LO = CALIBRATION_G_EDGES[0]
_G_HI = CALIBRATION_G_EDGES[-1]
_, _G_E1, _G_E2, _G_E3, _ = CALIBRATION_G_EDGES
_G_B1, _G_B2, _G_B3, _G_B4 = range(1, len(CALIBRATION_G_EDGES))


def _finite_magnitude(magnitude):
    return isinstance(magnitude, Real) and not isinstance(magnitude, bool) and -inf < magnitude < inf


def g_bin(edges, magnitude):
    """Return a right-closed bin, or None. Low-level draws may supply diagnostic edges."""
    if edges is CALIBRATION_G_EDGES and type(magnitude) is float:
        if _G_LO < magnitude <= _G_HI:
            if magnitude <= _G_E2:
                return _G_B1 if magnitude <= _G_E1 else _G_B2
            return _G_B3 if magnitude <= _G_E3 else _G_B4
        return None
    if (edges is CALIBRATION_G_EDGES or _valid_edges(edges)) and (
        -inf < magnitude < inf if type(magnitude) is float else _finite_magnitude(magnitude)
    ) and edges[0] < magnitude <= edges[-1]:
        return bisect_left(edges, magnitude)
    return None


def in_design_range(magnitude):
    """Apply the production Q1 design, independent of empirical coverage ceilings."""
    if type(magnitude) is float:
        return _G_LO < magnitude <= _G_HI
    return bool(_finite_magnitude(magnitude) and _G_LO < magnitude <= _G_HI)


def g_exclusion_reason(magnitude):
    """Keep missing or unusable G separate from finite G outside Q1."""
    if not _finite_magnitude(magnitude):
        return "missing_g"
    if not in_design_range(magnitude):
        return "excluded_by_design_range"
    return None


def require_g_edges(receipt):
    """Reject missing or different edges, including different interior cuts."""
    edges = receipt.get("g_edges") if isinstance(receipt, dict) else None
    if not _valid_edges(edges) or tuple(edges) != CALIBRATION_G_EDGES:
        raise ValueError("Calibration receipt requires explicit valid g_edges matching Q1.")
    return CALIBRATION_G_EDGES


def stamp_g_edges(receipt):
    """Return a new receipt; do not relabel an already incompatible scope."""
    if "g_edges" in receipt:
        require_g_edges(receipt)
    return dict(receipt, g_edges=list(CALIBRATION_G_EDGES))


def design_range_outcome(magnitude, *, g_edges=CALIBRATION_G_EDGES):
    """Describe the fail-closed Q1 gate."""
    lo, *_, hi = require_g_edges({"g_edges": g_edges})
    if in_design_range(magnitude):
        return None
    if not _finite_magnitude(magnitude):
        reason = "No Gaia G magnitude to check against the calibration design."
    elif magnitude <= lo:
        reason = "Gaia G is at or brighter than the lower edge of the calibration design."
    else:
        reason = "Gaia G is fainter than the upper edge of the calibration design."
    return config.NOT_CALIBRATED, reason, dict(design_min_g=lo, design_max_g=hi)


def _validate_calibrated_bins(calibrated_bins, edges):
    """Require an explicit non-mapping collection of valid Q1 bin integers."""
    if not isinstance(calibrated_bins, (set, frozenset, tuple, list)):
        raise ValueError("calibrated_bins must be an explicit collection of Q1 bin integers.")
    valid = range(1, len(edges))
    bins = set()
    for item in calibrated_bins:
        if isinstance(item, bool) or not isinstance(item, Integral):
            raise ValueError(f"Invalid calibrated bin index: {item!r}")
        bin_index = int(item)
        if bin_index not in valid:
            raise ValueError(f"Calibrated bin index out of Q1 range: {bin_index!r}")
        bins.add(bin_index)
    return frozenset(bins)


def bin_coverage_outcome(test, magnitude, calibrated_bins, *, covered_max_g, g_edges=CALIBRATION_G_EDGES):
    """Fail-closed S3 coverage gate: Q1 range, calibrated bin, and inclusive real-eclipse ceiling."""
    canonical = normalize_test_id(test)
    edges = require_g_edges({"g_edges": g_edges})
    valid_bins = _validate_calibrated_bins(calibrated_bins, edges)
    lo, *_, hi = edges
    outside = design_range_outcome(magnitude, g_edges=edges)
    if outside is not None:
        status, reason, details = outside
        return status, reason, dict(
            details, test=canonical, g_bin=None, bin_calibrated=False,
            covered_max_g=covered_max_g, outside_design=True,
        )
    bin_index = g_bin(edges, magnitude)
    in_bin = bin_index in valid_bins
    details = dict(design_min_g=lo, design_max_g=hi, test=canonical, g_bin=bin_index,
                   bin_calibrated=in_bin, covered_max_g=covered_max_g, outside_design=False)
    if not in_bin:
        return config.NOT_CALIBRATED, f"Gaia G bin {bin_index} is not calibrated for {canonical}.", details
    if canonical in G_TESTS:
        if not _finite_magnitude(covered_max_g):
            return config.NOT_CALIBRATED, "No qualifying real-eclipse magnitude coverage for this test.", details
        if magnitude > covered_max_g:
            return config.NOT_CALIBRATED, "Gaia G is fainter than the real-eclipse calibration limit.", details
    return None


def is_bin_calibrated(test, magnitude, calibrated_bins, *, covered_max_g, g_edges=CALIBRATION_G_EDGES):
    """Return True iff the three-way S3 coverage gate permits scoring."""
    return bin_coverage_outcome(
        test, magnitude, calibrated_bins, covered_max_g=covered_max_g, g_edges=g_edges
    ) is None


_TOKEN = object()
_ISSUED = WeakValueDictionary()
_ISSUED_STATE = {}


def _issue(obj, state):
    key = id(obj)
    _ISSUED[key] = obj
    _ISSUED_STATE[key] = state
    finalize(obj, _ISSUED_STATE.pop, key, None)


def _attest_activity(activity, seal):
    if seal is not _TOKEN:
        raise TypeError("KE activity must come from admitted evidence")
    _issue(activity, (activity.single_scan, activity.depth_limit, activity.magnitudes, activity.supported_bins))


def valid_activity(activity):
    if type(activity) is not KEActivity or _ISSUED.get(id(activity)) is not activity:
        return False
    single, limit, magnitudes, bins = _ISSUED_STATE[id(activity)]
    return (activity.single_scan is single and activity.depth_limit == limit and activity.magnitudes is magnitudes
            and activity.supported_bins == bins)


@dataclass(frozen=True)
class KEActivity:
    """Effective KE settings. The admission boundary is the only issuer."""
    single_scan: bool
    depth_limit: float | None
    magnitudes: MappingProxyType
    _seal: InitVar[object] = None
    supported_bins: tuple[int, ...] | None = field(default=None, kw_only=True)

    def __post_init__(self, _seal):
        _attest_activity(self, _seal)

    def applies(self, n_distinct_scans):
        return self.depth_limit is not None or (self.single_scan and n_distinct_scans == 1)


def allows_not_calibrated(test, calibration):
    """Derive status eligibility from effective settings, not caller-supplied flags."""
    try:
        canonical = normalize_test_id(test)
    except ValueError:
        return False
    if canonical == "K1":
        return calibration.k1 is not None
    if canonical == "KA":
        return calibration.ka is not None
    if canonical == "KE":
        activity = getattr(calibration, "ke", None)
        return valid_activity(activity) and (activity.single_scan or activity.depth_limit is not None)
    if canonical == "K5":
        return calibration.g_coverage is not None and calibration.k5 is not None
    return canonical in ("K4", "K6") and calibration.g_coverage is not None


def valid_test_result(test, result, calibration):
    return (result in TEST_RESULT_STATUSES
            and (result != config.NOT_CALIBRATED or allows_not_calibrated(test, calibration)))
