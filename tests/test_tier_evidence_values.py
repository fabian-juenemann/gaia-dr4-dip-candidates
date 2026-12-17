"""Rule 28 constant ownership, import isolation, and ESA G FoV / DR4 zero-point checks."""

import ast
import hashlib
import math
from pathlib import Path
import sys

import pytest

from cat1 import config, e2e_mark, events, recover_windows, tables, tier_evidence
from cat1.calibration import inputs as calibration_inputs
from conftest import cached_parse_python, cached_parse_source

REPO = Path(__file__).resolve().parents[1]
CORE_CONSTANTS = (
    "WINDOW_PAD_D", "SCAN_GROUP_D", "BASELINE_GUARD_D", "MIN_BASELINE", "MIN_SIGMA_BASELINE",
    "MAD_SCALE", "OTHER_DIP_SIGMA", "TIER_A_EPISODE_MIN_SIGMA", "GAIA_DR4_ZP_G_V34", "GAIA_DR4_ZP_G_V35",
)
NEW_OWNED_CONSTANTS = frozenset(("OTHER_DIP_SIGMA", "TIER_A_EPISODE_MIN_SIGMA", "GAIA_DR4_ZP_G_V34", "GAIA_DR4_ZP_G_V35"))


def _literal_constant_defs(source_text, targets):
    tree = cached_parse_source(source_text)
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id in targets:
                    found.append((target.id, node.lineno))
    return found


def test_single_constant_ownership_and_events_alias():
    assert config.WINDOW_PAD_D == 0.0001
    assert config.SCAN_GROUP_D == 0.20
    assert config.BASELINE_GUARD_D == 0.5
    assert config.MIN_BASELINE == 5
    assert config.MIN_SIGMA_BASELINE == 10
    assert config.MAD_SCALE == 1.4826
    assert config.OTHER_DIP_SIGMA == 3.0
    assert config.TIER_A_EPISODE_MIN_SIGMA == 5.0
    assert config.GAIA_DR4_ZP_G_V34 == 25.6237
    assert config.GAIA_DR4_ZP_G_V35 == 25.6273
    assert events.OTHER_DIP_SIGMA == config.OTHER_DIP_SIGMA
    # events.py must alias config.OTHER_DIP_SIGMA, never redefine a literal.
    events_src = (REPO / "cat1" / "events.py").read_text(encoding="utf-8")
    assert _literal_constant_defs(events_src, {"OTHER_DIP_SIGMA"}) == []
    assert "OTHER_DIP_SIGMA = config.OTHER_DIP_SIGMA" in events_src


def test_config_adjacent_rule28_records():
    lines = (REPO / "cat1" / "config.py").read_text(encoding="utf-8").splitlines()
    for name in CORE_CONSTANTS:
        idx = next(i for i, line in enumerate(lines) if line.startswith(f"{name} = "))
        window = "\n".join(lines[max(0, idx - 4): idx + 1])
        assert "Rule 28:" in window, f"{name} missing adjacent Rule 28 record"
        assert ("\"" in window) or ("No source found" in window), f"{name} missing quote or no-source record"
        assert ("DR4" in window) or ("frozen" in window.lower()), f"{name} missing timing/authority label"


def test_tier_evidence_imports_only_config_and_stdlib():
    _, tree = cached_parse_python(REPO / "cat1" / "tier_evidence.py")
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] in sys.stdlib_module_names
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                assert node.level == 1 and node.module is None
                assert [a.name for a in node.names] == ["config"]
            else:
                assert node.module.split(".")[0] in sys.stdlib_module_names


def test_repo_wide_no_duplicate_new_evidence_constant_literals():
    violations = {}
    for path in sorted((REPO / "cat1").rglob("*.py")):
        if path == REPO / "cat1" / "config.py":
            continue
        hits = _literal_constant_defs(path.read_text(encoding="utf-8"), NEW_OWNED_CONSTANTS)
        if hits:
            violations[str(path.relative_to(REPO))] = hits
    assert violations == {}
    # Planted-violation self-test for the AST guard.
    assert _literal_constant_defs("TIER_A_EPISODE_MIN_SIGMA = 5.0\n", NEW_OWNED_CONSTANTS) == [
        ("TIER_A_EPISODE_MIN_SIGMA", 1)
    ]


def test_gfov_error_lookup_parity_and_dr4_zero_point_interval():
    for mag in (2.0, 3.25, 10.0, 15.5, 18.1255, 20.75, 22.5):
        assert tier_evidence.additional_flux_error_gfov(mag) == pytest.approx(events.additional_flux_error("g", mag))
    assert tier_evidence.additional_flux_error_gfov(None) is None
    assert tier_evidence.additional_flux_error_gfov(math.nan) is None
    lo, hi = tier_evidence.dr4_g_mag_interval(1000.0)
    assert lo == pytest.approx(25.6237 - 7.5) and hi == pytest.approx(25.6273 - 7.5)
    assert hi - lo == pytest.approx(0.0036)
    with pytest.raises(ValueError):
        tier_evidence.dr4_g_mag_interval(0.0)


def test_known_mark_bases_cover_producers_and_no_default_basis():
    producer_bases = set(tables.MARK_BASES) | {recover_windows.MARK_BASIS, e2e_mark.FRESH_MARK_BASIS}
    assert producer_bases <= set(tier_evidence.KNOWN_MARK_BASES)
    assert "EXACT" not in tier_evidence.KNOWN_MARK_BASES
    _, tree = cached_parse_python(REPO / "cat1" / "tier_evidence.py")
    for node in ast.walk(tree):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "get"
                and node.args and isinstance(node.args[0], ast.Constant) and node.args[0].value == "mark_basis"):
            assert len(node.args) == 1 or (isinstance(node.args[1], ast.Constant) and node.args[1].value is None)


def test_tier_evidence_f3_sigma_operator_guard():
    found = []
    for path in sorted((REPO / "cat1").rglob("*.py")):
        _, tree = cached_parse_python(path)
        for node in ast.walk(tree):
            if isinstance(node, ast.Compare):
                refs = [n for n in ast.walk(node) if (isinstance(n, ast.Attribute) and n.attr == "TIER_A_EPISODE_MIN_SIGMA")
                        or (isinstance(n, ast.Name) and n.id == "TIER_A_EPISODE_MIN_SIGMA")]
                if refs:
                    found.append(tuple(type(op) for op in node.ops))
    assert found == [(ast.Lt,)]


def test_gfov_table_sha256_and_rule28_record():
    raw = (REPO / "cat1" / "data" / "AdditionalErrorsGfov.csv").read_bytes()
    assert tier_evidence.GFOV_TABLE_SHA256 == hashlib.sha256(raw).hexdigest()
    assert tier_evidence.GFOV_TABLE_SHA256 == calibration_inputs.K1_ERRORS_SHA256
    src = (REPO / "cat1" / "tier_evidence.py").read_text(encoding="utf-8")
    idx = src.index("GFOV_TABLE_SHA256 = ")
    window = src[max(0, idx - 600): idx + 200]
    assert "Rule 28:" in window and "cosmos.esa.int" in window and "PREREGISTRATION.md" in window
    assert "1ec85c33" in window and "2026-12-06" in window and "no esa zip" in window.lower()
