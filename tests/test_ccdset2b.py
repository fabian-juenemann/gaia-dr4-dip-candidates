"""Job ccdset2b: g_n_obs must reach transit_mask through every transit-row reader (rule 15 class guard)."""

import ast
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import artefact_tests, config, events

REPO = Path(__file__).resolve().parents[1]
TID = (1 << 56) | (1 << 15) | (4 << 12)
# Per-transit products whose rows feed artefact_tests.transit_mask outside cat1/events.py.
TRANSIT_PRODUCTS = {"events/lightcurve", "events/marked", "measurements"}


def test_event_inputs_lightcurve_reader_keeps_g_n_obs_for_transit_mask(tmp_path):
    """Real events writer schema -> artefact_tests LIGHTCURVE reader -> transit_mask: 1 CCD is FAILED, null is NOT_TESTABLE."""
    assert config.CCD_MIN_N_OBS == 3
    schema = events.OUTPUTS["lightcurve"]
    base = dict.fromkeys(schema.names) | dict(source_id=1, transit_id=TID, origin="bucket", g_time=10.0,
                                                valid=True, baseline=False, marked=False,
                                                phot_ccd_proc_flags=[0] * 12, transit_acq_flags=8192)
    rows = [base | dict(g_n_obs=1), base | dict(transit_id=TID + 1, g_n_obs=None), base | dict(transit_id=TID + 2, g_n_obs=9)]
    (tmp_path / "events").mkdir()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), tmp_path / "events/lightcurve.parquet")
    read = artefact_tests.read_rows(tmp_path, "events/lightcurve", artefact_tests.LIGHTCURVE,
                                    optional_columns=artefact_tests.LIGHTCURVE_OPTIONAL)
    gaps = artefact_tests.PhotoGaps([])
    results = [artefact_tests.transit_mask(row, gaps, 15.0) for row in read]
    assert [row["g_n_obs"] for row in read] == [1, None, 9]
    assert results[0][0] == config.FAILED and results[0][1].startswith("LOW_G_N_OBS")
    assert results[1][0] == config.NOT_TESTABLE and "g_n_obs is missing" in results[1][1]
    assert results[2][0] == config.PASSED


def _column_keys(node, module_names):
    if isinstance(node, ast.Name):
        return set(module_names.get(node.id, ()))
    if isinstance(node, ast.Dict):
        keys = {k.value for k in node.keys if isinstance(k, ast.Constant)}
        for k, v in zip(node.keys, node.values):
            if k is None:
                keys |= _column_keys(v, module_names)
        return keys
    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "fromkeys"
            and node.args and isinstance(node.args[0], ast.Tuple)):
        return {e.value for e in node.args[0].elts if isinstance(e, ast.Constant)}
    return set()


def test_class_guard_every_transit_row_reader_with_mask_flags_also_reads_g_n_obs():
    """Rule 15: a reader that loads transit_mask flag inputs (phot_ccd_proc_flags) also loads g_n_obs.

    Otherwise the CCD-count rule silently reads None and every transit becomes NOT_TESTABLE on real data that has
    the column (ccdset2b HIGH: artefact_tests.LIGHTCURVE dropped it for event_inputs, ai_runner and Test 4).
    """
    bad, seen = [], 0
    for path in sorted([*(REPO / "cat1").rglob("*.py"), *(REPO / "cloud").rglob("*.py"), *(REPO / "tools").rglob("*.py")]):
        rel = path.relative_to(REPO).as_posix()
        if rel.startswith("cat1/calibration/"):
            continue  # calibration inputs carry their own PHOT contract (job ccdset2a file group)
        tree = ast.parse(path.read_text(encoding="utf-8"))
        names = {}
        for node in tree.body:
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                names[node.targets[0].id] = _column_keys(node.value, names)
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and len(node.args) >= 3 and isinstance(node.args[1], ast.Constant)
                    and node.args[1].value in TRANSIT_PRODUCTS):
                continue
            keys = _column_keys(node.args[2], names)
            if "phot_ccd_proc_flags" in keys:
                seen += 1
                if "g_n_obs" not in keys:
                    bad.append(f"{rel}:{node.lineno} reads {node.args[1].value} mask flags without g_n_obs")
    assert seen >= 4 and bad == []
