"""Guard tests for tables.read_rows producer/consumer schema parity (r100fix1)."""

import ast
import hashlib
import json
import os
from pathlib import Path
import shutil

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cat1 import (
    artefact_tests, candidates, config, controls, event_log, events,
    fetch_esa, novelty, scan_law, tables, tiers,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
SCAN_DIRS = ("cat1", "cloud", "tools")
REAL_R100B_DIR = Path(os.environ.get("R100B_REALDATA_DIR", "/work/realdata/r100b"))

# Producer PyArrow schemas for all pipeline products read by consumers.
PRODUCER_SCHEMAS = {
    "candidates/candidates": candidates.CANDIDATE_SCHEMA,
    "events/lightcurve": events.OUTPUTS["lightcurve"],
    "events/marked": events.OUTPUTS["marked"],
    "events/sources": events.OUTPUTS["sources"],
    "esa/log": fetch_esa.LOG_SCHEMA,
    **{f"esa/{name}": schema for name, schema in fetch_esa.SCHEMAS.items()},
    "tests/tests": artefact_tests.TEST_SCHEMA,
    "tests/scans": artefact_tests.SCAN_SCHEMA,
    "tiers/tiers": tiers.TIERS_SCHEMA,
    "novelty/sources": novelty.SUMMARY_SCHEMA,
    "scan_law/angles": scan_law.ANGLE_SCHEMA,
}

# Known module-level values for static resolution of tables.read_rows arguments.
_RESOLVED_SYMBOLS = {
    "cat1/tables.py": {
        "FIELD_VALUES": tuple(tables.FIELD_VALUES),
        "EVENT_VALUES": tuple(tables.EVENT_VALUES),
        "TRANSIT_VALUES": tuple(tables.TRANSIT_VALUES),
        "FLAGS": tuple(tables.FLAGS),
        "roster.DISPOSITION_FIELDS": tuple(candidates.DISPOSITION_FIELDS),
        "origin_cols": tuple(candidates.ORIGIN_FLAGS),
        "event_log.COLUMNS": tuple(event_log.COLUMNS),
        "source_fields": tuple(origin.split(".")[-1] for _, _, origin in tables.ESA_ASTROMETRY.values()),
    },
    "cat1/controls.py": {
        "cand_cols": ("event_sign", *controls._FULL_SIGN_COLS, "event_id"),
        "tables.CLASS_EVENT_FIELDS": tuple(tables.CLASS_EVENT_FIELDS),
    },
}


def _resolve_import_from(rel_path, node):
    if node.level == 0:
        return node.module or ""
    pkg_parts = Path(rel_path).with_suffix("").parts[:-1]
    up = node.level - 1
    if up > len(pkg_parts):
        return ""
    base = list(pkg_parts[: len(pkg_parts) - up])
    if node.module:
        base.extend(node.module.split("."))
    return ".".join(base)


def _find_tables_read_rows_calls(sources):
    """Return list of (rel_path, lineno, call_node) for every cat1.tables.read_rows call."""
    found = []
    for rel_path, text in sorted(sources.items()):
        if "read_rows" not in text:
            continue
        tree = ast.parse(text, filename=rel_path)
        table_aliases = set()
        direct_aliases = {"read_rows"} if rel_path == "cat1/tables.py" else set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "cat1.tables":
                        table_aliases.add(alias.asname or "cat1.tables")
            elif isinstance(node, ast.ImportFrom):
                base = _resolve_import_from(rel_path, node)
                if base == "cat1.tables":
                    for alias in node.names:
                        if alias.name == "read_rows":
                            direct_aliases.add(alias.asname or "read_rows")
                elif base == "cat1":
                    for alias in node.names:
                        if alias.name == "tables":
                            table_aliases.add(alias.asname or "tables")
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            fn = node.func
            if isinstance(fn, ast.Name) and fn.id in direct_aliases:
                found.append((rel_path, node.lineno, node))
            elif isinstance(fn, ast.Attribute) and fn.attr == "read_rows" and ast.unparse(fn.value) in table_aliases:
                found.append((rel_path, node.lineno, node))
    return found


def _resolve_col_expr(rel_path, expr):
    if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
        return (expr.value,)
    if isinstance(expr, (ast.Tuple, ast.List, ast.Set)):
        cols = []
        for elt in expr.elts:
            cols.extend(_resolve_col_expr(rel_path, elt.value if isinstance(elt, ast.Starred) else elt))
        return tuple(cols)
    key = ast.unparse(expr)
    if key in _RESOLVED_SYMBOLS.get(rel_path, {}):
        return _RESOLVED_SYMBOLS[rel_path][key]
    raise AssertionError(f"{rel_path}:{expr.lineno}: unresolved column expression {key!r} in tables.read_rows")


def _resolve_call_specs(rel_path, lineno, call_node):
    kw = {k.arg: k.value for k in call_node.keywords if k.arg is not None}
    prod_expr = call_node.args[1] if len(call_node.args) >= 2 else kw.get("product")
    req_expr = call_node.args[2] if len(call_node.args) >= 3 else kw.get("required")
    if prod_expr is None or req_expr is None:
        raise AssertionError(f"{rel_path}:{lineno}: tables.read_rows missing product or required arg")
    id_cols = ("source_id",) if "ids" not in kw else _resolve_col_expr(rel_path, kw["ids"])
    if isinstance(prod_expr, ast.Constant) and isinstance(prod_expr.value, str):
        return [(prod_expr.value, _resolve_col_expr(rel_path, req_expr), id_cols)]
    prod_src, req_src = ast.unparse(prod_expr), ast.unparse(req_expr)
    if rel_path == "cat1/tables.py" and prod_src == "f'esa/{rule.stem}'" and req_src == "rule.fields":
        return [(f"esa/{rule.stem}", tuple(rule.fields), id_cols) for rule in tables.PERIOD_PRODUCTS.values()]
    raise AssertionError(f"{rel_path}:{lineno}: unresolved dynamic product {prod_src!r} in tables.read_rows")


def _check_read_rows_drift(sources, *, producer_schemas=PRODUCER_SCHEMAS):
    """Check every tables.read_rows call in sources against producer schemas."""
    violations = []
    calls = _find_tables_read_rows_calls(sources)
    for rel_path, lineno, call_node in calls:
        for product, req_cols, id_cols in _resolve_call_specs(rel_path, lineno, call_node):
            if product not in producer_schemas:
                violations.append(f"{rel_path}:{lineno}: product {product!r} missing from PRODUCER_SCHEMAS")
                continue
            schema = producer_schemas[product]
            for col in id_cols:
                if col not in schema.names:
                    violations.append(f"{rel_path}:{lineno}: id {product}.{col} missing from producer schema")
                elif schema.field(col).type != pa.int64():
                    violations.append(f"{rel_path}:{lineno}: id {product}.{col} type {schema.field(col).type} != int64")
            for col in req_cols:
                if col not in schema.names:
                    violations.append(f"{rel_path}:{lineno}: {product}.{col} missing from producer schema")
                    continue
                expected_type = schema.field(col).type
                try:
                    actual_type = tables.input_type(col, product)
                except TypeError:
                    actual_type = tables.input_type(col)
                except ValueError as exc:
                    violations.append(f"{rel_path}:{lineno}: {product}.{col} input_type raised {exc}")
                    continue
                if actual_type != expected_type:
                    violations.append(f"{rel_path}:{lineno}: {product}.{col}: producer={expected_type}, input_type={actual_type}")
    return calls, violations


def _repo_sources():
    return {
        path.relative_to(REPO_ROOT).as_posix(): path.read_text(encoding="utf-8")
        for folder in SCAN_DIRS if (REPO_ROOT / folder).is_dir()
        for path in sorted((REPO_ROOT / folder).rglob("*.py")) if "__pycache__" not in path.parts
    }


def _install_synthetic_calibration_receipt(data_dir):
    payload = {"g_edges": list(config.CALIBRATION_G_EDGES), "g_coverage": {"K4": 17.0, "K5": None, "K6": 17.0}}
    raw = (json.dumps(payload, sort_keys=True) + "\n").encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    cal_dir = data_dir / "calibration"
    cal_dir.mkdir(parents=True, exist_ok=True)
    (cal_dir / "artefact_thresholds.json").write_bytes(raw)
    (cal_dir / "pin.json").write_text(json.dumps({"uri": None, "sha256": digest}, sort_keys=True) + "\n", encoding="utf-8")
    summary_path = data_dir / "tests" / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    summary["calibration_sha256"] = digest
    summary_path.write_text(json.dumps(summary, sort_keys=True) + "\n", encoding="utf-8")
    return digest


def test_real_r100b_candidates_through_tier_a_scan_recurrence_counts(tmp_path):
    """Red-first (rule 24.7): feed REAL R100b candidates.parquet into tier_a_scan_recurrence_counts."""
    if not (REAL_R100B_DIR / "candidates" / "candidates.parquet").is_file():
        pytest.skip(f"Real R100b producer output not staged at {REAL_R100B_DIR} on this host")
    for rel in (
        "candidates/candidates.parquet", "events/sources.parquet", "events/lightcurve.parquet",
        "tests/tests.parquet", "tests/scans.parquet", "tests/summary.json",
    ):
        dst = tmp_path / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REAL_R100B_DIR / rel, dst)
    _install_synthetic_calibration_receipt(tmp_path)

    counts = controls.tier_a_scan_recurrence_counts(tmp_path)
    assert isinstance(counts, dict) and counts == {}

    cand_cols = [f.name for f in candidates.CANDIDATE_SCHEMA if f.name != "source_id"]
    cand_rows = tables.read_rows(REAL_R100B_DIR, "candidates/candidates", cand_cols)
    assert len(cand_rows) == 100
    assert sum(row["has_review_packet"] is True for row in cand_rows) == 9
    assert sum(row["claim_sign_disagreement"] is True for row in cand_rows) == 0

    src_cols = [f.name for f in events.OUTPUTS["sources"] if f.name != "source_id"]
    assert len(tables.read_rows(REAL_R100B_DIR, "events/sources", src_cols)) == 100
    marked_cols = [f.name for f in events.OUTPUTS["marked"] if f.name not in ("source_id", "transit_id")]
    assert len(tables.read_rows(REAL_R100B_DIR, "events/marked", marked_cols, ids=("source_id", "transit_id"))) == 355


def test_hermetic_full_candidate_schema_through_tier_a_scan_recurrence_counts(tmp_path):
    """Hermetic regression: full CANDIDATE_SCHEMA with bool/string sign cols passes tier_a_scan_recurrence_counts."""
    sid_pass, sid_bright = 1000000000000000001, 1000000000000000002
    base_cand = {f.name: None for f in candidates.CANDIDATE_SCHEMA}
    cand_rows = [
        base_cand | dict(
            source_id=sid_pass, in_fixed=True, in_v21=False, in_v1_delta=False, old_table="01",
            withdrawn_disposition_conflict=False, event_id="ev_1", event_sign="dip",
            sign_source="all57k_detector", detector_sign="dip", detector_sign_source="all57k_detector",
            has_review_packet=True, head_event_sign="dip", claim_sign_disagreement=False,
        ),
        base_cand | dict(
            source_id=sid_bright, in_fixed=False, in_v21=True, in_v1_delta=False,
            event_id="ev_2", event_sign="brightening", sign_source="all57k_detector",
            detector_sign="brightening", detector_sign_source="all57k_detector",
            has_review_packet=False, head_event_sign="brightening", claim_sign_disagreement=False,
        ),
    ]
    for folder in ("candidates", "events", "tests", "esa"):
        (tmp_path / folder).mkdir()

    def _write(rel, rows, schema):
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), tmp_path / rel)

    _write("candidates/candidates.parquet", cand_rows, candidates.CANDIDATE_SCHEMA)
    base_src = {f.name: None for f in events.OUTPUTS["sources"]}
    _write("events/sources.parquet", [
        base_src | dict(
            source_id=sid, n_transits=13, n_valid=13, n_marked=2, n_distinct_scans=2,
            n_episodes=2, recurrence="REPEATED", single_scan_event=False, n_baseline=11,
            g_event_depth=0.40 if sid == sid_pass else -0.40, mark_basis="WINDOW_ALL",
            n_other_dip_transits=0, dossier_event_transits_match=True, uncertain_mark_candidates=[],
        ) for sid in (sid_pass, sid_bright)
    ], events.OUTPUTS["sources"])

    base_lc = {f.name: None for f in events.OUTPUTS["lightcurve"]}
    base_t = {f.name: None for f in artefact_tests.TEST_SCHEMA}
    lc_rows, scan_rows, test_rows = [], [], []
    for idx_s, sid in enumerate((sid_pass, sid_bright), 1):
        tid0 = 2**56 + 1000 * idx_s
        for s_idx, t_val in enumerate((2000.0, 2002.0), 1):
            lc_rows.append(base_lc | dict(
                source_id=sid, transit_id=tid0 + s_idx, origin="bucket", g_time=t_val,
                g_flux=6000.0 if sid == sid_pass else 14000.0, g_flux_error=10.0, g_mag=14.0,
                valid=True, in_window=True, marked=True, baseline=False,
                test4_mask_result=config.PASSED, test4_mask_reason="ok",
            ))
            scan_rows.append(dict(
                source_id=sid, scan_index=s_idx, g_time_first=t_val, details_json="{}",
                af_coherence_result=config.NOT_TESTABLE, af_coherence_flagged=None,
                af_coherence_reason=config.AF_INACTIVE_REASON,
                **{f"{c}_{k}": v for c in ("neighbour", "moving_object", "time_cluster")
                   for k, v in (("result", config.PASSED), ("flagged", False), ("reason", "ok"))},
            ))
        lc_rows.extend(base_lc | dict(
            source_id=sid, transit_id=tid0 + b, origin="bucket", g_time=t_val,
            g_flux=10000.0, g_flux_error=10.0, g_mag=14.0, valid=True, in_window=False,
            marked=False, baseline=True, test4_mask_result=config.PASSED, test4_mask_reason="ok",
        ) for b, t_val in enumerate((2001.0, *(2003.0 + i for i in range(10))), 10))
        test_rows.extend(base_t | dict(
            source_id=sid, test_number=n, test_name=name,
            result=config.NOT_TESTABLE if n == 5 else config.PASSED,
            reason=config.AF_INACTIVE_REASON if n == 5 else "ok",
            pre_f5_result=config.NOT_TESTABLE if n == 5 else config.PASSED,
            pre_f5_reason=config.AF_INACTIVE_REASON if n == 5 else "ok",
        ) for n, name in enumerate(tables.TEST_NAMES, 1))
    _write("events/lightcurve.parquet", lc_rows, events.OUTPUTS["lightcurve"])
    _write("tests/scans.parquet", scan_rows, artefact_tests.SCAN_SCHEMA)
    _write("tests/tests.parquet", test_rows, artefact_tests.TEST_SCHEMA)
    base_esa = {f.name: None for f in fetch_esa.SCHEMAS["source"]}
    _write("esa/source.parquet",
           [base_esa | dict(source_id=sid, phot_g_mean_mag=14.0) for sid in (sid_pass, sid_bright)],
           fetch_esa.SCHEMAS["source"])
    (tmp_path / "tests" / "summary.json").write_text(
        json.dumps({"af_active": False, "k1_active": False, "calibration_sha256": None,
                    "test2_rule": config.TEST2_EPOCH_ASTROMETRY_RULE}),
        encoding="utf-8",
    )
    _install_synthetic_calibration_receipt(tmp_path)
    assert controls.tier_a_scan_recurrence_counts(tmp_path) == {(2, "REPEATED"): 1}


def test_repo_wide_tables_read_rows_matches_producer_schemas():
    """Repo-wide guard: every tables.read_rows call in cat1/ cloud/ tools/ matches its producer schema."""
    calls, violations = _check_read_rows_drift(_repo_sources())
    assert len(calls) >= 10, f"Expected at least 10 tables.read_rows call sites, found {len(calls)}"
    assert violations == [], "Producer/consumer schema drift detected:\n" + "\n".join(violations)
    for product, schema in tables.PRODUCT_SCHEMAS.items():
        assert product in PRODUCER_SCHEMAS, f"{product!r} missing from guard PRODUCER_SCHEMAS"
        assert schema == PRODUCER_SCHEMAS[product], f"tables.PRODUCT_SCHEMAS[{product!r}] drifted from producer"
        for field in schema:
            assert tables.input_type(field.name, product) == field.type


def test_input_type_and_guard_fail_closed_on_drift(tmp_path):
    """Negative tests: guard catches planted drift, and input_type/read_rows fail closed."""
    drifted_schema = pa.schema([
        pa.field("has_review_packet", pa.string()) if f.name == "has_review_packet" else f
        for f in candidates.CANDIDATE_SCHEMA
    ])
    _, drift_violations = _check_read_rows_drift(
        {"cat1/calibration/fake_consumer.py":
         "from .. import tables\ndef f(d): return tables.read_rows(d, 'candidates/candidates', ('has_review_packet',))\n"},
        producer_schemas={**PRODUCER_SCHEMAS, "candidates/candidates": drifted_schema},
    )
    assert any("has_review_packet" in v for v in drift_violations)

    _, missing_violations = _check_read_rows_drift(
        {"cat1/fake_consumer.py":
         "from cat1 import tables as t\ndef f(d): return t.read_rows(d, product='candidates/candidates', required=('no_such_col',))\n"},
    )
    assert any("no_such_col" in v for v in missing_violations)

    with pytest.raises(ValueError, match="not declared in producer schema"):
        tables.input_type("no_such_col", "candidates/candidates")
    with pytest.raises(ValueError, match="no declared producer schema"):
        tables.input_type("result", "unknown/product")
    with pytest.raises(ValueError, match="ambiguous"):
        tables.input_type("scan_pos_angle")
    with pytest.raises(ValueError, match="unknown column"):
        tables.input_type("totally_unknown_column")

    for name, dtype in (
        ("has_review_packet", pa.bool_()), ("detector_sign", pa.string()),
        ("detector_sign_source", pa.string()), ("legacy_note_sign", pa.string()),
        ("claim_sign_disagreement", pa.bool_()),
    ):
        assert tables.input_type(name) == dtype
    assert tables.input_type("scan_pos_angle", "events/marked") == pa.float64()
    assert tables.input_type("scan_pos_angle", "esa/ast") == pa.list_(pa.float64())

    (tmp_path / "candidates").mkdir()
    bad_schema = pa.schema([("source_id", pa.int64()), ("has_review_packet", pa.float64())])
    pq.write_table(pa.Table.from_pylist([{"source_id": 1, "has_review_packet": 1.0}], schema=bad_schema),
                   tmp_path / "candidates" / "candidates.parquet")
    with pytest.raises(ValueError, match="candidates/candidates.has_review_packet: expected bool, got double"):
        tables.read_rows(tmp_path, "candidates/candidates", ("has_review_packet",))
    with pytest.raises(ValueError, match="id column not declared as int64"):
        tables.read_rows(tmp_path, "candidates/candidates", (), ids=("source_id", "has_review_packet"))
