"""Private, read-only candidate comparison. No CLI or release writer.

Owner K16REG (a), 2026-12-13, item 2, chosen after seeing DR4 data.
SCWAHL (a): "mit denselben Daten vergleichen". See scoring_pair for provenance.
"""
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from . import calibration_receipt as cr, candidates, dza_runlist, scoring_pair as pair, tiers
from .scoring_pair import _check


def code_sha256():
    """Technical: digest of comparison and reader sources in a frozen checkout."""
    modules = (pair, cr, candidates, dza_runlist, tiers, pair.cfg, pair.tier_evidence, pair.scope)
    pins = {m.__name__: cr.file_sha256(m.__file__) for m in modules}
    return pair._digest({**pins, __name__: cr.file_sha256(__file__)})


def _read_candidates(root, members, *, expected_sha256):
    path = tiers._check_regular_file(root / cr.STAGE1_INPUT_PATHS["candidates"], "candidates")
    rows = candidates.parquet_rows(path, candidates.CANDIDATE_SCHEMA)
    _check(cr.file_sha256(path) == expected_sha256, "candidate digest differs from event inputs")
    ids, _ = candidates.split_roster_ids(rows, require_origin_flags=True)
    cr._same_keys(ids, members, "run list")
    for row in rows:
        origin = members[row["source_id"]]
        _check(all(row[k] == v for k, v in origin.items()), "candidate origin differs from run list")
    return {row["source_id"]: row for row in rows}


def _id_schema(path, *fields):
    # Check types before the standard bulk readers convert IDs to Python integers.
    schema = pq.read_schema(path)
    _check(all(name in schema.names and schema.field(name).type == pa.int64() for name in fields),
           f"Expected int64 identifiers in {path.name}")


def _magnitudes(root, entry):
    relative = cr.STAGE2_INPUT_PATHS["esa_source"]
    path = cr.checked_regular_file(root, relative, "source G")
    pin, _ = cr.validate_digest_entry(entry, "source G")
    if path is None:
        _check(pin is None, "missing pinned source G")
        return {}
    _id_schema(path, "source_id")
    rows = pq.read_table(path, columns=["source_id", "phot_g_mean_mag"]).to_pylist()
    _check(cr.file_sha256(path) == pin, "source G changed during comparison")
    indexed = cr._indexed(rows, ("source_id",), "source G")
    _check(all(tiers._is_int64_id(sid) for sid in indexed), "invalid source G identity")
    return {sid: row["phot_g_mean_mag"] for sid, row in indexed.items()}


def _read_evidence(root, ids, receipt):
    proof = cr.check_colour_producer(root, receipt)
    for folder, products in (("events", cr.EVENT_OUTPUT_NAMES), ("tests", cr.TEST_OUTPUT_NAMES)):
        for name in products:
            path = tiers._check_regular_file(root / folder / f"{name}.parquet", name)
            fields = ("source_id", "transit_id") if name in ("marked", "lightcurve") else ("source_id",)
            _id_schema(path, *fields)
    original = cr.colour_artefact_rows(root, sorted(ids), receipt=receipt)[0]
    tests = {sid: {i: original[sid, i] for i in pair.TESTS} for sid in ids}
    events = cr._indexed(pq.read_table(root / "events/sources.parquet").to_pylist(), ("source_id",), "events")
    cr._same_keys(events, ids, "events")
    transits = tiers._cli_read_bulk_lightcurves(root, ids)
    scans = tiers._cli_read_scan_outcomes(root, ids)
    mags = _magnitudes(root, proof["stage2_inputs"]["esa_source"])
    for folder in ("events", "tests"):
        for key, digest in proof[f"{folder}_outputs"].items():
            name = key.removesuffix("_sha256")
            _check(cr.file_sha256(root / folder / f"{name}.parquet") == digest,
                   f"{name} changed during comparison")
    return dict(events=events, tests=tests, transits=transits, scans=scans, magnitudes=mags, provenance=proof)


def _load(data, runlist_path, receipt):
    root = Path(data)
    roster, members = candidates.load_verified_runlist(runlist_path)
    summary = cr.checked_regular_file(root, "candidates/summary.json", "candidate summary")
    if summary is not None:
        values, _ = tiers._parse_json_obj(summary.read_bytes(), "candidate summary")
        # candidates.build and tiers.build_tiers_from_data use different key spellings.
        for key in ("runlist_sha256", "run_list_sha256"):
            _check(values.get(key, roster.sha256) == roster.sha256, "candidate summary run list mismatch")
    inputs = _read_evidence(root, set(members), receipt)
    pin, _ = cr.validate_digest_entry(inputs["provenance"]["stage1_inputs"]["candidates"], "candidates")
    rows = _read_candidates(root, members, expected_sha256=pin)
    return dict(runlist=roster, candidates=rows, receipt=receipt, **inputs)


def compare_from_data(data, *, runlist_path, receipt, expected_code_sha256):
    """Use one frozen tree, an admitted receipt and an independently pinned code digest."""
    _check(code_sha256() == expected_code_sha256, "comparison code digest mismatch")
    return pair.compare_runlist(code_sha256=expected_code_sha256, **_load(data, runlist_path, receipt))


def tables_code_sha256():
    """Technical: extend the compact digest with table, quota and reader helpers."""
    from tools import backup_manifest
    from . import colour_controls, extract_packets, scoring_table

    modules = (scoring_table, colour_controls, colour_controls.controls, backup_manifest, extract_packets)
    return pair._digest(dict(comparison=code_sha256(),
                             helpers={m.__name__: cr.file_sha256(m.__file__) for m in modules}))


def _check_projection(sid, comparison, projected):
    _check(comparison["source_id"] == sid and set(projected) == set(pair.POLICIES),
           "wrong table assignment")
    for policy in pair.POLICIES:
        row = projected[policy]
        fields = (*pair.STAGES, "class_reason", "ceiling_clamped", "blocked_by_d12_interim", "evidence_status")
        _check(row["source_id"] == sid and row["n_distinct_scans"] == comparison["n_distinct_scans"]
               and all(row[k] == comparison[policy][k] for k in fields),
               "wrong table assignment")


class _ReleaseTrace(list):
    """Only allocated inside the registered release path. Never a source of approval."""

    def __init__(self, data):
        import os
        from tools import run_class

        _check(os.environ.get("RUN_CLASS") == "RELEASE"
               and tiers._resolve_cli_run_class(data, "RELEASE") == "RELEASE", "release class required")
        run_class.require_ccd_rule_decided()
        self.ledger = run_class.verify_release_ledger(Path(__file__).resolve().parents[1])
        super().__init__()


def _collect_tables(expected, *, candidates, events, tests, transits, scans, magnitudes, receipt,
                    _quota_trace=None):
    """Project one pair at a time. Never retain the typed evidence for the entire roster."""
    from . import colour_controls, scoring_table

    if _quota_trace is not None:
        import os
        from dataclasses import asdict
        mode = os.environ.get("RUN_CLASS")
        probe = mode == "PROBE" and type(_quota_trace) is list
        release = mode == "RELEASE" and type(_quota_trace) is _ReleaseTrace and bool(_quota_trace.ledger)
        _check((probe or release) and not _quota_trace, "fresh probe trace required")
    rows = []
    tables = {policy: [] for policy in pair.POLICIES}

    def quota_inputs():
        for sid in sorted(expected):
            candidate, event, original = candidates[sid], events[sid], tests[sid]
            comparison, details = pair.compare_source_full(
                candidate=candidate, event=event, tests=original, transits=transits[sid],
                scans=scans[sid], magnitude=magnitudes.get(sid), receipt=receipt)
            # tier_rows checks both arms against the same source, inputs and policy.
            projected = scoring_table.tier_rows(candidate=candidate, event=event, tests=original,
                                                comparison=comparison, details=details)
            _check_projection(sid, comparison, projected)
            if _quota_trace is not None:
                _check(all(type(details[p]["quota"]) is tiers.TierAGateDecision for p in pair.POLICIES),
                       "missing measured gate")
                _quota_trace.append(dict(source_id=sid, input_sha256=comparison["input_sha256"],
                                         n_distinct_scans=event["n_distinct_scans"],
                                         recurrence=event["recurrence"],
                                         **{p: asdict(details[p]["quota"]) for p in pair.POLICIES}))
            rows.append(comparison)
            for policy in pair.POLICIES:
                tables[policy].append(projected[policy])
            yield dict(n_distinct_scans=event["n_distinct_scans"], recurrence=event["recurrence"], **details)

    quota_counts = colour_controls._counts(quota_inputs())
    return dict(rows=rows, summary=pair.summarise(rows, expected), tables=tables, quota_counts=quota_counts)


def _compare_tables(*, runlist, candidates, events, tests, transits, scans, magnitudes,
                    receipt, provenance, code_sha256, _quota_trace=None):
    """Apply the full comparison guards to one already loaded, frozen input set."""
    _check(tables_code_sha256() == code_sha256, "table code digest mismatch")
    expected, binding = pair._prepare_runlist(
        runlist=runlist, candidates=candidates, events=events, tests=tests, transits=transits,
        scans=scans, receipt=receipt, provenance=provenance, code_sha256=code_sha256)
    result = _collect_tables(expected, candidates=candidates, events=events, tests=tests, transits=transits,
                             scans=scans, magnitudes=magnitudes, receipt=receipt, _quota_trace=_quota_trace)
    binding["inputs_sha256"] = pair._digest([(r["source_id"], r["input_sha256"]) for r in result["rows"]])
    return dict(binding=binding, **result)


def compare_tables_from_data(data, *, runlist_path, receipt, expected_code_sha256):
    """Return two in-memory tier tables and separate targets, without drawing or writing."""
    _check(tables_code_sha256() == expected_code_sha256, "table code digest mismatch")
    return _compare_tables(code_sha256=expected_code_sha256, **_load(data, runlist_path, receipt))
