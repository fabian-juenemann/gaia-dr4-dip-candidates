"""Check Table 12 disclosure with small, synthetic in-memory records only."""

import csv
import hashlib
import io
import json
from contextlib import nullcontext

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cat1 import ai_review as ai, dr4_binary


# Synthetic IDs intentionally above 2**53, differing by one.
SID = "9007199254740993"
OTHER = "9007199254740992"
TIER_A = "TIER_A_GOLD"
HOLD = "TIER_B_SILVER_HOLD"
REPORT = b"# Synthetic only\r\n\r\nA mock dip had simulated supporting data.\r\n"


def historical(sid=SID, primary=TIER_A, secondary="", cohort="diagnostic_or_shallow_probes"):
    return dict.fromkeys(ai.TABLE_FIELDS, "") | {
        "gaia_dr4_source_id": sid, "primary_triage_verdict": primary,
        "blind_secondary_verdict": secondary, "final_catalog_tier": TIER_A,
        "discovery_cohort": cohort, "release": "4.0.0",
    }


def packet_row(key, sid=SID, primary=TIER_A, secondary="", origin=""):
    return dict.fromkeys(ai.LEDGER_FIELDS, "") | {
        "packet_key": key, "source_id": sid, "sol_verdict": primary, "astra_verdict": secondary,
        "astra_origin": origin, "track": "other_b",
    }


def binary_file(path, sids=(SID, OTHER)):
    """Constructed (C) Gaia DR4 binary rows: SID is an NSS SB1 source, OTHER has no binary sign."""
    rows = [dict(source_id=int(sid), gaia_dr4_veb=False, gaia_dr4_veb_period_d=None,
                 gaia_dr4_nss_solution_types="SB1" if sid == SID else None, gaia_dr4_vcr_ecl=False,
                 gaia_dr4_astrometry_origin="nss_two_body_orbit", gaia_dr4_known_binary_any=sid == SID)
            for sid in sids]
    pq.write_table(pa.Table.from_pylist(rows, schema=dr4_binary.SCHEMA), path)
    return str(path)


def csv_input(fields, rows):
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fields)
    writer.writeheader()
    writer.writerows(rows)
    buffer.seek(0)
    return buffer


def record(key, origin="sol_sync", decision=TIER_A, body=REPORT, sid=None, **extra):
    metadata = {
        "packet_key": key, "source_id": sid or key.rsplit("_", 1)[-1],
        "verdict": decision, "finished_utc": "2026-01-01T04:30:00+02:00", "rc": 0,
    } | extra
    return ai.make_record(key, origin, json.dumps(metadata).encode(), body)


def test_outputs_preserve_exact_ids_order_and_original_hash(tmp_path):
    first, second = f"b01_{SID}", f"b01_{OTHER}"
    table = ai.parse_table(csv_input(ai.TABLE_FIELDS, [historical(), historical(OTHER, "REJECT")]))
    rows, texts, summary = ai.build(table, {
        first: record(first, runner="gcp-linux-cloud-sol", effort="high"),
        second: record(second, decision="REJECT", packet_dir="/work/synthetic"),
    }, {})
    files = [io.StringIO(newline="") for _ in range(3)]
    with pytest.raises(ValueError, match="binary columns missing"):
        ai.write_disclosure(rows, texts, summary, *files)
    with pytest.raises(ValueError, match="lack Gaia DR4 binary columns"):
        ai.add_binary(rows, binary_file(tmp_path / "one.parquet", (SID,)))
    rows = ai.add_binary(rows, binary_file(tmp_path / "both.parquet"))
    ai.write_disclosure(rows, texts, summary, *files)
    result = list(csv.DictReader(io.StringIO(files[0].getvalue())))
    assert [r["gaia_dr4_source_id"] for r in result] == [SID, OTHER]
    assert [r["gaia_dr4_nss_solution_types"] for r in result] == ["SB1", ""]
    assert [r["gaia_dr4_known_binary_any"] for r in result] == ["True", "False"]
    assert [r["table12_row_number"] for r in result] == ["1", "2"]
    assert result[0]["old_primary_verdict"] == "TIER_A"
    assert result[0]["primary_review_timestamp_utc"] == "2026-01-01T02:30:00Z"
    assert result[0]["primary_reviewer_effort"] == "high"
    assert result[0]["primary_effort_evidence"] == "review_record"
    assert result[1]["primary_effort_evidence"] == "run_script_and_owner_statement"
    assert result[1]["primary_model_evidence"] == "run_script_and_owner_statement"
    assert result[1]["primary_review_input_evidence"] == "run_script"
    assert "model file opens not established" in result[1]["primary_review_input"]
    assert result[0]["primary_review_rationale"] == "A mock dip had simulated supporting data."
    assert result[0]["primary_rationale_file_sha256"] == hashlib.sha256(REPORT).hexdigest()
    assert result[0]["secondary_review_status"] == "not_done"
    assert "no_verdict_listed" in result[0]["secondary_missing_reason"]
    assert json.loads(files[1].getvalue().splitlines()[0])["text"] == REPORT.decode()
    assert json.loads(files[2].getvalue())["sources"] == 2


def test_missing_meta_and_missing_effort_are_not_inferred_for_secondary():
    one, two = f"b01_{SID}", f"b01_{OTHER}"
    table = [historical(secondary=TIER_A), historical(OTHER, secondary=HOLD)]
    sol = {one: record(one, body=None), two: record(two)}
    md_only = ai.make_record(one, "astra_local", rationale=REPORT + b"FINAL_VERDICT: TIER_A_GOLD\n")
    astra = {two: record(two, "astra_sync", HOLD, model="gpt-6.2-astra", blind=True)}
    rows, _, summary = ai.build(table, sol, astra, local={one: md_only})
    assert all(r["secondary_review_status"] == "done" for r in rows)
    assert rows[0]["secondary_verdict"] == "TIER_A"
    assert rows[0]["secondary_reviewer_model"] == rows[0]["secondary_review_timestamp_utc"] == ""
    assert "reviewer_model=metadata_missing" in rows[0]["secondary_missing_reason"]
    assert "review_input=runner_not_established" in rows[0]["secondary_missing_reason"]
    assert "reviewer_effort=field_absent_in_metadata" in rows[1]["secondary_missing_reason"]
    assert rows[1]["secondary_reviewer_effort"] == ""
    assert "rationale_file_sha256=markdown_missing" in rows[0]["primary_missing_reason"]
    assert summary["secondary_gap"]["gap_reason_counts"] == {"local_markdown_without_cloud_meta": 1}


def test_missing_record_keeps_historical_verdict_separate():
    key = f"b01_{SID}"
    rows, texts, summary = ai.build([historical(secondary=HOLD)], {key: record(key)}, {})
    assert rows[0]["old_secondary_verdict"] == "TIER_B_HOLD"
    assert rows[0]["secondary_verdict"] == ""
    assert rows[0]["secondary_review_status"] == "record_missing"
    assert "matching_review_record_missing" in rows[0]["secondary_missing_reason"]
    assert len(texts) == 1
    assert summary["passes"]["secondary"]["rows_without_record"] == 1


def test_review_text_without_explicit_verdict_is_preserved_but_does_not_confirm_review():
    key = f"b01_{SID}"
    md = ai.make_record(key, "astra_sync", rationale=REPORT + b"TIER_A_GOLD was discussed.")
    rows, texts, summary = ai.build([historical(secondary=TIER_A)], {key: record(key)}, {key: md})
    assert rows[0]["secondary_review_status"] == "record_missing"
    assert rows[0]["secondary_verdict"] == ""
    assert "no_completed_review_decision" in rows[0]["secondary_missing_reason"]
    assert len(texts) == 2
    assert summary["secondary_gap"]["gap_reason_counts"] == {"cloud_markdown_without_meta": 1}


def test_duplicate_source_can_be_linked_by_unique_verdict_matching():
    a, b = f"b01_{SID}", f"b02_{SID}"
    rows, _, summary = ai.build(
        [historical(primary=HOLD), historical()], {a: record(a), b: record(b, decision=HOLD)}, {},
    )
    assert [r["packet_key"] for r in rows] == [b, a]
    assert [r["match_status"] for r in rows] == ["unique_verdict_match"] * 2
    assert summary["duplicate_rows_beyond_first"] == summary["duplicate_sources"] == 1


def test_duplicate_source_can_be_linked_by_historical_public_cohort():
    a, b = f"b01_{SID}", f"f01_{SID}"
    rows, _, _ = ai.build(
        [historical(cohort="faint_allsky_dips"), historical()], {a: record(a), b: record(b)}, {},
    )
    assert [r["packet_key"] for r in rows] == [b, a]


def test_identical_duplicate_rows_are_ambiguous_without_validated_ledger():
    a, b = f"b01_{SID}", f"b02_{SID}"
    table = [historical(), historical()]
    sol = {b: record(b), a: record(a)}
    rows, texts, summary = ai.build(table, sol, {})
    assert [r["match_status"] for r in rows] == ["ambiguous"] * 2
    assert all(not r["packet_key"] and not r["primary_verdict"] for r in rows)
    assert len(texts) == 2
    assert summary["passes"]["primary"]["records_with_unresolved_row_link"] == 2
    ordered = [packet_row(a), packet_row(b)]
    ledger = ai.parse_ledger(csv_input(ai.LEDGER_FIELDS, ordered), table)
    rows, _, _ = ai.build(table, sol, {}, ledger=ledger)
    assert [r["packet_key"] for r in rows] == [a, b]
    assert all(r["match_status"] == "ledger_packet_order" for r in rows)
    with pytest.raises(ValueError, match="unique sorted key"):
        ai.parse_ledger(csv_input(ai.LEDGER_FIELDS, ordered[::-1]), table)


def test_schema_and_ledger_mismatch_fail_loudly():
    with pytest.raises(ValueError, match="CSV header"):
        ai.parse_table(io.StringIO("gaia_dr4_source_id,verdict\n"))
    with pytest.raises(ValueError, match="CSV row width"):
        ai.parse_table(io.StringIO(",".join(ai.TABLE_FIELDS) + "\nextra\n"))
    with pytest.raises(ValueError, match="does not match Table 12"):
        ai.parse_ledger(csv_input(ai.LEDGER_FIELDS, [packet_row(f"b01_{OTHER}", OTHER)]), [historical()])
    with pytest.raises(ValueError, match="packet key and metadata source_id disagree"):
        record(f"b01_{SID}", sid=OTHER)
    with pytest.raises(ValueError, match="explicit UTC offset"):
        record(f"b01_{SID}", finished_utc="2026-01-01T04:30:00")
    with pytest.raises(ValueError, match="unexpected metadata field"):
        record(f"b01_{SID}", unexpected="schema")


@pytest.mark.parametrize("sid", [9007199254740992.0, "9.007199254740993e15", "01", True, 2**63])
def test_reject_inexact_invalid_or_overflow_id(sid):
    with pytest.raises(ValueError, match="int64"):
        ai.source_id(sid)


def test_conflicting_verdicts_are_visible_and_not_overwritten():
    key = f"b01_{SID}"
    report = REPORT + b"**FINAL_VERDICT**: REJECT\n"
    rows, _, summary = ai.build([historical()], {key: record(key, decision=HOLD, body=report)}, {})
    assert rows[0]["old_primary_verdict"] == "TIER_A"
    assert rows[0]["primary_verdict"] == "TIER_B_HOLD"
    check = "table_record_conflict|metadata_markdown_conflict"
    assert rows[0]["primary_verdict_check"] == check
    assert summary["passes"]["primary"]["verdict_checks"] == {check: 1}


def test_cloud_selection_counterexample_does_not_get_input_attribution():
    key = f"b01_{SID}"
    rows, _, summary = ai.build(
        [historical(primary=HOLD, secondary=TIER_A)], {key: record(key, decision=HOLD)},
        {key: record(key, "astra_sync", model="gpt-6.2-astra", effort="xhigh", blind=True)},
    )
    assert rows[0]["secondary_review_input"] == ""
    assert rows[0]["secondary_review_input_evidence"] == "none"
    assert "cloud_selection_not_reconciled" in rows[0]["secondary_missing_reason"]
    assert summary["cloud_selection_exceptions"] == 1


def test_redactions_apply_to_full_text_and_excerpt_with_audit_hashes():
    key = f"b01_{SID}"
    body = (
        b'SyntheticLogin. See "C:\\Users\\SyntheticLogin\\Review Folder\\panel.png" and /work/synthetic/a.json.\n'
        b'Contact sample@example.invalid. "api_key": "mock-opaque-value". user: "Synthetic Alias"\n'
        b'Confirmed only for a mock event.\n'
    )
    rows, texts, summary = ai.build([historical()], {key: record(key, body=body)}, {})
    excerpt, text = rows[0]["primary_review_rationale"], texts[0]["text"]
    for private in ("SyntheticLogin", "Review Folder", "/work/", "sample@example.invalid",
                    "mock-opaque-value", "Synthetic Alias"):
        assert private not in excerpt
        assert private not in text
    assert texts[0]["redaction_counts"] == {"token": 1, "local_path": 2, "email": 1, "username": 2}
    assert rows[0]["primary_rationale_redacted"] == "true"
    assert summary["passes"]["primary"]["redactions_total"] == 6
    assert texts[0]["rationale_file_sha256"] == hashlib.sha256(body).hexdigest()
    assert texts[0]["redacted_text_sha256"] == hashlib.sha256(text.encode()).hexdigest()


def test_shadowed_local_report_and_record_without_row_are_counted():
    key, extra = f"b01_{SID}", f"b01_{OTHER}"
    cloud = {key: record(key, "astra_sync"), extra: record(extra, "astra_sync")}
    local = {key: ai.make_record(key, "astra_local", rationale=b"FINAL_VERDICT: REJECT\n")}
    rows, texts, summary = ai.build([historical(secondary=TIER_A)], {key: record(key)}, cloud, local)
    assert rows[0]["secondary_record_origin"] == "astra_sync"
    assert len(texts) == 3 and summary["rationale_texts"] == 4
    shadow = next(t["shadowed_local_report"] for t in texts if t["packet_key"] == key and t["pass"] == "secondary")
    assert shadow["record_state"] == "shadowed_local"
    assert shadow["text"] == "FINAL_VERDICT: REJECT\n"
    assert summary["passes"]["secondary"]["records_without_row_keys"] == [extra]
    assert summary["secondary_gap"]["local_markdown_shadowed_keys"] == [key]
    assert summary["secondary_gap"]["table_minus_cloud_meta"] == -1


def test_required_cli_arguments_write_three_outputs_without_implicit_inputs(monkeypatch, tmp_path):
    binary = binary_file(tmp_path / "binary.parquet")
    key = f"b01_{SID}"
    outputs = {}
    seen = []

    class MemoryPath:
        def __init__(self, path):
            self.path = path

        def __truediv__(self, name):
            return MemoryPath(f"{self.path}/{name}")

        def mkdir(self, *, parents, exist_ok):
            assert self.path == "synthetic-output" and parents and exist_ok

        def open(self, mode="r", **kwargs):
            if mode == "r":
                assert self.path == "synthetic-table.csv"
                return csv_input(ai.TABLE_FIELDS, [historical()])
            if mode == "rb":
                return io.BytesIO(outputs[self.path].getvalue().encode("utf-8"))
            assert mode == "w"
            outputs[self.path] = io.StringIO(newline="")
            return nullcontext(outputs[self.path])

    def load(path, origin):
        seen.append((path.path, origin))
        return {key: record(key)} if origin == "sol_sync" else {}

    monkeypatch.setattr(ai, "Path", MemoryPath)
    monkeypatch.setattr(ai, "load_records", load)
    ai.main(["--table12", "synthetic-table.csv", "--sol", "synthetic-sol", "--astra",
             "synthetic-astra", "--out", "synthetic-output", "--dr4-binary", binary])
    assert seen == [("synthetic-sol", "sol_sync"), ("synthetic-astra", "astra_sync")]
    assert sorted(outputs) == [
        "synthetic-output/12_ai_review_v1.csv", "synthetic-output/12b_ai_review_texts.jsonl",
        "synthetic-output/12c_ai_review_summary.json", "synthetic-output/SHA256SUMS",
    ]
    assert SID in outputs["synthetic-output/12_ai_review_v1.csv"].getvalue()
    assert json.loads(outputs["synthetic-output/12c_ai_review_summary.json"].getvalue())["rows"] == 1


def test_cli_loads_synthetic_review_metadata_and_markdown_from_disk(tmp_path):
    key = f"b01_{SID}"
    table, sol, astra, out = (tmp_path / name for name in ("table.csv", "sol", "astra", "output"))
    table.write_text(csv_input(ai.TABLE_FIELDS, [historical(secondary=TIER_A)]).getvalue(), encoding="utf-8", newline="")
    reports = {"sol_sync": REPORT, "astra_sync": b"# Synthetic secondary\n\nIndependent mock report.\n"}
    for folder, origin, effort in ((sol, "sol_sync", "high"), (astra, "astra_sync", "xhigh")):
        folder.mkdir()
        (folder / f"{key}.meta.json").write_text(json.dumps({
            "packet_key": key, "source_id": SID, "verdict": TIER_A, "rc": 0,
            "effort": effort, "finished_utc": "2026-01-01T04:30:00+02:00",
        }), encoding="utf-8")
        (folder / f"{key}.md").write_bytes(reports[origin])

    ai.main(["--table12", str(table), "--sol", str(sol), "--astra", str(astra), "--out", str(out),
             "--dr4-binary", binary_file(tmp_path / "binary.parquet")])
    with (out / "12_ai_review_v1.csv").open(encoding="utf-8", newline="") as handle:
        [result] = csv.DictReader(handle)
    assert result["gaia_dr4_source_id"] == SID
    for prefix, origin, effort in (("primary", "sol_sync", "high"), ("secondary", "astra_sync", "xhigh")):
        assert result[f"{prefix}_record_origin"] == origin
        assert result[f"{prefix}_reviewer_effort"] == effort
        assert result[f"{prefix}_review_timestamp_utc"] == "2026-01-01T02:30:00Z"
        assert result[f"{prefix}_rationale_file_sha256"] == hashlib.sha256(reports[origin]).hexdigest()
    texts = [json.loads(line) for line in (out / "12b_ai_review_texts.jsonl").read_text(encoding="utf-8").splitlines()]
    assert {row["record_origin"]: row["text"] for row in texts} == {
        origin: report.decode() for origin, report in reports.items()
    }
    assert json.loads((out / "12c_ai_review_summary.json").read_bytes())["rows"] == 1
    # relchain2 M1: the folder's SHA256SUMS is the hash tools/release_chain.py checks Table 12 against.
    assert (out / "SHA256SUMS").read_text(encoding="utf-8") == "".join(
        f"{hashlib.sha256((out / name).read_bytes()).hexdigest()}  {name}\n" for name in ai.AI_REVIEW_OUTPUTS)


def test_hash_keys_have_no_cohort_and_cannot_steal_a_sibling_row():
    assert ai.cohort_from_key("f" + "0" * 63) is None
    assert ai.cohort_from_key("e" + "1" * 63) is None


def test_username_labels_in_json_and_markdown_are_redacted():
    for text in ('"username": "Synthetic' + 'Person"', "**user**: Synthetic" + "Person"):
        clean, counts = ai.redact(text)
        assert "SyntheticPerson" not in clean and counts["username"] == 1


def test_generic_home_folder_names_are_not_logins():
    assert "gaia" in ai.GENERIC_HOME_NAMES and "runner" in ai.GENERIC_HOME_NAMES

