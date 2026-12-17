"""Exercise the local-only Gaia variability crossmatch with tiny staged Parquet files."""

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cat1 import fetch_esa_full as full
from cat1.fetch_bulk import region_code
from tools import count_known_variables as var


FOREIGN = 2**53
A, B, C, D, UNMATCHED = range(FOREIGN + 1, FOREIGN + 6)
REGION = region_code(A)[:4]
OTHER_REGION = "A123"
I, F, S, BOOL = pa.int64(), pa.float64(), pa.string(), pa.bool_()
TEST_CODE_COMMIT = "a" * 40


@pytest.fixture(autouse=True)
def code_commit_env(monkeypatch):
    """Keep tests hermetic when the repo root has no .git and WORK_CODE_SHA is stripped."""
    monkeypatch.setenv("WORK_CODE_SHA", TEST_CODE_COMMIT)


def sha256(body):
    return hashlib.sha256(body).hexdigest()


def stage_receipt_path(path):
    return path.with_suffix(".parquet.json")


def stage(root, product, partitions):
    paths = []
    checksums, sizes = [], []
    for i, (region, rows, fields) in enumerate(partitions):
        key = f"data/region={region}/sector_001/{product.name}_{i:03}.parquet"
        path = root / product.name / key
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=pa.schema(fields)), path, row_group_size=1)
        body = path.read_bytes()
        md5 = hashlib.md5(body, usedforsecurity=False).hexdigest()
        checksums.append(f"{md5} *./{key}\n")
        sizes.append(f"./{key}\t{len(body)}\n")
        record = dict(version=1, status="VERIFIED", md5_verified=True, path=key, url=product.base + key,
                      bytes=len(body), md5=md5, retrieved_utc="2026-12-05T00:00:00+00:00",
                      sha256=sha256(body), generation="12345")
        stage_receipt_path(path).write_text(json.dumps(record), encoding="ascii")
        paths.append(path)
    index = root / product.name / "_index"
    index.mkdir()
    receipt = {}
    for name, lines in zip(full.INDEX_NAMES, (checksums, sizes), strict=True):
        body = "".join(lines).encode()
        (index / name).write_bytes(body)
        receipt[name] = dict(url=product.base + name, retrieved_utc="2026-12-05T00:00:00+00:00",
                             bytes=len(body), sha256=sha256(body))
    (index / full.INDEX_RECEIPT).write_text(json.dumps(receipt), encoding="ascii")
    return paths


@pytest.fixture
def mirror(tmp_path, monkeypatch):
    def offline(*_, **__):
        pytest.fail("The counter must not open a network session or call gcloud")

    monkeypatch.setattr(full, "new_session", offline)
    monkeypatch.setattr(full, "run_gcloud", offline)
    roster, root, out = (tmp_path / name for name in ("roster.parquet", "mirror", "out"))
    pq.write_table(pa.table({"source_id": pa.array([D, A, B, C, A, C, UNMATCHED], type=I)}), roster)
    classifier = [("source_id", I), ("classifier_name", S), ("used_in_training", BOOL)]
    classifier_files = stage(root, var.CLASSIFIER, [
        (REGION, [dict(source_id=FOREIGN, classifier_best_class_name="NOT OUR SOURCE"),
                  dict(source_id=A, classifier_name="Ovr", classifier_best_class_name="ECL",
                       classifier_best_class_prob=.625, used_in_training=True),
                  dict(source_id=A, classifier_name="Multiclass", used_in_training=False),
                  dict(source_id=B, classifier_name="Ovr", classifier_best_class_name="  ",
                       classifier_best_class_prob=.75, used_in_training=False),
                  dict(source_id=D, classifier_name="Multiclass")],
         classifier + [("classifier_best_class_name", S), ("classifier_best_class_prob", pa.float32())]),
        (REGION, [dict(source_id=A, classifier_name="OvrCv", best_class_name="RR", best_class_score=.8),
                  dict(source_id=A, classifier_name="MulticlassCv", best_class_name="", best_class_score=float("nan")),
                  dict(source_id=B, classifier_name="OvrCv", best_class_name="RR", used_in_training=True)],
         classifier + [("best_class_name", S), ("best_class_score", F)]),
        (OTHER_REGION, [dict(source_id=5)], [("source_id", I)]),
    ])
    classifier_files[-1].unlink()  # The staged wave copied only roster regions.
    stage_receipt_path(classifier_files[-1]).unlink()
    binary = [("source_id", I), ("frequency", F), ("reference_time", F)]
    binary_files = stage(root, var.BINARY, [
        (REGION, [dict(source_id=A, frequency=.5), dict(source_id=C, frequency=.25, reference_time=4300),
                  dict(source_id=FOREIGN), dict(source_id=FOREIGN)], binary),
        (REGION, [dict(source_id=A, frequency=.5, reference_time=1100),
                  dict(source_id=A, frequency=.75, reference_time=1200)], binary),
    ])
    return roster, root, out, [*classifier_files[:-1], *binary_files]


def test_counts_int64_aliases_duplicates_units_and_input_hashes(mirror):
    roster, root, out, files = mirror
    result = var.run(roster, root, out)
    assert json.loads((out / var.SUMMARY_NAME).read_bytes()) == result
    assert (result["roster_targets"], result["roster_events"]) == (5, 7)
    assert result["in_vari_classifier"] == dict(targets=3, events=4)
    assert result["in_vari_eclipsing_binary"] == dict(targets=2, events=4)
    assert result["in_both"] == dict(targets=1, events=2)
    assert result["in_either"] == dict(targets=4, events=6)
    assert result["labelled_by_any_method"] == dict(targets=2, events=3)
    assert result["labelled_by_classifier_name"] == dict(
        Ovr=dict(targets=1, events=2), OvrCv=dict(targets=2, events=3),
        Multiclass=dict(targets=0, events=0), MulticlassCv=dict(targets=0, events=0))
    assert result["unlabelled_in_every_method"] == dict(targets=1, events=1)
    assert result["class_breakdown_by_classifier_name"] == dict(
        Ovr={"ECL": dict(targets=1, events=2)}, OvrCv={"RR": dict(targets=2, events=3)},
        Multiclass={}, MulticlassCv={})
    assert result["classifier_label_disagreement"] == dict(targets=1, events=2)
    assert result["vari_eclipsing_binary_duplicates"] == dict(targets=1, events=2, extra_rows=2)
    assert "class_breakdown" not in result and "missing_class" not in result
    assert result["files_read"] == result["md5_verified_count"] == 4
    assert result["input_object_hashes"]["roster"]["sha256"] == sha256(roster.read_bytes())
    staging_hashes = result["input_object_hashes"]["staging"]
    assert len(staging_hashes) == 14
    for product in (var.CLASSIFIER, var.BINARY):
        for name in (*full.INDEX_NAMES, full.INDEX_RECEIPT):
            key = f"{product.name}/_index/{name}"
            assert staging_hashes[key] == {"sha256": sha256((root / key).read_bytes())}
    for file in files:
        body = file.read_bytes()
        key = file.relative_to(root).as_posix()
        assert staging_hashes[key] == dict(
            md5=hashlib.md5(body, usedforsecurity=False).hexdigest(), sha256=sha256(body), bytes=len(body))
        assert staging_hashes[key + ".json"] == {"sha256": sha256(stage_receipt_path(file).read_bytes())}
    assert result["code_commit"] == TEST_CODE_COMMIT and len(result["code_commit"]) in (40, 64)
    assert datetime.fromisoformat(result["utc_time"]).utcoffset() == timezone.utc.utcoffset(None)

    table = pq.read_table(out / var.PARQUET_NAME)
    assert table.schema.equals(var.SCHEMA, check_metadata=True)
    assert table.schema.field("source_id").type == I
    assert table.schema.field("reference_time").metadata[b"time_scale"] == b"TCB"
    assert table.schema.field("classifier_results").type.value_type.field("best_class_score").metadata == {b"unit": b"1"}
    a, b, c, d, unmatched = table.to_pylist()
    assert [row["source_id"] for row in (a, b, c, d, unmatched)] == [A, B, C, D, UNMATCHED]
    assert float(A) == float(FOREIGN)
    assert a == dict(
        source_id=A, in_vari_classifier=True, in_vari_eclipsing_binary=True, frequency=.5, period=2.,
        reference_time=1100., classifier_results=[
            dict(classifier_name="Ovr", best_class_name="ECL", best_class_score=.625, used_in_training=True),
            dict(classifier_name="Multiclass", best_class_name=None, best_class_score=None, used_in_training=False),
            dict(classifier_name="OvrCv", best_class_name="RR", best_class_score=.8, used_in_training=None),
            dict(classifier_name="MulticlassCv", best_class_name=None, best_class_score=None, used_in_training=None),
        ])
    assert b["classifier_results"] == [
        dict(classifier_name="Ovr", best_class_name=None, best_class_score=.75, used_in_training=False),
        dict(classifier_name="OvrCv", best_class_name="RR", best_class_score=None, used_in_training=True)]
    assert b["period"] is None
    assert not c["in_vari_classifier"] and c["in_vari_eclipsing_binary"] and c["period"] == 4.
    assert d["in_vari_classifier"] and d["classifier_results"] == [
        dict(classifier_name="Multiclass", best_class_name=None, best_class_score=None, used_in_training=None)]
    assert unmatched == dict(source_id=UNMATCHED, in_vari_classifier=False, classifier_results=None,
                             in_vari_eclipsing_binary=False, frequency=None,
                             period=None, reference_time=None)


def test_same_method_rows_count_once_per_label_and_do_not_disagree_by_themselves(tmp_path):
    roster, root, out = (tmp_path / name for name in ("roster.parquet", "mirror", "out"))
    pq.write_table(pa.table({"source_id": pa.array([A, A, B, C, C, C, D], type=I)}), roster)
    stage(root, var.CLASSIFIER, [(REGION, [
        dict(source_id=A, classifier_name="Ovr", best_class_name="ECL"),
        dict(source_id=A, classifier_name="Ovr", best_class_name="ECL"),
        dict(source_id=A, classifier_name="Ovr", best_class_name="RR"),
        dict(source_id=A, classifier_name="OvrCv", best_class_name="  ", best_class_score=.7),
        dict(source_id=B, classifier_name="Ovr", best_class_name="RR"),
        dict(source_id=B, classifier_name="Other", best_class_name="RR"),
        dict(source_id=B, classifier_name="ExtraUnlabelled"),
        dict(source_id=B, best_class_name="ECL"),
        dict(source_id=C, classifier_name="  ", best_class_name="ECL", best_class_score=float("inf")),
    ], [("source_id", I), ("classifier_name", S), ("best_class_name", S), ("best_class_score", F)])])
    stage(root, var.BINARY, [(REGION, [dict(source_id=D)], [("source_id", I)])])

    result = var.run(roster, root, out)
    assert result["in_vari_classifier"] == result["labelled_by_any_method"] == dict(targets=3, events=6)
    assert result["labelled_by_classifier_name"] == dict(
        Ovr=dict(targets=2, events=3), OvrCv=dict(targets=0, events=0), Other=dict(targets=1, events=1),
        Multiclass=dict(targets=0, events=0), MulticlassCv=dict(targets=0, events=0),
        ExtraUnlabelled=dict(targets=0, events=0))
    assert result["class_breakdown_by_classifier_name"] == dict(
        Ovr={"ECL": dict(targets=1, events=2), "RR": dict(targets=2, events=3)}, OvrCv={},
        Other={"RR": dict(targets=1, events=1)}, Multiclass={}, MulticlassCv={}, ExtraUnlabelled={})
    assert result["unlabelled_in_every_method"] == result["classifier_label_disagreement"] == dict(targets=0, events=0)
    assert result["vari_eclipsing_binary_duplicates"] == dict(targets=0, events=0, extra_rows=0)
    a, b, c, d = pq.read_table(out / var.PARQUET_NAME).to_pylist()
    assert [row["best_class_name"] for row in a["classifier_results"]] == ["ECL", "ECL", "RR", None]
    assert b["classifier_results"][-1]["classifier_name"] is None
    assert c["classifier_results"] == [
        dict(classifier_name=None, best_class_name="ECL", best_class_score=None, used_in_training=None)]
    assert not d["in_vari_classifier"] and d["classifier_results"] is None


@pytest.mark.parametrize(("name", "alias", "dtype", "first", "second"), [
    ("best_class_name", "classifier_best_class_name", S, "ECL", "RR"),
    ("best_class_score", "classifier_best_class_prob", F, .25, .75),
])
def test_rejects_ambiguous_classifier_columns(tmp_path, name, alias, dtype, first, second):
    roster, root, out = (tmp_path / path for path in ("roster.parquet", "mirror", "out"))
    pq.write_table(pa.table({"source_id": pa.array([A], type=I)}), roster)
    stage(root, var.CLASSIFIER, [(REGION, [{"source_id": A, name: first, alias: second}],
                                  [("source_id", I), (name, dtype), (alias, dtype)])])
    stage(root, var.BINARY, [(REGION, [dict(source_id=A)], [("source_id", I)])])
    with pytest.raises(full.IntegrityError, match=f"VariClassifierResult/.*Ambiguous columns for {name}.*{alias}"):
        var.run(roster, root, out)
    assert not out.exists()


def test_rejects_non_boolean_training_field(tmp_path):
    roster, root, out = (tmp_path / name for name in ("roster.parquet", "mirror", "out"))
    pq.write_table(pa.table({"source_id": pa.array([A], type=I)}), roster)
    stage(root, var.CLASSIFIER, [(REGION, [dict(source_id=A, used_in_training="false")],
                                  [("source_id", I), ("used_in_training", S)])])
    with pytest.raises(full.IntegrityError, match="Unexpected type for used_in_training: string"):
        var.run(roster, root, out)
    assert not out.exists()


@pytest.mark.parametrize(("field", "value", "message"), [
    (None, None, "Missing staging receipt"),
    ("status", "FAILED", "Invalid staged receipt"),
    ("md5_verified", 1, "Invalid staged receipt"),
    ("adopted", "false", "Invalid staged receipt"),
    ("generation", 12345, "Invalid staged receipt"),
    ("sha256", "0" * 64, "Staged SHA-256 mismatch"),
])
def test_needed_partition_requires_valid_receipt(mirror, field, value, message):
    roster, root, out, files = mirror
    receipt = stage_receipt_path(files[0])
    if field is None:
        receipt.unlink()
    else:
        record = json.loads(receipt.read_bytes())
        record[field] = value
        receipt.write_text(json.dumps(record), encoding="ascii")
    with pytest.raises(full.IntegrityError, match=f"VariClassifierResult/.*{message}"):
        var.run(roster, root, out)
    assert not out.exists()


def test_md5_mismatch_fails_before_bad_parquet_is_read(mirror):
    roster, root, out, files = mirror
    path = files[-1]
    path.write_bytes(path.read_bytes()[:-1] + b"!")
    with pytest.raises(full.IntegrityError, match="VariEclipsingBinary/.*MD5 mismatch"):
        var.run(roster, root, out)
    assert not out.exists()


def test_index_receipt_mismatch_fails(mirror):
    roster, root, out, _ = mirror
    index = root / var.BINARY.name / "_index" / full.INDEX_NAMES[0]
    index.write_bytes(index.read_bytes() + b"\n")
    with pytest.raises(full.IntegrityError, match="Cached index receipt does not match _MD5SUM.txt"):
        var.run(roster, root, out)
    assert not out.exists()


def test_missing_needed_partition_fails(mirror):
    roster, root, out, files = mirror
    files[0].unlink()
    with pytest.raises(full.IntegrityError, match="VariClassifierResult/.*No such file"):
        var.run(roster, root, out)
    assert not out.exists()


@pytest.mark.parametrize("name", (var.PARQUET_NAME, var.SUMMARY_NAME))
def test_create_only_even_if_just_one_output_exists(mirror, name):
    roster, root, out, _ = mirror
    out.mkdir()
    existing = out / name
    existing.write_bytes(b"previous result")
    with pytest.raises(FileExistsError, match="Refusing to overwrite"):
        var.run(roster, root, out)
    assert existing.read_bytes() == b"previous result"
    assert list(out.iterdir()) == [existing]


@pytest.mark.parametrize("symlink", [False, True])
def test_non_directory_out_is_rejected_before_scanning(mirror, monkeypatch, symlink):
    roster, root, out, _ = mirror
    existing = out.with_name("existing") if symlink else out
    existing.write_bytes(b"keep")
    if symlink:
        out.symlink_to(existing)

    def unexpected_scan(*_):
        pytest.fail("A non-directory output path must be rejected before scanning")

    monkeypatch.setattr(var, "scan_product", unexpected_scan)
    with pytest.raises(FileExistsError, match="Refusing to use non-directory output path"):
        var.run(roster, root, out)
    assert existing.read_bytes() == b"keep"


def test_create_only_when_summary_appears_during_publish(mirror, monkeypatch):
    roster, root, out, _ = mirror
    link = os.link

    def racing_link(source, destination):
        if destination.name == var.SUMMARY_NAME:
            destination.write_bytes(b"concurrent output")
        link(source, destination)

    monkeypatch.setattr(os, "link", racing_link)
    with pytest.raises(FileExistsError):
        var.run(roster, root, out)
    assert (out / var.SUMMARY_NAME).read_bytes() == b"concurrent output"
    assert list(out.iterdir()) == [out / var.SUMMARY_NAME]


def test_rollback_preserves_summary_link_error_if_parquet_disappears(mirror, monkeypatch):
    roster, root, out, _ = mirror
    link = os.link
    error = FileExistsError("summary link failed")

    def racing_link(source, destination):
        if destination.name == var.SUMMARY_NAME:
            (out / var.PARQUET_NAME).unlink()
            raise error
        link(source, destination)

    monkeypatch.setattr(os, "link", racing_link)
    with pytest.raises(FileExistsError) as exc:
        var.run(roster, root, out)
    assert exc.value is error
    assert not list(out.iterdir())


def test_cli_native_period_and_nulls_without_optional_fields(tmp_path, monkeypatch):
    roster, root, out = (tmp_path / name for name in ("roster.parquet", "mirror", "out"))
    pq.write_table(pa.table({"source_id": pa.array([A, B], type=I)}), roster)
    stage(root, var.CLASSIFIER, [(REGION, [dict(source_id=B)], [("source_id", I)])])
    stage(root, var.BINARY, [(REGION, [dict(source_id=A, period=3., frequency=2.),
                                     dict(source_id=B, frequency=2.)],
                             [("source_id", I), ("period", F), ("frequency", F)])])
    monkeypatch.setenv("WORK_CODE_SHA", "a" * 40)
    result = subprocess.run([sys.executable, "-B", "-m", "tools.count_known_variables", "--roster", str(roster),
                             "--staging-root", str(root), "--out", str(out)],
                            cwd=Path(var.__file__).resolve().parents[1], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    a, b = pq.read_table(out / var.PARQUET_NAME).to_pylist()
    assert a["period"] == 3. and a["reference_time"] is None
    assert b["period"] is None and b["in_vari_classifier"] and b["classifier_results"] == [
        dict(classifier_name=None, best_class_name=None, best_class_score=None, used_in_training=None)]
    assert json.loads((out / var.SUMMARY_NAME).read_bytes())["code_commit"] == "a" * 40


def test_commit_id_refuses_without_git_or_valid_work_code_sha(tmp_path, monkeypatch):
    monkeypatch.delenv("WORK_CODE_SHA", raising=False)
    fake_tool = tmp_path / "code" / "tools" / "count_known_variables.py"
    fake_tool.parent.mkdir(parents=True)
    fake_tool.write_text("# git-free stub\n", encoding="utf-8")
    monkeypatch.setattr(var, "__file__", str(fake_tool))
    with pytest.raises(subprocess.CalledProcessError):
        var.commit_id()
    for bad in ("", "not-a-sha", "a" * 39, "A" * 40):
        monkeypatch.setenv("WORK_CODE_SHA", bad)
        with pytest.raises(ValueError, match="full Git commit hash"):
            var.commit_id()


def test_commit_id_reads_git_head_when_work_code_sha_is_unset(tmp_path, monkeypatch):
    monkeypatch.delenv("WORK_CODE_SHA", raising=False)
    repo = tmp_path / "repo"
    tool = repo / "tools" / "count_known_variables.py"
    tool.parent.mkdir(parents=True)
    tool.write_text("# stub\n", encoding="utf-8")
    git = ["git", "-C", str(repo)]
    subprocess.run([*git, "init", "-q"], check=True)
    subprocess.run([*git, "add", "."], check=True)
    subprocess.run([*git, "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                    "commit", "-q", "-m", "init"], check=True)
    head = subprocess.check_output([*git, "rev-parse", "--verify", "HEAD^{commit}"], text=True).strip()
    monkeypatch.setattr(var, "__file__", str(tool))
    assert var.commit_id() == head
