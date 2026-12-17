"""Verify evaluation maths and rejection paths using synthetic fixtures only."""

import csv
import hashlib
import json

import numpy as np
import pytest

from cat1 import evaluate_review as evaluation
from cat1.config import REVIEW_SEED, REVIEW_SIZE
from cat1.review_kit import ANSWER_FIELDS, KIT_SUPPORT, code_for
from conftest import write_release_manifest


IDS = [str(9_000_000_000_040_000_010 + i) for i in range(3)]
SYNTHETIC_ANSWERS = [
    ("R001", "artefact", "scan angle", "", "2", "SYNTHETIC, example", ""),
    ("R002", "unclear", "", "", "1", "SYNTHETIC\r\nmultiline", ""),
    ("R003", "likely real", "", "", "3", "SYNTHETIC", ""),
]
SYNTHETIC_SECOND = [
    ("R001", "artefact", "other", "SYNTHETIC reason", "2", "", "SYNTHETIC later talk"),
    ("R002", "likely real", "", "", "3", "", ""),
    ("R003", "likely real", "", "", "3", "SYNTHETIC", ""),
]


def input_csv(path, fields, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        stream.write(evaluation.SYNTHETIC + "\n")
        writer = csv.writer(stream)
        writer.writerow(fields)
        writer.writerows(rows)


@pytest.fixture
def synthetic(tmp_path):
    write_release_manifest(tmp_path)
    kit = tmp_path / "synthetic_kit"
    kit.mkdir()
    mapping = [{"code": code_for(index), "source_id": sid} for index, sid in enumerate(IDS, 1)]
    hashes = {}
    # These opaque stub bytes test the seal checker, not PNG decoding.
    for name in (*KIT_SUPPORT, *(row["code"] + ".png" for row in mapping)):
        content = f"{evaluation.SYNTHETIC}\n{name}\n".encode()
        (kit / name).write_bytes(content)
        hashes[name] = hashlib.sha256(content).hexdigest()
    key = tmp_path / "synthetic_key.json"
    key.write_text(json.dumps({
        "seed": REVIEW_SEED, "population_size": len(IDS), "numpy_version": np.__version__,
        "population_sha256": hashlib.sha256("".join(f"{sid}\n" for sid in IDS).encode()).hexdigest(),
        "mapping": mapping, "kit_sha256": hashes,
    }))
    first, second = tmp_path / "synthetic_first.csv", tmp_path / "synthetic_second.csv"
    input_csv(first, ANSWER_FIELDS, SYNTHETIC_ANSWERS)
    input_csv(second, ANSWER_FIELDS, reversed(SYNTHETIC_SECOND))
    ai = tmp_path / "synthetic_ai.csv"
    input_csv(ai, ("source_id", "verdict"), [(IDS[0], "TIER_B_HOLD"), (IDS[1], "TIER_A")])
    return tmp_path, (first, second), key, kit, ai


def read_output(path):
    with path.open(encoding="utf-8", newline="") as stream:
        assert stream.readline().rstrip("\r\n") == evaluation.SYNTHETIC
        return list(csv.DictReader(stream))


def test_synthetic_evaluation(synthetic):
    data, (first, second), key, kit, ai = synthetic
    evaluation.main(["--data", str(data), "--answers", str(first), str(second), "--key", str(key),
                     "--kit", str(kit), "--ai-verdicts", str(ai), "--synthetic-test"])
    out = data / "review_evaluation"
    assert {path.name for path in out.iterdir()} == {
        "rates.csv", "human_vs_ai.csv", "ai_missing.csv", "judgements.csv", "disagreements.csv", "summary.json",
    }
    for path in out.iterdir():
        assert evaluation.SYNTHETIC in path.read_text(encoding="utf-8")
    summary = json.loads((out / "summary.json").read_text())
    assert summary["sample_size"] == 3 and summary["reviewers"] == 2
    assert summary["cohen_kappa"] == pytest.approx(0.5)
    assert summary["observed_agreement"] == pytest.approx(2 / 3)
    assert summary["chance_agreement"] == pytest.approx(1 / 3)
    assert summary["category_disagreements"] == 1
    assert summary["ai_paired_sources"] == 2 and summary["ai_missing_sources"] == 1
    rates = {(row["reviewer"], row["measure"]): row for row in read_output(out / "rates.csv")}
    assert len(rates) == 8
    for measure, count in (("artefact", 1), ("unclear", 1), ("best_case", 1), ("worst_case", 2)):
        row = rates["1", measure]
        assert float(row["share"]) == count / 3
        assert float(row["fpc_wilson95_low"]) == float(row["fpc_wilson95_high"]) == count / 3
        assert float(row["wilson95_low"]) < count / 3 < float(row["wilson95_high"])
    rows = read_output(out / "human_vs_ai.csv")
    counts = {(row["reviewer"], row["human_category"], row["ai_verdict"]): int(row["count"]) for row in rows}
    assert len(counts) == 12 and sum(counts.values()) == 4
    assert counts["1", "unclear", "TIER_A"] == 1
    assert counts["2", "likely real", "TIER_A"] == 1
    assert counts["1", "artefact", "TIER_B_HOLD"] == counts["2", "artefact", "TIER_B_HOLD"] == 1
    assert read_output(out / "ai_missing.csv") == [{"code": "R003", "reason": "no_verdict_row"}]
    judgements = read_output(out / "judgements.csv")
    assert len(judgements) == 6
    assert judgements[1]["comment"] == "SYNTHETIC\r\nmultiline"
    assert judgements[0]["reason"] == "scan angle"
    assert judgements[3]["reason"] == "other" and judgements[3]["discussion"] == "SYNTHETIC later talk"
    differing = read_output(out / "disagreements.csv")
    assert [(row["code"], row["fields_differ"]) for row in differing] == [
        ("R001", "reason|other_reason|comment"), ("R002", "category|confidence|comment"),
    ]


def test_wilson_and_finite_population():
    assert evaluation.wilson(20, REVIEW_SIZE) == pytest.approx((0.13336693, 0.28882917))
    assert evaluation.wilson(0, 0) == (None, None)
    assert evaluation.wilson(0, 5)[0] == 0
    assert evaluation.wilson(5, 5)[1] == 1
    assert evaluation.wilson(np.int64(2), np.int64(4), z=0.0) == (0.5, 0.5)
    rows = {"R001": {"category": "artefact"}, "R002": {"category": "unclear"}}
    first = next(evaluation.rate_rows([rows], 2, 3))
    assert first[5] < first[7] < 0.5 < first[8] < first[6]
    one = next(evaluation.rate_rows([{"R001": rows["R001"]}], 1, 1))
    assert one[-2:] == (1, 1)


def test_synthetic_one_reviewer_no_ai_pairs(synthetic):
    data, (first, _), key, kit, ai = synthetic
    input_csv(ai, ("source_id", "verdict"), [(IDS[0], "")])
    summary = evaluation.evaluate(data, [first], key, kit, ai, synthetic_test=True)
    assert summary["cohen_kappa"] is None
    assert summary["kappa_missing_reason"] == "only one reviewer"
    assert summary["ai_comparison_missing_reason"] == "no sampled AI verdicts"
    out = data / "review_evaluation"
    assert not (out / "disagreements.csv").exists()
    assert read_output(out / "human_vs_ai.csv") == []
    assert read_output(out / "ai_missing.csv")[0]["reason"] == "empty_verdict"


def test_undefined_kappa_has_reason():
    verdicts = {"R001": {"category": "unclear"}, "R002": {"category": "unclear"}}
    result = evaluation.kappa(verdicts, verdicts, verdicts)
    assert result["cohen_kappa"] is None
    assert result["kappa_missing_reason"] == "chance agreement is one"
    assert result["observed_agreement"] == 1


@pytest.mark.parametrize(("problem", "error"), [
    ("incomplete", "incomplete answer sheet"),
    ("duplicate", "duplicate answer"),
    ("unknown_code", "unknown review code"),
    ("unknown_category", "unknown category"),
    ("confidence", "unknown category or confidence"),
    ("missing_reason", "invalid artefact reason"),
    ("other_reason", "invalid other_reason"),
    ("spurious_reason", "invalid artefact reason"),
    ("altered_panel", "hash mismatch"),
    ("altered_protocol", "hash mismatch"),
    ("missing_panel", "kit file set changed"),
    ("duplicate_ai", "duplicate source_id in AI"),
    ("unknown_ai", "unknown AI verdict"),
    ("float_id", "exact positive decimal int64"),
    ("overflow_id", "exceeds signed int64"),
    ("duplicate_key", "duplicate source_id in key"),
    ("no_mode", "choose exactly one"),
    ("both", "choose exactly one"),
    ("synthetic_as_real", "synthetic input"),
])
def test_synthetic_invalid_inputs(synthetic, problem, error):
    data, (first, _), key, kit, ai = synthetic
    rows = SYNTHETIC_ANSWERS.copy()
    mode = {"synthetic_test": True}
    if problem == "incomplete":
        rows.pop()
    elif problem == "duplicate":
        rows.append(rows[0])
    elif problem == "unknown_code":
        rows[0] = ("R999", *rows[0][1:])
    elif problem == "unknown_category":
        rows[0] = ("R001", "cannot be judged", "", "", "2", "", "")
    elif problem == "confidence":
        rows[0] = ("R001", "unclear", "", "", "0", "", "")
    elif problem == "missing_reason":
        rows[0] = ("R001", "artefact", "", "", "1", "", "")
    elif problem == "other_reason":
        rows[0] = ("R001", "artefact", "other", "  ", "1", "", "")
    elif problem == "spurious_reason":
        rows[0] = ("R001", "unclear", "scan angle", "", "1", "", "")
    elif problem in {"altered_panel", "altered_protocol"}:
        (kit / ("R001.png" if problem == "altered_panel" else "protocol.html")).write_bytes(b"synthetic edit")
    elif problem == "missing_panel":
        (kit / "R003.png").unlink()
    elif problem == "duplicate_ai":
        input_csv(ai, ("source_id", "verdict"), [(IDS[0], "REJECT"), (IDS[0], "REJECT")])
    elif problem == "unknown_ai":
        input_csv(ai, ("source_id", "verdict"), [(IDS[0], "not_a_verdict")])
    elif problem in {"float_id", "overflow_id"}:
        invalid = "9.0e18" if problem == "float_id" else str(1 << 63)
        input_csv(ai, ("source_id", "verdict"), [(invalid, "REJECT")])
    elif problem == "duplicate_key":
        payload = json.loads(key.read_text())
        payload["mapping"][1]["source_id"] = payload["mapping"][0]["source_id"]
        key.write_text(json.dumps(payload))
    elif problem == "no_mode":
        mode = {}
    elif problem == "both":
        mode["real_reviews"] = True
    elif problem == "synthetic_as_real":
        mode = {"real_reviews": True}
    input_csv(first, ANSWER_FIELDS, rows)
    with pytest.raises(ValueError, match=error):
        evaluation.evaluate(data, [first], key, kit, ai, **mode)
    assert not (data / "review_evaluation").exists()
