import hashlib
import json
import subprocess

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

pytest.importorskip("sklearn")

from sklearn.ensemble._hist_gradient_boosting import gradient_boosting

from cat1 import classifier as c1


COMMIT = "a" * 40
CELL_WIDTH = 1 << 47
SPLIT_CELL_OFFSET = {"train": 0, "validation": 1, "test": 2, "blind": 3, "candidate": 4}
ITEM_SCHEMA = pa.schema([
    ("item_id", pa.string()), ("source_id", pa.int64()), ("label", pa.string()),
    ("artefact_type", pa.string()), ("split", pa.string()), ("g_mag", pa.float64()),
    ("bp_rp", pa.float64()),
])
FEATURE_SCHEMA = pa.schema([
    ("item_id", pa.string()), ("colour_ratio", pa.float64()), ("mark_count", pa.int32()),
    ("missing_reason", pa.string()),
])


def synthetic(data, *, reverse=False, holdouts=True):
    data.mkdir(exist_ok=True)
    items, features = [], []

    def add(split, label, kind, value, n=1):
        for i in range(n):
            number = len(items)
            item_id = f"{split}-{number:04d}"
            source_id = 4_000_000_000_000_000_001 + number + SPLIT_CELL_OFFSET[split] * CELL_WIDTH
            items.append(dict(item_id=item_id, source_id=source_id,
                              label=label, artefact_type=kind, split=split))
            features.append(dict(item_id=item_id, colour_ratio=value, mark_count=None if i == 0 else 2,
                                 missing_reason="No marked transits measured." if i == 0 else None))

    for split, count in (("train", 60), ("validation", 20)):
        add(split, "NO_DIP", None, 0.0, count)
        for artefact in c1.ARTEFACT_TYPES[:3]:
            add(split, "ARTEFACT", artefact, 1.0, count // 3)
        add(split, "REAL", None, 2.0, count)
    if holdouts:
        for split in ("test", "blind"):
            add(split, "NO_DIP", None, 0.0)
            add(split, "ARTEFACT", "colour", 1.0)
            add(split, "ARTEFACT", "scan_angle", 1.0)
            add(split, "REAL", None, 2.0)
        add("test", "ARTEFACT", "flagged", 1.0)
        # A genuinely unseen artefact mimics the REAL feature vector.
        add("test", "ARTEFACT", "single_fov", 2.0)
        add("blind", None, None, 2.0)
        add("candidate", None, None, 2.0)

    if reverse:
        items.reverse()
    else:
        features.reverse()
    paths = data / "items.parquet", data / "features.parquet"
    pq.write_table(pa.Table.from_pylist(items, schema=ITEM_SCHEMA), paths[0])
    pq.write_table(pa.Table.from_pylist(features, schema=FEATURE_SCHEMA), paths[1])
    return paths


@pytest.fixture
def bundle(tmp_path):
    items, features = synthetic(tmp_path)
    manifest = c1.train(tmp_path, items, features, commit=COMMIT)
    return tmp_path, items, features, manifest


def test_threshold_is_smallest_inclusive_cutoff():
    negative = [0.1] * 98 + [0.8, 0.9]
    threshold = c1.likely_real_threshold(negative)
    assert threshold == np.nextafter(0.8, np.inf)
    assert np.count_nonzero(np.array(negative) >= threshold) == 1
    assert np.count_nonzero(np.array(negative) >= np.nextafter(threshold, 0)) == 2
    assert c1.likely_real_threshold([0.1] * 98 + [0.9, 0.9]) == np.nextafter(0.9, np.inf)
    assert c1.likely_real_threshold([0.1] * 98 + [0.9]) == np.nextafter(0.9, np.inf)
    assert c1.likely_real_threshold([0.0]) == np.nextafter(0.0, np.inf)


@pytest.mark.parametrize("negative", [[], [np.nan], [1.01], [1.0]])
def test_threshold_rejects_undefined_or_impossible_calibration(negative):
    with pytest.raises(ValueError):
        c1.likely_real_threshold(negative)


def test_fit_reads_only_train_and_validation_before_freeze(tmp_path, monkeypatch):
    items, features = synthetic(tmp_path)
    read = pq.read_table
    fit = c1.HistGradientBoostingClassifier.fit
    predict = c1.HistGradientBoostingClassifier.predict_proba
    reads, predictions = [], []
    out = tmp_path / "classifier"

    def read_guard(path, *, columns, filters):
        assert not out.exists()
        assert filters[0][0] in ("split", "item_id")
        allowed = ("train", "validation")
        if path == items:
            assert filters[0][2] in allowed
            reads.append(filters[0][2])
        elif path == features:
            assert all(key.startswith(allowed) for key in filters[0][2])
        else:
            pytest.fail(f"Unexpected read of {path}")
        return read(path, columns=columns, filters=filters)

    def fit_guard(self, x, y, *, X_val, y_val):
        assert not out.exists()
        assert len(y) == len(x) == 180
        assert len(y_val) == len(X_val) == 58
        assert set(y) == set(y_val) == set(c1.CLASSES)
        assert np.isnan(x[:, 1]).any() and np.isnan(X_val[:, 1]).any()
        expected = dict(random_state=20261212, max_iter=500, learning_rate=0.05,
                        max_leaf_nodes=31, l2_regularization=1.0, early_stopping=True,
                        validation_fraction=None)
        assert self.get_params() == c1.HistGradientBoostingClassifier(**expected).get_params()
        predictions.append(X_val)
        model = fit(self, x, y, X_val=X_val, y_val=y_val)
        assert model.do_early_stopping_ is True
        assert len(model.validation_score_) == model.n_iter_ + 1
        return model

    def predict_guard(self, x):
        assert not out.exists()
        assert len(predictions) == 1 and x is predictions.pop()
        return predict(self, x)

    with pytest.raises(FileNotFoundError):
        c1.score(tmp_path, items, features, "test")
    monkeypatch.setattr(pq, "read_table", read_guard)
    monkeypatch.setattr(gradient_boosting, "train_test_split",
                        lambda *a, **kw: pytest.fail("Created an internal validation split"))
    monkeypatch.setattr(c1.HistGradientBoostingClassifier, "fit", fit_guard)
    monkeypatch.setattr(c1.HistGradientBoostingClassifier, "predict_proba", predict_guard)
    manifest = c1.train(tmp_path, items, features, commit=COMMIT)
    assert reads == ["train", "validation"]
    assert not predictions
    assert manifest["validation_false_acceptance"]["denominator"] == 38
    assert manifest["validation_false_acceptance"]["share"] <= 0.01
    assert (out / "frozen.json").is_file() and (out / "model.joblib").is_file()
    assert not (out / "scores-test.parquet").exists()
    assert not (out / "scores-blind.parquet").exists()


def test_early_stopping_responds_to_validation_labels(tmp_path):
    aligned, flipped = tmp_path / "aligned", tmp_path / "flipped"
    aligned_paths = synthetic(aligned)
    items, features = synthetic(flipped)
    rows = pq.read_table(items).to_pylist()
    swaps = {"REAL": "NO_DIP", "NO_DIP": "REAL"}
    for row in rows:
        if row["split"] == "validation" and row["label"] in swaps:
            row["label"] = swaps[row["label"]]
    pq.write_table(pa.Table.from_pylist(rows, schema=ITEM_SCHEMA), items)
    c1.train(aligned, *aligned_paths, commit=COMMIT)
    c1.train(flipped, items, features, commit=COMMIT)
    aligned_model, _ = c1.load_frozen(aligned)
    flipped_model, _ = c1.load_frozen(flipped)
    assert aligned_model.n_iter_ > flipped_model.n_iter_


@pytest.mark.parametrize("split", ["train", "validation"])
def test_held_out_artefact_cannot_be_fit_or_calibrated(tmp_path, split):
    items, features = synthetic(tmp_path)
    rows = pq.read_table(items).to_pylist()
    next(row for row in rows if row["split"] == split and row["label"] == "ARTEFACT")[
        "artefact_type"
    ] = "single_fov"
    pq.write_table(pa.Table.from_pylist(rows, schema=ITEM_SCHEMA), items)
    with pytest.raises(ValueError, match="Held-out single_fov"):
        c1.train(tmp_path, items, features, commit=COMMIT)
    assert not (tmp_path / "classifier").exists()


def test_float_source_ids_are_rejected(tmp_path):
    items, features = synthetic(tmp_path)
    table = pq.read_table(items)
    index = table.schema.get_field_index("source_id")
    table = table.set_column(index, "source_id", pa.array([4.0e18] * len(table)))
    pq.write_table(table, items)
    with pytest.raises(ValueError, match="source_id must be int64"):
        c1.train(tmp_path, items, features, commit=COMMIT)


@pytest.mark.parametrize("problem, message", [
    ("null", "Validation source IDs must be positive, distinct int64"),
    ("zero", "Validation source IDs must be positive, distinct int64"),
    ("duplicate", "Validation source IDs must be positive, distinct int64"),
    ("source overlap", "Source IDs must not overlap"),
    ("cell overlap", "HEALPix cells must not overlap"),
])
def test_validation_rejects_bad_or_leaking_source_ids(tmp_path, problem, message):
    items, features = synthetic(tmp_path)
    rows = pq.read_table(items).to_pylist()
    training = [row for row in rows if row["split"] == "train"]
    validation = [row for row in rows if row["split"] == "validation"]
    train_id = training[0]["source_id"]
    same_cell_id = training[-1]["source_id"] + 1
    assert same_cell_id // CELL_WIDTH == train_id // CELL_WIDTH
    validation[0]["source_id"] = {
        "null": None, "zero": 0, "duplicate": validation[1]["source_id"],
        "source overlap": train_id, "cell overlap": same_cell_id,
    }[problem]
    pq.write_table(pa.Table.from_pylist(rows, schema=ITEM_SCHEMA), items)
    with pytest.raises(ValueError, match=message):
        c1.train(tmp_path, items, features, commit=COMMIT)
    assert not (tmp_path / "classifier").exists()


@pytest.mark.parametrize("keep_real", [False, True])
def test_validation_requires_both_real_and_negative_items(tmp_path, keep_real):
    items, features = synthetic(tmp_path)
    rows = [row for row in pq.read_table(items).to_pylist()
            if row["split"] != "validation" or (row["label"] == "REAL") == keep_real]
    pq.write_table(pa.Table.from_pylist(rows, schema=ITEM_SCHEMA), items)
    with pytest.raises(ValueError, match="Validation requires REAL items and negatives"):
        c1.train(tmp_path, items, features, commit=COMMIT)
    assert not (tmp_path / "classifier").exists()


def test_validation_allows_a_negative_class_shortfall(tmp_path):
    items, features = synthetic(tmp_path)
    rows = [row for row in pq.read_table(items).to_pylist()
            if row["split"] != "validation" or row["label"] != "ARTEFACT"]
    pq.write_table(pa.Table.from_pylist(rows, schema=ITEM_SCHEMA), items)
    manifest = c1.train(tmp_path, items, features, commit=COMMIT)
    assert manifest["validation_false_acceptance"]["denominator"] == 20


@pytest.mark.parametrize("value", [np.inf, -np.inf])
def test_infinite_features_are_rejected(tmp_path, value):
    items, features = synthetic(tmp_path)
    rows = pq.read_table(features).to_pylist()
    next(row for row in rows if row["item_id"].startswith("train-"))["colour_ratio"] = value
    pq.write_table(pa.Table.from_pylist(rows, schema=FEATURE_SCHEMA), features)
    with pytest.raises(ValueError, match="not infinite"):
        c1.train(tmp_path, items, features, commit=COMMIT)


def test_all_nan_training_feature_names_reported_before_fit(tmp_path, monkeypatch):
    items, features = synthetic(tmp_path)
    rows = pq.read_table(features).to_pylist()
    for row in rows:
        if row["item_id"].startswith("train-"):
            row["colour_ratio"] = np.nan
            row["mark_count"] = None
    pq.write_table(pa.Table.from_pylist(rows, schema=FEATURE_SCHEMA), features)
    monkeypatch.setattr(c1.HistGradientBoostingClassifier, "fit",
                        lambda *a, **kw: pytest.fail("Fit called on wholly missing training columns"))
    with pytest.raises(ValueError, match="no non-missing values.*colour_ratio.*mark_count"):
        c1.train(tmp_path, items, features, commit=COMMIT)
    assert not (tmp_path / "classifier").exists()


@pytest.mark.parametrize("status", [" M cat1/classifier.py\n", "A  cat1/new.py\n", "?? cat1/new.py\n"])
def test_auto_commit_rejects_dirty_git_tree(monkeypatch, status):
    def git(args, **kwargs):
        assert kwargs["cwd"] == c1.Path(c1.__file__).resolve().parent
        assert kwargs["text"] is True
        if "status" in args:
            assert "--porcelain" in args
            return status
        assert args == ["git", "rev-parse", "HEAD"]
        return COMMIT + "\n"

    monkeypatch.setattr(subprocess, "check_output", git)
    with pytest.raises(ValueError, match="clean Git working tree"):
        c1.code_commit(None)
    assert c1.code_commit(COMMIT) == COMMIT


def test_auto_commit_records_head_in_clean_git_tree(monkeypatch):
    def git(args, **kwargs):
        return "" if "status" in args else COMMIT + "\n"

    monkeypatch.setattr(subprocess, "check_output", git)
    assert c1.code_commit(None) == COMMIT


def test_scorer_refuses_tampered_model_before_deserialization(bundle, monkeypatch):
    data, _, _, _ = bundle
    model_path = data / "classifier" / "model.joblib"
    model_path.write_bytes(model_path.read_bytes() + b"tampered")
    monkeypatch.setattr(c1.joblib, "load", lambda *_: pytest.fail("Deserialized tampered bytes"))
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        c1.score(data, data / "unused.parquet", data / "unused.parquet", "blind")


def save_manifest(path, metadata):
    path.write_text(json.dumps(metadata), encoding="utf-8")


@pytest.mark.parametrize("pin", ["model", "manifest"])
def test_external_pins_reject_jointly_edited_bundle_before_deserialization(bundle, monkeypatch, pin):
    data, items, features, metadata = bundle
    out = data / "classifier"
    manifest_path = out / "frozen.json"
    original_model_hash = metadata["model_sha256"]
    original_manifest_hash = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    model_path = out / "model.joblib"
    changed = model_path.read_bytes() + b"tampered"
    model_path.write_bytes(changed)
    save_manifest(manifest_path, {**metadata, "model_sha256": hashlib.sha256(changed).hexdigest()})
    monkeypatch.setattr(c1.joblib, "load", lambda *_: pytest.fail("Deserialized tampered bytes"))
    digest = original_model_hash if pin == "model" else original_manifest_hash
    action = c1.score if pin == "model" else c1.evaluate
    with pytest.raises(ValueError, match=f"Expected {pin} SHA-256 mismatch"):
        action(data, items, features, "blind", **{f"expected_{pin}_sha256": digest})
    assert not (out / "scores-blind.parquet").exists()


@pytest.mark.parametrize("field, value, message", [
    ("sklearn_version", "0.0", "scikit-learn version"),
    ("numpy_version", "0.0", "NumPy version"),
    ("features", None, "Frozen features"),
    ("features", "colour_ratio", "Frozen features"),
    ("features", [], "Frozen features"),
    ("features", ["colour_ratio", "colour_ratio"], "Frozen features"),
    ("features", ["colour_ratio", 2], "Frozen features"),
    ("threshold", True, "Frozen threshold"),
    ("threshold", None, "Frozen threshold"),
    ("threshold", "0.5", "Frozen threshold"),
    ("threshold", 0.0, "Frozen threshold"),
    ("threshold", 1.01, "Frozen threshold"),
    ("threshold", float("nan"), "Nonstandard JSON constant NaN"),
    ("threshold", float("inf"), "Nonstandard JSON constant Infinity"),
])
def test_manifest_validated_before_deserialization(bundle, monkeypatch, field, value, message):
    data, _, _, metadata = bundle
    save_manifest(data / "classifier" / "frozen.json", {**metadata, field: value})
    monkeypatch.setattr(c1.joblib, "load", lambda *_: pytest.fail("Deserialized invalid freeze"))
    with pytest.raises(ValueError, match=message):
        c1.load_frozen(data)


@pytest.mark.parametrize("raw, message", [
    ('{"threshold": 0.5, "threshold": 0.7}', "duplicate JSON key threshold"),
    ('[]', "Frozen manifest must be a JSON object"),
])
def test_manifest_rejects_duplicate_keys_and_non_objects(bundle, monkeypatch, raw, message):
    data, _, _, _ = bundle
    (data / "classifier" / "frozen.json").write_text(raw, encoding="utf-8")
    monkeypatch.setattr(c1.joblib, "load", lambda *_: pytest.fail("Deserialized invalid freeze"))
    with pytest.raises(ValueError, match=message):
        c1.load_frozen(data)


@pytest.mark.parametrize("change, message", [
    ("type", "Frozen model must be a HistGradientBoostingClassifier"),
    ("classes", "Frozen model classes"),
    ("width", "Frozen model feature count"),
])
def test_frozen_model_must_match_classifier_contract(bundle, monkeypatch, change, message):
    data, _, _, _ = bundle
    model, _ = c1.load_frozen(data)
    if change == "type":
        model = {"type": "not a classifier"}
    elif change == "classes":
        model.classes_ = np.array(["ARTEFACT", "REAL", "UNKNOWN"])
    else:
        model.n_features_in_ += 1
    monkeypatch.setattr(c1.joblib, "load", lambda *_: model)
    with pytest.raises(ValueError, match=message):
        c1.load_frozen(data)


def test_scorer_uses_inclusive_threshold_at_adjacent_floats(bundle, monkeypatch):
    data, items, features, manifest = bundle
    threshold = manifest["threshold"]
    below = np.nextafter(threshold, -np.inf)

    def predict(model, x):
        real = list(model.classes_).index("REAL")
        real_scores = np.full(len(x), below)
        real_scores[0] = threshold
        values = np.tile(((1 - real_scores) / 2)[:, None], (1, 3))
        values[:, real] = real_scores
        return values

    monkeypatch.setattr(c1.HistGradientBoostingClassifier, "predict_proba", predict)
    first, second, *_ = c1.score(data, items, features, "blind")
    assert (first["probability_real"], first["label"]) == (threshold, c1.LIKELY_REAL)
    assert (second["probability_real"], second["label"]) == (below, c1.NOT_LIKELY_REAL)


def test_metrics_reject_duplicate_truth_ids():
    row = {"item_id": "same", "label": "NO_DIP", "artefact_type": None}
    score = {"item_id": "same", "label": c1.LIKELY_REAL, "predicted_class": "REAL"}
    with pytest.raises(ValueError, match="item IDs must match one to one"):
        c1.metrics([row, row.copy()], [score], "test")


def test_wilson_values_and_missing_groups():
    interval = c1.rate(20, 100)
    assert interval["share"] == 0.2
    assert interval["wilson95"] == pytest.approx((0.13336693, 0.28882917))
    assert c1.rate(0, 5)["wilson95"][0] == 0
    assert c1.rate(5, 5)["wilson95"][1] == 1
    empty = c1.rate(0, 0)
    assert empty["share"] is None and empty["wilson95"] == [None, None]
    assert empty["reason"]


def test_cli_test_and_blind_outputs(bundle):
    data, _, _, manifest = bundle
    args = ["--data", str(data)]
    out = data / "classifier"
    manifest_hash = hashlib.sha256((out / "frozen.json").read_bytes()).hexdigest()
    args += ["--expected-model-sha256", manifest["model_sha256"],
             "--expected-manifest-sha256", manifest_hash]
    for split in ("test", "blind"):
        assert c1.main(["evaluate", *args, "--split", split]) == 0
    test = json.loads((out / "metrics-test.json").read_text())
    assert test["false_acceptance"]["count"] == 1
    assert test["false_acceptance"]["denominator"] == 5
    assert test["false_acceptance_by_type"]["single_fov"]["share"] == 1.0
    assert test["real_recognition"]["share"] == 1.0
    assert test["confusion_matrix"]["ARTEFACT"] == {"REAL": 1, "NO_DIP": 0, "ARTEFACT": 3}
    assert test["limitations"] == manifest["limitations"]
    blind = json.loads((out / "metrics-blind.json").read_text())
    assert blind["unknown_truth"] == 1 and blind["scored"] == 5
    assert blind["false_acceptance"]["denominator"] == 3
    assert blind["false_acceptance_by_type"]["single_fov"]["share"] is None
    scores = pq.read_table(out / "scores-blind.parquet")
    assert scores.schema == c1.SCORE_SCHEMA
    assert len(set(scores["item_id"].to_pylist())) == len(scores) == blind["scored"]
    assert all(0 <= row["probability_real"] <= 1 for row in scores.to_pylist())
    assert manifest == json.loads((out / "frozen.json").read_text())


def test_score_uses_only_frozen_features_and_unlabelled_roster(bundle):
    data, items, features, manifest = bundle
    original = c1.score(data, items, features, "blind")
    roster = pq.read_table(items, columns=["split", "item_id"])
    pq.write_table(roster, items)
    table = pq.read_table(features).select(["item_id", *reversed(manifest["features"])])
    table = table.append_column("extra_feature", pa.array([-1000.0] * len(table)))
    pq.write_table(table, features)
    assert c1.score(data, items, features, "blind") == original
    assert len(c1.score(data, items, features, "candidate")) == 1


def test_freeze_is_deterministic_for_parquet_row_order(tmp_path):
    first, second = tmp_path / "first", tmp_path / "second"
    a = synthetic(first, holdouts=False)
    b = synthetic(second, reverse=True, holdouts=False)
    assert c1.main(["train", "--data", str(first), "--code-commit", COMMIT,
                    "--feature", "mark_count", "--feature", "colour_ratio"]) == 0
    mf = c1.train(second, *b, selected_features=["mark_count", "colour_ratio"], commit=COMMIT)
    assert mf == json.loads((first / "classifier" / "frozen.json").read_text())
    assert mf["features"] == ["mark_count", "colour_ratio"]
    assert mf["code_commit"] == COMMIT
    assert mf["training_list"][0] == {"source_id": "4000000000000000001", "label": "NO_DIP"}
    assert len(mf["training_list"]) == 180
    with pytest.raises(FileExistsError, match="Freeze already exists"):
        c1.train(first, *a, commit=COMMIT)
