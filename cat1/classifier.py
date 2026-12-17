"""Fit, freeze and run dip classifier c1 offline.

Run `python -B -m cat1.classifier {train,score,evaluate} --data DATA`.
Inputs under DATA default to items.parquet and features.parquet, joined on
item_id. Use the private item key for train and evaluate. Score needs only
item_id and split. Only the preregistered numeric features belong in the
feature table. Use repeated --feature options to select them by name.
Train writes classifier/{model.joblib,frozen.json} once. The manifest contains
the published training list (source IDs and labels). Score and evaluate take --split and write
scores-SPLIT.parquet (probability_real, threshold label and three-class
argmax) and, for evaluate, metrics-SPLIT.json. Use only a trusted freeze.
For a published freeze, pass --expected-model-sha256 and/or
--expected-manifest-sha256 from a trusted source outside the bundle. A model
pin alone does not authenticate the manifest (including its threshold).
"""

if __name__ == "__main__":
    from cat1.classifier import main

    raise SystemExit(main())

import argparse
from collections import Counter
import hashlib
import io
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

import joblib
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import sklearn
from sklearn.ensemble import HistGradientBoostingClassifier
from threadpoolctl import threadpool_limits

from .evaluate_review import distinct_object, valid_hash, wilson


CLASSES = ("REAL", "NO_DIP", "ARTEFACT")
ARTEFACT_TYPES = ("colour", "scan_angle", "flagged", "single_fov")
SCORE_SPLITS = ("test", "blind", "candidate")
HEALPIX6_SOURCE_IDS = 1 << 47
LIKELY_REAL = "LIKELY_REAL"
NOT_LIKELY_REAL = "NOT_LIKELY_REAL"
METADATA_COLUMNS = {"item_id", "source_id", "transit_id", "transit_index",
                    "split", "label", "artefact_type"}
MODEL_SETTINGS = dict(random_state=20261212, max_iter=500, learning_rate=0.05,
                      max_leaf_nodes=31, l2_regularization=1.0, early_stopping=True,
                      validation_fraction=None)
LIMITS = (
    "The injected artefacts are our own models of artefacts. Rates on them are a lower bound.",
    "Eclipsing binaries are clearer than most candidates.",
    "The training sources were selected by Gaia's own variability processing.",
    "The intervals cover binomial sampling uncertainty only.",
)
SCORE_SCHEMA = pa.schema([
    ("item_id", pa.string()), ("probability_real", pa.float64()),
    ("label", pa.string()), ("predicted_class", pa.string()),
])


def rate(count, total):
    """Report a binomial share, keeping empty estimates missing with a reason."""
    return dict(count=count, denominator=total, share=count / total if total else None,
                wilson95=list(wilson(count, total)) if total else [None, None],
                reason=None if total else "No eligible items in this group.")


def likely_real_threshold(negative_probabilities):
    """Smallest float64 probability with at most 1% acceptance under p >= cutoff."""
    negative = np.asarray(negative_probabilities, dtype=np.float64)
    if negative.ndim != 1 or not negative.size:
        raise ValueError("Threshold calibration needs validation negatives.")
    if not np.all(np.isfinite(negative) & (negative >= 0) & (negative <= 1)):
        raise ValueError("Expected finite validation probabilities in [0, 1].")
    # The next lower cutoff would accept at least floor(n / 100) + 1. Moving
    # one float above that score rejects an entire tie, never a subset of it.
    index = negative.size - negative.size // 100 - 1
    rejected = np.partition(negative, index)[index]
    if rejected == 1:
        raise ValueError("No probability threshold satisfies the validation false acceptance cap.")
    return float(np.nextafter(rejected, np.inf))


def indexed_rows(table):
    rows = {}
    for row in table.to_pylist():
        key = row["item_id"]
        if not isinstance(key, str) or not key or key in rows:
            raise ValueError(f"Missing, invalid or duplicate item_id: {key!r}")
        rows[key] = row
    return [rows[key] for key in sorted(rows)]


def item_rows(path, split, *columns):
    wanted = ("item_id", "split", *columns)
    schema = pq.read_schema(path)
    for name in wanted:
        if name not in schema.names:
            raise ValueError(f"Missing item column: {name}")
        dtype = schema.field(name).type
        if name == "source_id":
            if dtype != pa.int64():
                raise ValueError("Private key source_id must be int64.")
        elif not (pa.types.is_string(dtype) or pa.types.is_large_string(dtype)):
            # A cohort with no truth (or no artefact labels) may store a null column.
            if name not in ("label", "artefact_type") or not pa.types.is_null(dtype):
                raise ValueError(f"Expected a string item column: {name}")
    return indexed_rows(pq.read_table(path, columns=list(wanted), filters=[("split", "=", split)]))


def truth_group(row, *, allow_unknown=False):
    label, kind = row["label"], row["artefact_type"]
    if label == "ARTEFACT" and kind in ARTEFACT_TYPES:
        return kind
    if (label in ("REAL", "NO_DIP") or (label is None and allow_unknown)) and kind is None:
        return label
    raise ValueError(f"Inconsistent truth or artefact type for {row['item_id']!r}.")


def feature_names(path, requested=None):
    schema = pq.read_schema(path)
    if "item_id" not in schema.names or not (
        pa.types.is_string(schema.field("item_id").type)
        or pa.types.is_large_string(schema.field("item_id").type)
    ):
        raise ValueError("Expected string item_id in the feature table.")
    numeric = [field.name for field in schema if field.name not in METADATA_COLUMNS
               and (pa.types.is_integer(field.type) or pa.types.is_floating(field.type)
                    or pa.types.is_decimal(field.type))]
    names = numeric if requested is None else list(requested)
    if not names or len(set(names)) != len(names) or any(name not in numeric for name in names):
        raise ValueError("Features must be a nonempty list of distinct numeric feature columns.")
    return names


def feature_matrix(path, rows, names):
    ids = [row["item_id"] for row in rows]
    if not ids:
        return np.empty((0, len(names)), dtype=np.float64)
    records = indexed_rows(pq.read_table(path, columns=["item_id", *names],
                                         filters=[("item_id", "in", ids)]))
    by_id = {row["item_id"]: row for row in records}
    for key in ids:
        if key not in by_id:
            raise ValueError(f"No feature row for item {key!r}.")
    matrix = np.asarray([[by_id[key][name] for name in names] for key in ids], dtype=np.float64)
    if np.isinf(matrix).any():
        raise ValueError("Nonfinite features must be missing (null or NaN), not infinite.")
    return matrix


def code_commit(value):
    if value is None:
        root = Path(__file__).resolve().parent
        status = subprocess.check_output(
            ["git", "--no-optional-locks", "status", "--porcelain", "--untracked-files=normal"],
            cwd=root, text=True,
        )
        if status.strip():
            raise ValueError("A clean Git working tree is required to record the code commit automatically.")
        value = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=root, text=True,
        ).strip()
    if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", value):
        raise ValueError("Use the full code commit SHA.")
    return value


def write_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    temporary.replace(path)


def distinct_source_ids(rows, split):
    ids = {row["source_id"] for row in rows}
    if len(ids) != len(rows) or any(sid is None or sid <= 0 for sid in ids):
        raise ValueError(f"{split.capitalize()} source IDs must be positive, distinct int64 values.")
    return ids


def train(data, items, features, *, selected_features=None, commit=None):
    """Fit on train rows and calibrate on validation, then publish the frozen pair."""
    out = data / "classifier"
    if out.exists():
        raise FileExistsError(f"Freeze already exists at {out}. Use a fresh data folder.")
    commit = code_commit(commit)
    training = item_rows(items, "train", "label", "artefact_type", "source_id")
    validation = item_rows(items, "validation", "label", "artefact_type", "source_id")
    train_ids = distinct_source_ids(training, "training")
    validation_ids = distinct_source_ids(validation, "validation")
    if {r["item_id"] for r in training} & {r["item_id"] for r in validation}:
        raise ValueError("Item IDs must not overlap train and validation.")
    if train_ids & validation_ids:
        raise ValueError("Source IDs must not overlap train and validation.")
    train_cells = {sid // HEALPIX6_SOURCE_IDS for sid in train_ids}
    if any(sid // HEALPIX6_SOURCE_IDS in train_cells for sid in validation_ids):
        raise ValueError("Level-6 HEALPix cells must not overlap train and validation.")
    for row in training + validation:
        if truth_group(row) == "single_fov":
            raise ValueError("Held-out single_fov cannot enter train or validation.")
    y = [row["label"] for row in training]
    y_val = [row["label"] for row in validation]
    negative = np.asarray(y_val, dtype=str) != "REAL"
    if set(y) != set(CLASSES):
        raise ValueError("Training requires all three classes.")
    if "REAL" not in y_val or not negative.any():
        raise ValueError("Validation requires REAL items and negatives.")
    names = feature_names(features, selected_features)
    x, x_val = (feature_matrix(features, rows, names) for rows in (training, validation))
    missing = [name for name, empty in zip(names, np.isnan(x).all(axis=0), strict=True) if empty]
    if missing:
        raise ValueError(f"Training features with no non-missing values: {', '.join(missing)}.")
    model = HistGradientBoostingClassifier(**MODEL_SETTINGS)
    with threadpool_limits(limits=1):
        model.fit(x, y, X_val=x_val, y_val=y_val)
        p_val = model.predict_proba(x_val)[:, list(model.classes_).index("REAL")]
    threshold = likely_real_threshold(p_val[negative])
    # atomic-publication: out
    with TemporaryDirectory(prefix="c1-freeze-", dir=out.parent) as stage:
        bundle = Path(stage) / "classifier"
        bundle.mkdir()
        model_path = bundle / "model.joblib"
        joblib.dump(model, model_path, compress=3)
        metadata = dict(
            model="dip classifier c1", features=names, threshold=threshold,
            training_list=[dict(source_id=str(row["source_id"]), label=row["label"]) for row in training],
            validation_false_acceptance=rate(int(np.count_nonzero(p_val[negative] >= threshold)),
                                             int(negative.sum())),
            limitations=list(LIMITS),
            sklearn_version=sklearn.__version__, numpy_version=np.__version__, code_commit=commit,
            classifier_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            model_sha256=hashlib.sha256(model_path.read_bytes()).hexdigest(),
        )
        write_json(bundle / "frozen.json", metadata)
        bundle.rename(out)
    return metadata


def reject_json_constant(value):
    raise ValueError(f"Nonstandard JSON constant {value} in the frozen manifest.")


def check_pin(content, expected, artifact):
    if expected is not None:
        if not valid_hash(expected):
            raise ValueError(f"Expected {artifact} SHA-256 must be 64 lowercase hex characters.")
        if hashlib.sha256(content).hexdigest() != expected:
            raise ValueError(f"Expected {artifact} SHA-256 mismatch.")


def load_frozen(data, *, expected_model_sha256=None, expected_manifest_sha256=None):
    """Load a trusted freeze, checking external pins before deserializing."""
    out = data / "classifier"
    manifest_bytes = (out / "frozen.json").read_bytes()
    check_pin(manifest_bytes, expected_manifest_sha256, "manifest")
    metadata = json.loads(manifest_bytes.decode("utf-8"), object_pairs_hook=distinct_object,
                          parse_constant=reject_json_constant)
    if not isinstance(metadata, dict):
        raise ValueError("Frozen manifest must be a JSON object.")
    if metadata.get("sklearn_version") != sklearn.__version__:
        raise ValueError("Frozen scikit-learn version does not match the runtime.")
    if metadata.get("numpy_version") != np.__version__:
        raise ValueError("Frozen NumPy version does not match the runtime.")
    features = metadata.get("features")
    if (not isinstance(features, list) or not features
            or any(not isinstance(name, str) or not name for name in features)
            or len(set(features)) != len(features)):
        raise ValueError("Frozen features must be a nonempty list of distinct feature names.")
    threshold = metadata.get("threshold")
    if not isinstance(threshold, float) or not 0 < threshold <= 1:
        raise ValueError("Frozen threshold must be a finite float in (0, 1].")
    model_bytes = (out / "model.joblib").read_bytes()
    if hashlib.sha256(model_bytes).hexdigest() != metadata.get("model_sha256"):
        raise ValueError("Frozen model SHA-256 mismatch.")
    check_pin(model_bytes, expected_model_sha256, "model")
    model = joblib.load(io.BytesIO(model_bytes))
    if not isinstance(model, HistGradientBoostingClassifier):
        raise ValueError("Frozen model must be a HistGradientBoostingClassifier.")
    classes = getattr(model, "classes_", ())
    if len(classes) != len(CLASSES) or set(classes) != set(CLASSES):
        raise ValueError("Frozen model classes do not match the classifier classes.")
    if getattr(model, "n_features_in_", None) != len(features):
        raise ValueError("Frozen model feature count does not match the manifest.")
    return model, metadata


def score(data, items, features, split, *, expected_model_sha256=None, expected_manifest_sha256=None):
    """Score only the requested split, without reading its truth or source IDs."""
    if split not in SCORE_SPLITS:
        raise ValueError(f"Cannot score split {split!r}.")
    model, metadata = load_frozen(data, expected_model_sha256=expected_model_sha256,
                                  expected_manifest_sha256=expected_manifest_sha256)
    names = feature_names(features, metadata["features"])
    rows = item_rows(items, split)
    x = feature_matrix(features, rows, names)
    result = []
    if rows:
        with threadpool_limits(limits=1):
            probabilities = model.predict_proba(x)
        classes = list(model.classes_)
        real = classes.index("REAL")
        for row, probs in zip(rows, probabilities, strict=True):
            p = float(probs[real])
            result.append(dict(item_id=row["item_id"], probability_real=p,
                               label=LIKELY_REAL if p >= metadata["threshold"] else NOT_LIKELY_REAL,
                               predicted_class=str(classes[probs.argmax()])))
    output = data / "classifier" / f"scores-{split}.parquet"
    temporary = output.with_suffix(".tmp")
    pq.write_table(pa.Table.from_pylist(result, schema=SCORE_SCHEMA), temporary, compression="zstd")
    temporary.replace(output)
    return result


def metrics(truth, scores, split):
    """Compare post-freeze scores against known truth, retaining empty groups."""
    by_id = {row["item_id"]: row for row in scores}
    if (len(truth) != len(scores) or len(by_id) != len(scores)
            or by_id.keys() != {row["item_id"] for row in truth}):
        raise ValueError("The score and truth item IDs must match one to one.")
    counts, accepted = Counter(), Counter()
    matrix = {actual: dict.fromkeys(CLASSES, 0) for actual in CLASSES}
    for row in truth:
        group = truth_group(row, allow_unknown=split == "blind")
        counts[group] += 1
        if group is not None:
            prediction = by_id[row["item_id"]]
            accepted[group] += prediction["label"] == LIKELY_REAL
            matrix[row["label"]][prediction["predicted_class"]] += 1
    negatives = ("NO_DIP", *ARTEFACT_TYPES)
    return dict(
        split=split, limitations=list(LIMITS), scored=len(scores), unknown_truth=counts[None],
        false_acceptance=rate(sum(accepted[key] for key in negatives), sum(counts[key] for key in negatives)),
        false_acceptance_by_type={key: rate(accepted[key], counts[key]) for key in negatives},
        real_recognition=rate(accepted["REAL"], counts["REAL"]),
        confusion_matrix=matrix,
        confusion_matrix_basis="Truth rows, three-class probability argmax columns, known truth only.",
    )


def evaluate(data, items, features, split, *, expected_model_sha256=None, expected_manifest_sha256=None):
    if split not in ("test", "blind"):
        raise ValueError("Evaluation requires the test or blind split.")
    scores = score(data, items, features, split, expected_model_sha256=expected_model_sha256,
                   expected_manifest_sha256=expected_manifest_sha256)
    truth = item_rows(items, split, "label", "artefact_type")
    result = metrics(truth, scores, split)
    write_json(data / "classifier" / f"metrics-{split}.json", result)
    return result


def data_input(data, name):
    path = (data / name).resolve()
    if not path.is_relative_to(data) or path.suffix.lower() != ".parquet":
        raise ValueError("Input must be a Parquet path under --data.")
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    subcommands = parser.add_subparsers(dest="action", required=True)
    for action in ("train", "score", "evaluate"):
        command = subcommands.add_parser(action)
        command.add_argument("--data", type=Path, required=True)
        command.add_argument("--items", default="items.parquet", help="Item table under --data")
        command.add_argument("--features", default="features.parquet", help="Feature table under --data")
        if action == "train":
            command.add_argument("--feature", action="append", help="Feature name, repeat to select columns")
            command.add_argument("--code-commit", help="Full source commit for a Git-free code export")
        else:
            choices = SCORE_SPLITS if action == "score" else SCORE_SPLITS[:2]
            command.add_argument("--split", choices=choices, required=True)
            command.add_argument("--expected-model-sha256", help="Trusted external digest of model.joblib")
            command.add_argument("--expected-manifest-sha256", help="Trusted external digest of frozen.json")
    args = parser.parse_args(argv)
    try:
        data = args.data.resolve()
        items, features = (data_input(data, name) for name in (args.items, args.features))
        if args.action == "train":
            train(data, items, features, selected_features=args.feature, commit=args.code_commit)
        else:
            run = score if args.action == "score" else evaluate
            run(data, items, features, args.split, expected_model_sha256=args.expected_model_sha256,
                expected_manifest_sha256=args.expected_manifest_sha256)
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"c1: {exc}\n")
    return 0
