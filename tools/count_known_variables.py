"""Count campaign targets in two Gaia DR4 variability products from a local staging mirror."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.count_known_variables import main

    raise SystemExit(main())

import argparse
from collections import Counter
from contextlib import suppress
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from threading import Event

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from cat1 import fetch_esa_full as full, literature_mappings as lm
from cloud.launch import git_output
from cloud.shards import json_bytes, sha


CLASSIFIER = full.PRODUCTS["VariClassifierResult"]
BINARY = full.PRODUCTS["VariEclipsingBinary"]
CLASSIFIER_NAMES = lm.CLASSIFIER_NAMES
PARQUET_NAME, SUMMARY_NAME = "known_variables.parquet", "summary.json"
CLASSIFIER_RESULT = pa.struct([
    ("classifier_name", pa.string()),
    ("best_class_name", pa.string()),
    pa.field("best_class_score", pa.float64(), metadata={"unit": "1"}),
    ("used_in_training", pa.bool_()),
])
SCHEMA = pa.schema([
    pa.field("source_id", full.INT64, nullable=False),
    pa.field("in_vari_classifier", pa.bool_(), nullable=False),
    ("classifier_results", pa.list_(pa.field("element", CLASSIFIER_RESULT, nullable=False))),
    pa.field("in_vari_eclipsing_binary", pa.bool_(), nullable=False),
    pa.field("frequency", pa.float64(), metadata={"unit": "d-1"}),
    pa.field("period", pa.float64(), metadata={"unit": "d"}),
    pa.field("reference_time", pa.float64(), metadata={"unit": "d", "time_scale": "TCB",
                                                      "time_zero": "BJD 2455197.5"}),
])
TEXT_FIELDS = {"best_class_name", "classifier_name"}
FIELDS = {
    CLASSIFIER.name: {
        "best_class_name": ("best_class_name", "classifier_best_class_name"),
        "best_class_score": ("best_class_score", "classifier_best_class_prob"),
        "classifier_name": ("classifier_name",),
        "used_in_training": ("used_in_training",),
    },
    BINARY.name: {name: (name,) for name in ("frequency", "period", "reference_time")},
}


def projected_fields(schema, product):
    full.output_schema(schema, product)  # Reject non-int64 Gaia IDs and duplicate fields.
    columns = {}
    for name, aliases in FIELDS[product.name].items():
        found = [alias for alias in aliases if alias in schema.names]
        if len(found) > 1:
            raise full.IntegrityError(f"Ambiguous columns for {name}: {found}")
        if found:
            source = found[0]
            dtype = schema.field(source).type
            if pa.types.is_dictionary(dtype):
                dtype = dtype.value_type
            if name in TEXT_FIELDS:
                valid = pa.types.is_string(dtype) or pa.types.is_large_string(dtype)
            elif name == "used_in_training":
                valid = pa.types.is_boolean(dtype)
            else:
                valid = pa.types.is_floating(dtype) or pa.types.is_integer(dtype)
            if not (valid or pa.types.is_null(dtype)):
                raise full.IntegrityError(f"Unexpected type for {source}: {dtype}")
            columns[name] = source
    return columns


def finite(value):
    return value if value is not None and math.isfinite(value) else None


def nonblank(value):
    return value if value and value.strip() else None


def classifier_row(row):
    return dict(classifier_name=nonblank(row.get("classifier_name")),
                best_class_name=nonblank(row.get("best_class_name")),
                best_class_score=finite(row.get("best_class_score")),
                used_in_training=row.get("used_in_training"))


def binary_row(row):
    frequency = finite(row.get("frequency"))
    reference = finite(row.get("reference_time"))
    period = finite(row.get("period"))
    if "period" not in row and frequency is not None and frequency > 0:
        period = finite(1.0 / frequency)
    return ((period is not None) + (reference is not None), (frequency, period, reference))


def scan_product(root, product, targets, staging_hashes):
    folder = root / product.name
    regions, hashes = full.read_index_snapshot(folder / "_index", product)
    staging_hashes.update({f"{product.name}/_index/{name}": {"sha256": digest}
                           for name, digest in hashes.items()})
    mapped, unmapped = full.target_regions(targets, regions)
    matches, nfiles, stop = {}, 0, Event()
    is_classifier = product == CLASSIFIER
    extra_binary_rows = Counter()
    for region, ids in sorted(mapped.items()):
        ids_arrow = pa.array(ids, type=full.INT64)
        for file in regions[region]:
            path = folder / file.path
            receipt_path = f"{file.path}.json"
            try:
                try:
                    receipt_body = (folder / receipt_path).read_bytes()
                except FileNotFoundError as exc:
                    raise full.IntegrityError("Missing staging receipt") from exc
                receipt = json.loads(receipt_body)
                full.validate_stage_receipt(receipt, file)
                with path.open("rb") as stream:
                    blocks = iter(lambda: stream.read(full.CHUNK), b"")
                    digest = full.verify_stream(blocks, file, None, stop)
                    if digest != receipt["sha256"]:
                        raise full.IntegrityError("Staged SHA-256 mismatch")
                    stream.seek(0)
                    with pq.ParquetFile(stream) as parquet:
                        columns = projected_fields(parquet.schema_arrow, product)
                        groups = list(full.candidate_groups(parquet, ids))
                        for batch in parquet.iter_batches(columns=["source_id", *columns.values()],
                                                          row_groups=groups, use_threads=False):
                            mask = pc.is_in(batch["source_id"], value_set=ids_arrow, skip_nulls=True)
                            for row in batch.filter(mask).to_pylist():
                                sid = row["source_id"]
                                values = {name: row[source] for name, source in columns.items()}
                                if is_classifier:
                                    matches.setdefault(sid, []).append(classifier_row(values))
                                else:
                                    if sid in matches:
                                        extra_binary_rows[sid] += 1
                                    choice = binary_row(values)
                                    if sid not in matches or choice[0] > matches[sid][0]:
                                        matches[sid] = choice
            except (OSError, ValueError, pa.ArrowException) as exc:
                raise full.IntegrityError(f"{product.name}/{file.path}: {exc}") from exc
            staging_hashes[f"{product.name}/{file.path}"] = dict(md5=file.md5, sha256=digest, bytes=file.size)
            staging_hashes[f"{product.name}/{receipt_path}"] = {"sha256": hashlib.sha256(receipt_body).hexdigest()}
            nfiles += 1
    if not is_classifier:
        matches = {sid: value for sid, (_, value) in matches.items()}
    return matches, nfiles, len(unmapped), extra_binary_rows


def commit_id():
    # The VM launcher also supports a source archive without a Git directory.
    commit = os.environ.get("WORK_CODE_SHA")
    if commit is None:
        commit = git_output(Path(__file__).resolve().parents[1], "rev-parse", "--verify",
                            "HEAD^{commit}").decode("ascii").strip()
    if not re.fullmatch(r"(?:[a-f0-9]{40}|[a-f0-9]{64})", commit):
        raise ValueError("WORK_CODE_SHA must be a full Git commit hash")
    return commit


def counts(ids, events):
    return dict(targets=len(ids), events=sum(events[sid] for sid in ids))


def classification_counts(classifier, events):
    classes_by_method = {method: {} for method in CLASSIFIER_NAMES}
    labelled, disagreement = set(), set()
    for sid, rows in classifier.items():
        named_methods, named_labels = set(), set()
        for row in rows:
            method, label = row["classifier_name"], row["best_class_name"]
            if label is not None:
                labelled.add(sid)
            if method is not None:
                method_classes = classes_by_method.setdefault(method, {})
                if label is not None:
                    method_classes.setdefault(label, set()).add(sid)
                    named_methods.add(method)
                    named_labels.add(label)
        if len(named_methods) > 1 and len(named_labels) > 1:
            disagreement.add(sid)
    return dict(
        labelled_by_any_method=counts(labelled, events),
        labelled_by_classifier_name={method: counts(set().union(*classes.values()), events)
                                     for method, classes in classes_by_method.items()},
        unlabelled_in_every_method=counts(classifier.keys() - labelled, events),
        class_breakdown_by_classifier_name={method: {label: counts(ids, events) for label, ids in classes.items()}
                                           for method, classes in classes_by_method.items()},
        classifier_label_disagreement=counts(disagreement, events),
    )


def output_rows(ids, classifier, binary):
    for sid in ids:
        frequency, period, reference = binary.get(sid, (None, None, None))
        yield dict(source_id=sid, in_vari_classifier=sid in classifier, classifier_results=classifier.get(sid),
                   in_vari_eclipsing_binary=sid in binary,
                   frequency=frequency, period=period, reference_time=reference)


def refuse_existing(out):
    if os.path.lexists(out) and not out.is_dir():
        raise FileExistsError(f"Refusing to use non-directory output path {out}")
    for name in (PARQUET_NAME, SUMMARY_NAME):
        if os.path.lexists(out / name):
            raise FileExistsError(f"Refusing to overwrite {out / name}")


def publish(out, table, summary):
    refuse_existing(out)
    out.mkdir(parents=True, exist_ok=True)
    # atomic-publication: out / SUMMARY_NAME
    with TemporaryDirectory(prefix=".known_variables-", dir=(out / SUMMARY_NAME).parent) as scratch:
        parquet = Path(scratch) / PARQUET_NAME
        receipt = Path(scratch) / SUMMARY_NAME
        pq.write_table(table, parquet)
        receipt.write_bytes(json_bytes(summary))
        # Hard links install completed files without replacing existing destinations.
        output = out / PARQUET_NAME
        os.link(parquet, output)
        try:
            os.link(receipt, out / SUMMARY_NAME)
        except BaseException:
            with suppress(FileNotFoundError):
                if output.samefile(parquet):
                    output.unlink()
            raise


def run(roster, staging_root, out):
    refuse_existing(out)
    if not staging_root.is_dir():
        raise ValueError(f"Staging root must be a local directory: {staging_root}")
    commit = commit_id()
    with roster.open("rb") as stream:
        roster_sha = hashlib.file_digest(stream, "sha256").hexdigest()
        stream.seek(0)
        events = full.read_target_counts(stream)
    ids, staging_hashes = sorted(events), {}
    classifier, nc, uc, _ = scan_product(staging_root, CLASSIFIER, ids, staging_hashes)
    binary, nb, ub, extra_binary_rows = scan_product(staging_root, BINARY, ids, staging_hashes)
    summary = dict(
        roster_targets=len(ids), roster_events=sum(events.values()),
        in_vari_classifier=counts(classifier, events), in_vari_eclipsing_binary=counts(binary, events),
        in_both=counts(classifier.keys() & binary.keys(), events),
        in_either=counts(classifier.keys() | binary.keys(), events),
        **classification_counts(classifier, events),
        vari_eclipsing_binary_duplicates=dict(**counts(extra_binary_rows, events),
                                              extra_rows=extra_binary_rows.total()),
        files_read=nc + nb, md5_verified_count=nc + nb,
        files_read_by_product={CLASSIFIER.name: nc, BINARY.name: nb},
        targets_without_indexed_region={CLASSIFIER.name: uc, BINARY.name: ub},
        input_object_hashes=dict(roster=dict(name=roster.name, sha256=roster_sha), staging=staging_hashes),
        code_commit=commit, code_file_sha256={"tools/count_known_variables.py": sha(Path(__file__)),
                                             "cat1/fetch_esa_full.py": sha(Path(full.__file__))},
        utc_time=datetime.now(timezone.utc).isoformat(),
    )
    table = pa.Table.from_pylist(list(output_rows(ids, classifier, binary)), schema=SCHEMA)
    publish(out, table, summary)
    return summary


def local_path(value):
    if "://" in value:
        raise argparse.ArgumentTypeError("Only local paths are accepted. Copy bucket objects first.")
    return Path(value)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--roster", required=True, type=local_path)
    parser.add_argument("--staging-root", required=True, type=local_path)
    parser.add_argument("--out", required=True, type=local_path)
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    try:
        run(args.roster, args.staging_root, args.out)
    except (OSError, ValueError, pa.ArrowException, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"{parser.prog}: {exc}\n")
    return 0
