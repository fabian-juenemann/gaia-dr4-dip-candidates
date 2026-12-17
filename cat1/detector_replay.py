"""Replay the frozen detector chain for the preregistered ESA region on a cloud VM."""

if __name__ == "__main__":
    from cat1.detector_replay import main

    raise SystemExit(main())

import argparse
import base64
from collections import Counter, defaultdict
from collections.abc import Mapping, MutableMapping
from contextlib import ExitStack, contextmanager
from copy import deepcopy
import csv
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
import hashlib
import importlib
from itertools import groupby
import json
import math
from numbers import Integral
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
from cat1 import egress

from tools.backup_upload import gcloud, storage_command
from . import candidates, config, fetch_bulk


LEGACY = Path(__file__).resolve().parents[1] / "legacy"
TABLES = {
    "EpochPhotometry": "Photometry/EpochPhotometry",
    "GaiaSource": "GaiaSource",
    "SpuriousSignal": "SpuriousSignal",
    "AllSourcePhotometry": "All-source/AllSourcePhotometry",
    "VariClassifierResult": "Variability/VariClassifierResult",
}
V1_FILES = ("clean_lightcurves.parquet", "detections_v1.json", "detections_lightcurves.parquet",
            "tile_summary.json", "failed/validation_failure.json")
BUNDLE = "dr4_v2_ultrafine/run_02_calibrated/v2_dr4_frozen_bundle_calibrated.pkl"
CUT = "9ea70b2091421683afded669"
SAMPLE_LIMIT = 25
STAGES = ("raw", "decode", "v1", "v21", "recovery")
SCORES = {"v1": ("score",), "v21": ("ensemble_score", "tabular_score", "waveform_score", "z_joint")}
GCS_ERROR_PREFIX = re.compile(r"^ERROR:\s*(?:\(gcloud\.storage\.[a-z.]+\)\s*)?", re.IGNORECASE)
GCS_UNMATCHED_URLS = "The following URLs matched no objects or files:"
GCS_MISSING = re.compile(r"(?:One or more URLs matched no objects\.?|(?:No URLs matched|No such object|"
                         r"HTTP(?:Error)?\s+404(?: Not Found)?|404 Not Found)(?:[.:][^;]*)?)", re.IGNORECASE)
GCS_OTHER_ERROR = re.compile(r"\b(?:error:|fatal:|HTTP(?:Error)?\s+(?!404\b)[45]\d\d\b|"
                             r"401 Unauthorized|403 Forbidden|5\d\d (?:Internal Server Error|Bad Gateway|"
                             r"Service Unavailable|Gateway Timeout)|permission denied|access denied|"
                             r"connection reset|checksum (?:error|mismatch))", re.IGNORECASE)


class Differences:
    def __init__(self):
        self.counts = Counter()
        self.samples = []

    def add(self, kind, **details):
        self.counts[kind] += 1
        if len(self.samples) < SAMPLE_LIMIT:
            self.samples.append(dict(kind=kind, **details))

    def result(self, **fields):
        return dict(status="mismatch" if self.counts else "match",
                    difference_counts=dict(self.counts), **fields)


class ObjectMissing(FileNotFoundError):
    pass


def missing_object(stderr, source):
    # As in seed_run, require explicit absence diagnostics, not a number embedded in an object name.
    lines = iter(line.strip() for line in stderr.splitlines() if line.strip())
    found = False
    for line in lines:
        line = GCS_ERROR_PREFIX.sub("", line)
        if line == GCS_UNMATCHED_URLS:
            if next(lines, None) != source:
                return False
        elif not GCS_MISSING.fullmatch(line) or GCS_OTHER_ERROR.search(line):
            return False
        found = True
    return found


def source_id(value):
    if isinstance(value, str):
        return candidates.decimal_id(value, "source_id")
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError(f"Expected exact int64 source_id, got {value!r}")
    return value


def _iterable(values, name):
    message = f"{name} must be a non-string iterable"
    if isinstance(values, (str, bytes, bytearray)):
        raise ValueError(message)
    try:
        return iter(values)
    except TypeError as exc:
        raise ValueError(message) from exc


def _int64(value, name, minimum):
    if isinstance(value, bool) or not isinstance(value, Integral) or not minimum <= int(value) < 2**63:
        raise ValueError(f"{name} must be an integer in the signed int64 range and at least {minimum}")
    return int(value)


def _source_id_set(values, *, name):
    """Validate a source population before any set operation can hide bad IDs."""
    ids = set()
    for value in _iterable(values, name):
        sid = _int64(value, f"{name} source_id", 1)
        if sid in ids:
            raise ValueError(f"{name} contains a duplicate source_id")
        ids.add(sid)
    return ids


def _reiterable(values, name):
    return values if isinstance(values, (list, tuple)) else tuple(_iterable(values, name))


def _source_ids(values, name):
    return frozenset(source_id(sid) for sid in _iterable(values, name))


def read_json(path):
    return json.loads(path.read_bytes())


def write_json(path, value):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, indent=2, allow_nan=False, default=str) + "\n", encoding="utf-8")
    tmp.replace(path)


def digest(path, algorithm):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, algorithm).hexdigest()


def md5_hex(value):
    if isinstance(value, str) and re.fullmatch(r"[a-fA-F0-9]{32}", value):
        return value.lower()
    raw = base64.b64decode(value, validate=True)
    if len(raw) != 16:
        raise ValueError("Invalid MD5")
    return raw.hex()


@dataclass(frozen=True)
class Pin:
    name: str
    generation: str
    size: int
    md5_hash: str | None = None
    sha256: str | None = None

    def __post_init__(self):
        if (not re.fullmatch(r"[A-Za-z0-9_.=/-]+", self.name)
                or any(part in ("", ".", "..") for part in self.name.split("/"))
                or not re.fullmatch(r"[0-9]+", self.generation) or self.size <= 0):
            raise ValueError("Invalid GCS object pin")


class Archive:
    """Only generation-qualified copies from GCS to a new local file."""

    def __init__(self, bucket):
        if not re.fullmatch(r"gs://[a-z0-9][a-z0-9._-]+", bucket):
            raise ValueError("Expected a gs://bucket URL without a path")
        self.bucket = bucket

    def run(self, name, *args):
        process = subprocess.run(storage_command(gcloud(), *args, "--verbosity=error"),
                                 capture_output=True, encoding="utf-8")
        if process.returncode:
            source = args[1] if args[0] == "cp" else f"{self.bucket}/{name}"
            if missing_object(process.stderr, source):
                raise ObjectMissing(name)
            raise RuntimeError(f"GCS {args[0]} failed for {name} (exit {process.returncode})")
        return process.stdout

    def describe(self, name):
        row = json.loads(self.run(name, "objects", "describe", f"{self.bucket}/{name}", "--format=json"))
        md5 = row.get("md5_hash")
        return Pin(name, str(row["generation"]), int(row["size"]), md5 if md5 is not None else row.get("md5Hash"))

    def copy(self, pin, path):
        if path.exists():
            raise FileExistsError(path)
        self.run(pin.name, "cp", f"{self.bucket}/{pin.name}#{pin.generation}", str(path))

    def verified_copy(self, pin, path):
        if not pin.md5_hash:
            raise ValueError(f"No recorded MD5 for {pin.name}")
        self.copy(pin, path)
        verify = (path.stat().st_size == pin.size and digest(path, "md5") == md5_hex(pin.md5_hash)
                  and (pin.sha256 is None or digest(path, "sha256") == pin.sha256))
        if not verify:
            path.unlink(missing_ok=True)
            raise ValueError(f"Archive integrity check failed for {pin.name}#{pin.generation}")
        return path


def load_bundle(archive, pin, path, loader):
    if not pin.sha256:
        raise ValueError("Missing SHA-256 for frozen bundle")
    return loader(archive.verified_copy(pin, path))


def verify_vendor(legacy):
    rows = (legacy / "PROVENANCE.md").read_text(encoding="utf-8").splitlines()
    expected = {}
    for line in rows:
        if line.startswith("| `"):
            name, _, _, size, md5, sha = (part.strip().strip("`") for part in line.split("|")[1:-1])
            expected[name] = (int(size), md5, sha)
    actual = {p.relative_to(legacy).as_posix() for directory in ("decode_v1_r2", "detector_v1", "detector_v21")
              for p in (legacy / directory).rglob("*") if p.is_file()}
    if not expected or actual != expected.keys():
        raise ValueError("Vendored file inventory does not match PROVENANCE.md")
    # The source hashes above remain archival evidence, not hashes of the transport overlay.
    overlay = read_json(legacy / "egress_overlay.json")
    if not overlay or not overlay.keys() <= expected.keys():
        raise ValueError("Invalid vendored transport overlay")
    for name, (size, md5, sha) in (expected | overlay).items():
        path = legacy / name
        if path.is_symlink() or path.stat().st_size != size or digest(path, "md5") != md5 or digest(path, "sha256") != sha:
            raise ValueError(f"Vendored file integrity check failed for {name}")


def esa_indexes(region, get):
    """Return the checksummed file set for the tile and the longest-prefix lookup."""
    files, receipts, regions = {}, {}, set()
    for table, product in TABLES.items():
        url = f"{fetch_bulk.ROOT}gdr4/{product}/_MD5SUM.txt"
        body = get(url)
        receipts[table] = dict(url=url, sha256=hashlib.sha256(body).hexdigest())
        count = 0
        for line in body.decode("utf-8").splitlines():
            if not line.strip():
                continue
            md5, rel = line.split(maxsplit=1)
            match = fetch_bulk.FILE_PATH.fullmatch(rel.strip().removeprefix("*").removeprefix("./"))
            if not match:
                # The checksum file may include ancillary files. A data Parquet path must parse.
                if rel.strip().endswith(".parquet"):
                    raise ValueError(f"Unrecognized ESA Parquet path in {url}")
                continue
            if not re.fullmatch(r"[a-fA-F0-9]{32}", md5):
                raise ValueError(f"Invalid digest in {url}")
            count += 1
            if table == "EpochPhotometry":
                regions.add(match[1])
            if match[1] == region:
                relative = match[0]
                key = f"{table}/{relative.rsplit('/', 1)[-1]}"
                if key in files:
                    raise ValueError(f"Duplicate ESA file: {key}")
                files[key] = (relative, md5.lower())
        if not count:
            raise ValueError(f"No ESA Parquet checksums in {url}")
    if region not in regions:
        raise ValueError(f"Region {region} absent from the current ESA EpochPhotometry index")
    return files, regions, receipts


def raw_comparison(current, manifest, archive, region, work, diff, receipts):
    prefix = f"dr4_raw_cdn77/{region}/"
    if manifest["tile_id"] != region:
        raise ValueError("Mirror manifest is for another region")
    entries = {}
    for row in _iterable(manifest["files"], "mirror manifest files"):
        name = row["gcs_blob"]
        key = name.removeprefix(prefix)
        table, sep, filename = key.partition("/")
        if (name == key or table not in TABLES or not sep
                or not re.fullmatch(r"[\w.=-]+\.parquet", filename, re.ASCII) or key in entries):
            raise ValueError(f"Invalid or duplicate mirror object: {name}")
        entries[key] = row
    if manifest.get("n_files", len(entries)) != len(entries):
        raise ValueError("Mirror manifest file count is inconsistent")
    for key in sorted(current.keys() - entries.keys()):
        diff.add("missing_from_mirror_manifest", file=key, esa_path=current[key][0])
    for key in sorted(entries.keys() - current.keys()):
        diff.add("not_in_current_esa_list", file=key)
    for table in sorted(TABLES.keys() - {"VariClassifierResult"}):
        if not any(key.startswith(table + "/") for key in current):
            diff.add("no_required_esa_files", table=table)
    paths = defaultdict(list)
    for key in sorted(current.keys() & entries.keys()):
        row = entries[key]
        relative, esa_md5 = current[key]
        try:
            pin = archive.describe(row["gcs_blob"])
            path = work / key
            path.parent.mkdir(parents=True, exist_ok=True)
            archive.copy(pin, path)
        except ObjectMissing:
            diff.add("missing_mirror_object", file=key)
            continue
        actual = digest(path, "md5")
        size = path.stat().st_size
        receipts.append(dict(**asdict(pin), esa_path=relative, esa_md5=esa_md5, actual_md5=actual, actual_bytes=size))
        recorded = row.get("md5")
        if recorded is None:
            recorded = row.get("md5_hash")
        if (actual != esa_md5 or size != pin.size or size != int(row["bytes"])
                or (recorded is not None and actual != md5_hex(recorded))
                or (pin.md5_hash is not None and actual != md5_hex(pin.md5_hash))):
            diff.add("mirror_bytes_differ", file=key, esa_md5=esa_md5, actual_md5=actual,
                     manifest_md5=recorded, object_md5=pin.md5_hash,
                     manifest_bytes=int(row["bytes"]), actual_bytes=size)
        else:
            paths[key.split("/")[0]].append(path)
    return paths, diff.result(expected_files=len(current), manifest_files=len(entries), checked_files=len(receipts))


def differences(old, new, field=""):
    """Yield the first divergent leaf along each path. Preserve integer IDs exactly."""
    if type(old) is float and type(new) is float:
        same = old == new or (math.isnan(old) and math.isnan(new)) or (
            math.isfinite(old) and math.isfinite(new)
            and abs(new - old) <= config.DETECTOR_REPLAY_ATOL + config.DETECTOR_REPLAY_RTOL * abs(old))
    elif type(old) is list and type(new) is list and len(old) == len(new):
        for i, (a, b) in enumerate(zip(old, new)):
            yield from differences(a, b, f"{field}[{i}]")
        return
    elif type(old) is dict and type(new) is dict and old.keys() == new.keys():
        for key in sorted(old):
            yield from differences(old[key], new[key], f"{field}.{key}" if field else key)
        return
    else:
        same = type(old) is type(new) and old == new
    if not same:
        yield dict(field=field, archived=sample_value(old), rebuilt=sample_value(new))


def sample_value(value):
    if type(value) is float and not math.isfinite(value):
        return repr(value)
    if isinstance(value, (dict, list, bytes)):
        return repr(value)[:300]
    return value


def clean_groups(table):
    rows = (row for batch in table.to_batches(max_chunksize=256) for row in batch.to_pylist())
    for sid, group in groupby(rows, key=lambda row: source_id(row["source_id"])):
        yield sid, list(group)


def clean_comparison(old_path, new_path, diff):
    old, new = (pq.read_table(path) for path in (old_path, new_path))
    for table in (old, new):
        if table.schema.field("source_id").type != pa.int64():
            raise ValueError("Clean light curve source_id must be int64")
    old_ids, new_ids = ({source_id(sid) for sid in t["source_id"].to_pylist()} for t in (old, new))
    for sid in sorted(old_ids - new_ids):
        diff.add("missing_source", source_id=source_id(sid))
    for sid in sorted(new_ids - old_ids):
        diff.add("extra_source", source_id=source_id(sid))
    if set(old.column_names) != set(new.column_names):
        diff.add("columns", missing=sorted(set(old.column_names) - set(new.column_names)),
                 extra=sorted(set(new.column_names) - set(old.column_names)))
    else:
        new_groups = iter(clean_groups(new.sort_by("source_id")))
        sid_new, rows_new = next(new_groups, (None, None))
        for sid_old, rows_old in clean_groups(old.sort_by("source_id")):
            while sid_new is not None and sid_new < sid_old:
                sid_new, rows_new = next(new_groups, (None, None))
            if sid_new != sid_old:
                continue
            if len(rows_old) != len(rows_new):
                diff.add("row_count", source_id=sid_old, archived=len(rows_old), rebuilt=len(rows_new))
            for i, (a, b) in enumerate(zip(rows_old, rows_new)):
                for entry in differences(a, b):
                    diff.add("value", source_id=sid_old, row=i, **entry)
    return new_ids, diff.result(archived_sources=len(old_ids), rebuilt_sources=len(new_ids),
                                archived_rows=len(old), rebuilt_rows=len(new))


def event_key(sid, event):
    sign, peak = event["sign"], event["t_peak"]
    if sign not in ("dip", "brightening") or type(peak) not in (int, float) or not math.isfinite(peak):
        raise ValueError(f"Invalid event key for {sid}")
    return sid, sign, peak


def event_index(rows, detector):
    by_key = defaultdict(list)
    sources = {}
    for row in _iterable(rows, "detection rows"):
        sid = source_id(row["source_id"])
        if sid in sources or ("source_id_str" in row and source_id(row["source_id_str"]) != sid):
            raise ValueError(f"Duplicate or inconsistent detection source_id {sid}")
        max_score = row["max_score"] if detector == "v1" else None
        if detector == "v1" and (type(max_score) not in (float, int) or not math.isfinite(max_score)):
            raise ValueError(f"Invalid v1 max_score for {sid}")
        sources[sid] = max_score
        events = row["all_events"] if detector == "v1" else [row]
        if not events or (detector == "v1" and row["n_events"] != len(events)):
            raise ValueError(f"Invalid detection event count for {sid}")
        for event in events:
            scores = tuple(event[name] for name in SCORES[detector])
            if not all(type(score) in (float, int) and math.isfinite(score) for score in scores):
                raise ValueError(f"Invalid {detector} score for {sid}")
            # Preserve multiplicity if distinct v1 event windows happen to share the same peak.
            by_key[event_key(sid, event)].append(scores)
    return sources, by_key


def detection_comparison(old, new, detector, diff):
    old_sources, old_events = event_index(old, detector)
    new_sources, new_events = event_index(new, detector)
    for sid in sorted(old_sources.keys() - new_sources.keys()):
        diff.add("missing_source", source_id=sid)
    for sid in sorted(new_sources.keys() - old_sources.keys()):
        diff.add("extra_source", source_id=sid)
    if detector == "v1":
        for sid in sorted(old_sources.keys() & new_sources.keys()):
            for entry in differences(float(old_sources[sid]), float(new_sources[sid]), "max_score"):
                diff.add("score", source_id=sid, **entry)
    for key in sorted(old_events.keys() | new_events.keys()):
        a, b = sorted(old_events.get(key, ())), sorted(new_events.get(key, ()))
        if len(a) != len(b):
            diff.add("missing_event" if len(a) > len(b) else "extra_event", event_key=key,
                     archived_count=len(a), rebuilt_count=len(b))
        for i, (old_scores, new_scores) in enumerate(zip(a, b)):
            for name, x, y in zip(SCORES[detector], old_scores, new_scores):
                for entry in differences(float(x), float(y), name):
                    diff.add("score", event_key=key, occurrence=i, **entry)
    return diff.result(archived_sources=len(old_sources), rebuilt_sources=len(new_sources),
                       archived_events=sum(map(len, old_events.values())), rebuilt_events=sum(map(len, new_events.values())))

def in_region_candidates(data, old_tables, region, regions):
    regions = frozenset(_iterable(regions, "regions"))
    cohort = {}
    for sid, (table, label) in candidates.old_sources(old_tables, with_cohorts=True).items():
        assigned = fetch_bulk.longest_region(sid, regions)
        if assigned is None:
            raise ValueError(f"No ESA region for withdrawn origin {table}, source {sid}")
        if assigned == region:
            cohort[sid] = (table, label)

    roster = {}
    for row in candidates.parquet_rows(data / "candidates/candidates.parquet", candidates.CANDIDATE_SCHEMA,
                                      columns=["source_id", "old_table", "event_id"]):
        sid = source_id(row["source_id"])
        if sid in cohort:
            if sid in roster or row["old_table"] != cohort[sid][0]:
                raise ValueError(f"Conflicting candidate roster row for {sid}")
            roster[sid] = row
    # Keep unmatched rows visible and fail recovery coverage without dropping them.
    return [dict(roster.get(sid, dict(source_id=sid, old_table=table, event_id=None)),
                 cohort=label, roster_linked=sid in roster)
            for sid, (table, label) in sorted(cohort.items())]


def raw_sources(paths, wanted):
    wanted = _source_ids(wanted, "wanted")
    found, n_rows = set(), 0
    for path in _iterable(paths, "paths"):
        with pq.ParquetFile(path) as table:
            if table.schema_arrow.field("source_id").type != pa.int64():
                raise ValueError("GaiaSource source_id must be int64")
            n_rows += table.metadata.num_rows
            for batch in table.iter_batches(columns=["source_id"]):
                found.update(wanted.intersection(batch.column(0).to_pylist()))
    return found, n_rows


class LocalV1Output:
    """The harvester has no local output interface. Give it only local capture handles."""

    def __init__(self, path, region):
        self.path = path
        self.prefix = f"dr4_v1_r2/calibrated/tiles/{region}/"

    def blob(self, name):
        key = name.removeprefix(self.prefix)
        if name == key or key not in V1_FILES:
            raise ValueError(f"Unexpected harvester output: {name}")
        path = self.path / key
        return LocalV1Blob(path)


@dataclass(frozen=True)
class LocalV1Blob:
    path: Path

    def exists(self):
        return self.path.is_file()

    def upload_from_filename(self, filename):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with Path(filename).open("rb") as source, self.path.open("xb") as target:
            shutil.copyfileobj(source, target)


@contextmanager
def legacy_runtime(work, workers):
    v1 = LEGACY / "detector_v1"
    paths = [str(v1 / "src"), str(LEGACY / "decode_v1_r2"), str(LEGACY / "detector_v21")]
    env = dict(GAIA_REPO_ROOT=str(v1), V21_MAX_WORKERS=str(workers), TMPDIR=str(work),
               MPLCONFIGDIR=str(work / "matplotlib"), XDG_CACHE_HOME=str(work / "cache"),
               OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1", NUMEXPR_NUM_THREADS="1")
    with patch.object(sys, "path", paths + sys.path), patch.dict(os.environ, env), patch.object(tempfile, "tempdir", str(work)):
        yield


def restricted_legacy_reader(*args, **kwargs):
    raise RuntimeError("Credential helpers are not part of detector replay")


@contextmanager
def guard_legacy_readers():
    legacy_config = importlib.import_module("gaia_dipper.config")
    with (patch.object(legacy_config, "load_dotenv_file", restricted_legacy_reader),
          patch.object(legacy_config, "_load_gcs_key_secrets", restricted_legacy_reader)):
        yield


def capture_v1_chunk(args):
    """Keep the frozen detector's marks through the harvester's lossy export, including in spawn workers."""
    chunk, config = _iterable(args, "v1 worker arguments")
    chunk = _reiterable(chunk, "v1 worker chunk")
    harvester = importlib.import_module("dza_multitile_harvester")
    original = getattr(harvester, "_scan_regions_original_score", harvester._score_clean_lc_chunk)
    detect = harvester.detect_events
    marks = {}
    pending = iter(chunk)

    def observe(lc, config):
        index, expected = next(pending)
        if lc is not expected:
            raise ValueError("Frozen v1 worker changed its input order")
        result = detect(lc, config)
        if result.detected and result.events:
            marks[index] = [event.to_dict() for event in result.events]
        return result

    with patch.object(harvester, "detect_events", observe):
        hits = original((chunk, config))
    if next(pending, None) is not None or len(hits) != len(marks):
        raise ValueError("Frozen v1 worker did not report all detector calls or hits")
    for index, hit in hits:
        native = marks.pop(index)
        hit["_fresh_native_events"] = native
        for event, payload in zip(hit["all_events"], native, strict=True):
            event["marked_transit_ids"] = payload.get("marked_transit_ids")
    return hits


@contextmanager
def observe_v1(harvester, observe_decode, observe_eligible, phase, transform_decoded=None, native_events=None,
               transform_eligible=None):
    """Observation is all-or-none. The overlay and native sink are independent hooks."""
    callbacks = (observe_decode, observe_eligible, phase)
    observing = any(callback is not None for callback in callbacks)
    if observing and not all(callable(callback) for callback in callbacks):
        raise ValueError("V1 observer callbacks must be all None or all callable")
    if transform_decoded is not None and not callable(transform_decoded):
        raise ValueError("V1 transform_decoded must be None or callable")
    if transform_eligible is not None and not callable(transform_eligible):
        raise ValueError("V1 transform_eligible must be None or callable")
    if native_events is not None and not isinstance(native_events, MutableMapping):
        raise ValueError("V1 native_events must be None or a mutable mapping")

    def decode_with_observer(epochs, metadata, **kwargs):
        if phase is not None:
            phase("decode")
        if observe_decode is not None:
            observe_decode(epochs, metadata)
        rows = decode(epochs, metadata, **kwargs)
        return transform_decoded(rows) if transform_decoded is not None else rows

    def validate_then_score(*args, **kwargs):
        result = validate(*args, **kwargs)
        if phase is not None and result.get("gate_passed"):
            phase("v1_score")
        return result

    def observe_eligibility(row, config):
        result = filter_star(row, config)
        if result.eligible and result.clean_lc is not None:
            if observe_eligible is not None:
                observe_eligible(row["source_id"])
            if transform_eligible is not None:
                lc = transform_eligible(result.clean_lc)
                if lc is not result.clean_lc:
                    result = replace(result, clean_lc=lc)
        return result

    def capture_then_cluster(hits, *args, **kwargs):
        hits = _reiterable(hits, "v1 hits")
        for _, hit in hits:
            sid = hit["source_id"]
            if sid in native_events:
                raise ValueError("Duplicate source in frozen v1 hit sidecars")
            native_events[sid] = hit.pop("_fresh_native_events", None)
        return clusters(hits, *args, **kwargs)

    with ExitStack() as stack:
        if observing or transform_decoded is not None:
            decode = harvester.fast_decode_ep_table_to_v1_rows
            stack.enter_context(patch.object(harvester, "fast_decode_ep_table_to_v1_rows", decode_with_observer))
        if observing:
            validate = harvester.dg.validate_decoded_dr4_epochs
            stack.enter_context(patch.object(harvester.dg, "validate_decoded_dr4_epochs", validate_then_score))
        if observing or transform_eligible is not None:
            filter_star = harvester.filter_and_check_eligibility
            stack.enter_context(patch.object(harvester, "filter_and_check_eligibility", observe_eligibility))
        if native_events is not None:
            clusters = harvester._evaluate_detections_and_clusters
            stack.enter_context(patch.object(harvester, "_scan_regions_original_score",
                                             harvester._score_clean_lc_chunk, create=True))
            stack.enter_context(patch.object(harvester, "_score_clean_lc_chunk", capture_v1_chunk))
            stack.enter_context(patch.object(harvester, "_evaluate_detections_and_clusters", capture_then_cluster))
        yield

@guard_legacy_readers()
def produce_v1(raw, out, region, archived, workers, *, wave=None, observe_decode=None, observe_eligible=None,
               phase=None, transform_decoded=None, native_events=None, transform_eligible=None):
    if not isinstance(raw, Mapping):
        raise ValueError("V1 raw inputs must be a mapping of tables to paths")
    harvester = importlib.import_module("dza_multitile_harvester")
    model = read_json(LEGACY / "detector_v1/artifacts/frozen_model.json")
    eligibility = harvester.EligibilityConfig(**model["eligibility_config"])
    detector = harvester.DetectorConfig(**model["detector_config"])
    eligibility_hash = hashlib.sha256(json.dumps(asdict(eligibility), sort_keys=True).encode()).hexdigest()[:16]
    for key, actual, expected in (
        ("config_hash", detector.config_hash(), harvester.EXPECTED_CONFIG_HASH),
        ("eligibility_config_hash", eligibility_hash, harvester.EXPECTED_ELIG_SHA256_PREFIX),
        ("threshold_T", detector.score_threshold, harvester.EXPECTED_THRESHOLD),
    ):
        if actual != expected or (archived is not None and actual != archived[key]):
            raise ValueError(f"Frozen v1 configuration differs on {key}")
    lock_ids = harvester.load_dr3_lock_ids(LEGACY / "decode_v1_r2/dr3_excluded_ids.txt")

    def local_table(table, tile, dest, optional=False):
        if tile != region or table not in TABLES:
            raise ValueError(f"Unexpected decode input: {table}/{tile}")
        paths = sorted(_iterable(raw.get(table, ()), f"paths for {table}"))
        if not paths and not optional:
            raise FileNotFoundError(f"No verified local files for {table}")
        # Preserve the frozen decoder token. It is written into data_release_provenance of clean_lightcurves.parquet,
        # which the archived replay compares byte for byte, so it is decoder provenance, not the transport. The
        # receipts record the verified bucket inputs and scan57k.input_transport logs the real transport.
        return paths, "CDN77" if paths else "NONE"

    with (patch.object(harvester, "download_tile_parquets_cdn77", local_table),
          observe_v1(harvester, observe_decode, observe_eligible, phase, transform_decoded, native_events,
                     transform_eligible)):
        return harvester.process_one_tile(
            region, wave=archived["wave"] if archived is not None else wave,
            run_id="dr4_v1_r2", mag_mode="calibrated", source="cdn77",
            det_cfg=detector, elig_cfg=eligibility, det_d=model["detector_config"], dr3_locks=lock_ids,
            bucket=LocalV1Output(out, region), score_workers=workers)


@guard_legacy_readers()
def load_v21_bundle(archive, pin, path, archived=None, done=None):
    pipe = importlib.import_module("v2_1_dr4_pipeline_calibrated")
    bundle = load_bundle(archive, pin, path, pipe.FrozenV2Bundle.load)
    manifest = read_json(LEGACY / "detector_v21/v2_dr4_bundle_manifest_calibrated.json")
    actual = json.loads(json.dumps(bundle.to_manifest_dict()))
    for key in ("cut_config_hash", "threshold_primary", "threshold_strict", "w_cnn", "feature_names",
                "split_manifest", "persisted_source_id_counts"):
        if actual[key] != manifest[key] or (archived is not None and key in archived and actual[key] != archived[key]):
            raise ValueError(f"Frozen bundle differs from its manifest or archived scan on {key}")
    if actual["cut_config_hash"] != CUT or (done is not None and done["bundle_tag"] != f"v21_{CUT[:12]}"):
        raise ValueError("Unexpected v2.1 cut or completion marker")
    return bundle


def score_v21(bundle, clean, region, *, phase=None, native_events=None, native_bounds_sources=None,
              transform_eligible=None):
    """Optionally capture full native marks or just the native bounds for selected hosts."""
    if phase is not None and not callable(phase):
        raise ValueError("V2.1 phase must be None or callable")
    if native_events is not None and not isinstance(native_events, MutableMapping):
        raise ValueError("V2.1 native_events must be None or a mutable mapping")
    if transform_eligible is not None and not callable(transform_eligible):
        raise ValueError("V2.1 transform_eligible must be None or callable")
    if native_bounds_sources is not None:
        if native_events is None:
            raise ValueError("V2.1 native_bounds_sources requires a native_events sink")
        native_bounds_sources = _source_id_set(native_bounds_sources, name="V2.1 native_bounds_sources")
    return _score_v21(bundle, clean, region, phase, native_events, native_bounds_sources, transform_eligible)


@guard_legacy_readers()
def _score_v21(bundle, clean, region, phase, native_events, native_bounds_sources, transform_eligible):
    pipe = importlib.import_module("v2_1_dr4_pipeline_calibrated")
    if phase is not None:
        phase("v21_load")
    stars, stats = pipe.load_dr4_stars_from_parquets(
        [(region, clean)], bundle.eligibility_config, cm_cfg=bundle.common_mode_config)
    if transform_eligible is not None:
        stars = transform_eligible(stars)
    if phase is not None:
        phase("v21_score")
    if native_events is None:
        rows = pipe.score_and_accept_stars(stars, bundle, prefer_cuda=False, progress_label=f"tile_{region}")
    else:
        build = pipe._build_candidate_record

        def candidate_with_marks(star, info, *args):
            record = build(star, info, *args)
            sid = record["source_id"]
            if native_bounds_sources is None:
                record["marked_transit_ids"] = deepcopy(info.get("marked_transit_ids"))
            elif sid not in native_bounds_sources:
                return record
            if record["pre_cluster_accepted"]:
                if sid in native_events:
                    raise ValueError("Duplicate source in frozen v2.1 event sidecars")
                if native_bounds_sources is not None:
                    native_events[sid] = {"event": {key: deepcopy(info.get(key)) for key in ("t_start", "t_end")}}
                    return record
                event = {key: deepcopy(info.get(key)) for key in (
                    "sign", "t_start", "t_end", "t_peak", "n_marked_transits", "n_distinct_marked_tids",
                    "marked_transit_ids", "marked_times", "marked_indices", "i", "j")}
                native_events[sid] = dict(event=event, t=deepcopy(star.get("t")), tid=deepcopy(star.get("tid")))
            return record

        with patch.object(pipe, "_build_candidate_record", candidate_with_marks):
            rows = pipe.score_and_accept_stars(stars, bundle, prefer_cuda=False, progress_label=f"tile_{region}")
    if len(rows) != len(stars) or any(row["source_id"] != star["source_id"] for row, star in zip(rows, stars)):
        raise ValueError("Frozen v2.1 score records do not cover the loaded stars in order")
    accepted, summary = pipe.summarize_accepted_scan_records(rows, bundle)
    return rows, accepted, dict(summary, load_stats=stats)


def produce_v21(archive, pin, work, clean, region, archived, done):
    bundle = load_v21_bundle(archive, pin, work / "bundle.pkl", archived, done)
    return score_v21(bundle, clean, region)


def historic_route(row):
    event = row["event_id"] or ""
    if row["cohort"] in ("bright_benchmark_v3_v4", "v3_v4_bright_followup"):
        return "carryover"
    if re.match(r"^(?:b1:)?v21:", event):
        return "v2.1"
    if re.match(r"^(?:b1:)?v1:", event):
        return "v1"
    if re.match(r"^(?:b1:)?poolh(?:[_:]|$)", event, re.IGNORECASE):
        return "Pool H"
    return "other" if event else "unknown"


def historical_event(row, archived, region):
    """Wave A/B1 keys contain the zero-based index into the archived detection JSON."""
    match = re.fullmatch(r"(?:b1:)?v21:([^:]+):([0-9]+):([0-9]+)", row["event_id"] or "")
    if archived is None or not match or match[1] != region or int(match[2]) != row["source_id"]:
        return None
    archived = _reiterable(archived, "archived detections")
    i = int(match[3])
    if i >= len(archived) or source_id(archived[i]["source_id"]) != row["source_id"]:
        return None
    return event_key(row["source_id"], archived[i])


def recovery_rows(roster, region, raw=None, clean=None, v1=None, pre=None, veto=None, accepted=None, archived=None):
    raw, clean, pre, veto = (None if ids is None else _source_ids(ids, name)
                             for name, ids in (("raw", raw), ("clean", clean), ("pre", pre), ("veto", veto)))
    if archived is not None:
        archived = _reiterable(archived, "archived detections")
    v1_sources = None if v1 is None else {source_id(row["source_id"]) for row in _iterable(v1, "v1 detections")}
    v21_keys = None if accepted is None else {event_key(source_id(row["source_id"]), row)
                                             for row in _iterable(accepted, "accepted detections")}
    v21_sources = None if v21_keys is None else {key[0] for key in v21_keys}
    for row in _iterable(roster, "roster"):
        sid = row["source_id"]
        route = historic_route(row)
        values = {name: None if ids is None else sid in ids for name, ids in
                  (("in_raw", raw), ("in_clean", clean), ("v1_hit", v1_sources),
                   ("v21_pre_cluster", pre), ("v21_cluster_veto", veto), ("v21_accepted", v21_sources))}
        stage = "not_scored"
        for name, expected, label in (
            ("in_raw", False, "not_in_raw"), ("in_clean", False, "not_clean"),
            ("v21_accepted", True, "v21_accepted"), ("v21_cluster_veto", True, "v21_cluster_veto"),
            ("v21_pre_cluster", True, "v21_pre_cluster"), ("v1_hit", True, "v1_hit"),
            ("v21_accepted", False, "no_detector_hit"),
        ):
            if values[name] is expected:
                stage = label
                break
        key = historical_event(row, archived, region) if route == "v2.1" else None
        exact = None if key is None or v21_keys is None else key in v21_keys
        if route != "v2.1":
            event_status = "not_v21_route"
        elif archived is None:
            event_status = "not_scored"
        elif key is None:
            event_status = "unknown_event_key"
        elif exact is None:
            event_status = "not_scored"
        else:
            event_status = "recovered" if exact else "not_recovered"
        yield dict(**row, region=region, historical_route=route, **values, replay_stage=stage,
                   exact_v21_event=event_status, campaign_sign=key[1] if key else None,
                   campaign_t_peak=key[2] if key else None)


def write_recovery(out, roster, region, diff, **evidence):
    rows = list(recovery_rows(roster, region, **evidence))
    fields = ("source_id", "old_table", "event_id", "cohort", "roster_linked", "region", "historical_route",
              "in_raw", "in_clean", "v1_hit", "v21_pre_cluster", "v21_cluster_veto", "v21_accepted",
              "replay_stage", "exact_v21_event", "campaign_sign", "campaign_t_peak")
    temp = out / "recovery.tmp"
    with temp.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    temp.replace(out / "recovery.csv")
    for row in rows:
        if not row["roster_linked"]:
            diff.add("missing_candidate_roster_row", source_id=row["source_id"], old_table=row["old_table"])
    return diff.result(
        rows=len(rows), tables=dict(Counter(row["old_table"] for row in rows)),
        historical_routes=dict(Counter(row["historical_route"] for row in rows)),
        replay_stages=dict(Counter(row["replay_stage"] for row in rows)),
        exact_v21_events=dict(Counter(row["exact_v21_event"] for row in rows)),
        v21_source_hits=sum(row["v21_accepted"] is True for row in rows),
        any_detector_source_hits=sum(row["v1_hit"] is True or row["v21_accepted"] is True for row in rows))

def replay(data, out, old_tables, region, archive, workers):
    from . import fetch_routed

    report = dict(region=region, bucket=archive.bucket, started_utc=datetime.now(timezone.utc).isoformat(),
                  tolerances=dict(atol=config.DETECTOR_REPLAY_ATOL, rtol=config.DETECTOR_REPLAY_RTOL),
                  stages={name: dict(status="not_run") for name in STAGES}, inputs={})
    diffs = {name: Differences() for name in STAGES}
    receipts = report["inputs"]
    stages = report["stages"]
    roster, evidence = None, {}
    stage = "setup"
    error = None
    try:
        verify_vendor(LEGACY)
        pins = {row["name"]: Pin(**row) for row in read_json(LEGACY / f"objects_{region}.json")}
        v1_prefix = f"dr4_v1_r2/calibrated/tiles/{region}"
        v21_prefix = f"dr4_night_v21/tiles/{region}"
        receipts["archive_pins"] = [asdict(pins[name]) for name in (
            f"{v1_prefix}/tile_summary.json", f"{v1_prefix}/clean_lightcurves.parquet",
            f"{v1_prefix}/detections_v1.json", f"{v21_prefix}/summary_v21.json",
            f"{v21_prefix}/v21_{CUT[:12]}.done", f"{v21_prefix}/detections_v21.json", BUNDLE)]
        # The rebuild saves out on exit, even if a killed replay could not clean up.
        with fetch_routed.private_workspace(out, data, prefix="detector-replay-work-") as directory:
            work = Path(directory)
            stage = "raw"
            with egress.Session("bulk_complete_file") as session:
                current, regions, receipts["esa_checksum_lists"] = esa_indexes(
                    region, lambda url: fetch_bulk.get(session, url, lambda response: response.content))
            roster = in_region_candidates(data, old_tables, region, regions)
            marker_name = f"dr4_raw_cdn77/{region}/_mirror_manifest.json"
            receipts["raw_objects"] = []
            try:
                marker = archive.describe(marker_name)
                receipts["mirror_manifest"] = asdict(marker)
                marker_path = work / "mirror.json"
                archive.verified_copy(marker, marker_path)
            except ObjectMissing:
                diffs["raw"].add("missing_mirror_manifest", object=marker_name)
                stages["raw"] = diffs["raw"].result()
            else:
                paths, stages["raw"] = raw_comparison(current, read_json(marker_path), archive, region,
                                                     work / "mirror", diffs["raw"], receipts["raw_objects"])
            if stages["raw"]["status"] == "match":
                evidence["raw"], stages["raw"]["gaia_source_rows"] = raw_sources(
                    paths["GaiaSource"], {row["source_id"] for row in roster})
                ref, new = work / "reference", work / "rebuilt"
                ref.mkdir()
                new.mkdir()

                def reference(prefix, name):
                    return archive.verified_copy(pins[f"{prefix}/{name}"], ref / name)

                stage = "decode"
                archived_v1 = read_json(reference(v1_prefix, "tile_summary.json"))
                if (archived_v1["tile_id"], archived_v1["run_id"], archived_v1["mag_mode"]) != (
                    region, "dr4_v1_r2", "calibrated"
                ):
                    raise ValueError("Archived v1 summary names the wrong run")
                with legacy_runtime(work, workers):
                    rebuilt_v1 = produce_v1(paths, new, region, archived_v1, workers)
                clean_file = "clean_lightcurves.parquet"
                old_clean = reference(v1_prefix, clean_file)
                evidence["clean"], stages["decode"] = clean_comparison(old_clean, new / clean_file, diffs["decode"])
                decode_counts = ("total_stars_in_tile", "clean_selected", "excl_dr3_locks",
                                 "excl_all_source_phot_unreliable_g", "n_decoded")
                for name in decode_counts:
                    if archived_v1[name] != rebuilt_v1[name]:
                        diffs["decode"].add("tile_count", field=name, archived=archived_v1[name], rebuilt=rebuilt_v1[name])
                stages["decode"].update(diffs["decode"].result(
                    archived_counts={k: archived_v1[k] for k in decode_counts},
                    rebuilt_counts={k: rebuilt_v1[k] for k in decode_counts}))

                stage = "v1"
                name = "detections_v1.json"
                evidence["v1"] = read_json(new / name)
                stages["v1"] = detection_comparison(read_json(reference(v1_prefix, name)), evidence["v1"],
                                                    "v1", diffs["v1"])
                stages["v1"].update(threshold_T=rebuilt_v1["threshold_T"],
                                    config_hash=rebuilt_v1["config_hash"],
                                    eligibility_config_hash=rebuilt_v1["eligibility_config_hash"])

                stage = "v21"
                archived_v21 = read_json(reference(v21_prefix, "summary_v21.json"))
                done = read_json(reference(v21_prefix, f"v21_{CUT[:12]}.done"))
                name = "detections_v21.json"
                det_pin = pins[f"{v21_prefix}/{name}"]
                if not any(r["blob"] == det_pin.name and r["size_bytes"] == det_pin.size
                           and r["md5_b64"] == det_pin.md5_hash and r["md5_verified"] is True
                           for r in done["outputs"]):
                    raise ValueError("v2.1 completion marker does not bind the archive detections")
                evidence["archived"] = read_json(reference(v21_prefix, name))
                with legacy_runtime(work, workers):
                    records, evidence["accepted"], summary = produce_v21(
                        archive, pins[BUNDLE], work, new / clean_file, region, archived_v21, done)
                evidence["pre"] = {source_id(row["source_id"]) for row in records if row["pre_cluster_accepted"]}
                evidence["veto"] = {source_id(row["source_id"]) for row in records if row["tile_epoch_cluster_vetoed"]}
                for key in ("n_eligible_scanned", "n_pre_cluster_accepted", "n_vetoed_tile_epoch_cluster",
                            "n_accepted_total"):
                    if archived_v21[key] != summary[key]:
                        diffs["v21"].add("tile_count", field=key, archived=archived_v21[key], rebuilt=summary[key])
                stages["v21"] = detection_comparison(evidence["archived"], evidence["accepted"], "v21", diffs["v21"])
                stages["v21"].update(cut_config_hash=CUT, n_pre_cluster=len(evidence["pre"]),
                                     n_cluster_veto=len(evidence["veto"]))
    except Exception as exc:
        error = dict(stage=stage, type=type(exc).__name__, reason=str(exc))
        if stage in stages:
            stages[stage]["status"] = "error"

    if roster is not None:
        try:
            stages["recovery"] = write_recovery(out, roster, region, diffs["recovery"], **evidence)
            if stages["raw"]["status"] != "match" or stages["v21"]["status"] in ("error", "not_run"):
                stages["recovery"]["status"] = "partial"
        except Exception as exc:
            error = error or dict(stage="recovery", type=type(exc).__name__, reason=str(exc))
            stages["recovery"]["status"] = "error"
    if error is not None:
        report["error"] = error
    report["status"] = ("infrastructure_failure" if error is not None else
                        "match" if all(item["status"] == "match" for item in stages.values()) else "mismatch")
    report["finished_utc"] = datetime.now(timezone.utc).isoformat()
    write_json(out / "diff_samples.json", {name: diff.samples for name, diff in diffs.items()})
    write_json(out / "report.json", report)
    print(f"Detector replay {region}: {report['status']}")
    return int(error is not None)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--region", choices=[config.DETECTOR_REPLAY_REGION], required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--old-tables", type=Path)
    parser.add_argument("--workers", type=int, default=min(16, os.cpu_count() or 1))
    args = parser.parse_args(argv)
    if args.workers < 1:
        parser.error("--workers must be positive")
    data = args.data.resolve()
    out = data / "detector_replay"
    old = args.old_tables or data.parent / "legacy/phase2_mega_release_prep/final_v4_upload_staging"
    try:
        archive = Archive(args.bucket)
        if out.is_symlink():
            raise ValueError("Refusing a symlinked detector replay output directory")
        out.mkdir(parents=True, exist_ok=True)
        for name in ("report.json", "report.tmp", "diff_samples.json", "diff_samples.tmp", "recovery.csv", "recovery.tmp"):
            if (out / name).is_symlink():
                raise ValueError(f"Refusing a symlinked detector replay output: {name}")
        # A failed rerun must not leave the previous run's report or recovery table looking current.
        for name in ("report.json", "diff_samples.json", "recovery.csv"):
            (out / name).unlink(missing_ok=True)
        with patch.dict(os.environ, {"CLOUDSDK_CORE_DISABLE_FILE_LOGGING": "true"}):
            return replay(data, out, old, args.region, archive, args.workers)
    except (OSError, ValueError) as exc:
        print(f"Detector replay: {exc}", file=sys.stderr)
        return 1
