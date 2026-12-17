"""Stream sealed Stage 2B archives into packet-linked Parquet tables.

Join product rows to packets on (run, directory). Table schemas preserve
Gaia units and IDs. No packet rows are published by an unverified archive.
"""

import os
if __name__ == "__main__":
    from cat1.extract_packets import main

    raise SystemExit(main())

import argparse
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from contextlib import ExitStack, contextmanager
import gzip
import hashlib
from itertools import groupby
import json
import math
from pathlib import Path
import re
from shutil import copyfile
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import zlib

import pyarrow as pa
import pyarrow.parquet as pq


PROJECT = os.environ.get("GAIA_GCP_PROJECT", "your-gcp-project")
CAMPAIGN = "gs://your-gcs-bucket/phase2_stage2b"
ARCHIVE = "stage2b_packets.tar.gz"
MANIFEST = "stage2b_manifest.json"
HASHED = ("observations.json", "raw_af.json", "dossier.json", "review.txt")
MEMBERS = set(HASHED) | {"proof_panel.png", "reproduce.pyz"}
DIRECTORY = re.compile(r"targets/[0-9a-f]{64}")
SHA256 = re.compile(r"[0-9a-f]{64}")
KEY = ["release", "source_id", "event_id"]
PRODUCTS = ("phot", "af", "ast", "image", "field", "xpc", "nss", "all_source_astrometry")
CHUNK = 1024 * 1024

I, F, S, B = pa.int64(), pa.float64(), pa.string(), pa.bool_()
LI, LF, LB = pa.list_(I), pa.list_(F), pa.list_(B)
LINK = [("run", S), ("directory", S)]
PHOT_BANDS = ("g", "bp", "rp")
XPC_GROUPS = (
    "treated_blending", "treated_contaminating", "untreated_blending",
    "untreated_contaminating",
)

# Units are those supplied by the packet products. No science values are transformed.
GAIA_DAY = "days, BJD(TCB) minus 2455197.5"


def schema(fields, units=None):
    units = units or {}
    return pa.schema([
        pa.field(name, dtype, metadata={"unit": units[name]} if name in units else None)
        for name, dtype in fields
    ], metadata={
        "nulls": "Source nulls are retained. Individual reasons are not supplied unless recorded.",
    })


ROW_FIELDS = {
    "phot": [
        ("solution_id", I), ("source_id", I), ("transit_id", I), ("g_n_obs", I),
        ("phot_ccd_proc_flags", LI), ("xp_ccd_info_flags", LI),
        ("transit_acq_flags", I), ("transit_proc_flags", I),
    ] + [
        (f"{band}_{key}", F) for band in PHOT_BANDS
        for key in ("obs_time", "flux", "flux_error", "flux_over_error", "mag")
    ],
    "af": [
        ("source_id", I), ("transit_id", I), ("af_obs_time", LF), ("af_flux", LF),
        ("af_flux_error", LF), ("phot_ccd_proc_flags", LI), ("ccd_acq_flags", LI),
        ("ccd_proc_flags", LI), ("transit_acq_flags", I),
    ],
    "ast": [
        ("source_id", I), ("transit_id", I), ("obs_time_tcb", LI), ("scan_pos_angle", LF),
        ("centroid_pos_al", LF), ("centroid_pos_error_al", LF), ("parallax_factor_al", F),
        ("used_by_agis_al", LB), ("blended", B), ("multipeak", B), ("g_class", I),
        ("gates", LI), ("transit_acq_flags", I), ("ccd_proc_flags", LI),
    ],
    "image": [
        ("transit_id", I), ("scan_pos_angle", LF), ("ccd_acq_flags", LI),
        ("n_samp_al", LI), ("n_samp_ac", LI), ("sample_size_al", LF), ("sample_size_ac", LF),
        ("sample_pos_al", LF), ("sample_pos_ac", LF), ("transit_acq_flags", I),
        ("ra0", F), ("dec0", F), ("shape_af", LI),
    ],
    "field": [
        ("source_id", I), ("ra", F), ("dec", F), ("ref_epoch", F), ("pmra", F), ("pmdec", F),
        ("phot_g_mean_mag", F), ("bp_rp", F), ("parallax", F), ("parallax_error", F),
        ("ruwe", F), ("ipd_frac_multi_peak", I), ("phot_bp_mean_flux", F),
        ("phot_rp_mean_flux", F), ("phot_g_mean_flux", F), ("ipd_gof_harmonic_amplitude", F),
        ("ipd_gof_harmonic_phase", F), ("ag", F), ("ebpminrp", F), ("teff", F), ("logg", F),
    ],
    "xpc": [("solution_id", I), ("source_id", I), ("transit_id", I)] + [
        (f"{band}_proc_flags", I) for band in ("bp", "rp")
    ] + [
        (f"{band}_{group}_{suffix}", dtype)
        for band in ("bp", "rp") for group in XPC_GROUPS
        for suffix, dtype in (("sources", LI), ("flux", F))
    ],
    "nss": [("source_id", I), ("solution_type", S), ("period", F), ("period_error", F)],
    "all_source_astrometry": [("source_id", I)],
}
UNITS = {
    "packets": {
        "ra": "deg", "dec": "deg", "event_start": GAIA_DAY, "event_peak": GAIA_DAY,
        "event_end": GAIA_DAY, "published_peak_fraction": "fraction",
    },
    "phot": {
        f"{band}_{key}": unit for band in PHOT_BANDS for key, unit in (
            ("obs_time", GAIA_DAY), ("flux", "electron/s"), ("flux_error", "electron/s"),
            ("flux_over_error", "ratio"), ("mag", "mag"),
        )
    },
    "af": {"af_obs_time": GAIA_DAY, "af_flux": "electron/s", "af_flux_error": "electron/s"},
    "ast": {
        "obs_time_tcb": "nanoseconds, TCB minus JD 2455197.5",
        "scan_pos_angle": "deg", "centroid_pos_al": "mas", "centroid_pos_error_al": "mas",
    },
    "image": {
        "scan_pos_angle": "deg", "ra0": "deg", "dec0": "deg", "n_samp_al": "count",
        "n_samp_ac": "count", "sample_size_al": "mas", "sample_size_ac": "mas",
        "sample_pos_al": "mas", "sample_pos_ac": "mas",
    },
    "field": {
        "ra": "deg", "dec": "deg", "ref_epoch": "Julian year (TCB)", "pmra": "mas/year",
        "pmdec": "mas/year", "parallax": "mas", "parallax_error": "mas",
        "phot_g_mean_mag": "mag", "bp_rp": "mag", "ag": "mag", "ebpminrp": "mag", "teff": "K",
        "phot_bp_mean_flux": "electron/s", "phot_rp_mean_flux": "electron/s",
        "phot_g_mean_flux": "electron/s", "ipd_gof_harmonic_phase": "deg",
    },
    "nss": {"period": "days", "period_error": "days"},
}
SCHEMAS = {
    "packets": schema(LINK + [
        ("archive_sha256", S), ("source_id", I), ("event_id", S), ("ra", F), ("dec", F),
        ("event_start", F), ("event_peak", F), ("event_end", F), ("event_sign", S),
        ("time_system", S), ("original_marked", I), ("published_peak_fraction", F),
        ("asteroid_state", S), ("ready_for_referee", B),
        ("review_txt_sha256", S), ("review_has_faint_note", B), ("ephemeris_json", S),
        ("fit_event_transits", LI), ("event_transits", LI),
        ("event_unavailable", S), ("coordinates_unavailable", S),
        ("ephemeris_unavailable", S), ("photometry_unavailable", S),
    ] + [
        (f"{kind}_{key}", S) for kind in PRODUCTS for key in ("status", "unavailable")
    ], UNITS["packets"]),
    **{
        kind: schema(LINK + fields + (
            [("target_source_id", I)] if kind == "field" else
            [("row_json", S)] if kind in ("nss", "all_source_astrometry") else []
        ), UNITS.get(kind))
        for kind, fields in ROW_FIELDS.items()
    },
    "prompts": schema([("template_text", S), ("template_sha256", S), ("packets", I)]),
    "problems": schema(LINK + [("member", S), ("problem", S), ("detail", S)]),
}


PARTIAL_RUN = "partial_run"


@contextmanager
def open_source(source):
    """Open a local file or stream one GCS object without storing it."""
    if not str(source).startswith("gs://"):
        with Path(source).open("rb") as stream:
            yield stream
        return
    command = ["gcloud", "--project", PROJECT, "storage", "cat", source]
    with subprocess.Popen(command, stdout=subprocess.PIPE) as process:
        try:
            yield process.stdout
        except BaseException:
            if process.poll() is None:
                process.kill()
            raise
        finally:
            process.stdout.close()
        if process.wait():
            raise OSError(f"gcloud storage cat exited {process.returncode} for {source}")


class DigestReader:
    """Count and hash the compressed bytes as gzip consumes them."""

    def __init__(self, stream):
        self.stream = stream
        self.digest = hashlib.sha256()
        self.size = 0

    def read(self, size):
        data = self.stream.read(size)
        self.digest.update(data)
        self.size += len(data)
        return data


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def object_value(value, name):
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be a JSON object")
    return value


def required(value, name, dtype):
    if type(value) is not dtype or (dtype is str and not value):
        raise ValueError(f"{name} must be a nonempty {dtype.__name__}" if dtype is str
                         else f"{name} must be {dtype.__name__}")
    return value


def typed(value, dtype, name, *, is_id=False):
    """Validate before Arrow can silently coerce numeric and boolean types."""
    if value is None:
        return None
    if pa.types.is_list(dtype):
        required(value, name, list)
        return [typed(item, dtype.value_type, name, is_id=is_id) for item in value]
    if dtype == I:
        if is_id and type(value) is str and re.fullmatch(r"-?(?:0|[1-9][0-9]{0,18})", value):
            value = int(value)
        if type(value) is int and -(2**63) <= value < 2**63:
            return value
    elif dtype == F and type(value) in (float, int) and math.isfinite(value):
        return value
    elif (dtype == S and type(value) is str) or (dtype == B and type(value) is bool):
        return value
    raise ValueError(f"{name} must be {dtype}, got {value!r}")


def identity(document):
    source_id = typed(document["source_id"], I, "source_id", is_id=True)
    if document["release"] != "Gaia DR4" or source_id is None or source_id <= 0:
        raise ValueError("invalid release or source_id")
    return source_id, required(document["event_id"], "event_id", str)


def read_manifest(source, loads):
    with open_source(source) as stream:
        doc = object_value(loads(stream.read()), "manifest")
    if (type(doc["schema_version"]) is not int or doc["schema_version"] != 1
            or doc["hash_algorithm"] != "SHA-256" or doc["primary_key"] != KEY):
        raise ValueError("unsupported Stage 2B manifest schema")
    archive = object_value(doc["archive"], "manifest archive")
    if archive["name"] != ARCHIVE or not SHA256.fullmatch(archive["sha256"]):
        raise ValueError("unexpected archive name or invalid archive digest")
    if required(archive["bytes"], "archive.bytes", int) <= 0:
        raise ValueError("invalid archive byte count")
    entries = required(doc["packets"], "manifest packets", list)
    # A run that stopped early sealed fewer packets than it was asked for. Those packets are complete.
    requested = required(doc["requested"], "manifest requested", int)
    if not entries or requested < len(entries):
        raise ValueError("manifest lists no packets or more packets than requested")
    packets = {}
    for entry in entries:
        object_value(entry, "manifest packet")
        directory = entry["directory"]
        if not DIRECTORY.fullmatch(directory) or directory in packets:
            raise ValueError(f"invalid or duplicate manifest directory: {directory!r}")
        identity(entry)
        required(entry["ready_for_referee"], "manifest ready_for_referee", bool)
        hashes = object_value(entry["files"], "manifest files")
        for member in HASHED:
            if not SHA256.fullmatch(hashes[member]):
                raise ValueError(f"invalid manifest digest for {directory}/{member}")
        packets[directory] = entry
    return archive, packets, requested


def as_json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def prompt_template(review, source_id, event_id):
    review = review.replace(event_id, "{event_id}")
    review = re.sub(rf"(?<![0-9]){source_id}(?![0-9])", "{source_id}", review)
    return re.sub(r"(?m)^[0-9a-fA-F]{64}(?=[ \t]+\S)", "{sha256}", review)


def product_rows(kind, product, link, source_id, faint_note):
    object_value(product, kind)
    rows = required(product["rows"], f"{kind}.rows", list)
    status = required(product["status"], f"{kind}.status", str)
    if rows and all(isinstance(row, dict) and row and all(k == v for k, v in row.items()) for row in rows):
        rows, status = [], "UNAVAILABLE"
        product = {**product, "unavailable": "The stored archive answer holds only a repeated column header."}
    if status not in ("RETURNED", "PARTIAL", "UNAVAILABLE"):
        raise ValueError(f"unexpected {kind} status: {status!r}")
    reason = typed(product.get("unavailable"), S, f"{kind}.unavailable")
    if reason is None and not rows:
        reason = ("Review prompt reports the faint no-AF regime." if kind == "af" and faint_note
                  else "No rows returned and no reason supplied by the product.")
    if reason is None and status != "RETURNED":
        reason = "Product gave no reason for this status."
    fields = ROW_FIELDS[kind]
    names = {name for name, _ in fields}
    json_row = kind in ("nss", "all_source_astrometry")
    converted = []
    for row in rows:
        object_value(row, f"{kind} row")
        if kind == "image" or json_row:
            # Keep the requested image projection and the entire TAP row respectively.
            if not names <= row.keys():
                raise ValueError(f"{kind} row missing columns: {sorted(names - row.keys())}")
        elif names != row.keys():
            raise ValueError(f"{kind} row columns differ: missing {sorted(names - row.keys())}, "
                             f"unexpected {sorted(row.keys() - names)}")
        result = dict(link)
        for name, dtype in fields:
            is_id = name.endswith(("_id", "_sources"))
            result[name] = typed(row[name], dtype, f"{kind}.{name}", is_id=is_id)
        if kind == "image" and "source_id" in row:
            if typed(row["source_id"], I, "image.source_id", is_id=True) != source_id:
                raise ValueError("image row has a foreign source_id")
        if kind == "field":
            result["target_source_id"] = source_id
            if result["source_id"] is None:
                raise ValueError("field row must identify a source")
        elif "source_id" in result and result["source_id"] != source_id:
            raise ValueError(f"{kind} row has an invalid or foreign source_id")
        if "transit_id" in result and result["transit_id"] is None:
            raise ValueError(f"{kind} row must identify a transit")
        if json_row:
            result["row_json"] = as_json(row)
        converted.append(result)
    return converted, status, reason


def packet_tables(run, directory, entry, archive_hash, files, loads):
    obs, af, dossier = (object_value(loads(files[name]), name) for name in HASHED[:3])
    source_id, event_id = identity(entry)
    if any(identity(doc) != (source_id, event_id) for doc in (obs, af, dossier)):
        raise ValueError("manifest, observations, raw AF and dossier identify different events")
    ready = required(dossier["ready_for_referee"], "dossier ready_for_referee", bool)
    if ready != entry["ready_for_referee"]:
        raise ValueError("manifest and dossier disagree on ready_for_referee")
    review = files["review.txt"].decode("utf-8")
    faint = any(line.startswith("FAINT REGIME (G > 16.0):") for line in review.splitlines())
    link = {"run": run, "directory": directory}
    packet = dict(link, archive_sha256=archive_hash, source_id=source_id, event_id=event_id,
                  ready_for_referee=ready, review_txt_sha256=entry["files"]["review.txt"],
                  review_has_faint_note=faint)
    coords = required(obs["coordinates_deg"], "coordinates_deg", list)
    if len(coords) != 2:
        raise ValueError("coordinates_deg must contain RA and Dec")
    packet["ra"], packet["dec"] = (typed(value, F, "coordinates_deg") for value in coords)
    packet["coordinates_unavailable"] = "Source coordinate is null." if None in coords else None
    event = object_value(obs["event"], "event")
    missing = []
    for name, dtype in (("start", F), ("peak", F), ("end", F), ("sign", S),
                        ("time_system", S), ("original_marked", I), ("published_peak_fraction", F)):
        column = f"event_{name}" if name in ("start", "peak", "end", "sign") else name
        packet[column] = typed(event[name], dtype, f"event.{name}")
        if packet[column] is None:
            missing.append(name)
    packet["asteroid_state"] = required(dossier["asteroid_state"], "asteroid_state", str)
    photometry = object_value(dossier["photometry"], "dossier photometry")
    phot_reason = typed(photometry.get("unavailable"), S, "dossier photometry unavailable")
    for key in ("fit_event_transits", "event_transits"):
        if key not in photometry and not phot_reason:
            raise ValueError(f"dossier photometry missing {key} with no reason")
        packet[key] = typed(photometry.get(key), LI, key, is_id=True)
    if None in (packet["fit_event_transits"], packet["event_transits"]) and not phot_reason:
        phot_reason = "Dossier lists a null transit list with no reason."
    packet["photometry_unavailable"] = phot_reason
    packet["event_unavailable"] = None
    if missing:
        packet["event_unavailable"] = phot_reason or f"Source event has null fields: {', '.join(missing)}."
    ephemeris = dossier.get("ephemeris")
    packet["ephemeris_json"] = as_json(object_value(ephemeris, "ephemeris")) if ephemeris is not None else None
    packet["ephemeris_unavailable"] = (
        "Dossier contains no ephemeris block." if ephemeris is None
        else typed(ephemeris.get("unavailable"), S, "ephemeris unavailable")
    )
    rows = {}
    for kind in PRODUCTS:
        rows[kind], packet[f"{kind}_status"], packet[f"{kind}_unavailable"] = product_rows(
            kind, af if kind == "af" else obs[kind], link, source_id, faint,
        )
    rows["packets"] = [packet]
    tables = {name: pa.Table.from_pylist(values, schema=SCHEMAS[name]) for name, values in rows.items()}
    return tables, prompt_template(review, source_id, event_id)


def add_problem(problems, run, problem, detail, directory=None, member=None):
    problems.append(dict(run=run, directory=directory, member=member, problem=problem, detail=str(detail)))


def process_packet(run, directory, members, entry, archive_hash, writers, prompts, problems, loads):
    files = {}
    present = set()
    invalid = False
    for name, member, tar in members:
        if name in present:
            add_problem(problems, run, "duplicate_member", "Duplicate archive member.", directory, name)
            invalid = True
            continue
        present.add(name)
        if name in HASHED:
            with tar.extractfile(member) as stream:
                files[name] = stream.read()
    for name in sorted(MEMBERS - present):
        add_problem(problems, run, "missing_member", "Archive member missing.", directory, name)
        invalid = True
    for name, data in files.items():
        expected, actual = entry["files"][name], sha256(data)
        if expected != actual:
            add_problem(problems, run, "member_sha256", f"Expected {expected}, got {actual}.", directory, name)
            invalid = True
    if invalid:
        return
    try:
        tables, template = packet_tables(run, directory, entry, archive_hash, files, loads)
    except (ValueError, KeyError, TypeError, OverflowError, pa.ArrowInvalid) as exc:
        add_problem(problems, run, "packet_schema", f"{type(exc).__name__}: {exc}", directory)
        return
    for name, table in tables.items():
        if table.num_rows:
            writers[name].write_table(table)
    prompts[template] += 1


def packet_members(tar):
    for member in tar:
        if member.isdir() and (member.name == "targets" or DIRECTORY.fullmatch(member.name)):
            continue
        directory, _, name = member.name.rpartition("/")
        if not member.isfile() or not DIRECTORY.fullmatch(directory) or name not in MEMBERS:
            raise ValueError(f"unexpected archive member: {member.name!r}")
        yield directory, (name, member, tar)


def read_archive(source, run, metadata, entries, writers, prompts, problems, loads):
    seen = set()
    valid = True
    with open_source(source) as stream:
        reader = DigestReader(stream)
        try:
            with gzip.GzipFile(fileobj=reader, mode="rb") as uncompressed:
                with tarfile.open(fileobj=uncompressed, mode="r|", bufsize=CHUNK) as tar:
                    for directory, group in groupby(packet_members(tar), key=lambda item: item[0]):
                        if directory in seen:
                            raise ValueError(f"non-contiguous packet directory: {directory}")
                        seen.add(directory)
                        if directory not in entries:
                            add_problem(problems, run, "unexpected_packet", "Not in manifest.", directory)
                            continue
                        process_packet(run, directory, (item[1] for item in group), entries[directory],
                                       metadata["sha256"], writers, prompts, problems, loads)
                while uncompressed.read(CHUNK):
                    pass
        except (EOFError, ValueError, tarfile.TarError, gzip.BadGzipFile, zlib.error) as exc:
            add_problem(problems, run, "archive_error", f"{type(exc).__name__}: {exc}")
            valid = False
            while reader.read(CHUNK):
                pass
    if valid:
        for directory in sorted(entries.keys() - seen):
            add_problem(problems, run, "missing_packet", "Manifest packet missing from archive.", directory)
    if reader.size != metadata["bytes"]:
        add_problem(problems, run, "archive_bytes", f"Expected {metadata['bytes']}, got {reader.size}.")
        valid = False
    actual = reader.digest.hexdigest()
    if actual != metadata["sha256"]:
        add_problem(problems, run, "archive_sha256", f"Expected {metadata['sha256']}, got {actual}.")
        valid = False
    return valid


def prompt_rows(prompts):
    return [{"template_text": text, "template_sha256": sha256(text.encode("utf-8")), "packets": count}
            for text, count in sorted(prompts.items())]


def write_rows(out, name, rows):
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMAS[name]), out / f"{name}.parquet",
                   compression="zstd")


def json_loader():
    import orjson

    return orjson.loads


def extract_archive(archive, manifest, out, *, run, loads=None):
    """Write one shard per table. Return whether the archive passed archive-level checks."""
    from . import fetch_routed

    if loads is None:
        loads = json_loader()
    out = Path(out)
    problems = []
    prompts = Counter()
    valid = False
    metadata = None
    names = ("packets", *PRODUCTS)
    with fetch_routed.private_workspace(out, prefix="packet-archive-") as staging:
        out.mkdir(parents=True, exist_ok=True)
        if archive is None:
            add_problem(problems, run, "missing_archive", f"{ARCHIVE} not listed.")
        if manifest is None:
            add_problem(problems, run, "missing_manifest", f"{MANIFEST} not listed.")
        else:
            try:
                metadata, entries, requested = read_manifest(manifest, loads)
                if requested != len(entries):
                    add_problem(problems, run, PARTIAL_RUN, f"{requested} packets requested, {len(entries)} sealed.")
            except (OSError, ValueError, KeyError, TypeError) as exc:
                add_problem(problems, run, "manifest_error", f"{type(exc).__name__}: {exc}")
        staging = Path(staging)
        if archive is not None and metadata is not None:
            with ExitStack() as stack:
                writers = {
                    name: stack.enter_context(pq.ParquetWriter(staging / f"{name}.parquet", SCHEMAS[name],
                                                              compression="zstd"))
                    for name in names
                }
                try:
                    valid = read_archive(archive, run, metadata, entries, writers, prompts, problems, loads)
                except OSError as exc:
                    add_problem(problems, run, "archive_error", f"{type(exc).__name__}: {exc}")
        for name in names:
            if valid:
                destination = out / f"{name}.parquet"
                # atomic-publication: destination
                with TemporaryDirectory(dir=destination.parent, prefix=".packet-publish-") as folder:
                    completed = Path(folder) / destination.name
                    copyfile(staging / destination.name, completed)
                    completed.replace(destination)
            else:
                write_rows(out, name, [])
    write_rows(out, "prompts", prompt_rows(prompts) if valid else [])
    write_rows(out, "problems", problems)
    return valid


def count_notes(out):
    """Rows that describe a run but are not errors."""
    return pq.read_table(out / "problems.parquet", filters=[("problem", "=", PARTIAL_RUN)]).num_rows


def discover(src):
    """List run directories found by either the archive or its sibling manifest."""
    runs = {}
    if src.startswith("gs://"):
        src = src.rstrip("/")
        command = ["gcloud", "--project", PROJECT, "storage", "ls", "--recursive", f"{src}/"]
        listed = subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True, encoding="utf-8")
        for url in listed.stdout.splitlines():
            if not url.startswith(src + "/"):
                continue
            parts = url[len(src) + 1:].split("/")
            if len(parts) == 2 and parts[0] and parts[1] in (ARCHIVE, MANIFEST):
                runs.setdefault(parts[0], {})[parts[1]] = url
    else:
        for folder in Path(src).iterdir():
            if folder.is_dir():
                paths = {name: folder / name for name in (ARCHIVE, MANIFEST) if (folder / name).is_file()}
                if paths:
                    runs[folder.name] = paths
    return runs


def merge_shards(out, shards, problems):
    counts = {}
    sources = set()
    prompts = Counter()
    for name, arrow_schema in SCHEMAS.items():
        if name == "prompts":
            continue
        counts[name] = 0
        with pq.ParquetWriter(out / f"{name}.parquet", arrow_schema, compression="zstd") as writer:
            if name == "problems" and problems:
                writer.write_table(pa.Table.from_pylist(problems, schema=arrow_schema))
                counts[name] += len(problems)
            for shard in shards:
                with pq.ParquetFile(shard / f"{name}.parquet") as parquet:
                    for batch in parquet.iter_batches():
                        writer.write_batch(batch)
                        counts[name] += batch.num_rows
                        if name == "packets":
                            sources.update(batch.column("source_id").to_pylist())
    for shard in shards:
        for row in pq.read_table(shard / "prompts.parquet").to_pylist():
            prompts[row["template_text"]] += row["packets"]
    write_rows(out, "prompts", prompt_rows(prompts))
    counts["prompts"] = len(prompts)
    return counts, len(sources)


def extract_all(src, out, workers=8, expected_archives=None, *, loads=None):
    """Extract discovered runs in worker processes and merge their shards."""
    from . import fetch_routed

    if loads is None:
        # Fail early if the dependency is missing, but resolve the loader in each worker.
        json_loader()
    if workers < 1 or (expected_archives is not None and expected_archives < 1):
        raise ValueError("workers and expected archive count must be positive")
    src, out = str(src), Path(out)
    if expected_archives is None and src.rstrip("/") == CAMPAIGN:
        expected_archives = 161
    outputs = [out / "summary.json", *(out / f"{name}.parquet" for name in SCHEMAS)]
    if any(path.exists() for path in outputs):
        raise FileExistsError(f"output already contains extraction files: {out}")
    problems = []
    protected = (out,) if src.startswith("gs://") else (out, src)
    with fetch_routed.private_workspace(*protected, prefix="packet-shards-") as staging:
        out.mkdir(parents=True, exist_ok=True)
        try:
            runs = discover(src)
        except (OSError, subprocess.CalledProcessError) as exc:
            add_problem(problems, None, "source_listing", f"{type(exc).__name__}: {exc}")
            runs = {}
        if not runs:
            add_problem(problems, None, "no_runs", "No archive or manifest found at source.")
        if expected_archives is not None and len(runs) != expected_archives:
            add_problem(problems, None, "run_count", f"Expected {expected_archives} runs, found {len(runs)}.")
        jobs = sorted(runs.items())
        shards = [Path(staging) / str(index) for index in range(len(jobs))]
        valid = 0
        if jobs:
            with ProcessPoolExecutor(max_workers=min(workers, len(jobs))) as pool:
                futures = [
                    pool.submit(extract_archive, paths.get(ARCHIVE), paths.get(MANIFEST), shard,
                                run=run, loads=loads)
                    for (run, paths), shard in zip(jobs, shards, strict=True)
                ]
                valid = sum(future.result() for future in futures)
        counts, sources = merge_shards(out, shards, problems)
    notes = count_notes(out)
    summary = {
        "archives": valid, "runs_discovered": len(runs), "archives_expected": expected_archives,
        "packets": counts["packets"], "sources": sources, "rows": counts, "problems": counts["problems"] - notes, "partial_runs": notes,
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return summary


def main(argv=None, *, loads=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--src", required=True, help="GCS prefix or local directory containing run folders")
    parser.add_argument("--out", required=True, type=Path, help="local output directory")
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--expected-archives", type=int, help="expected run count (161 for the campaign prefix)")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    if min(args.workers, args.expected_archives if args.expected_archives is not None else 1) < 1:
        parser.error("workers and expected archive count must be positive")
    summary = extract_all(args.src, args.out, args.workers, args.expected_archives, loads=loads)
    print(json.dumps(summary, sort_keys=True))
    return int(summary["problems"] != 0)
