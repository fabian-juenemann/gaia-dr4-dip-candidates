"""Local file format and integrity checks for a sealed novelty snapshot."""

from dataclasses import replace
from datetime import date, datetime, time, timezone
import hashlib
import json
import re

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import config as cfg, egress, literature_mappings as lm, shortlist_scope
from .fetch_esa_full import ObjectPin


VSX_CHECKSUM_LIMIT = 4096
ATLAS_IDENTITY_LIMIT = 16 * 1024
# technical: 64 KiB cap bounds JSON memory read for summary-only export.json; exceeding it stops with ValueError and never alters any science value.
EXPORT_RECEIPT_LIMIT = 64 * 1024
NOT_SENT_ASSET = "not-sent.parquet"
EXPORT_RECEIPT = "export.json"

VSX_VERSION = "2026-10-18"
VSX_URL = "https://vizier.cfa.harvard.edu/ftp/cats/B/vsx/vsx.dat"
VSX_BYTES, VSX_ROWS = 2_164_079_400, 10_305_140
# Download-time SHA256SUMS and matching server Content-Length.
# See research/audit/vsx_digest_check_20261206.md. The first attempt is truncated.
VSX_SHA256 = "0f768f3036555cf6545aa75867c04eb60c03aec31bfb615cbdf0f16aa0983aa8"
# Generation and server checksum from the 2026-12-07 section of the digest audit.
VSX_MIRROR_PIN = ObjectPin(
    uri="gs://your-gcs-bucket/v1_release/snapshots/vsx/B_vsx_2026-10-18_attempt2/vsx.dat",
    generation="1796487705510621",
    size=VSX_BYTES,
    encoding="identity",
    crc32c="dIbDnQ==",
    sha256=VSX_SHA256,
)
SIMBAD_URLS = {
    "CDS_TAP": "https://simbad.cds.unistra.fr/simbad/sim-tap/sync",
}
SIMBAD_NOT_QUERIED = "SIMBAD queried only for the short list after the rebuild"
_UPLOAD_POINT = "POINT('ICRS', c.ra, c.dec)"
_SIMBAD_POINT = "POINT('ICRS', b.ra, b.dec)"
_RADIUS = cfg.NOVELTY_RADIUS_ARCSEC / 3600
_CONE = f"CIRCLE('ICRS', c.ra, c.dec, {_RADIUS:.17g})"
SIMBAD_ADQL = (
    "SELECT c.row_key, b.main_id AS match_id, b.otype AS match_type, "
    f"a.otypes AS other_types, DISTANCE({_UPLOAD_POINT}, {_SIMBAD_POINT}) AS sep_deg\n"
    f"FROM TAP_UPLOAD.candidates AS c JOIN basic AS b ON 1=CONTAINS({_SIMBAD_POINT}, {_CONE})\n"
    "LEFT OUTER JOIN alltypes AS a ON a.oidref=b.oid"
)
MANIFEST = "snapshot_manifest.json"
S, I, F = pa.string(), pa.int64(), pa.float64()
VSX_SCHEMA = pa.schema([
    ("oid", I), ("name", S), ("type", S), ("variability_flag", pa.int8()),
    pa.field("ra", F, metadata={"unit": "deg"}), pa.field("dec", F, metadata={"unit": "deg"}),
    pa.field("period_days", F, metadata={"unit": "d"}), ("period_limit", S), ("period_uncertainty", S),
], metadata={"frame": "ICRS", "catalogue_coordinate_label": "J2000", "version": VSX_VERSION})
SIMBAD_SCHEMA = pa.schema([
    ("source_id", I), ("ra", F), ("dec", F), ("endpoint", S), ("query", S), ("answered_utc", S),
    ("status", S), ("missing_reason", S),
    ("answers", pa.list_(pa.struct([("match_id", S), ("match_type", S), ("other_types", S), ("sep_deg", F)]))),
])
REQUEST_SCHEMA = pa.schema([
    ("source_ids", pa.list_(I)), ("endpoint", S), ("url", S), ("query", S), ("utc", S),
    ("answered_utc", S), ("status", S), ("reason", S), ("http_status", I), ("upload_sha256", S),
    ("bytes", I), ("sha256", S), ("response", pa.binary()),
])
ASSETS = {
    "vsx.parquet": VSX_SCHEMA,
    "simbad.parquet": SIMBAD_SCHEMA,
    "simbad_requests.parquet": REQUEST_SCHEMA,
    NOT_SENT_ASSET: shortlist_scope.not_sent_schema(),
    EXPORT_RECEIPT: None,
}
# Rule 28 (FP13 external snapshot path): no external source found (searched 2026-12-10 across
# docs/EGRESS.md, docs/PIPELINE.md, docs/PREREGISTRATION.md; internal manifest schema).
# Derived from real 5-asset format_version=2 snapshot_manifest.json measurement (2,179 bytes
# with pinned VSX/SIMBAD URLs, ADQL, SHA-256s, and 5 ASSETS entries): (len(ASSETS) + 1) * 1024
# = 6,144 bytes gives a 2.82x margin. Chosen after seeing DR4 data.
# technical: bounds snapshot_manifest.json read memory; exceeding it raises ValueError and never alters a science value.
MANIFEST_LIMIT = (len(ASSETS) + 1) * 1024
HASH = re.compile(r"[0-9a-f]{64}")


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def recorded_utc(value, *, not_before, not_after, seconds_z=False):
    """Parse only canonical UTC strings and require inclusive, explicit bounds."""
    suffix = "Z" if seconds_z else r"(?:\.[0-9]{6})?(?:Z|\+00:00)"
    if not isinstance(value, str) or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}" + suffix, value):
        raise ValueError("Invalid recorded UTC timestamp format")
    parsed = datetime.fromisoformat(value)
    if type(not_before) is date:
        not_before = datetime.combine(not_before, time.min, timezone.utc)
    if not not_before <= parsed <= not_after:
        raise ValueError("Recorded UTC timestamp is outside its permitted bounds")
    return parsed


def utc(value):
    """Check a recorded novelty timestamp within the frozen catalogue era."""
    return recorded_utc(value, not_before=date.fromisoformat(VSX_VERSION), not_after=datetime.now(timezone.utc))


def vsx_mirror_paths(root):
    # The first attempt is truncated. Never infer a generation from a prefix.
    prefix = f"{root}/vsx/B_vsx_{VSX_VERSION}_attempt2"
    return f"{prefix}/vsx.dat", f"{prefix}/SHA256SUMS"


def vsx_mirror_pin(root):
    raw, _ = vsx_mirror_paths(root)
    pin = VSX_MIRROR_PIN
    digest = require_vsx_pin()
    if (not isinstance(pin, ObjectPin) or pin.uri != raw or pin.size != VSX_BYTES or pin.sha256 != digest):
        raise ValueError("No audited VSX mirror generation and GCS checksum pin for this release root")
    return pin


def asset_metadata(path):
    meta = dict(bytes=path.stat().st_size, sha256=digest(path))
    if path.name != EXPORT_RECEIPT:
        meta["rows"] = pq.read_metadata(path).num_rows
    return meta


def seal(folder, vsx_source, simbad_source=None):
    from tools.backup_manifest import check_output_members

    assets = ASSETS if simbad_source is not None else ("vsx.parquet",)
    check_output_members(folder, assets)
    manifest = dict(format_version=2, vsx=vsx_source, simbad=simbad_source,
                    files={name: asset_metadata(folder / name) for name in assets})
    path = folder / MANIFEST
    with path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(manifest, stream, indent=2, sort_keys=True)
        stream.write("\n")
    return manifest


def check_record(record, *, file, require_rows=True):
    if (not isinstance(record, dict) or type(record.get("bytes")) is not int or record["bytes"] <= 0
            or not isinstance(record.get("sha256"), str) or not HASH.fullmatch(record["sha256"])):
        raise ValueError(f"Invalid manifest metadata for {file}")
    if require_rows:
        if type(record.get("rows")) is not int or record["rows"] < 0:
            raise ValueError(f"Invalid manifest metadata for {file}")
    elif "rows" in record:
        raise ValueError(f"Unexpected row count in manifest metadata for {file}")


def snapshot_asset_pin(uri, record, observed):
    """Bind the unmodified snapshot manifest fields to a validated GCS identity."""
    from .fetch_esa_full import verify_object

    check_record(record, file=uri, require_rows=not uri.endswith("/" + EXPORT_RECEIPT))
    return verify_object(replace(observed, uri=uri, size=record["bytes"], sha256=record["sha256"]), observed)


def require_vsx_pin():
    if not isinstance(VSX_SHA256, str) or not HASH.fullmatch(VSX_SHA256):
        raise ValueError("No verified in-code VSX_SHA256 pin for the frozen catalogue")
    return VSX_SHA256


def parse_manifest(raw, *, day=None):
    """Validate manifest bytes, including the SIMBAD query day for a dated snapshot."""
    def unique_fields(items):
        value = dict(items)
        if len(items) != len(value):
            raise ValueError("Duplicate JSON key in novelty snapshot manifest")
        return value

    manifest = json.loads(raw, object_pairs_hook=unique_fields)
    if (not isinstance(manifest, dict) or type(manifest.get("format_version")) is not int
            or manifest["format_version"] != 2 or "simbad" not in manifest):
        raise ValueError("Unsupported novelty snapshot format")
    files = manifest.get("files")
    simbad = manifest["simbad"]
    expected_assets = set(ASSETS) if simbad is not None else {"vsx.parquet"}
    if not isinstance(files, dict) or set(files) != expected_assets:
        raise ValueError("Incomplete or unexpected novelty snapshot file set")
    for name in files:
        check_record(files[name], file=name, require_rows=(name != EXPORT_RECEIPT))
    vsx = manifest.get("vsx")
    check_record(vsx, file="vsx.dat")
    if (vsx.get("source_url") != VSX_URL or vsx.get("catalogue_version") != VSX_VERSION
            or vsx["bytes"] != VSX_BYTES or vsx["rows"] != VSX_ROWS or vsx["rows"] != files["vsx.parquet"]["rows"]
            or vsx["sha256"] != require_vsx_pin()):
        raise ValueError("VSX raw source does not match the pinned catalogue")
    retrieved_until = datetime.now(timezone.utc)
    earliest = date.fromisoformat(VSX_VERSION)
    recorded_utc(vsx.get("retrieved_utc"), not_before=earliest, not_after=retrieved_until)
    if simbad is not None:
        if (not isinstance(simbad, dict) or simbad.get("source_urls") != SIMBAD_URLS
                or simbad.get("adql") != SIMBAD_ADQL
                or type(simbad.get("rows")) is not int or simbad["rows"] != files["simbad.parquet"]["rows"]
                or simbad["rows"] <= 0
                or files["simbad_requests.parquet"]["rows"] != 1
                or not isinstance(simbad.get("short_list_sha256"), str)
                or not HASH.fullmatch(simbad["short_list_sha256"])):
            raise ValueError("Invalid SIMBAD snapshot metadata")
        started = recorded_utc(simbad.get("started_utc"), not_before=earliest, not_after=retrieved_until)
        recorded_utc(simbad.get("retrieved_utc"), not_before=started, not_after=retrieved_until)
        if (not isinstance(simbad.get("reviewed_code_sha"), str)
                or not egress.CODE_SHA.fullmatch(simbad["reviewed_code_sha"])
                or not isinstance(simbad.get("lock_generation"), str)
                or not re.fullmatch(r"[1-9][0-9]*", simbad["lock_generation"])
                or not isinstance(simbad.get("approval_reference"), str)
                or not egress.RESEARCH_PATH.fullmatch(simbad["approval_reference"])
                or not isinstance(simbad.get("approval_sha256"), str)
                or not HASH.fullmatch(simbad["approval_sha256"])
                or started.date().isoformat() != simbad.get("snapshot_date")):
            raise ValueError("Invalid SIMBAD approval or lock provenance")
    if day is not None and (simbad is None or simbad["snapshot_date"] != day):
        raise ValueError("Dated short-list snapshot does not match the manifest query date")
    return manifest


def read_manifest(folder, *, day=None):
    """Check the manifest before using any filenames or copying any payloads."""
    path = folder / MANIFEST
    if folder.is_symlink() or path.is_symlink() or not path.is_file():
        raise ValueError(f"Missing or non-regular novelty snapshot manifest: {path}")
    with path.open("rb") as stream:
        raw = stream.read(MANIFEST_LIMIT + 1)
    if len(raw) > MANIFEST_LIMIT:
        raise ValueError("Oversize novelty snapshot manifest")
    manifest = parse_manifest(raw, day=day)
    return manifest, hashlib.sha256(raw).hexdigest()


def validate(folder):
    manifest, manifest_sha = read_manifest(folder)
    ordered = [name for name in manifest["files"] if name != EXPORT_RECEIPT]
    if EXPORT_RECEIPT in manifest["files"]:
        ordered.append(EXPORT_RECEIPT)
    simbad_sids, not_sent_sids, ns_rows = set(), set(), []
    for name in ordered:
        schema = ASSETS[name]
        path, expected = folder / name, manifest["files"][name]
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"Incomplete novelty snapshot: {name} is missing or not a regular file")
        # Report corruption as a hash failure even if it also changed the file size.
        if digest(path) != expected["sha256"]:
            raise ValueError(f"Novelty snapshot SHA-256 mismatch: {name}")
        if path.stat().st_size != expected["bytes"]:
            raise ValueError(f"Novelty snapshot byte count mismatch: {name}")
        if name == EXPORT_RECEIPT:
            if expected["bytes"] > EXPORT_RECEIPT_LIMIT:
                raise ValueError("Oversize novelty snapshot export receipt")
            raw_receipt = path.read_bytes()
            receipt_obj = json.loads(raw_receipt, object_pairs_hook=egress.unique_fields)
            validated = shortlist_scope.validate_att_export_receipt(
                receipt_obj,
                expected_short_list_sha256=manifest["simbad"]["short_list_sha256"],
                expected_short_list_rows=manifest["simbad"]["rows"],
            )
            ns_meta = manifest["files"][NOT_SENT_ASSET]
            if validated["not_sent_sha256"] != ns_meta["sha256"] or validated["not_sent_rows"] != ns_meta["rows"]:
                raise ValueError("Novelty snapshot export.json disagrees with sealed not-sent.parquet")
            if shortlist_scope.count_not_sent_by_reason(ns_rows) != validated["not_sent_by_reason"]:
                raise ValueError("Novelty snapshot export.json not_sent_by_reason disagrees with not-sent.parquet")
            if (validated["not_sent_by_origin"] is not None
                    and shortlist_scope.count_by_origin(ns_rows) != validated["not_sent_by_origin"]):
                raise ValueError("Novelty snapshot export.json not_sent_by_origin disagrees with not-sent.parquet")
            continue
        parquet = pq.ParquetFile(path)
        # Parquet standardises the nested list child name, so verify top-level metadata separately.
        if parquet.schema_arrow != schema or parquet.schema_arrow.metadata != schema.metadata:
            raise ValueError(f"Novelty snapshot schema mismatch: {name}")
        for expected_field, actual_field in zip(schema, parquet.schema_arrow, strict=True):
            if expected_field.metadata != actual_field.metadata:
                raise ValueError(f"Novelty snapshot field metadata mismatch: {name}.{actual_field.name}")
        if parquet.metadata.num_rows != expected["rows"]:
            raise ValueError(f"Novelty snapshot row count mismatch: {name}")
        if name == "vsx.parquet":
            table = parquet.read(columns=["oid", "variability_flag"])
            oids, flags = table["oid"], table["variability_flag"]
            if oids.null_count:
                lm.require_positive_int64(None, "VSX oid")
            if len(oids):
                sorted_oids = np.sort(oids.combine_chunks().to_numpy(zero_copy_only=False))
                if sorted_oids[0] <= 0:
                    lm.require_positive_int64(int(sorted_oids[0]), "VSX oid")
                if len(sorted_oids) > 1:
                    dups = np.flatnonzero(sorted_oids[1:] == sorted_oids[:-1])
                    if len(dups):
                        raise ValueError(f"Duplicate VSX oid: {int(sorted_oids[dups[0]])}")
            if flags.null_count:
                lm.validate_vsx_flag(None)
            for flag in pc.unique(flags).to_pylist():
                lm.validate_vsx_flag(flag)
        elif name == "simbad.parquet":
            seen_sids = set()
            for batch in parquet.iter_batches(columns=["source_id", "answers"]):
                for sid, answers in zip(batch["source_id"].to_pylist(), batch["answers"].to_pylist(), strict=True):
                    sid = lm.require_positive_int64(sid, "SIMBAD source_id")
                    if sid in seen_sids:
                        raise ValueError(f"Duplicate SIMBAD source_id: {sid}")
                    seen_sids.add(sid)
                    if answers is None:
                        continue
                    for answer in answers:
                        mid = answer.get("match_id") if isinstance(answer, dict) else None
                        if not isinstance(mid, str) or not mid.strip():
                            raise ValueError(f"Blank or invalid SIMBAD match_id for source_id {sid}")
                    lm.check_conflicting_repeats(
                        answers,
                        key_fn=lambda a: a["match_id"],
                        attr_fn=lambda a: (a["match_type"], a["other_types"], a["sep_deg"]),
                        label=f"SIMBAD source_id {sid}",
                    )
            simbad_sids = seen_sids
        elif name == NOT_SENT_ASSET:
            ns_rows = shortlist_scope.parse_verified_not_sent_bytes(
                path.read_bytes(), expected_sha256=expected["sha256"], expected_rows=expected["rows"], label=name,
            )
            not_sent_sids = {row["source_id"] for row in ns_rows}
    if simbad_sids & not_sent_sids:
        raise ValueError("SIMBAD snapshot contains non-Tier-A source_id under ATT=(a)")
    return manifest, manifest_sha
