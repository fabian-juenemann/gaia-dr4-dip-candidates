"""Freeze the H6 short list, positions-only ATLAS/SIMBAD payloads, and scoped pin records."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.shortlist_pin import main

    raise SystemExit(main())

import argparse
from datetime import date
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import config, egress, snapshot_novelty, votable_inline
from cat1.archival import match, schema as s
from cloud import atlas_job, atlas_tables


SHORT_LIST_SCHEMA = pa.schema([("source_id", s.I), ("ra", s.F), ("dec", s.F)])
POSITIONS_ONLY_SCHEMA = pa.schema([("ra", s.F), ("dec", s.F)])
SHORTLIST_OBJECT_RE = re.compile(
    re.escape(egress.ATLAS_ROSTER_PREFIX) + r"[A-Za-z0-9][A-Za-z0-9_-]{0,99}\.parquet"
)
GENERATION_RE = re.compile(r"[1-9][0-9]{0,19}")
ATLAS_RUN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}")
# technical: mirrors cat1/egress.py:276 scoped_approval byte limit; rejects oversized files with an error, writes no data.
MAX_SHORTLIST_BYTES = 16_000_000
PIN_FILENAME = "pin.json"
POSITIONS_FILENAME = "positions-only.parquet"
SIMBAD_UPLOAD_FILENAME = "simbad-upload.xml"
SIMBAD_RECEIPT_FILENAME = "simbad-receipt.json"
SCOPED_PIN_NAMES = {
    "atlas_shortlist": "ATLAS_APPROVAL",
    "simbad_shortlist": "SIMBAD_APPROVAL",
}


def _check_regular_no_symlinks(path, label):
    target = Path(path)
    if any(part.is_symlink() for part in (target, *target.parents)) or not target.is_file():
        raise ValueError(f"Missing or symlinked {label}: {target}")
    return target


def _check_create_only_target(path, label):
    target = Path(path)
    if any(part.is_symlink() for part in target.parents):
        raise ValueError(f"Refusing symlink in parent directory for {label}: {target}")
    if target.exists() or target.is_symlink():
        raise ValueError(f"Refusing to overwrite existing {label} (create-only): {target}")
    return target


def validate_shortlist_object(object_key):
    """Require a private GCS key under v1_release/archival/atlas/shortlists/<name>.parquet."""
    if not isinstance(object_key, str) or not SHORTLIST_OBJECT_RE.fullmatch(object_key):
        raise ValueError(
            f"Invalid shortlist object key (expected {egress.ATLAS_ROSTER_PREFIX}<name>.parquet): {object_key!r}"
        )
    return object_key


def validate_generation(generation):
    """Require a positive decimal GCS object generation string."""
    if not isinstance(generation, str) or not GENERATION_RE.fullmatch(generation):
        raise ValueError(f"Invalid GCS generation string: {generation!r}")
    return generation


def validate_iso_date(value):
    """Require a valid ISO calendar date YYYY-MM-DD."""
    if (not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value)
            or date.fromisoformat(value).isoformat() != value):
        raise ValueError(f"Invalid ISO date YYYY-MM-DD: {value!r}")
    return value


def validate_short_list_parquet(path, expected_sha256=None):
    """Validate short-list.parquet against both ATLAS and SIMBAD consumers with strict int64 IDs."""
    target = _check_regular_no_symlinks(path, "short-list.parquet")
    raw = target.read_bytes()
    if not 0 < len(raw) <= MAX_SHORTLIST_BYTES:
        raise ValueError(f"short-list.parquet byte length out of bounds: {len(raw)}")
    digest = hashlib.sha256(raw).hexdigest()
    if expected_sha256 is not None:
        if not isinstance(expected_sha256, str) or not egress.HEX_SHA256.fullmatch(expected_sha256):
            raise ValueError(f"Invalid expected short-list SHA-256: {expected_sha256!r}")
        if digest != expected_sha256:
            raise ValueError("short-list.parquet SHA-256 mismatch")
    with pq.ParquetFile(BytesIO(raw)) as parquet:
        schema = parquet.schema_arrow
        if (schema.names != list(SHORT_LIST_SCHEMA.names)
                or any(schema.field(field.name).type != field.type for field in SHORT_LIST_SCHEMA)):
            raise ValueError("short-list.parquet must have exact columns int64 source_id, float64 ra, float64 dec")
        if parquet.metadata.num_rows < 1:
            raise ValueError("short-list.parquet must not be empty")
    stars = atlas_job.shortlist(target, digest)
    simbad_rows = snapshot_novelty.read_short_list(target, digest)
    if len(stars) != len(simbad_rows):
        raise ValueError("ATLAS and SIMBAD short-list row counts disagree")
    ids = [row["source_id"] for row in simbad_rows]
    if ids != sorted(ids):
        raise ValueError("short-list.parquet source_id rows must be strictly ascending")
    for star, row in zip(stars, simbad_rows, strict=True):
        if (star.source_id, star.ra, star.dec) != (row["source_id"], row["ra"], row["dec"]):
            raise ValueError("ATLAS and SIMBAD short-list rows disagree")
    return simbad_rows, digest, len(raw)


def build_positions_only_table(rows):
    """Construct the RA/Dec-only Arrow table permitted for external ATLAS/SIMBAD payloads."""
    if not rows:
        raise ValueError("Cannot build positions-only payload from an empty short list")
    ids = {row["source_id"] for row in rows}
    positions = []
    for row in rows:
        ra, dec = float(row["ra"]), float(row["dec"])
        if not s.position(ra, dec):
            raise ValueError("Invalid coordinate in short list")
        if ra in ids or dec in ids:
            raise ValueError("Short-list coordinate equals a local source ID")
        positions.append({"ra": ra, "dec": dec})
    table = pa.Table.from_pylist(positions, schema=POSITIONS_ONLY_SCHEMA)
    if table.column_names != ["ra", "dec"] or table.schema.metadata:
        raise ValueError("Positions-only table must contain strictly ra and dec with no metadata")
    return table


def validate_positions_only_parquet(path, *, expected_sha256=None, expected_positions=None):
    """Fail closed unless Parquet holds strictly float64 ra and dec, zero other columns, zero metadata."""
    target = _check_regular_no_symlinks(path, "positions-only.parquet")
    raw = target.read_bytes()
    if not 0 < len(raw) <= MAX_SHORTLIST_BYTES:
        raise ValueError(f"positions-only.parquet byte length out of bounds: {len(raw)}")
    digest = hashlib.sha256(raw).hexdigest()
    if expected_sha256 is not None:
        if not isinstance(expected_sha256, str) or not egress.HEX_SHA256.fullmatch(expected_sha256):
            raise ValueError(f"Invalid expected positions-only SHA-256: {expected_sha256!r}")
        if digest != expected_sha256:
            raise ValueError("positions-only.parquet SHA-256 mismatch")
    with pq.ParquetFile(BytesIO(raw)) as parquet:
        schema = parquet.schema_arrow
        if schema.names != ["ra", "dec"] or len(schema) != 2:
            raise ValueError(f"Positions-only payload must contain only ['ra', 'dec'], got {schema.names!r}")
        if schema.field("ra").type != s.F or schema.field("dec").type != s.F:
            raise ValueError("Positions-only payload ra and dec must be float64")
        if schema.metadata:
            raise ValueError("Positions-only payload must not carry schema metadata")
        if parquet.metadata.num_rows < 1:
            raise ValueError("Positions-only payload must not be empty")
        rows = parquet.read().to_pylist()
    for row in rows:
        if set(row) != {"ra", "dec"} or not s.position(row["ra"], row["dec"]):
            raise ValueError("Invalid or non-finite coordinate in positions-only payload")
    if expected_positions is not None:
        actual = [(row["ra"], row["dec"]) for row in rows]
        if actual != list(expected_positions):
            raise ValueError("Positions-only payload coordinates disagree with short-list.parquet")
    return rows, digest, len(raw)


def _canonical_json_bytes(document):
    return (json.dumps(document, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")


def prepare_shortlist_pin(
    data,
    out,
    *,
    asset_prefix,
    retrieved_utc,
    object_key,
    novelty=None,
    generation=None,
    fc4_external_roster_go=None,
):
    """Freeze the H6 short list and positions-only payloads create-only without external sends."""
    data = Path(data)
    out = _check_create_only_target(out, "short-list pin bundle")
    if out.resolve().is_relative_to(Path(os.environ.get("WORK_OUT") or "/work/out").resolve()):
        raise ValueError("Short-list pin bundle must stay outside the launcher's automatic upload directory")
    if not out.parent.is_dir():
        raise ValueError(f"Parent directory for short-list pin bundle does not exist: {out.parent}")
    validate_shortlist_object(object_key)
    if generation is not None:
        validate_generation(generation)
    classes_path = _check_regular_no_symlinks(data / "tables" / "classes.parquet", "tables/classes.parquet")
    tables_classes_sha256 = hashlib.sha256(classes_path.read_bytes()).hexdigest()
    novelty_dir = data / "novelty_dr4" if novelty is None else Path(novelty)

    # atomic-publication: out
    with TemporaryDirectory(prefix=".shortlist-pin-", dir=out.parent) as temp:
        stage = Path(temp) / "bundle"
        receipt = atlas_tables.export(
            data,
            novelty_dir,
            stage,
            asset_prefix,
            retrieved_utc,
            fc4_external_roster_go=fc4_external_roster_go,
        )
        short_list_path = stage / "short-list.parquet"
        short_list_rows, short_list_sha256, short_list_bytes = validate_short_list_parquet(
            short_list_path,
            expected_sha256=receipt["sha256"]["short-list.parquet"],
        )
        positions_path = stage / POSITIONS_FILENAME
        pq.write_table(build_positions_only_table(short_list_rows), positions_path)
        pos_rows, pos_sha256, pos_bytes = validate_positions_only_parquet(
            positions_path,
            expected_positions=[(row["ra"], row["dec"]) for row in short_list_rows],
        )
        simbad_upload, simbad_receipt = snapshot_novelty.build_simbad_input(
            short_list_path,
            short_list_sha256,
            stage / "export.json",
        )
        votable_inline.require_positions_only(simbad_upload)
        with (stage / SIMBAD_UPLOAD_FILENAME).open("xb") as stream:
            stream.write(simbad_upload)
        with (stage / SIMBAD_RECEIPT_FILENAME).open("xb") as stream:
            stream.write(_canonical_json_bytes(simbad_receipt))
        pin_record = {
            "bytes": short_list_bytes,
            "context_sha256": receipt["sha256"]["context.json"],
            "decisions": dict(receipt["decisions"]),
            "fc4_external_roster_go": receipt["fc4_external_roster_go"],
            "fc4_external_roster_go_record": receipt["fc4_external_roster_go_record"],
            "generation": generation,
            "id_dtype": "int64",
            "inputs_by_origin": receipt["inputs_by_origin"],
            "object": object_key,
            "positions_only": {
                "bytes": pos_bytes,
                "columns": ["ra", "dec"],
                "file": POSITIONS_FILENAME,
                "rows": len(pos_rows),
                "sha256": pos_sha256,
            },
            "rows": len(short_list_rows),
            "rows_by_origin": receipt["short_list_by_origin"],
            "scope": "FC4X_S2_TIER_A" if receipt["fc4_external_roster_go"] else "FIXED_ONLY_FAIL_CLOSED",
            "sha256": short_list_sha256,
            "short_list_file": "short-list.parquet",
            "simbad_upload": {
                "bytes": len(simbad_upload),
                "file": SIMBAD_UPLOAD_FILENAME,
                "positions_only_verified": True,
                "receipt_file": SIMBAD_RECEIPT_FILENAME,
                "rows": simbad_receipt["rows"],
                "sha256": simbad_receipt["upload_sha256"],
            },
            "tables_classes_sha256": tables_classes_sha256,
        }
        with (stage / PIN_FILENAME).open("xb") as stream:
            stream.write(_canonical_json_bytes(pin_record))
        stage.rename(out)
    return pin_record


def write_scoped_record(
    *,
    purpose,
    short_list_path,
    object_key,
    generation,
    approval_date,
    reviewed_parent,
    out_path,
    export_receipt_reference,
    export_receipt_sha256,
    mjd=None,
    visibility_sha256=None,
    rule_sha256=None,
    atlas_run=None,
    not_sent_object=None,
    not_sent_generation=None,
    not_sent_bytes=None,
    check_current_rule=False,
):
    """Write a create-only scoped approval JSON matching cat1.egress.scoped_approval without editing code."""
    if purpose not in SCOPED_PIN_NAMES:
        raise ValueError(f"Unsupported shortlist approval purpose: {purpose!r}")
    out_target = _check_create_only_target(out_path, f"{purpose} record")
    if out_target.suffix != ".json":
        raise ValueError(f"Scoped approval record must end with .json: {out_target}")
    if not out_target.parent.is_dir():
        raise ValueError(f"Parent directory for approval record does not exist: {out_target.parent}")
    validate_shortlist_object(object_key)
    validate_generation(generation)
    validate_iso_date(approval_date)
    if not isinstance(reviewed_parent, str) or not egress.CODE_SHA.fullmatch(reviewed_parent):
        raise ValueError(f"Invalid reviewed_parent commit SHA: {reviewed_parent!r}")
    if not isinstance(export_receipt_reference, str) or not export_receipt_reference.startswith("research/"):
        raise ValueError(f"Invalid export_receipt_reference: {export_receipt_reference!r}")
    if not isinstance(export_receipt_sha256, str) or not egress.HEX_SHA256.fullmatch(export_receipt_sha256):
        raise ValueError(f"Invalid export_receipt_sha256: {export_receipt_sha256!r}")
    _, short_list_sha256, short_list_bytes = validate_short_list_parquet(short_list_path)

    record = {
        "bytes": short_list_bytes,
        "date": approval_date,
        "export_receipt_reference": export_receipt_reference,
        "export_receipt_sha256": export_receipt_sha256,
        "generation": generation,
        "object": object_key,
        "purpose": purpose,
        "reviewed_parent": reviewed_parent,
        "sha256": short_list_sha256,
    }
    if purpose == "atlas_shortlist":
        if any(v is not None for v in (atlas_run, not_sent_object, not_sent_generation, not_sent_bytes)):
            raise ValueError("atlas_shortlist record does not accept SIMBAD-only fields")
        if (not isinstance(mjd, (list, tuple)) or len(mjd) != 2
                or not atlas_job.valid_mjd(mjd[0], mjd[1])):
            raise ValueError(f"Invalid ATLAS MJD range: {mjd!r}")
        if (not isinstance(visibility_sha256, str)
                or not egress.HEX_SHA256.fullmatch(visibility_sha256)
                or visibility_sha256 not in atlas_job.OWNER_APPROVED_VISIBILITY):
            raise ValueError("visibility_sha256 must match an owner-approved visibility probe in atlas_job")
        if not isinstance(rule_sha256, str) or not egress.HEX_SHA256.fullmatch(rule_sha256):
            raise ValueError(f"Invalid rule_sha256: {rule_sha256!r}")
        if check_current_rule:
            if (config.ARCHIVAL_RULE.get("status") != match.OWNER_APPROVED
                    or not match.validate_rule(config.ARCHIVAL_RULE)):
                raise ValueError("ARCHIVAL_RULE is not OWNER_APPROVED in current config")
            current_digest = match.rule_digest(config.ARCHIVAL_RULE)
            if rule_sha256 != current_digest:
                raise ValueError("rule_sha256 differs from current OWNER_APPROVED ARCHIVAL_RULE digest")
        record.update(
            mjd=[float(mjd[0]), float(mjd[1])],
            visibility_sha256=visibility_sha256,
            rule_sha256=rule_sha256,
        )
    else:
        if any(v is not None for v in (mjd, visibility_sha256, rule_sha256)) or check_current_rule:
            raise ValueError("simbad_shortlist record does not accept ATLAS-only fields")
        if not isinstance(atlas_run, str) or not ATLAS_RUN_RE.fullmatch(atlas_run):
            raise ValueError(f"Invalid atlas_run identifier: {atlas_run!r}")
        validate_shortlist_object(not_sent_object)
        if not_sent_object == object_key:
            raise ValueError("not_sent_object must differ from object")
        validate_generation(not_sent_generation)
        if (type(not_sent_bytes) is not int
                or not 0 < not_sent_bytes <= egress.SIMBAD_NOT_SENT_BYTES_LIMIT):
            raise ValueError(f"Invalid not_sent_bytes: {not_sent_bytes!r}")
        record.update(
            atlas_run=atlas_run,
            not_sent_object=not_sent_object,
            not_sent_generation=not_sent_generation,
            not_sent_bytes=not_sent_bytes,
        )

    raw = _canonical_json_bytes(record)
    record_sha256 = hashlib.sha256(raw).hexdigest()
    with out_target.open("xb") as stream:
        stream.write(raw)
    pin_name = SCOPED_PIN_NAMES[purpose]
    return {
        "egress_pin_line": f'{pin_name} = ("research/{out_target.name}", "{record_sha256}")',
        "pin_name": pin_name,
        "record": record,
        "record_path": str(out_target),
        "record_sha256": record_sha256,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)

    prep = sub.add_parser("prepare", help="Freeze H6 short list and positions-only payloads offline (create-only)")
    prep.add_argument("--data", type=Path, required=True, help="Completed H6 rebuild data directory")
    prep.add_argument("--novelty", type=Path, default=None, help="DR4 event novelty directory (default: DATA/novelty_dr4)")
    prep.add_argument("--out", type=Path, required=True, help="New output directory outside WORK_OUT")
    prep.add_argument("--asset-prefix", required=True, help="Private GCS URI prefix for ATLAS context descriptors")
    prep.add_argument("--retrieved-utc", required=True, help="UTC timestamp for the staged input snapshot")
    prep.add_argument("--object", dest="object_key", required=True,
                      help="Target GCS object key under v1_release/archival/atlas/shortlists/<name>.parquet")
    prep.add_argument("--generation", default=None,
                      help="Optional GCS object generation string if already uploaded create-only")

    rec = sub.add_parser("record", help="Write a create-only ATLAS or SIMBAD scoped approval JSON without editing code")
    rec.add_argument("--purpose", required=True, choices=sorted(SCOPED_PIN_NAMES))
    rec.add_argument("--short-list", type=Path, required=True, help="Local frozen short-list.parquet")
    rec.add_argument("--object", dest="object_key", required=True,
                     help="Uploaded GCS object key under v1_release/archival/atlas/shortlists/<name>.parquet")
    rec.add_argument("--generation", required=True, help="GCS object generation string from create-only upload")
    rec.add_argument("--date", dest="approval_date", required=True, help="ISO UTC date YYYY-MM-DD")
    rec.add_argument("--reviewed-parent", required=True, help="Full Git commit SHA of the reviewed parent")
    rec.add_argument("--out", type=Path, required=True, help="New .json output path (create-only)")
    rec.add_argument("--export-receipt-reference", required=True,
                     help="Repo-relative research/... path to the ATT=(a) export receipt JSON")
    rec.add_argument("--export-receipt-sha256", required=True,
                     help="SHA-256 of the ATT=(a) export receipt JSON")
    rec.add_argument("--mjd-min", type=float, default=None, help="ATLAS MJD lower bound")
    rec.add_argument("--mjd-max", type=float, default=None, help="ATLAS MJD upper bound")
    rec.add_argument("--visibility-sha256", default=None, help="Owner-approved ATLAS visibility probe SHA-256")
    rec.add_argument("--rule-sha256", default=None, help="OWNER_APPROVED ARCHIVAL_RULE digest SHA-256")
    rec.add_argument("--check-current-rule", action="store_true",
                     help="Also verify ARCHIVAL_RULE is OWNER_APPROVED in current config and matches --rule-sha256")
    rec.add_argument("--atlas-run", default=None, help="SIMBAD required ATLAS run identifier")
    rec.add_argument("--not-sent-object", default=None,
                     help="SIMBAD uploaded GCS object key for not-sent.parquet")
    rec.add_argument("--not-sent-generation", default=None,
                     help="SIMBAD GCS object generation for not-sent.parquet")
    rec.add_argument("--not-sent-bytes", type=int, default=None,
                     help="SIMBAD byte length of not-sent.parquet")

    ver = sub.add_parser("verify-positions", help="Verify a positions-only Parquet payload contains only RA and Dec")
    ver.add_argument("--positions", type=Path, required=True)
    ver.add_argument("--short-list", type=Path, default=None)
    ver.add_argument("--sha256", dest="expected_sha256", default=None)

    args = parser.parse_args(argv)
    try:
        if args.action == "prepare":
            result = prepare_shortlist_pin(
                args.data,
                args.out,
                asset_prefix=args.asset_prefix,
                retrieved_utc=args.retrieved_utc,
                object_key=args.object_key,
                novelty=args.novelty,
                generation=args.generation,
            )
        elif args.action == "record":
            mjd = None if (args.mjd_min is None and args.mjd_max is None) else [args.mjd_min, args.mjd_max]
            result = write_scoped_record(
                purpose=args.purpose,
                short_list_path=args.short_list,
                object_key=args.object_key,
                generation=args.generation,
                approval_date=args.approval_date,
                reviewed_parent=args.reviewed_parent,
                out_path=args.out,
                export_receipt_reference=args.export_receipt_reference,
                export_receipt_sha256=args.export_receipt_sha256,
                mjd=mjd,
                visibility_sha256=args.visibility_sha256,
                rule_sha256=args.rule_sha256,
                atlas_run=args.atlas_run,
                not_sent_object=args.not_sent_object,
                not_sent_generation=args.not_sent_generation,
                not_sent_bytes=args.not_sent_bytes,
                check_current_rule=args.check_current_rule,
            )
        else:
            expected_positions = None
            if args.short_list is not None:
                sl_rows, _, _ = validate_short_list_parquet(args.short_list)
                expected_positions = [(r["ra"], r["dec"]) for r in sl_rows]
            pos_rows, digest, size = validate_positions_only_parquet(
                args.positions,
                expected_sha256=args.expected_sha256,
                expected_positions=expected_positions,
            )
            result = {"bytes": size, "columns": ["ra", "dec"], "rows": len(pos_rows), "sha256": digest}
    except (OSError, ValueError, TypeError, KeyError, atlas_job.JobError) as exc:
        parser.exit(1, f"shortlist_pin: {exc}\n")
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0
