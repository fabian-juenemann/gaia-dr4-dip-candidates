"""Shared FC4(a) shortlist, S2(b) Table 01, and ATT(a) external roster selectors over verified class tables.

Owner decision FC4 = (a) (2026-12-08, research/owner_answer_20261208_fc1_to_fc8.txt,
SHA-256 5f3accb71a6d7eb0f9cd7eba0205157b830293b9241a1e6798376eaf542b8e34):
internal shortlist consumers (review_kit, proof_panels, and offline rebuild support steps)
admit all fixed-roster rows unchanged plus non-fixed run-list rows whose verified class is
TIER_A_COMPLETE or TIER_A_PARTIAL with a verified detector dip sign.

Owner decision S2 = (b) (2026-12-09, research/owner_answer_20261209_page_f_scope.txt,
SHA-256 6ec221e830005d59c5eeab1ee6bceea7e5d8a32248ceefef4a02b681fa5d5b3d):
Table 01 (01_candidates_v1.csv, cat1/tables.py) uses a separate selector admitting
all fixed-roster rows unchanged plus non-fixed run-list rows whose verified class is
TIER_A_COMPLETE, TIER_A_PARTIAL, or any Tier B class with the same verified detector
dip sign. The blind self-review kit and proof_panels stay on the FC4(a) shortlist selector.

Owner decision ATT = (a) (2026-12-09, research/owner_answer_20261209_atlas_tier_a_only.txt,
SHA-256 b3bbc70fd848aa45d1920b813f23c5e6b0ffab56cd3eaa335305fbb4a7d6ec77, chosen after seeing
DR4 data): external ATLAS and SIMBAD consumers admit only verified Tier A rows
(TIER_A_COMPLETE or TIER_A_PARTIAL), fixed or non-fixed. Rows without Tier A are not sent
and receive explicit not-sent records with reason NOT_TIER_A. Table 01, tiers, and the
blind self-review kit are unchanged by ATT = (a).
"""

from collections.abc import Mapping
import hashlib
from io import BytesIO
import json
from pathlib import Path
from types import MappingProxyType

import pyarrow as pa
import pyarrow.parquet as pq

from . import config as cfg, tiers


REPO_ROOT = Path(__file__).resolve().parents[1]
SIGN_COLUMNS = ("event_sign", "sign_source", "claim_sign_disagreement")
ORIGIN_COLUMNS = ("in_fixed", "in_v21", "in_v1_delta")
ORIGIN_COUNT_KEYS = ("in_fixed_true", "in_fixed_false", "total")

# Owner decision S2 = (b) (2026-12-09, research/owner_answer_20261209_page_f_scope.txt,
# SHA-256 6ec221e830005d59c5eeab1ee6bceea7e5d8a32248ceefef4a02b681fa5d5b3d,
# chosen after seeing DR4 data): Table 01 (01_candidates_v1.csv) admits non-fixed run-list
# sources reaching Tier A or any Tier B class with the same verified detector dip-sign rule.
TIER_B_CLASSES = tuple(cls for cls in cfg.CLASSES if cls == "TIER_B" or cls.startswith("TIER_B_"))
TABLE01_NON_FIXED_CLASSES = frozenset((*cfg.TIER_A_CLASSES, *TIER_B_CLASSES))

# Owner decision FC4X = (a) (2026-12-09, research/owner_answer_20261209_fc4x_atlas_simbad_scope.txt,
# chosen after seeing DR4 data): external ATLAS and SIMBAD short-list admits verified non-fixed
# Tier A dips alongside fixed Tier A (narrowed to Tier A only by ATT = (a)), positions only, count
# reported before send. External path go record pinned by repo path and SHA-256; fails closed to
# fixed Tier A only on any mismatch.
FC4_EXTERNAL_ROSTER_GO_RECORD = MappingProxyType({
    "decision_id": "FC4X",
    "answer_file": "research/owner_answer_20261209_fc4x_atlas_simbad_scope.txt",
    "sha256": "7e8f852de52761050c010b5127fb668d7980d57a4c74b9e6bacef4c8ee327772",
})

# Rule 28: Owner decision ATT = (a) (2026-12-09, research/owner_answer_20261209_atlas_tier_a_only.txt,
# SHA-256 b3bbc70fd848aa45d1920b813f23c5e6b0ffab56cd3eaa335305fbb4a7d6ec77, chosen after seeing DR4 data):
# only stars with verified Tier A (TIER_A_COMPLETE or TIER_A_PARTIAL), fixed or non-fixed, go to
# ATLAS and SIMBAD. Every not-sent star (fixed and non-fixed) receives an explicit not-sent record
# with its exclusion reason from NOT_SENT_REASONS.
NOT_TIER_A_REASON = "NOT_TIER_A"
EXTERNAL_NOT_SENT_STATUS = "NOT_SENT"
EXTERNAL_ROSTER_GO_REQUIRED_REASON = "EXTERNAL_ROSTER_GO_REQUIRED"
UNVERIFIED_NON_FIXED_SIGN_REASON = "UNVERIFIED_NON_FIXED_SIGN"
NON_FIXED_NOT_SENT_REASONS = frozenset({
    EXTERNAL_ROSTER_GO_REQUIRED_REASON,
    UNVERIFIED_NON_FIXED_SIGN_REASON,
})
TIER_A_SELECTION_NOT_SENT_REASONS = frozenset({
    "DR4_INCOMPLETE",
    "DR4_EXPLANATION_UNRESOLVED",
    "DR4_EXPLANATION_PRESENT",
})
NOT_SENT_REASONS = frozenset({
    NOT_TIER_A_REASON,
    *NON_FIXED_NOT_SENT_REASONS,
    *TIER_A_SELECTION_NOT_SENT_REASONS,
})
ATT_EXTERNAL_ROSTER_RECORD = MappingProxyType({
    "decision_id": "ATT",
    "answer_file": "research/owner_answer_20261209_atlas_tier_a_only.txt",
    "sha256": "b3bbc70fd848aa45d1920b813f23c5e6b0ffab56cd3eaa335305fbb4a7d6ec77",
})


def not_sent_schema():
    """Return the Arrow schema for serialized external-roster not-sent records."""
    return pa.schema([
        ("source_id", pa.int64()),
        ("in_fixed", pa.bool_()),
        ("candidate_class", pa.string()),
        ("status", pa.string()),
        ("reason", pa.string()),
    ])


def verify_external_roster_go(*, repo_root=None, go_record=None):
    """Return True only when the pinned owner answer exists as a regular file and matches its SHA-256."""
    record = FC4_EXTERNAL_ROSTER_GO_RECORD if go_record is None else go_record
    if not isinstance(record, Mapping):
        return False
    answer_file = record.get("answer_file")
    expected_sha = record.get("sha256")
    if (
        not isinstance(answer_file, str)
        or not answer_file.startswith("research/")
        or not isinstance(expected_sha, str)
        or len(expected_sha) != 64
        or any(ch not in "0123456789abcdef" for ch in expected_sha)
    ):
        return False
    rel = Path(answer_file)
    if rel.is_absolute() or ".." in rel.parts:
        return False
    root = REPO_ROOT if repo_root is None else Path(repo_root)
    target = root / rel
    try:
        if target.is_symlink() or not target.is_file():
            return False
        actual_sha = hashlib.sha256(target.read_bytes()).hexdigest()
    except OSError:
        return False
    return actual_sha == expected_sha


def resolve_external_roster_go(fc4_external_roster_go=None, *, repo_root=None, go_record=None):
    """Fail-closed external-roster go check: verified owner go record by default, strict bool override for tests."""
    if fc4_external_roster_go is None:
        return verify_external_roster_go(repo_root=repo_root, go_record=go_record)
    if type(fc4_external_roster_go) is not bool:
        raise ValueError(f"fc4_external_roster_go must be bool, got {fc4_external_roster_go!r}")
    return fc4_external_roster_go


def validate_origin_flags(row, label="tables/classes.parquet", *, require_all=False):
    """Require strict bool in_fixed (and in_v21/in_v1_delta when present or required)."""
    sid = row.get("source_id")
    if "in_fixed" not in row or type(row["in_fixed"]) is not bool:
        raise ValueError(f"{label}: missing or non-bool in_fixed for source {sid}")
    for flag in ("in_v21", "in_v1_delta"):
        if require_all or flag in row:
            if flag not in row or type(row[flag]) is not bool:
                raise ValueError(f"{label}: missing or non-bool {flag} for source {sid}")
    return row["in_fixed"]


def validate_sign_provenance(row, label="tables/classes.parquet"):
    """Validate required sign provenance columns without touching measured_sign."""
    if not all(col in row for col in SIGN_COLUMNS):
        raise ValueError(f"{label} missing required sign provenance columns")
    if row["event_sign"] is not None and row["event_sign"] not in cfg.VALID_EVENT_SIGNS:
        raise ValueError(f"Invalid event_sign in {label}: {row['event_sign']!r}")
    if row["sign_source"] is not None and row["sign_source"] not in cfg.ALLOWED_SIGN_SOURCES:
        raise ValueError(f"Invalid sign_source in {label}: {row['sign_source']!r}")
    if type(row["claim_sign_disagreement"]) is not bool:
        raise ValueError(f"Invalid claim_sign_disagreement in {label}")


def _has_verified_detector_dip_sign(row):
    """Fail-closed verified detector dip-sign check shared by FC4(a) and S2(b)."""
    return (
        all(col in row for col in SIGN_COLUMNS)
        and row["event_sign"] == "dip"
        and row["sign_source"] in cfg.DETECTOR_SIGN_SOURCES
        and row["claim_sign_disagreement"] is False
    )


def is_verified_non_fixed_tier_a(row):
    """Fail-closed admission gate for non-fixed shortlist rows (FC4(a)): Tier A + verified detector dip."""
    return row.get("candidate_class") in cfg.TIER_A_CLASSES and _has_verified_detector_dip_sign(row)


def is_verified_non_fixed_table01(row):
    """Fail-closed admission gate for non-fixed Table 01 rows (S2(b)): Tier A or Tier B + verified detector dip."""
    return row.get("candidate_class") in TABLE01_NON_FIXED_CLASSES and _has_verified_detector_dip_sign(row)


def _select_rows(
    rows,
    non_fixed_predicate,
    *,
    require_sign_columns=False,
    require_origin_flags=False,
    label="tables/classes.parquet",
):
    admitted = []
    for row in rows:
        validate_origin_flags(row, label, require_all=require_origin_flags)
        tiers.validate_class(row["candidate_class"])
        if require_sign_columns:
            validate_sign_provenance(row, label)
        if row["in_fixed"] or non_fixed_predicate(row):
            admitted.append(row)
    return admitted


def select_shortlist_rows(
    rows,
    *,
    require_sign_columns=False,
    require_origin_flags=False,
    label="tables/classes.parquet",
):
    """Return all fixed rows unchanged plus verified non-fixed Tier A dip rows (FC4(a))."""
    return _select_rows(
        rows,
        is_verified_non_fixed_tier_a,
        require_sign_columns=require_sign_columns,
        require_origin_flags=require_origin_flags,
        label=label,
    )


def select_table01_rows(
    rows,
    *,
    require_sign_columns=False,
    require_origin_flags=False,
    label="tables/classes.parquet",
):
    """Return all fixed rows unchanged plus verified non-fixed Tier A or Tier B dip rows (S2(b))."""
    return _select_rows(
        rows,
        is_verified_non_fixed_table01,
        require_sign_columns=require_sign_columns,
        require_origin_flags=require_origin_flags,
        label=label,
    )


def read_table01_selection(
    path,
    *,
    data_root=None,
    require_sign_columns=False,
    require_origin_flags=False,
    expected_tiers_sha256sums_sha256=None,
):
    """Read verified classes and return S2(b) Table 01 (admitted_rows, all_verified_source_ids)."""
    target = Path(path)
    all_rows = tiers.read_verified_classes(
        target,
        data_root=data_root,
        fixed_only=False,
        expected_tiers_sha256sums_sha256=expected_tiers_sha256sums_sha256,
    )
    label = f"{target.parent.name}/{target.name}" if target.parent.name in ("tables", "tiers") else target.name
    admitted = select_table01_rows(
        all_rows,
        require_sign_columns=require_sign_columns,
        require_origin_flags=require_origin_flags,
        label=label,
    )
    return admitted, frozenset(row["source_id"] for row in all_rows)


def read_table01_classes(
    path,
    *,
    data_root=None,
    require_sign_columns=False,
    require_origin_flags=False,
    expected_tiers_sha256sums_sha256=None,
):
    """Read verified classes and return the S2(b) Table 01 admitted rows."""
    admitted, _ = read_table01_selection(
        path,
        data_root=data_root,
        require_sign_columns=require_sign_columns,
        require_origin_flags=require_origin_flags,
        expected_tiers_sha256sums_sha256=expected_tiers_sha256sums_sha256,
    )
    return admitted


def select_external_roster_rows(
    rows,
    *,
    require_sign_columns=False,
    require_origin_flags=False,
    label="tables/classes.parquet",
    fc4_external_roster_go=None,
):
    """Select the shared ATT = (a) external ATLAS/SIMBAD roster and explicit not-sent records.

    Returns (admitted_tier_a_rows, not_sent_records).
    Fails closed (raises ValueError) on missing/non-bool in_fixed, missing/unverified
    candidate_class, or invalid sign provenance when require_sign_columns is True.
    """
    allow_external = resolve_external_roster_go(fc4_external_roster_go)
    admitted = []
    not_sent = []
    for row in rows:
        sid = row.get("source_id")
        if type(sid) is not int or sid <= 0:
            raise ValueError(f"{label}: invalid source_id {sid!r}")
        validate_origin_flags(row, label, require_all=require_origin_flags)
        cls = row.get("candidate_class")
        tiers.validate_class(cls)
        if require_sign_columns:
            validate_sign_provenance(row, label)
        if cls not in cfg.TIER_A_CLASSES:
            not_sent.append({
                "source_id": sid,
                "in_fixed": row["in_fixed"],
                "candidate_class": cls,
                "status": EXTERNAL_NOT_SENT_STATUS,
                "reason": NOT_TIER_A_REASON,
            })
            continue
        if row["in_fixed"]:
            admitted.append(row)
        elif not allow_external:
            not_sent.append({
                "source_id": sid,
                "in_fixed": False,
                "candidate_class": cls,
                "status": EXTERNAL_NOT_SENT_STATUS,
                "reason": EXTERNAL_ROSTER_GO_REQUIRED_REASON,
            })
        elif is_verified_non_fixed_tier_a(row):
            admitted.append(row)
        else:
            not_sent.append({
                "source_id": sid,
                "in_fixed": False,
                "candidate_class": cls,
                "status": EXTERNAL_NOT_SENT_STATUS,
                "reason": UNVERIFIED_NON_FIXED_SIGN_REASON,
            })
    return admitted, not_sent


def read_external_roster_selection(
    path,
    *,
    data_root=None,
    require_sign_columns=False,
    require_origin_flags=False,
    expected_tiers_sha256sums_sha256=None,
    fc4_external_roster_go=None,
):
    """Read verified classes and return (admitted_rows, not_sent_records, all_verified_source_ids) under ATT = (a)."""
    target = Path(path)
    all_rows = tiers.read_verified_classes(
        target,
        data_root=data_root,
        fixed_only=False,
        expected_tiers_sha256sums_sha256=expected_tiers_sha256sums_sha256,
    )
    label = f"{target.parent.name}/{target.name}" if target.parent.name in ("tables", "tiers") else target.name
    admitted, not_sent = select_external_roster_rows(
        all_rows,
        require_sign_columns=require_sign_columns,
        require_origin_flags=require_origin_flags,
        label=label,
        fc4_external_roster_go=fc4_external_roster_go,
    )
    return admitted, not_sent, frozenset(row["source_id"] for row in all_rows)


def make_not_sent_record(row, reason, *, label="tables/classes.parquet"):
    """Build and fail-closed validate an external not-sent record from a verified class row."""
    is_fixed = validate_origin_flags(row, label)
    record = {
        "source_id": row.get("source_id"),
        "in_fixed": is_fixed,
        "candidate_class": row.get("candidate_class"),
        "status": EXTERNAL_NOT_SENT_STATUS,
        "reason": reason,
    }
    return validate_not_sent_record(record, label=label)


def validate_not_sent_record(row, label="not-sent.parquet"):
    """Fail-closed validator for a serialized external not-sent record."""
    sid = row.get("source_id")
    if type(sid) is not int or sid <= 0:
        raise ValueError(f"{label}: invalid source_id {sid!r}")
    is_fixed = validate_origin_flags(row, label)
    cls = row.get("candidate_class")
    tiers.validate_class(cls)
    if row.get("status") != EXTERNAL_NOT_SENT_STATUS:
        raise ValueError(f"{label}: invalid not-sent status {row.get('status')!r}")
    reason = row.get("reason")
    if (
        reason not in NOT_SENT_REASONS
        or (reason == NOT_TIER_A_REASON) == (cls in cfg.TIER_A_CLASSES)
        or (reason in NON_FIXED_NOT_SENT_REASONS and is_fixed is not False)
    ):
        raise ValueError(f"{label}: invalid not-sent reason {reason!r} for class {cls!r}")
    return row


def check_external_roster_coverage(selected_ids, not_sent_rows, verified_ids, *, label="export"):
    """Fail closed unless short-list and not-sent.parquet cover every verified source_id exactly once."""
    selected_list = list(selected_ids)
    selected_set = set(selected_list)
    if len(selected_set) != len(selected_list):
        raise ValueError(f"{label}: duplicate source_id in short-list.parquet")
    ns_list = [row["source_id"] for row in not_sent_rows]
    ns_set = set(ns_list)
    if len(ns_set) != len(ns_list):
        raise ValueError(f"{label}: duplicate source_id in not-sent.parquet")
    if selected_set & ns_set:
        raise ValueError(f"{label}: short-list.parquet overlaps not-sent.parquet")
    expected = set(verified_ids)
    covered = selected_set | ns_set
    if covered != expected:
        missing = len(expected - covered)
        extra = len(covered - expected)
        raise ValueError(f"{label}: short-list + not-sent.parquet coverage mismatch (missing={missing}, extra={extra})")


def count_not_sent_by_reason(not_sent_rows):
    """Count every external not-sent record across all ATT = (a) reasons."""
    counts = {NOT_TIER_A_REASON: 0}
    for row in not_sent_rows:
        reason = row.get("reason") if isinstance(row, Mapping) else None
        if reason not in NOT_SENT_REASONS:
            raise ValueError(f"Unknown external not-sent reason: {reason!r}")
        counts[reason] = counts.get(reason, 0) + 1
    return {key: counts[key] for key in sorted(counts)}


def validate_att_roster_record(record):
    """Fail-closed validator for the ATT = (a) roster policy pin in export receipts."""
    expected = dict(ATT_EXTERNAL_ROSTER_RECORD)
    if not isinstance(record, Mapping) or dict(record) != expected:
        raise ValueError("Export receipt missing or mismatched ATT external roster policy record")
    return expected


def validate_not_sent_counts(counts):
    """Fail-closed validator for serialized not-sent reason counts in export receipts."""
    if not isinstance(counts, Mapping) or NOT_TIER_A_REASON not in counts:
        raise ValueError("Export receipt missing NOT_TIER_A not_sent_by_reason counts")
    validated = {}
    for key, val in counts.items():
        if key not in NOT_SENT_REASONS or type(val) is not int or val < 0:
            raise ValueError(f"Invalid not_sent_by_reason entry: {key!r}={val!r}")
        validated[key] = val
    return validated


def _is_hex_sha256(value):
    return isinstance(value, str) and len(value) == 64 and all(ch in "0123456789abcdef" for ch in value)


def _unique_json_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key in export receipt: {key!r}")
        result[key] = value
    return result


def validate_att_export_receipt(
    export_receipt,
    *,
    expected_short_list_sha256=None,
    expected_short_list_rows=None,
):
    """Shared fail-closed ATT = (a) export receipt validator for ATLAS, SIMBAD, and novelty."""
    if not isinstance(export_receipt, Mapping):
        raise ValueError("Invalid export receipt payload")
    att_record = validate_att_roster_record(export_receipt.get("att_external_roster_record"))
    not_sent_by_reason = validate_not_sent_counts(export_receipt.get("not_sent_by_reason"))
    pins = export_receipt.get("sha256")
    outputs = export_receipt.get("outputs")
    if not isinstance(pins, Mapping):
        raise ValueError("Export receipt missing sha256 map")
    sl_sha = pins.get("short-list.parquet")
    ns_sha = pins.get("not-sent.parquet")
    if not _is_hex_sha256(sl_sha) or not _is_hex_sha256(ns_sha):
        raise ValueError("Export receipt missing valid short-list.parquet or not-sent.parquet SHA-256")
    if expected_short_list_sha256 is not None and sl_sha != expected_short_list_sha256:
        raise ValueError("Export receipt short-list.parquet SHA-256 mismatch")
    if not isinstance(outputs, Mapping):
        raise ValueError("Export receipt missing outputs map")
    sl_rows = outputs.get("short-list.parquet")
    ns_rows = outputs.get("not-sent.parquet")
    if type(sl_rows) is not int or sl_rows <= 0:
        raise ValueError("Export receipt short-list.parquet row count must be positive int")
    if expected_short_list_rows is not None and sl_rows != expected_short_list_rows:
        raise ValueError("Export receipt short-list.parquet row count mismatch")
    if type(ns_rows) is not int or ns_rows != sum(not_sent_by_reason.values()):
        raise ValueError("Export receipt not-sent.parquet row count inconsistent with not_sent_by_reason")
    ns_by_origin = (
        validate_origin_counts(
            export_receipt["not_sent_by_origin"], expected_total=ns_rows, allow_non_fixed=True,
        )
        if "not_sent_by_origin" in export_receipt
        else None
    )
    go_flag = export_receipt.get("fc4_external_roster_go")
    if type(go_flag) is not bool:
        raise ValueError("Export receipt missing boolean fc4_external_roster_go")
    rows_by_origin = validate_origin_counts(
        export_receipt.get("short_list_by_origin"),
        expected_total=sl_rows,
        allow_non_fixed=go_flag,
    )
    return {
        "att_external_roster_record": att_record,
        "not_sent_by_reason": not_sent_by_reason,
        "not_sent_by_origin": ns_by_origin,
        "short_list_by_origin": rows_by_origin,
        "fc4_external_roster_go": go_flag,
        "short_list_sha256": sl_sha,
        "not_sent_sha256": ns_sha,
        "short_list_rows": sl_rows,
        "not_sent_rows": ns_rows,
    }


def parse_verified_not_sent_bytes(
    raw,
    *,
    expected_sha256,
    expected_rows=None,
    expected_counts_by_reason=None,
    expected_origin_counts=None,
    label="not-sent.parquet",
):
    """Verify raw bytes against SHA-256, schema, row count, uniqueness, and ATT record constraints."""
    if not isinstance(raw, (bytes, bytearray)) or hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError(f"{label}: SHA-256 mismatch")
    with pq.ParquetFile(BytesIO(raw)) as parquet:
        if parquet.schema_arrow != not_sent_schema():
            raise ValueError(f"{label}: schema mismatch")
        if expected_rows is not None and parquet.metadata.num_rows != expected_rows:
            raise ValueError(f"{label}: row count mismatch")
        rows = parquet.read().to_pylist()
    seen = set()
    for row in rows:
        validate_not_sent_record(row, label=label)
        sid = row["source_id"]
        if sid in seen:
            raise ValueError(f"{label}: duplicate source_id {sid}")
        seen.add(sid)
    if expected_counts_by_reason is not None and count_not_sent_by_reason(rows) != expected_counts_by_reason:
        raise ValueError(f"{label}: not_sent_by_reason count mismatch")
    if expected_origin_counts is not None and count_by_origin(rows) != expected_origin_counts:
        raise ValueError(f"{label}: not_sent_by_origin count mismatch")
    return rows


def read_verified_not_sent_reasons(
    export_receipt_path,
    not_sent_path,
    *,
    expected_short_list_sha256,
    expected_short_list_rows=None,
):
    """Read {source_id: reason} from pinned ATT export.json and not-sent.parquet without tiers/ or tables/."""
    receipt_path = Path(export_receipt_path)
    ns_path = Path(not_sent_path)
    if receipt_path.is_symlink() or not receipt_path.is_file():
        raise ValueError(f"Missing or non-regular export receipt: {receipt_path}")
    if ns_path.is_symlink() or not ns_path.is_file():
        raise ValueError(f"Missing or non-regular not-sent.parquet: {ns_path}")
    try:
        export_receipt = json.loads(receipt_path.read_bytes(), object_pairs_hook=_unique_json_pairs)
    except (OSError, ValueError) as exc:
        raise ValueError(f"Invalid export receipt JSON: {receipt_path}") from exc
    validated = validate_att_export_receipt(
        export_receipt,
        expected_short_list_sha256=expected_short_list_sha256,
        expected_short_list_rows=expected_short_list_rows,
    )
    rows = parse_verified_not_sent_bytes(
        ns_path.read_bytes(),
        expected_sha256=validated["not_sent_sha256"],
        expected_rows=validated["not_sent_rows"],
        expected_counts_by_reason=validated["not_sent_by_reason"],
        expected_origin_counts=validated["not_sent_by_origin"],
        label=ns_path.name,
    )
    return {row["source_id"]: row["reason"] for row in rows}


def read_shortlist_selection(
    path,
    *,
    data_root=None,
    require_sign_columns=False,
    require_origin_flags=False,
    expected_tiers_sha256sums_sha256=None,
    external_roster=False,
    fc4_external_roster_go=None,
):
    """Read verified classes and return (admitted_rows, all_verified_source_ids)."""
    if type(external_roster) is not bool:
        raise ValueError(f"external_roster must be bool, got {external_roster!r}")
    if external_roster:
        admitted, _, all_ids = read_external_roster_selection(
            path,
            data_root=data_root,
            require_sign_columns=require_sign_columns,
            require_origin_flags=require_origin_flags,
            expected_tiers_sha256sums_sha256=expected_tiers_sha256sums_sha256,
            fc4_external_roster_go=fc4_external_roster_go,
        )
        return admitted, all_ids
    target = Path(path)
    all_rows = tiers.read_verified_classes(
        target,
        data_root=data_root,
        fixed_only=False,
        expected_tiers_sha256sums_sha256=expected_tiers_sha256sums_sha256,
    )
    label = f"{target.parent.name}/{target.name}" if target.parent.name in ("tables", "tiers") else target.name
    admitted = select_shortlist_rows(
        all_rows,
        require_sign_columns=require_sign_columns,
        require_origin_flags=require_origin_flags,
        label=label,
    )
    return admitted, frozenset(row["source_id"] for row in all_rows)


def read_all_verified_rows(path, *, data_root=None):
    """All verified run-list rows (scope C90 to C92: every one of the 46,337), for consumers that stratify
    by class themselves (blind AI error-rate strata, owner M3 = (b) and RS4 = (b), 2026-12-10)."""
    return tiers.read_verified_classes(Path(path), data_root=data_root, fixed_only=False)


def read_shortlist_classes(
    path,
    *,
    data_root=None,
    require_sign_columns=False,
    require_origin_flags=False,
    expected_tiers_sha256sums_sha256=None,
    external_roster=False,
    fc4_external_roster_go=None,
):
    """Read verified classes and return the FC4(a) admitted rows."""
    admitted, _ = read_shortlist_selection(
        path,
        data_root=data_root,
        require_sign_columns=require_sign_columns,
        require_origin_flags=require_origin_flags,
        expected_tiers_sha256sums_sha256=expected_tiers_sha256sums_sha256,
        external_roster=external_roster,
        fc4_external_roster_go=fc4_external_roster_go,
    )
    return admitted


def partition_by_origin(rows):
    """Split admitted rows into (fixed_rows, non_fixed_rows) without ad-hoc caller filtering."""
    fixed, non_fixed = [], []
    for row in rows:
        validate_origin_flags(row)
        (fixed if row["in_fixed"] else non_fixed).append(row)
    return fixed, non_fixed


def count_by_origin(rows):
    """Return exact counts of rows by in_fixed origin for pre-send external receipts."""
    fixed, non_fixed = partition_by_origin(rows)
    return {
        "in_fixed_true": len(fixed),
        "in_fixed_false": len(non_fixed),
        "total": len(fixed) + len(non_fixed),
    }


def validate_origin_counts(counts, *, expected_total=None, allow_non_fixed=True):
    """Fail-closed validator for serialized origin-count receipts."""
    if type(allow_non_fixed) is not bool:
        raise ValueError(f"allow_non_fixed must be bool, got {allow_non_fixed!r}")
    if not isinstance(counts, Mapping) or set(counts) != set(ORIGIN_COUNT_KEYS):
        raise ValueError("Invalid origin counts mapping in receipt")
    validated = {}
    for key in ORIGIN_COUNT_KEYS:
        val = counts[key]
        if type(val) is not int or val < 0:
            raise ValueError(f"Invalid origin count for {key}: {val!r}")
        validated[key] = val
    if validated["in_fixed_true"] + validated["in_fixed_false"] != validated["total"]:
        raise ValueError("Origin count components do not sum to total")
    if expected_total is not None and validated["total"] != expected_total:
        raise ValueError("Origin count total does not match short-list row count")
    if not allow_non_fixed and validated["in_fixed_false"] != 0:
        raise ValueError("Non-fixed origin rows present while fc4_external_roster_go is False")
    return validated


def origin_record(row):
    """Return unblinded origin provenance flags for key files and Table 01."""
    validate_origin_flags(row)
    return {
        "in_fixed": row["in_fixed"],
        "in_v21": row.get("in_v21"),
        "in_v1_delta": row.get("in_v1_delta"),
    }


def verified_tiers_metadata(data_root, source_ids):
    """Read verified tiers/tiers.parquet event_id and origin flags for the given source IDs."""
    tiers_path = Path(data_root) / "tiers" / "tiers.parquet"
    by_sid = {
        row["source_id"]: row
        for row in tiers.read_verified_classes(tiers_path, data_root=data_root, fixed_only=False)
    }
    result = {}
    for sid in source_ids:
        if sid not in by_sid:
            raise ValueError(f"tiers/tiers.parquet missing verified metadata for source {sid}")
        row = by_sid[sid]
        validate_origin_flags(row, "tiers/tiers.parquet", require_all=True)
        result[sid] = {
            "event_id": row.get("event_id"),
            "in_fixed": row["in_fixed"],
            "in_v21": row["in_v21"],
            "in_v1_delta": row["in_v1_delta"],
        }
    return result
