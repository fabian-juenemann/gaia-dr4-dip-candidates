"""Mechanically check GOAL_1 done criteria against a local rebuild run output directory."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.goal_check import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
import csv
from dataclasses import dataclass
import json
import math
from pathlib import Path
import re
import struct

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import (
    ai_review,
    calibration_receipt,
    config as cfg,
    dza_runlist,
    review_kit,
    shortlist_scope,
    tables,
    tier_evidence,
    tiers,
)
from cat1.calibration import scope
from tools import backup_manifest, backup_upload, release_chain, render_numbers, run_class
from tools.run_class import require_release_manifest


REPO_ROOT = Path(__file__).resolve().parents[1]
PASS, FAIL, NOT_YET = "PASS", "FAIL", "NOT_YET"
TIME_COL_TOKEN = "bjd_tcb_minus_2455197_5"  # matches cfg.TIME_SCALE ("BJD(TCB) - 2455197.5") in cat1/tables.py:356
G_TIME_COL = f"time_{TIME_COL_TOKEN}"
# Rule 28: GOAL_1.md item 3 required columns mapped to cat1/tables.py:350-400 COLUMNS[TRANSITS].
T13_REQUIRED_COLS = (
    "source_id", "transit_id", "origin",
    G_TIME_COL, f"bp_{G_TIME_COL}", f"rp_{G_TIME_COL}",
    "fov", "scan_pos_angle_deg", "ccd_status",
    *(f"{b}_{k}" for b in tables.BANDS for k in ("flux", "flux_error", "depth", "depth_error")),
    "phot_ccd_proc_flags", "ccd_acq_flags", "transit_acq_flags", "transit_proc_flags",
)
T12_DISCLOSURE_FIELDS = ("reviewer_model", "reviewer_effort", "review_timestamp_utc", "review_rationale", "review_input")
T12_EVIDENCE_PAIRS = (("reviewer_model", "model_evidence"), ("reviewer_effort", "effort_evidence"), ("review_input", "review_input_evidence"))
# Rule 28: Owner S2 = (b) (2026-12-09, GOAL_1.md:20, owner_answer_20261209_page_f_scope.txt):
# Table 01 holds all fixed candidates (cfg.CANDIDATE_COUNT) plus every non-fixed Tier A or Tier B source.
TABLE01_NON_FIXED_CLASSES = (*cfg.TIER_A_CLASSES, "TIER_B")
# Rule 28: GOAL_1.md item 2 ("Pruefpaket und ATLAS/SIMBAD nehmen von den uebrigen nur Tier A")
# and cat1/shortlist_scope.py:56-64 (is_verified_non_fixed_tier_a, cfg.TIER_A_CLASSES).
KIT_NON_FIXED_CLASSES = cfg.TIER_A_CLASSES
# Rule 28: GOAL_1.md item 4 and cat1/tiers.py:506-507 (1 marked scan never reaches Tier A or Tier B).
SINGLE_EVENT_FORBIDDEN_CLASSES = (*cfg.TIER_A_CLASSES, "TIER_B")
# Verbatim copy of tests/test_review_kit.py:32-37 (guarded by exact-match test in tests/test_goal_check.py).
KIT_LEAKS = re.compile(
    rb"source[_ -]?id|transit_id|coordinates?|ra_icrs|dec_icrs|"
    rb"tier|(?<![a-z])(?:gold|silver)(?![a-z])|\bclass\b|candidate_class|cohort|score|"
    rb"gpt[-_ ]|astra|claude|old_table|\b12c\b|table\s*(?:0?[12]|12)\b|"
    rb"flag[s_ ]|bit\s*7|passed|failed|not_testable|model[_ -]?name|"
    rb"ai[_ -]?(?:review|verdict)|test[_ -]?result|synthetic_leak|gs://|https?://",
    re.IGNORECASE,
)
# Derived from cat1/tables.py:188 FORBIDDEN plus "double-blind" from AGENTS.md Wording table.
AGENTS_FORBIDDEN_WORDS = re.compile(tables.FORBIDDEN.pattern + r"|\bdouble[- ]blind\b", re.IGNORECASE)
# technical: standard PNG file signature and chunk allowlist matching tests/test_review_kit.py:231,241; cannot alter science results.
PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
PNG_ALLOWED_CHUNKS = frozenset({b"IHDR", b"pHYs", b"IDAT", b"IEND"})
# Rule 28: minimum distinct marked scans for Tier A from GOAL_1.md item 4 and cat1/tiers.py:921.
MIN_TIER_A_SCANS = 2
BACKUP_ERROR_LISTS = ("missing", "extra", "size_differences", "hash_differences", "errors")
# Rule 28: GOAL_1.md item 1 ("unter v1_release/backup/ im Cloud-Speicher") with tools/run_class.py:25 BUCKET
# and tools/backup_upload.py:31 BUCKET.
BACKUP_PREFIX = f"{run_class.BUCKET}/v1_release/backup/"
# technical: required keys and ISO-8601 date/time shape for manual criterion receipts; cannot alter science results.
MANUAL_RECEIPT_FIELDS = ("item", "checker", "time", "evidence_path")
RECEIPT_TIME_RE = re.compile(r"\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?")

# Criteria in GOAL_1.md items 1 to 8 without a mechanical check stay NOT_YET until a receipt is supplied.
MANUAL_CRITERIA: tuple[tuple[str, int, str], ...] = (
    ("ITEM1_OLD_DOIS", 1, "local list of remaining old DOI occurrences verified (GOAL_1 item 1)"),
    ("ITEM1_CHAT_SCAN", 1, "folder 03 secret scan passed before backup inclusion (GOAL_1 item 1)"),
    ("ITEM2_PROMPTS_GLOSSARY", 2, "prompts included, glossary finished, AI-name filters removed on branch with secret filters intact (GOAL_1 item 2)"),
    ("ITEM3_PHASE2_PROVENANCE", 3, "Phase 2 data-source precedence and remaining Phase 2 items completed (GOAL_1 item 3)"),
    ("ITEM4_NODET_DISCLOSED", 4, "11,221 stars without detector hits disclosed as not processed (GOAL_1 item 4)"),
    ("ITEM5_FROZEN_THRESHOLDS", 5, "artefact test thresholds frozen in writing before candidate evaluation (GOAL_1 item 5)"),
    ("ITEM6_EVAL_SCRIPT", 6, "review evaluation script tested only on marked test data and no measured error rate claimed (GOAL_1 item 6)"),
    ("ITEM7_REBUILD_CLEANUP", 7, "single-command cloud rebuild and ATLAS/SIMBAD closing run done, zero VMs or disks left, AGENTS.md reviews passed (GOAL_1 item 7)"),
    ("ITEM8_STATUS_PLAN", 8, "STATUS.md at most two pages with open items and owner actions, only checked items ticked in plan (GOAL_1 item 8)"),
)
MECHANICAL_ITEM_MAP: dict[str, int] = {
    "BACKUP": 1, "SCOPE": 2, "T12": 2, "WORDS": 2, "T13": 3, "TIERS": 4, "ART": 5, "KIT": 6, "NUM": 8,
}
GOAL_1_ITEM_MAP: dict[str, int] = {**MECHANICAL_ITEM_MAP, **{cid: item for cid, item, _ in MANUAL_CRITERIA}}


@dataclass(frozen=True)
class CheckResult:
    check_id: str
    status: str
    reason: str

    def format_line(self) -> str:
        return f"CHECK {self.check_id} {self.status} {self.reason}"


def _regular_file(path: Path) -> bool:
    return not path.is_symlink() and path.is_file()


def _verify_manifest_file(run_dir: Path, manifest: dict, rel_path: str) -> Path:
    entry = manifest["files"].get(rel_path)
    if entry is None:
        raise ValueError(f"run_manifest.json missing files entry for {rel_path}")
    with backup_manifest.open_regular(run_dir, rel_path) as stream:
        digest, size = backup_manifest.digest_file(stream)
    if size != entry["bytes"] or digest != entry["sha256"]:
        raise ValueError(
            f"{rel_path}: manifest mismatch (bytes={size} expected={entry['bytes']}, "
            f"sha256={digest[:12]} expected={entry['sha256'][:12]})"
        )
    return run_dir / rel_path


def _read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    if not _regular_file(path):
        raise FileNotFoundError(f"missing {path}")
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        fields = list(reader.fieldnames or [])
        if not fields or len(set(fields)) != len(fields):
            raise ValueError(f"{path.name}: empty or duplicate CSV header")
        rows = list(reader)
    if any(None in row or None in row.values() for row in rows):
        raise ValueError(f"{path.name}: malformed CSV row width")
    return fields, rows


def _read_verified_csv(run_dir: Path, manifest: dict, rel_path: str) -> tuple[Path, list[str], list[dict[str, str]]]:
    path = _verify_manifest_file(run_dir, manifest, rel_path)
    fields, rows = _read_csv(path)
    return path, fields, rows


def _int_or_str_arrow(dtype: pa.DataType) -> bool:
    return pa.types.is_int64(dtype) or pa.types.is_string(dtype) or pa.types.is_large_string(dtype)


def _parse_int(raw: str, label: str) -> int:
    s = raw.strip() if isinstance(raw, str) else ""
    if not re.fullmatch(r"0|[1-9][0-9]*", s):
        raise ValueError(f"invalid integer {label}={raw!r}")
    return int(s)


def _parse_float(raw: str, label: str) -> float:
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"invalid float {label}={raw!r}") from exc
    if not math.isfinite(val):
        raise ValueError(f"non-finite {label}={raw!r}")
    return val


def _load_run_list(run_dir: Path, run_list: Path | None) -> dza_runlist.RunList:
    if run_list is not None:
        return dza_runlist.read(run_list)
    for parent in (run_dir, run_dir / "candidates"):
        for name in sorted(dza_runlist.RUNLIST_NAMES):
            cand = parent / name
            if _regular_file(cand):
                return dza_runlist.read(cand)
    raise FileNotFoundError("missing frozen release run list (pass --run-list)")


def _read_sources_n_marked(run_dir: Path, manifest: dict | None) -> dict[str, int]:
    rel = "events/sources.parquet"
    path = _verify_manifest_file(run_dir, manifest, rel) if manifest is not None else run_dir / rel
    if not _regular_file(path):
        raise FileNotFoundError(f"missing {path}")
    s_schema = pq.read_schema(path)
    if "source_id" not in s_schema.names or not _int_or_str_arrow(s_schema.field("source_id").type):
        raise ValueError(f"{path}: source_id must be int64 or string")
    if "n_marked" not in s_schema.names or not pa.types.is_integer(s_schema.field("n_marked").type):
        raise ValueError(f"{path}: n_marked must be integer")
    counts: dict[str, int] = {}
    for row in pq.read_table(path, columns=["source_id", "n_marked"]).to_pylist():
        sid = ai_review.source_id(row["source_id"])
        n = row["n_marked"]
        if sid in counts or n is None or isinstance(n, bool) or int(n) < 0:
            raise ValueError(f"{path}: duplicate source_id or invalid n_marked for {sid}")
        counts[sid] = int(n)
    return counts


def _require_run_list_sources(run_dir: Path, manifest: dict, rl: dza_runlist.RunList) -> dict[str, int]:
    sources = _read_sources_n_marked(run_dir, manifest)
    expected = {str(sid) for sid in rl.strata}
    if sources.keys() != expected:
        miss, extra = len(expected - sources.keys()), len(sources.keys() - expected)
        raise ValueError(
            f"events/sources.parquet sources={len(sources)} != run_list={len(expected)} (missing={miss} extra={extra})"
        )
    return sources


def check_backup(receipt_path: Path | None) -> CheckResult:
    if receipt_path is None:
        return CheckResult("BACKUP", NOT_YET, "no --backup-receipt provided (receipts=0)")
    if not _regular_file(receipt_path):
        return CheckResult("BACKUP", FAIL, f"missing backup receipt {receipt_path} (receipts=0)")
    try:
        data = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return CheckResult("BACKUP", FAIL, f"{receipt_path}: invalid JSON ({exc})")
    if not isinstance(data, dict):
        return CheckResult("BACKUP", FAIL, f"{receipt_path}: receipt must be a JSON object")
    status, prefix = data.get("status"), data.get("prefix")
    archives, m_files, members = data.get("archives"), data.get("manifest_files"), data.get("members")
    bad = {k: len(data[k]) for k in BACKUP_ERROR_LISTS if not isinstance(data.get(k), list) or len(data[k]) > 0}
    try:
        norm_prefix = backup_upload.release_prefix(prefix) if isinstance(prefix, str) else ""
    except ValueError:
        norm_prefix = ""
    if (status != "OK" or not norm_prefix.startswith(BACKUP_PREFIX)
            or type(archives) is not int or archives <= 0 or type(m_files) is not int or m_files <= 0
            or type(members) is not int or members != m_files or bad):
        return CheckResult(
            "BACKUP", FAIL,
            f"{receipt_path}: status={status!r} prefix={prefix!r} manifest_files={m_files} members={members} archives={archives} errors={bad}",
        )
    return CheckResult(
        "BACKUP", PASS,
        f"{receipt_path}: status=OK prefix={norm_prefix} manifest_files={m_files} members={members} archives={archives}",
    )


def check_scope(run_dir: Path, run_list: Path | None = None, *, manifest: dict | None = None,
                rl: dza_runlist.RunList | None = None) -> CheckResult:
    errors: list[str] = []
    m = manifest
    if m is None:
        try:
            m = require_release_manifest(run_dir)
        except (OSError, ValueError) as exc:
            errors.append(str(exc))
    if rl is None:
        try:
            rl = _load_run_list(run_dir, run_list)
        except (OSError, ValueError, pa.ArrowInvalid) as exc:
            errors.append(str(exc))
    sources: dict[str, int] | None = None
    if rl is not None:
        try:
            sources = _read_sources_n_marked(run_dir, m)
            expected = {str(sid) for sid in rl.strata}
            if sources.keys() != expected:
                miss, extra = len(expected - sources.keys()), len(sources.keys() - expected)
                errors.append(
                    f"events/sources.parquet sources={len(sources)} != run_list={len(expected)} "
                    f"(missing={miss} extra={extra})"
                )
        except (OSError, ValueError, pa.ArrowInvalid) as exc:
            errors.append(str(exc))
    if errors:
        return CheckResult("SCOPE", FAIL, f"{run_dir}: {'; '.join(errors)}")
    return CheckResult(
        "SCOPE", PASS,
        f"{run_dir}: run_class=RELEASE sources={len(sources)}/{len(rl.strata)} fixed={len(rl.candidates)} run_list_sha256={rl.sha256[:12]}",
    )


def check_t13(run_dir: Path, run_list: Path | None = None, *, manifest: dict | None = None,
              rl: dza_runlist.RunList | None = None) -> CheckResult:
    t13_rel, marked_rel = f"tables/{tables.TRANSITS}", "events/marked.parquet"
    t13_path = run_dir / t13_rel
    try:
        m = manifest if manifest is not None else require_release_manifest(run_dir)
        rl_obj = rl if rl is not None else _load_run_list(run_dir, run_list)
        t13_path, fields, rows = _read_verified_csv(run_dir, m, t13_rel)
        marked_path = _verify_manifest_file(run_dir, m, marked_rel)
        sources = _require_run_list_sources(run_dir, m, rl_obj)
        if miss := [c for c in T13_REQUIRED_COLS if c not in fields]:
            return CheckResult("T13", FAIL, f"{t13_path}: missing required columns {miss}")
        if bad_t := [c for c in fields if "time" in c.lower() and TIME_COL_TOKEN not in c]:
            return CheckResult("T13", FAIL, f"{t13_path}: time columns lack scale/offset ({cfg.TIME_SCALE}): {bad_t}")
        m_schema = pq.read_schema(marked_path)
        for col in ("source_id", "transit_id"):
            if col not in m_schema.names or not _int_or_str_arrow(m_schema.field(col).type):
                return CheckResult("T13", FAIL, f"{marked_path}: {col} must be int64 or string")
        m_pairs, m_counts = set(), Counter()
        for r in pq.read_table(marked_path, columns=["source_id", "transit_id"]).to_pylist():
            sid, tid = ai_review.source_id(r["source_id"]), ai_review.source_id(r["transit_id"])
            m_pairs.add((sid, tid))
            m_counts[sid] += 1
        if not rows or not m_pairs:
            return CheckResult("T13", FAIL, f"{t13_path}: empty transits (t13_rows={len(rows)} marked_rows={len(m_pairs)})")
        t_pairs, t_counts = set(), Counter()
        for idx, row in enumerate(rows, 1):
            sid, tid = ai_review.source_id(row["source_id"]), ai_review.source_id(row["transit_id"])
            if not row["origin"].strip():
                return CheckResult("T13", FAIL, f"{t13_path} row {idx}: empty origin source column")
            if (sid, tid) in t_pairs:
                return CheckResult("T13", FAIL, f"{t13_path} row {idx}: duplicate (source_id, transit_id)={(sid, tid)}")
            t_pairs.add((sid, tid))
            t_counts[sid] += 1
        if t_counts != m_counts or t_pairs != m_pairs:
            return CheckResult("T13", FAIL, f"{t13_path} vs {marked_path}: mismatch (t13_rows={len(rows)} marked_rows={len(m_pairs)} t13_sources={len(t_counts)} marked_sources={len(m_counts)})")
        s_counts = {sid: n for sid, n in sources.items() if n > 0}
        if dict(t_counts) != s_counts:
            return CheckResult("T13", FAIL, f"{t13_path} vs events/sources.parquet: per-source n_marked mismatch (t13={len(t_counts)} sources={len(s_counts)})")
    except (OSError, ValueError, TypeError, csv.Error, pa.ArrowInvalid) as exc:
        return CheckResult("T13", FAIL, f"{t13_path}: {exc}")
    return CheckResult("T13", PASS, f"{t13_path}: rows={len(rows)} marked_sources={len(t_counts)} run_list_sources={len(sources)} scale={cfg.TIME_SCALE}")


def _validate_t12_rows(fields: list[str], rows: list[dict[str, str]], label: Path) -> Counter:
    if miss := [c for c in ai_review.CSV_FIELDS if c not in fields]:
        raise ValueError(f"{label}: missing required columns {miss}")
    if not rows:
        raise ValueError(f"{label}: 0 rows")
    pass_counts: Counter = Counter()
    for idx, row in enumerate(rows, 1):
        ai_review.source_id(row["gaia_dr4_source_id"])
        for p in ai_review.OLD_VERDICT:
            for val_f, ev_f in T12_EVIDENCE_PAIRS:
                ev = row[f"{p}_{ev_f}"]
                if ev not in ai_review.EVIDENCE or (row[f"{p}_{val_f}"].strip() and ev == "none"):
                    raise ValueError(f"{label} row {idx}: invalid provenance {p}_{ev_f}={ev!r}")
            raw_reason = row[f"{p}_missing_reason"].strip()
            if not raw_reason:
                raise ValueError(f"{label} row {idx}: empty {p}_missing_reason")
            reasons = {}
            if raw_reason != "none":
                for part in raw_reason.split("|"):
                    k, sep, v = part.partition("=")
                    if not sep or not k.strip() or not v.strip():
                        raise ValueError(f"{label} row {idx}: malformed {p}_missing_reason {part!r}")
                    reasons[k.strip()] = v.strip()
            for f in T12_DISCLOSURE_FIELDS:
                if not row[f"{p}_{f}"].strip() and f not in reasons:
                    raise ValueError(f"{label} row {idx}: empty {p}_{f} lacks reason")
            expected_cfg = ai_review.EXPECTED_SETTINGS[p]
            model_v, effort_v = row[f"{p}_reviewer_model"].strip(), row[f"{p}_reviewer_effort"].strip()
            if model_v and model_v != expected_cfg["reviewer_model"]:
                raise ValueError(f"{label} row {idx}: unexpected {p}_reviewer_model={model_v!r} (expected {expected_cfg['reviewer_model']!r})")
            if effort_v and effort_v != expected_cfg["reviewer_effort"]:
                raise ValueError(f"{label} row {idx}: unexpected {p}_reviewer_effort={effort_v!r} (expected {expected_cfg['reviewer_effort']!r})")
            if model_v and effort_v:
                pass_counts[p] += 1
    if pass_counts["primary"] == 0 or pass_counts["secondary"] == 0:
        raise ValueError(f"{label}: expected both primary and secondary passes populated (primary={pass_counts['primary']} secondary={pass_counts['secondary']})")
    return pass_counts


def check_t12(run_dir: Path, *, manifest: dict | None = None) -> CheckResult:
    t12_rel = "ai_review/12_ai_review_v1.csv"
    t12_path = run_dir / t12_rel
    try:
        m = manifest if manifest is not None else require_release_manifest(run_dir)
        t12_path, fields, rows = _read_verified_csv(run_dir, m, t12_rel)
        pass_counts = _validate_t12_rows(fields, rows, t12_path)
    except (OSError, ValueError, csv.Error) as exc:
        return CheckResult("T12", FAIL, f"{t12_path}: {exc}")
    return CheckResult("T12", PASS, f"{t12_path}: rows={len(rows)} primary={pass_counts['primary']} secondary={pass_counts['secondary']}")


def _load_verified_calibration(run_dir: Path, manifest: dict):
    pin_p, rec_p = run_dir / calibration_receipt.CALIBRATION_PIN, run_dir / calibration_receipt.CALIBRATION_RECEIPT
    if not _regular_file(pin_p):
        raise FileNotFoundError(f"{pin_p}: missing calibration pin")
    if not _regular_file(rec_p):
        raise FileNotFoundError(f"{rec_p}: missing calibration receipt")
    _verify_manifest_file(run_dir, manifest, calibration_receipt.CALIBRATION_PIN.as_posix())
    verified_rec = _verify_manifest_file(run_dir, manifest, calibration_receipt.CALIBRATION_RECEIPT.as_posix())
    cal, digest = calibration_receipt.read_calibration(run_dir)
    calibration_receipt.require_class_calibration(cal, digest)
    scope.require_g_edges(json.loads(verified_rec.read_text(encoding="utf-8")))
    return cal


def check_tiers(run_dir: Path, run_list: Path | None = None, *, manifest: dict | None = None,
                rl: dza_runlist.RunList | None = None) -> CheckResult:
    c_rel, t13_rel = f"tables/{tables.CANDIDATES}", f"tables/{tables.TRANSITS}"
    c_path = run_dir / c_rel
    req = ("source_id", "candidate_class", "single_scan_event", "n_distinct_scans",
           "phot_g_mean_mag", "time_cluster_result", "af_coherence_result", "bp_rp_result")
    try:
        m = manifest if manifest is not None else require_release_manifest(run_dir)
        rl_obj = rl if rl is not None else _load_run_list(run_dir, run_list)
        expected_all = {str(sid) for sid in rl_obj.strata}
        expected_fixed = {str(sid) for sid in rl_obj.candidates}
        _load_verified_calibration(run_dir, m)
        tiers_path = _verify_manifest_file(run_dir, m, "tiers/tiers.parquet")
        _verify_manifest_file(run_dir, m, "tiers/SHA256SUMS")
        tier_rows = tiers.read_verified_classes(tiers_path, data_root=run_dir, fixed_only=False)
        tiers_by_sid = {str(r["source_id"]): r for r in tier_rows}
        if tiers_by_sid.keys() != expected_all:
            return CheckResult("TIERS", FAIL, f"{tiers_path}: sources={len(tiers_by_sid)} != run_list={len(expected_all)}")
        fixed_in_tiers = {sid for sid, r in tiers_by_sid.items() if r.get("in_fixed") is True}
        if fixed_in_tiers != expected_fixed:
            return CheckResult("TIERS", FAIL, f"{tiers_path}: in_fixed={len(fixed_in_tiers)} != run_list_fixed={len(expected_fixed)}")
        for sid, r in tiers_by_sid.items():
            t_cls, t_scans = r["candidate_class"], r.get("n_distinct_scans")
            if t_scans == 1:
                if t_cls in SINGLE_EVENT_FORBIDDEN_CLASSES:
                    return CheckResult("TIERS", FAIL, f"{tiers_path}: single-scan source {sid} has class {t_cls}")
                if r.get("event_sign") == "dip" and not r.get("claim_sign_disagreement") and t_cls != "SINGLE_EVENT_UNCONFIRMED":
                    return CheckResult("TIERS", FAIL, f"{tiers_path}: single-scan dip {sid} must be SINGLE_EVENT_UNCONFIRMED, got {t_cls}")
            if t_cls == "SINGLE_EVENT_UNCONFIRMED" and t_scans != 1:
                return CheckResult("TIERS", FAIL, f"{tiers_path}: SINGLE_EVENT_UNCONFIRMED source {sid} has n_distinct_scans={t_scans}")
        expected_t01 = expected_fixed | {
            sid for sid, r in tiers_by_sid.items()
            if sid not in expected_fixed and r["candidate_class"] in TABLE01_NON_FIXED_CLASSES
        }
        c_path, c_fields, c_rows = _read_verified_csv(run_dir, m, c_rel)
        if miss := [c for c in req if c not in c_fields]:
            return CheckResult("TIERS", FAIL, f"{c_path}: missing required columns {miss}")
        if not c_rows:
            return CheckResult("TIERS", FAIL, f"{c_path}: 0 rows")
        t13_path, t13_fields, t13_rows = _read_verified_csv(run_dir, m, t13_rel)
        if "source_id" not in t13_fields or G_TIME_COL not in t13_fields:
            return CheckResult("TIERS", FAIL, f"{t13_path}: missing source_id or {G_TIME_COL}")
        times_by_sid: dict[str, list[float]] = defaultdict(list)
        for r in t13_rows:
            sid = ai_review.source_id(r["source_id"])
            if r[G_TIME_COL].strip():
                times_by_sid[sid].append(_parse_float(r[G_TIME_COL], G_TIME_COL))
        t01_sids: set[str] = set()
        tier_a_n = outside_g_n = 0
        for idx, row in enumerate(c_rows, 1):
            sid, cls = ai_review.source_id(row["source_id"]), row["candidate_class"]
            if sid in t01_sids:
                return CheckResult("TIERS", FAIL, f"{c_path} row {idx}: duplicate source_id={sid}")
            t01_sids.add(sid)
            if cls not in cfg.CLASSES:
                return CheckResult("TIERS", FAIL, f"{c_path} row {idx}: unknown candidate_class={cls!r}")
            if sid not in tiers_by_sid or tiers_by_sid[sid]["candidate_class"] != cls:
                return CheckResult("TIERS", FAIL, f"{c_path} row {idx}: source {sid} class={cls!r} mismatches tiers/tiers.parquet")
            raw_n, raw_single = row["n_distinct_scans"].strip(), row["single_scan_event"].strip()
            if not raw_n:
                if cls in SINGLE_EVENT_FORBIDDEN_CLASSES or cls == "SINGLE_EVENT_UNCONFIRMED" or raw_single or row.get("in_fixed", "True") != "False" or not row.get("event_missing_reason", "").strip():
                    return CheckResult("TIERS", FAIL, f"{c_path} row {idx}: missing n_distinct_scans for {sid}")
                n_scans = 0
            else:
                n_scans = _parse_int(raw_n, "n_distinct_scans")
                expected_single = "" if n_scans == 0 else ("True" if n_scans == 1 else "False")
                if raw_single != expected_single:
                    return CheckResult("TIERS", FAIL, f"{c_path} row {idx}: single_scan_event={raw_single!r} conflicts with n_distinct_scans={n_scans}")
            t_list = sorted(times_by_sid.get(sid, ()))
            recomp = max(tier_evidence.scan_indices(t_list), default=0) if t_list else 0
            if (n_scans == 1 or (t_list and recomp == 1)) and cls in SINGLE_EVENT_FORBIDDEN_CLASSES:
                return CheckResult("TIERS", FAIL, f"{c_path} row {idx}: single-scan source {sid} (scans={n_scans} recomputed={recomp}) cannot be {cls}")
            if cls == "SINGLE_EVENT_UNCONFIRMED" and n_scans != 1:
                return CheckResult("TIERS", FAIL, f"{c_path} row {idx}: SINGLE_EVENT_UNCONFIRMED source {sid} has scans={n_scans}")
            raw_g = row["phot_g_mean_mag"].strip()
            g_mag = _parse_float(raw_g, "phot_g_mean_mag") if raw_g else None
            if g_mag is None or not scope.in_design_range(g_mag):
                outside_g_n += 1
                if (cls in cfg.TIER_A_CLASSES
                        or row["time_cluster_result"] not in (cfg.NOT_CALIBRATED, cfg.FAILED)
                        or row["bp_rp_result"] not in (cfg.NOT_CALIBRATED, cfg.FAILED)
                        or row["af_coherence_result"] == cfg.PASSED):
                    return CheckResult("TIERS", FAIL, f"{c_path} row {idx}: phot_g_mean_mag={g_mag} outside {scope.CALIBRATION_G_EDGES} not marked {cfg.NOT_CALIBRATED} for {sid}")
            if cls in cfg.TIER_A_CLASSES:
                tier_a_n += 1
                if n_scans < MIN_TIER_A_SCANS or recomp < MIN_TIER_A_SCANS:
                    return CheckResult("TIERS", FAIL, f"{c_path} row {idx}: Tier A source {sid} has scans={n_scans} recomputed={recomp} < {MIN_TIER_A_SCANS}")
        if t01_sids != expected_t01:
            miss, extra = len(expected_t01 - t01_sids), len(t01_sids - expected_t01)
            return CheckResult("TIERS", FAIL, f"{c_path}: Table 01 population mismatch vs S2=(b) fixed+TierA/B (actual={len(t01_sids)} expected={len(expected_t01)} missing={miss} extra={extra})")
    except (OSError, ValueError, csv.Error, pa.ArrowInvalid) as exc:
        return CheckResult("TIERS", FAIL, f"{c_path}: {exc}")
    return CheckResult("TIERS", PASS, f"{c_path}: rows={len(c_rows)} tiers={len(tier_rows)} tier_a={tier_a_n} outside_g={outside_g_n} g_edges={scope.CALIBRATION_G_EDGES}")


def check_art(run_dir: Path, run_list: Path | None = None, *, manifest: dict | None = None,
              rl: dza_runlist.RunList | None = None) -> CheckResult:
    a_rel = f"tables/{tables.TESTS}"
    a_path = run_dir / a_rel
    try:
        m = manifest if manifest is not None else require_release_manifest(run_dir)
        rl_obj = rl if rl is not None else _load_run_list(run_dir, run_list)
        cal = _load_verified_calibration(run_dir, m)
        sources = _require_run_list_sources(run_dir, m, rl_obj)
        expected_ids = set(sources)
        a_path, a_fields, a_rows = _read_verified_csv(run_dir, m, a_rel)
        if miss := [c for c in calibration_receipt.TEST_FIELDS if c not in a_fields]:
            return CheckResult("ART", FAIL, f"{a_path}: missing required columns {miss}")
        seen: dict[str, set[int]] = defaultdict(set)
        for idx, row in enumerate(a_rows, 1):
            sid, num = ai_review.source_id(row["source_id"]), _parse_int(row["test_number"], "test_number")
            if not 1 <= num <= len(calibration_receipt.TEST_NAMES) or row["test_name"] != calibration_receipt.TEST_NAMES[num - 1]:
                return CheckResult("ART", FAIL, f"{a_path} row {idx}: invalid test ({num}, {row['test_name']!r})")
            res = row["result"]
            if not scope.valid_test_result(num, res, cal):
                return CheckResult("ART", FAIL, f"{a_path} row {idx}: invalid result={res!r} for test {num}")
            if res in (cfg.NOT_TESTABLE, cfg.NOT_CALIBRATED) and not row["reason"].strip():
                return CheckResult("ART", FAIL, f"{a_path} row {idx}: {res} without reason for {sid} test {num}")
            if num in seen[sid]:
                return CheckResult("ART", FAIL, f"{a_path} row {idx}: duplicate test {num} for {sid}")
            seen[sid].add(num)
    except (OSError, ValueError, csv.Error, pa.ArrowInvalid) as exc:
        return CheckResult("ART", FAIL, f"{exc}")
    if extra := sorted(seen.keys() - expected_ids):
        return CheckResult("ART", FAIL, f"{a_path}: {len(extra)} unexpected sources outside run list (first={extra[0]})")
    expected_nums = set(range(1, len(calibration_receipt.TEST_NAMES) + 1))
    if incomplete := [sid for sid in sorted(expected_ids) if seen.get(sid) != expected_nums]:
        return CheckResult("ART", FAIL, f"{a_path}: {len(incomplete)}/{len(expected_ids)} run-list sources lack all {len(expected_nums)} tests (first={incomplete[0]})")
    return CheckResult("ART", PASS, f"{a_path}: sources={len(expected_ids)} test_rows={len(a_rows)}")


def _png_blobs(raw: bytes, name: str) -> list[bytes]:
    if not raw.startswith(PNG_SIGNATURE):
        raise ValueError(f"{name}: invalid PNG signature")
    offset, kinds, blobs = len(PNG_SIGNATURE), [], [raw]
    while offset < len(raw):
        if offset + 12 > len(raw):
            raise ValueError(f"{name}: truncated PNG chunk")
        size, kind = struct.unpack_from(">I4s", raw, offset)
        end = offset + 12 + size
        if end > len(raw):
            raise ValueError(f"{name}: truncated PNG payload")
        kinds.append(kind)
        blobs.extend((kind, raw[offset + 8:offset + 8 + size]))
        offset = end
    if not kinds or kinds[0] != b"IHDR" or kinds[-1] != b"IEND" or not set(kinds) <= PNG_ALLOWED_CHUNKS:
        raise ValueError(f"{name}: disallowed PNG chunks {kinds}")
    return blobs


def _read_shortlist_ids(run_dir: Path, manifest: dict, short_list: Path | None) -> set[int]:
    if short_list is not None:
        sl_path = short_list
        if not _regular_file(sl_path):
            raise FileNotFoundError(f"missing short-list file {sl_path}")
        try:
            rel = sl_path.resolve().relative_to(run_dir.resolve()).as_posix()
        except ValueError:
            rel = None
        if rel is not None:
            _verify_manifest_file(run_dir, manifest, rel)
    elif _regular_file(run_dir / "short-list.parquet"):
        sl_path = _verify_manifest_file(run_dir, manifest, "short-list.parquet")
    elif _regular_file(run_dir / "novelty_dr4/manifest.json"):
        return set(review_kit.select_shortlist(run_dir))
    else:
        raise FileNotFoundError("missing short-list reference (pass --short-list or provide short-list.parquet)")
    schema = pq.read_schema(sl_path)
    if "source_id" not in schema.names or not _int_or_str_arrow(schema.field("source_id").type):
        raise ValueError(f"{sl_path}: source_id must be int64 or string")
    ids: list[int] = [int(ai_review.source_id(r["source_id"])) for r in pq.read_table(sl_path, columns=["source_id"]).to_pylist()]
    if not ids or len(set(ids)) != len(ids):
        raise ValueError(f"{sl_path}: empty or duplicate short-list source IDs")
    return set(ids)


def check_kit(run_dir: Path, run_list: Path | None = None, short_list: Path | None = None, *,
              manifest: dict | None = None, rl: dza_runlist.RunList | None = None) -> CheckResult:
    kit_dir, key_path = run_dir / "kit", run_dir / "kit_key" / "key.json"
    if without_kit := release_chain.no_kit_state(run_dir):
        # Owner decision KITSPAETER (a): stage 1 ends without the kit. It stays open here and never counts as passed.
        kit = without_kit[0]
        return CheckResult("KIT", NOT_YET, f"review kit deferred, {kit['reason']}: missing tables "
                           f"{kit['missing_tables']}, reduced classifier {kit['classifier_reduced']}")
    if kit_dir.is_symlink() or not kit_dir.is_dir():
        return CheckResult("KIT", FAIL, f"missing blind kit directory {kit_dir}")
    if not _regular_file(key_path):
        return CheckResult("KIT", FAIL, f"missing blind kit key {key_path}")
    try:
        m = manifest if manifest is not None else require_release_manifest(run_dir)
        rl_obj = rl if rl is not None else _load_run_list(run_dir, run_list)
        _verify_manifest_file(run_dir, m, "kit_key/key.json")
        key = json.loads(key_path.read_text(encoding="utf-8"))
        if not isinstance(key, dict) or not {"seed", "mapping", "kit_sha256", "population_size"} <= set(key):
            return CheckResult("KIT", FAIL, f"{key_path}: missing required key fields")
        seed, mapping = review_kit.parse_seed(str(key["seed"])), key["mapping"]
        if not isinstance(mapping, list) or not mapping:
            return CheckResult("KIT", FAIL, f"{key_path}: empty or invalid mapping")
        codes = [row["code"] for row in mapping]
        sids = [int(ai_review.source_id(row["source_id"])) for row in mapping]
        population = sorted(set(sids))
        if len(population) != len(sids) or len(set(codes)) != len(codes) or key["population_size"] != len(population):
            return CheckResult("KIT", FAIL, f"{key_path}: duplicate codes/sources or population_size mismatch")
        if review_kit.mapping_for(review_kit.shuffled(population, seed)) != mapping:
            return CheckResult("KIT", FAIL, f"{key_path}: mapping order does not match recorded seed")
        shortlist_ids = _read_shortlist_ids(run_dir, m, short_list)
        if set(sids) != shortlist_ids:
            return CheckResult("KIT", FAIL, f"{key_path}: kit source IDs ({len(sids)}) != short-list IDs ({len(shortlist_ids)})")
        if not set(sids) <= set(rl_obj.strata):
            return CheckResult("KIT", FAIL, f"{key_path}: kit contains source IDs outside frozen run list")
        tiers_path = _verify_manifest_file(run_dir, m, "tiers/tiers.parquet")
        _verify_manifest_file(run_dir, m, "tiers/SHA256SUMS")
        tier_rows = tiers.read_verified_classes(tiers_path, data_root=run_dir, fixed_only=False)
        tiers_by_sid = {int(r["source_id"]): r for r in tier_rows}
        for sid in sorted(set(sids) | shortlist_ids):
            if sid not in tiers_by_sid:
                return CheckResult("KIT", FAIL, f"{key_path}: source {sid} missing from verified {tiers_path}")
            row = tiers_by_sid[sid]
            shortlist_scope.validate_origin_flags(row, "tiers/tiers.parquet")
            if not row["in_fixed"] and (
                row["candidate_class"] not in KIT_NON_FIXED_CLASSES
                or not shortlist_scope.is_verified_non_fixed_tier_a(row)
            ):
                return CheckResult(
                    "KIT", FAIL,
                    f"{key_path}: non-fixed source {sid} class={row['candidate_class']!r} outside {KIT_NON_FIXED_CLASSES}",
                )
        hashes = key["kit_sha256"]
        expected = set(review_kit.KIT_SUPPORT) | {f"{c}.png" for c in codes}
        if not isinstance(hashes, dict) or hashes.keys() != expected or {p.name for p in kit_dir.iterdir()} != expected:
            return CheckResult("KIT", FAIL, f"{kit_dir}: kit file set or hash manifest mismatch (expected={len(expected)})")
        cohorts = tuple(sorted({v.encode("ascii") for v in ai_review.COHORTS.values()}))
        secrets_bytes = (str(seed).encode("ascii"), *(t for sid in sids for t in (str(sid).encode("ascii"), sid.to_bytes(8, "little"), sid.to_bytes(8, "big"))))
        for name in sorted(expected):
            path = _verify_manifest_file(run_dir, m, f"kit/{name}")
            if review_kit.sha256_file(path) != hashes[name]:
                return CheckResult("KIT", FAIL, f"{path}: key.json SHA-256 mismatch")
            raw = path.read_bytes()
            for blob in [name.encode("utf-8"), *(_png_blobs(raw, name) if path.suffix == ".png" else [raw])]:
                if m_leak := KIT_LEAKS.search(blob):
                    return CheckResult("KIT", FAIL, f"{path}: forbidden kit term {m_leak.group(0)!r}")
                low = blob.lower()
                if bad_c := next((c for c in cohorts if c in low), None):
                    return CheckResult("KIT", FAIL, f"{path}: forbidden cohort name {bad_c!r}")
                if any(tok in blob for tok in secrets_bytes):
                    return CheckResult("KIT", FAIL, f"{path}: private seed or source_id leaked in kit")
        with (kit_dir / "answers.csv").open(encoding="utf-8", newline="") as stream:
            ans_rows = list(csv.reader(stream, strict=True))
        if ans_rows != [list(review_kit.ANSWER_FIELDS), *([c, *[""] * (len(review_kit.ANSWER_FIELDS) - 1)] for c in codes)]:
            return CheckResult("KIT", FAIL, f"{kit_dir / 'answers.csv'}: answer sheet not blank or code order mismatches")
        protocol_text = (kit_dir / "protocol.html").read_text(encoding="utf-8").lower()
        if miss_cats := [cat for cat in review_kit.CATEGORIES if cat not in protocol_text]:
            return CheckResult("KIT", FAIL, f"{kit_dir / 'protocol.html'}: missing fixed review categories {miss_cats}")
    except (OSError, ValueError, KeyError, TypeError, csv.Error, pa.ArrowInvalid) as exc:
        return CheckResult("KIT", FAIL, f"{kit_dir}: {exc}")
    return CheckResult("KIT", PASS, f"{kit_dir}: panels={len(codes)} shortlist={len(shortlist_ids)} files={len(expected)} seed_verified=true")


def _prose_paths(run_dir: Path, status: Path | None, readme: Path | None, registry: Path | None):
    return (status or run_dir / "STATUS.md", readme or run_dir / "README.md", registry or run_dir / "numbers_registry.json")


def check_num(run_dir: Path, status: Path | None, readme: Path | None, registry: Path | None) -> CheckResult:
    status_p, readme_p, reg_p = _prose_paths(run_dir, status, readme, registry)
    if missing := [str(p) for p in (status_p, readme_p, reg_p) if not _regular_file(p)]:
        return CheckResult("NUM", FAIL, f"missing prose/registry file(s): {', '.join(missing)} (missing={len(missing)})")
    try:
        keys, claims = render_numbers.verify(run_dir, reg_p, [status_p, readme_p])
    except (OSError, ValueError, RuntimeError) as exc:
        return CheckResult("NUM", FAIL, f"render_numbers verify failed: {exc}")
    return CheckResult("NUM", PASS, f"verified keys={keys} claims={claims} files=2 ({status_p.name}, {readme_p.name})")


def check_words(run_dir: Path, status: Path | None, readme: Path | None, *, manifest: dict | None = None) -> CheckResult:
    status_p, readme_p, _ = _prose_paths(run_dir, status, readme, None)
    if missing := [str(p) for p in (status_p, readme_p) if not _regular_file(p)]:
        return CheckResult("WORDS", FAIL, f"missing released text file(s): {', '.join(missing)} (missing={len(missing)})")
    scanned = 0
    try:
        m = manifest if manifest is not None else require_release_manifest(run_dir)
        for path in (status_p, readme_p):
            scanned += 1
            if hits := AGENTS_FORBIDDEN_WORDS.findall(path.read_text(encoding="utf-8")):
                return CheckResult("WORDS", FAIL, f"{path}: forbidden wording hits={len(hits)} first={hits[0]!r}")
        for name in (tables.CANDIDATES, tables.PERIODS, tables.TRANSITS, tables.TESTS):
            rel = f"tables/{name}"
            if not _regular_file(run_dir / rel):
                continue
            path, fields, rows = _read_verified_csv(run_dir, m, rel)
            scanned += 1
            for col in fields:
                if hit := AGENTS_FORBIDDEN_WORDS.search(col):
                    return CheckResult("WORDS", FAIL, f"{path}: forbidden wording in header {col!r} match={hit.group(0)!r}")
            lbl_cols = [c for c in fields if tables.label_column(c)]
            for idx, row in enumerate(rows, 1):
                for col in lbl_cols:
                    if hit := AGENTS_FORBIDDEN_WORDS.search(row[col]):
                        return CheckResult("WORDS", FAIL, f"{path} row {idx} {col}: forbidden wording match={hit.group(0)!r}")
    except (OSError, UnicodeDecodeError, ValueError, csv.Error) as exc:
        return CheckResult("WORDS", FAIL, f"{exc}")
    return CheckResult("WORDS", PASS, f"scanned_files={scanned} hits=0 ({status_p.name}, {readme_p.name})")


def _resolve_manual_evidence(raw_path: str, *, run_dir: Path | None, repo_root: Path) -> tuple[Path, str]:
    ev = Path(raw_path)
    roots = [r.resolve() for r in (run_dir, repo_root) if r is not None]
    if ev.is_absolute():
        if ev.is_symlink():
            raise ValueError(f"evidence_path must be a regular file, not a symlink: {raw_path!r}")
        resolved = ev.resolve()
        for root in roots:
            if resolved.is_relative_to(root):
                rel = resolved.relative_to(root).as_posix()
                if rel == ".":
                    raise ValueError(f"evidence_path must be a regular file: {raw_path!r}")
                with backup_manifest.open_regular(root, rel) as stream:
                    digest, _ = backup_manifest.digest_file(stream)
                return root / rel, digest
        raise ValueError(f"evidence_path resolves outside repo and run folder: {raw_path!r}")
    for root in roots:
        cand = root / ev
        if cand.is_symlink():
            raise ValueError(f"evidence_path must be a regular file, not a symlink: {raw_path!r}")
        resolved = cand.resolve()
        if not resolved.is_relative_to(root) or not resolved.exists():
            continue
        rel = resolved.relative_to(root).as_posix()
        if rel == ".":
            raise ValueError(f"evidence_path must be a regular file: {raw_path!r}")
        with backup_manifest.open_regular(root, rel) as stream:
            digest, _ = backup_manifest.digest_file(stream)
        return root / rel, digest
    raise FileNotFoundError(
        f"evidence_path does not resolve to an existing regular file inside repo or run folder: {raw_path!r}"
    )


def check_manual_criterion(
    check_id: str,
    criterion: str,
    receipt_path: Path | None,
    *,
    run_dir: Path | None = None,
    repo_root: Path | None = None,
) -> CheckResult:
    if receipt_path is None:
        return CheckResult(check_id, NOT_YET, f"manual: {criterion}")
    if not _regular_file(receipt_path):
        return CheckResult(check_id, FAIL, f"{receipt_path}: missing manual receipt")
    try:
        data = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return CheckResult(check_id, FAIL, f"{receipt_path}: invalid JSON ({exc})")
    if not isinstance(data, dict):
        return CheckResult(check_id, FAIL, f"{receipt_path}: receipt must be a JSON object")
    if miss := [k for k in MANUAL_RECEIPT_FIELDS if not isinstance(data.get(k), str) or not data[k].strip()]:
        return CheckResult(check_id, FAIL, f"{receipt_path}: missing or blank receipt fields {miss}")
    if data["item"].strip() != check_id:
        return CheckResult(check_id, FAIL, f"{receipt_path}: receipt item={data['item']!r} != {check_id!r}")
    if RECEIPT_TIME_RE.fullmatch(data["time"].strip()) is None:
        return CheckResult(check_id, FAIL, f"{receipt_path}: invalid ISO time={data['time']!r}")
    ev_raw = data["evidence_path"].strip()
    try:
        _, ev_sha256 = _resolve_manual_evidence(ev_raw, run_dir=run_dir, repo_root=repo_root or REPO_ROOT)
    except (OSError, ValueError) as exc:
        return CheckResult(check_id, FAIL, f"{receipt_path}: {exc}")
    return CheckResult(
        check_id, PASS,
        f"{receipt_path}: item={check_id} checker={data['checker'].strip()} time={data['time'].strip()} "
        f"evidence={ev_raw} sha256={ev_sha256}",
    )


def parse_receipt_args(items: list[str]) -> dict[str, Path]:
    valid_ids = {cid for cid, _, _ in MANUAL_CRITERIA}
    parsed: dict[str, Path] = {}
    for raw in items:
        cid, sep, p_str = raw.partition("=")
        cid, p_str = cid.strip(), p_str.strip()
        if not sep or not cid or not p_str:
            raise ValueError(f"invalid --receipt {raw!r}; expected ID=PATH")
        if cid not in valid_ids:
            raise ValueError(f"unknown manual receipt ID {cid!r}; expected one of {sorted(valid_ids)}")
        if cid in parsed:
            raise ValueError(f"duplicate --receipt for {cid!r}")
        parsed[cid] = Path(p_str)
    return parsed


def run_checks(run_dir: Path, *, backup_receipt: Path | None = None,
               run_list: Path | None = None, short_list: Path | None = None,
               receipts: dict[str, Path] | None = None,
               status: Path | None = None, readme: Path | None = None,
               numbers_registry: Path | None = None) -> list[CheckResult]:
    manifest = rl = None
    try:
        manifest = require_release_manifest(run_dir)
    except (OSError, ValueError):
        manifest = None
    try:
        rl = _load_run_list(run_dir, run_list)
    except (OSError, ValueError, pa.ArrowInvalid):
        rl = None
    receipt_map = receipts or {}
    return [
        check_backup(backup_receipt),
        check_scope(run_dir, run_list, manifest=manifest, rl=rl),
        check_t13(run_dir, run_list, manifest=manifest, rl=rl),
        check_t12(run_dir, manifest=manifest),
        check_tiers(run_dir, run_list, manifest=manifest, rl=rl),
        check_art(run_dir, run_list, manifest=manifest, rl=rl),
        check_kit(run_dir, run_list, short_list, manifest=manifest, rl=rl),
        check_num(run_dir, status, readme, numbers_registry),
        check_words(run_dir, status, readme, manifest=manifest),
        *(check_manual_criterion(cid, crit, receipt_map.get(cid), run_dir=run_dir) for cid, _, crit in MANUAL_CRITERIA),
    ]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True, dest="run_dir", help="Local rebuild run output directory")
    parser.add_argument("--backup-receipt", type=Path, default=None, help="Path to verify_backup report.json")
    parser.add_argument("--run-list", type=Path, default=None, help="Path to frozen release run list Parquet")
    parser.add_argument("--short-list", type=Path, default=None, help="Path to short-list Parquet")
    parser.add_argument("--receipt", action="append", default=[], metavar="ID=PATH", help="JSON receipt for a manual GOAL_1 criterion")
    parser.add_argument("--status", type=Path, default=None, help="Path to STATUS.md (default: <run>/STATUS.md)")
    parser.add_argument("--readme", type=Path, default=None, help="Path to README.md (default: <run>/README.md)")
    parser.add_argument("--numbers-registry", type=Path, default=None, help="Path to numbers registry JSON")
    args = parser.parse_args(argv)
    try:
        receipt_map = parse_receipt_args(args.receipt)
    except ValueError as exc:
        parser.error(str(exc))
    results = run_checks(args.run_dir, backup_receipt=args.backup_receipt,
                         run_list=args.run_list, short_list=args.short_list,
                         receipts=receipt_map,
                         status=args.status, readme=args.readme, numbers_registry=args.numbers_registry)
    counts = Counter(r.status for r in results)
    for res in results:
        print(res.format_line())
    print(f"GOAL_CHECK pass={counts[PASS]} fail={counts[FAIL]} not_yet={counts[NOT_YET]}")
    return 0 if counts[FAIL] == 0 and counts[NOT_YET] == 0 else 1
