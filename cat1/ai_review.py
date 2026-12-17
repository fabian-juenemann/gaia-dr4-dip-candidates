"""Rebuild the historical Table 12 AI review disclosure from offline evidence."""

import os
if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from cat1.ai_review import main

    raise SystemExit(main())

import argparse
import csv
import hashlib
import json
import re
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from cat1 import dr4_binary


TABLE_12_FILE = "12_all_5166_verification_evaluations_v4.csv"
TIER_C_HOLD = "TIER_C_PRIMARY_SILVER_HOLD"
TABLE_FIELDS = (
    "release gaia_dr4_source_id selection_function_eligible discovery_cohort "
    "primary_triage_verdict blind_secondary_verdict final_catalog_tier ra_icrs_deg "
    "dec_icrs_deg phot_g_mean_mag bp_rp gaia_peak_dip_frac n_marked_transits duration_days bit7_only"
).split()
LEDGER_FIELDS = (
    "packet_key source_id event_id track wave sol_verdict astra_verdict astra_origin "
    "double_blind_gold is_known_bh_positive_control positive_control_label "
    "is_silver_multisurvey_bit7_eb silver_bit7_reason sol_finished_utc "
    "astra_finished_utc astra_md_path"
).split()
VERDICTS = {
    "TIER_A_GOLD": "TIER_A",
    "TIER_B_SILVER_HOLD": "TIER_B_HOLD",
    "REJECT": "REJECT",
    "PARSE_HOLD": "PARSE_HOLD",
    "FAILED": "FAILED",
    "": "",
}
DECISIONS = {"TIER_A_GOLD", "TIER_B_SILVER_HOLD", "REJECT"}
TIERS = {
    "TIER_A_GOLD": "TIER_A",
    "TIER_B_SILVER_CURATED": "TIER_B_CURATED",
    TIER_C_HOLD: "TIER_C_PRIMARY_HOLD",
    "FORMAL_REJECT": "FORMAL_REJECT",
    "KNOWN_BENCHMARK_OR_CONTROL": "KNOWN_BENCHMARK_OR_CONTROL",
}
COHORTS = {
    "earlier_v4_catalog": "bright_benchmark_v3_v4",
    "bright_w": "bright_uncatalogued_allsky",
    "dr4_only_k": "bright_uncatalogued_allsky",
    "gaiafm_v3_g": "gaiafm_v32_active_learning",
    "other_m": "active_learning_followup",
    "other_s": "deep_south_and_nss",
    "other_p": "deep_uncatalogued_dips",
    "other_e": "dr4_eb_crossverified",
    "other_x": "exotic_and_chromatic_probes",
    "faint_ztf_south_f": "faint_allsky_dips",
}
OLD_VERDICT = {"primary": "primary_triage_verdict", "secondary": "blind_secondary_verdict"}
EVIDENCE = ("review_record", "run_script_and_owner_statement", "run_script", "none")
PASS_FIELDS = (
    "review_status reviewer_model reviewer_effort model_evidence effort_evidence "
    "review_timestamp_utc verdict review_rationale rationale_file_sha256 "
    "review_input review_input_evidence missing_reason record_origin verdict_check "
    "rationale_redacted rationale_redaction_count"
).split()
CSV_FIELDS = (
    "table12_row_number gaia_dr4_source_id packet_key match_status "
    "old_primary_verdict old_secondary_verdict old_final_tier old_verdict_missing_reason"
).split() + [f"{p}_{field}" for p in OLD_VERDICT for field in PASS_FIELDS] + list(dr4_binary.COLUMNS)
PACKET_INPUT = (
    "review.txt supplied as prompt; packet working folder contains observations.json, "
    "raw_af.json, dossier.json, proof_panel.png, reproduce.pyz and review.txt; "
    "model file opens not established"
)
CLOUD_EXCLUDED_LOCAL: set[str] = {x.strip() for x in os.environ.get("GAIA_AI_EXCLUDED_LOCAL", "").split(",") if x.strip()}
EXCERPT_CHARS = 360
EXPECTED_SETTINGS = {
    "primary": {"reviewer_model": "gpt-6.2-sol", "reviewer_effort": "high"},
    "secondary": {"reviewer_model": "gpt-6.2-astra", "reviewer_effort": "xhigh"},
}
KEY_RE = re.compile(r"(?:[a-z][a-z0-9]*_[0-9]+|[a-f0-9]{64})", re.ASCII)
FINAL_LINE = re.compile(
    r"(?im)^[ \t]*(?:[-#][ \t]+)?\**FINAL_VERDICT\**[ \t]*:\**[ \t]*"
    r"[`*]*(TIER_A_GOLD|TIER_B_SILVER_HOLD|REJECT)\b"
)

# Order matters: remove whole credentials and paths before their constituent names.
REDACTIONS = (
    ("token", re.compile(
        r"""(?ix)(?:\b(?:authorization\s*[:=]\s*)?bearer\s+[-\w.+/=_~]{8,}|
        \b(?:[\w-]*(?:api[_ -]?key|session[_ -]?token|access[_ -]?token|
        refresh[_ -]?token|secret|password)|token)\b["'`*]*\s*[:=]\**\s*
        (?:"[^"\r\n]+"|'[^'\r\n]+'|`[^`\r\n]+`|[^`\s,;\]}]+)|
        \b(?:sk-[\w-]{12,}|gh[pousr]_[\w]{12,}|github_pat_[\w]{12,}|
        xox[baprs]-[\w-]{10,}|AIza[\w-]{20,}|ya29\.[\w.-]{12,}|
        (?:AKIA|ASIA)[A-Z0-9]{16}|eyJ[\w-]{8,}\.[\w-]{8,}\.[\w-]{8,})\b)"""
    )),
    ("local_path", re.compile(
        r"""(?ix)(?<![\w:/\\])
        (?: (?P<quote>[`"'])(?:[a-z]:[\\/]|\\\\|file:/+|/|~[\\/]|\.\.?[\\/])
            (?:(?!(?P=quote))[^\r\n])+(?P=quote)
        |   (?:[a-z]:[\\/]|\\\\|file:/+)
            [\w.~/\\-]{1,250}(?:[ ]+[\w.~/\\-]{1,120}){1,8}?
            \.(?:jsonl?|md|txt|png|pdf|pyz?|csv|parquet|log|html)\b
        |   (?:[a-z]:[\\/]|\\\\|file:/+|/|~[\\/]|\.\.?[\\/])
            [^\s`"'<>|,;()\[\]{}]+
        |   (?:[\w.-]+[\\/])+[\w.-]+\.(?:jsonl?|md|txt|png|pdf|pyz?|csv|parquet|log|html)\b
        )"""
    )),
    ("email", re.compile(r"(?i)(?<![\w.%+-])[\w.%+-]{1,64}@[\w.-]{1,253}\.[a-z]{2,63}\b")),
    ("username", re.compile(
        r"""(?ix)\b(?:user(?:\s*name)?|login|account)["'`*]*\s*[:=]\**\s*
        (?:"[^"\r\n]+"|'[^'\r\n]+'|`[^`\r\n]+`|[\w.-]+)"""
    )),
)
# technical: bounded I/O thread count for loading local review files; results are assembled in sorted key order and cannot change outputs.
_LOAD_WORKERS = 8
# technical: necessary casefolded literal substrings of REDACTIONS patterns; skipping subn when absent cannot change a result.
_CREDENTIAL_HINTS = (
    "bearer", "api", "token", "secret", "password", "sk-",
    "ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_",
    "xox", "aiza", "ya29.", "akia", "asia", "eyj",
)
_USERNAME_HINTS = ("user", "login", "account")
LOGIN_PATH = re.compile(r"(?i)[\\/](?:users|home)[\\/]+([\w.-]+)(?=[\\/])")
# Folder names that are not personal logins. Redacting them everywhere would damage the rationales.
GENERIC_HOME_NAMES = {"gaia", "user", "users", "runner", "runneradmin", "data", "work", "app", "ubuntu",
                      "admin", "root", "public", "shared", "default", "home", "workspace", "jupyter"}


def source_id(value):
    """Return a canonical positive signed-int64 decimal string without using floats."""
    if type(value) is int:
        value = str(value)
    if not isinstance(value, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", value):
        raise ValueError("invalid source_id: expected an exact positive decimal int64")
    if int(value) > 2**63 - 1:
        raise ValueError("source_id exceeds signed int64")
    return value


def packet_key(value):
    if not isinstance(value, str) or not KEY_RE.fullmatch(value):
        raise ValueError("unexpected packet key format")
    return value


def verdict(value):
    if not isinstance(value, str) or value not in VERDICTS:
        raise ValueError("unexpected verdict label")
    return value


def read_csv(handle, fields):
    reader = csv.DictReader(handle, strict=True)
    if reader.fieldnames != fields:
        raise ValueError("unexpected CSV header. Expected " + ",".join(fields))
    rows = list(reader)
    if any(None in row or None in row.values() for row in rows):
        raise ValueError("unexpected CSV row width")
    return rows


def parse_table(handle):
    rows = read_csv(handle, TABLE_FIELDS)
    for row in rows:
        source_id(row["gaia_dr4_source_id"])
        for field in OLD_VERDICT.values():
            verdict(row[field])
        if row["final_catalog_tier"] not in TIERS:
            raise ValueError("unexpected historical tier")
    return rows


def parse_ledger(handle, table):
    rows = read_csv(handle, LEDGER_FIELDS)
    keys = [packet_key(row["packet_key"]) for row in rows]
    if len(rows) != len(table) or keys != sorted(set(keys)):
        raise ValueError("packet ledger must have one unique sorted key per Table 12 row")
    for index, (row, old) in enumerate(zip(rows, table), 1):
        signature = (
            source_id(row["source_id"]),
            verdict(row["sol_verdict"]),
            verdict(row["astra_verdict"]),
            COHORTS.get(row["track"], "diagnostic_or_shallow_probes"),
        )
        expected = (
            old["gaia_dr4_source_id"], old["primary_triage_verdict"],
            old["blind_secondary_verdict"], old["discovery_cohort"],
        )
        if signature != expected:
            raise ValueError(f"packet ledger does not match Table 12 row {index}")
        if row["astra_origin"] not in ("", "cloud_astra", "local_blind_wave_astra"):
            raise ValueError(f"unexpected Astra ledger origin at row {index}")
        if bool(row["astra_origin"]) != bool(row["astra_verdict"]):
            raise ValueError(f"Astra verdict/origin mismatch in ledger at row {index}")
    return rows


def utc(value):
    if not value:
        return ""
    try:
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is None:
            raise ValueError
    except ValueError:
        raise ValueError("expected timestamp with explicit UTC offset") from None
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def read_meta(raw, key):
    def unique_keys(items):
        obj = dict(items)
        if len(obj) != len(items):
            raise ValueError("duplicate key in review metadata")
        return obj

    meta = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=unique_keys)
    if not isinstance(meta, dict) or meta.get("packet_key") != key:
        raise ValueError(f"invalid metadata packet key for {key}")
    source_id(meta.get("source_id"))
    string_fields = ("model", "effort", "verdict", "finished_utc", "runner", "packet_dir",
                     "event_id", "stderr_tail")
    field_types = {"rc": int, "blind": bool, "borderline": bool, "report_bytes": int}
    known_fields = {"packet_key", "source_id", "elapsed_s", *string_fields, *field_types}
    if meta.keys() - known_fields:
        raise ValueError(f"unexpected metadata field for {key}")
    for field in string_fields:
        if field in meta and not isinstance(meta[field], str):
            raise ValueError(f"unexpected metadata field type for {key}: {field}")
        if field != "stderr_tail" and field in meta and meta[field] != meta[field].strip():
            raise ValueError(f"unexpected metadata whitespace for {key}: {field}")
    for field, expected_type in field_types.items():
        if field in meta and type(meta[field]) is not expected_type:
            raise ValueError(f"unexpected metadata field type for {key}: {field}")
    if "elapsed_s" in meta and type(meta["elapsed_s"]) not in (int, float):
        raise ValueError(f"unexpected elapsed time type for {key}")
    for field in ("model", "effort"):
        if meta.get(field) and not re.fullmatch(r"[a-z0-9][a-z0-9.:-]*", meta[field]):
            raise ValueError(f"unexpected metadata value format for {key}: {field}")
    verdict(meta.get("verdict", ""))
    utc(meta.get("finished_utc", ""))
    return meta


@dataclass
class Record:
    key: str
    sid: str
    origin: str
    meta: dict | None
    raw: bytes | None
    text: str
    decision: str
    explicit: str = ""


def make_record(key, origin, metadata=None, rationale=None):
    key = packet_key(key)
    meta = read_meta(metadata, key) if metadata is not None else None
    if meta is not None:
        sid = source_id(meta["source_id"])
        if "_" in key and key.rsplit("_", 1)[1] != sid:
            raise ValueError(f"packet key and metadata source_id disagree for {key}")
    elif "_" in key:
        sid = source_id(key.rsplit("_", 1)[1])
    else:
        # A hash is not a source ID. A supplied historical ledger can identify it.
        sid = ""
    text = rationale.decode("utf-8-sig") if rationale is not None else ""
    hits = FINAL_LINE.findall(text) if "FINAL_VERDICT" in text or "final_verdict" in text.lower() else []
    explicit = hits[-1].upper() if hits else ""
    recorded = meta.get("verdict", "") if meta is not None else ""
    return Record(key, sid, origin, meta, rationale, text, recorded or explicit, explicit)


def load_records(folder, origin):
    if not folder.is_dir():
        raise ValueError(f"review input directory does not exist: {folder.name}")
    metas = {p.name[:-10]: p for p in folder.glob("*.meta.json")}
    texts = {p.stem: p for p in folder.glob("*.md")}
    if origin == "astra_local" and metas:
        raise ValueError("expected Markdown-only local blind wave reports")
    keys = sorted(metas.keys() | texts.keys())
    load_one = lambda key: (
        key,
        make_record(
            key, origin, metas[key].read_bytes() if key in metas else None,
            texts[key].read_bytes() if key in texts else None,
        ),
    )
    if len(keys) <= 1:
        return dict(load_one(key) for key in keys)
    with ThreadPoolExecutor(max_workers=_LOAD_WORKERS) as pool:
        return dict(pool.map(load_one, keys))


def cohort_from_key(key):
    # Historical classify_track and track_public_label, reduced to their public labels.
    # A 64-hex hash key carries no track prefix, so its cohort is unknown and it matches any row.
    if re.fullmatch(r"[a-f0-9]{64}", key):
        return None
    by_prefix = {"w": "bright_w", "k": "dr4_only_k", "f": "faint_ztf_south_f", "g": "gaiafm_v3_g"}
    track = by_prefix.get(key[0], f"other_{key[0]}")
    return COHORTS.get(track, "diagnostic_or_shallow_probes")


def match_packets(table, primary, secondary, ledger):
    if ledger is not None:
        for row in ledger:
            key = row["packet_key"]
            for record in (primary.get(key), secondary.get(key)):
                if record and record.sid and record.sid != row["source_id"]:
                    raise ValueError(f"ledger and record source_id disagree for {key}")
        return [(row["packet_key"], "ledger_packet_order") for row in ledger]

    records_by_sid = defaultdict(set)
    for records in (primary, secondary):
        for record in records.values():
            if record.sid:
                records_by_sid[record.sid].add(record.key)
    multiplicities = Counter(r["gaia_dr4_source_id"] for r in table)
    matches, candidates = {}, {}
    for i, row in enumerate(table):
        sid = row["gaia_dr4_source_id"]
        keys = records_by_sid[sid]
        if len(keys) == 1 and multiplicities[sid] == 1:
            matches[i] = (next(iter(keys)), "unique_source")
            continue
        if not keys:
            matches[i] = ("", "record_missing")
            continue
        candidates[i] = {
            key for key in keys
            if cohort_from_key(key) in (None, row["discovery_cohort"])
            and (key not in primary or not primary[key].decision
                or primary[key].decision == row["primary_triage_verdict"])
            and (key not in secondary or not secondary[key].decision
                 or secondary[key].decision == row["blind_secondary_verdict"])
        }
    while candidates:
        uses = Counter(key for keys in candidates.values() for key in keys)
        fixed = {i: next(iter(keys)) for i, keys in candidates.items() if len(keys) == 1}
        fixed = {i: key for i, key in fixed.items() if uses[key] == 1}
        if not fixed:
            break
        for i, key in fixed.items():
            matches[i] = (key, "unique_verdict_match")
            del candidates[i]
    return [matches.get(i, ("", "ambiguous")) for i in range(len(table))]


def redact(text, login_pattern=None):
    counts = Counter()
    low = None
    for label, pattern in REDACTIONS:
        replacement = f"[REDACTED_{label.upper()}]"
        if label == "token":
            low = text.casefold()
            if not any(term in low for term in _CREDENTIAL_HINTS):
                continue
            text, count = pattern.subn(replacement, text)
            if count:
                counts[label] += count
                low = None
            continue
        if label == "local_path":
            if "/" not in text and "\\" not in text:
                continue
            lines = text.splitlines(True)
            total = 0
            for idx, line in enumerate(lines):
                if "/" in line or "\\" in line:
                    updated, c = pattern.subn(replacement, line)
                    if c:
                        lines[idx] = updated
                        total += c
            if total:
                text = "".join(lines)
                counts[label] += total
                low = None
            continue
        if label == "email":
            if "@" not in text:
                continue
            text, count = pattern.subn(replacement, text)
            if count:
                counts[label] += count
                low = None
            continue
        if label == "username":
            if ":" not in text and "=" not in text:
                continue
            if low is None:
                low = text.casefold()
            if not any(term in low for term in _USERNAME_HINTS):
                continue
            text, count = pattern.subn(replacement, text)
            if count:
                counts[label] += count
            continue
        text, count = pattern.subn(replacement, text)
        if count:
            counts[label] += count
    if login_pattern:
        text, count = login_pattern.subn("[REDACTED_USERNAME]", text)
        if count:
            counts["username"] += count
    return text, dict(counts)


def short_rationale(text):
    parts = []
    length = 0
    for line in text.splitlines():
        stripped = line.lstrip()
        if not stripped or stripped.startswith("#") or FINAL_LINE.match(line):
            continue
        chunk = " ".join(stripped.split())
        if parts:
            length += 1
        parts.append(chunk)
        length += len(chunk)
        if length >= EXCERPT_CHARS:
            break
    return " ".join(parts).replace("\u2014", "-")[:EXCERPT_CHARS]


def text_entry(p, record, ledger_sid, login_pattern, state="effective_record"):
    clean, counts = redact(record.text, login_pattern)
    sid = record.sid or ledger_sid
    return {
        "source_id": sid,
        "source_id_missing_reason": "none" if sid else "hash_key_without_metadata_or_ledger",
        "pass": p,
        "packet_key": record.key,
        "record_origin": record.origin,
        "record_state": state,
        "rationale_file_sha256": hashlib.sha256(record.raw).hexdigest(),
        "redacted_text_sha256": hashlib.sha256(clean.encode("utf-8")).hexdigest(),
        "rationale_redacted": bool(counts),
        "redaction_counts": counts,
        "text": clean,
    }


def input_profile(p, record, primary_verdict):
    meta = record.meta or {}
    if p == "primary":
        if meta.get("runner") == "gcp-linux-cloud-sol":
            return f"cloud_sol: {PACKET_INPUT}; folder populated from sealed archive", ""
        if meta.get("packet_dir"):
            return f"continuous_sol: {PACKET_INPUT}; other files not excluded by runner", ""
    if (p == "secondary" and record.origin == "astra_sync" and meta.get("blind") is True
            and meta.get("model") == "gpt-6.2-astra"):
        if primary_verdict and primary_verdict != "TIER_A_GOLD":
            return "", "cloud_selection_not_reconciled"
        return f"cloud_astra: {PACKET_INPUT}; no Sol verdict passed in documented prompt", ""
    return "", "runner_not_established"


def disclose_pass(p, old, record, entry, match_status, excluded_local):
    old_v = old[OLD_VERDICT[p]]
    meta = (record.meta or {}) if record else {}
    value = record.decision if record else ""
    done = value in DECISIONS and meta.get("rc", 0) == 0
    model, effort = meta.get("model", ""), meta.get("effort", "")
    model_ev, effort_ev = (("review_record" if v else "none") for v in (model, effort))
    if p == "primary" and (done or old_v in DECISIONS):
        if not model:
            model, model_ev = "gpt-6.2-sol", "run_script_and_owner_statement"
        if not effort:
            effort, effort_ev = "high", "run_script_and_owner_statement"
    status = "done" if done else "record_missing" if old_v or record else "not_done"
    explicit = record.explicit if record else ""
    checks = []
    if value and old_v != value:
        checks.append("table_record_conflict" if old_v else "record_verdict_not_in_table")
    if explicit and meta.get("verdict") and explicit != meta["verdict"]:
        checks.append("metadata_markdown_conflict")
    if checks:
        verdict_check = "|".join(checks)
    else:
        verdict_check = "agree" if old_v and value else "not_comparable"
    report = entry["text"] if entry else ""
    review_input, input_reason = input_profile(p, record, old["primary_triage_verdict"]) if record else ("", "")
    out = {
        "review_status": status,
        "reviewer_model": model,
        "reviewer_effort": effort,
        "model_evidence": model_ev,
        "effort_evidence": effort_ev,
        "review_timestamp_utc": utc(meta.get("finished_utc", "")),
        "verdict": VERDICTS[value],
        "review_rationale": short_rationale(report),
        "rationale_file_sha256": entry["rationale_file_sha256"] if entry else "",
        "review_input": review_input,
        "review_input_evidence": "run_script" if review_input else "none",
        "record_origin": record.origin if record else "",
        "verdict_check": verdict_check,
        "rationale_redacted": str(entry["rationale_redacted"]).lower() if entry else "",
        "rationale_redaction_count": sum(entry["redaction_counts"].values()) if entry else "",
    }
    if match_status == "ambiguous" and (old_v or p == "primary"):
        reason = "ambiguous_packet_match"
    elif excluded_local and p == "secondary" and not record:
        reason = "local_report_excluded_from_cloud_sync"
    elif not record:
        reason = "no_verdict_listed" if not old_v else "matching_review_record_missing"
    elif not done:
        reason = "no_completed_review_decision"
    else:
        reason = ""
    missing = {}
    for field, cell in out.items():
        if cell != "":
            continue
        if not record:
            missing[field] = reason
        elif field == "review_input":
            missing[field] = input_reason
        elif field == "verdict":
            missing[field] = reason
        elif field == "review_rationale" and entry:
            missing[field] = "no_excerpt_text"
        elif field.startswith("rationale_") or field == "review_rationale":
            missing[field] = "markdown_missing"
        else:
            missing[field] = "metadata_missing" if record.meta is None else "field_absent_in_metadata"
    if reason and not done:
        missing["review_status"] = reason
    out["missing_reason"] = "|".join(f"{field}={why}" for field, why in missing.items()) or "none"
    return out


def pass_summary(p, rows, records, entries):
    status = Counter(row[f"{p}_review_status"] for row in rows)
    linked_keys = {row["packet_key"] for row in rows if row[f"{p}_record_origin"]}
    table_sids = {row["gaia_dr4_source_id"] for row in rows}
    unresolved_sids = {row["gaia_dr4_source_id"] for row in rows if row["match_status"] == "ambiguous"}
    linked_sid = {row["packet_key"]: row["gaia_dr4_source_id"] for row in rows if row["packet_key"]}
    unlinked = sorted(records.keys() - linked_keys)
    orphan = [key for key in unlinked if records[key].sid
              and (records[key].sid not in table_sids or records[key].sid not in unresolved_sids)]
    redactions = Counter()
    for entry in entries.values():
        redactions.update(entry["redaction_counts"])
    settings_conflicts = [
        row["table12_row_number"] for row in rows
        if any(row[f"{p}_{field}"] and row[f"{p}_{field}"] != expected
               for field, expected in EXPECTED_SETTINGS[p].items())
    ]
    evidence_counts = {}
    for field in ("model", "effort", "review_input"):
        counts = Counter(row[f"{p}_{field}_evidence"] for row in rows)
        evidence_counts[field] = {key: counts[key] for key in EVIDENCE}
    return {
        "status": {key: status[key] for key in ("done", "not_done", "record_missing")},
        "historical_verdict_rows": sum(bool(row[f"old_{p}_verdict"]) for row in rows),
        "linked_records": len(linked_keys),
        "records_without_row": len(orphan),
        "records_without_row_keys": orphan,
        "records_with_unresolved_row_link": len(unlinked) - len(orphan),
        "records_with_unresolved_row_link_keys": sorted(set(unlinked) - set(orphan)),
        "rows_without_record": sum(bool(row[f"old_{p}_verdict"]) and not row[f"{p}_record_origin"]
                                   for row in rows),
        "rows_without_record_including_no_verdict": len(rows) - len(linked_keys),
        "recorded_source_id_missing": sum(not (r.sid or linked_sid.get(key)) for key, r in records.items()),
        "records": len(records),
        "meta_files": sum(r.meta is not None for r in records.values()),
        "markdown_files": len(entries),
        "meta_without_markdown": sum(r.meta is not None and r.raw is None for r in records.values()),
        "markdown_without_meta": sum(r.meta is None for r in records.values()),
        "markdown_redacted": sum(entry["rationale_redacted"] for entry in entries.values()),
        "redactions": dict(sorted(redactions.items())),
        "redactions_total": redactions.total(),
        "settings_conflict_rows": settings_conflicts,
        "verdict_checks": dict(Counter(row[f"{p}_verdict_check"] for row in rows)),
        "record_metadata_field_counts": {
            field: dict(Counter(r.meta.get(field) or "absent" for r in records.values() if r.meta is not None))
            for field in ("model", "effort")
        },
        "recorded_blind_true": sum(r.meta is not None and r.meta.get("blind") is True for r in records.values()),
        "review_input_profiles": dict(Counter(row[f"{p}_review_input"].split(":", 1)[0]
                                              for row in rows if row[f"{p}_review_input"])),
        "evidence_counts": evidence_counts,
    }


def secondary_gap(rows, cloud, used_local, shadowed, supplied_local):
    with_verdict = [row for row in rows if row["old_secondary_verdict"]]
    with_key = {row["packet_key"] for row in with_verdict if row["packet_key"]}
    cloud_meta_keys = {key for key, record in cloud.items() if record.meta is not None}
    gaps = []
    for row in with_verdict:
        key = row["packet_key"]
        if key in cloud_meta_keys:
            continue
        if key in used_local and key in CLOUD_EXCLUDED_LOCAL:
            reason = "local_markdown_and_explicit_cloud_runner_exclusion"
        elif key in used_local:
            reason = "local_markdown_without_cloud_meta"
        elif key in CLOUD_EXCLUDED_LOCAL:
            reason = "explicit_cloud_runner_exclusion_local_report_not_linked"
        elif key in cloud:
            reason = "cloud_markdown_without_meta"
        elif row["match_status"] == "ambiguous":
            reason = "ambiguous_packet_match"
        else:
            reason = "no_cloud_meta_in_supplied_inventory"
        gaps.append({"table12_row_number": row["table12_row_number"], "packet_key": key, "reason": reason})
    extra_cloud = sorted(cloud_meta_keys - with_key)
    delta = len(with_verdict) - len(cloud_meta_keys)
    if delta != len(gaps) - len(extra_cloud):
        raise ValueError("secondary verdict and metadata reconciliation failed")
    return {
        "table_verdict_rows": len(with_verdict),
        "cloud_meta_files": len(cloud_meta_keys),
        "table_minus_cloud_meta": delta,
        "rows_without_linked_cloud_meta": len(gaps),
        "rows_without_linked_cloud_meta_detail": gaps,
        "gap_reason_counts": dict(Counter(item["reason"] for item in gaps)),
        "cloud_meta_not_linked_to_table_verdict_rows": len(extra_cloud),
        "cloud_meta_not_linked_to_table_verdict_row_keys": extra_cloud,
        "local_markdown_dir_supplied": supplied_local,
        "local_markdown_used": len(used_local & with_key),
        "local_markdown_without_cloud_counterpart": len(used_local),
        "local_markdown_shadowed_by_sync": len(shadowed),
        "local_markdown_shadowed_keys": sorted(shadowed),
    }


def build(table, primary, cloud, local=None, ledger=None):
    """Return disclosure rows, sanitized rationale entries and recomputed counts."""
    local_records = {} if local is None else local
    # The historical assembly used the cloud record when the same key was present.
    secondary = {**local_records, **cloud}
    shadowed = local_records.keys() & cloud.keys()
    local_only = local_records.keys() - cloud.keys()
    if ledger is not None:
        ledger_origin = {"cloud_astra": "astra_sync", "local_blind_wave_astra": "astra_local"}
        for row in ledger:
            key = row["packet_key"]
            rec = secondary.get(key)
            if rec and row["astra_origin"] and rec.origin != ledger_origin[row["astra_origin"]]:
                raise ValueError(f"supplied Astra record origin contradicts the packet ledger for {key}")
    matches = match_packets(table, primary, secondary, ledger)
    table_sid_by_key = {
        key: row["gaia_dr4_source_id"] for row, (key, _) in zip(table, matches) if key
    }
    passes = {"primary": primary, "secondary": secondary}
    logins = {
        login.casefold()
        for records in (primary, cloud, local_records)
        for record in records.values()
        for login in LOGIN_PATH.findall(record.text)
        if login.casefold() not in GENERIC_HOME_NAMES
    }
    login_pattern = None
    if logins:
        alternatives = "|".join(re.escape(login) for login in sorted(logins, key=lambda x: (-len(x), x)))
        login_pattern = re.compile(rf"(?i)(?<![\w-])(?:{alternatives})(?![\w-])")
    entries = {
        p: {
            key: text_entry(p, r, table_sid_by_key.get(key, ""), login_pattern)
            for key, r in sorted(records.items()) if r.raw is not None
        }
        for p, records in passes.items()
    }
    shadowed_entries = {
        key: text_entry("secondary", local_records[key], table_sid_by_key.get(key, ""),
                        login_pattern, state="shadowed_local")
        for key in sorted(shadowed)
    }
    rows = []
    for number, (old, (key, match_status)) in enumerate(zip(table, matches), 1):
        old_missing = [f"{p}=verdict_not_listed" for p, field in OLD_VERDICT.items() if not old[field]]
        row = {
            "table12_row_number": number,
            "gaia_dr4_source_id": old["gaia_dr4_source_id"],
            "packet_key": key,
            "match_status": match_status,
            "old_primary_verdict": VERDICTS[old["primary_triage_verdict"]],
            "old_secondary_verdict": VERDICTS[old["blind_secondary_verdict"]],
            "old_final_tier": TIERS[old["final_catalog_tier"]],
            "old_verdict_missing_reason": "|".join(old_missing) or "none",
        }
        for p, records in passes.items():
            fields = disclose_pass(p, old, records.get(key), entries[p].get(key), match_status,
                                   key in CLOUD_EXCLUDED_LOCAL)
            row.update({f"{p}_{name}": val for name, val in fields.items()})
        rows.append(row)
    multiplicities = Counter(row["gaia_dr4_source_id"] for row in rows)
    duplicate_sizes = Counter(multiplicities.values())
    tier_a = [row for row in rows if row["old_final_tier"] == "TIER_A"]
    one_pass = sum(bool(r["old_primary_verdict"]) and not r["old_secondary_verdict"] for r in tier_a)
    source_with_secondary = {row["gaia_dr4_source_id"] for row in tier_a if row["old_secondary_verdict"]}
    source_with_primary = {row["gaia_dr4_source_id"] for row in tier_a if row["old_primary_verdict"]}
    selection_exceptions = [
        {"table12_row_number": row["table12_row_number"], "packet_key": row["packet_key"]}
        for row in rows
        if row["secondary_record_origin"] == "astra_sync" and row["secondary_verdict"]
        and row["old_primary_verdict"] not in ("", "TIER_A")
    ]
    summary = {
        "rows": len(rows),
        "sources": len(multiplicities),
        "duplicate_sources": len(multiplicities) - duplicate_sizes[1],
        "duplicate_rows_beyond_first": len(rows) - len(multiplicities),
        "source_row_multiplicity": dict(sorted(duplicate_sizes.items())),
        "match_counts": dict(Counter(row["match_status"] for row in rows)),
        "ambiguous_rows": sum(row["match_status"] == "ambiguous" for row in rows),
        "rows_without_secondary_verdict": sum(not row["old_secondary_verdict"] for row in rows),
        "historical_tier_counts": dict(Counter(row["old_final_tier"] for row in rows)),
        "old_tier_a": {
            "rows": len(tier_a),
            "rows_primary_verdict_only": one_pass,
            "share_primary_verdict_only": one_pass / len(tier_a) if tier_a else None,
            "share_missing_reason": "none" if tier_a else "no_old_tier_a_rows",
            "sources": len({row["gaia_dr4_source_id"] for row in tier_a}),
            "sources_primary_verdict_only": len(source_with_primary - source_with_secondary),
        },
        "passes": {p: pass_summary(p, rows, records, entries[p]) for p, records in passes.items()},
        "secondary_gap": secondary_gap(rows, cloud, local_only, shadowed, local is not None),
        "cloud_selection_exceptions": len(selection_exceptions),
        "cloud_selection_exception_rows": selection_exceptions,
        "rationale_excerpt_chars": EXCERPT_CHARS,
        "shadowed_local_rationales_redacted": sum(e["rationale_redacted"] for e in shadowed_entries.values()),
        "shadowed_local_redactions": sum(sum(e["redaction_counts"].values()) for e in shadowed_entries.values()),
    }
    texts = list(entries["primary"].values())
    for key in sorted(entries["secondary"].keys() | shadowed_entries.keys()):
        effective = entries["secondary"].get(key)
        shadow = shadowed_entries.get(key)
        if effective and shadow:
            texts.append(effective | {"shadowed_local_report": shadow})
        else:
            texts.append(effective or shadow)
    summary["rationale_entries"] = len(texts)
    summary["rationale_texts"] = sum(len(group) for group in entries.values()) + len(shadowed_entries)
    return rows, texts, summary


def add_binary(rows, path):
    """Descriptive Gaia DR4 binary columns per row; a row whose source has no entry fails closed."""
    binary = dr4_binary.load(path, {int(row["gaia_dr4_source_id"]) for row in rows})
    return [row | binary[int(row["gaia_dr4_source_id"])] for row in rows]


def write_disclosure(rows, texts, summary, table_handle, texts_handle, summary_handle):
    if any(set(row) != set(CSV_FIELDS) for row in rows):
        raise ValueError("Table 12 row does not match CSV_FIELDS (Gaia DR4 binary columns missing?)")
    writer = csv.DictWriter(table_handle, CSV_FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    for text in texts:
        texts_handle.write(json.dumps(text, ensure_ascii=True) + "\n")
    json.dump(summary, summary_handle, indent=2, sort_keys=True)
    summary_handle.write("\n")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("table12", "sol", "astra", "out"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    parser.add_argument("--packet-ledger", type=Path, help="frozen upstream packet CSV used to build Table 12")
    parser.add_argument("--astra-local", type=Path, help="historical local blind wave Markdown directory")
    parser.add_argument("--dr4-binary", required=True,
                        help="per-source Gaia DR4 binary columns from python -m cat1.dr4_binary")
    args = parser.parse_args(argv)
    with args.table12.open(encoding="utf-8-sig", newline="") as handle:
        table = parse_table(handle)
    ledger = None
    if args.packet_ledger is not None:
        with args.packet_ledger.open(encoding="utf-8-sig", newline="") as handle:
            ledger = parse_ledger(handle, table)
    primary = load_records(args.sol, "sol_sync")
    cloud = load_records(args.astra, "astra_sync")
    local = load_records(args.astra_local, "astra_local") if args.astra_local is not None else None
    rows, texts, summary = build(table, primary, cloud, local=local, ledger=ledger)
    rows = add_binary(rows, args.dr4_binary)
    args.out.mkdir(parents=True, exist_ok=True)
    with (
        (args.out / "12_ai_review_v1.csv").open("w", encoding="utf-8", newline="") as table_handle,
        (args.out / "12b_ai_review_texts.jsonl").open("w", encoding="utf-8", newline="") as texts_handle,
        (args.out / "12c_ai_review_summary.json").open("w", encoding="utf-8", newline="") as summary_handle,
    ):
        write_disclosure(rows, texts, summary, table_handle, texts_handle, summary_handle)
    write_sums(args.out)


# relchain2: the SHA256SUMS of the ai_review folder, the hash tools/release_chain.py checks Table 12 against.
AI_REVIEW_OUTPUTS = ("12_ai_review_v1.csv", "12b_ai_review_texts.jsonl", "12c_ai_review_summary.json")


def write_sums(out):
    """Write out/SHA256SUMS (sha256sum format) over the three ai_review outputs, after they are closed."""
    lines = []
    for name in AI_REVIEW_OUTPUTS:
        with (out / name).open("rb") as handle:
            lines.append(f"{hashlib.file_digest(handle, 'sha256').hexdigest()}  {name}\n")
    with (out / "SHA256SUMS").open("w", encoding="utf-8", newline="") as handle:
        handle.write("".join(lines))
