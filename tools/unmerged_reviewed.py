"""Check that every passed reviewed package is an ancestor of baseline_sha (FP17)."""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.unmerged_reviewed import main
    raise SystemExit(main())

import argparse
import base64
from dataclasses import dataclass
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tomllib
from typing import Callable

# technical: FP17 CLI exit codes (0 clear, 2 fail-closed input/git error, 3 unmerged stop); cannot change scientific results.
EXIT_OK, EXIT_INPUT_ERROR, EXIT_UNMERGED = 0, 2, 3
# technical: matches tools/run_class.py release review ledger schema version 1; cannot change scientific results.
LEDGER_FORMAT_VERSION = 1
# technical: SHA-256 hex digest length (64 hex chars) for committed review sidecar integrity check; cannot change scientific results.
SHA256_HEX_LEN = 64
# technical: GCS MD5 digest is 16 raw bytes (base64-encoded in metadata.md5Hash); integrity check only, cannot change scientific results.
MD5_BYTES_LEN = 16
# technical: canonical GCP project for read-only review bucket listing; cannot change scientific results.
CANONICAL_GCP_PROJECT = os.environ.get("GAIA_GCP_PROJECT", "your-gcp-project")
# technical: canonical bucket prefix holding review prompt files (rNNN.txt); cannot change scientific results.
CANONICAL_REVIEWS_IN_URI = "gs://your-gcs-bucket/v1_release/codexbox/in/reviews/"
# technical: canonical bucket prefix holding review result files (rNNN_<family>.md); cannot change scientific results.
CANONICAL_REVIEWS_OUT_URI = "gs://your-gcs-bucket/v1_release/codexbox/out/reviews/"
# technical: subprocess timeout in seconds for read-only gcloud storage ls (matches tools/check_rebuild_inputs.py); timeout exits 2.
GCLOUD_TIMEOUT_S = 120
DEFAULT_LEDGER, DEFAULT_DROPPED = "release/review_ledger.json", "research/DROPPED_PACKAGES.tsv"
DEFAULT_GAPS, DEFAULT_COMMITTED_REVIEWS = "research/REVIEW_STORE_GAPS.tsv", "research/reviews"
VALID_VERDICTS = frozenset({"pass", "fail"})
EXTRA_HEADER = ("package", "head_sha", "review_id", "verdict", "open_medium_ids")
DROPPED_HEADER = ("package", "head_sha", "date_utc", "reason")
GAPS_HEADER = ("review_id", "date_utc", "reason")
# technical: git abbreviated commit hashes are >=7 hex chars and full SHA-1/SHA-256 OIDs are 40/64 hex chars; syntax gate before git rev-parse only.
SHA_RE = re.compile(r"^[0-9a-fA-F]{7,64}$")
FULL_OID_RE = re.compile(r"^[0-9a-f]{40}([0-9a-f]{24})?$")
# technical: GCS object generation and size are non-negative decimal integer strings; listing schema validation only.
GENERATION_RE = re.compile(r"^[0-9]+$")
DATE_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2})?Z)?$")
REVIEW_ID_RE = re.compile(r"^r(\d+)([a-z]?)$", re.IGNORECASE)
STRICT_REVIEW_ID_RE = re.compile(r"^r([1-9]\d*)([a-z]?)$")
REVIEW_TXT_RE = re.compile(r"^(r[1-9]\d*[a-z]?)\.txt$")
REVIEW_MD_RE = re.compile(r"^(r[1-9]\d*[a-z]?)_[a-z]+(?:_interim)?\.md$")
REVIEW_META_RE = re.compile(r"^(r[1-9]\d*[a-z]?)_[a-z]+(?:_interim)?\.meta\.json$")
VERDICT_LINE_RE = re.compile(r"^\s*(?:\*{1,2}|`+)?VERDICT(?:\*{1,2}|`+)?\s*:(.*)$", re.IGNORECASE)
CHECKOUT_LINE_RE = re.compile(
    r"^\s*Checkout\s*\(read-only\)\s*:\s*\S*/([^/\s.,;]+)(?:\s+.*?)?\bat\s+commit\s+([0-9a-fA-F]{7,64})\b"
)
HDR_PKG_BRANCH_RE = re.compile(r"\b(?:package|branch)\s+`?([A-Za-z0-9._-]+)`?", re.IGNORECASE)
HDR_PAREN_PKG_RE = re.compile(r"Review\s+r\d+[a-z]?\*{0,2}\s*\(\s*`?([A-Za-z0-9._-]+)`?", re.IGNORECASE)
FINDINGS_HDR_RE = re.compile(
    r"^\s*(?:(?:#{1,4}\s+|\*{2})(?:New\s+)?Findings\b|(?:New\s+)?Findings\s*:)(?!.*?\bnone\b)",
    re.IGNORECASE,
)
SECTION_END_RE = re.compile(
    r"^\s*(?:(?:#{1,4}\s+|\*{2})(?:Summary|Checked and OK|Verdict|Verification|Checklist)\b|VERDICT\s*:)",
    re.IGNORECASE,
)
EXPLICIT_MR_RE = re.compile(r"^\s*(?:#{1,4}\s+)?\*{0,2}(M-r\d+[a-z]?-\d+)\b.*\bMEDIUM\b")
M_NUM_RE = re.compile(r"^\s*(?:#{1,4}\s+)?\*{0,2}M-?(\d+)\s*[.:,]\s*\*{0,2}\s*MEDIUM\b")
MEDIUM_NUM_RE = re.compile(r"^\s*(?:#{1,4}\s+)?\*{0,2}MEDIUM[\s-]+(\d+)\b")
NUM_MEDIUM_RE = re.compile(r"^\s*(?:#{1,4}\s+)?\*{0,2}(\d+)\.\s*\*{0,2}\s*MEDIUM\b")
NUM_LOC_MEDIUM_RE = re.compile(
    r"^\s*(?:#{1,4}\s+)?\*{0,2}(\d+)\.\s+.+?(?:(?:\s+[-\u2013\u2014]\s+\*{0,2}|,\s*\*{0,2}|\s+\*{0,2}\(\s*\*{0,2})MEDIUM\b)"
)
MEDIUM_EXCLUDE_RE = re.compile(
    r"(?:(?:[:,]\s*|\s+[-\u2013\u2014]\s+)(?:fixed|closed)\b|\b(?:is|are|was|were)\s+(?:fixed|closed)\b"
    r"|\bnot\s+MEDIUM\b|\bfrom\s+r\d+[a-z]?\b|^\s*(?:[-*]\s+|\d+\.\s+)?\*{0,2}r\d+[a-z]?\s+MEDIUM\b"
    r"|\bno\s+(?:HIGH\s+or\s+)?MEDIUM\b)",
    re.IGNORECASE,
)
# technical: streams matching X/ops/infra/admin/owner are operational non-code plan streams; plan classification only.
NON_CODE_STREAM_RE = re.compile(r"^(?:X(?:\s|$)|ops\b|infra\b|admin\b|owner\b)", re.IGNORECASE)
# technical: worker labels that own non-code operational plan tasks; plan classification only.
NON_CODE_WORKERS = frozenset({"orchestrator", "owner", "human"})


class InputError(ValueError):
    """Fail-closed error for missing, unreadable, malformed, or unknown git inputs."""


@dataclass(frozen=True)
class ListedObject:
    name: str
    url: str
    md5_b64: str | None
    size: int
    generation: str


@dataclass(frozen=True)
class CanonicalReviewListing:
    prompts: dict[str, ListedObject]
    results: dict[str, tuple[ListedObject, ...]]
    pending_rids: tuple[str, ...]


@dataclass(frozen=True)
class PlanTask:
    task_id: str
    status: str
    deps: tuple[str, ...]
    head_sha: str | None
    package: str | None
    open_medium_ids: tuple[str, ...]
    non_code: bool | None
    code: bool | None = None
    stream: str | None = None
    worker: str | None = None


@dataclass(frozen=True)
class CheckResult:
    baseline_sha: str
    unmerged_packages: tuple[tuple[str, str, tuple[str, ...], tuple[str, ...]], ...]
    unmerged_plan_tasks: tuple[tuple[str, str, str, tuple[str, ...]], ...]
    pending_reviews: tuple[str, ...] = ()

    @property
    def has_open(self) -> bool:
        return bool(self.unmerged_packages or self.unmerged_plan_tasks)

    def format_lines(self) -> list[str]:
        return [
            *(f"UNMERGED\t{p}\t{s}\treviews={','.join(r)}\topen_medium_ids={','.join(m) or 'none'}"
              for p, s, r, m in self.unmerged_packages),
            *(f"{tag}\t{t}\t{s}\tstatus=done\topen_medium_ids={','.join(m) or 'none'}"
              for tag, t, s, m in self.unmerged_plan_tasks),
            *(f"PENDING\t{rid}\tprompt={rid}.txt\tstatus=no_result" for rid in self.pending_reviews),
        ]


def _run_git(repo: Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")} | {"GIT_NO_LAZY_FETCH": "1"}
    try:
        return subprocess.run(
            ["git", "--no-replace-objects", "-C", str(repo), *args],
            capture_output=True, check=False, env=env,
        )
    except OSError as exc:
        return subprocess.CompletedProcess(["git", *args], 127, b"", str(exc).encode("utf-8"))


def _require_sha(val: object, label: str) -> str:
    if not isinstance(val, str) or not SHA_RE.fullmatch(val.strip()):
        raise InputError(f"Missing or invalid commit SHA for {label}: {val!r}")
    return val.strip().lower()


def _try_resolve_commit(repo: Path, sha: str, label: str) -> str | None:
    res = _run_git(repo, "rev-parse", "--verify", "--quiet", f"{_require_sha(sha, label)}^{{commit}}")
    if res.returncode != 0:
        return None
    oid = res.stdout.decode("ascii", errors="replace").strip()
    if not FULL_OID_RE.fullmatch(oid):
        raise InputError(f"Unexpected git commit OID for {label}: {oid!r}")
    return oid


def _resolve_commit(repo: Path, sha: str, label: str) -> str:
    oid = _try_resolve_commit(repo, sha, label)
    if oid is None:
        raise InputError(f"Unknown commit SHA for {label}: {sha}")
    return oid


def _is_ancestor(repo: Path, head_oid: str, baseline_oid: str) -> bool:
    res = _run_git(repo, "merge-base", "--is-ancestor", head_oid, baseline_oid)
    if res.returncode in (0, 1):
        return res.returncode == 0
    raise InputError(f"git merge-base failed (rc={res.returncode}) for {head_oid}: {res.stderr.decode('utf-8', 'replace').strip()}")


def _read_bytes(path: Path, label: str) -> bytes:
    if not path.is_file():
        raise InputError(f"Missing or non-file {label}: {path}")
    try:
        return path.read_bytes()
    except OSError as exc:
        raise InputError(f"Unreadable {label} {path}: {exc}") from exc


def _read_text(path: Path, label: str) -> str:
    try:
        return _read_bytes(path, label).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise InputError(f"Unreadable UTF-8 {label} {path}: {exc}") from exc


def _token(val: object, field: str, ctx: str) -> str:
    if not isinstance(val, str) or not val.strip() or any(ch in val for ch in ("\t", "\r", "\n")):
        raise InputError(f"{ctx}: invalid {field} {val!r}")
    return val.strip()


def _validate_non_future_date_utc(raw: object, ctx: str, now_utc: datetime) -> str:
    if not isinstance(raw, str) or not DATE_UTC_RE.fullmatch(raw.strip()):
        raise InputError(f"{ctx}: missing or invalid date_utc {raw!r}")
    date_utc = raw.strip()
    try:
        parsed_dt = datetime.fromisoformat(date_utc.replace("Z", "+00:00")) if "T" in date_utc else None
        parsed_date = None if parsed_dt is not None else date.fromisoformat(date_utc)
    except ValueError as exc:
        raise InputError(f"{ctx}: invalid calendar date_utc {raw!r}") from exc
    if (parsed_dt is not None and parsed_dt > now_utc) or (parsed_date is not None and parsed_date > now_utc.date()):
        raise InputError(f"{ctx}: future date_utc {raw!r}")
    return date_utc


def _require_strict_review_id(val: object, ctx: str) -> str:
    tok = _token(val, "review_id", ctx)
    if not STRICT_REVIEW_ID_RE.fullmatch(tok):
        raise InputError(f"{ctx}: invalid review_id {val!r}")
    return tok


def _review_num(rid: str) -> int:
    m = STRICT_REVIEW_ID_RE.fullmatch(rid)
    if m is None:
        raise InputError(f"Invalid review_id {rid!r}")
    return int(m.group(1))


def _parse_medium_ids(raw: object, ctx: str) -> tuple[str, ...]:
    if raw is None:
        return ()
    if isinstance(raw, str):
        cleaned = raw.strip()
        if not cleaned or cleaned.lower() in {"-", "none"}:
            return ()
        return tuple(dict.fromkeys(tok.strip() for tok in re.split(r"[,;]", cleaned) if tok.strip()))
    if isinstance(raw, list):
        return tuple(dict.fromkeys(_token(item, "open_medium_ids item", ctx) for item in raw))
    raise InputError(f"{ctx}: invalid open_medium_ids {raw!r}")


def _reject_dup_json_keys(source: object):
    def hook(pairs: list[tuple[str, object]]) -> dict[str, object]:
        out: dict[str, object] = {}
        for k, v in pairs:
            if k in out:
                raise InputError(f"Duplicate JSON key {k!r} in {source}")
            out[k] = v
        return out
    return hook


def _review_sort_key(rid: str) -> tuple[int, int, str, str]:
    m = REVIEW_ID_RE.fullmatch(rid)
    return (1, int(m.group(1)), m.group(2).lower(), rid) if m else (0, 0, "", rid)


def _parse_verdict(text: str, ctx: str) -> str | None:
    last_rhs: str | None = None
    for line in text.splitlines():
        if (m := VERDICT_LINE_RE.match(line)):
            last_rhs = m.group(1)
    if last_rhs is None:
        return None
    cleaned = re.sub(r"^[\s*`]+", "", last_rhs)
    tok = re.split(r"[\s*`.,;]+", cleaned, maxsplit=1)[0].lower()
    if tok not in VALID_VERDICTS:
        raise InputError(f"{ctx}: malformed VERDICT line {last_rhs.strip()!r}")
    return tok


def extract_medium_ids(text: str, review_id: str) -> tuple[str, ...]:
    """Extract open MEDIUM finding IDs (M-<review_id>-<n> style) from a review markdown."""
    lines = text.splitlines()
    start = 0
    for idx, line in enumerate(lines):
        if FINDINGS_HDR_RE.match(line):
            start = idx + 1
            break
    found: list[str] = []
    for line in lines[start:]:
        if start > 0 and SECTION_END_RE.match(line):
            break
        if VERDICT_LINE_RE.match(line):
            break
        if MEDIUM_EXCLUDE_RE.search(line):
            continue
        candidate = line
        if re.match(r"^\s*[-*]\s+", line):
            if start > 0 and line.startswith("- **"):
                candidate = line[2:]
            else:
                continue
        if (m := EXPLICIT_MR_RE.match(candidate)):
            found.append(m.group(1))
        elif (
            (m := M_NUM_RE.match(candidate))
            or (m := MEDIUM_NUM_RE.match(candidate))
            or (m := NUM_MEDIUM_RE.match(candidate))
            or (m := NUM_LOC_MEDIUM_RE.match(candidate))
        ):
            found.append(f"M-{review_id}-{m.group(1)}")
    return tuple(dict.fromkeys(found))


def _parse_checkout_line(text: str, ctx: str) -> tuple[str, str]:
    for line in text.splitlines():
        if line.strip() == "Diff:" or line.startswith("diff --git "):
            break
        if (m := CHECKOUT_LINE_RE.match(line)):
            return _token(m.group(1), "package", ctx), _require_sha(m.group(2), ctx)
    raise InputError(f"{ctx}: missing parseable checkout line with package and commit SHA")


def _validate_md5_b64(raw: object, ctx: str) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise InputError(f"{ctx}: invalid md5Hash {raw!r}")
    val = raw.strip()
    try:
        decoded = base64.b64decode(val, validate=True)
    except ValueError as exc:
        raise InputError(f"{ctx}: invalid base64 md5Hash {raw!r}") from exc
    if len(decoded) != MD5_BYTES_LEN:
        raise InputError(f"{ctx}: md5Hash decoded to {len(decoded)} bytes, expected {MD5_BYTES_LEN}")
    return val


class BucketLister:
    """Read-only gcloud storage ls --json wrapper (pattern: tools/check_rebuild_inputs.py)."""

    def __init__(
        self, project: str = CANONICAL_GCP_PROJECT, executable: str = "gcloud", *,
        run: Callable[..., subprocess.CompletedProcess[bytes]] = subprocess.run,
        timeout: int = GCLOUD_TIMEOUT_S,
    ) -> None:
        self.project = project
        self.executable = executable
        self._exec = run
        self.timeout = timeout

    @staticmethod
    def _error(result: subprocess.CompletedProcess[bytes], prefix_uri: str) -> InputError:
        stderr = result.stderr.decode("utf-8", errors="replace").lower()
        for pattern, reason in (
            ("no active account", "gcloud has no active account"),
            ("active account selected", "gcloud has no active account"),
            ("snap-confine", "snap-confine lacks the required sandbox capability"),
            ("403", "bucket access denied (403)"),
            ("401", "bucket authentication failed (401)"),
        ):
            if pattern in stderr:
                return InputError(f"Bucket listing failed for {prefix_uri}: {reason}")
        return InputError(f"Bucket listing failed for {prefix_uri} (gcloud exit {result.returncode})")

    def list_prefix(self, prefix_uri: str) -> dict[str, ListedObject]:
        if not prefix_uri.startswith("gs://") or not prefix_uri.endswith("/") or "/" not in prefix_uri[5:-1]:
            raise InputError(f"Invalid bucket prefix URI: {prefix_uri!r}")
        expected_bucket, expected_prefix = prefix_uri.removeprefix("gs://").split("/", 1)
        cmd = [
            self.executable, "storage", "ls", "--json",
            f"--project={self.project}", "--quiet", "--verbosity=error",
            prefix_uri,
        ]
        env = {**os.environ, "CLOUDSDK_CORE_DISABLE_FILE_LOGGING": "true"}
        try:
            res = self._exec(cmd, capture_output=True, check=False, timeout=self.timeout, env=env)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise InputError(f"Bucket listing failed for {prefix_uri}: {type(exc).__name__}") from exc
        if res.returncode != 0:
            raise self._error(res, prefix_uri)
        if not res.stdout.strip():
            raise InputError(f"Empty bucket listing for {prefix_uri}")
        try:
            records = json.loads(res.stdout.decode("utf-8"), object_pairs_hook=_reject_dup_json_keys(prefix_uri))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise InputError(f"Unparsable JSON bucket listing for {prefix_uri}: {exc}") from exc
        if not isinstance(records, list) or not records:
            raise InputError(f"Empty or non-list bucket listing for {prefix_uri}")

        objects: dict[str, ListedObject] = {}
        for rec in records:
            if not isinstance(rec, dict):
                raise InputError(f"Malformed listing record in {prefix_uri}")
            rtype = rec.get("type")
            if rtype in {"prefix", "folder", "managed_folder"}:
                continue
            if rtype != "cloud_object":
                raise InputError(f"Unexpected listing record type {rtype!r} in {prefix_uri}")
            meta = rec.get("metadata")
            if not isinstance(meta, dict):
                raise InputError(f"Missing metadata in listing record for {prefix_uri}")
            bucket, full_name = meta.get("bucket"), meta.get("name")
            generation = str(meta.get("generation", ""))
            size_raw = str(meta.get("size", ""))
            if (
                not isinstance(bucket, str) or bucket != expected_bucket
                or not isinstance(full_name, str) or not full_name.startswith(expected_prefix)
                or not GENERATION_RE.fullmatch(generation)
                or not GENERATION_RE.fullmatch(size_raw)
            ):
                raise InputError(f"Invalid object metadata in bucket listing for {prefix_uri}")
            rel_name = full_name[len(expected_prefix):]
            if not rel_name or "/" in rel_name:
                raise InputError(f"Unexpected object path {full_name!r} in bucket listing for {prefix_uri}")
            url = f"gs://{bucket}/{full_name}"
            if rec.get("url") not in (url, f"{url}#{generation}"):
                raise InputError(f"Inconsistent listing object URL for {rel_name} in {prefix_uri}")
            if rel_name in objects:
                raise InputError(f"Duplicate object {rel_name!r} in bucket listing for {prefix_uri}")
            md5_raw = meta.get("md5Hash")
            md5_b64 = _validate_md5_b64(md5_raw, f"{prefix_uri}{rel_name}") if md5_raw is not None else None
            objects[rel_name] = ListedObject(rel_name, url, md5_b64, int(size_raw), generation)
        return objects


def list_canonical_reviews(lister: BucketLister) -> CanonicalReviewListing:
    """List canonical prompt (in/reviews) and result (out/reviews) prefixes and cross-check pairs."""
    in_objs = lister.list_prefix(CANONICAL_REVIEWS_IN_URI)
    out_objs = lister.list_prefix(CANONICAL_REVIEWS_OUT_URI)

    prompts: dict[str, ListedObject] = {}
    for name, obj in sorted(in_objs.items()):
        if (m := REVIEW_TXT_RE.fullmatch(name)):
            if obj.md5_b64 is None:
                raise InputError(f"Listed review prompt missing md5Hash: {name}")
            prompts[m.group(1)] = obj
    if not prompts:
        raise InputError(f"No review prompt objects in {CANONICAL_REVIEWS_IN_URI}")

    grouped: dict[str, list[ListedObject]] = {}
    for name, obj in sorted(out_objs.items()):
        if (m := REVIEW_MD_RE.fullmatch(name)):
            if obj.md5_b64 is None:
                raise InputError(f"Listed review result missing md5Hash: {name}")
            grouped.setdefault(m.group(1), []).append(obj)
    if not grouped:
        raise InputError(f"No review result objects in {CANONICAL_REVIEWS_OUT_URI}")

    results = {rid: tuple(objs) for rid, objs in grouped.items()}
    orphan_results = sorted(set(results) - set(prompts), key=_review_sort_key)
    if orphan_results:
        detail = ", ".join(f"{rid} ({','.join(o.name for o in results[rid])})" for rid in orphan_results)
        raise InputError(f"Listed review result without prompt: {detail}")
    pending_rids = tuple(sorted(set(prompts) - set(results), key=_review_sort_key))
    return CanonicalReviewListing(prompts, results, pending_rids)


def parse_review_gaps_tsv(path: Path, *, now_utc: datetime | None = None) -> frozenset[str]:
    """Parse a committed, dated TSV of allowed review-store ID gaps."""
    now = now_utc or datetime.now(timezone.utc)
    gaps: set[str] = set()
    for n, cols in _read_tsv_rows(path, GAPS_HEADER, "review store gaps"):
        ctx = f"review store gaps {path}:{n}"
        rid = _require_strict_review_id(cols[0], ctx)
        _validate_non_future_date_utc(cols[1], ctx, now)
        if not cols[2].strip():
            raise InputError(f"{ctx}: missing reason for review gap {rid}")
        if rid in gaps:
            raise InputError(f"{ctx}: duplicate review_id {rid!r}")
        gaps.add(rid)
    return frozenset(gaps)


def verify_and_read_review_store(
    store_dir: Path, listing: CanonicalReviewListing, gap_ids: frozenset[str],
) -> list[tuple[str, str, str, tuple[str, ...]]]:
    """Verify every listed review object by name and MD5 in store_dir, then parse passed reviews from verified bytes."""
    if not store_dir.exists() or not store_dir.is_dir():
        raise InputError(f"Missing or non-directory review store: {store_dir}")

    masked = sorted(gap_ids & set(listing.results), key=_review_sort_key)
    if masked:
        raise InputError(f"Gap list masks review IDs that have a listed result: {', '.join(masked)}")

    expected: list[ListedObject] = [listing.prompts[rid] for rid in sorted(listing.prompts, key=_review_sort_key)]
    for rid in sorted(listing.results, key=_review_sort_key):
        expected.extend(listing.results[rid])

    verified_bytes: dict[str, bytes] = {}
    missing_objs: list[str] = []
    bad_md5_objs: list[str] = []
    for obj in expected:
        path = store_dir / obj.name
        if not path.is_file():
            missing_objs.append(obj.name)
            continue
        raw = _read_bytes(path, f"review object {obj.name}")
        actual_md5 = base64.b64encode(hashlib.md5(raw).digest()).decode("ascii")
        if actual_md5 != obj.md5_b64:
            bad_md5_objs.append(f"{obj.name} (local={actual_md5} != listed={obj.md5_b64})")
            continue
        verified_bytes[obj.name] = raw

    if missing_objs or bad_md5_objs:
        parts: list[str] = []
        if missing_objs:
            parts.append(f"missing listed objects ({len(missing_objs)}): {', '.join(missing_objs)}")
        if bad_md5_objs:
            parts.append(f"MD5 mismatch ({len(bad_md5_objs)}): {', '.join(bad_md5_objs)}")
        raise InputError(f"Review store {store_dir} does not match canonical bucket listing: {'; '.join(parts)}")

    all_nums = {_review_num(rid) for rid in listing.prompts}
    covered_nums = all_nums | {_review_num(rid) for rid in gap_ids}
    missing_ids = [f"r{num}" for num in range(min(all_nums), max(all_nums) + 1) if num not in covered_nums]
    if missing_ids:
        raise InputError(f"Unaccounted review ID gaps in canonical bucket listing: {', '.join(missing_ids)}")

    records: list[tuple[str, str, str, tuple[str, ...]]] = []
    for rid in sorted(listing.results, key=_review_sort_key):
        prompt_obj = listing.prompts[rid]
        for md_obj in listing.results[rid]:
            try:
                md_text = verified_bytes[md_obj.name].decode("utf-8")
            except UnicodeDecodeError as exc:
                raise InputError(f"Unreadable UTF-8 review result {md_obj.name}: {exc}") from exc
            if _parse_verdict(md_text, md_obj.name) != "pass":
                continue
            try:
                prompt_text = verified_bytes[prompt_obj.name].decode("utf-8")
            except UnicodeDecodeError as exc:
                raise InputError(f"Unreadable UTF-8 review prompt {prompt_obj.name}: {exc}") from exc
            pkg, sha = _parse_checkout_line(prompt_text, prompt_obj.name)
            records.append((pkg, sha, rid, extract_medium_ids(md_text, rid)))
    return records


def _infer_meta_package(meta: dict[str, object], md_text: str, meta_path: Path) -> str:
    if meta.get("package") is not None:
        return _token(meta["package"], "package", str(meta_path))
    title = next((ln.strip() for ln in md_text.splitlines() if ln.strip()), "")
    if (m := HDR_PKG_BRANCH_RE.search(title)):
        return _token(m.group(1), "package", str(meta_path))
    if (m := HDR_PAREN_PKG_RE.search(title)) and m.group(1).lower() != "tier":
        return _token(m.group(1), "package", str(meta_path))
    return _token(meta_path.parent.name, "package", str(meta_path))


def parse_committed_reviews(repo: Path) -> list[tuple[str, str, str, tuple[str, ...]]]:
    """Read passed committed reviews from <repo>/research/reviews/**/r*_*.meta.json."""
    root = repo / DEFAULT_COMMITTED_REVIEWS
    if not root.exists():
        return []
    if not root.is_dir():
        raise InputError(f"Non-directory committed reviews path: {root}")
    try:
        meta_paths = sorted(p for p in root.rglob("*.meta.json") if REVIEW_META_RE.fullmatch(p.name))
    except OSError as exc:
        raise InputError(f"Unreadable committed reviews tree {root}: {exc}") from exc

    records: list[tuple[str, str, str, tuple[str, ...]]] = []
    repo_resolved = repo.resolve()
    for meta_path in meta_paths:
        rid = REVIEW_META_RE.fullmatch(meta_path.name).group(1)  # type: ignore[union-attr]
        try:
            meta = json.loads(_read_text(meta_path, f"review metadata {meta_path}"), object_pairs_hook=_reject_dup_json_keys(meta_path))
        except json.JSONDecodeError as exc:
            raise InputError(f"Malformed JSON in {meta_path}: {exc}") from exc
        if not isinstance(meta, dict):
            raise InputError(f"Committed review metadata {meta_path} must be a JSON object")
        ref_rel = _token(meta.get("review_reference"), "review_reference", str(meta_path))
        ref_path = (repo / ref_rel).resolve()
        if not ref_path.is_relative_to(repo_resolved):
            raise InputError(f"{meta_path}: review_reference escapes repository: {ref_rel!r}")
        md_bytes = _read_bytes(ref_path, f"committed review {rid}")
        if (expected_sha := meta.get("review_sha256")) is not None:
            if not isinstance(expected_sha, str) or not re.fullmatch(rf"[0-9a-f]{{{SHA256_HEX_LEN}}}", expected_sha.strip().lower()):
                raise InputError(f"{meta_path}: invalid review_sha256 {expected_sha!r}")
            actual_sha = hashlib.sha256(md_bytes).hexdigest()
            if actual_sha != expected_sha.strip().lower():
                raise InputError(f"{meta_path}: review_sha256 mismatch ({actual_sha} != {expected_sha})")
        try:
            md_text = md_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise InputError(f"Unreadable UTF-8 committed review {ref_path}: {exc}") from exc
        verdict = _parse_verdict(md_text, str(ref_path))
        if verdict == "pass":
            sha = _require_sha(meta.get("reviewed_head"), f"committed review {rid}")
            pkg = _infer_meta_package(meta, md_text, meta_path)
            records.append((pkg, sha, rid, extract_medium_ids(md_text, rid)))
        elif meta.get("reviewed_head") is not None:
            _require_sha(meta["reviewed_head"], f"committed review {rid}")
    return records


def parse_review_ledger(path: Path) -> tuple[str, list[tuple[str, str, str, tuple[str, ...]]]]:
    try:
        data = json.loads(_read_text(path, "review ledger"), object_pairs_hook=_reject_dup_json_keys(path))
    except json.JSONDecodeError as exc:
        raise InputError(f"Malformed JSON in {path}: {exc}") from exc
    if not isinstance(data, dict) or type(data.get("format_version")) is not int or data["format_version"] != LEDGER_FORMAT_VERSION:
        raise InputError(f"Invalid review ledger schema or format_version in {path}")
    baseline = _require_sha(data.get("baseline_sha"), "review ledger baseline_sha")
    if not isinstance((packages := data.get("packages")), list):
        raise InputError("Review ledger packages must be a JSON list")

    records: list[tuple[str, str, str, tuple[str, ...]]] = []
    for idx, entry in enumerate(packages):
        if not isinstance(entry, dict):
            raise InputError(f"ledger packages[{idx}] must be a JSON object")
        pkg = _token(entry.get("package"), "package", f"ledger packages[{idx}]")
        pkg_meds = _parse_medium_ids(entry.get("open_medium_ids"), f"ledger package {pkg}")
        pkg_sha = _require_sha(entry["commit_sha"], f"package {pkg}") if entry.get("commit_sha") is not None else None
        if not isinstance((reviews := entry.get("reviews")), list):
            raise InputError(f"Package {pkg}: reviews must be a list")
        for ridx, rev in enumerate(reviews):
            if not isinstance(rev, dict):
                raise InputError(f"package {pkg} reviews[{ridx}] must be a JSON object")
            rid = _token(rev.get("review_id"), "review_id", f"package {pkg} reviews[{ridx}]")
            if not isinstance((verdict := rev.get("verdict")), str) or verdict not in VALID_VERDICTS:
                raise InputError(f"package {pkg} ({rid}): invalid verdict {verdict!r}")
            if verdict == "pass":
                if pkg_sha is None:
                    raise InputError(f"Package {pkg}: passed package missing commit_sha")
                rev_sha = _require_sha(rev.get("commit_sha"), f"package {pkg} ({rid})")
                meds = tuple(dict.fromkeys([*pkg_meds, *_parse_medium_ids(rev.get("open_medium_ids"), f"{pkg}/{rid}")]))
                records.append((pkg, rev_sha, rid, meds))
                if pkg_sha != rev_sha:
                    records.append((pkg, pkg_sha, rid, meds))
            elif rev.get("commit_sha") is not None:
                _require_sha(rev["commit_sha"], f"package {pkg} ({rid})")
    return baseline, records


def _read_tsv_rows(path: Path, expected_header: tuple[str, ...], label: str) -> list[tuple[int, list[str]]]:
    lines = _read_text(path, label).splitlines()
    if not lines or tuple(lines[0].split("\t")) != expected_header:
        raise InputError(f"Invalid or empty {label} header in {path}")
    rows = [(n, line.split("\t")) for n, line in enumerate(lines[1:], start=2)]
    for n, cols in rows:
        if len(cols) != len(expected_header):
            raise InputError(f"{label} {path}:{n}: expected {len(expected_header)} columns, got {len(cols)}")
    return rows


def parse_extra_tsv(path: Path) -> list[tuple[str, str, str, tuple[str, ...]]]:
    records: list[tuple[str, str, str, tuple[str, ...]]] = []
    for n, cols in _read_tsv_rows(path, EXTRA_HEADER, "extra reviewed list"):
        ctx = f"extra list {path}:{n}"
        pkg, sha, rid = _token(cols[0], "package", ctx), _require_sha(cols[1], ctx), _token(cols[2], "review_id", ctx)
        if (verdict := cols[3].strip().lower()) not in VALID_VERDICTS:
            raise InputError(f"{ctx}: invalid verdict {cols[3]!r}")
        meds = _parse_medium_ids(cols[4], ctx)
        if verdict == "pass":
            records.append((pkg, sha, rid, meds))
    return records


def parse_dropped_tsv(path: Path, *, now_utc: datetime | None = None) -> list[tuple[str, str]]:
    now = now_utc or datetime.now(timezone.utc)
    records: list[tuple[str, str]] = []
    for n, cols in _read_tsv_rows(path, DROPPED_HEADER, "dropped register"):
        ctx = f"dropped register {path}:{n}"
        pkg, sha, reason = _token(cols[0], "package", ctx), _require_sha(cols[1], ctx), cols[3].strip()
        _validate_non_future_date_utc(cols[2], ctx, now)
        if not reason:
            raise InputError(f"{ctx}: missing reason for dropped package {pkg}")
        records.append((pkg, sha))
    return records


def verify_dropped_append_only(repo: Path, dropped_path: Path) -> None:
    """Fail closed if any previously committed row in the dropped register was edited or deleted."""
    try:
        rel = dropped_path.resolve().relative_to(repo.resolve()).as_posix()
    except ValueError:
        return
    log_res = _run_git(repo, "log", "--reverse", "--format=%H", "--", rel)
    if log_res.returncode != 0:
        raise InputError(f"git log failed for dropped register {rel}")
    commits = [c for c in log_res.stdout.decode("ascii", errors="replace").splitlines() if c]
    if not commits:
        return
    prev_lines: list[str] | None = None
    for commit in commits:
        show_res = _run_git(repo, "show", f"{commit}:{rel}")
        if show_res.returncode != 0:
            raise InputError(f"Dropped register {rel} was removed or unreadable at commit {commit} (violates append-only rule)")
        cur_lines = show_res.stdout.decode("utf-8", errors="replace").splitlines()
        if prev_lines is not None and cur_lines[: len(prev_lines)] != prev_lines:
            raise InputError(f"Dropped register {rel} modified or deleted prior rows at commit {commit} (violates append-only rule)")
        prev_lines = cur_lines
    disk_lines = _read_text(dropped_path, "dropped register").splitlines()
    if prev_lines is not None and disk_lines[: len(prev_lines)] != prev_lines:
        raise InputError(f"Dropped register {rel} working tree modified or deleted committed rows (violates append-only rule)")


def _opt_bool(item: dict[str, object], field: str, tid: str) -> bool | None:
    if field not in item or item[field] is None:
        return None
    val = item[field]
    if type(val) is not bool:
        raise InputError(f"plan task {tid}: {field} must be a boolean")
    return val


def parse_plan_toml(path: Path) -> list[PlanTask]:
    """Parse real projektplan TOML ([[task]] with id, status, deps, optional head_sha/package/code/non_code/stream/worker)."""
    try:
        data = tomllib.loads(_read_text(path, "projektplan"))
    except tomllib.TOMLDecodeError as exc:
        raise InputError(f"Malformed projektplan TOML {path}: {exc}") from exc
    raw_items: list[object] = []
    found_key = False
    for key in ("task", "tasks"):
        if key in data:
            found_key = True
            val = data[key]
            if not isinstance(val, list):
                raise InputError(f"Projektplan {path}: {key!r} must be a list of tables")
            raw_items.extend(val)
    if not found_key:
        raise InputError(f"Projektplan {path}: missing [[task]] or [[tasks]] table array")

    tasks: list[PlanTask] = []
    seen_ids: set[str] = set()
    for idx, item in enumerate(raw_items):
        ctx = f"projektplan {path} task[{idx}]"
        if not isinstance(item, dict):
            raise InputError(f"{ctx}: task entry must be a TOML table")
        tid = _token(item.get("id"), "id", ctx)
        if tid in seen_ids:
            raise InputError(f"{ctx}: duplicate task id {tid!r}")
        seen_ids.add(tid)
        status = _token(item.get("status"), "status", f"plan task {tid}").lower()
        deps_raw = item.get("deps")
        if deps_raw is None:
            deps: tuple[str, ...] = ()
        elif isinstance(deps_raw, list):
            deps = tuple(_token(d, "deps item", f"plan task {tid}") for d in deps_raw)
        else:
            raise InputError(f"plan task {tid}: deps must be a list of strings")
        head_sha = _require_sha(item["head_sha"], f"plan task {tid}") if item.get("head_sha") is not None else None
        package = _token(item["package"], "package", f"plan task {tid}") if item.get("package") is not None else None
        meds = _parse_medium_ids(item.get("open_medium_ids"), f"plan task {tid}")
        non_code = _opt_bool(item, "non_code", tid)
        code = _opt_bool(item, "code", tid)
        if code is not None and non_code is not None and code == non_code:
            raise InputError(f"plan task {tid}: conflicting code={code} and non_code={non_code}")
        stream = _token(item["stream"], "stream", f"plan task {tid}") if item.get("stream") is not None else None
        worker = _token(item["worker"], "worker", f"plan task {tid}") if item.get("worker") is not None else None
        tasks.append(PlanTask(tid, status, deps, head_sha, package, meds, non_code, code, stream, worker))
    return tasks


def _is_code_plan_task(task: PlanTask) -> bool:
    if task.code is not None:
        return task.code
    if task.non_code is not None:
        return not task.non_code
    if task.package is not None:
        return True
    if task.stream is not None and NON_CODE_STREAM_RE.match(task.stream):
        return False
    if task.worker is not None and task.worker.lower() in NON_CODE_WORKERS:
        return False
    return True


def check_unmerged(
    repo: Path, *, store_dir: Path | None = None, gaps_path: Path | None = None,
    ledger_path: Path | None = None, extra_paths: tuple[Path, ...] = (),
    dropped_path: Path | None = None, plan_path: Path | None = None,
    now_utc: datetime | None = None, lister: BucketLister | None = None,
) -> CheckResult:
    if not repo.is_dir() or _run_git(repo, "rev-parse", "--git-dir").returncode != 0:
        raise InputError(f"Not a git repository: {repo}")
    if store_dir is None:
        raise InputError("Missing required --store directory (silent /work/reviews default is forbidden)")

    listing = list_canonical_reviews(lister or BucketLister())
    gap_ids = parse_review_gaps_tsv(gaps_path or repo / DEFAULT_GAPS, now_utc=now_utc)
    all_records = verify_and_read_review_store(store_dir, listing, gap_ids)

    baseline_raw, ledger_records = parse_review_ledger(ledger_path or repo / DEFAULT_LEDGER)
    baseline_oid = _resolve_commit(repo, baseline_raw, "baseline_sha")

    all_records.extend(parse_committed_reviews(repo))
    all_records.extend(ledger_records)
    for extra in extra_paths:
        all_records.extend(parse_extra_tsv(extra))
    plan_tasks = parse_plan_toml(plan_path) if plan_path is not None else []

    full_head_keys = {(pkg, sha) for pkg, sha, _, _ in all_records if FULL_OID_RE.fullmatch(sha)}
    for task in plan_tasks:
        if task.status == "done" and task.head_sha is not None and FULL_OID_RE.fullmatch(task.head_sha):
            full_head_keys.add((task.package or task.task_id, task.head_sha))

    drop_file = dropped_path or repo / DEFAULT_DROPPED
    verify_dropped_append_only(repo, drop_file)
    dropped_keys: set[tuple[str, str]] = set()
    dropped_exact_unresolvable: set[tuple[str, str]] = set()
    for pkg, sha in parse_dropped_tsv(drop_file, now_utc=now_utc):
        oid = _try_resolve_commit(repo, sha, f"dropped package {pkg}")
        if oid is not None:
            dropped_keys.add((pkg, oid))
        elif FULL_OID_RE.fullmatch(sha) and (pkg, sha) in full_head_keys:
            dropped_keys.add((pkg, sha))
            dropped_exact_unresolvable.add((pkg, sha))
        else:
            raise InputError(f"Unknown commit SHA for dropped package {pkg}: {sha}")

    by_pkg: dict[str, list[tuple[str, str, tuple[str, ...]]]] = {}
    for pkg, sha, rid, meds in all_records:
        if FULL_OID_RE.fullmatch(sha) and (pkg, sha) in dropped_exact_unresolvable:
            oid = sha
        else:
            oid = _resolve_commit(repo, sha, f"package {pkg} ({rid})")
        by_pkg.setdefault(pkg, []).append((oid, rid, meds))

    latest_by_pkg: dict[str, list[tuple[str, tuple[str, ...], tuple[str, ...]]]] = {}
    unmerged_pkgs_list: list[tuple[str, str, tuple[str, ...], tuple[str, ...]]] = []
    for pkg, recs in sorted(by_pkg.items()):
        max_key = max(_review_sort_key(rid) for _, rid, _ in recs)
        latest_oids = sorted({oid for oid, rid, _ in recs if _review_sort_key(rid) == max_key})
        for oid in latest_oids:
            rids = tuple(dict.fromkeys(rid for roid, rid, _ in recs if roid == oid))
            meds = tuple(dict.fromkeys(m for roid, _, ms in recs if roid == oid for m in ms))
            latest_by_pkg.setdefault(pkg, []).append((oid, rids, meds))
            if (pkg, oid) not in dropped_keys and not _is_ancestor(repo, oid, baseline_oid):
                unmerged_pkgs_list.append((pkg, oid, rids, meds))

    unmerged_plan_list: list[tuple[str, str, str, tuple[str, ...]]] = []
    for task in sorted(plan_tasks, key=lambda t: t.task_id):
        if task.status != "done":
            continue
        pkg_key = task.package or task.task_id
        if task.head_sha is not None:
            if FULL_OID_RE.fullmatch(task.head_sha) and (pkg_key, task.head_sha) in dropped_exact_unresolvable:
                oid = task.head_sha
            else:
                oid = _resolve_commit(repo, task.head_sha, f"plan task {task.task_id}")
            linked_meds = tuple(m for roid, _, ms in latest_by_pkg.get(pkg_key, ()) if roid == oid for m in ms)
            meds = tuple(dict.fromkeys([*task.open_medium_ids, *linked_meds]))
            if (pkg_key, oid) not in dropped_keys and not _is_ancestor(repo, oid, baseline_oid):
                unmerged_plan_list.append(("PLAN_UNMERGED", task.task_id, oid, meds))
        elif pkg_key in latest_by_pkg:
            for oid, _, pkg_meds in latest_by_pkg[pkg_key]:
                meds = tuple(dict.fromkeys([*task.open_medium_ids, *pkg_meds]))
                if (pkg_key, oid) not in dropped_keys and not _is_ancestor(repo, oid, baseline_oid):
                    unmerged_plan_list.append(("PLAN_UNMERGED", task.task_id, oid, meds))
        elif _is_code_plan_task(task):
            unmerged_plan_list.append(("PLAN_NO_HEAD", task.task_id, "missing_head_sha", task.open_medium_ids))

    return CheckResult(baseline_oid, tuple(unmerged_pkgs_list), tuple(unmerged_plan_list), listing.pending_rids)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path("."), help="Git repository path (default: cwd).")
    parser.add_argument("--store", type=Path, default=None, help="Local directory synced from canonical bucket review prefixes (required).")
    parser.add_argument("--gaps", type=Path, default=None, help=f"Committed dated review ID gap list TSV (default: <repo>/{DEFAULT_GAPS}).")
    parser.add_argument("--ledger", type=Path, default=None, help=f"Review ledger JSON (default: <repo>/{DEFAULT_LEDGER}).")
    parser.add_argument("--extra", type=Path, action="append", default=[], help="Optional TSV of extra reviewed heads.")
    parser.add_argument("--dropped", type=Path, default=None, help=f"Dropped register TSV (default: <repo>/{DEFAULT_DROPPED}).")
    parser.add_argument("--plan", type=Path, default=None, help="Optional projektplan TOML to check done tasks.")
    return parser


def main(argv: list[str] | None = None, *, lister: BucketLister | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = check_unmerged(
            args.repo, store_dir=args.store, gaps_path=args.gaps,
            ledger_path=args.ledger, extra_paths=tuple(args.extra),
            dropped_path=args.dropped, plan_path=args.plan, lister=lister,
        )
    except InputError as exc:
        print(f"unmerged_reviewed: ERROR: {exc}", file=sys.stderr)
        return EXIT_INPUT_ERROR
    for line in result.format_lines():
        print(line)
    return EXIT_UNMERGED if result.has_open else EXIT_OK
