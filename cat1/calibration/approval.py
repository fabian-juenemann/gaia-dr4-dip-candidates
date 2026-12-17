"""Dormant detached plan-approval verification (package p1b-plan-approval-prep).

Read-only module: never writes docs/CALIBRATION_PLAN.md, append text, or owner records.
Rule 28 provenance: no new scientific threshold. Frozen plan bytes & canonical append format:
docs/CALIBRATION_PLAN.md:404-422,443-471; docs/K1_PUBLISHED_PROPOSAL.md:204-216.
Detached release-selection & plan-approval JSON envelopes: structural integrity conventions
chosen after seeing DR4 data (2026-12-07; CAL_RECEIPT_DESIGN.md Appendix C; no external standard
found in offline searches 2026-12-07 / 2026-12-08 across PREREGISTRATION.md, CALIBRATION_PLAN.md,
K1_PUBLISHED_PROPOSAL.md, and CAL_RECEIPT_DESIGN.md).
"""

from datetime import date, datetime
import errno, hashlib, hmac, json, os, re, stat
from pathlib import Path
from typing import NamedTuple
from . import K1_PROPOSAL_SHA256, K1_PUBLISHED_CRITERION

REPO_ROOT = Path(__file__).resolve().parents[2]
PLAN_PATH = REPO_ROOT / "docs" / "CALIBRATION_PLAN.md"
# Pre-Q1 frozen bytes, chosen before DR4 candidate data (docs/CALIBRATION_PLAN.md:1-448).
FROZEN_PLAN_SIZE, FROZEN_PLAN_SHA256 = 31_099, "f2f37db29acad9334b4fe43c024e1bd85f66a7275e6f8e3c4bb2c8d2deb6050b"
# Owner decision Q1 (2026-12-07, chosen after seeing DR4 candidate data; docs/CALIBRATION_PLAN.md:450-500).
Q1_AMENDMENT_SIZE, Q1_AMENDMENT_SHA256 = 3_064, "b0d245d4813ee28eac52e10a24dc4ac80386afca388ac1f4657ac206b648ad9d"
# Owner decisions D11-A, D11-W, K-a 3 (2026-12-08, chosen after seeing DR4 data, before any calibration result).
D11_AMENDMENT_SIZE, D11_AMENDMENT_SHA256 = 4_435, "d4f0b3b4beee27758e077e19316d4eb308acba89bbfb7ea7fe4373ea8660c0a1"
# Owner decision D12b = (a) (2026-12-09, chosen after seeing DR4 data, before any calibration result).
D12B_AMENDMENT_SIZE, D12B_AMENDMENT_SHA256 = 717, "1862d1ea4fb54f796904066ad410845e0dcc73bcead8644e1a1ddb834a80af25"
# Rule 28: fixed production allowlist ingress path; no source found (checked docs/PREREGISTRATION.md,
# docs/CALIBRATION_PLAN.md, docs/design/CAL_RECEIPT_DESIGN.md on 2026-12-08; chosen after seeing DR4 data).
# No pinned owner UID exists in project docs; owner identity is bound cryptographically via
# PINNED_OWNER_APPROVAL_RECORD below rather than a local UID check.
PRODUCTION_RELEASE_SELECTION_PATH = Path("/etc/gaia-cat1/calibration/release_selection.json")
# Rule 28: pinned owner record binding a production release selection and plan approval append;
# stays None (dormant, fail closed) until a reviewed commit pins a dated research/owner_answer*.txt
# record written by the owner (no external source found on 2026-12-08 across PREREGISTRATION.md,
# CALIBRATION_PLAN.md, CAL_RECEIPT_DESIGN.md; chosen after seeing DR4 data; not a scientific threshold).
PINNED_OWNER_APPROVAL_RECORD: dict[str, str] | None = None
# Format check for dated owner records under research/owner_answer*.txt; not a threshold.
OWNER_ANSWER_PATH_RE = re.compile(r"research/owner_answer[A-Za-z0-9_-]*\.txt")
# Owner record canonical lines: date prefix matches CALIBRATION_PLAN.md:414; SHA-256 binding
# prefixes have no external source (checked 2026-12-08; chosen after seeing DR4 data; not thresholds).
OWNER_APPROVAL_DATE_PREFIX = "Owner approval: "
OWNER_SELECTION_SHA_PREFIX = "release_selection_sha256: "
OWNER_PLAN_APPEND_SHA_PREFIX = "plan_append_sha256: "
RELEASE_SELECTION_SCHEMA, PLAN_APPROVAL_SCHEMA = "calibration_release_selection_v1", "calibration_plan_approval_v1"
# POSIX write permission masks (IEEE Std 1003.1 via Python stat stdlib).
_WRITE_BITS = stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH
_GROUP_WORLD_WRITE_BITS = stat.S_IWGRP | stat.S_IWOTH

# Format check: SHA-256 hex digest length / ISO 8601 date; not a threshold.
SHA256_RE, DATE_RE = re.compile(r"[0-9a-f]{64}"), re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
TIMESTAMP_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}")  # CALIBRATION_PLAN.md:414-415
RUN_KEY_RE = re.compile(r"[a-z0-9][a-z0-9._-]{0,127}")  # CAL_RECEIPT_DESIGN.md A.3; no source found (2026-12-08, chosen after seeing DR4 data)
# Canonical UTF-8/LF append (CALIBRATION_PLAN.md:404-422; PROPOSED K1 line in K1_PUBLISHED_PROPOSAL.md:204-216).
APPROVAL_APPEND_RE = re.compile(
    r"\n## Calibration owner approval\n\nOwner approval: ([0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2})\n"
    r"input_manifest_sha256: ([0-9a-f]{64})\nk1_reproduction_approved: (true|false)\n"
    rf"(?:k1_reproduction_criterion: ({re.escape(K1_PUBLISHED_CRITERION)}) sha256=([0-9a-f]{{64}})\n)?"
)
RELEASE_SELECTION_KEYS = frozenset({"schema", "run_key", "plan_sha256", "plan_record_path", "plan_record_sha256"})
PLAN_RECORD_KEYS = frozenset({
    "schema", "run_key", "owner_approval", "plan_sha256", "plan_append_sha256",
    "input_manifest_sha256", "k1_reproduction_approved", "k1_reproduction_criterion", "k1_proposal_sha256",
})
DATED_APPROVAL_KEYS = frozenset({"owner_approval", "owner_approval_source", "owner_approval_source_sha256"})
try:
    _O_NOFOLLOW = os.O_NOFOLLOW
except AttributeError:
    _O_NOFOLLOW = 0
ParsedPlanAppend = NamedTuple("ParsedPlanAppend", [("owner_approval", str), ("input_manifest_sha256", str),
    ("k1_reproduction_approved", bool), ("k1_criterion", str | None), ("k1_proposal_sha256", str | None), ("append_sha256", str)])
ParsedPlanBytes = NamedTuple("ParsedPlanBytes", [("plan_sha256", str), ("frozen_sha256", str), ("q1_amendment_sha256", str), ("append", ParsedPlanAppend | None)])
ReleaseSelection = NamedTuple("ReleaseSelection", [("schema", str), ("run_key", str), ("plan_sha256", str), ("plan_record_path", str),
    ("plan_record_sha256", str), ("selection_path", Path), ("selection_sha256", str), ("test_fixture", bool)])
_PlanApprovalBase = NamedTuple("_PlanApprovalBase", [("run_key", str), ("owner_approval", str), ("plan_sha256", str),
    ("plan_append_sha256", str), ("input_manifest_sha256", str), ("k1_reproduction_approved", bool), ("k1_criterion", str | None),
    ("k1_proposal_sha256", str | None), ("selection_sha256", str), ("plan_record_sha256", str), ("test_fixture", bool)])

class PlanApproval(_PlanApprovalBase):
    @property
    def k1_published_enabled(self) -> bool:
        return self.k1_reproduction_approved is True and self.k1_criterion == K1_PUBLISHED_CRITERION and self.k1_proposal_sha256 == K1_PROPOSAL_SHA256

    @property
    def k1_status(self) -> str:
        return "AUTHORIZED" if self.k1_published_enabled else "NOT_RUN"

def canonical_date(value) -> date:
    return date.fromisoformat(_match(value, DATE_RE, "YYYY-MM-DD date"))

def canonical_timestamp(value) -> str:
    ts = _match(value, TIMESTAMP_RE, "exact 'YYYY-MM-DD HH:MM' approval timestamp")
    datetime.strptime(ts, "%Y-%m-%d %H:%M")
    return ts

def _match(value, pattern, label: str) -> str:
    if not isinstance(value, str) or pattern.fullmatch(value) is None:
        raise ValueError(f"Invalid {label}")
    return value

def _is_junction(path: Path) -> bool:
    try:
        return path.is_junction()
    except AttributeError:
        return False

def _json_object(raw: bytes, label: str) -> dict:
    def unique(pairs):
        out = {}
        for k, v in pairs:
            if k in out:
                raise ValueError(f"Duplicate JSON key in {label}: {k}")
            out[k] = v
        return out
    try:
        parsed = json.loads(raw.decode("utf-8"), object_pairs_hook=unique,
                            parse_constant=lambda v: (_ for _ in ()).throw(ValueError(f"Non-finite JSON value in {label}: {v}")))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Malformed JSON in {label}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"Expected JSON object in {label}")
    return parsed
def _validate_k1_pair(k1_approved, criterion, proposal_sha, label: str):
    if type(k1_approved) is not bool:
        raise ValueError(f"{label} k1_reproduction_approved must be a bool")
    if (criterion is None) != (proposal_sha is None):
        raise ValueError(f"{label} must provide both k1_reproduction_criterion and k1_proposal_sha256 or both null")
    if criterion is not None:
        if not k1_approved or criterion != K1_PUBLISHED_CRITERION:
            raise ValueError(f"{label} has unauthorized or unknown k1_reproduction_criterion: {criterion!r}")
        _match(proposal_sha, SHA256_RE, f"{label} k1_proposal_sha256")
    return k1_approved, criterion, proposal_sha
def _require_production_custody(path: Path, label: str, *, expect_selection: bool) -> Path:
    expected_sel = Path(PRODUCTION_RELEASE_SELECTION_PATH)
    if not expected_sel.is_absolute():
        raise ValueError(f"Production allowlist path must be absolute: {expected_sel}")
    if not path.is_absolute() or ".." in path.parts or path == path.parent:
        raise ValueError(f"Production {label} custody requires a canonical absolute file path: {path}")
    stats = []
    for node in (path, *path.parents):
        try:
            st = node.lstat()
        except FileNotFoundError as exc:
            raise ValueError(f"Missing production {label}: {path}") from exc
        except OSError as exc:
            raise ValueError(f"Unreadable production {label}: {path}") from exc
        if stat.S_ISLNK(st.st_mode) or _is_junction(node):
            raise ValueError(f"Production {label} custody refuses symlink or junction: {node}")
        stats.append((node, st))
    file_st, parent_st = stats[0][1], stats[1][1]
    if not stat.S_ISREG(file_st.st_mode):
        raise ValueError(f"Production {label} must be a regular file: {path}")
    if any(not stat.S_ISDIR(st.st_mode) for _, st in stats[1:]):
        raise ValueError(f"Production {label} parent chain must contain real directories only: {path}")
    resolved = path.resolve(strict=True)
    fixed_root = expected_sel.parent
    if expect_selection:
        if resolved != expected_sel:
            raise ValueError(f"Production {label} must match allowlist custody path {expected_sel}: {path}")
    elif resolved.parent != fixed_root or resolved == expected_sel:
        raise ValueError(f"Production {label} must reside directly in allowlist custody folder {fixed_root}: {path}")
    if (file_st.st_mode & _WRITE_BITS) or (parent_st.st_mode & _WRITE_BITS):
        raise ValueError(f"Production {label} and allowlist folder must be read-only: {path}")
    for anc, ast in stats[1:]:
        if ast.st_mode & _GROUP_WORLD_WRITE_BITS:
            raise ValueError(f"Production {label} rejects group/world-writable parent directory: {anc}")
    return resolved

def _read_regular_bytes(path: Path, label: str, *, require_readonly: bool = False) -> bytes:
    target = Path(path)
    if _is_junction(target):
        raise ValueError(f"{label} must not be a symlink or junction: {target}")
    try:
        fd = os.open(target, os.O_RDONLY | _O_NOFOLLOW)
    except OSError as exc:
        msg = "must not be a symlink" if exc.errno == errno.ELOOP else ("missing" if exc.errno == errno.ENOENT else "unreadable")
        raise ValueError(f"{label} {msg}: {target}") from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or (require_readonly and (st.st_mode & _WRITE_BITS)):
            raise ValueError(f"{label} must be a {'read-only ' if require_readonly else ''}regular file: {target}")
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, "rb") as handle:
        return handle.read()

def _checked_relative_file(root: Path, relative: str, label: str) -> Path:
    if not isinstance(relative, str) or not relative.strip() or "\x00" in relative:
        raise ValueError(f"{label} requires a relative path")
    rel = Path(relative)
    if rel.anchor or not rel.parts or ".." in rel.parts:
        raise ValueError(f"{label} requires a relative path within its root: {relative}")
    cur = Path(root)
    for part in (*rel.parts, None):
        try:
            mode = cur.lstat().st_mode
        except FileNotFoundError as exc:
            raise ValueError(f"Missing {label}: {cur}") from exc
        if stat.S_ISLNK(mode) or _is_junction(cur):
            raise ValueError(f"{label} must not be a symlink or junction: {cur}")
        if part is None:
            if not stat.S_ISREG(mode):
                raise ValueError(f"{label} must be a regular file: {cur}")
            return cur
        if not stat.S_ISDIR(mode):
            raise ValueError(f"{label} path component must be a directory: {cur}")
        cur /= part
    raise ValueError(f"Invalid {label} path: {relative}")

def parse_plan_bytes(raw: bytes) -> ParsedPlanBytes:
    """Validate frozen plan bytes, Q1 amendment bytes, and optional canonical append bytes."""
    if not isinstance(raw, (bytes, bytearray)):
        raise TypeError("Plan snapshot must be bytes")
    raw, q1_end = bytes(raw), FROZEN_PLAN_SIZE + Q1_AMENDMENT_SIZE
    d11_end = q1_end + D11_AMENDMENT_SIZE
    end = d11_end + D12B_AMENDMENT_SIZE
    frozen, amendment, d11_amendment, d12b_amendment, app_raw = (
        raw[:FROZEN_PLAN_SIZE], raw[FROZEN_PLAN_SIZE:q1_end], raw[q1_end:d11_end],
        raw[d11_end:end], raw[end:],
    )
    f_sha, q_sha, d11_sha, d12b_sha = (
        hashlib.sha256(frozen).hexdigest(), hashlib.sha256(amendment).hexdigest(),
        hashlib.sha256(d11_amendment).hexdigest(), hashlib.sha256(d12b_amendment).hexdigest(),
    )
    if len(frozen) != FROZEN_PLAN_SIZE or not hmac.compare_digest(f_sha, FROZEN_PLAN_SHA256):
        raise ValueError("Calibration frozen plan bytes have changed")
    if len(amendment) != Q1_AMENDMENT_SIZE or not hmac.compare_digest(q_sha, Q1_AMENDMENT_SHA256):
        raise ValueError("Calibration requires the pinned dated Q1 amendment")
    if len(d11_amendment) != D11_AMENDMENT_SIZE or not hmac.compare_digest(d11_sha, D11_AMENDMENT_SHA256):
        raise ValueError("Calibration requires the pinned dated D11 amendment (after Q1 amendment)")
    if len(d12b_amendment) != D12B_AMENDMENT_SIZE or not hmac.compare_digest(d12b_sha, D12B_AMENDMENT_SHA256):
        raise ValueError("Calibration requires the pinned dated D12b amendment (after Q1 amendment and D11 amendment)")
    if not app_raw:
        return ParsedPlanBytes(hashlib.sha256(raw).hexdigest(), f_sha, q_sha, None)
    if b"\r" in app_raw:
        raise ValueError("Calibration approval append must use LF line endings only")
    try:
        match = APPROVAL_APPEND_RE.fullmatch(app_raw.decode("utf-8"))
    except UnicodeDecodeError as exc:
        raise ValueError("Calibration approval append must be valid UTF-8") from exc
    if match is None:
        raise ValueError("Calibration approval append does not match the canonical format")
    ts, man_sha, k1_str, crit, prop_sha = match.groups()
    k1_b, crit, prop_sha = _validate_k1_pair(k1_str == "true", crit, prop_sha, "Plan append")
    parsed_app = ParsedPlanAppend(canonical_timestamp(ts), man_sha, k1_b, crit, prop_sha, hashlib.sha256(app_raw).hexdigest())
    return ParsedPlanBytes(hashlib.sha256(raw).hexdigest(), f_sha, q_sha, parsed_app)


def _verify_owner_binding(selection_sha256: str, plan_append_sha256: str | None = None) -> dict[str, str]:
    pinned = PINNED_OWNER_APPROVAL_RECORD
    if pinned is None:
        raise ValueError("Production plan approval is dormant: PINNED_OWNER_APPROVAL_RECORD is None")
    if not isinstance(pinned, dict):
        raise ValueError("PINNED_OWNER_APPROVAL_RECORD must be a dated approval record dict")
    src = pinned.get("owner_approval_source")
    if not isinstance(src, str) or OWNER_ANSWER_PATH_RE.fullmatch(src) is None:
        raise ValueError(f"Production owner approval record must match research/owner_answer*.txt: {src!r}")
    verified = verify_dated_approval(
        REPO_ROOT, pinned, label="Calibration plan approval",
        prefix=OWNER_APPROVAL_DATE_PREFIX, line_kind="owner approval record",
    )
    raw = _read_regular_bytes(
        _checked_relative_file(Path(REPO_ROOT), verified["owner_approval_source"], "Calibration plan approval owner approval source"),
        "Calibration plan approval owner approval source",
    )
    if not hmac.compare_digest(hashlib.sha256(raw).hexdigest(), verified["owner_approval_source_sha256"]):
        raise ValueError("Calibration plan approval owner approval source SHA-256 mismatch")
    lines = raw.decode("utf-8").splitlines()
    sel_lines = [line for line in lines if line.startswith(OWNER_SELECTION_SHA_PREFIX)]
    if len(sel_lines) != 1 or not hmac.compare_digest(sel_lines[0], OWNER_SELECTION_SHA_PREFIX + selection_sha256):
        raise ValueError("Pinned owner approval record does not bind this release selection SHA-256")
    app_lines = [line for line in lines if line.startswith(OWNER_PLAN_APPEND_SHA_PREFIX)]
    if len(app_lines) != 1:
        raise ValueError("Pinned owner approval record must contain exactly one plan_append_sha256 line")
    pinned_app_sha = _match(app_lines[0][len(OWNER_PLAN_APPEND_SHA_PREFIX):], SHA256_RE, "owner approval record plan_append_sha256")
    if plan_append_sha256 is not None and not hmac.compare_digest(pinned_app_sha, plan_append_sha256):
        raise ValueError("Pinned owner approval record does not bind this plan approval append SHA-256")
    return verified


def load_release_selection(path=PRODUCTION_RELEASE_SELECTION_PATH, *, allow_test_fixture: bool = False) -> ReleaseSelection:
    """Load and validate an independently admitted detached owner release selection."""
    if type(allow_test_fixture) is not bool:
        raise TypeError("allow_test_fixture must be a bool")
    if not isinstance(path, (str, os.PathLike)) or not str(path).strip():
        raise ValueError("Release selection path must be a non-empty path")
    sel_path = Path(path)
    if not allow_test_fixture:
        sel_path = _require_production_custody(sel_path, "release selection", expect_selection=True)
    raw = _read_regular_bytes(sel_path, "release selection", require_readonly=not allow_test_fixture)
    obj = _json_object(raw, "release selection")
    if set(obj) != RELEASE_SELECTION_KEYS or obj["schema"] != RELEASE_SELECTION_SCHEMA:
        raise ValueError("Release selection keys or schema do not match contract")
    rec_rel = obj["plan_record_path"]
    if not isinstance(rec_rel, str) or not rec_rel.strip() or Path(rec_rel).anchor or ".." in Path(rec_rel).parts:
        raise ValueError(f"Release selection plan_record_path must stay within selection root: {rec_rel!r}")
    sel_sha = hashlib.sha256(raw).hexdigest()
    if not allow_test_fixture:
        _verify_owner_binding(sel_sha)
    return ReleaseSelection(obj["schema"], _match(obj["run_key"], RUN_KEY_RE, "release selection run_key"),
        _match(obj["plan_sha256"], SHA256_RE, "release selection plan_sha256"), rec_rel,
        _match(obj["plan_record_sha256"], SHA256_RE, "release selection plan_record_sha256"),
        sel_path.resolve(), sel_sha, allow_test_fixture)

def verify_plan_approval(plan_path=PLAN_PATH, *, release_selection=None, allow_test_fixture: bool = False,
                         expected_run_key: str | None = None) -> PlanApproval:
    """Verify plan bytes against a detached owner release selection and dated plan approval record."""
    if type(allow_test_fixture) is not bool:
        raise TypeError("allow_test_fixture must be a bool")
    if not allow_test_fixture:
        if expected_run_key is None:
            raise ValueError("Production plan approval requires an explicit expected_run_key")
        expected_run_key = _match(expected_run_key, RUN_KEY_RE, "expected_run_key")
    elif expected_run_key is not None:
        expected_run_key = _match(expected_run_key, RUN_KEY_RE, "expected_run_key")
    if release_selection is None:
        if allow_test_fixture:
            raise ValueError("Plan approval requires an explicit detached release_selection")
        sel = load_release_selection(PRODUCTION_RELEASE_SELECTION_PATH, allow_test_fixture=False)
    elif isinstance(release_selection, ReleaseSelection):
        if release_selection.test_fixture and not allow_test_fixture:
            raise ValueError("Production ingress rejects test-fixture release selections")
        sel = load_release_selection(release_selection.selection_path, allow_test_fixture=allow_test_fixture)
        bound = (sel.schema, sel.run_key, sel.plan_sha256, sel.plan_record_path, sel.plan_record_sha256, sel.selection_path)
        given = (release_selection.schema, release_selection.run_key, release_selection.plan_sha256,
                 release_selection.plan_record_path, release_selection.plan_record_sha256, release_selection.selection_path)
        if bound != given or not isinstance(release_selection.selection_sha256, str) or not hmac.compare_digest(sel.selection_sha256, release_selection.selection_sha256):
            raise ValueError("Release selection bytes or fields changed after loading")
    elif isinstance(release_selection, (str, os.PathLike)):
        sel = load_release_selection(release_selection, allow_test_fixture=allow_test_fixture)
    else:
        raise TypeError("release_selection must be a ReleaseSelection, path, or None")
    if expected_run_key is not None and not hmac.compare_digest(sel.run_key, expected_run_key):
        raise ValueError(f"Release selection run_key {sel.run_key!r} != expected {expected_run_key!r}")
    rec_path = _checked_relative_file(sel.selection_path.parent, sel.plan_record_path, "plan approval record")
    if not allow_test_fixture:
        rec_path = _require_production_custody(rec_path, "plan approval record", expect_selection=False)
    rec_raw = _read_regular_bytes(rec_path, "plan approval record", require_readonly=not allow_test_fixture)
    rec_sha = hashlib.sha256(rec_raw).hexdigest()
    if not hmac.compare_digest(rec_sha, sel.plan_record_sha256):
        raise ValueError("Plan approval record SHA-256 mismatch against release selection")
    rec = _json_object(rec_raw, "plan approval record")
    if set(rec) != PLAN_RECORD_KEYS or rec["schema"] != PLAN_APPROVAL_SCHEMA:
        raise ValueError("Plan approval record keys or schema do not match contract")
    rec_k1, rec_crit, rec_prop = _validate_k1_pair(rec["k1_reproduction_approved"], rec["k1_reproduction_criterion"], rec["k1_proposal_sha256"], "Plan approval record")
    parsed = parse_plan_bytes(_read_regular_bytes(Path(plan_path), "calibration plan"))
    if parsed.append is None:
        raise ValueError("Calibration plan is pending (no canonical owner approval append)")
    app = parsed.append
    checks = (
        (hmac.compare_digest(_match(rec["run_key"], RUN_KEY_RE, "record run_key"), sel.run_key), "Plan approval record run_key mismatch"),
        (hmac.compare_digest(parsed.plan_sha256, sel.plan_sha256) and hmac.compare_digest(parsed.plan_sha256, _match(rec["plan_sha256"], SHA256_RE, "record plan_sha256")), "Calibration plan SHA-256 mismatch"),
        (hmac.compare_digest(app.append_sha256, _match(rec["plan_append_sha256"], SHA256_RE, "record plan_append_sha256")), "Calibration plan append SHA-256 mismatch"),
        (hmac.compare_digest(app.owner_approval, canonical_timestamp(rec["owner_approval"])), "Calibration plan owner_approval timestamp mismatch"),
        (hmac.compare_digest(app.input_manifest_sha256, _match(rec["input_manifest_sha256"], SHA256_RE, "record input_manifest_sha256")), "Calibration plan input_manifest_sha256 mismatch"),
        (app.k1_reproduction_approved is rec_k1 and app.k1_criterion == rec_crit and app.k1_proposal_sha256 == rec_prop, "Calibration plan K1 approval tuple mismatch"),
    )
    for ok, msg in checks:
        if not ok:
            raise ValueError(msg)
    if not allow_test_fixture:
        _verify_owner_binding(sel.selection_sha256, app.append_sha256)
    return PlanApproval(sel.run_key, app.owner_approval, parsed.plan_sha256, app.append_sha256, app.input_manifest_sha256,
                        app.k1_reproduction_approved, app.k1_criterion, app.k1_proposal_sha256, sel.selection_sha256, rec_sha, allow_test_fixture)

def verify_dated_approval(root, record, *, label, prefix, line_kind, suffix=""):
    """Verify a dated owner approval record and its pinned source file bytes within root."""
    if not isinstance(record, dict) or record.keys() != DATED_APPROVAL_KEYS or not isinstance(record["owner_approval_source"], str) or not record["owner_approval_source"].strip():
        raise ValueError(f"{label} requires a dated owner approval and source file SHA-256")
    canonical_date(record["owner_approval"])
    expected_sha = _match(record["owner_approval_source_sha256"], SHA256_RE, f"{label} owner approval source SHA-256")
    content = _read_regular_bytes(_checked_relative_file(Path(root), record["owner_approval_source"], f"{label} owner approval source"), f"{label} owner approval source")
    if not hmac.compare_digest(hashlib.sha256(content).hexdigest(), expected_sha):
        raise ValueError(f"{label} owner approval source SHA-256 mismatch")
    try:
        lines = [line for line in content.decode("utf-8").splitlines() if line.startswith(prefix)]
    except UnicodeDecodeError as exc:
        raise ValueError(f"{label} owner approval source must be valid UTF-8") from exc
    if lines != [prefix + record["owner_approval"] + suffix]:
        raise ValueError(f"{label} owner approval source must contain the canonical dated {line_kind}")
    return record.copy()
