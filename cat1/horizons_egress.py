"""Dedicated Horizons egress gate, primary-input re-derivation, and D8/D10 verifiers."""

import ast
import atexit
import base64
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
from types import MappingProxyType
from urllib.parse import quote
from uuid import uuid4

from astropy.utils import iers

from . import config as cfg, egress

# Rule 28: docs/PREREGISTRATION.md:113-130 (sec. "3. Moving objects": 200-asteroid control and 120 arcsec re-check).
# Preregistered before DR4 rebuild (class tokens chosen after seeing DR4 data).
HORIZONS_CONTROL_CLASS = "control_200"
HORIZONS_PREFILTER_CLASS = "prefilter_recheck"
HORIZONS_ALLOWED_CLASSES = frozenset({HORIZONS_CONTROL_CLASS, HORIZONS_PREFILTER_CLASS})

# Rule 28: JSON reply field signature.version (searched 2026-12-11 in research/horizons_doc_snapshot_20261208/SNAPSHOT.txt).
# No source found in the doc snapshot; value observed in 200 of 200 live replies of run
# h6p1f-phase1r-20261211T105955.133402083Z-a5802c4f (control.parquet, job.log lines 4784-4794 and 4813),
# chosen after seeing DR4-run replies. The staged control.parquet contains 200 rows.
HORIZONS_API_VERSION = "1.2"

# Rule 28: JSON reply field signature.source. No source found in the local JPL excerpt
# research/horizons_doc_snapshot_20261208/SNAPSHOT.txt or in the staged H6P1F control output
# (searched 2026-12-11). Expected API identifier; chosen after seeing DR4 data.
HORIZONS_API_SOURCE = "NASA/JPL Horizons API"

# Rule 28: No source found (searched 2026-12-08 across research/horizons_doc_snapshot_20261208/SNAPSHOT.txt,
# docs/EGRESS.md, cat1/egress.py:328-350; 4 MiB streaming response ceiling matching internal inventory cap).
# Chosen after seeing DR4 data (before live Horizons run; operational memory-safety bound).
HORIZONS_MAX_RESPONSE_BYTES = 4_194_304

# Rule 28: No source found (searched 2026-12-08 across research/horizons_doc_snapshot_20261208/SNAPSHOT.txt
# and repo docs; internal schema versions and max attempts matching cat1/moving_objects.py:430).
# Chosen after seeing DR4 data (before live Horizons run).
HORIZONS_PREFILTER_PLAN_SCHEMA_VERSION = 1
HORIZONS_MANIFEST_SCHEMA_VERSION = 1
HORIZONS_MAX_ATTEMPTS = 5

# Rule 28: docs/PREREGISTRATION.md:123 ("control set of 200 numbered asteroids") and
# research/horizons_doc_snapshot_20261208/SNAPSHOT.txt (horizons.html, sha256 6ca45d9c222d6e5c,
# sec. "COMMAND Parameter": "numbered asteroids can be selected with the IAU number followed by a semicolon (;)").
# Exact 8-digit cap ({0,7}): no source found (searched 2026-12-08 across SNAPSHOT.txt and repo docs).
# Scope preregistered; 8-digit cap chosen after seeing DR4 data.
HORIZONS_CONTROL_COMMAND = re.compile(r"'[1-9][0-9]{0,7};'")

# Rule 28: Internal private-bucket prefixes separating candidate-derived plans/manifests from research/
# (AGENTS.md invariant 7) and checkpoint/lock paths (docs/design/HORIZONS_OPENING_DESIGN.md Appendix B.3/B.4).
# No source found (searched 2026-12-08 across SNAPSHOT.txt and repo docs); chosen after seeing DR4 data.
HORIZONS_PLAN_PREFIX = "v1_release/horizons_plans/"
HORIZONS_MANIFEST_PREFIX = "v1_release/horizons_ledger/manifests/"
HORIZONS_LEDGER_PREFIX = "v1_release/horizons_ledger/"
HORIZONS_CHECKPOINTS_PREFIX = "v1_release/moving_horizons_checkpoints/"
HORIZONS_RUN_LOCKS_PREFIX = HORIZONS_LEDGER_PREFIX + "run_locks/"
HORIZONS_MPCORB_SNAPSHOTS_PREFIX = "v1_release/moving_mpcorb_snapshots/"
HORIZONS_GENERATION_RE = re.compile(r"[1-9][0-9]{0,19}")
HORIZONS_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")

# Rule 28: HTTP status codes used by JPL Horizons API and GCS create-only/read API.
# 200: research/horizons_doc_snapshot_20261208/SNAPSHOT.txt (horizons.html, sha256 6ca45d9c222d6e5c,
# sec. "HTTP Response Codes": "200", opened 2026-12-08).
# 404: Standard HTTP 404 Not Found (RFC 9110 sec. 15.5.5) for absent GCS object.
# 412: Standard HTTP 412 Precondition Failed (RFC 9110 sec. 15.5.13) on GCS ifGenerationMatch=0 race (cat1/egress.py:687).
HORIZONS_HTTP_OK_STATUS = 200
HORIZONS_HTTP_NOT_FOUND_STATUS = 404
HORIZONS_LEDGER_CONFLICT_STATUS = 412

# Rule 28: No source found (searched 2026-12-08 across research/horizons_doc_snapshot_20261208/SNAPSHOT.txt,
# docs/EGRESS.md, cat1/egress.py:328-350,666-688,877,886, cat1/moving_objects.py:471; operational GCS metadata,
# pagination, run-lock sequence, base64 commit-envelope, error-summary, and owner-only file-mode bounds
# matching design Appendix C.3). Chosen after seeing DR4 data (before live Horizons run).
HORIZONS_LEDGER_META_MAX_BYTES = 16_384
HORIZONS_LEDGER_MAX_PAGES = 20
HORIZONS_MAX_RUN_LOCKS = 9999
HORIZONS_COMMIT_MAX_BYTES = 6_291_456
HORIZONS_ERROR_SUMMARY_CHARS = 300
HORIZONS_DIR_MODE = 0o700
HORIZONS_FILE_MODE = 0o600

# Rule 28: No source found (searched 2026-12-09 across research/horizons_doc_snapshot_20261208/SNAPSHOT.txt,
# cloud/launch.py, docs/EGRESS.md, docs/design/HORIZONS_OPENING_DESIGN.md, and docs/OWNER_DECISIONS_INDEX.md;
# 1800 s default and minimum run-lock max_run_seconds bound tying holder expiry at
# max_run_seconds - HORIZONS_RUN_LOCK_SAFETY_MARGIN_S, launch --max-run <= max_run_seconds, and
# preemption reconciliation age >= max_run_seconds). Chosen after seeing DR4 data (before live Horizons run).
HORIZONS_RUN_LOCK_MAX_AGE_S = 1800

# Rule 28: No source found (searched 2026-12-09 across research/horizons_doc_snapshot_20261208/SNAPSHOT.txt,
# cloud/launch.py, docs/EGRESS.md, and docs/design/HORIZONS_OPENING_DESIGN.md; operational lock-expiry
# safety margin strictly exceeding the 135 s sum of cat1/moving_objects.HORIZONS_TIMEOUT_S = (15, 120)
# plus 45 s headroom for GCS ledger writes and clock skew, so a lock holder stops before another run
# may reconcile the lock at max_run_seconds). Chosen after seeing DR4 data (before live Horizons run).
HORIZONS_RUN_LOCK_SAFETY_MARGIN_S = 180

# Rule 28: Operational runtime environment variable names tying cloud/launch.py --max-run-duration
# and cloud/startup.sh GAIA_VM_WORKER=1 to the Horizons run lock (no numeric threshold; chosen
# 2026-12-09 after seeing DR4 data, before live Horizons run).
HORIZONS_LAUNCH_MAX_RUN_ENV = "GAIA_JOB_MAX_RUN_S"
HORIZONS_VM_WORKER_ENV = "GAIA_VM_WORKER"

# Rule 28: No source found (searched 2026-12-08 across research/horizons_doc_snapshot_20261208/SNAPSHOT.txt,
# docs/EGRESS.md, and cat1/moving_objects.py:297; operational memory-safety ceiling 256 MiB and 1 MiB streaming
# chunk matching moving_objects.snapshot for content-addressed MPCORB.DAT.gz recovery).
# Chosen after seeing DR4 data (before live Horizons run).
HORIZONS_MPCORB_MAX_BYTES = 268_435_456
HORIZONS_MPCORB_CHUNK_BYTES = 1_048_576

# Rule 28: Forbidden credential names from AGENTS.md:224-226 and PROMPT.txt invariant 7
# (.gcs-worker-key*, access_tokens.db, .gcloud*, .env*, auth.json, .credentials*, credentials.json, ..);
# exact cache filename regex layout: no source found (searched 2026-12-08 across
# research/horizons_doc_snapshot_20261208/SNAPSHOT.txt and repo docs).
# Credential rules from AGENTS.md; cache filename regexes chosen after seeing DR4 data (before live Horizons run).
HORIZONS_SEED_ALLOWLIST_PATTERNS = (
    re.compile(r"horizons/[0-9a-f]{64}(?:\.meta)?\.json"),
)
HORIZONS_SEED_FORBIDDEN_NAMES = (
    ".gcs-worker-key",
    "access_tokens.db",
    ".gcloud",
    ".env",
    "auth.json",
    ".credentials",
    "credentials.json",
    "..",
)

# Rule 28: Closed run-lock release status vocabulary and path/record schemas
# (docs/design/HORIZONS_OPENING_DESIGN.md Appendix B.3/B.4; no numeric thresholds).
HORIZONS_RUN_LOCK_RELEASE_STATUSES = frozenset({"released", "reconciled_after_preemption"})
_RUN_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
_REQUEST_ID_RE = re.compile(r"[0-9a-f]{32}")
_RUN_LOCK_NAME_RE = re.compile(r"lock_([0-9]{4})\.(claim|release)\.json")
_ATTEMPT_NAME_RE = re.compile(r"attempt_([0-9]{2})\.json")
_RECONCILE_NAME_RE = re.compile(r"reconcile_([0-9a-f]{32})\.json")
_ATTEMPT_KEYS = frozenset({
    "attempt_id", "request_id", "attempt", "run_id", "params_sha256", "command", "tlist",
    "mpcorb_sha256", "approval_reference", "approval_sha256", "code_sha", "pre_log_uri", "utc_started",
})
_POST_LOG_KEYS = frozenset({
    "request_id", "attempt_id", "utc_completed", "attempt", "approval_reference", "approval_sha256",
    "http_status", "api_version", "response_sha256", "response_bytes", "outcome", "error",
})
_COMMIT_KEYS = frozenset({
    "params_sha256", "request_class", "designation", "epochs_jd_utc", "mpcorb_sha256",
    "approval_reference", "approval_sha256", "code_sha", "attempt_id", "request_id", "attempt",
    "fetched_utc", "http_status", "api_version", "response_sha256", "response_bytes",
    "horizons_url", "response_body_b64",
})
_ANSWERED_KEYS = frozenset({
    "params_sha256", "request_class", "designation", "epochs_jd_utc", "mpcorb_sha256",
    "approval_reference", "approval_sha256", "code_sha", "attempt_id", "request_id",
    "commit_uri", "commit_generation", "api_version", "response_sha256", "response_bytes", "utc_answered",
})

# Rule 28: Owner decision D10 = (b) neutral contact record (owner_answer_20261208_d10_address.txt,
# held outside the repository; SHA-256 measured 2026-12-08 by p11a1). Committed digest pin only;
# the record file and contact address are never stored in the public repository.
HORIZONS_D10_RECORD_SHA256 = "4bf02404f9b76cb110d8ca5a4953fc2fd4e51fb584a3c30599ab9bc89a38f86a"

# Rule 28: owner E10REPIN = (a), 2026-12-10 (answer file at HORIZONS_REPIN_E10REPIN_ANSWER_PATH, verified by SHA-256 at run
# time; verbatim "Ja, C94 deckt die Neu-Pinnung mit gleichem Umfang"): the owner go C94 for E10
# (research/owner_answer_20261209_e9_e10_go.txt, verbatim "E10 Kontrolllauf 200 Asteroiden ... erlaubnis erteilt") covers
# re-binding the SAME Pin 1 scope to a newer reviewed parent. No numeric thresholds: closed record keys and roles,
# chosen after seeing DR4 data.
# Keys a re-pin record may change relative to its prior record; every other key is scope and must be identical.
HORIZONS_REPIN_MUTABLE_KEYS = frozenset({"date", "reviewed_parent", "prior_horizons_approval", "source_records"})
# Rule 28: same owner E10REPIN = (a) and C94 records; the two owner-go references every re-pin record appends to the
# Pin 1 source_records (path and sha256 verified), chosen after seeing DR4 data.
HORIZONS_REPIN_ROLE_C94 = "repin_owner_go_c94"
HORIZONS_REPIN_ROLE_E10REPIN = "repin_owner_e10repin"
HORIZONS_REPIN_C94_ANSWER = (
    "research/owner_answer_20261209_e9_e10_go.txt",
    "c5a92642118db41c174414ae18670508af0fe0022cee08f59a8c2f1fd2ce1a9a",
)
HORIZONS_REPIN_E10REPIN_ANSWER_PATH = "research/owner_answer_20261210_e10repin_e10sec.txt"
# Rule 28: AGENTS.md "Hard rules", fifth exception and research/owner_answer_20261207_test3_a_horizons.txt:17
# ("the asteroid designation, the exact transit epoch and the observer Gaia (500@-139479)"); E10REPIN scope "observer 500@-139479".
HORIZONS_REPIN_OBSERVER_CENTER = "'500@-139479'"

# Rule 28: Operational runtime interface naming the external owner-held D10 record path and
# in-memory contact substitution placeholder (no numeric threshold; chosen 2026-12-08 before live Horizons run).
HORIZONS_D10_RECORD_ENV = "HORIZONS_D10_RECORD_PATH"
HORIZONS_D10_CONTACT_TOKEN = "{d10_contact}"

# Rule 28: Operational runtime environment variable for the configured D10 Secret Manager secret name
# (must match egress.HORIZONS_D10_SECRET_NAME; no numeric threshold). No source found (searched 2026-12-09
# across docs/EGRESS.md, docs/ARCHIVAL.md, and docs/design/HORIZONS_OPENING_DESIGN.md); chosen after seeing
# DR4 data (before live Horizons run).
HORIZONS_D10_SECRET_ENV = "HORIZONS_D10_SECRET_NAME"

# Rule 28: OAuth2 bearer token character class matching cat1/egress.py:1016 and cloud/atlas_job.py:239
# (RFC 6750 sec. 2.1 b68token syntax, no numeric threshold; reused 2026-12-09 before live Horizons run).
_GOOGLE_TOKEN_RE = re.compile(r"[A-Za-z0-9._~+/-]+=*")

# Rule 28: Standard HTTP 3xx redirection status range (RFC 9110 sec. 15.4); redirects forbidden by
# docs/EGRESS.md:5-6 ("Sessions do not ... follow redirects"). Standard HTTP protocol range.
HORIZONS_HTTP_REDIRECT_RANGE = (300, 399)

# Rule 28: Class 1 derivation-source policy contract (docs/design/HORIZONS_OPENING_DESIGN.md Appendix B.1;
# forbids "caller" and "same record" sources; no numeric threshold).
HORIZONS_DERIVATION_SOURCES = frozenset({
    "active_file_hash", "active_file_proof", "pinned_file_recompute", "pinned_owner_record",
    "pinned_private_plan", "pinned_history_table", "ledger_or_pinned_manifest",
    "receipt_verified_body", "wire_request_param",
})
HORIZONS_GATE_INPUTS = (
    {"name": "active_mpcorb_sha256", "consumed_by": ("bind_horizons_coverage",), "derivation_source": "active_file_hash"},
    {"name": "active_gaia_gate_record_sha256", "consumed_by": ("bind_horizons_coverage", "bind_horizons_prefilter_evidence"), "derivation_source": "active_file_hash"},
    {"name": "active_gaia_flp_sha256", "consumed_by": ("bind_horizons_coverage", "bind_horizons_prefilter_evidence"), "derivation_source": "active_file_hash"},
    {"name": "active_de440s_sha256", "consumed_by": ("bind_horizons_coverage", "bind_horizons_prefilter_evidence"), "derivation_source": "active_file_hash"},
    {"name": "gaia_spice_gates_accepted", "consumed_by": ("bind_horizons_coverage",), "derivation_source": "active_file_proof"},
    {"name": "derived_control_pairs", "consumed_by": ("bind_horizons_coverage", "_check_horizons_request"), "derivation_source": "pinned_file_recompute"},
    {"name": "derived_control_epochs_tdb", "consumed_by": ("bind_horizons_coverage",), "derivation_source": "pinned_file_recompute"},
    {"name": "n_control_epochs_with_gaia", "consumed_by": ("bind_horizons_coverage",), "derivation_source": "pinned_file_recompute"},
    {"name": "pinned_predicted_positions", "consumed_by": ("bind_horizons_coverage", "bind_horizons_prefilter_evidence"), "derivation_source": "pinned_owner_record"},
    {"name": "horizons_control_receipts", "consumed_by": ("bind_horizons_prefilter_evidence", "verify_horizons_cache_receipt", "verify_horizons_control_replay"), "derivation_source": "ledger_or_pinned_manifest"},
    {"name": "control_horizons_coords", "consumed_by": ("bind_horizons_prefilter_evidence", "verify_horizons_control_replay"), "derivation_source": "receipt_verified_body"},
    {"name": "control_accepted", "consumed_by": ("bind_horizons_prefilter_evidence", "verify_horizons_control_replay", "_check_horizons_request"), "derivation_source": "pinned_file_recompute"},
    {"name": "pinned_plan_pairs", "consumed_by": ("bind_horizons_prefilter_evidence", "_check_horizons_request"), "derivation_source": "pinned_private_plan"},
    {"name": "originating_approval_record", "consumed_by": ("verify_horizons_cache_receipt", "verify_horizons_control_replay"), "derivation_source": "pinned_history_table"},
    {"name": "gaia_limit_approval", "consumed_by": ("verify_gaia_sso_limit_approval", "verify_horizons_approval"), "derivation_source": "pinned_owner_record"},
    {"name": "user_agent", "consumed_by": ("verify_d10_user_agent", "verify_horizons_approval", "_check_horizons_request"), "derivation_source": "pinned_owner_record"},
    {"name": "wire_command_and_tlist", "consumed_by": ("_check_horizons_request",), "derivation_source": "wire_request_param"},
)

# Rule 28: Closed JSON schema field sets for Horizons owner-go records and volume caps
# (docs/design/HORIZONS_OPENING_DESIGN.md Appendix B.2; no numeric thresholds).
_OWNER_GO_KEYS = frozenset({
    "purpose", "date", "decision", "allowed_classes", "reviewed_parent", "prior_horizons_approval",
    "source_records", "user_agent", "gaia_limit_approval_sha256", "control_draw_binding", "volume_caps",
})
_CAP_A_KEYS = frozenset({"max_logical_requests", "max_target_epochs", "max_per_pair_attempts", "max_http_attempts"})
_CAP_B_KEYS = _CAP_A_KEYS | frozenset({
    "demand_path", "demand_sha256", "plan_object", "plan_generation", "plan_bytes", "plan_sha256", "measured_date",
})

# Rule 28: H2 = (a) "SPICE everywhere" 3-hash control_draw_binding keys replacing the legacy SsoObservation hash
# (research/owner_answer_20261208_h2_confirm.txt, research/spice/gaiapos1b_report.md sec. 3; no numeric thresholds;
# chosen after seeing DR4 coverage, before live Horizons run).
_SPICE_BINDING_KEYS = ("gaia_gate_record_sha256", "gaia_flp_sha256", "de440s_sha256")
_BINDING_KEYS = frozenset({
    "mpcorb_sha256", "mpcorb_snapshot_uri", *_SPICE_BINDING_KEYS, "control_start", "control_stop",
    "control_n", "control_seed", "pairs_sha256", "pairs", "predicted_positions_sha256", "predicted_positions",
})


def _spice_hashes_dict(gate_record_sha256, gaia_flp_sha256, de440s_sha256):
    return {
        "gaia_gate_record_sha256": gate_record_sha256,
        "gaia_flp_sha256": gaia_flp_sha256,
        "de440s_sha256": de440s_sha256,
    }


def _binding_spice_hashes(binding):
    return {k: binding[k] for k in _SPICE_BINDING_KEYS}


def _is_valid_spice_hashes(hashes):
    return (
        isinstance(hashes, (dict, MappingProxyType))
        and set(hashes) == set(_SPICE_BINDING_KEYS)
        and all(isinstance(hashes[k], str) and egress.HEX_SHA256.fullmatch(hashes[k]) is not None
                for k in _SPICE_BINDING_KEYS)
    )


def canonical_json_sha256(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def _valid_iso_date(value):
    return isinstance(value, str) and date.fromisoformat(value).isoformat() == value


def _check_regular_path(path, *, expect_dir=False):
    target = Path(path)
    if target.is_symlink() or any(parent.is_symlink() for parent in target.parents):
        raise egress.Denied("Horizons input path cannot contain a symlink")
    if expect_dir:
        if not target.is_dir():
            raise egress.Denied("Missing Horizons cache directory")
    elif not target.is_file():
        raise egress.Denied("Missing Horizons regular input file")
    return target


def _regular_file_bytes(path):
    return _check_regular_path(path).read_bytes()


def _regular_file_sha256(path):
    with _check_regular_path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _min_control_agree():
    return math.ceil(cfg.SSO_CONTROL_N * cfg.SSO_CONTROL_SHARE)


def _effective_d10_path(session, d10_record_path):
    if d10_record_path is not None:
        return d10_record_path
    if isinstance(session, egress.Session):
        return session._horizons_d10_record_path
    return None


def _repo_roots():
    return (
        Path(os.path.abspath(str(egress.ROOT))),
        Path(egress.ROOT).resolve(),
        Path(__file__).resolve().parents[1],
    )


def _is_inside_repo(target):
    candidates = (Path(os.path.abspath(str(target))), target.resolve())
    return any(cand.is_relative_to(root) for cand in candidates for root in _repo_roots())


@egress.policy_gate
def read_d10_record(d10_record_path=None, *, expected_sha256=None):
    raw_path = os.environ.get(HORIZONS_D10_RECORD_ENV) if d10_record_path is None else d10_record_path
    if not isinstance(raw_path, (str, Path)):
        raise egress.Denied("HORIZONS_D10_RECORD_UNSET")
    if isinstance(raw_path, str) and not raw_path.strip():
        raise egress.Denied("HORIZONS_D10_RECORD_UNSET")
    target = Path(raw_path)
    if _is_inside_repo(target):
        raise egress.Denied("HORIZONS_D10_RECORD_INSIDE_REPO")
    if target.is_symlink() or any(parent.is_symlink() for parent in target.parents):
        raise egress.Denied("Horizons input path cannot contain a symlink")
    if not target.is_file():
        raise egress.Denied("HORIZONS_D10_RECORD_MISSING")
    pin = HORIZONS_D10_RECORD_SHA256
    if not isinstance(pin, str) or not egress.HEX_SHA256.fullmatch(pin):
        raise egress.Denied("HORIZONS_D10_RECORD_HASH_MISMATCH")
    if expected_sha256 is not None and expected_sha256 != pin:
        raise egress.Denied("HORIZONS_D10_RECORD_HASH_MISMATCH")
    raw = target.read_bytes()
    if hashlib.sha256(raw).hexdigest() != pin:
        raise egress.Denied("HORIZONS_D10_RECORD_HASH_MISMATCH")
    return raw


def _resolve_d10_secret_name(secret_name=None):
    raw = os.environ.get(HORIZONS_D10_SECRET_ENV) if secret_name is None else secret_name
    candidate = egress.HORIZONS_D10_SECRET_NAME if raw is None else raw
    if not isinstance(candidate, str) or not candidate.strip() or candidate != candidate.strip():
        raise egress.Denied("HORIZONS_D10_SECRET_NAME_INVALID") from None
    if candidate != egress.HORIZONS_D10_SECRET_NAME:
        raise egress.Denied("HORIZONS_D10_SECRET_NAME_MISMATCH") from None
    return candidate


def fetch_d10_record_from_secret_manager(*, secret_name=None, http=None, timeout=None):
    """Read the D10 contact record from GCP Secret Manager via VM metadata auth (fail closed)."""
    from . import moving_objects as mo

    _resolve_d10_secret_name(secret_name)
    eff_timeout = mo.HORIZONS_TIMEOUT_S if timeout is None else timeout
    own_http = http is None
    client = egress.Session("google_project") if own_http else http
    status, secret_doc = None, None
    try:
        try:
            with client.get(egress.METADATA + "instance/service-accounts/default/token",
                            headers={"Metadata-Flavor": "Google", "Accept-Encoding": "identity"},
                            allow_redirects=False, timeout=eff_timeout) as meta_resp:
                if (meta_resp.status_code != HORIZONS_HTTP_OK_STATUS
                        or meta_resp.headers.get("Metadata-Flavor") != "Google"):
                    raise ValueError
                meta_doc = meta_resp.json()
                access = meta_doc.get("access_token") if isinstance(meta_doc, dict) else None
                if not isinstance(access, str) or _GOOGLE_TOKEN_RE.fullmatch(access) is None:
                    raise ValueError
            with client.get(egress.HORIZONS_D10_SECRET,
                            headers={"Authorization": f"Bearer {access}", "Accept-Encoding": "identity"},
                            allow_redirects=False, timeout=eff_timeout) as secret_resp:
                status = secret_resp.status_code
                if status == HORIZONS_HTTP_OK_STATUS:
                    secret_doc = secret_resp.json()
        except Exception:
            raise egress.Denied("HORIZONS_D10_SECRET_READ_FAILED") from None
    finally:
        if own_http:
            client.close()
    if status == HORIZONS_HTTP_NOT_FOUND_STATUS:
        raise egress.Denied("HORIZONS_D10_SECRET_MISSING") from None
    if status != HORIZONS_HTTP_OK_STATUS:
        raise egress.Denied("HORIZONS_D10_SECRET_READ_FAILED") from None
    payload = secret_doc.get("payload") if isinstance(secret_doc, dict) else None
    if not isinstance(payload, dict):
        raise egress.Denied("HORIZONS_D10_SECRET_READ_FAILED") from None
    encoded = payload.get("data")
    if encoded is None or encoded == "":
        raise egress.Denied("HORIZONS_D10_SECRET_EMPTY") from None
    if not isinstance(encoded, str) or len(encoded) > HORIZONS_LEDGER_META_MAX_BYTES * 2:
        raise egress.Denied("HORIZONS_D10_SECRET_READ_FAILED") from None
    try:
        raw = base64.b64decode(encoded, validate=True)
    except Exception:
        raise egress.Denied("HORIZONS_D10_SECRET_READ_FAILED") from None
    if len(raw) > HORIZONS_LEDGER_META_MAX_BYTES:
        raise egress.Denied("HORIZONS_D10_SECRET_READ_FAILED") from None
    if not raw or not raw.strip():
        raise egress.Denied("HORIZONS_D10_SECRET_EMPTY") from None
    pin = HORIZONS_D10_RECORD_SHA256
    if not isinstance(pin, str) or not egress.HEX_SHA256.fullmatch(pin) or hashlib.sha256(raw).hexdigest() != pin:
        raise egress.Denied("HORIZONS_D10_RECORD_HASH_MISMATCH") from None
    return raw


def _resolve_d10_temp_base(temp_dir=None):
    if temp_dir is None:
        return None
    if not isinstance(temp_dir, (str, Path)) or (isinstance(temp_dir, str) and not temp_dir.strip()):
        raise egress.Denied("HORIZONS_D10_TEMP_DIR_INVALID") from None
    base = Path(temp_dir)
    if _is_inside_repo(base) or base.is_symlink() or any(p.is_symlink() for p in base.parents) or not base.is_dir():
        raise egress.Denied("HORIZONS_D10_TEMP_DIR_INVALID") from None
    return base


def needs_d10_staging(*, live_classes=frozenset(), receipt_source=None, d10_record_path=None):
    """Return True when the Horizons run requires D10 staging/verification before any request."""
    if receipt_source is not None and not isinstance(receipt_source, tuple):
        from .h6_private import _Use
        if type(receipt_source) is _Use:
            receipt_source._active()
            if live_classes or d10_record_path is not None:
                raise ValueError("Mixed H6P1G provenance")
            # Producer D10 must already have been validated by the isolated
            # issuer. The consumer has no need for a second secret access.
            return False
    return bool(live_classes) or (
        receipt_source is not None and d10_record_path is None
        and HORIZONS_D10_RECORD_ENV not in os.environ
        and os.environ.get(HORIZONS_VM_WORKER_ENV) == "1"
    )


@contextmanager
def staged_d10_record(*, d10_record_path=None, secret_name=None, http=None, temp_dir=None, timeout=None):
    """Stage the verified D10 record into a mode-0600 private temp file deleted at exit, or verify an existing path."""
    from . import fetch_routed

    if d10_record_path is not None or HORIZONS_D10_RECORD_ENV in os.environ:
        read_d10_record(d10_record_path=d10_record_path)
        yield Path(os.environ[HORIZONS_D10_RECORD_ENV] if d10_record_path is None else d10_record_path)
        return
    raw = fetch_d10_record_from_secret_manager(secret_name=secret_name, http=http, timeout=timeout)
    base_dir = _resolve_d10_temp_base(temp_dir)
    target = None

    def _unlink_target():
        if target is not None:
            try:
                os.unlink(target)
            except OSError:
                pass

    try:
        ws_ctx = fetch_routed.private_workspace(*_repo_roots(), prefix="horizons-d10-", base=base_dir)
        work = ws_ctx.__enter__()
    except Exception:
        raise egress.Denied("HORIZONS_D10_TEMP_DIR_INVALID") from None

    atexit.register(_unlink_target)
    try:
        try:
            priv_dir = Path(work)
            os.chmod(priv_dir, HORIZONS_DIR_MODE)
            target = priv_dir / "d10_record.txt"
            fd = os.open(str(target), os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, HORIZONS_FILE_MODE)
            stream = None
            try:
                os.fchmod(fd, HORIZONS_FILE_MODE)
                stream = os.fdopen(fd, "wb")
                stream.write(raw)
                stream.flush()
            finally:
                stream.close() if stream is not None else os.close(fd)
        except Exception:
            raise egress.Denied("HORIZONS_D10_TEMP_WRITE_FAILED") from None
        read_d10_record(d10_record_path=target)
        yield target
    finally:
        _unlink_target()
        atexit.unregister(_unlink_target)
        try:
            ws_ctx.__exit__(None, None, None)
        except OSError:
            pass


def _check_d10_user_agent(user_agent, d10_raw, *, require_active_pin):
    if (not isinstance(user_agent, str) or not user_agent.strip() or user_agent != user_agent.strip()
            or any(not ch.isprintable() for ch in user_agent)
            or user_agent.lower().startswith("python-urllib3/")):
        raise egress.Denied("HORIZONS_USER_AGENT_INVALID")
    if require_active_pin and egress.HORIZONS_USER_AGENT != user_agent:
        raise egress.Denied("HORIZONS_USER_AGENT_MISMATCH")
    try:
        doc = json.loads(d10_raw, object_pairs_hook=egress.unique_fields)
    except ValueError:
        doc = None
    if isinstance(doc, dict):
        if doc.get("user_agent") != user_agent:
            raise egress.Denied("HORIZONS_D10_USER_AGENT_MISMATCH")
        return user_agent
    text = d10_raw.decode("utf-8")
    begin, end = "--- verbatim begin ---", "--- verbatim end ---"
    if begin not in text or end not in text:
        raise egress.Denied("HORIZONS_D10_RECORD_INVALID")
    verbatim = text.split(begin, 1)[1].split(end, 1)[0].strip()
    if not verbatim:
        raise egress.Denied("HORIZONS_D10_RECORD_INVALID")
    if verbatim == user_agent:
        return user_agent
    contacts = HORIZONS_EMAIL_RE.findall(verbatim)
    if len(contacts) != 1:
        raise egress.Denied("HORIZONS_D10_RECORD_INVALID")
    contact = contacts[0]
    if HORIZONS_D10_CONTACT_TOKEN in user_agent:
        if (HORIZONS_EMAIL_RE.findall(user_agent)
                or not user_agent.replace(HORIZONS_D10_CONTACT_TOKEN, "").strip(" ()<>")):
            raise egress.Denied("HORIZONS_D10_USER_AGENT_MISMATCH")
        resolved = user_agent.replace(HORIZONS_D10_CONTACT_TOKEN, contact)
        if HORIZONS_EMAIL_RE.findall(resolved) != [contact] or not resolved.replace(contact, "").strip(" ()<>"):
            raise egress.Denied("HORIZONS_D10_USER_AGENT_MISMATCH")
        return resolved
    if HORIZONS_EMAIL_RE.findall(user_agent) != [contact] or not user_agent.replace(contact, "").strip(" ()<>"):
        raise egress.Denied("HORIZONS_D10_USER_AGENT_MISMATCH")
    return user_agent


@egress.policy_gate
def verify_d10_user_agent(user_agent, *, d10_record_path=None, require_active_pin=False):
    d10_raw = read_d10_record(d10_record_path=d10_record_path)
    return _check_d10_user_agent(user_agent, d10_raw, require_active_pin=require_active_pin)


@egress.policy_gate
def verify_gaia_sso_limit_approval():
    from . import moving_objects as mo

    status = cfg.GAIA_SSO_LIMIT_STATUS
    if not isinstance(status, dict):
        raise egress.Denied("GAIA_SSO_ACCURACY_LIMIT_APPROVAL_INVALID")
    state = status.get("status")
    ref, sha = status.get("approval_reference"), status.get("approval_sha256")
    if state == cfg.GAIA_SSO_STATUS_PROPOSED and ref is None and sha is None:
        raise egress.Denied("GAIA_SSO_ACCURACY_LIMIT_PROPOSED")
    if state != cfg.GAIA_SSO_STATUS_OWNER_APPROVED or not isinstance(ref, str) or not isinstance(sha, str):
        raise egress.Denied("GAIA_SSO_ACCURACY_LIMIT_APPROVAL_INVALID")
    record = json.loads(egress.verify_research_record(ref, sha), object_pairs_hook=egress.unique_fields)
    required = {"purpose", "date", "decision", "angular_budget_arcsec", "distance_au", "source_record"}
    if (not isinstance(record, dict) or set(record) != required
            or record["purpose"] != "gaia_sso_accuracy_limit"
            or record["decision"] != cfg.GAIA_SSO_STATUS_OWNER_APPROVED
            or not _valid_iso_date(record["date"])
            or type(record["angular_budget_arcsec"]) not in (int, float)
            or float(record["angular_budget_arcsec"]) != mo.GAIA_SSO_ANGULAR_BUDGET_ARCSEC
            or type(record["distance_au"]) not in (int, float)
            or float(record["distance_au"]) != mo.GAIA_SSO_DISTANCE_AU):
        raise egress.Denied("GAIA_SSO_ACCURACY_LIMIT_APPROVAL_INVALID")
    src = record["source_record"]
    if not isinstance(src, dict) or set(src) != {"path", "sha256"}:
        raise egress.Denied("GAIA_SSO_ACCURACY_LIMIT_APPROVAL_INVALID")
    src_text = egress.verify_research_record(src["path"], src["sha256"]).decode("utf-8").lower()
    if "not yet in force" in src_text or "preliminary choice" in src_text:
        raise egress.Denied("GAIA_SSO_ACCURACY_LIMIT_APPROVAL_INVALID: preliminary record is not yet in force")
    return dict(record, approval_reference=ref, approval_sha256=sha)


@egress.policy_gate
def _validate_history_value(history):
    if not isinstance(history, tuple):
        raise egress.Denied("HORIZONS_APPROVAL_HISTORY must be a tuple")
    seen = set()
    for entry in history:
        if not isinstance(entry, tuple):
            raise egress.Denied("Invalid HORIZONS_APPROVAL_HISTORY entry")
        try:
            ref, sha, mpin = entry
        except ValueError as exc:
            raise egress.Denied("Invalid HORIZONS_APPROVAL_HISTORY entry") from exc
        if (not isinstance(ref, str) or not egress.RESEARCH_PATH.fullmatch(ref)
                or not isinstance(sha, str) or not egress.HEX_SHA256.fullmatch(sha)
                or (ref, sha) in seen):
            raise egress.Denied("Invalid or duplicate HORIZONS_APPROVAL_HISTORY pin")
        seen.add((ref, sha))
        if mpin is not None:
            if not isinstance(mpin, tuple) or not mpin:
                raise egress.Denied("Invalid HORIZONS_APPROVAL_HISTORY manifest pin")
            kind, *rest = mpin
            if kind == "research":
                try:
                    mpath, msha = rest
                except ValueError as exc:
                    raise egress.Denied("Invalid research manifest pin") from exc
                if (not isinstance(mpath, str) or not egress.RESEARCH_PATH.fullmatch(mpath)
                        or not isinstance(msha, str) or not egress.HEX_SHA256.fullmatch(msha)):
                    raise egress.Denied("Invalid research manifest pin")
            elif kind == "gcs":
                try:
                    obj, gen, size, msha = rest
                except ValueError as exc:
                    raise egress.Denied("Invalid GCS manifest pin") from exc
                if (not isinstance(obj, str) or not obj.startswith(HORIZONS_MANIFEST_PREFIX)
                        or not isinstance(gen, str) or not HORIZONS_GENERATION_RE.fullmatch(gen)
                        or type(size) is not int or size <= 0
                        or not isinstance(msha, str) or not egress.HEX_SHA256.fullmatch(msha)):
                    raise egress.Denied("Invalid GCS manifest pin")
            else:
                raise egress.Denied("Unknown manifest pin kind")
    return history


@egress.policy_gate
def _validate_history_table():
    return _validate_history_value(egress.HORIZONS_APPROVAL_HISTORY)


@egress.policy_gate
def _validate_owner_go_with_ua(reference, digest, *, require_active_pin, d10_record_path=None):
    from . import moving_objects as mo

    record = json.loads(egress.verify_research_record(reference, digest), object_pairs_hook=egress.unique_fields)
    if (not isinstance(record, dict) or set(record) != _OWNER_GO_KEYS
            or record["purpose"] != "horizons_epochs" or record["decision"] != "OWNER_GO"
            or not _valid_iso_date(record["date"])
            or not isinstance(record["reviewed_parent"], str) or not egress.CODE_SHA.fullmatch(record["reviewed_parent"])):
        raise egress.Denied("Invalid Horizons owner-go record")
    classes = record["allowed_classes"]
    if (not isinstance(classes, list) or not classes or len(set(classes)) != len(classes)
            or not set(classes) <= HORIZONS_ALLOWED_CLASSES):
        raise egress.Denied("Invalid Horizons allowed_classes")
    prior = record["prior_horizons_approval"]
    if prior is not None and (not isinstance(prior, list) or len(prior) != 2
                              or not isinstance(prior[0], str) or not egress.RESEARCH_PATH.fullmatch(prior[0])
                              or not isinstance(prior[1], str) or not egress.HEX_SHA256.fullmatch(prior[1])):
        raise egress.Denied("Invalid prior_horizons_approval")
    sources = record["source_records"]
    if not isinstance(sources, list) or not sources:
        raise egress.Denied("Missing Horizons source_records")
    d10_sha_in_record, seen_roles = None, set()
    for item in sources:
        if not isinstance(item, dict) or not isinstance(item.get("role"), str) or item["role"] in seen_roles:
            raise egress.Denied("Invalid Horizons source_records entry")
        seen_roles.add(item["role"])
        if item["role"] == "d10_user_agent":
            if (set(item) != {"sha256", "role"} or not isinstance(item["sha256"], str)
                    or not egress.HEX_SHA256.fullmatch(item["sha256"])):
                raise egress.Denied("Invalid Horizons D10 source_records entry")
            d10_sha_in_record = item["sha256"]
        else:
            if set(item) != {"path", "sha256", "role"}:
                raise egress.Denied("Invalid Horizons source_records entry")
            egress.verify_research_record(item["path"], item["sha256"])
    if d10_sha_in_record is None:
        raise egress.Denied("Missing D10 source record in Horizons owner-go")
    d10_raw = read_d10_record(d10_record_path=d10_record_path, expected_sha256=d10_sha_in_record)
    wire_ua = _check_d10_user_agent(record["user_agent"], d10_raw, require_active_pin=require_active_pin)
    d8_sha = record["gaia_limit_approval_sha256"]
    if HORIZONS_PREFILTER_CLASS in classes:
        if not isinstance(d8_sha, str) or not egress.HEX_SHA256.fullmatch(d8_sha):
            raise egress.Denied("Missing gaia_limit_approval_sha256 for prefilter_recheck")
    elif d8_sha is not None and (not isinstance(d8_sha, str) or not egress.HEX_SHA256.fullmatch(d8_sha)):
        raise egress.Denied("Invalid gaia_limit_approval_sha256")
    from . import gaia_spice as gs

    binding = record["control_draw_binding"]
    if (not isinstance(binding, dict) or set(binding) != _BINDING_KEYS
            or not all(isinstance(binding[k], str) and egress.HEX_SHA256.fullmatch(binding[k])
                       for k in ("mpcorb_sha256", *_SPICE_BINDING_KEYS, "pairs_sha256", "predicted_positions_sha256"))
            or binding["de440s_sha256"] != gs.STAGED_DE440S_SHA256
            or not isinstance(binding["mpcorb_snapshot_uri"], str) or not binding["mpcorb_snapshot_uri"].startswith("gs://")
            or binding["control_start"] != mo.CONTROL_START or binding["control_stop"] != mo.CONTROL_STOP
            or type(binding["control_n"]) is not int or binding["control_n"] != cfg.SSO_CONTROL_N
            or type(binding["control_seed"]) is not int or binding["control_seed"] != cfg.SSO_CONTROL_SEED):
        raise egress.Denied("Invalid Horizons control_draw_binding")
    caps = record["volume_caps"]
    if not isinstance(caps, dict) or set(caps) != HORIZONS_ALLOWED_CLASSES:
        raise egress.Denied("Invalid Horizons volume_caps")
    cap_a, cap_b = caps[HORIZONS_CONTROL_CLASS], caps[HORIZONS_PREFILTER_CLASS]
    if (not isinstance(cap_a, dict) or set(cap_a) != _CAP_A_KEYS
            or any(type(v) is not int for v in cap_a.values())
            or cap_a["max_logical_requests"] != cfg.SSO_CONTROL_N or cap_a["max_target_epochs"] != cfg.SSO_CONTROL_N
            or cap_a["max_per_pair_attempts"] != HORIZONS_MAX_ATTEMPTS
            or cap_a["max_http_attempts"] != cfg.SSO_CONTROL_N * HORIZONS_MAX_ATTEMPTS):
        raise egress.Denied("Invalid control_200 volume_caps")
    if cap_b is not None:
        if (not isinstance(cap_b, dict) or set(cap_b) != _CAP_B_KEYS
                or any(type(cap_b[k]) is not int or cap_b[k] <= 0 for k in (*_CAP_A_KEYS, "plan_bytes"))
                or cap_b["max_per_pair_attempts"] != HORIZONS_MAX_ATTEMPTS
                or cap_b["max_http_attempts"] != cap_b["max_logical_requests"] * HORIZONS_MAX_ATTEMPTS
                or cap_b["max_target_epochs"] > mo.BATCH_EPOCHS * cap_b["max_logical_requests"]
                or not isinstance(cap_b["plan_object"], str) or not cap_b["plan_object"].startswith(HORIZONS_PLAN_PREFIX)
                or not isinstance(cap_b["plan_generation"], str) or not HORIZONS_GENERATION_RE.fullmatch(cap_b["plan_generation"])
                or not isinstance(cap_b["demand_path"], str) or not cap_b["demand_path"]
                or not isinstance(cap_b["demand_sha256"], str) or not egress.HEX_SHA256.fullmatch(cap_b["demand_sha256"])
                or not isinstance(cap_b["plan_sha256"], str) or not egress.HEX_SHA256.fullmatch(cap_b["plan_sha256"])
                or not _valid_iso_date(cap_b["measured_date"])):
            raise egress.Denied("Invalid prefilter_recheck volume_caps")
    elif HORIZONS_PREFILTER_CLASS in classes:
        raise egress.Denied("HORIZONS_VOLUME_CAP_UNSET")
    return dict(record, approval_reference=reference, approval_sha256=digest), wire_ua


@egress.policy_gate
def _validate_owner_go_record(reference, digest, *, require_active_pin, d10_record_path=None):
    approval, _ = _validate_owner_go_with_ua(
        reference, digest, require_active_pin=require_active_pin, d10_record_path=d10_record_path,
    )
    return approval


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def horizons_repin_source_entries(e10repin_sha256):
    """Return the two owner-go source_records entries every re-pin record appends to the Pin 1 list."""
    return [
        {"path": HORIZONS_REPIN_C94_ANSWER[0], "role": HORIZONS_REPIN_ROLE_C94, "sha256": HORIZONS_REPIN_C94_ANSWER[1]},
        {"path": HORIZONS_REPIN_E10REPIN_ANSWER_PATH, "role": HORIZONS_REPIN_ROLE_E10REPIN, "sha256": e10repin_sha256},
    ]


def _load_chain_record(reference, digest, read_blob):
    raw = egress.verify_research_record(reference, digest, read_blob=read_blob)
    doc = json.loads(raw, object_pairs_hook=egress.unique_fields)
    if (not isinstance(doc, dict) or set(doc) != _OWNER_GO_KEYS
            or doc["purpose"] != "horizons_epochs" or doc["decision"] != "OWNER_GO"
            or not _valid_iso_date(doc["date"])
            or not isinstance(doc["reviewed_parent"], str) or not egress.CODE_SHA.fullmatch(doc["reviewed_parent"])):
        raise egress.Denied("HORIZONS_REPIN_CHAIN_PRIOR_NOT_OWNER_GO")
    return doc


def is_horizons_repin_record(record):
    """True when a record claims the E10REPIN path (either re-pin owner-go role in its source_records)."""
    sources = record.get("source_records") if isinstance(record, dict) else None
    return isinstance(sources, list) and any(
        isinstance(item, dict) and item.get("role") in (HORIZONS_REPIN_ROLE_C94, HORIZONS_REPIN_ROLE_E10REPIN)
        for item in sources)


@egress.policy_gate
def horizons_pin_state(raw):
    """Return (pin, history, user_agent, observer_center) read as literals from cat1/egress.py bytes (no import)."""
    module = ast.parse(raw)
    values = []
    for name in ("HORIZONS_APPROVAL", "HORIZONS_APPROVAL_HISTORY", "HORIZONS_USER_AGENT", "HORIZONS_OBSERVER"):
        values.append(ast.literal_eval(_single_top_level_assign(module, name).value))
    pin, history, user_agent, observer = values
    if not isinstance(observer, dict):
        raise egress.Denied("HORIZONS_OBSERVER must be a literal dict")
    return pin, _validate_history_value(history), user_agent, observer.get("CENTER")


@egress.policy_gate
def verify_horizons_repin_chain(record, reference, digest, history, *, read_blob=None, observer_center=None):
    """Prove a re-pinned Horizons record (prior_horizons_approval set) carries the unchanged Pin 1 scope.

    The chain record -> prior -> ... must follow HORIZONS_APPROVAL_HISTORY backwards entry by entry, every prior must
    be a hash-verified OWNER_GO record, and it must end at a Pin 1 record (prior null) that enables control_200 only.
    Every re-pin in the chain must equal Pin 1 on every scope key and append exactly the C94 and E10REPIN references.
    Returns the Pin 1 record. Pin 2 (prefilter_recheck) can never pass this path.
    """
    if not isinstance(record, dict) or not _OWNER_GO_KEYS <= set(record):
        raise egress.Denied("Invalid Horizons re-pin record")
    record = {key: record[key] for key in _OWNER_GO_KEYS}
    if record["prior_horizons_approval"] is None:
        raise egress.Denied("HORIZONS_REPIN_REQUIRES_PRIOR")
    center = egress.HORIZONS_OBSERVER.get("CENTER") if observer_center is None else observer_center
    if center != HORIZONS_REPIN_OBSERVER_CENTER:
        raise egress.Denied("HORIZONS_REPIN_OBSERVER_CHANGED")
    if not isinstance(history, tuple) or not history or tuple(history[-1][:2]) != (reference, digest):
        raise egress.Denied("HORIZONS_REPIN_NOT_LAST_IN_HISTORY")

    repins = [record]
    current, idx = record, len(history) - 1
    while current["prior_horizons_approval"] is not None:
        prior = current["prior_horizons_approval"]
        if (not isinstance(prior, list) or len(prior) != 2
                or not isinstance(prior[0], str) or not egress.RESEARCH_PATH.fullmatch(prior[0])
                or not isinstance(prior[1], str) or not egress.HEX_SHA256.fullmatch(prior[1])):
            raise egress.Denied("Invalid prior_horizons_approval")
        idx -= 1
        if idx < 0 or tuple(history[idx][:2]) != tuple(prior):
            raise egress.Denied("HORIZONS_REPIN_CHAIN_NOT_IN_HISTORY")
        previous = _load_chain_record(prior[0], prior[1], read_blob)
        if previous["reviewed_parent"] == current["reviewed_parent"]:
            raise egress.Denied("HORIZONS_REPIN_SAME_REVIEWED_PARENT")
        if previous["prior_horizons_approval"] is not None:
            repins.append(previous)
        current = previous
    pin1 = current

    caps = pin1["volume_caps"]
    if (pin1["allowed_classes"] != [HORIZONS_CONTROL_CLASS] or not isinstance(caps, dict)
            or caps.get(HORIZONS_PREFILTER_CLASS, "missing") is not None or pin1["gaia_limit_approval_sha256"] is not None):
        raise egress.Denied("HORIZONS_REPIN_ROOT_NOT_PIN1_CONTROL_200")
    pin1_sources = pin1["source_records"]
    if (not isinstance(pin1_sources, list)
            or any(not isinstance(item, dict) or item.get("role") in (HORIZONS_REPIN_ROLE_C94, HORIZONS_REPIN_ROLE_E10REPIN)
                   for item in pin1_sources)):
        raise egress.Denied("HORIZONS_REPIN_ROOT_NOT_PIN1_CONTROL_200")

    for repin in repins:
        if (repin["allowed_classes"] != [HORIZONS_CONTROL_CLASS]
                or not isinstance(repin["volume_caps"], dict)
                or repin["volume_caps"].get(HORIZONS_PREFILTER_CLASS, "missing") is not None):
            raise egress.Denied("HORIZONS_REPIN_CONTROL_200_ONLY")
        for key in sorted(_OWNER_GO_KEYS - HORIZONS_REPIN_MUTABLE_KEYS):
            if _canonical(repin[key]) != _canonical(pin1[key]):
                raise egress.Denied(f"HORIZONS_REPIN_SCOPE_CHANGED: {key}")
        sources = repin["source_records"]
        if not isinstance(sources, list) or len(sources) != len(pin1_sources) + 2:
            raise egress.Denied("HORIZONS_REPIN_SCOPE_CHANGED: source_records")
        e10_entry = sources[-1]
        if not isinstance(e10_entry, dict) or not isinstance(e10_entry.get("sha256"), str):
            raise egress.Denied("HORIZONS_REPIN_SCOPE_CHANGED: source_records")
        expected = pin1_sources + horizons_repin_source_entries(e10_entry["sha256"])
        if _canonical(sources) != _canonical(expected):
            raise egress.Denied("HORIZONS_REPIN_SCOPE_CHANGED: source_records")
        for item in sources[-2:]:
            egress.verify_research_record(item["path"], item["sha256"], read_blob=read_blob)
    return pin1


@egress.policy_gate
def _active_horizons_approval_with_ua(*, check_reviewed_code=True, d10_record_path=None):
    pin = egress.HORIZONS_APPROVAL
    if pin is None:
        raise egress.Denied("horizons_epochs is disabled without a committed HORIZONS_APPROVAL")
    if not isinstance(pin, tuple) or len(pin) != 2:
        raise egress.Denied("Invalid HORIZONS_APPROVAL pin")
    history = _validate_history_table()
    if not history or history[-1][:2] != pin:
        raise egress.Denied("HORIZONS_APPROVAL_NOT_IN_HISTORY")
    approval, wire_ua = _validate_owner_go_with_ua(
        pin[0], pin[1], require_active_pin=True, d10_record_path=d10_record_path,
    )
    prior = approval["prior_horizons_approval"]
    if prior is not None and (len(history) < 2 or list(history[-2][:2]) != prior):
        raise egress.Denied("HORIZONS_APPROVAL_HISTORY_PRIOR_MISMATCH")
    if prior is not None:
        verify_horizons_repin_chain(approval, pin[0], pin[1], history)
    if check_reviewed_code:
        approval["code_sha"] = egress.verify_reviewed_code(approval, "HORIZONS_APPROVAL")
    return approval, wire_ua


@egress.policy_gate
def _active_horizons_approval(*, check_reviewed_code=True, d10_record_path=None):
    approval, _ = _active_horizons_approval_with_ua(
        check_reviewed_code=check_reviewed_code, d10_record_path=d10_record_path,
    )
    return approval


@egress.policy_gate
def _verify_horizons_approval_with_ua(request_class, *, params=None, headers=None, session=None,
                                      check_reviewed_code=True, d10_record_path=None):
    if request_class not in HORIZONS_ALLOWED_CLASSES:
        raise egress.Denied("Unknown Horizons request class")
    eff_d10 = _effective_d10_path(session, d10_record_path)
    approval, wire_ua = _active_horizons_approval_with_ua(
        check_reviewed_code=check_reviewed_code, d10_record_path=eff_d10,
    )
    if request_class not in approval["allowed_classes"]:
        raise egress.Denied(f"Horizons class {request_class} is not enabled by HORIZONS_APPROVAL")
    if request_class == HORIZONS_PREFILTER_CLASS:
        d8 = verify_gaia_sso_limit_approval()
        if approval["gaia_limit_approval_sha256"] != d8["approval_sha256"]:
            raise egress.Denied("HORIZONS_GAIA_LIMIT_APPROVAL_HASH_MISMATCH")
    if headers is not None:
        if headers.get("User-Agent") != wire_ua or headers.get("Accept-Encoding") != "identity":
            raise egress.Denied("Horizons headers must match verified User-Agent and identity encoding")
    return approval, wire_ua


@egress.policy_gate
def verify_horizons_approval(request_class, *, params=None, headers=None, session=None,
                             check_reviewed_code=True, d10_record_path=None):
    approval, _ = _verify_horizons_approval_with_ua(
        request_class, params=params, headers=headers, session=session,
        check_reviewed_code=check_reviewed_code, d10_record_path=d10_record_path,
    )
    return approval


@egress.policy_gate
def bind_horizons_coverage(session, *, spice_kernel_dir=None, de440s_path, gate_record_path=None,
                           mpcorb_path, d10_record_path=None):
    from . import moving_objects as mo

    if not isinstance(session, egress.Session) or session._purpose != "horizons_epochs" or session._closed:
        raise egress.Denied("Expected an open horizons_epochs session")
    approval = _active_horizons_approval(d10_record_path=_effective_d10_path(session, d10_record_path))
    binding = approval["control_draw_binding"]
    active_mpcorb_sha = _regular_file_sha256(mpcorb_path)
    if active_mpcorb_sha != binding["mpcorb_sha256"]:
        raise egress.Denied("HORIZONS_MPCORB_HASH_MISMATCH")
    checked_de440s = _check_regular_path(de440s_path)
    checked_kdir = None if spice_kernel_dir is None else _check_regular_path(spice_kernel_dir, expect_dir=True)
    checked_gate = None if gate_record_path is None else _check_regular_path(gate_record_path)
    try:
        provider = mo.AcceptedGaiaSpiceProvider(
            kernel_dir=checked_kdir, de440s_path=checked_de440s, gate_record_path=checked_gate,
        )
    except mo.GaiaSpiceAcceptanceError as exc:
        raise egress.Denied(exc.code) from exc
    active_spice = _spice_hashes_dict(
        provider.gate_record_sha256,
        provider.loaded_files["gaia_flp"],
        provider.loaded_files["de440s"],
    )
    if any(active_spice[k] != binding[k] for k in _SPICE_BINDING_KEYS):
        raise egress.Denied("HORIZONS_GAIA_SPICE_HASH_MISMATCH")
    with gzip.open(_check_regular_path(mpcorb_path), "rb") as stream:
        cat = mo.parse_mpc(stream)
    with iers.conf.set_temp("auto_download", False):
        derived_draw, derived_tdb = mo.control_draw(cat)
        derived_utc = mo.utc_mjd(derived_tdb)
    derived_pairs = [[f"'{num};'", f"{ut + mo.JD_MJD:.9f}"] for (num, _), ut in zip(derived_draw, derived_utc)]
    if derived_pairs != binding["pairs"] or canonical_json_sha256(derived_pairs) != binding["pairs_sha256"]:
        raise egress.Denied("HORIZONS_CONTROL_DRAW_MISMATCH")
    preds = binding["predicted_positions"]
    if (not isinstance(preds, list) or len(preds) != cfg.SSO_CONTROL_N
            or canonical_json_sha256(preds) != binding["predicted_positions_sha256"]):
        raise egress.Denied("HORIZONS_PREDICTED_POSITIONS_INVALID")
    pinned_coords, n_valid_pred = [], 0
    for item, pair in zip(preds, derived_pairs):
        if (not isinstance(item, dict)
                or set(item) != {"command", "epoch_jd_utc", "predicted_ra_deg", "predicted_dec_deg"}
                or [item["command"], item["epoch_jd_utc"]] != pair):
            raise egress.Denied("HORIZONS_PREDICTED_POSITIONS_INVALID")
        ra, dec = item["predicted_ra_deg"], item["predicted_dec_deg"]
        if ra is None and dec is None:
            pinned_coords.append((None, None))
        elif type(ra) in (int, float) and type(dec) in (int, float) and mo.valid_coords(float(ra), float(dec)):
            pinned_coords.append((float(ra), float(dec)))
            n_valid_pred += 1
        else:
            raise egress.Denied("HORIZONS_PREDICTED_POSITIONS_INVALID")
    min_agree = _min_control_agree()
    if n_valid_pred < min_agree:
        raise egress.Denied("HORIZONS_PREDICTED_POSITIONS_INSUFFICIENT")
    n_with_gaia = 0
    try:
        with provider:
            for t in derived_tdb:
                try:
                    provider.state(float(t))
                except mo.GaiaSSOError:
                    continue
                n_with_gaia += 1
    except mo.GaiaSpiceAcceptanceError as exc:
        raise egress.Denied(exc.code) from exc
    if n_with_gaia < min_agree:
        raise egress.Denied("HORIZONS_CONTROL_GAIA_COVERAGE_INSUFFICIENT")
    derived_tuples = tuple((c, e) for c, e in derived_pairs)
    session._horizons_coverage = MappingProxyType({
        "active_mpcorb_sha256": active_mpcorb_sha,
        "active_gaia_gate_record_sha256": active_spice["gaia_gate_record_sha256"],
        "active_gaia_flp_sha256": active_spice["gaia_flp_sha256"],
        "active_de440s_sha256": active_spice["de440s_sha256"],
        "active_spice_hashes": MappingProxyType(active_spice),
        "gaia_spice_gates_accepted": True,
        "derived_pairs": derived_tuples,
        "derived_pairs_set": frozenset(derived_tuples),
        "pinned_predicted_positions": tuple(pinned_coords),
        "n_control_epochs_with_gaia": n_with_gaia,
    })
    session._horizons_control_accepted = False
    session._horizons_pinned_plan_pairs = None
    session._horizons_canonical_plan_keys = None
    return MappingProxyType({
        "active_mpcorb_sha256": active_mpcorb_sha,
        "active_gaia_gate_record_sha256": active_spice["gaia_gate_record_sha256"],
        "active_gaia_flp_sha256": active_spice["gaia_flp_sha256"],
        "active_de440s_sha256": active_spice["de440s_sha256"],
        "gaia_spice_gates_accepted": True,
        "n_control_epochs_with_gaia": n_with_gaia,
        "derived_pairs": derived_tuples,
    })


def _load_receipt_from_source(request_class, params_sha256, receipt_source, history, *,
                              active_mpcorb_sha256=None, active_spice_hashes=None, d10_record_path=None):
    if not isinstance(receipt_source, tuple) or not receipt_source:
        raise egress.Denied("HORIZONS_MANIFEST_NOT_PINNED_IN_HISTORY")
    kind = receipt_source[0]
    if kind == "manifest":
        if len(receipt_source) != 2:
            raise egress.Denied("HORIZONS_MANIFEST_NOT_PINNED_IN_HISTORY")
        mpin = receipt_source[1]
        if mpin is None or mpin not in {entry[2] for entry in history if entry[2] is not None}:
            raise egress.Denied("HORIZONS_MANIFEST_NOT_PINNED_IN_HISTORY")
        if mpin[0] == "research":
            _, mpath, msha = mpin
            if request_class != HORIZONS_CONTROL_CLASS:
                raise egress.Denied("HORIZONS_MANIFEST_PRIVACY_VIOLATION")
            raw = egress.verify_research_record(mpath, msha)
        else:
            _, obj, gen, size, msha = mpin
            raw = egress._pinned_bucket_bytes({"object": obj, "generation": gen, "bytes": size, "sha256": msha})
        doc = json.loads(raw, object_pairs_hook=egress.unique_fields)
        if (not isinstance(doc, dict) or doc.get("schema_version") != HORIZONS_MANIFEST_SCHEMA_VERSION
                or doc.get("request_class") != request_class or not isinstance(doc.get("receipts"), dict)
                or ("receipt_count" in doc and doc["receipt_count"] != len(doc["receipts"]))):
            raise egress.Denied("HORIZONS_CACHE_RECEIPT_MISMATCH_OR_MISSING")
        receipt = doc["receipts"].get(params_sha256)
    elif kind == "ledger":
        if len(receipt_source) != 1:
            raise egress.Denied("HORIZONS_LEDGER_CALLABLE_FORBIDDEN")
        receipt = read_horizons_ledger_receipt(
            request_class, params_sha256,
            active_mpcorb_sha256=active_mpcorb_sha256,
            active_spice_hashes=active_spice_hashes,
            d10_record_path=d10_record_path,
        )
    else:
        raise egress.Denied("HORIZONS_MANIFEST_NOT_PINNED_IN_HISTORY")
    if not isinstance(receipt, dict):
        raise egress.Denied("HORIZONS_CACHE_RECEIPT_MISMATCH_OR_MISSING")
    return receipt


@egress.policy_gate
def verify_horizons_cache_receipt(request_class, params, body_path, *, active_mpcorb_sha256,
                                  active_spice_hashes, receipt_source, d10_record_path=None):
    from . import moving_objects as mo

    if (request_class not in HORIZONS_ALLOWED_CLASSES or not egress.horizons_observer_params(params)
            or not _is_valid_spice_hashes(active_spice_hashes)):
        raise egress.Denied("HORIZONS_CACHE_RECEIPT_MISMATCH_OR_MISSING")
    params_sha256 = hashlib.sha256(json.dumps(params, sort_keys=True).encode("utf-8")).hexdigest()
    path = _check_regular_path(body_path)
    if path.name != f"{params_sha256}.json":
        raise egress.Denied("HORIZONS_CACHE_RECEIPT_MISMATCH_OR_MISSING")
    if receipt_source is not None and not isinstance(receipt_source, tuple):
        from .h6_private import _Use
        if type(receipt_source) is _Use:
            if d10_record_path is not None:
                raise ValueError("Mixed H6P1G receipt sources")
            return receipt_source.verify(request_class, params, path, active_mpcorb_sha256, active_spice_hashes)
    history = _validate_history_table()
    receipt = _load_receipt_from_source(
        request_class, params_sha256, receipt_source, history,
        active_mpcorb_sha256=active_mpcorb_sha256,
        active_spice_hashes=active_spice_hashes,
        d10_record_path=d10_record_path,
    )
    expected_desig = params["COMMAND"].strip("'").rstrip(";").removeprefix("DES=")
    expected_epochs = params["TLIST"].strip("'").split(",")
    if (receipt.get("params_sha256") != params_sha256 or receipt.get("request_class") != request_class
            or receipt.get("designation") != expected_desig or receipt.get("epochs_jd_utc") != expected_epochs
            or receipt.get("api_version") != HORIZONS_API_VERSION
            or receipt.get("mpcorb_sha256") != active_mpcorb_sha256):
        raise egress.Denied("HORIZONS_CACHE_RECEIPT_MISMATCH_OR_MISSING")
    orig_pin = (receipt.get("approval_reference"), receipt.get("approval_sha256"))
    if orig_pin not in {(entry[0], entry[1]) for entry in history}:
        raise egress.Denied("HORIZONS_APPROVAL_NOT_IN_HISTORY")
    orig = _validate_owner_go_record(orig_pin[0], orig_pin[1], require_active_pin=False, d10_record_path=d10_record_path)
    if (request_class not in orig["allowed_classes"]
            or orig["control_draw_binding"]["mpcorb_sha256"] != active_mpcorb_sha256
            or any(orig["control_draw_binding"][k] != active_spice_hashes[k] for k in _SPICE_BINDING_KEYS)):
        raise egress.Denied("HORIZONS_CACHE_RECEIPT_MISMATCH_OR_MISSING")
    raw_body = path.read_bytes()
    if hashlib.sha256(raw_body).hexdigest() != receipt.get("response_sha256") or len(raw_body) != receipt.get("response_bytes"):
        raise egress.Denied("HORIZONS_CACHE_RECEIPT_MISMATCH_OR_MISSING")
    meta_path = path.with_name(f"{params_sha256}.meta.json")
    if meta_path.exists() or meta_path.is_symlink():
        meta = json.loads(_regular_file_bytes(meta_path), object_pairs_hook=egress.unique_fields)
        keys = ("params_sha256", "request_class", "designation", "epochs_jd_utc",
                "approval_reference", "approval_sha256", "response_sha256", "response_bytes", "api_version")
        if not isinstance(meta, dict) or any(meta.get(k) != receipt.get(k) for k in keys):
            raise egress.Denied("HORIZONS_CACHE_RECEIPT_MISMATCH_OR_MISSING")
    payload = json.loads(raw_body, object_pairs_hook=egress.unique_fields)
    if not isinstance(payload, dict) or (payload.get("signature") or {}).get("version") != HORIZONS_API_VERSION:
        raise egress.Denied("HORIZONS_API_VERSION_MISMATCH")
    parsed = mo.parse_observer(payload, expected_epochs, expected_desig, photometry=(request_class == HORIZONS_PREFILTER_CLASS))
    return parsed, dict(receipt)


@egress.policy_gate
def bind_horizons_prefilter_evidence(session, *, control_cache_dir, receipt_source, demand_plan_path=None,
                                     d10_record_path=None):
    from . import moving_objects as mo

    if not isinstance(session, egress.Session) or session._purpose != "horizons_epochs" or session._closed:
        raise egress.Denied("Expected an open horizons_epochs session")
    cov = session._horizons_coverage
    if cov is None:
        raise egress.Denied("HORIZONS_COVERAGE_NOT_BOUND")
    eff_d10 = _effective_d10_path(session, d10_record_path)
    approval = verify_horizons_approval(HORIZONS_PREFILTER_CLASS, session=session, d10_record_path=eff_d10)
    cap = approval["volume_caps"][HORIZONS_PREFILTER_CLASS]
    if demand_plan_path is not None:
        raw_plan = _regular_file_bytes(demand_plan_path)
        if len(raw_plan) != cap["plan_bytes"] or hashlib.sha256(raw_plan).hexdigest() != cap["plan_sha256"]:
            raise egress.Denied("HORIZONS_PINNED_PLAN_HASH_MISMATCH")
    else:
        raw_plan = egress._pinned_bucket_bytes({
            "object": cap["plan_object"], "generation": cap["plan_generation"],
            "bytes": cap["plan_bytes"], "sha256": cap["plan_sha256"],
        })
    plan = json.loads(raw_plan, object_pairs_hook=egress.unique_fields)
    expected_plan_keys = {"schema_version", "mpcorb_sha256", *_SPICE_BINDING_KEYS,
                          "prefilter_arcsec", "batch_epochs", "triples", "batch_keys"}
    if (not isinstance(plan, dict) or set(plan) != expected_plan_keys
            or plan["schema_version"] != HORIZONS_PREFILTER_PLAN_SCHEMA_VERSION
            or plan["prefilter_arcsec"] != cfg.SSO_PREFILTER_ARCSEC or plan["batch_epochs"] != mo.BATCH_EPOCHS):
        raise egress.Denied("HORIZONS_PINNED_PLAN_INVALID")
    if plan["mpcorb_sha256"] != cov["active_mpcorb_sha256"]:
        raise egress.Denied("HORIZONS_MPCORB_HASH_MISMATCH")
    if any(plan[k] != cov["active_spice_hashes"][k] for k in _SPICE_BINDING_KEYS):
        raise egress.Denied("HORIZONS_GAIA_SPICE_HASH_MISMATCH")
    pairs_set = set()
    if not isinstance(plan["triples"], list) or not isinstance(plan["batch_keys"], list):
        raise egress.Denied("HORIZONS_PINNED_PLAN_INVALID")
    for item in plan["triples"]:
        if (not isinstance(item, dict) or set(item) != {"command", "epoch_jd_utc", "predicted_sep_arcsec"}
                or not isinstance(item["command"], str) or egress.HORIZONS_DESIGNATION.fullmatch(item["command"]) is None
                or not isinstance(item["epoch_jd_utc"], str) or egress.HORIZONS_EPOCHS.fullmatch(f"'{item['epoch_jd_utc']}'") is None
                or type(item["predicted_sep_arcsec"]) not in (int, float)
                or not math.isfinite(item["predicted_sep_arcsec"])
                or not 0.0 <= float(item["predicted_sep_arcsec"]) <= cfg.SSO_PREFILTER_ARCSEC):
            raise egress.Denied("HORIZONS_PINNED_PLAN_INVALID")
        pairs_set.add((item["command"], item["epoch_jd_utc"]))
    if any(not isinstance(k, str) or egress.HEX_SHA256.fullmatch(k) is None for k in plan["batch_keys"]):
        raise egress.Denied("HORIZONS_PINNED_PLAN_INVALID")
    cache_dir = _check_regular_path(control_cache_dir, expect_dir=True)
    n_agree = 0
    for (cmd, ep), (pred_ra, pred_dec) in zip(cov["derived_pairs"], cov["pinned_predicted_positions"]):
        if pred_ra is None or pred_dec is None:
            continue
        params = dict(egress.HORIZONS_OBSERVER, COMMAND=cmd, TLIST=f"'{ep}'", QUANTITIES="'1'")
        key = hashlib.sha256(json.dumps(params, sort_keys=True).encode("utf-8")).hexdigest()
        body_path = cache_dir / f"{key}.json"
        if not body_path.exists() and not body_path.is_symlink():
            continue
        rows, _ = verify_horizons_cache_receipt(
            HORIZONS_CONTROL_CLASS, params, body_path,
            active_mpcorb_sha256=cov["active_mpcorb_sha256"], active_spice_hashes=cov["active_spice_hashes"],
            receipt_source=receipt_source, d10_record_path=eff_d10,
        )
        h_ra, h_dec, _, _ = rows[0]
        sep = float(mo.separation(mo.direction(pred_ra, pred_dec), mo.direction(h_ra, h_dec)))
        if sep <= cfg.SSO_CONTROL_ARCSEC:
            n_agree += 1
    if n_agree < _min_control_agree():
        raise egress.Denied("HORIZONS_CONTROL_NOT_ACCEPTED")
    session._horizons_control_accepted = True
    session._horizons_pinned_plan_pairs = frozenset(pairs_set)
    session._horizons_canonical_plan_keys = frozenset(plan["batch_keys"])
    return MappingProxyType({
        "n_agree": n_agree, "n_controls": cfg.SSO_CONTROL_N, "n_pinned_plan_pairs": len(pairs_set),
    })


@egress.policy_gate
def _check_horizons_request(method, url, options, headers, session, *, horizons_class=None, d10_record_path=None):
    from . import moving_objects as mo

    if (method != "GET" or url != egress.HORIZONS or options.get("data") is not None
            or options.get("files") is not None or options.get("json") is not None
            or options.get("cookies") or options.get("allow_redirects") or options.get("proxies")
            or options.get("auth") or horizons_class not in HORIZONS_ALLOWED_CLASSES):
        raise egress.Denied("Request not permitted for horizons_epochs")
    params = options.get("params")
    if not egress.horizons_observer_params(params):
        raise egress.Denied("Only asteroid observer requests are permitted")
    verify_horizons_approval(
        horizons_class, params=params, headers=headers, session=session,
        d10_record_path=_effective_d10_path(session, d10_record_path),
    )
    cov = session._horizons_coverage if isinstance(session, egress.Session) else None
    if (cov is None or cov.get("gaia_spice_gates_accepted") is not True
            or cov.get("n_control_epochs_with_gaia", 0) < _min_control_agree()):
        raise egress.Denied("HORIZONS_COVERAGE_NOT_BOUND")
    cmd = params["COMMAND"]
    epochs = params["TLIST"].strip("'").split(",")
    if horizons_class == HORIZONS_CONTROL_CLASS:
        if (params["QUANTITIES"] != "'1'" or HORIZONS_CONTROL_COMMAND.fullmatch(cmd) is None
                or len(epochs) != 1):
            raise egress.Denied("Invalid control_200 Horizons query parameters")
        if (cmd, epochs[0]) not in cov["derived_pairs_set"]:
            raise egress.Denied("HORIZONS_PAIR_NOT_IN_CONTROL_DRAW")
    else:
        if (params["QUANTITIES"] != "'1,9,37,38'" or not 1 <= len(epochs) <= mo.BATCH_EPOCHS
                or len(set(epochs)) != len(epochs)):
            raise egress.Denied("Invalid prefilter_recheck Horizons query parameters")
        if session._horizons_control_accepted is not True:
            raise egress.Denied("HORIZONS_CONTROL_NOT_ACCEPTED")
        pinned = session._horizons_pinned_plan_pairs
        if pinned is None or any((cmd, ep) not in pinned for ep in epochs):
            raise egress.Denied("HORIZONS_PAIR_NOT_IN_PINNED_PLAN")
    return True


def _session_horizons_get(session, *, request_class, params, timeout=None, d10_record_path=None):
    if session._closed or session._purpose != "horizons_epochs":
        raise egress.Denied("Expected an open horizons_epochs session")
    _, wire_ua = _verify_horizons_approval_with_ua(
        request_class, params=params, session=session, d10_record_path=d10_record_path,
    )
    options = {"params": params, "headers": {"Accept-Encoding": "identity", "User-Agent": wire_ua}}
    if timeout is not None:
        options["timeout"] = timeout
    return session._request(
        "horizons_epochs", "GET", egress.HORIZONS, options,
        horizons_class=request_class, horizons_d10_record_path=d10_record_path,
    )


class RejectedHorizonsResponse(egress.Denied):
    """An unusable HTTP reply, with the bytes obtained by the bounded reader."""

    def __init__(self, reason, status, raw, *, complete, transport_error=False):
        super().__init__(reason)
        self.status = status
        self.raw = raw
        self.complete = complete
        self.transport_error = transport_error


def _horizons_body_break(exc):
    """Identify a real interruption under Requests' streamed-body exception."""
    if isinstance(exc, egress.Denied):
        return None
    cause = exc
    while cause is not None:
        # urllib3's InvalidChunkLength subclasses IncompleteRead but means invalid framing.
        if isinstance(cause, egress.InvalidChunkLength):
            return None
        if isinstance(cause, (egress.IncompleteRead, ConnectionError, TimeoutError)):
            return cause
        # Rule 28: installed urllib3 2.8.0, response.py HTTPResponse._update_chunk_length:
        # "Response ended prematurely" on EOF before a chunk size. Chosen after seeing DR4 data.
        if isinstance(cause, egress.ProtocolError) and cause.args == ("Response ended prematurely",):
            return cause
        cause = cause.__cause__ or (None if cause.__suppress_context__ else cause.__context__)
    return exc if isinstance(exc, (egress.ConnectionError, egress.Timeout)) else None


def _read_horizons_response(response):
    lo, hi = HORIZONS_HTTP_REDIRECT_RANGE
    status = response.status_code
    redirect = lo <= status <= hi or "Location" in response.headers
    partial = bytearray()
    try:
        body = egress._read_whole(response, HORIZONS_MAX_RESPONSE_BYTES, status=status, raw=partial)
    except (egress.Denied, egress.RequestException, egress.StreamError, egress.IncompleteRead) as exc:
        broken = _horizons_body_break(exc)
        if isinstance(broken, egress.IncompleteRead) and isinstance(broken.partial, bytes):
            # Rule 28: installed urllib3 2.8.0, response.py HTTPResponse._handle_chunk:
            # "Toss the CRLF at the end of the chunk." A lone CR with one byte missing may
            # be a cut delimiter. Chosen after seeing DR4 data.
            tail = broken.partial
            if not (tail == b"\r" and broken.expected == 1 and response.raw.chunked):
                available = HORIZONS_MAX_RESPONSE_BYTES - len(partial)
                partial.extend(tail[:available])
                if len(tail) > available:
                    raise RejectedHorizonsResponse("Horizons response exceeds its byte limit",
                                                   status, bytes(partial), complete=False) from exc
        raise RejectedHorizonsResponse(str(exc), status, bytes(partial), complete=False,
                                       transport_error=broken is not None and status == HORIZONS_HTTP_OK_STATUS
                                       and not redirect) from exc
    if redirect:
        raise RejectedHorizonsResponse("Redirects are not permitted for horizons_epochs", status, body, complete=True)
    return response


def _format_history_tuple(items):
    def fmt(val):
        if val is None:
            return "None"
        if isinstance(val, str):
            return json.dumps(val)
        if isinstance(val, int):
            return str(val)
        if isinstance(val, tuple):
            inner = ", ".join(fmt(x) for x in val)
            return f"({inner},)" if len(val) == 1 else f"({inner})"
        raise egress.Denied("Unsupported history pin literal")
    return fmt(items)


def _single_top_level_assign(module, name):
    targets = [n for n in ast.walk(module) if isinstance(n, ast.Name) and n.id == name and not isinstance(n.ctx, ast.Load)]
    stmts = [s for s in module.body if isinstance(s, ast.Assign) and s.targets == targets]
    if len(targets) != 1 or len(stmts) != 1:
        raise egress.Denied(f"Expected exactly one top-level assignment to {name}")
    return stmts[0]


@egress.policy_gate
def normalize_horizons_pin_lines(lines, module):
    """Normalize HORIZONS_APPROVAL_HISTORY and HORIZONS_USER_AGENT pin lines to unpinned defaults."""
    hist_stmt = _single_top_level_assign(module, "HORIZONS_APPROVAL_HISTORY")
    if hist_stmt.lineno != hist_stmt.end_lineno or not isinstance(hist_stmt.value, ast.Tuple):
        raise egress.Denied("HORIZONS_APPROVAL_HISTORY must be a single-line literal tuple")
    try:
        history = ast.literal_eval(hist_stmt.value)
    except (SyntaxError, ValueError) as exc:
        raise egress.Denied("HORIZONS_APPROVAL_HISTORY must contain only literals") from exc
    _validate_history_value(history)
    expected_hist = f"HORIZONS_APPROVAL_HISTORY = {_format_history_tuple(history)}".encode("utf-8")
    if lines[hist_stmt.lineno - 1] != expected_hist:
        raise egress.Denied("Unexpected tokens on HORIZONS_APPROVAL_HISTORY line")
    lines[hist_stmt.lineno - 1] = b"HORIZONS_APPROVAL_HISTORY = ()"

    ua_stmt = _single_top_level_assign(module, "HORIZONS_USER_AGENT")
    if ua_stmt.lineno != ua_stmt.end_lineno:
        raise egress.Denied("Expected a single-line HORIZONS_USER_AGENT assignment")
    ua_line = lines[ua_stmt.lineno - 1]
    if ua_line != b"HORIZONS_USER_AGENT = None":
        if not isinstance(ua_stmt.value, ast.Constant) or not isinstance(ua_stmt.value.value, str):
            raise egress.Denied("HORIZONS_USER_AGENT must be None or a string literal")
        ua = ua_stmt.value.value
        if (not ua.strip() or ua != ua.strip() or any(not ch.isprintable() for ch in ua)
                or ua.lower().startswith("python-urllib3/") or HORIZONS_EMAIL_RE.search(ua)):
            raise egress.Denied("HORIZONS_USER_AGENT_INVALID")
        if ua_line != f"HORIZONS_USER_AGENT = {json.dumps(ua)}".encode("utf-8"):
            raise egress.Denied("Unexpected tokens on HORIZONS_USER_AGENT line")
        lines[ua_stmt.lineno - 1] = b"HORIZONS_USER_AGENT = None"


@egress.policy_gate
def restore_horizons_reviewed_pin(raw, reference, digest, prior_approval=None, *, user_agent=None):
    if (not isinstance(reference, str) or not egress.RESEARCH_PATH.fullmatch(reference)
            or not isinstance(digest, str) or not egress.HEX_SHA256.fullmatch(digest)):
        raise egress.Denied("Invalid reviewed approval pin values")
    if prior_approval is not None and (
            not isinstance(prior_approval, (list, tuple)) or len(prior_approval) != 2
            or not isinstance(prior_approval[0], str) or not egress.RESEARCH_PATH.fullmatch(prior_approval[0])
            or not isinstance(prior_approval[1], str) or not egress.HEX_SHA256.fullmatch(prior_approval[1])):
        raise egress.Denied("Invalid prior_horizons_approval")
    try:
        module = ast.parse(raw)
    except (SyntaxError, ValueError) as exc:
        raise egress.Denied("Invalid Python in approval pin file") from exc
    lines = raw.split(b"\n")

    pin_stmt = _single_top_level_assign(module, "HORIZONS_APPROVAL")
    expected_pin = f'HORIZONS_APPROVAL = ("{reference}", "{digest}")'.encode("ascii")
    if pin_stmt.lineno != pin_stmt.end_lineno or lines[pin_stmt.lineno - 1] != expected_pin:
        raise egress.Denied("Expected exactly one single-line approval pin matching the record")
    restored_pin = (b"HORIZONS_APPROVAL = None" if prior_approval is None
                    else f'HORIZONS_APPROVAL = ("{prior_approval[0]}", "{prior_approval[1]}")'.encode("ascii"))
    lines[pin_stmt.lineno - 1] = restored_pin

    ua_targets = [n for n in ast.walk(module) if isinstance(n, ast.Name) and n.id == "HORIZONS_USER_AGENT"
                  and not isinstance(n.ctx, ast.Load)]
    if ua_targets:
        ua_stmt = _single_top_level_assign(module, "HORIZONS_USER_AGENT")
        if user_agent is not None:
            expected_ua = f"HORIZONS_USER_AGENT = {json.dumps(user_agent)}".encode("utf-8")
            if ua_stmt.lineno != ua_stmt.end_lineno or lines[ua_stmt.lineno - 1] != expected_ua:
                raise egress.Denied("HORIZONS_USER_AGENT does not match approved user_agent")
            if prior_approval is None:
                lines[ua_stmt.lineno - 1] = b"HORIZONS_USER_AGENT = None"

    hist_stmt = _single_top_level_assign(module, "HORIZONS_APPROVAL_HISTORY")
    if not isinstance(hist_stmt.value, ast.Tuple):
        raise egress.Denied("HORIZONS_APPROVAL_HISTORY must be a literal tuple")
    try:
        history = ast.literal_eval(hist_stmt.value)
    except (SyntaxError, ValueError) as exc:
        raise egress.Denied("HORIZONS_APPROVAL_HISTORY must contain only literals") from exc
    if not isinstance(history, tuple) or not history or history[-1] != (reference, digest, None):
        raise egress.Denied("HORIZONS_APPROVAL_HISTORY must append (reference, digest, None)")
    if prior_approval is not None and (len(history) < 2 or history[-2][:2] != tuple(prior_approval)):
        raise egress.Denied("HORIZONS_APPROVAL_HISTORY dropped or altered prior pin")
    start, end = hist_stmt.lineno - 1, hist_stmt.end_lineno
    if hist_stmt.lineno == hist_stmt.end_lineno:
        expected_hist = f"HORIZONS_APPROVAL_HISTORY = {_format_history_tuple(history)}".encode("utf-8")
        if lines[start] != expected_hist:
            raise egress.Denied("Unexpected tokens on HORIZONS_APPROVAL_HISTORY line")
        lines[start] = f"HORIZONS_APPROVAL_HISTORY = {_format_history_tuple(history[:-1])}".encode("utf-8")
    elif len(history) == 1:
        lines[start:end] = [b"HORIZONS_APPROVAL_HISTORY = ()"]
    else:
        last = hist_stmt.value.elts[-1]
        lines[last.lineno - 1:last.end_lineno] = []
    return b"\n".join(lines)


def _parse_utc_iso(value):
    if not isinstance(value, str):
        return None
    try:
        dt = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    return dt if dt.strftime("%Y-%m-%dT%H:%M:%SZ") == value else None


def _utc_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def is_forbidden_horizons_seed_path(path_text):
    if not isinstance(path_text, str) or not path_text or "\x00" in path_text:
        return True
    for part in re.split(r"[/\\]", path_text):
        if not part:
            continue
        if part in {".", ".."} or ".." in part:
            return True
        low = part.casefold().rstrip(" .")
        for bad in HORIZONS_SEED_FORBIDDEN_NAMES:
            if bad == "..":
                continue
            if bad in {"access_tokens.db", "auth.json", "credentials.json"}:
                if low == bad:
                    return True
            elif low == bad or low.startswith(bad):
                return True
    return False


def _validate_run_id(run_id):
    if not isinstance(run_id, str) or _RUN_ID_RE.fullmatch(run_id) is None or ".." in run_id:
        raise egress.Denied("HORIZONS_INVALID_RUN_ID")
    return run_id


def _assert_no_private_contact(value):
    if isinstance(value, str):
        if HORIZONS_EMAIL_RE.search(value):
            raise egress.Denied("HORIZONS_PRIVATE_CONTACT_FORBIDDEN_IN_RECORD")
    elif isinstance(value, dict):
        for k, v in value.items():
            _assert_no_private_contact(k)
            _assert_no_private_contact(v)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _assert_no_private_contact(item)


def horizons_params_key(params):
    if not egress.horizons_observer_params(params):
        raise egress.Denied("Only asteroid observer requests are permitted")
    key = hashlib.sha256(json.dumps(params, sort_keys=True).encode("utf-8")).hexdigest()
    cmd = params["COMMAND"]
    desig = cmd.strip("'").rstrip(";").removeprefix("DES=")
    epochs = tuple(params["TLIST"].strip("'").split(","))
    if not epochs or len(set(epochs)) != len(epochs):
        raise egress.Denied("Invalid Horizons TLIST epochs")
    return key, cmd, desig, epochs


def _gcs_create_json(name, payload, *, conflict_reason=None):
    _assert_no_private_contact(payload)
    raw = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    url = f"https://storage.googleapis.com/upload/storage/v1/b/{egress.PRIVATE_BUCKET}/o"
    params = {"uploadType": "media", "name": name, "ifGenerationMatch": "0"}
    try:
        with egress._private_gcs("POST", url, params=params, content=raw) as response:
            if response.status_code == HORIZONS_LEDGER_CONFLICT_STATUS:
                raise egress.Denied(conflict_reason or f"HORIZONS_GCS_OBJECT_EXISTS: {name}")
            meta_raw = egress._read_whole(response, HORIZONS_LEDGER_META_MAX_BYTES, status=response.status_code)
    except (egress.RequestException, OSError) as exc:
        raise egress.Denied(f"HORIZONS_GCS_WRITE_FAILED: {name}") from exc
    try:
        meta = json.loads(meta_raw, object_pairs_hook=egress.unique_fields)
    except ValueError as exc:
        raise egress.Denied(f"HORIZONS_GCS_METADATA_INVALID: {name}") from exc
    if (not isinstance(meta, dict) or meta.get("bucket") != egress.PRIVATE_BUCKET or meta.get("name") != name
            or not isinstance(meta.get("generation"), str)
            or HORIZONS_GENERATION_RE.fullmatch(meta["generation"]) is None):
        raise egress.Denied(f"HORIZONS_GCS_METADATA_INVALID: {name}")
    return {
        "uri": f"gs://{egress.PRIVATE_BUCKET}/{name}",
        "name": name,
        "generation": meta["generation"],
        "sha256": hashlib.sha256(raw).hexdigest(),
        "bytes": len(raw),
    }


def _gcs_list_objects(prefix, *, max_pages=HORIZONS_LEDGER_MAX_PAGES):
    url = f"https://storage.googleapis.com/storage/v1/b/{egress.PRIVATE_BUCKET}/o"
    names, seen, token = [], set(), None
    for _ in range(max_pages):
        params = {"prefix": prefix, "fields": "items(name),nextPageToken"}
        if token is not None:
            params["pageToken"] = token
        try:
            with egress._private_gcs("GET", url, params=params) as response:
                raw = egress._read_whole(response, HORIZONS_MAX_RESPONSE_BYTES, status=response.status_code)
        except (egress.RequestException, OSError) as exc:
            raise egress.Denied(f"HORIZONS_GCS_LIST_FAILED: {prefix}") from exc
        try:
            page = json.loads(raw, object_pairs_hook=egress.unique_fields)
        except ValueError as exc:
            raise egress.Denied(f"HORIZONS_GCS_LIST_INVALID: {prefix}") from exc
        if not isinstance(page, dict):
            raise egress.Denied(f"HORIZONS_GCS_LIST_INVALID: {prefix}")
        items = page.get("items") or []
        if not isinstance(items, list):
            raise egress.Denied(f"HORIZONS_GCS_LIST_INVALID: {prefix}")
        for item in items:
            if not isinstance(item, dict) or not isinstance(item.get("name"), str) or not item["name"].startswith(prefix):
                raise egress.Denied(f"HORIZONS_GCS_LIST_INVALID: {prefix}")
            if item["name"] in seen:
                raise egress.Denied(f"HORIZONS_GCS_LIST_DUPLICATE: {item['name']}")
            seen.add(item["name"])
            names.append(item["name"])
        token = page.get("nextPageToken")
        if not token:
            return tuple(sorted(names))
        if not isinstance(token, str):
            raise egress.Denied(f"HORIZONS_GCS_LIST_INVALID: {prefix}")
    raise egress.Denied("HORIZONS_LEDGER_PAGINATION_LIMIT_EXCEEDED")


def _gcs_read_json(name, *, max_bytes=HORIZONS_LEDGER_META_MAX_BYTES, allow_missing=False, return_generation=False):
    url = f"https://storage.googleapis.com/storage/v1/b/{egress.PRIVATE_BUCKET}/o/{quote(name, safe='')}"
    try:
        with egress._private_gcs("GET", url, params={"alt": "media"}) as response:
            if allow_missing and response.status_code == HORIZONS_HTTP_NOT_FOUND_STATUS:
                return (None, None) if return_generation else None
            raw = egress._read_whole(response, max_bytes, status=response.status_code)
            gen = response.headers.get("x-goog-generation")
    except (egress.RequestException, OSError) as exc:
        raise egress.Denied(f"HORIZONS_GCS_READ_FAILED: {name}") from exc
    try:
        doc = json.loads(raw, object_pairs_hook=egress.unique_fields)
    except ValueError as exc:
        raise egress.Denied(f"HORIZONS_GCS_JSON_INVALID: {name}") from exc
    if not isinstance(doc, dict):
        raise egress.Denied(f"HORIZONS_GCS_JSON_INVALID: {name}")
    if not return_generation:
        return doc
    if not isinstance(gen, str) or HORIZONS_GENERATION_RE.fullmatch(gen) is None:
        try:
            with egress._private_gcs("GET", url, params={"fields": "bucket,name,generation"}) as meta_resp:
                meta_raw = egress._read_whole(meta_resp, HORIZONS_LEDGER_META_MAX_BYTES, status=meta_resp.status_code)
            meta = json.loads(meta_raw, object_pairs_hook=egress.unique_fields)
        except (egress.RequestException, OSError, ValueError) as exc:
            raise egress.Denied(f"HORIZONS_GCS_METADATA_INVALID: {name}") from exc
        if (not isinstance(meta, dict) or meta.get("bucket") != egress.PRIVATE_BUCKET or meta.get("name") != name
                or not isinstance(meta.get("generation"), str)
                or HORIZONS_GENERATION_RE.fullmatch(meta["generation"]) is None):
            raise egress.Denied(f"HORIZONS_GCS_METADATA_INVALID: {name}")
        gen = meta["generation"]
    return doc, gen


def _write_local_atomic(folder, name, raw, *, allow_identical_existing=False):
    target_dir = Path(folder)
    if not target_dir.is_absolute():
        raise egress.Denied("HORIZONS_LOCAL_PATH_NOT_ABSOLUTE")
    if (not isinstance(name, str) or not name or "/" in name or "\\" in name
            or name in {".", ".."} or name.startswith(".")):
        raise egress.Denied("HORIZONS_INVALID_LOCAL_FILENAME")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        directory = os.open(target_dir.anchor, flags)
    except OSError as exc:
        raise egress.Denied("HORIZONS_LOCAL_WRITE_FAILED") from exc
    try:
        for part in target_dir.parts[1:]:
            try:
                os.mkdir(part, mode=HORIZONS_DIR_MODE, dir_fd=directory)
            except FileExistsError:
                pass
            child = os.open(part, flags, dir_fd=directory)
            os.close(directory)
            directory = child
        pending = f".{name}.{uuid4().hex}.tmp"
        fd = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                     mode=HORIZONS_FILE_MODE, dir_fd=directory)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(pending, name, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False)
            except FileExistsError as exc:
                if not allow_identical_existing:
                    raise egress.Denied("HORIZONS_LOCAL_FILE_EXISTS") from exc
                existing_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory)
                with os.fdopen(existing_fd, "rb") as existing_stream:
                    if existing_stream.read() != raw:
                        raise egress.Denied("HORIZONS_LOCAL_CACHE_CONFLICT") from exc
        finally:
            os.unlink(pending, dir_fd=directory)
        os.fsync(directory)
    except egress.Denied:
        raise
    except OSError as exc:
        raise egress.Denied("HORIZONS_LOCAL_WRITE_FAILED") from exc
    finally:
        os.close(directory)
    return target_dir / name


def store_horizons_reply(folder, *, request_class, params, raw, http_status, request_id=None, complete=True):
    """Write the observed bytes and their metadata before interpreting the reply."""
    _, _, designation, epochs = horizons_params_key(params)
    request_id = uuid4().hex if request_id is None else request_id
    _validate_pin_ids("HORIZONS_INVALID_REPLY_ID", request_class=request_class, request_id=request_id)
    doc = dict(request_class=request_class, designation=designation, epochs_jd_utc=list(epochs),
               observer=params["CENTER"].strip("'"), http_status=http_status, utc_received=_utc_now(),
               complete=complete, sha256=hashlib.sha256(raw).hexdigest(),
               body_base64=base64.b64encode(raw).decode("ascii"))
    rel = Path("horizons_replies") / request_class / f"{request_id}.json"
    folder = Path(folder).absolute()
    payload = (json.dumps(doc, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    path = _write_local_atomic(folder / rel.parent, rel.name, payload)
    if prefix := os.environ.get("HORIZONS_REPLY_CHECKPOINT_PREFIX"):
        # The launcher supplies the attempt prefix in our fixed private release bucket.
        if not prefix.startswith("v1_release/") or ".." in prefix.split("/"):
            raise egress.Denied("Invalid Horizons reply checkpoint prefix")
        _gcs_create_json(f"{prefix}/moving/{rel.as_posix()}", doc)
    return path


@dataclass
class HorizonsRunLock:
    lock_seq: int
    run_id: str
    request_class: str
    claim_object: str
    claim_generation: str
    claim_uri: str
    utc_claimed: str = ""
    max_run_seconds: int = HORIZONS_RUN_LOCK_MAX_AGE_S
    launch_max_run_seconds: int | None = None
    released: bool = False
    release_info: dict = field(default_factory=dict)


@egress.policy_gate
def validate_horizons_launch_max_run(launch_max_run, *, max_run_seconds=HORIZONS_RUN_LOCK_MAX_AGE_S):
    from cloud import launch

    if type(max_run_seconds) is not int or max_run_seconds < HORIZONS_RUN_LOCK_MAX_AGE_S:
        raise egress.Denied("HORIZONS_RUN_LOCK_INVALID_ARGS")
    raw = launch_max_run.max_run if isinstance(launch_max_run, launch.Job) else launch_max_run
    if type(raw) is int:
        launch_s = raw
    elif isinstance(raw, str):
        try:
            launch_s = launch.duration_seconds(raw.strip())
        except ValueError as exc:
            raise egress.Denied("HORIZONS_RUN_LOCK_INVALID_ARGS") from exc
    else:
        raise egress.Denied("HORIZONS_RUN_LOCK_INVALID_ARGS")
    if launch_s <= 0:
        raise egress.Denied("HORIZONS_RUN_LOCK_INVALID_ARGS")
    if launch_s > max_run_seconds:
        raise egress.Denied("HORIZONS_RUN_LOCK_LAUNCH_MAX_RUN_EXCEEDS_LOCK")
    return launch_s


def _resolve_launch_max_run_seconds(launch_max_run, max_run_seconds):
    env_raw = os.environ.get(HORIZONS_LAUNCH_MAX_RUN_ENV)
    env_s = (validate_horizons_launch_max_run(env_raw, max_run_seconds=max_run_seconds)
             if env_raw is not None and env_raw.strip() != "" else None)
    arg_s = (validate_horizons_launch_max_run(launch_max_run, max_run_seconds=max_run_seconds)
             if launch_max_run is not None else None)
    if arg_s is None and env_s is None:
        if os.environ.get(HORIZONS_VM_WORKER_ENV) == "1":
            raise egress.Denied("HORIZONS_RUN_LOCK_LAUNCH_MAX_RUN_MISSING")
        return None
    if arg_s is not None and env_s is not None:
        return max(arg_s, env_s)
    return arg_s if arg_s is not None else env_s


@egress.policy_gate
def inspect_horizons_run_locks():
    names = _gcs_list_objects(HORIZONS_RUN_LOCKS_PREFIX, max_pages=HORIZONS_LEDGER_MAX_PAGES)
    claims, releases = set(), set()
    for full_name in names:
        rel = full_name[len(HORIZONS_RUN_LOCKS_PREFIX):]
        match = _RUN_LOCK_NAME_RE.fullmatch(rel)
        if match is None:
            raise egress.Denied(f"HORIZONS_RUN_LOCK_UNEXPECTED_OBJECT: {full_name}")
        seq = int(match.group(1))
        if not 1 <= seq <= HORIZONS_MAX_RUN_LOCKS:
            raise egress.Denied(f"HORIZONS_RUN_LOCK_UNEXPECTED_OBJECT: {full_name}")
        if match.group(2) == "claim":
            claims.add(seq)
        else:
            releases.add(seq)
    if releases - claims:
        raise egress.Denied("HORIZONS_RUN_LOCK_SEQUENCE_GAP")
    if claims and claims != set(range(1, max(claims) + 1)):
        raise egress.Denied("HORIZONS_RUN_LOCK_SEQUENCE_GAP")
    active = frozenset(claims - releases)
    next_seq = (max(claims) + 1) if claims else 1
    return {"claims": frozenset(claims), "releases": frozenset(releases), "active": active, "next_seq": next_seq}


@egress.policy_gate
def acquire_horizons_run_lock(*, run_id, request_class, approval_reference, approval_sha256, code_sha,
                              max_run_seconds=HORIZONS_RUN_LOCK_MAX_AGE_S, launch_max_run=None):
    _validate_run_id(run_id)
    if (request_class not in HORIZONS_ALLOWED_CLASSES
            or not isinstance(approval_reference, str) or not egress.RESEARCH_PATH.fullmatch(approval_reference)
            or not isinstance(approval_sha256, str) or not egress.HEX_SHA256.fullmatch(approval_sha256)
            or not isinstance(code_sha, str) or not egress.CODE_SHA.fullmatch(code_sha)
            or type(max_run_seconds) is not int or max_run_seconds < HORIZONS_RUN_LOCK_MAX_AGE_S):
        raise egress.Denied("HORIZONS_RUN_LOCK_INVALID_ARGS")
    launch_max_run_s = _resolve_launch_max_run_seconds(launch_max_run, max_run_seconds)
    state = inspect_horizons_run_locks()
    if state["active"]:
        raise egress.Denied("HORIZONS_RUN_LOCK_ACTIVE")
    seq = state["next_seq"]
    if seq > HORIZONS_MAX_RUN_LOCKS:
        raise egress.Denied("HORIZONS_RUN_LOCK_SEQUENCE_EXHAUSTED")
    claim_obj = f"{HORIZONS_RUN_LOCKS_PREFIX}lock_{seq:04d}.claim.json"
    utc_claimed = _utc_now()
    payload = {
        "lock_seq": seq,
        "run_id": run_id,
        "request_class": request_class,
        "approval_reference": approval_reference,
        "approval_sha256": approval_sha256,
        "code_sha": code_sha,
        "max_run_seconds": max_run_seconds,
        "utc_claimed": utc_claimed,
    }
    if launch_max_run_s is not None:
        payload["launch_max_run_seconds"] = launch_max_run_s
    meta = _gcs_create_json(claim_obj, payload, conflict_reason="HORIZONS_RUN_LOCK_CONFLICT")
    return HorizonsRunLock(
        lock_seq=seq, run_id=run_id, request_class=request_class,
        claim_object=claim_obj, claim_generation=meta["generation"], claim_uri=meta["uri"],
        utc_claimed=utc_claimed, max_run_seconds=max_run_seconds,
        launch_max_run_seconds=launch_max_run_s,
    )


@egress.policy_gate
def release_horizons_run_lock(lock, *, status="released"):
    if not isinstance(lock, HorizonsRunLock) or status not in HORIZONS_RUN_LOCK_RELEASE_STATUSES:
        raise egress.Denied("HORIZONS_RUN_LOCK_INVALID_RELEASE")
    if lock.released:
        return dict(lock.release_info)
    rel_obj = f"{HORIZONS_RUN_LOCKS_PREFIX}lock_{lock.lock_seq:04d}.release.json"
    payload = {
        "lock_seq": lock.lock_seq,
        "run_id": lock.run_id,
        "claim_object": lock.claim_object,
        "claim_generation": lock.claim_generation,
        "status": status,
        "utc_released": _utc_now(),
    }
    meta = _gcs_create_json(rel_obj, payload, conflict_reason="HORIZONS_RUN_LOCK_RELEASE_CONFLICT")
    lock.released = True
    lock.release_info = dict(payload, release_uri=meta["uri"], release_generation=meta["generation"])
    return dict(lock.release_info)


@egress.policy_gate
def reconcile_preempted_horizons_run_lock(*, lock_seq, run_id):
    _validate_run_id(run_id)
    if type(lock_seq) is not int or not 1 <= lock_seq <= HORIZONS_MAX_RUN_LOCKS:
        raise egress.Denied("HORIZONS_RUN_LOCK_INVALID_RELEASE")
    state = inspect_horizons_run_locks()
    if lock_seq not in state["active"]:
        raise egress.Denied("HORIZONS_RUN_LOCK_NOT_ACTIVE")
    claim_obj = f"{HORIZONS_RUN_LOCKS_PREFIX}lock_{lock_seq:04d}.claim.json"
    claim_doc, claim_gen = _gcs_read_json(claim_obj, return_generation=True)
    if claim_doc.get("run_id") != run_id or claim_doc.get("lock_seq") != lock_seq:
        raise egress.Denied("HORIZONS_RUN_LOCK_CLAIM_MISMATCH")
    claimed_dt = _parse_utc_iso(claim_doc.get("utc_claimed"))
    now_dt = _parse_utc_iso(_utc_now())
    declared_max = claim_doc.get("max_run_seconds", HORIZONS_RUN_LOCK_MAX_AGE_S)
    if (claimed_dt is None or now_dt is None
            or type(declared_max) is not int or declared_max < HORIZONS_RUN_LOCK_MAX_AGE_S):
        raise egress.Denied("HORIZONS_RUN_LOCK_CLAIM_MISMATCH")
    if (now_dt - claimed_dt).total_seconds() < declared_max:
        raise egress.Denied("HORIZONS_RUN_LOCK_NOT_EXPIRED")
    lock = HorizonsRunLock(
        lock_seq=lock_seq, run_id=run_id, request_class=claim_doc.get("request_class", ""),
        claim_object=claim_obj, claim_generation=claim_gen,
        claim_uri=f"gs://{egress.PRIVATE_BUCKET}/{claim_obj}",
    )
    return release_horizons_run_lock(lock, status="reconciled_after_preemption")


@contextmanager
def horizons_run_lock(*, run_id, request_class, approval_reference, approval_sha256, code_sha,
                      max_run_seconds=HORIZONS_RUN_LOCK_MAX_AGE_S, launch_max_run=None):
    lock = acquire_horizons_run_lock(
        run_id=run_id, request_class=request_class,
        approval_reference=approval_reference, approval_sha256=approval_sha256, code_sha=code_sha,
        max_run_seconds=max_run_seconds, launch_max_run=launch_max_run,
    )
    try:
        yield lock
    finally:
        release_horizons_run_lock(lock, status="released")


@dataclass
class HorizonsLedgerState:
    request_class: str
    lock_seq: int
    run_id: str
    prior_keys: set = field(default_factory=set)
    prior_pairs: set = field(default_factory=set)
    prior_epoch_attempts: dict = field(default_factory=dict)
    prior_http_attempts: int = 0
    slot_attempts: dict = field(default_factory=dict)
    slot_reconciled: dict = field(default_factory=dict)
    slot_answered: dict = field(default_factory=dict)


def _require_active_run_lock(run_lock, request_class, *, run_id=None):
    if (not isinstance(run_lock, HorizonsRunLock) or run_lock.released
            or run_lock.request_class != request_class
            or (run_id is not None and run_lock.run_id != run_id)):
        raise egress.Denied("HORIZONS_RUN_LOCK_REQUIRED")
    rel_obj = f"{HORIZONS_RUN_LOCKS_PREFIX}lock_{run_lock.lock_seq:04d}.release.json"
    if _gcs_read_json(rel_obj, allow_missing=True) is not None:
        run_lock.released = True
        raise egress.Denied("HORIZONS_RUN_LOCK_RELEASED_REMOTELY")
    claimed_dt = _parse_utc_iso(run_lock.utc_claimed)
    now_dt = _parse_utc_iso(_utc_now())
    if (claimed_dt is None or now_dt is None
            or type(run_lock.max_run_seconds) is not int
            or run_lock.max_run_seconds < HORIZONS_RUN_LOCK_MAX_AGE_S):
        raise egress.Denied("HORIZONS_RUN_LOCK_REQUIRED")
    if (run_lock.launch_max_run_seconds is not None
            and (type(run_lock.launch_max_run_seconds) is not int
                 or run_lock.launch_max_run_seconds <= 0
                 or run_lock.launch_max_run_seconds > run_lock.max_run_seconds)):
        raise egress.Denied("HORIZONS_RUN_LOCK_LAUNCH_MAX_RUN_EXCEEDS_LOCK")
    elapsed_s = (now_dt - claimed_dt).total_seconds()
    if elapsed_s < 0 or elapsed_s >= run_lock.max_run_seconds - HORIZONS_RUN_LOCK_SAFETY_MARGIN_S:
        raise egress.Denied("HORIZONS_RUN_LOCK_EXPIRED")


def _require_ledger_matches_lock(ledger_state, run_lock, *, request_class=None, run_id=None):
    if not isinstance(ledger_state, HorizonsLedgerState):
        raise egress.Denied("HORIZONS_LEDGER_STATE_INVALID")
    if request_class is not None and ledger_state.request_class != request_class:
        raise egress.Denied("HORIZONS_LEDGER_STATE_INVALID")
    _require_active_run_lock(run_lock, ledger_state.request_class, run_id=run_id)
    if ledger_state.lock_seq != run_lock.lock_seq or ledger_state.run_id != run_lock.run_id:
        raise egress.Denied("HORIZONS_LEDGER_LOCK_MISMATCH")


def _validate_class_cap(volume_caps, request_class):
    if request_class not in HORIZONS_ALLOWED_CLASSES or not isinstance(volume_caps, dict):
        raise egress.Denied("HORIZONS_VOLUME_CAP_UNSET")
    cap = volume_caps.get(request_class)
    if cap is None:
        raise egress.Denied("HORIZONS_VOLUME_CAP_UNSET")
    if (not isinstance(cap, dict) or not _CAP_A_KEYS <= set(cap)
            or any(type(cap[k]) is not int or cap[k] <= 0 for k in _CAP_A_KEYS)
            or cap["max_per_pair_attempts"] > HORIZONS_MAX_ATTEMPTS):
        raise egress.Denied("HORIZONS_VOLUME_CAP_INVALID")
    return cap


def _validate_attempt_doc(doc, *, slot_key, attempt_num):
    if (not isinstance(doc, dict) or set(doc) != _ATTEMPT_KEYS
            or doc["params_sha256"] != slot_key
            or type(doc["attempt"]) is not int or doc["attempt"] != attempt_num
            or not isinstance(doc["attempt_id"], str) or _REQUEST_ID_RE.fullmatch(doc["attempt_id"]) is None
            or doc["request_id"] != doc["attempt_id"]
            or not isinstance(doc["command"], str) or egress.HORIZONS_DESIGNATION.fullmatch(doc["command"]) is None
            or not isinstance(doc["tlist"], str) or egress.HORIZONS_EPOCHS.fullmatch(doc["tlist"]) is None
            or not isinstance(doc["mpcorb_sha256"], str) or egress.HEX_SHA256.fullmatch(doc["mpcorb_sha256"]) is None
            or not isinstance(doc["approval_reference"], str) or egress.RESEARCH_PATH.fullmatch(doc["approval_reference"]) is None
            or not isinstance(doc["approval_sha256"], str) or egress.HEX_SHA256.fullmatch(doc["approval_sha256"]) is None
            or not isinstance(doc["code_sha"], str) or egress.CODE_SHA.fullmatch(doc["code_sha"]) is None):
        raise egress.Denied("HORIZONS_LEDGER_ATTEMPT_INVALID")
    _validate_run_id(doc["run_id"])
    epochs = tuple(doc["tlist"].strip("'").split(","))
    if not epochs or len(set(epochs)) != len(epochs):
        raise egress.Denied("HORIZONS_LEDGER_ATTEMPT_INVALID")
    return doc["command"], epochs


@egress.policy_gate
def load_horizons_ledger_state(request_class, *, run_lock):
    if request_class not in HORIZONS_ALLOWED_CLASSES:
        raise egress.Denied("Unknown Horizons request class")
    _require_active_run_lock(run_lock, request_class)
    slots_prefix = f"{HORIZONS_LEDGER_PREFIX}{request_class}/slots/"
    names = _gcs_list_objects(slots_prefix, max_pages=HORIZONS_LEDGER_MAX_PAGES)
    grouped = {}
    for full_name in names:
        rel = full_name[len(slots_prefix):]
        parts = rel.split("/")
        if len(parts) != 2 or egress.HEX_SHA256.fullmatch(parts[0]) is None:
            raise egress.Denied(f"HORIZONS_LEDGER_UNEXPECTED_OBJECT: {full_name}")
        slot_key, fname = parts
        entry = grouped.setdefault(slot_key, {"attempts": {}, "reconciles": {}, "answered": None})
        if fname == "answered.json":
            entry["answered"] = full_name
            continue
        att_m = _ATTEMPT_NAME_RE.fullmatch(fname)
        if att_m is not None:
            num = int(att_m.group(1))
            if not 1 <= num <= HORIZONS_MAX_ATTEMPTS or num in entry["attempts"]:
                raise egress.Denied(f"HORIZONS_LEDGER_ATTEMPT_SEQUENCE_INVALID: {full_name}")
            entry["attempts"][num] = full_name
            continue
        rec_m = _RECONCILE_NAME_RE.fullmatch(fname)
        if rec_m is not None:
            entry["reconciles"][rec_m.group(1)] = full_name
            continue
        raise egress.Denied(f"HORIZONS_LEDGER_UNEXPECTED_OBJECT: {full_name}")

    state = HorizonsLedgerState(request_class=request_class, lock_seq=run_lock.lock_seq, run_id=run_lock.run_id)
    for slot_key, entry in sorted(grouped.items()):
        att_nums = sorted(entry["attempts"])
        if att_nums != list(range(1, len(att_nums) + 1)):
            raise egress.Denied(f"HORIZONS_LEDGER_ATTEMPT_SEQUENCE_INVALID: {slot_key}")
        att_docs, att_ids = [], set()
        for num in att_nums:
            doc = _gcs_read_json(entry["attempts"][num])
            cmd, epochs = _validate_attempt_doc(doc, slot_key=slot_key, attempt_num=num)
            att_docs.append(doc)
            att_ids.add(doc["attempt_id"])
            state.prior_keys.add(slot_key)
            state.prior_http_attempts += 1
            for ep in epochs:
                state.prior_pairs.add((cmd, ep))
                state.prior_epoch_attempts[(cmd, ep)] = state.prior_epoch_attempts.get((cmd, ep), 0) + 1
        if set(entry["reconciles"]) - att_ids:
            raise egress.Denied(f"HORIZONS_LEDGER_ORPHAN_RECONCILE: {slot_key}")
        for aid, rec_obj in entry["reconciles"].items():
            rec_doc = _gcs_read_json(rec_obj)
            if (rec_doc.get("params_sha256") != slot_key or rec_doc.get("request_class") != request_class
                    or rec_doc.get("attempt_id") != aid or rec_doc.get("adopted") is not False):
                raise egress.Denied(f"HORIZONS_LEDGER_RECONCILE_INVALID: {rec_obj}")
        state.slot_attempts[slot_key] = att_docs
        state.slot_reconciled[slot_key] = set(entry["reconciles"])
        if entry["answered"] is not None:
            ans = _gcs_read_json(entry["answered"])
            if (set(ans) != _ANSWERED_KEYS or ans["params_sha256"] != slot_key
                    or ans["request_class"] != request_class or ans["attempt_id"] not in att_ids):
                raise egress.Denied(f"HORIZONS_LEDGER_ANSWERED_INVALID: {slot_key}")
            state.slot_answered[slot_key] = ans
    return state


@egress.policy_gate
def check_horizons_cumulative_caps(ledger_state, *, run_lock, volume_caps, planned_params, cached_keys=frozenset()):
    _require_ledger_matches_lock(ledger_state, run_lock)
    cap = _validate_class_cap(volume_caps, ledger_state.request_class)
    planned_keys, planned_pairs = set(), set()
    planned_uncached_keys, planned_uncached_pairs = set(), set()
    for params in planned_params:
        key, cmd, _, epochs = horizons_params_key(params)
        planned_keys.add(key)
        for ep in epochs:
            planned_pairs.add((cmd, ep))
        if key not in cached_keys and key not in ledger_state.slot_answered:
            planned_uncached_keys.add(key)
            for ep in epochs:
                planned_uncached_pairs.add((cmd, ep))
    union_keys = ledger_state.prior_keys | planned_keys
    union_pairs = ledger_state.prior_pairs | planned_pairs
    if len(union_keys) > cap["max_logical_requests"]:
        raise egress.Denied("HORIZONS_VOLUME_LIMIT_EXCEEDED")
    if len(union_pairs) > cap["max_target_epochs"]:
        raise egress.Denied("HORIZONS_VOLUME_LIMIT_EXCEEDED")
    for pair in sorted(planned_uncached_pairs):
        if ledger_state.prior_epoch_attempts.get(pair, 0) >= cap["max_per_pair_attempts"]:
            raise egress.Denied("HORIZONS_LEDGER_PAIR_ATTEMPT_CAP")
    if ledger_state.prior_http_attempts + len(planned_uncached_keys) > cap["max_http_attempts"]:
        raise egress.Denied("HORIZONS_VOLUME_LIMIT_EXCEEDED")
    return {
        "union_keys": len(union_keys),
        "union_pairs": len(union_pairs),
        "planned_uncached_keys": len(planned_uncached_keys),
        "prior_http_attempts": ledger_state.prior_http_attempts,
    }


@egress.policy_gate
def check_horizons_before_attempt(ledger_state, *, run_lock, volume_caps, params):
    _require_ledger_matches_lock(ledger_state, run_lock)
    cap = _validate_class_cap(volume_caps, ledger_state.request_class)
    key, cmd, _, epochs = horizons_params_key(params)
    ans_obj = f"{HORIZONS_LEDGER_PREFIX}{ledger_state.request_class}/slots/{key}/answered.json"
    if key in ledger_state.slot_answered or _gcs_read_json(ans_obj, allow_missing=True) is not None:
        raise egress.Denied("HORIZONS_LEDGER_ALREADY_ANSWERED_UNSEEDED")
    attempts = ledger_state.slot_attempts.get(key, [])
    reconciled = ledger_state.slot_reconciled.get(key, set())
    if any(att["attempt_id"] not in reconciled for att in attempts):
        raise egress.Denied("HORIZONS_LEDGER_UNRECONCILED_ATTEMPT")
    if ledger_state.prior_http_attempts >= cap["max_http_attempts"]:
        raise egress.Denied("HORIZONS_LEDGER_CUMULATIVE_ATTEMPT_CAP")
    if len(attempts) >= cap["max_per_pair_attempts"] or len(attempts) >= HORIZONS_MAX_ATTEMPTS:
        raise egress.Denied("HORIZONS_LEDGER_KEY_ATTEMPT_CAP")
    for ep in epochs:
        if ledger_state.prior_epoch_attempts.get((cmd, ep), 0) >= cap["max_per_pair_attempts"]:
            raise egress.Denied("HORIZONS_LEDGER_PAIR_ATTEMPT_CAP")
    return len(attempts) + 1


def _verify_ledger_answered_slot(request_class, key, *, expected_desig=None, expected_epochs=None,
                                 active_mpcorb_sha256=None, active_spice_hashes=None, d10_record_path=None,
                                 ledger_state=None, ledger_prefix=None):
    prefix = f"{HORIZONS_LEDGER_PREFIX}{request_class}/slots/" if ledger_prefix is None else ledger_prefix
    slot_prefix = f"{prefix}{key}/"
    ans = None if ledger_state is None else ledger_state.slot_answered.get(key)
    if ans is None:
        ans = _gcs_read_json(f"{slot_prefix}answered.json", allow_missing=True)
    if ans is None:
        return None
    bucket_prefix = f"gs://{egress.PRIVATE_BUCKET}/"
    if (not isinstance(ans, dict) or set(ans) != _ANSWERED_KEYS
            or ans["params_sha256"] != key or ans["request_class"] != request_class
            or ans["api_version"] != HORIZONS_API_VERSION
            or not isinstance(ans["commit_uri"], str)
            or not ans["commit_uri"].startswith(bucket_prefix + HORIZONS_CHECKPOINTS_PREFIX)
            or not isinstance(ans["commit_generation"], str)
            or HORIZONS_GENERATION_RE.fullmatch(ans["commit_generation"]) is None):
        raise egress.Denied("HORIZONS_ANSWERED_VERIFICATION_FAILED")
    orig_pin = (ans["approval_reference"], ans["approval_sha256"])
    history = _validate_history_table()
    if orig_pin not in {(entry[0], entry[1]) for entry in history}:
        raise egress.Denied("HORIZONS_APPROVAL_NOT_IN_HISTORY")
    orig = _validate_owner_go_record(orig_pin[0], orig_pin[1], require_active_pin=False, d10_record_path=d10_record_path)
    eff_mpcorb = orig["control_draw_binding"]["mpcorb_sha256"] if active_mpcorb_sha256 is None else active_mpcorb_sha256
    eff_spice = _binding_spice_hashes(orig["control_draw_binding"]) if active_spice_hashes is None else active_spice_hashes
    if ans["mpcorb_sha256"] != eff_mpcorb:
        raise egress.Denied("HORIZONS_ANSWERED_VERIFICATION_FAILED")
    if ledger_state is not None:
        attempts = ledger_state.slot_attempts.get(key, ())
    else:
        attempts = []
        for full_name in _gcs_list_objects(slot_prefix, max_pages=HORIZONS_LEDGER_MAX_PAGES):
            fname = full_name[len(slot_prefix):]
            att_m = _ATTEMPT_NAME_RE.fullmatch(fname)
            if att_m is None:
                continue
            num = int(att_m.group(1))
            doc = _gcs_read_json(full_name)
            _validate_attempt_doc(doc, slot_key=key, attempt_num=num)
            attempts.append(doc)
    att_doc = next((a for a in attempts if a["attempt_id"] == ans["attempt_id"]), None)
    if att_doc is None:
        raise egress.Denied("HORIZONS_ANSWERED_VERIFICATION_FAILED")
    desig = att_doc["command"].strip("'").rstrip(";").removeprefix("DES=")
    epochs = tuple(att_doc["tlist"].strip("'").split(","))
    if ((expected_desig is not None and desig != expected_desig)
            or (expected_epochs is not None and tuple(expected_epochs) != epochs)
            or ans["designation"] != desig or ans["epochs_jd_utc"] != list(epochs)):
        raise egress.Denied("HORIZONS_ANSWERED_VERIFICATION_FAILED")
    commit_obj = ans["commit_uri"][len(bucket_prefix):]
    post_obj = f"{HORIZONS_CHECKPOINTS_PREFIX}{att_doc['run_id']}/horizons_log/{att_doc['attempt_id']}.post.json"
    post_doc = _gcs_read_json(post_obj, allow_missing=True)
    commit_doc, commit_gen = _gcs_read_json(
        commit_obj, max_bytes=HORIZONS_COMMIT_MAX_BYTES, allow_missing=True, return_generation=True,
    )
    ok, _, raw_body, parsed = _verify_commit_against_post_and_history(
        request_class=request_class, key=key, desig=desig, epochs=epochs, attempt_doc=att_doc,
        post_doc=post_doc, commit_doc=commit_doc, active_mpcorb_sha256=eff_mpcorb,
        active_spice_hashes=eff_spice, d10_record_path=d10_record_path,
    )
    if (commit_gen != ans["commit_generation"] or not ok
            or hashlib.sha256(raw_body).hexdigest() != ans["response_sha256"]
            or len(raw_body) != ans["response_bytes"]):
        raise egress.Denied("HORIZONS_ANSWERED_VERIFICATION_FAILED")
    return {"answered": dict(ans), "raw_body": raw_body, "parsed": parsed}


@egress.policy_gate
def read_horizons_ledger_receipt(request_class, params_sha256, *, active_mpcorb_sha256=None,
                                 active_spice_hashes=None, d10_record_path=None, ledger_prefix=None):
    if (request_class not in HORIZONS_ALLOWED_CLASSES
            or not isinstance(params_sha256, str) or egress.HEX_SHA256.fullmatch(params_sha256) is None):
        raise egress.Denied("HORIZONS_CACHE_RECEIPT_MISMATCH_OR_MISSING")
    verified = _verify_ledger_answered_slot(
        request_class, params_sha256,
        active_mpcorb_sha256=active_mpcorb_sha256,
        active_spice_hashes=active_spice_hashes,
        d10_record_path=d10_record_path,
        ledger_prefix=ledger_prefix,
    )
    return None if verified is None else verified["answered"]


def _validate_pin_ids(reason, *, request_class=None, request_id=None, attempt=None,
                      mpcorb_sha256=None, approval_reference=None, approval_sha256=None, code_sha=None):
    if ((request_class is not None and request_class not in HORIZONS_ALLOWED_CLASSES)
            or (request_id is not None and (not isinstance(request_id, str) or _REQUEST_ID_RE.fullmatch(request_id) is None))
            or (attempt is not None and (type(attempt) is not int or not 1 <= attempt <= HORIZONS_MAX_ATTEMPTS))
            or (mpcorb_sha256 is not None and (not isinstance(mpcorb_sha256, str) or egress.HEX_SHA256.fullmatch(mpcorb_sha256) is None))
            or (approval_reference is not None and (not isinstance(approval_reference, str) or egress.RESEARCH_PATH.fullmatch(approval_reference) is None))
            or (approval_sha256 is not None and (not isinstance(approval_sha256, str) or egress.HEX_SHA256.fullmatch(approval_sha256) is None))
            or (code_sha is not None and (not isinstance(code_sha, str) or egress.CODE_SHA.fullmatch(code_sha) is None))):
        raise egress.Denied(reason)


def _parse_and_verify_horizons_body(raw_body, *, request_class, designation, epochs):
    from . import moving_objects as mo

    if not isinstance(raw_body, (bytes, bytearray)) or len(raw_body) > HORIZONS_MAX_RESPONSE_BYTES:
        raise ValueError("Invalid Horizons body size")
    payload = json.loads(raw_body, object_pairs_hook=egress.unique_fields)
    if not isinstance(payload, dict) or payload.get("error"):
        raise mo.HorizonsError(f"Horizons error payload: {payload.get('error') if isinstance(payload, dict) else 'invalid'}")
    if (payload.get("signature") or {}).get("version") != HORIZONS_API_VERSION:
        raise egress.Denied("HORIZONS_API_VERSION_MISMATCH")
    parsed = mo.parse_observer(payload, list(epochs), designation, photometry=(request_class == HORIZONS_PREFILTER_CLASS))
    return parsed, payload


def _install_local_cache(cache_dir, *, key, raw_body, meta_doc):
    _assert_no_private_contact(meta_doc)
    body_path = _write_local_atomic(cache_dir, f"{key}.json", bytes(raw_body), allow_identical_existing=True)
    meta_raw = (json.dumps(meta_doc, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    meta_path = _write_local_atomic(cache_dir, f"{key}.meta.json", meta_raw, allow_identical_existing=True)
    return body_path, meta_path


def _meta_from_answered(ans):
    keys = ("params_sha256", "request_class", "designation", "epochs_jd_utc", "mpcorb_sha256",
            "approval_reference", "approval_sha256", "code_sha", "attempt_id", "request_id",
            "api_version", "response_sha256", "response_bytes", "utc_answered")
    return {k: (list(ans[k]) if k == "epochs_jd_utc" else ans[k]) for k in keys}


@egress.policy_gate
def write_horizons_pre_log(*, log_dir, run_id, request_id, request_class, params,
                           approval_reference, approval_sha256, code_sha, utc_started=None):
    _validate_run_id(run_id)
    _validate_pin_ids("HORIZONS_PRE_LOG_INVALID_ARGS", request_class=request_class, request_id=request_id,
                      approval_reference=approval_reference, approval_sha256=approval_sha256, code_sha=code_sha)
    key, _, desig, epochs = horizons_params_key(params)
    record = dict(
        request_id=request_id, attempt_id=request_id, utc_started=utc_started or _utc_now(),
        request_class=request_class, designation=desig, epochs_jd_utc=list(epochs), params_sha256=key,
        approval_reference=approval_reference, approval_sha256=approval_sha256, code_sha=code_sha,
    )
    _assert_no_private_contact(record)
    raw = (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    local_path = _write_local_atomic(log_dir, f"{request_id}.pre.json", raw, allow_identical_existing=False)
    gcs_name = f"{HORIZONS_CHECKPOINTS_PREFIX}{run_id}/horizons_log/{request_id}.pre.json"
    gcs_meta = _gcs_create_json(gcs_name, record, conflict_reason="HORIZONS_PRE_LOG_EXISTS")
    return {"record": record, "local_path": local_path, "gcs": gcs_meta}


@egress.policy_gate
def claim_horizons_attempt(ledger_state, *, run_lock, volume_caps, run_id, request_id, params,
                           mpcorb_sha256, approval_reference, approval_sha256, code_sha, pre_log_uri,
                           utc_started=None):
    _validate_run_id(run_id)
    _validate_pin_ids("HORIZONS_ATTEMPT_CLAIM_INVALID_ARGS", request_id=request_id, mpcorb_sha256=mpcorb_sha256,
                      approval_reference=approval_reference, approval_sha256=approval_sha256, code_sha=code_sha)
    if not isinstance(pre_log_uri, str) or not pre_log_uri.startswith(f"gs://{egress.PRIVATE_BUCKET}/"):
        raise egress.Denied("HORIZONS_ATTEMPT_CLAIM_INVALID_ARGS")
    attempt_num = check_horizons_before_attempt(
        ledger_state, run_lock=run_lock, volume_caps=volume_caps, params=params,
    )
    key, cmd, _, epochs = horizons_params_key(params)
    record = dict(
        attempt_id=request_id, request_id=request_id, attempt=attempt_num, run_id=run_id,
        params_sha256=key, command=cmd, tlist=params["TLIST"], mpcorb_sha256=mpcorb_sha256,
        approval_reference=approval_reference, approval_sha256=approval_sha256, code_sha=code_sha,
        pre_log_uri=pre_log_uri, utc_started=utc_started or _utc_now(),
    )
    att_obj = f"{HORIZONS_LEDGER_PREFIX}{ledger_state.request_class}/slots/{key}/attempt_{attempt_num:02d}.json"
    gcs_meta = _gcs_create_json(att_obj, record, conflict_reason="HORIZONS_LEDGER_ATTEMPT_CONFLICT")
    ledger_state.prior_keys.add(key)
    ledger_state.prior_http_attempts += 1
    ledger_state.slot_attempts.setdefault(key, []).append(record)
    ledger_state.slot_reconciled.setdefault(key, set())
    for ep in epochs:
        ledger_state.prior_pairs.add((cmd, ep))
        ledger_state.prior_epoch_attempts[(cmd, ep)] = ledger_state.prior_epoch_attempts.get((cmd, ep), 0) + 1
    return {"record": record, "gcs": gcs_meta}


@egress.policy_gate
def write_horizons_post_log(*, log_dir, run_id, request_id, attempt, approval_reference, approval_sha256,
                            http_status, api_version, response_sha256, response_bytes, outcome, error=None,
                            utc_completed=None):
    _validate_run_id(run_id)
    _validate_pin_ids("HORIZONS_POST_LOG_INVALID_ARGS", request_id=request_id, attempt=attempt,
                      approval_reference=approval_reference, approval_sha256=approval_sha256)
    if not isinstance(outcome, str) or not outcome:
        raise egress.Denied("HORIZONS_POST_LOG_INVALID_ARGS")
    record = dict(
        request_id=request_id, attempt_id=request_id, utc_completed=utc_completed or _utc_now(),
        attempt=attempt, approval_reference=approval_reference, approval_sha256=approval_sha256,
        http_status=http_status, api_version=api_version, response_sha256=response_sha256,
        response_bytes=response_bytes, outcome=outcome,
        error=None if error is None else str(error)[:HORIZONS_ERROR_SUMMARY_CHARS],
    )
    _assert_no_private_contact(record)
    raw = (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    local_path = _write_local_atomic(log_dir, f"{request_id}.post.json", raw, allow_identical_existing=False)
    gcs_name = f"{HORIZONS_CHECKPOINTS_PREFIX}{run_id}/horizons_log/{request_id}.post.json"
    gcs_meta = _gcs_create_json(gcs_name, record, conflict_reason="HORIZONS_POST_LOG_EXISTS")
    return {"record": record, "local_path": local_path, "gcs": gcs_meta}


@egress.policy_gate
def write_horizons_commit_checkpoint(*, run_id, request_id, attempt, request_class, params, mpcorb_sha256,
                                     approval_reference, approval_sha256, code_sha, raw_body, fetched_utc=None):
    _validate_run_id(run_id)
    _validate_pin_ids("HORIZONS_COMMIT_INVALID_ARGS", request_class=request_class, request_id=request_id,
                      attempt=attempt, mpcorb_sha256=mpcorb_sha256, approval_reference=approval_reference,
                      approval_sha256=approval_sha256, code_sha=code_sha)
    key, _, desig, epochs = horizons_params_key(params)
    parsed, _ = _parse_and_verify_horizons_body(raw_body, request_class=request_class, designation=desig, epochs=epochs)
    raw_bytes = bytes(raw_body)
    record = dict(
        params_sha256=key, request_class=request_class, designation=desig, epochs_jd_utc=list(epochs),
        mpcorb_sha256=mpcorb_sha256, approval_reference=approval_reference, approval_sha256=approval_sha256,
        code_sha=code_sha, attempt_id=request_id, request_id=request_id, attempt=attempt,
        fetched_utc=fetched_utc or _utc_now(), http_status=HORIZONS_HTTP_OK_STATUS,
        api_version=HORIZONS_API_VERSION, response_sha256=hashlib.sha256(raw_bytes).hexdigest(),
        response_bytes=len(raw_bytes), horizons_url=egress.HORIZONS,
        response_body_b64=base64.b64encode(raw_bytes).decode("ascii"),
    )
    commit_obj = f"{HORIZONS_CHECKPOINTS_PREFIX}{run_id}/commits/{key}_{request_id}.commit.json"
    gcs_meta = _gcs_create_json(commit_obj, record, conflict_reason="HORIZONS_COMMIT_EXISTS")
    return {"record": record, "gcs": gcs_meta, "parsed": parsed}


@egress.policy_gate
def write_horizons_answered_and_install_cache(ledger_state, *, run_lock, cache_dir, request_class, params, mpcorb_sha256,
                                              approval_reference, approval_sha256, code_sha, attempt_id,
                                              commit_uri, commit_generation, raw_body, utc_answered=None):
    _require_ledger_matches_lock(ledger_state, run_lock, request_class=request_class)
    _validate_pin_ids("HORIZONS_ANSWERED_INVALID_ARGS", request_class=request_class, request_id=attempt_id,
                      mpcorb_sha256=mpcorb_sha256, approval_reference=approval_reference,
                      approval_sha256=approval_sha256, code_sha=code_sha)
    if (not isinstance(commit_uri, str) or not commit_uri.startswith(f"gs://{egress.PRIVATE_BUCKET}/")
            or not isinstance(commit_generation, str) or HORIZONS_GENERATION_RE.fullmatch(commit_generation) is None):
        raise egress.Denied("HORIZONS_ANSWERED_INVALID_ARGS")
    key, _, desig, epochs = horizons_params_key(params)
    raw_bytes = bytes(raw_body)
    answered = dict(
        params_sha256=key, request_class=request_class, designation=desig, epochs_jd_utc=list(epochs),
        mpcorb_sha256=mpcorb_sha256, approval_reference=approval_reference, approval_sha256=approval_sha256,
        code_sha=code_sha, attempt_id=attempt_id, request_id=attempt_id, commit_uri=commit_uri,
        commit_generation=commit_generation, api_version=HORIZONS_API_VERSION,
        response_sha256=hashlib.sha256(raw_bytes).hexdigest(), response_bytes=len(raw_bytes),
        utc_answered=utc_answered or _utc_now(),
    )
    ans_obj = f"{HORIZONS_LEDGER_PREFIX}{request_class}/slots/{key}/answered.json"
    gcs_meta = _gcs_create_json(ans_obj, answered, conflict_reason="HORIZONS_LEDGER_ALREADY_ANSWERED_UNSEEDED")
    ledger_state.slot_answered[key] = answered
    body_path, meta_path = (None, None) if cache_dir is None else _install_local_cache(
        cache_dir, key=key, raw_body=raw_bytes, meta_doc=_meta_from_answered(answered),
    )
    return {"answered": answered, "gcs": gcs_meta, "body_path": body_path, "meta_path": meta_path}


def _verify_commit_against_post_and_history(*, request_class, key, desig, epochs, attempt_doc, post_doc,
                                            commit_doc, active_mpcorb_sha256, active_spice_hashes, d10_record_path):
    aid, att_num = attempt_doc["attempt_id"], attempt_doc["attempt"]
    if (not isinstance(post_doc, dict) or set(post_doc) != _POST_LOG_KEYS
            or post_doc["attempt_id"] != aid or post_doc["request_id"] != aid or post_doc["attempt"] != att_num
            or post_doc["approval_reference"] != attempt_doc["approval_reference"]
            or post_doc["approval_sha256"] != attempt_doc["approval_sha256"]):
        return False, "post_log_invalid", None, None
    if post_doc["http_status"] != HORIZONS_HTTP_OK_STATUS or post_doc["outcome"] != "ok":
        return False, f"post_not_ok:{post_doc['outcome']}", None, None
    if (post_doc["api_version"] != HORIZONS_API_VERSION
            or not isinstance(post_doc["response_sha256"], str)
            or egress.HEX_SHA256.fullmatch(post_doc["response_sha256"]) is None
            or type(post_doc["response_bytes"]) is not int
            or not 0 < post_doc["response_bytes"] <= HORIZONS_MAX_RESPONSE_BYTES):
        return False, "post_log_invalid", None, None
    if commit_doc is None:
        return False, "missing_commit", None, None
    if (not isinstance(commit_doc, dict) or set(commit_doc) != _COMMIT_KEYS
            or commit_doc["params_sha256"] != key or commit_doc["request_class"] != request_class
            or commit_doc["designation"] != desig or commit_doc["epochs_jd_utc"] != list(epochs)
            or commit_doc["mpcorb_sha256"] != attempt_doc["mpcorb_sha256"]
            or commit_doc["mpcorb_sha256"] != active_mpcorb_sha256
            or commit_doc["approval_reference"] != attempt_doc["approval_reference"]
            or commit_doc["approval_sha256"] != attempt_doc["approval_sha256"]
            or commit_doc["code_sha"] != attempt_doc["code_sha"]
            or commit_doc["attempt_id"] != aid or commit_doc["request_id"] != aid or commit_doc["attempt"] != att_num
            or commit_doc["http_status"] != HORIZONS_HTTP_OK_STATUS
            or commit_doc["api_version"] != HORIZONS_API_VERSION
            or commit_doc["response_sha256"] != post_doc["response_sha256"]
            or commit_doc["response_bytes"] != post_doc["response_bytes"]
            or commit_doc["horizons_url"] != egress.HORIZONS
            or not isinstance(commit_doc["response_body_b64"], str)):
        return False, "post_commit_mismatch", None, None
    try:
        raw_body = base64.b64decode(commit_doc["response_body_b64"].encode("ascii"), validate=True)
    except (ValueError, UnicodeEncodeError):
        return False, "commit_body_invalid", None, None
    if hashlib.sha256(raw_body).hexdigest() != commit_doc["response_sha256"] or len(raw_body) != commit_doc["response_bytes"]:
        return False, "commit_body_hash_mismatch", None, None
    try:
        parsed, _ = _parse_and_verify_horizons_body(
            raw_body, request_class=request_class, designation=desig, epochs=epochs,
        )
    except Exception:
        return False, "commit_body_parse_invalid", None, None
    orig_pin = (attempt_doc["approval_reference"], attempt_doc["approval_sha256"])
    try:
        history = _validate_history_table()
        if orig_pin not in {(entry[0], entry[1]) for entry in history}:
            return False, "approval_not_in_history", None, None
        orig = _validate_owner_go_record(
            orig_pin[0], orig_pin[1], require_active_pin=False, d10_record_path=d10_record_path,
        )
    except egress.Denied:
        return False, "approval_history_invalid", None, None
    if (request_class not in orig["allowed_classes"]
            or orig["control_draw_binding"]["mpcorb_sha256"] != active_mpcorb_sha256
            or not _is_valid_spice_hashes(active_spice_hashes)
            or any(orig["control_draw_binding"][k] != active_spice_hashes[k] for k in _SPICE_BINDING_KEYS)):
        return False, "approval_binding_mismatch", None, None
    return True, "ok", raw_body, parsed


def _write_reconcile_refusal(ledger_state, *, key, attempt_doc, reason):
    aid = attempt_doc["attempt_id"]
    rec_obj = f"{HORIZONS_LEDGER_PREFIX}{ledger_state.request_class}/slots/{key}/reconcile_{aid}.json"
    record = dict(
        params_sha256=key, request_class=ledger_state.request_class, attempt_id=aid, request_id=aid,
        attempt=attempt_doc["attempt"], run_id=attempt_doc["run_id"], adopted=False, reason=reason,
        utc_reconciled=_utc_now(),
    )
    _gcs_create_json(rec_obj, record, conflict_reason="HORIZONS_RECONCILE_EXISTS")
    ledger_state.slot_reconciled.setdefault(key, set()).add(aid)
    return record


@egress.policy_gate
def reconcile_horizons_slot(ledger_state, *, run_lock, request_class, params, active_mpcorb_sha256,
                            active_spice_hashes, cache_dir=None, d10_record_path=None):
    _require_ledger_matches_lock(ledger_state, run_lock, request_class=request_class)
    if (not isinstance(active_mpcorb_sha256, str) or egress.HEX_SHA256.fullmatch(active_mpcorb_sha256) is None
            or not _is_valid_spice_hashes(active_spice_hashes)):
        raise egress.Denied("HORIZONS_RECONCILE_INVALID_ARGS")
    key, _, desig, epochs = horizons_params_key(params)
    verified = _verify_ledger_answered_slot(
        request_class, key, expected_desig=desig, expected_epochs=epochs,
        active_mpcorb_sha256=active_mpcorb_sha256, active_spice_hashes=active_spice_hashes,
        d10_record_path=d10_record_path, ledger_state=ledger_state,
    )
    if verified is not None:
        ans, raw_body, parsed = verified["answered"], verified["raw_body"], verified["parsed"]
        ledger_state.slot_answered[key] = ans
        if cache_dir is not None:
            _install_local_cache(cache_dir, key=key, raw_body=raw_body, meta_doc=_meta_from_answered(ans))
        return {"status": "already_answered", "adopted": False, "answered": ans, "parsed": parsed}

    reconciled_now, reconciled_ids = [], ledger_state.slot_reconciled.setdefault(key, set())
    for att_doc in ledger_state.slot_attempts.get(key, ()):
        aid = att_doc["attempt_id"]
        if aid in reconciled_ids:
            continue
        post_obj = f"{HORIZONS_CHECKPOINTS_PREFIX}{att_doc['run_id']}/horizons_log/{aid}.post.json"
        post_doc = _gcs_read_json(post_obj, allow_missing=True)
        if post_doc is None:
            _write_reconcile_refusal(ledger_state, key=key, attempt_doc=att_doc, reason="transport_outcome_unknown")
            reconciled_now.append(aid)
            continue
        commit_obj = f"{HORIZONS_CHECKPOINTS_PREFIX}{att_doc['run_id']}/commits/{key}_{aid}.commit.json"
        commit_doc, commit_gen = _gcs_read_json(
            commit_obj, max_bytes=HORIZONS_COMMIT_MAX_BYTES, allow_missing=True, return_generation=True,
        )
        ok, reason, raw_body, parsed = _verify_commit_against_post_and_history(
            request_class=request_class, key=key, desig=desig, epochs=epochs, attempt_doc=att_doc,
            post_doc=post_doc, commit_doc=commit_doc, active_mpcorb_sha256=active_mpcorb_sha256,
            active_spice_hashes=active_spice_hashes, d10_record_path=d10_record_path,
        )
        if not ok:
            _write_reconcile_refusal(ledger_state, key=key, attempt_doc=att_doc, reason=reason)
            reconciled_now.append(aid)
            continue
        installed = write_horizons_answered_and_install_cache(
            ledger_state, run_lock=run_lock, cache_dir=cache_dir, request_class=request_class, params=params,
            mpcorb_sha256=att_doc["mpcorb_sha256"], approval_reference=att_doc["approval_reference"],
            approval_sha256=att_doc["approval_sha256"], code_sha=att_doc["code_sha"],
            attempt_id=aid, commit_uri=f"gs://{egress.PRIVATE_BUCKET}/{commit_obj}",
            commit_generation=commit_gen, raw_body=raw_body,
        )
        return {"status": "adopted", "adopted": True, "attempt_id": aid, "answered": installed["answered"], "parsed": parsed}
    return {"status": "reconciled", "adopted": False, "reconciled_ids": reconciled_now}


def _classify_horizons_http_200(raw_body, *, request_class, designation, epochs):
    from . import moving_objects as mo

    try:
        payload = json.loads(raw_body, object_pairs_hook=egress.unique_fields)
    except ValueError as exc:
        return "non_json_200", None, str(exc), None
    sig = payload.get("signature") if isinstance(payload, dict) else None
    api_ver = sig.get("version") if isinstance(sig, dict) and isinstance(sig.get("version"), str) else None
    if not isinstance(payload, dict) or payload.get("error"):
        err = payload.get("error") if isinstance(payload, dict) else "invalid payload"
        return "horizons_error", api_ver, str(err), None
    if api_ver != HORIZONS_API_VERSION:
        return "api_version_mismatch", api_ver, f"Expected Horizons API {HORIZONS_API_VERSION}, got {api_ver!r}", None
    try:
        parsed = mo.parse_observer(payload, list(epochs), designation, photometry=(request_class == HORIZONS_PREFILTER_CLASS))
    except (mo.HorizonsError, ValueError) as exc:
        return "parse_error", api_ver, str(exc), None
    return "ok", api_ver, None, parsed


def _validate_horizons_attempt_timeout(timeout):
    from . import moving_objects as mo

    eff = mo.HORIZONS_TIMEOUT_S if timeout is None else timeout
    if isinstance(eff, (int, float)) and not isinstance(eff, bool):
        bound = float(eff)
        valid = math.isfinite(bound) and bound > 0
    elif (isinstance(eff, tuple) and len(eff) == 2
          and all(isinstance(part, (int, float)) and not isinstance(part, bool) and math.isfinite(part) and part > 0
                  for part in eff)):
        bound = float(eff[0]) + float(eff[1])
        valid = True
    else:
        bound, valid = math.inf, False
    if not valid or bound > HORIZONS_RUN_LOCK_SAFETY_MARGIN_S:
        raise egress.Denied("HORIZONS_RUN_LOCK_TIMEOUT_EXCEEDS_MARGIN")
    return eff


@egress.policy_gate
def execute_horizons_attempt(session, ledger_state, *, run_lock, run_id, request_class, params,
                             log_dir, cache_dir, timeout=None, d10_record_path=None, request_id=None):
    if not isinstance(session, egress.Session) or session._purpose != "horizons_epochs" or session._closed:
        raise egress.Denied("Expected an open horizons_epochs session")
    _validate_run_id(run_id)
    eff_timeout = _validate_horizons_attempt_timeout(timeout)
    _require_ledger_matches_lock(ledger_state, run_lock, request_class=request_class, run_id=run_id)
    eff_d10 = _effective_d10_path(session, d10_record_path)
    approval, wire_ua = _verify_horizons_approval_with_ua(
        request_class, params=params, session=session, d10_record_path=eff_d10,
    )
    _check_horizons_request(
        "GET", egress.HORIZONS, {"params": dict(params)}, {"Accept-Encoding": "identity", "User-Agent": wire_ua},
        session, horizons_class=request_class, d10_record_path=eff_d10,
    )
    check_horizons_before_attempt(ledger_state, run_lock=run_lock, volume_caps=approval["volume_caps"], params=params)
    req_id = uuid4().hex if request_id is None else request_id
    _validate_pin_ids("HORIZONS_INVALID_REQUEST_ID", request_id=req_id)
    mpcorb_sha = session._horizons_coverage["active_mpcorb_sha256"]
    app_ref, app_sha, code_sha = approval["approval_reference"], approval["approval_sha256"], approval["code_sha"]
    _, _, desig, epochs = horizons_params_key(params)
    utc_started = _utc_now()

    pre = write_horizons_pre_log(
        log_dir=log_dir, run_id=run_id, request_id=req_id, request_class=request_class, params=params,
        approval_reference=app_ref, approval_sha256=app_sha, code_sha=code_sha, utc_started=utc_started,
    )
    claim = claim_horizons_attempt(
        ledger_state, run_lock=run_lock, volume_caps=approval["volume_caps"], run_id=run_id,
        request_id=req_id, params=params, mpcorb_sha256=mpcorb_sha, approval_reference=app_ref,
        approval_sha256=app_sha, code_sha=code_sha, pre_log_uri=pre["gcs"]["uri"], utc_started=utc_started,
    )
    attempt_num = claim["record"]["attempt"]
    http_status, api_version, resp_sha, resp_bytes, raw_body = None, None, None, None, None
    outcome, error, parsed, denied_exc = "transport_error", None, None, None
    try:
        response = session.horizons_get(
            request_class=request_class, params=params, timeout=eff_timeout, d10_record_path=eff_d10,
        )
    except RejectedHorizonsResponse as exc:
        http_status, raw_body = exc.status, exc.raw
        resp_sha, resp_bytes = hashlib.sha256(raw_body).hexdigest(), len(raw_body)
        store_horizons_reply(Path(log_dir).parent, request_class=request_class, params=params,
                             raw=raw_body, http_status=http_status, request_id=req_id, complete=exc.complete)
        if exc.transport_error:
            error = str(exc)
        else:
            outcome, error, denied_exc = "denied", str(exc), exc
    except egress.Denied as exc:
        outcome, error, denied_exc = "denied", str(exc), exc
    except egress.RequestException as exc:
        outcome, error = "transport_error", str(exc)
    else:
        try:
            http_status, raw_body = response.status_code, response.content
            resp_sha, resp_bytes = hashlib.sha256(raw_body).hexdigest(), len(raw_body)
        finally:
            response.close()
        store_horizons_reply(Path(log_dir).parent, request_class=request_class, params=params,
                             raw=raw_body, http_status=http_status, request_id=req_id)
        if http_status != HORIZONS_HTTP_OK_STATUS:
            outcome, error = "http_error", f"HTTP {http_status}"
        else:
            outcome, api_version, error, parsed = _classify_horizons_http_200(
                raw_body, request_class=request_class, designation=desig, epochs=epochs,
            )

    write_horizons_post_log(
        log_dir=log_dir, run_id=run_id, request_id=req_id, attempt=attempt_num,
        approval_reference=app_ref, approval_sha256=app_sha, http_status=http_status,
        api_version=api_version, response_sha256=resp_sha, response_bytes=resp_bytes,
        outcome=outcome, error=error,
    )
    if denied_exc is not None:
        raise denied_exc
    if outcome != "ok":
        return dict(ok=False, outcome=outcome, http_status=http_status, attempt=attempt_num, attempt_id=req_id, error=error)
    commit = write_horizons_commit_checkpoint(
        run_id=run_id, request_id=req_id, attempt=attempt_num, request_class=request_class, params=params,
        mpcorb_sha256=mpcorb_sha, approval_reference=app_ref, approval_sha256=app_sha,
        code_sha=code_sha, raw_body=raw_body,
    )
    installed = write_horizons_answered_and_install_cache(
        ledger_state, run_lock=run_lock, cache_dir=cache_dir, request_class=request_class, params=params,
        mpcorb_sha256=mpcorb_sha, approval_reference=app_ref, approval_sha256=app_sha,
        code_sha=code_sha, attempt_id=req_id, commit_uri=commit["gcs"]["uri"],
        commit_generation=commit["gcs"]["generation"], raw_body=raw_body,
    )
    return dict(
        ok=True, outcome="ok", http_status=HORIZONS_HTTP_OK_STATUS, attempt=attempt_num, attempt_id=req_id,
        parsed=parsed, answered=installed["answered"], commit_uri=commit["gcs"]["uri"],
        commit_generation=commit["gcs"]["generation"],
    )


def _validated_predicted_coords(binding, derived_pairs):
    from . import moving_objects as mo

    if binding["pairs"] != derived_pairs or canonical_json_sha256(derived_pairs) != binding["pairs_sha256"]:
        raise egress.Denied("HORIZONS_CONTROL_DRAW_MISMATCH")
    preds = binding["predicted_positions"]
    if (not isinstance(preds, list) or len(preds) != cfg.SSO_CONTROL_N
            or canonical_json_sha256(preds) != binding["predicted_positions_sha256"]):
        raise egress.Denied("HORIZONS_PREDICTED_POSITIONS_INVALID")
    coords, n_valid = [], 0
    for item, pair in zip(preds, derived_pairs):
        if (not isinstance(item, dict)
                or set(item) != {"command", "epoch_jd_utc", "predicted_ra_deg", "predicted_dec_deg"}
                or [item["command"], item["epoch_jd_utc"]] != pair):
            raise egress.Denied("HORIZONS_PREDICTED_POSITIONS_INVALID")
        ra, dec = item["predicted_ra_deg"], item["predicted_dec_deg"]
        if ra is None and dec is None:
            coords.append((None, None))
        elif type(ra) in (int, float) and type(dec) in (int, float) and mo.valid_coords(float(ra), float(dec)):
            coords.append((float(ra), float(dec)))
            n_valid += 1
        else:
            raise egress.Denied("HORIZONS_PREDICTED_POSITIONS_INVALID")
    if n_valid < _min_control_agree():
        raise egress.Denied("HORIZONS_PREDICTED_POSITIONS_INSUFFICIENT")
    return tuple(coords)


@egress.policy_gate
def verify_horizons_control_replay(*, spice_kernel_dir=None, de440s_path, gate_record_path=None,
                                   mpcorb_path, control_cache_dir, receipt_source, d10_record_path=None):
    from . import moving_objects as mo

    history = _validate_history_table()
    if not history:
        raise egress.Denied("HORIZONS_APPROVAL_NOT_IN_HISTORY")
    active_mpcorb_sha = _regular_file_sha256(mpcorb_path)
    checked_de440s = _check_regular_path(de440s_path)
    checked_kdir = None if spice_kernel_dir is None else _check_regular_path(spice_kernel_dir, expect_dir=True)
    checked_gate = None if gate_record_path is None else _check_regular_path(gate_record_path)
    try:
        provider = mo.AcceptedGaiaSpiceProvider(
            kernel_dir=checked_kdir, de440s_path=checked_de440s, gate_record_path=checked_gate,
        )
    except mo.GaiaSpiceAcceptanceError as exc:
        raise egress.Denied(exc.code) from exc
    active_spice = _spice_hashes_dict(
        provider.gate_record_sha256,
        provider.loaded_files["gaia_flp"],
        provider.loaded_files["de440s"],
    )
    with gzip.open(_check_regular_path(mpcorb_path), "rb") as stream:
        cat = mo.parse_mpc(stream)
    with iers.conf.set_temp("auto_download", False):
        derived_draw, derived_tdb = mo.control_draw(cat)
        derived_utc = mo.utc_mjd(derived_tdb)
    derived_pairs = [[f"'{num};'", f"{ut + mo.JD_MJD:.9f}"] for (num, _), ut in zip(derived_draw, derived_utc)]
    n_with_gaia = 0
    try:
        with provider:
            for t in derived_tdb:
                try:
                    provider.state(float(t))
                except mo.GaiaSSOError:
                    continue
                n_with_gaia += 1
    except mo.GaiaSpiceAcceptanceError as exc:
        raise egress.Denied(exc.code) from exc
    cache_dir = _check_regular_path(control_cache_dir, expect_dir=True)
    origin_preds, n_agree, n_verified = {}, 0, 0
    for idx, (cmd, ep) in enumerate(derived_pairs):
        params = dict(egress.HORIZONS_OBSERVER, COMMAND=cmd, TLIST=f"'{ep}'", QUANTITIES="'1'")
        key = hashlib.sha256(json.dumps(params, sort_keys=True).encode("utf-8")).hexdigest()
        body_path = cache_dir / f"{key}.json"
        if not body_path.exists() and not body_path.is_symlink():
            continue
        rows, receipt = verify_horizons_cache_receipt(
            HORIZONS_CONTROL_CLASS, params, body_path,
            active_mpcorb_sha256=active_mpcorb_sha, active_spice_hashes=active_spice,
            receipt_source=receipt_source, d10_record_path=d10_record_path,
        )
        orig_pin = (receipt["approval_reference"], receipt["approval_sha256"])
        if orig_pin not in origin_preds:
            orig = _validate_owner_go_record(
                orig_pin[0], orig_pin[1], require_active_pin=False, d10_record_path=d10_record_path,
            )
            origin_preds[orig_pin] = _validated_predicted_coords(orig["control_draw_binding"], derived_pairs)
        pred_ra, pred_dec = origin_preds[orig_pin][idx]
        n_verified += 1
        if pred_ra is None or pred_dec is None:
            continue
        h_ra, h_dec, _, _ = rows[0]
        sep = float(mo.separation(mo.direction(pred_ra, pred_dec), mo.direction(h_ra, h_dec)))
        if sep <= cfg.SSO_CONTROL_ARCSEC:
            n_agree += 1
    min_agree = _min_control_agree()
    return {
        "control_accepted": n_with_gaia >= min_agree and n_agree >= min_agree,
        "n_agree": n_agree,
        "n_verified": n_verified,
        "n_control_epochs_with_gaia": n_with_gaia,
        "active_mpcorb_sha256": active_mpcorb_sha,
        "active_gaia_gate_record_sha256": active_spice["gaia_gate_record_sha256"],
        "active_gaia_flp_sha256": active_spice["gaia_flp_sha256"],
        "active_de440s_sha256": active_spice["de440s_sha256"],
        "gaia_spice_gates_accepted": True,
    }


@egress.policy_gate
def restore_mpcorb_snapshot(folder, mpcorb_sha256, *protected):
    from . import fetch_routed

    if not isinstance(mpcorb_sha256, str) or egress.HEX_SHA256.fullmatch(mpcorb_sha256) is None:
        raise egress.Denied("HORIZONS_MPCORB_SNAPSHOT_SHA_INVALID")
    target_dir = _check_regular_path(folder, expect_dir=True)
    data_path, meta_path = target_dir / "MPCORB.DAT.gz", target_dir / "mpcorb.json"
    if data_path.exists() or data_path.is_symlink() or meta_path.exists() or meta_path.is_symlink():
        raise egress.Denied("HORIZONS_MPCORB_SNAPSHOT_DESTINATION_EXISTS")
    prefix = f"{HORIZONS_MPCORB_SNAPSHOTS_PREFIX}{mpcorb_sha256}/"
    info = _gcs_read_json(prefix + "mpcorb.json")
    if (not isinstance(info, dict) or info.get("file") != "MPCORB.DAT.gz"
            or info.get("sha256") != mpcorb_sha256 or type(info.get("bytes")) is not int
            or not 0 < info["bytes"] <= HORIZONS_MPCORB_MAX_BYTES):
        raise egress.Denied("HORIZONS_MPCORB_SNAPSHOT_META_INVALID")
    data_obj = prefix + "MPCORB.DAT.gz"
    url = f"https://storage.googleapis.com/storage/v1/b/{egress.PRIVATE_BUCKET}/o/{quote(data_obj, safe='')}"
    with fetch_routed.private_workspace(target_dir, *protected, prefix="mpcorb-snap-") as work:
        part = Path(work) / "MPCORB.DAT.gz"
        digest, total = hashlib.sha256(), 0
        try:
            with egress._private_gcs("GET", url, params={"alt": "media"}) as response:
                if response.status_code != HORIZONS_HTTP_OK_STATUS:
                    raise egress.Denied(f"HORIZONS_MPCORB_SNAPSHOT_MISSING: {data_obj}")
                with part.open("wb") as stream:
                    for block in response.iter_content(chunk_size=HORIZONS_MPCORB_CHUNK_BYTES):
                        if not block:
                            continue
                        total += len(block)
                        if total > info["bytes"] or total > HORIZONS_MPCORB_MAX_BYTES:
                            raise egress.Denied("HORIZONS_MPCORB_SNAPSHOT_HASH_MISMATCH")
                        digest.update(block)
                        stream.write(block)
        except egress.Denied:
            raise
        except (egress.RequestException, OSError) as exc:
            raise egress.Denied(f"HORIZONS_MPCORB_SNAPSHOT_READ_FAILED: {data_obj}") from exc
        if total != info["bytes"] or digest.hexdigest() != mpcorb_sha256:
            raise egress.Denied("HORIZONS_MPCORB_SNAPSHOT_HASH_MISMATCH")
        raw_data = part.read_bytes()
    meta_raw = (json.dumps(info, indent=2, sort_keys=True) + "\n").encode("utf-8")
    _write_local_atomic(target_dir.resolve(), "MPCORB.DAT.gz", raw_data, allow_identical_existing=False)
    _write_local_atomic(target_dir.resolve(), "mpcorb.json", meta_raw, allow_identical_existing=False)
    return data_path, dict(info)
