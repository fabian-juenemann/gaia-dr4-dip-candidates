"""Outbound HTTP policy. Production callers use a named purpose, never raw transports."""

import ast
import base64
from contextlib import contextmanager
from http.client import IncompleteRead
from datetime import date, datetime, timezone
from functools import wraps
import hashlib
import io
from itertools import combinations
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
from threading import Lock
from urllib.parse import quote, unquote, urlsplit
from uuid import uuid4
from xml.etree import ElementTree

import requests
from requests import Response
from requests.exceptions import ChunkedEncodingError, ConnectionError, HTTPError, RequestException, SSLError, Timeout
from requests.structures import CaseInsensitiveDict
from urllib3.exceptions import HTTPError as StreamError
from urllib3.exceptions import InvalidChunkLength, ProtocolError

from cloud.link_approval import PROOF as LINK_APPROVAL_PROOF, RECORD as LINK_APPROVAL_RECORD
from tools.run_class import LEDGER_PATH as RELEASE_LEDGER_PATH, RELEASE_PROOF_NAME

ROOT = Path(__file__).resolve().parents[1]
HEX_SHA256 = re.compile(r"[0-9a-f]{64}")
RESEARCH_PATH = re.compile(r"research/(?:[A-Za-z0-9][A-Za-z0-9_.-]*/)*[A-Za-z0-9][A-Za-z0-9_.-]*")
CODE_SHA = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
DZA_PILOT_REVIEWS_DIR = "research/reviews/dza_pilot"
# Owner decision REVGAP (2026-12-10, research/owner_answer_20261210_revgap.txt): until Codex returns, a review that
# needs a foreign family may be done by a separate, independent, blind Claude Opus session, recorded as
# rNNN_claude_interim.md (INTERIM_SAME_FAMILY). It counts as a foreign-family review, so it maps to its own family
# label "anthropic-interim", which is never a builder family. The window (until Codex returns) is enforced where
# reviews are created (orchestrator review scripts), not in this gate; interim records made inside the window stay
# valid evidence afterwards. Interim records never count for the DZA pilot two-family rule (INTERIM_REVIEW_SUFFIX).
REVIEW_FAMILY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*_(claude_interim|claude|google|openai)")
BUILDER_FAMILIES = frozenset({"google", "openai", "anthropic"})
INTERIM_REVIEW_SUFFIX = "claude_interim"
REVIEW_SUFFIX_TO_FAMILY = {
    "claude": "anthropic",
    "google": "google",
    "openai": "openai",
    INTERIM_REVIEW_SUFFIX: "anthropic-interim",
}
PILOT_REVIEW_FILENAME = re.compile(r"r[0-9]+_(?:(?:claude|google|openai)\.md|desc\.txt)")
REVIEW_VERDICT = ("VERDICT: pass", "HIGH_FINDINGS: 0")
REVIEW_COVERAGE_PROOF = ".work-git-review-proof.json"
REVIEW_COVERED_PINS = frozenset({"DZA_PILOT_APPROVAL", "DZA_LARGE_APPROVAL", "DZA_LARGE_ROWS_APPROVAL"})
# Rule 28 (2026-12-10): no external standard, structural mapping of committed pin constants to approval purposes,
# chosen before seeing DR4 data.
PIN_PURPOSES = {
    "DZA_APPROVAL": "dza_range",
    "DZA_PILOT_APPROVAL": "dza_runlist_pilot",
    "DZA_LARGE_APPROVAL": "dza_runlist_large",
    "DZA_LARGE_ROWS_APPROVAL": "dza_runlist_large_rows",
    "SIMBAD_APPROVAL": "simbad_shortlist",
    "ATLAS_APPROVAL": "atlas_shortlist",
    "HORIZONS_APPROVAL": "horizons_epochs",
}
# Rule 28 (2026-12-10): no external standard, declared sets of pin constants allowed to share one single-parent
# pin commit (each pin still fails closed independently on its own approval record and reviewed_parent),
# chosen after seeing DR4 data.
CO_PINNABLE_SETS = (
    frozenset({"ATLAS_APPROVAL", "SIMBAD_APPROVAL"}),
)
# Rule 28: Closed set of single-line *_APPROVAL pin constants in cat1/egress.py
# (docs/EGRESS.md:8-26 "Only reviewed code constants, hash-pinned committed records under research/"
# for ATLAS_APPROVAL, SIMBAD_APPROVAL, DZA_APPROVAL, DZA_PILOT_APPROVAL, DZA_LARGE_APPROVAL,
# DZA_LARGE_ROWS_APPROVAL, and HORIZONS_APPROVAL; no numeric threshold; structural pin registry).
SCOPED_APPROVAL_PINS = frozenset({
    "SIMBAD_APPROVAL", "ATLAS_APPROVAL", "DZA_APPROVAL",
    "DZA_PILOT_APPROVAL", "DZA_LARGE_APPROVAL", "DZA_LARGE_ROWS_APPROVAL",
})
APPROVAL_PINS = SCOPED_APPROVAL_PINS | {"HORIZONS_APPROVAL"}
REVIEW_COMMIT_TOKEN = re.compile(r"[0-9a-f]{7,64}")
NON_CODE_ROOT_DIRS = frozenset({"research", "docs", "tests", "prompts"})
REVIEW_DIFF_HEADER = re.compile(
    r"^(?:\*\*|#\s+)?(?:(?:[^`\n]*?(?:,\s*|\(\s*|:\s*))?\bdiff\s+`?([0-9a-f]{7,64})\.\.([0-9a-f]{7,64})`?(?:\s*\))?\.?(?:\*\*)?)$"
)
REVIEWED_HEAD_FIELD = re.compile(
    r"^(?:\*\*)?reviewed_head(?:\*\*)?\s*:\s*(?:\*\*)?`?([0-9a-f]{7,64})`?(?:\*\*)?\s*$",
    re.IGNORECASE,
)

# No roster or shortlist has been frozen. Only reviewed commits can set these
# pins (reference, SHA-256). They are deliberately not configuration settings.
DZA_APPROVAL = None
DZA_PILOT_APPROVAL = ("research/dza_runlist_pilot_approval_20261208.json", "7f3d31d55577e15c2875e78dbf3138bdc6d574b8cca3f7fb4aa5198c8eb405af")
DZA_LARGE_APPROVAL = ("research/dza_runlist_large_approval_20261210_ctldza_delta.json", "fdb124f78d6b5a16d38dbaf621241db49f26d339783f0364198bf5b60caf0624")
DZA_LARGE_ROWS_APPROVAL = None
DZA_FULL_OWNER_GO = None
SIMBAD_APPROVAL = None
ATLAS_APPROVAL = None
# Villanova-first evidence is not a request option or a run receipt.
VILLANOVA_OUTAGE_PIN = None
# Rule 28: AGENTS.md:61,307-308 ("The route stays closed in code until the opening change
# has passed two independent reviews"); append-only history enforces reviewed-pin replay (r312 M3).
# Tier 2 closure rule (before any live Horizons run).
HORIZONS_APPROVAL = ("research/horizons_epochs_owner_go_repin_20261211_0bd014bc2172.json", "bc97060749eac00ad3910d8b8b7c23724088b49a53ed66a4d9c4d31434b6d02f")
HORIZONS_APPROVAL_HISTORY = (("research/horizons_epochs_owner_go_20261210_1.json", "7475e5b20da9a2acf96e6f12d5c540b13f88cc95102dd4a2c7b9d1105bbdf257", None), ("research/horizons_epochs_owner_go_repin_20261211_0bd014bc2172.json", "bc97060749eac00ad3910d8b8b7c23724088b49a53ed66a4d9c4d31434b6d02f", None))
# Rule 28: JPL Fair Use Policy (docs/design/HORIZONS_OPENING_DESIGN.md Appendix A.4/C.3) and
# D10 = (b) owner-held contact record owner_answer_20261208_d10_address.txt (held outside the
# repository, hash-pinned in cat1/horizons_egress.py). Closed until owner pin.
HORIZONS_USER_AGENT = "sso-ephemeris-check/1.0 ({d10_contact})"

OWNER_GO = dict.fromkeys((
    "esa_selective_bulk", "gaia_tap_candidate", "archival_selective",
    "legacy_external", "atlas_visibility_probe", "model_cli", "calcat1_complete",
))
# Rule 28 / FP13 (external path, job mrgo1, 2026-12-11): owner go for the two model CLIs of the blind AI error-rate run.
# Source: research/owner_answer_20261210_error_rate_models.txt (owner verbatim 2026-12-10T22:18:19Z: "wir werden morgen
# astra 6.2 auf xhigh und fable 5.2 auf xhigh blind die tests machen lassen ... in einer sandbox ohne internet access")
# and research/owner_answer_20261210_error_rate_two_passes.txt (two passes, "ok" 22:27:27Z and 22:31:14Z). Scope stays
# as the owner said: only the Astra and Fable CLIs (cat1/ai_runner.py MODELS), only blind item packets, no source IDs,
# coordinates or names; the packet leak scan (cat1/mr_run.py setup and probe) runs before any model call. Opens no other
# OWNER_GO purpose.
OWNER_GO["model_cli"] = ("research/model_cli_owner_go_20261210.json",
                         "cb6dc843f9e3bbd9175fd4ace8cffd5af325a79877e3d940a07c89767f51d12c")
PRIVATE_BUCKET = os.environ.get("GAIA_GCS_BUCKET", "your-gcs-bucket")
# CALCAT1 owner go, 2026-12-11, "two complete VizieR tables ... with ReadMe and checksums" (record held outside the repo).
# See research/calcat1_report.md:18 for owner record SHA-256 ae9026e8396488d927b2491e7e40a08abce73097ef2c8a4d2009f67c3a8f7a1a.
# CDS File Summary, "FileName Lrecl Records" (opened 2026-12-11, research/calcat1_report.md).
# No primary endpoint probe in calcat1b (offline). Owner-go pin stays unset until after D25 review.
CALCAT1_BASE = "https://cdsarc.cds.unistra.fr/ftp"
CALCAT1_CATALOGUES = ("J/MNRAS/519/5271", "J/MNRAS/517/2190")
CALCAT1_FILES = ("ReadMe", "table.dat")
CALCAT1_URLS = frozenset(f"{CALCAT1_BASE}/{catalogue}/{name}" for catalogue in CALCAT1_CATALOGUES
                        for name in (*CALCAT1_FILES, "table.dat.gz"))
# technical: runner-owned log path. Unwritable logs stop before transport and cannot change accepted counts.
CALCAT1_REQUEST_LOG = Path("/work/out/calcat1_request_log")
DZA_REQUEST_LOG = Path("/work/out/dza_request_log")
DZA_ROSTER_PREFIX = "v1_release/dza/rosters/"
# AGENTS.md, Hard rules, DZA widening: "a pilot with 100 sources".
# This name is the single-use scope, not a function of any approval or run input.
DZA_PILOT_CLAIM = "runlist-pilot-100.json"
ATLAS_ROSTER_PREFIX = "v1_release/archival/atlas/shortlists/"
# Rule 28 (FP13 external path): no external source found (searched 2026-12-10 across docs/EGRESS.md,
# docs/PIPELINE.md, docs/PREREGISTRATION.md, and Apache Parquet format specification; internal
# not-sent.parquet receipt cap). Measured on all 46,337 real DR4 run-list source_ids
# (/work/ctx/dzapin1/runlist_20261207.parquet, fixed seed roster from rehearsal2c candidates.parquet):
# 468,897 bytes (10.12 bytes/row, snappy default) and 486,796 bytes (10.51 bytes/row, uncompressed).
# 16,000,000 bytes covers all 46,337 run-list rows with a >32x margin and matches the 16,000,000-byte
# short-list approval cap. Chosen after seeing DR4 data.
# technical: bounds private-bucket not-sent.parquet read size; exceeding it rejects approval with ValueError and never alters any science value.
SIMBAD_NOT_SENT_BYTES_LIMIT = 16_000_000
# Rule 28 / FP13 (2026-12-10, chosen before seeing results; after seeing DR4 data, before any live ATLAS
# shortlist run): external-path GCS root matching docs/ARCHIVAL.md:1142 (opened 2026-12-10, section
# "Visibility probe and owner approval": "Under `gs://your-gcs-bucket/v1_release/archival/atlas/<run>/targets/<ordinal>/`")
# and cloud/atlas_job.py:40.
ATLAS_RUN_ROOT = "v1_release/archival/atlas"
# Rule 28 / FP13 (2026-12-10, chosen before seeing results; after seeing DR4 data, before any live ATLAS
# shortlist run): external-path run-name allowlist matching cloud/atlas_job.py:1241. No source found for the
# exact 1-to-100 character subset (searched 2026-12-10 across repo docs: docs/ARCHIVAL.md, docs/EGRESS.md,
# docs/design/LIT_ATLAS_KE_DESIGN.md, cloud/atlas_job.py; no network); restricts run names to reject slashes
# and leading dots under ATLAS_RUN_ROOT per delegated vote D-ATLAS-RESUME (delegated_vote_20261210_atlas_resume.txt).
ATLAS_RUN_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}")
ESA_CDN = "https://cdn.gea.esac.esa.int/Gaia/"
HORIZONS = "https://ssd.jpl.nasa.gov/api/horizons.api"
HORIZONS_OBSERVER = {
    "EPHEM_TYPE": "OBSERVER", "CENTER": "'500@-139479'", "TIME_TYPE": "UT",
    "TLIST_TYPE": "JD", "CAL_FORMAT": "JD", "ANG_FORMAT": "DEG", "EXTRA_PREC": "YES",
    "TIME_DIGITS": "FRACSEC", "format": "json", "CSV_FORMAT": "YES",
}
HORIZONS_DESIGNATION = re.compile(
    r"'(?:[1-9][0-9]{0,7}|DES=[0-9]{4} (?:[A-Z]{2}[0-9]{0,7}|P-L|T-[123]));'")
HORIZONS_EPOCHS = re.compile(r"'[0-9]{7}\.[0-9]{9}(?:,[0-9]{7}\.[0-9]{9})*'")
DE440S = "https://naif.jpl.nasa.gov/pub/naif/generic_kernels/spk/planets/de440s.bsp"
MPCORB = "https://www.minorplanetcenter.net/iau/MPCORB/MPCORB.DAT.gz"
ATLAS = "https://fallingstar-data.com/forcedphot/"
# Rule 28 / FP13 (2026-12-10, chosen before seeing results; after seeing DR4 data, before any live ATLAS
# shortlist run): external-path URL allowlists matching cloud/atlas_job.py:203,217 and delegated vote
# D-ATLAS-RESUME (delegated_vote_20261210_atlas_resume.txt). Opened repo sources (2026-12-10):
# docs/ARCHIVAL.md:948,952 (section "Survey evidence and what it establishes": "POST to `/queue/` with token
# authentication" and "Probe 001 observed the static result path `/forcedphot/static/results/job{task:05d}.txt`
# for task 5448524") and tests/fixtures/atlas_visibility_probe_001.json:1 ("result_path":"/forcedphot/static/results/job5448524.txt").
# For the 1-to-18 digit and leading non-zero digit bounds: no source found (searched 2026-12-10 across repo
# and box docs: docs/ARCHIVAL.md, docs/EGRESS.md, docs/design/LIT_ATLAS_KE_DESIGN.md,
# tests/fixtures/atlas_visibility_probe_001.json, cloud/atlas_job.py; no local copy of atlasserver or
# fallingstar-data.com/forcedphot/apiguide/ on box, no network), chosen before seeing results.
ATLAS_TASK_URL = re.compile(re.escape(ATLAS + "queue/") + r"[1-9][0-9]{0,17}/")
ATLAS_RESULT_URL = re.compile(re.escape(ATLAS + "static/results/") + r"job[0-9]{1,18}\.txt")
SIMBAD = "https://simbad.cds.unistra.fr/simbad/sim-tap/sync"
METADATA = "http://metadata.google.internal/computeMetadata/v1/"
SECRET = "https://secretmanager.googleapis.com/v1/projects/your-gcp-project/secrets/atlas-forcedphot-token/versions/latest:access"
# Rule 28: GCP Secret Manager secret name and endpoint for the owner-held D10 contact record
# (owner_answer_20261208_d10_address.txt, withheld outside the repo, hash-pinned in cat1/horizons_egress.py),
# reusing the cat1/egress.py:100 ATLAS Secret Manager pattern in project your-gcp-project.
# No source found (searched 2026-12-09 across docs/EGRESS.md, docs/ARCHIVAL.md, and
# docs/design/HORIZONS_OPENING_DESIGN.md); chosen after seeing DR4 data (before live Horizons run).
HORIZONS_D10_SECRET_NAME = "horizons-d10-contact-record"
HORIZONS_D10_SECRET = (
    "https://secretmanager.googleapis.com/v1/projects/your-gcp-project/secrets/"
    f"{HORIZONS_D10_SECRET_NAME}/versions/latest:access"
)
GOOGLE_OGLE = ("https://storage.googleapis.com/storage/v1/b/your-gcs-bucket/o/"
               "catalogs_v3%2Fexternal%2Fogle_complete.parquet")
TAP = "https://gea.esac.esa.int/tap-server/tap/sync"
GAIA_GAP_QUERY = "SELECT * FROM gaiadr4.gaia_gap"
GAIA_GAP_PHOTO = GAIA_GAP_QUERY + " WHERE processing_module = 'PHOTO'"
HATS = "https://ipac-irsa-ztf.s3.amazonaws.com/ztf/enhanced/dr24/lc/hats/"
ARCHIVAL_PILOT = (HATS, "https://nasa-irsa-wise.s3.us-west-2.amazonaws.com/",
                  "https://stpubdata.s3.us-east-1.amazonaws.com/", "https://www.astrouw.edu.pl/ogle/",
                  "https://archive.stsci.edu/hlsps/", "https://archive.stsci.edu/missions/tess/",
                  "https://stpubdata.s3.amazonaws.com/")
LIST_DR3 = "https://gaia-dr4.eu-1.cdn77-storage.com/"
DZA_PRODUCTS = frozenset({"af", "ast"})
BYTE_RANGE = re.compile(r"bytes=(0|[1-9][0-9]{0,18})-(0|[1-9][0-9]{0,18})")
HEADERS = {
    "atlas_shortlist": {"authorization", "accept"},
    "atlas_visibility_probe": {"authorization", "accept"},
    "google_project": {"authorization", "metadata-flavor"},
    "dza_range": {"range"},
    "esa_selective_bulk": {"range"},
    "archival_selective": {"range", "if-match"},
    "ztf_hats_stage": {"range", "if-match"},
    "horizons_epochs": {"user-agent"},
}
PURPOSES = frozenset(OWNER_GO) | {
    "bulk_complete_file", "atlas_shortlist", "simbad_shortlist", "horizons_epochs",
    "calibration_literature", "calibration_archival_pilot", "gaia_gap_complete", "google_project", "dza_range",
    "ztf_hats_stage",
}


class Denied(ValueError):
    """Policy failure before any transport call."""


def policy_gate(check):
    """Normalize every approval input failure without leaking its contents."""
    @wraps(check)
    def checked(*args, **kwargs):
        try:
            return check(*args, **kwargs)
        except Denied:
            raise
        except Exception as exc:
            raise Denied(f"{check.__qualname__} failed closed ({type(exc).__name__})") from exc
    return checked


@policy_gate
def verify_research_record(reference, sha256, *, root=None, read_blob=None):
    if (not isinstance(reference, str) or not RESEARCH_PATH.fullmatch(reference)
            or not isinstance(sha256, str) or not HEX_SHA256.fullmatch(sha256)):
        raise Denied("Approval requires a research/ file path and SHA-256")
    parts = PurePosixPath(reference).parts
    if any(part in {"auth.json", "access_tokens.db", "credentials.json"} for part in parts):
        raise Denied("Approval path must stay under research/")
    if read_blob is not None:
        raw = read_blob(reference)
    else:
        path = ROOT if root is None else root
        for part in parts:
            path = path / part
            if path.is_symlink():
                raise Denied("Approval reference cannot use a symlink")
        if not path.is_file():
            raise Denied("Missing approval record")
        raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != sha256:
        raise Denied("Approval SHA-256 mismatch")
    return raw


@policy_gate
def verify_review_bytes(reference, raw, expected_sha256=None):
    if not isinstance(reference, str) or not RESEARCH_PATH.fullmatch(reference) or not isinstance(raw, bytes):
        raise Denied("Approval requires a research/ file path and bytes")
    parts = PurePosixPath(reference).parts
    if any(part in {"auth.json", "access_tokens.db", "credentials.json"} for part in parts):
        raise Denied("Approval path must stay under research/")
    if expected_sha256 is not None:
        if not isinstance(expected_sha256, str) or not HEX_SHA256.fullmatch(expected_sha256):
            raise Denied("Approval requires a valid SHA-256")
        if hashlib.sha256(raw).hexdigest() != expected_sha256:
            raise Denied("Approval SHA-256 mismatch")
    if parts[:2] != ("research", "reviews") or len(parts) < 3:
        raise Denied("Review record must be under research/reviews/")
    match = REVIEW_FAMILY.fullmatch(PurePosixPath(reference).stem)
    if match is None:
        raise Denied("Review record filename must end with _claude, _claude_interim, _google or _openai")
    lines = [line for line in raw.decode("utf-8").splitlines() if line.strip()]
    if tuple(lines[-2:]) != REVIEW_VERDICT:
        raise Denied("Review record must end with VERDICT: pass and HIGH_FINDINGS: 0")
    return match.group(1)


@policy_gate
def verify_review_record(reference, sha256, *, root=None, read_blob=None):
    raw = verify_research_record(reference, sha256, root=root, read_blob=read_blob)
    return verify_review_bytes(reference, raw, expected_sha256=sha256)


@policy_gate
def review_declared_commits(raw):
    """Extract reviewed commit tokens only from explicit diff X..Y header lines or reviewed_head fields."""
    if not isinstance(raw, bytes):
        raise Denied("Review record content must be bytes")
    text = raw.decode("utf-8")
    commits = []
    seen = set()
    in_fence = False
    in_header = True
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence or not stripped:
            continue
        if re.match(r"^#{2,6}\s", stripped):
            in_header = False
            continue
        if line[:1].isspace() or stripped.startswith(("- ", "* ", "+ ", ">")) or re.match(r"^[0-9]+\.\s", stripped):
            continue
        head_match = REVIEWED_HEAD_FIELD.fullmatch(stripped)
        if head_match is not None:
            token = head_match.group(1)
            if token not in seen:
                seen.add(token)
                commits.append(token)
            continue
        if in_header and not re.search(r"\bgit\s+diff\b", stripped, re.IGNORECASE):
            diff_match = REVIEW_DIFF_HEADER.fullmatch(stripped)
            if diff_match is not None:
                token = diff_match.group(2)
                if token not in seen:
                    seen.add(token)
                    commits.append(token)
    return tuple(commits)


@policy_gate
def scoped_approval(purpose, *, _pin=None, _root=None, _read_blob=None):
    pin, prefix, extra, optional = {
        "dza_range": (DZA_APPROVAL, DZA_ROSTER_PREFIX, set(), set()),
        "dza_runlist_pilot": (DZA_PILOT_APPROVAL, DZA_ROSTER_PREFIX,
                              {"owner_go_reference", "owner_go_sha256", "review_records"},
                              {"followup_reviews"}),
        "dza_runlist_large": (DZA_LARGE_APPROVAL, DZA_ROSTER_PREFIX,
                              {"owner_go_reference", "owner_go_sha256", "review_records", "stage", "builder_family"},
                              {"followup_reviews"}),
        "dza_runlist_large_rows": (DZA_LARGE_ROWS_APPROVAL, DZA_ROSTER_PREFIX,
                                   {"owner_go_reference", "owner_go_sha256", "go_kind", "review_records",
                                    "stage", "builder_family", "index_manifest_sha256", "projected_bytes",
                                    "scope", "run_list_sha256", "source_count", "products", "shard_count",
                                    "column_set_sha256"},
                                   {"followup_reviews"}),
        "simbad_shortlist": (SIMBAD_APPROVAL, ATLAS_ROSTER_PREFIX,
                             {"atlas_run", "export_receipt_reference", "export_receipt_sha256",
                              "not_sent_object", "not_sent_generation", "not_sent_bytes"}, set()),
        "atlas_shortlist": (ATLAS_APPROVAL, ATLAS_ROSTER_PREFIX,
                            {"mjd", "visibility_sha256", "rule_sha256",
                             "export_receipt_reference", "export_receipt_sha256"}, set()),
    }[purpose]
    if _pin is not None:
        pin = _pin
    if pin is None:
        raise Denied(f"{purpose} is disabled without a committed scoped approval")
    reference, digest = pin
    extension = ("json" if purpose in ("dza_range", "dza_runlist_pilot", "dza_runlist_large", "dza_runlist_large_rows")
                 else "parquet")
    raw = verify_research_record(reference, digest, root=_root, read_blob=_read_blob)
    record = json.loads(raw, object_pairs_hook=unique_fields)
    required = {"purpose", "date", "sha256", "object", "generation", "bytes", "reviewed_parent"}
    if purpose == "dza_runlist_large_rows" and isinstance(record, dict) and "column_set_sha256" not in record:
        raise Denied("DZA large rows approval requires column_set_sha256")
    if (not isinstance(record, dict)
            or not (required | extra <= set(record) <= required | extra | optional)
            or record["purpose"] != purpose
            or date.fromisoformat(record["date"]).isoformat() != record["date"]
            or not HEX_SHA256.fullmatch(record["sha256"])
            or not CODE_SHA.fullmatch(record["reviewed_parent"])
            or not re.fullmatch(r"[1-9][0-9]{0,19}", record["generation"])
            or not re.fullmatch(re.escape(prefix) + rf"[A-Za-z0-9][A-Za-z0-9_-]{{0,99}}\.{extension}",
                                record["object"])
            or type(record["bytes"]) is not int or not 0 < record["bytes"] <= 16_000_000):
        raise ValueError
    if purpose in ("dza_runlist_pilot", "dza_runlist_large", "dza_runlist_large_rows"):
        reviews = record["review_records"]
        # Owner decision D25 = (a) (research/owner_answer_20261208_d25_external_one_review.txt;
        # see also D24 in research/owner_answer_20261208_d24_one_foreign_family.txt):
        # DZA large runs (stage 1 index and stage 2 rows) need at least one passed review from a foreign model family.
        min_reviews = 1 if purpose in ("dza_runlist_large", "dza_runlist_large_rows") else 2
        if (type(reviews) is not list or len(reviews) < min_reviews
                or any(type(item) is not dict or set(item) != {"reference", "sha256"} for item in reviews)):
            raise Denied("DZA approval requires valid pinned review records")
        followups = record.get("followup_reviews", [])
        if (type(followups) is not list
                or any(type(item) is not dict or set(item) != {"reference", "sha256"} for item in followups)):
            raise Denied("DZA approval followup_reviews must be a list of reference and sha256 entries")
        verify_research_record(record["owner_go_reference"], record["owner_go_sha256"], root=_root, read_blob=_read_blob)
        suffixes = [verify_review_record(item["reference"], item["sha256"], root=_root, read_blob=_read_blob)
                    for item in reviews]
        if purpose in ("dza_runlist_large", "dza_runlist_large_rows"):
            builder_family = record["builder_family"]
            if not isinstance(builder_family, str) or builder_family not in BUILDER_FAMILIES:
                raise Denied("DZA large approval requires builder_family in ('anthropic', 'google', 'openai')")
            if not any(REVIEW_SUFFIX_TO_FAMILY[suffix] != builder_family for suffix in suffixes):
                raise Denied("DZA large approval requires at least one passing review from a foreign family")
        elif len(set(suffixes) - {INTERIM_REVIEW_SUFFIX}) < 2:
            raise Denied("DZA pilot requires review records from at least two reviewer families")
        for item in followups:
            verify_review_record(item["reference"], item["sha256"], root=_root, read_blob=_read_blob)
        evidence = [(record["owner_go_reference"], record["owner_go_sha256"]),
                    *((item["reference"], item["sha256"]) for item in (*reviews, *followups))]
        if len({path for path, _ in evidence}) != len(evidence) or len({sha256 for _, sha256 in evidence}) != len(evidence):
            raise Denied("DZA approval requires distinct owner and review records")
    if purpose == "dza_runlist_large" and record["stage"] != "index":
        raise Denied("DZA large index approval requires stage = 'index'")
    if purpose == "dza_runlist_large_rows":
        from .fetch_dza_sharded import MAX_SHARDS
        go_kind = record["go_kind"]
        go_ref = record["owner_go_reference"]
        if go_kind not in ("delegated_vote_model_deputy", "owner_answer"):
            raise Denied("DZA large rows approval requires valid go_kind")
        if not go_ref.startswith(("research/owner_answer", "research/owner_go")) and go_kind != "delegated_vote_model_deputy":
            raise Denied("Delegated vote go record must set go_kind = 'delegated_vote_model_deputy'")
        if (record["stage"] != "rows"
                or not isinstance(record["index_manifest_sha256"], str)
                or not HEX_SHA256.fullmatch(record["index_manifest_sha256"])
                or type(record["projected_bytes"]) is not int or record["projected_bytes"] <= 0
                or record["scope"] not in ("full_run_list", "candidates_and_controls")
                or not isinstance(record["run_list_sha256"], str)
                or not HEX_SHA256.fullmatch(record["run_list_sha256"])
                or type(record["source_count"]) is not int or record["source_count"] <= 0
                or record["products"] != sorted(DZA_PRODUCTS)
                or type(record["shard_count"]) is not int or not 1 <= record["shard_count"] <= MAX_SHARDS
                or not isinstance(record["column_set_sha256"], str)
                or not HEX_SHA256.fullmatch(record["column_set_sha256"])):
            raise Denied("DZA large rows approval requires stage = 'rows', manifest hash, projected_bytes, scope, run_list_sha256, source_count, products, shard_count, and column_set_sha256")
    if purpose == "simbad_shortlist":
        if (not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", record["atlas_run"])
                or not re.fullmatch(re.escape(prefix) + r"[A-Za-z0-9][A-Za-z0-9_-]{0,99}\.parquet",
                                    record["not_sent_object"])
                or record["not_sent_object"] == record["object"]
                or not re.fullmatch(r"[1-9][0-9]{0,19}", record["not_sent_generation"])
                or type(record["not_sent_bytes"]) is not int
                or not 0 < record["not_sent_bytes"] <= SIMBAD_NOT_SENT_BYTES_LIMIT):
            raise ValueError
        verify_att_export_receipt(record, root=_root, read_blob=_read_blob)
    if purpose == "atlas_shortlist":
        from cloud.atlas_job import valid_mjd
        if (not isinstance(record["mjd"], list) or len(record["mjd"]) != 2 or not valid_mjd(*record["mjd"])
                or not HEX_SHA256.fullmatch(record["visibility_sha256"])
                or not HEX_SHA256.fullmatch(record["rule_sha256"])):
            raise ValueError
        verify_att_export_receipt(record, root=_root, read_blob=_read_blob)
    return dict(record, approval_reference=reference, approval_sha256=digest)


@policy_gate
def verify_att_export_receipt(approval, *, root=None, return_bytes=False, read_blob=None):
    """Verify the pinned ATT = (a) export receipt against the approved short-list SHA-256."""
    from . import shortlist_scope
    if not isinstance(approval, dict):
        raise Denied("ATT export receipt check requires a scoped approval record")
    raw = verify_research_record(
        approval["export_receipt_reference"], approval["export_receipt_sha256"],
        root=root, read_blob=read_blob,
    )
    payload = json.loads(raw, object_pairs_hook=unique_fields)
    try:
        validated = shortlist_scope.validate_att_export_receipt(
            payload, expected_short_list_sha256=approval["sha256"],
        )
    except ValueError as exc:
        raise Denied(f"ATT export receipt check failed: {exc}") from exc
    return (raw, validated) if return_bytes else validated


@policy_gate
def _git_proofs(*, root=None):
    # The VM bootstrap verifies these Git objects before starting any job.
    base = ROOT if root is None else Path(root)
    paths = [base / name for name in (".work-git-commit", ".work-git-parent")]
    if any(path.is_symlink() or not path.is_file() for path in paths):
        raise Denied("Missing or non-regular verified VM code proofs")
    return tuple(path.read_bytes() for path in paths)


@policy_gate
def _normalize_pin_assignment(lines, module, pin_name, *, expected=None, allow_none=False):
    targets = [node for node in ast.walk(module) if isinstance(node, ast.Name)
               and node.id == pin_name and not isinstance(node.ctx, ast.Load)]
    stmts = [stmt for stmt in module.body if isinstance(stmt, ast.Assign) and stmt.targets == targets]
    if len(targets) != 1 or len(stmts) != 1:
        raise Denied("Expected exactly one top-level assignment to the approval pin")
    stmt = stmts[0]
    if stmt.lineno != stmt.end_lineno:
        raise Denied("Expected exactly one single-line approval pin matching the record")
    index = stmt.lineno - 1
    line = lines[index]
    unpinned = f"{pin_name} = None".encode("ascii")
    if expected is not None:
        if line != expected or sum(1 for item in lines if item == expected) != 1:
            raise Denied("Expected exactly one single-line approval pin matching the record")
    elif not (allow_none and line == unpinned):
        val = stmt.value
        if (not isinstance(val, ast.Tuple) or len(val.elts) != 2
                or not all(isinstance(e, ast.Constant) and isinstance(e.value, str) for e in val.elts)):
            raise Denied("Expected a single-line approval pin tuple (reference, sha256) or None")
        ref, dig = val.elts[0].value, val.elts[1].value
        if (not RESEARCH_PATH.fullmatch(ref) or not HEX_SHA256.fullmatch(dig)
                or line != f'{pin_name} = ("{ref}", "{dig}")'.encode("ascii")):
            raise Denied("Expected a canonical single-line approval pin matching (research/..., sha256)")
    lines[index] = unpinned


@policy_gate
def normalize_approval_pins(raw):
    """Normalize every *_APPROVAL pin assignment line in cat1/egress.py to its unpinned None form."""
    if not isinstance(raw, bytes):
        raise Denied("Approval pin file bytes required")
    try:
        module = ast.parse(raw)
    except (SyntaxError, ValueError) as exc:
        raise Denied("Invalid Python in approval pin file") from exc
    discovered = {
        node.id
        for node in ast.walk(module)
        if isinstance(node, ast.Name) and node.id.endswith("_APPROVAL") and not isinstance(node.ctx, ast.Load)
    }
    if discovered != APPROVAL_PINS:
        raise Denied("Unexpected *_APPROVAL pin set in cat1/egress.py")
    lines = raw.split(b"\n")
    for pin_name in sorted(APPROVAL_PINS):
        _normalize_pin_assignment(lines, module, pin_name, allow_none=True)
    from . import horizons_egress
    horizons_egress.normalize_horizons_pin_lines(lines, module)
    return b"\n".join(lines)


@policy_gate
def _restore_reviewed_pin(raw, pin_name, reference, digest, *, prior_approval=None, user_agent=None):
    if pin_name == "HORIZONS_APPROVAL":
        from . import horizons_egress
        return horizons_egress.restore_horizons_reviewed_pin(
            raw, reference, digest, prior_approval, user_agent=user_agent,
        )
    if (pin_name not in SCOPED_APPROVAL_PINS
            or not isinstance(reference, str) or not RESEARCH_PATH.fullmatch(reference)
            or not isinstance(digest, str) or not HEX_SHA256.fullmatch(digest)):
        raise Denied("Invalid reviewed approval pin values")
    expected = f'{pin_name} = ("{reference}", "{digest}")'.encode("ascii")
    lines = raw.split(b"\n")
    try:
        module = ast.parse(raw)
    except (SyntaxError, ValueError) as exc:
        raise Denied("Invalid Python in approval pin file") from exc
    _normalize_pin_assignment(lines, module, pin_name, expected=expected)
    return b"\n".join(lines)


@policy_gate
def _parse_git_tree(raw, oid_len):
    oid_bytes = oid_len // 2
    entries = {}
    pos = 0
    total = len(raw)
    while pos < total:
        nul = raw.find(b"\0", pos)
        if nul <= pos or nul + 1 + oid_bytes > total:
            raise Denied("Malformed Git tree object in review coverage proof")
        header = raw[pos:nul]
        space = header.find(b" ")
        if space <= 0 or space + 1 >= len(header):
            raise Denied("Malformed Git tree entry header in review coverage proof")
        mode, name = header[:space], header[space + 1:]
        if name in entries or not re.fullmatch(rb"[0-7]{5,6}", mode):
            raise Denied("Invalid or duplicate Git tree entry in review coverage proof")
        entries[name] = (mode, raw[nul + 1:nul + 1 + oid_bytes].hex())
        pos = nul + 1 + oid_bytes
    return entries


@policy_gate
def _reviewed_code_state(raw_tree, oid_len, *, load_tree=None):
    """Derive the reviewed code set from the whole shipped root tree, excluding only non-code entries."""
    entries = _parse_git_tree(raw_tree, oid_len)
    ledger_parts = RELEASE_LEDGER_PATH.split("/")
    state = {}
    for name, entry in entries.items():
        decoded = name.decode("utf-8")
        if ((entry[0] == b"40000" and decoded in NON_CODE_ROOT_DIRS)
                or (entry[0] == b"100644" and decoded.endswith(".md"))):
            continue
        if (load_tree is not None and len(ledger_parts) == 2
                and entry[0] == b"40000" and decoded == ledger_parts[0]):
            sub_raw = load_tree(entry[1])
            if sub_raw is not None:
                sub_entries = _parse_git_tree(sub_raw, oid_len)
                ledger_name = ledger_parts[1].encode("utf-8")
                filtered = {
                    sub_name: sub_entry
                    for sub_name, sub_entry in sub_entries.items()
                    if not (sub_name == ledger_name and sub_entry[0] == b"100644")
                }
                if filtered:
                    state[name] = tuple(sorted(filtered.items()))
                continue
        state[name] = entry
    return state


@policy_gate
def is_reviewed_code_path(rel_path):
    """Return True if a repository path belongs to the shipped reviewed-code set."""
    cleaned = rel_path.strip("/")
    if cleaned == RELEASE_LEDGER_PATH:
        return False
    parts = PurePosixPath(cleaned).parts
    if not parts:
        return True
    if parts[0] in NON_CODE_ROOT_DIRS:
        return False
    return not (len(parts) == 1 and parts[0].endswith(".md"))


@policy_gate
def _parse_git_commit(raw, sha_len):
    headers = raw.partition(b"\n\n")[0].splitlines()
    if not headers or not headers[0].startswith(b"tree "):
        raise Denied("Malformed Git commit object in review coverage proof")
    tree_sha = headers[0][5:].decode("ascii")
    if len(tree_sha) != sha_len or not CODE_SHA.fullmatch(tree_sha):
        raise Denied("Invalid tree SHA in review coverage proof commit")
    parents = []
    for line in headers[1:]:
        if line.startswith(b"parent "):
            parent = line[7:].decode("ascii")
            if len(parent) != sha_len or not CODE_SHA.fullmatch(parent):
                raise Denied("Invalid parent SHA in review coverage proof commit")
            parents.append(parent)
    return tree_sha, tuple(parents)


@policy_gate
def _review_declared_commits_with_sidecar(reference, raw, sha_len, *, root=None, read_blob=None):
    """Return declared reviewed head commit token(s), reading and verifying a .meta.json sidecar when present."""
    inline = review_declared_commits(raw)
    if reference.endswith(".md"):
        sidecar_ref = reference[:-3] + ".meta.json"
        if not RESEARCH_PATH.fullmatch(sidecar_ref):
            raise Denied("Invalid review sidecar path")
        sidecar_bytes = None
        if read_blob is not None:
            try:
                sidecar_bytes = read_blob(sidecar_ref)
            except Denied:
                sidecar_bytes = None
            if sidecar_bytes is not None and len(sidecar_bytes) > 65_536:
                raise Denied("Invalid review sidecar file")
        else:
            sidecar_path = ROOT if root is None else Path(root)
            for part in PurePosixPath(sidecar_ref).parts:
                sidecar_path = sidecar_path / part
                if sidecar_path.is_symlink():
                    raise Denied("Review sidecar cannot use a symlink")
            if sidecar_path.exists():
                # technical: sidecar metadata JSON is ~250 bytes; 65536 stops malformed huge inputs with an error, writes no data.
                if (not sidecar_path.is_file() or sidecar_path.stat().st_mode & 0o111
                        or sidecar_path.stat().st_size > 65_536):
                    raise Denied("Invalid review sidecar file")
                sidecar_bytes = sidecar_path.read_bytes()
        if sidecar_bytes is not None:
            doc = json.loads(sidecar_bytes.decode("utf-8"), object_pairs_hook=unique_fields)
            required = {"review_reference", "review_sha256", "reviewed_base", "reviewed_head"}
            if type(doc) is not dict or set(doc) != required:
                raise Denied("Invalid review sidecar schema")
            if doc["review_reference"] != reference or doc["review_sha256"] != hashlib.sha256(raw).hexdigest():
                raise Denied("Review sidecar reference or SHA-256 mismatch")
            base_tok, head_tok = doc["reviewed_base"], doc["reviewed_head"]
            if (not isinstance(base_tok, str) or not REVIEW_COMMIT_TOKEN.fullmatch(base_tok)
                    or not isinstance(head_tok, str) or not REVIEW_COMMIT_TOKEN.fullmatch(head_tok)
                    or not (7 <= len(base_tok) <= sha_len and 7 <= len(head_tok) <= sha_len)):
                raise Denied("Invalid commit SHA in review sidecar")
            if any(not (head_tok.startswith(tok) or tok.startswith(head_tok)) for tok in inline):
                raise Denied("Review sidecar reviewed_head disagrees with inline header")
            return (head_tok,)
    return inline


@policy_gate
def _verify_review_coverage(approval, parent_raw, parent_sha, pin_name, *,
                            root=None, read_blob=None, review_proof_bytes=None):
    is_pilot = pin_name == "DZA_PILOT_APPROVAL"
    min_reviews = 2 if is_pilot else 1
    reviews = approval.get("review_records")
    if (type(reviews) is not list or len(reviews) < min_reviews
            or any(type(item) is not dict or set(item) != {"reference", "sha256"} for item in reviews)):
        raise Denied("DZA review coverage requires valid pinned review records")
    followups = approval.get("followup_reviews", [])
    if (type(followups) is not list
            or any(type(item) is not dict or set(item) != {"reference", "sha256"} for item in followups)):
        raise Denied("DZA followup_reviews must be a list of reference and sha256 entries")
    evidence = [(item["reference"], item["sha256"]) for item in (*reviews, *followups)]
    if "owner_go_reference" in approval or "owner_go_sha256" in approval:
        evidence.insert(0, (approval.get("owner_go_reference"), approval.get("owner_go_sha256")))
    if len({path for path, _ in evidence}) != len(evidence) or len({sha for _, sha in evidence}) != len(evidence):
        raise Denied("DZA approval requires distinct owner and review records")

    builder_family = None
    if not is_pilot:
        builder_family = approval.get("builder_family")
        if not isinstance(builder_family, str) or builder_family not in BUILDER_FAMILIES:
            raise Denied("DZA large approval requires builder_family in ('anthropic', 'google', 'openai')")

    sha_len = len(parent_sha)
    declared = set()
    families = set()
    foreign_reviews = 0
    for item in reviews:
        raw = verify_research_record(item["reference"], item["sha256"], root=root, read_blob=read_blob)
        suffix = verify_review_bytes(item["reference"], raw, expected_sha256=item["sha256"])
        if is_pilot:
            if suffix != INTERIM_REVIEW_SUFFIX:
                families.add(suffix)
            declared.update(review_declared_commits(raw))
        else:
            tokens = _review_declared_commits_with_sidecar(
                item["reference"], raw, sha_len, root=root, read_blob=read_blob,
            )
            if REVIEW_SUFFIX_TO_FAMILY[suffix] != builder_family:
                foreign_reviews += 1
                declared.update(tokens)
    if is_pilot and len(families) < 2:
        raise Denied("DZA pilot requires review records from at least two reviewer families")
    if not is_pilot and foreign_reviews < 1:
        raise Denied("DZA large approval requires at least one passing review from a foreign family")
    for item in followups:
        raw = verify_research_record(item["reference"], item["sha256"], root=root, read_blob=read_blob)
        suffix = verify_review_bytes(item["reference"], raw, expected_sha256=item["sha256"])
        if is_pilot:
            declared.update(review_declared_commits(raw))
        else:
            tokens = _review_declared_commits_with_sidecar(
                item["reference"], raw, sha_len, root=root, read_blob=read_blob,
            )
            if REVIEW_SUFFIX_TO_FAMILY[suffix] != builder_family:
                declared.update(tokens)

    declared = {token for token in declared if 7 <= len(token) <= sha_len}
    if not declared:
        raise Denied("Pinned reviews do not declare any reviewed commit")
    if any(parent_sha.startswith(token) for token in declared):
        return

    if review_proof_bytes is not None:
        if not isinstance(review_proof_bytes, bytes) or len(review_proof_bytes) > 4 * 1024 * 1024:
            raise Denied("Missing or invalid review coverage proof for commits after the last reviewed commit")
        raw_proof = review_proof_bytes
    else:
        base_root = ROOT if root is None else Path(root)
        proof_path = base_root / REVIEW_COVERAGE_PROOF
        if (proof_path.is_symlink() or not proof_path.is_file()
                or proof_path.stat().st_mode & 0o111 or proof_path.stat().st_size > 4 * 1024 * 1024):
            raise Denied("Missing or invalid review coverage proof for commits after the last reviewed commit")
        raw_proof = proof_path.read_bytes()
    document = json.loads(raw_proof, object_pairs_hook=unique_fields)
    if (not isinstance(document, dict) or set(document) != {"commits", "trees"}
            or not isinstance(document["commits"], dict) or not isinstance(document["trees"], dict)):
        raise Denied("Malformed review coverage proof structure")

    hash_fn = hashlib.sha1 if sha_len == 40 else hashlib.sha256
    verified_commits = {}
    for sha, encoded in document["commits"].items():
        if not isinstance(sha, str) or len(sha) != sha_len or not CODE_SHA.fullmatch(sha) or not isinstance(encoded, str):
            raise Denied("Invalid commit entry in review coverage proof")
        raw = base64.b64decode(encoded.encode("ascii"), validate=True)
        computed = hash_fn(b"commit " + str(len(raw)).encode() + b"\0" + raw).hexdigest()
        if computed != sha:
            raise Denied("Commit hash mismatch in review coverage proof")
        verified_commits[sha] = raw
    if parent_sha in verified_commits and verified_commits[parent_sha] != parent_raw:
        raise Denied("Parent commit mismatch in review coverage proof")
    verified_commits[parent_sha] = parent_raw

    verified_trees = {}
    for sha, encoded in document["trees"].items():
        if not isinstance(sha, str) or len(sha) != sha_len or not CODE_SHA.fullmatch(sha) or not isinstance(encoded, str):
            raise Denied("Invalid tree entry in review coverage proof")
        raw = base64.b64decode(encoded.encode("ascii"), validate=True)
        computed = hash_fn(b"tree " + str(len(raw)).encode() + b"\0" + raw).hexdigest()
        if computed != sha:
            raise Denied("Tree hash mismatch in review coverage proof")
        verified_trees[sha] = raw

    parent_tree_sha, _ = _parse_git_commit(parent_raw, sha_len)
    if parent_tree_sha not in verified_trees:
        raise Denied("Missing tree object in review coverage proof")
    expected_code = _reviewed_code_state(verified_trees[parent_tree_sha], sha_len, load_tree=verified_trees.get)

    visited = set()
    queue = [parent_sha]
    covered_roots = set()
    while queue:
        sha = queue.pop(0)
        if sha in visited:
            continue
        if len(visited) >= 256:
            raise Denied("Review coverage proof exceeds commit traversal limit")
        visited.add(sha)
        if sha not in verified_commits:
            raise Denied("Missing commit object in review coverage proof")
        tree_sha, parents = _parse_git_commit(verified_commits[sha], sha_len)
        if tree_sha not in verified_trees:
            raise Denied("Missing tree object in review coverage proof")
        if _reviewed_code_state(verified_trees[tree_sha], sha_len, load_tree=verified_trees.get) != expected_code:
            raise Denied("Uncovered code commit between last reviewed commit and reviewed_parent")
        if any(sha.startswith(token) for token in declared):
            covered_roots.add(sha)
            continue
        if not parents:
            raise Denied("No reviewed ancestor commit covers reviewed_parent")
        queue.extend(parents)
    if not covered_roots:
        raise Denied("No reviewed ancestor commit covers reviewed_parent")


@policy_gate
def _active_egress_pins(raw):
    """Extract all single-line top-level (reference, sha256) pin assignments from cat1/egress.py bytes."""
    try:
        module = ast.parse(raw)
    except (SyntaxError, ValueError) as exc:
        raise Denied("Invalid Python in approval pin file") from exc
    active = {}
    for name in PIN_PURPOSES:
        targets = [node for node in ast.walk(module) if isinstance(node, ast.Name)
                   and node.id == name and not isinstance(node.ctx, ast.Load)]
        stmts = [stmt for stmt in module.body if isinstance(stmt, ast.Assign)
                 and stmt.targets == targets and stmt.lineno == stmt.end_lineno]
        if len(targets) != 1 or len(stmts) != 1:
            continue
        val = stmts[0].value
        if isinstance(val, ast.Constant) and val.value is None:
            continue
        if (isinstance(val, ast.Tuple) and len(val.elts) == 2
                and all(isinstance(elt, ast.Constant) and isinstance(elt.value, str) for elt in val.elts)):
            ref, sha = val.elts[0].value, val.elts[1].value
            if RESEARCH_PATH.fullmatch(ref) and HEX_SHA256.fullmatch(sha):
                active[name] = (ref, sha)
    return active


@policy_gate
def _validate_pin_approval_record(pin_name, reference, digest, parent_sha, *, root=None, read_blob=None):
    """Validate one committed pin record for parent_sha; return None if it binds an older parent."""
    raw = verify_research_record(reference, digest, root=root, read_blob=read_blob)
    record = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(record, dict) or record.get("reviewed_parent") != parent_sha:
        return None
    purpose = PIN_PURPOSES[pin_name]
    if record.get("purpose") != purpose:
        raise Denied(f"Approval record purpose does not match {pin_name}")
    if pin_name == "HORIZONS_APPROVAL":
        from . import horizons_egress
        prior = record.get("prior_horizons_approval")
        ua = record.get("user_agent")
        classes = record.get("allowed_classes")
        if (record.get("decision") != "OWNER_GO"
                or not horizons_egress._valid_iso_date(record.get("date"))
                or not isinstance(classes, list) or not classes
                or any(c not in ("control_200", "prefilter_recheck") for c in classes)
                or (prior is not None and (not isinstance(prior, list) or len(prior) != 2
                                           or not isinstance(prior[0], str) or not RESEARCH_PATH.fullmatch(prior[0])
                                           or not isinstance(prior[1], str) or not HEX_SHA256.fullmatch(prior[1])))
                or (ua is not None and (not isinstance(ua, str) or not ua.strip()))):
            raise Denied("Invalid Horizons approval record for release pin")
        return dict(record, approval_reference=reference, approval_sha256=digest)
    return scoped_approval(purpose, _pin=(reference, digest), _root=root, _read_blob=read_blob)


@policy_gate
def _companion_pin_specs(egress_raw, pin_name, primary_ref, parent_sha, *, root=None, read_blob=None):
    """Return validated companion (pin_name, approval) pairs declared co-pinnable with pin_name."""
    allowed = sorted({other for group in CO_PINNABLE_SETS if pin_name in group for other in group if other != pin_name})
    if not allowed:
        return ()
    active = _active_egress_pins(egress_raw)
    specs = []
    seen_refs = {primary_ref}
    for other in allowed:
        if other not in active:
            continue
        ref, sha = active[other]
        rec = _validate_pin_approval_record(other, ref, sha, parent_sha, root=root, read_blob=read_blob)
        if rec is None:
            continue
        if ref in seen_refs:
            raise Denied("Duplicate approval record path across co-pinned approvals")
        seen_refs.add(ref)
        specs.append((other, rec))
    return tuple(specs)


@policy_gate
def _build_tree_oid(entries, hash_fn):
    """Compute the exact Git root tree digest for a {rel_posix: (mode_bytes, blob_oid_bytes)} mapping."""
    tree_root = {}
    for rel, val in entries.items():
        parts = rel.split("/")
        node = tree_root
        for part in parts[:-1]:
            node = node.setdefault(part, {})
        node[parts[-1]] = val

    def walk(node):
        items = []
        for name, val in node.items():
            encoded = name.encode("utf-8")
            if isinstance(val, dict):
                child = walk(val)
                if child is not None:
                    items.append((encoded + b"/", b"40000 " + encoded, child))
            else:
                mode, blob_oid = val
                items.append((encoded, mode + encoded, blob_oid))
        if not items and node is not tree_root:
            return None
        body = b"".join(entry + b"\0" + oid for _, entry, oid in sorted(items))
        return hash_fn(b"tree " + str(len(body)).encode() + b"\0" + body).digest()

    return walk(tree_root)


@policy_gate
def _parse_ls_tree_entries(ls_tree_raw, oid_len):
    """Parse git ls-tree -r -z --full-tree output with the same safety exclusions as the VM tree walk."""
    if ls_tree_raw and not ls_tree_raw.endswith(b"\0"):
        raise Denied("Incomplete Git tree listing")
    reserved = {".work-git-commit", ".work-git-parent", RELEASE_PROOF_NAME, REVIEW_COVERAGE_PROOF, LINK_APPROVAL_PROOF}
    entries = {}
    for row in ls_tree_raw.split(b"\0")[:-1]:
        header, name_raw = row.split(b"\t", 1)
        mode_s, kind, oid_hex = header.decode("ascii").split(" ")
        rel = name_raw.decode("utf-8")
        parts = rel.split("/")
        if (kind != "blob" or mode_s not in ("100644", "100755")
                or len(oid_hex) != oid_len or not CODE_SHA.fullmatch(oid_hex)
                or rel in entries or rel in reserved
                or any(p in {"", ".", "..", ".git", "auth.json", "access_tokens.db", "credentials.json"}
                       or p.startswith((".gcloud", ".env", ".credentials", ".gcs-worker-key")) for p in parts)):
            raise Denied("Unverified file in the launched tree")
        entries[rel] = ((mode_s + " ").encode("ascii"), bytes.fromhex(oid_hex))
    return entries


@policy_gate
def _read_regular_file(base_root, rel):
    target = base_root
    for part in PurePosixPath(rel).parts:
        target = target / part
        if target.is_symlink():
            raise Denied("Approval reference cannot use a symlink")
    if not target.is_file():
        raise Denied("Missing approval record")
    return target.read_bytes()


@policy_gate
def _read_git_blob(head_entries, blob_reader, hash_fn, rel):
    if rel not in head_entries:
        raise Denied("Missing approval record")
    raw = blob_reader(head_entries[rel][1].hex())
    if hash_fn(b"blob " + str(len(raw)).encode() + b"\0" + raw).digest() != head_entries[rel][1]:
        raise Denied("Git blob digest mismatch")
    return raw


@policy_gate
def verify_reviewed_code(approval, pin_name, *, root=None, git_state=None, expected_sha=None, review_proof_bytes=None):
    """Prove the launched tree and its parent without trusting a claimed SHA."""
    base_root = ROOT if root is None else Path(root)
    reference = approval["approval_reference"]
    digest = approval["approval_sha256"]
    parent_sha = approval["reviewed_parent"]
    hash_fn = hashlib.sha1 if len(parent_sha) == 40 else hashlib.sha256

    def oid(kind, body):
        return hash_fn(kind + b" " + str(len(body)).encode() + b"\0" + body).digest()

    if git_state is not None:
        head, parent = git_state["head_raw"], git_state["parent_raw"]
        head_entries = _parse_ls_tree_entries(git_state["ls_tree_raw"], len(parent_sha))
        read_blob = lambda rel: _read_git_blob(head_entries, git_state["read_blob_oid"], hash_fn, rel)
    else:
        head, parent = _git_proofs(root=base_root)
        head_entries = {}
        blob_bytes = {}

        def scan(folder):
            for path in folder.iterdir():
                rel = path.relative_to(base_root).as_posix()
                if rel in {".work-git-commit", ".work-git-parent"}:
                    continue
                if path.is_symlink() or path.name in {"auth.json", "access_tokens.db", "credentials.json", ".git"} or (
                        path.name.startswith((".gcloud", ".env", ".credentials", ".gcs-worker-key"))):
                    raise Denied("Unverified file in the launched tree")
                if (rel == LINK_APPROVAL_PROOF and path.is_file() and not path.stat().st_mode & 0o111
                        and (base_root / LINK_APPROVAL_RECORD).is_file()):
                    # The link gate verifies this non-code launcher sidecar against the commit independently.
                    continue
                if (rel == RELEASE_PROOF_NAME and path.is_file() and not path.stat().st_mode & 0o111
                        and (base_root / RELEASE_LEDGER_PATH).is_file() and not (base_root / RELEASE_LEDGER_PATH).is_symlink()):
                    # tools.run_class verifies this non-code launcher sidecar against the commit independently.
                    continue
                if (pin_name in REVIEW_COVERED_PINS and rel == REVIEW_COVERAGE_PROOF
                        and path.is_file() and not path.stat().st_mode & 0o111):
                    # Verified independently by _verify_review_coverage against parent_sha.
                    continue
                if path.is_dir():
                    scan(path)
                elif path.is_file():
                    raw = path.read_bytes()
                    mode = b"100755 " if path.stat().st_mode & 0o100 else b"100644 "
                    head_entries[rel] = (mode, oid(b"blob", raw))
                    if rel == "cat1/egress.py":
                        blob_bytes[rel] = raw
                else:
                    raise Denied("Unverified file type in the launched tree")

        scan(base_root)
        read_blob = lambda rel: blob_bytes[rel] if rel in blob_bytes else _read_regular_file(base_root, rel)

    actual = oid(b"commit", head).hex()
    headers = head.partition(b"\n\n")[0].splitlines()
    expected = os.environ.get("WORK_CODE_SHA") if expected_sha is None else expected_sha
    if (actual != expected
            or oid(b"commit", parent).hex() != parent_sha
            or [line for line in headers if line.startswith(b"parent ")] != [b"parent " + parent_sha.encode()]
            or head.split(b"\n", 1)[0] != b"tree " + _build_tree_oid(head_entries, hash_fn).hex().encode()
            or "cat1/egress.py" not in head_entries):
        raise Denied("Launch differs from the reviewed parent outside the approval pin and record")

    egress_mode, _ = head_entries["cat1/egress.py"]
    egress_raw = read_blob("cat1/egress.py")
    companions = _companion_pin_specs(
        egress_raw, pin_name, reference, parent_sha, root=base_root, read_blob=read_blob,
    )
    pin_specs = ((pin_name, approval), *companions)
    restored_egress = egress_raw
    omitted_refs = set()
    for p_name, p_appr in pin_specs:
        p_ref, p_sha = p_appr["approval_reference"], p_appr["approval_sha256"]
        if p_ref in omitted_refs:
            raise Denied("Duplicate approval record path across co-pinned approvals")
        omitted_refs.add(p_ref)
        restored_egress = _restore_reviewed_pin(
            restored_egress, p_name, p_ref, p_sha,
            prior_approval=p_appr.get("prior_horizons_approval"),
            user_agent=p_appr.get("user_agent"),
        )

    parent_entries = {rel: val for rel, val in head_entries.items() if rel not in omitted_refs}
    parent_entries["cat1/egress.py"] = (egress_mode, oid(b"blob", restored_egress))
    prior_pin = approval.get("prior_horizons_approval") if pin_name == "HORIZONS_APPROVAL" else None
    if prior_pin is not None:
        # E10REPIN: the prior record must be tracked unchanged at the new reviewed parent (never added by the pin commit).
        prior_ref, prior_sha = prior_pin
        if (prior_ref in omitted_refs or prior_ref not in parent_entries
                or hashlib.sha256(read_blob(prior_ref)).hexdigest() != prior_sha):
            raise Denied("HORIZONS_REPIN_PRIOR_NOT_TRACKED_AT_REVIEWED_PARENT")
        from . import horizons_egress
        if horizons_egress.is_horizons_repin_record(approval):
            # A record claiming the E10REPIN path must carry the unchanged Pin 1 scope already at launch;
            # the send gate (_active_horizons_approval) applies the same check to every record with a prior.
            _, launched_history, _, launched_center = horizons_egress.horizons_pin_state(egress_raw)
            horizons_egress.verify_horizons_repin_chain(
                approval, reference, digest, launched_history, read_blob=read_blob, observer_center=launched_center,
            )

    def parent_tree_matches():
        expected_line = parent.split(b"\n", 1)[0]
        if expected_line == b"tree " + _build_tree_oid(parent_entries, hash_fn).hex().encode():
            return True
        if pin_name != "DZA_PILOT_APPROVAL":
            return False
        prefix = DZA_PILOT_REVIEWS_DIR + "/"
        candidates = sorted(
            rel for rel, (mode, _) in parent_entries.items()
            if rel.startswith(prefix) and "/" not in rel[len(prefix):]
            and mode == b"100644 " and PILOT_REVIEW_FILENAME.fullmatch(rel[len(prefix):]) is not None
        )
        if not candidates:
            return False
        # A DZA pilot pin commit may add new non-executable review files under research/reviews/dza_pilot/.
        # Matching the exact reviewed_parent tree proves every pre-existing file is unchanged.
        cand_set = frozenset(candidates)
        if expected_line == b"tree " + _build_tree_oid(
                {k: v for k, v in parent_entries.items() if k not in cand_set}, hash_fn).hex().encode():
            return True
        tried = 1
        limit = 1 << 16
        for size in range(1, len(candidates)):
            for subset in combinations(candidates, size):
                sub_set = frozenset(subset)
                if expected_line == b"tree " + _build_tree_oid(
                        {k: v for k, v in parent_entries.items() if k not in sub_set}, hash_fn).hex().encode():
                    return True
                tried += 1
                if tried >= limit:
                    return False
        return False

    if not parent_tree_matches():
        raise Denied("Launch differs from the reviewed parent outside the approval pin and record")
    for p_name, p_appr in pin_specs:
        if p_name in REVIEW_COVERED_PINS:
            _verify_review_coverage(
                p_appr, parent, parent_sha, p_name,
                root=base_root, read_blob=read_blob, review_proof_bytes=review_proof_bytes,
            )
    return actual


@policy_gate
def verify_release_pin_commit(repo, head_sha, *, git_state=None):
    """Shared RELEASE gate predicate: accept a single-parent pin commit only when verify_reviewed_code accepts it."""
    base_root = Path(repo)
    sha_len = len(head_sha)
    hash_fn = hashlib.sha1 if sha_len == 40 else hashlib.sha256
    if git_state is not None:
        head_raw = git_state["head_raw"]
        head_entries = _parse_ls_tree_entries(git_state["ls_tree_raw"], sha_len)
        read_blob = lambda rel: _read_git_blob(head_entries, git_state["read_blob_oid"], hash_fn, rel)
    else:
        head_raw, _ = _git_proofs(root=base_root)
        head_entries = None
        read_blob = lambda rel: _read_regular_file(base_root, rel)
    _, parents = _parse_git_commit(head_raw, sha_len)
    if len(parents) != 1:
        raise Denied("Release pin commit must have a single parent")
    parent_sha = parents[0]

    egress_raw = read_blob("cat1/egress.py")
    active = _active_egress_pins(egress_raw)
    matched = {}
    for name, (ref, sha) in active.items():
        rec = _validate_pin_approval_record(name, ref, sha, parent_sha, root=base_root, read_blob=read_blob)
        if rec is not None:
            matched[name] = rec
    if not matched:
        raise Denied("Commit is not a verified approval pin commit")
    if len(matched) > 1 and not any(frozenset(matched) <= group for group in CO_PINNABLE_SETS):
        raise Denied("Multiple approval pins in one commit require a declared co-pinnable pin set")
    if len({rec["approval_reference"] for rec in matched.values()}) != len(matched):
        raise Denied("Duplicate approval record path across co-pinned approvals")
    primary_pin, primary_approval = next(iter(sorted(matched.items())))
    review_proof_bytes = None
    if git_state is not None and any(name in REVIEW_COVERED_PINS for name in matched):
        files_map = {
            rel: (int(mode.decode("ascii").strip()[-3:], 8), oid_bytes.hex())
            for rel, (mode, oid_bytes) in head_entries.items()
        }
        review_proof_bytes = git_state["review_proof"](files_map)
    return verify_reviewed_code(
        primary_approval, primary_pin,
        root=base_root, git_state=git_state, expected_sha=head_sha, review_proof_bytes=review_proof_bytes,
    )


@policy_gate
def verify_simbad_approval():
    from . import novelty_store
    record = scoped_approval("simbad_shortlist")
    if record["date"] != novelty_store.utc(novelty_store.utc_now()).date().isoformat():
        raise Denied("SIMBAD date differs from the owner-approved UTC query day")
    return dict(record, code_sha=verify_reviewed_code(record, "SIMBAD_APPROVAL"))


@policy_gate
def unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Denied("Duplicate JSON field")
        result[key] = value
    return result


@policy_gate
def require_owner_go(purpose):
    if purpose == "dza_runlist_full":
        record = DZA_FULL_OWNER_GO
    elif purpose in OWNER_GO:
        record = OWNER_GO[purpose]
    else:
        raise Denied(f"{purpose} is disabled or is not an owner-go route")
    if record is None:
        raise Denied(f"{purpose} is disabled without a separate recorded owner go. Use verified bucket inputs.")
    document = json.loads(verify_research_record(*record), object_pairs_hook=unique_fields)
    if (not isinstance(document, dict) or set(document) != {"purpose", "date", "decision"}
            or document["purpose"] != purpose or document["decision"] != "OWNER_GO"
            or not isinstance(document["date"], str)
            or date.fromisoformat(document["date"]).isoformat() != document["date"]):
        raise ValueError


@policy_gate
def _allowed_headers(purpose, method, endpoint, headers):
    extra = HEADERS.get(purpose, set())
    if set(name.lower() for name in headers) - (extra | {"accept-encoding"}):
        raise Denied("Request header is not allowed for this purpose")
    if headers.get("Accept-Encoding", "identity") != "identity":
        raise Denied("Only identity encoding may be requested")
    if "Accept" in headers and headers["Accept"] not in {"application/json", "text/plain"}:
        raise Denied("Unexpected Accept header")
    if "Metadata-Flavor" in headers and headers["Metadata-Flavor"] != "Google":
        raise Denied("Unexpected metadata header")
    if "Authorization" in headers:
        auth = headers["Authorization"]
        if purpose == "google_project":
            allowed = endpoint in {SECRET, HORIZONS_D10_SECRET} and re.fullmatch(r"Bearer [A-Za-z0-9._~+/-]+=*", auth)
        else:
            allowed = endpoint.startswith(ATLAS) and re.fullmatch(r"Token [A-Za-z0-9_.\-]+", auth)
        if not allowed:
            raise Denied("Unexpected authorization header")
    if "Range" in headers and (method != "GET" or not BYTE_RANGE.fullmatch(headers["Range"])):
        raise Denied("Unexpected byte range")
    if "If-Match" in headers and ("Range" not in headers or not re.fullmatch(r'"[0-9a-f]{32}(?:-[0-9]+)?"', headers["If-Match"])):
        raise Denied("Unexpected public object validator")


@policy_gate
def _bulk_index_urls():
    from .fetch_esa_full import INDEX_NAMES, PRODUCTS
    return frozenset(product.base + name for product in PRODUCTS.values() for name in INDEX_NAMES)


@policy_gate
def _index_product(url):
    from .fetch_esa_full import INDEX_NAMES, PRODUCTS
    return next(((product, name) for product in PRODUCTS.values() for name in INDEX_NAMES
                 if url == product.base + name), None)


def _read_whole(response, maximum, *, status=200, raw=None):
    """Read exactly one bounded identity object, leaving identical bytes for its consumer."""
    preserve_partial = raw is not None
    raw = bytearray() if raw is None else raw
    try:
        length = response.headers.get("Content-Length")
        if (response.status_code != status or "Content-Range" in response.headers
                or response.headers.get("Content-Encoding", "identity").lower() != "identity"):
            raise Denied("Expected a complete identity HTTP response")
        if length is not None and (not length.isdecimal() or int(length) > maximum):
            raise Denied("Invalid Content-Length for complete response")
        # urllib3 HTTPResponse.read buffers short reads for decoding. Horizons already
        # requires identity above, so expose fixed-length bytes before a later EOF.
        # technical: reuse the existing 65536-byte read size, independent of the body limit.
        chunk_size = 65536
        if preserve_partial and length is not None and hasattr(response.raw, "stream"):
            blocks = response.raw.stream(chunk_size, decode_content=False)
        else:
            blocks = response.iter_content(chunk_size=chunk_size)
        for block in blocks:
            if len(raw) + len(block) > maximum:
                raise Denied("Official inventory exceeds its byte limit")
            raw.extend(block)
        if length is not None and len(raw) != int(length):
            raise Denied("Content-Length mismatch for complete response")
    finally:
        response.close()
    body = bytes(raw)
    # Keep both requests readers and raw readers on the exact bytes we observed.
    response.raw = io.BytesIO(body)
    response._content, response._content_consumed = body, True
    return body


@policy_gate
def check_kirk_fallback():
    """Return the verified committed outage pin and its contents."""
    from cloud import calibration_inputs_job as literature

    if VILLANOVA_OUTAGE_PIN is None:
        raise Denied("Kirk fallback requires a committed Villanova outage pin")
    approval = literature.reviewed_kirk_fallback()
    reference, digest = VILLANOVA_OUTAGE_PIN
    raw = verify_research_record(reference, digest)
    outage = json.loads(raw, object_pairs_hook=unique_fields)
    literature.validate_villanova_outage(outage, decision_date=approval["owner_approval"])
    return dict(path=reference, sha256=digest), outage


@policy_gate
def check_villanova_export():
    """Return the reviewed snapshot pin and dated approval for the fixed GET."""
    from cloud import calibration_inputs_job as literature

    if literature.adapters.VILLANOVA_SNAPSHOT_SHA256 is None:
        raise Denied("Kepler Villanova snapshot not pinned; owner decision TESS first")
    return literature.adapters.villanova_snapshot_pin(), literature.kepler_export_approval()


@policy_gate
def _literature(session, method, url, endpoint, params, body):
    from cloud import calibration_inputs_job as literature
    from .snapshot_catalogues import SURVEYS

    if method != "GET" or body is not None:
        return False
    if url == literature.KEPLER_EXPORT_URL and not params:
        # The retired search and export POSTs cannot bypass the reviewed snapshot.
        check_villanova_export()
        return True
    if not params and url in {
        literature.vizier_url(mirror, role)
        for mirror in literature.VIZIER_MIRRORS for role in literature.KIRK2016_ROWS
    }:
        check_kirk_fallback()
        return True
    if url == LIST_DR3:
        if not isinstance(params, dict) or set(params) not in ({"prefix"}, {"prefix", "marker"}):
            return False
        prefix, marker = params["prefix"], params.get("marker", "")
        return (isinstance(prefix, str) and prefix in {f"Gaia/gdr3/Variability/{table}/" for table in
                ("vari_eclipsing_binary", "vari_classifier_result")}
                and isinstance(marker, str) and (not marker or (prefix, marker) in session._dr3_pending))
    assets = {asset.url for survey in SURVEYS.values() for asset in survey.files}
    return not params and (url in assets or url == endpoint and url in session._dr3_assets)


@policy_gate
def _ztf_pilot_assets(member, raw):
    from .archival.adapters import ztf_hats as hats

    if member not in (hats.PRIMARY, hats.MARGIN):
        raise Denied("Unexpected ZTF pilot inventory member")
    allowed = set()
    for line in raw.decode("utf-8").splitlines():
        digest, path = line.split()
        if path in ("dataset/_metadata", "dataset/_common_metadata"):
            continue
        found = hats.PART_PATH.fullmatch(path)
        if not found or not re.fullmatch(r"[0-9a-f]{32}", digest):
            raise Denied("Unexpected entry in ZTF checksum inventory")
        order, directory, pixel = map(int, found.groups())
        if (order, pixel) in hats.PILOT_PIXELS.values() and directory == pixel // 10000 * 10000:
            allowed.add(hats.URL + f"{member}/{path}")
    return allowed


@policy_gate
def _tess_pilot_assets(sector, catalogues, mission):
    from .archival.adapters import tess_index as ix
    from cloud.tess_stage import _pilot_product
    fields = [(x, y) for _, number, x, y in ix.PILOT_FIELDS if sector == number]
    if len(fields) != 1 or set(catalogues) != {"qlp", "tess-spoc"}:
        raise Denied("TESS curves require the catalogues for a fixed pilot field")
    (x, y), = fields
    selected, footprint = {}, set()
    for product, raw in catalogues.items():
        ids = {oid for oid, _, _ in ix.catalog(io.StringIO(raw.decode("utf-8-sig")), product,
                    lambda ra, dec: ix.in_field(ra, dec, x, y))}
        footprint.update(ids)
        selected[product] = [_pilot_product(product, sector, oid) for oid in ids]
    selected["spoc-2min"] = [asset for asset in ix.bulk_products(io.StringIO(mission.decode("utf-8-sig")),
                                "spoc-2min", sector) if asset.object_id in footprint]
    return {asset.url for assets in selected.values()
            for asset in sorted(assets, key=lambda a: hashlib.sha256(a.key.encode()).digest())[:16]}


@policy_gate
def _pilot(method, url, endpoint, params, body, *, urls, tokens):
    from .archival.adapters import bulk, ogle, ps1, tess_index, wise, ztf_hats
    if method not in ("GET", "HEAD") or body is not None or url != endpoint:
        return False
    mast = "https://archive.stsci.edu/"
    fixed = {mast + f"hlsps/{kind}/target_lists/s{sector:04d}.csv"
             for _, sector, _, _ in tess_index.PILOT_FIELDS for kind in ("qlp", "tess-spoc")}
    fixed |= {mast + f"missions/tess/download_scripts/sector/tesscurl_sector_{sector}_lc.sh"
              for _, sector, _, _ in tess_index.PILOT_FIELDS}
    fixed |= {bulk.public_url(bulk.OGLE_HOST, f"{ogle.ROOT}/{directory}/{name}")
              for directory, archive in ogle.FIXED_PILOT.values() for name in ("ident.dat", archive)}
    fixed |= {ztf_hats.URL + "collection.properties", bulk.public_url(bulk.PS1_HOST, ps1.ROOT + "/partition_info.csv")}
    fixed |= {ztf_hats.URL + f"{member}/{name}" for member in (ztf_hats.PRIMARY, ztf_hats.MARGIN)
              for name in ("hats.properties", "partition_info.csv", "md5sums.txt")}
    if not params:
        return url in fixed or url in urls
    if method != "GET" or url != bulk.public_url(bulk.WISE_HOST, "") or not isinstance(params, dict):
        return False
    prefixes = {wise.pilot_prefix(pixel) for pixel in wise.Neowise.pilot_cells.values()}
    prefix, token = params.get("prefix"), params.get("continuation-token")
    return (set(params) in ({"list-type", "prefix"}, {"list-type", "prefix", "continuation-token"})
            and params.get("list-type") == "2" and isinstance(prefix, str) and prefix in prefixes
            and ("continuation-token" not in params or isinstance(token, str) and (prefix, token) in tokens))


@policy_gate
def _ztf_hats_stage(method, url, endpoint, params, body):
    """Public anonymous ZTF DR24 primary HATS object keys only (owner C91, 2026-12-09)."""
    from .archival.adapters import ztf_hats
    if method not in ("GET", "HEAD") or body is not None or params or url != endpoint or not url.startswith(HATS):
        return False
    rel = url.removeprefix(HATS)
    if rel == "collection.properties":
        return True
    member, sep, asset = rel.partition("/")
    if not sep or member != ztf_hats.PRIMARY:
        return False
    if asset in ("hats.properties", "partition_info.csv", "md5sums.txt"):
        return True
    part = ztf_hats.PART_PATH.fullmatch(asset)
    if not part:
        return False
    order, directory, pixel = map(int, part.groups())
    return 0 <= order <= 7 and 0 <= pixel < 12 * 4**order and directory == (pixel // 10000) * 10000


@policy_gate
def _matches(url, allowed):
    return any(url.startswith(item) if item.endswith("/") else url == item for item in allowed)


@policy_gate
def horizons_observer_params(params):
    """Only an MPC designation and discrete UTC Julian dates can vary on the wire."""
    return (type(params) is dict
            and all(type(key) is str and type(value) is str for key, value in params.items())
            and params.keys() == HORIZONS_OBSERVER.keys() | {"COMMAND", "TLIST", "QUANTITIES"}
            and all(params[key] == value for key, value in HORIZONS_OBSERVER.items())
            and params["QUANTITIES"] in ("'1'", "'1,9,37,38'")
            and HORIZONS_DESIGNATION.fullmatch(params["COMMAND"]) is not None
            and HORIZONS_EPOCHS.fullmatch(params["TLIST"]) is not None)


@policy_gate
def _check(purpose, method, url, options, session, *, horizons_class=None, horizons_d10_record_path=None):
    if purpose not in PURPOSES or purpose == "model_cli":
        raise Denied("Unknown HTTP egress purpose")
    if purpose in OWNER_GO:
        require_owner_go(purpose)
    parts = urlsplit(url)
    # Reject ambiguous URL spellings before host/path comparison.
    path = unquote(parts.path)
    if (parts.scheme not in ("https", "http") or not parts.netloc or parts.username is not None
            or parts.fragment or any(ord(char) <= 32 or ord(char) == 127 for char in url)
            or "\\" in path or any(piece in (".", "..") for piece in path.split("/"))):
        raise Denied("Invalid egress URL")
    endpoint = parts._replace(query="", fragment="").geturl()
    headers = CaseInsensitiveDict(options.get("headers") or {})
    if any(not isinstance(value, str) for value in headers.values()):
        raise Denied("Request headers require text values")
    body = options.get("data")
    query = parts.query or options.get("params")
    if (options.get("allow_redirects") or options.get("proxies") or options.get("auth")
            or options.get("verify", True) is not True or options.get("cert")
            or options.get("hooks") or options.get("json") is not None):
        raise Denied("Redirects, alternate credentials, hooks and proxies are not permitted")
    _allowed_headers(purpose, method, endpoint, headers)
    cookies = options.get("cookies")
    if cookies:
        raise Denied("Cookies are not allowed for this purpose")
    if purpose == "bulk_complete_file":
        ok = (method == "GET" and not query and body is None and not options.get("files")
              and (endpoint in {MPCORB, DE440S} or endpoint in _bulk_index_urls()
                   or endpoint in session._bulk_assets))
    elif purpose == "calcat1_complete":
        ok = (method == "GET" and url in CALCAT1_URLS and not query and body is None
              and not options.get("files") and options.get("stream") is True)
    elif purpose == "calibration_literature":
        ok = not options.get("files") and _literature(session, method, url, endpoint, options.get("params"),
                                                      body)
    elif purpose == "calibration_archival_pilot":
        ok = (not options.get("files") and _pilot(method, url, endpoint, options.get("params"), body,
                                                  urls=session._pilot_urls, tokens=session._pilot_tokens))
    elif purpose == "ztf_hats_stage":
        ok = (not options.get("files") and _ztf_hats_stage(method, url, endpoint, options.get("params"), body))
    elif purpose == "dza_range":
        ok = (method == "GET" and not query and body is None and not options.get("files")
              and "Range" in headers and headers.get("Accept-Encoding") == "identity")
    elif purpose == "gaia_gap_complete":
        from . import fetch_esa
        ok = (method == "POST" and not query and not options.get("files")
              and endpoint in (TAP, "https://gaia.ari.uni-heidelberg.de/tap/sync", "https://gaia.obspm.fr/tap-server/tap/sync")
              and isinstance(body, dict) and body.get("QUERY") in (GAIA_GAP_QUERY, GAIA_GAP_PHOTO)
              and set(body) == {"REQUEST", "LANG", "FORMAT", "QUERY", "MAXREC"}
              and body["REQUEST"] == "doQuery" and body["LANG"] == "ADQL"
              and body["FORMAT"] == fetch_esa.GAP_FORMATS[endpoint]
              and str(body["MAXREC"]) == str(fetch_esa.MAXREC))
    elif purpose in ("atlas_shortlist", "atlas_visibility_probe"):
        ok = (method in ("GET", "POST", "DELETE") and not query and not options.get("files")
              and (headers.get("Authorization") is None or headers["Authorization"] == session._atlas_authorization))
        if method == "POST":
            ok = (ok and endpoint == ATLAS + "queue/" and isinstance(body, dict)
                  and set(body) == {"ra", "dec", "mjd_min", "mjd_max"}
                  and all(type(value) in (int, float) for value in body.values())
                  and 0 <= body["ra"] < 360 and -90 <= body["dec"] <= 90)
        else:
            ok = ok and body is None and (
                endpoint in session._atlas_tasks and ATLAS_TASK_URL.fullmatch(endpoint)
                or method == "GET" and endpoint in session._atlas_results and ATLAS_RESULT_URL.fullmatch(endpoint)
            )
    elif purpose == "simbad_shortlist":
        from . import novelty, novelty_store
        ok = (endpoint == SIMBAD and method == "POST" and not query
              and isinstance(body, dict) and body.get("QUERY") == novelty_store.SIMBAD_ADQL
              and set(body) == {"REQUEST", "LANG", "FORMAT", "QUERY", "MAXREC", "UPLOAD"}
              and body["REQUEST"] == "doQuery" and body["LANG"] == "ADQL" and body["FORMAT"] == "votable/td"
              and body["UPLOAD"] == "candidates,param:candidates" and str(body["MAXREC"]) == str(novelty.MAXREC)
              and isinstance(options.get("files"), dict) and set(options["files"]) == {"candidates"})
    elif purpose == "google_project":
        metadata = {METADATA + name for name in ("project/project-id", "instance/service-accounts/default/token",
                                                  "instance/zone", "instance/machine-type")}
        ok = (method == "GET" and body is None and not options.get("files")
              and (not query and endpoint in metadata and headers.get("Metadata-Flavor") == "Google"
                   or not query and endpoint in {SECRET, HORIZONS_D10_SECRET} and session._google_authorization is not None
                   and headers.get("Authorization") == session._google_authorization
                   or endpoint == GOOGLE_OGLE and not parts.query and options.get("params") == {"alt": "media"}))
    elif purpose == "horizons_epochs":
        from . import horizons_egress
        ok = horizons_egress._check_horizons_request(
            method, url, options, headers, session,
            horizons_class=horizons_class, d10_record_path=horizons_d10_record_path,
        )
    else:
        routes = {
            "esa_selective_bulk": (ESA_CDN,),
            "gaia_tap_candidate": ("https://gea.esac.esa.int/", "https://gaia.ari.uni-heidelberg.de/", "https://gaia.aip.de/"),
            "archival_selective": ARCHIVAL_PILOT,
            # No historical external transport is supported by this release.
            "legacy_external": (),
        }
        ok = _matches(endpoint, routes[purpose])
    if not ok or (parts.scheme != "https" and purpose != "google_project"):
        raise Denied(f"Request not permitted for {purpose}")


@policy_gate
def _parse_dza_roster(raw, *, pilot=False, large=False):
    from .dza_runlist import COHORT, RUNLIST_COUNTS

    roster = json.loads(raw, object_pairs_hook=unique_fields)
    base = {"candidates", "calibration_controls"}
    if not isinstance(roster, dict):
        raise Denied("Unknown or missing DZA roster cohort for this mode")
    if large:
        if set(roster) not in (base, base | {COHORT}):
            raise Denied("Unknown or missing DZA roster cohort for this mode")
    else:
        expected = base | ({COHORT} if pilot else set())
        if set(roster) != expected:
            raise Denied("Unknown or missing DZA roster cohort for this mode")
    for cohort in roster.values():
        if not isinstance(cohort, list) or any(type(sid) is not int or not 0 < sid < 12 << 59 for sid in cohort):
            raise Denied("Invalid DZA roster source IDs")
        if len(set(cohort)) != len(cohort):
            raise Denied("Repeated source in DZA roster cohort")
    if pilot and len(roster[COHORT]) != RUNLIST_COUNTS[0]:
        raise Denied("Wrong distinct source count in DZA release run-list cohort")
    if pilot and roster["calibration_controls"]:
        raise Denied("DZA pilot roster must keep calibration_controls empty")
    if large and COHORT in roster and len(roster[COHORT]) != RUNLIST_COUNTS[0]:
        raise Denied("Wrong distinct source count in DZA release run-list cohort")
    if not any(roster.values()):
        raise Denied("Empty DZA roster")
    return {name: frozenset(ids) for name, ids in roster.items()}


@policy_gate
def refuse_dza_full():
    # This record is not an HTTP purpose. Even if separately approved later,
    # enabling the full transport would be a different reviewed code change.
    require_owner_go("dza_runlist_full")
    raise Denied("DZA full-run transport is not implemented")


@policy_gate
def _token_from_metadata(headers, raw):
    if headers.get("Metadata-Flavor") != "Google":
        raise Denied("Unverified Google metadata response")
    value = json.loads(raw)["access_token"]
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", value):
        raise Denied("Invalid Google access token")
    return f"Bearer {value}"


@policy_gate
def _atlas_token(raw):
    data = json.loads(raw)
    token = base64.b64decode(data["payload"]["data"], validate=True).decode("ascii").rstrip("\r\n")
    if not re.fullmatch(r"[0-9a-f]{40}", token):
        raise Denied("Unverified ATLAS credential")
    return f"Token {token}"


@contextmanager
def _private_gcs(method, url, *, params, content=None):
    """Fixed project infrastructure, only called by the pin reader and one-shot claim."""
    with _NoRedirectSession() as transport:
        transport.trust_env = False
        transport.headers.clear()
        with transport.get(METADATA + "instance/service-accounts/default/token", stream=True,
                           headers={"Metadata-Flavor": "Google", "Accept-Encoding": "identity"},
                           timeout=(10, 30), allow_redirects=False) as response:
            authorization = _token_from_metadata(response.headers, _read_whole(response, 16_384))
        transport.cookies.clear()
        headers = {"Authorization": authorization, "Accept-Encoding": "identity"}
        if content is not None:
            headers["Content-Type"] = "application/json"
        with transport.request(method, url, params=params, data=content, stream=True, headers=headers,
                               timeout=(10, 60), allow_redirects=False) as response:
            yield response


@policy_gate
def _pinned_bucket_bytes(approval):
    key = quote(approval["object"], safe="")
    url = f"https://storage.googleapis.com/storage/v1/b/{PRIVATE_BUCKET}/o/{key}"
    with _private_gcs("GET", url, params={"alt": "media", "generation": approval["generation"]}) as response:
        raw = _read_whole(response, approval["bytes"])
        if (len(raw) != approval["bytes"] or hashlib.sha256(raw).hexdigest() != approval["sha256"]
                or response.headers.get("x-goog-generation") != approval["generation"]):
            raise Denied("Private bucket object differs from the committed generation, size or digest")
    return raw


@policy_gate
def _claim_simbad(approval):
    """Only a successful create of the fixed job-independent lock can permit a POST."""
    from . import novelty_store
    root = "v1_release/snapshots"
    lock_path = f"{root}/simbad_query.lock.json"
    receipt_path = f"{root}/simbad_query.lock-receipt.json"
    uri = f"gs://{PRIVATE_BUCKET}/{lock_path}"
    binding = dict(snapshot_date=approval["date"], atlas_run=approval["atlas_run"],
                   short_list_sha256=approval["sha256"], reviewed_code_sha=approval["code_sha"],
                   approval_reference=approval["approval_reference"], approval_sha256=approval["approval_sha256"],
                   short_list_object=approval["object"], short_list_generation=approval["generation"],
                   started_utc=novelty_store.utc_now())

    def create(name, content):
        url = f"https://storage.googleapis.com/upload/storage/v1/b/{PRIVATE_BUCKET}/o"
        with _private_gcs("POST", url, content=content,
                          params={"uploadType": "media", "name": name, "ifGenerationMatch": "0"}) as response:
            meta = json.loads(_read_whole(response, 16_384))
        if (meta.get("bucket") != PRIVATE_BUCKET or meta.get("name") != name
                or not re.fullmatch(r"[1-9][0-9]{0,19}", meta.get("generation", ""))):
            raise Denied("Could not verify the create-only SIMBAD claim")
        return meta["generation"]

    inventory_url = f"https://storage.googleapis.com/storage/v1/b/{PRIVATE_BUCKET}/o"
    with _private_gcs("GET", inventory_url, params={"prefix": root + "/", "delimiter": "/",
                                                  "fields": "items(name),prefixes,nextPageToken"}) as response:
        inventory = json.loads(_read_whole(response, 4 * 1024**2))
    names = {item["name"] for item in inventory.get("items", [])}
    if (inventory.get("nextPageToken") or {lock_path, receipt_path} & names
            or any(re.fullmatch(re.escape(root) + r"/[0-9]{4}-[0-9]{2}-[0-9]{2}/", p)
                   for p in inventory.get("prefixes", []))):
        raise Denied("Unverified or previous SIMBAD attempt history. Stop for reconciliation.")
    raw = (json.dumps(binding) + "\n").encode()
    generation = create(lock_path, raw)
    receipt = dict(binding, lock_uri=uri, lock_generation=generation, lock_sha256=hashlib.sha256(raw).hexdigest())
    create(receipt_path, (json.dumps(receipt) + "\n").encode())
    with _private_gcs("GET", f"{inventory_url}/{quote(lock_path, safe='')}",
                      params={"fields": "bucket,name,generation"}) as response:
        current = json.loads(_read_whole(response, 16_384))
    if current != {"bucket": PRIVATE_BUCKET, "name": lock_path, "generation": generation}:
        raise Denied("SIMBAD lock generation changed. No POST attempted.")
    return receipt


class _NoRedirectSession(requests.Session):
    def get_redirect_target(self, response):
        # Even with allow_redirects=False requests otherwise prepares the next hop and reads the redirect body.
        return None


class _DzaPilotBody:
    """Meter bytes returned to the reader, including inventory reads in egress."""

    def __init__(self, raw, session):
        self.raw, self.session = raw, session

    def read(self, *args, **kwargs):
        block = self.raw.read(*args, **kwargs)
        if block is not None:
            self.session._dza_pilot_bytes += len(block)
        return block

    def stream(self, amt=65536, decode_content=None):
        while block := self.read(amt, decode_content=decode_content):
            yield block

    def __getattr__(self, name):
        return getattr(self.raw, name)


@policy_gate
def _require_purpose(purpose):
    if purpose not in PURPOSES:
        raise Denied("Unknown egress purpose")


@policy_gate
def _atlas_run_prefix(purpose, atlas_run):
    if atlas_run is None:
        return None
    if purpose != "atlas_shortlist" or not isinstance(atlas_run, str) or not ATLAS_RUN_NAME.fullmatch(atlas_run):
        raise Denied("ATLAS run binding requires purpose atlas_shortlist and a valid run name")
    return f"{ATLAS_RUN_ROOT}/{atlas_run}"


class Session:
    """Purpose-bound HTTP client. Session defaults cannot extend the egress policy."""

    def __init__(self, purpose, *, request_log=None, d10_record_path=None, dza_mode=None, dza_runlist=None,
                 dza_stage=None, atlas_run=None):
        _require_purpose(purpose)
        if ((purpose != "dza_range" and (dza_mode is not None or dza_stage is not None))
                or dza_mode not in (None, "pilot", "large", "full")
                or (dza_mode != "pilot" and dza_runlist is not None)
                or (dza_mode != "large" and dza_stage is not None)
                or (dza_mode == "large" and dza_stage not in (None, "index", "rows"))):
            raise Denied("DZA run-list mode and input are restricted to DZA")
        if dza_mode == "full":
            refuse_dza_full()
        self._purpose = purpose
        self._closed = False
        self._bulk_indexes, self._bulk_assets = {}, set()
        self._dr3_assets, self._dr3_pending = set(), {}
        self._pilot_urls, self._pilot_tokens, self._pilot_indexes = set(), set(), {}
        self._ztf_pilot_urls = {}
        self._dza_approval, self._dza_ids = None, frozenset()
        self._dza_region_head, self._dza_regions = None, None
        self._dza_mode, self._dza_runlist = dza_mode, dza_runlist
        self._dza_stage = ("index" if dza_stage is None else dza_stage) if dza_mode == "large" else None
        self._dza_pilot_run = uuid4().hex if dza_mode == "pilot" else None
        self._dza_pilot_selection = None
        self._dza_pilot_lock = Lock()
        self._dza_pilot_claimed = False
        self._dza_pilot_bytes = self._dza_pilot_requests = 0
        self._dza_log_records = []
        self._dza_log_offset = 0
        self._request_log = request_log
        self._transport = None if purpose == "horizons_epochs" else _NoRedirectSession()
        if self._transport is not None:
            self._transport.trust_env = False
            self._transport.headers.clear()
        self._horizons_coverage = None
        self._horizons_control_accepted = False
        self._horizons_pinned_plan_pairs = None
        self._horizons_canonical_plan_keys = None
        self._horizons_d10_record_path = d10_record_path
        self._simbad_approval = self._simbad_rows = self._simbad_claim = self._simbad_not_sent_raw = None
        self._simbad_lock = Lock()
        self._atlas_approval = self._atlas_positions = self._google_authorization = self._atlas_authorization = None
        self._atlas_code_sha = self._atlas_roster_len = None
        self._atlas_run_prefix = _atlas_run_prefix(purpose, atlas_run)
        self._atlas_adopted = False
        self._atlas_tasks, self._atlas_results = set(), set()
        self._google_project_verified = False

    @policy_gate
    def authorize_bulk(self, product, cached=None):
        """A cache may corroborate freshly observed indexes or committed product digests."""
        from .fetch_esa_full import INDEX_NAMES, PRODUCTS, index_pin, parse_indexes
        if self._closed or self._purpose != "bulk_complete_file" or PRODUCTS.get(product.name) != product:
            raise Denied("Expected a complete registered ESA product")
        if index_pin(product) is not None and cached is not None:
            bodies = {name: bytes(cached[name]) for name in INDEX_NAMES}
        else:
            bodies = {name: self._bulk_indexes.get(product.base + name) for name in INDEX_NAMES}
            if None in bodies.values():
                raise Denied("ESA bulk requires indexes observed by this session")
            if cached is not None and (set(cached) != set(bodies) or any(cached[name] != raw for name, raw in bodies.items())):
                raise Denied("Cached ESA indexes differ from the official session response")
        regions = parse_indexes(bodies, product)
        self._bulk_assets.update(item.url for items in regions.values() for item in items)
        return regions

    @policy_gate
    def approved_dza_ids(self):
        if self._closed or self._purpose != "dza_range":
            raise Denied("DZA requires a DZA session")
        if self._dza_approval is None:
            pilot = self._dza_mode == "pilot"
            large = self._dza_mode == "large"
            if pilot:
                purpose, pin_name = "dza_runlist_pilot", "DZA_PILOT_APPROVAL"
            elif large:
                if self._dza_stage == "rows":
                    purpose, pin_name = "dza_runlist_large_rows", "DZA_LARGE_ROWS_APPROVAL"
                else:
                    purpose, pin_name = "dza_runlist_large", "DZA_LARGE_APPROVAL"
            else:
                purpose, pin_name = "dza_range", "DZA_APPROVAL"
            approval = scoped_approval(purpose)
            if self._request_log is None or not str(self._request_log).strip() or Path(self._request_log) != DZA_REQUEST_LOG:
                raise Denied("DZA requires an absolute run-output request log")
            folder = Path(self._request_log)
            if any(path.is_symlink() for path in (folder, *folder.parents)):
                raise Denied("DZA request-log path cannot contain a symlink")
            verify_reviewed_code(approval, pin_name)
            if pilot:
                from . import dza_runlist
                runlist = dza_runlist.read(self._dza_runlist)
                roster = _parse_dza_roster(_pinned_bucket_bytes(approval), pilot=True)
                if roster[dza_runlist.COHORT] != runlist.strata.keys() or roster["candidates"] != runlist.candidates:
                    raise Denied("DZA roster membership differs from the pinned release run list")
                ids, quotas = dza_runlist.select(runlist)
                self._dza_pilot_selection = (ids, quotas, runlist.sha256, runlist.raw_rows, frozenset(runlist.strata))
                self._dza_ids = frozenset(ids)
            elif large:
                roster = _parse_dza_roster(_pinned_bucket_bytes(approval), large=True)
                self._dza_ids = frozenset().union(*roster.values())
            else:
                roster = _parse_dza_roster(_pinned_bucket_bytes(approval))
                self._dza_ids = frozenset().union(*roster.values())
            self._dza_approval = approval
        return self._dza_ids

    @policy_gate
    def require_dza_large_stage(self, stage):
        if (self._closed or self._purpose != "dza_range" or self._dza_mode != "large"
                or stage not in ("index", "rows") or self._dza_stage != stage):
            raise Denied(f"DZA stage {stage!r} requires a matching large-mode DZA session")

    @policy_gate
    def authorize_dza_large_manifest(self, manifest_raw):
        from .fetch_dza import REGION
        from .fetch_esa import dza_column_set_hash
        self.require_dza_large_stage("rows")
        if not isinstance(manifest_raw, bytes):
            raise Denied("DZA stage-2 manifest must be raw bytes")
        self.approved_dza_ids()
        if hashlib.sha256(manifest_raw).hexdigest() != self._dza_approval["index_manifest_sha256"]:
            raise Denied("Stage-1 index_manifest.json SHA-256 differs from DZA_LARGE_ROWS_APPROVAL")
        manifest = json.loads(manifest_raw, object_pairs_hook=unique_fields)
        current_col_hash = dza_column_set_hash()
        if (self._dza_approval["column_set_sha256"] != current_col_hash
                or manifest.get("column_set_sha256") != current_col_hash):
            raise Denied("Stage-2 column_set_sha256 differs from current esa.SCHEMAS or DZA_LARGE_ROWS_APPROVAL")
        scope_meta = manifest.get("scope_meta")
        if (not isinstance(manifest, dict) or manifest.get("version") != 1 or manifest.get("stage") != "index"
                or manifest.get("projected_bytes") != self._dza_approval["projected_bytes"]
                or manifest.get("scope") != self._dza_approval["scope"]
                or manifest.get("source_count") != self._dza_approval["source_count"]
                or manifest.get("shard_count") != self._dza_approval["shard_count"]
                or (isinstance(scope_meta, dict) and "run_list_sha256" in scope_meta
                    and scope_meta["run_list_sha256"] != self._dza_approval["run_list_sha256"])
                or not isinstance(manifest.get("tiles"), list)
                or any(not isinstance(t, dict) or t.get("product") not in self._dza_approval["products"]
                       for t in manifest["tiles"])):
            raise Denied("Stage-1 index_manifest.json metadata differs from DZA_LARGE_ROWS_APPROVAL")
        regions = manifest.get("regions")
        if (type(regions) is not list or not regions
                or any(not isinstance(region, str) or not REGION.fullmatch(region) for region in regions)
                or len(set(regions)) != len(regions)):
            raise Denied("Stage-1 index_manifest.json has invalid or missing regions")
        self._dza_regions = frozenset(regions)

    @policy_gate
    def dza_pilot_selection(self):
        if self._dza_mode != "pilot":
            raise Denied("DZA requires explicit run-list pilot mode")
        self.approved_dza_ids()
        return self._dza_pilot_selection

    @policy_gate
    def dza_pilot_usage(self):
        if self._dza_mode != "pilot":
            raise Denied("DZA requires explicit run-list pilot mode")
        return dict(run_id=self._dza_pilot_run, bytes_read=self._dza_pilot_bytes,
                    requests=self._dza_pilot_requests)

    @policy_gate
    def _claim_dza_pilot_once(self):
        if self._dza_mode != "pilot" or self._closed:
            raise Denied("DZA pilot claim requires an open pilot session")
        with self._dza_pilot_lock:
            if self._dza_pilot_claimed:
                return
            self.approved_dza_ids()
            digest = self._dza_approval["approval_sha256"]
            owner_digest = self._dza_approval["owner_go_sha256"]
            if not all(HEX_SHA256.fullmatch(value) for value in (digest, owner_digest)):
                raise Denied("Unverified DZA pilot claim digest")
            record = dict(approval_sha256=digest, owner_go_sha256=owner_digest, run_id=self._dza_pilot_run,
                          started_utc=datetime.now(timezone.utc).isoformat())
            # Secure the fixed lock on both stores before recording individual
            # evidence. Check the owner marker before the approval marker.
            names = (DZA_PILOT_CLAIM, f"owner-go-{owner_digest}.json", f"{digest}.json")
            url = f"https://storage.googleapis.com/upload/storage/v1/b/{PRIVATE_BUCKET}/o"
            for name in names:
                try:
                    self._write_dza_log(DZA_REQUEST_LOG.parent / "dza_pilot_claims", record, name=name)
                except FileExistsError as exc:
                    raise Denied("Local DZA pilot claim already exists") from exc
                key = f"v1_release/dza/pilot_claims/{name}"
                with _private_gcs("POST", url, content=(json.dumps(record) + "\n").encode(),
                                  params={"uploadType": "media", "name": key, "ifGenerationMatch": "0"}) as response:
                    if response.status_code == 412:
                        raise Denied("Private bucket DZA pilot claim already exists")
                    metadata = json.loads(_read_whole(response, 16_384), object_pairs_hook=unique_fields)
                if (metadata.get("bucket") != PRIVATE_BUCKET or metadata.get("name") != key
                        or not re.fullmatch(r"[1-9][0-9]{0,19}", metadata.get("generation", ""))):
                    raise Denied("Could not verify the create-only DZA pilot claim")
            self._dza_pilot_claimed = True

    @policy_gate
    def approved_simbad_rows(self):
        from . import fetch_routed, snapshot_novelty
        if self._closed or self._purpose != "simbad_shortlist":
            raise Denied("SIMBAD requires a one-shot SIMBAD session")
        approval = verify_simbad_approval()
        if self._simbad_approval != approval:
            receipt = verify_att_export_receipt(approval)
            with fetch_routed.private_workspace(prefix="simbad-shortlist-") as work:
                raw = _pinned_bucket_bytes(approval)
                path = Path(work) / "shortlist.parquet"
                path.write_bytes(raw)
                rows = snapshot_novelty.read_short_list(path, approval["sha256"])
            if len(rows) != receipt["short_list_rows"]:
                raise Denied("Pinned SIMBAD short list row count disagrees with ATT export receipt")
            self._simbad_rows = rows
            self._simbad_not_sent_raw = None
            self._simbad_approval = approval
        return [dict(row) for row in self._simbad_rows]

    @policy_gate
    def approved_simbad_not_sent_bytes(self):
        from . import shortlist_scope
        if self._closed or self._purpose != "simbad_shortlist":
            raise Denied("SIMBAD requires a one-shot SIMBAD session")
        rows = self.approved_simbad_rows()
        if self._simbad_not_sent_raw is None:
            approval = self._simbad_approval
            receipt = verify_att_export_receipt(approval)
            raw = _pinned_bucket_bytes({
                "object": approval["not_sent_object"],
                "generation": approval["not_sent_generation"],
                "bytes": approval["not_sent_bytes"],
                "sha256": receipt["not_sent_sha256"],
            })
            try:
                ns_rows = shortlist_scope.parse_verified_not_sent_bytes(
                    raw,
                    expected_sha256=receipt["not_sent_sha256"],
                    expected_rows=receipt["not_sent_rows"],
                    expected_counts_by_reason=receipt["not_sent_by_reason"],
                    expected_origin_counts=receipt["not_sent_by_origin"],
                )
            except ValueError as exc:
                raise Denied(f"Pinned not-sent.parquet invalid: {exc}") from exc
            sent_ids = {row["source_id"] for row in rows}
            if any(row["source_id"] in sent_ids for row in ns_rows):
                raise Denied("Pinned not-sent.parquet overlaps approved SIMBAD short list")
            self._simbad_not_sent_raw = raw
        return self._simbad_not_sent_raw

    @property
    def simbad_claim(self):
        return None if self._simbad_claim is None else dict(self._simbad_claim)

    @policy_gate
    def _approve_atlas(self):
        from . import config, fetch_routed
        from .archival import match
        from cloud import atlas_job
        if self._atlas_approval is None:
            approval = scoped_approval("atlas_shortlist")
            receipt = verify_att_export_receipt(approval)
            if (config.ARCHIVAL_RULE.get("status") != match.OWNER_APPROVED or not match.validate_rule(config.ARCHIVAL_RULE)
                    or match.rule_digest(config.ARCHIVAL_RULE) != approval["rule_sha256"]
                    or approval["visibility_sha256"] not in atlas_job.OWNER_APPROVED_VISIBILITY):
                raise Denied("ATLAS archival rule or visibility review is not pinned")
            code_sha = verify_reviewed_code(approval, "ATLAS_APPROVAL")
            if not isinstance(code_sha, str) or not CODE_SHA.fullmatch(code_sha):
                raise Denied("Unverified ATLAS reviewed code SHA")
            with fetch_routed.private_workspace(prefix="atlas-shortlist-") as work:
                raw = _pinned_bucket_bytes(approval)
                path = Path(work) / "shortlist.parquet"
                path.write_bytes(raw)
                stars = atlas_job.shortlist(path, approval["sha256"])
            if len(stars) != receipt["short_list_rows"]:
                raise Denied("Pinned ATLAS short list row count disagrees with ATT export receipt")
            self._atlas_positions = {(star.ra, star.dec) for star in stars}
            self._atlas_roster_len = len(stars)
            self._atlas_code_sha = code_sha
            self._atlas_approval = approval
        return self._atlas_approval

    @policy_gate
    def _adopt_atlas_checkpoints(self):
        """Adopt GET/DELETE-only ATLAS task URLs from this pinned run's create-only submitted.json checkpoints."""
        from cloud import atlas_job
        if self._closed or self._purpose != "atlas_shortlist" or self._atlas_run_prefix is None or not self._google_project_verified:
            raise Denied("ATLAS checkpoint adoption requires a verified, run-bound atlas_shortlist session")
        approval, prefix = self._approve_atlas(), self._atlas_run_prefix
        base_url = f"https://storage.googleapis.com/storage/v1/b/{PRIVATE_BUCKET}/o"
        with _private_gcs("GET", f"{base_url}/{quote(f'{prefix}/run.json', safe='')}", params={"alt": "media"}) as resp:
            raw_run = _read_whole(resp, 16_384)
        run_doc = json.loads(raw_run, object_pairs_hook=unique_fields)
        run_fields = {"version", "code_sha", "roster_sha256", "context_sha256", "mjd", "rule_sha256", "visibility_probe_sha256"}
        if (not isinstance(run_doc, dict) or set(run_doc) != run_fields or atlas_job.encode(run_doc) != raw_run
                or type(run_doc["version"]) is not int or run_doc["version"] != 3 or run_doc["code_sha"] != self._atlas_code_sha
                or run_doc["roster_sha256"] != approval["sha256"] or run_doc["mjd"] != approval["mjd"]
                or run_doc["rule_sha256"] != approval["rule_sha256"] or run_doc["visibility_probe_sha256"] != approval["visibility_sha256"]
                or not isinstance(run_doc["context_sha256"], str) or not HEX_SHA256.fullmatch(run_doc["context_sha256"])):
            raise Denied("ATLAS run checkpoint does not match the committed approval")
        targets_prefix = f"{prefix}/targets/"
        pattern = re.compile(re.escape(targets_prefix) + r"([0-9]{6})/(complete\.json|submitted\.json|raw\.txt|deleted\.json)")
        completed, submitted, raw_meta, deleted, page_token, seen_tokens = set(), {}, {}, set(), None, set()
        while True:
            params = {"prefix": targets_prefix, "fields": "items(name,generation,metadata),nextPageToken"}
            if page_token is not None:
                params["pageToken"] = page_token
            with _private_gcs("GET", base_url, params=params) as resp:
                page = json.loads(_read_whole(resp, 4 * 1024**2), object_pairs_hook=unique_fields)
            if not isinstance(page, dict):
                raise Denied("Malformed ATLAS checkpoint inventory")
            for item in page.get("items", []):
                name = item.get("name") if isinstance(item, dict) else None
                if not isinstance(name, str) or not name.startswith(targets_prefix):
                    raise Denied("Malformed ATLAS checkpoint inventory entry")
                matched = pattern.fullmatch(name)
                if not matched:
                    continue
                ordinal, kind = matched.groups()
                if kind == "complete.json":
                    completed.add(ordinal)
                elif kind == "deleted.json":
                    deleted.add(ordinal)
                elif kind == "raw.txt":
                    raw_meta[ordinal] = item.get("metadata")
                else:
                    gen = item.get("generation", "")
                    if ordinal in submitted or item.get("metadata") or not isinstance(gen, str) or not re.fullmatch(r"[1-9][0-9]{0,19}", gen):
                        raise Denied("Malformed ATLAS task checkpoint inventory entry")
                    submitted[ordinal] = gen
            page_token = page.get("nextPageToken")
            if not page_token:
                break
            if not isinstance(page_token, str) or page_token in seen_tokens:
                raise Denied("Malformed ATLAS checkpoint inventory pagination")
            seen_tokens.add(page_token)
        adopted_tasks, adopted_results = set(), set()
        for ordinal, gen in sorted(submitted.items()):
            if ordinal in completed:
                continue
            if not 0 <= int(ordinal) < self._atlas_roster_len:
                raise Denied("ATLAS task checkpoint ordinal is outside the pinned short list")
            key = f"{targets_prefix}{ordinal}/submitted.json"
            with _private_gcs("GET", f"{base_url}/{quote(key, safe='')}", params={"alt": "media", "generation": gen}) as resp:
                raw = _read_whole(resp, 4096)
                if resp.headers.get("x-goog-generation") != gen:
                    raise Denied("ATLAS task checkpoint generation changed")
            doc = json.loads(raw, object_pairs_hook=unique_fields)
            if (not isinstance(doc, dict) or set(doc) != {"task"} or atlas_job.encode(doc) != raw
                    or type(doc["task"]) is not int or not 1 <= doc["task"] < 10**18):
                raise Denied("Malformed ATLAS task checkpoint")
            task_url = f"{atlas_job.QUEUE}{doc['task']}/"
            if not ATLAS_TASK_URL.fullmatch(task_url) or atlas_job.task_id(task_url) != doc["task"] or task_url in adopted_tasks:
                raise Denied("ATLAS task checkpoint URL is not an allowed unique ATLAS task URL")
            adopted_tasks.add(task_url)
            if ordinal in raw_meta and ordinal not in deleted:
                source_url = raw_meta[ordinal].get("source_url") if isinstance(raw_meta[ordinal], dict) else None
                if not isinstance(source_url, str) or not ATLAS_RESULT_URL.fullmatch(source_url) or atlas_job.result_url(source_url, doc["task"]) != source_url:
                    raise Denied("Malformed ATLAS raw photometry metadata")
                adopted_results.add(source_url)
        self._atlas_tasks.update(adopted_tasks)
        self._atlas_results.update(adopted_results)
        self._atlas_adopted = True

    @policy_gate
    def require_dza_sources(self, product, sources):
        if product not in DZA_PRODUCTS:
            raise Denied("DZA permits only AF and per-transit epoch astrometry")
        if not isinstance(sources, (list, tuple, set, frozenset)) or not sources:
            raise Denied("DZA source is outside the frozen roster")
        if self._dza_mode == "pilot":
            from .dza_runlist import PILOT_CAP
            if len(sources) > PILOT_CAP:
                raise Denied("DZA pilot source cap exceeded")
            if any(type(sid) is not int for sid in sources) or len(set(sources)) != len(sources):
                raise Denied("DZA pilot requires distinct integer source IDs")
        ids = self.approved_dza_ids()
        if any(type(sid) is not int or sid not in ids for sid in sources):
            raise Denied("DZA source is outside the frozen roster")

    @policy_gate
    def _log_dza(self, url, product, sources, byte_range):
        from .fetch_bulk import longest_region
        from .fetch_dza import MAX_RANGE, REGION, REGIONS, TILES, Tile
        self.require_dza_sources(product, sources)
        start, end = map(int, BYTE_RANGE.fullmatch(byte_range).groups())
        if url == REGIONS:
            if self._dza_mode == "large" and self._dza_stage == "rows":
                raise Denied("DZA stage 2 does not re-read region inventory")
            if ((start, end) != (0, 0) and
                    (self._dza_region_head is None or (start, end) != (1, self._dza_region_head[1] - 1))):
                raise Denied("DZA inventory ranges require the observed fixed inventory length")
        else:
            match = re.fullmatch(re.escape(TILES) + r"/[^/]+/[^/]+-(" + REGION.pattern + r")\.tar", url)
            if (not match or url != Tile(product, match[1]).url or self._dza_regions is None
                    or any(longest_region(sid, self._dza_regions) != match[1] for sid in sources)):
                raise Denied("DZA tile does not match the observed inventory and roster sources")
        if not 0 <= end - start < MAX_RANGE:
            raise Denied("DZA byte range exceeds the transport bound")
        folder = Path(self._request_log)
        record = dict(time=datetime.now(timezone.utc).isoformat(), product=product, file=url, byte_range=byte_range,
                      roster_sha256=self._dza_approval["sha256"], roster_object=self._dza_approval["object"],
                      roster_generation=self._dza_approval["generation"],
                      approval_sha256=self._dza_approval["approval_sha256"])
        if self._dza_mode == "pilot":
            from .dza_runlist import PILOT_SEED
            self._claim_dza_pilot_once()
            record.update(pilot_run_id=self._dza_pilot_run, pilot_seed=PILOT_SEED,
                          run_list_sha256=self._dza_pilot_selection[2])
        elif self._dza_mode == "large":
            record["dza_stage"] = self._dza_stage
        try:
            log_name = self._write_dza_log(folder, record)
        except OSError as exc:
            raise Denied("Cannot write a create-only DZA log without symlinks") from exc
        self._dza_log_records.append((log_name, record))

    @policy_gate
    def dza_log_cursor(self):
        if self._purpose != "dza_range":
            raise Denied("DZA request log cursor requires a DZA session")
        return self._dza_log_offset + len(self._dza_log_records)

    @policy_gate
    def dza_log_since(self, cursor):
        if self._purpose != "dza_range":
            raise Denied("DZA request log records require a DZA session")
        end = self._dza_log_offset + len(self._dza_log_records)
        if type(cursor) is not int or not self._dza_log_offset <= cursor <= end:
            raise Denied("Invalid DZA request log cursor")
        records = list(self._dza_log_records[cursor - self._dza_log_offset:])
        self._dza_log_offset = end
        self._dza_log_records.clear()
        return records

    @staticmethod
    def _write_dza_log(folder, record, *, name=None):
        from tools.backup_manifest import OutputMembers, record_output

        # The VM output directory is fixed. Walk from / without following any
        # component, including a symlink introduced after the earlier preflight.
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        directory = os.open(folder.anchor, flags)
        try:
            for part in folder.parts[1:]:
                try:
                    os.mkdir(part, mode=0o700, dir_fd=directory)
                except FileExistsError:
                    pass
                child = os.open(part, flags, dir_fd=directory)
                os.close(directory)
                directory = child
            name = name or f"{uuid4().hex}.json"
            pending = f".{uuid4().hex}.tmp"
            handle = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                             mode=0o600, dir_fd=directory)
            try:
                with os.fdopen(handle, "w", encoding="utf-8") as log:
                    log.write(json.dumps(record) + "\n")
                    log.flush()
                    os.fsync(log.fileno())
                os.link(pending, name, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False)
            finally:
                os.unlink(pending, dir_fd=directory)
            os.fsync(directory)
            record_output(folder / name, members=OutputMembers(required=(name,)))
            return name
        finally:
            os.close(directory)

    @policy_gate
    def _dza_response_limits(self, url, headers, response):
        from .fetch_dza import CONTENT_RANGE, MAX_RANGE, REGIONS
        if url != REGIONS or response.status_code != 206:
            return
        start, end = map(int, BYTE_RANGE.fullmatch(headers["Range"]).groups())
        found = CONTENT_RANGE.fullmatch(response.headers.get("Content-Range", ""))
        length = end - start + 1
        if (not found or tuple(map(int, found.groups()[:2])) != (start, end)
                or response.headers.get("Content-Encoding", "identity").lower() != "identity"
                or response.headers.get("Content-Length", str(length)) != str(length)):
            raise Denied("Unexpected DZA region inventory response")
        size = int(found[3])
        if not end < size <= MAX_RANGE:
            raise Denied("Unexpected DZA region inventory length")
        return start, size, length

    def _observe_dza_regions(self, url, headers, response):
        limits = self._dza_response_limits(url, headers, response)
        if limits is None:
            return
        start, size, length = limits
        raw = response.raw.read(length)
        if len(raw) != length:
            raise ConnectionError("Truncated DZA region inventory")
        response.close()
        response.raw = io.BytesIO(raw)
        self._bind_dza_regions(start, size, raw)

    @policy_gate
    def _bind_dza_regions(self, start, size, raw):
        from .fetch_dza import parse_regions
        if start == 0:
            self._dza_region_head = raw, size
            self._dza_regions = None
        else:
            head, observed_size = self._dza_region_head
            if size != observed_size:
                raise Denied("DZA region inventory size changed")
            self._dza_regions = frozenset(parse_regions(head + raw))

    def _observe_dr3(self, response, params):
        self._bind_dr3_inventory(params, _read_whole(response, 2_000_000))

    @policy_gate
    def _bind_dr3_inventory(self, params, raw):
        from .snapshot_catalogues import ESA, SURVEYS
        prefix, marker = params["prefix"], params.get("marker", "")
        root = ElementTree.fromstring(raw)
        if root.tag.split("}")[-1] != "ListBucketResult" or root.findtext("{*}Prefix") != prefix:
            raise Denied("Unexpected DR3 inventory")
        records = {} if not marker else self._dr3_pending.pop((prefix, marker))
        keys = []
        for item in root.findall("{*}Contents"):
            key = item.findtext("{*}Key") or ""
            if not key.startswith(prefix) or key <= marker:
                raise Denied("Invalid DR3 inventory key")
            keys.append(key)
            relative = key.removeprefix(prefix)
            if re.fullmatch(r"(?:data/)?(?:_MD5SUM\.txt|[A-Za-z0-9_-]+\.csv\.gz)", relative):
                name = PurePosixPath(relative).name
                size = int(item.findtext("{*}Size"))
                if name in records or size <= 0:
                    raise Denied("Invalid DR3 inventory entry")
                records[name] = relative, size
        truncated = root.findtext("{*}IsTruncated")
        if truncated == "true" and keys:
            next_page = prefix, max(keys)
            self._dr3_pending[next_page] = records
        elif truncated == "false":
            table = prefix.rstrip("/").rsplit("/", 1)[-1]
            if (len(records) != 3387 or "_MD5SUM.txt" not in records
                    or sum(size for _, size in records.values()) != SURVEYS[f"gaia_dr3_{table}"].limit):
                raise Denied("DR3 inventory differs from the pinned complete set")
            self._dr3_assets.update(ESA + table + "/" + rel for rel, _ in records.values())
        else:
            raise Denied("Malformed DR3 inventory pagination")

    @policy_gate
    def _observe_wise(self, params, raw):
        from .archival.adapters import bulk
        prefix = params["prefix"]
        root = ElementTree.fromstring(raw)
        if root.tag != bulk.S3 + "ListBucketResult" or root.findtext(bulk.S3 + "Prefix") != prefix:
            raise Denied("Unexpected WISE inventory")
        urls = set()
        for item in root.findall(bulk.S3 + "Contents"):
            key = item.findtext(bulk.S3 + "Key") or ""
            if re.fullmatch(re.escape(prefix) + r"[A-Za-z0-9_.-]+\.parquet", key):
                urls.add(bulk.public_url(bulk.WISE_HOST, key))
        token = root.findtext(bulk.S3 + "NextContinuationToken")
        truncated = root.findtext(bulk.S3 + "IsTruncated")
        if truncated == "true" and token and token != params.get("continuation-token"):
            self._pilot_tokens.add((prefix, token))
        elif truncated != "false":
            raise Denied("Malformed WISE inventory pagination")
        self._pilot_urls.update(urls)

    @policy_gate
    def _observe_ps1(self, raw):
        from .archival.adapters import bulk, ps1
        parts = ps1.parse_partitions(raw)
        order = max(o for o, _ in parts)
        urls = set()
        for ra, dec in ps1.PanStarrs1.pilot_positions.values():
            pixel = int(ps1.healpix(order).lonlat_to_healpix(ra * ps1.u.deg, dec * ps1.u.deg))
            for o in range(order, -1, -1):
                leaf = o, pixel >> (2 * (order - o))
                if leaf in parts:
                    urls.add(bulk.public_url(bulk.PS1_HOST, ps1.path(*leaf)))
                    break
        self._pilot_urls.update(urls)

    @policy_gate
    def _bind_ztf_pilot(self, url, raw):
        from .archival.adapters import ztf_hats as hats

        links = {hats.URL + f"{member}/md5sums.txt": member for member in (hats.PRIMARY, hats.MARGIN)}
        self._ztf_pilot_urls[url] = _ztf_pilot_assets(links[url], raw)
        if links.keys() == self._ztf_pilot_urls.keys():
            self._pilot_urls.update(*self._ztf_pilot_urls.values())

    def _observe_pilot(self, url, options, response, limit):
        from .archival.adapters import bulk, ps1, tess_index, ztf_hats
        def body(maximum):
            return _read_whole(response, maximum if limit is None else min(maximum, limit))

        if url == bulk.public_url(bulk.WISE_HOST, ""):
            self._observe_wise(options["params"], body(4 * 1024**2))
        elif url == bulk.public_url(bulk.PS1_HOST, ps1.ROOT + "/partition_info.csv"):
            self._observe_ps1(body(64 * 1024**2))
        elif url in {ztf_hats.URL + f"{member}/md5sums.txt" for member in (ztf_hats.PRIMARY, ztf_hats.MARGIN)}:
            self._bind_ztf_pilot(url, body(96 * 1024**2))
        for _, sector, _, _ in tess_index.PILOT_FIELDS:
            base = "https://archive.stsci.edu/"
            urls = {kind: base + f"hlsps/{kind}/target_lists/s{sector:04d}.csv" for kind in ("qlp", "tess-spoc")}
            mission = base + f"missions/tess/download_scripts/sector/tesscurl_sector_{sector}_lc.sh"
            if url not in {*urls.values(), mission}:
                continue
            self._pilot_indexes[url] = body((16 if url == mission else 96) * 1024**2)
            if all(link in self._pilot_indexes for link in (*urls.values(), mission)):
                self._pilot_urls.update(_tess_pilot_assets(sector,
                    {kind: self._pilot_indexes[link] for kind, link in urls.items()}, self._pilot_indexes[mission]))
            break

    def _observe_atlas(self, method, url, response):
        from cloud import atlas_job as atlas
        if method == "POST" and response.status_code == 201:
            self._bind_atlas_observation(method, url, _read_whole(response, atlas.MAX_BODY, status=201))
        elif method == "GET" and url in self._atlas_tasks and response.status_code == 200:
            self._bind_atlas_observation(method, url, _read_whole(response, atlas.MAX_BODY))

    @policy_gate
    def _bind_atlas_observation(self, method, url, raw):
        from cloud import atlas_job as atlas

        data = json.loads(raw)
        if not isinstance(data, dict):
            raise Denied("Expected an ATLAS task object")
        if method == "POST":
            task_url = data.get("url")
            if not isinstance(task_url, str) or not ATLAS_TASK_URL.fullmatch(task_url):
                raise Denied("Unexpected ATLAS task URL")
            atlas.task_id(task_url)
            self._atlas_tasks.add(task_url)
        elif method == "GET" and url in self._atlas_tasks:
            if data.get("finishtimestamp") and not data.get("error_msg") and data.get("use_reduced") is False:
                result = data.get("result_url")
                atlas.probe_result_url(result, atlas.task_id(url))
                self._atlas_results.add(result)

    @property
    def headers(self):
        return CaseInsensitiveDict() if self._transport is None else self._transport.headers

    @property
    def cookies(self):
        return None if self._transport is None else self._transport.cookies

    @policy_gate
    def _request_scope(self, purpose, response_limit):
        selected = self._purpose if purpose is None else purpose
        if selected != self._purpose and not (
                self._purpose in ("atlas_shortlist", "atlas_visibility_probe") and selected == "google_project"):
            raise Denied("Cannot change a session's egress purpose")
        if selected == "dza_range":
            raise Denied("DZA uses the roster-bound range reader, not arbitrary HTTP options")
        if selected == "horizons_epochs":
            raise Denied("Request not permitted for horizons_epochs: generic HTTP methods are disabled; use horizons_get")
        if response_limit is not None and (selected != "calibration_archival_pilot" or type(response_limit) is not int
                                           or response_limit < 0):
            raise Denied("Invalid pilot response byte limit")
        return selected

    def request(self, method, url, *, purpose=None, response_limit=None, **options):
        selected = self._request_scope(purpose, response_limit)
        return self._request(selected, method, url, options, response_limit=response_limit)

    @policy_gate
    def _require_dza_purpose(self):
        if self._purpose != "dza_range":
            raise Denied("Expected a DZA session")

    def _dza_get(self, url, *, dza_product, dza_sources, **options):
        self._require_dza_purpose()
        return self._request("dza_range", "GET", url, options, dza=(dza_product, dza_sources))

    @policy_gate
    def bind_horizons_coverage(self, *, spice_kernel_dir=None, de440s_path, gate_record_path=None,
                               mpcorb_path, d10_record_path=None):
        from . import horizons_egress
        return horizons_egress.bind_horizons_coverage(
            self, spice_kernel_dir=spice_kernel_dir, de440s_path=de440s_path,
            gate_record_path=gate_record_path, mpcorb_path=mpcorb_path, d10_record_path=d10_record_path,
        )

    @policy_gate
    def bind_horizons_prefilter_evidence(self, *, control_cache_dir, receipt_source, demand_plan_path=None,
                                         d10_record_path=None):
        from . import horizons_egress
        return horizons_egress.bind_horizons_prefilter_evidence(
            self, control_cache_dir=control_cache_dir, receipt_source=receipt_source,
            demand_plan_path=demand_plan_path, d10_record_path=d10_record_path,
        )

    def horizons_get(self, *, request_class, params, timeout=None, d10_record_path=None):
        from . import horizons_egress
        return horizons_egress._session_horizons_get(
            self, request_class=request_class, params=params, timeout=timeout, d10_record_path=d10_record_path,
        )

    @policy_gate
    def _preflight_request(self, selected, method, url, options, dza, horizons_class=None,
                           horizons_d10_record_path=None):
        if self._closed:
            raise Denied("Cannot use evidence from a closed session")
        method = method.upper()
        headers = CaseInsensitiveDict(self.headers)
        headers.update(options.get("headers") or {})
        options["headers"] = headers
        for key in ("params", "data", "files", "cookies"):
            if isinstance(options.get(key), dict):
                options[key] = dict(options[key])
        if (selected == "atlas_shortlist" and method in ("GET", "DELETE")
                and isinstance(url, str)
                and (ATLAS_TASK_URL.fullmatch(url) or (method == "GET" and ATLAS_RESULT_URL.fullmatch(url)))
                and self._atlas_run_prefix is not None and not self._atlas_adopted
                and url not in self._atlas_tasks
                and not (method == "GET" and url in self._atlas_results)):
            if ATLAS_APPROVAL is None:
                raise Denied("ATLAS requires a verified short-list session and committed approval")
            self._approve_atlas()
            if not self._google_project_verified:
                raise Denied("ATLAS requires a verified project VM")
            self._adopt_atlas_checkpoints()
        _check(
            selected, method, url, options, self,
            horizons_class=horizons_class, horizons_d10_record_path=horizons_d10_record_path,
        )
        if selected == "dza_range":
            self._log_dza(url, *dza, headers["Range"])
        if selected == "calcat1_complete":
            # Same create-only, no-symlink log publication primitive as DZA.
            self._write_dza_log(CALCAT1_REQUEST_LOG, dict(time=datetime.now(timezone.utc).isoformat(),
                                purpose=selected, file=url, approval_sha256=OWNER_GO[selected][1]))
        if selected == "atlas_shortlist":
            if ATLAS_APPROVAL is None:
                raise Denied("ATLAS requires a verified short-list session and committed approval")
            approval = self._approve_atlas()
            if not self._google_project_verified:
                raise Denied("ATLAS requires a verified project VM")
            if method == "POST":
                body = options["data"]
                if ((body["ra"], body["dec"]) not in self._atlas_positions
                        or [body["mjd_min"], body["mjd_max"]] != approval["mjd"]
                        or self._atlas_authorization is None or "Authorization" not in headers):
                    raise Denied("ATLAS payload does not match the committed short list and MJD limits")
        if selected == "simbad_shortlist":
            from . import votable_inline
            with self._simbad_lock:
                if self._simbad_claim is not None:
                    raise Denied("A SIMBAD attempt has already been claimed")
                asset = options["files"]["candidates"]
                if (not isinstance(asset, tuple) or len(asset) != 3 or asset[0] != "candidates.xml"
                        or asset[2] != "application/x-votable+xml"):
                    raise Denied("Unexpected SIMBAD wire attachment")
                rows = self.approved_simbad_rows()
                expected = votable_inline.positions_upload((row["ra"], row["dec"]) for row in rows)
                if not isinstance(asset[1], bytes) or asset[1] != expected:
                    raise Denied("SIMBAD wire attachment does not match the pinned short-list positions")
                self._simbad_claim = _claim_simbad(self._simbad_approval)
                from . import novelty_store
                if novelty_store.utc(novelty_store.utc_now()).date().isoformat() != self._simbad_approval["date"]:
                    raise Denied("SIMBAD UTC query day changed after the permanent claim")
        if selected == "google_project" and self._purpose == "atlas_shortlist":
            self._approve_atlas()
        return method

    def _request(self, selected, method, url, options, *, dza=None, response_limit=None, horizons_class=None,
                 horizons_d10_record_path=None):
        method = self._preflight_request(
            selected, method, url, options, dza,
            horizons_class=horizons_class, horizons_d10_record_path=horizons_d10_record_path,
        )
        if self._transport is None:
            self._transport = _NoRedirectSession()
            self._transport.trust_env = False
            self._transport.headers.clear()
        self.cookies.clear()
        options["allow_redirects"] = False
        index = _index_product(url) if selected == "bulk_complete_file" else None
        if index:
            self._bulk_indexes.pop(url, None)
        if (index or selected in {"calibration_archival_pilot", "google_project", "atlas_shortlist",
                                  "atlas_visibility_probe", "horizons_epochs"} or url == LIST_DR3):
            options["stream"] = True
        pilot = selected == "dza_range" and self._dza_mode == "pilot"
        if pilot:
            options["stream"] = True
            self._dza_pilot_requests += 1
        send = getattr(self._transport, method.lower(), None)
        response = send(url, **options) if send is not None else self._transport.request(method, url, **options)
        try:
            if selected == "horizons_epochs":
                from . import horizons_egress
                horizons_egress._read_horizons_response(response)
            if selected == "dza_range":
                if pilot:
                    response.raw = _DzaPilotBody(response.raw, self)
                self._observe_dza_regions(url, options["headers"], response)
            if index and response.status_code == 200:
                from .fetch_esa_full import INDEX_LIMIT
                self._bulk_indexes[url] = _read_whole(response, INDEX_LIMIT)
            if selected == "calibration_literature" and url == LIST_DR3 and response.status_code == 200:
                self._observe_dr3(response, options["params"])
            if selected == "calibration_archival_pilot" and method == "GET" and response.status_code == 200:
                self._observe_pilot(url, options, response, response_limit)
            if selected in ("atlas_shortlist", "atlas_visibility_probe"):
                self._observe_atlas(method, url, response)
            if selected == "google_project" and response.status_code == 200:
                if url == METADATA + "project/project-id":
                    self._google_project_verified = (response.headers.get("Metadata-Flavor") == "Google"
                                                     and _read_whole(response, 1024).strip() == b"your-gcp-project")
                if url == METADATA + "instance/service-accounts/default/token":
                    self._google_authorization = _token_from_metadata(response.headers, _read_whole(response, 16_384))
                if url == SECRET:
                    self._atlas_authorization = _atlas_token(_read_whole(response, 16_384))
                if url == HORIZONS_D10_SECRET:
                    _read_whole(response, 16_384)
        except Exception:
            response.close()
            raise
        return response

    def get(self, url, **options):
        return self.request("GET", url, **options)

    def post(self, url, **options):
        return self.request("POST", url, **options)

    def __enter__(self):
        return self

    def close(self):
        self._closed = True
        if self._transport is not None:
            self._transport.close()

    def __exit__(self, *_):
        self.close()


# Job mrgo1: the model_cli owner go (owner_answer_20261210_error_rate_models.txt) names only Astra 6.2 and Fable 5.2.
MODEL_CLI_ALIASES = frozenset({"astra", "fable"})
# Job mrgo2 (review r672 M1): the go names the blind AI error-rate run only, so only cat1/mr_run.py passes this scope.
MODEL_CLI_SCOPE = "mr_run"


def model_process(command, *, background=False, alias=None, scope=None, **options):
    """External AI tooling is dormant without a purpose-specific owner go.

    The model_cli go covers only the Astra and Fable CLIs of the blind AI error-rate run (cat1/mr_run.py, which passes
    scope=MODEL_CLI_SCOPE after its packet leak scan); every other caller (ai_runner run and reserve, Neon, legacy
    items, no alias or no scope) asks for a route that has no owner go and is refused.
    """
    inside = alias in MODEL_CLI_ALIASES and scope == MODEL_CLI_SCOPE
    require_owner_go("model_cli" if inside else "model_cli_outside_owner_scope")
    return (subprocess.Popen if background else subprocess.run)(command, **options)
