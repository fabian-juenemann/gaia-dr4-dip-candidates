"""Collect a reviewed, pinned ATLAS short list on one Compute Engine VM."""

if __name__ == "__main__":
    from cloud.atlas_job import main

    raise SystemExit(main())

import argparse
import base64
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
from io import BytesIO
import json
import math
import os
from pathlib import Path
import re
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq
from cat1 import egress, fetch_routed

from cat1 import config
from cat1.archival import match, run, schema as s
from cat1.archival.adapters.atlas import BANDS, SURVEY, Calibration, native_rows, normalize
from cloud.archival_job import Asset, catalogue_fields, pin, read_json, stage
from tools.backup_upload import BUCKET, PROJECT

ATLAS = "https://fallingstar-data.com"
QUEUE = ATLAS + "/forcedphot/queue/"
RESULTS = ATLAS + "/forcedphot/static/results/"
METADATA = "http://metadata.google.internal/computeMetadata/v1"
SECRET = (f"https://secretmanager.googleapis.com/v1/projects/{PROJECT}/secrets/"
          "atlas-forcedphot-token/versions/latest:access")
ROOT = "v1_release/archival/atlas"
ROSTER_FIELDS = ("source_id", "ra", "dec")
PRODUCTS = {"curves.parquet", "coverage.parquet", "native_epochs.parquet", "band_evidence.json",
            "provenance.parquet"}
MAX_BODY = 64 * 1024 * 1024
POLL_SECONDS = 10
# Rule 28 / FP13 (2026-12-10, chosen before DR4 data): owner decision 2026-12-09T23:29:26Z
# ("Wir nehmen die 8 von neon", owner_answer_20261209_atlas_window_8.txt, SHA-256
# a4e813a8d4024ca472ae51727a47e7829caf777c865d2e93118bc0339b689a21). Opened in review r534
# (2026-12-10): atlasserver/taskrunner/status.py (MAX_USER_SLOTS: int = 8, "The maximum number
# of slots that the tasks of one user can have while a task of a different user can start";
# NUMSLOTS: int = 24, "How many tasks the task runner executes at once") and ATLAS API guide
# (fallingstar-data.com/forcedphot/apiguide/: "The tasks of one user use a maximum of 8 slots
# at one time while a task of a different user can start.").
MAX_IN_FLIGHT = 8
# Rule 28 / FP13 (2026-12-10, chosen before DR4 data): opened in review r534 (2026-12-10):
# atlasserver/settings.py (DEFAULT_THROTTLE_RATES: "forcephottasks": "60/min") and
# atlasserver/forcephot/throttles.py ("self.scope = READ_SCOPE if request.method in SAFE_METHODS
# else writescope"; ForcePhotTaskViewSet sets throttle_scope = "forcephottasks") plus ATLAS API
# guide ("Note that our request may be throttled if we make too many in a short time."). Because
# POST and DELETE share the 60/min write budget (2 writes per target under delete-after-storage),
# steady-state pacing is capped at 30 targets/min = 2.0 s between POSTs.
POST_SPACING_SECONDS = 2.0
# Rule 28 / FP13 (2026-12-10, chosen before DR4 data): opened in review r534 (2026-12-10):
# atlasserver/settings.py ("forcephotread": "600/min"), atlasserver/forcephot/throttles.py
# (GET uses READ_SCOPE), and ATLAS API guide (poll loop example time.sleep(10); "the result URL
# is for short term use and may expire in the future."). With MAX_IN_FLIGHT = 8, polling every
# 3.0 s is at most 160 GET/min (< 600/min) while retrieving results promptly before expiry.
POLL_INTERVAL_SECONDS = 3.0
# Rule 28 / FP13 (2026-12-10, chosen before DR4 data): opened in review r534 (2026-12-10):
# ATLAS API guide 429 example (waittime = int(resp.headers.get('Retry-After', 10))); preserves
# prior 120 s exponential-backoff cap when Retry-After is omitted or on 5xx responses.
MAX_BACKOFF_SECONDS = 120.0
# Rule 28 / FP13 (2026-12-10, chosen before DR4 data): opened in review r534 (2026-12-10):
# ATLAS API guide (MAX_POLL_FAILURES = 20); preserves prior stricter 7-attempt fail-closed cap
# in cloud/atlas_job.py.
MAX_RETRY_ATTEMPTS = 7
# Rule 28 / FP13 (2026-12-10, chosen before DR4 data): no source found (searched 2026-12-10:
# ATLAS API guide fallingstar-data.com/forcedphot/apiguide/, atlasserver/taskrunner/status.py,
# atlasserver/settings.py, docs/ARCHIVAL.md, docs/EGRESS.md; none specifies ATLAS task runtime
# or result-URL expiry duration; cat1/egress.py:1014-1015 scopes task URLs to one session).
# Floor 300 s is adapted at runtime by DRAIN_ADAPTIVE_MULTIPLIER * longest observed or in-flight
# task duration; update after H7 pilot.
DRAIN_MARGIN_SECONDS = 300.0
# Rule 28 / FP13 (2026-12-10, chosen before DR4 data): no source found (searched 2026-12-10:
# ATLAS API guide fallingstar-data.com/forcedphot/apiguide/, atlasserver/taskrunner/status.py,
# atlasserver/settings.py, docs/ARCHIVAL.md, docs/EGRESS.md; none gives a server task-runtime
# bound or queue-variance multiplier). Factor 2.0 yields adaptive drain bound
# max(DRAIN_MARGIN_SECONDS, 2.0 * longest_task_s) per r534 M1 so slow tasks drain with 0 stranded;
# technical safety margin for pre-deadline stop only (cannot change a photometric result or tier).
DRAIN_ADAPTIVE_MULTIPLIER = 2.0
# Rule 28 / FP13 (2026-12-10, chosen before DR4 data): operational single-VM ceiling (4 h = 14400 s,
# no external server session limit in atlasserver; Spot e2-standard-4 in cloud/launch.py is well
# under the EUR 1 planning cap for 4 h). Self-deleting VM --max-run-duration (cloud/launch.py:317)
# must exceed --max-seconds + DRAIN_MARGIN_SECONDS, enforced by validate_vm_max_run().
DEFAULT_MAX_SECONDS = 14400
# Rule 28 / FP13 (2026-12-10, chosen before DR4 data): operational exit code for a clean
# pre-deadline drain stop (ATLAS_DRAIN_STOP remaining=<n>, 0 stranded tasks) per r534 M3;
# distinct from 0 (complete), 1 (error), 2 (rule gate), and declared EXPECTED for H7.
EXIT_DRAIN_STOP = 3
VM_MAX_RUN_ENV = "ATLAS_VM_MAX_RUN_SECONDS"
REFUSED = (401, 403, 404)
GONE = (404, 410)
DELETED = (200, 202, 204)
NOT_QUEUED = (400, 401, 403, 429)
DEADLINE_BEFORE_POST = "deadline_before_post"
# The owner adds an exact probe-record SHA-256 and dated written approval reference here,
# in reviewed code. No CLI flag or field in the probe record can grant candidate approval.
OWNER_APPROVED_VISIBILITY = {
    # Probe 001, RA 44 Dec 22 (ATLAS API guide example), observed 2026-12-05T23:40:39Z: anonymous GET 200 before DELETE,
    # 404 after. The owner approved this record and accepted the residual exposure between task completion and cleanup.
    "7e66724f0a1d5a61dbedf03113ed1ff302d5a680e9ec8ddda075d8e580aabc68": (
        "owner written approval 2026-12-06 00:49 CET, 07_v1_release/research/owner_answer_atlas_visibility_20261206_0049.txt"
    ),
}


class JobError(Exception):
    """Only locally authored, constant messages or an HTTP status number."""


class RuleGateError(JobError):
    """The live descriptive run has no valid approved rule."""


class NotSubmitted(JobError):
    """No ATLAS task was created, either locally or by explicit rejection."""

    def __init__(self, status, *, retry_after_seconds=None):
        self.status = status
        self.retry_after_seconds = retry_after_seconds
        if status is None:
            self.marker = {"reason": DEADLINE_BEFORE_POST}
            super().__init__("ATLAS run deadline reached before POST")
        else:
            self.marker = {"http_status": status}
            super().__init__(f"ATLAS POST was not queued (HTTP {status})")


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def encode(value):
    return run.encode(value).encode("utf-8")


def exact_bytes(path, digest):
    data = path.read_bytes()
    if sha256(data) != pin(digest):
        raise JobError("Local input SHA-256 mismatch")
    return data


@dataclass(frozen=True)
class Star:
    source_id: int
    ra: float
    dec: float


def shortlist(path, digest):
    table = pq.read_table(BytesIO(exact_bytes(path, digest)))
    if (set(table.column_names) != set(ROSTER_FIELDS) or len(table.column_names) != len(ROSTER_FIELDS)
            or table.schema.field("source_id").type != s.I
            or any(table.schema.field(key).type != s.F for key in ("ra", "dec"))):
        raise JobError("Short list must contain exactly int64 source_id and float64 ra and dec")
    stars = [Star(**row) for row in table.to_pylist()]
    ids = set()
    for star in stars:
        if s.source_id(star.source_id) in ids or not s.position(star.ra, star.dec):
            raise JobError("Invalid short list coordinates or duplicate source ID")
        ids.add(star.source_id)
    return tuple(stars)


def session(purpose="atlas_shortlist", atlas_run=None):
    client = egress.Session(purpose) if atlas_run is None else egress.Session(purpose, atlas_run=atlas_run)
    client.headers.clear()
    return client


def valid_mjd(start, end):
    return s.finite(start) and s.finite(end) and 0 < start < end


def retry_after(value, now):
    if not value:
        return 0
    if re.fullmatch(r"[0-9]{1,15}", value.strip()):
        return int(value)
    if value.strip().isascii() and value.strip().isdecimal():
        return math.inf
    try:
        stamp = parsedate_to_datetime(value)
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return max(0, (stamp - now).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return 0


def task_id(url):
    found = re.fullmatch(re.escape(QUEUE) + r"([1-9][0-9]{0,17})/", url) if isinstance(url, str) else None
    if not found:
        raise JobError("Unexpected ATLAS task URL")
    return int(found[1])


def result_url(url, task):
    if url != f"{RESULTS}job{task:05d}.txt":
        raise JobError("Unexpected ATLAS result URL")
    return url


def probe_result_url(url, task):
    # Observe alternate zero-padding, without following a foreign host, route or task.
    found = re.fullmatch(re.escape(RESULTS) + r"job([0-9]{1,18})\.txt", url) if isinstance(url, str) else None
    if not found or int(found[1]) != task:
        raise JobError("Unexpected ATLAS result URL")
    return url


def deletion_verified(statuses, *, allow_already_gone=False):
    allowed = DELETED + GONE if allow_already_gone else DELETED
    return (statuses.get("delete") in allowed
            and statuses.get("authenticated_get_after_delete") in GONE
            and statuses.get("unauthenticated_get_after_delete") in GONE)


@dataclass(frozen=True)
class VisibilityPolicy:
    require_private: bool
    delete_after_storage: bool


def visibility_policy(evidence, digest):
    """Authorize only the exact, owner-allowlisted record and a supported observed result path."""
    if not isinstance(evidence, bytes) or sha256(evidence) != digest:
        raise JobError("Live ATLAS requires an exact SHA-256-pinned visibility probe record")
    if not s.text(OWNER_APPROVED_VISIBILITY.get(digest)):
        raise JobError("The pinned ATLAS visibility probe has no recorded owner approval")
    try:
        record = json.loads(evidence)
        stamp = datetime.fromisoformat(record["observed_utc"])
        public = record["public_calibration"]
        statuses = record["http_status"]
        task = record["task"]
        if (encode(record) != evidence or type(record["version"]) is not int or record["version"] != 1
                or record["status"] != "COMPLETE" or record["service"] != ATLAS or stamp.utcoffset() is None
                or not s.position(public["ra"], public["dec"]) or not s.text(public["reference"])
                or not s.text(record["owner_probe_go"]) or not valid_mjd(*record["mjd"])
                or type(task) is not int or not 1 <= task < 10**18
                or not isinstance(statuses, dict)
                or set(statuses) != {"submit", "authenticated_get", "unauthenticated_get", "delete",
                                     "authenticated_get_after_delete", "unauthenticated_get_after_delete"}
                or any(type(code) is not int or not 100 <= code <= 599 for code in statuses.values())
                or statuses["submit"] != 201 or statuses["authenticated_get"] != 200):
            raise ValueError
        result_url(ATLAS + record["result_path"], task)
    except (ValueError, KeyError, TypeError, AttributeError, JobError):
        raise JobError("Invalid ATLAS visibility probe evidence or unsupported result path") from None
    private = statuses["unauthenticated_get"] in REFUSED
    delete = deletion_verified(statuses)
    if private or (statuses["unauthenticated_get"] == 200 and delete):
        return VisibilityPolicy(require_private=private, delete_after_storage=delete)
    raise JobError("ATLAS visibility probe did not show refused anonymous access or verified deletion")


class AtlasClient:
    def __init__(self, http, deadline, *, clock=None, sleep=None):
        self.http, self.deadline = http, deadline
        self.clock = time.monotonic if clock is None else clock
        self.sleep = time.sleep if sleep is None else sleep
        self._token = None
        self._throttle_until = None

    @property
    def throttle_until(self):
        return self._throttle_until

    def note_throttle(self, wait_seconds):
        until = self.clock() + wait_seconds if math.isfinite(wait_seconds) else math.inf
        if self._throttle_until is None or until > self._throttle_until:
            self._throttle_until = until

    def timeout(self):
        left = self.deadline - self.clock()
        if left <= 0:
            raise JobError("ATLAS run deadline reached")
        return min(20, left)

    def wait(self, seconds):
        if seconds >= self.deadline - self.clock():
            raise JobError("ATLAS wait exceeds run deadline")
        self.sleep(seconds)

    def load_secret(self):
        """Acquire the Google access token and then the ATLAS token in memory only."""
        if self._token is not None:
            return
        try:
            with self.http.get(METADATA + "/instance/service-accounts/default/token",
                               headers={"Metadata-Flavor": "Google"}, purpose="google_project", allow_redirects=False,
                               timeout=self.timeout()) as resp:
                if resp.status_code != 200 or resp.headers.get("Metadata-Flavor") != "Google":
                    raise ValueError
                access = resp.json()["access_token"]
                if not isinstance(access, str) or not re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", access):
                    raise ValueError
            with self.http.get(SECRET, headers={"Authorization": f"Bearer {access}"}, purpose="google_project",
                               allow_redirects=False, timeout=self.timeout()) as resp:
                if resp.status_code != 200:
                    raise ValueError
                token = base64.b64decode(resp.json()["payload"]["data"], validate=True).decode("ascii").rstrip("\r\n")
                if not re.fullmatch(r"[0-9a-f]{40}", token):
                    raise ValueError
                self._token = token
        except Exception:
            raise JobError("Could not load ATLAS credential via VM Secret Manager") from None

    def reject_secret(self, data):
        if self._token is not None and self._token.encode("ascii") in data.lower():
            raise JobError("ATLAS response contained credential material and was discarded")

    def _read_body(self, resp, expected):
        chunks = bytearray()
        if expected == "raw" and resp.headers.get("Content-Encoding", "identity").lower() != "identity":
            raise JobError("ATLAS result unexpectedly used content encoding")
        for chunk in resp.iter_content(64 * 1024):
            self.timeout()
            chunks.extend(chunk)
            if len(chunks) > MAX_BODY:
                raise JobError("ATLAS response exceeded the byte limit")
        body = bytes(chunks)
        self.reject_secret(body)
        if expected == "raw":
            etag = resp.headers.get("ETag")
            if etag and not re.fullmatch(r'(?:W/)?"[!-~]{1,200}"', etag):
                raise JobError("Unexpected ATLAS result ETag")
            self.reject_secret((etag or "").encode("ascii"))
            return body, etag
        value = json.loads(body)
        if not isinstance(value, dict):
            raise JobError("Unexpected ATLAS JSON response")
        return value

    def request(self, method, url, expected, *, payload=None, retry_throttle=True, observe=None,
                max_attempts=MAX_RETRY_ATTEMPTS):
        self.load_secret()
        backoff = POLL_SECONDS
        for attempt in range(max_attempts):
            wait = backoff
            try:
                timeout = self.timeout()
            except JobError:
                if method == "POST":
                    # The first POST has not started. Only an explicit 429 can reach a retry.
                    raise NotSubmitted(429 if attempt else None) from None
                raise
            try:
                # Never propagate untrusted exception messages, bodies, URL values or headers.
                self.http.cookies.clear()
                with self.http.request(method, url, headers={"Authorization": f"Token {self._token}",
                                       "Accept": "application/json" if expected != "raw" else "text/plain",
                                       "Accept-Encoding": "identity"}, data=payload, allow_redirects=False,
                                       stream=True, timeout=timeout) as resp:
                    status = resp.status_code
                    if observe is not None:
                        observe(status)
                    if status == (201 if method == "POST" else 200):
                        return self._read_body(resp, expected)
                    if status == 429:
                        wait = max(backoff, retry_after(resp.headers.get("Retry-After"), datetime.now(timezone.utc)))
                        self.note_throttle(wait)
                    if method == "POST" and status in NOT_QUEUED and (
                            status != 429 or not retry_throttle or attempt == max_attempts - 1):
                        raise NotSubmitted(status, retry_after_seconds=wait if status == 429 else None)
                    if status != 429 and (method == "POST" or status not in (500, 502, 503, 504)):
                        raise JobError(f"ATLAS {method} returned HTTP {status}")
            except JobError:
                raise
            except egress.RequestException:
                if method == "POST":
                    raise JobError("ATLAS submission outcome is unknown, no automatic resubmit") from None
            except Exception:
                raise JobError("Invalid ATLAS response or transport state") from None
            if attempt < max_attempts - 1:
                try:
                    self.wait(wait)
                except JobError:
                    if method == "POST" and status == 429:
                        raise NotSubmitted(429, retry_after_seconds=wait) from None
                    raise
                backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)
        raise JobError("ATLAS retry limit reached")

    def submit(self, star, mjd, *, retry_throttle=True, observe=None, max_attempts=MAX_RETRY_ATTEMPTS):
        data = self.request("POST", QUEUE, "json", payload=dict(ra=star.ra, dec=star.dec,
                            mjd_min=mjd[0], mjd_max=mjd[1]), retry_throttle=retry_throttle,
                            observe=observe, max_attempts=max_attempts)
        return task_id(data.get("url"))

    def poll_once(self, task):
        """Check one ATLAS task once without blocking; returns (state, value)."""
        self.load_secret()
        timeout = self.timeout()
        try:
            self.http.cookies.clear()
            with self.http.request("GET", f"{QUEUE}{task}/",
                    headers={"Authorization": f"Token {self._token}", "Accept": "application/json",
                             "Accept-Encoding": "identity"},
                    allow_redirects=False, stream=True, timeout=timeout) as resp:
                status = resp.status_code
                if status == 200:
                    value = self._read_body(resp, "json")
                    if value.get("finishtimestamp"):
                        if value.get("error_msg") or value.get("use_reduced") is not False:
                            return "failed", JobError("ATLAS task failed or did not confirm difference imaging")
                        return "ready", result_url(value.get("result_url"), task)
                    if "finishtimestamp" not in value:
                        raise JobError("Unexpected ATLAS task status")
                    return "pending", None
                if status == 429:
                    wait = max(POLL_INTERVAL_SECONDS,
                               retry_after(resp.headers.get("Retry-After"), datetime.now(timezone.utc)))
                    self.note_throttle(wait)
                    return "throttled", wait
                if status == 404:
                    return "not_found", status
                if status in (500, 502, 503, 504):
                    return "transient", status
                raise JobError(f"ATLAS GET returned HTTP {status}")
        except JobError:
            raise
        except egress.RequestException:
            return "transient", None
        except Exception:
            raise JobError("Invalid ATLAS response or transport state") from None

    def wait_for_result(self, task):
        delay = POLL_SECONDS
        while True:
            status = self.request("GET", f"{QUEUE}{task}/", "json")
            if status.get("finishtimestamp"):
                if status.get("error_msg") or status.get("use_reduced") is not False:
                    raise JobError("ATLAS task failed or did not confirm difference imaging")
                return status.get("result_url")
            if "finishtimestamp" not in status:
                raise JobError("Unexpected ATLAS task status")
            self.wait(delay)
            delay = min(delay * 2, MAX_BACKOFF_SECONDS)

    def download_result(self, task, link, *, require_private=False):
        link = result_url(link, task)
        raw, etag = self.request("GET", link, "raw")
        if require_private and self.status("GET", link, authenticated=False) not in REFUSED:
            raise JobError("ATLAS result no longer refuses anonymous access, stop and reconcile")
        return raw, dict(source_url=link, retrieved_utc=datetime.now(timezone.utc).isoformat(),
                         etag=etag or "", sha256=sha256(raw))

    def finish(self, task, *, require_private=False):
        return self.download_result(task, self.wait_for_result(task), require_private=require_private)

    def status(self, method, url, *, authenticated):
        """One status-only observation, never following redirects or consuming the body."""
        headers = {"Accept-Encoding": "identity", "Accept": "text/plain" if method == "GET" else "application/json"}
        if authenticated:
            self.load_secret()
            headers["Authorization"] = f"Token {self._token}"
        try:
            self.http.cookies.clear()
            with self.http.request(method, url, headers=headers, allow_redirects=False,
                                   stream=True, timeout=self.timeout()) as resp:
                return resp.status_code
        except JobError:
            raise
        except Exception:
            raise JobError("Could not observe ATLAS response status") from None

    def _delete_with_retry(self, url, *, retry_throttle=True, max_attempts=MAX_RETRY_ATTEMPTS):
        backoff = POLL_SECONDS
        attempts = max_attempts if retry_throttle else 1
        for attempt in range(attempts):
            self.load_secret()
            headers = {"Accept-Encoding": "identity", "Accept": "application/json",
                       "Authorization": f"Token {self._token}"}
            try:
                self.http.cookies.clear()
                with self.http.request("DELETE", url, headers=headers, allow_redirects=False,
                                       stream=True, timeout=self.timeout()) as resp:
                    code = resp.status_code
                    if code != 429 or not retry_throttle:
                        return code
                    ra = retry_after(resp.headers.get("Retry-After"), datetime.now(timezone.utc))
                    wait = max(backoff, ra)
            except JobError:
                raise
            except Exception:
                raise JobError("Could not observe ATLAS response status") from None
            self.note_throttle(wait)
            if attempt == attempts - 1:
                return 429
            self.wait(wait)
            backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)
        return 429

    def delete_task(self, task, *, retry_throttle=True):
        return self._delete_with_retry(f"{QUEUE}{task}/", retry_throttle=retry_throttle)

    def delete_result(self, task, link, statuses, *, retry_throttle=True):
        statuses["delete"] = self.delete_task(task, retry_throttle=retry_throttle)
        statuses["authenticated_get_after_delete"] = self.status("GET", link, authenticated=True)
        statuses["unauthenticated_get_after_delete"] = self.status("GET", link, authenticated=False)


class Bucket:
    """Create-only GCS objects using the VM service account, not local ADC."""

    def __init__(self):
        from google.api_core.exceptions import NotFound, PreconditionFailed
        from google.auth.compute_engine import Credentials
        from google.cloud import storage

        self.not_found, self.conflict = NotFound, PreconditionFailed
        self.bucket = storage.Client(project=PROJECT, credentials=Credentials(
            scopes=("https://www.googleapis.com/auth/cloud-platform",))).bucket(BUCKET.removeprefix("gs://"))

    def read(self, key):
        blob = self.bucket.blob(key)
        try:
            blob.reload(timeout=20, retry=None)
        except self.not_found:
            return None
        return (blob.download_as_bytes(raw_download=True, if_generation_match=blob.generation, timeout=30, retry=None),
                blob.metadata or {})

    def create(self, key, data, metadata=None):
        blob = self.bucket.blob(key)
        blob.metadata = metadata
        try:
            blob.upload_from_string(data, if_generation_match=0, timeout=30, retry=None)
        except self.conflict:
            return False
        return True

    def download(self, uri, path):
        found = self.read(uri.removeprefix(f"{BUCKET}/"))
        if found is None:
            raise JobError("Missing pinned bucket input")
        path.write_bytes(found[0])


def immutable(store, key, data):
    if not store.create(key, data) and store.read(key) != (data, {}):
        raise JobError("Existing create-only object conflicts with this run")
    return sha256(data)


def parquet(table):
    with BytesIO() as sink:
        pq.write_table(table, sink)
        return sink.getvalue()


def context(path, digest, store, stars, scratch):
    # Read a local copy of the exact verified bytes, avoiding a check/use race.
    pin_path = scratch / "context.json"
    pin_path.write_bytes(exact_bytes(path, digest))
    data = read_json(pin_path)
    required = {"events", "gaia_fields", "gaia_fields_receipt"}
    if not isinstance(data, dict) or not required <= data.keys() <= required | {"bands_by_source"}:
        raise JobError("Invalid pinned ATLAS context keys")
    positions = {star.source_id: (star.ra, star.dec) for star in stars}
    assets = {k: Asset.parse(data[k]) for k in ("events", "gaia_fields", "gaia_fields_receipt")}
    paths = {k: stage(store, asset.uri, asset.sha256, scratch / k) for k, asset in assets.items()}
    events = pq.read_table(paths["events"], filters=[("source_id", "in", sorted(positions))])
    grouped = defaultdict(list)
    for event in run.select_targets(events, run.Shard(0, 1)):
        if (event.ra, event.dec) != positions[event.source_id]:
            raise JobError("Pinned events and short list have different positions")
        grouped[event.source_id].append(event)
    if set(grouped) != set(positions):
        raise JobError("At least one shortlisted source has no pinned Gaia event")
    cones = catalogue_fields(paths["gaia_fields"], paths["gaia_fields_receipt"], positions)
    if any((cone.target["ra"], cone.target["dec"]) != positions[sid] for sid, cone in cones.items()):
        raise JobError("Pinned GaiaSource field centres and short list have different positions")
    calibrations = {}
    for key, bands in data.get("bands_by_source", {}).items():
        if not re.fullmatch(r"[1-9][0-9]{0,18}", key) or int(key) not in positions or set(bands) - set(BANDS):
            raise JobError("Invalid source or band in pinned ATLAS context")
        calibrations[int(key)] = {band: Calibration(**values) for band, values in bands.items()}
    return grouped, cones, calibrations, [(key, asset.provenance()) for key, asset in assets.items()]


def products(raw, meta, raw_uri, star, mjd, inputs):
    events, cones, calibrations, origins = inputs
    targets = events[star.source_id]
    origin = dict(object_path=raw_uri, checksum=f"sha256:{meta['sha256']}",
                  retrieved_utc=datetime.fromisoformat(meta["retrieved_utc"]))
    field = cones.get(star.source_id)
    curve, coverage, native, summary = normalize(raw, source_id=star.source_id, ra=star.ra, dec=star.dec,
        mjd_range=mjd, marked_times=[t for event in targets for t in event.marked_times_gaia],
        calibrations=calibrations.get(star.source_id, {}), origin=origin, field=field)
    rows = curve.select([name for name, _ in s.PROVENANCE_FIELDS]).to_pylist()
    provenance = pa.Table.from_pylist([
        row for event in targets for row in run.measurement_provenance(
            dict(source_id=star.source_id, event_id=event.event_id, survey=SURVEY), origins, rows)
    ], schema=run.PROVENANCE)
    return {"curves.parquet": parquet(curve), "coverage.parquet": parquet(coverage),
            "native_epochs.parquet": parquet(native),
            "band_evidence.json": encode(dict(scope="DESCRIPTIVE_ONLY", bands=summary)),
            "provenance.parquet": parquet(provenance)}


def begin_intent(store, client, target, ordinal):
    if store.read(f"{target}/intent.json") is not None:
        raise JobError("Unresolved legacy ATLAS submission intent, reconcile before resuming")
    intent = encode({"ordinal": ordinal})
    attempt = 0
    valid_markers = {encode({"http_status": status}) for status in NOT_QUEUED}
    valid_markers.add(encode({"reason": DEADLINE_BEFORE_POST}))
    while True:
        key = f"{target}/intent-{attempt:03d}"
        existing = store.read(f"{key}.json")
        if existing is None:
            break
        marker = store.read(f"{key}.not_submitted.json")
        if existing != (intent, {}) or marker is None or marker[1] != {} or marker[0] not in valid_markers:
            raise JobError("Unresolved ATLAS submission intent, reconcile before resuming")
        attempt += 1
    client.load_secret()  # A pre-POST credential failure must not leave an intent.
    client.timeout()
    if not store.create(f"{key}.json", intent):
        raise JobError("Unresolved ATLAS submission intent, reconcile before resuming")
    return f"{key}.not_submitted.json"


def stored_task(pending):
    task = json.loads(pending[0])["task"]
    if type(task) is not int or not 1 <= task < 10**18:
        raise JobError("Invalid private ATLAS task checkpoint")
    return task


# INVARIANT: a terminal marker and a DELETE of an unstored task require an ATLAS-reported end
# (poll_once state "failed"). DELETE is otherwise allowed only after the SHA-verified raw is
# stored (clean_result) and in visibility_probe.
TERMINAL_REASONS = frozenset({"atlas_task_failed"})


def _parse_terminal_marker(raw_obj, target, expected_task, *, with_delete_status):
    try:
        if raw_obj[1] != {}:
            raise ValueError
        data = json.loads(raw_obj[0])
        allowed = {"status", "task", "reason", "recorded_utc"}
        if with_delete_status:
            allowed.add("delete_http_status")
        if (not isinstance(data, dict) or encode(data) != raw_obj[0] or set(data) != allowed
                or data["status"] != "MISSING" or type(data["task"]) is not int or data["task"] != expected_task
                or data["reason"] not in TERMINAL_REASONS
                or datetime.fromisoformat(data["recorded_utc"]).utcoffset() is None):
            raise ValueError
        if with_delete_status:
            code = data["delete_http_status"]
            if code is not None and (type(code) is not int or not 100 <= code <= 599):
                raise ValueError
        return data
    except (ValueError, KeyError, TypeError, AttributeError):
        raise JobError(f"Invalid ATLAS terminal marker for {target} task {expected_task}") from None


def _delete_resolved(code):
    return type(code) is int and (200 <= code <= 299 or code == 404)


# technical: cap on create-only cancelled-<task>-<n>.json resume retry markers; each resume writes at most
# one marker, so 1000 prevents unbounded GCS reads on corrupt buckets and cannot change any photometric result.
MAX_CANCEL_MARKERS = 1000


def _cancelled_markers(store, target, task):
    markers = []
    first = store.read(f"{target}/cancelled-{task}.json")
    if first is not None:
        markers.append(_parse_terminal_marker(first, target, task, with_delete_status=True))
    for n in range(1, MAX_CANCEL_MARKERS + 1):
        extra = store.read(f"{target}/cancelled-{task}-{n}.json")
        if extra is None:
            return markers, n
        markers.append(_parse_terminal_marker(extra, target, task, with_delete_status=True))
    raise JobError(f"Too many ATLAS terminal markers for {target} task {task}")


def terminal_marker(store, target, task):
    """Return validated terminal marker matching (target, task), or None if absent; fail closed on corruption."""
    failed_obj = store.read(f"{target}/failed.json")
    failed = (_parse_terminal_marker(failed_obj, target, task, with_delete_status=False)
              if failed_obj is not None else None)
    cancelled, _ = _cancelled_markers(store, target, task)
    if failed is None and not cancelled:
        return None
    reasons = {m["reason"] for m in ([failed] if failed is not None else []) + cancelled}
    if len(reasons) != 1:
        raise JobError(f"Conflicting ATLAS terminal markers for {target} task {task}")
    for marker in reversed(cancelled):
        if _delete_resolved(marker["delete_http_status"]):
            return marker
    return cancelled[-1] if cancelled else failed


def clean_result(store, client, target, task, meta):
    link = result_url(meta.get("source_url"), task)
    key = f"{target}/deleted.json"
    checkpoint = store.read(key)
    if checkpoint is None:
        statuses = {}
        client.delete_result(task, link, statuses)
    else:
        saved = json.loads(checkpoint[0])
        if saved["task"] != task or saved["raw_sha256"] != meta["sha256"]:
            raise JobError("ATLAS deletion checkpoint conflicts with the downloaded result")
        statuses = saved["http_status"]
    if not deletion_verified(statuses, allow_already_gone=True):
        raise JobError("ATLAS result deletion could not be verified, stop and reconcile")
    immutable(store, key, encode(dict(task=task, raw_sha256=meta["sha256"], http_status=statuses)))


@dataclass
class _InFlight:
    ordinal: int
    star: Star
    target: str
    task: int
    poll_errors: int = 0
    submitted_at: float | None = None


def _next_post_time(last_post_at, post_spacing, post_pause_until):
    ready = None if last_post_at is None else last_post_at + post_spacing
    if post_pause_until is not None and (ready is None or post_pause_until > ready):
        ready = post_pause_until
    return ready


def _finalize_target(store, client, star, target, task, raw, meta, mjd, run_digest, inputs, policy):
    raw_key, receipt_key = f"{target}/raw.txt", f"{target}/complete.json"
    if meta.get("sha256") != sha256(raw):
        raise JobError("Raw photometry SHA-256 mismatch")
    if policy.delete_after_storage:
        clean_result(store, client, target, task, meta)
    outputs = products(raw, meta, f"{BUCKET}/{raw_key}", star, mjd, inputs)
    manifest = {name: immutable(store, f"{target}/{name}", data) for name, data in outputs.items()}
    immutable(store, receipt_key, encode(dict(status="COMPLETE", run_sha256=run_digest,
                                             raw=meta, outputs=manifest)))


def _download_and_complete(store, client, slot, link, mjd, run_digest, inputs, policy):
    raw_key = f"{slot.target}/raw.txt"
    raw, meta = client.download_result(slot.task, link, require_private=policy.require_private)
    created = store.create(raw_key, raw, meta)
    if not created or policy.delete_after_storage:
        raw_object = store.read(raw_key)
        if raw_object is None or sha256(raw_object[0]) != meta["sha256"]:
            raise JobError("Stored raw photometry SHA-256 differs from the downloaded response")
        raw, meta = raw_object
    _finalize_target(store, client, slot.star, slot.target, slot.task, raw, meta,
                     mjd, run_digest, inputs, policy)


def collect(store, client, stars, prefix, identity, cap, inputs, *, visibility_record=None,
            max_in_flight=MAX_IN_FLIGHT, post_spacing=POST_SPACING_SECONDS,
            poll_interval=POLL_INTERVAL_SECONDS, drain_margin=DRAIN_MARGIN_SECONDS,
            status_out=None):
    """Bounded-window pipelined ATLAS collector on one VM. Receipts are written last."""
    if type(max_in_flight) is not int or not 1 <= max_in_flight <= MAX_IN_FLIGHT:
        raise JobError("ATLAS window size must be an integer between 1 and MAX_IN_FLIGHT")
    if (not s.finite(post_spacing) or post_spacing < 0 or not s.finite(poll_interval)
            or poll_interval < 0 or not s.finite(drain_margin) or drain_margin < 0):
        raise JobError("ATLAS pacing and drain limits must be finite and non-negative")
    policy = visibility_policy(visibility_record, identity.get("visibility_probe_sha256"))
    run_digest = immutable(store, f"{prefix}/run.json", encode(identity))
    effective_window = 1 if policy.require_private else max_in_flight
    mjd = tuple(identity["mjd"])
    in_flight, retry_queue, missing_targets = [], deque(), {}
    next_idx = finished = unsubmitted_at_drain = 0
    last_post_at = post_pause_until = next_poll_at = pending_post = deferred_error = None
    poll_backoff = poll_interval
    max_observed_duration = 0.0
    stop_submitting = stopped_by_deadline = False

    def sync_throttle():
        nonlocal post_pause_until
        t = client.throttle_until
        if t is not None and (post_pause_until is None or t > post_pause_until):
            post_pause_until = t

    def record_error(exc):
        nonlocal deferred_error, stop_submitting, pending_post
        if deferred_error is None:
            deferred_error = exc
        stop_submitting = True
        pending_post = None
        retry_queue.clear()

    def record_cancel(target, task, reason, key, *, retry_throttle):
        if reason not in TERMINAL_REASONS:
            raise JobError("Invalid ATLAS terminal marker reason")
        delete_status = None
        try:
            delete_status = client.delete_task(task, retry_throttle=retry_throttle)
        except Exception:
            delete_status = None
        finally:
            sync_throttle()
        cancel_body = encode(dict(
            status="MISSING", task=task, reason=reason,
            delete_http_status=delete_status,
            recorded_utc=datetime.now(timezone.utc).isoformat(),
        ))
        try:
            immutable(store, key, cancel_body)
        except (JobError, OSError) as exc:
            record_error(exc)

    def terminate_task(slot, reason):
        if reason not in TERMINAL_REASONS:
            raise JobError("Invalid ATLAS terminal marker reason")
        marker_body = encode(dict(
            status="MISSING", task=slot.task, reason=reason,
            recorded_utc=datetime.now(timezone.utc).isoformat(),
        ))
        try:
            immutable(store, f"{slot.target}/failed.json", marker_body)
        except (JobError, OSError) as exc:
            record_error(exc)
            return
        missing_targets[slot.target] = reason
        if policy.delete_after_storage:
            record_cancel(slot.target, slot.task, reason, f"{slot.target}/cancelled-{slot.task}.json",
                          retry_throttle=True)

    def current_drain_margin(now):
        if drain_margin == 0:
            return 0.0
        in_flight_age = max(
            (max(0.0, now - slot.submitted_at) for slot in in_flight if slot.submitted_at is not None),
            default=0.0,
        )
        return max(drain_margin, DRAIN_ADAPTIVE_MULTIPLIER * max(max_observed_duration, in_flight_age))

    def finish_result():
        if deferred_error is not None:
            raise deferred_error
        if status_out is not None:
            rem = min(max(0, cap - finished), unsubmitted_at_drain) if stopped_by_deadline else 0
            status_out.clear()
            status_out.update(finished=finished, stopped_by_deadline=stopped_by_deadline, remaining=rem)
            if missing_targets:
                status_out["missing"] = dict(missing_targets)
        return finished

    def advance_candidate():
        nonlocal next_idx, finished
        while next_idx < len(stars) and finished + len(in_flight) < cap:
            i, star = next_idx, stars[next_idx]
            next_idx += 1
            # The bucket checkpoint has no Gaia ID, name or input coordinate. The VM resolves this
            # ordinal from the exact pinned roster. No checkpoint data is used as ATLAS request data.
            target = f"{prefix}/targets/{i:06d}"
            receipt_key, raw_key = f"{target}/complete.json", f"{target}/raw.txt"
            receipt = store.read(receipt_key)
            if receipt is not None:
                completed = json.loads(receipt[0])
                if (completed.get("status") != "COMPLETE" or completed.get("run_sha256") != run_digest
                        or set(completed.get("outputs", {})) != PRODUCTS):
                    raise JobError("Existing ATLAS receipt does not match the pinned run")
                for digest in (*completed["outputs"].values(), completed["raw"]["sha256"]):
                    pin(digest)
                continue
            client.timeout()
            raw_object = store.read(raw_key)
            pending_key = f"{target}/submitted.json"
            pending = store.read(pending_key) if raw_object is None or policy.delete_after_storage else None
            if raw_object is not None:
                if store.read(f"{target}/failed.json") is not None:
                    raise JobError(f"ATLAS target {target} has both raw.txt and failed.json")
                raw, meta = raw_object
                if policy.delete_after_storage:
                    if pending is None:
                        raise JobError("Missing ATLAS task checkpoint for staged raw photometry")
                    task = stored_task(pending)
                else:
                    task = None
                _finalize_target(store, client, star, target, task, raw, meta, mjd, run_digest, inputs, policy)
                finished += 1
                continue
            if pending is not None:
                task = stored_task(pending)
                marker = terminal_marker(store, target, task)
                if marker is not None:
                    if (policy.delete_after_storage and marker["reason"] in TERMINAL_REASONS
                            and store.read(f"{target}/failed.json") is not None):
                        cancelled, next_n = _cancelled_markers(store, target, task)
                        if not any(_delete_resolved(m["delete_http_status"]) for m in cancelled):
                            record_cancel(target, task, marker["reason"],
                                          f"{target}/cancelled-{task}-{next_n}.json", retry_throttle=False)
                    missing_targets[target] = marker["reason"]
                    if stop_submitting:
                        return None
                    continue
                in_flight.append(_InFlight(i, star, target, task))
                return "resumed"
            if store.read(f"{target}/failed.json") is not None:
                raise JobError(f"ATLAS terminal marker exists without submitted.json for {target}")
            return ("post", i, star, target, 0)
        return None

    def poll_and_drain():
        nonlocal finished, poll_backoff, next_poll_at, max_observed_duration
        any_completed = any_throttled = any_transient = False
        throttled_wait = 0.0
        remaining = []
        idx = 0
        while idx < len(in_flight):
            slot = in_flight[idx]
            idx += 1
            try:
                state, value = client.poll_once(slot.task)
            except Exception as exc:
                sync_throttle()
                record_error(exc)
                continue
            sync_throttle()
            if state == "ready":
                slot.poll_errors = 0
                try:
                    _download_and_complete(store, client, slot, value, mjd, run_digest, inputs, policy)
                except Exception as exc:
                    sync_throttle()
                    record_error(exc)
                    continue
                sync_throttle()
                if slot.submitted_at is not None:
                    elapsed = max(0.0, client.clock() - slot.submitted_at)
                    if elapsed > max_observed_duration:
                        max_observed_duration = elapsed
                finished += 1
                any_completed = True
            elif state == "failed":
                terminate_task(slot, "atlas_task_failed")
                record_error(value)
            elif state == "not_found":
                try:
                    marker = terminal_marker(store, slot.target, slot.task)
                except (JobError, OSError) as exc:
                    record_error(exc)
                    continue
                if marker is not None:
                    missing_targets[slot.target] = marker["reason"]
                    any_completed = True
                else:
                    record_error(JobError(
                        f"ATLAS GET returned HTTP 404 without terminal marker for {slot.target} task {slot.task}"
                    ))
            elif state == "pending":
                slot.poll_errors = 0
                remaining.append(slot)
            elif state == "throttled":
                any_throttled = True
                throttled_wait = max(throttled_wait, value)
                remaining.append(slot)
                remaining.extend(in_flight[idx:])
                break
            elif state == "transient":
                slot.poll_errors += 1
                if slot.poll_errors >= MAX_RETRY_ATTEMPTS:
                    record_error(JobError("ATLAS retry limit reached"))
                else:
                    any_transient = True
                    remaining.append(slot)
        in_flight[:] = remaining
        now = client.clock()
        if any_throttled:
            poll_backoff = min(max(poll_backoff * 2, throttled_wait), max(MAX_BACKOFF_SECONDS, throttled_wait))
            next_poll_at = now + throttled_wait
        elif any_transient and not any_completed:
            wait_s = poll_backoff
            poll_backoff = min(max(poll_backoff * 2, POLL_SECONDS), MAX_BACKOFF_SECONDS)
            next_poll_at = now + wait_s
        else:
            poll_backoff = poll_interval
            next_poll_at = now + poll_interval

    while True:
        if pending_post is None and not stop_submitting and finished + len(in_flight) < cap and len(in_flight) < effective_window:
            if retry_queue:
                pending_post = retry_queue.popleft()
            else:
                try:
                    nxt = advance_candidate()
                except (JobError, OSError) as exc:
                    if in_flight:
                        record_error(exc)
                        continue
                    raise
                if nxt == "resumed":
                    continue
                if nxt is None:
                    stop_submitting = True
                else:
                    pending_post = nxt[1:]
        if not in_flight and (stop_submitting or pending_post is None or finished >= cap):
            return finish_result()
        sync_throttle()
        now = client.clock()
        can_post = (pending_post is not None and not stop_submitting
                    and len(in_flight) < effective_window and finished + len(in_flight) < cap)
        t_post = None
        if can_post:
            ready = _next_post_time(last_post_at, post_spacing, post_pause_until)
            t_post = now if ready is None else max(now, ready)
            if client.deadline - t_post <= current_drain_margin(now):
                unsubmitted_at_drain = 1 + len(retry_queue) + (len(stars) - next_idx)
                stopped_by_deadline = True
                pending_post = None
                retry_queue.clear()
                stop_submitting = True
                can_post = False
                t_post = None
                if not in_flight:
                    return finish_result()
        t_poll = None
        if in_flight:
            t_poll = now if next_poll_at is None else max(now, next_poll_at)
        if t_poll is not None and t_poll <= now:
            poll_and_drain()
            continue
        if can_post and t_post <= now:
            ordinal, star, target, throttle_attempts = pending_post
            pending_post = None
            try:
                marker = begin_intent(store, client, target, ordinal)
            except (JobError, OSError) as exc:
                if in_flight:
                    record_error(exc)
                    continue
                raise
            try:
                task = client.submit(star, mjd, retry_throttle=not in_flight,
                                     max_attempts=MAX_RETRY_ATTEMPTS - throttle_attempts)
            except NotSubmitted as exc:
                sync_throttle()
                try:
                    immutable(store, marker, encode(exc.marker))
                except (JobError, OSError) as write_exc:
                    if in_flight:
                        record_error(write_exc)
                        continue
                    raise
                if in_flight:
                    if exc.status == 429 and throttle_attempts + 1 < MAX_RETRY_ATTEMPTS:
                        retry_queue.appendleft((ordinal, star, target, throttle_attempts + 1))
                    else:
                        record_error(exc)
                    continue
                raise
            except JobError as exc:
                sync_throttle()
                if in_flight:
                    record_error(exc)
                    continue
                raise
            try:
                immutable(store, f"{target}/submitted.json", encode({"task": task}))
            except (JobError, OSError) as write_exc:
                if in_flight:
                    record_error(write_exc)
                    continue
                raise
            posted_at = client.clock()
            in_flight.append(_InFlight(ordinal, star, target, task, submitted_at=posted_at))
            last_post_at = posted_at
            if next_poll_at is None and len(in_flight) < effective_window and finished + len(in_flight) < cap and (next_idx < len(stars) or retry_queue):
                next_poll_at = last_post_at + poll_interval
            continue
        candidates = [t for t in (t_poll, t_post) if t is not None]
        if not candidates:
            continue
        t_next = min(candidates)
        before = client.clock()
        try:
            client.wait(t_next - before)
        except JobError as exc:
            raise (deferred_error if deferred_error is not None else exc)
        if client.clock() <= before:
            if t_poll is not None and t_next == t_poll:
                next_poll_at = before
            if t_post is not None and t_next == t_post:
                last_post_at = None
                if post_pause_until is not None and post_pause_until <= t_next:
                    post_pause_until = None


def one_vm():
    return sys.platform == "linux" and not {"SHARD_COUNT", "SHARD_INDEX"}.intersection(os.environ)


def require_owner_vm(http):
    # Confirm we are on the owner project's VM before touching the bucket or the ATLAS secret.
    with http.get(METADATA + "/project/project-id", headers={"Metadata-Flavor": "Google"}, purpose="google_project",
                  allow_redirects=False, timeout=3) as response:
        if (response.status_code != 200 or response.headers.get("Metadata-Flavor") != "Google"
                or response.content != PROJECT.encode("ascii")):
            raise JobError("Live ATLAS requires the owner project VM metadata")


def visibility_probe(argv):
    parser = argparse.ArgumentParser(prog="atlas_job visibility-probe",
        description="Owner-authorized visibility check on one public, non-candidate calibration coordinate")
    parser.add_argument("--ra", type=float, required=True)
    parser.add_argument("--dec", type=float, required=True)
    parser.add_argument("--public-calibration-reference", required=True)
    parser.add_argument("--owner-probe-go", required=True, help="Reference to the owner's written go for this probe")
    parser.add_argument("--mjd-min", type=float, required=True)
    parser.add_argument("--mjd-max", type=float, required=True)
    parser.add_argument("--max-seconds", type=int, default=2400)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if (not one_vm() or not s.position(args.ra, args.dec) or not valid_mjd(args.mjd_min, args.mjd_max)
            or args.max_seconds < 1 or not s.text(args.owner_probe_go) or not s.text(args.public_calibration_reference)):
        raise JobError("ATLAS visibility probe requires one VM, a public calibration coordinate, owner go and valid limits")
    egress.require_owner_go("atlas_visibility_probe")
    mjd = (args.mjd_min, args.mjd_max)
    statuses = {}
    record = dict(version=1, status="INCOMPLETE", service=ATLAS, observed_utc=datetime.now(timezone.utc).isoformat(),
                  public_calibration=dict(ra=args.ra, dec=args.dec, reference=args.public_calibration_reference),
                  owner_probe_go=args.owner_probe_go, mjd=list(mjd), http_status=statuses)
    # Reserve the output before submitting and retain partial observations on failure.
    with args.output.open("xb") as output:
        try:
            with session("atlas_visibility_probe") as http:
                require_owner_vm(http)
                client = AtlasClient(http, time.monotonic() + args.max_seconds)
                task = client.submit(args, mjd, retry_throttle=False, observe=lambda code: statuses.update(submit=code))
                record["task"] = task
                link = probe_result_url(client.wait_for_result(task), task)
                record["result_path"] = link.removeprefix(ATLAS)
                raw, _ = client.request("GET", link, "raw", observe=lambda code: statuses.update(authenticated_get=code))
                statuses["unauthenticated_get"] = client.status("GET", link, authenticated=False)
                client.delete_result(task, link, statuses, retry_throttle=False)
                # HTTP 200 must have delivered an actual ATLAS result rather than an HTML/login body.
                for _ in native_rows(raw):
                    pass
                record["status"] = "COMPLETE"
        finally:
            output.write(encode(record))
    print("ATLAS visibility probe record written. Candidate use requires separate owner approval.")
    return 0


def main(argv=None):
    argv = sys.argv[1:] if argv is None else list(argv)
    try:
        if argv[:1] == ["visibility-probe"]:
            return visibility_probe(argv[1:])
        return candidate_main(argv)
    except RuleGateError as exc:
        print(f"atlas: {exc}", file=sys.stderr)
        return 2
    except JobError as exc:
        print(f"atlas: {exc}", file=sys.stderr)
    except Exception:
        print("atlas: invalid input, analysis failure or unavailable cloud operation (details redacted)", file=sys.stderr)
    return 1


def validate_vm_max_run(vm_max_run_seconds, max_seconds, *, drain_margin=DRAIN_MARGIN_SECONDS):
    """Fail closed unless VM --max-run-duration exceeds --max-seconds plus drain margin."""
    if type(vm_max_run_seconds) is not int or vm_max_run_seconds < 1:
        raise JobError("VM max-run-duration must be a positive integer number of seconds")
    if not s.finite(max_seconds) or max_seconds < 1 or not s.finite(drain_margin) or drain_margin < 0:
        raise JobError("ATLAS max-seconds and drain margin must be finite and valid")
    required = max_seconds + drain_margin
    if vm_max_run_seconds <= required:
        raise JobError(
            f"VM --max-run-duration ({vm_max_run_seconds}s) must exceed --max-seconds + drain margin ({int(required)}s)"
        )
    return vm_max_run_seconds


def _resolve_vm_max_run(cli_value):
    env_raw = os.environ.get(VM_MAX_RUN_ENV)
    env_value = None
    if env_raw is not None:
        if not re.fullmatch(r"[1-9][0-9]{0,9}", env_raw.strip()):
            raise JobError(f"Invalid {VM_MAX_RUN_ENV} value")
        env_value = int(env_raw.strip())
    if cli_value is not None and env_value is not None and cli_value != env_value:
        raise JobError(f"--vm-max-run-seconds disagrees with {VM_MAX_RUN_ENV}")
    return cli_value if cli_value is not None else env_value


def candidate_main(argv):
    parser = argparse.ArgumentParser(description=__doc__,
        epilog="Use 'visibility-probe --help' for the separate owner-authorized calibration command.")
    parser.add_argument("--short-list", type=Path, required=True)
    parser.add_argument("--short-list-sha256", required=True)
    parser.add_argument("--mjd-min", type=float, required=True)
    parser.add_argument("--mjd-max", type=float, required=True)
    parser.add_argument("--max-targets", type=int, required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--run")
    parser.add_argument("--context", type=Path)
    parser.add_argument("--context-sha256")
    parser.add_argument("--visibility-probe-record", type=Path)
    parser.add_argument("--visibility-probe-sha256")
    parser.add_argument("--reviewed-code-sha", help="Optional cross-check of the independently verified VM commit")
    parser.add_argument("--max-seconds", type=int, default=DEFAULT_MAX_SECONDS)
    parser.add_argument("--max-in-flight", type=int, default=MAX_IN_FLIGHT)
    parser.add_argument("--vm-max-run-seconds", type=int, default=None,
                        help="Self-deleting VM --max-run-duration in seconds (must exceed --max-seconds + drain)")
    args = parser.parse_args(argv)
    if (not valid_mjd(args.mjd_min, args.mjd_max) or args.max_targets < 1 or args.max_seconds < 1
            or not 1 <= args.max_in_flight <= MAX_IN_FLIGHT):
        raise JobError("Use a finite increasing positive MJD range and valid run and window limits")
    if args.dry_run:
        stars = shortlist(args.short_list, args.short_list_sha256)
        print(f"Planned ATLAS target requests (upper bound, before remote receipts): {min(len(stars), args.max_targets)}")
        return 0
    if args.max_seconds <= DRAIN_MARGIN_SECONDS:
        raise JobError("Live ATLAS --max-seconds must exceed the pre-deadline drain margin")
    vm_max_run = _resolve_vm_max_run(args.vm_max_run_seconds)
    if vm_max_run is not None:
        validate_vm_max_run(vm_max_run, args.max_seconds, drain_margin=DRAIN_MARGIN_SECONDS)
    elif os.environ.get("GAIA_VM_WORKER") == "1":
        raise JobError(
            f"Live ATLAS on a VM requires --vm-max-run-seconds or {VM_MAX_RUN_ENV} "
            "exceeding --max-seconds plus drain margin"
        )
    if (not one_vm() or not args.run or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", args.run)
            or not args.context or not args.context_sha256):
        raise JobError("Live ATLAS requires one launcher VM, reviewed code SHA, run and pinned context")
    try:
        if config.ARCHIVAL_RULE.get("status") != match.OWNER_APPROVED or not match.validate_rule(config.ARCHIVAL_RULE):
            raise ValueError("Live ATLAS is disabled until ARCHIVAL_RULE is OWNER_APPROVED")
    except ValueError as exc:
        raise RuleGateError(str(exc)) from None
    if not args.visibility_probe_record or not args.visibility_probe_sha256:
        raise JobError("Live ATLAS requires an owner-approved, pinned visibility probe record")
    try:
        evidence = args.visibility_probe_record.read_bytes()
    except OSError:
        raise JobError("Could not read the pinned ATLAS visibility probe record") from None
    visibility_policy(evidence, args.visibility_probe_sha256)
    approval = egress.scoped_approval("atlas_shortlist")
    egress.verify_att_export_receipt(approval)
    reviewed = egress.verify_reviewed_code(approval, "ATLAS_APPROVAL")
    if (args.reviewed_code_sha not in (None, reviewed) or args.short_list_sha256 != approval["sha256"]
            or args.visibility_probe_sha256 != approval["visibility_sha256"]
            or [args.mjd_min, args.mjd_max] != approval["mjd"]):
        raise JobError("ATLAS run differs from the committed shortlist approval")
    stars = shortlist(args.short_list, args.short_list_sha256)
    identity = dict(version=3, code_sha=reviewed, roster_sha256=args.short_list_sha256,
                    context_sha256=pin(args.context_sha256), mjd=[args.mjd_min, args.mjd_max],
                    rule_sha256=match.rule_digest(config.ARCHIVAL_RULE),
                    visibility_probe_sha256=args.visibility_probe_sha256)
    deadline = time.monotonic() + args.max_seconds
    status = {}
    with fetch_routed.private_workspace(prefix="atlas-") as temp, session("atlas_shortlist", args.run) as http:
        require_owner_vm(http)
        store = Bucket()
        inputs = context(args.context, args.context_sha256, store, stars, Path(temp))
        done = collect(store, AtlasClient(http, deadline), stars, f"{ROOT}/{args.run}", identity,
                       args.max_targets, inputs, visibility_record=evidence,
                       max_in_flight=args.max_in_flight, status_out=status)
    print(f"New ATLAS target receipts: {done}")
    if status.get("missing"):
        print(f"ATLAS_MISSING targets={len(status['missing'])}")
    if status.get("stopped_by_deadline"):
        print(f"ATLAS_DRAIN_STOP remaining={status['remaining']}")
        return EXIT_DRAIN_STOP
    return 0
