"""Screen marked DR4 transits against MPCORB, Horizons and the ESA SSO join.

Integrate massless particles in barycentric ICRF, in AU and TDB days. An
eighth-order explicit Stormer formula integrates acceleration directly, with
DOP853 starting values and cubic interpolation for the light-time solve.
Steps are limited by the osculating perihelion dynamical time. Encounter
checks compare the planet-relative distance with one-step travel and
local dynamical scales. Close encounters trigger a fresh integration at
finer steps, or adaptive DOP853 for the hardest cases. There is no
two-body substitute for a failed integration. The independent Horizons
control, not the numerical integrator alone, gates science results.
"""

if __name__ == "__main__":
    from cat1.moving_objects import main

    raise SystemExit(main())

import argparse
from array import array
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
import csv
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from functools import lru_cache
import gzip
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
from shutil import copyfile
from tempfile import TemporaryDirectory
from threading import Event, Lock
import time

from astropy import constants, units as u
from astropy.coordinates import get_body_barycentric_posvel, solar_system_ephemeris
from astropy.time import Time
from astropy.utils import iers
import numpy as np
from numpy.polynomial import Polynomial
import pyarrow as pa
import pyarrow.parquet as pq
from cat1 import egress
from scipy.integrate import DOP853, solve_ivp
from scipy.interpolate import CubicHermiteSpline

from . import config as cfg, horizons_egress, utc_stamp


MPC_URL = "https://www.minorplanetcenter.net/iau/MPCORB/MPCORB.DAT.gz"
HORIZONS_URL = egress.HORIZONS
GAIA_POSITION_SOURCE_SSO = "Gaia DR4 SsoObservation, geometric barycentric ICRS, Hermite"
# Rule 28: H2 = (a) "SPICE everywhere" (research/delegated_vote_20261208_h2.txt:3-4,39-40,
# research/owner_answer_20261208_h2_confirm.txt:2-4: Gaia geocentric from gaia_flp plus Earth 399
# from the same DE440s file used for the asteroids). Chosen after seeing DR4 coverage (not candidate results).
GAIA_POSITION_SOURCE_SPICE = "ESA Gaia SPICE gaia_flp geocentric + DE440s Earth (399), barycentric ICRS"
# Rule 28: Committed 80/80 SsoObservation G1-G6 pass record (60,542,356 rows, sha256
# 645d974e49e646f78901d440bf91b66827f5311eb36ff59125cac60a87b8eff3) required by H2 acceptance gates
# (research/delegated_vote_20261208_h2.txt:145-146, research/owner_answer_20261208_h2_confirm.txt:4-5).
# Chosen after seeing DR4 coverage (not candidate results).
GAIA_SPICE_GATE_RECORD = Path("research/spice/gp1g_result_20261208.json")
# Rule 28: SHA-256 integrity pin for committed 80/80 SsoObservation G1-G6 pass record
# research/spice/gp1g_result_20261208.json; gates use of AcceptedGaiaSpiceProvider (mismatch marks
# Test 3 NOT_TESTABLE; research/delegated_vote_20261208_h2.txt:145-146,
# research/owner_answer_20261208_h2_confirm.txt:4-5). Chosen after seeing DR4 coverage (not candidate results).
GAIA_SPICE_GATE_RECORD_SHA256 = "645d974e49e646f78901d440bf91b66827f5311eb36ff59125cac60a87b8eff3"
# Rule 28: Fail-closed NOT_TESTABLE reason codes for H2 SPICE acceptance, file-hash, G6 bounds,
# and G7 release-export checks (research/delegated_vote_20261208_h2.txt:120-151,
# research/owner_answer_20261208_h2_confirm.txt:4-5). Exact token strings: no source found
# (searched 2026-12-09 across docs/PREREGISTRATION.md, research/delegated_vote_20261208_h2.txt,
# and tools/gaia_position_gates.py; chosen after seeing DR4 data, not candidate results).
GAIA_SPICE_GATE_RECORD_MISSING = "GAIA_SPICE_GATE_RECORD_MISSING"
GAIA_SPICE_GATE_RECORD_HASH_MISMATCH = "GAIA_SPICE_GATE_RECORD_HASH_MISMATCH"
GAIA_SPICE_GATE_RECORD_NOT_ACCEPTED = "GAIA_SPICE_GATE_RECORD_NOT_ACCEPTED"
GAIA_SPICE_FILE_HASH_MISMATCH = "GAIA_SPICE_FILE_HASH_MISMATCH"
GAIA_SPICE_FILES_UNAVAILABLE = "GAIA_SPICE_FILES_UNAVAILABLE"
GAIA_SPICE_EPOCH_OUTSIDE_COVERAGE = "GAIA_SPICE_EPOCH_OUTSIDE_COVERAGE"
GAIA_SPICE_EPOCH_AFTER_RECONSTRUCTED = "GAIA_SPICE_EPOCH_AFTER_RECONSTRUCTED"
GAIA_SPICE_PROVIDER_FAILURES = frozenset({
    GAIA_SPICE_GATE_RECORD_MISSING,
    GAIA_SPICE_GATE_RECORD_HASH_MISMATCH,
    GAIA_SPICE_GATE_RECORD_NOT_ACCEPTED,
    GAIA_SPICE_FILE_HASH_MISMATCH,
    GAIA_SPICE_FILES_UNAVAILABLE,
})
GAIA_G7_REQUIRED_FOR_RELEASE = "GAIA_G7_REQUIRED_FOR_RELEASE"
GAIA_G7_RECORD_INVALID = "GAIA_G7_RECORD_INVALID"

GAIA_SSO_INPUT = Path("inputs/gaia_sso_trajectory.parquet")
GAIA_SSO_MAX_GAP_D = 0.25
GAIA_SSO_DISTANCE_AU = 0.01  # PROPOSED error budget, not an object cut.
GAIA_SSO_ANGULAR_BUDGET_ARCSEC = 0.50  # PROPOSED, not a Test 3 flag threshold.
GAIA_SSO_PROPOSED = "GAIA_SSO_ACCURACY_LIMIT_PROPOSED"
GAIA_SSO_TRAJECTORY_UNAVAILABLE = "GAIA_SSO_TRAJECTORY_UNAVAILABLE"
JD_MJD = 2400000.5
GAIA_JD_ZERO = float(cfg.TIME_SCALE.rsplit(" - ", 1)[1])
GAIA_MJD_ZERO = GAIA_JD_ZERO - JD_MJD
TCB_LB = 1.550519768e-8
TCB_T0_JD = 2443144.5003725
TDB0_D = -6.55e-5 / 86400
C = constants.c.to_value(u.au / u.day)
OBLIQUITY = np.deg2rad(23.439291111)  # J2000, as in asteroid_vetter
DE440_BODIES = ("sun", "mercury", "venus", "earth-moon-barycenter", "mars",
                "jupiter", "saturn", "uranus", "neptune")
# DE440 system GMs, km^3/s^2. The DE440s planet vectors are system barycentres.
GM = np.array([132712440041.2794, 22031.86855, 324858.592, 403503.2355,
               42828.37582, 126712764.1, 37940584.84, 5794556.4, 6836527.1])
GM *= (u.km**3 / u.s**2).to(u.au**3 / u.day**2)
MAX_STEP = 8.0
ADAPTIVE_RETRY_MARGIN = MAX_STEP * 8
MIN_STEP = 0.125
PERIHELION_STEP = 0.08
PLANET_GRID = 0.5
BATCH_EPOCHS = 64
MAX_DIRECT_FAILED_ORBITS = 50
MPC_CHUNK = 8192
PROGRESS_INTERVAL = 60
EPOCH_TOL_D = 1e-8
LIGHT_TOL_D = 1e-9
# Rule 28: Promoted named constants replacing pre-P11 HEAD inline literals
# (docs/design/HORIZONS_OPENING_DESIGN.md Appendix C.2 rows 113, 119, 131 & Appendix C.3).
# No source found (searched 2026-12-08 across research/horizons_doc_snapshot_20261208/SNAPSHOT.txt
# and repo docs); chosen after seeing DR4 data (diagnostic truncation and light-time iteration caps).
HORIZONS_ERROR_SNIPPET_CHARS = 300
RECEPTION_MAX_ITER = 6
LIGHT_DIRECTIONS_MAX_ITER = 12
# Test 3 control-epoch draw bounds (changed after seeing DR4 data: data coverage,
# not candidate results; owner option B effective immediately:
# research/owner_answer_20261207_test3_control_window_b.txt,
# research/owner_answer_20261207_test3_window_immediate.txt).
# Measured SsoObservation span (research/sso_coverage_measured_20261207.md; 80/80
# verified files, 60,542,356 rows, 0 nulls): stored epoch 1666.4490219561803 to
# 3671.8917629375587 -> 2014-07-25 10:45:09.934 to 2020-01-20 21:22:38.067 UTC.
# ESA DR4 data model sec. 25.16.1 sso_observation (ssec_dm_sso_observation.html,
# research/esa_dr4_sso_observation_epoch_20261208.md):
# "epoch : Gaiacentric epoch TCB(Gaia) (double, Time[Gaia-Centric JD in TCB - 2 455 197.5 (day)])"
# "To avoid loss of precision the reference time J2010.0 has been subtracted."
# Inward whole-second rounding (start rounded up +0.066 s, stop rounded down
# -0.067 s) keeps every epoch in [CONTROL_START, CONTROL_STOP) strictly inside
# the measured data span.
CONTROL_START = "2014-07-25 10:45:10"  # inclusive UTC lower bound (rounded up to whole second)
CONTROL_STOP = "2020-01-20 21:22:38"   # exclusive UTC upper bound (rounded down to whole second)
# Rule 28: Gate reason label from docs/design/HORIZONS_OPENING_DESIGN.md Appendix A.3 and
# cat1/horizons_egress.py:236 (fail-closed D8 approval verification; no numeric threshold).
GAIA_SSO_APPROVAL_INVALID = "GAIA_SSO_ACCURACY_LIMIT_APPROVAL_INVALID"

# Rule 28: Exact spherical longitude wrap 360.0 deg (exact mathematical definition; matches
# valid_coords and pre-P11 evaluate_controls).
FULL_CIRCLE_DEG = 360.0

ARCSEC_PER_RAD = u.rad.to(u.arcsec)
BASE62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
GAIA_SSO_ERROR_LIMIT_AU = GAIA_SSO_DISTANCE_AU * np.sin(GAIA_SSO_ANGULAR_BUDGET_ARCSEC / ARCSEC_PER_RAD)
GAIA_SSO_COLUMNS = ("epoch", "x_gaia", "y_gaia", "z_gaia", "vx_gaia", "vy_gaia", "vz_gaia")
GAIA_SSO_SCHEMA = pa.schema([pa.field(name, pa.float64(), nullable=False) for name in (
    "epoch_tdb_j2010_d", "x_au", "y_au", "z_au", "vx_au_per_d", "vy_au_per_d", "vz_au_per_d")])
GAIA_SSO_BATCH = 262144
GAIA_SSO_BRIDGES = ("up_to_1_min", "over_1_min_to_1_hour", "over_1_hour_to_6_hours")
GAIA_SSO_ERROR_STATS = ("p50", "p95", "p99", "max")

# Rule 28: Qualitative sequential-request, pacing, and back-off policy from JPL SSD API Fair Use Policy
# (source_check_20261207_amendment_F.md Part 2, https://ssd-api.jpl.nasa.gov/, sec.
# "SSD API Service - Fair Use Policy": "You agree to submit only one API request at a time (no simultaneous requests).",
# "limit requests to those reasonably necessary", "backing off or reducing request rates").
# Specific numeric values (1.0, 5, 2, 5, 10, 2, 0.0, (15, 120)): no source found (searched 2026-12-08 across
# research/horizons_doc_snapshot_20261208/SNAPSHOT.txt, source_check_20261207_amendment_F.md Part 2,
# docs/design/HORIZONS_OPENING_DESIGN.md, and repo docs; HORIZONS_MAX_ATTEMPTS = 5, HORIZONS_BACKOFF_BASE = 2,
# and HORIZONS_TIMEOUT_S = (15, 120) promoted from pre-P11 baseline; 2-per-run outage deferral preserves >= 3
# cumulative attempts for fresh-VM resume; jitter 0.0 because global concurrency is 1).
# Chosen before seeing candidates (after seeing DR4 data, before live Horizons run).
MIN_INTERVAL_S = 1.0
HORIZONS_MAX_ATTEMPTS = 5
HORIZONS_PER_RUN_OUTAGE_ATTEMPTS_PER_PAIR = 2
HORIZONS_OUTAGE_CONSECUTIVE_ATTEMPTS = 5
HORIZONS_CIRCUIT_BREAKER_FAILURES = 10
HORIZONS_BACKOFF_BASE = 2
HORIZONS_JITTER_S = 0.0
HORIZONS_TIMEOUT_S = (15, 120)

# Rule 28: fp29code task 3 (2026-12-11), "default 5, at most 10".
# No source found for these probe-only sizes (searched 2026-12-11 in the local JPL snapshot
# and AGENTS_PRINCIPLES.md FP29). Chosen after seeing DR4 data, for the pinned control_200 route.
HORIZONS_PROBE_DEFAULT_CONTROLS = 5
HORIZONS_PROBE_MAX_CONTROLS = 10

# Rule 28: Official JPL HTTP response codes from research/horizons_doc_snapshot_20261208/SNAPSHOT.txt
# (horizons.html, sha256 6ca45d9c222d6e5c, sec. "HTTP Response Codes": "200", "400", "405",
# "500" ("database is not available"), "503" ("temporary overloading or maintenance")).
# For 429, Retry-After bounds (1.0, 120.0), and proxy/client codes (401, 403, 404, 414, 502, 504):
# no source found (searched 2026-12-08 across research/horizons_doc_snapshot_20261208/SNAPSHOT.txt and
# source_check_20261207_amendment_F.md Part 2; defensive HTTP/proxy bounds).
# Chosen before seeing candidates (after seeing DR4 data, before live Horizons run).
HORIZONS_RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})
HORIZONS_NON_RETRYABLE_STATUSES = frozenset({400, 401, 403, 404, 405, 414})
RETRY_AFTER_MIN_S = 1.0
RETRY_AFTER_MAX_S = 120.0

_horizons_lock = Lock()
_volume_cap_tokens = (
    "HORIZONS_VOLUME_LIMIT_EXCEEDED",
    "HORIZONS_VOLUME_CAP_UNSET",
    "HORIZONS_LEDGER_PAIR_ATTEMPT_CAP",
    "HORIZONS_LEDGER_CUMULATIVE_ATTEMPT_CAP",
)
_no_split_tokens = (
    "HORIZONS_CIRCUIT_OPEN_UNREACHABLE",
    "HORIZONS_OUTAGE_DEFERRED",
    "HORIZONS_RETRY_AFTER_EXCEEDED",
)


class HorizonsError(ValueError):
    """Horizons did not supply the requested data."""


class HorizonsProtocolError(HorizonsError):
    """A live control reply failed HTTP, JSON, signature or observer validation."""


class HorizonsControlStop(RuntimeError):
    """The moving stage cannot continue after a rejected control reply."""


def stop_horizons_control(reason, request, total):
    error = HorizonsControlStop(f"FP29 STOP: {' '.join(str(reason).split())}, request {request} of {total}")
    print(error, flush=True)
    raise error from reason


class GaiaSSOError(ValueError):
    """The staged SSO trajectory cannot support this result."""


class GaiaSpiceAcceptanceError(GaiaSSOError):
    """Fail-closed H2 SPICE provider error carrying one exact NOT_TESTABLE reason code."""

    def __init__(self, code, detail=""):
        self.code = code
        self.detail = detail
        super().__init__(code if not detail else f"{code}: {detail}")


class EmissionOutsideIntegration(ArithmeticError):
    """The light-time solve requested an epoch outside the dense track."""


def log_progress(message):
    print(f"{utc_stamp()} moving {message}", flush=True)


def start_phase(name, detail=""):
    started = time.monotonic()
    log_progress(f"starting {name}" + (f" ({detail})" if detail else ""))
    return started


class HorizonsProgress:
    """Count logical requests, adding work as batches are discovered or split."""

    def __init__(self, phase, started):
        self.phase = phase
        self.last = started
        self.total = self.done = self.cached = 0
        self.cached_epochs = self.requested_epochs = 0

    def report(self):
        now = time.monotonic()
        if now - self.last >= PROGRESS_INTERVAL:
            log_progress(f"{self.phase}: requests {self.done}/{self.total} done, "
                         f"{self.cached} from cache")
            self.last = now

    def complete(self, cached, n_epochs):
        self.done += 1
        if cached:
            self.cached += 1
            self.cached_epochs += n_epochs
        else:
            self.requested_epochs += n_epochs
        self.report()


def norm(x):
    return np.sqrt(np.einsum("i...,i...->...", x, x))


def direction(ra, dec):
    a, d = np.deg2rad([ra, dec])
    return np.array([np.cos(a) * np.cos(d), np.sin(a) * np.cos(d), np.sin(d)])


def separation(a, b):
    return 2 * ARCSEC_PER_RAD * np.arcsin(np.minimum(1, norm(a - b) / 2))


def valid_coords(ra, dec):
    return (ra is not None and dec is not None and math.isfinite(ra) and
            math.isfinite(dec) and 0 <= ra < 360 and -90 <= dec <= 90)


def chord(arcsec):
    return 2 * np.sin(arcsec / (2 * ARCSEC_PER_RAD))


def in_cone(relative, star, radius):
    d = norm(relative)
    if np.any(d == 0):
        raise ArithmeticError("undefined asteroid direction at Gaia")
    projection = np.einsum("ij,i->j", relative, star)
    return d, np.flatnonzero(projection >= d * (1 - 0.5 * np.asarray(radius)**2))


# Fixed-width MPC parsing, the equatorial rotation, and the Kepler screen
# follow gaia_dr4_repro/asteroid_vetter.py (same author, MIT).
# Rule 28: Base-62 character-to-value lookup table derived verbatim from BASE62
# for MPC permanent packed designations; opened mpc_docs_packed_designations.html
# (sha256 9075ce72c4fbaba1, sec. "Permanent Designations -> Minor Planets"):
# "The subsequent 4 characters will all be base-62 (0-9, then A-Z if between 10
# and 35 inclusive, then a-z if between 36 and 61 inclusive) and used to store
# the target number MINUS 620,000."
_BASE62_VAL = {c: i for i, c in enumerate(BASE62)}

# Rule 28: 4 MiB streaming read buffer for MPCORB.DAT.gz; chunk boundaries
# split strictly on b"\n" so parsed lines and results are byte-for-byte
# identical. No source found (searched 2026-12-09 across
# research/horizons_doc_snapshot_20261208/SNAPSHOT.txt and
# docs/design/HORIZONS_OPENING_DESIGN.md; technical I/O buffer size matching
# cat1/egress.py 4 MiB read buffer, cannot change any parsed orbit). Chosen
# after seeing DR4 data (technical I/O buffer).
_MPC_READ_CHUNK = 4 * 1024 * 1024


@lru_cache(maxsize=None)
def epoch_mjd(packed):
    """Decode MPC's calendar date at midnight TT and return its MJD."""
    if not re.fullmatch(r"[IJKL][0-9]{2}[1-9A-C][1-9A-V]", packed):
        raise ValueError(f"invalid packed MPC epoch {packed!r}")
    year = (ord(packed[0]) - 55) * 100 + int(packed[1:3])
    return (date(year, int(packed[3], 36), int(packed[4], 36)) -
            date(1858, 11, 17)).days


def numbered(packed):
    if len(packed) != len("00000") or not packed.isascii():
        return None
    c0 = packed[0]
    if c0 == "~":
        v1 = _BASE62_VAL.get(packed[1])
        v2 = _BASE62_VAL.get(packed[2])
        v3 = _BASE62_VAL.get(packed[3])
        v4 = _BASE62_VAL.get(packed[4])
        if v1 is None or v2 is None or v3 is None or v4 is None:
            return None
        base = len(BASE62)
        return 620000 + ((v1 * base + v2) * base + v3) * base + v4
    if packed[1:].isdigit():
        if c0.isdigit():
            return int(packed)
        v0 = _BASE62_VAL.get(c0)
        if v0 is not None:
            return v0 * 10000 + int(packed[1:])
    return None


def designation(packed, label):
    number = numbered(packed)
    if number is not None:
        return str(number)
    if re.fullmatch(r"[IJKL][0-9]{2}[A-Z][A-Za-z0-9][0-9][A-Z]", packed):
        year = (ord(packed[0]) - 55) * 100 + int(packed[1:3])
        cycle = 10 * _BASE62_VAL[packed[4]] + int(packed[5])
        return f"{year} {packed[3]}{packed[6]}" + (str(cycle) if cycle else "")
    if re.fullmatch(r"(?:[0-9]{4} [A-Z]{2}[0-9]*|[0-9]{4} (?:P-L|T-[123]))", label):
        return label  # MPC's readable designation, including extended packed forms
    raise ValueError(f"unsupported MPC designation {packed!r} ({label!r})")


@dataclass
class Catalogue:
    packed: np.ndarray
    labels: np.ndarray
    epoch_tt: np.ndarray
    elements: np.ndarray  # M, argument of perihelion, node, i, e, n, a (MPC units)


def _iter_mpc_lines(stream):
    try:
        read = stream.read
    except AttributeError:
        yield from stream
        return
    tail = b""
    while True:
        chunk = read(_MPC_READ_CHUNK)
        if not chunk:
            if tail:
                yield tail
            return
        data = tail + chunk
        pos = data.rfind(b"\n")
        if pos < 0:
            tail = data
            continue
        head = data[:pos + 1]
        tail = data[pos + 1:]
        yield from io.BytesIO(head)


def parse_mpc(stream):
    """Read every elliptic orbit or raise with the offending source line."""
    packed, labels = [], []
    epochs = array("q")
    elements = array("d")
    packed_append = packed.append
    labels_append = labels.append
    epochs_append = epochs.append
    elements_extend = elements.extend
    _float = float
    _isfinite = math.isfinite
    epoch_cache = {}
    started = False
    for lineno, raw in enumerate(_iter_mpc_lines(stream), 1):
        if not started:
            started = raw.startswith(b"------")
            continue
        if not raw or raw.isspace():
            continue
        try:
            head = raw[:103]
            if len(head) < 103 or not head.isascii():
                head.decode("ascii")
                raise ValueError("invalid or non-elliptic elements")
            name = head[:7].strip().decode("ascii")
            if not name:
                raise ValueError("invalid or non-elliptic elements")
            ep_key = head[20:25]
            epoch = epoch_cache.get(ep_key)
            if epoch is None:
                epoch = epoch_mjd(ep_key.decode("ascii"))
                epoch_cache[ep_key] = epoch
            m = _float(head[26:35])
            w = _float(head[37:46])
            node = _float(head[48:57])
            inc = _float(head[59:68])
            ecc = _float(head[70:79])
            n_val = _float(head[80:91])
            a_val = _float(head[92:103])
            if not (0.0 <= ecc < 1.0 and n_val > 0.0 and a_val > 0.0
                    and _isfinite(m) and _isfinite(w) and _isfinite(node)
                    and _isfinite(inc) and _isfinite(n_val) and _isfinite(a_val)):
                raise ValueError("invalid or non-elliptic elements")
            label = raw[166:194].strip().decode("ascii", "replace")
        except ValueError as exc:
            raise ValueError(f"MPCORB line {lineno}: {exc}") from exc
        packed_append(name)
        labels_append(label)
        epochs_append(epoch)
        elements_extend((m, w, node, inc, ecc, n_val, a_val))
    if not packed or len(set(packed)) != len(packed):
        raise ValueError("empty MPCORB or duplicate packed designations")
    return Catalogue(
        np.asarray(packed),
        np.asarray(labels),
        np.frombuffer(epochs, dtype=np.int64).copy(),
        np.frombuffer(elements, dtype=np.float64).reshape(len(packed), -1).copy(),
    )


def sha256_file(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path, payload):
    part = path.with_suffix(path.suffix + ".part")
    part.write_text(json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n",
                    encoding="utf-8")
    part.replace(path)


def snapshot(folder, session, *protected, expected_sha256=None):
    """Download one immutable snapshot per output directory and verify reuses."""
    from . import fetch_routed, horizons_egress

    path = folder / "MPCORB.DAT.gz"
    meta = folder / "mpcorb.json"
    if path.exists() or meta.exists():
        info = json.loads(meta.read_text(encoding="utf-8"))
        if path.stat().st_size != info["bytes"] or sha256_file(path) != info["sha256"]:
            raise ValueError("cached MPCORB has changed")
        if expected_sha256 is not None and info["sha256"] != expected_sha256:
            raise ValueError("cached MPCORB does not match expected SHA-256")
        return path, info
    if expected_sha256 is not None:
        return horizons_egress.restore_mpcorb_snapshot(folder, expected_sha256, *protected)
    with fetch_routed.private_workspace(folder, *protected, prefix="mpcorb-") as work:
        part = Path(work) / path.name
        with session.get(MPC_URL, headers={"Accept-Encoding": "identity"},
                         stream=True, timeout=(15, 120)) as response:
            response.raise_for_status()
            with part.open("wb") as stream:
                for block in response.iter_content(chunk_size=1024**2):
                    stream.write(block)
            info = dict(file=path.name, bytes=part.stat().st_size, sha256=sha256_file(part),
                        downloaded_utc=datetime.now(timezone.utc).isoformat(),
                        last_modified=response.headers.get("Last-Modified"),
                        last_modified_reason=None if "Last-Modified" in response.headers else
                        "MPC server did not supply Last-Modified", url=MPC_URL)
        # atomic-publication: path
        with TemporaryDirectory(prefix=".mpcorb-publish-", dir=path.parent) as sibling:
            completed = Path(sibling) / path.name
            copyfile(part, completed)
            if sha256_file(completed) != info["sha256"]:
                raise ValueError("MPCORB snapshot copy failed its SHA-256 check")
            completed.replace(path)
    write_json(meta, info)
    return path, info


def equatorial(x, y, z):
    c, s = np.cos(OBLIQUITY), np.sin(OBLIQUITY)
    return np.stack((x, c*y - s*z, s*y + c*z))


class Orbits:
    """Osculating elliptic elements in the fixed J2000 ecliptic frame."""

    def __init__(self, elements):
        m, w, node, i = np.deg2rad(elements[:, :4].T)
        self.m = m
        self.e, n, self.a = elements[:, 4:].T
        self.n = np.deg2rad(n)
        self.mean_motion = np.sqrt(GM[0] / self.a**3)
        self.b = np.sqrt(1 - self.e**2)
        self.q = self.a * (1 - self.e)
        self.speed = np.sqrt(GM[0] * (1 + self.e) / self.q)
        p = equatorial(np.cos(node), np.sin(node), np.zeros_like(node))
        q = equatorial(-np.sin(node)*np.cos(i), np.cos(node)*np.cos(i), np.sin(i))
        self.p = p * np.cos(w) + q * np.sin(w)
        self.q_axis = q * np.cos(w) - p * np.sin(w)

    def kepler(self, elapsed, idx):
        m = (self.m[idx] + self.n[idx] * elapsed + np.pi) % (2 * np.pi) - np.pi
        e = self.e[idx]
        eccentric = m + np.sign(m) * 0.85 * e
        for _ in range(24):
            s, c = np.sin(eccentric), np.cos(eccentric)
            f = eccentric - e*s - m
            fp = 1 - e*c
            delta = f / (fp - 0.5 * f * e*s / fp)
            eccentric -= delta
            if np.max(abs(delta), initial=0) < 2e-13:
                break
        else:
            if np.any(abs(eccentric - e*np.sin(eccentric) - m) > 1e-10):
                raise ArithmeticError("MPCORB Kepler solver did not converge")
        return np.sin(eccentric), np.cos(eccentric)

    def position(self, elapsed, idx):
        s, c = self.kepler(elapsed, idx)
        return self.a[idx] * ((c-self.e[idx])*self.p[:, idx] + self.b[idx]*s*self.q_axis[:, idx])

    def initial_state(self):
        s, c = self.kepler(0, slice(None))
        x = self.a * ((c-self.e)*self.p + self.b*s*self.q_axis)
        v = (self.a*self.mean_motion / (1-self.e*c)) * (-s*self.p + self.b*c*self.q_axis)
        return x, v

    def repo_screen(self, elapsed, star, observer):
        """Repo's three evaluations, with a conservative speed bound for the first cut."""
        relative = self.position(elapsed, slice(None)) - observer[:, None]
        beta = self.speed * (self.n / self.mean_motion) / C
        if np.any(beta >= 1):
            raise ArithmeticError("MPCORB two-body model has superluminal orbital speed")
        distance, idx = in_cone(relative, star, chord(cfg.REPO_SCREEN_ARCSEC) + 2*beta/(1-beta))
        emission = elapsed - distance[idx] / C
        for _ in range(2):
            relative = self.position(emission, idx) - observer[:, None]
            distance = norm(relative)
            if np.any(distance == 0):
                raise ArithmeticError("undefined direction in repository screen")
            emission = elapsed - distance / C
        sep = separation(relative / distance, star[:, None])
        return [(int(j), float(s)) for j, s in zip(idx, sep) if s < cfg.REPO_SCREEN_ARCSEC]


def retry_delay(value, attempt):
    if value is not None:
        text = str(value).strip()
        if text:
            seconds = None
            try:
                parsed = float(text)
            except ValueError:
                try:
                    dt = parsedate_to_datetime(text)
                except (TypeError, ValueError):
                    dt = None
                if dt is not None:
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    seconds = (dt - datetime.now(timezone.utc)).total_seconds()
            else:
                if math.isfinite(parsed):
                    seconds = parsed
            if seconds is not None:
                if seconds > RETRY_AFTER_MAX_S:
                    raise HorizonsError(
                        f"HORIZONS_RETRY_AFTER_EXCEEDED: Retry-After {seconds:g}s exceeds {RETRY_AFTER_MAX_S:g}s"
                    )
                return max(RETRY_AFTER_MIN_S, float(seconds)) + HORIZONS_JITTER_S
    return float(HORIZONS_BACKOFF_BASE**attempt) + HORIZONS_JITTER_S


def _normalize_live_classes(live_classes):
    if isinstance(live_classes, str) or not isinstance(live_classes, (set, frozenset, list, tuple)):
        raise HorizonsError("live_classes must be a collection of allowed Horizons request classes")
    classes = frozenset(live_classes)
    unknown = classes - horizons_egress.HORIZONS_ALLOWED_CLASSES
    if unknown:
        raise HorizonsError(f"Unknown Horizons live class: {sorted(unknown)}")
    return classes


def observer_command(target):
    command = target if target.isdecimal() else f"DES={target}"
    return f"'{command};'"


def observer_request_params(target, epochs, *, photometry=True):
    return dict(egress.HORIZONS_OBSERVER, COMMAND=observer_command(target),
                QUANTITIES="'1,9,37,38'" if photometry else "'1'",
                TLIST="'" + ",".join(epochs) + "'")


def horizons_params_key(params):
    return hashlib.sha256(json.dumps(params, sort_keys=True).encode("utf-8")).hexdigest()


def _history_control_receipt_source():
    for _, _, mpin in reversed(egress.HORIZONS_APPROVAL_HISTORY):
        if isinstance(mpin, tuple) and mpin and mpin[0] == "research":
            return ("manifest", mpin)
    return None


class Horizons:
    """Validated asteroid observer GETs, called sequentially by the parent only."""

    def __init__(self, folder, session, *, live_classes=frozenset(), read_only_cache_folder=None,
                 receipt_source=None, active_mpcorb_sha256=None, active_spice_hashes=None,
                 d10_record_path=None, prior_attempts=None, lock=None):
        self.folder = folder
        self.session = session
        self.live_classes = _normalize_live_classes(live_classes)
        self.read_only_cache_folder = Path(read_only_cache_folder) if read_only_cache_folder is not None else None
        self.receipt_source = receipt_source
        self.active_mpcorb_sha256 = active_mpcorb_sha256
        self.active_spice_hashes = None if active_spice_hashes is None else dict(active_spice_hashes)
        self.d10_record_path = d10_record_path
        self.progress = None
        self._lock = _horizons_lock if lock is None else lock
        self._last_request_at = None
        self.attempts_by_key = dict(prior_attempts or {})
        self._consecutive_outage_attempts = 0
        self._failed_logical_requests = 0
        self.n_horizons_live_ok = 0
        self.n_horizons_live_failed = 0
        self.n_horizons_cached = 0
        self.n_horizons_volume_limited = 0
        self.circuit_breaker_tripped = False
        self._circuit_open_reason = None
        folder.mkdir(exist_ok=True)

    def summary_counts(self):
        return dict(
            n_horizons_live_ok=self.n_horizons_live_ok,
            n_horizons_live_failed=self.n_horizons_live_failed,
            n_horizons_cached=self.n_horizons_cached,
            n_horizons_volume_limited=self.n_horizons_volume_limited,
            circuit_breaker_tripped=self.circuit_breaker_tripped,
        )

    @contextmanager
    def _sequential_slot(self):
        with self._lock:
            if self._last_request_at is not None:
                wait = MIN_INTERVAL_S - (time.monotonic() - self._last_request_at)
                if wait > 0:
                    time.sleep(wait)
            try:
                yield
            finally:
                self._last_request_at = time.monotonic()

    def _request_class_for(self, params, request_class):
        if request_class is not None:
            if request_class not in horizons_egress.HORIZONS_ALLOWED_CLASSES:
                raise HorizonsError(f"Unknown Horizons request class: {request_class!r}")
            return request_class
        qty = params.get("QUANTITIES")
        if qty == "'1'":
            return horizons_egress.HORIZONS_CONTROL_CLASS
        if qty == "'1,9,37,38'":
            return horizons_egress.HORIZONS_PREFILTER_CLASS
        raise HorizonsError("Only asteroid observer requests are permitted")

    def _record_logical_failure(self, *, outage=False):
        self.n_horizons_live_failed += 1
        if not outage:
            self._consecutive_outage_attempts = 0
            return
        self._failed_logical_requests += 1
        if (not self.circuit_breaker_tripped
                and self._failed_logical_requests >= HORIZONS_CIRCUIT_BREAKER_FAILURES):
            self.circuit_breaker_tripped = True
            self._circuit_open_reason = (
                "HORIZONS_CIRCUIT_OPEN_UNREACHABLE: failed outage requests reached limit"
            )
            log_progress(self._circuit_open_reason)

    def _record_outage_attempt(self):
        self._consecutive_outage_attempts += 1
        if self._consecutive_outage_attempts >= HORIZONS_OUTAGE_CONSECUTIVE_ATTEMPTS:
            self.circuit_breaker_tripped = True
            self._circuit_open_reason = (
                "HORIZONS_CIRCUIT_OPEN_UNREACHABLE: consecutive outage attempts reached limit"
            )
            log_progress(self._circuit_open_reason)
            return True
        return False

    def _validate_and_parse_response(self, data, parser, *, require_source=False):
        if not isinstance(data, dict):
            self._record_logical_failure(outage=False)
            raise HorizonsError("invalid Horizons JSON payload")
        if data.get("error"):
            self._record_logical_failure(outage=False)
            raise HorizonsError(f"service error: {data.get('error')}")
        sig = data.get("signature")
        api_ver = sig.get("version") if isinstance(sig, dict) else None
        if api_ver != horizons_egress.HORIZONS_API_VERSION:
            self._record_logical_failure(outage=False)
            raise HorizonsError(
                f"HORIZONS_API_VERSION_MISMATCH: expected {horizons_egress.HORIZONS_API_VERSION!r}, got {api_ver!r}"
            )
        if require_source and sig.get("source") != horizons_egress.HORIZONS_API_SOURCE:
            self._record_logical_failure(outage=False)
            raise HorizonsError("HORIZONS_API_SOURCE_MISMATCH")
        try:
            return parser(data)
        except HorizonsError:
            self._record_logical_failure(outage=False)
            raise

    def _keep_reply(self, request_class, params, raw, status, *, complete=True):
        try:
            horizons_egress.store_horizons_reply(self.folder.parent, request_class=request_class,
                                                params=params, raw=raw, http_status=status, complete=complete)
        except egress.Denied as exc:
            raise RuntimeError(f"HORIZONS_REPLY_STORAGE_FAILED: {exc}") from exc

    def _read_verified_cache(self, request_class, params, body_path):
        try:
            parsed, _ = horizons_egress.verify_horizons_cache_receipt(
                request_class, params, body_path,
                active_mpcorb_sha256=self.active_mpcorb_sha256,
                active_spice_hashes=self.active_spice_hashes,
                receipt_source=self.receipt_source,
                d10_record_path=self.d10_record_path,
            )
        except egress.Denied as exc:
            raise HorizonsError(str(exc)) from exc
        return parsed

    def query(self, params, parser, *, n_epochs=0, request_class=None):
        params = dict(params, format="json", CSV_FORMAT="YES")
        if not egress.horizons_observer_params(params):
            raise HorizonsError("Only asteroid observer requests are permitted")
        key = horizons_params_key(params)
        path = self.folder / (key + ".json")
        ro_path = (self.read_only_cache_folder / (key + ".json")
                   if self.read_only_cache_folder is not None
                   and request_class == horizons_egress.HORIZONS_CONTROL_CLASS else None)
        use_ro = ro_path is not None and (ro_path.exists() or ro_path.is_symlink())
        cached = use_ro or path.exists() or path.is_symlink()
        progress = self.progress
        try:
            if use_ro:
                result = self._read_verified_cache(request_class, params, ro_path)
                self.n_horizons_cached += 1
                return result
            if path.exists() or path.is_symlink():
                if self.receipt_source is not None and request_class in horizons_egress.HORIZONS_ALLOWED_CLASSES:
                    result = self._read_verified_cache(request_class, params, path)
                else:
                    result = parser(json.loads(path.read_text(encoding="utf-8")))
                self.n_horizons_cached += 1
                return result
            return self.fetch(params, parser, path, request_class=request_class)
        finally:
            if progress is not None:
                progress.complete(cached, n_epochs)

    def fetch(self, params, parser, path, *, request_class=None, key=None):
        if request_class not in self.live_classes or request_class not in horizons_egress.HORIZONS_ALLOWED_CLASSES:
            raise HorizonsError("No frozen Horizons answer. Candidate-derived epochs are not sent.")
        if not egress.horizons_observer_params(params):
            raise HorizonsError("Only asteroid observer requests are permitted")
        request_class = self._request_class_for(params, request_class)
        is_control = request_class == horizons_egress.HORIZONS_CONTROL_CLASS
        try:
            horizons_egress.verify_horizons_approval(
                request_class, params=params, session=self.session, d10_record_path=self.d10_record_path,
            )
        except egress.Denied as exc:
            if any(tok in str(exc) for tok in _volume_cap_tokens):
                self.n_horizons_volume_limited += 1
            raise HorizonsError(str(exc)) from exc
        if self.circuit_breaker_tripped:
            self._record_logical_failure(outage=True)
            raise HorizonsError(self._circuit_open_reason)
        if key is None:
            key = hashlib.sha256(json.dumps(params, sort_keys=True).encode()).hexdigest()
        prior = self.attempts_by_key[key] if key in self.attempts_by_key else 0
        remaining = HORIZONS_MAX_ATTEMPTS - prior
        if remaining <= 0:
            self.n_horizons_volume_limited += 1
            raise HorizonsError("HORIZONS_LEDGER_PAIR_ATTEMPT_CAP")
        per_run_limit = min(remaining, HORIZONS_PER_RUN_OUTAGE_ATTEMPTS_PER_PAIR)
        for local_attempt in range(per_run_limit):
            attempt_index = prior + local_attempt
            retry_after = None
            outage_error = None
            status = None
            data = None
            try:
                with self._sequential_slot():
                    with self.session.horizons_get(
                        request_class=request_class, params=params, timeout=HORIZONS_TIMEOUT_S,
                    ) as response:
                        self.attempts_by_key[key] = attempt_index + 1
                        status = response.status_code
                        self._keep_reply(request_class, params, response.content, status)
                        retry_after = response.headers.get("Retry-After")
                        if status == horizons_egress.HORIZONS_HTTP_OK_STATUS:
                            try:
                                data = response.json()
                            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                                if is_control:
                                    self._record_logical_failure(outage=False)
                                    raise HorizonsProtocolError(f"non_json_200: {exc}") from exc
                                log_progress(f'Horizons outcome="non_json_200" ({exc})')
                                outage_error = f'outcome="non_json_200": {exc}'
            except horizons_egress.RejectedHorizonsResponse as exc:
                self.attempts_by_key[key] = attempt_index + 1
                self._keep_reply(request_class, params, exc.raw, exc.status, complete=exc.complete)
                if exc.transport_error:
                    outage_error = f"transport_error: {exc}"
                else:
                    self._record_logical_failure(outage=False)
                    if is_control:
                        raise HorizonsProtocolError(f"HTTP {exc.status}: {exc}") from exc
                    raise HorizonsError(str(exc)) from exc
            except egress.Denied as exc:
                if any(tok in str(exc) for tok in _volume_cap_tokens):
                    self.n_horizons_volume_limited += 1
                self._record_logical_failure(outage=False)
                raise HorizonsError(str(exc)) from exc
            except (egress.ConnectionError, egress.Timeout, egress.ChunkedEncodingError) as exc:
                self.attempts_by_key[key] = attempt_index + 1
                outage_error = str(exc)
            except egress.RequestException as exc:
                self.attempts_by_key[key] = attempt_index + 1
                self._record_logical_failure(outage=True)
                raise HorizonsError(f"Horizons request failed: {exc}") from exc

            if outage_error is None:
                if is_control and status != horizons_egress.HORIZONS_HTTP_OK_STATUS:
                    self._record_logical_failure(outage=False)
                    raise HorizonsProtocolError(f"HTTP {status}")
                if status in HORIZONS_RETRYABLE_STATUSES:
                    outage_error = f"HTTP {status}"
                elif status in HORIZONS_NON_RETRYABLE_STATUSES:
                    self._record_logical_failure(outage=False)
                    raise HorizonsError(f"Horizons non-retryable HTTP {status}")
                elif status != horizons_egress.HORIZONS_HTTP_OK_STATUS:
                    self._record_logical_failure(outage=False)
                    raise HorizonsError(f"Horizons unexpected HTTP {status}")
                else:
                    try:
                        parsed = self._validate_and_parse_response(data, parser, require_source=is_control)
                    except (ValueError, csv.Error) as exc:
                        if not isinstance(exc, HorizonsError):
                            self._record_logical_failure(outage=False)
                        if is_control:
                            raise HorizonsProtocolError(str(exc)) from exc
                        if isinstance(exc, HorizonsError):
                            raise
                        raise HorizonsError(f"Horizons response error: {exc}") from exc
                    self._consecutive_outage_attempts = 0
                    self.n_horizons_live_ok += 1
                    write_json(path, data)
                    return parsed

            if self._record_outage_attempt():
                self._record_logical_failure(outage=True)
                raise HorizonsError(self._circuit_open_reason)
            if local_attempt == per_run_limit - 1:
                self._record_logical_failure(outage=True)
                raise HorizonsError(f"HORIZONS_OUTAGE_DEFERRED: {outage_error}")
            try:
                delay = retry_delay(retry_after, attempt_index)
            except HorizonsError:
                self._record_logical_failure(outage=True)
                raise
            if self.progress is not None:
                self.progress.report()
            time.sleep(delay)

    def vectors(self, mjd, grid=False):
        raise HorizonsError("Horizons Gaia state vectors are disabled")

    def observer(self, target, mjd, photometry=True, *, request_class=None):
        epochs = [f"{t + JD_MJD:.9f}" for t in mjd]
        return self.observer_epochs(target, epochs, photometry=photometry, request_class=request_class)

    def observer_epochs(self, target, epochs, *, photometry, request_class):
        params = observer_request_params(target, epochs, photometry=photometry)
        return self.query(params, lambda payload: parse_observer(payload, epochs, target, photometry),
                          n_epochs=len(epochs), request_class=request_class)


def horizon_rows(payload, epochs):
    if not isinstance(payload, dict) or payload.get("error"):
        raise HorizonsError(f"service error: {payload.get('error') if isinstance(payload, dict) else payload}")
    result = payload.get("result")
    if not isinstance(result, str):
        raise HorizonsError("missing Horizons result")
    if result.count("$$SOE") != 1 or result.count("$$EOE") != 1:
        raise HorizonsError("no Horizons ephemeris: " + " ".join(result.split())[:HORIZONS_ERROR_SNIPPET_CHARS])
    prefix, data = result.split("$$SOE")
    rows = list(csv.reader(data.split("$$EOE")[0].strip().splitlines(), skipinitialspace=True))
    if len(rows) != len(epochs):
        raise HorizonsError("incorrect number of Horizons epochs")
    for row, expected in zip(rows, epochs):
        t = horizon_number(row[0]) if row else None
        if t is None or abs(t - float(expected)) > EPOCH_TOL_D:
            raise HorizonsError("Horizons epoch mismatch")
    return prefix, rows


def header_indexes(prefix, first, keys):
    lines = [line for line in prefix.splitlines() if first(line.strip()) and "," in line]
    if len(lines) != 1:
        raise HorizonsError("missing Horizons CSV column header")
    columns = [word.strip().upper() for word in next(csv.reader(lines))]
    try:
        return [next(i for i, word in enumerate(columns) if word in names) for names in keys]
    except StopIteration as exc:
        raise HorizonsError(f"unexpected Horizons columns: {columns}") from exc


def horizon_number(value):
    if value.strip().lower() in {"", "n.a.", "n/a", "--"}:
        return None
    try:
        number = float(value)
    except ValueError as exc:
        raise HorizonsError(f"invalid Horizons number {value!r}") from exc
    if not math.isfinite(number):
        raise HorizonsError(f"nonfinite Horizons number {value!r}")
    return number


def selected_values(row, idx):
    if max(idx) >= len(row):
        raise HorizonsError("short Horizons CSV row")
    return [horizon_number(row[i]) for i in idx]


def parse_observer(payload, epochs, target, photometry=True):
    prefix, rows = horizon_rows(payload, epochs)
    name = re.search(r"Target body name:[ \t]*(.+)", prefix)
    pattern = r"^" if target.isdecimal() else r"(?<![A-Za-z0-9])"
    if (not name or not re.search(pattern + re.escape(target) + r"(?![A-Za-z0-9])", name[1]) or
            not re.search(r"Center body name:\s+Gaia \(spacecraft\)", prefix, re.I)):
        raise HorizonsError("wrong Horizons asteroid target or observer")
    keys = [("R.A.___(ICRF)", "R.A._(ICRF)"), ("DEC____(ICRF)", "DEC_(ICRF)")]
    if photometry:
        keys += [("APMAG",), ("SMAA_3SIG", "SMAA_3SIGMA")]
    idx = header_indexes(prefix, lambda line: "JDUT" in line.split(",")[0], keys)
    results = []
    for row in rows:
        ra, dec, *optional = selected_values(row, idx)
        if not valid_coords(ra, dec):
            raise HorizonsError("missing or invalid Horizons astrometric position")
        v, unc = optional if photometry else (None, None)
        if unc is not None and unc < 0:
            raise HorizonsError("negative Horizons position uncertainty")
        results.append((ra, dec, v, unc))
    return results


def require_jpl():
    try:
        import jplephem  # noqa: F401, optional dependency of Astropy's JPL backend
    except ImportError as exc:
        raise RuntimeError("Astropy JPL ephemerides require the jplephem package") from exc


@contextmanager
def local_kernel(kernel, *protected):
    from . import fetch_routed

    path = Path(kernel)
    if path.is_file():
        yield path.resolve()
        return
    if kernel != "de440s":
        raise ValueError("Use the fixed de440s kernel or supply an existing local SPK file")
    # Astropy interprets kernel names or URLs as instructions to download. Give it only a local file.
    with fetch_routed.private_workspace(*protected, prefix="de440s-") as directory, egress.Session("bulk_complete_file") as session:
        target = Path(directory) / "de440s.bsp"
        with session.get(egress.DE440S, stream=True, timeout=(15, 120)) as reply, target.open("xb") as stream:
            reply.raise_for_status()
            if reply.status_code != 200 or reply.headers.get("Content-Range") is not None:
                raise ValueError("Expected the complete DE440s kernel")
            remaining = int(reply.headers.get("Content-Length", "0"))
            if not 0 < remaining <= 64 * 1024**2:
                raise ValueError("Invalid DE440s content length")
            for block in reply.iter_content(1024**2):
                remaining -= len(block)
                if remaining < 0:
                    raise ValueError("Oversized DE440s kernel")
                stream.write(block)
            if remaining:
                raise ValueError("Incomplete DE440s kernel")
        yield target


def planet_ephemeris(lo, hi, kernel, *protected):
    """Cache JPL states in a half-day position/velocity Hermite spline."""
    grid = np.arange(math.floor(lo), math.ceil(hi) + PLANET_GRID, PLANET_GRID)
    epochs = Time(grid, format="mjd", scale="tdb")
    x, v = [], []
    with local_kernel(kernel, *protected) as path, solar_system_ephemeris.set(str(path)):
        for name in DE440_BODIES:
            pos, vel = get_body_barycentric_posvel(name, epochs)
            x.append(pos.xyz.to_value(u.au).T)
            v.append(vel.xyz.to_value(u.au/u.day).T)
    return CubicHermiteSpline(grid, np.stack(x, axis=1), np.stack(v, axis=1), extrapolate=False)


def bary_mjd(g_time):
    return Time(GAIA_JD_ZERO, g_time, format="jd", scale="tcb").tdb.mjd


def reception_mjd(bary, star, gaia):
    """Invert source-direction Roemer delay using barycentric Gaia states in AU."""
    t = float(bary)
    for _ in range(RECEPTION_MAX_ITER):
        xyz = gaia(t)
        if not np.all(np.isfinite(xyz)):
            raise GaiaSSOError("Gaia trajectory coverage gap")
        delay = np.dot(xyz, star) / C
        new_t = bary - delay
        if abs(new_t - t) < LIGHT_TOL_D:
            return float(new_t)
        t = new_t
    raise GaiaSSOError("Gaia reception time did not converge")


def batch_count(n_epochs):
    return (n_epochs + BATCH_EPOCHS - 1) // BATCH_EPOCHS


def epoch_answers(fetch, epochs, *, split=True, progress=None):
    """Yield (answer, error) in epoch order, optionally bisecting failed egress."""
    def batch_answers(batch):
        try:
            results = fetch(batch)
        except HorizonsError as exc:
            msg = str(exc)
            if split and len(batch) > 1 and not any(tok in msg for tok in _no_split_tokens):
                if progress is not None:
                    progress.total += 2
                mid = len(batch) // 2
                yield from batch_answers(batch[:mid])
                yield from batch_answers(batch[mid:])
            else:
                for _ in batch:
                    yield None, msg
        else:
            for result in results:
                yield result, None

    for start in range(0, len(epochs), BATCH_EPOCHS):
        yield from batch_answers(epochs[start:start+BATCH_EPOCHS])


def sso_tdb_state(rows):
    """IAU 2006 B3 time and matching BCRS spatial scaling, with no stellar light time."""
    out = rows.copy()
    t = rows[:, 0]
    out[:, 0] = t - TCB_LB * (t + (GAIA_JD_ZERO - TCB_T0_JD)) + TDB0_D
    out[:, 1:4] *= 1 - TCB_LB
    # Position and time scale by the same rate, so coordinate velocity is unchanged.
    return out


def sso_hermite(t, left, right):
    """Vectorized positions and time derivatives on one or more valid brackets."""
    h = (right[..., 0] - left[..., 0])[..., None]
    f = ((t - left[..., 0]) / h[..., 0])[..., None]
    x, u = left[..., 1:4], left[..., 4:7]
    d, v = right[..., 1:4] - x, right[..., 4:7]
    a = 3*d - h*(2*u + v)
    b = -2*d + h*(u + v)
    return x + f*(h*u + f*(a + f*b)), u + f*(2*a + 3*f*b)/h


class SsoGaiaTrajectory:
    def __init__(self, rows):
        self.rows = rows
        self.epochs = np.ascontiguousarray(rows[:, 0])
        if (len(rows) < 2 or not np.isfinite(rows).all()
                or not np.all(np.diff(self.epochs) > 0)):
            raise GaiaSSOError("GAIA_SSO_INVALID_STATES: expected finite, strictly increasing states")

    def state(self, mjd):
        if not math.isfinite(mjd):
            raise GaiaSSOError("GAIA_SSO_INVALID_EPOCH")
        t = mjd - GAIA_MJD_ZERO
        i = np.searchsorted(self.epochs, t)
        for j in (i, i-1):
            # Compare on the caller's MJD scale to account for rounding at exact knots.
            if 0 <= j < len(self.epochs) and self.epochs[j] + GAIA_MJD_ZERO == mjd:
                return self.rows[j, 1:4], self.rows[j, 4:7]
        if i == 0 or i == len(self.epochs):
            raise GaiaSSOError("GAIA_SSO_OUTSIDE_SAMPLED_SPAN")
        if self.epochs[i] - self.epochs[i-1] > GAIA_SSO_MAX_GAP_D:
            raise GaiaSSOError("GAIA_SSO_COVERAGE_GAP_OVER_0.25_TDB_DAY")
        state = sso_hermite(t, self.rows[i-1], self.rows[i])
        if not np.isfinite(state).all():
            raise GaiaSSOError("GAIA_SSO_NONFINITE_INTERPOLATION")
        return state


def gaia_accuracy_gate(spice_error=None):
    """Verify SPICE acceptance and D8 accuracy limit approval offline; return None only when both pass."""
    if spice_error is not None:
        return spice_error
    try:
        horizons_egress.verify_gaia_sso_limit_approval()
    except egress.Denied as exc:
        return GAIA_SSO_PROPOSED if str(exc) == GAIA_SSO_PROPOSED else GAIA_SSO_APPROVAL_INVALID
    return None


def gaia_sso_positions(trajectory, marks, control_times):
    positions, problems = {}, {}

    def xyz(t):
        return trajectory.state(t)[0]

    valid_idx, valid_g = [], []
    for j, row in enumerate(marks):
        if (row["g_time"] is None or not math.isfinite(row["g_time"])
                or not valid_coords(row["ra"], row["dec"])):
            problems[j] = "MISSING_MARKED_DIRECTION_OR_TIME"
        else:
            valid_idx.append(j)
            valid_g.append(row["g_time"])
    bary_times = bary_mjd(np.asarray(valid_g, dtype=float)) if valid_g else ()
    for j, bary in zip(valid_idx, bary_times, strict=True):
        row = marks[j]
        try:
            t = reception_mjd(float(bary), direction(row["ra"], row["dec"]), xyz)
            positions[j] = (t, xyz(t))  # Verify the converged epoch as well as each iteration.
        except GaiaSSOError as exc:
            problems[j] = str(exc)
    for j, t in enumerate(control_times, len(marks)):
        try:
            positions[j] = (float(t), xyz(t))  # Already spacecraft reception times.
        except GaiaSSOError as exc:
            problems[j] = str(exc)
    return positions, problems


def load_sso_gaps(record):
    """Extract sorted disjoint (left_mjd_tdb, right_mjd_tdb) gaps from an accepted G1-G6 gate record."""
    gates_map = record.get("gates") if isinstance(record, dict) else None
    g3 = gates_map.get("G3") if isinstance(gates_map, dict) else None
    raw_gaps = g3.get("gaps") if isinstance(g3, dict) else None
    if not isinstance(raw_gaps, list) or type(g3.get("n_gaps")) is not int or len(raw_gaps) != g3["n_gaps"]:
        raise GaiaSpiceAcceptanceError(GAIA_SPICE_GATE_RECORD_NOT_ACCEPTED, "malformed G3 gaps")
    intervals = []
    prev_right = -math.inf
    for item in raw_gaps:
        if not isinstance(item, dict):
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_GATE_RECORD_NOT_ACCEPTED, "malformed G3 gap entry")
        left, right = item.get("left_mjd_tdb"), item.get("right_mjd_tdb")
        if (type(left) not in (int, float) or type(right) not in (int, float)
                or not (math.isfinite(left) and math.isfinite(right))
                or not left < right or left < prev_right):
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_GATE_RECORD_NOT_ACCEPTED, "invalid G3 gap interval")
        intervals.append((float(left), float(right)))
        prev_right = float(right)
    return tuple(intervals)


def epoch_sso_gap_index(mjd_tdb, gaps):
    """Return 1-based gap index if reception TDB MJD lies strictly inside a recorded gap, else None."""
    t = float(mjd_tdb)
    if not math.isfinite(t):
        raise GaiaSSOError(GAIA_SPICE_EPOCH_OUTSIDE_COVERAGE)
    if not gaps:
        return None
    lo, hi = 0, len(gaps)
    while lo < hi:
        mid = (lo + hi) // 2
        if gaps[mid][0] < t:
            lo = mid + 1
        else:
            hi = mid
    if lo == 0:
        return None
    left, right = gaps[lo - 1]
    return lo if left < t < right else None


def epoch_in_sso_gap(mjd_tdb, gaps):
    """Return True iff reception TDB MJD lies strictly inside one of the recorded SsoObservation gaps."""
    return epoch_sso_gap_index(mjd_tdb, gaps) is not None


class AcceptedGaiaSpiceProvider:
    """Single H2 Test 3 Gaia state provider: gaia_flp geocentric + same pinned DE440s Earth (399)."""

    source = GAIA_POSITION_SOURCE_SPICE

    def __init__(self, *, kernel_dir=None, de440s_path=None, gate_record_path=None):
        from tools import gaia_position_gates as gates
        from . import gaia_spice as gs

        self._geo = None
        self._spk = None
        self._gs = gs
        self._closed = False

        rec_path = (Path(__file__).resolve().parents[1] / GAIA_SPICE_GATE_RECORD
                    if gate_record_path is None else Path(gate_record_path))
        if rec_path.is_symlink() or not rec_path.is_file():
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_GATE_RECORD_MISSING, str(rec_path))
        try:
            rec_bytes = rec_path.read_bytes()
        except OSError as exc:
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_GATE_RECORD_MISSING, str(exc)) from exc
        rec_sha256 = hashlib.sha256(rec_bytes).hexdigest()
        if rec_sha256 != GAIA_SPICE_GATE_RECORD_SHA256:
            raise GaiaSpiceAcceptanceError(
                GAIA_SPICE_GATE_RECORD_HASH_MISMATCH,
                f"{rec_path}: sha256 {rec_sha256} != pinned {GAIA_SPICE_GATE_RECORD_SHA256}",
            )
        try:
            record = json.loads(
                rec_bytes.decode("utf-8"),
                parse_constant=reject_sso_json_constant,
                parse_float=sso_json_float,
            )
        except (OSError, UnicodeDecodeError, ValueError, GaiaSSOError) as exc:
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_GATE_RECORD_MISSING, str(exc)) from exc
        if not isinstance(record, dict):
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_GATE_RECORD_MISSING, "gate record is not a JSON object")

        rec_hashes = record.get("file_hashes")
        rec_self_files = (
            {k: rec_hashes.get(k) for k in ("gaia_flp", "de440s") if rec_hashes.get(k) is not None}
            if isinstance(rec_hashes, dict) else {}
        )
        if not gates.accepted(record, rec_self_files):
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_GATE_RECORD_NOT_ACCEPTED, str(rec_path))
        gaps = load_sso_gaps(record)

        raw_kdir = os.environ.get(gs.ENV_KERNEL_DIR) if kernel_dir is None else kernel_dir
        if raw_kdir is None or (isinstance(raw_kdir, str) and not raw_kdir.strip()):
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_FILES_UNAVAILABLE, f"unset {gs.ENV_KERNEL_DIR}")
        kdir = Path(raw_kdir)
        if not kdir.is_dir():
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_FILES_UNAVAILABLE, f"missing kernel dir {kdir}")
        flp_path = kdir / gs.GAIA_FLP_KERNEL
        receipt_path = kdir / gs.DEFAULT_RECEIPT_REL
        if not flp_path.is_file() or not receipt_path.is_file():
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_FILES_UNAVAILABLE, f"missing kernel or receipt in {kdir}")

        if de440s_path is None or str(de440s_path) == "de440s":
            env_de = os.environ.get(gs.ENV_DE440S_PATH)
            raw_de440s = Path(env_de) if env_de and env_de.strip() else None
        else:
            raw_de440s = Path(de440s_path)
        if raw_de440s is None or not raw_de440s.is_file():
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_FILES_UNAVAILABLE, "missing local DE440s SPK file")

        try:
            loaded_files = {
                "gaia_flp": gs.sha256_file(flp_path),
                "de440s": gs.sha256_file(raw_de440s),
                "spice_receipt": gs.sha256_file(receipt_path),
            }
        except OSError as exc:
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_FILES_UNAVAILABLE, str(exc)) from exc
        if any(loaded_files[k] != rec_hashes.get(k) for k in loaded_files):
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_FILE_HASH_MISMATCH, "loaded file SHA-256 disagrees with gate record")

        try:
            self.de440s = gs.DE440sEphemeris(raw_de440s, verify_pin=True)
            self._geo = gs.GaiaGeocentricTrajectory(kdir)
            verified_loaded = {
                "gaia_flp": self._geo.kernel_sha256,
                "de440s": self.de440s.sha256,
                "spice_receipt": gs.sha256_file(receipt_path),
            }
            if not gates.accepted(record, verified_loaded):
                code = (GAIA_SPICE_FILE_HASH_MISMATCH
                        if any(verified_loaded[k] != rec_hashes.get(k) for k in verified_loaded)
                        else GAIA_SPICE_GATE_RECORD_NOT_ACCEPTED)
                raise GaiaSpiceAcceptanceError(code, "gate acceptance check returned False")
            SPK = gs.require_jplephem()
            self._spk = SPK.open(str(self.de440s.path))
        except GaiaSpiceAcceptanceError:
            self.close()
            raise
        except gs.GaiaSpiceError as exc:
            self.close()
            msg = str(exc).lower()
            code = (GAIA_SPICE_FILE_HASH_MISMATCH
                    if "mismatch" in msg or "does not match pinned" in msg
                    else GAIA_SPICE_FILES_UNAVAILABLE)
            raise GaiaSpiceAcceptanceError(code, str(exc)) from exc
        except Exception as exc:
            self.close()
            raise GaiaSpiceAcceptanceError(GAIA_SPICE_FILES_UNAVAILABLE, str(exc)) from exc

        self.gate_record_path = rec_path.resolve()
        self.gate_record_sha256 = rec_sha256
        self.record = record
        self.loaded_files = verified_loaded
        self.gaps = gaps

    def state(self, mjd_tdb):
        """Return barycentric Gaia (pos_au, vel_aud) in ICRS from gaia_flp + DE440s Earth (399)."""
        if self._closed:
            raise GaiaSSOError(GAIA_SPICE_FILES_UNAVAILABLE)
        mjd = float(mjd_tdb)
        if not math.isfinite(mjd):
            raise GaiaSSOError(GAIA_SPICE_EPOCH_OUTSIDE_COVERAGE)
        if mjd >= self._gs.RECONSTRUCTED_END_MJD_TDB:
            raise GaiaSSOError(GAIA_SPICE_EPOCH_AFTER_RECONSTRUCTED)
        try:
            return self._gs.gaia_barycentric_state_mjd(self._geo, self._spk, mjd)
        except self._gs.GaiaSpiceError as exc:
            if "predicted part" in str(exc):
                raise GaiaSSOError(GAIA_SPICE_EPOCH_AFTER_RECONSTRUCTED) from exc
            raise GaiaSSOError(GAIA_SPICE_EPOCH_OUTSIDE_COVERAGE) from exc

    def in_gap(self, mjd_tdb):
        return epoch_in_sso_gap(mjd_tdb, self.gaps)

    def close(self):
        if not self._closed:
            if self._geo is not None:
                self._geo.close()
                self._geo = None
            if self._spk is not None:
                self._spk.close()
                self._spk = None
            self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()


def gaia_spice_positions(provider, marks, control_times):
    """Evaluate barycentric Gaia positions and SsoObservation-gap flags via the accepted SPICE provider."""
    positions, problems, in_gap = {}, {}, {}

    def xyz(t):
        return provider.state(t)[0]

    valid_idx, valid_g = [], []
    for j, row in enumerate(marks):
        if (row["g_time"] is None or not math.isfinite(row["g_time"])
                or not valid_coords(row["ra"], row["dec"])):
            problems[j] = "MISSING_MARKED_DIRECTION_OR_TIME"
        else:
            valid_idx.append(j)
            valid_g.append(row["g_time"])
    bary_times = bary_mjd(np.asarray(valid_g, dtype=float)) if valid_g else ()
    for j, bary in zip(valid_idx, bary_times, strict=True):
        row = marks[j]
        try:
            t = reception_mjd(float(bary), direction(row["ra"], row["dec"]), xyz)
            pos, _ = provider.state(t)
            positions[j] = (t, pos)
            in_gap[j] = provider.in_gap(t)
        except GaiaSSOError as exc:
            problems[j] = str(exc)
    for j, t in enumerate(control_times, len(marks)):
        try:
            t_f = float(t)
            pos, _ = provider.state(t_f)
            positions[j] = (t_f, pos)
            in_gap[j] = provider.in_gap(t_f)
        except GaiaSSOError as exc:
            problems[j] = str(exc)
    return positions, problems, in_gap


def _is_hex_sha256(value):
    return isinstance(value, str) and egress.HEX_SHA256.fullmatch(value) is not None


def _load_pinned_gate_record():
    """Read pinned gaia_flp/de440s hashes and G3 gap intervals from the committed gate record."""
    rec_path = Path(__file__).resolve().parents[1] / GAIA_SPICE_GATE_RECORD
    if rec_path.is_symlink() or not rec_path.is_file():
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: missing committed gate record {rec_path}")
    try:
        raw = rec_path.read_bytes()
    except OSError as exc:
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: unreadable committed gate record: {exc}") from exc
    if hashlib.sha256(raw).hexdigest() != GAIA_SPICE_GATE_RECORD_SHA256:
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: committed gate record hash mismatch")
    try:
        doc = json.loads(
            raw.decode("utf-8"),
            parse_constant=reject_sso_json_constant,
            parse_float=sso_json_float,
        )
    except (UnicodeDecodeError, ValueError, GaiaSSOError) as exc:
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: malformed committed gate record: {exc}") from exc
    hashes = doc.get("file_hashes") if isinstance(doc, dict) else None
    if not isinstance(hashes, dict) or not all(_is_hex_sha256(hashes.get(k)) for k in ("gaia_flp", "de440s")):
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: committed gate record lacks valid file_hashes")
    try:
        gaps = load_sso_gaps(doc)
    except GaiaSSOError as exc:
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: committed gate record lacks valid G3 gaps: {exc}") from exc
    return {"gaia_flp": hashes["gaia_flp"], "de440s": hashes["de440s"]}, gaps


def _pinned_gate_file_hashes():
    """Read pinned gaia_flp and de440s SHA-256 digests from the committed gate record."""
    return _load_pinned_gate_record()[0]


def _pinned_gate_gaps():
    """Read pinned G3 gap intervals from the committed gate record."""
    return _load_pinned_gate_record()[1]


def _validate_g7_per_gap(doc, gaps, eval_epochs, path):
    """Validate per-gap G7 status block; fail closed on missing, malformed, or contradictory entries."""
    status = doc.get("status")
    if status not in ("PASS", "FAIL"):
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} has invalid status {status!r}")
    raw_per_gap = doc.get("per_gap")
    raw_failures = doc.get("failures")
    raw_n_fail = doc.get("n_fail")
    if status == "PASS" and raw_per_gap is None:
        if raw_n_fail is not None and (type(raw_n_fail) is not int or raw_n_fail != 0):
            raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 PASS record {path} has nonzero n_fail")
        if raw_failures is not None and (not isinstance(raw_failures, list) or len(raw_failures) != 0):
            raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 PASS record {path} has non-empty failures")
        return None
    if not isinstance(raw_per_gap, list):
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} missing valid per_gap list")
    limit_km = float(GAIA_SSO_ERROR_LIMIT_AU * constants.au.to_value(u.km))
    n_gaps = len(gaps)
    gap_entries = {}
    for item in raw_per_gap:
        if not isinstance(item, dict):
            raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} malformed per_gap entry")
        gidx, gstatus = item.get("gap_index"), item.get("status")
        n_ep, n_f, max_km = item.get("n_epochs"), item.get("n_fail"), item.get("max_diff_km")
        if (type(gidx) is not int or not (1 <= gidx <= n_gaps) or gidx in gap_entries
                or gstatus not in ("PASS", "FAIL", "NO_EPOCHS")
                or type(n_ep) is not int or n_ep < 0
                or type(n_f) is not int or not (0 <= n_f <= n_ep)):
            raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} invalid per_gap entry")
        if gstatus == "NO_EPOCHS":
            if n_ep != 0 or n_f != 0 or max_km is not None:
                raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} NO_EPOCHS gap {gidx} inconsistent")
        else:
            if n_ep == 0 or type(max_km) not in (int, float) or not math.isfinite(max_km) or max_km < 0:
                raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} gap {gidx} invalid max_diff_km")
            if gstatus == "PASS" and (n_f != 0 or max_km > limit_km):
                raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} gap {gidx} PASS contradicts n_fail/max")
            if gstatus == "FAIL" and (n_f == 0 or max_km <= limit_km):
                raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} gap {gidx} FAIL contradicts n_fail/max")
        gap_entries[gidx] = item
    if len(gap_entries) != n_gaps:
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} per_gap must cover all {n_gaps} gaps")

    eval_by_gap = defaultdict(int)
    for t in eval_epochs:
        gidx = epoch_sso_gap_index(t, gaps)
        if gidx is None:
            raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} evaluated epoch {t} outside all gaps")
        eval_by_gap[gidx] += 1
    for gidx, item in gap_entries.items():
        if eval_by_gap[gidx] != item["n_epochs"]:
            raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} gap {gidx} n_epochs mismatch")

    if status == "FAIL" and not isinstance(raw_failures, list):
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 FAIL record {path} missing failures list")
    if raw_failures is not None:
        if not isinstance(raw_failures, list):
            raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} malformed failures list")
        fail_by_gap = defaultdict(int)
        for fitem in raw_failures:
            if not isinstance(fitem, dict):
                raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} malformed failure entry")
            fgidx, fep, fdiff = fitem.get("gap_index"), fitem.get("epoch_mjd_tdb"), fitem.get("diff_km")
            if (type(fgidx) is not int or not (1 <= fgidx <= n_gaps)
                    or type(fep) not in (int, float) or not math.isfinite(fep)
                    or epoch_sso_gap_index(fep, gaps) != fgidx
                    or not any(abs(e - fep) <= EPOCH_TOL_D for e in eval_epochs)):
                raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} invalid failure entry")
            if fdiff is not None and (type(fdiff) not in (int, float) or not math.isfinite(fdiff) or fdiff <= limit_km):
                raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} failure diff_km <= limit")
            fail_by_gap[fgidx] += 1
        for gidx, item in gap_entries.items():
            if fail_by_gap[gidx] != item["n_fail"]:
                raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} gap {gidx} failures contradicts n_fail")

    total_fail = sum(item["n_fail"] for item in gap_entries.values())
    if raw_n_fail is not None and (type(raw_n_fail) is not int or raw_n_fail != total_fail):
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} top-level n_fail contradicts per_gap")
    has_failed_gap = any(item["status"] == "FAIL" for item in gap_entries.values())
    if status == "PASS" and (total_fail != 0 or has_failed_gap):
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 PASS record {path} contradicts per_gap failures")
    if status == "FAIL" and (total_fail == 0 or not has_failed_gap):
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 FAIL record {path} has no failed gap")
    return {gidx: item["status"] for gidx, item in gap_entries.items()}


def resolve_g7_run_class(run_class=None):
    """Resolve run class for the H2 G7 guard; unset or unknown fails closed as RELEASE."""
    from tools.run_class import RUN_CLASS_RELEASE, validate_run_class

    raw = os.environ.get("RUN_CLASS") if run_class is None else run_class
    try:
        return validate_run_class(raw)
    except ValueError:
        return RUN_CLASS_RELEASE


def require_g7_for_release(
    rows,
    *,
    control_rows=None,
    g7_record_path=None,
    expected_epochs=None,
    expected_file_hashes=None,
    expected_gate_record_sha256=None,
):
    """Fail-closed RELEASE export guard: refuse any in-gap Test 3 marked or control row without a bound G7 pass record."""
    items = rows.to_pylist() if isinstance(rows, pa.Table) else list(rows)
    ctrl_items = (
        []
        if control_rows is None
        else (control_rows.to_pylist() if isinstance(control_rows, pa.Table) else list(control_rows))
    )
    in_gap_rows = []
    for row in items:
        if not isinstance(row, dict):
            raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: expected Test 3 row mapping")
        flag = row.get("in_sso_observation_gap")
        if flag is True:
            in_gap_rows.append(row)
        elif flag is not False and (
            row.get("gaia_position_source") is not None
            or ("test" in row and row.get("test") != cfg.NOT_TESTABLE)
        ):
            raise GaiaSSOError(
                f"{GAIA_G7_REQUIRED_FOR_RELEASE}: evaluated Test 3 row missing boolean in_sso_observation_gap"
            )
    in_gap_controls = []
    for row in ctrl_items:
        if not isinstance(row, dict):
            raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: expected Test 3 control row mapping")
        flag = row.get("in_sso_observation_gap")
        if flag is True:
            in_gap_controls.append(row)
        elif flag is not False and (
            row.get("gaia_position_source") is not None
            or row.get("agrees") is not None
        ):
            raise GaiaSSOError(
                f"{GAIA_G7_REQUIRED_FOR_RELEASE}: evaluated Test 3 control row missing boolean in_sso_observation_gap"
            )
    n_in_gap = len(in_gap_rows)
    n_control_in_gap = len(in_gap_controls)
    if n_in_gap == 0 and n_control_in_gap == 0:
        return dict(
            n_rows=len(items),
            n_in_gap=0,
            n_control_rows=len(ctrl_items),
            n_control_in_gap=0,
            g7_required=False,
            g7_record_path=None,
            failed_gaps=[],
            demoted_by_gap={},
            n_demoted_event_rows=0,
            n_demoted_control_rows=0,
        )
    if g7_record_path is None or (isinstance(g7_record_path, str) and not g7_record_path.strip()):
        raise GaiaSSOError(
            f"{GAIA_G7_REQUIRED_FOR_RELEASE}: {n_in_gap} in-gap Test 3 row(s) and "
            f"{n_control_in_gap} in-gap control row(s) cannot enter a RELEASE table before G7 passes"
        )
    path = Path(g7_record_path)
    if path.is_symlink() or not path.is_file():
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: missing or symlinked G7 record {path}")
    try:
        raw = path.read_bytes()
        doc = json.loads(
            raw.decode("utf-8"),
            parse_constant=reject_sso_json_constant,
            parse_float=sso_json_float,
        )
    except (OSError, UnicodeDecodeError, ValueError, GaiaSSOError) as exc:
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: unreadable G7 record {path}: {exc}") from exc
    if not isinstance(doc, dict) or doc.get("gate") != "G7" or doc.get("status") not in ("PASS", "FAIL"):
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} does not attest gate='G7' status in PASS/FAIL")
    req_gate_sha = GAIA_SPICE_GATE_RECORD_SHA256 if expected_gate_record_sha256 is None else expected_gate_record_sha256
    doc_gate_sha = doc.get("gate_record_sha256")
    if not _is_hex_sha256(req_gate_sha) or not _is_hex_sha256(doc_gate_sha) or doc_gate_sha != req_gate_sha:
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} gate_record_sha256 mismatch")
    req_hashes = _pinned_gate_file_hashes() if expected_file_hashes is None else expected_file_hashes
    doc_hashes = doc.get("file_hashes")
    if (not isinstance(req_hashes, dict) or not isinstance(doc_hashes, dict)
            or not all(_is_hex_sha256(req_hashes.get(k)) and doc_hashes.get(k) == req_hashes[k]
                       for k in ("gaia_flp", "de440s"))):
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} gaia_flp/de440s file_hashes mismatch")
    raw_eval = doc.get("evaluated_epochs_mjd_tdb")
    if (not isinstance(raw_eval, list) or not raw_eval
            or any(type(v) not in (int, float) or not math.isfinite(v) for v in raw_eval)):
        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} missing valid evaluated_epochs_mjd_tdb")
    eval_epochs = sorted(float(v) for v in raw_eval)
    gaps = None if (doc["status"] == "PASS" and doc.get("per_gap") is None) else _pinned_gate_gaps()
    gap_status = _validate_g7_per_gap(doc, gaps, eval_epochs, path)
    if expected_epochs is None:
        req_epochs = []
        for row in (*in_gap_rows, *in_gap_controls):
            val = row.get("reception_mjd_tdb")
            if type(val) not in (int, float) or not math.isfinite(val):
                raise GaiaSSOError(
                    f"{GAIA_G7_RECORD_INVALID}: in-gap row lacks reception_mjd_tdb and expected_epochs was not supplied"
                )
            req_epochs.append(float(val))
    else:
        req_epochs = list(expected_epochs)
        if not req_epochs or any(type(v) not in (int, float) or not math.isfinite(v) for v in req_epochs):
            raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: expected_epochs must be a non-empty list of finite MJD TDB values")
        req_epochs = [float(v) for v in req_epochs]
    for t in req_epochs:
        if not any(abs(e - t) <= EPOCH_TOL_D for e in eval_epochs):
            raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} does not cover in-gap epoch {t}")
    failed_gaps = []
    demoted_by_gap = {}
    if gap_status is not None:
        failed_gaps = sorted(idx for idx, st in gap_status.items() if st == "FAIL")
        demoted_by_gap = {idx: {"n_event_rows": 0, "n_control_rows": 0} for idx in failed_gaps}
        for t in req_epochs:
            gidx = epoch_sso_gap_index(t, gaps)
            if gidx is None or gap_status.get(gidx) not in ("PASS", "FAIL"):
                raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: G7 record {path} lacks PASS/FAIL status for epoch {t}")
        if failed_gaps:
            for key_name, row_group in (("n_event_rows", in_gap_rows), ("n_control_rows", in_gap_controls)):
                for row in row_group:
                    val = row.get("reception_mjd_tdb")
                    if type(val) not in (int, float) or not math.isfinite(val):
                        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: in-gap row lacks reception_mjd_tdb for per-gap G7")
                    gidx = epoch_sso_gap_index(val, gaps)
                    if gidx is None or gap_status.get(gidx) not in ("PASS", "FAIL"):
                        raise GaiaSSOError(f"{GAIA_G7_RECORD_INVALID}: in-gap row epoch {val} lacks G7 gap status")
                    if gidx in demoted_by_gap:
                        demoted_by_gap[gidx][key_name] += 1
    return dict(
        n_rows=len(items),
        n_in_gap=n_in_gap,
        n_control_rows=len(ctrl_items),
        n_control_in_gap=n_control_in_gap,
        g7_required=True,
        g7_status=doc["status"],
        g7_record_path=str(path.resolve()),
        g7_record_sha256=hashlib.sha256(raw).hexdigest(),
        gate_record_sha256=doc_gate_sha,
        file_hashes={"gaia_flp": doc_hashes["gaia_flp"], "de440s": doc_hashes["de440s"]},
        n_evaluated_epochs=len(eval_epochs),
        failed_gaps=failed_gaps,
        demoted_by_gap=demoted_by_gap,
        n_demoted_event_rows=sum(v["n_event_rows"] for v in demoted_by_gap.values()),
        n_demoted_control_rows=sum(v["n_control_rows"] for v in demoted_by_gap.values()),
    )


def _read_parquet_contract(path, columns, *, name, optional=False, optional_columns=()):
    """Project contracted Parquet columns with no implicit casts."""
    if optional and not path.exists():
        return None
    schema = pq.read_schema(path)
    if len(set(schema.names)) != len(schema.names):
        raise ValueError(f"{name}: duplicate columns")
    projected = []
    for key, expected in columns.items():
        actual = schema.field(key).type if key in schema.names else None
        if actual is None and key in optional_columns:
            continue
        if actual != expected:
            raise ValueError(f"{name}.{key} must be {expected}, found {actual}.")
        projected.append(key)
    return pq.read_table(path, columns=projected).to_pylist()


def load_moving_results(
    data,
    *,
    marked_rows=None,
    run_class=None,
    g7_record_path=None,
    extra_columns=None,
    optional=True,
    require_test_columns=True,
):
    """Single guarded loader for moving/moving.parquet across all pipeline consumers."""
    data = Path(data)
    active_run_class = resolve_g7_run_class(run_class)
    is_release = active_run_class == "RELEASE"
    cols = {
        "source_id": I,
        "transit_id": I,
        "test": S,
        "reason": S,
        "in_sso_observation_gap": B,
        "reception_mjd_tdb": F,
        "gaia_position_source": S,
    }
    if extra_columns:
        cols.update(extra_columns)
    opt_cols = {"gaia_position_source"}
    if not require_test_columns:
        opt_cols.update(("test", "reason"))
    if not is_release:
        opt_cols.update(("in_sso_observation_gap", "reception_mjd_tdb"))
    rows = _read_parquet_contract(
        data / "moving/moving.parquet",
        cols,
        name="moving/moving",
        optional=optional,
        optional_columns=opt_cols,
    ) or []
    if is_release and rows:
        expected_file_hashes = expected_gate_sha = None
        summary_path = data / "moving" / "summary.json"
        if g7_record_path is not None and summary_path.is_file():
            try:
                msum = json.loads(summary_path.read_text(encoding="utf-8"))
                g_in = msum.get("gaia_position_input") if isinstance(msum, dict) else None
                if isinstance(g_in, dict):
                    expected_gate_sha = g_in.get("gate_record_sha256")
                    expected_file_hashes = g_in.get("loaded_files")
            except (OSError, ValueError):
                pass
        control_rows = _read_parquet_contract(
            data / "moving/control.parquet",
            {
                "reception_mjd_tdb": F,
                "agrees": B,
                "in_sso_observation_gap": B,
                "gaia_position_source": S,
            },
            name="moving/control",
            optional=True,
            optional_columns=("gaia_position_source",),
        ) or []
        try:
            g7_info = require_g7_for_release(
                rows,
                control_rows=control_rows,
                g7_record_path=g7_record_path,
                expected_file_hashes=expected_file_hashes,
                expected_gate_record_sha256=expected_gate_sha,
            )
            g7_ok = True
        except GaiaSSOError:
            g7_info = None
            g7_ok = False
        if not g7_ok:
            control_ok_without_g7 = (
                True
                if not control_rows
                else control_accept(control_rows, run_class="RELEASE", g7_record_path=None)
            )
            for r in rows:
                in_gap_or_unflagged = (
                    r.get("in_sso_observation_gap") is True
                    or (
                        r.get("in_sso_observation_gap") is None
                        and (
                            ("test" in r and r.get("test") != cfg.NOT_TESTABLE)
                            or r.get("gaia_position_source") is not None
                        )
                    )
                )
                if not control_ok_without_g7 or in_gap_or_unflagged:
                    r["test"] = cfg.NOT_TESTABLE
                    r["reason"] = (
                        GAIA_G7_REQUIRED_FOR_RELEASE
                        if in_gap_or_unflagged
                        else f"SSO_CONTROL_NOT_ACCEPTED; {GAIA_G7_REQUIRED_FOR_RELEASE}"
                    )
                    for screen_col in ("repo_screen_n", "repo_screen_nearest", "repo_screen_sep_arcsec"):
                        if screen_col in r:
                            r[screen_col] = None
        elif g7_info and g7_info.get("failed_gaps"):
            failed_gaps = g7_info["failed_gaps"]
            failed_set = set(failed_gaps)
            gaps = _pinned_gate_gaps()
            g7_name = Path(g7_info["g7_record_path"]).name
            g7_sha = g7_info["g7_record_sha256"]
            failed_list = ",".join(str(g) for g in failed_gaps)
            control_ok = (
                True
                if not control_rows
                else control_accept(
                    control_rows,
                    run_class="RELEASE",
                    g7_record_path=g7_record_path,
                    expected_file_hashes=expected_file_hashes,
                    expected_gate_record_sha256=expected_gate_sha,
                )
            )
            for r in rows:
                gidx = (
                    epoch_sso_gap_index(r["reception_mjd_tdb"], gaps)
                    if r.get("in_sso_observation_gap") is True
                    else None
                )
                in_failed_gap = r.get("in_sso_observation_gap") is True and (gidx is None or gidx in failed_set)
                if in_failed_gap or not control_ok:
                    r["test"] = cfg.NOT_TESTABLE
                    r["reason"] = (
                        f"GAIA_G7_GAP_FAILED: gap={gidx} record={g7_name} sha256={g7_sha}"
                        if in_failed_gap
                        else f"SSO_CONTROL_NOT_ACCEPTED; GAIA_G7_GAP_FAILED: failed_gaps={failed_list} record={g7_name} sha256={g7_sha}"
                    )
                    for screen_col in ("repo_screen_n", "repo_screen_nearest", "repo_screen_sep_arcsec"):
                        if screen_col in r:
                            r[screen_col] = None
    moving = {}
    for row in rows:
        key = (row["source_id"], row["transit_id"])
        if None in key:
            raise ValueError("Null key in ('source_id', 'transit_id').")
        if key in moving:
            raise ValueError(f"Duplicate key {key} in ('source_id', 'transit_id').")
        moving[key] = row
    if marked_rows is not None:
        if moving.keys() - {(row["source_id"], row["transit_id"]) for row in marked_rows}:
            raise ValueError("Moving-object results include a transit not present in the marked table.")
    return moving


def sso_leave_one_out(rows):
    # Work in batches, retaining only an error and bracket class per unique epoch.
    errors = np.empty(max(len(rows) - 2, 0), dtype=float)
    bins = np.empty(len(errors), dtype=np.uint8)
    for start in range(0, len(errors), GAIA_SSO_BATCH):
        end = min(start + GAIA_SSO_BATCH, len(errors))
        left, keep, right = rows[start:end], rows[start+1:end+1], rows[start+2:end+2]
        width = right[:, 0] - left[:, 0]
        bins[start:end] = np.searchsorted([1/1440, 1/24, GAIA_SSO_MAX_GAP_D], width)
        use = width <= GAIA_SSO_MAX_GAP_D
        pos, _ = sso_hermite(keep[use, 0], left[use], right[use])
        block = errors[start:end]
        block[use] = np.linalg.norm(pos - keep[use, 1:4], axis=1)
        block[~use] = np.nan

    def stats(values):
        percentiles = (dict(zip(GAIA_SSO_ERROR_STATS,
                                np.percentile(values, [50, 95, 99, 100]).tolist()))
                       if len(values) else None)
        return dict(n=len(values), error_au=percentiles)

    overall = stats(errors[bins < 3])
    return dict(**overall, n_unique=len(rows), n_edge_excluded=min(2, len(rows)),
                n_wide_bridge_excluded=int(np.count_nonzero(bins == 3)),
                by_bridge={label: stats(errors[bins == i]) for i, label in enumerate(GAIA_SSO_BRIDGES)},
                proposed_limit_au=float(GAIA_SSO_ERROR_LIMIT_AU), status="PROPOSED",
                meets_proposed_limit=(bool(overall["error_au"]["max"] <= GAIA_SSO_ERROR_LIMIT_AU)
                                      if overall["error_au"] is not None else None))


def sso_batch_matrix(batch):
    if any(column.null_count for column in batch.columns):
        raise GaiaSSOError("Null SsoObservation Gaia state")
    rows = np.column_stack([column.to_numpy(zero_copy_only=True) for column in batch.columns])
    if not np.isfinite(rows).all():
        raise GaiaSSOError("Nonfinite SsoObservation Gaia state")
    return rows


def sso_unique_states(raw_path, unique_path, n):
    raw = np.memmap(raw_path, dtype="float64", mode="r", shape=(n, 7))
    # Sort on native epochs so an input duplicate is judged before conversion and rounding.
    order = np.argsort(raw[:, 0], kind="stable")
    count, previous = 0, None
    with unique_path.open("xb") as stream:
        for start in range(0, n, GAIA_SSO_BATCH):
            rows = raw[order[start:start+GAIA_SSO_BATCH]]
            distinct = np.r_[True, rows[1:, 0] != rows[:-1, 0]]
            if previous is not None and previous[0] == rows[0, 0]:
                if np.any(previous != rows[0]):
                    raise GaiaSSOError("Conflicting Gaia states at one SsoObservation epoch")
                distinct[0] = False
            same = ~distinct[1:]
            if np.any(rows[1:][same] != rows[:-1][same]):
                raise GaiaSSOError("Conflicting Gaia states at one SsoObservation epoch")
            sso_tdb_state(rows[distinct]).tofile(stream)
            count += int(np.count_nonzero(distinct))
            previous = rows[-1].copy()
    return np.memmap(unique_path, dtype="float64", mode="r", shape=(count, 7))


def build_sso_gaia(output, *, sample_files=None, store=None, data_root=None):
    """Build a local, create-only input from verified staged bytes, without candidate data."""
    from . import fetch_bucket as bucket, fetch_esa_full as full, fetch_routed as routed

    if output.exists() or output.is_symlink():
        raise FileExistsError(output)
    with routed.private_workspace(output.parent, data_root, prefix="gaia-sso-") as temp:
        store = bucket.GCS() if store is None else store
        product = full.PRODUCTS["SsoObservation"]
        indexes, digest = routed.sso_snapshot(store, product)
        inventory = routed.sso_inventory(indexes, product)
        if sample_files is not None and not 0 < sample_files < len(inventory):
            raise ValueError("A diagnostic SSO sample must be a nonempty proper subset of the pinned inventory")
        paths = sorted(inventory)[:sample_files]
        receipts = {path: routed.sso_staged_receipt(store, path, inventory[path]) for path in paths}
        stop = Event()
        root = Path(temp)
        raw, staged = root / "raw.bin", root / "staged.parquet"
        counts = {}
        with raw.open("xb") as stream:
            for path, receipt in receipts.items():
                routed.sso_read_file(store, path, inventory[path], receipt, staged, stop)
                with pq.ParquetFile(staged, page_checksum_verification=True) as parquet:
                    schema = parquet.schema_arrow
                    if any(schema.names.count(k) != 1 or schema.field(k).type != pa.float64()
                           for k in GAIA_SSO_COLUMNS):
                        raise GaiaSSOError("Expected seven unique float64 SsoObservation Gaia columns")
                    n = 0
                    for batch in parquet.iter_batches(columns=GAIA_SSO_COLUMNS, batch_size=GAIA_SSO_BATCH):
                        sso_batch_matrix(batch).tofile(stream)
                        n += len(batch)
                    if not n or n != parquet.metadata.num_rows:
                        raise GaiaSSOError("Empty or incomplete SsoObservation data file")
                    counts[path] = n
                staged.unlink()
        rows = sso_unique_states(raw, root / "unique.bin", sum(counts.values()))
        SsoGaiaTrajectory(rows)
        proof = dict(version=1, source=GAIA_POSITION_SOURCE_SSO, max_gap_days=GAIA_SSO_MAX_GAP_D,
                     scope="COMPLETE" if sample_files is None else "SAMPLE",
                     indexes={name: body.decode("ascii") for name, body in indexes.items()},
                     index_receipt_sha256=digest, inventory_files=len(inventory),
                     files={path: dict(receipt, rows=counts[path]) for path, receipt in receipts.items()},
                     input_rows=sum(counts.values()), unique_epochs=len(rows), validation=sso_leave_one_out(rows),
                     first_mjd_tdb=float(rows[0, 0] + GAIA_MJD_ZERO),
                     last_mjd_tdb=float(rows[-1, 0] + GAIA_MJD_ZERO))
        schema = GAIA_SSO_SCHEMA.with_metadata({b"gaia_sso_trajectory": json.dumps(
            proof, sort_keys=True, allow_nan=False).encode()})
        output.parent.mkdir(parents=True, exist_ok=True)
        # atomic-publication: output
        with TemporaryDirectory(prefix=".gaia-sso-", dir=output.parent) as publish:
            part = Path(publish) / output.name
            with pq.ParquetWriter(part, schema, compression="zstd", write_page_checksum=True) as writer:
                for start in range(0, len(rows), GAIA_SSO_BATCH):
                    chunk = rows[start:start+GAIA_SSO_BATCH]
                    writer.write_batch(pa.record_batch([pa.array(col) for col in chunk.T], schema=schema))
            with pq.ParquetFile(part, page_checksum_verification=True) as parquet:
                n_written = sum(len(batch) for batch in parquet.iter_batches(batch_size=GAIA_SSO_BATCH))
                if n_written != len(rows):
                    raise GaiaSSOError("Gaia trajectory output row count mismatch")
            output.hardlink_to(part)
    return proof


def reject_sso_json_constant(value):
    raise GaiaSSOError(f"Nonfinite SsoObservation Gaia trajectory metadata: {value}")


def sso_json_float(value):
    number = float(value)
    if not math.isfinite(number):
        reject_sso_json_constant(value)
    return number


def sso_counts_valid(record, keys):
    return all(type(record.get(key)) is int and record[key] >= 0 for key in keys)


def sso_error_stats_valid(record):
    if not isinstance(record, dict) or not sso_counts_valid(record, ("n",)) or "error_au" not in record:
        return False
    errors = record["error_au"]
    if record["n"] == 0:
        return errors is None
    try:
        return (isinstance(errors, dict) and errors.keys() == set(GAIA_SSO_ERROR_STATS)
                and all(type(value) in (int, float) and math.isfinite(value) and value >= 0
                        for value in errors.values()))
    except OverflowError:
        return False


def load_sso_gaia(path, *, allow_sample=False):
    from . import fetch_esa_full as full, fetch_routed as routed

    with pq.ParquetFile(path, page_checksum_verification=True) as parquet:
        schema = parquet.schema_arrow
        if not schema.equals(GAIA_SSO_SCHEMA):
            raise GaiaSSOError("Invalid SsoObservation Gaia trajectory schema")
        try:
            proof = json.loads((schema.metadata or {}).get(b"gaia_sso_trajectory", b"null"),
                               parse_constant=reject_sso_json_constant, parse_float=sso_json_float)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise GaiaSSOError("Malformed SsoObservation Gaia trajectory JSON") from exc
        if (not isinstance(proof, dict) or type(proof.get("version")) is not int or proof["version"] != 1
                or proof.get("source") != GAIA_POSITION_SOURCE_SSO
                or proof.get("max_gap_days") != GAIA_SSO_MAX_GAP_D
                or not isinstance(proof.get("index_receipt_sha256"), str)
                or not re.fullmatch(r"[a-f0-9]{64}", proof["index_receipt_sha256"])
                or proof.get("scope") not in (("COMPLETE", "SAMPLE") if allow_sample else ("COMPLETE",))):
            raise GaiaSSOError("Invalid or incomplete SsoObservation Gaia trajectory proof")
        indexes, files, validation = (proof.get(key) for key in ("indexes", "files", "validation"))
        if (not all(isinstance(part, dict) for part in (indexes, files, validation))
                or set(indexes) != set(full.INDEX_NAMES)
                or not all(isinstance(value, str) for value in indexes.values())):
            raise GaiaSSOError("Malformed SsoObservation Gaia trajectory proof")
        inventory = routed.sso_inventory({k: v.encode("ascii") for k, v in indexes.items()},
                                         full.PRODUCTS["SsoObservation"])
        paths = sorted(inventory)
        expected = paths if proof["scope"] == "COMPLETE" else paths[:len(files)]
        if not sso_counts_valid(proof, ("inventory_files", "unique_epochs", "input_rows")):
            raise GaiaSSOError("Invalid SsoObservation Gaia trajectory counts")
        if (not files or set(files) != set(expected) or proof["inventory_files"] != len(inventory)
                or proof["scope"] == "SAMPLE" and len(files) >= len(inventory)):
            raise GaiaSSOError("Gaia trajectory scope disagrees with the pinned SsoObservation inventory")
        for uri, record in files.items():
            full.validate_stage_receipt(record, inventory[uri])
            if not sso_counts_valid(record, ("rows",)) or not record["rows"]:
                raise GaiaSSOError("Invalid staged SsoObservation row count")
        n = parquet.metadata.num_rows
        bridge = validation.get("by_bridge")
        if (not 2 <= n == proof["unique_epochs"] <= proof["input_rows"]
                or proof["input_rows"] != sum(record["rows"] for record in files.values())
                or not sso_counts_valid(validation, ("n_unique", "n", "n_edge_excluded", "n_wide_bridge_excluded"))
                or validation["n_edge_excluded"] != 2
                or not isinstance(bridge, dict) or bridge.keys() != set(GAIA_SSO_BRIDGES)
                or not all(map(sso_error_stats_valid, bridge.values()))
                or sum(stats["n"] for stats in bridge.values()) != validation["n"]
                or not sso_error_stats_valid(validation)
                or validation.get("status") != "PROPOSED" or validation["n_unique"] != n
                or validation.get("proposed_limit_au") != GAIA_SSO_ERROR_LIMIT_AU
                or validation["n"] + validation["n_edge_excluded"] + validation["n_wide_bridge_excluded"] != n):
            raise GaiaSSOError("Gaia trajectory counts or validation proof do not agree")
        expected_meets = (bool(validation["error_au"]["max"] <= GAIA_SSO_ERROR_LIMIT_AU)
                          if validation["n"] else None)
        if "meets_proposed_limit" not in validation or validation["meets_proposed_limit"] is not expected_meets:
            raise GaiaSSOError("Gaia trajectory validation disagrees with proposed limit")
        rows = np.empty((n, 7), dtype=float)
        offset = 0
        for batch in parquet.iter_batches(batch_size=GAIA_SSO_BATCH):
            rows[offset:offset+len(batch)] = sso_batch_matrix(batch)
            offset += len(batch)
        if (offset != n or proof.get("first_mjd_tdb") != rows[0, 0] + GAIA_MJD_ZERO
                or proof.get("last_mjd_tdb") != rows[-1, 0] + GAIA_MJD_ZERO):
            raise GaiaSSOError("Gaia trajectory output does not match the recorded span or count")
    return SsoGaiaTrajectory(rows), proof


def lagrange_basis(nodes):
    basis = []
    for j, node in enumerate(nodes):
        other = np.delete(nodes, j)
        basis.append(Polynomial.fromroots(other) / np.prod(node-other))
    return basis


def stormer_weights():
    # Integrate each interpolating acceleration basis against 1-|s| on [-1,1].
    left, right = Polynomial([1, 1]), Polynomial([1, -1])
    return np.array([(p*left).integ()(0) - (p*left).integ()(-1) +
                     (p*right).integ()(1) - (p*right).integ()(0)
                     for p in lagrange_basis(-np.arange(8, dtype=float))])


STORMER = stormer_weights()
STORMER_RINGS = np.array([np.roll(STORMER[::-1], i+1) for i in range(len(STORMER))])
CUBIC = lagrange_basis(np.arange(-1, 3, dtype=float))


def forces(x, bodies, gm, limits=None, bad=None):
    a = np.zeros_like(x)
    for k, (body, mass) in enumerate(zip(bodies, gm)):
        if mass == 0:
            continue
        dx = body[:, None] - x
        d2 = np.einsum("ij,ij->j", dx, dx)
        if limits is not None:
            bad |= (d2 < limits[k]) | ~np.isfinite(d2)
            # Only rejected tracks can meet this floor. They will be integrated afresh.
            d2 = np.maximum(d2, np.finfo(float).eps)
        a += dx * (mass / (d2 * np.sqrt(d2)))
    return a


def startup_step(t, h, x, v, planets, gm):
    """One vector DOP853 step to construct the multistep history."""
    dx, dv = [], []
    for c, coeff in zip(DOP853.C, DOP853.A):
        xs, vs = x.copy(), v.copy()
        for w, px, pv in zip(coeff, dx, dv):
            if w:
                xs += (h*w)*px
                vs += (h*w)*pv
        dx.append(vs)
        dv.append(forces(xs, planets(t+c*h), gm))
    return (x + h*np.einsum("i,ijk->jk", DOP853.B, dx),
            v + h*np.einsum("i,ijk->jk", DOP853.B, dv))


def lane_samples(epoch, h, x, v, end, planets, gm, limits, bad):
    """Yield cubic position nodes around each traversed step, in integration order."""
    history = np.empty((len(STORMER), *x.shape))
    sx, sv = x, v
    for k in range(len(history)):
        t = epoch-k*h
        history[-1-k] = forces(sx, planets(t), gm, limits, bad)
        if k == 0:
            r0 = sx
        if k == 1:
            rm = sx
        if k+1 < len(history):
            sx, sv = startup_step(t, -h, sx, sv, planets, gm)
    nodes = [rm, r0]
    slot = len(history) - 1
    steps = math.ceil((end-epoch)/h) + 2
    for k in range(1, steps+1):
        delta = np.einsum("i,ijk->jk", STORMER_RINGS[slot], history)
        nxt = 2*nodes[-1] - nodes[-2] + h*h*delta
        slot = (slot+1) % len(history)
        history[slot] = forces(nxt, planets(epoch+k*h), gm, limits, bad)
        nodes.append(nxt)
        if k >= 2:
            yield epoch+(k-2)*h, np.asarray(nodes)
            nodes.pop(0)


def cubic_position(nodes, fraction):
    weights = np.array([p(fraction) for p in CUBIC])
    if weights.ndim == 1:
        return np.einsum("i,ijk->jk", weights, nodes)
    return np.einsum("ik,ijk->jk", weights, nodes)


def light_directions(at, t, observers):
    """Find emission times by iterating asteroid range divided by c."""
    emission = t
    for _ in range(LIGHT_DIRECTIONS_MAX_ITER):
        rel = at(emission) - observers
        d = norm(rel)
        if np.any(~np.isfinite(d) | (d == 0)):
            raise ArithmeticError("invalid light-time geometry")
        new = t - d/C
        if np.max(abs(new-emission), initial=0) <= LIGHT_TOL_D:
            return rel/d
        emission = new
    raise ArithmeticError("asteroid light time did not converge")


def adaptive_track(epoch, x, v, lo, hi, planets, gm):
    """Dense single-particle DOP853 for orbits needing steps below MIN_STEP."""
    def rhs(t, state):
        return np.r_[state[3:], forces(state[:3, None], planets(t), gm)[:, 0]]

    branches = []
    for bound in (min(lo, epoch), max(hi, epoch)):
        if bound == epoch:
            branches.append(None)
            continue
        sol = solve_ivp(rhs, (epoch, bound), np.r_[x, v], method="DOP853",
                        rtol=2e-12, atol=2e-14, max_step=MAX_STEP, dense_output=True)
        if not sol.success:
            raise ArithmeticError(f"adaptive asteroid integration failed: {sol.message}")
        branches.append(sol.sol)

    def at(t):
        t = np.atleast_1d(t)
        if (np.any(t < min(lo, epoch)) or np.any(t > max(hi, epoch))):
            raise EmissionOutsideIntegration("asteroid emission outside integration interval")
        pos = np.repeat(x[:, None], len(t), axis=1)
        for idx, sol in zip((t < epoch, t > epoch), branches):
            if np.any(idx):
                pos[:, idx] = sol(t[idx])[:3]
        return pos
    return at


@dataclass
class Query:
    event: int
    t: float
    gaia: np.ndarray
    star: np.ndarray | None


def sample_lane(epoch, step, x, v, speed, queries, controls, planets, gm=GM):
    """Return vector-lane hits and the mask of tracks needing reintegration."""
    bad = np.zeros(x.shape[1], dtype=bool)
    # Bound one-step travel and the local encounter dynamical time. A track
    # entering this margin is recomputed from its original osculating state.
    body_speed = norm(planets(epoch, 1).T)
    limits = np.maximum(2*step*(1.25*speed[None, :] + body_speed[:, None]),
                        ((gm[:, None]*step**2)/PERIHELION_STEP**2)**(1/3))
    limits[0] = ((gm[0]*step**2)/PERIHELION_STEP**2)**(1/3) * 0.85
    limits **= 2
    hits = []
    prefilter = chord(cfg.SSO_PREFILTER_ARCSEC)
    for sign in (-1, 1):
        ordered = sorted((q for q in queries if (q.t >= epoch) == (sign == 1)),
                         key=lambda q: (sign*q.t, q.event))
        if not ordered:
            continue
        h = step * sign
        j = 0
        for start, nodes in lane_samples(epoch, h, x, v, ordered[-1].t, planets, gm, limits, bad):
            if j == len(ordered):
                break
            if (ordered[j].t-start)/h > 1:
                continue
            # The derivative of the cubic is in the convex hull of its
            # Bernstein derivative coefficients. Each is bounded by 34/6
            # times the largest adjacent node displacement per unit step.
            active = np.flatnonzero(~bad)
            if not len(active):
                break
            on_track = nodes if len(active) == len(bad) else nodes[:, :, active]
            dv = np.diff(on_track, axis=0)
            max_speed = (34/6) * np.max(np.sqrt(np.einsum("ijk,ijk->ik", dv, dv))) / step
            beta = max_speed / C
            if not np.isfinite(beta) or beta >= 1:
                bad[active] = True
                break
            radius = prefilter + 2*beta/(1-beta)
            while j < len(ordered) and (ordered[j].t-start)/h <= 1:
                q = ordered[j]
                frac = (q.t-start)/h
                if q.star is None:
                    track = np.array([controls[q.event]])
                    track = track[~bad[track]]
                else:
                    rec = cubic_position(on_track, frac) - q.gaia[:, None]
                    dist, idx = in_cone(rec, q.star, radius)
                    # Interpolation has at least one full step of padding on
                    # both sides. Tracks that can exceed it need dense output.
                    long_delay = dist/(C-max_speed) >= step
                    bad[active[long_delay]] = True
                    track = active[idx[~bad[active[idx]]]]
                if len(track):
                    local = nodes[:, :, track]
                    d0 = norm(cubic_position(local, frac) - q.gaia[:, None])
                    within = d0/(C-max_speed) < step
                    bad[track[~within]] = True
                    if np.any(within):
                        local = local[:, :, within]
                        try:
                            xyz = light_directions(lambda t: cubic_position(local, (t-start)/h),
                                                   q.t, q.gaia[:, None])
                        except ArithmeticError:
                            bad[track[within]] = True
                        else:
                            hits.extend(query_hits(q, track[within], xyz))
                j += 1
        if j != len(ordered) and not bad.all():
            raise ArithmeticError("incomplete asteroid integration window")
    return [row for row in hits if not bad[row[1]]], bad


def query_hits(query, indices, vectors):
    if query.star is None:
        return [(query.event, int(indices[0]), vectors[:, 0])]
    sep = separation(vectors, query.star[:, None])
    return [(query.event, int(i), float(s)) for i, s in zip(indices, sep)
            if s <= cfg.SSO_PREFILTER_ARCSEC]


def lane_step(q):
    limit = PERIHELION_STEP * np.sqrt(q**3/GM[0])
    return MAX_STEP / 2**np.maximum(0, np.ceil(np.log2(MAX_STEP/limit)))


def screen_group(epoch, elements, step, queries, controls, planets, *, defer_adaptive=False):
    """Propagate one epoch/step group and return perturbation and repo hits.

    With defer_adaptive the dense single-orbit reintegrations are not run here but returned
    as pending work items, each run later by adaptive_orbit with the same inputs, so a
    process pool can spread them over workers (movaud1b). The arithmetic is unchanged.
    """
    orbits = Orbits(elements)
    xyz, vel = orbits.initial_state()
    xyz += planets(epoch)[0, :, None]
    vel += planets(epoch, 1)[0, :, None]
    repo = [(q.event, i, s) for q in queries if q.star is not None
            for i, s in orbits.repo_screen(q.t-epoch, q.star, q.gaia-planets(q.t)[0])]
    hits = []
    keep = np.arange(len(elements))
    # If only a few tracks fail a lane, avoid repeatedly integrating them at
    # a common small step. Dense adaptive integration is cheaper in this case.
    while step >= MIN_STEP and len(keep) >= 16:
        control_local = {j: int(np.searchsorted(keep, i)) for j, i in controls.items()
                         if i in keep}
        wanted = [q for q in queries if q.star is not None or q.event in control_local]
        rows, bad = sample_lane(epoch, step, xyz[:, keep], vel[:, keep],
                                orbits.speed[keep], wanted, control_local, planets)
        hits.extend((j, int(keep[i]), value) for j, i, value in rows)
        keep = keep[bad]
        step /= 2
    pending = []
    for i in keep:
        wanted = [q for q in queries if q.star is not None or controls[q.event] == i]
        if not wanted:
            continue
        span = 2*(orbits.a[i]*(1+orbits.e[i])+3)/C
        pending.append((int(i), xyz[:, i].copy(), vel[:, i].copy(), span, wanted))
    if defer_adaptive:
        return hits, repo, pending
    missing = {}
    for i, x, v, span, wanted in pending:
        rows, reason = adaptive_orbit(epoch, i, x, v, span, wanted, planets)
        if reason is not None:
            missing[i] = reason
        hits.extend(rows)
    return hits, repo, len(pending), missing


def adaptive_orbit(epoch, i, x, v, span, wanted, planets):
    """Dense reintegration of one orbit that failed every lane; return (hits, failure reason)."""
    ts = np.array([q.t for q in wanted])
    obs = np.array([q.gaia for q in wanted]).T
    lo, hi = min(ts)-span, max(ts)
    try:
        for bound in (lo, lo - ADAPTIVE_RETRY_MARGIN):
            try:
                at = adaptive_track(epoch, x, v, bound, hi, planets, GM)
                directions = light_directions(at, ts, obs)
            except EmissionOutsideIntegration:
                if bound != lo:
                    raise
            else:
                break
    except ArithmeticError as exc:
        return [], str(exc)
    hits = []
    for q, d in zip(wanted, directions.T):
        hits.extend(query_hits(q, [i], d[:, None]))
    return hits, None


def init_pool(queries, controls, planets):
    global WORK_QUERIES, WORK_CONTROLS, WORK_PLANETS
    WORK_QUERIES, WORK_CONTROLS, WORK_PLANETS = queries, controls, planets


def screen_chunk(task):
    """Lane phase of one chunk; dense reintegrations come back as pending items (local index)."""
    indices, epoch, elements, step = task
    local = {int(i): j for j, i in enumerate(indices) if i in WORK_CONTROLS}
    controls = {WORK_CONTROLS[i]: local[i] for i in local}
    queries = [q for q in WORK_QUERIES if q.star is not None or q.event in controls]
    if not queries:
        return [], [], 0, {}, []
    hits, repo, pending = screen_group(epoch, elements, step, queries, controls, WORK_PLANETS,
                                       defer_adaptive=True)
    # Each pending item carries only the control events of its own orbit (zero or one), never
    # the list of all marked events: at the full run list that list held about 163,000 indices
    # per queued task, 17 to 45 GiB in the parent (movscale1). screen_adaptive rebuilds the same
    # wanted list from WORK_QUERIES, in the same order.
    return ([(j, int(indices[i]), s) for j, i, s in hits],
            [(j, int(indices[i]), s) for j, i, s in repo], len(pending), {},
            [(i, x, v, span, tuple(e for e, k in controls.items() if k == i))
             for i, x, v, span, _ in pending])


def adaptive_queries(own_controls):
    """Rebuild screen_group's wanted list: every marked query plus the orbit's own controls."""
    return [q for q in WORK_QUERIES if q.star is not None or q.event in own_controls]


def screen_adaptive(task):
    epoch, i, x, v, span, own_controls = task
    return adaptive_orbit(epoch, i, x, v, span, adaptive_queries(own_controls), WORK_PLANETS)


def screen_catalogue(cat, epoch, queries, controls, planets, workers, *, started=None):
    """Stream process-sized MPC chunks. Return only prefilter and diagnostic hits.

    The lane phase of every chunk runs through pool.map. Each orbit that needs dense
    reintegration becomes its own pool task as soon as its chunk returns, so one chunk with
    hundreds of such orbits no longer runs them on a single worker (movaud1b: one R100c chunk
    held 470 of them, about 1,360 s serial). Results are merged in the original chunk and
    orbit order, so every output keeps the order of the one-task-per-chunk design.
    """
    groups = defaultdict(list)
    steps = lane_step(cat.elements[:, 6]*(1-cat.elements[:, 4]))
    for i, (t, step) in enumerate(zip(epoch, steps)):
        groups[(t, step)].append(i)
    chunk_index = []

    def tasks():
        for (t, step), ids in groups.items():
            for j in range(0, len(ids), MPC_CHUNK):
                idx = np.array(ids[j:j+MPC_CHUNK])
                chunk_index.append((idx, float(t)))
                yield idx, float(t), cat.elements[idx], float(step)

    chunk_sizes = [min(MPC_CHUNK, len(ids)-j) for ids in groups.values()
                   for j in range(0, len(ids), MPC_CHUNK)]
    chunks = objects = prefilter = 0
    last = started
    hits, repo, adaptive, missing = defaultdict(list), defaultdict(list), 0, {}
    control_map = {orbit: event for orbit, event in controls}
    control_events = set(control_map.values())
    lane_results = []

    def report(now):
        elapsed = now - started
        remaining = elapsed * (len(cat.packed) - objects) / objects if objects else 0
        log_progress(f"catalogue screening: chunks {chunks}/{len(chunk_sizes)} done, "
                     f"objects {objects}/{len(cat.packed)} done, elapsed {elapsed:.0f}s, "
                     f"ETA {remaining:.0f}s, {prefilter} prefilter hits")

    def merge(block):
        nonlocal chunks, objects, prefilter, adaptive, last
        while chunks < len(lane_results):
            size, idx, h, r, a, failed, futures = lane_results[chunks]
            if not block and not all(f.done() for _, f in futures):
                return
            h = list(h)
            failed = dict(failed)
            for orbit, fut in futures:
                rows, reason = fut.result()
                h.extend((j, int(idx[i]), value) for j, i, value in rows)
                if reason is not None:
                    failed[int(idx[orbit])] = reason
            lane_results[chunks] = None
            for j, i, value in h:
                hits[j].append((i, value))
                if started is not None and j not in control_events:
                    prefilter += 1
            for j, i, value in r:
                repo[j].append((i, value))
            adaptive += a
            missing.update(failed)
            chunks += 1
            objects += size
            if started is not None and chunks < len(chunk_sizes):
                now = time.monotonic()
                if now - last >= PROGRESS_INTERVAL:
                    report(now)
                    last = now

    with ProcessPoolExecutor(max_workers=workers, initializer=init_pool,
                             initargs=(queries, control_map, planets)) as pool:
        # map preserves task order, so the parent can pair each result with its size.
        for k, (size, (h, r, a, failed, pending)) in enumerate(
                zip(chunk_sizes, pool.map(screen_chunk, tasks()), strict=True)):
            idx, t = chunk_index[k]
            futures = [(i, pool.submit(screen_adaptive, (t, i, x, v, span, own_controls)))
                       for i, x, v, span, own_controls in pending]
            lane_results.append((size, idx, h, r, a, failed, futures))
            merge(block=False)
        merge(block=True)
    if started is not None:
        report(time.monotonic())
    return hits, repo, adaptive, missing


I, F, S, B = pa.int64(), pa.float64(), pa.string(), pa.bool_()
MOVING = pa.schema([
    ("source_id", I), ("transit_id", I), ("test", S), ("reason", S),
    ("n_prefilter", I), ("n_horizons", I), ("nearest_object", S),
    ("nearest_sep_arcsec", F), ("nearest_v", F),
    pa.field("nearest_unc_arcsec", F, metadata={"meaning": "one third of Horizons 3-sigma semimajor axis"}),
    ("sso_transit_match", B), ("repo_screen_n", I), ("repo_screen_nearest", S),
    ("repo_screen_sep_arcsec", F), ("gaia_position_source", S), ("in_sso_observation_gap", B),
    pa.field(
        "reception_mjd_tdb",
        F,
        metadata={
            "meaning": "Gaia spacecraft reception epoch evaluated by Test 3 SPICE position provider",
            "scale": "TDB",
            "offset": "MJD (JD - 2400000.5)",
        },
    ),
    ("nearest_reason", S),
])
OBJECTS = pa.schema([
    ("source_id", I), ("transit_id", I), ("mpc_packed", S), ("horizons_target", S),
    ("predicted_sep_arcsec", F), ("reception_mjd_tdb", F), ("reception_mjd_utc", F),
    ("horizons_ra_deg", F), ("horizons_dec_deg", F), ("horizons_sep_arcsec", F),
    ("horizons_v", F), ("horizons_unc_3sigma_arcsec", F), ("reason", S),
    ("gaia_position_source", S), ("in_sso_observation_gap", B),
])
CONTROL = pa.schema([
    ("mpc_number", I), ("mpc_packed", S), ("reception_mjd_tdb", F), ("reception_mjd_utc", F),
    ("predicted_ra_deg", F), ("predicted_dec_deg", F), ("horizons_ra_deg", F),
    ("horizons_dec_deg", F), ("sep_arcsec", F), ("agrees", B), ("reason", S),
    ("gaia_position_source", S), ("in_sso_observation_gap", B),
])


def control_draw(cat):
    population = sorted((number, i) for i, packed in enumerate(cat.packed.tolist())
                        if (number := numbered(packed)) is not None)
    if len(population) < cfg.SSO_CONTROL_N:
        raise ValueError("MPCORB has too few numbered orbits for the fixed SSO control")
    rng = np.random.default_rng(cfg.SSO_CONTROL_SEED)
    indices = rng.choice(len(population), cfg.SSO_CONTROL_N, replace=False)
    # Uniform draw over the half-open interval [CONTROL_START, CONTROL_STOP) in UTC -> TDB MJD
    # (CONTROL_START inclusive, CONTROL_STOP exclusive via Generator.uniform).
    with iers.conf.set_temp("auto_download", False):
        bounds = Time([CONTROL_START, CONTROL_STOP], format="iso", scale="utc").tdb.mjd
    return [population[j] for j in indices], rng.uniform(*bounds, size=cfg.SSO_CONTROL_N)


def utc_mjd(tdb):
    with iers.conf.set_temp("auto_download", False):
        return Time(tdb, format="mjd", scale="tdb").utc.mjd


def _direction_to_ra_dec(vec):
    ra = float(np.rad2deg(np.arctan2(vec[1], vec[0])) % FULL_CIRCLE_DEG)
    if ra >= FULL_CIRCLE_DEG:
        ra = 0.0
    dec = float(np.rad2deg(np.arcsin(np.clip(vec[2], -1, 1))))
    return ra, dec


def evaluate_controls(horizons, cat, draw, times, hits, problems, n_marked):
    utc = utc_mjd(times)
    progress = getattr(horizons, "progress", None)
    n_requests = sum(j + n_marked not in problems for j in range(min(len(draw), len(utc))))
    if progress is not None:
        progress.total += n_requests
    rows = []
    request = 0
    for j, ((number, orbit), t, ut) in enumerate(zip(draw, times, utc)):
        event = j + n_marked
        row = dict(mpc_number=number, mpc_packed=str(cat.packed[orbit]),
                   reception_mjd_tdb=float(t), reception_mjd_utc=float(ut))
        if event in problems:
            row["reason"] = problems[event]
        else:
            request += 1
            ((i, predicted),) = hits[event]
            if i != orbit:
                raise ValueError("incorrect control MPCORB orbit")
            row["predicted_ra_deg"], row["predicted_dec_deg"] = _direction_to_ra_dec(predicted)
            try:
                ((ra, dec, _, _),) = horizons.observer(
                    str(number), [ut], photometry=False, request_class=horizons_egress.HORIZONS_CONTROL_CLASS,
                )
            except HorizonsProtocolError as exc:
                stop_horizons_control(exc, request, n_requests)
            except HorizonsError as exc:
                row["reason"] = str(exc)
            else:
                sep = float(separation(predicted, direction(ra, dec)))
                row.update(horizons_ra_deg=ra, horizons_dec_deg=dec, sep_arcsec=sep,
                           agrees=sep <= cfg.SSO_CONTROL_ARCSEC)
        rows.append(row)
    return rows


def _control_row_unverified_gap(row):
    if row.get("in_sso_observation_gap") is True:
        return True
    if "in_sso_observation_gap" in row and row["in_sso_observation_gap"] is not False:
        return True
    if row.get("gaia_position_source") is not None and row.get("in_sso_observation_gap") is not False:
        return True
    return False


def control_agree_count(
    rows,
    *,
    run_class=None,
    g7_record_path=None,
    expected_file_hashes=None,
    expected_gate_record_sha256=None,
):
    """Count agreeing control rows, excluding unverified or G7-failed in-gap controls in RELEASE."""
    active_run_class = resolve_g7_run_class(run_class)
    if active_run_class != "RELEASE":
        return sum(row.get("agrees") is True for row in rows)
    if not any(row.get("in_sso_observation_gap") is True for row in rows):
        return sum(row.get("agrees") is True and not _control_row_unverified_gap(row) for row in rows)
    try:
        g7_info = require_g7_for_release(
            [],
            control_rows=rows,
            g7_record_path=g7_record_path,
            expected_file_hashes=expected_file_hashes,
            expected_gate_record_sha256=expected_gate_record_sha256,
        )
    except GaiaSSOError:
        return sum(row.get("agrees") is True and not _control_row_unverified_gap(row) for row in rows)
    failed_gaps = set(g7_info.get("failed_gaps") or ())
    if not failed_gaps:
        return sum(row.get("agrees") is True for row in rows)
    gaps = _pinned_gate_gaps()
    count = 0
    for row in rows:
        if row.get("agrees") is not True:
            continue
        if row.get("in_sso_observation_gap") is True:
            gidx = epoch_sso_gap_index(row["reception_mjd_tdb"], gaps)
            if gidx is None or gidx in failed_gaps:
                continue
        elif _control_row_unverified_gap(row):
            continue
        count += 1
    return count


def control_accept(
    rows,
    *,
    run_class=None,
    g7_record_path=None,
    expected_file_hashes=None,
    expected_gate_record_sha256=None,
):
    # Missing or unverified in-gap comparisons do not shrink the preregistered denominator.
    n_agree = control_agree_count(
        rows,
        run_class=run_class,
        g7_record_path=g7_record_path,
        expected_file_hashes=expected_file_hashes,
        expected_gate_record_sha256=expected_gate_record_sha256,
    )
    return len(rows) == cfg.SSO_CONTROL_N and n_agree / cfg.SSO_CONTROL_N >= cfg.SSO_CONTROL_SHARE


def canonical_prefilter_batches(cat, marks, positions, hits, *, exclude_orbits=frozenset()):
    """Build deterministic canonical prefilter batches and sorted triples, independent of cache state."""
    events = sorted(j for j in positions if j < len(marks))
    utc = dict(zip(events, utc_mjd([positions[j][0] for j in events]), strict=True)) if events else {}
    date_keys = {j: f"{ut + JD_MJD:.9f}" for j, ut in utc.items()}
    triples_map = {}
    by_command = defaultdict(dict)
    cmd_target = {}
    for j in events:
        if j not in hits:
            continue
        ep = date_keys[j]
        for orbit, sep in hits[j]:
            if orbit in exclude_orbits:
                continue
            target = designation(str(cat.packed[orbit]), cat.labels[orbit])
            cmd = observer_command(target)
            pair = (cmd, ep)
            if pair not in triples_map or sep < triples_map[pair]:
                triples_map[pair] = float(sep)
            if ep not in by_command[cmd]:
                by_command[cmd][ep] = float(utc[j])
            cmd_target[cmd] = target
    triples = [
        dict(command=cmd, epoch_jd_utc=ep, predicted_sep_arcsec=triples_map[(cmd, ep)])
        for cmd, ep in sorted(triples_map)
    ]
    batches = []
    for cmd in sorted(by_command):
        target = cmd_target[cmd]
        eps = sorted(by_command[cmd])
        for start in range(0, len(eps), BATCH_EPOCHS):
            chunk = eps[start:start + BATCH_EPOCHS]
            params = observer_request_params(target, chunk, photometry=True)
            batches.append(dict(
                command=cmd,
                target=target,
                epochs_jd_utc=chunk,
                epochs_utc_mjd=[by_command[cmd][ep] for ep in chunk],
                params_sha256=horizons_params_key(params),
            ))
    return batches, triples


def _object_row(mark, packed, target, predicted_sep, tdb_mjd, utc_val, result, error, *, direct_reason=None):
    row = dict(source_id=mark["source_id"], transit_id=mark["transit_id"],
               mpc_packed=packed, horizons_target=target, predicted_sep_arcsec=predicted_sep,
               reception_mjd_tdb=tdb_mjd, reception_mjd_utc=float(utc_val))
    if result is None:
        row["reason"] = error
        return row
    ra, dec, v, unc = result
    sep = float(separation(direction(ra, dec), direction(mark["ra"], mark["dec"])))
    if direct_reason is not None and sep > cfg.SSO_PREFILTER_ARCSEC:
        return None
    missing = [key for key, value in (("V", v), ("3SIGMA_UNCERTAINTY", unc)) if value is None]
    reasons = ["MISSING_" + "_AND_".join(missing)] if missing else []
    if direct_reason is not None:
        reasons.append("MPCORB_PROPAGATION_FAILED: " + direct_reason)
    row.update(horizons_ra_deg=ra, horizons_dec_deg=dec, horizons_sep_arcsec=sep,
               horizons_v=v, horizons_unc_3sigma_arcsec=unc, reason="; ".join(reasons) or None)
    return row


def evaluate_objects(horizons, cat, marks, times, hits, direct=None):
    """Fetch exact Gaia astrometry and screen failed orbits directly when requested."""
    direct = direct or {}
    objects = defaultdict(list)
    incomplete = set()
    events = sorted(j for j in times if j < len(marks))
    utc = dict(zip(events, utc_mjd([times[j][0] for j in events]))) if events else {}
    date_keys = {j: f"{ut + JD_MJD:.9f}" for j, ut in utc.items()}
    prefilter_events = defaultdict(list)
    for j in events:
        for orbit, sep in hits.get(j, ()):
            if orbit not in direct:
                packed = str(cat.packed[orbit])
                target = designation(packed, cat.labels[orbit])
                prefilter_events[observer_command(target), date_keys[j]].append((j, orbit, packed, target, sep))
    prefilter_batches, _ = canonical_prefilter_batches(cat, marks, times, hits, exclude_orbits=set(direct))
    all_events = [(j, None) for j in events]
    progress = getattr(horizons, "progress", None)
    if progress is not None:
        progress.total += len(direct) * batch_count(len(set(date_keys.values()))) + len(prefilter_batches)
    for batch in prefilter_batches:
        try:
            results = horizons.observer(
                batch["target"], batch["epochs_utc_mjd"],
                request_class=horizons_egress.HORIZONS_PREFILTER_CLASS,
            )
        except HorizonsError as exc:
            answers = [(None, str(exc))] * len(batch["epochs_jd_utc"])
        else:
            answers = [(result, None) for result in results]
        for ep_key, (result, error) in zip(batch["epochs_jd_utc"], answers, strict=True):
            for j, _, packed, target, predicted_sep in prefilter_events[batch["command"], ep_key]:
                row = _object_row(marks[j], packed, target, predicted_sep, times[j][0], utc[j], result, error)
                objects[j].append(row)
    for i in sorted(direct):
        packed = str(cat.packed[i])
        target = designation(packed, cat.labels[i])
        date_events = defaultdict(list)
        for j, sep in all_events:
            date_events[date_keys[j]].append((j, sep))
        dates = sorted(date_events)
        epochs = [utc[date_events[key][0][0]] for key in dates]
        answers = epoch_answers(lambda batch: horizons.observer(target, batch, request_class=None),
                                epochs, split=True, progress=progress)
        for key, (result, error) in zip(dates, answers):
            for j, predicted_sep in date_events[key]:
                if result is None:
                    incomplete.add(j)
                    continue
                row = _object_row(marks[j], packed, target, predicted_sep, times[j][0], utc[j],
                                  result, error, direct_reason=direct[i])
                if row is not None:
                    objects[j].append(row)
    return objects, incomplete


def object_test(row):
    """Return whether the exact object flags the transit, or None if undecidable."""
    sep = row.get("horizons_sep_arcsec")
    if sep is None:
        return None
    v, unc = row.get("horizons_v"), row.get("horizons_unc_3sigma_arcsec")
    if v is not None and v >= cfg.SSO_MAX_V:
        return False
    allowed = cfg.SSO_MATCH_ARCSEC + min(
        cfg.SSO_UNCERTAINTY_CAP_ARCSEC, unc if unc is not None else cfg.SSO_UNCERTAINTY_CAP_ARCSEC)
    if sep > allowed:
        return False
    if v is None or (unc is None and sep > cfg.SSO_MATCH_ARCSEC):
        return None
    return True


def transit_test(control_ok, sso_match, reason, objects):
    if not control_ok:
        return cfg.NOT_TESTABLE, "SSO_CONTROL_NOT_ACCEPTED"
    # A confirmed flag needs no other answer, so it wins over missing data for other objects.
    if sso_match:
        return cfg.FAILED, "DR4_SSO_TRANSIT_ID_MATCH"
    verdicts = [object_test(row) for row in objects]
    if any(verdicts):
        return cfg.FAILED, "HORIZONS_BRIGHT_CLOSE_OBJECT"
    if reason is not None:
        return cfg.NOT_TESTABLE, reason
    if None in verdicts:
        failed = sorted({row["mpc_packed"] for row, verdict in zip(objects, verdicts)
                         if verdict is None})
        return cfg.NOT_TESTABLE, "NEEDED_HORIZONS_ANSWER_MISSING: " + ", ".join(failed)
    return cfg.PASSED, "NO_CATALOGUED_MATCH"


def transit_rows(marks, sso_ids, cat, positions, problems, objects, repo, control_ok,
                 incomplete_transits=frozenset(), *, sso_unavailable=None,
                 gaia_source=GAIA_POSITION_SOURCE_SPICE, gaia_unaccepted=None,
                 in_sso_gap=None):
    rows = []
    for j, mark in enumerate(marks):
        match = None if sso_unavailable else mark["transit_id"] in sso_ids
        candidates = objects.get(j, [])
        checked = [row for row in candidates if row.get("horizons_sep_arcsec") is not None]
        n = min(checked, key=lambda row: (row["horizons_sep_arcsec"], row["mpc_packed"]), default=None)
        r = min(repo.get(j, []), key=lambda hit: (hit[1], cat.packed[hit[0]]), default=None)
        unavailable = "; ".join(filter(None, (problems.get(j), sso_unavailable))) or None
        incomplete = j in incomplete_transits
        if incomplete:
            unavailable = "; ".join(filter(None, (unavailable, "MPCORB_PROPAGATION_INCOMPLETE")))
        if problems.get(j) == GAIA_SSO_TRAJECTORY_UNAVAILABLE or problems.get(j) in GAIA_SPICE_PROVIDER_FAILURES:
            test = cfg.NOT_TESTABLE
            reason = "; ".join(filter(None, (unavailable, None if control_ok else "SSO_CONTROL_NOT_ACCEPTED")))
        elif control_ok and gaia_unaccepted:
            test = cfg.NOT_TESTABLE
            reason = "; ".join(filter(None, (gaia_unaccepted, unavailable)))
        else:
            test, reason = transit_test(control_ok, match, unavailable, candidates)
            if not control_ok:
                reason = "; ".join(filter(None, (reason, unavailable, gaia_unaccepted)))
        unc = n.get("horizons_unc_3sigma_arcsec") if n else None
        rows.append(dict(
            source_id=mark["source_id"], transit_id=mark["transit_id"], test=test, reason=reason,
            n_prefilter=len(candidates) if j in positions and not incomplete else None,
            n_horizons=len(checked) if j in positions else None,
            nearest_object=n["mpc_packed"] if n else None,
            nearest_sep_arcsec=n["horizons_sep_arcsec"] if n else None,
            nearest_v=n.get("horizons_v") if n else None,
            nearest_unc_arcsec=unc/cfg.SSO_UNCERTAINTY_SIGMA if unc is not None else None,
            nearest_reason=n["reason"] if n else ("NO_PREFILTER_RESULT" if j not in positions else
                           "PREFILTER_INCOMPLETE" if incomplete else
                           "NO_HORIZONS_POSITION" if candidates else "NO_PREFILTER_HIT"),
            sso_transit_match=match, repo_screen_n=len(repo.get(j, [])) if j in positions else None,
            repo_screen_nearest=str(cat.packed[r[0]]) if r else None,
            repo_screen_sep_arcsec=r[1] if r else None,
            gaia_position_source=gaia_source if j in positions else None,
            in_sso_observation_gap=in_sso_gap.get(j) if in_sso_gap is not None and j in positions else None,
            reception_mjd_tdb=float(positions[j][0]) if j in positions else None,
        ))
    return rows


def read_columns(path, fields):
    schema = pq.read_schema(path)
    for name, dtype in fields:
        if name not in schema.names or schema.field(name).type != dtype:
            raise ValueError(f"{path}: expected {name} with type {dtype}")
    return pq.read_table(path, columns=[name for name, _ in fields]).to_pylist()


def read_inputs(data):
    marks = read_columns(data/"events"/"marked.parquet",
                         [("source_id", I), ("transit_id", I), ("g_time", F), ("ra", F), ("dec", F)])
    candidates = read_columns(data/"candidates"/"candidates.parquet", [("source_id", I)])
    source_ids = {row["source_id"] for row in candidates}
    if None in source_ids or len(source_ids) != len(candidates):
        raise ValueError("null or duplicate candidate ID")
    seen = set()
    for row in marks:
        key = (row["source_id"], row["transit_id"])
        if key[0] not in source_ids or key[1] is None or key in seen:
            raise ValueError("marked transit has missing ID, no candidate, or is repeated")
        seen.add(key)
    return sorted(marks, key=lambda r: (r["source_id"], r["transit_id"]))


def write_outputs(folder, moving, objects, control, summary):
    started = start_phase("writing outputs")
    for name, rows, schema in (("moving", moving, MOVING), ("objects", objects, OBJECTS),
                               ("control", control, CONTROL)):
        part = folder / (name + ".parquet.part")
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), part, compression="zstd")
        part.replace(folder / (name + ".parquet"))
    summary.setdefault("phase_seconds", {})["writing_outputs"] = time.monotonic() - started
    write_json(folder/"summary.json", summary)


def screen_positions(cat, marks, positions, controls, kernel, workers, started, *, data_root):
    queries = [Query(j, t, xyz, direction(marks[j]["ra"], marks[j]["dec"])
                     if j < len(marks) else None)
               for j, (t, xyz) in sorted(positions.items())]
    if not queries:
        return {}, {}, 0, {}
    uniq_tt, inv = np.unique(cat.epoch_tt, return_inverse=True)
    epoch_tdb = Time(uniq_tt, format="mjd", scale="tt").tdb.mjd[inv]
    span = 2*(np.max(cat.elements[:, 6]*(1+cat.elements[:, 4]))+3)/C
    epochs = [q.t for q in queries]
    # The adaptive retry extends the initial light-time bound, including its span.
    planets = planet_ephemeris(
        min(min(epochs), min(epoch_tdb))-span-ADAPTIVE_RETRY_MARGIN,
        max(max(epochs), max(epoch_tdb))+max(span, ADAPTIVE_RETRY_MARGIN), kernel, data_root)
    return screen_catalogue(cat, epoch_tdb, queries, controls, planets, workers, started=started)


def build_control_draw_binding(cat, draw, control_times, hits, problems, missing, n_marked, *,
                               mpcorb_sha256, gaia_gate_record_sha256, gaia_flp_sha256, de440s_sha256):
    """Build offline control_draw_binding.json with predicted positions before any Horizons answer."""
    control_utc = utc_mjd(control_times)
    pairs = [[observer_command(str(number)), f"{ut + JD_MJD:.9f}"]
             for (number, _), ut in zip(draw, control_utc, strict=True)]
    predicted_positions = []
    for j, ((_, orbit), (cmd, ep)) in enumerate(zip(draw, pairs, strict=True)):
        event = j + n_marked
        if event in problems or orbit in missing or event not in hits:
            pred_ra, pred_dec = None, None
        else:
            ((i, predicted),) = hits[event]
            if i != orbit:
                raise ValueError("incorrect control MPCORB orbit")
            pred_ra, pred_dec = _direction_to_ra_dec(predicted)
        predicted_positions.append(dict(
            command=cmd, epoch_jd_utc=ep, predicted_ra_deg=pred_ra, predicted_dec_deg=pred_dec,
        ))
    return dict(
        mpcorb_sha256=mpcorb_sha256,
        mpcorb_snapshot_uri=f"gs://{egress.PRIVATE_BUCKET}/v1_release/moving_mpcorb_snapshots/{mpcorb_sha256}/",
        gaia_gate_record_sha256=gaia_gate_record_sha256,
        gaia_flp_sha256=gaia_flp_sha256,
        de440s_sha256=de440s_sha256,
        control_start=CONTROL_START,
        control_stop=CONTROL_STOP,
        control_n=cfg.SSO_CONTROL_N,
        control_seed=cfg.SSO_CONTROL_SEED,
        pairs_sha256=horizons_egress.canonical_json_sha256(pairs),
        pairs=pairs,
        predicted_positions_sha256=horizons_egress.canonical_json_sha256(predicted_positions),
        predicted_positions=predicted_positions,
    )


def build_horizons_demand_plan(cat, marks, positions, hits, *, mpcorb_sha256,
                               gaia_gate_record_sha256, gaia_flp_sha256, de440s_sha256):
    """Build private horizons_demand_plan.json from canonical prefilter batches."""
    batches, triples = canonical_prefilter_batches(cat, marks, positions, hits)
    return dict(
        schema_version=horizons_egress.HORIZONS_PREFILTER_PLAN_SCHEMA_VERSION,
        mpcorb_sha256=mpcorb_sha256,
        gaia_gate_record_sha256=gaia_gate_record_sha256,
        gaia_flp_sha256=gaia_flp_sha256,
        de440s_sha256=de440s_sha256,
        prefilter_arcsec=cfg.SSO_PREFILTER_ARCSEC,
        batch_epochs=BATCH_EPOCHS,
        triples=triples,
        batch_keys=[batch["params_sha256"] for batch in batches],
    )


def horizons_demand(cat, marks, positions, hits, failed, control_orbits=()):
    events = sorted(j for j in positions if j < len(marks))
    # Match the observer request's rounding and deduplication; one transit can have multiple hits.
    utc = utc_mjd([positions[j][0] for j in events]) if events else []
    utc_keys = {j: f"{ut + JD_MJD:.9f}" for j, ut in zip(events, utc, strict=True)}
    batches, _ = canonical_prefilter_batches(cat, marks, positions, hits)

    def target(i):
        return designation(str(cat.packed[i]), cat.labels[i])

    targets = {(target(i), utc_keys[j]) for j in events for i, _ in hits.get(j, ())}
    direct_skipped = len(failed) > MAX_DIRECT_FAILED_ORBITS
    direct_targets = set() if direct_skipped else {target(i) for i in failed.keys() - set(control_orbits)}
    extra = len(direct_targets) * len(set(utc_keys.values())) - sum(t in direct_targets for t, _ in targets)
    return dict(n_marked=len(marks), n_marked_gaia_screened=len(events),
                n_marked_with_prefilter_hit=sum(bool(hits.get(j)) for j in events),
                n_prefilter_transit_object_pairs=sum(len(hits.get(j, ())) for j in events),
                n_prefilter_distinct_target_epochs=len(targets),
                n_prefilter_batched_requests=len(batches),
                n_catalogue_orbits=len(cat.packed),
                n_failed_propagation=len(failed),
                n_additional_failed_orbit_target_epochs=extra if not direct_skipped else None,
                direct_check_skipped_over_limit=direct_skipped,
                complete=len(events) == len(marks) and not failed and bool(marks))


def measure_horizons_demand(data, kernel, workers, sample_n, *, spice_kernel_dir=None, gate_record_path=None):
    """Use the production prefilter offline. Write aggregate workload, control binding, and private plan."""
    marks = read_inputs(data)
    n_available = len(marks)
    marks = marks[:sample_n]
    folder = data / "moving"
    if not all((folder / name).is_file() for name in ("MPCORB.DAT.gz", "mpcorb.json")) or not Path(kernel).is_file():
        raise GaiaSSOError("Offline measurement requires the local MPCORB snapshot pair and local DE440s SPK")
    path, meta = snapshot(folder, None)
    require_jpl()
    with gzip.open(path, "rb") as stream:
        cat = parse_mpc(stream)
    with iers.conf.set_temp("auto_download", False):
        draw, control_times = control_draw(cat)
    with AcceptedGaiaSpiceProvider(
        kernel_dir=spice_kernel_dir, de440s_path=kernel, gate_record_path=gate_record_path,
    ) as provider:
        positions, problems, in_gap = gaia_spice_positions(provider, marks, control_times)
        screen_kernel = str(provider.de440s.path)
        gate_sha = provider.gate_record_sha256
        loaded_files = dict(provider.loaded_files)
    marked_positions = {j: pos for j, pos in positions.items() if j < len(marks)}
    controls = [(orbit, j + len(marks)) for j, (_, orbit) in enumerate(draw)]
    started = start_phase("offline catalogue screening")
    hits, _, _, missing = screen_positions(
        cat, marks, positions, controls, screen_kernel, workers, started, data_root=data)
    control_binding = build_control_draw_binding(
        cat, draw, control_times, hits, problems, missing, len(marks),
        mpcorb_sha256=meta["sha256"],
        gaia_gate_record_sha256=gate_sha,
        gaia_flp_sha256=loaded_files["gaia_flp"],
        de440s_sha256=loaded_files["de440s"],
    )
    binding_path = folder / "control_draw_binding.json"
    write_json(binding_path, control_binding)
    plan = build_horizons_demand_plan(
        cat, marks, marked_positions, hits,
        mpcorb_sha256=meta["sha256"],
        gaia_gate_record_sha256=gate_sha,
        gaia_flp_sha256=loaded_files["gaia_flp"],
        de440s_sha256=loaded_files["de440s"],
    )
    plan_path = folder / "horizons_demand_plan.json"
    write_json(plan_path, plan)
    plan_raw = plan_path.read_bytes()
    with iers.conf.set_temp("auto_download", False):
        report = horizons_demand(cat, marks, marked_positions, hits, missing, (i for _, i in draw))
    report.update(stage="offline Test 3 prefilter", n_marked_available=n_available,
                  sample_rule="first requested rows after production source/transit ID sort",
                  marked_input="events/marked.parquet", mpcorb=meta,
                  gaia_position_source=GAIA_POSITION_SOURCE_SPICE,
                  gaia_gate_record_sha256=gate_sha, gaia_loaded_files=loaded_files,
                  gaia_marked_missing_by_reason=dict(Counter(problems[j] for j in problems if j < len(marks))),
                  n_marked_in_sso_gap=sum(in_gap.get(j) is True for j in range(len(marks))),
                  n_control_epochs=len(control_times),
                  n_control_epochs_with_gaia=sum(j >= len(marks) for j in positions),
                  n_control_in_sso_gap=sum(in_gap.get(j) is True for j in range(len(marks), len(marks) + len(control_times))),
                  n_control_predicted_positions=sum(p["predicted_ra_deg"] is not None
                                                    for p in control_binding["predicted_positions"]),
                  control_draw_binding_sha256=sha256_file(binding_path),
                  plan_sha256=hashlib.sha256(plan_raw).hexdigest(),
                  plan_bytes=len(plan_raw),
                  n_control_reference_answers_checked=0)
    write_json(folder / "horizons_demand.json", report)
    return report


def run(
    data,
    kernel,
    workers,
    *,
    snapshot_folder=None,
    spice_kernel_dir=None,
    gate_record_path=None,
    run_class=None,
    g7_record_path=None,
    live_classes=frozenset(),
    control_cache_folder=None,
    receipt_source=None,
    demand_plan_path=None,
    d10_record_path=None,
    d10_secret_name=None,
    d10_secret_client=None,
    probe_controls=None,
    probe_mpcorb=None,
):
    """Run Test 3 using accepted H2 SPICE Gaia positions, staged SSO receipt, and offline D8 gate."""
    from .fetch_routed import read_sso_matches

    requested_live = _normalize_live_classes(live_classes)
    effective_receipt_source = (receipt_source if receipt_source is not None
                                else (_history_control_receipt_source() if control_cache_folder is not None else None))
    need_d10_stage = horizons_egress.needs_d10_staging(
        live_classes=requested_live, receipt_source=effective_receipt_source, d10_record_path=d10_record_path,
    )
    d10_ctx = (
        horizons_egress.staged_d10_record(
            d10_record_path=d10_record_path, secret_name=d10_secret_name, http=d10_secret_client,
        )
        if need_d10_stage
        else nullcontext(d10_record_path)
    )
    if probe_controls is not None:
        with d10_ctx as active_d10_path, egress.Session("horizons_epochs", d10_record_path=active_d10_path) as session:
            coverage = session.bind_horizons_coverage(
                spice_kernel_dir=spice_kernel_dir, de440s_path=kernel,
                gate_record_path=gate_record_path, mpcorb_path=probe_mpcorb,
            )
            probe_horizons(data, session, coverage["derived_pairs"], probe_controls, active_d10_path)
        return
    marks = read_inputs(data)
    sso_ids, sso_unavailable = read_sso_matches(data, {row["transit_id"] for row in marks})
    folder = data/"moving"
    folder.mkdir(exist_ok=True)
    counts = Counter({result: 0 for result in (cfg.PASSED, cfg.FAILED, cfg.NOT_TESTABLE)})
    phase_seconds = dict.fromkeys(("mpcorb_snapshot", "gaia_positions", "catalogue_screening",
                                   "control_evaluation", "direct_checks"), 0.0)
    if not marks:
        if need_d10_stage:
            with d10_ctx:
                pass
        write_outputs(folder, [], [], [], dict(n_marked=0, n_objects=0, n_controls=0,
                      n_failed_propagation_direct_checked=0, n_transits_propagation_incomplete=0,
                      propagation_direct_check_skipped_reason=None,
                      gaia_position_source=None, n_marked_in_sso_gap=0, n_control_in_sso_gap=0,
                      n_horizons_live_ok=0, n_horizons_live_failed=0, n_horizons_cached=0,
                      n_horizons_volume_limited=0, circuit_breaker_tripped=False,
                      counts=dict(counts), reason="NO_MARKED_TRANSITS", phase_seconds=phase_seconds))
        return
    require_jpl()
    binding_errors = {}
    with (d10_ctx as active_d10_path,
          egress.Session("bulk_complete_file") as session,
          egress.Session("horizons_epochs", d10_record_path=active_d10_path) as horizons_session):
        snap_folder = folder if snapshot_folder is None else snapshot_folder
        reused = any((snap_folder / name).exists() for name in ("MPCORB.DAT.gz", "mpcorb.json"))
        started = start_phase("MPCORB snapshot", "reusing" if reused else "downloading")
        path, meta = snapshot(snap_folder, session, data)
        with gzip.open(path, "rb") as stream:
            cat = parse_mpc(stream)
        phase_seconds["mpcorb_snapshot"] = time.monotonic() - started
        log_progress(f"MPCORB snapshot: {'reused' if reused else 'downloaded'}, "
                     f"{len(cat.packed)} objects parsed")
        draw, control_times = control_draw(cat)
        started = start_phase("Gaia positions from SPICE",
                              f"up to {len(marks) + len(control_times)} marked and control epochs")
        gaia_spice_error = None
        screen_kernel = kernel
        in_gap = {}
        gaia_input = dict(gate_record=str(GAIA_SPICE_GATE_RECORD if gate_record_path is None else gate_record_path))
        try:
            with AcceptedGaiaSpiceProvider(
                kernel_dir=spice_kernel_dir, de440s_path=kernel, gate_record_path=gate_record_path,
            ) as provider:
                gaia_input.update(
                    gate_record=str(provider.gate_record_path),
                    gate_record_sha256=provider.gate_record_sha256,
                    loaded_files=dict(provider.loaded_files),
                    n_sso_gaps=len(provider.gaps),
                )
                screen_kernel = str(provider.de440s.path)
                positions, problems, in_gap = gaia_spice_positions(provider, marks, control_times)
        except GaiaSpiceAcceptanceError as exc:
            gaia_source, positions = None, {}
            gaia_spice_error = exc.code
            gaia_input.update(reason=exc.code, detail=exc.detail)
            problems = dict.fromkeys(range(len(marks) + len(control_times)), exc.code)
        else:
            gaia_source = GAIA_POSITION_SOURCE_SPICE
        gaia_unaccepted = gaia_accuracy_gate(gaia_spice_error)
        log_progress(f"Gaia positions: {len(positions)} marked and control states from SPICE")
        phase_seconds["gaia_positions"] = time.monotonic() - started
        started = start_phase("catalogue screening", f"{len(cat.packed)} objects" if positions else
                              "skipped, no Gaia positions")
        controls = [(orbit, j+len(marks)) for j, (_, orbit) in enumerate(draw)]
        hits, repo, adaptive, missing = screen_positions(
            cat, marks, positions, controls, screen_kernel, workers, started, data_root=data)
        phase_seconds["catalogue_screening"] = time.monotonic() - started
        started = start_phase("control evaluation", f"{len(draw)} controls")
        effective_live = requested_live
        active_spice_hashes = None
        if "gate_record_sha256" in gaia_input and isinstance(gaia_input.get("loaded_files"), dict):
            loaded = gaia_input["loaded_files"]
            if "gaia_flp" in loaded and "de440s" in loaded:
                active_spice_hashes = dict(
                    gaia_gate_record_sha256=gaia_input["gate_record_sha256"],
                    gaia_flp_sha256=loaded["gaia_flp"],
                    de440s_sha256=loaded["de440s"],
                )
        if effective_live:
            try:
                horizons_session.bind_horizons_coverage(
                    spice_kernel_dir=spice_kernel_dir, de440s_path=screen_kernel,
                    gate_record_path=gate_record_path, mpcorb_path=path,
                )
            except egress.Denied as exc:
                binding_errors["coverage"] = str(exc)
                effective_live = frozenset()
        horizons = Horizons(
            folder / "horizons", horizons_session, live_classes=effective_live,
            read_only_cache_folder=control_cache_folder, receipt_source=effective_receipt_source,
            active_mpcorb_sha256=meta.get("sha256"), active_spice_hashes=active_spice_hashes,
            d10_record_path=active_d10_path,
        )
        horizons.progress = HorizonsProgress("control evaluation", started)
        control_problems = dict(problems)
        for i, j in controls:
            if i in missing:
                control_problems[j] = "MPCORB_PROPAGATION_FAILED: " + missing[i]
        control = evaluate_controls(horizons, cat, draw, control_times, hits, control_problems, len(marks))
        for j, row in enumerate(control, len(marks)):
            row["gaia_position_source"] = gaia_source if j in positions else None
            row["in_sso_observation_gap"] = in_gap.get(j) if j in positions else None
        n_agree = control_agree_count(
            control,
            run_class=run_class,
            g7_record_path=g7_record_path,
            expected_file_hashes=gaia_input.get("loaded_files"),
            expected_gate_record_sha256=gaia_input.get("gate_record_sha256"),
        )
        accepted = len(control) == cfg.SSO_CONTROL_N and n_agree / cfg.SSO_CONTROL_N >= cfg.SSO_CONTROL_SHARE
        phase_seconds["control_evaluation"] = time.monotonic() - started
        started = start_phase("direct checks")
        if horizons_egress.HORIZONS_PREFILTER_CLASS in effective_live:
            control_cache_dir = folder / "horizons" if control_cache_folder is None else Path(control_cache_folder)
            try:
                horizons_session.bind_horizons_prefilter_evidence(
                    control_cache_dir=control_cache_dir, receipt_source=effective_receipt_source,
                    demand_plan_path=demand_plan_path,
                )
            except egress.Denied as exc:
                binding_errors["prefilter_recheck"] = str(exc)
                horizons.live_classes = horizons.live_classes - {horizons_egress.HORIZONS_PREFILTER_CLASS}
        horizons.progress = HorizonsProgress("direct checks", started)
        direct, direct_skipped_reason = {}, None
        if len(missing) > MAX_DIRECT_FAILED_ORBITS:
            direct_skipped_reason = "MORE_THAN_50_FAILED_ORBITS"
        elif missing and any(j < len(marks) for j in positions):
            control_orbits = {i for i, _ in controls}
            direct = {i: reason for i, reason in missing.items() if i not in control_orbits}
        objects, incomplete = evaluate_objects(horizons, cat, marks, positions, hits, direct)
        if direct_skipped_reason is not None:
            incomplete = set(range(len(marks)))
        moving = transit_rows(marks, sso_ids, cat, positions, problems, objects, repo,
                              accepted, incomplete_transits=incomplete,
                              sso_unavailable=sso_unavailable, gaia_source=gaia_source,
                              gaia_unaccepted=gaia_unaccepted, in_sso_gap=in_gap)
        phase_seconds["direct_checks"] = time.monotonic() - started
    pairs = []
    for j in sorted(objects):
        for row in objects[j]:
            row["gaia_position_source"] = gaia_source
            row["in_sso_observation_gap"] = in_gap.get(j)
            pairs.append(row)
    counts.update(row["test"] for row in moving)
    horizons_counts = (horizons.summary_counts() if hasattr(horizons, "summary_counts")
                       else dict(n_horizons_live_ok=0, n_horizons_live_failed=0, n_horizons_cached=0,
                                 n_horizons_volume_limited=0, circuit_breaker_tripped=False))
    summary = dict(n_marked=len(marks), n_objects=len(pairs), n_controls=len(control),
                   counts=dict(counts), phase_seconds=phase_seconds,
                   **horizons_counts,
                   control_n_agree=n_agree, control_accepted=accepted,
                   control_agreement=n_agree/cfg.SSO_CONTROL_N,
                   control_n_compared=sum("agrees" in row for row in control),
                   n_catalogue_orbits=len(cat.packed), n_adaptive_orbits=adaptive,
                   n_failed_propagation=len(missing),
                   n_failed_propagation_direct_checked=len(direct),
                   n_transits_propagation_incomplete=len(incomplete),
                   propagation_direct_check_skipped_reason=direct_skipped_reason,
                   propagation_failures={str(cat.packed[i]): reason for i, reason in missing.items()},
                   n_marked_gaia_missing=sum(j in problems for j in range(len(marks))),
                   n_marked_in_sso_gap=sum(in_gap.get(j) is True for j in range(len(marks))),
                   n_control_in_sso_gap=sum(in_gap.get(j) is True for j in range(len(marks), len(marks) + len(control_times))),
                   n_sso_transit_match=sum(row["sso_transit_match"] is True for row in moving),
                   n_horizons_positions=sum(row["n_horizons"] or 0 for row in moving),
                   gaia_position_source=gaia_source, gaia_position_input=gaia_input,
                   gaia_position_gate=gaia_unaccepted,
                   horizons_live_classes=sorted(requested_live),
                   horizons_binding_errors=binding_errors,
                   horizons_prefilter_demand=horizons_demand(cat, marks, positions, hits, missing,
                                                           (i for i, _ in controls)),
                   gaia_grid_max_reception_correction_seconds=None,
                   integrator=dict(method="Stormer8 with DOP853 startup and adaptive reintegration",
                                   max_step_d=MAX_STEP, min_lane_step_d=MIN_STEP,
                                   perihelion_dynamical_step_fraction=PERIHELION_STEP,
                                   planet_grid_d=PLANET_GRID, gaia_grid_d=None),
                   ephemeris=screen_kernel, mpcorb=meta,
                   mpcorb_epoch_mjd_tt_counts={str(int(k)): v for k, v in
                                              Counter(map(int, cat.epoch_tt)).items()})
    write_outputs(folder, moving, pairs, control, summary)


def probe_horizons(data, session, pinned_pairs, count, d10_record_path):
    """Send the first pinned controls without screening or evaluating agreement."""
    from tools import backup_manifest

    if not 1 <= count <= HORIZONS_PROBE_MAX_CONTROLS or len(pinned_pairs) < count:
        raise egress.Denied("Invalid size or incomplete pinned Horizons control draw")
    request_class = horizons_egress.HORIZONS_CONTROL_CLASS
    folder = data / "moving"
    folder.mkdir(parents=True)
    replies = folder / "horizons_replies"
    try:
        client = Horizons(folder / "horizons", session, live_classes={request_class}, d10_record_path=d10_record_path)
        for request, (command, epoch) in enumerate(pinned_pairs[:count], start=1):
            try:
                client.observer_epochs(command.strip("';"), [epoch], photometry=False, request_class=request_class)
            except HorizonsError as exc:
                stop_horizons_control(exc, request, count)
            print(f"FP29 PROBE: accepted reply {request} of {count}", flush=True)
    finally:
        out = backup_manifest.upload_root()
        if out is not None and replies.is_dir():
            backup_manifest.publish_output(replies, out / "moving" / replies.name,
                                           members=backup_manifest.HORIZONS_REPLY_OUTPUT)
            backup_manifest.stamp_run_output(out, run_class="PROBE")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--ephemeris", default="de440s", help="Fixed de440s kernel or existing local SPK file")
    parser.add_argument("--spice-kernels", type=Path, default=None,
                        help="Verified local GaiaSPICE kernel directory (defaults to GAIA_SPICE_KERNEL_DIR)")
    parser.add_argument("--gaia-gate-record", type=Path, default=None,
                        help="Accepted G1-G6 gate JSON record (defaults to committed gp1g record)")
    parser.add_argument("--run-class", choices=("PROBE", "RELEASE"), default=None,
                        help="Run class override (PROBE or RELEASE; defaults to RUN_CLASS)")
    parser.add_argument("--g7-record", type=Path, default=None,
                        help="Optional bound G7 in-gap acceptance JSON record for RELEASE runs")
    parser.add_argument("--workers", type=int, default=16)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--build-gaia-sso", action="store_true", help="Build only the local Gaia run input")
    mode.add_argument("--measure-horizons-demand", type=int, metavar="N", help="Offline prefilter on up to N marks")
    mode.add_argument("--probe-controls", nargs="?", type=int, const=HORIZONS_PROBE_DEFAULT_CONTROLS, metavar="K",
                      help="Send and parse only the first K pinned control_200 replies (default: %(const)s)")
    parser.add_argument("--probe-mpcorb", type=Path, help="Local MPCORB.DAT.gz for --probe-controls")
    parser.add_argument("--gaia-sso-sample-files", type=int, metavar="N",
                        help="Build a diagnostic-only product from the first N verified files")
    parser.add_argument("--live-class", action="append", default=[],
                        choices=sorted(horizons_egress.HORIZONS_ALLOWED_CLASSES),
                        help="Opt-in Horizons live request class (gated by HORIZONS_APPROVAL and Gates (i)-(iii))")
    parser.add_argument("--demand-plan", type=Path, default=None,
                        help="Optional local private horizons_demand_plan.json verified against the pinned hash")
    parser.add_argument("--d10-secret-name", default=None,
                        help="Optional GCP Secret Manager secret name for the D10 contact record")
    args = parser.parse_args(argv)
    if args.workers < 1:
        parser.error("--workers must be positive")
    if args.ephemeris == "builtin":
        parser.error("--ephemeris must be a JPL kernel, not builtin")
    if args.gaia_sso_sample_files is not None and not args.build_gaia_sso:
        parser.error("--gaia-sso-sample-files requires --build-gaia-sso")
    if (args.live_class or args.demand_plan is not None or args.d10_secret_name is not None) and (
            args.build_gaia_sso or args.measure_horizons_demand is not None):
        parser.error("--live-class, --demand-plan and --d10-secret-name are only valid for Test 3 runs")
    if args.probe_controls is not None:
        if not 1 <= args.probe_controls <= HORIZONS_PROBE_MAX_CONTROLS:
            parser.error(f"--probe-controls must be between 1 and {HORIZONS_PROBE_MAX_CONTROLS}")
        if args.probe_mpcorb is None:
            parser.error("--probe-controls requires --probe-mpcorb")
        from tools.backup_manifest import refuse_upload_root

        if "RELEASE" in (args.run_class, os.environ.get("RUN_CLASS")) or args.live_class or args.demand_plan is not None:
            parser.error("--probe-controls requires a PROBE run with only the pinned control class")
        refuse_upload_root(args.data)
        try:
            run(args.data, args.ephemeris, args.workers, spice_kernel_dir=args.spice_kernels,
                gate_record_path=args.gaia_gate_record, d10_secret_name=args.d10_secret_name,
                live_classes={horizons_egress.HORIZONS_CONTROL_CLASS}, probe_controls=args.probe_controls,
                probe_mpcorb=args.probe_mpcorb)
        except HorizonsControlStop:
            return 1
        except egress.Denied as exc:
            print(exc, flush=True)
            return 1
        return 0
    if args.probe_mpcorb is not None:
        parser.error("--probe-mpcorb requires --probe-controls")
    if args.build_gaia_sso:
        proof = build_sso_gaia(args.data / GAIA_SSO_INPUT, data_root=args.data,
                               sample_files=args.gaia_sso_sample_files)
        print(json.dumps({k: v for k, v in proof.items() if k not in {"indexes", "files"}}, sort_keys=True))
    elif args.measure_horizons_demand is not None:
        if args.measure_horizons_demand < 1:
            parser.error("--measure-horizons-demand must be positive")
        measure_horizons_demand(args.data, args.ephemeris, args.workers, args.measure_horizons_demand,
                                spice_kernel_dir=args.spice_kernels, gate_record_path=args.gaia_gate_record)
    else:
        try:
            run(args.data, args.ephemeris, args.workers,
                spice_kernel_dir=args.spice_kernels, gate_record_path=args.gaia_gate_record,
                run_class=args.run_class, g7_record_path=args.g7_record,
                live_classes=frozenset(args.live_class), demand_plan_path=args.demand_plan,
                d10_secret_name=args.d10_secret_name)
        except HorizonsControlStop:
            return 1
