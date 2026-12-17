"""Fetch missing Gaia DR4 products into resumable Parquet shards.

DataLink DATAMODEL_GAIA JSON (plain or zipped) can group transits in arrays
per source. As in the old client, a list-valued transit_id selects each
transit's values, broadcasting scalars and retaining inner CCD arrays.
Known DR4 columns outside the packet projection are checked and dropped.
Partner TAP and DataLink results are projected through the same contracts.
"""

if __name__ == "__main__":
    from cat1.fetch_esa import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
import io
from itertools import batched
import json
import math
import os
from pathlib import Path
import re
import shutil
import sys
from tempfile import TemporaryDirectory
from threading import BoundedSemaphore, Condition, Lock, local
import time
from urllib.parse import unquote, urlencode, urljoin, urlsplit
import warnings
import xml.etree.ElementTree as ET
import zipfile
import zlib

from astropy import units as u
from astropy.io.votable import exceptions as vo
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from cat1 import egress, esa_gaps, event_log
from cat1 import votable_inline
from cat1.egress import StreamError

from . import AcquisitionProgress
from .config import FAILED
from .extract_packets import B, F, I, LF, S, SCHEMAS as PACKET_SCHEMAS, UNITS, typed


HOST = "https://gea.esac.esa.int"
TAP = HOST + "/tap-server/tap/sync"
DATALINK = HOST + "/data-server/data"
AIP_DATALINK = "https://gaia.aip.de/datalink/links"
AIP_DATA_TYPES = {
    "application/x-votable+xml", "application/votable+xml",
    "application/json", "application/zip", "application/x-zip-compressed",
}
# Python 3.12 warnings filters are process-wide. Do not overlap parser contexts.
VOTABLE_LOCK = Lock()
VOTABLE_METADATA_WARNINGS = (vo.W06, vo.W27, vo.W42, vo.W48, vo.W50)
TAP_URLS = {
    "esa": TAP, "ari": "https://gaia.ari.uni-heidelberg.de/tap/sync",
    "obspm": "https://gaia.obspm.fr/tap-server/tap/sync",
}
GAP_FORMATS = {
    TAP_URLS["esa"]: "votable_plain",
    TAP_URLS["ari"]: "votable/td",
    TAP_URLS["obspm"]: "votable/td",
}

TAP_CHAIN = tuple(TAP_URLS)
EPOCH_CHAIN = ("esa", "aip")
ENDPOINTS = (*TAP_CHAIN, "aip")
DEFAULT_ENDPOINTS = ",".join(ENDPOINTS)
CHUNK_IDS = 500
MAXREC = 20_000
TRIES = 6
WORKERS = 6
# Epoch requests that still failed after TRIES attempts get further serial rounds after a pause,
# because the ESA server closes connections when many requests arrive together.
RETRY_ROUNDS = 2
RETRY_PAUSE_S = 120
# After this many requests in a row to one endpoint end in a connection failure or a server error, the
# endpoint counts as unavailable: the remaining requests are logged as failed without being sent. Each
# retry round first sends one request to test whether the endpoint is back.
BREAKER = 6
UNAVAILABLE = "{host} endpoint unavailable: {count} requests in a row failed after {tries} attempts; not requested"
DEFAULT_GB = 20
GB = 10**9
BLOCK = 64 * 1024
MAX_ZIP_EXPANDED = 128 * 1024**2
FIELD_RADIUS_DEG = 0.0125
DATA_PRODUCTS = {
    "phot": "EPOCH_PHOTOMETRY",
    "ast": "EPOCH_ASTROMETRY",
    "af": "EPOCH_PHOTOMETRY_CCD",
}
TAP_PRODUCTS = {
    "source": "gaia_source", "veb": "vari_eclipsing_binary",
    "nss": "nss_two_body_orbit", "rvs_orbit": "rvs_two_body_orbit",
    "gaia_gap": "gaia_gap", "field": "gaia_source", "sso": "sso_observation",
    "spurious_signal": "spurious_signal", "all_source_photometry": "all_source_photometry",
}
ARTEFACT_PRODUCTS = ("spurious_signal", "all_source_photometry")
SOURCE_PRODUCTS = ("source", "gaia_gap", "veb", "nss", "rvs_orbit", "field", *DATA_PRODUCTS, *ARTEFACT_PRODUCTS)
CROSSMATCH = ("veb", "nss", "rvs_orbit")

SOURCE_COLUMNS = (
    "source_id ra dec ref_epoch pmra pmdec parallax parallax_error ruwe "
    "phot_g_mean_mag phot_g_mean_flux phot_bp_mean_mag phot_rp_mean_mag bp_rp"
).split()
GAP_COLUMNS = "processing_module start_time end_time ccd_row fov strip window_class gate reason".split()
NO_GAP_REFERENCE = "No ESA gaia_gap schema available to verify the complete mirror schema"
SOURCE_UNITS = {**UNITS["field"], "phot_bp_mean_mag": "mag", "phot_rp_mean_mag": "mag"}
SCHEMAS = {product: PACKET_SCHEMAS[product].remove(0).remove(0)
           for product in (*DATA_PRODUCTS, "field")}
EPOCH_OPTIONAL = {"ast": ("calculated_pos_al",)}
SCHEMAS["ast"] = SCHEMAS["ast"].append(pa.field("calculated_pos_al", LF, metadata={"unit": "mas"}))
LEGACY_AST_SCHEMA = SCHEMAS["ast"]
# Delegated vote G7V2 (research/delegated_vote_20261209_g7v2.txt): keep six raw DR4
# EpochAstrometry columns in stage 2. Rule 28 by effect (external path, M-r441-3):
# Source opened 2026-12-09: Gaia DR4 Documentation, Section 25.3.1 "epoch_astrometry [DataLink]"
# (https://gea.esac.esa.int/archive/documentation/GDR4/Gaia_archive/chap_datamodel/
# sec_dm_astrometry/ssec_dm_epoch_astrometry.html). DR4 float/float[10] columns are widened
# to Arrow float64/list<float64> (F/LF), matching existing SCHEMAS["ast"] projection.
AST_STAGE2_FIELDS = (
    # DR4 25.3.1 type=double, unit=Angle[deg]:
    # "ra0 : Right ascension of reference point (double, Angle[deg])"
    pa.field("ra0", F, metadata={"unit": "deg"}),
    # DR4 25.3.1 type=double, unit=Angle[deg]:
    # "dec0 : Declination of reference point (double, Angle[deg])"
    pa.field("dec0", F, metadata={"unit": "deg"}),
    # DR4 25.3.1 type=float, unit=Time[ns]:
    # "obs_time_bary_corr : barycentric correction to obs_time_tcb (float, Time[ns])"
    pa.field("obs_time_bary_corr", F, metadata={"unit": "ns"}),
    # DR4 25.3.1 type=float[10] array, unit=mas*micrometer:
    # "colour_factor_al : colour factor AL (float[10] array) ... The unit of the quantity is mas*micrometer."
    pa.field("colour_factor_al", LF, metadata={"unit": "mas*um"}),
    # DR4 25.3.1 type=float, unit=Misc[um^-1] (HTML MathML mu*m^-1):
    # "nu_eff_used_in_astrometry : colour (i.e. effective wavenumber) used in AGIS (and in IPD) (float, Misc[um^-1])"
    pa.field("nu_eff_used_in_astrometry", F, metadata={"unit": "um^-1"}),
    # DR4 25.3.1 type=float[10] array, unit=Length & Distance[pixel]:
    # "mu : Ac coordinate of the image (or window centre) on a CCD (float[10] array, Length & Distance[pixel])"
    pa.field("mu", LF, metadata={"unit": "pixel"}),
)
AST_STAGE2_COLUMNS = (
    "ra0", "dec0", "obs_time_bary_corr", "colour_factor_al", "nu_eff_used_in_astrometry", "mu",
)
SCHEMAS["ast"] = pa.schema([*LEGACY_AST_SCHEMA, *AST_STAGE2_FIELDS], metadata=LEGACY_AST_SCHEMA.metadata)


def legacy_optional(product):
    """Columns permitted absent only in pre-G7V2 local shards or packet references."""
    base = EPOCH_OPTIONAL.get(product, ())
    return (*base, *AST_STAGE2_COLUMNS) if product == "ast" else base


def dza_column_set_hash(schemas=None):
    """SHA-256 over canonical JSON of af and ast schema field names and Arrow types."""
    source = SCHEMAS if schemas is None else schemas
    payload = {
        product: [[field.name, str(field.type)] for field in source[product]]
        for product in ("af", "ast")
    }
    raw = (json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
    return hashlib.sha256(raw).hexdigest()
SCHEMAS["spurious_signal"] = pa.schema([("source_id", I)] + [(name, F) for name in (
    "phot_g_scanangle_sig24", "astro_scanangle_sig35", "phot_g_corr_ipd", "phot_g_corr_exf",
)])
SCHEMAS["all_source_photometry"] = pa.schema([("source_id", I), ("phot_proc_flag", I)])
SCHEMAS["source"] = pa.schema([
    pa.field(name, I if name == "source_id" else F,
             metadata={"unit": SOURCE_UNITS[name]} if name in SOURCE_UNITS else None)
    for name in SOURCE_COLUMNS
])
CONTROL_EPHEMERIS = (
    "reference_time", "frequency", "derived_primary_ecl_phase", "derived_primary_ecl_duration",
)
SCHEMAS["control_positive_pool"] = pa.schema([
    ("source_id", I), ("phot_g_mean_mag", F), *((name, F) for name in CONTROL_EPHEMERIS),
])
SCHEMAS["control_negative_pool"] = pa.schema([("source_id", I), ("phot_g_mean_mag", F)])
CONTROL_POOLS = ("control_positive_pool", "control_negative_pool")
for product in CROSSMATCH:
    quantity, unit = ("frequency", "1/day") if product == "veb" else ("period", "days")
    SCHEMAS[product] = pa.schema([
        ("source_id", I), ("solution_id", I), ("solution_type", S),
        pa.field(quantity, F, metadata={"unit": unit}),
        pa.field(quantity + "_error", F, metadata={"unit": unit}),
        ("row_json", S),
    ])
SCHEMAS["gaia_gap"] = pa.schema([
    ("processing_module", S), ("start_time", F), ("end_time", F),
    *((name, pa.null()) for name in GAP_COLUMNS[3:-1]), ("reason", S),
])
SCHEMAS["sso"] = pa.schema([
    ("source_id", I), ("number_mp", I), ("denomination", S), ("transit_id", I),
    ("epoch", F), ("ra", F), ("dec", F), ("g_mag", F), ("row_json", S),
])
ROUTING_FIELDS = ("endpoint", "host", "endpoint_query", "endpoint_attempts")
LOG_SCHEMA = pa.schema([
    ("product", S), ("source_id", I), ("status", S), ("rows", I), ("reason", S),
    ("url", S), ("query", S), ("utc", S), ("bytes", I), ("sha256", S),
    *((name, S) for name in ROUTING_FIELDS),
])

# Extra DR4 fields compared with the historical AF/astrometry projections.
EPOCH_EXTRAS = {
    "phot": {},
    "af": {
        "solution_id": I, "sm_obs_time": F, "sm_flux": F, "sm_flux_error": F,
        "sm_flux_over_error": F, "sm_mag": F, "af_flux_over_error": LF, "af_mag": LF,
    },
    "ast": {
        "solution_id": I, "agis_source_excess_noise": F,
        "zeta": F, "parallax_factor_ac": F,
        "colour_factor_ac": LF,
        "nu_eff_error": F, "centroid_pos_ac": LF, "calculated_pos_ac": LF,
        "centroid_pos_error_ac": LF, "used_by_agis_ac": pa.list_(B), "transit_proc_flags": I,
        "ipd_error_al": LF, "ipd_error_ac": LF, "g_mag": F, "source_dist_to_last_ci": LF,
        "ac_rate": F, "sub_pixel_coord": LF,
    },
}


def json_text(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def configured_endpoints(value):
    names = {name.strip().lower() for name in value.split(",")}
    if names - set(ENDPOINTS):
        raise ValueError(f"ESA_ENDPOINTS must list only {DEFAULT_ENDPOINTS}")
    return names


def endpoint_chain(product, enabled=ENDPOINTS):
    chain = EPOCH_CHAIN if product in DATA_PRODUCTS else TAP_CHAIN
    return tuple(name for name in chain if name in enabled)


@dataclass(frozen=True)
class Job:
    product: str
    ids: tuple = ()
    sql: str | None = None
    unavailable: str | None = None
    endpoint: str = "esa"
    access_url: str | None = None
    coordinates: tuple | None = None
    # Magnitude lower/upper, source_id lower/upper, and TOP count. Not part of the TAP key.
    pool: tuple | None = None

    @property
    def source_id(self):
        return self.ids[0] if len(self.ids) == 1 and self.product != "sso" else None

    @property
    def url(self):
        if self.product not in DATA_PRODUCTS:
            return TAP_URLS[self.endpoint]
        if self.endpoint == "esa":
            return DATALINK
        return self.access_url or AIP_DATALINK + "?" + urlencode({"ID": f"Gaia DR4 {self.source_id}"})

    @property
    def breaker_url(self):
        return AIP_DATALINK if self.endpoint == "aip" else self.url

    @property
    def method(self):
        return "GET" if self.endpoint == "aip" else "POST"

    @property
    def params(self):
        if self.method == "GET":
            return None
        if self.product in DATA_PRODUCTS:
            return dict(ID=str(self.source_id), RELEASE="Gaia DR4",
                        RETRIEVAL_TYPE=DATA_PRODUCTS[self.product], DATA_STRUCTURE="DATAMODEL_GAIA",
                        FORMAT="json", VALID_DATA="false", USE_ZIP_ALWAYS="true")
        format_ = GAP_FORMATS[self.url] if self.product == "gaia_gap" else (
            "json" if self.endpoint == "esa" else "votable")
        return dict(REQUEST="doQuery", LANG="ADQL", FORMAT=format_, QUERY=self.sql, MAXREC=MAXREC)

    @property
    def query(self):
        if self.method == "GET":
            return self.url
        return json_text(self.params) if self.product in DATA_PRODUCTS else self.sql

    @property
    def key(self):
        value = json_text([self.product, self.url, self.ids, self.params, self.unavailable])
        return hashlib.sha256(value.encode()).hexdigest()


def tap_job(product, ids=(), coordinates=None):
    columns = SCHEMAS[product].names if product in ("source", *ARTEFACT_PRODUCTS) else ["*"]
    if product == "gaia_gap":
        where = "processing_module = 'PHOTO'"
    elif product == "field":
        if coordinates is None:
            return Job(product, ids, unavailable="Missing Gaia source ra/dec for field query.")
        ra, dec = coordinates
        columns = [name for name in SCHEMAS["field"].names if name != "target_source_id"]
        where = (f"1=CONTAINS(POINT('ICRS',ra,dec),"
                 f"CIRCLE('ICRS',{ra:.17g},{dec:.17g},{FIELD_RADIUS_DEG}))")
    else:
        key = "transit_id" if product == "sso" else "source_id"
        where = f"{key} IN ({','.join(map(str, ids))})"
    return Job(product, ids, f"SELECT {','.join(columns)} FROM gaiadr4.{TAP_PRODUCTS[product]} WHERE {where}",
               coordinates=coordinates)


class MissingProduct(ValueError):
    """The service explicitly lacks the requested DR4 product or a required column."""


# Restrict capability skips to recognizable table/column diagnostics, not general ADQL or HTTP errors.
MISSING_TAP = re.compile(
    r"\b(?:unknown|no such|undefined|unresolved|cannot find)\s+"
    r"(?:(?:DR4|TAP)\s+)?(?:table|column|relation|schema)\b"
    r"|\b(?:table|column|relation|schema)\b[^\n;]{0,160}"
    r"\b(?:does not exist|not found|not known|not available|not in (?:the )?schema|"
    r"could not be (?:located|found)|cannot find|is not published)\b"
    r"|\bno (?:table|column) matching\b",
    re.IGNORECASE,
)


class VolumeStop(ValueError):
    """The response body budget has been exhausted."""


class Budget:
    """Share a byte budget without oversubscribing it across active streams."""

    def __init__(self, maximum):
        self.maximum = maximum
        self.used = self.reserved = 0
        self.stopped = False
        self.ready = Condition()

    def check(self):
        with self.ready:
            if self.stopped or self.used == self.maximum:
                self.stopped = True
                self.ready.notify_all()
                raise VolumeStop(f"Download stopped at --max-gb budget ({self.maximum} body bytes).")

    def read(self, raw, size, remaining):
        with self.ready:
            while not self.stopped and self.maximum - self.used - self.reserved <= 0 and self.reserved:
                self.ready.wait()
            left = self.maximum - self.used
            if remaining is not None and remaining > left:
                self.stopped = True
            self.check()
            reserved = min(size, left - self.reserved)
            self.reserved += reserved
        data = b""
        try:
            data = raw.read1(reserved, decode_content=False)
            return data
        finally:
            with self.ready:
                self.reserved -= reserved
                self.used += len(data)
                self.ready.notify_all()


def retry_after(value):
    if value:
        try:
            delay = float(value)
        except ValueError:
            try:
                delay = parsedate_to_datetime(value).timestamp() - time.time()
            except (TypeError, ValueError, OverflowError):
                return 0
        return max(delay, 0) if math.isfinite(delay) else 0
    return 0


@dataclass
class Reply:
    code: int | None = None
    byte_count: int = 0
    digest: str | None = None
    body: bytes = b""
    reason: str | None = None
    transient: bool = False
    missing: bool = False
    url: str | None = None
    lookup: dict | None = None


def response_body(response, budget, receipt):
    content_length = response.headers.get("Content-Length")
    if content_length is not None and not re.fullmatch(r"[0-9]+", content_length):
        raise ValueError(f"Invalid HTTP Content-Length: {content_length!r}")
    remaining = int(content_length) if content_length is not None else None
    if response.headers.get("Transfer-Encoding"):
        remaining = None
    body = bytearray()
    while remaining != 0:
        chunk = budget.read(response.raw, BLOCK if remaining is None else min(BLOCK, remaining), remaining)
        receipt.byte_count += len(chunk)
        if not chunk:
            if remaining is not None:
                raise egress.ConnectionError("Truncated HTTP response body")
            break
        body.extend(chunk)
        if remaining is not None:
            remaining -= len(chunk)
    receipt.digest = hashlib.sha256(body).hexdigest()
    if response.headers.get("Content-Encoding", "identity").lower() != "identity":
        raise ValueError("Unexpected HTTP Content-Encoding (requested identity).")
    return bytes(body)


class Client:
    def __init__(self, max_bytes, *, session=None, sleep=time.sleep, endpoints=None):
        self.budget = Budget(max_bytes)
        self.session = session
        self.local = local()
        self.sleep = sleep
        self.failures = {}
        self.lock = Lock()
        self.endpoints = (configured_endpoints(os.environ.get("ESA_ENDPOINTS", DEFAULT_ENDPOINTS))
                          if endpoints is None else configured_endpoints(endpoints))
        self.slots = {name: BoundedSemaphore(WORKERS) for name in ENDPOINTS}
        self.missing_products = {}

    def unavailable(self, url):
        with self.lock:
            count = self.failures.get(url, 0)
        return (UNAVAILABLE.format(host=urlsplit(url).hostname, count=count, tries=TRIES)
                if count >= BREAKER else None)

    def probe_next(self, url):
        """Let one more request through to an unavailable endpoint; one more failure closes it again."""
        with self.lock:
            if self.failures.get(url, 0) >= BREAKER:
                self.failures[url] = BREAKER - 1

    def record(self, url, gave_up):
        with self.lock:
            self.failures[url] = self.failures.get(url, 0) + 1 if gave_up else 0

    def send(self, job, *, allow_non_candidate_control_tap=False):
        with self.slots[job.endpoint]:
            closed = self.unavailable(job.breaker_url)
            if closed:
                return Reply(reason=closed, transient=True)
            purpose = "gaia_gap_complete" if job.product == "gaia_gap" else "gaia_tap_candidate"
            session = self.session
            if session is None:
                if not hasattr(self.local, purpose):
                    setattr(self.local, purpose, egress.Session(purpose))
                session = getattr(self.local, purpose)
            reply = self.attempts(job, session, allow_non_candidate_control_tap=allow_non_candidate_control_tap)
            if job.endpoint == "aip" and reply.reason is None:
                reply = self.aip_data(job, session, reply)
            self.record(job.breaker_url, reply.transient)
            return reply

    def aip_data(self, job, session, links):
        try:
            url = aip_product_url(job, links.body)
        except (ValueError, TypeError, OverflowError, EOFError) as exc:
            links.reason = str(exc)
            links.missing = isinstance(exc, MissingProduct)
            return links
        reply = self.attempts(replace(job, access_url=url), session)
        reply.lookup = dict(url=job.url, bytes=links.byte_count, sha256=links.digest)
        reply.byte_count += links.byte_count
        return reply

    def missing(self, job, reason=None):
        with self.lock:
            key = job.endpoint, job.product
            if reason is not None:
                self.missing_products.setdefault(key, reason)
            return self.missing_products.get(key)

    def permits_request(self, job, *, allow_non_candidate_control_tap=False):
        if job.product == "gaia_gap":
            return not (job.ids or job.coordinates is not None or job.access_url is not None) and job.sql == tap_job("gaia_gap").sql
        if egress.OWNER_GO["gaia_tap_candidate"] is None:
            return False
        egress.require_owner_go("gaia_tap_candidate")
        if not (job.product in CONTROL_POOLS):
            return True
        # A rebuild pool's selected magnitude bins and sky cells are derived from candidates.
        # Only standalone callers with independently chosen strata may opt in.
        if allow_non_candidate_control_tap is True and job.product in CONTROL_POOLS and job.pool is not None:
            from . import controls

            lower, _, low, _, _ = job.pool
            kind = "positive" if job.product == CONTROL_POOLS[0] else "negative"
            if lower is not None and lower not in controls.MAG_EDGES:
                return False
            if kind == "negative" and (type(low) is not int or low < 0 or low % controls.CELL_IDS):
                return False
            mag_bin = 0 if lower is None else list(controls.MAG_EDGES).index(lower) + 1
            key = (mag_bin,) if kind == "positive" else (mag_bin, low // controls.CELL_IDS)
            public = controls.pool_job(kind, key)
            return job.sql == public.sql and job.pool == public.pool
        return False

    def attempts(self, job, session, *, allow_non_candidate_control_tap=False):
        if not self.permits_request(job, allow_non_candidate_control_tap=allow_non_candidate_control_tap):
            return Reply(reason="Targeted Gaia archive request disabled. Use verified local inputs.", missing=True)
        reply = Reply(url=job.url)
        for attempt in range(TRIES):
            reply.code, reply.digest, reply.body, reply.reason = None, None, b"", None
            delay = 0
            try:
                self.budget.check()
                with session.request(job.method, job.url, data=job.params, stream=True,
                                     headers={"Accept-Encoding": "identity"},
                                     allow_redirects=False, timeout=(5, 25)) as response:
                    reply.code = response.status_code
                    reply.url = getattr(response, "url", None) or job.url
                    reply.body = response_body(response, self.budget, reply)
                    if 200 <= reply.code < 300:
                        return reply
                    reply.reason = f"HTTP {reply.code}"
                    if reply.code != 429 and not 500 <= reply.code < 600:
                        return reply
                    delay = retry_after(response.headers.get("Retry-After"))
            except (egress.ConnectionError, egress.Timeout, StreamError) as exc:
                reply.reason = f"{type(exc).__name__}: {exc}"
            except (egress.RequestException, ValueError) as exc:
                reply.reason = f"{type(exc).__name__}: {exc}"
                return reply
            if attempt + 1 < TRIES and not self.budget.stopped:
                self.sleep(max(2**attempt, delay))
        reply.reason = f"{reply.reason} after {TRIES} attempts"
        reply.transient = True
        return reply


def unique_object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"Duplicate JSON key: {key}")
        obj[key] = value
    return obj


def query_status(doc):
    if not isinstance(doc, dict):
        return
    fields = {key.lower(): value for key, value in doc.items()}
    for key in ("error", "errors", "error_message"):
        if fields.get(key):
            raise ValueError(f"Service error: {str(fields[key])[:500]}")
    for key in ("query_status", "status", "name"):
        value = fields.get(key)
        if isinstance(value, dict):
            query_status(value)
        elif key == "name" and str(value).upper() == "QUERY_STATUS":
            query_status({"status": fields.get("value"),
                          "message": fields.get("message") or fields.get("text")})
        elif key != "name" and str(value).upper() in ("ERROR", "FAILED", "OVERFLOW"):
            detail = fields.get("message") or fields.get("value") or fields.get("text") or ""
            raise ValueError(f"QUERY_STATUS {value}: {str(detail)[:500]}")
    if fields.get("overflow") is True or fields.get("truncated") is True:
        raise ValueError("Service reports truncated results")
    for key in ("info", "infos"):
        info = fields.get(key)
        for item in info if isinstance(info, list) else [info]:
            query_status(item)


def document(body):
    if body.lstrip().startswith(b"<"):
        try:
            root = ET.fromstring(body)
        except ET.ParseError as exc:
            raise ValueError("Unexpected non-JSON response") from exc
        for info in root.iter():
            if info.tag.rsplit("}", 1)[-1] == "INFO":
                query_status({**info.attrib, "text": "".join(info.itertext())})
        raise ValueError("Unexpected XML/VOTable response to JSON request")
    doc = json.loads(body, object_pairs_hook=unique_object)
    if not isinstance(doc, dict):
        raise ValueError("Response JSON must be an object")
    query_status(doc)
    for item in doc.get("metadata", []) if isinstance(doc.get("metadata"), list) else []:
        query_status(item)
    if not isinstance(doc.get("metadata"), list) or not isinstance(doc.get("data"), list):
        raise ValueError("Response JSON requires metadata and data arrays")
    metadata = {}
    for field in doc["metadata"]:
        if not isinstance(field, dict) or not isinstance(field.get("name"), str) or not field["name"]:
            raise ValueError("Response JSON metadata requires column names")
        name = field["name"].lower()
        if name in metadata:
            raise ValueError(f"Duplicate response column: {name}")
        metadata[name] = field
    rows = []
    for values in doc["data"]:
        if not isinstance(values, list) or len(values) != len(metadata):
            raise ValueError("Response JSON row width differs from metadata")
        rows.append(dict(zip(metadata, values)))
    return metadata, rows


def xml_name(element):
    return element.tag.rsplit("}", 1)[-1]


def votable_scalar(value):
    if np.ma.is_masked(value) and np.ndim(value) == 0:
        return None
    if isinstance(value, np.ndarray):
        return [votable_scalar(item) for item in value] if value.size else None
    if isinstance(value, np.generic):
        return votable_scalar(value.item())
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return value


def votable_document(body, *, require_status=True):
    """Read inline TABLEDATA without permitting stream or external references."""
    root = votable_inline.inspect(body)
    statuses = [item for item in root.iter() if xml_name(item) == "INFO"
                and item.get("name", "").upper() == "QUERY_STATUS"]
    if not statuses and require_status:
        raise ValueError("VOTable has no QUERY_STATUS")
    for item in statuses:
        query_status({**item.attrib, "text": "".join(item.itertext())})
        if item.get("value", "").upper() != "OK":
            raise ValueError("VOTable QUERY_STATUS is not OK")
    xml_tables = [element for element in root.iter() if xml_name(element) == "TABLE"]
    if len(xml_tables) != 1:
        raise ValueError("Expected exactly one VOTable result table")
    table_xml, = xml_tables
    serializations = [element for data in table_xml if xml_name(data) == "DATA" for element in data]
    if len(serializations) > 1:
        raise ValueError("Expected at most one VOTable DATA serialization")
    if serializations and xml_name(serializations[0]) != "TABLEDATA":
        raise ValueError("VOTable must use inline TABLEDATA")
    tabledata = serializations[0] if serializations else None
    with VOTABLE_LOCK, warnings.catch_warnings():
        # Tolerate only metadata diagnostics. Some other warnings mean data were changed (e.g. W51).
        warnings.simplefilter("error", vo.VOWarning)
        for warning in VOTABLE_METADATA_WARNINGS:
            warnings.simplefilter("ignore", warning)
        try:
            doc = votable_inline.parse(body, verify="warn")
            table, = doc.iter_tables()
        except vo.VOWarning as exc:
            raise ValueError(str(exc)) from exc
    field_xml = (element for element in table_xml if xml_name(element) == "FIELD")
    metadata = {}
    for field, element in zip(table.fields, field_xml, strict=True):
        name = (field.name or field.ID or "").lower()
        if not name or name in metadata:
            raise ValueError(f"Missing or duplicate VOTable column: {name}")
        if is_id(name) and field.datatype not in ("long", "char", "unicodeChar"):
            raise ValueError(f"{name} has an unsafe ID datatype: {field.datatype}. Expected long or string.")
        metadata[name] = dict(datatype=field.datatype, unit=element.get("unit"))

    if tabledata is None:
        rows = []
    else:
        # Astropy loses the difference between a blank TD and a fixed array of masked elements.
        xml_rows = (element for element in tabledata if xml_name(element) == "TR")
        rows = []
        for row, tr in zip(table.array, xml_rows, strict=True):
            cells = (cell for cell in tr if xml_name(cell) == "TD")
            rows.append({name: votable_scalar(row[field.ID]) if (cell.text or "").strip() else None
                         for name, field, cell in zip(metadata, table.fields, cells, strict=True)})
    return metadata, rows


def service_document(body, endpoint, *, require_status=True, require_votable=False):
    if require_votable or (endpoint != "esa" and body.lstrip().startswith(b"<")):
        return votable_document(body, require_status=require_status)
    return document(body)


def aip_product_url(job, body):
    metadata, rows = service_document(body, "aip", require_status=False)
    columns(metadata, ("id", "access_url", "semantics"))
    candidates = set()
    errors = set()
    identity = f"Gaia DR4 {job.source_id}"
    for row in rows:
        if row["id"] != identity:
            continue
        semantics = str(row["semantics"] or "").rsplit("#", 1)[-1].lower()
        if semantics in {"preview", "preview-image", "preview-plot", "documentation", "proc"}:
            continue
        descriptor = row.get("content_type")
        if descriptor and str(descriptor).partition(";")[0].strip().lower() not in AIP_DATA_TYPES:
            continue
        link = row["access_url"]
        label = " ".join(str(row.get(name) or "") for name in ("description", "content_qualifier", "semantics"))
        if isinstance(link, str):
            label += " " + unquote(link)
        label = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", label)
        label = re.sub(r"[^a-z0-9]+", " ", label.lower())
        if re.search(r"\bepoch (?:ccd photometry|photometry ccd)\b", label):
            product = "af"
        elif re.search(r"\bepoch astrometry\b", label):
            product = "ast"
        elif re.search(r"\bepoch photometry\b", label):
            product = "phot"
        else:
            continue
        if product != job.product:
            continue
        if row.get("error_message"):
            errors.add(str(row["error_message"])[:500])
            continue
        if link is not None and not isinstance(link, str):
            raise ValueError("AIP DataLink access_url must be a string")
        if not link:
            continue
        url = urljoin(job.url, link)
        if urlsplit(url).scheme != "https" or urlsplit(url).netloc != urlsplit(AIP_DATALINK).netloc:
            raise ValueError("AIP DataLink returned a product URL outside the AIP endpoint")
        candidates.add(url)
    if not candidates:
        detail = f": {', '.join(sorted(errors))}" if errors else ""
        raise MissingProduct(f"No direct AIP DataLink link for {DATA_PRODUCTS[job.product]} and {identity}{detail}")
    if len(candidates) != 1:
        raise ValueError(f"Ambiguous AIP DataLink links for {DATA_PRODUCTS[job.product]}")
    return candidates.pop()


def documents(body, datalink, endpoint="esa", *, require_votable=False):
    if not datalink or not body.startswith(b"PK"):
        yield service_document(body, endpoint, require_status=not datalink, require_votable=require_votable)
        return
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        files = [member for member in archive.infolist() if not member.is_dir()]
        if not files or sum(member.file_size for member in files) > MAX_ZIP_EXPANDED:
            raise ValueError("Empty or oversized DataLink ZIP")
        names = [member.filename for member in files]
        formats = (".json",) if endpoint == "esa" else (".json", ".xml", ".votable", ".vot")
        if len(set(names)) != len(names) or any(not name.lower().endswith(formats) for name in names):
            raise ValueError("Unexpected or duplicate DataLink ZIP members")
        for member in sorted(files, key=lambda member: member.filename):
            yield service_document(archive.read(member), endpoint, require_status=False)


def columns(metadata, required, allowed=None):
    missing = set(required) - metadata.keys()
    extra = metadata.keys() - set(allowed) if allowed is not None else set()
    if missing or extra:
        error = MissingProduct if missing else ValueError
        raise error(f"Response schema mismatch: missing {sorted(missing)}, unexpected {sorted(extra)}")


def is_id(name):
    return name.endswith(("_id", "_ids"))


def check_id(value, name):
    if isinstance(value, list):
        return [check_id(item, name) for item in value]
    return typed(value, I, name, is_id=True)


def unpack_epoch(rows, product, source_id):
    for row in rows:
        transit_ids = row["transit_id"]
        if not isinstance(transit_ids, list):
            yield row
            continue
        for name, value in row.items():
            if isinstance(value, list) and len(value) != len(transit_ids):
                raise ValueError(f"Packed {product}.{name} has a different length from transit_id")
        if not isinstance(row["source_id"], list) and check_id(row["source_id"], "source_id") != source_id:
            raise ValueError("Foreign or missing source_id in DataLink answer")
        for index in range(len(transit_ids)):
            yield {name: value[index] if isinstance(value, list) else value for name, value in row.items()}


_TYPES = {
    "short": I, "int": I, "integer": I, "long": I, "bigint": I, "smallint": I,
    "tinyint": I, "byte": I, "unsignedbyte": I, "double": F, "float": F, "real": F,
    "char": S, "unicodechar": S, "varchar": S, "string": S, "text": S, "boolean": B,
}


def gap_schema(metadata, rows):
    """Preserve all PHOTO gap columns using ESA metadata or observed JSON types."""
    fields = []
    fallback = SCHEMAS["gaia_gap"]
    for name, info in metadata.items():
        declared = info.get("datatype", info.get("type"))
        if declared is not None and str(declared).lower() not in _TYPES:
            raise ValueError(f"Unknown Gaia gap datatype for {name}: {declared!r}")
        expected = fallback.field(name).type if name in fallback.names else pa.null()
        dtype = I if is_id(name) else _TYPES.get(str(declared).lower(), expected)
        if pa.types.is_null(dtype):
            values = [row[name] for row in rows if row[name] is not None]
            dtype = pa.array(values).type if values else pa.null()
            if dtype not in (I, F, S, B, pa.null()):
                raise ValueError(f"Unexpected Gaia gap type for {name}: {dtype}")
        unit = info.get("unit")
        fields.append(pa.field(name, dtype, metadata={"unit": unit} if isinstance(unit, str) else None))
    return pa.schema(fields)


UNIT_ALIASES = {
    "days": "d", "days, BJD(TCB) minus 2455197.5": "d", "Julian year (TCB)": "yr",
    "Time[Barycentric JD in TCB - 2455197.5 (day)]": "d",
    "nanoseconds": "ns", "nanoseconds, TCB minus JD 2455197.5": "ns",
    "revolution": "rev", "revolutions": "rev", "ratio": "",
    "electron/s": "electron / s", "e-/s": "electron / s", "'electron'.s**-1": "electron / s",
}


def unit_matches(actual, expected):
    if not actual or not expected:
        return not actual and not expected
    actual, expected = (UNIT_ALIASES.get(unit, unit) for unit in (actual, expected))
    if actual == expected:
        return True

    def parse(text):
        try:
            return u.Unit(text)
        except ValueError:
            return u.Unit(text, format="vounit")

    try:
        return parse(actual).to(parse(expected)) == 1
    except ValueError:
        return False


def check_mirror_units(schema, metadata):
    for field in schema:
        expected = (field.metadata or {}).get(b"unit")
        actual = metadata.get(field.name, {}).get("unit")
        if expected and actual and not unit_matches(actual, expected.decode()):
            raise ValueError(f"Incompatible mirror unit for {field.name}: {actual!r}, expected {expected.decode()!r}")


def project(job, metadata, rows):
    product = job.product
    schema = SCHEMAS[product]
    output = []
    missing = set()
    permitted = set(job.ids)
    for name, info in metadata.items():
        declared = str(info.get("datatype", info.get("type"))).lower()
        if is_id(name) and _TYPES.get(declared) in (F, B):
            raise ValueError(f"{name} has a non-integer ID datatype: {declared}")
    if product in DATA_PRODUCTS:
        extras = EPOCH_EXTRAS[product]
        required = set(schema.names) - set(EPOCH_OPTIONAL.get(product, ()))
        columns(metadata, required, (*schema.names, *extras))
        rows = unpack_epoch(rows, product, job.source_id)
    elif product == "gaia_gap":
        columns(metadata, GAP_COLUMNS)
        schema = gap_schema(metadata, rows)
    elif product in CROSSMATCH:
        required = set(schema.names) - {"row_json", "solution_type"}
        if product == "nss":
            required.add("solution_type")
        columns(metadata, required)
        missing = {"solution_type"} - metadata.keys()
    elif product == "sso":
        columns(metadata, ("transit_id", "ra", "dec"))
        missing = set(schema.names) - metadata.keys() - {"row_json"}
    else:
        names = [name for name in schema.names if name != "target_source_id"]
        columns(metadata, names, names)
    if job.endpoint != "esa" and product != "gaia_gap":
        check_mirror_units(schema, metadata)
    for row in rows:
        for name, value in row.items():
            if is_id(name):
                check_id(value, name)
        if product in DATA_PRODUCTS:
            for name in extras.keys() & row.keys():
                typed(row[name], extras[name], name, is_id=is_id(name))
        elif product == "gaia_gap" and row["processing_module"] != "PHOTO":
            raise ValueError("Foreign processing_module in gaia_gap response")
        item = {}
        for field in schema:
            name = field.name
            if name == "target_source_id":
                item[name] = job.source_id
            elif name == "row_json":
                item[name] = json_text(row)
            else:
                item[name] = typed(row.get(name), field.type, name, is_id=is_id(name))
        if product not in ("sso", "gaia_gap", "field", *CONTROL_POOLS) and item["source_id"] not in permitted:
            raise ValueError("Foreign or missing source_id in response")
        if product in ("field", *CONTROL_POOLS) and item["source_id"] is None:
            raise ValueError(f"Missing source_id in {product} answer")
        if product == "sso" and item["transit_id"] not in permitted:
            raise ValueError("Foreign or missing transit_id in SSO answer")
        if product in DATA_PRODUCTS and item["transit_id"] is None:
            raise ValueError("Missing transit_id in DataLink answer")
        output.append(item)
    return schema, output, missing


def nonfinite(value):
    if isinstance(value, float):
        return not math.isfinite(value)
    return isinstance(value, list) and any(map(nonfinite, value))


def finite_or_null(value):
    """ESA JSON may carry NaN or Infinity. Keep them as missing values, never as numbers."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, list):
        return [finite_or_null(item) for item in value]
    return value


def has_null(value):
    return value is None or (isinstance(value, list) and any(map(has_null, value)))


def verify_gap_schema(schema, rows, reference, metadata):
    if reference is None:
        raise ValueError(NO_GAP_REFERENCE)
    columns(metadata, reference.names, reference.names)
    for field in reference:
        other = schema.field(field.name)
        if field.type != other.type and not (pa.types.is_null(field.type)
                                             and all(row[field.name] is None for row in rows)):
            raise ValueError(f"Mirror gaia_gap type differs from ESA for {field.name}")
        units = [(item.metadata or {}).get(b"unit", b"").decode() for item in (field, other)]
        if not unit_matches(*units):
            raise ValueError(f"Mirror gaia_gap unit differs from ESA for {field.name}: {units[1]!r} vs {units[0]!r}")


def decode(job, body, report, gap_reference=None):
    schema, rows, absent, nan_columns = SCHEMAS[job.product], [], set(), set()
    for metadata, raw in documents(body, job.product in DATA_PRODUCTS, job.endpoint,
                                   require_votable=job.product == "gaia_gap"):
        if report is not None:
            report["json_rows"] += len(raw)
            for name, info in metadata.items():
                dtype = info.get("datatype", info.get("type"))
                if dtype is None:
                    dtype = "/".join(sorted({type(row[name]).__name__ for row in raw})) or "unreported"
                report["columns"].setdefault(name, set()).add(str(dtype))
        nan_columns.update(name for row in raw for name, value in row.items() if nonfinite(value))
        raw = [{name: finite_or_null(value) for name, value in row.items()} for row in raw]
        if job.product not in DATA_PRODUCTS and len(raw) >= MAXREC:
            raise ValueError(f"TAP row limit reached ({MAXREC}); result may be truncated")
        schema, part, missing = project(job, metadata, raw)
        if job.product == "gaia_gap" and job.endpoint != "esa":
            # ESA's SELECT * contract preserves all columns and supplied units, not a fixed projection.
            verify_gap_schema(schema, part, gap_reference, metadata)
            schema = gap_reference
        rows.extend(part)
        absent.update(missing)
    unique = "transit_id" if job.product in DATA_PRODUCTS else "source_id"
    if job.product in (*DATA_PRODUCTS, "source", "field", *CONTROL_POOLS):
        if len({row[unique] for row in rows}) != len(rows):
            raise ValueError(f"Duplicate {unique} in {job.product} answer")
    key = "transit_id" if job.product in (*DATA_PRODUCTS, "sso") else "source_id"
    rows.sort(key=lambda row: (row.get(key) or 0, json_text(row)))
    reasons = []
    if not rows:
        reasons.append("ESA returned no rows.")
    if absent:
        reasons.append(f"Columns absent from ESA response: {', '.join(sorted(absent))}.")
    if nan_columns:
        reasons.append("ESA sent NaN or infinite values, stored as null, in: "
                       f"{', '.join(sorted(nan_columns))}.")
    nulls = sorted({name for row in rows for name, value in row.items()
                    if name not in absent and has_null(value)})
    if nulls:
        reasons.append(f"ESA supplied nulls without cell-level reasons in: {', '.join(nulls)}.")
    if rows and job.product in ("source", *CROSSMATCH, "sso"):
        missing_ids = sorted(set(job.ids) - {row[key] for row in rows})
        if missing_ids:
            reasons.append(f"No ESA row for {key}: {', '.join(map(str, missing_ids))}.")
    reason = " ".join(reasons) or None
    if reason and job.endpoint != "esa":
        reason = reason.replace("ESA", job.endpoint.upper())
    return pa.Table.from_pylist(rows, schema=schema), reason


def fetch_one(client, job, endpoint, report=None, gap_reference=None):
    canonical_query = job.query
    if endpoint != job.endpoint:
        job = replace(job, endpoint=endpoint)
    if job.unavailable:
        reply = Reply(reason=job.unavailable)
    elif job.product == "gaia_gap" and endpoint != "esa" and gap_reference is None:
        reply = Reply(reason=NO_GAP_REFERENCE, missing=True)
    else:
        reply = client.send(job)
    table = pa.Table.from_pylist([], schema=SCHEMAS[job.product])
    reason = reply.reason
    missing = reply.missing
    if reason is None:
        try:
            table, reason = decode(job, reply.body, report, gap_reference)
        except (ValueError, TypeError, OverflowError, pa.ArrowException, RuntimeError,
                zipfile.BadZipFile, zlib.error, EOFError, OSError) as exc:
            status, reason = FAILED, f"{type(exc).__name__}: {exc}"
            missing = isinstance(exc, MissingProduct) or bool(MISSING_TAP.search(reason))
        else:
            status = "RETURNED" if table.num_rows else "EMPTY"
    else:
        status = FAILED
        if reply.body and reply.code is not None and not 200 <= reply.code < 300:
            body = reply.body.lstrip()
            if body.startswith((b"<", b"{")):
                try:
                    service_document(body, job.endpoint, require_status=job.endpoint != "aip",
                                     require_votable=job.product == "gaia_gap" and body.startswith(b"<"))
                except (ValueError, TypeError, OverflowError, EOFError) as exc:
                    reason += f" ({str(exc)[:500]})"
            elif body:
                reason += f" ({body[:500].decode('utf-8', errors='replace')})"
            missing |= endpoint in TAP_CHAIN and bool(MISSING_TAP.search(reason))
    if status == FAILED and reply.code is not None and not reason.startswith("HTTP "):
        reason = f"HTTP {reply.code}: {reason}"
    url = reply.url or job.url
    log = dict(product=job.product, source_id=job.source_id, status=status, rows=table.num_rows,
               reason=reason, endpoint=job.endpoint, host=urlsplit(url).hostname, url=url,
               query=canonical_query, endpoint_query=url if job.method == "GET" else job.query,
               utc=datetime.now(timezone.utc).isoformat(), bytes=reply.byte_count, sha256=reply.digest)
    hop = {name: log[name] for name in
           ("endpoint", "host", "url", "endpoint_query", "status", "reason", "bytes", "sha256")}
    hop["attempted"] = reply.url is not None or reply.code is not None
    hop["transient"] = reply.transient
    if reply.lookup is not None:
        hop["lookup"] = reply.lookup
    if missing and not reply.transient and job.endpoint != "esa":
        hop["status"] = "SKIPPED"
    return table, log, reply.code, hop, reply.transient


def fetch(client, job, report=None, gap_reference=None):
    enabled = getattr(client, "endpoints", ("esa",))
    chain = endpoint_chain(job.product, enabled)
    history = []
    outcome = None
    had_transient = False
    for endpoint in chain:
        attempted = replace(job, endpoint=endpoint)
        known_missing = client.missing(attempted) if hasattr(client, "missing") else None
        if known_missing:
            history.append(dict(endpoint=endpoint, host=urlsplit(attempted.url).hostname, url=attempted.url,
                                status="SKIPPED", reason=known_missing, bytes=0, attempted=False, transient=False))
            continue
        table, log, code, hop, transient = fetch_one(client, job, endpoint, report, gap_reference)
        history.append(hop)
        had_transient |= transient
        if hop["status"] == "SKIPPED" and endpoint != "esa":
            if hop["attempted"] and endpoint in TAP_CHAIN and hasattr(client, "missing"):
                client.missing(attempted, hop["reason"])
            if outcome is None:
                outcome = table, log, code
            continue
        outcome = table, log, code
        if not transient or client.budget.stopped:
            break
    if outcome is None:
        reason = ("; ".join(hop["reason"] for hop in history) if history
                  else f"No eligible endpoint in ESA_ENDPOINTS for {job.product}")
        table, log, code, _, _ = fetch_one(client, replace(job, unavailable=reason), "esa")
        outcome = table, {**log, "endpoint": None, "host": None, "url": None, "endpoint_query": None}, code
    table, log, code = outcome
    retryable = log["status"] == FAILED and had_transient and not client.budget.stopped
    log["endpoint_attempts"] = json_text(dict(attempts=history, retryable=retryable))
    return table, log, code


def write_table(path, table):
    temporary = path.with_suffix(".tmp")
    pq.write_table(table, temporary, compression="zstd")
    temporary.replace(path)


def request_shard_name(job, endpoint):
    suffix = "" if endpoint == "esa" else f"-{endpoint or 'disabled'}"
    return f"{job.product}-{job.key}{suffix}.parquet"


def request_progress_product(jobs):
    products = {job.product for job in jobs}
    return "mixed" if len(products) > 1 else next(iter(products), "esa")


class Shards:
    """A single atomic Parquet file stores each response and its receipt."""

    def __init__(self, out, client, *, attempts=None):
        self.out, self.client = out, client
        self.work = out if attempts is None else attempts
        self.path = self.work / "requests"
        self.path.mkdir(parents=True, exist_ok=True)
        self.seeded = set()
        self.logs = {}

    def run(self, job):
        esa_path = self.request_path(job, "esa")
        chain = endpoint_chain(job.product, getattr(self.client, "endpoints", ("esa",)))
        for endpoint in chain:
            path = self.request_path(job, endpoint)
            if path.is_file() and self.receipt(path)["status"] != FAILED:
                return path
        if self.client.budget.stopped:
            return None
        reference = None
        if job.product == "gaia_gap" and esa_path.is_file() and self.receipt(esa_path)["status"] != FAILED:
            reference = pq.read_schema(esa_path).remove_metadata()
        table, log, _ = fetch(self.client, job, gap_reference=reference)
        path = self.request_path(job, log["endpoint"])
        if log["status"] == FAILED:
            print(f"{job.product} {job.ids[:1]}: {log['reason']}", file=sys.stderr)
        metadata = {**(table.schema.metadata or {}), b"esa_receipt": json_text(log).encode()}
        write_table(path, table.replace_schema_metadata(metadata))
        return path

    def request_path(self, job, endpoint):
        path = self.path / request_shard_name(job, endpoint)
        if self.work != self.out and path not in self.seeded:
            self.seeded.add(path)
            cached = self.out / "requests" / path.name
            if cached.is_symlink() or cached.parent.is_symlink():
                raise ValueError(f"ESA request cache contains a symlink: {cached}")
            if cached.is_file() and not path.exists():
                shutil.copyfile(cached, path)
        return path

    def commit_requests(self, paths):
        """Keep only the selected receipts once a producer has finished using the attempts."""
        if self.work == self.out:
            return
        for path in dict.fromkeys(p for p in paths if p is not None):
            if path.parent != self.path:
                raise ValueError("Selected ESA receipt is not a request attempt")
            self.receipt(path)
            destination = self.out / "requests" / path.name
            destination.parent.mkdir(parents=True, exist_ok=True)
            # atomic-publication: destination
            with TemporaryDirectory(dir=destination.parent, prefix=".receipt-publish-") as tmp:
                completed = Path(tmp) / path.name
                shutil.copyfile(path, completed)
                completed.replace(destination)

    def failed_for_progress(self, path):
        try:
            return path is None or self.receipt(path)["status"] not in ("RETURNED", "EMPTY")
        except (OSError, ValueError, KeyError, TypeError, pa.ArrowException):
            return True  # Leave receipt validation and handling to the existing merge code.

    def run_jobs(self, jobs, *, run=None, pool=None):
        """Keep the existing request order and report outcomes as they become available."""
        run = self.run if run is None else run
        product = request_progress_product(jobs)
        paths = []
        with AcquisitionProgress(f"{product}/requests", len(jobs), enabled=len(jobs) > 1) as progress:
            for path in (map(run, jobs) if pool is None else pool.map(run, jobs)):
                paths.append(path)
                progress.complete(failed=self.failed_for_progress(path) if progress.enabled else False)
        return paths

    def retry(self, jobs, paths, *, probe_breakers=True):
        """Repeat failed requests with a transient endpoint failure, one at a time."""
        paths = list(paths)
        for _ in range(RETRY_ROUNDS):
            again = []
            for i, path in enumerate(paths):
                if path is None:
                    continue
                log = self.receipt(path)
                if log["status"] != FAILED:
                    continue
                routing = json.loads(log["endpoint_attempts"]) if log.get("endpoint_attempts") else None
                retryable = (routing["retryable"] if routing is not None else
                             str(log["reason"]).endswith((f"after {TRIES} attempts", "; not requested")))
                if not retryable:
                    continue
                if not probe_breakers:
                    job = jobs[i]
                    chain = endpoint_chain(job.product, getattr(self.client, "endpoints", ("esa",)))
                    transient = (set(chain) if routing is None else
                                 {hop["endpoint"] for hop in routing["attempts"] if hop.get("transient") is True})
                    if not any(endpoint in transient and
                               not self.client.unavailable(replace(job, endpoint=endpoint).breaker_url)
                               for endpoint in chain):
                        continue
                again.append(i)
            if not again or self.client.budget.stopped:
                break
            self.client.sleep(RETRY_PAUSE_S)
            if probe_breakers:
                for endpoint in endpoint_chain(jobs[again[0]].product, getattr(self.client, "endpoints", ("esa",))):
                    self.client.probe_next(replace(jobs[again[0]], endpoint=endpoint).breaker_url)
            product = request_progress_product(jobs[i] for i in again)
            with AcquisitionProgress(f"{product}/retry-requests", len(again), enabled=len(jobs) > 1) as progress:
                for i in again:
                    paths[i] = self.run(jobs[i])
                    progress.complete(failed=self.failed_for_progress(paths[i]) if progress.enabled else False)
        return paths

    @staticmethod
    def receipt(path):
        return json.loads(pq.read_schema(path).metadata[b"esa_receipt"])

    def merge(self, product, paths):
        paths = tuple(paths)
        self.logs[product] = []
        successful = []
        for path in paths:
            if path is not None:
                log = self.receipt(path)
                self.logs[product].append(log)
                if log["status"] != FAILED:
                    successful.append(path)
        schema = SCHEMAS[product]
        if product == "gaia_gap" and successful:
            schema = pq.read_schema(successful[0]).remove_metadata()
        path = self.out / f"{product}.parquet"
        temporary = path.with_suffix(".tmp")
        optional = legacy_optional(product)
        with pq.ParquetWriter(temporary, schema, compression="zstd") as writer:
            for shard in successful:
                with pq.ParquetFile(shard) as parquet:
                    missing_optional = [field for field in schema
                                        if field.name in optional and field.name not in parquet.schema_arrow.names]
                    for batch in parquet.iter_batches():
                        for field in missing_optional:
                            batch = batch.add_column(schema.get_field_index(field.name), field,
                                                     pa.nulls(batch.num_rows, type=field.type))
                        writer.write_batch(batch.replace_schema_metadata(schema.metadata))
        temporary.replace(path)
        self.commit_requests(paths)

    def finish(self, *, declared=None, step=None):
        return finish_receipts(self.out, self.client, self.logs, declared=declared, step=step)


def finish_receipts(out, client, logs, *, declared=None, step=None):
    active_step, declared_set = esa_gaps.resolve_declaration(declared=declared, step=step)
    current = [log for logs in logs.values() for log in logs]
    path = out / "log.parquet"
    previous = pq.read_table(path).to_pylist() if path.is_file() else []
    receipts = [log for log in previous if log["product"] not in logs] + current
    esa_gaps.validate_receipt_statuses(receipts)
    summary_path = out / "summary.json"
    previous_products = {log["product"] for log in previous}
    previous_by_step = (esa_gaps.read_declared_by_step(summary_path, previous_products=previous_products)
                        if previous and summary_path.is_file() else {})
    receipt_products = {log["product"] for log in receipts}
    kept_by_step = {product: origin for product, origin in previous_by_step.items()
                    if product not in logs and product in receipt_products}
    current_by_step = {product: active_step for product in logs
                       if any(pair[0] == product for pair in declared_set)}
    effective_by_step = dict(sorted({**kept_by_step, **current_by_step}.items()))
    effective_declared = esa_gaps.pairs_for_product_steps(effective_by_step)
    for log in receipts:
        if log.get("url") and not log.get("host"):
            log["host"] = urlsplit(log["url"]).hostname
    receipts.sort(key=lambda log: (log["product"], log["source_id"] or 0, log["query"] or ""))
    classification = esa_gaps.classify_receipts(receipts, effective_declared)
    # A crash between writes must not leave the old summary beside a new log.
    summary_path.unlink(missing_ok=True)
    write_table(path, pa.Table.from_pylist(receipts, schema=LOG_SCHEMA))
    summary = {
        "rows": {path.stem: pq.read_metadata(path).num_rows
                 for path in sorted(out.glob("*.parquet"))},
        "requests": classification["requests"],
        "declared_by_step": effective_by_step,
        "declared_unavailability": esa_gaps.format_pairs(effective_declared),
        "expected_gaps": classification["expected_gaps"],
        "expected_gap_count": classification["expected_gap_count"],
        "expected_gaps_by_product": classification["expected_gaps_by_product"],
        "failures": classification["failures"],
        "failure_count": classification["failure_count"],
        "failures_by_product": classification["failures_by_product"],
        "bytes_this_run": client.budget.used,
        "max_bytes": client.budget.maximum,
        "volume_stopped": client.budget.stopped,
    }
    temporary = out / "summary.tmp"
    try:
        temporary.write_text(json_text(summary) + "\n", encoding="utf-8")
        temporary.replace(summary_path)
    finally:
        temporary.unlink(missing_ok=True)
    if client.budget.stopped:
        raise VolumeStop(f"Download stopped at --max-gb budget ({summary['max_bytes']} body bytes). "
                         "Finished request shards and log are saved.")
    failed = Counter((log["product"], log["reason"]) for log in current if log["status"] == FAILED)
    current_split = esa_gaps.classify_failure_reasons(failed, declared_set)
    requests_by_product = {product: len(items) for product, items in sorted(logs.items())}
    return dict(summary, failures_this_plan=failed.total(), failure_reasons_this_plan=failed,
                requests_this_plan=len(current),
                requests_by_product_this_plan=requests_by_product,
                expected_gaps_this_plan=current_split["expected_gap_count"],
                undeclared_failures_this_plan=current_split["failure_count"])


def read_input(path, fields, filters=None):
    schema = pq.read_schema(path)
    for name, dtype in fields:
        if name not in schema.names or schema.field(name).type != dtype:
            raise ValueError(f"Unexpected input schema in {path}: expected {name} as {dtype}")
    return pq.read_table(path, columns=[name for name, _ in fields], filters=filters).to_pylist()


def source_plan(data, selected, limit, *, admit_verified_tiers=False):
    from . import candidates as roster

    cand_path = data / "candidates" / "candidates.parquet"
    all_ids, fixed_ids = roster.read_roster_sets(cand_path)
    fields = [("source_id", I), ("packet_run", S), ("packet_directory", S)]
    candidates = {}
    links = set()
    for row in read_input(cand_path, fields):
        sid = row["source_id"]
        if sid is None or sid <= 0 or sid in candidates:
            raise ValueError(f"Invalid or duplicate candidate source_id: {sid!r}")
        run, directory = row["packet_run"], row["packet_directory"]
        if (run is None) != (directory is None) or run == "" or directory == "" or (run, directory) in links:
            raise ValueError(f"Incomplete or duplicate packet link for {sid}")
        if run is not None:
            links.add((run, directory))
        candidates[sid] = (run, directory)
    if set(candidates) != all_ids:
        raise ValueError("Candidate roster changed during read")
    if admit_verified_tiers:
        from . import shortlist_scope

        admitted, all_verified_ids = shortlist_scope.read_shortlist_selection(
            data / "tiers" / "tiers.parquet",
            data_root=data,
            require_sign_columns=True,
            require_origin_flags=True,
        )
        fixed_rows, non_fixed_rows = shortlist_scope.partition_by_origin(admitted)
        roster.verify_tiers_roster_match(all_ids, fixed_ids, fixed_rows, all_verified_ids)
        if all_ids == fixed_ids:
            for row in non_fixed_rows:
                candidates[row["source_id"]] = (None, None)
    ids = sorted(candidates)[:limit]
    packet_fields = [("run", S), ("directory", S)]
    missing = {}
    for product in selected:
        if product not in (*DATA_PRODUCTS, "field"):
            continue
        identity = "target_source_id" if product == "field" else "source_id"
        expected = {candidates[sid]: sid for sid in ids if candidates[sid][0] is not None}
        present = set()
        if expected:
            path = data / "packets" / f"{product}.parquet"
            filters = [("directory", "in", sorted({directory for _, directory in expected}))]
            for row in read_input(path, packet_fields + [(identity, I)], filters):
                key = (row["run"], row["directory"])
                if key in expected:
                    if row[identity] != expected[key]:
                        raise ValueError(f"Foreign packet {identity} in {path} for {key}")
                    present.add(key)
        missing[product] = [sid for sid in ids if candidates[sid] not in present]
    return ids, missing


def field_coordinates(out):
    path = out / "source.parquet"
    if not path.is_file():
        return {}
    rows = read_input(path, [("source_id", I), ("ra", F), ("dec", F)])
    return {row["source_id"]: (row["ra"], row["dec"]) for row in rows
            if row["ra"] is not None and row["dec"] is not None}


def sources(data, client, only=None, limit=None, *, bucket_only=True, admit_verified_tiers=False):
    from . import fetch_routed, window_provenance

    if admit_verified_tiers and not bucket_only:
        raise ValueError("Admitted non-fixed tier sources require bucket-only ESA acquisition")
    if (data / "candidates" / window_provenance.TABLE).is_file():
        if limit is not None:
            raise ValueError("Candidate bucket receipts must cover the complete roster")
        products = tuple(p for p in fetch_routed.CANDIDATE_REQUEST_PRODUCTS if only is None or p in only)
        return fetch_routed.candidate_sources(data, client, products=products,
                                              admit_verified_tiers=admit_verified_tiers)
    if only is not None and event_log.PRODUCT in only:
        raise ValueError("The Event Log sources product requires a candidate roster with window provenance")
    if route := fetch_routed.configured():
        return route.sources(data, client, only, limit, bucket_only=bucket_only,
                             admit_verified_tiers=admit_verified_tiers)
    selected = tuple(product for product in SOURCE_PRODUCTS if only is None or product in only)
    ids, missing = source_plan(data, selected, limit, admit_verified_tiers=admit_verified_tiers)
    with fetch_routed.request_workspace(data / "esa", client, data) as shards:
        def run(job):
            if bucket_only:
                return fetch_routed.bucket_receipt(shards, job, None, fetch_routed.unavailable_answers([job], configured=False)[0], None)
            return shards.run(job)

        for product in selected:
            if product in DATA_PRODUCTS:
                continue
            if product == "gaia_gap":
                jobs = [tap_job(product)]
            elif product == "field":
                positions = field_coordinates(shards.out)
                jobs = [tap_job(product, (sid,), positions.get(sid)) for sid in missing[product]]
            else:
                jobs = [tap_job(product, chunk) for chunk in batched(ids, CHUNK_IDS)]
            shards.merge(product, shards.run_jobs(jobs, run=run))
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            for product in selected:
                if product in DATA_PRODUCTS:
                    jobs = [Job(product, (sid,)) for sid in missing[product]]
                    paths = shards.run_jobs(jobs, run=run, pool=pool)
                    if not bucket_only:
                        paths = shards.retry(jobs, paths)
                    shards.merge(product, paths)
        return shards.finish()


def sso(data, client, *, rebuild_root=None):
    from . import fetch_routed

    return fetch_routed.candidate_sso(data, client, rebuild_root=rebuild_root)


def probe(client, sid, transit_id=None):
    """Print one receipt per product without writing shards or merging tables."""
    failed = False
    position, measured = None, None
    for product in (*SOURCE_PRODUCTS, "sso"):
        schema_only = None
        if product in DATA_PRODUCTS:
            job = Job(product, (sid,))
        elif product == "sso":
            tid = transit_id if transit_id is not None else measured
            if tid is None:
                job = Job("sso", sql="SELECT * FROM gaiadr4.sso_observation WHERE 1=0")
                schema_only = "No DataLink transit available. Pass --transit-id to test an exact match."
            else:
                job = tap_job(product, (tid,))
        elif product == "field" and position is None:
            names = ",".join(name for name in SCHEMAS["field"].names if name != "target_source_id")
            job = Job("field", (sid,), f"SELECT {names} FROM gaiadr4.gaia_source WHERE 1=0")
            schema_only = "No Gaia source coordinates available for a cone query."
        elif product == "gaia_gap":
            query = tap_job(product).sql.replace("SELECT", "SELECT TOP 1", 1)
            job = Job(product, sql=query)
        else:
            job = tap_job(product, (sid,), position)
        report = {"columns": {}, "json_rows": 0}
        table, log, code = fetch(client, job, report)
        if product == "source" and table.num_rows:
            row = table.to_pylist()[0]
            if row["ra"] is not None and row["dec"] is not None:
                position = (row["ra"], row["dec"])
        if product in DATA_PRODUCTS and measured is None and table.num_rows:
            measured = table.column("transit_id")[0].as_py()
        failed |= log["status"] == FAILED or schema_only is not None
        report["columns"] = {name: "/".join(sorted(types)) for name, types in report["columns"].items()}
        print(json_text({**log, **report, "http_code": code, "schema_only": schema_only}))
        if client.budget.stopped:
            raise VolumeStop("Probe stopped by --max-gb.")
    return int(failed)


def mirror_samples(out, n):
    """Use only the original ESA parts, never the merged or bulk-recovered output."""
    parts = defaultdict(list)
    for path in sorted((out / "requests").glob("*.parquet")):
        # Current mirror shard names have an endpoint suffix. Legacy ESA names do not.
        if not re.fullmatch(r".+-[0-9a-f]{64}", path.stem):
            continue
        log = Shards.receipt(path)
        if (log["product"] in (*SOURCE_PRODUCTS, "sso") and log["status"] in ("RETURNED", "EMPTY")
                and log["url"] in (TAP, DATALINK)):
            parts[log["product"]].append((path, log))
    for product in (*SOURCE_PRODUCTS, "sso"):
        matching = sorted(parts[product], key=lambda part: (part[1]["utc"], part[0]), reverse=True)
        if product == "gaia_gap":
            yield product, [], [(tap_job(product), pq.read_table(matching[0][0]))] if matching else []
            continue
        by_id = {}
        identity = "target_source_id" if product == "field" else "source_id"
        for path, log in matching:
            if not log["rows"]:
                continue
            ids = ([log["source_id"]] if product in (*DATA_PRODUCTS, "field") else
                   pq.read_table(path, columns=[identity])[identity].to_pylist())
            for sid in ids:
                if sid is not None:
                    by_id.setdefault(sid, (path, log))
        ids = sorted(by_id)[:n]
        if product in (*DATA_PRODUCTS, "field"):
            jobs = [(Job(product, (sid,), by_id[sid][1]["query"] if product == "field" else None),
                     pq.read_table(by_id[sid][0])) for sid in ids]
        elif product == "sso":
            files = {by_id[sid][0] for sid in ids}
            tids = sorted({row["transit_id"] for path in files for row in
                           pq.read_table(path, columns=["source_id", "transit_id"],
                                         filters=[("source_id", "in", ids)]).to_pylist()})
            all_rows = defaultdict(list)
            for path, _ in matching:
                rows = pq.read_table(path, filters=[("transit_id", "in", tids)]).to_pylist() if tids else []
                by_transit = defaultdict(list)
                for row in rows:
                    by_transit[row["transit_id"]].append(row)
                for tid, present in by_transit.items():
                    all_rows.setdefault(tid, present)
            jobs = [(tap_job(product, chunk), pa.Table.from_pylist(
                [row for tid in chunk for row in all_rows[tid]], schema=SCHEMAS[product]))
                    for chunk in batched(tids, CHUNK_IDS)]
        else:
            files = {by_id[sid][0] for sid in ids}
            rows = [row for path in sorted(files)
                    for row in pq.read_table(path, filters=[(identity, "in", ids)]).to_pylist()
                    if path == by_id[row[identity]][0]]
            jobs = [(tap_job(product, chunk), pa.Table.from_pylist(
                [row for row in rows if row[identity] in chunk], schema=SCHEMAS[product]))
                    for chunk in batched(ids, CHUNK_IDS)]
        yield product, ids, jobs


def compare_answers(product, esa, mirror, result):
    if product in (*DATA_PRODUCTS, "sso"):
        keys = ("transit_id",)
    elif product in CROSSMATCH:
        keys = ("source_id", "solution_id")
    elif product == "gaia_gap":
        keys = tuple(GAP_COLUMNS[:-1])
    else:
        keys = ("source_id",)
    columns = sorted(set(esa.column_names) | set(mirror.column_names))
    result["columns_compared"] = sorted(set(result["columns_compared"]) | set(columns))

    def grouped(table):
        groups = defaultdict(list)
        for row in table.to_pylist():
            groups[json_text([row.get(key) for key in keys])].append(row)
        return groups

    def mismatch(example):
        result["mismatches"] += 1
        if len(result["examples"]) < 5:
            result["examples"].append(example)

    left, right = grouped(esa), grouped(mirror)
    for key in sorted(left.keys() | right.keys()):
        unmatched = []
        right_rows = sorted(right[key], key=json_text)
        for row in sorted(left[key], key=json_text):
            if row in right_rows:
                right_rows.remove(row)
                result["rows_compared"] += 1
                result["exact_matches"] += 1
            else:
                unmatched.append(row)
        for a, b in zip(unmatched, right_rows):
            result["rows_compared"] += 1
            differences = {name: {"esa": a.get(name), "mirror": b.get(name)} for name in columns
                           if (name in a) != (name in b) or a.get(name) != b.get(name)}
            mismatch(dict(key=dict(zip(keys, json.loads(key))), columns=differences))
        for row in unmatched[len(right_rows):]:
            mismatch(dict(key=dict(zip(keys, json.loads(key))), missing_from="mirror", esa=row))
        for row in right_rows[len(unmatched):]:
            mismatch(dict(key=dict(zip(keys, json.loads(key))), missing_from="esa", mirror=row))


def mirror_check(data, client, n):
    out = data / "esa"
    out.mkdir(parents=True, exist_ok=True)
    results = {}
    for product, ids, jobs in mirror_samples(out, n):
        endpoints = {}
        results[product] = dict(source_ids=ids, esa_rows=sum(table.num_rows for _, table in jobs),
                                endpoints=endpoints)
        for endpoint in endpoint_chain(product, client.endpoints - {"esa"}):
            result = dict(rows_compared=0, columns_compared=[], exact_matches=0, mismatches=0,
                          examples=[], requests=[])
            endpoints[endpoint] = result
            for job, baseline in jobs:
                reference = baseline.schema.remove_metadata() if product == "gaia_gap" else None
                table, log, _, hop, _ = fetch_one(client, job, endpoint, gap_reference=reference)
                result["requests"].append(dict(ids=job.ids, rows=log["rows"], **hop))
                if log["status"] != FAILED:
                    compare_answers(product, baseline, table, result)
            failed = sum(request["status"] in (FAILED, "SKIPPED") for request in result["requests"])
            result["status"] = ("no_esa_answer" if not jobs else
                                "unavailable" if failed == len(jobs) else
                                "partial" if failed else
                                "mismatch" if result["mismatches"] else "match")
    report = dict(n=n, products=results)
    temporary = out / "mirror_check.tmp"
    temporary.write_text(json_text(report) + "\n", encoding="utf-8")
    temporary.replace(out / "mirror_check.json")
    summary = {product: {name: {key: value[key] for key in
                                 ("status", "rows_compared", "exact_matches", "mismatches")}
                         for name, value in info["endpoints"].items()}
               for product, info in results.items()}
    print("Gaia mirror check " + json_text(summary))
    return report


def rebuild_result(command, declared, summary):
    expected_counts = summary.get("expected_requests_this_plan")
    if command == "candidate-sources":
        singleton = {"gaia_gap", event_log.PRODUCT}
        if expected_counts is not None and any(
                count <= 0 for product, count in expected_counts.items() if product not in singleton):
            raise ValueError("Candidate roster must be non-empty in rebuild mode")
        by_product = summary.get("requests_by_product_this_plan")
        if by_product and not any(
                count > 0 for product, count in by_product.items() if product not in singleton):
            raise ValueError("Missing candidate-product ESA request receipts")
    return esa_gaps.evaluate_plan(
        command, declared, summary, source="esa/log.parquet", expected_counts=expected_counts
    )[0]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path)
    parser.add_argument("--max-gb", type=float, default=DEFAULT_GB)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("sources", "candidate-sources", "sso", "candidate-sso", "probe", "mirror-check"):
        command = commands.add_parser(name)
        command.add_argument("--data", type=Path, default=argparse.SUPPRESS)
        command.add_argument("--max-gb", type=float, default=argparse.SUPPRESS)
        if name in ("candidate-sources", "candidate-sso"):
            command.add_argument("--rebuild", action="store_true", help="Apply the declared rebuild gap policy.")
        if name in ("sources", "candidate-sources"):
            command.add_argument("--admit-verified-tiers", action="store_true",
                                 help="Widen the bucket-only roster with verified non-fixed Tier A sources from tiers/tiers.parquet.")
            command.add_argument("--if-non-fixed-admitted", action="store_true",
                                 help="Verify tiers/tiers.parquet and exit 0 without rewriting esa/ when no non-fixed Tier A rows exist.")
        if name == "sources":
            command.add_argument("--only", nargs="+", help="Product names, separated by spaces or commas. "
                                 "Field-only runs need existing source.parquet coordinates.")
            command.add_argument("--allow-selective-network", action="store_true",
                                 help="Also requires a separately recorded owner go for selective access.")
            command.add_argument("--limit", type=int, help="First N candidates in source_id order.")
        if name == "probe":
            command.add_argument("source_id", help="Gaia DR4 source ID as a decimal integer")
            command.add_argument("--transit-id", help="Known marked transit to use for the SSO probe")
        if name == "mirror-check":
            command.add_argument("--n", type=int, default=5, help="First N source IDs with an ESA answer per product.")
    args = parser.parse_args(argv)
    if args.command != "probe" and args.data is None:
        parser.error("--data is required for sources, sso and mirror-check")
    byte_limit = args.max_gb * GB
    if not math.isfinite(byte_limit) or byte_limit < 1:
        parser.error("--max-gb must be finite and allow at least one byte")
    if getattr(args, "if_non_fixed_admitted", False):
        if not getattr(args, "admit_verified_tiers", False):
            parser.error("--if-non-fixed-admitted requires --admit-verified-tiers")
        from . import shortlist_scope

        admitted, _ = shortlist_scope.read_shortlist_selection(
            args.data / "tiers/tiers.parquet",
            data_root=args.data,
            require_sign_columns=True,
            require_origin_flags=True,
        )
        _, non_fixed = shortlist_scope.partition_by_origin(admitted)
        if not non_fixed:
            return 0
    declared = None
    if getattr(args, "rebuild", False):
        declared = esa_gaps.declare(args.command, routed=True)
        esa_gaps.announce(args.command, declared)
    try:
        client = Client(int(byte_limit))
    except ValueError as exc:
        parser.error(str(exc))
    try:
        if args.command == "sources":
            only = {item for value in args.only for item in value.split(",")} if args.only else None
            if only is not None and (unknown := only - {*SOURCE_PRODUCTS, event_log.PRODUCT}):
                parser.error(f"unknown --only products: {sorted(unknown)}")
            if args.limit is not None and args.limit <= 0:
                parser.error("--limit must be positive")
            step_name = "sources"
            with esa_gaps.active_declaration(step_name, esa_gaps.declare(step_name, routed=False)):
                if args.admit_verified_tiers:
                    summary = sources(args.data, client, only, args.limit,
                                      bucket_only=not args.allow_selective_network,
                                      admit_verified_tiers=True)
                else:
                    summary = sources(args.data, client, only, args.limit,
                                      bucket_only=not args.allow_selective_network)
        elif args.command == "candidate-sources":
            from .fetch_routed import candidate_sources

            step_name = "candidate-sources" if declared is not None else "sources"
            with esa_gaps.active_declaration(step_name, declared or frozenset()):
                if args.admit_verified_tiers:
                    summary = candidate_sources(args.data, client, admit_verified_tiers=True)
                else:
                    summary = candidate_sources(args.data, client)
        elif args.command in ("sso", "candidate-sso"):
            step_name = "candidate-sso" if declared is not None else "sso"
            with esa_gaps.active_declaration(step_name, declared or frozenset()):
                summary = sso(args.data, client)
        elif args.command == "mirror-check":
            if args.n <= 0:
                parser.error("--n must be positive")
            mirror_check(args.data, client, args.n)
            return 0
        else:
            sid = check_id(args.source_id, "source_id")
            tid = check_id(args.transit_id, "transit_id")
            if sid <= 0:
                parser.error("source_id must be positive")
            return probe(client, sid, tid)
    except VolumeStop as exc:
        print(exc, file=sys.stderr)
        return 2
    try:
        if declared is not None:
            return rebuild_result(args.command, declared, summary)
        return esa_gaps.evaluate_plan(
            step_name, frozenset(), summary, source="esa/log.parquet", allow_empty=True
        )[0]
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 3
