"""Convert frozen VSX and encode the short-list SIMBAD request and answer."""

from collections import defaultdict
from contextlib import contextmanager
import hashlib
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import math
import re
import signal
import time

import pyarrow as pa
import pyarrow.parquet as pq
from cat1 import egress

from . import literature_mappings as lm, novelty as n, novelty_store as store, shortlist_scope, votable_inline


CONNECT_SECONDS, REQUEST_SECONDS = 5, 30
SHORT_LIST_SCHEMA = pa.schema([("source_id", pa.int64()), ("ra", pa.float64()), ("dec", pa.float64())])
VSX_BATCH = 65_536
SIMBAD_RESPONSE_LIMIT = 16 * 1024**2


def verify_vsx_checksum(text):
    entries = []
    for line in text.splitlines():
        match = re.fullmatch(r"([0-9a-fA-F]{64}) [ *](?:\./)?vsx\.dat", line)
        if match:
            entries.append(match[1].lower())
    if len(entries) != 1:
        raise ValueError("SHA256SUMS must identify exactly one vsx.dat checksum")
    pinned = store.require_vsx_pin()
    if entries[0] != pinned:
        raise ValueError("Staged VSX vsx.dat SHA-256 mismatch with the in-code pin")
    return pinned


def vsx_record(line):
    """Parse bytes, not Unicode character offsets. Byte ranges are from the pinned ReadMe."""
    data = line.removesuffix(b"\n")
    if len(data) != 209 or not line.endswith(b"\n"):
        raise ValueError("Invalid VSX fixed-width record")
    for index in (8, 39, 41, 51, 61, 92, 157, 177, 179):
        if data[index] != 32:
            raise ValueError("Invalid VSX column separator")

    def field(start, end):
        return data[start - 1:end].strip().decode("utf-8") or None

    raw_oid, name, raw_flag = field(1, 8), field(10, 39), field(41, 41)
    if raw_oid is None or raw_flag is None:
        raise ValueError("Missing VSX oid or variability_flag")
    oid, flag = int(raw_oid), int(raw_flag)
    ra, dec = float(field(43, 51)), float(field(53, 61))
    value = field(159, 177)
    period = float(value) if value is not None else None
    oid = lm.require_positive_int64(oid, "oid")
    flag = lm.validate_vsx_flag(flag)
    if not (name and 0 <= ra <= 360 and -90 <= dec <= 90
            and (period is None or math.isfinite(period) and period >= 0)):
        raise ValueError("Invalid VSX identifier, coordinate, flag or period")
    return dict(oid=oid, name=name, type=field(63, 92), variability_flag=flag,
                ra=ra % 360, dec=dec, period_days=period,
                period_limit=field(157, 157), period_uncertainty=field(179, 179))


def convert_vsx(raw, checksums, target, retrieved_utc):
    pinned = verify_vsx_checksum(checksums.read_text(encoding="utf-8"))
    rows, size, batch, digest, seen_oids = 0, 0, [], hashlib.sha256(), set()
    # atomic-publication: target
    with TemporaryDirectory(dir=target.parent) as scratch:
        temporary = Path(scratch) / "vsx.parquet"
        with raw.open("rb") as stream, pq.ParquetWriter(temporary, store.VSX_SCHEMA, compression="zstd") as writer:
            while line := stream.readline(211):
                rows += 1
                size += len(line)
                if size > store.VSX_BYTES:
                    raise ValueError("Staged VSX byte count differs from the pinned catalogue")
                digest.update(line)
                try:
                    record = vsx_record(line)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"vsx.dat row {rows}: {exc}") from exc
                if record["oid"] in seen_oids:
                    raise ValueError(f"Duplicate VSX oid: {record['oid']}")
                seen_oids.add(record["oid"])
                batch.append(record)
                if len(batch) == VSX_BATCH:
                    writer.write_table(pa.Table.from_pylist(batch, schema=store.VSX_SCHEMA))
                    batch.clear()
            if batch:
                writer.write_table(pa.Table.from_pylist(batch, schema=store.VSX_SCHEMA))
        sha = digest.hexdigest()
        if sha != pinned:
            raise ValueError("Staged VSX vsx.dat SHA-256 mismatch with the in-code pin")
        if size != store.VSX_BYTES:
            raise ValueError("Staged VSX byte count differs from the pinned catalogue")
        if rows != store.VSX_ROWS:
            raise ValueError("Staged VSX row count differs from the pinned ReadMe")
        temporary.replace(target)
    return dict(source_url=store.VSX_URL, catalogue_version=store.VSX_VERSION,
                retrieved_utc=retrieved_utc, bytes=size, rows=rows, sha256=sha)


class RequestDeadline(RuntimeError):
    pass


@contextmanager
def wall_timeout(seconds):
    # Cloud runs on Linux on the main thread. Windows is used only for offline fixture tests.
    if not hasattr(signal, "setitimer"):
        yield
        return

    def expire(*_):
        raise RequestDeadline("SIMBAD request wall-clock timeout")

    previous = signal.signal(signal.SIGALRM, expire)
    try:
        signal.setitimer(signal.ITIMER_REAL, seconds)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def read_short_list(path, expected_sha256):
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError("Short-list SHA-256 mismatch")
    # Parse the exact bytes that were hashed, even if the path is replaced later.
    with pq.ParquetFile(BytesIO(raw)) as parquet:
        schema = parquet.schema_arrow
        if (len(schema) != len(SHORT_LIST_SCHEMA) or set(schema.names) != set(SHORT_LIST_SCHEMA.names)
                or any(schema.field(field.name).type != field.type for field in SHORT_LIST_SCHEMA)):
            raise ValueError("Short list must contain exactly int64 source_id and float64 ra and dec")
        if not parquet.metadata.num_rows:
            raise ValueError("Short list must not be empty")
        rows = parquet.read().to_pylist()
    ids = {row["source_id"] for row in rows}
    if None in ids or min(ids) <= 0 or len(ids) != len(rows):
        raise ValueError("Short list contains an invalid or duplicate source ID")
    for row in rows:
        ra, dec = row["ra"], row["dec"]
        if not (n.finite(ra) and n.finite(dec) and 0 <= ra < 360 and -90 <= dec <= 90):
            raise ValueError("Short list contains an invalid coordinate")
        if ra in ids or dec in ids:
            raise ValueError("Short-list coordinate equals a local source ID")
    return rows


def build_simbad_input(short_list_path, expected_sha256, export_receipt_path):
    """Build and verify the offline positions-only SIMBAD upload plus its pre-send origin-count receipt."""
    rows = read_short_list(Path(short_list_path), expected_sha256)
    receipt_path = Path(export_receipt_path)
    if receipt_path.is_symlink() or not receipt_path.is_file():
        raise ValueError(f"Missing or non-regular export receipt: {receipt_path}")
    try:
        export_receipt = json.loads(receipt_path.read_bytes())
    except (OSError, ValueError) as exc:
        raise ValueError(f"Invalid export receipt JSON: {receipt_path}") from exc
    validated = shortlist_scope.validate_att_export_receipt(
        export_receipt,
        expected_short_list_sha256=expected_sha256,
        expected_short_list_rows=len(rows),
    )
    upload = votable_inline.positions_upload((row["ra"], row["dec"]) for row in rows)
    votable_inline.require_positions_only(upload)
    simbad_receipt = {
        "short_list_sha256": expected_sha256,
        "upload_sha256": hashlib.sha256(upload).hexdigest(),
        "rows": len(rows),
        "rows_by_origin": validated["short_list_by_origin"],
        "not_sent_by_reason": validated["not_sent_by_reason"],
        "att_external_roster_record": validated["att_external_roster_record"],
        "fc4_external_roster_go": validated["fc4_external_roster_go"],
        "fc4_external_roster_go_record": export_receipt.get("fc4_external_roster_go_record"),
        "positions_only_verified": True,
    }
    return upload, simbad_receipt


def _query_simbad(session, key_to_source, upload, clock):
    endpoint = "CDS_TAP"
    url, query = store.SIMBAD_URLS[endpoint], store.SIMBAD_ADQL
    entry = dict(source_ids=list(key_to_source.values()), endpoint=endpoint, url=url, query=query,
                 utc=store.utc_now(), upload_sha256=hashlib.sha256(upload).hexdigest(), bytes=0)
    params = dict(REQUEST="doQuery", LANG="ADQL", FORMAT="votable/td", QUERY=query, MAXREC=str(n.MAXREC),
                  UPLOAD="candidates,param:candidates")
    files = {"candidates": ("candidates.xml", upload, "application/x-votable+xml")}
    deadline = clock() + REQUEST_SECONDS
    try:
        with wall_timeout(REQUEST_SECONDS):
            with session.post(url, data=params, files=files, stream=True,
                              headers={"Accept-Encoding": "identity"},
                              timeout=(CONNECT_SECONDS, REQUEST_SECONDS), allow_redirects=False) as response:
                code = entry["http_status"] = response.status_code
                length = response.headers.get("Content-Length")
                if length is not None and (not length.isdecimal() or int(length) > SIMBAD_RESPONSE_LIMIT):
                    raise ValueError("SIMBAD answer exceeds byte limit or has invalid Content-Length")
                if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                    raise ValueError("SIMBAD answer must use identity encoding")
                data = bytearray()
                for block in response.iter_content(chunk_size=64 * 1024):
                    if len(data) + len(block) > SIMBAD_RESPONSE_LIMIT:
                        raise ValueError("SIMBAD answer exceeds byte limit")
                    data.extend(block)
                if length is not None and int(length) != len(data):
                    raise ValueError("Truncated SIMBAD answer")
                body = bytes(data)
            entry.update(bytes=len(body), sha256=hashlib.sha256(body).hexdigest(),
                         response=body, answered_utc=store.utc_now())
            if code != 200:
                raise ValueError(f"HTTP {code}")
            matches = n.parse_tap_answers(n.SIMBAD, body, set(key_to_source))
            if clock() >= deadline:
                raise RequestDeadline("SIMBAD request wall-clock timeout")
    except (egress.RequestException, RequestDeadline, OSError, TypeError, ValueError, OverflowError) as exc:
        return [], dict(entry, status="FAILED", reason=f"{type(exc).__name__}: {exc}")
    return matches, dict(entry, status="RETURNED" if matches else "EMPTY")


def _seal_simbad_rows(rows, digest, output, session, clock=time.monotonic):
    """Used by the cloud publisher only after taking the global lock."""
    # Negative sequential keys in input order cannot equal any positive Gaia source ID.
    keyed = [(key, row) for key, row in enumerate(rows, start=1)]
    key_to_source = {-key: row["source_id"] for key, row in keyed}
    upload = votable_inline.positions_upload((row["ra"], row["dec"]) for row in rows)
    matches, entry = _query_simbad(session, key_to_source, upload, clock)
    by_source = defaultdict(list)
    for answer in matches:
        by_source[key_to_source[answer.pop("row_key")]].append(answer)
    failed = entry["status"] == "FAILED"
    results = []
    for row in rows:
        answers = by_source[row["source_id"]]
        results.append(dict(row, endpoint=None if failed else entry["endpoint"], query=entry["query"],
                            answered_utc=None if failed else entry["answered_utc"],
                            answers=None if failed else answers, missing_reason=entry.get("reason"),
                            status="MISSING" if failed else "RETURNED" if answers else "EMPTY"))
    n.write_table(output / "simbad_requests.parquet", pa.Table.from_pylist([entry], schema=store.REQUEST_SCHEMA))
    n.write_table(output / "simbad.parquet", pa.Table.from_pylist(results, schema=store.SIMBAD_SCHEMA))
    return dict(source_urls=store.SIMBAD_URLS, adql=store.SIMBAD_ADQL, rows=len(results),
                retrieved_utc=store.utc_now(), short_list_sha256=digest)
