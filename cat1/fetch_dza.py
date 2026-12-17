"""Recover missing Gaia DR4 epoch products from DZA using bounded range reads."""

if __name__ == "__main__":
    from cat1.fetch_dza import cli

    raise SystemExit(cli())

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
import csv
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
import traceback
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from cat1 import egress

from tools.backup_upload import CREATE_ONLY, release_prefix
from . import fetch_bulk as bulk
from . import fetch_esa as esa


REGIONS = "https://gaia.dzastro.de/healpix-tiles-min-max-source-id.csv"
TILES = "https://xrootd01.desrc.tudastro.de:1095/data-gaia/tiles"
TABLES = {"af": "EpochPhotometryCcd", "ast": "EpochAstrometry", "phot": "EpochPhotometry"}
REGION = re.compile(r"[0-9AB][0-3]{0,12}")
CONTENT_RANGE = re.compile(r"bytes (\d+)-(\d+)/(\d+)")
ABSENT = re.compile(r"\bHTTP(?:Error)?\s+404\b|\b404\s*[:.]|\b404 Not Found\b"
                    r"|\bmatched no objects\b|\bNo URLs matched\b", re.I)
DEFAULT_GB = 200
MAX_RANGE = 8 * 1024**2
MAX_FOOTER = 64 * 1024**2
MAX_EXTENSION = 1024**2
PART_NAME = re.compile(r"dza-(af|ast|phot)-(\d+)(?:-[0-9a-f]{64})?\.parquet")
CHECK_LIMIT = 5


class Ranges:
    """One in-flight HTTP request for the entire run, including retries."""

    def __init__(self, session, maximum):
        self.session = session
        self.maximum = maximum
        self.charged = 0
        self.used = 0
        self.attempt_errors = Counter()
        self.selection = {}

    def select(self, product, ids):
        if isinstance(self.session, egress.Session):
            self.session.require_dza_sources(product, ids)
            self.selection = {"dza_product": product, "dza_sources": tuple(ids)}

    def request(self, url, start, end, size=None):
        length = end - start + 1
        if not (0 <= start <= end and 0 < length <= MAX_RANGE and (size is None or end < size)):
            raise ValueError(f"Invalid DZA range {start}-{end} for {url}")

        precharge = url == REGIONS and isinstance(self.session, egress.Session)

        def receive(response):
            match = CONTENT_RANGE.fullmatch(response.headers.get("Content-Range", ""))
            if response.status_code != 206 or not match:
                raise ValueError(f"Expected HTTP 206 with Content-Range for {url}")
            first, last, total = map(int, match.groups())
            if ((first, last) != (start, end) or total <= end or (size is not None and total != size)
                    or response.headers.get("Content-Encoding", "identity").lower() != "identity"
                    or response.headers.get("Content-Length", str(length)) != str(length)):
                raise ValueError(f"Incorrect DZA range response for {url}")
            # Charge the entire accepted range even if the body breaks partway through.
            if not precharge:
                self.charged += length
            body = bytearray()
            while len(body) < length:
                block = response.raw.read(min(length - len(body), esa.BLOCK))
                if not block:
                    raise bulk.IncompleteTransfer(f"Short DZA range for {url}")
                self.used += len(block)
                body.extend(block)
            return bytes(body), total

        def observed(response):
            try:
                return receive(response)
            except Exception as exc:
                self.attempt_errors[type(exc).__name__] += 1
                raise

        class LimitedSession:
            def get(inner, *args, **kwargs):
                if self.charged + length > self.maximum:
                    raise esa.VolumeStop(f"DZA: next range would exceed --max-gb ({self.maximum} bytes)")
                if precharge:
                    # Egress observes these bytes before returning the official inventory.
                    self.charged += length
                try:
                    if isinstance(self.session, egress.Session):
                        response = self.session._dza_get(*args, **kwargs, **self.selection)
                    else:
                        response = self.session.get(*args, **kwargs, **self.selection)
                except Exception as exc:
                    self.attempt_errors[type(exc).__name__] += 1
                    raise
                if 400 <= response.status_code < 600:
                    self.attempt_errors[f"HTTP_{response.status_code}"] += 1
                return response

        return bulk.get(LimitedSession(), url, observed, allow_redirects=False,
                        headers={"Range": f"bytes={start}-{end}", "Accept-Encoding": "identity"})

    def read(self, url, start, length, size):
        return b"".join(self.request(url, offset, min(offset + MAX_RANGE, start + length) - 1, size)[0]
                        for offset in range(start, start + length, MAX_RANGE))


def regions(ranges):
    head, size = ranges.request(REGIONS, 0, 0)
    if size > MAX_RANGE:
        raise ValueError("Unexpectedly large DZA region list")
    raw = head + ranges.read(REGIONS, 1, size - 1, size)
    return parse_regions(raw)


def parse_regions(raw):
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    if reader.fieldnames != ["region", "min_source_id", "max_source_id"]:
        raise ValueError("Unexpected DZA region list columns")
    result = set()
    for row in reader:
        value = row["region"].removeprefix("region=")
        if value in result or not REGION.fullmatch(value):
            raise ValueError(f"Invalid or duplicate DZA region: {value!r}")
        result.add(value)
    if not result:
        raise ValueError("Empty DZA region list")
    return result


@dataclass(frozen=True)
class Tile:
    product: str
    region: str

    @property
    def stem(self):
        return f"{TABLES[self.product]}-{self.region}"

    @property
    def url(self):
        return f"{TILES}/{TABLES[self.product]}/{self.stem}.tar"


@dataclass(frozen=True)
class Member:
    name: str
    offset: int
    size: int


def pax_fields(raw):
    fields = {}
    offset = 0
    while offset < len(raw):
        space = raw.find(b" ", offset)
        if space < 0 or not raw[offset:space].isdigit() or space - offset > 9:
            raise ValueError("Invalid DZA pax record length")
        end = offset + int(raw[offset:space])
        if not space + 2 < end <= len(raw) or raw[end - 1:end] != b"\n":
            raise ValueError("Truncated DZA pax record")
        key, sep, value = raw[space + 1:end - 1].partition(b"=")
        if not key or not sep:
            raise ValueError("Invalid DZA pax record")
        fields[key.decode("utf-8")] = value.decode("utf-8")
        offset = end
    return fields


def align(size):
    return (size + 511) // 512 * 512


def tar_index(ranges, tile):
    raw, total = ranges.request(tile.url, 0, 511)
    offset, members = 0, []
    global_pax, local_pax = {}, {}
    long_name = None
    while raw != bytes(512):
        try:
            header = tarfile.TarInfo.frombuf(raw, "utf-8", "surrogateescape")
        except tarfile.HeaderError as exc:
            raise ValueError(f"Bad DZA tar header at byte {offset} in {tile.url}") from exc
        data = offset + 512
        kind = header.type
        extension = kind in (tarfile.GNUTYPE_LONGNAME, tarfile.GNUTYPE_LONGLINK,
                             tarfile.XHDTYPE, tarfile.XGLTYPE)
        # A local empty value cancels the global override for this member only.
        attrs = {key: value for key, value in {**global_pax, **local_pax}.items() if value}
        size = header.size if extension else int(attrs.get("size", header.size))
        following = data + align(size)
        if size < 0 or following + 512 > total:
            raise ValueError(f"DZA tar member outside tile at byte {offset} in {tile.url}")
        if extension:
            if not 0 < size <= MAX_EXTENSION:
                raise ValueError("Invalid DZA tar extension size")
            payload = ranges.read(tile.url, data, size, total)
            if kind == tarfile.GNUTYPE_LONGNAME:
                long_name = payload.rstrip(b"\0").decode("utf-8")
            elif kind in (tarfile.XHDTYPE, tarfile.XGLTYPE):
                fields = pax_fields(payload)
                if kind == tarfile.XGLTYPE:
                    for key, value in fields.items():
                        if value:
                            global_pax[key] = value
                        else:
                            global_pax.pop(key, None)
                else:
                    local_pax.update(fields)
        else:
            if kind == tarfile.GNUTYPE_SPARSE or any(key.startswith("GNU.sparse.") for key in attrs):
                raise ValueError("Sparse DZA tar members are not supported")
            name = attrs.get("path", long_name or header.name)
            if kind in (tarfile.REGTYPE, tarfile.AREGTYPE) and name.endswith(".parquet"):
                members.append(Member(name, data, size))
            long_name, local_pax = None, {}
        offset = following
        raw = ranges.read(tile.url, offset, 512, total)
    if long_name is not None or local_pax or ranges.read(tile.url, offset + 512, 512, total) != bytes(512):
        raise ValueError(f"Invalid DZA tar terminator in {tile.url}")
    return dict(version=1, url=tile.url, size=total, members=[asdict(member) for member in members])


def validate_index(index, tile):
    total = index["size"]
    if index["version"] != 1 or index["url"] != tile.url or type(total) is not int or total < 1024:
        raise ValueError(f"Invalid DZA index for {tile.url}")
    members, names, previous = [], set(), 0
    for entry in index["members"]:
        member = Member(**entry)
        if (not member.name.endswith(".parquet") or member.name in names
                or type(member.offset) is not int or type(member.size) is not int
                or member.offset < previous + 512 or member.offset % 512
                or member.size < 12 or member.offset + align(member.size) + 1024 > total):
            raise ValueError(f"Invalid DZA index member for {tile.url}: {member}")
        names.add(member.name)
        previous = member.offset + align(member.size)
        members.append(member)
    return total, members


def bucket_index(url):
    result = bulk.run_gcloud("cat", url)
    if result.returncode and ABSENT.search(result.stderr):
        return None
    result.check_returncode()
    return json.loads(result.stdout)


def member_index(out, prefix, ranges, tile, dry_run):
    from . import fetch_routed

    with fetch_routed.private_workspace(out, out.parent, prefix="dza-index-") as scratch:
        return _member_index(out, prefix, ranges, tile, dry_run, Path(scratch))


def _member_index(out, prefix, ranges, tile, dry_run, scratch):
    if isinstance(ranges.session, egress.Session):
        # A local or private-bucket index is not evidence for a new outbound range.
        return validate_index(tar_index(ranges, tile), tile)
    path = out / "dza_index" / (tile.stem + ".json")
    if path.is_file():
        return validate_index(json.loads(path.read_text(encoding="utf-8")), tile)
    url = f"{prefix}/esa/dza_index/{path.name}"
    index = bucket_index(url)
    if index is None:
        index = tar_index(ranges, tile)
        validate_index(index, tile)
        if not dry_run:
            temporary = scratch / path.name
            temporary.write_text(esa.json_text(index) + "\n", encoding="utf-8")
            result = bulk.run_gcloud("cp", str(temporary), url, CREATE_ONLY)
            if result.returncode and (not re.search(r"\b412\b", result.stderr) or bucket_index(url) != index):
                result.check_returncode()
    validated = validate_index(index, tile)
    if not dry_run:
        path.parent.mkdir(parents=True, exist_ok=True)
        # atomic-publication: path
        with TemporaryDirectory(dir=path.parent) as scratch:
            temporary = Path(scratch) / path.name
            temporary.write_text(esa.json_text(index) + "\n", encoding="utf-8")
            try:
                os.link(temporary, path)
            except FileExistsError:
                if json.loads(path.read_text(encoding="utf-8")) != index:
                    raise ValueError(f"DZA local index disagrees with {tile.url}")
    return validated


def footer(ranges, tile, total, member):
    end = member.offset + member.size
    trailer = ranges.read(tile.url, end - 8, 8, total)
    size = int.from_bytes(trailer[:4], "little")
    if trailer[4:] != b"PAR1" or not 0 < size <= min(MAX_FOOTER, member.size - 12):
        raise ValueError(f"Invalid DZA Parquet footer in {member.name}")
    raw = ranges.read(tile.url, end - 8 - size, size, total)
    return pq.read_metadata(pa.BufferReader(b"PAR1" + raw + trailer)), member.size - 8 - size


@dataclass
class MemberPlan:
    member: Member
    metadata: pq.FileMetaData
    data_end: int
    groups: dict
    schema_error: str | None
    source_id_valid: bool
    used: int


def member_plan(ranges, tile, total, member, ids):
    ids = sorted(ids)
    before = ranges.used
    metadata, end = footer(ranges, tile, total, member)
    schema = metadata.schema.to_arrow_schema()
    required = esa.SCHEMAS[tile.product].names
    missing = sorted(set(required) - set(esa.EPOCH_OPTIONAL.get(tile.product, ())) - set(schema.names))
    invalid = [field.name for field in schema
               if field.name in required and esa.is_id(field.name) and field.type != esa.I]
    errors = ([f"missing required columns {missing}"] if missing else []) + [
        f"{name} must be int64" for name in invalid]
    source_columns = [i for i in range(metadata.num_columns) if metadata.schema.column(i).path == "source_id"]
    source_id_valid = schema.get_field_index("source_id") >= 0 and "source_id" not in invalid
    if "source_id" not in missing and (len(source_columns) != 1 or schema.get_field_index("source_id") < 0):
        errors.append("source_id must be a unique top-level Parquet column")
        source_id_valid = False
    error = "; ".join(errors) or None
    groups = {}
    if not source_id_valid:
        return MemberPlan(member, metadata, end, groups, error, False, ranges.used - before)
    source_column, = source_columns
    for i in range(metadata.num_row_groups):
        group = metadata.row_group(i)
        if not group.num_rows:
            continue
        stat = group.column(source_column).statistics
        probe = stat is None or not stat.has_min_max or stat.min > stat.max
        if probe:
            possible = ids
        else:
            left = bisect_left(ids, esa.check_id(stat.min, "source_id"))
            right = bisect_right(ids, esa.check_id(stat.max, "source_id"))
            possible = ids[left:right]
        if possible:
            groups[i] = possible, probe or bool(error)
    return MemberPlan(member, metadata, end, groups, error, True, ranges.used - before)


def projected_bytes(plan, product):
    columns = {"source_id"} if plan.schema_error else set(esa.SCHEMAS[product].names)
    return sum(chunk.total_compressed_size for number in plan.groups
               for group in [plan.metadata.row_group(number)]
               for i in range(group.num_columns) if (chunk := group.column(i)).path_in_schema.split(".")[0] in columns)


class ParquetRanges(io.RawIOBase):
    """Expose just one member to Arrow. The supplied footer prevents speculative tail reads."""

    def __init__(self, ranges, tile, total, plan):
        self.ranges, self.tile, self.total, self.plan = ranges, tile, total, plan
        self.position = 0
        self.cache = {}
        self.remember = False

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=io.SEEK_SET):
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self.position, io.SEEK_END: self.plan.member.size}[whence]
        target = base + offset
        if not 0 <= target <= self.plan.member.size:
            raise ValueError(f"DZA Parquet seek outside {self.plan.member.name}")
        self.position = target
        return target

    def read(self, size=-1):
        start = self.position
        if not size:
            return b""
        if size < 0 or start < 4 or start + size > self.plan.data_end:
            raise ValueError(f"DZA Parquet read outside column data in {self.plan.member.name}")
        self.position += size
        key = start, size
        if key in self.cache:
            return self.cache[key]
        body = self.ranges.read(self.tile.url, self.plan.member.offset + start, size, self.total)
        if self.remember:
            self.cache[key] = body
        return body


def project(product, sid, rows, fields):
    metadata = dict.fromkeys(fields, {})
    cleaned = [{name: esa.finite_or_null(value) for name, value in row.items()} for row in rows]
    projected = esa.project(esa.Job(product, (sid,)), metadata, cleaned)[1]
    # Keep absent columns distinct from present nulls for the cross-check.
    for name in set(esa.EPOCH_OPTIONAL.get(product, ())) - metadata.keys():
        for row in projected:
            del row[name]
    return projected


def scan_member(ranges, tile, total, plan, ids, rows, errors, traces):
    member = plan.member
    trace = dict(name=member.name, offset=member.offset, size=member.size, row_groups=[],
                 source_id_only_groups=[], bytes=plan.used)
    if not plan.groups:
        if not plan.source_id_valid:
            for sid in ids:
                errors.setdefault(sid, f"{member.name}: {plan.schema_error}")
                traces[sid].append(trace)
        return
    raw = ParquetRanges(ranges, tile, total, plan)
    before = ranges.used
    with pq.ParquetFile(pa.PythonFile(raw), metadata=plan.metadata, pre_buffer=False, buffer_size=0) as parquet:
        present = set(parquet.schema_arrow.names)
        fields = [name for name in esa.SCHEMAS[tile.product].names if name in present]
        touched = set()
        for number, (possible, probe) in plan.groups.items():
            raw.cache.clear()
            possible = sorted(set(possible) - errors.keys())
            if not possible:
                continue
            touched.update(possible)
            if probe:
                trace["source_id_only_groups"].append(number)
                raw.remember = True
                identity = parquet.read_row_group(number, columns=["source_id"], use_threads=False)
                raw.remember = False
                possible = sorted(set(possible).intersection(identity.column("source_id").unique().to_pylist()))
            if not possible:
                continue
            if plan.schema_error:
                for sid in possible:
                    errors.setdefault(sid, f"{member.name}: {plan.schema_error}")
                continue
            trace["row_groups"].append(number)
            table = parquet.read_row_group(number, columns=fields, use_threads=False)
            selected = table.filter(pc.is_in(table["source_id"], value_set=pa.array(possible, type=esa.I)))
            by_source = defaultdict(list)
            for row in selected.to_pylist():
                by_source[row["source_id"]].append(row)
            for sid, source in by_source.items():
                try:
                    rows[sid].extend(project(tile.product, sid, source, fields))
                except ValueError as exc:
                    errors.setdefault(sid, f"{member.name} row group {number}: {exc}")
        trace["bytes"] += ranges.used - before
        for sid in sorted(touched):
            traces[sid].append(trace)


def read_log(out):
    path = out / "log.parquet"
    if not path.is_file():
        return []
    stored = pq.read_schema(path).names
    # Older logs predate mirror routing. Core fields, including int64 IDs, are still required.
    fields = [(f.name, f.type) for f in esa.LOG_SCHEMA if f.name in stored or f.name not in esa.ROUTING_FIELDS]
    return [{**dict.fromkeys(esa.ROUTING_FIELDS), **row} for row in esa.read_input(path, fields)]


def latest_receipts(logs):
    latest = {}
    for row in logs:
        product, sid = row["product"], row["source_id"]
        if product not in TABLES or sid is None:
            continue
        key = product, sid
        if key not in latest or (row["utc"] or "") >= (latest[key]["utc"] or ""):
            latest[key] = row
    return latest


def is_dza(log):
    url = log["url"] or ""
    return (url == REGIONS or url.startswith(TILES + "/")) and (
        log.get("endpoint") == "dza" or json.loads(log["query"] or "{}").get("endpoint") == "dza")


def wanted_sources(out, logs, *, retry_failed=False):
    latest = latest_receipts(logs)
    wanted = {product: sorted(sid for (name, sid), row in latest.items()
                              if name == product and str(row["status"]).casefold() == esa.FAILED.casefold())
              for product in sorted(egress.DZA_PRODUCTS)}
    attempted = latest_receipts(row for row in logs if row["product"] in TABLES and is_dza(row))
    skipped_failures = 0
    for product, ids in wanted.items():
        pending = []
        for sid in ids:
            prior = attempted.get((product, sid))
            if prior and prior["status"] == "EMPTY":
                continue
            if prior and prior["status"] == esa.FAILED and not retry_failed:
                skipped_failures += 1
                continue
            pending.append(sid)
        wanted[product] = pending
    return wanted, skipped_failures


def receipt(product, sid, url, region, rows, error, traces, used):
    # Describe and hash the canonical rows stored in the shard.
    if optional := esa.EPOCH_OPTIONAL.get(product):
        rows = [dict.fromkeys(optional) | row for row in rows]
    status = esa.FAILED if error else "RETURNED" if rows else "EMPTY"
    if status == "EMPTY":
        error = "no matching epoch rows in tile"
    elif status == "RETURNED":
        nulls = sorted({name for row in rows for name, value in row.items() if esa.has_null(value)})
        if nulls:
            error = "source values stored as null in " + ", ".join(nulls)
    return dict(product=product, source_id=sid, status=status, rows=len(rows), url=url,
                endpoint="dza", host=urlsplit(url).hostname, endpoint_query=None, endpoint_attempts=None,
                reason="DZA: " + error if error else None, utc=datetime.now(timezone.utc).isoformat(),
                query=esa.json_text(dict(endpoint="dza", region=region, members=traces, bytes_scope="tile")),
                bytes=used, sha256=hashlib.sha256(esa.json_text(rows).encode()).hexdigest() if rows else None)


def save_part(out, log, rows):
    product, sid = log["product"], log["source_id"]
    encoded = esa.json_text(log).encode()
    # Identical rows can be recovered again after a newer upstream failure.
    # Keep both immutable receipts so reconciliation can publish the current attempt.
    stem = f"dza-{product}-{sid}-{hashlib.sha256(encoded).hexdigest()}"
    journal = out / "dza_parts"
    journal.mkdir(parents=True, exist_ok=True)
    path = journal / (stem + ".parquet")
    schema = esa.SCHEMAS[product]
    metadata = {**(schema.metadata or {}), b"esa_receipt": encoded}
    table = pa.Table.from_pylist(rows, schema=schema.with_metadata(metadata))
    # atomic-publication: path
    with TemporaryDirectory(dir=path.parent) as scratch:
        temporary = Path(scratch) / path.name
        pq.write_table(table, temporary, compression="zstd")
        try:
            os.link(temporary, path)
        except FileExistsError:
            if not pq.read_table(path).equals(table, check_metadata=False):
                raise ValueError(f"Different DZA rows already saved in {path}")


def bind_request(out, path, log, *, rows_present, current_utc):
    """Expose the immutable DZA result in ESA's mutable per-job retry slot."""
    job = esa.Job(log["product"], (log["source_id"],))
    requests = out / "requests"
    mirror = requests / esa.request_shard_name(job, "aip")
    mirror_log = esa.Shards.receipt(mirror) if mirror.is_file() else None
    mirror_status = (mirror_log["status"] if mirror_log and (mirror_log.get("utc") or "") >= current_utc else None)
    if mirror_status == "RETURNED":
        return False
    canonical = requests / esa.request_shard_name(job, "esa")
    existing = esa.Shards.receipt(canonical) if canonical.is_file() else None
    if existing == log:
        return True
    if rows_present or (existing and existing["status"] not in (esa.FAILED, "EMPTY")):
        return False
    if log["status"] == esa.FAILED or (log["status"] == "EMPTY"
                                      and (mirror_status == "EMPTY" or (existing and existing["status"] == "EMPTY"))):
        return True
    canonical.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: canonical
    with TemporaryDirectory(dir=canonical.parent) as scratch:
        temporary = Path(scratch) / canonical.name
        shutil.copyfile(path, temporary)
        temporary.replace(canonical)
    return True


def reconcile(out, logs):
    """Resume after interruption between the immutable shard and its derived views."""
    latest = latest_receipts(logs)
    known = {(row["product"], row["source_id"], row["utc"], row["url"]) for row in logs}
    pending = defaultdict(dict)
    for path in sorted((out / "dza_parts").glob("dza-*.parquet")):
        match = PART_NAME.fullmatch(path.name)
        if not match:
            continue
        product, sid = match[1], int(match[2])
        current = latest.get((product, sid))
        if current is None or current["status"].casefold() in ("ok", "returned"):
            continue
        log = esa.Shards.receipt(path)
        if (log["product"], log["source_id"]) != (product, sid) or not is_dza(log):
            raise ValueError(f"Unexpected DZA receipt in {path}")
        key = product, sid, log["utc"], log["url"]
        if key in known or log["utc"] < (current["utc"] or ""):
            continue
        previous = pending[product].get(sid)
        if previous is None or log["utc"] >= previous[1]["utc"]:
            pending[product][sid] = path, log
    added = []
    for product, parts in pending.items():
        merged = out / (product + ".parquet")
        present = {row["source_id"] for row in esa.read_input(
            merged, [("source_id", esa.I)], filters=[("source_id", "in", list(parts))])} if merged.is_file() else set()
        rows = []
        for sid, (path, log) in parts.items():
            if not bind_request(out, path, log, rows_present=sid in present,
                                current_utc=latest[product, sid]["utc"] or ""):
                continue
            if log["status"] == "RETURNED" and sid not in present:
                rows.extend(pq.read_table(path).to_pylist())
            added.append(log)
        bulk.append_table(merged, esa.SCHEMAS[product], rows, optional=esa.legacy_optional(product))
    if added:
        # Existing receipts remain as history. Add new receipts in UTC order.
        logs = logs + sorted(added, key=lambda row: (row["utc"], row["product"], row["source_id"]))
        esa.write_table(out / "log.parquet", pa.Table.from_pylist(logs, schema=esa.LOG_SCHEMA))
    return logs


def packet_references(data, product):
    folder = data / "packets"
    metadata, rows = folder / "packets.parquet", folder / (product + ".parquet")
    if not metadata.is_file() or not rows.is_file():
        return {}
    fields = [("source_id", esa.I), ("run", esa.S), ("directory", esa.S)]
    status = f"{product}_status"
    complete = {(r["source_id"], r["run"], r["directory"]) for r in esa.read_input(
        metadata, fields + [(status, esa.S)], filters=[(status, "=", "RETURNED")])}
    available = {(r["source_id"], r["run"], r["directory"]) for r in esa.read_input(rows, fields)}
    links = sorted(complete & available)
    preferred = {}
    candidates = data / "candidates" / "candidates.parquet"
    if links and candidates.is_file():
        preferred = {r["source_id"]: (r["packet_run"], r["packet_directory"]) for r in esa.read_input(
            candidates, [("source_id", esa.I), ("packet_run", esa.S), ("packet_directory", esa.S)])}
    selected = {}
    for sid, run, directory in links:
        key = run, directory
        if sid not in selected or preferred.get(sid) == key:
            selected[sid] = key
    return selected


def check_candidates(data, product, logs, needed, region_list, already):
    """Use complete packet answers first, then successful ESA DataLink parts, only in needed tiles."""
    left = max(0, CHECK_LIMIT - len(already))
    if not left:
        return {}
    packets = packet_references(data, product)
    esa_ids = {row["source_id"] for row in logs if row["product"] == product
               and row["status"] == "RETURNED" and row["url"] == esa.DATALINK}
    selection = defaultdict(dict)
    for origin, ids in (("packets", packets.keys()), ("esa", esa_ids)):
        for sid in sorted(ids - already - {None}):
            if not left:
                break
            region = bulk.longest_region(sid, region_list)
            if region in needed and sid not in selection[region]:
                selection[region][sid] = origin, packets.get(sid) if origin == "packets" else None
                left -= 1
    return selection


def reference(data, product, sid, origin, packet):
    fields = [(f.name, f.type) for f in esa.SCHEMAS[product]]
    filters = [("source_id", "=", sid)]
    if origin == "esa":
        canonical = data / "esa" / "requests" / esa.request_shard_name(esa.Job(product, (sid,)), "esa")
        if canonical.is_file() and esa.Shards.receipt(canonical)["url"] == esa.DATALINK:
            path, filters = canonical, None
        else:
            path = data / "esa" / (product + ".parquet")
    else:
        path = data / "packets" / (product + ".parquet")
        run, directory = packet
        filters += [("run", "=", run), ("directory", "=", directory)]
    if optional := esa.legacy_optional(product):
        names = pq.read_schema(path).names
        fields = [(name, dtype) for name, dtype in fields if name not in optional or name in names]
    return esa.read_input(path, fields, filters=filters)


def compare(product, sid, origin, expected, actual, error):
    duplicate_reference = len({row["transit_id"] for row in expected}) != len(expected)
    expected = {row["transit_id"]: row for row in expected}
    actual = {row["transit_id"]: row for row in actual}
    columns = esa.SCHEMAS[product].names
    optional = esa.EPOCH_OPTIONAL.get(product, ())
    legacy_opt = set(esa.legacy_optional(product))
    compared = set()
    shared = expected.keys() & actual.keys()
    matches = mismatches = 0
    examples = []

    def example(**detail):
        if len(examples) < CHECK_LIMIT:
            examples.append(dict(source_id=sid, **detail))

    for tid in sorted(expected.keys() ^ actual.keys()):
        example(transit_id=tid, reason="transit missing from DZA" if tid in expected else "transit missing from ESA")
    for tid in sorted(shared):
        for name in columns:
            if name in optional and (name not in expected[tid] or name not in actual[tid]):
                continue
            if name in legacy_opt and name not in expected[tid]:
                continue
            compared.add(name)
            e, a = map(esa.finite_or_null, (expected[tid][name], actual[tid][name]))
            if e == a:
                matches += 1
            else:
                mismatches += 1
                example(transit_id=tid, column=name, esa=e, dza=a)
    reason = error or ("duplicate transit_id in ESA reference" if duplicate_reference else
                       "ESA reference rows not found" if not expected else None)
    return dict(source_id=sid, reference=origin, rows_compared=len(shared), exact_matches=matches,
                mismatches=mismatches, unmatched_rows=len(expected.keys() ^ actual.keys()),
                columns_compared=[name for name in columns if name in compared], reason=reason, examples=examples)


def cross_check(data, product, sid, source, rows, error):
    origin, packet = source
    try:
        expected = reference(data, product, sid, origin, packet)
        return compare(product, sid, origin, expected, rows, error)
    except (ValueError, OSError, KeyError, TypeError) as exc:
        return compare(product, sid, origin, [], [], f"could not compare ESA answer: {exc}")


def write_checks(out, checks):
    products = {}
    for product, sources in checks.items():
        totals = {key: sum(item[key] for item in sources)
                  for key in ("rows_compared", "exact_matches", "mismatches", "unmatched_rows")}
        examples = [example for item in sources for example in item["examples"]][:CHECK_LIMIT]
        compared = {name for item in sources for name in item["columns_compared"]}
        columns = [name for name in esa.SCHEMAS[product].names if name in compared]
        products[product] = dict(totals, columns_compared=columns,
                                 sources=[{k: v for k, v in item.items() if k != "examples"} for item in sources],
                                 examples=examples)
    path = out / "dza_check.json"
    temporary = path.with_suffix(".tmp")
    temporary.write_text(esa.json_text(dict(endpoint="dza", products=products)) + "\n", encoding="utf-8")
    temporary.replace(path)


def read_checks(out):
    path = out / "dza_check.json"
    if not path.is_file():
        return {product: [] for product in TABLES}
    old = json.loads(path.read_text(encoding="utf-8"))["products"]
    return {product: [dict(item, columns_compared=item.get(
                          "columns_compared", old[product]["columns_compared"] if item["rows_compared"] else []),
                          examples=[ex for ex in old[product]["examples"] if ex["source_id"] == item["source_id"]])
                      for item in old[product]["sources"]] for product in TABLES}


def scan_tile(ranges, tile, total, plans, wanted, sample):
    ids = sorted(set(wanted) | sample.keys())
    rows, errors, traces = defaultdict(list), {}, defaultdict(list)
    for plan in plans:
        scan_member(ranges, tile, total, plan, ids, rows, errors, traces)
    for sid, result in rows.items():
        transits = [row["transit_id"] for row in result]
        if len(set(transits)) != len(transits):
            errors.setdefault(sid, "duplicate transit_id in DZA tile")
        if sid in errors:
            result.clear()
        else:
            result.sort(key=lambda row: row["transit_id"])
    return rows, errors, traces


class Lookup:
    """Direct pre-ESA recovery for an explicit list of epoch egress."""

    def __init__(self, prefix, maximum, *, bucket_only=True, request_log=None):
        self.prefix = prefix
        self.bucket_only = bucket_only
        self.session = egress.Session("dza_range", request_log=request_log)
        self.ranges = Ranges(self.session, maximum)
        self.region_list = None
        self.indexes = {}

    def __call__(self, out, product, ids):
        if not ids:
            return {}
        output, by_region = {}, defaultdict(list)

        def result(sid, url, region, rows, error, traces, used):
            log = receipt(product, sid, url, region, rows, error, traces, used)
            if optional := esa.EPOCH_OPTIONAL.get(product):
                rows = [dict.fromkeys(optional) | row for row in rows]
            output[sid] = rows, dict(log, endpoint="dza", endpoint_query=log["query"])

        if self.bucket_only or egress.DZA_APPROVAL is None:
            for sid in ids:
                result(sid, None, None, [], "DZA range recovery disabled. Use verified bucket inputs.", [], 0)
            return output
        from . import fetch_routed

        # A roster read and the region inventory can precede the first tile index.
        with fetch_routed.private_workspace(out, out.parent, prefix="dza-lookup-"):
            return self.lookup(out, product, ids, output, by_region, result)

    def lookup(self, out, product, ids, output, by_region, result):
        errors = (OSError, ValueError, TypeError, KeyError, tarfile.TarError, bulk.StreamError,
                  pa.ArrowException, subprocess.SubprocessError)
        try:
            self.ranges.select(product, ids)
        except egress.Denied as exc:
            for sid in ids:
                result(sid, None, None, [], str(exc), [], 0)
            return output
        try:
            if self.region_list is None:
                self.region_list = regions(self.ranges)
        except errors as exc:
            # Do not repeat an unavailable region-list lookup for every product or shard item.
            self.region_list = str(exc)
        if isinstance(self.region_list, str):
            for sid in ids:
                result(sid, REGIONS, None, [], self.region_list, [], 0)
            return output
        for sid in ids:
            region = bulk.longest_region(sid, self.region_list)
            if region is None:
                result(sid, REGIONS, None, [], "no region matches source_id", [], 0)
            else:
                by_region[region].append(sid)
        for region, selected in sorted(by_region.items()):
            selected = sorted(set(selected))
            tile = Tile(product, region)
            before = self.ranges.used
            try:
                self.ranges.select(product, selected)
                # Shard workers use a separate output directory for each source.
                # Keep only successfully validated indexes across those directories.
                if tile not in self.indexes:
                    self.indexes[tile] = member_index(out, self.prefix, self.ranges, tile, False)
                total, members = self.indexes[tile]
                plans = [member_plan(self.ranges, tile, total, member, selected) for member in members]
                rows, rejected, traces = scan_tile(self.ranges, tile, total, plans, selected, {})
                for sid in selected:
                    error = rejected.get(sid)
                    result(sid, tile.url, region, [] if error else rows[sid], error, traces[sid],
                           self.ranges.used - before)
            except errors as exc:
                for sid in selected:
                    result(sid, tile.url, region, [], str(exc), [], self.ranges.used - before)
        return output


def recover(data, prefix, maximum, *, dry_run=False, retry_failed=False, bucket_only=True,
            request_log=None):
    if bucket_only or egress.DZA_APPROVAL is None:
        print("DZA range recovery disabled. Use verified bucket inputs.", file=sys.stderr)
        return 2
    from . import fetch_routed

    with fetch_routed.private_workspace(data, request_log, prefix="dza-recover-"):
        return _recover(data, prefix, maximum, dry_run, retry_failed, request_log)


def _recover(data, prefix, maximum, dry_run, retry_failed, request_log):
    work_out = os.environ.get("WORK_OUT", "")
    request_log = request_log or (Path(work_out) / "dza_request_log" if work_out.strip() else None)
    with egress.Session("dza_range", request_log=request_log) as session:
        try:
            roster_ids = session.approved_dza_ids()
        except egress.Denied as exc:
            print(f"DZA: {exc}", file=sys.stderr)
            return 2
    out = data / "esa"
    logs = read_log(out)
    if not dry_run:
        logs = reconcile(out, logs)
    wanted, skipped_failures = wanted_sources(out, logs, retry_failed=retry_failed)
    if any(sid not in roster_ids for ids in wanted.values() for sid in ids):
        print("DZA: an unrecovered source is outside the frozen roster", file=sys.stderr)
        return 2
    count = sum(map(len, wanted.values()))
    if not count:
        print(f"DZA: 0 tiles, 0 members, estimated 0 row-group bytes; {skipped_failures} prior failures not retried")
        if not dry_run and out.is_dir() and not (out / "dza_check.json").exists():
            write_checks(out, read_checks(out))
        return int(not dry_run and skipped_failures > 0)
    checks = read_checks(out)
    ntiles = nmembers = estimate = 0
    with egress.Session("dza_range", request_log=request_log) as session:
        ranges = Ranges(session, maximum)
        try:
            initial_product = next(product for product, ids in wanted.items() if ids)
            ranges.select(initial_product, wanted[initial_product])
            region_list = regions(ranges)
            for product, ids in wanted.items():
                by_region = defaultdict(list)
                for sid in ids:
                    region = bulk.longest_region(sid, region_list)
                    if region is None:
                        if not dry_run:
                            save_part(out, receipt(product, sid, REGIONS, None, [],
                                                   "no region matches source_id", [], 0), [])
                    else:
                        by_region[region].append(sid)
                # Dry run never reads columns, including source_id-only probes.
                known = {item["source_id"] for item in checks[product]}
                samples = check_candidates(data, product, logs, by_region, region_list, known) if by_region else {}
                for region, selected in sorted(by_region.items()):
                    tile = Tile(product, region)
                    ntiles += 1
                    before = ranges.used
                    sample = {sid: origin for sid, origin in samples.get(region, {}).items() if sid in roster_ids}
                    planned_ids = sorted(set(selected) | sample.keys())
                    ranges.select(product, planned_ids)
                    try:
                        total, members = member_index(out, prefix, ranges, tile, dry_run)
                    except egress.HTTPError as exc:
                        if not bulk.not_found(exc):
                            raise
                        if not dry_run:
                            for sid in selected:
                                log = receipt(product, sid, tile.url, region, [], "tile not found", [], 0)
                                save_part(out, log, [])
                            for sid, origin in sample.items():
                                checks[product].append(cross_check(data, product, sid, origin, [], "tile not found"))
                        continue
                    plans = [member_plan(ranges, tile, total, member, planned_ids) for member in members]
                    nmembers += len(members)
                    estimate += sum(projected_bytes(plan, product) for plan in plans)
                    if dry_run:
                        continue
                    rows, errors, traces = scan_tile(ranges, tile, total, plans, selected, sample)
                    used = ranges.used - before
                    tile_found = tile_empty = 0
                    for sid in selected:
                        result = rows[sid]
                        log = receipt(product, sid, tile.url, region, result, errors.get(sid), traces[sid], used)
                        save_part(out, log, result)
                        tile_found += log["status"] == "RETURNED"
                        tile_empty += log["status"] == "EMPTY"
                    for sid, origin in sample.items():
                        checks[product].append(cross_check(data, product, sid, origin, rows[sid], errors.get(sid)))
                    print(f"DZA: {tile.stem} found {tile_found}/{len(selected)}, {tile_empty} empty,"
                          f" with {used} body bytes", flush=True)
            print(f"DZA: {ntiles} tiles, {nmembers} members, estimated {estimate} row-group bytes"
                  f" ({ranges.used} body bytes {'for planning' if dry_run else 'transferred'})")
        except esa.VolumeStop as exc:
            print(exc, file=sys.stderr)
            return 2
        finally:
            if not dry_run:
                logs = reconcile(out, logs)
                write_checks(out, checks)
    if dry_run:
        return 0
    # A tile read is not a recovery unless reconciliation published a complete receipt.
    latest = latest_receipts(logs)
    found = empty = 0
    for product, ids in wanted.items():
        for sid in ids:
            log = latest[product, sid]
            found += log["status"].casefold() in ("ok", "returned")
            empty += log["status"] == "EMPTY" and is_dza(log)
    print(f"DZA: {found} returned, {empty} empty, {count - found - empty} failed,"
          f" {skipped_failures} prior failures not retried")
    return int(found + empty != count or skipped_failures > 0)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--bucket-prefix", required=True)
    parser.add_argument("--max-gb", type=float, default=DEFAULT_GB)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--retry-failed", action="store_true", help="Retry recorded DZA failures, not verified absences.")
    parser.add_argument("--allow-selective-network", action="store_true",
                        help="Also requires a separately recorded owner go in cat1.egress.")
    args = parser.parse_args(argv)
    try:
        prefix = release_prefix(args.bucket_prefix)
    except ValueError as exc:
        parser.error(f"--bucket-prefix: {exc}")
    maximum = args.max_gb * esa.GB
    if not math.isfinite(maximum) or maximum < 0:
        parser.error("--max-gb must be finite and nonnegative")
    return recover(args.data, prefix, int(maximum), dry_run=args.dry_run, retry_failed=args.retry_failed,
                   bucket_only=not args.allow_selective_network)


def cli():
    try:
        return main()
    except Exception:
        traceback.print_exc()
        return 3
