"""Recover missing epoch photometry from the ESA DR4 bulk download server."""

if __name__ == "__main__":
    from cat1.fetch_bulk import cli

    raise SystemExit(cli())

import argparse
import base64
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import subprocess
import sys
import time
import traceback
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from cat1 import egress
from cat1.egress import StreamError

from tools.backup_upload import CREATE_ONLY, gcloud, release_prefix, storage_command, storage_upload_env
from . import calibration_receipt, fetch_esa as esa


ROOT = "https://cdn.gea.esac.esa.int/Gaia/"
EPOCH = "gdr4/Photometry/EpochPhotometry/"
BASE = ROOT + EPOCH
FILE_PATH = re.compile(r"data/region=([0-9A-F][0-3]{0,12})/sector_[0-9]{3}/[\w.=-]+\.parquet", re.ASCII)
PHOT = esa.SCHEMAS["phot"]
CHUNK = 1024**2
TIMEOUT = (15, 60)
TRIES = 4


def region_code(source_id):
    hp12 = esa.check_id(source_id, "source_id") >> 35
    if hp12 < 0:
        raise ValueError(f"Negative Gaia source_id: {source_id}")
    return f"{hp12 >> 24:X}" + "".join(str((hp12 >> shift) & 3) for shift in range(22, -1, -2))


def longest_region(source_id, regions):
    code = region_code(source_id)
    return next((code[:i] for i in range(len(code), 0, -1) if code[:i] in regions), None)


def wanted_sources(out):
    path = out / "log.parquet"
    if not path.is_file():
        return []
    latest = {}
    fields = [(name, esa.LOG_SCHEMA.field(name).type) for name in ("source_id", "status", "utc")]
    for row in esa.read_input(path, fields, filters=[("product", "=", "phot")]):
        sid, utc = row["source_id"], row["utc"] or ""
        if sid is not None and (sid not in latest or utc >= latest[sid][0]):
            latest[sid] = utc, row["status"]
    wanted = {sid for sid, (_, status) in latest.items() if status.casefold() not in ("ok", "returned")}
    phot = out / "phot.parquet"
    if wanted and phot.is_file():
        rows = esa.read_input(phot, [("source_id", esa.I)], filters=[("source_id", "in", sorted(wanted))])
        wanted.difference_update(row["source_id"] for row in rows)
    return sorted(wanted)


@dataclass(frozen=True)
class BulkFile:
    path: str
    size: int
    md5: str

    @property
    def url(self):
        return BASE + self.path

    @property
    def content_md5(self):
        return base64.b64encode(bytes.fromhex(self.md5)).decode("ascii")

    def object_url(self, prefix):
        return prefix + "/" + EPOCH + self.path


class IncompleteTransfer(ValueError):
    pass


def get(session, url, receive, **kwargs):
    # Retry the whole request, including reads from the response stream.
    for attempt in range(TRIES):
        try:
            with session.get(url, stream=True, timeout=TIMEOUT, **kwargs) as response:
                response.raise_for_status()
                return receive(response)
        except (egress.ConnectionError, egress.Timeout, egress.HTTPError,
                egress.ChunkedEncodingError, StreamError, IncompleteTransfer) as exc:
            if attempt + 1 == TRIES:
                raise
            delay = 0
            if isinstance(exc, egress.HTTPError):
                reply = exc.response
                if reply is None or (reply.status_code != 429 and not 500 <= reply.status_code < 600):
                    raise
                delay = esa.retry_after(reply.headers.get("Retry-After"))
            time.sleep(max(2**attempt, delay))


def index_lines(session, filename, *, base=None):
    def receive(response):
        return [line for line in response.text.splitlines() if line.strip()]

    return get(session, (base or BASE) + filename, receive)


def indexed_files(session, file_path, file_type, *, base=None):
    checksums = {}
    for line in index_lines(session, "_MD5SUM.txt", base=base):
        md5, path = line.split(maxsplit=1)
        path = path.strip().removeprefix("*").removeprefix("./")
        if not re.fullmatch(r"[a-fA-F0-9]{32}", md5) or path in checksums:
            raise ValueError(f"Invalid or duplicate ESA checksum entry: {line!r}")
        checksums[path] = md5.lower()
    seen = set()
    for line in index_lines(session, "_data_file_sizes.txt", base=base):
        path, size = line.split("\t")
        path = path.removeprefix("./")
        match = file_path.fullmatch(path)
        if not match or path in seen or int(size) < 12 or path not in checksums:
            raise ValueError(f"Invalid, duplicate or unchecksummed ESA file entry: {line!r}")
        seen.add(path)
        yield match[1], file_type(path, int(size), checksums[path])


def read_index(session):
    regions = defaultdict(list)
    for region, file in indexed_files(session, FILE_PATH, BulkFile):
        regions[region].append(file)
    return regions


def read_range(session, file, start, end):
    headers = {"Range": f"bytes={start}-{end}", "Accept-Encoding": "identity"}
    expected = end - start + 1

    def receive(response):
        if (response.status_code != 206
                or response.headers.get("Content-Range") != f"bytes {start}-{end}/{file.size}"):
            raise ValueError(f"Unexpected HTTP range response for {file.url}")
        body = response.raw.read(expected + 1)
        if len(body) < expected:
            raise IncompleteTransfer(f"Incorrect HTTP range length for {file.url}")
        if len(body) > expected:
            raise ValueError(f"Incorrect HTTP range length for {file.url}")
        return body

    return get(session, file.url, receive, headers=headers)


def footer(session, file):
    trailer = read_range(session, file, file.size - 8, file.size - 1)
    size = int.from_bytes(trailer[:4], "little")
    if trailer[4:] != b"PAR1" or not 0 < size <= file.size - 12:
        raise ValueError(f"Invalid Parquet footer for {file.url}")
    raw = read_range(session, file, file.size - 8 - size, file.size - 9)
    return pq.read_metadata(pa.BufferReader(b"PAR1" + raw + trailer))


def matching_groups(metadata, ids):
    ids = sorted(ids)
    groups = {}
    column = metadata.schema.names.index("source_id")
    if metadata.schema.to_arrow_schema().field("source_id").type != esa.I:
        raise ValueError("Bulk Parquet source_id must be int64")
    for number in range(metadata.num_row_groups):
        group = metadata.row_group(number)
        if not group.num_rows:
            continue
        stats = group.column(column).statistics
        if stats is None or not stats.has_min_max:
            raise ValueError("Bulk Parquet row group has no source_id bounds")
        lo = bisect_left(ids, esa.check_id(stats.min, "source_id"))
        hi = bisect_right(ids, esa.check_id(stats.max, "source_id"))
        if lo < hi:
            groups[number] = ids[lo:hi]
    return groups


def not_found(exc):
    return exc.response is not None and exc.response.status_code in (404, 410)


def plan_files(session, regions, wanted):
    by_region, plan, misses, looked = defaultdict(list), {}, {}, {}
    for sid in wanted:
        region = longest_region(sid, regions)
        if region is None:
            misses[sid] = "no region matches the source", BASE
        else:
            by_region[region].append(sid)
            looked[sid] = "no file has a row group covering the source", f"{BASE}data/region={region}/"
    for region, ids in sorted(by_region.items()):
        region_plan = {}
        for file in sorted(regions[region], key=lambda file: file.path):
            try:
                groups = matching_groups(footer(session, file), ids)
            except egress.HTTPError as exc:
                if not not_found(exc):
                    raise
                for sid in ids:
                    misses[sid] = "an indexed file was not found", file.url
                break
            if groups:
                region_plan[file] = groups
        else:
            plan.update(region_plan)
    return plan, misses, looked


def run_gcloud(*args, timeout=None):
    return subprocess.run(storage_command(gcloud(), *args), capture_output=True, encoding="utf-8",
                          env=storage_upload_env(), timeout=timeout)


def stored(file, url):
    result = run_gcloud("objects", "describe", url, "--format=json")
    if result.returncode and re.search(r"\bHTTP(?:Error)?\s+404\b|\b404\s*[:.]|\b404 Not Found\b"
                                       r"|\bmatched no objects\b|\bNo URLs matched\b",
                                       result.stderr, re.IGNORECASE):
        return False
    result.check_returncode()
    record = json.loads(result.stdout)
    if record.get("md5_hash", record.get("md5Hash")) not in (file.md5, file.content_md5):
        raise ValueError(f"MD5 mismatch for existing object {url}")
    return True


def download(session, file, path):
    def receive(response):
        size = 0
        try:
            with path.open("wb") as sink:
                for block in response.iter_content(CHUNK):
                    size += len(block)
                    if size > file.size:
                        raise ValueError(f"Size mismatch for {file.url}")
                    sink.write(block)
            if size < file.size:
                raise IncompleteTransfer(f"Size mismatch for {file.url}")
        except Exception:
            path.unlink(missing_ok=True)
            raise

    get(session, file.url, receive, headers={"Accept-Encoding": "identity"})


def verified_digest(file, path):
    if path.stat().st_size != file.size:
        raise ValueError(f"Size mismatch for {file.url}")
    md5, sha256 = hashlib.md5(usedforsecurity=False), hashlib.sha256()
    with path.open("rb") as source:
        while block := source.read(CHUNK):
            md5.update(block)
            sha256.update(block)
    if md5.hexdigest() != file.md5:
        raise ValueError(f"MD5 mismatch for {file.url}")
    return sha256.hexdigest()


def materialize(session, file, url, path, remaining):
    if stored(file, url):
        run_gcloud("cp", url, str(path)).check_returncode()
        return verified_digest(file, path), 0
    if file.size > remaining:
        raise esa.VolumeStop("ESA bulk server: download would exceed --max-gb")
    download(session, file, path)
    digest = verified_digest(file, path)
    result = run_gcloud("cp", str(path), url, CREATE_ONLY, f"--content-md5={file.content_md5}")
    # Another writer may have created the object after describe. Never overwrite it.
    if result.returncode and (not re.search(r"\b412\b", result.stderr) or not stored(file, url)):
        result.check_returncode()
    return digest, file.size


def phot_rows(path, groups):
    with pq.ParquetFile(path) as parquet:
        esa.columns(dict.fromkeys(parquet.schema_arrow.names), PHOT.names)
        metadata = dict.fromkeys(PHOT.names, {})
        for name in PHOT.names:
            if esa.is_id(name) and parquet.schema_arrow.field(name).type != esa.I:
                raise ValueError(f"Bulk Parquet {name} must be int64")
        for group, ids in groups.items():
            table = parquet.read_row_group(group, columns=PHOT.names)
            table = table.filter(pc.is_in(table["source_id"], value_set=pa.array(ids, type=esa.I)))
            rows = [{name: esa.finite_or_null(value) for name, value in row.items()} for row in table.to_pylist()]
            yield from esa.project(esa.Job("phot", tuple(ids)), metadata, rows)[1]


def stage_append_table(path, schema, rows, *, optional=()):
    if not rows:
        return None
    table = pa.Table.from_pylist(rows, schema=schema)
    temporary = path.with_suffix(".tmp")
    with pq.ParquetWriter(temporary, schema, compression="zstd") as writer:
        if path.is_file():
            with pq.ParquetFile(path) as parquet:
                missing_optional = [field for field in schema
                                    if field.name in optional and field.name not in parquet.schema_arrow.names]
                for batch in parquet.iter_batches():
                    if schema == esa.LOG_SCHEMA:
                        names = batch.schema.names
                        urls = batch.column("url").to_pylist()
                        arrays = [batch.column(field.name) if field.name in names else
                                  pa.array([urlsplit(url).hostname if url else None for url in urls], type=esa.S)
                                  if field.name == "host" else pa.nulls(batch.num_rows, type=field.type)
                                  for field in schema]
                        batch = pa.RecordBatch.from_arrays(arrays, schema=schema)
                    for field in missing_optional:
                        batch = batch.add_column(schema.get_field_index(field.name), field,
                                                 pa.nulls(batch.num_rows, type=field.type))
                    writer.write_batch(batch)
        writer.write_table(table)
    return temporary


def append_table(path, schema, rows, *, optional=()):
    temporary = stage_append_table(path, schema, rows, optional=optional)
    if temporary is not None:
        temporary.replace(path)


def _finish_pending_phot_rename(out):
    """Complete a pending phot.tmp -> phot.parquet rename if a prior run crashed after ledger commit."""
    phot_path = out / "phot.parquet"
    phot_tmp = phot_path.with_suffix(".tmp")
    batches_path = out / calibration_receipt.PHOT_BATCHES
    if not (phot_tmp.is_file() and batches_path.is_file()):
        return
    tip = calibration_receipt._parse_batch_records(batches_path)[-1]
    if calibration_receipt.file_sha256(phot_tmp) != tip["post_phot_parquet_sha256"]:
        return
    prev_expected = tip["prev_phot_parquet_sha256"]
    if prev_expected is None:
        if not phot_path.exists():
            phot_tmp.replace(phot_path)
    elif phot_path.is_file() and calibration_receipt.file_sha256(phot_path) == prev_expected:
        phot_tmp.replace(phot_path)


def log_row(sid, reason, url, count=0, size=0, digest=None):
    return dict(product="phot", source_id=sid, status="ok" if count else "failed", rows=count,
                reason=f"ESA bulk server: {reason}", endpoint="esa_bulk", host=urlsplit(url).hostname,
                url=url, query=None, bytes=size, sha256=digest,
                utc=datetime.now(timezone.utc).isoformat())


def save(out, wanted, results, misses, looked):
    manifest_path = out / "bulk_manifest.json"
    previous = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else []
    manifest = {entry["url"]: entry for entry in previous}
    rows, logs, found, transits = [], [], set(), set()
    by_sid_rows, by_sid_md5s, by_sid_refs = defaultdict(list), defaultdict(set), defaultdict(set)
    for entry, part in results:
        counts = Counter()
        for row in part:
            sid = row["source_id"]
            if sid in misses:
                continue
            key = sid, row["transit_id"]
            if key in transits:
                raise ValueError(f"Duplicate bulk source and transit ID: {key}")
            transits.add(key)
            rows.append(row)
            by_sid_rows[sid].append(row)
            if entry.get("md5"):
                by_sid_md5s[sid].add(entry["md5"])
            ref = entry.get("bucket_object") or entry.get("url")
            if ref:
                by_sid_refs[sid].add(ref)
            counts[sid] += 1
        found.update(counts)
        for sid, count in sorted(counts.items()):
            logs.append(log_row(sid, "recovered epoch photometry", entry["url"], count, entry["bytes"],
                                entry["sha256"]))
        prior_ids = manifest.get(entry["url"], {}).get("source_ids", [])
        manifest[entry["url"]] = dict(entry, source_ids=sorted(set(prior_ids) | counts.keys()))
    for sid in sorted(set(wanted) - found):
        reason, url = misses.get(sid, looked.get(sid))
        entry = manifest.get(url, {})
        logs.append(log_row(sid, reason, url, size=entry.get("bytes", 0), digest=entry.get("sha256")))
    # Record the origin before the recovered rows make the source ineligible for another run.
    temporary = manifest_path.with_suffix(".tmp")
    temporary.write_text(json.dumps(list(manifest.values()), indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(manifest_path)
    _finish_pending_phot_rename(out)
    phot_path = out / "phot.parquet"
    if rows:
        prev_sha = calibration_receipt.file_sha256(phot_path) if phot_path.is_file() else None
        phot_tmp = stage_append_table(phot_path, PHOT, rows)
        post_sha = calibration_receipt.file_sha256(phot_tmp)
        batch_sources = {}
        for sid, sid_rows in sorted(by_sid_rows.items()):
            norm_rows = pa.Table.from_pylist(sid_rows, schema=PHOT).to_pylist()
            md5s, refs = sorted(by_sid_md5s[sid]), sorted(by_sid_refs[sid])
            batch_sources[sid] = {
                "row_count": len(norm_rows),
                "source_phot_sha256": calibration_receipt.source_phot_sha256(sid, norm_rows),
                "origin_file_md5": md5s[0] if len(md5s) == 1 else (md5s or None),
                "origin_file_ref": refs[0] if len(refs) == 1 else (refs or None),
            }
        try:
            calibration_receipt.write_phot_batch(
                out, writer="fetch_bulk.save", origin="esa_bulk",
                prev_phot_sha256=prev_sha, post_phot_sha256=post_sha,
                sources=batch_sources, replace=False,
            )
        except Exception:
            phot_tmp.unlink(missing_ok=True)
            raise
        phot_tmp.replace(phot_path)
    append_table(out / "log.parquet", esa.LOG_SCHEMA, logs)
    print(f"ESA bulk server: recovered {len(found)} of {len(wanted)} sources")
    return int(len(found) != len(wanted))


def recover(out, prefix, maximum, *, bucket_only=True):
    wanted = wanted_sources(out)
    if not wanted:
        print("ESA bulk server: no epoch photometry sources wanted")
        return 0
    if bucket_only or egress.OWNER_GO["esa_selective_bulk"] is None:
        print("ESA selective recovery disabled. Use verified local bucket extracts.", file=sys.stderr)
        return 2
    egress.require_owner_go("esa_selective_bulk")
    from . import fetch_routed

    results, stopped = [], False
    with (fetch_routed.private_workspace(out, out.parent, prefix="epoch-recovery-") as scratch,
          egress.Session("esa_selective_bulk") as session):
        plan, misses, looked = plan_files(session, read_index(session), wanted)
        path = Path(scratch) / "epoch.parquet"
        for file, groups in plan.items():
            groups = {number: keep for number, group_ids in groups.items()
                      if (keep := [sid for sid in group_ids if sid not in misses])}
            if not groups:
                continue
            ids = {sid for group_ids in groups.values() for sid in group_ids}
            if not stopped:
                url = file.object_url(prefix)
                try:
                    digest, used = materialize(session, file, url, path, maximum)
                except esa.VolumeStop as exc:
                    print(exc, file=sys.stderr)
                    stopped = True
                except egress.HTTPError as exc:
                    if not not_found(exc):
                        raise
                    for sid in ids:
                        misses[sid] = "a matching file was not found", file.url
                    continue
                else:
                    maximum -= used
                    entry = dict(url=file.url, bucket_object=url, bytes=file.size, md5=file.md5, sha256=digest)
                    results.append((entry, list(phot_rows(path, groups))))
                    path.unlink()
                    for sid in ids:
                        looked[sid] = "no matching epoch photometry rows in the selected files", file.url
            if stopped:
                # Do not publish a partial lightcurve for a source spanning multiple bulk files.
                for sid in ids:
                    misses.setdefault(sid, ("volume stop before all matching files were checked", file.url))
    result = save(out, wanted, results, misses, looked)
    return 2 if stopped else result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--bucket-prefix", required=True)
    parser.add_argument("--max-gb", type=float, required=True)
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
    return recover(args.data / "esa", prefix, int(maximum), bucket_only=not args.allow_selective_network)


def cli():
    try:
        return main()
    except Exception:
        # Exit 1 is reserved for source-level misses, which do not halt the rebuild.
        traceback.print_exc()
        return 3
