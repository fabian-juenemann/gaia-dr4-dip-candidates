"""Create-only, MD5-verified ZTF DR24 HATS partition stager with JSONL checkpoints.

Downloads each assigned HATS primary partition over 8 parallel ETag-pinned HTTP
Range streams via cat1.egress.Session("ztf_hats_stage") into one bounded local
temporary file (via os.pwrite, avoiding a 2x concatenation copy), verifies exact
byte size and MD5 against IRSA md5sums.txt, uploads create-only to GCS with
--if-generation-match=0, skips objects already present with matching MD5 (resume),
deletes local temp files immediately after upload, and writes one new create-only
JSONL checkpoint object per partition (rule 22).
"""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from tools.ztf_stage.stager import main

    raise SystemExit(main())

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

from cat1 import egress
from tools import ztf_z3_count as ztf
from tools.backup_upload import (
    BUCKET,
    CREATE_ONLY,
    gcloud,
    storage_command,
    storage_upload_env,
    upload_stream,
)
from tools.probes.zwp.transfer_bench import split_byte_ranges
from tools.ztf_stage import (
    DEFAULT_RANGE_STREAMS,
    DEFAULT_WORK_DIR,
    DOWNLOAD_CHUNK_BYTES,
    HTTP_TIMEOUT_SECONDS,
    MAX_RANGE_RETRIES,
    RETRY_BASE_SECONDS,
    ZTF_STAGE2_CHECKPOINT_PREFIX,
    ZTF_STAGE2_MANIFEST_OBJECT,
    ZTF_STAGE_CHECKPOINT_PREFIX,
    ZTF_STAGE_GCS_PREFIX,
    ZTF_STAGE_MANIFEST_OBJECT,
    ZWP_COUNTS_GCS_URI,
    ZWP_INVENTORY_GCS_URI,
    canonical_json_bytes,
    canonical_jsonl_line,
    package_code_sha256,
    sha256_bytes,
    utc_now_iso,
)
from tools.ztf_stage.manifest import (
    _read_source_bytes,
    build_selection_manifest,
    fetch_irsa_md5sums_text,
    parse_primary_md5sums,
    parse_shard_spec,
    publish_manifest_create_only,
    select_shard,
)


class StagingError(RuntimeError):
    """Fail-closed partition staging error (never leaves a partial GCS object)."""


class _NonRetryableHttpError(StagingError):
    """4xx or ETag/Content-Range contract violation; fail fast without retries."""


def _pwrite_all(fd: int, data: bytes, offset: int) -> None:
    view = memoryview(data)
    written = 0
    total = len(view)
    while written < total:
        n = os.pwrite(fd, view[written:], offset + written)
        if n <= 0:
            raise OSError(f"os.pwrite returned {n} at offset {offset + written}")
        written += n


def _is_retryable_status(status_code: int) -> bool:
    return status_code == 429 or 500 <= status_code < 600


def _default_session_factory():
    return egress.Session("ztf_hats_stage")


def _describe_existing_gcs(uri: str) -> dict | None:
    """Return normalized size/md5/generation dict if GCS object exists, else None."""
    meta = ztf._describe_gcs_object(uri, allow_missing=True)
    if meta is None:
        return None
    size = int(meta.get("size", -1))
    md5_b64 = ztf._meta_field(meta, "md5Hash", "md5_hash")
    md5_hex = base64.b64decode(md5_b64).hex().lower() if md5_b64 is not None else None
    return {
        "uri": uri,
        "generation": str(meta.get("generation", "")),
        "bytes": size,
        "md5": md5_hex,
    }


def _upload_local_file_create_only(local_path: Path, gcs_uri: str) -> subprocess.CompletedProcess:
    cmd = storage_command(gcloud(), "cp", str(local_path), gcs_uri, CREATE_ONLY)
    return subprocess.run(
        cmd,
        env=storage_upload_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )


def _write_checkpoint_gcs(object_name: str, line_bytes: bytes) -> str:
    uri = f"{BUCKET}/{object_name}"
    upload_stream(gcloud(), uri, lambda sink: sink.write(line_bytes))
    return uri


def download_partition_parallel(
    url: str,
    dest: Path,
    *,
    expected_bytes: int,
    expected_md5: str,
    n_streams: int = DEFAULT_RANGE_STREAMS,
    timeout: int = HTTP_TIMEOUT_SECONDS,
    max_retries: int = MAX_RANGE_RETRIES,
    retry_base_seconds: float = RETRY_BASE_SECONDS,
    session_factory=_default_session_factory,
) -> dict:
    """Download one complete partition over n_streams ETag-pinned ranges and verify MD5.

    Writes directly into a single pre-sized local file via os.pwrite so disk use is
    strictly bounded to 1x expected_bytes. Unlinks dest on any failure (fail closed).
    """
    if dest.exists():
        raise FileExistsError(f"Refusing to overwrite existing temp file: {dest}")
    dest.parent.mkdir(parents=True, exist_ok=True)

    # 1. HEAD request to pin Content-Length and ETag with bounded transient retries.
    etag = ""
    head_len = -1
    last_head_err: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            with session_factory() as sess:
                with sess.request("HEAD", url, headers={"Accept-Encoding": "identity"}, timeout=timeout) as head:
                    status = int(head.status_code)
                    if status == 200:
                        head_len = int(head.headers.get("Content-Length", -1))
                        etag = head.headers.get("ETag", "")
                        last_head_err = None
                        break
                    if _is_retryable_status(status):
                        raise StagingError(f"Transient HEAD HTTP {status} on {url}")
                    raise _NonRetryableHttpError(f"HEAD HTTP {status} on {url}")
        except _NonRetryableHttpError:
            raise
        except Exception as exc:
            last_head_err = exc
            if attempt >= max_retries:
                break
            if retry_base_seconds > 0:
                time.sleep(retry_base_seconds * (2 ** attempt))
    if last_head_err is not None:
        raise StagingError(f"HEAD failed after {max_retries + 1} attempts on {url}: {last_head_err}") from last_head_err
    if head_len != expected_bytes or not etag:
        raise StagingError(f"HEAD mismatch on {url}: len={head_len}, expected={expected_bytes}, etag={etag!r}")

    ranges = split_byte_ranges(expected_bytes, n_streams)
    t_dl0 = time.monotonic()
    fd = os.open(str(dest), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.ftruncate(fd, expected_bytes)

        def _fetch_range(idx_range: tuple[int, tuple[int, int]]) -> int:
            idx, (start, end) = idx_range
            want = end - start + 1
            headers = {
                "Accept-Encoding": "identity",
                "Range": f"bytes={start}-{end}",
                "If-Match": etag,
            }
            expected_cr = f"bytes {start}-{end}/{expected_bytes}"
            last_err: Exception | None = None
            for attempt in range(max_retries + 1):
                got = 0
                try:
                    with session_factory() as range_sess:
                        with range_sess.request("GET", url, headers=headers, stream=True, timeout=timeout) as resp:
                            status = int(resp.status_code)
                            if status != 206:
                                if _is_retryable_status(status):
                                    raise StagingError(f"Transient HTTP {status} on range {idx} ({start}-{end})")
                                raise _NonRetryableHttpError(f"HTTP {status} on range {idx} ({start}-{end})")
                            if resp.headers.get("ETag") != etag:
                                raise _NonRetryableHttpError(
                                    f"ETag drifted on range {idx}: {resp.headers.get('ETag')!r} != {etag!r}"
                                )
                            if resp.headers.get("Content-Range") != expected_cr:
                                raise _NonRetryableHttpError(
                                    f"Unexpected Content-Range on range {idx}: "
                                    f"{resp.headers.get('Content-Range')!r} != {expected_cr!r}"
                                )
                            if resp.headers.get("Content-Encoding", "identity").lower() != "identity":
                                raise _NonRetryableHttpError(
                                    f"Unexpected Content-Encoding on range {idx}: {resp.headers.get('Content-Encoding')!r}"
                                )
                            for chunk in resp.iter_content(chunk_size=DOWNLOAD_CHUNK_BYTES):
                                if not chunk:
                                    continue
                                if got + len(chunk) > want:
                                    raise _NonRetryableHttpError(
                                        f"Oversized range {idx} ({start}-{end}): {got + len(chunk)} > {want}"
                                    )
                                _pwrite_all(fd, chunk, start + got)
                                got += len(chunk)
                    if got != want:
                        raise StagingError(f"Short read on range {idx} ({start}-{end}): {got} != {want}")
                    return got
                except _NonRetryableHttpError:
                    raise
                except Exception as exc:
                    last_err = exc
                    if attempt >= max_retries:
                        break
                    if retry_base_seconds > 0:
                        time.sleep(retry_base_seconds * (2 ** attempt))
            raise StagingError(
                f"Range {idx} ({start}-{end}) failed after {max_retries + 1} attempts: {last_err}"
            ) from last_err

        with ThreadPoolExecutor(max_workers=len(ranges)) as pool:
            written_counts = list(pool.map(_fetch_range, enumerate(ranges)))
        os.close(fd)
        fd = -1
        t_dl = time.monotonic() - t_dl0

        if sum(written_counts) != expected_bytes or dest.stat().st_size != expected_bytes:
            raise StagingError(
                f"Downloaded byte count mismatch for {url}: sum={sum(written_counts)}, "
                f"stat={dest.stat().st_size}, expected={expected_bytes}"
            )

        # Single sequential pass to verify MD5 against IRSA md5sums.txt and record SHA-256.
        t_ver0 = time.monotonic()
        md5_h = hashlib.md5(usedforsecurity=False)
        sha_h = hashlib.sha256()
        read_total = 0
        with dest.open("rb") as fh:
            for chunk in iter(lambda: fh.read(DOWNLOAD_CHUNK_BYTES), b""):
                md5_h.update(chunk)
                sha_h.update(chunk)
                read_total += len(chunk)
        t_ver = time.monotonic() - t_ver0

        if read_total != expected_bytes:
            raise StagingError(f"Verification read mismatch for {url}: {read_total} != {expected_bytes}")
        actual_md5 = md5_h.hexdigest().lower()
        if actual_md5 != expected_md5.lower():
            raise StagingError(f"MD5 mismatch for {url}: actual={actual_md5} != expected={expected_md5.lower()}")
        return {
            "bytes": read_total,
            "md5": actual_md5,
            "sha256": sha_h.hexdigest(),
            "etag": etag,
            "streams": len(ranges),
            "download_seconds": round(t_dl, 4),
            "verify_seconds": round(t_ver, 4),
        }
    except BaseException:
        if fd >= 0:
            os.close(fd)
        dest.unlink(missing_ok=True)
        raise


def _dir_disk_bytes(directory: Path) -> int:
    if not directory.exists():
        return 0
    return sum(p.stat().st_size for p in directory.rglob("*") if p.is_file())


def _validate_checkpoint_prefix(prefix: str) -> str:
    """Fail closed on unsafe or out-of-scope GCS checkpoint prefixes."""
    cleaned = str(prefix).strip()
    if (
        not cleaned
        or cleaned.startswith(("/", "gs://"))
        or cleaned.endswith("/")
        or ".." in cleaned.split("/")
        or not cleaned.startswith(f"{ZTF_STAGE_GCS_PREFIX}/")
    ):
        raise ValueError(
            f"Invalid checkpoint_prefix {prefix!r}; expected relative path under {ZTF_STAGE_GCS_PREFIX}/"
        )
    return cleaned


def _stage_tag_for_manifest(manifest: dict) -> str:
    if manifest.get("stage") == "ztfstage2_selection_manifest":
        return "ztfstage2"
    return "ztfstage1"


def stage_one_partition(
    entry: dict,
    *,
    shard_label: str,
    shard_index: int,
    shard_total: int,
    manifest_sha256: str,
    code_sha256: str,
    work_dir: Path,
    checkpoint_prefix: str = ZTF_STAGE_CHECKPOINT_PREFIX,
    stage_tag: str = "ztfstage1",
    n_streams: int = DEFAULT_RANGE_STREAMS,
    max_retries: int = MAX_RANGE_RETRIES,
    retry_base_seconds: float = RETRY_BASE_SECONDS,
    upload_checkpoints_gcs: bool = True,
    session_factory=_default_session_factory,
    describe_gcs_fn=_describe_existing_gcs,
    upload_file_fn=_upload_local_file_create_only,
    write_checkpoint_gcs_fn=_write_checkpoint_gcs,
) -> dict:
    """Stage one partition fail-closed with create-only upload, resume, and JSONL checkpoint."""
    t0 = time.monotonic()
    checkpoint_prefix = _validate_checkpoint_prefix(checkpoint_prefix)
    rel_key = str(entry["relative_key"])
    url = str(entry["source_url"])
    gcs_uri = str(entry["gcs_uri"])
    expected_bytes = int(entry["bytes"])
    expected_md5 = str(entry["md5"]).lower()
    order = int(entry["order"])
    pixel = int(entry["pixel"])
    manifest_index = int(entry["manifest_index"])

    temp_dir = work_dir / "active"
    temp_dir.mkdir(parents=True, exist_ok=True)
    local_tmp = temp_dir / f"part_{manifest_index:03d}_Norder={order}_Npix={pixel}_{uuid4().hex[:8]}.parquet"

    record = {
        "schema_version": 1,
        "stage": f"{stage_tag}_partition_checkpoint",
        "timestamp_utc": utc_now_iso(),
        "code_sha256": code_sha256,
        "manifest_sha256": manifest_sha256,
        "shard": shard_label,
        "manifest_index": manifest_index,
        "order": order,
        "pixel": pixel,
        "relative_key": rel_key,
        "gcs_uri": gcs_uri,
        "expected_bytes": expected_bytes,
        "expected_md5": expected_md5,
        "status": "error",
        "actual_bytes": None,
        "actual_md5": None,
        "sha256": None,
        "gcs_generation": None,
        "download_seconds": 0.0,
        "verify_seconds": 0.0,
        "upload_seconds": 0.0,
        "total_seconds": 0.0,
        "disk_peak_bytes": 0,
        "error": None,
    }

    try:
        # 1. Resume check before downloading.
        existing = describe_gcs_fn(gcs_uri)
        if existing is not None:
            if existing["bytes"] == expected_bytes and existing["md5"] == expected_md5:
                record["status"] = "skipped_existing"
                record["actual_bytes"] = existing["bytes"]
                record["actual_md5"] = existing["md5"]
                record["gcs_generation"] = existing["generation"]
            else:
                raise StagingError(
                    f"Existing GCS object mismatch at {gcs_uri}: "
                    f"size={existing['bytes']}/{expected_bytes}, md5={existing['md5']}/{expected_md5}"
                )
        else:
            # 2. Download over parallel ETag-pinned streams and verify MD5.
            dl = download_partition_parallel(
                url,
                local_tmp,
                expected_bytes=expected_bytes,
                expected_md5=expected_md5,
                n_streams=n_streams,
                max_retries=max_retries,
                retry_base_seconds=retry_base_seconds,
                session_factory=session_factory,
            )
            record["download_seconds"] = dl["download_seconds"]
            record["verify_seconds"] = dl["verify_seconds"]
            record["actual_bytes"] = dl["bytes"]
            record["actual_md5"] = dl["md5"]
            record["sha256"] = dl["sha256"]
            record["disk_peak_bytes"] = _dir_disk_bytes(temp_dir)

            # 3. Create-only upload to GCS (--if-generation-match=0).
            t_up0 = time.monotonic()
            proc = upload_file_fn(local_tmp, gcs_uri)
            record["upload_seconds"] = round(time.monotonic() - t_up0, 4)

            if proc.returncode != 0:
                # Re-describe in case a concurrent worker created the exact object first.
                race = describe_gcs_fn(gcs_uri)
                if race is not None and race["bytes"] == expected_bytes and race["md5"] == expected_md5:
                    record["status"] = "skipped_existing_race"
                    record["gcs_generation"] = race["generation"]
                else:
                    stderr_txt = (proc.stderr or b"").decode("utf-8", errors="replace").strip()
                    raise StagingError(f"Create-only GCS upload failed (rc={proc.returncode}) for {gcs_uri}: {stderr_txt}")
            else:
                meta = describe_gcs_fn(gcs_uri)
                if meta is None or meta["bytes"] != expected_bytes or meta["md5"] != expected_md5:
                    raise StagingError(
                        f"Post-upload GCS verification failed for {gcs_uri}: meta={meta!r}, "
                        f"expected=({expected_bytes}, {expected_md5})"
                    )
                record["status"] = "staged"
                record["gcs_generation"] = meta["generation"]
    except Exception as exc:
        record["status"] = "error"
        record["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        # Always remove local temp file immediately to keep disk bounded.
        local_tmp.unlink(missing_ok=True)
        record["total_seconds"] = round(time.monotonic() - t0, 4)

    # 4. Write one create-only JSONL checkpoint line (new object name per checkpoint, rule 22).
    attempt_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]
    ckpt_object = (
        f"{checkpoint_prefix}/shard_{shard_index:02d}_of_{shard_total:02d}/"
        f"part_{manifest_index:03d}_Norder={order}_Npix={pixel}_{attempt_tag}.jsonl"
    )
    line_bytes = canonical_jsonl_line(record)
    local_log = work_dir / f"shard_{shard_index:02d}_of_{shard_total:02d}_checkpoints.jsonl"
    local_log.parent.mkdir(parents=True, exist_ok=True)
    with local_log.open("ab") as fh:
        fh.write(line_bytes)

    if upload_checkpoints_gcs:
        record["checkpoint_gcs_uri"] = write_checkpoint_gcs_fn(ckpt_object, line_bytes)
    else:
        record["checkpoint_gcs_uri"] = None
    return record


def run_shard(
    *,
    shard_spec: str,
    manifest: dict | None = None,
    manifest_source: str | Path | None = None,
    inventory_source: str | Path = ZWP_INVENTORY_GCS_URI,
    counts_source: str | Path = ZWP_COUNTS_GCS_URI,
    md5sums_text: str | None = None,
    work_dir: Path = DEFAULT_WORK_DIR,
    manifest_gcs_object: str | None = None,
    checkpoint_prefix: str | None = None,
    n_streams: int = DEFAULT_RANGE_STREAMS,
    max_retries: int = MAX_RANGE_RETRIES,
    retry_base_seconds: float = RETRY_BASE_SECONDS,
    publish_manifest_gcs: bool = True,
    upload_checkpoints_gcs: bool = True,
    session_factory=_default_session_factory,
    describe_gcs_fn=_describe_existing_gcs,
    upload_file_fn=_upload_local_file_create_only,
    write_checkpoint_gcs_fn=_write_checkpoint_gcs,
) -> dict:
    """Execute create-only, MD5-verified staging for one deterministic shard i/n."""
    t_run0 = time.monotonic()
    shard_index, shard_total = parse_shard_spec(shard_spec)
    shard_label = f"{shard_index}/{shard_total}"
    code_sha = package_code_sha256()

    if manifest is None:
        if manifest_source is not None:
            manifest = json.loads(_read_source_bytes(manifest_source).decode("utf-8"))
        else:
            with session_factory() as sess:
                manifest = build_selection_manifest(
                    inventory_source=inventory_source,
                    counts_source=counts_source,
                    md5sums_text=md5sums_text,
                    session=sess,
                )

    stage_tag = _stage_tag_for_manifest(manifest)
    resolved_manifest_obj = (
        manifest_gcs_object
        if manifest_gcs_object is not None
        else (ZTF_STAGE2_MANIFEST_OBJECT if stage_tag == "ztfstage2" else ZTF_STAGE_MANIFEST_OBJECT)
    )
    resolved_ckpt_prefix = _validate_checkpoint_prefix(
        checkpoint_prefix
        if checkpoint_prefix is not None
        else (ZTF_STAGE2_CHECKPOINT_PREFIX if stage_tag == "ztfstage2" else ZTF_STAGE_CHECKPOINT_PREFIX)
    )

    manifest_raw = canonical_json_bytes(manifest)
    manifest_sha = sha256_bytes(manifest_raw)
    manifest_pub = None
    if publish_manifest_gcs:
        manifest_pub = publish_manifest_create_only(
            manifest,
            gcs_object=resolved_manifest_obj,
            local_path=work_dir / "selection_manifest.json",
            upload_gcs=True,
        )

    shard_entries = select_shard(manifest["partitions"], shard_index, shard_total)

    # Verify every shard entry against IRSA md5sums.txt when manifest came from a file/URI.
    if manifest_source is not None:
        if md5sums_text is None:
            with session_factory() as sess:
                md5sums_text, _ = fetch_irsa_md5sums_text(session=sess)
        irsa_md5 = parse_primary_md5sums(md5sums_text)
        for entry in shard_entries:
            key = str(entry["relative_key"])
            if irsa_md5.get(key) != str(entry["md5"]).lower():
                raise StagingError(f"Manifest MD5 disagrees with IRSA md5sums.txt for {key}")

    records = []
    disk_peak_bytes = 0
    for pos, entry in enumerate(shard_entries, 1):
        rec = stage_one_partition(
            entry,
            shard_label=shard_label,
            shard_index=shard_index,
            shard_total=shard_total,
            manifest_sha256=manifest_sha,
            code_sha256=code_sha,
            work_dir=work_dir,
            checkpoint_prefix=resolved_ckpt_prefix,
            stage_tag=stage_tag,
            n_streams=n_streams,
            max_retries=max_retries,
            retry_base_seconds=retry_base_seconds,
            upload_checkpoints_gcs=upload_checkpoints_gcs,
            session_factory=session_factory,
            describe_gcs_fn=describe_gcs_fn,
            upload_file_fn=upload_file_fn,
            write_checkpoint_gcs_fn=write_checkpoint_gcs_fn,
        )
        disk_peak_bytes = max(disk_peak_bytes, int(rec.get("disk_peak_bytes", 0)))
        records.append(rec)
        print(
            f"[{stage_tag} shard {shard_label} {pos:02d}/{len(shard_entries):02d}] "
            f"status={rec['status']} Norder={rec['order']} Npix={rec['pixel']} "
            f"bytes={rec['expected_bytes']} dl={rec['download_seconds']}s "
            f"ver={rec['verify_seconds']}s up={rec['upload_seconds']}s "
            f"tot={rec['total_seconds']}s" + (f" err={rec['error']}" if rec["error"] else ""),
            flush=True,
        )

    wall_s = time.monotonic() - t_run0
    staged_bytes = sum(int(r["actual_bytes"] or 0) for r in records if r["status"] == "staged")
    total_shard_bytes = sum(int(e["bytes"]) for e in shard_entries)
    n_staged = sum(1 for r in records if r["status"] == "staged")
    n_skipped = sum(1 for r in records if r["status"] in ("skipped_existing", "skipped_existing_race"))
    n_errors = sum(1 for r in records if r["status"] == "error")
    sum_dl_s = sum(float(r["download_seconds"]) for r in records if r["status"] == "staged")
    sum_up_s = sum(float(r["upload_seconds"]) for r in records if r["status"] == "staged")

    summary = {
        "schema_version": 1,
        "stage": f"{stage_tag}_shard_summary",
        "timestamp_utc": utc_now_iso(),
        "code_sha256": code_sha,
        "manifest_sha256": manifest_sha,
        "manifest_publication": manifest_pub,
        "checkpoint_prefix": resolved_ckpt_prefix,
        "shard": shard_label,
        "shard_partitions": len(shard_entries),
        "shard_expected_bytes": total_shard_bytes,
        "staged_count": n_staged,
        "skipped_existing_count": n_skipped,
        "error_count": n_errors,
        "staged_bytes": staged_bytes,
        "wall_seconds": round(wall_s, 3),
        "download_seconds_sum": round(sum_dl_s, 3),
        "upload_seconds_sum": round(sum_up_s, 3),
        "effective_end_to_end_mb_per_s": round((staged_bytes / 1e6) / wall_s, 3) if wall_s > 0 and staged_bytes > 0 else 0.0,
        "download_mb_per_s": round((staged_bytes / 1e6) / sum_dl_s, 3) if sum_dl_s > 0 else 0.0,
        "upload_mb_per_s": round((staged_bytes / 1e6) / sum_up_s, 3) if sum_up_s > 0 else 0.0,
        "disk_peak_bytes": disk_peak_bytes,
        "records": records,
    }
    work_dir.mkdir(parents=True, exist_ok=True)
    summary_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]
    summary_local = work_dir / f"shard_{shard_index:02d}_of_{shard_total:02d}_summary_{summary_tag}.json"
    with summary_local.open("xb") as fh:
        fh.write(canonical_json_bytes(summary))
    if upload_checkpoints_gcs:
        summary_obj = f"{resolved_ckpt_prefix}/shard_{shard_index:02d}_of_{shard_total:02d}/summary_{summary_tag}.json"
        summary["summary_gcs_uri"] = write_checkpoint_gcs_fn(summary_obj, canonical_json_bytes(summary))
    return summary


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shard", required=True, help="1-indexed shard spec i/n, e.g. 1/16 or 1/24")
    parser.add_argument("--manifest", default=None, help="Optional pre-built local path or gs:// URI of selection manifest")
    parser.add_argument("--manifest-gcs-object", default=None, help="Optional destination GCS object name if publishing manifest")
    parser.add_argument(
        "--checkpoint-prefix",
        default=None,
        help="Optional GCS checkpoint prefix under v1_release/archival/ztf/dr24/lc_hats/ (auto-selected by manifest stage if omitted)",
    )
    parser.add_argument("--inventory", default=ZWP_INVENTORY_GCS_URI)
    parser.add_argument("--counts", default=ZWP_COUNTS_GCS_URI)
    parser.add_argument("--work-dir", type=Path, default=DEFAULT_WORK_DIR)
    parser.add_argument("--streams", type=int, default=DEFAULT_RANGE_STREAMS)
    parser.add_argument("--max-retries", type=int, default=MAX_RANGE_RETRIES)
    parser.add_argument("--no-upload-manifest", action="store_true", default=False)
    parser.add_argument("--no-upload-checkpoints", action="store_true", default=False)
    args = parser.parse_args(argv)

    summary = run_shard(
        shard_spec=args.shard,
        manifest_source=args.manifest,
        inventory_source=args.inventory,
        counts_source=args.counts,
        work_dir=args.work_dir,
        manifest_gcs_object=args.manifest_gcs_object,
        checkpoint_prefix=args.checkpoint_prefix,
        n_streams=args.streams,
        max_retries=args.max_retries,
        publish_manifest_gcs=not args.no_upload_manifest,
        upload_checkpoints_gcs=not args.no_upload_checkpoints,
    )
    compact = {k: v for k, v in summary.items() if k != "records"}
    print(json.dumps(compact, indent=2, sort_keys=True))
    return 0 if summary["error_count"] == 0 else 1
