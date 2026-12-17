"""Materialise verified ZTF (Chen et al. 2020) stage S4 rows from full3 checkpoints.

Reuses tools/ztf_z3_count.py and cat1/calibration/literature_truth.py S4 selection
directly (import, never copy), reconciles every per-bin and per-type count against the
pinned full3 report (fail closed on any mismatch), checkpoints per input chunk with
create-only object names for resumability, and publishes ztf_s4_rows.parquet + manifest.json
create-only under v1_release/ztf_z3/s4_rows/<run_id>/.
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.ztf_s4_rows import main

    raise SystemExit(main())

import argparse
import base64
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from cat1.calibration import literature_truth
from cat1.calibration.literature_adapters import ZTF_S4_FILE, ztf_purity_disclosure, ztf_purity_note
from tools import ztf_z3_count as ztf
from tools.backup_upload import gcloud, release_prefix, upload_stream


OUTPUT_PARQUET = ZTF_S4_FILE
MANIFEST_FILENAME = "manifest.json"
S4_ROWS_PREFIX_ROOT = "v1_release/ztf_z3/s4_rows"
S4_METADATA_KEY = b"ztf_s4_rows_metadata"
CHUNK_SCHEMA_VERSION = 1
MANIFEST_SCHEMA_VERSION = 1
RUN_ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$")

# Rule 28: operational chunk size for durable per-chunk checkpoints (no source found,
# searched 2026-12-08 in AGENTS.md rule 22 and tools/ztf_z3_count.py; chosen after seeing
# DR4 data: 128 checkpoints/chunk yields 22 create-only chunks across 2,813 full3 files).
DEFAULT_CHUNK_SIZE = 128
# Rule 28: cited from tools/ztf_z3_count.py:221-226 (DEFAULT_INVENTORY_WORKERS = 16,
# measured peak GCS read throughput on the 16-vCPU cloud box, 2026-12-08).
DEFAULT_WORKERS = ztf.DEFAULT_INVENTORY_WORKERS
# Rule 28: operational local work/cache directory on cloud box (no upstream source;
# chosen after seeing DR4 data; durable artifacts are published create-only to GCS).
DEFAULT_OUT_DIR = Path("/work/tmp/ztf_s4_rows")

S4_ROW_SCHEMA = pa.schema([
    pa.field("source_id", pa.int64(), nullable=False),
    pa.field("ztf_id", pa.string(), nullable=False),
    pa.field("ztf_source_id", pa.int64(), nullable=False),
    pa.field("ztf_row_index", pa.int64(), nullable=False),
    pa.field("ztf_type", pa.string(), nullable=False),
    pa.field("ra", pa.float64(), nullable=False),
    pa.field("dec", pa.float64(), nullable=False),
    pa.field("ztf_period_days", pa.float64(), nullable=False),
    pa.field("ztf_t0_hjd", pa.float64(), nullable=False),
    pa.field("ztf_gmag", pa.float64(), nullable=True),
    pa.field("ztf_rmag", pa.float64(), nullable=True),
    pa.field("gaia_g_mag", pa.float64(), nullable=True),
    pa.field("g_band", pa.string(), nullable=False),
    pa.field("gaia_veb_frequency", pa.float64(), nullable=False),
    pa.field("gaia_to_literature_period_ratio", pa.float64(), nullable=False),
    pa.field("primary_epoch_jyear", pa.float64(), nullable=False),
    pa.field("matched_epoch_2000", pa.bool_(), nullable=False),
    pa.field("matched_epoch_2019", pa.bool_(), nullable=False),
    pa.field("propagated_known", pa.bool_(), nullable=False),
    pa.field("source_checkpoint_object", pa.string(), nullable=False),
    pa.field("source_checkpoint_generation", pa.string(), nullable=False),
    pa.field("source_gaia_file", pa.string(), nullable=False),
    pa.field("source_gaia_generation", pa.string(), nullable=False),
])


def _validate_run_id(run_id):
    if not isinstance(run_id, str) or not RUN_ID_RE.fullmatch(run_id):
        raise ValueError(f"Invalid run_id {run_id!r}: expected 1-64 safe filename characters")
    return run_id


def _load_report(report_path, *, use_gcs):
    if use_gcs and str(report_path).startswith("gs://"):
        meta = ztf._describe_gcs_object(str(report_path), allow_missing=False)
        gen = str(meta.get("generation", ""))
        size_raw = str(meta.get("size", ""))
        if not re.fullmatch(r"[1-9][0-9]*", gen) or not size_raw.isdecimal():
            raise ValueError(f"Invalid GCS metadata for report {report_path}")
        size = int(size_raw)
        raw = ztf.stream_gcs_bytes(f"{report_path}#{gen}", project=ztf.PROJECT, max_bytes=size)
        if len(raw) != size:
            raise ValueError(f"Short read on report {report_path}#{gen}: {len(raw)} != {size}")
        md5_b64 = ztf._meta_field(meta, "md5Hash", "md5_hash")
        if md5_b64 is not None and base64.b64encode(hashlib.md5(raw).digest()).decode("ascii") != md5_b64:
            raise ValueError(f"MD5 mismatch on report {report_path}#{gen}")
        source_ref = f"{report_path}#{gen}"
    else:
        raw, _md5, _sha, _gen = ztf._read_safe_local_bytes(report_path, max_bytes=ztf.CHECKPOINT_MAX_BYTES)
        source_ref = str(Path(report_path).resolve())
    report = json.loads(raw.decode("utf-8"), parse_constant=ztf._reject_nonfinite)
    if not isinstance(report, dict):
        raise ValueError("Report payload must be a JSON object")
    if report.get("scan_completeness") != "complete_full_scan" or report.get("evaluation", {}).get("provisional"):
        raise ValueError(f"Refusing non-complete or provisional report: scan_completeness={report.get('scan_completeness')!r}")
    file_reports = report.get("file_reports")
    n_avail = report.get("gaia_files_total_available")
    n_sel = report.get("gaia_files_selected")
    if (not isinstance(file_reports, list) or not file_reports
            or type(n_avail) is not int or type(n_sel) is not int
            or len(file_reports) != n_sel or n_sel != n_avail):
        raise ValueError("Report file_reports count does not match complete gaia_files_total_available")
    if len({fr["gaia_path"] for fr in file_reports}) != len(file_reports):
        raise ValueError("Duplicate gaia_path in report file_reports")
    return report, hashlib.sha256(raw).hexdigest(), source_ref


def _report_epochs(report):
    primary = float(report["evaluation"]["policy"]["target_epoch"])
    sens_keys = sorted(report.get("sensitivity_evaluations", {}), key=float)
    epochs = [primary]
    for k in sens_keys:
        ep = float(k)
        if ep not in epochs:
            epochs.append(ep)
    return primary, epochs


def _expected_ckpt_config(report, file_report, primary_epoch, epochs):
    return {
        "ztf_md5": report["ztf_md5"],
        "ztf_eb_rows": int(report["ztf_eb_rows"]),
        "eb_types": list(ztf.EB_TYPES),
        "match_radius_arcsec": float(report["evaluation"]["policy"]["match_radius_arcsec"]),
        "target_epoch": primary_epoch,
        "epochs": list(epochs),
        "code_sha256": report["code_sha256"],
        "gaia_generation": str(file_report["gaia_generation"]),
        "gaia_md5": str(file_report["gaia_md5"]),
    }


def _read_verified_checkpoint(file_report, expected_config, *, use_gcs, checkpoint_dir,
                              checkpoint_gcs_prefix, live_ckpt_meta, checkpoint_pins, catalog_size):
    gaia_path = file_report["gaia_path"]
    if use_gcs:
        uri = ztf.checkpoint_gcs_uri_for(checkpoint_gcs_prefix, gaia_path, expected_config)
        meta = (live_ckpt_meta or {}).get(uri) or ztf._describe_gcs_object(uri, allow_missing=True)
        if meta is None:
            raise ValueError(f"Missing required full3 checkpoint: {uri}")
        gen = str(meta.get("generation", ""))
        size_raw = str(meta.get("size", ""))
        md5_b64 = ztf._meta_field(meta, "md5Hash", "md5_hash")
        if (not re.fullmatch(r"[1-9][0-9]*", gen) or not size_raw.isdecimal()
                or not 0 < int(size_raw) <= ztf.CHECKPOINT_MAX_BYTES or md5_b64 is None):
            raise ValueError(f"Invalid GCS checkpoint metadata for {uri}")
        pin = (checkpoint_pins or {}).get(uri)
        if pin is not None and pin.get("generation") is not None and str(pin["generation"]) != gen:
            raise ValueError(f"Checkpoint generation mismatch for {uri}: expected {pin['generation']}, got {gen}")
        raw = ztf.stream_gcs_bytes(f"{uri}#{gen}", project=ztf.PROJECT, max_bytes=int(size_raw))
        if len(raw) != int(size_raw):
            raise ValueError(f"Truncated checkpoint read for {uri}#{gen}: {len(raw)} != {size_raw}")
        actual_md5 = hashlib.md5(raw).hexdigest()
        if base64.b64encode(hashlib.md5(raw).digest()).decode("ascii") != md5_b64:
            raise ValueError(f"Checkpoint MD5 mismatch for {uri}#{gen}")
        if pin is not None and pin.get("md5") is not None and str(pin["md5"]).lower() != actual_md5:
            raise ValueError(f"Checkpoint pinned MD5 mismatch for {uri}#{gen}")
        obj_id, obj_gen, obj_sha = uri, gen, hashlib.sha256(raw).hexdigest()
    else:
        ckpt_path = ztf.checkpoint_path_for(checkpoint_dir, gaia_path, expected_config)
        pin = (checkpoint_pins or {}).get(str(ckpt_path)) or (checkpoint_pins or {}).get(str(ckpt_path.resolve()))
        raw, actual_md5, obj_sha, obj_gen = ztf._read_safe_local_bytes(
            ckpt_path, expected_pin=pin, max_bytes=ztf.CHECKPOINT_MAX_BYTES,
        )
        obj_id = str(ckpt_path.resolve())
    try:
        payload = json.loads(raw.decode("utf-8"), parse_constant=ztf._reject_nonfinite)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Unreadable or corrupt checkpoint JSON {obj_id}: {exc}") from exc
    ztf.validate_checkpoint_payload(payload, gaia_path, expected_config, catalog_size=catalog_size, source=obj_id)
    return {
        "gaia_path": gaia_path,
        "gaia_generation": str(file_report["gaia_generation"]),
        "checkpoint_object": obj_id,
        "checkpoint_generation": obj_gen,
        "checkpoint_md5": actual_md5,
        "checkpoint_sha256": obj_sha,
        "hits_by_epoch": payload["hits_by_epoch"],
    }


def _validate_chunk_payload(payload, expected_idx, expected_cfg_sha, expected_gaia_paths, expected_epoch_keys, source):
    required = {"schema_version", "chunk_index", "chunk_config_sha256", "gaia_paths", "sources", "hits_by_epoch"}
    if not isinstance(payload, dict) or set(payload) != required:
        raise ValueError(f"Malformed chunk checkpoint {source}")
    if (payload["schema_version"] != CHUNK_SCHEMA_VERSION
            or payload["chunk_index"] != expected_idx
            or payload["chunk_config_sha256"] != expected_cfg_sha
            or payload["gaia_paths"] != expected_gaia_paths):
        raise ValueError(f"Chunk checkpoint config or path mismatch in {source}")
    sources = payload["sources"]
    hits_by_epoch = payload["hits_by_epoch"]
    if (not isinstance(sources, list) or len(sources) != len(expected_gaia_paths)
            or not isinstance(hits_by_epoch, dict) or set(hits_by_epoch) != expected_epoch_keys):
        raise ValueError(f"Malformed chunk checkpoint sources/epochs in {source}")
    for i, src in enumerate(sources):
        if (not isinstance(src, dict) or src.get("gaia_path") != expected_gaia_paths[i]
                or not src.get("checkpoint_object") or not src.get("checkpoint_generation")):
            raise ValueError(f"Malformed chunk source provenance at index {i} in {source}")
    for ep_key, entries in hits_by_epoch.items():
        if not isinstance(entries, list):
            raise ValueError(f"Malformed hits list in {source}[{ep_key}]")
        for item in entries:
            if not isinstance(item, list) or len(item) != 5 or type(item[4]) is not int or not 0 <= item[4] < len(sources):
                raise ValueError(f"Malformed hit entry in {source}[{ep_key}]")
    return payload


def _chunk_config_sha(chunk_idx, chunk_items, report_sha256, epochs):
    canon = json.dumps({
        "schema_version": CHUNK_SCHEMA_VERSION,
        "chunk_index": chunk_idx,
        "report_sha256": report_sha256,
        "epochs": list(epochs),
        "files": [[fr["gaia_path"], str(fr["gaia_generation"]), str(fr["gaia_md5"])] for fr in chunk_items],
    }, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(canon).hexdigest()


def _load_or_build_chunk(chunk_idx, chunk_items, *, report, report_sha256, primary_epoch, epochs,
                         use_gcs, checkpoint_dir, checkpoint_gcs_prefix, live_ckpt_meta,
                         checkpoint_pins, catalog_size, out_dir, output_gcs_prefix, workers):
    cfg_sha = _chunk_config_sha(chunk_idx, chunk_items, report_sha256, epochs)
    filename = f"chunk_{chunk_idx:04d}_{cfg_sha[:16]}.json"
    local_path = out_dir / "chunks" / filename
    gcs_uri = f"{output_gcs_prefix}/chunks/{filename}" if use_gcs else None
    expected_paths = [fr["gaia_path"] for fr in chunk_items]
    expected_ep_keys = {ztf._epoch_key(ep) for ep in epochs}

    # Resume from durable chunk checkpoint if present (fail closed if corrupt).
    if use_gcs:
        remote_raw = ztf._read_gcs_object_if_exists(gcs_uri)
        if remote_raw is not None:
            payload = _validate_chunk_payload(
                json.loads(remote_raw.decode("utf-8"), parse_constant=ztf._reject_nonfinite),
                chunk_idx, cfg_sha, expected_paths, expected_ep_keys, gcs_uri,
            )
            return payload, True, gcs_uri, hashlib.sha256(remote_raw).hexdigest()
    elif local_path.exists():
        raw, _md5, sha, _gen = ztf._read_safe_local_bytes(local_path, max_bytes=ztf.CHECKPOINT_MAX_BYTES)
        try:
            decoded = json.loads(raw.decode("utf-8"), parse_constant=ztf._reject_nonfinite)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Corrupt local chunk checkpoint {local_path}: {exc}") from exc
        payload = _validate_chunk_payload(decoded, chunk_idx, cfg_sha, expected_paths, expected_ep_keys, str(local_path))
        return payload, True, str(local_path), sha

    def _read_item(fr):
        cfg = _expected_ckpt_config(report, fr, primary_epoch, epochs)
        return _read_verified_checkpoint(
            fr, cfg, use_gcs=use_gcs, checkpoint_dir=checkpoint_dir,
            checkpoint_gcs_prefix=checkpoint_gcs_prefix, live_ckpt_meta=live_ckpt_meta,
            checkpoint_pins=checkpoint_pins, catalog_size=catalog_size,
        )

    eff_workers = min(max(1, workers), len(chunk_items))
    if eff_workers <= 1:
        records = [_read_item(fr) for fr in chunk_items]
    else:
        with ThreadPoolExecutor(max_workers=eff_workers) as pool:
            records = list(pool.map(_read_item, chunk_items))

    sources = []
    hits_by_epoch = {k: [] for k in sorted(expected_ep_keys)}
    for idx, rec in enumerate(records):
        sources.append({
            "gaia_path": rec["gaia_path"],
            "gaia_generation": rec["gaia_generation"],
            "checkpoint_object": rec["checkpoint_object"],
            "checkpoint_generation": rec["checkpoint_generation"],
            "checkpoint_md5": rec["checkpoint_md5"],
            "checkpoint_sha256": rec["checkpoint_sha256"],
        })
        for ep_key, ep_hits in rec["hits_by_epoch"].items():
            for li, sid, g_mag, known, _g_reason in ep_hits:
                hits_by_epoch[ep_key].append([int(li), int(sid), g_mag, bool(known), idx])

    payload = {
        "schema_version": CHUNK_SCHEMA_VERSION,
        "chunk_index": chunk_idx,
        "chunk_config_sha256": cfg_sha,
        "gaia_paths": expected_paths,
        "sources": sources,
        "hits_by_epoch": hits_by_epoch,
    }
    raw_out = json.dumps(payload, sort_keys=True, allow_nan=False, separators=(",", ":")).encode("utf-8")
    sha_out = hashlib.sha256(raw_out).hexdigest()
    if use_gcs:
        upload_stream(gcloud(), gcs_uri, lambda sink: sink.write(raw_out))
        ztf.write_checkpoint_atomic(local_path, payload)
    else:
        ztf.write_json_create_only(local_path, payload, label="s4_chunk_checkpoint")
    return payload, False, gcs_uri or str(local_path), sha_out


def _reconcile_counts(recomputed, expected_table, recomputed_total, expected_total, *, label="primary"):
    if recomputed_total != expected_total:
        raise ValueError(f"S4 total mismatch ({label}): recomputed={recomputed_total}, report={expected_total}")
    if recomputed != expected_table:
        diffs = []
        for vt in (*ztf.EB_TYPES, "both"):
            for band in ztf.BAND_COLUMNS:
                got = recomputed.get(vt, {}).get(band)
                exp = expected_table.get(vt, {}).get(band)
                if got != exp:
                    diffs.append(f"{vt}[{band}]: got={got} != report={exp}")
        raise ValueError(f"S4 per-bin count mismatch ({label}): " + "; ".join(diffs[:10]))


def _write_parquet_create_only(out_path, table):
    if out_path.exists() or out_path.is_symlink():
        raise FileExistsError(f"Refusing to overwrite existing S4 output: {out_path}")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: out_path
    with TemporaryDirectory(dir=out_path.parent, prefix=".ztf-s4-") as scratch:
        tmp = Path(scratch) / out_path.name
        pq.write_table(table, tmp)
        os.link(tmp, out_path)


def materialise_s4_rows(*, report_path, run_id, out_dir=DEFAULT_OUT_DIR, use_gcs=True,
                        checkpoint_dir=None, checkpoint_gcs_prefix=None,
                        ztf_local_path=None, veb_files=None,
                        chunk_size=DEFAULT_CHUNK_SIZE, workers=DEFAULT_WORKERS,
                        veb_workers=ztf.DEFAULT_VEB_WORKERS, checkpoint_pins=None,
                        proposal_path=literature_truth.PROPOSAL):
    """Materialise verified ZTF S4 rows with chunk checkpoints, exact reconciliation, and create-only outputs."""
    _validate_run_id(run_id)
    if type(chunk_size) is not int or chunk_size <= 0:
        raise ValueError(f"chunk_size must be a positive int, got {chunk_size!r}")
    if type(workers) is not int or workers <= 0:
        raise ValueError(f"workers must be a positive int, got {workers!r}")

    safe_out_dir = Path(ztf._check_safe_local_path(out_dir, must_exist=False, allow_dir=True, label="out_dir"))
    parquet_path = safe_out_dir / OUTPUT_PARQUET
    manifest_path = safe_out_dir / MANIFEST_FILENAME
    if parquet_path.exists() or manifest_path.exists():
        raise FileExistsError(f"Refusing to overwrite existing output in {safe_out_dir}")

    output_rel_prefix = f"{S4_ROWS_PREFIX_ROOT}/{run_id}"
    output_gcs_prefix = release_prefix(f"gs://{ztf.BUCKET}/{output_rel_prefix}") if use_gcs else None
    if use_gcs:
        for obj in (OUTPUT_PARQUET, MANIFEST_FILENAME):
            if ztf._describe_gcs_object(f"{output_gcs_prefix}/{obj}", allow_missing=True) is not None:
                raise FileExistsError(f"Refusing to overwrite existing GCS object {output_gcs_prefix}/{obj}")

    report, report_sha256, report_ref = _load_report(report_path, use_gcs=use_gcs)
    primary_epoch, all_epochs = _report_epochs(report)
    primary_key = ztf._epoch_key(primary_epoch)
    policy, proposal_sha256 = ztf.load_policy(proposal_path)
    rep_pol = report["evaluation"]["policy"]
    for key in ("match_radius_arcsec", "period_relative_tolerance", "allow_half_double_aliases"):
        if policy[key] != rep_pol[key]:
            raise ValueError(f"Policy mismatch vs report for {key}: current={policy[key]!r} report={rep_pol[key]!r}")

    # Load and cryptographically verify ZTF Table2.txt.zip against report MD5 / row count.
    if ztf_local_path is not None:
        raw_ztf, _zmd5, ztf_sha256, ztf_gen = ztf._read_safe_local_bytes(ztf_local_path, max_bytes=ztf.ZTF_SURVEY.limit)
        ztf_ref = str(Path(ztf_local_path).resolve())
    elif use_gcs:
        ztf_gen = str(report["ztf_generation"])
        ztf_uri = f"{ztf.ZTF_URI}#{ztf_gen}"
        raw_ztf = ztf.stream_gcs_bytes(ztf_uri, project=ztf.PROJECT, max_bytes=ztf.ZTF_SURVEY.limit)
        ztf_sha256 = hashlib.sha256(raw_ztf).hexdigest()
        ztf_ref = ztf_uri
    else:
        raise ValueError("Offline mode requires ztf_local_path")
    catalog = ztf.parse_ztf_table2_zip(
        raw_ztf, expected_md5=report["ztf_md5"], expected_rows=int(report["ztf_total_rows"]),
    )
    if len(catalog.rows) != int(report["ztf_eb_rows"]):
        raise ValueError(f"ZTF EB row count mismatch: {len(catalog.rows)} != {report['ztf_eb_rows']}")

    # Load verified VEB map using report's pinned file records.
    report_veb_pins = report.get("veb_file_pins") or report.get("veb_stats", {}).get("veb_file_pins")
    if not report_veb_pins:
        raise ValueError("Report missing veb_file_pins")
    if use_gcs:
        veb_paths = [rec["path"] for rec in report_veb_pins]
        veb_pin_map = {rec["path"]: rec for rec in report_veb_pins}
    else:
        if not veb_files:
            raise ValueError("Offline mode requires explicit veb_files")
        veb_paths = list(veb_files)
        veb_pin_map = {
            str(Path(rec["path"]).resolve()): {k: rec[k] for k in ("md5", "sha256", "generation", "bytes") if k in rec}
            for rec in report_veb_pins
        }
    veb, veb_stats = ztf.load_veb_map(veb_paths, use_gcs=use_gcs, workers=veb_workers, file_pins=veb_pin_map)
    if (veb_stats["veb_rows"] != report["veb_stats"]["veb_rows"]
            or veb_stats["veb_files"] != report["veb_stats"]["veb_files"]):
        raise ValueError(f"VEB count mismatch: got {veb_stats['veb_rows']} rows in {veb_stats['veb_files']} files")

    # Resolve full3 checkpoint source and prefetch live GCS metadata once in cloud mode.
    resolved_ckpt_gcs = (checkpoint_gcs_prefix or report.get("checkpoint_gcs_prefix")) if use_gcs else None
    if use_gcs:
        if not resolved_ckpt_gcs:
            raise ValueError("Cloud mode requires checkpoint_gcs_prefix (CLI or in report)")
        resolved_ckpt_gcs = resolved_ckpt_gcs.rstrip("/")
    if not use_gcs and checkpoint_dir is None:
        raise ValueError("Offline mode requires checkpoint_dir")
    live_ckpt_meta = (
        ztf._list_gcs_objects_json(f"{resolved_ckpt_gcs}/checkpoints/", allow_missing=False)
        if use_gcs else None
    )

    file_reports = sorted(report["file_reports"], key=lambda fr: fr["gaia_path"])
    chunks = [file_reports[i:i + chunk_size] for i in range(0, len(file_reports), chunk_size)]
    safe_out_dir.mkdir(parents=True, exist_ok=True)

    hits_by_epoch_and_index = {ztf._epoch_key(ep): defaultdict(list) for ep in all_epochs}
    hit_provenance = {}
    chunk_records = []
    chunks_resumed = 0
    chunks_computed = 0
    all_ckpt_pins = []

    for cidx, chunk_items in enumerate(chunks):
        chunk_data, resumed, chunk_ref, chunk_sha = _load_or_build_chunk(
            cidx, chunk_items, report=report, report_sha256=report_sha256,
            primary_epoch=primary_epoch, epochs=all_epochs,
            use_gcs=use_gcs, checkpoint_dir=checkpoint_dir,
            checkpoint_gcs_prefix=resolved_ckpt_gcs, live_ckpt_meta=live_ckpt_meta,
            checkpoint_pins=checkpoint_pins, catalog_size=len(catalog.rows),
            out_dir=safe_out_dir, output_gcs_prefix=output_gcs_prefix, workers=workers,
        )
        chunks_resumed += int(resumed)
        chunks_computed += int(not resumed)
        chunk_records.append({"chunk_index": cidx, "ref": chunk_ref, "sha256": chunk_sha, "resumed": resumed})
        sources = chunk_data["sources"]
        all_ckpt_pins.extend(sources)
        for ep_key, ep_hits in chunk_data["hits_by_epoch"].items():
            target_map = hits_by_epoch_and_index[ep_key]
            for li, sid, g_mag, known, src_idx in ep_hits:
                target_map[int(li)].append((int(sid), g_mag, bool(known)))
                if ep_key == primary_key:
                    key = (int(li), int(sid))
                    if key in hit_provenance:
                        raise ValueError(f"Duplicate primary-epoch hit {key} across checkpoints")
                    hit_provenance[key] = sources[src_idx]

    # Reuse tools/ztf_z3_count.py's S4 selection (which calls cat1/calibration/literature_truth.select).
    s4_counts, s4_unique, _, _, _, _ = ztf._select_s4_via_literature_truth(
        catalog, hits_by_epoch_and_index[primary_key], veb, policy,
        s2_applied=False, active_window=None, mag_band=ztf.S0_MAG_BAND,
    )
    _reconcile_counts(
        s4_counts, report["evaluation"]["stages"]["S4_period_without_S2"],
        len(s4_unique), int(report["evaluation"]["s4_without_s2_distinct_source_ids"]),
        label=f"epoch={primary_key}",
    )

    # Evaluate sensitivity epoch 2019.0 for epoch flags (and reconcile if present in report).
    ep2000_key, ep2019_key = ztf._epoch_key(2000.0), ztf._epoch_key(2019.0)
    s4_2000_pairs = {(idx, sid) for idx, (sid, _g) in s4_unique.items()} if primary_key == ep2000_key else set()
    s4_2019_pairs = set()
    if ep2019_key in hits_by_epoch_and_index:
        s4_19_counts, s4_19_unique, _, _, _, _ = ztf._select_s4_via_literature_truth(
            catalog, hits_by_epoch_and_index[ep2019_key], veb, policy,
            s2_applied=False, active_window=None, mag_band=ztf.S0_MAG_BAND,
        )
        s4_2019_pairs = {(idx, sid) for idx, (sid, _g) in s4_19_unique.items()}
        sens_rep = report.get("sensitivity_evaluations", {}).get(ep2019_key)
        if sens_rep is not None:
            _reconcile_counts(
                s4_19_counts, sens_rep["stages"]["S4_period_without_S2"],
                len(s4_19_unique), int(sens_rep["s4_without_s2_distinct_source_ids"]),
                label=f"epoch={ep2019_key}",
            )

    rows = []
    for idx, (sid, g_mag) in s4_unique.items():
        zrow = catalog.rows[idx]
        src = hit_provenance[(idx, sid)]
        freq = float(veb[sid])
        ratio = ztf.period_ratio(
            zrow.period * ztf.TDB_TO_TCB_PERIOD_FACTOR, 1.0 / freq,
            float(policy["period_relative_tolerance"]), bool(policy["allow_half_double_aliases"]),
        )
        if ratio is None:
            raise ValueError(f"Period ratio unexpectedly None for S4 row idx={idx} sid={sid}")
        rows.append({
            "source_id": int(sid),
            "ztf_id": zrow.ztf_id,
            "ztf_source_id": int(zrow.source_id_ztf),
            "ztf_row_index": int(idx),
            "ztf_type": zrow.var_type,
            "ra": float(zrow.ra),
            "dec": float(zrow.dec),
            "ztf_period_days": float(zrow.period),
            "ztf_t0_hjd": float(zrow.t0),
            "ztf_gmag": None if zrow.gmag is None else float(zrow.gmag),
            "ztf_rmag": None if zrow.rmag is None else float(zrow.rmag),
            "gaia_g_mag": None if (g_mag is None or not math.isfinite(g_mag)) else float(g_mag),
            "g_band": ztf.q1_band(g_mag),
            "gaia_veb_frequency": freq,
            "gaia_to_literature_period_ratio": float(ratio),
            "primary_epoch_jyear": float(primary_epoch),
            "matched_epoch_2000": (idx, sid) in s4_2000_pairs,
            "matched_epoch_2019": (idx, sid) in s4_2019_pairs,
            "propagated_known": True,
            "source_checkpoint_object": src["checkpoint_object"],
            "source_checkpoint_generation": src["checkpoint_generation"],
            "source_gaia_file": src["gaia_path"],
            "source_gaia_generation": src["gaia_generation"],
        })
    rows.sort(key=lambda r: r["source_id"])

    purity = ztf_purity_disclosure()
    meta_summary = {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "run_id": run_id,
        "rows": len(rows),
        "report_sha256": report_sha256,
        "purity_disclosure": purity,
    }
    table = pa.Table.from_pylist(rows, schema=S4_ROW_SCHEMA).replace_schema_metadata(
        {S4_METADATA_KEY: json.dumps(meta_summary, sort_keys=True, allow_nan=False).encode("utf-8")}
    )
    _write_parquet_create_only(parquet_path, table)
    parquet_bytes = parquet_path.read_bytes()
    out_sha256 = hashlib.sha256(parquet_bytes).hexdigest()
    out_md5 = hashlib.md5(parquet_bytes).hexdigest()

    out_uri = f"{output_gcs_prefix}/{OUTPUT_PARQUET}" if use_gcs else str(parquet_path)
    manifest_uri = f"{output_gcs_prefix}/{MANIFEST_FILENAME}" if use_gcs else str(manifest_path)
    if use_gcs:
        upload_stream(gcloud(), out_uri, lambda sink: sink.write(parquet_bytes))

    ckpt_pins_digest = hashlib.sha256(
        json.dumps(sorted(all_ckpt_pins, key=lambda r: r["gaia_path"]), sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    veb_pins_digest = hashlib.sha256(
        json.dumps(veb_stats["veb_file_pins"], sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    manifest = {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "run_id": run_id,
        "output_prefix": output_rel_prefix,
        "reconciliation": "EXACT_MATCH",
        "proposal_sha256": proposal_sha256,
        "counts": {
            "total": len(rows),
            "by_type_and_band": s4_counts,
            "matched_epoch_2000": sum(r["matched_epoch_2000"] for r in rows),
            "matched_epoch_2019": sum(r["matched_epoch_2019"] for r in rows),
        },
        "purity_disclosure": purity,
        "inputs": {
            "report": {"ref": report_ref, "sha256": report_sha256},
            "ztf_table2": {"ref": ztf_ref, "generation": ztf_gen, "md5": catalog.md5, "sha256": ztf_sha256},
            "veb": {"files": veb_stats["veb_files"], "rows": veb_stats["veb_rows"], "pins_sha256": veb_pins_digest},
            "checkpoints": {"count": len(all_ckpt_pins), "pins_sha256": ckpt_pins_digest},
        },
        "output": {
            "ref": out_uri,
            "bytes": len(parquet_bytes),
            "rows": len(rows),
            "sha256": out_sha256,
            "md5": out_md5,
        },
        "chunks": chunk_records,
        "chunks_resumed": chunks_resumed,
        "chunks_computed": chunks_computed,
    }
    ztf.write_json_create_only(manifest_path, manifest, label="s4_manifest")
    if use_gcs:
        manifest_bytes = json.dumps(manifest, sort_keys=True, allow_nan=False, separators=(",", ":")).encode("utf-8")
        upload_stream(gcloud(), manifest_uri, lambda sink: sink.write(manifest_bytes))
    return manifest


def dry_run_plan(*, report_path, run_id, out_dir, use_gcs, chunk_size, workers):
    _validate_run_id(run_id)
    report, report_sha256, report_ref = _load_report(report_path, use_gcs=use_gcs)
    n_files = len(report["file_reports"])
    expected_s4 = report["evaluation"]["stages"]["S4_period_without_S2"]
    return {
        "mode": "dry-run",
        "writes_outputs": False,
        "run_id": run_id,
        "output_prefix": f"{S4_ROWS_PREFIX_ROOT}/{run_id}",
        "out_dir": str(out_dir),
        "report": {"ref": report_ref, "sha256": report_sha256},
        "gaia_checkpoints_expected": n_files,
        "veb_files_expected": report["veb_stats"]["veb_files"],
        "chunks_planned": (n_files + chunk_size - 1) // chunk_size,
        "chunk_size": chunk_size,
        "workers": workers,
        "expected_s4_total": int(report["evaluation"]["s4_without_s2_distinct_source_ids"]),
        "expected_s4_by_type_and_band": expected_s4,
        "purity_disclosure": ztf_purity_disclosure(),
    }


def build_arg_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True, help="Fresh run id for v1_release/ztf_z3/s4_rows/<run_id>/")
    parser.add_argument("--report", required=True, help="Pinned full3 report JSON (gs:// URI or local path)")
    parser.add_argument("--checkpoint-gcs-prefix", default=None, help="Override full3 checkpoint GCS prefix")
    parser.add_argument("--checkpoint-dir", type=Path, default=None, help="Local full3 checkpoint dir (offline)")
    parser.add_argument("--ztf-zip", type=Path, default=None, help="Local Table2.txt.zip path (offline)")
    parser.add_argument("--veb-files", type=Path, nargs="*", default=None, help="Local VEB parquet paths (offline)")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR, help="Local output/chunk cache dir")
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE, help="Checkpoints per chunk")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help="Parallel checkpoint reader threads")
    parser.add_argument("--veb-workers", type=int, default=ztf.DEFAULT_VEB_WORKERS, help="Parallel VEB reader threads")
    parser.add_argument("--offline", action="store_true", default=False, help="Read local fixtures without GCS")
    parser.add_argument("--dry-run", action="store_true", default=False, help="Print plan and expected counts; no writes")
    return parser


def main(argv=None):
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out_dir)
    use_gcs = not args.offline
    try:
        if args.dry_run:
            plan = dry_run_plan(
                report_path=args.report, run_id=args.run_id, out_dir=args.out_dir,
                use_gcs=use_gcs, chunk_size=args.chunk_size, workers=args.workers,
            )
            print(json.dumps(plan, indent=2, sort_keys=True))
            return 0
        manifest = materialise_s4_rows(
            report_path=args.report, run_id=args.run_id, out_dir=args.out_dir, use_gcs=use_gcs,
            checkpoint_dir=args.checkpoint_dir, checkpoint_gcs_prefix=args.checkpoint_gcs_prefix,
            ztf_local_path=args.ztf_zip, veb_files=args.veb_files,
            chunk_size=args.chunk_size, workers=args.workers, veb_workers=args.veb_workers,
        )
    except (ValueError, OSError, RuntimeError) as exc:
        parser.exit(2, f"{exc}\n")
    print(f"Materialised {manifest['counts']['total']:,} ZTF S4 rows -> {manifest['output']['ref']} "
          f"(sha256={manifest['output']['sha256']})")
    print(ztf_purity_note())
    return 0
