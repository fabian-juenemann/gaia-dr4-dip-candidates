"""Create-only, MD5-verified staging of ZTF DR24 HATS partitions for G 15-17 calibration.

Implements owner C91 ("WIR KALIBRIEREN ALLES WAS WIR KOENNEN",
research/owner_answer_20261209_calibrate_all_we_can.txt; option d: 1,500 ZTF
Chen 2020 EA per Gaia G bin 15-16 and 16-17, joint greedy fewest partitions =
386 primary partitions, 636,943,807,018 bytes, zwp_probe_report.md:28, :92).
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from tools.backup_upload import BUCKET, CREATE_ONLY, PROJECT
from tools.probes.zwp import (
    HATS_PRIMARY,
    IRSA_HATS_URL,
    ZWP_GCS_PREFIX,
    canonical_json_bytes,
    md5_bytes,
    md5_file,
    sha256_bytes,
    sha256_file,
    utc_now_iso,
)

# Rule 28: Owner decision C91 (research/owner_answer_20261209_calibrate_all_we_can.txt,
# 2026-12-09, reading: option d) sets target 1,500 Chen et al. (2020) S4 EA binaries
# per Gaia G bin (15-16 and 16-17); chosen after seeing DR4/ZWP data.
TARGET_EA_PER_BIN = 1500

# Rule 28: Exact joint-greedy selection totals measured in probe ZWP
# (research/ztf/zwp_probe_report.md:21, :92) from pinned bucket artifacts
# partition_inventory.json (gen 1796810743669963) and partition_ea_counts.parquet
# (gen 1796810743550115); chosen after seeing DR4/ZWP data; fail-closed integrity guard.
EXPECTED_PARTITIONS = 386
EXPECTED_PRIMARY_BYTES = 636_943_807_018
EXPECTED_EA_15_16 = 1500
EXPECTED_EA_16_17 = 1686

# Rule 28 (external path): Public anonymous IRSA ZTF DR24 HATS primary root,
# partition inventory CSV, and checksum inventory URL (same host as probe ZWP;
# IRSA AWS Open Data Registry s3://ipac-irsa-ztf/ztf/enhanced/dr24/lc/hats/,
# opened 2026-12-09).
IRSA_PRIMARY_PARTITION_INFO_URL = f"{IRSA_HATS_URL}{HATS_PRIMARY}/partition_info.csv"
IRSA_PRIMARY_MD5SUMS_URL = f"{IRSA_HATS_URL}{HATS_PRIMARY}/md5sums.txt"

# Rule 28 (external path): Destination private GCS staging prefix specified by job
# ztfstage1 and ztfstage2 (create-only objects under v1_release/archival/ztf/dr24/lc_hats/<rel_key>).
ZTF_STAGE_GCS_PREFIX = "v1_release/archival/ztf/dr24/lc_hats"
ZTF_STAGE_MANIFEST_OBJECT = f"{ZTF_STAGE_GCS_PREFIX}/manifests/selection_manifest_1500_ea_386_parts.json"
ZTF_STAGE1_MANIFEST_GCS_URI = f"{BUCKET}/{ZTF_STAGE_MANIFEST_OBJECT}"
ZTF_STAGE_CHECKPOINT_PREFIX = f"{ZTF_STAGE_GCS_PREFIX}/checkpoints"

# Rule 28 (external path): Create-only manifest object and checkpoint prefix for
# ztfstage2 (owner decision LITAMD = (a), 2026-12-09, ctx/owner_answer_20261209_litamd.txt,
# extending ZTF measured-width truth to G (13, 15] and (10, 13]; new names never
# overwrite ztfstage1 artifacts).
ZTF_STAGE2_MANIFEST_OBJECT = (
    f"{ZTF_STAGE_GCS_PREFIX}/manifests/selection_manifest_g10_15_933_parts_596_new.json"
)
ZTF_STAGE2_CHECKPOINT_PREFIX = f"{ZTF_STAGE_GCS_PREFIX}/checkpoints_g10_15"

# Rule 28 (external path): Verified full3 ZTF S4 rows parquet covering all Gaia G
# bins (10-13: 704 EA, 13-15: 4,490 EA, 15-16: 5,088 EA, 16-17: 7,049 EA; exact match
# reconciled in v1_release/ztf_z3/s4_rows/ztf_s4_full3_20261209/manifest.json,
# SHA-256 baca138a0baf3b38fc8c22e60ef2f657ca5cceb43efbeaabc8bca4e0d5aaca06).
ZTF_S4_ROWS_GCS_URI = f"{BUCKET}/v1_release/ztf_z3/s4_rows/ztf_s4_full3_20261209/ztf_s4_rows.parquet"

# Rule 28: Owner decision LITAMD = (a) (ctx/owner_answer_20261209_litamd.txt, 2026-12-09)
# and job ztfstage2 item 1: target 1,500 Chen et al. (2020) S4 EA in G (13, 15]
# (matching C91 per-bin target) and all available in G (10, 13] (chosen after seeing
# DR4/ZWP data, before any calibration result).
ZTF_STAGE2_TARGET_EA_13_15 = 1500

# Rule 28: Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2), Sect. 5.4:
# "the ZTF magnitude range deemed reliable (r>12.5 mag)" (opened 2026-12-09;
# amendment LITAMD point 4, ctx/prereg_amendment_litamd_20261209.md). Used in
# ztfstage2 strictly for descriptive reporting on G (10, 13], never to filter staging.
ZTF_STAGE2_R_RELIABLE_MAG = 12.5

# Rule 28 (external path): Default shard count 24 for ztfstage2 (689.07 GB new / 24
# ~ 28.7 GB/shard, max shard 31.49 GB -> ~23.0 min projected at ztfstage1 22.795 MB/s,
# keeping every Spot VM comfortably below both the 45-min job target and 30-min FP6
# ceiling; no external literature source found, checked 2026-12-09; chosen after seeing
# ztfstage1 shard 1/16 timing).
ZTF_STAGE2_SHARD_COUNT = 24

# Rule 28 (external path): Input ZWP inventory and count parquet URIs in our private
# bucket (research/ztf/zwp_probe_report.md:224-225, gens 1796810743550115 & 1796810743669963).
ZWP_INVENTORY_GCS_URI = f"{BUCKET}/{ZWP_GCS_PREFIX}/partition_inventory.json"
ZWP_COUNTS_GCS_URI = f"{BUCKET}/{ZWP_GCS_PREFIX}/partition_ea_counts.parquet"

# Rule 28 (external path): 8 parallel ETag-pinned HTTP Range streams per partition
# (prompt ztfstage1 item 2; measured 115.25 MB/s net / 3.67x speedup in probe ZWP,
# research/ztf/zwp_probe_report.md:25, :118-120; no external literature source found,
# checked 2026-12-09 IRSA ZTF DR24 docs; chosen after seeing ZWP benchmark; concurrency only).
DEFAULT_RANGE_STREAMS = 8

# Rule 28 (external path): HTTP request timeout (120 s) and read chunk (1 MiB) for
# IRSA S3 partition downloads, matching tools/probes/zwp/transfer_bench.py:62-63
# (no external literature source found, checked 2026-12-09 IRSA ZTF DR24 docs;
# operational I/O bounds only, never alters verified bytes).
HTTP_TIMEOUT_SECONDS = 120
DOWNLOAD_CHUNK_BYTES = 1 << 20

# Rule 28 (external path): Bounded retry policy on transient HTTP 5xx / timeout /
# short-read errors (Amazon S3 Developer Guide, "Error retries and exponential
# backoff": exponential backoff on 5xx, fail fast on 4xx; numeric count 4 and base
# 2.0 s have no fixed IRSA source, checked 2026-12-09, chosen before staging run;
# exhausting retries fails closed with an error checkpoint line).
MAX_RANGE_RETRIES = 4
RETRY_BASE_SECONDS = 2.0

# Rule 28 (external path): Default shard count 16 specified by job ztfstage1 item 5
# (636.94 GB / 16 ~ 39.8 GB/shard keeps every Spot VM shard within the 30-min FP6
# ceiling; no external literature source found, checked 2026-12-09; chosen after
# seeing ZWP transfer benchmark; deterministic disjoint partition of the 386 files).
DEFAULT_SHARD_COUNT = 16

# technical: local scratch directory for bounded single-partition temporary files
# deleted immediately after verified upload; cannot alter any staged bytes or counts.
DEFAULT_WORK_DIR = Path("/work/tmp/ztf_stage")


def package_code_sha256() -> str:
    """Compute a deterministic SHA-256 over the staging package and reused ZWP selector."""
    pkg_dir = Path(__file__).resolve().parent
    repo_root = pkg_dir.parents[1]
    files = sorted(pkg_dir.glob("*.py")) + [repo_root / "tools/probes/zwp/partitions.py"]
    h = hashlib.sha256()
    for path in files:
        rel = path.relative_to(repo_root).as_posix().encode("utf-8")
        h.update(rel + b"\0" + path.read_bytes() + b"\0")
    return h.hexdigest()


def canonical_jsonl_line(record: dict) -> bytes:
    """Serialize one checkpoint record as a canonical single-line JSONL byte string."""
    return (json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")


__all__ = [
    "BUCKET",
    "CREATE_ONLY",
    "DEFAULT_RANGE_STREAMS",
    "DEFAULT_SHARD_COUNT",
    "DEFAULT_WORK_DIR",
    "DOWNLOAD_CHUNK_BYTES",
    "EXPECTED_EA_15_16",
    "EXPECTED_EA_16_17",
    "EXPECTED_PARTITIONS",
    "EXPECTED_PRIMARY_BYTES",
    "HATS_PRIMARY",
    "HTTP_TIMEOUT_SECONDS",
    "IRSA_HATS_URL",
    "IRSA_PRIMARY_MD5SUMS_URL",
    "IRSA_PRIMARY_PARTITION_INFO_URL",
    "MAX_RANGE_RETRIES",
    "PROJECT",
    "RETRY_BASE_SECONDS",
    "TARGET_EA_PER_BIN",
    "ZTF_S4_ROWS_GCS_URI",
    "ZTF_STAGE1_MANIFEST_GCS_URI",
    "ZTF_STAGE2_CHECKPOINT_PREFIX",
    "ZTF_STAGE2_MANIFEST_OBJECT",
    "ZTF_STAGE2_R_RELIABLE_MAG",
    "ZTF_STAGE2_SHARD_COUNT",
    "ZTF_STAGE2_TARGET_EA_13_15",
    "ZTF_STAGE_CHECKPOINT_PREFIX",
    "ZTF_STAGE_GCS_PREFIX",
    "ZTF_STAGE_MANIFEST_OBJECT",
    "ZWP_COUNTS_GCS_URI",
    "ZWP_INVENTORY_GCS_URI",
    "canonical_json_bytes",
    "canonical_jsonl_line",
    "md5_bytes",
    "md5_file",
    "package_code_sha256",
    "sha256_bytes",
    "sha256_file",
    "utc_now_iso",
]
