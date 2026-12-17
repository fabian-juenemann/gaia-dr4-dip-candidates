"""Selection manifest builder and deterministic sharding for ZTF DR24 HATS staging.

Reads ZWP partition_inventory.json and partition_ea_counts.parquet, recomputes
the joint greedy fewest-partitions selection by directly reusing
tools.probes.zwp.partitions._greedy_joint_fewest_partitions (no copy), asserts
exact partition count and byte totals (386 partitions / 636,943,807,018 bytes),
cross-checks every partition MD5 against IRSA md5sums.txt, and writes the
selection manifest create-only to GCS.
"""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from tools.ztf_stage.manifest import main

    raise SystemExit(main())

import argparse
import base64
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import io
import json
from pathlib import Path
import re

import numpy as np
import pyarrow.parquet as pq

from cat1 import egress
from cat1.calibration.literature_adapters import ztf_purity_disclosure
from tools import ztf_z3_count as ztf
from tools.backup_upload import BUCKET, gcloud, upload_stream
from tools.probes.zwp import HATS_PRIMARY, IRSA_HATS_URL, PART_KEY_RE
from tools.probes.zwp.partitions import (
    HEAD_WORKERS,
    _greedy_joint_fewest_partitions,
    greedy_joint_fewest_partitions_bins,
    map_positions_to_primary_cells,
    parse_partition_info,
)
from tools.ztf_stage import (
    DEFAULT_WORK_DIR,
    EXPECTED_EA_15_16,
    EXPECTED_EA_16_17,
    EXPECTED_PARTITIONS,
    EXPECTED_PRIMARY_BYTES,
    HTTP_TIMEOUT_SECONDS,
    IRSA_PRIMARY_MD5SUMS_URL,
    IRSA_PRIMARY_PARTITION_INFO_URL,
    TARGET_EA_PER_BIN,
    ZTF_S4_ROWS_GCS_URI,
    ZTF_STAGE1_MANIFEST_GCS_URI,
    ZTF_STAGE2_MANIFEST_OBJECT,
    ZTF_STAGE2_R_RELIABLE_MAG,
    ZTF_STAGE2_TARGET_EA_13_15,
    ZTF_STAGE_GCS_PREFIX,
    ZTF_STAGE_MANIFEST_OBJECT,
    ZWP_COUNTS_GCS_URI,
    ZWP_INVENTORY_GCS_URI,
    canonical_json_bytes,
    md5_bytes,
    package_code_sha256,
    sha256_bytes,
    utc_now_iso,
)

# Rule 28 (external path): Maximum byte caps when reading small ZWP inventory JSON
# (167 KB), count Parquet (226 KB), IRSA partition_info.csv (~225 KB), IRSA md5sums.txt
# (~1.1 MB), and verified full3 S4 rows Parquet (27.4 MB); no external literature
# source found (checked 2026-12-09); chosen before staging run to prevent unbounded
# memory allocation on malformed inputs (fail closed).
METADATA_MAX_BYTES = 16 * 1024 * 1024
S4_PARQUET_MAX_BYTES = 64 * 1024 * 1024

MD5_HEX_RE = re.compile(r"[0-9a-f]{32}", re.ASCII)
SHARD_SPEC_RE = re.compile(r"([1-9][0-9]*)/([1-9][0-9]*)", re.ASCII)


def parse_primary_md5sums(md5sums_text: str) -> dict[str, str]:
    """Parse IRSA ztf_dr24_lc-hats/md5sums.txt into {hats_path: md5_hex}."""
    mapping: dict[str, str] = {}
    for raw_line in md5sums_text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        parts = line.split()
        if len(parts) != 2:
            raise ValueError(f"Malformed md5sums.txt line: {raw_line!r}")
        digest, rel_path = parts
        if rel_path in ("dataset/_metadata", "dataset/_common_metadata"):
            continue
        m = PART_KEY_RE.fullmatch(rel_path)
        if not m or not MD5_HEX_RE.fullmatch(digest):
            raise ValueError(f"Unexpected md5sums.txt entry: {raw_line!r}")
        order, directory, pixel = map(int, m.groups())
        if not 0 <= order <= 7 or not 0 <= pixel < 12 * (4 ** order) or directory != (pixel // 10000) * 10000:
            raise ValueError(f"Invalid HATS coordinate in md5sums.txt: {rel_path}")
        hats_path = f"{HATS_PRIMARY}/{rel_path}"
        if hats_path in mapping:
            raise ValueError(f"Duplicate md5sums.txt entry: {hats_path}")
        mapping[hats_path] = digest
    if not mapping:
        raise ValueError("IRSA md5sums.txt contained zero partition entries")
    return mapping


def _fetch_irsa_text(url: str, *, label: str, session=None) -> tuple[str, str]:
    """Fetch a public IRSA HATS metadata text file via reviewed egress; return (text, sha256)."""
    own = session is None
    sess = egress.Session("ztf_hats_stage") if own else session
    try:
        with sess.request(
            "GET",
            url,
            headers={"Accept-Encoding": "identity"},
            timeout=HTTP_TIMEOUT_SECONDS,
        ) as resp:
            if resp.status_code != 200:
                raise ValueError(f"HTTP {resp.status_code} fetching {url}")
            raw = resp.content
            if len(raw) > METADATA_MAX_BYTES:
                raise ValueError(f"{label} exceeds cap ({len(raw)} > {METADATA_MAX_BYTES})")
    finally:
        if own:
            sess.close()
    return raw.decode("utf-8"), sha256_bytes(raw)


def fetch_irsa_md5sums_text(session=None) -> tuple[str, str]:
    """Fetch public IRSA primary md5sums.txt via reviewed egress; return (text, sha256)."""
    return _fetch_irsa_text(IRSA_PRIMARY_MD5SUMS_URL, label="IRSA md5sums.txt", session=session)


def fetch_irsa_partition_info_text(session=None) -> tuple[str, str]:
    """Fetch public IRSA primary partition_info.csv via reviewed egress; return (text, sha256)."""
    return _fetch_irsa_text(
        IRSA_PRIMARY_PARTITION_INFO_URL, label="IRSA partition_info.csv", session=session
    )


def _fetch_missing_cell_sizes(
    missing_cells: list[tuple[int, int]],
    rel_key_by_cell: dict[tuple[int, int], str],
    *,
    workers: int = HEAD_WORKERS,
    session=None,
) -> dict[tuple[int, int], int]:
    """Fetch exact primary Parquet Content-Length via anonymous HEAD on IRSA S3."""
    if not missing_cells:
        return {}
    own = session is None
    sess = egress.Session("ztf_hats_stage") if own else session
    try:
        def _head_one(cell: tuple[int, int]) -> tuple[tuple[int, int], int]:
            rel_key = rel_key_by_cell[cell]
            url = IRSA_HATS_URL + rel_key
            with sess.request(
                "HEAD",
                url,
                headers={"Accept-Encoding": "identity"},
                timeout=HTTP_TIMEOUT_SECONDS,
            ) as resp:
                if resp.status_code != 200:
                    raise ValueError(f"HEAD HTTP {resp.status_code} on {url}")
                size = int(resp.headers.get("Content-Length", -1))
                if size <= 0:
                    raise ValueError(f"Missing or non-positive Content-Length on {url}: {size}")
                return cell, size

        with ThreadPoolExecutor(max_workers=workers) as pool:
            return dict(pool.map(_head_one, missing_cells))
    finally:
        if own:
            sess.close()


def _read_source_bytes(source: str | Path, *, max_bytes: int = METADATA_MAX_BYTES) -> bytes:
    src = str(source)
    if src.startswith("gs://"):
        return ztf.stream_gcs_bytes(src, project=ztf.PROJECT, max_bytes=max_bytes)
    raw = Path(source).read_bytes()
    if len(raw) > max_bytes:
        raise ValueError(f"Local source {src} exceeds cap ({len(raw)} > {max_bytes})")
    return raw


def build_selection_manifest(
    *,
    inventory_source: str | Path = ZWP_INVENTORY_GCS_URI,
    counts_source: str | Path = ZWP_COUNTS_GCS_URI,
    md5sums_text: str | None = None,
    target_ea_per_bin: int = TARGET_EA_PER_BIN,
    expected_partitions: int | None = EXPECTED_PARTITIONS,
    expected_primary_bytes: int | None = EXPECTED_PRIMARY_BYTES,
    expected_ea_15_16: int | None = EXPECTED_EA_15_16,
    expected_ea_16_17: int | None = EXPECTED_EA_16_17,
    session=None,
) -> dict:
    """Recompute joint greedy selection from ZWP inputs and verify all invariants."""
    inv_raw = _read_source_bytes(inventory_source)
    counts_raw = _read_source_bytes(counts_source)
    inv = json.loads(inv_raw.decode("utf-8"))
    rows = pq.read_table(io.BytesIO(counts_raw)).to_pylist()
    if not rows:
        raise ValueError("partition_ea_counts.parquet has zero rows")

    # Direct reuse of tools.probes.zwp.partitions._greedy_joint_fewest_partitions (no copy).
    recomputed = _greedy_joint_fewest_partitions(rows, target_ea_per_bin)
    if not recomputed["reached"]:
        raise ValueError(
            f"Joint greedy target {target_ea_per_bin} not reached: "
            f"15-16={recomputed['selected_ea_15_16']}, 16-17={recomputed['selected_ea_16_17']}"
        )

    # Cross-check against partition_inventory.json when the target key is present.
    inv_joint = inv.get("fewest_partitions_first", {}).get("joint_greedy_both_bins", {}).get(str(target_ea_per_bin))
    if inv_joint is None:
        raise ValueError(f"partition_inventory.json missing joint_greedy_both_bins[{target_ea_per_bin!r}]")
    for field in (
        "selected_partitions",
        "selected_ea_15_16",
        "selected_ea_16_17",
        "selected_primary_bytes",
        "selected_cells",
    ):
        if recomputed[field] != inv_joint.get(field):
            raise ValueError(
                f"Recomputed joint greedy disagrees with partition_inventory.json on {field}: "
                f"recomputed={recomputed[field]!r} != inventory={inv_joint.get(field)!r}"
            )

    if expected_partitions is not None and recomputed["selected_partitions"] != expected_partitions:
        raise ValueError(
            f"Selected partition count {recomputed['selected_partitions']} != expected {expected_partitions}"
        )
    if expected_primary_bytes is not None and recomputed["selected_primary_bytes"] != expected_primary_bytes:
        raise ValueError(
            f"Selected primary bytes {recomputed['selected_primary_bytes']} != expected {expected_primary_bytes}"
        )
    if expected_ea_15_16 is not None and recomputed["selected_ea_15_16"] != expected_ea_15_16:
        raise ValueError(f"Selected EA 15-16 {recomputed['selected_ea_15_16']} != expected {expected_ea_15_16}")
    if expected_ea_16_17 is not None and recomputed["selected_ea_16_17"] != expected_ea_16_17:
        raise ValueError(f"Selected EA 16-17 {recomputed['selected_ea_16_17']} != expected {expected_ea_16_17}")

    # Verify every selected partition's path and MD5 against IRSA md5sums.txt.
    if md5sums_text is None:
        md5sums_text, irsa_md5sums_sha256 = fetch_irsa_md5sums_text(session=session)
    else:
        irsa_md5sums_sha256 = sha256_bytes(md5sums_text.encode("utf-8"))
    irsa_md5_by_path = parse_primary_md5sums(md5sums_text)

    by_cell = {(int(r["order"]), int(r["pixel"])): r for r in rows}
    entries = []
    seen_keys: set[str] = set()
    sum_bytes = 0
    for idx, cell_pair in enumerate(recomputed["selected_cells"]):
        cell = (int(cell_pair[0]), int(cell_pair[1]))
        rec = by_cell[cell]
        if int(rec["primary_files"]) != 1:
            raise ValueError(f"Cell {cell} has primary_files={rec['primary_files']} (expected 1)")
        rel_key = str(rec["primary_path_0"])
        if rel_key in seen_keys:
            raise ValueError(f"Duplicate relative key in selection: {rel_key}")
        seen_keys.add(rel_key)
        expected_md5 = str(rec["primary_md5_0"]).lower()
        irsa_md5 = irsa_md5_by_path.get(rel_key)
        if irsa_md5 is None:
            raise ValueError(f"Selected partition missing from IRSA md5sums.txt: {rel_key}")
        if irsa_md5 != expected_md5:
            raise ValueError(f"MD5 mismatch vs IRSA md5sums.txt for {rel_key}: {expected_md5} != {irsa_md5}")
        nbytes = int(rec["primary_bytes"])
        if nbytes <= 0:
            raise ValueError(f"Non-positive primary_bytes for {rel_key}: {nbytes}")
        sum_bytes += nbytes
        entries.append({
            "manifest_index": idx,
            "order": cell[0],
            "pixel": cell[1],
            "relative_key": rel_key,
            "source_url": IRSA_HATS_URL + rel_key,
            "gcs_object": f"{ZTF_STAGE_GCS_PREFIX}/{rel_key}",
            "gcs_uri": f"{BUCKET}/{ZTF_STAGE_GCS_PREFIX}/{rel_key}",
            "bytes": nbytes,
            "md5": expected_md5,
            "ea_15_16": int(rec["ea_15_16"]),
            "ea_16_17": int(rec["ea_16_17"]),
            "primary_rows": int(rec["primary_rows"]),
        })

    if sum_bytes != recomputed["selected_primary_bytes"]:
        raise ValueError(f"Summed entry bytes {sum_bytes} != selected_primary_bytes {recomputed['selected_primary_bytes']}")

    manifest = {
        "schema_version": 1,
        "stage": "ztfstage1_selection_manifest",
        "code_sha256": package_code_sha256(),
        "selection_rule": "tools.probes.zwp.partitions._greedy_joint_fewest_partitions",
        "target_ea_per_bin": int(target_ea_per_bin),
        "margin_staged": False,
        "margin_decision_note": (
            "Primary partitions only: zwp_probe_report.md measured 25/25 (100%) <=1 arcsec "
            "match on primary partitions without margin; only 3/3,186 (0.094%) selected S4 EA "
            "lie within 1.0 arcsec of a HEALPix cell boundary."
        ),
        "inputs": {
            "inventory_source": str(inventory_source),
            "inventory_sha256": sha256_bytes(inv_raw),
            "counts_source": str(counts_source),
            "counts_sha256": sha256_bytes(counts_raw),
            "irsa_md5sums_url": IRSA_PRIMARY_MD5SUMS_URL,
            "irsa_md5sums_sha256": irsa_md5sums_sha256,
        },
        "totals": {
            "partitions": len(entries),
            "primary_bytes": sum_bytes,
            "ea_15_16": int(recomputed["selected_ea_15_16"]),
            "ea_16_17": int(recomputed["selected_ea_16_17"]),
        },
        "purity_disclosure": ztf_purity_disclosure(),
        "partitions": entries,
    }
    return manifest


def _band_count_key(band: str) -> str:
    return "ea_" + re.sub(r"[^0-9a-zA-Z]+", "_", band.strip()).strip("_").lower()


def build_bright_bins_selection_manifest(
    *,
    s4_rows_source: str | Path = ZTF_S4_ROWS_GCS_URI,
    counts_source: str | Path = ZWP_COUNTS_GCS_URI,
    prior_manifest_source: str | Path = ZTF_STAGE1_MANIFEST_GCS_URI,
    targets_by_band: dict[str, int | None] | None = None,
    partition_info_text: str | None = None,
    md5sums_text: str | None = None,
    extra_cell_sizes: dict[tuple[int, int], int] | None = None,
    head_workers: int = HEAD_WORKERS,
    session=None,
) -> dict:
    """Build create-only selection manifest for named bright Gaia G bins (default 10-13 & 13-15).

    Directly reuses tools.probes.zwp.partitions.greedy_joint_fewest_partitions_bins
    and map_positions_to_primary_cells. Already-staged partitions in prior_manifest_source
    count as free and are preferred first. Selection uses Gaia G bin only (never filters
    by ZTF r); when ztf_rmag is present in s4_rows_source, reports the exact count of
    10-13 rows with ztf_rmag > 12.5, otherwise reports 'unknown'.
    """
    band_targets = (
        {"10-13": None, "13-15": ZTF_STAGE2_TARGET_EA_13_15}
        if targets_by_band is None
        else dict(targets_by_band)
    )
    if not band_targets:
        raise ValueError("targets_by_band must be non-empty")

    s4_raw = _read_source_bytes(s4_rows_source, max_bytes=S4_PARQUET_MAX_BYTES)
    counts_raw = _read_source_bytes(counts_source, max_bytes=METADATA_MAX_BYTES)
    prior_raw = _read_source_bytes(prior_manifest_source, max_bytes=METADATA_MAX_BYTES)

    prior_manifest = json.loads(prior_raw.decode("utf-8"))
    prior_parts = prior_manifest.get("partitions")
    if not isinstance(prior_parts, list) or not prior_parts:
        raise ValueError("prior_manifest_source missing non-empty 'partitions' list")
    prior_by_cell: dict[tuple[int, int], dict] = {}
    for item in prior_parts:
        cell = (int(item["order"]), int(item["pixel"]))
        if cell in prior_by_cell:
            raise ValueError(f"Duplicate cell {cell} in prior manifest")
        prior_by_cell[cell] = item

    zwp_rows = pq.read_table(io.BytesIO(counts_raw)).to_pylist()
    known_bytes: dict[tuple[int, int], int] = {
        (int(r["order"]), int(r["pixel"])): int(r["primary_bytes"]) for r in zwp_rows
    }
    for cell, item in prior_by_cell.items():
        bval = int(item["bytes"])
        if cell in known_bytes and known_bytes[cell] != bval:
            raise ValueError(f"Byte size disagreement between ZWP counts and prior manifest for {cell}")
        known_bytes[cell] = bval
    if extra_cell_sizes:
        for cell, bval in extra_cell_sizes.items():
            iv = int(bval)
            if iv <= 0:
                raise ValueError(f"Non-positive extra_cell_sizes for {cell}: {iv}")
            known_bytes[(int(cell[0]), int(cell[1]))] = iv

    if partition_info_text is None:
        partition_info_text, pinfo_sha256 = fetch_irsa_partition_info_text(session=session)
    else:
        pinfo_sha256 = sha256_bytes(partition_info_text.encode("utf-8"))
    primary_rows = parse_partition_info(partition_info_text, require_num_rows=True)

    if md5sums_text is None:
        md5sums_text, irsa_md5sums_sha256 = fetch_irsa_md5sums_text(session=session)
    else:
        irsa_md5sums_sha256 = sha256_bytes(md5sums_text.encode("utf-8"))
    irsa_md5_by_path = parse_primary_md5sums(md5sums_text)

    rel_key_by_cell: dict[tuple[int, int], str] = {}
    for hats_path in irsa_md5_by_path:
        rel_sub = hats_path.removeprefix(f"{HATS_PRIMARY}/")
        m = PART_KEY_RE.fullmatch(rel_sub)
        if not m:
            raise ValueError(f"Unexpected HATS path in md5sums.txt: {hats_path}")
        cell = (int(m.group(1)), int(m.group(3)))
        if cell in rel_key_by_cell:
            raise ValueError(f"Multiple primary files for cell {cell} in md5sums.txt")
        rel_key_by_cell[cell] = hats_path
    if set(rel_key_by_cell) != set(primary_rows):
        raise ValueError(
            f"IRSA md5sums.txt cells ({len(rel_key_by_cell)}) != partition_info.csv cells ({len(primary_rows)})"
        )

    s4_schema = pq.read_schema(io.BytesIO(s4_raw))
    required_cols = ["source_id", "ra", "dec", "g_band", "ztf_type"]
    missing_cols = [c for c in required_cols if c not in s4_schema.names]
    if missing_cols:
        raise ValueError(f"S4 input missing required columns: {missing_cols}")
    has_rmag = "ztf_rmag" in s4_schema.names
    read_cols = required_cols + (["ztf_rmag"] if has_rmag else [])
    all_s4 = pq.read_table(io.BytesIO(s4_raw), columns=read_cols).to_pylist()

    target_bands = set(band_targets)
    ea_rows = [r for r in all_s4 if r["ztf_type"] == "EA" and str(r["g_band"]) in target_bands]
    if not ea_rows:
        raise ValueError(f"Zero S4 EA rows found for target bands {sorted(target_bands)}")

    ra = np.array([float(r["ra"]) for r in ea_rows], dtype=np.float64)
    dec = np.array([float(r["dec"]) for r in ea_rows], dtype=np.float64)
    assigned = map_positions_to_primary_cells(ra, dec, set(primary_rows))

    counts_by_band_cell: dict[str, dict[tuple[int, int], int]] = {b: defaultdict(int) for b in band_targets}
    uncovered_by_band: dict[str, int] = {b: 0 for b in band_targets}
    r_gt_12_5_by_cell: dict[tuple[int, int], int] = defaultdict(int)
    r_10_13_gt = 0
    r_10_13_le = 0
    r_10_13_missing = 0
    r_10_13_total = 0

    for row, cell in zip(ea_rows, assigned, strict=True):
        band = str(row["g_band"])
        if cell is None:
            uncovered_by_band[band] += 1
            continue
        counts_by_band_cell[band][cell] += 1
        if band == "10-13":
            r_10_13_total += 1
            if has_rmag:
                rmag = row.get("ztf_rmag")
                if rmag is None or not np.isfinite(float(rmag)):
                    r_10_13_missing += 1
                elif float(rmag) > ZTF_STAGE2_R_RELIABLE_MAG:
                    r_10_13_gt += 1
                    r_gt_12_5_by_cell[cell] += 1
                else:
                    r_10_13_le += 1

    union_cells = sorted(set().union(*(c.keys() for c in counts_by_band_cell.values())))
    missing_size_cells = [c for c in union_cells if c not in known_bytes]
    fetched_sizes = _fetch_missing_cell_sizes(
        missing_size_cells, rel_key_by_cell, workers=head_workers, session=session
    )
    known_bytes.update(fetched_sizes)

    key_by_band = {b: _band_count_key(b) for b in band_targets}
    targets_by_key = {key_by_band[b]: band_targets[b] for b in band_targets}

    records = []
    for cell in union_cells:
        nbytes = known_bytes.get(cell)
        if nbytes is None or nbytes <= 0:
            raise ValueError(f"Missing or non-positive primary_bytes for cell {cell}")
        rec = {
            "order": cell[0],
            "pixel": cell[1],
            "primary_bytes": int(nbytes),
            "margin_bytes": 0,
            "primary_rows": int(primary_rows[cell]),
        }
        for band, key in key_by_band.items():
            rec[key] = int(counts_by_band_cell[band].get(cell, 0))
        records.append(rec)

    selected = greedy_joint_fewest_partitions_bins(
        records,
        targets_by_key,
        free_cells=set(prior_by_cell),
    )
    if not selected["reached"]:
        raise ValueError(
            f"Bright-bin greedy targets not reached: selected={selected['selected_by_key']}, "
            f"targets={selected['targets_by_key']}"
        )

    rec_by_cell = {(r["order"], r["pixel"]): r for r in records}
    entries = []
    seen_keys: set[str] = set()
    sum_bytes = 0
    reused_bytes = 0
    new_bytes = 0
    reused_by_key = {k: 0 for k in targets_by_key}
    new_by_key = {k: 0 for k in targets_by_key}
    r_gt_reused = 0
    r_gt_new = 0

    for idx, cell_pair in enumerate(selected["selected_cells"]):
        cell = (int(cell_pair[0]), int(cell_pair[1]))
        rec = rec_by_cell[cell]
        rel_key = rel_key_by_cell[cell]
        if rel_key in seen_keys:
            raise ValueError(f"Duplicate relative key in bright-bin selection: {rel_key}")
        seen_keys.add(rel_key)
        expected_md5 = irsa_md5_by_path.get(rel_key)
        if expected_md5 is None:
            raise ValueError(f"Selected partition missing from IRSA md5sums.txt: {rel_key}")
        nbytes = int(rec["primary_bytes"])
        already_staged = cell in prior_by_cell
        if already_staged:
            prior = prior_by_cell[cell]
            if (
                str(prior["relative_key"]) != rel_key
                or int(prior["bytes"]) != nbytes
                or str(prior["md5"]).lower() != expected_md5
            ):
                raise ValueError(
                    f"Prior staged manifest disagrees with IRSA inventory for {cell}: "
                    f"prior=({prior['relative_key']}, {prior['bytes']}, {prior['md5']}) vs "
                    f"irsa=({rel_key}, {nbytes}, {expected_md5})"
                )
            reused_bytes += nbytes
            for k in targets_by_key:
                reused_by_key[k] += int(rec[k])
            if has_rmag:
                r_gt_reused += int(r_gt_12_5_by_cell.get(cell, 0))
        else:
            new_bytes += nbytes
            for k in targets_by_key:
                new_by_key[k] += int(rec[k])
            if has_rmag:
                r_gt_new += int(r_gt_12_5_by_cell.get(cell, 0))
        sum_bytes += nbytes
        entry = {
            "manifest_index": idx,
            "order": cell[0],
            "pixel": cell[1],
            "relative_key": rel_key,
            "source_url": IRSA_HATS_URL + rel_key,
            "gcs_object": f"{ZTF_STAGE_GCS_PREFIX}/{rel_key}",
            "gcs_uri": f"{BUCKET}/{ZTF_STAGE_GCS_PREFIX}/{rel_key}",
            "bytes": nbytes,
            "md5": expected_md5,
            "already_staged": already_staged,
            "primary_rows": int(rec["primary_rows"]),
        }
        for k in targets_by_key:
            entry[k] = int(rec[k])
        if "10-13" in band_targets and has_rmag:
            entry["ea_10_13_r_gt_12_5"] = int(r_gt_12_5_by_cell.get(cell, 0))
        entries.append(entry)

    if sum_bytes != selected["selected_primary_bytes"]:
        raise ValueError(
            f"Summed entry bytes {sum_bytes} != selected_primary_bytes {selected['selected_primary_bytes']}"
        )

    if "10-13" in band_targets:
        if has_rmag:
            r_breakdown = {
                "status": "measured",
                "threshold_mag": ZTF_STAGE2_R_RELIABLE_MAG,
                "total_10_13": r_10_13_total,
                "r_gt_12_5": r_10_13_gt,
                "r_le_12_5": r_10_13_le,
                "r_missing": r_10_13_missing,
                "r_gt_12_5_in_reused_staged": r_gt_reused,
                "r_gt_12_5_in_new": r_gt_new,
                "note": (
                    "Selection is by Gaia G only; the ZTF r > 12.5 mag reliable cut "
                    "(Chen et al. 2020, Sect. 5.4; amendment LITAMD point 4) is applied later "
                    "by the literature build."
                ),
            }
        else:
            r_breakdown = {
                "status": "unknown",
                "threshold_mag": ZTF_STAGE2_R_RELIABLE_MAG,
                "total_10_13": r_10_13_total,
                "note": "Input S4 table does not carry ztf_rmag; r > 12.5 count is unknown.",
            }
    else:
        r_breakdown = None

    totals = {
        "partitions": len(entries),
        "reused_staged_partitions": int(selected["reused_free_partitions"]),
        "new_partitions": int(selected["new_partitions"]),
        "primary_bytes": sum_bytes,
        "reused_staged_primary_bytes": reused_bytes,
        "new_primary_bytes": new_bytes,
        "uncovered_by_band": uncovered_by_band,
    }
    for k, val in selected["selected_by_key"].items():
        totals[k] = int(val)
        totals[f"{k}_from_reused"] = int(reused_by_key[k])
        totals[f"{k}_from_new"] = int(new_by_key[k])

    manifest = {
        "schema_version": 1,
        "stage": "ztfstage2_selection_manifest",
        "code_sha256": package_code_sha256(),
        "selection_rule": "tools.probes.zwp.partitions.greedy_joint_fewest_partitions_bins",
        "targets_by_band": {b: ("all_available" if t is None else int(t)) for b, t in band_targets.items()},
        "resolved_targets_by_band": {
            b: int(selected["targets_by_key"][key_by_band[b]]) for b in band_targets
        },
        "margin_staged": False,
        "margin_decision_note": (
            "Primary partitions only (same decision as ztfstage1): across the 2,204 selected "
            "S4 EA in G 10-13 (704) and G 13-15 (1,500), only 4/2,204 (0.181%) lie within "
            "1.0 arcsec of a HEALPix cell boundary (3 adjacent to unstaged cells: 2 in 10-13, "
            "1 in 13-15)."
        ),
        "inputs": {
            "s4_rows_source": str(s4_rows_source),
            "s4_rows_sha256": sha256_bytes(s4_raw),
            "counts_source": str(counts_source),
            "counts_sha256": sha256_bytes(counts_raw),
            "prior_manifest_source": str(prior_manifest_source),
            "prior_manifest_sha256": sha256_bytes(prior_raw),
            "irsa_partition_info_url": IRSA_PRIMARY_PARTITION_INFO_URL,
            "irsa_partition_info_sha256": pinfo_sha256,
            "irsa_md5sums_url": IRSA_PRIMARY_MD5SUMS_URL,
            "irsa_md5sums_sha256": irsa_md5sums_sha256,
            "head_sized_extra_cells": len(fetched_sizes),
        },
        "r_mag_10_13_breakdown": r_breakdown,
        "totals": totals,
        "purity_disclosure": ztf_purity_disclosure(),
        "partitions": entries,
    }
    return manifest


def parse_shard_spec(spec: str) -> tuple[int, int]:
    """Parse a 1-indexed shard spec 'i/n' (e.g. '1/16') -> (i, n)."""
    m = SHARD_SPEC_RE.fullmatch(spec.strip())
    if not m:
        raise ValueError(f"Invalid --shard spec {spec!r}; expected i/n with 1 <= i <= n")
    idx, total = int(m.group(1)), int(m.group(2))
    if not 1 <= idx <= total:
        raise ValueError(f"Shard index out of range in {spec!r}: require 1 <= {idx} <= {total}")
    return idx, total


def select_shard(entries: list[dict], shard_index: int, shard_total: int) -> list[dict]:
    """Deterministically assign manifest entries to shard i/n via round-robin."""
    if not (isinstance(shard_index, int) and isinstance(shard_total, int) and 1 <= shard_index <= shard_total):
        raise ValueError(f"Invalid shard ({shard_index}, {shard_total})")
    return [entry for pos, entry in enumerate(entries) if pos % shard_total == shard_index - 1]


def publish_manifest_create_only(
    manifest: dict,
    *,
    gcs_object: str = ZTF_STAGE_MANIFEST_OBJECT,
    local_path: Path | None = None,
    upload_gcs: bool = True,
) -> dict:
    """Write canonical selection manifest create-only to GCS and/or local disk.

    If the destination object already exists with byte-identical MD5 and size,
    reuse it (idempotent resume); if its content differs, fail closed.
    """
    raw = canonical_json_bytes(manifest)
    expected_sha256 = sha256_bytes(raw)
    expected_md5 = md5_bytes(raw)
    result = {
        "bytes": len(raw),
        "sha256": expected_sha256,
        "md5": expected_md5,
        "published_utc": utc_now_iso(),
    }

    if local_path is not None:
        local_path.parent.mkdir(parents=True, exist_ok=True)
        if local_path.exists():
            if sha256_bytes(local_path.read_bytes()) != expected_sha256:
                raise FileExistsError(f"Existing local manifest differs from recomputed selection: {local_path}")
        else:
            with local_path.open("xb") as fh:
                fh.write(raw)
        result["local_path"] = str(local_path)

    if upload_gcs:
        uri = f"{BUCKET}/{gcs_object}"
        existing = ztf._describe_gcs_object(uri, allow_missing=True)
        if existing is not None:
            ex_size = int(existing.get("size", -1))
            md5_b64 = ztf._meta_field(existing, "md5Hash", "md5_hash")
            ex_md5 = base64.b64decode(md5_b64).hex() if md5_b64 is not None else None
            if ex_size == len(raw) and ex_md5 == expected_md5:
                result["gcs"] = {
                    "uri": uri,
                    "generation": str(existing.get("generation", "")),
                    "bytes": ex_size,
                    "md5": ex_md5,
                    "status": "reused_existing",
                }
                return result
            raise FileExistsError(
                f"Existing GCS manifest at {uri} differs from recomputed selection "
                f"(size={ex_size}/{len(raw)}, md5={ex_md5}/{expected_md5})"
            )
        upload_stream(gcloud(), uri, lambda sink: sink.write(raw))
        meta = ztf._describe_gcs_object(uri, allow_missing=False)
        actual_size = int(meta.get("size", -1))
        md5_b64 = ztf._meta_field(meta, "md5Hash", "md5_hash")
        actual_md5 = base64.b64decode(md5_b64).hex() if md5_b64 is not None else None
        if actual_size != len(raw) or actual_md5 != expected_md5:
            raise ValueError(f"Uploaded manifest verification failed for {uri}")
        result["gcs"] = {
            "uri": uri,
            "generation": str(meta.get("generation", "")),
            "bytes": actual_size,
            "md5": actual_md5,
            "status": "created",
        }
    return result


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("g15_17", "g10_15"), default="g15_17")
    parser.add_argument("--inventory", default=ZWP_INVENTORY_GCS_URI)
    parser.add_argument("--counts", default=ZWP_COUNTS_GCS_URI)
    parser.add_argument("--s4-rows", default=ZTF_S4_ROWS_GCS_URI)
    parser.add_argument("--prior-manifest", default=ZTF_STAGE1_MANIFEST_GCS_URI)
    parser.add_argument("--extra-sizes-json", type=Path, default=None)
    parser.add_argument("--gcs-object", default=None)
    parser.add_argument("--local-out", type=Path, default=None)
    parser.add_argument("--no-upload", action="store_true", default=False)
    args = parser.parse_args(argv)

    if args.mode == "g10_15":
        extra_sizes = None
        if args.extra_sizes_json is not None:
            raw_sizes = json.loads(args.extra_sizes_json.read_text(encoding="utf-8"))
            extra_sizes = {
                tuple(map(int, k.split("_"))): int(v) for k, v in raw_sizes.items()
            }
        manifest = build_bright_bins_selection_manifest(
            s4_rows_source=args.s4_rows,
            counts_source=args.counts,
            prior_manifest_source=args.prior_manifest,
            extra_cell_sizes=extra_sizes,
        )
        gcs_obj = args.gcs_object or ZTF_STAGE2_MANIFEST_OBJECT
        local_out = args.local_out or (DEFAULT_WORK_DIR / "selection_manifest_g10_15.json")
    else:
        manifest = build_selection_manifest(inventory_source=args.inventory, counts_source=args.counts)
        gcs_obj = args.gcs_object or ZTF_STAGE_MANIFEST_OBJECT
        local_out = args.local_out or (DEFAULT_WORK_DIR / "selection_manifest.json")

    pub = publish_manifest_create_only(
        manifest,
        gcs_object=gcs_obj,
        local_path=local_out,
        upload_gcs=not args.no_upload,
    )
    print(json.dumps({"totals": manifest["totals"], "publication": pub}, indent=2, sort_keys=True))
    return 0
