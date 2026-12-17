"""Sharded, create-only bounded GaiaSource and VariEclipsingBinary projection for literature truth."""

if __name__ == "__main__":
    from tools.literature_gaia_projection import main

    raise SystemExit(main())

import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
import hashlib
import heapq
import json
import math
import os
from pathlib import Path
import re
import tempfile
import time
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.spatial import cKDTree

from cat1 import esa_neighbours, fetch_esa_full as esa, fetch_routed, healpix_cone as hpc
from cat1.archival.schema import position
from cat1.calibration import inputs, literature_adapters as adapters, literature_truth as truth, plan
from cloud import calibration_inputs_job as job
from cloud.launch import MAX_COUNT
from cloud.shards import attempt_prefix, json_bytes
from tools import build_calibration_inputs as build
from tools.calibration_pool_members import (
    MERGE_BATCH_ROWS, _check_pin, _download, _put_json, create_verified, resolve_code_sha,
)

OUTPUT_PREFIX_RE = re.compile(
    re.escape(inputs.BUCKET) + r"/v1_release/inputs/literature_assets/[A-Za-z0-9][A-Za-z0-9_.-]{0,62}"
)
ESA_PRODUCTS = ("GaiaSource", "VariEclipsingBinary")
GAIA_SOURCE_SCHEMA = pa.schema([
    pa.field("source_id", pa.int64(), nullable=False),
    *(pa.field(col, pa.float64()) for col in truth.SOURCE_COLUMNS[1:]),
])
GAIA_EB_SCHEMA = pa.schema([pa.field("source_id", pa.int64(), nullable=False), pa.field("frequency", pa.float64())])

# Rule 28: Gaia DR4 ref_epoch = J2017.5 (cat1/esa_neighbours.py:8, verified in DR4 GaiaSource).
GAIA_REF_EPOCH_JYEAR = float(esa_neighbours.EPOCH)
# Rule 28: Catalogue epoch J2000.0 for TESS TIC v8 (Stassun et al. 2019, AJ 158, 138, Sect. 2.2:
# "TIC coordinates and their uncertainties have been propagated to epoch 2000") and Kepler KIC
# (Brown et al. 2011, AJ 142, 112; Kirk et al. 2016, AJ 151, 68, FK5 J2000). Chosen before run.
CATALOGUE_EPOCH_JYEAR = 2000.0
# Rule 28: Proper-motion ceiling 12,000 mas/yr (12.0"/yr) for HEALPix region lookup, exceeding
# Barnard's Star (highest known stellar PM in Gaia DR3: 10,393.35 mas/yr; Gaia Collaboration,
# Vallenari et al. 2023, A&A 674, A1; Lindegren et al. 2021, A&A 649, A2) by 15.5%. Widens only.
MAX_PM_MAS_YR = 12_000.0
# Rule 28: 90.0" margin for offset between Gaia DR4 source_id>>35 HEALPix level-12 pixel and J2017.5
# (ra, dec). DPAC Gaia Data Model (gea.esac.esa.int GDR3/GDR4 ssec_dm_gaia_source.html, searched
# 2026-12-09) defines source_id as "Unique source identifier (unique within a particular Data Release)"
# whose bits 36..63 encode the level-12 nested HEALPix index (floor(source_id / 2^35), ~0.7 arcmin^2
# pixel) assigned during initial observation-to-source cross-matching/clustering; no single fixed
# assignment epoch was found in the datamodel search (recorded 2026-12-09). The bulk-file region is
# set by the source_id pixel itself (which already contains the assignment position), so 90.0" covers
# up to 7.5 yr of proper motion at 12"/yr (DR4 region 801123 max observed 37.79"). Widens HEALPix
# region selection only; chosen before projection run.
SOURCE_ID_OFFSET_MARGIN_ARCSEC = 90.0
# Rule 28: 1.0" positive safety margin on exact per-row spherical triangle inequality (no literature
# optimum found, searched 2026-12-09; strictly widens row retention, never drops a GaiaMatch hit).
TRIANGLE_SAFETY_MARGIN_ARCSEC = 1.0
# Owner staging approval date from research/owner_answer_20261206_literature_staging_go.txt:6.
OWNER_STAGING_APPROVAL = "2026-12-06"
# Rule 28: Pinned production exclusion rosters verified against live GCS object metadata on 2026-12-09.
DEFAULT_CANDIDATES_PIN = {
    "object": "v1_release/runs/rehearsal2c/rehearsal2c-20261207T065646.833166933Z-382bb4f3/out/candidates/candidates.parquet",
    "generation": "1796637843392300", "bytes": 680527,
    "sha256": "0713bff5496e61bd48565bd1f8c61266bed07d2834142df2ffe47d349f91cba4",
}
DEFAULT_CAMPAIGN_PIN = {
    "object": "v1_release/inputs/all57k_targets.parquet",
    "generation": "1796487547908232", "bytes": 6407120,
    "sha256": "6899ec8e66a2e7e010052e04c5cd5e8faff2ddf22638a675b5c96684c944e372",
}
KEPLER_REFERENCE = "Kirk et al. (2016), AJ 151, 68; Villanova Kepler Eclipsing Binary Catalog html_all export"
TESS_REFERENCE = "Prsa et al. (2022), ApJS 258, 16; MAST HLSP TESS-EBs s0001-s0026 v1.0"
ZTF_REFERENCE = "Chen et al. (2020), ApJS 249, 18, ZTF DR2 periodic variables (stage S4)"
TESS_CSV_COLUMNS = {
    "id": "tess_id", "signal_id": "signal_id", "ra": "ra", "dec": "dec", "mag": "Tmag",
    "epoch": "bjd0", "epoch_error": "bjd0_uncert", "period": "period", "period_error": "period_uncert",
    "width_pf": "prim_width_pf", "width_2g": "prim_width_2g", "morphology": "morph_coeff",
}


def validate_output_prefix(prefix: str) -> str:
    cleaned = prefix.rstrip("/") if isinstance(prefix, str) else ""
    if not OUTPUT_PREFIX_RE.fullmatch(cleaned) or ".." in cleaned.split("/"):
        raise ValueError(f"Output prefix must match {inputs.BUCKET}/v1_release/inputs/literature_assets/<run>: {prefix!r}")
    return cleaned


def bound_parameters(
    *, match_radius_arcsec: float | None = None, catalogue_epochs: tuple[float, ...] = (CATALOGUE_EPOCH_JYEAR,),
    max_pm_mas_yr: float = MAX_PM_MAS_YR, source_id_offset_arcsec: float = SOURCE_ID_OFFSET_MARGIN_ARCSEC,
    safety_margin_arcsec: float = TRIANGLE_SAFETY_MARGIN_ARCSEC,
) -> dict:
    """Compute exact completeness bound parameters from the frozen literature policy."""
    if match_radius_arcsec is None:
        match_radius_arcsec = float(truth.read_proposal(staging=True)[0]["match_radius_arcsec"])
    if not catalogue_epochs or any(not math.isfinite(e) for e in catalogue_epochs):
        raise ValueError("catalogue_epochs must be a nonempty tuple of finite Julian years")
    if any(not math.isfinite(v) or v < 0 for v in (match_radius_arcsec, max_pm_mas_yr, source_id_offset_arcsec, safety_margin_arcsec)):
        raise ValueError("Bound parameters must be finite and nonnegative")
    max_span = max(abs(e - GAIA_REF_EPOCH_JYEAR) for e in catalogue_epochs)
    cone_radius = match_radius_arcsec + (max_pm_mas_yr / 1000.0) * max_span
    return dict(
        match_radius_arcsec=match_radius_arcsec, gaia_ref_epoch_jyear=GAIA_REF_EPOCH_JYEAR,
        catalogue_epochs_jyear=sorted(set(float(e) for e in catalogue_epochs)),
        max_epoch_span_yr=max_span, max_pm_mas_yr=max_pm_mas_yr, cone_radius_arcsec=cone_radius,
        source_id_offset_arcsec=source_id_offset_arcsec,
        region_radius_arcsec=cone_radius + source_id_offset_arcsec,
        triangle_safety_margin_arcsec=safety_margin_arcsec,
    )


def load_catalogue_positions(kepler_html: Path, tess_csv: Path, *, ztf_s4_rows: Path | None = None) -> tuple[dict[float, np.ndarray], dict]:
    """Read and SHA-256-verify pinned Kepler HTML, TESS CSV (and optional ZTF S4) sky positions."""
    kepler_rows = adapters.read_villanova_html(kepler_html)
    tess_sha, tess_expected_rows = adapters.tess_snapshot_pin()
    if tess_csv.stat().st_size != job.TESS_BYTES or inputs.digest(tess_csv) != tess_sha:
        raise ValueError("TESS CSV size or SHA-256 does not match the reviewed snapshot pin")
    coords: list[tuple[float, float]] = []
    kepler_valid = 0
    for row in kepler_rows:
        ra_v, dec_v = adapters.number(row["ra"]), adapters.number(row["dec"])
        if position(ra_v, dec_v):
            coords.append((ra_v, dec_v))
            kepler_valid += 1
    tess_total, tess_valid = 0, 0
    with tess_csv.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not reader.fieldnames or not {"ra", "dec"} <= set(reader.fieldnames):
            raise ValueError("TESS CSV missing ra/dec columns")
        for row in reader:
            tess_total += 1
            ra_v, dec_v = adapters.number(row["ra"]), adapters.number(row["dec"])
            if position(ra_v, dec_v):
                coords.append((ra_v, dec_v))
                tess_valid += 1
    if tess_total != tess_expected_rows:
        raise ValueError(f"TESS CSV row count {tess_total} != reviewed {tess_expected_rows}")
    ztf_meta = None
    if ztf_s4_rows is not None:
        ztf_valid = 0
        with pq.ParquetFile(ztf_s4_rows) as pf:
            for batch in pf.iter_batches(columns=["ra", "dec"]):
                for ra_v, dec_v in zip(batch["ra"].to_pylist(), batch["dec"].to_pylist(), strict=True):
                    ra_f, dec_f = adapters.number(ra_v), adapters.number(dec_v)
                    if position(ra_f, dec_f):
                        coords.append((ra_f, dec_f))
                        ztf_valid += 1
        ztf_meta = dict(sha256=inputs.digest(ztf_s4_rows), valid_positions=ztf_valid)
    if not coords:
        raise ValueError("No valid catalogue coordinates found")
    meta = dict(
        kepler_sha256=inputs.digest(kepler_html), kepler_rows=len(kepler_rows), kepler_valid_positions=kepler_valid,
        tess_sha256=tess_sha, tess_rows=tess_total, tess_valid_positions=tess_valid, ztf=ztf_meta,
    )
    meta["catalogues_sha256"] = hashlib.sha256(json_bytes(meta)).hexdigest()
    return {CATALOGUE_EPOCH_JYEAR: np.asarray(coords, dtype=np.float64)}, meta


def load_esa_indexes(store, scratch: Path) -> tuple[dict, dict]:
    """Download and verify GaiaSource and VariEclipsingBinary ESA _index snapshots."""
    regs_by, hashes_by = {}, {}
    for name in ESA_PRODUCTS:
        product = esa.PRODUCTS[name]
        idx_dir = scratch / f"index_{name}"
        idx_dir.mkdir(parents=True, exist_ok=True)
        for fname in (*esa.INDEX_NAMES, esa.INDEX_RECEIPT):
            uri = f"{product.staging}/_index/{fname}"
            if not store.get(uri, idx_dir / fname):
                raise build.Missing(f"Missing ESA index object: {uri}")
        regs_by[name], hashes_by[name] = esa.read_index_snapshot(idx_dir, product)
    if set(regs_by["VariEclipsingBinary"]) != set(regs_by["GaiaSource"]):
        raise ValueError("ESA VariEclipsingBinary region set differs from GaiaSource")
    return regs_by, hashes_by


def touched_regions(regions: dict, positions_by_epoch: dict[float, np.ndarray], region_radius_arcsec: float) -> list[str]:
    """Return sorted ESA region codes intersecting the union of catalogue cones."""
    if not regions:
        raise ValueError("Empty ESA region index")
    max_order = max(len(code) for code in regions) - 1
    shift_base, mask_rem = 2 * max_order, (1 << (2 * max_order)) - 1
    selected, cache = set(), {}

    def owner(pix: int) -> str:
        if pix in cache:
            return cache[pix]
        base, rem = pix >> shift_base, pix & mask_rem
        code = f"{base:X}" + "".join(str((rem >> s) & 3) for s in range(shift_base - 2, -1, -2))
        for length in range(len(code), 0, -1):
            if code[:length] in regions:
                cache[pix] = code[:length]
                return code[:length]
        raise ValueError(f"HEALPix cell {code} is missing from the ESA region index")

    for pts in positions_by_epoch.values():
        for ra_v, dec_v in pts:
            for pix in hpc.cone_pixels(float(ra_v), float(dec_v), region_radius_arcsec, max_order):
                selected.add(owner(int(pix)))
    return sorted(selected)


def shard_regions(*, shard_index: int, shard_count: int, regions_by_product: dict, target_regions: list[str]) -> list[str]:
    """Deterministically assign target ESA regions across shards balanced by compressed bytes."""
    if type(shard_count) is not int or not 1 <= shard_count <= MAX_COUNT:
        raise ValueError(f"shard_count must be between 1 and {MAX_COUNT}")
    if type(shard_index) is not int or not 0 <= shard_index < shard_count:
        raise ValueError(f"shard_index {shard_index} out of range for shard_count {shard_count}")
    for region in target_regions:
        if region not in regions_by_product["GaiaSource"]:
            raise ValueError(f"Unknown ESA region: {region}")
    units = [([r], sum(e.size for name in ESA_PRODUCTS for e in regions_by_product[name][r]))
             for r in sorted(set(target_regions))]
    return build.balance(units, shard_count)[0][shard_index]


def _fetch_verified_with_gen(store, entry, scratch: Path) -> tuple[Path, dict]:
    uri = f"{entry.product.staging}/{entry.path}"
    generation = store.generation(uri, {"bytes": entry.size, "md5": entry.md5})
    if generation is None:
        raise build.Missing(f"Missing ESA staged file: {uri}")
    dest = scratch / Path(entry.path).name
    if not store.get(uri, dest):
        raise build.Missing(f"Missing ESA staged file: {uri}")
    if dest.stat().st_size != entry.size or build.sha(dest, "md5") != entry.md5:
        raise ValueError(f"ESA size or MD5 mismatch for {entry.path}")
    return dest, dict(object=uri.removeprefix(f"{inputs.BUCKET}/"), generation=generation, bytes=entry.size, md5=entry.md5)


def project_region(
    gs_paths: list[Path], veb_paths: list[Path], positions_by_epoch: dict[float, np.ndarray], bounds: dict,
) -> tuple[list[dict], list[dict]]:
    """Project one verified ESA region using the exact per-row spherical triangle inequality."""
    trees = {float(ep): cKDTree(esa_neighbours.unit_vectors(pts[:, 0], pts[:, 1])) for ep, pts in positions_by_epoch.items()}
    match_radius, safety = float(bounds["match_radius_arcsec"]), float(bounds["triangle_safety_margin_arcsec"])
    max_pm = float(bounds["max_pm_mas_yr"])
    seen_gs, kept_gs, kept_ids = set(), [], set()
    for path in gs_paths:
        with pq.ParquetFile(path) as pf:
            if pf.schema_arrow.field("source_id").type != pa.int64():
                raise ValueError(f"{path.name}: source_id must be signed int64")
            for batch in pf.iter_batches(columns=list(truth.SOURCE_COLUMNS)):
                for sid in batch["source_id"].to_pylist():
                    inputs.checked_id(sid)
                    if sid in seen_gs:
                        raise ValueError(f"Duplicate source_id {sid} in {path.name}")
                    seen_gs.add(sid)
                ra, dec, ref, pmra, pmdec = (
                    batch[c].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
                    for c in ("ra", "dec", "ref_epoch", "pmra", "pmdec")
                )
                pm_ok_all = np.isfinite(pmra) & np.isfinite(pmdec)
                pm_mag_all = np.where(pm_ok_all, np.hypot(pmra, pmdec), 0.0)
                if np.any(pm_mag_all > max_pm):
                    bad = int(np.flatnonzero(pm_mag_all > max_pm)[0])
                    raise ValueError(
                        f"{path.name}: source_id {batch['source_id'][bad].as_py()} proper motion "
                        f"{float(pm_mag_all[bad]):.3f} mas/yr exceeds MAX_PM_MAS_YR ({max_pm:.1f})"
                    )
                valid_idx = np.flatnonzero(esa_neighbours.valid_positions(ra, dec))
                if not len(valid_idx):
                    continue
                vecs = esa_neighbours.unit_vectors(ra[valid_idx], dec[valid_idx])
                ref_v, pm_ok, pm_mag = ref[valid_idx], pm_ok_all[valid_idx], pm_mag_all[valid_idx]
                keep_mask = np.zeros(len(valid_idx), dtype=bool)
                for epoch, tree in trees.items():
                    chord, _ = tree.query(vecs)
                    sep = np.rad2deg(2.0 * np.arcsin(np.minimum(1.0, chord / 2.0))) * 3600.0
                    known = np.isfinite(ref_v) & ((ref_v == epoch) | pm_ok)
                    shift = np.where(known & (ref_v != epoch), pm_mag * np.abs(epoch - ref_v) / 1000.0, 0.0)
                    keep_mask |= sep <= (match_radius + shift + safety)
                hits = valid_idx[keep_mask]
                if len(hits):
                    for row in batch.take(pa.array(hits, type=pa.int64())).to_pylist():
                        kept_gs.append(row)
                        kept_ids.add(row["source_id"])
    seen_veb, kept_veb = set(), []
    for path in veb_paths:
        with pq.ParquetFile(path) as pf:
            if pf.schema_arrow.field("source_id").type != pa.int64():
                raise ValueError(f"{path.name}: source_id must be signed int64")
            for batch in pf.iter_batches(columns=["source_id", "frequency"]):
                for sid, freq in zip(batch["source_id"].to_pylist(), batch["frequency"].to_pylist(), strict=True):
                    inputs.checked_id(sid)
                    if sid in seen_veb:
                        raise ValueError(f"Duplicate source_id {sid} in {path.name}")
                    seen_veb.add(sid)
                    if sid in kept_ids:
                        kept_veb.append(dict(source_id=sid, frequency=freq))
    kept_gs.sort(key=lambda r: r["source_id"])
    kept_veb.sort(key=lambda r: r["source_id"])
    return kept_gs, kept_veb


def _write_sorted_parquet(rows: list[dict], schema: pa.Schema, out_path: Path) -> None:
    previous = 0
    for row in rows:
        sid = row["source_id"]
        inputs.checked_id(sid)
        if sid <= previous:
            raise ValueError(f"Duplicate or non-increasing source_id {sid} in {out_path.name}")
        previous = sid
    with out_path.open("xb") as stream:
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), stream, compression="zstd", store_schema=True)


def _iter_rows(path: Path, columns: tuple[str, ...]):
    with pq.ParquetFile(path) as pf:
        for batch in pf.iter_batches(columns=list(columns)):
            yield from batch.to_pylist()


def _merge_sorted(paths: list[Path], schema: pa.Schema, out_path: Path) -> int:
    cols, previous, total, buf = tuple(schema.names), 0, 0, []
    with out_path.open("xb") as stream, pq.ParquetWriter(stream, schema, compression="zstd", store_schema=True) as writer:
        for row in heapq.merge(*(_iter_rows(p, cols) for p in paths), key=lambda r: r["source_id"]):
            sid = row["source_id"]
            inputs.checked_id(sid)
            if sid <= previous:
                raise ValueError(f"Duplicate or out-of-order source_id {sid} during merge of {out_path.name}")
            previous, total = sid, total + 1
            buf.append(row)
            if len(buf) >= MERGE_BATCH_ROWS:
                writer.write_table(pa.Table.from_pylist(buf, schema=schema))
                buf.clear()
        if buf:
            writer.write_table(pa.Table.from_pylist(buf, schema=schema))
    return total


def _normalize_override(regions_override: list[str] | None) -> tuple[bool, list[str] | None]:
    if regions_override is None:
        return True, None
    return False, sorted(set(regions_override))


def run_shard(
    store, out_prefix: str, *, shard_index: int, shard_count: int, kepler_html: Path, tess_csv: Path,
    ztf_s4_rows: Path | None = None, code_sha: str | None = None, max_regions: int | None = None,
    regions_override: list[str] | None = None, workers: int = 1,
) -> dict:
    """Execute one resumable shard with per-region create-only checkpoints and shard merge."""
    if type(workers) is not int or workers < 1:
        raise ValueError("workers must be a positive integer")
    prefix, sha_code = validate_output_prefix(out_prefix), resolve_code_sha(code_sha)
    positions_by_epoch, cat_meta = load_catalogue_positions(kepler_html, tess_csv, ztf_s4_rows=ztf_s4_rows)
    bounds = bound_parameters(catalogue_epochs=tuple(sorted(positions_by_epoch)))
    full_coverage, override_regions = _normalize_override(regions_override)
    shard_root = f"{prefix}/shards/s{shard_index:03d}-of-{shard_count:03d}"
    shard_receipt_uri, started = f"{shard_root}/shard_receipt.json", time.monotonic()

    with fetch_routed.private_workspace(prefix="litproj-shard-") as tmp:
        scratch = Path(tmp)
        regs_by, index_hashes = load_esa_indexes(store, scratch)
        binding = dict(code_sha=sha_code, index_hashes=index_hashes,
                       catalogues_sha256=cat_meta["catalogues_sha256"], bound_parameters=bounds,
                       full_coverage=full_coverage, regions_override=override_regions)
        target = (override_regions if not full_coverage
                  else touched_regions(regs_by["GaiaSource"], positions_by_epoch, bounds["region_radius_arcsec"]))
        assigned = shard_regions(shard_index=shard_index, shard_count=shard_count,
                                 regions_by_product=regs_by, target_regions=target)
        existing = store.get_json(shard_receipt_uri)
        if existing is not None:
            if (existing.get("status") == "READY" and existing.get("regions") == assigned
                    and all(existing.get(k) == v for k, v in binding.items())):
                for role in truth.GAIA_ROLES:
                    _check_pin(store, existing["outputs"][role], f"shard {shard_index} {role}")
                return dict(existing, resumed=True)
            raise ValueError(f"Existing shard receipt does not match current binding: {shard_receipt_uri}")

        done_by_region, pending = {}, []
        for region in assigned:
            done = store.get_json(f"{shard_root}/regions/{region}/done.json")
            if done is not None:
                if done.get("status") != "DONE" or any(done.get(k) != v for k, v in binding.items()):
                    raise ValueError(f"Existing checkpoint binding mismatch for region {region}")
                for role in truth.GAIA_ROLES:
                    _check_pin(store, done["outputs"][role], f"region {region} {role}")
                done_by_region[region] = done
            else:
                pending.append(region)
        skipped, to_run = len(done_by_region), (pending if max_regions is None else pending[:max_regions])

        def process_one(region: str) -> dict:
            reg_dir = scratch / f"reg_{region}"
            reg_dir.mkdir(parents=True, exist_ok=True)
            try:
                gs_f = [_fetch_verified_with_gen(store, e, reg_dir) for e in regs_by["GaiaSource"][region]]
                eb_f = [_fetch_verified_with_gen(store, e, reg_dir) for e in regs_by["VariEclipsingBinary"][region]]
                gs_rows, eb_rows = project_region([p for p, _ in gs_f], [p for p, _ in eb_f], positions_by_epoch, bounds)
                attempt = uuid4().hex
                attempt_root = attempt_prefix(f"{shard_root}/regions/{region}", attempt)
                gs_p, eb_p = reg_dir / "gaia_source.parquet", reg_dir / "gaia_eb.parquet"
                _write_sorted_parquet(gs_rows, GAIA_SOURCE_SCHEMA, gs_p)
                _write_sorted_parquet(eb_rows, GAIA_EB_SCHEMA, eb_p)
                outputs = {
                    "gaia_source": create_verified(store, f"{attempt_root}/gaia_source.parquet", gs_p),
                    "gaia_eb": create_verified(store, f"{attempt_root}/gaia_eb.parquet", eb_p),
                }
                done = dict(
                    version=1, status="DONE", region=region, shard_index=shard_index, shard_count=shard_count,
                    attempt=attempt, counts=dict(gaia_source=len(gs_rows), gaia_eb=len(eb_rows)),
                    input_files=sorted([r for _, r in gs_f + eb_f], key=lambda item: item["object"]),
                    outputs=outputs, **binding,
                )
                _put_json(store, f"{shard_root}/regions/{region}/done.json", done, reg_dir, "done.json")
                return done
            finally:
                for child in reg_dir.iterdir():
                    child.unlink()

        if workers == 1 or len(to_run) <= 1:
            for region in to_run:
                done_by_region[region] = process_one(region)
        else:
            with ThreadPoolExecutor(max_workers=min(workers, len(to_run))) as pool:
                for region, done in zip(to_run, pool.map(process_one, to_run), strict=True):
                    done_by_region[region] = done

        if len(done_by_region) < len(assigned):
            return dict(version=1, status="PARTIAL", shard_index=shard_index, shard_count=shard_count,
                        regions_done=len(done_by_region), regions_total=len(assigned), regions_skipped=skipped,
                        elapsed_seconds=round(time.monotonic() - started, 3), resumed=False, **binding)

        merge_dir = scratch / "shard_merge"
        merge_dir.mkdir(parents=True, exist_ok=True)
        done_records = [done_by_region[r] for r in assigned]
        gs_parts = [_download(store, r["outputs"]["gaia_source"], merge_dir / f"gs_{i}.parquet", "gs")
                    for i, r in enumerate(done_records)]
        eb_parts = [_download(store, r["outputs"]["gaia_eb"], merge_dir / f"eb_{i}.parquet", "eb")
                    for i, r in enumerate(done_records)]
        shard_gs, shard_eb = merge_dir / "gaia_source.parquet", merge_dir / "gaia_eb.parquet"
        gs_n, eb_n = _merge_sorted(gs_parts, GAIA_SOURCE_SCHEMA, shard_gs), _merge_sorted(eb_parts, GAIA_EB_SCHEMA, shard_eb)
        attempt_root = attempt_prefix(shard_root, uuid4().hex)
        outputs = {
            "gaia_source": create_verified(store, f"{attempt_root}/gaia_source.parquet", shard_gs),
            "gaia_eb": create_verified(store, f"{attempt_root}/gaia_eb.parquet", shard_eb),
        }
        receipt = dict(
            version=1, status="READY", shard_index=shard_index, shard_count=shard_count, regions=assigned,
            regions_done=len(done_records), regions_skipped=skipped, counts=dict(gaia_source=gs_n, gaia_eb=eb_n),
            input_files=sorted([f for r in done_records for f in r["input_files"]], key=lambda x: x["object"]),
            outputs=outputs, elapsed_seconds=round(time.monotonic() - started, 3), **binding,
        )
        _put_json(store, shard_receipt_uri, receipt, merge_dir, "shard_receipt.json")
        return dict(receipt, resumed=False)


def _verify_merge_receipt(store, prefix: str, receipt: dict, *, expected_binding: dict, expected_status: str,
                          shard_count: int, regions_total: int, shard_pins: list[dict]) -> dict:
    if (not isinstance(receipt, dict) or receipt.get("version") != 1 or receipt.get("status") != expected_status
            or any(receipt.get(k) != v for k, v in expected_binding.items())
            or receipt.get("shard_count") != shard_count or receipt.get("regions_total") != regions_total
            or receipt.get("shards") != shard_pins):
        raise ValueError(f"Existing merge receipt invalid or mismatched: {prefix}/merge_receipt.json")
    outputs = receipt.get("outputs")
    if not isinstance(outputs, dict) or set(outputs) != set(truth.GAIA_ROLES):
        raise ValueError(f"Existing merge receipt missing role pins: {prefix}/merge_receipt.json")
    attempt_rel = attempt_prefix(prefix, receipt.get("attempt")).removeprefix(f"{inputs.BUCKET}/")
    for role in truth.GAIA_ROLES:
        pin = _check_pin(store, outputs[role], f"merge {role}")
        if pin.object != f"{attempt_rel}/{role}.parquet":
            raise ValueError(f"Merge output pin outside attempt prefix for {role}: {pin.object}")
    return receipt


def merge_shards(
    store, out_prefix: str, *, shard_count: int, kepler_html: Path, tess_csv: Path,
    ztf_s4_rows: Path | None = None, code_sha: str | None = None, regions_override: list[str] | None = None,
) -> dict:
    """Verify all shard receipts and stream-merge into resumable create-only gaia_source and gaia_eb Parquets."""
    prefix, sha_code = validate_output_prefix(out_prefix), resolve_code_sha(code_sha)
    positions_by_epoch, cat_meta = load_catalogue_positions(kepler_html, tess_csv, ztf_s4_rows=ztf_s4_rows)
    bounds = bound_parameters(catalogue_epochs=tuple(sorted(positions_by_epoch)))
    full_coverage, override_regions = _normalize_override(regions_override)
    expected_status = "COMPLETE" if full_coverage else "PROBE"
    merge_receipt_uri, started = f"{prefix}/merge_receipt.json", time.monotonic()

    with fetch_routed.private_workspace(prefix="litproj-merge-") as tmp:
        scratch = Path(tmp)
        regs_by, index_hashes = load_esa_indexes(store, scratch)
        binding = dict(code_sha=sha_code, index_hashes=index_hashes,
                       catalogues_sha256=cat_meta["catalogues_sha256"], bound_parameters=bounds,
                       full_coverage=full_coverage, regions_override=override_regions)
        expected_regions = (override_regions if not full_coverage
                            else touched_regions(regs_by["GaiaSource"], positions_by_epoch, bounds["region_radius_arcsec"]))
        covered, shard_recs, shard_pins = [], [], []
        for idx in range(shard_count):
            uri = f"{prefix}/shards/s{idx:03d}-of-{shard_count:03d}/shard_receipt.json"
            rec = store.get_json(uri)
            if (rec is None or rec.get("status") != "READY" or rec.get("shard_index") != idx
                    or rec.get("shard_count") != shard_count or any(rec.get(k) != v for k, v in binding.items())):
                raise ValueError(f"Invalid or mismatched shard receipt {idx}/{shard_count}: {uri}")
            covered.extend(rec["regions"])
            shard_recs.append(rec)
            shard_pins.append(dict(shard_index=idx, outputs=rec["outputs"]))
        if len(covered) != len(set(covered)) or sorted(covered) != expected_regions:
            raise ValueError("Merged shards do not cover the exact expected ESA region set")
        existing = store.get_json(merge_receipt_uri)
        if existing is not None:
            _verify_merge_receipt(store, prefix, existing, expected_binding=binding, expected_status=expected_status,
                                  shard_count=shard_count, regions_total=len(expected_regions), shard_pins=shard_pins)
            return dict(existing, resumed=True)

        gs_parts = [_download(store, r["outputs"]["gaia_source"], scratch / f"s{i}_gs.parquet", f"s{i} gs")
                    for i, r in enumerate(shard_recs)]
        eb_parts = [_download(store, r["outputs"]["gaia_eb"], scratch / f"s{i}_eb.parquet", f"s{i} eb")
                    for i, r in enumerate(shard_recs)]
        attempt = uuid4().hex
        attempt_root = attempt_prefix(prefix, attempt)
        outputs, counts = {}, {}
        for role, parts, schema in (("gaia_source", gs_parts, GAIA_SOURCE_SCHEMA), ("gaia_eb", eb_parts, GAIA_EB_SCHEMA)):
            final_local = scratch / f"{role}.parquet"
            counts[role] = _merge_sorted(parts, schema, final_local)
            outputs[role] = create_verified(store, f"{attempt_root}/{role}.parquet", final_local)
        report = dict(
            version=1, status=expected_status, attempt=attempt, shard_count=shard_count, regions_total=len(expected_regions),
            counts=counts, input_files=sorted([f for r in shard_recs for f in r["input_files"]], key=lambda x: x["object"]),
            catalogues=cat_meta, outputs=outputs, shards=shard_pins,
            elapsed_seconds=round(time.monotonic() - started, 3), **binding,
        )
        _put_json(store, merge_receipt_uri, report, scratch, "merge_receipt.json")
        return dict(report, resumed=False)


def build_literature_request(
    gaia_source_pin: dict, gaia_eb_pin: dict, *, owner_staging_approval: str = OWNER_STAGING_APPROVAL,
    candidates_pin: dict | None = None, campaign_pin: dict | None = None,
    ztf_s4_rows_pin: dict | None = None, ztf_s4_manifest_pin: dict | None = None,
) -> dict:
    """Construct and validate a version-1 literature build request JSON against cloud.calibration_inputs_job."""
    if (ztf_s4_rows_pin is None) != (ztf_s4_manifest_pin is None):
        raise ValueError("Pass both ztf_s4_rows_pin and ztf_s4_manifest_pin, or neither")
    catalogues = {
        "kepler": {
            "reference": KEPLER_REFERENCE, "coordinate_epoch_jyear": CATALOGUE_EPOCH_JYEAR,
            "coordinate_format": "degrees",
            "flag_values": {k: list(v) for k, v in adapters.VILLANOVA_FLAG_VALUES.items()},
            "layout": {"format": adapters.VILLANOVA_FORMAT, "columns": dict(adapters.VILLANOVA_SELECTORS)},
        },
        "tess": {
            "reference": TESS_REFERENCE, "coordinate_epoch_jyear": CATALOGUE_EPOCH_JYEAR,
            "coordinate_format": "degrees",
            "layout": {"format": "csv", "columns": dict(TESS_CSV_COLUMNS)},
        },
    }
    if ztf_s4_rows_pin is not None:
        catalogues["ztf"] = {
            "reference": ZTF_REFERENCE, "coordinate_epoch_jyear": CATALOGUE_EPOCH_JYEAR, "coordinate_format": "degrees",
            "layout": {"format": "parquet", "columns": {k: k for k in sorted(adapters.FIELDS["ztf"]["s4_rows"])}},
            "s4_rows": dict(ztf_s4_rows_pin), "s4_manifest": dict(ztf_s4_manifest_pin),
        }
    doc = {
        "version": 1, "owner_staging_approval": owner_staging_approval,
        "assets": {
            "gaia_source": dict(gaia_source_pin), "gaia_eb": dict(gaia_eb_pin),
            "candidates": dict(DEFAULT_CANDIDATES_PIN if candidates_pin is None else candidates_pin),
            "campaign": dict(DEFAULT_CAMPAIGN_PIN if campaign_pin is None else campaign_pin),
        },
        "catalogues": catalogues,
    }
    job.literature_request((json.dumps(doc, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8"), "build")
    return doc


def write_literature_request(
    out_path: Path, *, merge_receipt_path: Path | None = None, gaia_source_pin: dict | None = None,
    gaia_eb_pin: dict | None = None, owner_staging_approval: str = OWNER_STAGING_APPROVAL,
    candidates_pin: dict | None = None, campaign_pin: dict | None = None,
    ztf_s4_rows_pin: dict | None = None, ztf_s4_manifest_pin: dict | None = None,
) -> dict:
    """Write a validated literature build request JSON locally only (create-only, atomic)."""
    if out_path.exists() or out_path.is_symlink():
        raise FileExistsError(f"Create-only request JSON already exists: {out_path}")
    if merge_receipt_path is not None:
        receipt = plan.json_object(merge_receipt_path.read_bytes())
        if (receipt.get("status") != "COMPLETE" or receipt.get("full_coverage") is not True
                or receipt.get("regions_override") is not None or not isinstance(receipt.get("outputs"), dict)):
            raise ValueError(f"Expected full-coverage COMPLETE projection merge receipt: {merge_receipt_path}")
        gaia_source_pin, gaia_eb_pin = receipt["outputs"]["gaia_source"], receipt["outputs"]["gaia_eb"]
    if gaia_source_pin is None or gaia_eb_pin is None:
        raise ValueError("Provide --merge-receipt or both gaia_source_pin and gaia_eb_pin")
    doc = build_literature_request(
        gaia_source_pin, gaia_eb_pin, owner_staging_approval=owner_staging_approval,
        candidates_pin=candidates_pin, campaign_pin=campaign_pin,
        ztf_s4_rows_pin=ztf_s4_rows_pin, ztf_s4_manifest_pin=ztf_s4_manifest_pin,
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    raw = (json.dumps(doc, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")
    # atomic-publication: out_path
    with tempfile.TemporaryDirectory(dir=out_path.parent, prefix=".litreq-") as scratch:
        staged = Path(scratch) / out_path.name
        staged.write_bytes(raw)
        os.link(staged, out_path)
    return doc


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for name in ("plan", "shard", "merge"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--kepler-html", type=Path, required=True)
        cmd.add_argument("--tess-csv", type=Path, required=True)
        cmd.add_argument("--ztf-s4-rows", type=Path, default=None)
        cmd.add_argument("--shard-count", type=int, default=int(os.environ.get("SHARD_COUNT", "1")))
        if name != "plan":
            cmd.add_argument("--out-prefix", required=True)
            cmd.add_argument("--code-sha", default=None)
            cmd.add_argument("--regions", default=None, help="Comma-separated region subset for bounded probes")
        if name == "shard":
            cmd.add_argument("--shard-index", type=int, default=int(os.environ.get("SHARD_INDEX", "0")))
            cmd.add_argument("--max-regions", type=int, default=None)
            cmd.add_argument("--workers", type=int, default=1)
    req = sub.add_parser("write-request")
    req.add_argument("--merge-receipt", type=Path, required=True)
    req.add_argument("--out", type=Path, required=True)
    req.add_argument("--owner-staging-approval", default=OWNER_STAGING_APPROVAL)
    req.add_argument("--ztf-s4-rows-pin-json", type=Path, default=None)
    req.add_argument("--ztf-s4-manifest-pin-json", type=Path, default=None)
    args = parser.parse_args(argv)
    try:
        if args.action == "write-request":
            from tools.backup_manifest import refuse_upload_root
            refuse_upload_root(args.out)
            ztf_r = plan.json_object(args.ztf_s4_rows_pin_json.read_bytes()) if args.ztf_s4_rows_pin_json else None
            ztf_m = plan.json_object(args.ztf_s4_manifest_pin_json.read_bytes()) if args.ztf_s4_manifest_pin_json else None
            result = write_literature_request(args.out, merge_receipt_path=args.merge_receipt,
                                              owner_staging_approval=args.owner_staging_approval,
                                              ztf_s4_rows_pin=ztf_r, ztf_s4_manifest_pin=ztf_m)
        else:
            store = esa.CloudStore()
            if args.action == "plan":
                pos, cat_meta = load_catalogue_positions(args.kepler_html, args.tess_csv, ztf_s4_rows=args.ztf_s4_rows)
                bounds = bound_parameters(catalogue_epochs=tuple(sorted(pos)))
                with fetch_routed.private_workspace(prefix="litproj-plan-") as tmp:
                    regs_by, _ = load_esa_indexes(store, Path(tmp))
                target = touched_regions(regs_by["GaiaSource"], pos, bounds["region_radius_arcsec"])
                shards = [shard_regions(shard_index=i, shard_count=args.shard_count, regions_by_product=regs_by, target_regions=target)
                          for i in range(args.shard_count)]
                result = dict(bound_parameters=bounds, catalogues=cat_meta, touched_regions=len(target),
                              total_regions=len(regs_by["GaiaSource"]),
                              gs_files=sum(len(regs_by["GaiaSource"][r]) for r in target),
                              gs_bytes=sum(e.size for r in target for e in regs_by["GaiaSource"][r]),
                              veb_bytes=sum(e.size for r in target for e in regs_by["VariEclipsingBinary"][r]),
                              shard_count=args.shard_count, shard_region_counts=[len(s) for s in shards])
            else:
                override = [r.strip() for r in args.regions.split(",") if r.strip()] if args.regions else None
                result = (
                    run_shard(store, args.out_prefix, shard_index=args.shard_index, shard_count=args.shard_count,
                              kepler_html=args.kepler_html, tess_csv=args.tess_csv, ztf_s4_rows=args.ztf_s4_rows,
                              code_sha=args.code_sha, max_regions=args.max_regions, regions_override=override, workers=args.workers)
                    if args.action == "shard" else
                    merge_shards(store, args.out_prefix, shard_count=args.shard_count, kepler_html=args.kepler_html,
                                 tess_csv=args.tess_csv, ztf_s4_rows=args.ztf_s4_rows, code_sha=args.code_sha,
                                 regions_override=override)
                )
    except (OSError, ValueError, FileExistsError, pa.ArrowException, esa.IntegrityError, csv.Error) as exc:
        parser.exit(2, f"{exc}\n")
    print(json.dumps(result, sort_keys=True))
    return 0
