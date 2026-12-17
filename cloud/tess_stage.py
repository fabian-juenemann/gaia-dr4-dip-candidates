"""Prepare pinned TESS shard inputs, or measure fixed public fields without Gaia."""

if __name__ == "__main__":
    from cloud.tess_stage import main

    raise SystemExit(main())

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
import io
import os
from pathlib import Path
import re
import sys
import time
from urllib.error import HTTPError
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import config, egress, fetch_routed
from cat1.archival import blend, match, run, schema as s
from cat1.archival.adapters import tess as t, tess_index as ix
from cloud.archival_job import Asset, Store, catalogue_fields, pin, read_json, stage, uri
from cloud.shards import attempt_prefix, json_bytes, sha
from tools.backup_upload import BUCKET, release_prefix

BASE = f"{BUCKET}/v1_release/archival/tess/"
MAST = "https://archive.stsci.edu/"
INPUT_VERSION = 1
FITS_MAX = 32 * 1024**2
TIME_SCHEMA = pa.schema(s.fields((("source_id", s.I), ("data_release", s.S), ("field_id", s.S),
                                  ("photometry_id", s.S), ("object_id", s.S), ("native_time", s.F),
                                  ("bjd_tdb_jd1", s.F), ("bjd_tdb_jd2", s.F), ("time_gaia", s.F))))



class Anonymous:
    """Public pilot only. Never accept a TGLC per-source key or candidate input."""

    def __init__(self, budget=768 * 1024**2):
        self.budget = budget
        self.bytes = 0
        self.elapsed = 0.0
        self.session = egress.Session("calibration_archival_pilot")

    def _read(self, url, maximum):
        start = time.monotonic()
        try:
            allowed = min(maximum, self.budget - self.bytes)
            if allowed <= 0:
                raise ValueError("Anonymous pilot byte bound exhausted")
            with self.session.get(url, headers={"Accept-Encoding": "identity"}, stream=True, timeout=45,
                                  response_limit=allowed) as response:
                if response.status_code >= 400:
                    raise HTTPError(url, response.status_code, "TESS pilot response failed", response.headers, None)
                size = int(response.headers.get("Content-Length", -1))
                if (size > allowed or allowed <= 0 or response.status_code != 200 or "Content-Range" in response.headers
                        or response.headers.get("Content-Encoding", "identity").lower() != "identity"):
                    raise ValueError("Anonymous pilot byte bound or whole-object requirement not met")
                data = bytearray()
                for block in response.iter_content(64 * 1024):
                    self.bytes += len(block)
                    data.extend(block)
                    if len(data) > allowed:
                        raise ValueError("Anonymous pilot transfer exceeds budget")
                data = bytes(data)
                if len(data) > allowed or (size >= 0 and len(data) != size):
                    raise ValueError("Anonymous pilot transfer truncated or exceeds budget")
                return data, dict(source_url=url, etag=response.headers.get("ETag"),
                                  service_checksum=response.headers.get("x-amz-checksum-sha256"),
                                  sha256=hashlib.sha256(data).hexdigest(),
                                  retrieved_utc=datetime.now(timezone.utc).isoformat(), bytes=len(data))
        finally:
            self.elapsed += time.monotonic() - start

    def pilot_catalog(self, product, sector):
        if product not in ("qlp", "tess-spoc") or sector not in {f[1] for f in ix.PILOT_FIELDS}:
            raise ValueError("Not a fixed pilot catalogue")
        return self._read(f"{MAST}hlsps/{product}/target_lists/s{sector:04d}.csv", 96 * 1024**2)

    def pilot_mission_list(self, sector):
        if sector not in {f[1] for f in ix.PILOT_FIELDS}:
            raise ValueError("Not a fixed pilot sector")
        return self._read(f"{MAST}missions/tess/download_scripts/sector/tesscurl_sector_{sector}_lc.sh", 16 * 1024**2)

    def pilot_curve(self, asset):
        asset = t.Product.parse(asset.product, asset.key)
        if asset.product == "tglc":
            raise ValueError("Public TGLC per-source URL would disclose a Gaia ID")
        if asset.sector not in {f[1] for f in ix.PILOT_FIELDS}:
            raise ValueError("Not a fixed pilot sector")
        return self._read(asset.url, FITS_MAX)


def load(store, spec, scratch, name):
    asset = Asset.parse(spec)
    return stage(store, asset.uri, asset.sha256, scratch / name)


def public_ref(asset, info):
    if not isinstance(info, dict) or info.get("source_url") != asset.url:
        raise ValueError("Private TESS mirror does not pin the original bulk URL")
    for label in ("etag", "service_checksum"):
        if info.get(label) is not None and not s.text(info[label]):
            raise ValueError("Invalid source validator metadata")
    if not s.positive(info.get("bytes")) or info["bytes"] > FITS_MAX:
        raise ValueError("Invalid pinned TESS FITS length")
    return {k: info.get(k) for k in ("source_url", "etag", "service_checksum", "bytes")}


def mirror_curve(store, scratch, row, asset):
    mirror = Asset.parse(row["asset"])
    if not mirror.uri.startswith(BASE):
        raise ValueError("Private TESS mirror must be under the TESS archival prefix")
    # Private paths use content addresses, not source identifiers or coordinates.
    if not mirror.uri.endswith(f"/{mirror.sha256}.fits"):
        raise ValueError("Use an opaque SHA-addressed private mirror path")
    record = public_ref(asset, row["origin"])
    path = stage(store, mirror.uri, mirror.sha256, scratch / "tess-input.fits")
    if path.stat().st_size != record["bytes"]:
        raise ValueError("Private TESS FITS does not match pinned length")
    record.update(sha256=mirror.sha256, retrieved_utc=mirror.retrieved_utc.isoformat(), private_uri=mirror.uri)
    raw = path.read_bytes()
    return raw, record


def provenance(record, *, mirror=False):
    return dict(object_path=record["private_uri"] if mirror else record["source_url"], checksum=f"sha256:{record['sha256']}",
                retrieved_utc=datetime.fromisoformat(record["retrieved_utc"]),
                served_by=s.BUCKET_COPY if mirror else s.PUBLIC_CLOUD)


def partition_rows(rows, sector, x, y):
    """Validate a frozen product partition, including its 2 arcmin edge padding."""
    if not isinstance(rows, list):
        raise ValueError("TESS inventory must be an array")
    seen = set()
    for row in rows:
        if not isinstance(row, dict) or not {"product", "key", "ra", "dec"} <= row.keys():
            raise ValueError("Invalid TESS inventory row")
        asset = t.Product.parse(row["product"], row["key"])
        if (asset.sector != sector or not s.position(row["ra"], row["dec"])
                or not ix.in_field(row["ra"], row["dec"], x, y)):
            raise ValueError("TESS inventory row is outside its frozen sector/field")
        key = (asset.product, asset.object_id, asset.camera, asset.ccd)
        if key in seen:
            raise ValueError("Choose one pinned version for each TESS source/product/sector/camera/CCD")
        seen.add(key)
        yield asset, row


def comparator(table, diagnostics, *, vetted):
    for key, pts in match.series(table.to_pylist()):
        _, flux, _ = match.measurements(pts)
        info = next(info for info in diagnostics if info["photometry_id"] == key[3])
        yield dict(data_release=key[0], field_id=key[1], photometry_id=key[3],
                   object_id=info["object_id"], tess_mag=info["tess_mag"], nonvariable=vetted,
                   n_good=len(flux), scatter=t.fractional_scatter(flux))


def publish(store, prefix, scratch, files, inputs, origins, extra, *, now=None, attempt=None):
    """Create-only payloads then manifest then receipt. Nothing is overwritten."""
    from tools.backup_manifest import check_output_members

    prefix = release_prefix(prefix)
    if not re.fullmatch(re.escape(BASE) + r"[A-Za-z0-9][A-Za-z0-9._-]*/(?:pilot|snapshot|shards/[0-9]+-of-[0-9]+)", prefix):
        raise ValueError("Use the TESS release staging namespace")
    check_output_members(scratch, files)
    now = now or datetime.now(timezone.utc).isoformat()
    payload = attempt_prefix(prefix, attempt) if attempt is not None else prefix
    assets = {}
    for name in sorted(files):
        path = scratch / name
        dest = f"{payload}/{name}"
        assets[name] = dict(uri=dest, sha256=sha(path), retrieved_utc=now, bytes=path.stat().st_size)
        store.create(dest, path)
    manifest = scratch / "manifest.json"
    manifest.write_bytes(json_bytes(dict(version=INPUT_VERSION, objects=assets, inputs=inputs,
                                         origins=origins, **extra)))
    dest = f"{payload}/manifest.json"
    store.create(dest, manifest)
    receipt = scratch / "complete.json"
    record = dict(status="COMPLETE", manifest=dict(uri=dest, sha256=sha(manifest), retrieved_utc=now))
    if attempt is not None:
        record["attempt"] = attempt
    receipt.write_bytes(json_bytes(record))
    store.create(f"{prefix}/complete.json", receipt)
    return assets


def _pilot_product(product, sector, oid):
    ident = f"{oid:016d}"
    group = "/".join(ident[i:i+4] for i in range(0, 16, 4))
    if product == "qlp":
        name = f"hlsp_qlp_tess_ffi_s{sector:04d}-{ident}_tess_v01_llc.fits"
        middle = group
    elif product == "tess-spoc":
        name = f"hlsp_tess-spoc_tess_phot_{ident}-s{sector:04d}_tess_v1_lc.fits"
        middle = "target/" + group
    else:
        raise ValueError("Unsupported pilot catalogue")
    return t.Product.parse(product, f"{t.PREFIX[product]}s{sector:04d}/{middle}/{name}")


def pilot(store, prefix, scratch, mirror=None, reader=None):
    reader = Anonymous() if reader is None else reader
    start = time.monotonic()
    origins, results = [], []
    for label, sector, x, y in ix.PILOT_FIELDS:
        selected, footprint_tics = {}, set()
        for product in ("qlp", "tess-spoc"):
            raw, record = reader.pilot_catalog(product, sector)
            origins.append(record)
            with io.TextIOWrapper(io.BytesIO(raw), encoding="utf-8-sig") as handle:
                ids = sorted({oid for oid, _, _ in ix.catalog(handle, product,
                              lambda ra, dec: ix.in_field(ra, dec, x, y))})
            selected[product] = [_pilot_product(product, sector, oid) for oid in ids]
            footprint_tics.update(ids)
        raw, record = reader.pilot_mission_list(sector)
        origins.append(record)
        with io.TextIOWrapper(io.BytesIO(raw), encoding="utf-8-sig") as handle:
            selected["spoc-2min"] = [a for a in ix.bulk_products(handle, "spoc-2min", sector)
                                     if a.object_id in footprint_tics]
        selected["tglc"] = []
        mirrored = {}
        if mirror and label in mirror:
            path = load(store, mirror[label], scratch, "pilot-partition.json")
            for asset, row in partition_rows(read_json(path), sector, x, y):
                if asset.product != "tglc":
                    raise ValueError("Only TGLC pilot mirrors are expected")
                selected["tglc"].append(asset)
                mirrored[asset.key] = row
        for product in t.PRODUCTS:
            # Stable, independent of catalogue brightness order and never tuned to Gaia events.
            inventory = sorted(selected[product], key=lambda a: hashlib.sha256(a.key.encode()).digest())
            n404, stats, read = 0, [], 0
            field_start = time.monotonic()
            for i, asset in enumerate(inventory[:16], 1):
                try:
                    if product == "tglc":
                        raw, record = mirror_curve(store, scratch, mirrored[asset.key], asset)
                    else:
                        raw, record = reader.pilot_curve(asset)
                except HTTPError as exc:
                    # The SPOC target list includes TPF-only targets.
                    if product != "tess-spoc" or exc.code != 404:
                        raise
                    n404 += 1
                    continue
                origins.append(record)
                read += len(raw)
                table, _, info = t.normalize(raw, asset, i, provenance(record, mirror=product == "tglc"))
                stats.extend(comparator(table, info, vetted=False))
            results.append(dict(field=label, sector=sector, product=product, inventory_count=len(inventory),
                                seconds=time.monotonic() - field_start, bytes=read, n_tpf_only=n404,
                                status=("MIRROR_REQUIRED" if product == "tglc" and (not mirror or label not in mirror) else
                                        "SAMPLED" if stats else "NO_SAMPLE"), scatter_vs_tess_mag=stats))
    with fetch_routed.private_workspace(base=scratch, prefix="tess-publish-") as work:
        output = Path(work)
        (output / "pilot.json").write_bytes(json_bytes(dict(fields=results, public_bytes=reader.bytes,
                                                           public_seconds=reader.elapsed,
                                                           elapsed_seconds=time.monotonic() - start)))
        return publish(store, f"{prefix}/pilot", output, ["pilot.json"], mirror or {}, origins,
                       dict(mode="NO_TARGET_PILOT", code_sha=os.environ.get("WORK_CODE_SHA")))


def _catalogue_position(target, cone):
    if cone is None:
        return target.ra, target.dec
    direction, _ = blend.direction(cone.target, 2016.0)
    if direction is None:
        return target.ra, target.dec
    x, y, z = direction
    ra = float(np.degrees(np.arctan2(y, x)) % 360.0)
    return (0.0 if ra == 360.0 else ra), float(np.degrees(np.arcsin(np.clip(z, -1, 1))))


def identity_columns(path, required, optional=()):
    with pq.ParquetFile(path) as parquet:
        schema = parquet.schema_arrow
        columns = []
        for name, dtype in (*required, *(field for field in optional if field[0] in schema.names)):
            if schema.names.count(name) != 1 or schema.field(name).type != dtype:
                raise ValueError(f"Invalid staged TESS identity field {name}: expected {dtype}")
            columns.append(name)
    return columns


def identity_map(dr4_dr3, tic_dr3, ids, *, manifest_tics=None):
    """Keep reverse collisions without materializing either entire projection."""
    columns = identity_columns(dr4_dr3, (("source_id", s.I), ("dr3_source_id", s.I), ("probable_match", s.B)))
    routes = [(p, identity_columns(p, (("dr3_source_id", s.I), ("tic_id", s.I)), (("ambiguous", s.B),)))
              for p in (tic_dr3, manifest_tics) if p is not None]
    dr3 = set(pq.read_table(dr4_dr3, columns=["dr3_source_id"],
                           filters=[("source_id", "in", sorted(ids)), ("probable_match", "=", True)])
              ["dr3_source_id"].to_pylist())
    if None in dr3:
        raise ValueError("NULL dr3_source_id on a probable DR4 to DR3 match")
    if not dr3:
        return {}
    # Include every relevant forward edge plus each competitor for any
    # candidate's DR3 counterpart. A reverse competitor cannot be selected.
    neighbours = pq.read_table(dr4_dr3, columns=columns, filters=[
        [("source_id", "in", sorted(ids))], [("dr3_source_id", "in", sorted(dr3))]
    ]).to_pylist()
    forward = [("dr3_source_id", "in", sorted(dr3))]
    tics = {x for p, _ in routes
            for x in pq.read_table(p, columns=["tic_id"], filters=forward)["tic_id"].to_pylist() if x is not None}
    filters = [forward, [("tic_id", "in", sorted(tics))]] if tics else forward
    edges, ambiguous = [], set()
    for path, names in routes:
        links = pq.read_table(path, columns=names, filters=filters).to_pylist()
        edges.append([(row["dr3_source_id"], row["tic_id"]) for row in links if row["tic_id"] is not None])
        ambiguous.update(row["dr3_source_id"] for row in links if row.get("ambiguous") is True)
    return t.read_crosswalk(neighbours, *edges, ambiguous_dr3=ambiguous)


def prepare(store, prefix, scratch, plan, plan_pin, shard):
    match.require_approved(config.ARCHIVAL_RULE, "TESS")
    if plan.get("version") != INPUT_VERSION or plan.get("shard_count") != shard.count:
        raise ValueError("Invalid TESS plan version or shard count")
    inputs = {k: plan[k] for k in ("events", "gaia_fields", "gaia_fields_receipt", "dr4_dr3", "tic_dr3")}
    if "manifest_tics" in plan:
        inputs["manifest_tics"] = plan["manifest_tics"]
    paths = {k: load(store, spec, scratch, k) for k, spec in inputs.items()}
    targets = run.select_targets(pq.read_table(paths["events"]), shard)
    ids = {tgt.source_id for tgt in targets}
    fields = catalogue_fields(paths["gaia_fields"], paths["gaia_fields_receipt"], ids)
    for target in targets:
        cone = fields.get(target.source_id)
        if cone and target.ra is not None and (target.ra, target.dec) != (cone.target["ra"], cone.target["dec"]):
            raise ValueError("Event coordinates disagree with staged GaiaSource centre")
    mapping = identity_map(paths["dr4_dr3"], paths["tic_dr3"], ids, manifest_tics=paths.get("manifest_tics")) if ids else {}
    cells = defaultdict(lambda: defaultdict(list))
    for target in targets:
        if target.ra is not None:
            cells[ix.field(*_catalogue_position(target, fields.get(target.source_id)))][target.source_id].append(target)
    tables, times, coverage, diagnostics = [], [], {}, defaultdict(list)
    origins, used, seen_partitions = {}, {}, set()
    for part in plan["partitions"]:
        sector, x, y = part["sector"], part["ra_floor"], part["dec_floor"]
        key = (sector, x, y)
        if (any(type(v) is not int for v in key) or not (sector > 0 and 0 <= x < 360 and -90 <= y < 90)
                or key in seen_partitions):
            raise ValueError("Invalid or repeated TESS plan sector/field")
        seen_partitions.add(key)
        if (x, y) not in cells:
            continue
        wanted = cells[x, y]
        ids = {(p, oid): sid for sid in wanted for p, oid in mapping.get(sid, {}).items() if oid is not None}
        if not ids:
            continue
        index = load(store, part["inventory"], scratch, "tess-inventory.json")
        used[f"s{sector:04d}-{x}-{y}"] = part["inventory"]
        controls, target_curves = defaultdict(list), []
        order = sorted(partition_rows(read_json(index), sector, x, y),
                       key=lambda pair: (t.PRODUCTS.index(pair[0].product), pair[0].key))
        target_products = {asset.product for asset, _ in order if (asset.product, asset.object_id) in ids}
        for asset, row in order:
            sid = ids.get((asset.product, asset.object_id))
            if sid is None and (row.get("nonvariable") is not True or asset.product not in target_products):
                continue
            raw, record = mirror_curve(store, scratch, row, asset)
            origins[asset.key] = record
            table, clocks, info = t.normalize(raw, asset, sid or 1, provenance(record, mirror=True))
            if sid is not None:
                target_curves.append((sid, table, info))
                tables.append(table)
                times.extend(clocks)
            else:
                for cmp in comparator(table, info, vetted=True):
                    controls[cmp["data_release"], cmp["field_id"], cmp["photometry_id"]].append(cmp)
        for sid, table, info in target_curves:
            points_by_key = {k[:4]: pts for k, pts in match.series(table.to_pylist())}
            scoreable = [item for item in info if item["product"] != "qlp" or item["photometry_id"] == "SAP_FLUX"]
            for item in info:
                k = tuple(item[k] for k in ("data_release", "field_id", "photometry_id"))
                cone = fields.get(sid)
                for target in wanted[sid]:
                    g = cone.target["phot_g_mean_mag"] if cone else None
                    row = t.evidence(target, points_by_key.get((k[0], k[1], t.BAND, k[2]), ()),
                                     item, cone, controls[k], gaia_g=g if s.finite(g) else None)
                    diagnostics[target.source_id, target.event_id].append(row)
                    # Preserve rejected measurements and diagnostics, but an
                    # extraction without an error model adds no scoring window.
                    if item in scoreable and item["start_gaia"] is not None and item["flux_error_basis"] is not None:
                        coverage[sid, *k] = t.coverage_row(sid, item, row["comparison_median_fractional_scatter"])
            # Keep the delivered interval in the inventory even if no extraction
            # can be scored. The normalized rows are retained but all rejected.
            item = info[0]  # All extractions share the file's nominal window.
            if item["start_gaia"] is not None and all(x["flux_error_basis"] is None for x in scoreable):
                coverage[sid, item["data_release"], item["field_id"], None] = dict(
                    t.coverage_row(sid, item, None), photometry_id=None, flux_deblended=None)
    # Explicit no means a pinned WCS check, never a catalogue non-match.
    misses = {}
    if "footprint" in plan:
        inputs["footprint"] = plan["footprint"]
        path = load(store, plan["footprint"], scratch, "tess-wcs.parquet")
        for row in pq.read_table(path).to_pylist():
            if row["inside_footprint"] not in ("yes", "no", "unknown") or row["source_id"] in misses:
                raise ValueError("Invalid or duplicate TESS footprint assessment")
            misses[s.source_id(row["source_id"])] = row["inside_footprint"]
    diag_rows = []
    for tgt in targets:
        series = diagnostics[tgt.source_id, tgt.event_id]
        tag = misses.get(tgt.source_id, "unknown")
        if tag == "no" and series:
            raise ValueError("TESS WCS miss conflicts with a delivered product")
        if tag == "no":
            coverage[tgt.source_id, None, None, None] = dict(source_id=tgt.source_id)
        cone = fields.get(tgt.source_id)
        gaia_g = cone.target["phot_g_mean_mag"] if cone else None
        gaia_g = gaia_g if s.finite(gaia_g) else None
        footprint = "yes" if series else tag
        diag_rows.append(dict(source_id=tgt.source_id, event_id=tgt.event_id, band=t.BAND,
                              inside_footprint=footprint, identity_status=t.identity_status(mapping.get(tgt.source_id)),
                              gaia_g=gaia_g, gaia_g_note=("faint Gaia G range; no TESS sensitivity inferred"
                                                         if gaia_g is not None and gaia_g >= 16 else None),
                              n_good_by_series=[r["n_good"] for r in series],
                              no_product_within_1d=None if series else
                              [dict(mark_gaia=mark, n_good_within_1d=0 if tag == "no" else None)
                               for mark in tgt.marked_times_gaia],
                              no_product_reason=None if series else "no proven light curve in the frozen inventory",
                              disposition=t.disposition(footprint), series=series))
    with fetch_routed.private_workspace(base=scratch, prefix="tess-publish-") as work:
        output = Path(work)
        pq.write_table(pa.concat_tables(tables) if tables else s.light_curve(()), output / "curves.parquet")
        pq.write_table(pa.Table.from_pylist(list(coverage.values()), schema=s.COVERAGE), output / "coverage.parquet")
        pq.write_table(pa.Table.from_pylist(times, schema=TIME_SCHEMA), output / "times.parquet")
        (output / "sensitivity.json").write_bytes(json_bytes(diag_rows))
        return publish(store, f"{prefix}/shards/{shard.index:05d}-of-{shard.count:05d}", output,
                       ["curves.parquet", "coverage.parquet", "times.parquet", "sensitivity.json"],
                       dict(inputs, partitions=used, plan=plan_pin), list(origins.values()),
                       dict(mode="TESS_SNAPSHOT_SHARD", code_sha=os.environ.get("WORK_CODE_SHA"),
                            shard_index=shard.index, shard_count=shard.count), attempt=uuid4().hex)


def assemble(store, prefix, scratch, plan):
    """Translate complete TESS shard receipts into the core manifest contract."""
    match.require_approved(config.ARCHIVAL_RULE, "TESS")
    receipts = plan["receipts"]
    if plan.get("version") != INPUT_VERSION or not isinstance(receipts, list) or not receipts:
        raise ValueError("A pinned nonempty TESS receipt list is required")
    core, identity = {}, None
    coverages, curves = [], []
    for index, pin_spec in enumerate(receipts):
        root = f"{prefix}/shards/{index:05d}-of-{len(receipts):05d}"
        if pin_spec["uri"] != f"{root}/complete.json":
            raise ValueError("TESS staging receipt URI does not match the shard")
        receipt = read_json(load(store, pin_spec, scratch, "stage-receipt.json"))
        payload = attempt_prefix(root, receipt["attempt"]) if "attempt" in receipt else root
        if receipt.get("status") != "COMPLETE" or receipt["manifest"]["uri"] != f"{payload}/manifest.json":
            raise ValueError("Incomplete or foreign TESS staging receipt")
        manifest = read_json(load(store, receipt["manifest"], scratch, "stage-manifest.json"))
        inputs = manifest["inputs"]
        this_identity = (manifest["code_sha"], inputs["plan"])
        if (manifest.get("version") != INPUT_VERSION or manifest["mode"] != "TESS_SNAPSHOT_SHARD"
                or manifest["shard_index"] != index or manifest["shard_count"] != len(receipts)
                or (identity is not None and identity != this_identity)):
            raise ValueError("TESS staging manifests disagree on shard, plan or code")
        identity = this_identity
        for key in ("events", "gaia_fields", "gaia_fields_receipt"):
            Asset.parse(inputs[key])
            if core.setdefault(key, inputs[key]) != inputs[key]:
                raise ValueError("TESS staging manifests disagree on Gaia inputs")
        for filename in ("coverage.parquet", "curves.parquet", "sensitivity.json", "times.parquet"):
            spec = dict(manifest["objects"][filename])
            spec.pop("bytes")
            asset = Asset.parse(spec)
            if asset.uri != f"{payload}/{filename}":
                raise ValueError("Foreign TESS staging payload")
            if filename == "coverage.parquet":
                path = load(store, spec, scratch, "stage-coverage.parquet")
                table = s.checked_coverage(pq.read_table(path), legacy_missing=("saturated", "crowdsap"))
                shard = run.Shard(index, len(receipts))
                if not all(shard.includes(sid) for sid in set(table["source_id"].to_pylist())):
                    raise ValueError("TESS coverage contains a source from another shard")
                coverages.append(table)
            elif filename == "curves.parquet":
                curves.append(spec)
    with fetch_routed.private_workspace(base=scratch, prefix="tess-publish-") as work:
        output = Path(work)
        combined = output / "coverage.parquet"
        pq.write_table(pa.concat_tables(coverages), combined)
        now = datetime.now(timezone.utc).isoformat()
        coverage = dict(uri=f"{prefix}/snapshot/coverage.parquet", sha256=sha(combined), retrieved_utc=now)
        core.update(version=1, shard_count=len(receipts), surveys={t.SURVEY: dict(coverage=coverage, curves=curves)})
        (output / "snapshot.json").write_bytes(json_bytes(core))
        return publish(store, f"{prefix}/snapshot", output, ["coverage.parquet", "snapshot.json"], plan, [],
                       dict(mode="TESS_CORE_INPUT", code_sha=os.environ.get("WORK_CODE_SHA")), now=now)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("pilot", "prepare", "assemble"))
    parser.add_argument("--release", required=True, help="unique immutable snapshot label")
    parser.add_argument("--plan")
    parser.add_argument("--sha256")
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", args.release):
        parser.error("invalid release label")
    if bool(args.plan) != bool(args.sha256) or (args.mode != "pilot" and not args.plan):
        parser.error("prepare and assemble require --plan and --sha256")
    try:
        if args.mode != "pilot":
            match.require_approved(config.ARCHIVAL_RULE, "TESS")
        with fetch_routed.private_workspace(prefix="tess-") as directory:
            scratch = Path(directory)
            store = Store()
            plan = {}
            descriptor = None
            if args.plan:
                descriptor = dict(uri=uri(args.plan), sha256=pin(args.sha256))
                plan = read_json(stage(store, descriptor["uri"], descriptor["sha256"], scratch / "plan.json"))
            if args.mode == "pilot":
                if not isinstance(plan, dict) or set(plan) - {label for label, *_ in ix.PILOT_FIELDS}:
                    raise ValueError("Pilot plan must be an object with only the fixed public field labels")
                pilot(store, BASE + args.release, scratch, mirror=plan)
            elif args.mode == "prepare":
                prepare(store, BASE + args.release, scratch, plan, descriptor, run.Shard.from_env())
            else:
                assemble(store, BASE + args.release, scratch, plan)
    except Exception as exc:
        # Source filenames and paths can appear in lower-level exception strings.
        # Startup logs stay private, but do not print IDs/URLs even there.
        reason = re.sub(r"(?:https?://|gs://)\S+|\b[0-9]{7,}\b", "[redacted]", str(exc))
        print(f"TESS {args.mode} failed ({type(exc).__name__}) {reason.splitlines()[0][:240] if reason else ''}",
              file=sys.stderr)
        return 1
    return 0
