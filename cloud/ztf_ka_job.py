"""Plan or stage complete ZTF DR24 HATS files and project screened KA controls."""

if __name__ == "__main__":
    from cloud.ztf_ka_job import main

    raise SystemExit(main())

import argparse
import base64
from collections import Counter, defaultdict
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Context, ROUND_HALF_EVEN
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
from types import SimpleNamespace
from uuid import uuid4

from astropy import units as u
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from scipy.spatial import cKDTree

from cat1.archival import blend, schema as s
from cat1 import fetch_routed, healpix_cone as hpc
from cat1.archival.adapters import ztf, ztf_hats as hats
from cat1.artefact_tests import checked_regular_file
from cat1.calibration.scope import in_design_range, require_g_edges, stamp_g_edges
from cat1.calibration import extinction, inputs, literature_truth, plan
from cat1.fetch_esa_full import CloudStore, verify_object
from cloud import launch
from cloud.calibration_inputs_job import (Bucket, DISK_MARGIN, REQUEST_LIMIT, RUN_LABEL,
                                          create_phase_instances, local_read, read_json_record)
from cloud.shards import attempt_prefix, json_bytes
from cloud.ztf_job import same_projection, vectors
from tools import build_calibration_inputs as build


ROOT = "v1_release/archival/ztf/dr24"
REQUESTS = "v1_release/inputs/ztf_ka_requests/"
# PROPOSED default machine, colocated zone, scratch disk GB and VM lifetime.
MACHINE, ZONE, DISK_GB, DEADLINE = "n2-standard-8", "europe-west3-a", 100, "120m"
PROPOSED = f"PROPOSED ({extinction.PROPOSED})"
KA_RULE_APPROVAL = dict(
    status="OWNER-APPROVED 2026-12-06",
    source="research/owner_answer_20261206_calib_3a3b.txt",
    source_sha256="4eee7348ea843be95c151fb8b03c63bbf57b12cf76e8dba1ab2908b865b88965",
)
PREVIEW_COUNTS = (25, 50, 75, 100)
# PROPOSED one in-flight public object per VM.
PUBLIC_CONCURRENCY = 1
DRAW_RULE = dict(seed_approval=KA_RULE_APPROVAL, ranking_status=PROPOSED,
                 seed="SHA-256 of canonical dated approval JSON including owner-chosen fresh randomness",
                 ranking="SHA-256 of seed:order:pixel, then increasing order and pixel")
# PROPOSED encoding for independently chosen owner randomness.
OWNER_RANDOM = re.compile(r"(?:[0-9]{16,}|[0-9a-f]{64})")
# PROPOSED fast/slow rates in bytes/s, per-object seconds, and startup/compute/output seconds.
THROUGHPUT, FIXED_SECONDS = ((120e6, 50e6, .5), (30e6, 10e6, 3)), 900
# PROPOSED closed-boundary resolution. Approval 3a covers the pad only.
FOOTPRINT_ARCSEC, FOOTPRINT_PAD_ARCSEC = 0.01, 35
FOOTPRINT_OBJECT = ("v1_release/archival/kepler_fov/mast_ffi_footprints_20200917/"
                    "morc_2_ra_dec_4_seasons.txt")
FOOTPRINT_BYTES = 95_055
FOOTPRINT_SHA256 = "a30cde059a037b542c08c41e638d1ff8c5705caec804eccc78794c49b8b80829"
FOOTPRINT_SOURCE = dict(document="Kepler Science Office, Jeffrey Van Cleve and Steve Bryson, 2009-07-08",
                        uri="https://archive.stsci.edu/missions/kepler/ffi_footprints/morc_2_ra_dec_4_seasons.txt",
                        bytes=FOOTPRINT_BYTES, sha256=FOOTPRINT_SHA256,
                        md5="8564e88de78ee53e41e13b09ce9aa0b4")
FOOTPRINT_DEFINITION = dict(status=PROPOSED, boundary_resolution_arcsec=FOOTPRINT_ARCSEC,
                            pad_arcsec=FOOTPRINT_PAD_ARCSEC, pad_approval=KA_RULE_APPROVAL,
                            rule="Union of all four seasons of ICRS science-channel polygons with short "
                                 "great-circle edges and a spherical buffer for the five-pixel inset. "
                                 "Include boundary contacts and conservatively retain unresolved HATS cells.")
# PROPOSED operational Parquet batch size, not a calibration threshold.
MERGE_ROW_GROUP_ROWS = 65_536
FLOOR_RULE = dict(status=PROPOSED,
                  pool="Crosswalk-screened quiet primary ZTF objects in the same HATS cell, field, "
                       "quadrant, band and magnitude neighbourhood.",
                  screening="Peers may have a Gaia counterpart. Exclude native objects linked to the candidates, "
                            "campaign or KA pool and count potential peers with a geometry hit without using them "
                            "as peers. Do not project candidate- or campaign-linked KA epochs.",
                  missing="A comparison floor that cannot be established makes the series NOT_TESTABLE.")
LOGS = f"{inputs.BUCKET}/v1_release/runs/ztf-ka"
METADATA = {"collection.properties", f"{hats.PRIMARY}/schema.txt",
            *(f"{member}/{name}" for member in (hats.PRIMARY, hats.MARGIN)
              for name in ("hats.properties", "partition_info.csv", "md5sums.txt"))}
FIELD_PREFIXES = ("v1_release/esa_full/GaiaSource/", "v1_release/inputs/")
ROLES = {"build_report": (build.ROOT + "/",), "sources": (build.ROOT + "/",),
         "literature": (build.ROOT + "/",),
         "pool": build.ROLE_PREFIX["pool"], "candidates": build.ROLE_PREFIX["candidates"],
         "campaign": (build.CAMPAIGN,), "fields": FIELD_PREFIXES, "field_receipt": FIELD_PREFIXES}
OPTIONAL_ROLES = {"kepler_footprint": (FOOTPRINT_OBJECT,),
                  "comparison_crosswalk": (f"{ROOT}/",),
                  "bad_nights": (f"{ROOT}/", "v1_release/inputs/")}
PIN_FIELDS = {"object", "generation", "bytes", "sha256"}
# Use all ZTF filters with the PROPOSED Eq. 9 pivot proxies.
SUPPORTED_BANDS = ("g", "r", "i")


def native_cell(path):
    if not isinstance(path, str):
        raise ValueError("Invalid native ZTF path")
    member, sep, leaf = path.partition("/")
    match = hats.PART_PATH.fullmatch(leaf)
    if not sep or member not in (hats.PRIMARY, hats.MARGIN) or match is None:
        raise ValueError(f"Not a complete ZTF DR24 partition: {path}")
    order, directory, pixel = map(int, match.groups())
    if not 0 <= order <= 7 or not 0 <= pixel < 12 * 4**order or directory != pixel // 10000 * 10000:
        raise ValueError(f"Invalid ZTF DR24 partition path: {path}")
    return order, pixel


def checked_pin(value, label):
    if not isinstance(value, dict) or set(value) != PIN_FIELDS:
        raise ValueError(f"Invalid {label} pin (object, generation, size and SHA-256 required)")
    return build.Pin(**value)


def footprint_definition(pin):
    return dict(FOOTPRINT_DEFINITION, asset_sha256=pin.sha256)


def footprint_missing():
    return dict(status="MISSING", definition=FOOTPRINT_DEFINITION, required_source=FOOTPRINT_SOURCE,
                kepler_cells=None)


def utc_time(value):
    if not isinstance(value, str):
        raise ValueError("A dated approval and input package require ISO UTC timestamps")
    result = datetime.fromisoformat(value)
    if result.utcoffset() != timezone.utc.utcoffset(None):
        raise ValueError("A dated approval and input package require ISO UTC timestamps")
    return result


def eligible_checksum(eligible):
    return inputs.ka_cells_sha256([list(cell) for cell in sorted(eligible)])


def canonical_utc(value, precision):
    return utc_time(value).isoformat(timespec=precision).replace("+00:00", "Z")


def canonical_json(record):
    return json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def approval_record(spec):
    """Require one encoding of the owner's exact statement and independently chosen randomness."""
    approval, area = spec["owner_approval"], spec["area"]
    if (not isinstance(approval, dict) or set(approval) != {"record", "sha256"}
            or not isinstance(approval["record"], str) or not isinstance(area, dict)):
        raise ValueError("A dated owner approval record for this exact draw is required")
    raw = approval["record"].encode("utf-8")
    if approval["sha256"] != hashlib.sha256(raw).hexdigest():
        raise ValueError("Owner approval record SHA-256 mismatch")
    record = plan.json_object(raw)
    if (set(record) != {"approved_utc", "input_package_utc", "input_package_sha256", "tess_cells",
                       "eligible_cells_sha256", "kepler_footprint_sha256", "draw_rule", "kepler_definition",
                       "owner_random"}
            or type(record["tess_cells"]) is not int or record["tess_cells"] != area["tess_cells"]
            or not isinstance(record["eligible_cells_sha256"], str)
            or not plan.SHA256.fullmatch(record["eligible_cells_sha256"])
            or record["input_package_sha256"] != spec["inputs"]["build_report"].sha256
            or record["kepler_footprint_sha256"] != spec["inputs"]["kepler_footprint"].sha256
            or record["draw_rule"] != DRAW_RULE
            or canonical_json(record["kepler_definition"]) != canonical_json(
                footprint_definition(spec["inputs"]["kepler_footprint"]))):
        raise ValueError("Owner approval does not bind N, the eligible set, package, Kepler footprint and rule")
    if not isinstance(record["owner_random"], str) or not OWNER_RANDOM.fullmatch(record["owner_random"]):
        raise ValueError("Owner approval requires owner_random as at least 16 decimal digits or 64 lowercase hex characters")
    if (approval["record"] != canonical_json(record)
            or record["approved_utc"] != canonical_utc(record["approved_utc"], "seconds")
            or record["input_package_utc"] != canonical_utc(record["input_package_utc"], "microseconds")):
        raise ValueError("Owner approval record is not in canonical compact JSON and ISO UTC format")
    if utc_time(record["approved_utc"]) <= utc_time(record["input_package_utc"]):
        raise ValueError("Owner approval must follow the input package")
    return record


def check_approval_package(spec, read):
    record = approval_record(spec)
    with read(spec["inputs"]["build_report"]) as path:
        report = plan.json_object(path.read_bytes())
    require_g_edges(report)
    if utc_time(report.get("written_utc")) != utc_time(record["input_package_utc"]):
        raise ValueError("Owner approval input package timestamp differs from the pinned report")


def request(raw):
    if len(raw) > REQUEST_LIMIT:
        raise ValueError("ZTF KA request exceeds the launcher request size limit")
    spec = plan.json_object(raw)
    if (set(spec) != {"version", "release", "owner_approval", "inputs", "objects", "area", "max_public_bytes", "quality_mask"}
            or type(spec["version"]) is not int or spec["version"] != 3 or spec["release"] != "dr24"):
        raise ValueError("Expected a ZTF KA DR24 request, version 3")
    approval = spec["owner_approval"]
    pins = spec["inputs"]
    if not isinstance(pins, dict) or not set(ROLES) <= pins.keys() <= set(ROLES) | set(OPTIONAL_ROLES):
        raise ValueError("Missing or unexpected control lineage inputs")
    for role, value in pins.items():
        pins[role] = pin = checked_pin(value, role)
        if not pin.object.startswith((ROLES | OPTIONAL_ROLES)[role]) or (
                role == "campaign" and pin.object != build.CAMPAIGN):
            raise ValueError(f"Unexpected bucket path for {role}")
    folder = pins["build_report"].object.rsplit("/", 1)[0]
    if (not pins["build_report"].object.endswith(("/" + build.REPORT, "/" + build.META_REPORT))
            or any(pins[role].object != f"{folder}/{role}.parquet" for role in ("sources", "literature"))):
        raise ValueError("Use a builder report and its own screened sources and literature projections")
    if "kepler_footprint" in pins:
        pin = pins["kepler_footprint"]
        if (pin.object, pin.bytes, pin.sha256) != (FOOTPRINT_OBJECT, FOOTPRINT_BYTES, FOOTPRINT_SHA256):
            raise ValueError("Use the official pinned Kepler footprint object, byte size and SHA-256")
    quality = pins.get("bad_nights")
    if spec["quality_mask"] != (ztf.NO_BAD_NIGHTS if quality is None else quality.sha256):
        raise ValueError("ZTF KA requires a matching bad-nights pin or explicit NO_MASK")
    area = spec["area"]
    if area is not None:
        if (not isinstance(area, dict) or set(area) not in (
                {"tess_cells", "kepler_definition"},
                {"tess_cells", "kepler_definition", "seed", "cells", "cells_sha256"})
                or type(area["tess_cells"]) is not int or area["tess_cells"] < 1):
            raise ValueError("Invalid reviewed KA cell count or draw")
        if ("kepler_footprint" not in pins or canonical_json(area["kepler_definition"]) != canonical_json(
                footprint_definition(pins["kepler_footprint"]))):
            raise ValueError("The reviewed KA area must bind the PROPOSED definition and pinned Kepler footprint")
        approval_record(spec)
        if "cells" in area:
            if area["seed"] != approval["sha256"]:
                raise ValueError("KA selection seed must be the approved record SHA-256")
            inputs.ka_cell_scope(area["cells"], area["cells_sha256"])
    elif approval is not None:
        raise ValueError("Owner approval requires an exact proposed N and Kepler definition")
    objects = spec["objects"]
    if (not isinstance(objects, dict) or not METADATA < objects.keys()
            or any(not isinstance(obj, dict) or set(obj) != {"bytes", "md5"}
                   or type(obj["bytes"]) is not int or obj["bytes"] <= 0
                   or not isinstance(obj["md5"], str) or not inputs.MD5.fullmatch(obj["md5"])
                   for obj in objects.values())):
        raise ValueError("Expected the complete metadata and partition byte/MD5 inventory")
    for path in objects.keys() - METADATA:
        native_cell(path)
    if type(spec["max_public_bytes"]) is not int or not 0 <= spec["max_public_bytes"] <= sum(
            obj["bytes"] for obj in objects.values()):
        raise ValueError("Invalid maximum public transfer bytes")
    return spec


def scope(paths, pins, *, expected=build.EXPECTED):
    """Use exactly the builder's exclusion-screened GaiaSource projection."""
    report = plan.json_object(paths["build_report"].read_bytes())
    require_g_edges(report)
    if pins["build_report"].object.endswith("/" + build.META_REPORT) and report.get("status") != build.META_HANDOFF_STATUS:
        raise ValueError("Meta-handoff report must have META_HANDOFF status")
    if report.get("plan_sha256") != plan.read_plan().sha256:
        raise ValueError("Control scope does not use the frozen calibration plan")
    for role in ("sources", "literature"):
        record = report.get("files", {}).get(f"{role}.parquet", {})
        if any(record.get(key) != getattr(pins[role], key) for key in ("bytes", "generation", "sha256")):
            raise ValueError(f"Staged {role} does not match the builder's output receipt")
    parents = report.get("upstream_reads", {})
    if any(parents.get(pins[role].object) != pins[role].parent() for role in ("pool", "candidates", "campaign")):
        raise ValueError("Screening roster pins differ from the calibration input builder")
    ids, excluded, _ = build.exclusions(paths["candidates"], paths["campaign"], paths["pool"], expected)
    listed = set(inputs.unique(inputs.rows(paths["sources"], ("source_id",))))
    if not 0 < len(ids) <= build.POOL_LIMIT or not listed <= ids:
        raise ValueError("Invalid or excluded ID in builder's screened source projection")
    sources = inputs.unique(inputs.rows(paths["sources"], inputs.SOURCE, ids=listed))
    return sources, excluded, ids | excluded


def control_fields(path, receipt_path, sources, excluded, source_sha256):
    with pq.ParquetFile(path) as raw:
        receipt = plan.json_object(receipt_path.read_bytes())
        radius = receipt.get("radius_arcsec")
        if (receipt.get("status") != "COMPLETE" or receipt.get("field_sha256") != inputs.digest(path)
                or receipt.get("target_sha256") != source_sha256
                or type(receipt.get("rows")) is not int or receipt["rows"] != raw.metadata.num_rows
                or not s.positive(radius)):
            raise ValueError("Invalid complete GaiaSource cone receipt")
    needed = tuple(name for name in inputs.ARCHIVE_FIELD if name != "radius_arcsec")
    # Inspect only IDs in excluded/contaminated cones, not their positions or photometry.
    table = build.project(path, needed, ids=set(sources), key="target_source_id", excluded=excluded)
    groups = defaultdict(dict)
    for row in table.to_pylist():
        target, star = (inputs.checked_id(row[name]) for name in ("target_source_id", "source_id"))
        if star in groups[target]:
            raise ValueError("Duplicate GaiaSource cone member")
        groups[target][star] = row
    fields, positions = {}, {}
    for sid, members in groups.items():
        center = members.get(sid)
        keys = set(inputs.SOURCE) - {"phot_variable_flag"}
        if center is None or any(not same_projection(center[name], sources[sid][name]) for name in keys):
            raise ValueError("GaiaSource cone center differs from the builder's screened control")
        field = blend.Field(center, tuple(row for nid, row in members.items() if nid != sid), radius)
        pos = ztf.Position.from_field(SimpleNamespace(source_id=sid, ra=center["ra"], dec=center["dec"]), field)
        if not pos.uncertain:
            fields[sid] = field
            positions[sid] = pos
    return fields, positions


def planned_cells(inventory, positions, fields):
    """Cover both the full Gaia cone and the propagated DR24 association cone."""
    cells = defaultdict(list)
    declared = set(inventory.counts) | set(inventory.parts[hats.MARGIN])
    orders = sorted({order for order, _ in declared})
    for sid, pos in sorted(positions.items()):
        target = fields[sid].target
        radius = fields[sid].radius_arcsec
        needed = inventory.plan(pos.ra, pos.dec, ztf.MATCH_RADIUS)
        needed.update((order, int(pixel)) for order in orders for pixel in hpc.cone_pixels(
            float(target["ra"]), float(target["dec"]), float(radius), order) if (order, int(pixel)) in declared)
        for cell in sorted(needed):
            cells[cell].append(pos)
    return cells


def home_cell(inventory, ra, dec):
    if s.position(ra, dec):
        for order in inventory.orders:
            cell = order, int(hats.hp(order).lonlat_to_healpix(ra * u.deg, dec * u.deg))
            if cell in inventory.counts:
                return cell
    return None


SCIENCE_MODULES = set(range(1, 26)) - {1, 5, 21, 25}
CORNERS = ((25, 17), (25, 1106), (1038, 1106), (1038, 17))
CENTRE = (535, 550)
SEASONS = ("Spring", "Summer", "Fall", "Winter")


def parse_footprint(raw):
    """Validate the native MORC table and return cyclic corners for all seasons."""
    lines = raw.decode("ascii").splitlines()
    if (len(lines) != 424
            or lines[0].strip() != "MORC to RA, DEC conversion for the 4 Seasons of Kepler"
            or lines[1].strip() != "Jeffrey Van Cleve & Steve Bryson, Kepler Science Office"
            or lines[2].split() != ["07/08/09", *SEASONS, "Spring,", "again"]
            or lines[3].split() != ["mod", "out", "row", "column", *(["RA", "DEC"] * 5)]):
        raise ValueError("Invalid Kepler MORC headers or data row count")
    entries = defaultdict(dict)
    for line in lines[4:]:
        data = tuple(map(float, line.split()))
        if (len(data) != 14 or not all(math.isfinite(x) for x in data)
                or not all(x.is_integer() for x in data[:4])):
            raise ValueError("Invalid Kepler MORC column count, label or nonfinite coordinate")
        mod, out, row, col = map(int, data[:4])
        points = tuple(zip(data[4::2], data[5::2], strict=True))
        key, point = (mod, out), (row, col)
        if (mod not in SCIENCE_MODULES or not 1 <= out <= 4 or point not in (*CORNERS, CENTRE)
                or point in entries[key] or not all(s.position(*p) for p in points)):
            raise ValueError("Invalid or duplicate Kepler MORC channel, point or coordinate")
        entries[key][point] = points[:len(SEASONS)]  # Ignore the repeated Spring for geometry.
    if len(entries) != 84 or any(len(points) != 5 for points in entries.values()):
        raise ValueError("Incomplete Kepler MORC science-channel grid")
    return [[points[corner][season] for corner in CORNERS]
            for _, points in sorted(entries.items()) for season in range(len(SEASONS))]


def read_footprint(path):
    """Read exactly the official staged asset, without accepting transcriptions."""
    with path.open("rb") as stream:
        raw = stream.read(FOOTPRINT_BYTES + 1)
    if len(raw) != FOOTPRINT_BYTES or hashlib.sha256(raw).hexdigest() != FOOTPRINT_SHA256:
        raise ValueError("Kepler footprint byte size or SHA-256 differs from the official pin")
    return FOOTPRINT_SOURCE, [spherical_polygon(corners) for corners in parse_footprint(raw)]


def spherical_polygon(corners):
    roundoff = 32 * np.finfo(float).eps
    vertices = vectors(*zip(*corners, strict=True))
    following = np.roll(vertices, -1, axis=0)
    normals = np.cross(vertices, following)
    lengths = np.linalg.norm(normals, axis=1)
    centre = np.sum(vertices, axis=0)
    if np.any(lengths <= roundoff) or np.any(vertices @ centre <= 0):
        raise ValueError("Degenerate Kepler science CCD polygon")
    normals /= lengths[:, None]
    if np.all(normals @ centre < 0):
        normals = -normals
    dots = normals @ vertices.T
    # Endpoints lie on their own edge and close corners amplify their floating point roundoff.
    off_edge = dots[np.arange(4)[:, None], (np.arange(4)[:, None] + [2, 3]) % 4]
    if np.any(normals @ centre <= roundoff) or np.any(off_edge <= roundoff):
        raise ValueError("Kepler CCD corners must define a convex polygon in boundary order")
    return vertices, normals


def kepler_cells(inventory, polygons):
    """Intersect true HEALPix cells with the spherical buffer of the science polygons.

    A cell either has its centre inside the original polygon or intersects the
    spherical buffer of an edge or corner. Cover each edge with recursively tighter
    HEALPix cone searches, retaining unresolved contacts at the stated resolution.
    """
    result = set()
    resolution = math.radians(FOOTPRINT_ARCSEC / 3600)
    pad = math.radians(FOOTPRINT_PAD_ARCSEC / 3600)
    declared = defaultdict(set)
    for order, pixel in inventory.counts:
        declared[order].add(pixel)
    for order, pixels in sorted(declared.items()):
        hp = hats.hp(order)

        def cone(centre, radius):
            ra, dec = ztf.coords(centre)
            return hpc.cone_pixels_rad(float(ra), float(dec), float(radius), order)

        for vertices, normals in polygons:
            centre = np.sum(vertices, axis=0)
            centre /= np.linalg.norm(centre)
            radius = max(math.atan2(np.linalg.norm(np.cross(centre, v)), centre @ v) for v in vertices)
            nearby = sorted(pixels.intersection(map(int, cone(centre, radius + pad + resolution))))
            if not nearby:
                continue
            centres = np.column_stack(hp.healpix_to_xyz(nearby))
            result.update((order, pixel) for pixel, inside in zip(
                nearby, np.all(centres @ normals.T >= 0, axis=1), strict=True) if inside)
            pending = list(zip(vertices, np.roll(vertices, -1, axis=0), strict=True))
            while pending:
                a, b = pending.pop()
                midpoint = a + b
                midpoint /= np.linalg.norm(midpoint)
                half = math.atan2(np.linalg.norm(np.cross(a, b)), a @ b) / 2
                hits = cone(midpoint, half + pad + resolution / 4)
                relevant = {(order, int(pixel)) for pixel in hits if pixel in pixels} - result
                if not relevant:
                    continue
                if len(hits) == 1 or half <= resolution / 4:
                    result.update(relevant)
                else:
                    # Cells meeting the midpoint buffer already intersect the padded edge.
                    result.update((order, int(pixel)) for pixel in cone(midpoint, pad) if pixel in pixels)
                    if relevant - result:
                        pending.extend(((a, midpoint), (midpoint, b)))
    return result


def area_catalogue(inventory, kepler, truth, sources, fields, positions):
    """Collect eligible TESS EB cells outside the Kepler footprint.

    Bundle truth rows are pre-gated by merge_ztf_width_truth; a ZTF width row whose
    GaiaSource phot_g_mean_mag is missing, NaN, or outside calibrated Gaia G bins 1 to 4
    fails closed with ValueError naming the reason.
    """
    if not kepler:
        raise ValueError("No published Kepler footprint polygons overlap the ZTF HATS inventory")
    tess, suitable = set(), Counter()
    for sid, row in truth.items():
        star = sources.get(sid)
        g_mag = None if star is None else star["phot_g_mean_mag"]
        try:
            meta, has_window = literature_truth.literature_window_policy(row, g_mag=g_mag)
        except ValueError as exc:
            if (row.get("reference") == literature_truth.ZTF_WIDTH_REFERENCE
                    and g_mag is not None and not in_design_range(g_mag)):
                reason = "non-finite (NaN/inf)" if not inputs.finite(g_mag) else "outside calibrated Gaia G bins (10, 17]"
                raise ValueError(
                    f"Fail-closed stop for pre-gated ZTF width row source_id={sid}: "
                    f"GaiaSource phot_g_mean_mag={g_mag!r} is {reason} "
                    f"(bundle rows are pre-gated by merge_ztf_width_truth): {exc}"
                ) from exc
            raise
        if not has_window:
            continue
        star = sources[sid]
        if not in_design_range(star["phot_g_mean_mag"]):
            continue
        if not s.position(star["ra"], star["dec"]):
            raise ValueError("A staged truth star has no valid GaiaSource position")
        cell = home_cell(inventory, star["ra"], star["dec"])
        if cell is not None and meta["truth_catalogue"] == "tess":
            tess.add(cell)
            if sid in fields:
                suitable[cell] += 1
    return kepler, tess - kepler, suitable


def cell_draw(kepler, eligible, spec):
    record = approval_record(spec)
    if record["eligible_cells_sha256"] != eligible_checksum(eligible):
        raise ValueError("Owner approval does not match the independently computed eligible cell set")
    n, seed = record["tess_cells"], spec["owner_approval"]["sha256"]
    if n > len(eligible):
        raise ValueError("Approved N exceeds the number of eligible TESS EB HATS cells")

    def rank(cell):
        return hashlib.sha256(f"{seed}:{cell[0]}:{cell[1]}".encode("ascii")).digest(), cell

    cells = [list(pair) for pair in sorted(kepler | set(sorted(eligible, key=rank)[:n]))]
    return dict(spec["area"], seed=seed, cells=cells, cells_sha256=inputs.ka_cells_sha256(cells))


def area_preview(kepler, eligible, suitable, inventory, objects, footprint, *, shards, machine, private_bytes,
                 spot=True):
    paths = inventory.files(kepler | eligible)
    if {p.path: p.md5 for p in paths} != {
            key: value["md5"] for key, value in objects.items() if key not in METADATA}:
        raise ValueError("Preview requires all eligible-cell partition sizes and published MD5s")
    sizes, files = Counter(), Counter()
    for part in paths:
        sizes[part.cell] += objects[part.path]["bytes"]
        files[part.cell] += 1
    metadata_bytes = sum(objects[key]["bytes"] for key in METADATA)

    def span(values, n, extra=0):
        base = sum(values[cell] for cell in kepler) + extra
        pool = sorted(values[cell] for cell in eligible)
        return dict(minimum=base + sum(pool[:n]), maximum=base + sum(pool[-n:]),
                    expected=base + n * sum(pool) / len(pool))

    planner = vm(machine=machine, spot=spot)
    ceiling = launch.estimate_cost(planner) * (shards + 1)
    rate = launch.estimate_cost(planner) / launch.duration_seconds(planner.max_run)

    def scenario(n):
        if n > len(eligible):
            return dict(tess_cells=n, status="NOT_ENOUGH_ELIGIBLE_CELLS")
        size = span(sizes, n, metadata_bytes)
        file_count = span(files, n)
        gb = {key: round(value / 1e9, 6) for key, value in size.items()}
        stars = {key: round(value, 2) for key, value in span(suitable, n).items()}
        costs = []
        for amount, which, (bucket_speed, public_speed, ops) in (
                (size["minimum"], "minimum", THROUGHPUT[0]), (size["maximum"], "maximum", THROUGHPUT[1])):
            total_seconds = ((shards + 1) * (FIXED_SECONDS + (private_bytes + metadata_bytes) / bucket_speed)
                             + (4 * amount / bucket_speed + amount / public_speed)
                             + (file_count[which] + len(kepler) + n) * ops)
            costs.append(launch.cost_ceiling(rate * math.ceil(total_seconds)))
        return dict(tess_cells=n, total_cells=len(kepler) + n, suitable_tess_eb_stars=stars,
                    estimated_complete_object_gb=gb, estimated_vm_disk_eur=costs,
                    vm_disk_ceiling_eur=launch.cost_ceiling(ceiling))

    return stamp_g_edges(dict(status="NO_DRAW", proposed=PROPOSED, draw_rule=DRAW_RULE, kepler_footprint=footprint,
                preview_scenarios_approval=KA_RULE_APPROVAL, boundary_rule_approval=KA_RULE_APPROVAL,
                pricing=launch.pricing(planner),
                kepler_cells=len(kepler), eligible_tess_cells=len(eligible),
                eligible_cells_sha256=eligible_checksum(eligible),
                scenarios=[scenario(n) for n in PREVIEW_COUNTS],
                note="Counts precede the boundary and ZTF coverage checks. Estimates assume full transfer, "
                     "report fast/minimum and slow/maximum VM and disk costs, and exclude NAT, egress, storage "
                     "and tax. No cells were drawn."))


def review_route(inventory, positions, fields, spec):
    """Review boundary, proper-motion and incomplete-margin behavior before launch.

    Uses the existing mixed-order HATS route, not a per-target public lookup.
    Refuses any difference from the exact cells and whole files reviewed locally.
    """
    selected = {tuple(pair) for pair in spec["area"]["cells"]}
    route = planned_cells(inventory, positions, fields)
    by_id = defaultdict(set)
    for cell, candidates in route.items():
        for pos in candidates:
            by_id[pos.source_id].add(cell)
    # Owner decision 3a: drop a control if its home, propagated home, or any required cone cell is outside
    # the draw rather than claiming complete associations across an unstaged boundary.
    accepted = {sid for sid, pos in positions.items()
                if by_id[sid] and by_id[sid] <= selected
                and home_cell(inventory, pos.ra, pos.dec) in selected
                and home_cell(inventory, fields[sid].target["ra"], fields[sid].target["dec"]) in selected}
    cells = {cell: [pos for pos in route.get(cell, ()) if pos.source_id in accepted] for cell in sorted(selected)}
    parts = inventory.files(selected)
    if len({part.path for part in parts}) != len(parts) or {
            part.path: part.md5 for part in parts} != {
            key: value["md5"] for key, value in spec["objects"].items() if key not in METADATA}:
        raise ValueError("Reviewed inventory omits or changes complete DR24 files")
    return cells, parts


def sums(path):
    return dict(bytes=path.stat().st_size, md5=build.sha(path, "md5"), sha256=inputs.digest(path))


class WholeFiles:
    """Reuse only an exact canonical bucket copy, otherwise fetch a whole public object once."""

    def __init__(self, store, directory, maximum, request_http=None, *, bucket_only=False):
        self.store, self.directory, self.maximum = store, directory, maximum
        self.request_http = request_http if request_http is not None else hats.Public(max(maximum, 1), selective=True).request
        self.public_bytes = 0
        self.bucket_only = bucket_only

    def fill(self, key, expected, dest):
        size = expected["bytes"]
        if size > self.maximum - self.public_bytes:
            raise ValueError("Reviewed public transfer cap exceeded")
        with self.request_http(key) as response:
            if (response.status != 200 or response.headers.get("Content-Range") is not None
                    or response.headers.get("Content-Encoding") not in (None, "identity")
                    or response.headers.get("Content-Length") != str(size)):
                raise ValueError(f"Expected whole unencoded ZTF object with pinned length: {key}")
            with dest.open("xb") as stream:
                remain = size
                while remain:
                    data = response.read(min(remain, 1024**2))
                    if not data:
                        raise ValueError(f"Short whole-file response: {key}")
                    self.public_bytes += len(data)
                    remain -= len(data)
                    stream.write(data)
                if response.read(1):
                    raise ValueError(f"Oversized whole-file response: {key}")

    def mirror(self, key, expected):
        if key not in METADATA:
            native_cell(key)
        object_name = f"{ROOT}/complete-files/{key}"
        url = f"{inputs.BUCKET}/{object_name}"
        try:
            observed = self.store.observe(url)
        except FileNotFoundError:
            observed = None
        if observed is None and self.bucket_only:
            raise ValueError(f"Reviewed ZTF HATS metadata must already be in the private bucket: {key}")
        if expected["bytes"] > shutil.disk_usage(self.directory).free - DISK_MARGIN:
            raise ValueError(f"Too little disk scratch for {key}")
        with fetch_routed.private_workspace(base=self.directory) as tmp:
            path = Path(tmp) / "whole"
            if observed is None:
                self.fill(key, expected, path)
            else:
                pin = self.native_pin(url, observed, expected)
                with path.open("xb") as stream:
                    verify_object(pin, observed, read=self.store.stream, sink=stream)
            actual = sums(path)
            if any(actual[name] != expected[name] for name in ("bytes", "md5")):
                raise ValueError(f"Whole-file length or published MD5 mismatch: {key}")
            if observed is None:
                self.store.create(url, path, actual)
                try:
                    observed = self.store.observe(url)
                except FileNotFoundError as exc:
                    raise ValueError(f"Missing canonical bucket object after create: {key}") from exc
                verify_object(self.native_pin(url, observed, expected), observed)
            pin = build.Pin(object_name, observed.generation, actual["bytes"], actual["sha256"])
            text = path.read_text(encoding="utf-8") if key in METADATA else None
        return pin, text

    @staticmethod
    def native_pin(url, observed, expected):
        # Native files have a published MD5. Their staged SHA-256 is computed
        # only after the generation and published bytes have been verified.
        md5 = base64.b64encode(bytes.fromhex(expected["md5"])).decode("ascii")
        return replace(observed, uri=url, size=expected["bytes"], md5=md5)


class ComparisonCrosswalk:
    """Pinned ID-only association screen for the complete primary files."""

    def __init__(self, path, objects, excluded, peer_excluded):
        self.path = path
        self.denied = set()
        self.peer_denied = set()
        with pq.ParquetFile(path) as parquet:
            schema = parquet.schema_arrow
            metadata = plan.json_object((schema.metadata or {}).get(b"ka_ztf_associations", b"{}"))
            expected = {key: obj["md5"] for key, obj in objects.items() if key.startswith(hats.PRIMARY + "/dataset/")}
            checksums = metadata.get("primary_md5")
            if (schema.names != ["partition", "objectid", "source_id"]
                    or [field.type for field in schema] != [pa.string(), pa.int64(), pa.int64()]
                    or metadata.get("scope") != "COMPLETE_GAIA_ASSOCIATION_SCREEN"
                    or not s.text(metadata.get("source")) or not isinstance(checksums, dict)
                    or any(checksums.get(key) != md5 for key, md5 in expected.items())):
                raise ValueError("Invalid ZTF comparison crosswalk or primary partition lineage")
            excluded_ids = pa.array(sorted(excluded), type=pa.int64())
            peer_only_ids = pa.array(sorted(peer_excluded - excluded), type=pa.int64())
            certified_paths = pa.array(sorted(checksums), type=pa.string())
            for batch in parquet.iter_batches(columns=["partition", "objectid", "source_id"]):
                if (batch["objectid"].null_count or pc.any(pc.less_equal(batch["objectid"], 0)).as_py()
                        or pc.any(pc.less_equal(batch["source_id"], 0)).as_py()
                        or not pc.all(pc.is_in(batch["partition"], value_set=certified_paths)).as_py()):
                    raise ValueError("Invalid ZTF comparison crosswalk identifier or uncertified partition")
                matched = pc.is_in(batch["source_id"], value_set=excluded_ids)
                self.denied.update(s.source_id(oid) for oid in batch["objectid"].filter(matched).to_pylist())
                matched = pc.is_in(batch["source_id"], value_set=peer_only_ids)
                self.peer_denied.update(s.source_id(oid) for oid in batch["objectid"].filter(matched).to_pylist())
        self.peer_denied.update(self.denied)

    def allowed(self, part):
        # A missing object ID is unscreened. Check roster links across all certified partitions.
        table = pq.read_table(self.path, columns=["objectid", "source_id"], filters=[("partition", "=", part.path)])
        links = defaultdict(set)
        for batch in table.to_batches():
            for oid, sid in zip(*(col.to_pylist() for col in batch.columns), strict=True):
                oid = s.source_id(oid)
                if sid is not None:
                    sid = s.source_id(sid)
                if sid in links[oid] or links[oid] and (sid is None or None in links[oid]):
                    raise ValueError("Duplicate or contradictory ZTF comparison crosswalk association")
                links[oid].add(sid)
        return links.keys() - self.peer_denied


def selected_rows(parts, cells, read, counts, crosswalk, comparison_exclusions):
    """Record all geometry hits by row-group absolute offset, without using epochs."""
    lookups, seen_counts = defaultdict(lambda: defaultdict(list)), Counter()
    chord = 2 * math.sin(math.radians(ztf.MATCH_RADIUS / 3600) / 2)
    for part in parts:
        positions = cells[part.cell]
        tree = cKDTree(vectors([pos.ra for pos in positions], [pos.dec for pos in positions])) if positions else None
        with read(part) as path, pq.ParquetFile(path) as parquet:
            if part.member == hats.PRIMARY:
                seen_counts[part.cell] += parquet.metadata.num_rows
            if tree is None:
                continue
            primary = part.member == hats.PRIMARY
            allowed = crosswalk.allowed(part) if primary and crosswalk is not None else set()
            denied = crosswalk.denied if crosswalk is not None else set()
            for group in range(parquet.num_row_groups):
                batches = parquet.iter_batches(batch_size=hats.BATCH_ROWS, row_groups=[group],
                                               columns=hats.OBJECT_COLUMNS, use_threads=False)
                offset = 0
                for batch in batches:
                    located = [(offset + i, row, pos) for i, row in enumerate(batch.to_pylist())
                               if row["objectid"] not in denied and (pos := ztf.object_position(row)) is not None
                               and ztf.BANDS.get(row["filterid"]) in SUPPORTED_BANDS]
                    offset += batch.num_rows
                    if not located:
                        continue
                    xyz = vectors(*(zip(*(p for _, _, p in located), strict=True)))
                    for (i, row, _), v, ix in zip(located, xyz, tree.query_ball_point(xyz, chord), strict=True):
                        peer = ztf.comparison_candidate(primary=primary, matched=ix, screen=allowed,
                                                        objectid=row["objectid"], exclusions=comparison_exclusions)
                        if not len(ix) and not peer:
                            continue
                        key = ztf.object_key(row)
                        hits = [(positions[j].source_id, any(np.linalg.norm(n - v) <= chord
                                                           for n in positions[j].neighbours)) for j in sorted(ix)]
                        lookups[part][group].append((i, key, row, hits))
    if any(seen_counts[cell] != counts[cell] for cell in seen_counts):
        raise ValueError("Whole primary ZTF row counts differ from the official HATS inventory")
    return lookups


def cell_projection(parts, cells, inventory, read, native, stamp, writer, skies, crosswalk=None, *, bad_nights=(),
                    comparison_exclusions=None):
    if comparison_exclusions is None:
        comparison_exclusions = Counter(geometry_conflict=0)
    todo = selected_rows(parts, cells, read, inventory.counts, crosswalk, comparison_exclusions)
    records, curve_group = [], 0
    peers = ztf.Controls(bad_nights=bad_nights)
    for part in parts:
        if part not in todo:
            continue
        pin = native[part.path]
        origin = dict(object_path=f"{inputs.BUCKET}/{pin.object}", checksum=f"sha256:{pin.sha256}",
                      retrieved_utc=stamp, served_by=s.BUCKET_COPY)
        with read(part) as path, pq.ParquetFile(path) as parquet:
            for group, expected in sorted(todo[part].items()):
                offset, consumed = 0, 0
                for batch in hats.batches(parquet, row_groups=[group]):
                    end = offset + batch.num_rows
                    limit = consumed
                    while limit < len(expected) and expected[limit][0] < end:
                        limit += 1
                    if limit > consumed:
                        selected = expected[consumed:limit]
                        for item in selected:
                            i, key, geometry, hits = item
                            local = i - offset
                            obj = {col: batch[col][local].as_py() for col in hats.OBJECT_COLUMNS}
                            if ztf.object_key(obj) != key:
                                raise ValueError("ZTF second-pass object identity differs from geometry scan")
                            if not hits:
                                row = dict(obj, lightcurve=batch["lightcurve"][local].as_py())
                                peers.add(part.cell, row)
                                continue
                            record = dict(key=key, geometry=geometry, part=part.path, hits=hits,
                                          retrieved_utc=stamp.isoformat(), curve_group=None)
                            # Shared and neighbour-only hits remain as geometry evidence, not normalized epochs.
                            sid, near = hits[0]
                            native_home = home_cell(inventory, *ztf.object_position(obj))
                            if len(hits) == 1 and not near and native_home in skies:
                                row = dict(obj, lightcurve=batch["lightcurve"][local].as_py())
                                curve = ztf.normalize(sid, row, origin, bad_nights=bad_nights)
                                times = ztf.coverage_times(curve)
                                if times:
                                    writer.write_table(curve.select(s.LIGHT_CURVE.names), row_group_size=len(curve))
                                    summary = ztf.photometry_summary(row, bad_nights=bad_nights)
                                    record.update(curve_group=curve_group, start=min(times), end=max(times),
                                                  target_mag=None if summary is None else summary[0])
                                    curve_group += 1
                            records.append(record)
                        consumed = limit
                    offset = end
                    if consumed == len(expected):
                        break
                if consumed != len(expected):
                    raise ValueError("ZTF geometry and epoch scans returned different row counts")
    for record in records:
        if record["curve_group"] is not None:
            field, band, _ = record["key"]
            mag = record["target_mag"]
            record.update(ztf.comparison_floor(peers.compare(native_cell(record["part"]), field, band, mag), mag,
                                               screened=crosswalk is not None))
    return records


def resolve_records(cell_records):
    """Disambiguate on the complete draw, not independently in each shard."""
    hits, oid_sources, ambiguous = defaultdict(dict), defaultdict(set), set()
    for cell, records in sorted(cell_records.items()):
        for i, record in enumerate(records):
            key = tuple(record["key"])
            primary = record["part"].startswith(hats.PRIMARY + "/")
            for sid, near in record["hits"]:
                oid_sources[key[-1]].add(sid)
                if near:
                    ambiguous.add((sid, key))
                old = hits[sid].get(key)
                if old is not None:
                    if not same_projection(old[-1]["geometry"], record["geometry"]) or old[2] and primary:
                        raise ValueError("Conflicting ZTF object or margin duplicate")
                    if old[2]:
                        continue
                hits[sid][key] = cell, i, primary, record
    accepted = set()
    for sid, products in hits.items():
        field_count = Counter(key[:2] for key in products)
        for key, (cell, i, _, record) in products.items():
            if (field_count[key[:2]] == 1 and len(oid_sources[key[-1]]) == 1 and (sid, key) not in ambiguous
                    and record["curve_group"] is not None):
                accepted.add((cell, i))
    return accepted


def field_table(fields):
    schema = pa.schema(s.fields((("target_source_id", s.I), ("source_id", s.I), ("radius_arcsec", s.F)),
                                ((name, s.F) for name in inputs.ARCHIVE_FIELD
                                 if name not in ("target_source_id", "source_id", "radius_arcsec"))))
    return pa.Table.from_pylist([dict(row, radius_arcsec=field.radius_arcsec) for _, field in sorted(fields.items())
                                for row in (field.target, *field.neighbours)], schema=schema)


@contextmanager
def context(spec, read):
    with ExitStack() as stack:
        paths = {role: stack.enter_context(read(spec["inputs"][role])) for role in ROLES}
        sources, excluded, peer_excluded = scope(paths, spec["inputs"])
        listed = set(inputs.unique(inputs.rows(paths["literature"], ("source_id",))))
        if not listed <= sources.keys():
            raise ValueError("A staged truth ID has no screened GaiaSource position")
        truth = inputs.unique(inputs.rows(paths["literature"], (*inputs.LITERATURE, "catalogue"), ids=listed))
        require_g_edges(plan.read_plan().design)
        in_range = {sid: row for sid, row in sources.items() if in_design_range(row["phot_g_mean_mag"])}
        fields, positions = control_fields(paths["fields"], paths["field_receipt"], in_range, excluded,
                                           spec["inputs"]["sources"].sha256)
        yield sources, fields, positions, truth, excluded, peer_excluded


def cell_token(cell):
    return f"{cell[0]}-{cell[1]}"


def part_groups(objects):
    result = defaultdict(list)
    for path in sorted(objects.keys() - METADATA):
        result[native_cell(path)].append(path)
    return dict(result)


def shard_cells(objects, count):
    if type(count) is not int or not 1 <= count <= 10:
        raise ValueError("ZTF KA --shards must be between 1 and 10")
    groups = part_groups(objects)
    loads, assigned = [0] * count, [[] for _ in range(count)]
    sizes = {cell: sum(objects[path]["bytes"] for path in files) for cell, files in groups.items()}
    # PROPOSED largest-cell-first balance, then numeric cell order and lowest shard index on ties.
    for cell in sorted(groups, key=lambda cell: (-sizes[cell], cell)):
        index = min(range(count), key=lambda i: (loads[i], i))
        loads[index] += sizes[cell]
        assigned[index].append(cell)
    return [sorted(cells) for cells in assigned], loads


def shard_cap(loads, index, approved):
    # PROPOSED split: use cumulative proportional shares without exceeding the global cap.
    total = sum(loads)
    cap = min(total, approved)
    return sum(loads[:index + 1]) * cap // total - sum(loads[:index]) * cap // total


def require_selection(spec, approval):
    if not approval or approval != (spec["owner_approval"] or {}).get("sha256"):
        raise ValueError("Staging requires the dated owner approval in the exact reviewed request")
    area = spec["area"]
    if area is None or "cells" not in area:
        raise ValueError("Staging requires an approved N and exact pinned KA cell draw")
    if set(part_groups(spec["objects"])) != {tuple(cell) for cell in area["cells"]}:
        raise ValueError("Staging partitions are outside or omit the pinned KA cells")


def output_root(run_id):
    if not build.RUN_ID.fullmatch(run_id):
        raise ValueError("Use a fresh single-component run ID")
    return f"{ROOT}/ka-controls/{run_id}"


def launch_root(run_id):
    return f"v1_release/runs/ztf-ka-launches/{run_id}"


def put(bucket, key, path):
    hashes = sums(path)
    generation = bucket.create(f"{inputs.BUCKET}/{key}", path, hashes)
    return build.Pin(key, generation, hashes["bytes"], hashes["sha256"])


def put_json(bucket, work, key, record):
    with fetch_routed.private_workspace(base=work) as tmp:
        path = Path(tmp) / "output.json"
        path.write_bytes(json_bytes(record))
        return put(bucket, key, path)


def read_receipt(store, key, generation):
    return read_json_record(store, inputs.object_url(key, generation))


def verify_native(pin, member, spec):
    if pin.object != f"{ROOT}/complete-files/{member}" or pin.bytes != spec["objects"][member]["bytes"]:
        raise ValueError("Foreign native file pin in shard receipt")
    return pin


def metadata_inventory(store, work, spec):
    # The reviewed metadata used for offline sizing must already be copied into the bucket.
    whole = WholeFiles(store, work, 0, lambda _: None, bucket_only=True)
    pins, metadata = {}, {}
    for key in sorted(METADATA):
        pins[key], metadata[key] = whole.mirror(key, spec["objects"][key])
    return pins, hats.Inventory(SimpleNamespace(get=metadata.__getitem__))


def reviewed_inputs(store, work, spec, bucket):
    check_approval_package(spec, bucket.read)
    metadata, inventory = metadata_inventory(store, work, spec)
    pin = spec["inputs"]["kepler_footprint"]
    with bucket.read(pin) as path:
        source, polygons = read_footprint(path)
    with context(spec, bucket.read) as (sources, fields, positions, truth, excluded, peer_excluded):
        kepler, eligible, _ = area_catalogue(inventory, kepler_cells(inventory, polygons),
                                                truth, sources, fields, positions)
    if cell_draw(kepler, eligible, spec) != spec["area"]:
        raise ValueError("Independent KA cell draw differs from the pinned cell list")
    cells, parts = review_route(inventory, positions, fields, spec)
    admitted = {pos.source_id for items in cells.values() for pos in items}
    footprint = dict(status="PINNED", definition=footprint_definition(pin), source=source,
                     kepler_cells=len(kepler))
    return (metadata, inventory, sources, {sid: fields[sid] for sid in admitted}, cells, parts,
            excluded, peer_excluded, footprint)


def shard_header(run_id, pin, spec, code, index, count):
    return stamp_g_edges(dict(version=2, run_id=run_id, index=index, count=count, request=pin.parent(), code_sha=code,
                              area=spec["area"], scope=inputs.KA_CELL_WORDING))


def shard_folder(index, count):
    return f"shards/{index}-of-{count}"


def shard_completions(spec, run_id, store, bucket, pin, code, count, *, require_all):
    """Only fixed create-only markers select a generation-pinned attempt receipt."""
    root = output_root(run_id)
    prefix = f"{inputs.BUCKET}/{root}/shards"
    expected = {f"{prefix}/{i}-of-{count}/complete.json": i for i in range(count)}
    actual = {url for url in store.list_urls(f"{prefix}/**")
              if url.endswith("/complete.json") and "/attempts/" not in url.removeprefix(prefix)}
    if actual - expected.keys() or (require_all and actual != expected.keys()):
        raise ValueError("Missing or foreign ZTF KA shard completion receipts")
    result = {}
    for url in sorted(actual):
        index = expected[url]
        key = f"{root}/{shard_folder(index, count)}/complete.json"
        generation = store.generation(url)
        marker, raw = read_receipt(store, key, generation)
        require_g_edges(marker)
        header = shard_header(run_id, pin, spec, code, index, count)
        if (set(marker) != {*header, "status", "attempt", "receipt"} or marker["status"] != "COMPLETE"
                or any(json_bytes(marker[k]) != json_bytes(v) for k, v in header.items())):
            raise ValueError("Invalid, duplicate or foreign ZTF KA shard completion marker")
        folder = attempt_prefix(f"{root}/{shard_folder(index, count)}", marker["attempt"])
        receipt = checked_pin(marker["receipt"], "shard attempt receipt")
        if receipt.object != f"{folder}/receipt.json":
            raise ValueError("Foreign ZTF KA shard attempt receipt")
        record = bucket.read_receipt(receipt)
        require_g_edges(record)
        if any(json_bytes(record.get(k)) != json_bytes(marker[k]) for k in (*header, "status", "attempt")):
            raise ValueError("ZTF KA shard attempt receipt differs from the completion marker")
        marker_pin = build.Pin(key, generation, len(raw), hashlib.sha256(raw).hexdigest())
        result[index] = (folder, record, marker_pin, receipt)
    return result



def comparison_inputs(spec, excluded_count):
    pins = spec["inputs"]
    screen = pins.get("comparison_crosswalk")
    return ztf.validate_comparison_inputs(dict(
        rule=ztf.COMPARISON_RULE, excluded_object_count=excluded_count,
        comparison_crosswalk_sha256=None if screen is None else screen.sha256,
        bad_nights_sha256=spec["quality_mask"], candidates_sha256=pins["candidates"].sha256,
        campaign_sha256=pins["campaign"].sha256, pool_sha256=pins["pool"].sha256), allow_missing=True)


def run_shard(spec, run_id, store, work, pin, code, index, count, *, request_http=None, now=None):
    require_selection(spec, (spec["owner_approval"] or {}).get("sha256"))
    assigned, loads = shard_cells(spec["objects"], count)
    if not 0 <= index < count:
        raise ValueError("SHARD_INDEX is outside SHARD_COUNT")
    root = output_root(run_id)
    base = f"{root}/{shard_folder(index, count)}"
    marker = f"{base}/complete.json"
    if (store.generation(f"{inputs.BUCKET}/{marker}") is not None
            or store.generation(f"{inputs.BUCKET}/{root}/complete.json") is not None):
        raise FileExistsError("Use a fresh ZTF KA run ID: shard or run already has a completion marker")
    attempt = uuid4().hex
    folder = attempt_prefix(base, attempt)
    bucket = Bucket(store, work)
    whole = WholeFiles(store, work, shard_cap(loads, index, spec["max_public_bytes"]), request_http)
    metadata, inventory, _, _, cells, parts, excluded, peer_excluded, _ = reviewed_inputs(store, work, spec, bucket)
    products = []
    comparison_exclusions = Counter(geometry_conflict=0)
    by_cell = defaultdict(list)
    for part in parts:
        by_cell[part.cell].append(part)
    with ExitStack() as stack:
        screen_pin = spec["inputs"].get("comparison_crosswalk")
        crosswalk = None if screen_pin is None else ComparisonCrosswalk(
            stack.enter_context(bucket.read(screen_pin)), spec["objects"], excluded, peer_excluded)
        peers = comparison_inputs(spec, 0 if crosswalk is None else len(crosswalk.peer_denied))
        mask_pin = spec["inputs"].get("bad_nights")
        nights = () if mask_pin is None else ztf.bad_night_mask(
            plan.json_object(stack.enter_context(bucket.read(mask_pin)).read_bytes()))
        for cell in assigned[index]:
            members = by_cell[cell]
            with fetch_routed.private_workspace(base=work) as tmp:
                stage = Path(tmp)
                native = {part.path: whole.mirror(part.path, spec["objects"][part.path])[0] for part in members}
                path = stage / "curves.parquet"
                stamp = (now or (lambda: datetime.now(timezone.utc)))()
                with path.open("xb") as stream, pq.ParquetWriter(
                        stream, s.LIGHT_CURVE, compression="zstd") as writer:
                    evidence = cell_projection(members, cells, inventory, lambda p: bucket.read(native[p.path]),
                                               native, stamp, writer, cells, crosswalk, bad_nights=nights,
                                               comparison_exclusions=comparison_exclusions)
                prefix = f"{folder}/{cell_token(cell)}"
                curves = put(bucket, f"{prefix}/curves.parquet", path)
                record = put_json(bucket, stage, f"{prefix}/geometry.json", evidence)
                products.append(dict(cell=cell, curves=vars(curves), geometry=vars(record),
                                     native={key: vars(value) for key, value in native.items()}))
    header = dict(shard_header(run_id, pin, spec, code, index, count), status="COMPLETE", attempt=attempt)
    receipt = put_json(bucket, work, f"{folder}/receipt.json", dict(
        header, public_bytes=whole.public_bytes,
        metadata={key: vars(value) for key, value in metadata.items()}, products=products, comparison_inputs=peers,
        comparison_exclusions=dict(comparison_exclusions)))
    return put_json(bucket, work, marker, dict(header, receipt=vars(receipt)))


def read_shards(spec, run_id, store, bucket, pin, code, count, metadata):
    assigned, loads = shard_cells(spec["objects"], count)
    groups = part_groups(spec["objects"])
    completed = shard_completions(spec, run_id, store, bucket, pin, code, count, require_all=True)
    native, products, receipts = dict(metadata), {}, {}
    public, peers = 0, None
    comparison_exclusions = Counter(geometry_conflict=0)
    for index, cells in enumerate(assigned):
        attempt_root, record, marker_pin, receipt = completed[index]
        header = shard_header(run_id, pin, spec, code, index, count)
        if (set(record) != {*header, "attempt", "status", "public_bytes", "metadata", "products",
                            "comparison_inputs", "comparison_exclusions"}
                or record["metadata"] != {key: vars(value) for key, value in metadata.items()}
                or type(record["public_bytes"]) is not int
                or not 0 <= record["public_bytes"] <= shard_cap(loads, index, spec["max_public_bytes"])
                or not isinstance(record["products"], list)
                or any(not isinstance(item, dict) for item in record["products"])
                or [item.get("cell") for item in record["products"]] != [list(cell) for cell in cells]):
            raise ValueError("Invalid, duplicate or foreign ZTF KA shard receipt")
        peer_inputs = ztf.validate_comparison_inputs(record["comparison_inputs"], allow_missing=True)
        if (peer_inputs != comparison_inputs(spec, peer_inputs["excluded_object_count"])
                or peers is not None and peers != peer_inputs):
            raise ValueError("Invalid or inconsistent ZTF KA shard comparison inputs")
        exclusions = record["comparison_exclusions"]
        if (not isinstance(exclusions, dict) or set(exclusions) != {"geometry_conflict"}
                or type(exclusions["geometry_conflict"]) is not int or exclusions["geometry_conflict"] < 0
                or (peer_inputs["comparison_crosswalk_sha256"] is None and exclusions["geometry_conflict"] != 0)):
            raise ValueError("Invalid ZTF KA shard comparison exclusion counts")
        comparison_exclusions.update(exclusions)
        peers = peer_inputs
        public += record["public_bytes"]
        receipts[marker_pin.object] = dict(marker=marker_pin.parent(), receipt=receipt.parent())
        for cell, item in zip(cells, record["products"], strict=True):
            if (set(item) != {"cell", "curves", "geometry", "native"} or not isinstance(item["native"], dict)
                    or set(item["native"]) != set(groups[cell])):
                raise ValueError("Foreign or incomplete partition products in shard receipt")
            native.update({path: verify_native(checked_pin(obj, "shard native file"), path, spec)
                           for path, obj in item["native"].items()})
            curves, geometry = (checked_pin(item[name], "shard projection") for name in ("curves", "geometry"))
            folder = f"{attempt_root}/{cell_token(cell)}"
            if (curves.object, geometry.object) != (f"{folder}/curves.parquet", f"{folder}/geometry.json"):
                raise ValueError("Foreign KA projection pins in shard receipt")
            with bucket.read(geometry) as path:
                records = json.loads(path.read_bytes())
            products[cell] = curves, records
    return native, products, public, receipts, peers, dict(comparison_exclusions)


def assemble(work, bucket, prefix, native, products, fields, area, peers):
    names = inputs.archive_files("ztf")
    selected = resolve_records({cell: records for cell, (_, records) in products.items()})
    coverage, delivered = [], 0
    buffer, buffered_rows = [], 0
    measurement_path = work / names[0]
    with measurement_path.open("xb") as stream, pq.ParquetWriter(stream, s.LIGHT_CURVE, compression="zstd") as writer:
        for cell, (curves, records) in sorted(products.items()):
            with bucket.read(curves) as path, pq.ParquetFile(path) as reader:
                for i, record in enumerate(records):
                    if (cell, i) not in selected:
                        continue
                    sid = record["hits"][0][0]
                    field, band, _ = record["key"]
                    curve = reader.read_row_group(record["curve_group"])
                    if set(curve["source_id"].to_pylist()) != {sid}:
                        raise ValueError("Shard curve source differs from its geometry evidence")
                    offset = 0
                    while offset < len(curve):
                        size = min(MERGE_ROW_GROUP_ROWS - buffered_rows, len(curve) - offset)
                        buffer.append(curve.slice(offset, size))
                        offset += size
                        buffered_rows += size
                        if buffered_rows == MERGE_ROW_GROUP_ROWS:
                            writer.write_table(pa.concat_tables(buffer), row_group_size=MERGE_ROW_GROUP_ROWS)
                            buffer.clear()
                            buffered_rows = 0
                    delivered += len(curve)
                    pin = native[record["part"]]
                    coverage.append(dict(ztf.coverage_row(sid, field, band, record["start"], record["end"],
                                                         record["target_mag"], record["comparison_scatter_fraction"]),
                                         **{name: record[name] for name, _ in inputs.KA_FLOOR_FIELDS},
                                         object_path=f"{inputs.BUCKET}/{pin.object}",
                                         checksum=f"sha256:{pin.sha256}", served_by=s.BUCKET_COPY,
                                         retrieved_utc=datetime.fromisoformat(record["retrieved_utc"])))
        if buffer:
            writer.write_table(pa.concat_tables(buffer), row_group_size=MERGE_ROW_GROUP_ROWS)
    if not delivered or not coverage:
        raise ValueError("No usable ZTF measurements and coverage for the screened controls")
    reasons = inputs.ka_floor_summary(coverage, comparison=peers)
    schema = pa.schema([*s.COVERAGE, *s.fields(s.PROVENANCE_FIELDS, inputs.KA_FLOOR_FIELDS)],
                       metadata={inputs.KA_CELL_METADATA: json_bytes(area),
                                 inputs.KA_FLOOR_METADATA: inputs.KA_FLOOR_RULE_ID,
                                 inputs.KA_COMPARISON_METADATA: json_bytes(peers)})
    field = field_table(fields)
    outputs = {names[0]: put(bucket, f"{prefix}/{names[0]}", measurement_path)}
    for name, table in zip(names[1:], (pa.Table.from_pylist(coverage, schema=schema), field), strict=True):
        outputs[name] = put(bucket, f"{prefix}/{name}", build.write_parquet(work, name, table))
    return outputs, delivered, coverage, len(field), reasons


def merge(spec, run_id, store, work, pin, code, count):
    require_selection(spec, (spec["owner_approval"] or {}).get("sha256"))
    prefix = output_root(run_id)
    if any(not url.startswith(f"{inputs.BUCKET}/{prefix}/shards/")
           for url in store.list_urls(f"{inputs.BUCKET}/{prefix}/**")):
        raise FileExistsError("Use a fresh ZTF KA merge output run ID")
    bucket = Bucket(store, work)
    metadata, _, sources, fields, _, parts, _, _, footprint = reviewed_inputs(store, work, spec, bucket)
    native, products, public, receipts, peers, exclusions = read_shards(
        spec, run_id, store, bucket, pin, code, count, metadata)
    area = inputs.ka_cell_scope(spec["area"]["cells"], spec["area"]["cells_sha256"])
    outputs, delivered, coverage, n_field, reasons = assemble(work, bucket, prefix, native, products, fields, area, peers)
    names = inputs.archive_files("ztf")
    partitions = sorted(native[p.path].object for p in parts)
    outputs["inventory"] = put_json(bucket, work, f"{prefix}/inventory.json", stamp_g_edges(dict(
        version=2, scope="COMPLETE_PUBLIC_PARTITIONS", survey="ztf", partitions=partitions, ka_area=area,
        projections={name: outputs[name].sha256 for name in names}, pool_sha256=spec["inputs"]["pool"].sha256,
        comparison_inputs=peers)))
    pinned = {p.object: dict(generation=p.generation, bytes=p.bytes, sha256=p.sha256)
              for p in (*native.values(), *outputs.values())}
    return put_json(bucket, work, f"{prefix}/complete.json", stamp_g_edges(dict(
        status="COMPLETE", version=2, survey="ztf", release="dr24", request=pin.parent(), code_sha=code,
        inputs={role: p.parent() for role, p in spec["inputs"].items()}, ka_area=area, cell_draw=spec["area"],
        kepler_footprint=footprint, comparison_inputs=peers, comparison_exclusions=exclusions,
        shards=receipts, public_bytes=public, screened_controls=len(sources), usable_fields=len(fields),
        covered_controls=len({row["source_id"] for row in coverage}), comparison_floor=FLOOR_RULE,
        comparison_crosswalk_status="PINNED" if "comparison_crosswalk" in spec["inputs"] else "MISSING",
        rows_without_floor_by_band={band: sum(tally.values()) for band, tally in reasons.items()},
        not_testable_floor_reasons_by_band=reasons,
        control_rows=dict(zip(names, (delivered, len(coverage), n_field), strict=True)),
        source_inventory={key: dict(spec["objects"][key], url=hats.URL + key) for key in sorted(native)},
        calibration_request_fragment=dict(archives={"ztf": {key: p.object for key, p in outputs.items()}},
                                          objects=pinned))))


def stage(spec, run_id, store, work, request_pin, *, request_http=None, now=None):
    """Single-shard staging using the same immutable worker/merge protocol."""
    code = os.environ.get("WORK_CODE_SHA")
    run_shard(spec, run_id, store, work, request_pin, code, 0, 1, request_http=request_http, now=now)
    return merge(spec, run_id, store, work, request_pin, code, 1)


def vm(command="true", *, machine=MACHINE, run_id="preview", merging=False, spot=True):
    # External IP for apt/pip bootstrap in cloud/startup.sh when the project has no Cloud NAT
    # (research/owner_answer_20261206_literature_staging_go.txt item 2, SHA-256
    # f60397675620cc3bf377c67a2ffc9c10dcae73a0c056b9cdbbcb858c34894e0f).
    # Merge VMs and bucket-staged shard workers (max_public_bytes=0) read only our bucket via CloudStore.
    return launch.Job("ztf-ka-merge" if merging else "ztf-ka-controls", command, machine, ZONE,
                      DEADLINE, DISK_GB, f"{LOGS}-{run_id}", spot=spot, no_external_ip=False)


def estimate(spec=None, *, shards=1, machine=MACHINE, spot=True):
    job = vm(machine=machine, spot=spot)
    launch.validate_job(job)
    cap = launch.duration_seconds(job.max_run)
    rate = launch.estimate_cost(job) / cap
    objects = spec["objects"] if spec is not None else None
    private = sum(p.bytes for p in spec["inputs"].values()) if spec is not None else None
    total = sum(obj["bytes"] for obj in objects.values()) if objects is not None else None
    public = spec["max_public_bytes"] if spec is not None else None
    meta = sum(objects[key]["bytes"] for key in METADATA) if objects is not None else None

    def euro(seconds):
        return launch.cost_ceiling(rate * seconds)

    scenarios, assigned, loads = None, None, None
    if objects is not None:
        assigned, loads = shard_cells(objects, shards)
        groups = part_groups(objects)
        scenarios = []
        for bucket_speed, public_speed, ops in THROUGHPUT:
            workers = [
                math.ceil((private + meta + 3 * load + shard_cap(loads, i, public)) / bucket_speed
                          + shard_cap(loads, i, public) / public_speed
                          + sum(len(groups[cell]) for cell in cells) * ops + FIXED_SECONDS)
                for i, (cells, load) in enumerate(zip(assigned, loads, strict=True))]
            # Only intermediate screened geometry and curves, not native partitions, cross the merge VM.
            merge_seconds = math.ceil((private + meta) / bucket_speed + len(groups) * ops + FIXED_SECONDS)
            scenarios.append(dict(elapsed_minutes=round((max(workers) + merge_seconds) / 60, 2),
                                  vm_disk_eur=euro(sum(workers) + merge_seconds),
                                  exceeds_worker_time=max(*workers, merge_seconds) > launch.job_timeout(job)))
    return dict(status="INVENTORY_MISSING" if spec is None else "REQUEST_INVENTORY",
                proposed=f"PROPOSED ({extinction.PROPOSED})",
                proposed_fields=["machine", "machine_eur_per_hour", "zone", "boot_disk_gb", "vm_deadline_minutes",
                                 "worker_timeout_minutes", "assumed_bucket_mb_s", "assumed_public_mb_s",
                                 "assumed_overhead_sec_per_object", "assumed_startup_compute_and_output_sec",
                                 "gcs_in_region_egress_eur", "public_requests_in_flight_per_vm", "shard_assignment",
                                 "public_byte_split"],
                machine=job.machine, machine_eur_per_hour=str(launch.hourly_price(job)), pricing=launch.pricing(job),
                zone=job.zone, boot_disk_gb=job.disk_gb, vm_deadline_minutes=cap / 60,
                worker_timeout_minutes=launch.job_timeout(job) / 60, workers=shards, merge_vms=1,
                partition_bytes=sum(loads) if loads else None, total_complete_object_bytes=total,
                pinned_private_input_bytes=private, shard_cells=assigned, shard_partition_bytes=loads,
                largest_complete_object_bytes=max(obj["bytes"] for obj in objects.values()) if objects else None,
                partitions=([dict(path=key, **obj) for key, obj in sorted(objects.items()) if key not in METADATA]
                            if objects else None),
                cells=(spec["area"] or {}).get("cells") if spec is not None else None,
                estimate_minutes=[x["elapsed_minutes"] for x in scenarios] if scenarios else None,
                estimate_vm_disk_eur=[x["vm_disk_eur"] for x in scenarios] if scenarios else None,
                vm_disk_ceiling_eur=euro(cap * (shards + 1)),
                exceeds_worker_time_at_slow_assumptions=scenarios[-1]["exceeds_worker_time"] if scenarios else None,
                public_source_egress_bytes_upper=public, gcs_in_region_egress_eur="0 assumed",
                public_source_egress_eur="0" if public == 0 else None,
                nat_operations_storage_and_tax_eur=None, assumed_bucket_mb_s=[30, 120],
                assumed_public_mb_s=[10, 50], assumed_overhead_sec_per_object=[.5, 3],
                assumed_startup_compute_and_output_sec=FIXED_SECONDS,
                public_requests_in_flight_per_vm=PUBLIC_CONCURRENCY,
                note="Public-source egress and NAT must be checked separately. No live quote. "
                     "Two bucket projection passes per native partition are budgeted. Results handoff time "
                     "is not included. Merge output size is not yet measured.")


def job_for(args, pin):
    if not pin.object.startswith(REQUESTS) or pin.bytes > REQUEST_LIMIT:
        raise ValueError("Use a pinned request in the ZTF KA request prefix")
    output_root(args.run_id)
    merging = args.merge
    result = vm(shlex.join(("python", "-B", "-m", "cloud.ztf_ka_job", "worker",
                            "--run-id", args.run_id, "--request-object", pin.object, "--generation", pin.generation,
                            "--request-bytes", str(pin.bytes), "--request-sha256", pin.sha256,
                            "--shards", str(args.shards), "--owner-approval", args.owner_approval,
                            *(("--merge",) if merging else ()))), machine=args.machine, run_id=args.run_id,
                merging=merging, spot=getattr(args, "spot", True))
    launch.validate_job(result)
    return result


def local_area(args, spec):
    if spec is None or args.metadata_dir is None:
        raise ValueError("Local area review requires a draft request and local copies of pinned HATS metadata")
    read = lambda pin: local_read(args.local_root, pin)
    pin = spec["inputs"].get("kepler_footprint")
    try:
        if pin is None:
            raise build.Missing("No Kepler footprint pin")
        with read(pin) as path:
            source, polygons = read_footprint(path)
    except build.Missing:
        if args.draw:
            raise ValueError("A local checksum-verified Kepler footprint is required before the KA draw") from None
        return dict(status="NO_DRAW", kepler_cells=None, kepler_footprint=footprint_missing())
    metadata = {}
    for key in METADATA:
        path = checked_regular_file(args.metadata_dir, key, "Local HATS metadata")
        if path is None:
            raise build.Missing(f"Unavailable local HATS metadata: {key}")
        actual = sums(path)
        if any(actual[name] != spec["objects"][key][name] for name in ("bytes", "md5")):
            raise ValueError(f"Local HATS metadata does not match the reviewed pin: {key}")
        metadata[key] = path.read_text(encoding="utf-8")
    inventory = hats.Inventory(SimpleNamespace(get=metadata.__getitem__))
    with context(spec, read) as (sources, fields, positions, truth, _, _):
        kepler, eligible, suitable = area_catalogue(inventory, kepler_cells(inventory, polygons),
                                                               truth, sources, fields, positions)
    footprint = dict(status="PINNED", definition=footprint_definition(pin), source=source,
                     kepler_cells=len(kepler))
    if args.draw:
        if (not args.owner_approval or args.owner_approval != (spec["owner_approval"] or {}).get("sha256")
                or spec["area"] is None):
            raise ValueError("A matching owner approval for the exact proposed N and selection rule is required "
                             "before the KA draw")
        check_approval_package(spec, read)
        selected = cell_draw(kepler, eligible, spec)
        objects = {key: obj for key, obj in spec["objects"].items()
                   if key in METADATA or native_cell(key) in {tuple(pair) for pair in selected["cells"]}}
        # Check that the input draft actually pinned all the selected files before returning a draw.
        review_route(inventory, positions, fields, dict(spec, area=selected, objects=objects))
        return stamp_g_edges(dict(area=selected, objects=objects, scope=inputs.KA_CELL_WORDING, kepler_footprint=footprint))
    with read(spec["inputs"]["build_report"]) as path:
        package_utc = plan.json_object(path.read_bytes()).get("written_utc")
    package_utc = canonical_utc(package_utc, "microseconds")
    return dict(area_preview(kepler, eligible, suitable, inventory, spec["objects"], footprint,
                             shards=args.shards, machine=args.machine, spot=args.spot,
                             private_bytes=sum(pin.bytes for pin in spec["inputs"].values())),
                input_package_utc=package_utc, input_package_sha256=spec["inputs"]["build_report"].sha256)


def budget_amount(value):
    if not isinstance(value, str):
        raise ValueError("Invalid ZTF KA launch budget receipt")
    try:
        return launch.parse_budget(value)
    except argparse.ArgumentTypeError as exc:
        raise ValueError("Invalid ZTF KA launch budget receipt") from exc


def receipt_euros(cost):
    """Keep ledger amounts as decimal strings. They are evidence, not budget inputs."""
    ctx = Context(prec=28, rounding=ROUND_HALF_EVEN)
    return str(ctx.divide(cost.numerator, cost.denominator))


def matches_receipt_cost(value, job, count):
    cost = budget_amount(value)
    if cost == budget_amount(receipt_euros(launch.estimate_cost(job) * count)):
        return True
    # Older receipts rounded each intermediate Decimal operation at precision 28.
    # Accept that specific representation, then recompute spend from the bound
    # worker fleet and count. Never use rounded receipt amounts in cap arithmetic.
    ctx = Context(prec=28, rounding=ROUND_HALF_EVEN)
    disk = ctx.divide(ctx.multiply(job.disk_gb, launch.DISK_EUR_PER_GB_MONTH), 30 * 24)
    hourly = ctx.add(launch.hourly_price(job), disk)
    vm_cost = ctx.divide(ctx.multiply(launch.duration_seconds(job.max_run), hourly), 3600)
    return cost == ctx.multiply(vm_cost, count)


def reserve_launch(store, work, args, pin, job, spec, code):
    """Charge all reserved VM ceilings, including failed launches, before dispatch."""
    root = output_root(args.run_id)
    key = launch_root(args.run_id)
    workers = f"{key}/workers.json"
    binding = dict(version=2, run_id=args.run_id, request=vars(pin), shards=args.shards, code_sha=code)
    fleet = dict(machine=job.machine, spot=job.spot)
    cost = launch.estimate_cost(job)
    bucket = Bucket(store, work)
    if not args.merge and not args.retry_missing:
        if cost * (args.shards + 1) > args.max_eur:
            raise ValueError("Workers and merge planning ceiling exceeds the approved EUR budget")
        if store.list_urls(f"{inputs.BUCKET}/{root}/**"):
            raise FileExistsError("Use a fresh ZTF KA output run ID")
        put_json(bucket, work, workers, dict(binding, fleet=fleet, approved_eur=str(args.max_eur),
                                            workers_vm_disk_eur=receipt_euros(cost * args.shards)))
        return 0, list(range(args.shards))

    generation = store.generation(f"{inputs.BUCKET}/{workers}")
    if generation is None:
        raise ValueError("Retry or merge requires the original ZTF KA worker launch receipt")
    receipt, raw = read_receipt(store, workers, generation)
    if (set(receipt) != {*binding, "fleet", "approved_eur", "workers_vm_disk_eur"}
            or any(json_bytes(receipt[k]) != json_bytes(v) for k, v in binding.items())):
        raise ValueError("Worker launch receipt differs from the run, request, code or shard count")
    original = receipt["fleet"]
    if (not isinstance(original, dict) or set(original) != {"machine", "spot"}
            or not isinstance(original["machine"], str) or type(original["spot"]) is not bool):
        raise ValueError("Invalid original ZTF KA worker fleet")
    if args.retry_missing and fleet != original:
        raise ValueError("Retry must use the original ZTF KA worker machine and provisioning")
    approved = budget_amount(receipt["approved_eur"])
    worker = vm(**original)
    worker_cost = launch.estimate_cost(worker)
    spent = args.shards * worker_cost
    if (not matches_receipt_cost(receipt["workers_vm_disk_eur"], worker, args.shards)
            or spent + worker_cost > approved):
        raise ValueError("Invalid original ZTF KA worker launch budget")
    worker_pin = build.Pin(workers, generation, len(raw), hashlib.sha256(raw).hexdigest())
    # Retry and merge compete for the same next immutable dispatch slot.
    prefix = f"{key}/dispatch"
    existing = store.list_urls(f"{inputs.BUCKET}/{prefix}/**")
    if existing != {f"{inputs.BUCKET}/{prefix}/{n}.json" for n in range(1, len(existing) + 1)}:
        raise ValueError("Invalid ZTF KA launch ledger sequence")
    for n in range(1, len(existing) + 1):
        path = f"{prefix}/{n}.json"
        dispatch, _ = read_receipt(store, path, store.generation(f"{inputs.BUCKET}/{path}"))
        if dispatch.get("phase") == "merge":
            raise ValueError("ZTF KA merge has already been reserved")
        indices = dispatch.get("shard_indices")
        if (set(dispatch) != {"phase", "worker_launch", "shard_indices", "vm_disk_eur"}
                or dispatch["phase"] != "retry" or dispatch["worker_launch"] != worker_pin.parent()
                or not isinstance(indices, list) or not indices
                or any(type(i) is not int or not 0 <= i < args.shards for i in indices)
                or indices != sorted(set(indices))
                or not matches_receipt_cost(dispatch["vm_disk_eur"], worker, len(indices))):
            raise ValueError("Invalid ZTF KA retry budget receipt")
        spent += worker_cost * len(indices)
        if spent + worker_cost > approved:
            raise ValueError("Recorded ZTF KA retry exceeds the approved EUR budget")
    completed = shard_completions(spec, args.run_id, store, bucket, pin, code, args.shards, require_all=args.merge)
    sequence = len(existing) + 1
    if args.merge:
        total = spent + cost
        if total > min(approved, args.max_eur):
            raise ValueError("Recorded worker spend plus merge ceiling exceeds the approved EUR budget")
        dispatch = dict(phase="merge", worker_launch=worker_pin.parent(), approved_eur=str(approved),
                        workers_vm_disk_eur=receipt_euros(spent), merge_vm_disk_eur=receipt_euros(cost),
                        total_vm_disk_eur=receipt_euros(total))
        indices = [None]
    else:
        indices = sorted(set(range(args.shards)) - completed.keys())
        if not indices:
            return sequence, []
        retry_cost = cost * len(indices)
        if retry_cost > args.max_eur or spent + retry_cost + worker_cost > approved:
            raise ValueError("ZTF KA retry and reserved merge exceed the approved EUR budget")
        dispatch = dict(phase="retry", worker_launch=worker_pin.parent(), shard_indices=indices,
                        vm_disk_eur=receipt_euros(retry_cost))
    put_json(bucket, work, f"{prefix}/{sequence}.json", dispatch)
    return sequence, indices


def launch_fleet(args, spec, pin, job):
    repo = Path(__file__).resolve().parents[1]
    run_class = launch.validate_run_class(getattr(args, "run_class", None))
    launch.validate_output_prefix(job.out, run_class, shard=not args.merge)
    code, files = launch.snapshot(repo, False)
    launch.authorize_launch(repo, job.out, run_class, shard=not args.merge, sha=code)
    startup = launch.git_output(repo, "cat-file", "blob", files[launch.STARTUP][1])
    wait = getattr(args, "wait", False)
    if wait:
        launch.validate_wait_startup(startup)
    executable = launch.gcloud()
    label = "ztf-ka-" + hashlib.sha256(args.run_id.encode("ascii")).hexdigest()[:16]
    if args.merge or args.retry_missing:
        active = subprocess.check_output(
            [executable, "compute", "instances", "list", f"--project={launch.PROJECT}",
             f"--filter=labels.{RUN_LABEL}={label}", "--format=value(name)"], text=True)
        if active.strip():
            raise ValueError("Wait for all previous ZTF KA VMs for this run to delete before retry or merge")
    with fetch_routed.private_workspace(prefix="ztf-ka-launch-") as tmp:
        with launch.staged_submission(repo, executable, code, files, startup) as directory:
            sequence, indices = reserve_launch(CloudStore(), Path(tmp), args, pin, job, spec, code)
            if not indices and not wait:
                return 0
            commands = []
            for index in indices:
                suffix = "merge" if index is None else f"s{index}"
                instance = f"{label}-r{sequence}-{suffix}"
                shard = None if index is None else (index, args.shards)
                commands.append([*launch.create_command(executable, job, code, instance, shard, run_class=run_class),
                                 f"--labels={RUN_LABEL}={label}"])
            if wait:
                # The merge requires a pristine output root apart from worker shards.
                return launch.wait_submission(executable, commands, directory,
                                              f"{inputs.BUCKET}/{launch_root(args.run_id)}", job.max_run,
                                              name_pattern=f"{label}-.+")
            create_phase_instances(executable, job.zone, label, commands, directory)
    return 0


def submit(args):
    if getattr(args, "run_class", None) is not None:
        launch.validate_run_class(args.run_class)
    if args.retry_missing and (args.dry_run or args.merge):
        raise ValueError("--retry-missing is only for a live shard submission")
    if args.metadata_dir is not None and args.local_root is None:
        raise ValueError("--metadata-dir requires --local-root")
    raw = args.request.read_bytes() if args.request is not None else None
    spec = request(raw) if raw is not None else None
    if args.draw and (not args.dry_run or args.local_root is None):
        raise ValueError("--draw requires --dry-run, --local-root and local metadata")
    if args.local_root is not None:
        if not args.dry_run:
            raise ValueError("Local snapshots are only for a dry run")
        print(json.dumps(local_area(args, spec), indent=2, sort_keys=True))
        return 0
    if args.dry_run:
        have_draw = spec is not None and spec["owner_approval"] and spec["area"] is not None and "cells" in spec["area"]
        if have_draw:
            require_selection(spec, (spec["owner_approval"] or {}).get("sha256"))
        sizing = estimate(spec if have_draw else None, shards=args.shards, machine=args.machine, spot=args.spot)
        footprint = None if spec is None else spec["inputs"].get("kepler_footprint")
        sizing["kepler_footprint"] = footprint_missing() if footprint is None else dict(
            status="NOT_CHECKED_LOCALLY", definition=footprint_definition(footprint), kepler_cells=None)
        if not have_draw:
            sizing["area"] = dict(status="NO_DRAW", draw_rule=DRAW_RULE,
                                  preview_scenarios_approval=KA_RULE_APPROVAL, boundary_rule_approval=KA_RULE_APPROVAL,
                                  scenarios=[
                dict(tess_cells=n, total_cells=None, suitable_tess_eb_stars=None,
                     estimated_complete_object_gb=None, estimated_vm_disk_eur=None)
                for n in PREVIEW_COUNTS],
                note="Supply pinned local inputs and metadata to compute estimates without drawing.")
        print(json.dumps(sizing, indent=2, sort_keys=True))
        return 0
    if spec is None:
        raise ValueError("Submit requires the exact pinned reviewed request")
    run_class = launch.validate_run_class(getattr(args, "run_class", None))
    require_selection(spec, args.owner_approval)
    sizing = estimate(spec, shards=args.shards, machine=args.machine, spot=args.spot)
    if None in (args.request_object, args.generation, args.run_id, args.max_eur):
        raise ValueError("Submit requires a pinned request object, generation, run ID and EUR limit")
    pin = build.Pin(args.request_object, args.generation, len(raw), hashlib.sha256(raw).hexdigest())
    job = job_for(args, pin)
    launch.validate_output_prefix(job.out, run_class, shard=not args.merge)
    if sizing["exceeds_worker_time_at_slow_assumptions"]:
        raise ValueError("Slow estimate exceeds the worker or merge time limit")
    if not args.retry_missing and launch.estimate_cost(job) * (1 if args.merge else args.shards + 1) > args.max_eur:
        raise ValueError("VM and disk planning ceiling exceeds the approved EUR budget")
    print(json.dumps(sizing, indent=2), flush=True)
    return launch_fleet(args, spec, pin, job)


def worker(args):
    pin = build.Pin(args.request_object, args.generation, args.request_bytes, args.request_sha256)
    job = job_for(args, pin)
    code = os.environ.get("WORK_CODE_SHA", "")
    index, count, prefix = (os.environ.get(name) for name in ("SHARD_INDEX", "SHARD_COUNT", "SHARD_RUN_PREFIX"))
    if (not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", code)
            or (args.merge and any(value is not None for value in (index, count, prefix)))
            or (not args.merge and (count != str(args.shards) or prefix != job.out or index not in {
                str(i) for i in range(args.shards)}))):
        raise ValueError("ZTF KA work requires launcher code SHA and matching shard environment")
    with fetch_routed.private_workspace(prefix="ztf-ka-") as tmp:
        work = Path(tmp)
        store = CloudStore()
        with Bucket(store, work).read(pin) as path:
            spec = request(path.read_bytes())
        require_selection(spec, args.owner_approval)
        result = (merge(spec, args.run_id, store, work, pin, code, args.shards) if args.merge else
                  run_shard(spec, args.run_id, store, work, pin, code, int(index), args.shards))
    print(json_bytes(result.parent()).decode(), end="")
    return 0


def parse_shards(value):
    count = int(value)
    if not 1 <= count <= 10:
        raise argparse.ArgumentTypeError("ZTF KA --shards must be between 1 and 10")
    return count


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="action", required=True)
    preview, remote = modes.add_parser("submit"), modes.add_parser("worker")
    for mode in (preview, remote):
        for flag in ("run-id", "request-object", "generation", "owner-approval"):
            mode.add_argument(f"--{flag}", required=mode is remote)
        mode.add_argument("--shards", type=parse_shards, default=1)
        mode.add_argument("--merge", action="store_true")
    preview.add_argument("--machine", choices=launch.HOURLY_EUR, default=MACHINE)
    launch.provisioning_flags(preview)
    remote.set_defaults(machine=MACHINE)
    preview.add_argument("--dry-run", action="store_true")
    launch.wait_flag(preview)
    preview.add_argument("--run-class", help=f"explicit run class for live submit: {launch.RUN_CLASS_PROBE} or {launch.RUN_CLASS_RELEASE}")
    preview.add_argument("--draw", action="store_true")
    preview.add_argument("--local-root", type=Path)
    preview.add_argument("--metadata-dir", type=Path)
    preview.add_argument("--request", type=Path)
    preview.add_argument("--max-eur", type=launch.parse_budget)
    preview.add_argument("--retry-missing", action="store_true")
    remote.add_argument("--request-bytes", type=int, required=True)
    remote.add_argument("--request-sha256", required=True)
    args = parser.parse_args(argv)
    try:
        return (worker if args.action == "worker" else submit)(args)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        parser.exit(2, f"{exc}\n")
