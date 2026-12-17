"""Match Gaia DR4 transits to the commanded scan law and validate before use."""

if __name__ == "__main__":
    from cat1.scan_law import cli

    raise SystemExit(cli())

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
import sys
import traceback

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from cat1 import egress

from tools.backup_upload import release_prefix
from . import calibration_receipt, config as cfg, events, fetch_bulk as bulk
from .extract_packets import B, F, I, LF, S
from .fetch_esa import GB, VolumeStop


PRODUCT = "gdr4/Auxiliary/CommandedScanLaw/"
BASE = bulk.ROOT + PRODUCT
FILE_PATH = re.compile(r"data/revolutions=(rev[0-9]{5}-[0-9]{5})/CommandedScanLaw_\1_001\.parquet",
                       re.ASCII)
N_FILES = 9
FOVS = (1, 2)
SECONDS_PER_DAY = 86400
MATCH_WINDOW_D = cfg.SCAN_LAW_MAX_DT_S / SECONDS_PER_DAY
# Retain both endpoints of any eligible segment, even at the edge of the match window.
READ_WINDOW_D = 2 * MATCH_WINDOW_D
MEASURED = events.MEASURED_ANGLE
DERIVED = "commanded_scan_law"
FULL_TURN_DEG = 360
AXIS_TURN_DEG = 180
PROJECTION_EPS = 8 * np.finfo(float).eps  # Roundoff at a segment endpoint, in radians.
KEY = {"source_id": I, "transit_id": I}
ANGLE_SCHEMA = pa.schema([
    pa.field("source_id", I), pa.field("transit_id", I),
    pa.field("g_time", F, metadata={"unit": f"days, {cfg.TIME_SCALE}"}), pa.field("fov", I),
    pa.field("scan_pos_angle", F, metadata={"unit": "deg"}), pa.field("provenance", S),
    pa.field("distance_deg", F, metadata={"unit": "deg"}), pa.field("dt_s", F, metadata={"unit": "s"}),
])
ANGLE_DOC = ("https://gea.esac.esa.int/archive/documentation/GDR4/Gaia_archive/"
             "chap_datamodel/sec_dm_auxiliary/ssec_dm_commanded_scan_law.html")


class ScanFile(bulk.BulkFile):
    @property
    def url(self):
        return BASE + self.path

    def object_url(self, prefix):
        return prefix + "/" + PRODUCT + self.path


def project_rows(data, name, columns, *, optional=False, filters=None):
    path = data / f"{name}.parquet"
    if optional and not path.is_file():
        return []
    schema = pq.read_schema(path)
    if any(key not in schema.names or schema.field(key).type != dtype for key, dtype in columns.items()):
        raise ValueError(f"Unexpected schema in {path}")
    return pq.read_table(path, columns=list(columns), filters=filters).to_pylist()


def transit_key(row):
    return row["source_id"], row["transit_id"]


def require_event_origins(rows, *, candidate):
    if candidate:
        if any(row.get("origin") != "bucket" for row in rows):
            raise ValueError("Candidate events must be from the verified ESA bucket")
    else:
        calibration_receipt.require_bulk_lightcurve_origins(rows)


def esa_rows(data, product, columns, source_ids, candidate_ids):
    if candidate_ids is None:
        if not source_ids:
            return []
        filters = [("source_id", "in", sorted(source_ids))]
    else:
        # Check all extracted rows and receipts, even for sources with no usable transits.
        filters = None
    rows = project_rows(data, f"esa/{product}", columns, optional=True, filters=filters)
    if candidate_ids is not None:
        from .fetch_routed import candidate_receipts

        candidate_receipts(data, product, rows, candidate_ids)
    return rows


def measurements(data, rows, *, candidate_ids=None):
    """Use epoch astrometry only as independent calibration, never packet astrometry."""
    by_key = {transit_key(row): {} for row in rows if events.finite_value(row["g_time"]) is not None}
    for row in esa_rows(data, "ast", {**KEY, "scan_pos_angle": LF}, {sid for sid, _ in by_key}, candidate_ids):
        values = by_key.get(transit_key(row))
        if values is not None:
            angle, _ = events.scan_angle(row)
            if angle is not None:
                values.setdefault("esa/ast", {})[angle] = None
    for row in rows:
        if (row.get("scan_angle_provenance", MEASURED) in (None, MEASURED)
                and events.finite_value(row["scan_pos_angle"]) is not None and transit_key(row) in by_key):
            values = by_key[transit_key(row)]
            if not values:
                values["events"] = {row["scan_pos_angle"]: None}
    return by_key


def requests_for(data, *, uniform=False, comparison=False):
    candidate = uniform and not comparison
    candidate_ids = None
    if candidate:
        from . import candidates as roster

        candidate_ids, _ = roster.read_roster_sets(data / "candidates" / "candidates.parquet")
    columns = {**KEY, "g_time": F, "scan_pos_angle": F, "valid": B}
    if uniform:
        columns["origin"] = S
    rows = project_rows(data, "events/lightcurve", columns)
    if uniform:
        require_event_origins(rows, candidate=candidate)
        for row in rows:
            row["scan_pos_angle"] = None  # Never calibrate against persisted derived angles.
    measured = measurements(data, rows, candidate_ids=candidate_ids)
    by_source = defaultdict(list)
    for row in rows:
        key = transit_key(row)
        values = measured.get(key)
        if (uniform and events.finite_value(row["g_time"]) is not None
                or row["valid"] or values or events.finite_value(row["scan_pos_angle"]) is not None):
            row["measured"] = values or {}
            if events.finite_value(row["scan_pos_angle"]) is None:
                angles = row["measured"]
                preferred = angles.get("esa/ast") or {}
                row["scan_pos_angle"] = next(iter(preferred), None)
            by_source[key[0]].append(row)
    sources = {}
    columns = {"source_id": I, **dict.fromkeys(("ra", "dec", "ref_epoch", "pmra", "pmdec"), F)}
    for source in esa_rows(data, "source", columns, by_source, candidate_ids):
        sid = source["source_id"]
        if sid in sources:
            raise ValueError(f"Duplicate ESA source row for {sid}")
        sources[sid] = source

    wanted = []
    for sid, group in sorted(by_source.items()):
        position_requests(sources.get(sid, {}), group)
        wanted.extend(group)
    if len({transit_key(row) for row in wanted}) != len(wanted) or any(
            sid is None or sid <= 0 or tid is None or tid <= 0 for sid, tid in map(transit_key, wanted)):
        raise ValueError("Invalid or duplicate scan-law transit identity")
    return wanted


def _precompute_basis(vec):
    """Precompute scalar (hypot, east, north) tuple matching local_basis(vec) bit-for-bit."""
    x, y, z = float(vec[0]), float(vec[1]), float(vec[2])
    h = float(np.hypot(vec[0], vec[1]))
    if h <= PROJECTION_EPS:
        return (h, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    ex, ey, ez = -y / h, x / h, 0.0 / h
    return (h, ex, ey, ez, y * ez - z * ey, z * ex - x * ez, x * ey - y * ex)


def position_requests(source, rows):
    """Attach the same propagated (or catalogue fallback) vectors for either runner."""
    ra, dec = (events.finite_value(source.get(name)) for name in ("ra", "dec"))
    dated = [row for row in rows if events.finite_value(row["g_time"]) is not None]
    if dated and ra is not None and dec is not None and -90 <= dec <= 90:
        if all(events.finite_value(source.get(name)) is not None for name in ("ref_epoch", "pmra", "pmdec")):
            positions = events.positions(source, dated)
            ras = np.fromiter((p[0] for p in positions), dtype=float, count=len(positions))
            decs = np.fromiter((p[1] for p in positions), dtype=float, count=len(positions))
            vecs = vectors(ras, decs)
            for row, vec in zip(dated, vecs, strict=True):
                row["position"] = vec
                row["_basis"] = _precompute_basis(vec)
        else:
            vec = vectors(ra, dec)
            basis = _precompute_basis(vec)
            for row in dated:
                row["position"] = vec
                row["_basis"] = basis


def vectors(ra, dec):
    ra, dec = np.deg2rad(ra), np.deg2rad(dec)
    return np.stack((np.cos(dec) * np.cos(ra), np.cos(dec) * np.sin(ra), np.sin(dec)), axis=-1)


def fovs(row):
    decoded = cfg.fov(row["transit_id"])
    return (decoded,) if decoded in FOVS else FOVS


def target_times(rows):
    times = defaultdict(list)
    for row in rows:
        if "position" in row:
            for fov in fovs(row):
                times[fov].append(row["g_time"])
    return {fov: np.unique(times[fov]) for fov in FOVS}


def read_samples(path, times, parts, *, validate_all=False):
    """Project FoV columns and retain samples near requested times, including file boundaries."""
    with pq.ParquetFile(path) as parquet:
        for fov, wanted in times.items():
            if not validate_all and not len(wanted):
                continue
            names = [f"{name}_fov{fov}" for name in ("bjd", "ra", "dec", "scan_angle")]
            if any(parquet.schema_arrow.names.count(name) != 1
                   or not pa.types.is_floating(parquet.schema_arrow.field(name).type) for name in names):
                raise ValueError(f"Missing or non-floating scan-law columns for FoV {fov}")
            if not len(wanted):
                continue
            column = parquet.schema.names.index(names[0])
            groups = []
            for group in range(parquet.num_row_groups):
                stats = parquet.metadata.row_group(group).column(column).statistics
                if (stats is not None and stats.has_min_max
                        and math.isfinite(stats.min) and math.isfinite(stats.max)):
                    start = np.searchsorted(wanted, stats.min - READ_WINDOW_D)
                    if start == len(wanted) or wanted[start] > stats.max + READ_WINDOW_D:
                        continue
                groups.append(group)
            for batch in parquet.iter_batches(columns=names, row_groups=groups):
                bjd = batch.column(0).to_numpy(zero_copy_only=False).astype(np.float64)
                near = np.searchsorted(wanted, bjd - READ_WINDOW_D)
                keep = ((near < len(wanted)) & (wanted[np.minimum(near, len(wanted) - 1)] <= bjd + READ_WINDOW_D))
                if keep.any():
                    values = np.column_stack([bjd[keep], *(column.to_numpy(zero_copy_only=False).astype(np.float64)[keep]
                                                           for column in batch.columns[1:])])
                    # Keep time slots with missing angle/centre so they cannot silently bridge a gap.
                    parts[fov].append(values)


class _Track(tuple):
    """3-tuple (times, centres, angles) carrying precomputed static segment arrays."""

    def __new__(cls, times, centres, angles, segments):
        self = super().__new__(cls, (times, centres, angles))
        self.segments = segments
        return self


def _cross3(a, b):
    """Exact 3-vector cross product without np.cross axis-normalization overhead."""
    return np.stack((
        a[..., 1] * b[..., 2] - a[..., 2] * b[..., 1],
        a[..., 2] * b[..., 0] - a[..., 0] * b[..., 2],
        a[..., 0] * b[..., 1] - a[..., 1] * b[..., 0],
    ), axis=-1)


def _precompute_segments(times, centres, angles):
    """Precompute static track segment geometry once per FoV."""
    if len(times) < 2:
        return None
    start, end = centres[:-1], centres[1:]
    normal = _cross3(start, end)
    norm = np.linalg.norm(normal, axis=1)
    dot = np.einsum("ij,ij->i", start, end)
    span = np.arctan2(norm, dot)
    tangent = _cross3(normal, start)
    gap = np.diff(times)
    valid = (np.isfinite(norm) & (norm > 0) & ((dot >= 0) | (norm > PROJECTION_EPS))
             & np.isfinite(angles[:-1]) & np.isfinite(angles[1:])
             & (gap > 0) & (gap <= MATCH_WINDOW_D))
    del dot
    unit_normal = np.empty_like(normal)
    roll = np.zeros_like(gap)
    delta = np.zeros_like(gap)
    if valid.any():
        unit_normal[valid] = normal[valid] / norm[valid, None]
        del normal
        with np.errstate(divide="ignore", invalid="ignore"):
            north, east = local_basis(centres)
            pa_rad = np.deg2rad(angles)[..., None]
            heading = np.cos(pa_rad) * north + np.sin(pa_rad) * east
            del north, east, pa_rad
            un_v = unit_normal[valid]
            s_v = start[valid]
            t_s = _cross3(un_v, s_v)
            cw_s = _cross3(t_s, s_v)
            h_s = heading[:-1][valid]
            r_s = np.rad2deg(np.arctan2(np.sum(h_s * cw_s, axis=-1), np.sum(h_s * t_s, axis=-1)))
            roll[valid] = r_s
            del s_v, t_s, cw_s, h_s
            e_v = end[valid]
            t_e = _cross3(un_v, e_v)
            cw_e = _cross3(t_e, e_v)
            h_e = heading[1:][valid]
            r_e = np.rad2deg(np.arctan2(np.sum(h_e * cw_e, axis=-1), np.sum(h_e * t_e, axis=-1)))
            delta[valid] = circular_delta(r_e, r_s, FULL_TURN_DEG)
            del heading, un_v, e_v, t_e, cw_e, h_e, r_e, r_s
    else:
        del normal
    seg_usable = valid & (np.abs(delta) < AXIS_TURN_DEG)
    return unit_normal, norm, span, tangent, gap, valid, roll, delta, seg_usable


def tracks(parts):
    """Consume the chunks, keeping only contiguous time, centre and angle arrays."""
    result = {}
    for fov in tuple(parts):
        chunks = parts.pop(fov)
        if not chunks:
            continue
        samples = np.concatenate(chunks)
        del chunks
        if np.any(np.diff(samples[:, 0]) < 0):
            samples = samples[np.argsort(samples[:, 0], kind="stable")]
        if np.any(np.diff(samples[:, 0]) == 0):
            raise ValueError(f"Duplicate scan-law BJD for FoV {fov}")
        times = np.ascontiguousarray(samples[:, 0])
        centres = vectors(samples[:, 1], samples[:, 2])
        angles = np.ascontiguousarray(samples[:, 3])
        del samples
        result[fov] = _Track(times, centres, angles, _precompute_segments(times, centres, angles))
    return result


def circular_delta(a, b, turn):
    return (a - b + turn / 2) % turn - turn / 2


def local_basis(centre):
    """Recover the north/east basis from an ICRS vector made by vectors()."""
    if centre.ndim == 1:
        x, y, z = float(centre[0]), float(centre[1]), float(centre[2])
        h = float(np.hypot(centre[0], centre[1]))
        ex, ey, ez = -y / h, x / h, 0.0 / h
        east = np.array((ex, ey, ez))
        north = np.array((y * ez - z * ey, z * ex - x * ez, x * ey - y * ex))
        return north, east
    x, y = centre[..., 0], centre[..., 1]
    east = np.stack((-y, x, np.zeros_like(x)), axis=-1) / np.hypot(x, y)[..., None]
    return _cross3(centre, east), east


def endpoint_roll(centre, angle, normal):
    """Signed rotation from track tangent to commanded heading, north through east."""
    north, east = local_basis(centre)
    pa_rad = np.deg2rad(angle)[..., None]
    heading = np.cos(pa_rad) * north + np.sin(pa_rad) * east
    tangent = _cross3(normal, centre)
    clockwise = _cross3(tangent, centre)
    return np.rad2deg(np.arctan2(np.sum(heading * clockwise, axis=-1), np.sum(heading * tangent, axis=-1)))


def passage(track, time, target, fov, *, _basis=None):
    """Find segment or interior vertex passages and evaluate the heading at the source."""
    if track is None:
        return []
    if _basis is None:
        h = float(np.hypot(target[0], target[1]))
        if h <= PROJECTION_EPS:
            # A source exactly at a celestial pole has no unique meridian.
            return []
    elif _basis[0] <= PROJECTION_EPS:
        return []
    times, centres, angles = track
    lo = np.searchsorted(times, time - READ_WINDOW_D)
    hi = np.searchsorted(times, time + READ_WINDOW_D, side="right")
    if hi - lo < 2:
        return []
    segments = track.segments if isinstance(track, _Track) else None
    if segments is None:
        segments = _precompute_segments(times, centres, angles)
    unit_normal, norm, span, tangent, gap, valid, roll, delta, seg_usable = segments
    end_idx = hi - 1
    ts, cs, pa_deg = times[lo:hi], centres[lo:hi], angles[lo:hi]
    start = cs[:-1]
    s_norm = norm[lo:end_idx]
    s_span = span[lo:end_idx]
    s_tangent = tangent[lo:end_idx]
    s_usable = seg_usable[lo:end_idx]
    # The tangent need not be normalised before atan2 if its denominator has the same scale.
    along = np.arctan2(s_tangent @ target, (start @ target) * s_norm)
    keep = s_usable & (along >= -PROJECTION_EPS) & (along <= s_span + PROJECTION_EPS)
    # At a convex bend the closest point can be the shared endpoint of two segments.
    v_cand = (along[:-1] > s_span[:-1] + PROJECTION_EPS) & (along[1:] < -PROJECTION_EPS)
    has_vertex = bool(v_cand.any())
    if has_vertex:
        vertices = np.flatnonzero(v_cand & s_usable[:-1] & s_usable[1:]) + 1
        has_vertex = bool(vertices.size)
    else:
        vertices = None
    keep_idx = np.flatnonzero(keep) if keep.any() else None
    if keep_idx is None and not has_vertex:
        return []
    s_unit_normal = unit_normal[lo:end_idx]
    if not has_vertex and keep_idx.size == 1:
        k = int(keep_idx[0])
        frac = float(along[k]) / float(s_span[k])
        if frac < 0.0:
            frac = 0.0
        elif frac > 1.0:
            frac = 1.0
        idx = lo + k
        dt_val = (float(times[idx]) - time + frac * float(gap[idx])) * SECONDS_PER_DAY
        ax = unit_normal[idx]
        tx, ty, tz = float(target[0]), float(target[1]), float(target[2])
        ax0, ax1, ax2 = float(ax[0]), float(ax[1]), float(ax[2])
        abs_sine = abs(ax0 * tx + ax1 * ty + ax2 * tz)
        if abs_sine > 1.0:
            abs_sine = 1.0
        dist_deg = math.degrees(math.asin(abs_sine))
        roll_val = float(roll[idx]) + frac * float(delta[idx])
        if _basis is None:
            ex, ey, ez = -ty / h, tx / h, 0.0 / h
            nx, ny, nz = ty * ez - tz * ey, tz * ex - tx * ez, tx * ey - ty * ex
        else:
            _, ex, ey, ez, nx, ny, nz = _basis
        st0 = ax1 * tz - ax2 * ty
        st1 = ax2 * tx - ax0 * tz
        st2 = ax0 * ty - ax1 * tx
        ang = (math.degrees(math.atan2(st0 * ex + st1 * ey + st2 * ez,
                                       st0 * nx + st1 * ny + st2 * nz)) + roll_val) % FULL_TURN_DEG
        if ang == FULL_TURN_DEG:
            ang = 0.0
        return [(dist_deg, dt_val, fov, ang)]

    if keep_idx is not None:
        s_gap = gap[lo:end_idx]
        s_roll = roll[lo:end_idx]
        s_delta = delta[lo:end_idx]
        fraction = np.clip(along[keep_idx] / s_span[keep_idx], 0, 1)
        dt = (ts[keep_idx] - time + fraction * s_gap[keep_idx]) * SECONDS_PER_DAY
        axes = s_unit_normal[keep_idx]
        sine = axes @ target
        distance = np.arcsin(np.clip(np.abs(sine), 0, 1))
        rolls = s_roll[keep_idx] + fraction * s_delta[keep_idx]
    else:
        dt = np.empty(0, dtype=float)
        distance = np.empty(0, dtype=float)
        axes = np.empty((0, 3), dtype=float)
        rolls = np.empty(0, dtype=float)

    if has_vertex:
        # The bisector is tangent to the shared centre. Use the heading recorded at that sample.
        bisector = s_unit_normal[vertices - 1] + s_unit_normal[vertices]
        nonzero = np.linalg.norm(bisector, axis=1) > PROJECTION_EPS
        vertices, bisector = vertices[nonzero], bisector[nonzero]
        if vertices.size:
            centres_at_vertex = cs[vertices]
            separation = np.arctan2(np.linalg.norm(_cross3(centres_at_vertex, target), axis=1),
                                    centres_at_vertex @ target)
            dt = np.concatenate((dt, (ts[vertices] - time) * SECONDS_PER_DAY))
            distance = np.concatenate((distance, separation))
            axes = np.concatenate((axes, bisector))
            rolls = np.concatenate((rolls, endpoint_roll(centres_at_vertex, pa_deg[vertices], bisector)))
        elif keep_idx is None:
            return []

    north, east = local_basis(target)
    source_tangent = _cross3(axes, target)
    angle = (np.rad2deg(np.arctan2(source_tangent @ east, source_tangent @ north)) + rolls) % FULL_TURN_DEG
    angle[angle == FULL_TURN_DEG] = 0.
    return [(float(d), float(t), fov, float(a)) for d, t, a in zip(np.rad2deg(distance), dt, angle, strict=True)]


def derive(row, scan_tracks):
    if "position" not in row:
        return None, None, None, None, "no source position or G time"
    target = row["position"]
    basis = row.get("_basis")
    choices = [item for fov in fovs(row)
               for item in passage(scan_tracks.get(fov), row["g_time"], target, fov, _basis=basis)]
    if not choices:
        return None, None, None, None, "no bracketed along-scan passage"
    eligible = [item for item in choices if item[0] <= cfg.SCAN_LAW_MAX_DISTANCE_DEG
                and abs(item[1]) <= cfg.SCAN_LAW_MAX_DT_S]
    distance, dt, fov, angle = min(eligible or choices, key=lambda item: (item[0], abs(item[1]), item[2]))
    if not eligible:
        return None, fov, distance, dt, "distance or time limit exceeded"
    return angle, fov, distance, dt, None


def validation(pairs, *, matched_transits, unmatched, missing_matches, error=None):
    report = dict(passed=False, n_pairs=len(pairs), n_matched_measured_transits=matched_transits,
                  n_unmatched_measured_transits=unmatched, misses=dict(missing_matches),
                  paired_by_origin=dict(Counter(origin for _, _, origin in pairs)),
                  median_limit_deg=cfg.SCAN_LAW_MAX_MEDIAN_DEG, p99_limit_deg=cfg.SCAN_LAW_MAX_P99_DEG,
                  gate_modulo_deg=AXIS_TURN_DEG, angle_unit="deg", angle_convention="north through east",
                  documentation=ANGLE_DOC)
    for turn in (FULL_TURN_DEG, AXIS_TURN_DEG):
        differences = np.abs([circular_delta(a, b, turn) for a, b, _ in pairs])
        report[f"modulo_{turn}"] = dict(median_abs_deg=float(np.median(differences)) if pairs else None,
                                       p99_abs_deg=float(np.percentile(differences, 99)) if pairs else None)
    axis = report[f"modulo_{AXIS_TURN_DEG}"]
    if error:
        report["reason"] = error
    elif not pairs:
        report["reason"] = "No eligible transits overlap measured epoch astrometry."
    else:
        report["passed"] = (axis["median_abs_deg"] <= cfg.SCAN_LAW_MAX_MEDIAN_DEG
                            and axis["p99_abs_deg"] <= cfg.SCAN_LAW_MAX_P99_DEG)
        report["reason"] = ("The modulo-180 validation limits were met." if report["passed"]
                            else "The modulo-180 median or 99th percentile exceeded its limit.")
    return report


def resolve(wanted, scan_tracks, error=None):
    rows, pairs, misses = [], [], Counter()
    matched_transits = unmatched = 0
    for row in wanted:
        angle, fov, distance, dt, missing = derive(row, scan_tracks)
        if missing:
            misses[missing] += 1
        measured = row["scan_pos_angle"]
        controls = row["measured"]
        if controls and angle is None:
            unmatched += 1
        elif controls:
            matched_transits += 1
            pairs.extend((angle, value, origin) for origin, values in controls.items() for value in values)
        decoded = cfg.fov(row["transit_id"])
        rows.append(dict(source_id=row["source_id"], transit_id=row["transit_id"], g_time=row["g_time"],
                         fov=fov if fov is not None else decoded if decoded in FOVS else None,
                         scan_pos_angle=angle if measured is None else measured, distance_deg=distance, dt_s=dt,
                         provenance=MEASURED if measured is not None else DERIVED if angle is not None else None))
    report = validation(pairs, matched_transits=matched_transits, unmatched=unmatched, missing_matches=misses,
                        error=error)
    for row in rows:
        if not report["passed"] and row["provenance"] == DERIVED:
            row.update(scan_pos_angle=None, provenance=None)
    report["angles_by_provenance"] = dict(Counter(row["provenance"] for row in rows if row["provenance"]))
    report["n_transits"] = len(rows)
    return rows, report


def write_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
    temporary.replace(path)


def write_result(out, rows, report):
    temporary = out / "angles.tmp"
    pq.write_table(pa.Table.from_pylist(rows, schema=ANGLE_SCHEMA), temporary, compression="zstd")
    temporary.replace(out / "angles.parquet")
    write_json(out / "validation.json", report)


def load_tracks(out, times, prefix, maximum, log):
    from . import fetch_esa_full as full, fetch_routed
    from threading import Event

    parts = defaultdict(list)
    product = full.PRODUCTS["CommandedScanLaw"]
    entry = dict(utc=datetime.now(timezone.utc).isoformat(), status="FAILED",
                 urls=[product.base + name for name in full.INDEX_NAMES])
    log.append(entry)
    with (fetch_routed.private_workspace(out, out.parent, prefix="scan-law-work-") as scratch,
          egress.Session("bulk_complete_file") as session):
        indexes = {name: full.fetch_index(session, name, Event(), product) for name in full.INDEX_NAMES}
        files = [(region, ScanFile(item.path, item.size, item.md5))
                 for region, selected in session.authorize_bulk(product, indexes).items() for item in selected]
        if len(files) != N_FILES or len({partition for partition, _ in files}) != N_FILES:
            raise ValueError(f"Expected {N_FILES} distinct ESA commanded scan-law files")
        entry.update(status="RETURNED", files=len(files))
        path = Path(scratch) / "scan_law.parquet"
        for _, file in sorted(files):
            url = file.object_url(prefix)
            entry = dict(utc=datetime.now(timezone.utc).isoformat(), status="FAILED", url=file.url,
                         bucket_object=url, bytes=file.size, md5=file.md5)
            log.append(entry)
            digest, used = bulk.materialize(session, file, url, path, maximum)
            maximum -= used
            entry.update(sha256=digest, downloaded_bytes=used)
            read_samples(path, times, parts)
            entry.update(status="RETURNED" if used else "REUSED")
            path.unlink()
    return tracks(parts)


def build(data, prefix, maximum):
    from . import fetch_esa_full as full

    out = data / "scan_law"
    out.mkdir(parents=True, exist_ok=True)
    wanted = requests_for(data)
    times, log = target_times(wanted), []
    scan_tracks, error = {}, None
    try:
        if any(len(values) for values in times.values()):
            scan_tracks = load_tracks(out, times, prefix, maximum, log)
    except Exception as exc:
        error = f"Commanded scan-law input failed: {exc}"
        if log and log[-1]["status"] == "FAILED":
            log[-1]["reason"] = error
        if not (isinstance(exc, (egress.RequestException, bulk.StreamError, bulk.IncompleteTransfer))
                or isinstance(exc, full.TransferFailed) and isinstance(exc.__cause__, egress.RequestException)):
            # Stop the rebuild, but replace any stale angles with this run's measured values.
            write_result(out, *resolve(wanted, {}, error))
            raise
    finally:
        write_json(out / "requests.json", log)
    rows, report = resolve(wanted, scan_tracks, error)
    write_result(out, rows, report)
    print(json.dumps(report, sort_keys=True))
    return int(error is not None)


UNIFORM = "commanded_uniform"


def staged_tracks(archive, times):
    """Read only the nine indexed, generation-pinned ESA bucket files."""
    from .fetch_bucket import Ranges, Unavailable

    product = "CommandedScanLaw"
    partitions = archive.index(product).regions
    if len(partitions) != N_FILES or any(len(files) != 1 for files in partitions.values()):
        raise Unavailable(f"Expected {N_FILES} complete staged commanded scan-law files")
    parts, receipts = defaultdict(list), []
    files = [archive.verify(product, partition[0]) for _, partition in sorted(partitions.items())]
    for file in files:
        with pa.PythonFile(Ranges(archive.store, file)) as stream:
            read_samples(stream, times, parts, validate_all=True)
        receipts.append(file.provenance())
    return tracks(parts), receipts


def uniform_angles(wanted, scan_tracks, error=None):
    rows, pairs, misses = [], [], Counter()
    matched, unmatched = 0, 0
    for row in wanted:
        angle, fov, distance, dt, reason = derive(row, scan_tracks)
        if reason:
            misses[reason] += 1
        measured = row["measured"]
        if measured and angle is not None:
            matched += 1
            pairs.extend((angle, value, origin) for origin, values in measured.items() for value in values)
        elif measured:
            unmatched += 1
        decoded = cfg.fov(row["transit_id"])
        rows.append(dict(source_id=row["source_id"], transit_id=row["transit_id"], g_time=row["g_time"],
                         fov=fov if fov is not None else decoded if decoded in FOVS else None,
                         scan_pos_angle=angle, distance_deg=distance, dt_s=dt,
                         provenance=DERIVED if angle is not None else None))
    report = validation(pairs, matched_transits=matched, unmatched=unmatched, missing_matches=misses, error=error)
    return rows, report


def apply_uniform(data, curves, marked, *, require_validation=False):
    """Materialize the same commanded product in both event tables, without a measured fallback."""
    out = data / "scan_law"
    report = json.loads((out / "validation.json").read_text(encoding="utf-8"))
    if report.get("mode") != UNIFORM:
        raise ValueError("Event angle materialization requires commanded-only provenance")
    rows = project_rows(data, "scan_law/angles", {field.name: field.type for field in ANGLE_SCHEMA})
    by_key = {transit_key(row): row for row in rows}
    curve_index = {transit_key(row): row for row in curves}
    if len(by_key) != len(rows) or len(curve_index) != len(curves) or by_key.keys() - curve_index.keys():
        raise ValueError("Foreign or duplicate commanded scan-law transit")
    for key, row in curve_index.items():
        solution = by_key.get(key)
        angle, reason = None, None
        if solution is not None:
            if solution["g_time"] != row["g_time"] or solution["provenance"] not in (DERIVED, None):
                raise ValueError(f"Commanded scan-law time or provenance differs for {key}")
            angle = events.finite_value(solution["scan_pos_angle"])
            if (angle is not None) != (solution["provenance"] == DERIVED):
                raise ValueError(f"Commanded scan-law angle/provenance mismatch for {key}")
        if (require_validation and not report["passed"]) or report.get("numeric_validation_failed"):
            angle = None
            reason = "Commanded scan-law validation did not pass. " + report.get(
                "numeric_validation_reason", report["reason"])
        elif angle is None:
            reason = report.get("input_error") or "No eligible commanded scan-law match for the transit."
        row.update(scan_pos_angle=angle, scan_angle_provenance=DERIVED if angle is not None else None,
                   scan_angle_reason=reason)
    for row in marked:
        for field in ("scan_pos_angle", "scan_angle_provenance", "scan_angle_reason"):
            row[field] = curve_index[transit_key(row)][field]


def build_uniform(data, *, reference=None, archive=None):
    """Apply one verified commanded product to candidate, control and training event tables."""
    from .fetch_routed import configured
    from .fetch_bucket import Unavailable

    candidate = reference is None
    wanted = requests_for(data, uniform=True, comparison=not candidate)
    curves, marked = [pq.read_table(data / "events" / f"{name}.parquet").to_pylist()
                      for name in ("lightcurve", "marked")]
    require_event_origins(curves, candidate=candidate)
    require_event_origins(marked, candidate=candidate)
    ev_summary_path = data / "events/summary.json"
    pre_stage1 = calibration_receipt.verify_events_outputs(data) if ev_summary_path.is_file() else None
    if archive is None:
        route = configured()
        if route is None:
            raise ValueError("Commanded scan-law inputs require REBUILD_BUCKET_SOURCE")
        archive = route.archive
    error, receipts, scan_tracks = None, [], {}
    try:
        scan_tracks, receipts = staged_tracks(archive, target_times(wanted))
    except Unavailable as exc:
        if candidate:
            # A required candidate product that cannot be verified must stop the rebuild.
            raise
        error = str(exc)
    rows, report = uniform_angles(wanted, scan_tracks, error)
    failures = [report["reason"]] if not report["passed"] and report["n_pairs"] > 0 else []
    if reference is not None:
        shared = json.loads((reference / "scan_law/validation.json").read_text(encoding="utf-8"))
        if shared.get("mode") != UNIFORM or (error is None and shared.get("staged_files") != receipts):
            raise ValueError("Scan-law cohort does not use the same staged files as the candidate run")
        if not shared["passed"] and shared["n_pairs"] > 0:
            failures.append(shared["reason"])
        if error is None:
            local = report.copy()
            report.update({field: shared[field] for field in local})
            report.update(reference="candidate run", local_calibration=local)
    report.update(mode=UNIFORM, staged_files=receipts, input_error=error,
                  numeric_validation_failed=bool(failures))
    if failures:
        reason = " ".join(dict.fromkeys(failures))
        report.update(passed=False, reason=reason, numeric_validation_reason=reason)
        for row in rows:
            row.update(scan_pos_angle=None, provenance=None)
    report["angles_by_provenance"] = dict(Counter(row["provenance"] for row in rows if row["provenance"]))
    report["n_transits"] = len(rows)
    out = data / "scan_law"
    out.mkdir(parents=True, exist_ok=True)
    write_result(out, rows, report)
    apply_uniform(data, curves, marked)
    from .fetch_esa import write_table

    for name, values in (("lightcurve", curves), ("marked", marked)):
        write_table(data / "events" / f"{name}.parquet", pa.Table.from_pylist(values, schema=events.OUTPUTS[name]))
    if pre_stage1 is not None:
        ev_summary = json.loads(ev_summary_path.read_text(encoding="utf-8"))
        ev_prov = ev_summary["provenance"]
        existing_mat = ev_prov.get("scan_law_materialized")
        prev_mat = existing_mat if isinstance(existing_mat, dict) else {}
        ev_prov["scan_law_materialized"] = {
            "pre_lightcurve_sha256": prev_mat.get("pre_lightcurve_sha256") or pre_stage1["outputs"]["lightcurve_sha256"],
            "pre_marked_sha256": prev_mat.get("pre_marked_sha256") or pre_stage1["outputs"]["marked_sha256"],
            "validation_sha256": calibration_receipt.file_sha256(out / "validation.json"),
            "angles_sha256": calibration_receipt.file_sha256(out / "angles.parquet"),
        }
        ev_prov["outputs"]["lightcurve_sha256"] = calibration_receipt.file_sha256(data / "events/lightcurve.parquet")
        ev_prov["outputs"]["marked_sha256"] = calibration_receipt.file_sha256(data / "events/marked.parquet")
        write_json(ev_summary_path, ev_summary)
    print(json.dumps(report, sort_keys=True))
    return int(error is not None)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--bucket-prefix", required=True)
    parser.add_argument("--max-gb", type=float, required=True)
    parser.add_argument("--uniform", action="store_true", help="Use only verified staged commanded angles")
    args = parser.parse_args(argv)
    try:
        prefix = release_prefix(args.bucket_prefix)
    except ValueError as exc:
        parser.error(f"--bucket-prefix: {exc}")
    maximum = args.max_gb * GB
    if not math.isfinite(maximum) or maximum < 0:
        parser.error("--max-gb must be finite and nonnegative")
    return build_uniform(args.data) if args.uniform else build(args.data, prefix, int(maximum))


def cli(argv=None):
    try:
        return main(argv)
    except VolumeStop as exc:
        print(exc, file=sys.stderr)
        return 2
    except Exception:
        # Exit 1 is reserved for unavailable inputs that do not halt the rebuild.
        traceback.print_exc()
        return 3
