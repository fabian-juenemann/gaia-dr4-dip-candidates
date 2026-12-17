"""Inject a preregistered artefact into one host, offline.

python -B -m cat1.inject --data DATA --type colour --depth 0.2 --seed 42

Reads DATA/transits.parquet and writes DATA/inject/{transits.parquet,private_key.json}.
Use --sample-depth to draw from DATA/depths.npy instead of supplying --depth.
Use --design ai-error-rate to enable the preregistered scan-angle to colour move.
"""

if __name__ == "__main__":
    from cat1.inject import main

    raise SystemExit(main())

import argparse
import json
import math
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import config, tier_evidence


BANDS = ("g", "bp", "rp")
PROC_FLAGS = ("phot_ccd_proc_flags_any", "transit_proc_flags")
TYPES = ("colour", "scan_angle", "flagged", "single_fov")
HALF_TURN_DEG = 180.0
TRANSIT_SCHEMA = pa.schema([
    ("item_id", pa.string()), ("transit_index", pa.int32()),
    pa.field("time_tcb", pa.float64(), metadata={"unit": f"days, {config.TIME_SCALE}"}),
    ("fov", pa.int8()), ("scan_angle_deg", pa.float64()),
    *((f"{band}_{key}", pa.float64()) for band in BANDS for key in ("flux", "flux_error")),
    ("valid_g", pa.bool_()), ("transit_acq_flags", pa.int64()),
    ("transit_proc_flags", pa.int64()), ("phot_ccd_proc_flags_any", pa.int64()),
    ("marked", pa.bool_()),
])


def sample_depth(measured_depths, rng):
    """Draw uniformly from supplied depths, retaining repeats and rejecting invalid pools."""
    message = "Measured depths must be a nonempty 1-D real numeric array of finite values in (0, 1)."
    depths = np.asarray(measured_depths)
    if depths.ndim != 1 or not depths.size or depths.dtype.kind not in "iuf":
        raise ValueError(message)
    depths = depths.astype(np.float64, copy=False)
    if not np.all((0 < depths) & (depths < 1)):
        raise ValueError(message)
    return float(rng.choice(depths))


def _finite(value):
    return value is not None and math.isfinite(value)


def _valid(row):
    return row["valid_g"] and _finite(row["time_tcb"]) and all(
        _finite(row[key]) and row[key] > 0 for key in ("g_flux", "g_flux_error")
    )


def _time(row):
    return row["time_tcb"]


def _next_scan_positions(times):
    if not times:
        return []
    tier_evidence.scan_indices(times)
    n = len(times)
    after = [n] * n
    j = 0
    for i, t_i in enumerate(times):
        if j <= i:
            j = i + 1
        while j < n and tier_evidence.scan_indices((t_i, times[j]))[-1] == 1:
            j += 1
        after[i] = j
    return after


def _choose_scans(rows, rng):
    """Draw a uniform feasible count, then a uniform subset for that count.

    With one marked transit per scan, successive marks must fall in distinct
    anchored scans. Count feasible suffixes to sample without rejection or
    enumerating all triplets. Rows must be in time order.
    """
    times = [_time(row) for row in rows]
    n = len(times)
    after = _next_scan_positions(times)
    ways = [[1] * (n + 1)]
    for _ in range(3):
        fewer = ways[-1]
        counts = [0] * (n + 1)
        for i in reversed(range(n)):
            counts[i] = counts[i + 1] + fewer[after[i]]
        ways.append(counts)
    if not ways[2][0]:
        return []
    count = int(rng.integers(2, 4)) if ways[3][0] else 2
    rank = int(rng.integers(ways[count][0]))
    i, selected = 0, []
    while count:
        take = ways[count - 1][after[i]]
        if rank < take:
            selected.append(rows[i]["transit_index"])
            i = after[i]
            count -= 1
        else:
            rank -= take
            i += 1
    return selected


def _colour(valid, rng):
    chosen = _choose_scans(valid, rng)
    return chosen, None if chosen else "Colour needs valid G transits in at least two distinct scans."


def _scan_angle(valid, rng):
    rows = [row for row in valid if _finite(row["scan_angle_deg"])]
    if not rows:
        return [], "Scan angle needs valid G transits with measured scan angles."
    times = np.array([_time(row) for row in rows])
    angles = np.mod([row["scan_angle_deg"] for row in rows], HALF_TURN_DEG)

    def near(angle):
        delta = np.abs(angles - angle)
        return np.minimum(delta, HALF_TURN_DEG - delta) <= config.ANGLE_NEAR_DEG

    refs = []
    for i, angle in enumerate(angles):
        matched = times[near(angle)]
        # The earliest marked transit anchors the first scan, not the reference.
        if tier_evidence.scan_indices(matched)[-1] >= 2:
            refs.append(i)
    if not refs:
        return [], "No valid G reference transit has a match in a distinct scan within 10 degrees modulo 180."
    ref = refs[rng.integers(len(refs))]
    return [row["transit_index"] for row, keep in zip(rows, near(angles[ref]), strict=True) if keep], None


def _flagged(valid, rng):
    chosen = _choose_scans([row for row in valid if any(row[key] not in (None, 0) for key in PROC_FLAGS)], rng)
    return chosen, None if chosen else (
        "Flagged needs valid G transits with nonzero photometric CCD or transit processing flags "
        "in at least two distinct scans."
    )


def _rotations(rows):
    ordered = list(rows)
    if not ordered:
        return
    groups = tier_evidence.scan_indices(_time(row) for row in ordered)
    rotation, current = [], None
    for row, group in zip(ordered, groups, strict=True):
        if current is not None and group != current:
            yield rotation
            rotation = []
        rotation.append(row)
        current = group
    if rotation:
        yield rotation


def _single_fov(valid, rng):
    paired = {1: [], 2: []}
    # A missing or invalid partner cannot show that the other FoV stayed unchanged.
    for rotation in _rotations(row for row in valid if row["fov"] in paired):
        if {row["fov"] for row in rotation} == paired.keys():
            for row in rotation:
                paired[row["fov"]].append(row)
    eligible = [rows for rows in paired.values() if rows
                and tier_evidence.scan_indices(_time(row) for row in rows)[-1] >= 2]
    if not eligible:
        return [], "Single FoV needs marks in the same FoV in at least two rotations with valid G in both FoVs."
    rows = eligible[rng.integers(len(eligible))] if len(eligible) > 1 else eligible[0]
    return _choose_scans(rows, rng), None


_SELECT = {"colour": _colour, "scan_angle": _scan_angle, "flagged": _flagged, "single_fov": _single_fov}


def inject(transits, artefact_type, d, rng, *, ai_error_rate=False):
    """Return a new Arrow table and a private record for one host.

    On failure no flux changes, all rows are unmarked and the applied type is
    null. Only the AI error-rate design may move a failed scan-angle host to
    colour, retaining the reason and the same depth in the record.
    """
    if artefact_type not in _SELECT:
        raise ValueError(f"Unknown artefact type: {artefact_type!r}")
    if ai_error_rate and artefact_type not in ("colour", "scan_angle"):
        raise ValueError("The AI error-rate design uses only colour and scan-angle injections.")
    d = float(d)
    if not 0 < d < 1:
        raise ValueError("Injection depth must be finite and in (0, 1).")
    if (len(transits.schema) != len(TRANSIT_SCHEMA)
            or any(transits.schema.get_field_index(field.name) < 0
                   or transits.schema.field(field.name).type != field.type for field in TRANSIT_SCHEMA)):
        raise ValueError("Expected the common per-transit schema.")

    item_ids = set(transits["item_id"].to_pylist())
    if len(item_ids) > 1 or None in item_ids:
        raise ValueError("Transits must belong to one non-null item_id.")
    indices = transits["transit_index"].to_pylist()
    if None in indices or len(set(indices)) != len(indices):
        raise ValueError("transit_index must be non-null and unique within the host.")

    rows = transits.select(["transit_index", "time_tcb", "fov", "scan_angle_deg",
                            "valid_g", "g_flux", "g_flux_error", *PROC_FLAGS]).to_pylist()
    valid = sorted((row for row in rows if _valid(row)), key=lambda row: (_time(row), row["transit_index"]))
    applied_type = artefact_type
    chosen, reason = _SELECT[artefact_type](valid, rng)
    if not chosen and ai_error_rate and artefact_type == "scan_angle":
        chosen, colour_reason = _colour(valid, rng)
        applied_type = "colour"
        reason += " Moved to colour." if chosen else f" Colour also unavailable: {colour_reason}"

    selected = set(chosen)
    marked = pa.array([index in selected for index in indices], type=pa.bool_())
    out = transits.set_column(transits.schema.get_field_index("marked"), transits.schema.field("marked"), marked)
    if chosen:
        bands = BANDS if applied_type in ("scan_angle", "single_fov") else ("g",)
        for band in bands:
            name = f"{band}_flux"
            flux = transits[name]
            changed = pc.if_else(marked, pc.multiply(flux, 1.0 - d), flux)
            out = out.set_column(out.schema.get_field_index(name), out.schema.field(name), changed)
    record = dict(item_id=next(iter(item_ids), None), requested_type=artefact_type,
                  artefact_type=applied_type if chosen else None, transit_indices=chosen, d=d, reason=reason)
    return out, record


def inject_colour(transits, d, rng):
    return inject(transits, "colour", d, rng)


def inject_scan_angle(transits, d, rng, *, ai_error_rate=False):
    return inject(transits, "scan_angle", d, rng, ai_error_rate=ai_error_rate)


def inject_flagged(transits, d, rng):
    return inject(transits, "flagged", d, rng)


def inject_single_fov(transits, d, rng):
    return inject(transits, "single_fov", d, rng)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--type", choices=TYPES, required=True)
    parser.add_argument("--design", choices=("classifier", "ai-error-rate"), default="classifier")
    parser.add_argument("--seed", type=int, required=True)
    depth = parser.add_mutually_exclusive_group(required=True)
    depth.add_argument("--depth", type=float)
    depth.add_argument("--sample-depth", action="store_true")
    args = parser.parse_args(argv)
    try:
        rng = np.random.default_rng(args.seed)
        d = sample_depth(np.load(args.data / "depths.npy", allow_pickle=False), rng) if args.sample_depth else args.depth
        transits = pq.ParquetFile(args.data / "transits.parquet").read()
        out, record = inject(transits, args.type, d, rng, ai_error_rate=args.design == "ai-error-rate")
    except ValueError as exc:
        parser.error(str(exc))
    private = dict(record, seed=args.seed, design=args.design, numpy_version=np.__version__)
    private_json = json.dumps(private, indent=2, allow_nan=False) + "\n"
    folder = args.data / "inject"
    folder.mkdir(exist_ok=True)
    pq.write_table(out, folder / "transits.parquet", compression="zstd")
    (folder / "private_key.json").write_text(private_json, encoding="utf-8", newline="\n")
    return int(record["artefact_type"] is None)
