"""Synthetic dip placement and reviewed detector handoff utilities."""

import ast
from bisect import bisect_left, bisect_right
from collections import defaultdict
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, replace
import hashlib
import json
import math
from numbers import Real
from types import MappingProxyType

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import detector_replay as replay
from .detector_replay import _int64, _source_id_set
from .events import finite_value, positive, valid_g


# A batching buffer in days, not a detector parameter. Exactly representable in binary.
SAFETY_MARGIN_DAYS = 1 / 64
FLUX_COLUMNS = dict(g="g_transit_flux", bp="bp_flux", rp="rp_flux")
GRID_SEED = 2026120703  # PROPOSED
PAIR_GAP_DAYS = 2.0
REGION_GAP_DAYS = 3.0  # PROPOSED


def _finite(value, name):
    if isinstance(value, bool) or not isinstance(value, Real) or not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number")
    return float(value)


def _source_rows(rows, *, name):
    rows = replay._reiterable(rows, name)
    if any(not isinstance(row, Mapping) for row in rows):
        raise ValueError(f"{name} must contain mappings")
    _source_id_set((row.get("source_id") for row in rows), name=name)
    return rows


def injection_rng(seed, source_id):
    """Independent, repeatable host stream. The plan decides what to draw."""
    seed, source_id = _int64(seed, "seed", 0), _int64(source_id, "source_id", 1)
    words = [seed & 0xFFFFFFFF, seed >> 32, source_id & 0xFFFFFFFF, source_id >> 32]
    return np.random.Generator(np.random.PCG64(words))


@dataclass(frozen=True)
class InjectionSpec:
    source_id: int
    seed: int
    t_center: float  # BJD(TCB) minus 2455197.5
    duration_days: float
    depth: float
    band_rule: str
    shape: str
    bp_to_g: float | None = None
    rp_to_g: float | None = None
    ramp_fraction: float | None = None
    second_center: float | None = None

    def __post_init__(self):
        for name, minimum in (("source_id", 1), ("seed", 0)):
            object.__setattr__(self, name, _int64(getattr(self, name), name, minimum))
        for name in ("t_center", "duration_days", "depth", "bp_to_g", "rp_to_g", "ramp_fraction", "second_center"):
            value = getattr(self, name)
            if name in ("t_center", "duration_days", "depth") or value is not None:
                object.__setattr__(self, name, _finite(value, name))
        lo, hi = self.window
        if not (math.isfinite(lo) and lo < self.t_center < hi and math.isfinite(hi)):
            raise ValueError("duration_days must define a finite window on both sides of t_center")
        if self.second_center is not None:
            left, right = self.windows[1]
            if not (self.shape == "box" and math.isfinite(left) and math.isfinite(right)
                    and left < self.second_center < right and left - hi >= PAIR_GAP_DAYS):
                raise ValueError("Two boxes must be in time order with at least 2 d edge-to-edge")
        if not 0 <= self.depth < 1:
            raise ValueError("depth must be in [0, 1)")
        if self.band_rule == "g_only":
            if self.bp_to_g is not None or self.rp_to_g is not None:
                raise ValueError("g_only does not take BP/RP ratios")
        elif self.band_rule == "g_bp_rp":
            if any(r is None or r <= 0 or self.depth * r >= 1 for r in (self.bp_to_g, self.rp_to_g)):
                raise ValueError("g_bp_rp requires positive BP/G and RP/G ratios giving peak depths below 1")
        else:
            raise ValueError("Unknown band_rule")
        if self.shape == "box" and self.ramp_fraction is None:
            return
        if (self.shape == "trapezoid" and self.ramp_fraction is not None
                and 0 < self.ramp_fraction < 0.5 and self.duration_days * self.ramp_fraction > 0):
            return
        raise ValueError("Use box without a ramp, or trapezoid with ramp_fraction in (0, 0.5)")

    @property
    def window(self):
        half = self.duration_days / 2
        return self.t_center - half, self.t_center + half

    @property
    def windows(self):
        if self.second_center is None:
            return (self.window,)
        half = self.duration_days / 2
        return self.window, (self.second_center - half, self.second_center + half)


def _band_profiles(times, spec):
    profile = np.zeros(len(times))
    for lo, hi in spec.windows:
        inside = np.isfinite(times) & (times >= lo) & (times <= hi)
        if spec.shape == "trapezoid":
            ramp = spec.ramp_fraction * spec.duration_days
            t = times[inside]
            profile[inside] = np.minimum(np.minimum(t - lo, hi - t), ramp) / ramp
        else:
            profile[inside] = 1
    return profile


def _band_ratios(spec):
    return {"g": 1.0} if spec.band_rule == "g_only" else {"g": 1.0, "bp": spec.bp_to_g, "rp": spec.rp_to_g}


def inject_dip(source_id, times, transit_ids, fluxes, spec):
    """Return flux arrays and changed transits. Never mutate the supplied arrays.

    This historical decoded-only harness uses G time for all bands.
    """
    if spec is None:
        return fluxes, []
    if not isinstance(spec, InjectionSpec):
        raise ValueError("spec must be None or an InjectionSpec")
    if _int64(source_id, "source_id", 1) != spec.source_id or spec.depth == 0:
        return fluxes, []
    if not isinstance(fluxes, Mapping):
        raise ValueError("fluxes must be a mapping of bands to arrays")
    times, transit_ids = np.asarray(times), np.asarray(transit_ids)
    if times.ndim != 1 or times.shape != transit_ids.shape or transit_ids.dtype != np.int64:
        raise ValueError("Expected aligned times and int64 transit IDs")

    out, bands = dict(fluxes), defaultdict(list)
    for band, ratio in _band_ratios(spec).items():
        original = fluxes.get(band)
        if original is None and band != "g":
            continue
        original = np.asarray(original)
        if original.shape != times.shape or not np.issubdtype(original.dtype, np.floating):
            raise ValueError(f"Expected a floating-point {band} flux array aligned to the transit times")
        profile = _band_profiles(times, spec)
        indices = np.flatnonzero(profile)
        values = original[indices]
        valid = np.isfinite(values) & (values > 0)
        dimmed = (values[valid] * (1 - spec.depth * ratio * profile[indices][valid])).astype(original.dtype)
        changed = dimmed != values[valid]
        if changed.any():
            changed_indices = indices[valid][changed]
            out[band] = original.copy()
            out[band][changed_indices] = dimmed[changed]
            for idx in changed_indices:
                bands[idx].append(band)
    affected = [dict(decoded_index=int(i), transit_id=int(transit_ids[i]), time_tcb=float(times[i]), bands=bands[i])
                for i in sorted(bands)]
    return (out if affected else fluxes), affected


def _same_raw_number(value, expected, *, nan_matches_null=False):
    if value is None or expected is None:
        if value is expected:
            return True
        other = expected if value is None else value
        return nan_matches_null and isinstance(other, Real) and not isinstance(other, bool) and math.isnan(other)
    return bool(isinstance(value, Real) and not isinstance(value, bool)
            and isinstance(expected, Real) and not isinstance(expected, bool)
            and (value == expected or (math.isnan(value) and math.isnan(expected))))


def _raw_number(value, name):
    if value is not None and (isinstance(value, bool) or not isinstance(value, Real)):
        raise ValueError(f"Invalid raw photometry field: {name}")
    return value


def _band_epoch(value):
    return finite_value(_raw_number(value, "band epoch"))


def _same_projected_number(value, expected, name):
    return finite_value(_raw_number(value, name)) == finite_value(expected)


def overlay_epoch_photometry(phot, spec):
    """Compute one sparse photometry overlay from the full verified raw source curve.

    Each band's epoch comes from the same raw row as its flux. The resulting
    values are independent of eligibility, detector samples, and marks.
    """
    if not isinstance(spec, InjectionSpec) or not isinstance(phot, Mapping):
        raise ValueError("Expected an InjectionSpec and a transit-indexed raw photometry curve")
    ratios = _band_ratios(spec)
    epochs = {band: [] for band in ratios}
    rows = []
    for key, row in phot.items():
        tid = _int64(key, "raw transit_id", 1)
        if (not isinstance(row, Mapping) or _int64(row.get("transit_id"), "raw transit_id", 1) != tid
                or _int64(row.get("source_id"), "raw source_id", 1) != spec.source_id):
            raise ValueError("Invalid or mismatched raw photometry row identity")
        for band in ratios:
            epoch_name, flux_name = f"{band}_obs_time", f"{band}_flux"
            if epoch_name not in row or flux_name not in row:
                raise ValueError(f"Missing raw photometry field: {epoch_name} or {flux_name}")
            epochs[band].append(_band_epoch(row[epoch_name]))
            _raw_number(row[flux_name], flux_name)
        rows.append((tid, row))

    updates = defaultdict(dict)
    for band, ratio in ratios.items():
        factors = 1 - spec.depth * ratio * _band_profiles(np.asarray(epochs[band], dtype=float), spec)
        for (tid, row), factor in zip(rows, factors, strict=True):
            flux_name, mag_name, snr_name = f"{band}_flux", f"{band}_mag", f"{band}_flux_over_error"
            flux = row.get(flux_name)
            if factor == 1 or not positive(flux):
                continue
            dimmed = flux * float(factor)
            if dimmed == flux:
                continue
            patch = updates[tid]
            patch[flux_name] = dimmed
            mag = _raw_number(row.get(mag_name), mag_name)
            if finite_value(mag) is not None:
                patch[mag_name] = mag - 2.5 * math.log10(factor)
            if snr_name in row:
                error = _raw_number(row.get(f"{band}_flux_error"), f"{band}_flux_error")
                patch[snr_name] = finite_value(dimmed / error) if positive(error) else None
    return {tid: MappingProxyType(patch) for tid, patch in updates.items()}


def _pinned_veto_widths():
    replay.verify_vendor(replay.LEGACY)
    # Detector v1 keeps the frozen default on the harvester function, not in its model JSON.
    path = replay.LEGACY / "decode_v1_r2/dza_multitile_harvester.py"
    function, = (node for node in ast.parse(path.read_bytes()).body
                 if isinstance(node, ast.FunctionDef) and node.name == "_evaluate_detections_and_clusters")
    default, = (value for arg, value in zip(function.args.kwonlyargs, function.args.kw_defaults)
                if arg.arg == "cluster_window_days")
    manifest = replay.read_json(replay.LEGACY / "detector_v21/v2_dr4_bundle_manifest_calibrated.json")
    widths = tuple(_finite(width, "pinned cluster_window_days") for width in
                   (ast.literal_eval(default), manifest["acceptance_config"]["cluster_window_days"]))
    if min(widths) <= 0:
        raise ValueError("Pinned tile-epoch veto widths must be positive")
    return widths


def _separated(first, second, distance):
    return all(abs(a - b) > distance for a in first for b in second)


def _batch_separation_days(widths):
    # Two changed peaks within one veto window can be up to two half-widths apart.
    return 2 * max(widths) + SAFETY_MARGIN_DAYS


def _row_injection(row, spec):
    original = {band: row.get(column) for band, column in FLUX_COLUMNS.items()}
    fluxes, affected = inject_dip(row["source_id"], row["g_transit_time"], row["transit_id"], original, spec)
    return original, fluxes, affected


def _affected_times(samples):
    return tuple(sample["time_tcb"] for sample in samples)


@dataclass(frozen=True)
class InjectionCell:
    """Caller-supplied injection parameters and requested host count for one grid cell."""

    duration_days: float
    depth: float
    band_rule: str
    shape: str
    count: int = 1
    bp_to_g: float | None = None
    rp_to_g: float | None = None
    ramp_fraction: float | None = None
    paired: bool = False

    def spec(self, source_id, seed, t_center, second_center=None):
        if self.paired != (second_center is not None):
            raise ValueError("Placement centre count does not match the grid cell form")
        return InjectionSpec(source_id, seed, t_center, self.duration_days, self.depth, self.band_rule,
                             self.shape, self.bp_to_g, self.rp_to_g, self.ramp_fraction, second_center)


CONTROL_GRID = tuple(InjectionCell(duration, depth, "g_bp_rp", "box", count=50, bp_to_g=1., rp_to_g=1., paired=paired)
                     for depth in (.01, .03, .10) for duration in (.5, 2., 7.) for paired in (False, True))


@dataclass(frozen=True)
class GridAttempt:
    """Local identity is (region, cell_index, attempt_index)."""

    cell_index: int
    attempt_index: int
    status: str
    spec: InjectionSpec | None = None
    batch_index: int | None = None


@dataclass(frozen=True)
class RegionalPlacement:
    batches: tuple[tuple[InjectionSpec, ...], ...]
    unfilled_by_cell: tuple[int, ...]
    attempts: tuple[GridAttempt, ...] = ()

    @property
    def replay_count(self):
        """Number of injected-arm regional replays, excluding the untouched arm."""
        return len(self.batches)


def place_injections(seed, region, candidate_hosts, cells):
    """Place at observed G epochs using only the supplied decoded candidate rows."""
    seed = _int64(seed, "seed", 0)
    if not isinstance(region, str) or not region:
        raise ValueError("Placement requires a region")
    candidate_hosts = _source_rows(candidate_hosts, name="candidate_hosts")
    cells = replay._iterable(cells, "cells")
    token = hashlib.sha256(f"{seed}:{region}".encode()).digest()
    region_seed = int.from_bytes(token[:8], "little") >> 1
    hosts = {}
    for row in candidate_hosts:
        sid = int(row["source_id"])
        # Exact IDs are kept in Python rather than passed through a float array.
        times = sorted({float(t) for t in replay._iterable(row["g_transit_time"], "g_transit_time")
                        if math.isfinite(t)})
        order = injection_rng(region_seed, sid).permutation(len(times))
        hosts[sid] = row, tuple(times[i] for i in order)
    host_ids = sorted(hosts)
    order = np.random.Generator(np.random.PCG64(region_seed)).permutation(len(host_ids))
    available = {host_ids[i]: hosts[host_ids[i]] for i in order}
    distance = _batch_separation_days(_pinned_veto_widths())

    def find(cell, occupied):
        for sid, (row, centers) in available.items():
            for center in centers:
                spec = cell.spec(sid, seed, center)
                _, _, affected = _row_injection(row, spec)
                times = _affected_times(affected)
                if times and _separated(times, occupied, distance):
                    return spec, times
        return None

    batches, occupied_times, unfilled = [], [], []
    for cell in cells:
        if not isinstance(cell, InjectionCell):
            raise ValueError("cells must contain InjectionCells")
        count = _int64(cell.count, "cell.count", 1)
        if cell.spec(1, seed, 0).depth == 0:
            raise ValueError("Placement cells require positive depth; supply zero-depth specs directly")
        placed = 0
        while placed < count:
            # Try all remaining hosts in older batches before opening a new replay.
            for i, occupied in enumerate([*occupied_times, ()]):
                assignment = find(cell, occupied)
                if assignment is not None:
                    break
            else:
                break
            spec, times = assignment
            if i == len(batches):
                batches.append([])
                occupied_times.append([])
            batches[i].append(spec)
            occupied_times[i].extend(times)
            del available[spec.source_id]
            placed += 1
        unfilled.append(count - placed)
    return RegionalPlacement(tuple(map(tuple, batches)), tuple(unfilled))


def _digest_rank(*values):
    return hashlib.sha256(json.dumps(values, separators=(",", ":"), ensure_ascii=True).encode("ascii")).digest()


def _placement_times(row):
    ids, times, fluxes, errors = (row[key] for key in
                                 ("transit_id", "g_transit_time", "g_transit_flux", "g_transit_flux_error"))
    valid = []
    for i, (tid, t, f, e) in enumerate(zip(ids, times, fluxes, errors, strict=True)):
        tid = _int64(tid, "transit_id", -1)
        if tid >= 0 and valid_g(t, f, e):
            valid.append((float(t), i, tid))
    unique = {}
    for t, _, tid in sorted(valid):
        unique.setdefault(tid, t)
    return unique


def _window_gap(a, b):
    return max(a[0], b[0]) - min(a[1], b[1])


def place_control_grid(region, candidate_hosts, allocations, *, seed=GRID_SEED):
    """Place one region's pinned allocation in global O1 cell order.

    A caller still needs to pin allocations whose whole-run sums equal the grid.
    Unfilled counts stay with this region and their original cells.
    """
    seed = _int64(seed, "seed", 0)
    if not isinstance(region, str) or not region.strip():
        raise ValueError("Placement requires a region")
    allocations = tuple(replay._iterable(allocations, "allocations"))
    if len(allocations) != len(CONTROL_GRID):
        raise ValueError("One allocation is required for every O1 cell")
    available = {}
    for row in _source_rows(candidate_hosts, name="candidate_hosts"):
        sid = int(row["source_id"])
        available[sid] = _placement_times(row)
    batches, used_windows, unfilled, attempts = [], [], [], []
    distance = _batch_separation_days(_pinned_veto_widths())
    for cell_index, (cell, count) in enumerate(zip(CONTROL_GRID, allocations, strict=True)):
        planned = _int64(count, "cell allocation", 0)
        if planned > cell.count:
            raise ValueError("Regional allocation exceeds the entire cell")
        prefix = (seed, region, cell_index)

        def find_centres(sid):
            times = available[sid]
            half = cell.duration_days / 2
            centres = [times[tid] for tid in sorted(times, key=lambda tid: (_digest_rank(*prefix, sid, tid), tid))
                       if all(_window_gap((times[tid] - half, times[tid] + half), w) >= REGION_GAP_DAYS
                              for w in used_windows)]
            if not centres:
                return None
            if not cell.paired:
                return centres[0], None
            lo, hi = min(centres), max(centres)
            # Only search the second-centre rank order if a pair can exist.
            def far_enough(a, b):
                return _window_gap((a - half, a + half), (b - half, b + half)) >= PAIR_GAP_DAYS

            for a in centres:
                if far_enough(a, lo) or far_enough(a, hi):
                    return tuple(sorted((a, next(b for b in centres if far_enough(a, b)))))
            return None

        placed = 0
        ranked_hosts = sorted(available, key=lambda sid: (_digest_rank(*prefix, sid), sid)) if planned else ()
        for sid in ranked_hosts:
            centres = find_centres(sid)
            if centres is None:
                continue
            spec = cell.spec(sid, seed, *centres)
            for batch_index, batch in enumerate(batches):
                if all(_window_gap(w, other) > distance for w in spec.windows
                       for host in batch for other in host.windows):
                    batch.append(spec)
                    break
            else:
                batch_index = len(batches)
                batches.append([spec])
            attempts.append(GridAttempt(cell_index, placed, "PLACED", spec, batch_index))
            used_windows.extend(spec.windows)
            del available[sid]
            placed += 1
            if placed == planned:
                break
        attempts.extend(GridAttempt(cell_index, i, "NOT_PLACED") for i in range(placed, planned))
        unfilled.append(planned - placed)
    return RegionalPlacement(tuple(map(tuple, batches)), tuple(unfilled), tuple(attempts))


@dataclass(frozen=True)
class OverlapRule:
    name: str
    matches: Callable[[tuple[float, float], tuple[float, float]], bool]

    def __post_init__(self):
        if not isinstance(self.name, str) or not self.name.strip() or not callable(self.matches):
            raise ValueError("An overlap rule requires a name and a callable")


def _closed_intersection(injected, detected):
    return max(injected[0], detected[0]) <= min(injected[1], detected[1])


# PROPOSED placeholder for plumbing tests. It is not a default or a frozen criterion.
PROPOSED_CLOSED_INTERSECTION = OverlapRule("PROPOSED_closed_interval_intersection", _closed_intersection)


def _dip_overlap(spec, event, rule):
    sign = event.get("sign")
    if not isinstance(sign, str) or sign != "dip":
        return False
    try:
        lo, hi = (_finite(event.get(key), key) for key in ("t_start", "t_end"))
    except ValueError:
        return False
    if lo > hi:
        return False
    matched = [rule.matches(window, (lo, hi)) for window in spec.windows]
    if not all(isinstance(value, (bool, np.bool_)) for value in matched):
        raise ValueError("Overlap rule must return a Boolean")
    return any(matched)


def _flag(record, key):
    flag = record[key]
    if not isinstance(flag, (bool, np.bool_)):
        raise ValueError(f"Missing or invalid detector flag: {key}")
    return bool(flag)


def _v1_recovery(spec, record, rule):
    if record is None:  # Frozen v1 only writes hits.
        return False, False
    spurious = _flag(record, "spurious_signal_flagged")
    if not record["all_events"]:
        raise ValueError("v1 hit has no event windows")
    hit = clean_hit = False
    for event in record["all_events"]:
        overlap = _dip_overlap(spec, event, rule)
        clustered = _flag(event, "scan_epoch_cluster_flag")
        hit |= overlap
        clean_hit |= overlap and not (spurious or clustered)
    return hit, clean_hit


def _v21_recovery(spec, record, native, rule):
    if record is None:  # Frozen v2.1 produces no record for an ineligible source.
        return False, False
    pre = _flag(record, "pre_cluster_accepted")
    accepted = _flag(record, "accepted")
    if accepted and not pre:
        raise ValueError("v2.1 accepted record lacks pre-cluster acceptance")
    if not pre:
        return False, False
    event = native.get("event") if isinstance(native, Mapping) else None
    if not isinstance(event, Mapping):
        raise ValueError("Missing native v2.1 event for a pre-cluster-accepted injection host")
    exact = {key: event.get(key) for key in ("t_start", "t_end")}
    overlap = _dip_overlap(spec, dict(exact, sign=record.get("sign")), rule)
    return overlap, overlap and accepted


AFFECTED = pa.list_(pa.struct([("decoded_index", pa.int64()), ("transit_id", pa.int64()),
                              ("time_tcb", pa.float64()), ("bands", pa.list_(pa.string()))]))
RECOVERY_SCHEMA = pa.schema([
    ("region", pa.string()), ("injection_index", pa.int64()),
    ("source_id", pa.int64()), ("seed", pa.int64()),
    ("t_center", pa.float64()), ("t_start", pa.float64()), ("t_end", pa.float64()),
    ("second_center", pa.float64()), ("second_start", pa.float64()), ("second_end", pa.float64()),
    ("duration_days", pa.float64()), ("depth", pa.float64()), ("band_rule", pa.string()), ("shape", pa.string()),
    ("bp_to_g", pa.float64()), ("rp_to_g", pa.float64()), ("ramp_fraction", pa.float64()), ("overlap_rule", pa.string()),
    ("affected_decoded", AFFECTED), ("injected", pa.bool_()),
    *((name, pa.bool_()) for name in ("detected_v1", "detected_v1_clean", "detected_v21_pre_cluster", "detected_v21", "marked")),
    ("tests", pa.string()), ("recovery_tier_placeholder", pa.string()),
], metadata={b"time_scale": b"BJD(TCB) minus 2455197.5"})


class _RegionalInjectionBatch:
    """Shared recovery and batch isolation, independent of the photometry path."""

    def __init__(self, specs, overlap_rule):
        if not isinstance(overlap_rule, OverlapRule):
            raise ValueError("Injections require an explicit named overlap_rule")
        self.overlap_rule = overlap_rule
        self.specs = tuple(replay._iterable(specs, "specs"))
        if not self.specs or not all(isinstance(spec, InjectionSpec) for spec in self.specs):
            raise ValueError("Expected one or more InjectionSpecs per injected region replay")
        _source_id_set((spec.source_id for spec in self.specs), name="injection specs")
        self.by_source = {spec.source_id: spec for spec in self.specs}
        self.active_sources = {spec.source_id for spec in self.specs if spec.depth > 0}
        self.widths = _pinned_veto_widths() if self.is_batch else None
        self.affected = {}
        self.decoded = False

    @property
    def is_batch(self):
        return len(self.active_sources) > 1

    @property
    def zero_depth(self):
        return not self.active_sources

    @property
    def separation_days(self):
        if self.widths is None:
            raise ValueError("Veto separation is only defined for a batch with multiple positive-depth hosts")
        return _batch_separation_days(self.widths)

    def validate_v21_width(self, bundle):
        if not self.is_batch:
            return
        width = getattr(getattr(bundle, "acceptance_config", None), "cluster_window_days", None)
        if _finite(width, "Loaded v2.1 cluster_window_days") != self.widths[1]:
            raise ValueError("Loaded v2.1 tile-epoch width differs from its pinned manifest")

    def check_veto_isolation(self, untouched_v1, untouched_v21, treated_v1, treated_v21):
        """For a batch, check both arms' veto inputs, including removed host peaks."""
        v1_changed, v21_changed = (self.veto_sources(detector) for detector in ("v1", "v21"))
        if not self.is_batch:
            return

        def peaks(record, v1):
            if record is None:
                return set()
            events = record["all_events"] if v1 else [record] if _flag(record, "pre_cluster_accepted") else []
            return {_finite(event["t_peak"], "t_peak") for event in replay._iterable(events, "pre-veto events")}

        influence = {}
        separation = self.separation_days
        changed_hosts = v1_changed | v21_changed
        for before, after, v1, width, changed_sources in (
                (untouched_v1, treated_v1, True, self.widths[0], v1_changed),
                (untouched_v21, treated_v21, False, self.widths[1], v21_changed)):
            changed, queries = [], []
            before_ids = _record_ids(before, name="untouched veto records")
            after_ids = _record_ids(after, name="treated veto records")
            for sid in before_ids | after_ids:
                previous, current = peaks(before.get(sid), v1), peaks(after.get(sid), v1)
                if sid in changed_sources:
                    changed.extend((time, sid) for time in previous ^ current)
                elif previous != current:
                    raise ValueError("Injection batch changed pre-veto peaks for a non-injected star")
                queries.extend((time, sid) for time in previous | current)

            # The closest pair of changed peaks from different hosts occurs at a source boundary.
            changed.sort()
            if any(sid != other and time_b - time_a <= separation
                   for (time_a, sid), (time_b, other) in zip(changed, changed[1:])):
                raise ValueError("Injection batch changed detector peaks within the two-hop veto separation")
            if not changed:
                continue

            # A v1 star can query several disjoint windows. Its entire set of veto outcomes
            # must still agree with a single-host replay across all peaks and both detectors.
            times = [time for time, _ in changed]
            distance = width + SAFETY_MARGIN_DAYS
            for time, sid in queries:
                lo, hi = bisect_left(times, time - distance), bisect_right(times, time + distance)
                for i in range(lo, hi):
                    _, host = changed[i]
                    if sid == host:
                        continue
                    if sid in changed_hosts:
                        raise ValueError("Injection batch changed a detector peak within another host's veto neighborhood")
                    if influence.setdefault(sid, host) != host:
                        raise ValueError("Injection batch changed multiple veto neighborhoods for a non-injected star")

    def recovery(self, region, v1, v21, v21_native):
        """Read the source-indexed output of both completed regional scorers."""
        if not self.decoded:
            raise ValueError("Missing decoded injection handoff")
        for records, name in ((v1, "v1 records"), (v21, "v2.1 records"), (v21_native, "v2.1 native events")):
            _record_ids(records, name=name)
        rows = []
        for index, spec in enumerate(self.specs):
            lo, hi = spec.window
            second_lo, second_hi = spec.windows[1] if spec.second_center is not None else (None, None)
            affected = self.affected.get(spec.source_id)
            v1_hit = v1_clean = pre = accepted = None
            if self.changed_for("v1", spec.source_id):
                v1_hit, v1_clean = _v1_recovery(spec, v1.get(spec.source_id), self.overlap_rule)
            if self.changed_for("v21", spec.source_id):
                pre, accepted = _v21_recovery(spec, v21.get(spec.source_id), v21_native.get(spec.source_id),
                                              self.overlap_rule)
            rows.append(dict(asdict(spec), region=region, injection_index=index, t_start=lo, t_end=hi,
                             second_start=second_lo, second_end=second_hi,
                             overlap_rule=self.overlap_rule.name, affected_decoded=affected, injected=bool(affected),
                             detected_v1=v1_hit, detected_v1_clean=v1_clean, detected_v21_pre_cluster=pre,
                             detected_v21=accepted, marked=None, tests=None, recovery_tier_placeholder=None))
        return pa.Table.from_pylist(rows, schema=RECOVERY_SCHEMA)


class RegionalInjections(_RegionalInjectionBatch):
    """Historical decoded-only harness for independent regional dips."""

    def _plan_overlay(self, rows):
        updates, affected = {}, {}
        for i, row in enumerate(rows):
            sid = int(row["source_id"])
            spec = self.by_source.get(sid)
            if spec is None:
                continue
            original, fluxes, affected[sid] = _row_injection(row, spec)
            if affected[sid]:
                updates[i] = row | {column: fluxes[band].tolist() for band, column in FLUX_COLUMNS.items()
                                    if fluxes[band] is not original[band]}
        if self.is_batch:
            occupied = []
            for sid in self.by_source:
                if sid not in self.active_sources:
                    continue
                if not affected.get(sid):
                    raise ValueError("Missing affected transit evidence for a positive-depth batch host")
                times = _affected_times(affected[sid])
                if not _separated(times, occupied, self.separation_days):
                    raise ValueError("Injection batch affected transits violate tile-epoch separation")
                occupied.extend(times)
        return updates, affected

    def preflight_decoded(self, rows):
        """Check separation at the untouched arm's decode handoff without applying dips."""
        rows = _source_rows(rows, name="decoded rows")
        self._plan_overlay(rows)
        return rows

    def apply_decoded(self, rows):
        if self.decoded:
            raise ValueError("Expected exactly one decoded handoff per injected region replay")
        rows = _source_rows(rows, name="decoded rows")
        updates, self.affected = self._plan_overlay(rows)
        self.decoded = True
        return [updates.get(i, row) for i, row in enumerate(rows)] if updates else rows

    def reuse_zero_depth(self, decoded_ids):
        """Bind an identity control to completed untouched evidence without rescoring."""
        if self.decoded or not self.zero_depth:
            raise ValueError("Only a new zero-depth arm can reuse untouched evidence")
        decoded_ids = _source_id_set(decoded_ids, name="decoded_ids")
        self.affected = {sid: [] for sid in self.by_source if sid in decoded_ids}
        self.decoded = True

    def veto_sources(self, detector):
        # Legacy batches already require changed samples for every active host at decode.
        return self.active_sources

    def changed_for(self, detector, sid):
        sid = _int64(sid, "source_id", 1)
        return bool(self.affected.get(sid))


def _record_ids(records, *, name):
    if not isinstance(records, Mapping):
        raise ValueError(f"Expected source-indexed records for {name}")
    return _source_id_set(records, name=name)


def _read_raw_transits(paths, hosts, *, required, optional=()):
    hosts = _source_id_set(hosts, name="hosts")
    curves = {sid: {} for sid in hosts}
    if not hosts:
        return curves
    paths = tuple(replay._iterable(paths, "raw_paths"))
    if not paths:
        raise ValueError("Missing verified raw EpochPhotometry inputs")
    keys = ["source_id", "transit_id"]
    wanted = pa.array(sorted(hosts), type=pa.int64())
    for path in paths:
        with pq.ParquetFile(path) as raw:
            schema = raw.schema_arrow
            if any(name not in schema.names or schema.field(name).type != pa.int64() for name in keys):
                raise ValueError("Raw EpochPhotometry join keys must both be int64")
            cols = [*required, *(name for name in optional if name in schema.names)]
            for name in cols:
                if name not in schema.names or not (pa.types.is_floating(schema.field(name).type)
                                                    or pa.types.is_null(schema.field(name).type)):
                    field = "band epoch" if name.endswith("_obs_time") else "photometry field"
                    raise ValueError(f"Missing or invalid raw EpochPhotometry {field}: {name}")
            for batch in raw.iter_batches(columns=keys + cols):
                for row in batch.filter(pc.is_in(batch.column("source_id"), value_set=wanted,
                                                skip_nulls=True)).to_pylist():
                    tid = row["transit_id"]
                    if tid is None:  # no exact transit identity
                        continue
                    tid = _int64(tid, "raw transit_id", 1)
                    for name in cols:
                        if name.endswith("_obs_time"):
                            row[name] = _band_epoch(row.get(name))
                    previous = curves[row["source_id"]].setdefault(tid, row)
                    if previous.keys() != row.keys() or any(
                            not _same_raw_number(row[name], previous[name], nan_matches_null=True) for name in cols):
                        raise ValueError("Conflicting raw EpochPhotometry join identity")
    return curves


def read_band_epochs(paths, hosts, *, colour):
    """Index only the verified raw band epochs for a source population."""
    names = [f"{band}_obs_time" for band in FLUX_COLUMNS]
    curves = _read_raw_transits(paths, hosts, required=names if colour else names[:1])
    return MappingProxyType({(sid, tid): tuple(row.get(name) for name in names)
                             for sid, curve in curves.items() for tid, row in curve.items()})


class EligibleRegionalInjections(_RegionalInjectionBatch):
    """Build raw photometry once, then project it through untouched eligibility masks."""

    def __init__(self, specs, overlap_rule, raw_paths):
        super().__init__(specs, overlap_rule)
        if self.is_batch:
            windows = []
            for sid in self.active_sources:
                spec = self.by_source[sid]
                if any(_window_gap(window, old) <= self.separation_days
                       for window in spec.windows for old in windows):
                    raise ValueError("Injection batch windows violate tile-epoch separation")
                windows.extend(spec.windows)
        bands = FLUX_COLUMNS if any(self.by_source[sid].band_rule == "g_bp_rp"
                                    for sid in self.active_sources) else ("g",)
        self._raw = _read_raw_transits(
            raw_paths, self.active_sources,
            required=[f"{band}_{name}" for band in bands for name in ("obs_time", "flux")],
            optional=[f"{band}_{name}" for band in bands for name in ("mag", "flux_error", "flux_over_error")])
        self._overlay = {sid: overlay_epoch_photometry(curve, self.by_source[sid])
                         for sid, curve in self._raw.items()}
        self.positions = {}
        self.handoffs = {"v1": {}, "v21": {}}
        self.v21_applied = False
        self.finalized = False

    def prepare_decoded(self, rows):
        """Bind decoded identities without changing a row or the canonical Parquet."""
        if self.decoded:
            raise ValueError("Expected exactly one decoded handoff per injected region replay")
        rows = _source_rows(rows, name="decoded rows")
        positions = {}
        for row in rows:
            sid = int(row["source_id"])
            if sid not in self.by_source:
                continue
            positions[sid] = {}
            raw = self._raw.get(sid)
            if raw is not None and not raw:
                raise ValueError("Missing verified raw photometry for decoded injection host")
            for i, (tid, t, flux, error) in enumerate(zip(row["transit_id"], row["g_transit_time"],
                                                        row["g_transit_flux"], row["g_transit_flux_error"], strict=True)):
                tid = _int64(tid, "transit_id", -1)
                if tid >= 0 and valid_g(t, flux, error):
                    if raw is not None and (tid not in raw or t != raw[tid]["g_obs_time"]):
                        raise ValueError("Missing or mismatched raw epoch for decoded injection transit")
                    positions[sid].setdefault((tid, t), i)
        self.positions = positions
        self.affected = {sid: [] for sid in positions}
        self.decoded = True
        return rows

    def _project_handoff(self, detector, sid, times, tids, fluxes):
        if self.finalized:
            raise ValueError("Cannot change a finalized injection handoff")
        if not self.decoded or sid not in self.positions:
            raise ValueError("Missing decoded identity for eligible injection host")
        records = self.handoffs[detector]
        if sid in records:
            raise ValueError("Duplicate eligible injection host at detector handoff")
        if sid not in self.active_sources:
            records[sid] = []
            return fluxes
        tids = np.asarray(tids)
        if tids.dtype != np.int64 or tids.ndim != 1 or len(np.unique(tids)) != len(tids):
            raise ValueError("Expected unique int64 transit IDs at eligible injection handoff")
        raw, overlay = self._raw[sid], self._overlay[sid]
        output, affected = dict(fluxes), []
        arrays = {}
        for band in _band_ratios(self.by_source[sid]):
            original = fluxes.get(band)
            if original is None and band != "g":
                continue
            original = np.asarray(original)
            if original.shape != tids.shape or not np.issubdtype(original.dtype, np.floating):
                raise ValueError(f"Expected a floating-point {band} flux array at eligible injection handoff")
            arrays[band] = original
        for i, (tid, t) in enumerate(zip(tids, times, strict=True)):
            tid = int(tid)
            decoded_index = self.positions[sid].get((tid, t))
            if decoded_index is None or tid not in raw or t != raw[tid]["g_obs_time"]:
                raise ValueError("Missing or mismatched raw epoch for eligible injection transit")
            applied = overlay[tid] if tid in overlay else {}
            bands = []
            for band, original in arrays.items():
                name = f"{band}_flux"
                if not positive(original[i]):  # Never reinstate a detector-masked band.
                    continue
                if not _same_raw_number(original[i], raw[tid][name]):
                    raise ValueError("Mismatched raw flux at eligible injection handoff")
                if name not in applied:
                    continue
                dimmed = original.dtype.type(applied[name])
                if dimmed != original[i]:
                    if output[band] is fluxes[band]:
                        output[band] = original.copy()
                    output[band][i] = dimmed
                    bands.append(band)
            if bands:
                affected.append(dict(decoded_index=decoded_index, transit_id=tid, time_tcb=float(t), bands=bands))
        records[sid] = affected
        return output if affected else fluxes

    def apply_v1(self, lc):
        if self.finalized:
            raise ValueError("Cannot change a finalized injection handoff")
        sid = _int64(lc.source_id, "v1 source_id", 1)
        if sid not in self.by_source:
            return lc
        names = dict(g="flux", bp="bp_flux", rp="rp_flux")
        fluxes = {band: getattr(lc, name) for band, name in names.items()}
        changed = self._project_handoff("v1", sid, lc.times, lc.transit_id, fluxes)
        if changed is fluxes:
            return lc
        return replace(lc, **{name: changed[band] for band, name in names.items()})

    def apply_v21(self, stars):
        if self.finalized:
            raise ValueError("Cannot change a finalized injection handoff")
        if not self.decoded or self.v21_applied:
            raise ValueError("Expected exactly one v2.1 eligible handoff after decode")
        stars = _source_rows(stars, name="v2.1 stars")
        output = stars
        for i, star in enumerate(stars):
            sid = int(star["source_id"])
            if sid not in self.by_source:
                continue
            fluxes = {band: star.get(f"raw_{band}_flux") for band in FLUX_COLUMNS}
            changed = self._project_handoff("v21", sid, star["t"], star["tid"], fluxes)
            if changed is not fluxes:
                if output is stars:
                    output = list(stars)
                output[i] = star | {f"raw_{band}_flux": value for band, value in changed.items()}
        self.v21_applied = True
        return output

    def _audit_samples(self, sid, samples):
        """Check that every reported detector change is a subset of the raw overlay."""
        seen = set()
        curve, overlay = self._raw.get(sid), self._overlay.get(sid)
        for sample in replay._iterable(samples, "handoff samples"):
            if not isinstance(sample, Mapping):
                raise ValueError("Handoff samples must contain mappings")
            if curve is None or overlay is None:
                raise ValueError("Missing verified raw photometry for detector handoff samples")
            tid = _int64(sample.get("transit_id"), "handoff transit_id", 1)
            epoch = _finite(sample.get("time_tcb"), "handoff time_tcb")
            index = _int64(sample.get("decoded_index"), "handoff decoded_index", 0)
            bands = tuple(replay._iterable(sample.get("bands"), "handoff bands"))
            raw, applied = curve.get(tid), overlay.get(tid)
            if (tid in seen or raw is None or raw["g_obs_time"] != epoch or applied is None
                    or self.positions[sid].get((tid, epoch)) != index
                    or not bands or any(not isinstance(band, str) or f"{band}_flux" not in applied for band in bands)
                    or len(set(bands)) != len(bands)):
                raise ValueError("Detector handoff sample does not reconcile with the raw overlay")
            seen.add(tid)
            yield tid, epoch, bands

    def finalize(self, *, v1_eligible):
        if self.finalized:
            raise ValueError("Cannot finalize injection handoffs twice")
        v1_eligible = _source_id_set(v1_eligible, name="v1_eligible")
        if not self.decoded or self.by_source.keys() - self.positions.keys():
            raise ValueError("Missing decoded injection host")
        if not self.v21_applied:
            raise ValueError("Missing v2.1 eligible injection handoff")
        if self.by_source.keys() & v1_eligible != self.handoffs["v1"].keys():
            raise ValueError("Missing or mismatched v1 eligible injection handoff")
        if self.handoffs["v21"].keys() - self.by_source.keys():
            raise ValueError("Unexpected v2.1 eligible injection handoff source")
        occupied, affected = [], {}
        for sid in self.by_source:
            merged, times = {}, set()
            for records in self.handoffs.values():
                for tid, epoch, bands in self._audit_samples(sid, records.get(sid, ())):
                    index = self.positions[sid][(tid, epoch)]
                    sample = merged.setdefault(index, dict(decoded_index=index, transit_id=tid, time_tcb=epoch,
                                                            bands=set()))
                    sample["bands"].update(bands)
                    times.add(epoch)  # detector G anchor
                    times.update(self._raw[sid][tid][f"{band}_obs_time"] for band in bands)
            affected[sid] = [dict(merged[i], bands=[b for b in FLUX_COLUMNS if b in merged[i]["bands"]])
                             for i in sorted(merged)]
            if self.is_batch and times:
                if not _separated(times, occupied, self.separation_days):
                    raise ValueError("Affected transits violate tile-epoch separation")
                occupied.extend(times)
        self.affected = affected
        self.finalized = True

    def _completed_handoff(self, detector):
        if not self.finalized or detector not in ("v1", "v21"):
            raise ValueError("Expected a completed v1 or v21 injection handoff")
        return self.handoffs[detector]

    def veto_sources(self, detector):
        return {sid for sid, samples in self._completed_handoff(detector).items() if samples}

    def recovery(self, region, v1, v21, v21_native):
        if not self.finalized:
            raise ValueError("Recovery requires completed eligible injection handoffs")
        return super().recovery(region, v1, v21, v21_native)

    def overlay_photometry(self, source_id, phot, *, detector):
        """Read the full raw overlay for a detector with actual changed samples."""
        handoff = self._completed_handoff(detector)
        sid = _int64(source_id, "source_id", 1)
        if sid not in handoff or not tuple(self._audit_samples(sid, handoff[sid])):
            return phot
        raw, overlay = self._raw[sid], self._overlay[sid]
        if not isinstance(phot, Mapping) or len(phot) != len(raw):
            raise ValueError("Expected the full verified downstream photometry curve")
        bands = _band_ratios(self.by_source[sid])
        result = {}
        for key, row in phot.items():
            tid = _int64(key, "transit_id", 1)
            verified = raw.get(tid)
            if (verified is None or not isinstance(row, Mapping)
                    or _int64(row.get("transit_id"), "transit_id", 1) != tid
                    or _int64(row.get("source_id"), "source_id", 1) != sid):
                raise ValueError("Missing or mismatched downstream photometry identity")
            applied = overlay[tid] if tid in overlay else {}
            for band in bands:
                epoch, flux = f"{band}_obs_time", f"{band}_flux"
                if (epoch not in row or _band_epoch(row.get(epoch)) != verified[epoch]
                        or flux not in row or not _same_projected_number(row[flux], verified[flux], flux)):
                    raise ValueError("Missing or mismatched downstream photometry epoch or flux")
                if flux in applied:
                    for field in ("mag", "flux_error", "flux_over_error"):
                        name = f"{band}_{field}"
                        if name in row and not _same_projected_number(row[name], verified.get(name), name):
                            raise ValueError("Mismatched downstream photometry field")
            updates = {name: value for name, value in applied.items() if name in row}
            result[tid] = dict(row) | updates if updates else row
        return result

    def changed_for(self, detector, sid):
        sid = _int64(sid, "source_id", 1)
        return bool(self._completed_handoff(detector).get(sid))
