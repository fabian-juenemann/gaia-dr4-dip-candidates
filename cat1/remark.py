"""Replay archived detector marks for the pinned campaign, without raw decode or tile scoring."""

from collections import defaultdict
from dataclasses import asdict, dataclass
import hashlib
import importlib
import json
import math
import re

import pyarrow as pa
import pyarrow.parquet as pq

from . import config, detector_replay as frozen


TARGET = "v1_release/inputs/all57k_targets.parquet"
TARGET_SHA = "6899ec8e66a2e7e010052e04c5cd5e8faff2ddf22638a675b5c96684c944e372"
TARGET_COUNT = 57_264
V1 = "dr4_v1_r2/calibrated/tiles"
V21 = "dr4_night_v21/tiles"
V1_CONFIG = "939929a7ecec68f2"
V1_ELIGIBILITY = "900576157f71f96f"
CONFIGS = {"v1": V1_CONFIG, "v21": frozen.CUT}
REPLAYED = "REPLAYED_DETECTOR_MARKS"
VERIFIED = "VERIFIED"
TIME = {"unit": f"days, {config.TIME_SCALE}"}
ID, S, F = pa.int64(), pa.string(), pa.float64()
KEY = ("tile_id", "source_id", "event_id", "sign")
TARGET_FIELDS = (*KEY, "t_peak_gaia", "n_marked_transits", "transit_id")
SCHEMA = pa.schema([
    ("tile_id", S), ("source_id", ID), ("event_id", S), ("sign", S),
    ("detector", S), ("detector_config_hash", S), ("code_sha", S),
    ("status", S), ("reason", S), ("mark_basis", S),
    *(pa.field(k, F, metadata=TIME) for k in ("t_start", "t_end", "t_peak")),
    ("n_marked_transits", ID), ("marked_transit_ids", pa.list_(pa.field("element", ID))),
    pa.field("marked_times", pa.list_(pa.field("element", F)), metadata=TIME),
])
EVENT = re.compile(r"(?:b1:)?(v1|v21):([0-9A-F][0-3]*):([1-9][0-9]*):(ev)?(0|[1-9][0-9]*)")
CODE_SHA = re.compile(r"(?:[a-f0-9]{40}|[a-f0-9]{64})")
SIGN = {"dip", "brightening"}


class EventError(ValueError):
    def __init__(self, status, reason):
        super().__init__(reason)
        self.status = status


def int64(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError(f"Expected a positive int64 ID, got {value!r}")
    return value


def finite(value):
    return type(value) in (float, int) and math.isfinite(value)


def identity(row):
    return tuple(row[k] for k in KEY)


def read_targets(path, *, pinned=True):
    if pinned and frozen.digest(path, "sha256") != TARGET_SHA:
        raise ValueError("Unexpected all57k target SHA-256")
    parquet = pq.ParquetFile(path)
    if any(parquet.schema_arrow.field(k).type != ID for k in ("source_id", "transit_id")):
        raise ValueError("Campaign source_id and transit_id must be int64")
    rows = parquet.read(columns=TARGET_FIELDS).to_pylist()
    seen = set()
    for row in rows:
        sid = int64(row["source_id"])
        if not row["tile_id"] or not row["event_id"] or (sid, row["event_id"]) in seen:
            raise ValueError(f"Missing or duplicate campaign identity: {identity(row)}")
        seen.add((sid, row["event_id"]))
    if not rows or (pinned and len(rows) != TARGET_COUNT):
        raise ValueError("Unexpected campaign event count")
    return rows


def route(target):
    eid = target["event_id"]
    m = EVENT.fullmatch(eid)
    if not m:
        if eid.startswith(("poolh:", "indep:", "b1:indep:")):
            return None
        raise EventError("INVALID_IDENTITY", "Unrecognized campaign event ID")
    version, tile, sid, rank_prefix, rank = m.groups()
    if (tile != target["tile_id"] or int64(int(sid)) != target["source_id"]
            or (rank_prefix == "ev") != (version == "v1") or target["sign"] not in SIGN):
        raise EventError("INVALID_IDENTITY", "Event ID, tile, source or sign is inconsistent")
    return version, int(rank)


def base(target, sha, detector=None):
    return {k: target[k] for k in KEY} | {
        "code_sha": sha, "detector": detector, "detector_config_hash": CONFIGS.get(detector)}


def without_marks(row, status, reason):
    return dict(row, status=status, reason=reason)


def original_index(path, tile, detector, wanted):
    """Keep archived list positions (v2.1) and explicit per-source ranks (v1)."""
    records = frozen.read_json(path)
    if not isinstance(records, list):
        raise ValueError("Detector output is not an array")
    by_id = defaultdict(list)
    for i, record in enumerate(records):
        sid = int64(record["source_id"])
        if sid in wanted:
            if "source_id_str" in record and record["source_id_str"] != str(sid):
                raise ValueError("Detector source_id_str disagrees with source_id")
            if record.get("tile_id", tile) != tile:
                raise ValueError("Detector record names a different tile")
            by_id[sid].append((i, record))
    return by_id


def original_event(index, target, detector, ordinal):
    # Recovery imports the campaign readers, which import this module through events.
    from .recover_windows import matching_peak_residual

    records = index.get(target["source_id"], [])
    if len(records) > 1:
        raise EventError("AMBIGUOUS_MATCH", "Multiple archived detection rows for the source on this tile")
    if not records:
        raise EventError("NO_ORIGINAL_MATCH", "Source not found in archived detector JSON")
    i, record = records[0]
    key = "config_hash" if detector == "v1" else "cut_config_hash"
    if record.get(key) != CONFIGS[detector]:
        raise EventError("CONFIG_MISMATCH", "Archived detector config does not match the frozen pin")
    if detector == "v1":
        events = record.get("all_events")
        if not isinstance(events, list) or not all(isinstance(e, dict) for e in events):
            raise EventError("INVALID_ORIGINAL", "Archived v1 all_events must be an array of event objects")
        if type(record.get("n_events")) is not int or record["n_events"] != len(events):
            raise EventError("INVALID_ORIGINAL", "Inconsistent archived v1 event count")
        matches = [e for e in events if type(e.get("event_rank")) is int and e["event_rank"] == ordinal]
    else:
        # Original accepted JSON is sorted by rank and stores a one-based rank.
        matches = [record] if i == ordinal and type(record.get("rank")) is int and record["rank"] == i + 1 else []
    if len(matches) > 1:
        raise EventError("AMBIGUOUS_MATCH", "Duplicate archived event ordinal")
    if not matches:
        raise EventError("NO_ORIGINAL_MATCH", "Event ordinal not found in archived detector JSON")
    event = matches[0]
    peak, target_peak = event["t_peak"], target["t_peak_gaia"]
    if (event["sign"] != target["sign"] or not finite(peak) or not finite(target_peak)
            or matching_peak_residual(detector, peak, target_peak) is None):
        raise EventError("NO_ORIGINAL_MATCH", "Archived sign or peak differs from the campaign identity")
    return event


def clean_rows(path, wanted):
    """Push the typed source filter into Arrow before converting any light curve to Python."""
    schema = pq.ParquetFile(path).schema_arrow
    tid = schema.field("transit_id").type
    if (schema.field("source_id").type != ID
            or not (pa.types.is_list(tid) or pa.types.is_large_list(tid)) or tid.value_type != ID):
        raise ValueError("Calibrated source_id and transit_id elements must be int64")
    selected = defaultdict(list)
    for row in pq.read_table(path, filters=[("source_id", "in", sorted(wanted))]).to_pylist():
        selected[int64(row["source_id"])].append(row)
    return selected


def bundle_pin():
    return next(frozen.Pin(**row) for row in frozen.read_json(frozen.LEGACY / "objects_51020.json")
                if row["name"] == frozen.BUNDLE)


@dataclass
class Markers:
    eligibility: object
    detector: object
    v1_elig_cfg: object
    v1_cfg: object
    v21: object = None
    bundle: object = None

    @classmethod
    def load(cls, archive=None, bundle_path=None):
        cfg = importlib.import_module("gaia_dipper.config")
        eligibility = importlib.import_module("gaia_dipper.eligibility")
        detector = importlib.import_module("gaia_dipper.detector")
        model = frozen.read_json(frozen.LEGACY / "detector_v1/artifacts/frozen_model.json")
        det_cfg = cfg.DetectorConfig(**model["detector_config"])
        elig_cfg = cfg.EligibilityConfig(**model["eligibility_config"])
        elig_hash = hashlib.sha256(json.dumps(asdict(elig_cfg), sort_keys=True).encode()).hexdigest()[:16]
        if (det_cfg.config_hash() != V1_CONFIG or model["detector_config_hash"] != V1_CONFIG
                or elig_hash != V1_ELIGIBILITY):
            raise ValueError("Unexpected frozen v1 config")
        out = cls(eligibility, detector, elig_cfg, det_cfg)
        if archive is not None:
            out.v21 = importlib.import_module("v2_1_dr4_pipeline_calibrated")
            out.bundle = frozen.load_v21_bundle(archive, bundle_pin(), bundle_path)
        return out

    def replay(self, version, tile, row):
        sid = int64(row["source_id"])
        if ("source_id_str" in row and row["source_id_str"] != str(sid)
                or row.get("tile_id", tile) != tile):
            raise ValueError("Calibrated light curve has conflicting source or tile identity")
        if version == "v1":
            elig = self.eligibility.filter_and_check_eligibility(row, self.v1_elig_cfg)
            if not elig.eligible or elig.clean_lc is None:
                raise EventError("INELIGIBLE", f"Frozen v1 eligibility rejected source: {elig.exclusion_reason}")
            return [e.to_dict() for e in self.detector.detect_events(elig.clean_lc, self.v1_cfg).events]
        pipe, bundle = self.v21, self.bundle
        projected = {k: row[k] for k in pipe.DR4_PARQUET_COLUMNS if k in row}
        star = pipe.parse_dr4_star_row(projected, bundle.eligibility_config, tile_id=tile,
                                      cm_cfg=bundle.common_mode_config)
        if star is None:
            raise EventError("INELIGIBLE", "Frozen v2.1 parser rejected source")
        phot = pipe.prepare_star_photometry(star, bundle.common_mode_model)
        _, _, info = pipe.extract_v2_candidate(
            star["t"], phot["rel_g_cm"], phot["rel_ge"], phot["rel_bp_cm"], phot["rel_bpe"],
            phot["rel_rp_cm"], phot["rel_rpe"], phot["cm_g"], phot["cm_mad"], star,
            acc_cfg=bundle.acceptance_config, return_waveform=False,
            cm_covered_mask=phot.get("cm_covered_mask"), cm_tier_mask=phot.get("cm_tier_mask"))
        return [info]


def validate_marks(row):
    """Reject malformed exact-mark payloads before writing or consuming them."""
    ids, times = row["marked_transit_ids"], row["marked_times"]
    count = row["n_marked_transits"]
    bounds = [row[k] for k in ("t_start", "t_end", "t_peak")]
    if (not all(map(finite, bounds)) or bounds[0] > bounds[1]
            or type(count) is not int or count < 1 or len(ids) != count or len(times) != count
            or len(set(map(int64, ids))) != count or not all(map(finite, times))
            or times != sorted(times) or times[0] != bounds[0] or times[-1] != bounds[1]):
        raise ValueError("Invalid ordered detector transit IDs, times or count")


def load_verified(path):
    """Load exact-event evidence from a checksum-bound merged result."""
    verified, _ = load_verified_with_hashes(path)
    return verified


def load_verified_with_hashes(path):
    """Return verified marks and the hashes of the two artifacts actually read."""
    manifest_bytes = path.with_name("manifest.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    plan = manifest["run_plan"]
    code = plan.get("code_sha")
    if (manifest["format"] != 1 or manifest["events"] != TARGET_COUNT
            or plan["targets"]["sha256"] != TARGET_SHA or plan["detector_configs"] != CONFIGS
            or plan.get("v1_eligibility_hash") != V1_ELIGIBILITY or plan.get("bundle") != asdict(bundle_pin())
            or not isinstance(code, str) or not CODE_SHA.fullmatch(code)):
        raise ValueError("Replay Parquet does not match the merged campaign manifest")
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if digest != manifest["sha256"]:
            raise ValueError("Replay Parquet does not match the merged campaign manifest")
        stream.seek(0)
        table = pq.read_table(stream)
    if not table.schema.equals(SCHEMA, check_metadata=True) or table.num_rows != TARGET_COUNT:
        raise ValueError("Unexpected merged replay schema or event count")
    verified, seen = {}, set()
    for row in table.to_pylist():
        key = int64(row["source_id"]), row["event_id"]
        if key in seen or row["code_sha"] != code:
            raise ValueError(f"Duplicate event or mixed replay SHA: {key}")
        seen.add(key)
        if row["status"] == VERIFIED:
            routed = route(row)
            if (routed is None or routed[0] != row["detector"] or row["reason"] is not None
                    or row["mark_basis"] != REPLAYED or row["detector_config_hash"] != CONFIGS[routed[0]]):
                raise ValueError(f"Invalid verified replay provenance: {key}")
            validate_marks(row)
            verified[key] = row
    return verified, dict(parquet=digest, manifest=hashlib.sha256(manifest_bytes).hexdigest())


def checked_event(row, historical, replay):
    detector = row["detector"]
    for field in ("t_start", "t_end", "t_peak"):
        old, new = historical[field], replay[field]
        if not finite(old) or not finite(new):
            raise EventError("INVALID_ORIGINAL_OR_REPLAY", f"Nonfinite {field}")
        if detector == "v21":
            new = round(float(new), 5)
        if old != new:
            status = "PEAK_MISMATCH" if field == "t_peak" else "ENDPOINT_MISMATCH"
            raise EventError(status, f"{field}: archive={old!r}, replay={new!r}")
    if historical["sign"] != replay["sign"]:
        raise EventError("SIGN_MISMATCH", "Frozen replay returned a different sign")
    old, new = historical["n_marked_transits"], replay["n_marked_transits"]
    if type(old) is not int or type(new) is not int or old < 1 or old != new:
        raise EventError("COUNT_MISMATCH", f"n_marked_transits: archive={old!r}, replay={new!r}")
    result = dict(row, status=VERIFIED, mark_basis=REPLAYED, **{
        k: replay[k] for k in ("t_start", "t_end", "t_peak", "n_marked_transits",
                               "marked_times", "marked_transit_ids")})
    validate_marks(result)
    return result


DATA_ERRORS = (ValueError, KeyError, TypeError, OverflowError, pa.ArrowInvalid, pa.ArrowTypeError)


def process_tile(targets, get, markers, sha):
    """Return one marked or diagnostic row for every target. get(name) stages pinned bytes."""
    result, groups = [], defaultdict(list)
    tile = targets[0]["tile_id"]
    for target in targets:
        try:
            if target["tile_id"] != tile:
                raise ValueError("Mixed-tile work unit")
            key = route(target)
            if key is not None:
                version, ordinal = key
                groups[version].append((target, ordinal))
            else:
                why = ("Pool H single-transit ID is already recorded in the campaign input"
                       if target["event_id"].startswith("poolh:") else "No photometric detector event")
                result.append(without_marks(base(target, sha), "NOT_APPLICABLE", why))
        except EventError as exc:
            result.append(without_marks(base(target, sha), exc.status, str(exc)))
    matches = []
    for version, group in sorted(groups.items()):
        filename = f"{V1 if version == 'v1' else V21}/{tile}/detections_{version}.json"
        try:
            path = get(filename)
        except frozen.ObjectMissing:
            result.extend(without_marks(base(t, sha, version), "MISSING_TILE", filename) for t, _ in group)
            continue
        try:
            archived = original_index(path, tile, version, {t["source_id"] for t, _ in group})
        except DATA_ERRORS as exc:
            result.extend(without_marks(base(t, sha, version), "INVALID_ORIGINAL", str(exc)) for t, _ in group)
            continue
        for target, ordinal in group:
            row = base(target, sha, version)
            try:
                event = original_event(archived, target, version, ordinal)
                if target["n_marked_transits"] != event["n_marked_transits"]:
                    raise EventError("COUNT_MISMATCH", "Original JSON count differs from the campaign count")
                matches.append((row, ordinal, event))
            except EventError as exc:
                result.append(without_marks(row, exc.status, str(exc)))
            except DATA_ERRORS as exc:
                result.append(without_marks(row, "INVALID_ORIGINAL", str(exc)))
    if not matches:
        return result
    filename = f"{V1}/{tile}/clean_lightcurves.parquet"
    try:
        path = get(filename)
    except frozen.ObjectMissing:
        return result + [without_marks(row, "MISSING_TILE", filename) for row, _, _ in matches]
    try:
        curves = clean_rows(path, {row["source_id"] for row, _, _ in matches})
    except DATA_ERRORS as exc:
        return result + [without_marks(row, "INVALID_LIGHTCURVE", str(exc)) for row, _, _ in matches]
    replayed = {}
    for row, ordinal, old in matches:
        sid, version = row["source_id"], row["detector"]
        try:
            found = curves.get(sid, [])
            if len(found) != 1:
                raise EventError("AMBIGUOUS_MATCH" if found else "MISSING_SOURCE",
                                 f"Calibrated tile contains {len(found)} curves for this source")
            if (version, sid) not in replayed:
                replayed[version, sid] = markers.replay(version, tile, found[0])
            events = replayed[version, sid]
            i = ordinal if version == "v1" else 0
            if i >= len(events):
                raise EventError("NO_REPLAY_EVENT", "Frozen detector did not recover the event ordinal")
            result.append(checked_event(row, old, events[i]))
        except EventError as exc:
            result.append(without_marks(row, exc.status, str(exc)))
        except DATA_ERRORS as exc:
            result.append(without_marks(row, "INVALID_REPLAY", str(exc)))
    return result
