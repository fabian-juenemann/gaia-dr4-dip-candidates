"""Build calibration truth from local, generation-pinned inputs. No data fetching."""

if __name__ == "__main__":
    from cat1.calibration.literature_truth import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
import hashlib
import json
import math
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from astropy import units as u
from astropy.coordinates import SkyCoord
from astropy.time import Time, TimeDelta
from astropy.utils import iers
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from scipy.spatial import cKDTree

from cat1.archival.adapters.clocks import GEOCENTER, LAS_CAMPANAS
from cat1.archival.schema import GAIA_OFFSET_JD, finite, gaia_time, position
from cat1.artefact_tests import checked_regular_file

from . import inputs
from .literature_adapters import (
    ADAPTERS, FIELDS, KIRK2016, KIRK2016_ROWS, PRODUCTION_CATALOGUES, PRODUCTION_CATALOGUES_D11B,
    VILLANOVA, VILLANOVA_FILE, VILLANOVA_FLAG_VALUES, VILLANOVA_FORMAT, VILLANOVA_SELECTORS,
    ZTF_EB_TYPES, ZTF_PURITY_DISCLOSURE, ZTF_S4_FILE,
    kepler_source_info, kirk2016_filename, kirk2016_source, period_ratio, read_kirk2016, reported_kepler_source,
    tess_old_width_ok, villanova_snapshot_pin, ztf_purity_disclosure, ztf_purity_note,
)
from .plan import SHA256, canonical_date, json_object, read_plan
from .scope import CALIBRATION_G_EDGES, g_bin, in_design_range, require_g_edges, stamp_g_edges


PROPOSAL = Path(__file__).resolve().parents[2] / "docs" / "LITERATURE_TRUTH.md"
TITLE = "# Literature eclipse truth for release v1.0.0"
DESIGN = re.compile(r"^\x60\x60\x60json literature-truth\n(.*?)^\x60\x60\x60$", re.MULTILINE | re.DOTALL)
D11B_DESIGN = re.compile(r"^\x60\x60\x60json literature-truth-20261208\n(.*?)^\x60\x60\x60$", re.MULTILINE | re.DOTALL)
OBSERVER = {"geocenter": GEOCENTER, "las_campanas": LAS_CAMPANAS}
TDB_TO_TCB = float(TimeDelta(1.0, format="jd", scale="tdb").tcb.jd)
GAIA_ROLES = ("gaia_source", "gaia_eb")
ROSTERS = ("candidates", "campaign")
SNAPSHOTS = "v1_release/snapshots/literature"
ZTF_S4_PREFIX = "v1_release/ztf_z3/s4_rows"
AUDIT_KEY = inputs.LITERATURE_AUDIT_KEY
G_TESTS = ("K4", "K5", "K6")
MAGNITUDE_RULE = "matched_bright_prefix_real_max"
SOURCE_COLUMNS = ("source_id", "ra", "dec", "ref_epoch", "pmra", "pmdec", "phot_g_mean_mag")
PIN_FIELDS = ("uri", "generation", "sha256")
STAMP = pa.struct([pa.field(name, pa.string(), nullable=False) for name in ("role", *PIN_FIELDS)])
LITERATURE_WINDOW_FIELDS = ("primary_time_gaia", "duration_days", "width_phase", "timing_bound_days")
LITERATURE_CYCLE_FIELDS = ("valid_cycle_min", "valid_cycle_max")
ZTF_PRESENCE_ONLY_REASON = "ztf_presence_only_no_window"
KEPLER_PRESENCE_ONLY_REASON = "kepler_presence_only_no_window"
# Owner decisions C91 (2026-12-09, research/owner_answer_20261209_calibrate_all_we_can.txt) and
# LITAMD = (a) point 4 (2026-12-09, owner_answer_20261209_litamd.txt; amendment text sha256
# 84a8499141d98ba8d930878a14143dd58f7262c4db0ccdcdf2eb19182839d5d6, chosen after seeing DR4 data,
# before any calibration result): independent ZTF Chen 2020 EA + DR24 two-Gaussian eclipse width
# truth is admitted across all four right-closed Q1 G bins: bin 1 (10, 13] only for sources with
# ZTF r > 12.5 mag, bin 2 (13, 15] (covering (13, 14] and (14, 15]), bin 3 (15, 16], and
# bin 4 (16, 17], behind windowed TESS (Kepler is presence-only under LITAMD point 3).
ZTF_WIDTH_REFERENCE = "ZTF-Chen2020+DR24-width"
ZTF_WIDTH_G_BINS = (1, 2, 3, 4)
ZTF_WIDTH_BRIGHT_G_BINS = (1,)
# Rule 28 (chosen after seeing DR4 data, before any calibration result; owner decision LITAMD = (a),
# 2026-12-09): Chen et al. (2020), ApJS 249, 18 (arXiv:2005.08662v2, opened 2026-12-08,
# research/ztf_chen2020_arxiv2005_08662_quotes_20261208.md), Sect. 5.4 (ztf2_vari.tex lines 986-989):
# "We estimate the completeness of our catalog by comparison with previously published catalogs based
# on known variables in the ZTF magnitude range deemed reliable (r>12.5 mag), as well as its spatial
# coverage (Dec.>-13 deg)."
ZTF_WIDTH_MIN_RMAG = 12.5
_NULLABLE_TRUTH_FIELDS = frozenset({
    *LITERATURE_WINDOW_FIELDS,
    *LITERATURE_CYCLE_FIELDS,
    "gaia_minus_catalogue_mag", "truth_type",
})
SCHEMA = pa.schema([
    pa.field(name, dtype, nullable=(name in _NULLABLE_TRUTH_FIELDS))
    for name, dtype in (
        ("source_id", pa.int64()), ("primary_time_gaia", pa.float64()), ("period_days", pa.float64()),
        ("duration_days", pa.float64()), ("reference", pa.string()), ("catalogue", pa.string()),
        ("truth_catalogue", pa.string()), ("truth_type", pa.string()),
        ("catalogue_id", pa.string()), ("original_epoch", pa.float64()), ("original_time_system", pa.string()),
        ("original_epoch_offset_jd", pa.float64()), ("original_period_days", pa.float64()),
        ("width_phase", pa.float64()), ("gaia_to_literature_period_ratio", pa.float64()),
        ("match_arcsec", pa.float64()), ("gaia_g_mag", pa.float64()), ("gaia_minus_catalogue_mag", pa.float64()),
        ("timing_bound_days", pa.float64()), ("valid_cycle_min", pa.int64()), ("valid_cycle_max", pa.int64()),
        ("input_objects", pa.list_(STAMP)),
    )
])


def require_keys(value, keys, label):
    if not isinstance(value, dict) or set(value) != set(keys):
        raise ValueError(f"{label}: expected exactly {sorted(keys)}")


def ordered_pair(value):
    return isinstance(value, list) and len(value) == 2 and all(map(finite, value)) and value[0] < value[1]


def policy_digest(policy):
    # Stable across the later manifest pin and approval of the G coverage rule.
    scientific = {k: v for k, v in policy.items() if k not in ("input_manifest_sha256", "magnitude_coverage")}
    return hashlib.sha256(json.dumps(scientific, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def g_range(mags):
    mags = list(mags)
    return dict(count=len(mags), min_g=min(mags, default=None), max_g=max(mags, default=None))


def read_proposal(path=PROPOSAL, *, staging=False):
    raw = path.read_bytes()
    text = raw.decode("utf-8").replace("\r\n", "\n")
    lines = text.splitlines()
    approval_lines = [line for line in lines if line.startswith("Owner approval:")]
    # The only accepted sign-off is the visible header, never a fenced example.
    if len(approval_lines) != 1 or lines[:3] != [TITLE, "", approval_lines[0]]:
        raise ValueError("Literature truth requires one dated Owner approval line in the proposal header")
    approval = None
    if not staging or approval_lines[0] != "Owner approval: (pending)":
        try:
            approval = canonical_date(approval_lines[0].removeprefix("Owner approval: ")).isoformat()
        except ValueError as exc:
            raise ValueError("Literature truth requires dated Owner approval before a production build") from exc
    blocks = DESIGN.findall(text)
    if len(blocks) != 1:
        raise ValueError("Expected one frozen literature-truth JSON block")
    d11b_blocks = D11B_DESIGN.findall(text)
    if len(d11b_blocks) > 1:
        raise ValueError("Expected at most one D11-B literature-truth-20261208 JSON block")
    expected_priority = list(PRODUCTION_CATALOGUES_D11B if d11b_blocks else PRODUCTION_CATALOGUES)
    policy = json_object(d11b_blocks[0] if d11b_blocks else blocks[0])
    require_keys(policy, {
        "input_manifest_sha256", "dr4_start_utc", "dr4_end_exclusive_utc", "match_radius_arcsec",
        "timing_sigma_multiplier", "max_timing_duration_fraction", "period_relative_tolerance",
        "allow_half_double_aliases", "gaia_minus_catalogue_mag", "tess_width_relative_tolerance",
        "tess_max_morphology", "dedup_priority", "magnitude_coverage",
    }, "Literature proposal")
    pin = policy["input_manifest_sha256"]
    if not (staging and pin is None) and (not isinstance(pin, str) or not SHA256.fullmatch(pin)):
        raise ValueError("Owner approval requires a pinned literature input manifest SHA-256")
    coverage = policy["magnitude_coverage"]
    require_keys(coverage, {"rule", "owner_approval"}, "Magnitude coverage")
    if coverage["rule"] != MAGNITUDE_RULE:
        raise ValueError("Unknown literature magnitude coverage rule")
    if not staging or coverage["owner_approval"] is not None:
        try:
            canonical_date(coverage["owner_approval"])
        except ValueError as exc:
            raise ValueError("Magnitude coverage requires separate dated owner approval") from exc
    if canonical_date(policy["dr4_start_utc"]) >= canonical_date(policy["dr4_end_exclusive_utc"]):
        raise ValueError("Invalid DR4 span")
    ceilings = {"match_radius_arcsec": 3600.0 * 180, "timing_sigma_multiplier": math.inf,
                "max_timing_duration_fraction": 0.5, "period_relative_tolerance": 1 / 3,
                "tess_width_relative_tolerance": 1.0, "tess_max_morphology": math.inf}
    for key, ceiling in ceilings.items():
        if not finite(policy[key]) or not 0 < policy[key] < ceiling:
            raise ValueError(f"Invalid literature threshold {key}")
    require_keys(policy["gaia_minus_catalogue_mag"], PRODUCTION_CATALOGUES, "Magnitude bounds")
    if not all(map(ordered_pair, policy["gaia_minus_catalogue_mag"].values())):
        raise ValueError("Invalid literature magnitude bounds")
    if type(policy["allow_half_double_aliases"]) is not bool:
        raise ValueError("Invalid period alias policy")
    if policy["dedup_priority"] != expected_priority:
        raise ValueError(f"Literature dedup priority must be {expected_priority}")
    return policy, approval, hashlib.sha256(raw).hexdigest()


def _validate_catalogues_completeness(catalogues, missing, *, expected):
    if tuple(expected) == PRODUCTION_CATALOGUES_D11B:
        inputs.validate_catalogue_completeness(catalogues, missing)
        return
    present = set(catalogues)
    expected_set = set(expected)
    if (not present or not present <= expected_set or not isinstance(missing, dict)
            or missing.keys() != expected_set - present
            or any(not isinstance(reason, str) or not reason.strip() for reason in missing.values())):
        raise ValueError("Invalid literature catalogue completeness. "
                         "Name the staged catalogues and give a reason for each missing one.")


def _literature_completeness_for(audit, expected, *, schema_names=None):
    if tuple(expected) == PRODUCTION_CATALOGUES_D11B:
        return inputs.literature_completeness(audit, schema_names=schema_names)
    source = reported_kepler_source(audit)
    if audit is None or (isinstance(audit, dict) and "catalogues" not in audit and "catalogues_missing" not in audit):
        return None, inputs.UNVERIFIED
    if (not isinstance(audit, dict) or "catalogues_missing" not in audit
            or not isinstance(audit.get("catalogues"), dict) or not isinstance(audit["catalogues_missing"], dict)):
        raise ValueError("Invalid literature catalogue audit")
    catalogues, missing = audit["catalogues"], audit["catalogues_missing"]
    _validate_catalogues_completeness(catalogues, missing, expected=expected)
    if "kepler" not in missing:
        kepler_counts = catalogues["kepler"]
        if not isinstance(kepler_counts, dict):
            raise ValueError("Invalid literature catalogue audit")
        accepted = kepler_counts.get("accepted")
        accepted_windows = kepler_counts.get("accepted_windows")
        presence_only = kepler_counts.get("presence_only") is True
        mode = source["mode"]
        if inputs.is_litamd_kepler_presence_audit(audit):
            if schema_names is not None and not inputs.has_literature_cycle_columns(schema_names):
                raise ValueError(
                    f"KEPLER_PRESENCE_ONLY literature Parquet is missing {LITERATURE_CYCLE_FIELDS}: "
                    f"{inputs.PRE_LITAMD_REASON}"
                )
            return missing, inputs.KEPLER_PRESENCE_ONLY
        if (mode == KIRK2016 or presence_only
                or (type(accepted_windows) is int and accepted_windows == 0)
                or (type(accepted) is int and accepted == 0)):
            raise ValueError(
                f"Refusing KEPLER_PRESENCE_ONLY audit without LITAMD markers ({inputs.PRE_LITAMD_REASON})"
            )
        if not missing and (mode != VILLANOVA or type(accepted) is not int or accepted < 1):
            return missing, inputs.UNVERIFIED
    return missing, inputs.PARTIAL if missing else inputs.COMPLETE


def manifest_object(raw, expected_hash, *, expected_catalogues=None):
    if hashlib.sha256(raw).hexdigest() != expected_hash:
        raise ValueError("Literature input manifest does not match the approved SHA-256")
    manifest = json_object(raw)
    require_keys(manifest, {"version", *GAIA_ROLES, *ROSTERS, "catalogues", "catalogues_missing"}, "Literature manifest")
    if type(manifest["version"]) is not int or manifest["version"] != 1:
        raise ValueError("Unsupported literature manifest version")
    catalogues = manifest["catalogues"]
    if not isinstance(catalogues, dict) or catalogues.keys() - set(PRODUCTION_CATALOGUES_D11B):
        raise ValueError("Literature manifest allows Kepler, TESS and ZTF S4 only. OGLE is refused in production.")
    missing = manifest["catalogues_missing"]
    if not isinstance(missing, dict):
        raise ValueError("Invalid literature catalogue completeness. "
                         "Name the staged catalogues and give a reason for each missing one.")
    if expected_catalogues is None:
        expected = PRODUCTION_CATALOGUES_D11B if ("ztf" in catalogues or "ztf" in missing) else PRODUCTION_CATALOGUES
    else:
        expected = tuple(expected_catalogues)
    _validate_catalogues_completeness(catalogues, missing, expected=expected)
    return manifest


def validate_catalogue_spec(catalogue, spec, *, data_key):
    extra = {"flag_values"} if catalogue == "kepler" else set()
    require_keys(spec, {"reference", "coordinate_epoch_jyear", "coordinate_format", data_key, *extra}, catalogue)
    if (not isinstance(spec["reference"], str) or not spec["reference"].strip()
            or not finite(spec["coordinate_epoch_jyear"])
            or spec["coordinate_format"] not in ("degrees", "sexagesimal")):
        raise ValueError(f"{catalogue}: missing reference, coordinate epoch or coordinate format")
    if catalogue == "kepler":
        flags = spec["flag_values"]
        require_keys(flags, {"true", "false"}, "Kepler flag encodings")
        if (any(not isinstance(v, list) or not v or any(not isinstance(t, str) or t != t.strip() for t in v)
                for v in flags.values()) or set(flags["true"]) & set(flags["false"])):
            raise ValueError("Kepler flag encodings must be explicit and disjoint")


def kirk2016_manifest_entry(files):
    return dict(reference="Kirk et al. (2016), AJ 151, 68, VizieR J/AJ/151/68",
                coordinate_epoch_jyear=2000.0, coordinate_format="degrees",
                source=kirk2016_source(), files=files)


def validate_catalogue_csv(catalogue, layout):
    require_keys(layout, {"format", "columns"}, f"{catalogue} CSV layout")
    require_keys(layout["columns"], FIELDS[catalogue]["catalog"], f"{catalogue} CSV selectors")
    selectors = layout["columns"].values()
    if (layout["format"] != "csv" or any(not isinstance(v, str) or not v.strip() for v in selectors)
            or len(set(selectors)) != len(selectors)):
        raise ValueError(f"{catalogue} must use distinct exact CSV column names")


def validate_villanova_layout(spec, layout):
    selectors = layout.get("columns") if isinstance(layout, dict) else None
    if isinstance(selectors, dict) and selectors.get("width") == "swidth":
        raise ValueError("Villanova swidth: unit unverified")
    if layout != dict(format=VILLANOVA_FORMAT, columns=VILLANOVA_SELECTORS):
        raise ValueError("Villanova requires the fixed html_all layout and selectors")
    if spec["flag_values"] != VILLANOVA_FLAG_VALUES:
        raise ValueError("Villanova requires the fixed html_all flag encodings")


def validate_ztf_layout(layout):
    require_keys(layout, {"format", "columns"}, "ztf S4 Parquet layout")
    required = FIELDS["ztf"]["s4_rows"]
    optional = {"ztf_rmag"}
    cols = layout["columns"]
    if (layout["format"] != "parquet" or not isinstance(cols, dict)
            or not required <= cols.keys() or cols.keys() - required - optional
            or any(not isinstance(v, str) or not v.strip() for v in cols.values())
            or len(set(cols.values())) != len(cols)):
        raise ValueError("ztf S4 must use parquet format with distinct exact column names")


def read_manifest(path, root, expected_hash, *, expected_catalogues=None):
    manifest = manifest_object(path.read_bytes(), expected_hash, expected_catalogues=expected_catalogues)
    used_paths, used_uris = set(), set()

    def asset(record, *, snapshot_file=None, reviewed_sha256=None, allowed_prefixes=(SNAPSHOTS,)):
        require_keys(record, {"local_file", *PIN_FIELDS}, "Input pin")
        name, uri, generation, sha256 = (record[k] for k in ("local_file", *PIN_FIELDS))
        if (not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", name)
                or not isinstance(uri, str) or not uri.startswith(inputs.BUCKET + "/")
                or not isinstance(sha256, str) or not SHA256.fullmatch(sha256)):
            raise ValueError("Expected a flat local filename and a pinned project bucket URI and SHA-256")
        if reviewed_sha256 is not None and sha256 != reviewed_sha256:
            raise ValueError("Kepler Villanova manifest SHA-256 does not match the reviewed pin")
        obj = uri.removeprefix(inputs.BUCKET + "/")
        inputs.object_url(obj, generation)
        parts = obj.split("/")
        if snapshot_file is not None and not any(
            len(parts) == len(prefix.split("/")) + 2 and parts[:len(prefix.split("/"))] == prefix.split("/")
            and parts[-1] == snapshot_file
            for prefix in allowed_prefixes
        ):
            raise ValueError(f"Expected a pinned {snapshot_file} under {allowed_prefixes[0]}/<run-id>/")
        if name in used_paths or uri in used_uris:
            raise ValueError("Duplicate local filename or bucket URI in literature manifest")
        used_paths.add(name)
        used_uris.add(uri)
        local = checked_regular_file(root, name, "Local literature input")
        if local is None:
            raise ValueError(f"Missing local literature input: {name}")
        if inputs.digest(local) != sha256:
            raise ValueError(f"Local bytes do not match the pinned SHA-256: {name}")
        return local

    paths = {role: asset(manifest[role]) for role in (*GAIA_ROLES, *ROSTERS)}
    adapters = {}
    snapshots = set()
    for catalogue, spec in manifest["catalogues"].items():
        if catalogue == "kepler" and isinstance(spec, dict) and "source" in spec:
            require_keys(spec, set(kirk2016_manifest_entry({})), "Kirk 2016 catalogue")
            if spec != kirk2016_manifest_entry(spec["files"]):
                raise ValueError("Kirk 2016 source metadata must match the fixed catalogue definition")
            require_keys(spec["files"], KIRK2016_ROWS, "Kirk 2016 files")
            adapters[catalogue] = {}
            for role, record in spec["files"].items():
                require_keys(record, {"pin"}, f"Kirk 2016/{role}")
                local = asset(record["pin"], snapshot_file=kirk2016_filename(role))
                adapters[catalogue][role] = local, None
                snapshots.add(record["pin"]["uri"].rsplit("/", 1)[0])
            continue
        validate_catalogue_spec(catalogue, spec, data_key="files")
        require_keys(spec["files"], FIELDS[catalogue], f"{catalogue} files")
        files = {}
        for role, record in spec["files"].items():
            require_keys(record, {"pin", "layout"}, f"{catalogue}/{role}")
            layout = record["layout"]
            reviewed_sha256 = None
            allowed_prefixes = (SNAPSHOTS,)
            if catalogue == "kepler" and isinstance(layout, dict) and layout.get("format") == VILLANOVA_FORMAT:
                reviewed_sha256, _ = villanova_snapshot_pin()
                validate_villanova_layout(spec, layout)
                filename = VILLANOVA_FILE
            elif catalogue == "ztf":
                validate_ztf_layout(layout)
                filename = ZTF_S4_FILE
                allowed_prefixes = (ZTF_S4_PREFIX, SNAPSHOTS)
            else:
                validate_catalogue_csv(catalogue, layout)
                filename = f"{catalogue}.csv"
            local = asset(record["pin"], snapshot_file=filename, reviewed_sha256=reviewed_sha256,
                          allowed_prefixes=allowed_prefixes)
            files[role] = local, layout
            if catalogue != "ztf" or record["pin"]["uri"].startswith(f"{inputs.BUCKET}/{SNAPSHOTS}/"):
                snapshots.add(record["pin"]["uri"].rsplit("/", 1)[0])
        adapters[catalogue] = files
    if snapshots and len(snapshots) != 1:
        raise ValueError("Use one immutable literature snapshot for all staged catalogues")
    return manifest, paths, adapters


def staged_rows(path, columns, excluded):
    parquet = pq.ParquetFile(path)
    schema = parquet.schema_arrow
    if len(set(schema.names)) != len(schema.names) or set(columns) - set(schema.names):
        raise ValueError(f"{path.name}: missing or duplicate staged columns")
    if schema.field("source_id").type != pa.int64():
        raise ValueError(f"{path.name}: source_id must be signed int64")
    for field in set(columns) - {"source_id"}:
        if not (pa.types.is_floating(schema.field(field).type) or pa.types.is_integer(schema.field(field).type)):
            raise ValueError(f"{path.name}: {field} must have a numeric type")
    for batch in parquet.iter_batches(columns=list(columns)):
        if excluded is not None:
            batch = batch.filter(pc.invert(pc.is_in(batch["source_id"], value_set=excluded, skip_nulls=True)))
        for row in batch.to_pylist():
            inputs.checked_id(row["source_id"])
            yield row


def staged_data(paths):
    exclusions = set()
    for role in ROSTERS:
        ids = {row["source_id"] for row in staged_rows(paths[role], ("source_id",), None)}
        if not ids:
            raise ValueError(f"Exclusion roster {role!r} is empty")
        exclusions.update(ids)
    excluded = pa.array(sorted(exclusions), type=pa.int64())
    # Roster membership must not change the set of positional neighbours.
    # Excluded sources can only veto a cone, never supply a truth measurement.
    source = inputs.unique(staged_rows(paths["gaia_source"], SOURCE_COLUMNS, None))
    # No Gaia epoch, eclipse width, phase, frequency error or flux fields are read.
    eb = inputs.unique(staged_rows(paths["gaia_eb"], ("source_id", "frequency"), excluded))
    return exclusions, source, eb


class GaiaMatch:
    def __init__(self, source, epoch, radius):
        rows = [r for r in source.values() if position(r["ra"], r["dec"])]
        self.rows = rows
        self.radius = 2 * math.sin(math.radians(radius / 3600) / 2)
        self.known = np.array([finite(r["ref_epoch"]) and (
            r["ref_epoch"] == epoch or all(finite(r[k]) for k in ("pmra", "pmdec"))) for r in rows], dtype=bool)
        coords = SkyCoord(ra=[r["ra"] for r in rows]*u.deg, dec=[r["dec"] for r in rows]*u.deg)
        east, north = [], []
        for r, known in zip(rows, self.known, strict=True):
            dt = epoch - r["ref_epoch"] if known else 0
            east.append(r["pmra"] * dt if dt else 0)
            north.append(r["pmdec"] * dt if dt else 0)
        coords = coords.directional_offset_by(np.arctan2(east, north)*u.rad, np.hypot(east, north)*u.mas)
        self.tree = cKDTree(coords.cartesian.xyz.value.T)

    def match(self, eclipse):
        target = SkyCoord(eclipse.ra*u.deg, eclipse.dec*u.deg).cartesian.xyz.value
        hits = self.tree.query_ball_point(target, self.radius)
        if not hits:
            return None, "no_position_match"
        if len(hits) != 1 or not self.known[hits[0]]:
            return None, "ambiguous_or_unpropagated_position"
        idx = hits[0]
        chord = np.linalg.norm(self.tree.data[idx] - target)
        return (self.rows[idx], math.degrees(2 * math.asin(min(1.0, chord / 2))) * 3600), None


def dr4_span(policy):
    def days(key):
        stamp = Time(policy[key], scale="utc").tcb
        return float((stamp.jd1 - GAIA_OFFSET_JD) + stamp.jd2)

    with iers.conf.set_temp("auto_download", False):
        return days("dr4_start_utc"), days("dr4_end_exclusive_utc")


def epoch_gaia(eclipse, *, observer=None, epoch=None):
    if epoch is None:
        epoch = eclipse.epoch
    if eclipse.time_system == "BJD(TDB)":
        return gaia_time(epoch, eclipse.time_system, eclipse.offset_jd)
    if eclipse.time_system == "HJD(UTC)" and observer in OBSERVER:
        target = SkyCoord(eclipse.ra*u.deg, eclipse.dec*u.deg)
        location = OBSERVER[observer]
        with iers.conf.set_temp("auto_download", False):
            hjd = Time(eclipse.offset_jd, epoch, format="jd", scale="utc", location=location)
            observed = hjd
            for _ in range(8):
                delay = observed.light_travel_time(target, kind="heliocentric", ephemeris="builtin")
                # HJD is a correction to the numerical UTC JD, not an elapsed UTC
                # interval. Invert it in split UTC JD, including on leap-second days.
                corrected = Time(hjd.jd1, hjd.jd2 - delay.jd, format="jd", scale="utc", location=location)
                if np.all(np.abs((corrected - observed).sec) <= 1e-9):
                    observed = corrected
                    break
                observed = corrected
            else:
                raise ValueError("OGLE heliocentric light-time inversion did not converge")
            bary = observed.light_travel_time(target, kind="barycentric", ephemeris="builtin")
            result = (observed.tdb + bary).tcb
        days = (result.jd1 - GAIA_OFFSET_JD) + result.jd2
        return float(days) if result.isscalar else days
    raise ValueError("Unexpected literature time system or missing HJD observer")


def convert_ephemeris(eclipse, observer):
    epoch = epoch_gaia(eclipse, observer=observer)
    period = eclipse.period * TDB_TO_TCB
    return epoch, period, None if eclipse.width is None else eclipse.width * period


def timing_bound(eclipse, observer, epoch, period, duration, span, allowance, multiplier):
    # Bracket any centre whose nominal window could touch the span after a permitted shift.
    pad = duration / 2 + allowance
    first = math.floor((span[0] - pad - epoch) / period)
    last = math.ceil((span[1] + pad - epoch) / period)
    # Triangle bound on the standard deviation, valid for any epoch-period covariance.
    sigma = TDB_TO_TCB * (eclipse.epoch_error + max(abs(first), abs(last)) * eclipse.period_error)
    bound = multiplier * sigma
    if bound > allowance or eclipse.time_system == "BJD(TDB)":
        return bound
    # HJD(UTC) is not affine in BJD(TCB). Bound the discrepancy of the linear harness
    # prediction by converting individual nominal eclipses, including boundary cycles.
    residual = 0.0
    for start in range(first, last + 1, 4096):
        cycles = np.arange(start, min(start + 4096, last + 1), dtype=np.int64)
        converted = epoch_gaia(eclipse, observer=observer, epoch=eclipse.epoch + cycles * eclipse.period)
        residual = max(residual, float(np.max(np.abs(converted - (epoch + cycles * period)))))
        if bound + residual > allowance:
            break
    return bound + residual


def timing_screen_cycles(eclipse, observer, epoch, period, duration, span, allowance, multiplier):
    """Per-used-cycle timing screen (amendment LITAMD point 2, thresholds 3.0 and 0.15 unchanged).

    Drops only DR4 cycles whose bound exceeds allowance and returns
    (valid_first, valid_last, max_valid_bound, n_total_cycles, n_dropped_cycles),
    or (None, None, min_span_bound, n_total_cycles, n_total_cycles) when zero cycles pass.
    """
    if not (finite(eclipse.epoch_error) and eclipse.epoch_error >= 0
            and finite(eclipse.period_error) and eclipse.period_error >= 0):
        raise ValueError("Timing screen requires finite non-negative epoch and period errors")
    pad = duration / 2 + allowance
    first = math.floor((span[0] - pad - epoch) / period)
    last = math.ceil((span[1] + pad - epoch) / period)
    n_total = max(0, last - first + 1)
    if n_total == 0:
        return None, None, math.inf, 0, 0
    scale = multiplier * TDB_TO_TCB
    if scale * eclipse.epoch_error > allowance:
        min_abs = 0 if first <= 0 <= last else min(abs(first), abs(last))
        return None, None, scale * (eclipse.epoch_error + min_abs * eclipse.period_error), n_total, n_total
    if eclipse.period_error == 0:
        lo, hi = first, last
    else:
        k_cap = math.floor((allowance / scale - eclipse.epoch_error) / eclipse.period_error)
        while k_cap >= 0 and scale * (eclipse.epoch_error + k_cap * eclipse.period_error) > allowance:
            k_cap -= 1
        while scale * (eclipse.epoch_error + (k_cap + 1) * eclipse.period_error) <= allowance:
            k_cap += 1
        lo, hi = max(first, -k_cap), min(last, k_cap)
    if lo > hi:
        min_abs = 0 if first <= 0 <= last else min(abs(first), abs(last))
        return None, None, scale * (eclipse.epoch_error + min_abs * eclipse.period_error), n_total, n_total
    if eclipse.time_system == "BJD(TDB)":
        max_bound = scale * (eclipse.epoch_error + max(abs(lo), abs(hi)) * eclipse.period_error)
        return lo, hi, max_bound, n_total, n_total - (hi - lo + 1)
    valid_min = valid_max = None
    max_bound = 0.0
    min_fail = math.inf
    n_kept = 0
    # technical: 4096-cycle chunk size bounds peak temporary array memory during HJD(UTC) evaluation;
    # every cycle in [lo, hi] is evaluated identically regardless of chunk size, so it cannot change a result.
    chunk_size = 4096
    for start in range(lo, hi + 1, chunk_size):
        cycles = np.arange(start, min(start + chunk_size, hi + 1), dtype=np.int64)
        formal = scale * (eclipse.epoch_error + np.abs(cycles) * eclipse.period_error)
        converted = epoch_gaia(eclipse, observer=observer, epoch=eclipse.epoch + cycles * eclipse.period)
        bounds = formal + np.abs(converted - (epoch + cycles * period))
        ok = bounds <= allowance
        if np.any(ok):
            ok_cycles = cycles[ok]
            c_min, c_max = int(ok_cycles[0]), int(ok_cycles[-1])
            valid_min = c_min if valid_min is None else min(valid_min, c_min)
            valid_max = c_max if valid_max is None else max(valid_max, c_max)
            max_bound = max(max_bound, float(np.max(bounds[ok])))
            n_kept += int(np.sum(ok))
        else:
            min_fail = min(min_fail, float(np.min(bounds)))
    if n_kept == 0:
        return None, None, min_fail, n_total, n_total
    return valid_min, valid_max, max_bound, n_total, n_total - n_kept


def _record_old_rule(eclipse, catalogue, observer, source_id, span, policy, old_options, old_counts):
    """Evaluate superseded pre-LITAMD rules on one matched row for side-by-side receipt reporting."""
    if old_options is None or old_counts is None:
        return
    if catalogue == "ztf":
        old_options[source_id].append(source_id)
        return
    if catalogue == "tess":
        if not tess_old_width_ok(eclipse.width, eclipse.width_2g, policy["tess_width_relative_tolerance"]):
            old_counts["tess_width_disagreement"] += 1
            return
    if not (finite(eclipse.epoch_error) and eclipse.epoch_error > 0
            and finite(eclipse.period_error) and eclipse.period_error > 0):
        old_counts["missing_or_invalid_timing_uncertainty"] += 1
        return
    epoch, period, duration = convert_ephemeris(eclipse, observer)
    allowance = duration * policy["max_timing_duration_fraction"]
    if timing_bound(eclipse, observer, epoch, period, duration, span, allowance,
                    policy["timing_sigma_multiplier"]) > allowance:
        old_counts["timing_uncertainty_exceeds_allowance"] += 1
        return
    old_options[source_id].append(source_id)


def select(eclipses, catalogue, observer, matches, excluded, eb, policy, counts, *,
           old_options=None, old_counts=None):
    mag_bounds = policy["gaia_minus_catalogue_mag"].get(catalogue)
    if mag_bounds is None and catalogue != "ztf":
        raise KeyError(catalogue)
    span = dr4_span(policy)

    def _reject_both(reason):
        counts[reason] += 1
        if old_counts is not None:
            if catalogue == "tess" and not tess_old_width_ok(
                    eclipse.width, eclipse.width_2g, policy["tess_width_relative_tolerance"]):
                old_counts["tess_width_disagreement"] += 1
            elif catalogue == "kepler" and not (
                    finite(eclipse.epoch_error) and eclipse.epoch_error > 0
                    and finite(eclipse.period_error) and eclipse.period_error > 0):
                old_counts["missing_or_invalid_timing_uncertainty"] += 1
            else:
                old_counts[reason] += 1

    for eclipse in eclipses:
        ztf_s4 = catalogue == "ztf" and eclipse.truth_type is not None
        if ztf_s4 and eclipse.truth_type not in ZTF_EB_TYPES:
            raise ValueError(f"Invalid ZTF truth_type: {eclipse.truth_type!r}")
        if not ztf_s4 and eclipse.width is None:
            _reject_both("missing_primary_eclipse_width")
            continue
        match, reason = matches.match(eclipse)
        if match is None:
            _reject_both(reason)
            continue
        star, separation = match
        source_id = star["source_id"]
        if ztf_s4 and eclipse.gaia_source_id is not None and source_id != eclipse.gaia_source_id:
            _reject_both("s4_source_id_mismatch")
            continue
        if source_id in excluded:
            _reject_both("excluded_source")
            continue
        if mag_bounds is not None:
            lower, upper = mag_bounds
            if not finite(star["phot_g_mean_mag"]) or not lower <= star["phot_g_mean_mag"] - eclipse.mag <= upper:
                _reject_both("magnitude_disagreement")
                continue
        elif not finite(star["phot_g_mean_mag"]):
            _reject_both("missing_gaia_g_mag")
            continue
        frequency = eb.get(source_id, {}).get("frequency")
        if not finite(frequency) or frequency <= 0:
            _reject_both("no_usable_gaia_eb")
            continue
        ratio = period_ratio(eclipse.period * TDB_TO_TCB, 1 / frequency,
                             policy["period_relative_tolerance"], policy["allow_half_double_aliases"])
        if ratio is None:
            _reject_both("gaia_period_disagreement")
            continue
        _record_old_rule(eclipse, catalogue, observer, source_id, span, policy, old_options, old_counts)
        if ztf_s4:
            # ZTF Chen 2020 Table 2 supplies no width, no timing errors, and no documented HJD time scale;
            # never fabricate primary_time_gaia, duration_days, width_phase, or timing_bound_days.
            diff_mag = star["phot_g_mean_mag"] - eclipse.mag if finite(eclipse.mag) else None
            yield dict(source_id=source_id, primary_time_gaia=None, period_days=eclipse.period * TDB_TO_TCB,
                       duration_days=None, catalogue="ztf", truth_catalogue="ztf", truth_type=eclipse.truth_type,
                       catalogue_id=eclipse.catalogue_id, original_epoch=eclipse.epoch,
                       original_time_system=eclipse.time_system, original_epoch_offset_jd=eclipse.offset_jd,
                       original_period_days=eclipse.period, width_phase=None,
                       gaia_to_literature_period_ratio=ratio, match_arcsec=separation,
                       gaia_g_mag=star["phot_g_mean_mag"], gaia_minus_catalogue_mag=diff_mag,
                       timing_bound_days=None, valid_cycle_min=None, valid_cycle_max=None)
            continue
        if catalogue == "kepler":
            # Amendment LITAMD point 3 (2026-12-09): Kepler never yields eclipse windows;
            # rows passing all non-timing cuts enter as presence-only known EBs.
            yield dict(source_id=source_id, primary_time_gaia=None, period_days=eclipse.period * TDB_TO_TCB,
                       duration_days=None, catalogue="kepler", truth_catalogue="kepler", truth_type=None,
                       catalogue_id=eclipse.catalogue_id, original_epoch=eclipse.epoch,
                       original_time_system=eclipse.time_system, original_epoch_offset_jd=eclipse.offset_jd,
                       original_period_days=eclipse.period, width_phase=None,
                       gaia_to_literature_period_ratio=ratio, match_arcsec=separation,
                       gaia_g_mag=star["phot_g_mean_mag"],
                       gaia_minus_catalogue_mag=star["phot_g_mean_mag"] - eclipse.mag,
                       timing_bound_days=None, valid_cycle_min=None, valid_cycle_max=None)
            continue
        epoch, period, duration = convert_ephemeris(eclipse, observer)
        allowance = duration * policy["max_timing_duration_fraction"]
        valid_min, valid_max, bound, n_total, n_dropped = timing_screen_cycles(
            eclipse, observer, epoch, period, duration, span, allowance, policy["timing_sigma_multiplier"],
        )
        if valid_min is None:
            counts["timing_uncertainty_exceeds_allowance"] += 1
            continue
        if n_dropped > 0:
            counts["timing_cycles_dropped_rows"] += 1
            counts["timing_cycles_dropped"] += n_dropped
        counts["timing_cycles_kept"] += n_total - n_dropped
        yield dict(source_id=source_id, primary_time_gaia=epoch, period_days=period, duration_days=duration,
                   catalogue=catalogue, truth_catalogue=catalogue, truth_type=None,
                   catalogue_id=eclipse.catalogue_id, original_epoch=eclipse.epoch,
                   original_time_system=eclipse.time_system, original_epoch_offset_jd=eclipse.offset_jd,
                   original_period_days=eclipse.period, width_phase=eclipse.width,
                   gaia_to_literature_period_ratio=ratio, match_arcsec=separation,
                   gaia_g_mag=star["phot_g_mean_mag"],
                   gaia_minus_catalogue_mag=star["phot_g_mean_mag"] - eclipse.mag,
                   timing_bound_days=bound, valid_cycle_min=valid_min, valid_cycle_max=valid_max)


def truth_metadata(truth_row):
    """Extract and validate truth_catalogue and truth_type from a staged literature row (fail closed)."""
    if not isinstance(truth_row, dict):
        raise ValueError("Expected literature truth row dict")
    cat = truth_row.get("truth_catalogue", truth_row.get("catalogue"))
    if cat not in PRODUCTION_CATALOGUES_D11B:
        raise ValueError(f"Unsupported truth_catalogue: {cat!r}")
    ttype = truth_row.get("truth_type")
    if cat == "ztf":
        if ttype not in ZTF_EB_TYPES:
            raise ValueError(f"ZTF truth row requires truth_type in {ZTF_EB_TYPES}, got {ttype!r}")
    elif ttype is not None:
        raise ValueError(f"Unexpected truth_type {ttype!r} for catalogue {cat!r}")
    return {"truth_catalogue": cat, "truth_type": ttype}


def ztf_width_bin_rejection(g_mag, ztf_rmag=None, *, g_edges=CALIBRATION_G_EDGES,
                            allowed_bins=ZTF_WIDTH_G_BINS):
    """Return None if (g_mag, ztf_rmag) satisfies the shared ZTF measured-width G-bin and r-mag gate."""
    edges = require_g_edges({"g_edges": g_edges})
    if not inputs.finite(g_mag):
        return "outside_allowed_g_bins"
    b = g_bin(edges, float(g_mag))
    if b not in allowed_bins:
        return "outside_allowed_g_bins"
    if b in ZTF_WIDTH_BRIGHT_G_BINS and (not inputs.finite(ztf_rmag) or float(ztf_rmag) <= ZTF_WIDTH_MIN_RMAG):
        return "bright_ztf_rmag_not_above_reliable_limit"
    return None


def literature_window_policy(truth_row, *, g_mag=None, g_edges=CALIBRATION_G_EDGES):
    """Enforce literature window policy keyed on truth_catalogue and reference (fail closed both ways).

    Returns (meta, has_window) where:
    - presence-only ZTF rows (truth_catalogue == 'ztf' and reference != ZTF_WIDTH_REFERENCE) must keep
      all four window fields null (delegated vote ZW) and return has_window = False;
    - measured-width ZTF rows (truth_catalogue == 'ztf', truth_type == 'EA', reference == ZTF_WIDTH_REFERENCE;
      owner C91 & LITAMD point 4, 2026-12-09) and Kepler/TESS rows require all valid finite window fields
      and return True; bin 1 (10, 13] ZTF width rows additionally require finite ZTF r > 12.5 mag.
    """
    meta = truth_metadata(truth_row)
    if meta["truth_catalogue"] == "kepler":
        # Amendment LITAMD point 3 (2026-12-09): Kepler never yields eclipse windows.
        for field in (*LITERATURE_WINDOW_FIELDS, *LITERATURE_CYCLE_FIELDS):
            if truth_row.get(field) is not None:
                raise ValueError(
                    f"Invalid independent literature eclipse ephemeris: Kepler presence-only truth row "
                    f"must keep {field} null, got {truth_row.get(field)!r}"
                )
        return meta, False
    if meta["truth_catalogue"] == "ztf":
        if truth_row.get("reference") != ZTF_WIDTH_REFERENCE:
            for field in (*LITERATURE_WINDOW_FIELDS, *LITERATURE_CYCLE_FIELDS):
                if truth_row.get(field) is not None:
                    raise ValueError(
                        f"Invalid independent literature eclipse ephemeris: ZTF presence-only truth row "
                        f"must keep {field} null, got {truth_row.get(field)!r}"
                    )
            return meta, False
        if meta["truth_type"] != "EA":
            raise ValueError(
                f"Invalid independent literature eclipse ephemeris: {ZTF_WIDTH_REFERENCE} requires "
                f"truth_type 'EA', got {meta['truth_type']!r}"
            )
        rmag = truth_row.get("ztf_rmag")
        row_g = truth_row.get("gaia_g_mag")
        if row_g is None and g_mag is None:
            raise ValueError(
                f"Invalid independent literature eclipse ephemeris: {ZTF_WIDTH_REFERENCE} requires "
                "Gaia G magnitude (g_mag or truth_row['gaia_g_mag']) for G-bin and bright-r gating"
            )
        for mag_val in (row_g, g_mag):
            if mag_val is None:
                continue
            rej = ztf_width_bin_rejection(mag_val, rmag, g_edges=g_edges)
            if rej == "outside_allowed_g_bins":
                raise ValueError(
                    f"Invalid independent literature eclipse ephemeris: {ZTF_WIDTH_REFERENCE} is restricted "
                    f"to Gaia G bins {ZTF_WIDTH_G_BINS}, got gaia_g_mag={mag_val!r}"
                )
            if rej == "bright_ztf_rmag_not_above_reliable_limit":
                raise ValueError(
                    f"Invalid independent literature eclipse ephemeris: {ZTF_WIDTH_REFERENCE} in bright "
                    f"Gaia G bin(s) {ZTF_WIDTH_BRIGHT_G_BINS} requires ZTF r > {ZTF_WIDTH_MIN_RMAG} mag, "
                    f"got ztf_rmag={rmag!r}"
                )
    ref, period, duration, width_phase, timing_bound = (
        truth_row.get(name)
        for name in ("primary_time_gaia", "period_days", "duration_days", "width_phase", "timing_bound_days")
    )
    reference = truth_row.get("reference")
    # technical: 0 < duration < period, 0 < width_phase < 1, and timing_bound >= 0 are definitional bounds
    # of an eclipse duration, phase fraction, and non-negative uncertainty bound; they can only raise.
    if (not all(inputs.finite(value) for value in (ref, period, duration, width_phase, timing_bound))
            or not 0 < duration < period
            or not 0 < width_phase < 1
            or timing_bound < 0
            or not isinstance(reference, str) or not reference.strip()):
        raise ValueError("Invalid independent literature eclipse ephemeris")
    cmin, cmax = truth_row.get("valid_cycle_min"), truth_row.get("valid_cycle_max")
    if cmin is not None or cmax is not None:
        if (isinstance(cmin, bool) or isinstance(cmax, bool)
                or not isinstance(cmin, (int, np.integer)) or not isinstance(cmax, (int, np.integer))
                or int(cmin) > int(cmax)):
            raise ValueError("Invalid independent literature eclipse cycle bounds")
    return meta, True


def annotate_ka_output_row(row, truth_row):
    """Attach truth_catalogue (and truth_type) to a KA output row without changing any KA gate."""
    if not isinstance(row, dict):
        raise ValueError("Expected KA output row dict")
    cohort = row.get("cohort")
    if cohort in ("real", "depth"):
        if truth_row is None:
            raise ValueError(f"KA {cohort} row requires staged literature truth metadata")
        meta = truth_metadata(truth_row)
    else:
        meta = {"truth_catalogue": None, "truth_type": None}
    return dict(row, **meta)


def ka_ztf_dependence_disclosure(counts_by_catalogue):
    """Structured disclosure that KA uses ZTF archival photometry while keeping KA gates unchanged."""
    counts = {str(k): int(v) for k, v in dict(counts_by_catalogue).items()}
    return {
        "ka_gates_changed": False,
        "dependence": (
            "KA evaluates ZTF archival photometry; ZTF S4 truth rows originate from ZTF DR2 periodic "
            "variables, so KA real-eclipse controls from ZTF share the same survey. KA gates are "
            "unchanged, and every KA output row carries truth_catalogue so KA results can be split "
            "by truth source (Kepler/TESS vs ZTF)."
        ),
        "counts_by_truth_catalogue": counts,
        "ztf_purity_disclosure": ztf_purity_disclosure(),
    }


def _g_bin_label(edges, mag):
    idx = g_bin(edges, mag)
    if idx is None:
        return "outside"
    return f"{edges[idx - 1]}-{edges[idx]}"


def provenance(role, pin):
    return {"role": role, **{name: pin[name] for name in PIN_FIELDS}}


def build(root, manifest_path, out, *, proposal_path=PROPOSAL, staging=False, g_edges=None):
    """Build create-only, after verifying the approval and all local asset hashes."""
    policy, approval, proposal_hash = read_proposal(proposal_path, staging=staging)
    # Staging records its own manifest hash; only production uses the owner-approved pin.
    manifest_hash = inputs.digest(manifest_path) if staging else policy["input_manifest_sha256"]
    expected_catalogues = None if staging else tuple(policy["dedup_priority"])
    manifest, paths, adapters = read_manifest(
        manifest_path, root, manifest_hash, expected_catalogues=expected_catalogues,
    )
    missing = manifest["catalogues_missing"]
    active_expected = (
        PRODUCTION_CATALOGUES_D11B
        if (not staging and tuple(policy["dedup_priority"]) == PRODUCTION_CATALOGUES_D11B)
        or "ztf" in adapters or "ztf" in missing
        else PRODUCTION_CATALOGUES
    )
    if not staging and missing:
        inputs.require_complete_literature(missing, inputs.PARTIAL)
    excluded, sources, eb = staged_data(paths)
    edges = require_g_edges({"g_edges": CALIBRATION_G_EDGES if g_edges is None else g_edges})
    catalogue_order = [name for name in policy["dedup_priority"] if name in adapters]
    effective_policy = (
        dict(policy, dedup_priority=list(active_expected))
        if active_expected != tuple(policy["dedup_priority"])
        else policy
    )
    audit = {"proposal_sha256": proposal_hash, "manifest_sha256": manifest_hash,
             "policy_sha256": policy_digest(effective_policy), "build_mode": "staging" if staging else "production",
             "catalogue_order": catalogue_order, "catalogues_missing": missing,
             "owner_approval": None if staging else approval, "excluded_ids": len(excluded), "catalogues": {},
             "kepler_source": None}
    winners, matchers = {}, {}
    collected_options, collected_pins = {}, {}
    old_options_by_cat, old_counts_by_cat = {}, {}
    for catalogue in catalogue_order:
        spec = manifest["catalogues"][catalogue]
        counts = Counter(accepted=0)
        old_counts = Counter(accepted=0)
        audit["catalogues"][catalogue] = counts
        old_counts_by_cat[catalogue] = old_counts
        epoch = spec["coordinate_epoch_jyear"]
        if epoch not in matchers:
            matchers[epoch] = GaiaMatch(sources, epoch, policy["match_radius_arcsec"])
        use_kirk2016 = catalogue == "kepler" and "source" in spec
        adapter = read_kirk2016 if use_kirk2016 else ADAPTERS[catalogue]
        missing_ephemeris_rows = []
        adapter_options = {}
        if catalogue == "kepler" and not use_kirk2016:
            adapter_options = {"missing_ephemeris_rows": missing_ephemeris_rows, "old_counts": old_counts}
        elif catalogue == "tess":
            adapter_options = {"old_counts": old_counts}
        records = adapter(adapters[catalogue], spec, policy, counts, **adapter_options)
        if use_kirk2016 or catalogue == "ztf":
            records = list(records)
            old_counts["catalogue_rows"] = counts["catalogue_rows"]
        options, old_options = defaultdict(list), defaultdict(list)
        for row in select(records, catalogue, spec.get("hjd_observer"), matchers[epoch], excluded, eb, policy, counts,
                          old_options=old_options, old_counts=old_counts):
            options[row["source_id"]].append(row)
        if catalogue == "kepler":
            audit["kepler_source"] = spec["source"] if use_kirk2016 else kepler_source_info(
                VILLANOVA, {"catalog": counts["catalogue_rows"]})
            if missing_ephemeris_rows:
                audit["kepler_missing_ephemeris_rows"] = missing_ephemeris_rows
        counts["matched_before_dedup"] = sum(map(len, options.values()))
        pins = [provenance(role, spec["files"][role]["pin"]) for role in sorted(spec["files"])]
        pins.extend(provenance(role, manifest[role]) for role in GAIA_ROLES)
        collected_options[catalogue] = options
        collected_pins[catalogue] = pins
        old_options_by_cat[catalogue] = old_options

    # Amendment LITAMD point 3: windowed catalogues (TESS) precede presence-only catalogues
    # (Kepler, ZTF) so presence-only Kepler rows never shadow valid TESS eclipse windows.
    new_dedup_order = (
        [c for c in catalogue_order if c not in ("kepler", "ztf")]
        + [c for c in catalogue_order if c in ("kepler", "ztf")]
    )
    for catalogue in new_dedup_order:
        spec = manifest["catalogues"][catalogue]
        counts = audit["catalogues"][catalogue]
        pins = collected_pins[catalogue]
        ztf_by_type = Counter()
        ztf_by_bin = Counter()
        for source_id, rows in collected_options[catalogue].items():
            if len(rows) != 1:
                counts["ambiguous_within_catalogue"] += len(rows)
            elif source_id in winners:
                counts["lower_dedup_priority"] += 1
            else:
                winners[source_id] = dict(rows[0], reference=spec["reference"].strip(), input_objects=pins)
                counts["accepted"] += 1
                if catalogue == "ztf":
                    ztf_by_type[rows[0]["truth_type"]] += 1
                    ztf_by_bin[_g_bin_label(edges, rows[0]["gaia_g_mag"])] += 1
        if catalogue == "kepler":
            counts["presence_only"] = True
            counts["accepted_windows"] = 0
            counts["accepted_presence_only"] = counts["accepted"]
        elif catalogue == "ztf":
            counts["accepted_windows"] = 0
            counts["accepted_presence_only"] = counts["accepted"]
            counts["accepted_by_type"] = {t: ztf_by_type.get(t, 0) for t in ZTF_EB_TYPES}
            counts["accepted_by_g_bin"] = {
                f"{lo}-{hi}": ztf_by_bin.get(f"{lo}-{hi}", 0) for lo, hi in zip(edges, edges[1:])
            }
        else:
            counts["accepted_windows"] = counts["accepted"]
            counts["accepted_presence_only"] = 0

    # Superseded pre-LITAMD rules evaluated side by side in original dedup priority order.
    old_winners = set()
    for catalogue in catalogue_order:
        oc = old_counts_by_cat[catalogue]
        for source_id, rows in old_options_by_cat[catalogue].items():
            if len(rows) != 1:
                oc["ambiguous_within_catalogue"] += len(rows)
            elif source_id in old_winners:
                oc["lower_dedup_priority"] += 1
            else:
                old_winners.add(source_id)
                oc["accepted"] += 1
        oc["accepted_windows"] = 0 if catalogue == "ztf" else oc["accepted"]
    audit["rule_comparison"] = {
        "amendment": "LITAMD",
        "old_rule": {
            "label": "superseded pre-LITAMD rules (TESS 2g/pf 0.20 cross-check, worst-cycle timing bound, Kepler windowed)",
            "catalogues": {cat: dict(old_counts_by_cat[cat]) for cat in catalogue_order},
            "output_rows": len(old_winners),
        },
        "new_rule": {
            "label": "LITAMD (2026-12-09): TESS prim_width_pf alone, per-used-cycle timing screen, Kepler KEPLER_PRESENCE_ONLY",
            "catalogues": {cat: dict(audit["catalogues"][cat]) for cat in catalogue_order},
            "output_rows": len(winners),
        },
    }

    _, status = _literature_completeness_for(audit, active_expected, schema_names=SCHEMA.names)
    audit["literature_status"] = status
    audit["kepler_before_tess_dedup_enabled"] = status == inputs.COMPLETE
    if not staging:
        inputs.require_complete_literature(missing, status)
    if "ztf" in catalogue_order:
        accepted_by_cat = {cat: audit["catalogues"][cat]["accepted"] for cat in catalogue_order}
        audit["ztf_purity_disclosure"] = ztf_purity_disclosure()
        audit["ka_truth_dependence_disclosure"] = ka_ztf_dependence_disclosure(accepted_by_cat)
    audit["output_rows"] = len(winners)
    audit = stamp_g_edges(audit)
    audit["gaia_g_coverage"] = {
        test: dict(literature_pool=g_range(row["gaia_g_mag"] for row in winners.values()
                                         if in_design_range(row["gaia_g_mag"])),
                   real_eclipse_cohort=None, status="NOT_RUN")
        for test in G_TESTS
    }
    table = pa.Table.from_pylist([winners[sid] for sid in sorted(winners)], schema=SCHEMA)
    table = table.replace_schema_metadata({AUDIT_KEY: json.dumps(audit, sort_keys=True)})
    # atomic-publication: out
    with TemporaryDirectory(dir=out.parent, prefix=".literature-") as scratch:
        temporary = Path(scratch) / out.name
        pq.write_table(table, temporary)
        os.link(temporary, out)
    return audit


def staged_audit(path):
    return inputs.literature_audit(path)


def approved_coverage(path, *, g_edges, proposal_path=None):
    audit = staged_audit(path)
    schema_names = tuple(pq.ParquetFile(path).schema_arrow.names)
    if isinstance(audit, dict) and "catalogues_missing" in audit:
        if not isinstance(audit["catalogues_missing"], dict):
            raise ValueError("Invalid literature catalogue audit")
        audit_expected = (
            PRODUCTION_CATALOGUES_D11B
            if "ztf" in (audit.get("catalogues") or {}) or "ztf" in audit["catalogues_missing"]
            else PRODUCTION_CATALOGUES
        )
    else:
        audit_expected = PRODUCTION_CATALOGUES_D11B
    inputs.require_complete_literature(*_literature_completeness_for(audit, audit_expected, schema_names=schema_names))
    policy, _, _ = read_proposal(PROPOSAL if proposal_path is None else proposal_path)
    expected = tuple(policy["dedup_priority"])
    if expected != audit_expected:
        inputs.require_complete_literature(*_literature_completeness_for(audit, expected, schema_names=schema_names))
    if not audit or (audit.get("policy_sha256"), audit.get("manifest_sha256"), audit.get("catalogue_order")) != (
            policy_digest(policy), policy["input_manifest_sha256"], list(expected)):
        raise ValueError("Literature truth does not match the approved scientific policy and pinned manifest")
    inputs.verify_literature_edges(audit, g_edges)
    return policy["magnitude_coverage"], audit["gaia_g_coverage"]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True, help="Local copies of pinned objects")
    parser.add_argument("--manifest", type=Path, required=True, help="Approved JSON input manifest")
    parser.add_argument("--out", type=Path, required=True, help="New local literature.parquet")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    try:
        audit = build(args.root, args.manifest, args.out, g_edges=read_plan().design["g_edges"])
    except (ValueError, OSError) as exc:
        parser.exit(2, f"{exc}\n")
    print(json.dumps(audit, indent=2, sort_keys=True))
