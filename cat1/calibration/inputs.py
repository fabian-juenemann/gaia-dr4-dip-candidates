"""Verify and project bounded control extracts made from the project's bucket copies."""

from collections import Counter, defaultdict
from dataclasses import dataclass
import hashlib
import json
import math
from pathlib import Path
import re

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from cat1 import artefact_tests, config, events, fetch_esa_full as esa, novelty_dr4
from cat1.archival import schema as archive_schema

from . import K1_ERRORS, K1_ERRORS_OBJECT, K1_ERRORS_PREFIXES, extinction, ke_inputs
from .literature_adapters import KIRK2016, PRODUCTION_CATALOGUES_D11B, VILLANOVA, reported_kepler_source
from .plan import SHA256, canonical_date, json_object, verify_dated_approval
from .scope import g_bin, in_design_range, require_g_edges


MANIFEST = "inputs.json"
KEY = ("source_id", "transit_id")
BANDS = ("g", "bp", "rp")
# g_n_obs (GDR4 docs §25.12.1, CCD transits behind g_flux) is required, because the CCD rule
# (config.CCD_MIN_N_OBS) reads it per transit. A staged file without the column is refused (rebuild);
# a null value stays None and gives NOT_TESTABLE in artefact_tests.ccd_count_mask, never 0.
PHOT = (*KEY, *(f"{band}_obs_time" for band in BANDS),
        *(f"{band}_{key}" for band in BANDS for key in ("flux", "flux_error", "mag")),
        "phot_ccd_proc_flags", "transit_acq_flags", "transit_proc_flags", "xp_ccd_info_flags", "g_n_obs")
SOURCE = ("source_id", "phot_g_mean_mag", "phot_variable_flag", "ra", "dec",
          "ref_epoch", "pmra", "pmdec")
AST = (*KEY, "scan_pos_angle")
# PC1 = (a): inputs of the Test 2 AL offset (cat1.events.epoch_al_offset_detail), read when the pinned
# asset carries them, so controls and candidates use identical code; absent columns give no offset (fail closed).
AST_OFFSET = ("centroid_pos_al", "calculated_pos_al", "ra0", "dec0", "obs_time_tcb", "obs_time_bary_corr",
              "parallax_factor_al", "colour_factor_al", "nu_eff_used_in_astrometry")
SOURCE_OFFSET = tuple(name for name in events.SOURCE_ASTROMETRY.names if name != "source_id")
AF = (*KEY, *artefact_tests.AF_FIELDS)
EPHEMERIS = (
    "source_id", "reference_time", "frequency", "frequency_error",
    *(f"derived_{component}_ecl_{key}" for component in ("primary", "secondary")
      for key in ("phase", "duration", "phase_error")),
)
LITERATURE = ("source_id", "primary_time_gaia", "period_days", "duration_days",
              "width_phase", "timing_bound_days", "reference", "truth_catalogue", "truth_type")
LITERATURE_CYCLE_FIELDS = ("valid_cycle_min", "valid_cycle_max")
LITERATURE_AUDIT_KEY = b"literature_truth_audit"
COMPLETE = "COMPLETE"
PARTIAL = "PARTIAL"
UNVERIFIED = "UNVERIFIED"
KEPLER_PRESENCE_ONLY = "KEPLER_PRESENCE_ONLY"
PRE_LITAMD_REASON = "pre-LITAMD build, rebuild required"
KEPLER_PRESENCE_APPROVAL_PREFIX = "Kepler catalogue present, no Kepler eclipse windows: "
KEPLER_PRESENCE_APPROVAL_KEYS = frozenset({
    "amendment",
    "owner_approval",
    "owner_approval_source",
    "owner_approval_source_sha256",
    "amendment_source",
    "amendment_sha256",
})
# Amendment LITAMD (2026-12-09, research/owner_answer_20261209_litamd.txt, docs/PREREGISTRATION.md):
# owner decision LITAMD = (a) replaces usable Kepler windows with KEPLER_PRESENCE_ONLY.
REVIEWED_KEPLER_PRESENCE = {
    "amendment": "LITAMD",
    "owner_approval": "2026-12-09",
    "owner_approval_source": "research/owner_answer_20261209_litamd.txt",
    "owner_approval_source_sha256": "92e8bb4b369a690c55b619a35fda49ee5e4d2cd41e8ff9851b482707718b65e7",
    "amendment_source": "docs/PREREGISTRATION.md",
    "amendment_sha256": "84a8499141d98ba8d930878a14143dd58f7262c4db0ccdcdf2eb19182839d5d6",
}
SPURIOUS = ("source_id", "phot_g_scanangle_sig24")
K1_HARMONICS = (2, 4, 24)
K1_PUBLISHED_N = "phot_g_n_obs_excl_epsl"
K1_PUBLISHED_SCAN = (
    *(f"phot_g_scanangle_ampl{k}{suffix}" for k in K1_HARMONICS for suffix in ("", "_over_error")),
    *(f"phot_g_scanangle_sig{k}" for k in K1_HARMONICS),
    "phot_g_scanangle_red_chi2", "phot_g_scanangle_f2", "phot_g_corr_ipd",
)
K1_PUBLISHED = ("source_id", K1_PUBLISHED_N, *K1_PUBLISHED_SCAN)
K1_PHASE = "ipd_gof_harmonic_phase"
K1_FLAGS = "vari_epoch_flags.parquet"
K1_FLAGS_PRODUCT = "VariEpochFlags"
K1_CCD_MASK = "g_rfov_ccd_used"
# Checked-in ESA coefficients documented in docs/PREREGISTRATION.md, item 9.
K1_ERRORS_SHA256 = "ab1ace3f92c9f65d21ef4b0be7441d3fd6da8c5d452b4f6a5aa718004ee86bf3"
CAMPAIGN_EXCLUSION = "campaign_exclusion.parquet"
CAMPAIGN_OBJECT = "v1_release/inputs/all57k_targets.parquet"
K1_REQUIRED = {K1_ERRORS, CAMPAIGN_EXCLUSION}
ARCHIVE_LIGHT = (
    "source_id", "survey", "data_release", "field_id", "instrument_band", "time", "time_scale", "time_offset_jd",
    "error", "flags", "quality_mask", "photometry_id", "object_path", "checksum", "retrieved_utc",
    "served_by", "mag", "flux", "flux_unit", "pixel_scale_arcsec", "aperture_radius_arcsec",
)
ARCHIVE_COVERAGE = (
    "source_id", "data_release", "field_id", "instrument_band", "start_gaia", "end_gaia", "bright_limit_mag",
    "faint_limit_mag", "target_mag", "comparison_scatter_fraction",
)
ARCHIVE_FIELD = ("target_source_id", *SOURCE[:2], *SOURCE[3:], "radius_arcsec")
ESA_PRODUCTS = {
    "sources.parquet": "GaiaSource", "phot.parquet": "EpochPhotometry",
    "eb.parquet": "VariEclipsingBinary", "spurious.parquet": "SpuriousSignal",
}
BASE_FILES = {*ESA_PRODUCTS, "candidates.parquet", "literature.parquet", "ast.parquet", "af.parquet",
              "gaps.parquet"}
EXTINCTION = "ka_extinction_curve.json"
BUCKET = esa.BUCKET
OBJECT_PATH = re.compile(r"v1_release(?:/[a-zA-Z0-9_][a-zA-Z0-9_.=-]*)+")
GENERATION = re.compile(r"[1-9][0-9]*")
MD5 = re.compile(r"[0-9a-f]{32}")
NATIVE_PARTITION = "native_partition"
KA_ROSTER_LINEAGE = {"campaign": "comparison_campaign_roster", "pool": "comparison_pool_roster"}
KA_CELL_METADATA = b"ka_ztf_cells"
KA_CELL_WORDING = "KA is calibrated only for these cells"
KA_FLOOR_METADATA = b"ka_ztf_comparison_rule"
KA_FLOOR_RULE_ID = b"production-quiet-primary-ztf-screened-v3"
KA_COMPARISON_METADATA = b"ka_ztf_comparison_inputs"
KA_FLOOR_FIELDS = (("comparison_count", archive_schema.I), ("comparison_floor_status", archive_schema.S),
                   ("comparison_floor_reason", archive_schema.S))


def ka_floor_available(row):
    from cat1.archival.adapters.ztf import MIN_COMPARISON_SERIES

    value = row.get("comparison_scatter_fraction")
    count = row.get("comparison_count")
    return (row.get("comparison_floor_status") == "AVAILABLE" and type(count) is int
            and count >= MIN_COMPARISON_SERIES and finite(value) and 0 < value <= 1)


def ka_floor_summary(rows, *, comparison):
    counts = {band: Counter() for band in ("g", "r", "i")}
    screened = comparison is not None and comparison.get("comparison_crosswalk_sha256") is not None
    for row in rows:
        count, status, reason = (row.get(name) for name, _ in KA_FLOOR_FIELDS)
        if (type(count) is not int or count < 0 or row["instrument_band"] not in counts
                or not (screened and ka_floor_available(row) and reason is None
                        or status == "NOT_TESTABLE" and row["comparison_scatter_fraction"] is None
                        and archive_schema.text(reason))):
            raise ValueError("Invalid KA comparison floor status, count or reason")
        if reason is not None:
            counts[row["instrument_band"]][reason] += 1
    return {band: dict(sorted(tally.items())) for band, tally in counts.items()}


def validate_ka_floor_schema(schema):
    if ((schema.metadata or {}).get(KA_FLOOR_METADATA) != KA_FLOOR_RULE_ID
            or any(name not in schema.names or schema.field(name).type != datatype
                   for name, datatype in KA_FLOOR_FIELDS)):
        raise ValueError("ZTF KA coverage must attest the screened production comparison rule")


def ka_comparison_inputs(schema):
    from cat1.archival.adapters.ztf import validate_comparison_inputs

    validate_ka_floor_schema(schema)
    return validate_comparison_inputs(json_object((schema.metadata or {}).get(KA_COMPARISON_METADATA, b"{}")),
                                      allow_missing=True)


def ka_cells_sha256(cells):
    return hashlib.sha256((json.dumps(cells, separators=(",", ":"), allow_nan=False) + "\n").encode()).hexdigest()


def ka_cell_scope(cells, checksum):
    if (not isinstance(cells, list) or not cells or any(
            not isinstance(pair, list) or len(pair) != 2 or any(type(n) is not int for n in pair)
            or not 0 <= pair[0] <= 7 or not 0 <= pair[1] < 12 * 4**pair[0] for pair in cells)
            or [tuple(pair) for pair in cells] != sorted({tuple(pair) for pair in cells})
            or checksum != ka_cells_sha256(cells)):
        raise ValueError("Invalid KA selected cells or SHA-256")
    return dict(wording=KA_CELL_WORDING, cells=cells, cells_sha256=checksum)


def validate_ka_area(area):
    if not isinstance(area, dict) or area != ka_cell_scope(area.get("cells"), area.get("cells_sha256")):
        raise ValueError("Invalid KA selected cell scope")
    return area


def archive_files(survey):
    return tuple(f"{survey}_{suffix}.parquet" for suffix in ("measurements", "coverage", "field"))


def ka_reason(survey):
    return config.ka_scope_reason(survey)


def available_surveys(names, design):
    """Only whole KA groups with a sourced extinction curve are runnable."""
    names = set(names)
    available = []
    for survey in design["surveys"]:
        group = set(archive_files(survey))
        if names & group:
            if (reason := ka_reason(survey)) is not None:
                raise ValueError(f"KA/{survey} is NOT_RUN: {reason}")
            if not group <= names or EXTINCTION not in names:
                raise ValueError(f"Incomplete KA input group for {survey}")
            available.append(survey)
    return available


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def object_url(name, generation):
    if not isinstance(name, str) or not OBJECT_PATH.fullmatch(name):
        raise ValueError(f"Input is not a literal project bucket release object: {name!r}")
    if not isinstance(generation, str) or not GENERATION.fullmatch(generation):
        raise ValueError("A pinned bucket object generation is required")
    return f"{BUCKET}/{name}#{generation}"


def validate_catalogue_completeness(catalogues, missing):
    present = set(catalogues)
    if (not present or not present <= set(PRODUCTION_CATALOGUES_D11B) or not isinstance(missing, dict)
            or missing.keys() != set(PRODUCTION_CATALOGUES_D11B) - present
            or any(not isinstance(reason, str) or not reason.strip() for reason in missing.values())):
        raise ValueError("Invalid literature catalogue completeness. "
                         "Name the staged catalogues and give a reason for each missing one.")


def literature_audit_and_schema(path):
    schema = pq.ParquetFile(path).schema_arrow
    raw = (schema.metadata or {}).get(LITERATURE_AUDIT_KEY)
    return (None if raw is None else json_object(raw)), tuple(schema.names)


def literature_audit(path):
    return literature_audit_and_schema(path)[0]


def is_litamd_kepler_presence_audit(audit):
    """Return True iff audit carries the LITAMD KEPLER_PRESENCE_ONLY markers."""
    if not isinstance(audit, dict):
        return False
    rule_cmp = audit.get("rule_comparison")
    if not isinstance(rule_cmp, dict) or rule_cmp.get("amendment") != "LITAMD":
        return False
    catalogues = audit.get("catalogues")
    if not isinstance(catalogues, dict):
        return False
    kepler = catalogues.get("kepler")
    if not isinstance(kepler, dict):
        return False
    return (
        kepler.get("presence_only") is True
        and type(kepler.get("accepted_windows")) is int
        and kepler.get("accepted_windows") == 0
    )


def has_literature_cycle_columns(schema_names):
    """Return True iff a literature Parquet schema has both LITAMD cycle-bound columns."""
    return set(LITERATURE_CYCLE_FIELDS) <= set(schema_names)


def literature_missing(audit):
    """Return missing catalogue reasons, or None when completeness is unverified."""
    if audit is None:
        return None
    if not isinstance(audit, dict):
        raise ValueError("Invalid literature catalogue audit")
    if "catalogues_missing" not in audit:
        if "catalogues" not in audit:
            return None
        raise ValueError("Invalid literature catalogue audit")
    catalogues = audit.get("catalogues")
    if not isinstance(catalogues, dict):
        raise ValueError("Invalid literature catalogue audit")
    missing = audit["catalogues_missing"]
    validate_catalogue_completeness(catalogues, missing)
    return missing


def literature_completeness(audit, *, schema_names=None):
    """Classify the audited contribution, not just the presence of catalogue files."""
    source = reported_kepler_source(audit)
    missing = literature_missing(audit)
    if missing is None:
        return missing, UNVERIFIED
    if "kepler" not in missing:
        kepler_counts = audit["catalogues"]["kepler"]
        if not isinstance(kepler_counts, dict):
            raise ValueError("Invalid literature catalogue audit")
        accepted = kepler_counts.get("accepted")
        accepted_windows = kepler_counts.get("accepted_windows")
        presence_only = kepler_counts.get("presence_only") is True
        mode = source["mode"]
        if is_litamd_kepler_presence_audit(audit):
            if schema_names is not None and not has_literature_cycle_columns(schema_names):
                raise ValueError(
                    f"KEPLER_PRESENCE_ONLY literature Parquet is missing {LITERATURE_CYCLE_FIELDS}: "
                    f"{PRE_LITAMD_REASON}"
                )
            return missing, KEPLER_PRESENCE_ONLY
        if (mode == KIRK2016 or presence_only
                or (type(accepted_windows) is int and accepted_windows == 0)
                or (type(accepted) is int and accepted == 0)):
            raise ValueError(
                f"Refusing KEPLER_PRESENCE_ONLY audit without LITAMD markers ({PRE_LITAMD_REASON})"
            )
        if not missing and (mode != VILLANOVA or type(accepted) is not int or accepted < 1):
            return missing, UNVERIFIED
    return missing, PARTIAL if missing else COMPLETE


def verify_kepler_presence_approval(root=None, record=None):
    """Verify the pinned, dated owner approval naming amendment LITAMD for KEPLER_PRESENCE_ONLY."""
    rec = REVIEWED_KEPLER_PRESENCE if record is None else record
    if rec is None:
        raise ValueError("Partial literature package (KEPLER_PRESENCE_ONLY): Kepler catalogue present, "
                         "no Kepler eclipse windows. A separate dated owner approval is required.")
    if (not isinstance(rec, dict) or rec.keys() != KEPLER_PRESENCE_APPROVAL_KEYS
            or any(not isinstance(v, str) or not v.strip() for v in rec.values())):
        raise ValueError("KEPLER_PRESENCE_ONLY approval pin is invalid or incomplete")
    amendment = rec["amendment"]
    if amendment != "LITAMD":
        raise ValueError(f"KEPLER_PRESENCE_ONLY approval must name amendment LITAMD, got {amendment!r}")
    try:
        approved_date = canonical_date(rec["owner_approval"]).isoformat()
    except ValueError as exc:
        raise ValueError("Invalid dated owner approval for KEPLER_PRESENCE_ONLY") from exc
    if not (SHA256.fullmatch(rec["owner_approval_source_sha256"]) and SHA256.fullmatch(rec["amendment_sha256"])):
        raise ValueError("KEPLER_PRESENCE_ONLY approval requires valid SHA-256 digests")
    base = Path(__file__).resolve().parents[2] if root is None else Path(root)
    answer_path = artefact_tests.checked_regular_file(
        base, rec["owner_approval_source"], "Kepler presence-only owner approval source"
    )
    if answer_path is None:
        raise ValueError("Missing Kepler presence-only owner approval source file")
    answer_bytes = answer_path.read_bytes()
    if hashlib.sha256(answer_bytes).hexdigest() != rec["owner_approval_source_sha256"]:
        raise ValueError("Kepler presence-only owner approval source SHA-256 mismatch")
    answer_text = answer_bytes.decode("utf-8")
    if (f"{amendment} (" not in answer_text or approved_date not in answer_text
            or "Kepler as presence-only known-EB list without windows" not in answer_text):
        raise ValueError("Kepler presence-only owner approval source does not attest amendment LITAMD")
    amend_path = artefact_tests.checked_regular_file(
        base, rec["amendment_source"], "Kepler presence-only amendment source"
    )
    if amend_path is None:
        raise ValueError("Missing Kepler presence-only amendment source file")
    amend_text = amend_path.read_bytes().decode("utf-8")
    heading = f"## Amendment {amendment} ({approved_date}): literature truth for G 10 to 15\n"
    idx = amend_text.find(heading)
    if idx < 0:
        raise ValueError("Kepler presence-only amendment heading missing from preregistration record")
    rest = amend_text[idx:]
    next_sec = rest.find("\n\n## ", len(heading))
    section = rest[: next_sec + 1] if next_sec >= 0 else rest
    if hashlib.sha256(section.encode("utf-8")).hexdigest() != rec["amendment_sha256"]:
        raise ValueError("Kepler presence-only amendment text SHA-256 mismatch")
    if KEPLER_PRESENCE_ONLY not in section or rec["owner_approval_source"] not in section:
        raise ValueError("Kepler presence-only amendment text missing required LITAMD fields")
    return rec.copy()


def require_complete_literature(missing, status):
    if missing is None:
        raise ValueError("Literature completeness is unverified. Calibration requires Kepler, TESS and ZTF.")
    if missing:
        reasons = ", ".join(f"{name}: {reason}" for name, reason in sorted(missing.items()))
        raise ValueError(f"Partial literature package cannot be approved or used for calibration ({reasons}). "
                         "Build a new package with Kepler, TESS and ZTF.")
    if status == KEPLER_PRESENCE_ONLY:
        verify_kepler_presence_approval(Path(__file__).resolve().parents[2], REVIEWED_KEPLER_PRESENCE)
    elif status != COMPLETE:
        raise ValueError("Literature completeness is unverified. Calibration requires Kepler, TESS and ZTF.")


def literature_acceptance(missing, status):
    """Single shared rule for literature completeness in every pool, receipt and calibration path.

    Returns (accepted, approval, reason). accepted is True only where require_complete_literature passes:
    status COMPLETE with no missing catalogue, or KEPLER_PRESENCE_ONLY with the pinned LITAMD approval
    verified on disk (approval is then the verified record). Any failure, including an approval that does
    not verify, gives (False, None, reason): fail closed.
    """
    try:
        require_complete_literature(missing, status)
    except (ValueError, OSError) as exc:
        return False, None, str(exc)
    approval = REVIEWED_KEPLER_PRESENCE.copy() if status == KEPLER_PRESENCE_ONLY else None
    return True, approval, None


def literature_accepted(missing, status):
    """Boolean view of literature_acceptance (the one shared predicate)."""
    return literature_acceptance(missing, status)[0]


def manifest(path, plan, *, require_complete=False):
    raw = path.read_bytes()
    actual = hashlib.sha256(raw).hexdigest()
    if actual != plan.design["input_manifest_sha256"]:
        raise ValueError("Input manifest does not match the frozen plan SHA-256")
    value = json_object(raw)
    keys = value.keys() - {"g_edges", "bootstrap"}
    if "bootstrap" in value and type(value["bootstrap"]) is not bool:
        raise ValueError("Invalid bootstrap flag in the calibration input manifest")
    version = value.get("version")
    legacy = type(version) is int and version == 1 and keys == {"version", "files"}
    fields = {"version", "files", "literature_catalogues_missing"}
    explicit = type(version) is int and version == 2 and keys == fields
    classified = type(version) is int and version == 3 and keys == fields | {"literature_status"}
    if not (legacy or explicit or classified) or (value.get("bootstrap") and not classified):
        raise ValueError("Unsupported calibration input manifest")
    missing = value.get("literature_catalogues_missing")
    status = value.get("literature_status", UNVERIFIED)
    if missing is not None:
        if not isinstance(missing, dict):
            raise ValueError("Invalid literature catalogue completeness in the calibration input manifest")
        validate_catalogue_completeness(set(PRODUCTION_CATALOGUES_D11B) - missing.keys(), missing)
    if classified:
        allowed = ((UNVERIFIED,) if missing is None else
                   (PARTIAL,) if "kepler" in missing else
                   (PARTIAL, KEPLER_PRESENCE_ONLY) if missing else
                   (COMPLETE, KEPLER_PRESENCE_ONLY, UNVERIFIED))
        if status not in allowed:
            raise ValueError("Invalid literature status in the calibration input manifest")
    if require_complete:
        if value.get("bootstrap"):
            raise ValueError(
                "Bootstrap calibration input manifest cannot be used for calibration; "
                "build and stage a measured pool first"
            )
        require_complete_literature(missing, status)
    if require_complete or "g_edges" in value:
        require_g_edges(value)
    records = value["files"]
    groups = {survey: archive_files(survey) for survey in plan.design["surveys"]}
    allowed = BASE_FILES | K1_REQUIRED | ke_inputs.OPTIONAL | {EXTINCTION, K1_FLAGS} | {name for group in groups.values() for name in group}
    if not isinstance(records, dict) or not BASE_FILES <= records.keys() <= allowed:
        raise ValueError("Calibration input manifest has missing or unexpected assets")
    if require_complete:
        ke_inputs.required_records(records)
    if plan.k1_published_enabled and (missing := K1_REQUIRED - records.keys()):
        raise ValueError(f"Published K1 requires pinned input assets: {', '.join(sorted(missing))}")
    available_surveys(records, plan.design)
    measurement_surveys = {measurement: survey for survey, (measurement, _, _) in groups.items()}
    lineage_kinds = dict.fromkeys(measurement_surveys, {NATIVE_PARTITION})
    lineage_kinds["phot.parquet"] = {"independent_k024_reference"}
    lineage_kinds[archive_files("ztf")[1]] = set(KA_ROSTER_LINEAGE.values())
    parent_keys = {"object", "generation", "checksum"}
    for name, record in records.items():
        if (not isinstance(record, dict) or set(record) != {"object", "generation", "bytes", "sha256", "upstream"}
                or type(record["bytes"]) is not int or record["bytes"] <= 0
                or not isinstance(record["sha256"], str) or not SHA256.fullmatch(record["sha256"])):
            raise ValueError(f"Invalid staged asset: {name}")
        object_url(record["object"], record["generation"])
        upstream = record["upstream"]
        if not isinstance(upstream, list) or not upstream:
            raise ValueError(f"Missing bucket lineage for {name}")
        kinds = lineage_kinds.get(name, ())
        for parent in upstream:
            if (not isinstance(parent, dict) or (parent.keys() != parent_keys and not (
                    parent.keys() == parent_keys | {"kind"} and isinstance(parent["kind"], str)
                    and parent["kind"] in kinds))):
                raise ValueError(f"Malformed upstream asset for {name}")
            object_url(parent["object"], parent["generation"])
            if not isinstance(parent["checksum"], str) or not re.fullmatch(
                    r"(?:md5:[a-f0-9]{32}|sha256:[a-f0-9]{64})", parent["checksum"]):
                raise ValueError(f"Invalid upstream checksum for {name}")
        if name in ESA_PRODUCTS or name == K1_FLAGS:
            esa_pins(name, upstream)
        if name == K1_ERRORS and (len(upstream) != 1 or not upstream[0]["object"].startswith(K1_ERRORS_PREFIXES)
                                  or upstream[0]["checksum"] != f"sha256:{K1_ERRORS_SHA256}"
                                  or record["sha256"] != K1_ERRORS_SHA256):
            raise ValueError(f"Expected a pinned exact ESA {K1_ERRORS} bucket copy")
        if name == CAMPAIGN_EXCLUSION and (len(upstream) != 1 or upstream[0]["object"] != CAMPAIGN_OBJECT
                                          or not upstream[0]["checksum"].startswith("sha256:")):
            raise ValueError("Expected the pinned campaign exclusion roster")
        if name in measurement_surveys:
            prefix = f"v1_release/archival/{measurement_surveys[name]}/"
            native = [parent for parent in upstream if parent.get("kind") == NATIVE_PARTITION]
            if not native or any(not parent["object"].startswith(prefix)
                                 or not parent["checksum"].startswith("sha256:") for parent in native):
                raise ValueError(f"Expected SHA-256-pinned native partition parents for {name} under {prefix}")
    return records


def esa_pins(name, upstream):
    product = K1_FLAGS_PRODUCT if name == K1_FLAGS else ESA_PRODUCTS[name]
    prefix = f"v1_release/esa_full_staging/{product}/"
    result = {}
    for parent in upstream:
        obj, checksum = parent["object"], parent["checksum"]
        if name == "phot.parquet" and parent.get("kind") == "independent_k024_reference":
            if not obj.startswith(("v1_release/inputs/", "v1_release/esa_full/")) or not checksum.startswith("sha256:"):
                raise ValueError("Expected a pinned independent K024 reference table")
            continue
        if not obj.startswith(prefix) or not checksum.startswith("md5:") or not obj.endswith(".parquet"):
            raise ValueError(f"Expected complete MD5-verified ESA bulk source for {name}")
        key = obj[len(prefix):]
        if key in result:
            raise ValueError(f"Duplicate ESA bulk path for {name}")
        result[key] = checksum[4:]
    if not result:
        raise ValueError(f"Missing ESA bulk parents for {name}")
    return result


def verify_files(root, records):
    for name, record in records.items():
        path = root / name
        if (path.is_symlink() or not path.is_file() or path.stat().st_size != record["bytes"]
                or digest(path) != record["sha256"]):
            raise ValueError(f"Staged input bytes or SHA-256 do not match: {name}")


def exclusion_ids(root, records, *, verify_ke=False):
    candidates = frozenset(unique(rows(root / "candidates.parquet", ("source_id",),
                                       sha256=records["candidates.parquet"]["sha256"] if verify_ke else None)))
    campaign = (frozenset(unique(rows(root / CAMPAIGN_EXCLUSION, ("source_id",),
                                      sha256=records[CAMPAIGN_EXCLUSION]["sha256"] if verify_ke else None)))
                if CAMPAIGN_EXCLUSION in records else frozenset())
    if not candidates or (CAMPAIGN_EXCLUSION in records and not campaign):
        raise ValueError("The candidate or campaign exclusion roster is empty")
    return candidates, campaign


def screened_k1_rows(root, records, name, columns, *, ids, excluded):
    # Inspect only IDs outside the measurement projection. A staged comparison
    # table contaminated by either roster is not a reviewed control extract.
    if any(rows(root / name, ("source_id",), ids=excluded)):
        raise ValueError(f"Candidate or campaign IDs in staged K1 measurements: {name}")
    pins = esa_pins(name, records[name]["upstream"]) if name in ESA_PRODUCTS or name == K1_FLAGS else None
    return rows(root / name, columns, ids=ids, esa_files=pins)


def verify_literature_edges(audit, g_edges):
    try:
        require_g_edges({"g_edges": g_edges})
        require_g_edges(audit)
    except ValueError as exc:
        raise ValueError("Literature coverage audit does not match the active design G edges") from exc


def verify_complete_literature(root, records, *, g_edges):
    name = "literature.parquet"
    verify_files(root, {name: records[name]})
    audit, schema_names = literature_audit_and_schema(root / name)
    require_complete_literature(*literature_completeness(audit, schema_names=schema_names))
    verify_literature_edges(audit, g_edges)


def load_k1_published(root, plan, *, source_ids, campaign_ids):
    """Project the reviewed scope from SpuriousSignal after checking both pinned rosters."""
    records = manifest(root / MANIFEST, plan, require_complete=True)
    verify_complete_literature(root, records, g_edges=plan.design["g_edges"])
    roster, spurious = "candidates.parquet", "spurious.parquet"
    assets = (roster, CAMPAIGN_EXCLUSION, spurious, *k1_fit_assets(records))
    verify_files(root, {name: records[name] for name in assets})
    candidates, campaign = exclusion_ids(root, records)
    if {checked_id(sid) for sid in campaign_ids} != campaign:
        raise ValueError("Caller campaign IDs do not match the pinned campaign exclusion roster")
    excluded = candidates | campaign
    scope = {checked_id(sid) for sid in source_ids} - excluded
    gaia = unique(screened_k1_rows(root, records, "sources.parquet", ("source_id", "phot_g_mean_mag"),
                                   ids=scope, excluded=excluded))
    scope = {sid for sid, row in gaia.items() if in_design_range(row["phot_g_mean_mag"])}
    published = {
        sid: row | {"phot_g_mean_mag": gaia[sid]["phot_g_mean_mag"]}
        for sid, row in unique(screened_k1_rows(root, records, spurious, K1_PUBLISHED,
                                                ids=scope, excluded=excluded)).items()
    }
    return published, records, excluded, {name: records[name]["sha256"] for name in assets}


def k1_fit_assets(records):
    return (K1_ERRORS, "sources.parquet", "phot.parquet", "ast.parquet",
            *((K1_FLAGS,) if K1_FLAGS in records else ()))


def checked_id(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError("Expected a positive signed int64 Gaia identifier")
    return value


def rows(path, columns, *, ids=None, id_key="source_id", esa_files=None, sha256=None):
    """Project exact columns and prune ESA target row groups without casting IDs."""
    columns = list(columns)
    with ke_inputs.open_pinned(path, sha256) as verified:
        parquet = pq.ParquetFile(verified)
        if esa_files is not None:
            columns.extend(field.name for field in esa.PROVENANCE)
        schema = parquet.schema_arrow
        missing = set(columns) - set(schema.names)
        if missing or len(set(schema.names)) != len(schema.names):
            raise ValueError(f"Invalid {path.name} columns, missing {sorted(missing)}")
        id_columns = set(columns) & {"source_id", "transit_id", "target_source_id"}
        for name in id_columns:
            if schema.field(name).type != pa.int64():
                raise ValueError(f"{path.name} {name} must use signed int64")
        if ids is not None and not ids:
            return
        ordered = None if ids is None else sorted(checked_id(sid) for sid in ids)
        groups = (list(esa.candidate_groups(parquet, ordered))
                  if ordered is not None and id_key == "source_id" else None)
        values = None if ordered is None else pa.array(ordered, type=pa.int64())
        for batch in parquet.iter_batches(columns=columns, row_groups=groups):
            if values is not None:
                batch = batch.filter(pc.is_in(batch[id_key], value_set=values, skip_nulls=True))
            for row in batch.to_pylist():
                for name in id_columns:
                    checked_id(row[name])
                if esa_files is not None:
                    file, md5 = row["esa_file"], row["esa_file_md5"]
                    if not isinstance(md5, str) or not MD5.fullmatch(md5) or esa_files.get(file) != md5:
                        raise ValueError(f"Unpinned ESA bulk provenance in {path.name}")
                yield row


def unique(items, key="source_id"):
    result = {}
    for row in items:
        value = row[key] if isinstance(key, str) else tuple(row[k] for k in key)
        if value in result:
            raise ValueError(f"Duplicate staged row for {key}")
        result[value] = row
    return result


def by_source(items, key="source_id"):
    result = defaultdict(list)
    for row in items:
        result[row[key]].append(row)
    return result


def finite(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


@dataclass
class ArchiveInput:
    measurements: dict
    coverage: dict
    field: dict
    ka_area: dict | None = None
    comparison_inputs: dict | None = None


@dataclass
class Staged:
    excluded: frozenset
    control_g: dict
    sources: dict
    lightcurves: dict
    ephemerides: dict
    literature: dict
    spurious: dict
    af: dict
    gaps: list
    gap_unit: str
    surveys: dict
    extinction_curve: dict | None = None
    campaign_ids: frozenset = frozenset()
    candidate_count: int | None = None
    literature_catalogues_missing: dict | None = None
    literature_status: str = UNVERIFIED


def verify_ka_rosters(comparison, records, coverage):
    if comparison["candidates_sha256"] != records["candidates.parquet"]["sha256"]:
        raise ValueError("KA candidates_sha256 differs from the staged exclusion roster")
    # Compare with the original campaign lineage, not its ID-only projection.
    campaign = records.get(CAMPAIGN_EXCLUSION, {}).get("upstream", [])
    for role, kind in KA_ROSTER_LINEAGE.items():
        parents = [parent for parent in records[coverage]["upstream"] if parent.get("kind") == kind]
        key = f"{role}_sha256"
        if (len(parents) != 1 or parents[0]["checksum"] != f"sha256:{comparison[key]}"
                or (role == "campaign"
                    and [{k: v for k, v in parents[0].items() if k != "kind"}] != campaign)):
            raise ValueError(f"KA {key} differs from the pinned coverage roster lineage")


def load(root, plan, records):
    def asset(name, columns, **kw):
        pins = esa_pins(name, records[name]["upstream"]) if name in ESA_PRODUCTS else None
        return rows(root / name, columns, esa_files=pins, sha256=records[name]["sha256"], **kw)

    def present(name, columns):
        with ke_inputs.open_pinned(root / name, records[name]["sha256"]) as verified:
            names = pq.ParquetFile(verified).schema_arrow.names
        return tuple(key for key in columns if key in names)

    verify_files(root, records)
    lit_audit, lit_schema = literature_audit_and_schema(root / "literature.parquet")
    missing_literature, literature_status = literature_completeness(lit_audit, schema_names=lit_schema)
    # The roster is only an exclusion list. Project no candidate measurements.
    candidates, campaign = exclusion_ids(root, records, verify_ke=True)
    excluded = candidates | campaign
    edges = require_g_edges(plan.design)
    offset_fields = tuple(name for name in present("sources.parquet", SOURCE_OFFSET) if name not in SOURCE)
    source_fields = (*SOURCE, *present("sources.parquet", ("phot_proc_flag",)), *offset_fields)
    source_ids = {row["source_id"] for row in asset("sources.parquet", ("source_id",))} - excluded
    sources = unique(row for row in asset("sources.parquet", source_fields, ids=source_ids)
                     if in_design_range(row["phot_g_mean_mag"]))
    ids = set(sources)
    depth_fields = (*novelty_dr4.ESA_DEPTH_FIELDS, *novelty_dr4.ESA_DEPTH_ERROR_FIELDS)
    ephemerides = unique(asset("eb.parquet", (*EPHEMERIS, *present("eb.parquet", depth_fields)), ids=ids))
    literature = unique(asset(
        "literature.parquet",
        (*LITERATURE, *present("literature.parquet", (*LITERATURE_CYCLE_FIELDS, "ztf_rmag"))),
        ids=ids,
    ))
    spurious = unique(asset("spurious.parquet", (*SPURIOUS, *present("spurious.parquet",
                           artefact_tests.SPURIOUS_VALUES[1:])), ids=ids))
    ast = unique(asset("ast.parquet", (*AST, *present("ast.parquet", AST_OFFSET)), ids=ids), KEY)
    source_astrometry = ({sid: {name: row[name] for name in events.SOURCE_ASTROMETRY.names}
                          for sid, row in sources.items()} if set(SOURCE_OFFSET) <= set(source_fields) else {})
    af_optional = artefact_tests.AF_OPTIONAL
    af_fields = (*(name for name in AF if name not in af_optional), *present("af.parquet", af_optional))
    af = unique(asset("af.parquet", af_fields, ids=ids), KEY)
    optional = present("phot.parquet", ("dpac_k024_flux",))
    phot = unique(asset("phot.parquet", (*PHOT, *optional), ids=ids), KEY)
    curves = defaultdict(list)
    for key, row in phot.items():
        lc = events.light_row(row, ast.get(key), "esa_md5_bulk_bucket_copy", None, None,
                              source_astrometry=source_astrometry.get(key[0]))
        lc.update(esa_file=row["esa_file"], esa_file_md5=row["esa_file_md5"],
                  dpac_k024_flux=row.get("dpac_k024_flux"))
        curves[key[0]].append(lc)
    for curve in curves.values():
        curve.sort(key=lambda row: (row["g_time"] is None, row["g_time"] or 0, row["transit_id"]))
    control_g = Counter(g_bin(edges, row["phot_g_mean_mag"]) for sid, row in sources.items()
                        if row["phot_variable_flag"] == "NON_VARIABLE" and sid not in ephemerides
                        and any(r["valid"] for r in curves.get(sid, ())))
    if not control_g:
        raise ValueError("No non-variable controls with usable G photometry for magnitude matching")
    gap_path = root / "gaps.parquet"
    with ke_inputs.open_pinned(gap_path, records["gaps.parquet"]["sha256"]) as verified:
        gap_schema = pq.ParquetFile(verified).schema_arrow
    gaps, gap_unit = artefact_tests.validate_photo_gaps(
        list(asset("gaps.parquet", tuple(artefact_tests.GAP))), gap_schema)
    surveys = {}
    for survey in available_surveys(records, plan.design):
        measurement, coverage, field = archive_files(survey)
        ka_area = comparison = None
        if survey == "ztf":
            schema = pq.read_schema(root / coverage)
            metadata = schema.metadata or {}
            try:
                area = json_object(metadata[KA_CELL_METADATA])
                ka_area = validate_ka_area(area)
            except (KeyError, ValueError) as exc:
                raise ValueError("Invalid KA coverage scope metadata") from exc
            comparison = ka_comparison_inputs(schema)
            verify_ka_rosters(comparison, records, coverage)
        measures = by_source(asset(measurement, ARCHIVE_LIGHT, ids=ids))
        parents = {(f"{BUCKET}/{parent['object']}", parent["checksum"])
                   for parent in records[measurement]["upstream"] if parent.get("kind") == NATIVE_PARTITION}
        for lightcurve in measures.values():
            for row in lightcurve:
                if (not isinstance(row["survey"], str) or row["survey"].lower() != survey
                        or row["served_by"] != "bucket_copy"
                        or not isinstance(row["object_path"], str)
                        or not row["object_path"].startswith(f"{BUCKET}/v1_release/archival/{survey}/")
                        or not isinstance(row["checksum"], str)
                        or (row["object_path"], row["checksum"]) not in parents):
                    raise ValueError(f"Unpinned or non-bucket archival data in {measurement}")
                row["survey"] = survey
        # A candidate in a cone makes that cone incomplete. Do not read its astrometry.
        contaminated = {row["target_source_id"] for row in asset(
            field, ("target_source_id", "source_id"), ids=ids, id_key="target_source_id")
            if row["source_id"] in excluded}
        fields = by_source(asset(field, ARCHIVE_FIELD, ids=ids - contaminated, id_key="target_source_id"),
                           "target_source_id")
        coverage_extra = tuple(key for key, _ in (*archive_schema.COVERAGE_MAG_FIELDS,
                                                   *archive_schema.COVERAGE_SCOPE_FIELDS)
                               if key not in ARCHIVE_COVERAGE)
        floor_fields = tuple(name for name, _ in KA_FLOOR_FIELDS) if survey == "ztf" else ()
        windows = list(asset(coverage, (*ARCHIVE_COVERAGE, *present(coverage, coverage_extra), *floor_fields), ids=ids))
        if survey == "ztf":
            if any(row.get("magnitude_limits_are_proxies") is not False
                   or row.get("partial_inventory") is not True for row in windows):
                raise ValueError("ZTF KA coverage must use hard magnitude vetoes and a partial inventory")
            ka_floor_summary(windows, comparison=comparison)
        surveys[survey] = ArchiveInput(measures, by_source(windows), fields, ka_area, comparison)
    curve = None
    if EXTINCTION in records:
        curve = extinction.read_curve((root / EXTINCTION).read_bytes())
    return Staged(excluded, dict(control_g), sources, curves, ephemerides, literature, spurious, af,
                  gaps, gap_unit, surveys, curve, campaign, len(candidates), missing_literature, literature_status)
