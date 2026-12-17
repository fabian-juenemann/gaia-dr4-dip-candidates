"""Batch source cross-matches and event novelty evidence from private, frozen inputs."""

if __name__ == "__main__":
    from cat1.novelty_dr4 import main

    raise SystemExit(main())

import argparse
from collections.abc import Mapping
from contextlib import ExitStack
from datetime import date
import hashlib
import json
import math
from pathlib import Path
import re
from statistics import NormalDist
import sys
import tempfile

from astropy.coordinates import angular_separation
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from scipy.spatial import cKDTree

from . import config, events as gaia_events, fetch_routed, literature_mappings as lm, novelty, novelty_store
from .artefact_tests import Calibration
from .calibration import ke_inputs
from .calibration.scope import (
    allows_not_calibrated, design_range_outcome, g_bin, g_exclusion_reason, in_design_range,
    require_g_edges, stamp_g_edges,
)
from .campaign57k_inputs import json_object
from . import fetch_snapshots as snapshots
from .snapshot_catalogues import data_locations, records, split_index


ROOT = snapshots.ROOT
DR4_PREFIX = "catalogs_v3/gaia_dr4/"
EB = "vari_eclipsing_binary"
VARIABILITY = frozenset((
    "vari_classifier_result", EB, "vari_short_timescale", "vari_rotation_modulation",
    "vari_long_period_variable", "vari_planetary_transit", "vari_yso", "vari_microlensing",
    "vari_agn", "vari_compact_companion", "vari_cepheid", "vari_rrlyrae", "vari_pms_oscillator",
))
OTHER = frozenset((
    "nss_two_body_orbit", "nss_resolved_pair", "nss_acceleration_astro", "nss_two_body_orbit_supp",
    "nss_multiple_orbits", "nss_non_linear_spectro", "rvs_two_body_orbit",
    "rvs_epoch_parameters_double", "bh_two_body_orbit", "science_alerts", "gaia_exoplanet_candidates",
))
BUCKET_NAMES = {"vari_classifier_result_pruned": "vari_classifier_result"}
EXTRAS = {"science_alerts", "gaia_exoplanet_candidates"}
# Documented DR4 catalogue set of the inventory prefix (docs/PIPELINE.md, standalone event novelty: `dr4` map). The same
# prefix also holds the ESA DR3 neighbourhood product, which is its own contract key (`dr3_neighbourhood`) and is never a
# catalogue record; any other Parquet there is unknown and stops the job (fail closed).
DR4_CATALOGUES = VARIABILITY | OTHER
DR4_PREFIX_NON_CATALOGUE = frozenset(("dr3_neighbourhood",))
ID = pa.int64()
KEY = ["source_id", "event_id"]
MAPPING_FIELDS = ["source_id", "dr3_source_id", "probable_match", "angular_distance",
                  "magnitude_difference", "proper_motion_propagation"]
KNOWN_EXPLAINED = "KNOWN_EXPLAINED"
KNOWN_NOT_EXPLAINED = "KNOWN_NOT_EXPLAINED"
KNOWN_OTHER_VARIABLE = "KNOWN_OTHER_VARIABLE"
NO_RECORD_FOUND = "NO_RECORD_FOUND"
NOT_DECIDABLE = "NOT_DECIDABLE"
PHASE_CONSISTENT = "PHASE_CONSISTENT"
NOT_APPLICABLE = "NOT_APPLICABLE"
EB_EXPLANATION_STATUSES = frozenset((
    KNOWN_EXPLAINED, KNOWN_NOT_EXPLAINED, PHASE_CONSISTENT, NOT_DECIDABLE, NOT_APPLICABLE, config.NOT_CALIBRATED,
))
EPHEMERIS_WORDING = "consistent with the DPAC eclipse model fitted to the same light curve"
MAX_PHASE_UNCERTAINTY = 0.05  # cycles, calibrated in KE
# Chosen after seeing DR4 data (owner D17=(a), 2026-12-08, research/owner_answer_20261208_page_b.txt).
# Mowlavi et al. (2023), A&A 674, A16, arXiv:2211.00929, Sect. 2.2.4:
# "We set frequency_error = MAX( frequency_error, 0.001/time_duration_g_fov ) where time_duration_g_fov
# is the duration between the first and last observations, as published in the gaiadr3.vari_summary table."
# DR3 applied both bounds before publication; for DR4 vari_eclipsing_binary, no source found (2026-12-08,
# ESA GDR4 docs Sect. 25.19.6, 15.9.1-15.9.5, 25.20, COSMOS known issues, arXiv Holl et al. 2026) stating
# explicitly whether both bounds were already applied to published DR4 values.
FREQUENCY_ERROR_FLOOR_CYCLES = 0.001
# Mowlavi et al. (2023), A&A 674, A16, arXiv:2211.00929, Sect. 2.2.4 (empirical DR3 cross-match):
# "Additionally we identified that for frequency_error × time_duration_g_fov > 0.6, no correct period is
# recovered in our literature cross-match. Therefore, all models with a value above this limit have been rejected."
MAX_BASELINE_PHASE_ERROR = 0.6
KE_MAX_FALSE_EXPLAINED = 0.05
KE_MIN_RECOVERY = 0.80
# (Period factor, published-cycle parity offset). Keep the 2P parities separate.
PERIOD_HYPOTHESES = ((1, 0), (2, 0), (2, 1), (0.5, 0))
PERIOD_LABELS = ("P", "2P", "2P", "P/2")
EPHEMERIS_FIELDS = ("reference_time", "frequency", "frequency_error", *(
    f"derived_{component}_ecl_{field}"
    for field in ("phase", "duration", "phase_error") for component in ("primary", "secondary")
))

# This tail is frozen by the 01:21 owner decision, independent of the branch's
# legacy Test 4 implementation.
KE_DEPTH_QUANTILE = 1 - .00135
# Seed-roster check for the pinned fixed candidate input (CANDIDATE_COUNT); non-fixed admitted rows come via shortlist_scope.
KE_CANDIDATE_COUNT = config.CANDIDATE_COUNT
ESA_DEPTH_FIELDS = tuple(f"geom_model_gaussian{i}_depth" for i in (1, 2))
ESA_DEPTH_ERROR_FIELDS = tuple(f"{name}_error" for name in ESA_DEPTH_FIELDS)
DEPTH_VALUES = ("eb_measured_depth", "eb_predicted_max_depth", "eb_depth_excess", "eb_depth_excess_sigma")
DEPTH_UNITS = dict(zip(DEPTH_VALUES, ("fraction", "fraction", "fraction", "combined standard deviations"),
                       strict=True))
DEPTH_CHECK = "eb_depth_check_status"
DEPTH_UNCHECKED = "NOT_CHECKED"
DEPTH_CONSISTENT, DEPTH_EXCESS = "CONSISTENT", "EXCESS"
EB_DEPTH_CHECK_STATUSES = frozenset((DEPTH_UNCHECKED, DEPTH_CONSISTENT, DEPTH_EXCESS,
                                     NOT_DECIDABLE, config.NOT_CALIBRATED))
MEASURED_DEPTH_FIELDS = ("g_event_depth", "g_event_depth_error")


def column_document():
    return """## Standalone DR4 event novelty evidence

These are internal Parquets in `out/novelty_dr4/`, separate from the source audit and the release CSVs.
`candidate_events.parquet` and `campaign_events.parquet` retain the input roster order and share the core columns. KE unrestricted diagnostics are candidate-only.

When candidate marks were staged, `manifest.json` records `candidate_event_inputs`, with the SHA-256 of
the exact marked-transit and candidate-window Parquets used for event-level explanation. A manifest hash
binds that record to both Parquet outputs through their `input_contract` metadata.

| Column | Unit | Meaning |
| --- | --- | --- |
| `source_id`, `event_id` | none | Signed int64 DR4 ID and original detector event key. A candidate's `event_id` is null when no detector event key is available. |
| `dr4_<table>_match_count` | count | Exact-ID matching rows in this product, including multiple solutions. Zero means this specific generation was checked. |
| `dr4_<table>_table` | none | Upstream DR4 table identifier. |
| `dr4_<table>_snapshot_date` | UTC date | Date of the snapshot, from object generation creation for inventory discovery or declared in the pinned input contract. |
| `dr4_<table>_source` | none | Private bucket URI with immutable object generation. |
| `dr4_vari_classifier_pruned` | none | The scanned classifier is a pruned copy. A false value does not imply the classifier was present. |
| `vsx_checked`, `simbad_checked` | none | Position usable for VSX, or a valid frozen SIMBAD result at the identical query centre. |
| `dr3_mapping_usable` | none | One ESA probable partner in both directions. |
| `external_association_ambiguous` | none | At least one external match is retained but excluded from positive evidence because the association is not usable. |
| `dr4_inventory_complete` | none | All expected DR4 variability and companion products in the planned inventory were scanned, including the unpruned classifier and the PMS oscillator table. |
| `forward_record_found` | none | At least one matching catalogue row, including possible counterparts and non-variability products. |
| `eb_explanation_status` | none | `KNOWN_EXPLAINED`, `KNOWN_NOT_EXPLAINED`, `PHASE_CONSISTENT` (no KE depth limit or single scan without a KE pass), `NOT_CALIBRATED` (outside the Q1 design), `NOT_DECIDABLE`, or `NOT_APPLICABLE`. |
| `eb_period_alias` | none | First alias consistent across all marks, in P, 2P parity 0, 2P parity 1, P/2 order. |
| `eb_period_parity` | none | Published-cycle parity for a selected 2P alias only. |
| `chance_fraction` | fraction | Maximum across testable marks of the capped sum of eligible phase envelope widths over components and alias hypotheses, not a probability. |
| `eb_measured_depth` | fraction of baseline G flux | Measured depth from the admitted marked Gaia G transits. Positive means a dimming. |
| `eb_predicted_max_depth` | fraction of baseline G flux | Deepest predicted ESA Gaussian eclipse, converted from magnitudes. |
| `eb_depth_excess` | fraction of baseline G flux | Signed measured depth minus predicted maximum depth. |
| `eb_depth_excess_sigma` | combined standard deviations | Signed excess divided by the combined measured and model uncertainty. |
| `eb_depth_check_status` | none | `CONSISTENT`, `EXCESS`, `NOT_CHECKED` (model depth available but no KE limit), `NOT_CALIBRATED` (outside the Q1 design), or `NOT_DECIDABLE` (missing or unusable evidence). Null if no phase-consistent prediction was tested. |
| `ke_unrestricted_status`, `ke_unrestricted_reason`, `ke_unrestricted_depth_check` | none | Candidate-only diagnostics when the Q1 design gate blocks KE. |
| `novelty_class` | none | `KNOWN_EXPLAINED` means consistent with the DPAC eclipse model fitted to the same light curve, not independent evidence. Also `KNOWN_NOT_EXPLAINED`, `KNOWN_OTHER_VARIABLE`, `NO_RECORD_FOUND`, or null with reason. |
| `novelty_reason` | none | Why a result is pending, incomplete, or lacks usable variability evidence. May accompany a positive classification when other coverage is incomplete. |

`external_matches.parquet` contains signed int64 `source_id`, `catalogue`, decimal or native text
`object_id`, catalogue `type` (includes signal ID for TESS-EBs when supplied), `separation_arcsec` (arcsec, null for ID joins), nullable int8 `variability_flag` (raw VSX flag 0/1/2/3; null for non-VSX catalogues), `variable` (evidence
designation), `method`, `forward_count` (distinct catalogue IDs), `reverse_count` (spatial roster
counterparts or ESA probable links), and `usable`. SIMBAD reverse count refers to the returned
association only. `dr3_neighbourhood.parquet` retains signed int64 `source_id` and `dr3_source_id`,
`angular_distance` (mas), `magnitude_difference` (mag), `proper_motion_propagation`, `probable_match`,
both probable link counts and `usable`. All four Parquets carry the SHA-256 of their `manifest.json`
as `input_contract` schema metadata. That manifest includes frozen external snapshot provenance,
object generations, research-listed tables not present in the scanned inventory and roster counts.
Its `external` map lists every external catalogue: a sealed snapshot record, or for a catalogue excluded from
release v1.0.0 the status `NOT_STAGED_RELEASE_V1` with its reason. Such a catalogue was not checked, so while one
is not checked no source gets `NO_RECORD_FOUND`; it gets a null class with that reason in `novelty_reason`.

`campaign_eb_controls.parquet` is separate offline control evidence and has no candidate or novelty class.
It contains `source_id`, `event_id`, `prediction_status` (phase consistent, inconsistent, or not decidable),
`prediction_reason`, `eb_period_alias`, `eb_period_parity`, `chance_fraction`, `n_distinct_scans` (count)
and `ephemeris_rows` (exact-ID count in the staged ESA copy). It also carries the detector `sign`
and the four depth values above, with the same units. It computes depth values only outside a
supplied candidate exclusion roster and does not apply the KE depth limit.

""".splitlines()


def exact_ids(array, name="source_id", *, nullable=False):
    if array.type != ID or (not nullable and array.null_count) or pc.any(pc.less_equal(array, 0)).as_py():
        raise ValueError(f"{name} must be positive signed int64 without unexpected nulls")
    return array


def exact_candidate_ids(candidate_ids):
    values = list(candidate_ids)
    return set(exact_ids(pa.array(values) if values else pa.array([], type=ID)).to_pylist())


def event_key(source_id, event_id):
    return source_id, None if pd.isna(event_id) else event_id


def g_time_baseline(rows):
    """Per-source Gaia G FoV time span DeltaT = max(g_time) - min(g_time) in days.

    Uses all G FoV transit rows with a finite g_time (no flux, error or valid-flag filter).
    Deviation from Mowlavi et al. (2023) Sect. 2.2.4 ("time_duration_g_fov is the duration
    between the first and last observations, as published in the gaiadr3.vari_summary table"),
    chosen after seeing DR4 data because VariSummary is not staged in this rebuild.
    """
    lo = hi = None
    for item in rows:
        value = item["g_time"] if isinstance(item, Mapping) else item
        if value is None or isinstance(value, (bool, np.bool_)):
            continue
        t = float(value)
        if math.isfinite(t):
            lo = t if lo is None else min(lo, t)
            hi = t if hi is None else max(hi, t)
    span = None if lo is None else hi - lo
    return span if span is not None and math.isfinite(span) and span > 0 else None


def predictions_for_marks(reference, frequency, frequency_error, phases, durations,
                          phase_errors, start, end, times, *, time_baseline=None,
                          phase_limit=None, with_chance=False):
    """Test a batch of admitted marks against each period alias.

    Scalar columns broadcast to the marks, eclipse columns add a component axis.
    The result adds a hypothesis axis in PERIOD_HYPOTHESES order.
    Each value is 1 inside, 0 outside, or NaN not decidable.
    ESA's derived duration errors are not used.
    """
    t0, f, df, lo, hi, t, dt_span = np.broadcast_arrays(
        *[np.full(a.shape, np.nan) if (a := np.atleast_1d(np.asarray(x))).dtype == bool
          else np.asarray(a, dtype=float)
          for x in (reference, frequency, frequency_error, start, end, times, time_baseline)])
    limit = MAX_PHASE_UNCERTAINTY if phase_limit is None else phase_limit
    if not np.isfinite(limit) or limit < 0:
        raise ValueError("Invalid phase uncertainty limit")

    shape = (*t.shape, 2)
    phase, width, dp = [np.broadcast_to(np.asarray(x, dtype=float), shape) for x in
                        (phases, durations, phase_errors)]
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        present = ~(np.isnan(phase) & np.isnan(width) & np.isnan(dp))
        finite = np.isfinite(phase) & np.isfinite(width) & np.isfinite(dp)
        # ESA publishes the derived durations as float32. Include its encoding of 0.4.
        usable = (finite & (phase >= 0) & (phase <= 1)
                  & (width > 0) & (width <= float(np.float32(0.4))) & (dp >= 0))
        dt = t - t0
        pad = config.WINDOW_PAD_D
        padded_lo, padded_hi = lo - pad, hi + pad
        aliases, parity = np.asarray(PERIOD_HYPOTHESES).T

        # Express T0 + p/f and (w/2 + dp)/f in alias cycles, not new physical times.
        # For 2P, pair each primary with the nearest published secondary across phase wrap.
        primary = phase[..., 0]
        offset = phase[..., 1] - primary
        offset = np.where(offset >= .5, offset - 1, np.where(offset < -.5, offset + 1, offset))
        paired = np.stack((primary, primary + offset), axis=-1)
        anchored = np.where((aliases == 2)[:, None], paired[..., None, :], phase[..., None, :])
        alias_phase = ((anchored + parity[:, None]) / aliases[:, None]) % 1
        half_width = (width / 2)[..., None, :] / aliases[:, None]
        alias_half = half_width + dp[..., None, :] / aliases[:, None]

        df_eff = np.maximum(df, FREQUENCY_ERROR_FLOOR_CYCLES / dt_span)
        alias_frequency = f[..., None] / aliases
        alias_error = df_eff[..., None] / aliases
        uncertainty = abs(dt)[..., None] * alias_error
        window_uncertainty = np.maximum(abs(padded_lo - t0), abs(padded_hi - t0))[..., None] * alias_error
        radius = alias_half + window_uncertainty[..., None]
        fits_cycle = (radius < .5) | ~present[..., None, :]
        # Two arcs cover the circle if their radii reach across the longer gap.
        delta = abs(alias_phase[..., 1] - alias_phase[..., 0])
        separation = np.minimum(delta, 1 - delta)
        leaves_gap = ~present[..., 1, None] | (radius.sum(axis=-1) < 1 - separation)
        valid = (np.isfinite(t0) & np.isfinite(f) & np.isfinite(df) & (df >= 0)
                 & np.isfinite(dt_span) & (dt_span > 0)
                 & (df_eff * dt_span <= MAX_BASELINE_PHASE_ERROR) & (f > df_eff)
                 & np.isfinite(lo) & np.isfinite(hi) & (lo <= hi)
                 & np.isfinite(t) & (padded_lo <= t) & (t <= padded_hi)
                 & usable[..., 0] & (usable | ~present).all(axis=-1))
        # The closed phase interval uses the alias's frequency drift at the mark.
        cycles = dt[..., None] * alias_frequency
        delta = abs((cycles % 1)[..., None] - alias_phase)
        envelope = alias_half + uncertainty[..., None]
        eligible = (usable[..., None, :] & (uncertainty[..., None] <= limit)
                    & (uncertainty[..., None] <= half_width))
        inside = (eligible & (np.minimum(delta, 1 - delta) <= envelope)).any(axis=-1)
        # Float64 cannot resolve a fractional cycle once consecutive values are a cycle apart.
        admissible = (valid[..., None] & (alias_frequency > alias_error)
                      & fits_cycle.all(axis=-1) & leaves_gap & (abs(cycles) < 2**52))
        decidable = inside | (eligible | ~present[..., None, :]).all(axis=-1)
        result = np.where(admissible & decidable, inside, np.nan)
        if not with_chance:
            return result
        covered = admissible[..., None] & eligible
        chance = np.where(covered.any(axis=(-2, -1)),
                          np.minimum(1, np.where(covered, 2 * envelope, 0).sum(axis=(-2, -1))), np.nan)
        return result, chance


def explanation_for_events(group, mark_results, events):
    """One alias and parity must place every mark in eclipse."""
    data = pd.DataFrame(np.asarray(mark_results, dtype=float), columns=PERIOD_HYPOTHESES).groupby(np.asarray(group))
    complete = data.count().eq(data.size(), axis=0).reindex(events, fill_value=False)
    explained = complete & data.min().reindex(events).eq(1)
    return np.select([explained.any(axis=1), complete.all(axis=1)],
                     [KNOWN_EXPLAINED, KNOWN_NOT_EXPLAINED], default=None)


def read_roster(path, campaign):
    table = path if isinstance(path, pq.ParquetFile) else pq.ParquetFile(path)
    if table.schema_arrow.names.count("source_id") != 1 or table.schema_arrow.field("source_id").type != ID:
        raise ValueError("roster source_id must be signed int64")
    table = table.read(columns=KEY)
    exact_ids(table["source_id"])
    frame = table.to_pandas()
    if not (pa.types.is_string(table["event_id"].type) or pa.types.is_large_string(table["event_id"].type)):
        raise ValueError("event_id must be text")
    if (frame["event_id"].eq("").any() or frame.duplicated(KEY).any()
            or (campaign and frame["event_id"].isna().any())
            or (not campaign and frame["source_id"].duplicated().any())):
        raise ValueError("Invalid or duplicate roster key")
    return frame


def batch_hits(path, ids, key="source_id", *, nullable=False):
    parquet = pq.ParquetFile(path)
    if not parquet.metadata.num_rows or parquet.schema_arrow.field(key).type != ID:
        raise ValueError(f"Empty or invalid Parquet catalogue {path}: {key}")
    counts = np.zeros(len(ids), dtype=np.int64)
    for batch in parquet.iter_batches(columns=[key], batch_size=262_144):
        index = pc.index_in(exact_ids(batch[key], key, nullable=nullable), value_set=ids)
        np.add.at(counts, pc.drop_null(index).to_numpy(), 1)
    return counts


def staged_ephemerides(paths, ids):
    """Keep all matching rows from the staged ESA files, including ambiguous solutions."""
    by_id = {}
    for path in paths:
        parquet = path if isinstance(path, pq.ParquetFile) else pq.ParquetFile(path)
        if parquet.schema_arrow.field("source_id").type != ID:
            raise ValueError("VariEclipsingBinary source_id must be signed int64")
        # A reduced inventory copy can establish membership but not a prediction.
        names = [name for name in (*EPHEMERIS_FIELDS, *ESA_DEPTH_FIELDS, *ESA_DEPTH_ERROR_FIELDS)
                 if name in parquet.schema_arrow.names]
        for batch in parquet.iter_batches(columns=["source_id", *names], batch_size=262_144):
            keep = pc.is_in(exact_ids(batch["source_id"]), value_set=ids)
            for row in batch.filter(keep).to_pylist():
                sid = row.pop("source_id")
                by_id.setdefault(sid, []).append(row)
    return by_id


def predict_event(ephemerides, start, end, times, *, phase_limit=None, time_baseline=None):
    scans = max(gaia_events.scan_indices(sorted(times)), default=0)
    result = dict(prediction_status=NOT_DECIDABLE, prediction_reason=None,
                  eb_period_alias=None, eb_period_parity=None, chance_fraction=None,
                  n_distinct_scans=scans, ephemeris_rows=len(ephemerides))
    if len(ephemerides) != 1:
        return dict(result, prediction_reason="no unique staged ESA ephemeris")
    if not times:
        return dict(result, prediction_reason="no admitted marked G transit times")
    ephemeris, = ephemerides
    if not set(EPHEMERIS_FIELDS) <= ephemeris.keys():
        return dict(result, prediction_reason="staged copy lacks required ephemeris columns")
    t0, f, df, p1, p2, w1, w2, dp1, dp2 = (ephemeris[field] for field in EPHEMERIS_FIELDS)
    prediction, chance = predictions_for_marks(
        t0, f, df, [p1, p2], [w1, w2], [dp1, dp2], start, end, times,
        time_baseline=time_baseline, phase_limit=phase_limit, with_chance=True,
    )
    if np.isfinite(chance).any():
        result["chance_fraction"] = float(np.nanmax(chance))
    consistent = np.flatnonzero((prediction == 1).all(axis=0))
    if len(consistent):
        i = consistent[0]
        return dict(result, prediction_status=PHASE_CONSISTENT, prediction_reason=EPHEMERIS_WORDING,
                    eb_period_alias=PERIOD_LABELS[i],
                    eb_period_parity=PERIOD_HYPOTHESES[i][1] if PERIOD_LABELS[i] == "2P" else None)
    if np.isfinite(prediction).all():
        return dict(result, prediction_status="PHASE_INCONSISTENT",
                    prediction_reason="every alias has at least one mark outside its eclipse envelopes")
    return dict(result, prediction_reason="insufficient ephemeris, window or phase precision")


def eclipse_depth_evidence(ephemeris, measured, measured_error, *, compute_excess=True):
    """Compare local measurements with the staged model in fractional G flux."""
    evidence = dict.fromkeys(DEPTH_VALUES)
    measured = gaia_events.finite_value(measured)
    evidence["eb_measured_depth"] = measured
    models = []
    mag_to_log_flux = .4 * math.log(10)
    for name, error_name in zip(ESA_DEPTH_FIELDS, ESA_DEPTH_ERROR_FIELDS, strict=True):
        mag = ephemeris.get(name)
        if mag is None or math.isnan(mag):
            continue  # The geometric model may have only one Gaussian.
        if not gaia_events.positive(mag):
            return evidence
        d = -math.expm1(-mag_to_log_flux * mag)
        error = ephemeris.get(error_name)
        sigma = (mag_to_log_flux * math.exp(-mag_to_log_flux * mag) * error
                 if gaia_events.positive(error) else None)
        models.append((d, sigma))
    if not models or (len(models) == 1 and gaia_events.finite_value(
            ephemeris.get("derived_secondary_ecl_phase")) is not None):
        return evidence  # The phase model indicates a secondary without a usable Gaussian depth.
    predicted = max(d for d, _ in models)
    evidence["eb_predicted_max_depth"] = predicted
    uncertainties = [sigma for d, sigma in models if d == predicted]
    usable = (measured is not None and 0 < measured < 1 and gaia_events.positive(measured_error)
              and all(map(gaia_events.positive, uncertainties)))
    if compute_excess and measured is not None:
        excess = measured - predicted
        evidence["eb_depth_excess"] = excess
        if usable:
            combined = math.hypot(measured_error, max(uncertainties))
            evidence["eb_depth_excess_sigma"] = gaia_events.finite_value(excess / combined)
    return evidence


def ke_depth_report(controls, candidate_ids):
    """Score depth rows already projected from verified GaiaSource data."""
    if candidate_ids is None:
        raise ValueError("KE depth controls require the full pinned candidate roster")
    # Reject floating-point identifiers even when passed through the Python API.
    candidate_ids = exact_candidate_ids(candidate_ids)
    seen, values = set(), []
    exclusions = dict(excluded_by_design_range=0, missing_g=0)
    for row in controls:
        sid, event_id = row["source_id"], row["event_id"]
        if type(sid) is not int or not 0 < sid <= 2**63 - 1 or not isinstance(event_id, str) or not event_id:
            raise ValueError("Invalid KE depth control event key")
        key = sid, event_id
        if key in seen:
            raise ValueError("Duplicate KE depth control event key")
        seen.add(key)
        if sid in candidate_ids:
            continue
        if (exclusion := g_exclusion_reason(row.get("phot_g_mean_mag"))) is not None:
            exclusions[exclusion] += 1
            continue
        score = row.get("eb_depth_excess_sigma")
        if (row["sign"] == "dip" and row["prediction_status"] == PHASE_CONSISTENT
                and row["ephemeris_rows"] == 1 and row["n_distinct_scans"] > 0
                and gaia_events.finite_value(score) is not None):
            values.append(score)
    values.sort()
    n = len(values)
    q = KE_DEPTH_QUANTILE
    result = dict(quantile=q, sample_count=n, at_or_below_count=0, limit_sigma=None,
                  cdf_wilson_95=(None, None), quantile_wilson_95_sigma=(None, None), **exclusions)
    if n:
        rank = math.ceil(n * q)
        limit = values[rank - 1]
        below = sum(value <= limit for value in values)
        # Invert the Wilson score test at the fixed quantile q on cumulative counts.
        z = NormalDist().inv_cdf((1 + config.NOVELTY_CONFIDENCE) / 2)
        half = z * math.sqrt(n * q * (1 - q))
        lower, upper = math.ceil(n * q - half), math.floor(n * q + half) + 1
        result.update(limit_sigma=limit, at_or_below_count=below, cdf_wilson_95=novelty.wilson(below, n),
                      quantile_wilson_95_sigma=(values[lower - 1] if 1 <= lower <= n else None,
                                                values[upper - 1] if 1 <= upper <= n else None))
    return stamp_g_edges(result)


def require_ke_scope(activity):
    if not ke_inputs.valid_activity(activity):
        raise ke_inputs.KEUnavailable("PIN_MISSING", "KE requires an activity issued by admission")
    return activity


def ke_depth_limit(activity):
    try:
        return require_ke_scope(activity).depth_limit
    except ke_inputs.KEUnavailable:
        return None


def _ke_depth_value(receipt):
    """Check receipt structure only. It is not proof of admission."""
    if (not isinstance(receipt, dict) or receipt.get("calibration") != "KE"
            or receipt.get("phase_limit") != MAX_PHASE_UNCERTAINTY):
        return None
    depth = receipt.get("depth")
    if not isinstance(depth, dict) or depth.get("quantile") != KE_DEPTH_QUANTILE:
        return None
    try:
        require_g_edges(depth)
    except ValueError:
        return None
    limit, n, below = (depth.get(key) for key in ("limit_sigma", "sample_count", "at_or_below_count"))
    if (type(n) is not int or n <= 0 or type(below) is not int or not math.ceil(n * KE_DEPTH_QUANTILE) <= below <= n
            or type(limit) not in (int, float) or not math.isfinite(limit)):
        return None
    cdf, interval = (depth.get(key) for key in ("cdf_wilson_95", "quantile_wilson_95_sigma"))
    if not isinstance(cdf, (tuple, list)) or tuple(cdf) != novelty.wilson(below, n):
        return None
    if not isinstance(interval, (tuple, list)) or len(interval) != 2:
        return None
    lo, hi = interval
    if (lo is not None and (type(lo) not in (int, float) or not math.isfinite(lo) or lo > limit)
            or hi is not None and (type(hi) not in (int, float) or not math.isfinite(hi) or hi < limit)):
        return None
    return limit


def ke_control_g(row, magnitudes):
    return ke_inputs.check_control_g(row, magnitudes)


def ke_report(cases, *, gaia_sources, gaia_sources_sha256, phase_limit=None, depth_controls=None, candidate_ids=None):
    """Calibrate single-scan phase and optional depth on separate non-candidate controls."""
    cases = tuple(cases)
    depth_controls = None if depth_controls is None else tuple(depth_controls)
    ids = [row.get("source_id") for rows in (cases, depth_controls or ()) for row in rows]
    if any(type(sid) is not int or not 0 < sid <= 2**63 - 1 for sid in ids):
        raise ValueError("KE controls require a positive signed int64 source_id")
    magnitudes = pinned_gaia_magnitudes(gaia_sources, gaia_sources_sha256, ids)
    limit = MAX_PHASE_UNCERTAINTY if phase_limit is None else phase_limit
    totals, hits = [0, 0], [0, 0]
    exclusions = dict(excluded_by_design_range=0, missing_g=0)
    for case in cases:
        truth = case["in_eclipse"]
        if type(truth) is not bool:
            raise ValueError("KE cases require a boolean control truth label")
        if (exclusion := g_exclusion_reason(ke_control_g(case, magnitudes))) is not None:
            exclusions[exclusion] += 1
            continue
        prediction = predict_event(case["ephemerides"], case["t_start"], case["t_end"],
                                   case["times"], phase_limit=limit,
                                   time_baseline=case.get("time_baseline"))
        if prediction["n_distinct_scans"] != 1:
            raise ValueError("The single-scan KE gate needs single-scan controls")
        totals[truth] += 1
        hits[truth] += prediction["prediction_status"] == PHASE_CONSISTENT
    rates = {name: dict(hits=hit, total=total, rate=hit / total if total else None,
                        wilson_95=novelty.wilson(hit, total))
             for name, hit, total in zip(("false_explained", "recovery"), hits, totals, strict=True)}
    receipt = dict(calibration="KE", mode="legacy_diagnostic", phase_limit=limit, single_scan=rates,
                   gaia_sources_sha256=gaia_sources_sha256, **exclusions)
    if depth_controls is not None:
        projected = (dict(row, phot_g_mean_mag=ke_control_g(row, magnitudes)) for row in depth_controls)
        receipt["depth"] = ke_depth_report(projected, candidate_ids)
    return stamp_g_edges(receipt)


def ke_passed(activity, *, phase_limit=None):
    if phase_limit is not None and phase_limit != MAX_PHASE_UNCERTAINTY:
        return False
    try:
        return require_ke_scope(activity).single_scan
    except ke_inputs.KEUnavailable:
        return False


def ke_phase_rates_passed(rates):
    """Frozen plan point targets (CALIBRATION_PLAN.md:78-95), not provenance."""
    from .calibration.plan import TARGETS

    try:
        pairs = [(rates[key]["hits"], rates[key]["total"])
                 for key in ("false_explained", "recovery", "null_false_explained")]
        if any(type(x) is not int or type(n) is not int or not 0 <= x <= n or n == 0 for x, n in pairs):
            return False
        (false_art, artefacts), (recovered, positives), (false_null, nulls) = pairs
        return (false_art / artefacts <= KE_MAX_FALSE_EXPLAINED and recovered / positives >= KE_MIN_RECOVERY
                and false_null / nulls <= TARGETS["null_false_flag"])
    except (KeyError, TypeError):
        return False


def ke_calibration_from_manifest(manifest, *, data=None, candidate_roster=None, novelty=None,
                                 evidence_sha256=None):
    """Offline consumers need the independently staged KE evidence, not manifest flags."""
    rule = manifest.get("eb_rule")
    try:
        require_g_edges(rule)
        if data is None or novelty is None or rule.get("status") != "CALIBRATED":
            return Calibration()
        root = data / "calibration" / "ke_evidence"
        names = ("inputs.json", *ke_inputs.INTEGRATED, *ke_inputs.RESULTS,
                 "campaign_exclusion.parquet", ke_inputs.APPLICATION)
        pins = json_object((root.parent / "ke_application.json").read_bytes())
        manifested = ke_inputs.verify_pin(novelty / "manifest.json", pins["novelty_sha256"]["manifest.json"],
                                          load=True)
        if json_object(manifested) != manifest:
            return Calibration()
        candidate_digest = pins["novelty_sha256"]["candidate_events.parquet"]
        if evidence_sha256 != candidate_digest:
            return Calibration()
        ke_inputs.verify_pin(novelty / "candidate_events.parquet", candidate_digest)
        activity, chain = ke_inputs.application(ke_inputs.role_paths(root, names), pins["ke_sha256"],
                                                (), roster=candidate_roster)
        if rule != _eb_rule(activity, dict(status="CALIBRATED", chain=chain)):
            return Calibration()
        return Calibration(ke=activity)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return Calibration()


def _eb_rule(activity, chain):
    return stamp_g_edges(dict(phase_limit=MAX_PHASE_UNCERTAINTY, ke_single_scan_passed=ke_passed(activity),
                              ke_depth_limit_sigma=ke_depth_limit(activity), **chain))


def valid_eb_explanation(status, calibration, *, prediction=None):
    # The KE writer operates on admitted marks, which may have fewer scans
    # than the original event summary used for shortlist disposition.
    if status == KNOWN_EXPLAINED:
        return ke_depth_limit(calibration.ke) is not None and prediction == PHASE_CONSISTENT
    if status == KNOWN_NOT_EXPLAINED:
        return prediction == "PHASE_INCONSISTENT" or (
            prediction == PHASE_CONSISTENT and ke_depth_limit(calibration.ke) is not None)
    if status == config.NOT_CALIBRATED:
        # Non-calibrated EB is unresolved regardless of available calibration.
        return allows_not_calibrated("KE", calibration) and prediction == PHASE_CONSISTENT
    return status in EB_EXPLANATION_STATUSES


def attach_ephemeris(roster, ephemerides, mark_times, *, ke_record=None, time_baselines=None):
    activity = require_ke_scope(ke_record) if ke_record is not None else None
    allow_single, depth_limit = ke_passed(activity), ke_depth_limit(activity)
    calibration = Calibration(ke=activity)
    mark_times = {event_key(*key): times for key, times in mark_times.items()}
    result = []
    for row in roster.to_dict("records"):
        solutions = [] if ephemerides is None else ephemerides.get(row["source_id"], [])
        count = row[f"dr4_{EB}_match_count"]
        if ephemerides is not None and len(solutions) != count:
            raise ValueError(f"Unexpected staged ESA ephemeris row count for source {row['source_id']}: "
                             f"expected {count}, found {len(solutions)}")
        if not count:
            result.append(row)
            continue
        baseline = None if time_baselines is None else time_baselines.get(row["source_id"])
        prediction = predict_event(solutions, row.get("t_start"), row.get("t_end"),
                                   mark_times.get(event_key(row["source_id"], row["event_id"]), ()),
                                   time_baseline=baseline)
        status = row["eb_prediction_status"] = prediction["prediction_status"]
        reason = prediction["prediction_reason"]
        if status == PHASE_CONSISTENT:
            depths = eclipse_depth_evidence(solutions[0], *(row.get(name) for name in MEASURED_DEPTH_FIELDS),
                                            compute_excess=depth_limit is not None)
            row.update(depths)
            score = depths["eb_depth_excess_sigma"]
            if depth_limit is None:
                row[DEPTH_CHECK] = NOT_DECIDABLE if depths["eb_predicted_max_depth"] is None else DEPTH_UNCHECKED
                reason = "depth not checked without KE"
            elif score is None:
                status = row[DEPTH_CHECK] = NOT_DECIDABLE
                reason = "missing or unusable measured depth, ESA eclipse depth or depth uncertainty"
            elif score > depth_limit:
                status = KNOWN_NOT_EXPLAINED
                row[DEPTH_CHECK] = DEPTH_EXCESS
                reason = (f"depth excess {depths['eb_depth_excess']:.6g} of baseline G flux "
                          f"({score:.6g} combined standard deviations) exceeds KE limit {depth_limit:.6g}")
            else:
                row[DEPTH_CHECK] = DEPTH_CONSISTENT
                if prediction["n_distinct_scans"] > 1 or allow_single:
                    status = KNOWN_EXPLAINED
                else:
                    reason += ". Single scan without a recorded KE pass."
            if allows_not_calibrated("KE", calibration) and activity.applies(prediction["n_distinct_scans"]):
                magnitude = activity.magnitudes.get(row["source_id"])
                outside = design_range_outcome(magnitude)
                if (outside is None and activity.supported_bins is not None
                        and g_bin(config.CALIBRATION_G_EDGES, magnitude) not in activity.supported_bins):
                    outside = (config.NOT_CALIBRATED, "No admitted KE enrollment in this Gaia G bin.", {})
                if outside is not None:
                    row.update(ke_unrestricted_status=status, ke_unrestricted_reason=reason,
                               ke_unrestricted_depth_check=row[DEPTH_CHECK])
                    status, reason, _ = outside
                    if depth_limit is not None:
                        row[DEPTH_CHECK] = status
        elif status == "PHASE_INCONSISTENT":
            status = KNOWN_NOT_EXPLAINED
        row.update(eb_explanation_status=status, novelty_reason=reason,
                   novelty_class=status if status in (KNOWN_EXPLAINED, KNOWN_NOT_EXPLAINED) else None)
        row.update({name: prediction[name] for name in ("eb_period_alias", "eb_period_parity", "chance_fraction")})
        result.append(row)
    frame = pd.DataFrame.from_records(result, columns=[
        *roster.columns, "eb_prediction_status", "ke_unrestricted_status", "ke_unrestricted_reason", "ke_unrestricted_depth_check"])
    frame["eb_period_parity"] = frame["eb_period_parity"].astype("Int64")
    for name in ("chance_fraction", *DEPTH_VALUES):
        frame[name] = frame[name].astype(float)
    return frame


def pinned_gaia_magnitudes(path, sha256, ids):
    return ke_inputs.gaia_magnitudes(path, sha256, ids)


def campaign_control_evidence(campaign, marks, measurements, staged, *, gaia_sources, gaia_sources_sha256,
                              source_count=56_380, phase_limit=None, depth_candidate_ids=None, role_pins=None):
    """Make campaign diagnostics. Only approved-role projections get admission lineage."""
    with ExitStack() as stack:
        def table(path):
            digest = None if role_pins is None else role_pins[path]
            return pq.ParquetFile(stack.enter_context(ke_inputs.open_pinned(path, digest)))

        return _campaign_projection(table(campaign), table(marks), table(measurements), [table(p) for p in staged],
                                    gaia_sources=gaia_sources, gaia_sources_sha256=gaia_sources_sha256,
                                    source_count=source_count, phase_limit=phase_limit,
                                    depth_candidate_ids=depth_candidate_ids)


def _campaign_projection(campaign, marks, measurements, staged, *, gaia_sources, gaia_sources_sha256,
                         source_count, phase_limit, depth_candidate_ids):
    for table in (marks, measurements):
        for name in ("source_id", "transit_id"):
            schema = table.schema_arrow
            if schema.names.count(name) != 1 or schema.field(name).type != ID:
                raise ValueError(f"{name} must use signed int64 even for empty campaign inputs")
    if depth_candidate_ids is not None:
        depth_candidate_ids = exact_candidate_ids(depth_candidate_ids)
    roster = read_roster(campaign, True)
    ids = pa.array(roster["source_id"].unique(), type=ID)
    if len(ids) != source_count:
        raise ValueError("Campaign roster does not have the full expected source count")
    ephemerides = staged_ephemerides(staged, ids)
    magnitudes = pinned_gaia_magnitudes(gaia_sources, gaia_sources_sha256, ephemerides)
    depth_exclusions = dict(missing_g=0, excluded_by_design_range=0,
                            input_eb_sources=len(ephemerides),
                            candidate_excluded_sources=len(ephemerides.keys() & (depth_candidate_ids or set())))
    for sid in ephemerides:
        if sid not in (depth_candidate_ids or ()) and (why := g_exclusion_reason(magnitudes.get(sid))) is not None:
            depth_exclusions[why] += 1
    ephemerides = {sid: group for sid, group in ephemerides.items() if in_design_range(magnitudes.get(sid))}
    depth_exclusions["retained_non_candidate_sources"] = len(ephemerides.keys() - (depth_candidate_ids or set()))
    wanted = pa.array(sorted(ephemerides), type=ID)
    keys, times, rows_by_source = {}, {}, {}
    for batch in measurements.iter_batches(
            columns=["source_id", "transit_id", "g_time", "valid"]):
        exact_ids(batch["transit_id"], "transit_id")
        for row in batch.filter(pc.is_in(exact_ids(batch["source_id"]), value_set=wanted)).to_pylist():
            key = row["source_id"], row["transit_id"]
            if key in times:
                raise ValueError("Duplicate EB control measurement key")
            times[key] = row["g_time"] if row["valid"] else None
            rows_by_source.setdefault(row["source_id"], []).append(row)
    seen = set()
    for batch in marks.iter_batches(columns=[*KEY, "transit_id"]):
        exact_ids(batch["transit_id"], "transit_id")
        for row in batch.filter(pc.is_in(exact_ids(batch["source_id"]), value_set=wanted)).to_pylist():
            sid, event_id, tid = (row[k] for k in (*KEY, "transit_id"))
            time = times.get((sid, tid))
            if (sid, event_id, tid) in seen or time is None or not np.isfinite(time):
                raise ValueError("Duplicate or unusable campaign EB mark")
            seen.add((sid, event_id, tid))
            keys.setdefault((sid, event_id), []).append(time)
    bounds = campaign.read(columns=[*KEY, "t_start_gaia", "t_end_gaia", "sign"]).to_pylist()
    depth_ids = sorted(ephemerides.keys() - depth_candidate_ids) if depth_candidate_ids is not None else []
    measured = {}
    if depth_ids:
        eligible = campaign.read(columns=[*KEY, "sign", *MEASURED_DEPTH_FIELDS])
        eligibles = eligible.filter(pc.and_(pc.is_in(eligible["source_id"], value_set=pa.array(depth_ids, type=ID)),
                                           pc.equal(eligible["sign"], "dip")))
        measured = {(row["source_id"], row["event_id"]): tuple(row[name] for name in MEASURED_DEPTH_FIELDS)
                    for row in eligibles.to_pylist()}
    known_keys = {(row["source_id"], row["event_id"]) for row in bounds}
    if keys.keys() - known_keys:
        raise ValueError("EB mark has no campaign event")
    results = []
    for row in bounds:
        sid, event_id = row["source_id"], row["event_id"]
        if sid in ephemerides:
            prediction = predict_event(ephemerides[sid], row["t_start_gaia"], row["t_end_gaia"],
                                       keys.get((sid, event_id), ()), phase_limit=phase_limit,
                                       time_baseline=g_time_baseline(rows_by_source.get(sid, ())))
            depths = (eclipse_depth_evidence(ephemerides[sid][0], *measured[sid, event_id])
                      if (sid, event_id) in measured and prediction["prediction_status"] == PHASE_CONSISTENT else {})
            results.append(dict(source_id=sid, event_id=event_id, sign=row["sign"],
                                phot_g_mean_mag=magnitudes[sid], **prediction, **depths))
    return pa.Table.from_pylist(results, schema=pa.schema([
        ("source_id", ID), ("event_id", pa.string()), ("phot_g_mean_mag", pa.float64()), ("prediction_status", pa.string()),
        ("prediction_reason", pa.string()), ("eb_period_alias", pa.string()), ("eb_period_parity", pa.int64()),
        ("chance_fraction", pa.float64()), ("n_distinct_scans", pa.int64()), ("ephemeris_rows", pa.int64()),
        ("sign", pa.string()),
        *(pa.field(name, pa.float64(), metadata={"unit": unit}) for name, unit in DEPTH_UNITS.items()),
    ], metadata={b"g_edges": snapshots.json_bytes(stamp_g_edges({})["g_edges"]),
                 b"depth_prefilter_source_counts": snapshots.json_bytes(depth_exclusions)}))


def valid_positions(ra, dec):
    return np.isfinite(ra) & np.isfinite(dec) & (ra >= 0) & (ra < 360) & (abs(dec) <= 90)


class Cones:
    """Fixed-radius ICRS matching in batches, preserving both pair cardinalities."""

    def __init__(self, source_ids, ra, dec):
        valid = valid_positions(ra, dec)
        self.ids = source_ids[valid]
        self.lon, self.lat = np.deg2rad([ra[valid], dec[valid]])
        self.tree = cKDTree(novelty.cartesian(self.lon, self.lat))
        self.chord = 2 * np.sin(np.deg2rad(config.NOVELTY_RADIUS_ARCSEC / 3600) / 2) + 1e-12

    def match(self, ra, dec):
        valid = np.flatnonzero(valid_positions(ra, dec))
        lon, lat = np.deg2rad([ra[valid], dec[valid]])
        pairs = self.tree.sparse_distance_matrix(cKDTree(novelty.cartesian(lon, lat)),
                                                 self.chord, output_type="ndarray")
        i, j = pairs["i"], pairs["j"]
        sep = np.rad2deg(angular_separation(self.lon[i], self.lat[i], lon[j], lat[j])) * 3600
        keep = sep <= config.NOVELTY_RADIUS_ARCSEC
        return self.ids[i[keep]], valid[j[keep]], sep[keep], np.bincount(j[keep], minlength=len(valid))[j[keep]]


def read_neighbourhood(paths, ids):
    """Keep target neighbours, then count reverse probable links in the complete input."""
    chunks = []
    for path in paths:
        for batch in pq.ParquetFile(path).iter_batches(columns=MAPPING_FIELDS, batch_size=262_144):
            for name in MAPPING_FIELDS[:2]:
                exact_ids(batch[name], name)
            for name in ("probable_match", "proper_motion_propagation"):
                if batch[name].type != pa.bool_() or batch[name].null_count:
                    raise ValueError(f"Invalid ESA {name}")
            hit = batch.filter(pc.is_in(batch["source_id"], value_set=ids))
            if hit.num_rows:
                chunks.append(hit.to_pandas())
    if not chunks:
        return pd.DataFrame(columns=[*MAPPING_FIELDS, "dr4_probable_count", "dr3_probable_count", "usable"])
    result = pd.concat(chunks, ignore_index=True)
    if result.duplicated(MAPPING_FIELDS[:2]).any():
        raise ValueError("Duplicate DR4 to DR3 neighbourhood pair")
    keys = pa.array(np.unique(result["dr3_source_id"]), type=ID)
    rev = np.zeros(len(keys), dtype=np.int64)
    if len(keys):
        for path in paths:
            for batch in pq.ParquetFile(path).iter_batches(columns=["dr3_source_id", "probable_match"],
                                                          batch_size=262_144):
                matched = pc.index_in(batch.filter(batch["probable_match"])["dr3_source_id"], value_set=keys)
                np.add.at(rev, pc.drop_null(matched).to_numpy(), 1)
    result["dr4_probable_count"] = result.groupby("source_id")["probable_match"].transform("sum")
    result["dr3_probable_count"] = result["dr3_source_id"].map(dict(zip(keys.to_pylist(), rev))).fillna(0).astype("int64")
    result["usable"] = (result["probable_match"] & result["dr4_probable_count"].eq(1)
                        & result["dr3_probable_count"].eq(1))
    return result.sort_values(MAPPING_FIELDS[:2], ignore_index=True)


def catalogue_columns(name, source, snapshot_date, counts):
    return {f"dr4_{name}_{key}": value for key, value in (
        ("match_count", counts), ("table", f"gaiadr4.{name}"),
        ("snapshot_date", date.fromisoformat(snapshot_date).isoformat()), ("source", source),
    )}


def classify(sources, variable, any_record, missing, eb_count, *, inventory_complete=True, external_not_checked=()):
    result = sources.copy()
    eb = eb_count > 0
    missing = missing | (not inventory_complete)
    # Rule 16: an unchecked external catalogue could hold a record, so no star is NO_RECORD_FOUND while one is.
    unchecked = np.full(len(eb), bool(external_not_checked))
    result["eb_explanation_status"] = np.where(eb, NOT_DECIDABLE, NOT_APPLICABLE)
    result["eb_period_alias"] = None
    result["eb_period_parity"] = pd.Series(pd.NA, index=result.index, dtype="Int64")
    result["chance_fraction"] = np.nan
    for name in DEPTH_VALUES:
        result[name] = np.nan
    result[DEPTH_CHECK] = None
    result["novelty_class"] = np.select(
        [~eb & variable, ~eb & ~any_record & ~missing & ~unchecked],
        [KNOWN_OTHER_VARIABLE, NO_RECORD_FOUND], default=None)
    result["novelty_reason"] = np.select(
        [eb, np.full(len(eb), not inventory_complete), missing, ~variable & any_record, ~variable & unchecked],
        ["No admitted marked G transit times", "DR4 catalogue coverage incomplete",
         "Catalogue coverage or association unresolved",
         "Record found without usable variability evidence",
         "External catalogues not checked (not staged in release v1.0.0): " + ", ".join(sorted(external_not_checked))],
        default=None)
    return result


def frozen_baseline(folder, positions, ids):
    manifest, digest = novelty_store.validate(folder)
    cones = Cones(ids, positions["ra"].to_numpy(), positions["dec"].to_numpy())
    details = []
    for batch in pq.ParquetFile(folder / "vsx.parquet").iter_batches(
            columns=["ra", "dec", "oid", "variability_flag", "type"]):
        sid, j, sep, alternatives = cones.match(batch["ra"].to_numpy(), batch["dec"].to_numpy())
        if len(j):
            hits = batch.take(j)
            oids = [str(lm.require_positive_int64(v, "VSX oid")) for v in hits["oid"].to_pylist()]
            flags = [lm.validate_vsx_flag(v) for v in hits["variability_flag"].to_pylist()]
            variables = [lm.classify_vsx_flag(f)[1] for f in flags]
            details.append(pd.DataFrame(dict(
                source_id=sid, catalogue="vsx", object_id=oids,
                type=hits["type"].to_pylist(), separation_arcsec=sep,
                variability_flag=pd.array(flags, dtype="Int8"),
                variable=variables, reverse_count=alternatives,
            )))
    if manifest["simbad"] is None:
        return cones, np.zeros(len(ids), dtype=bool), details, dict(
            manifest_sha256=digest, vsx=manifest["vsx"], simbad=None,
            simbad_missing_reason=novelty_store.SIMBAD_NOT_QUERIED)
    raw = pq.read_table(folder / "simbad.parquet")
    exact_ids(raw["source_id"])
    simbad = raw.to_pandas().set_index("source_id")
    if not simbad.index.is_unique:
        raise ValueError("Duplicate frozen SIMBAD source_id")
    for row in simbad.itertuples():
        answers = row.answers
        has_reason = pd.notna(row.missing_reason)
        if row.status == "MISSING" and has_reason and row.missing_reason and answers is None:
            continue
        if (row.endpoint not in novelty_store.SIMBAD_URLS or row.query != manifest["simbad"]["adql"]
                or not isinstance(answers, (np.ndarray, list)) or has_reason
                or row.status != ("RETURNED" if len(answers) else "EMPTY")):
            raise ValueError(f"Invalid SIMBAD snapshot status for source_id {row.Index}")
        novelty_store.utc(row.answered_utc)
        for answer in answers:
            if (not answer or not answer["match_id"] or not novelty.finite(answer["sep_deg"])
                    or answer["sep_deg"] < 0):
                raise ValueError(f"Invalid SIMBAD snapshot answer for source_id {row.Index}")
    simbad = simbad.reindex(ids)
    # Match the positions actually queried in the frozen responses. No live queries.
    # The short list supplied the same raw coordinates used for ATLAS.
    sim_pos = positions.reindex(ids)
    same = simbad["ra"].eq(sim_pos["ra"]) & simbad["dec"].eq(sim_pos["dec"])
    valid = same & simbad["status"].isin(("EMPTY", "RETURNED"))
    for sid, row in simbad.loc[valid & simbad["status"].eq("RETURNED")].iterrows():
        matches = novelty.tap_matches(novelty.SIMBAD, [dict(a, source_id=sid) for a in row["answers"]])
        if matches:
            hits = pd.DataFrame(matches)
            details.append(pd.DataFrame(dict(
                source_id=hits["source_id"], catalogue="simbad",
                object_id=hits["match_id"], type=hits["type"],
                separation_arcsec=hits["separation_arcsec"],
                variability_flag=pd.array([pd.NA] * len(hits), dtype="Int8"),
                variable=hits["is_variable"], reverse_count=1,
            )))
    return cones, valid.to_numpy(), details, dict(manifest_sha256=digest, vsx=manifest["vsx"],
                                                 simbad=manifest["simbad"])


def external_matches(slug, root, names, cones, mapping):
    """Parse frozen bytes in chunks and vectorise the joins. Never equate release IDs."""
    hit_columns = ["source_id", "catalogue", "object_id", "type", "separation_arcsec",
                   "variability_flag", "variable", "reverse_count", "method", "usable"]
    chunks = []
    bridge = mapping.loc[mapping["probable_match"].eq(True),
                         ["source_id", "dr3_source_id", "usable", "dr3_probable_count"]]
    allowed = frozenset(bridge["dr3_source_id"])

    def consume(rows):
        if not rows:
            return
        objects = pd.DataFrame.from_records([x[:4] for x in rows], columns=["object_id", "ra", "dec", "type"])
        objects["dr3_source_id"] = pd.array([x[4] for x in rows], dtype="Int64")
        mapped = (objects.loc[objects["dr3_source_id"].notna()].merge(bridge, on="dr3_source_id")
                  if allowed else pd.DataFrame())
        if not mapped.empty:
            chunks.append(mapped.assign(catalogue=slug, method="ESA_DR3_NEIGHBOURHOOD",
                                        separation_arcsec=None,
                                        variability_flag=pd.array([pd.NA] * len(mapped), dtype="Int8"),
                                        variable=True,
                                        reverse_count=mapped["dr3_probable_count"])[hit_columns])
        fallback = objects.loc[objects["dr3_source_id"].isna()]
        if not fallback.empty:
            sid, j, sep, alternatives = cones.match(fallback["ra"].to_numpy(dtype=float),
                                                   fallback["dec"].to_numpy(dtype=float))
            if len(j):
                matches = fallback.iloc[j].reset_index(drop=True)
                # A row without a designation (kind None, e.g. Villanova FP/Pl/L/UNC) is a record, not evidence.
                chunks.append(matches.assign(source_id=sid, catalogue=slug, method="ICRS_CONE",
                                             separation_arcsec=sep,
                                             variability_flag=pd.array([pd.NA] * len(matches), dtype="Int8"),
                                             variable=matches["type"].notna().to_numpy(),
                                             reverse_count=alternatives, usable=alternatives == 1)[hit_columns])

    for path in data_locations(slug, root, names):
        rows = []
        for row in records(slug, path):
            if row[4] is not None and row[4] not in allowed:
                # This row requires an identity association. Do not retry by position.
                continue
            rows.append(row)
            if len(rows) == 65_536:
                consume(rows)
                rows = []
        consume(rows)
    return pd.concat(chunks, ignore_index=True) if chunks else pd.DataFrame(
        {name: pd.Series(dtype="Int8" if name == "variability_flag" else object) for name in hit_columns})


def external_evidence(ids, matches):
    if matches.empty:
        zeros = np.zeros(len(ids), dtype=bool)
        return zeros, zeros.copy(), zeros.copy(), matches
    checked_cats = matches.loc[matches["catalogue"].isin(("vsx", "simbad"))]
    if not checked_cats.empty:
        has_flag = "variability_flag" in checked_cats.columns
        has_type = "type" in checked_cats.columns
        has_sep = "separation_arcsec" in checked_cats.columns
        lm.check_conflicting_repeats(
            checked_cats.to_dict("records"),
            key_fn=lambda r: (r["catalogue"], int(r["source_id"]), r["object_id"]),
            attr_fn=lambda r: (
                None if (not has_flag or pd.isna(r["variability_flag"])) else int(r["variability_flag"]),
                None if (not has_type or pd.isna(r["type"])) else r["type"],
                None if (not has_sep or pd.isna(r["separation_arcsec"])) else float(r["separation_arcsec"]),
            ),
            label="external_matches",
        )
    counts = matches.groupby(["source_id", "catalogue"])["object_id"].transform("nunique")
    # Do not silently choose the nearest source when a cone contains alternatives.
    matches = matches.assign(forward_count=counts)
    simbad = matches["catalogue"].eq("simbad")
    if simbad.any():
        matches.loc[simbad, "reverse_count"] = matches.loc[simbad].groupby("object_id")["source_id"].transform("nunique")
    matches["usable"] &= (matches["method"].eq("ESA_DR3_NEIGHBOURHOOD") | counts.eq(1))
    matches["usable"] &= matches["reverse_count"].eq(1)
    return (np.isin(ids, matches.loc[matches["usable"] & matches["variable"], "source_id"]),
            np.isin(ids, matches["source_id"]), np.isin(ids, matches.loc[~matches["usable"], "source_id"]),
            matches)


def current_inventory(store):
    """Inventory the documented DR4 catalogues under the exact bucket prefix; unknown Parquets fail closed."""
    blobs = {}
    for blob in sorted(store.list(DR4_PREFIX), key=lambda b: b.name):
        relative = blob.name.removeprefix(DR4_PREFIX)
        if not relative.endswith(".parquet"):
            continue
        stem = relative.removesuffix(".parquet")
        if not re.fullmatch(r"[a-z][a-z0-9_]*", stem):
            raise ValueError(f"Unrecognised DR4 bucket product layout: {blob.name}")
        if stem in DR4_PREFIX_NON_CATALOGUE:
            continue
        table = BUCKET_NAMES.get(stem, stem)
        if table not in DR4_CATALOGUES:
            raise ValueError(f"Unknown DR4 bucket product (not a documented DR4 catalogue): {blob.name}")
        if table in blobs:
            raise ValueError(f"Two snapshots for the same DR4 table: {table}")
        snapshot_date = blob.time_created.date().isoformat()
        blobs[table] = dict(uri=snapshots.pinned(blob), snapshot_date=snapshot_date)
    # The scan narrative says 18, but itemises more. Trust the object inventory.
    if EB not in blobs:
        raise ValueError("The private DR4 inventory lacks vari_eclipsing_binary")
    return blobs


def select_inventory(store, contract):
    observed = current_inventory(store)
    frozen = contract.get("dr4", observed)
    if not isinstance(frozen, dict) or set(observed) != set(frozen):
        raise ValueError("Frozen DR4 map does not cover the current exact bucket inventory")
    dr4 = dict(frozen)
    if set(contract["additional_dr4"]) - (EXTRAS | {"vari_pms_oscillator"}):
        raise ValueError("Unexpected additional DR4 catalogue")
    for name, record in contract["additional_dr4"].items():
        dr4.setdefault(name, record)
    if not EXTRAS <= dr4.keys():
        raise ValueError("Stage exact-ID Science Alerts and exoplanet candidate Parquets in the private bucket first")
    return dr4, frozen


def stage_snapshot(store, selection, root):
    manifest = store.pin(selection)
    if not manifest.name.startswith(snapshots.PREFIX) or not manifest.name.endswith("/" + novelty_store.MANIFEST):
        raise ValueError("Expected the pinned SIMBAD/VSX snapshot_manifest.json")
    store.download(manifest, root / novelty_store.MANIFEST)
    # Validate file hashes after freezing the sibling generations in this run.
    prefix = manifest.name.rsplit("/", 1)[0] + "/"
    pins = {}
    snapshot, _ = novelty_store.read_manifest(root)
    for name in sorted(snapshot["files"]):
        blob = store.find(prefix + name)
        if blob is None:
            raise ValueError(f"Frozen novelty asset missing: {name}")
        store.download(blob, root / name)
        pins[name] = snapshots.pinned(blob)
    return pins


def read_positions(paths, ids):
    names = ["source_id", "ra", "dec", "pmra", "pmdec", "ref_epoch"]
    chunks = []
    for path in paths:
        parquet = pq.ParquetFile(path)
        for batch in parquet.iter_batches(columns=names):
            exact_ids(batch["source_id"])
            hit = batch.filter(pc.is_in(batch["source_id"], value_set=ids))
            if hit.num_rows:
                chunks.append(hit.to_pandas())
    if not chunks:
        return pd.DataFrame(index=pd.Index(ids.to_numpy(), name="source_id"), columns=names[1:], dtype=float)
    frame = pd.concat(chunks, ignore_index=True).reindex(columns=names).drop_duplicates()
    if frame["source_id"].duplicated().any():
        raise ValueError("Conflicting DR4 astrometry for the same source")
    return frame.set_index("source_id").reindex(ids.to_numpy()).astype(float)


def write(path, frame, provenance=None):
    if "eb_explanation_status" in frame or DEPTH_CHECK in frame:
        if (not set(frame["eb_explanation_status"]) <= EB_EXPLANATION_STATUSES
                or not set(frame[DEPTH_CHECK].dropna()) <= EB_DEPTH_CHECK_STATUSES):
            raise ValueError("Invalid EB explanation or depth-check status")
    table = pa.Table.from_pandas(frame, preserve_index=False)
    # Pandas otherwise emits a null type when an entire output column is unavailable.
    for name in ("novelty_class", "novelty_reason", "eb_explanation_status", "eb_prediction_status", "eb_period_alias", DEPTH_CHECK,
                 "ke_unrestricted_status", "ke_unrestricted_reason", "ke_unrestricted_depth_check",
                 "event_id", "catalogue", "object_id", "type", "method"):
        if name in table.column_names:
            i = table.schema.get_field_index(name)
            table = table.set_column(i, name, table[name].cast(pa.string()))
    if "variability_flag" in table.column_names:
        i = table.schema.get_field_index("variability_flag")
        flags = table["variability_flag"].cast(pa.int8())
        for value in flags.to_pylist():
            if value is not None:
                lm.validate_vsx_flag(value)
        table = table.set_column(i, pa.field("variability_flag", pa.int8(), nullable=True), flags)
    for name, unit in DEPTH_UNITS.items():
        if name in table.column_names:
            i = table.schema.get_field_index(name)
            table = table.set_column(i, pa.field(name, pa.float64(), metadata={"unit": unit}), table[name])
    if provenance:
        table = table.replace_schema_metadata({b"input_contract": provenance.encode()})
    pq.write_table(table, path, compression="zstd")


def run(store, contract, work, out, *, campaign_count=57_264, candidate_count=None):
    """Read pinned inputs on the VM. No catalogue refresh or bucket write."""
    from . import candidates as roster_mod

    work = fetch_routed.workspace_base(work, out)
    candidate_path = store.download(store.pin(contract["candidates"]), work / "candidates")
    candidates = read_roster(candidate_path, False)
    all_cand_ids, fixed_cand_ids = roster_mod.read_roster_sets(candidate_path)
    if all_cand_ids != set(candidates["source_id"].tolist()):
        raise ValueError("Candidate roster IDs changed during read")
    campaign_path = store.download(store.pin(contract["campaign"]), work / "campaign")
    campaign = read_roster(campaign_path, True)
    expected_candidates = (
        (config.RUNLIST_UNIQUE_COUNT if all_cand_ids != fixed_cand_ids else KE_CANDIDATE_COUNT)
        if candidate_count is None else candidate_count
    )
    if (len(campaign) != campaign_count or len(candidates) != expected_candidates
            or (candidate_count is None and all_cand_ids != fixed_cand_ids
                and len(fixed_cand_ids) != KE_CANDIDATE_COUNT)):
        raise ValueError("Wrong candidate or campaign roster size")
    ids = np.union1d(candidates["source_id"], campaign["source_id"])
    arrow_ids = pa.array(ids, type=ID)
    sources = pd.DataFrame({"source_id": ids})
    variable = np.zeros(len(ids), dtype=bool)
    any_record = variable.copy()
    candidate_evidence = {"candidates": file_sha256(candidate_path)}
    candidate_event_inputs = {}
    non_fixed_event_inputs = {}

    def stage_many(field):
        pins = contract[field]
        if not isinstance(pins, list) or not pins or len(set(pins)) != len(pins):
            raise ValueError(f"Expected nonempty distinct generation pins for {field}")
        return [store.download(store.pin(uri), work / f"{field}-{i}") for i, uri in enumerate(pins)]

    def stage_one(field):
        return store.download(store.pin(contract[field]), work / field)

    admitted_nf, nf_windows, nf_tiers_hashes = {}, {}, {}
    if ("tiers" in contract) != ("tiers_sha256sums" in contract):
        raise ValueError("Both tiers and tiers_sha256sums must be pinned together")
    if "tiers" in contract:
        from . import shortlist_scope, window_provenance

        tiers_dir = work / "tiers"
        tiers_dir.mkdir(exist_ok=True)
        tiers_pq = store.download(store.pin(contract["tiers"]), tiers_dir / "tiers.parquet")
        tiers_sums = store.download(store.pin(contract["tiers_sha256sums"]), tiers_dir / "SHA256SUMS")
        admitted, all_verified_ids = shortlist_scope.read_shortlist_selection(
            tiers_pq, data_root=work, require_sign_columns=True, require_origin_flags=True,
        )
        fixed_rows, nf_rows = shortlist_scope.partition_by_origin(admitted)
        roster_mod.verify_tiers_roster_match(all_cand_ids, fixed_cand_ids, fixed_rows, all_verified_ids)
        camp_keys = set(campaign[KEY].itertuples(index=False, name=None))
        cand_eids = dict(candidates[KEY].itertuples(index=False, name=None))
        for row in nf_rows:
            sid, eid = row["source_id"], row.get("event_id")
            if not isinstance(eid, str) or not eid or (sid, eid) not in camp_keys:
                raise ValueError(f"Verified non-fixed Tier A event {(sid, eid)!r} missing from campaign roster")
            if sid in cand_eids and cand_eids[sid] != eid:
                raise ValueError(f"Verified non-fixed Tier A event {(sid, eid)!r} disagrees with candidates roster")
            admitted_nf[sid] = eid
        nf_tiers_hashes = {
            "tiers_sha256": file_sha256(tiers_pq),
            "tiers_sha256sums_sha256": file_sha256(tiers_sums),
        }
        if admitted_nf and "candidate_marks" in contract:
            if "non_fixed_provenance" in contract:
                prov_path = stage_one("non_fixed_provenance")
                prov_table = pq.read_table(prov_path)
                if not prov_table.schema.equals(window_provenance.SCHEMA, check_metadata=True):
                    raise ValueError("Unexpected non_fixed_provenance schema")
                prov_by_key = {}
                for rec in prov_table.to_pylist():
                    k = window_provenance.key(rec)
                    if k in prov_by_key:
                        raise ValueError(f"Duplicate non_fixed_provenance key {k!r}")
                    prov_by_key[k] = rec
                for row in nf_rows:
                    k = (row["source_id"], row["event_id"])
                    rec = prov_by_key.get(k)
                    if (rec is None or rec["gate_passed"] is not True
                            or rec["event_window_source"] not in window_provenance.CANDIDATE_SOURCES
                            or rec["event_window_source"] == "none"
                            or rec["event_sign"] != row["event_sign"]):
                        raise ValueError(f"non_fixed_provenance does not admit {k!r}")
                    nf_windows[k] = (rec["t_start"], rec["t_end"])
            else:
                camp_schema = pq.read_schema(campaign_path).names
                cols = (("t_start_gaia", "t_end_gaia") if {"t_start_gaia", "t_end_gaia"} <= set(camp_schema)
                        else ("t_start", "t_end") if {"t_start", "t_end"} <= set(camp_schema) else None)
                if cols is None:
                    raise ValueError("Admitted non-fixed events require non_fixed_provenance or campaign window columns")
                win_df = pq.read_table(campaign_path, columns=[*KEY, *cols]).to_pandas()
                win_map = {(r[0], r[1]): (r[2], r[3]) for r in win_df.itertuples(index=False, name=None)}
                for sid, eid in admitted_nf.items():
                    nf_windows[(sid, eid)] = win_map[(sid, eid)]

    def candidate_mark_times():
        if "candidate_marks" not in contract:
            return {}
        windows_path = candidate_path
        if "candidate_windows" in contract:
            windows_path = stage_one("candidate_windows")
            candidate_evidence["candidate_windows"] = file_sha256(windows_path)
        marks_path = stage_one("candidate_marks")
        candidate_evidence["candidate_marks"] = file_sha256(marks_path)
        candidate_event_inputs.update(windows_sha256=file_sha256(windows_path), marks_sha256=file_sha256(marks_path))
        if admitted_nf:
            non_fixed_event_inputs.update(nf_tiers_hashes, marks_sha256=candidate_event_inputs["marks_sha256"])
        windows = pq.read_table(windows_path, columns=[*KEY, "t_start", "t_end"]).to_pandas()
        if len(windows) != len(candidates) or not candidates[KEY].equals(windows[KEY]):
            raise ValueError("Candidate windows must match the pinned candidate event keys")
        candidates[["t_start", "t_end"]] = windows[["t_start", "t_end"]]
        events_by_source = dict(candidates[KEY].itertuples(index=False, name=None)) | admitted_nf
        marked = pq.ParquetFile(marks_path)
        depths = [name for name in ("g_depth", "g_depth_error", "test4_masked") if name in marked.schema_arrow.names]
        marks = marked.read(columns=["source_id", "transit_id", "g_time", *depths])
        exact_ids(marks["source_id"])
        exact_ids(marks["transit_id"], "transit_id")
        by_event, measured, seen = {}, {}, set()
        for row in marks.to_pylist():
            sid, tid, time = (row[k] for k in ("source_id", "transit_id", "g_time"))
            if sid not in events_by_source or (sid, tid) in seen or time is None or not np.isfinite(time):
                raise ValueError("Duplicate or unusable candidate mark")
            seen.add((sid, tid))
            by_event.setdefault(event_key(sid, events_by_source[sid]), []).append(time)
            depth, error = gaia_events.finite_value(row.get("g_depth")), row.get("g_depth_error")
            if row.get("test4_masked") is False and depth is not None and gaia_events.positive(error):
                measured.setdefault(sid, []).append((depth, error))
        candidates[list(MEASURED_DEPTH_FIELDS)] = [
            gaia_events.weighted_depth(measured.get(sid, [])) for sid in candidates["source_id"]]
        if admitted_nf:
            campaign[["t_start", "t_end"]] = [
                nf_windows.get((sid, eid), (None, None)) for sid, eid in campaign[KEY].itertuples(index=False, name=None)
            ]
            campaign[list(MEASURED_DEPTH_FIELDS)] = [
                gaia_events.weighted_depth(measured.get(sid, [])) if admitted_nf.get(sid) == eid else (None, None)
                for sid, eid in campaign[KEY].itertuples(index=False, name=None)
            ]
        return by_event

    positions = read_positions(stage_many("positions"), arrow_ids)
    mapping = read_neighbourhood(stage_many("dr3_neighbourhood"), arrow_ids)
    mapped = np.isin(ids, mapping.loc[mapping["usable"], "source_id"])
    dr4, frozen = select_inventory(store, contract)
    outside_inventory = sorted((VARIABILITY | OTHER) - dr4.keys())
    classifier_pruned = False
    columns = {}
    ephemerides = None
    for name, entry in sorted(dr4.items()):
        if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
            raise ValueError(f"Invalid DR4 table name {name}")
        blob = store.pin(entry["uri"])
        stem = Path(blob.name).stem
        if name not in EXTRAS | {"vari_pms_oscillator"} and (
                not blob.name.startswith(DR4_PREFIX) or BUCKET_NAMES.get(stem, stem) != name):
            raise ValueError(f"Invalid staged DR4 path for {name}")
        if name == "vari_classifier_result":
            classifier_pruned = stem == "vari_classifier_result_pruned"
        scratch = work / "dr4.parquet"
        store.download(blob, scratch)
        count = batch_hits(scratch, arrow_ids, nullable=name in EXTRAS)
        if name == EB and "candidate_marks" in contract and "ephemerides" not in contract:
            ephemerides = staged_ephemerides([scratch], arrow_ids)
        scratch.unlink()
        if name in VARIABILITY:
            variable |= count > 0
        any_record |= count > 0
        columns.update(catalogue_columns(name, snapshots.pinned(blob), entry["snapshot_date"], count))
    sources = sources.assign(**columns)
    baseline = work / "baseline"
    baseline.mkdir()
    baseline_pins = stage_snapshot(store, contract["simbad_vsx"], baseline)
    cones, simbad_checked, hits, baseline_metadata = frozen_baseline(baseline, positions, ids)
    checked_position = np.isin(ids, cones.ids)
    hits = [frame.assign(method="ICRS_CONE", usable=True) for frame in hits]
    external_blob = store.pin(contract["external_index"])
    if not external_blob.name.startswith(snapshots.PREFIX + "indexes/"):
        raise ValueError("Unexpected external catalogue index location")
    index_bytes = store.download(external_blob, work / "external_index").read_bytes()
    if Path(external_blob.name).name != hashlib.sha256(index_bytes).hexdigest() + ".json":
        raise ValueError("External catalogue index content hash mismatch")
    staged, not_staged = split_index(json_object(index_bytes))
    external_meta = dict(not_staged)
    for slug, item in sorted(staged.items()):
        with fetch_routed.private_workspace(out, prefix="ext-", base=work) as temporary:
            root = Path(temporary)
            names, external_meta[slug] = snapshots.stage_external(store, slug, item, root)
            matches = external_matches(slug, root, names, cones, mapping)
            if not matches.empty:
                hits.append(matches)
    match_columns = dict(source_id="int64", catalogue="object", object_id="object", type="object",
                         separation_arcsec="float64", variability_flag="Int8", variable="bool",
                         reverse_count="int64", method="object", usable="bool")
    if hits:
        normalized_hits = [
            frame if "variability_flag" in frame else frame.assign(
                variability_flag=pd.array([pd.NA] * len(frame), dtype="Int8"))
            for frame in hits
        ]
        all_hits = pd.concat(normalized_hits, ignore_index=True)
    else:
        all_hits = pd.DataFrame({name: pd.Series(dtype=typ) for name, typ in match_columns.items()})
    ext_variable, ext_record, ambiguous, all_hits = external_evidence(ids, all_hits)
    inventory_complete = not outside_inventory and not classifier_pruned
    coverage = dict(vsx_checked=checked_position, simbad_checked=simbad_checked,
                    dr3_mapping_usable=mapped, external_association_ambiguous=ambiguous,
                    dr4_inventory_complete=inventory_complete, dr4_vari_classifier_pruned=classifier_pruned)
    sources = sources.assign(**coverage, forward_record_found=any_record | ext_record)
    missing = ~checked_position | ~simbad_checked | ~mapped | ambiguous
    result = classify(sources, variable | ext_variable, any_record | ext_record,
                      missing, sources[f"dr4_{EB}_match_count"].to_numpy(), inventory_complete=inventory_complete,
                      external_not_checked=tuple(not_staged))
    candidate_lightcurve_sha256 = None

    def candidate_time_baselines():
        nonlocal candidate_lightcurve_sha256
        if "candidate_lightcurve" not in contract:
            return {}
        lc_path = stage_one("candidate_lightcurve")
        candidate_lightcurve_sha256 = file_sha256(lc_path)
        cand_ids = pa.array(sorted(set(candidates["source_id"].tolist()) | set(admitted_nf)), type=ID)
        rows_by_source, seen = {}, set()
        for batch in pq.ParquetFile(lc_path).iter_batches(columns=["source_id", "transit_id", "g_time"]):
            exact_ids(batch["source_id"])
            exact_ids(batch["transit_id"], "transit_id")
            for row in batch.filter(pc.is_in(batch["source_id"], value_set=cand_ids)).to_pylist():
                sid, tid = row["source_id"], row["transit_id"]
                if (sid, tid) in seen:
                    raise ValueError("Duplicate candidate lightcurve transit")
                seen.add((sid, tid))
                rows_by_source.setdefault(sid, []).append(row)
        return {sid: g_time_baseline(rows) for sid, rows in rows_by_source.items()}

    marks = candidate_mark_times()
    time_baselines = candidate_time_baselines() if "candidate_marks" in contract else {}
    if "candidate_marks" in contract and "ephemerides" in contract:
        ephemerides = staged_ephemerides(stage_many("ephemerides"), arrow_ids)
    missing_object = getattr(store, "not_found", FileNotFoundError)
    generation_changed = getattr(store, "conflict", FileExistsError)
    activity = None
    try:
        # Resolve the canonical approval before touching any caller-provided KE file.
        from .calibration import plan

        frozen_plan = plan.read_plan(plan.PLAN_PATH)
        if not frozen_plan.approval or "ke_input_manifest" not in contract or "candidate_marks" not in contract:
            raise ke_inputs.KEUnavailable("PIN_MISSING", "Approved KE inputs or candidate marks are missing")
        manifest = stage_one("ke_input_manifest")
        _, ke_records = ke_inputs.approved_records(manifest, frozen=frozen_plan)
        app = ke_inputs.required_records(ke_records, (ke_inputs.APPLICATION,))[ke_inputs.APPLICATION]
        app_ref = f"{ke_inputs.inputs_bucket()}/{app['object']}#{app['generation']}"
        if "ke_application_gaia" not in contract:
            raise ke_inputs.KEUnavailable("PIN_MISSING", "Missing application GaiaSource generation")
        if contract["ke_application_gaia"] != app_ref:
            raise ke_inputs.KEUnavailable("PIN_MISMATCH", "Application GaiaSource generation differs from approved role")
        paths = {"inputs.json": manifest, ke_inputs.ROSTER: candidate_path}
        for name in (*ke_inputs.INTEGRATED, "campaign_exclusion.parquet"):
            if name in ke_records and name != ke_inputs.ROSTER:
                item = ke_records[name]
                ref = f"{ke_inputs.inputs_bucket()}/{item['object']}#{item['generation']}"
                paths[name] = store.download(store.pin(ref), work / name)
        for name, field in zip((*ke_inputs.RESULTS, ke_inputs.APPLICATION),
                               ("ke_record", "ke_summary", "ke_cases", "ke_application_gaia"), strict=True):
            if field not in contract:
                raise ke_inputs.KEUnavailable("PIN_MISSING", f"Missing KE receiving role {field}")
            paths[name] = stage_one(field)
        ke_ids = sorted(set(candidates["source_id"].tolist()) | set(admitted_nf))
        activity, chain = ke_inputs.application(paths, contract.get("ke_sha256"), ke_ids)
        ke_status = dict(status="CALIBRATED", chain=chain)
    except ke_inputs.KEUnavailable as exc:
        ke_status = exc.report()
    except generation_changed:
        ke_status = dict(status=config.NOT_CALIBRATED, reason="PIN_MISMATCH", detail="KE generation changed")
    except (OSError, missing_object):
        ke_status = dict(status=config.NOT_CALIBRATED, reason="PIN_MISSING", detail="KE staging is unavailable")
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        ke_status = dict(status=config.NOT_CALIBRATED, reason="SCHEMA_INVALID", detail=str(exc))
    receipt = dict(inputs=contract, bucket_dr4_inventory=frozen, dr4=dr4,
                   candidate_evidence_sha256=candidate_evidence,
                   research_tables_outside_inventory=outside_inventory,
                   dr4_inventory_complete=inventory_complete, dr4_vari_classifier_pruned=classifier_pruned,
                   simbad_vsx=dict(baseline_metadata, payload_pins=baseline_pins), external=external_meta,
                   candidate_rows=len(candidates), campaign_rows=len(campaign), source_rows=len(ids),
                   eb_rule=_eb_rule(activity, ke_status))
    if candidate_event_inputs:
        receipt["candidate_event_inputs"] = candidate_event_inputs
    if non_fixed_event_inputs:
        receipt["non_fixed_event_inputs"] = non_fixed_event_inputs
    if candidate_lightcurve_sha256 is not None:
        receipt["candidate_lightcurve_sha256"] = candidate_lightcurve_sha256
    summary = snapshots.json_bytes(receipt)
    digest = hashlib.sha256(summary).hexdigest()
    if "forward_count" not in all_hits:
        all_hits["forward_count"] = pd.Series(dtype="int64")
    all_hits["separation_arcsec"] = pd.to_numeric(all_hits["separation_arcsec"], errors="raise").astype(float)
    # atomic-publication: out
    with tempfile.TemporaryDirectory(prefix=".novelty-stage-", dir=out.parent) as stage:
        temporary_out = Path(stage) / "output"
        temporary_out.mkdir()
        for roster, label in ((candidates, "candidate_events"), (campaign, "campaign_events")):
            table = roster.merge(result, on="source_id", how="left", validate="many_to_one")
            if "candidate_marks" in contract and (label == "candidate_events" or admitted_nf):
                nf_mask = None if label == "candidate_events" else pd.Series(
                    [admitted_nf.get(sid) == eid for sid, eid in table[KEY].itertuples(index=False, name=None)],
                    index=table.index,
                )
                target = table if nf_mask is None else table.loc[nf_mask].copy()
                attached = attach_ephemeris(target, ephemerides, marks, ke_record=activity,
                                            time_baselines=time_baselines)
                if nf_mask is None:
                    table = attached
                else:
                    rest_part = table.loc[~nf_mask].copy()
                    for col in ("eb_prediction_status", "ke_unrestricted_status",
                                "ke_unrestricted_reason", "ke_unrestricted_depth_check"):
                        rest_part[col] = None
                    table = pd.concat([rest_part, attached], ignore_index=False).sort_index()
                table = table.drop(columns=["t_start", "t_end", *MEASURED_DEPTH_FIELDS])
            write(temporary_out / f"{label}.parquet", table, digest)
        write(temporary_out / "external_matches.parquet", all_hits.sort_values(
            ["source_id", "catalogue", "object_id", "type", "method"], ignore_index=True), digest)
        write(temporary_out / "dr3_neighbourhood.parquet", mapping.astype(
            {"source_id": "int64", "dr3_source_id": "int64", "probable_match": "bool", "usable": "bool",
             "dr4_probable_count": "int64", "dr3_probable_count": "int64", "angular_distance": "float64",
             "magnitude_difference": "float64", "proper_motion_propagation": "bool"}), digest)
        (temporary_out / "manifest.json").write_bytes(summary)
        temporary_out.rename(out)


def file_sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def ke_candidate_roster(path, *, sha256=None):
    return ke_inputs.candidate_roster(path, sha256, KE_CANDIDATE_COUNT)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["campaign-eb-controls"]:
        parser = argparse.ArgumentParser(description="Predict eclipses for all known campaign EBs from local staged inputs")
        parser.add_argument("--events", type=Path, required=True)
        parser.add_argument("--marks", type=Path, required=True)
        parser.add_argument("--measurements", type=Path, required=True)
        parser.add_argument("--gaia-sources", type=Path, required=True, help="Local GaiaSource mean G Parquet")
        parser.add_argument("--gaia-sources-sha256", required=True, help="SHA-256 pin for the GaiaSource input")
        parser.add_argument("--vari-eclipsing-binary", type=Path, action="append", required=True)
        parser.add_argument("--depth-exclude-roster", type=Path,
                            help="Compute depth only outside this full pinned candidate roster")
        parser.add_argument("--out", type=Path, required=True)
        parser.add_argument("--input-manifest", type=Path, help="Calibration plan's approved inputs.json")
        args = parser.parse_args(argv[1:])
        if args.out.exists():
            parser.error("Choose a fresh output path")
        paths = [args.events, args.marks, args.measurements, args.gaia_sources, *args.vari_eclipsing_binary]
        roster = args.depth_exclude_roster
        if roster is not None:
            paths.append(roster)
        if len({path.resolve() for path in paths}) != len(paths):
            parser.error("Provide distinct local input files")
        lineage = None
        if args.input_manifest is not None:
            try:
                if len(args.vari_eclipsing_binary) != 1:
                    raise ke_inputs.KEUnavailable("SCHEMA_INVALID", "Approved campaign KE uses one pinned EB extract")
                role_paths = dict(zip(ke_inputs.CAMPAIGN_INPUTS,
                                      (args.events, args.marks, args.measurements), strict=True))
                role_paths |= {ke_inputs.CONTROL: args.gaia_sources, ke_inputs.ROSTER: roster,
                               ke_inputs.EB: args.vari_eclipsing_binary[0]}
                lineage = ke_inputs.admit_ke(args.input_manifest, role_paths, "campaign").lineage()
            except ke_inputs.KEUnavailable as exc:
                parser.error(f"{exc.reason}: {exc}")
        role_pins = None if lineage is None else {path: lineage["roles"][name]["sha256"]
                                                  for name, path in role_paths.items()}
        if role_pins is not None and role_pins[args.gaia_sources] != args.gaia_sources_sha256:
            parser.error("PIN_MISMATCH: campaign GaiaSource digest differs from approved role")
        result = campaign_control_evidence(args.events, args.marks, args.measurements, args.vari_eclipsing_binary,
                                          gaia_sources=args.gaia_sources, gaia_sources_sha256=args.gaia_sources_sha256,
                                          depth_candidate_ids=ke_candidate_roster(
                                              roster, sha256=None if role_pins is None else role_pins[roster]
                                          ) if roster else None, role_pins=role_pins)
        provenance = [dict(file=path.name, sha256=file_sha256(path) if role_pins is None else role_pins[path])
                      for path in paths]
        metadata = {**result.schema.metadata, b"input_files": snapshots.json_bytes(provenance),
                    b"phase_limit": str(MAX_PHASE_UNCERTAINTY).encode(), b"scope": b"CAMPAIGN_EB_CONTROLS"}
        metadata[b"gaia_sources_sha256"] = args.gaia_sources_sha256.encode()
        if lineage is not None:
            metadata[b"ke_lineage"] = snapshots.json_bytes(lineage)
        else:
            metadata[b"ke_status"] = b"NOT_CALIBRATED:PIN_MISSING"
        if roster is not None:
            metadata[b"depth_candidate_roster_sha256"] = provenance[-1]["sha256"].encode()
        with args.out.open("xb") as stream:
            pq.write_table(result.replace_schema_metadata(metadata), stream, compression="zstd")
        return
    if argv[:1] == ["calibrate-ke"]:
        parser = argparse.ArgumentParser(description="Evaluate an alternate KE limit on labelled non-candidate cases")
        parser.add_argument("--cases", type=Path, required=True, help="Labelled single-scan phase controls")
        parser.add_argument("--gaia-sources", type=Path, required=True, help="Local GaiaSource mean G Parquet")
        parser.add_argument("--gaia-sources-sha256", required=True, help="SHA-256 pin for the GaiaSource input")
        parser.add_argument("--depth-controls", type=Path, help="Offline campaign-eb-controls output")
        parser.add_argument("--depth-controls-sha256", help="Independent receiving pin for campaign depth controls")
        parser.add_argument("--candidates", type=Path, help="Complete candidate exclusion roster")
        parser.add_argument("--input-manifest", type=Path, help="Calibration plan's approved inputs.json")
        parser.add_argument("--phase-limit", type=float, default=MAX_PHASE_UNCERTAINTY)
        parser.add_argument("--out", type=Path, required=True)
        args = parser.parse_args(argv[1:])
        try:
            ke_inputs.approved_records(args.input_manifest)
            local = ke_inputs.role_paths(args.input_manifest.parent, (*ke_inputs.INTEGRATED, *(
                ke_inputs.CAMPAIGN_INPUTS if args.depth_controls is not None else ())))
            local.update({ke_inputs.CONTROL: args.gaia_sources, ke_inputs.CASE_INPUT: args.cases})
            if args.candidates is not None:
                local[ke_inputs.ROSTER] = args.candidates
            ke_inputs.verify_pin(args.gaia_sources, args.gaia_sources_sha256)
            if args.depth_controls is not None:
                # The producer's G pin cannot be echoed back as the root of trust.
                ke_inputs.verify_pin(args.depth_controls, args.depth_controls_sha256)
                meta = pq.read_schema(args.depth_controls).metadata or {}
                source_pin = meta.get(b"gaia_sources_sha256")
                if source_pin is None:
                    raise ke_inputs.KEUnavailable("PIN_MISSING", "Legacy campaign depth controls lack a GaiaSource pin")
                if source_pin != args.gaia_sources_sha256.encode():
                    raise ke_inputs.KEUnavailable("PIN_MISMATCH", "Campaign and scoring GaiaSource pins differ")
            receipt = ke_inputs.standalone(args.input_manifest, local, phase_limit=args.phase_limit,
                                           depth_path=args.depth_controls, depth_sha=args.depth_controls_sha256)
            if args.depth_controls is not None:
                receipt["depth_prefilter_source_counts"] = json_object(meta[b"depth_prefilter_source_counts"])
        except ke_inputs.KEUnavailable as exc:
            receipt = exc.report()
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            receipt = ke_inputs.KEUnavailable("SCHEMA_INVALID", str(exc)).report()
        except OSError:
            receipt = ke_inputs.KEUnavailable("PIN_MISSING", "Unavailable standalone KE input").report()
        with args.out.open("xb") as stream:
            stream.write(snapshots.json_bytes(receipt))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--contract", type=Path, required=True, help="Local JSON of VM generation pins")
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.out.exists():
        parser.error("Choose a fresh output directory")
    args.work_dir = fetch_routed.workspace_base(args.work_dir, args.out)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.work_dir.mkdir(parents=True, exist_ok=True)
    from tools.backup_manifest import OutputMembers, staged_output

    members = OutputMembers(required=("candidate_events.parquet", "campaign_events.parquet",
                                      "external_matches.parquet", "dr3_neighbourhood.parquet", "manifest.json"))
    with (fetch_routed.private_workspace(args.out, prefix="novelty-", base=args.work_dir) as work,
          staged_output(args.out, members=members) as output):
        run(snapshots.Bucket(), json_object(args.contract.read_bytes()), Path(work), output)
