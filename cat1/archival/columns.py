"""Column dictionary for the generated release schema documentation."""

from . import match, run, schema as s

GAIA_DAYS = f"days, {s.GAIA_TIME}"
KEY = {
    "source_id": ("int64", "Exact Gaia DR4 source ID"),
    "event_id": ("none", "Exact surviving event key"),
    "survey": ("none", "Independent survey name"),
}
SERIES = {
    "data_release": ("none", "Survey release"),
    "field_id": ("none", "Sector, field or equivalent observing campaign"),
    "instrument_band": ("none", "Instrument and passband"),
    "photometry_id": ("none", "Aperture or PSF extraction identity"),
}
ORIGIN = {
    "object_path": ("none", "Object path or URL"),
    "checksum": ("none", "Algorithm and lowercase hex digest, sha256: or md5:"),
    "retrieved_utc": ("UTC, microseconds", "Original retrieval or snapshot staging time"),
    "served_by": ("none", "bucket_copy, public_cloud_in_place or api_fallback"),
}
TABLES = (
    ("Archival event input", run.EVENTS, {
        "ra": ("deg", "Nullable GaiaSource catalogue-epoch ICRS right ascension"),
        "dec": ("deg", "Nullable GaiaSource catalogue-epoch ICRS declination"),
        "marked_times_gaia": (GAIA_DAYS, "Reconstructed marked G times, empty if no marks"),
        "depth": ("fraction", "Nullable positive amplitude of the Gaia event"),
        "duration_bounds_days": ("days", "Nullable lower and upper bounds on measured Gaia duration"),
        "duration_days": ("days", "Nullable measured Gaia event duration, not the span between marks"),
        "sign": ("none", "Nullable event sign, dip or brightening"),
    }),
    ("Archival coverage input", s.COVERAGE, {
        "start_gaia": (GAIA_DAYS, "Inclusive nominal window start, null for a checked footprint miss"),
        "end_gaia": (GAIA_DAYS, "Inclusive nominal window end, null for a checked footprint miss"),
        "bright_limit_mag": ("mag", "Nullable bright or saturation limit in the stated survey band"),
        "faint_limit_mag": ("mag", "Nullable faint sensitivity or selection limit in the stated survey band"),
        "target_mag": ("mag", "Nullable target brightness on the same magnitude system as these limits"),
        "comparison_scatter_fraction": ("fraction", "Optional relative-flux scatter floor from comparable stars"),
        "saturated": ("none", "True when any native exposure in the visit is flagged saturated, null if not supplied"),
        "photometry_id": ("none", "Window and noise apply only to this extraction, or to all if null"),
        "partial_inventory": ("bool", "True if lack of overlap does not establish a checked miss"),
        "contemporaneous": ("bool", "False for windows that contribute only to the any-time search"),
        "flux_deblended": ("bool", "True for a corrected extraction with bounded residual dilution, not a second fixed correction"),
        "requires_empirical_noise": ("bool", "True if a nondetection requires positive target and comparison scatter"),
        "magnitude_limits_are_proxies": ("bool", "True for a bright saturation proxy and faint null-only selection limit, with both boundary magnitudes outside the range"),
        "crowdsap": ("fraction", "Reported TESS share of the aperture flux attributed to the target, if supplied"),
    }),
    ("Normalized long light curves", s.LIGHT_CURVE, {
        "time": ("days", "Exposure midpoint relative to the explicit Julian day offset"),
        "time_offset_jd": ("Julian days", "Offset added to the stored time"),
        "time_scale": ("none", "Explicit scale and reference, BJD(TCB) or BJD(TDB)"),
        "mag": ("mag", "Magnitude, null when flux is supplied"),
        "flux": ("flux_unit", "Flux, null when magnitude is supplied"),
        "flux_unit": ("none", "Unit of flux and flux error, null for magnitudes, may be retained on a rejected exposure"),
        "error": ("same as measurement", "Positive finite standard error for accepted exposures, nullable otherwise"),
        "flags": ("uint64", "Source product quality bitfield"),
        "quality_mask": ("none", "True when accepted for measurement by the adapter"),
        "pixel_scale_arcsec": ("arcsec/pixel", "Nullable pixel scale"),
        "aperture_radius_arcsec": ("arcsec", "Nullable aperture or effective PSF screening radius"),
    }),
    ("Shard `results.parquet`", run.RESULTS, {
        "coverage_status": ("none", "COVERED_EVENT_TIME, NOT_COVERED or UNKNOWN"),
        "outcome": ("none", "Contemporaneous " + ", ".join(sorted(match.ARCHIVAL_OUTCOME_STATUSES))),
        "reason": ("none", "Diagnostic for the selected contemporaneous decision"),
        "match_blocked_by_rule": ("none", "True without approval and a matching KA pass for this survey, or outside the Q1 design"),
        "rule_version": ("none", "Rule version label"),
        "rule_sha256": ("none", "SHA-256 of exact canonical rule JSON"),
        "evidence_json": ("mixed", "Gaia inputs, windows, survey-wide series and contemporaneous trials. Q1-gated decisions retain "
                                       "unrestricted_outcome, unrestricted_reason, design_min_g and design_max_g"),
        "survey_outcome": ("none", ", ".join(sorted(match.SURVEY_OUTCOME_STATUSES))),
        "survey_reason": ("none", "Diagnostic for the independent survey-wide outcome"),
        "footprint_status": ("none", "IN_FOOTPRINT, NO_COVERAGE or UNKNOWN from the nominal inventory"),
        "total_epochs": ("count", "Delivered measurement rows including rejected exposures"),
        "accepted_epochs": ("count", "Rows accepted by the adapter, across all series and times"),
        "target_magnitude_status": ("none", "IN_RANGE, BRIGHTER_THAN_LIMIT, FAINTER_THAN_LIMIT, SATURATED, UNKNOWN or MIXED across windows"),
        "first_observed_gaia": (GAIA_DAYS, "First delivered exposure midpoint, null for no epochs"),
        "last_observed_gaia": (GAIA_DAYS, "Last delivered exposure midpoint, null for no epochs"),
        "observed_span_days": ("days", "Last minus first exposure, not continuous coverage"),
        "accepted_span_days": ("days", "Last minus first accepted exposure, null if no exposure was accepted"),
        "min_detectable_diluted_depth": ("fraction", "Best formal peak-depth floor of a sampled minimum-duration placement, not a coverage claim"),
        "survey_magnitude_ranges": ("list of windows", "Product, extraction and time identifiers, nullable same-band magnitude limits and status, native saturation, target brightness, comparison scatter and coverage scope flags"),
    }),
    ("Shard `provenance.parquet`", run.PROVENANCE, {
        "role": ("none", ("events, gaia_fields, gaia_fields_receipt, survey_coverage, normalized_curves, survey_measurements, "
                            "ZTF snapshot receipt, context, ztf_manifest, bulk_receipt, bulk_manifest, "
                            "bulk_diagnostics or bulk_native")),
        "photometry_rows": ("count", "Delivered rows sharing this origin, null for contextual assets"),
    }),
)


def column_document():
    lines = [*atlas_column_document(), "## Independent archival batch Parquet", "",
             "These are internal archival products, not release classifications. The result key is "
             "`source_id`, `event_id`, `survey`. Provenance rows refer back to that key. The coverage "
             "input uses an all-null window for a checked footprint miss. Selected series metadata in a "
             "result is null when no trial was evaluated.", ""]
    for label, schema, meanings in TABLES:
        columns = KEY | SERIES | ORIGIN | meanings
        lines += [f"### {label}", "", "| Column | Unit | Meaning |", "| --- | --- | --- |"]
        lines += [f"| `{name}` | {columns[name][0]} | {columns[name][1]} |" for name in schema.names]
        lines.append("")
    lines += [
        "Evidence includes nominal windows, baseline flux and error, empirical scatter, cadence and placement "
        "sensitivity, signed fractional peak depth and error, significance, center and duration bounds in days, "
        "duration and diluted depth ratios, and blend-screen flux fractions and radii in arcsec. "
        "Neighbour IDs embedded in JSON are decimal strings for guaranteed aperture members. Optional survey-wide "
        "period evidence includes status, the baseline and effective grid range (days), required samples and budget, "
        "box period and duration (days), power, clean cycle count, permutation count and seed (hex), and raw and "
        "star-adjusted permutation probabilities. The survey summary counts tested series and series and surveys "
        "in the correction family. See [the period search design](ARCHIVAL.md#period-search-design) for the "
        "catalogue-level correction.", "",
    ]
    return lines


def atlas_column_document():
    return """## ATLAS descriptive table

`atlas_tables/atlas_descriptive.parquet` has one row per source in the pinned Tier A ATLAS short list
(and, when supplied via `--not-sent`, one row per not-sent star, fixed or non-fixed, with `NOT_SENT` and
its exclusion reason from `NOT_SENT_REASONS` under owner decision ATT = (a)) and per native ATLAS band (`o`, `c`). It is separate from
the candidate classes and contains no verdict, tier change, or inference that a Gaia event was recovered.
It is an internal table.

| Column | Unit | Meaning |
| --- | --- | --- |
| `source_id` | decimal int64 | Gaia DR4 source ID from the pinned Tier A short list (resolved by the run's target ordinal) or from the pinned `not-sent.parquet` roster. |
| `atlas_band` | none | Native ATLAS filter, orange `o` or cyan `c`. |
| `atlas_status` | none | `COMPLETE` means the target receipt and derived products were verified locally. `FAILED` means only an ATLAS-reported task failure (`atlas_task_failed`) recorded in a validated terminal marker (`failed.json` and/or `cancelled-<task>.json`) alongside `submitted.json`, with the task ID and reason in `atlas_missing_reason`. `STRANDED` means either `submitted.json` is present without a completion receipt or terminal marker, or a valid `intent-NNN.json` lacks both `submitted.json` and a valid `intent-NNN.not_submitted.json` (an unresolved submission where a POST may have reached ATLAS), with the stranded task ID or unresolved intent named in `atlas_missing_reason`. `NOT_RUN` means no ATLAS run was supplied, `run.json` or a receipted product was absent, or the target was never submitted (including resolved `not_submitted` intents). `NOT_SENT` means the source was excluded before send (every not-sent star, fixed or non-fixed, with its reason from `NOT_SENT_REASONS`: `NOT_TIER_A`, `EXTERNAL_ROSTER_GO_REQUIRED`, `UNVERIFIED_NON_FIXED_SIGN`, `DR4_INCOMPLETE`, `DR4_EXPLANATION_UNRESOLVED`, or `DR4_EXPLANATION_PRESENT`) and all descriptive fields are null. |
| `atlas_footprint` | none | Adapter's interval-level `YES` when epochs were delivered, or `UNKNOWN` otherwise. This is not a geometric footprint map. |
| `atlas_sensitivity_state` | none | Adapter's descriptive input state, `NO_COVERAGE`, `INSUFFICIENT_SENSITIVITY` or `SENSITIVITY_INPUTS_PRESENT`. The last value does not assert detectability of any particular event. |
| `atlas_delivered_epochs` | count | Delivered rows in this native band within the requested MJD limits, before quality filtering. |
| `atlas_good_epochs` | count | In-range epochs accepted by the existing ATLAS adapter after its quality and duplicate checks. |
| `atlas_outside_requested_epochs` | count | Delivered rows in this band outside the requested MJD limits. |
| `atlas_span_days` | d | Last minus first usable barycentric time among delivered in-range epochs, in the Gaia time system. Null if no usable time was delivered. |
| `atlas_good_span_days` | d | Last minus first barycentric time among the quality-accepted in-range epochs, in the Gaia time system. Null if none passed. |
| `atlas_native_finite_flux_epochs` | count | Delivered in-range epochs in this band with finite native difference flux, before quality filtering. The denominator for the native median. |
| `atlas_native_median_diff_flux_ujy` | microjansky | Median signed native difference flux over the finite values in the preceding column. This is a raw descriptive summary, not a dip depth or normalized flux. |
| `atlas_missing_reason` | none | Why descriptive fields are null. On `NOT_RUN`, `FAILED`, `STRANDED` and `NOT_SENT` (reason from `NOT_SENT_REASONS`, for example `NOT_TIER_A` or `DR4_EXPLANATION_PRESENT`), all descriptive fields are null and this column names the cause (the task ID and ATLAS-reported failure reason `atlas_task_failed` on `FAILED`; the stranded task ID or unresolved submission intent on `STRANDED`; the exclusion reason on `NOT_SENT`). A verified empty `COMPLETE` product can report zero counts with null spans and a reason. |

""".splitlines()
