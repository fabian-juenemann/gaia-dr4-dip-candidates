"""Descriptive per-event dip features for a later cause-hint rule (job dipfeat1, owner DIPCAUSE = (a), 2026-12-10).

Feature layer only: no classification, no thresholds, no tier or test input. Every feature is computed on the same
event light-curve rows the tier path uses (events/lightcurve.parquet from cat1/events.py, or the EventEvidence
lightcurve of cat1/campaign57k.py) and calls the existing depth path (cat1.events.depth_values, weighted_depth) on
copies of those rows. A missing input gives an empty value with a reason, never 0 (AGENTS rule 16).
"""

if __name__ == "__main__":
    from cat1.dip_features import main

    raise SystemExit(main())

import argparse
from collections import defaultdict
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import config, events, tier_evidence


# Rule 28: Wang and Chen 2019 (ApJ 877, 116), Table 3 and Sect. 3.4, as quoted in 09_orchestrator/ctx_dip_cause_criteria.md
# C6 and confirmed by ctx_dipchk1_report.md C6: "AGBP/AGRP=1.700±0.007"; A_G/E(G_BP-G_RP) = "1.890±0.015" (Table 3).
# Literature reference values, not thresholds; the features report the distance from them in units of combined error.
WANG_CHEN_ABP_ARP = (1.700, 0.007)
WANG_CHEN_AG_EBPRP = (1.890, 0.015)
# Rule 28: Holl et al. 2023 (A&A 674, A25), Sect. 2, as quoted in ctx_dip_cause_criteria.md C25 and confirmed in
# ctx_dipchk1_report.md C25: "with a frequency of 5.8 cycles yr-1, which is about 63.0 d per cycle".
PRECESSION_PERIOD_D = 63.0
# Rule 28: Tzanidakis et al. 2025, Sect. III.4, as quoted in ctx_dipchk1_report.md M2: "we removed all dips that were
# within ±0.5 days from the identified overdensity". Used here only as the coincidence window of a count, no cut.
COINCIDENCE_HALF_WINDOW_D = 0.5
# Rule 28: Cody et al. 2014 (AJ 147, 82), Sect. 6.3 eq. 7 as quoted in ctx_dipchk1_report.md C1:
# "M=(<d10%>−dmed)/σd"; <d10%> is read as the mean of the data in the top and bottom 10 % (decile reading: inference,
# the decile sentence itself was not quoted by either note; re-check against the paper before release text).
# Computed on magnitudes so dips give M > 0 (Mas et al. 2025, Sect. 4.1: "When working in magnitudes, light curves with
# dipping behaviour have M≥0.25"; the 0.25 is not used here).
ASYMMETRY_DECILE = 0.10
# technical: the shortest light curve on which a decile, a median and an RMS are all defined with at least one point in
# each tail; below it M and skewness are empty with a reason. No source found for a minimum epoch count on Gaia for
# this use (Mas et al. 2025 Sect. 3.2 rejected fewer than 62 or 37 observations for their own sample); the later rule
# must set its own minimum on the reported n_lc_epochs.
MIN_LC_EPOCHS = 3
MAG_PER_LN = 2.5 / math.log(10.0)
# DR4 epoch flag columns that cat1/events.py already reads into the event light curve (events.LIGHT_FIELDS).
# Counts only (dipchk1 F5): no flag value is interpreted here.
FLAG_COLUMNS = ("phot_ccd_proc_flags", "transit_acq_flags", "transit_proc_flags", "xp_ccd_info_flags",
                "epoch_blended", "epoch_multipeak")

# Gaia source columns of step 1a (draft section 2). `ruwe` comes from esa/source.parquet (cat1/fetch_esa.py
# SOURCE_COLUMNS); the two ipd_* columns from the target's own row (source_id == target_source_id) of esa/field.parquet,
# the 45-arcsec gaia_source cone per target (cat1/fetch_esa.py SCHEMAS["field"]); duplicated_source is in neither copy
# and stays empty with a reason.
GAIA_SOURCE_COLUMNS = ("ruwe", "ipd_frac_multi_peak", "ipd_gof_harmonic_amplitude", "duplicated_source")
FIELD_COLUMNS = ("ipd_frac_multi_peak", "ipd_gof_harmonic_amplitude")
NO_READER = "not in a staged GaiaSource copy read by the repo (neither esa/source.parquet nor esa/field.parquet has it)"
# C* of Riello et al. 2021 (DC-G5) needs their Eq. 6 / Table 2 coefficients and Eq. 18; none is in the repo and none is
# typed from memory (task dipprod1 item 4), so C* and its sigma stay empty.
CSTAR_REASON = "Riello 2021 C* coefficients not sourced in the repo; C* not computed."
# technical: sources per checkpoint part of the producer. Bounds memory and the work lost on a crash; every part holds
# whole sources and the population columns are computed after all parts, so the value cannot change a result.
PART_SOURCES = 2000
PRODUCT_DIR = "dip_features"

I, F, S = pa.int64(), pa.float64(), pa.string()
TIME = f"days, {config.TIME_SCALE}"
FIELDS = [
    ("source_id", I, "none"), ("event_id", S, "none"),
    ("n_epochs_in_dip_g", I, "count"), ("n_epochs_in_dip_bp", I, "count"), ("n_epochs_in_dip_rp", I, "count"),
    *((f"{b}_depth", F, "fraction") for b in events.PHOT_BANDS),
    *((f"{b}_depth_error", F, "fraction") for b in events.PHOT_BANDS),
    ("depth_reason", S, "none"),
    *((f"{b}_extinction", F, "mag") for b in events.PHOT_BANDS),
    *((f"{b}_extinction_error", F, "mag") for b in events.PHOT_BANDS),
    ("abp_over_arp", F, "ratio"), ("abp_over_arp_error", F, "ratio"), ("abp_over_arp_z_wang_chen", F, "sigma"),
    ("arp_snr", F, "sigma"),
    ("ag_over_ebprp", F, "ratio"), ("ag_over_ebprp_error", F, "ratio"), ("ag_over_ebprp_z_wang_chen", F, "sigma"),
    ("ebprp_snr", F, "sigma"), ("colour_reason", S, "none"),
    ("t_first_in_dip", F, TIME), ("t_last_in_dip", F, TIME), ("duration_min_d", F, "d"),
    ("t_prev_baseline", F, TIME), ("t_next_baseline", F, TIME), ("duration_max_d", F, "d"),
    ("duration_reason", S, "none"),
    ("n_lc_epochs", I, "count"), ("asymmetry_m", F, "none"), ("skewness_g_mag", F, "none"), ("shape_reason", S, "none"),
    ("n_episodes", I, "count"), ("episode_depth_max_z", F, "sigma"), ("episode_reason", S, "none"),
    ("n_events_source", I, "count"), ("event_depth_max_z", F, "sigma"), ("events_reason", S, "none"),
    *((f"flag_{name}_nonzero", I, "count") for name in FLAG_COLUMNS),
    *((f"flag_{name}_null", I, "count") for name in FLAG_COLUMNS),
    ("n_test4_masked_in_dip", I, "count"), ("flags_reason", S, "none"),
    ("coincidence_counts", pa.list_(I), "count"), ("coincidence_max", I, "count"),
    ("coincidence_population", I, "count"), ("coincidence_reason", S, "none"),
    ("n_scans_in_dip", I, "count"), ("lc_time_baseline_d", F, "d"), ("lc_time_baseline_reason", S, "none"),
    ("n_epochs_colour_valid", I, "count"), ("delta_c", F, "mag"), ("delta_c_error", F, "mag"),
    ("z_grey", F, "sigma"), ("z_ISM", F, "sigma"), ("colour_z_reason", S, "none"),
    ("c_star", F, "none"), ("sigma_c_star", F, "none"), ("cstar_reason", S, "none"),
    ("n_out_of_dip_epochs", I, "count"), ("out_of_dip_excess_scatter", F, "ratio"), ("scatter_reason", S, "none"),
    ("ruwe", F, "none"), ("ipd_frac_multi_peak", I, "none"), ("ipd_gof_harmonic_amplitude", F, "none"),
    ("duplicated_source", pa.bool_(), "none"), ("gaia_source_reason", S, "none"),
]
SCHEMA = pa.schema([pa.field(name, dtype, metadata={"unit": unit}) for name, dtype, unit in FIELDS])


def _finite(value):
    return events.finite_value(None if value is None else float(value))


def _join(reasons):
    return " ".join(reasons) or None


def _in_dip(rows):
    """Marked rows with a valid G measurement, sorted by G time: the in-dip epochs."""
    return sorted((r for r in rows if r["marked"] and r["valid"]), key=lambda r: (r["g_time"], r["transit_id"]))


def depth_features(rows):
    """Event depths and per-transit depths from cat1.events.depth_values on copies of the event rows."""
    copies = [dict(r) for r in rows]
    masked = {r["transit_id"] for r in copies if r["valid"] and r.get("test4_mask_result") == config.FAILED}
    marked = [r for r in copies if r["marked"]]
    reasons = []
    result = events.depth_values(copies, marked, reasons, masked=masked)
    out = {}
    for band in events.PHOT_BANDS:
        out[f"{band}_depth"] = result[f"{band}_event_depth"]
        out[f"{band}_depth_error"] = result[f"{band}_event_depth_error"]
        key, err = f"{band}_depth", f"{band}_depth_error"
        used = [r for r in marked if r["transit_id"] not in masked and r[key] is not None and events.positive(r[err])]
        if band != "g":
            out[f"n_epochs_in_dip_{band}"] = len(used)
    out["n_epochs_in_dip_g"] = len(_in_dip(copies))
    if not marked:
        reasons.append("No marked transits in the event.")
    out["depth_reason"] = _join(reasons)
    return out, copies, masked


def extinction(depth, error):
    """Magnitude dimming 2.5 log10(f0/f) from a fractional depth 1 - f/f0, with first-order error."""
    if depth is None or not depth < 1.0:
        return None, None
    value = -MAG_PER_LN * math.log1p(-depth)
    sigma = MAG_PER_LN * error / (1.0 - depth) if events.positive(error) else None
    return value, sigma


def _ratio(num, num_err, den, den_err, reference, label, reasons):
    if None in (num, num_err, den, den_err):
        reasons.append(f"{label}: missing depth or depth error.")
        return None, None, None, None
    if den == 0.0:
        reasons.append(f"{label}: denominator is zero.")
        return None, None, None, None
    ratio = num / den
    rel = math.hypot(num_err / num, den_err / den) if num != 0.0 else None
    error = abs(ratio) * rel if rel is not None else None
    if error is None:
        reasons.append(f"{label}: numerator is zero, relative error undefined.")
    z = (ratio - reference[0]) / math.hypot(error, reference[1]) if error is not None else None
    return ratio, error, z, abs(den) / den_err if den_err > 0 else None


def colour_features(depths):
    out, reasons = {}, []
    ext = {}
    for band in events.PHOT_BANDS:
        value, sigma = extinction(depths[f"{band}_depth"], depths[f"{band}_depth_error"])
        if depths[f"{band}_depth"] is not None and value is None:
            reasons.append(f"{band}: depth >= 1, magnitude dimming undefined.")
        out[f"{band}_extinction"], out[f"{band}_extinction_error"] = value, sigma
        ext[band] = (value, sigma)
    (ag, sg), (abp, sbp), (arp, srp) = ext["g"], ext["bp"], ext["rp"]
    r, re, rz, rsnr = _ratio(abp, sbp, arp, srp, WANG_CHEN_ABP_ARP, "A_BP/A_RP", reasons)
    out.update(abp_over_arp=r, abp_over_arp_error=re, abp_over_arp_z_wang_chen=rz, arp_snr=rsnr)
    e = abp - arp if abp is not None and arp is not None else None
    se = math.hypot(sbp, srp) if sbp is not None and srp is not None else None
    s, sei, sz, ssnr = _ratio(ag, sg, e, se, WANG_CHEN_AG_EBPRP, "A_G/E(BP-RP)", reasons)
    out.update(ag_over_ebprp=s, ag_over_ebprp_error=sei, ag_over_ebprp_z_wang_chen=sz, ebprp_snr=ssnr)
    out["colour_reason"] = _join(reasons)
    return out


def duration_features(rows):
    dip = _in_dip(rows)
    out = dict.fromkeys(("t_first_in_dip", "t_last_in_dip", "duration_min_d", "t_prev_baseline", "t_next_baseline",
                         "duration_max_d"))
    if not dip:
        out["duration_reason"] = "No valid in-dip G epoch."
        return out
    first, last = dip[0]["g_time"], dip[-1]["g_time"]
    out.update(t_first_in_dip=first, t_last_in_dip=last, duration_min_d=last - first)
    base = [r["g_time"] for r in rows if r["baseline"] and r["g_time"] is not None]
    prev = max((t for t in base if t < first), default=None)
    nxt = min((t for t in base if t > last), default=None)
    out.update(t_prev_baseline=prev, t_next_baseline=nxt)
    reasons = []
    if prev is None:
        reasons.append("No baseline G epoch before the first in-dip epoch; upper duration bound open.")
    if nxt is None:
        reasons.append("No baseline G epoch after the last in-dip epoch; upper duration bound open.")
    out["duration_max_d"] = nxt - prev if prev is not None and nxt is not None else None
    out["duration_reason"] = _join(reasons)
    return out


def shape_features(rows):
    """Cody et al. 2014 flux asymmetry M and the skewness, both on G magnitudes of the whole valid light curve."""
    mags = np.array([-2.5 * math.log10(r["g_flux"]) for r in rows if r["valid"]], dtype=float)
    out = dict(n_lc_epochs=len(mags), asymmetry_m=None, skewness_g_mag=None, shape_reason=None)
    if len(mags) < MIN_LC_EPOCHS:
        out["shape_reason"] = f"{len(mags)} valid G epochs, need {MIN_LC_EPOCHS} for M and skewness."
        return out
    sigma = float(np.sqrt(np.mean((mags - mags.mean()) ** 2)))
    if not sigma > 0.0:
        out["shape_reason"] = "Light-curve RMS is zero; M and skewness undefined."
        return out
    lo, hi = np.quantile(mags, [ASYMMETRY_DECILE, 1.0 - ASYMMETRY_DECILE])
    tails = mags[(mags <= lo) | (mags >= hi)]
    out["asymmetry_m"] = float((tails.mean() - np.median(mags)) / sigma)
    out["skewness_g_mag"] = float(np.mean((mags - mags.mean()) ** 3) / sigma ** 3)
    return out


def scan_features(rows):
    """Scans among the in-dip G epochs with the tier path's own rotation grouping (cat1.tier_evidence.scan_indices,
    config.SCAN_GROUP_D) and the time span of the whole valid G light curve (T_base of step 1b)."""
    dip = _in_dip(rows)
    out = dict(n_scans_in_dip=max(tier_evidence.scan_indices([r["g_time"] for r in dip]), default=0))
    times = [r["g_time"] for r in rows if r["valid"]]
    if len(times) < 2:
        out.update(lc_time_baseline_d=None, lc_time_baseline_reason=f"{len(times)} valid G epoch(s); a span needs two.")
    else:
        out.update(lc_time_baseline_d=max(times) - min(times), lc_time_baseline_reason=None)
    return out


def colour_z_features(copies, masked):
    """DC-G1 inputs of the draft step 3 on the in-dip epochs with a G, BP and RP depth and positive errors.

    Weighted depth per band (events.weighted_depth) over exactly those epochs, magnitude dimming as in `extinction`,
    delta_c = A_BP - A_RP with BP and RP errors treated as independent (draft step 3: an assumption with no source),
    z_grey = delta_c / sigma, z_ISM = (delta_c - A_G / 1.890) / sqrt(sigma^2 + (A_G * 0.015 / 1.890^2)^2) as written in
    the draft (Wang and Chen 2019 Table 3 value and error; the draft's denominator carries no A_G error term).
    """
    used = [r for r in copies if r["marked"] and r["transit_id"] not in masked
            and all(r.get(f"{b}_depth") is not None and events.positive(r.get(f"{b}_depth_error"))
                    for b in events.PHOT_BANDS)]
    out = dict(n_epochs_colour_valid=len(used), delta_c=None, delta_c_error=None, z_grey=None, z_ISM=None,
               c_star=None, sigma_c_star=None, cstar_reason=CSTAR_REASON)
    if not used:
        out["colour_z_reason"] = "No in-dip epoch with G, BP and RP depths and positive errors."
        return out
    ext = {}
    for band in events.PHOT_BANDS:
        depth, error = events.weighted_depth([(r[f"{band}_depth"], r[f"{band}_depth_error"]) for r in used])
        ext[band] = extinction(depth, error)
    if any(v is None or e is None for v, e in ext.values()):
        out["colour_z_reason"] = "A band depth >= 1 on the colour epochs; magnitude dimming undefined."
        return out
    (ag, _), (abp, sbp), (arp, srp) = ext["g"], ext["bp"], ext["rp"]
    dc, sdc = abp - arp, math.hypot(sbp, srp)
    ref, ref_err = WANG_CHEN_AG_EBPRP
    out.update(delta_c=dc, delta_c_error=sdc, z_grey=dc / sdc,
               z_ISM=(dc - ag / ref) / math.sqrt(sdc ** 2 + (ag * ref_err / ref ** 2) ** 2), colour_z_reason=None)
    return out


def scatter_features(copies):
    """Out-of-dip excess scatter: MAD * 1.4826 of baseline G fluxes over their median renormalized G flux error.

    Out-of-dip epochs are the tier's baseline epochs (cat1/events.py c5 baseline state). Descriptive only, no cut.
    """
    base = [r for r in copies if r["baseline"] and r["valid"]]
    out = dict(n_out_of_dip_epochs=len(base), out_of_dip_excess_scatter=None, scatter_reason=None)
    if len(base) < config.MIN_BASELINE:
        out["scatter_reason"] = f"{len(base)} baseline G epochs, need {config.MIN_BASELINE}."
        return out
    errors = [r["g_flux_error_renormalized"] for r in base if events.positive(r.get("g_flux_error_renormalized"))]
    if not errors:
        out["scatter_reason"] = "No renormalized G flux error at the baseline epochs."
        return out
    flux = np.array([r["g_flux"] for r in base], dtype=float)
    mad = float(np.median(np.abs(flux - np.median(flux))))
    out["out_of_dip_excess_scatter"] = config.MAD_SCALE * mad / float(np.median(errors))
    return out


def gaia_source_features(source_id, sources, reason, field=None, field_reason="esa/field.parquet not read."):
    """Step 1a GaiaSource columns. sources: source_id -> row of esa/source.parquet, or None with `reason`;
    field: target source_id -> its own row of esa/field.parquet, or None with `field_reason`."""
    out = dict.fromkeys(GAIA_SOURCE_COLUMNS)
    reasons = []
    if sources is None:
        reasons.append(f"ruwe: {reason}")
    elif (row := sources.get(int(source_id))) is None:
        reasons.append("ruwe: source not in esa/source.parquet.")
    elif (value := _finite(row.get("ruwe"))) is None:
        reasons.append("ruwe: empty in esa/source.parquet.")
    else:
        out["ruwe"] = value
    own = None if field is None else field.get(int(source_id))
    for name in FIELD_COLUMNS:
        if field is None:
            reasons.append(f"{name}: {field_reason}")
        elif own is None:
            reasons.append(f"{name}: no own row (source_id == target_source_id) in esa/field.parquet.")
        elif own.get(name) is None or (value := _finite(own[name])) is None:
            reasons.append(f"{name}: empty in esa/field.parquet.")
        else:
            out[name] = int(value) if name == "ipd_frac_multi_peak" else value
    reasons.append(f"duplicated_source: {NO_READER}.")
    out["gaia_source_reason"] = _join(reasons)
    return out


def _max_pair_z(values):
    best = None
    for i, (a, sa) in enumerate(values):
        for b, sb in values[i + 1:]:
            z = abs(a - b) / math.hypot(sa, sb)
            best = z if best is None or z > best else best
    return best


def episode_features(copies, masked):
    """Episodes (cat1.events.episode_bounds) and the largest G depth difference between them in combined errors."""
    bounds = events.episode_bounds(copies)
    out = dict(n_episodes=len(bounds), episode_depth_max_z=None, episode_reason=None)
    if len(bounds) < 2:
        out["episode_reason"] = f"{len(bounds)} episode(s); depth consistency needs two."
        return out
    values, reasons = [], []
    for k, (lo, hi) in enumerate(bounds, 1):
        rows = [(r["g_depth"], r["g_depth_error"]) for r in copies
                if r["marked"] and r["g_time"] is not None and lo <= r["g_time"] <= hi and r["transit_id"] not in masked
                and r["g_depth"] is not None and events.positive(r["g_depth_error"])]
        depth, error = events.weighted_depth(rows)
        if depth is None:
            reasons.append(f"Episode {k}: no marked transit with a G depth and renormalized error.")
        else:
            values.append((depth, error))
    if reasons:
        out["episode_reason"] = _join(reasons)
        return out
    out["episode_depth_max_z"] = _max_pair_z(values)
    return out


def flag_features(rows, masked, present):
    dip = _in_dip(rows)
    out, reasons = {}, []
    for name in FLAG_COLUMNS:
        if name not in present:
            out[f"flag_{name}_nonzero"] = out[f"flag_{name}_null"] = None
            reasons.append(f"{name} not in the event light-curve input.")
            continue
        values = [r.get(name) for r in dip]
        out[f"flag_{name}_null"] = sum(v is None or (isinstance(v, list) and None in v) for v in values)
        out[f"flag_{name}_nonzero"] = sum(
            v is not None and (any(x for x in v if x is not None) if isinstance(v, list) else bool(v)) for v in values)
    out["n_test4_masked_in_dip"] = sum(r["transit_id"] in masked for r in dip)
    if not dip:
        reasons.append("No valid in-dip G epoch.")
        out.update({k: None for k in out})
    out["flags_reason"] = _join(reasons)
    return out


def precession_proximity(period_d):
    """Relative distance |P / 63.0 d - 1| of a known period from Gaia's ~63 d precession period (Holl et al. 2023)."""
    period = _finite(period_d)
    if period is None or period <= 0.0:
        return None, "No finite positive period."
    return abs(period / PRECESSION_PERIOD_D - 1.0), None


def coincidence_counts(epochs):
    """For each in-dip epoch, count other sources with an in-dip epoch within +-0.5 d (Tzanidakis III.4, M2).

    epochs: mapping source_id -> iterable of in-dip G times over all events of the source and the whole population.
    Returns source_id -> {time: count}. Each source's closed intervals [t - 0.5, t + 0.5] are merged, so a source adds at
    most one to a point; the count is then (#starts <= t) - (#ends < t) minus the own source. O(N log N).
    """
    starts, ends, per_source = [], [], {}
    for sid, times in epochs.items():
        ts = sorted(set(times))
        per_source[sid] = ts
        lo = hi = None
        for t in ts:
            a, b = t - COINCIDENCE_HALF_WINDOW_D, t + COINCIDENCE_HALF_WINDOW_D
            if hi is not None and a <= hi:
                hi = b
                continue
            if hi is not None:
                starts.append(lo)
                ends.append(hi)
            lo, hi = a, b
        if hi is not None:
            starts.append(lo)
            ends.append(hi)
    starts, ends = np.sort(np.array(starts, dtype=float)), np.sort(np.array(ends, dtype=float))
    result = {}
    for sid, ts in per_source.items():
        q = np.array(ts, dtype=float)
        n = np.searchsorted(starts, q, side="right") - np.searchsorted(ends, q, side="left") - 1
        result[sid] = dict(zip(ts, (int(x) for x in n)))
    return result


def event_features(rows, *, source_id, event_id=None):
    """Per-event features without the population features (n_events_source, coincidence)."""
    present = set().union(*(r.keys() for r in rows)) if rows else set()
    depths, copies, masked = depth_features(rows)
    out = dict(source_id=int(source_id), event_id=event_id, **depths)
    out.update(colour_features(depths))
    out.update(duration_features(copies))
    out.update(shape_features(copies))
    out.update(episode_features(copies, masked))
    out.update(flag_features(copies, masked, present))
    out.update(scan_features(copies))
    out.update(colour_z_features(copies, masked))
    out.update(scatter_features(copies))
    return out


def event_records(event_rows, sources=None, sources_reason="esa/source.parquet not read.", field=None,
                  field_reason="esa/field.parquet not read."):
    """Per-event records of event_rows (iterable of (source_id, event_id, rows)), with the in-dip G times kept in
    `_times` for the population step. sources: source_id -> esa/source row, or None (ruwe empty with sources_reason);
    field: target source_id -> own esa/field row, or None (ipd_* empty with field_reason)."""
    records = []
    for sid, eid, rows in event_rows:
        rec = event_features(rows, source_id=sid, event_id=eid)
        rec.update(gaia_source_features(sid, sources, sources_reason, field, field_reason))
        rec["_times"] = [r["g_time"] for r in _in_dip(rows)]
        records.append(rec)
    return records


def add_population(records):
    """Per-source (n_events_source, event_depth_max_z) and cross-source (coincidence) columns over all records."""
    epochs = defaultdict(list)
    for rec in records:
        epochs[rec["source_id"]].extend(rec["_times"])
    counts = coincidence_counts(epochs)
    population = len(epochs)
    by_source = defaultdict(list)
    for rec in records:
        by_source[rec["source_id"]].append(rec)
    for sid, recs in by_source.items():
        values = [(r["g_depth"], r["g_depth_error"]) for r in recs]
        for rec in recs:
            rec["n_events_source"] = len(recs)
            if len(recs) < 2:
                rec["event_depth_max_z"], rec["events_reason"] = None, "One event for the source; consistency needs two."
            elif any(d is None or not events.positive(e) for d, e in values):
                rec["event_depth_max_z"] = None
                rec["events_reason"] = "An event of the source lacks a G depth or its renormalized error."
            else:
                rec["event_depth_max_z"], rec["events_reason"] = _max_pair_z(values), None
    for rec in records:
        times = rec.pop("_times")
        rec["coincidence_population"] = population
        if not times:
            rec.update(coincidence_counts=None, coincidence_max=None, coincidence_reason="No valid in-dip G epoch.")
            continue
        c = [counts[rec["source_id"]][t] for t in times]
        rec.update(coincidence_counts=c, coincidence_max=max(c), coincidence_reason=None)
    records.sort(key=lambda r: (r["source_id"], r["event_id"] or ""))
    return records


def build_features(event_rows, sources=None, sources_reason="esa/source.parquet not read.", field=None,
                   field_reason="esa/field.parquet not read."):
    """event_rows: iterable of (source_id, event_id, rows). Adds per-source and cross-source features."""
    return add_population(event_records(event_rows, sources, sources_reason, field, field_reason))


def events_dir_rows(data):
    """Event rows of cat1/events.py output: one event per source in events/lightcurve.parquet."""
    table = pq.read_table(Path(data) / "events" / "lightcurve.parquet")
    grouped = defaultdict(list)
    for row in table.to_pylist():
        grouped[row["source_id"]].append(row)
    return [(sid, None, grouped[sid]) for sid in sorted(grouped)]


POPULATION_COLUMNS = ("n_events_source", "event_depth_max_z", "events_reason", "coincidence_counts", "coincidence_max",
                      "coincidence_population", "coincidence_reason")
PART_SCHEMA = pa.schema([f for f in SCHEMA if f.name not in POPULATION_COLUMNS] + [pa.field("_times", pa.list_(F))])
CODE_FILES = ("dip_features.py", "events.py", "tier_evidence.py", "config.py")


def _sha256(paths):
    digest = hashlib.sha256()
    for path in paths:
        digest.update(path.name.encode() + b"\0")
        with open(path, "rb") as stream:
            for block in iter(lambda: stream.read(1 << 20), b""):
                digest.update(block)
    return digest.hexdigest()


def _write_create_only(table, path):
    """Write to a private temporary name, then link to the final name; an existing final name is never replaced."""
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    pq.write_table(table, tmp, compression="zstd")
    try:
        os.link(tmp, path)
    finally:
        tmp.unlink()


def read_sources(data):
    """esa/source rows with ruwe keyed by source_id, or (None, reason) when the file or column is absent."""
    path = Path(data) / "esa" / "source.parquet"
    if not path.is_file():
        return None, "esa/source.parquet missing in the run."
    if "ruwe" not in pq.read_schema(path).names:
        return None, "esa/source.parquet has no ruwe column."
    rows = pq.read_table(path, columns=["source_id", "ruwe"]).to_pylist()
    return {int(r["source_id"]): r for r in rows}, None


def read_field(data):
    """Own rows (source_id == target_source_id) of esa/field.parquet keyed by source_id, or (None, reason) when the
    file or a needed column is absent. A target whose cone has no own row is simply absent from the mapping."""
    path = Path(data) / "esa" / "field.parquet"
    if not path.is_file():
        return None, "esa/field.parquet missing in the run."
    names = ("target_source_id", "source_id", *FIELD_COLUMNS)
    if absent := [n for n in names if n not in pq.read_schema(path).names]:
        return None, f"esa/field.parquet has no {', '.join(absent)} column."
    rows = pq.read_table(path, columns=list(names)).to_pylist()
    return {int(r["source_id"]): r for r in rows
            if r["source_id"] is not None and r["source_id"] == r["target_source_id"]}, None


def _non_missing(records):
    n = len(records)
    return {name: (sum(r[name] is not None for r in records), n) for name in SCHEMA.names}


def produce(data, part_sources=PART_SOURCES):
    """Pipeline step: write <data>/dip_features/features.parquet and summary.json for every source of
    events/lightcurve.parquet (the whole run list of the rebuild). Per-event parts are create-only checkpoints named by
    code and input SHA-256, so a rerun after a crash or preemption reuses finished parts. An existing product is reused
    only when its summary names the same code and inputs; otherwise the step stops (never overwritten)."""
    data = Path(data)
    wall, cpu = time.perf_counter(), time.process_time()
    lc = data / "events" / "lightcurve.parquet"
    if not lc.is_file():
        raise FileNotFoundError(f"{lc}: event light curves missing; dip features not produced.")
    src = data / "esa" / "source.parquet"
    fld = data / "esa" / "field.parquet"
    esa_inputs = [p for p in (src, fld) if p.is_file()]
    here = Path(__file__).resolve().parent
    code = _sha256([here / name for name in CODE_FILES])
    inputs = _sha256([lc, *esa_inputs])
    out = data / PRODUCT_DIR
    final, summary_path = out / "features.parquet", out / "summary.json"
    stamp = {b"code_sha256": code.encode(), b"input_sha256": inputs.encode()}
    if final.exists():
        meta = pq.read_schema(final).metadata or {}
        if any(meta.get(k) != v for k, v in stamp.items()):
            raise SystemExit(f"Refusing to overwrite {final}: existing product has other code or inputs.")
        if summary_path.is_file():
            return dict(json.loads(summary_path.read_text(encoding="utf-8")), reused=True)
    parts = out / "parts"
    parts.mkdir(parents=True, exist_ok=True)
    sids = sorted(set(pq.read_table(lc, columns=["source_id"]).column(0).to_pylist()))
    sources, sources_reason = read_sources(data)
    field, field_reason = read_field(data)
    chunks = [sids[k:k + part_sources] for k in range(0, len(sids), part_sources)]
    names, reused = [], 0
    for k, chunk in enumerate(chunks):
        path = parts / f"part-{k:05d}-{code[:12]}-{inputs[:12]}.parquet"
        names.append(path)
        if path.is_file():
            reused += 1
            continue
        grouped = defaultdict(list)
        for row in pq.read_table(lc, filters=[("source_id", "in", chunk)]).to_pylist():
            grouped[row["source_id"]].append(row)
        records = event_records([(sid, None, grouped[sid]) for sid in chunk], sources, sources_reason or "", field,
                                field_reason or "")
        _write_create_only(pa.Table.from_pylist(records, schema=PART_SCHEMA), path)
    if final.exists():  # Crash after the product and before its summary: same code and inputs, summary only.
        records = pq.read_table(final).to_pylist()
    else:
        records = add_population([r for path in names for r in pq.read_table(path).to_pylist()])
        _write_create_only(pa.Table.from_pylist(records, schema=SCHEMA.with_metadata(stamp)), final)
    summary = dict(
        product=f"{PRODUCT_DIR}/features.parquet", events=len(records), sources=len(sids), time_scale=config.TIME_SCALE,
        code_sha256=code, input_sha256=inputs, inputs=["events/lightcurve.parquet",
                                                       *(f"esa/{p.name}" for p in esa_inputs)],
        features_sha256=_sha256([final]), parts=len(chunks), parts_reused=reused, part_sources=part_sources,
        non_missing={k: list(v) for k, v in _non_missing(records).items()},
        wall_s=round(time.perf_counter() - wall, 3), cpu_s=round(time.process_time() - cpu, 3),
        peak_rss_mb=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1))
    with open(summary_path, "x", encoding="utf-8") as stream:
        json.dump(summary, stream, indent=1, sort_keys=True)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True, help="Directory holding events/lightcurve.parquet")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--out", type=Path, help="Local Parquet output path (created, never overwritten)")
    mode.add_argument("--produce", action="store_true",
                      help="Pipeline step: write <data>/dip_features/features.parquet with create-only checkpoints")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    if args.produce:
        summary = produce(args.data)
        print(json.dumps({k: v for k, v in summary.items() if k != "non_missing"}, sort_keys=True))
        return 0
    if args.out.exists():
        raise SystemExit(f"Refusing to overwrite {args.out}")
    wall, cpu = time.perf_counter(), time.process_time()
    inputs = events_dir_rows(args.data)
    sources, reason = read_sources(args.data)
    field, field_reason = read_field(args.data)
    records = build_features(inputs, sources, reason or "", field, field_reason or "")
    pq.write_table(pa.Table.from_pylist(records, schema=SCHEMA), args.out, compression="zstd")
    print(json.dumps(dict(events=len(records), epochs=sum(len(r) for _, _, r in inputs),
                          wall_s=round(time.perf_counter() - wall, 3), cpu_s=round(time.process_time() - cpu, 3),
                          peak_rss_mb=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)),
                     sort_keys=True))
