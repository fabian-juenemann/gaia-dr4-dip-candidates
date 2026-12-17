"""Inverted-flux control arm (FC2): mirror light curves, run offline tests/tiers, and summarize per arm."""

from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import replace
import json
import math
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import artefact_tests, config as cfg, e2e_mark, stats, tier_evidence, tiers
from .detector_replay import _int64, _source_id_set


# Rule 28: reporting scale factor 10,000 scored sources (fcheck_fable.md:123 "dip hits per 10,000";
# reviews/feasibility_report.md "per 10k"). Scaling convention for display, not a detection threshold.
RATE_PER = 10_000
MIRROR_FORMULA_ID = "log_flux_geometric_median_v1"
MIRROR_FORMULA_DOC = (
    "Mirror each light curve about its per-band geometric median in flux (unit: electron/s), "
    "equivalently reflection about the median in Pogson magnitude (unit: mag): "
    "for positive finite fluxes F_i > 0 in band b in {G, BP, RP} on the eligible transit set, "
    "M_b = exp(median_j(ln F_j)), F'_i = M_b * (M_b / F_i), and for finite published magnitudes "
    "m'_i = m_i - 2.5 * log10(F'_i / F_i) = 2 * m_med - m_i. "
    "Sign flip of a dip: a dip has F_i < M_b (delta_m = m_i - m_med > 0) and maps to a brightening "
    "F'_i > M_b (delta_m' = -delta_m < 0), while a brightening (F_i > M_b, delta_m < 0) maps to a "
    "dip (F'_i < M_b, delta_m' = -delta_m > 0) of identical magnitude amplitude. Reflection in "
    "log-flux/magnitude is an exact involution for odd and even transit counts, keeps F'_i > 0 "
    "strictly for arbitrarily large flares (F_i >= 2 * M_b) without any arbitrary flux floor, and "
    "agrees with additive reflection 2 * M_b - F_i to first order for small noise fluctuations. "
    "Rule 28: inverted-light-curve null controls follow Kepler DR25 (Thompson et al. 2018, ApJS 235, 38; "
    "Coughlin et al. 2016, ApJS 224, 12); no external source found for this exact Gaia DR4 log-flux "
    "geometric-median parameterization (checked 2026-12-08), chosen before running on tiles A0121, 9002, 73113."
)
OFFLINE_TEST2_REASON = "Offline replay lacks DZA epoch astrometry and scan angles for Test 2."
OFFLINE_TEST3_REASON = "Offline replay lacks SSO/Horizons moving-object data for Test 3."
OFFLINE_TEST4_REASON = "Offline replay lacks the frozen Test 4 comparison cohort and gap table."
OFFLINE_CALIBRATION_REASON = "Offline replay has no admitted calibration receipt."

EVENT_SCHEMA = pa.schema([
    ("treatment_arm", pa.string()), ("region", pa.string()), ("detector", pa.string()),
    ("source_id", pa.int64()), ("ordinal", pa.int64()), ("sign", pa.string()),
    ("mark_status", pa.string()), ("mark_basis", pa.string()), ("mark_reason", pa.string()),
    ("n_marked", pa.int64()), ("n_distinct_scans", pa.int64()), ("n_episodes", pa.int64()),
    ("recurrence", pa.string()), ("g_event_depth", pa.float64()), ("g_event_depth_error", pa.float64()),
    *(field for i in range(1, 7) for field in ((f"test{i}_result", pa.string()), (f"test{i}_reason", pa.string()))),
    ("candidate_class", pa.string()), ("class_reason", pa.string()), ("events_reason", pa.string()),
])


def _finite_float(value, *, name="value"):
    """Return a finite float, None when missing or non-finite, or raise ValueError on non-numeric objects."""
    if value is None:
        return None
    if isinstance(value, (bool, np.bool_)) or not isinstance(value, (int, float, np.integer, np.floating)):
        raise ValueError(f"Expected numeric value or None for {name}, got {type(value).__name__}")
    number = float(value)
    return number if math.isfinite(number) else None


def _positive_float(value, *, name="value"):
    number = _finite_float(value, name=name)
    return number if number is not None and number > 0.0 else None


def _optional_int(value, *, name="value"):
    if value is None:
        return None
    if isinstance(value, (bool, np.bool_)) or not isinstance(value, (int, np.integer)):
        raise ValueError(f"Expected integer or None for {name}, got {type(value).__name__}")
    return int(value)


def mirror_flux_array(flux):
    """Mirror positive finite fluxes (electron/s) about their geometric median M = exp(median(ln F)).

    Formula: F'_i = M * (M / F_i) for F_i > 0 finite; non-positive, NaN, or non-finite entries are
    preserved unchanged. Equivalent to m'_i = 2 * m_med - m_i in Pogson magnitude (mag), flipping
    every dip (F_i < M) to a brightening (F'_i > M) and every brightening to a dip while strictly
    preserving positivity and exact involution. See MIRROR_FORMULA_DOC for the Rule 28 record.
    """
    if flux is None:
        return None, None
    arr = np.asarray(flux)
    if arr.ndim != 1 or not np.issubdtype(arr.dtype, np.floating):
        raise ValueError("Expected a 1D floating-point flux array")
    f64 = arr.astype(np.float64, copy=False)
    valid = np.isfinite(f64) & (f64 > 0.0)
    if not np.any(valid):
        return arr.copy(), None
    med = float(math.exp(float(np.median(np.log(f64[valid])))))
    if not math.isfinite(med) or med <= 0.0:
        raise ValueError("Non-finite or non-positive geometric median flux")
    out = arr.copy()
    out[valid] = (med * (med / f64[valid])).astype(arr.dtype)
    return out, med


def _record_or_check_medians(store, sid, band_medians):
    validated = {}
    for band in ("g", "bp", "rp"):
        raw = band_medians.get(band)
        if raw is None:
            validated[band] = None
        else:
            val = _positive_float(raw, name=f"{band} mirror median")
            if val is None:
                raise ValueError(f"Invalid {band} mirror median for source {sid}")
            validated[band] = val
    if store is None:
        return
    prev = store.get(sid)
    if prev is None:
        store[sid] = validated
        return
    for band in ("g", "bp", "rp"):
        a = None if prev.get(band) is None else _positive_float(prev.get(band), name=f"cached {band} mirror median")
        if prev.get(band) is not None and a is None:
            raise ValueError(f"Invalid cached {band} mirror median for source {sid}")
        b = validated[band]
        if (a is None) != (b is None) or (a is not None and not math.isclose(a, b, rel_tol=1e-12, abs_tol=0.0)):
            raise ValueError(f"Inconsistent {band} mirror median between v1 and v2.1 for source {sid}")


def mirror_v1_clean_lc(lc, medians=None):
    """Mirror G, BP, RP fluxes on an eligible v1 CleanLightCurve without mutating inputs."""
    sid = _int64(lc.source_id, "v1 source_id", 1)
    g_m, g_med = mirror_flux_array(lc.flux)
    bp_m, bp_med = mirror_flux_array(lc.bp_flux)
    rp_m, rp_med = mirror_flux_array(lc.rp_flux)
    _record_or_check_medians(medians, sid, dict(g=g_med, bp=bp_med, rp=rp_med))
    return replace(lc, flux=g_m, bp_flux=bp_m, rp_flux=rp_m)


def mirror_v21_stars(stars, medians=None):
    """Mirror raw G, BP, RP fluxes on eligible v2.1 star dicts without mutating inputs."""
    out = []
    for star in stars:
        sid = _int64(star["source_id"], "v2.1 source_id", 1)
        g_m, g_med = mirror_flux_array(star.get("raw_g_flux"))
        bp_m, bp_med = mirror_flux_array(star.get("raw_bp_flux"))
        rp_m, rp_med = mirror_flux_array(star.get("raw_rp_flux"))
        _record_or_check_medians(medians, sid, dict(g=g_med, bp=bp_med, rp=rp_med))
        out.append(star | dict(raw_g_flux=g_m, raw_bp_flux=bp_m, raw_rp_flux=rp_m))
    return out


def mirror_epoch_photometry(phot, *, medians=None):
    """Mirror raw per-transit EpochPhotometry dict {tid: row} in G, BP, RP without mutating inputs.

    Uses the supplied per-band geometric medians (from the eligible detector curve) when provided,
    otherwise computes exp(median(ln F)) over positive finite fluxes per band. Applies the exact
    Pogson magnitude shift m'_i = m_i - 2.5 * log10(F'_i / F_i) when magnitude is finite and
    recomputes flux_over_error from unchanged flux_error when present.
    """
    if not isinstance(phot, Mapping):
        raise ValueError("Expected a transit-indexed raw photometry mapping")
    band_meds = {}
    for band in ("g", "bp", "rp"):
        supplied = None if medians is None else medians.get(band)
        if supplied is not None:
            med_val = _positive_float(supplied, name=f"{band} mirror median")
            if med_val is None:
                raise ValueError(f"Invalid supplied {band} mirror median")
            band_meds[band] = med_val
        else:
            vals = []
            for r in phot.values():
                f_pos = _positive_float(r.get(f"{band}_flux"), name=f"{band}_flux")
                if f_pos is not None:
                    vals.append(f_pos)
            band_meds[band] = float(math.exp(float(np.median(np.log(np.asarray(vals, dtype=np.float64)))))) if vals else None
    mirrored = {}
    for tid, row in phot.items():
        updated = dict(row)
        for band, med in band_meds.items():
            if med is None:
                continue
            f_key, m_key, e_key, snr_key = f"{band}_flux", f"{band}_mag", f"{band}_flux_error", f"{band}_flux_over_error"
            f_val = _positive_float(row.get(f_key), name=f_key)
            if f_val is None:
                continue
            f_new = med * (med / f_val)
            updated[f_key] = f_new
            mag_val = _finite_float(row.get(m_key), name=m_key)
            if mag_val is not None:
                updated[m_key] = mag_val - 2.5 * math.log10(f_new / f_val)
            if snr_key in row:
                err_val = _positive_float(row.get(e_key), name=e_key)
                updated[snr_key] = _finite_float(f_new / err_val, name=snr_key) if err_val is not None else None
        mirrored[tid] = updated
    return mirrored


class InvertedFluxOverlay:
    """Apply the identical per-source G/BP/RP median reflection across v1, v2.1, marks, and events."""

    def __init__(self):
        self.medians = {}

    def apply_v1(self, lc):
        return mirror_v1_clean_lc(lc, self.medians)

    def apply_v21(self, stars):
        return mirror_v21_stars(stars, self.medians)

    def mirror_curve_flux(self, source_id, curve):
        sid = _int64(source_id, "mark curve source_id", 1)
        med = self.medians.get(sid, {}).get("g")
        raw_vals = curve.get("g_transit_flux")
        if raw_vals is None:
            raise ValueError("Missing g_transit_flux in mark curve")
        raw_list = list(raw_vals)
        null_mask = [v is None for v in raw_list]
        for v in raw_list:
            if v is not None and (isinstance(v, (bool, np.bool_)) or not isinstance(v, (int, float, np.integer, np.floating))):
                raise ValueError(f"Expected numeric value or None in g_transit_flux, got {type(v).__name__}")
        arr = np.array([np.nan if v is None else float(v) for v in raw_list], dtype=np.float64)
        if med is None:
            mirrored, _ = mirror_flux_array(arr)
        else:
            med_val = _positive_float(med, name="g mirror median")
            if med_val is None:
                raise ValueError("Invalid cached g mirror median")
            valid = np.isfinite(arr) & (arr > 0.0)
            mirrored = arr.copy()
            mirrored[valid] = med_val * (med_val / arr[valid])
        out_list = [None if is_null else float(val) for is_null, val in zip(null_mask, mirrored.tolist(), strict=True)]
        return dict(curve, g_transit_flux=out_list)

    def mirror_photometry(self, source_id, phot):
        return mirror_epoch_photometry(phot, medians=self.medians.get(_int64(source_id, "photometry source_id", 1)))


def rate_per_10k(hits, scored):
    """Hits per 10,000 scored sources with two-sided 95% Wilson score interval via cat1.stats.wilson."""
    lo, hi = stats.wilson(hits, scored)
    if lo is None:
        return dict(hits=int(hits), scored=int(scored), rate_per_10k=None,
                    wilson95_lo_per_10k=None, wilson95_hi_per_10k=None)
    return dict(hits=int(hits), scored=int(scored), rate_per_10k=(hits / scored) * RATE_PER,
                wilson95_lo_per_10k=lo * RATE_PER, wilson95_hi_per_10k=hi * RATE_PER)


def _read_filtered_rows(paths, sids, wanted_cols):
    if not sids or not paths:
        return []
    ordered = sorted(_source_id_set(sids, name="filtered sids"))
    rows = []
    for path in paths:
        with pq.ParquetFile(path) as pf:
            avail = set(pf.schema_arrow.names)
            cols = [c for c in wanted_cols if c in avail]
            if "source_id" not in cols:
                raise ValueError(f"{path}: missing source_id column")
            col_idx = pf.schema_arrow.get_field_index("source_id")
            md = pf.metadata
            all_present = len(cols) == len(wanted_cols)
            for rg_i in range(md.num_row_groups):
                rg = md.row_group(rg_i)
                if rg.num_rows == 0:
                    continue
                st = rg.column(col_idx).statistics
                if st is not None and st.has_min_max and st.min <= st.max:
                    lo = bisect_left(ordered, st.min)
                    hi = bisect_right(ordered, st.max)
                    if lo >= hi:
                        continue
                    sub = ordered[lo:hi]
                else:
                    sub = ordered
                valset = pa.array(sub, type=pa.int64())
                for batch in pf.iter_batches(columns=cols, row_groups=[rg_i]):
                    matched = batch.filter(pc.is_in(batch.column("source_id"), value_set=valset, skip_nulls=True))
                    if matched.num_rows:
                        if all_present:
                            rows.extend(matched.to_pylist())
                        else:
                            rows.extend({c: row.get(c) for c in wanted_cols} for row in matched.to_pylist())
    return rows


def _load_region_inputs(raw_paths, sids):
    sids = _source_id_set(sids, name="evaluated sids")
    if not sids:
        return {}, {}, {}, {}
    ep_cols = (
        "source_id", "transit_id", "g_obs_time", "g_flux", "g_flux_error", "g_flux_over_error", "g_mag",
        "bp_obs_time", "bp_flux", "bp_flux_error", "bp_flux_over_error", "bp_mag",
        "rp_obs_time", "rp_flux", "rp_flux_error", "rp_flux_over_error", "rp_mag",
        "transit_acq_flags", "transit_proc_flags", "phot_ccd_proc_flags", "xp_ccd_info_flags",
    )
    gs_cols = (
        "source_id", "ra", "dec", "ref_epoch", "pmra", "pmdec", "parallax", "parallax_error",
        "ruwe", "phot_g_mean_mag", "phot_g_mean_flux", "phot_bp_mean_mag", "phot_rp_mean_mag", "bp_rp",
    )
    ss_cols = ("source_id", "phot_g_scanangle_sig24", "astro_scanangle_sig35", "phot_g_corr_ipd", "phot_g_corr_exf")
    ep_num_cols = (
        "g_obs_time", "g_flux", "g_flux_error", "g_flux_over_error", "g_mag",
        "bp_obs_time", "bp_flux", "bp_flux_error", "bp_flux_over_error", "bp_mag",
        "rp_obs_time", "rp_flux", "rp_flux_error", "rp_flux_over_error", "rp_mag",
    )
    by_sid_ep = defaultdict(list)
    for row in _read_filtered_rows(raw_paths.get("EpochPhotometry", ()), sids, ep_cols):
        tid = _optional_int(row["transit_id"], name="transit_id")
        if tid is not None and tid > 0:
            for col in ep_num_cols:
                _finite_float(row[col], name=col)
            by_sid_ep[int(row["source_id"])].append(row)
    phot_by_sid = {}
    for sid, ep_rows in by_sid_ep.items():
        ep_rows.sort(key=lambda r: (
            _finite_float(r["g_obs_time"], name="g_obs_time") is None,
            _finite_float(r["g_obs_time"], name="g_obs_time") or 0.0,
            int(r["transit_id"]),
        ))
        curve = {}
        for row in ep_rows:
            curve.setdefault(int(row["transit_id"]), row)
        phot_by_sid[sid] = curve
    gaia = {}
    for r in _read_filtered_rows(raw_paths.get("GaiaSource", ()), sids, gs_cols):
        for col in gs_cols[1:]:
            _finite_float(r[col], name=col)
        gaia[int(r["source_id"])] = r
    spurious = {}
    for r in _read_filtered_rows(raw_paths.get("SpuriousSignal", ()), sids, ss_cols):
        for col in ss_cols[1:]:
            _finite_float(r[col], name=col)
        spurious[int(r["source_id"])] = r
    proc = {int(r["source_id"]): _optional_int(r["phot_proc_flag"], name="phot_proc_flag")
            for r in _read_filtered_rows(raw_paths.get("AllSourcePhotometry", ()), sids, ("source_id", "phot_proc_flag"))}
    return phot_by_sid, gaia, spurious, proc


def _offline_test2(light, marked, target_g):
    """Run offline IPD checks via combine_neighbour; never pass without DZA astrometry/scan angles."""
    if not marked:
        return (cfg.NOT_TESTABLE, OFFLINE_TEST2_REASON), []
    baseline_ipd = artefact_tests.baseline_ipd_code(light)
    by_scan = defaultdict(list)
    for row in marked:
        by_scan[row["scan_index"]].append(row)
    scan_outcomes, scan_results, examples = [], [], {}
    for scan_index, transits in sorted(by_scan.items()):
        decisions = [artefact_tests.combine_neighbour((cfg.NOT_TESTABLE, OFFLINE_TEST2_REASON, {}), row, target_g, baseline_ipd)[:2]
                     for row in transits]
        s_status, s_reason = artefact_tests.scan_result(decisions)
        scan_results.append(s_status)
        examples.setdefault(s_status, s_reason)
        scan_outcomes.append(dict(
            source_id=int(transits[0]["source_id"]), scan_index=int(scan_index),
            neighbour_result=s_status, neighbour_reason=s_reason,
            moving_object_result=cfg.NOT_TESTABLE, time_cluster_result=cfg.NOT_TESTABLE,
            af_coherence_result=cfg.NOT_TESTABLE, option2_no_paired_astrometry=True, has_paired_astrometry=False,
        ))
    t2_status, t2_reason, _ = artefact_tests.combine_scans(scan_results, examples)
    return (t2_status, t2_reason), scan_outcomes


def evaluate_arm_events(region, arm, marks, raw_paths, *, overlay=None):
    """Run unchanged marking measurement, offline artefact tests, and tiers.classify for one arm."""
    arm_marks = [marks[key] for key in sorted(marks) if key[0] == arm and key[1] == region]
    if not arm_marks:
        return []
    phot_by_sid, gaia_by_sid, spurious_by_sid, proc_by_sid = _load_region_inputs(raw_paths, {r["source_id"] for r in arm_marks})
    out = []
    for mark in arm_marks:
        sid, detector = mark["source_id"], mark["detector"]
        raw_phot = phot_by_sid.get(sid, {})
        phot = ((overlay.mirror_photometry(sid, raw_phot) if overlay is not None else mirror_epoch_photometry(raw_phot))
                if arm == e2e_mark.INVERTED and raw_phot else raw_phot)
        gaia, spurious, proc_flag = gaia_by_sid.get(sid), spurious_by_sid.get(sid), proc_by_sid.get(sid)
        checked, light, marked, summary = e2e_mark.measure_event(
            mark, phot, origin="bucket", source=gaia, measured_angles=False, gaps=None)
        event_depth = _finite_float(summary["g_event_depth"], name="g_event_depth")
        event_depth_error = _finite_float(summary["g_event_depth_error"], name="g_event_depth_error")
        t1_res, t1_reason, _ = artefact_tests.angle_test(
            light, artefact_tests.scalar(event_depth), esa_row=spurious, target=gaia, phot_proc_flag=proc_flag)
        target_g = None if gaia is None else _finite_float(gaia.get("phot_g_mean_mag"), name="phot_g_mean_mag")
        (t2_res, t2_reason), scan_outcomes = _offline_test2(light, marked, target_g)
        t6_res, t6_reason, _ = artefact_tests.source_colour(
            light, artefact_tests.scalar(event_depth), phot_proc_flag=proc_flag)
        tests_by_num = {
            1: dict(result=t1_res, reason=t1_reason), 2: dict(result=t2_res, reason=t2_reason),
            3: dict(result=cfg.NOT_TESTABLE, reason=OFFLINE_TEST3_REASON),
            4: dict(result=cfg.NOT_TESTABLE, reason=OFFLINE_TEST4_REASON),
            5: dict(result=cfg.NOT_TESTABLE, reason=cfg.AF_INACTIVE_REASON),
            6: dict(result=t6_res, reason=t6_reason),
        }
        transits = [dict(source_id=int(r["source_id"]), transit_id=int(r["transit_id"]), marked=bool(r["marked"]),
                         valid=bool(r["valid"]), g_time=r["g_time"], g_flux=r["g_flux"], g_flux_error=r["g_flux_error"],
                         g_mag=r["g_mag"], in_window=bool(r["in_window"]), test4_mask_result=r["test4_mask_result"])
                    for r in light]
        ev = tier_evidence.evaluate_episode_evidence(dict(
            source_id=int(sid), transits=transits, scan_outcomes=scan_outcomes,
            mark_basis=summary["mark_basis"], provenance_verified=bool(checked["mark_status"] == e2e_mark.MARKED),
            phot_g_mean_mag=target_g, event_sign=checked["sign"], calibration_status=cfg.NOT_TESTABLE,
            uncertain_mark_candidates=list(summary["uncertain_mark_candidates"]), option2_no_paired_astrometry=True,
        ))
        det_src = "gcs_detector_v1" if detector == e2e_mark.V1 else "gcs_detector_v21"
        sign_res = tiers.resolve_event_sign(
            tiers.RawSignInputs(detector_sign=checked["sign"], detector_sign_source=det_src if checked["sign"] is not None else None,
                                legacy_note_sign=None, old_table=None, has_review_packet=False,
                                event_resolved=bool(checked["sign"] is not None)),
            clean_g_event_depth=ev.clean_g_event_depth,
        )
        decision = tiers.classify(
            sign_res, int(summary["n_distinct_scans"]), tests_by_num,
            g_event_depth=event_depth, recurrence=summary["recurrence"],
            episode_evidence=ev, photometry_coverage="COMPLETE" if phot else "UNKNOWN",
            window_admitted=bool(checked["mark_status"] == e2e_mark.MARKED),
        )
        out.append(dict(
            treatment_arm=arm, region=region, detector=detector, source_id=int(sid), ordinal=int(checked["ordinal"]),
            sign=checked["sign"], mark_status=checked["mark_status"], mark_basis=summary["mark_basis"],
            mark_reason=checked["mark_reason"], n_marked=int(summary["n_marked"]),
            n_distinct_scans=int(summary["n_distinct_scans"]), n_episodes=int(summary["n_episodes"]),
            recurrence=summary["recurrence"], g_event_depth=event_depth,
            g_event_depth_error=event_depth_error,
            **{f"test{i}_{k}": tests_by_num[i][k] for i in range(1, 7) for k in ("result", "reason")},
            candidate_class=decision.candidate_class, class_reason=decision.class_reason,
            events_reason=summary.get("events_reason"),
        ))
    return out


def _arm_summary(result, event_rows):
    v1, v21 = result["frozen_v1"], result["frozen_v21"]
    scored_v1, scored_v21 = int(v1["n_eligible"]), int(v21["n_eligible_scanned"])
    v1_hits, v1_clean_dips = int(v1["n_detected_all"]), int(v1["n_detected_clean_dips"])
    v21_pre, v21_vetoed, v21_acc = int(v21["n_pre_cluster_accepted"]), int(v21["n_vetoed_tile_epoch_cluster"]), int(v21["n_accepted_total"])
    v21_acc_dips = sum(1 for r in result["accepted"] if r.get("sign") == "dip")
    v21_acc_bright = sum(1 for r in result["accepted"] if r.get("sign") == "brightening")
    class_all = {cls: 0 for cls in cfg.CLASSES}
    class_by_det = {det: {cls: 0 for cls in cfg.CLASSES} for det in (e2e_mark.V1, e2e_mark.V21)}
    best_by_sid, test_counts = {}, {f"test{i}": Counter() for i in range(1, 7)}
    missing_depth_reasons = Counter()
    for row in event_rows:
        cls, sid = row["candidate_class"], row["source_id"]
        class_all[cls] += 1
        class_by_det[row["detector"]][cls] += 1
        if sid not in best_by_sid or cfg.CLASS_RANKS[cls] > cfg.CLASS_RANKS[best_by_sid[sid]]:
            best_by_sid[sid] = cls
        for i in range(1, 7):
            test_counts[f"test{i}"][row[f"test{i}_result"]] += 1
        if row["g_event_depth"] is None:
            reason = row.get("mark_reason") or row.get("events_reason") or row.get("test6_reason") or "Missing G event depth."
            missing_depth_reasons[reason] += 1
    class_distinct = {cls: 0 for cls in cfg.CLASSES}
    for cls in best_by_sid.values():
        class_distinct[cls] += 1
    return dict(
        sources_decoded=int(v1["n_decoded"]), sources_scored_v1=scored_v1, sources_scored_v21=scored_v21,
        v1_hits=v1_hits, v1_clean_non_clustered_dips=v1_clean_dips,
        v21_pre_cluster_hits=v21_pre, v21_cluster_vetoed=v21_vetoed, v21_accepted_hits=v21_acc,
        v21_accepted_dip_hits=v21_acc_dips, v21_accepted_brightening_hits=v21_acc_bright,
        evaluated_admitted_events=len(event_rows),
        missing_g_event_depth_events=sum(missing_depth_reasons.values()),
        missing_g_event_depth_reasons=dict(sorted(missing_depth_reasons.items())),
        rates_per_10k=dict(
            v1_hits=rate_per_10k(v1_hits, scored_v1),
            v1_clean_non_clustered_dips=rate_per_10k(v1_clean_dips, scored_v1),
            v21_pre_cluster_hits=rate_per_10k(v21_pre, scored_v21),
            v21_accepted_hits=rate_per_10k(v21_acc, scored_v21),
            v21_accepted_dip_hits=rate_per_10k(v21_acc_dips, scored_v21),
        ),
        class_counts_all_events=class_all, class_counts_by_detector=class_by_det,
        class_counts_distinct_sources=class_distinct,
        test_outcome_counts={k: dict(v) for k, v in test_counts.items()},
    )


def summarize_region(region, raw_paths, *, untouched, untouched_marks, inverted, inverted_marks, overlay=None):
    """Evaluate offline marking/tests/tiers on both arms and return (summary_dict, event_rows)."""
    real_events = evaluate_arm_events(region, e2e_mark.UNTOUCHED, untouched_marks, raw_paths)
    mirrored_events = evaluate_arm_events(region, e2e_mark.INVERTED, inverted_marks, raw_paths, overlay=overlay)
    summary = dict(
        version=1, region=region, mirror_formula_id=MIRROR_FORMULA_ID, mirror_formula=MIRROR_FORMULA_DOC,
        rate_scale=RATE_PER, wilson_confidence=stats.CONFIDENCE_LEVEL,
        offline_limitations=dict(
            test1b="NOT_TESTABLE offline: no K1 receipt or commanded/DZA scan angles.",
            test2=OFFLINE_TEST2_REASON, test3=OFFLINE_TEST3_REASON,
            test4=OFFLINE_TEST4_REASON, test5=cfg.AF_INACTIVE_REASON, calibration=OFFLINE_CALIBRATION_REASON,
        ),
        arms=dict(real=_arm_summary(untouched, real_events), mirrored=_arm_summary(inverted, mirrored_events)),
    )
    return summary, real_events + mirrored_events


def write_invflux_outputs(out_dir, summary, event_rows):
    """Write invflux_summary.json and invflux_events.parquet create-only under out_dir."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    summary_path, events_path = out_dir / "invflux_summary.json", out_dir / "invflux_events.parquet"
    with events_path.open("xb") as stream:
        pq.write_table(pa.Table.from_pylist(event_rows, schema=EVENT_SCHEMA), stream)
    with summary_path.open("xb") as stream:
        stream.write((json.dumps(summary, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8"))
    return summary_path, events_path
