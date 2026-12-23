"""
M0 Two-Sided Multi-Transit Dipper & Brightening Detector + Source Diagnostics.

Searches each eligible Gaia G-band epoch light curve for localized flux drops
("dip") and brightenings ("brightening") spanning >= 2 distinct FoV transits,
using out-of-window robust baselines and a leave-one-out Stouffer score that
prevents single-transit glitches from triggering detections.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Literal

import numpy as np
from astropy.timeseries import LombScargle

from .config import DetectorConfig, is_dr4_spurious_signal
from .eligibility import CleanLightCurve
from .waves import estimate_cadence_two_hit_probability

EventSign = Literal["dip", "brightening"]


@dataclass
class DetectedEvent:
    sign: EventSign
    t_start: float
    t_end: float
    t_peak: float
    duration_days: float
    n_window_transits: int
    n_marked_transits: int
    n_distinct_transit_ids: int
    baseline_flux: float
    baseline_sigma_robust: float
    peak_rel_amp: float
    mean_rel_amp: float
    second_rel_amp: float
    peak_z: float
    second_z: float
    stouffer_all: float
    stouffer_loo: float
    score: float
    window_consistency: float
    marked_indices: list[int]
    marked_transit_ids: list[int]
    marked_times: list[float]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class DetectionOutput:
    source_id: int
    detected: bool
    max_score: float
    threshold: float
    events: list[DetectedEvent]
    best_candidate: DetectedEvent | None
    global_baseline_flux: float
    global_mad_sigma: float
    global_iqr_sigma: float
    median_formal_err: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": int(self.source_id),
            "detected": bool(self.detected),
            "max_score": float(self.max_score),
            "threshold": float(self.threshold),
            "n_events": len(self.events),
            "events": [e.to_dict() for e in self.events],
            "best_candidate": self.best_candidate.to_dict() if self.best_candidate else None,
            "global_baseline_flux": float(self.global_baseline_flux),
            "global_mad_sigma": float(self.global_mad_sigma),
            "global_iqr_sigma": float(self.global_iqr_sigma),
            "median_formal_err": float(self.median_formal_err),
        }


def _robust_location_scale(values: np.ndarray) -> tuple[float, float, float]:
    """Return (median, 1.4826*MAD, 0.7413*IQR)."""
    med = float(np.median(values))
    mad = float(1.4826 * np.median(np.abs(values - med)))
    q25, q75 = np.percentile(values, [25.0, 75.0])
    iqr = float(0.7413 * (q75 - q25))
    return med, mad, iqr


def _find_best_window(
    lc: CleanLightCurve,
    cfg: DetectorConfig,
    available_mask: np.ndarray,
) -> DetectedEvent | None:
    """Find highest-scoring two-sided localized multi-transit event among available transits."""
    times = lc.times
    flux = lc.flux
    ferr = lc.flux_err
    tids = lc.transit_id
    n_total = len(times)
    if n_total < cfg.min_baseline_points + cfg.min_event_transits:
        return None

    max_win_days = float(max(cfg.window_days))
    max_win_pts = max(cfg.min_event_transits, int(np.floor(cfg.max_event_transit_fraction * n_total)))
    avail_idx = np.where(available_mask)[0]
    if len(avail_idx) < cfg.min_event_transits:
        return None

    # Pre-screen candidate start/end pairs inside available transits with dt <= max_win_days
    best_event: DetectedEvent | None = None
    best_score = -1.0
    sqrt2 = float(np.sqrt(2.0))

    n_avail = len(avail_idx)
    for a_i in range(n_avail):
        i = int(avail_idx[a_i])
        t_i = times[i]
        for a_j in range(a_i + cfg.min_event_transits - 1, n_avail):
            j = int(avail_idx[a_j])
            dt = float(times[j] - t_i)
            if dt > max_win_days:
                break
            if dt < cfg.min_distinct_fov_sep_days:
                continue

            # All transits falling chronologically inside [i..j]
            # Astra P1 #6 fix: never allow a later window to straddle already-masked event transits!
            if not np.all(available_mask[i : j + 1]):
                break
            win_slice = slice(i, j + 1)
            n_win = j - i + 1
            if n_win > max_win_pts:
                break
            if n_total - n_win < cfg.min_baseline_points:
                break

            # Out-of-window baseline computed on all points outside [i..j]
            if cfg.use_out_of_window_baseline:
                if i == 0:
                    f_out = flux[j + 1 :]
                elif j == n_total - 1:
                    f_out = flux[:i]
                else:
                    f_out = np.concatenate([flux[:i], flux[j + 1 :]])
            else:
                f_out = flux

            base_f, mad_out, iqr_out = _robust_location_scale(f_out)
            if not np.isfinite(base_f) or base_f <= 0.0:
                continue
            sigma_bg = max(mad_out, iqr_out)
            f_win = flux[win_slice]
            e_win = ferr[win_slice]
            eff_sigma = np.maximum(np.maximum(e_win, sigma_bg), 1e-9 * base_f)

            # Evaluate both signs ("dip": flux < base_f, "brightening": flux > base_f)
            delta = base_f - f_win  # positive for dip, negative for brightening
            for sign_label, mult in (("dip", 1.0), ("brightening", -1.0)):
                signed_delta = mult * delta
                # Endpoints i and j must themselves contribute so windows stay tight!
                rel = signed_delta / base_f
                z = signed_delta / eff_sigma
                if rel[0] < cfg.min_transit_rel_amp or z[0] < cfg.min_transit_z:
                    continue
                if rel[-1] < cfg.min_transit_rel_amp or z[-1] < cfg.min_transit_z:
                    continue

                marked_local = (rel >= cfg.min_transit_rel_amp) & (z >= cfg.min_transit_z)
                n_marked = int(np.sum(marked_local))
                if n_marked < cfg.min_event_transits:
                    continue

                # Consistency across all transits inside the tight window [t_i, t_j]
                consistency = float(np.mean(signed_delta > 0.0))
                if consistency < cfg.min_window_consistency:
                    continue

                marked_rel = rel[marked_local]
                mean_rel = float(np.mean(marked_rel))
                if mean_rel < cfg.min_event_rel_amp:
                    continue

                marked_z = z[marked_local]
                z_order = np.argsort(marked_z)[::-1]
                second_z = float(marked_z[z_order[1]])
                if second_z < cfg.min_second_transit_z:
                    continue

                rel_order = np.argsort(marked_rel)[::-1]
                second_rel = float(marked_rel[rel_order[1]])
                if second_rel < cfg.min_second_transit_rel_amp:
                    continue

                marked_global_idx = i + np.where(marked_local)[0]
                marked_tids = tids[marked_global_idx]
                n_distinct_tids = int(len(np.unique(marked_tids)))
                if n_distinct_tids < cfg.min_event_transits:
                    continue

                marked_times = times[marked_global_idx]
                if float(marked_times[-1] - marked_times[0]) < cfg.min_distinct_fov_sep_days:
                    continue

                # Leave-one-out capped Stouffer score (immune to single-transit glitches)
                z_cap = np.minimum(marked_z, cfg.per_transit_z_cap)
                sum_z = float(np.sum(z_cap))
                max_z_cap = float(np.max(z_cap))
                stouffer_all = sum_z / float(np.sqrt(n_marked))
                stouffer_loo = (sum_z - max_z_cap) / float(np.sqrt(n_marked - 1))
                score = min(stouffer_all, sqrt2 * stouffer_loo)

                if score > best_score:
                    best_score = score
                    peak_pos = int(np.argmax(marked_z))
                    best_event = DetectedEvent(
                        sign=sign_label,
                        t_start=float(marked_times[0]),
                        t_end=float(marked_times[-1]),
                        t_peak=float(marked_times[peak_pos]),
                        duration_days=float(marked_times[-1] - marked_times[0]),
                        n_window_transits=int(n_win),
                        n_marked_transits=int(n_marked),
                        n_distinct_transit_ids=int(n_distinct_tids),
                        baseline_flux=float(base_f),
                        baseline_sigma_robust=float(sigma_bg),
                        peak_rel_amp=float(np.max(marked_rel)),
                        mean_rel_amp=float(mean_rel),
                        second_rel_amp=float(second_rel),
                        peak_z=float(np.max(marked_z)),
                        second_z=float(second_z),
                        stouffer_all=float(stouffer_all),
                        stouffer_loo=float(stouffer_loo),
                        score=float(score),
                        window_consistency=float(consistency),
                        marked_indices=[int(x) for x in marked_global_idx.tolist()],
                        marked_transit_ids=[int(x) for x in marked_tids.tolist()],
                        marked_times=[float(x) for x in marked_times.tolist()],
                    )

    return best_event


def detect_events(
    lc: CleanLightCurve,
    cfg: DetectorConfig = DetectorConfig(),
) -> DetectionOutput:
    """
    Run M0 two-sided multi-transit detection on a CleanLightCurve.
    Extracts all non-overlapping events above `cfg.score_threshold`, and also
    records the highest-scoring candidate (even if below threshold) for calibration.
    """
    g_base, g_mad, g_iqr = _robust_location_scale(lc.flux)
    med_err = float(np.median(lc.flux_err))

    available = np.ones(len(lc.times), dtype=bool)
    first_best = _find_best_window(lc, cfg, available)
    if first_best is None:
        return DetectionOutput(
            source_id=lc.source_id,
            detected=False,
            max_score=0.0,
            threshold=float(cfg.score_threshold),
            events=[],
            best_candidate=None,
            global_baseline_flux=g_base,
            global_mad_sigma=g_mad,
            global_iqr_sigma=g_iqr,
            median_formal_err=med_err,
        )

    events: list[DetectedEvent] = []
    curr = first_best
    while curr is not None and curr.score >= cfg.score_threshold:
        events.append(curr)
        # Mask the window span of the accepted event before looking for additional events
        lo_idx = min(curr.marked_indices)
        hi_idx = max(curr.marked_indices)
        available[lo_idx : hi_idx + 1] = False
        if int(np.sum(available)) < cfg.min_event_transits:
            break
        curr = _find_best_window(lc, cfg, available)

    return DetectionOutput(
        source_id=lc.source_id,
        detected=len(events) > 0,
        max_score=float(first_best.score),
        threshold=float(cfg.score_threshold),
        events=events,
        best_candidate=first_best,
        global_baseline_flux=g_base,
        global_mad_sigma=g_mad,
        global_iqr_sigma=g_iqr,
        median_formal_err=med_err,
    )


def _try_finite_float(val: Any) -> float | None:
    if val is None or val is np.ma.masked:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if np.isfinite(f) else None


def _try_strict_bool(val: Any) -> bool | None:
    """Parse optional boolean safely: returns None for None/masked/NaN/Inf/unparseable (NEVER bool(NaN)==True!)."""
    if val is None or np.ma.is_masked(val):
        return None
    if isinstance(val, (bool, np.bool_)):
        return bool(val)
    if isinstance(val, (float, np.floating)):
        if not np.isfinite(float(val)):
            return None
        return bool(float(val) != 0.0)
    if isinstance(val, (int, np.integer)):
        return bool(int(val) != 0)
    if isinstance(val, str):
        s = val.strip().lower()
        if s in ("true", "t", "1", "yes", "y"):
            return True
        if s in ("false", "f", "0", "no", "n"):
            return False
        return None
    return None


def classify_catalog_blend_flag(metadata: dict[str, Any] | None) -> dict[str, Any]:
    """
    Pre-defined Gaia astrometry/IPD blend & scan-angle artifact flag (GOAL.md & Astra P1 #5).
    Works identically on Gaia DR3 and Gaia DR4 `gaia_source` columns:
      - 'auffällig': ipd_frac_multi_peak > 2 OR ipd_gof_harmonic_amplitude >= 0.10 OR ruwe >= 1.4 OR ruwe missing/NaN
      - 'unauffällig': all three fields finite and within clean bounds
      - 'unbekannt': IPD fields missing/unavailable
    """
    meta = metadata or {}
    ipd_m = _try_finite_float(meta.get("ipd_frac_multi_peak"))
    ipd_a = _try_finite_float(meta.get("ipd_gof_harmonic_amplitude"))
    ruwe = _try_finite_float(meta.get("ruwe"))

    has_ipd_m = ipd_m is not None
    has_ipd_a = ipd_a is not None
    has_ruwe = ruwe is not None

    reasons: list[str] = []
    if has_ipd_m and ipd_m > 2.0:
        reasons.append(f"ipd_frac_multi_peak={ipd_m:.1f}>2")
    if has_ipd_a and ipd_a >= 0.10:
        reasons.append(f"ipd_gof_harmonic_amplitude={ipd_a:.3f}>=0.10")
    if has_ruwe and ruwe >= 1.4:
        reasons.append(f"ruwe={ruwe:.3f}>=1.4")
    elif not has_ruwe and (has_ipd_m or has_ipd_a):
        # Missing RUWE in Gaia for bright/moderate stars typically indicates failed 5-param astrometry (blend/binary)
        reasons.append("ruwe=NaN")

    if reasons:
        return {"status": "auffällig", "reasons": reasons}
    if not (has_ipd_m and has_ipd_a and has_ruwe):
        return {"status": "unbekannt", "reasons": ["missing_ipd_or_ruwe_columns"]}
    return {"status": "unauffällig", "reasons": []}


def compute_source_diagnostics(
    lc: CleanLightCurve,
    det: DetectionOutput,
    metadata: dict[str, Any] | None = None,
    release: str = "DR3",
) -> dict[str, Any]:
    """
    Compute the 6 mandatory finding fields required by GOAL.md Section 5.
    Missing auxiliary information is explicitly marked 'unbekannt' and never blocks output.
    """
    meta = metadata or {}
    t = lc.times
    dt = np.diff(t) if len(t) > 1 else np.array([], dtype=np.float64)
    # Cadence clusters separated by > 2 days
    n_clusters = int(1 + np.sum(dt > 2.0)) if len(t) > 0 else 0
    max_gap_days = float(np.max(dt)) if len(dt) > 0 else 0.0
    baseline_days = float(t[-1] - t[0]) if len(t) > 1 else 0.0

    # 1. Sampling
    sampling = {
        "source": f"Gaia {release} epoch_photometry (g_transit_time, transit_id)",
        "n_raw_transits": int(lc.n_raw_transits),
        "n_used_transits": int(lc.n_used_transits),
        "n_distinct_transit_ids": int(len(np.unique(lc.transit_id))),
        "baseline_days": baseline_days,
        "n_visit_clusters_gt2d": n_clusters,
        "max_gap_days": max_gap_days,
        "median_g_n_obs": float(np.median(lc.g_n_obs)) if len(lc.g_n_obs) else None,
        "cadence_two_hit_probability": estimate_cadence_two_hit_probability(t),
    }

    # 2. Baseline & noise
    robust_sigma = max(det.global_mad_sigma, det.global_iqr_sigma)
    scatter_ratio: float | None = (
        float(robust_sigma / det.median_formal_err) if det.median_formal_err > 0 else None
    )
    baseline_noise = {
        "source": f"Gaia {release} epoch_photometry (g_transit_flux, g_transit_flux_error)",
        "global_baseline_flux_e_s": float(det.global_baseline_flux),
        "global_mad_sigma_e_s": float(det.global_mad_sigma),
        "global_iqr_sigma_e_s": float(det.global_iqr_sigma),
        "median_formal_err_e_s": float(det.median_formal_err),
        "robust_scatter_over_formal_err": scatter_ratio,
        "rel_robust_scatter": float(robust_sigma / det.global_baseline_flux) if det.global_baseline_flux > 0 else None,
    }

    # 3. Quality flags & spurious signals table (DR4 `spurious_signal` + DR3 `vari_spurious_signals`)
    g_sig24 = _try_finite_float(meta.get("phot_g_scanangle_sig24"))
    a_sig35 = _try_finite_float(meta.get("astro_scanangle_sig35"))
    dr4_checked_val = _try_strict_bool(meta.get("spurious_signal_checked"))
    if dr4_checked_val is None:
        dr4_checked_val = _try_strict_bool(meta.get("spurious_signal_queried"))
    in_dr4_spurious = _try_strict_bool(meta.get("in_spurious_signal"))
    has_dr4_spurious_meta = (
        (dr4_checked_val is not None)
        or (g_sig24 is not None)
        or (a_sig35 is not None)
        or (in_dr4_spurious is not None)
    )

    spurious_ampl = _try_finite_float(meta.get("scan_angle_model_ampl_g_fov"))
    spurious_sig = _try_finite_float(meta.get("scan_angle_model_ampl_sig_g_fov"))
    spurious_ipd_corr = _try_finite_float(meta.get("spearman_corr_ipd_g_fov"))
    in_spurious = _try_strict_bool(meta.get("in_vari_spurious_signals"))

    if has_dr4_spurious_meta and (str(release).strip().upper() == "DR4" or in_spurious is None):
        spurious_checked = (
            dr4_checked_val
            if dr4_checked_val is not None
            else ((g_sig24 is not None) or (in_dr4_spurious is not None))
        )
        in_tbl_dr4 = in_dr4_spurious if in_dr4_spurious is not None else (g_sig24 is not None)
        spurious_status: Any = {
            "source": "Gaia DR4 spurious_signal",
            "spurious_signal_checked": spurious_checked,
            "spurious_signal_queried": spurious_checked,
            "in_table": in_tbl_dr4,
            "phot_g_scanangle_sig24": g_sig24,
            "astro_scanangle_sig35": a_sig35,
            "flagged_spurious": bool(is_dr4_spurious_signal(g_sig24, a_sig35)),
        }
    elif in_spurious is not None:
        spurious_status = {
            "source": f"Gaia {release} vari_spurious_signals",
            "in_table": bool(in_spurious),
            "scan_angle_model_ampl_g_fov_mag": spurious_ampl if spurious_ampl is not None else "unbekannt",
            "scan_angle_model_ampl_sig_g_fov": spurious_sig if spurious_sig is not None else "unbekannt",
            "spearman_corr_ipd_g_fov": spurious_ipd_corr if spurious_ipd_corr is not None else "unbekannt",
        }
    else:
        spurious_status = "unbekannt (vari_spurious_signals nicht gejoint)"

    dr4_comp_keys = (
        "in_vari_summary",
        "in_vari_classifier_result",
        "in_vari_classifier_feature",
        "in_vari_yso",
        "in_vari_flaring_star",
        "in_nss_vim_fl",
        "in_gaia_source_environment",
        "in_vari_eclipsing_binary",
        "in_vari_planetary_transit",
        "in_vari_unsupervised",
        "in_all_source_photometry",
        "in_gaia_exoplanet_candidates",
        "in_nss_two_body_orbit",
        "unreliable_g",
    )
    dr4_comparison_tables: dict[str, Any] = {}
    for ck in dr4_comp_keys:
        if ck in meta and meta.get(ck) is not None:
            v = meta.get(ck)
            if isinstance(v, (float, np.floating)) and not np.isfinite(float(v)):
                continue
            if isinstance(v, (bool, np.bool_)):
                dr4_comparison_tables[ck] = bool(v)
            elif isinstance(v, (int, float, np.integer, np.floating)):
                dr4_comparison_tables[ck] = bool(float(v) != 0.0)
            elif isinstance(v, (bytes, bytearray)):
                dr4_comparison_tables[ck] = v.decode("utf-8", errors="ignore").strip().lower() in ("true", "t", "1", "yes", "y")
            elif isinstance(v, str):
                s_low = v.strip().lower()
                if s_low in ("", "nan", "none", "null"):
                    continue
                dr4_comparison_tables[ck] = s_low in ("true", "t", "1", "yes", "y")
            else:
                dr4_comparison_tables[ck] = bool(v)
    for sk in ("classifier_best_class_name", "phot_variable_flag", "phot_variable_best_class", "phot_proc_flag", "selection_channel", "wave_arm"):
        if sk in meta and meta.get(sk) is not None and str(meta.get(sk)).strip() and str(meta.get(sk)).strip().lower() != "nan":
            dr4_comparison_tables[sk] = str(meta.get(sk)).strip()
    for fk in ("classifier_best_class_prob", "phot_variable_score"):
        fv = _try_finite_float(meta.get(fk))
        if fv is not None:
            dr4_comparison_tables[fk] = fv

    quality_flags: dict[str, Any] = {
        "source": f"Gaia {release} epoch_photometry flags + {'spurious_signal' if str(release).upper() == 'DR4' else 'vari_spurious_signals'}",
        "n_used_transits": int(lc.n_used_transits),
        "n_rejected_nonfinite": int(lc.n_rejected_nonfinite),
        "n_rejected_var_g_flag": int(lc.n_rejected_var_g_flag),
        "n_rejected_low_n_obs": int(lc.n_rejected_low_n_obs),
        "n_rejected_rel_err": int(lc.n_rejected_rel_err),
        "n_rejected_duplicate_tid": int(lc.n_rejected_duplicate_tid),
        "n_photometry_flag_noisy_data": int(lc.n_noisy_flag_total),
        "vari_spurious_signals": spurious_status,
    }
    if dr4_comparison_tables:
        quality_flags["dr4_comparison_tables"] = dr4_comparison_tables

    # 4. Color behavior (BP / RP co-movement during primary event)
    primary = det.events[0] if det.events else det.best_candidate
    color_behavior: dict[str, Any] = {
        "source": f"Gaia {release} epoch_photometry (bp_flux, rp_flux)",
        "status": "unbekannt",
    }
    if primary is not None and lc.bp_flux is not None and lc.rp_flux is not None:
        ev_mask = np.zeros(len(lc.times), dtype=bool)
        ev_mask[primary.marked_indices] = True
        bp_ev = lc.bp_flux[ev_mask]
        bp_out = lc.bp_flux[~ev_mask]
        rp_ev = lc.rp_flux[ev_mask]
        rp_out = lc.rp_flux[~ev_mask]
        bp_ev_ok = bp_ev[np.isfinite(bp_ev) & (bp_ev > 0)]
        bp_out_ok = bp_out[np.isfinite(bp_out) & (bp_out > 0)]
        rp_ev_ok = rp_ev[np.isfinite(rp_ev) & (rp_ev > 0)]
        rp_out_ok = rp_out[np.isfinite(rp_out) & (rp_out > 0)]
        if len(bp_ev_ok) >= 2 and len(bp_out_ok) >= 5 and len(rp_ev_ok) >= 2 and len(rp_out_ok) >= 5:
            bp_base = float(np.median(bp_out_ok))
            rp_base = float(np.median(rp_out_ok))
            bp_rel = float((np.median(bp_ev_ok) - bp_base) / bp_base)
            rp_rel = float((np.median(rp_ev_ok) - rp_base) / rp_base)
            g_signed = -primary.mean_rel_amp if primary.sign == "dip" else primary.mean_rel_amp
            # Require BOTH matching sign AND meaningful relative fractional amplitude (>= max(1%, 20% of |g_rel|))
            # so sub-percent BP/RP noise alongside a +46% G-window blend does not falsely read as co-moving.
            min_col_amp = max(0.01, 0.20 * abs(float(g_signed)))
            co_moving = bool(
                (np.sign(bp_rel) == np.sign(g_signed))
                and (np.sign(rp_rel) == np.sign(g_signed))
                and (abs(bp_rel) >= min_col_amp)
                and (abs(rp_rel) >= min_col_amp)
            )
            color_behavior = {
                "source": f"Gaia {release} epoch_photometry (bp_flux, rp_flux)",
                "status": "gemessen",
                "n_bp_in_event": int(len(bp_ev_ok)),
                "n_rp_in_event": int(len(rp_ev_ok)),
                "bp_rel_change": bp_rel,
                "rp_rel_change": rp_rel,
                "g_rel_change": float(g_signed),
                "co_moving_min_amp_threshold": float(min_col_amp),
                "co_moving_with_g": co_moving,
            }
        else:
            color_behavior["reason"] = "unbekannt (<2 gueltige BP/RP-Punkte im Ereignisfenster)"
    else:
        color_behavior["reason"] = "unbekannt (keine BP/RP-Epochen vorhanden oder kein Ereignis)"

    # 5. Periodicity (Lomb-Scargle on G flux)
    periodicity: dict[str, Any] = {
        "source": f"Lomb-Scargle Periodogramm auf Gaia {release} g_transit_flux",
        "status": "unbekannt",
    }
    if len(lc.times) >= 15 and baseline_days > 10.0 and robust_sigma > 0:
        try:
            ls = LombScargle(lc.times, lc.flux, lc.flux_err)
            freq, power = ls.autopower(
                minimum_frequency=2.0 / max(baseline_days, 20.0),
                maximum_frequency=1.0,  # periods >= 1 day
                samples_per_peak=5,
            )
            if len(power) > 0 and np.any(np.isfinite(power)):
                best_k = int(np.nanargmax(power))
                best_p_raw = float(power[best_k])
                best_p = float(np.clip(best_p_raw, 0.0, 1.0))
                best_f = float(freq[best_k])
                if best_p_raw >= 1.0 - 1e-12:
                    # Pure/exact periodic signal: Baluev formula suffers (1 - z)^alpha domain error for z >= 1
                    fap = 0.0
                else:
                    fap_val = float(ls.false_alarm_probability(best_p, method="baluev"))
                    fap = float(np.clip(fap_val, 0.0, 1.0)) if np.isfinite(fap_val) else (0.0 if best_p > 0.999 else 1.0)
                periodicity = {
                    "source": f"Lomb-Scargle Periodogramm auf Gaia {release} g_transit_flux",
                    "status": "gemessen",
                    "best_period_days": float(1.0 / best_f),
                    "max_ls_power": best_p,
                    "baluev_fap": fap,
                    "strong_periodic_hint": bool(fap < 1e-3 and best_p > 0.45),
                }
        except Exception as exc:
            periodicity = {
                "source": f"Lomb-Scargle Periodogramm auf Gaia {release} g_transit_flux",
                "status": "unbekannt",
                "reason": f"Periodogramm-Fehler: {type(exc).__name__}",
            }

    # 6. Instrument / neighbor effects (explicit DR3 vs DR4 honesty!)
    def _val_or_unk(key: str) -> Any:
        v = meta.get(key)
        if v is None:
            return "unbekannt"
        if isinstance(v, (float, np.floating)) and not np.isfinite(v):
            return "unbekannt"
        return float(v) if isinstance(v, (int, float, np.integer, np.floating)) else str(v)

    blend_flag = classify_catalog_blend_flag(meta)
    instrument_neighbors = {
        "source": f"Gaia {release} gaia_source (IPD/RUWE/Excess) + DR4-Felder",
        "catalog_blend_flag": blend_flag,
        "ruwe": _val_or_unk("ruwe"),
        "ipd_frac_multi_peak": _val_or_unk("ipd_frac_multi_peak"),
        "ipd_gof_harmonic_amplitude": _val_or_unk("ipd_gof_harmonic_amplitude"),
        "phot_bp_rp_excess_factor": _val_or_unk("phot_bp_rp_excess_factor"),
        "scan_angle_epoch_veto": "unbekannt (erst ab Gaia DR4 Epochen-Scanwinkel verfügbar)" if release == "DR3" else _val_or_unk("scan_angle_epoch_veto"),
        "ccd_9_consistency": "unbekannt (erst ab Gaia DR4 Einzel-CCD-Photometrie verfügbar)" if release == "DR3" else _val_or_unk("ccd_9_consistency"),
        "astrometric_centroid_shift": "unbekannt (erst ab Gaia DR4 Epochen-Astrometrie verfügbar)" if release == "DR3" else _val_or_unk("astrometric_centroid_shift"),
        "neighbor_crowding_check": _val_or_unk("neighbor_crowding_check"),
    }

    return {
        "1_sampling": sampling,
        "2_baseline_and_noise": baseline_noise,
        "3_quality_flags": quality_flags,
        "4_color_behavior": color_behavior,
        "5_periodicity": periodicity,
        "6_instrument_and_neighbors": instrument_neighbors,
    }
