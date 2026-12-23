"""
100,000-Source Disjoint Wave Plan, 3-Way Scientific Arm Selection, and Cadence 2-Hit
Probability Estimator (exact encoding of `SEARCH_STRATEGY.md` Sections 2 & 3).
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from typing import Any

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class WaveArmSpec:
    arm_id: str
    label: str
    w0_count: int
    w1_count: int
    w2_count: int
    is_science_arm: bool
    g_window: tuple[float, float] | None
    dec_min: float | None
    dec_max: float | None
    high_cadence: bool | None
    role: str

    @property
    def total_count(self) -> int:
        return self.w0_count + self.w1_count + self.w2_count

    def count_for_wave(self, wave: str) -> int:
        w = wave.strip().upper()
        if w == "W0":
            return self.w0_count
        if w == "W1":
            return self.w1_count
        if w == "W2":
            return self.w2_count
        if w == "ALL":
            return self.total_count
        raise ValueError(f"Unknown wave {wave!r}; expected one of W0, W1, W2, ALL")

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["total_count"] = self.total_count
        return d


# Exact 100,000-source disjoint Wave Plan from SEARCH_STRATEGY.md Section 3
WAVE_PLAN_ARMS: tuple[WaveArmSpec, ...] = (
    WaveArmSpec(
        arm_id="canaries_shadow",
        label="Canaries & Shadow Run",
        w0_count=1_000,
        w1_count=0,
        w2_count=0,
        is_science_arm=False,
        g_window=(9.5, 16.5),
        dec_min=-90.0,
        dec_max=90.0,
        high_cadence=None,
        role="200 known variables (incl. ATLAS-EB ATO J015.0509+40.6275), 200 quiet ref stars, 200 IPD/RUWE blends, 400 blind injection stars",
    ),
    WaveArmSpec(
        arm_id="random_control",
        label="True Random Control (random_index)",
        w0_count=0,
        w1_count=8_000,
        w2_count=12_000,
        is_science_arm=False,
        g_window=None,
        dec_min=-90.0,
        dec_max=90.0,
        high_cadence=None,
        role="Full-catalogue unbiased random_index control across the two clean G windows (9.5..12.8 & 13.2..16.5)",
    ),
    WaveArmSpec(
        arm_id="faint_fgk_south_high_cadence",
        label="Faint FGK, Dec < -30 deg, High Cadence",
        w0_count=0,
        w1_count=14_000,
        w2_count=21_000,
        is_science_arm=True,
        g_window=(13.2, 16.5),
        dec_min=-90.0,
        dec_max=-30.0,
        high_cadence=True,
        role="#1 novel discovery arm outside PS1-3pi & ZTF footprints",
    ),
    WaveArmSpec(
        arm_id="faint_fgk_north_high_cadence",
        label="Faint FGK, Dec >= -30 deg, High Cadence",
        w0_count=0,
        w1_count=8_000,
        w2_count=12_000,
        is_science_arm=True,
        g_window=(13.2, 16.5),
        dec_min=-30.0,
        dec_max=90.0,
        high_cadence=True,
        role="Tier-A Gold comparison arm overlapping ZTF/PS1 matched in G/color/cadence to South",
    ),
    WaveArmSpec(
        arm_id="bright_fgk_high_cadence",
        label="Bright FGK (9.5 < G < 12.8), High Cadence (50/50 S/N)",
        w0_count=0,
        w1_count=4_000,
        w2_count=6_000,
        is_science_arm=True,
        g_window=(9.5, 12.8),
        dec_min=-90.0,
        dec_max=90.0,
        high_cadence=True,
        role="2D-AF windows, RVS spectra, residual_image multimodal diagnostics",
    ),
    WaveArmSpec(
        arm_id="faint_fgk_normal_cadence",
        label="Faint FGK, Normal Cadence (50/50 S/N)",
        w0_count=0,
        w1_count=3_000,
        w2_count=5_000,
        is_science_arm=True,
        g_window=(13.2, 16.5),
        dec_min=-90.0,
        dec_max=90.0,
        high_cadence=False,
        role="Cadence control & sky coverage outside |beta| ~ 44-49 deg",
    ),
    WaveArmSpec(
        arm_id="young_assoc_late_km_control",
        label="Young Associations & Late-K/M Comparison",
        w0_count=0,
        w1_count=2_000,
        w2_count=4_000,
        is_science_arm=True,
        g_window=(9.5, 16.5),
        dec_min=-90.0,
        dec_max=90.0,
        high_cadence=None,
        role="3,000 young association members (Sco-Cen/Orion/Taurus/Cha/rho Oph) + 3,000 late-K/M field stars",
    ),
)

WAVE_TOTALS: dict[str, int] = {
    "W0": sum(a.w0_count for a in WAVE_PLAN_ARMS),
    "W1": sum(a.w1_count for a in WAVE_PLAN_ARMS),
    "W2": sum(a.w2_count for a in WAVE_PLAN_ARMS),
    "ALL": sum(a.total_count for a in WAVE_PLAN_ARMS),
}

_PERIODIC_CLASS_TOKENS: tuple[str, ...] = (
    "ECL",
    "RR",
    "CEP",
    "DSCT",
    "GDOR",
    "SXPHE",
    "LPV",
    "MIRA",
    "RS",
    "ELL",
    "ROT",
    "ACV",
    "SPB",
    "BCEP",
    "SOLAR_LIKE",
)


def get_wave_plan(wave: str = "ALL") -> dict[str, Any]:
    """Return exact disjoint arm allocations for W0 (1k), W1 (39k), W2 (60k), or ALL (100k)."""
    w = wave.strip().upper()
    if w not in ("W0", "W1", "W2", "ALL"):
        raise ValueError(f"Unknown wave {wave!r}; expected one of W0, W1, W2, ALL")
    arms = []
    for spec in WAVE_PLAN_ARMS:
        cnt = spec.count_for_wave(w)
        if cnt > 0 or w == "ALL":
            entry = spec.to_dict()
            entry["wave_count"] = cnt
            arms.append(entry)
    total = sum(a["wave_count"] for a in arms)
    science_total = sum(a["wave_count"] for a in arms if a["is_science_arm"])
    return {
        "wave": w,
        "total_sources": total,
        "science_arm_sources": science_total,
        "n_active_arms": sum(1 for a in arms if a["wave_count"] > 0),
        "arms": arms,
        "selection_split": {
            "scatter_p95_99": 0.25,
            "scatter_gt99": 0.25,
            "dip_shape": 0.25,
            "blind": 0.25,
        },
    }


def compute_scatter_metric(df: pd.DataFrame) -> np.ndarray:
    """
    Compute Gaia DR4 scatter funnel metric per SEARCH_STRATEGY.md Section 2:
      S = sqrt(phot_g_n_obs) / phot_g_mean_flux_over_error
    """
    n_obs = pd.to_numeric(df.get("phot_g_n_obs"), errors="coerce").to_numpy(dtype=np.float64)
    snr = pd.to_numeric(df.get("phot_g_mean_flux_over_error"), errors="coerce").to_numpy(dtype=np.float64)
    out = np.full(len(df), np.nan, dtype=np.float64)
    ok = np.isfinite(n_obs) & (n_obs > 0) & np.isfinite(snr) & (snr > 0)
    out[ok] = np.sqrt(n_obs[ok]) / snr[ok]
    return out


def _compute_binned_scatter_percentiles(df: pd.DataFrame, scatter: np.ndarray) -> np.ndarray:
    """
    Rank `scatter` within coarse `(G, color, cadence, crowding)` bins into [0, 100] percentiles
    (falling back to global ranking for sparse bins < 20 stars).
    """
    n = len(df)
    pct = np.full(n, np.nan, dtype=np.float64)
    if n == 0:
        return pct

    def _coarse_bin(col_name: str, fallback_val: float, n_q: int = 3) -> np.ndarray:
        if col_name not in df.columns:
            return np.zeros(n, dtype=np.int64)
        vals = pd.to_numeric(df[col_name], errors="coerce").to_numpy(dtype=np.float64)
        finite = vals[np.isfinite(vals)]
        if len(finite) < 20 or float(np.std(finite)) <= 1e-12:
            return np.zeros(n, dtype=np.int64)
        qs = np.unique(np.quantile(finite, np.linspace(0.0, 1.0, n_q + 1)[1:-1]))
        filled = np.where(np.isfinite(vals), vals, fallback_val)
        return np.digitize(filled, qs)

    g_bin = _coarse_bin("phot_g_mean_mag", 14.5, n_q=4)
    if "bp_rp" in df.columns:
        c_bin = _coarse_bin("bp_rp", 1.0, n_q=3)
    elif "phot_bp_mean_mag" in df.columns and "phot_rp_mean_mag" in df.columns:
        bprp = pd.to_numeric(df["phot_bp_mean_mag"], errors="coerce") - pd.to_numeric(df["phot_rp_mean_mag"], errors="coerce")
        tmp = pd.DataFrame({"bp_rp": bprp})
        vals = tmp["bp_rp"].to_numpy(dtype=np.float64)
        finite = vals[np.isfinite(vals)]
        if len(finite) >= 20 and float(np.std(finite)) > 1e-12:
            qs = np.unique(np.quantile(finite, [1.0 / 3.0, 2.0 / 3.0]))
            c_bin = np.digitize(np.where(np.isfinite(vals), vals, 1.0), qs)
        else:
            c_bin = np.zeros(n, dtype=np.int64)
    else:
        c_bin = np.zeros(n, dtype=np.int64)
    cad_bin = _coarse_bin("phot_g_n_obs", 100.0, n_q=2)
    crd_bin = _coarse_bin("phot_bp_rp_excess_factor", 1.2, n_q=2)

    bin_keys = g_bin * 1000 + c_bin * 100 + cad_bin * 10 + crd_bin
    valid_global = np.isfinite(scatter)
    if not np.any(valid_global):
        return pct

    # Global fallback ranks
    global_order = np.argsort(scatter[valid_global], kind="mergesort")
    global_pct = np.empty(int(np.sum(valid_global)), dtype=np.float64)
    denom_g = max(1, len(global_order) - 1)
    global_pct[global_order] = 100.0 * np.arange(len(global_order), dtype=np.float64) / denom_g
    pct[valid_global] = global_pct

    for bk in np.unique(bin_keys):
        idx = np.where((bin_keys == bk) & valid_global)[0]
        if len(idx) < 20:
            continue
        order = np.argsort(scatter[idx], kind="mergesort")
        ranks = np.empty(len(idx), dtype=np.float64)
        ranks[order] = 100.0 * np.arange(len(idx), dtype=np.float64) / max(1, len(idx) - 1)
        pct[idx] = ranks
    return pct


def _compute_dip_shape_score(df: pd.DataFrame) -> np.ndarray:
    """
    Score dip-tail prominence from `vari_summary` columns (`max_mag_g_fov - median_mag_g_fov`
    or flux dip tail) while demoting known periodic classes / strong Lomb-Scargle periodics
    (`ls_frequency_fap_log10_g_fov < -3`) per SEARCH_STRATEGY.md Section 2.
    """
    n = len(df)
    score = np.full(n, np.nan, dtype=np.float64)
    if n == 0:
        return score

    if "max_mag_g_fov" in df.columns and "median_mag_g_fov" in df.columns:
        max_m = pd.to_numeric(df["max_mag_g_fov"], errors="coerce").to_numpy(dtype=np.float64)
        med_m = pd.to_numeric(df["median_mag_g_fov"], errors="coerce").to_numpy(dtype=np.float64)
        tail = max_m - med_m
        ok = np.isfinite(tail) & (tail > 0)
        score[ok] = tail[ok]
        if "skewness_mag_g_fov" in df.columns:
            skew = pd.to_numeric(df["skewness_mag_g_fov"], errors="coerce").to_numpy(dtype=np.float64)
            pos_sk = ok & np.isfinite(skew) & (skew > 0)
            score[pos_sk] *= 1.0 + 0.25 * np.minimum(skew[pos_sk], 5.0)
    elif "median_flux_g_fov" in df.columns and "min_flux_g_fov" in df.columns:
        med_f = pd.to_numeric(df["median_flux_g_fov"], errors="coerce").to_numpy(dtype=np.float64)
        min_f = pd.to_numeric(df["min_flux_g_fov"], errors="coerce").to_numpy(dtype=np.float64)
        ok = np.isfinite(med_f) & (med_f > 0) & np.isfinite(min_f)
        score[ok] = np.maximum(0.0, (med_f[ok] - min_f[ok]) / med_f[ok])

    # Demote strongly periodic sources (`ls_frequency_fap_log10_g_fov < -3` or periodic classifier class)
    periodic_mask = np.zeros(n, dtype=bool)
    if "ls_frequency_fap_log10_g_fov" in df.columns:
        fap_log = pd.to_numeric(df["ls_frequency_fap_log10_g_fov"], errors="coerce").to_numpy(dtype=np.float64)
        periodic_mask |= np.isfinite(fap_log) & (fap_log < -3.0)
    for cls_col in ("classifier_best_class_name", "best_class_name", "phot_variable_best_class"):
        if cls_col in df.columns:
            cls_vals = df[cls_col].fillna("").astype(str).str.upper().tolist()
            for i, c in enumerate(cls_vals):
                if c and any(tok in c for tok in _PERIODIC_CLASS_TOKENS):
                    periodic_mask[i] = True

    demote = np.isfinite(score) & periodic_mask
    score[demote] *= 0.15
    return score


def select_three_way_arm_sources(
    df: pd.DataFrame,
    n_target: int,
    *,
    seed: int = 20261202,
) -> pd.DataFrame:
    """
    Apply the exact 3-way scientific arm selection from SEARCH_STRATEGY.md Section 2:
      - 50% Scatter Funnel (`S = sqrt(phot_g_n_obs) / phot_g_mean_flux_over_error` ranked in bins):
          * 25% from 95th-99th percentile (`scatter_p95_99`)
          * 25% from >99th percentile (`scatter_gt99`)
      - 25% Dip-Shape (`dip_shape`): `vari_summary` dip tail with periodic-class demotion
      - 25% Blind (`blind`): uniform random draw without scatter/summary/class/RUWE cut

    Guarantees strictly unique, disjoint `source_id`s and returns a copy tagged with
    `selection_channel`, `scatter_metric`, and `scatter_percentile`.
    """
    if len(df) == 0 or n_target <= 0:
        out_empty = df.head(0).copy()
        out_empty["selection_channel"] = pd.Series(dtype=str)
        out_empty["scatter_metric"] = pd.Series(dtype=float)
        out_empty["scatter_percentile"] = pd.Series(dtype=float)
        return out_empty

    work = df.drop_duplicates(subset=["source_id"], keep="first").reset_index(drop=True).copy()
    n_avail = len(work)
    n_tot = min(int(n_target), n_avail)
    rng = np.random.default_rng(int(seed))

    scatter = compute_scatter_metric(work)
    pct = _compute_binned_scatter_percentiles(work, scatter)
    dip_score = _compute_dip_shape_score(work)
    work["scatter_metric"] = scatter
    work["scatter_percentile"] = pct
    work["dip_shape_score"] = dip_score

    q_gt99 = n_tot // 4
    q_p95_99 = n_tot // 4
    q_dip = n_tot // 4
    q_blind = n_tot - (q_gt99 + q_p95_99 + q_dip)

    chosen_idx: list[int] = []
    chosen_channel: list[str] = []
    used = np.zeros(n_avail, dtype=bool)

    def _take(indices: np.ndarray, k: int, channel: str) -> int:
        if k <= 0 or len(indices) == 0:
            return 0
        avail = indices[~used[indices]]
        take_n = min(k, len(avail))
        if take_n <= 0:
            return 0
        picked = avail[:take_n]
        used[picked] = True
        chosen_idx.extend(int(i) for i in picked)
        chosen_channel.extend([channel] * take_n)
        return take_n

    # 1. Blind channel FIRST (25% uniform random draw from the FULL arm BEFORE enriched cuts so
    #    the blind sample is genuinely unbiased for offline funnel-completeness measurement!)
    all_perm = rng.permutation(np.arange(n_avail, dtype=np.int64))
    _take(all_perm, q_blind, "blind")

    # 2a. >99th percentile scatter funnel (25%, disjoint from blind)
    gt99_cand = np.where((~used) & np.isfinite(pct) & (pct > 99.0))[0]
    gt99_cand = gt99_cand[np.argsort(-scatter[gt99_cand], kind="mergesort")]
    _take(gt99_cand, q_gt99, "scatter_gt99")

    # 2b. 95th-99th percentile scatter funnel (25%, disjoint)
    p95_99_cand = np.where((~used) & np.isfinite(pct) & (pct >= 95.0) & (pct <= 99.0))[0]
    if len(p95_99_cand) > 0:
        p95_99_cand = rng.permutation(p95_99_cand)
    _take(p95_99_cand, q_p95_99, "scatter_p95_99")

    # 3. Dip-shape channel (25%, disjoint)
    dip_cand = np.where((~used) & np.isfinite(dip_score) & (dip_score > 0))[0]
    dip_cand = dip_cand[np.argsort(-dip_score[dip_cand], kind="mergesort")]
    _take(dip_cand, q_dip, "dip_shape")

    # 4. Backfill any unfilled quota from sparse enriched bins so target count is met cleanly
    still_need = n_tot - len(chosen_idx)
    if still_need > 0:
        rem_pool2 = np.where(~used)[0]
        if len(rem_pool2) > 0:
            _take(rng.permutation(rem_pool2), still_need, "blind_backfill")

    out = work.iloc[chosen_idx].copy().reset_index(drop=True)
    out["selection_channel"] = chosen_channel
    return out


def estimate_cadence_two_hit_probability(
    transit_times_days: np.ndarray | list[float],
    *,
    durations_days: tuple[float, ...] = (0.25, 1.0, 3.0),
    min_sep_days: float = 0.02,
) -> dict[str, float]:
    """
    Exact analytical 2-hit detection probability for dips of durations (6h, 1d, 3d)
    given real Gaia transit times `t_i` (in days), per SEARCH_STRATEGY.md Section 2.

    For a dip `[s, s + D]` placed uniformly with `s in [t_min, t_max - D]`, the dip hits >= 2
    distinct transits separated by `>= min_sep_days` iff there exists `(t_i, t_j)` with
    `min_sep_days <= t_j - t_i <= D` and `s in [t_j - D, t_i]`.
    Computed in exact closed form via O(N) interval union (zero Monte Carlo noise).
    """
    arr = np.asarray(transit_times_days, dtype=np.float64).ravel()
    arr = np.sort(arr[np.isfinite(arr)])
    labels = {0.25: "p_2hit_6h", 1.0: "p_2hit_1d", 3.0: "p_2hit_3d"}
    out: dict[str, float] = {}

    if len(arr) < 2:
        for d in durations_days:
            key = labels.get(float(d), f"p_2hit_{float(d):.3g}d")
            out[key] = 0.0
        return out

    t_min = float(arr[0])
    t_max = float(arr[-1])
    span = t_max - t_min
    n = len(arr)

    for d_raw in durations_days:
        d = float(d_raw)
        key = labels.get(d, f"p_2hit_{d:.3g}d")
        if not math.isfinite(d) or d <= 0.0:
            out[key] = 0.0
            continue
        if span <= d:
            # Entire baseline fits inside D -> 2-hit probability is 1.0 iff any pair has separation >= min_sep
            out[key] = 1.0 if (t_max - t_min) >= min_sep_days else 0.0
            continue

        s_lo_bound = t_min
        s_hi_bound = t_max - d
        denom = s_hi_bound - s_lo_bound
        if denom <= 0.0:
            out[key] = 0.0
            continue

        intervals: list[tuple[float, float]] = []
        j = 0
        for i in range(n):
            while j < n and (arr[j] - arr[i]) < min_sep_days:
                j += 1
            if j >= n:
                break
            dt = float(arr[j] - arr[i])
            if dt <= d:
                a = max(s_lo_bound, float(arr[j]) - d)
                b = min(s_hi_bound, float(arr[i]))
                if b > a:
                    intervals.append((a, b))

        if not intervals:
            out[key] = 0.0
            continue

        intervals.sort(key=lambda iv: iv[0])
        covered = 0.0
        cur_a, cur_b = intervals[0]
        for a, b in intervals[1:]:
            if a <= cur_b:
                if b > cur_b:
                    cur_b = b
            else:
                covered += cur_b - cur_a
                cur_a, cur_b = a, b
        covered += cur_b - cur_a
        out[key] = round(max(0.0, min(1.0, covered / denom)), 6)
    return out
