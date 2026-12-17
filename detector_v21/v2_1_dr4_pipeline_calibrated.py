#!/usr/bin/env python3
"""
v2_1_dr4_pipeline.py - Leak-Free, GPU-Ready Gaia DR4 `v2.1_ultrafine` Core Pipeline
===================================================================================
Addresses every finding from Astra `xhigh`'s `NO_GO_RETRAIN` audit of `run_01`
while keeping the frozen v1 repository (at `166f45e`)
100% read-only and unmodified.

Key scientific & engineering guarantees (v2.1 upgrades):
  1. 4-way strictly disjoint sky-tile / sky-block split (>= 4 untouched HOLDOUT_TEST
     tiles, multi-tile VAL_CAL, zero tile overlap, exact 3D cKDTree >= 1.0 deg
     cross-split angular neighbor guard).
  2. Leak-free TRAIN-only multi-scale Common-Mode templates:
       - Fine 72-min (`0.05 d`) stratified `(sky_region, mag_bin)` + global fallbacks,
       - Coarse 6-hr (`0.25 d`, 1 Gaia spin revolution) global fallbacks,
       - Bounded linear temporal interpolation (`<= max_interp_gap_days`) on the
         TRAIN-only 6-hr template,
       with EXACT leave-one-out self-exclusion at EVERY tier (0.0 self-leakage) and
       sorted-SID O(log k) fast LOO lookup.
  3. 0.4%-bin recovery fix:
       - Lowers `AcceptanceConfig.min_amp_g_mean` from `0.004` to `0.0018` so
         0.4% and 0.6% profile-peak injections (whose measured window mean is
         ~0.20%-0.38%) survive while preserving ALL strict Z / dual-FoV / 3-band /
         LOO / common-mode / spurious / tile-epoch-cluster guards.
       - Aligns `KORB_1_ULTRAFINE_DIP` (`0.0018 <= amp_g_mean < 0.03`) with the floor.
       - Amplitude-balanced matched positive sampling in TRAIN ONLY (ZERO bright-host
         oversampling in HOLDOUT_TEST!).
  4. Complete Astra audit metrics across the full requested grids:
       - `AMP_GRID = (0.004, 0.006, 0.008, 0.01, 0.015, 0.02, 0.03, 0.05, 0.10, 0.25, 0.50)`
       - `DUR_GRID = (0.05, 0.5, 2.0, 7.0, 20.0, 50.0, 100.0, 120.0)`
       - Exact per-duration x per-amplitude x per-Korb (`1..6`) recovery tables
         (hits, sampled, trials; detection recall + exact Korb-label recall) at BOTH
         `threshold_primary` AND `threshold_strict`, plus formal cut-by-cut loss audit.
       - Per-tile holdout alert rates (mean, median, min, max, pooled alerts/10k) and
         exact CM coverage fraction + tier breakdown across ALL holdout tiles.
  5. Single frozen deployable hybrid scorer (float64 score tail resolution, NO refitting
     on HOLDOUT_TEST!) with IDENTICAL acceptance rules in calibration, holdout, and scan.
"""
from __future__ import annotations

import hashlib
import json
import math
import multiprocessing as mp
import os
import pickle
import posixpath
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Sequence

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from scipy.signal import lombscargle
from scipy.spatial import cKDTree
from scipy.stats import chi2 as chi2_dist
from scipy.stats import rankdata


def _bootstrap_repo_src(repo_root_override: str | None = None) -> Path:
    """Locate frozen v1 `gaia-dr4-dipper/src` READ-ONLY without modifying it."""
    candidates: list[Path] = []
    if repo_root_override:
        candidates.append(Path(repo_root_override))
    candidates.extend([
        Path(os.environ["GAIA_DIPPER_ROOT"]) if os.environ.get("GAIA_DIPPER_ROOT") else Path(__file__).resolve().parent,
        Path(__file__).resolve().parent,
    ])
    for root in candidates:
        for cand in (root, root / "src"):
            if (cand / "gaia_dipper").exists():
                if str(cand) not in sys.path:
                    sys.path.insert(0, str(cand))
                return root
        src = root / "src"
        if src.exists():
            if str(src) not in sys.path:
                sys.path.insert(0, str(src))
            return root
    raise RuntimeError(f"Could not locate read-only gaia-dr4-dipper/src in: {candidates}")


REPO_ROOT = _bootstrap_repo_src(os.environ.get("GAIA_REPO_ROOT"))

# Strictly read-only reuse of frozen v1 `gaia_dipper` modules
from gaia_dipper.config import (  # noqa: E402
    EligibilityConfig,
    gaia_fov_from_transit_id,
    is_dr4_spurious_signal,
    redact_secrets,
)
from gaia_dipper.detector import (  # noqa: E402
    _robust_location_scale,
    classify_catalog_blend_flag,
)
from gaia_dipper.eligibility import (  # noqa: E402
    CleanLightCurve,
    filter_and_check_eligibility,
)
from gaia_dipper.metrics import compute_rate_ci  # noqa: E402
from gaia_dipper.splits import (  # noqa: E402
    SplitIntegrityError,
    compute_sky_block_ids,
    radec_to_unit_xyz,
)

try:
    from sklearn.ensemble import HistGradientBoostingClassifier

    HAS_SKLEARN = True
except Exception:
    HistGradientBoostingClassifier = None  # type: ignore[assignment]
    HAS_SKLEARN = False

try:
    import torch
    import torch.nn as nn

    HAS_TORCH = True
except Exception:
    torch = None  # type: ignore[assignment]
    nn = None  # type: ignore[assignment]
    HAS_TORCH = False


# ---------------------------------------------------------------------------
# Constants & Canonical Specifications
# ---------------------------------------------------------------------------
BUNDLE_FORMAT_VERSION = "v2_1_ultrafine_dr4"

SplitName4 = Literal["TRAIN", "VAL_SELECT", "VAL_CAL", "HOLDOUT_TEST"]
SPLIT_NAMES: tuple[SplitName4, ...] = ("TRAIN", "VAL_SELECT", "VAL_CAL", "HOLDOUT_TEST")

# Exact amplitude and duration grids required by Astra v2.1 audit specification
AMP_GRID: tuple[float, ...] = (0.004, 0.006, 0.008, 0.01, 0.015, 0.02, 0.03, 0.05, 0.10, 0.25, 0.50)
DUR_GRID: tuple[float, ...] = (0.05, 0.5, 2.0, 7.0, 20.0, 50.0, 100.0, 120.0)
# Durations >= Gaia's 106.5-min (0.074 d) dual-FoV spacing used for sampled_core positive training
TRAIN_DUR_GRID: tuple[float, ...] = (0.5, 2.0, 7.0, 20.0, 50.0, 100.0, 120.0)
SHAPES: tuple[str, ...] = ("boxcar", "gaussian", "skewed_dust")

# 8 Gaia scan-law-aligned window scales (0.10 d FoV pairs .. 120 d long eclipses)
WINDOW_SCALES_DAYS: tuple[float, ...] = (0.10, 0.26, 0.80, 2.5, 8.0, 25.0, 60.0, 120.0)

CM_TIER_NAMES: dict[int, str] = {
    0: "uncovered",
    1: "fine_72m_regional_mag",
    2: "fine_72m_global_mag",
    3: "fine_72m_global_all",
    4: "coarse_6h_global_mag",
    5: "coarse_6h_global_all",
    6: "coarse_6h_interp",
}

KORB_IDS: tuple[str, ...] = (
    "KORB_1_ULTRAFINE_DIP",
    "KORB_2_DEEP_DIP",
    "KORB_3_ASYMMETRIC_DUST",
    "KORB_4_LONG_ECLIPSE_RING",
    "KORB_5_CHROMATIC_DIP",
    "KORB_6_CLEAN_BRIGHTENING",
)

KORB_TAXONOMY_SPEC: dict[str, dict[str, Any]] = {
    "KORB_1_ULTRAFINE_DIP": {
        "alias": "KORB_1_ULTRA_SUBTLE",
        "sign": "dip",
        "rule": "sign == 'dip' and 0.0018 <= amp_g_mean < 0.03",
        "description": (
            "Ultra-subtle 0.18%-3% mean G-band dippers (covers 0.4%-peak AMP_GRID injections whose "
            "measured window mean is 0.18%-0.39% as well as 0.4%-3% mean dips, aligned with AcceptanceConfig.min_amp_g_mean=0.0018). "
            "Gray-dust / achromatic dips additionally carry 'achromatic_3band' and 'gray_dust_achromatic_dip' tags."
        ),
    },
    "KORB_2_DEEP_DIP": {
        "alias": "KORB_2_DEEP_DIP",
        "sign": "dip",
        "rule": "sign == 'dip' and amp_g_mean >= 0.03",
        "description": (
            "Deep >= 3% mean G-band dippers. Gray-dust / achromatic deep dips additionally carry "
            "'achromatic_3band' and 'gray_dust_achromatic_dip' tags."
        ),
    },
    "KORB_3_ASYMMETRIC_DUST": {
        "alias": "KORB_3_ASYMMETRIC_DUST",
        "sign": "dip",
        "rule": (
            "sign == 'dip' and n_in_win >= 4 and n_marked_transits >= 4 and n_distinct_marked_tids >= 4 "
            "and matched_skew_corr >= 0.55 and matched_skew_corr > matched_gauss_corr and ls_max_power < 0.35"
        ),
        "description": (
            "Non-periodic steep-ingress / slow-egress asymmetric dust dippers resolved by >= 4 distinct marked transits."
        ),
    },
    "KORB_4_LONG_ECLIPSE_RING": {
        "alias": "KORB_4_LONG_DURATION",
        "sign": "dip",
        "rule": "sign == 'dip' and dur_min_days >= 20.0 and n_visits_gt1d >= 2 and ls_max_power < 0.35",
        "description": (
            "Long-duration (>= 20 d) multi-visit non-periodic eclipses / exomoon-ring / long secular fading suspects."
        ),
    },
    "KORB_5_CHROMATIC_DIP": {
        "alias": "KORB_5_CHROMATIC_DUST",
        "sign": "dip",
        "rule": "sign == 'dip' and chromatic_3band == True and n_bands == 3 (G + BP + RP all present)",
        "description": (
            "Statistically significant 3-band chromatic dips (strictly requires G, BP, and RP all present)."
        ),
    },
    "KORB_6_CLEAN_BRIGHTENING": {
        "alias": "KORB_6_BRIGHTENING_OR_FLARE",
        "sign": "brightening",
        "rule": "sign == 'brightening' and ls_max_power < 0.35 and non-anti-correlated BP/RP",
        "description": (
            "Non-periodic clean brightenings / microlensing / flare candidates. "
            "Gray-dust dips remain in KORB_1..4 with explicit 'achromatic_3band' and 'gray_dust_achromatic_dip' tags."
        ),
    },
}

FEATURE_NAMES: tuple[str, ...] = (
    "z_joint",
    "z_g_win",
    "z_g_loo",
    "z_bp_win",
    "z_rp_win",
    "amp_g_mean",
    "amp_g_peak",
    "amp_g_second",
    "amp_bp_mean",
    "amp_rp_mean",
    "bp_to_g",
    "rp_to_g",
    "achrom_chi2",
    "achrom_p_value",
    "achrom_max_pairwise_z",
    "achromatic_3band_flag",
    "has_bp",
    "has_rp",
    "n_in_win",
    "n_marked_transits",
    "frac_in_win",
    "log_dur_min",
    "log_dur_max_feat",
    "dur_max_bounded_flag",
    "n_visits_gt1d",
    "log_win_scale",
    "in_win_consistency",
    "loo_ratio",
    "second_to_peak",
    "matched_gauss_corr",
    "matched_skew_corr",
    "global_mad_g",
    "global_mad_bp",
    "global_mad_rp",
    "global_skew_g",
    "ls_max_power",
    "phot_g_mean_mag",
    "bp_rp",
    "ruwe",
    "cm_peak_abs",
    "cm_mad_peak",
    "sign_is_dip",
)

DR4_PARQUET_COLUMNS: tuple[str, ...] = (
    "source_id",
    "source_id_str",
    "tile_id",
    "cohort",
    "ra",
    "dec",
    "phot_g_mean_mag",
    "bp_rp",
    "phot_bp_rp_excess_factor",
    "ruwe",
    "ipd_frac_multi_peak",
    "ipd_gof_harmonic_amplitude",
    "phot_g_scanangle_sig24",
    "astro_scanangle_sig35",
    "in_spurious_signal",
    "spurious_signal_checked",
    "g_transit_time",
    "g_transit_flux",
    "g_transit_flux_error",
    "g_transit_n_obs",
    "transit_id",
    "bp_flux",
    "bp_flux_error",
    "rp_flux",
    "rp_flux_error",
    "variability_flag_g_reject",
    "variability_flag_bp_reject",
    "variability_flag_rp_reject",
    "photometry_flag_noisy_data",
    "transit_acq_flags",
    "transit_proc_flags",
    "phot_ccd_proc_flags",
    "xp_ccd_info_flags",
    "n_transits",
    "data_release_provenance",
    "ingest_transport",
)

_LS_ANGULAR_FREQS = 2.0 * np.pi / np.geomspace(0.18, 90.0, 240)
_MAG_BIN_EDGES: tuple[tuple[str, float, float], ...] = (
    ("G_lt_13", -99.0, 13.0),
    ("G_13_15", 13.0, 15.0),
    ("G_ge_15", 15.0, 99.0),
)


# ---------------------------------------------------------------------------
# Frozen Configuration Dataclasses
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class SplitConfig4Way:
    """Strictly disjoint 4-way sky-tile / sky-block split with angular guard."""

    fractions: tuple[float, float, float, float] = (0.50, 0.15, 0.15, 0.20)
    guard_deg: float = 1.0
    block_size_deg: float = 4.0
    split_by: str = "tile"
    seed: int = 20261202

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class CommonModeConfig:
    """TRAIN-only multi-scale Common-Mode detrending configuration (72-min fine + 6-hr spin coarse + bounded interpolation)."""

    bin_size_days: float = 0.05  # 72 minutes (fine)
    coarse_bin_size_days: float = 0.25  # 6.0 hours (1 full Gaia spin revolution)
    max_interp_gap_days: float = 1.5  # max bracketing span for TRAIN-only linear interpolation on 6-hr template
    min_stars_per_bin: int = 8
    quiet_mad_max: float = 0.025
    sky_region_deg: float = 20.0
    max_g_mag_for_template: float = 17.5

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class AcceptanceConfig:
    """
    Single frozen acceptance rule configuration applied IDENTICALLY in:
      - VAL_CAL threshold calibration,
      - HOLDOUT_TEST benchmark evaluation (reference stars + hard negatives + injections),
      - Live DR4 tile scanning.
    """

    min_distinct_marked_transits: int = 2
    min_marked_span_days: float = 0.02
    min_marked_transit_z: float = 1.5
    min_marked_transit_z3: float = 1.75
    min_marked_frac_of_peak: float = 0.30
    min_z_g_loo: float = 1.8
    max_cm_peak_abs: float = 0.015
    min_amp_g_mean: float = 0.0018
    veto_spurious_signal: bool = True
    apply_tile_epoch_cluster_veto: bool = True
    cluster_window_days: float = 1.5
    cluster_min_distinct_stars: int = 3
    achrom_min_band_z: float = 2.0
    achrom_chi2_p_min: float = 0.05
    achrom_max_pairwise_z: float = 2.5
    bracket_baseline_sigma_mult: float = 2.0
    bracket_baseline_abs_floor: float = 0.003
    bracket_max_frac_of_peak: float = 0.35

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class TrainConfig:
    """Training, selection, calibration, and holdout evaluation parameters."""

    target_alert_rate: float = 0.0005  # ~5 alerts / 10k target on VAL_CAL
    strict_alert_rate: float = 0.0002  # ~2 alerts / 10k strict triage target on VAL_CAL
    n_train_real_neg: int = 10000
    n_train_hard_neg: int = 2500
    n_train_pos: int = 11000
    n_val_select_real_neg: int = 2500
    n_val_select_hard_neg: int = 600
    n_val_select_pos: int = 2750
    n_val_cal_hard_neg: int = 1000
    n_holdout_hard_neg: int = 1000
    n_holdout_inj_per_amp: int = 400
    cnn_epochs: int = 14
    cnn_batch_size: int = 256
    cnn_lr: float = 1.5e-3
    w_cnn_grid: tuple[float, ...] = (0.0, 0.25, 0.35, 0.50)
    seed: int = 20261202
    prefer_cuda: bool = True

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def compute_cut_config_hash(
    elig_cfg: EligibilityConfig,
    acc_cfg: AcceptanceConfig,
    cm_cfg: CommonModeConfig,
    *,
    threshold_primary: float | None = None,
    threshold_strict: float | None = None,
    w_cnn: float | None = None,
) -> str:
    """Deterministic SHA-256 hash locking exact cut, eligibility, CM, and threshold rules."""
    payload: dict[str, Any] = {
        "bundle_format_version": BUNDLE_FORMAT_VERSION,
        "feature_names": list(FEATURE_NAMES),
        "eligibility_config": elig_cfg.to_dict(),
        "acceptance_config": acc_cfg.to_dict(),
        "common_mode_config": cm_cfg.to_dict(),
    }
    if threshold_primary is not None:
        payload["threshold_primary"] = round(float(threshold_primary), 10)
    if threshold_strict is not None:
        payload["threshold_strict"] = round(float(threshold_strict), 10)
    if w_cnn is not None:
        payload["w_cnn"] = round(float(w_cnn), 6)
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]


# ---------------------------------------------------------------------------
# Numeric & Metadata Helpers (Zero RuntimeWarnings!)
# ---------------------------------------------------------------------------
def _clean_opt_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool) or val is np.ma.masked:
        return None
    if type(val).__name__ in ("NAType", "NaTType"):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _safe_sigmoid(x: np.ndarray) -> np.ndarray:
    z = np.clip(np.asarray(x, dtype=np.float64), -60.0, 60.0)
    return 1.0 / (1.0 + np.exp(-z))


def _fast_med_mad(x: np.ndarray) -> tuple[float, float]:
    """Exact (median, 1.4826 * MAD) matching `_robust_location_scale` without unused IQR percentile."""
    arr = np.asarray(x, dtype=np.float64)
    med = float(np.median(arr))
    mad = float(1.4826 * np.median(np.abs(arr - med)))
    return med, mad


def robust_mad(x: np.ndarray) -> float:
    arr = np.asarray(x, dtype=np.float64)
    arr = arr[np.isfinite(arr)]
    if len(arr) < 3:
        return float("nan")
    _, mad = _fast_med_mad(arr)
    return float(mad)


def mag_bin_label(g_mag: float) -> str:
    for label, lo, hi in _MAG_BIN_EDGES:
        if lo <= g_mag < hi:
            return label
    return "G_ge_15"


def compute_sky_region_id(ra: float, dec: float, region_deg: float = 20.0) -> str:
    blk = compute_sky_block_ids(
        np.array([ra], dtype=np.float64),
        np.array([dec], dtype=np.float64),
        block_size_deg=float(region_deg),
    )
    return f"R_{blk[0]}"


def compute_roc_auc(y_true: np.ndarray, scores: np.ndarray) -> float:
    """Exact rank-based ROC-AUC via Mann-Whitney U (zero sklearn dependency, zero RuntimeWarnings)."""
    y = np.asarray(y_true, dtype=np.int64)
    s = np.asarray(scores, dtype=np.float64)
    valid = np.isfinite(s)
    y = y[valid]
    s = s[valid]
    n_pos = int(np.sum(y == 1))
    n_neg = int(np.sum(y == 0))
    if n_pos == 0 or n_neg == 0:
        return 0.5
    ranks = rankdata(s, method="average")
    sum_pos_ranks = float(np.sum(ranks[y == 1]))
    u = sum_pos_ranks - n_pos * (n_pos + 1.0) / 2.0
    return float(np.clip(u / float(n_pos * n_neg), 0.0, 1.0))


def _pearson_corr_safe(a: np.ndarray, b: np.ndarray) -> float:
    if len(a) < 2 or len(a) != len(b):
        return 0.0
    aa = np.asarray(a, dtype=np.float64)
    bb = np.asarray(b, dtype=np.float64)
    da = aa - float(np.mean(aa))
    db = bb - float(np.mean(bb))
    na = float(np.sqrt(np.dot(da, da)))
    nb = float(np.sqrt(np.dot(db, db)))
    if na < 1e-12 or nb < 1e-12:
        return 0.0
    val = float(np.dot(da, db) / (na * nb))
    return float(np.clip(val, -1.0, 1.0)) if math.isfinite(val) else 0.0


# ---------------------------------------------------------------------------
# DR4 Parquet Discovery & Lossless Parsing
# ---------------------------------------------------------------------------
def infer_tile_id_from_path(path: Path) -> str:
    """
    Infer DR4 tile ID safely from `.../tiles/<tile_id>/clean_lightcurves.parquet` or filename.
    Normalizes separators and `.` / `..` segments first, then uses the immediate parent directory
    of the Parquet file (or the component immediately after the LAST adjacent 'tiles' segment -
    NEVER the first!) while preserving flat `<tile_id>.parquet` filenames.
    """
    raw = str(path).replace("\\", "/")
    norm = posixpath.normpath(raw)
    parts = [pt for pt in norm.split("/") if pt and pt != "."]
    if not parts:
        return str(path.stem)
    name = parts[-1]
    parent_name = parts[-2] if len(parts) >= 2 else ""
    parent_valid = bool(parent_name) and parent_name not in (".", "..") and not parent_name.endswith(":")

    if name == "clean_lightcurves.parquet" and parent_valid and parent_name.lower() != "tiles":
        return str(parent_name)

    if len(parts) >= 3 and parts[-3].lower() == "tiles" and parent_valid and parent_name.lower() != "tiles":
        return str(parent_name)

    if (
        parent_valid
        and parent_name.lower() != "tiles"
        and name.lower().startswith(("clean_lightcurves", "shard", "part"))
    ):
        return str(parent_name)

    if name == "clean_lightcurves.parquet" and parent_valid:
        return str(parent_name)
    return str(Path(name).stem)


def discover_local_dr4_parquets(input_dir: Path) -> list[tuple[str, Path]]:
    """Find DR4 `clean_lightcurves.parquet` (or fallback `*.parquet`) files under a local directory."""
    root = Path(input_dir)
    if root.is_file() and root.suffix == ".parquet":
        return [(infer_tile_id_from_path(root), root)]
    found = sorted(root.rglob("clean_lightcurves.parquet"))
    if not found:
        found = sorted(p for p in root.rglob("*.parquet") if "detections" not in p.name.lower())
    return [(infer_tile_id_from_path(p), p) for p in found]


def parse_dr4_star_row(
    row: dict[str, Any],
    elig_cfg: EligibilityConfig,
    *,
    tile_id: str | None = None,
    cm_cfg: CommonModeConfig = CommonModeConfig(),
) -> dict[str, Any] | None:
    """
    Parse one row from live DR4 `clean_lightcurves.parquet` (schema from `dza_multitile_harvester.py`).
    Reuses frozen `gaia_dipper.eligibility.filter_and_check_eligibility`,
    `gaia_dipper.detector.classify_catalog_blend_flag`, and
    `gaia_dipper.config.is_dr4_spurious_signal` directly.
    Preserves RAW 3-band fluxes so injections & common-mode always start from raw photometry.
    """
    if "source_id" not in row or row["source_id"] is None:
        return None
    elig = filter_and_check_eligibility(row, elig_cfg)
    if not elig.eligible or elig.clean_lc is None:
        return None
    lc: CleanLightCurve = elig.clean_lc

    blend = classify_catalog_blend_flag(row)
    non_nan_reasons = [r for r in blend.get("reasons", []) if r != "ruwe=NaN"]
    if non_nan_reasons:
        return None

    ra = _clean_opt_float(row.get("ra"))
    dec = _clean_opt_float(row.get("dec"))
    g_mag = _clean_opt_float(row.get("phot_g_mean_mag"))
    if ra is None or dec is None or g_mag is None:
        return None

    t = np.asarray(lc.times, dtype=np.float64)
    g_flux = np.asarray(lc.flux, dtype=np.float64)
    g_err = np.asarray(lc.flux_err, dtype=np.float64)
    g_med = float(np.median(g_flux))
    if not math.isfinite(g_med) or g_med <= 0.0:
        return None

    n = len(t)
    if lc.bp_flux is not None and lc.bp_flux_err is not None and len(lc.bp_flux) == n:
        bp_flux: np.ndarray | None = np.asarray(lc.bp_flux, dtype=np.float64)
        bp_err: np.ndarray | None = np.asarray(lc.bp_flux_err, dtype=np.float64)
    else:
        bp_flux, bp_err = None, None

    if lc.rp_flux is not None and lc.rp_flux_err is not None and len(lc.rp_flux) == n:
        rp_flux: np.ndarray | None = np.asarray(lc.rp_flux, dtype=np.float64)
        rp_err: np.ndarray | None = np.asarray(lc.rp_flux_err, dtype=np.float64)
    else:
        rp_flux, rp_err = None, None

    bp_rp = _clean_opt_float(row.get("bp_rp"))
    ruwe = _clean_opt_float(row.get("ruwe"))
    ipd_ha = _clean_opt_float(row.get("ipd_gof_harmonic_amplitude"))
    excess = _clean_opt_float(row.get("phot_bp_rp_excess_factor"))
    sig24 = _clean_opt_float(row.get("phot_g_scanangle_sig24"))
    sig35 = _clean_opt_float(row.get("astro_scanangle_sig35"))
    spurious_flagged = bool(is_dr4_spurious_signal(sig24, sig35))

    raw_tile_val = row.get("tile_id")
    if raw_tile_val is None or isinstance(raw_tile_val, bool):
        resolved_tile = ""
    elif isinstance(raw_tile_val, (float, np.floating)) and not math.isfinite(float(raw_tile_val)):
        resolved_tile = ""
    else:
        resolved_tile = str(raw_tile_val).strip()
        if resolved_tile.lower() in ("nan", "none", "<na>"):
            resolved_tile = "" 
    if not resolved_tile:
        if tile_id and str(tile_id).strip():
            resolved_tile = str(tile_id).strip()
        else:
            cohort_str = str(row.get("cohort") or "").strip()
            resolved_tile = cohort_str.split("_")[-1] if cohort_str else "UNKNOWN_TILE"

    sid = int(lc.source_id)
    if "source_id_str" in row and row["source_id_str"] is not None:
        if str(row["source_id_str"]).strip() and str(row["source_id_str"]).strip() != str(sid):
            raise ValueError(f"Lossy source_id mismatch: int={sid} vs str={row['source_id_str']!r}")

    return {
        "source_id": sid,
        "source_id_str": str(sid),
        "tile_id": resolved_tile,
        "sky_region": compute_sky_region_id(ra, dec, region_deg=cm_cfg.sky_region_deg),
        "ra": float(ra),
        "dec": float(dec),
        "G": float(g_mag),
        "bp_rp": float(bp_rp) if bp_rp is not None else 1.0,
        "ruwe": float(ruwe) if ruwe is not None else 1.0,
        "ipd_ha": float(ipd_ha) if ipd_ha is not None else 0.0,
        "excess": float(excess) if excess is not None else 1.2,
        "phot_g_scanangle_sig24": sig24,
        "astro_scanangle_sig35": sig35,
        "spurious_signal_flagged": spurious_flagged,
        "t": t,
        "tid": np.asarray(lc.transit_id, dtype=np.int64),
        "nobs": np.asarray(lc.g_n_obs, dtype=np.int16),
        "raw_g_flux": g_flux,
        "raw_g_err": g_err,
        "raw_bp_flux": bp_flux,
        "raw_bp_err": bp_err,
        "raw_rp_flux": rp_flux,
        "raw_rp_err": rp_err,
        "data_release_provenance": str(row.get("data_release_provenance") or "DR4_PARQUET"),
    }


def _can_use_spawn_pool(n_items: int, min_items: int = 512) -> int:
    """Return safe multi-process worker count using clean `spawn` (zero fork/thread/CUDA deadlock risk)."""
    if sys.platform == "win32" or n_items < min_items:
        return 1
    max_w = max(1, int(os.environ.get("V21_MAX_WORKERS", "24")))
    nw = min(int(os.cpu_count() or 1), max_w)
    return nw if nw >= 2 else 1


def _load_one_parquet_worker(
    args: tuple[str, Path, EligibilityConfig, CommonModeConfig, int],
) -> tuple[str, list[dict[str, Any]], int, int]:
    tile_id, pq_path, elig_cfg, cm_cfg, max_rows = args
    pf = pq.ParquetFile(pq_path)
    schema_names = set(pf.schema_arrow.names)
    cols = [c for c in DR4_PARQUET_COLUMNS if c in schema_names]
    out: list[dict[str, Any]] = []
    n_rows = 0
    n_excl = 0
    for batch in pf.iter_batches(batch_size=min(4096, max_rows) if max_rows > 0 else 4096, columns=cols):
        for row in batch.to_pylist():
            n_rows += 1
            if row.get("source_id") is None:
                n_excl += 1
                continue
            parsed = parse_dr4_star_row(row, elig_cfg, tile_id=tile_id, cm_cfg=cm_cfg)
            if parsed is None:
                n_excl += 1
                continue
            out.append(parsed)
            if max_rows > 0 and len(out) >= max_rows:
                return tile_id, out, n_rows, n_excl
    return tile_id, out, n_rows, n_excl


def load_dr4_stars_from_parquets(
    tile_parquet_pairs: Sequence[tuple[str, Path]],
    elig_cfg: EligibilityConfig,
    *,
    cm_cfg: CommonModeConfig = CommonModeConfig(),
    max_rows_by_tile: dict[str, int] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Load and filter eligible DR4 stars from local `clean_lightcurves.parquet` files (spawn-parallel on Linux)."""
    stars: list[dict[str, Any]] = []
    seen_sids: set[int] = set()
    caps = max_rows_by_tile or {}
    stats = {
        "n_files": len(tile_parquet_pairs),
        "n_rows_total": 0,
        "n_eligible": 0,
        "n_ineligible_or_blend": 0,
        "n_duplicate_source_id": 0,
    }
    nw = min(_can_use_spawn_pool(len(tile_parquet_pairs), min_items=4), max(1, len(tile_parquet_pairs)))
    if nw >= 2:
        t_all = time.time()
        ctx = mp.get_context("spawn")
        work_args = [(tid, pq_p, elig_cfg, cm_cfg, int(caps.get(tid, 0))) for tid, pq_p in tile_parquet_pairs]
        with ctx.Pool(processes=nw) as pool:
            for tile_idx, (tile_id, tile_stars, n_rows, n_excl) in enumerate(
                pool.imap(_load_one_parquet_worker, work_args), start=1
            ):
                stats["n_rows_total"] += n_rows
                stats["n_ineligible_or_blend"] += n_excl
                added = 0
                for parsed in tile_stars:
                    sid = int(parsed["source_id"])
                    if sid in seen_sids:
                        stats["n_duplicate_source_id"] += 1
                        continue
                    seen_sids.add(sid)
                    stars.append(parsed)
                    stats["n_eligible"] += 1
                    added += 1
                print(
                    f"[v2.1-load/{nw}w] tile {tile_idx}/{len(tile_parquet_pairs)} ({tile_id}): "
                    f"+{added:,} eligible (total={stats['n_eligible']:,}, elapsed={time.time()-t_all:.1f}s)",
                    flush=True,
                )
        return stars, stats

    for tile_idx, (tile_id, pq_path) in enumerate(tile_parquet_pairs, start=1):
        t_tile = time.time()
        n_before = stats["n_eligible"]
        cap = int(caps.get(tile_id, 0))
        pf = pq.ParquetFile(pq_path)
        schema_names = set(pf.schema_arrow.names)
        cols = [c for c in DR4_PARQUET_COLUMNS if c in schema_names]
        tile_added = 0
        done_tile = False
        for batch in pf.iter_batches(batch_size=min(4096, cap) if cap > 0 else 4096, columns=cols):
            for row in batch.to_pylist():
                stats["n_rows_total"] += 1
                raw_sid = row.get("source_id")
                if raw_sid is None:
                    stats["n_ineligible_or_blend"] += 1
                    continue
                sid = int(raw_sid)
                if sid in seen_sids:
                    stats["n_duplicate_source_id"] += 1
                    continue
                parsed = parse_dr4_star_row(row, elig_cfg, tile_id=tile_id, cm_cfg=cm_cfg)
                if parsed is None:
                    stats["n_ineligible_or_blend"] += 1
                    continue
                seen_sids.add(sid)
                stars.append(parsed)
                stats["n_eligible"] += 1
                tile_added += 1
                if cap > 0 and tile_added >= cap:
                    done_tile = True
                    break
            if done_tile:
                break
        if len(tile_parquet_pairs) >= 4:
            print(
                f"[v2.1-load] tile {tile_idx}/{len(tile_parquet_pairs)} ({tile_id}): "
                f"+{stats['n_eligible'] - n_before:,} eligible (total={stats['n_eligible']:,}, "
                f"dt={time.time()-t_tile:.1f}s)",
                flush=True,
            )
    return stars, stats


# ---------------------------------------------------------------------------
# 4-Way Strictly Disjoint Sky-Tile Split + Cross-Split Angular Guard (>=1.0 deg)
# ---------------------------------------------------------------------------
def min_cross_split_separation_deg(stars: Sequence[dict[str, Any]]) -> float:
    """Exact minimum angular separation (degrees) between any two stars in different splits."""
    if len(stars) < 2:
        return float("inf")
    ra = np.array([float(s["ra"]) for s in stars], dtype=np.float64)
    dec = np.array([float(s["dec"]) for s in stars], dtype=np.float64)
    splits = np.array([str(s["split"]) for s in stars], dtype=object)
    xyz = radec_to_unit_xyz(ra, dec)

    min_chord = float("inf")
    for sp in SPLIT_NAMES:
        mask_s = splits == sp
        mask_o = ~mask_s
        if not np.any(mask_s) or not np.any(mask_o):
            continue
        tree = cKDTree(xyz[mask_o])
        dists, _ = tree.query(xyz[mask_s], k=1)
        dmin = float(np.min(dists))
        if dmin < min_chord:
            min_chord = dmin
    if not math.isfinite(min_chord):
        return float("inf")
    angle_rad = 2.0 * math.asin(float(np.clip(min_chord / 2.0, 0.0, 1.0)))
    return float(math.degrees(angle_rad))


def _hash_unit_to_uniform(seed: int, unit_key: str) -> float:
    """Deterministic inventory-independent hash in [0.0, 1.0) from `sha256(f"{seed}:{unit_key}")`."""
    digest = hashlib.sha256(f"{int(seed)}:{unit_key}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") / float(1 << 64)


def _allocate_unit_counts(n_units: int, fractions: tuple[float, float, float, float]) -> tuple[int, int, int, int]:
    """Deterministic proportional allocation giving >= 1 unit per split whenever n_units >= 4."""
    if n_units < 4:
        raise SplitIntegrityError(
            f"4-way disjoint split requires at least 4 distinct sky tiles/blocks, got {n_units}"
        )
    if not math.isclose(sum(fractions), 1.0, abs_tol=1e-6) or any(f <= 0.0 for f in fractions):
        raise ValueError(f"Split fractions must be positive and sum to 1.0, got {fractions}")
    rem = n_units - 4
    raw = [rem * f for f in fractions]
    base = [1 + int(math.floor(x)) for x in raw]
    leftover = n_units - sum(base)
    order = sorted(range(4), key=lambda k: -(raw[k] - math.floor(raw[k])))
    for k in order[:leftover]:
        base[k] += 1
    return base[0], base[1], base[2], base[3]


def assign_4way_disjoint_splits(
    stars: Sequence[dict[str, Any]],
    cfg: SplitConfig4Way = SplitConfig4Way(),
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    """
    Partition stars into 4 strictly disjoint sky-tile / sky-block splits:
      TRAIN, VAL_SELECT, VAL_CAL, HOLDOUT_TEST
    using inventory-independent `sha256(f"{seed}:{tile_id}")` bucket thresholds
    (with deterministic empty-split fallback rebalancing ONLY on tiny `< 10`-unit
    synthetic fixtures), and quarantine ANY cross-split neighbor pair within
    `< cfg.guard_deg` (default 1.0 deg).
    """
    if not stars:
        raise SplitIntegrityError("Cannot assign 4-way splits on empty star list")
    if not math.isclose(sum(cfg.fractions), 1.0, abs_tol=1e-6) or any(f <= 0.0 for f in cfg.fractions):
        raise ValueError(f"Split fractions must be positive and sum to 1.0, got {cfg.fractions}")

    work = [dict(s) for s in stars]
    ra_arr = np.array([float(s["ra"]) for s in work], dtype=np.float64)
    dec_arr = np.array([float(s["dec"]) for s in work], dtype=np.float64)
    if not (np.all(np.isfinite(ra_arr)) and np.all(np.isfinite(dec_arr))):
        raise ValueError("Non-finite ra/dec encountered in assign_4way_disjoint_splits")

    seen_ids: set[int] = set()
    deduped: list[dict[str, Any]] = []
    for s in work:
        sid = int(s["source_id"])
        if sid in seen_ids:
            continue
        seen_ids.add(sid)
        deduped.append(s)
    work = deduped
    ra_arr = np.array([float(s["ra"]) for s in work], dtype=np.float64)
    dec_arr = np.array([float(s["dec"]) for s in work], dtype=np.float64)

    eff_block_deg = max(float(cfg.block_size_deg), 2.5 * float(cfg.guard_deg)) if cfg.guard_deg > 0 else float(cfg.block_size_deg)
    sky_blocks = compute_sky_block_ids(ra_arr, dec_arr, block_size_deg=eff_block_deg)
    for s, blk in zip(work, sky_blocks):
        s["sky_block"] = str(blk)

    distinct_tiles = sorted({str(s.get("tile_id") or "").strip() for s in work if str(s.get("tile_id") or "").strip()})
    use_tiles = (
        cfg.split_by == "tile"
        and len(distinct_tiles) >= 4
        and all(bool(str(s.get("tile_id") or "").strip()) for s in work)
    )
    unit_kind = "tile_id" if use_tiles else "sky_block"
    for s in work:
        if use_tiles:
            clean_tid = str(s["tile_id"]).strip()
            s["tile_id"] = clean_tid
            s["split_unit"] = clean_tid
        else:
            s["split_unit"] = str(s["sky_block"])

    unique_units = sorted({str(s["split_unit"]) for s in work})
    if len(unique_units) < 4:
        raise SplitIntegrityError(
            f"4-way disjoint split requires at least 4 distinct sky tiles/blocks, got {len(unique_units)}"
        )

    f_tr, f_vs, f_vc, _ = cfg.fractions
    e0 = float(f_tr)
    e1 = float(f_tr + f_vs)
    e2 = float(f_tr + f_vs + f_vc)

    split_buckets: dict[SplitName4, list[str]] = {sp: [] for sp in SPLIT_NAMES}
    unit_hashes: dict[str, float] = {}
    for u in unique_units:
        h_key = u if unit_kind == "tile_id" else f"{unit_kind}:{u}"
        hv = _hash_unit_to_uniform(cfg.seed, h_key)
        unit_hashes[u] = hv
        if hv < e0:
            sp_assigned: SplitName4 = "TRAIN"
        elif hv < e1:
            sp_assigned = "VAL_SELECT"
        elif hv < e2:
            sp_assigned = "VAL_CAL"
        else:
            sp_assigned = "HOLDOUT_TEST"
        split_buckets[sp_assigned].append(u)

    rebalanced_empty_splits = False
    empty_splits = [sp for sp in SPLIT_NAMES if len(split_buckets[sp]) == 0]
    if empty_splits:
        if len(unique_units) < 10:
            rebalanced_empty_splits = True
            target_mids: dict[SplitName4, float] = {
                "TRAIN": 0.5 * e0,
                "VAL_SELECT": 0.5 * (e0 + e1),
                "VAL_CAL": 0.5 * (e1 + e2),
                "HOLDOUT_TEST": 0.5 * (e2 + 1.0),
            }
            for empty_sp in empty_splits:
                donors = [sp for sp in SPLIT_NAMES if len(split_buckets[sp]) >= 2]
                donor_sp = max(
                    donors,
                    key=lambda sp: (len(split_buckets[sp]), -SPLIT_NAMES.index(sp)),
                )
                mid = target_mids[empty_sp]
                chosen_u = min(split_buckets[donor_sp], key=lambda u: (abs(unit_hashes[u] - mid), u))
                split_buckets[donor_sp].remove(chosen_u)
                split_buckets[empty_sp].append(chosen_u)
        else:
            raise SplitIntegrityError(
                f"Deterministic sha256 bucket split left empty split(s) {empty_splits} "
                f"for {len(unique_units)} {unit_kind}s with seed={cfg.seed}; "
                "use another seed or add sky units rather than silently rebalancing >=10 units."
            )

    unit_to_split: dict[str, SplitName4] = {}
    for sp_name in SPLIT_NAMES:
        for u in split_buckets[sp_name]:
            unit_to_split[u] = sp_name

    for s in work:
        s["split"] = unit_to_split[str(s["split_unit"])]

    n = len(work)
    guard_mask = np.zeros(n, dtype=bool)
    if cfg.guard_deg > 0.0 and n >= 2:
        xyz = radec_to_unit_xyz(ra_arr, dec_arr)
        guard_chord = 2.0 * math.sin(math.radians(float(cfg.guard_deg)) / 2.0)
        splits_arr = np.array([str(s["split"]) for s in work], dtype=object)
        for sp_name in SPLIT_NAMES:
            idx_s = np.where(splits_arr == sp_name)[0]
            idx_o = np.where(splits_arr != sp_name)[0]
            if len(idx_s) == 0 or len(idx_o) == 0:
                continue
            tree = cKDTree(xyz[idx_o])
            dists, _ = tree.query(xyz[idx_s], k=1)
            too_close = dists < guard_chord
            if np.any(too_close):
                guard_mask[idx_s[too_close]] = True

    assigned = [s for s, gm in zip(work, guard_mask) if not gm]
    guard_excluded = [s for s, gm in zip(work, guard_mask) if gm]

    split_sids: dict[str, set[int]] = {sp: set() for sp in SPLIT_NAMES}
    split_units: dict[str, set[str]] = {sp: set() for sp in SPLIT_NAMES}
    for s in assigned:
        sp = str(s["split"])
        split_sids[sp].add(int(s["source_id"]))
        split_units[sp].add(str(s["split_unit"]))

    for i, sp1 in enumerate(SPLIT_NAMES):
        if len(split_sids[sp1]) == 0:
            raise SplitIntegrityError(
                f"Split '{sp1}' became empty after guard_deg={cfg.guard_deg} quarantine! "
                "Ensure tiles/blocks are larger than 2*guard_deg or supply more sky regions."
            )
        for sp2 in SPLIT_NAMES[i + 1 :]:
            if split_sids[sp1] & split_sids[sp2]:
                raise SplitIntegrityError(f"source_id overlap between {sp1} and {sp2}")
            if split_units[sp1] & split_units[sp2]:
                raise SplitIntegrityError(f"{unit_kind} overlap between {sp1} and {sp2}")

    actual_min_sep_deg = min_cross_split_separation_deg(assigned)
    if cfg.guard_deg > 0.0 and actual_min_sep_deg < float(cfg.guard_deg) - 1e-6:
        raise SplitIntegrityError(
            f"Cross-split guard violation: min sep {actual_min_sep_deg:.6f} deg < {cfg.guard_deg:.6f} deg"
        )

    manifest = {
        "split_config": cfg.to_dict(),
        "unit_kind": unit_kind,
        "assignment_policy": (
            "deterministic_sha256_bucket_small_fixture_rebalanced"
            if rebalanced_empty_splits
            else "deterministic_sha256_bucket"
        ),
        "rebalanced_empty_splits": bool(rebalanced_empty_splits),
        "effective_block_size_deg": float(eff_block_deg),
        "n_input_stars": int(len(work)),
        "n_assigned_stars": int(len(assigned)),
        "n_guard_excluded": int(len(guard_excluded)),
        "min_cross_split_separation_deg": round(float(actual_min_sep_deg), 6)
        if math.isfinite(actual_min_sep_deg)
        else None,
        "splits": {
            sp: {
                "n_stars": int(len(split_sids[sp])),
                "n_units": int(len(split_units[sp])),
                "units": sorted(split_units[sp]),
            }
            for sp in SPLIT_NAMES
        },
    }
    return assigned, guard_excluded, manifest

# ---------------------------------------------------------------------------
# Leak-Free TRAIN-Only Stratified Common-Mode Model with Exact LOO Exclusion
# ---------------------------------------------------------------------------
def _normalize_raw_band(
    flux: np.ndarray | None,
    err: np.ndarray | None,
    n: int,
    *,
    max_rel_err: float = 0.15,
    min_valid: int = 10,
) -> tuple[np.ndarray, np.ndarray, float]:
    if flux is None or err is None or len(flux) != n or len(err) != n:
        nan_arr = np.full(n, np.nan, dtype=np.float32)
        return nan_arr, nan_arr.copy(), float("nan")
    f64 = np.asarray(flux, dtype=np.float64)
    e64 = np.asarray(err, dtype=np.float64)
    ok = (
        np.isfinite(f64)
        & np.isfinite(e64)
        & (f64 > 0.0)
        & (e64 > 0.0)
        & ((e64 / np.maximum(f64, 1e-12)) <= max_rel_err)
    )
    if int(np.sum(ok)) < min_valid:
        nan_arr = np.full(n, np.nan, dtype=np.float32)
        return nan_arr, nan_arr.copy(), float("nan")
    med = float(np.median(f64[ok]))
    if not math.isfinite(med) or med <= 0.0:
        nan_arr = np.full(n, np.nan, dtype=np.float32)
        return nan_arr, nan_arr.copy(), float("nan")
    rel_f = np.full(n, np.nan, dtype=np.float32)
    rel_e = np.full(n, np.nan, dtype=np.float32)
    rel_f[ok] = ((f64[ok] - med) / med).astype(np.float32)
    rel_e[ok] = (e64[ok] / med).astype(np.float32)
    return rel_f, rel_e, med


def _normalize_raw_g(flux: np.ndarray, err: np.ndarray) -> tuple[np.ndarray, np.ndarray, float]:
    f64 = np.asarray(flux, dtype=np.float64)
    e64 = np.asarray(err, dtype=np.float64)
    med = float(np.median(f64))
    if not math.isfinite(med) or med <= 0.0:
        med = 1.0
    rel_g = ((f64 - med) / med).astype(np.float32)
    rel_ge = (e64 / med).astype(np.float32)
    return rel_g, rel_ge, med


class _StratumTemplate:
    """One stratified common-mode template table with fast sorted-SID exact LOO recomputation."""

    def __init__(
        self,
        keys: np.ndarray,
        g_med: np.ndarray,
        g_mad: np.ndarray,
        bp_med: np.ndarray,
        rp_med: np.ndarray,
        bin_n_stars: np.ndarray,
        *,
        min_stars: int,
        bin_n_bp_stars: np.ndarray | None = None,
        bin_n_rp_stars: np.ndarray | None = None,
        loo_offsets: np.ndarray | None = None,
        loo_sids: np.ndarray | None = None,
        loo_g: np.ndarray | None = None,
        loo_bp: np.ndarray | None = None,
        loo_rp: np.ndarray | None = None,
    ) -> None:
        self.keys = keys
        self.g_med = g_med
        self.g_mad = g_mad
        self.bp_med = bp_med
        self.rp_med = rp_med
        self.bin_n_stars = bin_n_stars
        self.bin_n_bp_stars = bin_n_bp_stars if bin_n_bp_stars is not None else np.zeros_like(bin_n_stars)
        self.bin_n_rp_stars = bin_n_rp_stars if bin_n_rp_stars is not None else np.zeros_like(bin_n_stars)
        self.min_stars = int(min_stars)
        self.loo_offsets = loo_offsets
        self.loo_sids = loo_sids
        self.loo_g = loo_g
        self.loo_bp = loo_bp
        self.loo_rp = loo_rp

    @classmethod
    def build(
        cls,
        bins_list: list[np.ndarray],
        sids_list: list[np.ndarray],
        g_list: list[np.ndarray],
        bp_list: list[np.ndarray],
        rp_list: list[np.ndarray],
        *,
        min_stars: int,
        keep_loo_arrays: bool = True,
    ) -> "_StratumTemplate":
        if not bins_list:
            ei = np.array([], dtype=np.int64)
            ef = np.array([], dtype=np.float32)
            return cls(ei, ef, ef, ef, ef, ei, min_stars=min_stars, bin_n_bp_stars=ei, bin_n_rp_stars=ei)

        all_b = np.concatenate(bins_list).astype(np.int64, copy=False)
        all_sid = np.concatenate(sids_list).astype(np.int64, copy=False)
        all_g = np.concatenate(g_list).astype(np.float32, copy=False)
        all_bp = np.concatenate(bp_list).astype(np.float32, copy=False)
        all_rp = np.concatenate(rp_list).astype(np.float32, copy=False)

        order = np.argsort(all_b, kind="mergesort")
        sb = all_b[order]
        ssid = all_sid[order]
        sg = all_g[order]
        sbp = all_bp[order]
        srp = all_rp[order]

        uniq_b, starts, counts = np.unique(sb, return_index=True, return_counts=True)

        keys: list[int] = []
        g_meds: list[float] = []
        g_mads: list[float] = []
        bp_meds: list[float] = []
        rp_meds: list[float] = []
        n_stars_out: list[int] = []
        n_bp_stars_out: list[int] = []
        n_rp_stars_out: list[int] = []
        kept_slices: list[tuple[int, int]] = []

        for bi, st, cnt in zip(uniq_b, starts, counts):
            st_i = int(st)
            en_i = st_i + int(cnt)
            sids_slice = ssid[st_i:en_i]
            distinct_stars = int(len(np.unique(sids_slice)))
            if distinct_stars < min_stars:
                continue
            gv = sg[st_i:en_i].astype(np.float64)
            med = float(np.median(gv))
            mad = float(1.4826 * np.median(np.abs(gv - med)))
            bp_raw = sbp[st_i:en_i].astype(np.float64)
            bp_ok = np.isfinite(bp_raw)
            n_bp_stars = int(len(np.unique(sids_slice[bp_ok]))) if np.any(bp_ok) else 0
            rp_raw = srp[st_i:en_i].astype(np.float64)
            rp_ok = np.isfinite(rp_raw)
            n_rp_stars = int(len(np.unique(sids_slice[rp_ok]))) if np.any(rp_ok) else 0
            keys.append(int(bi))
            g_meds.append(med)
            g_mads.append(mad)
            bp_meds.append(float(np.median(bp_raw[bp_ok])) if n_bp_stars >= min_stars else 0.0)
            rp_meds.append(float(np.median(rp_raw[rp_ok])) if n_rp_stars >= min_stars else 0.0)
            n_stars_out.append(distinct_stars)
            n_bp_stars_out.append(n_bp_stars)
            n_rp_stars_out.append(n_rp_stars)
            kept_slices.append((st_i, en_i))

        if not keys:
            ei = np.array([], dtype=np.int64)
            ef = np.array([], dtype=np.float32)
            return cls(ei, ef, ef, ef, ef, ei, min_stars=min_stars, bin_n_bp_stars=ei, bin_n_rp_stars=ei)

        loo_offsets = loo_sids = loo_g = loo_bp = loo_rp = None
        if keep_loo_arrays:
            tot_pts = sum(en - st for st, en in kept_slices)
            loo_offsets = np.zeros(len(kept_slices) + 1, dtype=np.int64)
            loo_sids = np.empty(tot_pts, dtype=np.int64)
            loo_g = np.empty(tot_pts, dtype=np.float32)
            loo_bp = np.empty(tot_pts, dtype=np.float32)
            loo_rp = np.empty(tot_pts, dtype=np.float32)
            pos = 0
            for idx_k, (st_i, en_i) in enumerate(kept_slices):
                ln = en_i - st_i
                # Sort entries within each bin by source_id for O(log m) exact LOO lookup
                ord_sid = np.argsort(ssid[st_i:en_i], kind="mergesort")
                loo_sids[pos : pos + ln] = ssid[st_i:en_i][ord_sid]
                loo_g[pos : pos + ln] = sg[st_i:en_i][ord_sid]
                loo_bp[pos : pos + ln] = sbp[st_i:en_i][ord_sid]
                loo_rp[pos : pos + ln] = srp[st_i:en_i][ord_sid]
                pos += ln
                loo_offsets[idx_k + 1] = pos

        return cls(
            np.asarray(keys, dtype=np.int64),
            np.asarray(g_meds, dtype=np.float32),
            np.asarray(g_mads, dtype=np.float32),
            np.asarray(bp_meds, dtype=np.float32),
            np.asarray(rp_meds, dtype=np.float32),
            np.asarray(n_stars_out, dtype=np.int64),
            min_stars=min_stars,
            bin_n_bp_stars=np.asarray(n_bp_stars_out, dtype=np.int64),
            bin_n_rp_stars=np.asarray(n_rp_stars_out, dtype=np.int64),
            loo_offsets=loo_offsets,
            loo_sids=loo_sids,
            loo_g=loo_g,
            loo_bp=loo_bp,
            loo_rp=loo_rp,
        )

    def lookup_at_index(
        self,
        k: int,
        *,
        exclude_source_id: int | None = None,
    ) -> tuple[bool, float, float, float, float]:
        """Exact single-bin lookup at sorted index `k`, with O(log m) sorted-SID exact LOO."""
        if exclude_source_id is None or self.loo_offsets is None or self.loo_sids is None:
            return (
                True,
                float(self.g_med[k]),
                float(self.bp_med[k]),
                float(self.rp_med[k]),
                float(self.g_mad[k]),
            )
        a = int(self.loo_offsets[k])
        b = int(self.loo_offsets[k + 1])
        sids_bin = self.loo_sids[a:b]
        ex_sid = int(exclude_source_id)
        lo = int(np.searchsorted(sids_bin, ex_sid, side="left"))
        if lo >= len(sids_bin) or int(sids_bin[lo]) != ex_sid:
            return (
                True,
                float(self.g_med[k]),
                float(self.bp_med[k]),
                float(self.rp_med[k]),
                float(self.g_mad[k]),
            )
        hi = int(np.searchsorted(sids_bin, ex_sid, side="right"))
        if int(self.bin_n_stars[k]) - 1 < self.min_stars:
            return False, 0.0, 0.0, 0.0, 0.0

        assert self.loo_g is not None and self.loo_bp is not None and self.loo_rp is not None
        g_slice = self.loo_g[a:b]
        gv = np.concatenate((g_slice[:lo], g_slice[hi:])).astype(np.float64)
        if len(gv) == 0:
            return False, 0.0, 0.0, 0.0, 0.0
        med = float(np.median(gv))
        mad = float(1.4826 * np.median(np.abs(gv - med)))

        bp_slice = self.loo_bp[a:b]
        ex_has_bp = bool(np.any(np.isfinite(bp_slice[lo:hi])))
        rem_bp_stars = int(self.bin_n_bp_stars[k]) - (1 if ex_has_bp else 0)
        if rem_bp_stars >= self.min_stars:
            bp_rem = np.concatenate((bp_slice[:lo], bp_slice[hi:])).astype(np.float64)
            bp_ok = np.isfinite(bp_rem)
            bp_val = float(np.median(bp_rem[bp_ok])) if np.any(bp_ok) else 0.0
        else:
            bp_val = 0.0

        rp_slice = self.loo_rp[a:b]
        ex_has_rp = bool(np.any(np.isfinite(rp_slice[lo:hi])))
        rem_rp_stars = int(self.bin_n_rp_stars[k]) - (1 if ex_has_rp else 0)
        if rem_rp_stars >= self.min_stars:
            rp_rem = np.concatenate((rp_slice[:lo], rp_slice[hi:])).astype(np.float64)
            rp_ok = np.isfinite(rp_rem)
            rp_val = float(np.median(rp_rem[rp_ok])) if np.any(rp_ok) else 0.0
        else:
            rp_val = 0.0

        return True, med, bp_val, rp_val, mad

    def lookup_bins(
        self,
        b_ids: np.ndarray,
        *,
        exclude_source_id: int | None = None,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """Return (found_mask, cm_g, cm_bp, cm_rp, cm_mad), excluding `exclude_source_id` exactly if needed."""
        n = len(b_ids)
        found = np.zeros(n, dtype=bool)
        cm_g = np.zeros(n, dtype=np.float32)
        cm_bp = np.zeros(n, dtype=np.float32)
        cm_rp = np.zeros(n, dtype=np.float32)
        cm_mad = np.zeros(n, dtype=np.float32)
        if len(self.keys) == 0 or n == 0:
            return found, cm_g, cm_bp, cm_rp, cm_mad

        pos = np.searchsorted(self.keys, b_ids)
        safe_pos = np.minimum(pos, len(self.keys) - 1)
        hit = (pos < len(self.keys)) & (self.keys[safe_pos] == b_ids)
        if not np.any(hit):
            return found, cm_g, cm_bp, cm_rp, cm_mad

        if exclude_source_id is None or self.loo_offsets is None or self.loo_sids is None:
            hpos = pos[hit]
            found[hit] = True
            cm_g[hit] = self.g_med[hpos]
            cm_bp[hit] = self.bp_med[hpos]
            cm_rp[hit] = self.rp_med[hpos]
            cm_mad[hit] = self.g_mad[hpos]
            return found, cm_g, cm_bp, cm_rp, cm_mad

        hit_indices = np.where(hit)[0]
        for idx_pt in hit_indices:
            k = int(pos[idx_pt])
            ok_k, g_v, bp_v, rp_v, mad_v = self.lookup_at_index(k, exclude_source_id=exclude_source_id)
            if ok_k:
                found[idx_pt] = True
                cm_g[idx_pt] = np.float32(g_v)
                cm_bp[idx_pt] = np.float32(bp_v)
                cm_rp[idx_pt] = np.float32(rp_v)
                cm_mad[idx_pt] = np.float32(mad_v)

        return found, cm_g, cm_bp, cm_rp, cm_mad


class CommonModeModel:
    """
    Leak-free, TRAIN-only multi-scale Common-Mode detrending model:
      - Accepts ONLY `split == 'TRAIN'` stars in `fit()` (fail-closed!).
      - 6-tier coverage hierarchy (ALL strictly TRAIN-only with EXACT LOO self-exclusion):
          1. Fine 72-min (`bin_size_days`) `(sky_region, mag_bin)`
          2. Fine 72-min `('GLOBAL', mag_bin)`
          3. Fine 72-min `('GLOBAL', 'ALL_G')`
          4. Coarse 6-hr (`coarse_bin_size_days` = 1 Gaia spin revolution) `('GLOBAL', mag_bin)`
          5. Coarse 6-hr `('GLOBAL', 'ALL_G')`
          6. Bounded linear temporal interpolation (`<= max_interp_gap_days`) between
             bracketing valid TRAIN-only 6-hr bins (excluding `source_id` from BOTH brackets!).
      - Recomputes the non-worsening MAD guard FRESHLY on every raw light curve
        passed to `apply_to_lightcurve()` (guaranteeing post-injection recomputation!).
    """

    def __init__(self, cfg: CommonModeConfig = CommonModeConfig()) -> None:
        self.cfg = cfg
        self.regional_templates: dict[tuple[str, str], _StratumTemplate] = {}
        self.global_mag_templates: dict[str, _StratumTemplate] = {}
        self.global_all_template: _StratumTemplate | None = None
        self.coarse_global_mag_templates: dict[str, _StratumTemplate] = {}
        self.coarse_global_all_template: _StratumTemplate | None = None
        self.train_contributor_ids: set[int] = set()
        self.train_source_ids_seen: set[int] = set()
        self.summary: dict[str, Any] = {}

    def fit(self, train_stars: Sequence[dict[str, Any]]) -> "CommonModeModel":
        """Fit multi-scale common-mode templates STRICTLY on quiet TRAIN stars."""
        if not train_stars:
            raise ValueError("CommonModeModel.fit() requires non-empty TRAIN stars")
        for s in train_stars:
            sp = s.get("split")
            if sp != "TRAIN":
                raise ValueError(
                    f"LEAKAGE BLOCKED: CommonModeModel.fit() received non-TRAIN star "
                    f"(source_id={s.get('source_id')}, split={sp!r})!"
                )

        bin_size = float(self.cfg.bin_size_days)
        coarse_size = float(self.cfg.coarse_bin_size_days)
        reg_acc: dict[tuple[str, str], tuple[list[np.ndarray], list[np.ndarray], list[np.ndarray], list[np.ndarray], list[np.ndarray]]] = {}
        gmag_acc: dict[str, tuple[list[np.ndarray], list[np.ndarray], list[np.ndarray], list[np.ndarray], list[np.ndarray]]] = {}
        gall_acc: tuple[list[np.ndarray], list[np.ndarray], list[np.ndarray], list[np.ndarray], list[np.ndarray]] = ([], [], [], [], [])
        cgmag_acc: dict[str, tuple[list[np.ndarray], list[np.ndarray], list[np.ndarray], list[np.ndarray], list[np.ndarray]]] = {}
        cgall_acc: tuple[list[np.ndarray], list[np.ndarray], list[np.ndarray], list[np.ndarray], list[np.ndarray]] = ([], [], [], [], [])

        self.train_contributor_ids = set()
        self.train_source_ids_seen = {int(s["source_id"]) for s in train_stars}
        n_quiet = 0

        for s in train_stars:
            if s.get("spurious_signal_flagged"):
                continue
            g_mag = float(s["G"])
            if g_mag > self.cfg.max_g_mag_for_template:
                continue
            rel_g, _, _ = _normalize_raw_g(s["raw_g_flux"], s["raw_g_err"])
            mad_g = robust_mad(rel_g)
            if not (math.isfinite(mad_g) and mad_g < self.cfg.quiet_mad_max):
                continue

            t_arr = np.asarray(s["t"], dtype=np.float64)
            n = len(t_arr)
            rel_bp, _, _ = _normalize_raw_band(s.get("raw_bp_flux"), s.get("raw_bp_err"), n)
            rel_rp, _, _ = _normalize_raw_band(s.get("raw_rp_flux"), s.get("raw_rp_err"), n)
            b_ids = np.rint(t_arr / bin_size).astype(np.int64)
            cb_ids = np.rint(t_arr / coarse_size).astype(np.int64)
            sid = int(s["source_id"])
            sid_arr = np.full(n, sid, dtype=np.int64)

            region = str(s.get("sky_region") or compute_sky_region_id(float(s["ra"]), float(s["dec"]), self.cfg.sky_region_deg))
            mbin = mag_bin_label(g_mag)

            rkey = (region, mbin)
            if rkey not in reg_acc:
                reg_acc[rkey] = ([], [], [], [], [])
            for lst, arr in zip(reg_acc[rkey], (b_ids, sid_arr, rel_g, rel_bp, rel_rp)):
                lst.append(arr)

            if mbin not in gmag_acc:
                gmag_acc[mbin] = ([], [], [], [], [])
            for lst, arr in zip(gmag_acc[mbin], (b_ids, sid_arr, rel_g, rel_bp, rel_rp)):
                lst.append(arr)

            for lst, arr in zip(gall_acc, (b_ids, sid_arr, rel_g, rel_bp, rel_rp)):
                lst.append(arr)

            if coarse_size > bin_size:
                if mbin not in cgmag_acc:
                    cgmag_acc[mbin] = ([], [], [], [], [])
                for lst, arr in zip(cgmag_acc[mbin], (cb_ids, sid_arr, rel_g, rel_bp, rel_rp)):
                    lst.append(arr)
                for lst, arr in zip(cgall_acc, (cb_ids, sid_arr, rel_g, rel_bp, rel_rp)):
                    lst.append(arr)

            self.train_contributor_ids.add(sid)
            n_quiet += 1

        self.regional_templates = {
            k: _StratumTemplate.build(*v, min_stars=self.cfg.min_stars_per_bin, keep_loo_arrays=True)
            for k, v in reg_acc.items()
        }
        self.global_mag_templates = {
            k: _StratumTemplate.build(*v, min_stars=self.cfg.min_stars_per_bin, keep_loo_arrays=True)
            for k, v in gmag_acc.items()
        }
        self.global_all_template = _StratumTemplate.build(
            *gall_acc, min_stars=self.cfg.min_stars_per_bin, keep_loo_arrays=True
        )
        if coarse_size > bin_size:
            self.coarse_global_mag_templates = {
                k: _StratumTemplate.build(*v, min_stars=self.cfg.min_stars_per_bin, keep_loo_arrays=True)
                for k, v in cgmag_acc.items()
            }
            self.coarse_global_all_template = _StratumTemplate.build(
                *cgall_acc, min_stars=self.cfg.min_stars_per_bin, keep_loo_arrays=True
            )
        else:
            self.coarse_global_mag_templates = {}
            self.coarse_global_all_template = None

        n_coarse_all = int(len(self.coarse_global_all_template.keys)) if self.coarse_global_all_template is not None else 0
        coarse_span_frac = 0.0
        if self.coarse_global_all_template is not None and n_coarse_all >= 2:
            span_slots = int(self.coarse_global_all_template.keys[-1] - self.coarse_global_all_template.keys[0] + 1)
            coarse_span_frac = round(float(n_coarse_all / max(span_slots, 1)), 4)

        self.summary = {
            "n_train_stars_input": int(len(train_stars)),
            "n_quiet_train_contributors": int(n_quiet),
            "n_regional_strata": int(sum(1 for t in self.regional_templates.values() if len(t.keys) > 0)),
            "n_regional_bins_total": int(sum(len(t.keys) for t in self.regional_templates.values())),
            "n_global_mag_bins": {k: int(len(v.keys)) for k, v in self.global_mag_templates.items()},
            "n_global_all_bins": int(len(self.global_all_template.keys)) if self.global_all_template else 0,
            "coarse_bin_size_days": float(coarse_size),
            "max_interp_gap_days": float(self.cfg.max_interp_gap_days),
            "n_coarse_global_mag_bins": {k: int(len(v.keys)) for k, v in self.coarse_global_mag_templates.items()},
            "n_coarse_global_all_bins": n_coarse_all,
            "coarse_mission_bin_occupancy": coarse_span_frac,
            "strict_train_only": True,
            "strict_loo_self_exclusion": True,
        }
        return self

    def lookup_for_star_with_tiers(
        self,
        t: np.ndarray,
        g_mag: float,
        sky_region: str,
        source_id: int,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """
        Look up (cm_g, cm_bp, cm_rp, cm_mad, cm_covered_mask, cm_tier_mask) from TRAIN-only
        multi-scale templates with EXACT LOO self-exclusion at EVERY tier (including Tier 6 interpolation).
        """
        t64 = np.asarray(t, dtype=np.float64)
        n = len(t64)
        b_ids = np.rint(t64 / float(self.cfg.bin_size_days)).astype(np.int64)
        coarse_dt = float(self.cfg.coarse_bin_size_days)
        cb_ids = np.rint(t64 / coarse_dt).astype(np.int64) if coarse_dt > 0.0 else b_ids
        excl_sid = int(source_id) if int(source_id) in self.train_contributor_ids else None

        cm_g = np.zeros(n, dtype=np.float32)
        cm_bp = np.zeros(n, dtype=np.float32)
        cm_rp = np.zeros(n, dtype=np.float32)
        cm_mad = np.zeros(n, dtype=np.float32)
        filled = np.zeros(n, dtype=bool)
        tier = np.zeros(n, dtype=np.int8)

        mbin = mag_bin_label(float(g_mag))
        fine_candidates: list[tuple[int, _StratumTemplate | None, np.ndarray]] = [
            (1, self.regional_templates.get((str(sky_region), mbin)), b_ids),
            (2, self.global_mag_templates.get(mbin), b_ids),
            (3, self.global_all_template, b_ids),
            (4, self.coarse_global_mag_templates.get(mbin), cb_ids),
            (5, self.coarse_global_all_template, cb_ids),
        ]
        for tier_id, tpl, query_bins in fine_candidates:
            if tpl is None or len(tpl.keys) == 0:
                continue
            rem_idx = np.where(~filled)[0]
            if len(rem_idx) == 0:
                break
            f_sub, g_sub, bp_sub, rp_sub, mad_sub = tpl.lookup_bins(
                query_bins[rem_idx], exclude_source_id=excl_sid
            )
            if np.any(f_sub):
                hit_idx = rem_idx[f_sub]
                cm_g[hit_idx] = g_sub[f_sub]
                cm_bp[hit_idx] = bp_sub[f_sub]
                cm_rp[hit_idx] = rp_sub[f_sub]
                cm_mad[hit_idx] = mad_sub[f_sub]
                filled[hit_idx] = True
                tier[hit_idx] = np.int8(tier_id)

        # Tier 6: Bounded linear temporal interpolation on TRAIN-only coarse 6-hr template
        # (EXACT LOO: excludes `excl_sid` from BOTH bracketing bins!)
        max_gap = float(self.cfg.max_interp_gap_days)
        interp_tpl = self.coarse_global_all_template if (self.coarse_global_all_template is not None and len(self.coarse_global_all_template.keys) >= 2) else self.global_all_template
        interp_dt = coarse_dt if (interp_tpl is self.coarse_global_all_template) else float(self.cfg.bin_size_days)
        if max_gap > 0.0 and interp_tpl is not None and len(interp_tpl.keys) >= 2 and np.any(~filled):
            rem_idx = np.where(~filled)[0]
            key_times = interp_tpl.keys.astype(np.float64) * interp_dt
            n_keys = len(key_times)
            r_positions = np.searchsorted(key_times, t64[rem_idx], side="right")

            for idx_pt, r0 in zip(rem_idx, r_positions):
                tq = float(t64[idx_pt])
                r_pos = int(r0)
                l_pos = r_pos - 1
                if l_pos < 0 or r_pos >= n_keys:
                    continue
                if excl_sid is None:
                    tl = float(key_times[l_pos])
                    tr = float(key_times[r_pos])
                    span = tr - tl
                    if span <= 0.0 or span > max_gap:
                        continue
                    w = (tq - tl) / span
                    cm_g[idx_pt] = np.float32((1.0 - w) * float(interp_tpl.g_med[l_pos]) + w * float(interp_tpl.g_med[r_pos]))
                    cm_bp[idx_pt] = np.float32((1.0 - w) * float(interp_tpl.bp_med[l_pos]) + w * float(interp_tpl.bp_med[r_pos]))
                    cm_rp[idx_pt] = np.float32((1.0 - w) * float(interp_tpl.rp_med[l_pos]) + w * float(interp_tpl.rp_med[r_pos]))
                    cm_mad[idx_pt] = np.float32(max(float(interp_tpl.g_mad[l_pos]), float(interp_tpl.g_mad[r_pos])))
                    filled[idx_pt] = True
                    tier[idx_pt] = np.int8(6)
                else:
                    # Walk outward to nearest LOO-valid left and right bins within max_gap
                    left_res: tuple[float, float, float, float, float] | None = None
                    lp = l_pos
                    while lp >= 0 and (tq - float(key_times[lp])) <= max_gap:
                        ok_l, gl, bpl, rpl, madl = interp_tpl.lookup_at_index(lp, exclude_source_id=excl_sid)
                        if ok_l:
                            left_res = (float(key_times[lp]), gl, bpl, rpl, madl)
                            break
                        lp -= 1
                    if left_res is None:
                        continue
                    tl, gl, bpl, rpl, madl = left_res
                    right_res: tuple[float, float, float, float, float] | None = None
                    rp = r_pos
                    while rp < n_keys and (float(key_times[rp]) - tl) <= max_gap:
                        ok_r, gr, bpr, rpr, madr = interp_tpl.lookup_at_index(rp, exclude_source_id=excl_sid)
                        if ok_r:
                            right_res = (float(key_times[rp]), gr, bpr, rpr, madr)
                            break
                        rp += 1
                    if right_res is None:
                        continue
                    tr, gr, bpr, rpr, madr = right_res
                    span = tr - tl
                    if span <= 0.0 or span > max_gap:
                        continue
                    w = (tq - tl) / span
                    cm_g[idx_pt] = np.float32((1.0 - w) * gl + w * gr)
                    cm_bp[idx_pt] = np.float32((1.0 - w) * bpl + w * bpr)
                    cm_rp[idx_pt] = np.float32((1.0 - w) * rpl + w * rpr)
                    cm_mad[idx_pt] = np.float32(max(madl, madr))
                    filled[idx_pt] = True
                    tier[idx_pt] = np.int8(6)

        return cm_g, cm_bp, cm_rp, cm_mad, filled, tier

    def lookup_for_star_with_coverage(
        self,
        t: np.ndarray,
        g_mag: float,
        sky_region: str,
        source_id: int,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """Look up (cm_g, cm_bp, cm_rp, cm_mad, cm_covered_mask) from TRAIN-only templates with exact LOO."""
        cm_g, cm_bp, cm_rp, cm_mad, filled, _ = self.lookup_for_star_with_tiers(
            t, g_mag=g_mag, sky_region=sky_region, source_id=source_id
        )
        return cm_g, cm_bp, cm_rp, cm_mad, filled

    def lookup_for_star(
        self,
        t: np.ndarray,
        g_mag: float,
        sky_region: str,
        source_id: int,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """Look up (cm_g, cm_bp, cm_rp, cm_mad) from TRAIN-only templates with exact LOO."""
        cm_g, cm_bp, cm_rp, cm_mad, _ = self.lookup_for_star_with_coverage(
            t, g_mag=g_mag, sky_region=sky_region, source_id=source_id
        )
        return cm_g, cm_bp, cm_rp, cm_mad

    def apply_to_lightcurve(
        self,
        t: np.ndarray,
        raw_g_flux: np.ndarray,
        raw_g_err: np.ndarray,
        raw_bp_flux: np.ndarray | None,
        raw_bp_err: np.ndarray | None,
        raw_rp_flux: np.ndarray | None,
        raw_rp_err: np.ndarray | None,
        *,
        g_mag: float,
        sky_region: str,
        source_id: int,
    ) -> dict[str, Any]:
        """Normalize raw 3-band fluxes and apply TRAIN-only CM with fresh non-worsening MAD guard."""
        n = len(t)
        rel_g, rel_ge, g_med = _normalize_raw_g(raw_g_flux, raw_g_err)
        rel_bp, rel_bpe, bp_med = _normalize_raw_band(raw_bp_flux, raw_bp_err, n)
        rel_rp, rel_rpe, rp_med = _normalize_raw_band(raw_rp_flux, raw_rp_err, n)

        cm_g, cm_bp, cm_rp, cm_mad, cm_covered_mask, cm_tier_mask = self.lookup_for_star_with_tiers(
            t, g_mag=g_mag, sky_region=sky_region, source_id=source_id
        )
        cand_g = (rel_g - cm_g).astype(np.float32)
        mad_raw = robust_mad(rel_g)
        mad_cand = robust_mad(cand_g)
        apply_cm = bool(
            np.any(cm_covered_mask)
            and np.any(cm_g != 0.0)
            and math.isfinite(mad_cand)
            and (not math.isfinite(mad_raw) or mad_cand <= mad_raw)
        )
        if apply_cm:
            rel_g_cm = cand_g
            rel_bp_cm = (rel_bp - cm_bp).astype(np.float32)
            rel_rp_cm = (rel_rp - cm_rp).astype(np.float32)
        else:
            rel_g_cm = rel_g.copy()
            rel_bp_cm = rel_bp.copy()
            rel_rp_cm = rel_rp.copy()

        return {
            "g_med": g_med,
            "bp_med": bp_med,
            "rp_med": rp_med,
            "rel_g_raw": rel_g,
            "rel_g_cm": rel_g_cm,
            "rel_ge": rel_ge,
            "rel_bp_cm": rel_bp_cm,
            "rel_bpe": rel_bpe,
            "rel_rp_cm": rel_rp_cm,
            "rel_rpe": rel_rpe,
            "cm_g": cm_g,
            "cm_bp": cm_bp,
            "cm_rp": cm_rp,
            "cm_mad": cm_mad,
            "cm_covered_mask": cm_covered_mask,
            "cm_tier_mask": cm_tier_mask,
            "cm_star_covered_frac": float(np.mean(cm_covered_mask)) if n > 0 else 0.0,
            "cm_applied": apply_cm,
            "mad_g_raw": mad_raw,
            "mad_g_after": mad_cand if apply_cm else mad_raw,
        }


def prepare_star_photometry(
    star: dict[str, Any],
    cm_model: CommonModeModel,
    *,
    raw_g_flux: np.ndarray | None = None,
    raw_bp_flux: np.ndarray | None = None,
    raw_rp_flux: np.ndarray | None = None,
) -> dict[str, Any]:
    """Single canonical entry point computing post-raw-flux common-mode photometry for a star."""
    gf = star["raw_g_flux"] if raw_g_flux is None else raw_g_flux
    bpf = star.get("raw_bp_flux") if raw_bp_flux is None else raw_bp_flux
    rpf = star.get("raw_rp_flux") if raw_rp_flux is None else raw_rp_flux
    return cm_model.apply_to_lightcurve(
        star["t"],
        gf,
        star["raw_g_err"],
        bpf,
        star.get("raw_bp_err"),
        rpf,
        star.get("raw_rp_err"),
        g_mag=float(star["G"]),
        sky_region=str(star["sky_region"]),
        source_id=int(star["source_id"]),
    )

# ---------------------------------------------------------------------------
# Verified Duration Bracketing, Statistical 3-Band Achromaticity, Korb 1-6, TESS
# ---------------------------------------------------------------------------
def compute_verified_bracketing_duration(
    times: np.ndarray,
    transit_ids: np.ndarray | None,
    rg: np.ndarray,
    rge: np.ndarray,
    *,
    b_g: float,
    sig_g: float,
    sign_dir: int,
    amp_g_peak: float,
    marked_indices: Sequence[int],
    rbp: np.ndarray | None = None,
    rbpe: np.ndarray | None = None,
    b_bp: float | None = None,
    sig_bp: float | None = None,
    rrp: np.ndarray | None = None,
    rrpe: np.ndarray | None = None,
    b_rp: float | None = None,
    sig_rp: float | None = None,
    acc_cfg: AcceptanceConfig = AcceptanceConfig(),
) -> dict[str, Any]:
    """
    Scientifically verified Gaia dual-FoV bracketing duration bounds (closes Astra P1 #4):
      - `dur_min_days`: span between first and last MARKED transits.
      - `dur_max_days`: `t_next - t_prev` ONLY when BOTH immediately adjacent transits
        exist AND genuinely return to baseline within photometric precision bounds
        (checked in G, and in BP/RP whenever available!).
      - Otherwise `dur_max_days = None` and `dur_max_bounded = False` (NO fabricated ceilings!).
    """
    n = len(times)
    idx_list = sorted({int(k) for k in marked_indices if 0 <= int(k) < n})
    if n == 0 or not idx_list:
        return {
            "t_start": None,
            "t_end": None,
            "dur_min_days": 0.0,
            "dur_max_days": None,
            "dur_max_bounded": False,
            "dur_max_for_feature": 30.0,
            "edge_kind": "invalid",
            "t_prev_norm": None,
            "t_next_norm": None,
            "left_bracket_at_baseline": False,
            "right_bracket_at_baseline": False,
            "left_bracket_reason": "no_marked_transits",
            "right_bracket_reason": "no_marked_transits",
            "gap_before_days": None,
            "gap_after_days": None,
            "n_visits_gt1d": 0,
            "n_span_transits": 0,
            "dt_steps_days": [],
            "fov_sequence": [],
            "fov_label": "unknown",
            "dual_fov_confirmed": False,
        }

    lo_idx = idx_list[0]
    hi_idx = idx_list[-1]
    t_start = float(times[lo_idx])
    t_end = float(times[hi_idx])
    dur_min = max(0.0, t_end - t_start)

    def _is_at_baseline(k: int) -> tuple[bool, str]:
        if not (math.isfinite(float(rg[k])) and math.isfinite(float(b_g))):
            return False, "g_nonfinite"
        g_err_k = float(rge[k]) if (k < len(rge) and math.isfinite(float(rge[k]))) else sig_g
        g_tol = max(
            acc_cfg.bracket_baseline_sigma_mult * max(sig_g, g_err_k),
            acc_cfg.bracket_baseline_abs_floor,
        )
        g_dev = float(rg[k]) - float(b_g)
        g_signed = g_dev * float(sign_dir)
        if abs(g_dev) > g_tol:
            return False, f"g_offset_exceeds_precision({g_dev:+.4f},tol={g_tol:.4f})"
        if amp_g_peak > 0.0 and g_signed > acc_cfg.bracket_max_frac_of_peak * amp_g_peak and g_signed > acc_cfg.bracket_baseline_abs_floor:
            return False, f"g_still_in_event({g_signed:+.4f})"

        if rbp is not None and (b_bp is not None or sig_bp is not None) and k < len(rbp) and math.isfinite(float(rbp[k])):
            if b_bp is None or sig_bp is None or not (math.isfinite(float(b_bp)) and math.isfinite(float(sig_bp))):
                return False, "bp_baseline_nonfinite"
            bp_err_k = float(rbpe[k]) if (rbpe is not None and k < len(rbpe) and math.isfinite(float(rbpe[k]))) else float(sig_bp)
            bp_tol = max(2.5 * max(float(sig_bp), bp_err_k), 0.005)
            bp_dev = float(rbp[k]) - float(b_bp)
            if abs(bp_dev) > bp_tol:
                return False, f"bp_still_deviated({bp_dev:+.4f},tol={bp_tol:.4f})"

        if rrp is not None and (b_rp is not None or sig_rp is not None) and k < len(rrp) and math.isfinite(float(rrp[k])):
            if b_rp is None or sig_rp is None or not (math.isfinite(float(b_rp)) and math.isfinite(float(sig_rp))):
                return False, "rp_baseline_nonfinite"
            rp_err_k = float(rrpe[k]) if (rrpe is not None and k < len(rrpe) and math.isfinite(float(rrpe[k]))) else float(sig_rp)
            rp_tol = max(2.5 * max(float(sig_rp), rp_err_k), 0.005)
            rp_dev = float(rrp[k]) - float(b_rp)
            if abs(rp_dev) > rp_tol:
                return False, f"rp_still_deviated({rp_dev:+.4f},tol={rp_tol:.4f})"

        return True, "returned_to_baseline"

    if lo_idx > 0:
        t_prev: float | None = float(times[lo_idx - 1])
        gap_before: float | None = t_start - t_prev
        left_ok, left_reason = _is_at_baseline(lo_idx - 1)
    else:
        t_prev = None
        gap_before = None
        left_ok, left_reason = False, "start_edge"

    if hi_idx + 1 < n:
        t_next: float | None = float(times[hi_idx + 1])
        gap_after: float | None = t_next - t_end
        right_ok, right_reason = _is_at_baseline(hi_idx + 1)
    else:
        t_next = None
        gap_after = None
        right_ok, right_reason = False, "end_edge"

    if t_prev is not None and t_next is not None and left_ok and right_ok:
        dur_max: float | None = max(dur_min, t_next - t_prev)
        dur_max_bounded = True
        edge_kind: str | None = None
        dur_max_feat = float(dur_max)
    else:
        dur_max = None
        dur_max_bounded = False
        if t_prev is None and t_next is None:
            edge_kind = "both_edges"
            dur_max_feat = dur_min + 30.0
        elif t_prev is None:
            edge_kind = "start_edge"
            dur_max_feat = max(dur_min, (t_next - t_start) if t_next is not None else dur_min) + 30.0
        elif t_next is None:
            edge_kind = "end_edge"
            dur_max_feat = max(dur_min, (t_end - t_prev) if t_prev is not None else dur_min) + 30.0
        elif (not left_ok) and (not right_ok):
            edge_kind = "brackets_not_at_baseline"
            dur_max_feat = max(dur_min, t_next - t_prev) + 30.0
        elif not left_ok:
            edge_kind = "left_not_at_baseline"
            dur_max_feat = max(dur_min, t_next - t_prev) + 30.0
        else:
            edge_kind = "right_not_at_baseline"
            dur_max_feat = max(dur_min, t_next - t_prev) + 30.0

    t_span = times[idx_list]
    dt_steps = np.diff(t_span) if len(t_span) > 1 else np.array([], dtype=np.float64)
    n_visits_gt1d = int(1 + np.sum(dt_steps > 1.0)) if len(t_span) > 0 else 0

    fov_seq: list[int] = []
    if transit_ids is not None and len(transit_ids) == n:
        for k in idx_list:
            fv = gaia_fov_from_transit_id(int(transit_ids[k]))
            if fv is not None:
                fov_seq.append(int(fv))

    dual_fov = (1 in fov_seq) and (2 in fov_seq)
    if not fov_seq:
        fov_label = "unknown"
    elif len(fov_seq) <= 4:
        fov_label = "->".join(f"FoV{f}" for f in fov_seq)
    else:
        n1 = sum(1 for f in fov_seq if f == 1)
        n2 = sum(1 for f in fov_seq if f == 2)
        fov_label = f"FoV1({n1})+FoV2({n2})"

    return {
        "t_start": t_start,
        "t_end": t_end,
        "dur_min_days": float(dur_min),
        "dur_max_days": float(dur_max) if dur_max is not None else None,
        "dur_max_bounded": bool(dur_max_bounded),
        "dur_max_for_feature": float(dur_max_feat),
        "edge_kind": edge_kind,
        "t_prev_norm": t_prev if left_ok else None,
        "t_next_norm": t_next if right_ok else None,
        "left_bracket_at_baseline": bool(left_ok),
        "right_bracket_at_baseline": bool(right_ok),
        "left_bracket_reason": left_reason,
        "right_bracket_reason": right_reason,
        "gap_before_days": float(gap_before) if gap_before is not None else None,
        "gap_after_days": float(gap_after) if gap_after is not None else None,
        "n_visits_gt1d": int(n_visits_gt1d),
        "n_span_transits": int(hi_idx - lo_idx + 1),
        "dt_steps_days": [round(float(x), 4) for x in dt_steps[:12]],
        "fov_sequence": fov_seq,
        "fov_label": fov_label,
        "dual_fov_confirmed": bool(dual_fov),
    }


def evaluate_3band_achromaticity(
    amp_g: float,
    se_g: float,
    amp_bp: float | None,
    se_bp: float | None,
    amp_rp: float | None,
    se_rp: float | None,
    *,
    acc_cfg: AcceptanceConfig = AcceptanceConfig(),
) -> dict[str, Any]:
    """Formal chi-squared + pairwise z-consistency test across G, BP, RP depths."""
    bands: list[tuple[str, float, float]] = [("G", float(amp_g), max(float(se_g), 1e-5))]
    has_bp = amp_bp is not None and se_bp is not None and math.isfinite(float(amp_bp)) and math.isfinite(float(se_bp)) and float(se_bp) > 0.0
    has_rp = amp_rp is not None and se_rp is not None and math.isfinite(float(amp_rp)) and math.isfinite(float(se_rp)) and float(se_rp) > 0.0
    if has_bp:
        bands.append(("BP", float(amp_bp), max(float(se_bp), 1e-5)))  # type: ignore[arg-type]
    if has_rp:
        bands.append(("RP", float(amp_rp), max(float(se_rp), 1e-5)))  # type: ignore[arg-type]

    z_by_band = {name: amp / se for name, amp, se in bands}
    if len(bands) < 2:
        return {
            "n_bands": len(bands),
            "common_depth": float(amp_g),
            "chi2": 0.0,
            "dof": 0,
            "p_value": 0.0,
            "max_pairwise_z": 0.0,
            "z_bp_minus_g": None,
            "z_rp_minus_g": None,
            "z_bp_minus_rp": None,
            "z_by_band": z_by_band,
            "achromatic_3band": False,
            "chromatic_3band": False,
            "chromatic_2band": False,
            "status": "insufficient_bands",
        }

    weights = np.array([1.0 / (se * se) for _, _, se in bands], dtype=np.float64)
    vals = np.array([amp for _, amp, _ in bands], dtype=np.float64)
    common_depth = float(np.sum(weights * vals) / np.sum(weights))
    chi2_val = float(np.sum(weights * (vals - common_depth) ** 2))
    dof = len(bands) - 1
    p_val = float(chi2_dist.sf(chi2_val, df=dof))

    band_map = {name: (amp, se) for name, amp, se in bands}

    def _pair_z(b1: str, b2: str) -> float | None:
        if b1 not in band_map or b2 not in band_map:
            return None
        a1, s1 = band_map[b1]
        a2, s2 = band_map[b2]
        return float((a1 - a2) / math.sqrt(s1 * s1 + s2 * s2))

    z_bp_g = _pair_z("BP", "G")
    z_rp_g = _pair_z("RP", "G")
    z_bp_rp = _pair_z("BP", "RP")
    pair_zs = [abs(z) for z in (z_bp_g, z_rp_g, z_bp_rp) if z is not None]
    max_pair_z = float(max(pair_zs)) if pair_zs else 0.0

    all3_present = has_bp and has_rp
    all3_detected_same_dir = all3_present and all(
        amp > 0.0 and (amp / se) >= acc_cfg.achrom_min_band_z for _, amp, se in bands
    )
    achromatic_3band = bool(
        all3_detected_same_dir
        and p_val >= acc_cfg.achrom_chi2_p_min
        and max_pair_z <= acc_cfg.achrom_max_pairwise_z
    )

    bp_to_g = (float(amp_bp) / max(abs(float(amp_g)), 1e-4)) if has_bp else None  # type: ignore[arg-type]
    rp_to_g = (float(amp_rp) / max(abs(float(amp_g)), 1e-4)) if has_rp else None  # type: ignore[arg-type]
    strong_slope = (
        bp_to_g is not None
        and rp_to_g is not None
        and abs(bp_to_g - rp_to_g) >= 0.35
        and z_bp_rp is not None
        and abs(z_bp_rp) >= 2.5
    )
    chromatic_any = bool(p_val < 0.01 or max_pair_z >= 3.0 or strong_slope)
    chromatic_3band = bool(all3_present and chromatic_any)
    chromatic_2band = bool((not all3_present) and len(bands) == 2 and chromatic_any)

    if achromatic_3band:
        status = "achromatic_3band_consistent"
    elif chromatic_3band:
        status = "chromatic_depth_mismatch"
    elif chromatic_2band:
        status = "chromatic_2band_partial_only"
    elif all3_present:
        status = "inconclusive_3band"
    else:
        status = "partial_2band_only"

    return {
        "n_bands": int(len(bands)),
        "common_depth": round(common_depth, 6),
        "chi2": round(chi2_val, 4),
        "dof": int(dof),
        "p_value": round(p_val, 6),
        "max_pairwise_z": round(max_pair_z, 4),
        "z_bp_minus_g": round(z_bp_g, 4) if z_bp_g is not None else None,
        "z_rp_minus_g": round(z_rp_g, 4) if z_rp_g is not None else None,
        "z_bp_minus_rp": round(z_bp_rp, 4) if z_bp_rp is not None else None,
        "z_by_band": {k: round(float(v), 3) for k, v in z_by_band.items()},
        "achromatic_3band": achromatic_3band,
        "chromatic_3band": chromatic_3band,
        "chromatic_2band": chromatic_2band,
        "status": status,
    }


def classify_korb_1_to_6(info: dict[str, Any]) -> tuple[str, list[str], list[str]]:
    """
    Canonical Gaia DR4 `v2_ultrafine` Korb 1-6 multi-label taxonomy (also exported in
    `KORB_TAXONOMY_SPEC` inside bundle manifest & scan summary JSON):
      - KORB_1_ULTRAFINE_DIP (ultra-subtle):
            `sign == 'dip'` and `0.004 <= amp_g_mean < 0.03` (covers our 0.4% AMP_GRID floor).
      - KORB_2_DEEP_DIP:
            `sign == 'dip'` and `amp_g_mean >= 0.03`.
      - KORB_3_ASYMMETRIC_DUST:
            `sign == 'dip'` and `n_in_win >= 4` and `n_marked_transits >= 4` and
            `n_distinct_marked_tids >= 4` and `matched_skew_corr >= 0.55` and
            `matched_skew_corr > matched_gauss_corr` and `ls_max_power < 0.35`.
      - KORB_4_LONG_ECLIPSE_RING (long duration):
            `sign == 'dip'` and `dur_min_days >= 20.0` (long eclipses / secular fading >= 20 d)
            and `n_visits_gt1d >= 2` and `ls_max_power < 0.35`.
      - KORB_5_CHROMATIC_DIP (chromatic dust):
            `sign == 'dip'` and `chromatic_3band == True` with all 3 bands present (`n_bands == 3`,
            G + BP + RP all available).
      - KORB_6_CLEAN_BRIGHTENING (brightening / flare):
            `sign == 'brightening'` and `ls_max_power < 0.35` with non-anti-correlated BP/RP.
            Gray-dust (achromatic) dips remain cleanly classified in KORB_1..4 and explicitly
            tagged with both `achromatic_3band` and `gray_dust_achromatic_dip`.
    """
    sign = str(info.get("sign", "dip"))
    amp_mean = abs(float(info.get("amp_g_mean", 0.0)))
    amp_peak = abs(float(info.get("amp_g_peak", 0.0)))
    dur_raw = info.get("dur_min")
    if dur_raw is None:
        dur_raw = info.get("dur_min_days", 0.0)
    dur_min = float(dur_raw)
    n_visits = int(info.get("n_visits_gt1d", 0))
    n_in = int(info.get("n_in_win", 0))
    ls_power = float(info.get("ls_max_power", 0.0))
    skew_c = float(info.get("matched_skew_corr", 0.0))
    gauss_c = float(info.get("matched_gauss_corr", 0.0))
    achrom = bool(info.get("achromatic_3band", False))
    chrom = bool(info.get("chromatic_3band", False))
    has_bp = bool(info.get("has_bp", False))
    has_rp = bool(info.get("has_rp", False))
    bp_to_g = float(info.get("bp_to_g", 0.0))
    rp_to_g = float(info.get("rp_to_g", 0.0))
    achrom_stats = info.get("achrom_stats")
    n_bands_ok = (
        int(achrom_stats.get("n_bands", 3)) == 3
        if isinstance(achrom_stats, dict)
        else (has_bp and has_rp)
    )
    chrom_strict_3band = bool(chrom and has_bp and has_rp and n_bands_ok)
    achrom_strict_3band = bool(achrom and has_bp and has_rp and n_bands_ok)

    korbs: list[str] = []
    if sign == "dip":
        if 0.0018 <= amp_mean < 0.03:
            korbs.append("KORB_1_ULTRAFINE_DIP")
        elif amp_mean >= 0.03:
            korbs.append("KORB_2_DEEP_DIP")

        n_marked_chk = int(info["n_marked_transits"]) if "n_marked_transits" in info else n_in
        n_distinct_chk = int(info["n_distinct_marked_tids"]) if "n_distinct_marked_tids" in info else n_marked_chk
        if (
            n_in >= 4
            and n_marked_chk >= 4
            and n_distinct_chk >= 4
            and skew_c >= 0.55
            and skew_c > gauss_c
            and ls_power < 0.35
        ):
            korbs.append("KORB_3_ASYMMETRIC_DUST")

        if dur_min >= 20.0 and n_visits >= 2 and ls_power < 0.35:
            korbs.append("KORB_4_LONG_ECLIPSE_RING")

        if chrom_strict_3band:
            korbs.append("KORB_5_CHROMATIC_DIP")
    elif sign == "brightening":
        not_anti_color = (not has_bp or bp_to_g > 0.0) and (not has_rp or rp_to_g > 0.0)
        if ls_power < 0.35 and not_anti_color:
            korbs.append("KORB_6_CLEAN_BRIGHTENING")

    prio = (
        "KORB_4_LONG_ECLIPSE_RING",
        "KORB_3_ASYMMETRIC_DUST",
        "KORB_6_CLEAN_BRIGHTENING",
        "KORB_5_CHROMATIC_DIP",
        "KORB_1_ULTRAFINE_DIP",
        "KORB_2_DEEP_DIP",
    )
    primary_korb = next((k for k in prio if k in korbs), "KORB_OTHER")

    tags: list[str] = [sign]
    if 0.0018 <= amp_mean < 0.03:
        tags.append("sub3_pct")
    if amp_mean < 0.01:
        tags.append("sub1_pct")
    if amp_mean < 0.005:
        tags.append("sub05_pct")
    if amp_peak >= 0.03:
        tags.append("deep_peak_ge3pct")
    if achrom_strict_3band:
        tags.append("achromatic_3band")
        if sign == "dip":
            tags.append("gray_dust_achromatic_dip")
    if chrom_strict_3band:
        tags.append("chromatic_3band")
    if "KORB_3_ASYMMETRIC_DUST" in korbs:
        tags.append("asymmetric_dust")
    if "KORB_4_LONG_ECLIPSE_RING" in korbs:
        tags.append("long_eclipse_ge20d")
    if n_visits >= 2:
        tags.append("multi_visit")
    if info.get("dual_fov_confirmed"):
        tags.append("dual_fov")
    if info.get("dur_max_bounded"):
        tags.append("dur_max_verified_bounded")
    return primary_korb, korbs, tags


def summarize_tess_followup(
    tffi: dict[str, Any] | None,
    *,
    cadence_times: np.ndarray | None = None,
    cadence_rel_flux: np.ndarray | None = None,
    dip_threshold: float | None = None,
    min_consecutive_cadences: int = 3,
    max_consecutive_gap_days: float = 0.05,
    dedup_tol_days: float = 30.0 / 86400.0,
    min_episode_span_days: float = 60.0 / 86400.0,
    pixel_localization_verified: bool = False,
) -> dict[str, Any]:
    """
    Strict TESS safeguard (closes Astra P0 #4 & P1 #2):
      - Collapses near-duplicate timestamps within `< 30 s` (`dedup_tol_days = 30/86400` d).
      - Requires `>= 3` distinct consecutive dipped exposures with realistic TESS FFI spacing
        (`<= 0.05 d` = 72 min, rejecting multi-hour gaps) AND episode span `>= 60 s`.
      - NEVER labels a single-cadence, sub-minute burst, gapped, or unlocalized excursion "TESS-confirmed"!
      - Preserves ALL simultaneous-assessment and 21-arcsec crowding/localization fields.
    """
    raw = dict(tffi or {})
    min_consec = max(3, int(min_consecutive_cadences))
    dedup_tol = max(float(dedup_tol_days), 30.0 / 86400.0)
    max_gap = max(0.0, min(float(max_consecutive_gap_days), 0.05))
    min_span = max(float(min_episode_span_days), 60.0 / 86400.0)
    time_eps = 1e-9  # ~0.086 ms tolerance for float64 BJD (~2.46e6) boundary subtraction

    n_coherent_episodes = 0
    n_short_excursions = 0
    deepest_coherent_med_pct: float | None = None
    coherent_episode_lengths: list[int] = []
    cadence_check_ran = False

    if cadence_times is not None and cadence_rel_flux is not None and len(cadence_times) == len(cadence_rel_flux) and len(cadence_times) >= 1:
        cadence_check_ran = True
        t_c = np.asarray(cadence_times, dtype=np.float64)
        f_c = np.asarray(cadence_rel_flux, dtype=np.float64)
        ok = np.isfinite(t_c) & np.isfinite(f_c) & (f_c > 0.0)
        t_c = t_c[ok]
        f_c = f_c[ok]
        if len(t_c) >= 1:
            order = np.argsort(t_c, kind="mergesort")
            t_c = t_c[order]
            f_c = f_c[order]
            if len(t_c) >= 2:
                dedup_t: list[float] = []
                dedup_f: list[float] = []
                g_start = 0
                for idx_c in range(1, len(t_c)):
                    if (t_c[idx_c] - t_c[g_start]) >= (dedup_tol - time_eps):
                        dedup_t.append(float(np.median(t_c[g_start:idx_c])))
                        dedup_f.append(float(np.median(f_c[g_start:idx_c])))
                        g_start = idx_c
                dedup_t.append(float(np.median(t_c[g_start:])))
                dedup_f.append(float(np.median(f_c[g_start:])))
                t_c = np.asarray(dedup_t, dtype=np.float64)
                f_c = np.asarray(dedup_f, dtype=np.float64)
            base = float(np.median(f_c))
            rel = f_c / base if base > 0.0 else f_c
            sigma_sec = max(robust_mad(rel - 1.0) if len(rel) >= 3 else 0.001, 0.001)
            thresh = float(dip_threshold) if dip_threshold is not None else max(0.02, 4.0 * sigma_sec)
            in_dip = (1.0 - rel) >= thresh

            i = 0
            n_c = len(t_c)
            ep_depths: list[float] = []
            while i < n_c:
                if not in_dip[i]:
                    i += 1
                    continue
                j = i
                while (j + 1) < n_c and in_dip[j + 1] and (t_c[j + 1] - t_c[j]) <= (max_gap + time_eps):
                    j += 1
                run_len = j - i + 1
                run_span = float(t_c[j] - t_c[i]) if j > i else 0.0
                if run_len >= min_consec and run_span >= (min_span - time_eps):
                    n_coherent_episodes += 1
                    coherent_episode_lengths.append(run_len)
                    ep_depths.append(float(np.median(1.0 - rel[i : j + 1])) * 100.0)
                else:
                    n_short_excursions += 1
                i = j + 1
            if ep_depths:
                deepest_coherent_med_pct = round(max(ep_depths), 4)

    sim_overlap = bool(raw.get("simultaneous_overlap", False))
    sim_assessment = str(raw.get("simultaneous_assessment") or ("NO_COVERAGE" if raw.get("state") == "NO_COVERAGE" else "UNAVAILABLE"))
    loc_flag = str(raw.get("localization_flag") or "TESS_21ARCSEC_BLEND_RISK")
    loc_note = str(
        raw.get("localization_note")
        or "TESS 21-arcsec pixel aperture requires pixel/centroid localization before target attribution."
    )
    pixel_loc_ok = bool(pixel_localization_verified and loc_flag == "LOCALIZED_ON_TARGET")

    if not cadence_check_ran:
        if raw.get("n_out_of_gaia_dips", 0) and int(raw.get("n_out_of_gaia_dips", 0)) > 0:
            tess_verdict = "UNVERIFIED_SUMMARY_EXCURSION_NO_3CADENCE_OR_LOCALIZATION"
        elif raw.get("state") in (None, "NOT_RUN", "SKIPPED"):
            tess_verdict = "NOT_RUN"
        else:
            tess_verdict = "NO_COHERENT_DIP_VERIFIED"
        tess_confirmed = False
    elif n_coherent_episodes >= 1 and pixel_loc_ok:
        tess_verdict = "TESS_LOCALIZED_COHERENT_CONFIRMED"
        tess_confirmed = True
    elif n_coherent_episodes >= 1:
        tess_verdict = "TESS_UNLOCALIZED_COHERENT_EVENT_21ARCSEC_CAVEAT"
        tess_confirmed = False
    elif n_short_excursions >= 1:
        tess_verdict = "TESS_SHORT_EXCURSION_LT3_CADENCES_REJECTED"
        tess_confirmed = False
    else:
        tess_verdict = "NO_COHERENT_DIP_FOUND"
        tess_confirmed = False

    return {
        "state": raw.get("state", "NOT_RUN"),
        "n_tess_points": int(raw.get("n_tess_points", 0) or 0),
        "sectors_downloaded": list(raw.get("sectors_downloaded") or []),
        "min_consecutive_cadences_required": int(min_consec),
        "dedup_tol_seconds": round(float(dedup_tol * 86400.0), 3),
        "max_consecutive_gap_days": round(float(max_gap), 6),
        "min_episode_span_seconds": round(float(min_span * 86400.0), 3),
        "cadence_series_checked": bool(cadence_check_ran),
        "n_coherent_episodes_ge3_cadences": int(n_coherent_episodes),
        "coherent_episode_lengths": coherent_episode_lengths,
        "n_rejected_short_excursions_lt3_cadences": int(n_short_excursions),
        "deepest_coherent_episode_median_dip_pct": deepest_coherent_med_pct,
        "raw_helper_n_out_of_gaia_dips": int(raw.get("n_out_of_gaia_dips", 0) or 0),
        "raw_helper_deepest_single_cadence_dip_pct": round(float(raw["deepest_rel_dip"]) * 100.0, 4)
        if _clean_opt_float(raw.get("deepest_rel_dip")) is not None
        else None,
        "simultaneous_overlap": sim_overlap,
        "simultaneous_assessment": sim_assessment,
        "simultaneous_rel_change": _clean_opt_float(raw.get("simultaneous_rel_change")),
        "simultaneous_snr": _clean_opt_float(raw.get("simultaneous_snr")),
        "n_points_in_event_window": int(raw.get("n_points_in_event_window", 0) or 0),
        "tess_pixel_scale_arcsec": float(raw.get("tess_pixel_scale_arcsec") or 21.0),
        "localization_flag": loc_flag,
        "localization_note": loc_note,
        "crowding_crowsap": _clean_opt_float(raw.get("crowding_crowsap")),
        "pixel_localization_verified": bool(pixel_loc_ok),
        "tess_confirmed": bool(tess_confirmed),
        "tess_verdict": tess_verdict,
    }


def attach_tess_safeguard(
    candidate_record: dict[str, Any],
    tffi: dict[str, Any] | None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Attach strictly safeguarded TESS summary fields onto a candidate record."""
    out = dict(candidate_record)
    out["tess_followup"] = summarize_tess_followup(tffi, **kwargs)
    return out

# ---------------------------------------------------------------------------
# Vectorized Joint 3-Band Multi-Scale Matched Filter & Feature/Waveform Extractor
# ---------------------------------------------------------------------------
def compute_shape_correlations(
    t: np.ndarray,
    rg: np.ndarray,
    b_g: float,
    sign_dir: int,
    lo_idx: int,
    hi_idx: int,
    w_days: float,
) -> tuple[float, float]:
    """Event-aligned (matched_gauss_corr, matched_skew_corr) with zero RuntimeWarnings."""
    n = len(t)
    if n < 4 or lo_idx < 0 or hi_idx >= n or hi_idx < lo_idx:
        return 0.0, 0.0
    t_start = float(t[lo_idx])
    t_end = float(t[hi_idx])
    dur_min = max(0.0, t_end - t_start)
    scale = max(dur_min, 0.08)
    t_center = 0.5 * (t_start + t_end)
    half_w = max(0.5 * dur_min, 0.25 * w_days, 0.08)
    pad_mask = (t >= t_center - 2.5 * half_w) & (t <= t_center + 2.5 * half_w)
    for k in (lo_idx - 2, lo_idx - 1, hi_idx + 1, hi_idx + 2):
        if 0 <= k < n:
            pad_mask[k] = True
    if int(np.sum(pad_mask)) < 4:
        return 0.0, 0.0

    u = (t[pad_mask] - t_start) / scale
    yp = (rg[pad_mask].astype(np.float64) - float(b_g)) * float(sign_dir)
    g_tmpl = np.exp(np.clip(-0.5 * ((u - 0.5) / 0.45) ** 2, -60.0, 0.0))
    u_rise = np.clip(u, -0.25, 0.05)
    u_decay = np.maximum(u, 0.05)
    sk_tmpl = np.where(
        u <= -0.25,
        0.0,
        np.where(
            u < 0.05,
            np.exp(np.clip(-0.5 * ((u_rise - 0.05) / 0.10) ** 2, -60.0, 0.0)),
            np.exp(np.clip(-1.25 * (u_decay - 0.05), -60.0, 0.0)),
        ),
    )
    return _pearson_corr_safe(yp, g_tmpl), _pearson_corr_safe(yp, sk_tmpl)


def _empty_candidate_result(return_waveform: bool) -> tuple[np.ndarray, np.ndarray | None, dict[str, Any]]:
    wf = np.zeros((3, 48), dtype=np.float32) if return_waveform else None
    return np.zeros(len(FEATURE_NAMES), dtype=np.float32), wf, {
        "i": 0,
        "j": -1,
        "w_days": 0.0,
        "sign": "dip",
        "sign_dir": -1,
        "z_joint": 0.0,
        "z_g_win": 0.0,
        "z_g_loo": 0.0,
        "z_bp_win": 0.0,
        "z_rp_win": 0.0,
        "amp_g_mean": 0.0,
        "amp_g_peak": 0.0,
        "amp_g_second": 0.0,
        "amp_bp_mean": 0.0,
        "amp_rp_mean": 0.0,
        "bp_to_g": 0.0,
        "rp_to_g": 0.0,
        "has_bp": False,
        "has_rp": False,
        "achrom_stats": evaluate_3band_achromaticity(0.0, 0.01, None, None, None, None),
        "achromatic_3band": False,
        "chromatic_3band": False,
        "chromatic_2band": False,
        "t_start": 0.0,
        "t_end": 0.0,
        "t_peak": 0.0,
        "dur_min": 0.0,
        "dur_max": None,
        "dur_max_bounded": False,
        "dur_max_for_feature": 30.0,
        "edge_kind": "invalid",
        "n_visits_gt1d": 0,
        "n_in_win": 0,
        "frac_in_win": 0.0,
        "marked_indices": [],
        "marked_times": [],
        "marked_transit_ids": [],
        "n_marked_transits": 0,
        "n_distinct_marked_tids": 0,
        "marked_span_days": 0.0,
        "cm_peak_abs": 0.0,
        "cm_mad_peak": 0.0,
        "cm_covered": False,
        "cm_covered_n_transits": 0,
        "cm_covered_frac": 0.0,
        "cm_fine_covered_frac": 0.0,
        "cm_coarse_covered_frac": 0.0,
        "cm_interp_covered_frac": 0.0,
        "cm_best_tier": "uncovered",
        "ls_max_power": 0.0,
        "matched_gauss_corr": 0.0,
        "matched_skew_corr": 0.0,
        "dual_fov_confirmed": False,
        "fov_label": "unknown",
    }


def extract_v2_candidate(
    t: np.ndarray,
    rg: np.ndarray,
    rge: np.ndarray,
    rbp: np.ndarray,
    rbpe: np.ndarray,
    rrp: np.ndarray,
    rrpe: np.ndarray,
    cm_g: np.ndarray,
    cm_mad: np.ndarray,
    star_meta: dict[str, Any],
    *,
    acc_cfg: AcceptanceConfig = AcceptanceConfig(),
    return_waveform: bool = True,
    cm_covered_mask: np.ndarray | None = None,
    cm_tier_mask: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray | None, dict[str, Any]]:
    """
    Vectorized multi-scale 3-band candidate extractor (G + BP + RP).
    Runs IDENTICALLY on every star (no live-only prefilters!).
    """
    n = len(t)
    if n < 12:
        return _empty_candidate_result(return_waveform)

    rg64 = np.asarray(rg, dtype=np.float64)
    rge64 = np.asarray(rge, dtype=np.float64)
    rbp64 = np.asarray(rbp, dtype=np.float64)
    rbpe64 = np.asarray(rbpe, dtype=np.float64)
    rrp64 = np.asarray(rrp, dtype=np.float64)
    rrpe64 = np.asarray(rrpe, dtype=np.float64)

    g_med0, g_mad0 = _fast_med_mad(rg64)
    rge_f0 = rge64[np.isfinite(rge64) & (rge64 > 0.0)]
    sig_g0 = max(g_mad0, float(np.median(rge_f0)) * 1.25 if len(rge_f0) else 0.0012, 0.0012)

    valid_bp = np.isfinite(rbp64)
    has_bp_global = int(np.sum(valid_bp)) >= 10
    if has_bp_global:
        bp_med0, bp_mad0 = _fast_med_mad(rbp64[valid_bp])
        bpe_v = rbpe64[valid_bp]
        bpe_v = bpe_v[np.isfinite(bpe_v)]
        sig_bp0 = max(bp_mad0, float(np.median(bpe_v)) * 1.25 if len(bpe_v) else 0.0020, 0.0020)
    else:
        bp_med0, bp_mad0, sig_bp0 = 0.0, 0.05, 0.05

    valid_rp = np.isfinite(rrp64)
    has_rp_global = int(np.sum(valid_rp)) >= 10
    if has_rp_global:
        rp_med0, rp_mad0 = _fast_med_mad(rrp64[valid_rp])
        rpe_v = rrpe64[valid_rp]
        rpe_v = rpe_v[np.isfinite(rpe_v)]
        sig_rp0 = max(rp_mad0, float(np.median(rpe_v)) * 1.25 if len(rpe_v) else 0.0020, 0.0020)
    else:
        rp_med0, rp_mad0, sig_rp0 = 0.0, 0.05, 0.05

    def _effective_g_err(err_arr: np.ndarray, fallback_sig: float) -> np.ndarray:
        return np.where(
            np.isposinf(err_arr),
            1e4,
            np.where(np.isfinite(err_arr) & (err_arr > 0.0), err_arr, float(fallback_sig)),
        )

    rge_clean_all = _effective_g_err(rge64, sig_g0)
    sig_g0_pt = np.hypot(sig_g0, rge_clean_all)
    zg_all = np.clip((rg64 - g_med0) / sig_g0_pt, -10.0, 10.0)
    zbp_all = np.zeros(n, dtype=np.float64)
    if has_bp_global:
        zbp_all[valid_bp] = np.clip((rbp64[valid_bp] - bp_med0) / sig_bp0, -10.0, 10.0)
    zrp_all = np.zeros(n, dtype=np.float64)
    if has_rp_global:
        zrp_all[valid_rp] = np.clip((rrp64[valid_rp] - rp_med0) / sig_rp0, -10.0, 10.0)

    wbp_all = valid_bp.astype(np.float64)
    wrp_all = valid_rp.astype(np.float64)

    cs_zg = np.concatenate(([0.0], np.cumsum(zg_all)))
    cs_zbp = np.concatenate(([0.0], np.cumsum(zbp_all)))
    cs_zrp = np.concatenate(([0.0], np.cumsum(zrp_all)))
    cs_wbp = np.concatenate(([0.0], np.cumsum(wbp_all)))
    cs_wrp = np.concatenate(([0.0], np.cumsum(wrp_all)))

    max_win_n = min(max(2, int(math.floor(0.45 * n))), n - 10)
    if max_win_n < 2:
        return _empty_candidate_result(return_waveform)

    i_arr = np.arange(n, dtype=np.int64)
    top_candidates: list[tuple[float, int, int, float, int]] = []
    for w_days in WINDOW_SCALES_DAYS:
        j_arr = np.searchsorted(t, t + w_days, side="right") - 1
        cnt = j_arr - i_arr + 1
        valid = (cnt >= 2) & (cnt <= max_win_n) & ((t[j_arr] - t) >= acc_cfg.min_marked_span_days)
        if not np.any(valid):
            continue
        vi = i_arr[valid]
        vj = j_arr[valid]
        vcnt = cnt[valid].astype(np.float64)
        zg_w = (cs_zg[vj + 1] - cs_zg[vi]) / np.sqrt(vcnt)
        nbp = cs_wbp[vj + 1] - cs_wbp[vi]
        nrp = cs_wrp[vj + 1] - cs_wrp[vi]
        has_bp_w = nbp >= 2.0
        has_rp_w = nrp >= 2.0
        zbp_w = np.where(has_bp_w, (cs_zbp[vj + 1] - cs_zbp[vi]) / np.sqrt(np.maximum(nbp, 1.0)), 0.0)
        zrp_w = np.where(has_rp_w, (cs_zrp[vj + 1] - cs_zrp[vi]) / np.sqrt(np.maximum(nrp, 1.0)), 0.0)
        denom = np.sqrt(1.0 + np.where(has_bp_w, 0.4225, 0.0) + np.where(has_rp_w, 0.4225, 0.0))

        dip_m = zg_w < 0.0
        if np.any(dip_m):
            s_bp = np.where(has_bp_w & (zbp_w < 0.0), -zbp_w, np.where(has_bp_w, 0.25 * (-zbp_w), 0.0))
            s_rp = np.where(has_rp_w & (zrp_w < 0.0), -zrp_w, np.where(has_rp_w, 0.25 * (-zrp_w), 0.0))
            sc_dip = np.where(dip_m, ((-zg_w) + 0.65 * s_bp + 0.65 * s_rp) / denom, -1.0)
            k_d = int(np.argmax(sc_dip))
            if sc_dip[k_d] > 0.0:
                top_candidates.append((float(sc_dip[k_d]), int(vi[k_d]), int(vj[k_d]), w_days, -1))

        bri_m = zg_w > 0.0
        if np.any(bri_m):
            s_bp = np.where(has_bp_w & (zbp_w > 0.0), zbp_w, np.where(has_bp_w, 0.25 * zbp_w, 0.0))
            s_rp = np.where(has_rp_w & (zrp_w > 0.0), zrp_w, np.where(has_rp_w, 0.25 * zrp_w, 0.0))
            sc_bri = np.where(bri_m, (zg_w + 0.65 * s_bp + 0.65 * s_rp) / denom, -1.0)
            k_b = int(np.argmax(sc_bri))
            if sc_bri[k_b] > 0.0:
                top_candidates.append((float(sc_bri[k_b]), int(vi[k_b]), int(vj[k_b]), w_days, +1))

    if not top_candidates:
        return _empty_candidate_result(return_waveform)

    top_candidates.sort(key=lambda x: -x[0])
    seen_ij: set[tuple[int, int, int]] = set()
    best_win_state: dict[str, Any] | None = None
    best_rank_score = -1e9
    tids_arr = star_meta.get("tid")

    for _, i, j, w_days, sign_dir in top_candidates[:10]:
        if (i, j, sign_dir) in seen_ij:
            continue
        seen_ij.add((i, j, sign_dir))
        in_mask = np.zeros(n, dtype=bool)
        in_mask[i : j + 1] = True
        out_mask = ~in_mask
        n_out = int(np.sum(out_mask))
        if n_out < 10:
            continue

        b_g, mad_g_out = _fast_med_mad(rg64[out_mask])
        out_rge = rge64[out_mask]
        out_rge_f = out_rge[np.isfinite(out_rge) & (out_rge > 0.0)]
        sig_g = max(mad_g_out, float(np.median(out_rge_f)) * 1.25 if len(out_rge_f) else 0.0012, 0.0012)

        dg_in = (rg64[in_mask] - b_g) * float(sign_dir)
        in_rge = rge64[in_mask]
        in_rge_eff = _effective_g_err(in_rge, sig_g)
        sig_g_in = np.hypot(sig_g, in_rge_eff)
        zg_in = np.clip(dg_in / sig_g_in, -10.0, 10.0)
        n_in = len(zg_in)
        z_g_win = float(np.sum(zg_in) / math.sqrt(n_in))

        k_max = int(np.argmax(dg_in))
        k_loo = int(np.argmax(zg_in))
        zg_loo_arr = np.delete(zg_in, k_loo)
        z_g_loo = float(np.sum(zg_loo_arr) / math.sqrt(len(zg_loo_arr))) if len(zg_loo_arr) >= 1 else 0.0

        bp_in_raw = rbp64[in_mask]
        bp_in_ok = np.isfinite(bp_in_raw)
        bp_in_v = bp_in_raw[bp_in_ok]
        bp_out_v = rbp64[out_mask]
        bp_out_v = bp_out_v[np.isfinite(bp_out_v)]
        has_bp_out = len(bp_out_v) >= 8
        has_bp = (len(bp_in_v) >= 2) and has_bp_out
        b_bp: float | None = None
        sig_bp: float | None = None
        se_bp: float | None = None
        zbp_pt = np.zeros(n_in, dtype=np.float64)
        if has_bp_out:
            b_bp_v, mad_bp_out = _fast_med_mad(bp_out_v)
            bpe_out = rbpe64[out_mask]
            bpe_out = bpe_out[np.isfinite(bpe_out)]
            bpe_in = rbpe64[in_mask][bp_in_ok]
            bpe_in = bpe_in[np.isfinite(bpe_in)]
            sig_bp_v = max(
                mad_bp_out,
                float(np.median(bpe_out)) * 1.25 if len(bpe_out) else 0.0020,
                float(np.median(bpe_in)) if len(bpe_in) else 0.0020,
                0.0020,
            )
            b_bp, sig_bp = b_bp_v, sig_bp_v
        if has_bp and b_bp is not None and sig_bp is not None:
            dbp_in = (bp_in_v - b_bp) * float(sign_dir)
            zbp_in = np.clip(dbp_in / sig_bp, -10.0, 10.0)
            zbp_pt[bp_in_ok] = zbp_in
            z_bp_win = float(np.sum(zbp_in) / math.sqrt(len(zbp_in)))
            amp_bp_mean = float(np.mean(dbp_in))
            se_bp = float(sig_bp * math.sqrt(1.0 / len(bp_in_v) + 1.5708 / len(bp_out_v)))
        else:
            z_bp_win = 0.0
            amp_bp_mean = 0.0

        rp_in_raw = rrp64[in_mask]
        rp_in_ok = np.isfinite(rp_in_raw)
        rp_in_v = rp_in_raw[rp_in_ok]
        rp_out_v = rrp64[out_mask]
        rp_out_v = rp_out_v[np.isfinite(rp_out_v)]
        has_rp_out = len(rp_out_v) >= 8
        has_rp = (len(rp_in_v) >= 2) and has_rp_out
        b_rp: float | None = None
        sig_rp: float | None = None
        se_rp: float | None = None
        zrp_pt = np.zeros(n_in, dtype=np.float64)
        if has_rp_out:
            b_rp_v, mad_rp_out = _fast_med_mad(rp_out_v)
            rpe_out = rrpe64[out_mask]
            rpe_out = rpe_out[np.isfinite(rpe_out)]
            rpe_in = rrpe64[in_mask][rp_in_ok]
            rpe_in = rpe_in[np.isfinite(rpe_in)]
            sig_rp_v = max(
                mad_rp_out,
                float(np.median(rpe_out)) * 1.25 if len(rpe_out) else 0.0020,
                float(np.median(rpe_in)) if len(rpe_in) else 0.0020,
                0.0020,
            )
            b_rp, sig_rp = b_rp_v, sig_rp_v
        if has_rp and b_rp is not None and sig_rp is not None:
            drp_in = (rp_in_v - b_rp) * float(sign_dir)
            zrp_in = np.clip(drp_in / sig_rp, -10.0, 10.0)
            zrp_pt[rp_in_ok] = zrp_in
            z_rp_win = float(np.sum(zrp_in) / math.sqrt(len(zrp_in)))
            amp_rp_mean = float(np.mean(drp_in))
            se_rp = float(sig_rp * math.sqrt(1.0 / len(rp_in_v) + 1.5708 / len(rp_out_v)))
        else:
            z_rp_win = 0.0
            amp_rp_mean = 0.0

        loo_gate = min(1.0, max(0.0, (z_g_loo - 1.0) / 2.5))
        s_bp_c = z_bp_win if (has_bp and z_bp_win > 0.0) else (0.5 * z_bp_win if has_bp else 0.0)
        s_rp_c = z_rp_win if (has_rp and z_rp_win > 0.0) else (0.5 * z_rp_win if has_rp else 0.0)
        denom = math.sqrt(1.0 + (0.4225 if has_bp else 0.0) + (0.4225 if has_rp else 0.0))
        z_joint = float(((z_g_win + 0.65 * s_bp_c + 0.65 * s_rp_c) / denom) * (0.35 + 0.65 * loo_gate))

        if z_joint > best_rank_score:
            best_rank_score = z_joint
            best_win_state = {
                "i": int(i),
                "j": int(j),
                "w_days": float(w_days),
                "sign_dir": int(sign_dir),
                "in_mask": in_mask,
                "n_in": int(n_in),
                "n_out": int(n_out),
                "b_g": float(b_g),
                "sig_g": float(sig_g),
                "dg_in": dg_in,
                "sig_g_in": sig_g_in,
                "zg_in": zg_in,
                "z_g_win": float(z_g_win),
                "z_g_loo": float(z_g_loo),
                "k_max": int(k_max),
                "bp_in_ok": bp_in_ok,
                "rp_in_ok": rp_in_ok,
                "zbp_pt": zbp_pt,
                "zrp_pt": zrp_pt,
                "has_bp_out": has_bp_out,
                "has_rp_out": has_rp_out,
                "has_bp": has_bp,
                "has_rp": has_rp,
                "b_bp": b_bp,
                "sig_bp": sig_bp,
                "se_bp": se_bp,
                "z_bp_win": float(z_bp_win),
                "amp_bp_mean": float(amp_bp_mean),
                "b_rp": b_rp,
                "sig_rp": sig_rp,
                "se_rp": se_rp,
                "z_rp_win": float(z_rp_win),
                "amp_rp_mean": float(amp_rp_mean),
                "z_joint": float(z_joint),
            }

    if best_win_state is None:
        return _empty_candidate_result(return_waveform)

    # Deferred post-evaluation strictly on the winning window (bit-for-bit identical, avoids wasted work!)
    i = best_win_state["i"]
    j = best_win_state["j"]
    w_days = best_win_state["w_days"]
    sign_dir = best_win_state["sign_dir"]
    in_mask = best_win_state["in_mask"]
    n_in = best_win_state["n_in"]
    n_out = best_win_state["n_out"]
    b_g = best_win_state["b_g"]
    sig_g = best_win_state["sig_g"]
    dg_in = best_win_state["dg_in"]
    sig_g_in = best_win_state["sig_g_in"]
    zg_in = best_win_state["zg_in"]
    z_g_win = best_win_state["z_g_win"]
    z_g_loo = best_win_state["z_g_loo"]
    k_max = best_win_state["k_max"]
    bp_in_ok = best_win_state["bp_in_ok"]
    rp_in_ok = best_win_state["rp_in_ok"]
    zbp_pt = best_win_state["zbp_pt"]
    zrp_pt = best_win_state["zrp_pt"]
    has_bp_out = best_win_state["has_bp_out"]
    has_rp_out = best_win_state["has_rp_out"]
    has_bp = best_win_state["has_bp"]
    has_rp = best_win_state["has_rp"]
    b_bp = best_win_state["b_bp"]
    sig_bp = best_win_state["sig_bp"]
    se_bp = best_win_state["se_bp"]
    z_bp_win = best_win_state["z_bp_win"]
    amp_bp_mean = best_win_state["amp_bp_mean"]
    b_rp = best_win_state["b_rp"]
    sig_rp = best_win_state["sig_rp"]
    se_rp = best_win_state["se_rp"]
    z_rp_win = best_win_state["z_rp_win"]
    amp_rp_mean = best_win_state["amp_rp_mean"]
    z_joint = best_win_state["z_joint"]

    amp_g_mean = float(np.mean(dg_in))
    sorted_dg = np.sort(dg_in)
    amp_g_peak = float(sorted_dg[-1])
    amp_g_second = float(sorted_dg[-2]) if n_in >= 2 else 0.0

    denom_pt = np.sqrt(
        1.0
        + np.where(bp_in_ok & has_bp, 0.4225, 0.0)
        + np.where(rp_in_ok & has_rp, 0.4225, 0.0)
    )
    z3_pt = (zg_in + 0.65 * zbp_pt + 0.65 * zrp_pt) / denom_pt
    marked_local = (
        (dg_in > 0.0)
        & ((zg_in >= acc_cfg.min_marked_transit_z) | (z3_pt >= acc_cfg.min_marked_transit_z3))
        & (
            (dg_in >= acc_cfg.min_marked_frac_of_peak * max(amp_g_peak, 1e-6))
            | ((zg_in >= 3.0) & (dg_in >= acc_cfg.min_amp_g_mean))
        )
    )
    marked_global = [int(i + k) for k in np.where(marked_local)[0].tolist()]
    marked_times = [float(t[k]) for k in marked_global]
    if tids_arr is not None and len(tids_arr) == n:
        marked_tids = [int(tids_arr[k]) for k in marked_global]
    else:
        marked_tids = list(marked_global)
    n_distinct_marked_tids = int(len(set(marked_tids)))
    marked_span_days = float(marked_times[-1] - marked_times[0]) if len(marked_times) >= 2 else 0.0

    br_indices = marked_global if marked_global else list(range(i, j + 1))
    br = compute_verified_bracketing_duration(
        t,
        tids_arr,
        rg64,
        rge64,
        b_g=b_g,
        sig_g=sig_g,
        sign_dir=sign_dir,
        amp_g_peak=amp_g_peak,
        marked_indices=br_indices,
        rbp=rbp64 if has_bp_out else None,
        rbpe=rbpe64 if has_bp_out else None,
        b_bp=b_bp if has_bp_out else None,
        sig_bp=sig_bp if has_bp_out else None,
        rrp=rrp64 if has_rp_out else None,
        rrpe=rrpe64 if has_rp_out else None,
        b_rp=b_rp if has_rp_out else None,
        sig_rp=sig_rp if has_rp_out else None,
        acc_cfg=acc_cfg,
    )

    in_var_mean = float(np.sum(sig_g_in * sig_g_in)) / float(n_in * n_in)
    se_g = float(math.sqrt(in_var_mean + (sig_g * sig_g) * (1.5708 / float(n_out))))
    achrom_stats = evaluate_3band_achromaticity(
        amp_g_mean,
        se_g,
        amp_bp_mean if has_bp else None,
        se_bp,
        amp_rp_mean if has_rp else None,
        se_rp,
        acc_cfg=acc_cfg,
    )

    lo_shape = br_indices[0]
    hi_shape = br_indices[-1]
    matched_gauss, matched_skew = compute_shape_correlations(
        t, rg64, b_g, sign_dir, lo_shape, hi_shape, w_days
    )

    in_win_consistency = float(np.mean(dg_in > 0.35 * max(amp_g_peak, 1e-6)))
    bp_to_g = float(np.clip(amp_bp_mean / max(amp_g_mean, 1e-4), -2.0, 4.0)) if has_bp else 0.0
    rp_to_g = float(np.clip(amp_rp_mean / max(amp_g_mean, 1e-4), -2.0, 4.0)) if has_rp else 0.0
    cm_peak_abs = float(np.max(np.abs(cm_g[in_mask]))) if n_in > 0 else 0.0
    cm_mad_peak = float(np.max(cm_mad[in_mask])) if n_in > 0 else 0.0
    if cm_covered_mask is not None and len(cm_covered_mask) == n:
        cm_in_cov = np.asarray(cm_covered_mask[in_mask], dtype=bool)
        cm_covered_n = int(np.sum(cm_in_cov))
    else:
        cm_in_cov = (cm_g[in_mask] != 0.0) | (cm_mad[in_mask] > 0.0)
        cm_covered_n = int(np.sum(cm_in_cov))
    cm_covered = bool(cm_covered_n >= 1)
    cm_covered_frac = float(cm_covered_n / n_in) if n_in > 0 else 0.0

    if cm_tier_mask is not None and len(cm_tier_mask) == n and n_in > 0:
        t_in = np.asarray(cm_tier_mask[in_mask], dtype=np.int8)
        cm_fine_frac = float(np.mean((t_in >= 1) & (t_in <= 3)))
        cm_coarse_frac = float(np.mean((t_in >= 4) & (t_in <= 5)))
        cm_interp_frac = float(np.mean(t_in == 6))
        pos_tiers = t_in[t_in > 0]
        cm_best_tier = CM_TIER_NAMES.get(int(np.min(pos_tiers)), "uncovered") if len(pos_tiers) > 0 else "uncovered"
    else:
        cm_fine_frac = cm_covered_frac if cm_covered else 0.0
        cm_coarse_frac = 0.0
        cm_interp_frac = 0.0
        cm_best_tier = "fine_72m_global_all" if cm_covered else "uncovered"

    t_win = t[in_mask]
    best_eval: dict[str, Any] = {
        "i": int(i),
        "j": int(j),
        "w_days": float(w_days),
        "sign_dir": int(sign_dir),
        "sign": "dip" if sign_dir < 0 else "brightening",
        "t_start": float(br["t_start"]) if br["t_start"] is not None else float(t[i]),
        "t_end": float(br["t_end"]) if br["t_end"] is not None else float(t[j]),
        "t_peak": float(t_win[k_max]),
        "t_prev_norm": br["t_prev_norm"],
        "t_next_norm": br["t_next_norm"],
        "left_bracket_at_baseline": br["left_bracket_at_baseline"],
        "right_bracket_at_baseline": br["right_bracket_at_baseline"],
        "left_bracket_reason": br["left_bracket_reason"],
        "right_bracket_reason": br["right_bracket_reason"],
        "gap_before_days": br["gap_before_days"],
        "gap_after_days": br["gap_after_days"],
        "dur_min": float(br["dur_min_days"]),
        "dur_max": br["dur_max_days"],
        "dur_max_bounded": bool(br["dur_max_bounded"]),
        "dur_max_for_feature": float(br["dur_max_for_feature"]),
        "edge_kind": br["edge_kind"],
        "n_visits_gt1d": int(br["n_visits_gt1d"]),
        "dt_steps_days": br["dt_steps_days"],
        "fov_label": br["fov_label"],
        "dual_fov_confirmed": bool(br["dual_fov_confirmed"]),
        "n_in_win": int(n_in),
        "frac_in_win": float(n_in) / float(n),
        "marked_indices": marked_global,
        "marked_times": marked_times,
        "marked_transit_ids": marked_tids,
        "n_marked_transits": int(len(marked_global)),
        "n_distinct_marked_tids": int(n_distinct_marked_tids),
        "marked_span_days": float(marked_span_days),
        "z_joint": float(z_joint),
        "z_g_win": float(z_g_win),
        "z_g_loo": float(z_g_loo),
        "z_bp_win": float(z_bp_win),
        "z_rp_win": float(z_rp_win),
        "amp_g_mean": float(amp_g_mean),
        "amp_g_peak": float(amp_g_peak),
        "amp_g_second": float(amp_g_second),
        "amp_bp_mean": float(amp_bp_mean),
        "amp_rp_mean": float(amp_rp_mean),
        "bp_to_g": float(bp_to_g),
        "rp_to_g": float(rp_to_g),
        "has_bp": bool(has_bp),
        "has_rp": bool(has_rp),
        "achrom_stats": achrom_stats,
        "achromatic_3band": bool(achrom_stats["achromatic_3band"]),
        "chromatic_3band": bool(achrom_stats["chromatic_3band"]),
        "chromatic_2band": bool(achrom_stats["chromatic_2band"]),
        "in_win_consistency": float(in_win_consistency),
        "loo_ratio": float(z_g_loo / max(abs(z_g_win), 1e-4)),
        "second_to_peak": float(amp_g_second / max(abs(amp_g_peak), 1e-5)),
        "matched_gauss_corr": float(matched_gauss),
        "matched_skew_corr": float(matched_skew),
        "cm_peak_abs": float(cm_peak_abs),
        "cm_mad_peak": float(cm_mad_peak),
        "cm_covered": bool(cm_covered),
        "cm_covered_n_transits": int(cm_covered_n),
        "cm_covered_frac": round(float(cm_covered_frac), 4),
        "cm_fine_covered_frac": round(float(cm_fine_frac), 4),
        "cm_coarse_covered_frac": round(float(cm_coarse_frac), 4),
        "cm_interp_covered_frac": round(float(cm_interp_frac), 4),
        "cm_best_tier": str(cm_best_tier),
        "b_g": float(b_g),
        "sig_g": float(sig_g),
        "b_bp": float(b_bp if b_bp is not None else bp_med0),
        "sig_bp": float(sig_bp if sig_bp is not None else sig_bp0),
        "b_rp": float(b_rp if b_rp is not None else rp_med0),
        "sig_rp": float(sig_rp if sig_rp is not None else sig_rp0),
    }

    g_centered = rg64 - g_med0
    g_std = float(np.std(g_centered))
    global_skew = float(np.mean((g_centered / max(g_std, 1e-6)) ** 3))
    # Compute Lomb-Scargle periodicity STRICTLY on the out-of-event baseline (`out_mask`)
    # so a single isolated high-SNR transient (e.g., microlensing / single deep eclipse)
    # does not masquerade as a periodic variable, while true periodic stars remain periodic!
    best_out_mask = np.ones(n, dtype=bool)
    best_out_mask[best_eval["i"] : best_eval["j"] + 1] = False
    t_out = t[best_out_mask]
    g_out = rg64[best_out_mask]
    ls_out_power = 0.0
    if len(t_out) >= 12 and float(np.std(g_out)) > 1e-8 and float(t_out[-1] - t_out[0]) > 0.5:
        try:
            pgram_out = lombscargle(t_out, g_out - float(np.mean(g_out)), _LS_ANGULAR_FREQS, normalize=True)
            finite_p = pgram_out[np.isfinite(pgram_out)]
            ls_out_power = float(np.max(finite_p)) if len(finite_p) else 0.0
        except Exception:
            ls_out_power = 0.0
    best_eval["ls_out_power"] = float(np.clip(ls_out_power, 0.0, 1.0))
    best_eval["ls_max_power"] = best_eval["ls_out_power"]

    ach = best_eval["achrom_stats"]
    feat = np.array([
        best_eval["z_joint"],
        best_eval["z_g_win"],
        best_eval["z_g_loo"],
        best_eval["z_bp_win"],
        best_eval["z_rp_win"],
        best_eval["amp_g_mean"],
        best_eval["amp_g_peak"],
        best_eval["amp_g_second"],
        best_eval["amp_bp_mean"],
        best_eval["amp_rp_mean"],
        best_eval["bp_to_g"],
        best_eval["rp_to_g"],
        min(float(ach["chi2"]), 50.0),
        float(ach["p_value"]),
        min(float(ach["max_pairwise_z"]), 15.0),
        1.0 if best_eval["achromatic_3band"] else 0.0,
        1.0 if best_eval["has_bp"] else 0.0,
        1.0 if best_eval["has_rp"] else 0.0,
        float(best_eval["n_in_win"]),
        float(best_eval["n_marked_transits"]),
        best_eval["frac_in_win"],
        math.log1p(max(0.0, best_eval["dur_min"])),
        math.log1p(max(0.0, best_eval["dur_max_for_feature"])),
        1.0 if best_eval["dur_max_bounded"] else 0.0,
        float(best_eval["n_visits_gt1d"]),
        math.log1p(max(0.0, best_eval["w_days"])),
        best_eval["in_win_consistency"],
        best_eval["loo_ratio"],
        best_eval["second_to_peak"],
        best_eval["matched_gauss_corr"],
        best_eval["matched_skew_corr"],
        g_mad0,
        bp_mad0,
        rp_mad0,
        global_skew,
        best_eval["ls_max_power"],
        float(star_meta["G"]),
        float(star_meta["bp_rp"]),
        float(star_meta["ruwe"]),
        best_eval["cm_peak_abs"],
        best_eval["cm_mad_peak"],
        1.0 if best_eval["sign_dir"] < 0 else 0.0,
    ], dtype=np.float32)
    feat = np.nan_to_num(feat, nan=0.0, posinf=20.0, neginf=-20.0)

    waveform: np.ndarray | None = None
    if return_waveform:
        t_center = 0.5 * (best_eval["t_start"] + best_eval["t_end"])
        half_span = max(0.5 * best_eval["dur_min"], 0.5 * best_eval["w_days"], 0.15)
        t_lo = t_center - 2.5 * half_span
        t_hi = t_center + 2.5 * half_span
        edges = np.linspace(t_lo, t_hi, 49)
        wf = np.zeros((3, 48), dtype=np.float32)
        b_idx = np.searchsorted(edges, t, side="right") - 1
        in_rng = (b_idx >= 0) & (b_idx < 48)
        if np.any(in_rng):
            sd = float(best_eval["sign_dir"])
            base_sig_wf = max(best_eval["sig_g"], 1e-4)
            sig_g_wf = np.hypot(base_sig_wf, _effective_g_err(rge64, base_sig_wf))
            zg_w = np.clip(((rg64 - best_eval["b_g"]) * sd) / sig_g_wf, -12.0, 12.0)
            zbp_w = np.full(n, np.nan, dtype=np.float64)
            if has_bp_global:
                b_bp_wf = float(best_eval.get("b_bp", bp_med0))
                s_bp_wf = max(float(best_eval.get("sig_bp", sig_bp0)), 1e-4)
                zbp_w[valid_bp] = np.clip(((rbp64[valid_bp] - b_bp_wf) * sd) / s_bp_wf, -12.0, 12.0)
            zrp_w = np.full(n, np.nan, dtype=np.float64)
            if has_rp_global:
                b_rp_wf = float(best_eval.get("b_rp", rp_med0))
                s_rp_wf = max(float(best_eval.get("sig_rp", sig_rp0)), 1e-4)
                zrp_w[valid_rp] = np.clip(((rrp64[valid_rp] - b_rp_wf) * sd) / s_rp_wf, -12.0, 12.0)
            b_in = b_idx[in_rng]
            cnt_g = np.bincount(b_in, minlength=48)
            sum_g = np.bincount(b_in, weights=zg_w[in_rng], minlength=48)
            nz_g = cnt_g > 0
            wf[0, nz_g] = (sum_g[nz_g] / cnt_g[nz_g]).astype(np.float32)

            if has_bp_global:
                m_bp = in_rng & valid_bp
                if np.any(m_bp):
                    b_bp_i = b_idx[m_bp]
                    cnt_bp = np.bincount(b_bp_i, minlength=48)
                    sum_bp = np.bincount(b_bp_i, weights=zbp_w[m_bp], minlength=48)
                    nz_bp = cnt_bp > 0
                    wf[1, nz_bp] = (sum_bp[nz_bp] / cnt_bp[nz_bp]).astype(np.float32)
            if has_rp_global:
                m_rp = in_rng & valid_rp
                if np.any(m_rp):
                    b_rp_i = b_idx[m_rp]
                    cnt_rp = np.bincount(b_rp_i, minlength=48)
                    sum_rp = np.bincount(b_rp_i, weights=zrp_w[m_rp], minlength=48)
                    nz_rp = cnt_rp > 0
                    wf[2, nz_rp] = (sum_rp[nz_rp] / cnt_rp[nz_rp]).astype(np.float32)
        waveform = wf

    return feat, waveform, best_eval

# ---------------------------------------------------------------------------
# Realistic Raw-Flux 3-Band Injection & Strict Marked-Transit Hit Matching
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class InjectionRecord:
    mode: Literal["random_epoch", "sampled_core"]
    amplitude: float
    duration_days: float
    shape: str
    sign: Literal["dip", "brightening"]
    sign_dir: int
    t_center: float
    interval_lo: float
    interval_hi: float
    n_distinct_tids_in_core: int
    sampled_ge2: bool
    c_bp: float
    c_rp: float
    is_chromatic_inj: bool = False
    injected_korbs: tuple[str, ...] = ()


def _evaluate_profile(dt: np.ndarray, dur_days: float, shape: str) -> tuple[np.ndarray, float, float]:
    """Return (profile_values, exact_core_offset_lo, exact_core_offset_hi) without inflating 0.05d profiles."""
    if shape == "boxcar":
        half_w = 0.5 * dur_days
        prof = (np.abs(dt) <= half_w).astype(np.float64)
        return prof, -half_w, half_w
    if shape == "gaussian":
        sigma = max(dur_days / 2.354820045, 0.005)
        prof = np.exp(np.clip(-0.5 * (dt / sigma) ** 2, -60.0, 0.0))
        half_w = 0.5 * dur_days
        return prof, -half_w, half_w
    tau_in = max(0.18 * dur_days, 0.004)
    tau_out = max(0.65 * dur_days, 0.010)
    prof = np.where(
        dt < 0.0,
        np.exp(np.clip(-0.5 * (dt / tau_in) ** 2, -60.0, 0.0)),
        np.exp(np.clip(-dt / tau_out, -60.0, 0.0)),
    )
    lo_off = -tau_in * math.sqrt(2.0 * math.log(1.0 / 0.45))
    hi_off = tau_out * math.log(1.0 / 0.45)
    return prof, lo_off, hi_off


def _classify_injected_korbs(
    *,
    amp: float,
    dur_days: float,
    shape: str,
    sign_dir: int,
    is_chromatic_inj: bool,
) -> tuple[str, ...]:
    """Ground-truth Korb 1-6 multi-label classes for an injected physical event."""
    out: list[str] = []
    if sign_dir < 0:
        if 0.004 <= amp < 0.03:
            out.append("KORB_1_ULTRAFINE_DIP")
        elif amp >= 0.03:
            out.append("KORB_2_DEEP_DIP")
        if shape == "skewed_dust":
            out.append("KORB_3_ASYMMETRIC_DUST")
        if dur_days >= 20.0:
            out.append("KORB_4_LONG_ECLIPSE_RING")
        if is_chromatic_inj:
            out.append("KORB_5_CHROMATIC_DIP")
    else:
        out.append("KORB_6_CLEAN_BRIGHTENING")
    return tuple(out)


def inject_3band_event_raw(
    star: dict[str, Any],
    cm_model: CommonModeModel,
    *,
    amp: float,
    dur_days: float,
    shape: str,
    sign_dir: int,
    mode: Literal["random_epoch", "sampled_core"],
    rng: np.random.Generator,
) -> tuple[dict[str, Any], InjectionRecord] | None:
    """
    Inject a multiplicative 3-band event into RAW flux BEFORE baseline & BEFORE common-mode,
    then freshly recompute common-mode via `prepare_star_photometry(...)`!
    """
    t = np.asarray(star["t"], dtype=np.float64)
    tids = np.asarray(star["tid"], dtype=np.int64)
    n = len(t)
    if n < 15:
        return None

    chosen: tuple[float, np.ndarray, float, float, int, bool] | None = None
    if mode == "random_epoch":
        t0 = float(rng.uniform(float(t[0]), float(t[-1])))
        dt = t - t0
        prof, lo_off, hi_off = _evaluate_profile(dt, dur_days, shape)
        lo_t = t0 + lo_off
        hi_t = t0 + hi_off
        in_core = (t >= lo_t) & (t <= hi_t)
        core_tids = tids[in_core]
        n_core = int(len(np.unique(core_tids))) if len(core_tids) > 0 else 0
        span_core = float(t[in_core][-1] - t[in_core][0]) if int(np.sum(in_core)) >= 2 else 0.0
        sampled_ge2 = bool(n_core >= 2 and span_core >= 0.02)
        chosen = (t0, prof, lo_t, hi_t, n_core, sampled_ge2)
    else:
        _, lo_off_ref, hi_off_ref = _evaluate_profile(np.array([0.0]), dur_days, shape)
        core_width = float(hi_off_ref - lo_off_ref)
        dt_adj = np.diff(t)
        valid_pairs = np.where(
            (np.arange(n - 1) >= 1)
            & (np.arange(n - 1) <= n - 3)
            & (dt_adj >= 0.02)
            & (dt_adj <= core_width)
            & (tids[:-1] != tids[1:])
        )[0]
        if len(valid_pairs) == 0:
            return None
        for _ in range(16):
            idx0 = int(valid_pairs[int(rng.integers(0, len(valid_pairs)))])
            t0_lo = float(t[idx0 + 1] - hi_off_ref)
            t0_hi = float(t[idx0] - lo_off_ref)
            t0 = float(rng.uniform(t0_lo, max(t0_lo, t0_hi)))
            dt = t - t0
            prof, lo_off, hi_off = _evaluate_profile(dt, dur_days, shape)
            lo_t = t0 + lo_off
            hi_t = t0 + hi_off
            in_core = (t >= lo_t) & (t <= hi_t)
            n_pts_core = int(np.sum(in_core))
            if n_pts_core < 2 or n_pts_core > int(0.42 * n):
                continue
            core_tids = tids[in_core]
            n_core = int(len(np.unique(core_tids)))
            span_core = float(t[in_core][-1] - t[in_core][0])
            if n_core >= 2 and span_core >= 0.02:
                chosen = (t0, prof, lo_t, hi_t, n_core, True)
                break
        if chosen is None:
            return None

    t0, prof, lo_t, hi_t, n_core, sampled_ge2 = chosen

    is_chromatic_inj = False
    if sign_dir < 0:
        if rng.random() < 0.25:
            # Realistic reddened circumstellar dust (strong BP > G > RP slope -> KORB_5)
            is_chromatic_inj = True
            c_bp = float(rng.uniform(1.45, 2.05))
            c_rp = float(rng.uniform(0.45, 0.72))
        else:
            c_bp = float(rng.uniform(0.95, 1.25))
            c_rp = float(rng.uniform(0.78, 1.05))
    else:
        c_bp = float(rng.uniform(0.85, 1.20))
        c_rp = float(rng.uniform(0.80, 1.10))

    mult_g = np.maximum(1.0 + float(sign_dir) * float(amp) * prof, 1e-4)
    mult_bp = np.maximum(1.0 + float(sign_dir) * float(amp) * c_bp * prof, 1e-4)
    mult_rp = np.maximum(1.0 + float(sign_dir) * float(amp) * c_rp * prof, 1e-4)

    inj_raw_g = np.maximum(np.asarray(star["raw_g_flux"], dtype=np.float64) * mult_g, 1e-6)
    raw_bp = star.get("raw_bp_flux")
    if raw_bp is not None:
        bp64 = np.asarray(raw_bp, dtype=np.float64)
        inj_raw_bp: np.ndarray | None = np.where(np.isfinite(bp64), np.maximum(bp64 * mult_bp, 1e-6), np.nan)
    else:
        inj_raw_bp = None

    raw_rp = star.get("raw_rp_flux")
    if raw_rp is not None:
        rp64 = np.asarray(raw_rp, dtype=np.float64)
        inj_raw_rp: np.ndarray | None = np.where(np.isfinite(rp64), np.maximum(rp64 * mult_rp, 1e-6), np.nan)
    else:
        inj_raw_rp = None

    phot = prepare_star_photometry(
        star,
        cm_model,
        raw_g_flux=inj_raw_g,
        raw_bp_flux=inj_raw_bp,
        raw_rp_flux=inj_raw_rp,
    )
    inj_korbs = _classify_injected_korbs(
        amp=float(amp),
        dur_days=float(dur_days),
        shape=str(shape),
        sign_dir=int(sign_dir),
        is_chromatic_inj=is_chromatic_inj,
    )
    rec = InjectionRecord(
        mode=mode,
        amplitude=float(amp),
        duration_days=float(dur_days),
        shape=str(shape),
        sign="dip" if sign_dir < 0 else "brightening",
        sign_dir=int(sign_dir),
        t_center=float(t0),
        interval_lo=float(lo_t),
        interval_hi=float(hi_t),
        n_distinct_tids_in_core=int(n_core),
        sampled_ge2=bool(sampled_ge2),
        c_bp=float(c_bp),
        c_rp=float(c_rp),
        is_chromatic_inj=bool(is_chromatic_inj),
        injected_korbs=inj_korbs,
    )
    return phot, rec


def check_strict_injection_hit(info: dict[str, Any], inj: InjectionRecord) -> bool:
    """Strict hit matching: matching sign AND >= 2 DISTINCT *marked* transit_ids in [interval_lo, interval_hi]."""
    if str(info.get("sign")) != inj.sign:
        return False
    m_times = info.get("marked_times") or []
    m_tids = info.get("marked_transit_ids") or []
    if len(m_times) < 2 or len(m_times) != len(m_tids):
        return False
    lo = float(inj.interval_lo)
    hi = float(inj.interval_hi)
    matched_tids = {
        int(tid)
        for t_val, tid in zip(m_times, m_tids)
        if lo <= float(t_val) <= hi
    }
    return len(matched_tids) >= 2


def inject_hard_negative_raw(
    star: dict[str, Any],
    cm_model: CommonModeModel,
    rng: np.random.Generator,
) -> dict[str, Any]:
    """Inject realistic instrumental/periodic artifacts into RAW flux, then recompute common-mode."""
    gf = np.asarray(star["raw_g_flux"], dtype=np.float64).copy()
    bpf = np.asarray(star["raw_bp_flux"], dtype=np.float64).copy() if star.get("raw_bp_flux") is not None else None
    rpf = np.asarray(star["raw_rp_flux"], dtype=np.float64).copy() if star.get("raw_rp_flux") is not None else None
    n = len(gf)
    mode = int(rng.integers(0, 4))

    if mode == 0:
        k = int(rng.integers(0, n))
        mult = max(1.0 + float(rng.uniform(0.03, 0.25)) * (-1 if rng.random() < 0.5 else 1), 1e-4)
        gf[k] *= mult
        if bpf is not None and math.isfinite(bpf[k]):
            bpf[k] *= mult
    elif mode == 1:
        k = int(rng.integers(1, max(2, n - 3)))
        m = int(rng.integers(2, max(3, min(5, n - k))))
        mult = max(1.0 + float(rng.uniform(0.015, 0.08)) * (-1 if rng.random() < 0.5 else 1), 1e-4)
        gf[k : k + m] *= mult
    elif mode == 2:
        k = int(rng.integers(1, max(2, n - 3)))
        m = int(rng.integers(2, max(3, min(5, n - k))))
        amp = float(rng.uniform(0.015, 0.08))
        gf[k : k + m] *= max(1.0 - amp, 1e-4)
        if bpf is not None:
            ok = np.isfinite(bpf[k : k + m])
            bpf[k : k + m][ok] *= (1.0 + amp * 1.4)
        if rpf is not None:
            ok = np.isfinite(rpf[k : k + m])
            rpf[k : k + m][ok] *= (1.0 + amp * 1.1)
    else:
        per = float(10.0 ** rng.uniform(math.log10(0.3), math.log10(15.0)))
        amp = float(rng.uniform(0.012, 0.06))
        ph = float(rng.uniform(0, 2.0 * math.pi))
        wave = amp * np.sin(2.0 * math.pi * np.asarray(star["t"], dtype=np.float64) / per + ph)
        gf *= np.maximum(1.0 + wave, 1e-4)
        if bpf is not None:
            ok = np.isfinite(bpf)
            bpf[ok] *= np.maximum(1.0 + wave[ok] * 1.1, 1e-4)
        if rpf is not None:
            ok = np.isfinite(rpf)
            rpf[ok] *= np.maximum(1.0 + wave[ok] * 0.9, 1e-4)

    return prepare_star_photometry(
        star,
        cm_model,
        raw_g_flux=gf,
        raw_bp_flux=bpf,
        raw_rp_flux=rpf,
    )


# ---------------------------------------------------------------------------
# Pure-NumPy + PyTorch GPU / sklearn Hybrid Scorer Backends
# ---------------------------------------------------------------------------
class NumpyStandardScaler:
    """Zero-dependency StandardScaler fitted strictly on TRAIN."""

    def __init__(self) -> None:
        self.mean_: np.ndarray | None = None
        self.scale_: np.ndarray | None = None

    def fit(self, X: np.ndarray) -> "NumpyStandardScaler":
        X64 = np.asarray(X, dtype=np.float64)
        self.mean_ = np.mean(X64, axis=0)
        std = np.std(X64, axis=0)
        self.scale_ = np.where(std > 1e-8, std, 1.0)
        return self

    def transform(self, X: np.ndarray) -> np.ndarray:
        if self.mean_ is None or self.scale_ is None:
            raise RuntimeError("NumpyStandardScaler used before fit()")
        X64 = np.asarray(X, dtype=np.float64)
        out = (X64 - self.mean_) / self.scale_
        return np.nan_to_num(out, nan=0.0, posinf=10.0, neginf=-10.0).astype(np.float32)

    def fit_transform(self, X: np.ndarray) -> np.ndarray:
        return self.fit(X).transform(X)


class NumpyBoostedStumpClassifier:
    """Genuine gradient-boosted decision stump ensemble with VAL_SELECT checkpoint selection."""

    def __init__(
        self,
        n_estimators: int = 120,
        learning_rate: float = 0.08,
        l2_reg: float = 2.0,
        n_quantiles: int = 16,
    ) -> None:
        self.n_estimators = int(n_estimators)
        self.learning_rate = float(learning_rate)
        self.l2_reg = float(l2_reg)
        self.n_quantiles = int(n_quantiles)
        self.init_logit: float = 0.0
        self.stumps: list[tuple[int, float, float, float]] = []
        self.best_val_auc: float = 0.5

    def fit(
        self,
        X_tr: np.ndarray,
        y_tr: np.ndarray,
        X_val_sel: np.ndarray | None = None,
        y_val_sel: np.ndarray | None = None,
    ) -> "NumpyBoostedStumpClassifier":
        X = np.asarray(X_tr, dtype=np.float64)
        y = np.asarray(y_tr, dtype=np.float64)
        n, d = X.shape
        if n < 2 or len(np.unique(y)) < 2:
            raise ValueError(f"NumpyBoostedStumpClassifier.fit() requires >= 2 classes, got n={n}")
        pos_rate = float(np.clip(np.mean(y), 1e-4, 1.0 - 1e-4))
        self.init_logit = math.log(pos_rate / (1.0 - pos_rate))
        f_tr = np.full(n, self.init_logit, dtype=np.float64)

        has_val = X_val_sel is not None and y_val_sel is not None and len(y_val_sel) > 0
        Xv = np.asarray(X_val_sel, dtype=np.float64) if has_val else None
        yv = np.asarray(y_val_sel, dtype=np.int64) if has_val else None
        f_va = np.full(len(yv), self.init_logit, dtype=np.float64) if (has_val and yv is not None) else None

        q_grid = np.linspace(0.08, 0.92, self.n_quantiles)
        cand_thresh: list[np.ndarray] = [np.unique(np.quantile(X[:, j], q_grid)) for j in range(d)]

        all_stumps: list[tuple[int, float, float, float]] = []
        best_n = 0
        best_auc = -1.0

        for m in range(self.n_estimators):
            p = _safe_sigmoid(f_tr)
            g = p - y
            h = np.maximum(p * (1.0 - p), 1e-5)
            tot_g = float(np.sum(g))
            tot_h = float(np.sum(h))

            best_gain = -1.0
            best_split: tuple[int, float, float, float] | None = None
            lam = self.l2_reg
            base_score = (tot_g * tot_g) / (tot_h + lam)

            for j in range(d):
                qs = cand_thresh[j]
                if len(qs) == 0:
                    continue
                col = X[:, j]
                left_mask = col[:, None] <= qs[None, :]
                g_l = left_mask.T @ g
                h_l = left_mask.T @ h
                g_r = tot_g - g_l
                h_r = tot_h - h_l
                gains = (g_l * g_l) / (h_l + lam) + (g_r * g_r) / (h_r + lam) - base_score
                k_best = int(np.argmax(gains))
                gain_k = float(gains[k_best])
                if gain_k > best_gain:
                    best_gain = gain_k
                    w_l = float(-g_l[k_best] / (h_l[k_best] + lam))
                    w_r = float(-g_r[k_best] / (h_r[k_best] + lam))
                    best_split = (j, float(qs[k_best]), w_l, w_r)

            if best_split is None or best_gain <= 1e-9:
                break

            j_b, th_b, w_l, w_r = best_split
            all_stumps.append(best_split)
            f_tr += self.learning_rate * np.where(X[:, j_b] <= th_b, w_l, w_r)

            if has_val and Xv is not None and yv is not None and f_va is not None:
                f_va += self.learning_rate * np.where(Xv[:, j_b] <= th_b, w_l, w_r)
                if (m + 1) % 5 == 0 or (m + 1) == self.n_estimators:
                    auc_v = compute_roc_auc(yv, _safe_sigmoid(f_va))
                    if auc_v > best_auc:
                        best_auc = auc_v
                        best_n = len(all_stumps)

        if has_val and best_n > 0:
            self.stumps = all_stumps[:best_n]
            self.best_val_auc = float(best_auc)
        else:
            self.stumps = all_stumps
            self.best_val_auc = 0.5
        return self

    def predict_proba(self, X: np.ndarray) -> np.ndarray:
        X64 = np.asarray(X, dtype=np.float64)
        f = np.full(len(X64), self.init_logit, dtype=np.float64)
        for j, th, w_l, w_r in self.stumps:
            f += self.learning_rate * np.where(X64[:, j] <= th, w_l, w_r)
        p1 = _safe_sigmoid(f)
        return np.column_stack([1.0 - p1, p1])


class NumpyConv1DWaveformScorer:
    """Pure-NumPy 1D-conv filter bank + MLP fallback with VAL_SELECT checkpoint selection."""

    def __init__(self, n_scalar: int, hidden_dim: int = 24, seed: int = 42) -> None:
        self.n_scalar = int(n_scalar)
        self.hidden_dim = int(hidden_dim)
        self.seed = int(seed)
        self.scaler = NumpyStandardScaler()
        self.W1: np.ndarray | None = None
        self.b1: np.ndarray | None = None
        self.W2: np.ndarray | None = None
        self.b2: np.ndarray | None = None
        self.best_val_auc: float = 0.5

    @staticmethod
    def _conv_features(W: np.ndarray) -> np.ndarray:
        W64 = np.asarray(W, dtype=np.float64)
        n = W64.shape[0]
        if n == 0:
            return np.zeros((0, 18), dtype=np.float32)
        k_narrow = np.array([0.0, 0.25, 0.50, 0.25, 0.0], dtype=np.float64)
        k_broad = np.exp(-0.5 * ((np.arange(9) - 4.0) / 2.2) ** 2)
        k_broad /= np.sum(k_broad)
        k_skew = np.array([0.05, 0.15, 0.45, 0.35, 0.25, 0.18, 0.12, 0.08, 0.04], dtype=np.float64)
        k_skew /= np.sum(k_skew)

        feats: list[np.ndarray] = []
        for ch in range(3):
            x = W64[:, ch, :]
            center = x[:, 16:32]
            wings = np.concatenate([x[:, :12], x[:, 36:]], axis=1)
            feats.append(np.mean(center, axis=1))
            feats.append(np.max(center, axis=1))
            feats.append(np.mean(wings, axis=1))
            for kern in (k_narrow, k_broad, k_skew):
                kl = len(kern)
                windows = np.lib.stride_tricks.sliding_window_view(x, kl, axis=1)
                conv = np.tensordot(windows, kern, axes=([2], [0]))
                feats.append(np.max(conv, axis=1))
        return np.column_stack(feats).astype(np.float32)

    def _joint_input(self, X: np.ndarray, W: np.ndarray, *, fit_scaler: bool = False) -> np.ndarray:
        conv_f = self._conv_features(W)
        raw = np.hstack([np.asarray(X, dtype=np.float32), conv_f])
        return self.scaler.fit_transform(raw) if fit_scaler else self.scaler.transform(raw)

    def fit(
        self,
        X_tr: np.ndarray,
        W_tr: np.ndarray,
        y_tr: np.ndarray,
        X_val_sel: np.ndarray,
        W_val_sel: np.ndarray,
        y_val_sel: np.ndarray,
        *,
        epochs: int = 20,
        lr: float = 0.03,
        l2: float = 1e-2,
    ) -> "NumpyConv1DWaveformScorer":
        Z_tr = self._joint_input(X_tr, W_tr, fit_scaler=True).astype(np.float64)
        Z_va = self._joint_input(X_val_sel, W_val_sel, fit_scaler=False).astype(np.float64)
        y_t = np.asarray(y_tr, dtype=np.float64)
        y_v = np.asarray(y_val_sel, dtype=np.int64)

        rng = np.random.default_rng(self.seed)
        d_in = Z_tr.shape[1]
        h_dim = self.hidden_dim
        W1 = rng.normal(0.0, math.sqrt(2.0 / max(d_in, 1)), size=(d_in, h_dim))
        b1 = np.zeros(h_dim, dtype=np.float64)
        W2 = rng.normal(0.0, math.sqrt(1.0 / max(h_dim, 1)), size=(h_dim,))
        b2 = np.array(0.0, dtype=np.float64)

        best_auc = -1.0
        best_weights = (W1.copy(), b1.copy(), W2.copy(), b2.copy())
        n_tr = len(y_t)
        bs = min(128, max(16, n_tr))

        for _ in range(max(4, int(epochs))):
            perm = rng.permutation(n_tr)
            for st in range(0, n_tr, bs):
                idx = perm[st : st + bs]
                zb = Z_tr[idx]
                yb = y_t[idx]
                pre = zb @ W1 + b1
                h = np.tanh(np.clip(pre, -20.0, 20.0))
                logits = h @ W2 + b2
                p = _safe_sigmoid(logits)
                dl = (p - yb) / float(len(idx))
                gW2 = h.T @ dl + l2 * W2
                gb2 = float(np.sum(dl))
                dh = np.outer(dl, W2) * (1.0 - h * h)
                gW1 = zb.T @ dh + l2 * W1
                gb1 = np.sum(dh, axis=0)

                W2 -= lr * np.clip(gW2, -5.0, 5.0)
                b2 -= lr * float(np.clip(gb2, -5.0, 5.0))
                W1 -= lr * np.clip(gW1, -5.0, 5.0)
                b1 -= lr * np.clip(gb1, -5.0, 5.0)

            h_va = np.tanh(np.clip(Z_va @ W1 + b1, -20.0, 20.0))
            p_va = _safe_sigmoid(h_va @ W2 + b2)
            auc_v = compute_roc_auc(y_v, p_va)
            if auc_v > best_auc:
                best_auc = auc_v
                best_weights = (W1.copy(), b1.copy(), W2.copy(), b2.copy())

        self.W1, self.b1, self.W2, self.b2 = best_weights
        self.best_val_auc = float(best_auc)
        return self

    def predict(self, X: np.ndarray, W: np.ndarray) -> np.ndarray:
        if len(X) == 0 or self.W1 is None or self.b1 is None or self.W2 is None or self.b2 is None:
            return np.zeros(len(X), dtype=np.float32)
        Z = self._joint_input(X, W, fit_scaler=False).astype(np.float64)
        h = np.tanh(np.clip(Z @ self.W1 + self.b1, -20.0, 20.0))
        return _safe_sigmoid(h @ self.W2 + self.b2).astype(np.float32)


if HAS_TORCH:

    class MultiBandDipCNN(nn.Module):  # type: ignore[misc]
        """PyTorch 3-channel (G/BP/RP) 1D-CNN + scalar fusion network (CUDA/CPU)."""

        def __init__(self, n_scalar: int) -> None:
            super().__init__()
            self.n_scalar = int(n_scalar)
            self.conv = nn.Sequential(
                nn.Conv1d(3, 24, kernel_size=5, padding=2),
                nn.BatchNorm1d(24),
                nn.SiLU(),
                nn.Conv1d(24, 32, kernel_size=5, padding=2),
                nn.BatchNorm1d(32),
                nn.SiLU(),
                nn.MaxPool1d(2),
                nn.Conv1d(32, 48, kernel_size=3, padding=1),
                nn.BatchNorm1d(48),
                nn.SiLU(),
                nn.AdaptiveAvgPool1d(4),
                nn.Flatten(),
            )
            self.head = nn.Sequential(
                nn.Linear(48 * 4 + int(n_scalar), 96),
                nn.BatchNorm1d(96),
                nn.SiLU(),
                nn.Dropout(0.25),
                nn.Linear(96, 32),
                nn.SiLU(),
                nn.Linear(32, 1),
            )

        def forward(self, wf: Any, sc: Any) -> Any:
            h = self.conv(wf)
            return self.head(torch.cat([h, sc], dim=1)).squeeze(-1)


class PortableTorchCNNWrapper:
    """GPU-ready PyTorch 1D-CNN wrapper serializing weights as plain CPU NumPy arrays."""

    def __init__(
        self,
        n_scalar: int,
        scaler: NumpyStandardScaler,
        state_numpy: dict[str, np.ndarray],
        *,
        device_trained: str = "cpu",
        best_val_auc: float = 0.5,
    ) -> None:
        self.n_scalar = int(n_scalar)
        self.scaler = scaler
        self.state_numpy = state_numpy
        self.device_trained = str(device_trained)
        self.best_val_auc = float(best_val_auc)
        self._model_cache: Any = None

    def _get_model(self, device: Any) -> Any:
        if not HAS_TORCH or torch is None:
            raise RuntimeError("PyTorch is required to run PortableTorchCNNWrapper")
        if self._model_cache is None:
            model = MultiBandDipCNN(self.n_scalar)
            sd = {k: torch.as_tensor(np.array(v, copy=True)) for k, v in self.state_numpy.items()}
            model.load_state_dict(sd)
            model.eval()
            self._model_cache = model
        self._model_cache.to(device)
        self._model_cache.eval()
        return self._model_cache

    def predict(self, X: np.ndarray, W: np.ndarray, *, prefer_cuda: bool = True) -> np.ndarray:
        if len(X) == 0:
            return np.zeros(0, dtype=np.float64)
        if not HAS_TORCH or torch is None:
            raise RuntimeError("PyTorch is required to run PortableTorchCNNWrapper")
        device = torch.device("cuda" if (prefer_cuda and torch.cuda.is_available()) else "cpu")
        model = self._get_model(device)
        Xs = np.ascontiguousarray(self.scaler.transform(X), dtype=np.float32)
        W32 = np.ascontiguousarray(W, dtype=np.float32)
        preds: list[np.ndarray] = []
        with torch.no_grad():
            for st in range(0, len(X), 1024):
                wb = torch.from_numpy(np.ascontiguousarray(W32[st : st + 1024], dtype=np.float32)).to(device)
                sb = torch.from_numpy(np.ascontiguousarray(Xs[st : st + 1024], dtype=np.float32)).to(device)
                preds.append(torch.sigmoid(model(wb, sb).double()).detach().cpu().numpy())
        return np.concatenate(preds).astype(np.float64)

    def __getstate__(self) -> dict[str, Any]:
        d = dict(self.__dict__)
        d["_model_cache"] = None
        return d


def _extract_pos_proba(model: Any, X: np.ndarray) -> np.ndarray:
    probs = np.asarray(model.predict_proba(X), dtype=np.float64)
    if probs.ndim == 1:
        return probs
    classes = getattr(model, "classes_", None)
    if classes is not None:
        matches = np.where(np.asarray(classes) == 1)[0]
        if len(matches) == 0:
            return np.zeros(len(X), dtype=np.float64)
        return probs[:, int(matches[0])]
    return probs[:, 1] if probs.shape[1] > 1 else probs[:, 0]


def train_tabular_model(
    X_tr: np.ndarray,
    y_tr: np.ndarray,
    X_val_sel: np.ndarray,
    y_val_sel: np.ndarray,
    *,
    seed: int = 42,
) -> tuple[Any, np.ndarray, dict[str, Any]]:
    """Train tabular GBDT strictly on TRAIN, selecting best config/checkpoint strictly on VAL_SELECT."""
    y_arr = np.asarray(y_tr, dtype=np.int64)
    if len(y_arr) < 2 or len(np.unique(y_arr)) < 2:
        raise ValueError(f"train_tabular_model requires >= 2 classes in TRAIN, got n={len(y_arr)}")
    if HAS_SKLEARN and HistGradientBoostingClassifier is not None:
        best_model = None
        best_auc = -1.0
        best_p_va = np.zeros(len(y_val_sel), dtype=np.float64)
        best_cfg: dict[str, Any] = {}
        configs = (
            {"max_iter": 250, "learning_rate": 0.05, "max_leaf_nodes": 31, "min_samples_leaf": 25, "l2_regularization": 2.0},
            {"max_iter": 350, "learning_rate": 0.04, "max_leaf_nodes": 23, "min_samples_leaf": 35, "l2_regularization": 5.0},
        )
        for cfg in configs:
            clf = HistGradientBoostingClassifier(**cfg, early_stopping=False, random_state=seed)
            clf.fit(X_tr, y_arr)
            p_va = _extract_pos_proba(clf, X_val_sel) if len(X_val_sel) > 0 else np.zeros(0, dtype=np.float64)
            auc_v = compute_roc_auc(y_val_sel, p_va) if len(y_val_sel) > 0 else 0.5
            if auc_v > best_auc:
                best_auc = auc_v
                best_model = clf
                best_p_va = p_va
                best_cfg = dict(cfg)
        return best_model, best_p_va.astype(np.float32), {
            "backend": "sklearn_HistGradientBoostingClassifier",
            "val_select_roc_auc": round(float(best_auc), 5),
            "selected_hyperparams": best_cfg,
        }

    clf_np = NumpyBoostedStumpClassifier(n_estimators=120, learning_rate=0.08, l2_reg=2.0)
    clf_np.fit(X_tr, y_tr, X_val_sel, y_val_sel)
    p_va = clf_np.predict_proba(X_val_sel)[:, 1]
    return clf_np, p_va.astype(np.float32), {
        "backend": "numpy_BoostedStumpClassifier_fallback",
        "val_select_roc_auc": round(float(compute_roc_auc(y_val_sel, p_va)), 5),
        "n_stumps_selected": int(len(clf_np.stumps)),
    }


def train_waveform_model(
    X_tr: np.ndarray,
    W_tr: np.ndarray,
    y_tr: np.ndarray,
    X_val_sel: np.ndarray,
    W_val_sel: np.ndarray,
    y_val_sel: np.ndarray,
    *,
    cfg: TrainConfig = TrainConfig(),
) -> tuple[Any, np.ndarray, dict[str, Any]]:
    """Train 1D-CNN + scalar fusion strictly on TRAIN, selecting best checkpoint strictly on VAL_SELECT."""
    y_arr = np.asarray(y_tr, dtype=np.int64)
    if len(y_arr) < 2 or len(np.unique(y_arr)) < 2:
        raise ValueError(f"train_waveform_model requires >= 2 classes in TRAIN, got n={len(y_arr)}")
    if HAS_TORCH and torch is not None and nn is not None:
        scaler = NumpyStandardScaler().fit(X_tr)
        Xs_tr = np.ascontiguousarray(scaler.transform(X_tr), dtype=np.float32)
        Xs_va = np.ascontiguousarray(scaler.transform(X_val_sel), dtype=np.float32) if len(X_val_sel) > 0 else np.zeros((0, Xs_tr.shape[1]), dtype=np.float32)
        W_tr32 = np.ascontiguousarray(W_tr, dtype=np.float32)
        W_va32 = np.ascontiguousarray(W_val_sel, dtype=np.float32) if len(W_val_sel) > 0 else np.zeros((0, 3, 48), dtype=np.float32)

        device = torch.device("cuda" if (cfg.prefer_cuda and torch.cuda.is_available()) else "cpu")
        torch.manual_seed(cfg.seed)
        if device.type == "cuda":
            torch.cuda.manual_seed_all(cfg.seed)

        model = MultiBandDipCNN(Xs_tr.shape[1]).to(device)
        opt = torch.optim.AdamW(model.parameters(), lr=cfg.cnn_lr, weight_decay=2e-3)
        loss_fn = nn.BCEWithLogitsLoss()

        n_tr = len(y_arr)
        bs = min(int(cfg.cnn_batch_size), max(16, n_tr))
        best_auc = -1.0
        best_state: dict[str, np.ndarray] | None = None
        best_p_va = np.zeros(len(y_val_sel), dtype=np.float64)
        n_ep = max(2, int(cfg.cnn_epochs))

        for ep in range(n_ep):
            model.train()
            perm = np.random.default_rng(cfg.seed + 1000 + ep).permutation(n_tr)
            loss_sum = 0.0
            n_batches = 0
            for st in range(0, n_tr, bs):
                idx = perm[st : st + bs]
                if len(idx) < 2:
                    continue
                wb = torch.from_numpy(np.ascontiguousarray(W_tr32[idx], dtype=np.float32)).to(device)
                sb = torch.from_numpy(np.ascontiguousarray(Xs_tr[idx], dtype=np.float32)).to(device)
                yb = torch.from_numpy(np.ascontiguousarray(y_arr[idx], dtype=np.float32)).to(device)
                opt.zero_grad()
                loss = loss_fn(model(wb, sb), yb)
                loss.backward()
                torch.nn.utils.clip_grad_norm_(model.parameters(), 5.0)
                opt.step()
                loss_sum += float(loss.detach().cpu().item())
                n_batches += 1

            model.eval()
            if len(y_val_sel) == 0:
                p_va = np.zeros(0, dtype=np.float64)
                auc_v = 0.5
            else:
                preds: list[np.ndarray] = []
                with torch.no_grad():
                    for st in range(0, len(y_val_sel), 1024):
                        wb = torch.from_numpy(np.ascontiguousarray(W_va32[st : st + 1024], dtype=np.float32)).to(device)
                        sb = torch.from_numpy(np.ascontiguousarray(Xs_va[st : st + 1024], dtype=np.float32)).to(device)
                        preds.append(torch.sigmoid(model(wb, sb).double()).detach().cpu().numpy())
                p_va = np.concatenate(preds).astype(np.float64)
                auc_v = compute_roc_auc(y_val_sel, p_va)
            if auc_v > best_auc:
                best_auc = auc_v
                best_p_va = p_va
                best_state = {k: np.array(v.detach().cpu().numpy(), copy=True) for k, v in model.state_dict().items()}
            if n_tr >= 1000:
                print(
                    f"[v2.1-cnn] ep={ep+1}/{n_ep} device={device} loss={loss_sum/max(n_batches,1):.4f} "
                    f"val_sel_auc={auc_v:.5f} best={best_auc:.5f}",
                    flush=True,
                )

        if best_state is None:
            best_state = {k: v.detach().cpu().numpy().copy() for k, v in model.state_dict().items()}
        wrapper = PortableTorchCNNWrapper(
            n_scalar=Xs_tr.shape[1],
            scaler=scaler,
            state_numpy=best_state,
            device_trained=str(device),
            best_val_auc=float(best_auc),
        )
        return wrapper, best_p_va, {
            "backend": "pytorch_MultiBandDipCNN",
            "device": str(device),
            "cuda_available": bool(torch.cuda.is_available()),
            "epochs": int(cfg.cnn_epochs),
            "val_select_roc_auc": round(float(best_auc), 5),
        }

    wf_np = NumpyConv1DWaveformScorer(n_scalar=X_tr.shape[1], hidden_dim=24, seed=cfg.seed)
    wf_np.fit(X_tr, W_tr, y_tr, X_val_sel, W_val_sel, y_val_sel, epochs=max(12, int(cfg.cnn_epochs)))
    p_va = wf_np.predict(X_val_sel, W_val_sel)
    return wf_np, p_va, {
        "backend": "numpy_Conv1DWaveformScorer_fallback",
        "device": "cpu",
        "cuda_available": False,
        "epochs": int(max(12, int(cfg.cnn_epochs))),
        "val_select_roc_auc": round(float(compute_roc_auc(y_val_sel, p_va)), 5),
    }

# ---------------------------------------------------------------------------
# Single Frozen Deployable Bundle & Identical Acceptance Engine
# ---------------------------------------------------------------------------
@dataclass
class FrozenV2Bundle:
    """
    ONE complete frozen deployable v2_ultrafine bundle (closes Astra P0 #3).
    Contains the TRAIN-only CommonModeModel, tabular GBDT, waveform 1D-CNN,
    VAL_SELECT ensemble weight, VAL_CAL thresholds, exact configs, and cut hash.
    """

    bundle_version: str
    created_utc: str
    cut_config_hash: str
    eligibility_config: EligibilityConfig
    acceptance_config: AcceptanceConfig
    common_mode_config: CommonModeConfig
    split_config: SplitConfig4Way
    common_mode_model: CommonModeModel
    tabular_model: Any
    waveform_model: Any
    w_cnn: float
    threshold_primary: float
    threshold_strict: float
    target_alert_rate: float
    strict_alert_rate: float
    feature_names: tuple[str, ...]
    backend_info: dict[str, Any]
    split_manifest: dict[str, Any] = field(default_factory=dict)
    train_source_ids: set[int] = field(default_factory=set)
    val_select_source_ids: set[int] = field(default_factory=set)
    val_cal_source_ids: set[int] = field(default_factory=set)
    holdout_source_ids: set[int] = field(default_factory=set)
    guard_excluded_source_ids: set[int] = field(default_factory=set)

    def _unit_to_split_map(self) -> tuple[str, float, dict[str, str]]:
        unit_kind = str(self.split_manifest.get("unit_kind") or "tile_id")
        eff_blk = float(
            self.split_manifest.get("effective_block_size_deg")
            or self.split_config.block_size_deg
        )
        mapping: dict[str, str] = {}
        splits_info = self.split_manifest.get("splits") or {}
        for sp_name, sp_meta in splits_info.items():
            for u in sp_meta.get("units") or []:
                mapping[str(u)] = str(sp_name)
        return unit_kind, eff_blk, mapping

    def resolve_star_split_provenance(self, star: dict[str, Any]) -> str:
        """
        Authoritatively resolve exact 4-split + guard provenance (source_id-first):
          - Checks persisted exact `source_id` sets for GUARD_EXCLUDED, TRAIN,
            VAL_SELECT, VAL_CAL, and HOLDOUT_TEST first so a previously calibrated
            or trained star can NEVER become `UNSEEN_SCAN` even under an altered tile_id.
          - For an unseen source_id inside a known development unit (TRAIN/VAL_SELECT/VAL_CAL),
            conservatively attributes it to that dev split (`validated_out_of_sample=False`).
          - NEVER labels a brand-new unseen source_id in a known HOLDOUT tile as `HOLDOUT_TEST`;
            unseen sources in HOLDOUT or new tiles are always labeled `UNSEEN_SCAN`.
        """
        sid = int(star["source_id"])
        if sid in getattr(self, "guard_excluded_source_ids", set()):
            return "GUARD_EXCLUDED"
        if sid in getattr(self, "train_source_ids", set()) or sid in self.common_mode_model.train_source_ids_seen:
            return "TRAIN"
        if sid in getattr(self, "val_select_source_ids", set()):
            return "VAL_SELECT"
        if sid in getattr(self, "val_cal_source_ids", set()):
            return "VAL_CAL"
        if sid in getattr(self, "holdout_source_ids", set()):
            return "HOLDOUT_TEST"

        unit_kind, eff_blk, unit_map = self._unit_to_split_map()
        if unit_map:
            if unit_kind == "tile_id":
                unit_val = str(star.get("tile_id") or "").strip()
            else:
                unit_val = str(star.get("sky_block") or "").strip()
                if not unit_val and "ra" in star and "dec" in star:
                    unit_val = str(
                        compute_sky_block_ids(
                            np.array([float(star["ra"])], dtype=np.float64),
                            np.array([float(star["dec"])], dtype=np.float64),
                            block_size_deg=eff_blk,
                        )[0]
                    )
            if unit_val in unit_map:
                mapped_split = unit_map[unit_val]
                if mapped_split in ("TRAIN", "VAL_SELECT", "VAL_CAL"):
                    return mapped_split

        has_persisted_ids = bool(
            getattr(self, "train_source_ids", set())
            or getattr(self, "val_select_source_ids", set())
            or getattr(self, "val_cal_source_ids", set())
            or getattr(self, "holdout_source_ids", set())
            or getattr(self, "guard_excluded_source_ids", set())
        )
        explicit = str(star.get("split") or "").strip()
        if has_persisted_ids:
            # Never allow an unseen source_id to spoof HOLDOUT_TEST when exact split sets were persisted!
            if explicit in ("TRAIN", "VAL_SELECT", "VAL_CAL", "GUARD_EXCLUDED"):
                return explicit
            return "UNSEEN_SCAN"
        if explicit in ("TRAIN", "VAL_SELECT", "VAL_CAL", "HOLDOUT_TEST", "GUARD_EXCLUDED"):
            return explicit
        return "UNSEEN_SCAN"

    def predict_ensemble_scores(
        self,
        X: np.ndarray,
        W: np.ndarray,
        *,
        prefer_cuda: bool = True,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """Return float64 (ensemble_score, tabular_score, waveform_score). NOT an astrophysical probability!"""
        if len(X) == 0:
            z = np.zeros(0, dtype=np.float64)
            return z, z, z
        p_tab = _extract_pos_proba(self.tabular_model, X).astype(np.float64)
        if isinstance(self.waveform_model, PortableTorchCNNWrapper):
            p_wf = self.waveform_model.predict(X, W, prefer_cuda=prefer_cuda).astype(np.float64)
        else:
            p_wf = self.waveform_model.predict(X, W).astype(np.float64)
        w = float(self.w_cnn)
        ens = ((1.0 - w) * p_tab + w * p_wf).astype(np.float64)
        return ens, p_tab, p_wf

    def verify_integrity(self) -> None:
        expected = compute_cut_config_hash(
            self.eligibility_config,
            self.acceptance_config,
            self.common_mode_config,
            threshold_primary=self.threshold_primary,
            threshold_strict=self.threshold_strict,
            w_cnn=self.w_cnn,
        )
        if expected != self.cut_config_hash:
            raise ValueError(
                f"FrozenV2Bundle cut_config_hash mismatch: expected={expected}, got={self.cut_config_hash}"
            )
        if float(self.threshold_strict) < float(self.threshold_primary) - 1e-12:
            raise ValueError(
                f"FrozenV2Bundle invariant violated: threshold_strict ({self.threshold_strict}) "
                f"< threshold_primary ({self.threshold_primary})"
            )

    def to_manifest_dict(self) -> dict[str, Any]:
        return {
            "bundle_version": self.bundle_version,
            "created_utc": self.created_utc,
            "cut_config_hash": self.cut_config_hash,
            "score_semantics": "uncalibrated_discriminant_ensemble_score_not_astrophysical_probability",
            "w_cnn": float(self.w_cnn),
            "threshold_primary": float(self.threshold_primary),
            "threshold_strict": float(self.threshold_strict),
            "target_alert_rate": float(self.target_alert_rate),
            "strict_alert_rate": float(self.strict_alert_rate),
            "feature_names": list(self.feature_names),
            "eligibility_config": self.eligibility_config.to_dict(),
            "acceptance_config": self.acceptance_config.to_dict(),
            "common_mode_config": self.common_mode_config.to_dict(),
            "common_mode_summary": self.common_mode_model.summary,
            "split_config": self.split_config.to_dict(),
            "split_manifest": self.split_manifest,
            "persisted_source_id_counts": {
                "TRAIN": int(len(getattr(self, "train_source_ids", set()))),
                "VAL_SELECT": int(len(getattr(self, "val_select_source_ids", set()))),
                "VAL_CAL": int(len(getattr(self, "val_cal_source_ids", set()))),
                "HOLDOUT_TEST": int(len(getattr(self, "holdout_source_ids", set()))),
                "GUARD_EXCLUDED": int(len(getattr(self, "guard_excluded_source_ids", set()))),
            },
            "korb_taxonomy_spec": KORB_TAXONOMY_SPEC,
            "backend_info": self.backend_info,
        }

    def save(self, path: Path) -> Path:
        self.verify_integrity()
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("wb") as fh:
            pickle.dump(self, fh, protocol=pickle.HIGHEST_PROTOCOL)
        return p

    @classmethod
    def load(cls, path: Path) -> "FrozenV2Bundle":
        class _AliasUnpickler(pickle.Unpickler):
            def find_class(self, module: str, name: str) -> Any:
                if module in ("v2_1_dr4_pipeline", "v2_1_dr4_pipeline_calibrated"):
                    module = cls.__module__
                return super().find_class(module, name)

        with Path(path).open("rb") as fh:
            obj = _AliasUnpickler(fh).load()
        if not isinstance(obj, cls):
            raise TypeError(f"Expected FrozenV2Bundle in {path}, got {type(obj).__name__}")
        obj.verify_integrity()
        return obj


def evaluate_pre_cluster_acceptance(
    star: dict[str, Any],
    info: dict[str, Any],
    ensemble_score: float,
    threshold: float,
    acc_cfg: AcceptanceConfig,
) -> dict[str, Any]:
    """EXACT single-star pre-cluster acceptance predicate shared identically across benchmark & live scan."""
    sig24 = _clean_opt_float(star.get("phot_g_scanangle_sig24"))
    sig35 = _clean_opt_float(star.get("astro_scanangle_sig35"))
    spurious_flagged = bool(is_dr4_spurious_signal(sig24, sig35))

    pass_spurious = (not acc_cfg.veto_spurious_signal) or (not spurious_flagged)
    pass_marked = (
        int(info.get("n_distinct_marked_tids", 0)) >= int(acc_cfg.min_distinct_marked_transits)
        and float(info.get("marked_span_days", 0.0)) >= float(acc_cfg.min_marked_span_days)
    )
    pass_loo = float(info.get("z_g_loo", 0.0)) >= float(acc_cfg.min_z_g_loo)
    cm_covered = bool(info.get("cm_covered", False))
    pass_cm = float(info.get("cm_peak_abs", 0.0)) <= float(acc_cfg.max_cm_peak_abs)
    if not pass_cm:
        cm_veto_status = "VETOED_FIELD_GLINT"
    elif cm_covered:
        cm_veto_status = "MEASURED_QUIET_FIELD"
    else:
        cm_veto_status = "UNCOVERED_NO_TEMPLATE_BIN"
    pass_amp = float(info.get("amp_g_mean", 0.0)) >= float(acc_cfg.min_amp_g_mean)
    pass_det_vetoes = bool(pass_spurious and pass_marked and pass_loo and pass_cm and pass_amp)
    pass_score = bool(float(ensemble_score) >= float(threshold))
    pre_cluster_accepted = bool(pass_det_vetoes and pass_score)

    return {
        "spurious_signal_flagged": spurious_flagged,
        "pass_spurious_veto": pass_spurious,
        "pass_marked_transits": pass_marked,
        "pass_loo_veto": pass_loo,
        "pass_cm_veto": pass_cm,
        "cm_covered": cm_covered,
        "cm_veto_status": cm_veto_status,
        "pass_amp_floor": pass_amp,
        "pass_deterministic_vetoes": pass_det_vetoes,
        "pass_score_threshold": pass_score,
        "pre_cluster_accepted": pre_cluster_accepted,
    }


def apply_tile_epoch_clustering_veto(
    records: list[dict[str, Any]],
    acc_cfg: AcceptanceConfig,
    *,
    external_tile_peaks: dict[str, list[tuple[int, float]]] | None = None,
) -> list[dict[str, Any]]:
    """
    Post-scan tile-epoch clustering veto applied IDENTICALLY in holdout benchmark & live scan:
      - Veto any pre-cluster-accepted detection sharing `tile_id` with >= 2 OTHER distinct
        pre-cluster-accepted stars (>= 3 distinct stars total) within +-1.5 d.
    """
    win = float(acc_cfg.cluster_window_days)
    min_other = max(1, int(acc_cfg.cluster_min_distinct_stars) - 1)

    def _build_sorted_index(peaks_map: dict[str, list[tuple[int, float]]]) -> dict[str, tuple[np.ndarray, np.ndarray]]:
        idx_out: dict[str, tuple[np.ndarray, np.ndarray]] = {}
        for tile_k, pairs in peaks_map.items():
            if not pairs:
                continue
            tp_arr = np.array([p[1] for p in pairs], dtype=np.float64)
            sid_arr = np.array([p[0] for p in pairs], dtype=np.int64)
            ord_i = np.argsort(tp_arr, kind="mergesort")
            idx_out[tile_k] = (tp_arr[ord_i], sid_arr[ord_i])
        return idx_out

    if external_tile_peaks is not None:
        non_guard_index = _build_sorted_index(external_tile_peaks)
        guard_index = non_guard_index
    else:
        non_guard_peaks: dict[str, list[tuple[int, float]]] = {}
        all_peaks: dict[str, list[tuple[int, float]]] = {}
        for rec in records:
            if not rec.get("pre_cluster_accepted"):
                continue
            tid_str = str(rec["tile_id"])
            pair = (int(rec["source_id"]), float(rec["t_peak"]))
            all_peaks.setdefault(tid_str, []).append(pair)
            if str(rec.get("split") or "") != "GUARD_EXCLUDED":
                non_guard_peaks.setdefault(tid_str, []).append(pair)
        non_guard_index = _build_sorted_index(non_guard_peaks)
        guard_index = _build_sorted_index(all_peaks)

    out: list[dict[str, Any]] = []
    for rec in records:
        r = dict(rec)
        is_guard = str(r.get("split") or "") == "GUARD_EXCLUDED"
        if not r.get("pre_cluster_accepted"):
            r["tile_epoch_cluster_other_stars"] = 0
            r["tile_epoch_cluster_total_stars"] = 0
            r["tile_epoch_cluster_vetoed"] = False
            r["tile_epoch_cluster_guard_isolated"] = is_guard
            r["accepted"] = False
            if "above_strict_threshold" in r:
                r["accepted_strict"] = False
            out.append(r)
            continue

        sid = int(r["source_id"])
        tp = float(r["t_peak"])
        tile = str(r["tile_id"])
        # Non-guard stars strictly query `non_guard_index` so GUARD_EXCLUDED neighbors can NEVER
        # alter HOLDOUT_TEST / VAL_CAL / live non-guard clustering counts. Guard-excluded stars
        # query `guard_index` (`all_peaks`) so a >=3-star guard-band glint cluster is still vetoed!
        idx_entry = (guard_index if is_guard else non_guard_index).get(tile)
        if idx_entry is None:
            n_other = 0
        else:
            tp_arr, sid_arr = idx_entry
            lo = int(np.searchsorted(tp_arr, tp - win, side="left"))
            hi = int(np.searchsorted(tp_arr, tp + win, side="right"))
            if hi > lo:
                cand_sids = sid_arr[lo:hi]
                other_sids = cand_sids[cand_sids != sid]
                n_other = int(len(np.unique(other_sids))) if len(other_sids) > 0 else 0
            else:
                n_other = 0
        vetoed = bool(acc_cfg.apply_tile_epoch_cluster_veto and n_other >= min_other)
        r["tile_epoch_cluster_other_stars"] = int(n_other)
        r["tile_epoch_cluster_total_stars"] = int(n_other + 1)
        r["tile_epoch_cluster_vetoed"] = vetoed
        r["tile_epoch_cluster_guard_isolated"] = is_guard
        r["accepted"] = bool(not vetoed)
        if "above_strict_threshold" in r:
            r["accepted_strict"] = bool(r["accepted"] and r["above_strict_threshold"])
        out.append(r)
    return out


def _build_candidate_record(
    star: dict[str, Any],
    info: dict[str, Any],
    ensemble_score: float,
    tab_score: float,
    wf_score: float,
    acc_flags: dict[str, Any],
    bundle: FrozenV2Bundle,
) -> dict[str, Any]:
    primary_korb, korbs, tags = classify_korb_1_to_6(info)
    sign_mul = -100.0 if info["sign"] == "dip" else 100.0
    split_lbl = bundle.resolve_star_split_provenance(star)
    return {
        "source_id": int(star["source_id"]),
        "source_id_str": str(star["source_id"]),
        "tile_id": str(star["tile_id"]),
        "sky_block": str(star.get("sky_block") or star["tile_id"]),
        "sky_region": str(star["sky_region"]),
        "split": split_lbl,
        "in_training_split": bool(split_lbl == "TRAIN"),
        "in_development_splits": bool(split_lbl in ("TRAIN", "VAL_SELECT", "VAL_CAL")),
        "validated_out_of_sample": bool(split_lbl in ("HOLDOUT_TEST", "UNSEEN_SCAN")),
        "ra": round(float(star["ra"]), 6),
        "dec": round(float(star["dec"]), 6),
        "G": round(float(star["G"]), 3),
        "bp_rp": round(float(star["bp_rp"]), 3),
        "ruwe": round(float(star["ruwe"]), 3),
        "phot_g_scanangle_sig24": star.get("phot_g_scanangle_sig24"),
        "astro_scanangle_sig35": star.get("astro_scanangle_sig35"),
        "primary_korb": primary_korb,
        "korbs": korbs,
        "physics_tags": tags,
        "sign": str(info["sign"]),
        "ensemble_score": round(float(ensemble_score), 6),
        "tabular_score": round(float(tab_score), 6),
        "waveform_score": round(float(wf_score), 6),
        "score_semantics": "uncalibrated_discriminant_ensemble_score_not_astrophysical_probability",
        "threshold_primary": float(bundle.threshold_primary),
        "threshold_strict": float(bundle.threshold_strict),
        "above_strict_threshold": bool(
            float(ensemble_score) >= max(float(bundle.threshold_strict), float(bundle.threshold_primary))
        ),
        "cut_config_hash": bundle.cut_config_hash,
        "g_amp_mean_pct": round(float(info["amp_g_mean"]) * sign_mul, 4),
        "g_amp_peak_pct": round(float(info["amp_g_peak"]) * sign_mul, 4),
        "bp_amp_mean_pct": round(float(info["amp_bp_mean"]) * sign_mul, 4) if info["has_bp"] else None,
        "rp_amp_mean_pct": round(float(info["amp_rp_mean"]) * sign_mul, 4) if info["has_rp"] else None,
        "bp_to_g": round(float(info["bp_to_g"]), 4) if info["has_bp"] else None,
        "rp_to_g": round(float(info["rp_to_g"]), 4) if info["has_rp"] else None,
        "achromatic_3band": bool(info["achromatic_3band"]),
        "chromatic_3band": bool(info["chromatic_3band"]),
        "chromatic_2band": bool((info.get("achrom_stats") or {}).get("chromatic_2band", False)),
        "achrom_stats": info["achrom_stats"],
        "t_start": round(float(info["t_start"]), 5),
        "t_end": round(float(info["t_end"]), 5),
        "t_peak": float(info["t_peak"]),
        "dur_min_days": round(float(info["dur_min"]), 4),
        "dur_max_days": round(float(info["dur_max"]), 4) if (info["dur_max_bounded"] and info["dur_max"] is not None) else None,
        "dur_max_bounded": bool(info["dur_max_bounded"]),
        "edge_kind": info.get("edge_kind"),
        "left_bracket_at_baseline": bool(info.get("left_bracket_at_baseline", False)),
        "right_bracket_at_baseline": bool(info.get("right_bracket_at_baseline", False)),
        "left_bracket_reason": info.get("left_bracket_reason"),
        "right_bracket_reason": info.get("right_bracket_reason"),
        "t_prev_norm": info.get("t_prev_norm"),
        "t_next_norm": info.get("t_next_norm"),
        "n_in_win": int(info["n_in_win"]),
        "n_marked_transits": int(info["n_marked_transits"]),
        "n_distinct_marked_tids": int(info["n_distinct_marked_tids"]),
        "marked_span_days": round(float(info["marked_span_days"]), 4),
        "n_visits_gt1d": int(info["n_visits_gt1d"]),
        "fov_label": info.get("fov_label"),
        "dual_fov_confirmed": bool(info.get("dual_fov_confirmed")),
        "z_joint": round(float(info["z_joint"]), 4),
        "z_g_win": round(float(info["z_g_win"]), 4),
        "z_g_loo": round(float(info["z_g_loo"]), 4),
        "cm_peak_abs": round(float(info["cm_peak_abs"]), 5),
        "cm_covered_n_transits": int(info.get("cm_covered_n_transits", 0)),
        "cm_covered_frac": round(float(info.get("cm_covered_frac", 0.0)), 4),
        "cm_fine_covered_frac": round(float(info.get("cm_fine_covered_frac", 0.0)), 4),
        "cm_coarse_covered_frac": round(float(info.get("cm_coarse_covered_frac", 0.0)), 4),
        "cm_interp_covered_frac": round(float(info.get("cm_interp_covered_frac", 0.0)), 4),
        "cm_best_tier": str(info.get("cm_best_tier", "uncovered")),
        "ls_max_power": round(float(info["ls_max_power"]), 4),
        "matched_gauss_corr": round(float(info["matched_gauss_corr"]), 4),
        "matched_skew_corr": round(float(info["matched_skew_corr"]), 4),
        **acc_flags,
        "tess_followup": summarize_tess_followup(None),
    }


_SPAWN_EXTRACT_STATE: dict[str, Any] = {}


def _strip_loo_template(tpl: _StratumTemplate | None) -> _StratumTemplate | None:
    if tpl is None:
        return None
    return _StratumTemplate(
        tpl.keys, tpl.g_med, tpl.g_mad, tpl.bp_med, tpl.rp_med, tpl.bin_n_stars,
        min_stars=tpl.min_stars, bin_n_bp_stars=tpl.bin_n_bp_stars, bin_n_rp_stars=tpl.bin_n_rp_stars,
        loo_offsets=None, loo_sids=None, loo_g=None, loo_bp=None, loo_rp=None,
    )


def _lightweight_cm_for_non_train(cm_model: CommonModeModel) -> CommonModeModel:
    """Return compact (~2 MB) read-only CommonModeModel copy without LOO arrays (ONLY for strictly non-TRAIN stars!)."""
    out = CommonModeModel(cm_model.cfg)
    out.regional_templates = {k: _strip_loo_template(v) for k, v in cm_model.regional_templates.items() if v is not None}  # type: ignore[misc]
    out.global_mag_templates = {k: _strip_loo_template(v) for k, v in cm_model.global_mag_templates.items() if v is not None}  # type: ignore[misc]
    out.global_all_template = _strip_loo_template(cm_model.global_all_template)
    out.coarse_global_mag_templates = {k: _strip_loo_template(v) for k, v in cm_model.coarse_global_mag_templates.items() if v is not None}  # type: ignore[misc]
    out.coarse_global_all_template = _strip_loo_template(cm_model.coarse_global_all_template)
    out.train_contributor_ids = set()
    out.train_source_ids_seen = set()
    out.summary = dict(cm_model.summary)
    return out


def _init_spawn_extract_worker(cm_model: CommonModeModel, acc_cfg: AcceptanceConfig) -> None:
    for _env_k in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
        os.environ[_env_k] = "1"
    if HAS_TORCH and torch is not None:
        try:
            torch.set_num_threads(1)
        except Exception:
            pass
    _SPAWN_EXTRACT_STATE["cm_model"] = cm_model
    _SPAWN_EXTRACT_STATE["acc_cfg"] = acc_cfg


def _extract_stars_chunk_worker(chunk: list[dict[str, Any]]) -> tuple[np.ndarray, np.ndarray, list[dict[str, Any]]]:
    cm_model = _SPAWN_EXTRACT_STATE["cm_model"]
    acc_cfg = _SPAWN_EXTRACT_STATE["acc_cfg"]
    X_l: list[np.ndarray] = []
    W_l: list[np.ndarray] = []
    infos: list[dict[str, Any]] = []
    for s in chunk:
        phot = prepare_star_photometry(s, cm_model)
        feat, wf, info = extract_v2_candidate(
            s["t"],
            phot["rel_g_cm"],
            phot["rel_ge"],
            phot["rel_bp_cm"],
            phot["rel_bpe"],
            phot["rel_rp_cm"],
            phot["rel_rpe"],
            phot["cm_g"],
            phot["cm_mad"],
            s,
            acc_cfg=acc_cfg,
            return_waveform=True,
            cm_covered_mask=phot.get("cm_covered_mask"),
            cm_tier_mask=phot.get("cm_tier_mask"),
        )
        info["cm_star_covered_frac"] = round(float(phot.get("cm_star_covered_frac", 0.0)), 4)
        X_l.append(feat)
        W_l.append(wf if wf is not None else np.zeros((3, 48), dtype=np.float32))
        infos.append(info)
    if not X_l:
        return np.zeros((0, len(FEATURE_NAMES)), dtype=np.float32), np.zeros((0, 3, 48), dtype=np.float32), []
    return np.stack(X_l), np.stack(W_l), infos


def _extract_stars_features(
    stars: Sequence[dict[str, Any]],
    cm_model: CommonModeModel,
    acc_cfg: AcceptanceConfig,
    *,
    progress_label: str = "",
) -> tuple[np.ndarray, np.ndarray, list[dict[str, Any]]]:
    """Deterministic feature+waveform extraction with clean `spawn` parallelism (zero fork/thread/CUDA deadlock risk)."""
    n_tot = len(stars)
    if n_tot == 0:
        return np.zeros((0, len(FEATURE_NAMES)), dtype=np.float32), np.zeros((0, 3, 48), dtype=np.float32), []
    t_st = time.time()
    nw = _can_use_spawn_pool(n_tot, min_items=2048)
    has_train_contrib = any(int(s["source_id"]) in cm_model.train_contributor_ids for s in stars) if nw >= 2 else True
    if nw >= 2 and not has_train_contrib:
        cm_compact = _lightweight_cm_for_non_train(cm_model)
        chunk_sz = max(128, min(1024, (n_tot + nw * 4 - 1) // (nw * 4)))
        chunks = [list(stars[st : min(st + chunk_sz, n_tot)]) for st in range(0, n_tot, chunk_sz)]
        ctx = mp.get_context("spawn")
        X_parts: list[np.ndarray] = []
        W_parts: list[np.ndarray] = []
        infos: list[dict[str, Any]] = []
        done = 0
        next_log = 20000
        with ctx.Pool(processes=nw, initializer=_init_spawn_extract_worker, initargs=(cm_compact, acc_cfg)) as pool:
            for Xp, Wp, ip in pool.imap(_extract_stars_chunk_worker, chunks):
                X_parts.append(Xp)
                W_parts.append(Wp)
                infos.extend(ip)
                done += len(ip)
                if progress_label and (done >= next_log or done == n_tot):
                    dt = max(time.time() - t_st, 1e-3)
                    print(
                        f"[v2.1-{progress_label}/{nw}w] extracted {done:,}/{n_tot:,} stars "
                        f"({done/dt:.1f} stars/s, elapsed={dt:.1f}s)",
                        flush=True,
                    )
                    next_log += 20000
        return np.concatenate(X_parts, axis=0), np.concatenate(W_parts, axis=0), infos

    X_list: list[np.ndarray] = []
    W_list: list[np.ndarray] = []
    infos = []
    for idx_s, s in enumerate(stars, start=1):
        phot = prepare_star_photometry(s, cm_model)
        feat, wf, info = extract_v2_candidate(
            s["t"],
            phot["rel_g_cm"],
            phot["rel_ge"],
            phot["rel_bp_cm"],
            phot["rel_bpe"],
            phot["rel_rp_cm"],
            phot["rel_rpe"],
            phot["cm_g"],
            phot["cm_mad"],
            s,
            acc_cfg=acc_cfg,
            return_waveform=True,
            cm_covered_mask=phot.get("cm_covered_mask"),
            cm_tier_mask=phot.get("cm_tier_mask"),
        )
        info["cm_star_covered_frac"] = round(float(phot.get("cm_star_covered_frac", 0.0)), 4)
        X_list.append(feat)
        W_list.append(wf if wf is not None else np.zeros((3, 48), dtype=np.float32))
        infos.append(info)
        if progress_label and (idx_s % 25000 == 0 or idx_s == n_tot):
            dt = max(time.time() - t_st, 1e-3)
            print(
                f"[v2.1-{progress_label}] extracted {idx_s:,}/{n_tot:,} stars "
                f"({idx_s/dt:.1f} stars/s, elapsed={dt:.1f}s)",
                flush=True,
            )
    return np.stack(X_list), np.stack(W_list), infos


def _extract_and_score_stars(
    stars: Sequence[dict[str, Any]],
    bundle: FrozenV2Bundle,
    *,
    prefer_cuda: bool = True,
    progress_label: str = "",
    pre_extracted: tuple[np.ndarray, np.ndarray, list[dict[str, Any]]] | None = None,
) -> tuple[list[dict[str, Any]], np.ndarray, np.ndarray, np.ndarray]:
    if not stars:
        z = np.zeros(0, dtype=np.float64)
        return [], z, z, z
    if pre_extracted is not None:
        X_arr, W_arr, infos = pre_extracted
    else:
        X_arr, W_arr, infos = _extract_stars_features(
            stars, bundle.common_mode_model, bundle.acceptance_config, progress_label=progress_label
        )
    ens_scores, tab_scores, wf_scores = bundle.predict_ensemble_scores(X_arr, W_arr, prefer_cuda=prefer_cuda)
    return infos, ens_scores, tab_scores, wf_scores


def _accept_scored_stars(
    stars: Sequence[dict[str, Any]],
    infos: Sequence[dict[str, Any]],
    ens_scores: np.ndarray,
    tab_scores: np.ndarray,
    wf_scores: np.ndarray,
    bundle: FrozenV2Bundle,
    *,
    threshold: float,
) -> list[dict[str, Any]]:
    acc_cfg = bundle.acceptance_config
    pre_records: list[dict[str, Any]] = []
    for s, info, es, ts, ws in zip(stars, infos, ens_scores, tab_scores, wf_scores):
        flags = evaluate_pre_cluster_acceptance(s, info, float(es), float(threshold), acc_cfg)
        pre_records.append(_build_candidate_record(s, info, float(es), float(ts), float(ws), flags, bundle))
    return apply_tile_epoch_clustering_veto(pre_records, acc_cfg)


def score_and_accept_stars(
    stars: Sequence[dict[str, Any]],
    bundle: FrozenV2Bundle,
    *,
    threshold_override: float | None = None,
    prefer_cuda: bool = True,
    progress_label: str = "",
) -> list[dict[str, Any]]:
    """THE SINGLE CANONICAL SCORING + ACCEPTANCE PATH used identically for benchmark AND live scan!"""
    if not stars:
        return []
    th = float(bundle.threshold_primary if threshold_override is None else threshold_override)
    infos, ens_scores, tab_scores, wf_scores = _extract_and_score_stars(
        stars, bundle, prefer_cuda=prefer_cuda, progress_label=progress_label
    )
    return _accept_scored_stars(stars, infos, ens_scores, tab_scores, wf_scores, bundle, threshold=th)


def summarize_accepted_scan_records(
    all_records: list[dict[str, Any]],
    bundle: FrozenV2Bundle,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Rank accepted candidate records and produce the canonical live-scan summary."""
    accepted = [dict(r) for r in all_records if r["accepted"]]

    korb_prio_score = {
        "KORB_4_LONG_ECLIPSE_RING": 600.0,
        "KORB_3_ASYMMETRIC_DUST": 550.0,
        "KORB_6_CLEAN_BRIGHTENING": 500.0,
        "KORB_5_CHROMATIC_DIP": 450.0,
        "KORB_1_ULTRAFINE_DIP": 400.0,
        "KORB_2_DEEP_DIP": 300.0,
        "KORB_OTHER": 100.0,
    }
    accepted.sort(
        key=lambda r: -(
            korb_prio_score.get(str(r["primary_korb"]), 0.0)
            + float(r["ensemble_score"]) * 100.0
            + float(r["z_joint"])
            + (5.0 if r["achromatic_3band"] else 0.0)
        )
    )
    for rank_idx, rec in enumerate(accepted, start=1):
        rec["rank"] = rank_idx
        rec["t_peak"] = round(float(rec["t_peak"]), 5)

    n_elig = len(all_records)
    korb_counts = {k: sum(1 for r in accepted if k in r["korbs"]) for k in KORB_IDS}
    primary_korb_counts = {k: sum(1 for r in accepted if r["primary_korb"] == k) for k in KORB_IDS}
    primary_korb_counts["KORB_OTHER"] = sum(1 for r in accepted if r["primary_korb"] == "KORB_OTHER")

    cm_tier_counts = {name: 0 for name in CM_TIER_NAMES.values()}
    for r in accepted:
        tname = str(r.get("cm_best_tier", "uncovered"))
        cm_tier_counts[tname] = cm_tier_counts.get(tname, 0) + 1

    summary = {
        "scanned_utc": datetime.now(timezone.utc).isoformat(),
        "cut_config_hash": bundle.cut_config_hash,
        "threshold_primary": float(bundle.threshold_primary),
        "threshold_strict": float(bundle.threshold_strict),
        "n_eligible_scanned": int(n_elig),
        "n_pre_cluster_accepted": int(sum(1 for r in all_records if r["pre_cluster_accepted"])),
        "n_vetoed_spurious_signal": int(sum(1 for r in all_records if not r["pass_spurious_veto"])),
        "n_vetoed_tile_epoch_cluster": int(sum(1 for r in all_records if r["tile_epoch_cluster_vetoed"])),
        "n_accepted_total": int(len(accepted)),
        "n_accepted_strict": int(sum(1 for r in accepted if r["above_strict_threshold"])),
        "n_accepted_holdout_test": int(sum(1 for r in accepted if r["split"] == "HOLDOUT_TEST")),
        "n_accepted_holdout_test_strict": int(
            sum(1 for r in accepted if r["split"] == "HOLDOUT_TEST" and r["above_strict_threshold"])
        ),
        "n_accepted_guard_excluded": int(sum(1 for r in accepted if r["split"] == "GUARD_EXCLUDED")),
        "n_accepted_cm_covered": int(sum(1 for r in accepted if r.get("cm_covered"))),
        "n_accepted_cm_uncovered": int(sum(1 for r in accepted if not r.get("cm_covered"))),
        "cm_tier_counts_accepted": cm_tier_counts,
        "uncapped_alert_rate_per_10k": round(10000.0 * len(accepted) / n_elig, 3) if n_elig > 0 else 0.0,
        "korb_counts_multi_label": korb_counts,
        "primary_korb_counts": primary_korb_counts,
        "korb_taxonomy_spec": KORB_TAXONOMY_SPEC,
        "n_accepted_in_training_split": int(sum(1 for r in accepted if r["in_training_split"])),
        "n_accepted_validated_out_of_sample": int(sum(1 for r in accepted if r["validated_out_of_sample"])),
        "n_accepted_validated_out_of_sample_strict": int(
            sum(1 for r in accepted if r["validated_out_of_sample"] and r["above_strict_threshold"])
        ),
    }
    return accepted, summary


def run_live_scan(
    stars: Sequence[dict[str, Any]],
    bundle: FrozenV2Bundle,
    *,
    prefer_cuda: bool = True,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Scan DR4 stars with ONE frozen bundle using the exact same acceptance engine as HOLDOUT_TEST."""
    bundle.verify_integrity()
    lbl = "live_scan" if len(stars) >= 5000 else ""
    all_records = score_and_accept_stars(stars, bundle, prefer_cuda=prefer_cuda, progress_label=lbl)
    return summarize_accepted_scan_records(all_records, bundle)

# ---------------------------------------------------------------------------
# Dataset Construction, Calibration, and Honest HOLDOUT_TEST Evaluation
# ---------------------------------------------------------------------------
def _build_supervised_dataset(
    pool: Sequence[dict[str, Any]],
    cm_model: CommonModeModel,
    acc_cfg: AcceptanceConfig,
    *,
    n_real_neg: int,
    n_hard_neg: int,
    n_pos: int,
    seed: int,
    require_matched_pos_label: bool = True,
    stratify_amps: bool = True,
) -> dict[str, Any]:
    """
    Build supervised dataset from a single split pool (`TRAIN` or `VAL_SELECT`):
      - Uniform sampling across hosts (ZERO bright-host distortion).
      - Injections applied to RAW flux, then common-mode recomputed freshly!
      - Positive label `y = 1` assigned ONLY when `check_strict_injection_hit(info, inj)` is True!
      - When `stratify_amps=True`, gives each amplitude in `AMP_GRID` (0.4%..50%) an equal target
        quota of matched positives so subtle 0.4%-0.8% events are NOT starved by faint-star misses.
    """
    rng = np.random.default_rng(seed)
    n_pool = len(pool)
    if n_pool == 0:
        raise ValueError("Cannot build supervised dataset from empty pool")

    X_list: list[np.ndarray] = []
    W_list: list[np.ndarray] = []
    y_list: list[int] = []
    meta_list: list[dict[str, Any]] = []

    t_ds = time.time()
    perm = rng.permutation(n_pool)
    chosen_real = perm[: min(n_pool, int(n_real_neg))]
    for idx in chosen_real:
        s = pool[int(idx)]
        phot = prepare_star_photometry(s, cm_model)
        feat, wf, _ = extract_v2_candidate(
            s["t"], phot["rel_g_cm"], phot["rel_ge"],
            phot["rel_bp_cm"], phot["rel_bpe"],
            phot["rel_rp_cm"], phot["rel_rpe"],
            phot["cm_g"], phot["cm_mad"], s,
            acc_cfg=acc_cfg, return_waveform=True,
            cm_covered_mask=phot.get("cm_covered_mask"),
            cm_tier_mask=phot.get("cm_tier_mask"),
        )
        X_list.append(feat)
        W_list.append(wf if wf is not None else np.zeros((3, 48), dtype=np.float32))
        y_list.append(0)
        meta_list.append({"kind": "real_neg", "source_id": int(s["source_id"]), "tile_id": str(s["tile_id"])})
    if len(chosen_real) >= 1000:
        print(f"[v2.1-ds] real_neg={len(chosen_real):,} done (dt={time.time()-t_ds:.1f}s)", flush=True)

    if n_hard_neg > 0:
        h_indices = rng.integers(0, n_pool, size=int(n_hard_neg))
        for idx in h_indices:
            s = pool[int(idx)]
            phot_h = inject_hard_negative_raw(s, cm_model, rng)
            feat, wf, _ = extract_v2_candidate(
                s["t"], phot_h["rel_g_cm"], phot_h["rel_ge"],
                phot_h["rel_bp_cm"], phot_h["rel_bpe"],
                phot_h["rel_rp_cm"], phot_h["rel_rpe"],
                phot_h["cm_g"], phot_h["cm_mad"], s,
                acc_cfg=acc_cfg, return_waveform=True,
                cm_covered_mask=phot_h.get("cm_covered_mask"),
                cm_tier_mask=phot_h.get("cm_tier_mask"),
            )
            X_list.append(feat)
            W_list.append(wf if wf is not None else np.zeros((3, 48), dtype=np.float32))
            y_list.append(0)
            meta_list.append({"kind": "hard_neg", "source_id": int(s["source_id"]), "tile_id": str(s["tile_id"])})
        if int(n_hard_neg) >= 400:
            print(f"[v2.1-ds] hard_neg={int(n_hard_neg):,} done (dt={time.time()-t_ds:.1f}s)", flush=True)

    n_pos_added = 0
    n_missed_excluded = 0
    n_placement_failed = 0
    pos_matched_by_amp: dict[str, int] = {f"{a * 100.0:.1f}%": 0 for a in AMP_GRID}

    def _try_add_pos(amp_val: float) -> bool:
        nonlocal n_pos_added, n_missed_excluded, n_placement_failed
        s = pool[int(rng.integers(0, n_pool))]
        dur = float(TRAIN_DUR_GRID[int(rng.integers(0, len(TRAIN_DUR_GRID)))])
        shape = SHAPES[int(rng.integers(0, len(SHAPES)))]
        sign_dir = -1 if rng.random() < 0.80 else +1
        res = inject_3band_event_raw(
            s, cm_model, amp=float(amp_val), dur_days=dur, shape=shape, sign_dir=sign_dir, mode="sampled_core", rng=rng
        )
        if res is None:
            n_placement_failed += 1
            return False
        phot_i, inj_rec = res
        feat, wf, info = extract_v2_candidate(
            s["t"], phot_i["rel_g_cm"], phot_i["rel_ge"],
            phot_i["rel_bp_cm"], phot_i["rel_bpe"],
            phot_i["rel_rp_cm"], phot_i["rel_rpe"],
            phot_i["cm_g"], phot_i["cm_mad"], s,
            acc_cfg=acc_cfg, return_waveform=True,
            cm_covered_mask=phot_i.get("cm_covered_mask"),
            cm_tier_mask=phot_i.get("cm_tier_mask"),
        )
        matched = check_strict_injection_hit(info, inj_rec)
        fl_pos = evaluate_pre_cluster_acceptance(s, info, 1.0, 0.0, acc_cfg)
        if require_matched_pos_label and (not matched or not fl_pos["pass_deterministic_vetoes"]):
            n_missed_excluded += 1
            return False
        X_list.append(feat)
        W_list.append(wf if wf is not None else np.zeros((3, 48), dtype=np.float32))
        y_list.append(1)
        meta_list.append({
            "kind": "pos_inj_matched",
            "source_id": int(s["source_id"]),
            "tile_id": str(s["tile_id"]),
            "amp": float(amp_val),
            "dur": dur,
            "shape": shape,
            "sign": inj_rec.sign,
            "strict_hit_matched": bool(matched),
        })
        n_pos_added += 1
        akey = f"{amp_val * 100.0:.1f}%"
        pos_matched_by_amp[akey] = pos_matched_by_amp.get(akey, 0) + 1
        return True

    if stratify_amps and int(n_pos) >= len(AMP_GRID):
        n_amps = len(AMP_GRID)
        base_q = int(n_pos) // n_amps
        rem_q = int(n_pos) % n_amps
        for idx_a, amp_val in enumerate(AMP_GRID):
            quota = base_q + (1 if idx_a < rem_q else 0)
            added_a = 0
            # Cap attempts per bin (generous for subtle 0.4%-1.0% after deterministic-veto filter, bounded so training stays fast!)
            mult_a = 10 if amp_val <= 0.006 else (6 if amp_val <= 0.01 else 4)
            max_att_a = max(quota * mult_a, 40)
            for _ in range(max_att_a):
                if added_a >= quota:
                    break
                if _try_add_pos(amp_val):
                    added_a += 1
            if int(n_pos) >= 1000:
                print(
                    f"[v2.1-ds] pos amp={amp_val*100:.1f}%: +{added_a}/{quota} "
                    f"(cum_pos={n_pos_added:,}, dt={time.time()-t_ds:.1f}s)",
                    flush=True,
                )
        # Top up any shortfall from higher-SNR bins only if target not yet met
        extra_attempts = max((int(n_pos) - n_pos_added) * 4, 0)
        for _ in range(extra_attempts):
            if n_pos_added >= int(n_pos):
                break
            amp_val = float(AMP_GRID[int(rng.integers(0, len(AMP_GRID)))])
            _try_add_pos(amp_val)
    else:
        max_attempts = max(int(n_pos) * 5, 50)
        for _ in range(max_attempts):
            if n_pos_added >= int(n_pos):
                break
            amp_val = float(AMP_GRID[int(rng.integers(0, len(AMP_GRID)))])
            _try_add_pos(amp_val)

    return {
        "X": np.stack(X_list),
        "W": np.stack(W_list),
        "y": np.asarray(y_list, dtype=np.int32),
        "meta": meta_list,
        "stats": {
            "n_real_neg": int(len(chosen_real)),
            "n_hard_neg": int(n_hard_neg),
            "n_pos_matched": int(n_pos_added),
            "n_missed_injections_excluded_from_pos": int(n_missed_excluded),
            "n_placement_failed": int(n_placement_failed),
            "stratified_by_amp": bool(stratify_amps),
            "pos_matched_by_amp": pos_matched_by_amp,
        },
    }


def _evaluate_val_cal_pools(
    val_cal_stars: Sequence[dict[str, Any]],
    cm_model: CommonModeModel,
    acc_cfg: AcceptanceConfig,
    tabular_model: Any,
    waveform_model: Any,
    w_cnn: float,
    *,
    n_hard_neg: int,
    seed: int,
    prefer_cuda: bool = True,
    pre_extracted_real: tuple[np.ndarray, np.ndarray, list[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Evaluate VAL_CAL real stars and ONE fixed hard-negative draw for shared primary+strict calibration."""
    rng = np.random.default_rng(seed)

    def _score_xw(X_a: np.ndarray, W_a: np.ndarray) -> np.ndarray:
        if len(X_a) == 0:
            return np.zeros(0, dtype=np.float64)
        p_tab = _extract_pos_proba(tabular_model, X_a).astype(np.float64)
        if isinstance(waveform_model, PortableTorchCNNWrapper):
            p_wf = waveform_model.predict(X_a, W_a, prefer_cuda=prefer_cuda).astype(np.float64)
        else:
            p_wf = waveform_model.predict(X_a, W_a).astype(np.float64)
        return ((1.0 - w_cnn) * p_tab + w_cnn * p_wf).astype(np.float64)

    def _eval_pool(
        items: list[tuple[dict[str, Any], dict[str, Any]]],
    ) -> tuple[np.ndarray, np.ndarray, list[dict[str, Any]]]:
        if not items:
            return np.zeros(0, dtype=np.float64), np.zeros(0, dtype=bool), []
        X_l, W_l, det_ok_l, meta_l = [], [], [], []
        for s, phot in items:
            feat, wf, info = extract_v2_candidate(
                s["t"], phot["rel_g_cm"], phot["rel_ge"],
                phot["rel_bp_cm"], phot["rel_bpe"],
                phot["rel_rp_cm"], phot["rel_rpe"],
                phot["cm_g"], phot["cm_mad"], s,
                acc_cfg=acc_cfg, return_waveform=True,
                cm_covered_mask=phot.get("cm_covered_mask"),
                cm_tier_mask=phot.get("cm_tier_mask"),
            )
            flags = evaluate_pre_cluster_acceptance(s, info, 1.0, 0.0, acc_cfg)
            X_l.append(feat)
            W_l.append(wf if wf is not None else np.zeros((3, 48), dtype=np.float32))
            det_ok_l.append(bool(flags["pass_deterministic_vetoes"]))
            meta_l.append({
                "source_id": int(s["source_id"]),
                "tile_id": str(s["tile_id"]),
                "split": str(s.get("split") or "VAL_CAL"),
                "t_peak": float(info["t_peak"]),
            })
        scores = _score_xw(np.stack(X_l), np.stack(W_l))
        return scores, np.asarray(det_ok_l, dtype=bool), meta_l

    if pre_extracted_real is not None:
        X_r, W_r, infos_r = pre_extracted_real
        real_det_l: list[bool] = []
        real_meta: list[dict[str, Any]] = []
        for s, info in zip(val_cal_stars, infos_r):
            flags = evaluate_pre_cluster_acceptance(s, info, 1.0, 0.0, acc_cfg)
            real_det_l.append(bool(flags["pass_deterministic_vetoes"]))
            real_meta.append({
                "source_id": int(s["source_id"]),
                "tile_id": str(s["tile_id"]),
                "split": str(s.get("split") or "VAL_CAL"),
                "t_peak": float(info["t_peak"]),
            })
        real_scores = _score_xw(X_r, W_r)
        real_det_ok = np.asarray(real_det_l, dtype=bool)
    else:
        X_r, W_r, infos_r = _extract_stars_features(
            val_cal_stars, cm_model, acc_cfg, progress_label="val_cal_real" if len(val_cal_stars) >= 5000 else ""
        )
        real_det_l = []
        real_meta = []
        for s, info in zip(val_cal_stars, infos_r):
            flags = evaluate_pre_cluster_acceptance(s, info, 1.0, 0.0, acc_cfg)
            real_det_l.append(bool(flags["pass_deterministic_vetoes"]))
            real_meta.append({
                "source_id": int(s["source_id"]),
                "tile_id": str(s["tile_id"]),
                "split": str(s.get("split") or "VAL_CAL"),
                "t_peak": float(info["t_peak"]),
            })
        real_scores = _score_xw(X_r, W_r)
        real_det_ok = np.asarray(real_det_l, dtype=bool)

    hard_items: list[tuple[dict[str, Any], dict[str, Any]]] = []
    if n_hard_neg > 0 and len(val_cal_stars) > 0:
        for idx in rng.integers(0, len(val_cal_stars), size=int(n_hard_neg)):
            s = val_cal_stars[int(idx)]
            hard_items.append((s, inject_hard_negative_raw(s, cm_model, rng)))
    hard_scores, hard_det_ok, hard_meta = _eval_pool(hard_items)

    return {
        "real_scores": real_scores,
        "real_det_ok": real_det_ok,
        "real_meta": real_meta,
        "hard_scores": hard_scores,
        "hard_det_ok": hard_det_ok,
        "hard_meta": hard_meta,
    }


def _select_threshold_from_val_cal_eval(
    val_eval: dict[str, Any],
    acc_cfg: AcceptanceConfig,
    *,
    target_rate: float,
    min_threshold_floor: float = 0.50,
    primary_cluster_threshold: float | None = None,
) -> tuple[float, dict[str, Any]]:
    """
    Select exact threshold from evaluated VAL_CAL pools.
      - When `primary_cluster_threshold is None`: runs `apply_tile_epoch_clustering_veto`
        at each candidate threshold (primary calibration).
      - When `primary_cluster_threshold is not None`: applies clustering ONCE at
        `primary_cluster_threshold`, then derives strict survivors strictly as
        `{c in primary_post_cluster_survivors : score >= th}` for `th >= primary_cluster_threshold`
        (matching HOLDOUT_TEST and live scan identically, and ensuring raising `threshold_strict`
        NEVER releases a primary-clustered star!).
    """
    real_scores = val_eval["real_scores"]
    real_det_ok = val_eval["real_det_ok"]
    real_meta = val_eval["real_meta"]
    hard_scores = val_eval["hard_scores"]
    hard_det_ok = val_eval["hard_det_ok"]
    hard_meta = val_eval["hard_meta"]

    n_real = len(real_scores)
    n_hard = len(hard_scores)
    max_k_real = int(math.floor(float(target_rate) * n_real))
    max_k_all = int(math.floor(float(target_rate) * (n_real + n_hard)))
    ranked = np.sort(np.asarray(real_scores[real_det_ok], dtype=np.float64))[::-1]
    if len(ranked) > max_k_real:
        min_threshold_floor = max(min_threshold_floor, float(np.nextafter(ranked[max_k_real], np.inf)))

    real_pass_idx = np.where(real_det_ok)[0]
    hard_pass_idx = np.where(hard_det_ok)[0]

    def _cluster_at_threshold(th: float) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int, int]:
        real_pre = [
            {**real_meta[int(k)], "score": float(real_scores[int(k)]), "pre_cluster_accepted": True}
            for k in real_pass_idx
            if float(real_scores[int(k)]) >= th
        ]
        real_post = apply_tile_epoch_clustering_veto(real_pre, acc_cfg)
        n_real_pre = len(real_pre)
        n_real_vetoed = sum(1 for r in real_post if r["tile_epoch_cluster_vetoed"])

        bg_peaks: dict[str, list[tuple[int, float]]] = {}
        for r in real_pre:
            if str(r.get("split") or "") != "GUARD_EXCLUDED":
                bg_peaks.setdefault(str(r["tile_id"]), []).append((int(r["source_id"]), float(r["t_peak"])))

        hard_pre = [
            {**hard_meta[int(k)], "score": float(hard_scores[int(k)]), "pre_cluster_accepted": True}
            for k in hard_pass_idx
            if float(hard_scores[int(k)]) >= th
        ]
        hard_post = apply_tile_epoch_clustering_veto(hard_pre, acc_cfg, external_tile_peaks=bg_peaks)
        return real_post, hard_post, n_real_pre, n_real_vetoed

    if primary_cluster_threshold is not None:
        th_p = float(primary_cluster_threshold)
        prim_real_post, prim_hard_post, prim_real_pre_n, prim_real_vetoed_n = _cluster_at_threshold(th_p)
        prim_real_surv_scores = np.array(
            [float(r["score"]) for r in prim_real_post if r["accepted"]], dtype=np.float64
        )
        prim_hard_surv_scores = np.array(
            [float(r["score"]) for r in prim_hard_post if r["accepted"]], dtype=np.float64
        )

        def _count_post_cluster(th: float) -> tuple[int, int, int, int]:
            kr = int(np.sum(prim_real_surv_scores >= th)) if len(prim_real_surv_scores) > 0 else 0
            kh = int(np.sum(prim_hard_surv_scores >= th)) if len(prim_hard_surv_scores) > 0 else 0
            return kr, kh, prim_real_pre_n, prim_real_vetoed_n

        floor_th = max(float(min_threshold_floor), th_p)
        passing_parts = [arr for arr in (prim_real_surv_scores, prim_hard_surv_scores) if len(arr) > 0]
    else:
        def _count_post_cluster(th: float) -> tuple[int, int, int, int]:
            real_post, hard_post, n_real_pre, n_real_vetoed = _cluster_at_threshold(th)
            n_real_acc = sum(1 for r in real_post if r["accepted"])
            n_hard_acc = sum(1 for r in hard_post if r["accepted"])
            return n_real_acc, n_hard_acc, n_real_pre, n_real_vetoed

        floor_th = float(min_threshold_floor)
        passing_parts = []
        if len(real_pass_idx) > 0:
            passing_parts.append(real_scores[real_pass_idx].astype(np.float64))
        if len(hard_pass_idx) > 0:
            passing_parts.append(hard_scores[hard_pass_idx].astype(np.float64))

    all_passing = np.concatenate(passing_parts) if passing_parts else np.zeros(0, dtype=np.float64)

    max_pre_real = max(int(math.ceil(2.5 * max_k_real)), int(math.ceil(0.0015 * n_real)), 15)
    tail_keep = max(250, max_pre_real + 50)

    candidates: list[float] = [floor_th]
    if len(all_passing) > 0:
        above_floor = np.unique(all_passing[all_passing >= floor_th])
        if primary_cluster_threshold is None and len(above_floor) > (150 + tail_keep):
            q_idx = np.unique(np.linspace(0, len(above_floor) - 1, 150).astype(int))
            tail_idx = np.arange(max(0, len(above_floor) - tail_keep), len(above_floor))
            keep_idx = np.unique(np.concatenate([q_idx, tail_idx]))
            above_floor = above_floor[keep_idx]
        if len(above_floor) >= 2:
            mids = 0.5 * (above_floor[:-1] + above_floor[1:])
            for m_val in mids:
                candidates.append(float(m_val))
        for s_val in above_floor:
            candidates.append(float(s_val) + 1e-9)
        top_any = float(np.max(all_passing))
        candidates.append(max(floor_th, top_any + 1e-8))
    candidates = sorted(set(candidates))

    # Guard against the non-monotonic accidental-clustering collapse trap:
    # At overly low thresholds (e.g. th=0.50 on a dense 30k-star tile), thousands of pre-cluster
    # accepts saturate the 5.5-yr timeline so the +-1.5d cluster veto accidentally kills 99%+ of
    # ALL events (including real injections!), tricking a naive low->high scan into picking th=0.50!
    # Restrict primary threshold candidates to the monotonic sparse pre-cluster regime:
    #   r_pre(th) <= max_pre_real = max(ceil(2.5 * max_k_real), ceil(0.0015 * n_real), 15).
    # Within that sparse tail, genuine field-glint clusters are STILL properly cluster-vetoed
    # while low-threshold self-annihilation is mathematically impossible!
    if primary_cluster_threshold is None and len(real_pass_idx) > 0:
        real_pass_scores_sorted = np.sort(real_scores[real_pass_idx].astype(np.float64))
        n_rp = len(real_pass_scores_sorted)
        sparse_candidates = [
            c for c in candidates
            if (n_rp - int(np.searchsorted(real_pass_scores_sorted, c, side="left"))) <= max_pre_real
        ]
        if not sparse_candidates:
            sparse_candidates = [candidates[-1]]
    else:
        sparse_candidates = candidates

    th_real = sparse_candidates[-1]
    for cand in sparse_candidates:
        kr, _, r_pre, _ = _count_post_cluster(cand)
        if kr <= max_k_real and (primary_cluster_threshold is not None or r_pre <= max_pre_real):
            th_real = cand
            break

    th_final = sparse_candidates[-1]
    sel_kr, sel_kh, sel_pre, sel_cl_vetoed = _count_post_cluster(th_final)
    for cand in sparse_candidates:
        kr, kh, r_pre, r_cv = _count_post_cluster(cand)
        if (
            kr <= max_k_real
            and (kr + kh) <= max_k_all
            and (primary_cluster_threshold is not None or r_pre <= max_pre_real)
        ):
            th_final = cand
            sel_kr, sel_kh, sel_pre, sel_cl_vetoed = kr, kh, r_pre, r_cv
            break

    if primary_cluster_threshold is not None and th_final < float(primary_cluster_threshold):
        th_final = float(primary_cluster_threshold)
        sel_kr, sel_kh, sel_pre, sel_cl_vetoed = _count_post_cluster(th_final)

    diag = {
        "target_alert_rate": float(target_rate),
        "min_threshold_floor": floor_th,
        "max_pre_cluster_real_guard": int(max_pre_real),
        "tile_epoch_clustering_applied": True,
        "strict_derived_from_primary_post_cluster": bool(primary_cluster_threshold is not None),
        "primary_cluster_threshold": float(primary_cluster_threshold) if primary_cluster_threshold is not None else None,
        "n_val_cal_real": int(n_real),
        "n_val_cal_hard": int(n_hard),
        "n_val_cal_real_passing_det": int(len(real_pass_idx)),
        "n_val_cal_hard_passing_det": int(len(hard_pass_idx)),
        "val_cal_real_pre_cluster_at_th": int(sel_pre),
        "val_cal_real_cluster_vetoed_at_th": int(sel_cl_vetoed),
        "val_cal_real_alerts_at_th": int(sel_kr),
        "val_cal_hard_alerts_at_th": int(sel_kh),
        "threshold_real_only": round(float(th_real), 6),
        "threshold_selected": round(float(th_final), 6),
    }
    return float(th_final), diag


def _calibrate_threshold_on_val_cal(
    val_cal_stars: Sequence[dict[str, Any]],
    cm_model: CommonModeModel,
    acc_cfg: AcceptanceConfig,
    tabular_model: Any,
    waveform_model: Any,
    w_cnn: float,
    *,
    target_rate: float,
    n_hard_neg: int,
    seed: int,
    prefer_cuda: bool = True,
    min_threshold_floor: float = 0.50,
    primary_cluster_threshold: float | None = None,
) -> tuple[float, dict[str, Any]]:
    """
    Calibrate exact threshold STRICTLY on VAL_CAL using IDENTICAL acceptance rules
    (deterministic vetoes + post-scan tile-epoch clustering veto) and never collapsing
    to 0.0 when deterministic vetoes thin VAL_CAL below the alert budget.
    """
    val_eval = _evaluate_val_cal_pools(
        val_cal_stars,
        cm_model,
        acc_cfg,
        tabular_model,
        waveform_model,
        w_cnn,
        n_hard_neg=n_hard_neg,
        seed=seed,
        prefer_cuda=prefer_cuda,
    )
    return _select_threshold_from_val_cal_eval(
        val_eval,
        acc_cfg,
        target_rate=target_rate,
        min_threshold_floor=min_threshold_floor,
        primary_cluster_threshold=primary_cluster_threshold,
    )


def _calibrate_primary_and_strict_on_val_cal(
    val_cal_stars: Sequence[dict[str, Any]],
    cm_model: CommonModeModel,
    acc_cfg: AcceptanceConfig,
    tabular_model: Any,
    waveform_model: Any,
    w_cnn: float,
    *,
    target_rate: float,
    strict_rate: float,
    n_hard_neg: int,
    seed: int,
    prefer_cuda: bool = True,
    min_threshold_floor: float = 0.50,
    pre_extracted_real: tuple[np.ndarray, np.ndarray, list[dict[str, Any]]] | None = None,
) -> tuple[float, dict[str, Any], float, dict[str, Any]]:
    """
    Calibrate BOTH primary and strict thresholds on the EXACT SAME VAL_CAL real + hard-negative
    pool, clustering ONCE at `threshold_primary` and deriving strict survivors strictly as
    `{c in primary_post_cluster_survivors : score >= threshold_strict}` with `threshold_strict >= threshold_primary`.
    """
    val_eval = _evaluate_val_cal_pools(
        val_cal_stars,
        cm_model,
        acc_cfg,
        tabular_model,
        waveform_model,
        w_cnn,
        n_hard_neg=n_hard_neg,
        seed=seed,
        prefer_cuda=prefer_cuda,
        pre_extracted_real=pre_extracted_real,
    )
    th_primary, cal_primary_diag = _select_threshold_from_val_cal_eval(
        val_eval,
        acc_cfg,
        target_rate=target_rate,
        min_threshold_floor=min_threshold_floor,
        primary_cluster_threshold=None,
    )
    th_strict, cal_strict_diag = _select_threshold_from_val_cal_eval(
        val_eval,
        acc_cfg,
        target_rate=strict_rate,
        min_threshold_floor=min_threshold_floor,
        primary_cluster_threshold=th_primary,
    )
    return th_primary, cal_primary_diag, th_strict, cal_strict_diag


def _format_honest_rate_ci(
    outcomes: Sequence[bool] | np.ndarray,
    block_ids: Sequence[Any],
    *,
    block_unit: str,
    seed: int = 12345,
) -> dict[str, Any]:
    rci = compute_rate_ci(outcomes, block_ids, seed=seed)
    return {
        "k": int(rci.k),
        "n": int(rci.n),
        "rate": round(float(rci.rate), 6),
        "rate_pct": round(float(rci.rate) * 100.0, 4),
        "clopper_pearson_lower95_onesided": round(float(rci.lower_95_onesided), 6),
        "clopper_pearson_upper95_onesided": round(float(rci.upper_95_onesided), 6),
        "clopper_pearson_upper95_pct": round(float(rci.upper_95_onesided) * 100.0, 4),
        "clopper_pearson_ci95": [round(float(rci.ci95_low), 6), round(float(rci.ci95_high), 6)],
        "tile_block_bootstrap_lower95": round(float(rci.block_lower_95), 6) if rci.block_lower_95 is not None else None,
        "tile_block_bootstrap_upper95": round(float(rci.block_upper_95), 6) if rci.block_upper_95 is not None else None,
        "tile_block_bootstrap_upper95_pct": round(float(rci.block_upper_95) * 100.0, 4) if rci.block_upper_95 is not None else None,
        "block_level_upper95": round(float(rci.block_level_upper_95), 6) if rci.block_level_upper_95 is not None else None,
        "n_blocks": int(rci.n_blocks),
        "block_unit": str(block_unit),
    }


def evaluate_holdout_once(
    holdout_stars: Sequence[dict[str, Any]],
    bundle: FrozenV2Bundle,
    *,
    train_cfg: TrainConfig = TrainConfig(),
    prefer_cuda: bool = True,
    pre_extracted_ref: tuple[np.ndarray, np.ndarray, list[dict[str, Any]]] | None = None,
    out_ref_records_sink: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Evaluate the SINGLE frozen deployable bundle ONCE on HOLDOUT_TEST with identical live rules."""
    bundle.verify_integrity()
    acc_cfg = bundle.acceptance_config
    rng = np.random.default_rng(train_cfg.seed + 909)
    strict_th = max(float(bundle.threshold_strict), float(bundle.threshold_primary))

    distinct_tiles = sorted({str(s["tile_id"]) for s in holdout_stars})
    block_key = "tile_id" if len(distinct_tiles) >= 2 else "sky_block"

    ref_infos, ref_ens, ref_tab, ref_wf = _extract_and_score_stars(
        holdout_stars,
        bundle,
        prefer_cuda=prefer_cuda,
        progress_label="holdout_ref" if len(holdout_stars) >= 5000 else "",
        pre_extracted=pre_extracted_ref,
    )
    ref_records = _accept_scored_stars(
        holdout_stars, ref_infos, ref_ens, ref_tab, ref_wf, bundle, threshold=bundle.threshold_primary
    )
    if out_ref_records_sink is not None:
        out_ref_records_sink.extend(ref_records)
    ref_accepted = np.array([bool(r["accepted"]) for r in ref_records], dtype=bool)
    ref_blocks = [str(r[block_key]) for r in ref_records]

    # Shared strict-acceptance rule: cluster ONCE at threshold_primary, then derive strict
    # survivors strictly as {c in primary_post_cluster_survivors : score >= threshold_strict}!
    ref_accepted_strict = np.array(
        [bool(r["accepted"] and r["above_strict_threshold"]) for r in ref_records],
        dtype=bool,
    )

    # Per-tile holdout alert rates and CM coverage breakdown across ALL holdout tiles
    per_tile_summary: dict[str, dict[str, Any]] = {}
    tile_rates_primary: list[float] = []
    tile_rates_strict: list[float] = []
    cm_tier_primary_all = {name: 0 for name in CM_TIER_NAMES.values()}
    cm_tier_strict_all = {name: 0 for name in CM_TIER_NAMES.values()}
    by_tile_pairs: dict[str, list[tuple[dict[str, Any], dict[str, Any]]]] = {t_id: [] for t_id in distinct_tiles}
    for rec, info in zip(ref_records, ref_infos):
        by_tile_pairs.setdefault(str(rec["tile_id"]), []).append((rec, info))

    for t_id in sorted(by_tile_pairs.keys()):
        pairs = by_tile_pairs[t_id]
        n_t = len(pairs)
        acc_p = [r for r, _ in pairs if r["accepted"]]
        acc_s = [r for r, _ in pairs if r["accepted"] and r["above_strict_threshold"]]
        n_p = len(acc_p)
        n_s = len(acc_s)
        rate_p_10k = round(10000.0 * n_p / n_t, 3) if n_t > 0 else 0.0
        rate_s_10k = round(10000.0 * n_s / n_t, 3) if n_t > 0 else 0.0
        tile_rates_primary.append(rate_p_10k)
        tile_rates_strict.append(rate_s_10k)
        cov_p = sum(1 for r in acc_p if r.get("cm_covered"))
        cov_s = sum(1 for r in acc_s if r.get("cm_covered"))
        t_tiers_p = {name: 0 for name in CM_TIER_NAMES.values()}
        for r in acc_p:
            tn = str(r.get("cm_best_tier", "uncovered"))
            t_tiers_p[tn] = t_tiers_p.get(tn, 0) + 1
            cm_tier_primary_all[tn] = cm_tier_primary_all.get(tn, 0) + 1
        for r in acc_s:
            tn = str(r.get("cm_best_tier", "uncovered"))
            cm_tier_strict_all[tn] = cm_tier_strict_all.get(tn, 0) + 1
        star_cov_mean = float(np.mean([float(inf.get("cm_star_covered_frac", 0.0)) for _, inf in pairs])) if n_t > 0 else 0.0
        per_tile_summary[t_id] = {
            "n_stars": int(n_t),
            "n_pre_cluster_accepted": int(sum(1 for r, _ in pairs if r["pre_cluster_accepted"])),
            "n_vetoed_tile_epoch_cluster": int(sum(1 for r, _ in pairs if r["tile_epoch_cluster_vetoed"])),
            "n_accepted_primary": int(n_p),
            "alerts_per_10k_primary": rate_p_10k,
            "n_accepted_strict": int(n_s),
            "alerts_per_10k_strict": rate_s_10k,
            "n_accepted_primary_cm_covered": int(cov_p),
            "cm_covered_frac_primary": round(float(cov_p / n_p), 4) if n_p > 0 else None,
            "n_accepted_strict_cm_covered": int(cov_s),
            "cm_covered_frac_strict": round(float(cov_s / n_s), 4) if n_s > 0 else None,
            "star_cm_covered_frac_mean": round(star_cov_mean, 4),
            "cm_tier_counts_primary": t_tiers_p,
        }

    def _rate_dist_stats(vals: list[float], k_tot: int, n_tot: int) -> dict[str, Any]:
        pooled = round(10000.0 * k_tot / n_tot, 3) if n_tot > 0 else 0.0
        if not vals:
            return {"pooled": pooled, "mean": 0.0, "median": 0.0, "min": 0.0, "max": 0.0, "std": 0.0}
        arr = np.asarray(vals, dtype=np.float64)
        return {
            "pooled": pooled,
            "mean": round(float(np.mean(arr)), 3),
            "median": round(float(np.median(arr)), 3),
            "min": round(float(np.min(arr)), 3),
            "max": round(float(np.max(arr)), 3),
            "std": round(float(np.std(arr)), 3),
        }

    n_acc_p_tot = int(np.sum(ref_accepted))
    n_acc_s_tot = int(np.sum(ref_accepted_strict))
    n_cov_p_tot = int(sum(1 for r in ref_records if r["accepted"] and r.get("cm_covered")))
    n_cov_s_tot = int(sum(1 for r in ref_records if r["accepted"] and r["above_strict_threshold"] and r.get("cm_covered")))
    holdout_tile_rate_stats = {
        "n_holdout_tiles": int(len(distinct_tiles)),
        "holdout_tile_ids": distinct_tiles,
        "primary_alerts_per_10k": _rate_dist_stats(tile_rates_primary, n_acc_p_tot, len(ref_records)),
        "strict_alerts_per_10k": _rate_dist_stats(tile_rates_strict, n_acc_s_tot, len(ref_records)),
        "cm_coverage_on_alerts_primary": {
            "n_covered": n_cov_p_tot,
            "n_total": n_acc_p_tot,
            "frac": round(float(n_cov_p_tot / n_acc_p_tot), 4) if n_acc_p_tot > 0 else None,
            "by_tier": cm_tier_primary_all,
        },
        "cm_coverage_on_alerts_strict": {
            "n_covered": n_cov_s_tot,
            "n_total": n_acc_s_tot,
            "frac": round(float(n_cov_s_tot / n_acc_s_tot), 4) if n_acc_s_tot > 0 else None,
            "by_tier": cm_tier_strict_all,
        },
    }

    real_bg_peaks_by_tile: dict[str, list[tuple[int, float]]] = {}
    for r in ref_records:
        if r["pre_cluster_accepted"] and str(r.get("split") or "") != "GUARD_EXCLUDED":
            real_bg_peaks_by_tile.setdefault(str(r["tile_id"]), []).append((int(r["source_id"]), float(r["t_peak"])))

    n_hn = min(int(train_cfg.n_holdout_hard_neg), max(1, len(holdout_stars) * 2))
    hn_accepted_list: list[bool] = []
    hn_accepted_strict_list: list[bool] = []
    hn_blocks: list[str] = []
    if len(holdout_stars) > 0 and n_hn > 0:
        X_hn, W_hn, infos_hn, stars_hn = [], [], [], []
        for idx in rng.integers(0, len(holdout_stars), size=n_hn):
            s = holdout_stars[int(idx)]
            phot_h = inject_hard_negative_raw(s, bundle.common_mode_model, rng)
            feat, wf, info = extract_v2_candidate(
                s["t"], phot_h["rel_g_cm"], phot_h["rel_ge"],
                phot_h["rel_bp_cm"], phot_h["rel_bpe"],
                phot_h["rel_rp_cm"], phot_h["rel_rpe"],
                phot_h["cm_g"], phot_h["cm_mad"], s,
                acc_cfg=acc_cfg, return_waveform=True,
                cm_covered_mask=phot_h.get("cm_covered_mask"),
                cm_tier_mask=phot_h.get("cm_tier_mask"),
            )
            X_hn.append(feat)
            W_hn.append(wf if wf is not None else np.zeros((3, 48), dtype=np.float32))
            infos_hn.append(info)
            stars_hn.append(s)
        ens_hn, _, _ = bundle.predict_ensemble_scores(np.stack(X_hn), np.stack(W_hn), prefer_cuda=prefer_cuda)
        hn_pre = []
        for s, info, es in zip(stars_hn, infos_hn, ens_hn):
            fl = evaluate_pre_cluster_acceptance(s, info, float(es), bundle.threshold_primary, acc_cfg)
            hn_pre.append({
                "source_id": int(s["source_id"]),
                "tile_id": str(s["tile_id"]),
                "split": str(s.get("split") or "HOLDOUT_TEST"),
                "t_peak": float(info["t_peak"]),
                "above_strict_threshold": bool(float(es) >= strict_th),
                **fl,
            })
            hn_blocks.append(str(s[block_key]))
        hn_post = apply_tile_epoch_clustering_veto(hn_pre, acc_cfg, external_tile_peaks=real_bg_peaks_by_tile)
        hn_accepted_list = [bool(r["accepted"]) for r in hn_post]
        hn_accepted_strict_list = [bool(r["accepted"] and r["above_strict_threshold"]) for r in hn_post]

    def _dur_label(d: float) -> str:
        return f"{d:g}d"

    def _run_amp_grid(mode: Literal["random_epoch", "sampled_core"]) -> dict[str, Any]:
        n_pool = len(holdout_stars)
        n_per_amp = max(1, int(train_cfg.n_holdout_inj_per_amp))
        host_sampling_policy = "without_replacement_per_amp" if n_per_amp <= n_pool else "with_replacement_small_pool"

        # Accumulate ALL evaluated trials across the full 11 AMP_GRID x 8 DUR_GRID matrix
        trials: list[dict[str, Any]] = []
        placement_failed_by_amp: dict[str, int] = {f"{a * 100.0:.1f}%": 0 for a in AMP_GRID}
        placement_failed_by_dur: dict[str, int] = {_dur_label(d): 0 for d in DUR_GRID}
        placement_failed_by_cell: dict[tuple[str, str], int] = {
            (f"{a * 100.0:.1f}%", _dur_label(d)): 0 for a in AMP_GRID for d in DUR_GRID
        }

        for amp_idx, amp in enumerate(AMP_GRID):
            amp_key = f"{amp * 100.0:.1f}%"
            X_i, W_i, infos_i, stars_i, injs_i = [], [], [], [], []
            if n_pool > 0:
                if n_per_amp <= n_pool:
                    host_indices = rng.choice(n_pool, size=n_per_amp, replace=False)
                else:
                    host_indices = rng.integers(0, n_pool, size=n_per_amp)
            else:
                host_indices = np.zeros(0, dtype=np.int64)

            for k_h, h_idx in enumerate(host_indices):
                s = holdout_stars[int(h_idx)]
                dur = float(DUR_GRID[(amp_idx * n_per_amp + k_h) % len(DUR_GRID)] if n_per_amp < len(DUR_GRID) else DUR_GRID[k_h % len(DUR_GRID)])
                dur_key = _dur_label(dur)
                shape = SHAPES[int(rng.integers(0, len(SHAPES)))]
                sign_dir = -1 if rng.random() < 0.80 else +1
                res = inject_3band_event_raw(
                    s, bundle.common_mode_model,
                    amp=float(amp), dur_days=dur, shape=shape, sign_dir=sign_dir, mode=mode, rng=rng
                )
                if res is None:
                    placement_failed_by_amp[amp_key] += 1
                    placement_failed_by_dur[dur_key] += 1
                    placement_failed_by_cell[(amp_key, dur_key)] += 1
                    continue
                phot_i, inj_rec = res
                feat, wf, info = extract_v2_candidate(
                    s["t"], phot_i["rel_g_cm"], phot_i["rel_ge"],
                    phot_i["rel_bp_cm"], phot_i["rel_bpe"],
                    phot_i["rel_rp_cm"], phot_i["rel_rpe"],
                    phot_i["cm_g"], phot_i["cm_mad"], s,
                    acc_cfg=acc_cfg, return_waveform=True,
                    cm_covered_mask=phot_i.get("cm_covered_mask"),
                    cm_tier_mask=phot_i.get("cm_tier_mask"),
                )
                X_i.append(feat)
                W_i.append(wf if wf is not None else np.zeros((3, 48), dtype=np.float32))
                infos_i.append(info)
                stars_i.append(s)
                injs_i.append(inj_rec)

            if not X_i:
                continue

            ens_i, _, _ = bundle.predict_ensemble_scores(np.stack(X_i), np.stack(W_i), prefer_cuda=prefer_cuda)
            pre_i = []
            flags_i = []
            strict_hits_i = []
            for s, info, inj_rec, es in zip(stars_i, infos_i, injs_i, ens_i):
                fl = evaluate_pre_cluster_acceptance(s, info, float(es), bundle.threshold_primary, acc_cfg)
                flags_i.append(fl)
                pre_i.append({
                    "source_id": int(s["source_id"]),
                    "tile_id": str(s["tile_id"]),
                    "split": str(s.get("split") or "HOLDOUT_TEST"),
                    "t_peak": float(info["t_peak"]),
                    "above_strict_threshold": bool(float(es) >= strict_th),
                    **fl,
                })
                strict_hits_i.append(check_strict_injection_hit(info, inj_rec))

            post_i = apply_tile_epoch_clustering_veto(pre_i, acc_cfg, external_tile_peaks=real_bg_peaks_by_tile)
            for s, info, inj_rec, es, fl, sh, po in zip(stars_i, infos_i, injs_i, ens_i, flags_i, strict_hits_i, post_i):
                _, pred_korbs, _ = classify_korb_1_to_6(info)
                acc_p = bool(po["accepted"])
                acc_s = bool(po["accepted"] and po["above_strict_threshold"])
                trials.append({
                    "amp_key": amp_key,
                    "amp": float(amp),
                    "dur_key": _dur_label(inj_rec.duration_days),
                    "dur": float(inj_rec.duration_days),
                    "block": str(s[block_key]),
                    "is_bright": bool(float(s["G"]) <= 13.5),
                    "sampled_ge2": bool(inj_rec.sampled_ge2),
                    "strict_hit": bool(sh),
                    "hit_primary": bool(acc_p and sh),
                    "hit_strict": bool(acc_s and sh),
                    "injected_korbs": inj_rec.injected_korbs,
                    "predicted_korbs": set(pred_korbs),
                    "amp_g_mean": float(info.get("amp_g_mean", 0.0)),
                    "amp_g_peak": float(info.get("amp_g_peak", 0.0)),
                    "pass_spurious": bool(fl["pass_spurious_veto"]),
                    "pass_marked": bool(fl["pass_marked_transits"]),
                    "pass_loo": bool(fl["pass_loo_veto"]),
                    "pass_cm": bool(fl["pass_cm_veto"]),
                    "pass_amp_v21": bool(fl["pass_amp_floor"]),
                    "pass_amp_legacy_004": bool(float(info.get("amp_g_mean", 0.0)) >= 0.004),
                    "pass_det_v21": bool(fl["pass_deterministic_vetoes"]),
                    "pass_score_primary": bool(fl["pass_score_threshold"]),
                    "pass_score_strict": bool(float(es) >= strict_th),
                })

            if len(holdout_stars) >= 5000:
                a_tr = [t for t in trials if t["amp_key"] == amp_key]
                hp = sum(1 for t in a_tr if t["hit_primary"])
                hs = sum(1 for t in a_tr if t["hit_strict"])
                ns = sum(1 for t in a_tr if t["sampled_ge2"])
                print(
                    f"[v2.1-holdout-{mode}] amp={amp_key:>5s}: trials={len(a_tr)} sampled={ns} "
                    f"hits_primary={hp} hits_strict={hs}",
                    flush=True,
                )

        def _empty_ci() -> dict[str, Any]:
            return {"k": 0, "n": 0, "rate": 0.0, "rate_pct": 0.0}

        def _summarize_trials(
            sub: list[dict[str, Any]],
            *,
            n_failed: int = 0,
            korb_filter_label: str | None = None,
        ) -> dict[str, Any]:
            if not sub:
                base_empty: dict[str, Any] = {
                    "n_trials": 0,
                    "n_placement_failed": int(n_failed),
                    "n_sampled_ge2": 0,
                    "sampled_fraction": 0.0,
                    "unconditional_recall": _empty_ci(),
                    "conditional_recall_on_sampled_ge2": _empty_ci(),
                    "unconditional_recall_strict": _empty_ci(),
                    "conditional_recall_on_sampled_ge2_strict": _empty_ci(),
                }
                if korb_filter_label is not None:
                    base_empty["exact_korb_label_recall_primary"] = _empty_ci()
                    base_empty["exact_korb_label_cond_recall_primary"] = _empty_ci()
                    base_empty["exact_korb_label_recall_strict"] = _empty_ci()
                    base_empty["exact_korb_label_cond_recall_strict"] = _empty_ci()
                return base_empty

            hits_p = np.array([t["hit_primary"] for t in sub], dtype=bool)
            hits_s = np.array([t["hit_strict"] for t in sub], dtype=bool)
            samp = np.array([t["sampled_ge2"] for t in sub], dtype=bool)
            blks = [t["block"] for t in sub]
            n_samp = int(np.sum(samp))
            blks_s = [b for b, sm in zip(blks, samp) if sm]

            res_d: dict[str, Any] = {
                "n_trials": int(len(sub)),
                "n_placement_failed": int(n_failed),
                "n_sampled_ge2": n_samp,
                "sampled_fraction": round(float(n_samp / len(sub)), 4),
                "unconditional_recall": _format_honest_rate_ci(hits_p, blks, block_unit=block_key, seed=train_cfg.seed),
                "conditional_recall_on_sampled_ge2": (
                    _format_honest_rate_ci(hits_p[samp], blks_s, block_unit=block_key, seed=train_cfg.seed)
                    if n_samp > 0
                    else _empty_ci()
                ),
                "unconditional_recall_strict": _format_honest_rate_ci(hits_s, blks, block_unit=block_key, seed=train_cfg.seed),
                "conditional_recall_on_sampled_ge2_strict": (
                    _format_honest_rate_ci(hits_s[samp], blks_s, block_unit=block_key, seed=train_cfg.seed)
                    if n_samp > 0
                    else _empty_ci()
                ),
            }
            if korb_filter_label is not None:
                kh_p = np.array([bool(t["hit_primary"] and (korb_filter_label in t["predicted_korbs"])) for t in sub], dtype=bool)
                kh_s = np.array([bool(t["hit_strict"] and (korb_filter_label in t["predicted_korbs"])) for t in sub], dtype=bool)
                res_d["exact_korb_label_recall_primary"] = _format_honest_rate_ci(kh_p, blks, block_unit=block_key, seed=train_cfg.seed)
                res_d["exact_korb_label_cond_recall_primary"] = (
                    _format_honest_rate_ci(kh_p[samp], blks_s, block_unit=block_key, seed=train_cfg.seed)
                    if n_samp > 0
                    else _empty_ci()
                )
                res_d["exact_korb_label_recall_strict"] = _format_honest_rate_ci(kh_s, blks, block_unit=block_key, seed=train_cfg.seed)
                res_d["exact_korb_label_cond_recall_strict"] = (
                    _format_honest_rate_ci(kh_s[samp], blks_s, block_unit=block_key, seed=train_cfg.seed)
                    if n_samp > 0
                    else _empty_ci()
                )
            return res_d

        def _compact_cell(sub: list[dict[str, Any]], *, n_failed: int = 0, korb_id: str | None = None) -> dict[str, Any]:
            nt = len(sub)
            ns = sum(1 for t in sub if t["sampled_ge2"])
            hp = sum(1 for t in sub if t["hit_primary"])
            hs = sum(1 for t in sub if t["hit_strict"])
            hp_s = sum(1 for t in sub if t["sampled_ge2"] and t["hit_primary"])
            hs_s = sum(1 for t in sub if t["sampled_ge2"] and t["hit_strict"])
            cell: dict[str, Any] = {
                "n_trials": int(nt),
                "n_placement_failed": int(n_failed),
                "n_sampled_ge2": int(ns),
                "hits_primary": int(hp),
                "hits_strict": int(hs),
                "recall_primary_pct": round(100.0 * hp / nt, 2) if nt > 0 else 0.0,
                "recall_strict_pct": round(100.0 * hs / nt, 2) if nt > 0 else 0.0,
                "cond_recall_primary_pct": round(100.0 * hp_s / ns, 2) if ns > 0 else 0.0,
                "cond_recall_strict_pct": round(100.0 * hs_s / ns, 2) if ns > 0 else 0.0,
            }
            if korb_id is not None:
                khp = sum(1 for t in sub if t["hit_primary"] and korb_id in t["predicted_korbs"])
                khs = sum(1 for t in sub if t["hit_strict"] and korb_id in t["predicted_korbs"])
                cell["korb_label_hits_primary"] = int(khp)
                cell["korb_label_hits_strict"] = int(khs)
            return cell

        out_all: dict[str, Any] = {}
        out_bright: dict[str, Any] = {}
        for amp in AMP_GRID:
            ak = f"{amp * 100.0:.1f}%"
            sub_a = [t for t in trials if t["amp_key"] == ak]
            out_all[ak] = _summarize_trials(sub_a, n_failed=placement_failed_by_amp[ak])
            sub_ab = [t for t in sub_a if t["is_bright"]]
            if sub_ab:
                out_bright[ak] = _summarize_trials(sub_ab)

        by_duration: dict[str, Any] = {}
        for dur in DUR_GRID:
            dk = _dur_label(dur)
            sub_d = [t for t in trials if t["dur_key"] == dk]
            d_entry = _summarize_trials(sub_d, n_failed=placement_failed_by_dur[dk])
            if dur <= 0.05 and len(sub_d) == 0 and placement_failed_by_dur[dk] > 0:
                d_entry["note"] = "physically_unsampled_by_gaia_106.5min_dual_fov_cadence(min_dt=0.0739d>0.05d)"
            by_duration[dk] = d_entry

        by_amp_x_duration: dict[str, dict[str, Any]] = {}
        for amp in AMP_GRID:
            ak = f"{amp * 100.0:.1f}%"
            by_amp_x_duration[ak] = {}
            for dur in DUR_GRID:
                dk = _dur_label(dur)
                sub_ad = [t for t in trials if t["amp_key"] == ak and t["dur_key"] == dk]
                by_amp_x_duration[ak][dk] = _compact_cell(sub_ad, n_failed=placement_failed_by_cell[(ak, dk)])

        by_korb: dict[str, Any] = {}
        by_korb_x_amp: dict[str, dict[str, Any]] = {}
        by_korb_x_dur: dict[str, dict[str, Any]] = {}
        for kid in KORB_IDS:
            sub_k = [t for t in trials if kid in t["injected_korbs"]]
            by_korb[kid] = _summarize_trials(sub_k, korb_filter_label=kid)
            by_korb_x_amp[kid] = {}
            for amp in AMP_GRID:
                ak = f"{amp * 100.0:.1f}%"
                sub_ka = [t for t in sub_k if t["amp_key"] == ak]
                if sub_ka:
                    by_korb_x_amp[kid][ak] = _compact_cell(sub_ka, korb_id=kid)
            by_korb_x_dur[kid] = {}
            for dur in DUR_GRID:
                dk = _dur_label(dur)
                sub_kd = [t for t in sub_k if t["dur_key"] == dk]
                if sub_kd:
                    by_korb_x_dur[kid][dk] = _compact_cell(sub_kd, korb_id=kid)

        # Formal cut-by-cut loss audit for subtle 0.4%, 0.6%, 0.8%, 1.0% amplitude bins
        def _loss_funnel(sub: list[dict[str, Any]]) -> dict[str, Any]:
            hits = [t for t in sub if t["strict_hit"]]
            return {
                "n_trials": int(len(sub)),
                "n_sampled_ge2": int(sum(1 for t in sub if t["sampled_ge2"])),
                "n_strict_hit": int(len(hits)),
                "n_hit_pass_spurious": int(sum(1 for t in hits if t["pass_spurious"])),
                "n_hit_pass_marked": int(sum(1 for t in hits if t["pass_spurious"] and t["pass_marked"])),
                "n_hit_pass_loo": int(sum(1 for t in hits if t["pass_spurious"] and t["pass_marked"] and t["pass_loo"])),
                "n_hit_pass_cm": int(sum(1 for t in hits if t["pass_spurious"] and t["pass_marked"] and t["pass_loo"] and t["pass_cm"])),
                "n_hit_pass_all_det_legacy_amp_004": int(
                    sum(1 for t in hits if t["pass_spurious"] and t["pass_marked"] and t["pass_loo"] and t["pass_cm"] and t["pass_amp_legacy_004"])
                ),
                "n_hit_pass_all_det_v21_amp_floor": int(sum(1 for t in hits if t["pass_det_v21"])),
                "n_hit_pass_score_primary": int(sum(1 for t in hits if t["pass_det_v21"] and t["pass_score_primary"])),
                "n_hit_final_primary": int(sum(1 for t in sub if t["hit_primary"])),
                "n_hit_final_strict": int(sum(1 for t in sub if t["hit_strict"])),
                "median_amp_g_mean_on_hits_pct": round(float(np.median([t["amp_g_mean"] for t in hits])) * 100.0, 4) if hits else None,
                "median_amp_g_peak_on_hits_pct": round(float(np.median([t["amp_g_peak"] for t in hits])) * 100.0, 4) if hits else None,
            }

        cut_loss_audit: dict[str, dict[str, Any]] = {"all_G": {}, "bright_G_le_13_5": {}}
        for amp in AMP_GRID:
            ak = f"{amp * 100.0:.1f}%"
            sub_a = [t for t in trials if t["amp_key"] == ak]
            cut_loss_audit["all_G"][ak] = _loss_funnel(sub_a)
            cut_loss_audit["bright_G_le_13_5"][ak] = _loss_funnel([t for t in sub_a if t["is_bright"]])

        return {
            "mode": mode,
            "amp_grid": [f"{a * 100.0:.1f}%" for a in AMP_GRID],
            "dur_grid_days": list(DUR_GRID),
            "bright_oversampling_weight": 1.0,
            "host_sampling": host_sampling_policy,
            "all_G": out_all,
            "bright_G_le_13_5": out_bright,
            "by_duration": by_duration,
            "by_amp_x_duration": by_amp_x_duration,
            "by_korb": by_korb,
            "by_korb_x_amplitude": by_korb_x_amp,
            "by_korb_x_duration": by_korb_x_dur,
            "cut_by_cut_loss_audit": cut_loss_audit,
        }

    recall_random = _run_amp_grid("random_epoch")
    recall_sampled = _run_amp_grid("sampled_core")

    return {
        "evaluated_utc": datetime.now(timezone.utc).isoformat(),
        "cut_config_hash": bundle.cut_config_hash,
        "score_semantics": "uncalibrated_discriminant_ensemble_score_not_astrophysical_probability",
        "reference_sample_caveat": (
            "Unadjudicated DR4 reference-sample alert rate (NOT true astrophysical FPR without "
            "independent external adjudication of every alerted source)."
        ),
        "identical_live_acceptance_rules_applied": True,
        "n_holdout_stars": int(len(holdout_stars)),
        "n_holdout_tiles": int(len(distinct_tiles)),
        "threshold_primary": float(bundle.threshold_primary),
        "threshold_strict": float(bundle.threshold_strict),
        "reference_sample_alert_rate": _format_honest_rate_ci(
            ref_accepted, ref_blocks, block_unit=block_key, seed=train_cfg.seed
        ),
        "reference_sample_alert_rate_strict": _format_honest_rate_ci(
            ref_accepted_strict, ref_blocks, block_unit=block_key, seed=train_cfg.seed
        ),
        "holdout_tile_rate_stats": holdout_tile_rate_stats,
        "holdout_per_tile_summary": per_tile_summary,
        "reference_sample_veto_counts": {
            "n_pre_cluster_accepted": int(sum(1 for r in ref_records if r["pre_cluster_accepted"])),
            "n_vetoed_spurious_signal": int(sum(1 for r in ref_records if not r["pass_spurious_veto"])),
            "n_vetoed_tile_epoch_cluster": int(sum(1 for r in ref_records if r["tile_epoch_cluster_vetoed"])),
            "n_accepted_final": n_acc_p_tot,
            "n_accepted_strict": n_acc_s_tot,
            "n_accepted_cm_covered": n_cov_p_tot,
            "n_accepted_cm_uncovered": int(n_acc_p_tot - n_cov_p_tot),
            "n_accepted_strict_cm_covered": n_cov_s_tot,
            "n_accepted_strict_cm_uncovered": int(n_acc_s_tot - n_cov_s_tot),
        },
        "hard_negative_alert_rate": _format_honest_rate_ci(
            hn_accepted_list, hn_blocks, block_unit=block_key, seed=train_cfg.seed
        ),
        "hard_negative_alert_rate_strict": _format_honest_rate_ci(
            hn_accepted_strict_list, hn_blocks, block_unit=block_key, seed=train_cfg.seed
        ),
        "recall_random_epoch": recall_random,
        "recall_sampled_core": recall_sampled,
    }


def train_calibrate_evaluate_pipeline(
    stars: Sequence[dict[str, Any]],
    *,
    elig_cfg: EligibilityConfig = EligibilityConfig(),
    split_cfg: SplitConfig4Way = SplitConfig4Way(),
    cm_cfg: CommonModeConfig = CommonModeConfig(),
    acc_cfg: AcceptanceConfig = AcceptanceConfig(),
    train_cfg: TrainConfig = TrainConfig(),
    bundle_roundtrip_path: Path | None = None,
) -> tuple[FrozenV2Bundle, dict[str, Any], dict[str, Any]]:
    """End-to-end leak-free TRAIN -> VAL_SELECT -> VAL_CAL -> HOLDOUT_TEST pipeline."""
    t0 = time.time()
    assigned, guard_excluded, split_manifest = assign_4way_disjoint_splits(stars, cfg=split_cfg)

    by_split: dict[str, list[dict[str, Any]]] = {sp: [] for sp in SPLIT_NAMES}
    for s in assigned:
        by_split[str(s["split"])].append(s)
    print(
        f"[v2.1-stage] 1/7 splits assigned ({ {k: len(v) for k, v in by_split.items()} }, "
        f"tiles={ {k: split_manifest['splits'][k]['units'] for k in SPLIT_NAMES} }, "
        f"min_sep={split_manifest['min_cross_split_separation_deg']} deg) t={time.time()-t0:.1f}s",
        flush=True,
    )

    cm_model = CommonModeModel(cm_cfg).fit(by_split["TRAIN"])
    print(
        f"[v2.1-stage] 2/7 common-mode fit done (quiet={cm_model.summary['n_quiet_train_contributors']:,}, "
        f"fine_all={cm_model.summary['n_global_all_bins']:,}, coarse_6h_all={cm_model.summary['n_coarse_global_all_bins']:,}, "
        f"coarse_occ={cm_model.summary['coarse_mission_bin_occupancy']}) t={time.time()-t0:.1f}s",
        flush=True,
    )

    ds_train = _build_supervised_dataset(
        by_split["TRAIN"],
        cm_model,
        acc_cfg,
        n_real_neg=train_cfg.n_train_real_neg,
        n_hard_neg=train_cfg.n_train_hard_neg,
        n_pos=train_cfg.n_train_pos,
        seed=train_cfg.seed + 101,
        require_matched_pos_label=True,
        stratify_amps=True,
    )
    print(
        f"[v2.1-stage] 3/7 ds_train built (N={len(ds_train['y'])}, pos_by_amp={ds_train['stats']['pos_matched_by_amp']}) "
        f"t={time.time()-t0:.1f}s",
        flush=True,
    )
    if ds_train["stats"]["n_pos_matched"] == 0:
        raise RuntimeError(
            "0 injected positives passed strict hit-matching in TRAIN; cannot train classifier."
        )
    ds_val_sel = _build_supervised_dataset(
        by_split["VAL_SELECT"],
        cm_model,
        acc_cfg,
        n_real_neg=train_cfg.n_val_select_real_neg,
        n_hard_neg=train_cfg.n_val_select_hard_neg,
        n_pos=train_cfg.n_val_select_pos,
        seed=train_cfg.seed + 202,
        require_matched_pos_label=True,
        stratify_amps=True,
    )
    print(f"[v2.1-stage] 4/7 ds_val_sel built (N={len(ds_val_sel['y'])}) t={time.time()-t0:.1f}s", flush=True)

    # Pre-CUDA fork-parallel feature extraction for VAL_CAL & HOLDOUT_TEST real stars (depends ONLY
    # on TRAIN-only cm_model + frozen acc_cfg; strictly NEVER seen by model training or selection!).
    pre_val_cal = _extract_stars_features(
        by_split["VAL_CAL"],
        cm_model,
        acc_cfg,
        progress_label="val_cal_real" if len(by_split["VAL_CAL"]) >= 5000 else "",
    )
    pre_holdout = _extract_stars_features(
        by_split["HOLDOUT_TEST"],
        cm_model,
        acc_cfg,
        progress_label="holdout_ref" if len(by_split["HOLDOUT_TEST"]) >= 5000 else "",
    )
    print(
        f"[v2.1-stage] 4b/7 pre-CUDA val_cal ({len(by_split['VAL_CAL']):,}) & holdout ({len(by_split['HOLDOUT_TEST']):,}) "
        f"features extracted t={time.time()-t0:.1f}s",
        flush=True,
    )

    tab_model, p_tab_vs, tab_info = train_tabular_model(
        ds_train["X"], ds_train["y"], ds_val_sel["X"], ds_val_sel["y"], seed=train_cfg.seed
    )
    wf_model, p_wf_vs, wf_info = train_waveform_model(
        ds_train["X"], ds_train["W"], ds_train["y"],
        ds_val_sel["X"], ds_val_sel["W"], ds_val_sel["y"],
        cfg=train_cfg,
    )
    print(
        f"[v2.1-stage] 5/7 models trained (tab_auc={tab_info.get('val_select_roc_auc')}, "
        f"wf={wf_info.get('backend')}@{wf_info.get('device')} auc={wf_info.get('val_select_roc_auc')}) t={time.time()-t0:.1f}s",
        flush=True,
    )

    best_w = 0.0
    best_vs_auc = -1.0
    w_grid_aucs: dict[str, float] = {}
    for w_cand in train_cfg.w_cnn_grid:
        p_ens_vs = (1.0 - float(w_cand)) * p_tab_vs + float(w_cand) * p_wf_vs
        auc_w = compute_roc_auc(ds_val_sel["y"], p_ens_vs)
        w_grid_aucs[f"{w_cand:.2f}"] = round(float(auc_w), 5)
        if auc_w > best_vs_auc:
            best_vs_auc = auc_w
            best_w = float(w_cand)

    th_primary, cal_primary_diag, th_strict, cal_strict_diag = _calibrate_primary_and_strict_on_val_cal(
        by_split["VAL_CAL"],
        cm_model,
        acc_cfg,
        tab_model,
        wf_model,
        best_w,
        target_rate=train_cfg.target_alert_rate,
        strict_rate=train_cfg.strict_alert_rate,
        n_hard_neg=train_cfg.n_val_cal_hard_neg,
        seed=train_cfg.seed + 303,
        prefer_cuda=train_cfg.prefer_cuda,
        pre_extracted_real=pre_val_cal,
    )
    print(
        f"[v2.1-stage] 6/7 val_cal calibrated (th_p={th_primary:.6f}, th_s={th_strict:.6f}, w_cnn={best_w:.2f}, "
        f"val_cal_real_alerts={cal_primary_diag['val_cal_real_alerts_at_th']}/{cal_primary_diag['n_val_cal_real']}, "
        f"strict={cal_strict_diag['val_cal_real_alerts_at_th']}) t={time.time()-t0:.1f}s",
        flush=True,
    )

    cut_hash = compute_cut_config_hash(
        elig_cfg,
        acc_cfg,
        cm_cfg,
        threshold_primary=th_primary,
        threshold_strict=th_strict,
        w_cnn=best_w,
    )
    backend_info = {
        "has_sklearn": HAS_SKLEARN,
        "has_torch": HAS_TORCH,
        "tabular": tab_info,
        "waveform": wf_info,
        "val_select_w_cnn_grid_auc": w_grid_aucs,
        "val_select_best_w_cnn": best_w,
        "val_select_best_ensemble_auc": round(float(best_vs_auc), 5),
    }
    bundle = FrozenV2Bundle(
        bundle_version=BUNDLE_FORMAT_VERSION,
        created_utc=datetime.now(timezone.utc).isoformat(),
        cut_config_hash=cut_hash,
        eligibility_config=elig_cfg,
        acceptance_config=acc_cfg,
        common_mode_config=cm_cfg,
        split_config=split_cfg,
        common_mode_model=cm_model,
        tabular_model=tab_model,
        waveform_model=wf_model,
        w_cnn=best_w,
        threshold_primary=th_primary,
        threshold_strict=th_strict,
        target_alert_rate=float(train_cfg.target_alert_rate),
        strict_alert_rate=float(train_cfg.strict_alert_rate),
        feature_names=FEATURE_NAMES,
        backend_info=backend_info,
        split_manifest=split_manifest,
        train_source_ids={int(s["source_id"]) for s in by_split["TRAIN"]},
        val_select_source_ids={int(s["source_id"]) for s in by_split["VAL_SELECT"]},
        val_cal_source_ids={int(s["source_id"]) for s in by_split["VAL_CAL"]},
        holdout_source_ids={int(s["source_id"]) for s in by_split["HOLDOUT_TEST"]},
        guard_excluded_source_ids={int(s["source_id"]) for s in guard_excluded},
    )
    bundle.verify_integrity()
    if bundle_roundtrip_path is not None:
        bundle.save(bundle_roundtrip_path)
        bundle = FrozenV2Bundle.load(bundle_roundtrip_path)

    holdout_ref_records: list[dict[str, Any]] = []
    holdout_metrics = evaluate_holdout_once(
        by_split["HOLDOUT_TEST"],
        bundle,
        train_cfg=train_cfg,
        prefer_cuda=train_cfg.prefer_cuda,
        pre_extracted_ref=pre_holdout,
        out_ref_records_sink=holdout_ref_records,
    )
    print(f"[v2.1-stage] 7/7 holdout evaluation complete t={time.time()-t0:.1f}s", flush=True)
    provenance = {
        "elapsed_s": round(time.time() - t0, 2),
        "n_guard_excluded": int(len(guard_excluded)),
        "split_manifest": split_manifest,
        "common_mode_summary": cm_model.summary,
        "train_dataset_stats": ds_train["stats"],
        "val_select_dataset_stats": ds_val_sel["stats"],
        "val_cal_primary_calibration": cal_primary_diag,
        "val_cal_strict_calibration": cal_strict_diag,
        "backend_info": backend_info,
        "assigned_stars_by_split": {sp: len(by_split[sp]) for sp in SPLIT_NAMES},
        "assigned_stars": assigned,
        "guard_excluded_stars": guard_excluded,
        "holdout_ref_records": holdout_ref_records,
    }
    return bundle, holdout_metrics, provenance


def write_redacted_json(path: Path, payload: Any) -> Path:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    text = redact_secrets(json.dumps(payload, indent=2, sort_keys=False, default=str))
    p.write_text(text, encoding="utf-8")
    return p
