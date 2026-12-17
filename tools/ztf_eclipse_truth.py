"""Independent eclipse truth for Gaia Q1 G bins (10, 17] from Chen et al. (2020) EA + ZTF DR24 light curves.

Measures primary eclipse phase, refined orbital period, full eclipse duration (width_phase = 5.6 * sigma_1),
and propagated DR4 timing bound solely from Chen et al. (2020) Table 2 EA ephemerides and ZTF DR24 photometry
using the two-Gaussian model of Mowlavi et al. (2017, A&A 606, A92; 2023, A&A 674, A16) with continuous-period
refinement (Prsa et al. 2022, ApJS 258, 16, Sect. 3.3).

No Gaia DR4 photometry, VariEclipsingBinary ephemeris, or candidate measurement ever enters a window.
Sources with ambiguous, unmeasurable, or under-constrained widths yield no row (fail closed, counted with reason).
"""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.ztf_eclipse_truth import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
import math
import multiprocessing
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from astropy import units as u
from astropy.coordinates import SkyCoord
from astropy.time import Time
from astropy.utils import iers
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import scipy
from scipy.optimize import least_squares
from scipy.signal import savgol_filter
from scipy.spatial import cKDTree

# technical: private scipy.optimize._numdiff helpers (_compute_absolute_step, _adjust_scheme_to_bounds)
# are pinned to the exact verified SciPy version; failing closed on another version cannot alter any result.
_PINNED_SCIPY_NUMDIFF_VERSION = "1.18.1"


def _assert_pinned_scipy_numdiff(version: str | None = None) -> None:
    actual = scipy.__version__ if version is None else version
    if actual != _PINNED_SCIPY_NUMDIFF_VERSION:
        raise RuntimeError(
            f"tools/ztf_eclipse_truth.py imports private scipy.optimize._numdiff helpers verified only for "
            f"SciPy {_PINNED_SCIPY_NUMDIFF_VERSION}, but found SciPy {actual!r}; "
            f"re-verify bit-exact Jacobian parity and update _PINNED_SCIPY_NUMDIFF_VERSION"
        )


_assert_pinned_scipy_numdiff()
from scipy.optimize._numdiff import _adjust_scheme_to_bounds, _compute_absolute_step

from cat1.archival.adapters import ztf as ztf_adapter, ztf_hats as hats
from cat1.archival.schema import GAIA_OFFSET_JD, finite, gaia_time, position
from cat1.calibration.literature_adapters import ZTF_HJD_OFFSET_JD, ztf_purity_disclosure
from cat1.calibration.literature_truth import (
    STAMP,
    TDB_TO_TCB,
    ZTF_WIDTH_BRIGHT_G_BINS,
    ZTF_WIDTH_G_BINS,
    ZTF_WIDTH_MIN_RMAG,
    ZTF_WIDTH_REFERENCE,
    dr4_span,
    read_proposal,
    ztf_width_bin_rejection,
)
from cat1.calibration.scope import CALIBRATION_G_EDGES, g_bin
from tools.ztf_z3_count import ZTF_MISSING_MAG_SENTINEL

ZTF_TRUTH_AUDIT_KEY = b"ztf_eclipse_truth_audit"
# Strict allowlist of S4 input columns: excludes gaia_veb_frequency and all ESA/DR4 model or candidate columns.
S4_ALLOWED_FIELDS = (
    "source_id", "ztf_id", "ztf_type", "ra", "dec", "ztf_period_days", "ztf_t0_hjd", "gaia_g_mag", "ztf_rmag",
)

# Rule 28: Mowlavi et al. (2017), A&A 606, A92 (arXiv:1703.10597, opened 2026-12-09), Sect. 2.1 Eq. 4:
# "w_i = min(5.6 sigma_i, 0.4)" (width at 2% of Gaussian depth). Also Mowlavi et al. (2023), A&A 674, A16
# (arXiv:2211.00929, opened 2026-12-09), Sect. 2.2.2: "defined as 5.6 sigma_k ... with a maximum of 0.4".
WIDTH_SIGMA_FACTOR = 5.6
MAX_WIDTH_PHASE = 0.4
# Rule 28: Mowlavi et al. (2017), Sect. 2.1 Eq. 2: sum_{m=-2}^{2} periodic Gaussian mirrors.
GAUSSIAN_MIRRORS = (-2, -1, 0, 1, 2)
# Rule 28: Mowlavi et al. (2017), Sect. 2.2.1: "uncertainties greater than 1 magnitude are removed";
# "10 times at the faint side and 2 times at the bright side"; "within 30%"; "within 1/4 days".
MAX_MAGERR = 1.0
OUTLIER_BRIGHT_IQR = 2.0
OUTLIER_FAINT_IQR = 10.0
OUTLIER_NEIGHBOR_DAYS = 0.25
OUTLIER_NEIGHBOR_FRAC = 0.30
# Rule 28: Mowlavi et al. (2017), Sect. 2.2.2: dphi=0.01, 200-point grid, Savitzky-Golay degree 3 on 2M+1 (M=15),
# initial sigma = 0.2 * phase extent above baseline.
SMOOTH_DPHI = 0.01
SMOOTH_GRID_POINTS = 200
SG_WINDOW_LENGTH = 31
SG_POLYORDER = 3
INIT_SIGMA_EXTENT_FACTOR = 0.2
# Rule 28: Mowlavi et al. (2017), Sect. 3.2.2: "very narrow eclipse candidates (sigma <= 10^-3)".
MIN_GAUSSIAN_SIGMA = 1e-3
# Rule 28: Mowlavi et al. (2017), Sect. 3.1: "11 equal phase intervals", "phase coverage of less than 50%".
ECLIPSE_COVERAGE_BINS = 11
MIN_ECLIPSE_COVERAGE = 0.5
# Rule 28: Mowlavi et al. (2017), Sect. 3.2.2 Fig. 6 caption: "BIC differences smaller than 10" mark marginal dips.
MIN_DELTA_BIC = 10.0
# Rule 28: Mowlavi et al. (2023), Sect. 2.2.4: "frequency_error = MAX(frequency_error, 0.001/time_duration_g_fov)"
# and reject "frequency_error * time_duration_g_fov > 0.6".
FREQ_ERROR_FLOOR_FACTOR = 0.001
MAX_FREQ_ERROR_SPAN = 0.6
# Rule 28: Mowlavi et al. (2023), Sect. 2.2.5: minimum separation 0.08 between two Gaussians; parameter uncertainty
# bounds 10 mag (C, A_ell) and 1.0 (mu, sigma); phase coverage >= 0.6 in 10 bins; >= 3 observations in eclipse.
MIN_ECLIPSE_SEPARATION = 0.08
MAX_PARAM_ERROR_MAG = 10.0
MAX_PARAM_ERROR_PHASE = 1.0
PHASE_COVERAGE_BINS = 10
MIN_PHASE_COVERAGE = 0.6
MIN_ECLIPSE_EPOCHS = 3
# Rule 28: Mowlavi et al. (2023), Sect. 2.3 Eqs. 7-8: global_ranking = 0.11 * (3.45 - log10(FVU)) > 0.4;
# minimum 16 observations; period >= 0.2 d.
GLOBAL_RANKING_SLOPE = 0.11
GLOBAL_RANKING_OFFSET = 3.45
MIN_GLOBAL_RANKING = 0.4
MIN_OBSERVATIONS = 16
MIN_PERIOD_DAYS = 0.2
# Reused preregistered literature truth screens (docs/LITERATURE_TRUTH.md:27-30, owner 1b 2026-12-06).
MATCH_RADIUS_ARCSEC = 1.0
PERIOD_RELATIVE_TOLERANCE = 0.001
TIMING_SIGMA_MULTIPLIER = 3.0
MAX_TIMING_DURATION_FRACTION = 0.15
# Rule 28 (dated 2026-12-09, no source found for ZTF DR24 hmjd coordinate time scale; chosen after seeing DR4 data):
# Official ZTF sources opened 2026-12-09 (DR24 Release Notes Sect. 10 item 15 & Sect. 12.c; ZSDS Explanatory
# Supplement v5.0 Sect. 13.1 & Appendix C pp. 119, 122; Extended Cautionary Notes Sect. 2.1; IRSA Lightcurve API
# & TAP metadata; Masci et al. 2019 PASP 131 018003) do not state whether DR24 hmjd is UTC, TAI, TT, or TDB.
# Working conversion assumes HMJD(UTC) via ztf_adapter.bjd_from_hmjd; if native hmjd is TDB (or TT), primary times
# shift by (TAI - UTC) + (TT - TAI) + |TDB - TT| = 37.0 s + 32.184 s + 0.002 s = 69.186 s:
# - TAI - UTC = 37 s: IERS Bulletin C 72 (Paris, 2026-07-06, opened 2026-12-09):
#   "from 2017 January 1, 0h UTC, until further notice : UTC-TAI = -37 s".
# - TT - TAI = 32.184 s and |TDB - TT| < 0.002 s: IAU 1991 Rec. IV; IAU SOFA Time Scale and Calendar Tools
#   (v18 rev 1.63, 2023-05-31, opened 2026-12-09, Sect. 3.6 & 3.6.2 p. 15):
#   "TT = TAI + 32.184 s" and "TT and TDB are close to each other (less than 2 ms)".
# Added to ztf_adapter.HMJD_ALLOWANCE_SECONDS (60.0 s operational HMJD allowance for 5-decimal truncation 0.864 s,
# 9x9 quadrant surface fit, and shutter timing), giving 129.186 s (>= 70 s). No other threshold is changed.
ZTF_UTC_TDB_MAX_OFFSET_SECONDS = 37.0 + 32.184 + 0.002
ZTF_HMJD_ALLOWANCE_SECONDS = ztf_adapter.HMJD_ALLOWANCE_SECONDS + ZTF_UTC_TDB_MAX_OFFSET_SECONDS
# Primary ZTF filter order: r (2) first per Chen et al. (2020) Sect. 5.4, g (1) fallback if r < MIN_OBSERVATIONS.
FILTER_PRIORITY = (2, 1)
# technical: PDM local frequency search grid bins and resolution factor for optimizer initialization only;
# continuous frequency is refined by least_squares afterwards and cannot alter the converged optimum.
PDM_BINS = 25
PDM_STEPS_PER_CYCLE = 20
PDM_MIN_HALF_GRID = 100
# technical: least_squares iteration ceiling and numerical optimization bounds; hitting max_nfev marks non-converged.
NLS_MAX_NFEV = 1000
INIT_MU_SEARCH_HALF = 0.15
NLS_MIN_SIGMA = 1e-4
NLS_MAX_SIGMA = 0.25
NLS_MAX_DEPTH_MAG = 10.0
NLS_MAX_ELL_MAG = 5.0
# technical: IEEE-754 float64 underflow cutoff (-750.0 < ln(min_subnormal) ~ -744.44);
# exp(x) is identically 0.0 for all x < -750.0 so skipping those periodic mirrors is bit-exact.
_EXP_EXACT_ZERO_CUTOFF = -750.0
# technical: use ThreadPoolExecutor up to 128 stars to avoid multi-second spawn+IERS startup
# overhead on small batches, switching to ProcessPoolExecutor("spawn") above 128 stars;
# cannot change any deterministic science output.
_SPAWN_MIN_ITEMS = 128

ZTF_TRUTH_SCHEMA = pa.schema([
    pa.field("source_id", pa.int64(), nullable=False),
    pa.field("primary_time_gaia", pa.float64(), nullable=False),
    pa.field("period_days", pa.float64(), nullable=False),
    pa.field("duration_days", pa.float64(), nullable=False),
    pa.field("reference", pa.string(), nullable=False),
    pa.field("catalogue", pa.string(), nullable=False),
    pa.field("truth_catalogue", pa.string(), nullable=False),
    pa.field("truth_type", pa.string(), nullable=False),
    pa.field("catalogue_id", pa.string(), nullable=False),
    pa.field("original_epoch", pa.float64(), nullable=False),
    pa.field("original_time_system", pa.string(), nullable=False),
    pa.field("original_epoch_offset_jd", pa.float64(), nullable=False),
    pa.field("original_period_days", pa.float64(), nullable=False),
    pa.field("width_phase", pa.float64(), nullable=False),
    pa.field("gaia_to_literature_period_ratio", pa.float64(), nullable=True),
    pa.field("match_arcsec", pa.float64(), nullable=False),
    pa.field("gaia_g_mag", pa.float64(), nullable=False),
    pa.field("ztf_rmag", pa.float64(), nullable=True),
    pa.field("gaia_minus_catalogue_mag", pa.float64(), nullable=True),
    pa.field("timing_bound_days", pa.float64(), nullable=False),
    pa.field("input_objects", pa.list_(STAMP), nullable=False),
])


def _code_sha256() -> str:
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def _unit_vectors(ra_deg: np.ndarray, dec_deg: np.ndarray) -> np.ndarray:
    ra = np.deg2rad(np.asarray(ra_deg, dtype=np.float64))
    dec = np.deg2rad(np.asarray(dec_deg, dtype=np.float64))
    cos_d = np.cos(dec)
    return np.column_stack((cos_d * np.cos(ra), cos_d * np.sin(ra), np.sin(dec)))


def _chord_length(radius_arcsec: float) -> float:
    return 2.0 * math.sin(math.radians(radius_arcsec / 3600.0) / 2.0)


def read_s4_ea_inputs(path: Path) -> list[dict]:
    """Read only S4_ALLOWED_FIELDS from a verified ZTF S4 Parquet file (no Gaia model columns)."""
    pf = pq.ParquetFile(path)
    missing = set(S4_ALLOWED_FIELDS) - set(pf.schema_arrow.names)
    if missing:
        raise ValueError(f"S4 input {path} missing required columns: {sorted(missing)}")
    table = pf.read(columns=list(S4_ALLOWED_FIELDS))
    return table.to_pylist()


def extract_matched_ztf_curves(
    parquet_paths: list[Path],
    targets: list[dict],
    *,
    radius_arcsec: float = MATCH_RADIUS_ARCSEC,
) -> dict[int, list[dict]]:
    """Stream ZTF DR24 HATS Parquet file(s) and return matched light-curve rows keyed by source_id."""
    valid_targets = [
        t for t in targets
        if position(float(t["ra"]), float(t["dec"])) and isinstance(t["source_id"], int) and t["source_id"] > 0
    ]
    if not valid_targets:
        return {}
    t_ra = np.array([float(t["ra"]) for t in valid_targets], dtype=np.float64)
    t_dec = np.array([float(t["dec"]) for t in valid_targets], dtype=np.float64)
    t_sids = [int(t["source_id"]) for t in valid_targets]
    tree = cKDTree(_unit_vectors(t_ra, t_dec))
    chord = _chord_length(radius_arcsec)
    matched: dict[int, list[dict]] = defaultdict(list)

    for ppath in parquet_paths:
        pf = pq.ParquetFile(ppath, pre_buffer=False)
        for batch in hats.batches(pf):
            obj_ra = batch["objra"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
            obj_dec = batch["objdec"].to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
            ok = np.isfinite(obj_ra) & np.isfinite(obj_dec)
            if not np.any(ok):
                continue
            vi = np.flatnonzero(ok)
            ra_n = np.where(obj_ra[vi] == 360.0, 0.0, obj_ra[vi])
            dists, nearest = tree.query(_unit_vectors(ra_n, obj_dec[vi]), distance_upper_bound=chord)
            hits = np.isfinite(dists) & (nearest < len(t_sids))
            if not np.any(hits):
                continue
            oids, fids, rcids, flts, lcs = (batch[c] for c in ("objectid", "fieldid", "rcid", "filterid", "lightcurve"))
            for row_i, tgt_i, chord_d in zip(vi[hits], nearest[hits], dists[hits], strict=True):
                row_i = int(row_i)
                lc = lcs[row_i].as_py()
                if not isinstance(lc, dict):
                    raise ValueError(f"Expected struct-of-lists lightcurve for objectid={oids[row_i].as_py()}")
                hmjd, mag, magerr, flags = (lc.get(k) or [] for k in ("hmjd", "mag", "magerr", "catflags"))
                if not (len(hmjd) == len(mag) == len(magerr) == len(flags)):
                    raise ValueError(f"Mismatched lightcurve array lengths for objectid={oids[row_i].as_py()}")
                sep = math.degrees(2.0 * math.asin(min(1.0, float(chord_d) / 2.0))) * 3600.0
                matched[t_sids[int(tgt_i)]].append({
                    "objectid": int(oids[row_i].as_py()),
                    "fieldid": int(fids[row_i].as_py()),
                    "rcid": int(rcids[row_i].as_py()),
                    "filterid": int(flts[row_i].as_py()),
                    "sep_arcsec": sep,
                    "hmjd": [math.nan if v is None else float(v) for v in hmjd],
                    "mag": [math.nan if v is None else float(v) for v in mag],
                    "magerr": [math.nan if v is None else float(v) for v in magerr],
                    "catflags": [-1 if v is None else int(v) for v in flags],
                })
    return dict(matched)


def _clean_band_epochs(objs: list[dict], filterid: int) -> tuple[np.ndarray, np.ndarray, np.ndarray, float]:
    """Deduplicate clean ZTF epochs (catflags == 0, no CCD06 drift, 0 < magerr <= 1.0) in one filter."""
    pts: dict[tuple, tuple[float, float, float]] = {}
    seps: list[float] = []
    for obj in objs:
        if obj["filterid"] != filterid:
            continue
        seps.append(float(obj["sep_arcsec"]))
        fid, rcid = obj["fieldid"], obj["rcid"]
        in_ccd06 = rcid in range(20, 24)
        for t, m, e, fl in zip(obj["hmjd"], obj["mag"], obj["magerr"], obj["catflags"], strict=True):
            if (fl == 0 and finite(t) and finite(m) and finite(e) and 0.0 < e <= MAX_MAGERR
                    and not (in_ccd06 and t >= ztf_adapter.CCD06_DRIFT_START_MJD)):
                key = (round(t, 5), filterid, fid, rcid)
                if key not in pts:
                    pts[key] = (t, m, e)
    if not pts:
        return np.empty(0), np.empty(0), np.empty(0), math.nan
    arr = np.array(sorted(pts.values()), dtype=np.float64)
    return arr[:, 0], arr[:, 1], arr[:, 2], min(seps)


def _remove_outliers_mowlavi2017(
    t: np.ndarray, m: np.ndarray, e: np.ndarray
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Mowlavi et al. (2017) Sect. 2.2.1 asymmetric IQR outlier filter preserving corroborated dips."""
    if len(m) < 4:
        return t, m, e
    med = float(np.median(m))
    q25, q75 = np.percentile(m, [25.0, 75.0])
    iqr = float(q75 - q25)
    if iqr <= 0.0:
        return t, m, e
    lo, hi = med - OUTLIER_BRIGHT_IQR * iqr, med + OUTLIER_FAINT_IQR * iqr
    keep = np.ones(len(m), dtype=bool)
    for idx in np.flatnonzero((m < lo) | (m > hi)):
        dt = np.abs(t - t[idx])
        dt[idx] = np.inf
        nbrs = np.flatnonzero(dt <= OUTLIER_NEIGHBOR_DAYS)
        dev = abs(m[idx] - med)
        if not any(abs(m[nb] - m[idx]) <= OUTLIER_NEIGHBOR_FRAC * max(dev, 1e-6) for nb in nbrs):
            keep[idx] = False
    return t[keep], m[keep], e[keep]


def _gauss_periodic(phi: np.ndarray, mu: float, depth: float, sigma: float) -> np.ndarray:
    out = None
    inv2s2 = 1.0 / (2.0 * sigma * sigma)
    for m in GAUSSIAN_MIRRORS:
        c = mu + m
        min_dx = -c if c < 0.0 else (c - 1.0 if c > 1.0 else 0.0)
        if -(min_dx * min_dx) * inv2s2 < _EXP_EXACT_ZERO_CUTOFF:
            continue
        dx = phi - c
        term = np.exp(-(dx * dx) * inv2s2)
        if out is None:
            out = term
        else:
            out += term
    if out is None:
        return np.zeros_like(phi, dtype=np.float64)
    return depth * out


def _eval_model(dt: np.ndarray, kind: str, params: np.ndarray) -> np.ndarray:
    if kind == "C":
        return np.full_like(dt, params[0], dtype=np.float64)
    phi = (dt * params[0]) % 1.0
    if kind == "CE":
        _, c, a_ell, mu_ell = params
        return c + a_ell * np.cos(4.0 * math.pi * (phi - mu_ell))
    if kind == "CG":
        _, c, mu1, d1, s1 = params
        return c + _gauss_periodic(phi, mu1, d1, s1)
    if kind == "CGE":
        _, c, mu1, d1, s1, a_ell = params
        return c + _gauss_periodic(phi, mu1, d1, s1) + a_ell * np.cos(4.0 * math.pi * (phi - mu1))
    if kind == "CG12":
        _, c, mu1, d1, s1, mu2, d2, s2 = params
        return c + _gauss_periodic(phi, mu1, d1, s1) + _gauss_periodic(phi, mu2, d2, s2)
    if kind in ("CG12E1", "CG12E2"):
        _, c, mu1, d1, s1, mu2, d2, s2, a_ell = params
        mu_ell = mu1 if kind == "CG12E1" else mu2
        return (c + _gauss_periodic(phi, mu1, d1, s1) + _gauss_periodic(phi, mu2, d2, s2)
                + a_ell * np.cos(4.0 * math.pi * (phi - mu_ell)))
    raise ValueError(f"Unknown two-Gaussian model kind: {kind!r}")


def _bic(y: np.ndarray, yhat: np.ndarray, e: np.ndarray, n_params: int) -> float:
    r = (y - yhat) / e
    ln_l = -float(np.sum(np.log(np.sqrt(2.0 * math.pi) * e) + 0.5 * r * r))
    return 2.0 * ln_l - n_params * math.log(len(y))


def _pdm_initial_frequency(dt: np.ndarray, m: np.ndarray, f0: float) -> float:
    span_t = float(dt.max() - dt.min())
    n_half = max(PDM_MIN_HALF_GRID, int(math.ceil(PDM_STEPS_PER_CYCLE * span_t * f0 * PERIOD_RELATIVE_TOLERANCE)))
    freqs = np.linspace(f0 * (1.0 - PERIOD_RELATIVE_TOLERANCE), f0 * (1.0 + PERIOD_RELATIVE_TOLERANCE), 2 * n_half + 1)
    m2 = m * m
    best_f, best_var = f0, math.inf
    # technical: chunk 32 trial frequencies per vectorized bincount pass to bound temp RAM;
    # exact per-frequency bin indices and reductions are preserved bit-for-bit.
    chunk_sz = 32
    n_pts = dt.size
    for start in range(0, freqs.size, chunk_sz):
        f_chunk = freqs[start:start + chunk_sz]
        k = f_chunk.size
        idx = np.clip(((dt[None, :] * f_chunk[:, None]) % 1.0 * PDM_BINS).astype(np.int64), 0, PDM_BINS - 1)
        offsets = (np.arange(k, dtype=np.int64) * PDM_BINS)[:, None]
        flat_idx = (idx + offsets).ravel()
        m_rep = np.broadcast_to(m, (k, n_pts)).ravel()
        m2_rep = np.broadcast_to(m2, (k, n_pts)).ravel()
        total_bins = k * PDM_BINS
        counts = np.bincount(flat_idx, minlength=total_bins).reshape(k, PDM_BINS)
        sums = np.bincount(flat_idx, weights=m_rep, minlength=total_bins).reshape(k, PDM_BINS)
        sq = np.bincount(flat_idx, weights=m2_rep, minlength=total_bins).reshape(k, PDM_BINS)
        for j in range(k):
            cj = counts[j]
            ok = cj > 1
            var_sum = float(np.sum(sq[j, ok] - (sums[j, ok] ** 2) / cj[ok]))
            if var_sum < best_var:
                best_var, best_f = var_sum, float(f_chunk[j])
    return best_f


def _init_params_mowlavi2017(phi: np.ndarray, m: np.ndarray, e: np.ndarray) -> tuple[float, ...]:
    grid = np.linspace(0.0, 1.0, SMOOTH_GRID_POINTS, endpoint=False)
    diff = (phi[None, :] - grid[:, None] + 0.5) % 1.0 - 0.5
    mask = np.abs(diff) <= 3.0 * SMOOTH_DPHI
    w = np.zeros_like(diff)
    if np.any(mask):
        w[mask] = np.exp(-0.5 * (diff[mask] / SMOOTH_DPHI) ** 2)
    wsum = np.sum(w, axis=1)
    good = wsum > 0
    y_avg = np.empty_like(grid)
    y_avg[good] = np.sum(w[good] * m[None, :], axis=1) / wsum[good]
    if not np.all(good):
        ig = np.flatnonzero(good)
        gx = np.concatenate([grid[ig] - 1.0, grid[ig], grid[ig] + 1.0])
        gy = np.concatenate([y_avg[ig], y_avg[ig], y_avg[ig]])
        y_avg[~good] = np.interp(grid[~good], gx, gy)
    sg = savgol_filter(y_avg, window_length=SG_WINDOW_LENGTH, polyorder=SG_POLYORDER, mode="wrap")
    thr = float(np.median(m) + np.median(e))
    bright = m[m < thr]
    mb = float(np.median(bright)) if len(bright) else float(np.median(m))

    def _extent(idx0: int) -> float:
        ext = 1
        for sign in (1, -1):
            for step in range(1, SMOOTH_GRID_POINTS // 2):
                if sg[(idx0 + sign * step) % SMOOTH_GRID_POINTS] > mb:
                    ext += 1
                else:
                    break
        # technical: starting sigma clip [0.003, 0.06] seeds least_squares only; converged sigma is unconstrained
        # inside [NLS_MIN_SIGMA, NLS_MAX_SIGMA] and cannot alter the converged optimum.
        return float(np.clip(INIT_SIGMA_EXTENT_FACTOR * (ext / SMOOTH_GRID_POINTS), 0.003, 0.06))

    i1 = int(np.argmax(sg))
    mu1 = float(grid[i1])
    # technical: starting primary depth floor 0.05 mag seeds least_squares only; fit is free on [0, NLS_MAX_DEPTH_MAG].
    d1 = max(float(sg[i1] - mb), 0.05)
    s1 = _extent(i1)
    cdist = np.abs((grid - mu1 + 0.5) % 1.0 - 0.5)
    i2 = int(np.argmax(np.where(cdist >= MIN_ECLIPSE_SEPARATION, sg, -np.inf)))
    mu2 = float(grid[i2])
    # technical: starting secondary depth floor 0.02 mag seeds least_squares only; fit is free on [0, NLS_MAX_DEPTH_MAG].
    d2 = max(float(sg[i2] - mb), 0.02)
    s2 = _extent(i2)
    return mb, mu1, d1, s1, mu2, d2, s2


def _fit_one_model(dt: np.ndarray, m: np.ndarray, e: np.ndarray, kind: str, x0, lb, ub) -> dict | None:
    lb_arr = np.asarray(lb, dtype=np.float64)
    ub_arr = np.asarray(ub, dtype=np.float64)
    four_pi = 4.0 * math.pi
    last_x = None
    last_f0 = None
    last_parts = None

    def _eval_with_parts(x):
        phi0 = (dt * x[0]) % 1.0
        if kind == "CE":
            _, c, a_ell, mu_ell = x
            cos0 = np.cos(four_pi * (phi0 - mu_ell))
            ell0 = a_ell * cos0
            return c + ell0, (phi0, cos0, ell0)
        if kind == "CG":
            _, c, mu1, d1, s1 = x
            g1 = _gauss_periodic(phi0, mu1, 1.0, s1)
            g1_d = d1 * g1
            return c + g1_d, (phi0, g1, g1_d)
        if kind == "CGE":
            _, c, mu1, d1, s1, a_ell = x
            g1 = _gauss_periodic(phi0, mu1, 1.0, s1)
            g1_d = d1 * g1
            cos0 = np.cos(four_pi * (phi0 - mu1))
            ell0 = a_ell * cos0
            return c + g1_d + ell0, (phi0, g1, g1_d, cos0, ell0)
        if kind == "CG12":
            _, c, mu1, d1, s1, mu2, d2, s2 = x
            g1 = _gauss_periodic(phi0, mu1, 1.0, s1)
            g1_d = d1 * g1
            g2 = _gauss_periodic(phi0, mu2, 1.0, s2)
            g2_d = d2 * g2
            return c + g1_d + g2_d, (phi0, g1, g1_d, g2, g2_d)
        _, c, mu1, d1, s1, mu2, d2, s2, a_ell = x
        g1 = _gauss_periodic(phi0, mu1, 1.0, s1)
        g1_d = d1 * g1
        g2 = _gauss_periodic(phi0, mu2, 1.0, s2)
        g2_d = d2 * g2
        cos0 = np.cos(four_pi * (phi0 - (mu1 if kind == "CG12E1" else mu2)))
        ell0 = a_ell * cos0
        return c + g1_d + g2_d + ell0, (phi0, g1, g1_d, g2, g2_d, cos0, ell0)

    def fun(x):
        nonlocal last_x, last_f0, last_parts
        yhat, parts = _eval_with_parts(x)
        f = (yhat - m) / e
        last_x = x.copy()
        last_f0 = f
        last_parts = parts
        return f

    def jac(x):
        if last_x is not None and np.array_equal(x, last_x):
            f0, parts = last_f0, last_parts
        else:
            f0 = fun(x)
            parts = last_parts
        h = _compute_absolute_step(None, x, f0, "2-point")
        h, _ = _adjust_scheme_to_bounds(x, h, 1, "1-sided", lb_arr, ub_arr)
        jt = np.empty((len(x), len(dt)), dtype=np.float64)
        x0_p = x.copy()
        x0_p[0] = x[0] + h[0]
        jt[0] = ((_eval_model(dt, kind, x0_p) - m) / e - f0) / (x0_p[0] - x[0])
        if kind == "CE":
            _, c, a_ell, mu_ell = x
            phi0, cos0, ell0 = parts
            c1 = c + h[1]
            jt[1] = ((c1 + ell0 - m) / e - f0) / (c1 - c)
            a1 = a_ell + h[2]
            jt[2] = ((c + a1 * cos0 - m) / e - f0) / (a1 - a_ell)
            m1 = mu_ell + h[3]
            jt[3] = ((c + a_ell * np.cos(four_pi * (phi0 - m1)) - m) / e - f0) / (m1 - mu_ell)
            return jt.T
        if kind == "CG":
            _, c, mu1, d1, s1 = x
            phi0, g1, g1_d = parts
            c1 = c + h[1]
            jt[1] = ((c1 + g1_d - m) / e - f0) / (c1 - c)
            u1 = mu1 + h[2]
            jt[2] = ((c + _gauss_periodic(phi0, u1, d1, s1) - m) / e - f0) / (u1 - mu1)
            d1n = d1 + h[3]
            jt[3] = ((c + d1n * g1 - m) / e - f0) / (d1n - d1)
            s1n = s1 + h[4]
            jt[4] = ((c + _gauss_periodic(phi0, mu1, d1, s1n) - m) / e - f0) / (s1n - s1)
            return jt.T
        if kind == "CGE":
            _, c, mu1, d1, s1, a_ell = x
            phi0, g1, g1_d, cos0, ell0 = parts
            c1 = c + h[1]
            jt[1] = ((c1 + g1_d + ell0 - m) / e - f0) / (c1 - c)
            u1 = mu1 + h[2]
            jt[2] = ((c + _gauss_periodic(phi0, u1, d1, s1) + a_ell * np.cos(four_pi * (phi0 - u1)) - m) / e - f0) / (u1 - mu1)
            d1n = d1 + h[3]
            jt[3] = ((c + d1n * g1 + ell0 - m) / e - f0) / (d1n - d1)
            s1n = s1 + h[4]
            jt[4] = ((c + _gauss_periodic(phi0, mu1, d1, s1n) + ell0 - m) / e - f0) / (s1n - s1)
            a1 = a_ell + h[5]
            jt[5] = ((c + g1_d + a1 * cos0 - m) / e - f0) / (a1 - a_ell)
            return jt.T
        if kind == "CG12":
            _, c, mu1, d1, s1, mu2, d2, s2 = x
            phi0, g1, g1_d, g2, g2_d = parts
            c1 = c + h[1]
            jt[1] = ((c1 + g1_d + g2_d - m) / e - f0) / (c1 - c)
            u1 = mu1 + h[2]
            jt[2] = ((c + _gauss_periodic(phi0, u1, d1, s1) + g2_d - m) / e - f0) / (u1 - mu1)
            d1n = d1 + h[3]
            jt[3] = ((c + d1n * g1 + g2_d - m) / e - f0) / (d1n - d1)
            s1n = s1 + h[4]
            jt[4] = ((c + _gauss_periodic(phi0, mu1, d1, s1n) + g2_d - m) / e - f0) / (s1n - s1)
            u2 = mu2 + h[5]
            jt[5] = ((c + g1_d + _gauss_periodic(phi0, u2, d2, s2) - m) / e - f0) / (u2 - mu2)
            d2n = d2 + h[6]
            jt[6] = ((c + g1_d + d2n * g2 - m) / e - f0) / (d2n - d2)
            s2n = s2 + h[7]
            jt[7] = ((c + g1_d + _gauss_periodic(phi0, mu2, d2, s2n) - m) / e - f0) / (s2n - s2)
            return jt.T
        _, c, mu1, d1, s1, mu2, d2, s2, a_ell = x
        phi0, g1, g1_d, g2, g2_d, cos0, ell0 = parts
        is_e1 = kind == "CG12E1"
        c1 = c + h[1]
        jt[1] = ((c1 + g1_d + g2_d + ell0 - m) / e - f0) / (c1 - c)
        u1 = mu1 + h[2]
        e1 = a_ell * np.cos(four_pi * (phi0 - u1)) if is_e1 else ell0
        jt[2] = ((c + _gauss_periodic(phi0, u1, d1, s1) + g2_d + e1 - m) / e - f0) / (u1 - mu1)
        d1n = d1 + h[3]
        jt[3] = ((c + d1n * g1 + g2_d + ell0 - m) / e - f0) / (d1n - d1)
        s1n = s1 + h[4]
        jt[4] = ((c + _gauss_periodic(phi0, mu1, d1, s1n) + g2_d + ell0 - m) / e - f0) / (s1n - s1)
        u2 = mu2 + h[5]
        e2 = ell0 if is_e1 else a_ell * np.cos(four_pi * (phi0 - u2))
        jt[5] = ((c + g1_d + _gauss_periodic(phi0, u2, d2, s2) + e2 - m) / e - f0) / (u2 - mu2)
        d2n = d2 + h[6]
        jt[6] = ((c + g1_d + d2n * g2 + ell0 - m) / e - f0) / (d2n - d2)
        s2n = s2 + h[7]
        jt[7] = ((c + g1_d + _gauss_periodic(phi0, mu2, d2, s2n) + ell0 - m) / e - f0) / (s2n - s2)
        a1 = a_ell + h[8]
        jt[8] = ((c + g1_d + g2_d + a1 * cos0 - m) / e - f0) / (a1 - a_ell)
        return jt.T

    res = least_squares(fun, x0, jac=jac, bounds=(lb, ub), max_nfev=NLS_MAX_NFEV)
    if not res.success or not np.all(np.isfinite(res.x)):
        return None
    yhat = _eval_model(dt, kind, res.x)
    p = len(res.x)
    s_sq = float(np.sum(res.fun ** 2) / max(1, len(m) - p))
    cov = np.linalg.pinv(res.jac.T @ res.jac) * s_sq
    se = np.sqrt(np.maximum(np.diag(cov), 0.0))
    if not np.all(np.isfinite(se)):
        return None
    return {"kind": kind, "x": res.x, "se": se, "bic": _bic(m, yhat, e, p), "yhat": yhat}


def _model_is_physical(cand: dict) -> bool:
    kind, x, se = cand["kind"], cand["x"], cand["se"]
    if kind == "C":
        return True
    if se[1] > MAX_PARAM_ERROR_MAG:
        return False
    if kind == "CE":
        return se[2] <= MAX_PARAM_ERROR_MAG and se[3] <= MAX_PARAM_ERROR_PHASE
    if kind in ("CG", "CGE"):
        if WIDTH_SIGMA_FACTOR * x[4] > MAX_WIDTH_PHASE:
            return False
        if se[2] > MAX_PARAM_ERROR_PHASE or se[4] > MAX_PARAM_ERROR_PHASE:
            return False
        return kind == "CG" or se[5] <= MAX_PARAM_ERROR_MAG
    sep = abs(((x[2] % 1.0) - (x[5] % 1.0) + 0.5) % 1.0 - 0.5)
    if sep < MIN_ECLIPSE_SEPARATION:
        return False
    if se[2] > MAX_PARAM_ERROR_PHASE or se[4] > MAX_PARAM_ERROR_PHASE:
        return False
    if se[5] > MAX_PARAM_ERROR_PHASE or se[7] > MAX_PARAM_ERROR_PHASE:
        return False
    if kind in ("CG12E1", "CG12E2"):
        if WIDTH_SIGMA_FACTOR * x[4] > MAX_WIDTH_PHASE or WIDTH_SIGMA_FACTOR * x[7] > MAX_WIDTH_PHASE:
            return False
        if se[8] > MAX_PARAM_ERROR_MAG:
            return False
    return True


def _hjd_to_gaia_tcb(hmjd_values, sky: SkyCoord):
    """Convert ZTF DR24 hmjd using the working, unverified HMJD(UTC) convention (Rule 28 no source found, 2026-12-09).

    The undocumented UTC-vs-TDB coordinate time-scale offset (<= 69.186 s) is covered by ZTF_HMJD_ALLOWANCE_SECONDS.
    """
    with iers.conf.set_temp("auto_download", False):
        bjd = ztf_adapter.bjd_from_hmjd(hmjd_values, sky, site=ztf_adapter.PALOMAR)
        return gaia_time(bjd.jd2, "BJD(TDB)", bjd.jd1)


def _hjd_to_gaia_tcb_chunk(days: np.ndarray, ras: np.ndarray, decs: np.ndarray) -> np.ndarray:
    skies = SkyCoord(ras * u.deg, decs * u.deg)
    source = Time(np.zeros_like(days), days, format="mjd", scale="utc", location=ztf_adapter.PALOMAR).tdb
    obs_jd1 = source.jd1.copy()
    obs_jd2 = source.jd2.copy()
    active = np.arange(days.size)
    for _ in range(8):
        obs_sub = Time(obs_jd1[active], obs_jd2[active], format="jd", scale="tdb", location=ztf_adapter.PALOMAR)
        corr_sub = source[active] - obs_sub.light_travel_time(skies[active], kind="heliocentric", ephemeris="builtin")
        still = np.abs((corr_sub - obs_sub).sec) > 1e-9
        obs_jd1[active] = corr_sub.jd1
        obs_jd2[active] = corr_sub.jd2
        if not np.any(still):
            break
        active = active[still]
    else:
        raise ValueError("Heliocentric light-time inversion did not converge")
    obs_all = Time(obs_jd1, obs_jd2, format="jd", scale="tdb", location=ztf_adapter.PALOMAR)
    bjd = obs_all + obs_all.light_travel_time(skies, kind="barycentric", ephemeris="builtin")
    return np.asarray(gaia_time(bjd.jd2, "BJD(TDB)", bjd.jd1), dtype=np.float64)


def _hjd_to_gaia_tcb_batch(
    hmjd_arr: np.ndarray, ra_arr: np.ndarray, dec_arr: np.ndarray, *, workers: int = 1
) -> np.ndarray:
    """Vectorized equivalent of _hjd_to_gaia_tcb across multiple (hmjd, ra, dec) points at PALOMAR."""
    days = np.asarray(hmjd_arr, dtype=np.float64)
    if days.size == 0:
        return np.empty(0, dtype=np.float64)
    ras = np.asarray(ra_arr, dtype=np.float64)
    decs = np.asarray(dec_arr, dtype=np.float64)
    with iers.conf.set_temp("auto_download", False):
        if workers <= 1 or days.size < 128:
            return _hjd_to_gaia_tcb_chunk(days, ras, decs)
        # Ensure IERS Earth-orientation table is loaded once before multi-threaded ERFA evaluation.
        iers.earth_orientation_table.get()
        n_chunks = min(workers, max(1, days.size // 64))
        splits = np.array_split(np.arange(days.size), n_chunks)
        with ThreadPoolExecutor(max_workers=n_chunks) as pool:
            parts = list(pool.map(lambda idx: _hjd_to_gaia_tcb_chunk(days[idx], ras[idx], decs[idx]), splits))
        return np.concatenate(parts)


def _dr4_sample_cycles(t_prim_gaia: float, p_tcb: float, duration_days: float, span: tuple[float, float]):
    allowance = MAX_TIMING_DURATION_FRACTION * duration_days
    pad = duration_days / 2.0 + allowance
    first = math.floor((span[0] - pad - t_prim_gaia) / p_tcb)
    last = math.ceil((span[1] + pad - t_prim_gaia) / p_tcb)
    sample_cycles = np.unique(np.linspace(first, last, min(65, max(2, last - first + 1)), dtype=np.int64))
    return first, last, allowance, sample_cycles


def _dr4_timing_bound(
    t_prim_hmjd: float,
    t_prim_gaia: float,
    p_fit: float,
    p_tcb: float,
    e_t0: float,
    e_p: float,
    duration_days: float,
    sky: SkyCoord,
    span: tuple[float, float],
    *,
    precomputed: tuple[int, int, np.ndarray] | None = None,
) -> tuple[float, float]:
    """Preregistered DR4 triangle timing bound plus HMJD scale/clock allowance and linear conversion residual."""
    first, last, allowance, sample_cycles = _dr4_sample_cycles(t_prim_gaia, p_tcb, duration_days, span)
    sigma_t = TDB_TO_TCB * (e_t0 + max(abs(first), abs(last)) * e_p)
    bound = TIMING_SIGMA_MULTIPLIER * sigma_t + ZTF_HMJD_ALLOWANCE_SECONDS / 86400.0
    if bound > allowance:
        return bound, allowance
    # Check exact non-affine working HMJD(UTC) -> BJD(TCB) linear discrepancy across DR4 cycles (same as literature_truth.py).
    if precomputed is not None and precomputed[0] == first and precomputed[1] == last:
        converted = precomputed[2]
    else:
        converted = np.asarray(_hjd_to_gaia_tcb(t_prim_hmjd + sample_cycles * p_fit, sky), dtype=np.float64)
    residual = float(np.max(np.abs(converted - (t_prim_gaia + sample_cycles * p_tcb))))
    return bound + residual, allowance


def _finalize_star_timing(
    pending: dict,
    t_prim_gaia: float,
    precomputed: tuple[int, int, np.ndarray] | None = None,
) -> tuple[dict | None, str | None, dict]:
    s4_row = pending["s4_row"]
    ra, dec = pending["ra"], pending["dec"]
    sky = SkyCoord(ra * u.deg, dec * u.deg)
    t_prim_hmjd = pending["t_prim_hmjd"]
    p_fit, p_tcb, duration_days = pending["p_fit"], pending["p_tcb"], pending["duration_days"]
    bound, allowance = _dr4_timing_bound(
        t_prim_hmjd, t_prim_gaia, p_fit, p_tcb,
        pending["e_t0"], pending["e_p"], duration_days, sky, pending["span"],
        precomputed=precomputed,
    )
    if not finite(bound) or bound > allowance:
        return None, "timing_uncertainty_exceeds_allowance", {"timing_bound_days": bound, "allowance_days": allowance}
    row = {
        "source_id": int(s4_row["source_id"]),
        "primary_time_gaia": t_prim_gaia,
        "period_days": p_tcb,
        "duration_days": duration_days,
        "reference": ZTF_WIDTH_REFERENCE,
        "catalogue": "ztf",
        "truth_catalogue": "ztf",
        "truth_type": "EA",
        "catalogue_id": str(s4_row["ztf_id"]),
        "original_epoch": float(t_prim_hmjd),
        # Native DR24 hmjd time scale is undocumented (Rule 28 no source found, 2026-12-09); matches HJD(unknown) in literature_adapters.py.
        "original_time_system": "HMJD(unknown)",
        "original_epoch_offset_jd": float(ZTF_HJD_OFFSET_JD),
        "original_period_days": p_fit,
        "width_phase": pending["width_phase"],
        "gaia_to_literature_period_ratio": None,
        "match_arcsec": float(pending["match_arcsec"]),
        "gaia_g_mag": float(pending["g_mag"]),
        "ztf_rmag": pending["ztf_rmag"],
        "gaia_minus_catalogue_mag": None,
        "timing_bound_days": float(bound),
        "input_objects": list(pending["input_objects"] or ()),
    }
    diag = {
        "model": pending["model"], "filterid": pending["filterid"],
        "n_clean_epochs": pending["n_clean_epochs"],
        "n_eclipse_epochs": pending["n_eclipse_epochs"], "eclipse_coverage": pending["eclipse_coverage"],
        "global_ranking": pending["global_ranking"], "delta_bic": pending["delta_bic"],
        "rel_period_shift": pending["rel_period_shift"], "bound_to_allowance": bound / allowance,
    }
    return row, None, diag


def _timing_query_for_pending(pending: dict):
    t_prim_hmjd = pending["t_prim_hmjd"]
    p_fit, p_tcb, duration_days, span = pending["p_fit"], pending["p_tcb"], pending["duration_days"], pending["span"]
    t_approx_gaia = t_prim_hmjd + 2400000.5 - GAIA_OFFSET_JD
    first_est, last_est, allowance, sample_cycles = _dr4_sample_cycles(t_approx_gaia, p_tcb, duration_days, span)
    sigma_t = TDB_TO_TCB * (pending["e_t0"] + max(abs(first_est), abs(last_est)) * pending["e_p"])
    bound_est = TIMING_SIGMA_MULTIPLIER * sigma_t + ZTF_HMJD_ALLOWANCE_SECONDS / 86400.0
    if bound_est > allowance:
        return np.array([t_prim_hmjd], dtype=np.float64), None
    times = np.empty(1 + sample_cycles.size, dtype=np.float64)
    times[0] = t_prim_hmjd
    times[1:] = t_prim_hmjd + sample_cycles * p_fit
    return times, (first_est, last_est)


def measure_star_eclipse_truth(
    s4_row: dict,
    matched_objs: list[dict],
    *,
    span: tuple[float, float],
    input_objects: list[dict] | None = None,
    _defer_timing: bool = False,
) -> tuple[dict | None, str | None, dict]:
    """Measure independent eclipse ephemeris and duration for one ZTF S4 EA star (fail closed)."""
    if s4_row.get("ztf_type") != "EA":
        return None, "not_ea_type", {}
    g_mag = s4_row.get("gaia_g_mag")
    raw_rmag = s4_row.get("ztf_rmag")
    ztf_rmag = float(raw_rmag) if finite(raw_rmag) and float(raw_rmag) > ZTF_MISSING_MAG_SENTINEL else None
    bin_rej = ztf_width_bin_rejection(g_mag, ztf_rmag, g_edges=CALIBRATION_G_EDGES, allowed_bins=ZTF_WIDTH_G_BINS)
    if bin_rej == "outside_allowed_g_bins":
        return None, "outside_target_g_bins", {}
    if bin_rej == "bright_ztf_rmag_not_above_reliable_limit":
        return None, "bright_ztf_rmag_below_reliable_limit", {"ztf_rmag": ztf_rmag}
    ra, dec = s4_row.get("ra"), s4_row.get("dec")
    p_chen, t0_chen = s4_row.get("ztf_period_days"), s4_row.get("ztf_t0_hjd")
    ztf_id = s4_row.get("ztf_id")
    if (not isinstance(ztf_id, str) or not ztf_id.strip()
            or not (finite(ra) and finite(dec) and position(float(ra), float(dec)))
            or not (finite(p_chen) and float(p_chen) >= MIN_PERIOD_DAYS and finite(t0_chen))):
        return None, "invalid_ephemeris", {}
    if not matched_objs:
        return None, "no_ztf_lightcurve_match", {}

    t = m = e = np.empty(0)
    used_filter, match_arcsec = None, math.nan
    for fid in FILTER_PRIORITY:
        tf, mf, ef, sep = _clean_band_epochs(matched_objs, fid)
        tf, mf, ef = _remove_outliers_mowlavi2017(tf, mf, ef)
        if len(tf) >= MIN_OBSERVATIONS:
            t, m, e, used_filter, match_arcsec = tf, mf, ef, fid, sep
            break
    if used_filter is None or float(t.max() - t.min()) <= 0.0:
        return None, "insufficient_clean_epochs", {}

    p0, t0 = float(p_chen), float(t0_chen)
    dt_span = float(t.max() - t.min())
    t_center = t0 + round((float(np.mean(t)) - t0) / p0) * p0
    dt = t - t_center
    f0 = 1.0 / p0
    f_pdm = _pdm_initial_frequency(dt, m, f0)
    phi_init = (dt * f_pdm) % 1.0
    phase_cov = len(set(np.clip((phi_init * PHASE_COVERAGE_BINS).astype(int), 0, PHASE_COVERAGE_BINS - 1).tolist())) / PHASE_COVERAGE_BINS
    if phase_cov < MIN_PHASE_COVERAGE:
        return None, "insufficient_phase_coverage", {"phase_coverage": phase_cov}

    mb, mu1, d1, s1, mu2, d2, s2 = _init_params_mowlavi2017(phi_init, m, e)
    f_lo, f_hi = f0 * (1.0 - PERIOD_RELATIVE_TOLERANCE), f0 * (1.0 + PERIOD_RELATIVE_TOLERANCE)
    w_c = 1.0 / (e * e)
    c0 = float(np.sum(w_c * m) / np.sum(w_c))
    cands = [
        {"kind": "C", "x": np.array([c0]), "se": np.array([0.0]),
         "bic": _bic(m, np.full_like(m, c0), e, 1), "yhat": np.full_like(m, c0)},
    ]
    # technical: starting ellipsoidal amplitudes 0.05 mag (CE) and 0.02 mag (CGE/CG12E1/CG12E2) seed least_squares
    # only; converged amplitudes are free on [0, NLS_MAX_ELL_MAG] and cannot alter results.
    specs = (
        ("CE", [f_pdm, mb, 0.05, mu1], [f_lo, -np.inf, 0.0, -0.5], [f_hi, np.inf, NLS_MAX_ELL_MAG, 1.5]),
        ("CG", [f_pdm, mb, mu1, d1, s1], [f_lo, -np.inf, mu1 - INIT_MU_SEARCH_HALF, 0.0, NLS_MIN_SIGMA],
         [f_hi, np.inf, mu1 + INIT_MU_SEARCH_HALF, NLS_MAX_DEPTH_MAG, NLS_MAX_SIGMA]),
        ("CGE", [f_pdm, mb, mu1, d1, s1, 0.02], [f_lo, -np.inf, mu1 - INIT_MU_SEARCH_HALF, 0.0, NLS_MIN_SIGMA, 0.0],
         [f_hi, np.inf, mu1 + INIT_MU_SEARCH_HALF, NLS_MAX_DEPTH_MAG, NLS_MAX_SIGMA, NLS_MAX_ELL_MAG]),
        ("CG12", [f_pdm, mb, mu1, d1, s1, mu2, d2, s2],
         [f_lo, -np.inf, mu1 - INIT_MU_SEARCH_HALF, 0.0, NLS_MIN_SIGMA, mu2 - INIT_MU_SEARCH_HALF, 0.0, NLS_MIN_SIGMA],
         [f_hi, np.inf, mu1 + INIT_MU_SEARCH_HALF, NLS_MAX_DEPTH_MAG, NLS_MAX_SIGMA, mu2 + INIT_MU_SEARCH_HALF, NLS_MAX_DEPTH_MAG, NLS_MAX_SIGMA]),
        ("CG12E1", [f_pdm, mb, mu1, d1, s1, mu2, d2, s2, 0.02],
         [f_lo, -np.inf, mu1 - INIT_MU_SEARCH_HALF, 0.0, NLS_MIN_SIGMA, mu2 - INIT_MU_SEARCH_HALF, 0.0, NLS_MIN_SIGMA, 0.0],
         [f_hi, np.inf, mu1 + INIT_MU_SEARCH_HALF, NLS_MAX_DEPTH_MAG, NLS_MAX_SIGMA, mu2 + INIT_MU_SEARCH_HALF, NLS_MAX_DEPTH_MAG, NLS_MAX_SIGMA, NLS_MAX_ELL_MAG]),
        ("CG12E2", [f_pdm, mb, mu1, d1, s1, mu2, d2, s2, 0.02],
         [f_lo, -np.inf, mu1 - INIT_MU_SEARCH_HALF, 0.0, NLS_MIN_SIGMA, mu2 - INIT_MU_SEARCH_HALF, 0.0, NLS_MIN_SIGMA, 0.0],
         [f_hi, np.inf, mu1 + INIT_MU_SEARCH_HALF, NLS_MAX_DEPTH_MAG, NLS_MAX_SIGMA, mu2 + INIT_MU_SEARCH_HALF, NLS_MAX_DEPTH_MAG, NLS_MAX_SIGMA, NLS_MAX_ELL_MAG]),
    )
    for kind, x0, lb, ub in specs:
        fitted = _fit_one_model(dt, m, e, kind, x0, lb, ub)
        if fitted is not None and _model_is_physical(fitted):
            cands.append(fitted)

    best = max(cands, key=lambda c: c["bic"])
    kind, x, se = best["kind"], best["x"], best["se"]
    if kind in ("C", "CE"):
        return None, "no_eclipse_model_selected", {"model": kind}
    no_ecl_bic = max(c["bic"] for c in cands if c["kind"] in ("C", "CE"))
    delta_bic = float(best["bic"] - no_ecl_bic)
    if delta_bic <= MIN_DELTA_BIC:
        return None, "low_eclipse_significance", {"model": kind, "delta_bic": delta_bic}

    var_tot = float(np.sum((m - np.mean(m)) ** 2))
    if var_tot <= 0.0:
        return None, "zero_flux_variance", {}
    fvu = float(np.sum((m - best["yhat"]) ** 2) / var_tot)
    global_ranking = GLOBAL_RANKING_SLOPE * (GLOBAL_RANKING_OFFSET - math.log10(max(fvu, 1e-12)))
    if global_ranking <= MIN_GLOBAL_RANKING:
        return None, "low_global_ranking", {"model": kind, "global_ranking": global_ranking}

    if kind in ("CG", "CGE") or x[3] >= x[6]:
        pmu, pd, ps, semu = float(x[2] % 1.0), float(x[3]), float(x[4]), float(se[2])
    else:
        pmu, pd, ps, semu = float(x[5] % 1.0), float(x[6]), float(x[7]), float(se[5])

    width_phase = WIDTH_SIGMA_FACTOR * ps
    if ps <= MIN_GAUSSIAN_SIGMA or width_phase >= MAX_WIDTH_PHASE or pd <= 0.0:
        return None, "unresolved_or_wide_width", {"model": kind, "sigma_1": ps, "width_phase": width_phase}

    f_fit, se_f = float(x[0]), float(se[0])
    p_fit = 1.0 / f_fit
    df_eff = max(se_f, FREQ_ERROR_FLOOR_FACTOR / dt_span)
    if df_eff * dt_span > MAX_FREQ_ERROR_SPAN:
        return None, "frequency_uncertainty_exceeds_limit", {"df_span": df_eff * dt_span}

    phi_fit = (dt * f_fit) % 1.0
    in_ecl = np.abs((phi_fit - pmu + 0.5) % 1.0 - 0.5) <= 0.5 * width_phase
    n_ecl = int(np.sum(in_ecl))
    if n_ecl < MIN_ECLIPSE_EPOCHS:
        return None, "insufficient_eclipse_epochs", {"n_eclipse_epochs": n_ecl}
    rel = ((phi_fit[in_ecl] - pmu + 0.5) % 1.0 - 0.5) / (0.5 * width_phase)
    cov11 = len(set(np.clip(np.floor((rel + 1.0) * 0.5 * ECLIPSE_COVERAGE_BINS).astype(int), 0, ECLIPSE_COVERAGE_BINS - 1).tolist())) / ECLIPSE_COVERAGE_BINS
    if cov11 < MIN_ECLIPSE_COVERAGE:
        return None, "insufficient_eclipse_coverage", {"eclipse_coverage": cov11}

    pmu_signed = pmu - 1.0 if pmu >= 0.5 else pmu
    t_prim_hmjd = t_center + pmu_signed * p_fit
    p_tcb = p_fit * TDB_TO_TCB
    duration_days = width_phase * p_tcb
    pending = {
        "s4_row": s4_row, "ra": float(ra), "dec": float(dec),
        "t_prim_hmjd": t_prim_hmjd, "p_fit": p_fit, "p_tcb": p_tcb,
        "e_t0": semu * p_fit, "e_p": df_eff / (f_fit * f_fit),
        "duration_days": duration_days, "width_phase": width_phase,
        "match_arcsec": match_arcsec, "g_mag": g_mag, "ztf_rmag": ztf_rmag, "span": span,
        "input_objects": input_objects, "model": kind, "filterid": used_filter,
        "n_clean_epochs": int(len(t)), "n_eclipse_epochs": n_ecl,
        "eclipse_coverage": cov11, "global_ranking": global_ranking,
        "delta_bic": delta_bic, "rel_period_shift": (p_fit - p0) / p0,
    }
    if _defer_timing:
        return pending, "__DEFERRED_TIMING__", {}
    sky = SkyCoord(float(ra) * u.deg, float(dec) * u.deg)
    q_times, est_bounds = _timing_query_for_pending(pending)
    conv = np.asarray(_hjd_to_gaia_tcb(q_times, sky), dtype=np.float64)
    precomp = (est_bounds[0], est_bounds[1], conv[1:]) if est_bounds is not None else None
    return _finalize_star_timing(pending, float(conv[0]), precomputed=precomp)


def _worker_measure(args):
    s4_row, objs, span, input_objects = args
    return s4_row, measure_star_eclipse_truth(s4_row, objs, span=span, input_objects=input_objects)


def _worker_measure_deferred(args):
    s4_row, objs, span, input_objects = args
    return s4_row, measure_star_eclipse_truth(
        s4_row, objs, span=span, input_objects=input_objects, _defer_timing=True
    )


def build_ztf_eclipse_truth(
    s4_rows: list[dict],
    matched_curves: dict[int, list[dict]],
    *,
    out: Path | None = None,
    input_objects: list[dict] | None = None,
    workers: int = 1,
) -> tuple[pa.Table, dict, list[dict]]:
    """Run independent ZTF DR24 eclipse-width measurement across S4 EA rows and optionally write Parquet."""
    policy, _, _ = read_proposal(staging=True)
    span = dr4_span(policy)
    bin_labels = {b: f"{CALIBRATION_G_EDGES[b - 1]}-{CALIBRATION_G_EDGES[b]}" for b in ZTF_WIDTH_G_BINS}
    per_bin = {
        lbl: {"input": 0, "kept": 0, "rejected": 0, "rejected_by_reason": Counter()}
        for lbl in (*bin_labels.values(), "other")
    }
    overall_rej = Counter()
    kept_rows: list[dict] = []
    diagnostics: list[dict] = []

    work_items = [(row, matched_curves.get(int(row["source_id"]), []), span, input_objects) for row in s4_rows]
    if workers > 1 and len(work_items) > 1:
        if len(work_items) <= _SPAWN_MIN_ITEMS:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                raw_results = list(pool.map(_worker_measure_deferred, work_items))
        else:
            with ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context("spawn")) as pool:
                raw_results = list(pool.map(_worker_measure_deferred, work_items))
    else:
        raw_results = [_worker_measure_deferred(item) for item in work_items]

    # Batch all surviving Astropy HMJD -> BJD(TCB) conversions in one vectorized call (bit-identical to per-star).
    deferred_indices = [
        idx for idx, (_, (_, reason, _)) in enumerate(raw_results) if reason == "__DEFERRED_TIMING__"
    ]
    results = list(raw_results)
    if deferred_indices:
        q_times_list, q_ra_list, q_dec_list, slices = [], [], [], []
        offset = 0
        for idx in deferred_indices:
            pending = raw_results[idx][1][0]
            q_times, est_bounds = _timing_query_for_pending(pending)
            n_q = int(q_times.size)
            q_times_list.append(q_times)
            q_ra_list.append(np.full(n_q, pending["ra"], dtype=np.float64))
            q_dec_list.append(np.full(n_q, pending["dec"], dtype=np.float64))
            slices.append((idx, offset, offset + n_q, est_bounds))
            offset += n_q
        all_conv = _hjd_to_gaia_tcb_batch(
            np.concatenate(q_times_list), np.concatenate(q_ra_list), np.concatenate(q_dec_list),
            workers=workers,
        )
        for idx, start, stop, est_bounds in slices:
            s4_row, (pending, _, _) = raw_results[idx]
            conv = all_conv[start:stop]
            precomp = (est_bounds[0], est_bounds[1], conv[1:]) if est_bounds is not None else None
            results[idx] = (s4_row, _finalize_star_timing(pending, float(conv[0]), precomputed=precomp))

    # Reject every row of any duplicated source_id (order-independent, matching merge_ztf_width_truth).
    sid_counts = Counter(int(r["source_id"]) for r in s4_rows)
    dup_sids = {sid for sid, cnt in sid_counts.items() if cnt > 1}
    for s4_row, (out_row, reason, diag) in results:
        sid = int(s4_row["source_id"])
        g_mag = s4_row.get("gaia_g_mag")
        b = g_bin(CALIBRATION_G_EDGES, float(g_mag)) if finite(g_mag) else None
        lbl = bin_labels.get(b, "other")
        per_bin[lbl]["input"] += 1
        if sid in dup_sids:
            reason, out_row = "duplicate_source_id", None
        if out_row is None:
            per_bin[lbl]["rejected"] += 1
            per_bin[lbl]["rejected_by_reason"][reason] += 1
            overall_rej[reason] += 1
            diagnostics.append({"source_id": sid, "g_bin": lbl, "kept": False, "reason": reason, **diag})
        else:
            per_bin[lbl]["kept"] += 1
            kept_rows.append(out_row)
            diagnostics.append({"source_id": sid, "g_bin": lbl, "kept": True, "reason": None,
                                "width_phase": out_row["width_phase"], "duration_days": out_row["duration_days"], **diag})

    kept_rows.sort(key=lambda r: r["source_id"])
    audit = {
        "reference": ZTF_WIDTH_REFERENCE,
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "code_sha256": _code_sha256(),
        "allowed_g_bins": list(ZTF_WIDTH_G_BINS),
        "bright_g_bins_requiring_rmag": list(ZTF_WIDTH_BRIGHT_G_BINS),
        "min_ztf_rmag_bright_bin": ZTF_WIDTH_MIN_RMAG,
        "g_edges": list(CALIBRATION_G_EDGES),
        "total_input_rows": len(s4_rows),
        "kept_total": len(kept_rows),
        "rejected_total": len(s4_rows) - len(kept_rows),
        "rejected_by_reason": dict(sorted(overall_rej.items())),
        "counts_by_bin": {
            lbl: {**{k: v for k, v in d.items() if k != "rejected_by_reason"},
                  "rejected_by_reason": dict(sorted(d["rejected_by_reason"].items()))}
            for lbl, d in per_bin.items()
        },
        "ztf_purity_disclosure": ztf_purity_disclosure(),
    }
    table = pa.Table.from_pylist(kept_rows, schema=ZTF_TRUTH_SCHEMA)
    table = table.replace_schema_metadata({ZTF_TRUTH_AUDIT_KEY: json.dumps(audit, sort_keys=True).encode("utf-8")})
    if out is not None:
        # atomic-publication: out
        with TemporaryDirectory(dir=out.parent, prefix=".ztfdur-") as scratch:
            tmp = Path(scratch) / out.name
            pq.write_table(table, tmp)
            os.link(tmp, out)
    return table, audit, diagnostics


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--s4", type=Path, required=True, help="Verified ZTF S4 EA Parquet input")
    parser.add_argument("--lc", type=Path, nargs="+", required=True, help="Verified ZTF DR24 HATS Parquet file(s)")
    parser.add_argument("--out", type=Path, required=True, help="New create-only output Parquet path")
    parser.add_argument("--workers", type=int, default=1, help="Parallel worker processes")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    s4_rows = read_s4_ea_inputs(args.s4)
    matched = extract_matched_ztf_curves(args.lc, s4_rows)
    _, audit, _ = build_ztf_eclipse_truth(s4_rows, matched, out=args.out, workers=args.workers)
    print(json.dumps(audit, indent=2, sort_keys=True))
    return 0
