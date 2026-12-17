"""
Frozen transit and source eligibility filtering with explicit exclusion accounting
(GOAL.md Section 3: exclusions must be reported separately from FPR/Recall).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

import numpy as np

from .config import EligibilityConfig

# Official ESA Gaia DR4 bandwise BP/RP quality bitmask (`phot_ccd_proc_flags[10]` / `[11]`)
DR4_BPRP_PHOT_CCD_BAD_BITS: tuple[int, ...] = (1, 3, 5, 6, 13)
DR4_BPRP_PHOT_CCD_BAD_MASK: int = sum(1 << b for b in DR4_BPRP_PHOT_CCD_BAD_BITS)


@dataclass
class CleanLightCurve:
    source_id: int
    times: np.ndarray
    flux: np.ndarray
    flux_err: np.ndarray
    transit_id: np.ndarray
    g_n_obs: np.ndarray
    bp_flux: np.ndarray | None
    bp_flux_err: np.ndarray | None
    rp_flux: np.ndarray | None
    rp_flux_err: np.ndarray | None
    n_raw_transits: int
    n_used_transits: int
    n_rejected_nonfinite: int
    n_rejected_var_g_flag: int
    n_rejected_noisy_flag: int
    n_rejected_low_n_obs: int
    n_rejected_rel_err: int
    n_rejected_duplicate_tid: int
    n_noisy_flag_total: int


@dataclass
class EligibilityResult:
    source_id: int
    eligible: bool
    exclusion_reason: str | None
    clean_lc: CleanLightCurve | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": int(self.source_id),
            "eligible": bool(self.eligible),
            "exclusion_reason": self.exclusion_reason,
            "n_raw_transits": self.clean_lc.n_raw_transits if self.clean_lc else 0,
            "n_used_transits": self.clean_lc.n_used_transits if self.clean_lc else 0,
        }


def _try_float(val: Any) -> float | None:
    if val is None or val is np.ma.masked:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if np.isfinite(f) else None


def _has_nested_container(arr_obj: np.ndarray) -> bool:
    """Return True if an object ndarray contains nested sequence/container elements (ragged cell)."""
    if arr_obj.dtype != object:
        return False
    return any(
        isinstance(x, (list, tuple, dict, set, frozenset, np.ndarray)) or np.ma.isMaskedArray(x)
        for x in arr_obj.tolist()
    )


def _to_1d_float(arr: Any, n: int) -> np.ndarray | None:
    if arr is None:
        return None
    if np.ma.isMaskedArray(arr):
        if getattr(arr, "ndim", 1) != 1:
            return None
        try:
            a = np.asarray(np.ma.filled(arr.astype(np.float64), np.nan), dtype=np.float64).ravel()
        except (ValueError, TypeError):
            return None
    else:
        try:
            raw_arr = np.asarray(arr)
        except (ValueError, TypeError):
            return None
        if raw_arr.ndim != 1 or _has_nested_container(raw_arr):
            return None
        raw = raw_arr.ravel()
        if len(raw) != n:
            return None
        if raw.dtype == object:
            a = np.array(
                [float("nan") if _try_float(x) is None else float(x) for x in raw.tolist()],
                dtype=np.float64,
            )
        else:
            try:
                a = raw.astype(np.float64)
            except (ValueError, TypeError):
                return None
    if len(a) != n:
        return None
    return a


def _to_1d_int(arr: Any, n: int, fill_value: int = -1) -> np.ndarray | None:
    if arr is None:
        return None
    if np.ma.isMaskedArray(arr):
        if getattr(arr, "ndim", 1) != 1:
            return None
        try:
            a = np.asarray(np.ma.filled(arr, fill_value), dtype=np.int64).ravel()
        except (ValueError, TypeError):
            return None
        return a if len(a) == n else None
    try:
        raw_arr = np.asarray(arr)
    except (ValueError, TypeError):
        return None
    if raw_arr.ndim != 1 or _has_nested_container(raw_arr):
        return None
    raw = raw_arr.ravel()
    if len(raw) != n:
        return None
    if np.issubdtype(raw.dtype, np.integer):
        return raw.astype(np.int64)
    out = np.full(n, fill_value, dtype=np.int64)
    for i, x in enumerate(raw.tolist()):
        if x is None or (isinstance(x, (float, np.floating)) and not np.isfinite(x)):
            continue
        try:
            out[i] = int(x)
        except (TypeError, ValueError):
            continue
    return out


def _is_scalar_missing(val: Any) -> bool:
    if val is None or val is np.ma.masked:
        return True
    if type(val).__name__ in ("NAType", "NaTType"):
        return True
    if isinstance(val, (float, np.floating)) and not np.isfinite(float(val)):
        return True
    return False


def _parse_bool_scalar(x: Any) -> bool:
    if _is_scalar_missing(x):
        return False
    if isinstance(x, (bool, np.bool_)):
        return bool(x)
    if isinstance(x, (float, np.floating)):
        return bool(np.isfinite(x) and x != 0.0)
    if isinstance(x, (int, np.integer)):
        return bool(x != 0)
    if isinstance(x, (bytes, bytearray)):
        x = x.decode("utf-8", errors="ignore")
    if isinstance(x, str):
        return x.strip().lower() in ("true", "t", "1", "yes", "y")
    return bool(x)


def _to_1d_bool_strict(arr: Any, n: int) -> np.ndarray | None:
    """Convert a present 1D boolean array of exact length `n`; return None if malformed or length != `n`."""
    if isinstance(arr, (str, bytes, bytearray, bool, np.bool_, int, np.integer, float, np.floating)):
        return None
    if np.ma.isMaskedArray(arr):
        if getattr(arr, "ndim", 1) != 1:
            return None
        data = np.asarray(arr.data).ravel()
        mask = np.broadcast_to(np.ma.getmaskarray(arr), arr.shape).ravel()
        if len(data) != n:
            return None
        if data.dtype == np.bool_:
            return np.where(mask, False, data).astype(bool)
        return np.array(
            [False if bool(m) else _parse_bool_scalar(x) for x, m in zip(data, mask)],
            dtype=bool,
        )
    try:
        a = np.asarray(arr)
    except (ValueError, TypeError):
        return None
    if a.ndim != 1 or len(a) != n or _has_nested_container(a):
        return None
    if a.dtype == np.bool_:
        return a.astype(bool)
    if np.issubdtype(a.dtype, np.integer):
        return (a != 0).astype(bool)
    if np.issubdtype(a.dtype, np.floating):
        return (np.isfinite(a) & (a != 0.0)).astype(bool)
    return np.array([_parse_bool_scalar(x) for x in a.tolist()], dtype=bool)


def _to_1d_bool(arr: Any, n: int) -> np.ndarray:
    if arr is None:
        return np.zeros(n, dtype=bool)
    parsed = _to_1d_bool_strict(arr, n)
    return np.zeros(n, dtype=bool) if parsed is None else parsed


def _try_int_flag(val: Any) -> int | None:
    if val is None or val is np.ma.masked:
        return None
    if isinstance(val, (bool, np.bool_)):
        return int(val)
    if isinstance(val, (int, np.integer)):
        return int(val)
    if isinstance(val, (float, np.floating)):
        if not np.isfinite(val):
            return None
        return int(val)
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _unpack_flag_matrix_rows(raw_flags: Any, n_raw: int, flat_width: int) -> list[list[int | None]] | None:
    """
    Normalize a DR4 per-transit flag matrix supporting BOTH:
      - 2D / nested sequence of length `n_raw` (each entry is a per-transit sequence of flags), AND
      - Flattened 1D VOTable array of length `n_raw * flat_width` (chunked into `n_raw` rows of `flat_width`).
    """
    if raw_flags is None or raw_flags is np.ma.masked:
        return None
    try:
        seq = list(raw_flags)
    except TypeError:
        return None
    if len(seq) == n_raw:
        # Verify whether entries are per-transit sequences (2D) rather than scalars
        first_non_none = next((e for e in seq if e is not None and e is not np.ma.masked), None)
        if first_non_none is None:
            return None
        if isinstance(first_non_none, (list, tuple, np.ndarray)) or np.ma.isMaskedArray(first_non_none):
            rows_2d: list[list[int | None]] = []
            for entry in seq:
                if entry is None or entry is np.ma.masked:
                    rows_2d.append([])
                else:
                    try:
                        rows_2d.append([_try_int_flag(v) for v in list(entry)])
                    except TypeError:
                        rows_2d.append([])
            return rows_2d
    if flat_width > 0 and len(seq) == n_raw * flat_width:
        # Flattened 1D VOTable array -> chunk cleanly into (n_raw, flat_width)
        return [
            [_try_int_flag(v) for v in seq[i * flat_width : (i + 1) * flat_width]]
            for i in range(n_raw)
        ]
    return None


def _is_flag_field_present(val: Any) -> bool:
    """Return True when an optional DR4 flag field is explicitly supplied (not None/masked/scalar NaN)."""
    if val is None or val is np.ma.masked:
        return False
    if isinstance(val, (float, np.floating)) and not np.isfinite(val):
        return False
    return True


def compute_dr4_bprp_band_masks(row: dict[str, Any], n_raw: int) -> tuple[np.ndarray, np.ndarray]:
    """
    Optional bandwise ESA Gaia DR4 BP/RP quality bitmasking (zero effect on DR3 rows):
      - Mask BP when `phot_ccd_proc_flags[10]` has any bit in {1, 3, 5, 6, 13} set
        OR `xp_ccd_info_flags[0] != 0`.
      - Mask RP when `phot_ccd_proc_flags[11]` has any bit in {1, 3, 5, 6, 13} set
        OR `xp_ccd_info_flags[1] != 0`.
      - Fail-closed on corrupted/unreadable/truncated DR4 flag arrays: if `phot_ccd_proc_flags`
        or `xp_ccd_info_flags` is present but cannot be unpacked cleanly, mark affected BP/RP
        band(s) unavailable (`True` -> NaN) rather than assuming clean!
    Supports both 2D `(n_raw, 12)`/`(n_raw, 2)` and flat 1D `(12*n_raw,)`/`(2*n_raw,)` VOTable arrays.
    NEVER touches G-band transit eligibility (a clean G dip is never dropped for bad BP/RP).
    """
    bp_bad = np.zeros(n_raw, dtype=bool)
    rp_bad = np.zeros(n_raw, dtype=bool)
    if n_raw <= 0:
        return bp_bad, rp_bad

    raw_phot = row.get("phot_ccd_proc_flags")
    if _is_flag_field_present(raw_phot):
        phot_rows = _unpack_flag_matrix_rows(raw_phot, n_raw, flat_width=12)
        if phot_rows is None:
            bp_bad[:] = True
            rp_bad[:] = True
        else:
            for i, vals in enumerate(phot_rows):
                if len(vals) <= 10 or vals[10] is None or (vals[10] & DR4_BPRP_PHOT_CCD_BAD_MASK) != 0:
                    bp_bad[i] = True
                if len(vals) <= 11 or vals[11] is None or (vals[11] & DR4_BPRP_PHOT_CCD_BAD_MASK) != 0:
                    rp_bad[i] = True

    raw_xp = row.get("xp_ccd_info_flags")
    if _is_flag_field_present(raw_xp):
        xp_rows = _unpack_flag_matrix_rows(raw_xp, n_raw, flat_width=2)
        if xp_rows is None:
            bp_bad[:] = True
            rp_bad[:] = True
        else:
            for i, vals in enumerate(xp_rows):
                if len(vals) < 1 or vals[0] is None or vals[0] != 0:
                    bp_bad[i] = True
                if len(vals) < 2 or vals[1] is None or vals[1] != 0:
                    rp_bad[i] = True

    return bp_bad, rp_bad


def filter_and_check_eligibility(
    row: dict[str, Any],
    cfg: EligibilityConfig = EligibilityConfig(),
) -> EligibilityResult:
    """
    Clean a single Gaia epoch_photometry row and evaluate frozen eligibility criteria.
    Returns explicit exclusion_reason if ineligible.
    """
    source_id = int(row["source_id"])

    # Optional magnitude range gate
    g_mag = _try_float(row.get("phot_g_mean_mag"))
    if g_mag is not None:
        if cfg.min_g_mag is not None and g_mag < cfg.min_g_mag:
            return EligibilityResult(source_id, False, "mag_too_bright", None)
        if cfg.max_g_mag is not None and g_mag > cfg.max_g_mag:
            return EligibilityResult(source_id, False, "mag_too_faint", None)

    raw_t = row.get("g_transit_time")
    raw_f = row.get("g_transit_flux")
    raw_e = row.get("g_transit_flux_error")
    if raw_t is None or raw_f is None or raw_e is None:
        return EligibilityResult(source_id, False, "missing_g_arrays", None)

    if np.ma.isMaskedArray(raw_t):
        if getattr(raw_t, "ndim", 1) != 1:
            return EligibilityResult(source_id, False, "empty_or_mismatched_arrays", None)
        n_raw = len(raw_t.ravel())
    else:
        try:
            raw_t_arr = np.asarray(raw_t)
        except (ValueError, TypeError):
            return EligibilityResult(source_id, False, "empty_or_mismatched_arrays", None)
        if raw_t_arr.ndim != 1 or _has_nested_container(raw_t_arr):
            return EligibilityResult(source_id, False, "empty_or_mismatched_arrays", None)
        n_raw = len(raw_t_arr.ravel())
    times = _to_1d_float(raw_t, n_raw)
    flux = _to_1d_float(raw_f, n_raw)
    ferr = _to_1d_float(raw_e, n_raw)
    if n_raw == 0 or times is None or flux is None or ferr is None:
        return EligibilityResult(source_id, False, "empty_or_mismatched_arrays", None)

    tid = _to_1d_int(row.get("transit_id"), n_raw, fill_value=-1)
    if tid is None:
        return EligibilityResult(source_id, False, "missing_or_malformed_transit_id", None)

    g_n_obs = _to_1d_int(row.get("g_transit_n_obs"), n_raw, fill_value=0)
    if g_n_obs is None:
        return EligibilityResult(source_id, False, "missing_or_malformed_n_obs", None)

    raw_vgr = row.get("variability_flag_g_reject")
    if _is_scalar_missing(raw_vgr):
        var_g_rej = np.zeros(n_raw, dtype=bool)
    else:
        var_g_rej_parsed = _to_1d_bool_strict(raw_vgr, n_raw)
        if var_g_rej_parsed is None:
            return EligibilityResult(source_id, False, "malformed_var_g_reject_array", None)
        var_g_rej = var_g_rej_parsed
    noisy_flag = _to_1d_bool(row.get("photometry_flag_noisy_data"), n_raw)
    bp_f = _to_1d_float(row.get("bp_flux"), n_raw)
    bp_e = _to_1d_float(row.get("bp_flux_error"), n_raw)
    rp_f = _to_1d_float(row.get("rp_flux"), n_raw)
    rp_e = _to_1d_float(row.get("rp_flux_error"), n_raw)
    var_bp_rej = _to_1d_bool(row.get("variability_flag_bp_reject"), n_raw)
    var_rp_rej = _to_1d_bool(row.get("variability_flag_rp_reject"), n_raw)
    dr4_bp_bad, dr4_rp_bad = compute_dr4_bprp_band_masks(row, n_raw)
    if bp_f is not None:
        bp_f = np.where(var_bp_rej | dr4_bp_bad, np.nan, bp_f)
    if bp_e is not None:
        bp_e = np.where(np.isfinite(bp_e) & (bp_e >= 0.0) & (~dr4_bp_bad), bp_e, np.nan)
    if rp_f is not None:
        rp_f = np.where(var_rp_rej | dr4_rp_bad, np.nan, rp_f)
    if rp_e is not None:
        rp_e = np.where(np.isfinite(rp_e) & (rp_e >= 0.0) & (~dr4_rp_bad), rp_e, np.nan)

    # Sequential transit-level masks so counts are transparent
    finite_mask = (
        np.isfinite(times)
        & np.isfinite(flux)
        & np.isfinite(ferr)
        & (flux >= cfg.min_positive_flux)
        & (ferr > 0.0)
        & (tid >= 0)
    )
    n_rej_nonfinite = int(np.sum(~finite_mask))

    mask = finite_mask.copy()
    if cfg.reject_variability_g_flag:
        rej = mask & var_g_rej
        n_rej_var_g = int(np.sum(rej))
        mask &= ~var_g_rej
    else:
        n_rej_var_g = 0

    if cfg.reject_photometry_noisy_flag:
        rej = mask & noisy_flag
        n_rej_noisy = int(np.sum(rej))
        mask &= ~noisy_flag
    else:
        n_rej_noisy = 0

    low_nobs = mask & (g_n_obs < cfg.min_g_transit_n_obs)
    n_rej_low_nobs = int(np.sum(low_nobs))
    mask &= g_n_obs >= cfg.min_g_transit_n_obs

    rel_err_bad = mask & ((ferr / np.maximum(flux, 1e-12)) > cfg.max_rel_flux_err)
    n_rej_rel_err = int(np.sum(rel_err_bad))
    mask &= ~rel_err_bad

    idx = np.where(mask)[0]
    if len(idx) == 0:
        return EligibilityResult(source_id, False, "no_valid_transits_after_flags", None)

    # Sort chronologically and deduplicate transit_id (keep first finite occurrence)
    order = idx[np.argsort(times[idx], kind="mergesort")]
    seen_tids: set[int] = set()
    kept_list: list[int] = []
    n_dup_tid = 0
    for k in order:
        t_val = int(tid[k])
        if t_val in seen_tids:
            n_dup_tid += 1
            continue
        seen_tids.add(t_val)
        kept_list.append(int(k))
    kept = np.array(kept_list, dtype=np.int64)

    clean = CleanLightCurve(
        source_id=source_id,
        times=times[kept],
        flux=flux[kept],
        flux_err=ferr[kept],
        transit_id=tid[kept],
        g_n_obs=g_n_obs[kept],
        bp_flux=bp_f[kept] if bp_f is not None else None,
        bp_flux_err=bp_e[kept] if bp_e is not None else None,
        rp_flux=rp_f[kept] if rp_f is not None else None,
        rp_flux_err=rp_e[kept] if rp_e is not None else None,
        n_raw_transits=n_raw,
        n_used_transits=int(len(kept)),
        n_rejected_nonfinite=n_rej_nonfinite,
        n_rejected_var_g_flag=n_rej_var_g,
        n_rejected_noisy_flag=n_rej_noisy,
        n_rejected_low_n_obs=n_rej_low_nobs,
        n_rejected_rel_err=n_rej_rel_err,
        n_rejected_duplicate_tid=n_dup_tid,
        n_noisy_flag_total=int(np.sum(noisy_flag)),
    )

    if clean.n_used_transits < cfg.min_valid_g_transits:
        return EligibilityResult(source_id, False, "too_few_valid_transits", clean)

    if len(np.unique(clean.transit_id)) < cfg.min_distinct_transit_ids:
        return EligibilityResult(source_id, False, "too_few_distinct_transit_ids", clean)

    baseline_days = float(clean.times[-1] - clean.times[0])
    if baseline_days < cfg.min_time_baseline_days:
        return EligibilityResult(source_id, False, "time_baseline_too_short", clean)

    return EligibilityResult(source_id, True, None, clean)
