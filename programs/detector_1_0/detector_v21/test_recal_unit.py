#!/usr/bin/env python3
"""Unit tests verifying Astra's 3-line pre-cluster cap, extended AMP_GRID audit, and worker unlock."""
from __future__ import annotations

import os
import sys
from pathlib import Path

import numpy as np

SCRIPT_DIR = Path(__file__).resolve().parent
for _p in (
    SCRIPT_DIR,
    Path("/opt/dr4/work/gaia-dr4-dipper/src"),
    Path("/content/repo/src"),
):
    if _p.exists() and str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import v2_1_dr4_pipeline_calibrated as pipe


def _make_val_eval(real_scores, real_det_ok, hard_scores=None, hard_det_ok=None, same_epoch=True):
    rs = np.asarray(real_scores, dtype=np.float64)
    rd = np.asarray(real_det_ok, dtype=bool)
    hs = np.asarray([] if hard_scores is None else hard_scores, dtype=np.float64)
    hd = np.asarray([] if hard_det_ok is None else hard_det_ok, dtype=bool)
    # Put all real stars in the same tile and same epoch when same_epoch=True so clustering
    # would have vetoed EVERYTHING without Astra's 3-line pre-cluster cap!
    rmeta = [
        {"source_id": 1000 + i, "tile_id": "80102", "split": "VAL_CAL", "t_peak": 2000.0 if same_epoch else 2000.0 + i * 10.0}
        for i in range(len(rs))
    ]
    hmeta = [
        {"source_id": 900000 + i, "tile_id": "80102", "split": "VAL_CAL", "t_peak": 2000.0 if same_epoch else 5000.0 + i * 10.0}
        for i in range(len(hs))
    ]
    return {
        "real_scores": rs,
        "real_det_ok": rd,
        "real_meta": rmeta,
        "hard_scores": hs,
        "hard_det_ok": hd,
        "hard_meta": hmeta,
    }


def test_cluster_crowding_cannot_drop_threshold_below_pre_cluster_cap():
    """Reproduces the exact run_02 failure mode: 2,000 clustered stars with scores 0.51..0.99."""
    acc_cfg = pipe.AcceptanceConfig()
    n_real = 10000  # target_rate=0.0005 -> max_k_real = 5
    scores = np.zeros(n_real, dtype=np.float64)
    det_ok = np.zeros(n_real, dtype=bool)
    # 2000 stars pass det cuts with scores 0.501 .. 0.999, ALL at t_peak=2000.0!
    scores[:2000] = np.linspace(0.999, 0.501, 2000)
    det_ok[:2000] = True
    val_eval = _make_val_eval(scores, det_ok, same_epoch=True)

    th, diag = pipe._select_threshold_from_val_cal_eval(
        val_eval, acc_cfg, target_rate=0.0005, min_threshold_floor=0.50
    )
    assert diag["val_cal_real_pre_cluster_at_th"] <= 5, f"Pre-cluster exceeded cap 5: {diag}"
    assert th > scores[5], f"Threshold {th} did not exceed 6th highest score {scores[5]}"
    assert th <= scores[4] + 1e-6, f"Threshold {th} unexpectedly skipped 5th score {scores[4]}"

    # Strict calibration derived from primary must satisfy th_strict >= th_primary and pre_cluster <= 2
    th_s, diag_s = pipe._select_threshold_from_val_cal_eval(
        val_eval, acc_cfg, target_rate=0.0002, min_threshold_floor=0.50, primary_cluster_threshold=th
    )
    assert th_s >= th
    assert th_s > scores[2]


def test_ties_at_boundary_strictly_obey_budget():
    """If 10 stars tie at 0.95 and max_k_real=5, pre-cluster cap MUST exclude the tied block (<= 5)."""
    acc_cfg = pipe.AcceptanceConfig()
    scores = np.zeros(10000, dtype=np.float64)
    det_ok = np.zeros(10000, dtype=bool)
    scores[:3] = [0.99, 0.98, 0.97]
    scores[3:13] = 0.95  # 10-way tie spanning index 5
    det_ok[:13] = True
    val_eval = _make_val_eval(scores, det_ok, same_epoch=False)

    th, diag = pipe._select_threshold_from_val_cal_eval(
        val_eval, acc_cfg, target_rate=0.0005, min_threshold_floor=0.50
    )
    assert diag["val_cal_real_pre_cluster_at_th"] <= 5
    assert diag["val_cal_real_pre_cluster_at_th"] == 3
    assert th > 0.95


def test_zero_budget_admits_zero_real_stars():
    """When target_rate yields max_k_real == 0, pre-cluster floor exceeds max real score."""
    acc_cfg = pipe.AcceptanceConfig()
    scores = np.array([0.99, 0.95, 0.80, 0.20, 0.10], dtype=np.float64)
    det_ok = np.array([True, True, True, False, False])
    val_eval = _make_val_eval(scores, det_ok, same_epoch=False)

    th, diag = pipe._select_threshold_from_val_cal_eval(
        val_eval, acc_cfg, target_rate=0.0005, min_threshold_floor=0.50
    )
    assert diag["val_cal_real_pre_cluster_at_th"] == 0
    assert th > 0.99


def test_worker_cap_unlock_env_var():
    if sys.platform != "win32":
        prev = os.environ.get("V21_MAX_WORKERS")
        try:
            os.environ["V21_MAX_WORKERS"] = "24"
            nw = pipe._can_use_spawn_pool(10000, min_items=512)
            assert nw == min(int(os.cpu_count() or 1), 24), f"Unexpected nw={nw}"
            os.environ["V21_MAX_WORKERS"] = "8"
            assert pipe._can_use_spawn_pool(10000, min_items=512) == min(int(os.cpu_count() or 1), 8)
        finally:
            if prev is None:
                os.environ.pop("V21_MAX_WORKERS", None)
            else:
                os.environ["V21_MAX_WORKERS"] = prev


def test_amp_grid_loss_audit_source_contains_all_amps():
    src = (SCRIPT_DIR / "v2_1_dr4_pipeline_calibrated.py").read_text(encoding="utf-8")
    assert 'for ak in ("0.4%", "0.6%", "0.8%", "1.0%"):' not in src
    assert 'for amp in AMP_GRID:\n            ak = f"{amp * 100.0:.1f}%"' in src


if __name__ == "__main__":
    test_cluster_crowding_cannot_drop_threshold_below_pre_cluster_cap()
    test_ties_at_boundary_strictly_obey_budget()
    test_zero_budget_admits_zero_real_stars()
    test_worker_cap_unlock_env_var()
    test_amp_grid_loss_audit_source_contains_all_amps()
    print("ALL_UNIT_TESTS_PASSED", flush=True)
