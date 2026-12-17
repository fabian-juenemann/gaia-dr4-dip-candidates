"""Self-contained synthetic light-curve smoke test (0 real Gaia IDs, 0 cloud credentials).

Generates 6 artificial light curves (flat star, box dip, reddened dip, brightening,
two-FoV 0.074 d alternating glitch, single-point outlier) and runs the v1 baseline
event detector from detector_v21/gaia_dipper plus verifies cat1 core imports.
"""
from __future__ import annotations

import pathlib, sys
import numpy as np

ROOT = pathlib.Path(__file__).resolve().parents[2]
for p in (str(ROOT), str(ROOT / "detector_v21")):
    if p not in sys.path:
        sys.path.insert(0, p)

from gaia_dipper.config import DetectorConfig
from gaia_dipper.detector import detect_events
from gaia_dipper.eligibility import CleanLightCurve


def make_synthetic_lc(source_id: int, kind: str, seed: int) -> CleanLightCurve:
    rng = np.random.default_rng(seed)
    # 120 Gaia-like epochs over ~1,900 days (paired 106.5 min FoV visits)
    base_t = np.sort(rng.uniform(1700.0, 3600.0, size=60))
    times = np.empty(120, dtype=float)
    times[0::2] = base_t
    times[1::2] = base_t + 0.073958  # 106.5 min
    flux = np.ones(120, dtype=float) + rng.normal(0.0, 0.004, size=120)
    bp = np.ones(120, dtype=float) + rng.normal(0.0, 0.005, size=120)
    rp = np.ones(120, dtype=float) + rng.normal(0.0, 0.005, size=120)

    if kind == "box_dip":
        m = (times >= 2500.0) & (times <= 2580.0)
        flux[m] -= 0.15; bp[m] -= 0.15; rp[m] -= 0.15
    elif kind == "reddened_dip":
        m = (times >= 2800.0) & (times <= 2890.0)
        flux[m] -= 0.18; bp[m] -= 0.28; rp[m] -= 0.10
    elif kind == "brightening":
        m = (times >= 3100.0) & (times <= 3160.0)
        flux[m] += 0.35; bp[m] += 0.25; rp[m] += 0.45
    elif kind == "two_fov_glitch":
        # Only every second (FoV 2) epoch in a window drops (classic blend/FoV artefact)
        m = (times >= 2100.0) & (times <= 2300.0) & (np.arange(120) % 2 == 1)
        flux[m] -= 0.08
    elif kind == "single_outlier":
        flux[42] -= 0.40

    scale = 10000.0
    return CleanLightCurve(
        source_id=source_id,
        times=times,
        flux=flux * scale,
        flux_err=np.full(120, 0.004 * scale, dtype=float),
        transit_id=np.arange(1, 121, dtype=np.int64),
        g_n_obs=np.full(120, 9, dtype=np.int32),
        bp_flux=bp * (scale * 0.6),
        bp_flux_err=np.full(120, 0.005 * scale * 0.6, dtype=float),
        rp_flux=rp * (scale * 0.8),
        rp_flux_err=np.full(120, 0.005 * scale * 0.8, dtype=float),
        n_raw_transits=120,
        n_used_transits=120,
        n_rejected_nonfinite=0,
        n_rejected_var_g_flag=0,
        n_rejected_noisy_flag=0,
        n_rejected_low_n_obs=0,
        n_rejected_rel_err=0,
        n_rejected_duplicate_tid=0,
        n_noisy_flag_total=0,
    )


def run_demo() -> dict[str, dict]:
    import cat1.config  # noqa: F401
    import cat1.tiers  # noqa: F401
    cfg = DetectorConfig()
    cases = [
        (100001, "flat"),
        (100002, "box_dip"),
        (100003, "reddened_dip"),
        (100004, "brightening"),
        (100005, "two_fov_glitch"),
        (100006, "single_outlier"),
    ]
    results = {}
    print(f"{'ID':>8s}  {'KIND':16s}  {'N_EV':>4s}  {'SIGN':12s}  {'TOP_SCORE':>10s}  {'PEAK_AMP':>9s}  {'N_MARKED':>8s}  {'DUR_D':>7s}")
    for i, (sid, kind) in enumerate(cases):
        lc = make_synthetic_lc(sid, kind, seed=42 + i)
        det = detect_events(lc, cfg)
        n_ev = len(det.events or [])
        top = det.events[0] if n_ev else None
        sign = str(top.sign) if top else "none"
        score = float(top.score) if top else 0.0
        amp = float(top.peak_rel_amp) if top else 0.0
        n_mk = int(top.n_marked_transits) if top else 0
        dur = float(top.duration_days) if top else 0.0
        results[kind] = {"n_events": n_ev, "sign": sign, "score": score, "amp": amp, "n_marked": n_mk, "duration_days": dur}
        print(f"{sid:8d}  {kind:16s}  {n_ev:4d}  {sign:12s}  {score:10.3f}  {amp:9.4f}  {n_mk:8d}  {dur:7.2f}")
    return results


if __name__ == "__main__":
    run_demo()
