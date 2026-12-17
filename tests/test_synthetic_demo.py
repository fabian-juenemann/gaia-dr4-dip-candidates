"""Smoke test verifying the synthetic demo runs offline with zero real Gaia IDs."""
from examples.synthetic_demo.run_demo import run_demo


def test_synthetic_demo_detects_real_dips():
    res = run_demo()
    assert res["flat"]["n_events"] == 0
    assert res["single_outlier"]["n_events"] == 0
    assert res["box_dip"]["n_events"] >= 1 and res["box_dip"]["sign"] == "dip"
    assert res["reddened_dip"]["n_events"] >= 1 and res["reddened_dip"]["sign"] == "dip"
    assert res["brightening"]["n_events"] >= 1 and res["brightening"]["sign"] == "brightening"
