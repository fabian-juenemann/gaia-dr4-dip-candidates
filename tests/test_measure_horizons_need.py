"""Offline tests for tools/measure_horizons_need.py."""

import json

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tools import measure_horizons_need as mhn


def _write_parquet(path, data, schema=None):
    table = pa.table(data, schema=schema)
    pq.write_table(table, path)


def test_sso_coverage_gap_detection_and_fail_closed():
    # Two dense blocks separated by a 0.50 d gap (> 0.25 TDB d) and a 0.20 d step (<= 0.25 TDB d).
    epochs = np.array([2000.0, 2000.20, 2000.70, 2000.80], dtype=np.float64)
    cov = mhn.measure_sso_coverage_from_arrays([epochs])
    assert cov["total_rows"] == 4
    assert cov["n_unique_epochs"] == 4
    assert cov["min_epoch_tcb_j2010"] == 2000.0
    assert cov["max_epoch_tcb_j2010"] == 2000.80
    assert cov["n_gaps_over_limit"] == 1
    assert cov["gaps"][0]["left_tcb"] == 2000.20
    assert cov["gaps"][0]["right_tcb"] == 2000.70

    assert mhn.classify_epoch_coverage(1999.9, cov) == "OUTSIDE_BEFORE"
    assert mhn.classify_epoch_coverage(2000.1, cov) == "INSIDE_SPAN_COVERED"
    assert mhn.classify_epoch_coverage(2000.4, cov) == "INSIDE_SPAN_IN_GAP_GT_0.25D"
    assert mhn.classify_epoch_coverage(2000.9, cov) == "OUTSIDE_AFTER"
    assert mhn.classify_epoch_coverage(None, cov) == "MISSING_EPOCH"
    assert mhn.classify_epoch_coverage(float("nan"), cov) == "MISSING_EPOCH"

    with pytest.raises(ValueError, match="Nonfinite"):
        mhn.measure_sso_coverage_from_arrays([np.array([2000.0, np.nan])])
    with pytest.raises(ValueError, match="empty"):
        mhn.measure_sso_coverage_from_arrays([])


def test_beta_bands_and_invalid_coords_fail_closed():
    # RA=0 deg: beta = dec (exact along the vernal equinox meridian).
    assert mhn.beta_band(abs(mhn.ecliptic_latitude_deg(0.0, 2.0))) == "0-5"
    assert mhn.beta_band(abs(mhn.ecliptic_latitude_deg(0.0, -7.5))) == "5-10"
    assert mhn.beta_band(abs(mhn.ecliptic_latitude_deg(0.0, 15.0))) == "10-20"
    assert mhn.beta_band(abs(mhn.ecliptic_latitude_deg(0.0, -25.0))) == "20-30"
    assert mhn.beta_band(abs(mhn.ecliptic_latitude_deg(0.0, 45.0))) == ">30"
    assert mhn.beta_band(None) == "MISSING_COORD"

    with pytest.raises(ValueError, match="Invalid ICRS"):
        mhn.ecliptic_latitude_deg(360.0, 0.0)
    with pytest.raises(ValueError, match="Invalid ICRS"):
        mhn.ecliptic_latitude_deg(10.0, -91.0)


def test_cli_end_to_end_denominators_and_no_id_leak(tmp_path):
    cov = mhn.measure_sso_coverage_from_arrays([np.array([2000.0, 2000.2, 2001.0, 2001.2], dtype=np.float64)])
    cov_path = tmp_path / "cov.json"
    cov_path.write_text(json.dumps(cov), encoding="utf-8")

    # 6 synthetic sources covering all 5 |beta| bands and all coverage states (1 absent from all57k).
    sids = [100001, 100002, 100003, 100004, 100005, 100006]
    runlist_path = tmp_path / "runlist.parquet"
    _write_parquet(
        runlist_path,
        {
            "source_id": pa.array(sids, type=pa.int64()),
            "in_fixed": [True, True, False, False, False, True],
            "in_v21": [False, True, True, True, True, False],
            "in_v1_delta": [False, False, False, False, True, False],
            "ra": [0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            "dec": [2.0, 7.0, 15.0, 25.0, 45.0, 60.0],
            "esa_ra": [0.0, 0.0, None, None, None, 0.0],
            "esa_dec": [2.0, 7.0, None, None, None, 60.0],
        },
    )
    all57k_path = tmp_path / "all57k.parquet"
    _write_parquet(
        all57k_path,
        {
            "source_id": pa.array(sids[:5], type=pa.int64()),
            "event_id": ["e1", "e2", "e3", "e4", "e5"],
            "t_start_gaia": [2000.1, 2000.5, 1999.5, 2001.5, None],
            "t_peak_gaia": [2000.1, 2000.5, 1999.5, 2001.5, None],
            "t_end_gaia": [2000.1, 2000.5, 1999.5, 2001.5, None],
            "ra": [0.0, 0.0, 0.0, 0.0, 0.0],
            "dec": [2.0, 7.0, 15.0, 25.0, 45.0],
        },
    )
    marked_path = tmp_path / "marked.parquet"
    _write_parquet(
        marked_path,
        {
            "source_id": pa.array([100001, 100002], type=pa.int64()),
            "transit_id": pa.array([900001, 900002], type=pa.int64()),
            "g_time": [2000.1, 2000.5],
            "ra": [0.0, None],
            "dec": [2.0, None],
            "position_reason": [None, "Cannot propagate without pmra, pmdec."],
        },
    )
    moving_path = tmp_path / "moving.parquet"
    _write_parquet(
        moving_path,
        {
            "source_id": pa.array([100001, 100002], type=pa.int64()),
            "transit_id": pa.array([900001, 900002], type=pa.int64()),
            "test": ["NOT_TESTABLE", "NOT_TESTABLE"],
            "reason": [
                "SSO_CONTROL_NOT_ACCEPTED; Gaia trajectory coverage gap: No frozen Horizons answer.",
                "SSO_CONTROL_NOT_ACCEPTED; MISSING_MARKED_DIRECTION_OR_TIME",
            ],
            "sso_transit_match": [False, False],
        },
    )
    tests_path = tmp_path / "tests.parquet"
    _write_parquet(
        tests_path,
        {
            "source_id": pa.array([100001, 100002, 100006], type=pa.int64()),
            "test_name": ["moving_object", "moving_object", "moving_object"],
            "result": ["NOT_TESTABLE", "NOT_TESTABLE", "NOT_TESTABLE"],
            "reason": [
                "Too few scans could be tested to decide. SSO_CONTROL_NOT_ACCEPTED; Gaia trajectory coverage gap: No frozen Horizons answer.",
                "Too few scans could be tested to decide. SSO_CONTROL_NOT_ACCEPTED; MISSING_MARKED_DIRECTION_OR_TIME",
                "No valid transits were marked.",
            ],
        },
    )
    esa_src_path = tmp_path / "esa_src.parquet"
    _write_parquet(
        esa_src_path,
        {
            "source_id": pa.array([100001, 100002, 100006], type=pa.int64()),
            "ra": [0.0, 0.0, 0.0],
            "dec": [2.0, 7.0, 60.0],
        },
    )
    out_path = tmp_path / "result.json"

    rc = mhn.main([
        "--runlist", str(runlist_path),
        "--all57k", str(all57k_path),
        "--sso-coverage-json", str(cov_path),
        "--rehearsal-marked", str(marked_path),
        "--rehearsal-moving", str(moving_path),
        "--rehearsal-tests", str(tests_path),
        "--rehearsal-esa-source", str(esa_src_path),
        "--out", str(out_path),
    ])
    assert rc == 0
    raw = out_path.read_text(encoding="utf-8")
    for sid in sids:
        assert str(sid) not in raw
    assert "900001" not in raw and "900002" not in raw

    res = json.loads(raw)
    rs = res["release_scope"]
    assert rs["n_unique_sources"] == 6
    assert rs["n_event_slots_total"] == 6
    assert rs["n_sources_absent_from_all57k"] == 1
    assert rs["peak_epoch_coverage"] == {
        "INSIDE_SPAN_COVERED": 1,
        "INSIDE_SPAN_IN_GAP_GT_0.25D": 1,
        "OUTSIDE_BEFORE": 1,
        "OUTSIDE_AFTER": 1,
        "MISSING_EPOCH": 2,
    }
    assert sum(row["count"] for row in rs["cross_table"]) == 6
    assert sum(rs["event_beta_bands"].values()) == 6

    reh = res["rehearsal2c"]
    assert reh["transits"]["n_marked_transits"] == 2
    assert sum(row["count"] for row in reh["transits"]["cross_table"]) == 2
    assert reh["sources"]["n_sources"] == 3
    assert sum(row["count"] for row in reh["sources"]["cross_table"]) == 3


def test_load_runlist_rejects_conflicting_duplicate_flags(tmp_path):
    bad_path = tmp_path / "bad_runlist.parquet"
    _write_parquet(
        bad_path,
        {
            "source_id": pa.array([100001, 100001], type=pa.int64()),
            "in_fixed": [True, False],
            "in_v21": [True, True],
            "in_v1_delta": [False, False],
            "ra": [0.0, 0.0],
            "dec": [0.0, 0.0],
            "esa_ra": [None, None],
            "esa_dec": [None, None],
        },
    )
    with pytest.raises(ValueError, match="conflicting cohort flags"):
        mhn.load_runlist(bad_path)
