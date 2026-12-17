"""Numerical and schema checks with only synthetic blinded inputs."""

import json
import math
import re

import pytest

from cat1 import config, facts


def crossing(i, time, *, fov=1, angle=0.0, g=100.0, g_error=1.0, bp=100.0, bp_error=2.0,
             rp=100.0, rp_error=3.0, marked=False, valid=True):
    return dict(transit_index=i, time_tcb=time, fov=fov, scan_angle_deg=angle, g_flux=g,
                g_flux_error=g_error, bp_flux=bp, bp_flux_error=bp_error, rp_flux=rp, rp_flux_error=rp_error,
                valid_g=valid, marked=marked, transit_acq_flags=None, transit_proc_flags=0,
                phot_ccd_proc_flags_any=128)


def context(neighbours=(), clusters=(), reasons=None):
    return dict(neighbours=list(neighbours) if neighbours is not None else None, time_cluster=list(clusters),
                missing_reasons=reasons or {}, g_mag=None, bp_rp=None, n_valid=999)


def test_weighted_depth_and_guarded_baseline():
    rows = [crossing(i, i + 10., g=g, angle=90.)
            for i, g in enumerate((98., 99., 100., 101., 102.))]
    rows += [crossing(5, 0., g=80., bp=90., rp=None, marked=True),
             crossing(6, 0.074, fov=2, angle=180., g=90., g_error=2., bp=80., rp=None, marked=True),
             crossing(7, 0.5, g=70., bp=10.),  # excluded by the 0.5 d guard
             crossing(8, 20., g=0., marked=True), crossing(9, 21., valid=False, marked=True)]
    meta = context([dict(delta_g=2.), dict(delta_g=3.5)],
                   [dict(transit_index=6, n_candidates=3), dict(transit_index=5, n_candidates=0)])
    data = facts.compute_facts(rows[::-1], meta)
    facts.validate_facts(data)
    assert data == facts.compute_facts(rows, meta)
    assert data["n_valid"] == 8 and data["n_distinct_scans"] == 1
    assert data["g_baseline_scatter"] == 0.014826
    g1, g2 = config.MAD_SCALE / 100, 0.02
    expected_depth = (0.2 / g1**2 + 0.1 / g2**2) / (1 / g1**2 + 1 / g2**2)
    scan, = data["scans"]
    expected_significance = expected_depth * math.sqrt(1 / g1**2 + 1 / g2**2)
    assert scan["g_depth"] == float(f"{expected_depth:.8g}")
    assert scan["g_significance"] == float(f"{expected_significance:.8g}")
    assert scan["bp_depth"] == 0.15 and scan["bp_significance"] == pytest.approx(0.15 * math.sqrt(2) / 0.02)
    assert scan["bp_to_g_depth"] == 1.0
    assert scan["rp_depth"] is scan["rp_significance"] is scan["rp_to_g_depth"] is None
    assert set(scan["missing_reasons"].values()) == {facts.NO_BAND}
    assert [row["fov"] for row in scan["transits"]] == [1, 2]
    assert [row["time_tcb"] for row in scan["transits"]] == [0., 0.074]
    assert [row["phot_ccd_proc_flags_any"] for row in scan["transits"]] == [128, 128]
    assert scan["transits"][0]["missing_reasons"] == {"transit_acq_flags": facts.NO_VALUE}
    assert data["other_fov_drop_fraction"] == 1.0
    assert data["scan_angle_concentration_excess"] == 0.75
    assert data["neighbour_flux_ratio"] == pytest.approx(10**(-0.8), rel=1e-8)
    assert data["time_cluster"] == [dict(transit_index=5, n_candidates=0, missing_reasons={}),
                                    dict(transit_index=6, n_candidates=3, missing_reasons={})]
    assert data["units"]["time_tcb"] == "d, BJD(TCB) - 2455197.5"
    assert not re.search(r"pass|fail|artefact|real|likely|suspicious", json.dumps(data), re.I)


def test_rotation_anchor_and_other_fov_denominator():
    rows = [crossing(i, i + 10.) for i in range(5)]
    rows += [crossing(5, 1000., g=80., marked=True),
             crossing(6, 1000.08, fov=2, g=100., marked=True),  # mark alone is not a measured drop
             crossing(7, 1000.25, angle=180., g=90., marked=True),
             crossing(8, 1010., g=80., marked=True),
             crossing(9, 1010.074, fov=2, g=98.),  # exactly the c1 published-error threshold
             crossing(10, 1020., g=80., marked=True)]  # unobserved rotation excluded
    result = facts.compute_facts(rows, context())
    assert [[r["transit_index"] for r in scan["transits"]] for scan in result["scans"]] == [[5, 6], [7], [8], [10]]
    # Only rotation 3 sees a drop in the opposite FoV. The dim reference
    # crossing in rotation 1 cannot count as its own opposite-FoV evidence.
    assert result["other_fov_drop_fraction"] == pytest.approx(1 / 3)
    rows[6]["g_flux"] = 98.
    assert facts.compute_facts(rows, context())["other_fov_drop_fraction"] == 1.0


@pytest.mark.parametrize("first_g, first_error, second_g, second_error, expected", [
    (80., 1., 100., 1., 0.0),  # FoV 1 dims, marked FoV 2 partner is normal
    (100., 1., 80., 1., 0.0),  # mirror case: FoV 2 dims, marked FoV 1 partner is normal
    (80., 1., 80., 1., 1.0),   # both FoVs of the rotation drop
    (80., 20., 96., 1., 0.0), # deeper FoV 1 drop is only 1 sigma
    (96., 1., 80., 20., 0.0), # deeper FoV 2 drop is only 1 sigma
])
def test_two_marked_fovs_are_symmetric(first_g, first_error, second_g, second_error, expected):
    rows = [crossing(i, i + 10.) for i in range(5)]
    rows += [crossing(5, 1000., g=first_g, g_error=first_error, marked=True),
             crossing(6, 1000.074, fov=2, g=second_g, g_error=second_error, marked=True)]
    assert facts.compute_facts(rows, context())["other_fov_drop_fraction"] == expected


def test_missing_baseline_angles_colour_neighbours_and_counts():
    baseline = [crossing(i, i + 10., rp=None, angle=None) for i in range(5)]
    rows = baseline + [crossing(5, 20., rp=80., bp_error=None, marked=True, fov=None, angle=None)]
    data = facts.compute_facts(rows, context([dict(delta_g=None)]))
    scan, = data["scans"]
    assert scan["g_depth"] == scan["g_significance"] == 0.0
    assert scan["missing_reasons"] == {
        "bp_depth": facts.NO_BAND, "bp_significance": facts.NO_BAND, "bp_to_g_depth": facts.ZERO_G_DEPTH,
        "rp_depth": facts.NO_BASELINE, "rp_significance": facts.NO_BASELINE, "rp_to_g_depth": facts.NO_BASELINE,
    }
    assert data["missing_reasons"] == dict(scan_angle_concentration_excess=facts.NO_ANGLE,
                                           other_fov_drop_fraction=facts.NO_OPPOSITE_FOV,
                                           neighbour_flux_ratio=facts.NO_MAGNITUDE)
    assert data["time_cluster"] == [dict(transit_index=5, n_candidates=None,
                                        missing_reasons={"n_candidates": facts.NO_COUNTS})]
    incomplete = facts.compute_facts(rows[1:], context([], reasons={"neighbours": "Some positions missing."}))
    assert incomplete["missing_reasons"]["g_baseline_scatter"] == facts.NO_BASELINE
    assert incomplete["missing_reasons"]["neighbour_flux_ratio"] == facts.NO_NEIGHBOURS
    no_marks = facts.compute_facts(baseline, context())
    assert no_marks["scans"] == no_marks["time_cluster"] == []
    assert no_marks["neighbour_flux_ratio"] == 0.0
    assert set(no_marks["missing_reasons"].values()) == {facts.NO_MARKS}


def test_public_inputs_only_and_fixed_rounding():
    rows = [crossing(i, float(i + 10)) for i in range(5)]
    rows.append(crossing(5, 1234.123456789, angle=13.123456789, g=73.1545145145, marked=True))
    data = facts.compute_facts(rows, context())
    result = facts.compute_facts([dict(row, source_id=6123456789012345678, transit_id=7234567890123456789,
                                       item_type="hidden", test_result="hidden") for row in rows],
                                 context() | {"label": "hidden", "n_valid": 0})
    assert result == data
    scan, = result["scans"]
    record, = scan["transits"]
    assert record["time_tcb"] == 1234.1235 and record["scan_angle_deg"] == 13.123457
    assert scan["g_depth"] == 0.26845485
    facts.validate_facts(data)


@pytest.mark.parametrize("center, flux, error, expected_depth", [
    (1e-300, 1e300, 1e-300, None),  # relative depth overflows
    (100., 50., 1e-308, 0.5),  # depth is finite but depth / sigma overflows
])
def test_scan_depth_and_significance_numeric_range(center, flux, error, expected_depth):
    rows = [crossing(i, i + 10., g=center) for i in range(5)]
    rows.append(crossing(5, 20., g=flux, g_error=error, marked=True))
    data = facts.compute_facts(rows, context())
    scan, = data["scans"]
    assert scan["g_depth"] == expected_depth
    assert scan["g_significance"] is None
    assert scan["missing_reasons"]["g_significance"] == facts.NUMERIC_RANGE
    if expected_depth is None:
        assert scan["missing_reasons"]["g_depth"] == facts.NUMERIC_RANGE
    else:
        assert "g_depth" not in scan["missing_reasons"]
    facts.validate_facts(json.loads(json.dumps(data, allow_nan=False)))


def test_band_ratio_numeric_range():
    rows = [crossing(i, i + 10., g=1., bp=1.) for i in range(5)]
    rows.append(crossing(5, 20., g=math.nextafter(1., 0.), bp=1e308, marked=True))
    data = facts.compute_facts(rows, context())
    scan, = data["scans"]
    assert scan["g_depth"] > 0 and math.isfinite(scan["bp_depth"])
    assert scan["bp_to_g_depth"] is None
    assert scan["missing_reasons"]["bp_to_g_depth"] == facts.NUMERIC_RANGE
    facts.validate_facts(json.loads(json.dumps(data, allow_nan=False)))


def test_neighbour_flux_ratio_numeric_range():
    data = facts.compute_facts([], context([dict(delta_g=-1000.)]))
    assert data["neighbour_flux_ratio"] is None
    assert data["missing_reasons"]["neighbour_flux_ratio"] == facts.NUMERIC_RANGE
    facts.validate_facts(json.loads(json.dumps(data, allow_nan=False)))


def test_validate_facts_rejects_negative_zero():
    data = facts.compute_facts([], context())
    assert math.copysign(1., data["neighbour_flux_ratio"]) == 1.
    facts.validate_facts(data)
    with pytest.raises(ValueError, match="Unexpected field or value in blind facts"):
        facts.validate_facts(dict(data, neighbour_flux_ratio=-0.0))


def test_synthetic_pilot_three_scenarios():
    import numpy as np

    from tools import pilot_packets

    rng = np.random.default_rng(pilot_packets.PILOT_SEED)
    for mode in range(3):
        rows, meta = pilot_packets.example("ABCDEFGH", mode, rng)
        measured = facts.compute_facts(rows, meta)
        facts.validate_facts(measured)
        assert 70 <= measured["n_valid"] <= 120
        assert 1999.9 <= rows[-1]["time_tcb"] - rows[0]["time_tcb"] <= 2000.1
        assert {row["fov"] for row in rows} == {1, 2}
        assert any(row["bp_flux"] is None or row["rp_flux"] is None for row in rows)
        assert measured["n_distinct_scans"] == 3
        for scan in measured["scans"]:
            for band in facts.BANDS:
                depth = scan[f"{band}_depth"]
                assert depth > 0.1 if mode == 0 or mode == 1 and band == "g" else abs(depth) < 0.04


def test_synthetic_pilot_cli_writes_valid_packets(tmp_path, capsys):
    from cat1 import ai_items
    from tools import pilot_packets

    output = tmp_path / "new-parent" / "pilot"
    pilot_packets.main(["--output-dir", str(output), "--count", "3"])
    assert "Wrote 3 synthetic token-pilot packets." in capsys.readouterr().out
    packets = sorted(output.iterdir())
    assert len(packets) == 3
    for folder in packets:
        assert folder.is_dir() and ai_items.CODE_PATTERN.fullmatch(folder.name)
        assert {file.name for file in folder.iterdir()} == ai_items.PACKET_FILES
        ai_items.check_png((folder / "panel.png").read_bytes())
        rows = ai_items.check_transits_csv((folder / "transits.csv").read_bytes())
        meta = ai_items.check_context((folder / "context.json").read_bytes())
        measured = ai_items.check_facts((folder / "facts.json").read_bytes())
        assert measured == facts.compute_facts(rows, meta)
        assert measured["n_distinct_scans"] == 3
    assert list(output.parent.iterdir()) == [output]


def test_synthetic_pilot_cli_rejects_invalid_count(tmp_path, capsys):
    from tools import pilot_packets

    output = tmp_path / "new-parent" / "pilot"
    with pytest.raises(SystemExit) as exc:
        pilot_packets.main(["--output-dir", str(output), "--count", "0"])
    assert exc.value.code == 2
    assert "count must be positive" in capsys.readouterr().err
    assert not output.parent.exists()


def test_synthetic_pilot_cli_refuses_to_overwrite(tmp_path, capsys):
    from tools import pilot_packets

    output = tmp_path / "existing"
    output.mkdir()
    sentinel = output / "keep.txt"
    sentinel.write_bytes(b"untouched")
    with pytest.raises(SystemExit) as exc:
        pilot_packets.main(["--output-dir", str(output)])
    assert exc.value.code == 2
    assert "output directory must be new" in capsys.readouterr().err
    assert list(output.iterdir()) == [sentinel] and sentinel.read_bytes() == b"untouched"


def test_two_marked_fovs_without_baseline_stay_missing():
    rows = [crossing(5, 1000., g=80., marked=True), crossing(6, 1000.074, fov=2, g=100., marked=True)]
    result = facts.compute_facts(rows, context())
    assert result["other_fov_drop_fraction"] is None
    assert result["missing_reasons"]["other_fov_drop_fraction"] == facts.NO_BASELINE
