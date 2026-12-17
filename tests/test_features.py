"""Hand-built offline checks for the fixed classifier c1 features."""

from decimal import Decimal
import math
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cat1 import features


TRANSIT_SCHEMA = pa.schema([
    ("item_id", pa.string()), ("transit_index", pa.int32()), ("time_tcb", pa.float64()),
    ("fov", pa.int8()), ("scan_angle_deg", pa.float64()),
    *((f"{band}_{quantity}", pa.float64()) for band in ("g", "bp", "rp")
      for quantity in ("flux", "flux_error")),
    ("valid_g", pa.bool_()), ("transit_acq_flags", pa.int64()), ("transit_proc_flags", pa.int64()),
    ("phot_ccd_proc_flags_any", pa.int64()), ("marked", pa.bool_()),
])
ITEM_SCHEMA = pa.schema([
    ("item_id", pa.string()), ("source_id", pa.int64()), ("label", pa.string()),
    ("artefact_type", pa.string()), ("split", pa.string()), ("g_mag", pa.float64()), ("bp_rp", pa.float64()),
])


def transit(time, flux=100.0, **updates):
    return dict(item_id="a", time_tcb=time, fov=1, scan_angle_deg=90.0, g_flux=flux, g_flux_error=2.0,
                bp_flux=200.0, bp_flux_error=1.0, rp_flux=100.0, rp_flux_error=1.0, valid_g=True,
                transit_acq_flags=9, transit_proc_flags=0, phot_ccd_proc_flags_any=0, marked=False) | updates


def mark(time, flux=80.0, **updates):
    return transit(time, flux, **(dict(marked=True, scan_angle_deg=0.0) | updates))


def item(key="a", **updates):
    return dict(item_id=key, source_id=9_007_199_254_741_011, label="REAL", split="train",
                artefact_type=None, g_mag=15.25, bp_rp=1.125) | updates


def photometry(rows):
    return pa.Table.from_pylist([dict(row, transit_index=i) for i, row in enumerate(rows)], schema=TRANSIT_SCHEMA)


def roster(*items):
    return pa.Table.from_pylist(items, schema=ITEM_SCHEMA)


def evaluate(rows, *items):
    return features.compute_features(photometry(rows), roster(*(items or (item(),)))).to_pylist()


@pytest.fixture
def light_curve():
    # Including the two observed unmarked partners, G baseline is 100 with MAD 2.
    baselines = [transit(i, flux) for i, flux in enumerate([98, 99, 100, 101, 102, 103, 1000])]
    baselines[0]["transit_proc_flags"] = 1 << 60
    baselines[1]["phot_ccd_proc_flags_any"] = None
    return baselines + [
        mark(10, 80, bp_flux=180, rp_flux=60, phot_ccd_proc_flags_any=1 << 60, transit_proc_flags=None),
        mark(10.08, 70, fov=2, scan_angle_deg=180, g_flux_error=10, bp_flux=160, rp_flux=None),
        mark(20, 60, g_flux_error=4, bp_flux=None, rp_flux=80, transit_proc_flags=None),
        transit(20.074, 96, fov=2),  # Opposite FoV exactly 2 sigma below baseline.
        mark(30, 90, g_flux_error=10, transit_proc_flags=1),
        transit(30.074, 97, fov=2),  # Observed, but only 1.5 sigma below baseline.
        mark(40, 110),  # No partner, so this rotation is untestable rather than unsupported.
        mark(50, 20, valid_g=False, transit_proc_flags=1),
    ]


def test_all_features_against_hand_calculation(light_curve):
    result, = evaluate(light_curve)
    expected = dict(
        n_marked=5, n_distinct_scans=4, g_depth_median=0.2, g_depth_min=-0.1,
        g_significance_median=3, g_significance_min=-5, g_baseline_scatter=1.4826 * 2 / 100,
        bp_to_g_depth=0.05 / 0.15, rp_to_g_depth=0.10 / 0.15, marked_bp_rp_fraction=3 / 5,
        scan_angle_concentration_excess=1 - abs(5 - 9) / 14,
        other_fov_support_fraction=2 / 3, marked_flag_fraction=1 / 3, unmarked_flag_fraction=1 / 8,
        n_valid=14, g_mag=15.25, bp_rp=1.125,
    )
    assert result.pop("item_id") == "a"
    assert list(result) == [spec["name"] for spec in features.FEATURES]
    assert result == pytest.approx(expected)


def test_all_unavailable_measurements_stay_nan():
    rows = [mark(10, bp_flux=None, rp_flux=math.nan, scan_angle_deg=math.inf, fov=None,
                 transit_proc_flags=0, phot_ccd_proc_flags_any=None)]
    # Even a finite row with valid_g=True needs finite time and a usable G error.
    rows += [mark(11, g_flux_error=None), transit(math.nan), transit(0, 0), transit(1, g_flux_error=math.inf)]
    result, = evaluate(rows, item(g_mag=None, bp_rp=math.nan))
    expected_known = dict(n_marked=1, n_distinct_scans=1, n_valid=1, marked_bp_rp_fraction=0)
    for spec in features.FEATURES:
        key = spec["name"]
        if key in expected_known:
            assert result[key] == expected_known[key]
        else:
            assert math.isnan(result[key]), key


def test_no_marks_or_transits_does_not_drop_items():
    result = evaluate([transit(i) for i in range(5)], item("missing"), item())
    with_transits, without_transits = result
    assert with_transits["item_id"] == "a"
    assert with_transits["g_baseline_scatter"] == with_transits["unmarked_flag_fraction"] == 0
    assert without_transits["item_id"] == "missing"
    assert math.isnan(without_transits["g_baseline_scatter"])
    assert math.isnan(without_transits["unmarked_flag_fraction"])
    for row in result:
        assert row["n_marked"] == row["n_distinct_scans"] == 0
        assert math.isnan(row["marked_bp_rp_fraction"])
        assert math.isnan(row["scan_angle_concentration_excess"])
        assert math.isnan(row["marked_flag_fraction"])
    assert with_transits["n_valid"] == 5
    assert without_transits["n_valid"] == 0


def test_empty_tables_preserve_schema_and_roster():
    empty = features.compute_features(photometry([]), roster())
    assert empty.num_rows == 0
    assert empty.schema.equals(features.FEATURE_SCHEMA, check_metadata=True)
    result, = evaluate([])
    assert result["n_valid"] == result["n_marked"] == 0
    assert result["g_mag"] == 15.25


@pytest.mark.parametrize("marked", [False, True])
def test_single_transit_cannot_supply_a_baseline(marked):
    result, = evaluate([transit(10, marked=marked)])
    assert result["n_valid"] == 1
    assert result["n_marked"] == result["n_distinct_scans"] == int(marked)
    for key in ("g_depth_median", "g_significance_median", "g_baseline_scatter", "other_fov_support_fraction"):
        assert math.isnan(result[key]), key


def test_colour_missing_is_not_a_measured_zero():
    baselines = [transit(i, rp_flux=None if i == 0 else 100.0) for i in range(5)]
    result, = evaluate(baselines + [mark(10, bp_flux_error=None)])
    assert result["bp_to_g_depth"] == 0  # Measured unchanged BP flux.
    assert math.isnan(result["rp_to_g_depth"])  # Only four usable RP baseline fluxes.
    assert result["marked_bp_rp_fraction"] == 1
    zero_g, = evaluate(baselines + [mark(10, 100, bp_flux=120)])
    assert zero_g["g_depth_median"] == 0
    assert math.isnan(zero_g["bp_to_g_depth"])


@pytest.mark.parametrize("baseline_bp_rp,marked_bp_rp", [((None, None), (None, None)), ((200, 100), (0, -1))])
def test_unmeasurable_colour_with_valid_g_baseline(baseline_bp_rp, marked_bp_rp):
    bp, rp = baseline_bp_rp
    baselines = [transit(i, bp_flux=bp, rp_flux=rp) for i in range(5)]
    bp, rp = marked_bp_rp
    result, = evaluate(baselines + [mark(10, bp_flux=bp, rp_flux=rp)])
    assert result["g_depth_median"] == pytest.approx(0.2)
    assert result["marked_bp_rp_fraction"] == 0.0
    assert math.isnan(result["bp_to_g_depth"])
    assert math.isnan(result["rp_to_g_depth"])


def test_negative_g_flux_and_errors_are_invalid_in_both_subsets():
    baselines = [transit(i) for i in range(5)]
    result, = evaluate(baselines + [mark(10), mark(11, -80), mark(12, g_flux_error=-2),
                                     transit(13, -100), transit(14, g_flux_error=-2)])
    assert result["n_valid"] == 6
    assert result["n_marked"] == 1
    assert result["g_depth_median"] == pytest.approx(0.2)


def test_even_baseline_median_does_not_overflow():
    flux = sys.float_info.max
    baselines = [transit(i, value * flux) for i, value in enumerate([0.5, 0.625, 0.75, 0.875, 1, 1])]
    result, = evaluate(baselines + [mark(10, 0.40625 * flux)])
    assert result["g_depth_median"] == pytest.approx(0.5)
    assert result["g_significance_median"] == pytest.approx(0.203125 * flux)
    assert result["g_baseline_scatter"] == pytest.approx(1.4826 * 0.1875 / 0.8125)


def test_flag_fractions_do_not_select_partial_rows_by_known_flag_value():
    rows = [factory(offset + i, transit_proc_flags=None, phot_ccd_proc_flags_any=128 if i == 0 else 0)
            for factory, offset in ((transit, 0), (mark, 10)) for i in range(5)]
    result, = evaluate(rows)
    assert math.isnan(result["marked_flag_fraction"])
    assert math.isnan(result["unmarked_flag_fraction"])
    result, = evaluate(rows + [mark(20), transit(30), transit(31, transit_proc_flags=1 << 60)])
    assert result["marked_flag_fraction"] == 0.0
    assert result["unmarked_flag_fraction"] == 0.5


def test_fov_needs_real_opposite_fov_evidence():
    baselines = [transit(i) for i in range(5)]
    rows = [mark(10), transit(10.074, 10), transit(10.05, 10, fov=None),
            transit(10.07, 10, fov=2, valid_g=False), transit(10.20001, 10, fov=2)]
    result, = evaluate(baselines + rows)
    assert math.isnan(result["other_fov_support_fraction"])
    # With no usable baseline, an observed pair of marks is still positive evidence.
    paired_marks = [mark(10), mark(10.08, fov=2)]
    result, = evaluate(paired_marks)
    assert result["other_fov_support_fraction"] == 1
    assert math.isnan(result["g_depth_median"])
    seen_but_no_baseline, = evaluate([mark(10), transit(10.08, fov=2)])
    assert math.isnan(seen_but_no_baseline["other_fov_support_fraction"])
    seen_unchanged, = evaluate(baselines + [mark(10), transit(10.08, fov=2)])
    assert seen_unchanged["other_fov_support_fraction"] == 0


def test_fov_without_baseline_does_not_hide_unresolved_rotations():
    paired_marks = [mark(10), mark(10.075, fov=2)]
    # This untestable partner does not matter because the same rotation also has a marked partner.
    same_rotation = paired_marks + [transit(10.01, fov=2)]
    assert evaluate(same_rotation)[0]["other_fov_support_fraction"] == 1
    mixed = same_rotation + [row for t in (20, 30, 40) for row in (mark(t), transit(t + 0.074, fov=2))]
    result, = evaluate(mixed)
    assert math.isnan(result["g_depth_median"])
    assert math.isnan(result["other_fov_support_fraction"])
    result, = evaluate(mixed + [transit(0)])
    assert result["other_fov_support_fraction"] == 0.25


@pytest.mark.parametrize("gap,offset,partner_flux,expected", [
    (0.074, 0, 94, 1), (0.08, 2455197.5, 96, 1), (0.074, 0, 106, 0),
])
def test_earlier_opposite_fov_partner_requires_a_drop(gap, offset, partner_flux, expected):
    baselines = [transit(offset + i) for i in range(5)]
    result, = evaluate(baselines + [mark(offset + 10, fov=2), transit(offset + (10 - gap), partner_flux)])
    assert result["other_fov_support_fraction"] == expected


@pytest.mark.parametrize("angles,unmarked_angle,expected", [
    ((45, -45, 135), 0, 1 / 3 - math.sqrt(26) / 8),
    ((175, 5), 90, math.cos(math.radians(10)) - (5 - 2 * math.cos(math.radians(10))) / 7),
])
def test_circular_concentration_uses_both_components_and_axial_wrap(angles, unmarked_angle, expected):
    baselines = [transit(i, scan_angle_deg=unmarked_angle) for i in range(5)]
    result, = evaluate(baselines + [mark(10 + i, scan_angle_deg=angle) for i, angle in enumerate(angles)])
    assert result["scan_angle_concentration_excess"] == pytest.approx(expected)


def test_order_and_absolute_time_shift_including_scan_boundary(light_curve):
    # Three marks 0.20 d apart give two scans, not one chained group or three.
    secondary = [dict(mark(t, fov=None), item_id="b") for t in (2, 2.20, 2.40)]
    secondary += [dict(transit(t), item_id="b") for t in (4, 5, 6, 7, 8)]
    rows = light_curve + secondary
    original = evaluate(rows, item("a"), item("b"))
    shifted = [dict(row, time_tcb=row["time_tcb"] + 2455197.5) for row in reversed(rows)]
    changed = evaluate(shifted, item("b"), item("a"))
    assert [row["item_id"] for row in changed] == ["a", "b"]
    assert changed[1]["n_distinct_scans"] == 2
    for actual, expected in zip(changed, original, strict=True):
        assert actual == pytest.approx(expected, nan_ok=True)


def test_extractor_cannot_read_labels_split_type_or_ids(light_curve):
    class ProjectionOnly:
        def __init__(self, table, allowed):
            self.table = table
            self.allowed = allowed
            self.called = False

        def select(self, columns):
            assert set(columns) <= self.allowed
            self.called = True
            return self.table.select(columns)

    item_input = ProjectionOnly(roster(item()), {"item_id", "g_mag", "bp_rp"})
    transit_input = ProjectionOnly(photometry(light_curve).append_column(
        "transit_id", pa.array([1 << 58] * len(light_curve), type=pa.int64())), {
            "item_id", "time_tcb", "fov", "scan_angle_deg", "valid_g", "marked", "g_flux", "g_flux_error",
            "bp_flux", "rp_flux", "phot_ccd_proc_flags_any", "transit_proc_flags",
        })
    output = features.compute_features(transit_input, item_input)
    assert item_input.called and transit_input.called
    assert output.column_names == ["item_id", *(spec["name"] for spec in features.FEATURES)]
    assert output.to_pylist() == evaluate(light_curve)


@pytest.mark.parametrize("items,message", [
    ((item("a"), item("a")), "unique"),
    ((item(None),), "nonempty"),
    ((item("b"),), "no matching item_id"),
])
def test_bad_keys_are_rejected(items, message):
    with pytest.raises(ValueError, match=message):
        evaluate([mark(10)], *items)


@pytest.mark.parametrize("column", ["marked", "valid_g"])
def test_null_selection_flags_are_rejected(column):
    with pytest.raises(ValueError, match=rf"{column}.*null"):
        evaluate([mark(10, **{column: None})])


@pytest.mark.parametrize("column,array", [
    ("item_id", pa.array([1])),
    ("marked", pa.array([math.nan])),
    ("valid_g", pa.array([1])),
    ("fov", pa.array([2.0])),
    ("fov", pa.array([True])),
    ("phot_ccd_proc_flags_any", pa.array([[0, 0]])),
    ("transit_proc_flags", pa.array([math.nan])),
    ("time_tcb", pa.array([True])),
    ("scan_angle_deg", pa.array(["90"])),
    ("g_flux", pa.array([True])),
    ("g_flux_error", pa.array(["2"])),
    ("bp_flux", pa.array([False])),
    ("rp_flux", pa.array([False])),
])
def test_bad_transit_column_types_are_rejected(column, array):
    transits = photometry([mark(10)])
    transits = transits.set_column(transits.schema.get_field_index(column), column, array)
    with pytest.raises(ValueError, match=column):
        features.compute_features(transits, roster(item()))


@pytest.mark.parametrize("column,array", [
    ("item_id", pa.array([1])), ("g_mag", pa.array([True])), ("bp_rp", pa.array(["1.125"])),
])
def test_bad_item_column_types_are_rejected(column, array):
    items = roster(item())
    items = items.set_column(items.schema.get_field_index(column), column, array)
    with pytest.raises(ValueError, match=column):
        features.compute_features(photometry([mark(10)]), items)


def test_valid_arrow_type_variants_stay_usable():
    transits = photometry([mark(10)])
    for column, array in {
        "item_id": pa.array(["a"], type=pa.large_string()),
        "fov": pa.nulls(1),
        "bp_flux": pa.nulls(1),
        "phot_ccd_proc_flags_any": pa.array([True]),
        "transit_proc_flags": pa.array([1 << 63], type=pa.uint64()),
    }.items():
        transits = transits.set_column(transits.schema.get_field_index(column), column, array)
    items = roster(item())
    items = items.set_column(items.schema.get_field_index("g_mag"), "g_mag", pa.array([Decimal("15.25")]))
    result, = features.compute_features(transits, items).to_pylist()
    assert result["n_marked"] == 1
    assert result["marked_flag_fraction"] == 1
    assert result["g_mag"] == 15.25
    assert math.isnan(result["other_fov_support_fraction"])


def test_cli_parquet_round_trip_and_published_feature_definitions(tmp_path, light_curve):
    pq.write_table(photometry(light_curve), tmp_path / "transits.parquet")
    pq.write_table(roster(item(), item("empty")), tmp_path / "items.parquet")
    subprocess.run([sys.executable, "-B", "-m", "cat1.features", "--data", str(tmp_path),
                    "--output", "out/features.parquet"], check=True, capture_output=True, text=True)
    output = pq.read_table(tmp_path / "out" / "features.parquet")
    assert output.to_pylist()[0] == evaluate(light_curve)[0]
    assert output["g_depth_median"].null_count == 0
    assert math.isnan(output["g_depth_median"][1].as_py())
    for spec in features.FEATURES:
        assert output.schema.field(spec["name"]).metadata == {
            key.encode(): spec[key].encode() for key in ("unit", "definition", "missing")
        }


@pytest.mark.parametrize("name", ["../outside.parquet", "transits.parquet", ".gcloud-test/feature.parquet"])
def test_cli_rejects_bad_output_before_reading_anything(tmp_path, name, monkeypatch):
    monkeypatch.setattr(features, "_read_columns", lambda *_: pytest.fail("must reject paths before reading"))
    with pytest.raises(SystemExit) as exc:
        features.main(["--data", str(tmp_path), "--output", name])
    assert exc.value.code == 2


@pytest.mark.parametrize("option", ["--transits", "--items"])
@pytest.mark.parametrize("name", ["../outside.parquet", "input.csv"])
def test_cli_rejects_bad_input_paths_before_reading(tmp_path, option, name, monkeypatch, capsys):
    monkeypatch.setattr(features, "_read_columns", lambda *_: pytest.fail("must reject paths before reading"))
    with pytest.raises(SystemExit) as exc:
        features.main(["--data", str(tmp_path), option, name])
    assert exc.value.code == 2
    assert "must be Parquet files under --data" in capsys.readouterr().err


@pytest.mark.parametrize("filename,column", [("transits.parquet", "marked"), ("items.parquet", "bp_rp")])
def test_cli_rejects_missing_columns_without_writing_output(tmp_path, filename, column, capsys):
    tables = {"transits.parquet": photometry([mark(10)]), "items.parquet": roster(item())}
    tables[filename] = tables[filename].drop([column])
    for name, table in tables.items():
        pq.write_table(table, tmp_path / name)
    with pytest.raises(SystemExit) as exc:
        features.main(["--data", str(tmp_path)])
    assert exc.value.code == 2
    assert f"{filename} is missing required columns: {column}" in capsys.readouterr().err
    assert not (tmp_path / "features.parquet").exists()


def test_fov_overflowing_partner_significance_is_resolved():
    baselines = [transit(i) for i in range(5)]
    drop, = evaluate(baselines + [mark(10), transit(10.074, 10.0, fov=2, g_flux_error=1e-310)])
    assert drop["other_fov_support_fraction"] == 1
    rise, = evaluate(baselines + [mark(10), transit(10.074, 1e300, fov=2, g_flux_error=1e-300)])
    assert rise["other_fov_support_fraction"] == 0
