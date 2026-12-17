"""Tests for cat1/dip_features.py (jobs dipfeat1, dipfeat2, dipprod1). Constructed fixtures are input class C; one real-data test on r100b."""

import ast
import math
import os
from pathlib import Path
import shutil

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cat1 import dip_features as df
from cat1 import events as ev

REPO_ROOT = Path(__file__).resolve().parents[1]
REAL_R100B_DIR = Path(os.environ.get("R100B_REALDATA_DIR", "/work/realdata/r100b"))


def row(tid, t, g, bp, rp, *, marked=False, baseline=True, **extra):
    """One event light-curve row as cat1/events.py writes it (C: constructed)."""
    base = dict(source_id=1, transit_id=tid, g_time=t, bp_time=t, rp_time=t, valid=True, marked=marked,
                baseline=baseline and not marked, in_window=marked, test4_mask_result="PASSED",
                transit_acq_flags=0, transit_proc_flags=0, xp_ccd_info_flags=[0, 0],
                phot_ccd_proc_flags=[0] * 12, epoch_blended=None, epoch_multipeak=None)
    for band, flux in (("g", g), ("bp", bp), ("rp", rp)):
        base.update({f"{band}_flux": flux, f"{band}_flux_error": None if flux is None else 1.0,
                     f"{band}_mag": 15.0})
    base.update(extra)
    return base


def curve(dips=((100.0, 0.10, 0.12, 0.07),), n_base=20, sid=1):
    """Baseline at 1000 e/s in all bands every 10 d, plus in-dip epochs (time, G, BP, RP fractional depth)."""
    rows = [row(i, 10.0 * i, 1000.0, 1000.0, 1000.0, source_id=sid) for i in range(n_base)]
    for k, (t, dg, dbp, drp) in enumerate(dips):
        rows.append(row(1000 + k, t, 1000.0 * (1 - dg), 1000.0 * (1 - dbp), 1000.0 * (1 - drp),
                        marked=True, source_id=sid))
    return rows


def test_depth_colour_duration_and_shape_on_one_dip():
    rows = curve(dips=((100.0, 0.10, 0.12, 0.07), (100.074, 0.10, 0.12, 0.07)))
    out = df.event_features(rows, source_id=1)
    assert out["g_depth"] == pytest.approx(0.10) and out["bp_depth"] == pytest.approx(0.12)
    assert (out["n_epochs_in_dip_g"], out["n_epochs_in_dip_bp"], out["n_epochs_in_dip_rp"]) == (2, 2, 2)
    abp, arp, ag = (-2.5 * math.log10(1 - d) for d in (0.12, 0.07, 0.10))
    assert out["abp_over_arp"] == pytest.approx(abp / arp)
    assert out["ag_over_ebprp"] == pytest.approx(ag / (abp - arp))
    expected_z = (abp / arp - 1.700) / math.hypot(out["abp_over_arp_error"], 0.007)
    assert out["abp_over_arp_z_wang_chen"] == pytest.approx(expected_z)
    assert out["duration_min_d"] == pytest.approx(0.074)
    assert (out["t_prev_baseline"], out["t_next_baseline"], out["duration_max_d"]) == (90.0, 110.0, 20.0)
    assert out["asymmetry_m"] > 0 and out["skewness_g_mag"] > 0  # dips are positive in magnitudes
    assert out["colour_reason"] is None and out["duration_reason"] is None


def test_missing_bp_gives_empty_colour_with_reason_never_zero():
    rows = [dict(r, xp_ccd_info_flags=None) for r in curve()]
    out = df.event_features(rows, source_id=1)
    assert out["bp_depth"] is None and out["n_epochs_in_dip_g"] == 1
    for key in ("abp_over_arp", "abp_over_arp_z_wang_chen", "ag_over_ebprp", "bp_extinction"):
        assert out[key] is None
    assert "missing depth" in out["colour_reason"]
    assert out["n_epochs_colour_valid"] == 0 and out["z_grey"] is None and out["z_ISM"] is None
    assert out["colour_z_reason"].startswith("No in-dip epoch with G, BP and RP")


def test_event_without_marks_is_empty_with_reasons():
    out = df.event_features(curve(dips=()), source_id=1)
    assert out["g_depth"] is None and out["duration_min_d"] is None and out["flag_transit_acq_flags_nonzero"] is None
    assert out["depth_reason"] and out["duration_reason"] and out["flags_reason"]


def test_open_duration_bound_and_short_curve():
    rows = curve(dips=((500.0, 0.1, 0.1, 0.1),), n_base=1)
    out = df.event_features(rows, source_id=1)
    assert out["duration_max_d"] is None and "after the last" in out["duration_reason"]
    assert out["asymmetry_m"] is None and "need 3" in out["shape_reason"]


def test_episode_depth_consistency():
    two = df.event_features(curve(dips=((95.0, 0.10, 0.1, 0.1), (145.0, 0.30, 0.3, 0.3))), source_id=1)
    assert two["n_episodes"] == 2 and two["episode_depth_max_z"] > 0 and two["episode_reason"] is None
    one = df.event_features(curve(), source_id=1)
    assert one["episode_depth_max_z"] is None and "needs two" in one["episode_reason"]


def test_flag_counts_and_absent_column():
    rows = curve(dips=((100.0, 0.1, 0.1, 0.1), (100.074, 0.1, 0.1, 0.1)))
    rows[-1]["phot_ccd_proc_flags"] = [0, 128] + [0] * 10
    rows[-2]["transit_acq_flags"] = None
    rows[-2]["test4_mask_result"] = "FAILED"
    for r in rows:
        del r["epoch_multipeak"]
    out = df.event_features(rows, source_id=1)
    assert out["flag_phot_ccd_proc_flags_nonzero"] == 1 and out["flag_transit_acq_flags_null"] == 1
    assert out["flag_epoch_blended_null"] == 2 and out["n_test4_masked_in_dip"] == 1
    assert out["flag_epoch_multipeak_nonzero"] is None and "epoch_multipeak not in" in out["flags_reason"]


def test_coincidence_counts_other_sources_within_half_day():
    counts = df.coincidence_counts({1: [100.0, 100.074], 2: [100.5], 3: [100.6, 100.62], 4: [200.0]})
    assert counts[1] == {100.0: 1, 100.074: 1}  # source 2 at exactly 0.5 d counts; own source never counts
    assert counts[2] == {100.5: 2}  # source 1 has two epochs in the window and still counts once
    assert counts[4] == {200.0: 0}


def test_build_features_adds_source_and_population_columns():
    events = [(7, "a", curve(sid=7)), (7, "b", curve(dips=((300.0, 0.5, 0.5, 0.5),), sid=7)),
              (8, None, curve(dips=((100.2, 0.1, 0.1, 0.1),), sid=8)), (9, None, curve(dips=(), sid=9))]
    out = {(r["source_id"], r["event_id"]): r for r in df.build_features(events)}
    assert out[7, "a"]["n_events_source"] == 2 and out[7, "a"]["event_depth_max_z"] > 0
    assert out[8, None]["event_depth_max_z"] is None and out[8, None]["events_reason"]
    assert out[8, None]["coincidence_counts"] == [1] and out[8, None]["coincidence_population"] == 3
    assert out[9, None]["coincidence_max"] is None and out[9, None]["coincidence_reason"]


def test_scans_baseline_and_dc_g1_colour_columns():
    """Two FoVs of one rotation count as one scan; DC-G1 z values in the draft's step 3 form; C* stays empty."""
    rows = curve(dips=((100.0, 0.10, 0.12, 0.07), (100.074, 0.10, 0.12, 0.07), (300.0, 0.10, 0.12, 0.07)), n_base=40)
    out = df.event_features(rows, source_id=1)
    assert out["n_scans_in_dip"] == 2 and out["n_epochs_colour_valid"] == 3
    assert out["lc_time_baseline_d"] == 390.0 and out["lc_time_baseline_reason"] is None
    (ag, sg), (abp, sbp), (arp, srp) = ((out[f"{b}_extinction"], out[f"{b}_extinction_error"]) for b in ("g", "bp", "rp"))
    dc, sdc = abp - arp, math.hypot(sbp, srp)
    assert out["delta_c"] == pytest.approx(dc) and out["z_grey"] == pytest.approx(dc / sdc)
    assert out["z_ISM"] == pytest.approx((dc - ag / 1.890) / math.sqrt(sdc ** 2 + (ag * 0.015 / 1.890 ** 2) ** 2))
    assert out["c_star"] is None and out["sigma_c_star"] is None and "not sourced" in out["cstar_reason"]
    short = df.event_features(curve(dips=(), n_base=1), source_id=1)
    assert short["lc_time_baseline_d"] is None and short["n_scans_in_dip"] == 0 and short["lc_time_baseline_reason"]


def test_out_of_dip_excess_scatter_value_short_baseline_and_missing_error():
    rows = curve()
    for i, r in enumerate(rows[:-1]):
        r["g_flux"] = 990.0 if i % 2 else 1010.0
    out = df.event_features(rows, source_id=1)
    err = math.hypot(1.0, ev.additional_flux_error("g", 15.0))
    assert out["n_out_of_dip_epochs"] == 20
    assert out["out_of_dip_excess_scatter"] == pytest.approx(1.4826 * 10.0 / err) and out["scatter_reason"] is None
    short = df.event_features(curve(n_base=4), source_id=1)
    assert short["out_of_dip_excess_scatter"] is None and "need 5" in short["scatter_reason"]
    no_mag = df.event_features([dict(r, g_mag=None) for r in curve()], source_id=1)
    assert no_mag["out_of_dip_excess_scatter"] is None and "renormalized" in no_mag["scatter_reason"]


def test_gaia_source_columns_with_reasons():
    sources = {1: dict(source_id=1, ruwe=1.2), 2: dict(source_id=2, ruwe=None)}
    field = {1: dict(ipd_frac_multi_peak=4, ipd_gof_harmonic_amplitude=0.2),
             2: dict(ipd_frac_multi_peak=None, ipd_gof_harmonic_amplitude=0.03)}
    present = df.gaia_source_features(1, sources, None, field, None)
    assert (present["ruwe"], present["ipd_frac_multi_peak"], present["ipd_gof_harmonic_amplitude"]) == (1.2, 4, 0.2)
    assert present["duplicated_source"] is None
    assert present["gaia_source_reason"].startswith("duplicated_source: not in a staged GaiaSource copy")
    two = df.gaia_source_features(2, sources, None, field, None)
    assert two["ipd_frac_multi_peak"] is None and two["ipd_gof_harmonic_amplitude"] == 0.03
    assert "ruwe: empty" in two["gaia_source_reason"] and "ipd_frac_multi_peak: empty in esa/field" in two[
        "gaia_source_reason"]
    three = df.gaia_source_features(3, sources, None, field, None)["gaia_source_reason"]
    assert "ruwe: source not in" in three and "ipd_gof_harmonic_amplitude: no own row" in three
    absent = df.gaia_source_features(1, None, "esa/source.parquet missing in the run.", None,
                                     "esa/field.parquet missing in the run.")
    assert absent["ruwe"] is absent["ipd_frac_multi_peak"] is absent["ipd_gof_harmonic_amplitude"] is None
    assert "ruwe: esa/source.parquet missing" in absent["gaia_source_reason"]
    assert "ipd_frac_multi_peak: esa/field.parquet missing" in absent["gaia_source_reason"]


def write_lightcurve(data, sources):
    (data / "events").mkdir(parents=True)
    rows = [r for sid in sources for r in curve(sid=sid)]
    pq.write_table(pa.Table.from_pylist(rows), data / "events" / "lightcurve.parquet")


def test_produce_create_only_parts_resume_and_refusals(tmp_path):
    data = tmp_path / "D"
    with pytest.raises(FileNotFoundError, match="lightcurve"):
        df.produce(data)
    write_lightcurve(data, (5, 6, 7))
    pq.write_table(pa.Table.from_pylist([dict(source_id=5, ruwe=1.1)]), tmp_path / "src.parquet")
    (data / "esa").mkdir()
    shutil.copy(tmp_path / "src.parquet", data / "esa" / "source.parquet")
    first = df.produce(data, part_sources=2)
    out = data / "dip_features"
    table = pq.read_table(out / "features.parquet")
    assert first["parts"] == 2 and first["parts_reused"] == 0 and table.schema.remove_metadata() == df.SCHEMA
    assert table.column("ruwe").to_pylist() == [1.1, None, None] and first["non_missing"]["ruwe"] == [1, 3]
    assert set(table.column("coincidence_population").to_pylist()) == {3}
    assert df.produce(data, part_sources=2)["reused"] is True
    # Preemption after the parts: product and summary gone, one part gone; rerun reuses the other part.
    before = (out / "features.parquet").read_bytes()
    (out / "features.parquet").unlink()
    (out / "summary.json").unlink()
    sorted((out / "parts").iterdir())[0].unlink()
    again = df.produce(data, part_sources=2)
    assert again["parts_reused"] == 1 and (out / "features.parquet").read_bytes() == before
    # Crash between product and summary: the summary is rebuilt from the stamped product, never a new product.
    (out / "summary.json").unlink()
    assert df.produce(data, part_sources=2)["features_sha256"] == again["features_sha256"]
    write_lightcurve(tmp_path / "other", (5,))
    shutil.copy(tmp_path / "other" / "events" / "lightcurve.parquet", data / "events" / "lightcurve.parquet")
    with pytest.raises(SystemExit, match="Refusing to overwrite"):
        df.produce(data, part_sources=2)
    assert (out / "features.parquet").read_bytes() == before


def test_produce_reads_own_field_row_hashes_field_and_step_1a_fires(tmp_path):
    """r655 M1: the target's own esa/field row (source_id == target_source_id) fills both ipd_* columns, the field file
    is a hashed producer input, and the approved rule's step 1a fires on the produced record (C: constructed field)."""
    from cat1 import config, dip_cause as dc

    data = tmp_path / "D"
    (data / "events").mkdir(parents=True)
    dips = tuple((t, 0.10, 0.12, 0.07) for t in (100.0, 101.0, 102.0))  # Three scans: step 0 passes.
    rows = [r for sid in (5, 6) for r in curve(dips=dips, sid=sid)]
    pq.write_table(pa.Table.from_pylist(rows), data / "events" / "lightcurve.parquet")
    (data / "esa").mkdir()
    pq.write_table(pa.Table.from_pylist([dict(source_id=5, ruwe=1.0), dict(source_id=6, ruwe=1.0)]),
                   data / "esa" / "source.parquet")
    field = [dict(target_source_id=5, source_id=5, ipd_frac_multi_peak=3, ipd_gof_harmonic_amplitude=0.02),
             dict(target_source_id=5, source_id=99, ipd_frac_multi_peak=0, ipd_gof_harmonic_amplitude=0.01),
             dict(target_source_id=6, source_id=98, ipd_frac_multi_peak=0, ipd_gof_harmonic_amplitude=0.01)]
    pq.write_table(pa.Table.from_pylist(field), data / "esa" / "field.parquet")
    summary = df.produce(data)
    assert summary["inputs"] == ["events/lightcurve.parquet", "esa/source.parquet", "esa/field.parquet"]
    five, six = pq.read_table(data / "dip_features" / "features.parquet").to_pylist()
    assert (five["ipd_frac_multi_peak"], five["ipd_gof_harmonic_amplitude"]) == (3, 0.02)
    assert six["ipd_frac_multi_peak"] is None and "no own row" in six["gaia_source_reason"]
    values = config.DIP_CAUSE_RULE["values"]
    label, _, step, text = dc.gate_event(five, {}, dc.coincidence_threshold([five, six], values), values)
    assert (label, step) == (dc.ARTEFACT, 1) and "1a ipd_frac_multi_peak=3" in text
    label, code, _, _ = dc.gate_event(six, {}, dc.coincidence_threshold([five, six], values), values)
    assert (label, code) == (dc.ND, dc.ND_MISSING)
    # A changed field file is a changed input: the existing product is never overwritten.
    pq.write_table(pa.Table.from_pylist(field[1:]), data / "esa" / "field.parquet")
    with pytest.raises(SystemExit, match="Refusing to overwrite"):
        df.produce(data)


def test_rebuild_runs_the_producer_before_the_tables_step():
    """Wiring guard: H6 and every rebuild reaching `tables` write the feature product right before cat1.tables."""
    text = (REPO_ROOT / "cloud" / "rebuild.sh").read_text(encoding="utf-8")
    block = text[text.index("\nstep tables\n"):text.index("\nstep diagnostics\n")]
    produce = block.index('python -B -m cat1.dip_features --data "$D" --produce\n')
    assert produce < block.index("python -B -m cat1.tables --data")


def test_precession_proximity():
    assert df.precession_proximity(63.0) == (0.0, None)
    assert df.precession_proximity(None)[0] is None and df.precession_proximity(None)[1]


def test_real_r100b_depths_match_event_path():
    """Real data (R1): recomputed depths and episodes equal events/sources.parquet of the same run."""
    if not (REAL_R100B_DIR / "events" / "lightcurve.parquet").is_file():
        pytest.skip(f"r100b not staged at {REAL_R100B_DIR}")
    records = df.build_features(df.events_dir_rows(REAL_R100B_DIR))
    sources = {r["source_id"]: r for r in pq.read_table(REAL_R100B_DIR / "events" / "sources.parquet").to_pylist()}
    assert len(records) == len(sources) == 100
    for rec in records:
        src = sources[rec["source_id"]]
        assert rec["n_episodes"] == src["n_episodes"]
        for band in ("g", "bp", "rp"):
            assert rec[f"{band}_depth"] == src[f"{band}_event_depth"]
            assert rec[f"{band}_depth_error"] == src[f"{band}_event_depth_error"]
    marked = pq.read_table(REAL_R100B_DIR / "events" / "marked.parquet", columns=["valid"]).column("valid").to_pylist()
    assert sum(r["n_epochs_in_dip_g"] for r in records) == sum(marked)


def test_real_r100b_producer_columns(tmp_path):
    """Real data (R1): the pipeline step on the r100b excerpt; scans equal the tier path's n_distinct_scans."""
    if not (REAL_R100B_DIR / "events" / "lightcurve.parquet").is_file():
        pytest.skip(f"r100b not staged at {REAL_R100B_DIR}")
    shutil.copytree(REAL_R100B_DIR / "events", tmp_path / "events")
    summary = df.produce(tmp_path)
    records = pq.read_table(tmp_path / "dip_features" / "features.parquet").to_pylist()
    sources = {r["source_id"]: r for r in pq.read_table(REAL_R100B_DIR / "events" / "sources.parquet").to_pylist()}
    assert summary["events"] == summary["sources"] == len(records) == 100
    assert all(r["n_scans_in_dip"] == sources[r["source_id"]]["n_distinct_scans"] for r in records)
    assert summary["non_missing"]["lc_time_baseline_d"] == [100, 100] and summary["non_missing"]["ruwe"] == [0, 100]
    assert all("esa/source.parquet missing" in r["gaia_source_reason"] for r in records)
    assert all("esa/field.parquet missing" in r["gaia_source_reason"] for r in records)
    # dipfeat2 scatter column (kept in integ22): every empty value carries its reason (rule 16).
    assert all((r["out_of_dip_excess_scatter"] is None) == bool(r["scatter_reason"]) for r in records)


def test_guard_no_module_imports_dip_features():
    """Class guard: tiers, tests and every other pipeline module stay independent of the feature layer."""
    offenders = []
    for folder in ("cat1", "cloud", "tools"):
        for path in sorted((REPO_ROOT / folder).rglob("*.py")):
            if path.name == "dip_features.py":
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                names = ([a.name for a in node.names] if isinstance(node, (ast.Import, ast.ImportFrom)) else [])
                module = node.module or "" if isinstance(node, ast.ImportFrom) else ""
                if "dip_features" in module or any("dip_features" in n for n in names):
                    offenders.append(str(path.relative_to(REPO_ROOT)))
    assert offenders == []


def test_rebuild_publishes_only_registered_contracts_and_the_produced_dip_features_tree_passes(tmp_path, monkeypatch):
    """integ23 (r667 LOW 1) class guard: every literal `output_boundary publish <name>` of cloud/rebuild.sh names a
    registered REBUILD_OUTPUTS contract, dip_features is published after the tables step, and the tree that
    produce() really writes (product, summary, checkpoint parts) passes its contract."""
    import re
    import sys

    from tools import backup_manifest as bm

    script = (Path(__file__).resolve().parents[1] / "cloud" / "rebuild.sh").read_text(encoding="utf-8")
    names = set(re.findall(r"output_boundary publish ([a-z_0-9]+) ", script))
    assert "dip_features" in names and not names - bm.REBUILD_OUTPUTS.keys(), names - bm.REBUILD_OUTPUTS.keys()
    assert script.index("python -B -m cat1.tables ") < script.index("output_boundary publish dip_features ")
    data, root, scratch = tmp_path / "D", tmp_path / "out", tmp_path / "scratch"
    write_lightcurve(data, (5, 6, 7))
    df.produce(data, part_sources=2)
    for folder in (root, scratch):
        folder.mkdir()
    monkeypatch.setenv("RUN_SCRATCH_ROOT", str(scratch))
    monkeypatch.setenv("WORK_OUT", str(root))
    monkeypatch.setattr(sys, "argv", ["output-boundary", "publish", "dip_features", str(data / "dip_features"),
                                      str(root / "dip_features")])
    bm.run_output_cli()
    published = sorted(p.relative_to(root / "dip_features").as_posix() for p in (root / "dip_features").rglob("*.*"))
    assert {"features.parquet", "summary.json"} <= set(published) and len(published) == 4
