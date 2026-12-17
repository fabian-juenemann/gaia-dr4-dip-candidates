"""Exercise Stage 2B extraction on tiny, clearly synthetic local archives."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
import tarfile
from threading import get_ident

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cat1 import extract_packets as extract


SOURCE = 9007199254740993
NEIGHBOR = SOURCE + 2
TRANSIT = 9007199254740997
SOLUTION = 9007199254740999
FILES = ("observations.json", "raw_af.json", "dossier.json", "proof_panel.png", "reproduce.pyz")


def dump(value):
    return json.dumps(value, allow_nan=False).encode("utf-8")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def synthetic_packet(index=1, *, faint=False, dynamical=False):
    identity = dict(release="Gaia DR4", source_id=str(SOURCE), event_id=f"SYNTHETIC:{SOURCE}:{index}")
    event = dict(start=10.0, peak=10.5, end=11.0, sign="dip", original_marked=1,
                 published_peak_fraction=0.1, time_system="BJD TCB minus 2455197.5")
    phot = dict(source_id=SOURCE, transit_id=TRANSIT, solution_id=SOLUTION, g_n_obs=8,
                phot_ccd_proc_flags=[128, None, 0], xp_ccd_info_flags=None,
                transit_acq_flags=64, transit_proc_flags=0)
    for band in ("g", "bp", "rp"):
        phot.update({f"{band}_obs_time": 10.5, f"{band}_mag": 16.8, f"{band}_flux": 90.0,
                     f"{band}_flux_error": 1.0, f"{band}_flux_over_error": 90.0})
    phot["bp_flux_error"] = None
    ast = dict(source_id=SOURCE, transit_id=TRANSIT, obs_time_tcb=[9007199254741001, None],
               scan_pos_angle=[3.5, None], centroid_pos_al=[0.1, None],
               centroid_pos_error_al=[0.01, None], parallax_factor_al=0.3,
               used_by_agis_al=[True, None], blended=False, multipeak=True, g_class=1,
               gates=[0, None], transit_acq_flags=64, ccd_proc_flags=[128, None])
    image = dict(source_id=SOURCE, transit_id=TRANSIT, scan_pos_angle=[3.5, None],
                 ccd_acq_flags=[0, None], n_samp_al=[5, None], n_samp_ac=[3, None],
                 sample_size_al=[58.9, None], sample_size_ac=[176.8, None],
                 sample_pos_al=[1.0, None], sample_pos_ac=[None], transit_acq_flags=64,
                 ra0=20.0, dec0=-3.0, shape_af=[1, None, 255], aocs_update=[1, None])
    field = dict(source_id=NEIGHBOR, ra=20.1, dec=-3.1, ref_epoch=2016.0, pmra=None,
                 pmdec=None, phot_g_mean_mag=19.0, bp_rp=None, parallax=None,
                 parallax_error=None, ruwe=None, ipd_frac_multi_peak=0,
                 phot_bp_mean_flux=None, phot_rp_mean_flux=None, phot_g_mean_flux=10.0,
                 ipd_gof_harmonic_amplitude=None, ipd_gof_harmonic_phase=None,
                 ag=None, ebpminrp=None, teff=None, logg=None)
    xpc = dict(source_id=SOURCE, transit_id=TRANSIT, solution_id=SOLUTION)
    for band in ("bp", "rp"):
        xpc[f"{band}_proc_flags"] = 0
        for group in ("treated_blending", "treated_contaminating", "untreated_blending",
                      "untreated_contaminating"):
            xpc[f"{band}_{group}_sources"] = None
            xpc[f"{band}_{group}_flux"] = None
    xpc.update(bp_untreated_blending_sources=[NEIGHBOR, None], bp_untreated_contaminating_sources=[],
               bp_untreated_blending_flux=1.5)
    nss = dict(source_id=SOURCE, solution_id=SOLUTION, solution_type="SYNTHETIC",
               period=2.1, period_error=None, correlations=[None, 0.1])
    all_ast = dict(source_id=SOURCE, solution_id=SOLUTION, component_ids=[NEIGHBOR, None])
    obs = dict(identity, coordinates_deg=[20.0, -3.0], event=event,
               asteroid={"state": "SYNTHETIC"}, provenance={"synthetic": True})
    for product, row in (("phot", phot), ("ast", ast), ("image", image), ("field", field),
                         ("xpc", xpc), ("nss", nss), ("all_source_astrometry", all_ast)):
        obs[product] = {"status": "RETURNED", "rows": [row]}
    af_row = dict(source_id=SOURCE, transit_id=TRANSIT, af_obs_time=[10.5, None],
                  af_flux=[50.0, None], af_flux_error=[0.5, None], phot_ccd_proc_flags=[128, None],
                  ccd_acq_flags=[0, None], ccd_proc_flags=[0, None], transit_acq_flags=64)
    af = dict(identity, status="RETURNED", rows=[] if faint else [af_row])
    dossier = dict(identity, asteroid_state="SYNTHETIC", ready_for_referee=True,
                   photometry={"fit_event_transits": [TRANSIT, None], "event_transits": [TRANSIT]},
                   ephemeris={"period_d": 2.1, "synthetic": True})
    if faint:
        obs["ast"] = {"status": "UNAVAILABLE", "unavailable": "SYNTHETIC missing CCDs", "rows": []}
    if dynamical:
        event.update(start=None, peak=None, end=None, sign="non_variable_dynamical",
                     published_peak_fraction=None, original_marked=None)
        dossier["photometry"] = {"unavailable": "No marked photometric event in intake"}
        del dossier["ephemeris"]
    return identity, obs, af, dossier


def build_run(folder, packets, *, corrupt=None):
    folder.mkdir()
    entries = []
    archive_path = folder / "stage2b_packets.tar.gz"
    with tarfile.open(archive_path, "w:gz") as archive:
        for index, (identity, obs, af, dossier) in enumerate(packets, start=1):
            directory = f"targets/{index:064x}"
            data = {
                "observations.json": dump(obs), "raw_af.json": dump(af), "dossier.json": dump(dossier),
                "proof_panel.png": b"SYNTHETIC PNG placeholder", "reproduce.pyz": b"SYNTHETIC replay placeholder",
            }
            note = "FAINT REGIME (G > 16.0): SYNTHETIC no AF rows.\n\n" if not af["rows"] else ""
            data["review.txt"] = (
                note + f"SYNTHETIC review of {SOURCE}, event {identity['event_id']}.\n"
                + "SHA-256  Relative file\n"
                + "".join(f"{digest(data[name])}  {name}\n" for name in FILES)
            ).encode("utf-8")
            hashes = {name: digest(raw) for name, raw in data.items()}
            if corrupt and index == corrupt[0]:
                hashes[corrupt[1]] = "f" * 64
            entries.append(dict(identity, directory=directory, files=hashes, ready_for_referee=True))
            for name, raw in data.items():
                member = tarfile.TarInfo(f"{directory}/{name}")
                member.size = len(raw)
                archive.addfile(member, io.BytesIO(raw))
    archive_bytes = archive_path.read_bytes()
    manifest_path = folder / "stage2b_manifest.json"
    manifest_path.write_bytes(dump(dict(
        schema_version=1, hash_algorithm="SHA-256", primary_key=["release", "source_id", "event_id"],
        requested=len(entries), packets=entries,
        archive={"name": archive_path.name, "bytes": len(archive_bytes), "sha256": digest(archive_bytes)},
    )))
    return archive_path, manifest_path


def table(out, name):
    return pq.read_table(out / f"{name}.parquet")


@pytest.mark.parametrize("member", ["observations.json", "raw_af.json", "dossier.json", "review.txt"])
def test_extract_archive_keeps_faint_packet_and_rejects_bad_hash(tmp_path, member):
    archive, manifest = build_run(tmp_path / "synthetic_run",
                                  [synthetic_packet(faint=True), synthetic_packet(2)],
                                  corrupt=(2, member))
    out = tmp_path / "shard"
    assert extract.extract_archive(archive, manifest, out, run="synthetic_run", loads=json.loads)
    [packet] = table(out, "packets").to_pylist()
    assert packet["source_id"] == SOURCE and packet["run"] == "synthetic_run"
    assert packet["event_id"] == f"SYNTHETIC:{SOURCE}:1"
    assert packet["directory"] == f"targets/{1:064x}"
    assert packet["archive_sha256"] == digest(archive.read_bytes())
    assert packet["review_txt_sha256"] == json.loads(manifest.read_bytes())["packets"][0]["files"]["review.txt"]
    assert packet["review_has_faint_note"] is True and packet["af_status"] == "RETURNED"
    assert "faint" in packet["af_unavailable"]
    assert packet["ast_status"] == "UNAVAILABLE"
    assert packet["ast_unavailable"] == "SYNTHETIC missing CCDs"
    assert packet["fit_event_transits"] == [TRANSIT, None]
    assert packet["event_transits"] == [TRANSIT]
    assert packet["ephemeris_unavailable"] is None
    assert json.loads(packet["ephemeris_json"]) == {"period_d": 2.1, "synthetic": True}
    assert table(out, "packets").schema.field("fit_event_transits").type == pa.list_(pa.int64())
    phot = table(out, "phot")
    assert phot.num_columns == 25
    assert phot.schema.field("transit_id").type == pa.int64()
    [photo] = phot.to_pylist()
    assert photo["transit_id"] == TRANSIT and photo["solution_id"] == SOLUTION
    assert photo["phot_ccd_proc_flags"] == [128, None, 0] and photo["xp_ccd_info_flags"] is None
    assert photo["bp_flux_error"] is None and photo["transit_acq_flags"] == 64
    assert table(out, "af").num_rows == table(out, "ast").num_rows == 0
    [image] = table(out, "image").to_pylist()
    assert image["shape_af"] == [1, None, 255] and "aocs_update" not in image
    assert image["sample_pos_al"] == [1.0, None]
    [neighbor] = table(out, "field").to_pylist()
    assert (neighbor["target_source_id"], neighbor["source_id"]) == (SOURCE, NEIGHBOR)
    xpc = table(out, "xpc")
    assert xpc.schema.field("bp_untreated_blending_sources").type == pa.list_(pa.int64())
    [crowding] = xpc.to_pylist()
    assert crowding["bp_untreated_blending_sources"] == [NEIGHBOR, None]
    assert crowding["bp_untreated_contaminating_sources"] == []
    [nss] = table(out, "nss").to_pylist()
    assert nss["period"] == 2.1 and nss["period_error"] is None
    assert json.loads(nss["row_json"])["solution_id"] == SOLUTION
    [all_ast] = table(out, "all_source_astrometry").to_pylist()
    assert json.loads(all_ast["row_json"])["component_ids"] == [NEIGHBOR, None]
    [prompt] = table(out, "prompts").to_pylist()
    assert str(SOURCE) not in prompt["template_text"]
    assert "{source_id}, event {event_id}" in prompt["template_text"]
    assert "{sha256}  proof_panel.png" in prompt["template_text"]
    assert prompt["packets"] == 1 and prompt["template_sha256"] == digest(prompt["template_text"].encode())
    [problem] = table(out, "problems").to_pylist()
    assert problem["directory"] == f"targets/{2:064x}"
    assert problem["problem"] == "member_sha256" and problem["member"] == member


def test_archive_mismatch_discards_all_staged_tables(tmp_path):
    archive, manifest = build_run(tmp_path / "synthetic_run", [synthetic_packet()])
    data = json.loads(manifest.read_bytes())
    data["archive"].update(sha256="0" * 64, bytes=data["archive"]["bytes"] + 1)
    manifest.write_bytes(dump(data))
    out = tmp_path / "shard"
    assert not extract.extract_archive(archive, manifest, out, run="synthetic_run", loads=json.loads)
    for name in extract.SCHEMAS.keys() - {"problems"}:
        assert table(out, name).num_rows == 0
    assert set(table(out, "problems")["problem"].to_pylist()) == {"archive_sha256", "archive_bytes"}


def test_truncated_gzip_is_rejected_even_with_matching_manifest(tmp_path):
    archive, manifest = build_run(tmp_path / "synthetic_run", [synthetic_packet()])
    truncated = archive.read_bytes()[:-4]
    archive.write_bytes(truncated)
    data = json.loads(manifest.read_bytes())
    data["archive"].update(sha256=digest(truncated), bytes=len(truncated))
    manifest.write_bytes(dump(data))
    out = tmp_path / "shard"
    assert not extract.extract_archive(archive, manifest, out, run="synthetic_run", loads=json.loads)
    assert table(out, "packets").num_rows == 0
    assert table(out, "problems")["problem"].to_pylist() == ["archive_error"]


@pytest.mark.parametrize(("product", "column", "bad_value"), [
    ("phot", "transit_id", float(TRANSIT)), ("phot", "g_n_obs", True),
    ("phot", "transit_acq_flags", 64.5), ("phot", "phot_ccd_proc_flags", [128.0]),
    ("field", "unexpected_column", 1), ("xpc", "bp_untreated_blending_sources", [float(NEIGHBOR)]),
])
def test_bad_row_schema_rejects_entire_packet(tmp_path, product, column, bad_value):
    packet = synthetic_packet()
    packet[1][product]["rows"][0][column] = bad_value
    archive, manifest = build_run(tmp_path / "synthetic_run", [packet])
    out = tmp_path / "shard"
    assert extract.extract_archive(archive, manifest, out, run="synthetic_run", loads=json.loads)
    assert table(out, "packets").num_rows == table(out, "af").num_rows == 0
    assert table(out, "image").num_rows == table(out, "prompts").num_rows == 0
    [problem] = table(out, "problems").to_pylist()
    assert problem["problem"] == "packet_schema" and column in problem["detail"]


def test_merge_keeps_repeated_source_and_groups_prompt_templates(tmp_path):
    src = tmp_path / "synthetic_source"
    src.mkdir()
    build_run(src / "synthetic_1", [synthetic_packet(1)])
    build_run(src / "synthetic_2", [synthetic_packet(2, dynamical=True)])
    out = tmp_path / "tables"
    assert extract.main(["--src", str(src), "--out", str(out), "--workers", "2",
                         "--expected-archives", "2"], loads=json.loads) == 0
    summary = json.loads((out / "summary.json").read_bytes())
    assert (summary["archives"], summary["packets"], summary["sources"], summary["problems"]) == (2, 2, 1, 0)
    assert summary["rows"]["phot"] == summary["rows"]["af"] == 2
    assert table(out, "phot")["source_id"].to_pylist() == [SOURCE, SOURCE]
    assert table(out, "af")["af_obs_time"].to_pylist() == [[10.5, None], [10.5, None]]
    assert table(out, "ast")["obs_time_tcb"].to_pylist() == [[9007199254741001, None]] * 2
    assert table(out, "ast")["used_by_agis_al"].to_pylist() == [[True, None]] * 2
    assert table(out, "packets")["run"].to_pylist() == ["synthetic_1", "synthetic_2"]
    [_, dynamical] = table(out, "packets").to_pylist()
    assert dynamical["event_peak"] is None and dynamical["event_transits"] is None
    assert dynamical["event_unavailable"] == dynamical["photometry_unavailable"]
    assert dynamical["ephemeris_json"] is None and dynamical["ephemeris_unavailable"]
    [prompt] = table(out, "prompts").to_pylist()
    assert prompt["packets"] == 2


def test_missing_archive_or_manifest_and_missing_run_make_cli_fail(tmp_path):
    src = tmp_path / "synthetic_source"
    src.mkdir()
    archive, _ = build_run(src / "synthetic_without_archive", [synthetic_packet(1)])
    _, manifest = build_run(src / "synthetic_without_manifest", [synthetic_packet(2)])
    archive.unlink()
    manifest.unlink()
    out = tmp_path / "tables"
    assert extract.main(["--src", str(src), "--out", str(out), "--workers", "2",
                         "--expected-archives", "3"], loads=json.loads) == 1
    assert table(out, "packets").num_rows == 0
    assert set(table(out, "problems")["problem"].to_pylist()) == {"missing_archive", "missing_manifest", "run_count"}


def test_manifest_packet_missing_from_archive(tmp_path):
    archive, manifest = build_run(tmp_path / "synthetic_run", [synthetic_packet(1)])
    _, other_manifest = build_run(tmp_path / "synthetic_other", [synthetic_packet(1), synthetic_packet(2)])
    data = json.loads(manifest.read_bytes())
    data["packets"].append(json.loads(other_manifest.read_bytes())["packets"][1])
    data["requested"] = 2
    manifest.write_bytes(dump(data))
    out = tmp_path / "shard"
    assert extract.extract_archive(archive, manifest, out, run="synthetic_run", loads=json.loads)
    assert table(out, "packets").num_rows == 1
    [problem] = table(out, "problems").to_pylist()
    assert problem["directory"] == f"targets/{2:064x}" and problem["problem"] == "missing_packet"


def test_cloud_listing_command_and_sibling_pairing_without_network(monkeypatch):
    root = "gs://synthetic-bucket/synthetic_prefix"
    archive = f"{root}/synthetic_run/stage2b_packets.tar.gz"
    manifest = f"{root}/synthetic_run/stage2b_manifest.json"
    lone = f"{root}/synthetic_missing/stage2b_manifest.json"

    def fake_run(command, **kwargs):
        assert command == ["gcloud", "--project", "your-gcp-project", "storage", "ls",
                           "--recursive", root + "/"]
        assert kwargs["check"] is True
        lines = [f"{root}/synthetic_run/:", archive, manifest, lone, f"{root}/nested/skip/{extract.ARCHIVE}"]
        return extract.subprocess.CompletedProcess(command, 0, stdout="\n".join(lines))

    monkeypatch.setattr(extract.subprocess, "run", fake_run)
    assert extract.discover(root + "/") == {
        "synthetic_run": {extract.ARCHIVE: archive, extract.MANIFEST: manifest},
        "synthetic_missing": {extract.MANIFEST: lone},
    }


def test_production_orjson_loader(tmp_path):
    pytest.importorskip("orjson", reason="production orjson is not installed in the offline test interpreter")
    src = tmp_path / "synthetic_source"
    src.mkdir()
    for i in (1, 2):
        build_run(src / f"synthetic_{i}", [synthetic_packet(i)])
    out = tmp_path / "tables"
    assert extract.main(["--src", str(src), "--out", str(out), "--workers", "2", "--expected-archives", "2"]) == 0
    assert table(out, "packets")["run"].to_pylist() == ["synthetic_1", "synthetic_2"]
    assert table(out, "phot")["source_id"].to_pylist() == [SOURCE, SOURCE]


def test_default_loader_is_resolved_in_worker(tmp_path, monkeypatch):
    src = tmp_path / "synthetic_source"
    src.mkdir()
    build_run(src / "synthetic_run", [synthetic_packet()])
    parent = get_ident()
    resolutions = []

    def loader():
        owner = get_ident()
        resolutions.append(owner)

        def loads(raw):
            assert get_ident() == owner != parent
            return json.loads(raw)

        return loads

    # Share the spy between isolated workers and the caller without requiring orjson.
    monkeypatch.setattr(extract, "ProcessPoolExecutor", ThreadPoolExecutor)
    monkeypatch.setattr(extract, "json_loader", loader)
    out = tmp_path / "tables"
    assert extract.main(["--src", str(src), "--out", str(out)]) == 0
    assert len(resolutions) == 2 and resolutions[0] == parent != resolutions[1]
    assert table(out, "phot")["source_id"].to_pylist() == [SOURCE]


def test_run_that_stopped_early_is_kept_and_noted(tmp_path):
    src = tmp_path / "synthetic_source"
    src.mkdir()
    _, manifest = build_run(src / "synthetic_partial", [synthetic_packet(1)])
    data = json.loads(manifest.read_bytes())
    data["requested"] = 40
    manifest.write_bytes(dump(data))
    out = tmp_path / "tables"
    assert extract.main(["--src", str(src), "--out", str(out), "--workers", "1"], loads=json.loads) == 0
    summary = json.loads((out / "summary.json").read_bytes())
    assert (summary["packets"], summary["problems"], summary["partial_runs"]) == (1, 0, 1)
    [note] = table(out, "problems").to_pylist()
    assert note["problem"] == extract.PARTIAL_RUN and "40 packets requested, 1 sealed" in note["detail"]


def test_manifest_with_more_packets_than_requested_is_rejected(tmp_path):
    archive, manifest = build_run(tmp_path / "synthetic_run", [synthetic_packet(1), synthetic_packet(2)])
    data = json.loads(manifest.read_bytes())
    data["requested"] = 1
    manifest.write_bytes(dump(data))
    out = tmp_path / "shard"
    assert not extract.extract_archive(archive, manifest, out, run="synthetic_run", loads=json.loads)
    assert table(out, "packets").num_rows == 0
    assert table(out, "problems")["problem"].to_pylist() == ["manifest_error"]


@pytest.mark.parametrize("product", ["nss", "all_source_astrometry"])
def test_repeated_header_row_is_a_missing_answer_not_data(tmp_path, product):
    packet = synthetic_packet()
    row = packet[1][product]["rows"][0]
    packet[1][product]["rows"] = [{name: name for name in row}]
    archive, manifest = build_run(tmp_path / "synthetic_run", [packet])
    out = tmp_path / "shard"
    assert extract.extract_archive(archive, manifest, out, run="synthetic_run", loads=json.loads)
    [kept] = table(out, "packets").to_pylist()
    assert table(out, product).num_rows == table(out, "problems").num_rows == 0
    assert kept[f"{product}_status"] == "UNAVAILABLE" and "header" in kept[f"{product}_unavailable"]
    assert table(out, "phot").num_rows == 1
