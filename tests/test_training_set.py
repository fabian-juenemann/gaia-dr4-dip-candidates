"""Synthetic, offline checks of the preregistered c1 source draw."""

import hashlib
from itertools import groupby
import json

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

from cat1 import controls, fetch_esa as esa, training_set as c1


MAG = (12.0, 13.0, 15.0, 17.0, 19.0)
CELL = controls.CELL_IDS
EPHEMERIS = dict(zip(controls.EPHEMERIS, (1800.0, 0.5, 0.99, 0.12), strict=True))


def source(cell, offset, mag):
    return dict(source_id=cell * CELL + offset, phot_g_mean_mag=mag)


def write_shard(folder, job, rows, status=None, *, endpoint=None):
    folder.mkdir(exist_ok=True, parents=True)
    if status is None:
        status = "RETURNED" if rows else "EMPTY"
    receipt = dict(product=job.product, query=job.sql, rows=len(rows), status=status)
    if endpoint is not None:
        receipt["endpoint"] = endpoint
    schema = esa.SCHEMAS[job.product].with_metadata({b"esa_receipt": esa.json_text(receipt).encode()})
    path = folder / (esa.request_shard_name(job, endpoint) if endpoint else c1.shard_name(job))
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    return path


@pytest.fixture(autouse=True)
def forbid_http(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("A training-set test tried to use HTTP")

    monkeypatch.setattr(requests.Session, "request", unexpected)


@pytest.fixture
def small(monkeypatch):
    monkeypatch.setattr(c1, "SIZE", 8)
    monkeypatch.setattr(c1, "PER_TYPE", 2)


def fill_pools(folder, candidates, *, reverse=False):
    pools = {}
    for label, _, key, count, job in c1.planned_pools(candidates):
        b, = key
        offset = 100 + b * 10 + (label == "REAL")
        size = count + 10 if label == "REAL" else max(128, count * 2 + 120)
        rows = [source(1000 + i, offset, MAG[b]) for i in range(size)]
        if label == "REAL":
            rows = [dict(row, **EPHEMERIS) for row in rows]
        write_shard(folder, job, rows[::-1] if reverse else rows)
        pools[label, key] = rows
    return pools


@pytest.mark.parametrize("esa_status,available,selected", [
    (None, ("obspm",), "obspm"),
    (esa.FAILED, ("obspm", "ari"), "ari"),
    ("EMPTY", ("ari",), "esa"),
    ("RETURNED", ("ari",), "esa"),
])
def test_draw_resolves_saved_tap_shards_in_endpoint_order(tmp_path, small, esa_status, available, selected):
    folder = tmp_path / "requests"
    candidates = [source(100, 1, MAG[2])]
    key = (2,)
    job = c1.training_pool_job("positive", key)
    paths = {}
    for endpoint in available + (("esa",) if esa_status else ()):
        status = esa_status if endpoint == "esa" else "RETURNED"
        row = dict(source(200, 1 + esa.TAP_CHAIN.index(endpoint), MAG[2]), **EPHEMERIS)
        paths[endpoint] = write_shard(folder, job, [row] if status == "RETURNED" else [], status,
                                      endpoint=endpoint)
    rows, manifest = c1.draw_sources(candidates, set(), folder)
    expected = pq.read_table(paths[selected])["source_id"].to_pylist()
    assert [row["source_id"] for row in rows] == expected
    pool, = [record for record in manifest["pools"] if record["label"] == "REAL"]
    assert pool["shard"] == paths[selected].name and pool["returned"] == len(expected)


def test_full_size_magnitude_proportions_determinism_and_no_cell_leakage(tmp_path):
    candidates = [source(120 + i, 1, mag) for i, mag in enumerate(MAG)]
    candidates += [source(120, i, MAG[0]) for i in range(2, 7)]
    first, second = tmp_path / "first", tmp_path / "second"
    pools = fill_pools(first, candidates)
    fill_pools(second, reversed(candidates), reverse=True)

    rows, manifest = c1.draw_sources(candidates, set(), first)
    assert (rows, manifest) == c1.draw_sources(reversed(candidates), set(), second)
    assert manifest["draw_complete"]
    assert manifest["seeds"] == {"draw": 20261210, "split": 20261211}
    assert manifest["numpy_version"] == np.__version__
    counts = manifest["drawn_counts"]
    assert counts["by_label"] == dict.fromkeys(c1.LABELS, 4000)
    assert counts["by_artefact_type"] == dict.fromkeys(c1.TYPES, 1000)
    assert counts["by_label_and_g_bin"] == {
        label: {0: 2400, 1: 400, 2: 400, 3: 400, 4: 400} for label in c1.LABELS
    }
    assert counts["by_artefact_type_and_g_bin"] == {
        kind: {0: 600, 1: 100, 2: 100, 3: 100, 4: 100} for kind in c1.TYPES
    }
    assert len({row["source_id"] for row in rows}) == len({row["item_id"] for row in rows}) == 12_000
    assert all(type(row["source_id"]) is int and row["source_id"] > 2**53 for row in rows)

    assignments, _ = c1.split_cells()
    parents = {row["source_id"] for batch in pools.values() for row in batch}
    for row in rows:
        cell = row["source_id"] // CELL
        assert cell not in range(120, 125)
        assert row["split"] == assignments[cell]
        assert row["source_id"] in parents
    assert counts["by_artefact_type_and_split"]["single_fov"] == {"train": 0, "validation": 0, "test": 1000}
    assert counts["by_split"]["test"] == sum(n["test"] for n in counts["by_label_and_split"].values())
    for label in ("REAL", "NO_DIP"):
        actual = counts["by_label_and_split"][label]
        assert [actual[split] / 4000 for split in c1.SPLITS] == pytest.approx((.70, .15, .15), abs=.035)
    for kind in c1.TYPES[:3]:
        actual = counts["by_artefact_type_and_split"][kind]
        assert [actual[split] / 1000 for split in c1.SPLITS] == pytest.approx((.70, .15, .15), abs=.05)
    for split in c1.SPLITS:
        for label in c1.LABELS:
            subset = [row for row in rows if row["split"] == split and row["planned_label"] == label]
            for b, fraction in enumerate((.6, .1, .1, .1, .1)):
                assert sum(row["magnitude_bin"] == b for row in subset) / len(subset) == pytest.approx(
                    fraction, abs=.055
                )
    for b in range(5):
        types = [row["artefact_type"] for row in rows if row["magnitude_bin"] == b
                 and row["artefact_type"] in c1.TYPES[:3]]
        assert len([kind for kind, _ in groupby(types)]) > 3


def test_largest_remainders_match_g_at_each_requested_size(small):
    candidates = [source(120, 1, MAG[0]), source(121, 1, MAG[0]), source(123, 1, MAG[1]),
                  source(123, 2, MAG[1]), source(123, 3, MAG[1]), source(123, 4, None)]
    ordinary, per_type, counts = c1.allocations(candidates)
    assert ordinary == {(0,): 3, (1,): 5}
    assert per_type == {(0,): 1, (1,): 1}
    assert counts == {(0,): 2, (1,): 3}


@pytest.mark.parametrize("b", [0, 4])
def test_tap_jobs_keep_control_quality_cuts_with_one_all_sky_pool_per_kind_and_bin(b):
    candidates = [source(cell, 1, MAG[b]) for cell in (120, 240, 360)]
    positive, shared = c1.pool_jobs(candidates)
    assert positive.sql == controls.pool_job("positive", (b,)).sql.replace("TOP 2000 ", "TOP 15000 ")
    negative = controls.pool_job("negative", (b, 120))
    assert shared.sql == negative.sql.replace("TOP 2000 ", "TOP 15000 ").replace(
        f"g.source_id >= {120 * CELL} AND g.source_id < {121 * CELL} AND ", "")
    assert shared.product == negative.product
    assert shared.key != negative.key
    edge = "g.phot_g_mean_mag < 13" if b == 0 else "g.phot_g_mean_mag >= 19"
    assert edge in shared.sql and edge in positive.sql
    for job in (positive, shared):
        assert job.params["MAXREC"] == 20_000
        row = source(603, 7, MAG[b])
        if job == positive:
            row.update(EPHEMERIS)
        body = json.dumps({"metadata": [{"name": key} for key in row], "data": [list(row.values())]})
        table, note = esa.decode(job, body.encode(), None)
        assert note is None
        assert table.to_pylist() == [row]


def test_entire_sky_is_split_first_with_fixed_seed_and_rounding():
    assignments, info = c1.split_cells()
    assert info["assigned_cells"] == {"train": 34406, "validation": 7373, "test": 7373}
    permutation = np.random.default_rng(20261211).permutation(49152).tolist()
    assert assignments == dict(zip(permutation, ["train"] * 34406 + ["validation"] * 7373 + ["test"] * 7373,
                                   strict=True))


def test_type4_shortfalls_do_not_change_all_sky_draws_or_refill_other_bins(tmp_path, small, monkeypatch):
    candidates = [source(120, 1, MAG[0]), source(120, 2, MAG[2])]
    original_split = c1.split_cells
    split, _ = original_split()
    test = next(cell for cell in split if split[cell] == "test")
    train = next(cell for cell in split if split[cell] == "train")
    jobs = {(label, key): job for label, _, key, _, job in c1.planned_pools(candidates)}
    for b in (0, 2):
        # The EB pool has ample test-cell sources in both bins. Only the NON_VARIABLE
        # test cells may supply type-4 hosts, and bin 2 has none.
        write_shard(tmp_path, jobs["REAL", (b,)], [
            dict(source(test, 100 + 50 * b + i, MAG[b]), **EPHEMERIS) for i in range(12)
        ])
        write_shard(tmp_path, jobs["NON_VARIABLE", (b,)], [
            source(test if b == 0 else train, 500 + 50 * b + i, MAG[b]) for i in range(12)
        ])
    rows, manifest = c1.draw_sources(candidates, set(), tmp_path)
    assert manifest["drawn_counts"]["by_artefact_type_and_g_bin"]["single_fov"] == {
        0: 1, 1: 0, 2: 0, 3: 0, 4: 0
    }
    assert [(s["artefact_type"], s["magnitude_bin"], s["missing"]) for s in manifest["shortfalls"]] == [
        ("single_fov", 2, 1)
    ]
    assert all(row["source_id"] % CELL >= 500 for row in rows if row["artefact_type"] == "single_fov")
    monkeypatch.setattr(c1, "SPLIT_SEED", 20261209)
    assert original_split()[0] != split
    other_rows, _ = c1.draw_sources(candidates, set(), tmp_path)

    def ordinary_hosts(draw):
        return [(r["source_id"], r["planned_label"], r["artefact_type"])
                for r in draw if r["artefact_type"] != "single_fov"]

    assert ordinary_hosts(rows) == ordinary_hosts(other_rows)


def test_exclusions_shortfalls_and_no_refill(tmp_path, small):
    candidates = [source(120, 1, MAG[0]), source(120, 2, MAG[2]), source(121, 1, None)]
    jobs = {(label, key): job for label, _, key, _, job in c1.planned_pools(candidates)}
    positive_rows = [dict(source(120, offset, MAG[0]), **EPHEMERIS) for offset in (1, 11, 12, 13)]
    positive_rows[2]["frequency"] = None
    excluded = {positive_rows[1]["source_id"], 120 * CELL + 20}
    write_shard(tmp_path, jobs["REAL", (0,)], positive_rows)
    write_shard(tmp_path, jobs["REAL", (2,)], [], esa.FAILED)
    write_shard(tmp_path, jobs["NON_VARIABLE", (0,)], [])
    write_shard(tmp_path, jobs["NON_VARIABLE", (2,)], [source(120, i, MAG[2]) for i in range(20, 26)])
    rows, manifest = c1.draw_sources(candidates, excluded, tmp_path)
    assert manifest["candidate_matching"]["missing_g"] == 1
    assert manifest["drawn_counts"]["by_label"] == {"REAL": 1, "NO_DIP": 4, "ARTEFACT": 1}
    assert sum(entry["missing"] for entry in manifest["artefact_type_shortfalls"]) == 7
    assert sum(entry["missing"] for entry in manifest["shortfalls"]) == 18
    assert {pool["status"] for pool in manifest["pools"]} == {"RETURNED", "EMPTY", esa.FAILED}
    assert all(entry["reason"] for entry in manifest["shortfalls"])
    assert not {row["source_id"] for row in rows} & (excluded | {row["source_id"] for row in candidates})
    assert all(row["magnitude_bin"] == 2 for row in rows if row["artefact_type"])


def test_no_candidate_magnitudes(tmp_path, small):
    candidates = [source(120, 1, None), source(120, 2, float("inf"))]
    rows, manifest = c1.draw_sources(candidates, set(), tmp_path)
    assert not rows and not manifest["pools"]
    assert manifest["candidate_matching"]["missing_g"] == 2
    assert [short["missing"] for short in manifest["shortfalls"]] == [8, 8, 8]


@pytest.mark.parametrize("broken", ["wrong_bin", "out_of_sky", "float_id", "duplicate", "receipt", "too_many"])
def test_invalid_shards_are_rejected(tmp_path, small, broken):
    candidates = [source(120, 1, MAG[0])]
    _, negative = c1.pool_jobs(candidates)
    row = source(120, 2, MAG[0])
    if broken == "wrong_bin":
        path = write_shard(tmp_path, negative, [source(121, 2, MAG[1])])
    elif broken == "out_of_sky":
        path = write_shard(tmp_path, negative, [source(49_152, 2, MAG[0])])
    elif broken == "too_many":
        path = write_shard(tmp_path, negative, [source(121, i, MAG[0]) for i in range(15_001)])
    elif broken == "duplicate":
        path = write_shard(tmp_path, negative, [row, row])
    else:
        path = write_shard(tmp_path, negative, [row])
        table = pq.read_table(path)
        if broken == "float_id":
            table = table.set_column(0, "source_id", pa.array([float(row["source_id"])]))
        else:
            receipt = esa.Shards.receipt(path)
            table = table.replace_schema_metadata({b"esa_receipt": esa.json_text(dict(receipt, query="other"))})
        pq.write_table(table, path)
    assert path.is_file()
    with pytest.raises(ValueError):
        c1.draw_sources(candidates, set(), tmp_path)


def test_full_cap_is_accepted(tmp_path):
    candidates = [source(120, 1, MAG[0])]
    _, negative = c1.pool_jobs(candidates)
    write_shard(tmp_path, negative, [source(i + 1000, 7, MAG[0]) for i in range(15_000)])
    rows, manifest = c1.draw_sources(candidates, set(), tmp_path)
    assert manifest["pool_limit"] == 15_000
    assert manifest["drawn_counts"]["by_label"] == {"REAL": 0, "NO_DIP": 4000, "ARTEFACT": 4000}
    assert {record["status"] for record in manifest["pools"]} == {"MISSING", "RETURNED"}
    assert len(rows) == 8000


@pytest.mark.parametrize("valid_ephemeris", [True, False])
def test_real_pool_sources_never_receive_nonvariable_labels(tmp_path, small, valid_ephemeris):
    candidates = [source(120, 1, MAG[0])]
    positive, shared = c1.pool_jobs(candidates)
    row = source(121, 2, MAG[0])
    eb = dict(row, **EPHEMERIS)
    if not valid_ephemeris:
        eb["frequency"] = None
    write_shard(tmp_path, positive, [eb])
    write_shard(tmp_path, shared, [row])
    rows, manifest = c1.draw_sources(candidates, set(), tmp_path)
    assert [r["planned_label"] for r in rows] == (["REAL"] if valid_ephemeris else [])
    assert manifest["pools"][1]["excluded_eb_overlap"] == 1


def exclusion_files(tmp_path, ids):
    a, b, c, d, e, f = ids
    files = ("campaign.parquet", "old01.csv", "old02.csv", "positive.csv", "negative.csv", "blind.json")
    pq.write_table(pa.table({"source_id": pa.array([a], type=esa.I)}), tmp_path / files[0])
    (tmp_path / files[1]).write_text(f"gaia_dr4_source_id\n{b}\n{b}\n", encoding="utf-8")
    (tmp_path / files[2]).write_text(f"gaia_dr4_source_id\n{c}\n", encoding="utf-8")
    (tmp_path / files[3]).write_text(f"source_id\n{d}\n", encoding="utf-8")
    (tmp_path / files[4]).write_text(f"source_id\n{e}\n", encoding="utf-8")
    (tmp_path / files[5]).write_text(json.dumps({"mapping": [{"code": "blind", "source_id": str(f)}]}),
                                     encoding="utf-8")
    return dict(zip(c1.EXCLUSION_ROLES, files, strict=True))


def exclusion_args(paths):
    return [arg for role, name in paths.items() for arg in (f"--exclude-{role}", name)]


def test_cli_round_trip_gates_event_eligibility_and_keeps_frozen_draw(tmp_path, small):
    candidates = [source(120, 1, MAG[0]), source(121, 1, MAG[2])]
    schema = pa.schema([("source_id", esa.I), ("phot_g_mean_mag", esa.F)])
    pq.write_table(pa.Table.from_pylist(candidates, schema=schema), tmp_path / "candidates.parquet")
    out = tmp_path / "training_set"
    folder = out / "esa" / "requests"
    plan_args = ["--data", str(tmp_path), "--candidates", "candidates.parquet"]
    assert c1.main(["plan", *plan_args]) == 0
    jobs = c1.pool_jobs(candidates)
    plan = json.loads((out / "pool_jobs.json").read_text())
    assert [entry["sql"] for entry in plan] == [job.sql for job in jobs]
    assert [entry["shard"] for entry in plan] == [c1.shard_name(job) for job in jobs]

    pools = fill_pools(folder, candidates)
    excluded = [pool[0]["source_id"] for pool in pools.values()]
    excluded += [pools["NON_VARIABLE", (0,)][i]["source_id"] for i in (1, 2)]
    paths = exclusion_files(tmp_path, excluded)
    assert c1.main(["draw", *plan_args, *exclusion_args(paths)]) == 0
    draw_manifest = json.loads((out / "draw_manifest.json").read_text())
    assert draw_manifest["exclusion_count"] == 6
    assert draw_manifest["exclusions"] == [
        {"role": role, "path": name, "rows": 2 if role == "table-01" else 1, "unique_ids": 1,
         "sha256": hashlib.sha256((tmp_path / name).read_bytes()).hexdigest()}
        for role, name in paths.items()
    ]
    drawn = pq.read_table(out / "private/draw.parquet").to_pylist()
    assert not set(excluded) & {row["source_id"] for row in drawn}
    assert len(drawn) == 24
    assert all(row["reference_time"] == 1800.0 for row in drawn if row["planned_label"] == "REAL")
    first_real = next(row["source_id"] for row in drawn if row["planned_label"] == "REAL")
    first_negative = next(row["source_id"] for row in drawn if row["planned_label"] == "NO_DIP")
    evidence = [
        dict(source_id=row["source_id"], n_marked=2,
             n_distinct_scans=1 if row["source_id"] == first_real else 2, mark_basis="WINDOW_ALL")
        for row in drawn if row["source_id"] != first_negative and row["planned_label"] != "ARTEFACT"
    ]
    pq.write_table(pa.Table.from_pylist(evidence), tmp_path / "events.parquet")
    known_colour = next(row["source_id"] for row in drawn if row["source_id"] != first_real)
    pq.write_table(pa.Table.from_pylist([dict(source_id=known_colour, bp_rp=1.5)]), tmp_path / "source.parquet")
    # A changed pool shard must not affect the frozen draw during build.
    write_shard(folder, jobs[0], [])
    assert c1.main(["build", "--data", str(tmp_path), "--events", "events.parquet",
                    "--metadata", "source.parquet"]) == 1
    items = pq.read_table(out / "private/items.parquet")
    assert items.schema == c1.ITEM_SCHEMA
    assert items["source_id"].to_pylist() == [
        row["source_id"] for row in drawn if row["source_id"] not in (first_real, first_negative)
    ]
    assert [row["bp_rp"] for row in items.to_pylist() if row["source_id"] == known_colour] == [1.5]
    assert items["bp_rp"].null_count == 21
    manifest = json.loads((out / "manifest.json").read_text())
    assert manifest["exclusions"] == draw_manifest["exclusions"]
    assert manifest["draw_complete"] and not manifest["complete"]
    assert manifest["counts"]["by_label"] == {"REAL": 7, "NO_DIP": 7, "ARTEFACT": 8}
    assert {gap["stage"] for gap in manifest["shortfalls"]} == {"event_eligibility"}
    assert manifest["missing_values"]["bp_rp"] == {"No source metadata row supplied.": 21}


@pytest.mark.parametrize("source_id", [float(120 * CELL + 1), -5, None])
def test_invalid_ids_in_exclusions_are_rejected(tmp_path, source_id):
    path = tmp_path / "exclusions.parquet"
    pq.write_table(pa.table({"source_id": [source_id]}), path)
    with pytest.raises(ValueError):
        c1.read_exclusion_ids(path)


@pytest.mark.parametrize("sid", ["16888498602639361.0", "1e9", "9223372036854775808", "-5"])
def test_invalid_csv_exclusion_ids(tmp_path, sid):
    path = tmp_path / "exclude.csv"
    path.write_text(f"source_id\n{sid}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="decimal int64"):
        c1.read_exclusion_ids(path)


@pytest.mark.parametrize("sid", [str(120 * CELL + 1), float(120 * CELL + 1), True, -5, 2**63])
def test_invalid_direct_draw_exclusion_ids(tmp_path, sid):
    with pytest.raises(ValueError, match="positive int64"):
        c1.draw_sources([], [sid], tmp_path)


@pytest.mark.parametrize("key", [[], {"mapping": {}}, {"mapping": [1]},
                                 {"mapping": [{"source_id": 120 * CELL + 1}]}])
def test_malformed_blind_key_is_rejected(tmp_path, key):
    path = tmp_path / "key.json"
    path.write_text(json.dumps(key), encoding="utf-8")
    with pytest.raises(ValueError, match="JSON blind key|decimal int64"):
        c1.read_exclusion_ids(path)


@pytest.mark.parametrize("role", c1.EXCLUSION_ROLES)
def test_draw_requires_each_exclusion_category(tmp_path, capsys, role):
    paths = {other: f"{other}.csv" for other in c1.EXCLUSION_ROLES if other != role}
    with pytest.raises(SystemExit) as exc:
        c1.main(["draw", "--data", str(tmp_path), "--candidates", "candidate.parquet", *exclusion_args(paths)])
    assert exc.value.code == 2
    assert f"draw requires --exclude-{role}" in capsys.readouterr().err


@pytest.mark.parametrize("problem", ["empty", "reused"])
def test_exclusion_categories_require_nonempty_separate_files(tmp_path, problem):
    paths = exclusion_files(tmp_path, range(1, 7))
    if problem == "empty":
        (tmp_path / paths["table-02"]).write_text("gaia_dr4_source_id\n", encoding="utf-8")
    else:
        paths["table-02"] = paths["table-01"]
    with pytest.raises(ValueError, match="Empty exclusion file|already supplied"):
        c1.read_exclusions(tmp_path, paths)


@pytest.mark.parametrize("unsafe", [".gcs-worker-key.json", "sub/ACCESS_TOKENS.DB", ".gcloud-copy/x",
                                    ".env", "sub/.ENV.local", "../outside.parquet"])
def test_data_path_rejects_credential_names_and_escapes(tmp_path, unsafe):
    # Never create or open any credential-like files.
    with pytest.raises(ValueError, match="Credential paths|under the data folder"):
        c1.data_path(tmp_path, unsafe)
    assert c1.data_path(tmp_path, "allowed.parquet") == tmp_path.resolve() / "allowed.parquet"


def test_read_candidates_g_mag_fallback(tmp_path):
    path = tmp_path / "candidates.parquet"
    pq.write_table(pa.table({"source_id": [120 * CELL + 1], "g_mag": [19.0]}), path)
    assert c1.read_candidates(path) == [source(120, 1, 19.0) | {"g_mag": 19.0}]


@pytest.mark.parametrize(("label", "marks", "scans", "basis", "reason"), [
    ("REAL", 2, 2, "WINDOW_TOP_N", "positive-control marking"),
    ("REAL", 0, 0, "WINDOW_ALL", "positive-control marking"),
    ("NO_DIP", 1, 1, "GLOBAL_TOP_N", "negative-control marking"),
    ("NO_DIP", 0, 0, "WINDOW_ALL", "negative-control marking"),
    ("NO_DIP", 1, 2, "WINDOW_ALL", "inconsistent"),
    ("NO_DIP", 2, 0, "WINDOW_ALL", "inconsistent"),
    ("REAL", None, 2, "WINDOW_ALL", "inconsistent"),
    ("NO_DIP", 1, 1, "WINDOW_FEWER", None),
    ("NO_DIP", 1, 1, "WINDOW_TOP_N", None),
])
def test_event_failure_preserves_existing_control_marking_rules(label, marks, scans, basis, reason):
    failure = c1.event_failure(label, dict(n_marked=marks, n_distinct_scans=scans, mark_basis=basis))
    if reason is None:
        assert failure is None
    else:
        assert reason in failure


@pytest.fixture
def staged_build(tmp_path):
    out = tmp_path / "training_set"
    private = out / "private"
    private.mkdir(parents=True)
    sid = 121 * CELL + 1
    row = dict(source_id=sid, planned_label="REAL", magnitude_bin=0, g_mag=12.0, item_id="test", split="train")
    draw = private / "draw.parquet"
    pq.write_table(pa.Table.from_pylist([row], schema=c1.DRAW_SCHEMA), draw)
    (out / "draw_manifest.json").write_text(json.dumps({"draw_sha256": c1.sha256(draw), "shortfalls": []}),
                                           encoding="utf-8")
    pq.write_table(pa.Table.from_pylist([dict(source_id=sid, n_marked=2, n_distinct_scans=2,
                                               mark_basis="WINDOW_ALL")]), tmp_path / "events.parquet")
    return out, draw, sid, ["build", "--data", str(tmp_path), "--events", "events.parquet"]


def test_build_rejects_modified_frozen_draw(staged_build, capsys):
    out, draw, _, args = staged_build
    with draw.open("ab") as stream:
        stream.write(b"changed")
    with pytest.raises(SystemExit) as exc:
        c1.main(args)
    assert exc.value.code == 2
    assert "Private draw does not match" in capsys.readouterr().err
    assert not (out / "private/items.parquet").exists()


@pytest.mark.parametrize("invalid", [[], {"shortfalls": []}, {}, {"shortfalls": {}}, {"shortfalls": [0]},
                                    {"shortfalls": [], "draw_sha256": None}])
def test_build_reports_malformed_manifest(staged_build, capsys, invalid):
    out, draw, _, args = staged_build
    if isinstance(invalid, dict) and invalid != {"shortfalls": []}:
        invalid = {"draw_sha256": c1.sha256(draw), **invalid}
    (out / "draw_manifest.json").write_text(json.dumps(invalid), encoding="utf-8")
    with pytest.raises(SystemExit) as exc:
        c1.main(args)
    assert exc.value.code == 2
    assert "Invalid draw manifest" in capsys.readouterr().err


@pytest.mark.parametrize("metadata", [None, float("nan"), float("inf")])
def test_build_reports_missing_colour_without_imputation(staged_build, tmp_path, metadata):
    out, _, sid, args = staged_build
    if metadata is None:
        reason = "No source metadata file supplied."
    else:
        pq.write_table(pa.table({"source_id": [sid], "bp_rp": [metadata]}), tmp_path / "source.parquet")
        args += ["--metadata", "source.parquet"]
        reason = "Source metadata has no finite BP minus RP."
    assert c1.main(args) == 0
    assert pq.read_table(out / "private/items.parquet")["bp_rp"].to_pylist() == [None]
    manifest = json.loads((out / "manifest.json").read_text())
    assert manifest["missing_values"]["bp_rp"] == {reason: 1}


@pytest.mark.parametrize("reader", [c1.read_candidates, c1.read_exclusion_ids])
def test_duplicate_parquet_columns_raise_value_error(tmp_path, reader):
    path = tmp_path / "duplicate.parquet"
    pq.write_table(pa.Table.from_arrays([pa.array([120 * CELL + 1])] * 2, names=["source_id", "source_id"]), path)
    with pytest.raises(ValueError, match="duplicate Parquet columns"):
        reader(path)


def test_build_reports_duplicate_event_columns(staged_build, tmp_path, capsys):
    _, _, _, args = staged_build
    path = tmp_path / "events.parquet"
    events = pq.read_table(path)
    pq.write_table(events.append_column("n_marked", events["n_marked"]), path)
    with pytest.raises(SystemExit) as exc:
        c1.main(args)
    assert exc.value.code == 2
    assert "duplicate Parquet columns" in capsys.readouterr().err
