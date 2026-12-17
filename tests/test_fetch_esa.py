"""Offline tests with synthetic Gaia-like rows and a fake requests session."""

from base64 import b64encode
import io
import json
import runpy
import sys
from concurrent.futures import ThreadPoolExecutor
from struct import pack
from threading import Barrier, Lock
from xml.sax.saxutils import escape
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests

from cat1 import events, fetch_esa as esa, fetch_routed


# Synthetic IDs above the exact range of IEEE 754 doubles, not real targets.
SID = 5_000_000_000_000_000_001
TID = 100_000_000_000_000_003


def json_body(columns, rows, **extra):
    return json.dumps({"metadata": [{"name": name} for name in columns],
                       "data": rows, **extra}).encode()


class Raw(io.BytesIO):
    def read1(self, size, *, decode_content=False):
        assert decode_content is False
        return super().read1(size)


class Response:
    def __init__(self, body=b"", code=200, *, length=True, **headers):
        self.raw = Raw(body)
        self.status_code = code
        self.headers = {"Content-Length": str(len(body))} if length else {}
        self.headers.update(headers)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.raw.close()


class Session:
    def __init__(self, *answers):
        self.answers = iter(answers)
        self.calls = []

    def request(self, method, url, **kwargs):
        assert method == ("GET" if url.startswith("https://gaia.aip.de/") else "POST")
        assert kwargs["stream"] is True
        assert kwargs["allow_redirects"] is False
        self.calls.append((url, kwargs["data"]))
        answer = next(self.answers, None)
        if isinstance(answer, Exception):
            raise answer
        assert answer is not None, "Unexpected HTTP call"
        return answer


class FixtureClient(esa.Client):
    # Exercise historical decoders and retry behavior against an explicit fake transport only.
    def permits_request(self, job, **kwargs):
        assert self.session is not None and not isinstance(self.session, requests.Session)
        return True


def client(session, maximum=100000, endpoints="esa"):
    delays = []
    return FixtureClient(maximum, session=session, sleep=delays.append, endpoints=endpoints), delays


@pytest.mark.parametrize("target", [esa.tap_job("source", (SID,)), esa.tap_job("veb", (SID,)),
                                    esa.tap_job("field", (SID,), (15.0, -25.0)), esa.tap_job("sso", (TID,)),
                                    esa.Job("phot", (SID,)), esa.Job("phot", (SID,), endpoint="aip")])
def test_targeted_gaia_requests_emit_no_bytes(target):
    session = Session()
    archive = esa.Client(100_000, session=session)
    reply = archive.send(target)
    assert reply.missing and "Targeted Gaia archive request disabled" in reply.reason
    assert not session.calls


def test_only_canonical_target_free_tap_jobs_reach_transport_by_default():
    from dataclasses import replace

    from cat1 import controls

    session = Session(Response())
    archive = esa.Client(100_000, session=session)
    job = esa.tap_job("gaia_gap")
    assert archive.send(job).code == 200
    assert archive.send(replace(job, sql=f"{job.sql} /* {SID} */")).missing
    for job in (controls.pool_job("positive", (2,)), controls.pool_job("negative", (2, SID // controls.CELL_IDS))):
        for endpoint in ("esa", "ari", "obspm"):
            assert archive.send(replace(job, endpoint=endpoint)).missing
    assert len(session.calls) == 1


def test_independent_control_tap_requires_recorded_go_and_canonical_query(monkeypatch):
    from dataclasses import replace

    from cat1 import controls

    session = Session(Response(), Response())
    archive = esa.Client(100_000, session=session)
    jobs = [controls.pool_job("positive", (2,)), controls.pool_job("negative", (2, 1))]
    assert all(archive.send(job, allow_non_candidate_control_tap=True).missing for job in jobs)
    assert not session.calls
    monkeypatch.setitem(esa.egress.OWNER_GO, "gaia_tap_candidate", object())
    monkeypatch.setattr(esa.egress, "require_owner_go", lambda purpose: None)
    for job in jobs:
        assert archive.send(job, allow_non_candidate_control_tap=True).code == 200
        assert archive.send(replace(job, sql=f"{job.sql} /* {SID} */"), allow_non_candidate_control_tap=True).missing
    assert len(session.calls) == len(jobs)
    for url, form in session.calls:
        req = requests.Request("POST", url, data=form).prepare()
        assert str(SID) not in req.url and str(SID) not in req.body


def source_body(sid=SID):
    return json_body(esa.SOURCE_COLUMNS, [[sid, 15.0, -25.0] + [None] * (len(esa.SOURCE_COLUMNS) - 3)])


def epoch_body(product, sid=SID, tid=TID, *, packed=False, extra=None):
    fields = esa.SCHEMAS[product].names
    data = dict.fromkeys(fields)
    data.update(source_id=sid, transit_id=tid)
    if product == "phot":
        data.update(g_flux=1.5, phot_ccd_proc_flags=[0, 128])
    if extra:
        data.update(extra)
    if packed:
        data = {name: value if name == "source_id" else [value, value]
                for name, value in data.items()}
        data["transit_id"] = [tid, str(int(tid) + 2)]
    return json_body(data.keys(), [list(data.values())])


def zip_body(body):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("synthetic.json", body)
    return buffer.getvalue()


def write_rows(path, rows, fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=pa.schema(fields)), path)


def candidates(path, ids, link=(None, None)):
    fields = [("source_id", esa.I), ("packet_run", esa.S), ("packet_directory", esa.S)]
    write_rows(path / "candidates" / "candidates.parquet",
               [dict(zip((name for name, _ in fields), (sid, *link))) for sid in ids], fields)


def output(path, product):
    return pq.read_table(path / "esa" / f"{product}.parquet")


@pytest.mark.parametrize(("product", "values"), [
    ("spurious_signal", dict(phot_g_scanangle_sig24=7.5, phot_g_corr_exf=-.8)),
    ("all_source_photometry", dict(phot_proc_flag=2)),
])
def test_artefact_tap_select_projects_only_consumed_columns(product, values):
    job = esa.tap_job(product, (SID,))
    full_row = dict.fromkeys(esa.SCHEMAS[product].names) | values | {
        "source_id": SID, "solution_id": SID + 7,
    }
    projection, source = job.sql.removeprefix("SELECT ").split(" FROM ", 1)
    assert source == f"gaiadr4.{product} WHERE source_id IN ({SID})"
    selected = list(full_row) if projection == "*" else projection.split(",")
    schema, rows, _ = esa.project(job, dict.fromkeys(selected, {}),
                                  [{name: full_row[name] for name in selected}])
    assert selected == schema.names == esa.SCHEMAS[product].names
    assert rows == [{name: full_row[name] for name in selected}]


@pytest.mark.parametrize("product", ["spurious_signal", "all_source_photometry"])
def test_legacy_sources_fetch_artefact_input(tmp_path, product):
    candidates(tmp_path, [SID])
    fields = esa.SCHEMAS[product].names
    session = Session(Response(json_body(fields, [[SID, *([None] * (len(fields) - 1))]])))
    archive, _ = client(session)
    esa.sources(tmp_path, archive, only=(product,), bucket_only=False)
    assert len(session.calls) == 1
    assert output(tmp_path, product)["source_id"].to_pylist() == [SID]


@pytest.mark.parametrize("sid", [SID, str(SID)])
def test_lossless_ids_and_packed_datalink(sid):
    body = zip_body(epoch_body("phot", sid=sid, packed=True))
    session = Session(Response(body))
    archive, _ = client(session)
    table, log, code = esa.fetch(archive, esa.Job("phot", (SID,)))
    assert code == 200 and log["status"] == "RETURNED"
    assert log["sha256"] == esa.hashlib.sha256(body).hexdigest()
    assert table.schema == esa.SCHEMAS["phot"]
    assert table.column("source_id").to_pylist() == [SID, SID]
    assert table.column("transit_id").to_pylist() == [TID, TID + 2]
    assert table.column("phot_ccd_proc_flags").to_pylist() == [[0, 128], [0, 128]]
    assert session.calls[0][1]["ID"] == str(SID)
    assert session.calls[0][1]["VALID_DATA"] == "false"


@pytest.mark.parametrize("sid", [SID + 1, float(SID), True])
def test_datalink_rejects_bad_source(sid):
    archive, _ = client(Session(Response(epoch_body("phot", sid=sid))))
    table, log, _ = esa.fetch(archive, esa.Job("phot", (SID,)))
    assert not table.num_rows and log["status"] == esa.FAILED
    assert "source_id" in log["reason"]


def test_datalink_rejects_unexpected_column():
    body = epoch_body("ast", extra={"unexpected": 0})
    archive, _ = client(Session(Response(body)))
    _, log, _ = esa.fetch(archive, esa.Job("ast", (SID,)))
    assert log["status"] == esa.FAILED
    assert "unexpected ['unexpected']" in log["reason"]


def test_known_astrometry_extras_are_projected_out():
    body = epoch_body("ast", extra={"ra0": 15, "solution_id": str(SID)})
    archive, _ = client(Session(Response(body)))
    table, log, _ = esa.fetch(archive, esa.Job("ast", (SID,)))
    assert log["status"] == "RETURNED" and table.num_rows == 1
    assert table.schema == esa.SCHEMAS["ast"]


def test_retry_and_backoff_preserve_exact_tap_id():
    session = Session(requests.ConnectionError("synthetic reset"),
                      Response(b"rate limit", 429, **{"Retry-After": "3"}),
                      Response(b"temporary", 501), Response(source_body()))
    archive, delays = client(session)
    table, log, code = esa.fetch(archive, esa.tap_job("source", (SID,)))
    assert code == 200 and log["status"] == "RETURNED"
    assert delays == [1, 3, 4]
    assert log["bytes"] == len(b"rate limittemporary") + len(source_body())
    assert table.column("source_id").to_pylist() == [SID]
    assert all(str(SID) in params["QUERY"] for _, params in session.calls)


def test_retry_exhausted_logs_failure():
    session = Session(*(Response(b"temporary outage", 503) for _ in range(esa.TRIES)))
    archive, delays = client(session)
    table, log, code = esa.fetch(archive, esa.tap_job("source", (SID,)))
    assert code == 503 and not table.num_rows and log["status"] == esa.FAILED
    assert len(session.calls) == esa.TRIES and len(delays) == esa.TRIES - 1
    assert "after 6 attempts" in log["reason"]


@pytest.mark.parametrize("body, reason", [
    (b'<VOTABLE xmlns="http://www.ivoa.net/xml/VOTable/v1.3"><RESOURCE>'
     b'<INFO name="QUERY_STATUS" value="ERROR">Unknown DR4 table</INFO></RESOURCE></VOTABLE>',
     "Unknown DR4 table"),
    (b'{"status":"ERROR","message":"Unknown DR4 column","metadata":[],"data":[]}', "Unknown DR4 column"),
    (b'{"error":"Bad ADQL"}', "Bad ADQL"),
    (b'{"info":[{"name":"QUERY_STATUS","value":"OVERFLOW"}],"metadata":[],"data":[]}', "OVERFLOW"),
])
def test_tap_error_documents(body, reason):
    session = Session(Response(body))
    archive, _ = client(session)
    table, log, _ = esa.fetch(archive, esa.tap_job("source", (SID,)))
    assert log["status"] == esa.FAILED and reason in log["reason"]
    assert not table.num_rows and len(session.calls) == 1


def test_tap_limit_reached_fails_instead_of_accepting_partial_rows(monkeypatch):
    monkeypatch.setattr(esa, "MAXREC", 2)
    body = json_body(esa.SOURCE_COLUMNS, [[sid] + [None] * (len(esa.SOURCE_COLUMNS) - 1)
                                          for sid in (SID, SID + 1)])
    archive, _ = client(Session(Response(body)))
    table, log, _ = esa.fetch(archive, esa.tap_job("source", (SID, SID + 1)))
    assert not table.num_rows and log["status"] == esa.FAILED
    assert "row limit reached" in log["reason"]


def test_float_id_metadata_fails_even_for_empty_results():
    body = json.dumps({"metadata": [{"name": name, "datatype": "double"}
                                    for name in esa.SOURCE_COLUMNS], "data": []}).encode()
    archive, _ = client(Session(Response(body)))
    _, log, _ = esa.fetch(archive, esa.tap_job("source", (SID,)))
    assert log["status"] == esa.FAILED and "non-integer ID datatype" in log["reason"]


def test_tap_foreign_source_and_truncated_body():
    truncated = Response(b"{}", length=False, **{"Content-Length": "3"})
    archive, delays = client(Session(truncated, Response(source_body(SID + 1))))
    table, log, _ = esa.fetch(archive, esa.tap_job("source", (SID,)))
    assert not table.num_rows and log["status"] == esa.FAILED
    assert delays == [1] and "Foreign or missing source_id" in log["reason"]


def test_completed_requests_and_empty_shards_resume_without_http(tmp_path):
    candidates(tmp_path, [SID])
    session = Session(Response(source_body()), Response(json_body(esa.SCHEMAS["phot"].names, [])))
    archive, _ = client(session)
    esa.sources(tmp_path, archive, {"source", "phot"}, bucket_only=False)
    offline, _ = client(Session())
    summary = esa.sources(tmp_path, offline, {"source", "phot"}, bucket_only=False)
    assert summary["requests"] == {"RETURNED": 1, "EMPTY": 1, "FAILED": 0}
    assert summary["bytes_this_run"] == 0
    assert output(tmp_path, "source").column("source_id").to_pylist() == [SID]
    assert output(tmp_path, "phot").num_rows == 0
    assert output(tmp_path, "log").num_rows == 2


def test_resume_merges_legacy_ast_request_shard_with_typed_null_position(tmp_path):
    candidates(tmp_path, [SID, SID + 1])
    column = "calculated_pos_al"
    archive, _ = client(Session(
        Response(epoch_body("ast", extra={"scan_pos_angle": [12.5]})),
        Response(epoch_body("ast", SID + 1, TID + 1, extra={column: [13.]})),
    ))
    parts = esa.Shards(tmp_path / "esa", archive)
    legacy = parts.run(esa.Job("ast", (SID,)))
    esa.write_table(legacy, pq.read_table(legacy).drop([column]))
    parts.run(esa.Job("ast", (SID + 1,)))
    legacy_before = legacy.read_bytes()

    session = Session()
    offline, _ = client(session)
    summary = esa.sources(tmp_path, offline, {"ast"}, bucket_only=False)
    assert not session.calls and summary["bytes_this_run"] == 0
    assert summary["requests"] == {"RETURNED": 2, "EMPTY": 0, "FAILED": 0}
    assert legacy.read_bytes() == legacy_before
    merged = output(tmp_path, "ast")
    assert merged.schema.equals(esa.SCHEMAS["ast"])
    assert merged.schema.field(column).metadata == esa.SCHEMAS["ast"].field(column).metadata
    assert merged.select(["source_id", "transit_id", "scan_pos_angle", column]).to_pylist() == [
        dict(source_id=SID, transit_id=TID, scan_pos_angle=[12.5], calculated_pos_al=None),
        dict(source_id=SID + 1, transit_id=TID + 1, scan_pos_angle=None, calculated_pos_al=[13.]),
    ]


def test_merge_pads_multiple_optional_columns_in_schema_order(tmp_path, monkeypatch):
    # Simulate another optional astrometry column without changing the product schema.
    optional = ("calculated_pos_al", "scan_pos_angle")
    monkeypatch.setitem(esa.EPOCH_OPTIONAL, "ast", optional)
    archive, _ = client(Session(Response(epoch_body("ast", extra={"centroid_pos_al": [12.5]}))))
    shards = esa.Shards(tmp_path, archive)
    path = shards.run(esa.Job("ast", (SID,)))
    canonical = pq.read_table(path)
    esa.write_table(path, canonical.drop(list(optional)))

    shards.merge("ast", [path])

    merged = pq.read_table(tmp_path / "ast.parquet")
    assert merged.schema.equals(esa.SCHEMAS["ast"])
    for column in optional:
        assert merged.schema.field(column).metadata == esa.SCHEMAS["ast"].field(column).metadata
    assert merged.to_pylist() == canonical.to_pylist()


@pytest.mark.parametrize("length", [True, False])
def test_volume_stop_saves_finished_work_and_resumes(tmp_path, length):
    candidates(tmp_path, [SID])
    source = source_body()
    names = esa.SCHEMAS["nss"].names[:-1]
    nss = json_body(names, [[SID, SID + 1, "synthetic", 4.0, 0.1]])
    session = Session(Response(source), Response(nss, length=length))
    archive, _ = client(session, maximum=len(source) + 20)
    with pytest.raises(esa.VolumeStop, match="--max-gb"):
        esa.sources(tmp_path, archive, {"source", "nss"}, bucket_only=False)
    assert archive.budget.used <= len(source) + 20
    assert output(tmp_path, "source").num_rows == 1
    assert output(tmp_path, "nss").num_rows == 0
    assert sorted(output(tmp_path, "log").column("status").to_pylist()) == ["FAILED", "RETURNED"]
    next_session = Session(Response(nss))
    resume, _ = client(next_session)
    esa.sources(tmp_path, resume, {"source", "nss"}, bucket_only=False)
    assert len(next_session.calls) == 1
    row = output(tmp_path, "nss").to_pylist()[0]
    assert row["solution_id"] == SID + 1 and json.loads(row["row_json"])["source_id"] == SID


@pytest.mark.filterwarnings("ignore:'cat1.fetch_esa' found in sys.modules:RuntimeWarning")
def test_fetch_esa_module_reports_routed_volume_stop(tmp_path, monkeypatch, capsys):
    def stopped_route(data, client):
        client.budget.stopped = True
        return fetch_routed.esa.Shards(data / "esa", client).finish()

    monkeypatch.setattr(fetch_routed, "candidate_sources", stopped_route)
    monkeypatch.setattr(sys, "argv", ["fetch_esa", "candidate-sources", "--data", str(tmp_path)])
    with pytest.raises(SystemExit) as exc:
        runpy.run_module("cat1.fetch_esa", run_name="__main__", alter_sys=True)
    assert exc.value.code == 2
    assert "Download stopped at --max-gb budget" in capsys.readouterr().err
    assert json.loads((tmp_path / "esa/summary.json").read_bytes())["volume_stopped"] is True
    assert pq.read_metadata(tmp_path / "esa/log.parquet").num_rows == 0


def test_exact_budget_saves_last_full_body_and_stops_before_next_request(tmp_path):
    candidates(tmp_path, [SID])
    body = source_body()
    session = Session(Response(body))
    archive, _ = client(session, maximum=len(body))
    with pytest.raises(esa.VolumeStop, match="--max-gb"):
        esa.sources(tmp_path, archive, {"source", "nss"}, bucket_only=False)
    assert len(session.calls) == 1
    assert output(tmp_path, "source").num_rows == 1
    assert output(tmp_path, "nss").num_rows == 0


def test_six_parallel_datalink_requests_use_the_same_budget(tmp_path):
    candidates(tmp_path, range(SID, SID + esa.WORKERS))
    barrier = Barrier(esa.WORKERS, timeout=5)
    lock = Lock()
    seen = []

    class ParallelSession:
        def request(self, method, url, *, data, **kwargs):
            assert url == esa.DATALINK
            sid = int(data["ID"])
            with lock:
                seen.append(sid)
            barrier.wait()
            return Response(epoch_body("phot", sid=sid))

    maximum = sum(len(epoch_body("phot", sid=sid)) for sid in range(SID, SID + esa.WORKERS))
    archive, _ = client(ParallelSession(), maximum)
    esa.sources(tmp_path, archive, {"phot"}, bucket_only=False)
    assert sorted(seen) == list(range(SID, SID + esa.WORKERS))
    assert output(tmp_path, "phot").num_rows == esa.WORKERS
    assert archive.budget.used == maximum


@pytest.mark.parametrize("status", [200, 404])
def test_missing_table_does_not_discard_other_products(tmp_path, status):
    candidates(tmp_path, [SID])
    session = Session(Response(b'<VOTABLE><RESOURCE><INFO name="QUERY_STATUS" value="ERROR">'
                               b'Table gaiadr4.gaia_gap not found</INFO></RESOURCE></VOTABLE>', status),
                      Response(epoch_body("af")))
    archive, _ = client(session)
    summary = esa.sources(tmp_path, archive, {"gaia_gap", "af"}, bucket_only=False)
    assert summary["requests"] == {"RETURNED": 1, "EMPTY": 0, "FAILED": 1}
    assert output(tmp_path, "af").num_rows == 1
    logs = {row["product"]: row for row in output(tmp_path, "log").to_pylist()}
    assert "gaia_gap not found" in logs["gaia_gap"]["reason"]


def test_cli_accepts_data_before_subcommand_and_returns_failure_after_merge(tmp_path, monkeypatch):
    candidates(tmp_path, [SID])
    session = Session(Response(source_body()), Response(b'{"error":"Unknown table"}'))
    archive, _ = client(session)
    monkeypatch.setattr(esa, "Client", lambda maximum: archive)
    args = ["--data", str(tmp_path), "sources", "--only", "source,gaia_gap", "--limit", "1",
            "--allow-selective-network"]
    assert esa.main(args) == 1
    assert output(tmp_path, "source").num_rows == 1
    assert output(tmp_path, "gaia_gap").num_rows == 0
    summary = json.loads((tmp_path / "esa" / "summary.json").read_text(encoding="utf-8"))
    assert summary["requests"][esa.FAILED] == 1
    assert summary["failures_by_product"] == {"gaia_gap": 1}


def receipt(product, status, reason=None):
    return dict(product=product, status=status, reason=reason, source_id=None, query=None)


@pytest.mark.parametrize("command,approved,extra,gaps,failures", [
    ("candidate-sources", False, None, 2, 0),
    ("candidate-sources", False, ("phot", "No complete ESA bulk product is registered for phot."), 2, 1),
    ("candidate-sources", False, ("af", "No complete ESA bulk product is registered for ast."), 2, 1),
    ("candidate-sources", False, ("ast", None), 2, 1),
    ("candidate-sources", True, None, 0, 2),
    ("candidate-sso", False, ("sso", "Checksum mismatch"), 0, 1),
])
def test_rebuild_esa_accepts_only_predeclared_product_reason_pairs(
        tmp_path, monkeypatch, capsys, command, approved, extra, gaps, failures):
    monkeypatch.setattr(esa.egress, "DZA_APPROVAL", object() if approved else None)
    out = tmp_path / "esa"
    out.mkdir()
    logs = {"source": [receipt("source", "RETURNED")]}
    if command == "candidate-sources":
        for product in ("af", "ast"):
            reason = f"No complete ESA bulk product is registered for {product}."
            logs[product] = [receipt(product, esa.FAILED, reason)]
    if extra:
        product, reason = extra
        logs.setdefault(product, []).append(receipt(product, esa.FAILED, reason))

    def fetch(data, client):
        declaration = capsys.readouterr().out.removeprefix("expected unavailability ")
        pairs = json.loads(declaration)["pairs"]
        assert pairs == ([[p, f"No complete ESA bulk product is registered for {p}."] for p in ("af", "ast")]
                         if command == "candidate-sources" and not approved else [])
        assert not (out / "log.parquet").exists()
        return esa.finish_receipts(out, client, logs)

    monkeypatch.setattr(fetch_routed, "candidate_sources", fetch)
    monkeypatch.setattr(esa, "sso", fetch)
    assert esa.main(["--data", str(tmp_path), command, "--rebuild"]) == int(bool(failures))
    result = json.loads(capsys.readouterr().out.removeprefix("run summary "))
    assert result["expected_gap_count"] == gaps and result["failure_count"] == failures
    assert result["requests"] == pq.read_metadata(out / "log.parquet").num_rows == 1 + gaps + failures


def test_rebuild_esa_requires_current_receipts(tmp_path, monkeypatch, capsys):
    out = tmp_path / "esa"
    out.mkdir()
    archive = esa.Client(1)
    esa.finish_receipts(out, archive, {"af": [receipt("af", esa.FAILED, fetch_routed.unregistered_reason("af"))]})
    monkeypatch.setattr(fetch_routed, "candidate_sources", lambda data, client: esa.finish_receipts(out, client, {}))
    assert esa.main(["--data", str(tmp_path), "candidate-sources", "--rebuild"]) == 3
    assert "Missing current ESA request receipts" in capsys.readouterr().err


def test_esa_summary_counts_the_merged_log_after_each_plan(tmp_path, monkeypatch):
    archive = esa.Client(1)
    plans = [
        {"af": [receipt("af", esa.FAILED)], "ast": [receipt("ast", esa.FAILED)]},
        {"source": [receipt("source", "RETURNED")]},
        {"sso": [receipt("sso", "EMPTY")]},
        {"af": [receipt("af", "RETURNED")]},
    ]
    for plan, expected in zip(plans, ({"af": 1, "ast": 1}, {"af": 1, "ast": 1},
                                      {"af": 1, "ast": 1}, {"ast": 1}), strict=True):
        result = esa.finish_receipts(tmp_path, archive, plan)
        summary = json.loads((tmp_path / "summary.json").read_bytes())
        rows = pq.read_table(tmp_path / "log.parquet").to_pylist()
        assert summary["failures_by_product"] == expected
        assert summary["requests"][esa.FAILED] == sum(row["status"] == esa.FAILED for row in rows)
        assert sum(summary["requests"].values()) == len(rows)
        assert "failures_this_plan" not in summary
        assert result["failures_this_plan"] == (2 if plan is plans[0] else 0)

    with monkeypatch.context() as patch:
        def interrupted(*args, **kwargs):
            raise OSError("injected summary write failure")

        patch.setattr(type(tmp_path), "write_text", interrupted)
        with pytest.raises(OSError, match="summary write failure"):
            esa.finish_receipts(tmp_path, archive, {"phot": [receipt("phot", esa.FAILED)]})
    assert not (tmp_path / "summary.json").exists()
    assert pq.read_table(tmp_path / "log.parquet", filters=[("status", "=", esa.FAILED)]).num_rows == 2


def test_cli_refuses_to_fetch_target_sources_using_default_esa_session(tmp_path, monkeypatch):
    candidates(tmp_path, [SID])

    def request(*args, **kwargs):
        pytest.fail("Legacy source query reached HTTP transport")

    monkeypatch.setattr(requests.Session, "request", request)
    assert esa.main(["--data", str(tmp_path), "sources", "--only", "source"]) == 1
    assert output(tmp_path, "source").num_rows == 0
    [receipt] = output(tmp_path, "log").to_pylist()
    assert receipt["source_id"] == SID and receipt["rows"] == 0 and receipt["status"] == "FAILED"


@pytest.mark.parametrize("endpoint,wire_format", [
    ("esa", "votable_plain"), ("ari", "votable/td"), ("obspm", "votable/td"),
])
def test_gaia_gap_decodes_full_tabledata_rows_from_each_endpoint(endpoint, wire_format, monkeypatch):
    fields = [*gap_fields(), ("extra_from_select_star", "char", 'arraysize="*"')]
    body = votable_body(fields, [["PHOTO", 1.0, 2.0, 3, 1, "AF", None, None, "synthetic", "keep"]])
    job = esa.tap_job("gaia_gap")
    reference = None if endpoint == "esa" else esa.decode(job, body, None)[0].schema
    transport = Session(Response(body))
    monkeypatch.setattr(esa.egress._NoRedirectSession, "request",
                        lambda _self, *args, **kwargs: transport.request(*args, **kwargs))
    archive = esa.Client(100_000, endpoints=endpoint)
    table, log, _ = esa.fetch(archive, job, gap_reference=reference)
    assert log["status"] == "RETURNED" and log["endpoint"] == endpoint, log["reason"]
    assert transport.calls == [(esa.TAP_URLS[endpoint], dict(
        REQUEST="doQuery", LANG="ADQL", QUERY=esa.egress.GAIA_GAP_PHOTO, FORMAT=wire_format, MAXREC=esa.MAXREC))]
    assert table.column("extra_from_select_star").to_pylist() == ["keep"]
    assert table.column("window_class").to_pylist() == [None]


def test_gaia_gap_rejects_json_success_without_widening_esa_json_routes():
    gap = esa.tap_job("gaia_gap")
    with pytest.raises(ValueError, match="Malformed VOTable XML"):
        esa.decode(gap, json_body(esa.GAP_COLUMNS, []), None)
    job = esa.tap_job("source", (SID,))
    with pytest.raises(ValueError, match="Unexpected XML/VOTable response to JSON request"):
        esa.decode(job, gap_votable(), None)


def test_field_and_epochs_query_only_product_gaps_for_selected_packet(tmp_path):
    candidates(tmp_path, [SID], link=("synthetic-run", "synthetic-dir"))
    key = [("run", esa.S), ("directory", esa.S)]
    row = {"run": "synthetic-run", "directory": "synthetic-dir", "source_id": SID}
    write_rows(tmp_path / "packets" / "phot.parquet", [row], key + [("source_id", esa.I)])
    write_rows(tmp_path / "packets" / "field.parquet", [], key + [("target_source_id", esa.I)])
    names = esa.SCHEMAS["field"].names[:-1]
    field = json_body(names, [[SID + 2] + [None] * (len(names) - 1)])
    session = Session(Response(source_body()), Response(field))
    archive, _ = client(session)
    esa.sources(tmp_path, archive, {"source", "phot", "field"}, bucket_only=False)
    assert len(session.calls) == 2 and "CIRCLE('ICRS',15,-25,0.0125)" in session.calls[1][1]["QUERY"]
    assert output(tmp_path, "phot").num_rows == 0
    assert output(tmp_path, "field").column("target_source_id").to_pylist() == [SID]
    assert output(tmp_path, "field").column("source_id").to_pylist() == [SID + 2]


def test_source_splits_chunks_at_500(tmp_path):
    candidates(tmp_path, range(SID, SID + 501))
    archive, _ = client(Session(Response(json_body(esa.SOURCE_COLUMNS, [])), Response(source_body(SID + 500))))
    esa.sources(tmp_path, archive, {"source"}, bucket_only=False)
    assert [params["QUERY"].count(",") - len(esa.SOURCE_COLUMNS) + 2
            for _, params in archive.session.calls] == [500, 1]

def test_sso_foreign_transit_rejected():
    body = json_body(["transit_id", "ra", "dec"], [[TID + 1, 1.0, 2.0]])
    archive, _ = client(Session(Response(body)))
    table, log, _ = esa.fetch(archive, esa.tap_job("sso", (TID,)))
    assert not table.num_rows and "Foreign or missing transit_id" in log["reason"]


def test_local_input_float_transit_id_rejected(tmp_path):
    write_rows(tmp_path / "events" / "marked.parquet", [{"transit_id": float(TID)}], [("transit_id", esa.F)])
    archive, _ = client(Session())
    assert esa.sso(tmp_path, archive)["failures_this_plan"] == 1
    assert not archive.session.calls and not (tmp_path / "esa/sso.parquet").exists()
    [receipt] = output(tmp_path, "log").to_pylist()
    assert receipt["rows"] is None and "transit_id as int64" in receipt["reason"]


def test_probe_prints_columns_http_status_and_uses_measured_transit(capsys):
    gap = votable_body(gap_fields(), [])
    catalogs = [json_body(esa.SCHEMAS[p].names[:-1], []) for p in esa.CROSSMATCH]
    field = json_body(esa.SCHEMAS["field"].names[:-1], [])
    artefacts = [json_body(esa.SCHEMAS[p].names, []) for p in esa.ARTEFACT_PRODUCTS]
    sso = json_body(["transit_id", "ra", "dec"], [])
    session = Session(*(Response(body) for body in [
        source_body(), gap, *catalogs, field, *(epoch_body(p) for p in esa.DATA_PRODUCTS), *artefacts, sso]))
    archive, _ = client(session)
    assert esa.probe(archive, SID) == 0
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert len(lines) == len(session.calls) == len(esa.SOURCE_PRODUCTS) + 1
    assert lines[0]["http_code"] == 200 and lines[0]["columns"]["source_id"] == "int"
    assert lines[0]["rows"] == 1
    assert str(TID) in session.calls[-1][1]["QUERY"]


def test_nan_from_esa_is_stored_as_null_with_a_reason():
    names = [*esa.SCHEMAS["nss"].names[:-1], "corr_vec", "bit_index"]
    body = json_body(names, [[SID, SID + 1, "synthetic", float("nan"), 0.1, [0.5, float("nan")], float("inf")]])
    assert b"NaN" in body and b"Infinity" in body
    archive, _ = client(Session(Response(body)))
    table, log, _ = esa.fetch(archive, esa.tap_job("nss", (SID,)))
    assert log["status"] == "RETURNED", log["reason"]
    row = table.to_pylist()[0]
    stored = json.loads(row["row_json"])
    assert stored["corr_vec"] == [0.5, None] and stored["bit_index"] is None
    assert row[names[3]] is None
    assert "NaN or infinite values, stored as null, in: bit_index, corr_vec, " + names[3] in log["reason"]


def test_connection_failures_get_serial_retry_rounds(tmp_path):
    candidates(tmp_path, [SID, SID + 1])
    reset = requests.ConnectionError("synthetic reset")

    class Flaky:
        def __init__(self):
            self.calls = {SID: 0, SID + 1: 0}

        def request(self, method, url, *, data, **kwargs):
            sid = int(data["ID"])
            self.calls[sid] += 1
            if sid == SID and self.calls[sid] <= esa.TRIES:
                raise reset
            if sid == SID + 1:
                return Response(b"no such source", 404)
            return Response(epoch_body("phot", sid=sid))

    session = Flaky()
    archive, delays = client(session)
    esa.sources(tmp_path, archive, {"phot"}, bucket_only=False)
    assert session.calls == {SID: esa.TRIES + 1, SID + 1: 1}
    assert delays.count(esa.RETRY_PAUSE_S) == 1
    assert output(tmp_path, "phot").column("source_id").to_pylist() == [SID]
    logs = {log["source_id"]: log for log in output(tmp_path, "log").to_pylist()}
    assert logs[SID]["status"] == "RETURNED" and logs[SID + 1]["status"] == esa.FAILED


def test_retry_rounds_end_and_keep_the_failure(tmp_path):
    candidates(tmp_path, [SID])

    class Down:
        calls = 0

        def request(self, *args, **kwargs):
            Down.calls += 1
            raise requests.ConnectionError("synthetic reset")

    archive, delays = client(Down())
    esa.sources(tmp_path, archive, {"phot"}, bucket_only=False)
    assert Down.calls == esa.TRIES * (1 + esa.RETRY_ROUNDS)
    assert delays.count(esa.RETRY_PAUSE_S) == esa.RETRY_ROUNDS
    log = output(tmp_path, "log").to_pylist()[0]
    assert log["status"] == esa.FAILED and log["reason"].endswith(f"after {esa.TRIES} attempts")


def test_breaker_stops_requests_to_an_unavailable_endpoint_and_probes_once():
    class Down:
        calls = 0

        def request(self, *args, **kwargs):
            Down.calls += 1
            raise requests.ConnectionError("synthetic reset")

    archive, _ = client(Down())
    replies = [archive.send(esa.Job("phot", (SID + i,))) for i in range(esa.BREAKER + 3)]
    assert Down.calls == esa.BREAKER * esa.TRIES
    assert all(reply.reason.endswith(f"after {esa.TRIES} attempts") for reply in replies[:esa.BREAKER])
    assert all(reply.reason.endswith("; not requested") for reply in replies[esa.BREAKER:])
    archive.probe_next(esa.DATALINK)
    archive.send(esa.Job("phot", (SID,)))
    assert Down.calls == (esa.BREAKER + 1) * esa.TRIES
    assert archive.send(esa.Job("phot", (SID,))).reason.endswith("; not requested")


def test_breaker_resets_after_a_success_and_ignores_plain_http_errors():
    answers = []
    for _ in range(esa.BREAKER - 1):
        answers += [requests.ConnectionError("synthetic reset")] * esa.TRIES
    answers += [Response(epoch_body("phot")), Response(b"missing", 404)]
    answers += [requests.ConnectionError("synthetic reset")] * esa.TRIES
    session = Session(*answers)
    archive, _ = client(session)
    for _ in range(esa.BREAKER - 1):
        assert archive.send(esa.Job("phot", (SID,))).reason.endswith("attempts")
    assert archive.send(esa.Job("phot", (SID,))).reason is None
    assert archive.send(esa.Job("phot", (SID,))).reason == "HTTP 404"
    assert archive.send(esa.Job("phot", (SID,))).reason.endswith("attempts")
    assert archive.unavailable(esa.DATALINK) is None


def test_unavailable_datalink_ends_quickly_and_logs_every_source(tmp_path):
    ids = list(range(SID, SID + 40))
    candidates(tmp_path, ids)
    lock = Lock()

    class Down:
        calls = 0

        def request(self, *args, **kwargs):
            with lock:
                Down.calls += 1
            raise requests.ConnectionError("synthetic reset")

    archive, delays = client(Down())
    summary = esa.sources(tmp_path, archive, {"phot"}, bucket_only=False)
    assert Down.calls <= (esa.BREAKER + esa.WORKERS + esa.RETRY_ROUNDS) * esa.TRIES
    logs = output(tmp_path, "log").to_pylist()
    assert sorted(log["source_id"] for log in logs) == ids
    assert all(log["status"] == esa.FAILED for log in logs)
    assert sum(log["reason"].endswith("; not requested") for log in logs) >= len(ids) - esa.BREAKER - esa.WORKERS
    assert summary["failures_this_plan"] == len(ids)
    assert output(tmp_path, "phot").num_rows == 0


def test_sources_retry_retains_only_the_selected_endpoint_receipt(tmp_path, private_scratch, monkeypatch):
    candidates(tmp_path, [SID])
    session = Session(*([requests.Timeout("fixture timeout")] * (2 * esa.TRIES)), Response(epoch_body("phot")))
    archive, delays = client(session, endpoints="esa,aip")
    retry = esa.Shards.retry
    discarded = []

    def observe(parts, jobs, paths, **kwargs):
        [failed] = paths
        assert failed.is_relative_to(private_scratch) and parts.work != parts.out
        receipt = parts.receipt(failed)
        assert receipt["endpoint"] == "aip" and receipt["status"] == esa.FAILED
        discarded.append(failed)
        return retry(parts, jobs, paths, **kwargs)

    monkeypatch.setattr(esa.Shards, "retry", observe)
    summary = esa.sources(tmp_path, archive, {"phot"}, bucket_only=False)
    [failed] = discarded
    assert not failed.exists() and delays.count(esa.RETRY_PAUSE_S) == 1
    [selected] = (tmp_path / "esa" / "requests").iterdir()
    assert selected.name == esa.request_shard_name(esa.Job("phot", (SID,)), "esa")
    receipt = esa.Shards.receipt(selected)
    assert receipt["endpoint"] == "esa" and receipt["status"] == "RETURNED"
    assert pq.read_table(selected).num_rows == output(tmp_path, "phot").num_rows == 1
    assert summary["failures_this_plan"] == 0


def votable_body(fields, rows, status="OK"):
    header = "".join(f'<FIELD ID="{name}" name="{name}" datatype="{dtype}" {attributes}/>'
                     for name, dtype, attributes in fields)
    data = "".join("<TR>" + "".join(f"<TD>{escape(str(value)) if value is not None else ''}</TD>"
                                    for value in row) + "</TR>" for row in rows)
    pre, post = ('<INFO name="QUERY_STATUS" value="OK"/>',
                 f'<INFO name="QUERY_STATUS" value="{status}"/>') if status is not None else ("", "")
    return (f'<VOTABLE version="1.3" xmlns="http://www.ivoa.net/xml/VOTable/v1.3">'
            f'<RESOURCE type="results">{pre}'
            f'<TABLE>{header}<DATA><TABLEDATA>{data}</TABLEDATA></DATA></TABLE>'
            f'{post}</RESOURCE></VOTABLE>').encode()


def binary_votable(fields, data, kind="BINARY2", *, status="OK"):
    skeleton = votable_body(fields, [], status)
    encoded = b64encode(data).decode("ascii")
    stream = f'<{kind}><STREAM encoding="base64">\n{encoded}\n</STREAM></{kind}>'
    return skeleton.replace(b"<TABLEDATA></TABLEDATA>", stream.encode())



def source_votable(rows, unit="deg", id_dtype="long", status="OK"):
    fields = [(name.upper(), id_dtype if name == "source_id" else "double",
               f'unit="{unit}"' if name == "ra" else "") for name in esa.SOURCE_COLUMNS]
    return votable_body(fields, [[sid, ra, -25.0] + [None] * (len(fields) - 3)
                                for sid, ra in rows], status)


def links(sid, label, url):
    fields = [(name, "char", 'arraysize="*"') for name in ("ID", "semantics", "description", "access_url")]
    return votable_body(fields, [[f"Gaia DR4 {sid}", "#this", label, url]])


def product_votable(product, rows, *, units=None, status="OK"):
    units = units or {}
    types = {esa.I: "long", esa.F: "double", esa.S: "char", esa.B: "boolean"}
    fields = []
    for field in esa.SCHEMAS[product]:
        if field.name in ("target_source_id", "row_json") or not any(field.name in row for row in rows):
            continue
        is_list = pa.types.is_list(field.type)
        dtype = types[field.type.value_type if is_list else field.type]
        attributes = 'arraysize="*"' if is_list or dtype == "char" else ""
        if field.name in units:
            attributes += f' unit="{units[field.name]}"'
        fields.append((field.name, dtype, attributes))
    return votable_body(fields, [[row.get(name) for name, *_ in fields] for row in rows], status)


def hops(log):
    return json.loads(log["endpoint_attempts"])["attempts"]


@pytest.mark.parametrize("product", [*esa.SOURCE_PRODUCTS, "sso", *esa.CONTROL_POOLS])
def test_default_endpoint_order_per_product(product, monkeypatch):
    monkeypatch.delenv("ESA_ENDPOINTS", raising=False)
    archive = esa.Client(100, session=Session())
    assert esa.endpoint_chain(product, archive.endpoints) == (
        ("esa", "aip") if product in esa.DATA_PRODUCTS else ("esa", "ari", "obspm"))


def test_tap_transient_failover_and_provenance(tmp_path):
    candidates(tmp_path, [SID])
    session = Session(*([requests.Timeout("synthetic")] * esa.TRIES),
                      *[Response(b"temporary", 503) for _ in range(esa.TRIES)],
                      Response(source_votable([(SID, 15.0)])))
    archive, _ = client(session, endpoints=esa.DEFAULT_ENDPOINTS)
    summary = esa.sources(tmp_path, archive, {"source"}, bucket_only=False)
    assert summary["failures_this_plan"] == 0
    urls = [url for url, _ in session.calls]
    assert urls == [esa.TAP] * esa.TRIES + [esa.TAP_URLS["ari"]] * esa.TRIES + [esa.TAP_URLS["obspm"]]
    assert session.calls[-1][1]["FORMAT"] == "votable"
    [receipt] = output(tmp_path, "log").to_pylist()
    assert receipt["endpoint"] == "obspm" and receipt["host"] == "gaia.obspm.fr"
    assert receipt["url"] == esa.TAP_URLS["obspm"] and receipt["endpoint_query"] == receipt["query"]
    assert [hop["endpoint"] for hop in hops(receipt)] == ["esa", "ari", "obspm"]
    assert all(hop["attempted"] for hop in hops(receipt))
    assert not json.loads(receipt["endpoint_attempts"])["retryable"]
    [shard] = (tmp_path / "esa" / "requests").glob("*.parquet")
    assert esa.Shards.receipt(shard) == receipt
    assert output(tmp_path, "source").schema.equals(esa.SCHEMAS["source"], check_metadata=True)
    assert output(tmp_path, "source")["source_id"].to_pylist() == [SID]
    assert archive.unavailable(esa.TAP) is None
    assert archive.failures[esa.TAP] == archive.failures[esa.TAP_URLS["ari"]] == 1
    assert archive.failures[esa.TAP_URLS["obspm"]] == 0


@pytest.mark.parametrize("answer,status", [
    (lambda: Response(source_body()), "RETURNED"),
    (lambda: Response(json_body(esa.SOURCE_COLUMNS, [])), "EMPTY"),
    (lambda: Response(b"no", 404), esa.FAILED),
    (lambda: Response(b'{"error":"Unknown column ra"}'), esa.FAILED),
    (lambda: Response(b'{"error":"Invalid ADQL"}'), esa.FAILED),
])
def test_tap_does_not_fall_back_on_permanent_errors_or_empty_rows(answer, status):
    session = Session(answer())
    archive, _ = client(session, endpoints=esa.DEFAULT_ENDPOINTS)
    _, log, _ = esa.fetch(archive, esa.tap_job("source", (SID,)))
    assert log["status"] == status
    assert [(hop["status"], hop["attempted"]) for hop in hops(log)] == [(status, True)]
    assert [url for url, _ in session.calls] == [esa.TAP]


@pytest.mark.parametrize("body,reason", [
    (lambda: b'<VOTABLE><RESOURCE><INFO name="QUERY_STATUS" value="ERROR">'
             b'Table gaiadr4.gaia_source not found</INFO></RESOURCE></VOTABLE>', "not found"),
    (lambda: votable_body([("source_id", "long", "")], [[SID]]), "missing"),
])
def test_missing_mirror_table_or_required_column_is_skipped_with_reason(body, reason):
    session = Session(Response(body()), Response(source_votable([(SID, 15.0)])),
                      Response(source_votable([(SID + 1, 15.0)])))
    archive, _ = client(session, endpoints=esa.DEFAULT_ENDPOINTS)
    archive.failures[esa.TAP] = esa.BREAKER
    for sid in (SID, SID + 1):
        table, log, _ = esa.fetch(archive, esa.tap_job("source", (sid,)))
        assert table["source_id"].to_pylist() == [sid]
        assert [hop["status"] for hop in hops(log)] == ["FAILED", "SKIPPED", "RETURNED"]
        assert reason in hops(log)[1]["reason"]
        assert "ESA" not in hops(log)[1]["reason"]
        assert "not requested" in hops(log)[0]["reason"]
        assert not hops(log)[0]["attempted"] and hops(log)[1]["attempted"] == (sid == SID)
    assert [url for url, _ in session.calls] == [esa.TAP_URLS["ari"], esa.TAP_URLS["obspm"],
                                                esa.TAP_URLS["obspm"]]


@pytest.mark.parametrize("detail", [
    "Table 'gaiadr4.gaia_source' could not be located in any registered table",
    "No table matching 'gaiadr4.gaia_source' could be found",
    "Cannot find column phot_g_mean_mag",
    "Table 'gaiadr4.gaia_source' is not published",
])
@pytest.mark.parametrize("structured", [False, True])
def test_http_400_tap_capability_error_preserves_reason_and_fails_over(detail, structured):
    body = (f'<VOTABLE><RESOURCE><INFO name="QUERY_STATUS" value="ERROR">{escape(detail)}'
            '</INFO></RESOURCE></VOTABLE>').encode() if structured else detail.encode()
    session = Session(Response(body, 400), Response(source_votable([(SID, 15.)])),
                      Response(source_votable([(SID + 1, 15.)])))
    archive, _ = client(session, endpoints="esa,ari,obspm")
    archive.failures[esa.TAP] = esa.BREAKER
    for sid in (SID, SID + 1):
        table, log, _ = esa.fetch(archive, esa.tap_job("source", (sid,)))
        assert log["status"] == "RETURNED" and table["source_id"].to_pylist() == [sid]
        assert hops(log)[1]["status"] == "SKIPPED"
        assert detail in hops(log)[1]["reason"] and "ESA" not in hops(log)[1]["reason"]
        assert hops(log)[1]["attempted"] == (sid == SID)
    assert [url for url, _ in session.calls] == [esa.TAP_URLS["ari"], esa.TAP_URLS["obspm"],
                                                esa.TAP_URLS["obspm"]]


def test_mixed_endpoint_failure_keeps_esa_eligible_for_shard_retry(tmp_path):
    session = Session(*([requests.Timeout("synthetic")] * esa.TRIES), Response(b"invalid ADQL", 400),
                      Response(source_body()))
    archive, sleeps = client(session, endpoints="esa,ari,obspm")
    shards = esa.Shards(tmp_path, archive)
    job = esa.tap_job("source", (SID,))
    path = shards.run(job)
    log = shards.receipt(path)
    assert log["status"] == esa.FAILED
    assert json.loads(log["endpoint_attempts"])["retryable"]
    assert [hop["endpoint"] for hop in hops(log)] == ["esa", "ari"]
    [retry_path] = shards.retry([job], [path])
    assert shards.receipt(retry_path)["endpoint"] == "esa"
    assert pq.read_table(retry_path)["source_id"].to_pylist() == [SID]
    assert sleeps.count(esa.RETRY_PAUSE_S) == 1
    assert session.calls[-1][0] == esa.TAP


def test_volume_stop_prevents_retry_after_an_earlier_transient_failure():
    session = Session(Response(source_votable([(SID, 15.)])))
    archive, _ = client(session, maximum=8, endpoints="esa,ari,obspm")
    archive.failures[esa.TAP] = esa.BREAKER
    _, log, _ = esa.fetch(archive, esa.tap_job("source", (SID,)))
    assert log["status"] == esa.FAILED and archive.budget.stopped
    assert not json.loads(log["endpoint_attempts"])["retryable"]
    assert [hop["endpoint"] for hop in hops(log)] == ["esa", "ari"]


@pytest.mark.parametrize("kwargs,reason", [
    ({"unit": "rad"}, "Incompatible mirror unit"),
    ({"id_dtype": "double"}, "unsafe ID datatype"),
    ({"status": "OVERFLOW"}, "OVERFLOW"),
])
def test_partner_tap_rejects_bad_units_ids_and_overflow_without_fallback(kwargs, reason):
    session = Session(Response(source_votable([(SID, 15.0)], **kwargs)))
    archive, _ = client(session, endpoints="ari,obspm")
    table, log, _ = esa.fetch(archive, esa.tap_job("source", (SID,)))
    assert not table.num_rows and log["status"] == esa.FAILED and reason in log["reason"]
    assert len(session.calls) == 1


@pytest.mark.parametrize("version", ["1.3", "1.4"])
@pytest.mark.parametrize("flux_unit", ["'electron'.s**-1", "electron/s", "e-/s"])
def test_source_votable_accepts_gaia_flux_units_and_metadata_warnings(version, flux_unit):
    body = product_votable("source", [dict.fromkeys(esa.SOURCE_COLUMNS) |
                          {"source_id": SID, "phot_g_mean_flux": 123.5}],
                          units={"phot_g_mean_flux": flux_unit})
    body = body.replace(b'version="1.3"', f'version="{version}"'.encode())
    body = body.replace(b'name="ra" datatype', b'name="ra" ucd="not-a-valid-ucd" datatype')
    archive, _ = client(Session(Response(body)), endpoints="ari")
    table, log, _ = esa.fetch(archive, esa.tap_job("source", (SID,)))
    assert log["status"] == "RETURNED", log["reason"]
    assert table["phot_g_mean_flux"].to_pylist() == [123.5]


@pytest.mark.parametrize("product", ["nss", "rvs_orbit"])
@pytest.mark.parametrize("unit", ["d", "day"])
def test_orbit_mirror_period_in_days(product, unit):
    body = product_votable(product, [{"source_id": SID, "solution_id": SID + 7, "solution_type": None,
                                      "period": 2.5, "period_error": 0.125}],
                           units={"period": unit, "period_error": unit})
    archive, _ = client(Session(Response(body)), endpoints="ari")
    table, log, _ = esa.fetch(archive, esa.tap_job(product, (SID,)))
    assert log["status"] == "RETURNED", log["reason"]
    [row] = table.to_pylist()
    assert (row["solution_id"], row["period"], row["period_error"], row["solution_type"]) == (
        SID + 7, 2.5, 0.125, None)
    assert json.loads(row["row_json"])["solution_type"] is None


def test_votable_does_not_accept_narrow_ids_even_when_empty():
    archive, _ = client(Session(Response(source_votable([], id_dtype="int"))), endpoints="ari")
    _, log, _ = esa.fetch(archive, esa.tap_job("source", (SID,)))
    assert log["status"] == esa.FAILED and "ID datatype" in log["reason"]


def test_votable_overflow_in_extra_column_is_a_failed_receipt():
    body = votable_body([("transit_id", "long", ""), ("ra", "double", ""), ("dec", "double", ""),
                         ("number_mp", "int", "")], [[TID, 15, -25, SID]])
    archive, _ = client(Session(Response(body)), endpoints="ari")
    table, log, _ = esa.fetch(archive, esa.tap_job("sso", (TID,)))
    assert not table.num_rows and log["status"] == esa.FAILED and "W51" in log["reason"]


@pytest.mark.parametrize("blank", [None, " \t "])
def test_votable_null_cells_distinguish_missing_arrays_from_missing_elements(blank):
    fields = [("source_id", "unicodeChar", 'arraysize="*"'), ("solution_type", "char", 'arraysize="*"'),
              ("af_flux", "double", 'arraysize="3"'), ("phot_ccd_proc_flags", "long", 'arraysize="*"'),
              ("used_by_agis_ac", "boolean", 'arraysize="*"')]
    body = votable_body(fields, [[SID, blank, blank, blank, blank],
                                [SID + 1, "x", "NaN NaN NaN", "0 128", "T F"]])
    _, rows = esa.votable_document(body)
    assert rows[0] == dict.fromkeys(name for name, *_ in fields) | {"source_id": str(SID)}
    assert rows[1]["solution_type"] == "x"
    assert esa.finite_or_null(rows[1]["af_flux"]) == [None] * 3
    assert rows[1]["phot_ccd_proc_flags"] == [0, 128]
    assert rows[1]["used_by_agis_ac"] == [True, False]


@pytest.mark.parametrize("kind", ["BINARY", "BINARY2"])
def test_embedded_binary_stream_is_rejected_before_fetch_projection(kind):
    fields = [("source_id", "long", "")]
    data = (b"\x00" if kind == "BINARY2" else b"") + pack(">q", SID)
    with pytest.raises(ValueError, match="inline TABLEDATA"):
        esa.votable_document(binary_votable(fields, data, kind))


def test_tabledata_null_ccd_array_is_not_a_zero_count():
    schema = esa.SCHEMAS["af"]
    fields = [("source_id", "long", ""), ("transit_id", "long", ""),
              ("af_obs_time", "double", 'arraysize="*"'), ("af_flux", "double", 'arraysize="9"'),
              ("af_flux_error", "double", 'arraysize="*"'), ("phot_ccd_proc_flags", "long", 'arraysize="*"'),
              ("ccd_acq_flags", "long", 'arraysize="*"'), ("ccd_proc_flags", "long", 'arraysize="*"'),
              ("transit_acq_flags", "long", "")]
    assert [name for name, *_ in fields] == schema.names
    body = votable_body(fields, [[SID, TID, None, None, *([None] * 5)],
                                 [SID, TID + 1, None, " ".join(["NaN"] * 9), *([None] * 5)]])
    session = Session(Response(links(SID, "Epoch photometry CCD", "/epoch")), Response(body))
    archive, _ = client(session, endpoints="aip")
    table, log, _ = esa.fetch(archive, esa.Job("af", (SID,)))
    assert log["status"] == "RETURNED", log["reason"]
    missing, present = table.to_pylist()
    assert missing["af_flux"] is None and present["af_flux"] == [None] * 9
    assert missing["transit_acq_flags"] is None and present["transit_acq_flags"] is None
    ccd = events.ccd_values(missing, None)
    assert ccd["n_af_present"] is None and ccd["n_af_bit7"] is None
    assert "Missing af_flux array" in ccd["af_reason"]
    assert events.ccd_values(present, None)["n_af_present"] == 0


@pytest.mark.parametrize("product,label", [
    ("phot", "Epoch photometry"), ("ast", "Epoch Astrometry"), ("af", "Epoch photometry CCD"),
])
def test_aip_datalink_uses_matching_link_and_same_schema(product, label):
    url = f"https://gaia.aip.de/synthetic/{product}/{SID}"
    session = Session(Response(links(SID, label, url)), Response(zip_body(epoch_body(product, sid=str(SID)))))
    archive, _ = client(session, endpoints=esa.DEFAULT_ENDPOINTS)
    archive.failures[esa.DATALINK] = esa.BREAKER
    table, log, _ = esa.fetch(archive, esa.Job(product, (SID,)))
    lookup = f"{esa.AIP_DATALINK}?ID=Gaia+DR4+{SID}"
    assert session.calls == [(lookup, None), (url, None)]
    baseline, _ = client(Session(Response(epoch_body(product, sid=str(SID)))))
    expected, _, _ = esa.fetch(baseline, esa.Job(product, (SID,)))
    assert table.equals(expected, check_metadata=True)
    assert log["url"] == url and log["endpoint"] == "aip" and log["host"] == "gaia.aip.de"
    assert log["sha256"] == hops(log)[1]["sha256"]
    assert hops(log)[1]["lookup"]["url"] == lookup
    assert archive.failures[esa.DATALINK] == esa.BREAKER and archive.failures[esa.AIP_DATALINK] == 0


@pytest.mark.parametrize("mime", ["application/x-votable+xml; charset=utf-8", "application/json",
                                  "application/zip"])
def test_aip_selects_supported_data_link_without_query_status(mime):
    fields = [(name, "char", 'arraysize="*"') for name in
              ("ID", "semantics", "description", "access_url", "content_type")]
    url = "https://gaia.aip.de/epoch"
    alternatives = [
        ("#preview", "/preview", mime), ("#documentation", "/guide", mime),
        ("#this", "/fits", "application/fits"), ("#this", "/csv", "text/csv"),
        ("#this", "/png", "image/png"), ("#this", "", mime),
    ]
    rows = [[f"Gaia DR4 {SID}", semantics, "Epoch photometry", url + suffix, content_type]
            for semantics, suffix, content_type in alternatives]
    rows.append([f"Gaia DR4 {SID}", "#proc", "Epoch photometry service", None, None])
    session = Session(Response(votable_body(fields, rows, status=None)), Response(epoch_body("phot")))
    archive, _ = client(session, endpoints="aip")
    _, log, _ = esa.fetch(archive, esa.Job("phot", (SID,)))
    assert log["status"] == "RETURNED", log["reason"]
    assert session.calls[-1] == (url, None)


@pytest.mark.parametrize("status", ["ERROR", "OVERFLOW"])
def test_aip_lookup_failure_is_not_reparsed(status, monkeypatch):
    body = links(SID, "Epoch photometry", "https://gaia.aip.de/epoch").replace(
        b'value="OK"/></RESOURCE>', f'value="{status}"/></RESOURCE>'.encode())
    session = Session(Response(body))
    archive, _ = client(session, endpoints="aip")
    parse = esa.service_document
    parsed = []

    def count(*args, **kwargs):
        parsed.append(args[0])
        return parse(*args, **kwargs)

    monkeypatch.setattr(esa, "service_document", count)
    _, log, _ = esa.fetch(archive, esa.Job("phot", (SID,)))
    assert log["status"] == esa.FAILED and status in log["reason"]
    assert parsed == [body]


@pytest.mark.parametrize("value", [123, ["/epoch"], False, []])
def test_aip_nonstring_access_url_is_a_failed_receipt(value):
    body = json_body(("ID", "semantics", "description", "access_url"),
                     [[f"Gaia DR4 {SID}", "#this", "Epoch photometry", value]])
    session = Session(Response(body))
    archive, _ = client(session, endpoints="aip")
    table, log, _ = esa.fetch(archive, esa.Job("phot", (SID,)))
    assert not table.num_rows and log["status"] == esa.FAILED
    assert "access_url must be a string" in log["reason"]
    assert hops(log)[0]["status"] == esa.FAILED and len(session.calls) == 1


@pytest.mark.parametrize("http_code", [200, 400])
@pytest.mark.parametrize("error", [TypeError, OverflowError, EOFError])
def test_aip_parser_errors_are_failed_receipts(http_code, error, monkeypatch):
    def fail(*args, **kwargs):
        raise error("malformed synthetic lookup")

    monkeypatch.setattr(esa, "service_document", fail)
    session = Session(Response(b"{}", http_code))
    archive, _ = client(session, endpoints="aip")
    table, log, code = esa.fetch(archive, esa.Job("phot", (SID,)))
    assert not table.num_rows and log["status"] == esa.FAILED and code == http_code
    assert "malformed synthetic lookup" in log["reason"]
    assert hops(log)[0]["status"] == esa.FAILED and len(session.calls) == 1


@pytest.mark.parametrize("sid,label,url,reason", [
    (SID + 1, "Epoch photometry", "https://gaia.aip.de/epoch", "No direct"),
    (SID, "Epoch photometry CCD", "https://gaia.aip.de/epoch", "No direct"),
    (SID, "Epoch photometry", "https://gaia.ari.uni-heidelberg.de/epoch", "outside the AIP endpoint"),
])
def test_aip_does_not_substitute_foreign_epoch_links(sid, label, url, reason):
    session = Session(Response(links(sid, label, url)))
    archive, _ = client(session, endpoints="aip")
    _, log, _ = esa.fetch(archive, esa.Job("phot", (SID,)))
    assert log["status"] == esa.FAILED and reason in log["reason"]
    assert len(session.calls) == 1


def test_aip_breaker_is_shared_across_lookup_and_product_urls():
    url = "https://gaia.aip.de/epoch"
    session = Session(Response(links(SID, "Epoch photometry", url)),
                      *[Response(b"temporary", 502) for _ in range(esa.TRIES)])
    archive, _ = client(session, endpoints="aip")
    archive.failures[esa.AIP_DATALINK] = esa.BREAKER - 1
    _, first, _ = esa.fetch(archive, esa.Job("phot", (SID,)))
    _, second, _ = esa.fetch(archive, esa.Job("ast", (SID + 1,)))
    assert first["url"] == url and first["status"] == second["status"] == esa.FAILED
    assert "not requested" in second["reason"] and len(session.calls) == esa.TRIES + 1


@pytest.mark.parametrize("value", ["", "esa,unknown", "esa,"])
def test_invalid_esa_endpoints_are_rejected(value, monkeypatch):
    monkeypatch.setenv("ESA_ENDPOINTS", value)
    with pytest.raises(ValueError, match="ESA_ENDPOINTS"):
        esa.Client(100, session=Session())


def test_endpoint_restriction_filters_order_and_cached_results(tmp_path, monkeypatch):
    candidates(tmp_path, [SID])
    esa_only, _ = client(Session(Response(source_body())))
    esa.sources(tmp_path, esa_only, {"source"}, bucket_only=False)
    monkeypatch.setenv("ESA_ENDPOINTS", "aip,obspm, ari")
    session = Session(Response(source_votable([(SID, 15.0)])))
    restricted = FixtureClient(100_000, session=session)
    assert esa.endpoint_chain("source", restricted.endpoints) == ("ari", "obspm")
    esa.sources(tmp_path, restricted, {"source"}, bucket_only=False)
    assert [url for url, _ in session.calls] == [esa.TAP_URLS["ari"]]
    assert output(tmp_path, "log")["endpoint"].to_pylist() == ["ari"]
    assert len(list((tmp_path / "esa" / "requests").glob("*.parquet"))) == 2
    assert esa.endpoint_chain("phot", restricted.endpoints) == ("aip",)


def test_no_eligible_endpoint_is_logged_without_a_call():
    archive, _ = client(Session(), endpoints="aip")
    _, log, _ = esa.fetch(archive, esa.tap_job("source", (SID,)))
    assert log["status"] == esa.FAILED and "No eligible endpoint" in log["reason"]
    assert log["url"] is None and not hops(log)


def test_endpoints_have_independent_worker_limits():
    endpoints = ("ari", "obspm")
    barrier = Barrier(esa.WORKERS * len(endpoints), timeout=5)
    active, peak, seen = {}, {}, {}
    lock = Lock()

    class ParallelSession:
        def request(self, method, url, **kwargs):
            with lock:
                active[url] = active.get(url, 0) + 1
                peak[url] = max(peak.get(url, 0), active[url])
                seen[url] = seen.get(url, 0) + 1
                wait = seen[url] <= esa.WORKERS
            if wait:
                barrier.wait()
            with lock:
                active[url] -= 1
            return Response(source_body())

    archive, _ = client(ParallelSession(), endpoints="ari,obspm")
    with ThreadPoolExecutor(max_workers=esa.WORKERS * 2 + 4) as pool:
        futures = [pool.submit(esa.fetch_one, archive, esa.tap_job("source", (SID,)), endpoint)
                   for _ in range(esa.WORKERS + 2) for endpoint in endpoints]
        assert all(future.result()[1]["status"] == "RETURNED" for future in futures)
    assert peak == {esa.TAP_URLS[name]: esa.WORKERS for name in endpoints}


def test_mirror_check_selects_first_esa_ids_counts_and_compares_floats_exactly(tmp_path, monkeypatch, capsys):
    candidates(tmp_path, [SID + 2, SID + 1, SID])
    source = lambda ids: json_body(esa.SOURCE_COLUMNS,
                                   [[sid, 15., -25.] + [None] * (len(esa.SOURCE_COLUMNS) - 3) for sid in ids])
    esa_only, _ = client(Session(Response(source([SID + 2, SID + 1]))))
    esa.sources(tmp_path, esa_only, {"source"}, bucket_only=False)
    # A newer mirror-only result contains a lower ID. It must not enter the ESA baseline.
    mirror_only, _ = client(Session(Response(source([SID]))), endpoints="ari")
    esa.sources(tmp_path, mirror_only, {"source"}, bucket_only=False)
    session = Session(Response(source_votable([(SID + 2, 15.), (SID + 1, 15.000000000000002)])),
                      Response(source_votable([(SID + 1, 15.)])))
    archive, _ = client(session, endpoints=esa.DEFAULT_ENDPOINTS)
    monkeypatch.setattr(esa, "Client", lambda maximum: archive)
    assert esa.main(["--data", str(tmp_path), "mirror-check", "--n", "2"]) == 0
    assert "Gaia mirror check" in capsys.readouterr().out
    report = json.loads((tmp_path / "esa" / "mirror_check.json").read_text(encoding="utf-8"))
    product = report["products"]["source"]
    assert product["source_ids"] == [SID + 1, SID + 2] and product["esa_rows"] == 2
    ari = product["endpoints"]["ari"]
    assert (ari["rows_compared"], ari["exact_matches"], ari["mismatches"], ari["status"]) == (2, 1, 1, "mismatch")
    assert ari["columns_compared"] == sorted(esa.SOURCE_COLUMNS)
    assert ari["examples"] == [{"key": {"source_id": SID + 1},
                                "columns": {"ra": {"esa": 15., "mirror": 15.000000000000002}}}]
    paris = product["endpoints"]["obspm"]
    assert (paris["rows_compared"], paris["exact_matches"], paris["mismatches"]) == (1, 1, 1)
    assert paris["examples"][0]["missing_from"] == "mirror"
    assert report["products"]["ast"]["endpoints"]["aip"]["status"] == "no_esa_answer"
    assert output(tmp_path, "source")["source_id"].to_pylist() == [SID]


def test_mirror_gaia_gap_uses_complete_esa_schema():
    fields = [*gap_fields(), ("extra_from_select_star", "char", 'arraysize="*"')]
    row = ["PHOTO", 1., 2., 3, 1, "AF", None, None, "synthetic", "keep"]
    canonical = votable_body(fields, [row])
    reversed_body = votable_body(fields[::-1], [row[::-1]])
    esa_only, _ = client(Session(Response(canonical)))
    job = esa.tap_job("gaia_gap")
    reference, _, _ = esa.fetch(esa_only, job)
    session = Session(Response(reversed_body))
    mirror, _ = client(session, endpoints="ari")
    no_reference, log, _ = esa.fetch(mirror, job)
    assert not no_reference.num_rows and "No ESA gaia_gap schema" in log["reason"]
    assert not session.calls and hops(log)[0]["status"] == "SKIPPED"
    table, log, _ = esa.fetch(mirror, job, gap_reference=reference.schema)
    assert log["status"] == "RETURNED" and table.equals(reference, check_metadata=True)


def test_fresh_gap_shards_skip_mirrors_and_retry_esa(tmp_path):
    session = Session(Response(votable_body(gap_fields(), [])))
    archive, _ = client(session, endpoints="esa,ari,obspm")
    archive.failures[esa.TAP] = esa.BREAKER
    job = esa.tap_job("gaia_gap")
    shards = esa.Shards(tmp_path, archive)
    path = shards.run(job)
    log = shards.receipt(path)
    assert not session.calls and log["endpoint"] == "esa"
    assert [(hop["status"], hop["attempted"]) for hop in hops(log)] == [
        (esa.FAILED, False), ("SKIPPED", False), ("SKIPPED", False)]
    assert json.loads(log["endpoint_attempts"])["retryable"]
    [retry_path] = shards.retry([job], [path])
    assert shards.receipt(retry_path)["status"] == "EMPTY"
    assert [url for url, _ in session.calls] == [esa.TAP]


def gap_fields(unit="rev", end_dtype="double"):
    return [("processing_module", "char", 'arraysize="*"'), ("start_time", "double", f'unit="{unit}"'),
            ("end_time", end_dtype, 'unit="ns"'), ("ccd_row", "int", ""), ("fov", "int", ""),
            ("strip", "char", 'arraysize="*"'), ("window_class", "int", ""),
            ("gate", "int", ""), ("reason", "char", 'arraysize="*" unit=""')]


def gap_votable(*, gate=None, unit="rev", end_dtype="double"):
    return votable_body(gap_fields(unit, end_dtype), [["PHOTO", 1, 2, None, None, None, None, gate, None]])


def stored_gap_reference():
    # Historical ESA JSON snapshots can still supply an existing schema with untyped null fields.
    row = dict(zip(esa.GAP_COLUMNS, ["PHOTO", 1., 2., None, None, None, None, None, None], strict=True))
    metadata = {name: {} for name in esa.GAP_COLUMNS}
    metadata["start_time"]["unit"] = "revolutions"
    metadata["end_time"]["unit"] = "nanoseconds"
    return pa.Table.from_pylist([row], schema=esa.gap_schema(metadata, [row]))


def test_tabledata_null_gap_strings_match_the_esa_schema():
    fields = [(name, dtype, attrs) for name, dtype, attrs in
              zip(esa.GAP_COLUMNS, ("char", "double", "double", "int", "int", "char", "int", "int", "char"),
                  ('arraysize="*"', 'unit="rev"', 'unit="ns"', "", "", 'arraysize="*"',
                   "", "", 'arraysize="*"'), strict=True)]
    job = esa.tap_job("gaia_gap")
    reference = stored_gap_reference()
    assert pa.types.is_null(reference.schema.field("strip").type)
    body = votable_body(fields, [["PHOTO", 1., 2., None, None, None, None, None, None]])
    mirror, _ = client(Session(Response(body)), endpoints="ari")
    table, log, _ = esa.fetch(mirror, job, gap_reference=reference.schema)
    assert log["status"] == "RETURNED", log["reason"]
    assert table.equals(reference, check_metadata=True)


@pytest.mark.parametrize("kwargs,name", [({"gate": 1}, "gate"), ({"unit": "deg"}, "start_time"),
                                         ({"end_dtype": "int"}, "end_time")])
def test_gaia_gap_rejects_mirror_values_in_null_fields_and_incompatible_schema(kwargs, name):
    job = esa.tap_job("gaia_gap")
    reference = stored_gap_reference()
    mirror, _ = client(Session(Response(gap_votable(**kwargs))), endpoints="ari")
    table, log, _ = esa.fetch(mirror, job, gap_reference=reference.schema)
    assert not table.num_rows and log["status"] == esa.FAILED and name in log["reason"]


def test_mirror_check_caps_examples_but_counts_all_missing_rows():
    baseline = pa.table({"source_id": pa.array(range(SID, SID + 7), type=esa.I)})
    result = dict(rows_compared=0, columns_compared=[], exact_matches=0, mismatches=0, examples=[])
    esa.compare_answers("source", baseline, baseline.slice(0, 0), result)
    assert result["rows_compared"] == result["exact_matches"] == 0
    assert result["mismatches"] == 7 and len(result["examples"]) == 5


def test_aip_votable_epoch_columns_are_lossless():
    schema = esa.SCHEMAS["phot"]
    fields = [(field.name, "long" if field.type == esa.I or pa.types.is_list(field.type) else "double",
               'arraysize="*"' if pa.types.is_list(field.type) else "") for field in schema]
    values = {"source_id": SID, "transit_id": TID, "phot_ccd_proc_flags": "0 128", "g_flux": 1.5}
    url = "https://gaia.aip.de/epoch"
    epoch = votable_body(fields, [[values.get(field.name) for field in schema]])
    epoch = epoch.replace(b'<INFO name="QUERY_STATUS" value="OK"/>', b"")
    archive, _ = client(Session(Response(links(SID, "Epoch photometry", url)), Response(epoch)), endpoints="aip")
    table, log, _ = esa.fetch(archive, esa.Job("phot", (SID,)))
    assert log["status"] == "RETURNED", log["reason"]
    assert table.schema.equals(schema, check_metadata=True)
    assert table["source_id"].to_pylist() == [SID] and table["transit_id"].to_pylist() == [TID]
    assert table["phot_ccd_proc_flags"].to_pylist() == [[0, 128]]
    assert table["xp_ccd_info_flags"].to_pylist() == [None]


def test_mirror_check_replays_field_sso_gap_and_epoch_selections(tmp_path):
    names = esa.SCHEMAS["field"].names[:-1]
    field = dict.fromkeys(names) | {"source_id": SID + 1}
    sso = {"source_id": -SID, "transit_id": TID, "ra": 15., "dec": -25.}
    phot = dict.fromkeys(esa.SCHEMAS["phot"].names) | {"source_id": SID, "transit_id": TID, "g_obs_time": 1.5}
    archive, _ = client(Session(Response(json_body(list(field), [list(field.values())])),
                                Response(json_body(list(sso), [list(sso.values())])), Response(gap_votable()),
                                Response(json_body(list(phot), [list(phot.values())]))))
    shards = esa.Shards(tmp_path / "esa", archive)
    field_job = esa.tap_job("field", (SID,), (15., -25.))
    for job in (field_job, esa.tap_job("sso", (TID,)), esa.tap_job("gaia_gap"), esa.Job("phot", (SID,))):
        shards.run(job)
    aip_url = "https://gaia.aip.de/epoch"
    session = Session(Response(gap_votable()), Response(product_votable("field", [field])),
                      Response(links(SID, "Epoch photometry", aip_url)),
                      Response(product_votable("phot", [phot], status=None,
                               units={"g_obs_time": "Time[Barycentric JD in TCB - 2455197.5 (day)]"})),
                      Response(product_votable("sso", [sso])))
    archive, _ = client(session, endpoints="ari,aip")
    results = esa.mirror_check(tmp_path, archive, 5)["products"]
    for product, ids, endpoint in (("gaia_gap", [], "ari"), ("field", [SID], "ari"),
                                   ("sso", [-SID], "ari"), ("phot", [SID], "aip")):
        assert results[product]["source_ids"] == ids
        comparison = results[product]["endpoints"][endpoint]
        assert comparison["status"] == "match" and comparison["rows_compared"] == comparison["exact_matches"] == 1
    assert session.calls[1][1]["QUERY"] == field_job.sql
    assert f"transit_id IN ({TID})" in session.calls[-1][1]["QUERY"]
