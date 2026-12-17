import json
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cat1 import campaign57k_inputs as inputs, recover_windows as recovery


SID = 2**59 + 13
V21 = recovery.PATHS["v21"].format("000")
V1 = recovery.PATHS["v1"].format("0010")


def target(family="v21", ordinal=0, peak=1200.000005):
    tile = "000" if family == "v21" else "0010"
    suffix = str(ordinal) if family == "v21" else f"ev{ordinal}"
    return dict(source_id=SID, event_id=f"b1:{family}:{tile}:{SID}:{suffix}", tile_id=tile,
                t_peak_gaia=peak, t_start_gaia=None, t_end_gaia=None, transit_id=None, sign="dip")


def dynamic():
    return dict(target(peak=None), source_id=SID + 1, event_id=f"indep:bh_orbit:{SID + 1}",
                sign="non_variable_dynamical", tile_id="ALLSKY_INDEP_NSS_SB2")


def payload(records):
    return json.dumps(records).encode()


def v21(**fields):
    return dict(dict(source_id=SID, t_peak=1200.0, t_start=1200.25, t_end=1200.85), **fields)


def roster_bytes(rows, id_type=pa.int64()):
    schema = pa.schema([("source_id", id_type), ("event_id", pa.string()), ("tile_id", pa.string()),
                        ("sign", pa.string()), ("transit_id", pa.int64()),
                        *((name, pa.float64()) for name in inputs.WINDOW)])
    stream = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), stream)
    return stream.getvalue().to_pybytes()


def test_formats_routing_precision_and_null_dynamical():
    rows = [target(ordinal=1), target(ordinal=2, peak=1300.0), target("v1", 4, peak=1200.123456789), dynamic()]
    blobs = {
        V21: ("9876543201234567", payload([v21(source_id=SID - 1), v21(source_id=str(SID), event_id=1),
                                           v21(t_peak=1300.0, t_start=1298.2, t_end=1300.0)])),
        V1: ("9876543201234568", payload([dict(source_id=SID, t_peak=1200.123456789,
                                            all_events=[dict(event_rank=4, event_id="ev4", t_peak=1200.123456789,
                                                             t_start=1200.123456789, t_end=1200.987654321)])])),
    }
    read = []

    def fetch(path):
        read.append(path)
        return blobs[path]

    roster = roster_bytes(rows)
    result, objects = recovery.recover(recovery.read_roster(roster), fetch, workers=2)
    assert sorted(read) == sorted(blobs)
    body, receipt = recovery.products(result, objects, roster, "321")
    assert receipt["counts"] == {recovery.RECOVERED: 3, recovery.DYNAMICAL: 1}
    assert receipt["detector_family_counts"] == {"v2.1": 2, "v1_r2": 1, "dynamical": 1}
    assert receipt["parquet"]["sha256"] == recovery.sha256(body)
    assert receipt["detector_objects"][V1]["sha256"] == recovery.sha256(blobs[V1][1])
    table = pq.ParquetFile(pa.BufferReader(body)).read()
    assert table.schema.field("source_id").type == pa.int64()
    assert table.schema.field("t_start_gaia").metadata[b"unit"] == b"days, BJD(TCB) - 2455197.5"
    by_id = {r["event_id"]: r for r in table.to_pylist()}
    a, second, b, d = (by_id[r["event_id"]] for r in rows)
    assert (a["source_id"], a["t_start_gaia"], a["t_end_gaia"]) == (SID, 1200.25, 1200.85)
    assert a["match_residual_days"] == -5e-6
    assert second["t_end_gaia"] == 1300.0
    assert (b["t_start_gaia"], b["t_end_gaia"], b["match_residual_days"]) == (1200.123456789, 1200.987654321, 0.)
    assert b["source_object_path"] == V1 and b["object_generation"] == blobs[V1][0]
    assert all(d[k] is None for k in ("t_start_gaia", "t_end_gaia", "detector_family", "object_generation"))
    assert d["reason"] == recovery.DYNAMICAL_REASON


@pytest.mark.parametrize("records,status", [
    ([v21(t_peak=1200.00002)], "NO_MATCH"),
    ([v21(t_peak=1199.999999999)], "NO_MATCH"),
    ([v21(source_id=SID + 1)], "NO_MATCH"),
    ([v21(), v21()], "AMBIGUOUS_MATCH"),
    ([v21(source_id=SID - 1), v21()], "EVENT_ID_MISMATCH"),
    ([v21(event_id="different")], "EVENT_ID_MISMATCH"),
    ([v21(t_start=1199.5, t_end=1200.5)], "SYNTHETIC_WINDOW"),
    ([v21(t_start=1199.500005, t_end=1200.500005)], "SYNTHETIC_WINDOW"),
    ([v21(t_end=float("nan"))], "INVALID_WINDOW"),
])
def test_rejected_window_has_diagnostics_and_no_bounds(records, status):
    result, objects = recovery.recover([target()], lambda p: ("42", payload(records)))
    assert result[0]["status"] == status and result[0]["reason"]
    assert result[0].get("t_start_gaia") is None and result[0].get("t_end_gaia") is None
    _, receipt = recovery.products(result, objects, b"roster", "321")
    assert receipt["status"] == "FAILED" and receipt["counts"] == {status: 1}


def test_v1_requires_exact_peak_and_never_uses_top_level_copy():
    records = [dict(source_id=SID, t_peak=1200.000005, t_start=1199.9, t_end=1200.1,
                    all_events=[dict(t_peak=1200.000004, t_start=1199.7, t_end=1200.5)])]
    result, _ = recovery.recover([target("v1")], lambda p: ("42", payload(records)))
    assert result[0]["status"] == "NO_MATCH"


@pytest.mark.parametrize("sid", [float(SID), f"{SID}.0", True, 2**63])
def test_reject_unsafe_json_source_ids(sid):
    with pytest.raises(ValueError, match="exact int64"):
        recovery.recover([target()], lambda p: ("42", payload([v21(source_id=sid)])))


def test_reject_float_roster_source_ids():
    body = roster_bytes([dict(target(), source_id=float(SID))], pa.float64())
    with pytest.raises(ValueError, match="source_id must be int64"):
        recovery.read_roster(body)


@pytest.mark.parametrize("orphan_matches", [True, False])
def test_retry_adopts_only_exact_window_recovery_orphan(orphan_matches):
    from google.api_core.exceptions import PreconditionFailed

    objects = {recovery.PARQUET: b"projection" if orphan_matches else b"other"}

    class Blob:
        generation = 17

        def __init__(self, path):
            self.path = path

        def upload_from_string(self, data, *, content_type, if_generation_match, checksum):
            assert if_generation_match == 0 and checksum == "crc32c"
            if self.path in objects:
                raise PreconditionFailed("already exists")
            objects[self.path] = data

        def download_as_bytes(self, *, if_generation_match, timeout, checksum):
            assert if_generation_match == self.generation and checksum == "crc32c"
            return objects[self.path]

    class Bucket:
        blob = staticmethod(Blob)

        def get_blob(self, path, *, timeout):
            return self.blob(path) if path in objects else None

    if orphan_matches:
        recovery.publish(Bucket(), b"projection", b"receipt")
        recovery.publish(Bucket(), b"projection", b"receipt")
        assert objects == {recovery.PARQUET: b"projection", recovery.RECEIPT: b"receipt"}
    else:
        with pytest.raises(ValueError, match="differs from the create-only payload"):
            recovery.publish(Bucket(), b"projection", b"receipt")
        assert objects == {recovery.PARQUET: b"other"}


@pytest.mark.parametrize("status", ["local_only", "publish", "no_match"])
def test_run_uses_generation_pins_and_create_only_receipt_last(tmp_path, monkeypatch, status):
    body = roster_bytes([target(), dynamic()])
    detector = payload([v21(t_peak=1200.1 if status == "no_match" else 1200.)])
    lock = tmp_path / "plan.tsv"
    lock.write_text(f"v21\t000\t123\t{len(detector)}\n", encoding="ascii")
    monkeypatch.setattr(recovery, "LOCK", lock)
    monkeypatch.setattr(recovery, "ROSTER_SHA256", recovery.sha256(body))
    monkeypatch.setattr(recovery, "EXPECTED", {"v2.1": 1, "dynamical": 1})
    monkeypatch.setattr(recovery, "EXPECTED_OBJECTS", 1)
    uploads = []

    class Blob:
        def __init__(self, path, generation=None):
            self.path, self.generation = path, generation

        def download_as_bytes(self, *, if_generation_match, timeout, checksum):
            assert checksum == "crc32c" and if_generation_match == self.generation
            return {inputs.TARGET: body, V21: detector}[self.path]

        def upload_from_string(self, data, *, content_type, if_generation_match, checksum):
            assert if_generation_match == 0 and checksum == "crc32c"
            uploads.append((self.path, data))

    class Bucket:
        def blob(self, path, generation=None):
            if path == V21:
                assert generation == 123
            return Blob(path, generation)

        def get_blob(self, path, timeout):
            assert path == inputs.TARGET
            return Blob(path, generation=456)

    out = tmp_path / "out"
    if status == "no_match":
        with pytest.raises(ValueError, match="incomplete"):
            recovery.run(Bucket(), out, workers=1, upload=True)
        assert not uploads
    else:
        recovery.run(Bucket(), out, workers=1, upload=status == "publish")
    receipt = json.loads((out / recovery.RECEIPT.rsplit("/", 1)[1]).read_bytes())
    if status == "publish":
        assert [p for p, _ in uploads] == [recovery.PARQUET, recovery.RECEIPT]
        assert receipt["parquet"]["sha256"] == recovery.sha256(uploads[0][1])
    else:
        assert not uploads


def test_cli_uses_only_vm_service_account(tmp_path, monkeypatch):
    credential, bucket = object(), object()
    auth = ModuleType("google.auth")
    compute = ModuleType("google.auth.compute_engine")
    compute.Credentials = lambda: credential
    google = ModuleType("google")
    cloud = ModuleType("google.cloud")

    def client(**kwargs):
        assert kwargs == dict(project=recovery.PROJECT, credentials=credential)
        return SimpleNamespace(bucket=lambda name: bucket if name == recovery.BUCKET else None)

    cloud.storage = SimpleNamespace(Client=client)
    for module in (google, auth, compute, cloud):
        monkeypatch.setitem(sys.modules, module.__name__, module)
    called = []
    def run(*args, **kwargs):
        called.append((args, kwargs))
        for name in (recovery.PARQUET, recovery.RECEIPT):
            (args[1] / Path(name).name).touch()

    monkeypatch.setattr(recovery, "run", run)
    recovery.main(["--out", str(tmp_path), "--publish"])
    assert called == [((bucket, tmp_path), dict(workers=8, upload=True))]
