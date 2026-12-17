#!/usr/bin/env python3
"""Unit tests for night_v21_worker atomic create-only .done marker and GOLD-10 probe formatting."""
from __future__ import annotations
import json
import sys
from pathlib import Path
from google.api_core.exceptions import PreconditionFailed

sys.path.insert(0, str(Path(__file__).resolve().parent))
import night_v21_worker as w


class FakeBlob:
    def __init__(self, store: dict[str, bytes], name: str):
        self._store = store
        self.name = name

    def exists(self) -> bool:
        return self.name in self._store

    def upload_from_string(self, data: str, content_type: str = "", if_generation_match=None):
        if if_generation_match == 0 and self.name in self._store:
            raise PreconditionFailed("already exists")
        self._store[self.name] = data.encode("utf-8")


class FakeBucket:
    def __init__(self):
        self.name = "fake-bucket"
        self.store: dict[str, bytes] = {}

    def blob(self, name: str) -> FakeBlob:
        return FakeBlob(self.store, name)


def test_create_only_done_marker_atomic():
    b = FakeBucket()
    assert w._write_create_only_done_marker(b, "dr4_night_v21/tiles/80100/v21_abc.done", {"ok": 1}) is True
    # Second attempt MUST fail precondition and return False without overwriting!
    assert w._write_create_only_done_marker(b, "dr4_night_v21/tiles/80100/v21_abc.done", {"ok": 2}) is False
    saved = json.loads(b.store["dr4_night_v21/tiles/80100/v21_abc.done"].decode("utf-8"))
    assert saved["ok"] == 1


def test_gold10_constants_and_report(monkeypatch):
    assert len(w.PRIORITY_GOLD_TILES) == 8
    # Canary IDs are loaded from GAIA_V21_CANARY_IDS (empty by default in the public export).
    syn = tuple(f'90000000000000000{i:02d}' for i in range(1, 11))
    monkeypatch.setattr(w, 'GOLD10_SOURCE_IDS', syn)
    monkeypatch.setattr(w, 'GOLD10_INT_SET', {int(x) for x in syn})
    assert len(w.GOLD10_SOURCE_IDS) == 10
    assert len(w.GOLD10_INT_SET) == 10

    class DummyBundle:
        cut_config_hash = "deadbeef1234567890"
        threshold_primary = 0.99
        threshold_strict = 0.996

    b = FakeBucket()
    probe = {
        w.GOLD10_SOURCE_IDS[0]: {"source_id": w.GOLD10_SOURCE_IDS[0], "tile_id": "80100", "accepted_primary": True, "accepted_strict": True, "ensemble_score": 0.999},
        w.GOLD10_SOURCE_IDS[1]: {"source_id": w.GOLD10_SOURCE_IDS[1], "tile_id": "8022", "accepted_primary": True, "accepted_strict": False, "ensemble_score": 0.992},
    }
    w._upload_gold10_report(b, DummyBundle(), "dr4_night_v21", probe)
    rep = json.loads(b.store["dr4_night_v21/gold10_blind_recovery_check.json"].decode("utf-8"))
    assert rep["n_gold_targets"] == 10
    assert rep["n_found_in_tiles"] == 2
    assert rep["n_recovered_primary"] == 2
    assert rep["n_recovered_strict"] == 1
    assert len(rep["stars"]) == 10


if __name__ == "__main__":
    import pytest
    raise SystemExit(pytest.main([__file__]))
    print("WORKER_UNIT_TESTS_PASSED", flush=True)
