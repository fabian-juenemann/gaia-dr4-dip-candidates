"""Private H6P1G stage-one proof consumer. No sender and no historical ledger writes.

The issuer works in the independently admitted producer tree and retains the
original evidence. This consumer checks the derived cache against a distinct,
externally pinned transcript. It never labels a cache digest as a raw digest.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re

from . import egress, horizons_egress as hz, moving_objects as mo

# Technical identities from h6_einzel106_1213.py:15-22 and the active pin
# in cat1/egress.py on a28cff35. These never activate that pin on a successor.
# Owner advance GO. Exact private chat record, owner_answer_20261213zh_h6_go.txt.
_AUTHORITY = "5cc019f81103b12408984567bb9c61dbf3de709816103bb37805391663859453"
_REFERENCE = "research/horizons_epochs_owner_go_repin_20261212_a7872d648a49.json"
_APPROVAL = "4f3fde3108c9a309e8eba352383b927d4112fabb7ab898e3934db6b656d017b6"
_ORDER = "9ef03dade1aaa59e89e0f15ec5cc2adfca5ba191bb0a29ea391d81cef4c86624"


def _need(ok):
    if not ok:
        raise ValueError("Incomplete or conflicting private H6P1G control proof")


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _digest(obj):
    return _sha(json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode())


def _pin(v):
    return type(v) is str and re.fullmatch("[0-9a-f]{64}", v) is not None


def _bytes(path):
    _need(path.is_absolute() and path.resolve(strict=True) == path)
    return hz._regular_file_bytes(path)


def _snapshot(folder, mpcorb):
    path = hz._check_regular_path(folder / "MPCORB.DAT.gz")
    info = json.loads(_bytes(folder / "mpcorb.json"), object_pairs_hook=egress.unique_fields)
    _need(info["bytes"] == path.stat().st_size and path.resolve(strict=True) == path
          and info["sha256"] == mpcorb == mo.sha256_file(path))


def _cache(folder, key, origin):
    path = folder / (key + ".json")
    meta = path.with_suffix(".meta.json")
    _need(not (meta.exists() or meta.is_symlink()))
    raw = _bytes(path)
    _need(len(raw) == origin["bytes"] and _sha(raw) == origin["sha256"])
    payload = json.loads(raw, object_pairs_hook=egress.unique_fields)
    _need(type(payload) is dict and not payload.get("error")
          and payload["signature"]["version"] == hz.HORIZONS_API_VERSION
          and payload["signature"]["source"] == hz.HORIZONS_API_SOURCE
          and (json.dumps(payload, sort_keys=True, indent=2, allow_nan=False) + "\n").encode() == raw)
    return payload


def _read(folder, item, parser_pin):
    key = item["params_sha256"]
    _need(_pin(key) and _pin(parser_pin))
    params = item["request"]
    key2, _, name, epochs = hz.horizons_params_key(params)
    _need(key == key2 and len(epochs) == 1 and
          params == dict(mo.observer_request_params(name, list(epochs), photometry=False),
                         format="json", CSV_FORMAT="YES"))
    payload = _cache(folder, key, item["objects"]["cache"])
    parsed = mo.parse_observer(payload, list(epochs), name, photometry=False)
    _need(_digest(parsed) == parser_pin)
    return parsed


def _parse(folder, raw, pin, fixed, reader):
    # The reviewed launcher must carry an independently authorized pin. The
    # compatibility issuer also commits to it in its own approved evidence.
    from .controls import KINDS
    from tools.run_class import _loads_strict
    _need(_pin(pin) and _sha(raw) == pin)
    doc = _loads_strict(raw)
    _need(type(doc) is dict and set(doc) == {
        "source", "consumer", "authority_sha256", "d10_attested", "private_comparison",
        "requests", "parsed_sha256", "spice", "history_unknown", "groups"})
    _need(doc["source"] == fixed["producer_sha"] and doc["consumer"] == reader
          and doc["authority_sha256"] == _AUTHORITY and doc["d10_attested"] is True
          and doc["history_unknown"] is True and doc["groups"] == list(KINDS)
          and hz._is_valid_spice_hashes(doc["spice"]))
    proof = doc["private_comparison"]
    _need(proof["kind"] == "H6ARCH96_PRIVATE_COMPARISON" and proof["transport_attempts"] is None
          and proof["release_authority"] is False and proof["d10_checked_here"] is False)
    ctx = proof["context"]
    _need(ctx["run"] == fixed["seed_from"].split("/", 3)[3].removesuffix("out")
          and ctx["code"] == doc["source"] and ctx["manifest_sha256"] == fixed["manifest_sha256"]
          and ctx["manifest_generation"] == fixed["manifest_generation"]
          and ctx["class_name"] == hz.HORIZONS_CONTROL_CLASS
          and ctx["approval_reference"] == _REFERENCE and ctx["approval_sha256"] == _APPROVAL
          and _pin(ctx["approval_projection_sha256"]) and _pin(ctx["mpcorb_sha256"]) and _pin(ctx["pairs_sha256"]))
    _snapshot(folder.parent, ctx["mpcorb_sha256"])
    entries = proof["entries"]
    _need(type(entries) is list and len(entries) == len(doc["requests"]) == mo.cfg.SSO_CONTROL_N
          and _digest(entries) == proof["entries_sha256"]
          and type(doc["requests"]) is list and type(doc["parsed_sha256"]) is list)
    objects, requests, bodies, pairs = set(), [], bytearray(), []
    for i, (entry, request, parsed) in enumerate(zip(
            entries, doc["requests"], doc["parsed_sha256"], strict=True)):
        _need(type(entry["position"]) is int and entry["position"] == i
              and entry["context_sha256"] == _digest(ctx)
              and _pin(entry["body_sha256"]) and type(entry["body_bytes"]) is int
              and entry["body_bytes"] > 0)
        objs = entry["objects"]
        _need(set(objs) == {"archive", "checkpoint", "cache"})
        for value in objs.values():
            _need(type(value["observed_generation"]) is int and value["observed_generation"] > 0
                  and type(value["bytes"]) is int and value["bytes"] > 0 and _pin(value["sha256"]))
        a, c, derived = objs["archive"], objs["checkpoint"], objs["cache"]
        _need(a["name"] == c["name"] and a["bytes"] == c["bytes"] and a["sha256"] == c["sha256"]
              and re.fullmatch(r"moving/horizons_replies/control_200/[a-f0-9]{32}\.json", a["name"])
              and a["name"] not in objects and derived["sha256"] != entry["body_sha256"])
        objects.add(a["name"])
        key, cmd, _, epochs = hz.horizons_params_key(request)
        pair = [cmd, *epochs]
        _need(key == entry["params_sha256"] and entry["pair_sha256"] == _digest(pair) and len(epochs) == 1
              and derived["name"] == "moving/horizons/" + key + ".json" and pair not in pairs)
        pairs.append(pair)
        bodies.extend(bytes.fromhex(entry["body_sha256"]))
        item = dict(entry, request=request)
        _read(folder, item, parsed)
        requests.append((item, parsed))
    _need(_digest(pairs) == ctx["pairs_sha256"] and _sha(bytes(bodies)) == _ORDER)
    _need({p.name for p in folder.iterdir()} == {e["params_sha256"] + ".json" for e in entries})
    return ctx["mpcorb_sha256"], doc["spice"], tuple(requests)


class _Use:
    """One group's ordered, private, non-transport input. Never a live source."""

    def __init__(self, owner, kind):
        _need(type(owner) is Replay and owner.current is None and kind == owner.next)
        self.owner, self.kind, self.pos, self.live = owner, kind, 0, True

    def _active(self):
        _need(self.live and self.owner.current is self and self.owner.next == self.kind)

    def verify(self, request_class, params, path, mpcorb, spice):
        self._active()
        self.live = False
        _need(request_class == hz.HORIZONS_CONTROL_CLASS and mpcorb == self.owner.mpcorb
              and spice == self.owner.spice and self.pos < len(self.owner.rows))
        item, parsed = self.owner.rows[self.pos]
        _need(params == item["request"]
              and path == self.owner.folder / (item["params_sha256"] + ".json"))
        try:
            values = _read(self.owner.folder, item, parsed)
        except Exception:
            raise ValueError("Invalid H6P1G observed control response") from None
        self.pos += 1
        self.live = True
        return values, {"origin": "H6P1G_OFFLINE", "position": item["position"],
                        "proof_sha256": self.owner.pin}

    def finish(self, out):
        self._active()
        self.live = False
        from tools.run_class import _loads_strict
        actual = _loads_strict(_bytes(out / "moving" / "summary.json"))
        marked = len(mo.read_inputs(out))
        n = len(self.owner.rows) if marked else 0
        for key, value in (("n_marked", marked), ("n_controls", n), ("n_horizons_cached", n),
                           ("n_horizons_live_ok", 0), ("n_horizons_live_failed", 0),
                           ("n_horizons_volume_limited", 0)):
            _need(type(actual[key]) is int and actual[key] == value)
        _need(self.pos == n and actual["circuit_breaker_tripped"] is False)
        if marked:
            _need(actual["horizons_live_classes"] == [] and actual["horizons_binding_errors"] == {}
                  and actual["control_n_compared"] == n)
        else:
            _need(actual["reason"] == "NO_MARKED_TRANSITS")
        self.owner.completed.append((self.kind, n))
        self.owner.current = None


class Replay:
    """Only for the proved fixed recovery. A process restart requires new authority."""

    def __init__(self, data):
        from .controls import KINDS
        from cloud.seed_run import _H6P1G_FIXED as fixed, _h6p1g_admission
        from tools.run_class import _loads_strict
        env = os.environ
        reader = env["WORK_CODE_SHA"]
        cmp = _h6p1g_admission(fixed["seed_from"], env["SEED_MANIFEST_SHA256"], reader,
                               env["RUN_CLASS"], Path(env["H6P1G_COMPATIBILITY"]),
                               env["H6P1G_COMPATIBILITY_SHA256"])
        seed = _loads_strict(_bytes(data / "seed_moving" / "seed.json"))
        actual = dict(seed["h6p1g_compatibility"])
        exit_generation = actual.pop("exit_generation")
        _need(actual == cmp and exit_generation == "1797074201764280"  # cloud/seed_run.py:_h6p1g_object and exit check
              and seed["manifest_sha256"] == fixed["manifest_sha256"]
              and seed["seed_from"] == fixed["seed_from"] and seed["run_class"] == "RELEASE"
              and seed["commit_sha"] == fixed["producer_sha"]
              and seed["file_count"] == fixed["file_count"] and seed["sha256"] == fixed["restore_sha256"])
        self.folder = data / "moving" / "horizons"
        self.pin = env["H6NACH_RECEIPT_SHA256"]
        self.mpcorb, self.spice, self.rows = _parse(
            self.folder, _bytes(Path(env["H6NACH_RECEIPT"])), self.pin, fixed, reader)
        self.groups, self.current, self.completed = tuple(KINDS), None, []

    @property
    def next(self):
        return self.groups[len(self.completed)] if len(self.completed) < len(self.groups) else None

    def begin(self, kind, snapshot):
        _need(self.current is None and kind is not None and kind == self.next
              and snapshot == self.folder.parent)
        _snapshot(snapshot, self.mpcorb)
        self.current = _Use(self, kind)
        return self.current

    def result(self):
        _need(self.current is None and tuple(k for k, _ in self.completed) == self.groups)
        return dict(proof_sha256=self.pin, groups=dict(self.completed), attempt_history=None)
