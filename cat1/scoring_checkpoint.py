"""Private, create-only checkpoint of the three diagnostic projections before selection.

The independent caller retains the expected payload and comparison digests, the
preflight code/producer pins and the ordered roster. A file cannot issue those
pins. Restoration never issues live evidence, controls or release permission.
"""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import stat

from . import calibration_receipt as cr, controls, scoring_individual as third, scoring_pair as pair, tiers


def _need(ok):
    if not ok:
        raise ValueError("invalid private candidate checkpoint")


# technical: scoring_individual._calibration uses integer keys, _evaluate preserves tuples,
# quota_counts has tuple keys. No pickle, implicit key conversion or imports.
_TAGS = {list: "list", tuple: "tuple", dict: "map", Counter: "counter"}


def _pack(value):
    kind = type(value)
    if value is None or kind in (bool, int, float, str):
        return value
    _need(kind in _TAGS)
    if kind in (dict, Counter):
        items = [[_pack(k), _pack(v)] for k, v in value.items()]
    else:
        items = [_pack(v) for v in value]
    return [_TAGS[kind], items]


def _unpack(value):
    if type(value) is not list:
        _need(value is None or type(value) in (bool, int, float, str))
        return value
    tag, items = value
    _need(type(items) is list)
    if tag in ("tuple", "list"):
        values = [_unpack(v) for v in items]
        return tuple(values) if tag == "tuple" else values
    _need(tag in ("counter", "map"))
    result = Counter() if tag == "counter" else {}
    for k, v in items:
        key = _unpack(k)
        _need(key not in result)
        result[key] = _unpack(v)
    return result


def _encode(item):
    return json.dumps(_pack(item), allow_nan=False, separators=(",", ":")).encode("ascii") + b"\n"


def _check(result, *, expected_producer_sha256, expected_code_sha256, expected_comparison_sha256, roster):
    _need(os.environ.get("RUN_CLASS") == "PROBE")
    _validate(result, expected_producer_sha256=expected_producer_sha256, expected_code_sha256=expected_code_sha256,
              expected_comparison_sha256=expected_comparison_sha256, roster=roster)


def _validate(result, *, expected_producer_sha256, expected_code_sha256, expected_comparison_sha256, roster):
    """Shared integrity checks. No filesystem, run authority or class selection."""
    for p in (expected_producer_sha256, expected_code_sha256, expected_comparison_sha256):
        _need(type(p) is str and cr._is_hex64(p))
    comp, tiers_out, trace = result
    old = comp["pair"]
    rows = comp["individual"]["rows"]
    pin = comp["binding"]
    _need(pin["release_authority"] is False and pin["selected_after_dr4"] is True)
    _need(comp["comparison_sha256"] == expected_comparison_sha256 == pair._digest(pin))
    _need(pin["code_sha256"] == expected_code_sha256 == third.code_sha256())
    _need(pin["producer_sha256"] == expected_producer_sha256)
    _need(pin["input_sha256"] == old["binding"]["inputs_sha256"])
    _need(pin["pair_binding_sha256"] == pair._digest(old["binding"]))
    _need(pin["pair_rows_sha256"] == pair._digest(old["rows"]))
    _need(pin["individual_sha256"] == pair._digest(rows))
    _need(pin["quota_trace_sha256"] == pair._digest(trace))
    _need(pin["tiers_sha256"] == pair._digest(tiers_out))
    _need(pin["paired_tables_sha256"] == pair._digest(old["tables"]))
    _need(type(roster) in (list, tuple) and roster and all(tiers._is_int64_id(i) for i in roster))
    _need(list(roster) == sorted(set(roster)))
    _need(pin["input_sha256"] == pair._digest([(r["source_id"], r["input_sha256"]) for r in rows]))
    _need(old["summary"] == pair.summarise(old["rows"], roster))
    _need(set(old["tables"]) == set(old["quota_counts"]) == set(pair.POLICIES))
    counts = {p: Counter() for p in third.POLICIES}
    for i, original, row, gate, projected, *both in zip(
            roster, old["rows"], rows, trace, tiers_out, *(old["tables"][p] for p in pair.POLICIES), strict=True):
        _need(all(type(v["source_id"]) is int and v["source_id"] == i for v in
                  (original, row, gate, projected, projected["tier"], *both)))
        _need(all(v["input_sha256"] == row["input_sha256"] for v in (original, gate, projected)))
        _need(projected["proof_sha256"] == row["proof_sha256"])
        _need(projected["tier"]["candidate_class"] == row["decision"]["candidate_class"])
        _need(row["n_distinct_scans"] == gate["n_distinct_scans"] == original["n_distinct_scans"])
        _need(row["recurrence"] == gate["recurrence"])
        _need(all(type(key) is int for k in ("calibration", "individual_tests") for key in row[k]))
        for arm, projected_arm in zip(pair.POLICIES, both, strict=True):
            _need(projected_arm["candidate_class"] == original[arm]["candidate_class"])
        for arm in third.POLICIES:
            flag = (row["quota"] if arm == "individual" else gate[arm])["eligible"]
            _need(type(flag) is bool)
            if flag:
                r = gate["recurrence"]
                key = r if r in controls.RECURRENCES else controls.UNAVAILABLE_RECURRENCE
                counts[arm][gate["n_distinct_scans"], key] += 1
    supplied = dict(old["quota_counts"], individual=comp["individual"]["quota_counts"])
    _need(all(type(h) is Counter for h in supplied.values()))
    _need(third._controls(counts) == comp["controls"] == third._controls(supplied))
    _need(pair._digest(comp["controls"]) == pin["controls_sha256"])


def _records(result):
    # technical: stream one source per line. No row-size cap or extra float conversion.
    comp, tiers_out, trace = result
    old = comp["pair"]
    yield _encode((cr.file_sha256(__file__), comp["binding"], comp["comparison_sha256"], comp["controls"],
                   old["binding"], old["summary"], old["quota_counts"], comp["individual"]["quota_counts"]))
    for pack in zip(old["rows"], comp["individual"]["rows"], tiers_out, trace,
                    *(old["tables"][p] for p in pair.POLICIES), strict=True):
        yield _encode(pack)


def checkpoint_pin(result, **expected):
    """Call on the trusted result, before writing. Retain the digest outside the checkpoint."""
    _check(result, **expected)
    digest = sha256()
    for chunk in _records(result):
        digest.update(chunk)
    return digest.hexdigest()


# technical: POSIX owner-only checkpoint directories 0700 and files 0600.
def _location(directory):
    root = Path(directory)
    _need(os.name == "posix" and os.environ.get("RUN_CLASS") == "PROBE")
    _need(root.is_absolute() and root.parent.resolve(strict=True) == root.parent and root.name not in ("", ".."))
    return root


def _sync(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write(path, chunks):
    with path.open("xb") as f:
        os.fchmod(f.fileno(), 0o600)
        for raw in chunks:
            _need(f.write(raw) == len(raw))
        f.flush()
        os.fsync(f.fileno())


def _regular(path):
    info = path.lstat()
    _need(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.geteuid()
          and stat.S_IMODE(info.st_mode) == 0o600)
    return path


def _load(root, pin, expected):
    _need(root.resolve(strict=True) == root and stat.S_IMODE(root.stat().st_mode) == 0o700
          and root.stat().st_uid == os.geteuid())
    file = _regular(root / "projection")
    _need(cr.file_sha256(file) == pin)
    result = _read_projection(file)
    _need(checkpoint_pin(result, **expected) == pin and cr.file_sha256(_regular(file)) == pin)
    return result


def _read_projection(file):
    with file.open("rb") as stream:
        code, binding, check, targets, pair_binding, summary, quotas, counts = _unpack(json.loads(next(stream)))
        _need(code == cr.file_sha256(__file__))
        tables = {p: [] for p in pair.POLICIES}
        old, rows, tiers_out, trace = [], [], [], []
        for raw in stream:
            a, b, projected, gates, *arms = _unpack(json.loads(raw))
            old.append(a)
            rows.append(b)
            tiers_out.append(projected)
            trace.append(gates)
            for p, r in zip(pair.POLICIES, arms, strict=True):
                tables[p].append(r)
    original = dict(binding=pair_binding, rows=old, summary=summary, tables=tables, quota_counts=quotas)
    comp = dict(pair=original, individual=dict(rows=rows, quota_counts=counts), controls=targets,
                binding=binding, comparison_sha256=check)
    return comp, tiers_out, trace


def save(directory, result, *, expected_sha256, **expected):
    """Exclusive POSIX directory. Write completion only after a full readback."""
    root = _location(directory)
    _need(checkpoint_pin(result, **expected) == expected_sha256)
    root.mkdir(mode=0o700)
    _sync(root.parent)
    _write(root / "projection", _records(result))
    _sync(root)
    _load(root, expected_sha256, expected)
    _write(root / "complete", (expected_sha256.encode("ascii"),))
    _sync(root)


def restore(directory, *, expected_sha256, **expected):
    """No recomputation of tiers and no inference from a partially written attempt."""
    root = _location(directory)
    _need(type(expected_sha256) is str and cr._is_hex64(expected_sha256))
    _need(root.resolve(strict=True) == root)
    marker = expected_sha256.encode("ascii")
    for before in (True, False):
        _need({p.name for p in root.iterdir()} == {"projection", "complete"})
        _need(_regular(root / "complete").read_bytes() == marker)
        if before:
            result = _load(root, expected_sha256, expected)
    return result
