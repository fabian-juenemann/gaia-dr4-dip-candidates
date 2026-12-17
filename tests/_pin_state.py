"""Shared pin-state validation helpers for tests that inspect live *_APPROVAL pins."""

import ast
from contextlib import contextmanager
from pathlib import Path
import subprocess

from cat1 import egress, horizons_egress as he

ROOT = Path(__file__).resolve().parents[1]
_REAL_POPEN = subprocess.Popen
# Fail at import when a test fixture has already replaced Popen (tests/conftest.py imports this module before any test).
assert isinstance(_REAL_POPEN, type), f"_pin_state imported while subprocess.Popen is patched: {_REAL_POPEN!r}"

SCOPED_PIN_TO_PURPOSE = {
    "DZA_APPROVAL": "dza_range",
    "DZA_PILOT_APPROVAL": "dza_runlist_pilot",
    "DZA_LARGE_APPROVAL": "dza_runlist_large",
    "DZA_LARGE_ROWS_APPROVAL": "dza_runlist_large_rows",
    "SIMBAD_APPROVAL": "simbad_shortlist",
    "ATLAS_APPROVAL": "atlas_shortlist",
}
SCOPED_PIN_EXPECTED_STAGE = {
    "DZA_LARGE_APPROVAL": "index",
    "DZA_LARGE_ROWS_APPROVAL": "rows",
}
SYNTHETIC_D10_CONTACT = "pinaware-hash-only@example.invalid"
SYNTHETIC_D10_VERBATIM = (
    f"--- verbatim begin ---\n{SYNTHETIC_D10_CONTACT}\n--- verbatim end ---\n".encode("utf-8")
)


def _assert_reviewed_parent_ancestor(root: Path, reviewed_parent: str) -> None:
    """Verify reviewed_parent is an ancestor of HEAD when running inside a Git checkout."""
    if not (root / ".git").exists():
        return
    proc = _REAL_POPEN(
        ["git", "-C", str(root), "merge-base", "--is-ancestor", reviewed_parent, "HEAD"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    _, stderr = proc.communicate()
    assert proc.returncode == 0, (
        f"reviewed_parent {reviewed_parent} is not an ancestor of HEAD in {root}: "
        f"{stderr.strip()}"
    )


@contextmanager
def _hash_pin_only_d10_reader():
    """Run the real Horizons validator using only the committed D10 SHA-256 pin (no D10 file)."""
    real_d10_pin = he.HORIZONS_D10_RECORD_SHA256
    assert isinstance(real_d10_pin, str) and egress.HEX_SHA256.fullmatch(real_d10_pin) is not None
    orig_reader = he.read_d10_record

    @egress.policy_gate
    def _stub_read_d10_record(d10_record_path=None, *, expected_sha256=None):
        if expected_sha256 is not None and expected_sha256 != real_d10_pin:
            raise egress.Denied("HORIZONS_D10_RECORD_HASH_MISMATCH")
        return SYNTHETIC_D10_VERBATIM

    he.read_d10_record = _stub_read_d10_record
    try:
        yield
    finally:
        he.read_d10_record = orig_reader


def _assert_horizons_pin_closed_or_valid(*, check_ancestor: bool = True):
    pin = egress.HORIZONS_APPROVAL
    if pin is None:
        assert egress.HORIZONS_APPROVAL_HISTORY == ()
        assert egress.HORIZONS_USER_AGENT is None
        return None

    assert isinstance(pin, tuple) and len(pin) == 2
    with _hash_pin_only_d10_reader():
        approval, wire_ua = he._active_horizons_approval_with_ua(check_reviewed_code=False)
        assert approval["approval_reference"] == pin[0]
        assert approval["approval_sha256"] == pin[1]
        if approval["prior_horizons_approval"] is None:
            assert len(egress.HORIZONS_APPROVAL_HISTORY) == 1
        assert approval["decision"] == "OWNER_GO"
        assert approval["allowed_classes"] == [he.HORIZONS_CONTROL_CLASS]
        assert approval["volume_caps"][he.HORIZONS_PREFILTER_CLASS] is None
        he._assert_no_private_contact(approval)
        assert SYNTHETIC_D10_CONTACT in wire_ua

        verified = he.verify_horizons_approval(he.HORIZONS_CONTROL_CLASS, check_reviewed_code=False)
        assert verified["approval_sha256"] == pin[1]
        try:
            he.verify_horizons_approval(he.HORIZONS_PREFILTER_CLASS, check_reviewed_code=False)
        except egress.Denied:
            pass
        else:
            raise AssertionError("Pin 2 (prefilter_recheck) must remain closed")

    if check_ancestor:
        _assert_reviewed_parent_ancestor(egress.ROOT, approval["reviewed_parent"])
    egress_file = egress.ROOT / "cat1/egress.py"
    if egress_file.is_file():
        egress.normalize_approval_pins(egress_file.read_bytes())
    return approval


def assert_pin_closed_or_valid(pin_name: str, *, check_ancestor: bool = True):
    """Accept ONLY a closed pin or a pin validated by the real egress validator."""
    assert set(SCOPED_PIN_TO_PURPOSE) == set(egress.SCOPED_APPROVAL_PINS)
    assert egress.APPROVAL_PINS == egress.SCOPED_APPROVAL_PINS | {"HORIZONS_APPROVAL"}
    if pin_name not in egress.APPROVAL_PINS:
        raise AssertionError(f"Unknown approval pin: {pin_name!r}")

    if pin_name == "HORIZONS_APPROVAL":
        return _assert_horizons_pin_closed_or_valid(check_ancestor=check_ancestor)

    pin = getattr(egress, pin_name)
    if pin is None:
        return None

    purpose = SCOPED_PIN_TO_PURPOSE[pin_name]
    approval = egress.scoped_approval(purpose)
    assert pin == (approval["approval_reference"], approval["approval_sha256"])
    expected_stage = SCOPED_PIN_EXPECTED_STAGE.get(pin_name)
    if expected_stage is not None:
        assert approval["stage"] == expected_stage
    if check_ancestor:
        _assert_reviewed_parent_ancestor(egress.ROOT, approval["reviewed_parent"])
    return approval


def reset_horizons_egress_to_closed(raw: bytes) -> bytes:
    """Return cat1/egress.py bytes with Horizons pin lines reversed to closed via the real helper."""
    module = ast.parse(raw)
    pin_val = ast.literal_eval(he._single_top_level_assign(module, "HORIZONS_APPROVAL").value)
    hist_val = ast.literal_eval(he._single_top_level_assign(module, "HORIZONS_APPROVAL_HISTORY").value)
    ua_val = ast.literal_eval(he._single_top_level_assign(module, "HORIZONS_USER_AGENT").value)
    if pin_val is None:
        assert hist_val == () and ua_val is None
        assert b"HORIZONS_APPROVAL = None\n" in raw
        assert b"HORIZONS_APPROVAL_HISTORY = ()\n" in raw
        assert b"HORIZONS_USER_AGENT = None\n" in raw
        return raw

    assert isinstance(pin_val, tuple) and len(pin_val) == 2
    assert isinstance(hist_val, tuple) and len(hist_val) >= 1 and hist_val[-1] == (pin_val[0], pin_val[1], None)
    # Unwind a Pin 1 state or any re-pin chain one link at a time via the real restore helper, which checks
    # at every step that the active pin line, the last history entry and the prior entry match.
    closed = raw
    for depth in range(len(hist_val), 0, -1):
        ref, digest, manifest = hist_val[depth - 1]
        assert manifest is None
        prior = None if depth == 1 else hist_val[depth - 2][:2]
        closed = he.restore_horizons_reviewed_pin(closed, ref, digest, prior_approval=prior, user_agent=ua_val)
        step = ast.parse(closed)
        assert ast.literal_eval(he._single_top_level_assign(step, "HORIZONS_APPROVAL").value) == prior
        assert ast.literal_eval(he._single_top_level_assign(step, "HORIZONS_APPROVAL_HISTORY").value) == hist_val[:depth - 1]
    assert egress.normalize_approval_pins(closed) == egress.normalize_approval_pins(raw)
    assert b"HORIZONS_APPROVAL = None\n" in closed
    assert b"HORIZONS_APPROVAL_HISTORY = ()\n" in closed
    assert b"HORIZONS_USER_AGENT = None\n" in closed
    return closed


def reset_pin_to_closed(raw: bytes, pin_name: str) -> bytes:
    """Return cat1/egress.py bytes with pin_name reversed to closed via the real restore helper."""
    if pin_name not in egress.APPROVAL_PINS:
        raise AssertionError(f"Unknown approval pin: {pin_name!r}")
    if pin_name == "HORIZONS_APPROVAL":
        return reset_horizons_egress_to_closed(raw)

    module = ast.parse(raw)
    pin_val = ast.literal_eval(he._single_top_level_assign(module, pin_name).value)
    closed_line = f"{pin_name} = None".encode("ascii")
    if pin_val is None:
        assert raw.split(b"\n").count(closed_line) == 1
        return raw

    assert isinstance(pin_val, tuple) and len(pin_val) == 2
    closed = egress._restore_reviewed_pin(raw, pin_name, pin_val[0], pin_val[1])
    assert egress.normalize_approval_pins(closed) == egress.normalize_approval_pins(raw)
    assert closed.split(b"\n").count(closed_line) == 1
    return closed
