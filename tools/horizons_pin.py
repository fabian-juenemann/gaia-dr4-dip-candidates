"""Activate a reviewed JPL Horizons Pin 1 draft record, or re-pin the active Pin 1 scope (--repin), in cat1/egress.py (no git commit)."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.horizons_pin import main

    raise SystemExit(main())

import argparse
import ast
from datetime import date
import hashlib
import json
from pathlib import Path

from cat1 import egress, horizons_egress as he
from tools import dza_pilot_pin

ROOT = dza_pilot_pin.ROOT
DEFAULT_DRAFT = "research/horizons/e9_owner_go_pin1_20261210.json"
DEFAULT_OUTPUT = "research/horizons_epochs_owner_go_20261210_1.json"


def _set_horizons_pin1_lines(raw, reference, digest, user_agent):
    """Apply the three Pin 1 line edits in cat1/egress.py and verify round-trip restore and normalization."""
    if not isinstance(raw, bytes):
        raise egress.Denied("cat1/egress.py bytes required")
    try:
        module = ast.parse(raw)
    except (SyntaxError, ValueError) as exc:
        raise egress.Denied("Invalid Python in cat1/egress.py") from exc
    lines = raw.split(b"\n")
    expected_unpinned = (
        ("HORIZONS_APPROVAL", b"HORIZONS_APPROVAL = None",
         f'HORIZONS_APPROVAL = ("{reference}", "{digest}")'.encode("ascii")),
        ("HORIZONS_APPROVAL_HISTORY", b"HORIZONS_APPROVAL_HISTORY = ()",
         f'HORIZONS_APPROVAL_HISTORY = (("{reference}", "{digest}", None),)'.encode("ascii")),
        ("HORIZONS_USER_AGENT", b"HORIZONS_USER_AGENT = None",
         f"HORIZONS_USER_AGENT = {json.dumps(user_agent)}".encode("utf-8")),
    )
    for name, before, after in expected_unpinned:
        stmt = he._single_top_level_assign(module, name)
        if stmt.lineno != stmt.end_lineno or lines[stmt.lineno - 1] != before:
            raise egress.Denied(f"Expected closed single-line {before.decode('ascii')} in cat1/egress.py")
        lines[stmt.lineno - 1] = after
    updated = b"\n".join(lines)
    if he.restore_horizons_reviewed_pin(updated, reference, digest, prior_approval=None, user_agent=user_agent) != raw:
        raise egress.Denied("Updated Horizons pin lines failed restore_horizons_reviewed_pin round-trip")
    if egress.normalize_approval_pins(updated) != egress.normalize_approval_pins(raw):
        raise egress.Denied("Updated Horizons pin lines failed normalize_approval_pins invariance")
    return updated


def pin_horizons_pin1(repo, *, expect_head, draft=DEFAULT_DRAFT, output=DEFAULT_OUTPUT,
                      approval_date=None, d10_record_path=None, dry_run=False):
    """Write the activated Pin 1 owner-go JSON and pin cat1/egress.py without committing."""
    repo = Path(repo).resolve()
    if not isinstance(expect_head, str) or egress.CODE_SHA.fullmatch(expect_head) is None:
        raise egress.Denied("Invalid --expect-head SHA")
    dza_pilot_pin._check_clean_tree(repo, allow_untracked_pilot_reviews=False)
    head = dza_pilot_pin._git_head(repo)
    if head != expect_head:
        raise egress.Denied(f"HEAD ({head}) does not match --expect-head ({expect_head})")

    draft_ref = dza_pilot_pin._normalize_ref(repo, draft)
    output_ref = dza_pilot_pin._normalize_ref(repo, output)
    if output_ref == draft_ref:
        raise egress.Denied("Activated Pin 1 output path must be a new file distinct from the draft")
    if dza_pilot_pin._head_blob_entry(repo, output_ref) is not None:
        raise egress.Denied(f"Activated Pin 1 output path already exists at HEAD: {output_ref}")
    out_path = dza_pilot_pin._check_no_symlinks(repo, output_ref)
    if out_path.exists() or out_path.is_symlink():
        raise egress.Denied(f"Activated Pin 1 output path already exists on disk: {output_ref}")

    draft_raw = dza_pilot_pin._read_head_blob(repo, draft_ref)
    doc = json.loads(draft_raw, object_pairs_hook=egress.unique_fields)
    if not isinstance(doc, dict) or set(doc) != he._OWNER_GO_KEYS:
        raise egress.Denied("Invalid Horizons draft record keys")
    if doc["decision"] == "OWNER_GO":
        raise egress.Denied("Draft record must not already have decision == 'OWNER_GO'")
    if doc["allowed_classes"] != [he.HORIZONS_CONTROL_CLASS]:
        raise egress.Denied("Pin 1 tool permits allowed_classes == ['control_200'] only")
    if doc["prior_horizons_approval"] is not None:
        raise egress.Denied("Pin 1 tool requires prior_horizons_approval == null")
    if doc["volume_caps"].get(he.HORIZONS_PREFILTER_CLASS) is not None:
        raise egress.Denied("Pin 1 tool requires volume_caps['prefilter_recheck'] == null")
    he._assert_no_private_contact(doc)
    for item in doc["source_records"]:
        if not isinstance(item, dict) or not isinstance(item.get("role"), str):
            raise egress.Denied("Invalid source_records entry in draft")
        if item["role"] == "d10_user_agent":
            continue
        if set(item) != {"path", "sha256", "role"}:
            raise egress.Denied("Invalid source_records entry in draft")
        egress.verify_research_record(item["path"], item["sha256"], root=repo)

    activated = dict(doc)
    activated["decision"] = "OWNER_GO"
    activated["reviewed_parent"] = head
    if approval_date is not None:
        if not he._valid_iso_date(approval_date):
            raise egress.Denied("Invalid --date ISO date")
        activated["date"] = approval_date
    he._assert_no_private_contact(activated)
    activated_raw = (json.dumps(activated, indent=2, sort_keys=True) + "\n").encode("utf-8")
    activated_sha = hashlib.sha256(activated_raw).hexdigest()

    orig_egress = dza_pilot_pin._read_head_blob(repo, "cat1/egress.py")
    updated_egress = _set_horizons_pin1_lines(orig_egress, output_ref, activated_sha, activated["user_agent"])

    if not dry_run:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with out_path.open("xb") as stream:
            stream.write(activated_raw)
        egress_path = dza_pilot_pin._check_no_symlinks(repo, "cat1/egress.py")
        egress_path.write_bytes(updated_egress)

        if d10_record_path is not None:
            old_root = egress.ROOT
            try:
                egress.ROOT = repo
                he._validate_owner_go_with_ua(
                    output_ref, activated_sha, require_active_pin=False, d10_record_path=d10_record_path,
                )
            finally:
                egress.ROOT = old_root

    return {
        "dry_run": bool(dry_run),
        "approval_reference": output_ref,
        "approval_sha256": activated_sha,
        "reviewed_parent": head,
        "user_agent": activated["user_agent"],
        "allowed_classes": activated["allowed_classes"],
        "commit_command": f"git add {output_ref} cat1/egress.py && git commit -m 'Pin E9 Horizons control_200 owner-go'",
    }


def _active_horizons_pin_lines(raw):
    """Return (pin, history, user_agent, observer_center) of the active Horizons pin in cat1/egress.py bytes."""
    module = ast.parse(raw)
    for name in ("HORIZONS_APPROVAL", "HORIZONS_APPROVAL_HISTORY", "HORIZONS_USER_AGENT"):
        stmt = he._single_top_level_assign(module, name)
        if stmt.lineno != stmt.end_lineno:
            raise egress.Denied(f"Expected a single-line {name} assignment in cat1/egress.py")
    pin, history, user_agent, center = he.horizons_pin_state(raw)
    if pin is None:
        raise egress.Denied("Re-pin requires an active HORIZONS_APPROVAL pin at HEAD")
    if not isinstance(pin, tuple) or len(pin) != 2:
        raise egress.Denied("Invalid HORIZONS_APPROVAL pin")
    if not history or tuple(history[-1][:2]) != pin:
        raise egress.Denied("HORIZONS_APPROVAL_NOT_IN_HISTORY")
    return pin, history, user_agent, center


def _set_horizons_repin_lines(raw, prior, reference, digest, user_agent):
    """Move HORIZONS_APPROVAL from the prior pin to the re-pin record and append it to the history (UA unchanged)."""
    module = ast.parse(raw)
    lines = raw.split(b"\n")
    _, history, _, _ = _active_horizons_pin_lines(raw)
    new_history = history + ((reference, digest, None),)
    edits = (
        ("HORIZONS_APPROVAL", f'HORIZONS_APPROVAL = ("{prior[0]}", "{prior[1]}")'.encode("ascii"),
         f'HORIZONS_APPROVAL = ("{reference}", "{digest}")'.encode("ascii")),
        ("HORIZONS_APPROVAL_HISTORY",
         f"HORIZONS_APPROVAL_HISTORY = {he._format_history_tuple(history)}".encode("utf-8"),
         f"HORIZONS_APPROVAL_HISTORY = {he._format_history_tuple(new_history)}".encode("utf-8")),
    )
    for name, before, after in edits:
        stmt = he._single_top_level_assign(module, name)
        if stmt.lineno != stmt.end_lineno or lines[stmt.lineno - 1] != before:
            raise egress.Denied(f"Unexpected {name} line in cat1/egress.py")
        lines[stmt.lineno - 1] = after
    updated = b"\n".join(lines)
    if he.restore_horizons_reviewed_pin(updated, reference, digest, prior_approval=prior, user_agent=user_agent) != raw:
        raise egress.Denied("Updated Horizons pin lines failed restore_horizons_reviewed_pin round-trip")
    if egress.normalize_approval_pins(updated) != egress.normalize_approval_pins(raw):
        raise egress.Denied("Updated Horizons pin lines failed normalize_approval_pins invariance")
    return updated


def repin_horizons(repo, *, expect_head, output=None, approval_date=None, dry_run=False):
    """Re-bind the active Pin 1 scope (E10REPIN = a) to HEAD as a new create-only record; never commits."""
    repo = Path(repo).resolve()
    if not isinstance(expect_head, str) or egress.CODE_SHA.fullmatch(expect_head) is None:
        raise egress.Denied("Invalid --expect-head SHA")
    dza_pilot_pin._check_clean_tree(repo, allow_untracked_pilot_reviews=False)
    head = dza_pilot_pin._git_head(repo)
    if head != expect_head:
        raise egress.Denied(f"HEAD ({head}) does not match --expect-head ({expect_head})")
    if approval_date is None:
        approval_date = date.today().isoformat()
    if not he._valid_iso_date(approval_date):
        raise egress.Denied("Invalid --date ISO date")

    orig_egress = dza_pilot_pin._read_head_blob(repo, "cat1/egress.py")
    prior, history, user_agent, observer_center = _active_horizons_pin_lines(orig_egress)
    read_blob = lambda ref: dza_pilot_pin._read_head_blob(repo, ref)
    prior_raw = egress.verify_research_record(prior[0], prior[1], read_blob=read_blob)
    prior_doc = json.loads(prior_raw, object_pairs_hook=egress.unique_fields)
    if not isinstance(prior_doc, dict) or set(prior_doc) != he._OWNER_GO_KEYS:
        raise egress.Denied("Invalid active Horizons record keys")
    if prior_doc["user_agent"] != user_agent:
        raise egress.Denied("HORIZONS_USER_AGENT does not match the active record")

    e10_raw = read_blob(he.HORIZONS_REPIN_E10REPIN_ANSWER_PATH)
    if prior_doc["prior_horizons_approval"] is None:
        sources = list(prior_doc["source_records"]) + he.horizons_repin_source_entries(
            hashlib.sha256(e10_raw).hexdigest())
    else:
        sources = list(prior_doc["source_records"])

    output_ref = dza_pilot_pin._normalize_ref(
        repo, output or f"research/horizons_epochs_owner_go_repin_{approval_date.replace('-', '')}_{head[:12]}.json")
    if dza_pilot_pin._head_blob_entry(repo, output_ref) is not None:
        raise egress.Denied(f"Re-pin output path already exists at HEAD: {output_ref}")
    out_path = dza_pilot_pin._check_no_symlinks(repo, output_ref)
    if out_path.exists() or out_path.is_symlink():
        raise egress.Denied(f"Re-pin output path already exists on disk: {output_ref}")

    record = dict(prior_doc)
    record["date"] = approval_date
    record["reviewed_parent"] = head
    record["prior_horizons_approval"] = [prior[0], prior[1]]
    record["source_records"] = sources
    he._assert_no_private_contact(record)
    record_raw = (json.dumps(record, indent=2, sort_keys=True) + "\n").encode("utf-8")
    record_sha = hashlib.sha256(record_raw).hexdigest()

    he.verify_horizons_repin_chain(
        record, output_ref, record_sha, history + ((output_ref, record_sha, None),),
        read_blob=read_blob, observer_center=observer_center,
    )
    updated_egress = _set_horizons_repin_lines(orig_egress, prior, output_ref, record_sha, user_agent)

    if not dry_run:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with out_path.open("xb") as stream:
            stream.write(record_raw)
        egress_path = dza_pilot_pin._check_no_symlinks(repo, "cat1/egress.py")
        egress_path.write_bytes(updated_egress)

    return {
        "dry_run": bool(dry_run),
        "approval_reference": output_ref,
        "approval_sha256": record_sha,
        "reviewed_parent": head,
        "prior_horizons_approval": [prior[0], prior[1]],
        "allowed_classes": record["allowed_classes"],
        "commit_command": (f"git add {output_ref} cat1/egress.py && "
                           "git commit -m 'Re-pin E10 Horizons control_200 owner-go (E10REPIN = a)'"),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repin", action="store_true",
                        help="Re-bind the active Pin 1 scope to HEAD (E10REPIN = a); no draft is read")
    parser.add_argument("--expect-head", required=True, help="Full Git commit SHA expected at HEAD (post-review)")
    parser.add_argument("--draft", default=DEFAULT_DRAFT, help="Tracked draft JSON path under research/")
    parser.add_argument("--output", default=DEFAULT_OUTPUT, help="New immutable activated JSON path under research/")
    parser.add_argument("--date", dest="approval_date", default=None, help="Optional ISO date YYYY-MM-DD override")
    parser.add_argument("--d10-record-path", type=Path, default=None,
                        help="Optional out-of-repo D10 record path to validate the written record immediately")
    parser.add_argument("--dry-run", action="store_true",
                        help="Validate inputs and pin round-trip without modifying any files")
    parser.add_argument("--repo", type=Path, default=ROOT, help="Repository root (defaults to this checkout)")
    args = parser.parse_args(argv)
    if args.repin:
        if args.draft != DEFAULT_DRAFT or args.d10_record_path is not None:
            raise egress.Denied("--repin takes no --draft or --d10-record-path")
        result = repin_horizons(
            args.repo,
            expect_head=args.expect_head,
            output=None if args.output == DEFAULT_OUTPUT else args.output,
            approval_date=args.approval_date,
            dry_run=args.dry_run,
        )
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    result = pin_horizons_pin1(
        args.repo,
        expect_head=args.expect_head,
        draft=args.draft,
        output=args.output,
        approval_date=args.approval_date,
        d10_record_path=args.d10_record_path,
        dry_run=args.dry_run,
    )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0
