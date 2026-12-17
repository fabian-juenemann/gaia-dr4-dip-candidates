"""Offline receipt manifest producer for Horizons control_200 and prefilter_recheck ledgers."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.build_horizons_receipt_manifest import main

    raise SystemExit(main())

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys

from cat1 import egress, horizons_egress as he


def _check_output_privacy(request_class, output_path):
    if request_class == he.HORIZONS_PREFILTER_CLASS:
        raise egress.Denied("HORIZONS_MANIFEST_PRIVACY_VIOLATION")
    target = Path(output_path)
    if target.is_symlink() or any(parent.is_symlink() for parent in target.parents):
        raise egress.Denied("HORIZONS_MANIFEST_OUTPUT_SYMLINK")
    abs_target = Path(os.path.abspath(str(target)))
    if target.exists() or target.is_symlink():
        raise egress.Denied("HORIZONS_MANIFEST_OUTPUT_EXISTS")
    return abs_target


def _validate_ledger_prefix(request_class, ledger_prefix):
    default_prefix = f"{he.HORIZONS_LEDGER_PREFIX}{request_class}/slots/"
    prefix = default_prefix if ledger_prefix is None else ledger_prefix
    if (not isinstance(prefix, str) or not prefix.startswith(he.HORIZONS_LEDGER_PREFIX)
            or not prefix.endswith(f"{request_class}/slots/") or ".." in prefix):
        raise egress.Denied("HORIZONS_MANIFEST_LEDGER_PREFIX_INVALID")
    return prefix


def _list_answered_slots(request_class, ledger_prefix):
    names = he._gcs_list_objects(ledger_prefix, max_pages=he.HORIZONS_LEDGER_MAX_PAGES)
    answered_keys = set()
    for full_name in names:
        rel = full_name[len(ledger_prefix):]
        parts = rel.split("/")
        if len(parts) != 2 or egress.HEX_SHA256.fullmatch(parts[0]) is None:
            raise egress.Denied(f"HORIZONS_LEDGER_UNEXPECTED_OBJECT: {full_name}")
        slot_key, fname = parts
        if fname == "answered.json":
            answered_keys.add(slot_key)
        elif he._ATTEMPT_NAME_RE.fullmatch(fname) is None and he._RECONCILE_NAME_RE.fullmatch(fname) is None:
            raise egress.Denied(f"HORIZONS_LEDGER_UNEXPECTED_OBJECT: {full_name}")
    return sorted(answered_keys)


@egress.policy_gate
def build_receipt_manifest(request_class, *, ledger_prefix=None, output_path=None,
                           d10_record_path=None, upload_gcs=False, created_utc=None):
    if request_class not in he.HORIZONS_ALLOWED_CLASSES:
        raise egress.Denied("Unknown Horizons request class")
    if output_path is None and not upload_gcs:
        raise egress.Denied("HORIZONS_MANIFEST_DESTINATION_REQUIRED")
    out_abs = None if output_path is None else _check_output_privacy(request_class, output_path)
    prefix = _validate_ledger_prefix(request_class, ledger_prefix)
    history = he._validate_history_table()
    history_pins = {(entry[0], entry[1]) for entry in history}
    slot_keys = _list_answered_slots(request_class, prefix)
    receipts = {}
    for slot_key in slot_keys:
        receipt = he.read_horizons_ledger_receipt(
            request_class, slot_key, d10_record_path=d10_record_path, ledger_prefix=prefix,
        )
        if receipt is None:
            raise egress.Denied("HORIZONS_CACHE_RECEIPT_MISMATCH_OR_MISSING")
        orig_pin = (receipt["approval_reference"], receipt["approval_sha256"])
        if orig_pin not in history_pins:
            raise egress.Denied("HORIZONS_APPROVAL_NOT_IN_HISTORY")
        egress.verify_research_record(orig_pin[0], orig_pin[1])
        if request_class == he.HORIZONS_CONTROL_CLASS:
            cmd = f"'{receipt['designation']};'"
            if he.HORIZONS_CONTROL_COMMAND.fullmatch(cmd) is None or len(receipt["epochs_jd_utc"]) != 1:
                raise egress.Denied("HORIZONS_MANIFEST_PRIVACY_VIOLATION")
        receipts[slot_key] = receipt
    if not receipts:
        raise egress.Denied("HORIZONS_MANIFEST_EMPTY")
    manifest = {
        "schema_version": he.HORIZONS_MANIFEST_SCHEMA_VERSION,
        "request_class": request_class,
        "created_utc": created_utc or he._utc_now(),
        "receipt_count": len(receipts),
        "receipts": {k: receipts[k] for k in sorted(receipts)},
    }
    he._assert_no_private_contact(manifest)
    raw = (json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    written_path, gcs_meta, pin = None, None, None
    if out_abs is not None:
        written_path = he._write_local_atomic(
            out_abs.parent, out_abs.name, raw, allow_identical_existing=False,
        )
        if request_class == he.HORIZONS_CONTROL_CLASS:
            root_abs = Path(os.path.abspath(str(egress.ROOT)))
            if out_abs.is_relative_to(root_abs / "research"):
                pin = ("research", out_abs.relative_to(root_abs).as_posix(), digest)
    if upload_gcs:
        gcs_obj = f"{he.HORIZONS_MANIFEST_PREFIX}{request_class}_{digest}.json"
        gcs_meta = he._gcs_create_json(
            gcs_obj, manifest, conflict_reason="HORIZONS_MANIFEST_GCS_EXISTS",
        )
        pin = ("gcs", gcs_obj, gcs_meta["generation"], gcs_meta["bytes"], gcs_meta["sha256"])
    return {
        "manifest": manifest,
        "sha256": digest,
        "bytes": len(raw),
        "output_path": written_path,
        "gcs": gcs_meta,
        "pin": pin,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("request_class", choices=sorted(he.HORIZONS_ALLOWED_CLASSES))
    parser.add_argument("--ledger-prefix", default=None)
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--upload-gcs", action="store_true")
    parser.add_argument("--d10-record-path", type=Path, default=None)
    args = parser.parse_args(argv)
    try:
        res = build_receipt_manifest(
            args.request_class,
            ledger_prefix=args.ledger_prefix,
            output_path=args.output,
            d10_record_path=args.d10_record_path,
            upload_gcs=args.upload_gcs,
        )
    except (egress.Denied, ValueError, OSError) as exc:
        print(f"build_horizons_receipt_manifest: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({
        "request_class": args.request_class,
        "receipt_count": res["manifest"]["receipt_count"],
        "sha256": res["sha256"],
        "bytes": res["bytes"],
        "pin": list(res["pin"]) if res["pin"] is not None else None,
    }, sort_keys=True))
    return 0
