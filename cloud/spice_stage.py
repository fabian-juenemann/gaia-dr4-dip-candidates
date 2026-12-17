"""Stage and verify pinned Gaia SPICE kernels and DE440s from the project bucket."""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from cloud.spice_stage import main
    raise SystemExit(main())

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

from cat1 import fetch_routed, gaia_spice as gs, moving_objects as mo
from cat1.fetch_esa_full import CloudStore, IntegrityError, verify_object
from tools.backup_upload import gcloud
from tools.run_class import RUN_CLASS_PROBE, RUN_CLASS_RELEASE, validate_run_class

REPO_ROOT = Path(__file__).resolve().parents[1]
# Rule 28 / FP13: technical: read cap for staged SPICE receipt TSV (1,364 B in bucket 2026-12-10)
# and DE440s SHA-256 sidecar (77 B in bucket 2026-12-10); no external source prescribes a cap
# (checked 2026-12-10; chosen after DR4 staging). Exceeding it stops staging; zero science effect.
RECEIPT_MAX_BYTES = 64 * 1024
# Rule 28 / FP13: technical: owner-only POSIX mode (0o700) for private SPICE staging dir; zero science effect.
PRIVATE_DIR_MODE = 0o700
KERNEL_DIR_NAME, DE440S_REL_PATH = "kernels", "de440s/de440s.bsp"
GAP_REASON_UNAVAILABLE, GAP_REASON_MISMATCH = "GAIA_SPICE_STAGE_UNAVAILABLE", "GAIA_SPICE_STAGE_MISMATCH"
_MISMATCH_HINTS = ("mismatch", "digest", "sha", "size", "corrupt", "md5", "crc")


class SpiceStageError(ValueError):
    """Fail-closed error when staged SPICE kernels or receipts are missing or invalid."""

    def __init__(self, code: str, detail: str):
        self.code, self.detail = str(code), str(detail)
        super().__init__(f"{self.code}: {self.detail}")


def load_pinned_gate_hashes(gate_record_path: Path | None = None, *, expected_gate_sha256: str | None = None) -> dict[str, str]:
    """Read and verify pinned spice_receipt, gaia_flp, and de440s SHA-256 digests from the gate record."""
    rec_path = REPO_ROOT / mo.GAIA_SPICE_GATE_RECORD if gate_record_path is None else Path(gate_record_path)
    expected_sha = mo.GAIA_SPICE_GATE_RECORD_SHA256 if expected_gate_sha256 is None else expected_gate_sha256
    if rec_path.is_symlink() or not rec_path.is_file():
        raise SpiceStageError(GAP_REASON_UNAVAILABLE, f"Missing SPICE gate record: {rec_path}")
    raw = rec_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_sha:
        raise SpiceStageError(GAP_REASON_MISMATCH, f"Gate record SHA-256 mismatch for {rec_path}")
    doc = json.loads(raw.decode("utf-8"))
    hashes = doc.get("file_hashes") if isinstance(doc, dict) else None
    if not isinstance(hashes, dict):
        raise SpiceStageError(GAP_REASON_MISMATCH, f"Gate record {rec_path} lacks file_hashes")
    out = {}
    for key in ("spice_receipt", "gaia_flp", "de440s"):
        val = hashes.get(key)
        if not isinstance(val, str) or not gs.SHA256_RE.fullmatch(val):
            raise SpiceStageError(GAP_REASON_MISMATCH, f"Gate record {rec_path} has invalid {key} SHA-256")
        out[key] = val
    return out


def parse_de440s_sidecar(text: str) -> str:
    """Parse sha256sum sidecar for de440s.bsp and return its verified 64-hex SHA-256 digest."""
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    parts = lines[0].split() if len(lines) == 1 else []
    if len(parts) != 2 or not gs.SHA256_RE.fullmatch(parts[0]) or parts[1] != "de440s.bsp":
        raise SpiceStageError(GAP_REASON_MISMATCH, "Malformed de440s.bsp.sha256 content")
    return parts[0]


def _download_verified(store, uri: str, dest: Path, *, max_bytes: int | None = None, expected_bytes: int | None = None):
    observed = store.observe(uri)
    if expected_bytes is not None and observed.size != expected_bytes:
        raise SpiceStageError(GAP_REASON_MISMATCH, f"Byte size mismatch for {uri}: {observed.size} != {expected_bytes}")
    if max_bytes is not None and observed.size > max_bytes:
        raise SpiceStageError(GAP_REASON_MISMATCH, f"Object {uri} exceeds read cap ({observed.size} > {max_bytes})")
    dest.parent.mkdir(parents=True, exist_ok=True)
    with dest.open("xb") as stream:
        verify_object(observed, observed, read=store.stream, sink=stream)
    return observed


def _verify_receipts(bucket, tmp_kernels: Path, tmp_root: Path, prefix: str, de440s_uri: str, de440s_sha256: str, pinned: dict[str, str]):
    if not prefix.startswith("gs://") or not de440s_uri.startswith("gs://"):
        raise SpiceStageError(GAP_REASON_UNAVAILABLE, "SPICE staging reads only gs:// bucket URIs")
    if de440s_sha256 != pinned["de440s"]:
        raise SpiceStageError(GAP_REASON_MISMATCH, "Pinned DE440s SHA-256 disagrees with gate record")
    receipt_local = tmp_kernels / gs.DEFAULT_RECEIPT_REL
    _download_verified(bucket, f"{prefix}/{gs.DEFAULT_RECEIPT_REL}", receipt_local, max_bytes=RECEIPT_MAX_BYTES)
    receipt_sha = gs.sha256_file(receipt_local)
    if receipt_sha != pinned["spice_receipt"]:
        raise SpiceStageError(GAP_REASON_MISMATCH, f"SPICE receipt SHA-256 mismatch: {receipt_sha} != {pinned['spice_receipt']}")
    entries = gs.parse_receipt(receipt_local)
    if any(rel not in entries for rel in gs.DEFAULT_KERNELS):
        raise SpiceStageError(GAP_REASON_MISMATCH, "Required kernel missing from SPICE receipt")
    if entries[gs.GAIA_FLP_KERNEL]["sha256"] != pinned["gaia_flp"]:
        raise SpiceStageError(GAP_REASON_MISMATCH, "Receipt gaia_flp SHA-256 disagrees with gate record")
    sidecar_local = tmp_root / "de440s.bsp.sha256"
    _download_verified(bucket, f"{de440s_uri}.sha256", sidecar_local, max_bytes=RECEIPT_MAX_BYTES)
    if parse_de440s_sidecar(sidecar_local.read_text(encoding="utf-8")) != de440s_sha256:
        raise SpiceStageError(GAP_REASON_MISMATCH, f"DE440s sidecar SHA-256 disagrees with pinned {de440s_sha256}")
    return entries, receipt_sha


def _write_json(path: Path | None, payload: dict) -> None:
    if path is not None:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def verify_bucket_receipts(*, store=None, staged_prefix: str = gs.STAGED_PREFIX, de440s_uri: str = gs.STAGED_DE440S_URI,
                           de440s_bytes: int = gs.STAGED_DE440S_BYTES, de440s_sha256: str = gs.STAGED_DE440S_SHA256) -> dict:
    """Verify staged SPICE and DE440s bucket receipts and object sizes without downloading full SPKs."""
    pinned, bucket, prefix = load_pinned_gate_hashes(), CloudStore(executable=gcloud()) if store is None else store, staged_prefix.rstrip("/")
    with fetch_routed.private_workspace(prefix="spice-check-") as tmp_str:
        tmp = Path(tmp_str)
        entries, receipt_sha = _verify_receipts(bucket, tmp / KERNEL_DIR_NAME, tmp, prefix, de440s_uri, de440s_sha256, pinned)
        objects = {}
        for rel, rec in sorted(entries.items()):
            obs = bucket.observe(f"{prefix}/{rel}")
            if obs.size != rec["bytes"]:
                raise SpiceStageError(GAP_REASON_MISMATCH, f"Staged size mismatch for {rel}: {obs.size} != {rec['bytes']}")
            objects[rel] = {"bytes": obs.size, "generation": obs.generation, "sha256": rec["sha256"]}
        de_obs = bucket.observe(de440s_uri)
        if de_obs.size != de440s_bytes:
            raise SpiceStageError(GAP_REASON_MISMATCH, f"Staged DE440s size mismatch: {de_obs.size} != {de440s_bytes}")
    return {"status": "VERIFIED", "staged_prefix": prefix, "de440s_uri": de440s_uri, "spice_receipt_sha256": receipt_sha,
            "objects": objects, "de440s": {"bytes": de_obs.size, "generation": de_obs.generation, "sha256": de440s_sha256}}


def stage_spice_kernels(
    dest_dir: Path, *, run_class: str, store=None, staged_prefix: str = gs.STAGED_PREFIX,
    de440s_uri: str = gs.STAGED_DE440S_URI, de440s_bytes: int = gs.STAGED_DE440S_BYTES,
    de440s_sha256: str = gs.STAGED_DE440S_SHA256, gate_record_path: Path | None = None,
    expected_gate_sha256: str | None = None, report_path: Path | None = None,
) -> dict:
    """Copy and verify pinned GaiaSPICE + DE440s kernels into a private work dir."""
    mode, dest = validate_run_class(run_class), Path(dest_dir)
    if dest.exists() or dest.is_symlink():
        raise SpiceStageError(GAP_REASON_UNAVAILABLE, f"SPICE staging destination already exists: {dest}")
    dest.parent.mkdir(parents=True, exist_ok=True)
    prefix, created_dest = staged_prefix.rstrip("/"), False
    try:
        pinned = load_pinned_gate_hashes(gate_record_path, expected_gate_sha256=expected_gate_sha256)
        bucket = CloudStore(executable=gcloud()) if store is None else store
        with fetch_routed.private_workspace(prefix="spice-stage-", base=dest.parent) as tmp_str:
            tmp_root = Path(tmp_str)
            tmp_kernels, tmp_de440s = tmp_root / KERNEL_DIR_NAME, tmp_root / DE440S_REL_PATH
            entries, _ = _verify_receipts(bucket, tmp_kernels, tmp_root, prefix, de440s_uri, de440s_sha256, pinned)
            for rel, rec in sorted(entries.items()):
                _download_verified(bucket, f"{prefix}/{rel}", tmp_kernels / rel, expected_bytes=rec["bytes"])
            verified = gs.verify_staged_kernels(tmp_kernels, required_kernels=gs.DEFAULT_KERNELS)
            if verified[gs.GAIA_FLP_KERNEL]["sha256"] != pinned["gaia_flp"]:
                raise SpiceStageError(GAP_REASON_MISMATCH, "Verified gaia_flp SHA-256 disagrees with gate record")
            _download_verified(bucket, de440s_uri, tmp_de440s, expected_bytes=de440s_bytes)
            if tmp_de440s.stat().st_size != de440s_bytes or gs.sha256_file(tmp_de440s) != de440s_sha256:
                raise SpiceStageError(GAP_REASON_MISMATCH, f"DE440s verification mismatch for {de440s_uri}")
            os.mkdir(dest, PRIVATE_DIR_MODE)
            os.chmod(dest, PRIVATE_DIR_MODE)
            created_dest = True
            shutil.move(str(tmp_kernels), str(dest / KERNEL_DIR_NAME))
            shutil.move(str(tmp_de440s.parent), str(dest / Path(DE440S_REL_PATH).parent))
    except (SpiceStageError, gs.GaiaSpiceError, IntegrityError, FileNotFoundError, OSError, subprocess.SubprocessError, ValueError) as exc:
        if created_dest:
            shutil.rmtree(dest, ignore_errors=True)
        code = (exc.code if isinstance(exc, SpiceStageError) else
                GAP_REASON_MISMATCH if isinstance(exc, (gs.GaiaSpiceError, IntegrityError)) and any(t in str(exc).lower() for t in _MISMATCH_HINTS)
                else GAP_REASON_UNAVAILABLE)
        if mode == RUN_CLASS_RELEASE:
            raise SpiceStageError(code, str(exc)) from exc
        gap = {"status": "DECLARED_GAP", "run_class": mode, "reason": code, "detail": str(exc), "staged_prefix": prefix, "de440s_uri": de440s_uri}
        _write_json(report_path, gap)
        print(f"spice_stage: PROBE declared gap ({code}): {exc}", flush=True)
        return gap
    record = {
        "status": "STAGED", "run_class": mode, "staged_prefix": prefix, "de440s_uri": de440s_uri,
        "kernel_dir": str((dest / KERNEL_DIR_NAME).resolve()), "de440s_path": str((dest / DE440S_REL_PATH).resolve()),
        "spice_receipt_sha256": pinned["spice_receipt"], "gaia_flp_sha256": verified[gs.GAIA_FLP_KERNEL]["sha256"],
        "de440s_sha256": de440s_sha256, "de440s_bytes": de440s_bytes,
        "verified_files": {rel: {"bytes": info["bytes"], "sha256": info["sha256"]} for rel, info in sorted(verified.items())},
    }
    _write_json(report_path, record)
    print(f"spice_stage: staged verified GaiaSPICE and DE440s in {dest}", flush=True)
    return record


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    sp = sub.add_parser("stage")
    sp.add_argument("--out", type=Path, required=True)
    sp.add_argument("--run-class", required=True, choices=(RUN_CLASS_PROBE, RUN_CLASS_RELEASE))
    sp.add_argument("--report", type=Path, default=None)
    sub.add_parser("check-receipts")
    args = parser.parse_args(argv)
    try:
        if args.action == "check-receipts":
            print(json.dumps(verify_bucket_receipts(), indent=2, sort_keys=True))
        else:
            from tools.backup_manifest import refuse_upload_root
            refuse_upload_root(args.out)
            stage_spice_kernels(args.out, run_class=args.run_class, report_path=args.report)
    except (SpiceStageError, ValueError, OSError, subprocess.SubprocessError) as exc:
        print(f"spice_stage: {exc}", file=sys.stderr)
        return 2
    return 0
