"""Create-only GCS upload helper for a built calibration pool and its sibling receipt (r415 L1).

Reuses the repository's existing pool receipt verifier, create-only CloudStore writer
(--if-generation-match=0 and --content-md5), and put_piece pin builder. Fails closed on
any missing file, symlink, receipt/hash mismatch, or upload failure.
"""

if __name__ == "__main__":
    from tools.stage_calibration_pool import main

    raise SystemExit(main())

import argparse
import json
from pathlib import Path
import stat

from cat1.calibration import inputs, plan
from cat1.fetch_esa_full import CloudStore, IntegrityError
from tools import build_calibration_inputs as build


def _require_regular_file(path, label):
    if not path.exists() and not path.is_symlink():
        raise FileNotFoundError(f"Missing {label}: {path}")
    info = path.lstat()
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        raise ValueError(f"{label} must be a regular non-symlink file: {path}")


def _validate_pool_object(pool_object):
    if (not isinstance(pool_object, str)
            or not pool_object.startswith(build.ROLE_PREFIX["pool"])
            or not pool_object.endswith(".parquet")
            or not inputs.OBJECT_PATH.fullmatch(pool_object)):
        raise ValueError(
            f"Pool object must be a literal .parquet path under {build.ROLE_PREFIX['pool']}: {pool_object!r}"
        )
    receipt_object = f"{pool_object}.receipt.json"
    if not inputs.OBJECT_PATH.fullmatch(receipt_object):
        raise ValueError(f"Invalid sibling receipt object path: {receipt_object!r}")
    return receipt_object


def _cloud_create(store):
    def create(url, path, checks):
        if not store.create(url, path, checks):
            raise FileExistsError(f"Refusing to overwrite existing bucket object: {url}")
        generation = store.generation(url, checks)
        if generation is None:
            raise IntegrityError(f"Missing bucket object after create: {url}")
        return generation

    return create


def stage_pool_pair(pool_path, pool_object, *, create=None, store=None, allow_bootstrap=False):
    """Verify and upload a built pool Parquet and its sibling receipt create-only.

    Returns request-ready ``{"assets": {"pool": ...}, "objects": {...}}`` entries with
    exact generation, byte count, and SHA-256 for both objects.
    """
    if create is not None and store is not None:
        raise ValueError("Pass either create or store, not both")
    pool_file = Path(pool_path)
    receipt_file = build.pool_receipt_path(pool_file)
    _require_regular_file(pool_file, "pool Parquet")
    _require_regular_file(receipt_file, "sibling pool receipt")
    receipt_object = _validate_pool_object(pool_object)

    pool_checks = build.hashes(pool_file)
    receipt_checks = build.hashes(receipt_file)
    receipt = plan.json_object(receipt_file.read_bytes())
    build._verify_pool_receipt_for_staging(receipt, pool_checks["sha256"], allow_bootstrap=allow_bootstrap)

    writer = create if create is not None else _cloud_create(CloudStore() if store is None else store)
    pool_ref = build.put_piece(pool_file, pool_object, writer)
    receipt_ref = build.put_piece(receipt_file, receipt_object, writer)

    if (pool_ref["bytes"] != pool_checks["bytes"] or pool_ref["sha256"] != pool_checks["sha256"]
            or inputs.digest(pool_file) != pool_checks["sha256"]):
        raise ValueError(f"Pool Parquet changed during upload or hash mismatch: {pool_file}")
    if (receipt_ref["bytes"] != receipt_checks["bytes"] or receipt_ref["sha256"] != receipt_checks["sha256"]
            or inputs.digest(receipt_file) != receipt_checks["sha256"]):
        raise ValueError(f"Sibling pool receipt changed during upload or hash mismatch: {receipt_file}")

    return {
        "assets": {"pool": pool_object},
        "objects": {
            pool_object: {k: pool_ref[k] for k in ("generation", "bytes", "sha256")},
            receipt_object: {k: receipt_ref[k] for k in ("generation", "bytes", "sha256")},
        },
    }


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Upload a built calibration pool Parquet and sibling receipt create-only and emit request pins."
    )
    parser.add_argument("--pool", type=Path, required=True, help="Local built pool Parquet file")
    parser.add_argument("--object", required=True, help="New bucket-relative v1_release/inputs/<name>.parquet path")
    parser.add_argument("--bootstrap", action="store_true",
                        help="Upload an unmeasured bootstrap pool for initial input staging only")
    args = parser.parse_args(argv)
    try:
        result = stage_pool_pair(args.pool, args.object, allow_bootstrap=args.bootstrap)
    except (OSError, ValueError, IntegrityError) as exc:
        parser.exit(2, f"{exc}\n")
    print(json.dumps(result, sort_keys=True))
    return 0
