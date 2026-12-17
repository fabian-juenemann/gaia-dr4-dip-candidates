"""Assemble and validate the version-1 calibration pool inventory manifest."""

if __name__ == "__main__":
    from tools.calibration_pool_manifest import main

    raise SystemExit(main())

import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile

from cat1 import fetch_esa_full as esa
from cat1.calibration import plan
from cloud.shards import json_bytes
from tools import build_calibration_inputs as build
from tools.calibration_pool_members import publish_pair, resolve_code_sha

REQUIRED_ASSETS = ("candidates", "campaign", *build.POOL_ROLES)
REQUIRED_RECEIPTS = tuple(build.POOL_RECEIPTS)


def build_pool_manifest_dict(*, assets: dict, receipts: dict) -> dict:
    """Build a canonical version-1 pool inventory manifest mapping."""
    if not isinstance(assets, dict) or set(assets) != set(REQUIRED_ASSETS):
        raise ValueError(f"Pool manifest assets must be keyed by exactly {sorted(REQUIRED_ASSETS)}")
    if not isinstance(receipts, dict) or set(receipts) != set(REQUIRED_RECEIPTS):
        raise ValueError(f"Pool manifest receipts must be keyed by exactly {sorted(REQUIRED_RECEIPTS)}")
    return dict(
        version=1,
        scope=build.POOL_SCOPE,
        g_edges=list(build.POOL_G_EDGES),
        assets={r: build.InputRef.from_record(rec, f"assets/{r}").__dict__ for r, rec in sorted(assets.items())},
        receipts={r: build.InputRef.from_record(rec, f"receipts/{r}").__dict__ for r, rec in sorted(receipts.items())},
    )


def write_pool_manifest(
    *, root: Path, assets: dict, receipts: dict, out: Path,
    code_sha: str | None = None, publish_prefix: str | None = None, store=None,
) -> dict:
    """Validate against build._pool_assets, write create-only manifest + SHA-256 receipt."""
    receipt_out = Path(f"{out}.receipt.json")
    if out.exists() or out.is_symlink() or receipt_out.exists() or receipt_out.is_symlink():
        raise FileExistsError(f"Create-only manifest or receipt already exists: {out}")
    manifest = build_pool_manifest_dict(assets=assets, receipts=receipts)
    raw = json_bytes(manifest)
    digest, sha_code = hashlib.sha256(raw).hexdigest(), resolve_code_sha(code_sha)

    out.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: out
    with tempfile.NamedTemporaryFile(dir=out.parent, prefix=".pool-man-", suffix=".json") as tmp:
        tmp_path = Path(tmp.name)
        tmp_path.write_bytes(raw)
        verified = build._pool_assets(root, tmp_path, digest)
        for priority, role in enumerate(build.POOL_ROLES):
            for _ in build._pool_inventory(verified[role], priority, set()):
                pass
        sums = build.hashes(tmp_path)
        os.link(tmp.name, out)

    receipt = dict(
        version=1, status="COMPLETE", scope=build.POOL_SCOPE, g_edges=list(build.POOL_G_EDGES),
        manifest_file=out.name, code_sha=sha_code,
        assets=manifest["assets"], receipts=manifest["receipts"], **sums,
    )
    # atomic-publication: receipt_out
    with tempfile.NamedTemporaryFile(dir=receipt_out.parent, prefix=".pool-man-rec-", suffix=".json") as tmp:
        Path(tmp.name).write_bytes(json_bytes(receipt))
        os.link(tmp.name, receipt_out)
    if publish_prefix is not None:
        publish_pair(store, publish_prefix, out, receipt_out)
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True, help="Local mirror of pinned bucket tree")
    parser.add_argument("--pins", type=Path, required=True, help="JSON file with 'assets' and 'receipts' pins")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--code-sha", default=None)
    parser.add_argument("--publish-prefix", default=None)
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    try:
        spec = plan.json_object(args.pins.read_bytes())
        if set(spec) != {"assets", "receipts"}:
            raise ValueError("Pins JSON must contain exactly 'assets' and 'receipts'")
        report = write_pool_manifest(
            root=args.root, assets=spec["assets"], receipts=spec["receipts"],
            out=args.out, code_sha=args.code_sha, publish_prefix=args.publish_prefix,
        )
    except (OSError, ValueError, FileExistsError, esa.IntegrityError) as exc:
        parser.exit(2, f"{exc}\n")
    print(json.dumps(report, sort_keys=True))
    return 0
