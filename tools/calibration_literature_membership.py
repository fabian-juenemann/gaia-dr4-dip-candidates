"""Project a verified COMPLETE literature truth Parquet into pool membership format."""

if __name__ == "__main__":
    from tools.calibration_literature_membership import main

    raise SystemExit(main())

import argparse
import json
import math
import os
from pathlib import Path
import stat
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import fetch_esa_full as esa
from cat1.calibration import inputs, plan, scope
from cloud.shards import json_bytes
from tools import build_calibration_inputs as build
from tools.calibration_pool_members import publish_pair, resolve_code_sha, write_membership_parquet


def _require_regular(path: Path, label: str) -> Path:
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError(f"{label} must be a regular non-symlink file: {path}")
    return path


def verify_complete_literature_pair(literature_parquet: Path, receipt_json: Path) -> dict:
    """Verify literature build receipt and Parquet embedded audit are COMPLETE or approved KEPLER_PRESENCE_ONLY."""
    _require_regular(literature_parquet, "Literature Parquet")
    _require_regular(receipt_json, "Literature build receipt")
    receipt = plan.json_object(receipt_json.read_bytes())
    audit = receipt.get("audit")
    parquet_audit, schema_names = inputs.literature_audit_and_schema(literature_parquet)
    missing, status = inputs.literature_completeness(audit, schema_names=schema_names)
    inputs.require_complete_literature(missing, status)
    if status == inputs.KEPLER_PRESENCE_ONLY and (
        not inputs.is_litamd_kepler_presence_audit(audit)
        or not inputs.has_literature_cycle_columns(schema_names)
    ):
        raise ValueError(f"Refusing KEPLER_PRESENCE_ONLY literature pair ({inputs.PRE_LITAMD_REASON})")
    allowed = (inputs.COMPLETE, inputs.KEPLER_PRESENCE_ONLY)
    if (status not in allowed or audit.get("literature_status") != status
            or receipt.get("status", inputs.COMPLETE) not in (inputs.COMPLETE, status)
            or any(not isinstance(entry, dict) for entry in audit["catalogues"].values())):
        raise ValueError("Expected a complete literature build audit (or approved KEPLER_PRESENCE_ONLY)")
    inputs.verify_literature_edges(audit, build.POOL_G_EDGES)
    if parquet_audit is None or parquet_audit != audit:
        raise ValueError("Literature Parquet embedded audit is missing or disagrees with literature build receipt")
    return receipt


def project_literature_membership(
    literature_parquet: Path, receipt_json: Path, out: Path, *, candidates: Path | None = None,
    campaign: Path | None = None, expected=build.EXPECTED, code_sha: str | None = None,
    publish_prefix: str | None = None, store=None,
) -> dict:
    """Build create-only 3-column assets/literature membership Parquet and SHA-256 receipt."""
    receipt_out = Path(f"{out}.receipt.json")
    if out.exists() or out.is_symlink() or receipt_out.exists() or receipt_out.is_symlink():
        raise FileExistsError(f"Create-only output or receipt already exists: {out}")
    if (candidates is None) != (campaign is None):
        raise ValueError("Pass both --candidates and --campaign, or neither")
    lit_receipt = verify_complete_literature_pair(literature_parquet, receipt_json)
    sha_code = resolve_code_sha(code_sha)
    blocked = build.exclusion_rosters(candidates, campaign, expected)[0] if candidates is not None else set()

    rows = []
    dropped = {"blocked": 0, "missing_g": 0, "out_of_range": 0}
    with pq.ParquetFile(literature_parquet) as pf:
        names = set(pf.schema_arrow.names)
        mag_col = "gaia_g_mag" if "gaia_g_mag" in names else "phot_g_mean_mag"
        if not {"source_id", mag_col} <= names:
            raise ValueError(f"Literature Parquet missing source_id or {mag_col}")
        for batch in pf.iter_batches(columns=["source_id", mag_col]):
            for sid, mag_raw in zip(batch[0].to_pylist(), batch[1].to_pylist(), strict=True):
                inputs.checked_id(sid)
                if sid in blocked:
                    dropped["blocked"] += 1
                    continue
                if mag_raw is None:
                    dropped["missing_g"] += 1
                    continue
                mag = float(mag_raw)
                if not math.isfinite(mag):
                    dropped["missing_g"] += 1
                    continue
                if not scope.in_design_range(mag):
                    dropped["out_of_range"] += 1
                    continue
                b = scope.g_bin(build.POOL_G_EDGES, mag)
                if b is None:
                    raise ValueError(f"G magnitude {mag} failed bin assignment")
                rows.append((sid, b, mag))

    out.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: out
    with tempfile.TemporaryDirectory(dir=out.parent, prefix=".lit-mem-") as work:
        staged = Path(work) / out.name
        by_bin = write_membership_parquet(rows, staged)
        if sum(1 for _ in build._pool_inventory(staged, 0, set())) != len(rows):
            raise ValueError("Written literature membership Parquet failed _pool_inventory verification")
        sums = build.hashes(staged)
        os.link(staged, out)

    result = dict(
        version=1, status="COMPLETE", role="literature",
        literature_status=lit_receipt["audit"]["literature_status"],
        g_edges=list(build.POOL_G_EDGES), rows=len(rows), by_bin=by_bin, dropped=dropped, code_sha=sha_code,
        upstream=dict(literature_parquet_sha256=inputs.digest(literature_parquet),
                      literature_receipt_sha256=inputs.digest(receipt_json)),
        **sums,
    )
    # atomic-publication: receipt_out
    with tempfile.NamedTemporaryFile(dir=receipt_out.parent, prefix=".lit-rec-", suffix=".json") as tmp:
        Path(tmp.name).write_bytes(json_bytes(result))
        os.link(tmp.name, receipt_out)
    if publish_prefix is not None:
        publish_pair(store, publish_prefix, out, receipt_out)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--literature", type=Path, required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--candidates", type=Path, default=None)
    parser.add_argument("--campaign", type=Path, default=None)
    parser.add_argument("--code-sha", default=None)
    parser.add_argument("--publish-prefix", default=None)
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    try:
        report = project_literature_membership(
            args.literature, args.receipt, args.out, candidates=args.candidates,
            campaign=args.campaign, code_sha=args.code_sha, publish_prefix=args.publish_prefix,
        )
    except (OSError, ValueError, FileExistsError, pa.ArrowException, esa.IntegrityError) as exc:
        parser.exit(2, f"{exc}\n")
    print(json.dumps(report, sort_keys=True))
    return 0
