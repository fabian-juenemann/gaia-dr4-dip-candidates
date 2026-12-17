"""Write create-only DZA control-star rosters from a pool Parquet or version-1 pool manifest."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.dza_controls_roster import main

    raise SystemExit(main())

import argparse
from collections import Counter
import hashlib
import io
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import dza_runlist, egress
from cat1.calibration import plan as cal_plan
from tools import build_calibration_inputs as build
from tools.backup_manifest import open_regular


_MAX_GAIA_SOURCE_ID = 12 << 59
_TWO_TO_53 = 1 << 53


def _read_int64_source_ids(path, *, expected_sha256=None, label="Parquet input", allow_duplicates=False):
    resolved = Path(path).absolute()
    if any(part.is_symlink() for part in (resolved, *resolved.parents)):
        raise egress.Denied(f"Refusing symlink in {label} path: {path}")
    with open_regular(Path(resolved.anchor), resolved.relative_to(resolved.anchor).as_posix()) as stream:
        raw = stream.read()
    digest = hashlib.sha256(raw).hexdigest()
    if expected_sha256 is not None:
        if not isinstance(expected_sha256, str) or not egress.HEX_SHA256.fullmatch(expected_sha256):
            raise ValueError(f"Invalid expected SHA-256 for {label}")
        if digest != expected_sha256:
            raise ValueError(f"{label} SHA-256 mismatch: expected {expected_sha256}, got {digest}")
    pf = pq.ParquetFile(io.BytesIO(raw))
    if "source_id" not in pf.schema_arrow.names:
        raise ValueError(f"{label} is missing required source_id column")
    if pf.schema_arrow.field("source_id").type != pa.int64():
        raise ValueError(f"{label} source_id column must be int64")
    ids, seen = [], set()
    for batch in pf.iter_batches(columns=["source_id"]):
        for sid in batch[0].to_pylist():
            if sid is None:
                raise ValueError(f"Missing or null source_id in {label}")
            if type(sid) is not int or not 0 < sid < _MAX_GAIA_SOURCE_ID:
                raise ValueError(f"Invalid int64 Gaia source_id {sid!r} in {label}")
            if sid in seen:
                if not allow_duplicates:
                    raise ValueError(f"Duplicate source_id {sid} in {label}")
                continue
            seen.add(sid)
            ids.append(sid)
    return sorted(ids), digest


def _write_create_only(path, raw, *, label="output"):
    dest = Path(path)
    if any(part.is_symlink() for part in (dest, *dest.parents)):
        raise egress.Denied(f"Refusing symlink in DZA {label} path")
    dest.parent.mkdir(parents=True, exist_ok=True)
    with dest.open("xb") as stream:
        stream.write(raw)


def _write_roster_outputs(controls, candidates, output, *, controls_parquet_out=None,
                          source_mode, source_sha256, max_controls=build.D1_POOL_CEILING):
    if not controls:
        raise ValueError("Empty calibration_controls source list")
    if type(max_controls) is not int or not 0 < max_controls <= build.D1_POOL_CEILING:
        raise ValueError(f"max_controls must be between 1 and {build.D1_POOL_CEILING}")
    if len(controls) > max_controls:
        raise ValueError(f"calibration_controls count {len(controls)} exceeds ceiling {max_controls}")
    ctl_set, cand_set = set(controls), set(candidates)
    if len(ctl_set) != len(controls) or len(cand_set) != len(candidates):
        raise ValueError("Duplicate source_id in roster cohorts")
    if ctl_set & cand_set:
        raise ValueError(f"Overlap between candidates and calibration_controls ({len(ctl_set & cand_set)} sources)")

    sorted_controls, sorted_candidates = sorted(controls), sorted(candidates)
    raw = (json.dumps(
        {"calibration_controls": sorted_controls, "candidates": sorted_candidates},
        separators=(",", ":"), sort_keys=True,
    ) + "\n").encode("utf-8")
    # Validate against both dza_range (large=False) and sharded large=True parsers before writing.
    egress._parse_dza_roster(raw, pilot=False, large=False)
    egress._parse_dza_roster(raw, pilot=False, large=True)
    _write_create_only(output, raw, label="roster output")

    summary = dict(
        above_2_53_count=sum(1 for sid in sorted_controls if sid > _TWO_TO_53),
        bytes=len(raw), calibration_controls_count=len(sorted_controls),
        candidates_count=len(sorted_candidates), max_source_id=sorted_controls[-1],
        min_source_id=sorted_controls[0], sha256=hashlib.sha256(raw).hexdigest(),
        source_mode=source_mode, source_sha256=source_sha256,
        total_sources=len(sorted_controls) + len(sorted_candidates),
    )
    if controls_parquet_out is not None:
        buf = pa.BufferOutputStream()
        pq.write_table(pa.table({"source_id": pa.array(sorted_controls, type=pa.int64())}),
                       buf, compression="zstd", store_schema=True)
        pq_raw = buf.getvalue().to_pybytes()
        _write_create_only(controls_parquet_out, pq_raw, label="controls Parquet output")
        summary.update(controls_parquet_bytes=len(pq_raw),
                       controls_parquet_sha256=hashlib.sha256(pq_raw).hexdigest())
    return summary


def build_roster_from_parquet(pool_path, output, *, pool_sha256=None, candidates_path=None,
                              run_list_path=None, controls_parquet_out=None,
                              max_controls=build.D1_POOL_CEILING):
    """Build a create-only DZA control-star roster JSON from a pool or pool-member Parquet."""
    if candidates_path is not None and run_list_path is not None:
        raise ValueError("Pass at most one of candidates_path or run_list_path")
    controls, source_sha = _read_int64_source_ids(
        pool_path, expected_sha256=pool_sha256, label="pool Parquet", allow_duplicates=False,
    )
    if run_list_path is not None:
        candidates = sorted(dza_runlist.read(run_list_path).candidates)
    elif candidates_path is not None:
        candidates, _ = _read_int64_source_ids(candidates_path, label="candidates Parquet", allow_duplicates=False)
    else:
        candidates = []
    return _write_roster_outputs(
        controls, candidates, output, controls_parquet_out=controls_parquet_out,
        source_mode="pool_parquet", source_sha256=source_sha, max_controls=max_controls,
    )


def build_roster_from_manifest(root, manifest, manifest_sha256, output, *, include_candidates=False,
                               rank_pool=False, controls_parquet_out=None,
                               max_controls=build.D1_POOL_CEILING):
    """Build a create-only DZA control-star roster JSON from a verified version-1 pool manifest."""
    assets = build._pool_assets(Path(root), Path(manifest), manifest_sha256)
    cand_ids, _ = _read_int64_source_ids(assets["candidates"], label="manifest candidates", allow_duplicates=False)
    camp_ids, _ = _read_int64_source_ids(assets["campaign"], label="manifest campaign", allow_duplicates=True)
    blocked = set(cand_ids) | set(camp_ids)
    if rank_pool:
        ordered, *_ = build._rank_pool(assets, blocked, design=cal_plan.read_plan().design)
        controls = sorted(ordered)
    else:
        controls = sorted(
            sid for sid, _, _ in build._merged_pool_entries(assets, blocked, Counter(), Counter(), Counter())
        )
    return _write_roster_outputs(
        controls, cand_ids if include_candidates else [], output,
        controls_parquet_out=controls_parquet_out,
        source_mode="pool_manifest_ranked" if rank_pool else "pool_manifest",
        source_sha256=manifest_sha256, max_controls=max_controls,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--pool", type=Path, help="Built pool.parquet or pool-member Parquet with int64 source_id")
    src.add_argument("--pool-manifest", type=Path, help="Version-1 calibration pool inventory manifest JSON")
    parser.add_argument("--pool-sha256", default=None)
    parser.add_argument("--root", type=Path, default=None)
    parser.add_argument("--manifest-sha256", default=None)
    parser.add_argument("--rank-pool", action="store_true")
    parser.add_argument("--include-candidates", action="store_true")
    parser.add_argument("--candidates", type=Path, default=None)
    parser.add_argument("--run-list", type=Path, default=None)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--controls-parquet-out", type=Path, default=None)
    parser.add_argument("--max-controls", type=int, default=build.D1_POOL_CEILING)
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.output)
    if args.pool_manifest is not None:
        if args.root is None or not args.manifest_sha256:
            parser.error("--pool-manifest requires --root and --manifest-sha256")
        if args.candidates is not None or args.run_list is not None:
            parser.error("--candidates and --run-list are only for --pool mode")
        result = build_roster_from_manifest(
            root=args.root, manifest=args.pool_manifest, manifest_sha256=args.manifest_sha256,
            output=args.output, include_candidates=args.include_candidates, rank_pool=args.rank_pool,
            controls_parquet_out=args.controls_parquet_out, max_controls=args.max_controls,
        )
    else:
        if args.include_candidates or args.rank_pool:
            parser.error("--include-candidates and --rank-pool are only for --pool-manifest mode")
        result = build_roster_from_parquet(
            pool_path=args.pool, output=args.output, pool_sha256=args.pool_sha256,
            candidates_path=args.candidates, run_list_path=args.run_list,
            controls_parquet_out=args.controls_parquet_out, max_controls=args.max_controls,
        )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0
