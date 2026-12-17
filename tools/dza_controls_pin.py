"""Compute hashes, write a DZA control-star approval JSON, and pin DZA_APPROVAL (or sharded pins)."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.dza_controls_pin import main

    raise SystemExit(main())

import argparse
import json
from pathlib import Path

from cat1 import egress, fetch_dza_sharded as sharded, fetch_esa as esa
from tools import dza_pilot_pin


ROOT = dza_pilot_pin.ROOT
PURPOSE, PIN_NAME = "dza_range", "DZA_APPROVAL"
SHARDED_INDEX_PURPOSE, SHARDED_ROWS_PURPOSE = "dza_runlist_large", "dza_runlist_large_rows"
STAGE_DZA_RANGE, STAGE_INDEX, STAGE_ROWS = "dza_range", "index", "rows"


def pin_controls_approval(repo, *, expect_head, builder_family, reviews, owner_go,
                          roster_object, roster_generation, roster_bytes, roster_sha256,
                          followups=(), roster_file=None, approval_date=None, output=None):
    """Write the DZA control-star approval JSON (purpose='dza_range') and pin DZA_APPROVAL."""
    return dza_pilot_pin.pin_scoped_approval(
        repo, purpose=PURPOSE, expect_head=expect_head, builder_family=builder_family,
        reviews=reviews, followups=followups, owner_go=owner_go,
        roster_object=roster_object, roster_generation=roster_generation,
        roster_bytes=roster_bytes, roster_sha256=roster_sha256,
        roster_file=roster_file, approval_date=approval_date, output=output, require_controls=True,
    )


def pin_controls_sharded_index(repo, *, expect_head, builder_family, reviews, owner_go,
                               roster_object, roster_generation, roster_bytes, roster_sha256,
                               followups=(), roster_file=None, approval_date=None, output=None):
    """Write a sharded stage-1 (index) approval JSON for a control-star roster and pin DZA_LARGE_APPROVAL."""
    return dza_pilot_pin.pin_scoped_approval(
        repo, purpose=SHARDED_INDEX_PURPOSE, stage=STAGE_INDEX, expect_head=expect_head,
        builder_family=builder_family, reviews=reviews, followups=followups, owner_go=owner_go,
        roster_object=roster_object, roster_generation=roster_generation,
        roster_bytes=roster_bytes, roster_sha256=roster_sha256,
        roster_file=roster_file, approval_date=approval_date, output=output, require_controls=True,
    )


def pin_controls_sharded_rows(repo, *, expect_head, builder_family, reviews, owner_go,
                              roster_object, roster_generation, roster_bytes, roster_sha256,
                              index_manifest_sha256, projected_bytes, run_list_sha256,
                              source_count, products, shard_count,
                              scope=sharded.SCOPE_CANDIDATES_CONTROLS,
                              column_set_sha256=None, go_kind="delegated_vote_model_deputy",
                              followups=(), roster_file=None, approval_date=None, output=None):
    """Write a sharded stage-2 (rows) approval JSON for control stars and pin DZA_LARGE_ROWS_APPROVAL."""
    if scope != sharded.SCOPE_CANDIDATES_CONTROLS:
        raise egress.Denied(f"Control-star sharded rows approval requires scope = {sharded.SCOPE_CANDIDATES_CONTROLS!r}")
    return dza_pilot_pin.pin_scoped_approval(
        repo, purpose=SHARDED_ROWS_PURPOSE, stage=STAGE_ROWS, expect_head=expect_head,
        builder_family=builder_family, reviews=reviews, followups=followups, owner_go=owner_go,
        go_kind=go_kind, roster_object=roster_object, roster_generation=roster_generation,
        roster_bytes=roster_bytes, roster_sha256=roster_sha256,
        index_manifest_sha256=index_manifest_sha256, projected_bytes=projected_bytes,
        scope=scope, run_list_sha256=run_list_sha256, source_count=source_count,
        products=products, shard_count=shard_count,
        column_set_sha256=esa.dza_column_set_hash() if column_set_sha256 is None else column_set_sha256,
        roster_file=roster_file, approval_date=approval_date, output=output, require_controls=True,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=(STAGE_DZA_RANGE, STAGE_INDEX, STAGE_ROWS), default=STAGE_DZA_RANGE)
    parser.add_argument("--expect-head", required=True)
    parser.add_argument("--builder-family", required=True, choices=sorted(egress.BUILDER_FAMILIES))
    parser.add_argument("--review", action="append", nargs="+", required=True)
    parser.add_argument("--followup", action="append", nargs="+", default=[])
    parser.add_argument("--owner-go", required=True)
    parser.add_argument("--go-kind", default="delegated_vote_model_deputy")
    parser.add_argument("--index-manifest-sha256", default=None)
    parser.add_argument("--projected-bytes", type=int, default=None)
    parser.add_argument("--scope", default=sharded.SCOPE_CANDIDATES_CONTROLS)
    parser.add_argument("--run-list-sha256", default=None)
    parser.add_argument("--source-count", type=int, default=None)
    parser.add_argument("--products", nargs="+", default=None)
    parser.add_argument("--shard-count", type=int, default=None)
    parser.add_argument("--column-set-sha256", default=None)
    parser.add_argument("--object", dest="roster_object", required=True)
    parser.add_argument("--generation", dest="roster_generation", required=True)
    parser.add_argument("--bytes", dest="roster_bytes", type=int, required=True)
    parser.add_argument("--sha256", dest="roster_sha256", required=True)
    parser.add_argument("--roster-file", type=Path, default=None)
    parser.add_argument("--date", dest="approval_date", default=None)
    parser.add_argument("--output", default=None)
    parser.add_argument("--repo", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    common = dict(
        expect_head=args.expect_head, builder_family=args.builder_family,
        reviews=[item for group in args.review for item in group],
        followups=[item for group in args.followup for item in group],
        owner_go=args.owner_go, roster_object=args.roster_object,
        roster_generation=args.roster_generation, roster_bytes=args.roster_bytes,
        roster_sha256=args.roster_sha256, roster_file=args.roster_file,
        approval_date=args.approval_date, output=args.output,
    )
    if args.stage == STAGE_DZA_RANGE:
        result = pin_controls_approval(args.repo, **common)
    elif args.stage == STAGE_INDEX:
        result = pin_controls_sharded_index(args.repo, **common)
    else:
        result = pin_controls_sharded_rows(
            args.repo, go_kind=args.go_kind, index_manifest_sha256=args.index_manifest_sha256,
            projected_bytes=args.projected_bytes, scope=args.scope, run_list_sha256=args.run_list_sha256,
            source_count=args.source_count, products=args.products, shard_count=args.shard_count,
            column_set_sha256=args.column_set_sha256, **common,
        )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0
