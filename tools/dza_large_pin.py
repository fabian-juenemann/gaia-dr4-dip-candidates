"""Compute hashes, write the DZA large stage-1 index approval JSON, and pin DZA_LARGE_APPROVAL."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.dza_large_pin import main

    raise SystemExit(main())

import argparse
import json
from pathlib import Path

from cat1 import egress, fetch_dza_sharded as sharded, fetch_esa as esa
from tools import dza_pilot_pin


ROOT = dza_pilot_pin.ROOT
PURPOSE = "dza_runlist_large"
ROWS_PURPOSE = "dza_runlist_large_rows"
PIN_NAME = "DZA_LARGE_APPROVAL"
ROWS_PIN_NAME = "DZA_LARGE_ROWS_APPROVAL"
STAGE = "index"
ROWS_STAGE = "rows"
DEFAULT_OWNER_GO = "research/owner_answer_20261208_d4_dza_staged.txt"
DEFAULT_ROWS_GO = "research/delegated_vote_20261209_g7.txt"


def pin_large_index_approval(repo, *, expect_head, builder_family, reviews, roster_object, roster_generation,
                             roster_bytes, roster_sha256, followups=(), owner_go=DEFAULT_OWNER_GO,
                             stage=STAGE, roster_file=None, approval_date=None, output=None):
    """Write the DZA large stage-1 (index) approval JSON and pin DZA_LARGE_APPROVAL without committing."""
    return dza_pilot_pin.pin_scoped_approval(
        repo,
        purpose=PURPOSE,
        expect_head=expect_head,
        builder_family=builder_family,
        reviews=reviews,
        followups=followups,
        owner_go=owner_go,
        roster_object=roster_object,
        roster_generation=roster_generation,
        roster_bytes=roster_bytes,
        roster_sha256=roster_sha256,
        stage=stage,
        roster_file=roster_file,
        approval_date=approval_date,
        output=output,
    )


def pin_large_rows_approval(repo, *, expect_head, builder_family, reviews, roster_object, roster_generation,
                            roster_bytes, roster_sha256, index_manifest_sha256, projected_bytes, scope,
                            run_list_sha256, source_count, products, shard_count, column_set_sha256=None,
                            go_kind="delegated_vote_model_deputy", followups=(), owner_go=DEFAULT_ROWS_GO,
                            stage=ROWS_STAGE, roster_file=None, approval_date=None, output=None):
    """Write the DZA large stage-2 (rows) approval JSON and pin DZA_LARGE_ROWS_APPROVAL without committing."""
    return dza_pilot_pin.pin_scoped_approval(
        repo,
        purpose=ROWS_PURPOSE,
        expect_head=expect_head,
        builder_family=builder_family,
        reviews=reviews,
        followups=followups,
        owner_go=owner_go,
        roster_object=roster_object,
        roster_generation=roster_generation,
        roster_bytes=roster_bytes,
        roster_sha256=roster_sha256,
        stage=stage,
        go_kind=go_kind,
        index_manifest_sha256=index_manifest_sha256,
        projected_bytes=projected_bytes,
        scope=scope,
        run_list_sha256=run_list_sha256,
        source_count=source_count,
        products=products,
        shard_count=shard_count,
        column_set_sha256=esa.dza_column_set_hash() if column_set_sha256 is None else column_set_sha256,
        roster_file=roster_file,
        approval_date=approval_date,
        output=output,
        require_controls=(scope == sharded.SCOPE_CANDIDATES_CONTROLS),
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expect-head", required=True,
                        help="Required full Git commit SHA expected at HEAD")
    parser.add_argument("--builder-family", required=True, choices=sorted(egress.BUILDER_FAMILIES),
                        help="Required model family that built the reviewed code (anthropic, google, openai)")
    parser.add_argument("--review", action="append", nargs="+", required=True,
                        help="Pinned passing review record path(s) under research/reviews/")
    parser.add_argument("--followup", action="append", nargs="+", default=[],
                        help="Optional passing follow-up review record path(s) under research/reviews/")
    parser.add_argument("--owner-go", default=None,
                        help="Go record path under research/ (defaults to stage-specific record)")
    parser.add_argument("--stage", default=STAGE,
                        help="Stage name ('index' or 'rows')")
    parser.add_argument("--go-kind", default=None,
                        help="Stage-2 go kind ('delegated_vote_model_deputy' or 'owner_answer')")
    parser.add_argument("--index-manifest-sha256", default=None,
                        help="Stage-2 required SHA-256 of index_manifest.json")
    parser.add_argument("--projected-bytes", type=int, default=None,
                        help="Stage-2 required projected_bytes from index_manifest.json")
    parser.add_argument("--scope", default=None, help="Stage-2 required scope")
    parser.add_argument("--run-list-sha256", default=None, help="Stage-2 required run_list_sha256")
    parser.add_argument("--source-count", type=int, default=None, help="Stage-2 required source_count")
    parser.add_argument("--products", nargs="+", default=None, help="Stage-2 required products (af ast)")
    parser.add_argument("--shard-count", type=int, default=None, help="Stage-2 required shard_count")
    parser.add_argument("--column-set-sha256", default=None,
                        help="Stage-2 required column_set_sha256 (defaults to current esa.SCHEMAS hash)")
    parser.add_argument("--object", dest="roster_object", required=True,
                        help="Uploaded roster key under v1_release/dza/rosters/")
    parser.add_argument("--generation", dest="roster_generation", required=True,
                        help="GCS object generation string of the uploaded roster")
    parser.add_argument("--bytes", dest="roster_bytes", type=int, required=True,
                        help="Exact byte size of the uploaded roster")
    parser.add_argument("--sha256", dest="roster_sha256", required=True,
                        help="Exact 64-hex SHA-256 of the uploaded roster")
    parser.add_argument("--roster-file", type=Path, default=None,
                        help="Optional local roster JSON to verify bytes, SHA-256, and schema before pinning")
    parser.add_argument("--date", dest="approval_date", default=None,
                        help="ISO approval date YYYY-MM-DD (defaults to UTC today)")
    parser.add_argument("--output", default=None,
                        help="Output approval JSON path under research/")
    parser.add_argument("--repo", type=Path, default=ROOT,
                        help="Repository root (defaults to this checkout)")
    args = parser.parse_args(argv)
    reviews = [item for group in args.review for item in group]
    followups = [item for group in args.followup for item in group]
    if args.stage == ROWS_STAGE:
        result = pin_large_rows_approval(
            args.repo,
            expect_head=args.expect_head,
            builder_family=args.builder_family,
            reviews=reviews,
            followups=followups,
            owner_go=args.owner_go or DEFAULT_ROWS_GO,
            go_kind=args.go_kind or "delegated_vote_model_deputy",
            stage=args.stage,
            roster_object=args.roster_object,
            roster_generation=args.roster_generation,
            roster_bytes=args.roster_bytes,
            roster_sha256=args.roster_sha256,
            index_manifest_sha256=args.index_manifest_sha256,
            projected_bytes=args.projected_bytes,
            scope=args.scope,
            run_list_sha256=args.run_list_sha256,
            source_count=args.source_count,
            products=args.products,
            shard_count=args.shard_count,
            column_set_sha256=args.column_set_sha256,
            roster_file=args.roster_file,
            approval_date=args.approval_date,
            output=args.output,
        )
    else:
        result = pin_large_index_approval(
            args.repo,
            expect_head=args.expect_head,
            builder_family=args.builder_family,
            reviews=reviews,
            followups=followups,
            owner_go=args.owner_go or DEFAULT_OWNER_GO,
            stage=args.stage,
            roster_object=args.roster_object,
            roster_generation=args.roster_generation,
            roster_bytes=args.roster_bytes,
            roster_sha256=args.roster_sha256,
            roster_file=args.roster_file,
            approval_date=args.approval_date,
            output=args.output,
        )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0
