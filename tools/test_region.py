"""Test-region runner: one small sky region from DR4 bucket copies to the candidate list.

    python -B tools/test_region.py select --runlist RUNLIST --region CODE --out TARGETS
    python -B tools/test_region.py command --region CODE --out-prefix GS_PREFIX

A region is a Gaia DR4 HEALPix region code as used by the ESA bulk files and by cat1.fetch_bulk.region_code:
one hex digit for the level-0 pixel followed by up to 12 base-4 digits, one per finer level. `select` writes the
int64 source_id roster of every run-list source whose code starts with CODE (no other filter) and prints the
count. `command` prints the launch line for the existing one-command rebuild (cloud/rebuild.sh, run class
PROBE, target subset); it starts nothing. See release/package/TEST_REGION.md.
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.test_region import main

    raise SystemExit(main())


import argparse
import json
from pathlib import Path
import re
import shlex
import sys

REPO = Path(__file__).resolve().parents[1]
from cat1.fetch_bulk import region_code

# technical: level-0 pixel 0 to 11 as one hex digit plus up to 12 base-4 digits, the format of
# cat1.fetch_bulk.region_code; a code outside it stops with exit 2 and writes no value.
REGION = re.compile(r"[0-9AB][0-3]{0,12}")
# technical: scratch paths on the launched VM, outside the rebuild data and output trees; they hold copies only.
VM_RUNLIST = "/tmp/test_region/runlist_20261207.parquet"
VM_TARGETS = "/tmp/test_region/targets.parquet"
# technical: the acceptance item asks for the path up to the candidate list, which step `tables` writes; a PROBE
# run publishes no release number.
LAST_STEP = "tables"


def check_region(code):
    if not REGION.fullmatch(code or ""):
        raise ValueError(f"region code must match {REGION.pattern}: {code!r}")
    return code


def select(runlist, region, out):
    import pyarrow as pa
    import pyarrow.parquet as pq

    region = check_region(region)
    table = pq.read_table(runlist, columns=["source_id"])
    if table.schema.field("source_id").type != pa.int64():
        raise ValueError("run list source_id must be int64")
    ids = sorted({sid for sid in table.column(0).to_pylist() if region_code(sid).startswith(region)})
    if not ids:
        raise ValueError(f"no run-list source in region {region}")
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"source_id": pa.array(ids, type=pa.int64())}), out)
    return {"region": region, "level": len(region) - 1, "sources": len(ids), "runlist_rows": table.num_rows}


def command(region, out_prefix):
    region = check_region(region)
    vm = " && ".join([
        f"mkdir -p {shlex.quote(str(Path(VM_TARGETS).parent))}",
        f"python -B -m cloud.seed_run --stage-runlist {VM_RUNLIST}",
        f"python -B tools/test_region.py select --runlist {VM_RUNLIST} --region {region} --out {VM_TARGETS}",
        f"bash cloud/rebuild.sh --run-class PROBE --targets {VM_TARGETS} {LAST_STEP}",
    ])
    return shlex.join(["python", "-B", "cloud/launch.py", "--run-class", "PROBE", "--job",
                       f"test-region-{region.lower()}", "--spot", "--max-run", "TODO", "--max-eur", "TODO",
                       "--out", out_prefix, "--cmd", vm])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="mode", required=True)
    pick = sub.add_parser("select")
    pick.add_argument("--runlist", type=Path, required=True)
    pick.add_argument("--region", required=True)
    pick.add_argument("--out", type=Path, required=True)
    show = sub.add_parser("command")
    show.add_argument("--region", required=True)
    show.add_argument("--out-prefix", required=True)
    args = parser.parse_args(argv)
    try:
        if args.mode == "select":
            from tools.backup_manifest import refuse_upload_root
            refuse_upload_root(args.out)
            print(json.dumps(select(args.runlist, args.region, args.out), sort_keys=True))
        else:
            print(command(args.region, args.out_prefix))
    except (OSError, ValueError, KeyError) as exc:
        print(f"ERROR {exc}", file=sys.stderr)
        return 2
    return 0

