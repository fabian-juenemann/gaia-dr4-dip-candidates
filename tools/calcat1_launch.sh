#!/usr/bin/env bash
# Run without --execute for an offline plan. Submit through launch_via_vm.sh after review.
set -euo pipefail
attempt=${1:-}
[[ $attempt =~ ^[a-z0-9][a-z0-9-]*$ ]] || { echo "Expected a dated attempt label" >&2; exit 2; }
mode=(--dry-run --allow-dirty)
if [[ ${2:-} == --execute && $# == 3 ]]; then
    # Quote includes launcher, worker, disk, networking, archival charges and spent retries.
    python3 -B -c 'from cloud.launch import parse_budget; import sys
cost = parse_budget(sys.argv[1])
if not 0 < cost <= 2:
    raise SystemExit("CALCAT1 refuses an all-in quote outside (0, 2] EUR")
from cat1.egress import require_owner_go
require_owner_go("calcat1_complete")' "$3"
    mode=()
elif (( $# != 1 )) && [[ ${2:-} != --dry-run || $# != 2 ]]; then
    echo "Usage: calcat1_launch.sh ATTEMPT [--dry-run | --execute VERIFIED_ALL_IN_EUR]" >&2
    exit 2
fi
root=/work/calcat1
job="python -B -m tools.calcat1_fetch --root $root/cds --attempt $attempt"
job="$job && python -B -m tools.calcat1_count --root $root/cds --gaia $root/gaia --out \$WORK_OUT/counts"
# One paired shard with a shared byte budget, 30 min payload limit and 2 h hard VM deadline.
exec python3 -B -m cloud.launch --run-class PROBE --job calcat1 --spot --machine n2-standard-8 \
    --zone europe-west3-a --no-external-ip --disk-gb 50 --max-run 2h --max-eur 2 \
    --out "gs://your-gcs-bucket/v1_release/probe_runs/calcat1-$attempt" \
    --cmd "timeout 30m bash -c '$job'" "${mode[@]}"
