#!/bin/bash
# Set up shared internet egress for internal-only release VMs.
set -euo pipefail

project=your-gcp-project
region=europe-west3
network=default
router=nat-router-euw3
nat=nat-euw3

usage() {
    printf 'Usage: bash cloud/setup_nat.sh [--dry-run]\n'
}

if (( $# > 1 )); then
    usage >&2
    exit 2
fi
dry_run=false
if (( $# == 1 )); then
    case "$1" in
        --dry-run) dry_run=true ;;
        -h|--help) usage; exit 0 ;;
        *) usage >&2; exit 2 ;;
    esac
fi

# Planning rates in USD from https://cloud.google.com/nat/pricing, not a billing quote.
printf '%s\n' \
    'Estimated Public NAT cost (USD, before any internet data transfer out charges):' \
    '  Gateway: $0.0014 per assigned VM-hour for up to 32 VMs, or $0.044/hour above 32 VMs.' \
    '  Processing: $0.045 per GiB processed (inbound and outbound).' \
    '  IP addresses: $0.005 per NAT external IP-hour.'

common=("--project=$project" --quiet)
router_list=(gcloud compute routers list "${common[@]}" "--regions=$region"
    "--filter=name=$router" '--format=value(network)')
router_create=(gcloud compute routers create "$router" "${common[@]}" "--region=$region"
    "--network=$network")
nat_list=(gcloud compute routers nats list "${common[@]}" "--region=$region" "--router=$router"
    "--filter=name=$nat" '--format=value(name,sourceSubnetworkIpRangesToNat,natIpAllocateOption)')
nat_create=(gcloud compute routers nats create "$nat" "${common[@]}" "--region=$region" "--router=$router"
    --nat-all-subnet-ip-ranges --auto-allocate-nat-external-ips)

print_command() {
    printf ' '
    printf ' %q' "$@"
    printf '\n'
}

if "$dry_run"; then
    printf 'Dry run (no gcloud calls). Check for the router, then create it if missing:\n'
    print_command "${router_list[@]}"
    print_command "${router_create[@]}"
    printf 'Check for NAT on that router, then create it if missing:\n'
    print_command "${nat_list[@]}"
    print_command "${nat_create[@]}"
    exit 0
fi

# Only a successful list with no match means absent. Auth and API errors stop setup.
router_network=$("${router_list[@]}")
if [[ -z "$router_network" ]]; then
    "${router_create[@]}"
elif [[ "$router_network" == */projects/"$project"/global/networks/"$network" ]]; then
    printf 'Router %s already exists on %s.\n' "$router" "$network"
else
    printf 'Router %s exists on an unexpected network (%s). No changes made.\n' "$router" "$router_network" >&2
    exit 1
fi

nat_config=$("${nat_list[@]}")
if [[ -z "$nat_config" ]]; then
    "${nat_create[@]}"
elif [[ "$nat_config" == "$nat"$'\tALL_SUBNETWORKS_ALL_IP_RANGES\tAUTO_ONLY' ]]; then
    printf 'NAT %s already covers all subnet ranges with automatic addresses.\n' "$nat"
else
    printf 'NAT %s has an unexpected configuration. It was not changed.\n' "$nat" >&2
    exit 1
fi
