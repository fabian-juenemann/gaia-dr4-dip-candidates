"""Check the A8MB2 union evidence and the pool-only A8m request fill."""

if __name__ == "__main__":
    from tools.a8mb2_request_checks import main
    raise SystemExit(main())

import argparse
from copy import deepcopy
import json
from pathlib import Path

from cat1.calibration import plan
from tools import build_calibration_inputs as build


# technical: named unresolved pool slot, deliberately not an object path accepted by the staging request schema.
POOL_SLOT = "POOLRUN3_RELEASE_POOL"


def check_union(request, receipt):
    if receipt["containment"] != "CONTAINED" or receipt["pool_ids_without_rows"] != {"af": 0, "ast": 0}:
        raise ValueError("Bin-3 union receipt does not attest containment and complete AF/ast coverage")
    for role in ("af", "ast"):
        name = request["assets"][role]
        if receipt["assets"][role] != name or request["objects"][name] != receipt["objects"][name]:
            raise ValueError(f"{role} union pin differs from the stage-out receipt")
    if request.get("bootstrap"):
        pool = request["assets"]["pool"]
        if request["objects"][pool]["sha256"] != receipt["pool_sha256"]:
            raise ValueError("Bootstrap pool SHA-256 differs from the union receipt")


def check_pool_fill(template, filled):
    """Check a8m_fill_request's with_pool JSON, before its separate ESA routing step."""
    if template["assets"]["pool"] != POOL_SLOT or template.get("bootstrap") or template["owner_approval"] is not None:
        raise ValueError("Expected the unapproved release template with a POOLRUN3_RELEASE_POOL slot")
    pool = filled["assets"]["pool"]
    receipt = f"{pool}.receipt.json"
    if pool in template["objects"] or receipt in template["objects"]:
        raise ValueError("POOLRUN3 fill would replace existing object pins")
    rest = deepcopy(filled)
    rest["assets"]["pool"] = POOL_SLOT
    del rest["objects"][pool], rest["objects"][receipt]
    if rest != template:
        raise ValueError("Request changed outside the POOLRUN3_RELEASE_POOL slot")
    # Apply the production schema (including exact frozen plan, object generations, sizes and digests).
    build.request(json.dumps(filled).encode(), plan.read_plan())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("check", choices=("union", "pool-fill"))
    parser.add_argument("request", type=Path)
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args()
    try:
        check = check_union if args.check == "union" else check_pool_fill
        check(plan.json_object(args.request.read_bytes()), plan.json_object(args.evidence.read_bytes()))
    except (OSError, KeyError, ValueError) as exc:
        parser.exit(1, f"REFUSED: {exc}\n")
    print(f"PASS: {args.check}")
