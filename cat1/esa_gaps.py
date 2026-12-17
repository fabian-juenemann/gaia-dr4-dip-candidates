"""Central pre-run declaration and gap-versus-failure split for ESA acquisition steps."""

if __name__ == "__main__":
    from cat1.esa_gaps import main

    raise SystemExit(main())

import argparse
from collections import Counter
from contextlib import contextmanager
from contextvars import ContextVar
import json
import os
import sys
from typing import NamedTuple

from . import egress


VALID_STATUSES = ("RETURNED", "EMPTY", "FAILED")

# Single registry mapping every ESA acquisition step to the subset of DZA-only products
# that are unregistered in the bulk bucket archive when egress.DZA_APPROVAL is None.
#
# Rule 28 source record (checked 2026-12-07):
# - Bulk bucket products are registered in cat1/fetch_bucket.py:43-46 (LOOKUPS: phot,
#   source, nss, rvs_orbit, veb, spurious_signal, all_source_photometry), plus the special
#   bucket readers for field, gaia_gap, sso, and CONTROL_POOLS.
# - DZA-only products are defined in cat1/egress.py:76 (DZA_PRODUCTS = frozenset({"af", "ast"}))
#   and documented in AGENTS.md, section "Data sources: our own copies are the default":
#   "DZA range reads for per-CCD photometry and epoch astrometry, which ESA does not offer
#   as bulk files".
# - Every tuple below is the exact intersection of that step's requested products with
#   (egress.DZA_PRODUCTS - set(fetch_bucket.LOOKUPS)); enforced by tests/test_esa_gaps.py.
STEP_UNREGISTERED_PRODUCTS = {
    "candidate-sources": ("af", "ast"),
    "candidate-dza": ("af", "ast"),
    "candidate-sso": (),
    "sources": (),
    "sso": (),
    "controls/pools": (),
    "controls/sources": ("af", "ast"),
    "controls/sso": (),
    "training_set": ("af", "ast"),
    "training_set/pools": (),
    "training_set/build": ("ast",),
    "merge_training_set": ("af", "ast"),
}

# Mapping from every step name in cloud/rebuild.sh to the ESA sub-steps it runs.
# Non-ESA steps map to () so every rebuild step announces in one unified JSON format.
REBUILD_STEPS = {
    "tests": (),
    "legacy": (),
    "seed_controls": (),
    "seed_moving": (),
    "packets": (),
    "link_preflight": (),
    "candidates": (),
    "detector_replay": (),
    "esa": ("candidate-sources",),
    "packet_comparison": (),
    "novelty_source": (),
    "esa_bulk": (),
    "dza": ("candidate-dza",),
    "events": (),
    "scan_law": (),
    "ai_review": (),
    "sso": ("candidate-sso",),
    "moving": (),
    "artefacts": (),
    "controls": ("controls/pools", "controls/sources", "controls/sso"),
    "tiers": (),
    "prepare_training_set": ("training_set/pools",),
    "training_set": ("training_set/pools", "training_set"),
    "merge_training_set": ("training_set/build", "merge_training_set"),
    "inject": (),
    "features": (),
    "classifier": (),
    "practice": (),
    "legacy_items": (),
    "tables": (),
    "diagnostics": (),
    "panels": (),
    "kit": (),
    "release_package": (),
}

# Fixed list of low-level acquisition primitives in fetch_esa.py and fetch_routed.py.
# Only these functions may be marked "internal"; every caller outside this set must be
# registered in ACQUISITION_CALL_SITES and enforce failure handling.
INTERNAL_PRIMITIVES = frozenset({
    ("cat1/fetch_esa.py", "Shards.finish"),
    ("cat1/fetch_esa.py", "Shards.retry"),
    ("cat1/fetch_esa.py", "rebuild_result"),
    ("cat1/fetch_esa.py", "sources"),
    ("cat1/fetch_esa.py", "sources.run"),
    ("cat1/fetch_esa.py", "sso"),
    ("cat1/fetch_routed.py", "Router.run"),
    ("cat1/fetch_routed.py", "Router.sources"),
    ("cat1/fetch_routed.py", "_configured"),
    ("cat1/fetch_routed.py", "candidate_dza"),
    ("cat1/fetch_routed.py", "candidate_sources"),
    ("cat1/fetch_routed.py", "candidate_sso"),
    ("cat1/fetch_routed.py", "remote"),
    ("cat1/fetch_routed.py", "request_workspace"),
    ("cat1/fetch_routed.py", "run"),
})

# Repo-wide call-site registry enforced by tests/test_esa_gaps.py.
ACQUISITION_CALL_SITES = {
    **{site: "internal" for site in sorted(INTERNAL_PRIMITIVES)},
    ("cat1/controls.py", "draw_controls"): "controls/pools",
    ("cat1/controls.py", "fetch_pools"): "controls/pools",
    ("cat1/controls.py", "fetch_sources"): "controls/sources",
    ("cat1/controls.py", "run_control"): "controls",
    ("cat1/controls.py", "run_draw_only"): "controls/pools",
    ("cat1/controls.py", "runlist_inputs"): "raise_on_error",
    ("cat1/dza_stage2.py", "main"): "candidate-dza",
    ("cat1/fetch_esa.py", "main"): "candidate-sources",
    ("cat1/legacy_items.py", "staged_gaia"): "raise_on_error",
    ("cloud/c1_inputs.py", "fetch_events"): "training_set",
    ("cloud/c1_inputs.py", "fetch_pools"): "training_set/pools",
    ("cloud/shard_steps.py", "build_training"): "training_set/build",
    ("cloud/shard_steps.py", "build_training.produce"): "training_set/build",
    ("cloud/shard_steps.py", "merge_training"): "merge_training_set",
    ("cloud/shard_steps.py", "merge_training.acquire"): "merge_training_set",
}


class ActiveDeclaration(NamedTuple):
    step: str
    declared: frozenset
    dza_stage2: bool | None = None


_ACTIVE_DECLARATION = ContextVar("esa_gaps_active_declaration", default=None)


def _json_text(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def unregistered_reason(product):
    return f"No complete ESA bulk product is registered for {product}."


def missing_stage2_reason(product):
    """Declared gap reason reserved strictly for sources whose region is absent from DZA stage-2 manifest."""
    return f"No DZA stage 2 region covers {product}."


def _dza_stage2_enabled(flag=None):
    if flag is not None:
        return bool(flag)
    active = _ACTIVE_DECLARATION.get()
    if active is not None and active.dza_stage2 is not None:
        return active.dza_stage2
    return bool(os.environ.get("REBUILD_DZA_STAGE2_SOURCE", "").strip())


def normalize_declared(declared):
    """Validate and return an immutable set of exact (product, reason) pairs."""
    if declared is None:
        return frozenset()
    pairs = set()
    for item in declared:
        if (not isinstance(item, (tuple, list)) or len(item) != 2
                or not isinstance(item[0], str) or not item[0]
                or not isinstance(item[1], str) or not item[1]):
            raise ValueError(f"Invalid declared ESA unavailability pair: {item!r}")
        pairs.add((item[0], item[1]))
    return frozenset(pairs)


def format_pairs(declared):
    return [[product, reason] for product, reason in sorted(normalize_declared(declared))]


def declare(step, *, routed=True, dza_stage2=None):
    """Declare exact (product, reason) pairs before acquisition.

    Depends only on the registered step, bucket routing state, DZA stage-2 source config,
    and egress.DZA_APPROVAL, never on observed failures.
    """
    if step not in STEP_UNREGISTERED_PRODUCTS:
        raise ValueError(f"Unregistered ESA acquisition step: {step!r}")
    if not routed or egress.DZA_APPROVAL is not None:
        return frozenset()
    # When DZA stage-2 is active, only region-is-None uses missing_stage2_reason (EMPTY receipts
    # carry status="EMPTY", not FAILED); missing checkpoints, FAILED receipts, absent receipts,
    # and missing tiles use undeclared reasons so they always count as failures (rule 27).
    reason = missing_stage2_reason if _dza_stage2_enabled(dza_stage2) else unregistered_reason
    return frozenset((product, reason(product))
                     for product in STEP_UNREGISTERED_PRODUCTS[step])


def declare_rebuild_step(step, *, routed=None, shard_build=False, training_from=None):
    """Declare exact (product, reason) pairs for a cloud/rebuild.sh step name."""
    if step not in REBUILD_STEPS:
        raise ValueError(f"Unregistered rebuild step: {step!r}")
    if routed is None:
        routed = bool(os.environ.get("REBUILD_BUCKET_SOURCE"))
    if training_from is None:
        training_from = "TRAINING_FROM" in os.environ
    if step == "training_set" and shard_build:
        substeps = ("training_set/build",)
    elif step == "training_set" and training_from:
        substeps = ()
    else:
        substeps = REBUILD_STEPS[step]
    pairs = set()
    for substep in substeps:
        pairs.update(declare(substep, routed=routed))
    return frozenset(pairs)


def format_announcement(step, declared):
    return "expected unavailability " + _json_text(dict(step=step, pairs=format_pairs(declared)))


def announce(step, declared):
    print(format_announcement(step, declared), flush=True)


@contextmanager
def active_declaration(step, declared, *, dza_stage2=None):
    if step not in STEP_UNREGISTERED_PRODUCTS:
        raise ValueError(f"Unregistered ESA acquisition step: {step!r}")
    normalized = normalize_declared(declared)
    policy = declare(step, routed=True, dza_stage2=dza_stage2)
    if normalized and normalized != policy:
        raise ValueError(f"Declared ESA unavailability for {step!r} does not match central policy")
    token = _ACTIVE_DECLARATION.set(ActiveDeclaration(step, normalized, dza_stage2))
    try:
        yield
    finally:
        _ACTIVE_DECLARATION.reset(token)


def is_active():
    return _ACTIVE_DECLARATION.get() is not None


def active_step():
    active = _ACTIVE_DECLARATION.get()
    return None if active is None else active.step


def resolve_declaration(declared=None, step=None):
    """Resolve (step, declared_pairs), failing closed on any pair outside central policy."""
    active = _ACTIVE_DECLARATION.get()
    if declared is None and step is None:
        return (active.step, active.declared) if active is not None else (None, frozenset())
    resolved_step = step if step is not None else (active.step if active is not None else None)
    if resolved_step is not None and resolved_step not in STEP_UNREGISTERED_PRODUCTS:
        raise ValueError(f"Unregistered ESA acquisition step: {resolved_step!r}")
    if declared is None:
        if active is not None and active.step == resolved_step:
            return resolved_step, active.declared
        return resolved_step, frozenset()
    normalized = normalize_declared(declared)
    if active is not None and step is None and normalized != active.declared:
        raise ValueError(f"Explicit ESA declaration does not match active step {active.step!r}")
    if normalized:
        if resolved_step is None:
            raise ValueError("Declared ESA unavailability requires a registered policy step")
        policy = declare(resolved_step, routed=True)
        if normalized != policy:
            raise ValueError(f"Declared ESA unavailability for {resolved_step!r} does not match central policy")
    return resolved_step, normalized


def pairs_for_product_steps(declared_by_step, *, dza_stage2=None):
    """Derive declared (product, reason) pairs strictly from central policy for {product: step}."""
    if not isinstance(declared_by_step, dict):
        raise ValueError(f"Invalid declared_by_step mapping: {declared_by_step!r}")
    pairs = set()
    for product, step in declared_by_step.items():
        if not isinstance(product, str) or not product or not isinstance(step, str) or not step:
            raise ValueError(f"Invalid declared_by_step entry: {product!r}: {step!r}")
        product_pairs = {pair for pair in declare(step, routed=True, dza_stage2=dza_stage2) if pair[0] == product}
        if not product_pairs:
            raise ValueError(
                f"Central policy for step {step!r} does not declare unavailability for {product!r}"
            )
        pairs.update(product_pairs)
    return frozenset(pairs)


def read_declared_by_step(summary_path, *, previous_products=None):
    """Validate prior summary.json declarations against central policy and return {product: step}."""
    if not summary_path.is_file():
        return {}
    try:
        data = json.loads(summary_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"Unreadable prior ESA summary {summary_path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError(f"Invalid prior ESA summary {summary_path}: expected JSON object")
    stored_declared = (normalize_declared(data["declared_unavailability"])
                       if "declared_unavailability" in data else frozenset())
    raw_by_step = data.get("declared_by_step")
    if raw_by_step is None:
        if stored_declared:
            raise ValueError(
                f"Prior ESA summary {summary_path} declares unavailability without policy step attribution"
            )
        return {}
    recomputed = pairs_for_product_steps(raw_by_step)
    alt = pairs_for_product_steps(raw_by_step, dza_stage2=not _dza_stage2_enabled())
    if previous_products is not None and not (raw_by_step.keys() <= previous_products):
        extra = sorted(raw_by_step.keys() - previous_products)
        raise ValueError(
            f"Prior ESA summary {summary_path} declares products absent from log.parquet: {extra}"
        )
    if stored_declared not in (recomputed, alt):
        raise ValueError(
            f"Prior ESA summary {summary_path} declared_unavailability does not match central policy"
        )
    return dict(raw_by_step)


def validate_receipt_statuses(receipts):
    for log in receipts:
        status = log.get("status")
        if type(status) is not str or status not in VALID_STATUSES:
            raise ValueError(f"Unexpected ESA receipt status: {status!r}")


def classify_failure_reasons(failure_reasons, declared):
    declared_set = normalize_declared(declared)
    expected_groups, failure_groups = [], []
    expected_by_product, failures_by_product = Counter(), Counter()
    for (product, reason), count in sorted(
            failure_reasons.items(), key=lambda item: (item[0][0] or "", item[0][1] or "")):
        if count <= 0:
            continue
        entry = dict(product=product, reason=reason, count=count)
        if (product, reason) in declared_set:
            expected_groups.append(entry)
            expected_by_product[product] += count
        else:
            failure_groups.append(entry)
            failures_by_product[product] += count
    return dict(
        expected_gaps=expected_groups,
        expected_gap_count=sum(expected_by_product.values()),
        expected_gaps_by_product=dict(sorted(expected_by_product.items())),
        failures=failure_groups,
        failure_count=sum(failures_by_product.values()),
        failures_by_product=dict(sorted(failures_by_product.items())),
    )


def classify_receipts(receipts, declared):
    validate_receipt_statuses(receipts)
    requests = {status: sum(log["status"] == status for log in receipts) for status in VALID_STATUSES}
    failed = Counter((log["product"], log["reason"]) for log in receipts if log["status"] == "FAILED")
    split = classify_failure_reasons(failed, declared)
    if split["expected_gap_count"] + split["failure_count"] != requests["FAILED"]:
        raise ValueError("ESA receipt gap/failure split does not reconcile with FAILED count")
    return dict(requests=requests, **split)


def combine_plans(*plans, allow_empty=False):
    """Merge per-plan acquisition return dicts without dropping failure reasons or request counts."""
    if not plans:
        raise ValueError("At least one acquisition plan summary is required")
    reasons = Counter()
    requests_by_product = Counter()
    all_have_by_product = all("requests_by_product_this_plan" in plan for plan in plans)
    total_requests = 0
    total_failures = 0
    for plan in plans:
        if "requests_this_plan" not in plan or "failure_reasons_this_plan" not in plan:
            raise ValueError("Acquisition plan summary is missing current receipt counts or failure reasons")
        if not allow_empty and not plan["requests_this_plan"]:
            raise ValueError("Missing current ESA request receipts")
        total_requests += plan["requests_this_plan"]
        total_failures += plan["failures_this_plan"]
        reasons.update(plan["failure_reasons_this_plan"])
        if all_have_by_product:
            requests_by_product.update(plan["requests_by_product_this_plan"])
    merged = dict(plans[-1])
    for stale_key in ("expected_gaps_this_plan", "undeclared_failures_this_plan", "expected_requests_this_plan"):
        merged.pop(stale_key, None)
    merged["requests_this_plan"] = total_requests
    merged["failures_this_plan"] = total_failures
    merged["failure_reasons_this_plan"] = reasons
    if all_have_by_product:
        merged["requests_by_product_this_plan"] = dict(sorted(requests_by_product.items()))
    else:
        merged.pop("requests_by_product_this_plan", None)
    return merged


def evaluate_plan(step, declared, summary, *, source="esa/log.parquet", allow_empty=False, expected_counts=None):
    """Classify one step's current acquisition receipts against its pre-run declaration."""
    declared_set = normalize_declared(declared)
    if "failure_reasons_this_plan" not in summary or "requests_this_plan" not in summary:
        raise ValueError("Missing current ESA request receipts or failure reasons")
    requests = summary["requests_this_plan"]
    if type(requests) is not int or requests < 0:
        raise ValueError(f"Invalid current ESA request count: {requests!r}")
    if not allow_empty and not requests:
        raise ValueError("Missing current ESA request receipts")
    if expected_counts is not None:
        if "requests_by_product_this_plan" not in summary:
            raise ValueError("Missing per-product ESA request receipt counts")
        actual_counts = summary["requests_by_product_this_plan"]
        if actual_counts != expected_counts:
            raise ValueError(
                f"Per-product ESA receipt counts do not match expected plan: "
                f"got {actual_counts!r}, expected {expected_counts!r}"
            )
    split = classify_failure_reasons(summary["failure_reasons_this_plan"], declared_set)
    if split["expected_gap_count"] + split["failure_count"] > requests:
        raise ValueError("ESA failure counts exceed current plan request count")
    record = dict(
        step=step,
        source=source,
        requests=requests,
        declared_unavailability=format_pairs(declared_set),
        **split,
    )
    print("run summary " + _json_text(record), flush=True)
    return int(bool(split["failure_count"])), record


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    announce_cmd = sub.add_parser("announce")
    announce_cmd.add_argument("step")
    announce_cmd.add_argument("--shard-build", action="store_true")
    table_cmd = sub.add_parser("table")
    table_cmd.add_argument("--shard-build", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.action == "announce":
            declared = declare_rebuild_step(args.step, shard_build=args.shard_build)
            announce(args.step, declared)
        else:
            for step_name in REBUILD_STEPS:
                declared = declare_rebuild_step(step_name, shard_build=args.shard_build)
                print(f"{step_name}\t{format_announcement(step_name, declared)}", flush=True)
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 2
    return 0
