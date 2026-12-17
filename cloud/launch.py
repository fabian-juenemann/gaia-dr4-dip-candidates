"""Launch budget-capped Compute Engine jobs from the repository's HEAD."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from cloud.launch import main

    raise SystemExit(main())

import argparse
from io import BytesIO
import base64
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from heapq import heappop, heappush
import json
from math import ceil
import os
import shlex
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tarfile
import time

from tools.backup_manifest import exclusion, path_parts
from tools.backup_upload import (BUCKET, CREATE_ONLY, PROJECT, gcloud, release_prefix, storage_command,
                                 storage_upload_env, upload_stream)
from tools.run_class import (
    LEDGER_PATH,
    RELEASE_PROOF_NAME,
    RUN_CLASS_PROBE,
    RUN_CLASS_RELEASE,
    build_release_proof,
    validate_output_prefix,
    validate_run_class,
    verify_release_ledger,
)
from cloud.link_approval import PROOF, RECORD

# Conservative planning assumptions in EUR, not a live quote.
HOURLY_EUR = {
    "e2-standard-4": Decimal("0.20"),
    "e2-standard-8": Decimal("0.40"),
    "e2-standard-16": Decimal("0.80"),
    # PROPOSED: upper planning value, not a checked list price, verify before launch.
    "n2-standard-8": Decimal("0.55"),
    # PROPOSED: upper planning value, not a checked list price, verify before launch.
    "n2d-standard-8": Decimal("0.55"),
    "n2-standard-16": Decimal("1.10"),
    # PROPOSED planning ceiling, EUR per on-demand VM hour (movfix2, 2026-12-11, rule 28 record): no GCP price
    # opened (same fetch failure as the Spot row below). Derived from the two N2 rows above, proportional to the
    # vCPU count (n2-standard-8 0.55, n2-standard-16 1.10; 0.06875 per vCPU hour): 32 x 0.06875 = 2.20. Needed
    # because the calibration and KA jobs price their serial prepare and merge VMs on demand with the
    # worker's machine type. It sets only a launch cost cap, never a released number. Verify before launch.
    "n2-standard-32": Decimal("2.20"),
}
# PROPOSED (proposed by the harness author, needs owner approval). These rates
# are inherited planning ceilings, not observed Google Cloud prices.
SPOT_PRICE_SOURCE = "Repository cloud/launch.py, commit dac7ba3"
SPOT_PRICE_DATE = "2026-12-05"
KA_SPOT_PRICE_SOURCE = "Repository cloud/launch.py, commit 59c9255"
KA_SPOT_PRICE_DATE = "2026-12-06"
SPOT_HOURLY_EUR = {
    "e2-standard-4": Decimal("0.08"),
    "e2-standard-8": Decimal("0.16"),
    "e2-standard-16": Decimal("0.32"),
    "n2-standard-8": Decimal("0.22"),  # PROPOSED planning ceiling, EUR per Spot VM hour.
    "n2-standard-16": Decimal("0.44"),
    # PROPOSED planning ceiling, EUR per Spot VM hour (movfix2, 2026-12-11, rule 28 record):
    # source: no GCP price opened. The public page https://cloud.google.com/compute/vm-instance-pricing
    # rendered no price table when fetched on 2026-12-11 (JavaScript-loaded; only the title "VM instance
    # pricing | Google Cloud"), and https://cloud.google.com/spot-vms/pricing exceeded the 10 MB fetch limit.
    # Derived from the two existing N2 rows, both inherited planning ceilings that are proportional to the
    # vCPU count (n2-standard-8 0.22, commit 59c9255; n2-standard-16 0.44, commit dac7ba3; 0.0275 per vCPU
    # hour): 32 x 0.0275 = 0.88. Chosen before any run on this type; it sets only the launch cost cap,
    # never a released number. Verify before launch.
    "n2-standard-32": Decimal("0.88"),
}
N2_32_SPOT_PRICE_SOURCE = "Repository cloud/launch.py, movfix2: 32 vCPU x 0.0275, the per-vCPU rate of the n2-standard-8/16 rows"
N2_32_SPOT_PRICE_DATE = "2026-12-11"
N2_32_PRICE_SOURCE = "Repository cloud/launch.py, movfix2: 32 vCPU x 0.06875, the per-vCPU rate of the n2-standard-8/16 rows"
PROPOSED_HOURLY_EUR = frozenset({"n2-standard-8", "n2d-standard-8"})
MAX_COUNT = 14
DISK_EUR_PER_GB_MONTH = Decimal("0.06")
INITIAL_PRICE_SOURCE = "Repository cloud/launch.py, commit 5a0e782"
INITIAL_PRICE_DATE = "2026-12-05"
N2_8_PRICE_SOURCE = "Repository cloud/launch.py, commit 1c396f9"
N2_8_PRICE_DATE = "2026-12-06"
SERVICE_ACCOUNT = os.environ.get("GAIA_SERVICE_ACCOUNT", "your-service-account@developer.gserviceaccount.com")
STARTUP = "cloud/startup.sh"
REQUIREMENTS = "requirements-cloud.txt"
WAIT_METADATA = "job-wait-prefix"
WAIT_INTERVAL = 10
WAIT_MARGIN = 120
WAIT_CLEANUP_GRACE = 60
WAIT_RPC_TIMEOUT = 15
WAIT_CREATE_TIMEOUT = 90
MISSING_STATUS = re.compile(r"\bHTTP(?:Error)?\s+404\b|\b404\s*[:.]|\b404 Not Found\b"
                            r"|\bmatched no objects\b|\bNo URLs matched\b|\bNo such object\b", re.I)
WAIT_HTTP_STATUS = re.compile(
    r"\b(?:HTTP(?:Error)?\s+|(?:status(?:\s+code)?|code)\b['\"]?\s*[:=]\s*\[?\s*['\"]?)([45][0-9]{2})\b"
    r"|\b([45][0-9]{2})(?=\s*:|\s+(?:Unauthorized|Forbidden|Not Found|Too Many Requests|"
    r"Internal Server Error|Bad Gateway|Service Unavailable|Gateway Timeout)\b)", re.I)
WAIT_CONNECTION_ERROR = re.compile(
    r"\b(?:ConnectionError|ConnectTimeout(?:Error)?|connection (?:reset|aborted|refused|timed out)|read timed out|"
    r"remote end closed connection|temporary failure in name resolution)\b", re.I)


class TransientWaitRead(ValueError):
    """The read RPC can be retried, but its result is not usable."""


WAIT_RETRY_ERRORS = (TransientWaitRead, subprocess.TimeoutExpired, ConnectionError, TimeoutError)


@dataclass(order=True)
class _WaitPoll:
    next_poll: float
    order: int
    name: str = field(compare=False)
    delay: int = field(default=1, compare=False)
    last_error: Exception | None = field(default=None, compare=False)


@dataclass(frozen=True)
class Job:
    name: str
    command: str
    machine: str
    zone: str
    max_run: str
    disk_gb: int
    out: str
    spot: bool = True
    no_external_ip: bool = False
    cloud_platform: bool = False


def duration_seconds(value):
    match = re.fullmatch(r"([1-9][0-9]*)([smhd]?)", value)
    if not match:
        raise ValueError("--max-run must be a positive duration, for example 60m")
    amount, unit = match.groups()
    return int(amount) * {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400}[unit]


def parse_budget(value):
    message = "must be a finite nonnegative number"
    try:
        budget = Decimal(value)
    except InvalidOperation as exc:
        raise argparse.ArgumentTypeError(message) from exc
    if not budget.is_finite() or budget < 0:
        raise argparse.ArgumentTypeError(message)
    return budget


def hourly_price(job):
    rates = SPOT_HOURLY_EUR if job.spot else HOURLY_EUR
    if job.machine not in rates:
        if job.spot:
            raise ValueError(f"No Spot planning price is available for {job.machine}. "
                             "Choose a Spot-priced machine or explicitly pass --on-demand.")
        raise ValueError(f"No on-demand planning price is available for {job.machine}")
    return rates[job.machine]


def pricing(job, *, reason=None):
    mode = "Spot" if job.spot else "On-demand"
    details = dict(provisioning=mode, provisioning_reason=reason or (
        "default provisioning" if job.spot else "explicit --on-demand opt-out"),
        vm_eur_per_hour=str(hourly_price(job)), vm_price_source=INITIAL_PRICE_SOURCE,
        vm_price_date=INITIAL_PRICE_DATE, disk_eur_per_gb_month=str(DISK_EUR_PER_GB_MONTH),
        disk_price_source=INITIAL_PRICE_SOURCE, disk_price_date=INITIAL_PRICE_DATE,
        note="Repository planning assumptions in EUR, not a live quote.")
    if job.spot:
        details.update(vm_price_status="PROPOSED", vm_price_source=SPOT_PRICE_SOURCE,
                       vm_price_date=SPOT_PRICE_DATE,
                       note="PROPOSED Spot planning ceiling (proposed by the harness author, needs owner approval), "
                            "not a live quote. Verify the rate before launch.")
        if job.machine == "n2-standard-8":
            details.update(vm_price_source=KA_SPOT_PRICE_SOURCE, vm_price_date=KA_SPOT_PRICE_DATE)
        elif job.machine == "n2-standard-32":
            details.update(vm_price_source=N2_32_SPOT_PRICE_SOURCE, vm_price_date=N2_32_SPOT_PRICE_DATE)
    elif job.machine in PROPOSED_HOURLY_EUR or job.machine == "n2-standard-32":
        details.update(vm_price_status="PROPOSED_UNVERIFIED", vm_price_source=N2_8_PRICE_SOURCE,
                       vm_price_date=N2_8_PRICE_DATE,
                       note="PROPOSED (proposed by the harness author, needs owner approval). "
                            "Verify the machine price before launch.")
        if job.machine == "n2-standard-32":
            details.update(vm_price_source=N2_32_PRICE_SOURCE, vm_price_date=N2_32_SPOT_PRICE_DATE)
    return details


def price_note(job):
    info = pricing(job)
    return (f"{info['provisioning']} ({info['provisioning_reason']}), "
            f"{job.machine} EUR {info['vm_eur_per_hour']}/VM-hour. {info['note']} "
            f"Compute source: {info['vm_price_source']} ({info['vm_price_date']}). "
            f"Disk EUR {info['disk_eur_per_gb_month']}/GB-month from "
            f"{info['disk_price_source']} ({info['disk_price_date']}).")


def provisioning_flags(parser):
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--on-demand", action="store_false", dest="spot",
                       help="explicitly opt out of Spot and use on-demand pricing")
    modes.add_argument("--spot", action="store_true", dest="spot", help="use Spot (the default)")
    parser.set_defaults(spot=True)


def provisioning_argv(job):
    return [] if job.spot else ["--on-demand"]


def wait_flag(parser):
    parser.add_argument("--wait", action="store_true",
                        help="wait for job exit codes and verify that this run left no VM or disk")


def wait_argv(args):
    return ["--wait"] if getattr(args, "wait", False) else []


def run_class_flag(parser):
    parser.add_argument("--run-class", required=True,
                        help=f"explicit run class: {RUN_CLASS_PROBE} or {RUN_CLASS_RELEASE}")


def run_class_argv(args):
    return ["--run-class", validate_run_class(args.run_class)]


def authorize_launch(repo, out, run_class, *, shard=False, allow_dirty=False, sha=None):
    """Validate run_class and output prefix, and enforce the release ledger before any cloud side effect."""
    run_class = validate_run_class(run_class)
    validate_output_prefix(out, run_class, shard=shard)
    if run_class == RUN_CLASS_RELEASE:
        if allow_dirty:
            raise ValueError("RELEASE runs cannot use --allow-dirty")
        verify_release_ledger(repo, sha)
    return run_class


def estimate_cost(job):
    """Exact EUR cost at the VM deadline, before rounding for display."""
    hours = Fraction(duration_seconds(job.max_run), 3600)
    return hours * (Fraction(hourly_price(job))
                    + job.disk_gb * Fraction(DISK_EUR_PER_GB_MONTH) / (30 * 24))


def cost_ceiling(cost):
    """Format the exact aggregate in EUR, rounding up once to a whole cent."""
    euros, cents = divmod(ceil(Fraction(cost) * 100), 100)
    return f"{euros}.{cents:02d}"


def job_timeout(job):
    """Boot-relative worker cutoff, reserving a fifth of the VM limit, up to ten minutes, for cleanup."""
    total = duration_seconds(job.max_run)
    return total - min(600, total // 5)


def validate_job(job):
    if not re.fullmatch(r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?", job.name):
        raise ValueError("--job must be a lowercase Compute Engine-style name (1 to 63 characters)")
    if not job.command.strip() or "\0" in job.command:
        raise ValueError("--cmd must be a nonempty shell command without NUL")
    hourly_price(job)
    if job.disk_gb <= 0:
        raise ValueError("use a positive disk size")
    if not re.fullmatch(r"[a-z]+-[a-z]+[0-9]+-[a-z]", job.zone):
        raise ValueError("invalid zone")
    duration_seconds(job.max_run)
    release_prefix(job.out)


def code_url(sha):
    return f"{BUCKET}/v1_release/code/{sha}.tar.gz"


def shard_prefix(value):
    prefix = release_prefix(value)
    if not re.fullmatch(re.escape(f"{BUCKET}/v1_release/runs/") + r"[a-zA-Z0-9][a-zA-Z0-9._-]*", prefix):
        raise ValueError("use a dedicated v1_release/runs/<shard-run> prefix")
    return prefix


def _validate_dza_stage2_launch_inputs(source=None, plan_source=None):
    src = source.strip() if isinstance(source, str) else source
    plan = plan_source.strip() if isinstance(plan_source, str) else plan_source
    if source is not None and not src:
        raise ValueError("--dza-stage2-source must be a non-empty GCS prefix")
    if plan_source is not None and not plan:
        raise ValueError("--dza-stage2-plan-source must be a non-empty GCS prefix")
    if plan is not None and src is None:
        raise ValueError("--dza-stage2-plan-source requires --dza-stage2-source")
    if src is not None:
        src = release_prefix(src)
    if plan is not None:
        plan = release_prefix(plan)
    return src, plan


def create_command(executable, job, sha, instance, shard=None, *, code=None, detector_runtime=False,
                   run_class, horizons_lock_max_run_s=None,
                   dza_stage2_source=None, dza_stage2_plan_source=None, dza_stage2_controls_source=None,
                   dza_stage2_controls_plan_source=None):
    """Build the single instance creation command, without accessing local or cloud state."""
    validate_job(job)
    run_class = validate_run_class(run_class)
    validate_output_prefix(job.out, run_class, shard=shard is not None)
    if not re.fullmatch(r"(?:[a-f0-9]{40}|[a-f0-9]{64})", sha):
        raise ValueError("invalid Git object ID")
    if not re.fullmatch(r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?", instance):
        raise ValueError("invalid instance name")
    script = job.command
    dza_src, dza_plan = _validate_dza_stage2_launch_inputs(dza_stage2_source, dza_stage2_plan_source)
    if dza_src is not None:
        dza_exports = [f"export REBUILD_DZA_STAGE2_SOURCE={dza_src}"]
        if dza_plan is not None:
            dza_exports.append(f"export REBUILD_DZA_STAGE2_PLAN_SOURCE={dza_plan}")
        script = "\n".join(dza_exports) + f"\n{script}"
    if dza_stage2_controls_source is not None:
        controls_src = dza_stage2_controls_source.strip()
        if not controls_src:
            raise ValueError("--dza-stage2-controls-source must be a non-empty GCS prefix")
        script = f"export REBUILD_DZA_STAGE2_CONTROLS_SOURCE={release_prefix(controls_src)}\n{script}"
    if dza_stage2_controls_plan_source is not None:
        controls_plan = dza_stage2_controls_plan_source.strip()
        if not controls_plan or dza_stage2_controls_source is None:
            raise ValueError("--dza-stage2-controls-plan-source must be a non-empty GCS prefix "
                             "and requires --dza-stage2-controls-source")
        script = f"export REBUILD_DZA_STAGE2_CONTROLS_PLAN_SOURCE={release_prefix(controls_plan)}\n{script}"
    if horizons_lock_max_run_s is not None:
        from cat1 import horizons_egress as he

        launch_s = he.validate_horizons_launch_max_run(job, max_run_seconds=horizons_lock_max_run_s)
        script = f"export {he.HORIZONS_LAUNCH_MAX_RUN_ENV}={launch_s}\n{script}"
    shard_metadata = ()
    if shard is not None:
        index, count = shard
        if not 0 <= index < count <= MAX_COUNT:
            raise ValueError("invalid shard index or count")
        shard_out = validate_output_prefix(job.out, run_class, shard=True)
        # Use the same values in the command environment and the VM's inspectable metadata.
        script = (f"export SHARD_INDEX={index} SHARD_COUNT={count} "
                  f"SHARD_RUN_PREFIX={shard_out}\n{script}")
        shard_metadata = (f"SHARD_INDEX={index}", f"SHARD_COUNT={count}")
    script = f"export GAIA_GCP_PROJECT={shlex.quote(PROJECT)} GAIA_GCS_BUCKET={shlex.quote(os.environ.get('GAIA_GCS_BUCKET', 'your-gcs-bucket'))}\n{script}"
    encoded = base64.b64encode(script.encode("utf-8")).decode("ascii")
    metadata = ",".join((
        f"job={job.name}", f"job-command-b64={encoded}", f"job-out={release_prefix(job.out)}",
        f"job-sha={sha}", f"job-code={release_prefix(code) if code else code_url(sha)}",
        f"job-timeout-s={job_timeout(job)}",
        f"job-run-class={run_class}",
        *(("job-spot-shard=1",) if shard is not None and job.spot else ()), *shard_metadata,
        *(("job-runtime=detector",) if detector_runtime else ()),
    ))
    if len(encoded) > 256 * 1024:
        raise ValueError("--cmd is too large for instance metadata")
    return [
        executable, "compute", "instances", "create", instance, f"--project={PROJECT}",
        f"--zone={job.zone}", f"--machine-type={job.machine}",
        *(("--no-address",) if job.no_external_ip else ()),
        f"--max-run-duration={duration_seconds(job.max_run)}s", "--instance-termination-action=DELETE",
        *(("--provisioning-model=SPOT", "--maintenance-policy=TERMINATE") if job.spot
          else ("--provisioning-model=STANDARD",)),
        f"--boot-disk-size={job.disk_gb}GB", "--boot-disk-type=pd-standard", "--boot-disk-auto-delete",
        "--no-restart-on-failure", "--image-family=ubuntu-2404-lts-amd64", "--image-project=ubuntu-os-cloud",
        f"--service-account={SERVICE_ACCOUNT}",
        "--scopes=cloud-platform" if job.cloud_platform else "--scopes=storage-rw,compute-rw,logging-write",
        f"--metadata={metadata}", f"--metadata-from-file=startup-script={STARTUP}", "--quiet",
    ]


def git_command(repo, *args):
    return ["git", "--no-replace-objects", "-C", str(repo), *args]


def git_environment():
    return {**os.environ, "GIT_NO_LAZY_FETCH": "1"}


def git_output(repo, *args):
    return subprocess.check_output(git_command(repo, *args), env=git_environment())


def tracked_files(tree):
    files = {}
    if tree and not tree.endswith(b"\0"):
        raise ValueError("incomplete git ls-tree output")
    for row in tree.split(b"\0")[:-1]:
        header, name = row.split(b"\t", 1)
        mode, kind, oid = header.decode("ascii").split()
        name = name.decode("utf-8")
        if exclusion(path_parts(name)):
            raise ValueError(f"refusing to archive excluded Git path: {name}")
        if (kind != "blob" or mode not in ("100644", "100755")
                or not re.fullmatch(r"(?:[a-f0-9]{40}|[a-f0-9]{64})", oid)
                or name in files):
            raise ValueError(f"unsupported or duplicate Git entry: {name}")
        files[name] = (int(mode[-3:], 8), oid)
    return files


def snapshot(repo, allow_dirty):
    sha = git_output(repo, "rev-parse", "--verify", "HEAD^{commit}").decode("ascii").strip()
    if not re.fullmatch(r"(?:[a-f0-9]{40}|[a-f0-9]{64})", sha):
        raise ValueError("unexpected Git commit ID")
    files = tracked_files(git_output(repo, "ls-tree", "-r", "-z", "--full-tree", sha))
    for required in (STARTUP, REQUIREMENTS):
        if required not in files:
            raise ValueError(f"{required} is not tracked at HEAD")
    if not allow_dirty:
        index = git_output(repo, "ls-files", "-z")
        if any(exclusion(path_parts(name.decode("utf-8"))) for name in index.split(b"\0") if name):
            raise ValueError("the Git index contains an excluded path")
        if git_output(repo, "--no-optional-locks", "-c", "core.fsmonitor=false",
                      "status", "--porcelain=v1", "--untracked-files=normal"):
            raise ValueError("working tree is dirty; --allow-dirty still runs only committed HEAD")
    return sha, files


def _review_coverage_proof(repo, files, parent_sha, parent_raw):
    """Collect raw Git commits and trees between reviewed_parent and declared reviewed commits."""
    from cat1 import egress

    if "cat1/egress.py" not in files:
        return None
    egress_bytes = git_output(repo, "cat-file", "blob", files["cat1/egress.py"][1])
    matched_pin = None
    matched_approval = None
    for pin_name, expected_purpose in (
        ("DZA_PILOT_APPROVAL", "dza_runlist_pilot"),
        ("DZA_LARGE_APPROVAL", "dza_runlist_large"),
        ("DZA_LARGE_ROWS_APPROVAL", "dza_runlist_large_rows"),
    ):
        pin_re = re.compile(rf'^{pin_name} = \("([^"]+)", "([0-9a-f]{{64}})"\)$'.encode("ascii"))
        matches = [m for line in egress_bytes.split(b"\n") if (m := pin_re.fullmatch(line))]
        if len(matches) != 1:
            continue
        reference = matches[0].group(1).decode("ascii")
        if reference not in files:
            continue
        try:
            approval = json.loads(git_output(repo, "cat-file", "blob", files[reference][1]),
                                  object_pairs_hook=egress.unique_fields)
        except (ValueError, egress.Denied):
            continue
        if (isinstance(approval, dict) and approval.get("purpose") == expected_purpose
                and approval.get("reviewed_parent") == parent_sha):
            matched_pin, matched_approval = pin_name, approval
            break
    if matched_approval is None:
        return None

    is_pilot = matched_pin == "DZA_PILOT_APPROVAL"
    builder_family = None
    if not is_pilot:
        builder_family = matched_approval.get("builder_family")
        if not isinstance(builder_family, str) or builder_family not in egress.BUILDER_FAMILIES:
            return None
    items = []
    for key in ("review_records", "followup_reviews"):
        value = matched_approval.get(key, [])
        if type(value) is not list:
            return None
        items.extend(value)
    sha_len = len(parent_sha)
    declared = set()
    for item in items:
        if type(item) is not dict or set(item) != {"reference", "sha256"}:
            return None
        ref = item["reference"]
        if ref not in files:
            return None
        raw = git_output(repo, "cat-file", "blob", files[ref][1])
        try:
            suffix = egress.verify_review_bytes(ref, raw, expected_sha256=item["sha256"])
        except egress.Denied:
            return None
        if not is_pilot and egress.REVIEW_SUFFIX_TO_FAMILY[suffix] == builder_family:
            continue
        sidecar_ref = ref[:-3] + ".meta.json" if (not is_pilot and ref.endswith(".md")) else None
        if sidecar_ref is not None and sidecar_ref in files:
            try:
                doc = json.loads(git_output(repo, "cat-file", "blob", files[sidecar_ref][1]),
                                 object_pairs_hook=egress.unique_fields)
            except (ValueError, egress.Denied):
                return None
            if (type(doc) is not dict
                    or set(doc) != {"review_reference", "review_sha256", "reviewed_base", "reviewed_head"}
                    or doc["review_reference"] != ref
                    or doc["review_sha256"] != item["sha256"]
                    or not isinstance(doc["reviewed_head"], str)):
                return None
            declared.add(doc["reviewed_head"])
        else:
            try:
                declared.update(egress.review_declared_commits(raw))
            except egress.Denied:
                return None
    declared = {token for token in declared if 7 <= len(token) <= sha_len}
    if not declared or any(parent_sha.startswith(token) for token in declared):
        return None

    commits = {}
    trees = {}
    raw_trees = {}

    def load_tree(tree_sha):
        if tree_sha not in raw_trees:
            raw_tree = git_output(repo, "cat-file", "tree", tree_sha)
            raw_trees[tree_sha] = raw_tree
            trees[tree_sha] = base64.b64encode(raw_tree).decode("ascii")
        return raw_trees[tree_sha]

    queue = [parent_sha]
    visited = set()
    while queue:
        sha = queue.pop(0)
        if sha in visited:
            continue
        if len(visited) >= 256:
            return None
        visited.add(sha)
        raw_commit = parent_raw if sha == parent_sha else git_output(repo, "cat-file", "commit", sha)
        commits[sha] = base64.b64encode(raw_commit).decode("ascii")
        tree_sha, parents = egress._parse_git_commit(raw_commit, sha_len)
        root_tree = load_tree(tree_sha)
        ledger_dir = LEDGER_PATH.split("/", 1)[0].encode("utf-8")
        root_entries = egress._parse_git_tree(root_tree, sha_len)
        if ledger_dir in root_entries and root_entries[ledger_dir][0] == b"40000":
            load_tree(root_entries[ledger_dir][1])
        if any(sha.startswith(token) for token in declared):
            continue
        queue.extend(parents)
    return json.dumps({"commits": commits, "trees": trees}, sort_keys=True).encode("ascii")


def write_code_archive(sink, repo, files, *, commit=None):
    review_proof_name = ".work-git-review-proof.json"
    reserved = {".work-git-commit", ".work-git-parent", RELEASE_PROOF_NAME, PROOF, review_proof_name}
    if reserved & files.keys():
        raise ValueError("Tracked path conflicts with the code attestation")
    proofs = {}
    if commit is not None:
        proof = git_output(repo, "cat-file", "commit", commit)
        proofs[".work-git-commit"] = proof
        parents = [line[7:].decode("ascii") for line in proof.partition(b"\n\n")[0].splitlines()
                   if line.startswith(b"parent ")]
        if len(parents) == 1:
            parent_raw = git_output(repo, "cat-file", "commit", parents[0])
            proofs[".work-git-parent"] = parent_raw
            review_proof = _review_coverage_proof(repo, files, parents[0], parent_raw)
            if review_proof is not None:
                proofs[review_proof_name] = review_proof
        if LEDGER_PATH in files:
            release_proof = build_release_proof(repo, commit)
            if release_proof is not None:
                proofs[RELEASE_PROOF_NAME] = release_proof
    if RECORD in files:
        if commit is None:
            raise ValueError("the owner record requires a committed launch revision")
        proofs[PROOF] = json.dumps({
            name: base64.b64encode(git_output(repo, "cat-file", kind, ref)).decode("ascii")
            for name, kind, ref in (("commit", "commit", commit), ("tree", "tree", commit + "^{tree}"),
                                    ("research", "tree", commit + ":research"))
        }).encode()
    command = git_command(repo, "cat-file", "--batch")
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=git_environment()) as git:
        try:
            with tarfile.open(fileobj=sink, mode="w|gz") as archive:
                for name, raw in proofs.items():
                    info = tarfile.TarInfo(name)
                    info.size = len(raw)
                    archive.addfile(info, BytesIO(raw))
                for name, (mode, oid) in files.items():
                    git.stdin.write(oid.encode("ascii") + b"\n")
                    git.stdin.flush()
                    header = git.stdout.readline().decode("ascii").rstrip("\n").split(" ")
                    if len(header) != 3 or header[:2] != [oid, "blob"] or not header[2].isdecimal():
                        raise ValueError(f"unexpected Git object response for {name}")
                    info = tarfile.TarInfo(name)
                    info.size = int(header[2])
                    info.mode = mode
                    archive.addfile(info, git.stdout)
                    if git.stdout.read(1) != b"\n":
                        raise ValueError(f"incomplete Git object response for {name}")
        except BaseException:
            git.kill()
            raise
        finally:
            git.stdin.close()
        if git.wait():
            raise subprocess.CalledProcessError(git.returncode, command)


def code_present(executable, url):
    args = storage_command(executable, "objects", "describe", url, "--format=json")
    result = subprocess.run(args, capture_output=True, encoding="utf-8")
    if result.returncode == 0:
        record = json.loads(result.stdout)
        if not isinstance(record, dict) or not re.fullmatch(r"[0-9]+", str(record.get("generation"))):
            raise ValueError("unexpected generation in GCS describe response")
        return True
    if re.search(r"\bHTTP(?:Error)?\s+404\b|\b404\s*[:.]|\b404 Not Found\b"
                 r"|\bmatched no objects\b|\bNo URLs matched\b",
                 result.stderr, re.IGNORECASE):
        return False
    raise ValueError(f"could not check code archive: {result.stderr.strip()}")


def validate_startup(startup):
    if not startup.startswith(b"#!/bin/bash\n") or b"\r" in startup:
        raise ValueError(f"{STARTUP} at HEAD must start with #!/bin/bash and use LF")


@contextmanager
def staged_submission(repo, executable, sha, files, startup):
    """Make the committed code and startup file available before arming a dispatch."""
    from cat1 import fetch_routed

    validate_startup(startup)
    with fetch_routed.private_workspace(prefix="gaia-startup-") as directory:
        if not code_present(executable, code_url(sha)):
            upload_stream(executable, code_url(sha), lambda sink: write_code_archive(sink, repo, files, commit=sha))
        staged = Path(directory) / STARTUP
        staged.parent.mkdir()
        staged.write_bytes(startup)
        yield directory


def submit_commands(repo, executable, sha, files, startup, commands):
    with staged_submission(repo, executable, sha, files, startup) as directory:
        for command in commands:
            subprocess.run(command, cwd=directory, check=True)


def validate_wait_startup(startup):
    if b"instance/attributes/job-wait-prefix" not in startup:
        raise ValueError("--wait requires a committed startup script with wait receipt support")


def wait_rpc(command, deadline, *, limit=WAIT_RPC_TIMEOUT, **kwargs):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("wait deadline reached before gcloud call")
    return subprocess.run(command, capture_output=True, encoding="utf-8", errors="replace",
                          timeout=min(limit, remaining), **kwargs)


def wait_diagnostic(stderr):
    statuses = {int(tagged or bare) for tagged, bare in WAIT_HTTP_STATUS.findall(stderr)}
    permanent = any(code < 500 and code not in {404, 429} for code in statuses)
    transient = any(code == 429 or code >= 500 for code in statuses) or bool(WAIT_CONNECTION_ERROR.search(stderr))
    # A missing-object diagnostic does not hide a second, retryable failure.
    return statuses, transient and not permanent


def retry_wait_read(read, deadline):
    """Retry read-only polling, leaving the phase deadline and per-RPC cap intact."""
    delay, last_error = 1, None
    while time.monotonic() < deadline:
        try:
            return read()
        except WAIT_RETRY_ERRORS as exc:
            last_error = exc
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(delay, remaining))
        delay = min(delay * 2, WAIT_INTERVAL)
    if last_error is None:
        raise TimeoutError("wait deadline reached before gcloud call")
    raise TimeoutError(f"wait deadline reached after retryable read failure: {last_error}") from last_error


def read_wait_status(executable, uri, deadline):
    result = wait_rpc(storage_command(executable, "cat", uri, "--quiet"), deadline)
    if result.returncode or result.stderr.strip():
        statuses, transient = wait_diagnostic(result.stderr)
        if (result.returncode and not result.stdout and not transient and statuses <= {404}
                and (statuses == {404} or MISSING_STATUS.search(result.stderr))):
            return None
        error = TransientWaitRead if transient else ValueError
        raise error(f"unreadable exit code at {uri}: {result.stderr.strip() or 'gcloud read failed'}")
    value = result.stdout.strip()
    if not re.fullmatch(r"0|[1-9][0-9]{0,2}", value) or int(value) > 255:
        raise ValueError(f"unreadable exit code at {uri}: expected one shell exit code (0 to 255)")
    return int(value)


def _poll_wait_statuses(pool, slots, executable, target, names, deadline):
    """Schedule single reads by due time, with submission order breaking ties."""
    now = time.monotonic()
    scheduled = [_WaitPoll(now, order, name) for order, name in enumerate(names)]
    in_flight, outcomes = {}, {}

    while scheduled or in_flight:
        now = time.monotonic()
        # Older due reads take precedence over retries, even for fleets larger than the pool.
        while (scheduled and len(in_flight) < slots
               and scheduled[0].next_poll <= now < deadline):
            poll = heappop(scheduled)
            uri = f"{target}/{poll.name}/exit_code.txt"
            in_flight[pool.submit(read_wait_status, executable, uri, deadline)] = poll
            now = time.monotonic()

        if not in_flight:
            if now >= deadline:
                break
            time.sleep(min(scheduled[0].next_poll, deadline) - now)
            continue

        # With a free slot, wake as soon as the next read is due. Otherwise, each outstanding
        # read already has a timeout clipped to the phase deadline, so wait for a completion.
        timeout = None
        if scheduled and len(in_flight) < slots and now < scheduled[0].next_poll < deadline:
            timeout = scheduled[0].next_poll - now
        completed, _ = wait(in_flight, timeout=timeout, return_when=FIRST_COMPLETED)
        for future in completed:
            poll = in_flight.pop(future)
            try:
                code = future.result()
            except WAIT_RETRY_ERRORS as exc:
                poll.last_error = exc
                poll.next_poll = time.monotonic() + poll.delay
                poll.delay = min(poll.delay * 2, WAIT_INTERVAL)
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                outcomes[poll.name] = (None, f"could not verify exit code for {poll.name}: {exc}")
                continue
            else:
                if code is not None:
                    outcomes[poll.name] = (code, f"{poll.name} exited with code {code}" if code else None)
                    continue
                poll.last_error = None
                poll.delay = 1
                poll.next_poll = time.monotonic() + WAIT_INTERVAL
            heappush(scheduled, poll)

    for poll in scheduled:
        if poll.last_error is None:
            error = f"timed out waiting for exit_code.txt from {poll.name}"
        else:
            error = (f"could not verify exit code for {poll.name}: "
                     f"wait deadline reached after retryable read failure: {poll.last_error}")
        outcomes[poll.name] = (None, error)
    return outcomes


def project_resources(executable, kind, belongs_to_run, deadline):
    result = wait_rpc([executable, "compute", kind, "list", f"--project={PROJECT}",
                       "--format=json(name,zone,region)", "--quiet"], deadline)
    # A diagnostic can signal partial results even when gcloud returns zero.
    if result.returncode or result.stderr.strip():
        _, transient = wait_diagnostic(result.stderr)
        error = TransientWaitRead if transient else ValueError
        raise error(result.stderr.strip() or "gcloud list failed")
    resources = json.loads(result.stdout)
    if not isinstance(resources, list):
        raise ValueError("expected a JSON list")
    mine, other = [], []
    for row in resources:
        if not isinstance(row, dict) or not isinstance(row.get("name"), str) or not row["name"]:
            raise ValueError("missing resource name in list")
        name = row["name"]
        location = row.get("zone") or row.get("region")
        if not isinstance(location, str) or not location:
            raise ValueError(f"missing location for {name} in list")
        (mine if belongs_to_run(name) else other).append(f"{location.rsplit('/', 1)[-1]}/{name}")
    return sorted(mine), sorted(other)


def wait_submission(executable, commands, directory, prefix, max_run, *, name_pattern=None):
    """Submit and audit one attempt. The VM's existing lifecycle owns all deletion."""
    run_id = secrets.token_hex(16)
    target = f"{release_prefix(prefix)}/wait/{run_id}"
    names = [command[4] for command in commands]
    name_set = set(names)
    if len(names) != len(name_set):
        raise ValueError("--wait requires unique instance names within a submission")
    pattern = re.compile(name_pattern) if name_pattern else None
    print(f"Waiting for run {run_id}. Wait receipt: {target}/receipt.json", flush=True)

    def belongs_to_run(name):
        # A default boot disk has the instance name. Fleet patterns also cover older phases/retries.
        return name in name_set or bool(pattern and pattern.fullmatch(name))

    def create(command):
        name = command[4]
        command = [f"{arg},{WAIT_METADATA}={target}/{name}" if arg.startswith("--metadata=") else arg
                   for arg in command if arg != "--async"]
        try:
            reply = wait_rpc(command, poll_deadline, limit=WAIT_CREATE_TIMEOUT, cwd=directory)
            if reply.returncode:
                return f"submission failed for {name}: {reply.stderr.strip() or 'gcloud create failed'}"
        except subprocess.TimeoutExpired:
            return f"submission timed out for {name}"
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            return f"submission could not be verified for {name}: {exc}"
        return None

    def pause(until):
        remaining = until - time.monotonic()
        if remaining > 0:
            time.sleep(min(WAIT_INTERVAL, remaining))

    def list_resources(kind):
        try:
            resources = retry_wait_read(
                lambda: project_resources(executable, kind, belongs_to_run, inventory_deadline), inventory_deadline)
            return kind, resources, None
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            return kind, (None, []), f"could not verify project {kind}: {exc}"

    start_utc = datetime.now(timezone.utc)
    deadline = time.monotonic() + duration_seconds(max_run) + WAIT_MARGIN
    # Reserve time for a final inventory of both resource types and the receipt upload.
    inventory_deadline = deadline - WAIT_RPC_TIMEOUT
    poll_deadline = inventory_deadline - 2 * WAIT_RPC_TIMEOUT
    errors = []
    codes = dict.fromkeys(names)
    if commands:
        # Keep launch skew small and bound the number of simultaneous gcloud processes.
        slots = min(len(commands), MAX_COUNT)
        with ThreadPoolExecutor(max_workers=slots) as pool:
            pending = []
            for name, error in zip(names, pool.map(create, commands)):
                if error:
                    errors.append(error)
                else:
                    pending.append(name)
            # A failed create can still be accepted server-side. Check inventory and record the
            # dispatch failure even if a completion marker or leftover is not visible.
            outcomes = _poll_wait_statuses(pool, slots, executable, target, pending, poll_deadline)
            for name in pending:
                code, error = outcomes[name]
                codes[name] = code
                if error:
                    errors.append(error)

    # The worker publishes before self-deleting. Allow a short grace period for VM and disk deletion.
    cleanup_until = min(poll_deadline, time.monotonic() + WAIT_CLEANUP_GRACE)
    # Neither list RPC should consume the other resource type's remaining verification time.
    with ThreadPoolExecutor(max_workers=2) as pool:
        while True:
            inventories = {}
            inventory_errors = []
            for kind, resources, error in pool.map(list_resources, ("instances", "disks")):
                inventories[kind] = resources
                if error:
                    inventory_errors.append(error)
            if (inventory_errors or not any(mine for mine, _ in inventories.values())
                    or time.monotonic() >= cleanup_until):
                errors.extend(inventory_errors)
                break
            pause(cleanup_until)

    leftovers = {}
    for kind, field in (("instances", "leftover_vms"), ("disks", "leftover_disks")):
        mine, other = inventories[kind]
        leftovers[field] = mine
        if mine:
            errors.append(f"leftover run {kind}: {', '.join(mine)}")
        if other:
            print(f"WARNING: other project {kind}: {', '.join(other)}", file=sys.stderr)
    exit_code = next((code for code in codes.values() if code), None)
    if codes and exit_code is None and all(code == 0 for code in codes.values()):
        exit_code = 0
    receipt = dict(run_id=run_id, start_utc=start_utc.isoformat(), end_utc=datetime.now(timezone.utc).isoformat(),
                   exit_code=exit_code, instance_exit_codes=codes, **leftovers, errors=errors)
    for error in errors:
        print(f"wait: {error}", file=sys.stderr)
    try:
        result = wait_rpc(storage_command(executable, "cp", "-", f"{target}/receipt.json", CREATE_ONLY, "--quiet"),
                          deadline, input=json.dumps(receipt, sort_keys=True) + "\n", env=storage_upload_env())
        if result.returncode:
            raise ValueError(result.stderr.strip() or "gcloud upload failed")
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"wait: could not write create-only receipt: {exc}", file=sys.stderr)
        return 1
    if not errors:
        print(f"Run {run_id}: no run VMs or disks remain.", flush=True)
    return int(bool(errors))


def main(argv=None, *, receipt_prefix=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job", required=True)
    parser.add_argument("--cmd", required=True)
    parser.add_argument("--machine", default="e2-standard-8", help="machine type with a planning price for the selected mode")
    parser.add_argument("--zone", default="europe-west3-a")
    parser.add_argument("--max-run", default="60m")
    parser.add_argument("--disk-gb", type=int, default=50)
    parser.add_argument("--out", required=True)
    parser.add_argument("--max-eur", type=parse_budget, default="2")
    provisioning_flags(parser)
    parser.add_argument("--no-external-ip", action="store_true",
                        help="omit the VM's external IP (requires Cloud NAT or equivalent for internet access)")
    parser.add_argument("--cloud-platform", action="store_true",
                        help="opt into the cloud-platform OAuth scope for a job using Secret Manager")
    parser.add_argument("--count", type=int, default=1, help=f"VM count, up to {MAX_COUNT}")
    parser.add_argument("--shard-env", action="store_true", help="set SHARD_INDEX and SHARD_COUNT")
    parser.add_argument("--shard-index", type=int, help="relaunch only this index, preserving --count")
    parser.add_argument("--dry-run", action="store_true")
    wait_flag(parser)
    run_class_flag(parser)
    parser.add_argument("--allow-dirty", action="store_true")
    parser.add_argument("--horizons-lock-max-run", type=int, default=None,
                        help="Horizons run lock max_run_seconds ceiling (requires --max-run <= this value)")
    parser.add_argument("--dza-stage2-source", type=str, default=None,
                        help="Verified DZA stage-2 (G8) output bucket prefix (exports REBUILD_DZA_STAGE2_SOURCE)")
    parser.add_argument("--dza-stage2-plan-source", type=str, default=None,
                        help="Verified DZA stage-2 plan/manifest prefix (exports REBUILD_DZA_STAGE2_PLAN_SOURCE)")
    parser.add_argument("--dza-stage2-controls-source", type=str, default=None,
                        help="Verified DZA stage-2 output prefix for the drawn control stars of step controls "
                             "(exports REBUILD_DZA_STAGE2_CONTROLS_SOURCE)")
    parser.add_argument("--dza-stage2-controls-plan-source", type=str, default=None,
                        help="Plan/manifest prefix of the controls stage-2 run when it differs from its rows prefix "
                             "(exports REBUILD_DZA_STAGE2_CONTROLS_PLAN_SOURCE)")
    args = parser.parse_args(argv)
    try:
        run_class = validate_run_class(args.run_class)
    except ValueError as exc:
        parser.error(f"--run-class: {exc}")
    if not 1 <= args.count <= MAX_COUNT:
        parser.error(f"--count must be between 1 and {MAX_COUNT}")
    if args.shard_index is not None and (not args.shard_env or not 0 <= args.shard_index < args.count):
        parser.error("--shard-index requires --shard-env and must be less than --count and nonnegative")
    indices = range(args.count) if args.shard_index is None else (args.shard_index,)
    job = Job(args.job, args.cmd, args.machine, args.zone, args.max_run, args.disk_gb, args.out,
              spot=args.spot, no_external_ip=args.no_external_ip, cloud_platform=args.cloud_platform)
    repo = Path(__file__).resolve().parents[1]
    try:
        validate_job(job)
        validate_output_prefix(job.out, run_class, shard=args.shard_env)
        if run_class == RUN_CLASS_RELEASE and args.allow_dirty:
            raise ValueError("RELEASE runs cannot use --allow-dirty")
        cost = estimate_cost(job)
        total = cost * len(indices)
        if args.count != 1 or args.shard_env:
            estimate = (f"EUR {cost_ceiling(cost)} per VM, "
                        f"EUR {cost_ceiling(total)} total ({len(indices)} VM(s))")
        else:
            estimate = f"EUR {cost_ceiling(cost)}"
        print(f"Estimated maximum VM and disk cost: {estimate}. {price_note(job)}", flush=True)
        if total > args.max_eur:
            raise ValueError(f"estimated cost exceeds --max-eur {args.max_eur}")
        sha, files = snapshot(repo, args.allow_dirty)
        authorize_launch(repo, job.out, run_class, shard=args.shard_env, allow_dirty=args.allow_dirty, sha=sha)
        executable = ("gcloud.cmd" if sys.platform == "win32" else "gcloud") if args.dry_run else gcloud()
        nonce = secrets.token_hex(4)
        commands = []
        for index in indices:
            suffix = f"-{index}-{nonce}" if args.count != 1 else f"-{nonce}"
            instance = job.name[:63 - len(suffix)].rstrip("-") + suffix
            commands.append(create_command(executable, job, sha, instance,
                                           (index, args.count) if args.shard_env else None,
                                           run_class=run_class,
                                           horizons_lock_max_run_s=args.horizons_lock_max_run,
                                           dza_stage2_source=args.dza_stage2_source,
                                           dza_stage2_plan_source=args.dza_stage2_plan_source,
                                           dza_stage2_controls_source=args.dza_stage2_controls_source,
                                           dza_stage2_controls_plan_source=args.dza_stage2_controls_plan_source))
        startup = git_output(repo, "cat-file", "blob", files[STARTUP][1])
        validate_startup(startup)
        if args.dry_run:
            print(f"Would upload only if absent: {code_url(sha)}")
            for command in commands:
                print(command)
            if args.wait:
                print("Would wait for exit codes, verify VM and disk cleanup, and write a create-only receipt.")
            return 0
        if args.wait:
            validate_wait_startup(startup)
            with staged_submission(repo, executable, sha, files, startup) as directory:
                return wait_submission(executable, commands, directory, receipt_prefix or job.out, job.max_run)
        submit_commands(repo, executable, sha, files, startup, commands)
    except (OSError, ValueError, InvalidOperation, subprocess.SubprocessError) as exc:
        print(f"launch: {exc}", file=sys.stderr)
        return 1
    return 0
