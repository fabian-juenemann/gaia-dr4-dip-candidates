"""Exercise the NAT setup offline without ever invoking the Cloud SDK."""

import os
from pathlib import Path
import shutil
import subprocess

import pytest


SCRIPT = Path(__file__).resolve().parents[1] / "cloud" / "setup_nat.sh"
PROJECT = "your-gcp-project"
REGION = "europe-west3"
ROUTER = "nat-router-euw3"
NAT = "nat-euw3"
DEFAULT_NETWORK = f"https://www.googleapis.com/compute/v1/projects/{PROJECT}/global/networks/default"
NAT_CONFIG = f"{NAT}\tALL_SUBNETWORKS_ALL_IP_RANGES\tAUTO_ONLY"


def run_setup(*args, network="", config="", fail_lookup=""):
    bash = shutil.which("bash")
    if not bash or (os.name == "nt" and Path(bash).parent.name.lower() == "system32"):
        pytest.skip("requires native Bash or Git Bash")
    fake = r"""
gcloud() {
    printf 'fake gcloud %s\n' "$*" >&2
    case "$1 $2 $3 $4" in
        'compute routers list --project=your-gcp-project')
            [[ "$FAIL_LOOKUP" != router ]] || return 7
            printf '%s\n' "$FAKE_NETWORK" ;;
        'compute routers nats list')
            [[ "$FAIL_LOOKUP" != nat ]] || return 7
            printf '%s\n' "$FAKE_NAT_CONFIG" ;;
        'compute routers create nat-router-euw3'|'compute routers nats create') ;;
        *) return 99 ;;
    esac
}
"""
    env = {key: value for key, value in os.environ.items() if key != "BASH_ENV"}
    env.update(FAKE_NETWORK=network, FAKE_NAT_CONFIG=config, FAIL_LOOKUP=fail_lookup)
    result = subprocess.run([bash, "--noprofile", "--norc", "-s", "--", *args],
                            input=fake.encode() + SCRIPT.read_bytes(), env=env,
                            capture_output=True, timeout=300)
    stdout, stderr = result.stdout.decode(), result.stderr.decode()
    calls = [line.removeprefix("fake gcloud ") for line in stderr.splitlines() if line.startswith("fake gcloud ")]
    return result.returncode, stdout, stderr, calls


def test_dry_run_shows_checks_creates_and_cost_without_calling_gcloud():
    rc, output, error, calls = run_setup("--dry-run")
    assert rc == 0, error
    assert not calls
    assert f"compute routers create {ROUTER}" in output
    assert f"compute routers nats create {NAT}" in output
    assert "--nat-all-subnet-ip-ranges --auto-allocate-nat-external-ips" in output
    assert "$0.0014 per assigned VM-hour" in output
    assert "$0.044/hour" in output
    assert "$0.045 per GiB" in output
    assert "$0.005 per NAT external IP-hour" in output


def test_first_run_creates_router_then_nat():
    rc, _, error, calls = run_setup()
    assert rc == 0, error
    common = f"--project={PROJECT} --quiet"
    assert calls == [
        f"compute routers list {common} --regions={REGION} --filter=name={ROUTER} --format=value(network)",
        f"compute routers create {ROUTER} {common} --region={REGION} --network=default",
        f"compute routers nats list {common} --region={REGION} --router={ROUTER} --filter=name={NAT} "
        "--format=value(name,sourceSubnetworkIpRangesToNat,natIpAllocateOption)",
        f"compute routers nats create {NAT} {common} --region={REGION} --router={ROUTER} "
        "--nat-all-subnet-ip-ranges --auto-allocate-nat-external-ips",
    ]


@pytest.mark.parametrize("config,creates_nat", [("", True), (NAT_CONFIG, False)])
def test_existing_router_is_reused(config, creates_nat):
    rc, output, error, calls = run_setup(network=DEFAULT_NETWORK, config=config)
    assert rc == 0, error
    assert "already exists on default" in output
    creates = [call for call in calls if " create " in call]
    if creates_nat:
        assert len(creates) == 1 and creates[0].startswith(f"compute routers nats create {NAT} ")
    else:
        assert not creates
        assert "already covers all subnet ranges" in output


@pytest.mark.parametrize("failure,expected_calls", [("router", 1), ("nat", 2)])
def test_a_failed_lookup_does_not_trigger_a_create(failure, expected_calls):
    rc, _, _, calls = run_setup(network=DEFAULT_NETWORK, fail_lookup=failure)
    assert rc == 7
    assert len(calls) == expected_calls
    assert all(" list " in call for call in calls)


@pytest.mark.parametrize("network,config,message", [
    (DEFAULT_NETWORK + "-other", "", "unexpected network"),
    (DEFAULT_NETWORK, f"{NAT}\tLIST_OF_SUBNETWORKS\tAUTO_ONLY", "unexpected configuration"),
])
def test_conflicting_configuration_is_not_modified(network, config, message):
    rc, _, error, calls = run_setup(network=network, config=config)
    assert rc == 1
    assert message in error
    assert all(" list " in call for call in calls)


def test_unknown_option_cannot_apply_changes():
    rc, _, error, calls = run_setup("--dry-rnu")
    assert rc == 2
    assert "Usage" in error
    assert not calls
