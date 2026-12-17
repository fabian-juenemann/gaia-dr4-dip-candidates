#!/bin/bash
# Bootstrap one committed job, publish its result, and request VM deletion.
set -Eeuo pipefail
export DEBIAN_FRONTEND=noninteractive
export WORK_OUT=/work/out
export REBUILD_DATA_ROOT=/work/D REBUILD_LEGACY_ROOT=/work/legacy REBUILD_OUTPUT_ROOT="$WORK_OUT"
export CLOUDSDK_CORE_DISABLE_PROMPTS=1
export CLOUDSDK_STORAGE_PARALLEL_COMPOSITE_UPLOAD_ENABLED=False

project=$(curl -fsS --noproxy "*" --connect-timeout 3 --max-time 10 -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/project/project-id 2>/dev/null || echo "${GAIA_GCP_PROJECT:-your-gcp-project}")
metadata=http://metadata.google.internal/computeMetadata/v1
log=/work/job.log
job=
out=
sha=
run_class=
stamp=
progress=
verified_code_dir=
exec 3>&1 4>&2

meta() {
    curl --fail --silent --show-error --noproxy '*' --connect-timeout 3 --max-time 10 \
        --retry 2 -H 'Metadata-Flavor: Google' "$metadata/$1"
}

verify_code() {
    # This interpreter and verifier come from the startup script, not from the unverified archive.
    python3 -IB - "$1" "$2" "$3" <<'PY_VERIFY_COMMIT'
import hashlib
from pathlib import Path
import re
import sys
import tarfile

archive, root, expected = sys.argv[1:]
if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", expected):
    raise SystemExit("Invalid job Git commit")
git_hash = hashlib.sha1 if len(expected) == 40 else hashlib.sha256


def object_id(kind, body):
    return git_hash(kind + b" " + str(len(body)).encode() + b"\0" + body).digest()


root = Path(root)
if any(root.iterdir()):
    raise SystemExit("The code extraction directory is not empty")
seen = set()
link_record = "research/link_changes_owner_ack.json"
link_proof_path = "cloud/.link-approval-proof.json"
link_proof = None
release_proof_path = ".work-release-proof.json"
release_proof = None
review_proof_path = ".work-git-review-proof.json"
review_proof = None
with tarfile.open(archive, "r:gz") as source:
    for entry in source:
        pieces = entry.name.split("/")
        if (not entry.isfile() or entry.mode not in (0o644, 0o755)
                or entry.name in seen or any(p in {"", ".", "..", ".git", "auth.json",
                    "access_tokens.db", "credentials.json"} or p.startswith((".gcloud", ".env",
                    ".credentials", ".gcs-worker-key")) for p in pieces)):
            raise SystemExit("Unsafe code archive member")
        seen.add(entry.name)
        if entry.name == link_proof_path:
            if entry.mode != 0o644:
                raise SystemExit("Unsafe link approval proof member")
            link_proof = source.extractfile(entry).read()
            continue
        if entry.name == release_proof_path:
            if entry.mode != 0o644:
                raise SystemExit("Unsafe release proof member")
            release_proof = source.extractfile(entry).read()
            continue
        if entry.name == review_proof_path:
            if entry.mode != 0o644:
                raise SystemExit("Unsafe review coverage proof member")
            review_proof = source.extractfile(entry).read()
            continue
        source.extract(entry, path=root, filter="data")
        (root / entry.name).chmod(entry.mode)

commit_path = root / ".work-git-commit"
if not commit_path.is_file():
    raise SystemExit("Missing Git commit proof in code archive")
commit = commit_path.read_bytes()
commit_path.unlink()
parent_path = root / ".work-git-parent"
parent = parent_path.read_bytes() if parent_path.is_file() else None
if parent is not None:
    parent_path.unlink()
    parents = [line[7:] for line in commit.partition(b"\n\n")[0].splitlines() if line.startswith(b"parent ")]
    if parents != [object_id(b"commit", parent).hex().encode()]:
        raise SystemExit("Parent proof does not match the launched commit")
actual = object_id(b"commit", commit).hex()


def tree_id(folder):
    entries = []
    for path in folder.iterdir():
        name = path.name.encode("utf-8")
        if path.is_dir():
            entries.append((name + b"/", b"40000 " + name, tree_id(path)))
        else:
            mode = b"100755 " if path.stat().st_mode & 0o100 else b"100644 "
            entries.append((name, mode + name, object_id(b"blob", path.read_bytes())))
    return object_id(b"tree", b"".join(entry + b"\0" + oid for _, entry, oid in sorted(entries)))


if actual != expected or commit.split(b"\n", 1)[0] != b"tree " + tree_id(root).hex().encode():
    raise SystemExit("Extracted code does not match the launched Git commit")
if link_proof is not None:
    if link_record not in seen:
        raise SystemExit("Link approval proof has no committed record")
    # This launcher metadata is not a Git blob. The link gate verifies it before use.
    path = root / link_proof_path
    path.parent.mkdir(exist_ok=True)
    path.write_bytes(link_proof)
commit_path.write_bytes(commit)
if release_proof is not None:
    (root / release_proof_path).write_bytes(release_proof)
if parent is not None:
    # Preserve the raw Git objects for the optional, independently verified egress binding.
    parent_path.write_bytes(parent)
if review_proof is not None:
    if parent is None:
        raise SystemExit("Review coverage proof requires a parent commit proof")
    (root / review_proof_path).write_bytes(review_proof)
print(actual)
PY_VERIFY_COMMIT
}

delete_instance() {
    local name zone token
    name=$(meta instance/name) || return 1
    zone=$(meta instance/zone) || return 1
    zone=${zone##*/}
    if timeout 30s gcloud compute instances delete "$name" --zone="$zone" \
        --project="$project" --quiet; then
        return 0
    fi
    token=$(meta instance/service-accounts/default/token | python3 -c \
        'import json, sys; print(json.load(sys.stdin)["access_token"])') || return 1
    [[ -n "$token" ]] || return 1
    printf 'Authorization: Bearer %s\n' "$token" | curl --fail --silent --show-error --noproxy '*' \
        --connect-timeout 5 --max-time 30 --request DELETE --header @- --output /dev/null \
        "https://compute.googleapis.com/compute/v1/projects/$project/zones/$zone/instances/$name"
}

finish() {
    local rc=$? failed=0 target wait_prefix published
    # TERM can reach the forked progress process before Bash resets its inherited EXIT trap.
    # Only the main shell can publish the final status or request deletion.
    (( BASH_SUBSHELL == 0 )) || return "$rc"
    trap - EXIT
    trap '' HUP INT TERM
    set +e
    if [[ -n "$progress" ]]; then kill "$progress" 2>/dev/null; fi
    # Retry metadata needed for publishing even if bootstrap failed partway through.
    [[ -n "$out" ]] || out=$(meta instance/attributes/job-out)
    [[ -n "$job" ]] || job=$(meta instance/attributes/job)
    [[ -n "$sha" ]] || sha=$(meta instance/attributes/job-sha)
    [[ -n "$run_class" ]] || run_class=$(meta instance/attributes/job-run-class 2>/dev/null || true)
    if [[ -n "$run_class" ]]; then export RUN_CLASS="$run_class"; fi
    [[ -n "$stamp" ]] || stamp=$(date -u +%Y%m%dT%H%M%S.%NZ)
    if [[ -n "$out" && -n "$job" && -n "$sha" && -n "$stamp" ]]; then
        target="${out%/}/$job-$stamp-${sha:0:8}"
        if [[ -n "$verified_code_dir" || -e "$WORK_OUT" || -L "$WORK_OUT" ]]; then
            local sealed_tree=
            if [[ -z "$verified_code_dir" ]]; then
                # Bootstrap has not run the producer. Never trust a pre-existing tree.
                if [[ -L "$WORK_OUT" || ! -d "$WORK_OUT" ]] ||
                    [[ -n "$(find "$WORK_OUT" -mindepth 1 -print -quit)" ]]; then
                    printf 'Refusing unverified bootstrap output tree.\n' >&2
                    failed=1
                fi
            elif ! sealed_tree=$(cd "$verified_code_dir" && /work/venv/bin/python -B -c \
                'from tools.backup_manifest import run_output_cli; run_output_cli()' seal "$WORK_OUT"); then
                failed=1
            elif [[ -n "$sealed_tree" ]]; then
                gcloud storage cp --recursive --ignore-symlinks "$sealed_tree" "$target/" \
                    --if-generation-match=0 --project="$project" || failed=1
            fi
        fi
        published=$rc
        if (( published == 0 && failed != 0 )); then published=1; fi
        printf '%s\n' "$published" | gcloud storage cp - "$target/exit_code.txt" \
            --if-generation-match=0 --project="$project" || failed=1
        printf 'Job/bootstrap exit code %s. Output and status transfer failure flag %s.\n' "$rc" "$failed"
        if [[ -f "$log" ]]; then
            gcloud storage cp - "$target/job.log" --if-generation-match=0 --project="$project" \
                < "$log" >&3 2>&4 || failed=1
        else
            printf 'Bootstrap failed before the local log could be opened (exit %s).\n' "$rc" |
                gcloud storage cp - "$target/job.log" --if-generation-match=0 --project="$project" || failed=1
        fi
        # A wait-enabled launcher polls this exact, attempt-scoped path, not old timestamped outputs.
        wait_prefix=$(meta instance/attributes/job-wait-prefix 2>/dev/null || true)
        if [[ -n "$wait_prefix" ]]; then
            (( published != 0 || failed == 0 )) || published=1
            printf '%s\n' "$published" | gcloud storage cp - "$wait_prefix/exit_code.txt" \
                --if-generation-match=0 --project="$project" >&3 2>&4 || failed=1
        fi
    else
        printf 'Cannot publish job results without job metadata.\n' >&4
        failed=1
    fi
    if ! delete_instance >&3 2>&4; then
        printf 'Self-deletion failed. The configured VM deadline remains in effect.\n' >&4
        failed=1
    fi
    if (( rc == 0 && failed != 0 )); then
        rc=1
    fi
    exit "$rc"
}

trap finish EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

stamp=$(date -u +%Y%m%dT%H%M%S.%NZ)
mkdir -p "$WORK_OUT" /work/code
exec >> "$log" 2>&1
unset RUN_SCRATCH_ROOT
scratch_base=$(realpath -e -- "${WORK_OUT%/*}")
for protected in "$REBUILD_DATA_ROOT" "$REBUILD_LEGACY_ROOT" "$REBUILD_OUTPUT_ROOT" "$WORK_OUT"; do
    protected=$(realpath -m -- "$protected")
    if [[ "$protected" == / || "$scratch_base/" == "$protected/"* ]]; then
        printf 'Unsafe worker scratch base.\n' >&2
        exit 2
    fi
done
RUN_SCRATCH_ROOT=$(mktemp -d -- "$scratch_base/private-work-run-XXXXXXXX")
[[ "$RUN_SCRATCH_ROOT" == "$(realpath -e -- "$RUN_SCRATCH_ROOT")" ]]
export RUN_SCRATCH_ROOT TMPDIR="$RUN_SCRATCH_ROOT" TMP="$RUN_SCRATCH_ROOT" TEMP="$RUN_SCRATCH_ROOT"
out=$(meta instance/attributes/job-out)
job=$(meta instance/attributes/job)
sha=$(meta instance/attributes/job-sha)
run_class=$(meta instance/attributes/job-run-class)
case "$run_class" in
    PROBE|RELEASE) ;;
    *)
        printf 'Invalid or missing job-run-class metadata: %s\n' "$run_class" >&2
        exit 2
        ;;
esac
export RUN_CLASS="$run_class"
# FP29 reply checkpoints use the same private attempt prefix as the exit report.
bucket_from_out="${out#gs://}"; bucket_from_out="${bucket_from_out%%/*}"
export HORIZONS_REPLY_CHECKPOINT_PREFIX="${out#gs://${bucket_from_out}/}/$job-$stamp-${sha:0:8}/checkpoints"
unset WORK_CODE_SHA
code=$(meta instance/attributes/job-code)
encoded=$(meta instance/attributes/job-command-b64)
command=$(printf '%s' "$encoded" | base64 --decode && printf '.')
command=${command%.}
printf 'Job %s at Git commit %s\n' "$job" "$sha"
# Every two minutes, copy the log to a new numbered object so a run that is stopped still shows progress.
(
    n=0
    while sleep 120; do
        n=$((n + 1))
        # Stream the growing log. A failed transfer must not stop later snapshots.
        gcloud storage cp - "${out%/}/$job-$stamp-${sha:0:8}/progress/$(printf '%04d' "$n").log" \
            --if-generation-match=0 --project="$project" < "$log" || true
    done
) </dev/null >/dev/null 2>&1 3>&- 4>&- &
progress=$!

# technical: retry apt on transient mirror 404/index races (ERRORS_OPEN 2026-12-16); changes no result.
apt_ok=0
for apt_i in 1 2 3 4 5 6; do
    if apt-get -o DPkg::Lock::Timeout=300 -o Acquire::Retries=3 update &&
       apt-get -o DPkg::Lock::Timeout=300 -o Acquire::Retries=3 install -y --fix-missing --no-install-recommends python3-venv; then
        apt_ok=1
        break
    fi
    echo "apt attempt $apt_i failed; clearing lists and retrying"
    rm -rf /var/lib/apt/lists/*
    sleep 15
done
if (( apt_ok == 0 )); then
    echo "apt retries exhausted; installing python3-venv with --no-install-recommends from main mirror only"
    python3 -c '
import re
from pathlib import Path
p = Path("/etc/apt/sources.list.d/ubuntu.sources")
if p.exists():
    kept = []
    for stanza in p.read_text().split("\n\n"):
        out_lines = []
        drop_stanza = False
        for ln in stanza.splitlines():
            m = re.match(r"^(\s*Suites:\s*)(.*)$", ln)
            if m:
                suites = [tok for tok in m.group(2).split() if tok != "noble-security"]
                if not suites:
                    drop_stanza = True
                    break
                out_lines.append(m.group(1) + " ".join(suites))
            else:
                out_lines.append(ln)
        if not drop_stanza and out_lines:
            kept.append("\n".join(out_lines))
    p.write_text("\n\n".join(kept) + "\n")
' || true
    rm -rf /var/lib/apt/lists/*
    apt-get -o DPkg::Lock::Timeout=300 update
    apt-get -o DPkg::Lock::Timeout=300 install -y --no-install-recommends python3-venv
fi
python3 -m venv /work/venv
code_archive=$RUN_SCRATCH_ROOT/code-archive.tar.gz
gcloud storage cat "$code" --project="$project" > "$code_archive"
WORK_CODE_SHA=$(verify_code "$code_archive" /work/code "$sha")
verified_code_dir=/work/code
readonly WORK_CODE_SHA
export WORK_CODE_SHA
rm -f -- "$code_archive"
requirements=requirements-cloud.txt
if [[ $(meta instance/attributes/job-runtime 2>/dev/null || true) == detector ]]; then
    requirements=requirements-detector.txt
fi
/work/venv/bin/python -m pip install --requirement "/work/code/$requirements"
export PATH="/work/venv/bin:$PATH"
cd /work/code
# Count boot and bootstrap against the worker cutoff, preserving time for finish().
GAIA_SPOT_SHARD=$(meta instance/attributes/job-spot-shard 2>/dev/null || true)
export GAIA_SPOT_SHARD
job_cutoff=$(meta instance/attributes/job-timeout-s)
[[ "$job_cutoff" =~ ^[1-9][0-9]*$ ]]
read -r uptime _ < /proc/uptime
boot_seconds=${uptime%%.*}
[[ "$boot_seconds" =~ ^[0-9]+$ ]]
# Round elapsed time up to avoid consuming the last fractional second of the save margin.
job_timeout=$(( job_cutoff - boot_seconds - 1 ))
if (( job_timeout <= 0 )); then
    printf 'Bootstrap exhausted the worker time budget.\n'
    exit 124
fi
export GAIA_VM_WORKER=1
if [[ "$RUN_CLASS" == RELEASE ]]; then
    /work/venv/bin/python -B -m tools.run_class check-release
fi
timeout --signal=TERM --kill-after=120 "$job_timeout" bash -c 'readonly WORK_CODE_SHA; eval "$1"' job "$command"
