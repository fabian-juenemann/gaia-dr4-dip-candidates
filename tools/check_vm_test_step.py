"""Reproduce cloud/rebuild.sh step tests on a Git-free archive under /work/tmp."""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.check_vm_test_step import main
    raise SystemExit(main())

import argparse
from contextlib import contextmanager, nullcontext
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time
from uuid import uuid4

REPO = Path(__file__).resolve().parents[1]
# technical: operational box cap from /work/suite.sh (owner 2026-12-08) limiting pytest -n workers to 4 so cores stay free; cannot change test outcomes or any scientific result.
MAX_XDIST_WORKERS = 4
# technical: matches /work/suite.sh:23 polling interval while waiting for a free box slot; only paces lock polling and cannot change test outcomes or any scientific result.
SUITE_SLOT_POLL_SECONDS = 15
# technical: grace wait after forwarding SIGTERM to the child process group before SIGKILL during shutdown; only affects cleanup timing on termination and cannot change test outcomes or any scientific result.
TERM_GRACE_SECONDS = 5
SUMMARY_RE = re.compile(r"(\d+)\s+(passed|failed|skipped|errors?|xfailed|xpassed|warnings?)\b")
HOST_VARS = ("HOME", "USER", "LANG", "LC_ALL", "LC_COLLATE", "LC_CTYPE", "LC_MESSAGES",
             "LC_MONETARY", "LC_NUMERIC", "LC_TIME", "TZ", "VIRTUAL_ENV",
             "PYTHONDONTWRITEBYTECODE", "PYTHONHASHSEED")


def parse_test_step(rebuild_sh: Path) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Extract the exact allowlist and pytest command from cloud/rebuild.sh step tests."""
    text = rebuild_sh.read_text(encoding="utf-8")
    if "\nstep tests\n" not in text:
        raise ValueError(f"step tests block not found in {rebuild_sh}")
    block = text.split("\nstep tests\n", 1)[1].split("\ndone_if_last\n", 1)[0]
    if "env -i " not in block or "unset " in block:
        raise ValueError("step tests must use env -i allowlist without unset")
    allow_m = re.search(r"for\s+var\s+in\s+([^;]+);\s*do", block)
    cmd_m = re.search(r'env\s+-i\s+"\$\{test_env\[@\]\}"\s+(.+?)\s*>\s*"\$RUN_SCRATCH_ROOT/pytest\.txt"', block)
    if allow_m is None or cmd_m is None:
        raise ValueError("Could not parse allowlist or pytest command from step tests")
    allowlist, raw_cmd = tuple(allow_m.group(1).split()), tuple(shlex.split(cmd_m.group(1)))
    if len(raw_cmd) >= 6 and raw_cmd[4] == "-n":
        pytest_cmd = raw_cmd[:4] + raw_cmd[6:]
    else:
        pytest_cmd = raw_cmd
    if pytest_cmd[:4] != ("python", "-B", "-m", "pytest") or pytest_cmd[-1] != "tests":
        raise ValueError(f"Unexpected step tests command: {pytest_cmd!r}")
    return allowlist, pytest_cmd


def export_git_archive(repo: Path, rev: str, dest: Path) -> str:
    """Export a committed tree with git archive into dest with no .git in any ancestor."""
    commit = subprocess.check_output(
        ["git", "--no-replace-objects", "-C", str(repo), "rev-parse", "--verify", f"{rev}^{{commit}}"],
        text=True,
    ).strip()
    dest.mkdir(parents=True, exist_ok=False)
    for ancestor in (dest.resolve(), *dest.resolve().parents):
        if os.path.lexists(ancestor / ".git"):
            raise ValueError(f"Archive destination must not sit inside a Git repository: {ancestor}")
    archive = subprocess.Popen(
        ["git", "--no-replace-objects", "-C", str(repo), "archive", "--format=tar", commit],
        stdout=subprocess.PIPE,
    )
    try:
        extract = subprocess.run(["tar", "-x", "-C", str(dest)], stdin=archive.stdout, check=False)
    finally:
        if archive.stdout is not None:
            archive.stdout.close()
        archive_rc = archive.wait()
    if archive_rc != 0 or extract.returncode != 0 or os.path.lexists(dest / ".git"):
        raise RuntimeError(f"git archive/tar failed (archive={archive_rc}, tar={extract.returncode})")
    # Mirror cloud/launch.py:write_code_archive + cloud/startup.sh:120 so the Git-free archive matches the VM layout.
    commit_raw = subprocess.check_output(
        ["git", "--no-replace-objects", "-C", str(repo), "cat-file", "commit", commit],
    )
    (dest / ".work-git-commit").write_bytes(commit_raw)
    return commit


def build_vm_outer_env(base_env, *, python_bin_dir, scratch_root, out_dir, code_sha, pycache_dir):
    """Construct VM-like outer env before step tests strips it with env -i."""
    env = {k: base_env[k] for k in HOST_VARS if k in base_env}
    env.update(
        PATH=f"{python_bin_dir}{os.pathsep}{base_env.get('PATH', '/usr/bin:/bin')}",
        PYTHONPYCACHEPREFIX=str(pycache_dir), RUN_CLASS="PROBE", GAIA_VM_WORKER="1",
        WORK_CODE_SHA=code_sha, RUN_SCRATCH_ROOT=str(scratch_root),
        TMPDIR=str(scratch_root), TMP=str(scratch_root), TEMP=str(scratch_root),
        WORK_OUT=str(out_dir),
        REBUILD_BUCKET_SOURCE="gs://your-gcs-bucket/v1_release/esa_full_staging",
    )
    return env


def build_step_shell(allowlist, pytest_cmd, *, workers=0, targets=()):
    """Build the exact bash snippet from cloud/rebuild.sh step tests."""
    if not 0 <= workers <= MAX_XDIST_WORKERS:
        raise ValueError(f"workers must be between 0 and {MAX_XDIST_WORKERS}, got {workers}")
    cmd = [*pytest_cmd[:-1], *(["-n", str(workers)] if workers else []), *(targets or (pytest_cmd[-1],))]
    return (
        "set -Eeuo pipefail\nreadonly WORK_CODE_SHA\ntest_env=()\n"
        f"for var in {' '.join(allowlist)}; do\n"
        '    if [[ -v "$var" ]]; then test_env+=("$var=${!var}"); fi\n'
        "done\n"
        f'exec env -i "${{test_env[@]}}" {shlex.join(cmd)} > "$RUN_SCRATCH_ROOT/pytest.txt" 2>&1\n'
    )


def parse_pytest_counts(output: str) -> dict[str, object]:
    """Parse counts and failed node IDs from pytest -q output."""
    counts = dict.fromkeys(("passed", "failed", "errors", "skipped", "xfailed", "xpassed", "warnings"), 0)
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    summary_line = lines[-1] if lines else ""
    for num, label in SUMMARY_RE.findall(summary_line):
        key = "errors" if label.startswith("error") else ("warnings" if label.startswith("warning") else label)
        counts[key] = int(num)
    failed = [line[len("FAILED "):].split(" - ", 1)[0].strip() for line in lines if line.startswith("FAILED ")]
    return {"counts": counts, "failed_tests": failed, "summary_line": summary_line}


@contextmanager
def acquire_suite_slot(lock_dir: Path = Path("/work")):
    """Respect /work/suite.sh slot locks when running full suites on the shared box."""
    if not (lock_dir / ".suite_slot_1.lock").exists():
        yield None
        return
    slots = max(1, ((os.cpu_count() or MAX_XDIST_WORKERS) - MAX_XDIST_WORKERS) // MAX_XDIST_WORKERS)
    while True:
        for slot in range(1, slots + 1):
            lock_path = lock_dir / f".suite_slot_{slot}.lock"
            if not lock_path.exists():
                continue
            handle = lock_path.open("a+")
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                handle.close()
                continue
            try:
                yield slot
                return
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                handle.close()
        time.sleep(SUITE_SLOT_POLL_SECONDS)


@contextmanager
def _sigterm_to_system_exit():
    """Raise SystemExit on SIGTERM so finally blocks clean up run_dir and slot locks."""
    if not hasattr(signal, "SIGTERM") or threading.current_thread() is not threading.main_thread():
        yield
        return

    def _handle_sigterm(signum, _frame):
        # POSIX shell convention: 128 + signal number (SIGTERM=15 -> 143).
        raise SystemExit(128 + signum)

    previous = signal.signal(signal.SIGTERM, _handle_sigterm)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def _terminate_process_group(proc: subprocess.Popen[str]) -> None:
    """Terminate the child pytest session and any xdist workers before removing run_dir."""
    pgid = proc.pid
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    if proc.poll() is None:
        try:
            proc.wait(timeout=TERM_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            pass
    try:
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    if proc.poll() is None:
        proc.wait()
    for stream in (proc.stdout, proc.stderr):
        if stream is not None:
            stream.close()


def run_check(
    repo: Path = REPO, *, rev: str = "HEAD", work_root: Path = Path("/work/tmp"),
    workers: int = 0, targets: tuple[str, ...] = (), keep: bool = False,
    log_out: Path | None = None, use_slot_lock: bool = True,
) -> dict[str, object]:
    """Archive rev into a fresh Git-free dir under work_root and run rebuild.sh step tests."""
    bash = shutil.which("bash")
    if not bash:
        raise RuntimeError("bash not found on PATH")
    with _sigterm_to_system_exit():
        work_root.mkdir(parents=True, exist_ok=True)
        run_dir = work_root / f"vm-test-step-{uuid4().hex}"
        run_dir.mkdir(mode=0o700, exist_ok=False)
        code_dir, scratch_root, out_dir, pycache_dir = (
            run_dir / name for name in ("code", "private-work-run", "out", "pycache")
        )
        log_written = False
        try:
            for d in (scratch_root, out_dir, pycache_dir):
                d.mkdir(mode=0o700)
            commit = export_git_archive(repo, rev, code_dir)
            allowlist, pytest_cmd = parse_test_step(code_dir / "cloud" / "rebuild.sh")
            outer_env = build_vm_outer_env(
                dict(os.environ), python_bin_dir=Path(sys.executable).parent,
                scratch_root=scratch_root, out_dir=out_dir, code_sha=commit, pycache_dir=pycache_dir,
            )
            shell_script = build_step_shell(allowlist, pytest_cmd, workers=workers, targets=targets)
            started = time.monotonic()
            with acquire_suite_slot() if use_slot_lock else nullcontext():
                proc = subprocess.Popen(
                    [bash, "--noprofile", "--norc", "-c", shell_script],
                    cwd=str(code_dir), env=outer_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    text=True, start_new_session=True,
                )
                try:
                    _stdout, stderr = proc.communicate()
                except BaseException:
                    _terminate_process_group(proc)
                    raise
            elapsed_s = round(time.monotonic() - started, 2)
            pytest_log = scratch_root / "pytest.txt"
            output = pytest_log.read_text(encoding="utf-8", errors="replace") if pytest_log.exists() else stderr
            if log_out is not None:
                log_out.parent.mkdir(parents=True, exist_ok=True)
                log_out.write_text(output, encoding="utf-8")
                log_written = True
            return {
                "commit": commit, "returncode": proc.returncode, "elapsed_s": elapsed_s,
                "allowlist": list(allowlist), "workers": workers,
                "targets": list(targets) if targets else [pytest_cmd[-1]],
                "run_dir": str(run_dir) if keep else None, "log_out": str(log_out) if log_out else None,
                **parse_pytest_counts(output),
            }
        finally:
            pytest_log = scratch_root / "pytest.txt"
            if log_out is not None and not log_written and pytest_log.exists():
                log_out.parent.mkdir(parents=True, exist_ok=True)
                log_out.write_text(pytest_log.read_text(encoding="utf-8", errors="replace"), encoding="utf-8")
            if not keep:
                shutil.rmtree(run_dir, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=REPO)
    parser.add_argument("--rev", default="HEAD")
    parser.add_argument("--work-root", type=Path, default=Path("/work/tmp"))
    parser.add_argument("--workers", type=int, default=0, help="xdist workers (0=exact serial, max 4)")
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--log-out", type=Path, default=None)
    parser.add_argument("--no-slot-lock", action="store_true")
    parser.add_argument("targets", nargs="*")
    args = parser.parse_args(argv)
    result = run_check(
        args.repo, rev=args.rev, work_root=args.work_root, workers=args.workers,
        targets=tuple(args.targets), keep=args.keep, log_out=args.log_out,
        use_slot_lock=not args.no_slot_lock,
    )
    print(json.dumps(result, indent=2, sort_keys=True))
    return int(result["returncode"])
