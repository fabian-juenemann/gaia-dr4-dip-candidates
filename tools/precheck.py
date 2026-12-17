"""Pre-handover check for builders: changed imports, full collect, isolated changed tests."""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.precheck import main
    raise SystemExit(main())

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
import time

# technical: matches /work/suite.sh per-box cap of 4 workers so cores stay free;
# only bounds subprocess parallelism and cannot change check verdicts or any scientific result.
MAX_WORKERS = 4
COLLECTED_RE = re.compile(r"(\d+)\s+tests?\s+collected\b")
ERRORS_RE = re.compile(r"(\d+)\s+errors?\b")
INTERRUPTED_RE = re.compile(r"Interrupted:\s+(\d+)\s+errors?\s+during\s+collection\b")
SUMMARY_LINE_RE = re.compile(r"\bin\s+\d+(?:\.\d+)?s(?:\s+\([^)]+\))?$")
GIT_ENV_STRIP = ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR")


@dataclass(frozen=True)
class PrecheckSummary:
    status: str
    imports_failed: int
    collect_errors: int
    collected: int
    files_failed: int
    files_run: int
    wall_s: float
    base: str
    head: str

    def result_line(self) -> str:
        return (
            f"PRECHECK_RESULT status={self.status} imports_failed={self.imports_failed} "
            f"collect_errors={self.collect_errors} files_failed={self.files_failed} "
            f"files_run={self.files_run} wall_s={self.wall_s:.2f} base={self.base} head={self.head}"
        )


def _safe_token(value: str, fallback: str) -> str:
    return re.sub(r"\s+", "_", value.strip()) or fallback


def _run_git(repo: Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    env = {k: v for k, v in os.environ.items() if k not in GIT_ENV_STRIP}
    try:
        return subprocess.run(
            ["git", "--no-replace-objects", "-C", str(repo), *args],
            capture_output=True, check=False, env=env,
        )
    except OSError as exc:
        return subprocess.CompletedProcess(["git", *args], 127, b"", str(exc).encode("utf-8"))


def _resolve_commit(root: Path, ref: str) -> str | None:
    cleaned = ref.strip()
    if not cleaned or cleaned.startswith("-") or any(c.isspace() for c in cleaned):
        return None
    res = _run_git(root, "rev-parse", "--verify", "--quiet", f"{cleaned}^{{commit}}")
    return res.stdout.decode("ascii").strip() if res.returncode == 0 else None


def _child_env(repo_root: Path) -> dict[str, str]:
    env = os.environ.copy()
    env.pop("PYTHONSAFEPATH", None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{repo_root}{os.pathsep}{existing}" if existing else str(repo_root)
    return env


def classify_changed_py(rel_paths: list[str]) -> tuple[list[tuple[str, str]], list[str]]:
    """Split changed .py paths into (import_targets, isolated_test_files)."""
    imports, tests = [], []
    for rel in sorted(set(rel_paths)):
        posix = PurePosixPath(rel)
        if posix.suffix != ".py":
            continue
        if posix.parts and posix.parts[0] == "tests":
            if posix.name.startswith("test_") or posix.name.endswith("_test.py"):
                tests.append(rel)
            continue
        parts = list(posix.with_suffix("").parts)
        if parts and parts[-1] == "__init__":
            parts.pop()
        imports.append((rel, ".".join(parts) if parts and all(p.isidentifier() for p in parts) else ""))
    return imports, tests


def parse_collect_output(stdout: str, returncode: int) -> tuple[int, int]:
    """Parse (collected_count, error_count) from pytest --collect-only -q output; fail closed."""
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    summary = next((line for line in reversed(lines) if SUMMARY_LINE_RE.search(line)), lines[-1] if lines else "")
    col_m, err_m = COLLECTED_RE.search(summary), ERRORS_RE.search(summary)
    collected, errors = (int(col_m.group(1)) if col_m else 0), (int(err_m.group(1)) if err_m else 0)
    if errors == 0 and (int_m := INTERRUPTED_RE.search(stdout)):
        errors = int(int_m.group(1))
    if (returncode != 0 or collected == 0) and errors == 0:
        errors = 1
    return collected, errors


def _run_py(cmd: list[str], cwd: Path, env: dict[str, str]) -> tuple[int, str, str]:
    try:
        proc = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, check=False)
        return proc.returncode, proc.stdout, proc.stderr
    except OSError as exc:
        return 127, "", str(exc)


def _check_import(python: str, root: Path, env: dict[str, str], target: tuple[str, str]) -> tuple[str, str, str]:
    rel, mod = target
    if not mod:
        return rel, mod, f"Invalid Python module path: {rel}"
    rc, out, err = _run_py([python, "-B", "-c", f"import {mod}"], root, env)
    return rel, mod, "" if rc == 0 else ((err or out).strip() or f"exit code {rc}")


def run_precheck(
    base: str, *, repo: Path = Path("."), head: str = "HEAD",
    python: str = sys.executable, workers: int = MAX_WORKERS,
) -> PrecheckSummary:
    """Run changed-module imports, full pytest collection, and isolated changed test files."""
    start = time.monotonic()

    def fail_early(msg: str, base_tok: str, head_tok: str) -> PrecheckSummary:
        print(f"ERROR: {msg}", file=sys.stderr)
        return PrecheckSummary("FAIL", 0, 0, 0, 0, 0, time.monotonic() - start, base_tok, head_tok)

    if not 1 <= workers <= MAX_WORKERS:
        return fail_early(f"workers must be 1..{MAX_WORKERS}, got {workers}",
                          _safe_token(base, "MISSING"), _safe_token(head, "UNKNOWN"))
    top = _run_git(repo, "rev-parse", "--show-toplevel")
    if top.returncode != 0:
        err = top.stderr.decode("utf-8", errors="replace").strip() or "not a git repository"
        return fail_early(f"git rev-parse failed: {err}", _safe_token(base, "MISSING"), "UNKNOWN")
    root = Path(top.stdout.decode("utf-8", errors="surrogateescape").strip())
    if (head_sha := _resolve_commit(root, head)) is None:
        return fail_early(f"invalid head ref: {head!r}", _safe_token(base, "MISSING"), "UNKNOWN")
    if (base_sha := _resolve_commit(root, base)) is None:
        return fail_early(f"missing or invalid base SHA: {base!r}", _safe_token(base, "MISSING"), head_sha)
    diff_res = _run_git(root, "diff", "--name-only", "--diff-filter=d", "-z", f"{base_sha}..{head_sha}")
    if diff_res.returncode != 0:
        err = diff_res.stderr.decode("utf-8", errors="replace").strip() or f"rc={diff_res.returncode}"
        return fail_early(f"git diff failed: {err}", base_sha, head_sha)

    changed = [p for p in diff_res.stdout.decode("utf-8", errors="surrogateescape").split("\0") if p]
    import_targets, test_files = classify_changed_py(changed)
    env = _child_env(root)

    t1, imports_failed = time.monotonic(), 0
    if import_targets:
        with ThreadPoolExecutor(max_workers=min(workers, len(import_targets))) as pool:
            for rel, mod, detail in pool.map(lambda t: _check_import(python, root, env, t), import_targets):
                if detail:
                    imports_failed += 1
                    print(f"IMPORT FAIL {mod or rel} ({rel}):\n{detail}")
    print(f"STEP 1 imports: checked={len(import_targets)} failed={imports_failed} wall_s={time.monotonic() - t1:.2f}")

    t2 = time.monotonic()
    if not (root / "tests").is_dir():
        collected, collect_errors = 0, 1
        print(f"COLLECT FAIL: tests directory missing at {root / 'tests'}")
    else:
        col_rc, col_out, col_err = _run_py(
            [python, "-B", "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", "tests"], root, env,
        )
        collected, collect_errors = parse_collect_output(col_out, col_rc)
        if collect_errors > 0:
            print(f"COLLECT FAIL (rc={col_rc}):\n{(col_out + chr(10) + col_err).strip()}")
    print(f"STEP 2 collect: collected={collected} errors={collect_errors} wall_s={time.monotonic() - t2:.2f}")

    t3, files_run, files_failed = time.monotonic(), len(test_files), 0
    if test_files:
        cmd_for = lambda rel: [python, "-B", "-m", "pytest", "-q", "-p", "no:cacheprovider", rel]
        with ThreadPoolExecutor(max_workers=min(workers, len(test_files))) as pool:
            for rel, rc, out, err in pool.map(lambda r: (r, *_run_py(cmd_for(r), root, env)), test_files):
                if rc != 0:
                    files_failed += 1
                    print(f"TEST FAIL {rel} (rc={rc}):\n{(out + chr(10) + err).strip()}")
    print(f"STEP 3 isolated tests: run={files_run} failed={files_failed} wall_s={time.monotonic() - t3:.2f}")

    status = "PASS" if (imports_failed == 0 and collect_errors == 0 and files_failed == 0) else "FAIL"
    return PrecheckSummary(
        status, imports_failed, collect_errors, collected,
        files_failed, files_run, time.monotonic() - start, base_sha, head_sha,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", nargs="?", default="", help="Base commit SHA to diff against HEAD.")
    parser.add_argument("--repo", type=Path, default=Path("."), help="Repository path (default: cwd).")
    parser.add_argument("--head", default="HEAD", help="Head commit ref (default: HEAD).")
    parser.add_argument("--python", default=sys.executable, help="Python executable for child processes.")
    parser.add_argument("--workers", type=int, default=MAX_WORKERS, help=f"Parallel workers (1..{MAX_WORKERS}).")
    args = parser.parse_args(argv)
    summary = run_precheck(args.base, repo=args.repo, head=args.head, python=args.python, workers=args.workers)
    print(summary.result_line())
    return 0 if summary.status == "PASS" else 1
