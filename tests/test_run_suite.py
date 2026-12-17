"""Tests and repo-wide guards for tools/run_suite.sh and suite hygiene hooks in tests/conftest.py."""

import ast
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import time

import pytest


REPO = Path(__file__).resolve().parents[1]
RUNNER = REPO / "tools/run_suite.sh"
CONFTEST = REPO / "tests/conftest.py"
# technical: 1.02 s measured max startup of `python -B -m pytest --version` across 20 runs under parallel `/work/suite.sh` (-n 4, load 9.3-14.4, 2026-12-10; median 0.5254 s, max 1.0110 s); purely operational deadline baseline, cannot change any scientific result.
MEASURED_PYTEST_START_MAX_S = 1.02
# technical: 30 s per-test deadline for nested subprocess tests (>= 29x measured 1.0110 s max startup and 6x the >5 s heavy-load spike seen in e9pin2/pa6gbin, matching other passing-tree tests in this file); hitting it fails the test rather than skipping or altering any scientific result.
NESTED_SUBPROCESS_TEST_TIMEOUT_S = 30
# technical: 90 s wall-time limit for nested subprocess tests (3x NESTED_SUBPROCESS_TEST_TIMEOUT_S to cover xdist worker startup plus inner pytest under box load); hitting it fails the run as PARTIAL and cannot change any scientific result.
NESTED_SUBPROCESS_WALL_LIMIT_S = 90
RESULT_RE = re.compile(
    r"^SUITE_RESULT status=(FULL|PARTIAL) passed=(\d+) failed=(\d+) skipped=(\d+) "
    r"errors=(\d+) collected=(\d+) wall_s=(\d+\.\d+) base=([0-9a-f]+|unknown)$"
)


def _write_tree(tmp_path: Path, name: str, files: dict[str, str]) -> Path:
    tree = tmp_path / name
    tree.mkdir()
    for rel, body in files.items():
        (tree / rel).write_text(body, encoding="utf-8")
    return tree


def _parse_suite_result(stdout: str) -> dict:
    lines = [line for line in stdout.splitlines() if line.strip()]
    assert lines, f"Expected SUITE_RESULT line on stdout, got empty output: {stdout!r}"
    m = RESULT_RE.match(lines[-1])
    assert m, f"Final stdout line is not a valid SUITE_RESULT: {lines[-1]!r}\nfull stdout:\n{stdout}"
    return dict(
        status=m.group(1), passed=int(m.group(2)), failed=int(m.group(3)),
        skipped=int(m.group(4)), errors=int(m.group(5)), collected=int(m.group(6)),
        wall_s=float(m.group(7)), base=m.group(8),
    )


def _run_runner(tmp_path: Path, tree: Path, *extra_args: str) -> tuple[subprocess.CompletedProcess, Path]:
    lock_dir, tmp_root = tmp_path / "locks", tmp_path / "suite_tmp"
    lock_dir.mkdir(exist_ok=True)
    tmp_root.mkdir(exist_ok=True)
    cmd = ["bash", str(RUNNER), "--lock-dir", str(lock_dir), "--tmp-root", str(tmp_root), *extra_args, str(tree)]
    return subprocess.run(cmd, cwd=REPO, capture_output=True, text=True, check=False), tmp_root


@pytest.mark.parametrize("workers", ["0", "2"])
def test_run_suite_passing_tree_removes_basetemp_and_keeps_pycache_out(tmp_path, workers):
    tree = _write_tree(tmp_path, f"pass_w{workers}", {
        "helper_mod.py": "VALUE = 2\n",
        "test_ok.py": (
            "import pathlib, sys, pytest\n"
            "sys.path.insert(0, str(pathlib.Path(__file__).parent))\n"
            "import helper_mod\n"
            "def test_a(): assert 1 + 1 == helper_mod.VALUE\n"
            "def test_b(): assert True\n"
            "@pytest.mark.skip(reason='declared skip')\n"
            "def test_c(): assert False\n"
        ),
    })
    proc, tmp_root = _run_runner(tmp_path, tree, "--workers", workers, "--test-timeout", "30", "--wall-limit", "60")
    res = _parse_suite_result(proc.stdout)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert res["status"] == "FULL"
    assert (res["passed"], res["failed"], res["skipped"], res["errors"], res["collected"]) == (2, 0, 1, 0, 3)
    assert list(tmp_root.glob("suite_*")) == []
    assert list(tree.rglob("__pycache__")) == [] and list(tree.rglob("*.pyc")) == []


def test_run_suite_failing_tree_keeps_basetemp_and_exits_nonzero(tmp_path):
    tree = _write_tree(tmp_path, "fail", {"test_fail.py": "def test_pass(): assert True\ndef test_fail(): assert 1 == 2\n"})
    proc, tmp_root = _run_runner(tmp_path, tree, "--workers", "0", "--test-timeout", "30", "--wall-limit", "60")
    res = _parse_suite_result(proc.stdout)
    assert proc.returncode != 0 and res["status"] == "FULL"
    assert (res["passed"], res["failed"], res["skipped"], res["errors"], res["collected"]) == (1, 1, 0, 0, 2)
    assert len(list(tmp_root.glob("suite_*"))) == 1


@pytest.mark.parametrize("workers", ["0", "2"])
def test_run_suite_per_test_timeout_fails_with_reason_never_skips(tmp_path, workers):
    tree = _write_tree(tmp_path, f"timeout_w{workers}", {
        "test_timeout.py": (
            "import time\n"
            "def test_fast(): assert True\n"
            "def test_hang():\n"
            "    try:\n        time.sleep(10)\n    except Exception:\n        pass\n"
        ),
    })
    # technical: 60 s wall-limit (2x 30 s floor) covers xdist startup and intentional 1 s per-test timeout under load; hitting it fails the test as PARTIAL and cannot change any scientific result.
    proc, tmp_root = _run_runner(tmp_path, tree, "--workers", workers, "--test-timeout", "1", "--wall-limit", "60")
    res = _parse_suite_result(proc.stdout)
    assert proc.returncode != 0 and res["status"] == "FULL"
    assert (res["passed"], res["failed"], res["skipped"], res["errors"], res["collected"]) == (1, 1, 0, 0, 2)
    assert "Per-test timeout exceeded" in proc.stdout
    assert len(list(tmp_root.glob("suite_*"))) == 1


@pytest.mark.parametrize("workers", ["0", "2"])
def test_run_suite_collect_error_is_partial_and_nonzero(tmp_path, workers):
    tree = _write_tree(tmp_path, f"collect_err_w{workers}", {
        "test_ok.py": "def test_a(): assert True\ndef test_b(): assert True\n",
        "test_broken.py": "def broken(:\n",
    })
    proc, tmp_root = _run_runner(tmp_path, tree, "--workers", workers, "--test-timeout", "30", "--wall-limit", "60")
    res = _parse_suite_result(proc.stdout)
    assert proc.returncode != 0 and res["status"] == "PARTIAL" and res["errors"] >= 1
    assert res["collected"] != res["passed"] + res["failed"] + res["skipped"] + res["errors"]
    assert len(list(tmp_root.glob("suite_*"))) == 1


@pytest.mark.parametrize("workers", ["0", "2"])
def test_run_suite_wall_limit_interrupts_as_partial(tmp_path, workers):
    tree = _write_tree(tmp_path, f"wall_w{workers}", {
        "test_wall.py": "import time\ndef test_quick(): assert True\ndef test_slow(): time.sleep(20)\n",
    })
    t0 = time.monotonic()
    proc, tmp_root = _run_runner(tmp_path, tree, "--workers", workers, "--test-timeout", "0", "--wall-limit", "2")
    elapsed = time.monotonic() - t0
    res = _parse_suite_result(proc.stdout)
    assert proc.returncode != 0 and res["status"] == "PARTIAL"
    assert elapsed < 15.0, f"Wall limit took too long to terminate: {elapsed:.2f}s"
    assert len(list(tmp_root.glob("suite_*"))) == 1


def test_run_suite_sigterm_emits_partial_and_keeps_basetemp(tmp_path):
    tree = _write_tree(tmp_path, "sigterm", {"test_wait.py": "import time\ndef test_sleep(): time.sleep(20)\n"})
    lock_dir, tmp_root = tmp_path / "locks", tmp_path / "suite_tmp"
    lock_dir.mkdir()
    tmp_root.mkdir()
    # technical: 60 s wall-limit (2x 30 s floor) gives the SIGTERM test headroom to start under box load before termination; hitting it fails the test as PARTIAL and cannot change any scientific result.
    proc = subprocess.Popen(
        ["bash", str(RUNNER), "--lock-dir", str(lock_dir), "--tmp-root", str(tmp_root),
         "--workers", "0", "--test-timeout", "0", "--wall-limit", "60", str(tree)],
        cwd=REPO, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    deadline = time.monotonic() + float(NESTED_SUBPROCESS_TEST_TIMEOUT_S)
    while time.monotonic() < deadline and not list(tmp_root.glob("suite_*")):
        time.sleep(0.05)
    time.sleep(0.5)
    proc.send_signal(signal.SIGTERM)
    out, err = proc.communicate(timeout=NESTED_SUBPROCESS_TEST_TIMEOUT_S)
    res = _parse_suite_result(out)
    assert proc.returncode != 0, out + err
    assert res["status"] == "PARTIAL" and len(list(tmp_root.glob("suite_*"))) == 1


def test_run_suite_guards_against_clock_monkeypatch_module_importorskip_and_nested_pytest(tmp_path):
    """Regressions from full-suite run: monkeypatched time.monotonic, module importorskip, nested no-autoload pytest."""
    suite_tmp = tmp_path / "suite_tmp"
    tree = _write_tree(tmp_path, "regressions", {
        "test_mod_skip.py": "import pytest\npytest.importorskip('nonexistent_ci1_pkg')\ndef test_never(): pass\n",
        "test_compat.py": (
            "import os, pathlib, subprocess, sys, time\n"
            "def test_fake_monotonic(monkeypatch):\n"
            "    real_now = time.monotonic()\n"
            "    monkeypatch.setattr(time, 'monotonic', lambda: real_now + 999999.0)\n"
            "    time.sleep(0.3)\n"
            "def test_nested_no_autoload(tmp_path):\n"
            "    sub = tmp_path / 'test_sub.py'\n"
            "    sub.write_text('def test_inner(): assert True\\n', encoding='utf-8')\n"
            f"    summaries = list(pathlib.Path({str(suite_tmp)!r}).glob('suite_*/suite_summary.env'))\n"
            "    assert len(summaries) == 1, summaries\n"
            "    before = summaries[0].read_text(encoding='utf-8')\n"
            "    assert 'finished=0' in before, before\n"
            "    env = dict(os.environ, PYTEST_DISABLE_PLUGIN_AUTOLOAD='1')\n"
            "    r = subprocess.run([sys.executable, '-B', '-m', 'pytest', '-q', '-p', 'no:cacheprovider', '-p', 'tests.conftest', str(sub)],\n"
            "                       env=env, capture_output=True, text=True, check=False)\n"
            "    assert r.returncode == 0, r.stdout + r.stderr\n"
            "    assert summaries[0].read_text(encoding='utf-8') == before\n"
        ),
    })
    proc, tmp_root = _run_runner(
        tmp_path, tree, "--workers", "2",
        "--test-timeout", str(NESTED_SUBPROCESS_TEST_TIMEOUT_S),
        "--wall-limit", str(NESTED_SUBPROCESS_WALL_LIMIT_S),
    )
    res = _parse_suite_result(proc.stdout)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert res["status"] == "FULL"
    assert (res["passed"], res["failed"], res["skipped"], res["errors"], res["collected"]) == (2, 0, 0, 0, 2)
    assert list(tmp_root.glob("suite_*")) == []


def _has_technical_comment(line: str) -> bool:
    stripped = line.lstrip()
    return stripped[:1] == chr(35) and stripped[1:].lstrip().startswith("technical:")


def test_guard_run_suite_hygiene_defaults_and_fail_closed_args(tmp_path):
    """Repo-wide guard (FP5, FP13, Invariant 13): hygiene flags, technical comments, no em dashes, bad args rejected."""
    runner_text = RUNNER.read_text(encoding="utf-8")
    conftest_text = CONFTEST.read_text(encoding="utf-8")
    self_text = Path(__file__).read_text(encoding="utf-8")
    for label, text in (("tools/run_suite.sh", runner_text), ("tests/conftest.py", conftest_text), ("tests/test_run_suite.py", self_text)):
        assert "\u2014" not in text, f"Em dash U+2014 found in {label}"
    for required in ("PYTHONDONTWRITEBYTECODE=1", " -B ", "no:cacheprovider", "--basetemp", "flock -n", "SUITE_RESULT"):
        assert required in runner_text, f"Missing required hygiene token {required!r} in tools/run_suite.sh"
    lines = runner_text.splitlines()
    default_defs = [i for i, ln in enumerate(lines) if re.match(r"^(DEFAULT_\w+|KILL_AFTER_S|RESERVED_CORES|SLOT_POLL_S)=\d+", ln)]
    assert len(default_defs) >= 6
    for idx in default_defs:
        assert idx > 0 and _has_technical_comment(lines[idx - 1]), f"Missing technical comment above {lines[idx]}"
    c_lines = conftest_text.splitlines()
    poll_defs = [i for i, ln in enumerate(c_lines) if ln.startswith("_TIMEOUT_POLL_MAX_S =")]
    assert len(poll_defs) == 1 and _has_technical_comment(c_lines[poll_defs[0] - 1])
    tree = _write_tree(tmp_path, "bad_args", {"test_ok.py": "def test_ok(): assert True\n"})
    for bad_args in (("--test-timeout", "-1"), ("--wall-limit", "abc"), ("--workers", "5")):
        proc, _ = _run_runner(tmp_path, tree, *bad_args)
        assert proc.returncode != 0, f"Expected non-zero exit for {bad_args}"


KNOWN_PYTEST_PLUGIN_FLAGS = {
    "-n": "pytest-xdist",
    "--numprocesses": "pytest-xdist",
    "--dist": "pytest-xdist",
}


def _extract_run_suite_pytest_flags(runner_text: str) -> set[str]:
    flags: set[str] = set()
    in_cmd = False
    for line in runner_text.splitlines():
        s = line.strip()
        if s[:1] == chr(35):
            continue
        if s.startswith('CMD=("$PYTHON_BIN" -B -m pytest'):
            in_cmd = True
            inner = s.split("-m pytest", 1)[1].rstrip(")")
            for tok in shlex.split(inner):
                if tok.startswith("-"):
                    flags.add(tok.split("=", 1)[0])
        elif in_cmd and "CMD+=(" in s and "PYTEST_ARGS" not in s:
            inner = s.split("CMD+=(", 1)[1].rstrip(")")
            for tok in shlex.split(inner):
                if tok.startswith("-"):
                    flags.add(tok.split("=", 1)[0])
        elif in_cmd and "PYTEST_ARGS" in s:
            break
    return flags


def _parse_pinned_requirements(req_text: str) -> dict[str, str]:
    pinned: dict[str, str] = {}
    for raw in req_text.splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line or line.startswith("-"):
            continue
        m = re.match(r"^([A-Za-z0-9._-]+)==([^\s;]+)", line)
        if m:
            pinned[m.group(1).lower()] = m.group(2)
    return pinned


def _builtin_pytest_flags() -> set[str]:
    env = dict(os.environ, PYTEST_DISABLE_PLUGIN_AUTOLOAD="1")
    proc = subprocess.run(
        [sys.executable, "-B", "-m", "pytest", "--help"],
        env=env, capture_output=True, text=True, check=True,
    )
    return set(re.findall(r"(?<![A-Za-z0-9-])(--?[A-Za-z][A-Za-z0-9-]*)", proc.stdout))


def _check_flags_satisfiable(runner_text: str, req_text: str, builtin_flags: set[str]) -> list[str]:
    pinned = _parse_pinned_requirements(req_text)
    missing: list[str] = []
    if "pytest" not in pinned:
        missing.append("pytest not pinned")
    for flag in sorted(_extract_run_suite_pytest_flags(runner_text)):
        if flag in builtin_flags:
            continue
        dist = KNOWN_PYTEST_PLUGIN_FLAGS.get(flag)
        if dist is None:
            missing.append(f"unmapped pytest plugin flag {flag}")
        elif dist not in pinned:
            missing.append(f"flag {flag} requires {dist} pinned in VM test requirements")
    return missing


def test_guard_run_suite_pytest_plugin_flags_satisfiable_by_vm_requirements():
    """Repo-wide guard (probe R100): every pytest plugin flag in tools/run_suite.sh is pinned in VM requirements."""
    startup_text = (REPO / "cloud" / "startup.sh").read_text(encoding="utf-8")
    m = re.search(r"^requirements=([A-Za-z0-9._-]+)$", startup_text, re.MULTILINE)
    assert m is not None, "Could not find default requirements= in cloud/startup.sh"
    req_path = REPO / m.group(1)
    assert req_path.is_file(), f"VM requirements file missing: {req_path}"

    runner_text = RUNNER.read_text(encoding="utf-8")
    req_text = req_path.read_text(encoding="utf-8")
    builtin = _builtin_pytest_flags()
    assert "-n" in _extract_run_suite_pytest_flags(runner_text)
    assert "-n" not in builtin
    assert _check_flags_satisfiable(runner_text, req_text, builtin) == []

    # Negative self-checks: missing pytest-xdist or unknown plugin flag must fail closed.
    req_no_xdist = "\n".join(ln for ln in req_text.splitlines() if not ln.startswith("pytest-xdist"))
    assert _check_flags_satisfiable(runner_text, req_no_xdist, builtin) == [
        "flag -n requires pytest-xdist pinned in VM test requirements"
    ]
    bad_runner = runner_text.replace('CMD+=(-n "$WORKERS")', 'CMD+=(-n "$WORKERS" --timeout=10)')
    assert "unmapped pytest plugin flag --timeout" in _check_flags_satisfiable(bad_runner, req_text, builtin)


def _resolve_numeric_expr(node: ast.AST, consts: dict[str, float]) -> float | None:
    if isinstance(node, ast.Constant):
        if isinstance(node.value, (int, float)) and not isinstance(node.value, bool):
            return float(node.value)
        if isinstance(node.value, str):
            try:
                return float(node.value)
            except ValueError:
                return None
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        val = _resolve_numeric_expr(node.operand, consts)
        return -val if val is not None else None
    if isinstance(node, ast.Name) and node.id in consts:
        return consts[node.id]
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in ("str", "float", "int") and len(node.args) == 1:
        return _resolve_numeric_expr(node.args[0], consts)
    return None


def _module_numeric_consts(tree: ast.Module) -> dict[str, float]:
    consts: dict[str, float] = {}
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            val = _resolve_numeric_expr(stmt.value, consts)
            if val is not None:
                consts[stmt.targets[0].id] = val
    return consts


_INTENTIONAL_SUITE_FLAG_EXEMPTIONS: dict[tuple[str, str, str], float] = {
    ("tests/test_run_suite.py", "test_run_suite_per_test_timeout_fails_with_reason_never_skips", "--test-timeout"): 1.0,
    ("tests/test_run_suite.py", "test_run_suite_wall_limit_interrupts_as_partial", "--test-timeout"): 0.0,
    ("tests/test_run_suite.py", "test_run_suite_wall_limit_interrupts_as_partial", "--wall-limit"): 2.0,
    ("tests/test_run_suite.py", "test_run_suite_sigterm_emits_partial_and_keeps_basetemp", "--test-timeout"): 0.0,
}
_SUBPROC_SPAWN_ATTRS = ("Popen", "run", "check_output", "check_call", "call")
_SUBPROC_TIMEOUT_ATTRS = ("run", "check_output", "check_call")


def _collect_import_aliases(nodes) -> tuple[set[str], dict[str, str], set[str], set[str]]:
    sub_aliases, direct_sub, time_aliases, direct_mono = {"subprocess"}, {}, {"time"}, set()
    for node in nodes:
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "subprocess":
                    sub_aliases.add(alias.asname or alias.name)
                elif alias.name == "time":
                    time_aliases.add(alias.asname or alias.name)
        elif isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if node.module == "subprocess" and alias.name in _SUBPROC_SPAWN_ATTRS:
                    direct_sub[alias.asname or alias.name] = alias.name
                elif node.module == "time" and alias.name == "monotonic":
                    direct_mono.add(alias.asname or alias.name)
    return sub_aliases, direct_sub, time_aliases, direct_mono


def _subproc_call_kind(call: ast.Call, sub_aliases: set[str], direct_sub: dict[str, str]) -> str | None:
    func = call.func
    if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name) and func.value.id in sub_aliases:
        return func.attr if func.attr in _SUBPROC_SPAWN_ATTRS else None
    return direct_sub.get(func.id) if isinstance(func, ast.Name) else None


def _is_monotonic_call(node: ast.AST, time_aliases: set[str], direct_mono: set[str]) -> bool:
    if not isinstance(node, ast.Call) or node.args or node.keywords:
        return False
    func = node.func
    if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name):
        return func.value.id in time_aliases and func.attr == "monotonic"
    return isinstance(func, ast.Name) and func.id in direct_mono


def _check_suite_flag_seq(seq: list[ast.AST], lineno: int, rel: str, fn_name: str, consts: dict[str, float], offenders: list[str]) -> dict[str, float | None]:
    seen: dict[str, float | None] = {}
    floors = {"--test-timeout": float(NESTED_SUBPROCESS_TEST_TIMEOUT_S), "--wall-limit": float(2 * NESTED_SUBPROCESS_TEST_TIMEOUT_S)}
    for i, elem in enumerate(seq):
        if not (isinstance(elem, ast.Constant) and isinstance(elem.value, str)):
            continue
        flag, val = (elem.value, _resolve_numeric_expr(seq[i + 1], consts) if i + 1 < len(seq) else None) if elem.value in floors else (None, None)
        if flag is None:
            for cand in floors:
                if elem.value.startswith(f"{cand}="):
                    flag = cand
                    val = _resolve_numeric_expr(ast.Constant(elem.value.split("=", 1)[1]), consts)
                    break
        if flag is None:
            continue
        seen[flag] = val
        if _INTENTIONAL_SUITE_FLAG_EXEMPTIONS.get((rel, fn_name, flag)) == val and (rel, fn_name, flag) in _INTENTIONAL_SUITE_FLAG_EXEMPTIONS:
            continue
        if val is None or val < floors[flag]:
            offenders.append(f"{rel}:{lineno} ({fn_name}): {flag}={val!r} < {floors[flag]:g}")
    return seen


def _find_short_subprocess_deadlines(src: str, rel: str) -> list[str]:
    if not any(tok in src for tok in ("timeout", "wall-limit", "_run_runner", "monotonic")):
        return []
    tree = ast.parse(src, filename=rel)
    consts = _module_numeric_consts(tree)
    mod_sub, mod_direct, mod_time, mod_mono = _collect_import_aliases(tree.body)
    offenders: list[str] = []

    for fn in (n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)):
        fn_nodes = list(ast.walk(fn))
        loc_sub, loc_direct, loc_time, loc_mono = _collect_import_aliases(fn_nodes)
        sub_aliases, direct_sub = mod_sub | loc_sub, {**mod_direct, **loc_direct}
        time_aliases, direct_mono = mod_time | loc_time, mod_mono | loc_mono
        popen_vars: set[str] = set()
        local_ifexp: dict[str, ast.IfExp] = {}
        spawns_subprocess = False
        for node in fn_nodes:
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                tgt = node.targets[0].id
                if isinstance(node.value, ast.Call) and _subproc_call_kind(node.value, sub_aliases, direct_sub) == "Popen":
                    popen_vars.add(tgt)
                elif isinstance(node.value, ast.IfExp):
                    local_ifexp[tgt] = node.value
            elif isinstance(node, (ast.With, ast.AsyncWith)):
                for item in node.items:
                    if isinstance(item.context_expr, ast.Call) and _subproc_call_kind(item.context_expr, sub_aliases, direct_sub) == "Popen" and isinstance(item.optional_vars, ast.Name):
                        popen_vars.add(item.optional_vars.id)
            if isinstance(node, ast.Call) and (_subproc_call_kind(node, sub_aliases, direct_sub) is not None or (isinstance(node.func, ast.Name) and node.func.id == "_run_runner")):
                spawns_subprocess = True

        fn_src: str | None = None
        for node in fn_nodes:
            if isinstance(node, ast.List):
                _check_suite_flag_seq(node.elts, node.lineno, rel, fn.name, consts, offenders)
                continue
            if spawns_subprocess and isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
                other = node.right if _is_monotonic_call(node.left, time_aliases, direct_mono) else (node.left if _is_monotonic_call(node.right, time_aliases, direct_mono) else None)
                val = _resolve_numeric_expr(other, consts) if other is not None else None
                if val is not None and val < NESTED_SUBPROCESS_TEST_TIMEOUT_S:
                    offenders.append(f"{rel}:{node.lineno} ({fn.name}): time.monotonic() + {val:g} < {NESTED_SUBPROCESS_TEST_TIMEOUT_S}")
                continue
            if not isinstance(node, ast.Call):
                continue

            flags = _check_suite_flag_seq(node.args, node.lineno, rel, fn.name, consts, offenders)
            func = node.func
            if isinstance(func, ast.Name) and func.id == "_run_runner":
                fn_src = fn_src if fn_src is not None else (ast.get_source_segment(src, fn) or "")
                if "subprocess." in fn_src or "'pytest'" in fn_src:
                    for flag, floor in (("--test-timeout", NESTED_SUBPROCESS_TEST_TIMEOUT_S), ("--wall-limit", 2 * NESTED_SUBPROCESS_TEST_TIMEOUT_S)):
                        if flag not in flags:
                            offenders.append(f"{rel}:{node.lineno} ({fn.name}): missing {flag} < {floor}")
                continue

            kw_timeout = next((kw.value for kw in node.keywords if kw.arg == "timeout"), None)
            if kw_timeout is None:
                continue
            sub_kind = _subproc_call_kind(node, sub_aliases, direct_sub)
            if sub_kind in _SUBPROC_TIMEOUT_ATTRS:
                val = _resolve_numeric_expr(kw_timeout, consts)
                if val is not None and val < NESTED_SUBPROCESS_TEST_TIMEOUT_S:
                    offenders.append(f"{rel}:{node.lineno} ({fn.name}): subprocess.{sub_kind} timeout={val:g} < {NESTED_SUBPROCESS_TEST_TIMEOUT_S}")
                continue
            if not (isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name)):
                continue
            owner, attr = func.value.id, func.attr
            if owner in popen_vars and attr in ("communicate", "wait"):
                val = _resolve_numeric_expr(kw_timeout, consts)
                if val is not None and val < NESTED_SUBPROCESS_TEST_TIMEOUT_S:
                    offenders.append(f"{rel}:{node.lineno} ({fn.name}): {owner}.{attr} timeout={val:g} < {NESTED_SUBPROCESS_TEST_TIMEOUT_S}")
            elif rel == "tests/test_ai_runner.py" and fn.name == "test_failed_calls_retry_once_and_are_no_answer" and (owner, attr) == ("runner", "run"):
                expr = local_ifexp.get(kw_timeout.id) if isinstance(kw_timeout, ast.Name) else kw_timeout
                if isinstance(expr, ast.IfExp):
                    t_body, t_else = _resolve_numeric_expr(expr.body, consts), _resolve_numeric_expr(expr.orelse, consts)
                    if t_body is None or t_else is None or min(t_body, t_else) <= MEASURED_PYTEST_START_MAX_S:
                        offenders.append(f"{rel}:{node.lineno} ({fn.name}): timeout branch <= {MEASURED_PYTEST_START_MAX_S}")
                    if t_body is None or t_else is None or max(t_body, t_else) < NESTED_SUBPROCESS_TEST_TIMEOUT_S:
                        offenders.append(f"{rel}:{node.lineno} ({fn.name}): exit branch < {NESTED_SUBPROCESS_TEST_TIMEOUT_S}")
                else:
                    val = _resolve_numeric_expr(kw_timeout, consts)
                    if val is None or val < NESTED_SUBPROCESS_TEST_TIMEOUT_S:
                        offenders.append(f"{rel}:{node.lineno} ({fn.name}): unconditional runner.run timeout={val!r} applies to exit mode")
    return offenders


def test_guard_nested_subprocess_deadlines_exceed_measured_startup():
    """Repo-wide guard (FP5, FP13, Invariant 13): subprocess test deadlines must exceed measured startup under load."""
    assert MEASURED_PYTEST_START_MAX_S > 0.0
    assert NESTED_SUBPROCESS_TEST_TIMEOUT_S >= MEASURED_PYTEST_START_MAX_S
    assert NESTED_SUBPROCESS_TEST_TIMEOUT_S > 5.0
    assert NESTED_SUBPROCESS_WALL_LIMIT_S >= 2 * NESTED_SUBPROCESS_TEST_TIMEOUT_S

    self_text = Path(__file__).read_text(encoding="utf-8")
    self_lines = self_text.splitlines()
    for name in ("MEASURED_PYTEST_START_MAX_S", "NESTED_SUBPROCESS_TEST_TIMEOUT_S", "NESTED_SUBPROCESS_WALL_LIMIT_S"):
        defs = [i for i, ln in enumerate(self_lines) if ln.startswith(f"{name} =")]
        assert len(defs) == 1 and defs[0] > 0 and _has_technical_comment(self_lines[defs[0] - 1]), (
            f"Missing # technical: comment immediately above {name}"
        )
    for prefix in (
        'proc, tmp_root = _run_runner(tmp_path, tree, "--workers", workers, "--test-timeout", "1", "--wall-limit", "60")',
        "proc = subprocess.Popen(",
    ):
        hits = [i for i, ln in enumerate(self_lines) if ln.lstrip().startswith(prefix)]
        assert len(hits) == 1 and hits[0] > 0 and _has_technical_comment(self_lines[hits[0] - 1]), (
            f"Missing # technical: comment immediately above {prefix}"
        )

    offenders: list[str] = []
    for path in sorted((REPO / "tests").rglob("test_*.py")):
        offenders.extend(_find_short_subprocess_deadlines(path.read_text(encoding="utf-8"), path.relative_to(REPO).as_posix()))
    assert offenders == [], "Subprocess test deadlines below loaded-box floor:\n" + "\n".join(offenders)

    self_tree = ast.parse(self_text, filename=str(Path(__file__)))
    reg_fn = next(n for n in ast.walk(self_tree) if isinstance(n, ast.FunctionDef) and n.name == "test_run_suite_guards_against_clock_monkeypatch_module_importorskip_and_nested_pytest")
    reg_src = ast.get_source_segment(self_text, reg_fn) or ""
    for token in ("pytest.importorskip(", "monkeypatch.setattr(time, 'monotonic'", "PYTEST_DISABLE_PLUGIN_AUTOLOAD", "tests.conftest", "suite_summary.env", "NESTED_SUBPROCESS_TEST_TIMEOUT_S", 'res["status"] == "FULL"', "(2, 0, 0, 0, 2)"):
        assert token in reg_src, f"Regression test weakened: missing {token!r}"


def test_guard_deadline_scanner_flags_all_sibling_forms():
    """Negative self-test (r557 M-1): every sibling deadline form is flagged; compliant forms stay clean."""
    bad_snippets = {
        "call_wall_limit": "def test_a():\n    _run_runner(tmp, tree, '--test-timeout', '30', '--wall-limit', '30')\n",
        "list_wall_limit": "import subprocess\ndef test_a():\n    subprocess.Popen(['bash', 'tools/run_suite.sh', '--wall-limit', '30'])\n",
        "equals_wall_limit": "import subprocess\ndef test_a():\n    subprocess.Popen(['bash', 'tools/run_suite.sh', '--wall-limit=30'])\n",
        "call_test_timeout": "def test_a():\n    _run_runner(tmp, tree, '--test-timeout', '1', '--wall-limit', '60')\n",
        "list_test_timeout": "import subprocess\ndef test_a():\n    subprocess.Popen(['bash', 'tools/run_suite.sh', '--test-timeout', '5', '--wall-limit', '60'])\n",
        "monotonic_deadline": "import subprocess, time\ndef test_a():\n    p = subprocess.Popen(['true'])\n    deadline = time.monotonic() + 20.0\n    p.wait(timeout=30)\n",
        "with_popen_communicate": "import subprocess\ndef test_a():\n    with subprocess.Popen(['true']) as proc:\n        proc.communicate(timeout=5)\n",
        "import_alias_module": "import subprocess as sp\ndef test_a():\n    sp.run(['true'], timeout=5)\n",
        "import_alias_local_with_popen": "def test_a():\n    import subprocess as sp\n    with sp.Popen(['true']) as p:\n        p.wait(timeout=10)\n",
        "check_call_short": "import subprocess\ndef test_a():\n    subprocess.check_call(['true'], timeout=5)\n",
    }
    for label, snippet in bad_snippets.items():
        assert _find_short_subprocess_deadlines(snippet, "tests/test_synthetic_sibling.py"), f"Sibling form {label!r} was not flagged"

    good_snippet = (
        "import subprocess as sp, time\n"
        "def test_ok_subproc():\n"
        "    with sp.Popen(['bash', 'tools/run_suite.sh', '--test-timeout', '30', '--wall-limit', '60']) as proc:\n"
        "        deadline = time.monotonic() + 30.0\n"
        "        proc.communicate(timeout=30)\n"
        "def test_ok_non_subproc_monotonic():\n"
        "    deadline = time.monotonic() + 2.0\n"
        "    assert deadline > 0\n"
    )
    assert _find_short_subprocess_deadlines(good_snippet, "tests/test_synthetic_sibling.py") == []
