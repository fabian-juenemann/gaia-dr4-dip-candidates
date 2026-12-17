"""Tests and class guards for tools/precheck.py on temporary git repositories."""

from __future__ import annotations

import ast
from pathlib import Path
import re
import subprocess
import sys

import pytest

from tools import precheck

REPO = Path(__file__).resolve().parents[1]
RESULT_RE = re.compile(
    r"^PRECHECK_RESULT status=(PASS|FAIL) imports_failed=(\d+) collect_errors=(\d+) "
    r"files_failed=(\d+) files_run=(\d+) wall_s=(\d+\.\d{2}) base=(\S+) head=(\S+)$"
)
KEYS = ("status", "imports_failed", "collect_errors", "files_failed", "files_run", "wall_s", "base", "head")


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=True).stdout.strip()


def _commit(repo: Path, files: dict[str, str | None], msg: str) -> str:
    for rel, content in files.items():
        path = repo / rel
        if content is None:
            path.unlink()
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", msg)
    return _git(repo, "rev-parse", "HEAD")


def _init_test_repo(root: Path, files: dict[str, str]) -> str:
    root.mkdir(parents=True, exist_ok=True)
    _git(root, "init", "-q")
    _git(root, "config", "user.email", "test@example.invalid")
    _git(root, "config", "user.name", "Test Builder")
    return _commit(root, files, "base")


def _parse_result(stdout: str) -> dict[str, str]:
    matches = [m for line in stdout.splitlines() if (m := RESULT_RE.match(line))]
    assert len(matches) == 1, f"Expected one PRECHECK_RESULT line, got:\n{stdout}"
    return dict(zip(KEYS, matches[0].groups()))


def test_clean_change_passes_via_cli_and_skips_deleted_py(tmp_path):
    repo = tmp_path / "repo"
    base = _init_test_repo(repo, {
        "pkg/__init__.py": "", "pkg/mod.py": "VAL = 1\n", "pkg/old.py": "X = 0\n",
        "tests/test_mod.py": "from pkg import mod\ndef test_val(): assert mod.VAL >= 1\n",
    })
    head = _commit(repo, {
        "pkg/mod.py": "VAL = 2\n", "pkg/old.py": None,
        "tests/test_new.py": "from pkg import mod\ndef test_two(): assert mod.VAL == 2\n",
    }, "clean change")
    proc = subprocess.run(
        [sys.executable, "-B", str(REPO / "tools/precheck.py"), base, "--repo", str(repo)],
        capture_output=True, text=True, check=False,
    )
    res = _parse_result(proc.stdout)
    assert proc.returncode == 0 and res["status"] == "PASS"
    assert (res["imports_failed"], res["collect_errors"], res["files_failed"], res["files_run"]) == ("0", "0", "0", "1")
    assert (res["base"], res["head"]) == (base, head) and "STEP 2 collect: collected=2 errors=0" in proc.stdout


def test_broken_import_fails_step1(tmp_path, capsys):
    repo = tmp_path / "repo"
    base = _init_test_repo(repo, {"pkg/__init__.py": "", "pkg/mod.py": "VAL = 1\n", "tests/test_ok.py": "def test_ok(): pass\n"})
    _commit(repo, {"pkg/mod.py": "import no_such_package_ci2_xyz\n"}, "break import")
    assert precheck.main([base, "--repo", str(repo)]) == 1
    out = capsys.readouterr().out
    res = _parse_result(out)
    assert res["status"] == "FAIL" and res["imports_failed"] == "1" and "IMPORT FAIL pkg.mod (pkg/mod.py):" in out


def test_collect_error_and_broken_conftest_fail_closed(tmp_path, capsys):
    repo = tmp_path / "repo"
    base = _init_test_repo(repo, {"tests/test_ok.py": "def test_ok(): pass\n"})
    _commit(repo, {"tests/test_bad.py": "def broken(:\n"}, "syntax error")
    assert precheck.main([base, "--repo", str(repo)]) == 1
    out = capsys.readouterr().out
    res = _parse_result(out)
    assert res["status"] == "FAIL" and int(res["collect_errors"]) >= 1 and (res["files_run"], res["files_failed"]) == ("1", "1")
    assert "COLLECT FAIL" in out

    _commit(repo, {"tests/test_bad.py": None, "tests/conftest.py": "import no_such_conftest_ci2\n"}, "break conftest")
    assert precheck.main([base, "--repo", str(repo)]) == 1
    res2 = _parse_result(capsys.readouterr().out)
    assert res2["status"] == "FAIL" and res2["collect_errors"] == "1"


def test_order_dependent_test_file_fails_alone(tmp_path, capsys):
    repo = tmp_path / "repo"
    base = _init_test_repo(repo, {
        "pkg/__init__.py": "", "pkg/state.py": "FLAG = False\n",
        "tests/test_a_sets.py": "from pkg import state\ndef test_set():\n    state.FLAG = True\n    assert state.FLAG\n",
    })
    _commit(repo, {"tests/test_b_order.py": "from pkg import state\ndef test_needs_a(): assert state.FLAG\n"}, "order dep")
    combined = subprocess.run([sys.executable, "-B", "-m", "pytest", "-q", "-p", "no:cacheprovider", "tests"],
                              cwd=repo, capture_output=True, text=True, check=False)
    assert combined.returncode == 0, combined.stdout + combined.stderr
    assert precheck.main([base, "--repo", str(repo)]) == 1
    out = capsys.readouterr().out
    res = _parse_result(out)
    assert res["status"] == "FAIL" and (res["imports_failed"], res["collect_errors"], res["files_run"], res["files_failed"]) == ("0", "0", "1", "1")
    assert "TEST FAIL tests/test_b_order.py" in out


@pytest.mark.parametrize("argv_base,expected_base", [
    ([], "MISSING"), ([""], "MISSING"), (["deadbeefdeadbeef"], "deadbeefdeadbeef"), (["--", "-badflag"], "-badflag"),
])
def test_missing_or_invalid_base_sha_fails_closed(tmp_path, capsys, argv_base, expected_base):
    repo = tmp_path / "repo"
    head = _init_test_repo(repo, {"tests/test_ok.py": "def test_ok(): pass\n"})
    assert precheck.main(["--repo", str(repo), *argv_base]) == 1
    res = _parse_result(capsys.readouterr().out)
    assert res["status"] == "FAIL" and (res["base"], res["head"]) == (expected_base, head)


def test_non_git_directory_fails_closed(tmp_path, capsys):
    plain = tmp_path / "not_git"
    plain.mkdir()
    assert precheck.main(["HEAD", "--repo", str(plain)]) == 1
    res = _parse_result(capsys.readouterr().out)
    assert res["status"] == "FAIL" and res["head"] == "UNKNOWN"


def test_guard_fail_closed_collect_parser_stdlib_only_and_no_em_dash():
    for rc in (1, 2, 3, 4, 5):
        for sample in ("", "no tests collected in 0.01s\n", "unexpected output\n"):
            assert precheck.parse_collect_output(sample, rc)[1] >= 1
    assert precheck.parse_collect_output("10 tests collected in 0.12s\n", 0) == (10, 0)
    assert precheck.parse_collect_output("no tests collected in 0.01s\n", 0) == (0, 1)

    tree = ast.parse((REPO / "tools/precheck.py").read_text(encoding="utf-8"), filename="tools/precheck.py")
    allowed = sys.stdlib_module_names | {"tools"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            assert all(a.name.split(".")[0] in allowed for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert node.module.split(".")[0] in allowed
    for rel in ("tools/precheck.py", "tests/test_precheck.py"):
        assert "\u2014" not in (REPO / rel).read_text(encoding="utf-8")
