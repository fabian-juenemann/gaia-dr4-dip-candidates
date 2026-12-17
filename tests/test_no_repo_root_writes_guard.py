"""Repo-wide class guard: block tests that create or write files/dirs under the repository root."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest


REPO = Path(__file__).resolve().parents[1]

# Explicit allowlist of (relative_path, function_or_module_scope) -> reason for tests that
# genuinely must write inside the repository root. Currently empty after moving test_tables.py
# and test_artefact_tests.py to pytest tmp_path.
REPO_ROOT_WRITE_ALLOWLIST: dict[tuple[str, str], str] = {}

_TEMP_FUNCS = frozenset({"TemporaryDirectory", "mkdtemp", "mkstemp", "NamedTemporaryFile"})
_WRITE_METHODS = frozenset({
    "write_text", "write_bytes", "mkdir", "touch", "unlink", "rmdir",
    "rename", "replace", "symlink_to", "hardlink_to", "open",
})
_FS_WRITE_FUNCS = frozenset({
    "makedirs", "mkdir", "remove", "unlink", "rmdir", "rename", "replace",
    "rmtree", "savefig",
})
_COPY_FUNCS = frozenset({"copy", "copy2", "copyfile", "copytree", "move"})
_PATH_PRESERVING_ATTRS = frozenset({
    "parent", "parents", "resolve", "joinpath", "with_name", "with_suffix", "with_stem",
})
_OS_PATH_FUNCS = frozenset({"join", "dirname", "abspath", "realpath", "normpath"})


def _assigned_names(target: ast.AST) -> set[str]:
    return {n.id for n in ast.walk(target) if isinstance(n, ast.Name)}


def _is_write_mode(node: ast.AST | None) -> bool:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return any(ch in node.value for ch in ("w", "a", "x", "+"))
    return False


def _is_repo_root_expr(node: ast.AST, root_vars: set[str], *, allow_dot_str: bool = False) -> bool:
    """Return True when AST expr constructs a path rooted at __file__/repo root or cwd."""
    if isinstance(node, ast.Name):
        return node.id == "__file__" or node.id in root_vars
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return allow_dot_str and node.value in ("", ".", "./")
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        return _is_repo_root_expr(node.left, root_vars)
    if isinstance(node, ast.Subscript):
        return _is_repo_root_expr(node.value, root_vars)
    if isinstance(node, ast.Attribute):
        if node.attr in _PATH_PRESERVING_ATTRS:
            return _is_repo_root_expr(node.value, root_vars)
        return False
    if isinstance(node, ast.Call):
        fn = node.func
        if isinstance(fn, ast.Attribute):
            if fn.attr in ("cwd", "getcwd"):
                return True
            if fn.attr in _PATH_PRESERVING_ATTRS:
                return _is_repo_root_expr(fn.value, root_vars)
            if fn.attr in _OS_PATH_FUNCS and node.args:
                return _is_repo_root_expr(node.args[0], root_vars, allow_dot_str=True)
            return False
        if isinstance(fn, ast.Name):
            if fn.id == "Path":
                if not node.args:
                    return True
                return _is_repo_root_expr(node.args[0], root_vars, allow_dot_str=True)
            if fn.id == "str" and node.args:
                return _is_repo_root_expr(node.args[0], root_vars, allow_dot_str=allow_dot_str)
    return False


def _scan_file_for_repo_root_writes(
    path: Path,
    rel: str,
    allowlist: dict[tuple[str, str], str],
) -> list[str]:
    src = path.read_text(encoding="utf-8")
    tree = ast.parse(src, filename=rel)
    findings: list[str] = []

    def _check_call(call: ast.Call, env: set[str], scope: str) -> None:
        if (rel, scope) in allowlist:
            return
        fn = call.func
        if isinstance(fn, ast.Attribute) and fn.attr in _WRITE_METHODS:
            if fn.attr == "open":
                mode_node = call.args[0] if call.args else next(
                    (kw.value for kw in call.keywords if kw.arg == "mode"), None
                )
                if not _is_write_mode(mode_node):
                    return
            if _is_repo_root_expr(fn.value, env):
                findings.append(f"{rel}:{call.lineno} ({scope}): .{fn.attr}() targets repo-root/cwd path")
            return

        name = fn.id if isinstance(fn, ast.Name) else (fn.attr if isinstance(fn, ast.Attribute) else "")
        if name in _TEMP_FUNCS:
            dir_node = next((kw.value for kw in call.keywords if kw.arg == "dir"), None)
            if dir_node is None and name in ("TemporaryDirectory", "mkdtemp", "mkstemp") and len(call.args) >= 3:
                dir_node = call.args[2]
            if dir_node is not None and _is_repo_root_expr(dir_node, env, allow_dot_str=True):
                findings.append(f"{rel}:{call.lineno} ({scope}): {name}(dir=...) targets repo-root/cwd")
        elif name in _FS_WRITE_FUNCS and call.args:
            if _is_repo_root_expr(call.args[0], env, allow_dot_str=True):
                findings.append(f"{rel}:{call.lineno} ({scope}): {name}() targets repo-root/cwd path")
        elif name == "write_table":
            where = call.args[1] if len(call.args) >= 2 else next(
                (kw.value for kw in call.keywords if kw.arg == "where"), None
            )
            if where is not None and _is_repo_root_expr(where, env, allow_dot_str=True):
                findings.append(f"{rel}:{call.lineno} ({scope}): write_table() targets repo-root/cwd path")
        elif name in _COPY_FUNCS:
            dst = call.args[1] if len(call.args) >= 2 else next(
                (kw.value for kw in call.keywords if kw.arg == "dst"), None
            )
            if dst is not None and _is_repo_root_expr(dst, env, allow_dot_str=True):
                findings.append(f"{rel}:{call.lineno} ({scope}): {name}() destination targets repo-root/cwd")
        elif name == "open" and not isinstance(fn, ast.Attribute) and call.args:
            mode_node = call.args[1] if len(call.args) >= 2 else next(
                (kw.value for kw in call.keywords if kw.arg == "mode"), None
            )
            if _is_write_mode(mode_node) and _is_repo_root_expr(call.args[0], env, allow_dot_str=True):
                findings.append(f"{rel}:{call.lineno} ({scope}): open(..., write) targets repo-root/cwd path")
        elif name == "chdir" and call.args:
            if _is_repo_root_expr(call.args[0], env, allow_dot_str=True):
                findings.append(f"{rel}:{call.lineno} ({scope}): chdir() targets repo-root/cwd")

    def _check_expr_tree(node: ast.AST | None, env: set[str], scope: str) -> None:
        if node is None:
            return
        for sub in ast.walk(node):
            if isinstance(sub, ast.Call):
                _check_call(sub, env, scope)

    def _visit_block(stmts: list[ast.stmt], inherited: set[str], scope: str) -> None:
        env = set(inherited)
        for stmt in stmts:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                params = {a.arg for a in (*stmt.args.posonlyargs, *stmt.args.args, *stmt.args.kwonlyargs)}
                if stmt.args.vararg:
                    params.add(stmt.args.vararg.arg)
                if stmt.args.kwarg:
                    params.add(stmt.args.kwarg.arg)
                _visit_block(stmt.body, env - params, stmt.name)
                continue
            if isinstance(stmt, ast.ClassDef):
                _visit_block(stmt.body, env, stmt.name)
                continue
            if isinstance(stmt, (ast.With, ast.AsyncWith)):
                inner_env = set(env)
                for item in stmt.items:
                    _check_expr_tree(item.context_expr, env, scope)
                    if item.optional_vars is not None:
                        names = _assigned_names(item.optional_vars)
                        if _is_repo_root_expr(item.context_expr, env):
                            inner_env |= names
                        else:
                            inner_env -= names
                _visit_block(stmt.body, inner_env, scope)
                continue
            if isinstance(stmt, ast.If):
                _check_expr_tree(stmt.test, env, scope)
                _visit_block(stmt.body, env, scope)
                _visit_block(stmt.orelse, env, scope)
                continue
            if isinstance(stmt, (ast.For, ast.AsyncFor)):
                _check_expr_tree(stmt.iter, env, scope)
                _visit_block(stmt.body, env - _assigned_names(stmt.target), scope)
                _visit_block(stmt.orelse, env, scope)
                continue
            if isinstance(stmt, ast.While):
                _check_expr_tree(stmt.test, env, scope)
                _visit_block(stmt.body, env, scope)
                _visit_block(stmt.orelse, env, scope)
                continue
            if isinstance(stmt, ast.Try):
                _visit_block(stmt.body, env, scope)
                for handler in stmt.handlers:
                    _visit_block(handler.body, env, scope)
                _visit_block(stmt.orelse, env, scope)
                _visit_block(stmt.finalbody, env, scope)
                continue
            _check_expr_tree(stmt, env, scope)
            if isinstance(stmt, ast.Assign):
                is_root = _is_repo_root_expr(stmt.value, env)
                for target in stmt.targets:
                    names = _assigned_names(target)
                    env = (env | names) if is_root else (env - names)
            elif isinstance(stmt, ast.AnnAssign) and stmt.value is not None:
                names = _assigned_names(stmt.target)
                env = (env | names) if _is_repo_root_expr(stmt.value, env) else (env - names)

    _visit_block(tree.body, set(), "<module>")
    return findings


def scan_tests_for_repo_root_writes(
    repo_root: Path,
    allowlist: dict[tuple[str, str], str] = REPO_ROOT_WRITE_ALLOWLIST,
) -> list[str]:
    """Scan tests/**/*.py for temp dirs, file writes, or chdir targeting the repository root."""
    for key, reason in allowlist.items():
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError(f"Allowlist entry {key!r} must state a non-empty reason")
    tests_dir = repo_root / "tests"
    if not tests_dir.is_dir():
        raise RuntimeError(f"Tests directory not found: {tests_dir}")
    findings: list[str] = []
    for path in sorted(tests_dir.rglob("*.py")):
        rel = path.relative_to(repo_root).as_posix()
        findings.extend(_scan_file_for_repo_root_writes(path, rel, allowlist))
    return findings


def test_no_test_writes_under_repo_root():
    """Repo-wide guard: no test may create temp dirs or write files under the repository root."""
    findings = scan_tests_for_repo_root_writes(REPO)
    assert not findings, (
        "Test(s) create files/dirs under the repository root (use tmp_path or an external tempdir):\n"
        + "\n".join(findings)
    )


def test_guard_catches_repo_root_tempdirs_writes_and_allows_safe_patterns(tmp_path):
    """Negative and positive self-tests covering the exact fp16c leak class and safe reads/tmp_path."""
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests" / "test_bad_writes.py").write_text(
        "import os, shutil, tempfile\n"
        "from pathlib import Path\n"
        "ROOT = Path(__file__).resolve().parents[1]\n"
        "def test_bad_tempdir_root():\n"
        "    with tempfile.TemporaryDirectory(prefix='.w10-synthetic-', dir=ROOT) as d:\n"
        "        pass\n"
        "def test_bad_tempdir_cwd():\n"
        "    with tempfile.TemporaryDirectory(dir=Path.cwd(), prefix='.synthetic-w8-') as d:\n"
        "        pass\n"
        "def test_bad_tempdir_dot_and_mkdtemp():\n"
        "    tempfile.TemporaryDirectory(dir='.')\n"
        "    tempfile.mkdtemp(dir=os.getcwd())\n"
        "def test_bad_direct_writes_and_copy(tmp_path):\n"
        "    (ROOT / 'leak_dir').mkdir()\n"
        "    (Path(__file__).resolve().parents[1] / 'leak.txt').write_text('x')\n"
        "    open(ROOT / 'open_leak.txt', 'w')\n"
        "    shutil.copy2(tmp_path / 'src.txt', ROOT / 'dst.txt')\n"
        "def test_bad_chdir_root(monkeypatch):\n"
        "    monkeypatch.chdir(ROOT)\n"
        "def test_safe_patterns(tmp_path, monkeypatch):\n"
        "    raw = (ROOT / 'docs' / 'README.md').read_text().replace('a', 'b')\n"
        "    shutil.copy2(ROOT / 'docs' / 'README.md', tmp_path / 'copy.md')\n"
        "    monkeypatch.chdir(tmp_path)\n"
        "    with tempfile.TemporaryDirectory(dir=tmp_path) as d:\n"
        "        (Path(d) / 'ok.txt').write_text(raw)\n"
        "    ROOT = tmp_path\n"
        "    (ROOT / 'shadowed.txt').write_text('ok')\n",
        encoding="utf-8",
    )
    findings = scan_tests_for_repo_root_writes(tmp_path)
    assert len(findings) == 9, findings
    assert any("test_bad_tempdir_root" in f for f in findings)
    assert any("test_bad_tempdir_cwd" in f for f in findings)
    assert any("test_bad_tempdir_dot_and_mkdtemp" in f for f in findings)
    assert any("test_bad_direct_writes_and_copy" in f and ".mkdir()" in f for f in findings)
    assert any("test_bad_direct_writes_and_copy" in f and ".write_text()" in f for f in findings)
    assert any("test_bad_direct_writes_and_copy" in f and "open(" in f for f in findings)
    assert any("test_bad_direct_writes_and_copy" in f and "copy2()" in f for f in findings)
    assert any("test_bad_chdir_root" in f and "chdir()" in f for f in findings)
    assert not any("test_safe_patterns" in f for f in findings)

    # Allowlist with non-empty reason exempts only that scope; blank reason fails closed.
    exempt = scan_tests_for_repo_root_writes(
        tmp_path,
        allowlist={("tests/test_bad_writes.py", "test_bad_chdir_root"): "documented exception"},
    )
    assert len(exempt) == 8 and not any("test_bad_chdir_root" in f for f in exempt)
    with pytest.raises(ValueError, match="non-empty reason"):
        scan_tests_for_repo_root_writes(
            tmp_path,
            allowlist={("tests/test_bad_writes.py", "test_bad_chdir_root"): "   "},
        )
