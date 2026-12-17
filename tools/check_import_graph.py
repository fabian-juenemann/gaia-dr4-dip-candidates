"""Audit the internal cat1.* import graph and enforce the Tier-A allowlist."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.check_import_graph import main
    raise SystemExit(main())

import argparse
import ast
from dataclasses import dataclass
import json
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]

# Rule 28: Transitive cat1.* module allowlist for cat1.tiers and its dependency-light
# core (docs/design/TIER_PIPELINE_DESIGN.md s2.2; architecture allowlist, not a science
# threshold). No external literature source found for these repository module names
# (checked 2026-12-08: docs/PREREGISTRATION.md, docs/CALIBRATION_PLAN.md,
# docs/design/TIER_PIPELINE_DESIGN.md); chosen after seeing DR4 pipeline structure.
TIER_ALLOWLIST = frozenset({
    "cat1.tiers",
    "cat1.config",
    "cat1.tier_evidence",
    "cat1.calibration_receipt",
    "cat1.calibration",
    "cat1.calibration.scope",
    "cat1.stats",
})

REQUIRED_CORE_MODULES = TIER_ALLOWLIST - {"cat1.tiers"}

SCOPE_ALLOWLIST = frozenset({
    "cat1.calibration.scope",
    "cat1.calibration",
    "cat1.config",
})

FORBIDDEN_DIRECT_EDGES = {
    "cat1.artefact_tests": frozenset({
        "cat1.evaluate_review",
        "cat1.calibration.ke_inputs",
    }),
    "cat1.controls": frozenset({
        "cat1.evaluate_review",
    }),
    "cat1.tables": frozenset({
        "cat1.artefact_tests",
        "cat1.novelty_dr4",
        "cat1.archival.columns",
        "cat1.campaign57k",
        "cat1.diagnostics",
        "cat1.window_provenance",
    }),
}

DYNAMIC_IMPORT_CALLS = frozenset({"import_module", "__import__"})
SUMMARY_MODULES = (
    "cat1.events",
    "cat1.artefact_tests",
    "cat1.tables",
    "cat1.controls",
    "cat1.evaluate_review",
    "cat1.calibration.scope",
    "cat1.calibration_receipt",
    "cat1.stats",
    "cat1.tier_evidence",
    "cat1.config",
    "cat1.calibration",
    "cat1.tiers",
)


@dataclass(frozen=True)
class ImportGraph:
    modules: dict[str, Path]
    direct: dict[str, frozenset[str]]
    dynamic_imports: dict[str, tuple[str, ...]]
    parse_errors: dict[str, str]


def path_to_module(root: Path, path: Path) -> str:
    rel = path.relative_to(root).with_suffix("")
    parts = list(rel.parts)
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def discover_modules(root: Path) -> dict[str, Path]:
    cat1_dir = Path(root) / "cat1"
    if not cat1_dir.is_dir():
        raise FileNotFoundError(f"Expected cat1 package directory at {cat1_dir}")
    modules: dict[str, Path] = {}
    for path in sorted(cat1_dir.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        modules[path_to_module(Path(root), path)] = path
    return modules


def _parent_packages(module_name: str, known_modules: dict[str, Path]) -> set[str]:
    parts = module_name.split(".")
    parents: set[str] = set()
    for i in range(1, len(parts)):
        candidate = ".".join(parts[:i])
        if candidate in known_modules:
            parents.add(candidate)
    return parents


def _normalize_target(target: str, known_modules: dict[str, Path]) -> set[str]:
    if not (target == "cat1" or target.startswith("cat1.")):
        return set()
    if target in known_modules:
        return {target} | _parent_packages(target, known_modules)
    # Fail closed: preserve unknown cat1.* targets verbatim so allowlist checks reject them,
    # while also recording any enclosing known package.
    return {target} | _parent_packages(target, known_modules)


def extract_module_imports(
    module_name: str,
    path: Path,
    known_modules: dict[str, Path],
) -> tuple[frozenset[str], tuple[str, ...]]:
    tree = ast.parse(path.read_bytes(), filename=str(path))
    is_package = path.name == "__init__.py"
    pkg_parts = module_name.split(".") if is_package else module_name.split(".")[:-1]
    edges: set[str] = set()
    dynamic: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                name = alias.name
                if name == "importlib" or name.startswith("importlib."):
                    dynamic.append(f"line {node.lineno}: import {name}")
                if name == "cat1" or name.startswith("cat1."):
                    edges.update(_normalize_target(name, known_modules))
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                up = node.level - 1
                if up > len(pkg_parts):
                    raise ValueError(
                        f"{module_name}:{node.lineno}: relative import escapes package root"
                    )
                base_parts = pkg_parts[: len(pkg_parts) - up]
                if node.module:
                    base_parts = base_parts + node.module.split(".")
                base_mod = ".".join(base_parts)
            else:
                base_mod = node.module or ""
            if base_mod == "importlib" or base_mod.startswith("importlib."):
                dynamic.append(f"line {node.lineno}: from {base_mod} import ...")
            if base_mod == "cat1" or base_mod.startswith("cat1."):
                edges.update(_normalize_target(base_mod, known_modules))
                for alias in node.names:
                    if alias.name == "*":
                        continue
                    candidate = f"{base_mod}.{alias.name}"
                    if candidate in known_modules:
                        edges.update(_normalize_target(candidate, known_modules))
        elif isinstance(node, ast.Call):
            fn = node.func
            called = fn.attr if isinstance(fn, ast.Attribute) else (
                fn.id if isinstance(fn, ast.Name) else None
            )
            if called in DYNAMIC_IMPORT_CALLS:
                dynamic.append(f"line {node.lineno}: call {called}()")

    return frozenset(edges), tuple(dynamic)


def build_import_graph(root: Path = REPO_ROOT) -> ImportGraph:
    modules = discover_modules(root)
    direct: dict[str, frozenset[str]] = {}
    dynamic_imports: dict[str, tuple[str, ...]] = {}
    parse_errors: dict[str, str] = {}
    for mod, path in sorted(modules.items()):
        try:
            edges, dyn = extract_module_imports(mod, path, modules)
        except (SyntaxError, ValueError) as exc:
            parse_errors[mod] = str(exc)
            edges, dyn = frozenset(), ()
        direct[mod] = edges
        if dyn:
            dynamic_imports[mod] = dyn
    return ImportGraph(
        modules=modules,
        direct=direct,
        dynamic_imports=dynamic_imports,
        parse_errors=parse_errors,
    )


def transitive_reach(
    graph: ImportGraph,
    start: str,
    *,
    include_parents: bool = True,
) -> set[str]:
    if start not in graph.modules:
        raise KeyError(f"Unknown module {start!r}")
    seen: set[str] = {start}
    stack: list[str] = [start]
    if include_parents:
        for parent in _parent_packages(start, graph.modules):
            if parent not in seen:
                seen.add(parent)
                stack.append(parent)
    while stack:
        current = stack.pop()
        for target in graph.direct.get(current, ()):
            if target not in seen:
                seen.add(target)
                if target in graph.modules:
                    stack.append(target)
            if include_parents and target in graph.modules:
                for parent in _parent_packages(target, graph.modules):
                    if parent not in seen:
                        seen.add(parent)
                        stack.append(parent)
    return seen


def check_import_graph(
    root: Path = REPO_ROOT,
    *,
    require_tiers: bool = False,
) -> list[str]:
    graph = build_import_graph(root)
    violations: list[str] = []

    for mod, err in sorted(graph.parse_errors.items()):
        violations.append(f"parse error in {mod}: {err}")

    required = set(REQUIRED_CORE_MODULES)
    if require_tiers:
        required.add("cat1.tiers")
    for mod in sorted(required):
        if mod not in graph.modules:
            violations.append(f"missing required core module: {mod}")

    # Enforce 0 internal cat1.* imports in cat1.calibration and cat1.stats.
    for leaf in ("cat1.calibration", "cat1.stats"):
        if leaf in graph.modules:
            internal = sorted(graph.direct[leaf] - {leaf})
            if internal:
                violations.append(
                    f"{leaf} must have 0 internal cat1 imports, found: {internal}"
                )

    # Zero-runner guard on cat1.calibration.scope.
    if "cat1.calibration.scope" in graph.modules:
        scope_reach = transitive_reach(graph, "cat1.calibration.scope") - {"cat1"}
        disallowed_scope = sorted(scope_reach - SCOPE_ALLOWLIST)
        if disallowed_scope:
            violations.append(
                f"cat1.calibration.scope exceeds SCOPE_ALLOWLIST: {disallowed_scope}"
            )

    # Strict transitive allowlist on cat1.tiers (when present) and every module in TIER_ALLOWLIST.
    for mod in sorted(TIER_ALLOWLIST):
        if mod not in graph.modules:
            continue
        if mod in graph.dynamic_imports:
            violations.append(
                f"guarded module {mod} uses dynamic import: {list(graph.dynamic_imports[mod])}"
            )
        reach = transitive_reach(graph, mod) - {"cat1"}
        disallowed = sorted(reach - TIER_ALLOWLIST)
        if disallowed:
            violations.append(
                f"{mod} transitively reaches modules outside TIER_ALLOWLIST: {disallowed}"
            )

    # Direct-edge cuts for artefact_tests, controls, and tables.
    for mod, forbidden in sorted(FORBIDDEN_DIRECT_EDGES.items()):
        if mod not in graph.modules:
            violations.append(f"missing guarded module: {mod}")
            continue
        hit = sorted(graph.direct[mod] & forbidden)
        if hit:
            violations.append(f"{mod} retains forbidden direct imports: {hit}")

    return violations


def summarize_counts(root: Path = REPO_ROOT) -> dict:
    graph = build_import_graph(root)
    total_files = len(graph.modules)
    submodules = total_files - (1 if "cat1" in graph.modules else 0)
    per_module = {}
    for mod in SUMMARY_MODULES:
        if mod not in graph.modules:
            continue
        reach = transitive_reach(graph, mod)
        other = reach - {mod, "cat1"}
        per_module[mod] = {
            "direct_cat1": sorted(graph.direct[mod]),
            "transitive_including_self_and_root": len(reach),
            "transitive_other_submodules": len(other),
        }
    return {
        "total_cat1_files": total_files,
        "cat1_submodules": submodules,
        "modules": per_module,
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPO_ROOT)
    parser.add_argument("--require-tiers", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)

    summary = summarize_counts(args.root)
    violations = check_import_graph(args.root, require_tiers=args.require_tiers)
    if args.json:
        print(json.dumps({"summary": summary, "violations": violations}, indent=2, sort_keys=True))
    else:
        print(
            f"cat1 files: {summary['total_cat1_files']} "
            f"(cat1 + {summary['cat1_submodules']} submodules)"
        )
        for mod, info in summary["modules"].items():
            print(
                f"  {mod}: {info['transitive_other_submodules']} other submodules / "
                f"{info['transitive_including_self_and_root']} incl. self and cat1"
            )
        if violations:
            print("VIOLATIONS:")
            for item in violations:
                print(f"  - {item}")
        else:
            print("OK: import graph checks passed.")
    return 1 if violations else 0
