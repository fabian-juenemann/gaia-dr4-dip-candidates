"""List test cases that are redundant by measured coverage (job opustest2, rule A; stdlib only).

Input: a coverage.py SQLite data file written with branch coverage and per-test contexts
(pytest-cov ``--cov-branch --cov-context=test``; contexts look like ``tests/test_x.py::test_f[p]|run``).
A case is listed as ``removable`` when every arc (line pair, which also covers every line) it executed is
still executed by at least one other case that is kept. Cases are decided one after another and every
removal lowers the arc counts, so the whole ``removable`` set can be removed together; any subset of it
can be removed as well. The case with the most arcs of each test function is never a candidate, so no
function loses its last case. Cases with no measured arc (for example tests that only run subprocesses)
are listed as ``no_coverage`` and never as ``removable``: coverage cannot judge them.

This script only applies rule A. Rule B (input class C or pure duplicate) is decided by reading each case.
"""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.test_prune_candidates import main
    raise SystemExit(main())

import argparse
from collections import defaultdict
from pathlib import Path
import sqlite3
import sys


def load_case_arcs(db_path: Path) -> dict[str, frozenset[tuple[int, int, int]]]:
    """Return {nodeid: {(file_id, from, to)}} merged over the setup, run and teardown phases."""
    if not db_path.is_file():
        raise FileNotFoundError(f"coverage data file not found: {db_path}")
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        has_arcs = con.execute("select value from meta where key = 'has_arcs'").fetchone()
        if not has_arcs or has_arcs[0] not in ("1", "True", "true"):
            raise ValueError(f"{db_path} has no branch (arc) data; rerun with --cov-branch")
        contexts = dict(con.execute("select id, context from context"))
        arcs: dict[str, set[tuple[int, int, int]]] = defaultdict(set)
        for file_id, ctx_id, fromno, tono in con.execute("select file_id, context_id, fromno, tono from arc"):
            ctx = contexts[ctx_id]
            if not ctx:
                continue  # empty context: code run outside any test (import time); never belongs to a case
            arcs[ctx.rsplit("|", 1)[0]].add((file_id, fromno, tono))
        for ctx in contexts.values():
            if ctx:
                arcs.setdefault(ctx.rsplit("|", 1)[0], set())
    finally:
        con.close()
    return {node: frozenset(a) for node, a in arcs.items()}


def function_of(nodeid: str) -> str:
    return nodeid.split("[", 1)[0]


def select_removable(case_arcs: dict[str, frozenset], selected: set[str]) -> dict[str, tuple[str, str]]:
    """Return {nodeid: (status, kept_sibling)} for every selected case.

    status: ``removable``, ``anchor`` (largest case of its function, always kept), ``unique`` (covers an arc no
    other kept case covers) or ``no_coverage``. kept_sibling names a kept case of the same function whose arcs
    are a superset (empty when none, the case is then redundant only across functions).
    """
    count: dict[tuple, int] = defaultdict(int)
    for a in case_arcs.values():
        for arc in a:
            count[arc] += 1
    by_func: dict[str, list[str]] = defaultdict(list)
    for node in case_arcs:
        by_func[function_of(node)].append(node)
    anchors = {func: max(nodes, key=lambda n: (len(case_arcs[n]), n)) for func, nodes in by_func.items()}
    result: dict[str, tuple[str, str]] = {}
    removed: set[str] = set()
    order = sorted(selected, key=lambda n: (function_of(n), len(case_arcs.get(n, ())), n))
    for node in order:
        if node not in case_arcs:
            raise KeyError(f"selected case has no coverage context: {node}")
        arcs = case_arcs[node]
        if node == anchors[function_of(node)]:
            result[node] = ("anchor", "")
        elif not arcs:
            result[node] = ("no_coverage", "")
        elif all(count[arc] >= 2 for arc in arcs):
            for arc in arcs:
                count[arc] -= 1
            removed.add(node)
            result[node] = ("removable", "")
        else:
            result[node] = ("unique", "")
    for node, (status, _) in result.items():
        if status == "removable":
            arcs = case_arcs[node]
            sib = sorted(n for n in by_func[function_of(node)] if n not in removed and arcs <= case_arcs[n])
            result[node] = (status, sib[0] if sib else "")
    return result


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("data", type=Path, help="coverage.py data file with branch arcs and test contexts")
    p.add_argument("--file", action="append", default=[], help="limit candidates to this test file (repeatable)")
    p.add_argument("--out", type=Path, help="TSV output (default stdout)")
    args = p.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    case_arcs = load_case_arcs(args.data)
    files = set(args.file)
    selected = {n for n in case_arcs if not files or n.split("::", 1)[0] in files}
    res = select_removable(case_arcs, selected)
    lines = ["status\tnodeid\tn_arcs\tkept_sibling_superset"]
    lines += [f"{st}\t{n}\t{len(case_arcs[n])}\t{sib}" for n, (st, sib) in sorted(res.items())]
    text = "\n".join(lines) + "\n"
    if args.out:
        args.out.write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)
    tally = defaultdict(int)
    for st, _ in res.values():
        tally[st] += 1
    print(" ".join(f"{k}={v}" for k, v in sorted(tally.items())), file=sys.stderr)
    return 0
