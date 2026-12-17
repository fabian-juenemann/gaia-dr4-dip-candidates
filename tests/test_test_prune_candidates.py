"""Tests for tools/test_prune_candidates.py on a coverage.py SQLite file (same tables and columns as coverage 7)."""

from __future__ import annotations

import sqlite3

import pytest

from tools import test_prune_candidates as tpc


def _write_db(path, cases, has_arcs="1"):
    con = sqlite3.connect(path)
    con.executescript(
        "create table meta (key text, value text);"
        "create table file (id integer primary key, path text);"
        "create table context (id integer primary key, context text);"
        "create table arc (file_id integer, context_id integer, fromno integer, tono integer);"
    )
    con.execute("insert into meta values ('has_arcs', ?)", (has_arcs,))
    con.execute("insert into file values (1, 'cat1/x.py')")
    ctx_id = 0
    for ctx, arcs in cases.items():
        ctx_id += 1
        con.execute("insert into context values (?, ?)", (ctx_id, ctx))
        con.executemany("insert into arc values (1, ?, ?, ?)", [(ctx_id, a, b) for a, b in arcs])
    con.commit()
    con.close()


def test_pair_of_redundant_variants_keeps_one_and_never_the_last_case(tmp_path):
    db = tmp_path / ".coverage"
    _write_db(db, {
        "tests/test_a.py::test_f[big]|run": [(-1, 1), (1, 2), (2, 3), (3, -1)],
        "tests/test_a.py::test_f[p1]|run": [(-1, 1), (1, 2)],
        "tests/test_a.py::test_f[p2]|run": [(-1, 1), (1, 2)],
        "tests/test_a.py::test_f[edge]|setup": [(5, 6)],
        "tests/test_a.py::test_f[edge]|run": [(-1, 1)],
        "tests/test_a.py::test_g|run": [(-1, 1), (1, 2)],
        "tests/test_a.py::test_sub|run": [],
        "": [(9, 9)],
    })
    arcs = tpc.load_case_arcs(db)
    assert arcs["tests/test_a.py::test_f[edge]"] == {(1, 5, 6), (1, -1, 1)}
    res = tpc.select_removable(arcs, set(arcs))
    assert res["tests/test_a.py::test_f[big]"] == ("anchor", "")
    assert res["tests/test_a.py::test_g"] == ("anchor", "")
    assert res["tests/test_a.py::test_f[edge]"][0] == "unique"
    assert res["tests/test_a.py::test_sub"] == ("anchor", "")
    assert res["tests/test_a.py::test_f[p1]"] == ("removable", "tests/test_a.py::test_f[big]")
    assert res["tests/test_a.py::test_f[p2]"] == ("removable", "tests/test_a.py::test_f[big]")
    # The whole removable set together: every arc of a removed case is still covered by a kept case.
    removed = {n for n, (st, _) in res.items() if st == "removable"}
    kept_arcs = set().union(*(a for n, a in arcs.items() if n not in removed))
    assert set().union(*(arcs[n] for n in removed)) <= kept_arcs


def test_two_identical_cases_are_not_both_removed(tmp_path):
    db = tmp_path / ".coverage"
    _write_db(db, {
        "tests/test_a.py::test_f[a]|run": [(1, 2), (2, 3)],
        "tests/test_a.py::test_f[b]|run": [(1, 2), (2, 4)],
        "tests/test_a.py::test_f[c]|run": [(2, 3)],
        "tests/test_a.py::test_f[d]|run": [(2, 4)],
    })
    arcs = tpc.load_case_arcs(db)
    res = tpc.select_removable(arcs, set(arcs))
    statuses = sorted(st for st, _ in res.values())
    assert statuses == ["anchor", "removable", "removable", "unique"]
    removed = {n for n, (st, _) in res.items() if st == "removable"}
    kept_arcs = set().union(*(a for n, a in arcs.items() if n not in removed))
    assert set().union(*arcs.values()) == kept_arcs


def test_cli_limits_to_file_and_writes_tsv(tmp_path):
    db = tmp_path / ".coverage"
    _write_db(db, {
        "tests/test_a.py::test_f[a]|run": [(1, 2)],
        "tests/test_a.py::test_f[b]|run": [(1, 2)],
        "tests/test_b.py::test_h[a]|run": [(1, 2)],
        "tests/test_b.py::test_h[b]|run": [(1, 2)],
    })
    out = tmp_path / "out.tsv"
    assert tpc.main([str(db), "--file", "tests/test_b.py", "--out", str(out)]) == 0
    rows = out.read_text(encoding="utf-8").splitlines()
    assert rows[0].startswith("status\tnodeid")
    assert [r.split("\t")[1] for r in rows[1:]] == ["tests/test_b.py::test_h[a]", "tests/test_b.py::test_h[b]"]


def test_missing_or_line_only_data_fails_closed(tmp_path):
    with pytest.raises(FileNotFoundError):
        tpc.load_case_arcs(tmp_path / "absent")
    db = tmp_path / ".coverage"
    _write_db(db, {"tests/test_a.py::test_f|run": []}, has_arcs="0")
    with pytest.raises(ValueError, match="branch"):
        tpc.load_case_arcs(db)
