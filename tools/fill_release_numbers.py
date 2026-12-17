"""Fill {{NAME}} placeholders in release prose from exactly one source file each.

    python -B tools/fill_release_numbers.py --map release/package/numbers_map.toml \
        [--run-dir RUN] TEMPLATE OUT          # write OUT, exit 2 on any problem
    python -B tools/fill_release_numbers.py --map MAP [--run-dir RUN] TEMPLATE --check OUT
                                                 # OUT must equal the rendering byte for byte
    python -B tools/fill_release_numbers.py --map MAP [--run-dir RUN] TEMPLATE --dry
                                                 # list every placeholder and what is missing

Every placeholder in TEMPLATE needs a [placeholders.NAME] entry with source, kind, stage and denominator.
An entry under [pending.NAME] names a number that has no source yet (it arrives after H6); fill mode
refuses it. Exit 2 on an unmapped placeholder, a pending placeholder, a missing source, a malformed entry,
a pinned value (expect) that differs from the recomputed one, a --check mismatch, or a rendering that still holds an
unfilled marker (TODO, a {{...}} placeholder or an <angle> placeholder such as <date>) in its visible text, that is
outside <!-- --> comment spans, or a where condition that matches zero rows or items in an entry without
allow_zero = true (readmefix1, r644 LOW 2: a typo in a where value must not render as a quiet 0). csv_rows and tsv_rows
with list_column (format = "text") render the values of that column of the matching rows, in file order, each in
backticks and joined by ", ". Nothing is guessed.
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.fill_release_numbers import main

    raise SystemExit(main())


import argparse
import csv
import importlib
import json
from pathlib import Path
import re
import sys
import tomllib

REPO = Path(__file__).resolve().parents[1]
PLACEHOLDER = re.compile(r"\{\{([A-Z][A-Z0-9_]*)\}\}")
KINDS = {"py_const", "json", "json_count", "csv_rows", "tsv_rows", "parquet_rows"}
ROOTS = {"repo", "run"}
FORMATS = {"int", "text"}
REQUIRED = ("source", "kind", "stage", "denominator")
# r617 M1: a rendered release text must hold no open marker. technical: the three marker forms used in release/package
# today (TODO, double braces, <lowercase> such as <date>); it only stops the fill, it never writes a value.
UNFILLED = re.compile(r"\bTODO\b|\{\{|\}\}|<[a-z][a-z0-9_ -]*>")
# r624 M1: <!-- --> comment spans are not visible release text; they are blanked (line numbers kept) before the scan.
# An unclosed <!-- matches nothing, so its text is still scanned.
COMMENT = re.compile(r"<!--.*?-->", re.S)


class FillError(Exception):
    pass


class MissingSource(FillError):
    pass


def load_map(path):
    try:
        data = tomllib.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise FillError(f"cannot read map {path}: {exc}") from exc
    mapped, pending = data.get("placeholders", {}), data.get("pending", {})
    for name in set(mapped) & set(pending):
        raise FillError(f"{name}: both mapped and pending")
    for name, entry in mapped.items():
        lacking = [key for key in REQUIRED if not str(entry.get(key, "")).strip()]
        if lacking:
            raise FillError(f"{name}: missing {', '.join(lacking)}")
        if entry["kind"] not in KINDS or entry.get("root", "repo") not in ROOTS \
                or entry.get("format", "int") not in FORMATS:
            raise FillError(f"{name}: unknown kind, root or format")
        if entry["kind"] in ("py_const", "json", "json_count") and not str(entry.get("path", "")).strip():
            raise FillError(f"{name}: kind {entry['kind']} needs path")
        if entry["kind"] == "py_const" and entry.get("root", "repo") != "repo":
            raise FillError(f"{name}: py_const reads repo modules only, root must be repo")
        where = entry.get("where")
        # r28disc: csv_rows and tsv_rows also take a list of conditions, all of which must hold (AND).
        conditions = where if isinstance(where, list) and entry["kind"] in ("csv_rows", "tsv_rows") else [where]
        if where is not None and not (conditions and all(isinstance(c, dict) and {"column", "equals"} <= set(c)
                                                         for c in conditions)):
            raise FillError(f"{name}: where needs column and equals")
        if isinstance(where, dict) and "allowed" in where and where["equals"] not in where["allowed"]:
            raise FillError(f"{name}: where equals {where['equals']!r} is not in its allowed set")
        if not isinstance(entry.get("allow_zero", False), bool):
            raise FillError(f"{name}: allow_zero must be true or false")
        if "list_column" in entry and (entry["kind"] not in ("csv_rows", "tsv_rows")
                                       or entry.get("format") != "text"
                                       or not str(entry["list_column"]).strip()):
            raise FillError(f"{name}: list_column needs kind csv_rows or tsv_rows and format text")
    for name, entry in pending.items():
        if not str(entry.get("reason", "")).strip():
            raise FillError(f"{name}: pending entry without reason")
    return mapped, pending


def source_path(entry, run_dir):
    if entry.get("root", "repo") == "run":
        if run_dir is None:
            raise MissingSource(f"source {entry['source']} needs --run-dir")
        base = Path(run_dir)
    else:
        base = REPO
    path = base / entry["source"]
    if not path.is_file():
        raise MissingSource(f"missing source {path}")
    return path


def dotted(value, path, label):
    for step in path.split("."):
        try:
            value = value[int(step)] if isinstance(value, (list, tuple)) else value[step]
        except (KeyError, IndexError, ValueError, TypeError) as exc:
            raise FillError(f"{label}: path {path!r} not found") from exc
    return value


def json_count(data, entry, label):
    """Count the items at path ("*" walks every element of a list) whose where.column equals where.equals. An item
    without that column fails: a missing mark never counts as zero. With where.allowed (r617 M2) every value must be
    one of the listed exact values; any other value, null included, fails instead of counting as "not equal"."""
    items = [data]
    for step in entry["path"].split("."):
        if step == "*":
            if not all(isinstance(item, list) for item in items):
                raise FillError(f"{label}: path {entry['path']!r}: '*' on a non-list")
            items = [element for item in items for element in item]
        else:
            items = [dotted(item, step, label) for item in items]
    if not all(isinstance(item, list) for item in items):
        raise FillError(f"{label}: path {entry['path']!r} does not end at a list")
    items = [element for item in items for element in item]
    where = entry.get("where")
    if not where:
        return len(items)
    lacking = sum(1 for item in items if not isinstance(item, dict) or where["column"] not in item)
    if lacking:
        raise FillError(f"{label}: {lacking} of {len(items)} items lack {where['column']!r}; a missing value never "
                        f"counts, record it in the source first")
    allowed = where.get("allowed")
    if allowed is not None:
        bad = sorted({repr(item[where["column"]]) for item in items if item[where["column"]] not in allowed})
        if bad:
            raise FillError(f"{label}: {where['column']!r} values {', '.join(bad)} not in the allowed set {allowed}")
    return sum(1 for item in items if item[where["column"]] == where["equals"])


def delimited_rows(path, entry, delimiter):
    where = entry.get("where") or []
    conditions = where if isinstance(where, list) else [where]
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle, delimiter=delimiter)
        listed = entry.get("list_column")
        for column in [c["column"] for c in conditions] + ([listed] if listed else []):
            if column not in (reader.fieldnames or ()):
                raise FillError(f"{path}: no column {column!r}")
        # Cells stay strings, so 64-bit IDs are never read as float.
        matching = [row for row in reader if all(row[c["column"]] == c["equals"] for c in conditions)]
    return [row[listed] for row in matching] if listed else len(matching)


def parquet_rows(path, entry):
    import pyarrow.parquet as pq

    where = entry.get("where")
    if not where:
        return pq.ParquetFile(path).metadata.num_rows
    try:
        column = pq.read_table(path, columns=[where["column"]]).column(0).to_pylist()
    except (KeyError, ValueError) as exc:
        raise FillError(f"{path}: no column {where['column']!r}") from exc
    return sum(1 for value in column if value == where["equals"])


def resolve(name, entry, run_dir):
    """A truncated, corrupt or unreadable source becomes a FillError (exit 2), never a traceback."""
    from pyarrow.lib import ArrowException

    try:
        return _resolve(name, entry, run_dir)
    except (OSError, ValueError, ArrowException) as exc:
        raise FillError(f"{name}: cannot read {entry['source']}: {type(exc).__name__}: {exc}".splitlines()[0]) from exc


def _resolve(name, entry, run_dir):
    path = source_path(entry, run_dir)
    kind = entry["kind"]
    if kind == "py_const":
        relative = path.resolve().relative_to(REPO).with_suffix("")
        module = importlib.import_module(".".join(relative.parts))
        attr, _, rest = entry["path"].partition(".")
        if not hasattr(module, attr):
            raise FillError(f"{name}: {path} has no {attr}")
        value = dotted(getattr(module, attr), rest, name) if rest else getattr(module, attr)
    elif kind == "json":
        try:
            value = dotted(json.loads(path.read_text(encoding="utf-8")), entry["path"], name)
        except json.JSONDecodeError as exc:
            raise FillError(f"{name}: {path} is not JSON") from exc
        if value is None:
            raise FillError(f"{name}: value is missing at {entry['path']!r} in {path}")
    elif kind == "json_count":
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise FillError(f"{name}: {path} is not JSON") from exc
        value = json_count(data, entry, name)
    elif kind == "csv_rows":
        value = delimited_rows(path, entry, ",")
    elif kind == "tsv_rows":
        value = delimited_rows(path, entry, "\t")
    else:
        value = parquet_rows(path, entry)
    # readmefix1 (r644 LOW 2): a where that matches nothing stops, unless the map entry declares a real zero.
    if entry.get("where") and not value and not entry.get("allow_zero", False):
        raise FillError(f"{name}: where matches zero rows in {path}; check the condition values or set allow_zero = true "
                        f"where a zero is expected")
    if isinstance(value, list):
        value = ", ".join(f"`{item}`" for item in value)
    if entry.get("format", "int") == "int":
        if not isinstance(value, int) or isinstance(value, bool):
            raise FillError(f"{name}: value {value!r} from {path} is not an integer")
        text = f"{value:,}"
    else:
        text = str(value)
    if "expect" in entry and str(entry["expect"]) != text:
        raise FillError(f"{name}: mismatch, {path} gives {text}, map pins {entry['expect']}")
    return text


def survey(template, mapped, pending, run_dir):
    """Return (values, problems) for every placeholder in template order."""
    values, problems = {}, []
    for name in dict.fromkeys(PLACEHOLDER.findall(template)):
        if name in pending:
            entry = pending[name]
            location = f" ({entry['source']}:{entry['field']})" if "source" in entry and "field" in entry else ""
            problems.append((name, "PENDING", entry["reason"] + location))
        elif name not in mapped:
            problems.append((name, "UNMAPPED", "no entry in the map"))
        else:
            try:
                values[name] = resolve(name, mapped[name], run_dir)
            except FillError as exc:
                problems.append((name, "MISSING_SOURCE" if isinstance(exc, MissingSource) else "ERROR", str(exc)))
    return values, problems


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("template", type=Path)
    parser.add_argument("out", type=Path, nargs="?")
    parser.add_argument("--map", type=Path, required=True)
    parser.add_argument("--run-dir", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry", action="store_true", help="list placeholders and what is missing; write nothing")
    mode.add_argument("--check", type=Path, help="compare an existing rendering byte for byte")
    args = parser.parse_args(argv)
    try:
        mapped, pending = load_map(args.map)
        template = args.template.read_text(encoding="utf-8")
    except (FillError, OSError, ValueError) as exc:
        print(f"ERROR {exc}".splitlines()[0], file=sys.stderr)
        return 2
    values, problems = survey(template, mapped, pending, args.run_dir)
    if args.dry:
        for name, value in values.items():
            entry = mapped[name]
            print(f"OK\t{name}\t{value}\t{entry['source']}\t{entry['stage']}\t{entry['denominator']}")
        for name, status, why in problems:
            print(f"{status}\t{name}\t\t{why}")
        print(f"{len(values)} filled, {len(problems)} missing")
        return 0
    if not problems:
        rendered = PLACEHOLDER.sub(lambda match: values[match.group(1)], template)
        visible = COMMENT.sub(lambda span: "\n" * span[0].count("\n"), rendered)
        hits = [(n, match[0]) for n, line in enumerate(visible.splitlines(), start=1) if (match := UNFILLED.search(line))]
        if hits:
            problems.append(("TEXT", "UNFILLED", f"{len(hits)} lines still hold TODO or a placeholder, first at line "
                                                 f"{hits[0][0]}: {hits[0][1]!r}"))
    if args.out is None and args.check is None:
        print("ERROR give OUT, --check OUT or --dry", file=sys.stderr)
        return 2
    if problems:
        for name, status, why in problems:
            print(f"ERROR {status} {name}: {why}", file=sys.stderr)
        return 2
    if args.check is not None:
        if not args.check.is_file() or args.check.read_bytes() != rendered.encode("utf-8"):
            print(f"ERROR mismatch: {args.check} differs from the rendering", file=sys.stderr)
            return 2
        return 0
    args.out.write_text(rendered, encoding="utf-8", newline="\n")
    return 0

