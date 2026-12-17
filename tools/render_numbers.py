"""Verify numbers in marked Markdown prose against local run products.

    python tools/render_numbers.py verify --run-dir D --registry REGISTRY PROSE [PROSE ...]

See docs/PROSE_NUMBERS.md for the registry and marker formats.

Legacy mode still fills {{NAME:dotted.path}} from JSON. With --check, the rendered
text must match OUT byte for byte.

    python tools/render_numbers.py TEMPLATE OUT --source NAME=PATH [--check]
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.render_numbers import main

    raise SystemExit(main())

import argparse
from decimal import Decimal
from fractions import Fraction
import json
import math
from pathlib import Path
import re
import sys

if __package__:
    from .run_class import require_release_manifest
else:
    from run_class import require_release_manifest

PLACEHOLDER = re.compile(r"\{\{([A-Za-z0-9_]+):([A-Za-z0-9_.\-]+)\}\}")
KEY = r"[a-z][a-z0-9_]*(?:[.-][a-z0-9_]+)*"
MARKER = re.compile(rf"<!-- num:(?P<key>{KEY})(?:@(?P<locale>en|de))? -->")
BEGIN = re.compile(r"<!-- numbers:begin(?:@(en|de))? -->")
END = "<!-- numbers:end -->"
BAD_CHARACTER = re.compile(r"\r(?!\n)|[^\x20-\x7eÄÖÜäöüßẞ\u2212\r\n]")
COMMENT_EDGE = re.compile(r"<!--|-->")
WORD = "A-Za-z0-9ÄÖÜäöüßẞ"
BAD_PROSE = re.compile(rf"[^ {WORD}\u2212.,!?:;'\"()/%+=#@&_\-]|&(?=[a-zA-Z#])"
                       rf"|(?<![{WORD}])_|_(?![{WORD}])")
HEADING = re.compile(r"#{1,6}(?: |$)")
# A paragraph or bullet starts with a word, quote, parenthesis or number.
# A leading decimal-integer label ending in "." or ")" is not a number here.
PROSE_START = re.compile(r"""[A-Za-zÄÖÜäöüßẞ("'!]|[-\u2212](?=[0-9])|(?!(?:[0-9]+[.)])(?: |$))[0-9]""")
TABLE_DELIMITER = re.compile(r":?-+:?")
LITERAL = r"[-\u2212]?[0-9]+(?:[.,][0-9]+)*"
SCAN = re.compile(rf"{LITERAL}|<!--")
# A claim is a whole space-delimited atom, optionally in plain parentheses.
# Punctuation ending the atom cannot join it to another atom after rendering.
CLAIM = re.compile(rf"(?<![^ ])(?P<paren>\()?(?P<literal>{LITERAL}){MARKER.pattern}"
                   r"(?(paren)\)[.,:;!?]?|[:;!?]?)(?= |$)")
NUMBER_FORMAT = {
    locale: re.compile(rf"[-\u2212]?(?:[0-9]+|[1-9][0-9]{{0,2}}(?:{re.escape(group)}[0-9]{{3}})+)"
                       rf"(?:{re.escape(point)}[0-9]+)?")
    for locale, group, point in (("en", ",", "."), ("de", ".", ","))
}
OPERATIONS = {
    "json_field": {"field"}, "parquet_rows": set(),
    "parquet_sum": {"column"}, "parquet_count": {"column", "equals"},
}


def reject_constant(name):
    raise ValueError(f"non-finite JSON constant {name} cannot become a number in prose")


def lookup(document, path):
    value = document
    for step in path.split("."):
        if isinstance(value, list) and step.isdigit() and int(step) < len(value):
            value = value[int(step)]
        elif isinstance(value, dict) and step in value:
            value = value[step]
        else:
            raise KeyError(path)
    if isinstance(value, (dict, list)) or value is None:
        raise ValueError(f"{path} is not a single value")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"{path} is not a finite number")
    return value


def show(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int) and abs(value) >= 1000:
        return f"{value:,}"
    return str(value)


def render(template, sources):
    missing = []

    def replace(match):
        name, path = match.groups()
        if name not in sources:
            missing.append(f"{name}:{path} (no source named {name})")
            return match.group(0)
        try:
            return show(lookup(sources[name], path))
        except (KeyError, ValueError) as exc:
            missing.append(f"{name}:{path} ({exc})")
            return match.group(0)

    text = PLACEHOLDER.sub(replace, template)
    if missing:
        raise ValueError("unresolved placeholders: " + "; ".join(missing))
    if "{{" in text:
        raise ValueError("a malformed placeholder remains")
    return text


def render_main(argv):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("template", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--source", action="append", default=[], metavar="NAME=PATH")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    sources = {}
    for item in args.source:
        name, sep, path = item.partition("=")
        if not sep or name in sources:
            parser.error(f"bad or repeated --source {item!r}")
        sources[name] = json.loads(Path(path).read_text(encoding="utf-8"), parse_constant=reject_constant)
    try:
        text = render(args.template.read_text(encoding="utf-8"), sources)
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 1
    if args.check:
        if not args.out.is_file() or args.out.read_bytes() != text.encode("utf-8"):
            print(f"{args.out} does not match its template and sources", file=sys.stderr)
            return 1
        return 0
    args.out.write_text(text, encoding="utf-8", newline="\n")
    return 0


def checked_file(path, root=None):
    def reject_credentials(candidate):
        for part in map(str.lower, candidate.parts):
            if (part in {".gcs-worker-key.json", "access_tokens.db", "auth.json", ".credentials.json"}
                    or part.startswith((".env", ".gcloud"))):
                raise ValueError("credential paths are not inputs to the number checker")

    reject_credentials(path)
    resolved = path.resolve()
    reject_credentials(resolved)
    if root is not None and not resolved.is_relative_to(root):
        raise ValueError("source resolves outside the run folder")
    if not resolved.is_file():
        raise ValueError(f"missing file or not a regular file: {path}")
    return resolved


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object,
                      parse_float=Decimal, parse_constant=reject_constant)


def nonblank(value):
    return isinstance(value, str) and bool(value.strip())


def read_registry(path):
    registry = read_json(checked_file(path))
    if not isinstance(registry, dict):
        raise ValueError("registry must be a JSON object keyed by claim name")
    for key, entry in registry.items():
        if not re.fullmatch(KEY, key):
            raise ValueError(f"invalid registry key {key!r}")
        fields = {"source", "stage", "denominator", "recompute"}
        if not isinstance(entry, dict) or entry.keys() != fields:
            raise ValueError(f"{key}: entry needs exactly source, stage, denominator and recompute")
        if not all(nonblank(entry[name]) for name in fields - {"recompute"}):
            raise ValueError(f"{key}: source, stage and denominator must be nonempty strings")
        operation = entry["recompute"]
        op = operation.get("op") if isinstance(operation, dict) else None
        if not isinstance(op, str) or op not in OPERATIONS or operation.keys() != OPERATIONS[op] | {"op"}:
            raise ValueError(f"{key}: invalid recompute expression")
        if "column" in operation and not nonblank(operation["column"]):
            raise ValueError(f"{key}: column must be a nonempty string")
        if "field" in operation and (not nonblank(operation["field"])
                                     or not all(nonblank(step) for step in operation["field"].split("."))):
            raise ValueError(f"{key}: field must be a dotted path with nonempty steps")
        source = Path(entry["source"])
        suffix = ".json" if op == "json_field" else ".parquet"
        if (source.is_absolute() or ".." in source.parts or ":" in entry["source"] or "\\" in entry["source"]
                or source.suffix.lower() != suffix):
            raise ValueError(f"{key}: source must be a relative {suffix} file inside the run folder")
    return registry


def parse_number(raw, locale):
    if not NUMBER_FORMAT[locale].fullmatch(raw):
        raise ValueError(f"invalid {locale} number format {raw!r}")
    raw = raw.replace("\u2212", "-")  # Convert only the explicitly allowed Unicode sign for Decimal.
    return Decimal(raw.replace(",", "") if locale == "en" else raw.replace(".", "").replace(",", "."))


def marked_claims(path):
    """Yield (registry key, printed value, location) for each marked numeric literal."""
    raw = checked_file(path).read_bytes()
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        prefix = raw[:exc.start].decode("utf-8")
        raise ValueError(f"{position(path, prefix, len(prefix))}: invalid UTF-8") from exc
    yield from scan_claims(text, path)


def position(path, text, offset):
    line = text.count("\n", 0, offset) + 1
    column = offset - text.rfind("\n", 0, offset)
    return f"{path}:{line}:{column}"


def mask_markers(line, label):
    """Keep columns stable while checking the text outside exact claim comments."""
    parts = []
    cursor = 0
    while edge := COMMENT_EDGE.search(line, cursor):
        marker = MARKER.match(line, edge.start())
        if marker is None:
            raise ValueError(f"{label}:{edge.start() + 1}: expected a well-formed number marker "
                             "or standalone section boundary")
        parts.extend((line[cursor:marker.start()], " " * len(marker[0])))
        cursor = marker.end()
    return "".join((*parts, line[cursor:])), bool(parts)


def prose_line(plain, label):
    """Classify a line in the restricted grammar, not in general Markdown."""
    cells = ()
    if not plain:
        return "blank", cells
    if plain.startswith("|"):
        row = plain.rstrip(" ")
        if len(row) < 2 or not row.endswith("|"):
            raise ValueError(f"{label}:1: a table row needs both outer pipes")
        cells = tuple(cell.strip(" ") for cell in row[1:-1].split("|"))
        kind = "delimiter" if all(TABLE_DELIMITER.fullmatch(cell) for cell in cells) else "row"
        plain = plain.replace("|", " ")
    elif HEADING.match(plain):
        kind = "heading"
    elif plain.startswith("- ") and PROSE_START.match(plain, 2):
        kind = "bullet"
    elif PROSE_START.match(plain):
        kind = "paragraph"
    else:
        raise ValueError(f"{label}:1: expected a column-one heading, paragraph, bullet or table row")
    if bad := BAD_PROSE.search(plain):
        raise ValueError(f"{label}:{bad.start() + 1}: expected plain text, found {bad[0]!r}")
    return kind, cells


def document_sections(text, path):
    """Validate the entire document before handing any lines to the claim scanner."""
    if bad := BAD_CHARACTER.search(text):
        raise ValueError(f"{position(path, text, bad.start())}: unsupported character U+{ord(bad[0]):04X}")

    sections = []
    section_locale = None
    found = False
    previous = "blank"
    table_width = 0
    for line_no, line in enumerate(text.replace("\r\n", "\n").split("\n"), 1):
        label = f"{path}:{line_no}"
        begin = BEGIN.fullmatch(line)
        if begin or line == END:
            if previous == "header":
                raise ValueError(f"{label}:1: expected a table delimiter row immediately after its header")
            if begin:
                if section_locale is not None:
                    raise ValueError(f"{label}: nested numbers section")
                section_locale = begin[1] or "en"
                found = True
            else:
                if section_locale is None:
                    raise ValueError(f"{label}: unmatched numbers section end")
                section_locale = None
            previous = "boundary"
            continue

        for sign in re.finditer("\u2212", line):
            start = sign.start()
            atom_start = start - 1 if start and line[start - 1] == "(" else start
            if (section_locale is None
                    or not (claim := CLAIM.match(line, atom_start))
                    or not NUMBER_FORMAT[section_locale].fullmatch(claim["literal"])):
                raise ValueError(f"{label}:{start + 1}: unsupported character U+2212 outside a plain numeric claim")

        plain, has_marker = mask_markers(line, label)
        if section_locale is None and has_marker:
            raise ValueError(f"{label}: number marker outside a section or malformed section boundary")
        kind, cells = prose_line(plain, label)
        # A table in this grammar is a header, delimiter and contiguous body.
        # Line kinds outside this production never participate in a table.
        if previous == "header" and kind != "delimiter":
            raise ValueError(f"{label}:1: expected a table delimiter row immediately after its header")
        if kind == "delimiter":
            if previous != "header":
                raise ValueError(f"{label}:1: table delimiter without a header")
            if len(cells) != table_width:
                raise ValueError(f"{label}:1: table delimiter needs {table_width} cells, got {len(cells)}")
        elif kind == "row":
            if previous in {"delimiter", "body"}:
                if len(cells) != table_width:
                    raise ValueError(f"{label}:1: table body row needs {table_width} cells, got {len(cells)}")
                kind = "body"
            elif previous in {"blank", "heading", "boundary"} and all(cells):
                kind, table_width = "header", len(cells)
            else:
                raise ValueError(f"{label}:1: table header needs nonempty cells and a block boundary")
        elif kind == "paragraph" and previous in {"bullet", "delimiter", "body"}:
            raise ValueError(f"{label}:1: a paragraph after a list or table needs a blank line")
        previous = kind
        if section_locale is not None:
            sections.append((line, section_locale, label))

    if previous == "header":
        raise ValueError(f"{label}:1: table header needs a delimiter row")
    if section_locale is not None or not found:
        raise ValueError(f"{path}: missing {'end of' if section_locale is not None else 'marked'} numbers section")
    return sections


def scan_claims(text, path):
    for line, section_locale, label in document_sections(text, path):
        cursor = 0
        while token := SCAN.search(line, cursor):
            start, end = token.span()
            location = f"{label}:{start + 1}"
            if token[0] == "<!--":
                raise ValueError(f"{location}: misplaced number marker")
            if MARKER.match(line, end) is None:
                raise ValueError(f"{location}: unmarked number {token[0]!r}")
            atom_start = start - 1 if start and line[start - 1] == "(" else start
            if not (claim := CLAIM.match(line, atom_start)):
                raise ValueError(f"{location}: a marker must follow a whole, standalone numeric literal")
            key, locale = claim["key"], claim["locale"]
            if locale is not None and locale != section_locale:
                raise ValueError(f"{location}: {key}: marker locale {locale} conflicts with section locale "
                                 f"{section_locale}")
            try:
                value = parse_number(claim["literal"], section_locale)
            except ValueError as exc:
                raise ValueError(f"{location}: {key}: {exc}") from exc
            yield key, value, location
            cursor = claim.end()


def numeric(value):
    if type(value) not in {int, float, Decimal}:
        raise ValueError("expected a number, not null, a boolean or text")
    result = Decimal(str(value)) if isinstance(value, float) else Decimal(value)
    if not result.is_finite():
        raise ValueError("expected a finite number")
    return result


def parquet_value(path, operation):
    # Keep JSON-only verification and the legacy renderer usable without PyArrow.
    import pyarrow as pa
    import pyarrow.parquet as pq

    op = operation["op"]
    with pq.ParquetFile(path) as parquet:
        if op == "parquet_rows":
            return parquet.metadata.num_rows
        column = operation["column"]
        schema = parquet.schema_arrow
        if schema.names.count(column) != 1:
            raise ValueError(f"expected exactly one Parquet column {column!r}")
        dtype = schema.field(column).type
        if pa.types.is_dictionary(dtype):
            dtype = dtype.value_type
        is_numeric = pa.types.is_integer(dtype) or pa.types.is_floating(dtype) or pa.types.is_decimal(dtype)
        if op == "parquet_sum" and not is_numeric:
            raise ValueError(f"{column!r}: sum requires a numeric column")
        if op == "parquet_count":
            expected = operation["equals"]
            if pa.types.is_integer(dtype):
                if type(expected) is not int:
                    raise ValueError(f"{column!r}: equals requires an integer")
                pa.scalar(expected, type=dtype)  # Reject values outside the column's range.
            elif is_numeric:
                expected = numeric(expected)
            elif not ((pa.types.is_boolean(dtype) and type(expected) is bool)
                      or ((pa.types.is_string(dtype) or pa.types.is_large_string(dtype)) and isinstance(expected, str))):
                raise ValueError(f"{column!r}: equals has an unsupported or mismatched type")
        result = 0
        for batch in parquet.iter_batches(columns=[column]):
            if batch.schema.names != [column]:
                raise ValueError(f"{column!r}: Parquet projection did not return exactly that top-level column")
            for value in batch.column(0).to_pylist():
                if value is None:
                    raise ValueError(f"{column!r}: nulls cannot be silently dropped")
                if is_numeric and not pa.types.is_integer(dtype):
                    value = numeric(value)
                if op == "parquet_sum":
                    result += Fraction(value) if isinstance(value, Decimal) else value
                else:
                    result += value == expected
        return result


def verify(run_dir, registry_path, prose):
    root = run_dir.resolve()
    if not root.is_dir():
        raise ValueError(f"missing run folder: {run_dir}")
    require_release_manifest(root)
    registry = read_registry(registry_path)
    claims = [claim for path in prose for claim in marked_claims(path)]
    for key, _, label in claims:
        if key not in registry:
            raise ValueError(f"{label}: unknown number key {key!r}")
    unused = registry.keys() - {key for key, _, _ in claims}
    if unused:
        raise ValueError("unused registry keys: " + ", ".join(sorted(unused)))
    values, documents = {}, {}
    for key, entry in registry.items():
        operation = entry["recompute"]
        try:
            path = checked_file(root / entry["source"], root)
            if operation["op"] == "json_field":
                if path not in documents:
                    documents[path] = read_json(path)
                values[key] = numeric(lookup(documents[path], operation["field"]))
            else:
                values[key] = parquet_value(path, operation)
        except (OSError, ValueError, KeyError, OverflowError, ImportError) as exc:
            raise ValueError(f"{key} [{entry['stage']}, denominator {entry['denominator']}, "
                             f"source {entry['source']}]: {exc}") from exc
    for key, printed, label in claims:
        computed = values[key]
        if printed != computed:
            entry = registry[key]
            raise ValueError(f"{label}: {key} mismatch: printed {printed}, recomputed {computed} "
                             f"[{entry['stage']}, denominator {entry['denominator']}, source {entry['source']}]")
    return len(registry), len(claims)


def verify_main(argv):
    parser = argparse.ArgumentParser(description="Verify all marked claims against a local run folder.")
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--registry", type=Path, required=True)
    parser.add_argument("prose", type=Path, nargs="+")
    args = parser.parse_args(argv)
    try:
        keys, claims = verify(args.run_dir, args.registry, args.prose)
    except (OSError, ValueError, RuntimeError) as exc:
        print(exc, file=sys.stderr)
        return 1
    print(f"Verified {claims} numeric occurrences for {keys} registry keys across {len(args.prose)} prose files.")
    return 0


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    return verify_main(argv[1:]) if argv and argv[0] == "verify" else render_main(argv)
