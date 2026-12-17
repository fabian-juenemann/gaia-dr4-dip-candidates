"""Generate the release package column documentation of Tables 12 and 13 and the README amendment list.

    python -B tools/release_columns.py --write    # rewrite both generated outputs
    python -B tools/release_columns.py --check    # exit 2 if either output is stale

Table 13 columns, units and meanings come from cat1.tables.COLUMNS (the table builder's schema). Table 12 columns
come from cat1.ai_review.CSV_FIELDS (the writer's header); their meanings are kept here, next to the generator,
keyed by those field names, and generation fails if a schema column has no entry or an entry has no column.
The README block lists the sections of docs/PREREGISTRATION.md labelled as made after seeing DR4 data or after
first results.
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.release_columns import main

    raise SystemExit(main())


import argparse
from pathlib import Path
import re
import sys

REPO = Path(__file__).resolve().parents[1]
from cat1 import ai_review, config as cfg, dr4_binary, tables

OUT = REPO / "release" / "package" / "COLUMNS_TABLES_12_13.md"
README = REPO / "release" / "package" / "README.md"
PREREG = REPO / "docs" / "PREREGISTRATION.md"
BEGIN, END = "### Begin generated amendments", "### End generated amendments"
TABLE12 = "12_ai_review_v1.csv"
ID = "decimal int64, exact string"
WRITER = "cat1/ai_review.py"


def _values(mapping):
    return ", ".join(f"`{value}`" for value in dict.fromkeys(v for v in mapping.values() if v))


PASS_DOCS = {
    "review_status": ("", "`done` (completed review decision), `record_missing` or `not_done`.", WRITER),
    "reviewer_model": ("", "Model that judged this pass, as recorded, or from the run script and owner statement.", WRITER),
    "reviewer_effort": ("", "Effort setting of that model.", WRITER),
    "model_evidence": ("", "Where reviewer_model comes from: " + ", ".join(f"`{e}`" for e in ai_review.EVIDENCE) + ".", WRITER),
    "effort_evidence": ("", "Where reviewer_effort comes from, same values as model_evidence.", WRITER),
    "review_timestamp_utc": ("UTC, ISO 8601", "Finish time of the review run, from the review metadata.", WRITER),
    "verdict": ("", f"Verdict of this pass, renamed: {_values(ai_review.VERDICTS)}. Historical label, decides no class.", WRITER),
    "review_rationale": ("", f"Redacted excerpt of the review rationale, at most {ai_review.EXCERPT_CHARS} characters.", WRITER),
    "rationale_file_sha256": ("hex SHA-256", "Hash of the full original rationale file.", WRITER),
    "review_input": ("", "What the model was given, where the run script establishes it.", WRITER),
    "review_input_evidence": ("", "`run_script` if review_input is established, else `none`.", WRITER),
    "record_origin": ("", "Which archive the review record came from.", WRITER),
    "verdict_check": ("", "`agree`, `not_comparable`, or the conflicts found between the withdrawn table, the record "
                      "metadata and the rationale text.", WRITER),
    "rationale_redacted": ("boolean", "True if credentials, local paths or logins were removed from the rationale.", WRITER),
    "rationale_redaction_count": ("count", "Number of redactions in the rationale.", WRITER),
    "missing_reason": ("", "Field-level reasons for every empty cell of this pass, or `none`.", WRITER),
}
PASS_NAMES = {"primary": "first (triage) pass", "secondary": "blind second pass"}
TABLE12_DOCS = {
    "table12_row_number": ("count", "Row number in withdrawn Table 12, starting at 1.", "withdrawn Table 12"),
    "gaia_dr4_source_id": (ID, "Gaia DR4 source identifier.", "withdrawn Table 12"),
    "packet_key": ("", "Key of the review packet matched to this row. Empty if no unique match.", WRITER),
    "match_status": ("", "`unique_source`, `unique_verdict_match`, `record_missing` or `ambiguous`.", WRITER),
    "old_primary_verdict": ("", f"First-pass verdict listed in withdrawn Table 12, renamed: {_values(ai_review.VERDICTS)}.", "withdrawn Table 12"),
    "old_secondary_verdict": ("", "Second-pass verdict listed in withdrawn Table 12, same values.", "withdrawn Table 12"),
    "old_final_tier": ("", f"Final tier of the withdrawn series, renamed: {_values(ai_review.TIERS)}. Historical, decides no class.", "withdrawn Table 12"),
    "old_verdict_missing_reason": ("", "Which listed verdicts are absent, or `none`.", WRITER),
    **{f"{p}_{field}": (unit, f"{PASS_NAMES[p].capitalize()}: {meaning}", origin)
       for p in ai_review.OLD_VERDICT for field, (unit, meaning, origin) in PASS_DOCS.items()},
    # ebcol1 descriptive DR4 binary columns: (unit, meaning, origin) from their one definition in cat1/dr4_binary.py.
    **dr4_binary.COLUMNS,
}


def _check(name, schema, docs):
    lacking = [column for column in schema if not str(docs.get(column, ("", ""))[1]).strip()]
    extra = [column for column in docs if column not in schema]
    if lacking or extra:
        raise ValueError(f"{name}: undocumented columns {lacking}, documentation without column {extra}")


def column_document():
    table13 = tables.COLUMNS[tables.TRANSITS]
    _check(tables.TRANSITS, list(table13), table13)
    _check(TABLE12, ai_review.CSV_FIELDS, TABLE12_DOCS)
    lines = [
        "# Columns of Tables 12 and 13, release v1.0.0", "",
        "Generated by `python -B tools/release_columns.py --write`; do not edit by hand.",
        f"Times are {cfg.TIME_SCALE}, in days. Gaia source and transit identifiers are 64-bit integers written as",
        "exact decimal strings: read them as int64 or text, never as floating point or through a spreadsheet.", "",
    ]
    for name, columns in ((TABLE12, {c: TABLE12_DOCS[c] for c in ai_review.CSV_FIELDS}),
                          (tables.TRANSITS, table13)):
        lines += [f"## `{name}`", "", "| Column | Unit | Meaning | Source |", "| --- | --- | --- | --- |"]
        lines += [f"| `{column}` | {unit or 'none'} | {meaning} | {origin} |"
                  for column, (unit, meaning, origin) in columns.items()]
        lines.append("")
    return "\n".join(lines)


LABEL = re.compile(r"after seeing (?:DR4|candidate) data|after first results|after DR4 access", re.I)
HEADING = re.compile(r"^(#{2,4}) (.+)$")


def labelled_sections(text):
    """Every PREREGISTRATION section whose heading or own body (up to the next heading) carries a label."""
    sections, stack = [], []
    for line in text.splitlines():
        match = HEADING.match(line)
        if match:
            level = len(match.group(1))
            while stack and stack[-1]["level"] >= level:
                stack.pop()
            section = {"level": level, "title": match.group(2).strip(), "labelled": bool(LABEL.search(line)),
                       "parent": stack[-1] if stack else None, "first": ""}
            stack.append(section)
            sections.append(section)
        elif stack:
            if not stack[-1]["first"] and line.strip():
                stack[-1]["first"] = line.strip()
            if LABEL.search(line):
                stack[-1]["labelled"] = True
    return [s for s in sections if s["labelled"]]


def amendment_lines(text):
    """One bullet per labelled PREREGISTRATION section at any heading level, indented under its nearest labelled
    ancestor; a heading without a date or topic ("Changes (continued)") takes its first body line."""
    lines = []
    for section in labelled_sections(text):
        depth, parent = 0, section["parent"]
        while parent:
            depth += parent["labelled"]
            parent = parent["parent"]
        title = section["title"] + (f": {section['first']}" if section["title"] == "Changes (continued)" else "")
        lines.append("  " * depth + f"- {title}")
    return lines


def readme_text(readme, prereg):
    head, sep, rest = readme.partition(BEGIN)
    _, sep2, tail = rest.partition(END)
    if not sep or not sep2:
        raise ValueError("README lacks the generated amendment markers")
    # The release number checker permits only column-one bullets in the README.
    return "\n".join([head + BEGIN, *(line.lstrip() for line in amendment_lines(prereg)), END + tail])


def outputs():
    return {
        OUT: column_document(),
        README: readme_text(README.read_text(encoding="utf-8"), PREREG.read_text(encoding="utf-8")),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    stale = []
    for path, text in outputs().items():
        if args.write:
            path.write_text(text, encoding="utf-8", newline="\n")
        elif not path.is_file() or path.read_text(encoding="utf-8") != text:
            stale.append(path)
    for path in stale:
        print(f"ERROR stale: {path.relative_to(REPO)}; run tools/release_columns.py --write", file=sys.stderr)
    return 2 if stale else 0

