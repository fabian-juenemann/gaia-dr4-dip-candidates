"""ATX heading helper confined strictly to non-receipt Markdown section checks in tests.

Do NOT use this module for any receipt check. Receipt checks MUST use generated
receipt files verified byte for byte by `tools/event_log_receipt_blocks.py`.

Rule 28 disclosure (offline check 2026-12-08):
No Markdown or CommonMark specification was opened offline (checked repository, /work/venv,
and /usr/share/doc; no local copy installed and no network access). No specification
section numbers or rules are cited from memory. The four syntax constants below were
chosen after seeing DR4 repository documentation for non-receipt test section extraction
only.
"""

from dataclasses import dataclass
import re


# Maximum leading column indent before an ATX heading or fence is treated as indented code.
# No source opened offline (2026-12-08 check of repository, /work/venv, /usr/share/doc;
# no network access); chosen after seeing DR4 repository documentation for non-receipt checks.
MAX_INDENT_COLS = 3

# Column width of a tab stop when computing leading indentation.
# No source opened offline (2026-12-08 check of repository, /work/venv, /usr/share/doc;
# no network access); chosen after seeing DR4 repository documentation for non-receipt checks.
TAB_STOP = 4

# Maximum ATX heading level (# through ######).
# No source opened offline (2026-12-08 check of repository, /work/venv, /usr/share/doc;
# no network access); chosen after seeing DR4 repository documentation for non-receipt checks.
MAX_HEADING_LEVEL = 6

# Minimum backtick or tilde run length for a fenced code block delimiter.
# No source opened offline (2026-12-08 check of repository, /work/venv, /usr/share/doc;
# no network access); chosen after seeing DR4 repository documentation for non-receipt checks.
MIN_FENCE_LEN = 3

_ATX_RE = re.compile(rf"(#{{1,{MAX_HEADING_LEVEL}}})(?:[ \t]+(.*)|[ \t]*)$")
_FENCE_OPEN_RE = re.compile(rf"(`{{{MIN_FENCE_LEN},}}|~{{{MIN_FENCE_LEN},}})(.*)$")
_FENCE_CLOSE_RE = re.compile(rf"(`{{{MIN_FENCE_LEN},}}|~{{{MIN_FENCE_LEN},}})[ \t]*$")


@dataclass(frozen=True)
class AtxHeading:
    level: int
    text: str
    line_index: int


def split_markdown_lines(markdown: str) -> list[str]:
    return markdown.replace("\r\n", "\n").replace("\r", "\n").split("\n")


def _leading_indent(line: str) -> tuple[int, int]:
    col = 0
    idx = 0
    while idx < len(line) and line[idx] in (" ", "\t"):
        col = (col + TAB_STOP - (col % TAB_STOP)) if line[idx] == "\t" else col + 1
        idx += 1
    return col, idx


def _opening_fence(rest: str) -> tuple[str, int] | None:
    match = _FENCE_OPEN_RE.match(rest)
    if match is None:
        return None
    fence, info = match.group(1), match.group(2)
    if fence[0] == "`" and "`" in info:
        return None
    return fence[0], len(fence)


def _is_closing_fence(rest: str, fence_char: str, fence_len: int) -> bool:
    match = _FENCE_CLOSE_RE.match(rest)
    return match is not None and match.group(1)[0] == fence_char and len(match.group(1)) >= fence_len


def parse_atx_heading_line(line: str) -> tuple[int, str] | None:
    """Parse one non-fenced line as an ATX heading, or return None."""
    col, idx = _leading_indent(line)
    if col > MAX_INDENT_COLS:
        return None
    match = _ATX_RE.match(line[idx:])
    if match is None:
        return None
    level = len(match.group(1))
    content = (match.group(2) or "").strip(" \t")
    if content.endswith("#"):
        stripped = content.rstrip("#")
        if not stripped or stripped[-1] in (" ", "\t"):
            content = stripped.rstrip(" \t")
    return level, content


def _scan_document(markdown: str) -> tuple[list[str], list[AtxHeading], list[bool]]:
    lines = split_markdown_lines(markdown)
    headings: list[AtxHeading] = []
    fenced_mask: list[bool] = [False] * len(lines)
    fence: tuple[str, int] | None = None
    for idx, line in enumerate(lines):
        col, offset = _leading_indent(line)
        rest = line[offset:]
        if fence is not None:
            fenced_mask[idx] = True
            if col <= MAX_INDENT_COLS and _is_closing_fence(rest, fence[0], fence[1]):
                fence = None
            continue
        if col <= MAX_INDENT_COLS:
            opened = _opening_fence(rest)
            if opened is not None:
                fenced_mask[idx] = True
                fence = opened
                continue
            parsed = parse_atx_heading_line(line)
            if parsed is not None:
                headings.append(AtxHeading(level=parsed[0], text=parsed[1], line_index=idx))
    return lines, headings, fenced_mask


def parse_atx_headings(markdown: str) -> list[AtxHeading]:
    """Return all ATX headings outside fenced and indented code blocks (non-receipt checks only)."""
    _, headings, _ = _scan_document(markdown)
    return headings


def extract_section_lines(
    markdown: str,
    heading: str,
    *,
    end_heading: str | None = None,
    exclude_fenced: bool = False,
) -> list[str]:
    """Return lines under a unique ATX heading; raises ValueError on missing/duplicate headings."""
    target = parse_atx_heading_line(heading)
    if target is None:
        raise ValueError(f"Expected a valid ATX heading, got {heading!r}")
    lines, headings, fenced_mask = _scan_document(markdown)
    matches = [h for h in headings if (h.level, h.text) == target]
    if len(matches) != 1:
        raise ValueError(f"Expected exactly one section heading {heading!r}, found {len(matches)}")
    start_heading = matches[0]
    start_line = start_heading.line_index + 1
    end_line = next(
        (h.line_index for h in headings if h.line_index > start_heading.line_index and h.level <= start_heading.level),
        len(lines),
    )
    if end_heading is not None:
        end_target = parse_atx_heading_line(end_heading)
        if end_target is None:
            raise ValueError(f"Expected a valid end ATX heading, got {end_heading!r}")
        end_matches = [
            h for h in headings
            if start_heading.line_index < h.line_index < end_line and (h.level, h.text) == end_target
        ]
        if len(end_matches) != 1:
            raise ValueError(
                f"Expected exactly one end section heading {end_heading!r} under {heading!r}, found {len(end_matches)}"
            )
        end_line = end_matches[0].line_index
    if exclude_fenced:
        return [lines[i] for i in range(start_line, end_line) if not fenced_mask[i]]
    return lines[start_line:end_line]


def extract_section(
    markdown: str,
    heading: str,
    *,
    end_heading: str | None = None,
    exclude_fenced: bool = False,
) -> str:
    """Return the body text under a unique ATX heading (non-receipt checks only)."""
    return "\n".join(extract_section_lines(markdown, heading, end_heading=end_heading, exclude_fenced=exclude_fenced))
