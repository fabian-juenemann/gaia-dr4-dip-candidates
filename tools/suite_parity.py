"""Per-test outcome parity checker (FP16 point 3, stdlib only)."""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.suite_parity import main
    raise SystemExit(main())

import argparse
from pathlib import Path
import re
import subprocess
import sys
import xml.etree.ElementTree as ET


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SUITE_LISTS_DIR = REPO_ROOT / "research" / "suite_lists"
SHA_RE = re.compile(r"^[0-9a-f]{7,40}$")
FULL_SHA_RE = re.compile(r"^[0-9a-f]{40}$")

VALID_STATUSES = frozenset({"passed", "failed", "skipped", "error"})
_SEVERITY = {"passed": 0, "skipped": 1, "failed": 2, "error": 3}
# technical: exit 3 signals parity regression (newly failing, vanished, or newly skipped); exit 2 fails closed on bad input.
EXIT_OK, EXIT_ERROR, EXIT_PARITY_FAIL = 0, 2, 3


def extract_list_key_sha(list_path: Path) -> str:
    """Extract and validate the <sha> key from a stored list filename (<sha>.txt, 7..40 hex chars)."""
    if list_path.suffix != ".txt" or not SHA_RE.fullmatch(list_path.stem):
        raise ValueError(
            f"Stored outcome list filename must be <sha>.txt (7..40 lowercase hex chars), got: {list_path.name!r}"
        )
    return list_path.stem


def resolve_commit_sha(ref: str, *, repo_root: Path = REPO_ROOT) -> str:
    """Resolve a git commit ref/SHA to its full 40-char lowercase SHA; fail closed on invalid refs."""
    if not ref or not ref.strip():
        raise ValueError("Commit ref must be non-empty")
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "rev-parse", "--verify", f"{ref.strip()}^{{commit}}"],
        capture_output=True, text=True, check=False,
    )
    sha = proc.stdout.strip()
    if proc.returncode != 0 or not FULL_SHA_RE.fullmatch(sha):
        detail = proc.stderr.strip() or f"unexpected rev-parse output {sha!r}"
        raise ValueError(f"Cannot resolve commit ref {ref!r} in {repo_root}: {detail}")
    return sha


def resolve_merge_base(base_ref: str, head_ref: str = "HEAD", *, repo_root: Path = REPO_ROOT) -> str:
    """Compute git merge-base between base_ref and head_ref; fail closed if unavailable."""
    if not base_ref or not base_ref.strip() or not head_ref or not head_ref.strip():
        raise ValueError("Both base_ref and head_ref must be non-empty")
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "merge-base", base_ref.strip(), head_ref.strip()],
        capture_output=True, text=True, check=False,
    )
    sha = proc.stdout.strip()
    if proc.returncode != 0 or not FULL_SHA_RE.fullmatch(sha):
        detail = proc.stderr.strip() or f"unexpected merge-base output {sha!r}"
        raise ValueError(f"Cannot resolve git merge-base for base={base_ref!r} head={head_ref!r}: {detail}")
    return sha


def verify_base_key(list_path: Path, merge_base_sha: str) -> str:
    """Verify stored list filename SHA (full or 7..39-char short SHA) matches merge_base_sha."""
    if not FULL_SHA_RE.fullmatch(merge_base_sha):
        raise ValueError(f"Invalid full merge-base SHA: {merge_base_sha!r}")
    list_key = extract_list_key_sha(list_path)
    matched = (list_key == merge_base_sha) if len(list_key) == 40 else merge_base_sha.startswith(list_key)
    if not matched:
        raise ValueError(
            f"Stored list key {list_key!r} ({list_path.name}) does not match merge-base {merge_base_sha}"
        )
    return list_key


def stored_list_path(base_sha: str, *, out_dir: Path | None = None, repo_root: Path = REPO_ROOT) -> tuple[str, Path]:
    """Return (full_sha, <out_dir>/<full_sha>.txt), defaulting out_dir to <repo_root>/research/suite_lists."""
    full_sha = resolve_commit_sha(base_sha, repo_root=repo_root)
    target_dir = out_dir if out_dir is not None else (repo_root / "research" / "suite_lists")
    return full_sha, target_dir / f"{full_sha}.txt"


def parse_stored_list(list_path: Path) -> dict[str, str]:
    """Read research/suite_lists/<sha>.txt (<status>\\t<test_id>); fail closed on malformed rows."""
    if not list_path.is_file():
        raise ValueError(f"Stored outcome list not found: {list_path}")
    lines = [ln for ln in list_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if not lines:
        raise ValueError(f"Stored outcome list is empty: {list_path}")
    outcomes: dict[str, str] = {}
    for lineno, line in enumerate(lines, start=1):
        if "\t" not in line:
            raise ValueError(f"Malformed stored list line {lineno} in {list_path}: missing tab")
        status, test_id = line.split("\t", 1)
        if status not in VALID_STATUSES or not test_id.strip():
            raise ValueError(f"Invalid stored list line {lineno} in {list_path}: {line!r}")
        if test_id in outcomes and outcomes[test_id] != status:
            raise ValueError(f"Conflicting duplicate test id {test_id!r} in {list_path}")
        outcomes[test_id] = status
    return dict(sorted(outcomes.items()))


def parse_junit_outcomes(xml_path: Path) -> dict[str, str]:
    """Parse pytest junit xml into {test_id: status}; worst status wins on duplicate entries."""
    if not xml_path.is_file():
        raise ValueError(f"JUnit XML file not found: {xml_path}")
    raw = xml_path.read_bytes()
    if not raw.strip():
        raise ValueError(f"JUnit XML file is empty: {xml_path}")
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as exc:
        raise ValueError(f"Malformed JUnit XML {xml_path}: {exc}") from exc
    outcomes: dict[str, str] = {}
    for tc in root.iter("testcase"):
        cls = tc.attrib.get("classname", "")
        name = tc.attrib.get("name", "")
        key = f"{cls}::{name}" if cls else name
        if not key:
            raise ValueError(f"JUnit testcase missing classname and name in {xml_path}")
        if tc.find("error") is not None:
            status = "error"
        elif tc.find("failure") is not None:
            status = "failed"
        elif tc.find("skipped") is not None:
            status = "skipped"
        else:
            status = "passed"
        prev = outcomes.get(key)
        if prev is None or _SEVERITY[status] > _SEVERITY[prev]:
            outcomes[key] = status
    if not outcomes:
        raise ValueError(f"JUnit XML contains zero testcases: {xml_path}")
    return dict(sorted(outcomes.items()))


def compare_outcomes(base: dict[str, str], head: dict[str, str]) -> dict[str, list[str]]:
    """Compare stored base outcomes against head outcomes."""
    newly_failing = sorted(
        k for k, v in head.items()
        if v in ("failed", "error") and base.get(k) not in ("failed", "error")
    )
    vanished = sorted(k for k in base if k not in head)
    newly_skipped = sorted(
        k for k in base if base[k] != "skipped" and head.get(k) == "skipped"
    )
    new_tests = sorted(k for k in head if k not in base)
    return {
        "newly_failing": newly_failing,
        "vanished": vanished,
        "newly_skipped": newly_skipped,
        "new_tests": new_tests,
    }


def format_parity_report(diff: dict[str, list[str]], *, max_samples: int = 20, base_sha: str | None = None) -> str:
    nf, va, ns, nt = diff["newly_failing"], diff["vanished"], diff["newly_skipped"], diff["new_tests"]
    status = "FAIL" if (nf or va or ns) else "OK"
    base_part = f" base={base_sha}" if base_sha else ""
    out = [
        f"SUITE_PARITY status={status} newly_failing={len(nf)} vanished={len(va)} "
        f"newly_skipped={len(ns)} new={len(nt)}{base_part}"
    ]
    for label, items in (("NEWLY_FAILING", nf), ("VANISHED", va), ("NEWLY_SKIPPED", ns), ("NEW", nt)):
        for item in items[:max_samples]:
            out.append(f"  {label}: {item}")
        if len(items) > max_samples:
            out.append(f"  {label}: ... ({len(items) - max_samples} more)")
    return "\n".join(out)


def diff_stored_list_and_junit(
    list_path: Path,
    xml_path: Path,
    *,
    base_sha: str,
    head: str = "HEAD",
    repo_root: Path = REPO_ROOT,
    max_samples: int = 20,
) -> tuple[dict[str, list[str]], str, int]:
    merge_base = resolve_merge_base(base_sha, head, repo_root=repo_root)
    verify_base_key(list_path, merge_base)
    base = parse_stored_list(list_path)
    head_outcomes = parse_junit_outcomes(xml_path)
    diff = compare_outcomes(base, head_outcomes)
    report = format_parity_report(diff, max_samples=max_samples, base_sha=merge_base)
    rc = EXIT_PARITY_FAIL if (diff["newly_failing"] or diff["vanished"] or diff["newly_skipped"]) else EXIT_OK
    return diff, report, rc


def write_stored_list(xml_path: Path, out_path: Path) -> int:
    extract_list_key_sha(out_path)
    outcomes = parse_junit_outcomes(xml_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    body = "".join(f"{status}\t{test_id}\n" for test_id, status in sorted(outcomes.items()))
    try:
        with out_path.open("x", encoding="utf-8") as fh:
            fh.write(body)
    except FileExistsError as exc:
        raise ValueError(f"Refusing to overwrite existing stored outcome list: {out_path}") from exc
    return len(outcomes)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compare stored suite outcome list against head junit xml.")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_diff = sub.add_parser("diff-list", help="Compare stored list against head junit xml.")
    p_diff.add_argument("base_list", type=Path)
    p_diff.add_argument("head_junit", type=Path)
    p_diff.add_argument("--base-sha", required=True, help="Base commit ref/SHA to verify against git merge-base with --head.")
    p_diff.add_argument("--head", default="HEAD", help="Head commit ref/SHA (default: HEAD).")
    p_diff.add_argument("--repo", type=Path, default=REPO_ROOT, help="Git repository root for merge-base resolution.")
    p_diff.add_argument("--max-samples", type=int, default=20)
    p_write = sub.add_parser("write-list", help="Convert junit xml to create-only research/suite_lists/<base_sha>.txt.")
    p_write.add_argument("junit", type=Path)
    p_write.add_argument("--base-sha", required=True, help="Base commit ref/SHA; writes <out-dir>/<full_sha>.txt create-only.")
    p_write.add_argument("--out-dir", type=Path, default=None, help="Output directory (default: <repo>/research/suite_lists).")
    p_write.add_argument("--repo", type=Path, default=REPO_ROOT, help="Git repository root for commit SHA resolution.")
    args = parser.parse_args(argv)
    try:
        if args.cmd == "diff-list":
            _, report, rc = diff_stored_list_and_junit(
                args.base_list,
                args.head_junit,
                base_sha=args.base_sha,
                head=args.head,
                repo_root=args.repo,
                max_samples=args.max_samples,
            )
            print(report)
            return rc
        from tools.backup_manifest import refuse_upload_root
        refuse_upload_root(args.out_dir)
        _, out_path = stored_list_path(args.base_sha, out_dir=args.out_dir, repo_root=args.repo)
        count = write_stored_list(args.junit, out_path)
        print(f"WROTE_STORED_LIST count={count} path={out_path}")
        return EXIT_OK
    except ValueError as exc:
        print(f"suite_parity.py: ERROR: {exc}", file=sys.stderr)
        return EXIT_ERROR

