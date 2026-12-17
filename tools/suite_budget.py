"""Full-suite time budget checker and PERF_REGISTER.tsv recorder (FP16, stdlib only)."""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.suite_budget import main
    raise SystemExit(main())

import argparse
from datetime import datetime, timezone
import hashlib
import math
import os
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REGISTER = REPO_ROOT / "research" / "perf" / "PERF_REGISTER.tsv"

# Rule 28: no source found, chosen after seeing the measured suite on 2026-12-09
# (614 s, research/perf/testslim1d_report.md) plus about 45 % room; owner FP16 = (a).
SUITE_BUDGET_S = 900
SUITE_BUDGET_RULE28_RECORD = (
    "no source found, chosen after seeing the measured suite on 2026-12-09 "
    "(614 s, research/perf/testslim1d_report.md) plus about 45 % room; owner FP16 = (a)"
)
# Rule 28: no source found, chosen after seeing the measured suite on 2026-12-09
# (FIRST PRINCIPLE 11 / FP16 regression flag when more than 20 % slower than the newest
# same-box suite line in research/perf/PERF_REGISTER.tsv); owner FP16 = (a).
SLOWER_RATIO_THRESHOLD = 1.20

REFERENCE_MACHINE_TYPE = "e2-highcpu-16"
REFERENCE_WORKERS = 4
REFERENCE_BOX = f"{REFERENCE_MACHINE_TYPE}:n{REFERENCE_WORKERS}"

# technical: exit 3 notifies watchers of budget overrun without blocking merges; exit 2 fails closed on bad input/duplicates.
EXIT_OK, EXIT_ERROR, EXIT_OVER = 0, 2, 3

REGISTER_HEADER = (
    "date_utc", "package", "code_sha", "base_sha", "module", "step",
    "workload", "denominator", "base_wall_s", "head_wall_s", "cpu_s", "peak_rss_mib", "output_sha256",
)
SUITE_RESULT_RE = re.compile(
    r"^SUITE_RESULT status=(FULL|PARTIAL) passed=(\d+) failed=(\d+) skipped=(\d+) "
    r"errors=(\d+) collected=(\d+) wall_s=(\d+(?:\.\d+)?) base=([0-9a-f]+|unknown)(?:\s+.*)?$"
)
BOX_RE = re.compile(r"^([A-Za-z0-9._-]+):n(\d+)$")
SHA_RE = re.compile(r"^[0-9a-f]{7,64}$")


def parse_suite_result_text(raw: str) -> dict[str, object]:
    """Parse SUITE_RESULT from a line or run_suite.sh stdout; fail closed on malformed/PARTIAL input."""
    lines = [ln.strip() for ln in raw.splitlines() if ln.strip()]
    if not lines:
        raise ValueError("Empty SUITE_RESULT input")
    m = SUITE_RESULT_RE.match(lines[-1])
    if m is None:
        raise ValueError(f"Malformed SUITE_RESULT line: {lines[-1]!r}")
    status, base = m.group(1), m.group(8)
    passed, failed, skipped, errors, collected = (int(m.group(i)) for i in range(2, 7))
    wall_s = float(m.group(7))
    if not math.isfinite(wall_s) or wall_s < 0.0:
        raise ValueError(f"Invalid wall_s: {wall_s!r}")
    if status != "FULL":
        raise ValueError(f"Refusing non-FULL SUITE_RESULT status={status}")
    total = passed + failed + skipped + errors
    if collected <= 0 or collected != total:
        raise ValueError(f"Inconsistent SUITE_RESULT counts: collected={collected} != total={total}")
    return dict(status=status, passed=passed, failed=failed, skipped=skipped, errors=errors, collected=collected, wall_s=wall_s, base=base)


def load_suite_result(spec: str) -> dict[str, object]:
    if spec.startswith("SUITE_RESULT "):
        return parse_suite_result_text(spec)
    path = Path(spec)
    if not path.is_file():
        raise ValueError(f"SUITE_RESULT file not found: {path}")
    return parse_suite_result_text(path.read_text(encoding="utf-8"))


def _testcase_to_file(classname: str, name: str, repo_root: Path = REPO_ROOT) -> str:
    dotted = classname.strip() or name.strip()
    if not dotted:
        raise ValueError("JUnit testcase missing both classname and name")
    parts = dotted.split(".")
    if parts[0] == "tests" and len(parts) >= 2:
        for k in range(len(parts), 1, -1):
            rel = Path(*parts[:k]).with_suffix(".py")
            if (repo_root / rel).is_file():
                return rel.as_posix()
        return "/".join(parts[:2]) + ".py"
    return "/".join(parts) + ".py"


def parse_junit_timings(xml_path: Path, repo_root: Path = REPO_ROOT) -> dict[str, object]:
    """Read junit xml and return testcase count, total time, sha256, and per-file sums."""
    if not xml_path.is_file():
        raise ValueError(f"JUnit XML file not found: {xml_path}")
    raw = xml_path.read_bytes()
    if not raw.strip():
        raise ValueError(f"JUnit XML file is empty: {xml_path}")
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as exc:
        raise ValueError(f"Malformed JUnit XML {xml_path}: {exc}") from exc
    per_file: dict[str, list[float]] = {}
    total_cases, total_time_s = 0, 0.0
    for tc in root.iter("testcase"):
        total_cases += 1
        cls, name, raw_t = tc.attrib.get("classname", ""), tc.attrib.get("name", ""), tc.attrib.get("time")
        if raw_t is None:
            raise ValueError(f"JUnit testcase {cls}::{name} missing time attribute")
        try:
            sec = float(raw_t)
        except ValueError as exc:
            raise ValueError(f"Invalid testcase time {raw_t!r}") from exc
        if not math.isfinite(sec) or sec < 0.0:
            raise ValueError(f"Non-finite or negative testcase time {sec!r}")
        entry = per_file.setdefault(_testcase_to_file(cls, name, repo_root=repo_root), [0.0, 0.0])
        entry[0] += sec
        entry[1] += 1.0
        total_time_s += sec
    if total_cases == 0:
        raise ValueError(f"JUnit XML contains zero testcases: {xml_path}")
    ranked = sorted(((fp, v[0], int(v[1])) for fp, v in per_file.items()), key=lambda x: (-x[1], x[0]))
    return dict(total_cases=total_cases, total_time_s=total_time_s, sha256=hashlib.sha256(raw).hexdigest(), per_file=ranked)


def resolve_box(box: str | None = None, machine: str | None = None, workers: int | None = None) -> tuple[str | None, int | None, str]:
    if box is not None:
        m = BOX_RE.fullmatch(box.strip())
        return (m.group(1), int(m.group(2)), f"{m.group(1)}:n{int(m.group(2))}") if m else (None, None, box.strip() or "unknown")
    mach = (machine or os.environ.get("SUITE_BOX_MACHINE", "")).strip()
    if workers is None:
        raw_w = os.environ.get("SUITE_BOX_WORKERS", "").strip()
        if raw_w.isdigit():
            workers = int(raw_w)
    if not mach or workers is None or workers < 0:
        return None, None, "unknown"
    return mach, workers, f"{mach}:n{workers}"


def read_register_rows(register_path: Path) -> list[dict[str, str]]:
    if not register_path.exists():
        return []
    lines = [ln for ln in register_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if not lines:
        return []
    if tuple(lines[0].split("\t")) != REGISTER_HEADER:
        raise ValueError(f"Unexpected PERF_REGISTER.tsv header in {register_path}")
    rows = []
    for i, line in enumerate(lines[1:], start=2):
        parts = line.split("\t")
        if len(parts) != len(REGISTER_HEADER):
            raise ValueError(f"Malformed PERF_REGISTER.tsv line {i}: expected {len(REGISTER_HEADER)} cols, got {len(parts)}")
        rows.append(dict(zip(REGISTER_HEADER, parts)))
    return rows


def _denominator_box(denominator: str) -> str | None:
    for tok in denominator.split(";"):
        if tok.startswith("box="):
            return tok[4:]
    return None


def _denominator_loaded(denominator: str) -> bool:
    return any(tok == "loaded=1" for tok in denominator.split(";"))


def _format_cpu_s(raw: str | None) -> str:
    if raw is None or raw.strip() == "" or raw.strip() == "NA":
        return "NA"
    try:
        val = float(raw.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid --cpu-s value: {raw!r}") from exc
    if not math.isfinite(val) or val < 0.0:
        raise ValueError(f"Non-finite or negative --cpu-s value: {raw!r}")
    return f"{val:.2f}"


def newest_suite_wall_s(rows: list[dict[str, str]], box_label: str) -> float | None:
    found: float | None = None
    for row in rows:
        if row["module"] == "tests" and row["step"] == "full_suite" and row["workload"] == "full_suite":
            if _denominator_box(row["denominator"]) == box_label and not _denominator_loaded(row["denominator"]):
                val = float(row["head_wall_s"])
                if not math.isfinite(val) or val <= 0.0:
                    raise ValueError(f"Invalid head_wall_s in PERF_REGISTER.tsv: {row['head_wall_s']!r}")
                found = val
    return found


def evaluate_budget(suite_res: dict[str, object], junit_info: dict[str, object], *, machine: str | None,
                    workers: int | None, box_label: str, register_rows: list[dict[str, str]]) -> tuple[str, int]:
    _ = junit_info
    wall_s = float(suite_res["wall_s"])
    if machine != REFERENCE_MACHINE_TYPE or workers != REFERENCE_WORKERS:
        status, rc = "NOT_COMPARABLE", EXIT_OK
    elif wall_s > SUITE_BUDGET_S:
        status, rc = "OVER", EXIT_OVER
    else:
        status, rc = "OK", EXIT_OK
    prev = newest_suite_wall_s(register_rows, box_label) if box_label != "unknown" else None
    if prev is None:
        trend_part = "trend=NO_BASELINE"
    else:
        delta_pct = ((wall_s / prev) - 1.0) * 100.0
        trend = "SLOWER" if wall_s > prev * SLOWER_RATIO_THRESHOLD else "OK"
        trend_part = f"trend={trend} prev_wall_s={prev:.2f} delta_pct={delta_pct:+.1f}"
    return f"SUITE_BUDGET status={status} wall_s={wall_s:.2f} budget_s={SUITE_BUDGET_S} box={box_label} {trend_part}", rc


def _append_register_lines(register_path: Path, new_lines: list[str]) -> None:
    register_path.parent.mkdir(parents=True, exist_ok=True)
    if not register_path.exists() or register_path.stat().st_size == 0:
        register_path.write_text("\t".join(REGISTER_HEADER) + "\n" + "".join(ln + "\n" for ln in new_lines), encoding="utf-8")
        return
    with register_path.open("a", encoding="utf-8") as fh:
        for ln in new_lines:
            fh.write(ln + "\n")


def _format_row(values: dict[str, str]) -> str:
    return "\t".join(values[col] for col in REGISTER_HEADER)


def write_top10(junit_path: Path, register_path: Path, *, commit: str, package: str, base_sha: str,
                box_label: str, date_utc: str, loaded: bool = False, repo_root: Path = REPO_ROOT) -> list[str]:
    if not SHA_RE.fullmatch(commit):
        raise ValueError(f"Invalid commit SHA: {commit!r}")
    rows = read_register_rows(register_path)
    if any(r["workload"] == "full_suite" and r["step"] == "top10" and r["code_sha"] == commit for r in rows):
        raise ValueError(f"Duplicate top10 entries already exist in {register_path} for commit {commit}")
    info = parse_junit_timings(junit_path, repo_root=repo_root)
    loaded_suffix = ";loaded=1" if loaded else ""
    lines = [
        _format_row(dict(
            date_utc=date_utc, package=package, code_sha=commit, base_sha=base_sha,
            module=fp, step="top10", workload="full_suite",
            denominator=f"box={box_label};rank={rank};tests={n}{loaded_suffix}",
            base_wall_s="NA", head_wall_s=f"{sec:.2f}", cpu_s="NA",
            peak_rss_mib="NA", output_sha256=f"junit={info['sha256']}",
        ))
        for rank, (fp, sec, n) in enumerate(info["per_file"][:10], start=1)
    ]
    _append_register_lines(register_path, lines)
    return lines


def write_suite_record(suite_res: dict[str, object], junit_path: Path, register_path: Path, *, commit: str,
                       package: str, base_sha: str, box_label: str, date_utc: str,
                       cpu_s: str = "NA", peak_rss_mib: str = "NA", loaded: bool = False,
                       repo_root: Path = REPO_ROOT) -> str:
    if not SHA_RE.fullmatch(commit):
        raise ValueError(f"Invalid commit SHA: {commit!r}")
    cpu_col = _format_cpu_s(cpu_s)
    rows = read_register_rows(register_path)
    if any(r["module"] == "tests" and r["step"] == "full_suite" and r["workload"] == "full_suite"
           and r["code_sha"] == commit and _denominator_box(r["denominator"]) == box_label for r in rows):
        raise ValueError(f"Duplicate full_suite entry already exists in {register_path} for commit {commit} box {box_label}")
    info = parse_junit_timings(junit_path, repo_root=repo_root)
    prev = newest_suite_wall_s(rows, box_label) if box_label != "unknown" else None
    loaded_suffix = ";loaded=1" if loaded else ""
    line = _format_row(dict(
        date_utc=date_utc, package=package, code_sha=commit, base_sha=base_sha,
        module="tests", step="full_suite", workload="full_suite",
        denominator=(f"box={box_label};collected={suite_res['collected']};passed={suite_res['passed']};"
                     f"skipped={suite_res['skipped']};failed={suite_res['failed']};errors={suite_res['errors']};"
                     f"junit_sum_s={float(info['total_time_s']):.2f}{loaded_suffix}"),
        base_wall_s=f"{prev:.2f}" if prev is not None else "NA",
        head_wall_s=f"{float(suite_res['wall_s']):.2f}",
        cpu_s=cpu_col,
        peak_rss_mib=peak_rss_mib,
        output_sha256=f"junit={info['sha256']}",
    ))
    _append_register_lines(register_path, [line])
    return line


def _add_box_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--box", default=None)
    p.add_argument("--machine", default=None)
    p.add_argument("--workers", type=int, default=None)
    p.add_argument("--register", type=Path, default=DEFAULT_REGISTER)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="FP16 full-suite budget check and PERF_REGISTER recorder.")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_chk = sub.add_parser("check")
    p_chk.add_argument("--suite-result", required=True)
    p_chk.add_argument("--junit", type=Path, required=True)
    _add_box_args(p_chk)
    for name in ("top10", "record-suite"):
        p = sub.add_parser(name)
        if name == "record-suite":
            p.add_argument("--suite-result", required=True)
            p.add_argument("--cpu-s", default="NA")
            p.add_argument("--peak-rss-mib", default="NA")
        p.add_argument("--junit", type=Path, required=True)
        p.add_argument("--commit", required=True)
        p.add_argument("--package", default="full_suite")
        p.add_argument("--base-sha", default="NA")
        p.add_argument("--date", default=None)
        p.add_argument("--loaded", action="store_true", help="Mark measurement as taken on a loaded box (excluded from trend baseline).")
        _add_box_args(p)
    args = parser.parse_args(argv)
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    try:
        machine, workers, box_label = resolve_box(args.box, args.machine, args.workers)
        if args.cmd == "check":
            line, rc = evaluate_budget(
                load_suite_result(args.suite_result), parse_junit_timings(args.junit),
                machine=machine, workers=workers, box_label=box_label, register_rows=read_register_rows(args.register),
            )
            print(line)
            return rc
        if args.cmd == "top10":
            lines = write_top10(args.junit, args.register, commit=args.commit, package=args.package,
                                base_sha=args.base_sha, box_label=box_label, date_utc=args.date or today,
                                loaded=args.loaded)
            print(f"TOP10_WRITTEN count={len(lines)} commit={args.commit} register={args.register}")
            return EXIT_OK
        write_suite_record(load_suite_result(args.suite_result), args.junit, args.register, commit=args.commit,
                           package=args.package, base_sha=args.base_sha, box_label=box_label,
                           date_utc=args.date or today, cpu_s=args.cpu_s, peak_rss_mib=args.peak_rss_mib,
                           loaded=args.loaded)
        print(f"SUITE_RECORDED commit={args.commit} box={box_label} register={args.register}")
        return EXIT_OK
    except ValueError as exc:
        print(f"suite_budget.py: ERROR: {exc}", file=sys.stderr)
        return EXIT_ERROR

