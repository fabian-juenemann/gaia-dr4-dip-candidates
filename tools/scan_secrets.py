"""Scan files for credentials. Prints rule, path and line number only, never the matched text.

python -B tools/scan_secrets.py ROOT [--exclude GLOB ...] [--include-03] [--json OUT]
Exit code 0: no finding or read error, 1: findings or unreadable paths.
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.scan_secrets import main

    raise SystemExit(main())

import argparse
import hashlib
import json
import re
from collections import Counter
from pathlib import Path

if __package__:
    from .backup_manifest import open_regular, safe_files, write_lines
else:
    from backup_manifest import open_regular, safe_files, write_lines

RULES = {
    "google_access_token": rb"ya29\.[A-Za-z0-9_\-]{20,}",
    "google_refresh_token": rb"\b1//0[A-Za-z0-9_\-]{30,}",
    "google_api_key": rb"AIza[0-9A-Za-z_\-]{35}",
    "google_oauth_secret": rb"GOCSPX-[A-Za-z0-9_\-]{20,}",
    "private_key_block": rb"-----BEGIN (?:[A-Z0-9 ]+ )?PRIVATE KEY(?: BLOCK)?-----",
    "github_token": rb"gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,}",
    "openai_or_anthropic_key": rb"\bsk-(?:proj-|ant-|svcacct-)?[A-Za-z0-9_\-]{24,}",
    "aws_key": rb"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b",
    "slack_token": rb"xox[baprs]-[A-Za-z0-9\-]{10,}",
    "jwt": rb"\beyJ[A-Za-z0-9_\-]{10,}\.eyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}",
    "url_credentials": rb"[a-z][a-z0-9+.\-]*://[^/\s:@\"']{1,64}:[^/\s@\"']{6,}@[a-z0-9]",
    "bearer_header": rb"(?i)authorization[\"']?\s*[:=]\s*[\"']?(?:bearer|basic)\s+[A-Za-z0-9_\-.=+/]{20,}",
    "assigned_secret": (
        rb"(?i)\b[a-z0-9_]*(?:api_?key|access_?token|auth_?token|refresh_?token|client_?secret|password|passwd|zenodo_?token)"
        rb"[\"']?\s*[:=]\s*[\"']?[A-Za-z0-9_\-./+=]{16,}[\"']?"
    ),
    "zenodo_query_token": rb"(?i)[?&]access_token=[A-Za-z0-9]{20,}",
}
COMPILED = {k: re.compile(v) for k, v in RULES.items()}
SKIP_SUFFIX = {".parquet", ".png", ".zip", ".gz", ".npy", ".npz", ".pdf", ".fits", ".pyd", ".dll", ".exe"}


def scan_bytes(data):
    """Yield (rule, line_number, short_hash_of_match)."""
    for rule, rx in COMPILED.items():
        for m in rx.finditer(data):
            yield rule, data.count(b"\n", 0, m.start()) + 1, hashlib.sha256(m.group()).hexdigest()[:10]


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("root", type=Path)
    ap.add_argument("--exclude", action="append", default=[])
    ap.add_argument("--include-03", action="store_true", help="scan private conversation history")
    ap.add_argument("--json", type=Path)
    a = ap.parse_args(argv)
    root = a.root.absolute()
    found, n, binary_skipped, skipped, unreadable = [], 0, 0, [], []
    for path, rel in safe_files(root, a.exclude, skipped=skipped, unreadable=unreadable, include_03=a.include_03):
        if path.suffix.lower() in SKIP_SUFFIX:
            binary_skipped += 1
            continue
        try:
            with open_regular(root, rel, a.include_03) as source:
                data = source.read()
        except (OSError, ValueError) as exc:
            unreadable.append((rel, str(exc)))
            continue
        n += 1
        found += [dict(path=rel, rule=r, line=ln, match_sha256_10=h) for r, ln, h in scan_bytes(data)]
    result = dict(files_scanned=n, binary_files_skipped=binary_skipped,
                  skipped_paths=[dict(path=p, reason=r) for p, r in skipped], unreadable=[p for p, _ in unreadable],
                  rules=sorted(RULES), findings=found)
    if a.json:
        write_lines(a.json, [json.dumps(result, indent=1)])
    print(f"scanned {n} files, skipped {binary_skipped} binary files and {len(skipped)} excluded paths, "
          f"unreadable {len(unreadable)}, findings {len(found)}")
    for (path, rule), k in Counter((f["path"], f["rule"]) for f in found).most_common(60):
        print(f"  {rule:26s} x{k:<5d} {path}")
    return 1 if found or unreadable else 0
