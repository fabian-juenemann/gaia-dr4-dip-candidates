"""List where DOIs and record numbers of the withdrawn Zenodo series still occur locally.

python -B tools/list_old_dois.py ROOT --out docs/OLD_DOI_OCCURRENCES.tsv [--exclude GLOB ...]
Writes path, record, number of hits and first line. Never writes the surrounding text.
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.list_old_dois import main

    raise SystemExit(main())

import argparse
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

if __package__:
    from .backup_manifest import open_regular, record_path, safe_files, write_lines
    from .scan_secrets import SKIP_SUFFIX
else:
    from backup_manifest import open_regular, record_path, safe_files, write_lines
    from scan_secrets import SKIP_SUFFIX

RX = re.compile(
    rb"(?i)(?:zenodo\.|zenodo\.org/(?:api/)?(?:records?|uploads?|deposit/depositions?|deposit(?:ions?)?"
    rb"|doi/10\.5281/zenodo)[/.])(\d{7,9})(?!\d)"
)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("root", type=Path)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--exclude", action="append", default=[])
    a = ap.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(a.out)
    root = a.root.absolute()
    total, files, rows = Counter(), defaultdict(int), ["path\tzenodo_record\thits\tfirst_line"]
    skipped, unreadable = [], []
    for path, rel in safe_files(root, a.exclude, skipped=skipped, unreadable=unreadable):
        if path.suffix.lower() in SKIP_SUFFIX:
            continue
        try:
            with open_regular(root, rel) as source:
                data = source.read()
        except (OSError, ValueError) as exc:
            unreadable.append((rel, str(exc)))
            continue
        hits, first = Counter(), {}
        for m in RX.finditer(data):
            rec = m.group(1).decode()
            hits[rec] += 1
            first.setdefault(rec, data.count(b"\n", 0, m.start()) + 1)
        for rec, n in sorted(hits.items()):
            rows.append(f"{rel}\t{rec}\t{n}\t{first[rec]}")
            total[rec] += n
            files[rec] += 1
    write_lines(a.out, rows)
    for rel, reason in skipped:
        print(f"skipped {record_path(rel)}: {record_path(reason)}", file=sys.stderr)
    for rel, reason in unreadable:
        print(f"unreadable {record_path(rel)}: {record_path(reason)}", file=sys.stderr)
    for rec, n in total.most_common():
        print(rec, "hits", n, "files", files[rec])
    return 1 if unreadable else 0
