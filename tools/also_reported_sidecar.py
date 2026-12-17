"""Stdlib-only check that a tools/also_reported.py CSV matches csv_sha256 in its JSON sidecar.

Called by the cloud/rebuild.sh gate before any VM work (r619 L3); cat1/tables.py repeats the full check at build time.
"""

import hashlib
import json
from pathlib import Path
import sys


def verify_cli(argv=None):
    """Exit 0 when the scan CSV matches csv_sha256 in its JSON sidecar, else 1."""
    (csv_path,) = sys.argv[1:] if argv is None else argv
    csv_path = Path(csv_path)
    try:
        pinned = json.loads(csv_path.with_suffix(".json").read_text(encoding="utf-8")).get("csv_sha256")
        actual = hashlib.sha256(csv_path.read_bytes()).hexdigest()
    except (OSError, ValueError, AttributeError) as exc:
        print(f"also_reported sidecar check failed: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
    raise SystemExit(0 if pinned == actual else 1)
