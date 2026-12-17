"""Measure two complete ESA body transfers against a saved, verified index snapshot."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.probe_esa_full import main

    raise SystemExit(main())

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from threading import Event
import time

from cat1 import fetch_esa_full as full


def probe(file, session):
    start = time.monotonic()
    size = 0
    digest = hashlib.md5(usedforsecurity=False)
    with full.whole_response(session, file.url) as reply:
        # No retries. Reserve the exact response length before reading any body.
        if reply.headers.get("Content-Length") != str(file.size):
            raise ValueError(f"Unexpected Content-Length for {file.path}")
        for block in reply.iter_content(full.CHUNK):
            size += len(block)
            if size > file.size:
                raise ValueError(f"Oversize response for {file.path}")
            digest.update(block)
    if size != file.size or digest.hexdigest() != file.md5:
        raise ValueError(f"Size or MD5 mismatch for {file.path}")
    return dict(url=file.url, bytes=size, md5=file.md5, md5_verified=True,
                wall_seconds=time.monotonic() - start)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run-dir", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    snapshot = args.dry_run_dir / "index"
    regions, hashes = full.load_indexes(snapshot, snapshot)
    plan = json.loads((args.dry_run_dir / "plan.json").read_bytes())
    if (hashes != plan["index_sha256"] or full.totals(regions, regions) != plan["official"]):
        raise ValueError("Saved plan and indexes disagree")
    bodies, _, _ = full.cached_index_bodies(snapshot, full.DEFAULT_PRODUCT)
    all_files = [file for region in regions.values() for file in region]
    index_bytes = 2 * sum((snapshot / name).stat().st_size for name in full.INDEX_NAMES)
    # 300 decimal MB including the index fetches. Leave 1 MB for protocol overhead.
    budget = 299_000_000 - index_bytes
    first = min((f for f in all_files if f.size <= budget - 20_000_000),
                key=lambda f: (abs(f.size - 230_000_000), f.path))
    second = max((f for f in all_files if f != first and f.size <= budget - first.size),
                 key=lambda f: (f.size, f.path))
    start = time.monotonic()
    with full.new_session() as first_session, full.new_session() as second_session:
        sessions = (first_session, second_session)
        for session in sessions:
            full.authorize_stage(session, full.DEFAULT_PRODUCT, bodies, Event())
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(probe, (first, second), sessions))
    elapsed = time.monotonic() - start
    total = sum(row["bytes"] for row in results)
    report = dict(plan=plan, probe=dict(retrieved_utc=datetime.now(timezone.utc).isoformat(),
                                      index_bytes=index_bytes, files=results, bytes=total,
                                      wall_seconds=elapsed, mb_per_second=total / elapsed / 1e6))
    full.write_json(args.report, report)
    print(json.dumps(report["probe"], indent=2))
