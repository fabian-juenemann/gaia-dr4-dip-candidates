"""Report aggregate candidate-to-campaign link changes on the cloud rebuild host."""

if __name__ == "__main__":
    from tools.count_link_changes import main

    raise SystemExit(main())

import argparse
import csv
from hashlib import sha256
import json
from pathlib import Path
import subprocess

import pyarrow as pa

from cat1 import candidates, window_provenance
from tools._frozen_link_resolver import BASELINE, COUNT_FIELDS, previous_link


def count(data, old_tables, ledger, legacy, *, read_blob):
    sources = candidates.old_sources(old_tables)
    review = candidates.ledger_events(ledger, sources)
    packets = candidates.candidate_packets(data, sources)
    legacy_rows = candidates.legacy_events(legacy)
    targets, roster_pin = candidates.pinned_targets(read_blob)
    counts = {origin: dict.fromkeys(COUNT_FIELDS, 0) | {"baseline_commit": BASELINE[origin]}
              for origin in candidates.OLD_ROSTER_FILES}
    transitions = []
    for sid, origin in sorted(sources.items()):
        group, ids = targets.get(sid, ()), review.get(sid, ())
        packet_rows, legacy_row = packets.get(sid, ()), legacy_rows.get(sid)
        old, old_error = previous_link(origin, group, ids, packet_rows, legacy_row)
        new = candidates.resolve_event_link(group, ids, packets=packet_rows, legacy=legacy_row).target
        old_id = old["event_id"] if old is not None else None
        new_id = new["event_id"] if new is not None else None
        transitions.append((sid, origin, old_id, new_id, old_error))
        row = counts[origin]
        row["roster_sources"] += 1
        row["old_links"] += old_id is not None
        row["new_links"] += new_id is not None
        row["changed_links"] += old_id != new_id
        row["old_ledger_errors"] += old_error
    counts["comparison_sha256"] = sha256(json.dumps([roster_pin, transitions], sort_keys=True).encode()).hexdigest()
    return counts


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True, help="Rebuild data directory containing packets/")
    parser.add_argument("--old-tables", type=Path, required=True)
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--legacy", type=Path, default=Path("inputs/legacy_windows.json"))
    args = parser.parse_args(argv)
    try:
        counts = count(args.data, args.old_tables, args.ledger, args.legacy,
                       read_blob=window_provenance.gcs_reader())
    except (OSError, ValueError, RuntimeError, csv.Error, pa.ArrowException, subprocess.SubprocessError) as exc:
        # Input exceptions can contain private source IDs. Do not emit their bodies.
        parser.exit(1, f"Link-count preflight failed to read or verify inputs ({type(exc).__name__}).\n")
    print(json.dumps(counts, sort_keys=True))
