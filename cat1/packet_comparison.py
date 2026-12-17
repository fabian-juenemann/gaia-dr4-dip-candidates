"""Compare Stage 2B packet photometry with verified ESA bucket photometry, offline from the science path."""

if __name__ == "__main__":
    from cat1.packet_comparison import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

import pyarrow as pa

from . import fetch_esa as esa, fetch_routed
from .candidates import parquet_rows
from .extract_packets import B, I, PHOT_BANDS, S, SCHEMAS


FIELDS = tuple(f"{band}_{field}" for band in PHOT_BANDS for field in ("obs_time", "flux", "flux_error")) + (
    "phot_ccd_proc_flags", "xp_ccd_info_flags", "transit_acq_flags", "transit_proc_flags",
)
DIFFERENCES = pa.list_(pa.struct([("field", S), ("reason", S)]))
SCHEMA = pa.schema([
    ("run", S), ("directory", S), ("source_id", I), ("event_id", S), ("transit_id", I),
    ("in_packet", B), ("in_esa", B), ("esa_receipt_status", S), ("status", S), ("reason", S),
    ("differences", DIFFERENCES),
    *(SCHEMAS["phot"].field(name).with_name(prefix + name)
      for prefix in ("packet_", "esa_") for name in FIELDS),
])
REASONS = {
    "MATCH": "All compared fields are exactly equal, including nulls.",
    "DIFFERENT": "One or more values differ at the same transit ID. The underlying cause is not established.",
    "PACKET_ONLY": "Transit ID is absent from the complete verified ESA bucket lookup.",
    "ESA_ONLY": "Transit ID is absent from this historical packet.",
    "ESA_UNAVAILABLE": "No complete verified ESA bucket lookup is available for this source.",
}


def index_transit(rows, row, label):
    tid = row["transit_id"]
    if type(tid) is not int or tid <= 0 or tid in rows:
        raise ValueError(f"Invalid or duplicate {label} transit ID: {tid!r}")
    rows[tid] = row


def compare(packet, archive, receipt):
    if receipt == esa.FAILED:
        return "ESA_UNAVAILABLE", None
    if packet is None:
        return "ESA_ONLY", None
    if archive is None:
        return "PACKET_ONLY", None
    differences = []
    for name in FIELDS:
        before, after = packet[name], archive[name]
        if before != after:
            reason = ("PACKET_NULL" if before is None else "ESA_NULL" if after is None else
                      "FLAG_VALUES_DIFFER" if "flags" in name else "NUMERIC_VALUES_DIFFER")
            differences.append(dict(field=name, reason=reason))
    return ("DIFFERENT" if differences else "MATCH"), differences


def build(data):
    roster = esa.read_input(data / "candidates/candidates.parquet", [("source_id", I)])
    ids = {row["source_id"] for row in roster}
    if len(ids) != len(roster) or any(type(sid) is not int or sid <= 0 for sid in ids):
        raise ValueError("Invalid candidate roster in packet comparison")
    filters = [("source_id", "in", sorted(ids))]
    packets = {}
    for row in parquet_rows(data / "packets/packets.parquet", SCHEMAS["packets"], filters=filters,
                            columns=["run", "directory", "source_id", "event_id", "photometry_unavailable"]):
        key = row["run"], row["directory"]
        if not all(key) or not row["event_id"] or key in packets:
            raise ValueError(f"Invalid or duplicate packet identity: {key}")
        packets[key] = row
    packet_rows, archive_rows = defaultdict(dict), defaultdict(dict)
    for row in parquet_rows(data / "packets/phot.parquet", SCHEMAS["phot"],
                            columns=["run", "directory", "source_id", "transit_id", *FIELDS]):
        key = row["run"], row["directory"]
        if key in packets:
            if row["source_id"] != packets[key]["source_id"]:
                raise ValueError(f"Foreign source in packet photometry for {key}")
            index_transit(packet_rows[key], row, "packet")
        elif row["source_id"] in ids:
            raise ValueError(f"Missing packet metadata for photometry {key}")
    rows = parquet_rows(data / "esa/phot.parquet", esa.SCHEMAS["phot"], filters=filters,
                        columns=["source_id", "transit_id", *FIELDS])
    receipts = fetch_routed.candidate_receipts(data, "phot", rows, ids)
    for row in rows:
        index_transit(archive_rows[row["source_id"]], row, "ESA")

    result, status_counts, difference_fields, difference_reasons = [], Counter(), Counter(), Counter()
    empty_packets = 0
    for (run, directory), meta in sorted(packets.items()):
        sid = meta["source_id"]
        before, after = packet_rows[run, directory], archive_rows[sid]
        empty_packets += not before
        for tid in sorted(before.keys() | after.keys()):
            prior, current = before.get(tid), after.get(tid)
            status, differences = compare(prior, current, receipts[sid])
            status_counts[status] += 1
            for change in differences or ():
                difference_fields[change["field"]] += 1
                difference_reasons[change["reason"]] += 1
            reason = REASONS[status]
            if status == "ESA_ONLY" and not before and meta["photometry_unavailable"]:
                reason += " Recorded packet reason: " + meta["photometry_unavailable"]
            result.append(dict(run=run, directory=directory, source_id=sid, event_id=meta["event_id"],
                               transit_id=tid, in_packet=prior is not None, in_esa=current is not None,
                               esa_receipt_status=receipts[sid], status=status, reason=reason, differences=differences,
                               **{prefix + name: row.get(name) for prefix, row in
                                  (("packet_", prior or {}), ("esa_", current or {})) for name in FIELDS}))
    packet_sources = {row["source_id"] for row in packets.values()}
    summary = dict(packets=len(packets), packet_sources=len(packet_sources), packets_without_photometry=empty_packets,
                   esa_unavailable_sources=sum(receipts[sid] == esa.FAILED for sid in packet_sources),
                   rows=len(result), status_counts={key: status_counts[key] for key in REASONS},
                   difference_fields=dict(difference_fields), difference_reasons=dict(difference_reasons))
    out = data / "packet_comparison"
    out.mkdir(parents=True, exist_ok=True)
    esa.write_table(out / "transits.parquet", pa.Table.from_pylist(result, schema=SCHEMA))
    (out / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    args = parser.parse_args(argv)
    print(json.dumps(build(args.data), sort_keys=True))
