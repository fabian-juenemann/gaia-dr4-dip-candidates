"""Scan staged competitor deposits for run-list stars they also report (owner NOVREP = (a), 2026-12-10).

Descriptive only. The result feeds the columns also_reported_in and also_reported_match of
the release candidate table (cat1/tables.py CANDIDATES); it never changes a tier, a novelty status, a threshold or the review kit.

Inputs are local copies only (no network): a snapshot directory laid out like
gs://your-gcs-bucket/v1_release/archival/extscan_20261210/ (one folder per Zenodo record with
manifest.csv, record_api_<date>.json and the deposited files) and the run list Parquet. Every file is
checked against the SHA-256 and size in its record manifest before parsing; archive members are read in
memory and never written to disk. The output is a dated, create-only CSV plus a JSON sidecar.

Re-run just before upload (plan step U8):
    python -B tools/also_reported.py --snapshot DIR --runlist runlist_20261207.parquet --out-dir DIR
"""

from __future__ import annotations

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.also_reported import main

    raise SystemExit(main())

import argparse
from collections import defaultdict
import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import re
import sys
import tarfile
import zipfile

from tools.crossmatch_competitors import (
    EXPECTED_RUN_COUNTS, RADIUS_ARCSEC, InputError, Matcher, csv_objects, read_runlist,
)

# Rule 28 (FP13, result-relevant: decides which stars get a POSITION entry in also_reported_in):
# MATCH_RADIUS_ARCSEC = 1.0, imported from tools/crossmatch_competitors.py:40 (RADIUS_ARCSEC).
# Opened sources (2026-12-10): docs/COMPETITOR_CROSSMATCH.md:9 "Position matches independently use spherical
# separation at most 1.0 arcsec, even when an ID exists"; docs/OWNER_DECISIONS_INDEX.md:41 (owner record
# 20261206-1011-1b, "1.0 arcsec match" for literature truth, a different use). The job prompt of novrep1 names
# 1.0 arcsec for this column (owner NOVREP = (a), research/owner_answer_20261210_page_g_rennen.txt, orchestrator
# reading "position match at 1.0 arcsec added"). External source for a Gaia-to-Gaia cross-epoch radius: no
# source found (search 2026-12-10 of docs/, research/ and docs/design/ for Gaia positional accuracy and
# reference epoch statements; no network used). Chosen after seeing DR4 data.
MATCH_RADIUS_ARCSEC = RADIUS_ARCSEC
ID, POSITION = "ID", "POSITION"
OUTPUT_COLUMNS = ("source_id", "also_reported_in", "also_reported_match")
OUTPUT_PREFIX = "also_reported_"
RECORD_JSON = re.compile(r"record_api_[0-9]{8}\.json")


@dataclass(frozen=True)
class Table:
    """One result or candidate table of a deposit. Preselection and control lists are not listed."""
    record: str
    container: str
    member: str | None
    id_col: str
    pos_cols: tuple[str, str] | None


OEJV = "gaia-var-oejv-deposit.zip"
FROST = "Frostbyrne__gaia-dr4-fading-stars-v1.2.1.zip"
FROST_DIR = "Frostbyrne-gaia-dr4-fading-stars-635e446/catalog/"
RYZE = "Ryze-ai__gaia-dr4-allsky-variable-discovery-v1.0.0.zip"
RYZE_DIR = "Ryze-ai-gaia-dr4-allsky-variable-discovery-e65a585/results/allsky_dr4/"
AS025 = "slopdealer__space-dealer-dr4-weirdzone-v4-faint-sky-v1.2.0.zip"
AS025_DIR = "slopdealer-space-dealer-dr4-weirdzone-v4-faint-sky-cb283ea/data/"
AS023 = "slopdealer__space-dealer-dr4-dust-eruption-and-vari-audit-v1.1.0.zip"
AS023_DIR = "slopdealer-space-dealer-dr4-dust-eruption-and-vari-audit-31d5827/data/"
CRAIG = "CraigVG__wd-fading-gaia-dr4-v1.0.1.zip"
CRAIG_DIR = "CraigVG-wd-fading-gaia-dr4-29dc764/data/inputs/expand/"
HIGHLAT = "gaia-dr4-high-latitude-dusty-dippers-v1.0.0-verification-bundle.tar.gz"
RADEC = ("ra", "dec")
OEJV_POS = ("RAdeg", "DEdeg")

# The final tables of research/extimp2_report.md A.2 (extscan_20261210), with their own column names.
TABLES = (
    Table("24912343", "gaia_dr4_six_dimmings_v3_files.zip", "fullsky_shortlist_vetted.csv", "source_id", RADEC),
    Table("25056783", OEJV, "tables/table1_new_ebs.csv", "Gaia_DR4", OEJV_POS),
    Table("25056783", OEJV, "tables/table2_new_periods.csv", "Gaia_DR4", OEJV_POS),
    Table("25056783", OEJV, "tables/table3_new_eclipses.csv", "Gaia_DR4", OEJV_POS),
    Table("25056783", OEJV, "validation/vetting/candidate_fates.csv", "Gaia_DR4", None),
    Table("24943347", FROST, FROST_DIR + "gold_new_dimming_events.csv", "source_id", RADEC),
    Table("24943347", FROST, FROST_DIR + "all_candidates.csv", "source_id", RADEC),
    Table("25037381", RYZE, RYZE_DIR + "allsky_gold_and_silver_discoveries.csv", "source_id", None),
    Table("25037381", RYZE, RYZE_DIR + "allsky_uncataloged_candidates.csv", "source_id", None),
    Table("25037381", RYZE, RYZE_DIR + "allsky_clean_unclassified_catalog.csv", "source_id", None),
    Table("25017616", AS025, AS025_DIR + "as025_stage5_vetted_58_discoveries.csv", "source_id", RADEC),
    Table("25017616", AS025, AS025_DIR + "as025_gold_discoveries_showcase.csv", "source_id", RADEC),
    Table("25017543", "slopdealer__space-dealer-dr4-phantom-imbh-trap-dippers-and-3d-triples-v1.1.0.zip",
          "slopdealer-space-dealer-dr4-phantom-imbh-trap-dippers-and-3d-triples-2a02ec7/tables/"
          "track2_uncatalogued_11yr_dippers.csv", "source_id", ("ra_deg", "dec_deg")),
    Table("25017525", "slopdealer__space-dealer-dr4-extreme-dippers-and-ultracool-flares-v1.1.0.zip",
          "slopdealer-space-dealer-dr4-extreme-dippers-and-ultracool-flares-7654591/tables/"
          "as038_extreme_vari_enriched_240.csv", "source_id", None),
    Table("24878053", CRAIG, CRAIG_DIR + "top_ranked_vetted_v2.csv", "source_id", RADEC),
    Table("24878053", CRAIG, CRAIG_DIR + "automated_survivors_ranked.csv", "source_id", RADEC),
    Table("25029512", HIGHLAT, "gaia-dr4-high-latitude-dusty-dippers-v1.0.0/data/step3_warm_ir_dippers.csv",
          "source_id", RADEC),
    Table("25017521", AS023, AS023_DIR + "dr4_vari_summary_433_orphan_ids.csv", "source_id", None),
    Table("25017521", AS023, AS023_DIR + "as023_226_high_b_dippers_neowise_vetted.csv", "source_id", RADEC),
    Table("25017521", AS023, AS023_DIR + "as023_forensic_showcase_and_impostors.csv", "source_id", RADEC),
)


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def record_date(snapshot, record):
    """Return (publication date, retrieval date) as YYYY-MM-DD from the single stored record API reply.

    The retrieval date is the <date> of record_api_<date>.json, the day the snapshot copied this record.
    """
    folder = snapshot / record
    replies = sorted(p for p in folder.iterdir() if RECORD_JSON.fullmatch(p.name)) if folder.is_dir() else []
    if len(replies) != 1:
        raise InputError(f"{record}: expected exactly one record_api_<date>.json")
    try:
        reply = json.loads(replies[0].read_text(encoding="utf-8"))
        date = reply["metadata"]["publication_date"]
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise InputError(f"{record}: unreadable record API reply: {exc}") from exc
    if str(reply.get("id")) != record or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", str(date)):
        raise InputError(f"{record}: record API reply does not name this record with a publication date")
    stamp = replies[0].name[len("record_api_"):-len(".json")]
    return date, f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:8]}"


def verified_bytes(snapshot, record, name):
    """Read one deposited file and check it against SHA-256 and size in the record manifest."""
    folder = snapshot / record
    try:
        with (folder / "manifest.csv").open(encoding="utf-8", newline="") as stream:
            rows = [row for row in csv.DictReader(stream) if row["file"] == name]
        data = (folder / name).read_bytes()
    except (OSError, KeyError, csv.Error) as exc:
        raise InputError(f"{record}/{name}: {exc}") from exc
    if len(rows) != 1:
        raise InputError(f"{record}/{name}: missing or duplicate manifest entry")
    if rows[0].get("size_bytes") != str(len(data)) or rows[0].get("sha256") != sha256(data):
        raise InputError(f"{record}/{name}: size or SHA-256 differs from manifest")
    return data


def table_text(snapshot, table):
    data = verified_bytes(snapshot, table.record, table.container)
    label = f"{table.record}/{table.container}!{table.member}"
    try:
        if table.container.endswith(".zip"):
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                member = archive.read(table.member)
        else:
            with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
                stream = archive.extractfile(table.member)
                if stream is None:
                    raise KeyError(table.member)
                member = stream.read()
        return member.decode("utf-8-sig"), label
    except (KeyError, OSError, EOFError, UnicodeDecodeError, zipfile.BadZipFile, tarfile.TarError) as exc:
        raise InputError(f"{label}: {exc}") from exc


def scan(snapshot, run, tables=TABLES):
    """Return per-source record matches and a summary. Any unverifiable table stops the scan."""
    snapshot = Path(snapshot)
    matcher = Matcher(run)
    replies = {record: record_date(snapshot, record) for record in sorted({t.record for t in tables})}
    dates = {record: pub for record, (pub, _) in replies.items()}
    retrieved = {record: got for record, (_, got) in replies.items()}
    hits = defaultdict(dict)  # run-list source_id -> {record: ID or POSITION}
    ambiguous, disagreements, per_table = [], [], []
    for table in tables:
        text, label = table_text(snapshot, table)
        objects = csv_objects(text, label, id_col=table.id_col, pos_cols=table.pos_cols)
        matches = matcher.match(objects)
        for sid in matches.by_id:
            hits[int(sid)][table.record] = ID
        for _, sid in matches.position_only:
            hits[int(sid)].setdefault(table.record, POSITION)
        ambiguous += [{"origin": obj.origin, "run_list_ids": [str(s) for s in near]}
                      for obj, near in matches.ambiguous]
        disagreements += [{"origin": obj.origin, "listed_id": str(obj.sid), "position_match_id": str(sid)}
                          for obj, sid in matches.disagreements]
        per_table.append({"table": label, "rows": len(objects), "id_matches": len(set(matches.by_id)),
                          "position_tested": matches.pos_tested,
                          "position_matches": len(set(matches.by_pos)),
                          "position_only_matches": len({sid for _, sid in matches.position_only})})
    rows = []
    for sid in sorted(hits):
        records = sorted(hits[sid], key=lambda rec: (dates[rec], int(rec)))
        rows.append({"source_id": str(sid),
                     "also_reported_in": "; ".join(f"zenodo:{rec} ({dates[rec]})" for rec in records),
                     "also_reported_match": "; ".join(hits[sid][rec] for rec in records)})
    summary = {
        "match_radius_arcsec": MATCH_RADIUS_ARCSEC,
        "run_list_sources": run.counts[0],
        "sources_also_reported": len(rows),
        "sources_by_id": sum(ID in r["also_reported_match"].split("; ") for r in rows),
        "sources_position_only": sum(set(r["also_reported_match"].split("; ")) == {POSITION} for r in rows),
        "record_dates": dates,
        # r619 M1: the "as of" date of an empty also_reported_in cell is the snapshot, not the day this tool ran.
        # The earliest record retrieval is used (fail closed, rule 16), so no record is claimed as searched later
        # than the day it was copied. technical: a min over our own stored dates, no threshold.
        "snapshot_dir": snapshot.name,
        "snapshot_retrieved": retrieved,
        "snapshot_date": min(retrieved.values()),
        "tables": per_table,
        "ambiguous_positions": ambiguous,
        "id_position_disagreements": disagreements,
    }
    return rows, summary


def write_result(out_dir, rows, summary, stamp):
    """Write <prefix><stamp>.csv and .json create-only; an existing file stops the run."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=OUTPUT_COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    payload = buffer.getvalue().encode("utf-8")
    csv_path = out_dir / f"{OUTPUT_PREFIX}{stamp}.csv"
    json_path = csv_path.with_suffix(".json")
    sidecar = {**summary, "scan_utc": stamp, "csv_file": csv_path.name, "csv_sha256": sha256(payload)}
    with csv_path.open("xb") as stream:
        stream.write(payload)
    with json_path.open("x", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(sidecar, indent=2, sort_keys=True) + "\n")
    return csv_path, json_path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--snapshot", type=Path, required=True, help="local copy of the extscan snapshot prefix")
    parser.add_argument("--runlist", type=Path, required=True, help="run list Parquet (46,337 unique sources)")
    parser.add_argument("--out-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out_dir)
    try:
        run = read_runlist(args.runlist)
        if run.counts != EXPECTED_RUN_COUNTS:
            raise InputError(f"unexpected run-list counts (total/fixed/v2.1/v1 delta): {run.counts}")
        rows, summary = scan(args.snapshot, run, TABLES)
        summary["runlist_sha256"] = sha256(args.runlist.read_bytes())
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        csv_path, json_path = write_result(args.out_dir, rows, summary, stamp)
    except (InputError, FileExistsError) as exc:
        print(f"also_reported scan withheld: {exc}", file=sys.stderr)
        return 1
    print(f"{summary['sources_also_reported']} of {summary['run_list_sources']} run-list sources also reported "
          f"({summary['sources_by_id']} with an ID match); wrote {csv_path} and {json_path.name}")
    return 0
