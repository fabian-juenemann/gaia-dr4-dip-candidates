"""Second dated competitor snapshot (competitors_20261209) beside the 7 Dec module."""

from __future__ import annotations

from collections.abc import Callable
import csv
from dataclasses import dataclass
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import re
import zipfile

from tools.crossmatch_competitors import (
    FLAGS, File, InputError, Object, RADIUS_ARCSEC,
    coordinates, distinct_objects, matched_counts, na, source_id,
)

# Exact sexagesimal definitions: 360 deg / 24 h = 15 arcsec per RA second; 60 arcsec/arcmin.
ARCSEC_PER_RA_SECOND = 15.0
ARCSEC_PER_RA_MINUTE = 900.0
ARCSEC_PER_ARCMIN = 60.0
COARSE_POS_NOTE = f"coordinates coarser than {RADIUS_ARCSEC:.1f} arcsec"
SEXAGESIMAL_J2000 = re.compile(
    r"([0-9]{2}) ([0-9]{2})(?: ([0-9]{2}(?:\.[0-9]+)?))? "
    r"([+-])([0-9]{2}) ([0-9]{2})(?: ([0-9]{2}(?:\.[0-9]+)?))?"
)

AS047_ZIP = "z24980823/space-dealer-dr4-wide-triple-remnant-quintuples-and-persp-trap-v1.0.0.zip"
AS047_RECORD = File("z24980823/record.json")
AS047_DIR = "slopdealer-space-dealer-dr4-wide-triple-remnant-quintuples-and-persp-trap-cde00ec/tables/"
AS048_ZIP = "z24988862/space-dealer-dr4-phantom-imbh-trap-dippers-and-3d-triples-v1.0.0.zip"
AS048_RECORD = File("z24988862/record.json")
AS048_DIR = "slopdealer-space-dealer-dr4-phantom-imbh-trap-dippers-and-3d-triples-90e4006/tables/"
OLAFSON_ZIP = "f35258368/gaia-dr4-deep-dimming-v1.0.0.zip"
OLAFSON_RECORD = File("f35258368/record.json")
OLAFSON_DIR = "gaia-dr4-deep-dimming-1.0.0/verify/"
AS023_ZIP = "gh_space-dealer-dr4-dust-eruption-and-vari-audit/repo_main.zip"
AS023_DIR = "space-dealer-dr4-dust-eruption-and-vari-audit-main/data/"
AS038_ZIP = "gh_space-dealer-dr4-extreme-dippers-and-ultracool-flares/repo_main.zip"
AS038_DIR = "space-dealer-dr4-extreme-dippers-and-ultracool-flares-main/tables/"
FROST_WATCH_JSON = File("gh_frostbyrne_watch/status.json")

AS047_T1 = File(AS047_ZIP, AS047_DIR + "track1_dark_compact_remnants.csv")
AS047_T2 = File(AS047_ZIP, AS047_DIR + "track2_hierarchical_quintuples.csv")
AS047_T4 = File(AS047_ZIP, AS047_DIR + "track4_ellipsoidal_and_dippers.csv")
AS048_T1 = File(AS048_ZIP, AS048_DIR + "track1_phantom_imbh_census_and_records.csv")
AS048_T4 = File(AS048_ZIP, AS048_DIR + "track4_crossmodal_vetting_and_null_controls.csv")
OLAFSON_SILVER = File(OLAFSON_ZIP, OLAFSON_DIR + "silver_wd_candidates.csv")

AS048_T1_AGG_SECTIONS = frozenset({
    "clean_census_ge10", "clean_census_ge100", "clean_census_ge1000",
    "control_lowmass_0p05_1", "control_linear",
})
AS048_T1_AGG_TYPES = frozenset({"DiverseJerk", "DiverseAcceleration", "ResolvedPairJerk", "ResolvedPairLinear"})
AS048_T4_AGG_ITEMS = frozenset({"kicked_crime_scene_null", "high_order_trapezium_null"})


@dataclass(frozen=True)
class ParsedList:
    listed_rows: int
    aggregate_rows: int
    objects: list[Object]


@dataclass(frozen=True)
class RecordSummary:
    name: str
    source: str
    version: str
    published: str
    error: str | None = None


@dataclass(frozen=True)
class Snapshot2Sample:
    name: str
    files: tuple[File, ...]
    columns: str
    load: Callable[[Path], ParsedList]
    expected_rows: int
    expected_objects: int
    expected_aggregate: int = 0


def parse_j2000_sexagesimal(value: str) -> tuple[tuple[float, float] | None, str | None]:
    """Parse ASCII J2000 sexagesimal coordinates; precision coarser than 1.0 arcsec gives n/a."""
    if not isinstance(value, str):
        raise InputError("J2000 coordinate must be a string")
    m = SEXAGESIMAL_J2000.fullmatch(value.strip())
    if m is None:
        raise InputError(f"invalid sexagesimal J2000 coordinate: {value!r}")
    rh, rm, rs, sign, dd, dm, ds = m.groups()
    h, mi, d, dmi = int(rh), int(rm), int(dd), int(dm)
    s, dse = (float(rs) if rs is not None else 0.0), (float(ds) if ds is not None else 0.0)
    if not (0 <= h < 24 and 0 <= mi < 60 and 0.0 <= s < 60.0):
        raise InputError(f"out-of-range RA in J2000 coordinate: {value!r}")
    if not (0 <= d <= 90 and 0 <= dmi < 60 and 0.0 <= dse < 60.0) or (d == 90 and (dmi or dse)):
        raise InputError(f"out-of-range Dec in J2000 coordinate: {value!r}")
    ra_step = ARCSEC_PER_RA_MINUTE if rs is None else ARCSEC_PER_RA_SECOND * (10.0 ** -len(rs.partition(".")[2]))
    dec_step = ARCSEC_PER_ARCMIN if ds is None else 10.0 ** -len(ds.partition(".")[2])
    if ra_step > RADIUS_ARCSEC or dec_step > RADIUS_ARCSEC:
        return None, COARSE_POS_NOTE
    ra_deg = (h + mi / 60.0 + s / 3600.0) * 15.0
    dec_deg = (d + dmi / 60.0 + dse / 3600.0) * (-1.0 if sign == "-" else 1.0)
    return coordinates(ra_deg, dec_deg), None


def is_as048_track1_aggregate(fields: dict[str, str]) -> bool:
    section = fields["section"]
    if section in AS048_T1_AGG_SECTIONS:
        if fields["solution_type_or_id"] not in AS048_T1_AGG_TYPES:
            raise InputError(f"unexpected aggregate label in section {section!r}")
        return True
    if section != "top_record_holder":
        raise InputError(f"unexpected AS-048 track 1 section {section!r}")
    return False


def is_as048_track4_aggregate(fields: dict[str, str]) -> bool:
    if fields["track_item"] in AS048_T4_AGG_ITEMS:
        if not re.fullmatch(r"N=[0-9]+_[a-z_]+", fields["source_id"]):
            raise InputError(f"unexpected aggregate identifier {fields['source_id']!r}")
        return True
    return False


def csv_multi_id_objects(
    text: str, label: str, *, id_cols: tuple[str, ...], optional_id_cols: tuple[str, ...] = (),
    pos_cols: tuple[str, str] | None = None, j2000_col: str | None = None,
    aggregate_rule: Callable[[dict[str, str]], bool] | None = None,
    control_rule: Callable[[dict[str, str]], bool] | None = None,
) -> ParsedList:
    """Parse strict CSV with multi-ID rows, J2000 sexagesimal, aggregate skips, and control roles."""
    if not id_cols or (pos_cols and j2000_col):
        raise InputError(f"{label}:1: invalid parser column configuration")
    objects, listed_rows, aggregate_rows = [], 0, 0
    reader = csv.reader(io.StringIO(text, newline=""), strict=True)
    try:
        header = next(reader, [])
        required = list(id_cols) + list(pos_cols or ()) + ([j2000_col] if j2000_col else [])
        if set(required).difference(header) or len(set(header)) != len(header) or not all(n.strip() for n in header):
            raise InputError("missing, empty, or duplicate CSV columns")
        for row in reader:
            if len(row) != len(header):
                raise InputError("wrong number of CSV fields")
            listed_rows += 1
            fields = dict(zip(header, row))
            if aggregate_rule is not None and aggregate_rule(fields):
                aggregate_rows += 1
                continue
            pos, pos_note = None, None
            if pos_cols:
                pos = coordinates(fields[pos_cols[0]], fields[pos_cols[1]])
            elif j2000_col:
                pos, pos_note = parse_j2000_sexagesimal(fields[j2000_col])
            role = "control" if (control_rule is not None and control_rule(fields)) else None
            for idx, col in enumerate(id_cols):
                raw_id = fields[col]
                if not raw_id.strip():
                    if col in optional_id_cols:
                        continue
                    raise InputError(f"missing required identifier in {col}")
                origin = f"{label}:{reader.line_num}" if len(id_cols) == 1 else f"{label}:{reader.line_num}:{col}"
                objects.append(Object(source_id(raw_id), pos if idx == 0 else None, origin,
                                      role=role, position_note=pos_note if idx == 0 else None))
        if listed_rows == 0:
            raise InputError("no data rows")
    except (csv.Error, InputError, KeyError) as exc:
        raise InputError(f"{label}:{max(1, reader.line_num)}: {exc}") from exc
    return ParsedList(listed_rows, aggregate_rows, objects)


def frostbyrne_watch_objects(text: str, label: str) -> ParsedList:
    """Parse Frostbyrne watch status.json with strict int64 IDs and coordinates."""
    try:
        data = json.loads(text)
    except ValueError as exc:
        raise InputError(f"{label}: invalid JSON ({exc})") from exc
    if not isinstance(data, dict) or not isinstance(data.get("stars"), list) or not data["stars"]:
        raise InputError(f"{label}: missing non-empty stars list")
    objects = []
    for idx, star in enumerate(data["stars"]):
        if not isinstance(star, dict):
            raise InputError(f"{label}:stars[{idx}]: star entry must be an object")
        try:
            sid, pos = source_id(star["source_id"]), coordinates(star["ra"], star["dec"])
        except (KeyError, InputError) as exc:
            raise InputError(f"{label}:stars[{idx}]: {exc}") from exc
        if pos is None:
            raise InputError(f"{label}:stars[{idx}]: missing coordinates")
        objects.append(Object(sid, pos, f"{label}:stars[{idx}]"))
    return ParsedList(len(data["stars"]), 0, objects)


def verify_record_archive(root: Path, record_file: File, zip_file: File, *, kind: str) -> str:
    """Verify record.json and archive via receipt.txt SHA-256, then check archive MD5 against record.json."""
    try:
        record = json.loads(record_file.read(root))
    except ValueError as exc:
        raise InputError(f"{record_file.label}: invalid JSON ({exc})") from exc
    if not isinstance(record, dict) or not isinstance(record.get("files"), list):
        raise InputError(f"{record_file.label}: invalid record JSON or missing files list")
    zip_bytes = zip_file.read_verified_bytes(root)
    zip_name = Path(zip_file.path).name
    if kind == "zenodo":
        matches = [f for f in record["files"] if isinstance(f, dict) and PurePosixPath(str(f.get("key", ""))).name == zip_name]
        if len(matches) != 1:
            raise InputError(f"{record_file.label}: archive entry {zip_name} missing or duplicated")
        entry = matches[0]
        expected_md5 = str(entry.get("checksum", "")).removeprefix("md5:")
        if entry.get("checksum") != f"md5:{expected_md5}":
            raise InputError(f"{record_file.label}: missing Zenodo MD5 checksum")
        published = str((record.get("metadata") or {}).get("publication_date", "")).strip()
    elif kind == "figshare":
        matches = [f for f in record["files"] if isinstance(f, dict) and f.get("name") == zip_name]
        if len(matches) != 1:
            raise InputError(f"{record_file.label}: archive entry {zip_name} missing or duplicated")
        entry = matches[0]
        expected_md5 = str(entry.get("computed_md5", ""))
        published = str(record.get("published_date", "")).strip()
    else:
        raise ValueError(f"unsupported record kind: {kind}")
    if not re.fullmatch(r"[0-9a-f]{32}", expected_md5):
        raise InputError(f"{record_file.label}: invalid archive MD5 format")
    if not (isinstance(entry.get("size"), int) and not isinstance(entry.get("size"), bool)
            and entry["size"] == len(zip_bytes)):
        raise InputError(f"{record_file.label}: archive size differs from record metadata")
    if hashlib.md5(zip_bytes, usedforsecurity=False).hexdigest() != expected_md5:
        raise InputError(f"{record_file.label}: archive MD5 differs from record metadata")
    if not published:
        raise InputError(f"{record_file.label}: missing publication date")
    return published


def verify_github_archive(root: Path, zip_file: File) -> tuple[str, str]:
    """Verify GitHub codeload zip via receipt.txt SHA-256; meta.json (403) is never used."""
    payload = zip_file.read_verified_bytes(root)
    try:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            commit = archive.comment.decode("ascii").strip()
    except (zipfile.BadZipFile, UnicodeDecodeError) as exc:
        raise InputError(f"{zip_file.label}: could not read zip commit comment ({exc})") from exc
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise InputError(f"{zip_file.label}: invalid commit SHA in zip comment")
    return commit, na("GitHub API meta.json is a 403 reply; not used as input")


def verify_frostbyrne_watch_metadata(root: Path) -> str:
    try:
        data = json.loads(FROST_WATCH_JSON.read(root))
    except ValueError as exc:
        raise InputError(f"{FROST_WATCH_JSON.label}: invalid JSON ({exc})") from exc
    generated = data.get("generated") if isinstance(data, dict) else None
    if not isinstance(generated, str) or not generated.strip():
        raise InputError(f"{FROST_WATCH_JSON.label}: missing generated timestamp")
    return generated.strip()


def verify_snapshot2_records(root: Path) -> list[RecordSummary]:
    records: list[RecordSummary] = []
    for name, source, version, check in (
        ("Russell AS-047", "Zenodo 24980823", "v1.0.0 (cde00ec)",
         lambda: verify_record_archive(root, AS047_RECORD, File(AS047_ZIP), kind="zenodo")),
        ("Russell AS-048", "Zenodo 24988862", "v1.0.0 (90e4006)",
         lambda: verify_record_archive(root, AS048_RECORD, File(AS048_ZIP), kind="zenodo")),
        ("Olafson, WD deep dimming", "Figshare 35258368 v1", "v1.0.0",
         lambda: verify_record_archive(root, OLAFSON_RECORD, File(OLAFSON_ZIP), kind="figshare")),
        ("Frostbyrne watch page", "frostbyrne.github.io/gaia-dr4-fading-stars/watch/", "status.json",
         lambda: verify_frostbyrne_watch_metadata(root)),
    ):
        try:
            records.append(RecordSummary(name, source, version, check()))
        except InputError as exc:
            records.append(RecordSummary(name, source, version, na("record verification failed"), str(exc)))
    for name, source, zpath in (
        ("Russell AS-023 repo", "GitHub slopdealer/space-dealer-dr4-dust-eruption-and-vari-audit (main)", AS023_ZIP),
        ("Russell AS-038 repo", "GitHub slopdealer/space-dealer-dr4-extreme-dippers-and-ultracool-flares (main)", AS038_ZIP),
    ):
        try:
            commit, pub = verify_github_archive(root, File(zpath))
            records.append(RecordSummary(name, source, f"commit `{commit[:12]}`", pub))
        except InputError as exc:
            records.append(RecordSummary(name, source, na("archive verification failed"),
                                         na("archive verification failed"), str(exc)))
    return records


def load_as047_track1(root: Path) -> ParsedList:
    return csv_multi_id_objects(AS047_T1.read(root), AS047_T1.label, id_cols=("source_id", "companion_anchor_id"),
                                optional_id_cols=("companion_anchor_id",), pos_cols=("ra_deg", "dec_deg"))


def load_as047_track2(root: Path) -> ParsedList:
    return csv_multi_id_objects(AS047_T2.read(root), AS047_T2.label, id_cols=("source_id_a", "source_id_b"),
                                control_rule=lambda f: f["category"].startswith("BLIND_CONTROL_"))


def load_as047_track4(root: Path) -> ParsedList:
    return csv_multi_id_objects(AS047_T4.read(root), AS047_T4.label, id_cols=("source_id",), j2000_col="j2000")


def load_as048_track1(root: Path) -> ParsedList:
    return csv_multi_id_objects(AS048_T1.read(root), AS048_T1.label, id_cols=("solution_type_or_id",),
                                aggregate_rule=is_as048_track1_aggregate)


def load_as048_track4(root: Path) -> ParsedList:
    return csv_multi_id_objects(AS048_T4.read(root), AS048_T4.label, id_cols=("source_id",),
                                aggregate_rule=is_as048_track4_aggregate,
                                control_rule=lambda f: f["track_item"] == "self_lensing_null_control")


def load_frostbyrne_watch(root: Path) -> ParsedList:
    return frostbyrne_watch_objects(FROST_WATCH_JSON.read(root), FROST_WATCH_JSON.label)


def _csv_sample(name, zpath, member, rows, *, id_col="source_id", pos_cols=("ra", "dec"), control_rule=None):
    f = File(zpath, member)
    cols = f"{id_col}, {pos_cols[0]}, {pos_cols[1]}" if pos_cols else f"{id_col} only"
    return Snapshot2Sample(
        name, (f,), cols,
        lambda root, fl=f, ic=id_col, pc=pos_cols, cr=control_rule: csv_multi_id_objects(
            fl.read(root), fl.label, id_cols=(ic,), pos_cols=pc, control_rule=cr
        ),
        expected_rows=rows, expected_objects=rows,
    )


SNAPSHOT2_SAMPLES: tuple[Snapshot2Sample, ...] = (
    Snapshot2Sample("Russell AS-047 (24980823), track 1", (AS047_T1,),
                    "source_id, optional companion_anchor_id, ra_deg, dec_deg (primary only)",
                    load_as047_track1, 7, 8),
    Snapshot2Sample("Russell AS-047 (24980823), track 2", (AS047_T2,),
                    "source_id_a, source_id_b; control role from category", load_as047_track2, 7, 14),
    _csv_sample("Russell AS-047 (24980823), track 3", AS047_ZIP, AS047_DIR + "track3_perspective_accel_audit.csv",
                2, pos_cols=None, control_rule=lambda f: "CONTROL" in f["sample"]),
    Snapshot2Sample("Russell AS-047 (24980823), track 4", (AS047_T4,), "source_id, j2000 (sexagesimal)",
                    load_as047_track4, 9, 9),
    Snapshot2Sample("Russell AS-048 (24988862), track 1", (AS048_T1,),
                    "solution_type_or_id (aggregate census rows skipped)", load_as048_track1, 19, 10, 9),
    _csv_sample("Russell AS-048 (24988862), track 2", AS048_ZIP, AS048_DIR + "track2_uncatalogued_11yr_dippers.csv",
                3, pos_cols=("ra_deg", "dec_deg")),
    _csv_sample("Russell AS-048 (24988862), track 3", AS048_ZIP, AS048_DIR + "track3_node_audited_3d_triples.csv",
                12, pos_cols=None),
    Snapshot2Sample("Russell AS-048 (24988862), track 4", (AS048_T4,),
                    "source_id (aggregate null-control rows skipped); control role from track_item",
                    load_as048_track4, 6, 4, 2),
    _csv_sample("Olafson (Figshare 35258368 v1), silver_wd_candidates", OLAFSON_ZIP, OLAFSON_DIR + "silver_wd_candidates.csv",
                4, pos_cols=("ra_deg", "dec_deg")),
    _csv_sample("Olafson (Figshare 35258368 v1), corroborated_survivors", OLAFSON_ZIP, OLAFSON_DIR + "corroborated_survivors.csv", 70),
    _csv_sample("Olafson (Figshare 35258368 v1), frozen_dr4_ranking", OLAFSON_ZIP, OLAFSON_DIR + "frozen_dr4_ranking.csv", 326),
    _csv_sample("Olafson (Figshare 35258368 v1), arm1_wd_vetted_north_gf21", OLAFSON_ZIP, OLAFSON_DIR + "arm1_wd_vetted_north_gf21.csv", 51),
    _csv_sample("Olafson (Figshare 35258368 v1), arm1_wd_vetted_south30", OLAFSON_ZIP, OLAFSON_DIR + "arm1_wd_vetted_south30.csv", 157),
    _csv_sample("Olafson (Figshare 35258368 v1), arm1_wd_vetted_south30_gf21_rest", OLAFSON_ZIP, OLAFSON_DIR + "arm1_wd_vetted_south30_gf21_rest.csv", 9),
    _csv_sample("Olafson (Figshare 35258368 v1), arm2_bright_vetted", OLAFSON_ZIP, OLAFSON_DIR + "arm2_bright_vetted.csv", 344),
    _csv_sample("Olafson (Figshare 35258368 v1), RULED_OUT", OLAFSON_ZIP, OLAFSON_DIR + "RULED_OUT.csv", 277),
    _csv_sample("Olafson (Figshare 35258368 v1), gate2_controls_table", OLAFSON_ZIP, OLAFSON_DIR + "gate2_controls_table.csv",
                18, control_rule=lambda _: True),
    _csv_sample("Russell AS-023 repo (GitHub main), high-latitude census", AS023_ZIP, AS023_DIR + "as023_226_high_b_dippers_neowise_vetted.csv", 226),
    _csv_sample("Russell AS-023 repo (GitHub main), forensic showcase", AS023_ZIP, AS023_DIR + "as023_forensic_showcase_and_impostors.csv",
                8, control_rule=lambda f: f["category"].startswith("BLIND_CONTROL_")),
    _csv_sample("Russell AS-023 repo (GitHub main), orphan variability IDs", AS023_ZIP, AS023_DIR + "dr4_vari_summary_433_orphan_ids.csv", 433, pos_cols=None),
    _csv_sample("Russell AS-023 repo (GitHub main), prior_identifications_20261209", AS023_ZIP, AS023_DIR + "prior_identifications_20261209.csv",
                3, id_col="gaia_dr4_source_id", pos_cols=None),
    _csv_sample("Russell AS-038 repo (GitHub main), gold12", AS038_ZIP, AS038_DIR + "gold12_extreme_dippers_and_ultracool_flares.csv", 12),
    _csv_sample("Russell AS-038 repo (GitHub main), 66m epoch metrics", AS038_ZIP, AS038_DIR + "as038_gaia_66m_epoch_metrics.csv", 24),
    _csv_sample("Russell AS-038 repo (GitHub main), extreme_vari_enriched_240", AS038_ZIP, AS038_DIR + "as038_extreme_vari_enriched_240.csv", 240),
    _csv_sample("Russell AS-038 repo (GitHub main), prior_identifications_20261209", AS038_ZIP, AS038_DIR + "prior_identifications_20261209.csv",
                3, id_col="gaia_dr4_source_id", pos_cols=None),
    Snapshot2Sample("Frostbyrne watch page, status.json", (FROST_WATCH_JSON,),
                    "source_id, ra, dec (JSON stars array)", load_frostbyrne_watch, 94, 94),
)


def analyze_snapshot2_sample(root: Path, sample: Snapshot2Sample, matcher):
    parsed = sample.load(root)
    if parsed.listed_rows != sample.expected_rows:
        raise InputError(f"unexpected listed row count {parsed.listed_rows} (expected {sample.expected_rows})")
    if parsed.aggregate_rows != sample.expected_aggregate:
        raise InputError(f"unexpected aggregate row count {parsed.aggregate_rows} (expected {sample.expected_aggregate})")
    objects = distinct_objects(parsed.objects)
    if len(objects) != sample.expected_objects:
        raise InputError(f"unexpected distinct-object count {len(objects)} (expected {sample.expected_objects})")
    return parsed, objects, matcher.match(objects)


def _snap1_marker(sid, snap1_ids: set | None) -> str:
    if snap1_ids is None:
        return na("snapshot 1 incomplete")
    return "also matched in 20261207" if sid in snap1_ids else "new against 7 Dec"


def render_snapshot2(root: Path, matcher, snap1_ids: set | None) -> int:
    run = matcher.run
    records = verify_snapshot2_records(root)
    rec_failures = [(r.name, r.error) for r in records if r.error is not None]

    print("## Snapshot 2 (competitors_20261209)\n")
    print(
        "Snapshot 2 (`competitors_20261209`) holds the 6 named records below and is not a refresh of "
        "the 7 Dec records; neither snapshot claims completeness. Counts are not summed across "
        "snapshots 1 and 2. AS-038 (Zenodo 24955459, created 2026-12-07T21:57:03Z) is not in snapshot 1.\n"
    )
    print(
        "Every file is verified by SHA-256 and size against `receipt.txt` (HTTP 200) before parsing; "
        "Zenodo and Figshare archive MD5 digests are also checked against their verified `record.json`. "
        "The stored GitHub `meta.json` files are HTTP 403 replies and are not used as inputs; "
        "publication dates for the two GitHub repository archives are reported as `n/a`. Snapshot 2 "
        "uses one flat table (no headline/supplementary split), the same exact int64 ID match and "
        f"{RADIUS_ARCSEC:.1f} arcsec spherical radius, and reports counts and run-list IDs only with no "
        "competitor classifications. Rows whose list assigns a control role are marked `control`.\n"
    )
    print("| Record | Source | Version / commit | Publication date |\n| --- | --- | --- | --- |")
    for rec in records:
        print(f"| {rec.name} | {rec.source} | {rec.version} | {rec.published} |")
    print()

    print("| Work / stage | Listed rows | Aggregate skipped | Parsed objects | ID tested | ID matches | "
          "Position tested | Position matches | Ambiguous positions |\n"
          "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    output, failures = [], []
    for sample in SNAPSHOT2_SAMPLES:
        try:
            parsed, objects, m = analyze_snapshot2_sample(root, sample, matcher)
        except InputError as exc:
            print(f"| {sample.name} | " + " | ".join([na("list failed verification")] * 8) + " |")
            failures.append((sample.name, str(exc)))
            continue
        id_na, pos_na = na("no IDs in list"), na(m.pos_missing)
        print(f"| {sample.name} | {parsed.listed_rows:,} | {parsed.aggregate_rows:,} | {len(objects):,} | "
              f"{f'{m.id_tested:,}' if m.id_tested else id_na} | {matched_counts(m.by_id, run) if m.id_tested else id_na} | "
              f"{f'{m.pos_tested:,}' if m.pos_tested else pos_na} | {matched_counts(m.by_pos, run) if m.pos_tested else pos_na} | "
              f"{len(m.ambiguous) if m.pos_tested else pos_na} |")
        output.append((sample, parsed, objects, m))
    print("\n### Snapshot 2 matched run-list source IDs\n")
    incomplete = bool(rec_failures or failures)
    if incomplete:
        print(f"Snapshot 2 summary counts: {na('snapshot 2 incomplete')}.\n")
    else:
        all_id = {sid for _, _, _, m in output for sid in m.by_id}
        all_pos = {sid for _, _, _, m in output for sid in m.by_pos}
        print(f"Distinct run-list ID matches in snapshot 2: {len(all_id)} ({sum(bool(run.flags[s][0]) for s in all_id)} in_fixed).")
        print(f"Distinct run-list position matches in snapshot 2: {len(all_pos)} ({sum(bool(run.flags[s][0]) for s in all_pos)} in_fixed).")
        all_matched = all_id | all_pos
        if snap1_ids is None:
            print(f"Comparison against 7 Dec (20261207): {na('snapshot 1 incomplete')}.\n")
        else:
            seen, new = all_matched & snap1_ids, all_matched - snap1_ids
            print(f"New against 7 Dec (20261207): {len(new)} ({sum(bool(run.flags[s][0]) for s in new)} in_fixed); "
                  f"also matched in 20261207: {len(seen)} ({sum(bool(run.flags[s][0]) for s in seen)} in_fixed).\n")
        per_id: dict = {}
        for sample, _, objects, m in output:
            obj_by_sid = {o.sid: o for o in objects if o.sid is not None}
            for sid in set(m.by_id) | set(m.by_pos):
                info = per_id.setdefault(sid, {"id": False, "pos": False, "pos_t": False, "reasons": [], "roles": [], "stages": []})
                info["stages"].append(sample.name)
                info["id"] |= sid in m.by_id
                info["pos"] |= sid in m.by_pos
                if m.pos_tested:
                    info["pos_t"] = True
                elif m.pos_missing:
                    info["reasons"].append(m.pos_missing)
                info["roles"].append(obj_by_sid[sid].role if sid in obj_by_sid else None)
        if per_id:
            print("| Source ID | Cohorts | Match method | Role | Snapshot 1 status | Snapshot 2 stages |\n"
                  "| --- | --- | --- | --- | --- | --- |")
            for sid in sorted(per_id):
                info = per_id[sid]
                if info["id"] and info["pos"]:
                    method = "ID match, position match"
                elif info["id"]:
                    method = "ID match, no position match" if info["pos_t"] else f"ID match, position {na(info['reasons'][0] if info['reasons'] else 'no coordinates in list')}"
                else:
                    method = "no ID match, position match"
                roles = set(info["roles"])
                role_str = "control" if roles == {"control"} else ("control (in at least one list)" if "control" in roles else "-")
                cohorts = "/".join(str(int(run.flags[sid][i])) for i in range(len(FLAGS)))
                print(f"| `{sid}` | {cohorts} | {method} | {role_str} | {_snap1_marker(sid, snap1_ids)} | {'; '.join(info['stages'])} |")
            print()

    print("### Snapshot 2 list provenance\n\nPaths are relative to `competitors_20261209/`. IDs are decimal integers.\n")
    for sample, parsed, objects, m in output:
        files_str = ", ".join(f"`{f.label}`" for f in sample.files)
        agg_note = f" Skipped aggregate rows without ID: {parsed.aggregate_rows}." if parsed.aggregate_rows else ""
        obj_roles = {o.sid: o.role for o in objects if o.sid is not None and o.role is not None}

        def fmt_ids(ids, tested, missing):
            if not tested:
                return na(missing)
            unique = sorted(set(ids))
            if not unique:
                return "0"
            return ", ".join(
                f"`{sid}` ({'; '.join([_snap1_marker(sid, snap1_ids)] + ([f'role: {obj_roles[sid]}'] if sid in obj_roles else []))})"
                for sid in unique
            )

        print(f"- **{sample.name}**: {files_str} ({sample.columns}).{agg_note} "
              f"ID matches: {fmt_ids(m.by_id, m.id_tested, 'no IDs in list')}. "
              f"Position matches: {fmt_ids(m.by_pos, m.pos_tested, m.pos_missing)}.")
    print()
    if incomplete:
        print("### Snapshot 2 missing or unverified inputs\n")
        for label, err in rec_failures + failures:
            print(f"- {label}: {na('failed verification')}. {err}")
        print()
    return int(incomplete)
