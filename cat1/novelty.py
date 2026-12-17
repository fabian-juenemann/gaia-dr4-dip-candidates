"""Cross-match release candidates using only sealed novelty snapshots and local ESA products."""

if __name__ == "__main__":
    from cat1.novelty import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
import math
from pathlib import Path
import sys

from astropy import units as u
from astropy.coordinates import SkyCoord, angular_separation
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.spatial import cKDTree

from . import config as cfg, literature_mappings as lm, novelty_store as store, shortlist_scope, votable_inline
from cat1.evaluate_review import wilson
from .fetch_esa import FAILED, read_input, write_table
from .fetch_routed import candidate_receipts


VSX, SIMBAD, DR4 = "vsx", "simbad", "dr4_veb"
DR4_TABLE = "gaiadr4.vari_eclipsing_binary"
CATALOGUES = {VSX: "B/vsx/vsx", SIMBAD: "SIMBAD", DR4: DR4_TABLE}
VARIABLE_TYPES = lm.SIMBAD_VARIABLE_TYPES
YSO_TYPES = lm.SIMBAD_YSO_TYPES
KNOWN_VARIABLE = lm.KNOWN_VARIABLE
KNOWN_OBJECT = lm.KNOWN_OBJECT_NOT_VARIABLE
NO_MATCH = lm.NO_MATCH
OUTCOMES = lm.SOURCE_AUDIT_OUTCOMES
SIMBAD_NOT_QUERIED_FOR_SOURCE = "SIMBAD not yet queried for this source"
MAXREC = 100_000
S, I, I8, F, B = pa.string(), pa.int64(), pa.int8(), pa.float64(), pa.bool_()
PROVENANCE_FIELDS = [("snapshot_sha256", S), ("snapshot_retrieved_utc", S)]
MATCH_SCHEMA = pa.schema([
    ("source_id", I), ("catalogue", S), ("match_id", S), ("match_name", S),
    pa.field("separation_arcsec", F, metadata={"unit": "arcsec"}),
    ("type", S), ("other_types", S), ("variability_flag", I8), ("is_variable", B),
    ("forward_count", I), ("reverse_count", I), ("usable", B),
    ("gaia_solution_id", I), *PROVENANCE_FIELDS,
])
VSX_SUMMARY_FIELDS = (
    ("novelty_vsx_n_matches", I), ("novelty_vsx_missing_reason", S),
    ("novelty_vsx_n_usable", I), ("novelty_vsx_ambiguous", B), ("novelty_vsx_n_ambiguous", I),
    ("novelty_vsx_n_flag0", I), ("novelty_vsx_n_flag1", I),
    ("novelty_vsx_n_flag2", I), ("novelty_vsx_n_flag3", I),
    ("novelty_vsx_n_usable_flag0", I), ("novelty_vsx_n_usable_flag1", I),
    ("novelty_vsx_n_usable_flag2", I), ("novelty_vsx_n_usable_flag3", I),
)
SIMBAD_SUMMARY_FIELDS = (
    ("novelty_simbad_n_matches", I), ("novelty_simbad_missing_reason", S),
    ("novelty_simbad_n_usable", I), ("novelty_simbad_ambiguous", B), ("novelty_simbad_n_ambiguous", I),
    ("novelty_simbad_n_variable", I),
    ("novelty_simbad_n_usable_variable", I), ("novelty_simbad_n_usable_yso", I),
    ("novelty_simbad_n_usable_non_variable", I),
)
DR4_SUMMARY_FIELDS = (("novelty_dr4_veb_n_matches", I), ("novelty_dr4_veb_missing_reason", S))
TABLE_SUMMARY_SCHEMA = pa.schema([
    ("source_id", I), ("novelty_status", S), ("novelty_missing_reason", S), ("novelty_notes", S),
    *VSX_SUMMARY_FIELDS, *SIMBAD_SUMMARY_FIELDS, *DR4_SUMMARY_FIELDS,
])
SUMMARY_SCHEMA = pa.schema([*TABLE_SUMMARY_SCHEMA, *PROVENANCE_FIELDS])
ENDPOINT_SCHEMA = pa.schema([
    ("source_id", I), ("catalogue", S), ("endpoint", S), ("url", S), ("answered_utc", S),
    ("missing_reason", S), *PROVENANCE_FIELDS,
])
LOG_SCHEMA = pa.schema([*list(store.REQUEST_SCHEMA)[:-1], *PROVENANCE_FIELDS])
SHARES_SCHEMA = pa.schema([
    ("population", S), ("g_bin", S), ("scan_group", S), ("outcome", S), ("n_total", I),
    ("n_classified", I), ("n_missing", I), ("n_incomplete_known_variable", I),
    ("count", I), ("share", F), ("wilson_low", F), ("wilson_high", F),
])


def finite(value):
    return value is not None and math.isfinite(value)


def positions(candidates, sources, service):
    """Keep only usable Gaia coordinates, applying proper motion where an epoch is known."""
    for sid in sorted(candidates):
        source = sources.get(sid, {})
        ra, dec = source.get("ra"), source.get("dec")
        if not (finite(ra) and finite(dec) and 0 <= ra < 360 and -90 <= dec <= 90):
            continue
        pmra, pmdec, epoch = (source.get(key) for key in ("pmra", "pmdec", "ref_epoch"))
        if service == SIMBAD and all(map(finite, (pmra, pmdec, epoch))):
            # Gaia pmra includes cos(dec). Propagate the tangent-plane motion on the sphere.
            elapsed = cfg.SIMBAD_EPOCH - epoch
            east, north = pmra * elapsed, pmdec * elapsed
            coord = SkyCoord(ra * u.deg, dec * u.deg, frame="icrs").directional_offset_by(
                math.atan2(east, north) * u.rad, math.hypot(east, north) * u.mas,
            )
            ra, dec = coord.ra.deg, coord.dec.deg
        yield sid, ra, dec


def cell_text(value):
    if value is None or np.ma.is_masked(value):
        return None
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    if not isinstance(value, str):
        raise TypeError(f"Expected TAP text cell, got {type(value).__name__}")
    return value.strip() or None


def match_row(service, sid, match_id, main_type, sep, other_types=None, *, variability_flag=None, match_name=None):
    sid = lm.require_positive_int64(sid, "source_id")
    if not isinstance(match_id, str) or not match_id.strip():
        raise ValueError(f"Blank or invalid match_id for {service}: {match_id!r}")
    if service == VSX:
        flag = lm.validate_vsx_flag(variability_flag)
        # Preregistered source-level audit (PREREGISTRATION.md:266): any VSX match is variable evidence.
        # Raw variability_flag is retained as a descriptive int8 column.
        is_var = True
    elif service == SIMBAD:
        if variability_flag is not None:
            raise ValueError("SIMBAD match must not carry variability_flag")
        flag = None
        is_var = lm.classify_simbad_types(main_type, other_types).is_variable
    else:
        raise ValueError(f"Unsupported novelty service: {service}")
    return dict(source_id=sid, catalogue=CATALOGUES[service], match_id=match_id, match_name=match_name,
                separation_arcsec=sep, type=main_type, other_types=other_types,
                variability_flag=flag, is_variable=is_var,
                forward_count=None, reverse_count=None, usable=None, gaia_solution_id=None)


def parse_tap_answers(service, body, uploaded):
    """Accept only a complete TAP VOTable, including the status after the result table."""
    root = votable_inline.inspect(body)
    statuses = [info for info in root.iter() if info.tag.rsplit("}", 1)[-1] == "INFO"
                and info.get("name") == "QUERY_STATUS"]
    if not statuses:
        raise ValueError("TAP response has no QUERY_STATUS")
    for info in statuses:
        if info.get("value") != "OK":
            raise ValueError(f"TAP QUERY_STATUS {info.get('value')}: {(info.text or '').strip()[:500]}")
    parsed = votable_inline.parse(body)
    tables = list(parsed.iter_tables())
    if len(tables) != 1:
        raise ValueError(f"TAP VOTable has {len(tables)} tables, expected 1")
    table = tables[0].to_table(use_names_over_ids=True)
    names = {name.lower(): name for name in table.colnames}
    key = "row_key" if service == SIMBAD else "source_id"
    expected = {key, "match_id", "match_type", "sep_deg"}
    if service == SIMBAD:
        expected.add("other_types")
    elif service == VSX:
        expected.add("variability_flag")
    if len(names) != len(table.colnames) or not expected <= names.keys():
        raise ValueError("TAP VOTable has unexpected columns")
    if table[names[key]].dtype.kind != "i" or table[names[key]].dtype.itemsize != 8:
        raise ValueError(f"TAP {key} is not int64")
    if len(table) >= MAXREC:
        raise ValueError("TAP result reached MAXREC")
    matches = []
    for row in table:
        sid = row[names[key]]
        if np.ma.is_masked(sid) or int(sid) not in uploaded:
            raise ValueError(f"TAP returned {key} outside the upload: {sid}")
        match_id = cell_text(row[names["match_id"]])
        sep_deg = row[names["sep_deg"]]
        if not match_id or np.ma.is_masked(sep_deg) or not finite(sep_deg) or sep_deg < 0:
            raise ValueError(f"TAP returned an invalid match for {sid}")
        entry = {key: int(sid), "match_id": match_id,
                 "match_type": cell_text(row[names["match_type"]]),
                 "other_types": cell_text(row[names["other_types"]]) if service == SIMBAD else None,
                 "sep_deg": float(sep_deg)}
        if service == VSX:
            raw_flag = row[names["variability_flag"]]
            if np.ma.is_masked(raw_flag):
                raise ValueError(f"TAP returned masked VSX variability_flag for {sid}")
            entry["variability_flag"] = lm.validate_vsx_flag(raw_flag)
        matches.append(entry)
    return matches


def tap_matches(service, answers):
    return [match_row(service, row["source_id"], row["match_id"], row["match_type"],
                      row["sep_deg"] * 3600, row["other_types"],
                      variability_flag=row.get("variability_flag") if service == VSX else None)
            for row in answers if row["sep_deg"] * 3600 <= cfg.NOVELTY_RADIUS_ARCSEC]


def cartesian(lon, lat):
    return np.column_stack((np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)))


def local_vsx(path, upload):
    """Stream VSX row groups, then apply the exact inclusive spherical cut."""
    if not upload:
        return
    ids, ra, dec = zip(*upload)
    lon, lat = np.deg2rad([ra, dec])
    targets = cKDTree(cartesian(lon, lat))
    # The slack applies only to the Cartesian prefilter, never to the scientific radius.
    chord = 2 * np.sin(np.deg2rad(cfg.NOVELTY_RADIUS_ARCSEC / 3600) / 2) + 1e-12
    for batch in pq.ParquetFile(path).iter_batches(columns=["oid", "name", "ra", "dec", "type", "variability_flag"]):
        vlon, vlat = np.deg2rad([batch["ra"].to_numpy(), batch["dec"].to_numpy()])
        catalogue = cKDTree(cartesian(vlon, vlat))
        pairs = targets.sparse_distance_matrix(catalogue, chord, output_type="ndarray")
        i, j = pairs["i"], pairs["j"]
        sep = np.rad2deg(angular_separation(lon[i], lat[i], vlon[j], vlat[j])) * 3600
        for target, row, distance in zip(i, j, sep, strict=True):
            if distance <= cfg.NOVELTY_RADIUS_ARCSEC:
                oid = lm.require_positive_int64(batch["oid"][row].as_py(), "VSX oid")
                flag = lm.validate_vsx_flag(batch["variability_flag"][row].as_py())
                yield match_row(VSX, ids[target], str(oid), batch["type"][row].as_py(), float(distance),
                                variability_flag=flag, match_name=batch["name"][row].as_py())


def dr4_matches(data, candidates):
    """Cross-match verified bucket rows and distinguish unavailable inputs from no match."""
    path = data / "esa" / "veb.parquet"
    exists = path.is_file()
    rows = read_input(path, [("source_id", I), ("solution_id", I), ("solution_type", S)]) if exists else []
    status = candidate_receipts(data, "veb", rows, candidates)
    reasons = {}
    if FAILED in status.values():
        for log in read_input(data / "esa" / "log.parquet", [("source_id", I), ("reason", S)],
                              filters=[("product", "=", "veb"), ("status", "=", FAILED)]):
            reasons[log["source_id"]] = log["reason"] or "ESA variability bucket input unavailable"
    if not exists:
        return [], {sid: ("Missing ESA variability table. " + reasons[sid] if sid in reasons else
                          "Missing ESA variability table") for sid in candidates}
    matches = []
    for row in rows:
        sid = row["source_id"]
        matches.append(dict(source_id=sid, catalogue=DR4_TABLE, match_id=str(sid), match_name=None,
                            separation_arcsec=None, type=row["solution_type"] or "vari_eclipsing_binary",
                            other_types=None, variability_flag=None, is_variable=True,
                            forward_count=None, reverse_count=None, usable=True,
                            gaia_solution_id=row["solution_id"]))
    return matches, reasons


def _prepare_positional_rows(sid, rows, catalogue):
    if not rows:
        return []
    prepared = [dict(r, source_id=r.get("source_id", sid), catalogue=catalogue) for r in rows]
    if any(r.get("usable") is None for r in prepared):
        return lm.resolve_positional_associations(prepared)
    lm.check_conflicting_repeats(
        prepared,
        key_fn=lambda r: (r["catalogue"], r["source_id"], r["match_id"]),
        attr_fn=lambda r: (r.get("variability_flag"), r.get("type"), r.get("other_types"), r.get("separation_arcsec")),
        label=catalogue,
    )
    return prepared


def source_summary(sid, matches, reasons):
    sid = lm.require_positive_int64(sid, "source_id")
    by_cat = {cat: [] for cat in CATALOGUES.values()}
    for match in matches:
        cat = match["catalogue"]
        if cat not in by_cat:
            raise ValueError(f"Unexpected novelty catalogue: {cat}")
        if "source_id" in match and match["source_id"] != sid:
            raise ValueError(f"Match source_id {match['source_id']} differs from summary source_id {sid}")
        by_cat[cat].append(match)

    vsx_rows = _prepare_positional_rows(sid, by_cat[CATALOGUES[VSX]], CATALOGUES[VSX])
    simbad_rows = _prepare_positional_rows(sid, by_cat[CATALOGUES[SIMBAD]], CATALOGUES[SIMBAD])
    dr4_rows = by_cat[CATALOGUES[DR4]]

    all_reasons = [f"{CATALOGUES[key]}: {reasons[key]}" for key in CATALOGUES if key in reasons]
    all_notes = []
    row = dict(source_id=sid)

    vsx_n = 0
    if VSX in reasons:
        row.update(
            novelty_vsx_n_matches=None, novelty_vsx_missing_reason=reasons[VSX],
            novelty_vsx_n_usable=None, novelty_vsx_ambiguous=None, novelty_vsx_n_ambiguous=None,
            novelty_vsx_n_flag0=None, novelty_vsx_n_flag1=None,
            novelty_vsx_n_flag2=None, novelty_vsx_n_flag3=None,
            novelty_vsx_n_usable_flag0=None, novelty_vsx_n_usable_flag1=None,
            novelty_vsx_n_usable_flag2=None, novelty_vsx_n_usable_flag3=None,
        )
    else:
        usable_vsx = [r for r in vsx_rows if r["usable"]]
        ambig_vsx = [r for r in vsx_rows if not r["usable"]]
        if ambig_vsx and usable_vsx:
            raise ValueError(f"{sid}: VSX cannot have both usable and ambiguous associations")
        vsx_all_counts, vsx_counts = Counter(), Counter()
        vsx_flag_notes = []
        for r in vsx_rows:
            flag = lm.validate_vsx_flag(r.get("variability_flag"))
            _, _, flag_note = lm.classify_vsx_flag(flag)
            vsx_all_counts[flag] += 1
            if r["usable"]:
                vsx_counts[flag] += 1
            if flag_note and flag_note not in vsx_flag_notes:
                vsx_flag_notes.append(flag_note)
        vsx_n = len(vsx_rows)
        if ambig_vsx:
            all_notes.append(f"{CATALOGUES[VSX]}: vsx_association_ambiguous")
        for flag_note in vsx_flag_notes:
            all_notes.append(f"{CATALOGUES[VSX]}: {flag_note}")
        row.update(
            novelty_vsx_n_matches=vsx_n, novelty_vsx_missing_reason=None,
            novelty_vsx_n_usable=len(usable_vsx), novelty_vsx_ambiguous=bool(ambig_vsx),
            novelty_vsx_n_ambiguous=len(ambig_vsx),
            novelty_vsx_n_flag0=vsx_all_counts[0], novelty_vsx_n_flag1=vsx_all_counts[1],
            novelty_vsx_n_flag2=vsx_all_counts[2], novelty_vsx_n_flag3=vsx_all_counts[3],
            novelty_vsx_n_usable_flag0=vsx_counts[0], novelty_vsx_n_usable_flag1=vsx_counts[1],
            novelty_vsx_n_usable_flag2=vsx_counts[2], novelty_vsx_n_usable_flag3=vsx_counts[3],
        )

    sim_n = simbad_var_total = 0
    if SIMBAD in reasons:
        row.update(
            novelty_simbad_n_matches=None, novelty_simbad_missing_reason=reasons[SIMBAD],
            novelty_simbad_n_usable=None, novelty_simbad_ambiguous=None, novelty_simbad_n_ambiguous=None,
            novelty_simbad_n_variable=None,
            novelty_simbad_n_usable_variable=None, novelty_simbad_n_usable_yso=None,
            novelty_simbad_n_usable_non_variable=None,
        )
    else:
        usable_sim = [r for r in simbad_rows if r["usable"]]
        ambig_sim = [r for r in simbad_rows if not r["usable"]]
        if ambig_sim and usable_sim:
            raise ValueError(f"{sid}: SIMBAD cannot have both usable and ambiguous associations")
        simbad_usable_var = simbad_usable_yso = simbad_usable_non_var = 0
        sim_type_notes = []
        for r in simbad_rows:
            cls = lm.classify_simbad_types(r.get("type"), r.get("other_types"))
            if cls.is_variable:
                simbad_var_total += 1
            if r["usable"]:
                if cls.is_variable:
                    simbad_usable_var += 1
                else:
                    simbad_usable_non_var += 1
                if cls.has_yso_context:
                    simbad_usable_yso += 1
            for note in cls.notes:
                if note not in sim_type_notes:
                    sim_type_notes.append(note)
        sim_n = len(simbad_rows)
        if ambig_sim:
            all_notes.append(f"{CATALOGUES[SIMBAD]}: simbad_association_ambiguous")
        for type_note in sim_type_notes:
            all_notes.append(f"{CATALOGUES[SIMBAD]}: {type_note}")
        row.update(
            novelty_simbad_n_matches=sim_n, novelty_simbad_missing_reason=None,
            novelty_simbad_n_usable=len(usable_sim), novelty_simbad_ambiguous=bool(ambig_sim),
            novelty_simbad_n_ambiguous=len(ambig_sim),
            novelty_simbad_n_variable=simbad_var_total,
            novelty_simbad_n_usable_variable=simbad_usable_var, novelty_simbad_n_usable_yso=simbad_usable_yso,
            novelty_simbad_n_usable_non_variable=simbad_usable_non_var,
        )

    dr4_n = 0 if DR4 in reasons else len(dr4_rows)
    row["novelty_dr4_veb_n_matches"] = None if DR4 in reasons else dr4_n
    row["novelty_dr4_veb_missing_reason"] = reasons.get(DR4)

    missing_reason = "; ".join(all_reasons) or None
    notes = "; ".join(all_notes) or None
    if vsx_n > 0 or simbad_var_total > 0 or dr4_n > 0:
        status = KNOWN_VARIABLE
    elif missing_reason is not None:
        status = None
    elif sim_n > 0:
        status = KNOWN_OBJECT
    else:
        status = NO_MATCH

    return dict(source_id=sid, novelty_status=status, novelty_missing_reason=missing_reason,
                novelty_notes=notes, **{k: v for k, v in row.items() if k != "source_id"})


def input_sources(data):
    """Read the release roster and its verified bucket astrometry."""
    from . import candidates as roster

    candidates, _ = roster.read_roster_sets(data / "candidates" / "candidates.parquet")
    path = data / "esa" / "source.parquet"
    sources = {}
    if path.is_file():
        for row in read_input(path, [("source_id", I), *((name, F) for name in ("ra", "dec", "ref_epoch", "pmra", "pmdec"))]):
            sid = row["source_id"]
            if sid not in candidates or sid in sources:
                raise ValueError(f"Unexpected or duplicate ESA source_id: {sid}")
            sources[sid] = row
    candidate_receipts(data, "source", sources.values(), candidates)
    return candidates, sources


def _snapshot_not_sent_reasons(snapshot, simbad_meta, *, export_receipt=None, not_sent=None):
    """Derive {source_id: reason} from the pinned ATT export.json and not-sent.parquet (never tiers/ or tables/)."""
    if (export_receipt is None) != (not_sent is None):
        raise ValueError("Supply both export_receipt and not_sent together")
    if simbad_meta is None:
        if export_receipt is not None:
            raise ValueError("Export receipt and not-sent roster require a SIMBAD snapshot")
        return {}
    receipt_path = Path(export_receipt) if export_receipt is not None else snapshot / store.EXPORT_RECEIPT
    not_sent_path = Path(not_sent) if not_sent is not None else snapshot / store.NOT_SENT_ASSET
    return shortlist_scope.read_verified_not_sent_reasons(
        receipt_path,
        not_sent_path,
        expected_short_list_sha256=simbad_meta["short_list_sha256"],
        expected_short_list_rows=simbad_meta["rows"],
    )


def run(data, snapshot, *, export_receipt=None, not_sent=None):
    out = data / "novelty"
    for name in ("sources.parquet", "matches.parquet", "shares.parquet", "endpoints.parquet",
                 "log.parquet", store.MANIFEST):
        (out / name).unlink(missing_ok=True)
    manifest, manifest_sha = store.validate(snapshot)
    simbad_meta, vsx_meta = manifest[SIMBAD], manifest[VSX]
    timestamps = [meta["retrieved_utc"] for meta in (vsx_meta, simbad_meta) if meta is not None]
    combined = dict(snapshot_sha256=manifest_sha, snapshot_retrieved_utc=max(timestamps, key=store.utc))
    candidates, sources = input_sources(data)
    not_sent_reasons = _snapshot_not_sent_reasons(
        snapshot, simbad_meta, export_receipt=export_receipt, not_sent=not_sent,
    )
    dr4_list, dr4_missing = dr4_matches(data, candidates)
    positional = []
    missing = {DR4: dr4_missing, VSX: {}, SIMBAD: {}}
    endpoints = []
    ordered_ids = sorted(candidates)
    out.mkdir(parents=True, exist_ok=True)
    vsx_positions = list(positions(candidates, sources, VSX))
    vsx_ids = {row[0] for row in vsx_positions}
    positional.extend(local_vsx(snapshot / "vsx.parquet", vsx_positions))
    # The post-rebuild query uses the exact short-list coordinates shared with ATLAS.
    simbad_positions = {sid: (ra, dec) for sid, ra, dec in vsx_positions}
    simbad = {}
    frozen_rows = pq.read_table(snapshot / "simbad.parquet").to_pylist() if simbad_meta is not None else []
    for row in frozen_rows:
        sid = row["source_id"]
        if sid is None or sid < 1 or sid in simbad:
            raise ValueError(f"Invalid or duplicate SIMBAD snapshot source_id: {sid}")
        simbad[sid] = row
    for sid in ordered_ids:
        reason = None if sid in vsx_ids else "No usable Gaia coordinates"
        if reason:
            missing[VSX][sid] = reason
        endpoints.append(dict(source_id=sid, catalogue=CATALOGUES[VSX],
                              endpoint="LOCAL_SNAPSHOT" if not reason else None,
                              url=vsx_meta["source_url"] if not reason else None,
                              answered_utc=vsx_meta["retrieved_utc"] if not reason else None,
                              missing_reason=reason, **combined))

        response, endpoint, answered = simbad.get(sid), None, None
        not_sent_reason = not_sent_reasons.get(sid)
        if not_sent_reason is not None:
            if response is not None:
                raise ValueError(f"SIMBAD snapshot contains not-sent/non-Tier-A source_id {sid} ({not_sent_reason}) under ATT=(a)")
            reason = not_sent_reason
        elif simbad_meta is None:
            reason = store.SIMBAD_NOT_QUERIED
        elif response is None:
            reason = SIMBAD_NOT_QUERIED_FOR_SOURCE
        elif sid not in simbad_positions:
            reason = "No usable Gaia coordinates"
        elif simbad_positions[sid] != (response["ra"], response["dec"]):
            reason = "SIMBAD snapshot has no answer at these Gaia coordinates"
        elif response["status"] == "MISSING" and response["missing_reason"] and response["answers"] is None:
            reason = response["missing_reason"]
        else:
            endpoint, answered = response["endpoint"], response["answered_utc"]
            answers = response["answers"]
            if (endpoint not in store.SIMBAD_URLS or response["query"] != simbad_meta["adql"]
                    or answers is None or response["missing_reason"] is not None
                    or response["status"] != ("RETURNED" if answers else "EMPTY")):
                raise ValueError(f"Invalid SIMBAD snapshot status for source_id {sid}")
            store.utc(answered)
            for answer in answers:
                if not answer["match_id"] or not finite(answer["sep_deg"]) or answer["sep_deg"] < 0:
                    raise ValueError(f"Invalid SIMBAD snapshot answer for source_id {sid}")
            positional.extend(tap_matches(SIMBAD, [dict(answer, source_id=sid) for answer in answers]))
            reason = None
        if reason:
            missing[SIMBAD][sid] = reason
        endpoints.append(dict(source_id=sid, catalogue=CATALOGUES[SIMBAD], endpoint=endpoint,
                              url=store.SIMBAD_URLS.get(endpoint), answered_utc=answered,
                              missing_reason=reason, **combined))
    matches = dr4_list + lm.resolve_positional_associations(positional)
    by_id = defaultdict(list)
    matches.sort(key=lambda row: (row["source_id"], row["catalogue"], row["match_id"],
                                  row["separation_arcsec"] or 0, row["gaia_solution_id"] or 0))
    for row in matches:
        by_id[row["source_id"]].append(row)
    summary = [source_summary(sid, by_id[sid], {key: why[sid] for key, why in missing.items() if sid in why})
               for sid in ordered_ids]
    summary = [row | combined for row in summary]
    write_table(out / "matches.parquet", pa.Table.from_pylist([row | combined for row in matches], schema=MATCH_SCHEMA))
    write_table(out / "endpoints.parquet", pa.Table.from_pylist(endpoints, schema=ENDPOINT_SCHEMA))
    receipt = (pq.read_table(snapshot / "simbad_requests.parquet", columns=store.REQUEST_SCHEMA.names[:-1]).to_pylist()
               if simbad_meta is not None else [])
    write_table(out / "log.parquet", pa.Table.from_pylist([row | combined for row in receipt],
                                                        schema=LOG_SCHEMA))
    (out / store.MANIFEST).write_bytes((snapshot / store.MANIFEST).read_bytes())
    write_table(out / "sources.parquet", pa.Table.from_pylist(summary, schema=SUMMARY_SCHEMA))
    return summary


G_FIRST, G_SECOND, G_THIRD = cfg.NOVELTY_G_EDGES
G_BINS = (f"G<{G_FIRST}", f"{G_FIRST}<=G<{G_SECOND}", f"{G_SECOND}<=G<={G_THIRD}", f"G>{G_THIRD}", "MISSING")
SCAN_GROUPS = ("SINGLE", "MULTI", "OTHER")


def g_bin(g):
    if not finite(g):
        return G_BINS[4]
    return G_BINS[0 if g < G_FIRST else 1 if g < G_SECOND else 2 if g <= G_THIRD else 3]


def scan_group(candidate_class):
    if candidate_class == "SINGLE_EVENT_UNCONFIRMED":
        return "SINGLE"
    if candidate_class in (*cfg.TIER_A_CLASSES, "TIER_B"):
        return "MULTI"
    return "OTHER"


def stratified_shares(candidates):
    counts = defaultdict(Counter)
    for row in candidates:
        cls, status = row["candidate_class"], row["novelty_status"]
        reason = row["novelty_missing_reason"]
        incomplete = reason is not None
        if all(f"novelty_{key}_missing_reason" in row for key in CATALOGUES):
            cat_incomplete = any(row[f"novelty_{key}_missing_reason"] is not None for key in CATALOGUES)
            if incomplete != cat_incomplete:
                raise ValueError("novelty_missing_reason disagrees with per-catalogue missing reasons")
        valid = bool(reason) and status in (None, KNOWN_VARIABLE) if incomplete else status in OUTCOMES
        if not valid:
            raise ValueError(f"Invalid novelty status for this coverage: {status}")
        for population in (("ALL", cls) if cls in cfg.TIER_A_CLASSES else ("ALL",)):
            for mag in ("ALL", g_bin(row["phot_g_mean_mag"])):
                for scans in ("ALL", scan_group(cls)):
                    counts[population, mag, scans][incomplete, status] += 1
    for population in ("ALL", *cfg.TIER_A_CLASSES):
        for mag in ("ALL", *G_BINS):
            for scans in ("ALL", *SCAN_GROUPS):
                group = counts[population, mag, scans]
                total = sum(group.values())
                n = sum(group[False, status] for status in OUTCOMES)
                for status in OUTCOMES:
                    count = group[False, status]
                    low, high = wilson(count, n)
                    yield dict(population=population, g_bin=mag, scan_group=scans, outcome=status,
                               n_total=total, n_classified=n, n_missing=total - n,
                               n_incomplete_known_variable=group[True, KNOWN_VARIABLE], count=count,
                               share=count / n if n else None, wilson_low=low, wilson_high=high)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--export-receipt", type=Path, default=None)
    parser.add_argument("--not-sent", type=Path, default=None)
    args = parser.parse_args(argv)
    try:
        summary = run(args.data, args.snapshot, export_receipt=args.export_receipt, not_sent=args.not_sent)
        # Deliberate SIMBAD scope is not a rebuild error. The rows still record incomplete coverage.
        planned = (
            None,
            store.SIMBAD_NOT_QUERIED,
            SIMBAD_NOT_QUERIED_FOR_SOURCE,
            *shortlist_scope.NOT_SENT_REASONS,
        )
        return int(any(row["novelty_vsx_missing_reason"] or row["novelty_dr4_veb_missing_reason"]
                       or row["novelty_simbad_missing_reason"] not in planned for row in summary))
    except Exception as exc:
        print(f"novelty: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
