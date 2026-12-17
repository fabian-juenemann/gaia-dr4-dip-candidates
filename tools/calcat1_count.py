"""Count measurement-only ASAS-SN supply against the pinned literature footprint."""

if __name__ == "__main__":
    from tools.calcat1_count import main
    raise SystemExit(main())

import argparse
from collections import Counter
import csv
import json
import os
from pathlib import Path
import re
import subprocess
from types import SimpleNamespace

import pyarrow.parquet as pq

from cat1.archival.schema import finite, position
from cat1.calibration import literature_truth as lit
from cat1.calibration.inputs import object_url, unique
from cat1.calibration.literature_adapters import PRODUCTION_CATALOGUES_D11B, number, period_ratio, ztf_purity_note
from cat1.calibration.scope import CALIBRATION_G_EDGES as EDGES, g_bin
from tools.backup_manifest import OutputMembers, refuse_upload_root, staged_output
from tools.calcat1_fetch import BUCKET, CAP, CATALOGUES, PROJECT, digest, load_manifest

# Source: research/a9lit1_report.md, M1 exact D11-B snapshot; not a new LIT pin.
BASE_MANIFEST = "44fc9ba311582d6adf0991bf449c758ddcf7ba2cd028166830ee1272c617338f"
BASE_PARQUET = "c3d76c6074f89053e2cc53ebfdfdc3bb56e9d4b9c629ade86f4b9fd49accd094"
BASE_OBJECT = "v1_release/snapshots/literature/lit20261210/literature.parquet"
BASE_GENERATION = "1796900500531089"  # research/a8pB_bootstrap_request_20261210.json, approved snapshot input.
MANIFEST_GENERATION = "1796900504054515"  # Box-staged A9 literature_build_receipt.json, outputs.
# Approximate supply gaps, owner_answer_20261211_calcat1_go.txt, scope discussion.
# No source found 2026-12-11 for the reserve loss rate (calsrc2 report, lines 31 and 42,
# searched FP25, the calibration plan, Christy section 2 and Rowan section 2).
NEED = {1: 855, 2: 220}  # PROPOSED 10% reserve, chosen after seeing DR4 data.
# Christy Table 1: detached Algol, beta Lyrae and W UMa binaries.
EB_CLASSES = {"EA", "EB", "EW"}
# Rowan et al. (2022), Table 1, and CDS column t0 (opened 2026-12-11 by CALCAT1):
# "time of superior conjunction", HJD offset in days, defined before seeing DR4 data.
ROWAN_OFFSET = 2456000


def records(root, ident):
    christy = ident == CATALOGUES[0]
    required = ({"RAdeg", "DEdeg", "Class", "P", "HJD"} if christy else
                {"RAJ2000", "DEJ2000", "Per", "t0"})
    text = (root / "ReadMe").read_text()
    block = re.search(r"Byte-by-byte Description of file:\s*table\.dat\s*\n(.*?)(?=\n\s*\n|\Z)", text, re.S)
    matches = re.findall(r"^\s*(\d+)\s*(?:-\s*(\d+))?\s+[A-Z][\d.]+\s+(\S+)\s+(\S+)", block[1], re.M) if block else []
    # CDS may alias RAdeg/DEdeg to the display labels RAJ2000/DEJ2000.
    aliases = {} if christy else {"RAdeg": "RAJ2000", "DEdeg": "DEJ2000"}
    fields = {}
    for first, last, unit, raw_label in matches:
        label = aliases.get(raw_label, raw_label)
        if label not in required:
            continue
        if label in fields or (label not in {"Class"} and unit != ("deg" if label.startswith(("RA", "DE")) else "d")):
            raise ValueError(f"{ident}: ambiguous CDS table field or unexpected unit")
        fields[label] = slice(int(first) - 1, int(last or first))
    if set(fields) != required:
        raise ValueError(f"{ident}: required CDS byte columns not found")
    with (root / "table.dat").open("rb") as stream:
        for line in stream:
            def token(key):
                return line[fields[key]].strip().decode("ascii")
            ra, dec = ("RAdeg", "DEdeg") if christy else ("RAJ2000", "DEJ2000")
            yield dict(ra=number(token(ra)), dec=number(token(dec)), eb=not christy or token("Class") in EB_CLASSES,
                       period=number(token("P" if christy else "Per")), epoch=number(token("HJD" if christy else "t0")))


def has_reference_ephemeris(row, ident):
    offset = 0 if ident == CATALOGUES[0] else ROWAN_OFFSET
    return finite(row["epoch"]) and row["epoch"] + offset > 0 and finite(row["period"]) and row["period"] > 0


def pinned_ids(path):
    if digest(path) != BASE_PARQUET:
        raise ValueError("Pinned literature Parquet digest mismatch")
    return set(unique(lit.staged_rows(path, ("source_id",), None)))


def pinned_paths(root, raw):
    manifest = lit.manifest_object(raw, BASE_MANIFEST, expected_catalogues=PRODUCTION_CATALOGUES_D11B)
    if manifest["catalogues"].keys() != set(PRODUCTION_CATALOGUES_D11B):
        raise ValueError("Pinned literature manifest is incomplete")
    paths = {}
    for role in (*lit.GAIA_ROLES, *lit.ROSTERS):
        pin = manifest[role]
        local = root / pin["local_file"]
        if not local.exists():
            bucket_path = pin["uri"].removeprefix(BUCKET + "/")
            gcs_read(object_url(bucket_path, pin["generation"]), local)
        if digest(local) != pin["sha256"]:
            raise ValueError(f"Pinned input digest mismatch: {role}")
        paths[role] = local
    return paths, manifest["catalogues"]["tess"]["coordinate_epoch_jyear"]


def measure(catalogues, paths, baseline, *, epoch=None):
    excluded, sources, eb = lit.staged_data(paths)
    if not sources or not eb or not baseline:
        raise ValueError("Empty pinned Gaia or literature input")
    policy, _, _ = lit.read_proposal(staging=True)
    # J2000 positions, as for the pinned literature. No calibrated ASAS-SN/Gaia colour cut.
    matcher = lit.GaiaMatch(sources, epoch if epoch is not None else 2000.0, policy["match_radius_arcsec"])
    totals = Counter(rows_read=0, unbinned=0)
    catalogue_totals = {}
    bins = {i: Counter(rows_read=0, matched=0, admissible_rows=0) for i in range(1, len(EDGES))}
    cohorts, ephemerides = set(), set()
    for ident, root in catalogues.items():
        local, ephem = Counter(), set()
        start = totals["rows_read"]
        for row in records(root, ident):
            totals["rows_read"] += 1
            if position(row["ra"], row["dec"]):
                match, reason = matcher.match(SimpleNamespace(ra=row["ra"], dec=row["dec"]))
            else:
                match, reason = None, "missing_position"
            if match is None:
                totals[reason] += 1
                totals["unbinned"] += 1
                continue
            star, _ = match
            b = g_bin(EDGES, star["phot_g_mean_mag"])
            if b is None:
                totals["outside_or_missing_gaia_g"] += 1
                totals["unbinned"] += 1
                continue
            bins[b].update(("rows_read", "matched"))
            sid = star["source_id"]
            frequency = eb.get(sid, {}).get("frequency")
            if (not row["eb"] or sid in excluded or not finite(frequency) or frequency <= 0
                    or period_ratio(row["period"] * lit.TDB_TO_TCB, 1 / frequency,
                                    policy["period_relative_tolerance"], policy["allow_half_double_aliases"]) is None):
                continue
            key = b, sid
            local[key] += 1
            if has_reference_ephemeris(row, ident):
                ephem.add(key)
        # Production discards multiple admissible ephemerides within one catalogue.
        accepted = {key for key, n in local.items() if n == 1}
        for b, _ in accepted:
            bins[b]["admissible_rows"] += 1
        cohorts.update(accepted)
        ephemerides.update(accepted & ephem)
        catalogue_totals[f"{ident}/table.dat"] = totals["rows_read"] - start
        print(f"{ident}: matched and filtered staged table", flush=True)
    rows = []
    for b, counts in bins.items():
        ids = {sid for band, sid in cohorts if band == b}
        # Neither bulk table publishes a time-qualified primary window. HJD/P or
        # superior-conjunction t0/Per alone is not a primary minimum, width or timing bound.
        rows.append(dict(g_bin=b, g_lower_exclusive=EDGES[b - 1], g_upper_inclusive=EDGES[b],
                         **counts, admissible_unique=len(ids), new_unique=len(ids - baseline),
                         reference_ephemeris_unique=sum(band == b for band, _ in ephemerides),
                         usable_window_unique=0, new_usable_window_unique=0, proposed_additional_need=NEED.get(b),
                         unfilled_from_verified_table_windows=NEED.get(b)))
    return rows, dict(totals, by_input_file=catalogue_totals)


def write_results(out, rows, totals, code_sha):
    with staged_output(out, members=OutputMembers(required=("counts.tsv", "counts.json"))) as ready:
        ready.mkdir(parents=True, exist_ok=True)
        _write_results(ready, rows, totals, code_sha)


def _write_results(out, rows, totals, code_sha):
    tsv = out / "counts.tsv"
    with tsv.open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), delimiter="\t")
        writer.writeheader()
        writer.writerows(rows)
    with (out / "counts.json").open("x") as stream:
        json.dump(dict(code_sha=code_sha, status="MEASUREMENT_ONLY", scope="pinned Gaia projection footprint",
                       window_scope="table-backed verified primary windows only, no light-curve modelling",
                       reserve="PROPOSED 10%, chosen after seeing DR4 data", pinned_literature=ztf_purity_note(),
                       raw_row_totals=totals, bins=rows), stream, indent=2)
        stream.write("\n")


def gcs_read(uri, path):
    subprocess.run(["gcloud", "storage", "cp", f"--project={PROJECT}", uri, str(path)], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--gaia", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    refuse_upload_root(args.gaia)
    args.gaia.mkdir(parents=True, exist_ok=True)
    path = args.gaia / "literature_manifest.json"
    if not path.exists():
        gcs_read(object_url(BASE_OBJECT.removesuffix("literature.parquet") + path.name, MANIFEST_GENERATION), path)
    paths, epoch = pinned_paths(args.gaia, path.read_bytes())
    baseline = args.gaia / "literature.parquet"
    if not baseline.exists():
        gcs_read(object_url(BASE_OBJECT, BASE_GENERATION), baseline)
    docs = [load_manifest(args.root / ident, ident) for ident in CATALOGUES]
    if max(sum(doc[key] for doc in docs) for key in ("logical_bytes", "wire_bytes")) > CAP:
        raise ValueError("Combined 5 GiB cap exceeded")
    rows, totals = measure({ident: args.root / ident for ident in CATALOGUES}, paths, pinned_ids(baseline), epoch=epoch)
    write_results(args.out, rows, totals, os.environ.get("WORK_CODE_SHA"))
    print(f"Counted {totals['rows_read']} staged table rows, {len(rows)} Gaia G bins", flush=True)
