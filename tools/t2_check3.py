"""Check 1 and check 3 per gaia_source origin type over all run-list stars (owner T2CHK3 = (b), 2026-12-10).

Reads, read only, the complete verified bucket copy of AllSourceAstrometry (ASA) and GaiaSource through
cat1.fetch_bucket.Archive, and the DZA stage-2 EpochAstrometry tiles through cat1.dza_stage2.Reader with the
verified manifest. For every run-list star it takes the Eq. 75 parameters from cat1.source_astrometry.eq75_parameters
(gaia_source for ASA-origin stars, the ASA AGIS DR4 row for every other origin, type gates skipped for the check)
and computes, per origin type:

- check 1: the epoch reference point ra0/dec0 against the ASA ra/dec (counts within CHECK1_TOL_MAS);
- check 3: the normalised AF residual (centroid_pos_al - calc_pos_al_eq75) / centroid_pos_error_al over the
  used_by_agis_al AF1 to AF9 slots of unmarked, non-blended, non-multipeak transits, with its median, unscaled
  MAD and max abs, and the pass flag of the unchanged criterion |MAD - 0.674| <= 0.05.

The ASA-origin stars give the reference row. A partially staged ASA copy makes every shard refuse (fail closed).

Steps (each deterministic, no bucket write, no external request):
  shard   SHARD_INDEX/SHARD_COUNT from the environment; regions of the ASA index that hold run-list stars,
          sorted, region i goes to shard i % SHARD_COUNT. Writes shard JSON and a residual Parquet file.
  merge   all shard outputs into t2_check3.json and t2_check3.md.
  record  the merged JSON into research/t2_check3_record.json (Part 3: the only switch-on input).
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.t2_check3 import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import subprocess
import sys
import time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import calc_pos_al, dza_runlist, fetch_bucket, fetch_bulk as bulk, fetch_esa as esa, remark
from cat1 import source_astrometry as sa
from cat1.fetch_esa_full import BUCKET

VERSION = 1
REFERENCE_TYPE = calc_pos_al.ALLOWED_ORIGIN
# gaia_source astrometry_origin values of the 9,417 non-ASA run-list stars (research/t2asa1_report.md step 2).
NON_ASA_TYPES = ("gaia_source_environment", "nss_two_body_orbit", "nss_acceleration_astro", "nss_vim_fl",
                 "nss_multiple_orbits")
TYPES = (REFERENCE_TYPE, *NON_ASA_TYPES)
# Rule 28: check 3 pass criterion, unchanged from research/t2asa1_report.md ("Pass: |MAD - 0.674| <= 0.05", set by
# the t2asa1 job before its probe, 2026-12-10) and fixed by owner T2CHK3 = (b) (ctx_owner_answer_20261210_page_n.txt,
# "Regel unverändert"). 0.674 is the unscaled MAD of a unit normal (pc1e: N(0, 1) "MAD = 0.6745"); pc1e measured
# 0.6811 on ASA 6p (research/dza/pc1e_report.md, section 3). Chosen after seeing DR4 data (pc1e).
MAD_CENTRE = 0.674
MAD_HALF_WIDTH = 0.05
# Rule 28: check 1 tolerance 1 uas (0.001 mas), research/t2asa1_report.md step 4: "no source found (DR4 25.2.1, 25.3.1
# and Hernandez et al. 2026 5.1.2 searched 2026-12-10)", chosen before the probe, far below the 300 mas Test 2 limit.
CHECK1_TOL_MAS = 0.001
# Rule 28: unmarked transits exclude marked dip windows padded by 0.5 d on each side, as pc1e
# (research/dza/pc1e_report.md:125, "[t_start - 0.5 d, t_end + 0.5 d]") and t2asa1 step 4; unchanged so check 3
# keeps its preregistered sample definition. No external source; chosen after seeing DR4 data (pc1e).
UNMARKED_PAD_D = 0.5
NS_PER_DAY = 86400.0 * 1e9
ASA_PREFIX = f"{BUCKET}/v1_release/esa_full_staging"
DZA_PREFIX = f"{BUCKET}/v1_release/dza/stage2_rows_20261209/out/shards"
DZA_PLAN_PREFIX = f"{BUCKET}/v1_release/dza/stage2_plan_20261209/out/shards"
RECORD = Path(__file__).resolve().parents[1] / "research" / "t2_check3_record.json"
# technical: thread count for verifying receipts and prefetching regions (I/O bound); it cannot change a value.
WORKERS = 16


class Incomplete(RuntimeError):
    """The staged ASA copy is not complete and verified; nothing is computed."""


def sha256_bytes(raw):
    return hashlib.sha256(raw).hexdigest()


def code_sha():
    try:
        out = subprocess.run(["git", "-C", str(Path(__file__).resolve().parents[1]), "rev-parse", "HEAD"],
                             capture_output=True, text=True, check=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip()


def index_digest(index):
    """SHA-256 over the verified index entries (path, bytes, md5), so shards prove they read one copy."""
    lines = (f"{f.path}\t{f.size}\t{f.md5}" for files in index.regions.values() for f in files)
    return sha256_bytes("\n".join(sorted(lines)).encode())


def require_complete(archive, product, workers=WORKERS):
    """Every file of the staged index must have a valid receipt and match it; else raise Incomplete."""
    try:
        index = archive.index(product)
    except fetch_bucket.Unavailable as exc:
        raise Incomplete(f"{product} index not staged: {exc}") from exc
    files = [f for entries in index.regions.values() for f in entries]

    def check(file):
        try:
            archive.verify(product, file)
        except (fetch_bucket.Unavailable, ValueError) as exc:
            return f"{file.path}: {exc}"
        return None

    with ThreadPoolExecutor(max_workers=workers) as pool:
        failures = sorted(filter(None, pool.map(check, files)))
    if failures:
        raise Incomplete(f"{product}: {len(failures)} of {len(files)} files not staged and verified, "
                         f"first {failures[0]}")
    return dict(files=len(files), bytes=sum(f.size for f in files), regions=len(index.regions),
                index_sha256=index_digest(index))


def read_targets(path, ids):
    """Marked transit IDs and padded windows per run-list source from the pinned all57k_targets.parquet."""
    raw = Path(path).read_bytes()
    if sha256_bytes(raw) != remark.TARGET_SHA:
        raise ValueError(f"{path}: SHA-256 is not the pinned {remark.TARGET}")
    table = pq.read_table(pa.BufferReader(raw), columns=list(TARGET_COLUMNS))
    return marks_from(table, ids), sha256_bytes(raw)


TARGET_COLUMNS = ("source_id", "transit_id", "t_start_gaia", "t_end_gaia")


def marks_from(table, ids):
    marks = defaultdict(lambda: dict(transit_ids=set(), windows=[], events_without_window=0))
    for sid, tid, start, end in zip(*(table[name].to_pylist() for name in TARGET_COLUMNS), strict=True):
        if sid not in ids:
            continue
        mark = marks[sid]
        if tid is not None:
            mark["transit_ids"].add(tid)
        if start is not None and end is not None and start <= end:
            mark["windows"].append((start - UNMARKED_PAD_D, end + UNMARKED_PAD_D))
        elif tid is None:
            mark["events_without_window"] += 1
    return dict(marks)


def new_stats():
    return dict(stars=0, stars_with_asa_row=0, stars_with_eq75_parameters=0, param_reasons=Counter(),
                dza_unavailable_stars=Counter(), epoch_rows=0, events_without_window=0,
                excluded=Counter(), unmarked_transits=0, transits_computed=0, refused=Counter(), af_slots=0,
                check1_rows=0, check1_rows_without_reference=0, check1_within=0, check1_max_sep_mas=0.0)


def separation_mas(ra0, dec0, ra, dec):
    dra = (ra0 - ra) * math.cos(math.radians(dec))
    return math.hypot(dra, dec0 - dec) * 3.6e6


def finite(value):
    return value is not None and math.isfinite(value)


def transit_time_days(row):
    """Mean AF1 to AF9 obs_time_tcb in days (TCB minus JD 2455197.5, same scale as t_start_gaia), as pc1e."""
    times = [t for t in (row.get("obs_time_tcb") or [])[calc_pos_al.AF_START:calc_pos_al.AF_END] if t is not None]
    return sum(times) / len(times) / NS_PER_DAY if times else None


def exclusion(row, mark):
    """Why a transit is not unmarked, or None."""
    if row.get("blended") or row.get("multipeak"):
        return "blended_or_multipeak"
    if row["transit_id"] in mark["transit_ids"]:
        return "marked_transit_id"
    t = transit_time_days(row)
    if t is None:
        return "no_af_time"
    if any(low <= t <= high for low, high in mark["windows"]):
        return "marked_window"
    return None


def residuals(row, values_mas):
    out = []
    used = row.get("used_by_agis_al") or []
    obs, err = row.get("centroid_pos_al") or [], row.get("centroid_pos_error_al") or []
    for k in range(calc_pos_al.AF_START, calc_pos_al.AF_END):
        if k >= len(used) or k >= len(obs) or k >= len(err) or not used[k]:
            continue
        w_obs, w_err, w_calc = obs[k], err[k], values_mas[k]
        if finite(w_obs) and finite(w_err) and w_err > 0 and w_calc is not None:
            out.append((w_obs - w_calc) / w_err)
    return out


def star(stats, values, gaia_row, asa_row, answer, mark):
    """Add one run-list star to its origin type's counts and residual list."""
    origin = gaia_row.get("astrometry_origin")
    kind = stats[origin]
    kind["stars"] += 1
    kind["stars_with_asa_row"] += asa_row is not None
    source = sa.eq75_parameters(gaia_row, asa_row, candidate_check=True)
    reason = source["astrometry_param_reason"]
    if reason:
        kind["param_reasons"][reason] += 1
    else:
        kind["stars_with_eq75_parameters"] += 1
    if answer.error:
        kind["dza_unavailable_stars"][answer.error] += 1
        return
    kind["events_without_window"] += mark["events_without_window"]
    for row in answer.rows:
        kind["epoch_rows"] += 1
        if finite(row.get("ra0")) and finite(row.get("dec0")) and asa_row is not None:
            sep = separation_mas(row["ra0"], row["dec0"], asa_row["ra"], asa_row["dec"])
            kind["check1_rows"] += 1
            kind["check1_within"] += sep <= CHECK1_TOL_MAS
            kind["check1_max_sep_mas"] = max(kind["check1_max_sep_mas"], sep)
        else:
            kind["check1_rows_without_reference"] += 1
        why = exclusion(row, mark)
        if why:
            kind["excluded"][why] += 1
            continue
        kind["unmarked_transits"] += 1
        if reason:
            kind["refused"][reason] += 1
            continue
        result = calc_pos_al.calc_pos_al_eq75(row, source)
        if not result.available:
            kind["refused"][result.reason] += 1
            continue
        kind["transits_computed"] += 1
        found = residuals(row, result.values_mas)
        kind["af_slots"] += len(found)
        values[origin].extend(found)


def region_stars(index, ids):
    by_region = defaultdict(list)
    for sid in sorted(ids):
        region = bulk.longest_region(sid, index.regions)
        if region is None:
            raise Incomplete(f"No indexed {sa.ASA_DATASET} region for run-list source {sid}")
        by_region[region].append(sid)
    return by_region


def shard_regions(regions, index, count):
    ordered = sorted(regions)
    return [region for number, region in enumerate(ordered) if number % count == index]


def load_region(archive, reader, sids):
    touched = set()
    gaia = [row for batch in archive.raw(sa.DATASET, sids, list(sa.GAIA_SOURCE_NAMES), touched)
            for row in batch.select(list(sa.GAIA_SOURCE_NAMES)).to_pylist()]
    asa = {}
    for batch in archive.raw(sa.ASA_DATASET, sids, list(sa.ASA_NAMES), touched):
        for row in batch.select(list(sa.ASA_NAMES)).to_pylist():
            if row["source_id"] in asa:
                raise ValueError(f"Duplicate {sa.ASA_DATASET} rows for {row['source_id']}")
            asa[row["source_id"]] = row
    found = [row["source_id"] for row in gaia]
    if len(found) != len(set(found)) or set(found) != set(sids):
        raise ValueError(f"GaiaSource rows do not match the {len(sids)} requested run-list sources")
    answers = reader.read_points([esa.Job("ast", (sid,)) for sid in sids], raise_on_integrity=True)
    return gaia, asa, dict(zip(sids, answers, strict=True))


def compute(rows_by_region, marks, stats=None, values=None):
    """Per type counts and residual lists for loaded regions; pure, used by the shard step and the real-data test."""
    stats = defaultdict(new_stats) if stats is None else stats
    values = defaultdict(list) if values is None else values
    for gaia, asa, answers in rows_by_region:
        for gaia_row in sorted(gaia, key=lambda r: r["source_id"]):
            sid = gaia_row["source_id"]
            mark = marks.get(sid, dict(transit_ids=set(), windows=[], events_without_window=0))
            star(stats, values, gaia_row, asa.get(sid), answers[sid], mark)
    unknown = set(stats) - set(TYPES)
    if unknown:
        raise ValueError(f"Unexpected astrometry_origin values {sorted(map(str, unknown))}")
    return stats, values


def plain(stats):
    out = {}
    for kind in TYPES:
        if kind not in stats:
            continue
        out[kind] = {key: (dict(sorted(value.items())) if isinstance(value, Counter) else value)
                     for key, value in sorted(stats[kind].items())}
    return out


def summary(values):
    arr = np.sort(np.asarray(values, dtype=np.float64))
    if not arr.size:
        return dict(median=None, mad=None, max_abs=None)
    median = float(np.median(arr))
    return dict(median=median, mad=float(np.median(np.abs(arr - median))), max_abs=float(np.max(np.abs(arr))))


def verdict(row):
    """Pass flags from the counts and statistics alone (the record step recomputes them the same way)."""
    check3 = row["af_slots"] > 0 and row["mad"] is not None and abs(row["mad"] - MAD_CENTRE) <= MAD_HALF_WIDTH
    check1 = row["check1_rows"] > 0 and row["check1_within"] == row["check1_rows"]
    complete = not row["dza_unavailable_stars"]
    return dict(check3_pass=bool(check3), check1_pass=bool(check1), epoch_data_complete=complete,
                **{"pass": bool(check3 and check1 and complete)})


def run_shard(args):
    started, cpu0 = time.time(), time.process_time()
    index_no, count = int(os.environ["SHARD_INDEX"]), int(os.environ["SHARD_COUNT"])
    if not 0 <= index_no < count:
        raise ValueError("SHARD_INDEX must be in [0, SHARD_COUNT)")
    runlist = dza_runlist.read(args.runlist)
    ids = set(runlist.strata)
    store = fetch_bucket.GCS()
    archive = fetch_bucket.Archive(store, args.prefix, dza_prefix=args.dza_prefix,
                                   dza_plan_prefix=args.dza_plan_prefix)
    complete = require_complete(archive, sa.ASA_DATASET)
    index = archive.index(sa.ASA_DATASET)
    by_region = region_stars(index, ids)
    regions = shard_regions(by_region, index_no, count)
    if args.regions:
        regions = [r for r in regions if r in set(args.regions.split(","))]
    marks, targets_sha = read_targets(args.targets, ids)
    reader = archive.dza_reader()
    manifest = reader.manifest()
    stats, values = defaultdict(new_stats), defaultdict(list)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        # technical: load at most 2 x workers regions ahead so memory stays bounded; it cannot change a value.
        step = 2 * args.workers
        for start in range(0, len(regions), step):
            chunk = regions[start:start + step]
            compute(pool.map(lambda region: load_region(archive, reader, by_region[region]), chunk), marks,
                    stats, values)
            print(f"t2_check3 shard {index_no}/{count}: {start + len(chunk)} of {len(regions)} regions",
                  file=sys.stderr, flush=True)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    stem = f"t2_check3_shard_{index_no}of{count}"
    kinds = [kind for kind in TYPES for _ in values.get(kind, ())]
    flat = [v for kind in TYPES for v in sorted(values.get(kind, ()))]
    table = pa.table({"origin": pa.array(kinds, pa.string()), "residual": pa.array(flat, pa.float64())})
    pq.write_table(table, out / f"{stem}_residuals.parquet", compression="zstd")
    residual_sha = sha256_bytes((out / f"{stem}_residuals.parquet").read_bytes())
    doc = dict(version=VERSION, step="shard", shard_index=index_no, shard_count=count, code_sha=code_sha(),
               runlist_sha256=runlist.sha256, targets_sha256=targets_sha, asa=complete,
               dza_manifest_sha256=manifest.sha256, regions=regions, regions_with_runlist_stars=len(by_region),
               region_filter=args.regions or None,
               stars=sum(len(by_region[r]) for r in regions), residuals_file=f"{stem}_residuals.parquet",
               residuals_sha256=residual_sha, types=plain(stats))
    (out / f"{stem}.json").write_text(json.dumps(doc, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print(f"t2_check3 shard {index_no}/{count}: {len(regions)} regions, {doc['stars']} stars, "
          f"wall {time.time() - started:.1f} s, CPU {time.process_time() - cpu0:.1f} s, peak RSS {peak:.0f} MB",
          file=sys.stderr)
    return 0


def merge_docs(docs, residual_tables, expected_stars=dza_runlist.RUNLIST_COUNTS[0]):
    """Merge shard documents; refuses a missing, duplicate or inconsistent shard (fail closed)."""
    if not docs:
        raise ValueError("No shard outputs")
    count = docs[0]["shard_count"]
    keys = ("version", "shard_count", "code_sha", "runlist_sha256", "targets_sha256", "asa", "dza_manifest_sha256",
            "regions_with_runlist_stars")
    for doc in docs:
        if any(doc[key] != docs[0][key] for key in keys) or doc.get("region_filter"):
            raise ValueError(f"Shard {doc['shard_index']} disagrees on inputs or ran on a region filter")
    if sorted(doc["shard_index"] for doc in docs) != list(range(count)):
        raise ValueError(f"Shards present {sorted(d['shard_index'] for d in docs)}, expected 0..{count - 1}")
    regions = [r for doc in docs for r in doc["regions"]]
    if len(regions) != len(set(regions)) or len(regions) != docs[0]["regions_with_runlist_stars"]:
        raise ValueError("Shard regions overlap or do not cover every region with run-list stars")
    stars = sum(doc["stars"] for doc in docs)
    if stars != expected_stars:
        raise ValueError(f"Shards cover {stars} stars, expected {expected_stars}")
    values = defaultdict(list)
    for doc, table in zip(docs, residual_tables, strict=True):
        for kind, value in zip(table["origin"].to_pylist(), table["residual"].to_pylist(), strict=True):
            values[kind].append(value)
    types = {}
    for kind in TYPES:
        parts = [doc["types"][kind] for doc in docs if kind in doc["types"]]
        if not parts:
            continue
        row = {}
        for part in parts:
            for key, value in part.items():
                if isinstance(value, dict):
                    row.setdefault(key, Counter()).update(value)
                elif key == "check1_max_sep_mas":
                    row[key] = max(row.get(key, 0.0), value)
                else:
                    row[key] = row.get(key, 0) + value
        row = {key: (dict(sorted(v.items())) if isinstance(v, Counter) else v) for key, v in sorted(row.items())}
        if row["af_slots"] != len(values.get(kind, ())):
            raise ValueError(f"{kind}: residual count {len(values.get(kind, ()))} != af_slots {row['af_slots']}")
        row.update(summary(values.get(kind, ())))
        row.update(verdict(row))
        row["reference"] = kind == REFERENCE_TYPE
        types[kind] = row
    head = {key: docs[0][key] for key in keys if key not in ("shard_count", "version")}
    return dict(version=VERSION, step="merged", shard_count=count, stars=stars,
                criterion=dict(mad_centre=MAD_CENTRE, mad_half_width=MAD_HALF_WIDTH, check1_tol_mas=CHECK1_TOL_MAS,
                               unmarked_pad_d=UNMARKED_PAD_D),
                **head, types=types)


def markdown(doc):
    def num(value, fmt):
        return "" if value is None else format(value, fmt)

    lines = [f"# Test 2 check 1 and check 3 per origin type (code {doc['code_sha']})", "",
             f"Run-list stars: {doc['stars']:,} (runlist SHA-256 {doc['runlist_sha256'][:16]}). ASA copy: "
             f"{doc['asa']['files']:,} files verified, index SHA-256 {doc['asa']['index_sha256'][:16]}. "
             f"Check 3 pass: |MAD - {MAD_CENTRE}| <= {MAD_HALF_WIDTH}; check 1: ra0/dec0 = ASA within "
             f"{CHECK1_TOL_MAS} mas.", "",
             "| Type | Stars | Stars with ASA row | Unmarked transits | Transits computed | AF slots | Median | MAD "
             "| Max abs | Check 3 | Check 1 within / rows | Check 1 max sep (mas) | DZA unavailable stars | Pass |",
             "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | --- |"]
    for kind, row in doc["types"].items():
        label = f"{kind} (reference)" if row["reference"] else kind
        lines.append(
            f"| {label} | {row['stars']:,} | {row['stars_with_asa_row']:,} | {row['unmarked_transits']:,} | "
            f"{row['transits_computed']:,} | {row['af_slots']:,} | {num(row['median'], '.4f')} | "
            f"{num(row['mad'], '.4f')} | {num(row['max_abs'], '.2f')} | {'yes' if row['check3_pass'] else 'no'} | "
            f"{row['check1_within']:,} / {row['check1_rows']:,} | {row['check1_max_sep_mas']:.4f} | "
            f"{sum(row['dza_unavailable_stars'].values()):,} | {'yes' if row['pass'] else 'no'} |")
    return "\n".join(lines) + "\n"


def run_merge(args):
    paths = sorted(Path(p) for d in args.shards for p in Path(d).glob("t2_check3_shard_*of*.json"))
    docs = [json.loads(p.read_text(encoding="utf-8")) for p in paths]
    tables = []
    for path, doc in zip(paths, docs, strict=True):
        raw = (path.parent / doc["residuals_file"]).read_bytes()
        if sha256_bytes(raw) != doc["residuals_sha256"]:
            raise ValueError(f"{doc['residuals_file']}: SHA-256 does not match its shard document")
        tables.append(pq.read_table(pa.BufferReader(raw)))
    merged = merge_docs(docs, tables)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "t2_check3.json").write_text(json.dumps(merged, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    (out / "t2_check3.md").write_text(markdown(merged), encoding="utf-8")
    print(markdown(merged))
    return 0


def build_record(raw):
    """The switch-on record for VERIFIED_ORIGIN_TYPES from the merged check JSON bytes."""
    doc = json.loads(raw)
    if doc.get("step") != "merged" or doc.get("version") != VERSION:
        raise ValueError("Not a merged t2_check3 document")
    types = {}
    for kind, row in doc["types"].items():
        types[kind] = dict(stars=row["stars"], af_slots=row["af_slots"], mad=row["mad"], median=row["median"],
                           check1_rows=row["check1_rows"], check1_within=row["check1_within"],
                           dza_unavailable_stars=row["dza_unavailable_stars"], **verdict(row))
    return dict(version=VERSION, merged_sha256=sha256_bytes(raw), code_sha=doc["code_sha"],
                asa_index_sha256=doc["asa"]["index_sha256"], runlist_sha256=doc["runlist_sha256"],
                criterion=doc["criterion"], types=types)


def switchable_types(record):
    """Non-ASA origin types that may enter VERIFIED_ORIGIN_TYPES: pass recomputed from the record's numbers."""
    if record.get("criterion") != dict(mad_centre=MAD_CENTRE, mad_half_width=MAD_HALF_WIDTH,
                                       check1_tol_mas=CHECK1_TOL_MAS, unmarked_pad_d=UNMARKED_PAD_D):
        return frozenset()
    return frozenset(kind for kind, row in record["types"].items()
                     if kind in NON_ASA_TYPES and row.get("pass") is True and verdict(row)["pass"])


def run_record(args):
    raw = Path(args.merged).read_bytes()
    record = build_record(raw)
    out = Path(args.out)
    if out.exists():
        raise FileExistsError(f"{out} exists; a record is written once")
    out.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"record {out}: merged SHA-256 {record['merged_sha256']}, switchable {sorted(switchable_types(record))}")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="step", required=True)
    shard = sub.add_parser("shard")
    shard.add_argument("--runlist", type=Path, required=True, help="staged runlist_20261207.parquet")
    shard.add_argument("--targets", type=Path, required=True, help="local all57k_targets.parquet (pinned SHA-256)")
    shard.add_argument("--out", type=Path, required=True)
    shard.add_argument("--prefix", default=ASA_PREFIX)
    shard.add_argument("--dza-prefix", default=DZA_PREFIX)
    shard.add_argument("--dza-plan-prefix", default=DZA_PLAN_PREFIX)
    shard.add_argument("--workers", type=int, default=8)
    shard.add_argument("--regions", help="timing probe only: comma-separated regions; merge refuses such shards")
    merge = sub.add_parser("merge")
    merge.add_argument("--shards", nargs="+", required=True, help="directories holding shard outputs")
    merge.add_argument("--out", type=Path, required=True)
    record = sub.add_parser("record")
    record.add_argument("--merged", type=Path, required=True)
    record.add_argument("--out", type=Path, default=RECORD)
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    try:
        return {"shard": run_shard, "merge": run_merge, "record": run_record}[args.step](args)
    except Incomplete as exc:
        print(f"t2_check3: refused, {exc}", file=sys.stderr)
        return 3
