"""Plan and draw the offline c1 source roster, then check event eligibility.

Run python -B -m cat1.training_set {plan,draw,build} --data DATA.
Paths are relative to DATA. For plan and draw, --candidates FILE supplies the current population with
source_id and phot_g_mean_mag (or g_mag). Plan writes training_set/pool_jobs.json.
Run pool_jobs(...) with fetch_esa externally and save its shards in
training_set/esa/requests. Draw uses the first non-failed shard in TAP endpoint order,
including empty results, without combining pools from different archives.
Draw requires six exclusion files via --exclude-campaign,
--exclude-table-01, --exclude-table-02, --exclude-positive-controls,
--exclude-negative-controls and --exclude-blind-items.
Draw writes training_set/private/draw.parquet in draw order. Use its ephemerides
with controls.primary_window and events, and place NO_DIP windows with the
negative-control rule. Build uses the frozen draw and takes --events FILE (the resulting events/sources
Parquet) and optionally --metadata FILE (ESA source Parquet for BP minus RP).
It writes training_set/private/items.parquet and training_set/manifest.json.
Artefact rows are host assignments, not evidence that an injection succeeded.
All outputs with source IDs are private keys. No step makes network requests.
"""

if __name__ == "__main__":
    from cat1.training_set import main

    raise SystemExit(main())

import argparse
from collections import Counter
from csv import DictReader
from dataclasses import replace
import hashlib
import json
import traceback
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import controls, events, fetch_esa as esa
from .candidates import csv_rows, decimal_id


DRAW_SEED = 20261210
SPLIT_SEED = 20261211
SIZE = 4000
PER_TYPE = 1000
POOL_LIMIT = 15_000
SKY_CELLS = 12 * 4**6
LABELS = ("REAL", "NO_DIP", "ARTEFACT")
TYPES = ("colour", "scan_angle", "flagged", "single_fov")
SPLITS = ("train", "validation", "test")
WEIGHTS = (70, 15, 15)
BINS = tuple(range(len(controls.MAG_EDGES) + 1))
EXCLUSION_ROLES = ("campaign", "table-01", "table-02", "positive-controls",
                   "negative-controls", "blind-items")
ITEM_SCHEMA = pa.schema([
    ("item_id", esa.S), ("source_id", esa.I), ("label", esa.S), ("artefact_type", esa.S),
    ("split", esa.S), pa.field("g_mag", esa.F, metadata={"unit": "mag"}),
    pa.field("bp_rp", esa.F, metadata={"unit": "mag"}),
])
DRAW_SCHEMA = pa.schema([
    *[field for field in ITEM_SCHEMA if field.name not in ("label", "bp_rp")],
    ("planned_label", esa.S), ("draw_index", esa.I), ("magnitude_bin", esa.I),
    *[controls.SAMPLE_SCHEMA.field(name) for name in controls.EPHEMERIS],
])
EVENT_FIELDS = ("source_id", "n_marked", "n_distinct_scans", "mark_basis")


def source_id(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError("source_id must be a positive int64")
    return value


def unique_sources(rows):
    index = {}
    for row in rows:
        sid = source_id(row["source_id"])
        if sid in index:
            raise ValueError("Duplicate source_id in input")
        index[sid] = row
    return index


def checked_schema(path):
    schema = pq.read_schema(path)
    if len(set(schema.names)) != len(schema.names):
        raise ValueError(f"{path.name}: duplicate Parquet columns")
    return schema


def read_parquet(path, fields, schema=None):
    if schema is None:
        schema = checked_schema(path)
    for name, dtype in fields:
        if name not in schema.names or schema.field(name).type != dtype:
            raise ValueError(f"{path.name}: expected {name} as {dtype}")
    return pq.read_table(path, columns=[name for name, _ in fields]).to_pylist()


def read_candidates(path):
    schema = checked_schema(path)
    names = schema.names
    mag = "phot_g_mean_mag" if "phot_g_mean_mag" in names else "g_mag"
    rows = read_parquet(path, [("source_id", esa.I), (mag, esa.F)], schema)
    return [{**row, "phot_g_mean_mag": row[mag]} for row in rows]


def read_exclusion_ids(path):
    suffix = path.suffix.lower()
    if suffix == ".csv":
        # Old catalogue tables use gaia_dr4_source_id.
        with path.open(encoding="utf-8-sig", newline="") as stream:
            names = DictReader(stream).fieldnames or []
        key = "source_id" if "source_id" in names else "gaia_dr4_source_id"
        return [decimal_id(row[key], key) for row in csv_rows(path, key)]
    if suffix == ".parquet":
        schema = checked_schema(path)
        key = "source_id" if "source_id" in schema.names else "gaia_dr4_source_id"
        return [source_id(row[key]) for row in read_parquet(path, [(key, esa.I)], schema)]
    if suffix == ".json":
        key = json.loads(path.read_text(encoding="utf-8"))
        mapping = key.get("mapping") if isinstance(key, dict) else None
        if not isinstance(mapping, list) or any(not isinstance(row, dict) for row in mapping):
            raise ValueError("Expected a JSON blind key with a mapping array")
        return [decimal_id(row.get("source_id"), "source_id") for row in mapping]
    raise ValueError("Exclusions must be CSV, int64 Parquet or a JSON blind key")


def read_exclusions(data, paths):
    excluded, records, seen = set(), [], set()
    for role in EXCLUSION_ROLES:
        path = data_path(data, paths[role])
        if path in seen:
            raise ValueError(f"Exclusion file for {role} was already supplied for another category")
        seen.add(path)
        ids = read_exclusion_ids(path)
        if not ids:
            raise ValueError(f"Empty exclusion file for {role}")
        unique = set(ids)
        excluded.update(unique)
        records.append(dict(role=role, path=path.relative_to(data.resolve()).as_posix(),
                            rows=len(ids), unique_ids=len(unique), sha256=sha256(path)))
    return excluded, records


def allocations(candidates):
    """Match only G, rounding separately at the label and per-type sizes."""
    mags = Counter(key for row in unique_sources(candidates).values()
                   if (key := controls.stratum(row, "positive")) is not None)
    return controls.quotas(mags, SIZE), controls.quotas(mags, PER_TYPE), mags


def training_pool_job(kind, key):
    if kind == "positive":
        job = controls.pool_job(kind, key)
        return replace(job, sql=job.sql.replace(f"SELECT TOP {controls.POOL_LIMIT} ",
                                                f"SELECT TOP {POOL_LIMIT} ", 1), pool=(*job.pool[:-1], POOL_LIMIT))
    b, = key
    where = []
    if b > 0:
        where.append(f"g.phot_g_mean_mag >= {controls.MAG_EDGES[b - 1]}")
    if b < len(controls.MAG_EDGES):
        where.append(f"g.phot_g_mean_mag < {controls.MAG_EDGES[b]}")
    where.extend(("g.phot_variable_flag = 'NON_VARIABLE'", "g.phot_variable_best_class IS NULL",
                  "f.phot_variable_flag = 'NON_VARIABLE'", "f.phot_variable_best_class IS NULL",
                  "f.has_epoch_photometry = 'true'"))
    sql = (f"SELECT TOP {POOL_LIMIT} g.source_id AS source_id, g.phot_g_mean_mag AS phot_g_mean_mag "
           "FROM gaiadr4.gaia_source AS g JOIN gaiadr4.all_source_flags AS f ON f.source_id = g.source_id "
           f"WHERE {' AND '.join(where)} ORDER BY g.random_index")
    edges = controls.MAG_EDGES
    return esa.Job("control_negative_pool", sql=sql,
                   pool=(edges[b - 1] if b else None, edges[b] if b < len(edges) else None,
                         None, None, POOL_LIMIT))


def planned_pools(candidates):
    ordinary, per_type, _ = allocations(candidates)
    for key, count in ordinary.items():
        yield "REAL", "positive", key, count, training_pool_job("positive", key)
    for key in sorted(ordinary.keys() | per_type.keys()):
        count = ordinary.get(key, 0) + len(TYPES) * per_type.get(key, 0)
        yield "NON_VARIABLE", "negative", key, count, training_pool_job("negative", key)


def pool_jobs(candidates):
    """Return fetch_esa.Job objects, in the same order as pool_jobs.json."""
    return [job for *_, job in planned_pools(candidates)]


def shard_name(job):
    return esa.request_shard_name(job, "esa")


def read_pool(requests, kind, key, job):
    result = [], "MISSING", shard_name(job)
    for endpoint in ("bucket", *esa.endpoint_chain(job.product)):
        path = data_path(requests, esa.request_shard_name(job, endpoint))
        if not path.is_file():
            continue
        rows, status = read_pool_shard(path, kind, key, job, endpoint)
        if status != esa.FAILED:
            return rows, status, path.name
        if result[1] == "MISSING":
            result = rows, status, path.name
    return result


def read_pool_shard(path, kind, key, job, endpoint):
    with pq.ParquetFile(path) as shard:
        schema = shard.schema_arrow
        expected = esa.SCHEMAS[job.product]
        if not schema.equals(expected, check_metadata=False):
            raise ValueError(f"Unexpected pool schema in {path.name}")
        receipt = json.loads((schema.metadata or {}).get(b"esa_receipt", "null"))
        if not isinstance(receipt, dict) or any(
            receipt.get(name) != value for name, value in (
                ("product", job.product), ("query", job.query), ("rows", shard.metadata.num_rows),
            )
        ) or receipt.get("endpoint", "esa") != endpoint:
            raise ValueError(f"Pool receipt does not match the job in {path.name}")
        status = receipt.get("status")
        size = shard.metadata.num_rows
        if status in ("EMPTY", esa.FAILED) and not size:
            return [], status
        if status != "RETURNED" or not 0 < size <= POOL_LIMIT:
            raise ValueError(f"Invalid pool status or size in {path.name}")
        rows = shard.read().to_pylist()
    for row in unique_sources(rows).values():
        if (row["source_id"] // controls.CELL_IDS >= SKY_CELLS
                or controls.stratum(row, "positive") != key):
            raise ValueError(f"TAP returned a {kind} source outside requested stratum {key}")
    return rows, status


def split_cells():
    """Assign the entire level-6 sky before drawing any source."""
    quotas = controls.quotas(dict(enumerate(WEIGHTS)), SKY_CELLS)
    train, validation, _ = quotas.values()
    cells = np.random.default_rng(SPLIT_SEED).permutation(SKY_CELLS).tolist()
    assignments = {cell: split for split, batch in zip(
        SPLITS, (cells[:train], cells[train:train + validation], cells[train + validation:]), strict=True
    ) for cell in batch}
    return assignments, dict(
        rule="Permute all level-6 cells before drawing. Allocate by largest remainders "
             "in train, validation, test tie order. Only single_fov is drawn conditional on split.",
        assigned_cells=dict(zip(SPLITS, quotas.values(), strict=True)),
    )


def job_record(label, key, count, job):
    return dict(label=label, magnitude_bin=key[0], requested=count,
                product=job.product, sql=job.sql, shard=shard_name(job))


def draw_sources(candidates, excluded, requests):
    """Return the private provisional draw and its manifest, without I/O writes."""
    assignments, split = split_cells()
    rng = np.random.default_rng(DRAW_SEED)
    excluded = {source_id(sid) for sid in excluded}
    candidates = list(candidates)
    used = excluded | set(unique_sources(candidates))
    ordinary, per_type, mags = allocations(candidates)
    records, strata, shortfalls, rows = [], [], [], []
    pools, states, seen = {}, {}, {"positive": set(), "negative": set()}
    indices = Counter()
    for label, kind, key, count, job in planned_pools(candidates):
        pool, status, shard = read_pool(requests, kind, key, job)
        ids = {row["source_id"] for row in pool}
        if ids & seen[kind]:
            raise ValueError(f"{kind} TAP pools repeat source IDs across G bins")
        seen[kind].update(ids)
        record = job_record(label, key, count, job)
        record.update(status=status, returned=len(pool), shard=shard)
        records.append(record)
        if kind == "negative":
            # Never assign NON_VARIABLE truth to a source also listed in the EB pool,
            # even if it is not drawn as REAL.
            pool = [row for row in pool if row["source_id"] not in seen["positive"]]
            record["excluded_eb_overlap"] = len(ids) - len(pool)
        pools[kind, key], states[kind, key] = pool, status

    def draw_batch(label, kind, key, slots, *, test_only=False):
        pool = pools[kind, key]
        if test_only:
            pool = [row for row in pool if assignments[row["source_id"] // controls.CELL_IDS] == "test"]
        drawn, (summary,) = controls.draw(kind, {key: pool}, {key: len(slots)}, used, rng)
        used.update(row["source_id"] for row in drawn)
        for row, artefact in zip(drawn, slots):
            indices[label] += 1
            rows.append(dict(row, draw_index=indices[label], planned_label=label, artefact_type=artefact,
                             g_mag=row["phot_g_mean_mag"],
                             split=assignments[row["source_id"] // controls.CELL_IDS]))
        requested = Counter(slots)
        fulfilled = Counter(slots[:len(drawn)])
        status = states[kind, key]
        for artefact in sorted(requested):
            key_fields = dict(label=label, artefact_type=artefact, magnitude_bin=key[0])
            strata.append(dict(key_fields, requested=requested[artefact], drawn=fulfilled[artefact],
                               eligible_pool=summary["eligible_pool"], status=status))
            if missing := requested[artefact] - fulfilled[artefact]:
                reason = {
                    "MISSING": "Pool shard not supplied.",
                    esa.FAILED: "TAP pool request failed. See the shard receipt.",
                    "EMPTY": "TAP returned no sources in the requested pool.",
                    "RETURNED": ("Too few eligible sources in test cells of the capped pool."
                                 if test_only else "Too few eligible sources in the capped pool."),
                }[status]
                shortfalls.append(dict(key_fields, stage="draw", missing=missing, reason=reason))

    for key, n in ordinary.items():
        draw_batch("REAL", "positive", key, [None] * n)
    for key, n in ordinary.items():
        draw_batch("NO_DIP", "negative", key, [None] * n)
    for key, n in per_type.items():
        # Randomize the slots as well as the hosts so a shortfall within a bin
        # does not systematically leave a particular type with less evidence.
        slots = [artefact for artefact in TYPES[:3] for _ in range(n)]
        rng.shuffle(slots)
        draw_batch("ARTEFACT", "negative", key, slots)
    for key, n in per_type.items():
        draw_batch("ARTEFACT", "negative", key, [TYPES[3]] * n, test_only=True)
    if not mags:
        shortfalls.extend(dict(stage="draw", label=label, missing=SIZE,
                               reason="No current candidate has a usable G magnitude.") for label in LABELS)
    for row in rows:
        row["item_id"] = rng.bytes(16).hex()
    if len({row["item_id"] for row in rows}) != len(rows):
        raise ValueError("Duplicate generated item_id")
    drawn_counts = counts(rows)
    type_shortfalls = [
        dict(artefact_type=kind, missing=PER_TYPE - number,
             reason="Unfilled host slots for this artefact type; see shortfalls for per-bin reasons.")
        for kind, number in drawn_counts["by_artefact_type"].items() if number < PER_TYPE
    ]
    ordinary_bins = {b: ordinary.get((b,), 0) for b in BINS}
    type_bins = {b: per_type.get((b,), 0) for b in BINS}
    manifest = dict(
        phase="draw", seeds=dict(draw=DRAW_SEED, split=SPLIT_SEED), numpy_version=np.__version__,
        requested_per_label=dict.fromkeys(LABELS, SIZE),
        requested_per_artefact_type=dict.fromkeys(TYPES, PER_TYPE),
        magnitude_edges=controls.MAG_EDGES,
        candidate_matching=dict(by_g_bin={b: mags[(b,)] for b in BINS},
                                missing_g=len(candidates) - sum(mags.values())),
        requested_by_label_and_g_bin=dict(REAL=ordinary_bins, NO_DIP=ordinary_bins,
                                         ARTEFACT={b: n * len(TYPES) for b, n in type_bins.items()}),
        requested_by_artefact_type_and_g_bin=dict.fromkeys(TYPES, type_bins),
        exclusion_count=len(excluded), pool_limit=POOL_LIMIT,
        pool_rule="All-sky G-bin pools capped in random_index order. NO_DIP and all artefact "
                  "hosts share the NON_VARIABLE pool. Draw without replacement after exclusions. "
                  "Do not draw EB-pool sources as NON_VARIABLE. No refill.",
        artefact_rule="Use the same G allocation for every type. Within each bin, shuffle "
                      "slots for types 1 to 3 before assigning hosts. Draw type 4 from remaining "
                      "test-cell hosts after all all-sky draws.",
        split=split, pools=records, draw_strata=strata, shortfalls=shortfalls,
        drawn_counts=drawn_counts, draw_complete=not shortfalls,
        artefact_type_shortfalls=type_shortfalls,
    )
    return rows, manifest


def counts(rows):
    labels = Counter(row["planned_label"] for row in rows)
    types = Counter(row["artefact_type"] for row in rows)
    splits = Counter(row["split"] for row in rows)
    mags = Counter(row["magnitude_bin"] for row in rows)
    label_mags = Counter((row["planned_label"], row["magnitude_bin"]) for row in rows)
    label_splits = Counter((row["planned_label"], row["split"]) for row in rows)
    type_splits = Counter((row["artefact_type"], row["split"]) for row in rows)
    type_mags = Counter((row["artefact_type"], row["magnitude_bin"]) for row in rows)
    return dict(total=len(rows), by_label={key: labels[key] for key in LABELS},
                by_artefact_type={key: types[key] for key in TYPES},
                by_split={key: splits[key] for key in SPLITS},
                by_g_bin={key: mags[key] for key in BINS},
                by_label_and_split={label: {split: label_splits[label, split] for split in SPLITS}
                                    for label in LABELS},
                by_artefact_type_and_split={kind: {split: type_splits[kind, split] for split in SPLITS}
                                            for kind in TYPES},
                by_artefact_type_and_g_bin={kind: {b: type_mags[kind, b] for b in BINS} for kind in TYPES},
                by_label_and_g_bin={label: {b: label_mags[label, b] for b in BINS} for label in LABELS})


def event_failure(label, event):
    if label == "ARTEFACT":
        return None  # The later injection stage owns artefact eligibility.
    if event is None:
        return "No event summary row supplied."
    marks, scans, basis = (event[name] for name in EVENT_FIELDS[1:])
    if marks is None or scans is None or not 0 <= scans <= marks or bool(scans) != bool(marks):
        return "Missing or inconsistent marked transit or scan counts."
    if label == "REAL" and (basis != "WINDOW_ALL" or scans < 2):
        return "Fewer than two observed primary-eclipse scans or missing positive-control marking."
    if label == "NO_DIP" and (basis not in ("WINDOW_ALL", "WINDOW_FEWER", "WINDOW_TOP_N") or not marks):
        return "No observed window with negative-control marking."
    return None


def build_items(rows, manifest, event_rows, metadata=None):
    evidence = unique_sources(event_rows)
    colours = unique_sources(metadata) if metadata is not None else {}
    items, accepted, dropped, missing = [], [], Counter(), Counter()
    for row in rows:
        sid, label = row["source_id"], row["planned_label"]
        if reason := event_failure(label, evidence.get(sid)):
            dropped[label, row["magnitude_bin"], reason] += 1
            continue
        colour = events.finite_value(colours.get(sid, {}).get("bp_rp"))
        if colour is None:
            reason = ("No source metadata file supplied." if metadata is None else
                      "No source metadata row supplied." if sid not in colours else
                      "Source metadata has no finite BP minus RP.")
            missing[reason] += 1
        accepted.append(row)
        items.append(dict(row, label=label, bp_rp=colour))
    shortfalls = manifest["shortfalls"] + [
        dict(stage="event_eligibility", label=label, magnitude_bin=b, reason=reason, missing=count)
        for (label, b, reason), count in sorted(dropped.items())
    ]
    return pa.Table.from_pylist(items, schema=ITEM_SCHEMA), dict(
        manifest, phase="build", counts=counts(accepted), shortfalls=shortfalls, complete=not shortfalls,
        missing_values={"bp_rp": dict(missing)},
        eligibility_rule="REAL and NO_DIP use supplied control-rule event summaries. "
                         "Artefact rows are host assignments pending injection. Dropped draws are not replaced.",
    )


def data_path(data, name):
    path = data / name

    def reject_credentials(candidate):
        for part in candidate.parts:
            part = part.casefold()
            if (part in (".gcs-worker-key.json", "access_tokens.db", ".env")
                    or part.startswith((".gcloud", ".env."))):
                raise ValueError("Credential paths cannot be used")

    reject_credentials(path)
    resolved = path.resolve()
    reject_credentials(resolved)
    if not resolved.is_relative_to(data.resolve()):
        raise ValueError("Input and output paths must be under the data folder")
    return resolved


def write_json(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
    temporary.replace(path)


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def read_draw_manifest(path):
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(manifest, dict) or not isinstance(manifest.get("draw_sha256"), str)
            or not isinstance(manifest.get("shortfalls"), list)
            or any(not isinstance(gap, dict) for gap in manifest["shortfalls"])):
        raise ValueError("Invalid draw manifest: expected draw_sha256 and a shortfalls array")
    return manifest


def frozen_draw(data):
    out = data_path(data, "training_set")
    manifest = read_draw_manifest(data_path(out, "draw_manifest.json"))
    path = data_path(out, "private/draw.parquet")
    if manifest["draw_sha256"] != sha256(path):
        raise ValueError("Private draw does not match its manifest")
    if not checked_schema(path).equals(DRAW_SCHEMA, check_metadata=False):
        raise ValueError("Unexpected private draw schema")
    return pq.read_table(path).to_pylist(), manifest


def check_build(data):
    out = data_path(data, "training_set")
    manifest = read_draw_manifest(data_path(out, "manifest.json"))
    draw = read_draw_manifest(data_path(out, "draw_manifest.json"))
    path = data_path(out, "private/items.parquet")
    totals = manifest.get("counts")
    if (manifest.get("phase") != "build" or manifest["draw_sha256"] != draw["draw_sha256"]
            or manifest["draw_sha256"] != sha256(data_path(out, "private/draw.parquet"))
            or manifest.get("complete") is not (not manifest["shortfalls"])
            or not isinstance(totals, dict) or type(totals.get("total")) is not int
            or not checked_schema(path).equals(ITEM_SCHEMA, check_metadata=False)
            or pq.read_table(path).num_rows != totals["total"]):
        raise ValueError("training_set build outputs are incomplete or inconsistent")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("plan", "draw", "build"))
    parser.add_argument("--data", required=True, type=Path)
    parser.add_argument("--candidates", type=Path)
    for role in EXCLUSION_ROLES:
        parser.add_argument(f"--exclude-{role}", type=Path)
    parser.add_argument("--events", type=Path)
    parser.add_argument("--metadata", type=Path)
    args = parser.parse_args(argv)
    if args.command != "build" and args.candidates is None:
        parser.error("plan and draw require --candidates")
    exclusions = {role: getattr(args, "exclude_" + role.replace("-", "_")) for role in EXCLUSION_ROLES}
    if args.command == "draw" and (missing := [role for role, path in exclusions.items() if path is None]):
        parser.error("draw requires " + ", ".join(f"--exclude-{role}" for role in missing))
    if args.command == "build" and args.events is None:
        parser.error("build requires --events with the offline event summaries")
    try:
        data = args.data
        out = data_path(data, "training_set")
        private = data_path(out, "private")
        drawn_file = data_path(private, "draw.parquet")
        draw_manifest = data_path(out, "draw_manifest.json")
        if args.command == "build":
            rows, manifest = frozen_draw(data)
            schema = events.OUTPUTS["sources"]
            event_rows = read_parquet(data_path(data, args.events),
                                      [(name, schema.field(name).type) for name in EVENT_FIELDS])
            metadata = (read_parquet(data_path(data, args.metadata), [("source_id", esa.I), ("bp_rp", esa.F)])
                        if args.metadata is not None else None)
            items, manifest = build_items(rows, manifest, event_rows, metadata)
            esa.write_table(data_path(private, "items.parquet"), items)
            write_json(data_path(out, "manifest.json"), manifest)
        else:
            candidates = read_candidates(data_path(data, args.candidates))
            if args.command == "plan":
                records = [job_record(label, key, count, job)
                           for label, _, key, count, job in planned_pools(candidates)]
                out.mkdir(parents=True, exist_ok=True)
                write_json(data_path(out, "pool_jobs.json"), records)
                return 0
            excluded, provenance = read_exclusions(data, exclusions)
            rows, manifest = draw_sources(candidates, excluded, data_path(out, "esa/requests"))
            private.mkdir(parents=True, exist_ok=True)
            esa.write_table(drawn_file, pa.Table.from_pylist(rows, schema=DRAW_SCHEMA))
            write_json(draw_manifest, dict(manifest, exclusions=provenance, draw_sha256=sha256(drawn_file)))
        return int(bool(manifest["shortfalls"]))
    except (OSError, ValueError, pa.ArrowException) as exc:
        parser.exit(2, f"{exc}\n")
    except Exception:
        # Exit 1 means a recorded shortfall, never an unexpected failure.
        traceback.print_exc()
        return 3
