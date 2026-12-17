"""Prepare frozen inputs, run region workers and merge campaign results on Compute Engine."""

if __name__ == "__main__":
    from cloud.campaign57k import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import os
from pathlib import Path
import re
from shutil import copyfile
from tempfile import TemporaryDirectory
from threading import Event

import pyarrow.parquet as pq

from cat1 import artefact_tests as artefacts
from cat1.calibration.scope import valid_test_result
from cat1.candidates import OLD_ROSTER_FILES
from cat1 import campaign57k as campaign, campaign57k_evidence as evidence
from cat1 import campaign57k_fields as fields, campaign57k_inputs as inputs, fetch_routed
from cat1 import config as cfg, fetch_esa_full as full, recover_windows as archived, remark, tiers
from cat1 import window_provenance as provenance
from cloud import remark_job, seed_run
from cloud.launch import MAX_COUNT, shard_prefix
from cloud.shards import Store, pack, sha, unpack
from tools.backup_upload import BUCKET


ROSTER_SHA = "6899ec8e66a2e7e010052e04c5cd5e8faff2ddf22638a675b5c96684c944e372"
ROSTER_EVENTS = 57_264
PRODUCTS = tuple(campaign.SCHEMAS)
OUTPUTS = [*(f"{name}.parquet" for name in PRODUCTS), provenance.TABLE, "manifest.json"]
REVIEW = f"{fields.ROOT}/review"
OLD = [f"{REVIEW}/{name}" for name in OLD_ROSTER_FILES.values()]
LEDGER = f"{REVIEW}/ledger.csv"
RECOVERY_INPUTS = dict(parquet=archived.PARQUET, receipt=archived.RECEIPT)
REVIEW_INPUTS = {Path(key).name: key for key in OLD} | {"review_ledger": LEDGER}
REPLAY_NAMES = dict(parquet="marks.parquet", manifest="manifest.json")
RECOVERY_HASHES, REPLAY_HASHES, REVIEW_HASHES = (
    "recovered_windows_sha256", "replay_inputs_sha256", "review_inputs_sha256")
EVIDENCE_HASHES = (RECOVERY_HASHES, REPLAY_HASHES, REVIEW_HASHES)
KEY = re.compile(r"v1_release/[a-zA-Z0-9._=/+-]+", re.ASCII)
DETECTOR_OBJECT = re.compile("|".join(
    re.escape(prefix) + r"[0-9A-B][0-3]*" + re.escape(suffix)
    for prefix, suffix in (path.split("{}") for path in archived.PATHS.values())), re.ASCII)
GEN = re.compile(r"[1-9][0-9]*")
PIN_URL = re.compile(re.escape(BUCKET + "/") + r"(v1_release/runs/[a-zA-Z0-9._-]+/pins\.json)#([1-9][0-9]*)")
SHARED = ("pin_manifest_sha256", "verified_objects", "time_scale", "seed", "pilot_regions", "shard_count",
          "region_coverage", "source_coverage", "comparison_sources", "comparison_scans", "comparison_scope",
          "reviewed_event_links", "reviewed_event_links_sha256", "tiers_sha256sums_sha256", "tiers_parquet_sha256",
          "scan_law_validation", "gap_origin", "gap_unit",
          "code_sha", "adapters", "event_provenance", "event_provenance_sha256")


def replay_keys(run):
    root = remark_job.prefix(run)
    return {name: f"{root}/{filename}" for name, filename in REPLAY_NAMES.items()}


def evidence_inputs(pins):
    """Derive optional evidence exclusively from the frozen object map."""
    groups = {}
    for label, keys, message in (
            (RECOVERY_HASHES, RECOVERY_INPUTS, "Recovered windows must be pinned as a Parquet and receipt pair"),
            (REVIEW_HASHES, REVIEW_INPUTS, "Review linkage inputs must be pinned as a set")):
        present = pins.keys() & keys.values()
        if present:
            if present != set(keys.values()):
                raise ValueError(message)
            groups[label] = keys
    replay = {key for key in pins if key.startswith(remark_job.ROOT + "/")}
    if replay:
        keys = replay_keys(min(replay).split("/")[2])
        if replay != set(keys.values()):
            raise ValueError("Replay marks must be pinned with the merged manifest from exactly one run")
        groups[REPLAY_HASHES] = keys
    return groups


def pinned_evidence_hashes(pins, groups):
    return {field: {name: pins[key]["sha256"] for name, key in keys.items()}
            for field, keys in groups.items()}


def check_evidence_hashes(expected, manifest):
    if {field: manifest[field] for field in EVIDENCE_HASHES if field in manifest} != expected:
        raise ValueError("Shard evidence provenance differs from the frozen pins")


def object_url(key, generation=None):
    if (not (KEY.fullmatch(key) or DETECTOR_OBJECT.fullmatch(key))
            or any(part in ("", ".", "..") for part in key.split("/"))):
        raise ValueError(f"Invalid staged object key {key!r}")
    if generation is not None and not GEN.fullmatch(str(generation)):
        raise ValueError(f"Invalid generation for {key}")
    return f"{BUCKET}/{key}" + (f"#{generation}" if generation is not None else "")


def copy_generation(store, key, generation, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    if not store.get(object_url(key, generation), path):
        raise ValueError(f"Missing pinned generation for {key}")


def pin(store, root, key, *, optional=False, generation=None):
    url = object_url(key, generation)
    reply = full.run_gcloud("objects", "describe", url, "--format=json")
    if reply.returncode:
        if optional and full.gcs_missing(reply.stderr, url):
            return None
        raise ValueError(f"Cannot describe {url}: {reply.stderr.strip()}")
    record = inputs.json_object(reply.stdout)
    if generation is not None and str(record["generation"]) != generation:
        raise ValueError(f"Object description does not match the requested generation for {key}")
    generation = str(record["generation"])
    path = root / key
    copy_generation(store, key, generation, path)
    if path.stat().st_size != int(record["size"]):
        raise ValueError(f"Size mismatch while freezing {key}")
    digest = sha(path)
    if key == inputs.TARGET and digest != ROSTER_SHA:
        raise ValueError("This runner expects the frozen 57,264-event campaign roster")
    return key, dict(generation=generation, sha256=digest)


def detector_pins(store, root, targets, pool):
    """Stage historical generations, never the latest detector object."""
    locations = (provenance.detector_location(row) for group in targets.values() for row in group)
    keys = sorted({archived.PATHS[family].format(tile)
                   for family, tile, _ in (loc for loc in locations if loc is not None)})
    lock = archived.read_lock(archived.LOCK)
    if missing := set(keys) - lock.keys():
        raise ValueError(f"No historical detector generation pin for {min(missing)}")

    def get(key):
        generation, size = lock[key]
        path = root / key
        copy_generation(store, key, generation, path)
        if path.stat().st_size != size:
            raise ValueError(f"Historical detector size mismatch for {key}#{generation}")
        return key, dict(generation=generation, sha256=sha(path))

    return dict(pool.map(get, keys))


def freeze_calibration(store, root, calibration):
    key, _, generation = calibration["uri"].removeprefix(BUCKET + "/").partition("#")
    if Path(key).name != artefacts.CALIBRATION_RECEIPT.name:
        raise ValueError(f"Name the campaign receipt {artefacts.CALIBRATION_RECEIPT.name}")
    _, entry = pin(store, root, key, generation=generation or None)
    artefacts.verify_calibration((root / key).read_bytes(), calibration["sha256"])
    return key, entry


def freeze(run, root, *, workers=12, reviewed=False, replay_marks=None, calibration=None):
    """Freeze first, then use the exact same pin-manifest generation on every VM."""
    root = fetch_routed.workspace_base(root)
    store = full.CloudStore()
    pins = root / "pins.json"
    records = {} if calibration is None else dict([freeze_calibration(store, root, calibration)])
    with ThreadPoolExecutor(max_workers=workers) as pool:
        def add(keys, optional=False):
            for entry in pool.map(lambda key: pin(store, root, key, optional=optional), keys):
                if entry is not None:
                    records.update([entry])

        add([inputs.TARGET, fields.FIELD, fields.RECEIPT,
             *(f"{path}/_index/{n}" for path in (fields.PRODUCT_KEY,
                                                f"v1_release/esa_full_staging/{evidence.SCAN.name}")
               for n in full.INDEX_NAMES),
             *(f"{inputs.INDEX}/{n}" for n in inputs.INDEX_NAMES)])
        if reviewed:
            add([*OLD, LEDGER])
        add(RECOVERY_INPUTS.values(), optional=True)
        if replay_marks is not None:
            add(replay_keys(replay_marks).values())
        groups = evidence_inputs(records)
        add(list(evidence.MEASURED.values()), optional=True)
        gap_indexes = [f"{evidence.GAP_ROOT}/_index/{n}" for n in full.INDEX_NAMES]
        add(gap_indexes, optional=True)
        if not any(key in records for key in gap_indexes):
            key = f"{evidence.GAP_ROOT}/{full.GAP_TAP_PATH}"
            add([key, key + ".json"])
        full.write_json(pins, dict(objects=records))
        snapshot, targets, regions, mapped = roster(root, pins)
        records.update(detector_pins(store, root, targets, pool))
        for product in (evidence.SCAN, evidence.GAP):
            if product == evidence.GAP and not any(key in records for key in gap_indexes):
                continue
            partitions, _ = fields.local_index(snapshot, product)
            keys = [f"v1_release/esa_full_staging/{product.name}/{f.path}"
                    for entries in partitions.values() for f in entries]
            add([k + suffix for k in keys for suffix in ("", ".json")])
        add([f"{inputs.EXTRACT}/{r}.json" for r in mapped], optional=True)
        completed = [r for r in mapped if f"{inputs.EXTRACT}/{r}.json" in records
                     and inputs.json_object((root / f"{inputs.EXTRACT}/{r}.json").read_bytes()).get("status") == "COMPLETE"]
        add([f"{inputs.EXTRACT}/{r}.parquet" for r in completed], optional=True)
    full.write_json(pins, dict(objects=records))
    # Validate the small derived products before publishing the frozen snapshot.
    snapshot = inputs.Snapshot(root, pins)
    archived.stage_into(snapshot, inputs.read_targets(snapshot))
    if replay := groups.get(REPLAY_HASHES):
        _, hashes = remark.load_verified_with_hashes(root / replay["parquet"])
        if hashes != pinned_evidence_hashes(records, groups)[REPLAY_HASHES]:
            raise ValueError("Replay input hashes differ from the frozen pins")
    fields.read_fields(snapshot, targets, set())
    evidence.load_gaps(snapshot)
    report = evidence.Evidence(snapshot, targets, set())
    report.fit([], {fov: [] for fov in evidence.scan_law.FOVS})
    if "unavailable" in report.validation["reason"]:
        raise ValueError(report.validation["reason"])
    url = f"{shard_prefix(run)}/pins.json"
    generation = store.put(url, pins, full.fingerprint(pins))
    return dict(pins_uri=f"{url}#{generation}", sha256=sha(pins), objects=len(records),
                regions=len(mapped), complete_extracts=sum(f"{inputs.EXTRACT}/{r}.parquet" in records for r in mapped))


def roster(root, pins):
    snapshot = inputs.Snapshot(root, pins)
    targets = inputs.read_targets(snapshot)
    regions = inputs.read_index(snapshot)
    mapped = inputs.route(targets, regions)
    return snapshot, targets, regions, mapped


def materialize(root, uri, workers, *, roster_only=False):
    root = fetch_routed.workspace_base(root)
    match = PIN_URL.fullmatch(uri)
    if not match:
        raise ValueError("Pass the generation-pinned URI of a campaign run's pins.json")
    store = full.CloudStore()
    pins = root / "pins.json"
    copy_generation(store, *match.groups(), pins)
    snapshot = inputs.Snapshot(root, pins)
    groups = evidence_inputs(snapshot.pins)
    evidence_keys = {key for group in groups.values() for key in group.values()}
    core = [inputs.TARGET, *(f"{inputs.INDEX}/{n}" for n in inputs.INDEX_NAMES)]
    calibration = campaign.calibration_key(snapshot.pins)
    if calibration is not None:
        evidence_keys.add(calibration)
    keys = [*core, *([calibration] if calibration is not None else [])] if roster_only else sorted(snapshot.pins)

    def fetch(key):
        entry = snapshot.pins[key]
        if not isinstance(entry, dict) or not re.fullmatch(r"[a-f0-9]{64}", str(entry.get("sha256"))):
            raise ValueError(f"Invalid object pin for {key}")
        copy_generation(store, key, entry["generation"], root / key)
        if key in evidence_keys and sha(root / key) != entry["sha256"]:
            raise ValueError(f"SHA-256 mismatch for {key}")

    if not set(core) <= snapshot.pins.keys():
        raise ValueError("Pin manifest lacks the campaign roster or routing indexes")
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(fetch, keys))
    if snapshot.pins[inputs.TARGET]["sha256"] != ROSTER_SHA:
        raise ValueError("Unexpected campaign roster pin")
    return pins


def prepare_fields(root, out, *, workers):
    root = fetch_routed.workspace_base(root, out)
    store, stop = full.CloudStore(), Event()
    key, entry = pin(store, root, inputs.TARGET)
    pins = root / "roster-pin.json"
    full.write_json(pins, dict(objects={key: entry}))
    targets = inputs.read_targets(inputs.Snapshot(root, pins))
    with fetch_routed.private_workspace(out, prefix="gaia-source-", base=root) as directory:
        work = Path(directory)
        regions, hashes = full.shared_indexes(store, work, stage=False, index=0, stop=stop, cache=None,
                                              check=None, product=fields.PRODUCT)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            def originals(files):
                full.check_scratch(work, workers, files)
                task = lambda _, file, path: full.fetch_staged(store, file, path, stop)
                with closing(full.slots(pool, workers, files, work, task, stop)) as transfers:
                    for file, path, future in transfers:
                        record = future.result()
                        with path.open("rb") as stream:
                            yield file, stream, record

            report = fields.build_fields(out, targets, entry["sha256"], regions, hashes, originals)
    # Receipt is last. A partial write cannot certify a field.
    for key in (fields.FIELD, fields.RECEIPT):
        path = out / Path(key).name
        store.put(object_url(key), path, full.fingerprint(path), standard=True)
    return dict(rows=report["rows"], targets_without_centres=len(report["targets_without_centres"]),
                gaia_source_files=len(report["source_files"]), bytes=(out / "fields.parquet").stat().st_size)


def shard_name(index, count):
    return f"campaign57k/{index}-of-{count}.zip"


def header(run, index, count, pins):
    return dict(version=1, run=shard_prefix(run), index=index, count=count, pin_manifest_sha256=sha(pins))


def merge_local(root, pins, shards, out, *, expected_events=None, code_sha=None):
    snapshot, targets, _, mapped = roster(root, pins)
    campaign.check_event_id_collisions([(sid, r["event_id"]) for sid, rows in targets.items() for r in rows])
    if not shards:
        raise ValueError("No shards supplied")
    count = len(shards)
    if not 1 <= count <= MAX_COUNT:
        raise ValueError("Invalid campaign shard count")
    manifests = [inputs.json_object((path / "manifest.json").read_bytes()) for path in shards]
    reference = manifests[0]
    if (reference["pin_manifest_sha256"] != snapshot.manifest_sha256
            or reference["shard_count"] != count or (code_sha is not None and reference["code_sha"] != code_sha)
            or reference["adapters"]):
        raise ValueError("Shard snapshot, code, count or built-in adapters do not match")
    if any(snapshot.pins.get(key) != pin for key, pin in reference["verified_objects"].items()):
        raise ValueError("Shard verified-object provenance differs from the frozen pins")
    if any(any(m[k] != reference[k] for k in SHARED) for m in manifests):
        raise ValueError("Shard provenance or global comparison population does not agree")
    evidence_hashes = pinned_evidence_hashes(snapshot.pins, evidence_inputs(snapshot.pins))
    calibration, calibration_sha256 = campaign.campaign_calibration(snapshot)
    af_active = calibration.k5 is not None
    k1_active = calibration.k1 is not None
    for manifest in manifests:
        check_evidence_hashes(evidence_hashes, manifest)
        if (manifest.get("calibration_sha256") != calibration_sha256 or manifest.get("af_active") is not af_active
                or manifest.get("k1_active") is not k1_active):
            raise ValueError("Shard calibration differs from the pinned campaign receipt")
    ordered = {}
    for path, manifest in zip(shards, manifests, strict=True):
        index = manifest["shard_index"]
        if type(index) is not int or index in ordered or not 0 <= index < count:
            raise ValueError("Duplicate or invalid shard index")
        ordered[index] = path, manifest
    if expected_events is not None and sum(map(len, targets.values())) != expected_events:
        raise ValueError("Frozen campaign roster size does not match the advertised run")
    selected = campaign.select_regions(mapped, 0, 1, reference["pilot_regions"], reference["seed"])
    if (expected_events is not None and reference["pilot_regions"] is None
            and sum(m["events"] for m in manifests) != expected_events):
        raise ValueError("Incomplete campaign event count")
    names = {name: f"{name}.parquet" for name in PRODUCTS}
    for index, (folder, manifest) in ordered.items():
        if manifest["emitted_regions"] != selected[index::count]:
            raise ValueError("Missing, overlapping or incorrectly assigned shard regions")
        if manifest.get("output_sha256") != {n: sha(folder / p) for n, p in names.items()}:
            raise ValueError("Shard output SHA-256 mismatch")
        if sha(folder / provenance.TABLE) != reference["event_provenance_sha256"]:
            raise ValueError("Shard event provenance SHA-256 mismatch")
    out.mkdir(parents=True, exist_ok=True)
    if any((out / f).exists() for f in OUTPUTS):
        raise ValueError("Merge requires a fresh output directory")

    # Keep merge scratch private. Only completed products go to publication siblings.
    with fetch_routed.private_workspace(out, prefix="campaign57k-merge-") as temporary:
        stage = Path(temporary)
        totals, results = _merge_tables(ordered, count, mapped, targets, selected, names, stage,
                                        calibration=calibration, calibration_sha256=calibration_sha256)
        report = dict({k: reference[k] for k in SHARED}, **evidence_hashes, **totals, emitted_regions=selected,
                      calibration_sha256=calibration_sha256, af_active=af_active, k1_active=k1_active,
                      results=results, output_sha256={n: sha(stage / p) for n, p in names.items()})
        copyfile(ordered[0][0] / provenance.TABLE, stage / provenance.TABLE)
        full.write_json(stage / "manifest.json", report)
        for name in OUTPUTS:  # Publish the manifest last.
            destination = out / name
            # atomic-publication: destination
            with TemporaryDirectory(dir=destination.parent, prefix=".campaign57k-publish-") as sibling:
                completed = Path(sibling) / name
                copyfile(stage / name, completed)
                completed.replace(destination)
    return report


def _merge_tables(ordered, count, mapped, targets, selected, names, stage, *, calibration, calibration_sha256):
    af_active = calibration.k5 is not None
    has_g_coverage = calibration_sha256 is not None and calibration.g_coverage is not None
    totals, results = Counter(), defaultdict(Counter)
    for name in PRODUCTS:
        with pq.ParquetWriter(stage / names[name], campaign.SCHEMAS[name], compression="zstd") as writer:
            for index in range(count):
                folder, manifest = ordered[index]
                src_region = {sid: region for region in selected[index::count] for sid in mapped[region]}
                expected = {(sid, r["event_id"]) for sid in src_region for r in targets[sid]}
                seen, shard_results, n = set(), defaultdict(Counter), 0
                with pq.ParquetFile(folder / names[name]) as parquet:
                    if not parquet.schema_arrow.equals(campaign.SCHEMAS[name], check_metadata=True):
                        raise ValueError(f"Wrong schema for shard {index} {name}")
                    columns = {"measurements": ["source_id"], "marks": ["source_id", "event_id", "transit_id"],
                               "events": ["source_id", "event_id", "region", "linked_source_class"],
                               "tests": ["source_id", "event_id", "test_number", "result", "reason"]}[name]
                    for batch in parquet.iter_batches():
                        for row in batch.select(columns).to_pylist():
                            sid = row["source_id"]
                            if sid not in src_region:
                                raise ValueError(f"Foreign source in shard {index} {name}")
                            if name == "measurements":
                                continue
                            key = sid, row["event_id"]
                            if key not in expected:
                                raise ValueError(f"Foreign event in shard {index} {name}")
                            if name == "events" and row["region"] != src_region[sid]:
                                raise ValueError("Event assigned to the wrong region")
                            if name == "events" and row["linked_source_class"] is not None:
                                tiers.validate_class(row["linked_source_class"])
                                if not has_g_coverage:
                                    raise ValueError("Campaign linked source classes require a pinned calibration receipt with g_coverage.")
                                if not (manifest.get("tiers_sha256sums_sha256") and manifest.get("tiers_parquet_sha256")):
                                    raise ValueError("Campaign linked source classes require verified tiers/tiers.parquet provenance.")
                            if name == "marks":
                                key += (row["transit_id"],)
                            if name == "tests":
                                test, result = row["test_number"], row["result"]
                                skip_reason = campaign.omitted_af_reason(calibration) if test == 5 else campaign.OMITTED
                                if (test not in range(1, 7)
                                        or not valid_test_result(test, result, calibration)
                                        or (test in (3, 5) and (result, row["reason"]) != (cfg.NOT_TESTABLE, skip_reason))):
                                    raise ValueError("Invalid campaign verdict")
                                key += (test,)
                                label = "INACTIVE" if test == 5 and not af_active else result
                                shard_results[str(test)][label] += 1
                            if key in seen:
                                raise ValueError(f"Duplicate key in shard {index} {name}")
                            seen.add(key)
                        writer.write_batch(batch)
                        n += batch.num_rows
                if n != manifest[name] or (name == "events" and n != len(expected)) or (
                        name == "tests" and (n != 6 * len(expected) or shard_results != manifest["results"])):
                    raise ValueError(f"Wrong row or verdict count for shard {index} {name}")
                totals[name] += n
                for test, counts in shard_results.items():
                    results[test].update(counts)
    return totals, results


def merge_cloud(run, count, root, pins, out, workers):
    root = fetch_routed.workspace_base(root, out)
    store = Store(run)

    def get(index):
        folder = root / f"shard-{index}"
        folder.mkdir()
        archive = folder / "result.zip"
        if not store.get(shard_name(index, count), archive):
            raise ValueError(f"Shard {index}/{count} has no completed checkpoint")
        unpack(archive, folder, header(run, index, count, pins), OUTPUTS)
        archive.unlink()
        return folder

    if not 1 <= count <= MAX_COUNT:
        raise ValueError("Invalid campaign shard count")
    with ThreadPoolExecutor(max_workers=workers) as pool:
        shards = list(pool.map(get, range(count)))
    return merge_local(root, pins, shards, out, expected_events=ROSTER_EVENTS, code_sha=os.getenv("WORK_CODE_SHA"))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    actions = ("fields", "freeze", "worker", "merge")
    parser.add_argument("action", choices=actions)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--run")
    parser.add_argument("--pins-uri")
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--count", type=int)
    parser.add_argument("--pilot-regions", type=int)
    parser.add_argument("--reviewed", action="store_true", help="Freeze the optional exact review-link inputs")
    parser.add_argument("--replay-marks", metavar="REMARK_RUN",
                        help="Freeze the merged marks and manifest from this replay run")
    parser.add_argument("--calibration-uri", help="Private artefact calibration receipt (freeze only)")
    parser.add_argument("--calibration-sha256", help="Expected SHA-256 of that receipt (freeze only)")
    args = parser.parse_args(argv)
    calibration = None
    if args.calibration_uri is not None or args.calibration_sha256 is not None:
        if args.action != "freeze" or args.calibration_uri is None or args.calibration_sha256 is None:
            parser.error("Supply --calibration-uri and --calibration-sha256 together, for freeze only")
        try:
            calibration = seed_run.calibration_pin(args.calibration_uri, args.calibration_sha256)
        except ValueError as exc:
            parser.error(str(exc))
    if not 1 <= args.workers <= 32:
        parser.error("--workers must be between 1 and 32")
    if args.replay_marks is not None and args.action != "freeze":
        parser.error("--replay-marks is only for freeze. Workers use the frozen pins.")
    run = args.run or os.getenv("SHARD_RUN_PREFIX")
    if args.action != "fields":
        if not run:
            parser.error("--run or SHARD_RUN_PREFIX is required")
        run = shard_prefix(run)
    if args.action in ("worker", "merge") and (not args.pins_uri or not PIN_URL.fullmatch(args.pins_uri)):
        parser.error("Use --pins-uri with a frozen campaign manifest generation")
    try:
        work_dir = fetch_routed.workspace_base(args.work_dir, args.out)
    except ValueError as exc:
        parser.error(str(exc))
    work_dir.mkdir(parents=True, exist_ok=True)
    from tools.backup_manifest import OutputMembers, staged_output

    # Local callers can retain the known receipts from previous actions in a common report directory.
    members = OutputMembers(required=(f"{args.action}.json", *(OUTPUTS if args.action == "merge" else ())),
                            optional=tuple(f"{action}.json" for action in actions if action != args.action))
    with (fetch_routed.private_workspace(args.out, base=work_dir, prefix="campaign57k-") as scratch,
          staged_output(args.out, members=members) as output):
        output.mkdir(parents=True, exist_ok=True)
        root = Path(scratch)
        if args.action == "fields":
            report = prepare_fields(root, root / "derived", workers=args.workers)
        elif args.action == "freeze":
            report = freeze(run, root, reviewed=args.reviewed, workers=args.workers,
                            replay_marks=args.replay_marks, calibration=calibration)
        else:
            pins = materialize(root, args.pins_uri, args.workers, roster_only=args.action == "merge")
            if args.action == "worker":
                index, count = int(os.environ["SHARD_INDEX"]), int(os.environ["SHARD_COUNT"])
                if not 0 <= index < count <= MAX_COUNT:
                    raise ValueError("Invalid worker shard metadata")
                out = root / "results"
                snapshot = inputs.Snapshot(root, pins)
                groups = evidence_inputs(snapshot.pins)
                reviewed = REVIEW_HASHES in groups
                replay = groups.get(REPLAY_HASHES)
                report = campaign.build(root, pins, out, shard_count=count, shard_index=index,
                                        pilot_regions=args.pilot_regions, old_tables=root / REVIEW if reviewed else None,
                                        ledger=root / LEDGER if reviewed else None,
                                        replay_path=root / replay["parquet"] if replay else None)
                check_evidence_hashes(pinned_evidence_hashes(snapshot.pins, groups), report)
                archive = root / "result.zip"
                pack(archive, out, header(run, index, count, pins), OUTPUTS)
                Store(run).put(shard_name(index, count), archive)
            else:
                report = merge_cloud(run, args.count or 0, root, pins, output, args.workers)
        full.write_json(output / f"{args.action}.json", report)
