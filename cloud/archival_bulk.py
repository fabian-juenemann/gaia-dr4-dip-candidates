"""Stage one archival adapter, or run a fixed no-target survey pilot."""

if __name__ == "__main__":
    from cloud.archival_bulk import main

    raise SystemExit(main())

import argparse
from datetime import datetime, timezone
import os
from pathlib import Path
import re

import pyarrow as pa
import pyarrow.parquet as pq

from cat1 import config, fetch_routed
from cat1.archival import match, run, schema as s
from cat1.archival.adapters import bulk_adapters
from cat1.archival.adapters.bulk import Public
from cat1.archival.adapters.measure import DIAGNOSTICS, EPOCH_EXCLUDED, NATIVE, control_index, coverage_rows, evidence, normalize, to_core
from cat1.archival.adapters.pilot import pilot
from cloud.archival_job import Asset, Store, catalogue_fields, pin, read_json, stage, uri
from cloud.shards import json_bytes, sha
from tools.backup_upload import BUCKET

ADAPTERS = bulk_adapters()
CONTROLS = pa.schema(s.fields((("source_id", s.I), ("ra", s.F), ("dec", s.F),
                               ("nonvariable_reference", s.S))))


def folder(survey, mode, run_id):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}", run_id):
        raise ValueError("A fresh, single-component run ID is required")
    return f"{BUCKET}/v1_release/archival/{survey}/{ADAPTERS[survey].release}/{mode}/{run_id}"


class Products:
    def __init__(self, path, prefix, stamp):
        self.work, self.prefix, self.stamp = path, prefix, stamp
        self.path = path / "products"
        self.path.mkdir()
        self.assets = {}

    def write(self, name, value):
        dest = self.path / name
        if isinstance(value, pa.Table):
            pq.write_table(value, dest, compression="zstd")
        else:
            dest.write_bytes(json_bytes(value))
        desc = dict(uri=f"{self.prefix}/{name}", sha256=sha(dest), retrieved_utc=self.stamp.isoformat())
        self.assets[name] = desc
        return desc

    def publish(self, store):
        from tools.backup_manifest import check_output_members

        check_output_members(self.path, self.assets)
        for name, desc in self.assets.items():
            store.create(desc["uri"], self.path / name)


def candidate_products(adapter, targets, controls, fields, count, products):
    positions = {t.source_id: (t.ra, t.dec) for t in targets if t.ra is not None}
    if {t.source_id for t in targets} & controls.keys():
        raise ValueError("Targets cannot serve as non-variable comparison stars")
    for sid, cone in fields.items():
        if sid in positions and positions[sid] != (cone.target["ra"], cone.target["dec"]):
            raise ValueError("Candidate coordinates disagree with staged GaiaSource field centre")
    peers = adapter.eligible_controls(positions, controls, fields) if controls else {}
    samples, footprints, associations = adapter.acquire(
        {**positions, **peers}, routing_positions=positions.values(), fields=fields
    )
    normalized = normalize(adapter, samples, {**positions, **peers})
    comparison = control_index(normalized, peers)
    candidate_rows = [r for sid in sorted(positions) for r in normalized.get(sid, ())]
    native = products.write("native.parquet", pa.Table.from_pylist(candidate_rows, schema=NATIVE))
    origin = Asset.parse(native).provenance()
    diagnostics = []
    for target in targets:
        sid = target.source_id
        info = evidence(adapter, target, footprints.get(sid, "unknown"), normalized.get(sid, ()),
                        comparison, fields.get(sid), associations.get(sid, ()))
        diagnostics.append(dict(source_id=sid, event_id=target.event_id, evidence_json=run.encode(info)))
    measured = products.write("diagnostics.parquet", pa.Table.from_pylist(diagnostics, schema=DIAGNOSTICS))
    coverage = coverage_rows(adapter, candidate_rows, {sid: footprints[sid] for sid in positions if sid in footprints},
                             comparison)
    windows = products.write("coverage.parquet", pa.Table.from_pylist(coverage, schema=s.COVERAGE))
    by_shard = [[] for _ in range(count)]
    for sid in sorted(positions):
        by_shard[run.shard_index(sid, count)].extend(
            r for r in normalized.get(sid, ()) if not (r["flags"] & EPOCH_EXCLUDED)
        )
    curves = [products.write(f"curves-{i:05d}.parquet", to_core(rows, origin)) for i, rows in enumerate(by_shard)]
    return dict(coverage=windows, curves=curves, diagnostics=measured), native


def stage_candidates(store, public, args, products):
    match.require_approved(config.ARCHIVAL_RULE, args.survey)
    request_path = stage(store, uri(args.request), pin(args.request_sha256), products.work / "request.json")
    request = read_json(request_path)
    keys = ("events", "gaia_fields", "gaia_fields_receipt")
    if (not isinstance(request, dict) or type(request.get("version")) is not int or request["version"] != 1
            or type(request.get("shard_count")) is not int or not 1 <= request["shard_count"] <= 100
            or not set(keys) <= request.keys()):
        raise ValueError("Invalid archival bulk staging request")
    count = request["shard_count"]
    adapter_type = ADAPTERS[args.survey]
    descriptors = {key: request[key] for key in keys}
    if request.get("controls") is not None and not adapter_type.classified_only:
        descriptors["controls"] = request["controls"]
    assets = {key: Asset.parse(desc) for key, desc in descriptors.items()}
    paths = {key: stage(store, asset.uri, asset.sha256, products.work / f"input-{key}")
             for key, asset in assets.items()}
    targets = run.select_targets(pq.read_table(paths["events"]), run.Shard(0, 1))
    ids = {t.source_id for t in targets}
    fields = catalogue_fields(paths["gaia_fields"], paths["gaia_fields_receipt"], ids)
    controls = {}
    if "controls" in paths:
        for row in s.checked(pq.read_table(paths["controls"]), CONTROLS).to_pylist():
            cid, ra, dec = s.source_id(row["source_id"]), row["ra"], row["dec"]
            if cid in ids or cid in controls or not s.position(ra, dec) or not s.text(row["nonvariable_reference"]):
                raise ValueError("Invalid non-variable comparison input")
            controls[cid] = (ra, dec)
    adapter = adapter_type.from_request(public, request, work_dir=products.work)
    fragment, native = candidate_products(adapter, targets, controls, fields, count, products)
    manifest = products.write("manifest.json", dict(
        version=1, mode="stage", survey=args.survey, release=adapter.release, inputs=descriptors,
        request=dict(uri=args.request, sha256=args.request_sha256), shard_count=count, snapshot=fragment,
        native=native, bytes_read=public.bytes_read, source_assets=list(public.assets.values()),
        rule_sha256=match.rule_digest(config.ARCHIVAL_RULE), code_sha=os.environ.get("WORK_CODE_SHA"),
    ))
    receipt = products.write("complete.json", dict(version=1, status="COMPLETE", manifest=manifest))
    # Do not publish the receipt before the full manifest and data. A fragment
    # can be composed locally from the pinned manifest and receipt descriptors.
    products.publish(store)
    return dict(survey=args.survey, shard_count=count, survey_manifest=dict(fragment, receipt=receipt))


def stage_pilot(store, public, args, products):
    adapter = ADAPTERS[args.survey].for_pilot(public, work_dir=products.work)
    result = pilot(adapter)
    report = products.write("pilot.json", result)
    manifest = products.write("manifest.json", dict(
        version=1, mode="pilot", survey=args.survey, release=ADAPTERS[args.survey].release,
        report=report, source_assets=list(public.assets.values()),
    ))
    receipt = products.write("complete.json", dict(version=1, status="COMPLETE", manifest=manifest))
    products.publish(store)
    return dict(report=report, receipt=receipt)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("pilot", "stage"))
    parser.add_argument("--survey", required=True, choices=sorted(ADAPTERS))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--max-public-bytes", type=int, required=True)
    parser.add_argument("--request")
    parser.add_argument("--request-sha256")
    parser.add_argument("--work-dir", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.mode == "stage":
            match.require_approved(config.ARCHIVAL_RULE, args.survey)
            uri(args.request)
            pin(args.request_sha256)
        elif args.request is not None or args.request_sha256 is not None:
            raise ValueError("The fixed pilot cannot take private inputs")
        prefix = folder(args.survey, args.mode, args.run_id)
        with (fetch_routed.private_workspace(prefix="archbulk-", base=args.work_dir) as tmp,
              Public(args.max_public_bytes, selective=args.mode == "stage") as public):
            products = Products(Path(tmp), prefix, datetime.now(timezone.utc))
            callback = stage_candidates if args.mode == "stage" else stage_pilot
            result = callback(Store(), public, args, products)
    except ValueError as exc:
        parser.exit(2, f"{exc}\n")
    print(json_bytes(dict(result, code_sha=os.environ.get("WORK_CODE_SHA"))).decode(), end="")
    return 0
