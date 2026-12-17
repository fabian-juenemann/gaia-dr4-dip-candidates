"""Run one archival shard from a pinned, private bucket snapshot."""

if __name__ == "__main__":
    from cloud.archival_job import main

    raise SystemExit(main())

import argparse
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
import json
import os
from pathlib import Path
import re
import subprocess
from uuid import uuid4

import pyarrow.parquet as pq

from cat1 import config, fetch_routed
from cat1.archival import blend, match, run, schema as s
from cat1.archival.adapters import bulk_adapters, survey_policy
from cat1.archival.adapters.base import Adapter, BucketFirst, Registry, Window
from cat1.archival.adapters.measure import DIAGNOSTICS
from cloud.shards import attempt_prefix, json_bytes, sha
from tools.backup_upload import BUCKET, CREATE_ONLY, gcloud, release_prefix, storage_command, storage_upload_env

FIELD_COLUMNS = ("target_source_id", "source_id", "ra", "dec", "ref_epoch", "pmra", "pmdec", "phot_g_mean_mag")
ADAPTERS = bulk_adapters()


class Store:
    def __init__(self):
        self.executable = gcloud()

    def download(self, uri, path):
        subprocess.run(storage_command(self.executable, "cp", "--do-not-decompress", uri, str(path)), check=True)

    def create(self, uri, path):
        subprocess.run(storage_command(self.executable, "cp", str(path), uri, CREATE_ONLY),
                       env=storage_upload_env(), check=True)


def pin(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value):
        raise ValueError("An exact lowercase SHA-256 is required for every archival snapshot object")
    return value


def uri(value):
    if not isinstance(value, str) or value.endswith("/"):
        raise ValueError("Expected a complete private archival object URI")
    return release_prefix(value)


@dataclass(frozen=True)
class Asset:
    uri: str
    sha256: str
    retrieved_utc: datetime

    @classmethod
    def parse(cls, row):
        if (not isinstance(row, dict) or set(row) != {"uri", "sha256", "retrieved_utc"}
                or not isinstance(row["retrieved_utc"], str)):
            raise ValueError("Invalid archival snapshot asset")
        try:
            stamp = datetime.fromisoformat(row["retrieved_utc"])
        except ValueError as exc:
            raise ValueError("Invalid archival snapshot asset retrieval timestamp") from exc
        asset = cls(uri(row["uri"]), pin(row["sha256"]), stamp)
        s.provenance(asset.provenance())
        return asset

    def provenance(self):
        return dict(object_path=self.uri, checksum=f"sha256:{self.sha256}",
                    retrieved_utc=self.retrieved_utc, served_by=s.BUCKET_COPY)


def stage(store, uri, digest, path):
    store.download(uri, path)
    if sha(path) != digest:
        raise ValueError(f"Archival asset checksum mismatch for {uri}")
    return path


def read_json(path):
    def unique(pairs):
        row = dict(pairs)
        if len(row) != len(pairs):
            raise ValueError("Duplicate key in archival snapshot JSON")
        return row

    return json.loads(path.read_bytes(), object_pairs_hook=unique)


def coverage_by_position(path, targets, *, survey=None):
    coordinates = {t.source_id: (t.ra, t.dec) for t in targets if t.ra is not None}
    scope_fields = tuple(name for name, _ in s.COVERAGE_SCOPE_FIELDS)
    # Earlier pinned snapshots may lack the other branch's nullable fields,
    # but a bulk snapshot must still supply its native saturation column.
    if survey == "ZTF":
        missing = ("saturated", *scope_fields)
    elif survey == "TESS":
        missing = ("saturated", "crowdsap")
    elif survey in ADAPTERS:
        missing = scope_fields
    else:
        missing = ("crowdsap",)
    table = pq.read_table(path, filters=[("source_id", "in", sorted(coordinates))])
    rows = s.checked_coverage(table, legacy_missing=missing).to_pylist()
    by_id = defaultdict(list)
    for row in rows:
        sid = row.pop("source_id")
        if all(v is None for v in row.values()):
            by_id[sid].append(None)
        else:
            by_id[sid].append(Window(**row))
    out = {}
    for sid, windows in by_id.items():
        if None in windows:
            if windows != [None]:
                raise ValueError("Checked-empty coverage conflicts with windows for the same source")
            windows = []
        key = coordinates[sid]
        value = tuple(sorted(set(windows)))
        if key in out and out[key] != value:
            raise ValueError("Inconsistent archival coverage for identical coordinates")
        out[key] = value
    return out


class SnapshotAdapter(Adapter):
    """A normalized bucket extract, not a survey-specific discovery adapter."""

    def __init__(self, survey, windows, path):
        self.survey, self.windows, self.path = survey, windows, path
        self.policy = survey_policy(survey)

    def coverage(self, ra, dec):
        return self.windows.get((ra, dec))

    def fetch(self, targets):
        # Curves are partitioned by shard. Read the whole partition to reject foreign IDs.
        return pq.read_table(self.path)


class ZtfSnapshotAdapter(SnapshotAdapter):
    def __init__(self, windows, path, context):
        from cat1.archival.adapters.ztf import CoverageWindow

        windows = {key: None if value is None else tuple(CoverageWindow(**vars(w)) for w in value)
                   for key, value in windows.items()}
        super().__init__("ZTF", windows, path)
        self.context = context
        self.scoring_context = context

    def fetch(self, targets):
        from cat1.archival.adapters.ztf import snapshot_photometry

        table, self.scoring_context = snapshot_photometry(super().fetch(targets), self.context)
        return table

    def event_evidence(self, target, rows, field, rule, verdict):
        from cat1.archival.adapters.ztf import evidence

        return evidence(target, rows, self.scoring_context[str(target.source_id)], field, rule, verdict)


def ztf_snapshot_context(store, files, coverage, curve, shard, inputs, scratch):
    """Require the completed ZTF extract and ensure its Gaia input identities match."""
    from cat1.archival.adapters import ztf
    from cat1.calibration.inputs import validate_ka_area

    assets = [(label, Asset.parse(files.get(label))) for label in ("receipt", "context")]
    receipt, context = [asset for _, asset in assets]
    root = receipt.uri.rsplit("/", 1)[0]
    if (receipt.uri != f"{root}/complete.json"
            or not re.fullmatch(re.escape(f"{BUCKET}/v1_release/archival/ztf/dr24/snapshot/")
                                + r"[a-z0-9][a-z0-9_-]{0,62}", root)):
        raise ValueError("Invalid completed ZTF snapshot prefix")
    record = read_json(stage(store, receipt.uri, receipt.sha256, scratch / "ztf-receipt.json"))
    if (not isinstance(record, dict) or record.get("status") != "COMPLETE" or record.get("kind") != "snapshot"
            or type(record.get("version")) is not int or record["version"] != 1):
        raise ValueError("Invalid completed ZTF snapshot receipt")
    manifest = Asset.parse(record.get("manifest"))
    if manifest.uri != f"{root}/manifest.json":
        raise ValueError("Invalid completed ZTF snapshot receipt")
    raw = read_json(stage(store, manifest.uri, manifest.sha256, scratch / "ztf-manifest.json"))
    if (not isinstance(raw, dict) or raw.get("kind") != "snapshot" or raw.get("survey") != "ZTF"
            or raw.get("release") != "DR24" or type(raw.get("version")) is not int or raw["version"] != 1
            or not isinstance(raw.get("output_assets"), dict) or not isinstance(raw.get("inputs"), dict)
            or not isinstance(raw["inputs"].get("gaia_assets"), dict)):
        raise ValueError("Unexpected ZTF snapshot manifest")
    ztf.require_comparison_inputs(config.ARCHIVAL_RULE, raw["inputs"].get("comparison_inputs"))

    area = validate_ka_area(config.ARCHIVAL_RULE["ka_passes"]["ztf"].get("ka_area"))
    if raw["inputs"].get("ka_area") != area:
        raise ValueError("ZTF snapshot cell scope differs from KA")
    for label, asset in inputs.items():
        if Asset.parse(raw["inputs"]["gaia_assets"].get(label)) != asset:
            raise ValueError(f"ZTF snapshot was prepared for different {label} input")
    outputs = raw["output_assets"]
    curve_names = [f"curves-{i:05d}.parquet" for i in range(shard.count)]
    curve_assets = files.get("curves")
    if ({name for name in outputs if name.startswith("curves-")} != set(curve_names)
            or not isinstance(curve_assets, list) or len(curve_assets) != shard.count):
        raise ValueError("ZTF curve shard inventory does not match the archival shard count")
    curves = [Asset.parse(info) for info in curve_assets]
    if curves[shard.index] != curve:
        raise ValueError("Selected ZTF curve descriptor does not match its shard")
    for name, asset in (("coverage.parquet", coverage), ("context.json", context),
                        *zip(curve_names, curves, strict=True)):
        if name not in outputs or asset.uri != f"{root}/{name}" or Asset.parse(outputs[name]) != asset:
            raise ValueError("ZTF input descriptor is not in the completed snapshot")
    data = read_json(stage(store, context.uri, context.sha256, scratch / "ztf-context.json"))
    if not isinstance(data, dict):
        raise ValueError("Invalid ZTF association context")
    return data, [*assets, ("ztf_manifest", manifest)]


def catalogue_fields(path, receipt_path, ids):
    receipt = read_json(receipt_path)
    if not isinstance(receipt, dict):
        raise ValueError("Invalid GaiaSource cone receipt")
    radius = receipt.get("radius_arcsec")
    with pq.ParquetFile(path) as parquet:
        if (receipt.get("status") != "COMPLETE" or receipt.get("field_sha256") != sha(path)
                or type(receipt.get("rows")) is not int or receipt["rows"] != parquet.metadata.num_rows
                or not s.positive(radius)):
            raise ValueError("GaiaSource cone file does not match the complete field receipt")
        schema = parquet.schema_arrow
        for name in FIELD_COLUMNS:
            expected = s.I if name.endswith("source_id") else s.F
            if schema.names.count(name) != 1 or schema.field(name).type != expected:
                raise ValueError(f"Invalid staged GaiaSource {name} field")
    table = pq.read_table(path, columns=list(FIELD_COLUMNS), filters=[("target_source_id", "in", sorted(ids))])
    groups = defaultdict(dict)
    for row in table.to_pylist():
        sid, nid = s.source_id(row.pop("target_source_id")), s.source_id(row["source_id"])
        if nid in groups[sid]:
            raise ValueError("Duplicate staged GaiaSource cone row")
        groups[sid][nid] = row
    out = {}
    for sid, rows in groups.items():
        if sid not in rows:
            raise ValueError("Staged GaiaSource cone is missing the target row")
        center = rows.pop(sid)
        out[sid] = blend.Field(center, tuple(rows.values()), radius)
    return out


def bulk_diagnostics(store, survey, files, inputs, rule_sha, targets, shard, scratch):
    if (survey not in ADAPTERS or not isinstance(files, dict) or not isinstance(inputs, dict)
            or not {"receipt", "diagnostics", "coverage", "curves"} <= files.keys()
            or not isinstance(files["curves"], list) or len(files["curves"]) != shard.count):
        raise ValueError("Invalid bulk adapter snapshot inventory")
    adapter = ADAPTERS[survey]
    family = f"{BUCKET}/v1_release/archival/{survey}/{adapter.release}/stage/"
    receipt = Asset.parse(files["receipt"])
    if not re.fullmatch(re.escape(family) + r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}/complete\.json", receipt.uri):
        raise ValueError("Invalid bulk adapter receipt location")
    root = receipt.uri.rsplit("/", 1)[0]
    record = read_json(stage(store, receipt.uri, receipt.sha256, scratch / f"{survey}-receipt.json"))
    if (not isinstance(record, dict) or type(record.get("version")) is not int or record["version"] != 1
            or record.get("status") != "COMPLETE" or "manifest" not in record):
        raise ValueError("Bulk adapter receipt is not complete")
    manifest = Asset.parse(record["manifest"])
    if manifest.uri != root + "/manifest.json":
        raise ValueError("Bulk adapter receipt does not point to its own manifest")
    batch = read_json(stage(store, manifest.uri, manifest.sha256, scratch / f"{survey}-bulk-manifest.json"))
    if (not isinstance(batch, dict) or type(batch.get("version")) is not int or batch["version"] != 1
            or batch.get("mode") != "stage" or batch.get("survey") != survey or "native" not in batch
            or batch.get("release") != adapter.release or type(batch.get("shard_count")) is not int
            or batch["shard_count"] != shard.count or not isinstance(batch.get("inputs"), dict)
            or batch.get("rule_sha256") != rule_sha or any(batch["inputs"].get(k) != v for k, v in inputs.items())
            or batch.get("snapshot") != {k: v for k, v in files.items() if k != "receipt"}):
        raise ValueError("Bulk adapter manifest differs from the analysis inputs")
    diag = Asset.parse(files["diagnostics"])
    native = Asset.parse(batch["native"])
    if (diag.uri != root + "/diagnostics.parquet" or native.uri != root + "/native.parquet"
            or Asset.parse(files["coverage"]).uri != root + "/coverage.parquet"
            or Asset.parse(files["curves"][shard.index]).uri != root + f"/curves-{shard.index:05d}.parquet"):
        raise ValueError("Bulk adapter products are not under the receipt root")
    path = stage(store, diag.uri, diag.sha256, scratch / f"{survey}-diagnostics.parquet")
    wanted = {(t.source_id, t.event_id) for t in targets}
    out = {}
    for row in s.checked(pq.read_table(path), DIAGNOSTICS).to_pylist():
        sid = s.source_id(row["source_id"])
        if not shard.includes(sid):
            continue
        key = sid, row["event_id"]
        details = json.loads(row["evidence_json"])
        if key in out or key not in wanted:
            raise ValueError("Invalid bulk adapter diagnostics")
        adapter.validate_diagnostics(details)
        out[key] = details
    if out.keys() != wanted:
        raise ValueError("Bulk adapter diagnostics are incomplete for the analysis shard")
    return out, [("bulk_receipt", receipt.provenance()), ("bulk_manifest", manifest.provenance()),
                 ("bulk_diagnostics", diag.provenance()), ("bulk_native", native.provenance())]


def snapshot_assets(manifest, shard):
    names = ("events", "gaia_fields", "gaia_fields_receipt")
    if (not isinstance(manifest, dict) or not set(names) <= manifest.keys()
            or type(manifest.get("version")) is not int or manifest["version"] != 1
            or type(manifest.get("shard_count")) is not int
            or manifest["shard_count"] != shard.count or not isinstance(manifest.get("surveys"), dict)
            or not manifest["surveys"]):
        raise ValueError("Invalid archival manifest version, shard count or inventory")
    surveys = {}
    for survey, files in manifest["surveys"].items():
        if (not s.text(survey) or not isinstance(files, dict) or not {"curves", "coverage"} <= files.keys()
                or not isinstance(files["curves"], list) or len(files["curves"]) != shard.count):
            raise ValueError("Invalid archival manifest survey inventory, expected coverage and one curve per shard")
        curves = [Asset.parse(curve) for curve in files["curves"]]
        surveys[survey] = Asset.parse(files["coverage"]), curves[shard.index]
    return {name: Asset.parse(manifest[name]) for name in names}, surveys


def build(store, manifest_uri, manifest_sha256, prefix, shard, scratch):
    rule = dict(config.ARCHIVAL_RULE)
    match.require_approved(rule)
    prefix = release_prefix(prefix)
    manifest = read_json(stage(store, uri(manifest_uri), pin(manifest_sha256), scratch / "snapshot.json"))
    assets, surveys = snapshot_assets(manifest, shard)
    for survey in surveys:
        match.require_approved(rule, survey)
    paths = {name: stage(store, asset.uri, asset.sha256, scratch / name) for name, asset in assets.items()}
    targets = run.select_targets(pq.read_table(paths["events"]), shard)
    ids = {t.source_id for t in targets}
    fields = catalogue_fields(paths["gaia_fields"], paths["gaia_fields_receipt"], ids)
    for target in targets:
        cone = fields.get(target.source_id)
        if cone is not None and target.ra is not None and (target.ra, target.dec) != (cone.target["ra"], cone.target["dec"]):
            raise ValueError("Candidate coordinates disagree with staged GaiaSource field centre")

    registry, inputs, diagnostics = Registry(), {}, {}
    for i, (survey, (coverage, curve)) in enumerate(sorted(surveys.items())):
        origins = []
        if survey in ADAPTERS:
            diagnostics[survey], origins = bulk_diagnostics(
                store, survey, manifest["surveys"][survey], {name: manifest[name] for name in assets},
                match.rule_digest(rule), targets, shard, scratch,
            )
        coverage_path = stage(store, coverage.uri, coverage.sha256, scratch / f"coverage-{i}.parquet")
        curve_path = stage(store, curve.uri, curve.sha256, scratch / f"curves-{i}.parquet")
        windows = coverage_by_position(coverage_path, targets, survey=survey)
        if not any(windows.values()):
            # The batch runner does not fetch with an empty request. A pinned
            # partition still has to be a typed empty light curve in that case.
            if s.validate_light_curve(pq.read_table(curve_path)).num_rows:
                raise ValueError("Expected an empty staged curve partition with no requested sources")
        extras = []
        if survey.lower() == "ztf":
            if survey != "ZTF":
                raise ValueError("Use the exact ZTF survey key")
            context, extras = ztf_snapshot_context(store, manifest["surveys"][survey], coverage, curve, shard, assets, scratch)
            adapter = ZtfSnapshotAdapter(windows, curve_path, context)
        else:
            adapter = SnapshotAdapter(survey, windows, curve_path)
        registry.register(BucketFirst(adapter))
        inputs[survey] = [(name, asset.provenance()) for name, asset in assets.items()]
        inputs[survey] += [("survey_coverage", coverage.provenance()), ("normalized_curves", curve.provenance())]
        inputs[survey] += [(name, asset.provenance()) for name, asset in extras]

        inputs[survey] += origins

    results, origins = run.analyze(targets, registry, fields, inputs=inputs, diagnostics=diagnostics)
    folder = f"{prefix}/archival/shards/{shard.index:05d}-of-{shard.count:05d}"
    attempt = uuid4().hex
    payload = attempt_prefix(folder, attempt)
    outputs = {}
    for name, table in (("results.parquet", results), ("provenance.parquet", origins)):
        path = scratch / name
        pq.write_table(table, path, compression="zstd")
        outputs[name] = dict(rows=table.num_rows, sha256=sha(path), uri=f"{payload}/{name}")
    receipt = dict(version=1, shard_index=shard.index, shard_count=shard.count, outputs=outputs,
                   attempt=attempt,
                   manifest_uri=manifest_uri, manifest_sha256=manifest_sha256, rule=rule,
                   rule_sha256=match.rule_digest(rule), code_sha=os.environ.get("WORK_CODE_SHA"))
    (scratch / "complete.json").write_bytes(json_bytes(receipt))
    for name in outputs:
        store.create(outputs[name]["uri"], scratch / name)
    store.create(f"{folder}/complete.json", scratch / "complete.json")
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", default=os.environ.get("ARCHIVAL_MANIFEST"))
    parser.add_argument("--manifest-sha256", default=os.environ.get("ARCHIVAL_MANIFEST_SHA256"))
    parser.add_argument("--out-prefix", default=os.environ.get("ARCHIVAL_RUN_PREFIX") or os.environ.get("SHARD_RUN_PREFIX"))
    parser.add_argument("--work-dir", type=Path)
    args = parser.parse_args(argv)
    try:
        match.require_approved(config.ARCHIVAL_RULE)  # Before creating the cloud client or reading inputs.
        uri(args.manifest)
        pin(args.manifest_sha256)
        release_prefix(args.out_prefix or "")
        shard = run.Shard.from_env()
        with fetch_routed.private_workspace(prefix="archival-", base=args.work_dir) as tmp:
            receipt = build(Store(), args.manifest, args.manifest_sha256, args.out_prefix, shard, Path(tmp))
    except ValueError as exc:
        parser.exit(2, f"{exc}\n")
    print(json_bytes(receipt).decode(), end="")
    return 0
