"""Offline, pre-A8f K1 attachment for the single approved Bin 3 merge.

On the private box, stage inputs.json and build_report.json by generation.
--pins is a JSON list of their InputRefs and the ESA Gfov InputRef. Supply
its independently recorded SHA-256. --inventory-only lists further pinned
objects to stage by basename, with no writes. For the full check also stage
screening_roster.json. The only output is a fresh directory containing a
derived manifest and its own report. No cloud API, approval or K1 fit.
"""
if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.attach_k1_inputs import main

    raise SystemExit(main())

import argparse
from dataclasses import asdict, replace
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

from cat1 import events
from cat1.calibration import inputs, ke_inputs, plan
from cat1.calibration.scope import g_bin, require_g_edges
from cloud.calibration_inputs_job import A8M_REQUEST, A8M_RUN
from tools import a8f_fill, build_calibration_inputs as build
from tools.backup_manifest import refuse_upload_root


# technical: operational pins from the private research/RELEASE_REGISTER.md,
# 2026-12-12 14:06 UTC, "Single A8MERGE completed", "Reviewed merge code
# 87d8a322ff573b48d0346827995d7d3ff72aff05" and
# "AdditionalErrorsGfov.csv#1796826330659761, 1249 bytes". Same register,
# 12:59 UTC, "A8m input preparation", "screening_roster.json#1797080118522228
# SHA-256 17003b97d1ee3c6d1be06b6c8602cd373b9656f15699802f8fdb692a674691d1,
# 14362796 bytes". These identify the inputs to reproduce this one run.
MERGE_SHA = "87d8a322ff573b48d0346827995d7d3ff72aff05"
BASE = f"{build.ROOT}/{A8M_RUN}"
DEST = BASE + "-k1"
REQUEST = Path(__file__).resolve().parents[1] / "research/a8m_request_bin3_release_20261211_approved.json"
GFOV = build.InputRef(inputs.K1_ERRORS_OBJECT, "1796826330659761", 1249, inputs.K1_ERRORS_SHA256)
ROSTER = build.InputRef(f"{BASE}/{build.ROSTER}", "1797080118522228", 14362796,
                        "17003b97d1ee3c6d1be06b6c8602cd373b9656f15699802f8fdb692a674691d1")


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def read_pins(raw, expected):
    if digest(raw) != expected:
        raise ValueError("Pin list SHA-256 mismatch")
    items = plan.json_value(raw)
    if not isinstance(items, list):
        raise ValueError("Expected a JSON list of pins")
    refs = [build.InputRef.from_record(row, "K1 input") for row in items]
    pins = {pin.object: pin for pin in refs}
    if (len(pins) != len(refs) or pins.keys() != {
            f"{BASE}/{inputs.MANIFEST}", f"{BASE}/{build.REPORT}", GFOV.object}
            or pins[GFOV.object] != GFOV):
        raise ValueError("Expected unique pins for this A8m merge and the exact ESA copy")
    return {key.rsplit("/", 1)[1]: pin for key, pin in pins.items()}


def read_checked(path, pin):
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Missing regular file {path.name}")
    raw = path.read_bytes()
    if digest(raw) != pin.sha256 or (isinstance(pin, build.InputRef) and len(raw) != pin.bytes):
        raise ValueError(f"Pin mismatch for {path.name}")
    return raw


def manifest_records(raw, frozen):
    # Same pending-plan hash binding as build.publish. No synthetic owner
    # approval. Check K1_REQUIRED explicitly while the approval gate is closed.
    bound = replace(frozen, design=dict(frozen.design, input_manifest_sha256=digest(raw)))
    records = inputs.manifest(SimpleNamespace(read_bytes=lambda: raw), bound, require_complete=True)
    ke_inputs.required_records(records)
    return records


def check_parent(parent, reads, sources):
    # build.merge_shards: the projection's ESA parent carries the official MD5.
    # Builder.report records the read pin's SHA-256 for the same object generation.
    key = parent["object"]
    read = build.DigestRef.from_parent(reads.get(key), "upstream read")
    if read.object != key or read.generation != parent["generation"]:
        raise ValueError("Upstream read generation mismatch")
    if key not in sources or read.parent() != sources[key].parent():
        raise ValueError("Request and read pins disagree")
    if parent["checksum"].startswith("md5:"):
        if not key.startswith(build.GAP_ROOT + "/") and not key.startswith(
                tuple(f"v1_release/esa_full_staging/{p}/" for p in inputs.ESA_PRODUCTS.values())):
            raise ValueError("Unexpected MD5 parent")
    elif parent["checksum"] != read.parent()["checksum"]:
        raise ValueError("Wrong upstream checksum")


def check_base(root, pins, frozen):
    if frozen.approval is not None or frozen.sha256 != a8f_fill.PENDING_PLAN_SHA256:
        raise ValueError("Requires the pending A8f plan")
    raw = read_checked(root / inputs.MANIFEST, pins[inputs.MANIFEST])
    report = plan.json_object(read_checked(root / build.REPORT, pins[build.REPORT]))
    manifest = plan.json_object(raw)
    require_g_edges(report)
    records = manifest_records(raw, frozen)
    if (manifest["version"] != 3 or report["version"] != 1
            or report["status"] not in a8f_fill.POOL_READY
            or report["plan_sha256"] != frozen.sha256 or report["seed"] != frozen.design["seed"]
            or report["input_manifest_sha256"] != digest(raw)
            or report["input_manifest_checksums"]["sha256"] != digest(raw)
            or report["input_manifest_checksums"]["bytes"] != len(raw)
            or records.keys() != inputs.BASE_FILES | {inputs.CAMPAIGN_EXCLUSION}
            or report["k1_published"]["status"] != "NOT_PREPARED"
            or any(report[k] != manifest[k] for k in ("literature_status", "literature_catalogues_missing"))):
        raise ValueError("Unexpected A8m report, manifest or plan")
    context = report["context"]
    req = build.DigestRef.from_parent(context["request"], "request")
    if (context["code_sha"] != MERGE_SHA or req.sha256 != A8M_REQUEST
            or not req.object.startswith(build.REQUESTS) or context["screening_roster"] != ROSTER.parent()):
        raise ValueError("Wrong merge commit, request or screening roster")
    spec = build.request(read_checked(REQUEST, req), frozen)
    if (spec["bootstrap"] or not spec["owner_approval"] or report["owner_approval"] != spec["owner_approval"]
            or "k1_gfov_errors" in spec["assets"] or spec["archives"]):
        raise ValueError("Unexpected request scope")
    sources = spec["objects"]
    pool = sources[spec["assets"]["pool"]]
    receipt = sources[pool.object + ".receipt.json"]
    if (report["pool_receipt_post_ka"]["upstream"] != [pool.parent(), receipt.parent()]
            or report["upstream_reads"].get(receipt.object) != receipt.parent()):
        raise ValueError("Wrong pool or pool receipt")
    for name, rec in records.items():
        if (rec["object"] != f"{BASE}/{name}" or any(
                report["files"][name][k] != rec[k] for k in ("generation", "bytes", "sha256"))):
            raise ValueError(f"Report disagrees with base asset {name}")
        for parent in rec["upstream"]:
            check_parent(parent, report["upstream_reads"], sources)
    for name, key in (("candidates.parquet", spec["assets"]["candidates"]),
                      (inputs.CAMPAIGN_EXCLUSION, build.CAMPAIGN),
                      *((role + ".parquet", spec["assets"][role]) for role in ("af", "ast", "literature"))):
        if sources[key].parent() not in records[name]["upstream"]:
            raise ValueError(f"Wrong upstream role for {name}")
    return manifest, report


def check_roster(root, report, frozen):
    roster = plan.json_object(read_checked(root / build.ROSTER, ROSTER))
    # research/owner_answer_20261212_a8merge.txt, scope: "All 20 shards stay Spot."
    if (roster["version"] != 1 or roster["run_id"] != A8M_RUN or roster["code_sha"] != MERGE_SHA
            or roster["request"] != report["context"]["request"] or roster["plan_sha256"] != frozen.sha256
            or roster["seed"] != frozen.design["seed"] or roster["shard_count"] != 20
            or [s["index"] for s in roster["shards"]] != list(range(20))
            or build.roster_sha256(roster) != ROSTER.sha256):
        raise ValueError("Screening roster binding mismatch")
    return check_exclusions(root, roster, report["pool_size"], build.EXPECTED)


def check_exclusions(root, roster, pool_size, expected):
    ids = [inputs.checked_id(sid) for s in roster["shards"] for sid in s["ids"]]
    excluded, _ = build.exclusion_rosters(root / "candidates.parquet", root / inputs.CAMPAIGN_EXCLUSION, expected)
    if (not ids or len(ids) != pool_size or len(ids) != len(set(ids))
            or sorted(excluded) != roster["excluded"] or excluded.intersection(ids)):
        raise ValueError("Invalid screened pool or exclusion rosters")
    return set(ids), excluded


def pool_summary(base):
    """Keep the original post-KA shortfalls, without issuing a new receipt."""
    receipt = base["ka_admission"]["pool_receipt"]
    status, complete = build.pool_receipt_status(receipt)
    if (receipt["pool_complete"] is not complete or receipt["supply_status"] != status
            or base["supply_status"] != status or base["not_calibrated_bins"] != receipt["not_calibrated_bins"]
            or base["cohort_sha256"] != base["cohort_roster"]["sha256"]):
        raise ValueError("Inconsistent A8m pool or cohort summary")
    return dict(cohort_sha256=base["cohort_sha256"], not_calibrated_bins=base["not_calibrated_bins"],
                supply_status=status)


def attach(manifest, frozen):
    if inputs.K1_ERRORS in manifest["files"]:
        raise ValueError("GFOV already attached")
    rec = dict(asdict(GFOV), upstream=[GFOV.parent()])
    files = {**manifest["files"], inputs.K1_ERRORS: rec}
    raw = build.json_bytes(dict(manifest, files=files))
    records = manifest_records(raw, frozen)
    if not inputs.K1_REQUIRED <= records.keys() or records != files:
        raise ValueError("Incomplete K1 manifest")
    return raw, records


def count_only(root, records, frozen, ids, excluded):
    """Run the builder's existing K1 coverage check, without loading AF into RAM."""
    events.read_error_table(root / inputs.K1_ERRORS, "Gfov")
    inputs.verify_complete_literature(root, records, g_edges=frozen.design["g_edges"])
    inputs.exclusion_ids(root, records, verify_ke=True)
    # CALB3ONLY, research/owner_answer_20261212_bin3_only.txt, "ohne bin 4 und bin 1 und 2".
    sources = inputs.unique(inputs.rows(root / "sources.parquet", ("source_id", "phot_g_mean_mag"),
                            esa_files=inputs.esa_pins("sources.parquet", records["sources.parquet"]["upstream"])))
    if not sources or not sources.keys() <= ids or any(
            g_bin(frozen.design["g_edges"], row["phot_g_mean_mag"]) != 3 for row in sources.values()):
        raise ValueError("Sources outside the screened Bin 3 pool")
    staged = SimpleNamespace(sources=sources, excluded=excluded)
    builder = build.Builder(root, frozen, {}, None)
    if not builder.k1_preflight(records, staged):
        raise ValueError(f"Incomplete published K1 projection: {builder.missing}")
    return builder.k1_coverage


def emit(out, raw, report):
    refuse_upload_root(out)
    if out.is_symlink() or out.resolve().parts[-len(Path(DEST).parts):] != Path(DEST).parts:
        raise ValueError(f"Output directory must end in {DEST}")
    out.mkdir(mode=0o700, exist_ok=False)
    # Manifest last. A partial write is never resumed in place.
    for name, body in ((build.REPORT, build.json_bytes(report)), (inputs.MANIFEST, raw)):
        with (out / name).open("xb") as stream:
            stream.write(body)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--staged", type=Path, required=True)
    parser.add_argument("--pins", type=Path, required=True)
    parser.add_argument("--pins-sha256", required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--inventory-only", action="store_true")
    mode.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    refuse_upload_root(args.out)
    root = args.staged
    pins = read_pins(args.pins.read_bytes(), args.pins_sha256)
    frozen = plan.read_plan()
    manifest, base = check_base(root, pins, frozen)
    summary = pool_summary(base)
    raw, records = attach(manifest, frozen)
    if args.inventory_only:
        print(json.dumps(dict(staging_bytes=sum(r["bytes"] for r in records.values()) + ROSTER.bytes
                              + pins[inputs.MANIFEST].bytes + pins[build.REPORT].bytes,
                              roster=asdict(ROSTER), assets=[
                                  {k: rec[k] for k in ("object", "generation", "bytes", "sha256")}
                                  for rec in records.values()]), sort_keys=True))
        return
    inputs.verify_files(root, records)
    ids, excluded = check_roster(root, base, frozen)
    coverage = count_only(root, records, frozen, ids, excluded)
    print(json.dumps(coverage, sort_keys=True, allow_nan=False), flush=True)
    # docs/K1_PUBLISHED_PROPOSAL.md, "fewer than 500 distinct eligible matches
    # gives INCONCLUSIVE". The input status never grants a comparison receipt.
    implication = None if coverage["minimum_matched_met"] else "INCONCLUSIVE"
    inputs.verify_files(root, records)
    report = dict(derivation="attach-k1", status=base["status"], plan_sha256=frozen.sha256,
                  g_edges=manifest["g_edges"], pool_size=base["pool_size"], **summary,
                  input_manifest_sha256=digest(raw), base_pins={k: asdict(p) for k, p in pins.items()},
                  pins_sha256=args.pins_sha256, base_context=base["context"], destination=DEST,
                  tool_sha256=inputs.digest(Path(__file__)), k1_published=coverage,
                  k1_count_floor_implication=implication,
                  ke_check="Integrated role pins and staged bytes only. Admission requires A8f.",
                  angle_method="No VariEpochFlags in A8m. Use the existing AF1 to AF9 fallback.",
                  checklist=["request", "merge report", "pool and exclusions", "complete manifest",
                             "staged hashes", "literature", "KE roles", "ESA Gfov", "K1 counts only"])
    emit(args.out, raw, report)
