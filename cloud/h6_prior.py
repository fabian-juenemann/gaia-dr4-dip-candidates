"""One RELEASE restart after SSO, with an independent, clean MPCORB seed."""
if __name__ == "__main__":
    from cloud.h6_prior import main

    raise SystemExit(main())

import hashlib
import json
import os
from pathlib import Path
import stat

from cat1 import candidates, fetch_routed, window_provenance
from cat1.fetch_esa_full import CloudStore, verify_object
from cloud import seed_run as seed
from tools.backup_manifest import refuse_upload_root

ROOT = Path(__file__).resolve().parents[1]
# H6P1F run_manifest.json, Box8 staged copy, 2026-12-11. Identity pins only.
PRIOR = seed.RUNS + "h6p1f-phase1r-20261211T105955.133402083Z-a5802c4f/out"
GENERATION = "1797009268701390"
MANIFEST = "1a6a60d529eb5ccb531ea56d7f1f4b81f497127041bced9ce2f82c0289d96720"
PRODUCER = "a5802c4fc99223cd229d68eacd6958a51cd2501a"
# research/h6a_launch_cmd.md, SEED_FROM row, "only to seed" the pair.
# Both SHA-256 values measured on Box8 /work/stage/movprb2/mpcorb/moving, 2026-12-11.
SEED = seed.RUNS + "mpcorb-seed-20261205T142708Z/out"
PAIR = {
    "MPCORB.DAT.gz": ("1796625374071329", "7f8b26e2feb28229c98b97ed4a3767aeaeb33cc5d409711918627253a89cf0d8"),
    "mpcorb.json": ("1796625374345445", "0674b0cee511d357292daf721d3cab59b619604ab5898feb9b9974a2ba7579bf"),
}
# P4 parent 084b5025e04774fcc20d2f610e04a826cb73b877. The P4 delta
# (egress and approval record) contains no producer below. Never import its permissions.
SOURCES = (
    *(f"cat1/{name}.py" for name in """
    __init__ ai_review artefact_tests calc_pos_al calibration_receipt campaign57k_inputs
    candidates config detector_replay dr4_binary dza_runlist dza_stage2 esa_gaps event_log
    events evaluate_review extract_packets fetch_bucket fetch_bulk fetch_dza fetch_esa
    fetch_esa_full fetch_routed literature_mappings mp_context novelty novelty_store
    recover_windows remark scan_law shortlist_scope source_astrometry tier_evidence tiers
    votable_inline window_provenance
    """.split()),
    "cloud/link_approval.py", "cloud/novelty_snapshot.py", "tools/_frozen_link_resolver.py",
    "tools/count_link_changes.py", "inputs/SHA256SUMS", "requirements-cloud.txt",
    "inputs/all57k_detector_generations.tsv", "inputs/legacy_windows.json",
)
SOURCE_SHA = "dbede3595fb1b4e01d9a6fb1a1af5beca14dc8b75705cacc8958ba3757ce7540"
# Positive list from the pinned inventory. No recursive prefix reads.
PRODUCTS = (
    *seed.CONTROL_LINK_FILES,
    "candidates/candidates.parquet", "candidates/event_provenance.parquet",
    "candidates/test4_reference.parquet", "candidates/summary.json",
    *(f"esa/{name}.parquet" for name in (*seed.ESA_SOURCE_PRODUCTS, "log", "sso", "source_astrometry")),
    "esa/source_astrometry.json", "esa/summary.json", "esa/seed.json", "esa/phot_batches.jsonl",
    f"esa/{seed.ESA_EVENT_LOG}", "novelty/snapshot_manifest.json",
    *(f"novelty/{name}.parquet" for name in ("sources", "log", "matches", "endpoints")),
    "events/lightcurve.parquet", "events/marked.parquet", "events/sources.parquet", "events/summary.json",
    "scan_law/angles.parquet", "scan_law/validation.json",
    "ai_review/12_ai_review_v1.csv", "ai_review/12b_ai_review_texts.jsonl", "ai_review/12c_ai_review_summary.json",
    "ai_review/dr4_binary.parquet", "ai_review/dr4_binary_summary.json", "ai_review/SHA256SUMS",
    "spice_stage.json",
)


def source_digest(read):
    hashes = {name: hashlib.sha256(read(name)).hexdigest() for name in SOURCES}
    return hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()


def require_producers(root):
    if source_digest(lambda name: (root / name).read_bytes()) != SOURCE_SHA:
        raise ValueError("H6P1F upstream producer mismatch")


def require_destination(data):
    # technical: cloud/startup.sh supplies separate absolute trees. Only rebuild.sh publishes.
    out = Path(os.environ["WORK_OUT"])
    refuse_upload_root(data)
    if data != data.resolve() or out != out.resolve() or out.is_relative_to(data):
        raise ValueError("unsafe H6 destination or WORK_OUT")
    seed.require_absent(data)
    return out


def preflight(prior, seed_from, work_sha, data):
    if prior != PRIOR or seed_from != SEED:
        raise ValueError("H6P1F_FROM and SEED_FROM must identify H6P1F and the frozen MPCORB seed")
    if not seed.COMMIT_OID_RE.fullmatch(work_sha) or work_sha == PRODUCER:
        raise ValueError("expected a new WORK_CODE_SHA")
    out = require_destination(data)
    require_producers(ROOT)
    return out


def inventory(raw):
    if hashlib.sha256(raw).hexdigest() != MANIFEST:
        raise ValueError("H6P1F manifest SHA mismatch")
    doc = seed.require_release_manifest_bytes(raw, source=PRIOR)
    if doc["commit_sha"] != PRODUCER:
        raise ValueError("H6P1F producer mismatch")
    files = doc["files"]
    proofs = [name for name in files if name.startswith("esa/bucket_provenance/")]
    if not proofs or not set(PRODUCTS) <= files.keys():
        raise ValueError("incomplete H6P1F inventory")
    return {name: files[name] for name in (*PRODUCTS, *proofs)}


def check_file(path, meta):
    seed.reject_symlink(path)
    if path.stat().st_size != meta["bytes"] or seed.calibration_receipt.file_sha256(path) != meta["sha256"]:
        raise ValueError(f"H6P1F digest/size mismatch for {path.name}")


def validate(stage, files, spice, runlist):
    for name, meta in files.items():
        check_file(stage / name, meta)
    prior = json.loads((stage / "spice_stage.json").read_bytes())
    for key in ("run_class", "status", "verified_files", "de440s_sha256", "spice_receipt_sha256", "gaia_flp_sha256"):
        if prior[key] != spice[key]:
            raise ValueError("SPICE staging differs from H6P1F")
    seed.link_approval.require_saved_decision(*(stage / name for name in seed.CONTROL_LINK_FILES),
                                             repo=Path.cwd(), code_root=ROOT)
    proofs = {f"esa/{name}": sha for name, sha in seed.provenance_manifests(stage / "esa/log.parquet")}
    if not proofs or proofs != {k: v["sha256"] for k, v in files.items() if k.startswith("esa/bucket_provenance/")}:
        raise ValueError("H6P1F routed proof mismatch")
    _, summary = seed._verify_stage1_provenance(stage)
    verified, members = candidates.load_verified_runlist(runlist)
    if summary["runlist_sha256"] != verified.sha256 or summary["roster_mode"] != candidates.ROSTER_RUNLIST:
        raise ValueError("H6P1F run list mismatch")
    rows = candidates.parquet_rows(stage / "candidates/candidates.parquet", candidates.CANDIDATE_SCHEMA)
    ids, _ = candidates.split_roster_ids(rows, require_origin_flags=True)
    if ids != members.keys() or any(row[k] != v for row in rows for k, v in members[row["source_id"]].items()):
        raise ValueError("H6P1F roster differs from frozen run list")
    window_provenance.require_candidates(stage, rows)


def check_pair(folder):
    for name, (_, sha) in PAIR.items():
        seed.reject_symlink(folder / name)
        if seed.calibration_receipt.file_sha256(folder / name) != sha:
            raise ValueError("MPCORB seed digest mismatch")
    seed._verify_mpcorb_snapshot_pair(*(folder / name for name in seed.MPCORB), PAIR["MPCORB.DAT.gz"][1])


def restore(data, work_sha, spice):
    require_destination(data)
    executable = seed.gcloud()
    bucket = CloudStore(executable=executable)
    pin = bucket.observe(f"{PRIOR}/{seed.RUN_MANIFEST_NAME}", GENERATION)
    if pin.size > seed.PHASE1_MANIFEST_MAX_BYTES:
        raise ValueError("H6P1F manifest exceeds limit")
    files = inventory(verify_object(pin, pin, read=bucket.stream))
    with fetch_routed.private_workspace(data, prefix="h6-prior-") as directory:
        stage = Path(directory) / "data"
        for name in files:
            path = stage / name
            path.parent.mkdir(parents=True, exist_ok=True)
            if not seed.copy_part(executable, f"{PRIOR}/{name}", path):
                raise ValueError(f"missing H6P1F product {name}")
        validate(stage, files, spice, Path(os.environ["RUN_SCRATCH_ROOT"]) / "runlist_20261207.parquet")
        # Keep the new stage report. The old one contains prior worker scratch paths.
        (stage / "spice_stage.json").rename(Path(directory) / "prior_spice.json")
        moving = stage / "moving"
        moving.mkdir()
        for name, (generation, _) in PAIR.items():
            if not seed.copy_part(executable, f"{SEED}/moving/{name}#{generation}", moving / name):
                raise ValueError("missing pinned MPCORB seed")
        check_pair(moving)
        record = dict(scope="before_moving", seed_from=PRIOR, prior_commit_sha=PRODUCER,
                      manifest_sha256=MANIFEST, manifest_generation=GENERATION, work_code_sha=work_sha,
                      producer_files_sha256=SOURCE_SHA, verified=files, mpcorb_seed=SEED, mpcorb_files=PAIR)
        receipt = stage / "seed_moving"
        receipt.mkdir()
        (receipt / "seed.json").write_text(json.dumps(record, sort_keys=True, indent=2) + "\n")
        require_destination(data)
        # Atomic rename on the shared /work filesystem. A cross-device move fails closed.
        stage.rename(data)
    print(f"H6P1F verified {len(files)} products before moving, producer {PRODUCER}, current {work_sha}", flush=True)


def main():
    import sys

    env = os.environ
    data = Path(env["REBUILD_DATA_ROOT"])
    if env["RUN_CLASS"] != "RELEASE" or sys.argv[1:] not in (["moving"], ["--check"]):
        raise ValueError("H6P1F requires RELEASE moving")
    work_sha = env["WORK_CODE_SHA"]
    out = preflight(env["H6P1F_FROM"], env["SEED_FROM"], work_sha, data)
    if sys.argv[1:] == ["--check"]:
        if out.is_symlink() or (out.exists() and any(out.iterdir())):
            raise ValueError("H6P1F requires fresh output")
    else:
        # technical: same regular-file and link policy as tools.backup_manifest.output_inventory.
        report = out / "spice_stage.json"
        info = report.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("non-regular or linked SPICE report")
        restore(data, work_sha, json.loads(report.read_bytes()))
