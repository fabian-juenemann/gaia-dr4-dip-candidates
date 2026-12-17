"""Private stage 1 transfer. No alternative entry to the historical tiers CLI.

Called only from the registered release rebuild after a pinned moving restart.
The outside digests are retained by that rebuild shell, never read from a
checkpoint as authority. No external service, query, draw or model call here.
"""
if __name__ == "__main__":
    from cloud.scoring_run import main
    raise SystemExit(main())

import argparse
import base64
import hashlib
import json
import math
import os
from pathlib import Path
import tarfile

from cat1 import artefact_tests, calibration_receipt as cr, controls as c, scoring_checkpoint as save
from cat1 import scoring_handoff as hand, scoring_individual as third, scoring_join as join
from cat1 import scoring_trial as trial, tiers
from cat1.scoring_pair import _check, _digest
from tools import backup_upload as upload, run_class


def _context(args):
    # Same release proof and CCD decision required by cloud/rebuild.sh.
    repo = Path(__file__).resolve().parents[1]
    run_class.require_ccd_rule_decided()
    ledger = run_class.verify_release_ledger(repo)
    data = args.data
    root = Path(os.environ["RUN_SCRATCH_ROOT"])
    hand._private(root)
    _check((os.environ["RUN_CLASS"], os.environ["REBUILD_FROM_MOVING"]) == ("RELEASE", "1")
           and tiers._resolve_cli_run_class(data, "RELEASE") == "RELEASE"
           and data == Path(os.environ["REBUILD_DATA_ROOT"]) == data.resolve(strict=True)
           and os.environ.get("REBUILD_FROM_CONTROLS", "0") == "0", "wrong scoring context")
    _check(run_class.COMMIT_OID_RE.fullmatch(os.environ["WORK_CODE_SHA"])
           and cr._is_hex64(os.environ["SEED_MANIFEST_SHA256"]), "missing run identity")
    runlist = root / "runlist_20261207.parquet"
    verified, members = join.candidates.load_verified_runlist(runlist)
    _check(len(members) == tiers.RELEASE_RUNLIST_COUNT and len(verified.candidates) == tiers.RELEASE_FIXED_COUNT,
           "release roster required")
    directory = root / "tier_calibration"
    def read(name, pin):
        path = tiers._check_regular_file(directory / name, name)
        raw = path.read_bytes()
        _check(hashlib.sha256(raw).hexdigest() == os.environ[pin], "changed calibration input")
        return raw
    raw = read("per_bin.json", "CALIBRATION_PER_BIN_SHA256")
    # This file is the separately pinned approval. The embedded-approval ban
    # applies to the calibration payloads inside admit_calibration_receipt.
    detached = run_class._loads_strict(read("approval.json", "CALIBRATION_APPROVAL_SHA256"))
    pin = dict(uri=os.environ["CALIBRATION_URI"], sha256=os.environ["CALIBRATION_SHA256"])
    receipt = cr._colour_receipt(tiers.admit_calibration_receipt(
        data=data, per_bin=raw, detached_approval=detached, expected_pin=pin))
    tiers._require_individual_scope(receipt)
    record = tiers._check_regular_file(args.g7_record, "G7")
    _check(record == Path(os.environ["GAIA_G7_RECORD"]), "different G7 record")
    identity = dict(commit=os.environ["WORK_CODE_SHA"], ledger=_digest(ledger),
                    seed=os.environ["SEED_MANIFEST_SHA256"], g7=cr.file_sha256(record),
                    calibration=pin, per_bin=receipt.per_bin_sha256, approval=os.environ["CALIBRATION_APPROVAL_SHA256"],
                    runlist=verified.sha256, code=third.code_sha256())
    return root / "individual", runlist, sorted(members), raw, receipt, identity


def _emit(pin):
    # technical: descriptor 3 is a dedicated return channel to the parent
    # shell. Diagnostics on standard streams cannot stand in for a pin.
    _check(cr._is_hex64(pin) and os.write(3, pin.encode("ascii")) == len(pin), "receipt delivery failed")


def _destination(label):
    import re
    # technical: cloud/startup.sh uses job, UTC timestamp and the source commit suffix.
    _check(run_class.COMMIT_OID_RE.fullmatch(os.environ["WORK_CODE_SHA"]), "invalid command identity")
    prefix = os.environ["HORIZONS_REPLY_CHECKPOINT_PREFIX"]
    attempt, marker = prefix.rsplit("/", 1)
    _check(marker == "checkpoints" and re.fullmatch(
        r"v1_release/runs/h6-phase2-[A-Za-z0-9._-]+/[A-Za-z0-9._-]+-[0-9]{8}T[0-9]{6}\.[0-9]{9}Z-[a-f0-9]{8}",
        attempt) and attempt.endswith("-" + os.environ["WORK_CODE_SHA"][:8]),
        "invalid private checkpoint destination")
    # K3FEN, owner_answer_20261213zb_k3fen.txt. One claim across every
    # attempt and reader for this fixed campaign. Only a fresh write may win.
    if label == "claim":
        return upload.release_prefix(f"{upload.BUCKET}/v1_release/scoring/k3fen-h6p1g/claim.tar")
    _check(label in ("projection", "windows", "scored-positive", "scored-negative", "outcomes", "classes"),
           "invalid private checkpoint label")
    return upload.release_prefix(f"{upload.BUCKET}/{attempt}/scoring/{label}.tar")


def _archive(label, paths):
    from cat1.fetch_esa_full import CloudStore

    uri = _destination(label)
    _check(paths and type(paths) is dict, "empty archive")
    md5, digest = hashlib.md5(), hashlib.sha256()
    size = 0

    sent = False
    def send(sink):
        nonlocal sent
        _check(not sent, "repeated archive stream")
        sent = True
        class Checked:
            def write(self, block):
                nonlocal size
                _check(sink.write(block) == len(block), "checkpoint short write")
                md5.update(block)
                digest.update(block)
                size += len(block)
                return len(block)
        with tarfile.open(fileobj=Checked(), mode="w|", format=tarfile.PAX_FORMAT) as stream:
            for name, path in sorted(paths.items()):
                _check(name and not name.startswith("/") and ".." not in name.split("/")
                       and path.resolve(strict=True) == path, "indirect archive input")
                info = tarfile.TarInfo(name)
                info.size = tiers._check_regular_file(path, name).stat().st_size
                # technical: private files, no host account names or timestamps.
                info.mode = 0o600
                with path.open("rb") as src:
                    stream.addfile(info, src)
                    _check(not src.read(1), "changed archive input")
    executable = upload.gcloud()
    upload.upload_stream(executable, uri, send)
    obj = CloudStore(executable=executable).observe(uri)
    _check(sent and size > 0 and obj.uri == uri and obj.size == size and str(obj.generation).isdigit()
           and int(obj.generation) > 0 and obj.md5 == base64.b64encode(md5.digest()).decode("ascii"),
           "checkpoint upload mismatch")
    print("SCORE checkpoint", label, obj.generation, size, digest.hexdigest(), flush=True)


def _prior(path, expected):
    _check(cr._is_hex64(expected), "external receipt pin missing")
    raw = save._regular(path).read_bytes()
    _check(hashlib.sha256(raw).hexdigest() == expected, "changed external receipt")
    item = save._unpack(json.loads(raw))
    _check(save._encode(item) == raw, "different encoding")
    return item


def _compute(args, root, runlist, ids, raw, receipt, identity):
    data = args.data
    # technical: no previous selection, branches or recovered file is admitted here.
    root.mkdir(mode=0o700)
    hand._private(root)
    for name in ("tests", "controls", "tiers", "tables"):
        _check(not (data / name).exists() and not (data / name).is_symlink(), "prior result present")
    artefact_tests.run(data, run_class="RELEASE", per_bin=raw, comparison_receipt=receipt, g7_record_path=args.g7_record)
    print("SCORE source tests complete", flush=True)
    producer = _digest(cr.check_colour_producer(data, receipt))
    result = third._project_three(data, runlist, receipt, identity["code"], producer,
                                  run_class="RELEASE", g7_record_path=args.g7_record)
    print("SCORE three rules", len(result[1]), flush=True)
    comparison = result[0]["comparison_sha256"]
    pin = hand.checkpoint(root / "sources", result)
    del result
    result = hand.read_projection(root / "sources", pin)
    policy = hand.preselection(data, result, receipt=receipt, roster=ids, expected_code_sha256=identity["code"],
        expected_producer_sha256=producer, expected_comparison_sha256=comparison)
    seq = hand.public_sequence(x["tier"] for x in result[1])
    evidence = hand.disclosure(root / "per_source.jsonl", result)
    doc = dict(identity=identity, producer=producer, comparison=comparison, selected=policy,
               per_source=evidence,
               projection=pin, public_sequence=seq)
    seal = trial._write(root / "selected", doc)
    _archive("projection", {"projection": root / "sources/projection", "complete": root / "sources/complete",
                            "selected": root / "selected", "per_source.jsonl": root / "per_source.jsonl"})
    print("SCORE ready before controls", seal, flush=True)
    return seal


def _restore(args, root, ids, receipt, identity, seal):
    hand._private(root)
    doc = _prior(root / "selected", seal)
    _check(doc["identity"] == identity, "wrong execution for checkpoint")
    result = hand.read_projection(root / "sources", doc["projection"])
    policy = hand.preselection(args.data, result, receipt=receipt, roster=ids, expected_code_sha256=identity["code"],
        expected_producer_sha256=doc["producer"], expected_comparison_sha256=doc["comparison"])
    _check(policy == doc["selected"] and doc["public_sequence"] == hand.public_sequence(x["tier"] for x in result[1]),
           "changed design or projection")
    hand.disclosure(root / "per_source.jsonl", result, expected=doc["per_source"])
    return result, policy, doc


def _claim(root, selected, replay):
    _check(cr._is_hex64(selected) and cr._is_hex64(replay.pin), "missing campaign proof")
    # technical: fresh SHA-256-sized nonce also detects a silent skipped copy.
    # An interrupted or unverified claim is final. No retry or replacement.
    path = root / "claim"
    proof = dict(selected=selected, proof_sha256=replay.pin, attempt=_destination("windows"),
                 nonce=os.urandom(hashlib.sha256().digest_size).hex())
    pin = trial._write(path, proof)
    _archive("claim", {"claim": path})
    _check(_prior(path, pin) == proof, "claim changed")
    return pin


def _control(args, root, ids, receipt, raw, identity):
    result, policy, _ = _restore(args, root, ids, receipt, identity, args.pin)
    _check(not c.check_stage2_sources() and c.fetch_routed.configured() is not None, "missing bucket route")
    maximum, bulk, scan_max = (v*c.esa.GB for v in (args.max_gb, args.bulk_max_gb, args.scan_law_max_gb))
    _check(all(math.isfinite(v) and v >= 0 for v in (maximum, bulk, scan_max)) and maximum >= 1
           and args.workers >= 1, "invalid acquisition budget")
    prefix = c.fetch_bulk.release_prefix(args.bucket_prefix)
    work = root / "evidence"
    from cat1.h6_private import Replay
    replay = Replay(args.data)
    claim = _claim(root, args.pin, replay)
    def archive(label, files):
        evidence = _prior(root / "claim", claim)
        _check(evidence["selected"] == args.pin and evidence["proof_sha256"] == replay.pin
               and evidence["attempt"] == _destination("windows"), "different control attempt")
        _archive(label, files)
    status = trial.run(args.data, c.esa.Client(int(maximum)), prefix, int(bulk), "de440s", args.workers,
        scan_law_bytes=int(scan_max), g7_record_path=args.g7_record,
        result=result, design=policy, receipt=receipt, per_bin=raw, run_class="RELEASE",
        work=work, archive=archive, replay=replay, claim=claim)
    if status != 0:
        raise ValueError(f"incomplete controls (status {status}), preserve missing slots and measurements")
    stamp = trial._write(root / "control", dict(selected=args.pin, claim=claim, evidence=cr.file_sha256(work / "complete"),
        summaries={k: cr.file_sha256(args.data / "controls" / k / "summary.json") for k in c.KINDS}))
    _emit(stamp)
    return status


def _publish_tiers(args, root, runlist, ids, receipt, identity):
    checked = _prior(root / "control", args.pin)
    work = root / "evidence"
    doc = _prior(work / "complete", checked["evidence"])
    claim = _prior(root / "claim", checked["claim"])
    _check(claim["selected"] == checked["selected"] and claim["attempt"] == _destination("windows")
           and claim["proof_sha256"] == doc["offline_control_proof"]["proof_sha256"]
           == os.environ["H6NACH_RECEIPT_SHA256"], "other campaign claim")
    result, policy, selection = _restore(args, root, ids, receipt, identity, checked["selected"])
    placed = _prior(work / "placements", doc["placements_sha256"])
    _check(placed["claim_sha256"] == checked["claim"] and doc["status"] == 0
           and doc["comparison_sha256"] == selection["comparison"]
           and placed["digests"] == trial._hashes(args.data) and placed["policy"] == policy,
           "stale control evidence")
    for kind in c.KINDS:
        summary = args.data / "controls" / kind / "summary.json"
        counts, pin = tiers._parse_json_obj(tiers._check_regular_file(summary, kind).read_bytes(), kind)
        _check(counts["complete"] is True and pin == checked["summaries"][kind]
               and counts["placements_sha256"] == doc["placements_sha256"]
               and counts["comparison_sha256"] == cr.file_sha256(work / kind) == doc["comparison_files_sha256"][kind],
               "cohort changed before tiers")
    pins = hand.forward(args.data, result, receipt=receipt, run_class="RELEASE", runlist=runlist,
                        expected_comparison_sha256=selection["comparison"])
    print("SCORE tiers", len(ids), pins["sha256sums_sha256"], flush=True)
    return trial._write(root / "tiers", dict(identity=identity, tiers_pin=pins["sha256sums_sha256"],
        expected_classes=selection["public_sequence"], expected_size=len(ids), per_source=selection["per_source"]))


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    cli.add_argument("phase", choices=("project", "controls", "tiers", "tables"))
    cli.add_argument("--data", type=Path, required=True)
    cli.add_argument("--g7-record", type=Path, required=True)
    cli.add_argument("--pin")
    cli.add_argument("--bucket-prefix")
    cli.add_argument("--max-gb", type=float)
    cli.add_argument("--bulk-max-gb", type=float)
    cli.add_argument("--scan-law-max-gb", type=float)
    cli.add_argument("--workers", type=int)
    args = cli.parse_args(argv)
    _check((args.pin is None) == (args.phase == "project"), "unexpected or missing transfer pin")
    root, runlist, ids, raw, receipt, identity = _context(args)
    if args.phase == "project":
        _emit(_compute(args, root, runlist, ids, raw, receipt, identity))
    elif args.phase == "controls":
        return _control(args, root, ids, receipt, raw, identity)
    elif args.phase == "tiers":
        _emit(_publish_tiers(args, root, runlist, ids, receipt, identity))
    else:
        doc = _prior(root / "tiers", args.pin)
        _check(doc.pop("identity") == identity and doc["expected_size"] == len(ids), "wrong class scope")
        per_source = doc.pop("per_source")
        _check(cr.file_sha256(save._regular(root / "per_source.jsonl")) == per_source,
               "changed evidence before class handoff")
        proof = hand.verify_tables(args.data, **doc)
        proof["per_source_sha256"] = per_source
        trial._write(root / "classes", proof)
        _archive("classes", {n: root / n for n in ("selected", "claim", "control", "tiers", "classes", "per_source.jsonl")})
        print("SCORE complete", proof["count"], proof["sequence_sha256"], flush=True)
