"""Write the A8f calibration approval block and its deputy record, or refuse (r605 F3, F4, F5, F6).

Usage (from any directory; REPO is a clean checkout of the launch head):

    python -B -m tools.a8f_fill REPO BUILD_REPORT_JSON INPUTS_JSON "YYYY-MM-DD HH:MM" \
        --a8m-report A8M_BUILD_REPORT --zka-report ZKA_COMPLETE_JSON --h3-result H3_FILE \
        --precheck-review PRECHECK_FILE --precheck-review-id r605 \
        --model claude-opus-5-5 --model-version "Opus 5.5" --effort high \
        --deputy-writer orchestrator --rationale "..."

BUILD_REPORT_JSON is build_report.json of the FINAL pool run (A8m2), INPUTS_JSON its inputs.json, the time is the
owner-local time of writing (docs/CALIBRATION_PLAN.md:414). K1 is always switched on (K-K1 = (a),
research/owner_answer_20261209_page_o.txt). Every check runs before any write; any mismatch, missing pool run
report, missing or changed owner record, or an existing block or record exits 2 and writes nothing.

For release v1.0.0 stage 1, use REPO INPUTS_JSON "YYYY-MM-DD HH:MM" --stage1-no-ka --a8m-report A8M_BUILD_REPORT
with the other evidence arguments above, except --zka-report. Do not supply the A8m2 positional report.
INPUTS_JSON is then the A8m manifest. The deputy record pins ZKADEC3 and reports KA as NOT_CALIBRATED.

The Fable pre-check file must hold the line "VERDICT: pass" (every VERDICT line must be pass) and the line
"H3_PASSED sha256=<64 hex>" whose hex is the SHA-256 of the given H3 result file (r623 F1). A rebuild failure
summary requires both --h3-calibration-boundary-* flags and the exact KP3 (b) log. KP3 goes in the deputy record.
The ZKA complete.json inputs.pool pin must equal the corresponding A8m2 upstream_reads pin (r623 F3).

On success it first appends the block to REPO/docs/CALIBRATION_PLAN.md (not committed), then writes
REPO/research/a8f_deputy_record_<UTC YYYYMMDD>.json (the hard-rule record: model, version, effort, time, rationale).
Recovery of a failed run (crash, kill or full disk between or during the two writes): restore the plan with
`git checkout -- docs/CALIBRATION_PLAN.md`, delete a partial research/a8f_deputy_record_*.json if one exists (it
is uncommitted output of this run), and run the tool again; it refuses while either file is not in its prior state.
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.a8f_fill import main

    raise SystemExit(main())

import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

from cat1.fetch_routed import private_workspace

PLAN_REL = "docs/CALIBRATION_PLAN.md"
K1_PROPOSAL_REL = "docs/K1_PUBLISHED_PROPOSAL.md"
# The pending plan: frozen plan plus Q1, D11 and D12b amendments (cat1/calibration/plan.py pins each segment).
PENDING_PLAN_SIZE = 39_315
PENDING_PLAN_SHA256 = "4a33cc4ee197fff4ce4565a5b0a5900a046583993f1609bf503f0cd9bf5d56fb"
RECORD_SCHEMA = "a8f_deputy_record_v1"
K1_ON = "true"  # K-K1 = (a), research/owner_answer_20261209_page_o.txt; the only K1 value this tool writes
RECORD_GLOB = "a8f_deputy_record_*.json"
# Owner records the block and the record rest on (r605 section 2 and F6); bytes pinned by SHA-256.
OWNER_SOURCES = (
    ("A8p/K-K1/K-P", "research/owner_answer_20261209_page_o.txt",
     "142f558d96556bd65b8b0c87158012bf6712ee687fe3ec8ae12e818b27239101"),
    ("A8f", "research/owner_answer_20261209_a8f_orchestrator_writes.txt",
     "d9542c8183656235dfef5b9fc413297621394320da664bb856c792a990adebf1"),
    ("A8f-deputy (C63)", "research/owner_answer_20261209_a8f_fable_deputy.txt",
     "92aefb7f46f0e7730670eb1923619c6eaf6c8753726a75a6c5f10609c7d7b6fe"),
    ("ZKA-random", "research/owner_answer_20261209_zka_owner_random.txt",
     "4d7513276169bdc00034cd0dfcf8de24b84876ab7db34cef81fee63462d7d3a1"),
    ("ZKA-eur", "research/owner_answer_20261209_zka_eur_ceiling.txt",
     "103545afb2f93b402cbb6c0c9a78073cae2c8acfd7089b8434eaf02218497c17"),
)
# Rule 28: ZKADEC3 (d), owner record opened at the ZKADEC3 answer, recorded 2026-12-11T10:14:31Z:
# "Option (d) (a) jetzt für Stufe 1, (c) parallel für Stufe 2". Chosen after seeing DR4 data.
# No literature source found (2026-12-11, checked PREREGISTRATION and CALIBRATION_PLAN); this is a release decision.
STAGE1_OWNER = ("research/owner_answer_20261211_zka3.txt",
                "c921d7b89a1ea94974dfa492850cc0f9ec2eb124b20a609be87e70023cd6dab9")
STAGE1_KA_STATUS = "NOT_CALIBRATED"  # ZKADEC3 question and answer; no unrun KA result may be inferred.
# technical: distinct schema dispatches to ZKADEC3 validation; it does not select a scientific result.
STAGE1_SCHEMA = "a8f_deputy_record_stage1_v1"
POOL_READY = ("READY", "READY_FOR_APPROVAL")  # tools/build_calibration_inputs.py:2693-2701
SHA = re.compile(r"[0-9a-f]{64}")
STAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}")
UTC = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")
# r623 F1: the Fable pre-check binds its pass to the exact H3 file. H3 has no JSON status; the H3 probe is a
# cloud/rebuild.sh PROBE run whose only failure summary is the text line written at cloud/rebuild.sh:804.
H3_TOKEN = re.compile(r"^H3_PASSED sha256=([0-9a-f]{64})$", re.M)
VERDICT_LINE = re.compile(r"^VERDICT:[ \t]*(\S*)", re.M)
H3_FAILED = "run summary: failed_step="
# KP3 option (b), 2026-12-11, owner answer at "Reading": "H3 passed up to the calibration boundary".
# Chosen after seeing DR4 data. The answer names the exact H3 log digest and summary line.
H3_BOUNDARY_OWNER = ("research/owner_answer_20261211_kp3_h3_boundary.txt",
                     "572d6e18f6b7a19ac530bf573b1bad2e7d936cd9874ba97158710a94b86c4a77")
H3_BOUNDARY_READING = "H3 passed up to the calibration boundary (owner KP3 = b)"
# research/owner_answer_20261211_kp3_h3_boundary.txt, "Reading" (2026-12-11, chosen after seeing DR4 data),
# names the log SHA-256 and line 738. research/a8fh3b_report.md, "Evidence and rule 28", records the size and range,
# and cloud/startup.sh:192 writes "$target/job.log" for the named run.
H3_BOUNDARY_EVIDENCE = {
    "log_gs_path": ("gs://your-gcs-bucket/v1_release/probe_runs/h3p-probe-rehearsal2c/"
                    "h3p-probe-rehearsal2c-20261209T023957.821066378Z-ea042f00/job.log"),
    "log_sha256": "9eedc2bdb8438ee54e9f9fe55171a62393a4dec8029bf4af79f16d1070af90b4",
    "log_size_bytes": 17_940_376,
    "failed_step": "controls",
    "evidence_line_range": [312, 738],
}
# No scientific threshold is introduced. These literals are the rebuild and controls log protocol.
# The summary is printed by cloud/rebuild.sh:801-805 (ea042f00:485-489).
H3_SUMMARY_LINE = re.compile(r"^run summary:[^\n]*$", re.M)
H3_SUMMARY_FIELDS = re.compile(r"run summary: failed_step=(\S+) failed_steps=(\S+) exit_code=(\S+)")
# cloud/rebuild.sh:779-784, using the UTC timestamp format from date in that function.
H3_STEP_LINE = re.compile(r"^== [0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z (\S+)$", re.M)
# Full, unseeded rebuild path in cloud/rebuild.sh:943,969,1014-1107,1118-1181,1205,1213.
# Steps without explicit exits advance only on success (set -Eeuo pipefail at :17, ERR trap at :836).
H3_BOUNDARY_STEPS = (
    "tests", "legacy", "packets", "link_preflight", "candidates", "detector_replay", "esa",
    "packet_comparison", "novelty_source", "esa_bulk", "dza", "events", "scan_law", "ai_review",
    "sso", "moving", "artefacts", "controls",
)
# cloud/rebuild.sh:794-805. Test, ESA, SSO, novelty, scan-law and enabled replay are checked by
# :965,1112-1115,1178,1137,1158,1101 respectively. DZA is checked at :1148 and was an empty
# stop point in ea042f00:cloud/rebuild.sh:708-709; optional replay can be skipped at :1102-1104.
# The failure exits before any later step can set its exit code (:805,1220-1225).
H3_STATUS_LINE = re.compile(r"^== failed at step controls(?:, [^\n]*)?$", re.M)
H3_STATUS_FIELDS = (
    ("test exit code", ("0",)),
    ("ESA exit codes", ("0 not run 0",)),
    ("DZA exit code", ("0", "not run")),
    ("detector replay exit code", ("0", "not run")),
    ("novelty exit code", ("0",)),
    ("scan-law exit code", ("0",)),
    ("controls exit code", ("3",)),
    ("training_set exit code", ("not run",)),
    ("inject exit code", ("not run",)),
    ("features exit code", ("not run",)),
    ("classifier exit code", ("not run",)),
    ("practice exit code", ("not run",)),
)
# cat1/calibration_receipt.py:358 (ea042f00:237); cat1/controls.py:1047-1050 (ea042f00:624-627).
H3_CONTROLS_ERROR = "ValueError: Rule-based classes require a pinned calibration receipt with g_coverage."
FILE_REF_KEYS = {"name", "sha256"}
RECORD_KEYS = {
    "schema", "model", "model_version", "effort", "deputy_writer", "utc_time", "owner_approval_local", "rationale",
    "fable_precheck_review", "owner_sources", "input_manifest_sha256", "plan_sha256_before", "plan_sha256_after",
    "plan_append_sha256", "k1_reproduction_approved", "k1_reproduction_criterion", "k1_proposal_sha256",
    "k1_status", "h3_result", "pool_reports", "tool_sha256",
}


class Refused(Exception):
    """A precondition failed; nothing was written."""


def sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def file_ref(path: Path) -> dict:
    # Only the base name: box paths carry user names and must not reach the public repo.
    return dict(name=path.name, sha256=sha256(path.read_bytes()))


def utc_now() -> str:
    return subprocess.run(["date", "-u", "+%Y-%m-%dT%H:%M:%SZ"], check=True, capture_output=True,
                          text=True).stdout.strip()


def build_block(stamp: str, manifest_sha256: str, k1_proposal_sha256: str) -> bytes:
    """The canonical LF-only r605 block, including the published K1 criterion pin."""
    from cat1.calibration import K1_PUBLISHED_CRITERION
    block = (f"\n## Calibration owner approval\n\nOwner approval: {stamp}\n"
             f"input_manifest_sha256: {manifest_sha256}\nk1_reproduction_approved: {K1_ON}\n"
             f"k1_reproduction_criterion: {K1_PUBLISHED_CRITERION} sha256={k1_proposal_sha256}\n")
    return block.encode("utf-8")


def stage1_owner_ref() -> dict:
    rel, digest = STAGE1_OWNER
    return dict(name=rel, sha256=digest)


def validate_record(record: dict, *, repo: Path | None = None) -> None:
    """Validate the deputy JSON and any additional owner pins required by its path."""
    from cat1.calibration import K1_PROPOSAL_SHA256, K1_PUBLISHED_CRITERION

    def ref(value, what):
        if not isinstance(value, dict) or set(value) - {"id"} != FILE_REF_KEYS or not SHA.fullmatch(
                str(value.get("sha256"))) or not isinstance(value["name"], str) or not value["name"]:
            raise ValueError(f"{what} must name a file and its SHA-256")

    if not isinstance(record, dict):
        raise ValueError("A8f deputy record keys or schema differ")
    stage1 = record.get("schema") == STAGE1_SCHEMA
    expected_keys = RECORD_KEYS | {"stage1_owner_decision", "ka_status"} if stage1 else RECORD_KEYS
    if "h3_calibration_boundary" in record:
        expected_keys = expected_keys | {"h3_calibration_boundary"}
    if set(record) != expected_keys or record["schema"] not in (RECORD_SCHEMA, STAGE1_SCHEMA):
        raise ValueError("A8f deputy record keys or schema differ")
    for key in ("model", "model_version", "effort", "deputy_writer", "rationale"):
        if not isinstance(record[key], str) or not record[key].strip():
            raise ValueError(f"A8f deputy record needs a non-empty {key}")
    if not UTC.fullmatch(str(record["utc_time"])) or not STAMP.fullmatch(str(record["owner_approval_local"])):
        raise ValueError("A8f deputy record needs utc_time YYYY-MM-DDTHH:MM:SSZ and the block's local time")
    ref(record["fable_precheck_review"], "fable_precheck_review")
    if not str(record["fable_precheck_review"].get("id", "")).strip():
        raise ValueError("fable_precheck_review needs an id")
    ref(record["h3_result"], "h3_result")
    if "h3_calibration_boundary" in record:
        boundary = record["h3_calibration_boundary"]
        if (not isinstance(boundary, dict)
                or boundary != dict(H3_BOUNDARY_EVIDENCE, reading=H3_BOUNDARY_READING,
                                    owner_answer=boundary.get("owner_answer"))
                or boundary["log_sha256"] != record["h3_result"]["sha256"]):
            raise ValueError("H3 calibration boundary record must name the KP3 reading and pin the H3 result")
        owner = boundary["owner_answer"]
        ref(owner, "h3_calibration_boundary.owner_answer")
        if repo is None:
            raise ValueError("H3 calibration boundary verification requires repo to read the pinned owner answer")
        try:
            h3_boundary_owner_ref(repo.resolve(), owner["name"], owner["sha256"])
        except Refused as exc:
            raise ValueError(str(exc)) from exc
    pool_keys = {"a8m"} if stage1 else {"a8m", "a8m2", "zka"}
    if not isinstance(record["pool_reports"], dict) or set(record["pool_reports"]) != pool_keys:
        raise ValueError(f"pool_reports must hold exactly {', '.join(sorted(pool_keys))}")
    for name, value in record["pool_reports"].items():
        ref(value, f"pool_reports.{name}")
    expected = [dict(id=i, name=f, sha256=s) for i, f, s in OWNER_SOURCES]
    if record["owner_sources"] != expected:
        raise ValueError("owner_sources must list the pinned owner records")
    for key in ("input_manifest_sha256", "plan_sha256_before", "plan_sha256_after", "plan_append_sha256",
                "tool_sha256"):
        if not SHA.fullmatch(str(record[key])):
            raise ValueError(f"{key} must be a lowercase SHA-256")
    if record["plan_sha256_before"] != PENDING_PLAN_SHA256:
        raise ValueError("plan_sha256_before must be the pending plan")
    if (record["k1_reproduction_approved"] is not True or record["k1_reproduction_criterion"] != K1_PUBLISHED_CRITERION
            or record["k1_proposal_sha256"] != K1_PROPOSAL_SHA256 or record["k1_status"] != "AUTHORIZED"):
        raise ValueError("K1 must be on (K-K1 = (a)) with the pinned criterion and status AUTHORIZED")
    if stage1:
        if record["ka_status"] != STAGE1_KA_STATUS:
            raise ValueError(f"stage 1 KA must be {STAGE1_KA_STATUS}")
        if record["stage1_owner_decision"] != stage1_owner_ref():
            raise ValueError("stage1_owner_decision must name the pinned ZKADEC3 owner record")
        if repo is None:
            raise ValueError("stage 1 verification requires repo to read the ZKADEC3 owner record")
        rel, digest = STAGE1_OWNER
        try:
            raw = (repo / rel).read_bytes()
        except OSError as exc:
            raise ValueError("ZKADEC3 owner record is missing or unreadable") from exc
        if sha256(raw) != digest:
            raise ValueError("ZKADEC3 owner record SHA-256 differs")


def load_json(path: Path, what: str) -> dict:
    if not path.is_file():
        raise Refused(f"missing {what}: {path.name}")
    try:
        value = json.loads(path.read_bytes())
    except ValueError as exc:
        raise Refused(f"{what} is not JSON: {path.name}") from exc
    if not isinstance(value, dict):
        raise Refused(f"{what} is not a JSON object: {path.name}")
    return value


def load_ready_pool(path: Path, name: str) -> dict:
    report = load_json(path, f"{name} pool run report")
    if report.get("status") not in POOL_READY:
        raise Refused(f"{name} pool run report status is {report.get('status')!r}, not READY")
    if report.get("plan_sha256") != PENDING_PLAN_SHA256:
        raise Refused(f"{name} pool run was built on another plan")
    return report


def h3_boundary_owner_ref(repo: Path, owner: str | None, digest: str | None) -> dict | None:
    if owner is None and digest is None:
        return None
    if owner is None or digest is None:
        raise Refused("supply both --h3-calibration-boundary-owner and --h3-calibration-boundary-sha256")
    pinned_path, pinned_sha = H3_BOUNDARY_OWNER
    path = repo / pinned_path
    if owner != pinned_path or path.resolve() != path:
        raise Refused("H3 calibration boundary requires the pinned repo-relative KP3 owner answer path")
    if digest != pinned_sha:
        raise Refused(f"H3 calibration boundary owner answer SHA-256 differs for {pinned_path}")
    try:
        actual = sha256(path.read_bytes())
    except OSError as exc:
        raise Refused(f"H3 calibration boundary owner answer {pinned_path} is missing or unreadable") from exc
    if actual != pinned_sha:
        raise Refused(f"H3 calibration boundary owner answer SHA-256 differs for {pinned_path}")
    return dict(name=pinned_path, sha256=pinned_sha)


def require_h3_calibration_boundary(log: str) -> tuple[str, list[int]]:
    """Require the KP3 rebuild evidence and return its failed step and inclusive line range."""
    summaries = list(H3_SUMMARY_LINE.finditer(log))
    if len(summaries) != 1:
        raise Refused(f"H3 needs exactly one rebuild failure summary, found {len(summaries)}")
    summary = H3_SUMMARY_FIELDS.fullmatch(summaries[0][0])
    if summary is None:
        raise Refused("H3 rebuild failure summary is missing a required field or is malformed")
    # cloud/rebuild.sh:1213,1220,804 and cat1/controls.py:1047-1050 emit these exact values.
    for (field, expected), actual in zip(
        (("failed_step", "controls"), ("failed_steps", "1"), ("exit_code", "3")), summary.groups(), strict=True
    ):
        if actual != expected:
            raise Refused(f"H3 failure summary {field} must be {expected}, got {actual}")

    steps = list(H3_STEP_LINE.finditer(log))
    for index, name in enumerate(H3_BOUNDARY_STEPS):
        if index >= len(steps) or steps[index][1] != name:
            raise Refused(f"H3 step record for {name} is missing or out of order")
    if len(steps) > len(H3_BOUNDARY_STEPS):
        raise Refused(f"H3 step recorded after controls: {steps[len(H3_BOUNDARY_STEPS)][1]}")

    statuses = list(H3_STATUS_LINE.finditer(log))
    if len(statuses) != 1 or not steps[-1].end() < statuses[0].start() < summaries[0].start():
        raise Refused("H3 needs exactly one controls exit status record between the step and the summary")
    fields = statuses[0][0].split(", ")[1:]
    if len(fields) != len(H3_STATUS_FIELDS):
        raise Refused("H3 controls exit status record is missing fields or has extra fields")
    for actual, (label, allowed) in zip(fields, H3_STATUS_FIELDS, strict=True):
        if actual not in {f"{label} {value}" for value in allowed}:
            raise Refused(f"H3 {label} must be {' or '.join(allowed)}, got {actual!r}")
    controls_output = log[steps[-1].end():statuses[0].start()]
    if not controls_output.rstrip().endswith(f"\n{H3_CONTROLS_ERROR}"):
        raise Refused(f"H3 controls traceback must end with {H3_CONTROLS_ERROR!r}")
    return summary[1], [log.count("\n", 0, match.start()) + 1 for match in (steps[0], summaries[0])]


def prepare(args) -> tuple[bytes, dict, Path, Path]:
    """Run every check; return (new plan bytes, record, plan path, record path). Writes nothing."""
    from cat1.calibration import approval, plan as plan_mod

    repo = Path(args.repo).resolve()
    plan_path = repo / PLAN_REL
    raw = plan_path.read_bytes()
    if len(raw) != PENDING_PLAN_SIZE or sha256(raw) != PENDING_PLAN_SHA256:
        raise Refused("plan is not the pending 39,315-byte plan (a block exists or the prefix changed)")
    existing = sorted(p.name for p in (repo / "research").glob(RECORD_GLOB))
    if existing:
        raise Refused(f"an A8f deputy record already exists: {existing}")
    if not STAMP.fullmatch(args.stamp):
        raise Refused("owner-local time must be YYYY-MM-DD HH:MM")
    for decision, rel, digest in OWNER_SOURCES:
        path = repo / rel
        if not path.is_file() or sha256(path.read_bytes()) != digest:
            raise Refused(f"owner record {rel} ({decision}) is missing or its SHA-256 differs")
    if args.stage1_no_ka:
        if args.zka_report is not None:
            raise Refused("--stage1-no-ka forbids --zka-report")
        if args.build_report is not None:
            raise Refused("--stage1-no-ka forbids the A8m2 build report positional argument")
    elif args.build_report is None or args.zka_report is None:
        raise Refused("the A8m2 build report and --zka-report are required without --stage1-no-ka")

    a8m_path = Path(args.a8m_report)
    final_report = load_ready_pool(a8m_path, "A8m")
    final_name = "A8m"
    pool_paths = {"a8m": a8m_path}
    # F5 and r623 F3 remain in force unless the explicit ZKADEC3 stage-1 path is selected.
    if not args.stage1_no_ka:
        pool_paths.update(a8m2=Path(args.build_report), zka=Path(args.zka_report))
        final_report = load_ready_pool(pool_paths["a8m2"], "A8m2")
        final_name = "A8m2"
        zka = load_json(pool_paths["zka"], "ZKA run report (complete.json)")
        if zka.get("status") != "COMPLETE" or zka.get("survey") != "ztf":
            raise Refused("ZKA run report is not a COMPLETE ztf report")
        zka_pool = zka["inputs"].get("pool") if isinstance(zka.get("inputs"), dict) else None
        upstream = final_report.get("upstream_reads")
        if (not isinstance(zka_pool, dict) or not isinstance(upstream, dict)
                or upstream.get(zka_pool.get("object")) != zka_pool):
            raise Refused("ZKA inputs.pool differs from the A8m2 upstream_reads pool pin")
    h3 = Path(args.h3_result)
    precheck = Path(args.precheck_review)
    for path, what in ((h3, "H3 result file"), (precheck, "Fable pre-check review file")):
        if not path.is_file():
            raise Refused(f"missing {what}: {path.name}")
    boundary_owner = h3_boundary_owner_ref(repo, args.h3_calibration_boundary_owner,
                                           args.h3_calibration_boundary_sha256)
    try:
        h3_raw = h3.read_bytes()
    except OSError as exc:
        raise Refused("H3 result file is unreadable") from exc
    h3_sha = sha256(h3_raw)
    h3_log = h3_raw.decode("utf-8", errors="replace")
    h3_boundary = None
    if boundary_owner is None:
        if H3_FAILED in h3_log:
            raise Refused("H3 result file records a failed step")
    else:
        failed_step, lines = require_h3_calibration_boundary(h3_log)
        if h3_sha != H3_BOUNDARY_EVIDENCE["log_sha256"]:
            raise Refused("H3 calibration boundary log SHA-256 differs")
        if (len(h3_raw) != H3_BOUNDARY_EVIDENCE["log_size_bytes"] or failed_step != H3_BOUNDARY_EVIDENCE["failed_step"]
                or lines != H3_BOUNDARY_EVIDENCE["evidence_line_range"]):
            raise Refused("H3 calibration boundary log size or evidence differs")
        h3_boundary = dict(H3_BOUNDARY_EVIDENCE, reading=H3_BOUNDARY_READING, owner_answer=boundary_owner)
    review = precheck.read_text(encoding="utf-8", errors="replace")
    verdicts = VERDICT_LINE.findall(review)
    if not verdicts or any(v.lower() != "pass" for v in verdicts):
        raise Refused(f"Fable pre-check verdict is not pass: {verdicts}")
    tokens = H3_TOKEN.findall(review)
    if not tokens or set(tokens) != {h3_sha}:
        raise Refused("Fable pre-check has no H3_PASSED token bound to the SHA-256 of the H3 result file")
    manifest_path = Path(args.inputs)
    if not manifest_path.is_file():
        raise Refused(f"missing inputs.json: {manifest_path.name}")
    manifest_sha = sha256(manifest_path.read_bytes())
    if final_report.get("input_manifest_sha256") != manifest_sha:
        raise Refused(f"inputs.json SHA-256 differs from the {final_name} build_report input_manifest_sha256")
    k1_sha = sha256((repo / K1_PROPOSAL_REL).read_bytes())
    block = build_block(args.stamp, manifest_sha, k1_sha)
    new = raw + block
    with private_workspace(repo, prefix="a8f-fill-") as tmp:
        work = Path(tmp)
        candidate = work / "CALIBRATION_PLAN.md"
        candidate.write_bytes(new)
        try:
            frozen = plan_mod.read_plan(candidate, require_approval=True)
            parsed = approval.parse_plan_bytes(new)
        except ValueError as exc:
            raise Refused(f"validator rejected the block: {exc}") from exc
        if not frozen.k1_published_enabled or frozen.k1_proposal_sha256 != plan_mod.K1_PROPOSAL_SHA256:
            raise Refused("the block does not enable K1 (criterion or proposal digest wrong)")
        if (frozen.approval != args.stamp or frozen.design["input_manifest_sha256"] != manifest_sha
                or parsed.plan_sha256 != frozen.sha256 or parsed.append.owner_approval != args.stamp):
            raise Refused("validators disagree on the block")
        app = parsed.append
        rec = dict(schema=approval.PLAN_APPROVAL_SCHEMA, run_key=args.run_key, owner_approval=app.owner_approval,
                   plan_sha256=parsed.plan_sha256, plan_append_sha256=app.append_sha256,
                   input_manifest_sha256=app.input_manifest_sha256, k1_reproduction_approved=True,
                   k1_reproduction_criterion=app.k1_criterion, k1_proposal_sha256=app.k1_proposal_sha256)
        rec_path = work / "plan_approval_record.json"
        rec_path.write_text(json.dumps(rec, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        sel = work / "release_selection.json"
        sel.write_text(json.dumps(dict(schema=approval.RELEASE_SELECTION_SCHEMA, run_key=args.run_key,
                                       plan_sha256=parsed.plan_sha256, plan_record_path=rec_path.name,
                                       plan_record_sha256=sha256(rec_path.read_bytes())), indent=2,
                                  sort_keys=True) + "\n", encoding="utf-8")
        try:
            verified = approval.verify_plan_approval(candidate, release_selection=sel, allow_test_fixture=True,
                                                     expected_run_key=args.run_key)
        except ValueError as exc:
            raise Refused(f"approval.py rejected the block: {exc}") from exc
        if verified.k1_status != "AUTHORIZED":
            raise Refused(f"k1_status is {verified.k1_status}, not AUTHORIZED")
    utc = utc_now()
    record = dict(
        schema=STAGE1_SCHEMA if args.stage1_no_ka else RECORD_SCHEMA,
        model=args.model, model_version=args.model_version, effort=args.effort,
        deputy_writer=args.deputy_writer, utc_time=utc, owner_approval_local=args.stamp, rationale=args.rationale,
        fable_precheck_review=dict(id=args.precheck_review_id, **file_ref(precheck)),
        owner_sources=[dict(id=i, name=f, sha256=s) for i, f, s in OWNER_SOURCES],
        input_manifest_sha256=manifest_sha, plan_sha256_before=PENDING_PLAN_SHA256,
        plan_sha256_after=sha256(new), plan_append_sha256=app.append_sha256, k1_reproduction_approved=True,
        k1_reproduction_criterion=app.k1_criterion, k1_proposal_sha256=app.k1_proposal_sha256,
        k1_status=verified.k1_status,
        h3_result=dict(name=h3.name, sha256=h3_sha),
        pool_reports={name: file_ref(path) for name, path in pool_paths.items()},
        tool_sha256=sha256(Path(__file__).read_bytes()),
    )
    if args.stage1_no_ka:
        record.update(stage1_owner_decision=stage1_owner_ref(), ka_status=STAGE1_KA_STATUS)
    if h3_boundary is not None:
        record["h3_calibration_boundary"] = h3_boundary
    try:
        validate_record(record, repo=repo)
    except ValueError as exc:
        raise Refused(f"deputy record invalid: {exc}") from exc
    record_path = repo / "research" / f"a8f_deputy_record_{utc[:10].replace('-', '')}.json"
    return new, record, plan_path, record_path


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0], allow_abbrev=False)
    p.add_argument("repo")
    p.add_argument("build_report", nargs="?", help="A8m2 build_report.json, forbidden with --stage1-no-ka")
    p.add_argument("inputs", help="inputs.json of the final pool run")
    p.add_argument("stamp", help="owner-local time 'YYYY-MM-DD HH:MM'")
    p.add_argument("--stage1-no-ka", action="store_true", help="apply ZKADEC3 and use only the A8m report and manifest")
    p.add_argument("--zka-report", help="ZKA complete.json, forbidden with --stage1-no-ka")
    p.add_argument("--h3-calibration-boundary-owner", help="repo-relative owner answer for KP3 option (b)")
    p.add_argument("--h3-calibration-boundary-sha256", help="SHA-256 of the KP3 option (b) owner answer")
    for name in ("--a8m-report", "--h3-result", "--precheck-review", "--precheck-review-id",
                 "--model", "--model-version", "--effort", "--deputy-writer", "--rationale"):
        p.add_argument(name, required=True)
    # technical: run_key only labels the temporary detached records used to run approval.py; it is not written to the
    # plan or the deputy record and cannot change a result (placeholder from review r605 section 3).
    p.add_argument("--run-key", default="a9-cal")
    return p


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    try:
        new, record, plan_path, record_path = prepare(args)
        if plan_path.read_bytes() != new[:PENDING_PLAN_SIZE]:
            raise Refused("plan changed during the checks")
    except Refused as exc:
        print(f"A8f REFUSED: {exc}. Nothing written.", file=sys.stderr)
        return 2
    # F2 (r623): block first, record second; recovery of a failed run is in the module docstring.
    with plan_path.open("ab") as stream:
        stream.write(new[PENDING_PLAN_SIZE:])
    with record_path.open("x", encoding="utf-8") as stream:
        stream.write(json.dumps(record, indent=2, sort_keys=True) + "\n")
    print(f"A8f block appended to {PLAN_REL} (not committed); record {record_path.relative_to(Path(args.repo).resolve())}"
          f"; plan_sha256={record['plan_sha256_after']} input_manifest_sha256={record['input_manifest_sha256']}")
    return 0


