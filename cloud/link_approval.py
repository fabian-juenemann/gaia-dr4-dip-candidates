"""Apply the owner-approved link change stop to the saved rebuild report."""

if __name__ == "__main__":
    from cloud.link_approval import main

    raise SystemExit(main())

import argparse
import base64
from datetime import date
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from tools._frozen_link_resolver import BASELINE, COUNT_FIELDS


RECORD = "research/link_changes_owner_ack.json"
PROOF = "cloud/.link-approval-proof.json"
RULE_RECORD = "research/owner_answer_20261207_link_goal_agents.txt"
RULE_SHA256 = "ac90c124d7dac0940de4d2086c64923f0f32fac318160f8c410f42c97805ca53"
LIMIT = Fraction(5, 100)
NUMERATOR = "changed_links"
DENOMINATOR = "old_links"


def git_oid(kind, body, algorithm):
    return hashlib.new(algorithm, f"{kind} {len(body)}\0".encode() + body).digest()


def tree_entry(tree, name, size, mode):
    result = []
    while tree:
        header, tree = tree.split(b"\0", 1)
        if len(tree) < size:
            raise ValueError("truncated committed tree")
        object_id, tree = tree[:size], tree[size:]
        entry_mode, entry_name = header.split(b" ", 1)
        if entry_name == name:
            if entry_mode != mode:
                raise ValueError("invalid mode for committed owner record")
            result.append(object_id)
    if len(result) != 1:
        raise ValueError("missing or duplicate owner record in committed tree")
    return result[0]


def verify_archive_record(repo, revision):
    """Verify the archived record against the commit shipped by the launcher."""
    if not re.fullmatch(r"[a-f0-9]{40}|[a-f0-9]{64}", revision):
        raise ValueError("no committed launch revision")
    objects = json.loads((repo / PROOF).read_bytes())
    commit, tree, research = [base64.b64decode(objects[k], validate=True)
                              for k in ("commit", "tree", "research")]
    algorithm = "sha1" if len(revision) == 40 else "sha256"
    if git_oid("commit", commit, algorithm).hex() != revision:
        raise ValueError("owner record proof names a different commit")
    root = git_oid("tree", tree, algorithm)
    if commit.split(b"\n", 1)[0] != b"tree " + root.hex().encode():
        raise ValueError("owner record is not in the committed root tree")
    if tree_entry(tree, b"research", len(root), b"40000") != git_oid("tree", research, algorithm):
        raise ValueError("owner record is not in the committed research tree")
    blob = tree_entry(research, Path(RECORD).name.encode(), len(root), b"100644")
    body = (repo / RECORD).read_bytes()
    if git_oid("blob", body, algorithm) != blob:
        raise ValueError("working owner record differs from committed bytes")
    return body


def committed_record(repo):
    if (repo / ".git").exists():
        # A checkout uses HEAD, never an untracked or edited file.
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        git = ["git", "--no-replace-objects", "-C", str(repo)]
        options = dict(env=env | {"GIT_NO_LAZY_FETCH": "1"}, stderr=subprocess.DEVNULL)
        entry = subprocess.check_output([*git, "ls-tree", "--full-tree", "HEAD", "--", RECORD], **options)
        match = re.fullmatch(rb"100644 blob ([a-f0-9]{40}|[a-f0-9]{64})\t" + re.escape(RECORD.encode()) + rb"\n",
                             entry)
        if match is None:
            raise ValueError("the owner record is not a committed regular file")
        return subprocess.check_output([*git, "cat-file", "blob", match[1].decode("ascii")], **options)
    # Cloud VMs unpack committed blobs and have no checkout or Git metadata.
    return verify_archive_record(repo, os.environ.get("WORK_CODE_SHA", ""))


def unique_fields(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON fields")
    return result


def require_ack(report, repo):
    require_ack_digest(hashlib.sha256(report.read_bytes()).hexdigest(), repo)


def require_ack_digest(digest, repo):
    try:
        record = json.loads(committed_record(repo), object_pairs_hook=unique_fields)
        if not isinstance(record, dict) or set(record) != {"decision", "recorded_date", "link_changes_sha256"}:
            raise ValueError("invalid owner record fields")
        recorded = record["recorded_date"]
        if not isinstance(recorded, str) or date.fromisoformat(recorded).isoformat() != recorded:
            raise ValueError("invalid owner record date")
        if record["decision"] != "acknowledged" or record["link_changes_sha256"] != digest:
            raise ValueError("owner record does not acknowledge the current report")
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as exc:
        raise ValueError(f"No matching committed owner acknowledgement in {RECORD} for report SHA-256 {digest}.") from exc


def verify_rule(code_root):
    try:
        digest = hashlib.sha256((code_root / RULE_RECORD).read_bytes()).hexdigest()
    except OSError:
        digest = None
    return digest == RULE_SHA256


def reject_nonfinite(value):
    raise ValueError(f"non-finite JSON value {value}")


def inspect_table(document, table):
    row = document.get(table)
    is_table = isinstance(row, dict)
    if not is_table:
        row = {}
    counts = {}
    for field in COUNT_FIELDS:
        value = row.get(field)
        # bool is an int subclass, but not a reported count.
        counts[field] = value if type(value) is int and 0 <= value <= sys.maxsize else None
    result = counts | {"fraction": None, "reason": None}
    if not is_table:
        result["reason"] = "missing or invalid table"
    elif any(value is None for value in counts.values()):
        bad_fields = ", ".join(field for field, value in counts.items() if value is None)
        result["reason"] = f"missing or invalid counts ({bad_fields})"
    elif row.get("baseline_commit") != BASELINE[table]:
        result["reason"] = "unverified historical baseline"
    else:
        roster, old, new, changed, errors = (counts[field] for field in COUNT_FIELDS)
        if not (old <= roster and new <= roster and errors <= roster - old and
                abs(old - new) <= changed <= min(roster, old + new)):
            result["reason"] = "inconsistent link counts"
        elif old == 0:
            result["reason"] = f"zero denominator ({DENOMINATOR})"
        else:
            fraction = Fraction(changed, old)
            result["fraction"] = float(fraction)
            if fraction > LIMIT:
                result["reason"] = f"{changed}/{old} exceeds the 5 % process limit"
    return result


def evaluate(report, *, repo, code_root, count_unavailable=False):
    """Return the gate decision and, separately, whether a committed override permits continuation."""
    digest, document = None, None
    problems = []
    if count_unavailable:
        problems.append("link count failed, returned no data, or could not be saved")
    else:
        try:
            body = report.read_bytes()
            digest = hashlib.sha256(body).hexdigest()
            parsed = json.loads(body, object_pairs_hook=unique_fields, parse_constant=reject_nonfinite)
            if not isinstance(parsed, dict):
                raise ValueError("report is not a JSON object")
            document = parsed
        except (OSError, ValueError, RecursionError):
            problems.append("link counts report is missing, unreadable, or not a valid JSON object")
        if document is not None:
            comparison = document.get("comparison_sha256")
            if not isinstance(comparison, str) or not re.fullmatch(r"[a-f0-9]{64}", comparison):
                problems.append("missing or invalid comparison SHA-256")

    rule_verified = verify_rule(code_root)
    if not rule_verified:
        problems.append(f"missing or changed pinned owner rule record {RULE_RECORD}")
    tables = {table: inspect_table(document or {}, table) for table in BASELINE}
    problems.extend(f"Table {table}: {row['reason']}" for table, row in tables.items() if row["reason"])

    decision = "OWNER_STOP" if problems else "AUTO_CONTINUE"
    override = False
    if problems and document is not None and rule_verified:
        try:
            # Bind approval to the same bytes evaluated above, including the final newline.
            require_ack_digest(digest, repo)
            override = True
        except ValueError as exc:
            problems.append(str(exc))

    return {
        "decision": decision,
        "owner_acknowledgement_used": override,
        "link_changes_sha256": digest,
        "limit": float(LIMIT),
        "numerator": NUMERATOR,
        "denominator": DENOMINATOR,
        "rule_record": RULE_RECORD,
        "rule_record_sha256": RULE_SHA256,
        "tables": tables,
        "reasons": problems,
    }


def require_saved_decision(report, decision, *, repo, code_root):
    """Recheck every saved field against the report, pinned rule and current committed acknowledgement."""
    saved = json.loads(decision.read_bytes(), object_pairs_hook=unique_fields, parse_constant=reject_nonfinite)
    expected = evaluate(report, repo=repo, code_root=code_root)
    # Canonical JSON comparison also distinguishes booleans from integers and checks nested fields.
    if json.dumps(saved, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError(f"{decision.name} differs from the recomputed link decision")
    if expected["decision"] != "AUTO_CONTINUE" and not expected["owner_acknowledgement_used"]:
        raise ValueError(f"{decision.name} does not permit continuation")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("decision", type=Path)
    parser.add_argument("--count-unavailable", action="store_true", help="Ignore any report after a producer failure")
    args = parser.parse_args(argv)
    result = evaluate(args.report, repo=Path.cwd(), code_root=Path(__file__).resolve().parents[1],
                      count_unavailable=args.count_unavailable)
    try:
        args.decision.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    except (OSError, ValueError) as exc:
        print(f"OWNER_STOP: cannot save the link decision ({type(exc).__name__}).", file=sys.stderr)
        return 1
    # The caller may publish the decision under a different directory after this gate runs.
    decision_name = args.decision.name
    if result["decision"] == "AUTO_CONTINUE":
        print(f"AUTO_CONTINUE: all tables are within the link change limit. See {decision_name}.")
        return 0
    if result["owner_acknowledgement_used"]:
        print(f"OWNER_STOP: continuing with a matching committed owner acknowledgement. See {decision_name}.")
        return 0
    print(f"OWNER_STOP: link preflight blocked the rebuild. See {decision_name}.", file=sys.stderr)
    for problem in result["reasons"]:
        print(problem, file=sys.stderr)
    return 1
