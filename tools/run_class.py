"""Central run-class policy, run-manifest stamping/checking, and release review ledger verification."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.run_class import main

    raise SystemExit(main())

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
BUCKET = "gs://" + os.environ.get("GAIA_GCS_BUCKET", "your-gcs-bucket")

# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RUN_CLASS_PROBE = "PROBE"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RUN_CLASS_RELEASE = "RELEASE"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
VALID_RUN_CLASSES = frozenset({RUN_CLASS_PROBE, RUN_CLASS_RELEASE})

# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
MANIFEST_RUN_CLASS_PROBE = "PROBE_PRELIMINARY"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
MANIFEST_RUN_CLASS_RELEASE = "RELEASE"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
MANIFEST_RUN_CLASSES = frozenset({MANIFEST_RUN_CLASS_PROBE, MANIFEST_RUN_CLASS_RELEASE})
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RUN_CLASS_TO_STAMP = {
    RUN_CLASS_PROBE: MANIFEST_RUN_CLASS_PROBE,
    RUN_CLASS_RELEASE: MANIFEST_RUN_CLASS_RELEASE,
}

# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RUN_MANIFEST_NAME = "run_manifest.json"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RUN_MANIFEST_FORMAT_VERSION = 1
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RUN_MANIFEST_KEYS = frozenset({"format_version", "run_class", "commit_sha", "files"})
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RUN_MANIFEST_FILE_KEYS = frozenset({"bytes", "sha256"})

# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
PROBE_RUNS_SUBPREFIX = "v1_release/probe_runs/"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RELEASE_RUNS_SUBPREFIX = "v1_release/runs/"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
PROBE_RUNS_PREFIX = f"{BUCKET}/{PROBE_RUNS_SUBPREFIX}"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RELEASE_RUNS_PREFIX = f"{BUCKET}/{RELEASE_RUNS_SUBPREFIX}"

# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
LEDGER_PATH = "release/review_ledger.json"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
LEDGER_FORMAT_VERSION = 1
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
MODEL_FAMILIES = frozenset({"claude", "codex", "neon"})
# Owner decision REVGAP (2026-12-10, research/owner_answer_20261210_revgap.txt): until Codex returns, a review that
# needs a foreign family may be done by a separate, independent, blind Claude Opus session marked INTERIM_SAME_FAMILY;
# it counts. Its ledger reviewer_family is "claude-interim", which differs from every builder family, so the existing
# "reviewer_family != builder_family" checks count it. It is a reviewer label only: MODEL_FAMILIES (builders) is
# unchanged. The window is enforced where reviews are created (orchestrator review scripts), not here; interim
# records made inside the window stay valid evidence afterwards.
REVIEWER_FAMILIES = MODEL_FAMILIES | {"claude-interim"}
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
LEDGER_TOP_KEYS = frozenset({"format_version", "baseline_sha", "packages"})
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
LEDGER_PACKAGE_KEYS = frozenset({"package", "builder_family", "commit_sha", "reviews"})
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
LEDGER_REVIEW_KEYS = frozenset({"review_id", "reviewer_family", "base_sha", "commit_sha", "verdict"})
# r617 M2 / relpkg3: review_mode marks how a review counts in the release text. INTERIM_SAME_FAMILY is the owner REVGAP
# label (research/owner_answer_20261210_revgap.txt: "marked INTERIM_SAME_FAMILY (owner REVGAP)"); FOREIGN_FAMILY is a
# review by a family other than the builder's. Structural labels, no external standard, chosen after seeing DR4 data
# (2026-12-10). Optional in the schema only so ledgers written before relpkg3 stay readable; tools/review_ledger_write.py
# requires it for every new entry, and the release count (numbers_map.toml) fails while any entry lacks it.
LEDGER_REVIEW_OPTIONAL_KEYS = frozenset({"review_mode"})
REVIEW_MODE_INTERIM = "INTERIM_SAME_FAMILY"
REVIEW_MODE_FOREIGN = "FOREIGN_FAMILY"
REVIEW_MODES = frozenset({REVIEW_MODE_INTERIM, REVIEW_MODE_FOREIGN})
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
REVIEW_VERDICT_PASS = "pass"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
REVIEW_VERDICT_FAIL = "fail"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
VALID_REVIEW_VERDICTS = frozenset({REVIEW_VERDICT_PASS, REVIEW_VERDICT_FAIL})
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RELEASE_PROOF_NAME = ".work-release-proof.json"
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RELEASE_PROOF_FORMAT_VERSION = 1
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RELEASE_PROOF_KEYS = frozenset({"format_version", "objects"})
# Rule 28 (2026-12-08): no external standard, structural value, chosen before seeing DR4 data.
RELEASE_PROOF_OBJECT_KEYS = frozenset({"kind", "data"})

COMMIT_OID_RE = re.compile(r"[a-f0-9]{40}|[a-f0-9]{64}")
SHA256_RE = re.compile(r"[a-f0-9]{64}")
PROBE_PREFIX_RE = re.compile(
    re.escape(PROBE_RUNS_PREFIX) + r"[a-zA-Z0-9][a-zA-Z0-9._-]*(?:/[a-zA-Z0-9._-]+)*"
)
PROBE_SHARD_PREFIX_RE = re.compile(
    re.escape(PROBE_RUNS_PREFIX) + r"[a-zA-Z0-9][a-zA-Z0-9._-]*"
)
RELEASE_SHARD_PREFIX_RE = re.compile(
    re.escape(RELEASE_RUNS_PREFIX) + r"[a-zA-Z0-9][a-zA-Z0-9._-]*"
)


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key: {key!r}")
        result[key] = value
    return result


def _reject_nonfinite(value):
    raise ValueError(f"Non-finite JSON constant: {value}")


def _loads_strict(raw):
    try:
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw
        return json.loads(text, object_pairs_hook=_unique_object, parse_constant=_reject_nonfinite)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Invalid JSON: {exc}") from exc


def validate_run_class(value):
    if not isinstance(value, str) or value not in VALID_RUN_CLASSES:
        raise ValueError(f"Invalid run class {value!r}; expected PROBE or RELEASE")
    return value


def manifest_stamp(run_class):
    return RUN_CLASS_TO_STAMP[validate_run_class(run_class)]


def validate_output_prefix(url, run_class, *, shard=False):
    from tools.backup_upload import release_prefix

    run_class = validate_run_class(run_class)
    prefix = release_prefix(url)
    probe_root = PROBE_RUNS_PREFIX.rstrip("/")
    if run_class == RUN_CLASS_PROBE:
        pattern = PROBE_SHARD_PREFIX_RE if shard else PROBE_PREFIX_RE
        if not pattern.fullmatch(prefix):
            raise ValueError(f"PROBE runs must write under {PROBE_RUNS_PREFIX}<run_id>")
        return prefix
    if prefix == probe_root or prefix.startswith(PROBE_RUNS_PREFIX):
        raise ValueError(f"RELEASE runs must not write under the probe prefix {PROBE_RUNS_PREFIX}")
    if shard and not RELEASE_SHARD_PREFIX_RE.fullmatch(prefix):
        raise ValueError(f"use a dedicated {RELEASE_RUNS_SUBPREFIX}<shard-run> prefix")
    return prefix


def build_run_manifest_bytes(run_class, files, *, commit_sha=None):
    stamp = manifest_stamp(run_class)
    if commit_sha is not None and (not isinstance(commit_sha, str) or not COMMIT_OID_RE.fullmatch(commit_sha)):
        raise ValueError(f"Invalid commit_sha for run manifest: {commit_sha!r}")
    normalized = {}
    for name, info in sorted(files.items()):
        if not isinstance(name, str) or not name or not isinstance(info, dict):
            raise ValueError(f"Invalid file entry in run manifest: {name!r}")
        if set(info) != RUN_MANIFEST_FILE_KEYS:
            raise ValueError(f"Invalid file metadata keys for {name!r}")
        size, digest = info["bytes"], info["sha256"]
        if type(size) is not int or size < 0 or not isinstance(digest, str) or not SHA256_RE.fullmatch(digest):
            raise ValueError(f"Invalid bytes or sha256 for {name!r}")
        normalized[name] = {"bytes": size, "sha256": digest}
    payload = {
        "format_version": RUN_MANIFEST_FORMAT_VERSION,
        "run_class": stamp,
        "commit_sha": commit_sha,
        "files": normalized,
    }
    return (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")


def parse_run_manifest(raw):
    data = _loads_strict(raw)
    if not isinstance(data, dict):
        raise ValueError("Run manifest must be a JSON object")
    if "run_class" not in data or not isinstance(data["run_class"], str) or not data["run_class"]:
        raise ValueError("Run manifest carries no valid run_class")
    if set(data) != RUN_MANIFEST_KEYS:
        extra = sorted(set(data) - RUN_MANIFEST_KEYS)
        missing = sorted(RUN_MANIFEST_KEYS - set(data))
        raise ValueError(f"Invalid run manifest keys (missing={missing}, unknown={extra})")
    if type(data["format_version"]) is not int or data["format_version"] != RUN_MANIFEST_FORMAT_VERSION:
        raise ValueError(f"Unsupported run manifest format_version: {data['format_version']!r}")
    if data["run_class"] not in MANIFEST_RUN_CLASSES:
        raise ValueError(f"Unknown run_class in run manifest: {data['run_class']!r}")
    commit_sha = data["commit_sha"]
    if commit_sha is not None and (not isinstance(commit_sha, str) or not COMMIT_OID_RE.fullmatch(commit_sha)):
        raise ValueError("Invalid commit_sha in run manifest")
    files = data["files"]
    if not isinstance(files, dict):
        raise ValueError("Run manifest files must be an object")
    for name, info in files.items():
        if not isinstance(name, str) or not name or not isinstance(info, dict) or set(info) != RUN_MANIFEST_FILE_KEYS:
            raise ValueError(f"Invalid file record in run manifest: {name!r}")
        if type(info["bytes"]) is not int or info["bytes"] < 0:
            raise ValueError(f"Invalid file byte count in run manifest: {name!r}")
        if not isinstance(info["sha256"], str) or not SHA256_RE.fullmatch(info["sha256"]):
            raise ValueError(f"Invalid file sha256 in run manifest: {name!r}")
    return data


def require_run_manifest_bytes(raw, *, source=RUN_MANIFEST_NAME):
    return parse_run_manifest(raw)


def require_run_manifest(run_dir, *, manifest_path=None):
    path = Path(manifest_path) if manifest_path is not None else Path(run_dir) / RUN_MANIFEST_NAME
    try:
        info = path.lstat()
    except OSError as exc:
        raise ValueError(f"Missing {RUN_MANIFEST_NAME} in {path.parent}; refusing unstamped input") from exc
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode) or info.st_nlink > 1:
        raise ValueError(f"Unsafe or non-regular {RUN_MANIFEST_NAME}: {path}")
    return require_run_manifest_bytes(path.read_bytes(), source=str(path))


def require_release_manifest_bytes(raw, *, source=RUN_MANIFEST_NAME):
    manifest = parse_run_manifest(raw)
    if manifest["run_class"] != MANIFEST_RUN_CLASS_RELEASE:
        raise ValueError(
            f"Refusing non-RELEASE run manifest {source} (run_class={manifest['run_class']!r})"
        )
    return manifest


def require_release_manifest(run_dir, *, manifest_path=None):
    manifest = require_run_manifest(run_dir, manifest_path=manifest_path)
    if manifest["run_class"] != MANIFEST_RUN_CLASS_RELEASE:
        path = Path(manifest_path) if manifest_path is not None else Path(run_dir) / RUN_MANIFEST_NAME
        raise ValueError(
            f"Refusing non-RELEASE run manifest {path} (run_class={manifest['run_class']!r})"
        )
    return manifest


def derive_review_mode(reviewer_family, builder_family):
    """The review_mode that the recorded reviewer and builder families allow, or None when they allow none (a
    same-family review without the interim label). Never guesses beyond those two recorded fields."""
    if reviewer_family == "claude-interim":
        return REVIEW_MODE_INTERIM
    if reviewer_family in MODEL_FAMILIES and builder_family in MODEL_FAMILIES and reviewer_family != builder_family:
        return REVIEW_MODE_FOREIGN
    return None


def parse_review_ledger(raw):
    data = _loads_strict(raw)
    if not isinstance(data, dict):
        raise ValueError("Review ledger must be a JSON object")
    if set(data) != LEDGER_TOP_KEYS:
        extra = sorted(set(data) - LEDGER_TOP_KEYS)
        missing = sorted(LEDGER_TOP_KEYS - set(data))
        raise ValueError(f"Review ledger schema error (missing={missing}, unknown keys={extra})")
    if type(data["format_version"]) is not int or data["format_version"] != LEDGER_FORMAT_VERSION:
        raise ValueError(f"Unsupported review ledger format_version: {data['format_version']!r}")
    baseline = data["baseline_sha"]
    if baseline is not None and (not isinstance(baseline, str) or not COMMIT_OID_RE.fullmatch(baseline)):
        raise ValueError(f"Review ledger has invalid baseline_sha: {baseline!r}")
    packages = data["packages"]
    if not isinstance(packages, list) or not packages:
        raise ValueError("Review ledger must contain a non-empty packages list")
    seen_packages = set()
    for entry in packages:
        if not isinstance(entry, dict) or set(entry) != LEDGER_PACKAGE_KEYS:
            raise ValueError(f"Review ledger package entry has missing or unknown keys: {entry!r}")
        name = entry["package"]
        if not isinstance(name, str) or not name.strip() or name in seen_packages:
            raise ValueError(f"Invalid or duplicate package name in review ledger: {name!r}")
        seen_packages.add(name)
        builder = entry["builder_family"]
        if not isinstance(builder, str) or builder not in MODEL_FAMILIES:
            raise ValueError(f"Package {name}: unknown builder family {builder!r}")
        pkg_sha = entry["commit_sha"]
        if not isinstance(pkg_sha, str) or not COMMIT_OID_RE.fullmatch(pkg_sha):
            raise ValueError(f"Package {name}: missing or invalid commit_sha {pkg_sha!r}")
        reviews = entry["reviews"]
        if not isinstance(reviews, list) or not reviews:
            raise ValueError(f"Package {name}: review ledger entry has no reviews")
        has_foreign_pass = False
        seen_reviews = set()
        for rev in reviews:
            if not isinstance(rev, dict) or not LEDGER_REVIEW_KEYS <= set(rev) <= LEDGER_REVIEW_KEYS | LEDGER_REVIEW_OPTIONAL_KEYS:
                raise ValueError(f"Package {name}: review record has missing or unknown keys: {rev!r}")
            review_id = rev["review_id"]
            if not isinstance(review_id, str) or not review_id.strip() or review_id in seen_reviews:
                raise ValueError(f"Package {name}: missing or duplicate review_id {review_id!r}")
            seen_reviews.add(review_id)
            reviewer = rev["reviewer_family"]
            if not isinstance(reviewer, str) or reviewer not in REVIEWER_FAMILIES:
                raise ValueError(f"Package {name} ({review_id}): unknown reviewer family {reviewer!r}")
            base_sha = rev["base_sha"]
            if not isinstance(base_sha, str) or not COMMIT_OID_RE.fullmatch(base_sha):
                raise ValueError(f"Package {name} ({review_id}): missing or invalid base_sha {base_sha!r}")
            rev_sha = rev["commit_sha"]
            if not isinstance(rev_sha, str) or not COMMIT_OID_RE.fullmatch(rev_sha):
                raise ValueError(f"Package {name} ({review_id}): missing or invalid commit_sha {rev_sha!r}")
            verdict = rev["verdict"]
            if not isinstance(verdict, str) or verdict not in VALID_REVIEW_VERDICTS:
                raise ValueError(f"Package {name} ({review_id}): unknown review verdict {verdict!r}")
            if "review_mode" in rev and (rev["review_mode"] not in REVIEW_MODES
                                         or rev["review_mode"] != derive_review_mode(reviewer, builder)):
                raise ValueError(
                    f"Package {name} ({review_id}): review_mode {rev['review_mode']!r} does not match reviewer family "
                    f"{reviewer!r} and builder family {builder!r} (expected {derive_review_mode(reviewer, builder)!r})"
                )
            if verdict == REVIEW_VERDICT_PASS and reviewer != builder:
                has_foreign_pass = True
        if not has_foreign_pass:
            raise ValueError(
                f"Package {name}: requires at least one passed review from a different model family than builder {builder!r}"
            )
    return data


def _git_env():
    return {k: v for k, v in os.environ.items() if not k.startswith("GIT_")} | {"GIT_NO_LAZY_FETCH": "1"}


def _git_run(repo, *args, check=True):
    return subprocess.run(
        ["git", "--no-replace-objects", "-C", str(repo), *args],
        env=_git_env(),
        capture_output=True,
        check=check,
    )


def _is_commit(repo, sha):
    res = _git_run(repo, "cat-file", "-t", sha, check=False)
    return res.returncode == 0 and res.stdout.strip() == b"commit"


def _is_ancestor(repo, ancestor, descendant):
    res = _git_run(repo, "merge-base", "--is-ancestor", ancestor, descendant, check=False)
    return res.returncode == 0


def _git_object_id(kind, body, algo):
    return hashlib.new(algo, f"{kind} {len(body)}\0".encode("ascii") + body).hexdigest()


def _parse_commit_object(body):
    header = body.partition(b"\n\n")[0].splitlines()
    tree_oid = None
    parents = []
    for line in header:
        if line.startswith(b"tree "):
            tree_oid = line[5:].decode("ascii")
        elif line.startswith(b"parent "):
            parents.append(line[7:].decode("ascii"))
    if tree_oid is None or not COMMIT_OID_RE.fullmatch(tree_oid):
        raise ValueError("Invalid commit object: missing tree OID")
    return tree_oid, parents


def _parse_tree_object(raw, hash_len):
    entries = {}
    pos, total = 0, len(raw)
    while pos < total:
        space = raw.index(b" ", pos)
        nul = raw.index(b"\0", space + 1)
        mode = raw[pos:space].decode("ascii")
        name = raw[space + 1:nul].decode("utf-8")
        end = nul + 1 + hash_len
        if end > total:
            raise ValueError("Truncated Git tree object in release proof")
        entries[name] = (mode, raw[nul + 1:end].hex())
        pos = end
    return entries


def _diff_tree_non_ledger(cur_oid, par_oids, trees, hash_len, ledger_parts):
    if cur_oid not in trees or any(oid not in trees for oid in par_oids):
        raise ValueError("RELEASE refused: incomplete tree proof for uncovered commit")
    cur = _parse_tree_object(trees[cur_oid], hash_len)
    parents = [_parse_tree_object(trees[oid], hash_len) for oid in par_oids]
    names = sorted(set(cur).union(*parents))
    changed = []
    for name in names:
        cur_val = cur.get(name)
        if parents and any(pe.get(name) == cur_val for pe in parents):
            continue
        if ledger_parts and name == ledger_parts[0]:
            if len(ledger_parts) == 1:
                continue
            if cur_val is not None and cur_val[0] == "40000":
                sub_parents = [pe[name][1] for pe in parents if name in pe and pe[name][0] == "40000"]
                sub = _diff_tree_non_ledger(cur_val[1], sub_parents, trees, hash_len, ledger_parts[1:])
                changed.extend(f"{name}/{p}" for p in sub)
            else:
                changed.append(name)
        else:
            changed.append(name)
    return changed


def _verify_ledger_dag(ledger, head_sha, *, is_commit, is_ancestor, rev_list, diff_non_ledger,
                       ledger_relpath, is_verified_pin_commit=None):
    baseline_sha = ledger["baseline_sha"]
    if baseline_sha is None:
        raise ValueError("RELEASE refused: review ledger baseline_sha is unset (owner approval required)")
    if not is_commit(baseline_sha) or not is_ancestor(baseline_sha, head_sha):
        raise ValueError(f"RELEASE refused: baseline_sha {baseline_sha} is not an ancestor of HEAD")

    covered_commits = set()
    for pkg in ledger["packages"]:
        name = pkg["package"]
        pkg_sha = pkg["commit_sha"]
        builder = pkg["builder_family"]
        if not is_commit(pkg_sha) or not is_ancestor(pkg_sha, head_sha):
            raise ValueError(f"Package {name}: commit_sha {pkg_sha} is not an ancestor of HEAD")
        foreign_fail_shas = set()
        for rev in pkg["reviews"]:
            rev_id = rev["review_id"]
            base_sha = rev["base_sha"]
            rev_sha = rev["commit_sha"]
            if not is_commit(rev_sha) or not is_ancestor(rev_sha, head_sha):
                raise ValueError(
                    f"Package {name} ({rev_id}): review commit_sha {rev_sha} is not an ancestor of HEAD"
                )
            if not is_commit(base_sha) or not is_ancestor(base_sha, rev_sha):
                raise ValueError(
                    f"Package {name} ({rev_id}): review base_sha {base_sha} is not an ancestor of {rev_sha}"
                )
            if rev["reviewer_family"] != builder and rev["verdict"] == REVIEW_VERDICT_FAIL:
                if rev_sha == pkg_sha or not is_ancestor(rev_sha, pkg_sha):
                    raise ValueError(
                        f"Package {name} ({rev_id}): foreign-family fail at {rev_sha} blocks release of {pkg_sha}"
                    )
                foreign_fail_shas.add(rev_sha)

        pkg_covered = False
        for rev in pkg["reviews"]:
            if rev["reviewer_family"] == builder or rev["verdict"] != REVIEW_VERDICT_PASS:
                continue
            rev_sha = rev["commit_sha"]
            if rev_sha in foreign_fail_shas:
                continue
            rev_range = rev_list(rev["base_sha"], rev_sha)
            covered_commits.update(rev_range)
            if pkg_sha in rev_range:
                pkg_covered = True
        if not pkg_covered:
            raise ValueError(
                f"Package {name}: no passing foreign-family review range covers the package's final commit {pkg_sha}"
            )

    for commit in rev_list(baseline_sha, head_sha):
        if commit in covered_commits:
            continue
        non_ledger = diff_non_ledger(commit, ledger_relpath)
        if non_ledger:
            if commit == head_sha and is_verified_pin_commit is not None and is_verified_pin_commit(commit):
                continue
            raise ValueError(
                f"RELEASE refused: uncovered code commit {commit[:12]} lacks a ledger entry "
                f"(modifies {', '.join(non_ledger[:5])})"
            )
    return ledger


def _is_verified_pin_commit(repo, commit_sha, *, git_mode=False):
    from cat1 import egress

    git_state = None
    if git_mode:
        head_raw = _git_run(repo, "cat-file", "commit", commit_sha).stdout
        _, parents = _parse_commit_object(head_raw)
        if len(parents) != 1:
            return False
        parent_sha = parents[0]
        parent_raw = _git_run(repo, "cat-file", "commit", parent_sha).stdout
        ls_tree_raw = _git_run(repo, "ls-tree", "-r", "-z", "--full-tree", commit_sha).stdout

        def review_proof(files):
            from cloud import launch
            return launch._review_coverage_proof(repo, files, parent_sha, parent_raw)

        git_state = {
            "head_raw": head_raw,
            "parent_raw": parent_raw,
            "ls_tree_raw": ls_tree_raw,
            "read_blob_oid": lambda oid: _git_run(repo, "cat-file", "blob", oid).stdout,
            "review_proof": review_proof,
        }
    try:
        return egress.verify_release_pin_commit(repo, commit_sha, git_state=git_state) == commit_sha
    except egress.Denied:
        return False


def build_release_proof(repo, head_sha, *, ledger_relpath=LEDGER_PATH):
    """Build a self-verifying Git commit/tree proof for on-VM RELEASE ledger verification."""
    repo = Path(repo)
    entry = _git_run(repo, "ls-tree", "--full-tree", head_sha, "--", ledger_relpath, check=False).stdout
    match = re.fullmatch(
        rb"100644 blob ([a-f0-9]{40}|[a-f0-9]{64})\t" + re.escape(ledger_relpath.encode()) + rb"\n",
        entry,
    )
    if match is None:
        return None
    try:
        ledger = parse_review_ledger(_git_run(repo, "cat-file", "blob", match[1].decode("ascii")).stdout)
    except ValueError:
        return None
    baseline_sha = ledger["baseline_sha"]
    if baseline_sha is None or not _is_commit(repo, baseline_sha) or not _is_ancestor(repo, baseline_sha, head_sha):
        return None

    post_commits = _git_run(repo, "rev-list", f"{baseline_sha}..{head_sha}").stdout.decode("ascii").splitlines()
    commit_oids = {baseline_sha, head_sha, *post_commits}
    extra_refs = set()
    for pkg in ledger["packages"]:
        extra_refs.add(pkg["commit_sha"])
        for rev in pkg["reviews"]:
            extra_refs.add(rev["base_sha"])
            extra_refs.add(rev["commit_sha"])
    for c in list(post_commits):
        for parent in _git_run(repo, "rev-list", "--parents", "-n", "1", c).stdout.decode("ascii").strip().split()[1:]:
            if parent not in commit_oids:
                extra_refs.add(parent)
    for ref in extra_refs:
        if ref not in commit_oids and _is_commit(repo, ref) and _is_ancestor(repo, ref, baseline_sha):
            commit_oids.add(ref)
            path_commits = _git_run(
                repo, "rev-list", "--ancestry-path", f"{ref}..{baseline_sha}", check=False
            ).stdout.decode("ascii").splitlines()
            commit_oids.update(path_commits)

    objects = {}
    for oid in sorted(commit_oids):
        raw = _git_run(repo, "cat-file", "commit", oid).stdout
        objects[oid] = {"kind": "commit", "data": base64.b64encode(raw).decode("ascii")}

    covered = set()
    for pkg in ledger["packages"]:
        for rev in pkg["reviews"]:
            if (rev["reviewer_family"] != pkg["builder_family"]
                    and rev["verdict"] == REVIEW_VERDICT_PASS
                    and _is_commit(repo, rev["base_sha"])
                    and _is_commit(repo, rev["commit_sha"])
                    and _is_ancestor(repo, rev["base_sha"], rev["commit_sha"])):
                covered.update(
                    _git_run(repo, "rev-list", f"{rev['base_sha']}..{rev['commit_sha']}").stdout.decode("ascii").splitlines()
                )

    ledger_dirs = ledger_relpath.split("/")[:-1]
    tree_commits = set()
    for c in post_commits:
        if c not in covered:
            tree_commits.add(c)
            for parent in _git_run(repo, "rev-list", "--parents", "-n", "1", c).stdout.decode("ascii").strip().split()[1:]:
                tree_commits.add(parent)
    for c in sorted(tree_commits):
        for depth in range(len(ledger_dirs) + 1):
            spec = f"{c}^{{tree}}" if depth == 0 else f"{c}:{'/'.join(ledger_dirs[:depth])}"
            oid_res = _git_run(repo, "rev-parse", "--verify", spec, check=False)
            if oid_res.returncode != 0:
                continue
            oid = oid_res.stdout.decode("ascii").strip()
            if oid not in objects:
                raw = _git_run(repo, "cat-file", "tree", oid).stdout
                objects[oid] = {"kind": "tree", "data": base64.b64encode(raw).decode("ascii")}
    return (json.dumps({"format_version": RELEASE_PROOF_FORMAT_VERSION, "objects": objects}, sort_keys=True) + "\n").encode("utf-8")


def _verify_vm_ledger(repo, ledger_relpath):
    sha = os.environ.get("WORK_CODE_SHA", "")
    if os.environ.get("GAIA_VM_WORKER") != "1" or not COMMIT_OID_RE.fullmatch(sha):
        raise ValueError("RELEASE requires a Git checkout to verify release/review_ledger.json")
    commit_file = Path(repo) / ".work-git-commit"
    if not commit_file.is_file() or commit_file.is_symlink():
        raise ValueError("RELEASE worker is missing .work-git-commit attestation")
    body = commit_file.read_bytes()
    algo = "sha1" if len(sha) == 40 else "sha256"
    hash_len = 20 if len(sha) == 40 else 32
    if _git_object_id("commit", body, algo) != sha:
        raise ValueError("RELEASE worker .work-git-commit does not match WORK_CODE_SHA")
    ledger_file = Path(repo) / ledger_relpath
    if not ledger_file.is_file() or ledger_file.is_symlink():
        raise ValueError(f"Missing committed review ledger: {ledger_relpath}")
    ledger = parse_review_ledger(ledger_file.read_bytes())
    proof_file = Path(repo) / RELEASE_PROOF_NAME
    if not proof_file.is_file() or proof_file.is_symlink():
        raise ValueError(f"RELEASE worker is missing {RELEASE_PROOF_NAME} ancestry/coverage proof")
    proof = _loads_strict(proof_file.read_bytes())
    if not isinstance(proof, dict) or set(proof) != RELEASE_PROOF_KEYS:
        raise ValueError("Invalid VM release proof schema")
    if type(proof["format_version"]) is not int or proof["format_version"] != RELEASE_PROOF_FORMAT_VERSION or not isinstance(proof["objects"], dict):
        raise ValueError("Invalid VM release proof format_version or objects map")

    commits = {}
    trees = {}
    for oid, entry in proof["objects"].items():
        if (not isinstance(oid, str) or len(oid) != len(sha) or not COMMIT_OID_RE.fullmatch(oid)
                or not isinstance(entry, dict) or set(entry) != RELEASE_PROOF_OBJECT_KEYS
                or entry["kind"] not in ("commit", "tree") or not isinstance(entry["data"], str)):
            raise ValueError(f"Invalid object entry in VM release proof: {oid!r}")
        try:
            raw = base64.b64decode(entry["data"], validate=True)
        except ValueError as exc:
            raise ValueError(f"Invalid base64 in VM release proof for {oid}") from exc
        if _git_object_id(entry["kind"], raw, algo) != oid:
            raise ValueError(f"VM release proof object digest mismatch for {oid}")
        if entry["kind"] == "commit":
            commits[oid] = _parse_commit_object(raw)
        else:
            trees[oid] = raw

    if sha not in commits or _git_object_id("commit", base64.b64decode(proof["objects"][sha]["data"]), algo) != sha:
        raise ValueError("VM release proof does not contain WORK_CODE_SHA")
    if base64.b64decode(proof["objects"][sha]["data"]) != body:
        raise ValueError("VM release proof HEAD commit differs from .work-git-commit")

    def reachable(start):
        if start not in commits:
            return set()
        seen, stack = set(), [start]
        while stack:
            cur = stack.pop()
            if cur in seen or cur not in commits:
                continue
            seen.add(cur)
            stack.extend(commits[cur][1])
        return seen

    baseline_sha = ledger["baseline_sha"]
    if baseline_sha is not None:
        base_anc = reachable(baseline_sha)
        # Ensure every parent reachable from HEAD before hitting baseline_ancestors is verified in the proof.
        seen, stack = set(), [sha]
        while stack:
            cur = stack.pop()
            if cur in seen or cur in base_anc:
                continue
            if cur not in commits:
                raise ValueError(f"RELEASE refused: incomplete commit graph in VM release proof ({cur[:12]})")
            seen.add(cur)
            for parent in commits[cur][1]:
                if parent not in base_anc and parent not in commits:
                    raise ValueError(f"RELEASE refused: incomplete commit graph in VM release proof ({parent[:12]})")
                stack.append(parent)

    anc_cache = {}

    def anc(oid):
        if oid not in anc_cache:
            anc_cache[oid] = reachable(oid)
        return anc_cache[oid]

    def is_commit(oid):
        return oid in commits

    def is_ancestor(ancestor, descendant):
        return ancestor in anc(descendant)

    def rev_list(base, tip):
        return anc(tip) - anc(base)

    ledger_parts = ledger_relpath.split("/")

    def diff_non_ledger(commit, _relpath):
        tree_oid, parent_oids = commits[commit]
        if any(p not in commits for p in parent_oids):
            raise ValueError(f"RELEASE refused: missing parent commit for {commit[:12]} in VM release proof")
        return _diff_tree_non_ledger(tree_oid, [commits[p][0] for p in parent_oids], trees, hash_len, ledger_parts)

    return _verify_ledger_dag(
        ledger, sha,
        is_commit=is_commit,
        is_ancestor=is_ancestor,
        rev_list=rev_list,
        diff_non_ledger=diff_non_ledger,
        ledger_relpath=ledger_relpath,
        is_verified_pin_commit=lambda commit: _is_verified_pin_commit(repo, commit, git_mode=False),
    )


def verify_release_ledger(repo, head_sha=None, *, ledger_relpath=LEDGER_PATH):
    """Fail closed unless HEAD is clean and every post-baseline commit is covered by a foreign-family pass."""
    repo = Path(repo)
    git_check = _git_run(repo, "rev-parse", "--git-dir", check=False)
    if git_check.returncode != 0:
        return _verify_vm_ledger(repo, ledger_relpath)

    status = _git_run(repo, "--no-optional-locks", "-c", "core.fsmonitor=false",
                      "status", "--porcelain=v1", "--untracked-files=normal").stdout
    if status:
        raise ValueError("RELEASE refused: working tree is dirty")

    resolved_head = _git_run(repo, "rev-parse", "--verify", "HEAD^{commit}").stdout.decode("ascii").strip()
    if not COMMIT_OID_RE.fullmatch(resolved_head):
        raise ValueError("RELEASE refused: invalid HEAD commit SHA")
    if head_sha is not None and head_sha != resolved_head:
        raise ValueError(f"RELEASE refused: requested SHA {head_sha} does not match HEAD {resolved_head}")

    entry = _git_run(repo, "ls-tree", "--full-tree", resolved_head, "--", ledger_relpath).stdout
    match = re.fullmatch(
        rb"100644 blob ([a-f0-9]{40}|[a-f0-9]{64})\t" + re.escape(ledger_relpath.encode()) + rb"\n",
        entry,
    )
    if match is None:
        raise ValueError(f"RELEASE refused: {ledger_relpath} is not a committed regular file at HEAD")
    raw = _git_run(repo, "cat-file", "blob", match[1].decode("ascii")).stdout
    ledger = parse_review_ledger(raw)

    def rev_list(base, tip):
        return set(_git_run(repo, "rev-list", f"{base}..{tip}").stdout.decode("ascii").splitlines())

    def diff_non_ledger(commit, relpath):
        parents = _git_run(repo, "rev-list", "--parents", "-n", "1", commit).stdout.decode("ascii").strip().split()[1:]
        if len(parents) <= 1:
            changed = _git_run(
                repo, "diff-tree", "--no-commit-id", "--name-only", "-r", "--root", commit
            ).stdout.decode("utf-8").splitlines()
        else:
            raw_diff = _git_run(
                repo, "diff-tree", "--cc", "--no-commit-id", "--name-only", "-r", commit
            ).stdout.decode("utf-8").splitlines()
            changed = [line for line in raw_diff if line and line != commit]
        return [path for path in changed if path != relpath]

    return _verify_ledger_dag(
        ledger, resolved_head,
        is_commit=lambda sha: _is_commit(repo, sha),
        is_ancestor=lambda a, b: _is_ancestor(repo, a, b),
        rev_list=rev_list,
        diff_non_ledger=diff_non_ledger,
        ledger_relpath=ledger_relpath,
        is_verified_pin_commit=lambda commit: _is_verified_pin_commit(repo, commit, git_mode=True),
    )


def require_ccd_rule_decided():
    """Refuse RELEASE while cat1.config.CCD_MIN_N_OBS is None (owner has not decided the CCD-count threshold)."""
    from cat1 import config

    if config.CCD_MIN_N_OBS is None:
        raise ValueError(
            "RELEASE refused: cat1.config.CCD_MIN_N_OBS is None (owner has not decided the per-transit g_n_obs "
            f"threshold); see {config.CCD_RULE_RECORD}"
        )
    return config.CCD_MIN_N_OBS


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    check_rel = sub.add_parser("check-release", help="Verify the committed release review ledger against HEAD")
    check_rel.add_argument("--repo", type=Path, default=Path.cwd())
    args = parser.parse_args(argv)
    try:
        if args.action == "check-release":
            require_ccd_rule_decided()
            verify_release_ledger(args.repo)
            return 0
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"run_class: {exc}", file=sys.stderr)
        return 2
    return 2
