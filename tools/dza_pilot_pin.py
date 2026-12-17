"""Compute hashes, write the DZA run-list pilot approval JSON, and pin cat1/egress.py."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.dza_pilot_pin import main

    raise SystemExit(main())

import argparse
import ast
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess

from cat1 import egress


ROOT = Path(__file__).resolve().parents[1]
PURPOSE = "dza_runlist_pilot"
PIN_NAME = "DZA_PILOT_APPROVAL"
ALLOWED_PURPOSE_PINS = {
    "dza_range": "DZA_APPROVAL",
    "dza_runlist_pilot": "DZA_PILOT_APPROVAL",
    "dza_runlist_large": "DZA_LARGE_APPROVAL",
    "dza_runlist_large_rows": "DZA_LARGE_ROWS_APPROVAL",
}
DEFAULT_OWNER_GO = "research/owner_go_20261208_dza_runlist_pilot_100.txt"
# Roster object pinned from the frozen DZA run-list pilot release artifact.
ROSTER_OBJECT = "v1_release/dza/rosters/dza_runlist_pilot_100_20261208.json"
ROSTER_GENERATION = "1796697395871453"
ROSTER_BYTES = 1_009_974
ROSTER_SHA256 = "2d8d7e2ea89bd5c3e0623a687d31eaa0b898fabb79aac603180df2914720775a"
REVIEW_COMMIT_TOKEN = re.compile(r"[0-9a-f]{7,64}")
REVIEWED_BASE_FIELD = re.compile(
    r"^(?:\*\*)?reviewed_base(?:\*\*)?\s*:\s*(?:\*\*)?`?([0-9a-f]{7,64})`?(?:\*\*)?\s*$",
    re.IGNORECASE,
)
REVIEW_TITLE_RANGE = re.compile(r"^(?:\*\*|#\s+).*?\b([0-9a-f]{7,64})\.\.([0-9a-f]{7,64})\b")


def _git_command(repo, *args):
    return ["git", "--no-replace-objects", "-C", str(repo), *args]


def _git_env():
    return {**os.environ, "GIT_NO_LAZY_FETCH": "1"}


def _git_head(repo):
    head = subprocess.check_output(_git_command(repo, "rev-parse", "--verify", "HEAD"),
                                   env=_git_env(), text=True).strip()
    if not egress.CODE_SHA.fullmatch(head):
        raise ValueError(f"Invalid HEAD commit SHA: {head!r}")
    return head


def _normalize_ref(repo, raw_path):
    candidate = Path(raw_path)
    if candidate.is_absolute():
        try:
            rel = candidate.relative_to(repo)
        except ValueError as exc:
            raise egress.Denied(f"Path must stay inside the repository: {raw_path}") from exc
    else:
        rel = candidate
    ref = PurePosixPath(*rel.parts).as_posix()
    if not egress.RESEARCH_PATH.fullmatch(ref):
        raise egress.Denied(f"Path must be a clean research/ path: {raw_path}")
    return ref


def _check_no_symlinks(repo, rel_path):
    path = repo
    for part in PurePosixPath(rel_path).parts:
        path = path / part
        if path.is_symlink():
            raise egress.Denied(f"Refusing symlink in repository path: {rel_path}")
    return path


def _head_blob_entry(repo, rel_path):
    output = subprocess.check_output(
        _git_command(repo, "ls-tree", "--full-tree", "HEAD", "--", rel_path),
        env=_git_env(),
    )
    if not output:
        return None
    pattern = rb"100644 blob ([0-9a-f]{40}|[0-9a-f]{64})\t" + re.escape(rel_path.encode("utf-8")) + rb"\n"
    match = re.fullmatch(pattern, output)
    if match is None:
        raise egress.Denied(f"Tracked file at HEAD must be a non-executable regular blob: {rel_path}")
    return match.group(1).decode("ascii")


def _read_head_blob(repo, rel_path):
    if _head_blob_entry(repo, rel_path) is None:
        raise egress.Denied(f"File is not tracked at HEAD: {rel_path}")
    return subprocess.check_output(
        _git_command(repo, "cat-file", "blob", f"HEAD:{rel_path}"),
        env=_git_env(),
    )


def _is_allowed_untracked_pilot_review(repo, rel_path):
    parts = PurePosixPath(rel_path).parts
    if len(parts) != 4 or parts[:3] != ("research", "reviews", "dza_pilot"):
        return False
    if egress.PILOT_REVIEW_FILENAME.fullmatch(parts[3]) is None:
        return False
    path = _check_no_symlinks(repo, rel_path)
    return path.is_file() and not path.stat().st_mode & 0o111


def _check_clean_tree(repo, *, allow_untracked_pilot_reviews=True):
    output = subprocess.check_output(
        _git_command(repo, "--no-optional-locks", "-c", "core.fsmonitor=false",
                     "status", "--porcelain=v1", "-z", "--untracked-files=all"),
        env=_git_env(),
    )
    if not output:
        return
    entries = output.split(b"\0")
    for entry in entries:
        if not entry:
            continue
        if not entry.startswith(b"?? "):
            raise egress.Denied(f"Refusing dirty working tree: {entry.decode('utf-8', errors='replace')}")
        rel_path = entry[3:].decode("utf-8")
        if not (allow_untracked_pilot_reviews and _is_allowed_untracked_pilot_review(repo, rel_path)):
            raise egress.Denied(f"Refusing dirty working tree (disallowed untracked file): {rel_path}")


def _read_research_bytes(repo, ref, *, allow_untracked_pilot_review=False):
    path = _check_no_symlinks(repo, ref)
    if _head_blob_entry(repo, ref) is not None:
        return _read_head_blob(repo, ref)
    if allow_untracked_pilot_review and _is_allowed_untracked_pilot_review(repo, ref):
        return path.read_bytes()
    raise egress.Denied(f"Research file must be tracked at HEAD (or a new pilot review): {ref}")


def _hash_research_file(repo, ref, *, allow_untracked_pilot_review=False):
    raw = _read_research_bytes(repo, ref, allow_untracked_pilot_review=allow_untracked_pilot_review)
    return hashlib.sha256(raw).hexdigest()


def _set_pin_line(raw, reference, digest, *, pin_name=PIN_NAME):
    if pin_name not in ALLOWED_PURPOSE_PINS.values():
        raise egress.Denied(f"Refusing to pin unsupported or forbidden constant: {pin_name!r}")
    unpinned = f"{pin_name} = None".encode("ascii")
    lines = raw.split(b"\n")
    matches = [i for i, line in enumerate(lines) if line == unpinned]
    if len(matches) != 1:
        raise egress.Denied(f"Expected exactly one unpinned {pin_name} = None line in cat1/egress.py")
    index, = matches
    try:
        module = ast.parse(raw)
    except (SyntaxError, ValueError) as exc:
        raise egress.Denied("Invalid Python in cat1/egress.py") from exc
    targets = [node for node in ast.walk(module) if isinstance(node, ast.Name)
               and node.id == pin_name and not isinstance(node.ctx, ast.Load)]
    if (len(targets) != 1 or not any(
            isinstance(stmt, ast.Assign) and stmt.lineno == stmt.end_lineno == index + 1
            and stmt.targets == targets for stmt in module.body)):
        raise egress.Denied(f"Expected exactly one top-level assignment to {pin_name}")
    lines[index] = f'{pin_name} = ("{reference}", "{digest}")'.encode("ascii")
    updated = b"\n".join(lines)
    if egress._restore_reviewed_pin(updated, pin_name, reference, digest) != raw:
        raise egress.Denied("Updated pin line failed round-trip verification")
    return updated


def _resolve_commit(repo, token):
    if not isinstance(token, str) or not REVIEW_COMMIT_TOKEN.fullmatch(token):
        return None
    resolved = subprocess.run(
        _git_command(repo, "rev-parse", "--verify", "--quiet", f"{token}^{{commit}}"),
        env=_git_env(), capture_output=True, text=True,
    )
    return resolved.stdout.strip() if resolved.returncode == 0 else None


def _is_ancestor(repo, ancestor_sha, descendant_sha):
    return subprocess.run(
        _git_command(repo, "merge-base", "--is-ancestor", ancestor_sha, descendant_sha),
        env=_git_env(), capture_output=True,
    ).returncode == 0


def _review_sidecar_ref(ref):
    return ref[:-3] + ".meta.json" if ref.endswith(".md") else None


def _read_review_sidecar(repo, ref, review_raw):
    sidecar_ref = _review_sidecar_ref(ref)
    if sidecar_ref is None or _head_blob_entry(repo, sidecar_ref) is None:
        return None
    _check_no_symlinks(repo, sidecar_ref)
    raw = _read_head_blob(repo, sidecar_ref)
    try:
        doc = json.loads(raw.decode("utf-8"), object_pairs_hook=egress.unique_fields)
    except (UnicodeDecodeError, ValueError) as exc:
        raise egress.Denied(f"Invalid review sidecar JSON: {sidecar_ref}") from exc
    required = {"review_reference", "review_sha256", "reviewed_base", "reviewed_head"}
    if type(doc) is not dict or set(doc) != required:
        raise egress.Denied(f"Invalid review sidecar schema: {sidecar_ref}")
    if doc["review_reference"] != ref or doc["review_sha256"] != hashlib.sha256(review_raw).hexdigest():
        raise egress.Denied(f"Review sidecar reference or SHA-256 mismatch: {sidecar_ref}")
    base_sha = _resolve_commit(repo, doc["reviewed_base"])
    head_sha = _resolve_commit(repo, doc["reviewed_head"])
    if base_sha is None or head_sha is None or not _is_ancestor(repo, base_sha, head_sha):
        raise egress.Denied(f"Review sidecar reviewed_base must be an ancestor of reviewed_head: {sidecar_ref}")
    return base_sha, head_sha


def _inline_review_bases_and_heads(raw):
    heads = list(egress.review_declared_commits(raw))
    bases, seen, in_fence, in_header = [], set(), False, True
    for line in raw.decode("utf-8").splitlines():
        stripped = line.strip()
        if stripped.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence or not stripped:
            continue
        if re.match(r"^#{2,6}\s", stripped):
            in_header = False
            continue
        if line[:1].isspace() or stripped.startswith(("- ", "* ", "+ ", ">")) or re.match(r"^[0-9]+\.\s", stripped):
            continue
        match = REVIEWED_BASE_FIELD.fullmatch(stripped)
        if match is None and in_header and not re.search(r"\bgit\s+diff\b", stripped, re.IGNORECASE):
            match = egress.REVIEW_DIFF_HEADER.fullmatch(stripped)
        if match is not None and match.group(1) not in seen:
            seen.add(match.group(1))
            bases.append(match.group(1))
    return bases, heads


def _review_declared_range(repo, ref, raw, *, require_base=False):
    sidecar = _read_review_sidecar(repo, ref, raw)
    inline_bases, inline_heads = _inline_review_bases_and_heads(raw)
    resolved_heads = [sha for token in inline_heads if (sha := _resolve_commit(repo, token))]
    if sidecar is not None:
        base_sha, head_sha = sidecar
        if any(sha != head_sha for sha in resolved_heads):
            raise egress.Denied(f"Review sidecar reviewed_head disagrees with inline header: {ref}")
        return [base_sha], [head_sha]
    resolved_bases = [sha for token in inline_bases if (sha := _resolve_commit(repo, token))]
    if require_base:
        if not resolved_bases or not resolved_heads:
            raise egress.Denied(
                f"Review record {ref} must declare reviewed_base and reviewed_head (inline or in {_review_sidecar_ref(ref)})"
            )
        if not any(_is_ancestor(repo, base, head) for base in resolved_bases for head in resolved_heads):
            raise egress.Denied(f"Review record {ref} reviewed_base is not an ancestor of reviewed_head")
    return resolved_bases, resolved_heads


def _named_ancestor_commits(repo, review_entries, reviewed_parent, *,
                            allow_untracked_pilot_review=True, use_sidecars=False):
    found = set()
    for item in review_entries:
        if type(item) is not dict or set(item) != {"reference", "sha256"}:
            raise egress.Denied("Review coverage requires {reference, sha256} entries")
        ref = _normalize_ref(repo, item["reference"])
        raw = _read_research_bytes(repo, ref, allow_untracked_pilot_review=allow_untracked_pilot_review)
        egress.verify_review_bytes(ref, raw, expected_sha256=item["sha256"])
        heads = (_review_declared_range(repo, ref, raw, require_base=True)[1] if use_sidecars else
                 [sha for token in egress.review_declared_commits(raw) if (sha := _resolve_commit(repo, token))])
        for sha in heads:
            if _is_ancestor(repo, sha, reviewed_parent):
                found.add(sha)
    return found


def uncovered_code_commits(repo, approval, *, allow_untracked_pilot_review=True, use_sidecars=False):
    """Return commits changing shipped reviewed code not covered by pinned passing reviews."""
    repo = Path(repo).resolve()
    reviewed_parent = approval["reviewed_parent"]
    if not isinstance(reviewed_parent, str) or not egress.CODE_SHA.fullmatch(reviewed_parent):
        raise egress.Denied(f"Invalid reviewed_parent SHA: {reviewed_parent!r}")
    review_records = approval["review_records"]
    followup_reviews = approval.get("followup_reviews", ())
    if type(review_records) is not list or not review_records:
        raise egress.Denied("Pinned review_records must be a non-empty list")
    if not isinstance(followup_reviews, (list, tuple)):
        raise egress.Denied("Pinned followup_reviews must be a list")
    named = _named_ancestor_commits(
        repo, [*review_records, *followup_reviews], reviewed_parent,
        allow_untracked_pilot_review=allow_untracked_pilot_review,
        use_sidecars=use_sidecars,
    )
    if not named:
        raise egress.Denied("Pinned reviews do not declare any ancestor commit of reviewed_parent")
    return _uncovered_for_named(repo, reviewed_parent, named)


def _uncovered_for_named(repo, reviewed_parent, named):
    env = _git_env()
    sha_len = len(reviewed_parent)
    output = subprocess.check_output(
        _git_command(repo, "rev-list", reviewed_parent, "--not", *sorted(named)),
        env=env, text=True,
    )
    tree_cache = {}

    def code_state(commit_sha):
        if commit_sha not in tree_cache:
            raw_commit = subprocess.check_output(_git_command(repo, "cat-file", "commit", commit_sha), env=env)
            tree_sha, parents = egress._parse_git_commit(raw_commit, sha_len)
            raw_tree = subprocess.check_output(_git_command(repo, "cat-file", "tree", tree_sha), env=env)
            state = egress._reviewed_code_state(
                raw_tree, sha_len,
                load_tree=lambda oid: subprocess.check_output(_git_command(repo, "cat-file", "tree", oid), env=env),
            )
            tree_cache[commit_sha] = (state, parents)
        return tree_cache[commit_sha]

    uncovered = []
    for sha in (line.strip() for line in output.splitlines() if line.strip()):
        state, parents = code_state(sha)
        if not parents or any(code_state(parent)[0] != state for parent in parents):
            uncovered.append(sha)
    return uncovered


def _check_no_failing_reviews_at_or_after(repo, review_refs, covering_heads):
    dirs = sorted({PurePosixPath(ref).parent.as_posix() for ref in review_refs} | {"research/reviews/dza_large"})
    seen_refs = set()
    for rev_dir in dirs:
        listed = subprocess.check_output(
            _git_command(repo, "ls-tree", "-r", "--full-tree", "HEAD", "--", rev_dir), env=_git_env(),
        )
        for line in listed.splitlines():
            _, _, path_bytes = line.partition(b"\t")
            cand_ref = path_bytes.decode("utf-8") if path_bytes else ""
            if (not cand_ref or cand_ref in seen_refs or not cand_ref.endswith(".md")
                    or egress.REVIEW_FAMILY.fullmatch(PurePosixPath(cand_ref).stem) is None):
                continue
            seen_refs.add(cand_ref)
            cand_raw = _read_head_blob(repo, cand_ref)
            try:
                lines = [entry for entry in cand_raw.decode("utf-8").splitlines() if entry.strip()]
            except UnicodeDecodeError as exc:
                raise egress.Denied(f"Unreadable review record {cand_ref}") from exc
            if tuple(lines[-2:]) == egress.REVIEW_VERDICT:
                continue
            sidecar = _read_review_sidecar(repo, cand_ref, cand_raw)
            if sidecar is not None:
                fail_heads = [sidecar[1]]
            else:
                tokens = list(egress.review_declared_commits(cand_raw))
                title_match = REVIEW_TITLE_RANGE.match(lines[0].strip()) if lines else None
                if title_match is not None and title_match.group(2) not in tokens:
                    tokens.append(title_match.group(2))
                fail_heads = [sha for token in tokens if (sha := _resolve_commit(repo, token))]
            if not fail_heads or any(
                not any(fh != ch and _is_ancestor(repo, fh, ch) for ch in covering_heads)
                for fh in fail_heads
            ):
                raise egress.Denied(
                    f"Refusing to pin: failing review record {cand_ref} is at or after covering HEAD"
                )


def _verify_roster_args(roster_object, roster_generation, roster_bytes, roster_sha256, *,
                        roster_file=None, is_pilot=True, is_large=None, require_controls=False):
    pattern = re.escape(egress.DZA_ROSTER_PREFIX) + r"[A-Za-z0-9][A-Za-z0-9_-]{0,99}\.json"
    if (not isinstance(roster_object, str) or not re.fullmatch(pattern, roster_object)
            or not isinstance(roster_generation, str) or not re.fullmatch(r"[1-9][0-9]{0,19}", roster_generation)
            or type(roster_bytes) is not int or not 0 < roster_bytes <= 16_000_000
            or not isinstance(roster_sha256, str) or not egress.HEX_SHA256.fullmatch(roster_sha256)):
        raise egress.Denied("Invalid DZA roster object, generation, bytes, or SHA-256")
    if roster_file is not None:
        path = Path(roster_file)
        if any(part.is_symlink() for part in (path, *path.parents)) or not path.is_file():
            raise egress.Denied("Missing or symlinked local DZA roster file")
        raw = path.read_bytes()
        if len(raw) != roster_bytes or hashlib.sha256(raw).hexdigest() != roster_sha256:
            raise egress.Denied("Local DZA roster file bytes or SHA-256 mismatch")
        large = (not is_pilot) if is_large is None else is_large
        parsed = egress._parse_dza_roster(raw, pilot=is_pilot, large=large)
        if require_controls and not parsed["calibration_controls"]:
            raise egress.Denied("Control-star DZA roster must have non-empty calibration_controls")


def pin_scoped_approval(repo, *, purpose, expect_head, reviews, followups=(), owner_go,
                        roster_object, roster_generation, roster_bytes, roster_sha256,
                        stage=None, builder_family=None, go_kind=None, index_manifest_sha256=None,
                        projected_bytes=None, scope=None, run_list_sha256=None, source_count=None,
                        products=None, shard_count=None, column_set_sha256=None,
                        roster_file=None, approval_date=None, output=None, require_controls=False):
    """Write a scoped DZA approval JSON for verified HEAD and set its pin line without committing."""
    if purpose not in ALLOWED_PURPOSE_PINS:
        raise egress.Denied(f"Refusing unsupported or forbidden DZA pin purpose: {purpose!r}")
    pin_name = ALLOWED_PURPOSE_PINS[purpose]
    is_pilot = purpose == "dza_runlist_pilot"
    is_controls = purpose == "dza_range"
    is_rows = purpose == "dza_runlist_large_rows"
    rows_only = (
        go_kind, index_manifest_sha256, projected_bytes, scope, run_list_sha256,
        source_count, products, shard_count, column_set_sha256,
    )
    if is_pilot:
        if stage is not None:
            raise egress.Denied("DZA pilot approval does not accept a stage field")
        if builder_family is not None or any(v is not None for v in rows_only):
            raise egress.Denied("DZA pilot approval does not accept builder_family or rows-stage fields")
    elif is_controls:
        if stage is not None:
            raise egress.Denied("DZA control-star approval (dza_range) does not accept a stage field")
        if any(v is not None for v in rows_only):
            raise egress.Denied("DZA control-star approval (dza_range) does not accept rows-stage fields")
        if not isinstance(builder_family, str) or builder_family not in egress.BUILDER_FAMILIES:
            raise egress.Denied("DZA control-star approval requires builder_family in ('anthropic', 'google', 'openai')")
    elif is_rows:
        from cat1 import fetch_dza_sharded, fetch_esa as esa
        if stage != "rows":
            raise egress.Denied("DZA large rows approval requires stage = 'rows'")
        if not isinstance(builder_family, str) or builder_family not in egress.BUILDER_FAMILIES:
            raise egress.Denied("DZA large rows approval requires builder_family in ('anthropic', 'google', 'openai')")
        if (go_kind not in ("delegated_vote_model_deputy", "owner_answer")
                or not isinstance(index_manifest_sha256, str) or not egress.HEX_SHA256.fullmatch(index_manifest_sha256)
                or type(projected_bytes) is not int or projected_bytes <= 0
                or scope not in ("full_run_list", "candidates_and_controls")
                or not isinstance(run_list_sha256, str) or not egress.HEX_SHA256.fullmatch(run_list_sha256)
                or type(source_count) is not int or source_count <= 0
                or list(products or ()) != sorted(egress.DZA_PRODUCTS)
                or type(shard_count) is not int or not 1 <= shard_count <= fetch_dza_sharded.MAX_SHARDS
                or not isinstance(column_set_sha256, str) or not egress.HEX_SHA256.fullmatch(column_set_sha256)):
            raise egress.Denied("DZA large rows approval requires valid go_kind, manifest hash, projected_bytes, scope, run_list_sha256, source_count, products, shard_count, and column_set_sha256")
        if column_set_sha256 != esa.dza_column_set_hash():
            raise egress.Denied("DZA large rows approval column_set_sha256 differs from current esa.SCHEMAS")
    else:
        if stage != "index":
            raise egress.Denied("DZA large index approval requires stage = 'index'")
        if any(v is not None for v in rows_only):
            raise egress.Denied("DZA large index approval does not accept rows-stage fields")
        if not isinstance(builder_family, str) or builder_family not in egress.BUILDER_FAMILIES:
            raise egress.Denied("DZA large index approval requires builder_family in ('anthropic', 'google', 'openai')")
    _verify_roster_args(
        roster_object, roster_generation, roster_bytes, roster_sha256,
        roster_file=roster_file, is_pilot=is_pilot,
        is_large=not is_pilot and not is_controls,
        require_controls=require_controls or is_controls,
    )

    repo = Path(repo).resolve()
    if not isinstance(expect_head, str) or not egress.CODE_SHA.fullmatch(expect_head):
        raise egress.Denied(f"--expect-head must be a full Git commit SHA: {expect_head!r}")
    reviewed_parent = _git_head(repo)
    if reviewed_parent != expect_head:
        raise egress.Denied(f"HEAD {reviewed_parent} does not match --expect-head {expect_head}")
    _check_clean_tree(repo, allow_untracked_pilot_reviews=is_pilot)

    if approval_date is None:
        approval_date = datetime.now(timezone.utc).date().isoformat()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", approval_date) or date.fromisoformat(approval_date).isoformat() != approval_date:
        raise egress.Denied(f"Invalid ISO approval date: {approval_date!r}")
    default_name = (
        f"research/dza_controls_approval_{approval_date.replace('-', '')}.json"
        if is_controls else f"research/{purpose}_approval_{approval_date.replace('-', '')}.json"
    )
    output_ref = _normalize_ref(repo, output if output is not None else default_name)
    if not output_ref.endswith(".json"):
        raise egress.Denied("Approval output path must end with .json")
    owner_go_ref = _normalize_ref(repo, owner_go)
    if (is_rows and not owner_go_ref.startswith(("research/owner_answer", "research/owner_go"))
            and go_kind != "delegated_vote_model_deputy"):
        raise egress.Denied("Delegated vote go record must set go_kind = 'delegated_vote_model_deputy'")
    owner_go_sha = _hash_research_file(repo, owner_go_ref, allow_untracked_pilot_review=False)

    review_entries = []
    foreign_reviews = []
    suffixes = set()
    for raw_path in reviews:
        ref = _normalize_ref(repo, raw_path)
        raw = _read_research_bytes(repo, ref, allow_untracked_pilot_review=is_pilot)
        sha = hashlib.sha256(raw).hexdigest()
        suffix = egress.verify_review_bytes(ref, raw, expected_sha256=sha)
        if suffix != egress.INTERIM_REVIEW_SUFFIX:  # interim reviews never count for the pilot two-family rule
            suffixes.add(suffix)
        entry = {"reference": ref, "sha256": sha}
        review_entries.append(entry)
        if not is_pilot:
            _review_declared_range(repo, ref, raw, require_base=True)
            if egress.REVIEW_SUFFIX_TO_FAMILY[suffix] != builder_family:
                foreign_reviews.append(entry)
    if is_pilot:
        if len(review_entries) < 2 or len(suffixes) < 2:
            raise egress.Denied("DZA approval requires review records from at least two reviewer families")
    else:
        # Owner decision D25 = (a) (research/owner_answer_20261208_d25_external_one_review.txt;
        # see also D24 in research/owner_answer_20261208_d24_one_foreign_family.txt):
        # for external paths, one passed review from a foreign model family suffices.
        if not foreign_reviews:
            raise egress.Denied(
                "DZA large index approval requires at least one passing review from a family other than builder_family"
            )

    followup_entries = []
    foreign_followups = []
    for raw_path in followups:
        ref = _normalize_ref(repo, raw_path)
        raw = _read_research_bytes(repo, ref, allow_untracked_pilot_review=is_pilot)
        sha = hashlib.sha256(raw).hexdigest()
        suffix = egress.verify_review_bytes(ref, raw, expected_sha256=sha)
        entry = {"reference": ref, "sha256": sha}
        followup_entries.append(entry)
        if not is_pilot:
            _review_declared_range(repo, ref, raw, require_base=True)
            if egress.REVIEW_SUFFIX_TO_FAMILY[suffix] != builder_family:
                foreign_followups.append(entry)

    evidence = [(owner_go_ref, owner_go_sha),
                *((item["reference"], item["sha256"]) for item in (*review_entries, *followup_entries))]
    if len({path for path, _ in evidence}) != len(evidence) or len({sha for _, sha in evidence}) != len(evidence):
        raise egress.Denied("DZA approval requires distinct owner and review records")

    record = {
        "bytes": roster_bytes,
        "date": approval_date,
        "generation": roster_generation,
        "object": roster_object,
        "purpose": purpose,
        "reviewed_parent": reviewed_parent,
        "sha256": roster_sha256,
    }
    if not is_controls:
        record["owner_go_reference"] = owner_go_ref
        record["owner_go_sha256"] = owner_go_sha
        record["review_records"] = review_entries
        if stage is not None:
            record["stage"] = stage
        if builder_family is not None:
            record["builder_family"] = builder_family
        if is_rows:
            record.update(
                go_kind=go_kind,
                index_manifest_sha256=index_manifest_sha256,
                projected_bytes=projected_bytes,
                scope=scope,
                run_list_sha256=run_list_sha256,
                source_count=source_count,
                products=list(products),
                shard_count=shard_count,
                column_set_sha256=column_set_sha256,
            )
        if followup_entries:
            record["followup_reviews"] = followup_entries

    if is_pilot:
        uncovered = uncovered_code_commits(repo, record, allow_untracked_pilot_review=True)
        if uncovered:
            raise egress.Denied(f"Refusing to pin with uncovered code commits: {', '.join(uncovered)}")
    else:
        foreign_named = _named_ancestor_commits(
            repo, [*foreign_reviews, *foreign_followups], reviewed_parent,
            allow_untracked_pilot_review=False, use_sidecars=True,
        )
        if not foreign_named:
            raise egress.Denied("Foreign-family passing reviews do not declare any ancestor commit of reviewed_parent")
        uncovered = _uncovered_for_named(repo, reviewed_parent, foreign_named)
        if uncovered:
            raise egress.Denied(f"Refusing to pin with uncovered code commits: {', '.join(uncovered)}")
        covering_heads = {sha for sha in foreign_named if not _uncovered_for_named(repo, reviewed_parent, {sha})}
        _check_no_failing_reviews_at_or_after(
            repo, [item["reference"] for item in (*review_entries, *followup_entries)], covering_heads or foreign_named
        )

    approval_bytes = (json.dumps(record, indent=2, sort_keys=True) + "\n").encode("utf-8")
    approval_sha256 = hashlib.sha256(approval_bytes).hexdigest()

    egress_path = _check_no_symlinks(repo, "cat1/egress.py")
    if not egress_path.is_file():
        raise egress.Denied("Missing regular cat1/egress.py")
    head_egress = _read_head_blob(repo, "cat1/egress.py")
    if egress_path.read_bytes() != head_egress:
        raise egress.Denied("Working-tree cat1/egress.py differs from HEAD")
    updated_egress = _set_pin_line(head_egress, output_ref, approval_sha256, pin_name=pin_name)

    output_path = repo
    for part in PurePosixPath(output_ref).parts[:-1]:
        output_path = output_path / part
        if output_path.is_symlink():
            raise egress.Denied(f"Refusing symlink in output directory: {output_ref}")
    output_path.mkdir(parents=True, exist_ok=True)
    target = output_path / PurePosixPath(output_ref).name
    if target.is_symlink():
        raise egress.Denied(f"Refusing symlink at output path: {output_ref}")
    with target.open("xb") as stream:
        stream.write(approval_bytes)
    egress_path.write_bytes(updated_egress)
    egress.verify_research_record(output_ref, approval_sha256, root=repo)
    return dict(record, approval_reference=output_ref, approval_sha256=approval_sha256)


def pin_approval(repo, *, expect_head, reviews, followups=(), owner_go=DEFAULT_OWNER_GO,
                 approval_date=None, output=None):
    """Write the DZA pilot approval JSON for verified HEAD and set the pin line without committing."""
    return pin_scoped_approval(
        repo,
        purpose=PURPOSE,
        expect_head=expect_head,
        reviews=reviews,
        followups=followups,
        owner_go=owner_go,
        roster_object=ROSTER_OBJECT,
        roster_generation=ROSTER_GENERATION,
        roster_bytes=ROSTER_BYTES,
        roster_sha256=ROSTER_SHA256,
        approval_date=approval_date,
        output=output,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expect-head", required=True,
                        help="Required full Git commit SHA expected at HEAD")
    parser.add_argument("--review", action="append", nargs="+", required=True,
                        help="Pinned review record path(s) under research/reviews/")
    parser.add_argument("--followup", action="append", nargs="+", default=[],
                        help="Optional follow-up review record path(s) under research/reviews/")
    parser.add_argument("--owner-go", default=DEFAULT_OWNER_GO,
                        help="Owner-go record path under research/")
    parser.add_argument("--date", dest="approval_date", default=None,
                        help="ISO approval date YYYY-MM-DD (defaults to UTC today)")
    parser.add_argument("--output", default=None,
                        help="Output approval JSON path under research/")
    parser.add_argument("--repo", type=Path, default=ROOT,
                        help="Repository root (defaults to this checkout)")
    args = parser.parse_args(argv)
    reviews = [item for group in args.review for item in group]
    followups = [item for group in args.followup for item in group]
    result = pin_approval(
        args.repo,
        expect_head=args.expect_head,
        reviews=reviews,
        followups=followups,
        owner_go=args.owner_go,
        approval_date=args.approval_date,
        output=args.output,
    )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0
