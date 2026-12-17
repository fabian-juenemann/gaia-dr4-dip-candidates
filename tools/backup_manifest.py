"""Hash regular workspace files into a sorted backup manifest."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.backup_manifest import main

    raise SystemExit(main())

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
import fnmatch
import hashlib
import json
import os
from pathlib import Path, PureWindowsPath
import re
import shutil
import stat
import sys
from uuid import uuid4

from tools.run_class import (
    RUN_MANIFEST_NAME,
    build_run_manifest_bytes,
    manifest_stamp,
    parse_run_manifest,
    require_release_manifest,
    require_release_manifest_bytes,
    require_run_manifest,
    validate_run_class,
)

CHUNK = 1024 * 1024
SCRATCH_PREFIX = "private-work-"
SCRATCH_ROOTS = ("REBUILD_DATA_ROOT", "REBUILD_OUTPUT_ROOT", "WORK_OUT", "REBUILD_LEGACY_ROOT")
RUN_SCRATCH = "RUN_SCRATCH_ROOT"
LEGACY_SCRATCH = ("sso-work-", "scan-law-work-", "detector-replay-work-", "packet-archive-",
                  "packet-shards-", "dza-index-", "gaia-calibration-input-", "gaia-source-", "c1-freeze-")


def workspace_base(base, *protected):
    roots = [*filter(None, protected), *(os.environ[k] for k in SCRATCH_ROOTS if os.environ.get(k))]
    base = Path(base).resolve()
    if any(base.is_relative_to(Path(root).resolve()) for root in roots):
        raise ValueError("Temporary directory must be outside rebuild data and output trees")
    return base


def validate_run_scratch(path, *protected):
    root = Path(path)
    if root != workspace_base(root, *protected) or not root.is_dir():
        raise ValueError("Missing or unsafe run scratch root")
    return root


def check_output_name(relative):
    for name in path_parts(relative):
        if (name.startswith((SCRATCH_PREFIX, "tmp", *LEGACY_SCRATCH, "."))
                or name.endswith((".tmp", ".partial", ".part"))):
            raise ValueError(f"Scratch or hidden member in output tree: {relative}")
        if exclusion((name,)) or name.casefold() in {"access_tokens.db", "auth.json", "credentials.json"}:
            raise ValueError(f"Excluded member in output tree: {relative}")


@dataclass(frozen=True)
class OutputMembers:
    """Declare required paths and optional, full-match patterns for individual path components."""

    required: tuple = ()
    optional: tuple = ()
    patterns: tuple = ()

    def rules(self):
        return tuple(path.split("/") for path in (*map(re.escape, self.required),
                                                 *map(re.escape, self.optional), *self.patterns))

    def under(self, directory):
        return OutputMembers(tuple(f"{directory}/{name}" for name in self.required),
                             tuple(f"{directory}/{name}" for name in self.optional),
                             tuple(f"{re.escape(directory)}/{rule}" for rule in self.patterns))


def match_components(parts, rule):
    return all(re.fullmatch(pattern, name) for name, pattern in zip(parts, rule))


def output_inventory(root, members=None, *, partial=False):
    """Inspect every member, including empty directories and hidden staging siblings."""
    files = {}
    rules = () if members is None else members.rules()

    def walk(path, relative):
        info = path.lstat()
        is_dir = stat.S_ISDIR(info.st_mode)
        if relative:
            check_output_name(relative)
            parts = relative.split("/")
            if members is not None and not any(
                (len(parts) < len(rule) if is_dir else len(parts) == len(rule)) and match_components(parts, rule)
                for rule in rules
            ):
                raise ValueError(f"Unlisted output member in output tree: {relative}")
        if is_dir:
            for child in path.iterdir():
                walk(child, f"{relative}/{child.name}" if relative else child.name)
        elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
            files[relative] = [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]
        else:
            raise ValueError(f"Non-regular or linked member in output tree: {relative or '.'}")

    walk(root, "" if stat.S_ISDIR(root.lstat().st_mode) else root.name)
    if members is not None and not partial and set(members.required) - files.keys():
        raise ValueError("Output tree does not match the completed publication's file list")
    return files


def check_output_members(root, expected):
    try:
        if not stat.S_ISDIR(root.lstat().st_mode):
            raise ValueError("Expected a directory")
        return output_inventory(root, OutputMembers(required=tuple(expected)))
    except ValueError as exc:
        raise ValueError(f"Output tree does not match the completed publication's file list: {exc}") from exc


def upload_root():
    value = os.environ.get("WORK_OUT")
    if value and os.environ.get(RUN_SCRATCH):
        return Path(value).absolute()
    return None


def refuse_upload_root(*paths):
    """Stop a CLI before any write when an output path lies inside the runner's upload root WORK_OUT.

    For tools that register no publication record (staged_output, publish_output, record_output): a file they
    wrote into WORK_OUT would make check_run_output fail after the job ("Run output has missing, changed or
    unregistered files", run CTLSTAGEB 2026-12-10 21:12Z), so the whole output tree would not upload. None and
    gs:// paths pass. Class guard: tests/test_backup_manifest_writers.py.
    """
    root = os.environ.get("WORK_OUT")
    if not root:
        return
    root = Path(root).resolve()
    for path in paths:
        if path is None or str(path).startswith("gs://"):
            continue
        if Path(path).resolve().is_relative_to(root):
            raise SystemExit(f"Output path {path} is inside WORK_OUT ({root}); this tool registers no publication "
                             "record there, so the run output boundary would refuse the whole upload. Write "
                             "outside WORK_OUT.")


def publication_records(root):
    if root != upload_root() or root.resolve() != root:
        raise ValueError("Missing or unsafe run output boundary")
    directory = validate_run_scratch(os.environ[RUN_SCRATCH], root) / "completed-output"
    directory.mkdir(mode=0o700, exist_ok=True)
    if directory.is_symlink():
        raise ValueError("Publication records cannot use a symlink")
    return directory


def publication_base(destination):
    root = upload_root()
    if root is not None and root.resolve() != root:
        raise ValueError("Missing or unsafe run output boundary")
    if destination.resolve() != destination:
        raise ValueError(f"Publication destination is not canonical: {destination}")
    if root is not None and destination.is_relative_to(root):
        relative = destination.relative_to(root)
        if relative.parts:
            check_output_name(relative.as_posix())
        return root
    return None


def publish_output(source, destination, *, members, move=False):
    """Install one declared product and record the exact installed files out of tree."""
    if not isinstance(members, OutputMembers):
        raise ValueError("An output member contract is required")
    source, destination = Path(source), Path(destination).absolute()
    root = publication_base(destination)
    if destination.exists() and (destination != root or not destination.is_dir() or any(destination.iterdir())):
        raise ValueError(f"Publication destination is not fresh: {destination}")
    if source.resolve() != source.absolute() or source.absolute() == destination:
        raise ValueError("Unsafe publication source")
    prepared = output_inventory(source, members)
    is_tree = source.is_dir()
    if not is_tree and source.name != destination.name:
        raise ValueError("A published file must keep its declared name")
    if root is not None:
        publication_records(root)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if move and source.stat().st_dev == destination.parent.stat().st_dev:
        source.replace(destination)
    else:
        sibling = destination.parent / f".output-publish-{uuid4().hex}"
        sibling.mkdir(mode=0o700)
        try:
            ready = sibling / destination.name
            if is_tree:
                shutil.copytree(source, ready, symlinks=True)
            else:
                shutil.copyfile(source, ready, follow_symlinks=False)
            copied = output_inventory(ready, members)
            if copied.keys() != prepared.keys():
                raise ValueError("File list changed while preparing output publication")
            prepared = copied
            ready.replace(destination)
        finally:
            shutil.rmtree(sibling)
    record_output(destination, members=members, prepared=prepared if is_tree else None)


def record_output(destination, *, members, prepared=None):
    """Record an atomic install performed by a caller that needs directory-FD operations."""
    if not isinstance(members, OutputMembers):
        raise ValueError("An output member contract is required")
    destination = Path(destination).absolute()
    root = publication_base(destination)
    if root is not None:
        try:
            files = output_inventory(destination, members)
        except ValueError as exc:
            if prepared is not None:
                raise ValueError(f"Output files changed during atomic publication: {exc}") from exc
            raise
        if prepared is not None and files != prepared:
            raise ValueError("Output files changed during atomic publication")
        base = destination.relative_to(root) if destination.is_dir() else destination.parent.relative_to(root)
        entries = {(base / name).as_posix(): info for name, info in files.items()}
        records = publication_records(root)
        token = uuid4().hex
        pending = records / f"{token}.pending"
        with pending.open("x", encoding="utf-8") as stream:
            json.dump(entries, stream)
        pending.rename(records / f"{token}.json")


@contextmanager
def staged_output(destination, *, members, diagnostics=()):
    """Stage run output privately and validate declared members before installing it."""
    if not isinstance(members, OutputMembers):
        raise ValueError("An output member contract is required")
    destination = Path(destination)
    root = upload_root()
    inside = root is not None and (destination.resolve().is_relative_to(root.resolve())
                                   or destination.absolute().is_relative_to(root))
    if not inside:
        yield destination
        if destination.exists() or destination.is_symlink() or members.required:
            output_inventory(destination, members)
        return
    publication_base(destination.absolute())
    if destination.exists() and (destination.absolute() != root or not destination.is_dir() or any(root.iterdir())):
        raise ValueError("Choose a fresh run output destination")
    area = validate_run_scratch(os.environ[RUN_SCRATCH], root) / f"output-stage-{uuid4().hex}"
    area.mkdir(mode=0o700)
    try:
        ready = area / destination.name
        try:
            yield ready
        except Exception:
            if diagnostics and ready.is_dir():
                publish_diagnostics(ready, destination, members, diagnostics)
            raise
        if ready.exists() or ready.is_symlink() or members.required:
            publish_output(ready, destination, members=members, move=True)
    finally:
        shutil.rmtree(area)


def publish_diagnostics(source, destination, members, diagnostic_paths):
    """Validate the failed tree, then publish only its explicitly named diagnostic files."""
    source, destination = Path(source), Path(destination).absolute()
    files = output_inventory(source, members, partial=True)
    rules = OutputMembers(patterns=diagnostic_paths).rules()
    selected = tuple(name for name in files if any(
        len(parts := name.split("/")) == len(rule) and match_components(parts, rule) for rule in rules))
    if not selected:
        return
    scratch = validate_run_scratch(os.environ[RUN_SCRATCH], source, destination)
    area = scratch / f"diagnostic-stage-{uuid4().hex}"
    area.mkdir(mode=stat.S_IMODE(source.stat().st_mode) & 0o700)
    try:
        for name in selected:
            target = area / name
            target.parent.mkdir(parents=True, exist_ok=True)
            with open_regular(source, name) as stream, target.open("xb") as output:
                shutil.copyfileobj(stream, output)
        publish_output(area, destination, members=OutputMembers(required=selected), move=True)
    finally:
        if area.exists():
            shutil.rmtree(area)


def check_run_output(root, tree=None):
    """Fail closed before recursive upload. Return the number of eligible files."""
    root = Path(root).absolute()
    tree = root if tree is None else tree
    if not stat.S_ISDIR(tree.lstat().st_mode):
        raise ValueError("Run output root must be a real directory")
    actual = output_inventory(tree)
    expected = {}
    for path in publication_records(root).iterdir():
        if not re.fullmatch(r"[a-f0-9]{32}\.json", path.name) or not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError("Unfinished or unsafe run output publication record")
        entries = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(entries, dict) or expected.keys() & entries.keys():
            raise ValueError("Invalid or conflicting run output publication records")
        expected.update(entries)
    if expected != actual:
        raise ValueError("Run output has missing, changed or unregistered files")
    return len(actual)


def _hash_tree_files(tree, *, exclude=frozenset()):
    entries = {}
    for rel in sorted(output_inventory(tree)):
        if rel in exclude:
            continue
        with open_regular(tree, rel) as stream:
            digest, size = digest_file(stream)
        entries[rel] = {"bytes": size, "sha256": digest}
    return entries


def write_run_manifest(root, run_class=None, *, commit_sha=None, hash_files=True):
    """Write run_manifest.json atomically into root with the central run_class stamp."""
    root = Path(root).absolute()
    if not root.is_dir() or root.is_symlink():
        raise ValueError(f"Run manifest target must be a real directory: {root}")
    effective = validate_run_class(os.environ.get("RUN_CLASS") if run_class is None else run_class)
    sha = (os.environ.get("WORK_CODE_SHA") or None) if commit_sha is None else commit_sha
    entries = _hash_tree_files(root, exclude=frozenset({RUN_MANIFEST_NAME})) if hash_files else {}
    raw = build_run_manifest_bytes(effective, entries, commit_sha=sha)
    target = root / RUN_MANIFEST_NAME
    if target.is_symlink():
        raise ValueError(f"Refusing to overwrite symlinked {RUN_MANIFEST_NAME}")
    sibling = root / f".manifest-stage-{uuid4().hex}"
    try:
        with sibling.open("xb") as stream:
            stream.write(raw)
        sibling.replace(target)
    finally:
        if sibling.exists():
            sibling.unlink()
    return target


def stamp_run_output(root, *, run_class=None, commit_sha=None):
    """Publish run_manifest.json through the output boundary when root has published outputs."""
    root = Path(root).absolute()
    effective = validate_run_class(os.environ.get("RUN_CLASS") if run_class is None else run_class)
    if not check_run_output(root):
        return ""
    target = root / RUN_MANIFEST_NAME
    if target.exists() or target.is_symlink():
        parsed = parse_run_manifest(target.read_bytes())
        expected_stamp = manifest_stamp(effective)
        if parsed["run_class"] != expected_stamp:
            raise ValueError(
                f"Existing {RUN_MANIFEST_NAME} has run_class={parsed['run_class']!r}, expected {expected_stamp!r}"
            )
        return str(target)
    sha = (os.environ.get("WORK_CODE_SHA") or None) if commit_sha is None else commit_sha
    entries = _hash_tree_files(root, exclude=frozenset({RUN_MANIFEST_NAME}))
    raw = build_run_manifest_bytes(effective, entries, commit_sha=sha)
    area = validate_run_scratch(os.environ[RUN_SCRATCH], root) / f"manifest-stage-{uuid4().hex}"
    area.mkdir(mode=0o700)
    try:
        staged = area / RUN_MANIFEST_NAME
        with staged.open("xb") as stream:
            stream.write(raw)
        publish_output(staged, target, members=OutputMembers(required=(RUN_MANIFEST_NAME,)), move=True)
    finally:
        if area.exists():
            shutil.rmtree(area)
    return str(target)


def seal_run_output(root, *, run_class=None):
    root = Path(root).absolute()
    effective = validate_run_class(os.environ.get("RUN_CLASS") if run_class is None else run_class)
    if not check_run_output(root):
        return ""
    # Detach the checked tree from its public-to-the-worker path. A late new
    # file at that path cannot enter the recursive upload.
    sealed = validate_run_scratch(os.environ[RUN_SCRATCH], root) / "sealed-upload"
    sealed.mkdir(mode=0o700)
    tree = sealed / root.name
    root.rename(tree)
    check_run_output(root, tree)
    manifest_file = tree / RUN_MANIFEST_NAME
    expected_stamp = manifest_stamp(effective)
    if manifest_file.exists() or manifest_file.is_symlink():
        parsed = parse_run_manifest(manifest_file.read_bytes())
        if parsed["run_class"] != expected_stamp:
            raise ValueError(
                f"Sealed {RUN_MANIFEST_NAME} has run_class={parsed['run_class']!r}, expected {expected_stamp!r}"
            )
        actual_files = set(output_inventory(tree)) - {RUN_MANIFEST_NAME}
        if set(parsed["files"]) != actual_files:
            raise ValueError(f"Sealed {RUN_MANIFEST_NAME} file list does not match output tree")
    else:
        write_run_manifest(tree, effective)
    return str(tree)


# Rebuild's local output contract. Optional members cover partial runs and exact seed subsets,
# not arbitrary producers. A pattern matches a whole relative path, one component at a time.
ESA_SOURCE_PRODUCTS = ("source", "gaia_gap", "veb", "nss", "rvs_orbit", "field", "phot", "ast", "af",
                       "spurious_signal", "all_source_photometry")
ESA_ENDPOINT_SUFFIX = r"(?:-(?:ari|obspm|aip|bucket|dza|disabled))?\.parquet"


def esa_request_pattern(products):
    return rf"(?:{'|'.join(products)})-[0-9a-f]{{64}}{ESA_ENDPOINT_SUFFIX}"


ESA_EVENT_LOG = "gaia-dr4-event-log.zip"


def esa_output(products, *, requests, seed=False, auxiliary=()):
    return OutputMembers(
        optional=(*(f"{name}.parquet" for name in products), "log.parquet", "summary.json", "phot_batches.jsonl",
                  *(("seed.json",) if seed else ()), *auxiliary),
        patterns=(rf"requests/{esa_request_pattern(requests)}", r"bucket_provenance/[0-9a-f]{64}\.json"),
    )


# PC1 = (a): cat1.source_astrometry writes the Eq. 75 source table and its receipt next to the ESA products.
SOURCE_ASTROMETRY_MEMBERS = ("source_astrometry.parquet", "source_astrometry.json")
ESA_OUTPUT = esa_output((*ESA_SOURCE_PRODUCTS, "sso"), requests=ESA_SOURCE_PRODUCTS, seed=True,
                        auxiliary=(ESA_EVENT_LOG, *SOURCE_ASTROMETRY_MEMBERS))
TRAINING_POOLS = ("control_positive_pool", "control_negative_pool")
TRAINING_PRODUCTS = ("source", "phot", "ast", "af")
TRAINING_ESA_OUTPUT = esa_output(TRAINING_PRODUCTS, requests=(*TRAINING_PRODUCTS, *TRAINING_POOLS),
                                 auxiliary=SOURCE_ASTROMETRY_MEMBERS)
CONTROL_PRODUCTS = ("source", "phot", "field", "ast", "af", "spurious_signal", "all_source_photometry")
CANDIDATE_OUTPUT = OutputMembers(optional=("candidates.parquet", "event_provenance.parquet", "summary.json"))
EVENT_OUTPUT = OutputMembers(optional=("lightcurve.parquet", "marked.parquet", "sources.parquet", "summary.json"))
ANGLE_OUTPUT = OutputMembers(optional=("angles.parquet", "requests.json", "validation.json"))
TEST_OUTPUT = OutputMembers(optional=("tests.parquet", "scans.parquet", "summary.json"))
# FP29, owner 2026-12-11, "Antworten speichern": keep every reply. The names bind
# each allowed request class to one create-only UUID file without affecting Test 3.
HORIZONS_REPLY_OUTPUT = OutputMembers(patterns=(r"(?:control_200|prefilter_recheck)/[0-9a-f]{32}\.json",))
HORIZONS_REPLY_PATTERNS = HORIZONS_REPLY_OUTPUT.under("horizons_replies").patterns
# Rule 28: Horizons cache, sidecar, and pre/post request log output patterns
# (docs/design/HORIZONS_OPENING_DESIGN.md Appendix B.3/E.2; no source found, searched 2026-12-08
# across research/horizons_doc_snapshot_20261208/SNAPSHOT.txt and repo docs).
# Chosen after seeing DR4 data (before live Horizons run).
MOVING_OUTPUT = OutputMembers(
    optional=("moving.parquet", "objects.parquet", "control.parquet", "summary.json", "seed.json",
              "MPCORB.DAT.gz", "mpcorb.json"),
    patterns=(r"horizons/[0-9a-f]{64}(?:\.meta)?\.json", r"horizons_log/[0-9a-f]{32}\.(?:pre|post)\.json",
              *HORIZONS_REPLY_PATTERNS),
)
LEGACY_ITEM_CODE = r"[ABCDEFGHJKLMNPQRSTUVWXYZ23456789]{8}"
LEGACY_PACKET_FILES = ("observations.json", "raw_af.json", "dossier.json", "proof_panel.png", "reproduce.pyz",
                       "review.txt")


def combined_output(*contracts):
    return OutputMembers(tuple(name for contract in contracts for name in contract.required),
                         tuple(name for contract in contracts for name in contract.optional),
                         tuple(rule for contract in contracts for rule in contract.patterns))


def control_outputs(kind):
    pool = f"control_{kind}_pool"
    esa = esa_output((*CONTROL_PRODUCTS, pool, "sso"), requests=(*CONTROL_PRODUCTS, pool),
                     auxiliary=SOURCE_ASTROMETRY_MEMBERS)
    cohorts = (("candidates", CANDIDATE_OUTPUT), ("esa", esa), ("events", EVENT_OUTPUT),
               ("scan_law", ANGLE_OUTPUT), ("moving", MOVING_OUTPUT), ("tests", TEST_OUTPUT))
    return combined_output(OutputMembers(optional=("sample.parquet", "results.csv", "summary.json")),
                           *(contract.under(name) for name, contract in cohorts)).under(kind)


REBUILD_OUTPUTS = {
    "stage1_scope": OutputMembers(required=("stage1_scope.json",)),
    "pytest": OutputMembers(required=("pytest.txt",)),
    "packets": OutputMembers(optional=("summary.json", *(f"{name}.parquet" for name in (
        "packets", "phot", "af", "ast", "image", "field", "xpc", "nss", "all_source_astrometry", "prompts", "problems")))),
    "legacy_campaign": OutputMembers(required=("all57k_targets.parquet",)),
    "link_changes": OutputMembers(required=("link_changes.json",)),
    "link_change_decision": OutputMembers(required=("link_change_decision.json",)),
    "candidates": OutputMembers(optional=(*CANDIDATE_OUTPUT.optional, "test4_reference.parquet")),
    "detector_replay": OutputMembers(optional=("report.json", "diff_samples.json", "recovery.csv")),
    "esa": ESA_OUTPUT,
    "packet_comparison": OutputMembers(optional=("transits.parquet", "summary.json")),
    "novelty": OutputMembers(optional=("sources.parquet", "matches.parquet", "endpoints.parquet", "log.parquet",
                                       "shares.parquet", "snapshot_manifest.json")),
    "events": EVENT_OUTPUT,
    "scan_law": ANGLE_OUTPUT,
    "ai_review": OutputMembers(optional=("12_ai_review_v1.csv", "12b_ai_review_texts.jsonl",
                                         "12c_ai_review_summary.json", "dr4_binary.parquet",
                                         "dr4_binary_summary.json", "SHA256SUMS")),
    "moving": MOVING_OUTPUT,
    "calibration": OutputMembers(optional=("artefact_thresholds.json", "pin.json")),
    # Dip cause hint input (cat1/dip_features.py --produce, dipprod1), published after the tables step (r667 LOW 1).
    # The create-only checkpoint parts are kept with the product: they are its resume state.
    "dip_features": OutputMembers(optional=("features.parquet", "summary.json"),
                                  patterns=(r"parts/part-[0-9]{5}-[0-9a-f]{12}-[0-9a-f]{12}\.parquet",)),
    "tests": TEST_OUTPUT,
    "controls": combined_output(*(control_outputs(kind) for kind in ("positive", "negative"))),
    "tiers": OutputMembers(optional=("tiers.parquet", "summary.json", "unprocessed_disclosure.json",
                                     "SHA256SUMS", RUN_MANIFEST_NAME)),
    "rehearsal_seed": OutputMembers(required=("rehearsal_100_seed.json",)),
    "spice_stage": OutputMembers(required=("spice_stage.json",)),
    "seed_controls": OutputMembers(optional=("seed.json",)),
    "seed_moving": OutputMembers(optional=("seed.json",)),
    "training_set": combined_output(
        OutputMembers(optional=("pool_jobs.json", "draw_manifest.json", "manifest.json", "private/draw.parquet",
                                "private/items.parquet", "exclusions/campaign.parquet", "exclusions/table-01.parquet",
                                "exclusions/table-02.parquet", "exclusions/blind-pool.parquet")),
        *(contract.under(name) for name, contract in (
            ("candidates", CANDIDATE_OUTPUT), ("esa", TRAINING_ESA_OUTPUT), ("events", EVENT_OUTPUT),
            ("scan_law", ANGLE_OUTPUT))),
    ),
    "training_shards": OutputMembers(required=("training_shards.json",)),
    "inject": OutputMembers(optional=("items.parquet", "transits.parquet", "private_key.json", "summary.json")),
    "features": OutputMembers(optional=("training.parquet",)),
    "classifier": OutputMembers(optional=("model.joblib", "frozen.json", "metrics-test.json", "scores-test.parquet")),
    "practice": OutputMembers(optional=("manifest.json", "answers.json", "index.html"),
                              patterns=(r"panels/[A-Z0-9]{8}\.png", r"examples/EX[0-9]{2}\.png")),
    "legacy_items_packets": OutputMembers(patterns=tuple(
        f"{LEGACY_ITEM_CODE}/{re.escape(name)}" for name in LEGACY_PACKET_FILES)),
    "legacy_items_key": OutputMembers(optional=("roster_standard.json", "roster_faint.json", "verdict_mapping.json",
                                                "missing_fields.json", "manifest.json")),
    "tables": OutputMembers(optional=("01_candidates_v1.csv", "02_period_sources_v1.csv", "13_event_transits_v1.csv",
                                      "14_artefact_tests_v1.csv", "esa_nss_orbits.parquet", "esa_nss_sources.parquet",
                                      "classes.parquet", "summary.json", "SHA256SUMS", RUN_MANIFEST_NAME)),
    "diagnostics": OutputMembers(optional=("15_candidate_diagnostics_v1.csv", "marked_transits.parquet", "summary.json",
                                           "d1_colour_magnitude.png", "d2_galactic_sky.png", "d2_marked_weeks.png",
                                           "d2_scan_angles.png", RUN_MANIFEST_NAME)),
    "panels": OutputMembers(optional=("panels.csv", "SHA256SUMS", "index.html", "summary.json", RUN_MANIFEST_NAME),
                            patterns=(r"[1-9][0-9]*(?:_[1-9][0-9]*)?\.png",)),
    "kit": OutputMembers(optional=("README.txt", "answers.csv", "protocol.html", "review.html", RUN_MANIFEST_NAME),
                         patterns=(r"R[0-9]{3,}\.png",)),
    "kit_key": OutputMembers(optional=("key.json", "summary.json", RUN_MANIFEST_NAME)),
    "kit_unresolved": OutputMembers(required=("unresolved.json",)),
    "novelty_dr4": OutputMembers(required=("candidate_events.parquet", "campaign_events.parquet",
                                           "external_matches.parquet", "dr3_neighbourhood.parquet", "manifest.json")),
    "kit_ready": OutputMembers(required=("kit_ready.json",)),
    # relchain1: stage-1 release package folder written by tools/release_chain.py (names fixed there).
    "release_package": OutputMembers(required=("README.md", "README_SHORT.md", "COLUMNS_TABLES_12_13.md", "goal_check.txt", "SHA256SUMS",
                                               "manifest.json", "01_candidates_v1.csv", "02_period_sources_v1.csv",
                                               "12_ai_review_v1.csv", "13_event_transits_v1.csv",
                                               "14_artefact_tests_v1.csv")),
}

# A failed or not-yet-validated step can contribute reports, not a purported complete product.
# Packet reports are also the only subset copied on success.
# Rule 28: Rebuild failure-diagnostic allowlists including Horizons cache, sidecar, and pre/post logs
# (docs/design/HORIZONS_OPENING_DESIGN.md Appendix B.3/E.2; no source found, searched 2026-12-08
# across research/horizons_doc_snapshot_20261208/SNAPSHOT.txt and repo docs).
# Chosen after seeing DR4 data (before live Horizons run).
REBUILD_DIAGNOSTICS = {
    "packets": (r"summary\.json", r"problems\.parquet"),
    "candidates": (r"summary\.json",),
    "detector_replay": (r"report\.json", r"diff_samples\.json", r"recovery\.csv"),
    "esa": (r"log\.parquet", r"summary\.json"),
    "packet_comparison": (r"summary\.json",),
    "novelty": (r"log\.parquet", r"snapshot_manifest\.json"),
    "events": (r"summary\.json",),
    "scan_law": (r"validation\.json", r"requests\.json"),
    "ai_review": (r"12c_ai_review_summary\.json",),
    "moving": (r"summary\.json", r"mpcorb\.json",
               r"horizons/[0-9a-f]{64}(?:\.meta)?\.json",
               r"horizons_log/[0-9a-f]{32}\.(?:pre|post)\.json", *HORIZONS_REPLY_PATTERNS),
    "tests": (r"summary\.json",),
    "controls": (r"(?:positive|negative)/summary\.json",
                 r"(?:positive|negative)/esa/(?:log\.parquet|summary\.json)",
                 r"(?:positive|negative)/(?:events|moving|tests)/summary\.json",
                 r"(?:positive|negative)/scan_law/(?:validation|requests)\.json"),
    "tiers": (r"summary\.json",),
    "seed_controls": (r"seed\.json",),
    "seed_moving": (r"seed\.json",),
    "training_set": (r"draw_manifest\.json", r"manifest\.json", r"esa/(?:log\.parquet|summary\.json)",
                     r"events/summary\.json", r"scan_law/validation\.json"),
    "inject": (r"summary\.json",),
    "classifier": (r"metrics-test\.json",),
    "practice": (r"manifest\.json",),
    "legacy_items_key": (r"missing_fields\.json",),
    "tables": (r"summary\.json",),
    "diagnostics": (r"summary\.json",),
    "panels": (r"summary\.json",),
    "kit_key": (r"summary\.json",),
}


def run_output_cli():
    action, *paths = sys.argv[1:]
    try:
        if action == "seal":
            print(seal_run_output(paths[0]))
        elif action == "stamp":
            stamp_run_output(paths[0])
        elif action == "stamp-data":
            write_run_manifest(paths[0], hash_files=False)
        elif action == "publish":
            step, source, destination, *flags = paths
            if step not in REBUILD_OUTPUTS or flags not in ([], ["--diagnostics"]):
                raise ValueError("Unknown rebuild publication contract or mode")
            members = REBUILD_OUTPUTS[step]
            if flags:
                publish_diagnostics(source, destination, members, REBUILD_DIAGNOSTICS[step])
            else:
                publish_output(source, destination, members=members, move=True)
        else:
            raise ValueError("Unknown output boundary action")
    except (OSError, ValueError, KeyError) as exc:
        raise SystemExit(f"Run output boundary: {exc}") from exc


@dataclass(frozen=True)
class Entry:
    sha256: str
    size: int
    path: str


def exclusion(parts, include_03=False):
    names = [name.casefold().rstrip(" .") for name in parts]
    for name in names:
        if name == ".gcs-worker-key.json":
            return "credential file"
        if name.startswith(".gcloud"):
            return "credential directory"
        if name == ".env" or name.startswith(".env."):
            return "environment file"
        if name == "__pycache__":
            return "Python cache"
        if name == "03_conversation_history" and not include_03:
            return "private conversation history"
    return None


def path_parts(path):
    parts = path.split("/")
    if any(
        not part or part in (".", "..") or part.endswith((" ", "."))
        or any(c in part for c in '\\:<>"|?*')
        or any(ord(c) < 32 or ord(c) == 127 for c in part)
        or PureWindowsPath(part).is_reserved()
        for part in parts
    ):
        raise ValueError(f"invalid backup path: {path!r}")
    path.encode("utf-8")
    return parts


def sidecar(path, kind):
    return path.with_suffix(f".{kind}.txt")


def record_path(path):
    return path.encode("unicode_escape").decode("ascii") if any(
        ord(c) < 32 or ord(c) == 127 or 0xD800 <= ord(c) <= 0xDFFF for c in path
    ) else path


def check_location(path, include_03=False):
    reason = exclusion(path.absolute().parts, include_03) or exclusion(path.resolve().parts, include_03)
    if reason:
        raise ValueError(f"refusing {reason}: {path}")


def is_link(info):
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


def entry_info(child):
    info = child.stat(follow_symlinks=False)
    if stat.S_ISREG(info.st_mode) and not is_link(info) and info.st_nlink == 0:
        # Windows DirEntry.stat reports zero rather than the actual link count.
        info = Path(child.path).lstat()
    return info


def safe_files(root, patterns, *, skipped, unreadable, include_03=False):
    """Yield regular files as (path, relative path) and collect traversal diagnostics."""
    root = root.absolute()

    def walk(directory):
        try:
            with os.scandir(directory) as children:
                children = sorted(children, key=lambda child: child.name)
        except OSError as exc:
            unreadable.append((directory.relative_to(root).as_posix(), str(exc)))
            return
        for child in children:
            path = directory / child.name
            rel = path.relative_to(root).as_posix()
            if reason := exclusion(path.parts, include_03):
                skipped.append((rel, reason))
                continue
            if any(fnmatch.fnmatch(rel, pattern) for pattern in patterns):
                skipped.append((rel, "exclude glob"))
                continue
            try:
                info = entry_info(child)
            except OSError as exc:
                unreadable.append((rel, str(exc)))
                continue
            if is_link(info):
                skipped.append((rel, "link or reparse point"))
            elif stat.S_ISDIR(info.st_mode):
                if any(fnmatch.fnmatch(rel + "/", pattern) for pattern in patterns):
                    skipped.append((rel, "exclude glob"))
                    continue
                if sys.platform == "win32":
                    try:
                        check_location(path, include_03)
                    except ValueError as exc:
                        skipped.append((rel, str(exc)))
                        continue
                    except OSError as exc:
                        unreadable.append((rel, str(exc)))
                        continue
                yield from walk(path)
            elif not stat.S_ISREG(info.st_mode) or info.st_nlink > 1:
                skipped.append((rel, "special file or hard link"))
            else:
                yield path, rel

    if reason := exclusion(root.parts, include_03):
        skipped.append((".", reason))
        return
    try:
        for directory in (*reversed(root.parents), root):
            info = directory.lstat()
            if is_link(info):
                skipped.append((".", "root is or passes through a link or reparse point"))
                return
            if not stat.S_ISDIR(info.st_mode):
                unreadable.append((".", f"not a directory: {directory}"))
                return
            if sys.platform == "win32":
                check_location(directory, include_03)
    except ValueError as exc:
        skipped.append((".", str(exc)))
        return
    except OSError as exc:
        unreadable.append((".", str(exc)))
        return
    yield from walk(root)


def regular_info(path):
    info = path.lstat()
    if is_link(info) or not stat.S_ISREG(info.st_mode) or info.st_nlink > 1:
        raise ValueError(f"not an unlinked regular file: {path}")
    return info


def open_regular(root, relative, include_03=False):
    """Open a manifest path without following symlinks or junctions."""
    parts = path_parts(relative)
    reason = exclusion(root.parts + tuple(parts), include_03)
    if reason:
        raise ValueError(f"refusing {reason}: {relative}")
    path = root
    for part in parts[:-1]:
        path /= part
        info = path.lstat()
        if is_link(info) or not stat.S_ISDIR(info.st_mode):
            raise ValueError(f"not a regular directory: {path}")
    path /= parts[-1]
    before = regular_info(path)
    if sys.platform == "win32":
        # Reject aliases such as NTFS short names for excluded paths.
        check_location(path, include_03)
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_BINARY", 0)
                 | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
    try:
        after = os.fstat(fd)
        if not stat.S_ISREG(after.st_mode) or after.st_nlink > 1 or not os.path.samestat(before, after):
            raise ValueError(f"file changed while opening: {relative}")
        return os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise


def digest_file(source):
    digest = hashlib.sha256()
    size = 0
    while chunk := source.read(CHUNK):
        digest.update(chunk)
        size += len(chunk)
    return digest.hexdigest(), size


def parse_manifest(lines):
    entries = {}
    previous = None
    for number, line in enumerate(lines, 1):
        fields = line.removesuffix("\n").removesuffix("\r").split("\t")
        if (len(fields) != 3 or not re.fullmatch(r"[a-f0-9]{64}", fields[0])
                or not re.fullmatch(r"0|[1-9][0-9]*", fields[1])):
            raise ValueError(f"invalid manifest row {number}")
        digest, size, path = fields
        parts = path_parts(path)
        if reason := exclusion(parts, include_03=True):
            raise ValueError(f"manifest row {number} names a forbidden path ({reason})")
        if previous is not None and path <= previous:
            raise ValueError(f"duplicate or unsorted manifest path at row {number}: {path}")
        entries[path] = Entry(digest, int(size), path)
        previous = path
    return entries


def write_lines(path, lines):
    check_location(path)
    if path.exists() or path.is_symlink():
        regular_info(path)
    with path.open("w", encoding="utf-8", newline="\n") as out:
        for line in lines:
            out.write(line + "\n")


def build_manifest(root, out, patterns=(), include_03=False):
    check_location(root, include_03)
    root = root.resolve(strict=True)
    if not root.is_dir():
        raise ValueError(f"not a directory: {root}")
    if out.suffix.lower() != ".tsv":
        raise ValueError("the manifest output must end in .tsv")
    excluded_out, unreadable_out = sidecar(out, "excluded"), sidecar(out, "unreadable")
    destinations = (out, excluded_out, unreadable_out)
    for destination in destinations:
        check_location(destination)
        if destination.exists() or destination.is_symlink():
            regular_info(destination)
    outputs = {destination.resolve() for destination in destinations}
    entries, excluded, unreadable = [], [], []

    def walk(directory, prefix=""):
        try:
            with os.scandir(directory) as children:
                children = list(children)
        except OSError as exc:
            unreadable.append((prefix or ".", str(exc)))
            return
        for child in children:
            rel = prefix + child.name
            path = Path(child.path)
            reason = exclusion(path.parts, include_03)
            if not reason:
                for pattern in patterns:
                    if fnmatch.fnmatchcase(rel, pattern):
                        reason = f"exclude glob {pattern!r}"
                        break
            if reason:
                excluded.append((rel, reason))
                continue
            try:
                path_parts(rel)
                info = entry_info(child)
                if is_link(info):
                    excluded.append((rel, "link or reparse point"))
                elif path in outputs:
                    excluded.append((rel, "manifest output"))
                elif stat.S_ISDIR(info.st_mode):
                    walk(path, rel + "/")
                elif not stat.S_ISREG(info.st_mode) or info.st_nlink > 1:
                    excluded.append((rel, "special file or hard link"))
                else:
                    with open_regular(root, rel, include_03) as source:
                        digest, size = digest_file(source)
                    entries.append(Entry(digest, size, rel))
            except (OSError, ValueError) as exc:
                unreadable.append((rel, str(exc)))

    walk(root)
    write_lines(excluded_out, (f"{record_path(p)}\t{record_path(r)}" for p, r in sorted(excluded)))
    write_lines(unreadable_out, (f"{record_path(p)}\t{record_path(r)}" for p, r in sorted(unreadable)))
    write_lines(out, (f"{e.sha256}\t{e.size}\t{e.path}" for e in sorted(entries, key=lambda e: e.path)))
    return 1 if unreadable else 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--exclude", action="append", default=[], metavar="GLOB",
                        help="case-sensitive shell wildcard matched against the whole relative path")
    parser.add_argument("--include-03", action="store_true", help="include history only after a clean secret scan")
    args = parser.parse_args(argv)
    try:
        return build_manifest(args.root, args.out, args.exclude, args.include_03)
    except (OSError, ValueError) as exc:
        print(f"backup manifest: {exc}", file=sys.stderr)
        return 1
