"""Assemble the stage-1 release package folder from a finished rebuild run, in one command (job relchain1).

    python -B tools/release_chain.py assemble --run-dir RUN --run-id ID [--out-root release/package/out | --out DIR]
        [--sources SOURCES.json]

Runs after the kit step (RUN must hold the kitchain1 end marker kit_ready.json with status KIT_READY). Stage 1 may also
end without a kit (owner decision KITSPAETER). Then the DR4 comparison of the same run must show that the frozen rules
leave no source for it, see no_kit_state. Steps, each
stopping the chain with exit 2 and no package folder on any problem (fail closed, nothing guessed):

1. inputs: end marker, RELEASE run manifest, every release table, each table checked against its SHA256SUMS;
2. numbers: tools/fill_release_numbers.py fills every user-facing document (unfilled placeholder or mismatch stops);
3. column docs: tools/release_columns.py --check (docs regenerated from code must equal the committed docs);
4. goal check: tools/goal_check.py over RUN with the filled README; its output goes into the package as goal_check.txt
   (exit 0 or 1 is recorded in the manifest; any other exit, a crash, stops). Exit 1 (a FAIL or NOT_YET criterion)
   still builds the package as a record, but the chain then exits GOAL_NOT_PASSED (1), never 0 (relchain2, r653 M2);
5. privacy and secret scan over the package: tools/scan_secrets.py, then e-mail addresses, laptop user paths, Gaia
   source ID lists outside the tables and credential file names; any hit stops;
6. SHA256SUMS and manifest.json (file, bytes, sha256, origin, source object and generation from --sources).

The package folder appears only at the end, by one rename of a finished staging folder (create-only). This module
never uploads and never contacts an external host: it imports no HTTP client and no egress function, and the only
programs it starts are the four repo tools in STEP_TOOLS (guard: tests/test_release_chain.py).
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.release_chain import main

    raise SystemExit(main())

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory
from typing import NamedTuple

from tools.run_class import RUN_MANIFEST_NAME, _loads_strict, require_release_manifest

REPO = Path(__file__).resolve().parents[1]
PACKAGE_SRC = REPO / "release" / "package"
MAP = PACKAGE_SRC / "numbers_map.toml"
DEFAULT_OUT_ROOT = PACKAGE_SRC / "out"
END_MARKER = "kit_ready.json"
# technical: the end-marker status written by tools/kit_blindness.py; it only gates the start of this chain.
KIT_READY = "KIT_READY"
# Owner decision KITSPAETER (a) of 14 December 2026: stage 1 without the review kit.
NO_KIT = "KIT_NOT_BUILT"
COMPARISON = "novelty_dr4/manifest.json"
# User-facing documents filled from numbers_map.toml (template in release/package -> name in the package).
# Stage 1 is the dataset with a short README (owner 2026-12-10, owner_answer_20261210_override_night_code.txt);
# TEST_REGION.md belongs to stage 2 and zenodo_metadata.json is upload metadata, not a package file.
# README_SHORT.md is the short README of the published record (owner UMBAU, 2026-12-15); the goal check reads the full README.
FILL_DOCS = ("README.md", "README_SHORT.md")
# Generated column docs, checked against code by tools/release_columns.py --check, copied as committed.
GENERATED_DOCS = ("COLUMNS_TABLES_12_13.md",)
# Release tables (package name -> path in the run folder), as listed in release/package/README.md section "Files".
TABLES = {
    "01_candidates_v1.csv": "tables/01_candidates_v1.csv",
    "02_period_sources_v1.csv": "tables/02_period_sources_v1.csv",
    "12_ai_review_v1.csv": "ai_review/12_ai_review_v1.csv",
    "13_event_transits_v1.csv": "tables/13_event_transits_v1.csv",
    "14_artefact_tests_v1.csv": "tables/14_artefact_tests_v1.csv",
}
GOAL_CHECK_OUT = "goal_check.txt"
SUMS = "SHA256SUMS"
MANIFEST = "manifest.json"
# technical: exit code for "package built, goal check not passed", the same code tools/goal_check.py gives for it; distinct
# from 2 (stop, no package). A Python crash also exits 1 but leaves no package folder, so cloud/rebuild.sh publishes the
# record only when manifest.json exists, and fails the run either way. It changes no released value.
GOAL_NOT_PASSED = 1
# The only programs this chain starts. Guard test: no other command and no network client.
STEP_TOOLS = ("tools/fill_release_numbers.py", "tools/release_columns.py", "tools/goal_check.py",
              "tools/scan_secrets.py")
RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")

# Privacy scan. technical: each pattern only stops the chain, it never writes or changes a released value.
# Same address form as tests/test_no_personal_email_guard.py EMAIL_RE; only reserved example domains pass.
EMAIL = re.compile(rb"(?i)(?<![\w.%+-])[\w.%+-]{1,64}@([\w.-]{1,253}\.[a-z]{2,63})\b")
EMAIL_ALLOWED = (b"example.invalid", b"example.org", b"example.com")
# Laptop user paths (AGENTS.md "Secrets and privacy", task relchain1): C:\Users\, /c/Users/, /home/<name>, /Users/<name>.
USER_PATH = re.compile(rb"(?i)\b[a-z]:[\\/]+users[\\/]|(?<![\w.])/[a-z]/users/|(?<![\w.])/home/[a-z_][\w.-]*|(?<![\w.])/Users/\w")
# Gaia DR4 source IDs are 64-bit integers of 11 to 19 digits (source_id = HEALPix index * 2**35 + ..., so any source
# outside HEALPix pixel 0 has at least 11 digits). technical: in doubt the chain stops; an ID-like number in a
# non-table file is a hit, so no ID list leaves the tables.
SOURCE_ID = re.compile(rb"(?<![\w.:-])[1-9][0-9]{10,18}(?!\w|\.[0-9])")
# Credential file names named in AGENTS.md "Secrets and privacy" and the agent invariants (item 7).
CREDENTIAL_NAMES = re.compile(r"(?i)^(?:\.gcs-worker-key\.json|access_tokens\.db|\.gcloud.*|\.env|auth\.json|"
                              r"\.credentials\.json)$")


class ChainStop(Exception):
    def __init__(self, step, message):
        super().__init__(f"{step}: {message}")
        self.step = step


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def run_tool(step, args, *, stdout=None, ok=(0,)):
    """Start one repo tool from STEP_TOOLS; return its exit code, stop on any code outside ok."""
    if args[0] not in STEP_TOOLS:
        raise ChainStop(step, f"tool not allowed: {args[0]}")
    proc = subprocess.run([sys.executable, "-B", str(REPO / args[0]), *args[1:]], cwd=REPO, stdout=stdout,
                          stderr=subprocess.PIPE, text=True, check=False)
    if proc.returncode not in ok:
        tail = " | ".join(proc.stderr.strip().splitlines()[-3:])
        raise ChainStop(step, f"{args[0]} exit {proc.returncode}: {tail}")
    return proc.returncode


def _stamp(info):
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("Expected a regular input file")
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


class CheckedInputs(NamedTuple):
    kit: dict
    marker_sha256: str
    manifest: dict
    marker_stamp: tuple
    manifest_stamp: tuple
    marker_name: str = END_MARKER

    def require_current(self, run_dir):
        try:
            if (self.marker_stamp != _stamp((run_dir / self.marker_name).lstat())
                    or self.manifest_stamp != _stamp((run_dir / RUN_MANIFEST_NAME).lstat())):
                raise ValueError("input replaced")
        except (OSError, ValueError) as exc:
            raise ChainStop("inputs", "kit marker or run manifest changed") from exc


def _read_regular(path):
    # technical: local POSIX worker. Refuse a link substituted before open.
    if not hasattr(os, "O_NOFOLLOW"):
        raise ValueError("no safe input open")
    before = _stamp(path.lstat())
    with open(path, "rb", opener=lambda name, flags: os.open(
            name, flags | os.O_NOFOLLOW | os.O_NONBLOCK)) as stream:
        if before != _stamp(os.fstat(stream.fileno())):
            raise ValueError("input changed before read")
        raw = stream.read()
        if before != _stamp(os.fstat(stream.fileno())) or len(raw) != before[2]:
            raise ValueError("input changed during read")
    if before != _stamp(path.lstat()):
        raise ValueError("input replaced")
    return raw, before


def no_kit_state(run_dir):
    """Evidence (kit record, manifest bytes, stamp) that the frozen rules leave no review kit to build, else None.

    cat1/review_kit.py and cat1/atlas_shortlist.py accept no source while the Gaia DR4 comparison tables are incomplete
    or the classifier table is a reduced copy. The comparison manifest of the same run records that state.
    """
    if any((run_dir / name).exists() or (run_dir / name).is_symlink() for name in ("kit", "kit_key", END_MARKER)):
        return None
    try:
        raw, stamp = _read_regular(run_dir / COMPARISON)
        bound = require_release_manifest(run_dir)["files"][COMPARISON]
        record = _loads_strict(raw)
        missing, reduced = record["research_tables_outside_inventory"], record["dr4_vari_classifier_pruned"]
        if (bound["sha256"] != hashlib.sha256(raw).hexdigest() or record["dr4_inventory_complete"] is not False
                or type(missing) is not list or type(reduced) is not bool or not (missing or reduced)):
            return None
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return {"status": NO_KIT, "reason": "DR4_INVENTORY_INCOMPLETE", "missing_tables": missing,
            "classifier_reduced": reduced}, raw, stamp


def check_inputs(run_dir, *, return_evidence=False):
    marker = run_dir / END_MARKER
    without_kit = no_kit_state(run_dir)
    if without_kit:
        kit, raw, before = without_kit
        return _check_tables(run_dir, kit, raw, before, COMPARISON, return_evidence)
    if marker.is_symlink() or not marker.is_file():
        raise ChainStop("inputs", f"no {END_MARKER} in the run folder: the kit step has not ended")
    try:
        raw, before = _read_regular(marker)
        kit = _loads_strict(raw)
        if not isinstance(kit, dict):
            raise ValueError("expected a marker object")
        status = kit.get("status")
    except (OSError, ValueError) as exc:
        raise ChainStop("inputs", f"{END_MARKER} unreadable: {exc}") from None
    if status != KIT_READY:
        raise ChainStop("inputs", f"{END_MARKER} status is {status!r}, not {KIT_READY}")
    return _check_tables(run_dir, kit, raw, before, END_MARKER, return_evidence)


def _check_tables(run_dir, kit, raw, before, marker_name, return_evidence):
    try:  # a public package comes only from a RELEASE run (same shared check as tools/goal_check.py)
        manifest_stamp = _stamp((run_dir / RUN_MANIFEST_NAME).lstat())
        manifest = require_release_manifest(run_dir)
    except (OSError, ValueError) as exc:
        raise ChainStop("inputs", str(exc)) from None
    sums_cache = {}
    for name, rel in TABLES.items():
        path = run_dir / rel
        if not path.is_file() or path.is_symlink():
            raise ChainStop("inputs", f"missing table {rel}")
        sums_path = path.parent / SUMS
        if sums_path not in sums_cache:
            if not sums_path.is_file():
                raise ChainStop("inputs", f"missing {sums_path.relative_to(run_dir)} for {rel}")
            sums_cache[sums_path] = dict(reversed(line.split("  ", 1)) for line in
                                         sums_path.read_text(encoding="utf-8").splitlines() if line)
        if sums_cache[sums_path].get(path.name) != sha256_file(path):
            raise ChainStop("inputs", f"{rel} does not match {sums_path.relative_to(run_dir)}")
    checked = CheckedInputs(kit, hashlib.sha256(raw).hexdigest(), manifest, before, manifest_stamp, marker_name)
    checked.require_current(run_dir)
    if return_evidence:
        return checked


def scan_privacy(folder):
    """Return a list of 'path:line rule' hits; never the matched text."""
    hits = []
    for path in sorted(p for p in folder.rglob("*")):
        rel = path.relative_to(folder).as_posix()
        if any(CREDENTIAL_NAMES.match(part) for part in path.relative_to(folder).parts):
            hits.append(f"{rel}:0 credential_file")
        if not path.is_file():
            continue
        data = path.read_bytes()
        rules = [("email", EMAIL), ("user_path", USER_PATH)]
        if path.name not in TABLES:
            rules.append(("source_id_outside_tables", SOURCE_ID))
        for rule, pattern in rules:
            for match in pattern.finditer(data):
                if rule == "email" and match.group(1).lower().endswith(EMAIL_ALLOWED):
                    continue
                hits.append(f"{rel}:{data.count(b'\n', 0, match.start()) + 1} {rule}")
    return hits


def load_sources(path):
    if path is None:
        return {}
    try:
        sources = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ChainStop("inputs", f"--sources unreadable: {exc}") from None
    for rel in TABLES.values():
        entry = sources.get(rel) if isinstance(sources, dict) else None
        if not (isinstance(entry, dict) and str(entry.get("object", "")).startswith("gs://")
                and re.fullmatch(r"[0-9]+", str(entry.get("generation", "")))):
            raise ChainStop("inputs", f"--sources has no gs:// object and generation for {rel}")
    return sources


def assemble(run_dir, run_id, out, sources_path=None):
    run_dir = Path(run_dir).absolute()
    out = Path(out).absolute()
    if not RUN_ID.fullmatch(run_id):
        raise ChainStop("inputs", f"run id {run_id!r} is not [A-Za-z0-9._-]")
    if out.exists() or out.is_symlink():
        raise ChainStop("inputs", f"package folder {out} already exists (create-only)")
    checked = check_inputs(run_dir, return_evidence=True)
    sources = load_sources(sources_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: out
    with TemporaryDirectory(dir=out.parent, prefix=f".staging-{run_id}-") as tmp:
        stage = Path(tmp) / "package"
        stage.mkdir()
        origin = {}
        for doc in FILL_DOCS:
            run_tool("numbers", ["tools/fill_release_numbers.py", "--map", str(MAP), "--run-dir", str(run_dir),
                                 str(PACKAGE_SRC / doc), str(stage / doc)])
            origin[doc] = {"origin": "filled", "source_path": f"release/package/{doc}"}
        run_tool("column_docs", ["tools/release_columns.py", "--check"])
        for doc in GENERATED_DOCS:
            shutil.copyfile(PACKAGE_SRC / doc, stage / doc)
            origin[doc] = {"origin": "generated", "source_path": f"release/package/{doc}"}
        for name, rel in TABLES.items():
            shutil.copyfile(run_dir / rel, stage / name)
            origin[name] = {"origin": "run", "source_path": rel, **({
                "source_object": sources[rel]["object"], "generation": str(sources[rel]["generation"])}
                if sources else {})}
        with (stage / GOAL_CHECK_OUT).open("w", encoding="utf-8") as handle:
            goal_rc = run_tool("goal_check", ["tools/goal_check.py", "--run", str(run_dir),
                                              "--readme", str(stage / FILL_DOCS[0])], stdout=handle, ok=(0, 1))
        origin[GOAL_CHECK_OUT] = {"origin": "goal_check", "source_path": "tools/goal_check.py", "exit_code": goal_rc}
        run_tool("secret_scan", ["tools/scan_secrets.py", str(stage), "--json", str(Path(tmp) / "scan.json")])
        hits = scan_privacy(stage)
        if hits:
            raise ChainStop("privacy_scan", f"{len(hits)} hits, first: {hits[0]}")
        files = sorted(p.name for p in stage.iterdir())
        rows = [{"file": name, "bytes": (stage / name).stat().st_size, "sha256": sha256_file(stage / name),
                 "source_object": None, "generation": None, **origin[name]} for name in files]
        (stage / SUMS).write_text("".join(f"{r['sha256']}  {r['file']}\n" for r in rows), encoding="utf-8")
        manifest = {"run_id": run_id, "run_dir_marker": checked.marker_name, "kit_status": checked.kit["status"],
                    "run_dir_marker_sha256": checked.marker_sha256,
                    "goal_check_exit_code": goal_rc, "files": rows}
        (stage / MANIFEST).write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n", encoding="utf-8")
        checked.require_current(run_dir)
        stage.rename(out)
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    cmd = sub.add_parser("assemble")
    cmd.add_argument("--run-dir", type=Path, required=True)
    cmd.add_argument("--run-id", required=True)
    where = cmd.add_mutually_exclusive_group()
    where.add_argument("--out-root", type=Path, default=DEFAULT_OUT_ROOT, help="package goes to OUT_ROOT/RUN_ID")
    where.add_argument("--out", type=Path, help="exact package folder (used by cloud/rebuild.sh)")
    cmd.add_argument("--sources", type=Path, help="JSON: run path -> {object, generation} of the bucket copy")
    args = parser.parse_args(argv)
    out = args.out or args.out_root / args.run_id
    # integ22, integ21 F2 class: refuse an output under WORK_OUT, which no publication record covers (inline form of
    # tools/backup_manifest.py refuse_upload_root; this module imports no other tools module, see its egress test).
    if os.environ.get("WORK_OUT") and out.resolve().is_relative_to(Path(os.environ.get("WORK_OUT")).resolve()):
        raise SystemExit(f"Refusing output {out}: inside WORK_OUT, which no publication record covers")
    try:
        done = assemble(args.run_dir, args.run_id, out, args.sources)
    except ChainStop as exc:
        print(f"STOP {exc}", file=sys.stderr)
        return 2
    goal_rc = json.loads((done / MANIFEST).read_text(encoding="utf-8"))["goal_check_exit_code"]
    if goal_rc != 0:
        print(f"release package built, goal check NOT PASSED (exit {goal_rc}): {done}")
        return GOAL_NOT_PASSED
    print(f"release package ready: {done}")
    return 0
