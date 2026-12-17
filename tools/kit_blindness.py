"""Automated blindness tests for the built self-review kit, and the kit-ready end marker.

Runs inside the release rebuild right after `cloud.c1_inputs check-kit`. It reopens the private key and
every reviewer file, and passes only if no file reveals an AI verdict, tier, score, cohort name, source ID
or the seed, the seed is recorded and replays the panel order, and the answer sheet is blank. Only then
it writes `kit_ready.json` (create-only). On any failure it exits non-zero and writes no marker.
The term and cohort checks reuse the release goal check (tools/goal_check.py KIT_LEAKS, ai_review.COHORTS).
"""

if __name__ == "__main__":
    from tools.kit_blindness import main

    raise SystemExit(main())

import argparse
import csv
import hashlib
import json
from pathlib import Path
import sys

from cat1 import ai_review, review_kit
from tools.goal_check import KIT_LEAKS, _png_blobs
from tools.run_class import RUN_MANIFEST_NAME, require_run_manifest

MARKER = "kit_ready.json"
CHECKS = ("no_forbidden_terms", "no_cohort_names", "no_source_ids_or_seed", "seed_recorded_and_replayed",
          "answers_blank", "file_hashes_match")


def blindness_failure(data):
    """Return None when the kit is blind, else the first failure as text."""
    data = Path(data)
    kit_dir, key_dir = data / "kit", data / "kit_key"
    if kit_dir.is_symlink() or not kit_dir.is_dir() or key_dir.is_symlink() or not key_dir.is_dir():
        return "kit or kit_key directory missing"
    key = review_kit.json_object((key_dir / "key.json").read_bytes())
    if not isinstance(key.get("seed"), str) or not key["seed"]:
        return "seed not recorded in kit_key/key.json"
    seed = review_kit.parse_seed(key["seed"])
    mapping = key.get("mapping")
    if not isinstance(mapping, list):
        return "kit_key/key.json mapping missing"
    codes = [row["code"] for row in mapping]
    sids = [int(row["source_id"]) for row in mapping]
    if review_kit.mapping_for(review_kit.shuffled(sorted(sids), seed)) != mapping:
        return "panel order does not replay from the recorded seed"
    hashes = key.get("kit_sha256")
    expected = {*review_kit.KIT_SUPPORT, *(f"{code}.png" for code in codes)}
    present = {path.name for path in kit_dir.iterdir()} - {RUN_MANIFEST_NAME}
    if not isinstance(hashes, dict) or present != expected or not expected <= hashes.keys():
        return "kit file set differs from the recorded key"
    cohorts = sorted({value.encode("ascii") for value in ai_review.COHORTS.values()})
    private = [str(seed).encode("ascii"), *(token for sid in sids for token in (
        str(sid).encode("ascii"), sid.to_bytes(8, "little"), sid.to_bytes(8, "big")))]
    for name in sorted(expected):
        path = kit_dir / name
        if path.is_symlink() or not path.is_file() or review_kit.sha256_file(path) != hashes[name]:
            return f"{name}: SHA-256 differs from kit_key/key.json"
        raw = path.read_bytes()
        for blob in [name.encode("utf-8"), *(_png_blobs(raw, name) if path.suffix == ".png" else [raw])]:
            if hit := KIT_LEAKS.search(blob):
                return f"{name}: forbidden kit term {hit.group(0)!r}"
            low = blob.lower()
            if any(cohort in low for cohort in cohorts):
                return f"{name}: cohort name in kit"
            if any(token in blob for token in private):
                return f"{name}: seed or source ID in kit"
    with (kit_dir / "answers.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream, strict=True))
    if rows != [list(review_kit.ANSWER_FIELDS), *([code, *[""] * (len(review_kit.ANSWER_FIELDS) - 1)]
                                                  for code in codes)]:
        return "answers.csv is not blank or its code order differs"
    return None


def write_marker(data, marker, *, novelty_dir=None):
    data = Path(data)
    key = review_kit.json_object((data / "kit_key" / "key.json").read_bytes())
    record = {
        "status": "KIT_READY",
        "blindness_tests": "PASSED",
        "checks": list(CHECKS),
        "kit_path": "kit/",
        "private_key_path": "kit_key/",
        "panels": len(key["mapping"]),
        "seed_recorded": True,
        "kit_sha256": {name: key["kit_sha256"][name] for name in sorted(key["kit_sha256"])},
        "run_class": require_run_manifest(data)["run_class"],
    }
    if novelty_dir is not None:
        record["novelty_dr4_manifest_sha256"] = review_kit.sha256_file(Path(novelty_dir) / "manifest.json")
    raw = (json.dumps(record, sort_keys=True, indent=2) + "\n").encode("ascii")
    with Path(marker).open("xb") as stream:
        stream.write(raw)
    return hashlib.sha256(raw).hexdigest()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--marker", type=Path, required=True)
    parser.add_argument("--novelty-dir", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.marker.exists() or args.marker.is_symlink():
            raise ValueError("kit_ready.json already exists; use a fresh output directory")
        if failure := blindness_failure(args.data):
            print(f"kit blindness: FAILED: {failure}", file=sys.stderr)
            return 2
        digest = write_marker(args.data, args.marker, novelty_dir=args.novelty_dir)
    except (OSError, ValueError, KeyError, TypeError, csv.Error) as exc:
        print(f"kit blindness: FAILED: {exc}", file=sys.stderr)
        return 2
    print(f"kit blindness: PASSED; marker {args.marker.name} sha256={digest}")
    return 0
