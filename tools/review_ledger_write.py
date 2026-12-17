"""Write review entries into release/review_ledger.json; every new entry carries review_mode (r617, relpkg3).

    python -B tools/review_ledger_write.py add --ledger L --package P --review-id rNNN --reviewer-family F \
        --base-sha SHA --commit-sha SHA --verdict pass|fail --review-mode MODE [--builder-family B]
    python -B tools/review_ledger_write.py add --ledger L --package P [--builder-family B] \
        --review rNNN:F:BASE_SHA:COMMIT_SHA:fail:MODE --review rMMM:F:BASE_SHA:COMMIT_SHA:pass:MODE
    python -B tools/review_ledger_write.py migrate --ledger L --out OUT

add: appends one review. --review-mode is required and must equal the mode the recorded families allow
(tools/run_class.py derive_review_mode): INTERIM_SAME_FAMILY for a claude-interim review under owner REVGAP,
FOREIGN_FAMILY for a review by another family. --builder-family is required only for a new package. A passed review
sets the package commit_sha. The result is validated by tools/run_class.py parse_review_ledger before it is written.
--review (repeatable, in review order, instead of the single-review flags) records a whole history in one call (r624
M2): the reviews are appended in order and the ledger is validated once, so a new package can get its failed first
review together with its later pass. A new package with no passed review in the call is refused.

migrate: writes OUT with review_mode added to every old entry where the recorded reviewer_family and builder_family
allow exactly one value; any other entry is left without review_mode and listed as LEFT_MISSING, so the release count
still fails closed on it. Nothing is guessed.

Exit 0 on success, 2 with one ERROR line on any problem (nothing written).
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.review_ledger_write import main

    raise SystemExit(main())


import argparse
import json
import os
from pathlib import Path
import sys

from tools import run_class as rc


def _dump(data):
    return json.dumps(data, indent=2, sort_keys=True) + "\n"


def _write(path, data):
    text = _dump(data)
    rc.parse_review_ledger(text.encode("utf-8"))
    tmp = Path(f"{path}.tmp")
    tmp.write_text(text, encoding="utf-8", newline="\n")
    os.replace(tmp, path)


def add_review(data, *, package, review, builder_family=None):
    """Return a new ledger dict with review appended to package; review must hold review_mode."""
    mode = review.get("review_mode")
    if mode not in rc.REVIEW_MODES:
        raise ValueError(f"review_mode {mode!r} is required and must be one of {sorted(rc.REVIEW_MODES)}")
    data = json.loads(json.dumps(data))
    entry = next((pkg for pkg in data["packages"] if pkg["package"] == package), None)
    if entry is None:
        if builder_family is None:
            raise ValueError(f"package {package!r} is new: give --builder-family")
        entry = {"package": package, "builder_family": builder_family, "commit_sha": review["commit_sha"], "reviews": []}
        data["packages"].append(entry)
    elif builder_family is not None and builder_family != entry["builder_family"]:
        raise ValueError(f"package {package!r} has builder family {entry['builder_family']!r}, not {builder_family!r}")
    entry["reviews"].append(review)
    if review["verdict"] == rc.REVIEW_VERDICT_PASS:
        entry["commit_sha"] = review["commit_sha"]
    return data


REVIEW_FIELDS = ("review_id", "reviewer_family", "base_sha", "commit_sha", "verdict", "review_mode")


def parse_review_arg(text):
    """rNNN:FAMILY:BASE_SHA:COMMIT_SHA:VERDICT:MODE -> review dict."""
    parts = text.split(":")
    if len(parts) != len(REVIEW_FIELDS):
        raise ValueError(f"--review {text!r}: give {':'.join(field.upper() for field in REVIEW_FIELDS)}")
    return dict(zip(REVIEW_FIELDS, parts))


def add_reviews(data, *, package, reviews, builder_family=None):
    """Append reviews in order; a new package needs a passed review among them (r624 M2: a fail is buffered until
    its pass arrives in the same call, the whole history is then validated once by parse_review_ledger)."""
    if not any(pkg["package"] == package for pkg in data["packages"]) \
            and not any(review["verdict"] == rc.REVIEW_VERDICT_PASS for review in reviews):
        raise ValueError(f"package {package!r} is new and this call holds no passed review: record its failed reviews "
                         f"together with its pass in one call (repeat --review, in review order)")
    for review in reviews:
        data = add_review(data, package=package, review=review, builder_family=builder_family)
    return data


def migrate(data):
    """Return (ledger, migrated, left_missing); left_missing lists (package, review_id) with no derivable mode."""
    data = json.loads(json.dumps(data))
    migrated, left = 0, []
    for pkg in data["packages"]:
        for rev in pkg["reviews"]:
            if "review_mode" in rev:
                continue
            mode = rc.derive_review_mode(rev["reviewer_family"], pkg["builder_family"])
            if mode is None:
                left.append((pkg["package"], rev["review_id"]))
            else:
                rev["review_mode"] = mode
                migrated += 1
    return data, migrated, left


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="action", required=True)
    add = sub.add_parser("add")
    add.add_argument("--ledger", type=Path, required=True)
    add.add_argument("--package", required=True)
    single = ("review_id", "reviewer_family", "base_sha", "commit_sha", "verdict", "review_mode")
    for name in single:
        add.add_argument(f"--{name.replace('_', '-')}")
    add.add_argument("--review", action="append", default=[], help="REVIEW_ID:FAMILY:BASE_SHA:COMMIT_SHA:VERDICT:MODE")
    add.add_argument("--builder-family")
    mig = sub.add_parser("migrate")
    mig.add_argument("--ledger", type=Path, required=True)
    mig.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.action == "add":
        given = [name for name in single if getattr(args, name) is not None]
        if args.review and given:
            parser.error("give either --review or the single-review flags, not both")
        if not args.review and len(given) != len(single):
            parser.error("the single-review flags are all required: " + ", ".join(
                f"--{name.replace('_', '-')}" for name in single if name not in given))
    try:
        data = rc.parse_review_ledger(args.ledger.read_bytes())
        if args.action == "add":
            reviews = [parse_review_arg(text) for text in args.review] \
                or [{name: getattr(args, name) for name in single}]
            _write(args.ledger, add_reviews(data, package=args.package, reviews=reviews,
                                            builder_family=args.builder_family))
            return 0
        from tools.backup_manifest import refuse_upload_root
        refuse_upload_root(args.out)
        data, migrated, left = migrate(data)
        _write(args.out, data)
    except (OSError, ValueError, KeyError) as exc:
        print(f"ERROR {exc}".splitlines()[0], file=sys.stderr)
        return 2
    for package, review_id in left:
        print(f"LEFT_MISSING\t{package}\t{review_id}\tno recorded field allows a review_mode")
    print(f"MIGRATED {migrated}, LEFT_MISSING {len(left)}")
    return 0
