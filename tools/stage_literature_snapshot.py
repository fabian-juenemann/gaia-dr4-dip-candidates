"""Create-only staging tool copying raw bucket Kepler HTML and TESS CSV into literature snapshot layout."""

if __name__ == "__main__":
    from tools.stage_literature_snapshot import main

    raise SystemExit(main())

import argparse
import csv
import json
import os
from pathlib import Path
import re
import shutil
import subprocess

from cat1 import fetch_routed
from cat1.calibration import inputs, literature_adapters as adapters, literature_truth as truth
from cat1.fetch_esa_full import CloudStore, IntegrityError, verify_object
from cloud import calibration_inputs_job as job, launch
from tools.run_class import verify_release_ledger


RAW_PREFIX = "v1_release/snapshots/literature_raw_20261207"
RAW_KEPLER_NAME = "kepler_villanova_html_all.html"
RAW_TESS_NAME = "tess_ebs_s0001-s0026_v1.0_cat.csv"
RAW_RECEIPT_NAME = "receipt.txt"
RAW_KEPLER_RETRY_NAME = "receipt_kepler_retry.txt"
# technical: bounded read limit for the two small plain-text raw fetch logs (1,211 B and 244 B);
# hitting this limit raises ValueError and never alters any science result.
RAW_RECEIPT_LIMIT = 65_536
_STATUS_RE = re.compile(r"^(kepler|tess) http (\d+) bytes (\d+)$")
_SHA_RE = re.compile(r"^([0-9a-f]{64})  (\S+)$")


def parse_raw_receipts(receipt_text, retry_text):
    """Parse and fail-closed validate receipt.txt and receipt_kepler_retry.txt."""
    parsed, urls = {"kepler": {}, "tess": {}}, {}
    for target_cat, raw_name, text in (
        ("tess", RAW_TESS_NAME, receipt_text),
        ("kepler", RAW_KEPLER_NAME, retry_text),
    ):
        for s in (line.strip() for line in text.splitlines() if line.strip()):
            if m := _STATUS_RE.fullmatch(s):
                parsed[m.group(1)].update(http_status=int(m.group(2)), bytes=int(m.group(3)))
            elif s.startswith("retrieved_utc "):
                parsed[target_cat]["retrieved_utc"] = s.split(" ", 1)[1].strip()
            elif (m := _SHA_RE.fullmatch(s)) and m.group(2) == raw_name:
                parsed[target_cat]["sha256"] = m.group(1)
            elif s.startswith("kepler_url "):
                urls["kepler"] = s.split(" ", 1)[1].strip()
            elif s.startswith("tess_url "):
                urls["tess"] = s.split(" ", 1)[1].strip()
    if urls.get("kepler") != job.KEPLER_EXPORT_URL or urls.get("tess") != job.TESS_URL:
        raise ValueError("Raw receipt URLs do not match reviewed KEPLER_EXPORT_URL and TESS_URL")
    for cat in ("kepler", "tess"):
        rec = parsed[cat]
        if (rec.get("http_status") != 200 or type(rec.get("bytes")) is not int or rec["bytes"] <= 0
                or not isinstance(rec.get("sha256"), str) or not re.fullmatch(r"[0-9a-f]{64}", rec["sha256"])
                or not isinstance(rec.get("retrieved_utc"), str)):
            raise ValueError(f"Incomplete or invalid raw fetch receipt for {cat}")
        rec["url"] = urls[cat]
    return parsed


def _verify_tess_csv(path):
    if path.stat().st_size != job.TESS_BYTES:
        raise ValueError(f"TESS CSV byte count {path.stat().st_size} != expected {job.TESS_BYTES}")
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        header = next(reader, [])
        if len(header) < 2 or any("<" in col for col in header):
            raise ValueError("Expected a TESS catalogue CSV header, not a web page")
        count = 0
        for row in reader:
            if len(row) != len(header):
                raise ValueError("Inconsistent TESS CSV row width")
            count += 1
        if count != job.TESS_ROWS:
            raise ValueError(f"TESS CSV row count {count} != expected {job.TESS_ROWS}")
    return header, count


def _acquire_raw(store, raw_prefix, local_raw_dir, work_dir):
    files = ((RAW_KEPLER_NAME, job.CATALOGUE_LIMIT), (RAW_TESS_NAME, job.CATALOGUE_LIMIT),
             (RAW_RECEIPT_NAME, RAW_RECEIPT_LIMIT), (RAW_KEPLER_RETRY_NAME, RAW_RECEIPT_LIMIT))
    pins = {}
    if local_raw_dir is not None:
        src_dir = Path(local_raw_dir)
        if not src_dir.is_dir():
            raise FileNotFoundError(f"Missing local raw directory: {src_dir}")
        for name, _ in files:
            src = src_dir / name
            if not src.is_file() or src.is_symlink():
                raise FileNotFoundError(f"Missing regular raw file: {src}")
            dest = work_dir / name
            shutil.copyfile(src, dest)
            pins[name] = dict(source="local_dry_run", local_file=name, generation=None,
                              bytes=dest.stat().st_size, sha256=inputs.digest(dest))
        return pins
    if not inputs.OBJECT_PATH.fullmatch(raw_prefix):
        raise ValueError(f"Invalid raw bucket prefix: {raw_prefix!r}")
    for name, limit in files:
        uri = f"{inputs.BUCKET}/{raw_prefix}/{name}"
        observed = store.observe(uri)
        if observed.size > limit:
            raise ValueError(f"Raw object exceeds size limit ({observed.size} > {limit}): {uri}")
        dest = work_dir / name
        with dest.open("wb") as sink:
            verify_object(observed, observed, read=store.stream, sink=sink)
        pins[name] = dict(uri=uri, generation=observed.generation, bytes=observed.size, sha256=inputs.digest(dest))
    return pins


def _verify_live_release(repo):
    """Reuse tools.run_class.verify_release_ledger (same RELEASE gate as cloud/launch.py)."""
    repo_path = Path(__file__).resolve().parents[1] if repo is None else Path(repo)
    ledger = verify_release_ledger(repo_path)
    if os.environ.get("GAIA_VM_WORKER") == "1" and not (repo_path / ".git").exists():
        head_sha = os.environ["WORK_CODE_SHA"]
    else:
        head_sha = launch.git_output(repo_path, "rev-parse", "--verify", "HEAD^{commit}").decode("ascii").strip()
    return head_sha, ledger["baseline_sha"]


def stage_snapshot(*, run_id, owner_staging_approval, raw_prefix=RAW_PREFIX, local_raw_dir=None,
                   live=False, store=None, repo=None):
    """Verify raw Kepler HTML + TESS CSV + receipts and create-only stage into literature/<run-id>/."""
    if live and local_raw_dir is not None:
        raise ValueError("--local-raw-dir is only allowed in dry-run mode")
    commit_sha = baseline_sha = None
    if live:
        commit_sha, baseline_sha = _verify_live_release(repo)
    prefix = job.literature_prefix(run_id)
    approval_date = truth.canonical_date(owner_staging_approval)
    export_approval = job.kepler_export_approval()
    if approval_date < truth.canonical_date(export_approval["owner_approval"]):
        raise ValueError("owner_staging_approval predates the Villanova html_all export owner approval")
    reviewed_sha, reviewed_rows = adapters.villanova_snapshot_pin()
    reviewed_tess_sha, _ = adapters.tess_snapshot_pin()

    with fetch_routed.private_workspace(prefix="stage-literature-snapshot-") as area:
        work = Path(area)
        active_store = store if store is not None else (None if (not live and local_raw_dir is not None) else CloudStore())
        raw_pins = _acquire_raw(active_store, raw_prefix, local_raw_dir, work)
        raw_receipts = parse_raw_receipts((work / RAW_RECEIPT_NAME).read_text(encoding="utf-8"),
                                          (work / RAW_KEPLER_RETRY_NAME).read_text(encoding="utf-8"))
        kepler_file, tess_file = work / adapters.VILLANOVA_FILE, work / "tess.csv"
        (work / RAW_KEPLER_NAME).rename(kepler_file)
        (work / RAW_TESS_NAME).rename(tess_file)

        kepler_sums, tess_sums = job.literature_sums(kepler_file), job.literature_sums(tess_file)
        if kepler_sums["bytes"] != raw_receipts["kepler"]["bytes"] or kepler_sums["sha256"] != raw_receipts["kepler"]["sha256"]:
            raise ValueError("Kepler bytes or SHA-256 do not match receipt_kepler_retry.txt")
        if kepler_sums["sha256"] != reviewed_sha:
            raise ValueError("Kepler SHA-256 does not match VILLANOVA_SNAPSHOT_SHA256")
        if tess_sums["bytes"] != raw_receipts["tess"]["bytes"] or tess_sums["sha256"] != raw_receipts["tess"]["sha256"]:
            raise ValueError("TESS bytes or SHA-256 do not match receipt.txt")
        if tess_sums["sha256"] != reviewed_tess_sha:
            raise ValueError("TESS SHA-256 does not match TESS_SNAPSHOT_SHA256")

        kepler_rows = adapters.read_villanova_html(kepler_file)
        if len(kepler_rows) != reviewed_rows:
            raise ValueError(f"Kepler parsed row count {len(kepler_rows)} != reviewed {reviewed_rows}")
        tess_header, tess_row_count = _verify_tess_csv(tess_file)
        job.catalogue_retrieved(raw_receipts["kepler"], lower=approval_date)
        job.catalogue_retrieved(raw_receipts["tess"], lower=job.LITERATURE_ERA)

        commit_meta = dict(staged_commit_sha=commit_sha, baseline_sha=baseline_sha) if live else {}
        snapshot_doc = dict(
            catalogues=dict(
                kepler=dict(method="GET", url=job.KEPLER_EXPORT_URL, http_status=200,
                            retrieved_utc=raw_receipts["kepler"]["retrieved_utc"], rows=len(kepler_rows),
                            headers=list(adapters.VILLANOVA_HEADER), format=adapters.VILLANOVA_FORMAT,
                            export_approval=export_approval, owner_staging_approval=owner_staging_approval,
                            source_raw=raw_pins[RAW_KEPLER_NAME], uri=f"{prefix}/{adapters.VILLANOVA_FILE}",
                            generation=None, **commit_meta, **kepler_sums),
                tess=dict(method="GET", url=job.TESS_URL, http_status=200,
                          retrieved_utc=raw_receipts["tess"]["retrieved_utc"], rows=tess_row_count,
                          headers=tess_header, source_raw=raw_pins[RAW_TESS_NAME],
                          uri=f"{prefix}/tess.csv", generation=None, **commit_meta, **tess_sums),
            ),
            catalogues_missing=job.omitted_catalogues(("kepler", "tess")),
        )
        if not live:
            return dict(mode="dry-run", writes_outputs=False, run_id=run_id, prefix=prefix,
                        planned_objects=[f"{prefix}/{adapters.VILLANOVA_FILE}", f"{prefix}/tess.csv",
                                         f"{prefix}/{job.CATALOGUE_RECEIPT}"],
                        catalogue_receipt_preview=snapshot_doc)
        bucket = job.Bucket(active_store, work)
        if bucket.store.list_urls(f"{prefix}/**"):
            raise FileExistsError("Use a fresh literature run ID")
        kepler_created = job.literature_create(bucket, prefix, kepler_file)
        tess_created = job.literature_create(bucket, prefix, tess_file)
        snapshot_doc["catalogues"]["kepler"].update(kepler_created)
        snapshot_doc["catalogues"]["tess"].update(tess_created)
        receipt_created = job.literature_create(
            bucket, prefix, job.write_json(work / job.CATALOGUE_RECEIPT, snapshot_doc))
        return dict(mode="staged", writes_outputs=True, run_id=run_id, prefix=prefix,
                    commit_sha=commit_sha, baseline_sha=baseline_sha,
                    kepler=kepler_created, tess=tess_created, catalogue_receipt=receipt_created)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True, help="Fresh single-component run ID under snapshots/literature/")
    parser.add_argument("--owner-staging-approval", required=True, help="Dated YYYY-MM-DD owner staging approval")
    parser.add_argument("--raw-prefix", default=RAW_PREFIX, help=f"Bucket-relative raw prefix (default: {RAW_PREFIX})")
    parser.add_argument("--local-raw-dir", type=Path, default=None, help="Optional local directory (dry-run only)")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--dry-run", action="store_false", dest="live", help="Validate without writing to GCS (default)")
    modes.add_argument("--live", action="store_true", dest="live",
                       help="Perform create-only GCS writes after release ledger verification")
    parser.set_defaults(live=False)
    args = parser.parse_args(argv)
    try:
        result = stage_snapshot(run_id=args.run_id, owner_staging_approval=args.owner_staging_approval,
                                raw_prefix=args.raw_prefix, local_raw_dir=args.local_raw_dir, live=args.live)
    except (OSError, ValueError, csv.Error, IntegrityError, subprocess.SubprocessError) as exc:
        parser.exit(2, f"{exc}\n")
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0
