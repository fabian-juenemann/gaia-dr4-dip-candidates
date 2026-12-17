"""Fill and dry-run the A8m release calibration_inputs request from a pinned pool in one command (job a8mprep1).

Steps, each timed (FP6): (a) check the pool object's live generation and size against the given pin and copy it and
its sibling receipt to the work directory (read-only gcloud, never a bucket write); (b) list the five ESA staging
prefixes and mirror their `_index/` files and per-file receipts (no payloads), reusing an existing mirror only when
its listing is byte-identical; (c) pin the pool and its receipt, then run `tools.esa_request_pins` on the draft;
(d) run the 20-shard dry-run inside `unshare -rn` with the integ23 flags; (e) write a summary JSON and refuse (exit 1)
when the fleet ceiling exceeds MAX_CEILING_EUR, the shard count is not SHARDS or the request carries an approval.
It never writes `owner_approval`; the request stays a draft until the orchestrator approves it.
"""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.a8m_fill_request import main
    raise SystemExit(main())

import argparse
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from tools.esa_request_pins import BUCKET_ROOT, GAP_PRODUCT, POOL_PRODUCTS, read_listing_lines

ROOT = Path(__file__).resolve().parents[1]
BUCKET = os.environ.get("GAIA_GCS_BUCKET", "your-gcs-bucket")
PROJECT = os.environ.get("GAIA_GCP_PROJECT", "your-gcp-project")
PRODUCTS = (*POOL_PRODUCTS, GAP_PRODUCT)
# Owner go A8mB20 (research/owner_answer_20261211_a8mb_allow_over_10.txt, SHA-256 5a1282fb...f2a4): "20 Spot machines
# n2-standard-8 ... at most 15.7 EUR (dry-run ceiling)"; 15.68 EUR is that dry-run ceiling (research/a8pprobe_report.md
# total row). The task a8mprep1 sets both limits for A8m; a different value needs a new owner go.
MAX_CEILING_EUR = Decimal("15.68")
SHARDS = 20
DRY_RUN_FLAGS = ("--machine", "n2-standard-8", "--shards", str(SHARDS), "--allow-over-10", "--shard-deadline", "115m")


class Refused(ValueError):
    """The filled request or its dry-run is outside the A8m limits."""


def gcloud(*args):
    return subprocess.run(["gcloud", "storage", *args, "--project", PROJECT], check=True,
                          capture_output=True, text=True).stdout


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def fetch_pinned(name, generation, size, dest):
    """Copy one object at its live generation; refuse if the live generation or size is not the pin."""
    live = json.loads(gcloud("objects", "describe", f"gs://{BUCKET}/{name}", "--format=json"))
    if str(live["generation"]) != str(generation) or (size is not None and int(live["size"]) != int(size)):
        raise Refused(f"{name}: live generation {live['generation']} size {live['size']} is not the pin "
                      f"{generation} {size}")
    gcloud("cp", "--no-clobber", f"gs://{BUCKET}/{name}#{generation}", str(dest))
    if dest.stat().st_size != int(live["size"]):
        raise Refused(f"{name}: copy has {dest.stat().st_size} bytes, live object {live['size']}")
    return dict(generation=str(generation), bytes=int(live["size"]), sha256=sha256(dest))


def build_listing():
    with ThreadPoolExecutor(len(PRODUCTS)) as pool:
        parts = pool.map(lambda p: gcloud("objects", "list", f"gs://{BUCKET}/{BUCKET_ROOT}/{p}/**",
                                          "--format=value[separator='\t'](name,generation,size)"), PRODUCTS)
    return "".join(parts).encode("utf-8")


def mirror_names(listing):
    return sorted(name for name in listing if "/_index/" in name or name.endswith(".json"))


def build_mirror(base, listing_bytes, listing_path):
    """Return the mirror root for this listing; reuse one only if its listing is byte-identical."""
    key = hashlib.sha256(listing_bytes).hexdigest()
    root = base / key[:16]
    stored = root / "listing.tsv"
    if stored.exists():
        if stored.read_bytes() != listing_bytes:
            raise Refused(f"{root}: stored listing differs from the live listing; use a new --mirror-base")
        reused = True
    else:
        root.mkdir(parents=True, exist_ok=True)
        # Payloads are never needed: keep only receipts (*.json) and the _index/ files.
        with ThreadPoolExecutor(len(PRODUCTS)) as pool:
            list(pool.map(lambda p: gcloud(
                "rsync", "-r", "--no-clobber", "--exclude", r"^(?!_index/)(?!.*\.json$)",
                f"gs://{BUCKET}/{BUCKET_ROOT}/{p}", str(root / BUCKET_ROOT / p)), PRODUCTS))
        reused = False
    listing = read_listing_bytes(listing_bytes)
    short = [n for n in mirror_names(listing) if not (root / n).is_file() or (root / n).stat().st_size != listing[n][1]]
    if short:
        raise Refused(f"mirror {root}: {len(short)} listed receipt or index file(s) missing or of another size, "
                      f"first {short[0]}")
    if not reused:
        stored.write_bytes(listing_bytes)
    listing_path.write_bytes(listing_bytes)
    return root, reused


def read_listing_bytes(data):
    return read_listing_lines(data.decode("utf-8").splitlines())


def check_summary(request, dryrun):
    """Return the A8m summary fields; raise Refused on a breach of the A8m limits."""
    total = dryrun["estimate"]["total"]
    shards = len(dryrun["estimate"]["shards"])
    ceiling = Decimal(total["estimated_eur_ceiling"])
    problems = []
    if ceiling > MAX_CEILING_EUR:
        problems.append(f"fleet ceiling {ceiling} EUR exceeds {MAX_CEILING_EUR} EUR")
    if shards != SHARDS:
        problems.append(f"{shards} shards, not {SHARDS}")
    if request.get("owner_approval") is not None:
        problems.append("the filled request carries an owner_approval")
    if problems:
        raise Refused("; ".join(problems))
    pins = {}
    for product in PRODUCTS:
        prefix = f"{BUCKET_ROOT}/{product}/"
        keys = [k for k in request["objects"] if k.startswith(prefix)]
        pins[product] = dict(pins=len(keys), bytes=sum(request["objects"][k]["bytes"] for k in keys))
    forecast = dryrun["estimate"]["measured_read_forecast"]
    return dict(pins_by_product=pins, objects=len(request["objects"]), shards=shards, vm_count=total["vm_count"],
                fleet_ceiling_eur=str(ceiling), max_ceiling_eur=str(MAX_CEILING_EUR),
                expected_read_bytes=forecast["expected_read_bytes"],
                bucket_bytes_inventory=dryrun["estimate"]["bucket_bytes_inventory"],
                critical_path_seconds=total["critical_path_vm_deadline_seconds"],
                owner_approval=request.get("owner_approval"))


# technical: name of the staging folder inside the new --out directory; it only decides where unchecked files wait, never a value.
PENDING_DIR = ".pending"


def finish(out, tag, dry):
    """Check the filled request and its dry-run, then publish both under their success names (r677 LOW 1).

    The filled request waits in ``out/.pending/``; the dry-run is written there too. Only after check_summary passed
    are both linked to their success names in ``out`` (create-only, os.link) and the pending copies removed, so a
    refusal never leaves a file under a success name. A refusal keeps the pending files for the record.
    """
    pending = out / PENDING_DIR
    pending_filled = pending / f"{tag}_request.json"
    pending_dry = pending / f"{tag}_dryrun_{SHARDS}.json"
    with pending_dry.open("x", encoding="utf-8") as stream:
        stream.write(dry)
    steps = check_summary(json.loads(pending_filled.read_bytes()), json.loads(dry))
    published = []
    for source in (pending_filled, pending_dry):
        target = out / source.name
        os.link(source, target)
        published.append(target)
    for source in (pending_filled, pending_dry):
        source.unlink()
    pending.rmdir()
    return published[0], published[1], steps


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--pool", required=True, help="Pool object name in the bucket (v1_release/inputs/...)")
    parser.add_argument("--generation", required=True, help="Pinned generation of the pool object")
    parser.add_argument("--bytes", type=int, required=True, help="Pinned size of the pool object")
    parser.add_argument("--request", type=Path, required=True, help="Request draft to fill (not changed)")
    parser.add_argument("--out", type=Path, required=True, help="New directory for every output (create-only)")
    parser.add_argument("--mirror-base", type=Path, default=Path("/work/tmp/a8m_mirror"),
                        help="Mirrors keyed by listing SHA-256; a byte-identical listing reuses its mirror")
    parser.add_argument("--label", default="A8M", help="Name prefix of every output, for example REHEARSAL")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out, args.mirror_base)  # integ21 F2 class: no unregistered output inside WORK_OUT
    args.out.mkdir(parents=True, exist_ok=False)
    tag = f"{args.label}_not_approved"
    timings, steps = {}, {}

    def step(name, call):
        start = time.monotonic()
        value = call()
        timings[name] = round(time.monotonic() - start, 1)
        print(f"step {name}: {timings[name]} s", file=sys.stderr, flush=True)
        return value

    try:
        pool_copy, receipt_copy = args.out / "pool.parquet", args.out / "pool.receipt.json"
        pool_pin = step("a_pool_copy", lambda: fetch_pinned(args.pool, args.generation, args.bytes, pool_copy))
        receipt_name = f"{args.pool}.receipt.json"
        live = json.loads(gcloud("objects", "describe", f"gs://{BUCKET}/{receipt_name}", "--format=json"))
        receipt_pin = fetch_pinned(receipt_name, live["generation"], None, receipt_copy)
        listing_path = args.out / "listing_esa_full_staging.tsv"
        mirror, reused = step("b_mirror", lambda: build_mirror(
            args.mirror_base, step("b_listing", build_listing), listing_path))
        draft = json.loads(args.request.read_bytes())
        if draft.get("owner_approval") is not None:
            raise Refused("the request draft already carries an owner_approval")
        for key, pin in ((args.pool, pool_pin), (receipt_name, receipt_pin)):
            if draft["objects"].get(key, pin) != pin:
                raise Refused(f"the draft pins {key} differently")
        draft = dict(draft, assets={**draft["assets"], "pool": args.pool},
                     objects=dict(sorted({**draft["objects"], args.pool: pool_pin, receipt_name: receipt_pin}.items())))
        with_pool = args.out / f"{tag}_request_with_pool.json"
        with with_pool.open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(draft, indent=2, sort_keys=True) + "\n")
        pending = args.out / PENDING_DIR
        pending.mkdir()
        pending_filled = pending / f"{tag}_request.json"
        pins_log = step("c_pins", lambda: subprocess.run(
            [sys.executable, "-B", "-m", "tools.esa_request_pins", "--pool", str(pool_copy), "--root", str(mirror),
             "--listing", str(listing_path), "--request", str(with_pool), "--out", str(pending_filled)],
            cwd=ROOT, check=True, capture_output=True, text=True).stdout)
        dry = step("d_dryrun", lambda: subprocess.run(
            ["unshare", "-rn", sys.executable, "-B", "-m", "cloud.calibration_inputs_job", "submit", "--dry-run",
             "--request", str(pending_filled), *DRY_RUN_FLAGS], cwd=ROOT, check=True, capture_output=True,
            text=True).stdout)
        filled, dryrun_path, steps = finish(args.out, tag, dry)
    except (Refused, subprocess.CalledProcessError, OSError, ValueError, KeyError) as exc:
        detail = getattr(exc, "stderr", None) or ""
        parser.exit(1, f"{parser.prog}: REFUSED: {exc}\n{detail}")
    summary = dict(label=args.label, note=f"{args.label}: draft request, owner_approval null, not an approved request",
                   pool=dict(name=args.pool, **pool_pin), pool_receipt=dict(name=receipt_name, **receipt_pin),
                   request=dict(path=str(filled), sha256=sha256(filled), bytes=filled.stat().st_size),
                   dryrun=dict(path=str(dryrun_path), sha256=sha256(dryrun_path), flags=list(DRY_RUN_FLAGS)),
                   mirror=dict(root=str(mirror), reused=reused, listing_sha256=sha256(listing_path)),
                   esa_request_pins=json.loads(pins_log), seconds=timings, **steps)
    with (args.out / f"{tag}_summary.json").open("x", encoding="utf-8") as stream:
        stream.write(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0
