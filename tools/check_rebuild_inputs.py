#!/usr/bin/env python3
"""Read-only preflight for an unseeded release v1.0.0 rebuild through kit."""

if __name__ == "__main__":
    if not __package__:
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tools.check_rebuild_inputs import main

    raise SystemExit(main())

import argparse
import base64
from collections import Counter, defaultdict
from contextlib import nullcontext
from dataclasses import asdict, dataclass, replace
from datetime import date, datetime, timezone
from functools import lru_cache
import json
import os
from pathlib import Path
import re
import subprocess
from types import MappingProxyType

from cat1 import event_log
# Release run-list (RUNLIST_UNIQUE_COUNT) and fixed seed-roster (CANDIDATE_COUNT) counts (owner C90-C92).
from cat1.config import CANDIDATE_COUNT as FIXED_SOURCES, RUNLIST_UNIQUE_COUNT as RELEASE_SOURCES
from cat1.fetch_esa_full import ESA_RECEIPT_ERA, IntegrityError, ObjectPin, verify_object


REPO = Path(__file__).resolve().parents[1]
PROJECT = os.environ.get("GAIA_GCP_PROJECT", "your-gcp-project")
RELEASE = f"gs://{PROJECT}-data/v1_release"
MD5, SIZE, INDEX = "_MD5SUM.txt", "_data_file_sizes.txt", "index_receipt.json"
INDEX_NAMES = (MD5, SIZE, INDEX)
ARCHIVE, PACKET_MANIFEST = "stage2b_packets.tar.gz", "stage2b_manifest.json"
PACKET_RUNS = 161  # cat1/extract_packets.py:597-598
DETECTOR_LOCK = "inputs/all57k_detector_generations.tsv"
DETECTOR_PATHS = {"v1": "dr4_v1_r2/calibrated/tiles/{}/detections_v1.json",
                  "v21": "dr4_night_v21/tiles/{}/detections_v21.json"}
CODE_FINDINGS = (
    dict(stage="esa", result="NOT_RUN",
         reason="No registered complete bucket reader for ast or af. The rebuild records FAILED receipts and a nonzero run result even if the listed inputs pass.",
         reads="cat1/fetch_bucket.py (LOOKUPS), cat1/fetch_routed.py (candidate_sources), cloud/rebuild.sh:274-283"),
    dict(stage="sso", result="checked at run time",
         reason="For a nonempty marked set, Test 3 verifies and scans the complete SsoObservation copy. Preflight listing checks do not establish transit matches or nonmatches.",
         reads="cat1/fetch_routed.py (candidate_sso, read_sso_matches), cloud/rebuild.sh (sso)"),
    dict(stage="artefacts", result="silently skipped at the consumer if the merged input file is absent",
         reason="optional_evidence returns an empty list before verifying provenance for a missing angle-evidence table. Normal acquisition still separately logs FAILED requests.",
         reads="cat1/artefact_tests.py:1749-1755,1775-1782, cat1/fetch_routed.py:224-231"),
    dict(stage="legacy_items", result="live target requests blocked",
         reason="The release wrapper uses staged Gaia answers and permits only fixed private whole-object legacy reads. Missing staged evidence cannot trigger a live target query.",
         reads="cat1/legacy_items.py:232-251"),
)
REGIONAL = re.compile(r"data/region=([0-9AB][0-3]{0,12})/sector_[0-9]{3}/[\w.=-]+\.parquet", re.ASCII)
SCAN = re.compile(r"data/revolutions=(rev[0-9]{5}-[0-9]{5})/CommandedScanLaw_\1_001\.parquet")
GAP = re.compile(r"data/(GaiaGap)_001\.parquet")
SHA = re.compile(r"[a-f0-9]{64}")
PATH = re.compile(r"[a-zA-Z0-9._=/+-]+")
PIN = re.compile(r"[1-9][0-9]*")
FORBIDDEN = {".gcs-worker-key.json", "access_tokens.db", ".env", "auth.json", ".credentials.json"}


class Unverified(ValueError):
    """The listing cannot establish completeness."""


class NotListed(Unverified):
    """A successful listing did not include this object."""


@lru_cache(maxsize=1)
def read_limits():
    from cat1 import novelty_store
    from cat1.fetch_bucket import MAX_INDEX, MAX_INDEX_RECEIPT

    # The uncapped writers below define the shape, not a byte limit. These are
    # preflight read budgets for their current outputs, not new production gates.
    return MappingProxyType({
        "esa-index": MAX_INDEX,
        "esa-index-receipt": MAX_INDEX_RECEIPT,
        "event-log-zip": event_log.ZIP_BYTES,
        # novelty_store.seal: 1 KiB per fixed asset record plus 1 KiB for pinned URLs, ADQL and source metadata.
        "novelty-manifest": novelty_store.MANIFEST_LIMIT,
        # A checksum sidecar identifies one fixed-width SHA-256 entry for vsx.dat.
        "vsx-checksums": novelty_store.VSX_CHECKSUM_LIMIT,
        # Both legacy build_stage2b_packets.build writers: up to 40 entries with six hashes each;
        # 2 KiB per entry plus 16 KiB for the ledger, referee jobs and run metadata.
        "packet-manifest": (40 * 2 + 16) * 1024,
        # calibration.__main__.production_receipts and execute: artefact_thresholds.json has fixed-size
        # K1/K5 settings, magnitude coverage and outcome counters, not per-case rows. Allow 16 KiB.
        "calibration-receipt": 16 * 1024,
        # build_calibration_inputs.publish and Pin.parent: one indented JSON record per input file or
        # archive parent. Budget 512 bytes per record and four full EpochPhotometry index equivalents
        # (docs/esa_full_probe_20261205.json, plan.official.files) for photometry, epoch flags, other
        # ESA products and archival lineage, plus 64 KiB for asset records. None is a writer cardinality cap.
        "calibration-worker-manifest": 4 * 33_470 * 512 + 64 * 1024,
    })


def literal(path):
    if not PATH.fullmatch(path) or any(p in ("", ".", "..") or p.lower() in FORBIDDEN
                                       or p.lower().startswith(".gcloud") for p in path.split("/")):
        raise Unverified("Invalid literal object path")
    return path


def json_document(raw):
    def unique(items):
        value = dict(items)
        if len(items) != len(value):
            raise Unverified("Duplicate JSON key")
        return value

    return json.loads(raw, object_pairs_hook=unique)


@dataclass(frozen=True)
class ListedObject:
    size: int
    generation: str
    metadata: tuple

    def observe(self):
        return ObjectPin.from_gcs(dict(self.metadata))


class Gcloud:
    TIMEOUT = 120

    def __init__(self, project=PROJECT, executable="gcloud", *, run=subprocess.run):
        self.argv = [executable, "storage"]
        self.flags = [f"--project={project}", "--quiet", "--verbosity=error"]
        self.run = run
        self.unusable = None

    @staticmethod
    def env():
        return {**os.environ, "CLOUDSDK_CORE_DISABLE_FILE_LOGGING": "true"}

    def command(self, *args):
        if self.unusable:
            raise Unverified(self.unusable)
        try:
            return self.run(self.argv + list(args) + self.flags, capture_output=True, timeout=self.TIMEOUT,
                            env=self.env())
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise Unverified(f"gcloud {args[0]} could not run ({type(exc).__name__})") from exc

    @staticmethod
    def error(result, operation):
        # Never include arbitrary CLI output (private URLs, account names, etc.) in the report.
        stderr = result.stderr.decode(errors="replace").lower()
        for pattern, reason in (
            ("no active account", "gcloud has no active account"),
            ("active account selected", "gcloud has no active account"),
            ("snap-confine", "snap-confine lacks the required sandbox capability"),
            ("403", "bucket access denied (403)"), ("401", "bucket authentication failed (401)"),
        ):
            if pattern in stderr:
                return Unverified(f"{operation} failed: {reason}")
        return Unverified(f"{operation} failed (gcloud exit {result.returncode})")

    @lru_cache(maxsize=None)
    def listing(self, pattern, versions=False):
        result = self.command("ls", "--json", *(["--all-versions"] if versions else []), pattern)
        if result.returncode:
            if (not result.stdout.strip()
                    and result.stderr.decode(errors="replace").strip() ==
                    "ERROR: (gcloud.storage.ls) One or more URLs matched no objects."):
                return {}
            problem = self.error(result, "listing")
            if any(reason in str(problem) for reason in ("no active account", "snap-confine")):
                self.unusable = str(problem)  # No other prefix can fix an unusable local CLI.
            raise problem
        try:
            records = json_document(result.stdout) if result.stdout.strip() else []
            if not isinstance(records, list):
                raise Unverified("Expected a JSON array from gcloud storage ls")
            objects = {}
            for record in records:
                if record["type"] in {"prefix", "folder", "managed_folder"}:
                    continue
                if record["type"] != "cloud_object":
                    raise Unverified("Unexpected gcloud resource type")
                meta = record["metadata"]
                generation, size = str(meta["generation"]), str(meta["size"])
                if not PIN.fullmatch(generation) or not re.fullmatch(r"[0-9]+", size):
                    raise Unverified("Invalid listing generation or size")
                url = f"gs://{meta['bucket']}/{meta['name']}"
                if record["url"] not in (url, f"{url}#{generation}"):
                    raise Unverified("Inconsistent gcloud listing object URL")
                key = f"{url}#{generation}" if versions else url
                if key in objects:
                    raise Unverified("Duplicate object in gcloud listing")
                fields = ("bucket", "name", "generation", "size", "md5Hash", "crc32c", "contentEncoding")
                objects[key] = ListedObject(int(size), generation, tuple((field, meta.get(field)) for field in fields))
            return objects
        except Unverified:
            raise
        except (ValueError, KeyError, TypeError) as exc:
            raise Unverified("Could not parse gcloud storage ls object metadata") from exc

    @lru_cache(maxsize=8)
    def small(self, url, obj, *, kind, sha256=None, size=None):
        try:
            limit = read_limits()[kind]
        except KeyError:
            raise Unverified("Unknown bounded-read object kind") from None
        if not 0 < obj.size <= limit:
            raise Unverified(f"{kind} is empty or exceeds the {limit}-byte limit")
        observed = obj.observe()
        pin = replace(observed, uri=url, sha256=sha256, size=obj.size if size is None else size)

        def fetch(pinned_url):
            result = self.command("cat", pinned_url, f"--range=0-{pin.size - 1}")
            if result.returncode:
                raise self.error(result, f"{kind} read")
            return nullcontext((result.stdout,))

        return verify_object(pin, observed, read=fetch)


@dataclass(frozen=True)
class Use:
    stage: str
    input: str
    reads: str
    if_missing: str
    required: bool = True


def row(use, present, expected, *, status=None, reason=None, **details):
    if status is None:
        status = ("OK" if present is not None and present == expected and expected > 0 else
                  "MISSING" if present == 0 else "INCOMPLETE")
    return {**asdict(use), "present": present, "expected": expected, "status": status,
            "reason": reason, **details}


def pin_url(url):
    name, marker, pin = url.partition("#")
    return name, pin if marker else None


def one(store, use):
    _, generation = pin_url(use.input)
    try:
        found = store.listing(use.input, bool(generation))
        obj = found.get(use.input)
        if obj is None:
            return row(use, 0, 1, reason="Exact object or generation not listed")
        return row(use, int(obj.size > 0), 1, status="INCOMPLETE" if not obj.size else None,
                   reason="Listed object is empty" if not obj.size else None)
    except (OSError, ValueError) as exc:
        return row(use, None, 1, reason=str(exc))


def read_small(store, objects, url, *, kind, sha256=None, size=None):
    if url not in objects:
        raise NotListed("Required index or manifest object not listed")
    return store.small(url, objects[url], kind=kind, sha256=sha256, size=size)


def event_log_input(store, use):
    try:
        objects = store.listing(use.input)
    except (OSError, ValueError) as exc:
        return row(use, None, 1, reason=f"Event Log listing failed: {exc}")
    try:
        read_small(store, objects, use.input, kind="event-log-zip", sha256=event_log.SHA256, size=event_log.ZIP_BYTES)
    except NotListed:
        return row(use, 0, 1, reason="Exact Event Log archive not listed")
    except IntegrityError as exc:
        return row(use, None, 1, reason=f"Event Log SHA-256/size verification failed: {exc}")
    except (OSError, ValueError) as exc:
        return row(use, None, 1, reason=f"Event Log read failed: {exc}")
    return row(use, 1, 1, sha256=event_log.SHA256, bytes=event_log.ZIP_BYTES)


def split_index(raw, pattern, *, md5=False):
    rows = {}
    for line in raw.decode("ascii").splitlines():
        if not line.strip():
            continue
        if md5:
            value, rel = line.split(maxsplit=1)
            rel = rel.strip().removeprefix("*")
            valid = re.fullmatch(r"[a-fA-F0-9]{32}", value)
        else:
            rel, value = line.split("\t")
            valid = re.fullmatch(r"[0-9]+", value) and int(value) >= 12
        rel = rel.removeprefix("./")
        if rel in rows or not valid or not pattern.fullmatch(rel):
            raise Unverified("Invalid or duplicated ESA index entry")
        rows[rel] = value.lower() if md5 else int(value)
    if not rows:
        raise Unverified("Empty ESA index")
    return rows


def esa_base(product):
    from cat1.fetch_esa_full import PRODUCTS

    return PRODUCTS[product].base


def esa_index(store, objects, root, product, pattern, *, pinned_sha256=None):
    prefix = f"{root}/_index/"
    receipt = json_document(read_small(store, objects, prefix + INDEX, kind="esa-index-receipt"))
    if not isinstance(receipt, dict) or set(receipt) != {MD5, SIZE}:
        raise Unverified("Invalid index receipt")
    from cat1.novelty_store import recorded_utc

    bodies = {}
    cutoff = datetime.now(timezone.utc)
    for i, name in enumerate((MD5, SIZE)):
        entry = receipt[name]
        if (not isinstance(entry, dict) or entry.get("url") != esa_base(product) + name
                or type(entry.get("bytes")) is not int or not isinstance(entry.get("sha256"), str)):
            raise Unverified("ESA index does not match its receipt")
        recorded_utc(entry.get("retrieved_utc"), not_before=ESA_RECEIPT_ERA, not_after=cutoff)
        if pinned_sha256 is not None and entry["sha256"] != pinned_sha256[i]:
            raise Unverified(f"ESA {product} index {name} differs from the pinned SHA-256")
        bodies[name] = read_small(store, objects, prefix + name, kind="esa-index",
                                  sha256=entry["sha256"], size=entry["bytes"])
    digests = split_index(bodies[MD5], pattern, md5=True)
    sizes = split_index(bodies[SIZE], pattern)
    if digests.keys() != sizes.keys():
        raise Unverified("ESA MD5 and size indexes disagree")
    return digests, sizes


def region_code(sid):
    hp12 = sid >> 35
    return f"{hp12 >> 24:X}" + "".join(str((hp12 >> shift) & 3) for shift in range(22, -1, -2))


def routed_regions(ids, regions):
    matched, unmapped = set(), 0
    for sid in ids:
        code = region_code(sid)
        region = next((code[:i] for i in range(len(code), 0, -1) if code[:i] in regions), None)
        if region is None:
            unmapped += 1
        else:
            matched.add(region)
    return matched, unmapped


def regional_counts(wanted, listed, ready, groups):
    return dict(regions_needed=len(wanted), regions_present=sum(groups[r] <= listed for r in wanted),
                regions_partially_listed=sum(bool(groups[r] & listed) and not groups[r] <= listed for r in wanted),
                regions_ready=sum(groups[r] <= ready for r in wanted),
                missing_regions=sorted(r for r in wanted if not groups[r] <= listed),
                incomplete_regions=sorted(r for r in wanted if not groups[r] <= ready))


def esa_product(store, use, product, *, ids=None, source_scoped=False):
    from cat1.fetch_bucket import MAX_FILE_RECEIPT
    from cat1.fetch_esa_full import SSO_INDEX

    pattern, fixed_count, pinned_sha256 = {
        "GaiaGap": (GAP, 1, None), "CommandedScanLaw": (SCAN, 9, None), "SsoObservation": SSO_INDEX,
    }.get(product, (REGIONAL, None, None))
    root = use.input
    objects = None
    notes = dict(index_source=f"{root}/_index/", source_scope="point lookups" if source_scoped else "all indexed files")
    if ids is not None:
        notes["sources_supplied"] = len(ids)
    try:
        objects = store.listing(root + "/**")
        # The reader falls back to the product basename only when the preferred receipt is absent.
        if product == "AllSourceFlags" and f"{root}/_index/{INDEX}" not in objects:
            root = root.rsplit("/All-source/", 1)[0] + "/AllSourceFlags"
            notes["index_source"] = f"{root}/_index/"
            objects = store.listing(root + "/**")
        listed = {url.removeprefix(root + "/") for url in objects if url.startswith(root + "/")
                  and pattern.fullmatch(url.removeprefix(root + "/"))}
        notes["catalogue_data_files_listed"] = len(listed)
        notes["catalogue_bytes_listed"] = sum(objects[f"{root}/{name}"].size for name in listed)
        if not objects:
            return row(use, 0, fixed_count, reason="Product prefix has no objects", **notes)
        digests, sizes = esa_index(store, objects, root, product, pattern, pinned_sha256=pinned_sha256)
        if fixed_count is not None and len(sizes) != fixed_count:
            raise Unverified("ESA index does not have the product's required file count")
        groups = defaultdict(set)
        for path in sizes:
            groups[pattern.fullmatch(path)[1]].add(path)
        ready, receipts, no_md5 = set(), set(), set()
        for path in listed & sizes.keys():
            obj = objects[f"{root}/{path}"]
            receipt = objects.get(f"{root}/{path}.json")
            try:
                if receipt and receipt.size <= MAX_FILE_RECEIPT:
                    receipt.observe()
                    receipts.add(path)
                observed = obj.observe()
                if observed.md5 is None:
                    no_md5.add(path)
                expected = base64.b64encode(bytes.fromhex(digests[path])).decode()
                verify_object(replace(observed, size=sizes[path], md5=expected), observed)
            except ValueError:
                continue
            if path in receipts:
                ready.add(path)
        notes.update(catalogue_data_files_present=len(listed & sizes.keys()), catalogue_data_files_expected=len(sizes),
                     catalogue_bytes_expected=sum(sizes.values()),
                     catalogue_regions_needed=len(groups),
                     catalogue_regions_present=sum(paths <= listed for paths in groups.values()),
                     catalogue_regions_ready=sum(paths <= ready for paths in groups.values()))
        if source_scoped and ids is None:
            if len(ready) == len(sizes):
                return row(use, len(listed & sizes.keys()), len(sizes),
                           reason="Full catalogue listed and accounted for; no cohort region count supplied", **notes)
            return row(use, None, None, status="INCOMPLETE",
                       reason="No local cohort roster; the incomplete all-index listing cannot establish point coverage",
                       **notes)
        wanted, unmapped = (set(groups), 0) if not source_scoped else routed_regions(ids, groups)
        paths = {path for region in wanted for path in groups[region]}
        if ids is not None:
            notes["needed_regions"] = sorted(wanted)
        notes.update(regional_counts(wanted, listed, ready, groups), sources_without_index_region=unmapped,
                     data_files_with_receipts=len(paths & receipts), data_files_listing_verified=len(paths & ready),
                     data_files_without_gcs_md5=len(paths & no_md5))
        missing = paths - listed
        status = ("INCOMPLETE" if unmapped else "MISSING" if missing == paths else
                  "INCOMPLETE" if paths - ready else "OK")
        return row(use, len(paths & listed), len(paths), status=status,
                   reason=None if status == "OK" else "Missing indexed files, receipts, metadata checks or region mappings",
                   **notes)
    except (OSError, ValueError, TypeError, KeyError) as exc:
        if not isinstance(exc, Unverified):
            exc = Unverified("Unreadable or malformed ESA index")
        return row(use, None, fixed_count, reason=str(exc), **notes)


def novelty_vsx_mirror(store, use, root):
    from cat1 import novelty_store, snapshot_novelty

    raw, checksums = novelty_store.vsx_mirror_paths(root)
    use = replace(use, input=raw.rsplit("/", 1)[0] + "/{vsx.dat,SHA256SUMS}")
    count = None
    try:
        pin = novelty_store.vsx_mirror_pin(root)
        versions = store.listing(pin.url, True)
        sidecars = store.listing(checksums)
        count = int(pin.url in versions) + int(checksums in sidecars)
        if count != 2:
            return row(use, count, 2, reason="Missing pinned VSX mirror generation or SHA256SUMS")
        verify_object(pin, versions[pin.url].observe())
        text = read_small(store, sidecars, checksums, kind="vsx-checksums").decode("utf-8")
        snapshot_novelty.verify_vsx_checksum(text)
        return row(use, count, 2, selected_source="vsx_mirror", payload_generation=pin.generation)
    except UnicodeError:
        return row(use, count, 2, status="INCOMPLETE", reason="Unreadable VSX mirror SHA256SUMS")
    except (OSError, ValueError) as exc:
        return row(use, count, 2, status="INCOMPLETE", reason=str(exc))


def novelty(store, use, root, selected):
    from cat1 import novelty_store

    manifest_name = novelty_store.MANIFEST
    expected = len(novelty_store.ASSETS) + 1
    if selected:
        days = [selected]
    else:
        try:
            objects = store.listing(f"{root}/*/{manifest_name}")
            pattern = re.compile(re.escape(root) + r"/([0-9]{4}-[0-9]{2}-[0-9]{2})/" + re.escape(manifest_name))
            days = sorted({match[1] for url in objects if (match := pattern.fullmatch(url)) and dated(match[1])},
                          reverse=True)
        except (OSError, ValueError) as exc:
            return row(use, None, expected, reason=str(exc))
        if not days:
            return novelty_vsx_mirror(store, use, root)
    rejected = []
    for day in days:
        names = {name: f"{root}/{day}/{name}" for name in (*novelty_store.ASSETS, manifest_name)}
        count = None
        try:
            objects = store.listing(f"{root}/{day}/**")
            count = sum(url in objects for url in names.values())
            if count != expected:
                raise Unverified("Missing snapshot manifest or payload")
            raw = read_small(store, objects, names[manifest_name], kind="novelty-manifest")
            manifest = novelty_store.parse_manifest(raw, day=day)
            for name, item in manifest["files"].items():
                observed = objects[names[name]].observe()
                novelty_store.snapshot_asset_pin(names[name], item, observed)
            return row(use, expected, expected, selected_date=day, newer_rejected=rejected)
        except (UnicodeError, json.JSONDecodeError):
            rejected.append(dict(date=day, present=count, reason="Unreadable or malformed novelty manifest"))
        except (OSError, ValueError) as exc:
            rejected.append(dict(date=day, present=count, reason=str(exc)))
    return row(use, rejected[0]["present"], expected, status="MISSING" if rejected[0]["present"] == 0 else "INCOMPLETE",
               reason="No dated snapshot passed listing and manifest checks", rejected=rejected)


def dated(day):
    try:
        return date.fromisoformat(day).isoformat() == day
    except ValueError:
        return False


def packet_archives(store, use, root):
    try:
        objects = store.listing(f"{root}/**")
    except (OSError, ValueError) as exc:
        return row(use, None, PACKET_RUNS, reason=str(exc))
    runs = defaultdict(dict)
    for url, obj in objects.items():
        parts = url.removeprefix(root + "/").split("/")
        if len(parts) == 2 and parts[1] in (ARCHIVE, PACKET_MANIFEST):
            runs[parts[0]][parts[1]] = obj
    matching, pairs, errors = 0, 0, Counter()
    for run_id, assets in sorted(runs.items()):
        if set(assets) != {ARCHIVE, PACKET_MANIFEST}:
            errors["missing archive or manifest"] += 1
            continue
        pairs += 1
        try:
            from cat1.extract_packets import KEY

            literal(run_id)
            raw = store.small(f"{root}/{run_id}/{PACKET_MANIFEST}", assets[PACKET_MANIFEST], kind="packet-manifest")
            doc = json_document(raw)
            archive = doc["archive"]
            if (type(doc["schema_version"]) is not int or doc["schema_version"] != 1
                    or doc["hash_algorithm"] != "SHA-256" or doc["primary_key"] != KEY
                    or archive["name"] != ARCHIVE or not SHA.fullmatch(archive["sha256"])
                    or type(archive["bytes"]) is not int or archive["bytes"] != assets[ARCHIVE].size
                    or archive["bytes"] <= 0 or not isinstance(doc["packets"], list)
                    or type(doc["requested"]) is not int or not 0 < len(doc["packets"]) <= doc["requested"]):
                raise Unverified("Archive metadata disagrees with manifest")
            matching += 1
        except (OSError, ValueError, TypeError, KeyError) as exc:
            errors[str(exc) if isinstance(exc, Unverified) else "unreadable or malformed packet manifest"] += 1
    status = "OK" if matching == len(runs) == PACKET_RUNS else "INCOMPLETE" if runs else "MISSING"
    return row(use, pairs, PACKET_RUNS, status=status, runs_discovered=len(runs), pairs_matching_manifest=matching,
               reason=None if status == "OK" else "Packet run count, pairing or manifest check failed",
               manifest_errors=dict(errors))


def detector_history(store, use, bucket, family):
    pins = {}
    try:
        for line in (REPO / DETECTOR_LOCK).read_text(encoding="ascii").splitlines():
            if line.startswith("#"):
                continue
            kind, tile, generation, size = line.split("\t")
            if kind == family:
                key = f"{bucket}/{DETECTOR_PATHS[family].format(literal(tile))}#{generation}"
                if key in pins or not PIN.fullmatch(generation) or not PIN.fullmatch(size):
                    raise Unverified("Invalid local detector object lock")
                pins[key] = int(size)
        if not pins:
            raise Unverified("Local detector object lock is empty")
        objects = store.listing(use.input + "/*/" + DETECTOR_PATHS[family].rsplit("/", 1)[1], True)
        present = pins.keys() & objects.keys()
        good = sum(objects[key].size == pins[key] for key in present)
        return row(use, len(present), len(pins), index_source=DETECTOR_LOCK, generation_and_size_matches=good,
                   status="OK" if good == len(pins) else "INCOMPLETE" if present else "MISSING",
                   reason="Campaign lock is a conservative superset of the release's runtime detector paths")
    except (OSError, ValueError) as exc:
        return row(use, None, len(pins) or None, index_source=DETECTOR_LOCK, reason=str(exc))


def configured_pin(value, root):
    url, generation = pin_url(value)
    if not url.startswith(root + "/"):
        raise Unverified("Pin must be under the release prefix")
    literal(url.removeprefix(root + "/"))
    if generation is not None and not PIN.fullmatch(generation):
        raise Unverified("Invalid object generation pin")
    return value


def calibration_install(store, use, sha):
    from cat1.artefact_tests import require_class_calibration, verify_calibration

    url, generation = pin_url(use.input)
    try:
        obj = store.listing(use.input, bool(generation)).get(use.input)
        if obj is None:
            return row(use, 0, 1, reason="Exact object or generation not listed")
        if not isinstance(sha, str) or not SHA.fullmatch(sha):
            raise Unverified("An explicit lowercase SHA-256 pin is required")
        body = store.small(url, obj, kind="calibration-receipt", sha256=sha)
    except (OSError, ValueError) as exc:
        return row(use, None, 1, reason=str(exc))
    try:
        require_class_calibration(verify_calibration(body, sha), sha)
    except (ValueError, TypeError, KeyError):
        return row(use, 1, 1, status="INCOMPLETE", reason="Pinned calibration receipt failed the class gate")
    return row(use, 1, 1)


def calibration_bundle(store, use, root, manifest, frozen):
    """Use the production manifest contract, but never read its referenced assets."""
    from io import BytesIO
    from cat1.calibration import inputs

    class InMemoryManifest:
        def read_bytes(self):
            return raw

        def open(self, mode):
            if mode != "rb":
                raise Unverified("Manifest checking must be read-only")
            return BytesIO(raw)

    try:
        url, pin = pin_url(manifest)
        obj = store.listing(manifest, bool(pin)).get(manifest)
        if obj is None:
            raise NotListed("Required calibration manifest not listed")
        raw = store.small(url, obj, kind="calibration-worker-manifest", sha256=frozen.design["input_manifest_sha256"])
        records = inputs.manifest(InMemoryManifest(), frozen, require_complete=True)
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
        reason = str(exc) if isinstance(exc, Unverified) else "Calibration manifest missing, unreadable or invalid"
        yield row(use, 0 if isinstance(exc, NotListed) else None, 1, reason=reason)
        return
    yield row(use, 1, 1)
    bucket = root.rsplit("/", 1)[0]
    for name, rec in sorted(records.items()):
        key = f"{bucket}/{rec['object']}#{rec['generation']}"
        asset = Use("calibration worker", key, "cloud/calibration_job.py:29-35, cat1/calibration/inputs.py:261-266",
                    "fail; every asset in the frozen manifest is required")
        try:
            configured_pin(key, root)
            objects = store.listing(key, True)
            obj = objects.get(key)
            if obj is None:
                yield row(asset, 0, 1, asset=name, reason="Exact asset generation not listed")
                continue
            observed = obj.observe()
            verify_object(replace(observed, size=rec["bytes"], sha256=rec["sha256"]), observed)
            yield row(asset, 1, 1, asset=name)
        except (OSError, ValueError) as exc:
            yield row(asset, None, 1, asset=name, reason=str(exc))


def release_roster(path):
    """Validate a local release candidates.parquet (full run-list or legacy fixed seed roster)."""
    from cat1.candidates import read_roster_sets

    try:
        all_ids, fixed_ids = read_roster_sets(path)
    except ValueError as exc:
        raise Unverified(str(exc)) from exc
    if any(not 0 < v < (12 << 59) for v in all_ids):
        raise Unverified("The local release roster must contain positive int64 Gaia source IDs")
    if all_ids != fixed_ids:
        if len(all_ids) != RELEASE_SOURCES or len(fixed_ids) != FIXED_SOURCES:
            raise Unverified(
                f"The local runlist release roster must contain exactly {RELEASE_SOURCES:,} "
                f"unique positive int64 Gaia source IDs ({FIXED_SOURCES:,} in_fixed)"
            )
    elif len(all_ids) != FIXED_SOURCES:
        raise Unverified(
            f"The local fixed release roster must contain exactly {FIXED_SOURCES:,} "
            "unique positive int64 Gaia source IDs"
        )
    return sorted(all_ids)


def inventory(store, args):
    root = args.release_root.rstrip("/")
    bucket = root.rsplit("/", 1)[0]
    snapshots, staged = f"{root}/snapshots", args.esa_root or f"{root}/esa_full_staging"
    packet = f"{bucket}/phase2_stage2b"
    campaign = f"{root}/inputs/all57k_targets.parquet"
    novelty_input = f"{snapshots}/{args.novelty_date or '<YYYY-MM-DD>'}/"
    photometry = f"{staged}/AllSourcePhotometry"
    points = "NOT_RUN with reason (ESA FAILED receipt, downstream NOT_TESTABLE); rebuild records nonzero exit"
    pool = "fail the complete draw; write failed pool receipts and pool shortfalls, no API fallback"
    prod = "cat1/fetch_bucket.py:321-401"
    rows = []

    def add(stage, uri, reads, effect, *, required=True):
        rows.append(one(store, Use(stage, uri, reads, effect, required)))

    rows.append(novelty(store, Use("novelty pre-stage", novelty_input, "cloud/rebuild.sh:204-213, cloud/novelty_snapshot.py:59-127, cat1/novelty_store.py:143-210",
                                   "fail before tests; the pinned VSX mirror is used only when no dated snapshot is selected or published"),
                        snapshots, args.novelty_date))
    add("legacy", f"{root}/inputs/legacy_inputs_20261205.tar.gz", "cloud/rebuild.sh:345-351, inputs/SHA256SUMS:1",
        "fail; rebuild also hashes and unpacks the archive")
    rows.append(packet_archives(store, Use("packets", packet + "/<run>/{" + ARCHIVE + "," + PACKET_MANIFEST + "}",
                                          "cloud/rebuild.sh:365-366, cat1/extract_packets.py:242-271,490-526,540-552,597-646",
                                          "fail on missing run, archive, manifest or manifest validation"), packet))
    add("candidates", campaign, "cat1/candidates.py:296-304, cat1/window_provenance.py:299-322",
        "fail; rebuild also checks SHA-256")
    rows.append(event_log_input(store, Use("esa, events, artefacts, controls, tables", event_log.URI,
                                          "cat1/fetch_routed.py (acquire_event_log), cat1/event_log.py (verify_archive)",
                                          "fail preflight or acquisition before annotating")))
    for family, template in DETECTOR_PATHS.items():
        prefix = template.split("/{}/")[0]
        use = Use("candidates", f"{bucket}/{prefix}", "cat1/window_provenance.py:143-173,193-204,257-260,299-322",
                  "fail on missing detector original for a routed event")
        rows.append(detector_history(store, use, bucket, family))
    for product, stages, reads, effect, point_scope in (
        ("GaiaSource", "esa (source and field), controls, training_set",
         "cat1/fetch_routed.py:248-265, cat1/fetch_bucket.py:436-449,519-545,600-613, cloud/c1_inputs.py:77-86",
         "fail complete rebuild; field lookup verifies every file and records missing input", False),
        ("EpochPhotometry", "esa, controls, training_set", "cat1/fetch_routed.py:251-265, cat1/fetch_bucket.py:40,436-449",
         "fail complete rebuild; no light-curve fallback, downstream events lack observations", True),
        ("SpuriousSignal", "esa, artefacts, controls", "cat1/fetch_bucket.py:34,40-42,436-449, cat1/artefact_tests.py:1749-1782",
         points, True),
        ("AllSourcePhotometry", "esa, artefacts, controls", "cat1/fetch_bucket.py:36,40-42,436-449, cat1/controls.py:364-372, cat1/artefact_tests.py:1775-1782",
         points, True),
        ("GaiaGap", "esa, events, artefacts, controls", "cat1/fetch_routed.py:251-253, cat1/fetch_bucket.py:494-507, cat1/artefact_tests.py:1143-1157,947-960",
         "NOT_RUN with reason for PHOTO gap check; logged unavailable, not an empty valid gap table", False),
        ("VariEclipsingBinary", "esa, novelty_source, controls, training_set", "cat1/novelty.py:184-204, cat1/fetch_bucket.py:587-613, cloud/c1_inputs.py:57-69",
         pool, False),
        ("NssTwoBodyOrbit", "esa, tables", "cat1/fetch_bucket.py:30,40-42,436-449, cat1/tables.py:1055-1057",
         points, True),
        ("RvsTwoBodyOrbit", "esa, tables", "cat1/fetch_bucket.py (LOOKUPS, Archive.points), cat1/tables.py (period_inventory)",
         points, True),
        ("CommandedScanLaw", "scan_law, controls, training_set", "cat1/scan_law.py:469-482,541-564, cloud/c1_inputs.py:105-107",
         "fail at candidate scan_law if staged files are unavailable", False),
        ("SsoObservation", "sso, moving, controls", "cat1/fetch_routed.py (candidate_sso, read_sso_matches)",
         "fail SSO acquisition and leave Test 3 SSO evidence unavailable for a nonempty marked set", False),
        ("AllSourceFlags", "controls, training_set", "cat1/controls.py:98-123, cat1/training_set.py:149-178, cat1/fetch_bucket.py:509-517,587-645",
         pool, False),
    ):
        if product == "SsoObservation":
            use = Use(stages, f"{root}/esa_full_staging/{product}", reads, effect)
        else:
            product_root = f"{staged}/{'All-source/' if product == 'AllSourceFlags' else ''}{product}"
            use = Use(stages, product_root, f"{reads}; {prod}", effect)
        # Candidate-only IDs cannot prove the union needed by future control/training draws.
        ids = args.roster if product in ("NssTwoBodyOrbit", "RvsTwoBodyOrbit") else None
        rows.append(esa_product(store, use, product, ids=ids, source_scoped=point_scope))
        if product == "AllSourcePhotometry":
            rows.append(esa_product(store, Use("esa (release roster only)", photometry, "cat1/fetch_routed.py:235-265, cat1/fetch_bucket.py:436-449",
                                               points), product, ids=args.roster, source_scoped=True))
    add("training_set", campaign, "cloud/rebuild.sh:501-511", "fail if not inside legacy archive and no SHA-pinned standalone input")
    add("legacy_items", f"{bucket}/catalogs_v3/external/ogle_complete.parquet",
        "cat1/legacy_items.py:368-387,513; legacy/stage2b_builder/standard/surveys.py:134-151; legacy/stage2b_builder/faint/surveys.py:134-151",
        "NOT_RUN with reason for OGLE; observed() and missing_fields.json record the unavailable product", required=False)
    add("panels", f"{root}/inputs/proof_panels_gold_silver.zip", "cloud/rebuild.sh:636-641, inputs/SHA256SUMS:2",
        "fail; rebuild also verifies the ZIP checksum")

    receipt = Use("calibration install", args.calibration_uri or f"{root}/<CALIBRATION_URI>",
                  "cloud/rebuild.sh:172-190,466-473, cloud/seed_run.py:168-183,332-336, cat1/artefact_tests.py:207-210",
                  "fail at precheck if pinned receipt is missing, or at controls/classes if not configured")
    if args.calibration_uri:
        rows.append(calibration_install(store, receipt, args.calibration_sha256))
    else:
        rows.append(row(receipt, None, 1, reason="No CALIBRATION_URI and CALIBRATION_SHA256 supplied"))

    bundle = Use("calibration worker", args.calibration_manifest or f"{root}/<pinned inputs.json>#<generation>",
                 "cloud/calibration_job.py:19-35, cat1/calibration/inputs.py:183-237, docs/CALIBRATION_PLAN.md:404-422",
                 "when requested, fail without approved plan, manifest pin or required asset",
                 required=bool(args.calibration_manifest))
    if not args.calibration_manifest:
        rows.append(row(bundle, None, 1, reason="No generation-pinned calibration input manifest supplied"))
    else:
        try:
            from cat1.calibration.plan import read_plan
            frozen = read_plan(require_approval=True)
        except (OSError, ValueError) as exc:
            rows.append(row(bundle, None, 1, reason=str(exc)))
        else:
            rows.extend(calibration_bundle(store, bundle, root, args.calibration_manifest, frozen))

    # These are investigative shelf checks, not additional hard-coded rebuild dependencies.
    tap = f"{staged}/GaiaGap/tap/gaia_gap.parquet"
    for name in (tap, tap + ".json"):
        add("calibration input preparation only", name, "tools/build_calibration_inputs.py:338-354, cat1/fetch_esa_full.py:783",
            "NOT_RUN with reason if neither the complete TAP pair nor pinned official bulk is available", required=False)
    use = Use("K1 preparation (possible input location)", f"{staged}/auxiliary/",
              "cat1/calibration/__init__.py:6-7, tools/build_calibration_inputs.py:47-55,550-556",
              "NOT_RUN with reason if a published K1 run has no permitted pinned GFoV table", False)
    try:
        found = store.listing(use.input + "**")
        rows.append(row(use, len(found), None, reason="No fixed object name or index for this optional location"))
    except (OSError, ValueError) as exc:
        rows.append(row(use, None, None, reason=str(exc)))
    return rows


def table(rows):
    def cell(value):
        return ("?" if value is None else str(value)).replace("|", "\\|").replace("\n", " ")

    columns = ("Stage", "Input", "Need", "Present", "Expected", "Status", "Behavior if missing")
    lines = ["| " + " | ".join(columns) + " |", "|" + " --- |" * len(columns)]
    for r in rows:
        fields = (r["stage"], r["input"], "required" if r["required"] else "optional", r["present"],
                  r["expected"], r["status"], r["if_missing"])
        lines.append("| " + " | ".join(map(cell, fields)) + " |")
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-root", default=RELEASE)
    parser.add_argument("--project", default=PROJECT)
    parser.add_argument("--gcloud", default="gcloud", help="gcloud executable (existing cloud identity)")
    parser.add_argument("--release-roster", type=Path, help="existing local release candidates.parquet; no IDs are emitted")
    env = Gcloud.env()
    parser.add_argument("--novelty-date", default=env.get("NOVELTY_SNAPSHOT") or None)
    parser.add_argument("--esa-root", default=env.get("REBUILD_BUCKET_SOURCE") or None)
    parser.add_argument("--calibration-uri", default=env.get("CALIBRATION_URI") or None)
    parser.add_argument("--calibration-sha256", default=env.get("CALIBRATION_SHA256") or None)
    parser.add_argument("--calibration-manifest",
                        help="also require the separate calibration worker input URL with #generation")
    parser.add_argument("--format", choices=("both", "json", "table"), default="both")
    args = parser.parse_args(argv)
    args.release_root = args.release_root.rstrip("/")
    if not re.fullmatch(r"gs://[a-z0-9][a-z0-9._-]+/v1_release", args.release_root):
        parser.error("--release-root must be a bucket's literal /v1_release prefix")
    try:
        if args.novelty_date:
            args.novelty_date = args.novelty_date.removeprefix(args.release_root + "/snapshots/").removesuffix("/")
            if not dated(args.novelty_date):
                raise Unverified("Expected --novelty-date in YYYY-MM-DD format")
        if args.esa_root:
            args.esa_root = args.esa_root.rstrip("/")
            if pin_url(configured_pin(args.esa_root, args.release_root))[1]:
                raise Unverified("ESA root must be a literal prefix, not a generation pin")
        if bool(args.calibration_uri) != bool(args.calibration_sha256):
            raise Unverified("Supply both calibration receipt URI and SHA-256")
        if args.calibration_uri:
            configured_pin(args.calibration_uri, args.release_root)
            if not SHA.fullmatch(args.calibration_sha256):
                raise Unverified("Supply a lowercase SHA-256 for the calibration receipt")
        if args.calibration_manifest:
            configured_pin(args.calibration_manifest, args.release_root)
            if not pin_url(args.calibration_manifest)[1]:
                raise Unverified("The calibration manifest requires an immutable generation")
    except Unverified as exc:
        parser.error(str(exc))
    args.roster = None
    if args.release_roster:
        try:
            args.roster = release_roster(args.release_roster)
        except (OSError, ValueError, TypeError) as exc:
            parser.error(str(exc) if isinstance(exc, Unverified) else "Could not read the local release roster")
    store = Gcloud(args.project, args.gcloud)
    try:
        store.listing(args.release_root + "/")
        release_listing = "gcloud storage ls returned a listing"
    except Unverified as exc:
        release_listing = str(exc)
    rows = inventory(store, args)
    blocking = sum(r["required"] and r["status"] != "OK" for r in rows)
    if args.format in ("both", "json"):
        print(json.dumps({"release_root": args.release_root, "project": args.project,
                          "checked_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                          "scope": "unseeded kit rebuild and separate calibration worker",
                          "release_prefix_listing": release_listing,
                          "evidence": ("Listing metadata and bounded index, manifest and checksum-sidecar reads, and "
                                       f"the pinned Event Log ZIP ({event_log.ZIP_BYTES:,} bytes). "
                                       "No catalogue payload is downloaded or streamed."),
                          "blocking_inputs": blocking, "code_findings": CODE_FINDINGS,
                          "inputs": rows}, indent=2, sort_keys=True))
    if args.format in ("both", "table"):
        if args.format == "both":
            print()
        print(table(rows))
    return int(bool(blocking))
