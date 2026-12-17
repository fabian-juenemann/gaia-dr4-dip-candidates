"""Repackage the fixed blind controls using the historical Stage 2B builder.

Run roster offline, build on the cloud worker, then run Sol, run Astra and
evaluate. See legacy/stage2b_builder/PROVENANCE.md for the replication choices.
"""

if __name__ == "__main__":
    from cat1.legacy_items import main

    raise SystemExit(main())

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack, nullcontext
from datetime import datetime, timezone
import hashlib
import importlib
from itertools import chain
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import NamedTemporaryFile
from tools.backup_manifest import OutputMembers, publish_output
from unittest.mock import patch

import numpy as np

from . import ai_items, egress, events
from .evaluate_review import wilson


ROOT = Path(__file__).resolve().parents[1]
VENDOR = ROOT / "legacy/stage2b_builder"
PRIVATE = "legacy_items_key"
PACKETS = "legacy_items_packets"
REVIEWS = "legacy_review"
BOUND = ("observations.json", "raw_af.json", "dossier.json", "proof_panel.png", "reproduce.pyz")
FILES = (*BOUND, "review.txt")
VARIANTS = ("standard", "faint")
TYPES = {"positive": "REAL", "negative": "NO_DIP", "colour": "ARTEFACT", "scan_angle": "ARTEFACT"}
KEY_COLUMNS = {field.name: field.type for field in ai_items.KEY_SCHEMA}
MODELS = {"sol": ("gpt-6.2-sol", "high", 20261207, 1200, "primary"),
          "astra": ("gpt-6.2-astra", "xhigh", 20261208, 1800, "secondary")}
GOLD = "TIER_A_GOLD"
VERDICT_MAPPING = {GOLD: "LIKELY_REAL", "TIER_B_SILVER_HOLD": "UNCLEAR", "REJECT": "ARTEFACT",
                   "PARSE_HOLD": "NO_ANSWER", "FAILED": "NO_ANSWER"}
ANSWERS = tuple(dict.fromkeys(VERDICT_MAPPING.values()))
VERDICT_RE = re.compile(r"\b(TIER_A_GOLD|TIER_B_SILVER_HOLD|REJECT)\b")
FINAL_LINE = "\n\nEnd your report with a single explicit final line: FINAL_VERDICT: <TIER_A_GOLD|TIER_B_SILVER_HOLD|REJECT>\n"
REVIEW_ID = re.compile(r"referee\s+Gaia DR4\s+(\d+),\s+event\s+(\S+)\.")
INJECTION_RULE = ("Scale fetched Gaia epoch G flux and every fetched AF flux sample for the "
                  "exact marked transit IDs by 1 - depth. Also scale epoch BP and RP flux "
                  "for scan_angle only. Recompute supplied epoch magnitudes from the scaled flux "
                  "at the original photometric zero point and supplied flux-over-error ratios from "
                  "scaled flux and unchanged error. Keep errors, other fields and surveys as fetched.")
UNAVAILABLE_INTAKE = {
    "amp_g_peak": "No published Stream 1B detector amplitude for this control.",
    "task": "No Stream 1B task for this control.",
    "state": "No Stream 1B state for this control.",
    "new_decision": "No historical detector decision for this control.",
    "deep_bit7_only": "No historical CCD rescue decision for this control.",
    "ccd_modes": "No historical CCD lane assessment for this control.",
    "rescued_transits": "No historical CCD rescue list for this control.",
    "input_cohorts": "No historical intake cohort for this control.",
    "lane": "No historical selection lane for this control.",
    "n_ccd_pass": "No historical CCD pass count for this control.",
    "median_passing_strip_snr": "No historical passing-strip SNR for this control.",
    "z_joint": "No historical joint score for this control.",
    "ensemble_score": "No historical ensemble score for this control.",
    "selection": "No historical roster selection for this control.",
}


def json_bytes(value):
    return (json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")


def read_json(path):
    return json.loads(path.read_bytes())


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: path
    with NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        temp = Path(handle.name)
        try:
            handle.write(json_bytes(value))
            handle.close()
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)


def sha(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def code_ok(code):
    return isinstance(code, str) and ai_items.CODE_PATTERN.fullmatch(code)


def control_key(data):
    rows = ai_items.read(data / "ai_items_key", "key", KEY_COLUMNS)
    controls, seen, control_sources, candidates = {}, set(), set(), set()
    for row in rows:
        code, kind, sid = (row[k] for k in ("item_id", "item_type", "source_id"))
        if not code_ok(code) or code in seen:
            raise ValueError("Invalid or duplicate blind code")
        seen.add(code)
        if kind == "candidate" and row["label"] is None and row["injection_record"] is None:
            candidates.add(sid)
            continue
        if kind not in TYPES or row["label"] != TYPES[kind] or sid in control_sources:
            raise ValueError(f"{code}: invalid control identity or label")
        control_sources.add(sid)
        controls[code] = row
    if control_sources & candidates:
        raise ValueError("Candidate and control sources overlap")
    return controls


def intake(data, controls):
    """Translate private indexed marks to the historical identity and window."""
    if not controls:
        return {}
    private = data / "ai_items_key"
    columns = {n: ai_items.TRANSIT_SCHEMA.field(n).type
               for n in ("item_id", "transit_index", "marked", "time_tcb", "g_flux", "valid_g")}
    transits = defaultdict(list)
    for row in ai_items.read(private, "transits", columns, ids=("item_id", controls)):
        transits[row["item_id"]].append(row)
    photometry = ai_items.by_source(ai_items.read(
        private, "items", {"item_id": ai_items.S, "source_id": ai_items.I, "g_mag": ai_items.F},
        ids=("item_id", controls)))
    result = {}
    for cohort in ("positive", "negative"):
        codes = sorted(code for code, row in controls.items()
                       if (row["item_type"] == "positive") == (cohort == "positive"))
        if not codes:
            continue
        sids = [controls[code]["source_id"] for code in codes]
        base = data / "controls" / cohort
        sources = ai_items.by_source(ai_items.read(
            base, "esa/source", {"source_id": ai_items.I, "ra": ai_items.F, "dec": ai_items.F},
            ids=("source_id", sids)))
        neg_ids = [controls[code]["source_id"] for code in codes if controls[code]["item_type"] == "negative"]
        windows = ai_items.by_source(ai_items.read(
            base, "candidates/candidates", {"source_id": ai_items.I, "t_start": ai_items.F, "t_end": ai_items.F},
            ids=("source_id", neg_ids))) if neg_ids else {}
        for code in codes:
            key = controls[code]
            sid = key["source_id"]
            if photometry[sid]["item_id"] != code:
                raise ValueError(f"{code}: private item and key disagree")
            mag = ai_items.finite(photometry[sid]["g_mag"])
            coords = [ai_items.finite(sources.get(sid, {}).get(k)) for k in ("ra", "dec")]
            ids = [ai_items.identifier(tid) for tid in (key["transit_ids"] or ())]
            rows = sorted(transits[code], key=lambda row: row["transit_index"])
            if (not ids or len(ids) != len(set(ids)) or len(rows) != len(ids)
                    or [r["transit_index"] for r in rows] != list(range(len(ids)))):
                raise ValueError(f"{code}: cannot bind transit indices to exact IDs")
            marks = [r for r in rows if r["marked"] is True]
            if not marks or any(not r["valid_g"] or ai_items.finite(r["time_tcb"]) is None
                                or ai_items.finite(r["g_flux"]) is None for r in marks):
                raise ValueError(f"{code}: no usable marked G photometry")
            times = [r["time_tcb"] for r in marks]
            peak = min(marks, key=lambda row: (row["g_flux"], row["time_tcb"]))["time_tcb"]
            run_bounds = []
            if sid in windows:
                lo, hi = (ai_items.finite(windows[sid][k]) for k in ("t_start", "t_end"))
                if lo is None or hi is None or not lo <= hi or not lo - 0.0001 <= min(times) <= max(times) <= hi + 0.0001:
                    raise ValueError(f"{code}: missing or inconsistent placed window")
                groups = ai_items.scans(rows)
                run_bounds = events.episode_bounds(
                    dict(g_time=r["time_tcb"], valid=r["valid_g"], marked=r["marked"],
                         scan_index=groups.get(r["transit_index"])) for r in rows)
                if len(run_bounds) > 1:
                    lo = hi = None  # The historical adapter uses the runs instead of a single interval.
            else:
                lo, hi = min(times), max(times)
                if key["item_type"] == "negative":
                    raise ValueError(f"{code}: missing placed window")
            marked_ids = [ids[r["transit_index"]] for r in marks]
            injection = injection_spec(code, key, marks, marked_ids)
            row = dict.fromkeys(UNAVAILABLE_INTAKE)
            row.update(release="Gaia DR4", source_id=str(sid), event_id=code,
                       ra=coords[0], dec=coords[1], G=mag,
                       G_basis="Gaia DR4 phot_g_mean_mag" if mag is not None else None,
                       sign="dip", t_start_gaia=lo, t_peak_gaia=peak, t_end_gaia=hi,
                       n_marked_transits=len(marks), asteroid_state="NOT_ASSESSED",
                       asteroid=dict(ledger_state=None, disposition="NOT_ASSESSED", exact_required=False,
                                     epoch_mjd_utc=None, evidence={}))
            if len(run_bounds) > 1:
                row["event_run_bounds"] = run_bounds
            result[code] = dict(row=row, variant="faint" if mag is not None and mag > 16.0 else "standard",
                                marked_ids=marked_ids, injection=injection)
    return dict(sorted(result.items()))


def injection_spec(code, key, marks, marked_ids):
    raw, kind = key["injection_record"], key["item_type"]
    if kind not in ("colour", "scan_angle"):
        if raw is not None:
            raise ValueError(f"{code}: unexpected injection")
        return None
    audit = json.loads(raw) if raw is not None else {}
    depth = audit.get("depth")
    if (audit.get("applied_type") != kind or type(depth) not in (int, float)
            or not math.isfinite(depth) or not 0 < depth < 1):
        raise ValueError(f"{code}: invalid recorded injection")
    detail = audit.get("record") or {}
    if ("transit_indices" in detail
            and sorted(detail["transit_indices"]) != [r["transit_index"] for r in marks]):
        raise ValueError(f"{code}: injection transit indices disagree with marks")
    return dict(depth=depth, transit_ids=marked_ids, bands=["g"] if kind == "colour" else ["g", "bp", "rp"])


def write_rosters(folder, items):
    for variant in VARIANTS:
        write_json(folder / f"roster_{variant}.json", {
            "schema_version": 1, "primary_key": ["release", "source_id", "event_id"],
            "seed": ai_items.SEED, "selection_function_eligible": False, "provenance": {"ledger": None},
            "targets": [item["row"] for item in items.values() if item["variant"] == variant],
        })


def roster(data):
    data = Path(data)
    items = intake(data, control_key(data))
    private = data / PRIVATE
    private.mkdir(mode=0o700, exist_ok=True)
    if (private / "manifest.json").exists():
        raise FileExistsError("Cannot replace rosters for sealed packets")
    write_rosters(private, items)
    return len(items)


@contextmanager
def legacy_builder(variant, *protected):
    """Isolate old imports and give in-process and ZIP replay the same run adapter."""
    from . import fetch_routed

    with fetch_routed.private_workspace(*protected, prefix="legacy-builder-") as stage:
        folder = Path(stage)
        sources = list((VENDOR / variant).glob("*.py"))
        names = {path.stem for path in sources}
        for path in sources:
            (folder / path.name).write_bytes(adapt_legacy_windows(path.name, path.read_bytes()))
        saved = {name: sys.modules.pop(name) for name in names if name in sys.modules}
        sys.path.insert(0, str(folder))
        try:
            builder = importlib.import_module("build_stage2b_packets")
            transport = importlib.import_module("host_limits").HTTP
            send = transport.send

            def private_only(method, url, **kwargs):
                # The historical OGLE reader downloads one private whole object and matches locally.
                if method == "GET" and url in STAGE2B_PRIVATE_READS:
                    return send(method, url, **kwargs)
                raise OSError("Historical live target requests are disabled. No verified staged answer.")

            with patch.object(transport, "send", private_only), patch.object(builder.gaia_archive, "gaia", staged_gaia):
                yield builder
        finally:
            sys.path.remove(str(folder))
            for name in names:
                sys.modules.pop(name, None)
            sys.modules.update(saved)


def adapt_legacy_windows(name, source):
    """Adapt interval consumers without editing the pinned historical sources."""
    def replace(before, after):
        nonlocal source
        before = before.encode("ascii")
        if source.count(before) != 1:
            raise ValueError(f"Historical interval adapter no longer matches {name}")
        source = source.replace(before, after.encode("ascii"))

    if name == "common.py":
        source += b"""

def in_event(window, time):
    if time is None:
        return False
    result = False
    for lo, hi in window.get('runs', [(window['start'], window['end'])]):
        if lo is not None and hi is not None:
            result = result | ((lo - .0001 <= time) & (time <= hi + .0001))
    return result
"""
    elif name == "models.py":
        replace("from common import clean", "from common import clean, in_event")
        replace("w=obs['event'];lo,hi=w['start'],w['end']\n    raw=", "w=obs['event']\n    raw=")
        replace("ev=(t>=lo-.0001)&(t<=hi+.0001)", "ev=in_event(w,t)")
        replace("window['start']-.0001<=r['g_obs_time']<=window['end']+.0001", "in_event(window,r['g_obs_time'])")
        replace("'All slots are counted in the event window. Photometric fits require finite G, positive flux and "
                "error, at least four exploratory physical AF slots. Event membership uses the archived interval with "
                "0.0001 d rounding tolerance.'",
                "('Event membership uses per-run intervals with 0.0001 d rounding tolerance.' if 'runs' in window "
                "else 'All slots are counted in the event window. Photometric fits require finite G, positive flux "
                "and error, at least four exploratory physical AF slots. Event membership uses the archived interval "
                "with 0.0001 d rounding tolerance.')")
    elif name == "proof_panel.py":
        replace("from statistics import median", "from statistics import median\nfrom common import in_event")
        replace("None not in (w['start'],w['end'],t) and w['start']-.0001<=t<=w['end']+.0001", "in_event(w,t)")
    elif name == "timeseries.py":
        replace("from collections import defaultdict", "from collections import defaultdict\nfrom common import in_event")
        replace("t is None or not w['start']-.0001<=t<=w['end']+.0001", "not in_event(w,t)")
        replace("def recurrence(obs,period=None):", "def single_window_recurrence(obs,period=None):")
        source += b"""

def recurrence(obs, period=None):
    event = obs['event']
    if 'runs' not in event:
        return single_window_recurrence(obs, period)
    by_run = []
    for start, end in event['runs']:
        measure = single_window_recurrence(dict(obs, event=dict(event, start=start, end=end)), period)
        by_run.append(dict(start=start, end=end, **measure))
    return dict(by_run=by_run)
"""
    return source


def packet_id(value):
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
        value = int(value)
    return ai_items.identifier(value)


STAGE2B_PRIVATE_READS = frozenset({
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
    "https://storage.googleapis.com/storage/v1/b/your-gcs-bucket/o/"
    "catalogs_v3%2Fexternal%2Fogle_complete.parquet",
})


def staged_gaia(target, kind):
    """Supply historical packet products only when the verified private reader covers them."""
    from . import fetch_bucket, fetch_esa as esa, fetch_routed

    if kind not in fetch_bucket.LOOKUPS:
        raise ValueError(f"No verified staged Gaia input registered for historical {kind}")
    route = fetch_routed.configured()
    if route is None:
        raise ValueError("No verified staged Gaia input configured for historical packets")
    if not fetch_routed._has_lookup(route.archive, kind):
        raise ValueError(f"No verified staged Gaia input registered for historical {kind}")
    sid = packet_id(target["source_id"])
    job = esa.Job(kind, (sid,)) if kind in esa.DATA_PRODUCTS else esa.tap_job(kind, (sid,))
    [answer] = route.archive.points([job])
    if answer.error or not answer.files:
        raise ValueError(answer.error or "Missing verified staged-file evidence")
    rows = [json.loads(row["row_json"]) for row in answer.rows] if kind in esa.CROSSMATCH else answer.rows
    return dict(rows=rows, objects=[file.provenance() for file in answer.files])


def finite_number(value):
    return type(value) in (float, int) and math.isfinite(value)


def flux_samples(value):
    if isinstance(value, list):
        return sum(map(flux_samples, value))
    return int(finite_number(value))


def scale_flux(value, factor):
    if isinstance(value, list):
        return [scale_flux(sample, factor) for sample in value]
    return value * factor if finite_number(value) else value


def recompute_epoch_photometry(row, band, factor, fields):
    flux, mag, ratio, error = (f"{band}_{suffix}" for suffix in
                              ("flux", "mag", "flux_over_error", "flux_error"))
    if finite_number(row.get(mag)):
        # Equivalent to converting the new flux at the original zero point.
        row[mag] = row[mag] - 2.5 * math.log10(factor) if row[flux] > 0 else None
        fields[mag] = 1
    if finite_number(row.get(ratio)):
        err = row.get(error)
        value = row[flux] / err if finite_number(err) and err > 0 else None
        row[ratio] = value if finite_number(value) else None
        fields[ratio] = 1


def injection_fields(kind, spec):
    return [(f"{band}_flux", band) for band in spec["bands"]] if kind == "phot" else [("af_flux", None)]


def apply_injection(product, kind, spec, audit):
    """Update the collected measurements before the historical analysis and render."""
    changed = audit[kind] = {}
    wanted = set(spec["transit_ids"])
    factor = 1 - spec["depth"]
    for row in product["rows"]:
        tid = packet_id(row["transit_id"])
        if tid not in wanted:
            continue
        for field, band in injection_fields(kind, spec):
            value = row.get(field)
            if count := flux_samples(value):
                row[field] = scale_flux(value, factor)
                fields = changed.setdefault(str(tid), {})
                fields[field] = count
                if band is not None:
                    recompute_epoch_photometry(row, band, factor, fields)


def audit_injection(code, products, spec, changed):
    for kind, product in products.items():
        fetched = {packet_id(visit["transit_id"]): visit for visit in product["rows"]}
        for tid in spec["transit_ids"]:
            visit = fetched.get(tid)
            for field, _ in injection_fields(kind, spec):
                if visit is None:
                    yield f"injection/{kind}/{tid}/{field}", "The exact transit was not returned."
                elif not (count := flux_samples(visit.get(field))):
                    yield f"injection/{kind}/{tid}/{field}", "No finite fetched flux samples in this field."
                elif changed.get(kind, {}).get(str(tid), {}).get(field) != count:
                    raise ValueError(f"{code}: found injected transit {tid} without a complete {field} audit")


def array_nulls(value):
    if isinstance(value, list):
        return sum(map(array_nulls, value))
    return int(value is None)


SURVEY_COLUMNS = re.compile(r"observations\.json/surveys/(?:TESS/sectors/\d+|TESScut)/columns/[^/]+")


def audit_missing(value, path="", reason=None):
    if value is None or value == "" or value == [] or value == {}:
        if path.endswith("/unavailable"):
            reason = reason or "No unavailability message supplied."
        elif path.endswith("/rows"):
            reason = reason or "The fetch returned no rows and reported no reason."
        yield path, reason or "No value supplied by the historical builder or returned product."
    elif isinstance(value, dict):
        upstream = value.get("unavailable")
        for key, child in value.items():
            if key == "unavailable" and child is None and value.get("status") == "RETURNED":
                continue
            token = key.replace("~", "~0").replace("/", "~1")
            yield from audit_missing(child, f"{path}/{token}", upstream if isinstance(upstream, str) else reason)
    elif isinstance(value, list):
        if SURVEY_COLUMNS.fullmatch(path):
            if count := array_nulls(value):
                detail = f"{count} null samples in the returned array."
                yield path, f"{detail} {reason}" if reason else detail
        else:
            for index, child in enumerate(value):
                yield from audit_missing(child, f"{path}/{index}", reason)


def verify_gaia_ids(product):
    """Refuse to serialize any Gaia identifier supplied as a float."""
    if isinstance(product, dict):
        for key, value in product.items():
            if key in ("source_id", "transit_id") and value is not None:
                packet_id(value)
            else:
                verify_gaia_ids(value)
    elif isinstance(product, list):
        for value in product:
            verify_gaia_ids(value)


def build_one(builder, item, pool, staging):
    row, spec = item["row"], item["injection"]
    has_coords = row["ra"] is not None and row["dec"] is not None

    def no_coords(*args):
        raise ValueError("No complete Gaia catalogue position for this control.")

    with ExitStack() as stack:
        if not has_coords:
            fetch = builder.gaia_archive.gaia

            def gaia(target, kind):
                if kind == "field":
                    no_coords()
                return fetch(target, kind)

            stack.enter_context(patch.object(builder.gaia_archive, "gaia", gaia))
            for name in ("catalog", "footprints"):
                stack.enter_context(patch.object(builder.surveys, name, no_coords))
        obs, af = builder.collect(row, pool)
    for value in chain((af,), (obs[k] for k in (*builder.GAIA, "adjust", "xp_geometry") if k != "af")):
        verify_gaia_ids(value)
    changed, injection_missing = {}, {}
    if spec:
        products = {"phot": obs["phot"], "af": af}
        for kind, product in products.items():
            apply_injection(product, kind, spec, changed)
        injection_missing = dict(audit_injection(row["event_id"], products, spec, changed))
    # Keep the historical provenance keys, without claiming a detector origin.
    runs = row.get("event_run_bounds")
    if runs:
        obs["event"]["runs"] = [list(bounds) for bounds in runs]
    obs["provenance"].update(event="Marked Gaia DR4 run windows" if runs else "Marked Gaia DR4 event window",
                             ledger=None)
    entry = builder.seal(staging, obs, af)
    packet = staging / Path(entry["directory"]).name
    code = row["event_id"]
    packet.rename(staging / code)
    packet = staging / code
    dossier = read_json(packet / "dossier.json")
    marked = set(item["marked_ids"])
    bounds = runs or [(row["t_start_gaia"], row["t_end_gaia"])]
    legacy = {packet_id(visit["transit_id"]) for visit in obs["phot"]["rows"]
              if (t := visit.get("g_obs_time")) is not None
              and any(lo - 0.0001 <= t <= hi + 0.0001 for lo, hi in bounds)}
    missing = dict(audit_missing(row, "roster"))
    missing.update({f"roster/{field}": reason for field, reason in UNAVAILABLE_INTAKE.items()})
    for name in ("ra", "dec", "G", "G_basis"):
        if row[name] is None:
            missing[f"roster/{name}"] = "No finite Gaia catalogue measurement."
    for filename, doc in (("observations.json", obs), ("raw_af.json", af), ("dossier.json", dossier)):
        missing.update(audit_missing(doc, filename))
    missing["roster/asteroid/epoch_mjd_utc"] = "No sealed historical asteroid prefilter epoch."
    missing["roster/asteroid/ledger_state"] = "No historical asteroid assessment."
    missing["roster/asteroid/evidence"] = "No historical prefilter designations for an exact Horizons check."
    missing["observations.json/provenance/ledger"] = "Not selected from the historical ledger."
    for kind in ("nss_supp", "bh"):
        missing[f"observations.json/{kind}"] = "Fetched by the historical builder only for dynamical intake."
    missing["observations.json/event/published_peak_fraction"] = UNAVAILABLE_INTAKE["amp_g_peak"]
    if dossier["photometry"].get("faint_no_af_regime") and not af.get("unavailable"):
        missing["raw_af.json/rows"] = "No AF rows returned. The faint builder used its FoV-only fallback."
    for field, reason in {
        "microlensing": "Only evaluated on historical brightening intake.",
        "orbit": "No usable core evidence or exactly one qualifying NSS orbital solution.",
        "ephemeris": "No usable core evidence or fewer than two usable TESS sectors.",
        "astrometry": "No usable core photometry for this dip window.",
        "gaia_budget": "No usable core photometry for this dip window.",
    }.items():
        if field not in dossier:
            missing[f"dossier.json/{field}"] = reason
    missing.update(injection_missing)
    return dict(variant=item["variant"], source_id=row["source_id"], files=entry["files"],
                packet_sha256=digest(json_bytes(entry["files"])),
                prompt_sha256=digest(((packet / "review.txt").read_text(encoding="utf-8").strip() + FINAL_LINE).encode()),
                legacy_ready_for_referee=entry["ready_for_referee"],
                marked_transit_ids=item["marked_ids"],
                legacy_extra_transit_ids=sorted(legacy - marked), legacy_missing_transit_ids=sorted(marked - legacy),
                injection=dict(spec, changed_fields=changed) if spec else None), missing


def template_file(name):
    return ROOT / "prompts" / f"{name}.txt"


def template_body(name):
    return "".join(line for line in template_file(name).read_text(encoding="utf-8").splitlines(keepends=True)
                   if not line.startswith("# Source:"))


def fix_mapping(private):
    path = private / "verdict_mapping.json"
    if path.exists():
        verify_mapping(private)
    else:
        write_json(path, VERDICT_MAPPING)


def verify_mapping(private):
    if read_json(private / "verdict_mapping.json") != VERDICT_MAPPING:
        raise ValueError("Frozen verdict mapping differs from the preregistered mapping")


def build(data):
    if sys.platform != "linux" or os.environ.get("STAGE2B_VM_WORKER") != "1":
        raise RuntimeError("Legacy packet acquisition runs only on the cloud Stage 2B worker")
    return _build(Path(data).resolve())


def _build(data, load_packet=None):
    from . import fetch_routed

    private, out = data / PRIVATE, data / PACKETS
    if out.exists() or out.is_symlink() or (private / "manifest.json").exists():
        raise FileExistsError("Legacy packets already exist")
    if any((data / REVIEWS / model).exists() for model in MODELS):
        raise FileExistsError("Reviews already exist for this data root")
    key_path = data / "ai_items_key/key.parquet"
    key_sha = sha(key_path)
    items = intake(data, control_key(data))
    manifest = dict(schema_version=1, codes=list(items), packets={}, private_key_sha256=key_sha,
                    review_names_source_id=True, injection_rule=INJECTION_RULE, builder_templates={},
                    prompt_files={str(template_file(name).relative_to(ROOT).as_posix()): sha(template_file(name))
                                  for name in ("packet_review", "faint_addition", "primary", "secondary")},
                    faint_prefix_sha256=digest(template_body("faint_addition").encode("utf-8")),
                    ordering=dict(numpy_version=np.__version__, seeds={k: v[2] for k, v in MODELS.items()}),
                    packet_sha256_definition="SHA-256 of sorted file-to-SHA-256 JSON, including review.txt",
                    forwarding={"narrow": GOLD, "wide": "narrow plus Sol borderline or failed"})
    missing = {}
    with fetch_routed.private_workspace(data, out, prefix="legacy-items-") as tmp:
        private.mkdir(mode=0o700, exist_ok=True)
        fix_mapping(private)
        write_rosters(private, items)
        staging = Path(tmp) / PACKETS
        staging.mkdir()
        for variant in VARIANTS:
            executor = (ThreadPoolExecutor(16 if variant == "standard" else 24)
                        if load_packet is None else nullcontext())
            with legacy_builder(variant, data, out) as builder, executor as pool:
                manifest["builder_templates"][variant] = {
                    "path": f"legacy/stage2b_builder/{variant}/build_stage2b_packets.py:REVIEW",
                    "sha256": digest(builder.REVIEW.encode("utf-8")),
                }
                for code, item in items.items():
                    if item["variant"] == variant:
                        if load_packet is None:
                            rec, missing[code] = build_one(builder, item, pool, staging)
                        else:
                            rec, missing[code] = load_packet(code, staging)
                        verify_packet(staging / code, rec)
                        manifest["packets"][code] = rec
        if sha(key_path) != key_sha:
            raise ValueError("Private key changed during build")
        write_json(private / "missing_fields.json", missing)
        publish_output(staging, out, members=OutputMembers(
            required=tuple(f"{code}/{name}" for code in items for name in FILES)), move=True)
        write_json(private / "manifest.json", manifest)
    return manifest


def verify_packet(folder, entry):
    if folder.is_symlink() or {p.name for p in folder.iterdir()} != set(FILES):
        raise ValueError(f"{folder.name}: unexpected historical packet contents")
    hashes = {}
    for name in FILES:
        path = folder / name
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"{folder.name}: invalid packet member {name}")
        hashes[name] = sha(path)
    review = (folder / "review.txt").read_text(encoding="utf-8")
    ident = REVIEW_ID.search(review)
    if not ident or ident.groups() != (entry["source_id"], folder.name):
        raise ValueError(f"{folder.name}: wrong prompt identity")
    expected = {}
    for line in review.splitlines():
        parts = line.strip().split()
        if len(parts) == 2 and re.fullmatch(r"[0-9a-f]{64}", parts[0]) and parts[1] in BOUND:
            expected[parts[1]] = parts[0]
    if expected != {name: hashes[name] for name in BOUND}:
        raise ValueError(f"{folder.name}: historical SHA-256 mismatch")
    if hashes != entry["files"] or digest(json_bytes(hashes)) != entry["packet_sha256"]:
        raise ValueError(f"{folder.name}: private manifest SHA-256 mismatch")
    if digest((review.strip() + FINAL_LINE).encode("utf-8")) != entry["prompt_sha256"]:
        raise ValueError(f"{folder.name}: prompt SHA-256 mismatch")
    return review


def frozen_controls(data):
    controls = control_key(data)
    manifest = read_json(data / PRIVATE / "manifest.json")
    if (manifest["codes"] != sorted(controls) or manifest["packets"].keys() != controls.keys()
            or sha(data / "ai_items_key/key.parquet") != manifest["private_key_sha256"]
            or any(manifest["packets"][code]["source_id"] != str(row["source_id"]) for code, row in controls.items())):
        raise ValueError("Legacy packet manifest and private control key disagree")
    return controls, manifest


def parse_verdict(text):
    """The historical Sol parser, including its broad borderline test."""
    matches = VERDICT_RE.findall(text)
    verdict = matches[-1] if matches else "PARSE_HOLD"
    lower = text.lower()
    borderline = (verdict == "PARSE_HOLD" or "borderline" in lower
                  or ("tier_a_gold" in lower and verdict != GOLD))
    return verdict, borderline


def forward(record):
    if record["old_verdict"] == GOLD:
        return "narrow"
    if record["borderline"] or record["answer"] == "NO_ANSWER":
        return "wide"
    return None


def verify_cascade(sol, astra):
    for code, record in astra.items():
        rule = forward(sol[code]) if code in sol else None
        if rule is None or record.get("forwarding_rule") != rule:
            raise ValueError(f"{code}: Astra review is not in the frozen Sol cascade")


def recorded(data, model, manifest):
    result = {}
    for path in (data / REVIEWS / model).glob("*.json"):
        code = path.stem
        record = read_json(path)
        if (code not in manifest["packets"] or record["code"] != code
                or record["model_requested"] != MODELS[model][0]
                or record["effort"] != MODELS[model][1]
                or record["packet_sha256"] != manifest["packets"][code]["packet_sha256"]
                or record["prompt_sha256"] != manifest["packets"][code]["prompt_sha256"]
                or record["old_verdict"] not in VERDICT_MAPPING
                or VERDICT_MAPPING[record["old_verdict"]] != record["answer"]):
            raise ValueError(f"{model}/{code}: stale or invalid review record")
        result[code] = record
    return result


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def reported_model(stdout, stderr):
    # Non-JSON codex exec prints a run header. Read only the header, not model prose.
    for stream in (stderr, stdout):
        marker = re.match(r"(?:[ \t]*\r?\n)*(?:OpenAI Codex[^\r\n]*\r?\n"
                          r"(?:-{8,}[ \t]*\r?\n)?|-{8,}[ \t]*\r?\n)", stream)
        if not marker:
            continue
        header = re.split(r"(?m)^(?:user|assistant|codex|exec|-{8,})[ \t]*\r?$",
                          stream[marker.end():], maxsplit=1)[0]
        if match := re.search(r"(?m)^model:[ \t]*([\w./:-]+)[ \t]*\r?$", header):
            return match.group(1)
    return None


def attempt_call(binary, version, model, prompt, packet, output, timeout, packet_sha, env):
    requested, effort, *_ = MODELS[model]
    cmd = [binary, "exec", "-m", requested, "-c", f'model_reasoning_effort="{effort}"',
           "-s", "read-only", "--skip-git-repo-check", "-C", str(packet), "-o", str(output), "-"]
    start = utc_now()
    stdout = stderr = ""
    try:
        proc = egress.model_process(cmd, input=prompt.encode("utf-8"), capture_output=True,
                              timeout=timeout, env=env, cwd=packet)
        rc = proc.returncode
        stdout, stderr = (s.decode("utf-8", errors="replace") for s in (proc.stdout, proc.stderr))
    except subprocess.TimeoutExpired as exc:
        rc = 124
        stdout, stderr = ((s or b"").decode("utf-8", errors="replace") for s in (exc.stdout, exc.stderr))
    except OSError as exc:
        rc, stderr = None, str(exc)
    end = utc_now()
    raw = output.read_bytes().decode("utf-8", errors="replace") if output.is_file() else ""
    verdict, borderline = parse_verdict(raw) if rc == 0 and raw.strip() else ("FAILED", True)
    return dict(model_requested=requested, model_reported=reported_model(stdout, stderr), cli_version=version,
                effort=effort, start_utc=start, end_utc=end, prompt_sha256=digest(prompt.encode("utf-8")),
                packet_sha256=packet_sha, raw_answer=raw, old_verdict=verdict,
                answer=VERDICT_MAPPING[verdict], borderline=borderline, return_code=rc,
                stderr_tail=stderr[-800:] if rc != 0 else "")


def run_item(data, model, code, index, entry, binary, version, sol, timeout, env):
    from . import fetch_routed

    source = data / PACKETS / code
    attempts = []
    for retry in range(2):
        # A fresh packet copy and result file for every attempt, no sibling items or key.
        with fetch_routed.private_workspace(data, prefix="legacy-referee-") as tmp:
            home = Path(tmp)
            packet = home / code
            shutil.copytree(source, packet, symlinks=True)
            prompt = verify_packet(packet, entry).strip() + FINAL_LINE
            call = attempt_call(binary, version, model, prompt, packet, home / "answer.md",
                                timeout, entry["packet_sha256"], env)
        attempts.append(call)
        if call["answer"] != "NO_ANSWER":
            break
    record = dict(call, code=code, permutation_index=index, attempts=attempts)
    if sol is not None:
        record["forwarding_rule"] = forward(sol)
        record["forwarding_reasons"] = [reason for reason, active in (
            (GOLD, sol["old_verdict"] == GOLD), ("borderline", sol["borderline"]),
            ("failed", sol["answer"] == "NO_ANSWER")) if active]
    write_json(data / REVIEWS / model / f"{code}.json", record)
    return record


def run(data, model, codex_bin="codex", workers=4, limit=None, timeout=None):
    if workers < 1 or (limit is not None and limit < 0) or (timeout is not None and timeout < 1):
        raise ValueError("Invalid worker count, limit or timeout")
    data = Path(data).resolve()
    _, manifest = frozen_controls(data)
    _, _, seed, old_timeout, wrapper = MODELS[model]
    if (sha(template_file(wrapper)) != manifest["prompt_files"][f"prompts/{wrapper}.txt"]
            or template_body(wrapper) != "{review_txt_stripped}" + FINAL_LINE):
        raise ValueError("Historical wrapper differs from the frozen prompt")
    fix_mapping(data / PRIVATE)
    done = recorded(data, model, manifest)
    if model == "astra":
        sol = recorded(data, "sol", manifest)
        if set(sol) != set(manifest["codes"]):
            raise ValueError("Finish Sol before dispatching the restricted Astra permutation")
        verify_cascade(sol, done)
    else:
        sol = None
    order = np.random.default_rng(seed).permutation(manifest["codes"]).tolist()
    pending = [(index, code) for index, code in enumerate(order)
               if code not in done and (sol is None or forward(sol[code]))]
    chosen = pending[:limit]
    # A limit of zero verifies all eligible pending packets without invoking Codex.
    for _, code in pending if limit == 0 else chosen:
        verify_packet(data / PACKETS / code, manifest["packets"][code])
    if not chosen:
        return []
    binary = shutil.which(os.fspath(codex_bin))
    if binary is None:
        raise FileNotFoundError(f"Codex executable not found: {codex_bin}")
    binary = str(Path(binary).resolve())
    version = egress.model_process([binary, "--version"], check=True, capture_output=True, text=True,
                             encoding="utf-8", timeout=30).stdout.strip()
    if not version:
        raise ValueError("Codex did not report its CLI version")
    env = dict(os.environ, PATH=str(Path(sys.executable).parent) + os.pathsep + os.environ.get("PATH", ""),
               PYTHONDONTWRITEBYTECODE="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
    with ThreadPoolExecutor(workers) as pool:
        futures = [pool.submit(run_item, data, model, code, index, manifest["packets"][code], binary, version,
                               None if sol is None else sol[code], timeout or old_timeout, env)
                   for index, code in chosen]
        return [f.result() for f in futures]


def rate(successes, total, *pending_reasons):
    reasons = [reason for reason in pending_reasons if reason]
    if not total:
        reasons.append("Empty denominator.")
    return dict(numerator=successes, denominator=total, missing_reason=" ".join(reasons) or None,
                rate=None if reasons else successes / total,
                wilson_95=None if reasons else wilson(successes, total))


def evaluate(data):
    data = Path(data)
    controls, manifest = frozen_controls(data)
    verify_mapping(data / PRIVATE)
    sol, astra = (recorded(data, model, manifest) for model in MODELS)
    verify_cascade(sol, astra)
    groups = {kind: {code for code, row in controls.items() if row["item_type"] == kind} for kind in TYPES}
    groups["non_real"] = groups["negative"] | groups["colour"] | groups["scan_angle"]
    groups["all"] = set(controls)

    def counts(records, codes):
        found = Counter(records[code]["answer"] for code in codes if code in records)
        return {answer: found[answer] for answer in ANSWERS}

    def shares(found, total, *pending_reasons):
        return {answer: rate(count, total, *pending_reasons) for answer, count in found.items()}

    pending_astra_reason = "Pending Astra reviews for forwarded controls."

    def summarize(codes, group):
        sol_counts = counts(sol, codes)
        pending_sol = len(codes - sol.keys())
        sol_reason = "Pending Sol reviews." if pending_sol else None
        sol_shares = shares(sol_counts, len(codes), sol_reason)
        result = dict(sol=dict(answer_counts=sol_counts, answer_shares=sol_shares,
                               not_reviewed=pending_sol, likely_real=sol_shares["LIKELY_REAL"]))
        known = codes & sol.keys()
        narrow = {c for c in known if forward(sol[c]) == "narrow"}
        wide = {c for c in known if forward(sol[c]) is not None}
        # A wide-only item cannot satisfy the preregistered dual-GOLD criterion.
        joint = rate(counts(astra, narrow)["LIKELY_REAL"], len(codes), sol_reason,
                     pending_astra_reason if narrow - astra.keys() else None)
        for policy, sent in (("narrow", narrow), ("wide", wide)):
            found = counts(astra, sent)
            pending_astra = len(sent - astra.keys())
            astra_reason = pending_astra_reason if pending_astra else None
            astra_shares = shares(found, len(sent), sol_reason, astra_reason)
            result[policy] = {
                "astra": dict(answer_counts=found, answer_shares=astra_shares, forwarded=len(sent),
                              unreviewed_forwarded=pending_astra, known_not_forwarded=len(known - sent),
                              likely_real_given_forwarded=astra_shares["LIKELY_REAL"]),
                "both_passes_agree": joint,
                "forwarded_and_astra_gold": rate(found["LIKELY_REAL"], len(codes), sol_reason, astra_reason),
            }
        name = "recognition_rate" if group == "positive" else "false_acceptance_rate"
        if group != "all":
            result["sol"][name] = result["sol"]["likely_real"]
            for policy in ("narrow", "wide"):
                result[policy][name] = result[policy]["both_passes_agree"]
        return result

    metrics = dict(
        complete=set(sol) == set(controls) and set(astra) == {c for c, r in sol.items() if forward(r)},
        astra_standalone_rate=None,
        astra_standalone_reason="Not measured. Astra reviews only controls forwarded by Sol.",
        verdict_mapping=VERDICT_MAPPING,
        insufficient_data_reason="INSUFFICIENT_DATA is not a verdict category in the legacy prompt.",
        denominator_note="Sol, both_passes_agree and forwarded_and_astra_gold use all controls in the group. "
                         "forwarded_and_astra_gold is supplemental, not the preregistered dual-GOLD acceptance rule. "
                         "Astra conditional rates use "
                         "forwarded controls only. Unreviewed and not forwarded are not NO_ANSWER. "
                         "Incomplete rates and empty denominators are null.",
        scope="Lower bound for the old candidates. Controls are usually clearer and injections cover two types.",
        groups={kind: summarize(codes, kind) for kind, codes in groups.items()},
    )
    write_json(data / REVIEWS / "metrics.json", metrics)
    return metrics


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("roster", "build", "run", "evaluate"):
        sub = commands.add_parser(command)
        sub.add_argument("--data", required=True, type=Path)
        if command == "run":
            sub.add_argument("--model", choices=MODELS, required=True)
            sub.add_argument("--codex-bin", default="codex")
            sub.add_argument("--workers", type=int, default=4)
            sub.add_argument("--limit", type=int, help="Maximum new items. Zero verifies without invoking Codex.")
            sub.add_argument("--timeout", type=int, help="Seconds per call. Defaults to the historical cloud timeout.")
    args = parser.parse_args(argv)
    if args.command == "roster":
        print(f"Controls rostered: {roster(args.data)}")
    elif args.command == "build":
        print(f"Control packets sealed: {len(build(args.data)['codes'])}")
    elif args.command == "run":
        print(f"Control reviews written: {len(run(args.data, args.model, args.codex_bin, args.workers, args.limit, args.timeout))}")
    else:
        print(f"Legacy metrics complete: {evaluate(args.data)['complete']}")
