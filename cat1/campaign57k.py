"""Reconstruct and score campaign events from locally staged bucket copies."""

if __name__ == "__main__":
    from cat1.campaign57k import main

    raise SystemExit(main())

import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
from dataclasses import dataclass
from hashlib import file_digest
import json
import hashlib
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Protocol

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import artefact_tests as tests, config as cfg, events, remark
from . import campaign57k_inputs as inputs
from . import campaign57k_evidence as bucket
from . import recover_windows, tier_evidence, tiers
from . import window_provenance as provenance
from .calibration.scope import valid_test_result
from .events import padded_window, select_event
from .candidates import OLD_ROSTER_FILES, event_key, ledger_events, old_sources, resolve_event_link
from cloud.shards import sha


I, F, S, B = pa.int64(), pa.float64(), pa.string(), pa.bool_()
# technical: Parquet names list children "element"; naming it here lets the shard merge's exact schema check
# (cloud/campaign57k.py) match a written shard. List type equality ignores the child name, so no value changes.
LI = pa.list_(pa.field("element", I))
TIME = f"days, {cfg.TIME_SCALE}"
MEASURE_FIELDS = [
    ("source_id", I, "none", "Gaia DR4 source ID"),
    ("transit_id", I, "none", "Gaia DR4 transit ID"),
    ("esa_file", S, "none", "Original verified ESA relative file path"),
    ("esa_file_md5", S, "none", "MD5 of the original ESA file"),
    *((f"{b}_time", F, TIME, f"{b.upper()} observation time") for b in events.PHOT_BANDS),
    *((f"{b}_{k}", F, "electron/s", f"{b.upper()} {k.replace('_', ' ')}")
      for b in events.PHOT_BANDS for k in ("flux", "flux_error")),
    ("valid", B, "none", "Finite G time and positive finite G flux and error"),
    # Carried for the wide Test 4 reference (artefact_tests.load_test4_wide_reference); null when the extract lacks them.
    ("g_n_obs", I, "count", "DR4 epoch photometry g_n_obs (GDR4 25.12.1, CCD transits in the transit G flux, 0 to 9); "
     "null if the extract lacks the column, which leaves the CCD-count rule NOT_TESTABLE"),
    ("phot_ccd_proc_flags", LI, "bit mask list", "ESA PhotPipe per-CCD flags (SM, AF1 to AF9, BP, RP); "
     "bit 8 is the AF satellite event; null if the extract lacks the column"),
    ("transit_acq_flags", I, "bit mask", "ESA transit acquisition flags (not ccd_acq_flags); "
     "bit 12 marks AC-trimmed AF2-9 windows; null if the extract lacks the column"),
]
MARK_KEYS = ("transit_id", "g_time", "scan_index")
MASK_KEYS = ("g_n_obs", "phot_ccd_proc_flags", "transit_acq_flags")
EVENT_KEY = [MEASURE_FIELDS[0], ("event_id", S, "none", "Exact campaign detector event ID")]
COLUMNS = {
    "measurements": MEASURE_FIELDS,
    "marks": [*EVENT_KEY, MEASURE_FIELDS[1], ("scan_index", I, "none", "One-based scan within this event"),
              ("g_time", F, TIME, "G observation time of the marked transit (wide Test 4 reference order)")],
    "events": [
        *EVENT_KEY,
        ("region", S, "none", "ESA EpochPhotometry region"),
        ("photometry_coverage", S, "none", "ROWS, VERIFIED_EMPTY or UNKNOWN"),
        ("coverage_reason", S, "none", "Reason for empty or unknown extract coverage"),
        ("sign", S, "none", "Detector event sign"),
        ("transit_id", I, "none", "Optional explicit detector transit ID"),
        ("event_window_source", S, "none", "Source of the admitted event window or Pool H transit ID"),
        ("n_marked_transits", I, "count", "Original marked count admitted by the provenance gate"),
        *((field, F, TIME, "Detector time, with peak retained only as context") for field in inputs.WINDOW),
        ("t_first_marked", F, TIME, "First marked G time"),
        ("t_last_marked", F, TIME, "Last marked G time"),
        *((field, I, "none", description) for field, description in (
            ("n_transits", "Number of physical transits in the verified extract"),
            ("n_valid", "Number of valid G transits"),
            ("n_baseline", "Number of valid baseline transits used for this event"),
            ("n_marked", "Number of reconstructed marked transits"),
            ("n_distinct_scans", "Number of rotation groups among reconstructed marks"),
            ("n_episodes", "Number of episodes separated by a valid unmarked transit"))),
        ("recurrence", S, "none", "REPEATED for two or more episodes, ONE_EPISODE for one, null without marks"),
        ("single_scan_event", B, "none", "True for one rotation, null when no marks exist"),
        ("mark_basis", S, "none", "Marking rule, including verified replay or a recovered detector window"),
        ("mark_reason", S, "none", "Diagnostics for missing or incomplete marks"),
        *((f"{b}_event_depth{k}", F, "fraction", f"{b.upper()} event depth{meaning}")
          for b in events.PHOT_BANDS for k, meaning in (("", ""), ("_error", " uncertainty"))),
        ("depth_reason", S, "none", "Depth and baseline diagnostics"),
        ("old_table", S, "none", "Withdrawn origin 01, 02 or 12C only for a unique pinned match to "
         "unanimous ledger IDs after single b1: prefix normalization"),
        ("linked_source_class", S, "none", "Exact (source_id, event_id) linked candidate_class from verified tiers/tiers.parquet, or null"),
        ("linked_source_class_reason", S, "none", "Reason for linked_source_class or why no class was linked"),
    ],
    "tests": [
        *EVENT_KEY,
        ("test_number", I, "none", "Preregistered test number"),
        ("test_name", S, "none", "Preregistered test name"),
        ("result", S, "none", "PASSED, FAILED, NOT_TESTABLE, or NOT_CALIBRATED for an active Test 1B or under the Test 4 or 6 coverage rule"),
        ("reason", S, "none", "Reason for the result"),
        ("details_json", S, "mixed", "Evidence with dimensionless counts, probabilities and depth fractions"),
    ],
}
SCHEMAS = {name: pa.schema([pa.field(key, typ, metadata={"unit": unit}) for key, typ, unit, _ in columns])
           for name, columns in COLUMNS.items()}
ADAPTER_TESTS = frozenset((1, 2))
OMITTED = "not run for the 57k campaign (owner decision 2026-12-05)"
# Rule 28: Event link provenance tokens matching cat1/tiers.py:TIERS_COLUMNS['event_link_source']
# (docs/design/TIER_DISPOSITION_DESIGN.md s2.4; no external literature source found, checked 2026-12-08;
# internal pipeline provenance labels chosen after seeing DR4 campaign structure).
ALLOWED_EVENT_LINK_SOURCES = frozenset({"reviewed_fixed_link", "non_fixed_evidence_selection"})


KNOWN_VARIABLE_COLUMNS = """### `known_variables.parquet` and `summary.json`

Run `python -B -m tools.count_known_variables` from the repository root with `--roster`, `--staging-root`
and `--out`. Use a local mirror of the two products under the bucket's `v1_release/esa_full_staging` prefix,
including each product's `_index` directory and the sibling `.parquet.json` staging receipt for each copied
Parquet file. The tool verifies each index receipt, uses the same source ID region mapping as ESA full staging,
and requires every indexed file and its receipt in the roster's mapped regions. Before reading Parquet rows,
it checks the file size and MD5 against the index and SHA-256 against the staging receipt. It validates the
receipt payload locally but does not query the live bucket generation. Files outside those regions are not
read. No lookup is sent to an external catalogue. Keep the mirror unchanged for the duration of the run.

There is one row per distinct roster `source_id`, sorted by ID, including sources in neither product.
Membership is independent of the presence, value or score of any measurement.

| Column | Unit | Meaning |
| --- | --- | --- |
| `source_id` | int64 | Exact Gaia DR4 source ID from the roster. |
| `in_vari_classifier` | boolean | At least one row in `VariClassifierResult`. |
| `classifier_results` | list of structs | One struct per matching `VariClassifierResult` row, including repeated rows for the same method. Null if no row matches. |
| `classifier_results[].classifier_name` | none | DR4 classifier method name. |
| `classifier_results[].best_class_name` | none | Class label from this row, read from `best_class_name` or `classifier_best_class_name`. |
| `classifier_results[].best_class_score` | dimensionless | Best-class probability from this row, read from `best_class_score` or `classifier_best_class_prob`. |
| `classifier_results[].used_in_training` | boolean | DR4 training flag from this row. An explicit false is distinct from null. |
| `in_vari_eclipsing_binary` | boolean | At least one row in `VariEclipsingBinary`. |
| `frequency` | d⁻¹ | DR4 `frequency` from the selected `VariEclipsingBinary` row. |
| `period` | d | Native `period` if the input file has that field. In the frequency-based schema, this is derived as `1 / frequency` when frequency is positive and the reciprocal is finite. |
| `reference_time` | d, BJD(TCB) minus 2455197.5 | DR4 `reference_time` from the same binary row. It is the reference epoch, not necessarily the primary eclipse time. |

Classifier rows appear in sorted region and file order, then original row order. Method rows are separate
classifier results for the same Gaia source, not separate stellar components. Blank class or method names,
nonfinite probabilities, and missing fields are null. No value is taken from another classifier row.

For binary values, null means no matching row, no column, or no usable value in the selected row. A null
native `period` is not filled from another field. For duplicate binary rows, prefer the row with more non-null
values among `period` and `reference_time`. If still tied, take the first row in sorted region and file order,
then original row order. Values from different rows are not combined.

Both outputs are create-only, and `summary.json` is written last. In summary count objects, `targets` counts
distinct source IDs and `events` counts their input roster rows, including repeated IDs. Each target and its
events count once within each category. A label counts even when its probability or training flag is missing.

| Summary field | Meaning |
| --- | --- |
| `roster_targets` | Number of distinct source IDs in the roster. |
| `roster_events` | Number of input roster rows. |
| `in_vari_classifier` | Counts for targets with any matching `VariClassifierResult` row, with or without a label. |
| `in_vari_eclipsing_binary` | Counts for targets with any matching `VariEclipsingBinary` row. |
| `in_both` | Counts for targets matched in both products. |
| `in_either` | Counts for targets matched in at least one product. |
| `labelled_by_any_method` | Counts for targets with any non-null class label, including labels from rows with a null method name. |
| `labelled_by_classifier_name` | For each method name, counts for targets with at least one non-null class label from that method. |
| `unlabelled_in_every_method` | Counts for targets with at least one classifier row but no non-null class label in any row. Excludes targets with no classifier row. |
| `class_breakdown_by_classifier_name` | For each method name and non-null class label, counts for targets with that label from that method. |
| `classifier_label_disagreement` | Counts for targets with different non-null class labels from two distinct, non-null method names. |
| `vari_eclipsing_binary_duplicates` | `targets` and `events` for roster sources with multiple matching binary rows. `extra_rows` is the number of matching binary rows beyond the first per source. |
| `files_read` | Number of staged Parquet data files read across both products. |
| `md5_verified_count` | Number of those files whose MD5 matched the index. A successful run verifies every file read. |
| `files_read_by_product` | Number of Parquet data files read, keyed by product name. |
| `targets_without_indexed_region` | Number of roster targets with no matching indexed region, keyed by product name. |
| `input_object_hashes` | `roster` has its basename (`name`) and `sha256`. `staging` is keyed by path relative to the staging prefix. Each data file entry has `bytes`, `md5`, and `sha256`. Index files, index receipts, and data file staging receipts each have `sha256`. |
| `code_commit` | Full Git HEAD hash, or the VM launcher's `WORK_CODE_SHA` when set. |
| `code_file_sha256` | SHA-256 values keyed by repository-relative paths for the counter and shared verification module. |
| `utc_time` | Time the summary was prepared, in ISO 8601 UTC. |

The named method maps always include `Ovr`, `OvrCv`, `Multiclass` and `MulticlassCv`, and also include any
other non-null method names matched for roster targets. The keys retain their original case. Methods without
labelled targets have zero counts and an empty class map. Null method names are excluded from both maps and
the disagreement count. Distinct labels from a single method can count in several class buckets, but cannot
establish disagreement on their own. `labelled_by_any_method` plus `unlabelled_in_every_method` equals
`in_vari_classifier` for both targets and events."""


def column_document():
    lines = ["## Offline campaign Parquet", "",
             "These are internal campaign products, not release tables.", "",
             *KNOWN_VARIABLE_COLUMNS.splitlines(), ""]
    for name, columns in COLUMNS.items():
        lines += [f"### `{name}.parquet`", "", "| Column | Unit | Meaning |", "| --- | --- | --- |"]
        lines += [f"| `{key}` | {unit} | {meaning} |" for key, _, unit, meaning in columns]
        lines.append("")
    return lines


@dataclass(frozen=True)
class EventEvidence:
    """An event's selection plus source photometry for a local evidence adapter."""

    summary: dict
    lightcurve: tuple
    marked: tuple
    uncertain_mark_candidates: tuple = ()
    # Other events of the same source, for the source-wide C5 tier baseline (docs/PREREGISTRATION.md:30-31).
    other_event_marked_times: tuple = ()
    other_event_windows: tuple = ()


class EvidenceAdapter(Protocol):
    def __call__(self, evidence: EventEvidence) -> tuple[str, str, dict]:
        """Return the existing test result, reason and JSON-safe evidence."""
        ...


def measurement(raw):
    row = {name: raw[name] for name in ("source_id", "transit_id", "esa_file", "esa_file_md5")}
    for band, name in inputs.BAND_FIELDS:
        row[f"{band}_{'time' if name == 'obs_time' else name}"] = inputs.number(raw[f"{band}_{name}"])
    row["valid"] = events.valid_g(row["g_time"], row["g_flux"], row["g_flux_error"])
    row.update({name: raw.get(name) for name in inputs.OPTIONAL_PHOT_FIELDS})
    return row


def position(targets):
    values = sorted({(r["ra"], r["dec"]) for r in targets if r["ra"] is not None and r["dec"] is not None
                     and 0 <= r["ra"] < 360 and -90 <= r["dec"] <= 90})
    if not values:
        return {}
    if len(values) > 1:
        # Compare unit-vector chords so wrap and poles are handled on the sphere.
        positions = {i: dict(ra=ra, dec=dec) for i, (ra, dec) in enumerate(values)}
        xyz = tests.sky_vectors(positions, positions)
        limit = 2 * np.sin(np.deg2rad(1e-5) / 2)
        if any(np.any(np.linalg.norm(xyz[i + 1:] - vec, axis=1) > limit) for i, vec in enumerate(xyz[:-1])):
            return {}
    # Prefer full-precision values over six-decimal campaign copies. Ties use sorted pair order.
    ra, dec = max(values, key=lambda pair: sum(value != round(value, 6) for value in pair))
    return dict(ra=ra, dec=dec)


def baseline_window(target, basis=None):
    """C5 baseline exclusion window of one event, shared by curve_baseline, other_event_exclusions and event_evidence.

    A replayed event (basis REPLAYED, target window already rewritten to the replay bounds by build()) excludes
    its padded replay window: docs/REMARK.md:73 "The replay supplies the bounds for baseline exclusion when
    selected", as cat1/events.py:833-837 does for the candidate path (REPLAY = (b), owner decision 2026-12-10,
    research/owner_answer_20261210_replay_b.txt; implemented by h6fix4). A campaign list (Pool H transit_id or listed_transit_ids) excludes no window:
    docs/PREREGISTRATION.md:371-372 (amendment 5) "A campaign transit list now supersedes the window for in_window
    and baseline exclusion, leaving only the marked transits and their 0.5 d guard". Any other event excludes its
    padded campaign window.
    """
    if basis == remark.REPLAYED:  # remark.validate_marks guarantees finite ordered replay bounds.
        start, _, end = (target[field] for field in events.CAMPAIGN_WINDOW)
        return start - cfg.WINDOW_PAD_D, end + cfg.WINDOW_PAD_D
    if target.get("transit_id") is not None or target.get("listed_transit_ids"):
        return None
    return padded_window(target)


def _bases(targets, bases):
    return [None] * len(targets) if bases is None else list(bases)


def curve_baseline(curve, targets, union, masked=(), bases=None):
    windows = [window for r, basis in zip(targets, _bases(targets, bases), strict=True)
               if (window := baseline_window(r, basis)) is not None]
    times = sorted(row["g_time"] for row in union.values())
    keep = set()
    for row in curve:
        if not row["valid"] or row["transit_id"] in union or row["transit_id"] in masked:
            continue
        time = row["g_time"]
        if any(lo <= time <= hi for lo, hi in windows):
            continue
        i = bisect_left(times, time)
        if any(t - cfg.BASELINE_GUARD_D <= time <= t + cfg.BASELINE_GUARD_D
               for t in times[max(0, i - 1):i + 1]):
            continue
        keep.add(row["transit_id"])
    return keep


def other_event_exclusions(target, targets, union, own_ids, bases=None):
    """Marked times and baseline windows of the source's other events, as curve_baseline excludes them."""
    times = tuple(sorted(row["g_time"] for tid, row in union.items() if tid not in own_ids))
    windows = tuple(window for r, basis in zip(targets, _bases(targets, bases), strict=True)
                    if r["event_id"] != target["event_id"] and (window := baseline_window(r, basis)) is not None)
    return times, windows


def _uncertain_marks(target, curve, basis, *, raw_basis=None, replayed=None):
    by_id, out = {row["transit_id"]: row for row in curve}, []
    def check_ids(ids, sel_basis, label):
        for tid in ids:
            if tid not in by_id or not by_id[tid]["valid"]:
                defect = "absent_id" if tid not in by_id else "invalid_photometry"
                out.append(dict(transit_id=int(tid), selection_basis=sel_basis, defect=defect,
                                reason=f"{label} transit ID {defect.replace('_', ' ')} in photometry."))
    if replayed is not None and replayed.get("sign") == target.get("sign"):
        check_ids(replayed.get("marked_transit_ids") or (), remark.REPLAYED, "Replayed detector")
    if target.get("transit_id") is not None:
        check_ids((target["transit_id"],), "CAMPAIGN_TRANSIT_LIST", "Pool H")
    elif target.get("listed_transit_ids"):
        check_ids(target["listed_transit_ids"], "CAMPAIGN_TRANSIT_LIST", "Campaign-listed")
    elif (window := padded_window(target)) is not None and basis not in (remark.REPLAYED, "CAMPAIGN_TRANSIT_LIST", "NONE"):
        for row in curve:
            if row["g_time"] is None or (not row["valid"] and window[0] <= row["g_time"] <= window[1]):
                defect = "window_untimed" if row["g_time"] is None else "window_invalid_photometry"
                out.append(dict(transit_id=int(row["transit_id"]), selection_basis=basis, defect=defect,
                                reason=f"Window mark candidate defect: {defect}."))
        if (raw_basis or basis) == "WINDOW_TOP_N" and target.get("sign") not in tier_evidence.WINDOW_TOP_N_EVENT_SIGNS:
            out.append(dict(transit_id=None, selection_basis=basis, defect="window_event_sign",
                            reason="Event sign missing for WINDOW_TOP_N ranking."))
    return tuple(out)


def event_evidence(target, curve, selected, base_ids, region, coverage, coverage_reason, *,
                   masked=(), transit_masks=None, replayed=None, targets=(), union=None, bases=None):
    record = {key: target[key] for key in ("source_id", "event_id", "transit_id", "sign",
                                          "event_window_source", "n_marked_transits", *inputs.WINDOW)}
    record.update(region=region, photometry_coverage=coverage, coverage_reason=coverage_reason)
    if coverage == "UNKNOWN":
        record.update(dict.fromkeys(("n_transits", "n_valid", "n_baseline", "n_marked", "n_distinct_scans",
                                     "n_episodes", "recurrence", "single_scan_event", "t_first_marked", "t_last_marked",
                                     "mark_basis")))
        record.update({f"{band}_event_depth{suffix}": None for band in events.PHOT_BANDS for suffix in ("", "_error")})
        record.update(mark_reason=coverage_reason, depth_reason=coverage_reason)
        return EventEvidence(record, (), ())
    selected_rows, basis, reason = selected
    ordered = sorted(selected_rows, key=lambda r: (r["g_time"] is None, r["g_time"], r["transit_id"]))
    indices = dict(zip((r["transit_id"] for r in ordered),
                       tier_evidence.scan_indices(r["g_time"] for r in ordered), strict=True))
    total = max(indices.values(), default=0)
    mark_basis = (recover_windows.MARK_BASIS
                  if target.get("recovered_window") and basis not in (remark.REPLAYED, "NONE") else basis)
    window = baseline_window(target, basis)
    eff_masked = masked if masked or transit_masks is None else {
        tid for tid, (res, _) in transit_masks.items() if res == cfg.FAILED
    }
    lightcurve = [dict(
        r, marked=bool(r["transit_id"] in indices), valid=bool(r["valid"]),
        in_window=False if window is None else (None if r["g_time"] is None else bool(window[0] <= r["g_time"] <= window[1])),
        **dict(zip(("test4_mask_result", "test4_mask_reason"),
                   transit_masks.get(r["transit_id"], (None, None)) if transit_masks is not None else
                   ((cfg.FAILED, "Masked transit.") if r["transit_id"] in eff_masked else (None, None)))),
        baseline=bool(basis != "NONE" and r["transit_id"] in base_ids),
    ) for r in curve]
    marked = [r for r in lightcurve if r["marked"]]
    for row in marked:
        row["scan_index"] = indices[row["transit_id"]]
    depth_reasons = []
    depth = events.depth_values(lightcurve, marked, depth_reasons, masked=eff_masked)
    n_episodes = len(tier_evidence.structural_episode_bounds(lightcurve))
    recurrence = "REPEATED" if n_episodes >= 2 else "ONE_EPISODE" if n_episodes else None
    record.update(n_transits=len(curve), n_valid=sum(r["valid"] for r in curve),
                  n_baseline=sum(r["baseline"] for r in lightcurve),
                  n_marked=len(marked), n_distinct_scans=total, single_scan_event=(total == 1) if total else None,
                  n_episodes=n_episodes, recurrence=recurrence,
                  t_first_marked=marked[0]["g_time"] if marked else None,
                  t_last_marked=marked[-1]["g_time"] if marked else None,
                  mark_basis=mark_basis,
                  mark_reason=reason, depth_reason=" ".join(depth_reasons) or None, **depth)
    others = other_event_exclusions(target, targets, union or {}, set(indices), bases)
    return EventEvidence(record, tuple(lightcurve), tuple(marked),
                         _uncertain_marks(target, curve, mark_basis, raw_basis=basis, replayed=replayed), *others)


class ClusterIndex:
    """Shared Test 4 reference with compact valid transit IDs and times for the campaign."""

    def __init__(self, marked, valid, positions, *, gaps=None, gap_unit="rev", intervals=None):
        self.gaps = tests.PhotoGaps(gaps, gap_unit)
        self.n_sources = len(marked)
        self.n_scans = 0
        self.intervals = intervals
        self.round_references, self.union_scans = [], {}
        if intervals is None:
            self.context = tests.cluster_reference(sorted(marked), marked, valid, positions)
            self.n_scans = sum(max(tier_evidence.scan_indices(sorted(times)), default=0) for times in marked.values())
            self.outcomes = {}
        else:
            for sid, rows in marked.items():
                for row, scan in zip(rows, tier_evidence.scan_indices(row["g_time"] for row in rows), strict=True):
                    row["scan_index"] = scan
                self.n_scans += rows[-1]["scan_index"]
                for group in tests.index(rows, "scan_index", multiple=True).values():
                    if len(group) > 1:
                        tids = frozenset(row["transit_id"] for row in group)
                        self.union_scans.update(((sid, tid), tids) for tid in tids)
            self.context, self.outcomes = tests.fit_clustering(
                marked, valid, positions, intervals, round_references=self.round_references)

    def inputs(self, source_id, time):
        return tests.clustering_inputs(source_id, time, self.context)

    def transit(self, sid, row):
        tid, time = row["transit_id"], row["g_time"]
        if (sid, tid) in self.outcomes:
            return self.outcomes[sid, tid]
        # The measurement row carries g_n_obs and both ESA flag columns; absent keys stay NOT_TESTABLE.
        mask = tests.transit_mask(row, self.gaps)
        return tests.time_cluster(*self.inputs(sid, time), mask)

    def replay_event_scans(self, sid, by_scan):
        if not self.round_references:
            return {}
        # A scan with different membership may freeze in a different round.
        replay = {}
        for scan, rows in by_scan.items():
            first = rows[0]["transit_id"]
            if {row["transit_id"] for row in rows} != self.union_scans.get((sid, first), {first}):
                replay[scan] = rows
        if not replay:
            return {}
        # The first reference retains the sky vector even if the source drops out later.
        source_indices, xyz, *_ = self.round_references[0]
        source_index = source_indices.get(sid)
        target_xyz = xyz[source_index] if source_index is not None else None
        return tests.replay_clustering(sid, replay, self.round_references,
                                       lambda sid, row: self.intervals[sid, row["transit_id"]], target_xyz)


def cluster_event(index, sid, marks, cache):
    by_scan = tests.index(marks, "scan_index", multiple=True)
    replayed = index.replay_event_scans(sid, by_scan)
    statuses, reasons, scans = [], {}, []
    for scan, rows in sorted(by_scan.items()):
        entries = []
        for row in rows:
            tid = row["transit_id"]
            key = sid, tid
            if key not in replayed and key not in cache:
                cache[key] = index.transit(sid, row)
            entries.append((tid, *(replayed[key] if key in replayed else cache[key])))
        status, reason = tests.scan_result((res, why) for _, res, why, _ in entries)
        statuses.append(status)
        reasons.setdefault(status, reason)
        scans.append(dict(scan_index=scan, result=status, reason=reason,
                          transits=[dict(transit_id=str(tid), result=res, reason=why, **extra)
                                    for tid, res, why, extra in entries]))
    status, reason, details = tests.combine_scans(statuses, reasons)
    return status, reason, dict(details, scans=scans)


def color_test(evidence, geometry_shared=(), *, calibration=tests.Calibration(), masked=()):
    return tests.source_colour(evidence.lightcurve, tests.scalar(evidence.summary["g_event_depth"]),
                              geometry_shared=geometry_shared, pass_sigma=calibration.bprp_pass_sigma, masked=masked)


def evaluate_event_evidence(evidence, results, *, phot_g_mean_mag=None, calibration_status=None,
                            provenance_verified=True, pooled_calibration_failed=False,
                            outside4=None, unknown_test4_ref=False, verified_source_failure_reasons=()):
    """Forward exact per-transit masks, scan outcomes, and uncertain marks into cat1/tier_evidence.py."""
    sid = int(evidence.summary["source_id"])
    transits = [dict(
        source_id=sid, transit_id=int(r["transit_id"]), marked=bool(r["marked"]),
        valid=None if r.get("valid") is None else bool(r["valid"]),
        g_time=r.get("g_time"), g_flux=r.get("g_flux"), g_flux_error=r.get("g_flux_error"),
        g_mag=r.get("g_mag"), in_window=None if r.get("in_window") is None else bool(r["in_window"]),
        test4_mask_result=r.get("test4_mask_result"),
    ) for r in evidence.lightcurve]
    src_fails = [
        *verified_source_failure_reasons,
        *((out[1] if len(out) > 1 and isinstance(out[1], str) and out[1].strip() else f"Test {n} failed")
          for n in (2, 3, 4) if (out := results.get(n)) is not None and out[0] == cfg.FAILED and bucket._scan_map(out) is None),
    ]
    mag_val = tests.scalar(phot_g_mean_mag) if phot_g_mean_mag is not None else np.nan
    return tier_evidence.evaluate_episode_evidence(dict(
        source_id=sid, transits=transits,
        scan_outcomes=bucket.scan_outcomes_for_evidence(
            sid, evidence.marked, results.get(2), results.get(4), results.get(3),
            test4_unknown_ref=unknown_test4_ref, test4_outside=outside4),
        mark_basis=evidence.summary.get("mark_basis"),
        provenance_verified=bool(provenance_verified and evidence.summary.get("photometry_coverage") != "UNKNOWN"),
        phot_g_mean_mag=float(mag_val) if np.isfinite(mag_val) else None,
        event_sign=evidence.summary.get("sign"),
        calibration_status=cfg.NOT_CALIBRATED if outside4 is not None else calibration_status,
        pooled_calibration_failed=bool(pooled_calibration_failed),
        verified_source_failure_reasons=tuple(src_fails),
        uncertain_mark_candidates=list(evidence.uncertain_mark_candidates),
        other_event_marked_times=list(evidence.other_event_marked_times),
        other_event_windows=[list(w) for w in evidence.other_event_windows],
    ))


def check_event_id_collisions(keys):
    """Reject any normalized b1: event_id collision for one int64 source_id."""
    seen = {}
    for sid, eid in keys:
        if type(sid) is not int or not (0 < sid < (1 << 63)):
            raise ValueError(f"Invalid int64 source_id for event join: {sid!r}")
        if eid is None:
            continue
        if not isinstance(eid, str) or not eid:
            raise ValueError(f"Invalid event_id for source {sid}: {eid!r}")
        norm = (sid, event_key(eid))
        prior = seen.get(norm)
        if prior is not None and prior != eid:
            raise ValueError(f"Normalized b1: event_id collision for source {sid}: {prior!r} vs {eid!r}")
        seen[norm] = eid


def load_verified_tiers_links(tiers_path, *, data_root=None):
    """Read verified tiers/tiers.parquet and index exact (source_id, event_id) links."""
    path = Path(tiers_path)
    sums = path.parent / "SHA256SUMS"
    rows = tiers.read_verified_classes(path, data_root=data_root, fixed_only=False)
    sums_sha = hashlib.sha256(sums.read_bytes()).hexdigest()
    pq_sha = hashlib.sha256(path.read_bytes()).hexdigest()
    tiers.read_verified_classes(path, data_root=data_root, fixed_only=False,
                                expected_tiers_sha256sums_sha256=sums_sha)
    by_key, by_source = {}, {}
    for row in rows:
        sid = row["source_id"]
        if "event_id" not in row or "event_link_source" not in row or "class_reason" not in row:
            raise ValueError("tiers/tiers.parquet missing event_id, event_link_source, or class_reason")
        eid, link_src, reason = row["event_id"], row["event_link_source"], row["class_reason"]
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError(f"{sid}: missing class_reason in tiers/tiers.parquet")
        if eid is None:
            if link_src is not None:
                raise ValueError(f"{sid}: non-null event_link_source {link_src!r} with null event_id")
        else:
            if not isinstance(eid, str) or not eid:
                raise ValueError(f"{sid}: invalid event_id {eid!r} in tiers/tiers.parquet")
            if link_src not in ALLOWED_EVENT_LINK_SOURCES:
                raise ValueError(f"{sid}: invalid event_link_source {link_src!r} in tiers/tiers.parquet")
            by_key[(sid, eid)] = row
        by_source[sid] = row
    check_event_id_collisions(by_key.keys())
    return by_key, by_source, sums_sha, pq_sha


def link_source_class(record, reviewed, *, tiers_index=None, unlinked_reason=None):
    """Join linked_source_class by exact (source_id, event_id) equality without b1: stripping."""
    sid, eid = record["source_id"], record["event_id"]
    old_table = None if reviewed is None else reviewed.get((sid, eid))
    if tiers_index is None:
        return dict(old_table=old_table, linked_source_class=None,
                    linked_source_class_reason="verified tiers/tiers.parquet not provided")
    by_key, by_source = tiers_index
    matched = by_key.get((sid, eid))
    if matched is not None:
        tiers.validate_class(matched["candidate_class"])
        return dict(old_table=old_table, linked_source_class=matched["candidate_class"],
                    linked_source_class_reason=matched["class_reason"])
    if sid in by_source:
        reason = (unlinked_reason or "source has no linked event_id in tiers/tiers.parquet"
                  if by_source[sid]["event_id"] is None
                  else "not the linked source event in tiers/tiers.parquet")
        return dict(old_table=old_table, linked_source_class=None, linked_source_class_reason=reason)
    return dict(old_table=old_table, linked_source_class=None,
                linked_source_class_reason=unlinked_reason or "source not present in tiers/tiers.parquet")


def select_regions(regions, shard_index, shard_count, pilot_regions, seed):
    if shard_count < 1 or not 0 <= shard_index < shard_count:
        raise ValueError("invalid shard index/count")
    regions = sorted(regions)
    if pilot_regions is not None:
        if not 1 <= pilot_regions <= len(regions):
            raise ValueError("pilot region count must be between 1 and the number of mapped regions")
        regions = [regions[i] for i in sorted(np.random.default_rng(seed).choice(
            len(regions), size=pilot_regions, replace=False))]
    return regions[shard_index::shard_count]


def write_rows(writer, name, rows):
    if rows:
        writer.write_table(pa.Table.from_pylist(rows, schema=SCHEMAS[name]))


def write_manifest(path, manifest):
    body = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    # atomic-publication: path
    stream = NamedTemporaryFile(dir=path.parent, prefix=f"{path.name}.", suffix=".tmp",
                                mode="w", encoding="utf-8", delete=False)
    temp = Path(stream.name)
    try:
        with stream:
            stream.write(body)
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def fit_angles(evidence, snapshot, regions, mapped, selected):
    times, controls = defaultdict(list), []
    selected = set(selected)
    if evidence.measured:
        for region, ids in mapped.items():
            if region not in selected and not any(sid in evidence.measured for sid in ids):
                continue
            phot, _ = inputs.read_region(snapshot, region, ids, regions[region])
            for sid, raw in phot.items():
                source = evidence.sources.get(sid, {})
                measured = evidence.measured.get(sid, {})
                if not measured and (region not in selected or not source):
                    continue
                wanted = bucket.requests_for(source, map(measurement, raw.values()), measured)
                for row in wanted:
                    if row["measured"] and row["g_time"] is not None:
                        controls.append(row)
                    if "position" in row and (region in selected or row["measured"]):
                        for fov in bucket.scan_law.fovs(row):
                            times[fov].append(row["g_time"])
    evidence.fit(controls, {fov: np.unique(times[fov]) for fov in bucket.scan_law.FOVS})


def calibration_key(pins):
    keys = [key for key in pins if key.endswith("/" + tests.CALIBRATION_RECEIPT.name)]
    if len(keys) > 1:
        raise ValueError("A campaign may pin only one calibration receipt")
    return keys[0] if keys else None


def campaign_calibration(snapshot):
    local, local_digest = tests.read_calibration(snapshot.root)
    key = calibration_key(snapshot.pins)
    if key is None:
        return local, local_digest
    content = snapshot.body(key)
    digest = snapshot.used[key]["sha256"]
    if local_digest is not None and local_digest != digest:
        raise ValueError("Installed calibration differs from the frozen campaign receipt")
    return tests.verify_calibration(content, digest), digest


def build(root, pins, out, *, old_tables=None, ledger=None, shard_index=0, shard_count=1,
          pilot_regions=None, seed=cfg.REVIEW_SEED, adapters: dict[int, EvidenceAdapter] | None = None,
          replay_path=None, calibration=None, tiers_path=None):
    if (old_tables is None) != (ledger is None):
        raise ValueError("old tables and review ledger must be provided together")
    adapters = adapters or {}
    if adapters.keys() - ADAPTER_TESTS:
        raise ValueError("campaign adapters are only supported for Tests 1 and 2")
    snapshot = inputs.Snapshot(root, pins)
    sources = inputs.read_targets(snapshot)
    campaign_keys = [(row["source_id"], row["event_id"]) for group in sources.values() for row in group]
    check_event_id_collisions(campaign_keys)
    tiers_index = None
    tiers_sums_sha = tiers_pq_sha = None
    if tiers_path is not None:
        by_key, by_source, tiers_sums_sha, tiers_pq_sha = load_verified_tiers_links(tiers_path)
        check_event_id_collisions([*campaign_keys, *by_key.keys()])
        tiers_index = (by_key, by_source)
    reviewed = None
    link_failures = {}
    if old_tables is not None:
        old_map = old_sources(old_tables)
        reviewed = {}
        review_events = ledger_events(ledger, old_map)
        for sid in old_map.keys() & sources.keys():
            link = resolve_event_link(sources[sid], review_events.get(sid, ()))
            if link.reason:
                link_failures[sid] = link.reason
            elif link.target is not None:
                reviewed[sid, link.target["event_id"]] = old_map[sid]
        review_inputs = {name: old_tables / name for name in OLD_ROSTER_FILES.values()}
        review_inputs["review_ledger"] = ledger
        review_hashes = {}
        for name, path in review_inputs.items():
            with path.open("rb") as stream:
                review_hashes[name] = file_digest(stream, "sha256").hexdigest()
    pinned, calibration_sha256 = campaign_calibration(snapshot)
    if reviewed:
        tests.require_class_calibration(pinned, calibration_sha256)
    if calibration is not None and calibration_sha256 is not None and calibration != pinned:
        raise ValueError("Explicit settings differ from the frozen campaign receipt")
    calibration = pinned if calibration is None else calibration
    af_active = calibration.k5 is not None
    has_g_coverage = calibration.g_coverage is not None
    pinned_coverage = calibration_sha256 is not None and has_g_coverage
    if replay_path is not None and snapshot.used[inputs.TARGET]["sha256"] != remark.TARGET_SHA:
        raise ValueError("Staged campaign roster differs from the frozen replay roster")
    verified, replay_hashes = (remark.load_verified_with_hashes(replay_path) if replay_path is not None else ({}, None))
    out.mkdir(parents=True, exist_ok=True)
    if (any((out / f"{name}.parquet").exists() for name in SCHEMAS)
            or any((out / name).exists() for name in ("manifest.json", provenance.TABLE))):
        raise ValueError("campaign output already exists; choose a fresh directory")
    targets = {provenance.key(row): row for group in sources.values() for row in group}
    pin = dict(object_path=inputs.TARGET, **{
        "object_" + k: v for k, v in snapshot.used[inputs.TARGET].items()})
    priors = [dict(row, prior=provenance.campaign_values(row)) for row in targets.values()]
    # Validate recovery against the original roster, then check it against the independent archive audit.
    recover_windows.stage_into(snapshot, sources)
    audited, counts = provenance.audit(priors, targets, provenance.snapshot_reader(snapshot),
                                       pin, out / provenance.TABLE)
    for prior in priors:
        key = provenance.key(prior)
        row = targets[key]
        source, values, sign, reason = audited[key]
        if row.get("recovered_window") and (row["t_start_gaia"], row["t_end_gaia"]) != (
                values["t_start"], values["t_end"]):
            raise ValueError(f"Recovered window disagrees with audited detector endpoints for {key!r}")
        if source in provenance.DETECTOR.values() and recover_windows.absent(prior):
            row["recovered_window"] = True
        row.update(sign=sign, event_window_source=source, **{
            target: values[field] for target, field in zip(inputs.WINDOW, provenance.TIMES, strict=True)})
        row.update(n_marked_transits=values["n_marked_transits"], transit_id=values["transit_id"])
        if source == "none":
            row["recovery_reason"] = reason
    regions = inputs.read_index(snapshot)
    mapped = inputs.route(sources, regions)
    selected = select_regions(mapped, shard_index, shard_count, pilot_regions, seed)
    selected_set = set(selected)
    local = bucket.Evidence(snapshot, sources, {sid for region in selected for sid in mapped[region]})
    fit_angles(local, snapshot, regions, mapped, selected)
    coverage_totals, region_coverage = Counter(), {}
    valid, marked, positions, pending = {}, {}, {}, []
    gaps = tests.PhotoGaps(local.gaps, local.gap_unit)
    intervals = {}
    measurement_count = mark_count = 0
    with (pq.ParquetWriter(out / "measurements.parquet", SCHEMAS["measurements"], compression="zstd") as mw,
          pq.ParquetWriter(out / "marks.parquet", SCHEMAS["marks"], compression="zstd") as kw):
        for region, ids in mapped.items():
            phot, coverage_reason = inputs.read_region(snapshot, region, ids, regions[region])
            region_coverage[region] = coverage_reason or "complete"
            region_measurements, region_marks = [], []
            emit = region in selected_set
            for sid in ids:
                targets = sorted(sources[sid], key=lambda row: row["event_id"])
                raws = phot.get(sid, {}).values()
                curve = sorted(map(measurement, raws),
                               key=lambda r: (r["g_time"] is None, r["g_time"], r["transit_id"]))
                coverage = "UNKNOWN" if coverage_reason else "ROWS" if curve else "VERIFIED_EMPTY"
                coverage_totals[coverage] += 1
                selections, union = None, {}
                if coverage != "UNKNOWN":
                    selections, union = events.test4_reference_population(targets, curve, verified)
                    for i, (target, (_, basis, _)) in enumerate(zip(targets, selections, strict=True)):
                        if basis == remark.REPLAYED:
                            replayed = verified[sid, target["event_id"]]
                            targets[i] = dict(target, t_start_gaia=replayed["t_start"],
                                              t_peak_gaia=replayed["t_peak"], t_end_gaia=replayed["t_end"])
                masked, transit_masks = set(), {}
                mag = local.sources.get(sid, {}).get("phot_g_mean_mag")
                outside4 = tests.g_coverage_outcome(calibration.g_coverage, "K4", mag, g_edges=calibration.g_edges)
                outside6 = tests.g_coverage_outcome(calibration.g_coverage, "K6", mag, g_edges=calibration.g_edges)
                if coverage != "UNKNOWN":
                    for row in curve:
                        tid = row["transit_id"]
                        mask = tests.transit_mask(row, gaps, mag)
                        transit_masks[tid] = mask
                        if row["valid"] and mask[0] == cfg.FAILED:
                            masked.add(tid)
                        if union and row["valid"] and tid in union:
                            intervals[sid, tid] = mask
                if union:
                    marked[sid] = [dict(g_time=r["g_time"], transit_id=r["transit_id"])
                                   for r in curve if r["transit_id"] in union]
                    valid[sid] = tests.cluster_opportunities(
                        r for r in curve if r["valid"] and r["transit_id"] not in masked)
                    positions[sid] = position(targets)
                if not emit:
                    continue
                region_measurements.extend(curve)
                bases = [basis for _, basis, _ in selections] if selections is not None else None
                baseline = curve_baseline(curve, targets, union, masked, bases) if selections is not None else set()
                angles = local.angles(sid, curve) if union else {}
                for i, target in enumerate(targets):
                    selection = selections[i] if selections is not None else None
                    eid = target["event_id"]
                    evidence = event_evidence(target, curve, selection, baseline, region, coverage,
                                              coverage_reason or ("no source rows in verified extract"
                                                                  if not curve else None),
                                              masked=masked, transit_masks=transit_masks,
                                              replayed=verified.get((sid, eid)), targets=targets, union=union,
                                              bases=bases)
                    results = {
                        1: adapters[1](evidence) if 1 in adapters else
                        local.test1(evidence, angles, calibration=calibration),
                        2: adapters[2](evidence) if 2 in adapters else local.test2(evidence, angles),
                        3: (cfg.NOT_TESTABLE, OMITTED, {}),
                        5: (cfg.NOT_TESTABLE, omitted_af_reason(calibration), {"active": af_active}),
                    }
                    if coverage == "UNKNOWN":
                        results[4] = (cfg.NOT_TESTABLE, coverage_reason, {})
                        colour = (cfg.NOT_TESTABLE, coverage_reason, {})
                    else:
                        colour = color_test(evidence, local.xp_geometry(evidence, angles),
                                            calibration=calibration, masked=masked)
                    results[6] = tests.apply_g_coverage(colour, outside6)
                    marks = [{key: row.get(key) for key in (*MARK_KEYS, *MASK_KEYS)} for row in evidence.marked]
                    region_marks.extend({**{key: row[key] for key in MARK_KEYS}, "source_id": sid, "event_id": eid}
                                        for row in marks)
                    compact = EventEvidence(
                        evidence.summary,
                        tuple({k: r.get(k) for k in tier_evidence.TRANSIT_ROW_KEYS if k != "source_id"}
                              for r in evidence.lightcurve),
                        tuple(marks),
                        evidence.uncertain_mark_candidates,
                        evidence.other_event_marked_times,
                        evidence.other_event_windows,
                    )
                    pending.append((compact, results, marks, outside4, mag))
            write_rows(mw, "measurements", region_measurements)
            write_rows(kw, "marks", region_marks)
            measurement_count += len(region_measurements)
            mark_count += len(region_marks)

    index = ClusterIndex(marked, valid, positions, gaps=local.gaps, gap_unit=local.gap_unit, intervals=intervals)
    del marked, valid, positions, intervals
    test_count, linked_events, result_counts = 0, 0, defaultdict(Counter)
    cache = {}
    with (pq.ParquetWriter(out / "events.parquet", SCHEMAS["events"], compression="zstd") as ew,
          pq.ParquetWriter(out / "tests.parquet", SCHEMAS["tests"], compression="zstd") as tw):
        for lo in range(0, len(pending), 1024):
            summaries, outcomes = [], []
            for ev_stub, results, marks, outside4, mag in pending[lo:lo + 1024]:
                summary = ev_stub.summary
                sid, eid = summary["source_id"], summary["event_id"]
                if 4 not in results:
                    results[4] = cluster_event(index, sid, marks, cache)
                    if coverage_totals["UNKNOWN"] and results[4][0] == cfg.PASSED:
                        results[4] = (cfg.NOT_TESTABLE, "Test 4 reference photometry is incomplete.", results[4][2])
                results[4] = tests.apply_g_coverage(results[4], outside4)
                cal_status = cfg.PASSED if (pinned_coverage and outside4 is None) else cfg.NOT_CALIBRATED
                evaluate_event_evidence(
                    ev_stub, results, phot_g_mean_mag=mag, calibration_status=cal_status,
                    provenance_verified=summary["photometry_coverage"] != "UNKNOWN",
                    outside4=outside4, unknown_test4_ref=bool(coverage_totals["UNKNOWN"]),
                )
                linked = link_source_class(summary, reviewed, tiers_index=tiers_index,
                                           unlinked_reason=link_failures.get(sid))
                linked_events += linked["linked_source_class"] is not None
                summaries.append(dict(summary, **linked))
                for n, (result, reason, details) in sorted(results.items()):
                    if (not valid_test_result(n, result, calibration)
                            or not isinstance(reason, str) or not reason.strip()):
                        raise ValueError(f"invalid Test {n} decision for {(sid, eid)!r}")
                    outcomes.append(dict(source_id=sid, event_id=eid, test_number=n, test_name=tests.NAMES[n - 1],
                                         result=result, reason=reason, details_json=tests.as_json(details)))
                    result_counts[str(n)]["INACTIVE" if n == 5 and not af_active else result] += 1
            write_rows(ew, "events", summaries)
            write_rows(tw, "tests", outcomes)
            test_count += len(outcomes)

    manifest = dict(pin_manifest_sha256=snapshot.manifest_sha256, verified_objects=snapshot.used,
                    calibration_sha256=calibration_sha256, af_active=af_active, k1_active=calibration.k1 is not None,
                    time_scale=cfg.TIME_SCALE, ccd_min_n_obs=cfg.ccd_rule_provenance(), seed=seed, pilot_regions=pilot_regions,
                    shard_index=shard_index, shard_count=shard_count, emitted_regions=selected,
                    region_coverage=region_coverage, source_coverage=dict(coverage_totals),
                    comparison_sources=index.n_sources, comparison_scans=index.n_scans,
                    comparison_scope="reconstructed marks in the full staged snapshot",
                    events=len(pending), measurements=measurement_count, marks=mark_count, tests=test_count,
                    results=result_counts, adapters=sorted(adapters), reviewed_event_links=len(reviewed or ()),
                    reviewed_event_links_sha256=hashlib.sha256(json.dumps(
                        sorted((sid, eid, table) for (sid, eid), table in (reviewed or {}).items())).encode()).hexdigest(),
                    tiers_sha256sums_sha256=tiers_sums_sha, tiers_parquet_sha256=tiers_pq_sha,
                    event_link_counts=dict(total_events=len(pending), linked_events=linked_events,
                                           unlinked_events=len(pending) - linked_events),
                    scan_law_validation=local.validation, gap_origin=local.gap_origin, gap_unit=local.gap_unit,
                    event_provenance=counts, event_provenance_sha256=sha(out / provenance.TABLE),
                    code_sha=os.getenv("WORK_CODE_SHA"),
                    output_sha256={name: sha(out / f"{name}.parquet") for name in SCHEMAS})
    if reviewed is not None:
        manifest["review_inputs_sha256"] = review_hashes
    if replay_hashes is not None:
        manifest["replay_inputs_sha256"] = replay_hashes
    if recover_windows.PARQUET in snapshot.used:
        manifest["recovered_windows_sha256"] = {
            name: snapshot.used[key]["sha256"]
            for name, key in (("parquet", recover_windows.PARQUET), ("receipt", recover_windows.RECEIPT))}
    write_manifest(out / "manifest.json", manifest)
    return manifest


def omitted_af_reason(calibration):
    return OMITTED if calibration.k5 is not None else f"{tests.AF_INACTIVE} {OMITTED}"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True, help="Local parent of the staged v1_release tree")
    parser.add_argument("--pins", type=Path, required=True, help="Local bucket generation/SHA-256 manifest")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--replay-marks", type=Path, help="Merged marks.parquet beside its manifest.json")
    parser.add_argument("--calibration", type=Path, help="Local K1, K5 and K6 receipt JSON to install under ROOT.")
    parser.add_argument("--calibration-sha256", help="Expected SHA-256 of the receipt.")
    parser.add_argument("--old-tables", type=Path)
    parser.add_argument("--review-ledger", type=Path)
    parser.add_argument("--tiers", type=Path, help="Verified tiers/tiers.parquet beside tiers/SHA256SUMS")
    parser.add_argument("--shard-index", type=int, default=0)
    parser.add_argument("--shard-count", type=int, default=1)
    parser.add_argument("--pilot-regions", type=int)
    parser.add_argument("--seed", type=int, default=cfg.REVIEW_SEED)
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.out)
    if (args.calibration is None) != (args.calibration_sha256 is None):
        parser.error("--calibration and --calibration-sha256 must be supplied together")
    if args.calibration is not None:
        tests.install_calibration(args.root, args.calibration.read_bytes(), args.calibration_sha256)
    manifest = build(args.root, args.pins, args.out, old_tables=args.old_tables, ledger=args.review_ledger,
                     shard_index=args.shard_index, shard_count=args.shard_count,
                     pilot_regions=args.pilot_regions, seed=args.seed, replay_path=args.replay_marks,
                     tiers_path=args.tiers)
    print(json.dumps({key: manifest[key] for key in ("events", "measurements", "marks", "tests",
                                                    "comparison_sources", "comparison_scans")}, sort_keys=True))
