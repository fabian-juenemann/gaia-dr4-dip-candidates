"""K3FEN (a). Fix the common observation windows before scoring either cohort.

Chosen after seeing DR4 data. owner_answer_20261213zb_k3fen.txt, line 8.
A conditional comparison has no own rate when its raw target differs or is empty.
"""
from collections import Counter
from dataclasses import asdict
from pathlib import Path

from . import artefact_tests, calibration_receipt as cr, controls as c
from . import scoring_checkpoint as save, scoring_frozen as frozen, scoring_individual as third
from . import scoring_handoff as hand, scoring_pair as pair, tiers
from .scoring_pair import _check, _digest


_FILES = ("sample.parquet", c.control_window_path(Path()).as_posix(), "esa/phot.parquet", "esa/source.parquet")


def _hashes(data):
    return {k: {f: cr.file_sha256(tiers._check_regular_file(data / "controls" / k / f, f)) for f in _FILES}
            for k in c.KINDS}


def _write(path, item):
    raw = save._encode(item)
    save._write(path, (raw,))
    save._sync(path.parent)
    _check(save._regular(path).read_bytes() == raw, "different control receipt")
    return cr.file_sha256(path)


def _windows(kind, placement, design):
    sample, candidates, measured = placement
    ids = [r["source_id"] for r in sample]
    _check(len(set(ids)) == len(sample) == c.SIZE and ids == [r["source_id"] for r in candidates],
           "wrong control order")
    if kind == "positive":
        _check(not measured and all(c.valid_ephemeris(r) for r in sample)
               and all(r["event_window_source"] == "control_positive" for r in candidates),
               "positive ephemeris changed")
    else:
        _check(kind == "negative" and measured and measured["n_candidate_recurrence_unavailable"] == 0,
               "unusable control design")
        assigned = Counter()
        for source, row in zip(sample, candidates, strict=True):
            _check(row["event_window_source"] == "control_scan_matched", "changed window rule")
            n, r = source.get("target_distinct_scans"), source.get("target_recurrence")
            if row.get("window_reason"):
                _check(n is None and r is None and not row.get("listed_transit_ids"), "unplaced but assigned")
            else:
                tids = row["listed_transit_ids"]
                _check(type(n) is int and n >= 2 and r in c.RECURRENCES and len(set(tids)) == len(tids)
                       and tids and all(tiers._is_int64_id(tid) and tid > 0 for tid in tids)
                       and len(tids) == row["original_marked"] == source["original_marked"]
                       and row["t_end"] >= row["t_start"], "invalid fixed window")
                assigned[n, r] += 1
        def cells(which):
            return {(int(n), r): v for n, items in measured[which].items() for r, v in items.items()}
        requested = cells("requested_scan_recurrence_counts")
        deficits = cells("scan_recurrence_shortfalls")
        _check(third._slots(cells("candidate_scan_recurrence_counts")) == design["raw"]["individual"]
               and third._slots(requested) == design["requested"] and assigned == cells("placed_scan_recurrence_counts")
               and set(deficits) == set(requested) and set(assigned) <= set(requested)
               and all(deficits[k] == requested[k] - assigned[k] >= 0 for k in requested)
               and assigned.total() + sum(deficits.values()) == c.SIZE, "control window accounting disagrees")
    return dict(sample=_digest(sample), windows=_digest(candidates), counts=measured)


def _readback(root, placement):
    # Compare exactly what controls._control_steps staged before any test.
    # SAMPLE_SCHEMA carries the positive ephemeris and CANDIDATE_SCHEMA the
    # list of negative transit IDs. Extra draw fields are deliberately absent.
    for path, schema, rows in ((root / "sample.parquet", c.SAMPLE_SCHEMA, placement[0]),
                               (c.control_window_path(root), c.CANDIDATE_SCHEMA, placement[1])):
        expected = c.pa.Table.from_pylist(rows, schema=schema)
        actual = c.pq.ParquetFile(tiers._check_regular_file(path, path.name)).read()
        _check(actual.equals(expected), "control placement differs on disk")


def _negative_marks(root, candidates):
    # controls.scan_matched_windows uses the same valid G input as events.mark.
    # Missing placements have no listed transits and contribute no marks.
    expected = Counter((r["source_id"], tid) for r in candidates for tid in (r.get("listed_transit_ids") or ()))
    measured = c.parquet_rows(root / "events" / "marked.parquet", c.events.OUTPUTS["marked"],
                              columns=["source_id", "transit_id"])
    _check(Counter((r["source_id"], r["transit_id"]) for r in measured) == expected,
           "control marks differ from the frozen windows")


def _reportable(kind, entries, candidates):
    indexed = {}
    for entry, candidate in zip(entries, candidates, strict=True):
        sid = candidate["source_id"]
        old, new = entry["pair"], entry["individual"]
        _check(sid == old["source_id"] == new["source_id"] and sid not in indexed
               and old["recurrence"] == new["recurrence"]
               and old["n_distinct_scans"] == new["n_distinct_scans"]
               and set(old["original_tests"]) == set(pair.TESTS), "mixed control comparisons")
        for arm in [old[p] for p in pair.POLICIES] + [new]:
            if arm["decision"] is not None and arm is not new:
                arm["decision"] = asdict(arm["decision"])
            if candidate.get("window_reason"):
                _check(kind == "negative", "unplaced positive")
                arm.update(decision=None, hypothetical_class=None, hypothetical_class_reason=candidate["window_reason"])
            value = arm["hypothetical_class"]
            if value is None:
                _check(arm["decision"] is None and arm["hypothetical_class_reason"], "unexplained missing decision")
            else:
                tiers.validate_class(value)
                _check(arm["decision"]["counterfactual"] is True and arm["decision"]["candidate_class"] == value
                       and arm["decision"]["class_reason"] == arm["hypothetical_class_reason"],
                       "inconsistent control decision")
        indexed[sid] = entry
    return indexed


class _Frozen:
    def __init__(self, data, design, comparison, receipt, per_bin, run_class, prepared, evidence, work):
        self.data, self.design, self.comparison = data, design, comparison
        self.receipt, self.per_bin, self.run_class = receipt, per_bin, run_class
        self.prepared, self.evidence, self.work = prepared, evidence, work
        self.placed, self.reviewed = {}, {}
        self.pin, self.archive, self.started = None, None, set()

    def take(self, kind):
        _check(self.pin is None and kind in self.prepared, "control cohort already placed")
        return self.prepared.pop(kind)

    def verify(self):
        _check(self.pin and cr.file_sha256(save._regular(self.work / "placements")) == self.pin
               and _hashes(self.data) == self.hashes
               and self.locked == {k: _windows(k, self.placed[k], self.design) for k in c.KINDS},
               "frozen placements changed")

    def seal(self, archive):
        _check(not self.prepared and self.pin is None and set(self.placed) == set(c.KINDS),
               "incomplete control placements")
        self.hashes = _hashes(self.data)
        for k in c.KINDS:
            _readback(self.data / "controls" / k, self.placed[k])
        self.locked = {k: _windows(k, self.placed[k], self.design) for k in c.KINDS}
        item = dict(digests=self.hashes, windows=self.locked, policy=self.design, draw=self.evidence,
                    claim_sha256=self.claim)
        self.pin = _write(self.work / "placements", item)
        self.verify()
        paths = {f"{k}/{p}": self.data / "controls" / k / p for k in c.KINDS for p in _FILES}
        paths["placements"] = self.work / "placements"
        archive("windows", paths)
        self.verify()
        self.archive = archive

    def evaluate(self, kind, g7_record_path):
        self.verify()
        _check(callable(self.archive) and kind not in self.started and kind in self.placed,
               "unsealed or already started cohort")
        self.started.add(kind)
        root = self.data / "controls" / kind
        if kind == "negative":
            _negative_marks(root, self.placed[kind][1])
        artefact_tests.run(root, comparison_data=self.data, per_bin=self.per_bin, comparison_receipt=self.receipt,
                run_class=self.run_class, g7_record_path=g7_record_path)
        pins = {k: values["sample.parquet"] for k, values in self.hashes.items()}
        result = third._score_cohort(self.data, kind, self.receipt, pins, self.comparison,
                                     self.design["comparison_sha256"], run_class=self.run_class,
                                     g7_record_path=g7_record_path)
        indexed = _reportable(kind, result["rows"], self.placed[kind][1])
        self.verify()
        result["placements_sha256"] = self.pin
        pin = _write(self.work / kind, result)
        self.archive("scored-" + kind, {kind: self.work / kind, "placements": self.work / "placements"})
        _check(cr.file_sha256(save._regular(self.work / kind)) == pin, "changed cohort")
        self.verify()
        self.reviewed[kind] = pin
        return indexed

    def describe(self, kind, rows):
        _check(len(rows) == c.SIZE and kind in self.reviewed, "missing control rows")
        counts = Counter(r["hypothetical_class"] for r in rows)
        return dict(active_policy="individual", selected_after_dr4=True,
                    candidate_targets=self.design["raw"], target_reference=self.design["reference"],
                    placements_sha256=self.pin, comparison_sha256=self.reviewed[kind],
                    n_without_class=counts[None], n_with_class=len(rows)-counts[None])


def run(data, client, prefix, bulk_bytes, kernel, workers, *, scan_law_bytes, g7_record_path,
        result, design, receipt, per_bin, run_class, work, archive, replay=None, claim=None):
    """Call only after an admitted immutable candidate projection and preselection."""
    candidate_ids, matching = c.roster_inputs(data)
    comp = result[0]
    _check(set(candidate_ids) == {r["source_id"] for r in comp["individual"]["rows"]}
           and _digest(comp["binding"]) == comp["comparison_sha256"] == design["comparison_sha256"]
           and _digest(comp["individual"]["rows"]) == comp["binding"]["individual_sha256"],
           "wrong comparison for controls")
    counts = dict(comp["pair"]["quota_counts"], individual=comp["individual"]["quota_counts"])
    policy = hand._design(counts)
    _check(all(design[k] == v for k, v in policy.items()), "changed target selection")
    path = data / "controls"
    path.mkdir(mode=0o700)
    work.mkdir(mode=0o700)
    hand._private(work)
    prepared, evidence = frozen.verify_draw(frozen.read_fixed(), candidate_ids, matching)
    session = _Frozen(data, design, comp, receipt, per_bin, run_class, prepared, evidence, work)
    _check(callable(archive) and ((run_class == "PROBE" and replay is None and claim is None)
           or (run_class == "RELEASE" and replay is not None and cr._is_hex64(claim))),
           "missing single-use scope")
    session.claim = claim
    if replay is not None:
        from .h6_private import Replay
        _check(type(replay) is Replay and run_class == "RELEASE", "invalid private source")
        session.replay = replay
    steps = {}
    snapshot = data / "moving"
    with c.fetch_routed.private_workspace(data, prefix="control-snapshot-") as directory:
        if not all((snapshot / name).is_file() for name in ("MPCORB.DAT.gz", "mpcorb.json")):
            snapshot = Path(directory)
        for k in c.KINDS:
            with c.acquisition_step(f"controls/{k}"):
                steps[k] = c._control_steps(data, k, candidate_ids, matching, (), client, prefix,
                    bulk_bytes, kernel, workers, scan_law_bytes=scan_law_bytes,
                    scan_recurrence_distribution=counts["individual"], snapshot_folder=snapshot,
                    g7_record_path=g7_record_path, frozen=session)
                session.placed[k] = next(steps[k])
        session.seal(archive)
        print("K3FEN sealed", session.pin, flush=True)
        status = 0
        for k in c.KINDS:
            with c.acquisition_step(f"controls/{k}"):
                status = max(status, c._finish(steps[k]))
            print("K3FEN evaluated", k, session.reviewed[k], flush=True)
    session.verify()
    neg = path / "negative" / "summary.json"
    summary = tiers._parse_json_obj(neg.read_bytes(), "negative summary")[0]
    _check(c.read_scan_recurrence_counts(summary) == counts["individual"]
           and summary["placements_sha256"] == session.pin, "control target readback differs")
    output = dict(placements_sha256=session.pin, comparison_files_sha256=session.reviewed,
                  comparison_sha256=design["comparison_sha256"], status=status)
    if replay is not None:
        output["offline_control_proof"] = replay.result()
    _write(work / "complete", output)
    archive("outcomes", {p: work / p for p in [*c.KINDS, "complete"]})
    return status
