"""Inactive paired control calculations. No draw, selection, CLI, writer or release gate.

Rule 28, chosen after seeing DR4 data. K16REG (a), 2026-12-13,
research/owner_answer_20261213a_h6arch_k16reg.txt, item 2, "beschreibende Farbregel",
SHA-256 bab0d7a9508fdc5dd779e889df0cf4293fdfc6a658001f9e328aacfd321149d8.
SCWAHL (a), owner_answer_20261212i_scwahl.txt, "mit denselben Daten vergleichen".
Only target counts omit the recurrence requirement. Both arms apply their
rule with the same per-bin receipt. Historical targets can therefore differ
from controls.tier_a_scan_recurrence_counts, which omits that receipt.
Observed controls retain the mismatch and hypothetical dip conventions.
"""

from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq

from . import calibration_receipt as cr, config as cfg, controls, scoring_pair, tiers
from .candidates import parquet_rows


POLICIES = scoring_pair.POLICIES


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _sample(root, expected_sha256):
    path = tiers._check_regular_file(root / "sample.parquet", "control sample")
    _check(cr.file_sha256(path) == expected_sha256, "control sample digest mismatch")
    rows = parquet_rows(path, controls.SAMPLE_SCHEMA)
    _check(len(rows) == controls.SIZE, "incomplete control cohort")
    _check(all(row["draw_index"] == i for i, row in enumerate(rows, 1)), "control draw order mismatch")
    return _index(rows, "control draw")


def _index(rows, label):
    indexed = {}
    for row in rows:
        sid = row.get("source_id")
        _check(tiers._is_int64_id(sid) and sid not in indexed, f"invalid or duplicate {label} source")
        indexed[sid] = row
    return indexed


def _magnitudes(root):
    path = tiers._check_regular_file(root / "esa/source.parquet", "ESA source magnitudes")
    rows = pq.read_table(path, columns=["source_id", "phot_g_mean_mag"]).to_pylist()
    return {sid: tiers._finite_real(row["phot_g_mean_mag"], "phot_g_mean_mag")
            for sid, row in _index(rows, "ESA magnitude").items()}


def _check_producer(summary, rec):
    _check(summary.get("per_bin_sha256") == rec.per_bin_sha256
           and summary.get("calibration_sha256") == rec.base_calibration_sha256,
           "control producer differs from admission")


def _read(root, receipt, ids, comparison_data):
    rec = cr._colour_receipt(receipt)
    path = tiers._check_regular_file(root / "tests/summary.json", "producer summary")
    summary, pin = tiers._parse_json_obj(path.read_bytes(), "producer summary")
    _check_producer(summary, rec)
    # This reader invokes check_colour_producer on the same receipt and root,
    # including both stage digests, Parquet metadata and comparison data.
    tests, _ = cr.colour_artefact_rows(root, sorted(ids), receipt=rec, calibration_data=comparison_data)
    source_path = tiers._check_regular_file(root / "events/sources.parquet", "events")
    events = _index(pq.read_table(source_path).to_pylist(), "event")
    _check(events.keys() == ids, "event coverage differs from roster")
    transits = tiers._cli_read_bulk_lightcurves(root, ids)
    scans = tiers._cli_read_scan_outcomes(root, ids)
    mags = _magnitudes(root)
    _check(cr.file_sha256(path) == pin, "producer summary changed")
    source_pin, _ = cr.validate_digest_entry(summary["input_digests"]["esa_source"], "esa_source")
    _check(source_pin and cr.file_sha256(root / "esa/source.parquet") == source_pin, "unbound magnitudes")
    binding = dict(producer_summary_sha256=pin, tests_sha256=summary["output_digests"]["tests_sha256"],
                   esa_source_sha256=source_pin, calibration_sha256=rec.base_calibration_sha256,
                   per_bin_sha256=rec.per_bin_sha256, approval_source_sha256=rec.owner_approval_source_sha256,
                   k1_state=rec.k1_state, k5_active=rec.calibration.k5 is not None,
                   pooled_failed_tests=sorted(rec.pooled_failed_tests))
    inputs = {sid: dict(event=events[sid], transits=transits[sid], scans=scans[sid],
                        tests={i: tests[sid, i] for i in scoring_pair.TESTS},
                        magnitude=mags.get(sid), receipt=rec) for sid in ids}
    return inputs, binding


def _control_mismatches(sample, candidate, event, mag):
    _check(sample["source_id"] == candidate["source_id"], "control sample identity mismatch")
    _check(candidate.get("event_sign") == "dip" and candidate.get("sign_source") == "control_assumption",
           "unexpected control sign")
    _check(tiers._finite_real(sample["phot_g_mean_mag"], "sample G") == mag, "sample magnitude mismatch")
    mismatches = []
    if sample["target_recurrence"] is not None and sample["target_recurrence"] != event["recurrence"]:
        mismatches.append("realised recurrence differs from target")
    if sample["target_distinct_scans"] is not None and sample["target_distinct_scans"] != event["n_distinct_scans"]:
        mismatches.append("realised scan count differs from target")
    return mismatches


def _paired(*, candidate, event, tests, transits, scans, magnitude, receipt, sample=None):
    """Only callers below supply sample=None (candidate target) or a pinned control row."""
    rec = cr._colour_receipt(receipt)
    scoring_pair._check_inputs(candidate, event, tests, transits, scans, calibration=rec.calibration)
    mag = tiers._finite_real(magnitude, "phot_g_mean_mag")
    n, depth, recurrence = event["n_distinct_scans"], event["g_event_depth"], event["recurrence"]
    if sample is None:
        raw = tiers._cli_candidate_sign_inputs(candidate)
    else:
        mismatches = _control_mismatches(sample, candidate, event, mag)
        raw = tiers.RawSignInputs(detector_sign="dip", detector_sign_source="all57k_detector", event_resolved=True)
    prior = tiers.PreAmendmentInputs(
        tiers.resolve_event_sign(raw).head_event_sign, n, depth, recurrence,
        {i: dict(result=tests[i]["pre_f5_result"], reason=tests[i]["pre_f5_reason"]) for i in cfg.TIER_A_TESTS},
    )
    row = dict(source_id=candidate["source_id"], phot_g_mean_mag=mag, per_bin_sha256=rec.per_bin_sha256,
               g_reason="Missing or non-finite source G" if mag is None else None,
               n_distinct_scans=n, recurrence=recurrence, original_tests=tests)
    for policy in POLICIES:
        ev, sign = scoring_pair._episode(policy, candidate["source_id"], raw, event, tests,
                                         transits, scans, mag, rec)
        common = dict(episode_evidence=ev, pre_inputs=prior, receipt=rec, phot_g_mean_mag=mag)
        arm = dict(evidence_status=ev.status if ev else None, vetoes=ev.vetoes if ev else ())
        if sample is None:
            arm["decision"] = tiers.classify_with_receipt(
                sign, n, tests, g_event_depth=depth, recurrence=recurrence, policy=policy, **common)
            arm["quota"] = tiers.tier_a_gates(
                tiers.TierAGateInputs(sign, n, tests, **common), ignore_recurrence=True, policy=policy)
        else:
            decision = tiers.classify_counterfactual(
                n, tests, g_event_depth=depth, recurrence=recurrence, policy=policy, **common)
            arm.update(decision=None if mismatches else decision,
                       hypothetical_class=None if mismatches else decision.candidate_class,
                       hypothetical_class_reason="; ".join(mismatches) if mismatches else decision.class_reason)
        row[policy] = arm
    return row


def _counts(rows):
    counts = {p: Counter() for p in POLICIES}
    for row in rows:
        recurrence = row["recurrence"]
        key = recurrence if recurrence in controls.RECURRENCES else controls.UNAVAILABLE_RECURRENCE
        for policy in POLICIES:
            if row[policy]["quota"].eligible:
                counts[policy][row["n_distinct_scans"], key] += 1
    return counts


def _roster(root):
    tiers.verify_pre_amendment_integrity()
    return _index(controls.read_candidate_rows(root), "candidate")


def compare_control_quotas(data, *, receipt, runlist):
    """Return two candidate target distributions, including any empty one. Never draw."""
    root = Path(data)
    candidates = _roster(root)
    ids = scoring_pair._roster(runlist, candidates)
    inputs, binding = _read(root, receipt, ids, None)
    rows = [_paired(candidate=candidates[sid], **inputs[sid]) for sid in sorted(ids)]
    return dict(binding=dict(binding, run_list_sha256=runlist.sha256), rows=rows, counts=_counts(rows))


def compare_control_cohort(data, kind, *, receipt, sample_sha256):
    """Compare one complete, fixed sample on the same admission used for the targets.

    The caller must supply the independently frozen sample digest. Decisions are
    diagnostics only. Use hypothetical_class for matched control counts, never
    a withheld decision. No writer, sample replacement or rate calculation here.
    """
    _check(kind in controls.KINDS, "unknown control cohort")
    root = Path(data) / "controls" / kind
    selected = _sample(root, sample_sha256)
    candidates = _roster(root)
    _check(selected.keys() == candidates.keys(), "control sample and candidate coverage differ")
    windows = {"control_positive"} if kind == "positive" else {"control_negative", "control_scan_matched"}
    _check(all(c["event_window_source"] in windows for c in candidates.values()), "wrong control cohort")
    inputs, binding = _read(root, receipt, set(selected), Path(data))
    rows = [_paired(sample=sample, candidate=candidates[sid], **inputs[sid]) for sid, sample in selected.items()]
    return dict(binding=dict(binding, kind=kind, sample_sha256=sample_sha256), rows=rows)
