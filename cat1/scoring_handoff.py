"""Transfer the individual projection once, before placing control windows.

Selected after seeing DR4 data. K3FEN (a), 2026-12-13, source
research/owner_answer_20261213zb_k3fen.txt, line 8. The only target which
can determine negative windows is the individual one. No control decision
or drawing takes place here. A comparison or a file cannot authorize use.
"""
from collections import Counter, defaultdict
from dataclasses import fields
import hashlib
import math
import os
from pathlib import Path
import stat

import pyarrow.parquet as pq

from . import ai_items, calibration_receipt as cr, controls, scoring_checkpoint as save
from . import scoring_individual as third, scoring_join as join, scoring_pair as pair, tiers
from .scoring_pair import _check, _digest


def _design(counts):
    # K3FEN. Compare the joint raw cells, never rounded quotas or marginals.
    _check(set(counts) == set(third.POLICIES), "missing raw target")
    raw = third._controls(counts)["targets"]
    final = counts["individual"]
    _check(final and all(r in controls.RECURRENCES for _, r in final), "no usable individual target")
    return dict(raw=raw, selected="individual", selected_after_dr4=True,
                reference={p: "same" if raw[p] == raw["individual"] else "different" if raw[p] else "empty"
                           for p in raw},
                requested=third._slots(controls.negative_pool_quotas(final, controls.SIZE)))


def _class_consistency(row, projected):
    gate, decision = row["quota"], row["decision"]
    _check(row["policy"] == "individual" and set(decision) == {f.name for f in fields(tiers.TierDecision)}
           and decision["counterfactual"] is False and set(gate) == {f.name for f in fields(tiers.TierAGateDecision)}
           and type(gate["eligible"]) is bool, "missing individual decision")
    for key in pair.STAGES:
        tiers.validate_class(decision[key])
    for key in (*pair.STAGES, "class_reason", "ceiling_reason", "ceiling_clamped", "blocked_by_d12_interim"):
        _check(projected[key] == decision[key], "different projected tier or reason")
    if gate["eligible"]:
        _check(gate["tier_a_class"] in pair.cfg.TIER_A_CLASSES and not gate["reasons"]
               and gate["blocked_by_d12_interim"] is False and row["recurrence"] in controls.RECURRENCES,
               "unusable eligible row")
    else:
        _check(gate["tier_a_class"] is None and gate["reasons"], "missing reason for quota exclusion")
    # F2. tiers.py:_pre_amendment_result uses the structural recurrence.
    # tier_evidence.py:1046-1070 separately checks recovery for a real class.
    final = decision["candidate_class"] in pair.cfg.TIER_A_CLASSES
    repeated = gate["eligible"] and row["recurrence"] == pair.cfg.TIER_A_RECURRENCE
    if not repeated:
        _check(not final, "individual eligibility and final class disagree")
        return False
    status, reasons, vetoes = row["evidence_status"], row["evidence_reasons"], row["vetoes"]
    scans, eps = projected["n_clean_scans"], projected["n_clean_episodes"]
    _check(type(scans) is int and type(eps) is int and 2 <= scans <= row["n_distinct_scans"]
           and 1 <= eps <= scans and projected["evidence_status"] == status
           and reasons and projected["evidence_reasons"] == "; ".join(reasons)
           and projected["clean_recurrence"] == (pair.cfg.TIER_A_RECURRENCE if eps >= 2 else "ONE_EPISODE")
           and decision["c_pre"] in pair.cfg.TIER_A_CLASSES and decision["blocked_by_d12_interim"] is False,
           "individual evidence and projection disagree")
    if final:
        _check(status == pair.cfg.PASSED and not vetoes and eps >= 2
               and decision["candidate_class"] == gate["tier_a_class"],
               "individual eligibility and final class disagree")
        return True
    # The only strict/relaxed differences are in decide() and no_rec_vetoes
    # in tier_evidence. Require the exact strict gate result at source too.
    failed = status == pair.cfg.FAILED and not vetoes and eps == 1 and reasons in (
        ("single episode: fewer than 2 separated episodes",),
        ("clean_recurrence='ONE_EPISODE' insufficient",))
    allowed = {"veto:unresolved_gap_candidate", "veto:unresolved_baseline_g_mag"}
    unresolved = (status == pair.cfg.NOT_TESTABLE and vetoes == reasons and set(vetoes) <= allowed
                  and (eps == 1 or "veto:unresolved_baseline_g_mag" not in vetoes))
    _check((failed or unresolved) and decision["c_new"] == decision["candidate_class"] == "TIER_B"
           and decision["ceiling_clamped"] is False and decision["c_new_reason"] == decision["class_reason"]
           and all(reason in decision["class_reason"].split("; ") for reason in reasons),
           "individual eligibility and final class disagree")
    return False


def _scan_count(rows):
    # ai_items.scans needs just marks, validity, time and a unique index.
    # No review packets, blind labels or model calls.
    _check(len({r["transit_id"] for r in rows}) == len(rows), "duplicate transit")
    inputs = [dict(transit_index=i, marked=r["marked"], valid_g=r["valid"], time_tcb=r["g_time"])
              for i, r in enumerate(rows)]
    return len(set(ai_items.scans(inputs).values()))


def _scan_counts(data, targets):
    wanted = defaultdict(list)
    path = tiers._check_regular_file(data / "events/lightcurve.parquet", "lightcurve")
    with pq.ParquetFile(path) as pf:
        for batch in pf.iter_batches(columns=["source_id", "transit_id", "marked", "valid", "g_time"]):
            for r in batch.to_pylist():
                if r["source_id"] in targets:
                    _check(tiers._is_int64_id(r["source_id"]), "invalid source key")
                    wanted[r["source_id"]].append(r)
    _check(set(wanted) == set(targets), "missing repeated-target light curve")
    counts = {sid: _scan_count(rows) for sid, rows in wanted.items()}
    _check(counts == targets, "different repeated-target scan counts")
    return Counter(counts.values())


def preselection(data, result, *, receipt, roster, expected_code_sha256, expected_producer_sha256,
                 expected_comparison_sha256):
    """Raise before any fixed control is used on changed or ambiguous evidence."""
    save._validate(result, expected_code_sha256=expected_code_sha256, roster=roster,
                   expected_producer_sha256=expected_producer_sha256,
                   expected_comparison_sha256=expected_comparison_sha256)
    comp, projections, trace = result
    old, new = comp["pair"], comp["individual"]
    counts = dict(old["quota_counts"], individual=new["quota_counts"])
    policy = _design(counts)
    targets, accepted, demoted = {}, Counter(), Counter()
    for a, b, projected, gate in zip(old["rows"], new["rows"], projections, trace, strict=True):
        tier = projected["tier"]
        _check(tier["n_distinct_scans"] == b["n_distinct_scans"] and a["g_bin"] == b["g_bin"]
               and a["source_id"] == gate["source_id"] == b["source_id"] == tier["source_id"]
               and cr._is_hex64(projected["proof_sha256"]), "different individual evidence")
        final = _class_consistency(b, tier)
        if b["quota"]["eligible"] and b["recurrence"] == pair.cfg.TIER_A_RECURRENCE:
            targets[b["source_id"]] = scans = b["n_distinct_scans"]
            (accepted if final else demoted)[scans] += 1
    observed = _scan_counts(data, targets)
    _check(observed == accepted + demoted and dict(observed) == {
        n: v for (n, r), v in counts["individual"].items() if r == pair.cfg.TIER_A_RECURRENCE
    }, "raw repeated marginal mismatch")
    producer = cr.check_colour_producer(data, receipt)
    expected = pair._binding(producer, receipt, join.tables_code_sha256())
    _check(_digest(producer) == expected_producer_sha256
           and old["binding"] == dict(expected, inputs_sha256=comp["binding"]["input_sha256"]),
           "candidate inputs changed before control placement")
    return dict(policy, tier_a_by_scan=dict(accepted), raw_repeated_by_scan=dict(observed),
                demoted_by_scan=dict(demoted), comparison_sha256=expected_comparison_sha256,
                measured_sources=len(roster), input_sha256=comp["binding"]["input_sha256"])


def _private(path):
    info = path.lstat()
    _check(path.resolve(strict=True) == path and stat.S_ISDIR(info.st_mode)
           and info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o700, "private directory required")


def checkpoint(directory, result):
    """Consume only in the trusted producer. Keep this digest outside the checkpoint."""
    directory = Path(directory)
    _check(directory.parent.resolve(strict=True) == directory.parent, "indirect checkpoint path")
    # technical: owner-only directory, no reuse of any prior checkpoint.
    directory.mkdir(mode=0o700)
    _private(directory)
    save._sync(directory.parent)
    wire = directory / "projection"
    save._write(wire, save._records(result))
    save._sync(directory)
    h = hashlib.sha256()
    for chunk in save._records(result):
        h.update(chunk)
    pin = h.hexdigest()
    _check(cr.file_sha256(save._regular(wire)) == pin, "projection write differs")
    save._write(directory / "complete", (pin.encode("ascii"),))
    save._sync(directory)
    return pin


def read_projection(directory, expected_sha256):
    """Re-open only by an outside pin. Call preselection before any use."""
    directory = Path(directory)
    _check(cr._is_hex64(expected_sha256), "missing projection pin")
    wire = directory / "projection"
    for first in (True, False):
        _private(directory)
        _check({p.name for p in directory.iterdir()} == {"projection", "complete"}
               and save._regular(directory / "complete").read_bytes() == expected_sha256.encode("ascii")
               and cr.file_sha256(save._regular(wire)) == expected_sha256, "incomplete projection")
        if first:
            restored = save._read_projection(wire)
    h = hashlib.sha256()
    for chunk in save._records(restored):
        h.update(chunk)
    _check(h.hexdigest() == expected_sha256, "inconsistent roundtrip")
    return restored


def _sequence(rows):
    # Fixed-width row hashes bound in order. Never materialise the entire table as JSON.
    digest = hashlib.sha256()
    for row in rows:
        digest.update(bytes.fromhex(_digest(row)))
    return digest.hexdigest()


def _summary(rows, rec, run_class, runlist_sha, fixed_ids):
    # Rule 28: tiers.build_tiers_from_data:1868-1871,1911-1930,1952-1983.
    # Exact reporting order and labels. The already decided class is never recomputed.
    def block(stage, subset):
        counts = dict.fromkeys(pair.cfg.CLASSES, 0)
        for r in subset:
            counts[r["candidate_class"]] += 1
        return dict(stage=stage, denominator=len(subset), source_file="tiers/tiers.parquet", counts=counts)

    names = ("F4_sign_rule", "F1_clean_scans", "F2_clean_separator", "F3_episode_5sigma",
             "D12_pooled_failure", "other")
    marginal = Counter(dict.fromkeys(names, 0))
    sequential = marginal.copy()
    for r in rows:
        if r["c_pre"] not in pair.cfg.TIER_A_CLASSES or r["candidate_class"] in pair.cfg.TIER_A_CLASSES:
            continue
        ev = r["n_clean_scans"] is not None
        sig = r["min_episode_significance"]
        hits = (r["event_sign"] != "dip" or r["measured_sign"] != "dip" or r["tier_a_sign_disagreement"],
                ev and r["n_clean_scans"] < 2,
                ev and (r["n_clean_episodes"] < 2 or r["clean_recurrence"] != pair.cfg.TIER_A_RECURRENCE),
                ev and (sig is None or not math.isfinite(sig) or pair.tier_evidence._below_f3_floor((sig,))),
                r["blocked_by_d12_interim"])
        removed = [name for name, hit in zip(names[:-1], hits, strict=True) if hit] or ["other"]
        marginal.update(removed)
        sequential[removed[0]] += 1
    pre = Counter(r["c_pre"] for r in rows)
    post = Counter(r["candidate_class"] for r in rows)
    complete, partial = "TIER_A_COMPLETE", "TIER_A_PARTIAL"
    total = len(rows)
    fixed = [r for r in rows if r["source_id"] in fixed_ids]
    rules = dict(stage="tiers (amendment F1-F4 / D12)", denominator=total, source_file="tiers/tiers.parquet",
                 pre_amendment_tier_a_denominator=pre[complete] + pre[partial],
                 pre_amendment_tier_a_complete=pre[complete], pre_amendment_tier_a_partial=pre[partial],
                 pre_amendment_tier_a_total=pre[complete] + pre[partial],
                 post_amendment_tier_a_complete=post[complete], post_amendment_tier_a_partial=post[partial],
                 post_amendment_tier_a_total=post[complete] + post[partial],
                 ceiling_clamped_count=sum(r["ceiling_clamped"] for r in rows),
                 blocked_by_d12_interim_count=sum(r["blocked_by_d12_interim"] for r in rows),
                 removed_from_tier_a_by_rule=dict(marginal), sequential_removals_from_tier_a=dict(sequential))
    return dict(stage="tiers", denominator=total, source_file="tiers/tiers.parquet",
                active_policy="individual", selected_after_dr4=True,
                c_pre_policy="individual before F1-F4", test1b=rec.k1_state, test6="descriptive",
                n_sources=total, n_fixed=len(fixed), n_non_fixed=total-len(fixed),
                run_class=run_class, run_list_sha256=runlist_sha, calibration_sha256=rec.base_calibration_sha256,
                admitted_receipt_sha256=rec.receipt_sha256, receipt_less_probe=False, rehearsal_only=False,
                rehearsal_seed=None, class_counts=block("tiers", rows), class_counts_fixed=block("tiers (in_fixed)", fixed),
                class_counts_non_fixed=block("tiers (non_fixed)", [r for r in rows if r["source_id"] not in fixed_ids]),
                per_rule_counts=rules)


def _coverage(rows, members, roster):
    # GOAL4LIST (a), AGENTS.md, Mission: "via the fixed roster".
    # cat1/tables.py:1497-1538 reads every verified row before Table 01 selection.
    tiers.verify_in_fixed_roster(rows, roster.candidates, release_source_ids=members, expect_full_runlist=True)
    all_ids = set(members)
    fixed = set(roster.candidates)
    _check(set(roster.strata) == all_ids == {r["source_id"] for r in rows}, "incomplete run list")
    for r in rows:
        # old_table is checked in scoring_join._read_candidates, not a tiers column.
        _check(all(r[k] == members[r["source_id"]][k] for k in pair.dza_runlist.FLAGS), "tier origin changed")
    v21 = {sid for sid, row in members.items() if row["in_v21"]}
    delta = {sid for sid, row in members.items() if row["in_v1_delta"]}
    _check(not (v21 & delta) and fixed | v21 | delta == all_ids, "inconsistent detector membership")
    return dict(stage="run_list_tier_coverage", denominator=len(all_ids), source_file="tiers/tiers.parquet",
                run_list_sha256=roster.sha256, processed=len(rows), unprocessed=len(all_ids)-len(rows),
                fixed=len(fixed), fixed_without_detector_hit=len(fixed - v21 - delta),
                fixed_in_v21=len(fixed & v21), fixed_in_v1_delta=len(fixed & delta),
                non_fixed_in_v21=len(v21 - fixed), non_fixed_in_v1_delta=len(delta - fixed),
                policy="Every run-list member is processed once, including fixed sources without detector hits.",
                excluded_campaign_sources=None,
                exclusion_reason="The run list alone cannot count campaign sources outside its membership.")



def forward(data, result, *, receipt, run_class, runlist, expected_comparison_sha256):
    """Only the previously measured individual tier is active. No reclassification."""
    comp, projections, trace = result
    binding = comp["pair"]["binding"]
    _check(_digest(comp["binding"]) == comp["comparison_sha256"] == expected_comparison_sha256
           and _digest(projections) == comp["binding"]["tiers_sha256"]
           and _digest(binding) == comp["binding"]["pair_binding_sha256"]
           and _digest(trace) == comp["binding"]["quota_trace_sha256"], "changed active projection")
    roster, members = join.candidates.load_verified_runlist(runlist)
    _check(binding["run_list_sha256"] == roster.sha256 and binding["per_bin_sha256"] == receipt.per_bin_sha256
           and binding["calibration_sha256"] == receipt.base_calibration_sha256
           and binding["approval_source_sha256"] == receipt.owner_approval_source_sha256, "changed admission")
    rows = [r["tier"] for r in projections]
    disclosure = _coverage(rows, members, roster)
    candidates = join._read_candidates(data, members, expected_sha256=binding["candidates_sha256"])
    _check(all(r["event_sign"] == candidates[r["source_id"]]["event_sign"] for r in rows),
           "active tier sign differs from candidate")
    _check(run_class in ("PROBE", "RELEASE") and tiers._resolve_cli_run_class(data, run_class) == run_class,
           "different execution scope")
    if run_class == "RELEASE":
        _check(len(rows) == tiers.RELEASE_RUNLIST_COUNT and len(roster.candidates) == tiers.RELEASE_FIXED_COUNT,
               "incomplete release roster")
    summary = _summary(rows, receipt, run_class, roster.sha256, set(roster.candidates))
    target = data / "tiers"
    target.mkdir(mode=0o700)
    pins = tiers.write_tiers(target, rows, summary, fixed_source_ids=roster.candidates, release_source_ids=members,
                             expect_full_runlist=True, unprocessed_disclosure=disclosure)
    actual = tiers.read_verified_classes(target / "tiers.parquet",
        expected_tiers_sha256sums_sha256=pins["sha256sums_sha256"])
    _check(_sequence(rows) == _sequence(actual), "different active tier values")
    files = tiers._parse_sha256sums(target / "SHA256SUMS")
    for name, expected in (("summary.json", summary), ("unprocessed_disclosure.json", disclosure)):
        raw = tiers._check_regular_file(target / name, name).read_bytes()
        _check(hashlib.sha256(raw).hexdigest() == files[name]
               and tiers._parse_json_obj(raw, name)[0] == expected, "different active tier summary")
    return pins


def _source_records(result):
    import json
    # A1MESS and A4MESS. Preserve both the original and the deciding
    # test semantics. This is separate from the fixed classes schema.
    comp, projected, _ = result
    rows = comp["individual"]["rows"]
    _check(_digest(rows) == comp["binding"]["individual_sha256"]
           and _digest(projected) == comp["binding"]["tiers_sha256"], "changed source measurements")
    last = None
    for row, item in zip(rows, projected, strict=True):
        tier = item["tier"]
        sid = row["source_id"]
        observed, coverage = row["individual_tests"], row["calibration"]
        _check(tiers._is_int64_id(sid) and (last is None or sid > last)
               and sid == item["source_id"] == tier["source_id"]
               and row["policy"] == "individual" and row["proof_sha256"] == item["proof_sha256"]
               and tier["candidate_class"] == row["decision"]["candidate_class"]
               and set(observed) == {1, 4} and set(coverage) == set(pair.TESTS)
               and coverage[1]["state"] == "pending" and coverage[6]["role"] == "descriptive",
               "missing or inconsistent per-source evidence")
        last = sid
        record = dict(source_id=str(sid), candidate_class=tier["candidate_class"], active_policy=row["policy"],
                      proof_sha256=row["proof_sha256"], g_bin=row["g_bin"], selected_after_dr4=True,
                      test1b=coverage[1]["state"], test1b_votes=False,
                      test1a=observed[1], test4=observed[4], calibration=coverage,
                      recurrence=row["recurrence"], clean_recurrence=tier["clean_recurrence"])
        yield (json.dumps(record, sort_keys=True, allow_nan=False, separators=(",", ":")) + "\n").encode()


def disclosure(path, result, *, expected=None):
    if expected is None:
        save._write(path, _source_records(result))
        save._sync(path.parent)
        expected = cr.file_sha256(save._regular(path))
    with save._regular(path).open("rb") as stream:
        for record in _source_records(result):
            _check(stream.readline() == record, "changed per-source evidence")
        _check(not stream.read(1), "unexpected extra evidence")
    _check(cr._is_hex64(expected) and cr.file_sha256(save._regular(path)) == expected,
           "changed disclosure pin")
    return expected


def public_sequence(rows):
    from .tables import CLASSES_PARQUET_COLUMNS
    return _sequence({k: r[k] for k in CLASSES_PARQUET_COLUMNS} for r in rows)


def verify_tables(data, *, tiers_pin, expected_classes, expected_size):
    """Check all public columns for every row, including membership and veto reasons."""
    from .tables import CLASSES_PARQUET_COLUMNS

    _check(cr._is_hex64(tiers_pin) and cr._is_hex64(expected_classes)
           and type(expected_size) is int and expected_size > 0, "missing external class binding")
    pins = dict(data_root=data, expected_tiers_sha256sums_sha256=tiers_pin)
    before = tiers.read_verified_classes(data / "tiers/tiers.parquet", **pins)
    after = tiers.read_verified_classes(data / "tables/classes.parquet", **pins)
    _check(len(before) == len(after) == expected_size
           and all(set(r) == set(CLASSES_PARQUET_COLUMNS) for r in after)
           and public_sequence(before) == expected_classes == public_sequence(after),
           "exported classes differ from individual decisions")
    return dict(count=expected_size, columns=list(CLASSES_PARQUET_COLUMNS), sequence_sha256=expected_classes,
                tiers_sha256sums_sha256=tiers_pin, classes_sha256=cr.file_sha256(data / "tables/classes.parquet"))
