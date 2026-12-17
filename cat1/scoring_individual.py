"""Three-policy comparison. The public diagnostic entry requires a PROBE.

Selected after seeing DR4 data. owner_answer_20261213e_a1mess_a4mess.txt:8-9.
Keep the original table pair intact and attach separate individual evidence.
"""
from collections import Counter
from dataclasses import asdict
from pathlib import Path

from cat1 import artefact_tests as art, calibration_receipt as cr, colour_controls as bridge
from cat1 import controls, scoring_join as join, scoring_pair as pair, tiers
from cat1.calibration import scope
from cat1.scoring_pair import _check, _digest
from cat1 import scoring_targets as fixed


POLICIES = (*pair.POLICIES, "individual")


def code_sha256():
    from . import events, scan_law, calibration
    return _digest(dict(pair_code=join.tables_code_sha256(), comparison=cr.file_sha256(__file__),
                        helpers={m.__name__: cr.file_sha256(m.__file__)
                                 for m in (art, controls, bridge, tiers, scope, fixed, events, scan_law, calibration,
                                           controls.provenance, controls.esa, controls.tables)}))


def _admit(root, receipt, expected_code_sha256):
    _check(code_sha256() == expected_code_sha256, "different comparison code")
    _check(tiers._resolve_cli_run_class(root, "PROBE") == "PROBE", "private probe required")
    rec = cr._colour_receipt(receipt)
    tiers._require_individual_scope(rec)
    return rec


def _calibration(rec, tests, projection, mag):
    # tiers.verify_source_tests_against_receipt:864-954. Coverage is descriptive
    # here, including when a failed test was retained despite a coverage gap.
    result = {}
    for i in pair.TESTS:
        key = tiers._TEST_NUM_TO_CAL.get(i)
        item = result[i] = dict(original=tests[i]["result"], original_reason=tests[i]["reason"],
                                effective=projection.tests[i]["result"],
                                effective_reason=projection.tests[i]["reason"],
                                key=key, pooled_failed=key in rec.pooled_failed_tests,
                                covered=None, state="no_bin_rule")
        if key is not None:
            maximum = rec.covered_max_g.get(key)
            bins = rec.calibrated_bins[key]
            gap = scope.bin_coverage_outcome(i, mag, bins, covered_max_g=maximum, g_edges=rec.g_edges)
            item.update(covered=gap is None, coverage_reason=None if gap is None else gap[1],
                        covered_max_g=maximum, calibrated_bins=sorted(bins), state="active")
        if i == 1:
            item.update(state=rec.k1_state, component="1B", test1b=rec.k1_state.upper())
        elif i == 5 and rec.calibration.k5 is None:
            item["state"] = "inactive"
        elif i == 6:
            item["role"] = "descriptive"
    return result


def _source(loaded, sid):
    return dict(candidate=loaded["candidates"][sid], event=loaded["events"][sid],
                tests=loaded["tests"][sid], transits=loaded["transits"][sid],
                scans=loaded["scans"][sid], magnitude=loaded["magnitudes"].get(sid),
                receipt=loaded["receipt"])


def _evaluate(proof, *, candidate, event, tests, transits, scans, magnitude, receipt, sample=None,
              _pair_rows=None):
    _with_tier = _pair_rows is not None
    _check(not _with_tier or sample is None, "control has no candidate tier row")
    rec = cr._colour_receipt(receipt)
    tiers._require_individual_scope(rec)
    args = (candidate, event, tests, transits, scans)
    pair._check_inputs(*args, calibration=rec.calibration)
    mag = tiers._finite_real(magnitude, "phot_g_mean_mag")
    n, depth, recurrence = event["n_distinct_scans"], event["g_event_depth"], event["recurrence"]
    if sample is None:
        raw = tiers._cli_candidate_sign_inputs(candidate)
    else:
        # Same sign assumption and mismatch handling as colour_controls._paired.
        mismatches = bridge._control_mismatches(sample, candidate, event, mag)
        raw = tiers.RawSignInputs(detector_sign="dip", detector_sign_source="all57k_detector",
                                  event_resolved=True)
    prior = tiers.PreAmendmentInputs(
        tiers.resolve_event_sign(raw).head_event_sign, n, depth, recurrence,
        {i: dict(result=tests[i]["pre_f5_result"], reason=tests[i]["pre_f5_reason"])
         for i in pair.cfg.TIER_A_TESTS})
    # The same digest domain as scoring_pair._compare_source, including original pre-F5.
    frozen = (*args, mag, prior.pre_f5_tests, rec.base_calibration_sha256, rec.per_bin_sha256)
    pin = _digest(frozen)
    if _with_tier:
        projection_pin = _digest((candidate, event, tests))
    ev = art.individual_episode(proof, candidate=candidate, event=event, tests=tests, transits=transits,
                                scans=scans, magnitude=mag, receipt=rec)
    _check((ev is not None) == (n >= 2), "missing or unexpected individual episode evidence")
    one, four = art.check_individual(proof, tests=tests, phot_g_mean_mag=mag, receipt=rec)
    _check(cr._is_hex64(proof.sha256), "missing individual binding")
    policy = dict(policy="individual", individual=proof)
    projection = tiers.verify_source_tests_against_receipt(
        tests, phot_g_mean_mag=mag, receipt=rec, pre_f5_tests=prior.pre_f5_tests, **policy)
    common = dict(episode_evidence=ev, pre_inputs=prior, receipt=rec, phot_g_mean_mag=mag)
    decision_args = dict(g_event_depth=depth, recurrence=recurrence, **common, **policy)
    row = dict(source_id=candidate["source_id"], input_sha256=pin, proof_sha256=proof.sha256,
               policy="individual", n_distinct_scans=n, recurrence=recurrence,
               g_bin=scope.g_bin(rec.g_edges, mag) if mag is not None else None, magnitude=mag,
               individual_tests={1: one, 4: four}, calibration=_calibration(rec, tests, projection, mag),
               evidence_status=ev.status if ev else None, vetoes=ev.vetoes if ev else (),
               evidence_reasons=ev.reasons if ev else ())
    if sample is None:
        sign = tiers.resolve_event_sign(raw, clean_g_event_depth=ev.clean_g_event_depth if ev else None)
        decision = tiers.classify_with_receipt(sign, n, tests, **decision_args)
        gate = tiers.tier_a_gates(tiers.TierAGateInputs(sign, n, tests, **common),
                                  ignore_recurrence=True, **policy)
        if gate.eligible and recurrence == pair.cfg.TIER_A_RECURRENCE:
            # F2. Check against the actual, non-relaxed predicate on the
            # same typed inputs. A quota target never grants a candidate tier.
            strict = tiers.tier_a_gates(tiers.TierAGateInputs(sign, n, tests, **common),
                                        ignore_recurrence=False, **policy)
            _check(strict.eligible == (decision.candidate_class in pair.cfg.TIER_A_CLASSES)
                   and (strict.tier_a_class == decision.candidate_class if strict.eligible
                        else bool(strict.reasons) and "; ".join(strict.reasons) == decision.class_reason),
                   "strict eligibility and decision disagree")
        row.update(decision=asdict(decision), quota=asdict(gate))
        if _with_tier:
            from cat1 import dza_runlist, scoring_table

            # Reuse the provenance projected by scoring_table.tier_rows on the
            # same inputs. Only the two origin fields below come from the pair.
            # Neither the paired class nor its admission enters this decision.
            sid = row["source_id"]
            _check(all(tiers._is_int64_id(r["source_id"]) and r["source_id"] == sid
                       for r in (candidate, event, *tests.values())), "different source IDs")
            flags = {k: candidate[k] for k in dza_runlist.FLAGS}
            _check(all(type(v) is bool for v in flags.values()) and any(flags.values())
                   and not (flags["in_v21"] and flags["in_v1_delta"]), "inconsistent roster flags")
            event_id, link = _paired_event_link(_pair_rows, candidate, n, flags)
            columns = dict(source_id=sid, n_distinct_scans=n, event_id=event_id, event_link_source=link, **flags)
            # Adapt this invocation's typed objects only. The gate is required
            # by _project for type checking and never supplies a decision.
            detail = dict(policy="individual", source_id=sid, input_sha256=pin, projection_sha256=projection_pin,
                          decision=decision, sign=sign, evidence=ev, quota=gate)
            dec = row["decision"]
            arm = dict(dec, policy=row["policy"], pre_reason=dec["c_pre_reason"], post_reason=dec["c_new_reason"],
                       sign_disagreement=dec["sign_resolution"]["tier_a_sign_disagreement"],
                       evidence_status=row["evidence_status"], vetoes=row["vetoes"],
                       evidence_reasons=row["evidence_reasons"])
            projected = scoring_table._project(
                "individual", detail, columns, dict(input_sha256=row["input_sha256"], individual=arm),
                _digest((candidate, event, tests)), event, tests)
    else:
        decision = tiers.classify_counterfactual(n, tests, **decision_args)
        row.update(decision=None if mismatches else asdict(decision),
                   hypothetical_class=None if mismatches else decision.candidate_class,
                   hypothetical_class_reason="; ".join(mismatches) if mismatches else decision.class_reason)
    _check(_digest(frozen) == pin, "individual comparison modified input")
    if _with_tier:
        return row, projected
    return row


def _paired_event_link(rows, candidate, n, flags):
    """The pair produced this label once. Require both projections to agree."""
    _check(len(rows) == len(pair.POLICIES), "missing paired origin")
    event_id = candidate.get("event_id")
    original = candidate.get("event_link_source")
    link = rows[0]["event_link_source"]
    _check(all(r["source_id"] == candidate["source_id"] and r["n_distinct_scans"] == n
               and r["event_id"] == event_id and r["event_link_source"] == link
               and all(r[k] is value for k, value in flags.items()) for r in rows),
           "inconsistent paired origin")
    if event_id is None or original:
        _check(link == original, "different original link")
    else:
        _check(link in ("reviewed_fixed_link", "non_fixed_evidence_selection"), "missing event link")
    return event_id, link


def _slots(counts):
    return [dict(scans=n, recurrence=r, count=count) for (n, r), count in sorted(counts.items())]


def _controls(counts):
    # No extension of K16FEN to another arm. Even equality does not prove a sample.
    _check(set(counts) == set(POLICIES), "missing target")
    original = fixed.inspect_targets({p: counts[p] for p in pair.POLICIES})
    new = fixed.inspect_targets(dict(historical=counts["historical"], colour64=counts["individual"]))
    targets = {p: _slots(counts[p]) for p in POLICIES}
    usable = bool(new["colour64"]["raw"]) and not new["colour64"]["unavailable"]
    matched = usable and targets["colour64"] == targets["individual"]
    same = matched and targets["historical"] == targets["individual"]
    empty_old = not original["historical"]["raw"] and matched
    return dict(targets=targets, same_nonempty_targets=same, sample_bound=False,
                empty_history_matching_usable_new_targets=empty_old, release_authority=False)


def compare_three_with_tiers_from_data(data, *, runlist_path, receipt, expected_code_sha256,
                                       expected_producer_sha256):
    """Project all three policies from one input set and record the quota gates independently."""
    root = Path(data)
    rec = _admit(root, receipt, expected_code_sha256)
    return _project_three(root, runlist_path, rec, expected_code_sha256, expected_producer_sha256,
                          run_class="PROBE", g7_record_path=None)


def _project_three(root, runlist_path, rec, expected_code_sha256, expected_producer_sha256, *,
                   run_class, g7_record_path):
    _check(run_class in ("PROBE", "RELEASE") and tiers._resolve_cli_run_class(root, run_class) == run_class
           and expected_code_sha256 == code_sha256(), "unbound projection")
    loaded = join._load(root, runlist_path, rec)
    _check(cr._is_hex64(expected_producer_sha256)
           and _digest(loaded["provenance"]) == expected_producer_sha256, "unexpected producer")
    trace = [] if run_class == "PROBE" else join._ReleaseTrace(root)
    result = join._compare_tables(code_sha256=join.tables_code_sha256(), _quota_trace=trace, **loaded)
    trace_pin = _digest(trace)
    pair_pin = _digest(result["rows"])
    extra = {} if g7_record_path is None else dict(g7_record_path=g7_record_path)
    proofs = art.individual_proofs(root, receipt=rec, run_class=run_class, **extra)
    cr._same_keys(proofs, set(loaded["candidates"]), "individual evidence")
    rows, counts, tier_rows = [], Counter(), []
    _check([r["source_id"] for r in result["rows"]] == sorted(proofs), "incomplete or reordered pair")
    paired = [result["tables"][p] for p in pair.POLICIES]
    for old, gates, *arms in zip(result["rows"], trace, *paired, strict=True):
        sid = old["source_id"]
        _check(gates["source_id"] == sid and gates["input_sha256"] == old["input_sha256"]
               and gates["n_distinct_scans"] == old["n_distinct_scans"], "quota gate binding")
        row, tier = _evaluate(proofs[sid], **_source(loaded, sid), _pair_rows=arms)
        _check(tier["source_id"] == sid and tier["n_distinct_scans"] == old["n_distinct_scans"]
               and tuple(tier[k] for k in pair.dza_runlist.FLAGS) == old["origin"]
               and tuple(row["calibration"][i]["original"] for i in pair.TESTS) == old["original"]
               and row["calibration"][6]["original_reason"] == old["colour_reason"]
               and row["proof_sha256"] == proofs[sid].sha256, "inconsistent individual tier binding")
        tier_rows.append(dict(source_id=sid, input_sha256=row["input_sha256"],
                              proof_sha256=row["proof_sha256"], tier=tier))
        _check(row["source_id"] == sid and old["input_sha256"] == row["input_sha256"],
               "individual source or comparison input mismatch")
        if row["quota"]["eligible"]:
            recurrence = row["recurrence"]
            status = recurrence if recurrence in controls.RECURRENCES else controls.UNAVAILABLE_RECURRENCE
            counts[row["n_distinct_scans"], status] += 1
        rows.append(row)
    _check(_digest(cr.check_colour_producer(root, rec)) == _digest(loaded["provenance"]),
           "candidate inputs changed during comparison")
    targets = _controls(dict(result["quota_counts"], individual=counts))
    binding = dict(code_sha256=expected_code_sha256, pair_binding_sha256=_digest(result["binding"]),
                   input_sha256=result["binding"]["inputs_sha256"], pair_rows_sha256=_digest(result["rows"]),
                   individual_sha256=_digest(rows), controls_sha256=_digest(targets),
                   producer_sha256=expected_producer_sha256, quota_trace_sha256=trace_pin,
                   tiers_sha256=_digest(tier_rows), paired_tables_sha256=_digest(result["tables"]),
                   selected_after_dr4=True, release_authority=False)
    comparison = dict(pair=result, individual=dict(rows=rows, quota_counts=counts), controls=targets,
                      binding=binding, comparison_sha256=_digest(binding))
    _check(_digest(trace) == trace_pin and _digest(result["rows"]) == pair_pin,
           "pair changed during individual comparison")
    _check(_digest([(r["source_id"], r["input_sha256"]) for r in tier_rows]) == binding["input_sha256"],
           "individual tier sequence differs from pair")
    return comparison, tier_rows, trace


def _control_input(comparison, expected_comparison_sha256, code):
    binding, original = comparison["binding"], comparison["pair"]
    counts = dict(original["quota_counts"], individual=comparison["individual"]["quota_counts"])
    targets = _controls(counts)
    _check(comparison["comparison_sha256"] == _digest(binding) == expected_comparison_sha256
           and binding["code_sha256"] == code and binding["controls_sha256"] == _digest(targets)
           and targets == comparison["controls"] and binding["release_authority"] is False
           and binding["pair_binding_sha256"] == _digest(original["binding"])
           and binding["pair_rows_sha256"] == _digest(original["rows"])
           and binding["paired_tables_sha256"] == _digest(original["tables"])
           and binding["individual_sha256"] == _digest(comparison["individual"]["rows"]),
           "changed comparison")
    _check(targets["same_nonempty_targets"], "no common nonempty target for three policies")
    return original["quota_counts"]


def compare_control_from_data(data, kind, *, receipt, expected_code_sha256, comparison,
                              expected_comparison_sha256, blobs, expected_sha256):
    """Diagnostic only on a supplied fixed PROBE cohort. No K16FEN expansion or rates."""
    data = Path(data)
    counts = _control_input(comparison, expected_comparison_sha256, expected_code_sha256)
    rec = _admit(data, receipt, expected_code_sha256)
    _check(kind in controls.KINDS, "unknown cohort")
    root = data / "controls" / kind
    _check(tiers._resolve_cli_run_class(root, "PROBE") == "PROBE", "control probe only")
    producer = cr.check_colour_producer(data, rec)
    _check(_digest(producer) == comparison["binding"]["producer_sha256"], "other candidate inputs")
    ids, matching = controls.roster_inputs(data)
    fixed.check_fixed_inputs(candidate_ids=ids, matching=matching, quota_counts=counts,
                             blobs=blobs, expected_sha256=expected_sha256)
    return _score_cohort(data, kind, rec, expected_sha256, comparison, expected_comparison_sha256,
                         run_class="PROBE", g7_record_path=None)


def _score_cohort(data, kind, rec, expected_sha256, comparison, expected_comparison_sha256, *,
                  run_class, g7_record_path):
    root = data / "controls" / kind
    _check(rec.owner_approval_source_sha256 == comparison["pair"]["binding"]["approval_source_sha256"]
           and _digest(comparison["binding"]) == comparison["comparison_sha256"] == expected_comparison_sha256,
           "different approval or comparison")
    _check(kind in controls.KINDS and run_class in ("PROBE", "RELEASE")
           and tiers._resolve_cli_run_class(root, run_class) == run_class, "cohort scope mismatch")
    selected = bridge._sample(root, expected_sha256[kind])
    candidates = bridge._roster(root)
    cr._same_keys(candidates, selected, "control roster")
    allowed = {"control_positive"} if kind == "positive" else {"control_negative", "control_scan_matched"}
    _check(all(r["event_window_source"] in allowed for r in candidates.values()), "wrong control cohort")
    inputs, binding = bridge._read(root, rec, set(selected), data)
    extra = {} if g7_record_path is None else dict(g7_record_path=g7_record_path)
    proofs = art.individual_proofs(root, receipt=rec, comparison_data=data, run_class=run_class, **extra)
    cr._same_keys(proofs, selected, "control evidence")
    rows = []
    for sid, sample in selected.items():
        args = dict(candidate=candidates[sid], sample=sample, **inputs[sid])
        frozen = {k: v for k, v in args.items() if k != "receipt"}
        pin = _digest(frozen)
        old = bridge._paired(**args)
        _check(_digest(frozen) == pin, "changed control inputs")
        new = _evaluate(proofs[sid], **args)
        _check(_digest(frozen) == pin, "changed control inputs")
        rows.append(dict(input_sha256=pin, pair=old, individual=new))
    _check(bridge._sample(root, expected_sha256[kind]) == selected and bridge._roster(root) == candidates
           and cr.file_sha256(root / "tests/summary.json") == binding["producer_summary_sha256"]
           and _digest(cr.check_colour_producer(data, rec)) == comparison["binding"]["producer_sha256"],
           "changed cohort")
    return dict(rows=rows, binding=dict(binding, kind=kind, sample_pins=dict(expected_sha256),
                comparison_sha256=expected_comparison_sha256, release_authority=False))
