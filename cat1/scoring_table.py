"""Private projection of one admitted compare_source_full result. No writer.

Rule 28: tiers.build_tiers_from_data, "reviewed_fixed_link" and
"non_fixed_evidence_selection". Reuse its linkage and descriptive columns.
Both paths retain their own sign, evidence and decision. Neither quota
nor wide-reference diagnostics determine a class here.
"""
import math

from . import calibration_receipt as cr, dza_runlist, scoring_pair as pair, tier_evidence, tiers


def _check(ok, message):
    if not ok:
        raise ValueError(message)


def _project(policy, detail, common, comparison, projection, event, tests):
    arm = comparison[policy]
    _check(detail["policy"] == arm["policy"] == policy, "swapped policy")
    _check(tiers._is_int64_id(detail["source_id"]) and detail["source_id"] == common["source_id"]
           and detail["input_sha256"] == comparison["input_sha256"]
           and detail["projection_sha256"] == projection, "different source inputs")
    dec, sr, ev = detail["decision"], detail["sign"], detail["evidence"]
    tiers._validate_sign_resolution(sr)
    _check(isinstance(dec, tiers.TierDecision) and not dec.counterfactual and dec.sign_resolution == sr
           and isinstance(detail["quota"], tiers.TierAGateDecision), "invalid candidate details")
    labels = dict(candidate_class=dec.candidate_class, class_reason=dec.class_reason,
                  c_pre=dec.c_pre, c_new=dec.c_new, ceiling_clamped=dec.ceiling_clamped,
                  blocked_by_d12_interim=dec.blocked_by_d12_interim)
    for name in pair.STAGES:
        tiers.validate_class(labels[name])
    _check(all(arm[k] == v for k, v in labels.items()) and cr._is_nonempty_str(dec.class_reason)
           and arm["pre_reason"] == dec.c_pre_reason and arm["post_reason"] == dec.c_new_reason
           and arm["sign_disagreement"] == sr.tier_a_sign_disagreement, "inconsistent decision")
    n = common["n_distinct_scans"]
    if n < 2:
        _check(ev is None, "unexpected episode evidence")
    else:
        _check(isinstance(ev, tier_evidence.EpisodeEvidence) and tiers._is_int64_id(ev.source_id)
               and ev.source_id == common["source_id"] and ev.n_original_scans == n
               and 0 <= ev.n_clean_episodes == len(ev.episodes)
               <= ev.n_clean_scans == len(ev.clean_scan_indices) <= n, "inconsistent episode evidence")
    _check(arm["evidence_status"] == (ev.status if ev else None)
           and arm["evidence_reasons"] == (ev.reasons if ev else ())
           and arm["vetoes"] == (ev.vetoes if ev else ()), "inconsistent episode summary")

    row = tiers.populate_tier_descriptive_columns(dict(
        **common, **labels, ceiling_reason=dec.ceiling_reason,
        event_sign=sr.event_sign, sign_source=sr.sign_source,
        detector_sign=sr.detector_sign, detector_sign_source=sr.detector_sign_source,
        legacy_note_sign=sr.legacy_note_sign, measured_sign=sr.measured_sign,
        claim_sign_disagreement=sr.claim_sign_disagreement,
        tier_a_sign_disagreement=sr.tier_a_sign_disagreement, sign_disagreement_reason=sr.sign_disagreement_reason,
        evidence_status=ev.status if ev else None,
        evidence_reasons="; ".join(ev.reasons) if ev and ev.reasons else None,
        n_clean_scans=ev.n_clean_scans if ev else None,
        n_clean_episodes=ev.n_clean_episodes if ev else None,
        clean_recurrence=ev.clean_recurrence if ev else None,
        clean_g_event_depth=ev.clean_g_event_depth if ev else None,
        min_episode_significance=ev.min_episode_significance if ev else None,
    ), event_source=event, test4_row=tests[4])
    _check(row.keys() == tiers.TIERS_COLUMNS.keys(), "incomplete tier schema")
    _check(all(math.isfinite(v) for v in row.values() if type(v) is float), "non-finite tier value")
    return {key: row[key] for key in tiers.TIERS_COLUMNS}


def tier_rows(*, candidate, event, tests, comparison, details):
    """Project both arms from the original joined rows and their typed classification details."""
    try:
        sid, n = candidate["source_id"], event["n_distinct_scans"]
        tiers._check_step_a1(n, None, None)
        _check(set(details) == set(pair.POLICIES) and cr._is_hex64(comparison["input_sha256"]),
               "incomplete policy pair")
        _check(set(tests) == set(pair.TESTS), "incomplete tests")
        _check(all(tiers._is_int64_id(r["source_id"]) and r["source_id"] == sid
                   for r in (candidate, event, comparison, *tests.values())), "different source IDs")
        # _check_inputs admits numbered rows before scoring. The projection digest
        # binds every original field, including the test number, in both arms.
        _check(comparison["n_distinct_scans"] == n
               and tuple(tests[i]["result"] for i in pair.TESTS) == comparison["original"]
               and tests[6]["reason"] == comparison["colour_reason"], "different scans or tests")
        flags = {k: candidate[k] for k in dza_runlist.FLAGS}
        _check(all(type(v) is bool for v in flags.values()) and any(flags.values())
               and tuple(flags.values()) == comparison["origin"]
               and not (flags["in_v21"] and flags["in_v1_delta"]), "inconsistent roster flags")
        event_id, link = candidate.get("event_id"), candidate.get("event_link_source")
        if event_id is not None and not link:
            link = {True: "reviewed_fixed_link", False: "non_fixed_evidence_selection"}[flags["in_fixed"]]
        common = dict(source_id=sid, n_distinct_scans=n, event_id=event_id, event_link_source=link, **flags)
        projection = pair._digest((candidate, event, tests))
        return {p: _project(p, details[p], common, comparison, projection, event, tests) for p in pair.POLICIES}
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError("Missing or incomplete paired tier input") from exc
