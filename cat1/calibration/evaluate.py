"""Adapters to existing rules. Threshold sweeps never mutate production modules."""

from collections import Counter
from copy import deepcopy
import hashlib
from importlib import import_module
import json
import math
import re
from statistics import median
from types import FunctionType, SimpleNamespace

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from scipy.stats import spearmanr

from cat1 import artefact_tests as rules, config, events, novelty_dr4 as novelty

from . import K1_PROPOSAL_SHA256, K1_PROPOSED_CHOICES
from . import cases, inputs, metrics
from . import plan as contract
from .inputs import finite
from .plan import ALLOWED
from .scope import CALIBRATION_G_EDGES, design_range_outcome, g_bin, require_g_edges, stamp_g_edges


P, F, N = rules.PASSED, rules.FAILED, rules.NOT_TESTABLE
ARCHIVE_RULE = "ARCHIVAL_RULE"
K1_PROPOSAL_PATH = contract.PLAN_PATH.with_name("K1_PUBLISHED_PROPOSAL.md")
K1_PROPOSAL = re.compile(r"^```json k1-published-proposal-20261206\n(.*?)^```$", re.MULTILINE | re.DOTALL)
K1_CHOICES_BLOCK = re.compile(r"^```text k1-proposed-choices-20261206\n(.*?)^```$", re.MULTILINE | re.DOTALL)
# Canonical JSON digest of the reviewed settings, including criterion status metadata.
# Run authorization is checked separately against the owner's dated block.
K1_SETTINGS_SHA256 = "4b2f339e3a7cbdf9c283649d71c4decff9432703e3607476bd18d193ff76a7b8"
K1_OURS_N = "ours_n_obs_excl_epsl"
K1_OURS = ("source_id", K1_OURS_N, *(f"ours_ampl{k}" for k in inputs.K1_HARMONICS),
           "ours_sig24", "ours_red_chi2", "ours_phot_g_corr_ipd")
K1_FIT_SCHEMA = pa.schema([(K1_OURS[0], pa.int64()), (K1_OURS_N, pa.int64()),
                           *((name, pa.float64()) for name in K1_OURS[2:])])
K1_EPSL_LAST_DAY = 1693.14
K1_COEFFICIENTS = 5
K1_MAG_DERIVATIVE = 2.5 / math.log(10)
K1_LEGACY_UNAVAILABLE = "No published per-epoch DPAC K024 G flux is available."
K1_SOURCED_APPROVED = "SOURCED_APPROVED"
# Rule 28: 73 matches D9 = A floor for <= 0.05 (1 - 0.95) rate gates (Brown et al. 2001 Sect. 3.1.1 eq. 4;
# owner_answer_20261208_d9_a.txt). Extending 73 and SHORTFALL to K1 per-bin comparison is OPEN (O-K1-PerBin;
# no source found, dated offline search 2026-12-08; chosen after seeing DR4 data; fail-closed: non-PASS blocks 1B).
K1_PER_BIN_MIN_MATCHED = 73
K1_BIN_STATES = ("PASS", "FAIL", "SHORTFALL", "INCONCLUSIVE", "NOT_RUN")
# PROPOSED (proposed by the harness author, needs owner approval). A pin authorizes the
# comparison, not use of an unsourced convention as independent evidence to drop Test 1B.
K1_CONDITION_PROVENANCE = {
    "amplitudes": {"per_epoch_g_mag_error_lookup": "PROPOSED"},  # Relative weights affect the coefficients.
    "sig24": {"per_epoch_g_mag_error_lookup": "PROPOSED"},
    "red_chi2": {"per_epoch_g_mag_error_lookup": "PROPOSED"},
    "phot_g_corr_ipd": {"phase_formula": "UNSOURCED"},
}


def isolated(module, **overrides):
    """Bind the existing function bytecode and its sibling calls to private globals."""
    namespace = vars(module).copy()
    namespace.update(overrides)
    for name, function in vars(module).items():
        if isinstance(function, FunctionType) and function.__globals__ is vars(module):
            bound = FunctionType(function.__code__, namespace, name, function.__defaults__, function.__closure__)
            bound.__kwdefaults__ = function.__kwdefaults__
            namespace[name] = bound
    return SimpleNamespace(**namespace)


def k024_reference_diagnostic(curve, limit, *, min_baseline):
    """Compare with optional staged reference fluxes, never for a K1 verdict."""
    eligible = [r for r in curve if r["valid"] and r["g_time"] >= config.ANGLE_EPSL_END_D
                and finite(r["scan_pos_angle"])]
    reference_present = bool(eligible) and all(finite(row.get("dpac_k024_flux")) for row in eligible)
    if len(eligible) < min_baseline:
        return dict(ok=False, reference_present=reference_present, n=len(eligible),
                    reason="Too few valid non-EPSL observations for the K024 check.")
    if not reference_present:
        return dict(ok=False, reference_present=False, n=len(eligible),
                    reason="Staged K024 reference flux is missing on valid angle transits.")
    theta = np.array([row["scan_pos_angle"] for row in eligible])
    measured = np.array([row["g_flux"] for row in eligible])
    expected = np.array([row["dpac_k024_flux"] for row in eligible])
    fit = rules.fit_k024(theta, measured)
    scale = np.median(measured)
    if fit is None or not rules.positive(scale):
        return dict(ok=False, reference_present=True, n=len(eligible), reason="The K024 fit is underdetermined.")
    relative_rmse = float(np.sqrt(np.mean(((rules.k024_design(theta) @ fit[0] - expected) / scale) ** 2)))
    return dict(ok=relative_rmse <= limit, reference_present=True, relative_rmse=relative_rmse, n=len(measured),
                reason=None if relative_rmse <= limit else "K024 fitted flux did not reproduce the staged reference.")


def read_k1_published_proposal(path):
    raw = path.read_bytes()
    document = raw.decode("utf-8")
    blocks = K1_PROPOSAL.findall(document)
    if len(blocks) != 1:
        raise ValueError("Expected one K1 published proposal settings block")
    settings = contract.json_object(blocks[0])
    canonical = json.dumps(settings, sort_keys=True, separators=(",", ":")).encode("ascii")
    if hashlib.sha256(canonical).hexdigest() != K1_SETTINGS_SHA256:
        raise ValueError("K1 published proposal settings have changed")
    proposal_sha = hashlib.sha256(raw).hexdigest()
    if proposal_sha != K1_PROPOSAL_SHA256:
        raise ValueError("K1 published proposal document SHA-256 does not match the criterion")
    choices = K1_CHOICES_BLOCK.findall(document)
    if len(choices) != 1 or tuple(choices[0].splitlines()) != K1_PROPOSED_CHOICES:
        raise ValueError("K1 proposed choices do not match the pinned proposal document")
    return settings, proposal_sha


def _k1_table_rows(table, columns, *, excluded=(), allowed=None, exact=False):
    if not isinstance(table, pa.Table):
        raise ValueError("Expected a PyArrow table for the K1 published comparison")
    names = table.column_names
    missing = set(columns) - set(names)
    if missing or len(names) != len(set(names)) or (exact and set(names) != set(columns)):
        raise ValueError(f"Invalid K1 published table columns, missing {sorted(missing)}")
    if table.schema.field("source_id").type != pa.int64():
        raise ValueError("K1 published table source_id must use signed int64")
    ids = {inputs.checked_id(sid) for sid in table["source_id"].to_pylist()}
    if allowed is not None and not ids <= allowed:
        raise ValueError("The K1 fit table contains source IDs outside the eligible scope")
    table = table.select(columns)
    if excluded:
        blocked = pa.array(excluded, type=pa.int64())
        table = table.filter(pc.invert(pc.is_in(table["source_id"], value_set=blocked)))
    return inputs.unique(table.to_pylist())


def _k1_published_exclusion(row, selection):
    n = row[inputs.K1_PUBLISHED_N]
    if type(n) is not int or n < selection["min_n_obs_excl_epsl"]:
        return "missing_or_low_published_count"
    sig24 = row["phot_g_scanangle_sig24"]
    if finite(sig24) and sig24 < selection["min_sig24"]:
        return "below_sig24_floor"
    if not all(finite(row[key]) for key in inputs.K1_PUBLISHED_SCAN):
        return "missing_or_nonfinite_published_fields"
    return None


def _k1_stats(values, total, limits):
    residuals = [value for value in values if finite(value)]
    middle = median(residuals) if residuals else None
    passed = len(residuals) == total > 0 and middle <= limits["max_median"]
    stats = dict(median=middle, valid_pairs=len(residuals), missing_or_invalid=total - len(residuals))
    if "within" in limits:
        within = metrics.rate(sum(value <= limits["within"] for value in residuals), len(residuals))
        stats["within_tolerance"] = within
        passed = passed and within["rate"] >= limits["min_fraction"]
    return dict(stats, passed=passed)


def _k1_amplitude_residual(row, k):
    name = f"phot_g_scanangle_ampl{k}"
    ours, published, over_error = row[f"ours_ampl{k}"], row[name], row[f"{name}_over_error"]
    if published <= 0 or over_error <= 0 or not finite(ours) or ours < 0:
        return None
    error = published / over_error
    return abs(ours - published) / error if finite(error) and error > 0 else None


def _k1_pairs(row):
    pairs = {f"ampl{k}": _k1_amplitude_residual(row, k) for k in inputs.K1_HARMONICS}
    ours, published = row["ours_sig24"], row["phot_g_scanangle_sig24"]
    pairs["sig24"] = abs(ours - published) / published if finite(ours) and ours >= 0 and published > 0 else None
    ours, published = row["ours_red_chi2"], row["phot_g_scanangle_red_chi2"]
    pairs["red_chi2"] = (abs(math.log(ours) - math.log(published))
                         if finite(ours) and ours > 0 and published > 0 else None)
    ours, published = row["ours_phot_g_corr_ipd"], row["phot_g_corr_ipd"]
    pairs = {key: value if finite(value) else None for key, value in pairs.items()}
    pairs["phot_g_corr_ipd"] = (ours, published) if finite(ours) and abs(ours) <= 1 and abs(published) <= 1 else None
    return pairs


def _k1_conditions(pairs, settings, angle_provenance):
    total = len(pairs)
    amplitudes = {key: _k1_stats((pair[key] for pair in pairs), total, settings["amplitudes"])
                  for key in (f"ampl{k}" for k in inputs.K1_HARMONICS)}
    phase = [pair["phot_g_corr_ipd"] for pair in pairs if pair["phot_g_corr_ipd"] is not None]
    correlation = None
    if phase:
        ours, published = zip(*phase, strict=True)
        if len(set(ours)) > 1 and len(set(published)) > 1:
            statistic = float(spearmanr(ours, published).statistic)
            correlation = statistic if finite(statistic) else None
    phase_limits = settings["phot_g_corr_ipd"]
    phase_stats = _k1_stats((abs(ours - published) for ours, published in phase), total, phase_limits)
    phase_stats.update(spearman=correlation, passed=(phase_stats["passed"] and finite(correlation)
                                                    and correlation > phase_limits["spearman_strictly_above"]))
    conditions = {
        "amplitudes": dict(harmonics=amplitudes, passed=all(item["passed"] for item in amplitudes.values())),
        **{key: _k1_stats((pair[key] for pair in pairs), total, settings[key]) for key in ("sig24", "red_chi2")},
        "phot_g_corr_ipd": phase_stats,
    }
    for name, condition in conditions.items():
        condition["provenance"] = dict(
            published_esa_values=K1_SOURCED_APPROVED, comparison_tolerances=K1_SOURCED_APPROVED,
            scan_angle=angle_provenance,
            **K1_CONDITION_PROVENANCE.get(name, {"condition_inputs": "MISSING"}))
    return conditions


def _k1_failure_blockers(conditions):
    """Only a failing condition with entirely sourced, approved inputs has no blockers."""
    return {
        name: [f"{key}={status}" for key, status in (item.get("provenance") or {"condition_inputs": "MISSING"}).items()
               if status != K1_SOURCED_APPROVED]
        for name, item in conditions.items() if not item["passed"]
    }


def _k1_complete_pairs_status(conditions, settings):
    phase = conditions["phot_g_corr_ipd"]
    if not phase["valid_pairs"]:
        return "INCONCLUSIVE"
    if (any(not item["passed"] for key, item in conditions.items() if key != "phot_g_corr_ipd")
            or phase["median"] > settings["phot_g_corr_ipd"]["max_median"]
            or (phase["spearman"] is not None and not phase["passed"])):
        return "FAIL"
    return "PASS" if phase["passed"] else "INCONCLUSIVE"


def _k1_published_report(rows, settings, *, angle_counts=None, require_angle_usage=False, min_matched=None):
    counts = dict(input_stars=len(rows), eligible=0, matched=0, unmatched_count=0, missing_ours_count=0,
                  missing_or_low_published_count=0, below_sig24_floor=0, missing_or_nonfinite_published_fields=0)
    matched, pairs = [], []
    for row in rows:
        reason = _k1_published_exclusion(row, settings["selection"])
        if reason is not None:
            counts[reason] += 1
            continue
        counts["eligible"] += 1
        n = row[K1_OURS_N]
        if type(n) is not int or n < 0:
            counts["missing_ours_count"] += 1
        elif n != row[inputs.K1_PUBLISHED_N]:
            counts["unmatched_count"] += 1
        else:
            matched.append(row["source_id"])
            pairs.append(_k1_pairs(row))
    total = counts["matched"] = len(matched)
    matched_usage = k1_angle_usage(angle_counts[sid] for sid in matched) if angle_counts is not None else None
    if matched_usage is None:
        angle_provenance = "MISSING"
    elif matched_usage["af1_to_af9_fallback"]["stars"]:
        angle_provenance = "STAND_IN"
    else:
        angle_provenance = "PROPOSED"  # The measured mask-based mean is not DPAC's published angle convention.
    conditions = _k1_conditions(pairs, settings, angle_provenance)
    phase = conditions["phot_g_corr_ipd"]
    pair_stats = {**conditions["amplitudes"]["harmonics"],
                  **{key: item for key, item in conditions.items() if key != "amplitudes"}}
    missing = [f"{key}={item['missing_or_invalid']}" for key, item in pair_stats.items()
               if item["missing_or_invalid"]]
    required = contract.K1_MIN_MATCHED if min_matched is None else min_matched
    floor_met = total >= required
    reasons = []
    if not floor_met:
        reasons.append(f"{total} eligible matched-count comparison stars, fewer than the required "
                       f"{required}. Test 1B remains pending.")
    if missing:
        reasons.append(f"Missing or invalid values among {total} matched pairs ({', '.join(missing)}).")
    if phase["spearman"] is None:
        reasons.append(f"Across-star Spearman correlation is undefined for the {phase['valid_pairs']} valid phase pairs.")

    # PROPOSED (proposed by the harness author, needs owner approval). Score the common complete subset
    # independently of the floor and receipt safeguards, so INCONCLUSIVE cannot hide tolerance violations.
    complete = [pair for pair in pairs if all(value is not None for value in pair.values())]
    complete_conditions = conditions if len(complete) == total else _k1_conditions(complete, settings, angle_provenance)
    complete_pairs_status = _k1_complete_pairs_status(complete_conditions, settings)
    if require_angle_usage and matched_usage is None:
        reasons.append("Matched-star angle usage was not recorded.")
    if reasons:
        status = "INCONCLUSIVE"
    elif complete_pairs_status == "FAIL":
        # PROPOSED (proposed by the harness author, needs owner approval). Apply only to negative verdicts.
        blockers = _k1_failure_blockers(conditions)
        if any(not dependencies for dependencies in blockers.values()):
            status = "FAIL"
            reasons.append("One or more published comparison conditions exceeded a tolerance on sourced, approved inputs.")
        else:
            status = "INCONCLUSIVE"
            blocked = ", ".join(f"{name} ({', '.join(dependencies)})" for name, dependencies in blockers.items())
            reasons.append(f"No failing condition rests solely on sourced, approved inputs: {blocked}.")
    else:
        status = complete_pairs_status
    return dict(status=status, passed=status == "PASS", counts=counts, conditions=conditions,
                minimum_matched=required, minimum_matched_met=floor_met, reason=" ".join(reasons) or None,
                matched_fraction=metrics.rate(total, counts["eligible"]), matched_angle_usage=matched_usage,
                complete_pairs_status=complete_pairs_status,
                complete_pairs_counts=dict(matched=total, complete=len(complete), incomplete=total - len(complete)))


def _k1_published_report_by_bin(rows, settings, *, g_edges=CALIBRATION_G_EDGES, angle_counts=None,
                                require_angle_usage=False, published_enabled=True,
                                min_bin_matched=K1_PER_BIN_MIN_MATCHED):
    """Ordered total K1 state machine over Q1 bins, decoupled from the aggregate 500 floor."""
    edges = require_g_edges({"g_edges": g_edges})
    bins = tuple(range(1, len(edges)))
    if not published_enabled:
        return dict(k1_reproduction_by_bin={b: "NOT_RUN" for b in bins},
                    by_bin={b: dict(status="NOT_RUN", passed=False, matched=0, min_bin_matched=min_bin_matched) for b in bins},
                    aggregate_matched=0, aggregate_minimum_matched=contract.K1_MIN_MATCHED,
                    minimum_matched_met=False, min_bin_matched=min_bin_matched, outside_q1_rows=0,
                    open_decision="O-K1-PerBin")
    grouped = {b: [] for b in bins}
    outside_q1 = 0
    for row in rows:
        b = g_bin(edges, row.get("phot_g_mean_mag"))
        if b is None:
            outside_q1 += 1
        else:
            grouped[b].append(row)
    raw = {b: _k1_published_report(grouped[b], settings, angle_counts=angle_counts,
                                   require_angle_usage=require_angle_usage, min_matched=min_bin_matched) for b in bins}
    agg = sum(item["counts"]["matched"] for item in raw.values())
    agg_met = agg >= contract.K1_MIN_MATCHED
    by_bin, states = {}, {}
    for b, item in raw.items():
        n_b = item["counts"]["matched"]
        if not agg_met:
            item = dict(item, status="INCONCLUSIVE", passed=False,
                        reason=f"Aggregate Q1 matched stars {agg} < {contract.K1_MIN_MATCHED}.")
        elif n_b < min_bin_matched:
            item = dict(item, status="SHORTFALL", passed=False,
                        reason=f"Bin {b} matched {n_b} < {min_bin_matched} (O-K1-PerBin).")
        states[b], by_bin[b] = item["status"], dict(item, matched=n_b, min_bin_matched=min_bin_matched)
    return dict(k1_reproduction_by_bin=states, by_bin=by_bin, aggregate_matched=agg,
                aggregate_minimum_matched=contract.K1_MIN_MATCHED, minimum_matched_met=agg_met,
                min_bin_matched=min_bin_matched, outside_q1_rows=outside_q1, open_decision="O-K1-PerBin")


def compare_k1_published(table, *, settings, excluded):
    """Score paired per-star fields without reading data or issuing a calibration receipt."""
    columns = (*inputs.K1_PUBLISHED, *K1_OURS[1:])
    rows = _k1_table_rows(table, columns, excluded=sorted({inputs.checked_id(sid) for sid in excluded}))
    return _k1_published_report(rows.values(), settings)


def k1_eligible_scope(published, settings):
    return frozenset(sid for sid, row in published.items()
                     if _k1_published_exclusion(row, settings["selection"]) is None)


def k1_not_run(plan):
    if plan.approval is not None and plan.design["k1_reproduction_approved"] is True and plan.k1_criterion is None:
        reason = ("Legacy K1 flag is true without the published criterion. "
                  "The replaced per-epoch flux RMSE criterion is not computable.")
    elif plan.k1_proposal_sha256 is not None and plan.k1_proposal_sha256 != K1_PROPOSAL_SHA256:
        reason = "The approved K1 proposal SHA-256 does not match the pinned proposal SHA-256."
    elif not plan.k1_published_enabled:
        reason = "Dated approval naming the published K1 criterion and its pinned proposal SHA-256 is required."
    else:
        reason = "No approved published K1 comparison was run."
    return dict(status="NOT_RUN", reason=reason,
                k1_reproduction_by_bin={b: "NOT_RUN" for b in range(1, len(CALIBRATION_G_EDGES))})


def run_k1_published(root, source_ids, campaign_ids, fit_table=None, *, plan_path=None, proposal_path=None,
                     expected_plan=None):
    """Run the owner-gated published comparison using the pinned fit inputs."""
    frozen = contract.read_plan(plan_path or contract.PLAN_PATH)
    if expected_plan is not None and frozen != expected_plan:
        raise ValueError("Calibration plan changed before fitting published K1 controls")
    if not frozen.k1_published_enabled:
        return k1_not_run(frozen)
    settings, proposal_sha = read_k1_published_proposal(proposal_path or K1_PROPOSAL_PATH)
    if proposal_sha != frozen.k1_proposal_sha256:
        raise ValueError("The published K1 proposal does not match the SHA-256 in the owner approval")
    published, records, excluded, digests = inputs.load_k1_published(
        root, frozen, source_ids=source_ids, campaign_ids=campaign_ids)
    scope = k1_eligible_scope(published, settings)
    if fit_table is None:
        angle_counts = {}
        provider = K1FitProvider(root, records, excluded)
        fitted = provider(scope, angle_counts=angle_counts) if scope else None
    else:
        angle_counts = None
        fitted = fit_table(scope) if scope else None
    ours = _k1_table_rows(fitted, K1_OURS, allowed=scope, exact=True) if scope else {}
    missing_fit = dict.fromkeys(K1_OURS[1:])
    rows = [row | ours.get(sid, missing_fit) for sid, row in published.items()]
    per_bin = _k1_published_report_by_bin(rows, settings, g_edges=frozen.design["g_edges"],
                                          angle_counts=angle_counts, require_angle_usage=True, published_enabled=True)
    return stamp_g_edges(dict(_k1_published_report(rows, settings, angle_counts=angle_counts, require_angle_usage=True),
                by_bin=per_bin["by_bin"], k1_reproduction_by_bin=per_bin["k1_reproduction_by_bin"],
                open_decision=per_bin["open_decision"], min_bin_matched=per_bin["min_bin_matched"],
                aggregate_matched=per_bin["aggregate_matched"], outside_q1_rows=per_bin["outside_q1_rows"],
                proposal_sha256=proposal_sha, plan_sha256=frozen.sha256,
                input_manifest_sha256=frozen.design["input_manifest_sha256"], inputs_sha256=digests,
                proposed_choices=list(K1_PROPOSED_CHOICES), ccd_mask_staged=inputs.K1_FLAGS in records,
                angle_usage=k1_angle_usage(angle_counts.values()) if angle_counts is not None else None))


def k1_angle_usage(per_star):
    """Summarize usable transits and distinct stars for each angle method."""
    usage = {method: dict(stars=0, transits=0) for method in ("ccd_mask", "af1_to_af9_fallback")}
    for counts in per_star:
        for method, count in counts.items():
            usage[method]["stars"] += 1
            usage[method]["transits"] += count
    return usage


def _k1_angle(ast, flags):
    # PROPOSED measured-angle proxy (proposed by the harness author, needs owner approval).
    if flags is None:
        return events.scan_angle(ast)[0]
    if (not isinstance(flags, (list, tuple)) or len(flags) != events.AST_COUNT
            or any(flag is not None and type(flag) is not bool for flag in flags)):
        raise ValueError("Expected ten boolean SM + AF slots in g_rfov_ccd_used")
    values = events.array(ast, "scan_pos_angle", events.AST_COUNT) if ast is not None else None
    if values is None:
        return None
    angles = [math.radians(angle) for angle, keep in zip(values, flags, strict=True)
              if keep is True and finite(angle)]
    x, y = math.fsum(map(math.cos, angles)), math.fsum(map(math.sin, angles))
    if math.hypot(x, y) <= math.ulp(1.0) * len(angles):
        return None
    angle = math.degrees(math.atan2(y, x)) % 360.0
    return angle if angle < 360.0 else 0.0


def k1_epoch_data(epochs, ast, masks, *, angle_counts=None):
    """Select one star's usable epochs and optionally tally the methods used."""
    data = []
    for row in epochs:
        time, flux, error, mag = (row[name] for name in ("g_obs_time", "g_flux", "g_flux_error", "g_mag"))
        if not (all(map(finite, (time, flux, error, mag))) and time > K1_EPSL_LAST_DAY and flux > 0 and error > 0):
            continue
        tid = row["transit_id"]
        flags = masks.get(tid)
        if (angle := _k1_angle(ast.get(tid), flags)) is not None:
            data.append((angle, flux, error, mag))
            if angle_counts is not None:
                angle_counts["ccd_mask" if flags is not None else "af1_to_af9_fallback"] += 1
    return data


def k1_fit_star(data, phase, error_table):
    """Fit the selected G FoV epochs, without unpublished CU7 fluxes or filtering."""
    n = len(data)
    result = dict.fromkeys(K1_OURS[1:]) | {K1_OURS_N: n}
    if n <= K1_COEFFICIENTS:
        return result
    angles, flux, err, mag = np.asarray(data, dtype=np.float64).T
    if finite(phase):
        # PROPOSED (proposed by the harness author, needs owner approval). Exact phase formula UNSOURCED.
        model = np.cos(np.deg2rad(2 * (angles - phase % 180)))
        # Ranks use flux, not G magnitude, and preserve the sign.
        if np.ptp(model) > 0 and np.ptp(flux) > 0:
            statistic = float(spearmanr(flux, model).statistic)
            if finite(statistic):
                result["ours_phot_g_corr_ipd"] = float(np.clip(statistic, -1, 1))
    # PROPOSED per-epoch magnitude and log-linear interpolation
    # (proposed by the harness author, needs owner approval). Departs from item 9's baseline median.
    centers, log_errors = error_table
    added = np.exp(np.interp(mag, centers, log_errors))
    design = rules.k024_design(angles)
    dof = n - design.shape[1]
    with np.errstate(over="ignore", under="ignore", invalid="ignore", divide="ignore"):
        sigma = K1_MAG_DERIVATIVE * np.hypot(err, added) / flux
        weighted = design / sigma[:, None]
        y = (mag - mag[0]) / sigma
        if not (np.isfinite(weighted).all() and np.isfinite(y).all()):
            return result
        try:
            u, s, vt = np.linalg.svd(weighted, full_matrices=False)
            if s[-1] <= np.finfo(float).eps * max(weighted.shape) * s[0]:
                return result
            coefficients = vt.T @ ((u.T @ y) / s)
            residual = y - weighted @ coefficients
            red = float((residual @ residual) / (dof * (1 - 2 / (9 * dof)) ** 3))
            c2, s2, c4, s4 = coefficients[1:]
            a2, a4 = math.hypot(c2, s2), math.hypot(c4, s4)
            a24 = math.hypot(a2, a4)
            if not all(map(math.isfinite, (a2, a4, a24, red))):
                return result
            result.update(ours_ampl2=a2, ours_ampl4=a4, ours_ampl24=a24, ours_red_chi2=red)
            if red > 0:
                root_cov = (vt.T * (math.sqrt(red) / s))
                cov = root_cov @ root_cov.T
                if np.isfinite(cov).all():
                    projected = np.linalg.solve(np.linalg.cholesky(cov[1:, 1:]), coefficients[1:])
                    sig24 = float(np.linalg.norm(projected))
                    if math.isfinite(sig24):
                        result["ours_sig24"] = sig24
        except np.linalg.LinAlgError:
            pass  # Rank or covariance failure leaves the unavailable statistics null.
    return result


class K1FitProvider:
    """Read only scoped rows from the verified bundle, and return no published fields."""

    def __init__(self, root, records, excluded):
        self.root, self.records, self.excluded = root, records, excluded

    def selected_epochs(self, scope, *, angle_counts=None):
        scope = frozenset(inputs.checked_id(sid) for sid in scope)
        if scope & self.excluded:
            raise ValueError("Candidate or campaign IDs requested from the K1 fit provider")
        if not scope:
            return

        def asset(name, columns):
            return inputs.screened_k1_rows(self.root, self.records, name, columns, ids=scope, excluded=self.excluded)

        phase = inputs.unique(asset("sources.parquet", ("source_id", inputs.K1_PHASE)))
        phot = inputs.by_source(inputs.unique(asset("phot.parquet", (*inputs.KEY,
                    "g_obs_time", "g_flux", "g_flux_error", "g_mag")), inputs.KEY).values())
        ast = inputs.by_source(inputs.unique(asset("ast.parquet", inputs.AST), inputs.KEY).values())
        masks = (inputs.by_source(inputs.unique(asset(inputs.K1_FLAGS, (*inputs.KEY, inputs.K1_CCD_MASK)),
                                                inputs.KEY).values()) if inputs.K1_FLAGS in self.records else {})
        for sid in sorted(scope):
            angles = {row["transit_id"]: row for row in ast.get(sid, ())}
            used = {row["transit_id"]: row[inputs.K1_CCD_MASK] for row in masks.get(sid, ())}
            counts = None
            if angle_counts is not None:
                counts = angle_counts[sid] = Counter()
            data = k1_epoch_data(phot.get(sid, ()), angles, used, angle_counts=counts)
            yield sid, data, phase.get(sid, {}).get(inputs.K1_PHASE)

    def __call__(self, scope, *, angle_counts=None):
        errors = events.read_error_table(self.root / inputs.K1_ERRORS, "Gfov")
        return pa.Table.from_pylist([
            dict(source_id=sid, **k1_fit_star(data, phase, errors))
            for sid, data, phase in self.selected_epochs(scope, angle_counts=angle_counts)
        ], schema=K1_FIT_SCHEMA)


def combine(rule, outcomes):
    results = [rule.scan_result(values) for _, values in sorted(outcomes.items())]
    examples = {}
    for result, reason in results:
        examples.setdefault(result, reason)
    return rule.combine_scans([result for result, _ in results], examples)


def scan_evidence(rule, test, case, staged, background, curve, observed, af_rows, event_depth,
                  *, references=None, af_cache=None):
    indices = tuple(events.scan_indices(row["g_time"] for row in observed))
    if test == "K4":
        def mask(sid, row):
            return cases.transit_mask(staged, background.gaps, sid, row)

        by_scan = rule.index([dict(row, scan_index=i) for row, i in zip(observed, indices, strict=True)],
                             "scan_index", multiple=True)
        fitted = rule.replay_clustering(case.sid, by_scan, references, mask,
                                        rule.sky_vectors([case.sid], staged.sources)[0])
    else:
        metadata = {tid: staged.af.get((case.sid, tid), {}) for tid in af_rows}
        af_rule = rule.configured_af_rule()
        if af_cache is not None and af_rule.min_ccds in af_cache:
            clean = af_cache[af_rule.min_ccds]
        else:
            clean = rule.clean_baseline_flux(curve, af_rows, metadata, af_rule)
            if af_cache is not None:
                af_cache[af_rule.min_ccds] = clean
        additional = events.additional_flux_error("af", events.baseline_magnitude(curve, "g"))
    outcomes, evidence = {}, []
    for row, index in zip(observed, indices, strict=True):
        tid = row["transit_id"]
        if test == "K4":
            result = fitted[case.sid, tid]
        else:
            meta = metadata[tid]
            result = rule.af_coherence(tid, af_rows[tid], rule.transit_acq_flags(row, meta), meta.get("af2_ac"),
                                       clean, rule.scalar(row["g_depth"]), af_rule,
                                       event_depth=rule.scalar(event_depth), additional_error=additional)
        outcomes.setdefault(index, []).append(result[:2])
        evidence.append(dict(transit_id=str(tid), scan_index=index, result=result[0], reason=result[1],
                             details=result[2]))
    status, reason, detail = combine(rule, outcomes)
    return status, reason, dict(detail, transits=evidence)


def phase(case, staged, observed, depths):
    row = staged.ephemerides.get(case.sid)
    half = (case.duration or 0) / 2
    times = [r["g_time"] for r in observed]
    baseline = novelty.g_time_baseline(staged.lightcurves.get(case.sid, ()))
    prediction = novelty.predict_event([] if row is None else [row],
                                       case.center - half, case.center + half, times,
                                       time_baseline=baseline)
    if prediction["prediction_status"] == novelty.PHASE_CONSISTENT:
        prediction.update(novelty.eclipse_depth_evidence(
            row, *(depths.get(name) for name in novelty.MEASURED_DEPTH_FIELDS)))
    return prediction


def ke_outcome(prediction, depth_limit):
    status, reason = (prediction[key] for key in ("prediction_status", "prediction_reason"))
    if status == "PHASE_INCONSISTENT":
        status = novelty.KNOWN_NOT_EXPLAINED
    elif status == novelty.PHASE_CONSISTENT and depth_limit is not None:
        score = prediction.get("eb_depth_excess_sigma")
        if score is None:
            status, reason = novelty.NOT_DECIDABLE, "Missing measured depth or depth uncertainty."
        elif score > depth_limit:
            status, reason = novelty.KNOWN_NOT_EXPLAINED, "Depth excess exceeds the frozen KE depth limit."
        else:
            status = novelty.KNOWN_EXPLAINED
    return status, reason, prediction


class Archival:
    """Use the archival scorer if it is integrated into the same checkout."""

    def __init__(self):
        try:
            self.match = import_module("cat1.archival.match")
        except ModuleNotFoundError as exc:
            if exc.name not in ("cat1.archival", "cat1.archival.match"):
                raise
            self.match = None
        if self.match is not None:
            self.window = import_module("cat1.archival.adapters.base").Window

    def settings(self, overrides, approval, extinction_curve=None):
        if self.match is None:
            return None, False
        rule = deepcopy(config.ARCHIVAL_RULE)
        if overrides and not approval:
            raise ValueError("An owner date is required to exercise archival trial thresholds")
        if set(overrides) & {"status", "version", "approval_reference", "ka_passes"}:
            raise ValueError("KA may vary thresholds, not approval")
        rule.update(overrides, status=self.match.CALIBRATION_ONLY, approval_reference=None, ka_passes={})
        if extinction_curve is not None:
            rule["extinction_curve"] = extinction_curve
        if not self.match.adaptive(rule):
            raise ValueError("KA requires the per-filter depth rule")
        return rule, self.match.validate_rule(rule) and bool(approval)

    def score(self, case, staged, observed, depth, rule, configured):
        if str(case.survey).lower() in config.ARCHIVAL_DESCRIPTIVE_ONLY:
            raise ValueError("A descriptive-only survey cannot enter archival scoring")
        if (reason := inputs.ka_reason(case.survey)) is not None:
            raise ValueError(f"KA/{case.survey} is NOT_RUN: {reason}")
        outside = design_range_outcome(case.mag)
        if outside is not None:
            return outside
        if self.match is None:
            return N, "The existing archival matcher is not in this checkout.", {}
        if not configured:
            return N, "The existing archival rule is unset.", {}
        source = staged.sources[case.sid]
        data = staged.surveys[case.survey]
        rows = cases.survey_photometry(case, data.measurements.get(case.sid, ()))
        # Reuse the production input checks after injecting into the data.
        self.match.s.light_curve(rows)
        window_type = (import_module("cat1.archival.adapters.ztf").CoverageWindow
                       if case.survey == "ztf" else self.window)
        floor_fields = {name for name, _ in inputs.KA_FLOOR_FIELDS}
        windows = []
        for row in data.coverage.get(case.sid, ()):
            if cases.valid_coverage(row):
                values = {k: v for k, v in row.items() if k != "source_id" and k not in floor_fields}
                if case.survey == "ztf" and not inputs.ka_floor_available(row):
                    values["comparison_scatter_fraction"] = None
                windows.append(window_type(**values))
        cone = data.field.get(case.sid, ())
        target = next((row for row in cone if row["source_id"] == case.sid), None)
        field = (None if target is None else self.match.blend.Field(
            target, tuple(row for row in cone if row["source_id"] != case.sid), target["radius_arcsec"]))
        ra, dec = source["ra"], source["dec"]
        if not self.match.s.position(ra, dec):
            ra, dec = None, None
        # Fictitious events have a preassigned expected depth. Real events supply the measured Gaia depth.
        depth = depth if case.cohort == cases.REAL else case.depth
        if not finite(depth) or depth <= 0:
            depth = None
        target = self.match.Target(case.sid, case.id, ra, dec, tuple(row["g_time"] for row in observed),
                                   depth, case.duration, "dip")
        policy = self.match.survey_policy(case.survey)
        context = self.match.prepare_survey(
            windows, rows, field, rule, configured, survey_name=case.survey,
            require_comparison=policy.require_comparison, gaia_g_bounds_flux=policy.gaia_g_bounds_flux,
            shared_visit_baseline=policy.shared_visit_baseline, search_periods=False, calibration=True,
        )
        wide = context.evidence
        if case.survey in self.match.KA_ANY_TIME_ONLY_SURVEYS:
            return ("MATCH" if wide["outcome"] == self.match.DIPS_DETECTED else wide["outcome"],
                    wide["reason"], dict(coverage_status=wide["footprint_status"], blocked=True, selected_trial=None))
        timing = policy.timing_uncertainty_seconds
        result = self.match.evaluate_event(target, context, rule, configured, calibration=True,
                                          same_time=policy.same_time and timing is not None,
                                          timing_allowance=0.0 if timing is None else timing / 86400)
        selected = result["selected"]
        # MATCH is the frozen harness's control-success label, not a production verdict.
        outcome = "MATCH" if result["outcome"] == self.match.KA_MATCH else result["outcome"]
        return outcome, result["reason"], dict(
            coverage_status=result["coverage_status"], blocked=result["match_blocked_by_rule"],
            comparison_floor_unavailable=result.get("comparison_floor_unavailable", False),
            comparison_floor_not_testable=result.get("comparison_floor_not_testable", 0),
            selected_trial=None if selected is None else result["trials"][selected])


class Evaluator:
    def __init__(self, plan, overrides, archival=None, *, extinction_curve=None):
        changes = {name: value for test in ("K1", "K4", "K5", "K6")
                   for name, value in overrides.get(test, {}).items()}
        if "AF_MIN_CCDS" in changes:
            changes["AF_MIN_CCDS"] = tuple(changes["AF_MIN_CCDS"])
        self.config = SimpleNamespace(**(vars(config) | changes))
        shared = ("BASELINE_GUARD_D", "MIN_BASELINE", "MIN_SIGMA_BASELINE", "MAD_SCALE", "SCAN_GROUP_D",
                  "WINDOW_PAD_D", "ANGLE_EPSL_END_D", "MAY2015_OBMT", "MAY2015_G_TIME", "CALIBRATION_G_EDGES")
        self.rules = isolated(rules, cfg=self.config)
        self.k1_thresholds = rules.K1Thresholds(
            self.config.ANGLE_MIN_BASELINE, self.config.ANGLE_GROUP_DEG, self.config.ANGLE_MIN_GROUPS,
            self.config.ANGLE_NEAR_DEG, self.config.ANGLE_F_P)
        self.cached_background = None
        self._ke_control_depth = None
        self.archival = Archival() if archival is None else archival
        archival_changes = overrides.get("KA", {}).get(ARCHIVE_RULE, {})
        self.archival_rule, self.archival_configured = self.archival.settings(
            archival_changes, plan.approval, extinction_curve)
        self.thresholds = {
            **{test: {name: getattr(self.config, name) for name in ALLOWED[test]}
               for test in ("K1", "K4", "K5", "K6")},
            "KA": {ARCHIVE_RULE: self.archival_rule, "requested_overrides": archival_changes},
            "K4": {name: getattr(config, name) for name in (
                "CLUSTER_ALLSKY_D", "CLUSTER_REGION_D", "CLUSTER_REGION_DEG", "CLUSTER_MIN_N", "CLUSTER_P")},
            "K6": {name: getattr(self.config, name) for name in (
                "BPRP_TESTABLE_SIGMA", "BPRP_FAIL_SIGMA", "BPRP_DEPTH_SHARE", "BPRP_PASS_SIGMA")},
            "KE": {"phase_limit": novelty.MAX_PHASE_UNCERTAINTY, "depth_quantile": novelty.KE_DEPTH_QUANTILE},
            "shared": {name: getattr(config, name) for name in shared},
        }

    def ke_control_depth(self, limit, admission, *, diagnostic):
        from .ke_inputs import require_integrated

        if not diagnostic:
            require_integrated(admission)
        self._ke_control_depth = limit

    def evaluate(self, case, staged, background, prepared=None, *, af_cache=None):
        outside = design_range_outcome(case.mag)
        if outside is not None and case.test not in ("K4", "K6"):
            return outside
        result = self._evaluate_unrestricted(case, staged, background, prepared, af_cache=af_cache)
        return rules.apply_g_coverage(result, outside)

    def _evaluate_unrestricted(self, case, staged, background, prepared=None, *, af_cache=None):
        curve, observed, af_rows, depths = (cases.photometry(case, staged, background.gaps)
                                             if prepared is None else prepared)
        depth = depths["g_event_depth"]
        if case.test == "K1":
            depth = self.rules.scalar(depth)
            source = staged.sources[case.sid]
            result_a, reason_a, evidence_a = self.rules.spurious_signal(
                staged.spurious.get(case.sid), source.get("phot_proc_flag"), source.get("phot_g_mean_mag"),
                sum(row["valid"] for row in curve))
            test_1a = dict(result=result_a, reason=reason_a, **evidence_a)
            if not self.rules.positive(depth):
                return N, self.rules.NON_POSITIVE_G_DEPTH, dict(test_1a=test_1a)
            status, reason, details = self.rules.scan_angle_for_curve(curve, depth, thresholds=self.k1_thresholds)
            return status, reason, dict(details, test_1a=test_1a)
        if case.test == "K6":
            source = staged.sources[case.sid]
            masked = {row["transit_id"] for row in observed
                      if cases.transit_mask(staged, background.gaps, case.sid, row)[0] == F}
            return self.rules.source_colour(curve, self.rules.scalar(depth), phot_proc_flag=source.get("phot_proc_flag"),
                                            pass_sigma=self.config.BPRP_PASS_SIGMA, masked=masked)
        if case.test in ("K4", "K5"):
            references = None
            if case.test == "K4":
                if not case.sync and self.cached_background is not None and self.cached_background[0] is background:
                    references = self.cached_background[1]
                else:
                    references = background.fit(case, staged.sources, self.rules)
                    if not case.sync:
                        self.cached_background = background, references
            return scan_evidence(self.rules, case.test, case, staged, background, curve, observed, af_rows, depth,
                                 references=references, af_cache=af_cache)
        if case.test == "KE":
            return ke_outcome(phase(case, staged, observed, depths), self._ke_control_depth)
        if case.test == "KA":
            return self.archival.score(case, staged, observed, depth, self.archival_rule, self.archival_configured)
        raise ValueError(f"Unknown calibration test {case.test}")


def json_safe(value):
    """Preserve missing evidence as null, including unknown alias predictions."""
    if isinstance(value, dict):
        return {key: json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value
