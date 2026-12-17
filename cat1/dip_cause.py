"""Rule-based dip cause hint, steps 0 to 6 of the decision draft (job dipcol1, owner DIPCAUSE = (a), 2026-12-10).

Draft: 09_orchestrator/ctx_dip_cause_rules_DRAFT.md (2026-12-10 20:42Z). Every number comes from config.DIP_CAUSE_RULE.
The module refuses to run until that rule is OWNER_APPROVED with an existing research/owner_answer_*.txt reference.
Input: per-event feature rows read only by column name (cat1/dip_features.py output, this module never imports it),
plus per-source context from the tables step (Gaia mean G, period, eclipse-type period solution). A missing feature or
column gives the draft's `not decidable` reason code, never a softer label (AGENTS rule 16). Descriptive only: no tier,
test or count of the tier path reads the result.
"""

from collections import defaultdict
import hashlib
import json
import math
from pathlib import Path
import re

import numpy as np
import pyarrow.parquet as pq

from . import config

ROOT = Path(__file__).resolve().parents[1]
FEATURES_PRODUCT = Path("dip_features") / "features.parquet"
APPROVED = "OWNER_APPROVED"
_REFERENCE = re.compile(r"research/owner_answer_[^\s/]+\.txt")

DUST, ECLIPSE, TRANSIT, ARTEFACT = "dust-like", "eclipse-like", "transit-like", "artefact-suspected"
RCB, LONG_GREY, ND = "other:RCB-like", "other:long-grey-occultation", "not decidable"
LABELS = (DUST, ECLIPSE, TRANSIT, ARTEFACT, RCB, LONG_GREY, ND)
ND_DATA, ND_MISSING, ND_CONFLICT, ND_NONE = "ND-DATA", "ND-MISSING", "ND-CONFLICT", "ND-NONE"
PENDING_REASON = "Dip cause rule not approved by the owner (DIP_CAUSE_RULE status PENDING_OWNER); hint not computed."

# DC-G1 outcomes (draft step 3).
ISM, SHALLOW, STEEP, GREY, BLUER = ("reddened ISM-consistent", "reddened shallower than ISM",
                                    "reddened steeper than ISM", "grey", "bluer")
COLOUR_ND, BLEND = "colour precision too low", "BP/RP blending suspected"
# Step 4c inputs with no producer yet (draft section 6); O10 (a) keeps the test and gives ND-MISSING until they exist.
TRANSIT_FEATURES = ("main_sequence_member", "brighter_neighbour_suspected", "single_dip_shape")

README = (
    "The cause hint is a rule-based indication from sparse Gaia photometry, typically a few points per dip. It is not a "
    "classification and not a verdict. No error rate was measured for it, and no human or model checked the labels. The "
    "rules were written after seeing DR4 data and frozen before they were applied; every value without a published source "
    "is marked as chosen by us. Values such as `dust-like` or `eclipse-like` say that the listed signs point that way; they "
    "do not exclude other causes. `not decidable` is the expected result where data are missing or signs conflict, and the "
    "reason is given in its own column. Confirmation of any cause needs data this release does not use, such as spectra, "
    "infrared photometry or dense light curves."
)


def rule_sha256(rule):
    return hashlib.sha256(json.dumps(rule, sort_keys=True).encode()).hexdigest()


def approved(rule=None):
    """True only for OWNER_APPROVED with a reference to an existing research/owner_answer_*.txt in the repo."""
    rule = config.DIP_CAUSE_RULE if rule is None else rule
    match = _REFERENCE.search(rule.get("approval_reference") or "")
    return rule.get("status") == APPROVED and match is not None and (ROOT / match.group(0)).is_file()


def require_approved(rule):
    if not approved(rule):
        raise RuntimeError(f"DIP_CAUSE_RULE is not usable: status {rule.get('status')!r}, approval_reference "
                           f"{rule.get('approval_reference')!r}. Needs OWNER_APPROVED and an existing "
                           "research/owner_answer_*.txt.")


def _num(row, key):
    value = row.get(key)
    if value is None or isinstance(value, bool):
        return None
    value = float(value)
    return value if math.isfinite(value) else None


def _missing(row, keys):
    return [k for k in keys if (_num(row, k) if k not in ("duplicated_source", "coincidence_counts") else row.get(k)) is None]


def coincidence_threshold(rows, v):
    """O5 (b): median + factor x 1.4826 x MAD over all in-dip coincidence counts of the input population."""
    counts = np.array([c for r in rows for c in (r.get("coincidence_counts") or ()) if c is not None], dtype=float)
    if not counts.size:
        return None
    med = float(np.median(counts))
    return med + v["coincidence_mad_factor"] * v["mad_to_sigma"] * float(np.median(np.abs(counts - med)))


def gate_event(row, ctx, threshold, v):
    """Steps 0 and 1 for one event: (label or None, reason code or None, step, reason text). None label = passed."""
    n, s = _num(row, "n_epochs_in_dip_g"), _num(row, "n_scans_in_dip")
    if (n is not None and n < v["min_in_dip_epochs_g"]) or (s is not None and s < v["min_in_dip_scans"]):
        return ND, ND_DATA, 0, (f"{ND_DATA}: {n} in-dip G epochs from {s} scans, need {v['min_in_dip_epochs_g']} "
                                f"epochs from {v['min_in_dip_scans']} scans.")
    if miss := _missing(row, ("n_epochs_in_dip_g", "n_scans_in_dip")):
        return ND, ND_MISSING, 0, f"{ND_MISSING}: step 0 needs {', '.join(miss)}."
    fired, miss = [], _missing(row, ("ipd_frac_multi_peak", "ruwe", "ipd_gof_harmonic_amplitude", "duplicated_source",
                                     "coincidence_counts"))
    ipd, ruwe, harm = (_num(row, k) for k in ("ipd_frac_multi_peak", "ruwe", "ipd_gof_harmonic_amplitude"))
    if ipd is not None and ipd > v["ipd_frac_multi_peak_max"]:
        fired.append(f"1a ipd_frac_multi_peak={ipd:g} > {v['ipd_frac_multi_peak_max']}")
    if harm is not None and ruwe is not None and harm > v["ipd_gof_harmonic_amplitude_max"] and ruwe > v["ruwe_max"]:
        fired.append(f"1a ipd_gof_harmonic_amplitude={harm:g} and ruwe={ruwe:g}")
    if row.get("duplicated_source") is True:
        fired.append("1a duplicated_source")
    period = ctx.get("period_d")
    if ctx.get("period_unknown"):
        miss.append("period (receipt unavailable)")
    elif period is not None:
        base = _num(row, "lc_time_baseline_d")
        if base is None or base <= 0:
            miss.append("lc_time_baseline_d")
        elif abs(1 / period - v["precession_cycles_per_year"] / v["days_per_year"]) <= 1 / base:
            fired.append(f"1b period {period:g} d within 1/T_base of {v['precession_cycles_per_year']} cycles per year")
    counts = row.get("coincidence_counts") or ()
    if counts and max(counts) > threshold:
        fired.append(f"1c coincidence count {max(counts)} > {threshold:g}")
    if fired:
        return ARTEFACT, None, 1, "step " + "; ".join(fired) + "."
    if miss:
        return ND, ND_MISSING, 1, f"{ND_MISSING}: artefact check incomplete, needs {', '.join(miss)}."
    return None, None, 1, "steps 0 and 1 passed."


def colour_outcome(row, v):
    """Step 3, DC-G5 veto then DC-G1: (outcome or None if missing, note)."""
    if miss := _missing(row, ("c_star", "sigma_c_star", "n_epochs_colour_valid", "z_grey", "z_ISM")):
        return None, f"colour needs {', '.join(miss)}"
    if abs(_num(row, "c_star")) > v["cstar_n_sigma"] * _num(row, "sigma_c_star"):
        return BLEND, BLEND
    if _num(row, "n_epochs_colour_valid") < v["colour_min_epochs"]:
        return None, f"colour needs {v['colour_min_epochs']} in-dip epochs with valid BP and RP"
    k, zg, zi = v["k_sigma"], _num(row, "z_grey"), _num(row, "z_ISM")
    if zg < -k:
        out = BLUER
    elif zi > k:
        out = STEEP
    elif zg > k:
        out = ISM if zi >= -k else SHALLOW
    else:
        out = GREY if zi < -k else COLOUR_ND
    dc = _num(row, "delta_c")
    return out, out + (" (outside calibration)" if dc is not None and dc > v["colour_calibration_max_delta_c_mag"] else "")


def extreme(row, colour, v):
    """Step 2: (label or None, missing bool, note)."""
    depth, tmin = _num(row, "g_extinction"), _num(row, "duration_min_d")
    rcb_no = (depth is not None and depth <= v["rcb_min_depth_mag"]) or (tmin is not None and tmin < v["rcb_min_duration_d"])
    grey_no = (tmin is not None and tmin < v["long_grey_min_duration_d"]) or (colour is not None and colour != GREY)
    if depth is not None and tmin is not None and not rcb_no:
        return RCB, False, f"2a G dimming {depth:g} mag over at least {tmin:g} d"
    if tmin is not None and colour is not None and not grey_no:
        return LONG_GREY, False, f"2b grey dip over at least {tmin:g} d"
    return None, not (rcb_no and grey_no), "step 2 needs g_extinction, duration_min_d or colour"


def dust_test(row, colour, dcg2, g_mag, v):
    """Step 4a: (fired, missing, note)."""
    m, n = _num(row, "asymmetry_m"), _num(row, "n_lc_epochs")
    if m is None or n is None or g_mag is None:
        return False, True, "4a needs asymmetry_m, n_lc_epochs and phot_g_mean_mag"
    lo, hi = v["m_bright_g_mag"]
    need = v["m_min_epochs_bright"] if lo <= g_mag <= hi else v["m_min_epochs_other"]
    if n < need:
        return False, True, f"4a needs {need} light-curve epochs for M, has {n:g}"
    if m < v["dust_min_asymmetry_m"]:
        return False, False, ""
    if colour in (ISM, SHALLOW) or dcg2 == "differing":
        return True, False, f"4a M={m:.3g} with " + (colour if colour in (ISM, SHALLOW) else "differing event depths")
    return False, colour is None or dcg2 == "missing", "4a needs the colour outcome or event depths"


def depth_comparison(events, v):
    """DC-G2 over the events of a source: matching, differing, nd, not applicable or missing (with O4 (c) floor)."""
    if len(events) < 2:
        return "not applicable"
    if any(_missing(e, ("g_depth", "g_depth_error")) or _num(e, "g_depth_error") <= 0 for e in events):
        return "missing"
    k, pairs = v["k_sigma"], []
    for i, a in enumerate(events):
        for b in events[i + 1:]:
            (da, sa), (db, sb) = ((_num(e, "g_depth"), _num(e, "g_depth_error")) for e in (a, b))
            pairs.append((abs(da - db) / math.hypot(sa, sb), a if da <= db else b, da, sa, db, sb))
    for z, shallow, *_ in pairs:
        if z > k and (_num(shallow, "n_scans_in_dip") or 0) >= 2 and not _missing(shallow, ("t_prev_baseline",
                                                                                              "t_next_baseline")):
            return "differing"
    if all(z <= k and da > k * sa and db > k * sb and math.hypot(sa, sb) <= v["depth_match_max_rel_error"] * (da + db) / 2
           for z, _, da, sa, db, sb in pairs):
        return "matching"
    return "nd"


def eclipse_test(events, dcg2, ctx, v):
    """Step 4b: (fired, missing, note)."""
    reasons, miss = [], False
    if ctx.get("eb_solution") is True:
        reasons.append("4b Gaia eclipse-type period solution")
    elif ctx.get("eb_solution") is None:
        miss = True
    if dcg2 == "matching":
        intervals = [(_num(e, "duration_min_d"), _num(e, "duration_max_d")) for e in events]
        if any(None in iv for iv in intervals):
            miss = True
        elif max(lo for lo, _ in intervals) <= min(hi for _, hi in intervals):
            reasons.append("4b two or more events with matching depth and duration")
    elif dcg2 == "missing":
        miss = True
    period = ctx.get("period_d")
    if reasons and period is not None:
        tmins = [_num(e, "duration_min_d") for e in events]
        if None in tmins:
            return False, True, "4b block check needs duration_min_d"
        if max(tmins) / period > v["eclipse_max_duration_phase"]:
            return False, False, f"4b blocked: in-dip span above {v['eclipse_max_duration_phase']} in phase"
    if miss and not reasons:
        return False, True, "4b needs complete period receipts or event depths and durations"
    return bool(reasons), False, "; ".join(reasons)


def classify(feature_rows, context, rule=None):
    """Steps 0 to 6. Returns (event records, source records keyed by source_id)."""
    rule = config.DIP_CAUSE_RULE if rule is None else rule
    require_approved(rule)
    v = rule["values"]
    threshold = coincidence_threshold(feature_rows, v)
    by_source = defaultdict(list)
    for row in feature_rows:
        by_source[int(row["source_id"])].append(row)
    event_out, source_out = [], {}
    for sid in sorted(by_source):
        rows, ctx = by_source[sid], context[sid]
        gates = [gate_event(r, ctx, threshold, v) for r in rows]
        source = source_out[sid] = _source(rows, gates, ctx, v)
        for r, (label, code, step, text) in zip(rows, gates, strict=True):
            if label is None:  # Passed steps 0 and 1: the event carries the source result of steps 2 to 6.
                label, step, text = source["dip_cause_hint"], source["dip_cause_step"], f"{text} {source['dip_cause_reason']}"
            event_out.append(dict(source_id=sid, event_id=r.get("event_id"), dip_cause_event_hint=label,
                                  dip_cause_event_reason=text, dip_cause_event_step=step))
    return event_out, source_out


def _result(label, step, reason):
    return dict(dip_cause_hint=label, dip_cause_reason=reason, dip_cause_step=step)


def _source(rows, gates, ctx, v):
    if arte := [t for label, _, _, t in gates if label == ARTEFACT]:
        return _result(ARTEFACT, 6, " | ".join(arte))
    if miss := [t for _, code, _, t in gates if code == ND_MISSING]:
        return _result(ND, 6, " | ".join(miss))
    usable = [r for r, (label, *_) in zip(rows, gates, strict=True) if label is None]
    if not usable:
        return _result(ND, 6, " | ".join(t for *_, t in gates))
    colours = [colour_outcome(r, v) for r in usable]
    steps2 = [extreme(r, c, v) for r, (c, _) in zip(usable, colours, strict=True)]
    other = sorted({label for label, _, _ in steps2 if label})
    if len(other) > 1:
        return _result(ND, 2, f"{ND_CONFLICT}: {', '.join(other)}.")
    if other:
        return _result(other[0], 2, "step " + "; ".join(n for label, _, n in steps2 if label) + ".")
    if any(m for _, m, _ in steps2):
        return _result(ND, 2, f"{ND_MISSING}: {next(n for _, m, n in steps2 if m)}.")
    dcg2 = depth_comparison(usable, v)
    g_mag = ctx.get("phot_g_mean_mag")
    dust = [dust_test(r, c, dcg2, g_mag, v) for r, (c, _) in zip(usable, colours, strict=True)]
    tests = {DUST: (any(f for f, _, _ in dust), not any(f for f, _, _ in dust) and any(m for _, m, _ in dust),
                    "; ".join(n for f, m, n in dust if f or m)),
             ECLIPSE: eclipse_test(usable, dcg2, ctx, v)}
    absent = [k for k in TRANSIT_FEATURES if any(r.get(k) is None for r in usable)]
    if not absent:
        raise ValueError("Step 4c cuts are not frozen in DIP_CAUSE_RULE (O10); refusing to evaluate the transit test.")
    tests[TRANSIT] = (False, True, f"4c needs {', '.join(absent)}")
    fired = [label for label, (f, _, _) in tests.items() if f]
    colour_note = "; ".join(sorted({n for _, n in colours}))
    if len(fired) > 1:
        return _result(ND, 5, f"{ND_CONFLICT}: {', '.join(fired)} ({'; '.join(tests[x][2] for x in fired)}).")
    if fired:
        return _result(fired[0], 5, f"step {tests[fired[0]][2]}; colour: {colour_note}.")
    if missing := [n for f, m, n in tests.values() if m]:
        return _result(ND, 5, f"{ND_MISSING}: {'; '.join(missing)}; colour: {colour_note}.")
    return _result(ND, 5, f"{ND_NONE}: no rule fired; colour: {colour_note}.")


def read_features(data):
    """Per-event feature rows of the whole input population; a missing file stops the step (fail closed)."""
    path = Path(data) / FEATURES_PRODUCT
    if not path.is_file():
        raise FileNotFoundError(f"{path}: dip feature input missing; the dip cause hint is not written without it.")
    return pq.read_table(path).to_pylist()
