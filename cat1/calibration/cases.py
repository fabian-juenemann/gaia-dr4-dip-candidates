"""Seeded matched draws, event placement, and calibration-only interventions."""

from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
import hashlib
import math

import numpy as np

from cat1 import artefact_tests as rules, config, controls, events, inject
from cat1.archival import schema as archive_schema
from cat1.archival.match import KA_ANY_TIME_ONLY_SURVEYS

from .inputs import BANDS, finite, ka_reason, require_complete_literature
from .literature_adapters import PRODUCTION_CATALOGUES_D11B
from .literature_truth import (
    G_TESTS, KEPLER_PRESENCE_ONLY_REASON, MAGNITUDE_RULE, ZTF_PRESENCE_ONLY_REASON,
    canonical_date, g_range, literature_window_policy,
)
from .plan import COHORT_SIZE_SCOPE_PER_BIN, PLANS
from .scope import CALIBRATION_G_EDGES, g_bin, in_design_range


REAL, INJECTED, ARTEFACT, NULL, SHUFFLED, DEPTH = "real", "injected", "artefact", "null", "shuffled", "depth"
COHORTS = {
    test: (REAL, INJECTED, ARTEFACT, NULL) for test in PLANS
}
COHORTS["K4"] += (SHUFFLED,)
COHORTS["KE"] = (REAL, ARTEFACT, NULL, DEPTH)
PAIRED_WITH_REAL = {("K4", SHUFFLED), ("KE", ARTEFACT)}
STRATUM_LITERATURE, STRATUM_HIGH_SIG24, STRATUM_ORDINARY = "literature", "high_sig24", "ordinary"
STRATA = (STRATUM_LITERATURE, STRATUM_HIGH_SIG24, STRATUM_ORDINARY)
# Within one test, KE/real and KE/depth draw disjoint literature stars (build_ke);
# K4/real is nested inside K4/shuffled (_k4_draw_bins), and all cohorts take 1 parent per case.
DISJOINT_COHORT_GROUPS = (("KE", (REAL, DEPTH)),)
K1_SIG24 = (7.984, 7.206)  # Bright and faint pure-photometry DPAC cuts in the expert report.
K1_MIN_DPAC_VALID_G = 40
K4_INJECTION_WINDOW_DAYS = 0.25
KA_MIN_POINTS = 3  # Fixed admission for injected controls, not a matcher threshold.
KA_MIN_POINT_SIGMA = 5.0
ZTF_PRESENCE_ONLY_DRAW_STATUS = "PRESENCE_ONLY_NO_WINDOW"


@dataclass(frozen=True)
class Case:
    test: str
    cohort: str
    sid: int
    mag: float
    marks: tuple
    center: float
    duration: float | None = None
    depth: float | None = None
    survey: str | None = None
    ccds: tuple = ()
    sync: tuple = ()
    reference: str | None = None
    survey_center: float | None = None
    truth_catalogue: str | None = None
    truth_type: str | None = None

    @property
    def id(self):
        return f"{self.test}:{self.survey or '-'}:{self.cohort}:{self.sid}"


def rng(seed, *parts):
    """Derive a stable independent stream without depending on Python's hash seed."""
    digest = hashlib.sha256(":".join(map(str, (seed, *parts))).encode("ascii")).digest()
    return np.random.default_rng(int.from_bytes(digest[:16], "big"))


def cohort_size(design, test, cohort):
    if test == "K5" and cohort == NULL:
        return design["k5_null_cases"]
    if cohort in (NULL, SHUFFLED):
        return design["null_cases_per_cohort"]
    return design["cases_per_cohort"]


def design_bins(design):
    return tuple(range(1, len(design["g_edges"])))


def is_per_bin_design(design):
    return design.get("cohort_size_scope") == COHORT_SIZE_SCOPE_PER_BIN


def cohort_quotas(design, profile, test, cohort):
    """Return per-G-bin quotas: full frozen size per Q1 bin under D11-A, or legacy split."""
    size = cohort_size(design, test, cohort)
    if is_per_bin_design(design):
        return controls.per_bin_quotas(design_bins(design), size)
    return controls.quotas(profile, size)


def cohort_stratum(test, cohort):
    """Return the screening stratum from which (test, cohort) draws (1 parent per case)."""
    if cohort in (REAL, DEPTH) or (test, cohort) in PAIRED_WITH_REAL:
        return STRATUM_LITERATURE
    if test == "K1" and cohort == ARTEFACT:
        return STRATUM_HIGH_SIG24
    if cohort in (INJECTED, ARTEFACT, NULL, "background"):
        return STRATUM_ORDINARY
    raise ValueError(f"Unknown calibration cohort: {test}/{cohort}")


# Amendment LITAMD point 3 (2026-12-09): every STRATUM_LITERATURE cohort in COHORTS requires
# independent eclipse windows (directly via literature_event or paired via PAIRED_WITH_REAL).
# Zero calibration cohorts in COHORTS may use presence-only Kepler rows.
PRESENCE_ONLY_COHORTS = frozenset()
WINDOWED_LITERATURE_COHORTS = frozenset(
    (test, cohort)
    for test, cohorts in COHORTS.items()
    for cohort in cohorts
    if cohort_stratum(test, cohort) == STRATUM_LITERATURE
)


def test_stratum_demands(design):
    """Derive per-test, per-stratum, per-bin source demands from design and cohort definitions."""
    bins = design_bins(design)
    disjoint_by_test = defaultdict(list)
    for test, group in DISJOINT_COHORT_GROUPS:
        disjoint_by_test[test].append(group)
    demands, reasons = {}, {}
    for test in PLANS:
        cohorts = (*COHORTS[test], "background") if test == "K4" else COHORTS[test]
        if test == "KA" and not (set(design["surveys"]) - set(KA_ANY_TIME_ONLY_SURVEYS)):
            cohorts = tuple(c for c in cohorts if c != REAL)
        test_dem = {s: {b: 0 for b in bins} for s in STRATA}
        test_rsn = {s: [] for s in STRATA}
        grouped = {c for group in disjoint_by_test[test] for c in group}
        for group in disjoint_by_test[test]:
            stratum = cohort_stratum(test, group[0])
            if any(cohort_stratum(test, c) != stratum for c in group):
                raise ValueError(f"Disjoint group {test}/{group} spans multiple strata")
            total = sum(cohort_size(design, test, c) for c in group)
            label = "+".join(f"{test}/{c}({cohort_size(design, test, c)})" for c in group) + " disjoint"
            test_rsn[stratum].append((total, label))
            for b in bins:
                test_dem[stratum][b] = max(test_dem[stratum][b], total)
        for cohort in cohorts:
            if cohort in grouped:
                continue
            stratum = cohort_stratum(test, cohort)
            size = cohort_size(design, test, cohort)
            test_rsn[stratum].append((size, f"{test}/{cohort}({size})"))
            for b in bins:
                test_dem[stratum][b] = max(test_dem[stratum][b], size)
        demands[test] = test_dem
        reasons[test] = test_rsn
    return demands, reasons


def g_profile(staged, design):
    return {bin_: n for bin_, n in staged.control_g.items() if 1 <= bin_ < len(design["g_edges"])}


def _by_truth_catalogue(options, picked, requested, draw_status):
    """Split per-bin eligible_pool, drawn, and whole-bin request/status by truth_catalogue."""
    split = {}
    for cat in PRODUCTION_CATALOGUES_D11B:
        elig = sum(1 for c in options if c.truth_catalogue == cat)
        drawn = sum(1 for c in picked if c.truth_catalogue == cat)
        if cat == "ztf" and elig == 0:
            split[cat] = dict(
                eligible_pool=0, requested=0, drawn=0, draw_status=ZTF_PRESENCE_ONLY_DRAW_STATUS,
            )
        else:
            split[cat] = dict(
                eligible_pool=elig,
                bin_requested=requested,
                drawn=drawn,
                bin_draw_status=draw_status,
            )
    return split


def draw_bin(staged, design, test, survey, cohort, bin_, pool_b, requested, *, covered_max_g=None, required=None,
             skipped_by_reason=None, include_truth_split=None):
    """S2 INTERIM (OPEN D11) per-bin independent draw with isolated shortfall and per-bin RNG stream.

    Rule 28: fixed-profile per-bin allocation, rng(..., 'draw', bin_), and per-bin SUPPLY_SHORTFALL
    isolation are INTERIM under OPEN D11 (owner_answer_20261208_d9_a.txt, owner_answer_20261208_page_a.txt;
    no source found, dated offline search 2026-12-08; changed after DR4 data; cannot promote under D12=(a)).
    """
    seen = set()
    for case in pool_b:
        if case.sid in staged.excluded:
            raise ValueError("A candidate attempted to enter a control set")
        if case.sid in seen:
            raise ValueError("A source repeated in a calibration cohort")
        if g_bin(design["g_edges"], case.mag) != bin_:
            raise ValueError(f"Case {case.sid} does not belong to G bin {bin_}")
        seen.add(case.sid)
    options = sorted(pool_b, key=lambda case: case.sid)
    eligible = len(options)
    if include_truth_split is None:
        include_truth_split = cohort in (REAL, DEPTH)

    def _audit_row(req, drawn_cases, status):
        row = dict(g_bin=bin_, requested=req, drawn=len(drawn_cases), eligible_pool=eligible, draw_status=status)
        if include_truth_split:
            row["by_truth_catalogue"] = _by_truth_catalogue(options, drawn_cases, req, status)
        if skipped_by_reason is not None:
            row["skipped_by_reason"] = dict(skipped_by_reason)
        return row

    if requested <= 0:
        return [], _audit_row(0, (), "OK")
    if eligible < requested:
        return [], _audit_row(requested, (), "SUPPLY_SHORTFALL")
    stream = rng(design["seed"], test, survey, cohort, "draw", bin_)
    picked = []
    if required is not None and required in options:
        options_draw = [c for c in options if c != required]
        picked.append(required)
        remaining = requested - 1
    else:
        options_draw = options
        remaining = requested
    if covered_max_g is None:
        picked.extend(options_draw[i] for i in stream.choice(len(options_draw), remaining, replace=False))
    else:
        covered = [c for c in options_draw if c.mag <= covered_max_g]
        take = min(remaining, len(covered))
        picked.extend(covered[i] for i in stream.choice(len(covered), take, replace=False))
        if take < remaining:
            faint = [c for c in options_draw if c.mag > covered_max_g]
            picked.extend(faint[i] for i in stream.choice(len(faint), remaining - take, replace=False))
    picked_sorted = sorted(picked, key=lambda c: c.sid)
    return picked_sorted, _audit_row(requested, picked_sorted, "OK")


_PRESENCE_ONLY_REASONS = {
    "kepler": KEPLER_PRESENCE_ONLY_REASON,
    "ztf": ZTF_PRESENCE_ONLY_REASON,
}


def _bin_skipped_by_reason(skipped_by_bin, bin_):
    if skipped_by_bin is None:
        return None
    ztf_count = skipped_by_bin.get((bin_, ZTF_PRESENCE_ONLY_REASON), skipped_by_bin.get(bin_, 0))
    out = {ZTF_PRESENCE_ONLY_REASON: ztf_count}
    kepler_count = skipped_by_bin.get((bin_, KEPLER_PRESENCE_ONLY_REASON), 0)
    if kepler_count:
        out[KEPLER_PRESENCE_ONLY_REASON] = kepler_count
    return out


def draw(staged, design, test, survey, cohort, pool, *, profile=None, covered_max_g=None,
         quotas=None, required=None, skipped_by_bin=None):
    if quotas is None:
        if is_per_bin_design(design):
            quotas = cohort_quotas(design, None, test, cohort)
        else:
            if profile is None:
                profile = g_profile(staged, design)
            if not profile:
                raise ValueError(f"{test} has no control G reference in its eligible magnitude range")
            quotas = cohort_quotas(design, profile, test, cohort)
    bins, seen = defaultdict(list), set()
    for case in pool:
        if case.sid in staged.excluded:
            raise ValueError("A candidate attempted to enter a control set")
        if case.sid in seen:
            raise ValueError("A source repeated in a calibration cohort")
        seen.add(case.sid)
        if (bin_ := g_bin(design["g_edges"], case.mag)) is not None:
            bins[bin_].append(case)
    picked, audit = [], []
    for bin_ in sorted(quotas):
        limit_b = covered_max_g.get(bin_) if isinstance(covered_max_g, dict) else covered_max_g
        req_b = (required.get(bin_) if isinstance(required, dict)
                 else required if (required is not None and g_bin(design["g_edges"], required.mag) == bin_) else None)
        skip_b = _bin_skipped_by_reason(skipped_by_bin, bin_)
        bin_picked, bin_audit = draw_bin(staged, design, test, survey, cohort, bin_, bins[bin_], quotas[bin_],
                                         covered_max_g=limit_b, required=req_b, skipped_by_reason=skip_b)
        picked.extend(bin_picked)
        audit.append(bin_audit)
    return sorted(picked, key=lambda case: case.sid), audit


def draw_bin_meets_demand(staged, design, test, survey, cohort, bin_, pool_b, requested, *,
                          covered_max_g=None, required=None):
    """Shared admission predicate backed directly by draw_bin, including covered_max_g."""
    picked, audit = draw_bin(staged, design, test, survey, cohort, bin_, pool_b, requested,
                             covered_max_g=covered_max_g, required=required)
    if audit["draw_status"] != "OK" or len(picked) != requested:
        return False, picked, audit
    if covered_max_g is not None and any(c.mag > covered_max_g for c in picked):
        return False, picked, audit
    return True, picked, audit


def k4_draw_bin(staged, design, bin_, pool_b, req_r, req_p, *, limited, skipped_by_reason=None):
    """Per-bin K4 nested real/shuffled draw via draw_bin (shared by _k4_draw_bins and pool admission)."""
    if req_p < req_r or len(pool_b) < req_p:
        req_e = max(req_p - req_r, 0) if limited else req_p
        r_aud = None
        if req_r > 0:
            r_aud = dict(
                g_bin=bin_, requested=req_r, drawn=0, eligible_pool=len(pool_b), draw_status="SUPPLY_SHORTFALL",
                by_truth_catalogue=_by_truth_catalogue(pool_b, (), req_r, "SUPPLY_SHORTFALL"),
            )
            if skipped_by_reason is not None:
                r_aud["skipped_by_reason"] = dict(skipped_by_reason)
        e_aud = dict(
            g_bin=bin_, requested=req_e, drawn=0, eligible_pool=len(pool_b), draw_status="SUPPLY_SHORTFALL",
            by_truth_catalogue=_by_truth_catalogue(pool_b, (), req_e, "SUPPLY_SHORTFALL"),
        )
        return [], [], r_aud, e_aud
    if limited and req_r > 0:
        ordered = sorted(pool_b, key=lambda c: (c.mag, c.sid))
        anchors = [c for c in ordered if c.mag >= ordered[req_p - 1].mag]
        anchor = anchors[int(rng(design["seed"], "K4", REAL, "coverage_anchor", bin_).integers(len(anchors)))]
        rb, ra = draw_bin(staged, design, "K4", None, REAL, bin_, pool_b, req_r, required=anchor,
                          skipped_by_reason=skipped_by_reason, include_truth_split=True)
        limit_b, r_ids = max(c.mag for c in rb), {c.sid for c in rb}
        eb, ea = draw_bin(staged, design, "K4", None, SHUFFLED, bin_,
                          [c for c in pool_b if c.sid not in r_ids and c.mag <= limit_b], req_p - req_r,
                          include_truth_split=True)
        return rb, rb + eb, ra, ea
    pb, pa = draw_bin(staged, design, "K4", None, SHUFFLED, bin_, pool_b, req_p, include_truth_split=True)
    if req_r > 0:
        rb, ra = draw_bin(staged, design, "K4", None, REAL, bin_, pb, req_r,
                          skipped_by_reason=skipped_by_reason, include_truth_split=True)
    else:
        rb, ra = [], None
    return rb, pb, ra, pa


def k4_bin_meets_demand(staged, design, bin_, pool_b, req_r, req_p, *, limited,
                        covered_max_g=None, choose_shuffled=None):
    """Shared K4 nested real/shuffled admission predicate backed by k4_draw_bin and draw_bin."""
    eligible_pool = ([c for c in pool_b if c.mag <= covered_max_g]
                     if covered_max_g is not None else pool_b)
    rb, parents, r_aud, e_aud = k4_draw_bin(staged, design, bin_, eligible_pool, req_r, req_p, limited=limited)
    if (r_aud is not None and r_aud["draw_status"] != "OK") or e_aud["draw_status"] != "OK":
        return False, rb, parents, r_aud, e_aud
    if len(rb) != req_r or len(parents) != req_p:
        return False, rb, parents, r_aud, e_aud
    if covered_max_g is not None and any(c.mag > covered_max_g for c in parents):
        return False, rb, parents, r_aud, e_aud
    if choose_shuffled is not None:
        shuf_pool = [c for p in parents if (c := choose_shuffled(p.sid)) is not None]
        limit_b = max((c.mag for c in rb), default=covered_max_g) if limited else covered_max_g
        if limit_b is not None and covered_max_g is not None:
            limit_b = min(limit_b, covered_max_g)
        ok, _, _ = draw_bin_meets_demand(staged, design, "K4", None, SHUFFLED, bin_, shuf_pool, req_p,
                                         covered_max_g=limit_b)
        if not ok:
            return False, rb, parents, r_aud, e_aud
    return True, rb, parents, r_aud, e_aud


def ke_disjoint_bin_meets_demand(staged, design, bin_, real_pool_b, depth_pool_b, req_r, req_d, *,
                                 choose_artefact=None):
    """Shared KE disjoint real+depth (and paired artefact) predicate backed by draw_bin."""
    ok_r, real_picked, _ = draw_bin_meets_demand(staged, design, "KE", None, REAL, bin_, real_pool_b, req_r)
    if not ok_r:
        return False, real_picked, []
    if choose_artefact is not None:
        art_pool = [c for r in real_picked if (c := choose_artefact(r.sid)) is not None]
        ok_a, _, _ = draw_bin_meets_demand(staged, design, "KE", None, ARTEFACT, bin_, art_pool, req_r)
        if not ok_a:
            return False, real_picked, []
    real_ids = {c.sid for c in real_picked}
    rem_depth = [c for c in depth_pool_b if c.sid not in real_ids]
    ok_d, depth_picked, _ = draw_bin_meets_demand(staged, design, "KE", None, DEPTH, bin_, rem_depth, req_d)
    return ok_d, real_picked, depth_picked


def _k4_draw_bins(staged, design, pool, profile, *, limited, skipped_by_bin=None):
    """Per-bin K4 nested real/shuffled draw without cross-bin coupling (D11-A per-bin or S2 legacy)."""
    real_q = cohort_quotas(design, profile, "K4", REAL)
    parent_q = cohort_quotas(design, profile, "K4", SHUFFLED)
    bins = defaultdict(list)
    for case in pool:
        if (b := g_bin(design["g_edges"], case.mag)) is not None:
            bins[b].append(case)
    real, parents, r_aud, e_aud = [], [], [], []
    for b in sorted(set(real_q) | set(parent_q)):
        skip_b = _bin_skipped_by_reason(skipped_by_bin, b)
        rb, pb, ra, ea = k4_draw_bin(staged, design, b, bins[b], real_q.get(b, 0), parent_q.get(b, 0),
                                     limited=limited, skipped_by_reason=skip_b)
        real.extend(rb)
        parents.extend(pb)
        if ra is not None:
            r_aud.append(ra)
        e_aud.append(ea)
    return sorted(real, key=lambda c: c.sid), sorted(parents, key=lambda c: c.sid), r_aud, e_aud


def build_ke(staged, design, *, background=None):
    """S2 per-bin independent KE draw called by cases.build (to be shared with KE replay in p2c)."""
    profile, ke_cases, ke_audit, real = g_profile(staged, design), [], {}, []
    for cohort in COHORTS["KE"]:
        sid_list = ([c.sid for c in real] if cohort == ARTEFACT else
                    sorted(staged.sources.keys() - {c.sid for c in real}) if cohort == DEPTH else sorted(staged.sources))
        skipped = Counter() if cohort in (REAL, DEPTH) else None
        pool = [c for sid in sid_list if sid not in staged.excluded and (v := valid_rows(staged.lightcurves.get(sid, ())))
                and (c := choose(staged, design, "KE", None, cohort, sid, staged.sources[sid]["phot_g_mean_mag"],
                                 v, background, skipped_by_bin=skipped)) is not None]
        selected, ke_audit[f"KE/{cohort}"] = draw(staged, design, "KE", None, cohort, pool,
                                                  profile=profile, skipped_by_bin=skipped)
        if cohort == REAL:
            real = selected
        elif cohort == ARTEFACT:
            durations = {c.sid: c.duration for c in real}
            selected = [replace(c, duration=durations[c.sid]) for c in selected]
        ke_cases.extend(selected)
    return ke_cases, ke_audit


def valid_rows(curve):
    return [row for row in curve if row["valid"]]


def literature_event(valid, truth, stream, *, single, sampled=None, g_mag=None, g_edges=CALIBRATION_G_EDGES):
    """Choose one independently timed primary eclipse actually observed by Gaia."""
    if truth is None:
        return None
    meta, has_window = literature_window_policy(truth, g_mag=g_mag, g_edges=g_edges)
    if not has_window:
        raise ValueError(
            f"Invalid independent literature eclipse ephemeris: {meta['truth_catalogue']} rows are presence-only"
        )
    ref, period, duration = (truth[name] for name in ("primary_time_gaia", "period_days", "duration_days"))
    reference = truth["reference"]
    if (not all(finite(value) for value in (ref, period, duration)) or not 0 < duration < period
            or not isinstance(reference, str) or not reference.strip()):
        raise ValueError("Invalid independent literature eclipse ephemeris")
    cmin, cmax = truth.get("valid_cycle_min"), truth.get("valid_cycle_max")
    cycles = defaultdict(list)
    for row in valid:
        time = row["g_time"]
        cycle = round((time - ref) / period)
        if cmin is not None and not (int(cmin) <= cycle <= int(cmax)):
            continue
        center = ref + cycle * period
        if abs(time - center) <= duration / 2:
            cycles[cycle].append(row)
    if sampled is not None:
        cycles = {cycle: marks for cycle, marks in cycles.items() if sampled(ref + cycle * period, duration)}
    if not cycles:
        return None
    cycle = sorted(cycles)[int(stream.integers(len(cycles)))]
    center = ref + cycle * period
    marks = cycles[cycle]
    if single:
        marks = [marks[int(stream.integers(len(marks)))]]
    return tuple(row["transit_id"] for row in marks), center, duration, reference


def af_for(row, af):
    return rules.af_arrays(af.get((row["source_id"], row["transit_id"])), row["phot_ccd_proc_flags"])


def af_quality(row, af):
    meta = af.get((row["source_id"], row["transit_id"]), {})
    return rules.af_measurements(row["transit_id"], af_for(row, af),
                                 rules.transit_acq_flags(row, meta), meta.get("af2_ac"))


def k5_artefact_ccds(row, af, arrays=None):
    """Use the same causal exclusions for choosing CCDs and propagating a dip to G."""
    meta = af.get((row["source_id"], row["transit_id"]), {})
    if arrays is None:
        arrays = af_for(row, af)
    keep, _ = rules.af_measurements(row["transit_id"], arrays,
                                    rules.transit_acq_flags(row, meta), meta.get("af2_ac"))
    return [i for i in keep if rules.positive(arrays[0][i])]


def clean_k5_null(staged, gaps, sid, row):
    """Screen the inputs without testing the dip or either CCD minimum."""
    if (config.ccd_row(row["transit_id"]) not in rules.CCD_ROWS
            or transit_mask(staged, gaps, sid, row)[0] != rules.PASSED):
        return False
    keep, quality = af_quality(row, staged.af)
    return bool(keep and not (quality["causal_exclusions"] or quality["unknown_af_ccds"]
                              or quality["af_truncated"] or quality["af_trimmed"]))


def transit_mask(staged, gaps, sid, row):
    return rules.transit_mask(row, gaps, staged.sources[sid]["phot_g_mean_mag"],
                              af=staged.af.get((sid, row["transit_id"])))


def archive_times(rows):
    scales = defaultdict(list)
    for i, row in enumerate(rows):
        scales[row["time_scale"]].append(i)
    times = np.empty(len(rows))
    for scale, ix in scales.items():
        times[ix] = archive_schema.gaia_time([rows[i]["time"] for i in ix], scale,
                                             [rows[i]["time_offset_jd"] for i in ix])
    return times


def archive_points(rows):
    grouped = defaultdict(list)
    for time, row in zip(archive_times(rows), rows, strict=True):
        if not row["quality_mask"] or not finite(row["error"]) or row["error"] <= 0:
            continue
        flux, mag, error = (row[name] for name in ("flux", "mag", "error"))
        if finite(flux) and flux > 0:
            fractional = error / flux
        elif finite(mag):
            fractional = error * math.log(10) / 2.5
        else:
            continue
        key = tuple(row[name] for name in ("data_release", "field_id", "instrument_band", "photometry_id",
                                          "flux_unit", "aperture_radius_arcsec", "pixel_scale_arcsec"))
        grouped[key].append((time, fractional))
    for points in grouped.values():
        points.sort()
    return grouped


def valid_coverage(window):
    start, end = window["start_gaia"], window["end_gaia"]
    return finite(start) and finite(end) and start <= end


def detectable(groups, coverage, center, duration, depth=None):
    """Require usable samples around the event in one covered series.

    Fictitious events also require the fixed input SNR at the design depth.
    """
    lo, hi = center - duration / 2, center + duration / 2
    min_inside = 1 if depth is None else KA_MIN_POINTS
    for key, points in groups.items():
        for window in coverage:
            if key[:3] != tuple(window[name] for name in ("data_release", "field_id", "instrument_band")):
                continue
            if not valid_coverage(window) or not window["start_gaia"] <= lo <= hi <= window["end_gaia"]:
                continue
            if window.get("photometry_id") not in (None, key[3]):
                continue
            first = bisect_left(points, (lo, -math.inf))
            last = bisect_right(points, (hi, math.inf))
            if (first and last < len(points) and last - first >= min_inside
                    and points[first - 1][0] >= window["start_gaia"] and points[last][0] <= window["end_gaia"]):
                inside = last - first if depth is None else sum(
                    depth >= KA_MIN_POINT_SIGMA * error for _, error in points[first:last])
                if inside >= min_inside:
                    return True
    return False


def archive_screen(data, sid, *, historical=False):
    coverage = tuple(row for row in data.coverage.get(sid, ())
                     if historical or row.get("contemporaneous") is not False)
    if not coverage:
        return None
    groups = archive_points(data.measurements.get(sid, ()))
    return ArchiveScreen(groups, coverage) if groups else None


@dataclass(frozen=True)
class ArchiveScreen:
    groups: dict
    coverage: tuple

    def __call__(self, center, duration, depth=None):
        return detectable(self.groups, self.coverage, center, duration, depth)

    def center(self, stream, duration, *, depth=None):
        # A historical light curve need not overlap the Gaia mission.
        times = {time for points in self.groups.values() for time, _ in points}
        times = sorted(times)
        for i in stream.permutation(len(times)):
            if self(times[i], duration, depth):
                return times[i]
        return None


def choose(staged, design, test, survey, cohort, sid, mag, valid, background, *, archive_screens=None,
           skipped_by_bin=None):
    stream = rng(design["seed"], test, survey, cohort, sid)
    if not in_design_range(mag):
        return None
    historical = test == "KA" and survey in KA_ANY_TIME_ONLY_SURVEYS
    if historical and cohort in (REAL, DEPTH):
        # No independent real-eclipse clock is staged for either historical survey.
        return None
    is_eb = sid in staged.ephemerides and sid in staged.literature
    if cohort in (REAL, DEPTH):
        if not is_eb:
            return None
        truth = staged.literature[sid]
        meta, has_window = literature_window_policy(truth, g_mag=mag, g_edges=design["g_edges"])
        if not has_window:
            if skipped_by_bin is not None:
                bin_ = g_bin(design["g_edges"], mag)
                reason = _PRESENCE_ONLY_REASONS.get(meta["truth_catalogue"])
                if bin_ is not None and reason is not None:
                    skipped_by_bin[(bin_, reason)] += 1
            return None
        sampled = None
        if test == "KA":
            sampled = (archive_screen(staged.surveys[survey], sid, historical=historical) if archive_screens is None
                       else archive_screens.get(sid))
            if sampled is None:
                return None
        selected = literature_event(
            valid, truth, stream, single=test in ("K4", "KE"), sampled=sampled,
            g_mag=mag, g_edges=design["g_edges"],
        )
        if selected is None:
            return None
        marks, center, duration, reference = selected
        return Case(test, cohort, sid, mag, marks, center, duration, survey=survey, reference=reference,
                    truth_catalogue=meta["truth_catalogue"], truth_type=meta["truth_type"])
    survey_center = None
    if (test, cohort) in PAIRED_WITH_REAL:
        if not is_eb:
            return None
        _, has_window = literature_window_policy(staged.literature[sid], g_mag=mag, g_edges=design["g_edges"])
        if not has_window:
            return None
    elif test == "K1" and cohort == ARTEFACT:
        sig = staged.spurious.get(sid, {}).get("phot_g_scanangle_sig24")
        if len(valid) < K1_MIN_DPAC_VALID_G or not finite(sig) or sig <= K1_SIG24[int(mag > 15)]:
            return None
        with_angles = [row for row in valid if finite(row["scan_pos_angle"])]
        if not with_angles:
            return None
        row = min(with_angles, key=lambda row: (row["g_flux"], row["transit_id"]))
        return Case(test, cohort, sid, mag, (row["transit_id"],), row["g_time"])
    elif staged.sources[sid]["phot_variable_flag"] != "NON_VARIABLE" or sid in staged.ephemerides:
        return None

    # Keep the seeded placement stream stable. Only persist design values the case uses.
    depth = inject.sample_depth(design["depths"], stream)
    durations = design["ka_historical_durations_days"][survey] if historical else design["durations_days"]
    duration = float(stream.choice(durations))
    eligible = valid
    k5_null = test == "K5" and cohort == NULL
    if test == "KA":
        sampled = (archive_screen(staged.surveys[survey], sid, historical=historical) if archive_screens is None
                   else archive_screens.get(sid))
        if sampled is None:
            return None
        # Use the same input-only admission for all fictitious events, including the no-injection null.
        if historical:
            survey_center = sampled.center(stream, duration, depth=depth)
            if survey_center is None:
                return None
        else:
            eligible = [row for row in valid if sampled(row["g_time"], duration, depth)]
    if test == "K5" and cohort == ARTEFACT:
        # Leave enough untouched CCDs for the lower K5 trial even after two are dimmed.
        eligible = [row for row in valid if len(k5_artefact_ccds(row, staged.af)) >=
                    config.AF_MIN_CCDS_ALTERNATIVE[config.ccd_row(row["transit_id"]) == rules.AF_ROW_WITHOUT_AF9] + 2]
    elif k5_null:
        eligible = [row for row in valid if clean_k5_null(staged, background.gaps, sid, row)]
    if not eligible:
        return None
    sync = ()
    if test == "K4" and cohort == ARTEFACT:
        for i in stream.permutation(len(eligible)):
            row = eligible[i]
            sync = background.coincident(row["g_time"], sid)
            if len(sync) >= config.CLUSTER_MIN_N:
                break
        else:
            return None
    else:
        row = eligible[int(stream.integers(len(eligible)))]
    time, tid = row["g_time"], row["transit_id"]
    marks = (tid,)
    windowed_injection = cohort == INJECTED and test not in ("K4", "KE")
    if windowed_injection:
        marks = tuple(r["transit_id"] for r in valid if abs(r["g_time"] - time) <= duration / 2)
    ccds = ()
    if test == "K5" and cohort == ARTEFACT:
        ccds = tuple(sorted(map(int, stream.choice(k5_artefact_ccds(row, staged.af),
                                                  int(stream.integers(1, 3)), replace=False))))
    if not (test == "KA" or cohort == INJECTED or k5_null or (cohort == ARTEFACT and test in ("K5", "K6"))):
        depth = None
    if not (test == "KA" or windowed_injection):
        duration = None
    return Case(test, cohort, sid, mag, marks, time, duration, depth, survey, ccds, sync,
                survey_center=survey_center)


@dataclass
class Background:
    context: tuple
    ids: tuple
    marks: dict
    curves: dict
    gaps: rules.PhotoGaps
    opportunities: dict
    intervals: dict

    @classmethod
    def build(cls, staged, design):
        eligible = []
        gaps = rules.PhotoGaps(staged.gaps, staged.gap_unit)
        for sid, source in sorted(staged.sources.items()):
            if sid in staged.excluded:
                continue
            valid = [row for row in valid_rows(staged.lightcurves.get(sid, ()))
                     if transit_mask(staged, gaps, sid, row)[0] != rules.FAILED]
            if not valid or source["phot_variable_flag"] != "NON_VARIABLE" or sid in staged.ephemerides:
                continue
            row = valid[int(rng(design["seed"], "K4", "background", sid).integers(len(valid)))]
            eligible.append(Case("K4", "background", sid, source["phot_g_mean_mag"],
                                 (row["transit_id"],), row["g_time"]))
        selected, audit = draw(staged, design, "K4", None, "background", eligible)
        ids = tuple(case.sid for case in selected)
        curves = {sid: [row for row in valid_rows(staged.lightcurves[sid])
                        if transit_mask(staged, gaps, sid, row)[0] != rules.FAILED] for sid in ids}
        marks = {case.sid: [dict(next(row for row in curves[case.sid]
                                     if row["transit_id"] == case.marks[0]), scan_index=1)] for case in selected}
        opportunities = {sid: rules.cluster_opportunities(rows) for sid, rows in curves.items()}
        intervals = {(sid, row["transit_id"]): transit_mask(staged, gaps, sid, row)
                     for sid, rows in curves.items() for row in rows}
        return cls(rules.cluster_context(ids, marks, curves, staged.sources), ids, marks, curves, gaps,
                   opportunities, intervals), audit

    def coincident(self, time, sid):
        """One observed valid transit per other source in a fixed injection window."""
        times, labels = self.context[-1]
        lo = times.searchsorted(time - K4_INJECTION_WINDOW_DAYS)
        hi = times.searchsorted(time + K4_INJECTION_WINDOW_DAYS, side="right")
        closest = {}
        for t, i in zip(times[lo:hi], labels[lo:hi], strict=True):
            if self.ids[i] != sid:
                closest[i] = min(closest.get(i, t), t, key=lambda x: (abs(x - time), x))
        return tuple(sorted((t, i) for i, t in closest.items()))

    def for_case(self, case):
        marked = self.marks.copy()
        for time, i in case.sync:
            sid = self.ids[i]
            row = next(row for row in self.curves[sid] if row["g_time"] == time)
            marked[sid] = [dict(row, scan_index=1)]
        return marked

    def fit(self, case, positions, scorer):
        marked = self.for_case(case)
        intervals = {(sid, row["transit_id"]): self.intervals[sid, row["transit_id"]]
                     for sid, rows in marked.items() for row in rows}
        references = []
        scorer.fit_clustering(marked, self.opportunities, positions, intervals, round_references=references)
        return references


def deferred_audit_summary(audit):
    """Validate draw audit rows and collect per-test NOT_CALIBRATED bins (D11-A, K-a 3).

    Preregistered rules (docs/CALIBRATION_PLAN.md, D11-A and K-a 3, lines 515-525):
    - "one missing case in a bin cohort still marks that bin NOT_CALIBRATED"
    - "where supply is below demand, the affected test and bin are reported NOT_CALIBRATED without lowering demand"
    Raises ValueError only when no list key has any OK bin, or when the audit itself is inconsistent.
    """
    if not isinstance(audit, dict):
        raise ValueError("Inconsistent selection audit: expected a mapping")
    list_keys = 0
    any_ok_bin = False
    short_by_test = {}
    for key, value in audit.items():
        if not isinstance(value, list):
            if not isinstance(value, dict):
                raise ValueError(f"Inconsistent selection audit entry for {key!r}")
            continue
        list_keys += 1
        test = key.split("/", 1)[0]
        if test not in COHORTS:
            raise ValueError(f"Inconsistent selection audit key {key!r}: unknown test {test!r}")
        short_by_test.setdefault(test, set())
        seen_bins = set()
        for row in value:
            if not isinstance(row, dict):
                raise ValueError(f"Inconsistent selection audit row in {key!r}: expected dict")
            missing = {"g_bin", "requested", "drawn", "eligible_pool", "draw_status"} - row.keys()
            if missing:
                raise ValueError(f"Inconsistent selection audit row in {key!r}: missing {sorted(missing)}")
            b, req, drawn, elig, status = (
                row["g_bin"], row["requested"], row["drawn"], row["eligible_pool"], row["draw_status"],
            )
            # technical: g_bin >= 1 and counts >= 0 are definitional index/count checks; they can only raise.
            if (type(b) is not int or b < 1 or b in seen_bins
                    or any(type(v) is not int or v < 0 for v in (req, drawn, elig))):
                raise ValueError(f"Inconsistent selection audit counts in {key!r}: {row!r}")
            seen_bins.add(b)
            if status == "OK":
                if drawn != req or elig < req:
                    raise ValueError(
                        f"Inconsistent OK audit row in {key!r} G bin {b}: "
                        f"requested={req}, drawn={drawn}, eligible_pool={elig}"
                    )
                if drawn > 0:
                    any_ok_bin = True
            elif status == "SUPPLY_SHORTFALL":
                if req <= 0 or elig >= req or drawn != 0:
                    raise ValueError(
                        f"Inconsistent SUPPLY_SHORTFALL audit row in {key!r} G bin {b}: "
                        f"requested={req}, drawn={drawn}, eligible_pool={elig}"
                    )
                if "calibration_status" in row and row["calibration_status"] != config.NOT_CALIBRATED:
                    raise ValueError(
                        f"Inconsistent calibration_status {row['calibration_status']!r} in {key!r} G bin {b}"
                    )
                short_by_test[test].add(b)
            else:
                raise ValueError(f"Inconsistent draw_status {status!r} in {key!r} G bin {b}")
            if "by_truth_catalogue" in row:
                split = row["by_truth_catalogue"]
                if (not isinstance(split, dict) or set(split) != set(PRODUCTION_CATALOGUES_D11B)
                        or any(not isinstance(split[c], dict) for c in PRODUCTION_CATALOGUES_D11B)):
                    raise ValueError(f"Inconsistent by_truth_catalogue in {key!r} G bin {b}")
                cat_elig = {c: split[c].get("eligible_pool") for c in PRODUCTION_CATALOGUES_D11B}
                cat_drawn = {c: split[c].get("drawn") for c in PRODUCTION_CATALOGUES_D11B}
                if (any(type(v) is not int or v < 0 for v in (*cat_elig.values(), *cat_drawn.values()))
                        or sum(cat_elig.values()) != elig
                        or sum(cat_drawn.values()) != drawn
                        or any(cat_drawn[c] > cat_elig[c] for c in PRODUCTION_CATALOGUES_D11B)):
                    raise ValueError(f"Inconsistent by_truth_catalogue totals in {key!r} G bin {b}")
                for c in PRODUCTION_CATALOGUES_D11B:
                    if c == "ztf" and cat_elig[c] == 0:
                        if (split[c].get("requested") != 0
                                or split[c].get("draw_status") != ZTF_PRESENCE_ONLY_DRAW_STATUS):
                            raise ValueError(f"Inconsistent by_truth_catalogue totals in {key!r} G bin {b}")
                    elif split[c].get("bin_requested") != req or split[c].get("bin_draw_status") != status:
                        raise ValueError(f"Inconsistent by_truth_catalogue totals in {key!r} G bin {b}")
    if list_keys == 0 or not any_ok_bin:
        raise ValueError("No calibration cohort list key has any OK G bin")
    return {test: sorted(bins) for test, bins in sorted(short_by_test.items())}


def build(staged, design, *, coverage_policy=None, coverage_report=None, defer_magnitude=False):
    require_complete_literature(staged.literature_catalogues_missing, staged.literature_status)
    if coverage_policy is not None:
        if defer_magnitude:
            raise ValueError("Cannot both apply and defer magnitude coverage")
        if (not isinstance(coverage_policy, dict) or coverage_policy.get("rule") != MAGNITUDE_RULE
                or coverage_report is None):
            raise ValueError("Magnitude coverage requires the approved literature rule")
        try:
            canonical_date(coverage_policy.get("owner_approval"))
        except ValueError as exc:
            raise ValueError("Magnitude coverage requires separate dated owner approval") from exc
    for survey in staged.surveys:
        if (reason := ka_reason(survey)) is not None:
            raise ValueError(f"KA/{survey} is NOT_RUN: {reason}")
    audit = {}
    background, audit["K4/background"] = Background.build(staged, design)
    all_cases = []
    for test in PLANS:
        limited = test in G_TESTS and coverage_policy is not None
        if defer_magnitude and test in G_TESTS:
            audit[test] = dict(status="PENDING_MAGNITUDE_APPROVAL")
            continue
        if test == "KE":
            ke_cases, ke_audit = build_ke(staged, design, background=background)
            all_cases.extend(ke_cases)
            audit.update(ke_audit)
            continue
        for survey in ((survey for survey in design["surveys"] if survey in staged.surveys)
                       if test == "KA" else (None,)):
            real, shuffle_sources = [], []
            profile = g_profile(staged, design)
            covered_by_bin = None
            archive_screens = (None if survey is None else {
                sid: archive_screen(staged.surveys[survey], sid, historical=survey in KA_ANY_TIME_ONLY_SURVEYS)
                for sid in staged.surveys[survey].measurements if sid not in staged.excluded
            })
            for cohort in COHORTS[test]:
                if survey in KA_ANY_TIME_ONLY_SURVEYS and cohort == REAL:
                    audit[f"KA/{survey}/{REAL}"] = dict(
                        status="NOT_RUN", reason="Historical KA cannot use this literature ephemeris.")
                    continue
                paired = (test, cohort) in PAIRED_WITH_REAL
                sid_list = [case.sid for case in shuffle_sources] if paired else sorted(staged.sources)
                skipped = Counter() if cohort in (REAL, DEPTH) else None
                pool = []
                for sid in sid_list:
                    if sid in staged.excluded:
                        continue
                    valid = valid_rows(staged.lightcurves.get(sid, ()))
                    if test == "K4":
                        valid = [row for row in valid
                                 if transit_mask(staged, background.gaps, sid, row)[0] != rules.FAILED]
                    if valid:
                        case = choose(staged, design, test, survey, cohort, sid,
                                      staged.sources[sid]["phot_g_mean_mag"], valid, background,
                                      archive_screens=archive_screens, skipped_by_bin=skipped)
                        if case is not None:
                            pool.append(case)
                key = "/".join(filter(None, (test, survey, cohort)))
                if test == "K4" and cohort == REAL:
                    selected, shuffle_sources, audit[key], extra_aud = _k4_draw_bins(
                        staged, design, pool, profile, limited=limited, skipped_by_bin=skipped)
                    audit["K4/extra_shuffle_parents" if limited else "K4/shuffle_parents"] = extra_aud
                else:
                    selected, audit[key] = draw(
                        staged, design, test, survey, cohort, pool, profile=profile,
                        covered_max_g=covered_by_bin if limited and cohort != REAL else None,
                        skipped_by_bin=skipped)
                if cohort == REAL:
                    real = selected
                    if limited:
                        report_bins = list(design_bins(design)) if is_per_bin_design(design) else sorted(profile)
                        real_by_bin = {b: g_range(c.mag for c in real if g_bin(design["g_edges"], c.mag) == b)
                                       for b in report_bins}
                        covered_by_bin = {b: real_by_bin[b]["max_g"] for b in report_bins}
                        retained = [row["g_bin"] for row in audit[key] if row["draw_status"] == "OK" and row["drawn"] > 0]
                        extent = g_range(c.mag for c in real)
                        coverage_report[test] = dict(
                            real_eclipse_cohort=extent, covered_max_g=extent["max_g"],
                            covered_max_g_by_bin={str(b): v for b, v in covered_by_bin.items()},
                            real_eclipse_cohort_by_bin={str(b): v for b, v in real_by_bin.items()},
                            draw_status_by_bin={str(row["g_bin"]): row["draw_status"] for row in audit[key]},
                            status="COVERED" if retained else "NOT_CALIBRATED",
                            retained_g_bins=retained, profile_g_bins=sorted(profile),
                        )
                        if not retained:
                            break
                all_cases.extend(selected)
    if defer_magnitude:
        # Preregistered rules (docs/CALIBRATION_PLAN.md, D11-A and K-a 3, lines 515-525):
        # "one missing case in a bin cohort still marks that bin NOT_CALIBRATED" and
        # "where supply is below demand, the affected test and bin are reported NOT_CALIBRATED without lowering demand".
        not_calibrated = deferred_audit_summary(audit)
        for rows in audit.values():
            if isinstance(rows, list):
                for row in rows:
                    if row["draw_status"] == "SUPPLY_SHORTFALL":
                        row["calibration_status"] = config.NOT_CALIBRATED
        audit["not_calibrated_bins"] = not_calibrated
    return all_cases, background, audit


def multiply(row, bands, depth):
    """Modify flux only, retaining the uncertainties and all measured flags."""
    for band in bands:
        key = f"{band}_flux"
        if finite(row[key]):
            row[key] *= 1 - depth


def photometry(case, staged, gaps=None):
    curve = [dict(row) for row in staged.lightcurves[case.sid]]
    marked = set(case.marks)
    marked_times = [row["g_time"] for row in curve if row["transit_id"] in marked]
    if gaps is None:
        gaps = rules.PhotoGaps(staged.gaps, staged.gap_unit)
    masked = {row["transit_id"] for row in curve if row["valid"] and
              transit_mask(staged, gaps, case.sid, row)[0] == rules.FAILED}
    af_rows = {}
    k5_null = case.test == "K5" and case.cohort == NULL
    for row in curve:
        tid = row["transit_id"]
        row["marked"] = tid in marked
        row["baseline"] = row["valid"] and tid not in masked and all(
            abs(row["g_time"] - time) > config.BASELINE_GUARD_D for time in marked_times)
        if case.test == "K5":
            flux, error, *flags = af_for(row, staged.af)
            if row["marked"] and case.cohort == ARTEFACT:
                usable = k5_artefact_ccds(row, staged.af, (flux, error, *flags))
                if not case.ccds or not set(case.ccds) <= set(usable):
                    raise ValueError("K5 artefact CCDs must have positive, causally clean flux")
                original, _ = rules.weighted_mean(flux[usable], error[usable])
                flux[list(case.ccds)] *= 1 - case.depth
                reduced, _ = rules.weighted_mean(flux[usable], error[usable])
                row["g_flux"] *= reduced / original
            elif row["marked"] and case.cohort in (INJECTED, NULL):
                flux *= 1 - case.depth
            af_rows[tid] = (flux, error, *flags)
        if row["marked"] and case.cohort == INJECTED:
            multiply(row, BANDS, case.depth)
        elif row["marked"] and k5_null:
            multiply(row, ("g",), case.depth)
        elif row["marked"] and case.cohort == ARTEFACT and case.test in ("K6", "KA"):
            multiply(row, ("g",), case.depth)
    observed = [row for row in curve if row["marked"]]
    if len(observed) != len(marked) or not all(row["valid"] for row in observed):
        raise ValueError("Case marks must refer to valid observed transits")
    reasons = []
    depth = events.depth_values(curve, observed, reasons, masked=masked)
    return curve, observed, af_rows, depth


def survey_photometry(case, rows):
    """Inject in flux space even when a staged measurement is in magnitudes."""
    if case.cohort != INJECTED:
        return rows
    result = []
    center = case.center if case.survey_center is None else case.survey_center
    for time, raw in zip(archive_times(rows), rows, strict=True):
        row = dict(raw)
        if row["quality_mask"] and abs(time - center) <= case.duration / 2:
            if finite(row["flux"]) and row["flux"] > 0:
                row["flux"] *= 1 - case.depth
            if finite(row["mag"]):
                row["mag"] -= 2.5 * math.log10(1 - case.depth)
        result.append(row)
    return result
