"""Batch archival checks, stable source sharding and row-level provenance."""

from collections import Counter, defaultdict
from dataclasses import dataclass
import hashlib
import json
import math
import os

import pyarrow as pa

from cat1 import config
from . import match, schema as s
from .adapters.base import fetch_checked

EVENTS = pa.schema(s.fields(
    (("source_id", s.I), ("event_id", s.S), ("marked_times_gaia", pa.list_(s.F))),
    (("ra", s.F), ("dec", s.F), ("depth", s.F), ("duration_days", s.F), ("sign", s.S),
     ("duration_bounds_days", pa.list_(s.F))),
))
KEY = (("source_id", s.I), ("event_id", s.S), ("survey", s.S))
SURVEY_SUMMARY = (("survey_outcome", s.S), ("survey_reason", s.S), ("footprint_status", s.S),
                  ("total_epochs", s.I), ("accepted_epochs", s.I), ("target_magnitude_status", s.S))
SURVEY_SPANS = (("first_observed_gaia", s.F), ("last_observed_gaia", s.F), ("observed_span_days", s.F),
                ("accepted_span_days", s.F), ("min_detectable_diluted_depth", s.F))
MAGNITUDE_RANGES = pa.list_(pa.struct(s.fields(
    (("data_release", s.S), ("field_id", s.S), ("instrument_band", s.S), ("start_gaia", s.F),
     ("end_gaia", s.F), ("magnitude_status", s.S)),
    (*s.COVERAGE_MAG_FIELDS, *s.COVERAGE_SCOPE_FIELDS),
)))
RESULTS = pa.schema(s.fields(
    (*KEY, ("coverage_status", s.S), ("outcome", s.S), ("reason", s.S),
     ("match_blocked_by_rule", s.B), ("rule_version", s.S), ("rule_sha256", s.S), ("evidence_json", s.S),
     *SURVEY_SUMMARY),
    (("data_release", s.S), ("field_id", s.S), ("instrument_band", s.S), ("photometry_id", s.S),
     *SURVEY_SPANS, ("survey_magnitude_ranges", MAGNITUDE_RANGES)),
))
PROVENANCE = pa.schema(s.fields((*KEY, ("role", s.S), *s.PROVENANCE_FIELDS), (("photometry_rows", s.I),)))


def shard_index(source_id, count):
    if type(count) is not int or count < 1:
        raise ValueError("Require SHARD_COUNT >= 1")
    value = s.source_id(source_id)
    digest = hashlib.sha256(value.to_bytes(8, "big", signed=True)).digest()
    return int.from_bytes(digest[:8], "big") % count


@dataclass(frozen=True)
class Shard:
    index: int
    count: int

    def __post_init__(self):
        if (type(self.index) is not int or type(self.count) is not int
                or not 1 <= self.count or not 0 <= self.index < self.count):
            raise ValueError("Require 0 <= SHARD_INDEX < SHARD_COUNT")

    def includes(self, source_id):
        return shard_index(source_id, self.count) == self.index

    @classmethod
    def from_env(cls, env=None):
        env = os.environ if env is None else env
        if ("SHARD_INDEX" in env) != ("SHARD_COUNT" in env):
            raise ValueError("Set both SHARD_INDEX and SHARD_COUNT")
        return cls(int(env.get("SHARD_INDEX", "0")), int(env.get("SHARD_COUNT", "1")))


def select_targets(table, shard):
    seen, coordinates, targets = set(), {}, []
    legacy = EVENTS.remove(EVENTS.get_field_index("duration_bounds_days"))
    if table.schema == legacy:
        table = pa.Table.from_arrays([*table.columns, pa.nulls(table.num_rows, EVENTS.field("duration_bounds_days").type)],
                                     schema=EVENTS)
    for row in s.checked(table, EVENTS).to_pylist():
        target = match.Target(**row)
        key = target.source_id, target.event_id
        if key in seen:
            raise ValueError(f"Duplicate archival candidate event {key}")
        seen.add(key)
        if coordinates.setdefault(target.source_id, (target.ra, target.dec)) != (target.ra, target.dec):
            raise ValueError("Inconsistent Gaia coordinates across events of one source")
        if shard.includes(target.source_id):
            targets.append(target)
    return sorted(targets, key=lambda target: (target.source_id, target.event_id))


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def measurement_provenance(key, inputs, curve):
    for role, record in inputs:
        s.provenance(record)
        yield dict(key, role=role, **record)
    names = tuple(name for name, _ in s.PROVENANCE_FIELDS)
    for path, count in sorted(Counter(tuple(row[name] for name in names) for row in curve).items()):
        yield dict(key, role="survey_measurements", photometry_rows=count, **dict(zip(names, path, strict=True)))


def analyze(targets, registry, fields=None, *, inputs=None, diagnostics=None):
    """Fetch once per survey per shard, with no calls inside the event scorer."""
    if any(adapter.survey.lower() in config.ARCHIVAL_DESCRIPTIVE_ONLY for adapter in registry):
        raise ValueError("A descriptive-only survey cannot enter archival scoring")
    rule = config.ARCHIVAL_RULE
    configured = match.validate_rule(rule)
    rule_sha = match.rule_digest(rule)
    fields = {} if fields is None else fields
    inputs = {} if inputs is None else inputs
    diagnostics = {} if diagnostics is None else diagnostics
    if not len(registry):
        raise ValueError("No archival surveys are registered")
    if rule["status"] != match.PROPOSED:
        for adapter in registry:
            match.require_approved(rule, adapter.survey)
    results, origins = [], []
    targets = sorted(targets, key=lambda target: (target.source_id, target.event_id))
    for adapter in registry:
        policy = adapter.policy
        survey_diagnostics = diagnostics.get(adapter.survey)
        # A survey fetches once for each unique source, even with multiple events.
        eligible = {target.source_id: target for target in targets if target.ra is not None}
        windows = {sid: adapter.coverage(t.ra, t.dec) for sid, t in eligible.items()}
        requested = [t for sid, t in eligible.items() if windows[sid]]
        table, _ = fetch_checked(adapter, requested) if requested else (s.light_curve(()), set())
        by_source = defaultdict(list)
        for row in table.to_pylist():
            by_source[row["source_id"]].append(row)
        previous_source = None
        for target in targets:
            curve = by_source[target.source_id]
            key = dict(source_id=target.source_id, event_id=target.event_id, survey=adapter.survey)
            known = windows.get(target.source_id)
            if target.source_id != previous_source:
                context = match.prepare_survey(known, curve, fields.get(target.source_id), rule, configured,
                                               n_surveys=len(registry), require_comparison=policy.require_comparison,
                                               gaia_g_bounds_flux=policy.gaia_g_bounds_flux,
                                               shared_visit_baseline=policy.shared_visit_baseline,
                                               survey_name=adapter.survey)
                previous_source = target.source_id
            extra = None if survey_diagnostics is None else survey_diagnostics[target.source_id, target.event_id]
            allowance = policy.timing_uncertainty_seconds
            verdict = match.evaluate_event(
                target, context, rule, configured,
                same_time=policy.same_time and allowance is not None,
                timing_allowance=0.0 if allowance is None else allowance / 86400,
            )
            live = adapter.event_evidence(target, curve, fields.get(target.source_id), rule, verdict)
            if target.ra is None:
                reason_key = "unrestricted_reason" if verdict["outcome"] == config.NOT_CALIBRATED else "reason"
                verdict[reason_key] = "missing Gaia target position"
            chosen = {} if verdict["selected"] is None else verdict["trials"][verdict["selected"]]
            survey = verdict["survey_search"]
            if verdict["outcome"] not in match.ARCHIVAL_OUTCOME_STATUSES or survey["outcome"] not in match.SURVEY_OUTCOME_STATUSES:
                raise ValueError("Invalid archival event or survey outcome")
            inventory = (None if known is None else [dict(vars(w), magnitude_status=w.magnitude_status)
                                                     for w in sorted(set(known))])
            evidence = dict(gaia_marked_times=target.marked_times_gaia, gaia_depth=target.depth,
                            gaia_duration_days=target.duration_days, gaia_duration_bounds_days=target.duration_bounds_days,
                            gaia_sign=target.sign,
                            coverage_windows=inventory, survey_search=survey,
                            selected_trial=verdict["selected"], trials=verdict["trials"])
            if verdict["outcome"] == config.NOT_CALIBRATED:
                evidence.update({name: verdict[name] for name in (
                    "unrestricted_outcome", "unrestricted_reason", "design_min_g", "design_max_g")})
            if extra is not None or live is not None:
                evidence["survey_diagnostics"] = extra if extra is not None else live
                if extra is not None and live is not None:
                    evidence["adapter_diagnostics"] = live
            results.append(dict(key, **{k: verdict[k] for k in ("coverage_status", "outcome", "reason",
                                                                "match_blocked_by_rule")},
                                **{k: chosen.get(k) for k in ("data_release", "field_id", "instrument_band",
                                                              "photometry_id")},
                                **{name: survey[name] for name, _ in (*SURVEY_SUMMARY[2:], *SURVEY_SPANS)},
                                survey_outcome=survey["outcome"], survey_reason=survey["reason"],
                                survey_magnitude_ranges=inventory,
                                rule_version=rule["version"], rule_sha256=rule_sha, evidence_json=encode(evidence)))
            origins.extend(measurement_provenance(key, inputs.get(adapter.survey, ()), curve))
    return pa.Table.from_pylist(results, schema=RESULTS), pa.Table.from_pylist(origins, schema=PROVENANCE)


def catalogue_periodic_adjustments(results, source_ids):
    """Apply Benjamini-Yekutieli to one p-value per source after merging all shards.

    The caller must verify the shard receipts and supply the full frozen roster.
    This does not change any per-event or per-survey outcome.
    """
    roster = {s.source_id(sid) for sid in source_ids}
    columns = ("source_id", "survey", "rule_sha256", "evidence_json")
    rows = s.checked(results, RESULTS).select(columns).to_pylist()
    surveys = {row["survey"] for row in rows}
    if any(name.lower() in config.ARCHIVAL_DESCRIPTIVE_ONLY for name in surveys):
        raise ValueError("A descriptive-only survey cannot enter archival period correction")
    if {row["source_id"] for row in rows} != roster or len({row["rule_sha256"] for row in rows}) > 1:
        raise ValueError("Catalogue period correction requires the full source roster and one archival rule")
    source_p = dict.fromkeys(roster, 1.0)
    seen = {}
    for row in rows:
        sid = row["source_id"]
        wide = json.loads(row["evidence_json"])["survey_search"]
        if wide["n_surveys_in_family"] != len(surveys):
            raise ValueError("Catalogue period correction requires the full registered survey family")
        values = [period["star_adjusted_false_alarm_probability"] for series in wide["series"]
                  if (period := series["periodic"]) and "star_adjusted_false_alarm_probability" in period]
        if not all(s.positive(p) and p <= 1 for p in values):
            raise ValueError("Invalid star-adjusted archival false-alarm probability")
        best = min(values, default=1.0)
        if seen.setdefault((sid, row["survey"]), best) != best:
            raise ValueError("Inconsistent period evidence across events of one source and survey")
        source_p[sid] = min(source_p[sid], best)
    count = len(roster)
    if len(seen) != count * len(surveys):
        raise ValueError("Missing source-survey rows for catalogue period correction")

    ordered = sorted(source_p, key=lambda sid: (source_p[sid], sid))
    harmonic = math.fsum(1 / i for i in range(1, count + 1))
    adjusted, q = {}, 1.0
    for rank in range(count, 0, -1):
        sid = ordered[rank - 1]
        p = source_p[sid]
        q = min(q, p * count * harmonic / rank)
        adjusted[sid] = dict(star_false_alarm_probability=p, catalogue_adjusted_false_alarm_probability=q)
    return adjusted
