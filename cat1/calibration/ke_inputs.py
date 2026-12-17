"""The KE trust boundary. Transport pins never substitute for the approved plan."""

from collections import Counter
from contextlib import contextmanager
from dataclasses import InitVar, dataclass
import hashlib
import math
from types import MappingProxyType

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from cat1 import config
from .scope import (
    KEActivity, _ISSUED, _ISSUED_STATE, _TOKEN, _attest_activity, _issue,
    g_bin, require_g_edges, stamp_g_edges, valid_activity,
)


VERSION = 1
CONTROL = "sources.parquet"
ROSTER = "candidates.parquet"
EB = "eb.parquet"
LITERATURE = "literature.parquet"
PHOT = "phot.parquet"
CASE_INPUT = "ke_cases.json"
CAMPAIGN_INPUTS = ("ke_campaign_events.parquet", "ke_campaign_marks.parquet", "ke_campaign_measurements.parquet")
APPLICATION = "application_gaia.parquet"
RESULTS = ("ke_record.json", "summary.json", "cases.jsonl")
INTEGRATED = (CONTROL, ROSTER, EB, LITERATURE, PHOT)
OPTIONAL = {CASE_INPUT, APPLICATION, *CAMPAIGN_INPUTS}


class KEUnavailable(ValueError):
    def __init__(self, reason, detail, **counts):
        self.reason = reason
        self.counts = counts
        super().__init__(detail)

    def report(self):
        return stamp_g_edges(dict(status=config.NOT_CALIBRATED, reason=self.reason, detail=str(self), **self.counts))


@dataclass(frozen=True)
class AdmittedKE:
    stage: str
    plan_sha256: str
    manifest_sha256: str
    _roles: tuple
    _seal: InitVar[object] = None

    def __post_init__(self, _seal):
        if _seal is not _TOKEN:
            raise TypeError("KE inputs must pass admission")
        _issue(self, (self.stage, self.plan_sha256, self.manifest_sha256, self._roles))

    def lineage(self):
        return dict(version=VERSION, plan_sha256=self.plan_sha256, manifest_sha256=self.manifest_sha256,
                    roles={name: dict(sha256=sha, object=obj, generation=gen)
                           for name, sha, obj, gen in self._roles})


def require_integrated(admitted):
    if (type(admitted) is not AdmittedKE or _ISSUED.get(id(admitted)) is not admitted
            or admitted.stage != "integrated"
            or _ISSUED_STATE[id(admitted)] != (admitted.stage, admitted.plan_sha256, admitted.manifest_sha256, admitted._roles)):
        raise KEUnavailable("PIN_MISSING", "Integrated KE receipt requires admitted inputs")


def approved_records(manifest, *, frozen=None):
    from . import inputs, plan

    frozen = plan.read_plan(plan.PLAN_PATH) if frozen is None else frozen
    pin = frozen.design.get("input_manifest_sha256")
    if not frozen.approval or not isinstance(pin, str) or not inputs.SHA256.fullmatch(pin) or manifest is None:
        raise KEUnavailable("PIN_MISSING", "KE requires the approved plan and its pinned input manifest")
    try:
        # Read once. The existing complete-manifest parser hashes the same bytes it parses.
        raw = manifest.read_bytes()
    except OSError as exc:
        raise KEUnavailable("PIN_MISSING", "KE input manifest is unavailable") from exc
    if hashlib.sha256(raw).hexdigest() != pin:
        raise KEUnavailable("PIN_MISMATCH", "KE manifest differs from the approved plan SHA-256")
    from io import BytesIO

    class Snapshot(BytesIO):
        def read_bytes(self):
            return self.getvalue()

    try:
        records = inputs.manifest(Snapshot(raw), frozen, require_complete=True)
    except ValueError as exc:
        raise KEUnavailable("SCHEMA_INVALID", str(exc)) from exc
    return frozen, records


def verify_pin(path, sha, size=None, *, load=False):
    from .plan import SHA256

    if path is None or not isinstance(sha, str) or not SHA256.fullmatch(sha):
        raise KEUnavailable("PIN_MISSING", "Missing KE role or SHA-256")
    try:
        with path.open("rb") as stream:
            raw = stream.read() if load else None
            if (size is not None and path.stat().st_size != size or
                    (hashlib.sha256(raw) if load else hashlib.file_digest(stream, "sha256")).hexdigest() != sha):
                raise KEUnavailable("PIN_MISMATCH", f"KE SHA-256 or byte count mismatch for {path.name}")
            return raw
    except OSError as exc:
        raise KEUnavailable("PIN_MISSING", f"Unavailable KE input {path.name}") from exc


@contextmanager
def open_pinned(path, sha256):
    """Hash the stream that will be parsed, not a second open of its path."""
    if sha256 is None:
        yield path
        return
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != sha256:
            raise KEUnavailable("PIN_MISMATCH", f"KE SHA-256 mismatch for {path.name}")
        stream.seek(0)
        yield stream


def gaia_magnitudes(path, sha256, ids):
    """Hash and project the same open stream, validating even an empty schema."""
    wanted = pa.array(sorted(set(ids)), type=pa.int64())
    mags, seen = {}, set()
    mag = "phot_g_mean_mag"
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != sha256:
            raise KEUnavailable("PIN_MISMATCH", "GaiaSource G input SHA-256 mismatch")
        stream.seek(0)
        parquet = pq.ParquetFile(stream)
        schema = parquet.schema_arrow
        if schema.names.count("source_id") != 1 or schema.field("source_id").type != pa.int64():
            raise KEUnavailable("SCHEMA_INVALID", "GaiaSource source_id must use signed int64")
        if schema.names.count(mag) != 1 or not pa.types.is_floating(schema.field(mag).type):
            raise KEUnavailable("SCHEMA_INVALID", "GaiaSource input requires floating-point phot_g_mean_mag")
        for batch in parquet.iter_batches(columns=["source_id", mag]):
            if batch["source_id"].null_count or pc.any(pc.less_equal(batch["source_id"], 0)).as_py():
                raise KEUnavailable("SCHEMA_INVALID", "Invalid GaiaSource source_id")
            ids_in_batch = batch["source_id"].to_pylist()
            distinct = set(ids_in_batch)
            if len(distinct) != len(ids_in_batch) or seen & distinct:
                raise KEUnavailable("SCHEMA_INVALID", "Duplicate GaiaSource G for KE control")
            seen.update(distinct)
            selected = batch.filter(pc.is_in(batch["source_id"], value_set=wanted))
            for row in selected.to_pylist():
                sid = row["source_id"]
                value = row[mag]
                mags[sid] = value if value is not None and math.isfinite(value) else None
    return mags


def check_control_g(row, magnitudes):
    sid, claimed = row["source_id"], row.get("phot_g_mean_mag")
    if type(sid) is not int or sid not in magnitudes:
        raise KEUnavailable("SCHEMA_INVALID", "KE control source_id is missing from pinned GaiaSource")
    actual = magnitudes[sid]
    if actual is None and (claimed is None or type(claimed) is float and not math.isfinite(claimed)):
        return None
    if type(claimed) not in (int, float) or claimed != actual:
        raise KEUnavailable("SCHEMA_INVALID", "KE control G does not match pinned GaiaSource")
    return actual


def candidate_roster(path, sha256, size):
    from cat1.novelty_dr4 import read_roster

    with open_pinned(path, sha256) as verified:
        ids = set(read_roster(pq.ParquetFile(verified), False)["source_id"])
    if len(ids) != size:
        raise KEUnavailable("SCHEMA_INVALID", "KE depth calibration requires the full candidate roster")
    return ids


def enrollment(rows, profile, sizes, candidates, *, design=None):
    """Check exact Q1 quotas and identity relationships, without resampling."""
    from cat1.controls import quotas
    from . import cases

    if not profile and not (design is not None and cases.is_per_bin_design(design)):
        raise KEUnavailable("COHORT_SHORTFALL", "No usable non-candidate G reference")
    enrolled = {name: {} for name in sizes}
    for cohort, sid, transit, mag in rows:
        if (cohort not in enrolled or any(type(i) is not int or not 0 < i < 2**63 for i in (sid, transit))
                or sid in candidates or sid in enrolled[cohort]):
            raise KEUnavailable("SCHEMA_INVALID", "Invalid, duplicate or excluded KE enrollee")
        enrolled[cohort][sid] = g_bin(config.CALIBRATION_G_EDGES, mag)
    counts = {name: Counter(enrolled[name].values()) for name in sizes}
    encoded = {name: {str(k): v for k, v in counter.items()} for name, counter in counts.items()}
    for name, size in sizes.items():
        expected = cases.cohort_quotas(design, profile, "KE", name) if design is not None else quotas(profile, size)
        if counts[name] != expected:
            raise KEUnavailable("COHORT_SHORTFALL", f"KE {name} has {dict(counts[name])}, requires {expected}",
                                enrollment=encoded)
    real, artefact, null = (enrolled[k].keys() for k in ("real", "artefact", "null"))
    if real != artefact or real & null or (enrolled.get("depth", {}).keys() & (real | null)):
        raise KEUnavailable("SCHEMA_INVALID", "KE real/shuffle pairing or depth/null disjointness failed")
    return encoded


def required_records(records, names=INTEGRATED):
    if missing := set(names) - records.keys():
        raise KEUnavailable("PIN_MISSING", f"Approved manifest lacks KE roles: {', '.join(sorted(missing))}")
    return records


def admit_ke(manifest, staged, stage):
    """Verify local role bytes against the complete, owner-pinned manifest."""
    frozen, records = approved_records(manifest)
    roles = {
        "integrated": INTEGRATED + (("campaign_exclusion.parquet",) if "campaign_exclusion.parquet" in records else ()),
        "campaign": (CONTROL, ROSTER, EB, *CAMPAIGN_INPUTS),
        "standalone": (*INTEGRATED, CASE_INPUT, *(CAMPAIGN_INPUTS if set(CAMPAIGN_INPUTS) & staged.keys() else ())),
    }[stage]
    pins = []
    required_records(records, roles)
    for name in roles:
        rec = records[name]
        verify_pin(staged.get(name), rec["sha256"], rec["bytes"])
        pins.append((name, rec["sha256"], rec["object"], rec["generation"]))
    return AdmittedKE(stage, frozen.sha256, frozen.design["input_manifest_sha256"], tuple(pins), _TOKEN)


def inputs_bucket():
    from .inputs import BUCKET

    return BUCKET


def role_paths(root, names=INTEGRATED):
    return {name: root / name for name in names}


def integrated_paths(root):
    from .inputs import CAMPAIGN_EXCLUSION

    return role_paths(root, (*INTEGRATED, CAMPAIGN_EXCLUSION))


def output_chain(admitted, digests, profile, enrolled):
    require_integrated(admitted)
    return admitted.lineage() | dict(cases_sha256=digests["cases.jsonl"], profile=profile, enrollment=enrolled)


def phase_rates(outcomes, *, wilson):
    from cat1.novelty_dr4 import PHASE_CONSISTENT

    rates = {}
    for key, cohort in (("recovery", "real"), ("false_explained", "artefact"), ("null_false_explained", "null")):
        tally = outcomes[cohort]
        hits, total = tally[PHASE_CONSISTENT], sum(tally.values())
        rates[key] = dict(hits=hits, total=total, rate=hits / total if total else None,
                          wilson_95=wilson(hits, total), outcomes=dict(tally))
    return rates


def _case_rows(path, sha):
    from .plan import json_object

    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != sha:
            raise KEUnavailable("PIN_MISMATCH", "Integrated KE cases SHA-256 mismatch")
        stream.seek(0)
        for raw in stream:
            row = json_object(raw)
            if row["plan"] == "KE" and row["setting"] == "current":
                yield row


def application(staged, output_pins, ids, *, roster=None):
    """Reopen the approved controls and independently pinned results before issuing activity."""
    from cat1 import novelty_dr4 as n
    from . import cases, inputs, plan

    admitted = admit_ke(staged.get(inputs.MANIFEST), staged, "integrated")
    lineage = admitted.lineage()
    _, records = approved_records(staged.get(inputs.MANIFEST))
    required_records(records, (APPLICATION,))
    app_record = records[APPLICATION]
    if not isinstance(output_pins, dict) or set(output_pins) != {*RESULTS, APPLICATION}:
        raise KEUnavailable("PIN_MISSING", "KE receiving contract requires result and separate application Gaia pins")
    if roster is not None:
        verify_pin(roster, lineage["roles"][ROSTER]["sha256"])
    receipt = plan.json_object(verify_pin(staged.get(RESULTS[0]), output_pins[RESULTS[0]], load=True))
    summary = plan.json_object(verify_pin(staged.get(RESULTS[1]), output_pins[RESULTS[1]], load=True))
    if (receipt.get("chain") is None or summary.get("production_receipts", {}).get(RESULTS[0]) is None):
        raise KEUnavailable("PIN_MISSING", "Legacy KE receipt has no admitted evidence chain")
    chain = receipt["chain"]
    receipt_gaia = receipt.get("gaia_sources_sha256")
    if not isinstance(receipt_gaia, str) or not plan.SHA256.fullmatch(receipt_gaia):
        raise KEUnavailable("PIN_MISSING", "KE receipt lacks a valid control GaiaSource SHA-256")
    if receipt_gaia != lineage["roles"][CONTROL]["sha256"]:
        raise KEUnavailable("PIN_MISMATCH", "KE receipt GaiaSource pin is not its approved control role")
    require_g_edges(receipt)
    require_g_edges(summary)
    if (any(chain.get(key) != value for key, value in lineage.items())
            or summary["production_receipts"][RESULTS[0]] != receipt
            or chain.get("cases_sha256") != output_pins["cases.jsonl"]
            or summary.get("cases_sha256") != output_pins["cases.jsonl"]):
        raise KEUnavailable("PIN_MISMATCH", "KE receipt, approved inputs, summary and cases do not agree")
    if any(not isinstance(output_pins[name], str) or not plan.SHA256.fullmatch(output_pins[name])
           or staged.get(name) is None for name in RESULTS):
        raise KEUnavailable("PIN_MISSING", "KE results are not all staged and pinned")
    design = plan.read_plan(plan.PLAN_PATH, require_approval=True).design
    sizes = {name: cases.cohort_size(design, "KE", name) for name in cases.COHORTS["KE"]}
    profile = {int(k): v for k, v in chain["profile"].items()}
    reference = {int(k): v for k, v in summary["control_g_bin_counts"].items()}
    retained = summary.get("literature_g_coverage", {}).get("KE", {}).get("retained_g_bins", sorted(reference))
    if profile != {k: reference[k] for k in retained} or any(
            k not in range(1, len(config.CALIBRATION_G_EDGES)) or type(v) is not int or v <= 0
            for k, v in profile.items()):
        raise KEUnavailable("SCHEMA_INVALID", "Integrated KE reference bins do not agree")
    excluded = set(inputs.unique(inputs.rows(staged[ROSTER], ("source_id",),
                                             sha256=lineage["roles"][ROSTER]["sha256"])))
    if inputs.CAMPAIGN_EXCLUSION in lineage["roles"]:
        name = inputs.CAMPAIGN_EXCLUSION
        excluded.update(inputs.unique(inputs.rows(staged[name], ("source_id",),
                                                  sha256=lineage["roles"][name]["sha256"])))
    rows = list(_case_rows(staged["cases.jsonl"], output_pins["cases.jsonl"]))
    sids = [inputs.checked_id(int(row["source_id"])) for row in rows]
    mags = gaia_magnitudes(staged[CONTROL], lineage["roles"][CONTROL]["sha256"], sids)
    marked_keys = {(sid, int(tid)) for sid, row in zip(sids, rows, strict=True) for tid in row["marked_transit_ids"]}
    observed = inputs.unique((row for row in inputs.rows(
        staged[PHOT], ("source_id", "transit_id", "g_obs_time"), ids=set(sids),
        sha256=lineage["roles"][PHOT]["sha256"]) if (row["source_id"], row["transit_id"]) in marked_keys), inputs.KEY)
    enrolled = []
    outcomes = {cohort: Counter() for cohort in sizes}
    for sid, row in zip(sids, rows, strict=True):
        if row["source_id"] != str(sid) or len(row["marked_transit_ids"]) != 1 or len(row["marked_times_gaia"]) != 1:
            raise KEUnavailable("SCHEMA_INVALID", "Integrated KE enrollee has no exact single observed mark")
        tid, = row["marked_transit_ids"]
        mark = observed.get((sid, int(tid)))
        if tid != str(int(tid)) or mark is None or mark["g_obs_time"] != row["marked_times_gaia"][0]:
            raise KEUnavailable("SCHEMA_INVALID", "Integrated KE transit is absent from the pinned observation extract")
        mag = check_control_g({"source_id": sid, "phot_g_mean_mag": row["g_mag"]}, mags)
        cohort = row["cohort"]
        enrolled.append((cohort, sid, int(tid), mag))
        outcomes[cohort][row["details"]["prediction_status"]] += 1
    admitted_bins = enrollment(enrolled, profile, sizes, excluded, design=design)
    if admitted_bins != chain["enrollment"]:
        raise KEUnavailable("COHORT_SHORTFALL", "KE case enrollment differs from its receipt")
    rates = phase_rates(outcomes, wilson=n.novelty.wilson)
    # JSON serialization uses lists for interval endpoints.
    from .evaluate import json_safe

    if json_safe(rates) != summary.get("ke_single_scan_phase"):
        raise KEUnavailable("PIN_MISMATCH", "KE case rates differ from the integrated summary")
    depth = n._ke_depth_value(receipt)
    if depth is None or receipt["depth"].get("inputs_sha256") != {
            "depth_controls": chain["cases_sha256"], "candidate_roster": lineage["roles"][ROSTER]["sha256"]}:
        raise KEUnavailable("SCHEMA_INVALID", "KE depth is not bound to admitted cases and candidate roster")
    controls = []
    for sid, row in zip(sids, rows, strict=True):
        if row["cohort"] == "depth":
            detail = row["details"]
            controls.append(dict(source_id=sid, event_id=row["case_id"], sign="dip", phot_g_mean_mag=row["g_mag"],
                                 **{key: detail[key] for key in ("prediction_status", "ephemeris_rows",
                                                               "n_distinct_scans", "eb_depth_excess_sigma")
                                    if key in detail}))
    check = json_safe(n.ke_depth_report(controls, excluded))
    if any(receipt["depth"].get(key) != value for key, value in check.items()):
        raise KEUnavailable("PIN_MISMATCH", "KE depth does not match the admitted disjoint depth cases")
    single = receipt.get("single_scan")
    if single is not None and (single != json_safe(rates) or not n.ke_phase_rates_passed(rates)
                               or summary["tests"]["KE"]["recommended_setting"] is None):
        raise KEUnavailable("SCHEMA_INVALID", "Integrated KE single-scan targets did not pass")
    app_sha = output_pins[APPLICATION]
    if app_sha != app_record["sha256"]:
        raise KEUnavailable("PIN_MISMATCH", "Application GaiaSource differs from its approved role")
    if app_sha == lineage["roles"][CONTROL]["sha256"]:
        raise KEUnavailable("PIN_MISMATCH", "Application GaiaSource must be separate from the control extract")
    verify_pin(staged.get(APPLICATION), app_sha, app_record["bytes"])
    application_mags = gaia_magnitudes(staged[APPLICATION], app_sha, ids)
    supported_bins = tuple(sorted(map(int, set.intersection(*(set(bins) for bins in admitted_bins.values())))))
    return KEActivity(single is not None, depth, MappingProxyType(application_mags), _TOKEN,
                      supported_bins=supported_bins), (
        lineage | dict(output_sha256=output_pins.copy(),
                       application_role={key: app_record[key] for key in ("object", "sha256", "generation")},
                       cases_sha256=chain["cases_sha256"], enrollment=chain["enrollment"], supported_bins=list(supported_bins)))


def standalone(manifest, staged, *, phase_limit, depth_path=None, depth_sha=None):
    """Score only the pinned roster of observed marks, using the staged truth and ESA models."""
    from cat1 import novelty_dr4 as n
    from . import cases, inputs, plan
    from .literature_truth import KEPLER_PRESENCE_ONLY_REASON, ZTF_PRESENCE_ONLY_REASON, literature_window_policy

    if not math.isfinite(phase_limit):
        raise KEUnavailable("SCHEMA_INVALID", "Standalone KE phase limit must be finite")
    admitted = admit_ke(manifest, staged, "standalone")
    chain = admitted.lineage()
    if depth_path is not None:
        verify_pin(depth_path, depth_sha)
        meta = pq.read_schema(depth_path).metadata or {}
        if b"ke_lineage" not in meta:
            raise KEUnavailable("PIN_MISSING", "Legacy campaign depth controls lack an approved input chain")
        previous = plan.json_object(meta[b"ke_lineage"])
        if any(previous.get(k) != chain[k] for k in ("version", "plan_sha256", "manifest_sha256")) or (
                previous.get("roles") != {k: chain["roles"][k] for k in (CONTROL, ROSTER, EB, *CAMPAIGN_INPUTS)}):
            raise KEUnavailable("PIN_MISMATCH", "Campaign depth controls do not match approved KE inputs")
    frozen, records = approved_records(manifest)
    loaded = inputs.load(manifest.parent, frozen, records)
    raw = verify_pin(staged[CASE_INPUT], chain["roles"][CASE_INPUT]["sha256"], load=True)
    from .plan import json_value

    marks = json_value(raw)
    if not isinstance(marks, list):
        raise KEUnavailable("SCHEMA_INVALID", "KE cases must be an array of observed marks")
    outcomes = {cohort: Counter() for cohort in ("real", "artefact", "null")}
    admitted_marks, observed, durations = [], [], {}
    skipped_by_reason = Counter({ZTF_PRESENCE_ONLY_REASON: 0})
    for case in marks:
        cohort, sid, tid = (case[k] for k in ("cohort", "source_id", "transit_id"))
        if any(type(i) is not int or not 0 < i < 2**63 for i in (sid, tid)) or cohort not in outcomes:
            raise KEUnavailable("SCHEMA_INVALID", "Invalid KE cohort or mark IDs")
        if sid in loaded.excluded or sid not in loaded.sources:
            raise KEUnavailable("COHORT_SHORTFALL", "KE case is excluded or outside the verified G design")
        mag = loaded.sources[sid]["phot_g_mean_mag"]
        if "phot_g_mean_mag" in case:
            check_control_g(case, {sid: mag})
        matches = [row for row in cases.valid_rows(loaded.lightcurves.get(sid, ())) if row["transit_id"] == tid]
        if len(matches) != 1:
            raise KEUnavailable("SCHEMA_INVALID", "KE case must name one observed valid transit")
        obs, = matches
        if cohort == "null":
            if sid in loaded.ephemerides or loaded.sources[sid]["phot_variable_flag"] != "NON_VARIABLE":
                raise KEUnavailable("SCHEMA_INVALID", "KE null is not an observed non-variable source without an EB")
        else:
            if sid not in loaded.ephemerides or sid not in loaded.literature:
                raise KEUnavailable("SCHEMA_INVALID", "KE requires both an independent literature and an ESA ephemeris")
            meta, has_window = literature_window_policy(
                loaded.literature[sid], g_mag=mag, g_edges=frozen.design["g_edges"],
            )
            if not has_window:
                reason = (
                    KEPLER_PRESENCE_ONLY_REASON
                    if meta["truth_catalogue"] == "kepler"
                    else ZTF_PRESENCE_ONLY_REASON
                )
                skipped_by_reason[reason] += 1
                continue
            if cohort == "real":
                eclipse = cases.literature_event(matches, loaded.literature[sid],
                                                 cases.rng(frozen.design["seed"], "KE", None, cohort, sid),
                                                 single=True, g_mag=mag, g_edges=frozen.design["g_edges"])
                if eclipse is None:
                    raise KEUnavailable("SCHEMA_INVALID", "KE real mark is outside its independent literature eclipse")
                durations[sid] = eclipse[2]
        if cohort == "artefact":
            chosen = cases.choose(loaded, frozen.design, "KE", None, cohort, sid, mag,
                                  cases.valid_rows(loaded.lightcurves[sid]), None)
            if chosen is None or chosen.marks != (tid,):
                raise KEUnavailable("SCHEMA_INVALID", "KE shuffle is not the frozen draw from observed transits")
        admitted_marks.append((cohort, sid, tid, mag))
        observed.append(obs["g_time"])
    size = frozen.design["cases_per_cohort"]
    try:
        enrolled = enrollment(admitted_marks, loaded.control_g, dict.fromkeys(outcomes, size), loaded.excluded)
    except KEUnavailable as exc:
        exc.counts["skipped_by_reason"] = dict(skipped_by_reason)
        raise
    for (cohort, sid, _, _), time in zip(admitted_marks, observed, strict=True):
        half = durations.get(sid, 0) / 2
        model = [] if cohort == "null" else [loaded.ephemerides[sid]]
        baseline = n.g_time_baseline(loaded.lightcurves.get(sid, ()))
        prediction = n.predict_event(model, time - half, time + half, [time],
                                     phase_limit=phase_limit, time_baseline=baseline)
        outcomes[cohort][prediction["prediction_status"]] += 1
    rates = phase_rates(outcomes, wilson=n.novelty.wilson)
    passed = phase_limit == n.MAX_PHASE_UNCERTAINTY and n.ke_phase_rates_passed(rates)
    return stamp_g_edges(dict(calibration="KE", mode="standalone_diagnostic", phase_limit=phase_limit,
                              status=config.PASSED if passed else config.NOT_CALIBRATED,
                              reason="DIAGNOSTIC_ONLY" if passed else "TARGETS_NOT_MET",
                              single_scan=rates, rate_basis="PHASE_CONSISTENT before depth",
                              skipped_by_reason=dict(skipped_by_reason),
                              chain=chain | dict(enrollment=enrolled, profile=loaded.control_g,
                                                                    depth_controls_sha256=depth_sha),
                              gaia_sources_sha256=chain["roles"][CONTROL]["sha256"]))
