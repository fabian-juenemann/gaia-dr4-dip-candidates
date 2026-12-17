"""Verify the frozen release run list and build isolated DZA pilot or large-cohort rosters."""

if __name__ == "__main__":
    from cat1.dza_runlist import main

    raise SystemExit(main())

import argparse
from bisect import bisect_left
from collections import defaultdict
from dataclasses import dataclass
import hashlib
import io
import json
import math
from pathlib import Path
from statistics import median

import pyarrow as pa
import pyarrow.parquet as pq

from tools.backup_manifest import open_regular
from . import egress
from .config import CANDIDATE_COUNT


# The private ctxdata/runlist_20261207.parquet snapshot consumed by the competitor
# cross-match as runlist.parquet. Never pin a regenerated file by row count alone.
RUNLIST_SHA256 = "041aff1997e577582b39ef0794fd3ffa848c339f52e28aaf42d3ebe9ba295436"
RUNLIST_BYTES = 1_693_867
RUNLIST_NAMES = frozenset({"runlist_20261207.parquet", "runlist.parquet"})
FLAGS = ("in_fixed", "in_v21", "in_v1_delta")
# Run-list and seed-roster check counts: 46,337 total (CANDIDATE_COUNT in_fixed, 41,722 in_v21, 3,437 in_v1_delta).
RUNLIST_COUNTS = (46_337, CANDIDATE_COUNT, 41_722, 3_437)
PILOT_CAP = 100
PILOT_SEED = "dza-release-v1.0.0-pilot-20261207"
G_EDGES = (13, 15, 16, 17)
COHORT = "release_run_list"
# PROPOSED (rule 28, FP13 external path, 2026-12-10): no literature source found for the
# pre-POOLRUN admission buffer multiplier (searched docs/CALIBRATION_PLAN.md,
# docs/PREREGISTRATION.md, research/owner_answer*); chosen after seeing DR4 base demand
# (14,000 controls across 4 Q1 G bins in docs/CALIBRATION_PLAN.md calibration-design-20261208
# and owner C92 research/owner_answer_20261209_goal_all_46k_calibrate_what_needed.txt) and
# before any live control-star DZA read, sizing the superset to 21,000 controls (matching
# tools/dza_controls_plan.py buffer_50pct_controls), within POOL_LIMIT (25,000) and
# owner D1 D1_POOL_CEILING (27,500, research/owner_answer_20261208_page_a.txt).
CONTROL_SUPERSET_BUFFER = 1.5


@dataclass(frozen=True)
class RunList:
    sha256: str
    raw_rows: int
    candidates: frozenset
    strata: dict


@egress.policy_gate
def read(path, *, require_old_table=False):
    if path is None:
        raise egress.Denied("DZA pilot requires the staged run-list file")
    path = Path(path).absolute()
    if path.name not in RUNLIST_NAMES:
        raise egress.Denied("Unexpected DZA run-list filename")
    with open_regular(Path(path.anchor), path.relative_to(path.anchor).as_posix()) as stream:
        raw = stream.read(RUNLIST_BYTES + 1)
    if not RUNLIST_SHA256 or len(raw) != RUNLIST_BYTES or hashlib.sha256(raw).hexdigest() != RUNLIST_SHA256:
        raise egress.Denied("Missing or mismatched DZA run-list SHA-256 or byte count")
    return parse(raw, require_old_table=require_old_table)


@egress.policy_gate
def parse(raw, *, require_old_table=False):
    fields = {"source_id": pa.int64(), **dict.fromkeys(FLAGS, pa.bool_()),
              "G": pa.float64(), "esa_phot_g_mean_mag": pa.float64()}
    parquet = pq.ParquetFile(io.BytesIO(raw))
    for name, kind in fields.items():
        if parquet.schema_arrow.field(name).type != kind:
            raise egress.Denied("Invalid DZA run-list column type")
    has_old_table = "old_table" in parquet.schema_arrow.names
    if require_old_table and not has_old_table:
        raise egress.Denied("Missing old_table column in DZA run list")
    if has_old_table and parquet.schema_arrow.field("old_table").type not in (pa.string(), pa.large_string()):
        raise egress.Denied("Invalid DZA run-list column type")
    table = parquet.read(columns=[*fields, *(["old_table"] if has_old_table else [])])
    membership, old_tables, g_esa, g_legacy = {}, {}, defaultdict(set), defaultdict(set)
    old_values = table["old_table"].to_pylist() if has_old_table else [None] * table.num_rows
    for sid, fixed, v21, delta, legacy, esa, old_val in zip(
            *(table[n].to_pylist() for n in fields), old_values, strict=True):
        flags = (fixed, v21, delta)
        if type(sid) is not int or not 0 < sid < 12 << 59:
            raise egress.Denied("Invalid DZA run-list source ID")
        if None in flags or not any(flags) or membership.setdefault(sid, flags) != flags:
            raise egress.Denied("Missing or contradictory DZA run-list membership flags")
        if has_old_table and old_tables.setdefault(sid, old_val) != old_val:
            raise egress.Denied("Conflicting old_table in DZA run list")
        for value, mags in ((esa, g_esa), (legacy, g_legacy)):
            if value is not None and math.isfinite(value):
                mags[sid].add(value)
    counts = (len(membership), *(sum(flags[i] for flags in membership.values()) for i in range(len(FLAGS))))
    if counts != RUNLIST_COUNTS:
        raise egress.Denied("Wrong distinct source or cohort count in DZA run list")
    strata = {}
    for sid in membership:
        if len(g_esa[sid]) > 1 or (not g_esa[sid] and not g_legacy[sid]):
            raise egress.Denied("Missing or conflicting G magnitude in DZA run list")
        g = median(g_esa[sid] or g_legacy[sid])
        strata[sid] = (sid >> 59, bisect_left(G_EDGES, g))
    return RunList(hashlib.sha256(raw).hexdigest(), table.num_rows,
                   frozenset(sid for sid, flags in membership.items() if flags[0]), strata)


@egress.policy_gate
def select(runlist):
    groups = defaultdict(list)
    for sid, stratum in runlist.strata.items():
        groups[stratum].append(sid)
    if not 0 < len(groups) <= PILOT_CAP < len(runlist.strata):
        raise egress.Denied("Cannot stratify the DZA run-list pilot")
    remaining = PILOT_CAP - len(groups)
    capacity = len(runlist.strata) - len(groups)
    splits = {key: divmod(remaining * (len(ids) - 1), capacity) for key, ids in groups.items()}
    unassigned = remaining - sum(slots for slots, _ in splits.values())
    extra = set(sorted(groups, key=lambda key: (-splits[key][1], key))[:unassigned])
    quotas = {key: 1 + splits[key][0] + (key in extra) for key in groups}

    def rank(sid):
        return hashlib.sha256(f"{PILOT_SEED}:{sid}".encode("ascii")).digest(), sid

    ids = tuple(sid for key in sorted(groups) for sid in sorted(groups[key], key=rank)[:quotas[key]])
    if len(set(ids)) != PILOT_CAP:
        raise egress.Denied("Invalid DZA pilot sample size")
    return ids, quotas


def build_roster(path, output, *, large=False):
    runlist = read(path, require_old_table=large)
    # No frozen, review-passed calibration_controls list exists in the repo; keep it empty.
    roster = dict(candidates=sorted(runlist.candidates), calibration_controls=[],
                  release_run_list=sorted(runlist.strata))
    raw = (json.dumps(roster, separators=(",", ":"), sort_keys=True) + "\n").encode()
    egress._parse_dza_roster(raw, pilot=not large, large=large)
    dest = Path(output)
    if any(part.is_symlink() for part in (dest, *dest.parents)):
        raise egress.Denied("Refusing symlink in DZA roster output path")
    dest.parent.mkdir(parents=True, exist_ok=True)
    with dest.open("xb") as stream:
        stream.write(raw)
    return dict(sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw),
                run_list_sha256=runlist.sha256, run_list_raw_rows=runlist.raw_rows,
                release_run_list_distinct_sources=len(runlist.strata),
                candidates_count=len(runlist.candidates), calibration_controls_count=0,
                mode="large" if large else "pilot")


def build_large_roster(path, output):
    """Build the create-only DZA large-cohort roster JSON from the frozen release run list."""
    return build_roster(path, output, large=True)


def _load_membership_bins(paths, priority, blocked, seen_bin):
    from tools import build_calibration_inputs as build

    by_bin = defaultdict(set)
    for raw_path in paths:
        path = Path(raw_path).absolute()
        if any(part.is_symlink() for part in (path, *path.parents)):
            raise egress.Denied(f"Refusing symlink in superset membership path: {raw_path}")
        if not path.is_file():
            raise FileNotFoundError(f"Missing superset membership Parquet: {raw_path}")
        for sid, _, bin_idx in build._pool_inventory(path, priority, blocked):
            prev = seen_bin.get(sid)
            if prev is not None and prev != bin_idx:
                raise ValueError(f"Superset memberships disagree on G bin for source_id {sid}")
            seen_bin[sid] = bin_idx
            by_bin[bin_idx].add(sid)
    return by_bin


def _prefix_until_anchor(ordered_ids, anchor_set, target):
    if target <= 0:
        return []
    kept, anchors = [], 0
    for sid in ordered_ids:
        if anchors >= target:
            break
        kept.append(sid)
        if sid in anchor_set:
            anchors += 1
    return kept


def build_control_superset_roster(
    *, ordinary_path, high_sig24_path, literature_bound_paths, campaign_path, output,
    candidates_path=None, run_list_path=None, literature_fixed_paths=(),
    buffer_factor=CONTROL_SUPERSET_BUFFER, per_bin_caps=None, design=None,
    include_candidates=False, controls_parquet_out=None, summary_out=None, max_controls=None,
):
    """Build a deterministic pre-POOLRUN superset control-star DZA roster (create-only).

    Guarantees containment of every control star selectable by post-POOLRUN _rank_pool for
    any CPLa literature acceptance subset L_fixed <= L <= L_fixed | L_bound and any per-bin
    post-POOLRUN caps <= caps_by_stratum.
    """
    from cat1.calibration import plan as cal_plan
    from tools import build_calibration_inputs as build, dza_controls_roster as ctl_roster

    if run_list_path is not None:
        raise ValueError(
            "build_control_superset_roster requires candidates_path (not run_list_path) so "
            "candidates_sha256 binds to pool_manifest.json in the post-POOLRUN stage guard"
        )
    if candidates_path is None:
        raise ValueError("candidates_path is required to bind candidates_sha256 for post-POOLRUN staging")
    if not literature_bound_paths and not literature_fixed_paths:
        raise ValueError("At least one literature bound or fixed literature Parquet is required")
    if (isinstance(buffer_factor, bool) or not isinstance(buffer_factor, (int, float))
            or not math.isfinite(buffer_factor) or buffer_factor < 1.0):
        raise ValueError("buffer_factor must be a finite number >= 1.0")

    ceiling = build.D1_POOL_CEILING if max_controls is None else max_controls
    if type(ceiling) is not int or not 0 < ceiling <= build.D1_POOL_CEILING:
        raise ValueError(f"max_controls must be between 1 and {build.D1_POOL_CEILING}")

    eff_design = cal_plan.read_plan().design if design is None else design
    base_caps = build.derive_pool_caps(eff_design)["caps"]
    n_bins = len(base_caps[build.POOL_ROLES[0]])
    if per_bin_caps is None:
        caps = {role: tuple(math.ceil(c * buffer_factor) for c in base_caps[role]) for role in build.POOL_ROLES}
    else:
        if set(per_bin_caps) != set(build.POOL_ROLES):
            raise ValueError("per_bin_caps must specify all pool strata")
        caps = {}
        for role in build.POOL_ROLES:
            vals = tuple(per_bin_caps[role])
            if len(vals) != n_bins or any(type(v) is not int or v < base_caps[role][i] for i, v in enumerate(vals)):
                raise ValueError(f"per_bin_caps[{role!r}] must be integers >= base demand per bin")
            caps[role] = vals

    _, campaign_sha = ctl_roster._read_int64_source_ids(
        campaign_path, label="campaign Parquet", allow_duplicates=True,
    )
    cand_ids, candidates_sha = ctl_roster._read_int64_source_ids(
        candidates_path, label="candidates Parquet", allow_duplicates=False,
    )
    blocked, _ = build.exclusion_rosters(Path(candidates_path), Path(campaign_path), build.EXPECTED)
    src_sha = candidates_sha

    seen_bin = {}
    lit_fixed = _load_membership_bins(literature_fixed_paths, 0, blocked, seen_bin)
    lit_maybe = _load_membership_bins(literature_bound_paths, 0, blocked, seen_bin)
    hs_bins = _load_membership_bins((high_sig24_path,), 1, blocked, seen_bin)
    ord_bins = _load_membership_bins((ordinary_path,), 2, blocked, seen_bin)

    lit_fixed_all = set().union(*lit_fixed.values()) if lit_fixed else set()
    lit_maybe_all = set().union(*lit_maybe.values()) if lit_maybe else set()
    hs_all = set().union(*hs_bins.values()) if hs_bins else set()
    ord_all = set().union(*ord_bins.values()) if ord_bins else set()
    if lit_fixed_all & ord_all:
        raise ValueError("Fixed literature and ordinary memberships must be disjoint")

    rank_fn = build.pool_order
    per_stratum = {role: set() for role in build.POOL_ROLES}
    per_bin_counts = {}
    for b in range(1, n_bins + 1):
        ord_elig = sorted(ord_bins[b] - hs_all, key=rank_fn)
        ord_sel = ord_elig[:caps["ordinary"][b - 1]]

        hs_elig = sorted(hs_bins[b] - lit_fixed_all, key=rank_fn)
        hs_clean = {sid for sid in hs_elig if sid not in lit_maybe_all}
        hs_sel = _prefix_until_anchor(hs_elig, hs_clean, caps["high_sig24"][b - 1])

        lit_union = sorted(lit_fixed[b] | lit_maybe[b], key=rank_fn)
        lit_sel = _prefix_until_anchor(lit_union, lit_fixed[b], caps["literature"][b - 1])

        per_stratum["ordinary"].update(ord_sel)
        per_stratum["high_sig24"].update(hs_sel)
        per_stratum["literature"].update(lit_sel)
        per_bin_counts[str(b)] = dict(
            literature=len(lit_sel), high_sig24=len(hs_sel), ordinary=len(ord_sel),
            union=len(set(lit_sel) | set(hs_sel) | set(ord_sel)),
        )

    controls = sorted(set().union(*per_stratum.values()))
    if set(controls) & blocked:
        raise ValueError("Superset controls overlap blocked candidates or campaign exclusions")
    if summary_out is not None:
        sdest = Path(summary_out)
        if any(part.is_symlink() for part in (sdest, *sdest.parents)):
            raise egress.Denied("Refusing symlink in DZA superset summary output path")
        if sdest.exists():
            raise FileExistsError(sdest)
    summary = ctl_roster._write_roster_outputs(
        controls, cand_ids if include_candidates else [], output,
        controls_parquet_out=controls_parquet_out,
        source_mode="control_superset_pre_poolrun", source_sha256=src_sha, max_controls=ceiling,
    )
    summary.update(
        candidates_sha256=candidates_sha,
        campaign_sha256=campaign_sha,
        buffer_factor=float(buffer_factor),
        caps_by_stratum={role: list(vals) for role, vals in caps.items()},
        max_controls=ceiling,
        per_bin_counts=per_bin_counts,
        per_stratum_counts={role: len(ids) for role, ids in per_stratum.items()},
    )
    if summary_out is not None:
        raw_summary = (json.dumps(summary, separators=(",", ":"), sort_keys=True) + "\n").encode("utf-8")
        ctl_roster._write_create_only(summary_out, raw_summary, label="superset summary output")
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-list", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--mode", choices=("pilot", "large"), default="pilot")
    args = parser.parse_args(argv)
    from tools.backup_manifest import refuse_upload_root
    refuse_upload_root(args.output)
    print(json.dumps(build_roster(args.run_list, args.output, large=args.mode == "large"), sort_keys=True))
