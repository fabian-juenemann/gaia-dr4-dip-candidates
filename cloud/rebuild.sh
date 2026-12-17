#!/bin/bash
# Rebuild every table of release v1.0.0 from verified ESA bucket inputs and historical comparison records, and run all tests.
# Runs on a cloud VM started by cloud/launch.py, from the committed code: bash cloud/rebuild.sh [LAST_STEP]
# Steps: tests legacy packets link_preflight candidates detector_replay esa packet_comparison novelty_source esa_bulk dza events scan_law ai_review sso moving artefacts controls tiers prepare_training_set training_set inject features classifier practice tables diagnostics panels kit release_package
# Shard workers stop at training_set, legacy_items, esa, events, artefacts, scan_law or novelty. Merge jobs run only merge_<step>.
# Standalone steps: snapshots and novelty (DR4 event novelty, separate from novelty_source).
# Owner-gated post-rebuild step: snapshot_novelty --date YYYY-MM-DD
# With NOVELTY_DR4_CONTRACT and NOVELTY_DR4_CONTRACT_SHA256, the kit step also runs the chained DR4 novelty
# and the kit blindness tests, and publishes out/kit_ready.json only when both pass.
# Stop point release_package (relchain1, needs RELEASE_PACKAGE_RUN_ID) runs after kit: tools/release_chain.py assembles
# the stage-1 release package folder (out/release_package); never uploads it anywhere else.
# scan57k is standalone. It needs no seed, packet extraction, legacy tables or ESA API access.
# scan_regions is standalone. It scans pinned whole regions on Spot VM shards.
# Optional post-rebuild steps for the frozen survivor list (require an approved archival rule):
# archival_ztf archival_tess_prepare archival_tess_assemble archival_bulk archival_atlas archival
# Optional offline table from a staged ATLAS run (or NOT_RUN if none): archival_atlas_tables
set -Eeuo pipefail
export CLOUDSDK_STORAGE_PARALLEL_COMPOSITE_UPLOAD_ENABLED=False
# Require an explicit run class (PROBE or RELEASE) before any scratch, dispatch, or step.
has_cli_run_class=0
cli_run_class=
if [[ "${1:-}" == --run-class ]]; then
    if [[ $# -lt 2 || -z "$2" ]]; then
        echo "Missing value for --run-class (expected PROBE or RELEASE)" >&2
        exit 2
    fi
    has_cli_run_class=1
    cli_run_class=$2
    shift 2
elif [[ "${1:-}" == --run-class=* ]]; then
    has_cli_run_class=1
    cli_run_class=${1#--run-class=}
    shift
fi
for arg in "$@"; do
    if [[ "$arg" == --run-class || "$arg" == --run-class=* ]]; then
        echo "Specify --run-class at most once, as the first argument" >&2
        exit 2
    fi
done
if (( has_cli_run_class )); then
    if [[ -z "$cli_run_class" ]]; then
        echo "Empty value for --run-class (expected PROBE or RELEASE)" >&2
        exit 2
    fi
    if [[ -v RUN_CLASS && "$RUN_CLASS" != "$cli_run_class" ]]; then
        echo "Conflicting run class between --run-class and RUN_CLASS" >&2
        exit 2
    fi
    run_class=$cli_run_class
else
    run_class=${RUN_CLASS:-}
fi
case "$run_class" in
    PROBE|RELEASE) ;;
    *)
        echo "Explicit run class required: pass --run-class PROBE or --run-class RELEASE (or set RUN_CLASS)" >&2
        exit 2
        ;;
esac
export RUN_CLASS="$run_class"
# C1STUFE (a), 2026-12-13. This endpoint cannot assemble a public package.
stage1_kit=0
if [[ "${1:-}" == --stage1-kit ]]; then
    if [[ "$RUN_CLASS" != RELEASE || "$has_cli_run_class" != 1 || $# != 2 || "${2:-}" != kit ||
          "${REBUILD_FROM_MOVING:-0}" != 1 || "${REBUILD_FROM_CONTROLS:-0}" != 0 ||
          -v H6P1F_FROM || -v TRAINING_FROM || -v TESTS_FROM || -v ESA_FULL_TARGETS ||
          -v SHARD_INDEX || -v SHARD_COUNT || -v SHARD_RUN_PREFIX ]]; then
        echo 'Stage 1 requires --run-class RELEASE --stage1-kit kit from moving only' >&2
        exit 2
    fi
    stage1_kit=1
    shift
fi
declare -r stage1_kit
if (( stage1_kit )) && [[ -z "${GAIA_G7_RECORD:-}" || -z "${HORIZONS_REPLY_CHECKPOINT_PREFIX:-}" ]]; then
    echo "Missing stage 1 G7 record or private checkpoint route" >&2
    exit 2
fi
prior_restart=0
if [[ -v H6P1F_FROM ]]; then
    if [[ "$RUN_CLASS" != RELEASE || $# != 1 || "${1:-}" != moving || -z "$H6P1F_FROM" ||
          -z "${SEED_FROM:-}" || -z "${WORK_CODE_SHA:-}" || -v SEED_MANIFEST_SHA256 ||
          "${REBUILD_FROM_CONTROLS:-0}" != 0 || "${REBUILD_FROM_MOVING:-0}" != 0 ||
          -v TRAINING_FROM || -v TESTS_FROM || -v SHARD_INDEX || -v SHARD_COUNT || -v SHARD_RUN_PREFIX ||
          "${RUN_PACKET_COMPARISON:-0}" != 0 || "${RUN_DETECTOR_REPLAY:-0}" != 0 ||
          -v C1_REPLAY_MARKS || -v NOVELTY_SNAPSHOT || -v CALIBRATION_URI || -v CALIBRATION_SHA256 ||
          -v CALIBRATION_APPROVAL_URI || -v CALIBRATION_APPROVAL_SHA256 ||
          -v CALIBRATION_PER_BIN_URI || -v CALIBRATION_PER_BIN_SHA256 ]]; then
        echo 'H6P1F_FROM requires only RELEASE moving, WORK_CODE_SHA and the dedicated MPCORB SEED_FROM' >&2
        exit 2
    fi
    prior_restart=1
fi
# PROBE-only target subset (--targets / ESA_FULL_TARGETS). Refused on RELEASE before any step or scratch.
has_cli_targets=0
cli_targets=
if [[ "${1:-}" == --targets ]]; then
    if [[ $# -lt 2 || -z "$2" ]]; then
        echo "Missing value for --targets" >&2
        exit 2
    fi
    has_cli_targets=1
    cli_targets=$2
    shift 2
elif [[ "${1:-}" == --targets=* ]]; then
    has_cli_targets=1
    cli_targets=${1#--targets=}
    shift
fi
has_trailing_targets=0
for arg in "$@"; do
    if [[ "$arg" == --targets || "$arg" == --targets=* ]]; then
        has_trailing_targets=1
    fi
done
if [[ "$RUN_CLASS" == RELEASE ]]; then
    if (( has_cli_targets || has_trailing_targets )) || [[ -v ESA_FULL_TARGETS ]]; then
        echo "Target subset (--targets / ESA_FULL_TARGETS) is forbidden for --run-class RELEASE" >&2
        exit 2
    fi
fi
rebuild_targets=
if (( has_cli_targets )); then
    if (( has_trailing_targets )); then
        echo "Specify --targets at most once" >&2
        exit 2
    fi
    if [[ -z "$cli_targets" ]]; then
        echo "Empty value for --targets" >&2
        exit 2
    fi
    if [[ -v ESA_FULL_TARGETS && "$ESA_FULL_TARGETS" != "$cli_targets" ]]; then
        echo "Conflicting target subset between --targets and ESA_FULL_TARGETS" >&2
        exit 2
    fi
    rebuild_targets=$cli_targets
    export ESA_FULL_TARGETS="$rebuild_targets"
elif [[ -v ESA_FULL_TARGETS ]]; then
    if [[ -z "$ESA_FULL_TARGETS" ]]; then
        echo "ESA_FULL_TARGETS is set but empty" >&2
        exit 2
    fi
    rebuild_targets=$ESA_FULL_TARGETS
fi
if (( has_trailing_targets )) && [[ "${1:-}" != esa_full ]]; then
    echo "Specify --targets immediately after --run-class PROBE (or set ESA_FULL_TARGETS)" >&2
    exit 2
fi
g7_args=()
if [[ -v GAIA_G7_RECORD ]]; then
    if [[ -z "$GAIA_G7_RECORD" ]]; then
        echo "GAIA_G7_RECORD is set but empty" >&2
        exit 2
    fi
    g7_args=(--g7-record "$GAIA_G7_RECORD")
fi
# Owner NOVREP = (a): optional dated tools/also_reported.py CSV for the descriptive also_reported_* columns.
also_reported_args=()
if [[ -v GAIA_ALSO_REPORTED ]]; then
    if [[ -z "$GAIA_ALSO_REPORTED" ]]; then
        echo "GAIA_ALSO_REPORTED is set but empty" >&2
        exit 2
    fi
    also_reported_args=(--also-reported "$GAIA_ALSO_REPORTED")
    # r619 L3: a missing scan, a missing sidecar or a CSV that does not match its sidecar stops here, before any VM hours.
    also_reported_sidecar="${GAIA_ALSO_REPORTED%.csv}.json"
    if [[ "$GAIA_ALSO_REPORTED" != *.csv || ! -f "$GAIA_ALSO_REPORTED" || ! -f "$also_reported_sidecar" ]]; then
        echo "GAIA_ALSO_REPORTED must name a local tools/also_reported.py CSV with its JSON sidecar: $GAIA_ALSO_REPORTED" >&2
        exit 2
    fi
    if ! python3 -B -c 'from tools.also_reported_sidecar import verify_cli; verify_cli()' "$GAIA_ALSO_REPORTED"; then
        echo "GAIA_ALSO_REPORTED sha256 does not match csv_sha256 in $also_reported_sidecar" >&2
        exit 2
    fi
fi
# Operator note: a subset (PROBE --targets, --rehearsal-100) with GAIA_ALSO_REPORTED set fails closed as off-roster; leave it unset there.
# r614 M1: a RELEASE run that reaches the tables step needs the dated scan, so a forgotten variable stops before any work.
if [[ "$RUN_CLASS" == RELEASE && ${#also_reported_args[@]} -eq 0 ]]; then
    case "${1:-panels}" in
        tables|diagnostics|panels|kit|release_package)
            echo "RELEASE tables step requires GAIA_ALSO_REPORTED (dated tools/also_reported.py CSV, JSON sidecar next to it)" >&2
            exit 2 ;;
    esac
fi
rehearsal_100=0
rehearsal_seed=
rehearsal_runlist=
if [[ "${1:-}" == --rehearsal-100 ]]; then
    rehearsal_100=1
    shift
fi
if [[ "${1:-}" == --rehearsal-seed ]]; then
    if [[ $# -lt 2 || -z "$2" ]]; then
        echo "Missing value for --rehearsal-seed" >&2
        exit 2
    fi
    rehearsal_seed=$2
    shift 2
elif [[ "${1:-}" == --rehearsal-seed=* ]]; then
    rehearsal_seed=${1#--rehearsal-seed=}
    shift
fi
if [[ "${1:-}" == --rehearsal-runlist ]]; then
    if [[ $# -lt 2 || -z "$2" ]]; then
        echo "Missing value for --rehearsal-runlist" >&2
        exit 2
    fi
    rehearsal_runlist=$2
    shift 2
elif [[ "${1:-}" == --rehearsal-runlist=* ]]; then
    rehearsal_runlist=${1#--rehearsal-runlist=}
    shift
fi
if (( rehearsal_100 )); then
    if [[ "$RUN_CLASS" == RELEASE ]]; then
        echo "Rehearsal subset (--rehearsal-100) is forbidden for --run-class RELEASE" >&2
        exit 2
    fi
    if [[ -n "$rebuild_targets" ]]; then
        echo "Cannot combine --rehearsal-100 with --targets or ESA_FULL_TARGETS" >&2
        exit 2
    fi
fi
# PROBE-only fixture rehearsal (rule 24 (7), E2EFIX): shell-level bucket inputs come from a local fixture tree
# (tools/e2e_rehearsal.py writes it). Refused on RELEASE before the release gate and any step or scratch.
fixture_root=
if [[ -v REBUILD_FIXTURE_ROOT ]]; then
    if [[ "$RUN_CLASS" == RELEASE ]]; then
        echo "Fixture override (REBUILD_FIXTURE_ROOT) is forbidden for --run-class RELEASE" >&2
        exit 2
    fi
    if [[ "$REBUILD_FIXTURE_ROOT" != /* || ! -d "$REBUILD_FIXTURE_ROOT/bucket" ]]; then
        echo "REBUILD_FIXTURE_ROOT must be an absolute directory holding bucket/" >&2
        exit 2
    fi
    fixture_root=$REBUILD_FIXTURE_ROOT
fi
if [[ "$RUN_CLASS" == RELEASE ]]; then
    python -B -m tools.run_class check-release
fi
bucket=gs://your-gcs-bucket
project=--project=your-gcp-project
export REBUILD_BUCKET_SOURCE="${REBUILD_BUCKET_SOURCE:-$bucket/v1_release/esa_full_staging}"
if [[ -n "${REBUILD_DZA_STAGE2_PLAN_SOURCE:-}" && -z "${REBUILD_DZA_STAGE2_SOURCE:-}" ]]; then
    echo "REBUILD_DZA_STAGE2_PLAN_SOURCE requires REBUILD_DZA_STAGE2_SOURCE" >&2
    exit 2
fi
if [[ -n "${REBUILD_DZA_STAGE2_SOURCE:-}" ]]; then
    export REBUILD_DZA_STAGE2_SOURCE
fi
if [[ -n "${REBUILD_DZA_STAGE2_PLAN_SOURCE:-}" ]]; then
    export REBUILD_DZA_STAGE2_PLAN_SOURCE
fi
if [[ -n "${REBUILD_DZA_STAGE2_CONTROLS_PLAN_SOURCE:-}" && -z "${REBUILD_DZA_STAGE2_CONTROLS_SOURCE:-}" ]]; then
    echo "REBUILD_DZA_STAGE2_CONTROLS_PLAN_SOURCE requires REBUILD_DZA_STAGE2_CONTROLS_SOURCE" >&2
    exit 2
fi
if [[ -n "${REBUILD_DZA_STAGE2_CONTROLS_SOURCE:-}" ]]; then
    export REBUILD_DZA_STAGE2_CONTROLS_SOURCE
fi
if [[ -n "${REBUILD_DZA_STAGE2_CONTROLS_PLAN_SOURCE:-}" ]]; then
    export REBUILD_DZA_STAGE2_CONTROLS_PLAN_SOURCE
fi
D=/work/D
L=/work/legacy
out=${WORK_OUT:-/work/out}
input_root=$bucket
input_sums=inputs/SHA256SUMS
if [[ -n "$fixture_root" ]]; then
    D=$fixture_root/work/D
    L=$fixture_root/work/legacy
    out=$fixture_root/work/out
    input_root=$fixture_root/bucket
    input_sums=$input_root/v1_release/inputs/SHA256SUMS
    # Fixture rehearsal only: `gcloud storage cp gs://<bucket>/OBJECT DEST` copies OBJECT from the fixture tree.
    gcloud() {
        if [[ "${1:-} ${2:-}" != "storage cp" || "${3:-}" != "$bucket/"* || $# -lt 4 ]]; then
            echo "Fixture rehearsal supports only gcloud storage cp of a bucket input" >&2
            return 2
        fi
        cp -- "$input_root/${3#"$bucket/"}" "$4"
    }
fi
# Establish the process boundary before dispatching any acquisition. On a launched VM reuse its root.
scratch_base=$(realpath -m -- "${RUN_SCRATCH_ROOT-${TMPDIR:-/tmp}}")
for protected in "$D" "$L" "$out" "${REBUILD_DATA_ROOT:-$D}" "${REBUILD_OUTPUT_ROOT:-$out}" \
    "${REBUILD_LEGACY_ROOT:-$L}"; do
    protected=$(realpath -m -- "$protected")
    if [[ "$protected" == / || "$scratch_base/" == "$protected/"* ]]; then
        echo 'Temporary directory must be outside rebuild data and output trees' >&2
        exit 2
    fi
done
own_scratch=0
if [[ -v RUN_SCRATCH_ROOT ]]; then
    [[ -d "$RUN_SCRATCH_ROOT" && "$RUN_SCRATCH_ROOT" == "$scratch_base" ]] || exit 2
else
    RUN_SCRATCH_ROOT=$(mktemp -d -- "$scratch_base/private-work-run-XXXXXXXX")
    resolved_scratch=$(realpath -e -- "$RUN_SCRATCH_ROOT")
    [[ "$RUN_SCRATCH_ROOT" == "$resolved_scratch" ]]
    own_scratch=1
fi
export RUN_SCRATCH_ROOT TMPDIR="$RUN_SCRATCH_ROOT" TMP="$RUN_SCRATCH_ROOT" TEMP="$RUN_SCRATCH_ROOT"
export REBUILD_DATA_ROOT="$D" REBUILD_LEGACY_ROOT="$L" REBUILD_OUTPUT_ROOT="$out" WORK_OUT="$out"
cleanup_scratch() {
    if (( own_scratch )); then rm -rf -- "${RUN_SCRATCH_ROOT:?}"; fi
}
trap cleanup_scratch EXIT
dispatch() {
    if (( ! own_scratch )); then exec "$@"; fi
    "$@"
    exit "$?"
}
output_boundary() {
    python3 -B -c 'from tools.backup_manifest import run_output_cli; run_output_cli()' "$@"
}
last=${1:-panels}
# Fixture rehearsal frontier: the first step that cannot run on fixtures at this commit (research/e2ereh1_report.md).
fixture_frontier=link_preflight
fixture_missing_package=E2EFIX2
fixture_frontier_reason='tools/count_link_changes.py calls cat1/candidates.py old_sources (exact withdrawn roster counts, cat1/config.py:161-168) and pinned_targets (real campaign roster SHA-256, cat1/candidates.py:432) through a gcloud reader (cat1/window_provenance.py:308); none has a fixture override'
fixture_requested_last=
if [[ -n "$fixture_root" ]]; then
    fixture_last_known=0
    fixture_past_frontier=0
    fixture_previous=
    for chain_step in legacy packets link_preflight candidates detector_replay esa packet_comparison novelty_source esa_bulk dza \
        events scan_law ai_review sso moving artefacts controls tiers prepare_training_set training_set inject features \
        classifier practice tables diagnostics panels kit release_package; do
        if [[ "$chain_step" == "$fixture_frontier" ]]; then
            fixture_past_frontier=1
            fixture_stop=$fixture_previous
        fi
        if [[ "$chain_step" == "$last" ]]; then
            fixture_last_known=1
            if [[ "$fixture_past_frontier" == 1 ]]; then
                fixture_requested_last=$last
                last=$fixture_stop
            fi
        fi
        fixture_previous=$chain_step
    done
    if [[ "$fixture_last_known" != 1 ]]; then
        echo "The fixture rehearsal covers only the rebuild chain steps, not $last" >&2
        exit 2
    fi
fi
resume=${REBUILD_FROM_CONTROLS:-0}
resume_moving=${REBUILD_FROM_MOVING:-0}
GS_PREFIX=$bucket/v1_release/esa_bulk
if [[ "$last" == snapshot_novelty ]]; then
    dispatch python -B -m cloud.novelty_snapshot publish "${@:2}" \
        --receipt "$out/novelty_snapshot"
fi
# Standalone private catalogue jobs. Neither uses legacy rebuild inputs or a live SIMBAD request.
if [[ "$last" == snapshots ]]; then
    dispatch python -B -m cat1.fetch_snapshots --out "$out/snapshots" \
        --work-dir /work/snapshot-scratch "${@:2}"
fi
if [[ "$last" == novelty ]]; then
    dispatch python -B -m cat1.novelty_dr4 --out "$out/novelty_dr4" \
        --work-dir /work/novelty-scratch "${@:2}"
fi

if [[ "$last" == archival_atlas_tables ]]; then
    dispatch python -B -m cloud.atlas_tables ingest --out "$out/atlas_tables" "${@:2}"
fi

# Gate candidate archival work before dispatch. Public pilots and the ATLAS probe are not rebuild steps.
case "$last" in
    archival_atlas)
        python -B -c '
import sys
from cat1.archival.match import OWNER_APPROVED, validate_rule
from cat1.config import ARCHIVAL_RULE

try:
    if ARCHIVAL_RULE.get("status") != OWNER_APPROVED or not validate_rule(ARCHIVAL_RULE):
        raise ValueError("Live ATLAS is disabled until ARCHIVAL_RULE is OWNER_APPROVED")
except ValueError as exc:
    print(exc, file=sys.stderr)
    sys.exit(2)
' || exit $?
        if [[ "${2:-}" == visibility-probe ]]; then
            echo "The ATLAS visibility probe is not a rebuild step" >&2
            exit 2
        fi
        dispatch python -B -m cloud.atlas_job "${@:2}"
        ;;
    archival_ztf|archival_tess_prepare|archival_tess_assemble|archival_bulk|archival)
        python -B -c '
import sys
from cat1.archival.match import require_approved
from cat1.config import ARCHIVAL_RULE

try:
    require_approved(ARCHIVAL_RULE)
except ValueError as exc:
    print(exc, file=sys.stderr)
    sys.exit(2)
' || exit $?
        shift
        case "$last" in
            archival_ztf) dispatch python -B -m cloud.ztf_job snapshot "$@" ;;
            archival_tess_prepare) dispatch python -B -m cloud.tess_stage prepare "$@" ;;
            archival_tess_assemble) dispatch python -B -m cloud.tess_stage assemble "$@" ;;
            archival_bulk) dispatch python -B -m cloud.archival_bulk stage "$@" ;;
            archival) dispatch python -B -m cloud.archival_job "$@" ;;
        esac
        ;;
esac
# Standalone two-stage job. It needs no seed, packet extraction, API or range-based fallback.
if [[ "$last" == esa_full ]]; then
    shift
    phase=${1:-}
    if [[ "$phase" != stage && "$phase" != extract ]]; then
        echo "usage: bash cloud/rebuild.sh esa_full {stage|extract} [options] (extract supports --follow)" >&2
        exit 2
    fi
    shift
    plan_args=(--expect-plan docs/esa_full_probe_20261205.json)
    work_dir=/work/esa-full-scratch
    all_regions=false
    explicit_targets=false
    product_next=false
    for arg in "$@"; do
        if "$product_next"; then
            [[ "$arg" == EpochPhotometry ]] || plan_args=()
            if [[ "$arg" == SsoObservation ]]; then work_dir=/dev/shm/esa; fi
            product_next=false
            continue
        fi
        case "$arg" in
            --all-regions) all_regions=true ;;
            --targets|--targets=*) explicit_targets=true ;;
            --product) product_next=true ;;
            --product=EpochPhotometry) ;;
            --product=SsoObservation) plan_args=(); work_dir=/dev/shm/esa ;;
            --product=*) plan_args=() ;;
        esac
    done
    if "$all_regions"; then
        dispatch python -B -m cat1.fetch_esa_full "$phase" --out "$out/esa_full" \
            --work-dir "$work_dir" "$@"
    fi
    roster_args=()
    if ! "$explicit_targets"; then
        if [[ -v ESA_FULL_TARGETS ]]; then
            if [[ -z "$ESA_FULL_TARGETS" ]]; then
                echo "ESA_FULL_TARGETS is set but empty" >&2
                exit 2
            fi
            roster_args=(--targets "$ESA_FULL_TARGETS")
        else
            # Let the worker reject roster selection for complete-only products before any download.
            roster_args=(--download-default-targets)
        fi
    fi
    dispatch python -B -m cat1.fetch_esa_full "$phase" "${roster_args[@]}" --out "$out/esa_full" \
        --work-dir "$work_dir" "${plan_args[@]}" "$@"
fi

if [[ "$last" == scan57k ]]; then
    replay_venv=/work/detector-venv
    python -B -m venv "$replay_venv"
    "$replay_venv/bin/python" -B -m pip install --no-cache-dir -r requirements-detector.txt
    dispatch env OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1 \
        CLOUDSDK_CORE_DISABLE_FILE_LOGGING=true "$replay_venv/bin/python" -B -m cat1.scan57k \
        --work-dir /work/scan57k-scratch --out "$out/scan57k" "${@:2}"
fi
if [[ "$last" == scan_regions ]]; then
    if [[ "${GAIA_VM_WORKER:-}" != 1 || "${GAIA_SPOT_SHARD:-}" != 1 ]]; then
        echo 'scan_regions requires cloud/launch.py with --spot and --shard-env' >&2
        exit 2
    fi
    replay_venv=/work/detector-venv
    python -B -m venv "$replay_venv"
    "$replay_venv/bin/python" -B -m pip install --no-cache-dir -r requirements-detector.txt
    dispatch env OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1 \
        CLOUDSDK_CORE_DISABLE_FILE_LOGGING=true "$replay_venv/bin/python" -B -m cat1.scan57k \
        --all-stars --work-dir /work/scan-regions-scratch "${@:2}"
fi
reaches_moving=0
reaches_artefacts=0
reaches_tiers=0
case "$last" in
    tests|legacy|packets|link_preflight|candidates|detector_replay|esa|packet_comparison|novelty_source|esa_bulk|dza|events|scan_law|ai_review|sso) ;;
    moving) reaches_moving=1 ;;
    artefacts|controls) reaches_moving=1; reaches_artefacts=1 ;;
    tiers|prepare_training_set|training_set|inject|features|classifier|practice|tables|diagnostics|panels|kit|release_package) reaches_moving=1; reaches_artefacts=1; reaches_tiers=1 ;;
    snapshot_novelty|merge_training_set|merge_legacy_items|legacy_items|merge_esa|merge_events|merge_artefacts|merge_scan_law|merge_novelty) ;;
    *) echo "unknown step: $last" >&2; exit 2 ;;
esac
shard_action=
shard_step=
case "$last" in
    merge_training_set|merge_legacy_items|merge_esa|merge_events|merge_artefacts|merge_scan_law|merge_novelty) shard_action=merge; shard_step=${last#merge_} ;;
    training_set|legacy_items|esa|events|artefacts|scan_law|novelty)
        if [[ -v SHARD_INDEX ]]; then shard_action=build; shard_step=$last; fi ;;
esac
if [[ "$last" == legacy_items && "$shard_action" != build ]] ||
   [[ -v SHARD_INDEX && "$shard_action" != build ]] ||
   [[ -v SHARD_COUNT && -z "$shard_action" ]]; then
    echo "Shard jobs must stop at a shardable step, and merges must omit SHARD_INDEX" >&2
    exit 2
fi
if [[ -n "$shard_action" ]] &&
   [[ -z "${SEED_FROM:-}" || -z "${SHARD_RUN_PREFIX:-}" || -z "${SHARD_COUNT:-}" || ( "$resume" != 0 && "$shard_step" != artefacts ) ]]; then
    echo "Shard and merge jobs require SEED_FROM, SHARD_RUN_PREFIX, SHARD_COUNT and no REBUILD_FROM_CONTROLS" >&2
    exit 2
fi
if [[ -v TRAINING_FROM ]] && [[ "$resume" != 1 || "$last" == prepare_training_set ]]; then
    echo "TRAINING_FROM requires REBUILD_FROM_CONTROLS=1 and a stop point at or after training_set" >&2
    exit 2
fi
if [[ "$resume" == 1 ]]; then
    # r660 M1: the controls route runs no ai_review step and seeds no Table 12, so release_package could only stop there.
    if [[ "$last" == release_package ]]; then
        echo "REBUILD_FROM_CONTROLS=1 cannot stop at release_package (no ai_review step, no Table 12 seed); use REBUILD_FROM_MOVING=1 for the release package" >&2
        exit 2
    fi
    case "$last" in
        tiers|prepare_training_set|training_set|inject|features|classifier|practice|tables|diagnostics|panels|kit|release_package) ;;
        artefacts|merge_artefacts)
            if [[ -z "$shard_action" ]]; then
                echo "REBUILD_FROM_CONTROLS requires a stop point after controls" >&2
                exit 2
            fi
            ;;
        *) echo "REBUILD_FROM_CONTROLS requires a stop point after controls" >&2; exit 2 ;;
    esac
    if [[ -z "${SEED_FROM:-}" || "${RUN_DETECTOR_REPLAY:-0}" == 1 || "${RUN_PACKET_COMPARISON:-0}" == 1 ]]; then
        echo "REBUILD_FROM_CONTROLS requires SEED_FROM and cannot run detector replay or packet comparison" >&2
        exit 2
    fi
elif [[ "$resume" != 0 ]]; then
    echo "REBUILD_FROM_CONTROLS must be 0 or 1" >&2
    exit 2
fi
if [[ "$resume_moving" == 1 ]]; then
    if [[ "$resume" == 1 ]]; then
        echo "Cannot combine REBUILD_FROM_MOVING=1 with REBUILD_FROM_CONTROLS=1" >&2
        exit 2
    fi
    case "$last" in
        artefacts|controls|tiers|prepare_training_set|training_set|inject|features|classifier|practice|tables|diagnostics|panels|kit|release_package) ;;
        *) echo "REBUILD_FROM_MOVING requires a stop point at or after artefacts" >&2; exit 2 ;;
    esac
    if [[ -n "$shard_action" || -v TRAINING_FROM || -v TESTS_FROM ]]; then
        echo "REBUILD_FROM_MOVING cannot be combined with shard mode, TRAINING_FROM or TESTS_FROM" >&2
        exit 2
    fi
    if [[ -z "${SEED_FROM:-}" || ! "${SEED_MANIFEST_SHA256:-}" =~ ^[a-f0-9]{64}$ || ! "${WORK_CODE_SHA:-}" =~ ^([a-f0-9]{40}|[a-f0-9]{64})$ || "${RUN_DETECTOR_REPLAY:-0}" == 1 || "${RUN_PACKET_COMPARISON:-0}" == 1 ]]; then
        echo "REBUILD_FROM_MOVING requires SEED_FROM, SEED_MANIFEST_SHA256 (64 hex) and WORK_CODE_SHA (40 or 64 hex), and cannot run detector replay or packet comparison" >&2
        exit 2
    fi
elif [[ "$resume_moving" != 0 ]]; then
    echo "REBUILD_FROM_MOVING must be 0 or 1" >&2
    exit 2
fi

h6p1g_args=()
if [[ -v H6P1G_COMPATIBILITY || -v H6P1G_COMPATIBILITY_SHA256 ]]; then
    if [[ "$resume_moving" != 1 || "$prior_restart" != 0 || "$RUN_CLASS" != RELEASE ||
          "${H6P1G_COMPATIBILITY:-}" != /* || ! "${H6P1G_COMPATIBILITY_SHA256:-}" =~ ^[a-f0-9]{64}$ ]]; then
        echo "H6P1G requires a pinned local compatibility record and RELEASE REBUILD_FROM_MOVING" >&2
        exit 2
    fi
    h6p1g_args=(--h6p1g-compatibility "$H6P1G_COMPATIBILITY"
                --h6p1g-compatibility-sha256 "$H6P1G_COMPATIBILITY_SHA256")
fi

calibration_args=()
if [[ -v CALIBRATION_URI || -v CALIBRATION_SHA256 ]]; then
    if [[ -z "${CALIBRATION_URI:-}" || ! "${CALIBRATION_SHA256:-}" =~ ^[a-f0-9]{64}$ ]]; then
        echo "Set both CALIBRATION_URI and CALIBRATION_SHA256 for a pinned calibration receipt" >&2
        exit 2
    fi
    calibration_args=(--calibration-uri "$CALIBRATION_URI" --calibration-sha256 "$CALIBRATION_SHA256")
fi
tests_from_args=()
if [[ -v TESTS_FROM ]]; then
    if [[ "$resume" != 1 || -n "$shard_action" || -z "${TESTS_FROM:-}" || ${#calibration_args[@]} -eq 0 ]]; then
        echo "TESTS_FROM requires REBUILD_FROM_CONTROLS=1, no shard mode, and CALIBRATION_URI/SHA256" >&2
        exit 2
    fi
    tests_from_args=(--tests-from "$TESTS_FROM")
fi
tier_cal_args=()
if [[ -v CALIBRATION_APPROVAL_URI || -v CALIBRATION_APPROVAL_SHA256 || -v CALIBRATION_PER_BIN_URI || -v CALIBRATION_PER_BIN_SHA256 ]]; then
    if [[ -z "${CALIBRATION_APPROVAL_URI:-}" || ! "${CALIBRATION_APPROVAL_SHA256:-}" =~ ^[a-f0-9]{64}$ || -z "${CALIBRATION_PER_BIN_URI:-}" || ! "${CALIBRATION_PER_BIN_SHA256:-}" =~ ^[a-f0-9]{64}$ ]]; then
        echo "Set CALIBRATION_APPROVAL_URI, CALIBRATION_APPROVAL_SHA256, CALIBRATION_PER_BIN_URI and CALIBRATION_PER_BIN_SHA256 together" >&2
        exit 2
    fi
    tier_cal_args=(--approval-uri "$CALIBRATION_APPROVAL_URI" --approval-sha256 "$CALIBRATION_APPROVAL_SHA256" --per-bin-uri "$CALIBRATION_PER_BIN_URI" --per-bin-sha256 "$CALIBRATION_PER_BIN_SHA256")
fi
if [[ "$RUN_CLASS" == RELEASE && -z "$shard_action" ]] && (( reaches_tiers && ! ${#tier_cal_args[@]} )); then
    echo "RELEASE tiers requires CALIBRATION_APPROVAL_URI/SHA256 and CALIBRATION_PER_BIN_URI/SHA256" >&2
    exit 2
fi
# Chained DR4 novelty (kitchain1): the static contract is frozen ahead of H6 by cat1.novelty_chain freeze;
# the kit step binds this rebuild's roster, marks and tiers to it, then builds and blind-checks the kit.
novelty_chain_args=()
if [[ -v NOVELTY_DR4_CONTRACT || -v NOVELTY_DR4_CONTRACT_SHA256 ]]; then
    if [[ -z "${NOVELTY_DR4_CONTRACT:-}" || ! "${NOVELTY_DR4_CONTRACT_SHA256:-}" =~ ^[a-f0-9]{64}$ ]]; then
        echo "Set NOVELTY_DR4_CONTRACT and NOVELTY_DR4_CONTRACT_SHA256 (64 hex) together" >&2
        exit 2
    fi
    if [[ "$last" != @(kit|release_package) || -n "${KIT_DR4_DIR:-}" ]]; then
        echo "NOVELTY_DR4_CONTRACT requires the kit or release_package stop point and no KIT_DR4_DIR" >&2
        exit 2
    fi
    novelty_chain_args=(--contract "$NOVELTY_DR4_CONTRACT" --sha256 "$NOVELTY_DR4_CONTRACT_SHA256")
fi
# relchain1: the release package step needs a run id for its manifest; checked before any work.
if [[ "$last" == release_package && ! "${RELEASE_PACKAGE_RUN_ID:-}" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ ]]; then
    echo "release_package requires RELEASE_PACKAGE_RUN_ID ([A-Za-z0-9._-], at most 128 characters)" >&2
    exit 2
fi
# RR-r385a: Tests 1, 4 and 6 are evaluated with the same pinned per_bin.json the tiers step uses, so a NOT_CALIBRATED
# G bin below covered_max_g is written as NOT_CALIBRATED instead of a pass that tiers rejects as forged.
art_evaluates=0
if [[ "$resume" == 0 && -z "$shard_action" && "$reaches_artefacts" == 1 ]] || [[ "$shard_action" == build && "$shard_step" == artefacts ]]; then
    art_evaluates=1
fi
if [[ "$RUN_CLASS" == RELEASE ]] && (( art_evaluates && ! ${#tier_cal_args[@]} )); then
    echo "RELEASE artefacts requires CALIBRATION_APPROVAL_URI/SHA256 and CALIBRATION_PER_BIN_URI/SHA256" >&2
    exit 2
fi
if [[ "$RUN_CLASS" == RELEASE && "$resume_moving" == 1 && ${#calibration_args[@]} -eq 0 ]]; then
    echo "RELEASE Phase 2 (REBUILD_FROM_MOVING=1) requires CALIBRATION_URI and CALIBRATION_SHA256" >&2
    exit 2
fi
# Controls stage-2 guard (same rule as cat1/controls.py check_stage2_sources, checked again at step controls):
# a run that reaches step controls needs both stage-2 sources in RELEASE; other run classes print the gap.
if [[ "$resume" == 0 && -z "$shard_action" && "$reaches_artefacts" == 1 && "$last" != artefacts ]]; then
    controls_gap=()
    for controls_env in REBUILD_DZA_STAGE2_SOURCE REBUILD_DZA_STAGE2_CONTROLS_SOURCE; do
        # Whitespace-only counts as unset, as .strip() does in cat1/controls.py.
        controls_value="${!controls_env:-}"
        controls_value="${controls_value//[[:space:]]/}"
        if [[ -z "$controls_value" ]]; then controls_gap+=("$controls_env"); fi
    done
    if (( ${#controls_gap[@]} )); then
        if [[ "$RUN_CLASS" == RELEASE ]]; then
            echo "RELEASE refuses the controls step without ${controls_gap[*]}: af/ast of the drawn controls stay unread" >&2
            exit 2
        fi
        echo "WARNING: controls step without ${controls_gap[*]}: Test 5 and the Test 4 astrometry are NOT_TESTABLE on every control" >&2
    fi
fi

seed() {
    # The pre-moving restore already installed just the pinned MPCORB pair.
    if [[ -v SEED_FROM && "$prior_restart" == 0 ]]; then
        python -B -m cloud.seed_run -- "$SEED_FROM" "$@"
    fi
}
if [[ "$prior_restart" == 1 ]]; then
    python -B -m cloud.h6_prior --check
elif [[ "$resume_moving" == 1 ]]; then
    python -B -m cloud.seed_run --through-moving --validate-only --manifest-sha256 "$SEED_MANIFEST_SHA256" \
        "${h6p1g_args[@]}" \
        --expected-code-sha "$WORK_CODE_SHA" --expected-run-class "$RUN_CLASS" -- "$SEED_FROM"
else
    seed
fi

if [[ ( "$resume" == 0 && -z "$shard_action" && "$reaches_artefacts" == 1 ) || "$shard_step" == artefacts ]] && (( ${#calibration_args[@]} )); then
    # Check before any rebuild stages. The later install verifies the receipt again.
    python -B -m cloud.seed_run --check-calibration "${calibration_args[@]}"
fi
tier_cal_used=$art_evaluates
if [[ -z "$shard_action" ]] && (( reaches_tiers )); then
    tier_cal_used=1
fi
if (( ${#tier_cal_args[@]} && tier_cal_used )); then
    python -B -m cloud.seed_run --check-tier-calibration "${tier_cal_args[@]}"
fi
if (( ${#novelty_chain_args[@]} )); then
    # Check the frozen static contract before any expensive stage.
    python -B -m cat1.novelty_chain check-static "${novelty_chain_args[@]}"
fi
tier_cal_dir="$RUN_SCRATCH_ROOT/tier_calibration"
art_per_bin_args=()
# The verified approval.json and per_bin.json are installed once per run; artefacts and tiers read the same files.
if (( ${#tier_cal_args[@]} && art_evaluates )); then
    art_per_bin_args=(--per-bin "$tier_cal_dir/per_bin.json")
fi

# Fail before expensive pipeline stages if offline novelty cannot be staged.
# This uses only the private snapshot store, falling back to the frozen VSX mirror when no date is sealed.
case "$last" in
    tests|legacy|packets|link_preflight|candidates|detector_replay|esa|packet_comparison) ;;
    *)
        if [[ "$resume" == 0 && "$resume_moving" == 0 && "$prior_restart" == 0 && -z "$shard_action" ]]; then
            snapshot_args=()
            if [[ -n "${NOVELTY_SNAPSHOT:-}" ]]; then snapshot_args=(--snapshot "$NOVELTY_SNAPSHOT"); fi
            python -B -m cloud.novelty_snapshot stage --out "$D/.novelty_snapshot" "${snapshot_args[@]}"
        fi
        ;;
esac

# technical: ESA_MAX_GB=40 GB default transfer budget cap (docs/PIPELINE.md:381); exceeding it stops the job with an error and cannot change science results.
esa_gb=${ESA_MAX_GB:-40}
export ESA_ENDPOINTS="${ESA_ENDPOINTS-esa,ari,obspm,aip}"
# Full-tree seed loaders install D atomically and require it to be absent.
if [[ "$resume" == 0 && "$resume_moving" == 0 && "$prior_restart" == 0 && -z "$shard_action" ]]; then
    mkdir -p "$D"
fi
mkdir -p "$L" "$out"

stage_spice_kernels() {
    unset GAIA_SPICE_KERNEL_DIR GAIA_DE440S_PATH
    local spice_root="$RUN_SCRATCH_ROOT/gaia_spice"
    local spice_report="$RUN_SCRATCH_ROOT/spice_stage.json"
    python -B -m cloud.spice_stage stage --out "$spice_root" --run-class "$RUN_CLASS" \
        --report "$spice_report"
    if [[ -f "$spice_report" ]]; then
        output_boundary publish spice_stage "$spice_report" "$out/spice_stage.json"
    fi
    if [[ -d "$spice_root/kernels" && -f "$spice_root/de440s/de440s.bsp" ]]; then
        export GAIA_SPICE_KERNEL_DIR="$spice_root/kernels"
        export GAIA_DE440S_PATH="$spice_root/de440s/de440s.bsp"
    fi
}
if [[ "$resume" == 0 && -z "$shard_action" ]] && (( reaches_moving )); then
    stage_spice_kernels
fi

declare -A completed=()
declare -A declared_unavailability=()
current_step=
complete_step() {
    local name=${current_step:-}
    [[ -n "$name" ]] || return 0
    case "$name" in
        esa|dza|sso) completed[esa]=1 ;;
        novelty_source) completed[novelty]=1 ;;
        artefacts) completed[tests]=1 ;;
        kit) completed[kit]=1; completed[kit_key]=1; completed[novelty_dr4]=1 ;;
        prepare_training_set) completed[training_set]=1 ;;
        tests) ;;
        *) completed[$name]=1 ;;
    esac
    current_step=
}

try_step() {
    "$@" || failed=1
}

save() {
    # Install finished products and declared failure reports independently of one another.
    # Large packet tables stay in D, but we validate the full packet tree before copying its reports.
    local rc=$? failed=0 name diagnostic= destination
    trap - EXIT ERR
    trap '' HUP INT TERM
    set +e
    if (( rc != 0 )); then
        case "$current_step" in
            packets|detector_replay|esa|packet_comparison|events|scan_law|ai_review|moving|controls|tiers|seed_controls|seed_moving|\
candidates|inject|classifier|practice|tables|diagnostics|panels)
                diagnostic=$current_step ;;
            dza|sso) diagnostic=esa ;;
            novelty_source) diagnostic=novelty ;;
            artefacts) diagnostic=tests ;;
            prepare_training_set|training_set|merge_training_set) diagnostic=training_set ;;
            legacy_items) diagnostic=legacy_items_key ;;
            kit) diagnostic=kit_key ;;
        esac
    fi
    for name in candidates detector_replay esa packet_comparison novelty events scan_law ai_review moving calibration tests controls tiers seed_controls seed_moving training_set inject features classifier practice legacy_items_packets legacy_items_key tables diagnostics panels novelty_dr4 kit kit_key release_package; do
        if [[ "$shard_action" == merge && "$name" != "$shard_step" && "$name" != "${shard_step}_"* && ! ( "$shard_step" == artefacts && ( "$name" == tests || "$name" == calibration ) ) && ! ( "$shard_step" == scan_law && "$name" == events ) ]]; then continue; fi
        if [[ ! -e "$D/$name" && ! -L "$D/$name" ]]; then continue; fi
        if [[ "$name" == tables ]] && compgen -G "$D/tables/04_*" >/dev/null; then
            echo "tables: refusing to save a directory with withdrawn table output" >&2
            failed=1
            continue
        fi
        if [[ "${completed[$name]:-0}" == 1 ]]; then
            if [[ "$name" == tiers && ! -f "$D/tiers/SHA256SUMS" ]]; then continue; fi
            if [[ "$name" == tables && ! -f "$D/tables/SHA256SUMS" ]]; then continue; fi
            if [[ "$name" == training_set && "${training_set_ready:-0}" != 1 ]]; then continue; fi
            if [[ "$name" == inject && "${inject_ready:-0}" != 1 ]]; then continue; fi
            if [[ "$name" == practice && "${practice_ready:-0}" != 1 ]]; then continue; fi
            if [[ "$name" == legacy_items_@(packets|key) && "${legacy_items_ready:-0}" != 1 ]]; then continue; fi
            if [[ "$name" == @(kit|kit_key|novelty_dr4) && "${kit_ready:-0}" != 1 ]]; then continue; fi
            if [[ "$name" == novelty_dr4 && "${novelty_dr4_ready:-0}" != 1 ]]; then continue; fi
            if [[ "$name" == release_package && "${release_package_ready:-0}" != 1 ]]; then continue; fi
            try_step output_boundary publish "$name" "$D/$name" "$out/$name"
        elif [[ "$name" == "$diagnostic" ]]; then
            # Keep reports from unvalidated builds separate from products that can seed another run.
            case "$name" in
                detector_replay) destination=$out/$name ;;
                *) destination=$out/failure_diagnostics/$name ;;
            esac
            try_step output_boundary publish "$name" "$D/$name" "$destination" --diagnostics
        fi
    done
    if [[ ( "${completed[packets]:-0}" == 1 || "$diagnostic" == packets ) && -d "$D/packets" ]]; then
        try_step output_boundary publish packets "$D/packets" "$out/packets" --diagnostics
    fi
    if [[ -f "$D/training_shards.json" ]]; then
        if [[ "${training_set_ready:-0}" == 1 ]]; then
            try_step output_boundary publish training_shards "$D/training_shards.json" "$out/training_shards.json"
        elif [[ "$diagnostic" == training_set ]]; then
            try_step output_boundary publish training_shards "$D/training_shards.json" \
                "$out/failure_diagnostics/training_shards.json"
        fi
    fi
    if (( stage1_kit )) && [[ "${kit_ready:-0}" == 1 && "${completed[kit]:-0}" == 1 && $failed == 0 ]]; then
        try_step output_boundary publish stage1_scope "$RUN_SCRATCH_ROOT/stage1_scope.json" "$out/stage1_scope.json"
    fi
    # End marker last: only after the kit and its key were published without error.
    if [[ "${kit_ready:-0}" == 1 && "${completed[kit]:-0}" == 1 && $failed == 0 && -f "$D/kit_ready.json" ]]; then
        try_step output_boundary publish kit_ready "$D/kit_ready.json" "$out/kit_ready.json"
    fi
    try_step output_boundary stamp "$out"
    try_step cleanup_scratch
    if (( rc == 0 && failed != 0 )); then rc=1; fi
    exit "$rc"
}
trap save EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

step() {
    complete_step
    current_step=$1
    local ts
    ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    printf '== %s %s\n' "$ts" "$1"
    if [[ -n "${declared_unavailability[$1]+x}" ]]; then
        printf '%s\n' "${declared_unavailability[$1]}"
    else
        local announce_args=()
        if [[ "${shard_action:-}" == build ]]; then announce_args=(--shard-build); fi
        python -B -m cat1.esa_gaps announce "$1" "${announce_args[@]}"
    fi
    if [[ "$1" == "$last" ]]; then stop_after=1; fi
}
report_status() {
    printf "== %s, test exit code %s, ESA exit codes %s %s %s, DZA exit code %s, detector replay exit code %s, novelty exit code %s, scan-law exit code %s, controls exit code %s, training_set exit code %s, inject exit code %s, features exit code %s, classifier exit code %s, practice exit code %s\n" \
        "$1" "${tests_rc-not run}" "${esa_rc-not run}" "not run" "${sso_rc-not run}" "${dza_rc-not run}" \
        "${detector_rc-not run}" "${novelty_rc-not run}" "${scan_law_rc-not run}" "${controls_rc-not run}" \
        "${training_set_rc-not run}" "${inject_rc-not run}" "${features_rc-not run}" "${classifier_rc-not run}" \
        "${practice_rc-not run}"
}
check_rc() {
    if (( $2 != 0 )); then
        report_status "failed at step $1"
        printf 'run summary: failed_step=%s failed_steps=1 exit_code=%s\n' "$1" "$2"
        exit "$2"
    fi
}
done_if_last() {
    complete_step
    if [[ -n "${stop_after:-}" ]]; then
        if [[ -n "${fixture_requested_last:-}" ]]; then
            # Missing stays missing: no stand-in output for the steps from the frontier on.
            report_status "fixture rehearsal stopped before step $fixture_frontier"
            printf 'REHEARSAL_NOT_YET_RUNNABLE step=%s requested_last=%s missing_package=%s reason=%s\n' \
                "$fixture_frontier" "$fixture_requested_last" "$fixture_missing_package" "$fixture_frontier_reason"
            exit 3
        fi
        report_status "stopped after step $last"
        exit 0
    fi
}

finish_training() {
    local build_rc=0
    python -B -m cat1.training_set build --data "$D" --events training_set/events/sources.parquet \
        --metadata training_set/esa/source.parquet || build_rc=$?
    if (( build_rc <= 1 )) && ! python -B -m cloud.c1_inputs check-training --data "$D"; then
        echo "training_set: missing or incomplete build outputs" >&2
        build_rc=2
    fi
    if (( build_rc > training_set_rc )); then training_set_rc=$build_rc; fi
    check_rc training_set "$training_set_rc"
    training_set_ready=1
}

trap 'check_rc "${current_step:-setup}" "$?"' ERR

load_declared_unavailability() {
    local announce_args=() table row step_name line
    local -a rows=()
    if [[ "${shard_action:-}" == build ]]; then announce_args=(--shard-build); fi
    table=$(python -B -m cat1.esa_gaps table "${announce_args[@]}")
    mapfile -t rows <<< "$table"
    for row in "${rows[@]}"; do
        [[ -n "$row" ]] || continue
        step_name=${row%%$'\t'*}
        line=${row#*$'\t'}
        declared_unavailability[$step_name]=$line
    done
}
load_declared_unavailability

if [[ -n "$shard_action" ]]; then
    shard_max_gb=${TRAINING_ESA_MAX_GB:-$esa_gb}
    if [[ "$shard_step" == scan_law ]]; then
        # technical: SCAN_LAW_MAX_GB=2 GB default transfer budget cap (cat1/controls.py:36, docs/PIPELINE.md:381); exceeding it stops the job with an error and cannot change science results.
        shard_max_gb=${SCAN_LAW_MAX_GB:-2}
    elif [[ "$shard_step" == esa ]]; then
        shard_max_gb=$esa_gb
    fi
    args=("$shard_action" "$shard_step" --data "$D" --bucket-prefix "$GS_PREFIX"
          --max-gb "$shard_max_gb"
          --bulk-max-gb "${TRAINING_BULK_MAX_GB:-${ESA_BULK_MAX_GB:-80}}")
    if [[ "$shard_step" == novelty ]]; then
        snapshot_args=()
        if [[ -n "${NOVELTY_SNAPSHOT:-}" ]]; then snapshot_args=(--snapshot "$NOVELTY_SNAPSHOT"); fi
        python -B -m cloud.novelty_snapshot stage --out "$RUN_SCRATCH_ROOT/.novelty_snapshot" "${snapshot_args[@]}"
        args+=(--snapshot "$RUN_SCRATCH_ROOT/.novelty_snapshot")
    fi
    if [[ "$shard_step" == artefacts && ${#calibration_args[@]} -gt 0 ]]; then
        args+=("${calibration_args[@]}")
    fi
    if [[ "$shard_step" == artefacts && "$shard_action" == build && ${#g7_args[@]} -gt 0 ]]; then
        args+=("${g7_args[@]}")
    fi
    if [[ "$shard_step" == artefacts && "$shard_action" == build && ${#art_per_bin_args[@]} -gt 0 ]]; then
        python -B -m cloud.seed_run --install-tier-calibration "$tier_cal_dir" "${tier_cal_args[@]}"
        args+=("${art_per_bin_args[@]}")
    fi
    if [[ "$shard_action" == build ]]; then
        # Checkpoints have a stable run prefix. Do not copy the seed or partial data to the attempt output.
        if [[ "$last" == novelty ]]; then
            step novelty_source
        else
            step "$last"
        fi
        trap cleanup_scratch EXIT
        STAGE2B_VM_WORKER=1 python -B -m cloud.shard_steps "${args[@]}"
        exit 0
    fi
    case "$shard_step" in
        esa|events|artefacts|scan_law|novelty)
            if [[ "$shard_step" == novelty ]]; then
                step novelty_source
            else
                step "$shard_step"
            fi
            python -B -m cloud.shard_steps "${args[@]}"
            if [[ "$shard_step" == esa ]]; then
                # PC1 = (a): stage the Eq. 75 source table once in the merged esa output, so every events worker seed has it.
                python -B -m cat1.source_astrometry --data "$D"
            fi
            case "$shard_step" in
                artefacts)
                    python -B -m cat1.calibration_receipt --data "$D"
                    completed[tests]=1
                    if (( ${#calibration_args[@]} )); then completed[calibration]=1; fi
                    ;;
                scan_law)
                    completed[scan_law]=1
                    completed[events]=1
                    ;;
                *) completed[$shard_step]=1 ;;
            esac
            exit 0
            ;;
    esac
    if [[ "$shard_step" == legacy_items ]]; then
        step legacy_items
        python -B -m cloud.shard_steps "${args[@]}"
        legacy_items_ready=1
        completed[legacy_items_packets]=1
        completed[legacy_items_key]=1
        exit 0
    fi
    step merge_training_set
    training_set_rc=0
    python -B -m cloud.shard_steps "${args[@]}" || training_set_rc=$?
    if (( training_set_rc <= 1 )) && [[ ! -f "$D/training_shards.json" ]]; then
        echo "training_set: missing shard merge receipt" >&2
        training_set_rc=2
    fi
    check_rc training_set "$training_set_rc"
    finish_training
    completed[training_set]=1
    exit 0
fi

if [[ -n "$fixture_root" ]]; then
    # The rehearsal itself runs inside the suite; the full suite runs through /work/suite.sh. pytest.txt stays missing.
    echo 'FIXTURE_REHEARSAL step=tests not run: the full suite is not nested inside its own rehearsal'
else
step tests
tests_rc=0
test_env=()
for var in PATH HOME USER LANG LC_ALL LC_COLLATE LC_CTYPE LC_MESSAGES LC_MONETARY LC_NUMERIC LC_TIME TZ VIRTUAL_ENV PYTHONDONTWRITEBYTECODE PYTHONHASHSEED PYTHONPYCACHEPREFIX; do
    if [[ -v "$var" ]]; then
        test_env+=("$var=${!var}")
    fi
done
test_env+=(PYTHONDONTWRITEBYTECODE=1)
# technical: cap pytest-xdist workers on the rebuild VM at 8 (or nproc when smaller); parallelism only reduces test wall time and cannot change test verdicts or scientific results.
pytest_workers_cap=8
pytest_workers=$(nproc)
if [[ ! "$pytest_workers" =~ ^[1-9][0-9]*$ ]]; then
    echo "nproc returned an invalid worker count: $pytest_workers" >&2
    exit 2
fi
if (( pytest_workers > pytest_workers_cap )); then
    pytest_workers=$pytest_workers_cap
fi
env -i "${test_env[@]}" python -B -m pytest -n "$pytest_workers" -q -p no:cacheprovider tests > "$RUN_SCRATCH_ROOT/pytest.txt" 2>&1 || tests_rc=$?
output_boundary publish pytest "$RUN_SCRATCH_ROOT/pytest.txt" "$out/pytest.txt"
tail -n 3 "$out/pytest.txt"
check_rc tests "$tests_rc"
done_if_last
fi

step legacy
sum=$(awk '$2 == "legacy_inputs_20261205.tar.gz" {print $1}' "$input_sums")
gcloud storage cp "$bucket/v1_release/inputs/legacy_inputs_20261205.tar.gz" "$RUN_SCRATCH_ROOT/legacy.tar.gz" "$project"
# Here-strings, not pipelines: a checker that exits before reading (SIGPIPE, 141 under pipefail) must not fail a step (r100pipe1).
sha256sum --check <<< "$sum  $RUN_SCRATCH_ROOT/legacy.tar.gz"
# The pinned archive can still contain withdrawn orbit inputs. Do not extract them.
tar --exclude='final_v4_upload_staging/04_*' --exclude='phase2_flagship_mcmc_orbits' \
    -xzf "$RUN_SCRATCH_ROOT/legacy.tar.gz" -C "$L"
old=$L/phase2_mega_release_prep/final_v4_upload_staging
ledger=$L/phase2_mega_release_prep/outputs/mega_catalog_all_audited_verdicts.csv
done_if_last

if [[ "$resume" == 1 ]]; then
    step seed_controls
    controls_rc=0
    python -B -m cloud.seed_run --through-controls "${calibration_args[@]}" "${tests_from_args[@]}" -- "$SEED_FROM" "$D" || controls_rc=$?
    if (( controls_rc == 1 )) && [[ ! -f "$D/seed_controls/seed.json" ]]; then
        echo "controls: exit code 1 without a seed receipt" >&2
        controls_rc=2
    fi
    check_rc controls "$controls_rc"
    cp -P -- "$D/link_changes.json" "$D/link_change_decision.json" "$RUN_SCRATCH_ROOT/"
    for name in link_changes link_change_decision; do
        output_boundary publish "$name" "$RUN_SCRATCH_ROOT/$name.json" "$out/$name.json"
    done
    python -B -m cat1.events --data "$D" --check-provenance
    python -B -m cat1.calibration_receipt --data "$D"
    for name in candidates esa novelty events scan_law moving calibration tests controls seed_controls; do
        completed[$name]=1
    done
fi
if [[ "$resume_moving" == 1 ]]; then
    step seed_moving
    python -B -m cloud.seed_run --through-moving --manifest-sha256 "$SEED_MANIFEST_SHA256" \
        "${h6p1g_args[@]}" \
        --expected-code-sha "$WORK_CODE_SHA" --expected-run-class "$RUN_CLASS" -- "$SEED_FROM" "$D"
    cp -P -- "$D/link_changes.json" "$D/link_change_decision.json" "$RUN_SCRATCH_ROOT/"
    for name in link_changes link_change_decision; do
        output_boundary publish "$name" "$RUN_SCRATCH_ROOT/$name.json" "$out/$name.json"
    done
    python -B -m cat1.events --data "$D" --check-provenance
    for name in candidates esa novelty events scan_law ai_review moving seed_moving; do
        if [[ -e "$D/$name" ]]; then completed[$name]=1; fi
    done
fi

if [[ "$prior_restart" == 1 ]]; then
    step seed_moving
    python -B -m cloud.seed_run --stage-runlist "$RUN_SCRATCH_ROOT/runlist_20261207.parquet"
    python -B -m cloud.h6_prior moving
    for name in link_changes link_change_decision; do
        cp -P -- "$D/$name.json" "$RUN_SCRATCH_ROOT/$name.json"
        output_boundary publish "$name" "$RUN_SCRATCH_ROOT/$name.json" "$out/$name.json"
    done
    for name in candidates esa novelty events scan_law ai_review; do
        completed[$name]=1
    done
fi

step packets
packets_rc=0
if [[ -e "$D/packets/summary.json" || -L "$D/packets/summary.json" ]]; then
    echo 'Packet extraction requires fresh output' >&2
    exit 2
fi
python -B -m cat1.extract_packets --src "$input_root/phase2_stage2b" --out "$D/packets" --workers 16 || packets_rc=$?
check_rc packets "$packets_rc"
done_if_last

if [[ "$resume" == 0 && "$resume_moving" == 0 ]]; then
if [[ "$prior_restart" == 0 ]]; then
step link_preflight
link_rc=0
# Evaluate the saved report even when link_preflight is the requested last step.
link_gate_args=()
link_report="$RUN_SCRATCH_ROOT/link_changes.json"
link_decision="$RUN_SCRATCH_ROOT/link_change_decision.json"
if link_counts=$(python -B -m tools.count_link_changes --data "$D" --old-tables "$old" --ledger "$ledger") &&
    [[ -n "$link_counts" ]] && printf '%s\n' "$link_counts" > "$link_report"; then
    output_boundary publish link_changes "$link_report" "$out/link_changes.json"
    cat -- "$out/link_changes.json"
else
    rm -f -- "$link_report"
    link_gate_args+=(--count-unavailable)
fi
python -B -m cloud.link_approval "$out/link_changes.json" "$link_decision" "${link_gate_args[@]}" || link_rc=$?
# An OWNER_STOP still needs its decision report. A successful gate must have one.
if (( link_rc == 0 )) || [[ -e "$link_decision" || -L "$link_decision" ]]; then
    output_boundary publish link_change_decision "$link_decision" "$out/link_change_decision.json"
fi
check_rc link_preflight "$link_rc"
done_if_last

step candidates
remark_args=()
if [[ -n ${C1_REPLAY_MARKS:-} ]]; then
    remark_args=(--replay-marks "$C1_REPLAY_MARKS")
fi
roster_args=()
if [[ "$RUN_CLASS" == RELEASE ]]; then
    runlist_path="$RUN_SCRATCH_ROOT/runlist_20261207.parquet"
    python -B -m cloud.seed_run --stage-runlist "$runlist_path"
    roster_args=(--roster runlist --run-list "$runlist_path")
elif (( rehearsal_100 )); then
    if [[ -n "$rehearsal_runlist" ]]; then
        runlist_path=$rehearsal_runlist
    else
        runlist_path="$RUN_SCRATCH_ROOT/runlist_20261207.parquet"
        python -B -m cloud.seed_run --stage-runlist "$runlist_path"
    fi
    roster_args=(--roster runlist --run-list "$runlist_path")
    rehearsal_targets="$RUN_SCRATCH_ROOT/rehearsal_100_targets.parquet"
    rehearsal_manifest="$RUN_SCRATCH_ROOT/rehearsal_100_seed.json"
    rehearsal_seed_args=()
    if [[ -n "$rehearsal_seed" ]]; then
        rehearsal_seed_args=(--seed "$rehearsal_seed")
    fi
    python -B -m cat1.tiers draw-rehearsal --runlist "$runlist_path" --out "$rehearsal_targets" \
        --manifest "$rehearsal_manifest" "${rehearsal_seed_args[@]}"
    output_boundary publish rehearsal_seed "$rehearsal_manifest" "$out/rehearsal_100_seed.json"
    rebuild_targets=$rehearsal_targets
    export ESA_FULL_TARGETS="$rebuild_targets"
fi
target_args=()
if [[ -n ${rebuild_targets:-} ]]; then
    target_args=(--targets "$rebuild_targets")
fi
python -B -m cat1.candidates --data "$D" --old-tables "$old" --ledger "$ledger" "${roster_args[@]}" "${remark_args[@]}" "${target_args[@]}"
done_if_last

step detector_replay
# Replay is a separate cloud job unless explicitly included in a longer rebuild.
if [[ "$last" == detector_replay || "${RUN_DETECTOR_REPLAY:-0}" == 1 ]]; then
    detector_rc=0
    replay_out="$D/detector_replay"
    mkdir -p "$replay_out"
    replay_venv=/work/detector-venv
    if ! (python -B -m venv "$replay_venv" &&
        "$replay_venv/bin/python" -B -m pip install --no-cache-dir -r requirements-detector.txt); then
        detector_rc=1
        printf '%s\n' '{"status":"infrastructure_failure","error":{"stage":"detector_environment"}}' > "$RUN_SCRATCH_ROOT/detector-report.json"
        mv -- "$RUN_SCRATCH_ROOT/detector-report.json" "$replay_out/report.json"
    else
        OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1 \
            "$replay_venv/bin/python" -B -m cat1.detector_replay --data "$D" --region 9002 --bucket "$bucket" \
            --old-tables "$old" || detector_rc=1
    fi
    check_rc detector_replay "$detector_rc"
else
    current_step=
fi
done_if_last

step esa
esa_rc=0
unset 'completed[esa]'
seed "$D/esa"
python -B -m cat1.fetch_esa --data "$D" --max-gb "$esa_gb" candidate-sources --rebuild || esa_rc=$?
check_rc esa "$esa_rc"
# PC1 = (a): per-source DR4 astrometry for the Eq. 75 AL offset of Test 2, from the verified GaiaSource copy.
python -B -m cat1.source_astrometry --data "$D" || esa_rc=$?
check_rc esa "$esa_rc"
done_if_last

step packet_comparison
if [[ "$last" == packet_comparison || "${RUN_PACKET_COMPARISON:-0}" == 1 ]]; then
    python -B -m cat1.packet_comparison --data "$D"
else
    current_step=
fi
done_if_last

step novelty_source
novelty_rc=0
# Clear old results before Python starts, even if it fails before entering the novelty CLI.
rm -f -- "$D/novelty/sources.parquet" "$D/novelty/matches.parquet" "$D/novelty/shares.parquet"
rm -f -- "$D/novelty/endpoints.parquet"
rm -f -- "$D/novelty/log.parquet" "$D/novelty/snapshot_manifest.json"
python -B -m cat1.novelty --data "$D" --snapshot "$D/.novelty_snapshot" || novelty_rc=$?
if (( novelty_rc == 1 )) && [[ ! -f "$D/novelty/sources.parquet" ]]; then
    echo "novelty: exit code 1 without a current source summary" >&2
    novelty_rc=2
fi
check_rc novelty_source "$novelty_rc"
done_if_last

# Retain the named stop points. Candidate epoch recovery must never call ESA/DZA fallback.
step esa_bulk
done_if_last

step dza
dza_rc=0
unset 'completed[esa]'
python -B -m cat1.dza_stage2 --data "$D" --rebuild || dza_rc=$?
check_rc dza "$dza_rc"
done_if_last

# The events stop point includes commanded angle materialization.
step events
python -B -m cat1.events --data "$D"

step scan_law
scan_law_rc=0
python -B -m cat1.scan_law --uniform --data "$D" --bucket-prefix "$GS_PREFIX" --max-gb "${SCAN_LAW_MAX_GB:-2}" || scan_law_rc=$?
check_rc scan_law "$scan_law_rc"
done_if_last

step ai_review
# Descriptive Gaia DR4 binary columns for Tables 12 and 13 (ebcol1); reads only verified bucket copies, fails closed.
python -B -m cat1.dr4_binary --candidates "$D/candidates/candidates.parquet" \
    --table12 "$old/12_all_5166_verification_evaluations_v4.csv" --out "$D/ai_review"
python -B cat1/ai_review.py --table12 "$old/12_all_5166_verification_evaluations_v4.csv" \
    --sol "$L/phase2_mega_release_prep/cloud_verdicts_sync/sol" \
    --astra "$L/phase2_mega_release_prep/cloud_verdicts_sync/astra" \
    --packet-ledger "$ledger" --astra-local "$L/stage2b_sol_pool/astra_blind_waves" --out "$D/ai_review" \
    --dr4-binary "$D/ai_review/dr4_binary.parquet"
done_if_last


step sso
sso_rc=0
unset 'completed[esa]'
# Read the complete private staging copy with this VM's service account, not the ESA HTTP client.
python -B -m cat1.fetch_esa --data "$D" candidate-sso --rebuild || sso_rc=$?
check_rc sso "$sso_rc"
done_if_last

fi
step moving
seed "$D/moving"
workers=$(nproc)
moving_args=()
for cls in ${HORIZONS_LIVE_CLASSES:-}; do
    moving_args+=(--live-class "$cls")
done
if [[ -n "${HORIZONS_DEMAND_PLAN_PATH:-}" ]]; then
    moving_args+=(--demand-plan "$HORIZONS_DEMAND_PLAN_PATH")
fi
python -B -m cat1.moving_objects --data "$D" --workers "$workers" "${moving_args[@]}" "${g7_args[@]}"
done_if_last
fi

if [[ "$resume" == 0 ]]; then
current_step=calibration
if (( ${#calibration_args[@]} )); then
    python -B -m cloud.seed_run --install-calibration "$D" "${calibration_args[@]}"
    completed[calibration]=1
elif [[ -e "$D/calibration" || -L "$D/calibration" ]]; then
    echo "Unexpected calibration directory in a rebuild without a receipt pin" >&2
    exit 2
fi
current_step=
step artefacts
if (( ${#art_per_bin_args[@]} )); then
    python -B -m cloud.seed_run --install-tier-calibration "$tier_cal_dir" "${tier_cal_args[@]}"
fi
if (( stage1_kit )); then
    # K3FEN. One pinned run list for the scoring, campaign and final package checks.
    stage1_list="$RUN_SCRATCH_ROOT/runlist_20261207.parquet"
    python -B -m cloud.seed_run --stage-runlist "$stage1_list"
    # technical: descriptor 3 transmits only a checked digest. Bare assignments
    # propagate nonzero child status to the existing strict shell and its trap.
    projected=$(python -B -m cloud.scoring_run project --data "$D" "${g7_args[@]}" 3>&1 1>&2)
    declare -r projected
else
    python -B -m cat1.artefact_tests --data "$D" "${g7_args[@]}" "${art_per_bin_args[@]}"
fi
python -B -m cat1.calibration_receipt --data "$D"
done_if_last

step controls
controls_rc=0
workers=$(nproc)
if (( stage1_kit )); then
    controlled=$(python -B -m cloud.scoring_run controls --data "$D" "${g7_args[@]}" --pin "$projected" --bucket-prefix "$GS_PREFIX" --workers "$workers" \
        --max-gb "${CONTROLS_ESA_MAX_GB:-$esa_gb}" --bulk-max-gb "${CONTROLS_BULK_MAX_GB:-${ESA_BULK_MAX_GB:-80}}" \
        --scan-law-max-gb "${SCAN_LAW_MAX_GB:-2}" 3>&1 1>&2)
    declare -r controlled
else
    python -B -m cat1.controls --data "$D" --bucket-prefix "$GS_PREFIX" --workers "$workers" \
        --max-gb "${CONTROLS_ESA_MAX_GB:-$esa_gb}" --bulk-max-gb "${CONTROLS_BULK_MAX_GB:-${ESA_BULK_MAX_GB:-80}}" \
        --scan-law-max-gb "${SCAN_LAW_MAX_GB:-2}" "${g7_args[@]}" ||
        controls_rc=$?
check_rc controls "$controls_rc"
fi
python -B -m cat1.calibration_receipt --data "$D" --controls
done_if_last
fi

step tiers
tiers_rc=0
tiers_args=(--run-class "$RUN_CLASS")
if [[ "$RUN_CLASS" == RELEASE ]]; then
    runlist_sha=$(python -B -c 'from cat1.dza_runlist import RUNLIST_SHA256; print(RUNLIST_SHA256)')
    tiers_args+=(--require-admitted-receipt --run-list-sha256 "$runlist_sha")
fi
if (( ${#tier_cal_args[@]} )); then
    if [[ ! -e "$tier_cal_dir" ]]; then
        python -B -m cloud.seed_run --install-tier-calibration "$tier_cal_dir" "${tier_cal_args[@]}" || tiers_rc=$?
    fi
    check_rc tiers "$tiers_rc"
    tiers_args+=(--approval "$tier_cal_dir/approval.json" --per-bin "$tier_cal_dir/per_bin.json")
fi
if (( rehearsal_100 )); then
    tiers_args+=(--rehearsal-100)
    if [[ -n "$rehearsal_seed" ]]; then
        tiers_args+=(--seed "$rehearsal_seed")
    fi
fi
if (( !stage1_kit )); then
    python -B -m cat1.tiers --data "$D" "${tiers_args[@]}" || tiers_rc=$?
else
    scored=$(python -B -m cloud.scoring_run tiers --data "$D" "${g7_args[@]}" --pin "$controlled" 3>&1 1>&2)
    declare -r scored
fi
check_rc tiers "$tiers_rc"
done_if_last

stage_campaign() {
campaign=$L/phase2_turbo_c_all57k_miner/inputs/all57k_targets.parquet
if [[ ! -f "$campaign" ]]; then
    campaign=$L/all57k_targets.parquet
    if [[ ! "${C1_CAMPAIGN_SHA256:-}" =~ ^[0-9a-f]{64}$ ]]; then
        echo "Stage the campaign parquet in the legacy inputs or set C1_CAMPAIGN_SHA256 for the standalone input" >&2
        exit 2
    elif ! (staged_campaign="$RUN_SCRATCH_ROOT/all57k_targets.parquet"
            gcloud storage cp "$bucket/v1_release/inputs/all57k_targets.parquet" "$staged_campaign" "$project" &&
            sha256sum --check <<< "$C1_CAMPAIGN_SHA256  $staged_campaign" &&
            output_boundary publish legacy_campaign "$staged_campaign" "$campaign"); then
        exit 2
    fi
fi
}

if (( stage1_kit )); then
    echo "== Stage 1 only: checking campaign, controls and full roster. C1 deferred to stage 2."
    stage_campaign
    stage1_args=(--data "$D" --campaign "$campaign" --old-tables "$old" --run-list "$stage1_list")
    python -B -m cloud.c1_inputs check-stage1 "${stage1_args[@]}"
else
if [[ "$last" == prepare_training_set ]]; then
    step prepare_training_set
else
    step training_set
fi
training_set_rc=0
if [[ -v TRAINING_FROM ]]; then
    python -B -m cloud.shard_steps continue training_set --data "$D" || training_set_rc=$?
    if (( training_set_rc <= 1 )) && ! python -B -m cloud.c1_inputs check-training --data "$D"; then
        echo "training_set: missing or incomplete restored build outputs" >&2
        training_set_rc=2
    fi
    check_rc training_set "$training_set_rc"
    done_if_last
else
stage_campaign
python -B -m cloud.c1_inputs prepare --data "$D" --campaign "$campaign" --old-tables "$old" || training_set_rc=2
check_rc training_set "$training_set_rc"
python -B -m cat1.training_set plan --data "$D" --candidates esa/source.parquet || training_set_rc=2
check_rc training_set "$training_set_rc"
python -B -m cloud.c1_inputs fetch-pools --data "$D" --max-gb "${TRAINING_POOL_MAX_GB:-2}" || training_set_rc=2
check_rc training_set "$training_set_rc"
python -B -m cat1.training_set draw --data "$D" --candidates esa/source.parquet \
    --exclude-campaign training_set/exclusions/campaign.parquet \
    --exclude-table-01 training_set/exclusions/table-01.parquet --exclude-table-02 training_set/exclusions/table-02.parquet \
    --exclude-positive-controls controls/positive/sample.parquet --exclude-negative-controls controls/negative/sample.parquet \
    --exclude-blind-items training_set/exclusions/blind-pool.parquet || training_set_rc=$?
if [[ "$last" == prepare_training_set ]]; then
    if (( training_set_rc <= 1 )) && ! python -B -m cloud.c1_inputs check-draw --data "$D"; then
        echo "training_set: missing or inconsistent frozen draw" >&2
        training_set_rc=2
    fi
    check_rc training_set "$training_set_rc"
    training_set_ready=1
    done_if_last
fi
check_rc training_set "$training_set_rc"
python -B -m cloud.c1_inputs fetch-events --data "$D" --bucket-prefix "$GS_PREFIX" \
    --max-gb "${TRAINING_ESA_MAX_GB:-$esa_gb}" --bulk-max-gb "${TRAINING_BULK_MAX_GB:-${ESA_BULK_MAX_GB:-80}}" ||
    training_set_rc=$?
check_rc training_set "$training_set_rc"
finish_training
done_if_last
fi

step inject
inject_rc=0
python -B -m cloud.c1_inputs inject --data "$D" || inject_rc=$?
if (( inject_rc <= 1 )) && [[ ! -f "$D/inject/items.parquet" || ! -f "$D/inject/transits.parquet" ||
                             ! -f "$D/inject/private_key.json" || ! -f "$D/inject/summary.json" ]]; then
    echo "inject: missing required output" >&2
    inject_rc=2
fi
check_rc inject "$inject_rc"
inject_ready=1
done_if_last

step features
features_rc=0
mkdir -p "$D/features" || features_rc=$?
check_rc features "$features_rc"
python -B -m cat1.features --data "$D" --items inject/items.parquet --transits inject/transits.parquet \
    --output features/training.parquet || features_rc=$?
check_rc features "$features_rc"
done_if_last

step classifier
classifier_rc=0
code_commit=()
if [[ -n "${WORK_CODE_SHA:-}" ]]; then code_commit=(--code-commit "$WORK_CODE_SHA"); fi
python -B -m cat1.classifier train --data "$D" --items inject/items.parquet \
    --features features/training.parquet "${code_commit[@]}" || classifier_rc=$?
check_rc classifier "$classifier_rc"
python -B -m cat1.classifier evaluate --data "$D" --items inject/items.parquet \
    --features features/training.parquet --split test || classifier_rc=$?
check_rc classifier "$classifier_rc"
done_if_last

step practice
practice_rc=0
python -B -m cat1.practice_set --data "$D" --items training_set/private/items.parquet \
    --transits inject/transits.parquet --injections inject/private_key.json || practice_rc=$?
if (( practice_rc <= 1 )) && [[ ! -f "$D/practice/manifest.json" || ! -f "$D/practice/answers.json" ||
                               ! -f "$D/practice/index.html" ]]; then
    echo "practice: missing required output" >&2
    practice_rc=2
fi
check_rc practice "$practice_rc"
practice_ready=1
done_if_last
fi
# end of the auxiliary C1 chain

output_boundary stamp-data "$D"

step tables
tables_scope_args=(--expect-withdrawn-roster)
if [[ -n ${rebuild_targets:-} ]]; then
    tables_scope_args=(--targets "$rebuild_targets")
fi
# Dip cause hint input (dipprod1, owner DIPCAUSE = (a)): per-event features of every events/lightcurve.parquet source,
# create-only checkpoints in $D/dip_features/parts, reused on resume; the tables step stops without the product.
python -B -m cat1.dip_features --data "$D" --produce
python -B -m cat1.tables --data "$D" --old-tables "$old" \
    "${tables_scope_args[@]}" "${g7_args[@]}" "${also_reported_args[@]}"
if (( stage1_kit )); then
    python -B -m cloud.scoring_run tables --data "$D" "${g7_args[@]}" --pin "$scored"
fi
# Keep the dip features with the run outputs (r667 LOW 1); no later step reads $D/dip_features. A copy already
# published by an earlier attempt of this run stays unchanged (create-only), as for kit_unresolved. The tables step
# above already stopped if the product was missing, so the -d test only skips runs whose tables step never read it.
if [[ -e "$out/dip_features" || -L "$out/dip_features" ]]; then
    echo "dip_features already published; leaving both copies unchanged" >&2
elif [[ -d "$D/dip_features" ]]; then
    output_boundary publish dip_features "$D/dip_features" "$out/dip_features"
fi
done_if_last

step diagnostics
# Post-tiers acyclic roster pass (FC4(a), M-r473-1): when verified tiers/tiers.parquet admits
# any non-fixed Tier A sources, widen bucket-only ESA and events rosters before Table 15 and review_kit.
if [[ -f "$D/tiers/tiers.parquet" ]]; then
    nf_prov_args=()
    if [[ -n "${NON_FIXED_EVENT_PROVENANCE:-}" ]]; then nf_prov_args=(--non-fixed-provenance "$NON_FIXED_EVENT_PROVENANCE"); fi
    python -B -m cat1.fetch_esa --data "$D" --max-gb "$esa_gb" candidate-sources --rebuild --admit-verified-tiers --if-non-fixed-admitted
    python -B -m cat1.events --data "$D" --admit-verified-tiers --if-non-fixed-admitted "${nf_prov_args[@]}"
fi
python -B -m cat1.diagnostics --data "$D"
done_if_last

step panels
sum=$(awk '$2 == "proof_panels_gold_silver.zip" {print $1}' "$input_sums")
gcloud storage cp "$bucket/v1_release/inputs/proof_panels_gold_silver.zip" "$RUN_SCRATCH_ROOT/panels.zip" "$project"
sha256sum --check <<< "$sum  $RUN_SCRATCH_ROOT/panels.zip"
python -B -m cat1.proof_panels --zip "$RUN_SCRATCH_ROOT/panels.zip" --candidates "$D/candidates/candidates.parquet" \
    --classes "$D/tables/classes.parquet" --out "$D/panels"
done_if_last

step kit
kit_args=()
if [[ -n "${KIT_DR4_DIR:-}" ]]; then kit_args=(--dr4-dir "$KIT_DR4_DIR"); fi
if [[ -e "$D/kit_unresolved" || -L "$D/kit_unresolved" ]]; then
    echo "kit_unresolved already exists; use a fresh output directory" >&2
    exit 2
fi
if [[ -e "$D/kit_ready.json" || -L "$D/kit_ready.json" ]]; then
    echo "kit_ready.json already exists; use a fresh output directory" >&2
    exit 2
fi
if (( ${#novelty_chain_args[@]} )); then
    if [[ -e "$D/novelty_dr4" || -L "$D/novelty_dr4" ]]; then
        echo "Chained novelty_dr4 already exists; use a fresh output directory" >&2
        exit 2
    fi
    # NDR4: DR4 novelty bound by SHA-256 to this run's candidates, final marks (after the diagnostics
    # roster pass) and fresh tiers. Non-fixed windows use the same provenance as cat1.events.
    chain_prov_args=()
    if [[ -n "${NON_FIXED_EVENT_PROVENANCE:-}" ]]; then
        chain_prov_args=(--non-fixed-provenance "$NON_FIXED_EVENT_PROVENANCE")
    elif [[ -f "$D/tiers/event_provenance.parquet" ]]; then
        chain_prov_args=(--non-fixed-provenance "$D/tiers/event_provenance.parquet")
    fi
    python -B -m cat1.novelty_chain run "${novelty_chain_args[@]}" --data "$D" \
        --work-dir "$RUN_SCRATCH_ROOT/novelty-chain" --out "$D/novelty_dr4" "${chain_prov_args[@]}"
    novelty_dr4_ready=1
fi
if python -B -m cat1.review_kit --data "$D" --mode self_review_shortlist "${kit_args[@]}"; then
    :
else
    kit_rc=$?
    if [[ -d "$D/kit_unresolved" ]]; then
        if [[ -e "$out/kit_unresolved" || -L "$out/kit_unresolved" ]]; then
            echo "Private shortlist audit already staged; leaving both copies unchanged" >&2
        else
            output_boundary publish kit_unresolved "$D/kit_unresolved" "$out/kit_unresolved"
        fi
    fi
    check_rc kit "$kit_rc"
fi
python -B -m cloud.c1_inputs check-kit --data "$D" "${kit_args[@]}"
blind_args=()
if [[ -f "${KIT_DR4_DIR:-$D/novelty_dr4}/manifest.json" ]]; then blind_args=(--novelty-dir "${KIT_DR4_DIR:-$D/novelty_dr4}"); fi
python -B -m tools.kit_blindness --data "$D" --marker "$D/kit_ready.json" "${blind_args[@]}"
if (( stage1_kit )); then
    python -B -m cloud.c1_inputs check-stage1 "${stage1_args[@]}" --finish
fi
kit_ready=1
done_if_last

step release_package
# relchain1: after the kit end marker, assemble the stage-1 package folder (numbers filled, column docs checked,
# goal check, privacy and secret scan, SHA256SUMS, manifest); any stop exits non-zero and nothing is published.
# relchain2 (r653 M2): exit 1 with a finished package (manifest.json) means the goal check did not pass (a FAIL or
# NOT_YET criterion): the package is published as a record and the run still fails with failed_step=release_package.
# A crash (also exit 1) leaves no package folder, so nothing is published then.
package_rc=0
python -B -m tools.release_chain assemble --run-dir "$D" --run-id "$RELEASE_PACKAGE_RUN_ID" --out "$D/release_package" ||
    package_rc=$?
if (( package_rc == 1 )) && [[ -f "$D/release_package/manifest.json" ]]; then
    output_boundary publish release_package "$D/release_package" "$out/release_package"
fi
check_rc release_package "$package_rc"
release_package_ready=1
done_if_last

report_status "finished"
exit 0
