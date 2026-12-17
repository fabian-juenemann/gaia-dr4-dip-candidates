#!/bin/bash
# Repo test-suite runner (CI1a): slot lock, per-test timeout, wall-time limit, fresh basetemp, and SUITE_RESULT.
set -uo pipefail

# technical: 300 s per-test timeout (well above any passing test; no limit existed before, so 300 s keeps passing-suite outcomes unchanged); cannot change a result because hitting it fails the hung test rather than skipping or altering data.
DEFAULT_TEST_TIMEOUT_S=300
# technical: 2700 s whole-run wall limit (~2.7x the ~16 min full suite on 4 workers, matching /work/suite.sh); cannot change a result because hitting it stops the run as PARTIAL with non-zero exit rather than passing or altering data.
DEFAULT_WALL_LIMIT_S=2700
# technical: 60 s grace period after SIGTERM before SIGKILL on wall-time expiry, matching /work/suite.sh; cannot change a result because the run is already PARTIAL with non-zero exit.
KILL_AFTER_S=60
# technical: 4 xdist workers per slot, unchanged from /work/suite.sh; cannot change a result because xdist only partitions independent tests across workers.
DEFAULT_WORKERS=4
# technical: reserve 4 cores for agents/reviewers when computing slots = max(1, (nproc - 4) / 4), unchanged from /work/suite.sh; cannot change a result because it only limits concurrent suites.
RESERVED_CORES=4
# technical: 15 s retry wait when all suite slots are busy, unchanged from /work/suite.sh; cannot change a result because it only delays start.
SLOT_POLL_S=15

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PYTHON_BIN="${SUITE_PYTHON:-/work/venv/bin/python}"
[ -x "$PYTHON_BIN" ] || PYTHON_BIN="$(command -v python3)"

TEST_TIMEOUT="$DEFAULT_TEST_TIMEOUT_S"
WALL_LIMIT="$DEFAULT_WALL_LIMIT_S"
WORKERS=""
LOCK_DIR="/work"
TMP_ROOT="/work/tmp"
PYTEST_ARGS=()

die_arg() { echo "run_suite.sh: $*" >&2; exit 2; }
is_nonneg_num() { [[ "$1" =~ ^[0-9]+([.][0-9]+)?$ ]]; }
is_pos_num() { awk -v x="$1" 'BEGIN { exit !(x + 0 > 0) }'; }

while [ $# -gt 0 ]; do
  case "$1" in
    --test-timeout) [ $# -ge 2 ] || die_arg "missing value for --test-timeout"; TEST_TIMEOUT="$2"; shift 2 ;;
    --test-timeout=*) TEST_TIMEOUT="${1#*=}"; shift ;;
    --wall-limit) [ $# -ge 2 ] || die_arg "missing value for --wall-limit"; WALL_LIMIT="$2"; shift 2 ;;
    --wall-limit=*) WALL_LIMIT="${1#*=}"; shift ;;
    --workers) [ $# -ge 2 ] || die_arg "missing value for --workers"; WORKERS="$2"; shift 2 ;;
    --workers=*) WORKERS="${1#*=}"; shift ;;
    --lock-dir) [ $# -ge 2 ] || die_arg "missing value for --lock-dir"; LOCK_DIR="$2"; shift 2 ;;
    --lock-dir=*) LOCK_DIR="${1#*=}"; shift ;;
    --tmp-root) [ $# -ge 2 ] || die_arg "missing value for --tmp-root"; TMP_ROOT="$2"; shift 2 ;;
    --tmp-root=*) TMP_ROOT="${1#*=}"; shift ;;
    --) shift; PYTEST_ARGS+=("$@"); break ;;
    *) PYTEST_ARGS+=("$1"); shift ;;
  esac
done

is_nonneg_num "$TEST_TIMEOUT" || die_arg "invalid --test-timeout: $TEST_TIMEOUT"
is_nonneg_num "$WALL_LIMIT" || die_arg "invalid --wall-limit: $WALL_LIMIT"
if [ -z "$WORKERS" ]; then
  if "$PYTHON_BIN" -B -c "import xdist" 2>/dev/null; then WORKERS="$DEFAULT_WORKERS"; else WORKERS=0; fi
fi
[[ "$WORKERS" =~ ^[0-4]$ ]] || die_arg "invalid --workers (must be 0..4): $WORKERS"
[ ${#PYTEST_ARGS[@]} -eq 0 ] && PYTEST_ARGS=(tests)

BASE_SHA="$(git -C "$REPO_ROOT" rev-parse --short HEAD 2>/dev/null || true)"
if [ -z "$BASE_SHA" ] && [ -f "$REPO_ROOT/.work-git-commit" ]; then
  BASE_SHA="$(awk 'NR==1 {print substr($NF, 1, 7)}' "$REPO_ROOT/.work-git-commit" 2>/dev/null || true)"
fi
[ -z "$BASE_SHA" ] && BASE_SHA="unknown"

export PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:$PYTHONPATH}"
RUN_UTC="$(date -u +%Y%m%dT%H%M%SZ)"
RUN_TMP="${TMP_ROOT}/suite_${RUN_UTC}_$$"
mkdir -p "$TMP_ROOT" "$LOCK_DIR" && mkdir "$RUN_TMP" || die_arg "cannot create fresh run dir $RUN_TMP"
export PYTHONPYCACHEPREFIX="$RUN_TMP/pycache"
SUMMARY_FILE="$RUN_TMP/suite_summary.env"
export SUITE_SUMMARY_PATH="$SUMMARY_FILE"
export SUITE_TEST_TIMEOUT_S="$TEST_TIMEOUT"

USES_REPO_TESTS=0
REPO_TESTS_DIR="$(realpath -m "$REPO_ROOT/tests")"
for arg in "${PYTEST_ARGS[@]}"; do
  [[ "$arg" == -* ]] && continue
  candidate="${arg%%::*}"
  if [ -e "$candidate" ]; then
    resolved="$(realpath -m "$candidate")"
    if [ "$resolved" = "$REPO_TESTS_DIR" ] || [[ "$resolved" == "$REPO_TESTS_DIR/"* ]]; then
      USES_REPO_TESTS=1
      break
    fi
  fi
done

USER_JUNIT=""
i=0
while [ "$i" -lt "${#PYTEST_ARGS[@]}" ]; do
  arg="${PYTEST_ARGS[$i]}"
  case "$arg" in
    --junitxml=*|--junit-xml=*) USER_JUNIT="${arg#*=}" ;;
    --junitxml|--junit-xml)
      if [ $((i + 1)) -lt "${#PYTEST_ARGS[@]}" ]; then
        USER_JUNIT="${PYTEST_ARGS[$((i + 1))]}"
        i=$((i + 1))
      fi
      ;;
  esac
  i=$((i + 1))
done
BUDGET_JUNIT="${USER_JUNIT:-$RUN_TMP/junit.xml}"

CMD=("$PYTHON_BIN" -B -m pytest -q -p no:cacheprovider --basetemp "$RUN_TMP/pytest")
[ "$WORKERS" -gt 0 ] && CMD+=(-n "$WORKERS")
[ -z "$USER_JUNIT" ] && CMD+=(--junit-xml="$BUDGET_JUNIT")
[ "$USES_REPO_TESTS" -eq 0 ] && CMD+=(-p tests.conftest)
CMD+=("${PYTEST_ARGS[@]}")

HAS_WALL_LIMIT=0
if is_pos_num "$WALL_LIMIT"; then
  HAS_WALL_LIMIT=1
  CMD=(timeout --kill-after="$KILL_AFTER_S" "$WALL_LIMIT" "${CMD[@]}")
fi

SIGNAL_CUT=0
SIGNAL_RC=0
CHILD_PID=""
on_signal() {
  SIGNAL_CUT=1
  SIGNAL_RC="$1"
  if [ -n "$CHILD_PID" ] && kill -0 "$CHILD_PID" 2>/dev/null; then
    kill -TERM "$CHILD_PID" 2>/dev/null || true
  fi
}
trap 'on_signal 130' INT
trap 'on_signal 143' TERM

SLOTS=$(( ($(nproc) - RESERVED_CORES) / 4 ))
[ "$SLOTS" -lt 1 ] && SLOTS=1
LOCK_ACQUIRED=0
WORKERS_LABEL="serial"
[ "$WORKERS" -gt 0 ] && WORKERS_LABEL="-n $WORKERS"
while [ "$LOCK_ACQUIRED" -eq 0 ] && [ "$SIGNAL_CUT" -eq 0 ]; do
  for slot in $(seq 1 "$SLOTS"); do
    exec 9>"$LOCK_DIR/.suite_slot_${slot}.lock"
    if flock -n 9; then
      LOCK_ACQUIRED=1
      echo "run_suite.sh: slot $slot, $(date -u +%H:%M:%SZ), workers $WORKERS_LABEL, basetemp $RUN_TMP/pytest" >&2
      break
    fi
    exec 9>&-
  done
  if [ "$LOCK_ACQUIRED" -eq 0 ] && [ "$SIGNAL_CUT" -eq 0 ]; then
    sleep "$SLOT_POLL_S" &
    CHILD_PID=$!
    wait "$CHILD_PID" 2>/dev/null || true
    CHILD_PID=""
  fi
done

START_NS="$(date +%s%N)"
PYTEST_RC=0
if [ "$SIGNAL_CUT" -eq 0 ]; then
  "${CMD[@]}" &
  CHILD_PID=$!
  wait "$CHILD_PID"
  PYTEST_RC=$?
  if [ "$SIGNAL_CUT" -eq 1 ]; then
    wait "$CHILD_PID" 2>/dev/null || true
  fi
  CHILD_PID=""
fi
END_NS="$(date +%s%N)"
ELAPSED_MS=$(( (END_NS - START_NS) / 1000000 ))
[ "$ELAPSED_MS" -lt 0 ] && ELAPSED_MS=0
WALL_S="$(printf '%d.%02d' $((ELAPSED_MS / 1000)) $(((ELAPSED_MS % 1000) / 10)))"

PASSED=0; FAILED=0; SKIPPED=0; ERRORS=0; COLLECTED=0; COLLECT_ERRORS=0; COLL_MISMATCH=0; FINISHED=0; SUMMARY_OK=0
if [ -f "$SUMMARY_FILE" ]; then
  SUMMARY_OK=1
  while IFS='=' read -r k v; do
    if ! [[ "$v" =~ ^[0-9]+$ ]]; then SUMMARY_OK=0; break; fi
    case "$k" in
      passed) PASSED="$v" ;;
      failed) FAILED="$v" ;;
      skipped) SKIPPED="$v" ;;
      errors) ERRORS="$v" ;;
      collected) COLLECTED="$v" ;;
      collect_errors) COLLECT_ERRORS="$v" ;;
      collection_mismatch) COLL_MISMATCH="$v" ;;
      finished) FINISHED="$v" ;;
    esac
  done < "$SUMMARY_FILE"
fi

WALL_CUT=0
if [ "$HAS_WALL_LIMIT" -eq 1 ] && { [ "$PYTEST_RC" -eq 124 ] || [ "$PYTEST_RC" -eq 137 ]; }; then
  WALL_CUT=1
fi

TOTAL=$((PASSED + FAILED + SKIPPED + ERRORS))
STATUS="FULL"
if [ "$WALL_CUT" -eq 1 ] || [ "$SIGNAL_CUT" -eq 1 ] || [ "$SUMMARY_OK" -ne 1 ] \
   || [ "$FINISHED" -ne 1 ] || [ "$COLLECT_ERRORS" -gt 0 ] || [ "$COLL_MISMATCH" -ne 0 ] \
   || [ "$PYTEST_RC" -ge 128 ] || [ "$PYTEST_RC" -eq 2 ] || [ "$PYTEST_RC" -eq 3 ] \
   || [ "$PYTEST_RC" -eq 4 ] || [ "$PYTEST_RC" -eq 5 ] \
   || [ "$COLLECTED" -ne "$TOTAL" ] || [ "$COLLECTED" -eq 0 ]; then
  STATUS="PARTIAL"
fi

FINAL_RC="$PYTEST_RC"
if [ "$SIGNAL_CUT" -eq 1 ]; then
  FINAL_RC="$SIGNAL_RC"
elif [ "$STATUS" != "FULL" ] || [ "$FAILED" -gt 0 ] || [ "$ERRORS" -gt 0 ]; then
  [ "$FINAL_RC" -eq 0 ] && FINAL_RC=1
fi

SUITE_RESULT_LINE="$(printf 'SUITE_RESULT status=%s passed=%d failed=%d skipped=%d errors=%d collected=%d wall_s=%s base=%s' \
  "$STATUS" "$PASSED" "$FAILED" "$SKIPPED" "$ERRORS" "$COLLECTED" "$WALL_S" "$BASE_SHA")"

if [ "$STATUS" = "FULL" ] && [ -s "$BUDGET_JUNIT" ] && [ -f "$REPO_ROOT/tools/suite_budget.py" ]; then
  BUDGET_CMD=("$PYTHON_BIN" -B "$REPO_ROOT/tools/suite_budget.py" check --suite-result "$SUITE_RESULT_LINE" --junit "$BUDGET_JUNIT" --workers "$WORKERS")
  [ -n "${SUITE_BUDGET_REGISTER:-}" ] && BUDGET_CMD+=(--register "$SUITE_BUDGET_REGISTER")
  BUDGET_OUT="$("${BUDGET_CMD[@]}" 2>&1)"
  BUDGET_RC=$?
  if [ "$BUDGET_RC" -eq 0 ] || [ "$BUDGET_RC" -eq 3 ]; then
    echo "run_suite.sh: $BUDGET_OUT (budget_rc=$BUDGET_RC)" >&2
  else
    echo "run_suite.sh: budget check error (rc=$BUDGET_RC): $BUDGET_OUT" >&2
  fi
fi

if [ "$STATUS" = "FULL" ] && [ "$FINAL_RC" -eq 0 ]; then
  rm -rf "$RUN_TMP"
else
  echo "run_suite.sh: kept basetemp $RUN_TMP" >&2
fi

printf '%s\n' "$SUITE_RESULT_LINE"
exit "$FINAL_RC"
