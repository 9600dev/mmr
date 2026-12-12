#!/usr/bin/env bash
# The execution model, from one command: a tier in shards with its tally, and the kill matrix.
#
#   scripts/run_execution_model.sh [tier2] [OPTIONS]        TIER 2 in shards, and its tally: the gate
#   scripts/run_execution_model.sh tier1|tier3 [OPTIONS]    the default suite's tier, or the nightly one, the same way
#   scripts/run_execution_model.sh show TALLY.json          a tally that was written, for a person
#   scripts/run_execution_model.sh kill [ROW ...] [...]     the kill matrix: scripts/execution_kill_matrix.py, with
#                                                           whatever follows handed to it as it is
#
# OPTIONS of a tier:
#   --shards N       processes at a time, 1 to 4 (4 by default, and no more: the machine is shared)
#   --results DIR    where the parts, the logs and the tally of the run go: a directory that holds no earlier run.
#                    By default a new one under ${TMPDIR:-/tmp}/mmr-execution-model. Never inside the tree
#   --tally FILE     write the tally there as well (never inside the tree)
#   --hash-seed N    process i runs under PYTHONHASHSEED=N+i (N is 0 by default: 1, 2, ...)
#   --only FILE ...  a PART of the tier: these test files of the model, and no others
#   --plan           say which process would run which files, and run nothing
#   -- ARG ...       handed on to pytest in every process (-k ...): a part of the tier, too
#
# WHAT A TIER IS, how it is shared out between the processes, what is written down in each and when a run
# is evidence of anything is in tests/execution_model/tally.py, which is everything this script knows. In
# short: the five files of the default suite's tier 1 (the pinned sequences, the single-step product, the
# chokepoint table, the exploration, the SDK bridge) under MMR_EXEC_MODEL_TIER, and in tier 3 the soak's
# file too. A file whose items the catalogue shares out is given to every process, each with
# MMR_EXEC_MODEL_SHARD=i/n; any other to one of them. The harness's own tests are the default suite's, and
# are not run here.
#
# WHAT IT DOES, in order. It collects the run WHOLE, in one process with no shard, and runs nothing: what
# the shards are then held to, and a tier that cannot be collected has not cost an hour. It starts the
# processes, each under a PYTHONHASHSEED of its own, each with a recorder that writes down what its tests
# judged (the part of that process). It waits for all of them. It puts the parts together into THE TALLY
# (tally.json in the results, and wherever --tally says), prints it for a person, and ends with:
#
#   0   GREEN: the run is evidence, and every test of it passed or failed as it is pinned to
#   1   RED: the run is evidence, and a test failed, errored, was not run to its end (a skip of any
#       kind, whatever pytest calls it), or passed where it is expected to fail. The tally names each,
#       and the first verdict that stood in it
#   2   EVIDENCE OF NOTHING, or refused: the tier was not collected, a file was skipped while it was
#       collected, a process left no part or did not end, a test of the whole collection was run by
#       nobody, the recorder had a fault, a process ended otherwise than pytest ended its tests,
#       `trader` was not this tree's, no tally could be written; or the run could not be started as
#       it was asked for
#
# A run of a part of a tier (--only, arguments for pytest) is held to the same, says in its first line
# that it is a part, and is never the gate.
#
# WHAT IT COSTS (2026-12-12, a shared sixteen-core machine): tier 2 in four processes is 108 to 112 minutes
# of CPU between them, and 32 to 49 minutes of wall clock each by what else the machine is doing;
# docs/EXECUTION_MODEL.md says what was measured. It is no hook of a commit: it is the manual-stage hook
# `execution-model-tier2` of .pre-commit-config.yaml. Nothing runs it on a schedule.
#
# The interpreter is this checkout's own (.venv/bin/python; MMR_PY names another). Nothing here calls `uv`,
# docker or the `mmr` command.
#
# THE OPERATOR'S FILES. Importing `trader` makes ~/.config/mmr, copies the bundled defaults into it where
# they are missing, and reads logging.yaml there; and a service logs under ~/.local/share/mmr. That is
# production's own import, in every test of the repository. The processes of a TIER are therefore given a
# HOME of their own (home/ in the results) and their logs a directory there (logs/): a run of a tier
# neither reads nor writes anything under the caller's ~/.config/mmr or ~/.local/share/mmr. `kill` hands
# over to the kill matrix as it is, and its runs import `trader` under the caller's HOME.
set -euo pipefail

CALLER=$PWD
ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
cd "$ROOT"

usage() {               # the head of this file: from its first line to the last of the options
  sed -n '2,/^#   -- ARG/p' "$0" | sed 's/^# \{0,1\}//'
}

refused() {
  echo "run_execution_model: refused: $*" >&2
  exit 2
}

PY=${MMR_PY:-$ROOT/.venv/bin/python}
[ -x "$PY" ] || refused "no interpreter at $PY" \
                            "(make this checkout's with: uv sync --all-extras; or name one with MMR_PY)"

# What a run does not inherit: another environment's interpreter, another tier, another selection, another
# recorder, the operator's logs and logging configuration. (The kill matrix's list, the two recorders' own
# variables, and the variable production reads a logging configuration's path from.)
for name in VIRTUAL_ENV UV_PROJECT_ENVIRONMENT UV_RUN_RECURSION_DEPTH CONDA_PREFIX PYTHONPATH PYTHONHOME \
            PYTHONHASHSEED MMR_EXEC_MODEL_TIER MMR_EXEC_MODEL_SHARD MMR_EXEC_MODEL_TALLY MMR_KILL_MATRIX_RECORD \
            MMR_KILL_MATRIX_ORIGIN PYTEST_ADDOPTS PYTEST_CURRENT_TEST PYTEST_PLUGINS MMR_LOG_DIR MMR_CACHE_DIR \
            LOG_CFG; do
  unset "$name"
done

command=tier2
case "${1:-}" in
  tier1|tier2|tier3|show|kill) command=$1; shift ;;
  help|-h|--help) usage; exit 0 ;;
  ''|-*) ;;
  *) usage >&2; refused "there is no command '$1'" ;;
esac

case "$command" in
  kill)
    exec "$PY" scripts/execution_kill_matrix.py "$@" ;;
  show)
    [ $# -eq 1 ] || refused "show takes one tally"
    case "$1" in /*) shown=$1 ;; *) shown=$CALLER/$1 ;; esac
    PYTHONPATH="$ROOT/tests" exec "$PY" -m execution_model.tally show "$shown" ;;
esac

# ---------------------------------------------------------------------------------------------------------
# A tier
# ---------------------------------------------------------------------------------------------------------
TIER=${command#tier}
SHARDS=4
RESULTS=
TALLY=
BASE=0
PLAN=0
ONLY=()
EXTRA=()
while [ $# -gt 0 ]; do
  case "$1" in
    --shards) [ $# -ge 2 ] || refused "--shards takes a number"; SHARDS=$2; shift 2 ;;
    --results) [ $# -ge 2 ] || refused "--results takes a directory"; RESULTS=$2; shift 2 ;;
    --tally) [ $# -ge 2 ] || refused "--tally takes a file"; TALLY=$2; shift 2 ;;
    --hash-seed) [ $# -ge 2 ] || refused "--hash-seed takes a number"; BASE=$2; shift 2 ;;
    --plan) PLAN=1; shift ;;
    --only)
      shift
      while [ $# -gt 0 ] && [ "${1#-}" = "$1" ]; do ONLY+=("$1"); shift; done
      [ ${#ONLY[@]} -gt 0 ] || refused "--only takes test files of the model" ;;
    --) shift; EXTRA=("$@"); break ;;
    *) usage >&2; refused "there is no option '$1'" ;;
  esac
done
case "$SHARDS" in ''|*[!0-9]*) refused "--shards takes a number, not '$SHARDS'" ;; esac
case "$BASE" in ''|*[!0-9]*) refused "--hash-seed takes a number, not '$BASE'" ;; esac

export PYTHONPATH="$ROOT/tests:$ROOT"

# Which process runs which files (one line a process: its number, a tab, its files).
planned=$("$PY" -m execution_model.tally plan --tier "$TIER" --shards "$SHARDS" \
          ${ONLY[@]+--only "${ONLY[@]}"}) || exit 2
if [ "$PLAN" -eq 1 ]; then
  printf '%s\n' "$planned" | while IFS=$'\t' read -r index files; do
    echo "shard $index/$SHARDS: ${files:-(nothing)}"
  done
  exit 0
fi
EVERY=$(printf '%s\n' "$planned" | cut -f2 | tr ' ' '\n' | awk 'NF && !seen[$0]++' | tr '\n' ' ')

# Where the run is written down: outside the tree, and where no earlier run is.
absolute() {            # a path as it is meant where the script was called, made absolute and real (it need not exist)
  "$PY" -c 'import os, sys; print(os.path.realpath(os.path.join(sys.argv[1], sys.argv[2])))' "$CALLER" "$1"
}
outside() {             # ... and refused if it is in the tree: what a run writes would be the tree's
  case "$1/" in "$ROOT"/*) refused "$1 is inside the tree: the parts and the tally of a run are kept outside it" ;; esac
}
if [ -z "$RESULTS" ]; then
  RESULTS=${TMPDIR:-/tmp}/mmr-execution-model/tier$TIER-$(date -u +%Y%m%dT%H%M%SZ)-$$
fi
RESULTS=$(absolute "$RESULTS")
outside "$RESULTS"
if [ -n "$TALLY" ]; then
  TALLY=$(absolute "$TALLY")
  outside "$TALLY"
fi
mkdir -p "$RESULTS"
if [ -e "$RESULTS/whole.jsonl" ] || ls "$RESULTS"/shard-*.jsonl >/dev/null 2>&1 || [ -e "$RESULTS/tally.json" ]; then
  refused "$RESULTS holds an earlier run: a run is written where none is"
fi
printf '%s\n' "$planned" > "$RESULTS/plan.tsv"

what="tier $TIER"
[ ${#ONLY[@]} -eq 0 ] && [ ${#EXTRA[@]} -eq 0 ] || what="A PART of tier $TIER"
echo "execution model: $what in $SHARDS process(es); the run is written to $RESULTS"
BEGAN=$(date -u +%Y-%m-%dT%H:%M:%SZ)
SECONDS=0

finish() {              # put the parts together, write the tally, print it, and end as it says
  local run status=0
  run=$("$PY" -c 'import json, sys; print(json.dumps(dict(zip(sys.argv[1::2], sys.argv[2::2]))))' \
        began "$BEGAN" seconds "$SECONDS" results "$RESULTS" tree "$ROOT" \
        commit "$(git rev-parse HEAD 2>/dev/null || echo unknown)" \
        uncommitted "$(git status --porcelain 2>/dev/null | wc -l | tr -d ' ')")
  "$PY" -m execution_model.tally merge --tier "$TIER" --shards "$SHARDS" ${ONLY[@]+--only "${ONLY[@]}"} \
      ${EXTRA[@]+--partial "pytest was handed: ${EXTRA[*]}"} \
      --results "$RESULTS" --root "$ROOT" --run "$run" --out "$RESULTS/tally.json" || status=$?
  if [ ! -e "$RESULTS/tally.json" ]; then
    # The parts could not be put together at all (the merge itself failed, whatever it ended with): there is
    # no tally, and a run with no tally is evidence of nothing. It is never red, and never green.
    echo "run_execution_model: no tally was written (putting the parts together ended with status $status):" \
         "the run is evidence of nothing" >&2
    exit 2
  fi
  if [ -n "$TALLY" ]; then
    mkdir -p "$(dirname "$TALLY")"
    cp "$RESULTS/tally.json" "$TALLY"
    echo "  the tally, as well: $TALLY"
  fi
  exit "$status"
}

# What every process of the run is given beside its tier: a HOME of its own (see THE OPERATOR'S FILES above).
OWN_HOME=$RESULTS/home
mkdir -p "$OWN_HOME"

# The run, collected whole: one process, no shard, nothing run.
status=0
# shellcheck disable=SC2086  # the files of a run are words
HOME="$OWN_HOME" MMR_EXEC_MODEL_TIER=$TIER MMR_EXEC_MODEL_TALLY="$RESULTS/whole.jsonl" \
  MMR_LOG_DIR="$RESULTS/logs/whole" \
  "$PY" -m pytest --collect-only -q -p no:cacheprovider -p execution_model.tally $EVERY \
  ${EXTRA[@]+"${EXTRA[@]}"} < /dev/null > "$RESULTS/whole.log" 2>&1 || status=$?
if [ "$status" -ne 0 ]; then
  echo "the run could not be collected whole (pytest ended with status $status); the end of $RESULTS/whole.log:" >&2
  tail -n 15 "$RESULTS/whole.log" >&2
  finish
fi

# The processes.
pids=()
started=()
trap 'for pid in ${pids[@]+"${pids[@]}"}; do kill "$pid" 2>/dev/null || true; done; exit 130' INT TERM
while IFS=$'\t' read -r index files; do
  [ -n "$files" ] || continue
  (
    [ "$SHARDS" -eq 1 ] || export MMR_EXEC_MODEL_SHARD="$index/$SHARDS"
    export MMR_EXEC_MODEL_TIER=$TIER MMR_EXEC_MODEL_TALLY="$RESULTS/shard-$index.jsonl"
    export PYTHONHASHSEED=$((BASE + index)) MMR_LOG_DIR="$RESULTS/logs/shard-$index" HOME="$OWN_HOME"
    # shellcheck disable=SC2086  # the files of a process are words
    exec "$PY" -m pytest $files -q -p no:cacheprovider -p execution_model.tally --timeout=900 -rfE --tb=short \
        ${EXTRA[@]+"${EXTRA[@]}"}
  ) < /dev/null > "$RESULTS/shard-$index.log" 2>&1 &     # (not the plan this loop is reading)
  pids+=($!)
  started+=("$index")
done < "$RESULTS/plan.tsv"

at=0
for pid in ${pids[@]+"${pids[@]}"}; do
  index=${started[$at]}
  at=$((at + 1))
  status=0
  wait "$pid" || status=$?
  # How the PROCESS ended, written down for the tally: it is held to what the recorder inside it was told
  # pytest ended with, and a run in which the two differ failed in something that is no test of it.
  echo "$status" > "$RESULTS/shard-$index.status"
  echo "  shard $index/$SHARDS ended with status $status ($((SECONDS / 60)) min $((SECONDS % 60)) s into the run):" \
       "$(tail -n 1 "$RESULTS/shard-$index.log")"
done
trap - INT TERM
finish
