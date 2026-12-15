#!/usr/bin/env bash
# The execution model, from one command: a tier in shards with its tally, and the kill matrix.
#
#   scripts/run_execution_model.sh [tier2] [OPTIONS]        TIER 2 in shards, and its tally: the gate
#   scripts/run_execution_model.sh tier1|tier3 [OPTIONS]    the default suite's tier, or tier 3 (tier 2, deeper, and
#                                                           the soak), the same way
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
# the shards are then held to. It asks whether that collection is one a run can be held to (a file that was
# skipped while it was collected, a file of the tier that comes to no test, another tree's code), and where
# it is not it starts no process: a tier that is evidence of nothing as it is collected has not cost an
# hour. It starts the processes, each under a PYTHONHASHSEED of its own, each with a recorder that writes
# down what its tests judged (the part of that process). It waits for all of them. It puts the parts
# together into THE TALLY (tally.json in the results, and wherever --tally says), prints it for a person,
# and ends with what the tally says:
#
#   0   GREEN: the run is evidence, and every test of it passed or failed as it is pinned to
#   1   RED: the run is evidence, and a test failed, errored, was not run to its end (a skip of any
#       kind, whatever pytest calls it), or passed where it is expected to fail. The tally names each,
#       and the first verdict that stood in it
#   2   EVIDENCE OF NOTHING, or refused: the tier was not collected, a file was skipped while it was
#       collected, a process left no part or did not end, a test of the whole collection was run by
#       nobody, the recorder had a fault, a process ended otherwise than pytest ended its tests,
#       `trader` was not this tree's, a tally could not be written where it was asked for; or the run
#       could not be started as it was asked for; or a command of this script's own failed
#   130 interrupted (SIGINT, SIGTERM, SIGHUP): its processes were stopped, and there is no verdict
#
# 1 is the status of a run that IS evidence and is red, and of nothing else: this script ends with it only
# after a tally was written that says so. Whatever else goes wrong in it (a directory that cannot be made,
# a file that cannot be written, a command that is not there) ends with 2, and says what.
#
# A run of a part of a tier (--only, arguments for pytest) is held to the same, says in its first line
# that it is a part, and is never the gate.
#
# WHAT IT COSTS (2026-12-13 and 2026-12-15, a shared sixteen-core machine): tier 2 in four processes is 102 to
# 119 minutes of CPU between them, and 25 to 75 minutes of wall clock each by what else the machine is doing;
# docs/EXECUTION_MODEL.md says what was measured. It is no hook of a commit: it is the manual-stage hook
# `execution-model-tier2` of .pre-commit-config.yaml. Nothing runs it on a schedule. And nothing ends it but
# its tests ending, or whoever started it: every test is bounded (pytest's --timeout, 900 s), and the run
# as a whole is not.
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

# How this script ends. It ends as it MEANS to through `ends` (0, 1, 2, 130), and only so. Anything else
# that ends it (a command of its own that fails under `set -e`, a variable that is not set, a program
# that is not there, the end of this file) is no verdict on any run: it ends with 2, and says so. Without
# this a failed `mkdir` ended with 1, which is the status of a run that is evidence and is RED. The status
# the shell had when it was ended is said and is NOT what decides: /bin/bash 3.2 ends on a variable that is
# not set with a status of 0 in hand. Whatever processes of a run it had started are stopped: a command that
# ends so has nobody left to wait for them. And a pipe it prints to that is closed (`... | head`) is a write
# that fails like any other, not a signal that ends the shell where it stands with the run still running.
MEANT=
ends() {
  MEANT=1
  exit "$1"
}
unmeant() {
  if [ -z "$MEANT" ]; then
    for pid in ${pids[@]+"${pids[@]}"}; do kill "$pid" 2>/dev/null || true; done
    echo "run_execution_model: a command of its own failed (the shell was ending with status $1; what it said" \
         "is above): whatever any test did, this is evidence of nothing" >&2
    exit 2
  fi
}
trap 'unmeant $?' EXIT
trap '' PIPE

usage() {               # the head of this file: from its first line to the last of the options
  sed -n '2,/^#   -- ARG/p' "$0" | sed 's/^# \{0,1\}//'
}

refused() {
  echo "run_execution_model: refused: $*" >&2
  ends 2
}

PY=${MMR_PY:-$ROOT/.venv/bin/python}
[ -f "$PY" ] && [ -x "$PY" ] || refused "no interpreter at $PY" \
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
  help|-h|--help) usage; ends 0 ;;
  ''|-*) ;;
  *) usage >&2; refused "there is no command '$1'" ;;
esac

case "$command" in
  kill)
    # Handed over for good: the kill matrix is an hour and a half, its status is its own, and so is what a
    # signal does to it (a child of this script would be left running when the script is ended).
    exec "$PY" scripts/execution_kill_matrix.py "$@" ;;
  show)
    # 0, 1 or 2 as the tally that is shown says (2 also where there is none to show); anything else the
    # program ended with is this script's failure to show it, and is 2.
    [ $# -eq 1 ] || refused "show takes one tally"
    case "$1" in /*) shown=$1 ;; *) shown=$CALLER/$1 ;; esac
    status=0
    PYTHONPATH="$ROOT/tests" "$PY" -m execution_model.tally show "$shown" || status=$?
    case "$status" in
      0|1|2) ends "$status" ;;
      *) refused "the tally could not be shown (the program that shows it ended with status $status)" ;;
    esac ;;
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
# A number is written as a number is: in digits, and with no zero before it. (`02` shards ran everything
# and was then evidence of nothing, each process having run "as shard 1/02"; a seed of `08` is no number to
# the shell's arithmetic, and `010` is eight.)
case "$SHARDS" in ''|*[!0-9]*|0?*) refused "--shards takes a number, not '$SHARDS'" ;; esac
case "$BASE" in ''|*[!0-9]*|0?*) refused "--hash-seed takes a number, not '$BASE'" ;; esac

export PYTHONPATH="$ROOT/tests:$ROOT"

# Which process runs which files (one line a process: its number, a tab, its files).
planned=$("$PY" -m execution_model.tally plan --tier "$TIER" --shards "$SHARDS" \
          ${ONLY[@]+--only "${ONLY[@]}"}) || ends 2
if [ "$PLAN" -eq 1 ]; then
  printf '%s\n' "$planned" | while IFS=$'\t' read -r index files; do
    echo "shard $index/$SHARDS: ${files:-(nothing)}"
  done
  ends 0
fi
EVERY=$(printf '%s\n' "$planned" | cut -f2 | tr ' ' '\n' | awk 'NF && !seen[$0]++' | tr '\n' ' ')

# Where the run is written down: outside the tree, where no earlier run is, and where it CAN be written.
# All of that is asked before anything is made, so that a run that is refused has made nothing.
absolute() {            # a path as it is meant where the script was called, made absolute and real (it need not exist)
  "$PY" -c 'import os, sys; print(os.path.realpath(os.path.join(sys.argv[1], sys.argv[2])))' "$CALLER" "$1"
}
outside() {             # ... and refused if it is in the tree: what a run writes would be the tree's
  case "$1/" in "$ROOT"/*) refused "$1 is inside the tree: the parts and the tally of a run are kept outside it" ;; esac
}
a_directory_can_be() {  # there, or to be made under the nearest thing above it that is there: a directory, to write in
  local at=$1
  while [ ! -e "$at" ] && [ ! -L "$at" ]; do at=$(dirname "$at"); done
  [ -d "$at" ] && [ -w "$at" ] && [ -x "$at" ]
}
if [ -z "$RESULTS" ]; then
  RESULTS=${TMPDIR:-/tmp}/mmr-execution-model/tier$TIER-$(date -u +%Y%m%dT%H%M%SZ)-$$
fi
RESULTS=$(absolute "$RESULTS")
outside "$RESULTS"
a_directory_can_be "$RESULTS" || refused "the run cannot be written to $RESULTS: it is no directory, and none" \
                                         "can be made there (or it cannot be written in)"
if [ -n "$TALLY" ]; then
  TALLY=$(absolute "$TALLY")
  outside "$TALLY"
  [ ! -d "$TALLY" ] && a_directory_can_be "$(dirname "$TALLY")" || refused \
      "the tally cannot be written to $TALLY: it is a directory, or no directory can be made for it (or" \
      "written in)"
fi
if [ -e "$RESULTS/whole.jsonl" ] || ls "$RESULTS"/shard-*.jsonl >/dev/null 2>&1 || [ -e "$RESULTS/tally.json" ]; then
  refused "$RESULTS holds an earlier run: a run is written where none is"
fi
mkdir -p "$RESULTS"
printf '%s\n' "$planned" > "$RESULTS/plan.tsv"

what="tier $TIER"
[ ${#ONLY[@]} -eq 0 ] && [ ${#EXTRA[@]} -eq 0 ] || what="A PART of tier $TIER"
echo "execution model: $what in $SHARDS process(es); the run is written to $RESULTS"
BEGAN=$(date -u +%Y-%m-%dT%H:%M:%SZ)
SECONDS=0

finish() {              # put the parts together, write the tally, print it, and end as the TALLY says
  local run status=0 says=0
  PHASE=finishing
  run=$("$PY" -c 'import json, sys; print(json.dumps(dict(zip(sys.argv[1::2], sys.argv[2::2]))))' \
        began "$BEGAN" seconds "$SECONDS" results "$RESULTS" tree "$ROOT" \
        commit "$(git rev-parse HEAD 2>/dev/null || echo unknown)" \
        uncommitted "$(git status --porcelain 2>/dev/null | wc -l | tr -d ' ')")
  "$PY" -m execution_model.tally merge --tier "$TIER" --shards "$SHARDS" ${ONLY[@]+--only "${ONLY[@]}"} \
      ${EXTRA[@]+--partial "pytest was handed: ${EXTRA[*]}"} ${1+"$@"} \
      --results "$RESULTS" --root "$ROOT" --run "$run" --out "$RESULTS/tally.json" || status=$?
  if [ ! -e "$RESULTS/tally.json" ]; then
    # The parts could not be put together at all (the merge itself failed, whatever it ended with): there is
    # no tally, and a run with no tally is evidence of nothing. It is never red, and never green.
    echo "run_execution_model: no tally was written (putting the parts together ended with status $status):" \
         "the run is evidence of nothing" >&2
    ends 2
  fi
  # The status this script ends with is what the tally that was WRITTEN says, read back off the file: not
  # what the program that wrote it happened to end with (a pipe that closed under its last line is no red run).
  "$PY" -m execution_model.tally status "$RESULTS/tally.json" || says=$?
  case "$says" in
    0|1|2) ;;
    *) echo "run_execution_model: what the tally says could not be read back ($RESULTS/tally.json; status" \
            "$says): the run is evidence of nothing" >&2
       ends 2 ;;
  esac
  if [ "$says" -ne "$status" ]; then
    echo "run_execution_model: putting the parts together ended with status $status, and the tally it wrote" \
         "says $says ($RESULTS/tally.json): the run is read by its tally" >&2
  fi
  if [ -n "$TALLY" ]; then
    if mkdir -p "$(dirname "$TALLY")" 2>/dev/null && cp "$RESULTS/tally.json" "$TALLY" 2>/dev/null; then
      echo "  the tally, as well: $TALLY"
    else
      # The run is what its tally says, and the tally is in the results. It is not where it was asked for:
      # whoever reads it THERE has nothing, and that is not the status of a green run, nor of a red one.
      echo "run_execution_model: the tally could not be written to $TALLY (the run's own, which says status" \
           "$says, is $RESULTS/tally.json): the run was not written down where it was asked for" >&2
      ends 2
    fi
  fi
  ends "$says"
}

# What every process of the run is given beside its tier: a HOME of its own (see THE OPERATOR'S FILES above).
OWN_HOME=$RESULTS/home
mkdir -p "$OWN_HOME"

# From here on the command can be interrupted, and ends with 130 whenever it is: while the run is collected
# (the shell runs this when the collection has ended), while its processes run (they are stopped), and
# while its tally is written (it is written first).
pids=()
started=()
PHASE=running
interrupted() {
  for pid in ${pids[@]+"${pids[@]}"}; do kill "$pid" 2>/dev/null || true; done
  case "$PHASE" in
    finishing)
      echo "run_execution_model: interrupted while the tally of the run was being written: if" \
           "$RESULTS/tally.json is there, it is the run's, and it was not read to you" >&2 ;;
    *)
      echo "run_execution_model: interrupted: the processes of the run were stopped. There is no verdict, and" \
           "what is in $RESULTS is of no finished run" >&2 ;;
  esac
  ends 130
}
trap interrupted INT TERM HUP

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
  finish --not-started
fi
# ... and held to what was asked for, BEFORE an hour is spent on it: a collection that is evidence of nothing
# (a file skipped while it was collected, a file of the tier with no test, another tree's code) stays so
# whatever its tests do.
"$PY" -m execution_model.tally collected --tier "$TIER" --shards "$SHARDS" ${ONLY[@]+--only "${ONLY[@]}"} \
    ${EXTRA[@]+--partial "pytest was handed: ${EXTRA[*]}"} --results "$RESULTS" --root "$ROOT" || {
  echo "the run is evidence of nothing as it was collected (above): no process of it is started" >&2
  finish --not-started
}

# The processes.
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
finish
