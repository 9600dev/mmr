#!/usr/bin/env python3
"""Verify the verifier for the bash watchdog (mutmut does not reach bash).

scripts/ib_gateway_watchdog.sh decides whether the IB gateway container is
restarted; on a live account a wrong restart is a login waiting for a phone.
Its tests (tests/test_ib_gateway_watchdog_session.py) EXECUTE it in a sandbox,
and a green run of those says nothing about whether they would notice a wrong
script. This file is the answer: each entry is ONE textual change that breaks
one rule of the second trigger, and the table case(s) that must FAIL when the
change is applied to a temporary copy of the script. A mutant that survives is
a rule no test holds the script to.

    uv run python scripts/watchdog_shell_mutants.py                 # every mutant, /bin/bash
    uv run python scripts/watchdog_shell_mutants.py --bash /path/to/bash5
    uv run python scripts/watchdog_shell_mutants.py s12 s31         # by name prefix

Exit 0 when every mutant is killed, 1 when one survives or its anchor is gone
(the script changed: update the entry, do not delete it). The repository's
script is only read. Run it under BOTH shells after changing the watchdog:
macOS has bash 3.2, the gateway image bash 5.x, and they differ (a NUL byte in
the statement is dropped by one and ends the line for the other; an empty
string in `$((10#))` is 0 for one and the end of the script for the other).

About a quarter of an hour on a busy machine (three of the mutants block on a
FIFO until the sandbox gives up on them, two minutes each). Dev-only, like
scripts/run_mutation.sh; not part of the suite.

HOW TO FIND WHAT IS NOT HERE. Most entries from s41 on were written after the
fact: the rule was in the script, a wrong script without it passed every
test, and somebody noticed - two reviews, and each time "every gate has a
case that stops it" had been the claim. That claim is about the tests, and it
is only checked by doing it: change ONE rule, run EVERY test of the watchdog
against the changed script, and a green run is a finding.

    uv run python scripts/watchdog_shell_mutants.py --every-test s62
    uv run python scripts/watchdog_shell_mutants.py --every-test --without one_closed_check_after s62

The first asks whether ANY test notices the wrong script (every file that
runs the watchdog: the session file, the reference file, the closed-loop
tests of the trader, the drill tool's, and the API-port trigger's own file
run against a copy of it - tests/test_gateway_wrong_code_lists.py holds that
list complete): about seven minutes for a survivor. The second leaves out the case written for the entry: an entry
that is killed there too was already held, and one that survives is why its
case exists (s60, s62-s64 and s67-s70 survived it on 2026-12-11; s48-s50,
s53 under bash 3.2 and s54 are the second review's; s75-s80 the final
review's). A new line in the script gets its wrong version here, and both
runs, in the same commit.

READ WHICH TEST FAILED. Every line ends with the test(s) pytest named
(`<- file::test[case]`). KILLED means "a test failed", and with --every-test
that can be a test that fails by itself: the final review recorded two
survivors as killed because the closed-loop test of the trader failed for a
reason of its own, twice in forty-five runs of its file under load (a
hand-off to an event loop that was being closed; fixed in the test). A kill
by a test that has nothing to do with the change is a run to repeat.

AND A CASE HOLDS A RULE ONLY AGAINST THE WRONG SCRIPTS IT WAS TRIED ON. s78
and s79 are second wrong versions of rules that s67 and s69 already "held":
the case written for s67 made the old state file unwritable, which stops `>`
and not `cp -f`; the case for s69 used one trader_service, so a spell known
by its number alone passed. When a case is written for an entry, ask what
OTHER script would pass it.
"""
from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'scripts' / 'ib_gateway_watchdog.sh'
HEALTHCHECK = ROOT / 'scripts' / 'ib_gateway_healthcheck.sh'
TESTS = ROOT / 'tests' / 'test_ib_gateway_watchdog_session.py'
# --every-test: the files that run the script through the sandbox (they follow
# MMR_WATCHDOG_SCRIPT) ...
EVERY_TEST = [TESTS, ROOT / 'tests' / 'test_gateway_watchdog_reference.py',
              ROOT / 'tests' / 'test_gateway_recovery_trader.py', ROOT / 'tests' / 'test_gateway_recovery_drill.py']
# ... and the API-port trigger's original file, which does not.
PORT_TESTS = ROOT / 'tests' / 'test_ib_gateway_watchdog.py'

# (name, the text to find - exactly once, what replaces it, the pytest -k expression that must fail)
MUTANTS = [
    ('s01 two checks are enough', 'UPSTREAM_CHECKS=3 ', 'UPSTREAM_CHECKS=2 ',
     'fewer_than_three or whatever_the_statement_claims'),
    ('s02 a frozen heartbeat counts', '&& [ "$st_seq" -gt "$upstream_seq" ]; then',
     '&& [ "$st_seq" -ge "$upstream_seq" ]; then', 'same_statement_advanced'),
    ('s03 another process keeps the count', '[ "$st_boot" = "$upstream_boot" ] && ', '',
     'same_statement_advanced'),
    ('s04 another spell keeps the count', '&& [ "$st_spell" -eq "$upstream_spell" ] \\\n', '\\\n',
     'same_statement_advanced'),
    ('s05 an immature statement acts', '|| [ "$st_held" -lt "$st_need" ]; then return 1; fi', '; then return 1; fi',
     'threshold_is_the_one or not_old_enough'),
    ('s06 no upper bound on the age',
     'if [ "$age" -gt "$UPSTREAM_MAX_AGE" ] || [ "$age" -lt "-$UPSTREAM_MAX_AGE" ]; then',
     'if [ "$age" -lt "-$UPSTREAM_MAX_AGE" ]; then', 'too_far_from_this_clock'),
    ('s07 no bound on a future statement',
     'if [ "$age" -gt "$UPSTREAM_MAX_AGE" ] || [ "$age" -lt "-$UPSTREAM_MAX_AGE" ]; then',
     'if [ "$age" -gt "$UPSTREAM_MAX_AGE" ]; then', 'too_far_from_this_clock'),
    ('s08 another mode is accepted', 'if [ "$st_mode" != "$gateway_mode" ]; then', 'if false; then',
     'other_mode_is_foreign or paper_statement_never'),
    ('s09 the hold is ignored', 'if [ -e "$HOLD_FILE" ] || [ -L "$HOLD_FILE" ]; then', 'if false; then',
     'hold'),
    ('s10 the reach guard is dropped', '        unreachable)\n            upstream_verdict=unreachable',
     '        never)\n            upstream_verdict=unreachable', 'unreachable_login_server'),
    ('s11 an unknown reach is a yes', '        ok) ;;\n        unreachable)', '        ok|unknown) ;;\n        unreachable)',
     'cannot_run or usable_peer'),
    ('s12 the settle rule is dropped', 'if [ "$reach_ok" -lt "$UPSTREAM_REACH_CHECKS" ]; then', 'if false; then',
     'only_just_become_reachable or settling_check or flapping'),
    ('s13 report mode restarts', 'if [ "$cause" = upstream ] && [ "$UPSTREAM_POLICY" != restart ]; then',
     'if false; then', 'policy_comes_from or report_mode'),
    ('s14 a live gateway is armed without the second arm',
     'if [ "$gateway_mode" = live ] && [ "${MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE:-}" != 1 ]; then', 'if false; then',
     'policy_comes_from'),
    ('s15 a typo arms the gateway', '*) UPSTREAM_POLICY=report; UPSTREAM_REASON=invalid-setting ;;',
     '*) UPSTREAM_POLICY=restart; UPSTREAM_REASON=armed ;;', 'policy_comes_from'),
    ('s16 dual mode is not off', 'if [ "${DUAL_MODE:-no}" = yes ]; then gateway_mode=both; fi', '',
     'policy_comes_from'),
    ('s17 the cooldown is skipped for the session trigger',
     'if [ "$last_restart" -gt 0 ] && [ $((now - last_restart)) -lt "$RESTART_COOLDOWN" ]; then',
     'if [ "$cause" = api-port ] && [ "$last_restart" -gt 0 ] && [ $((now - last_restart)) -lt "$RESTART_COOLDOWN" ]; then',
     'shared_cooldown or never_restart_twice'),
    ('s18 a closed port keeps the count', '            upstream_forget api-port-closed\n', '            :\n',
     'closed_or_unassessable'),
    ('s19 an unassessable probe keeps the count', '            upstream_forget probe-unavailable\n', '            :\n',
     'closed_or_unassessable'),
    ('s20 the pattern is not anchored', "UPSTREAM_RE='^mmr-upstream-v1", "UPSTREAM_RE='mmr-upstream-v1",
     'damaged_statement'),
    ('s21 two lines are accepted',
     '        if IFS= read -r extra || [ -n "$extra" ]; then return 2; fi   # ... and nothing after it\n', '',
     'damaged_statement'),
    ('s22 the one-story rule is skipped',
     '            if [ "$st_spell" -lt 1 ] || [ "$st_at" -lt "$st_held" ] \\\n'
     '                    || [ "$st_since" -ne $((st_at - st_held)) ]; then return 2; fi ;;',
     '            : ;;', 'damaged_statement'),
    ('s23 a FIFO is opened', '    if [ ! -f "$UPSTREAM_FILE" ] || [ ! -r "$UPSTREAM_FILE" ]; then return 2; fi\n', '',
     'regular_file'),
    ('s24 the peer of any section is used',
     'if [ "$section" = \'[Communication]\' ] && [[ "$line" =~ $PEER_RE ]]; then',
     'if [[ "$line" =~ $PEER_RE ]]; then', 'usable_peer'),
    ('s25 the drill interval works on live',
     'if [ "$gateway_mode" = paper ] && [[ "$MMR_GATEWAY_RECOVERY_DRILL_INTERVAL" =~ ^[1-9][0-9]{1,2}$ ]] \\',
     'if [[ "$MMR_GATEWAY_RECOVERY_DRILL_INTERVAL" =~ ^[1-9][0-9]{1,2}$ ]] \\', 'drill_interval_is_ignored'),
    ('s26 no lower bound on the drill interval',
     '&& [ "$((10#$MMR_GATEWAY_RECOVERY_DRILL_INTERVAL))" -ge "$DRILL_INTERVAL_MIN" ] \\', '\\',
     'drill_interval_is_ignored'),
    ('s27 a statement that says ok keeps the count', '    if [ "$st_state" != lost ]; then\n        if [ "$was" -gt 0 ]',
     '    if false; then\n        if [ "$was" -gt 0 ]', 'any_other_state or stale_statement_is_reported'),
    ('s28 the restart log blocks on a FIFO',
     '    if [ -e "$RESTART_LOG" ] && [ ! -f "$RESTART_LOG" ]; then return 0; fi\n', '',
     'restart_log_is_information_only'),
    ('s29 an invalid stamp is ignored for the session trigger',
     '        if [ ! -f "$STATE_FILE" ] || ! last_restart=$(cat "$STATE_FILE") || [[ ! "$last_restart" =~ ^[0-9]{1,10}$ ]]; then',
     '        if [ "$cause" = api-port ] && { [ ! -f "$STATE_FILE" ] || ! last_restart=$(cat "$STATE_FILE") || [[ ! "$last_restart" =~ ^[0-9]{1,10}$ ]]; }; then',
     'invalid_stamp or fifo_in_place_of_the_stamp'),
    ('s30 reach is probed only at the deciding check',
     '    ibkr_reachable\n    if [ "$reach" = ok ]; then\n        reach_ok=$((reach_ok + 1))',
     '    if [ "$upstream_streak" -ge "$UPSTREAM_CHECKS" ]; then ibkr_reachable; fi\n    if [ "$reach" = ok ]; then\n'
     '        reach_ok=$((reach_ok + 1))',
     'three_checks_of_one or unreachable_login_server'),
    # -- added with the implementation (2026-12-11) --
    ('s31 a NUL byte in the statement is not refused',
     '    if IFS= read -r -d \'\' extra < "$UPSTREAM_FILE" 2>/dev/null; then return 2; fi\n', '',
     'damaged_statement'),
    ('s32 the state file is left unreadable for trader_service',
     ' \\\n            && chmod 0644 "$temporary" 2>/dev/null && mv -f', ' \\\n            && mv -f',
     'published_at_start'),
    ('s33 the restart log is replaced, not appended to', '"$1" "$gateway_mode" "$UPSTREAM_POLICY" "$3" "$statement" >> "$RESTART_LOG"',
     '"$1" "$gateway_mode" "$UPSTREAM_POLICY" "$3" "$statement" > "$RESTART_LOG"', 'appended_not_replaced'),
    ('s34 report mode records a line at every check', '        if [ "$would_reported" != "$st_boot/$st_spell" ]; then',
     '        if true; then', 'records_once_per_spell'),
    ('s35 an unreachable check does not start the reach count again',
     '    else\n        reach_ok=0\n    fi\n    upstream_verdict=counting', '    fi\n    upstream_verdict=counting',
     'flapping'),
    ('s36 a statement that cannot be read is opened anyway (and bash says so at every check)',
     '    if [ ! -f "$UPSTREAM_FILE" ] || [ ! -r "$UPSTREAM_FILE" ]; then return 2; fi\n',
     '    if [ ! -f "$UPSTREAM_FILE" ]; then return 2; fi\n', 'cannot_read'),
    ('s37 the clock is not needed to spend the cooldown',
     '    if ! now=$(date +%s) || [[ ! "$now" =~ ^[0-9]{1,10}$ ]]; then\n        log "clock unavailable; not intervening"',
     '    now=$(date +%s) || now=1\n    if false; then\n        log "clock unavailable; not intervening"',
     'clock_that_fails_at_the_last_step'),
    ('s38 a dangling statement symlink is read as no statement',
     '    if [ ! -e "$UPSTREAM_FILE" ] && [ ! -L "$UPSTREAM_FILE" ]; then return 1; fi',
     '    if [ ! -e "$UPSTREAM_FILE" ]; then return 1; fi', 'dangling_symlink_in_place'),
    ('s39 the hold holds the API-port trigger too',
     '    if [ "$cause" = api-port ]; then\n        if [ "$failures" -gt "$FAIL_THRESHOLD" ]; then failures=$FAIL_THRESHOLD; fi',
     '    if [ "$cause" = api-port ]; then\n        if [ -e "$HOLD_FILE" ]; then continue; fi\n'
     '        if [ "$failures" -gt "$FAIL_THRESHOLD" ]; then failures=$FAIL_THRESHOLD; fi',
     'hold_does_not_hold_the_port_trigger'),
    ('s40 the stamp is not written for the session trigger',
     '    if ! printf \'%s\\n\' "$now" > "$temporary" || ! mv -f "$temporary" "$STATE_FILE"; then',
     '    if [ "$cause" = upstream ]; then rm -f "$temporary"; elif ! printf \'%s\\n\' "$now" > "$temporary" || ! mv -f "$temporary" "$STATE_FILE"; then',
     'three_checks_of_one or never_restart_twice'),
    # -- found by the review of 2026-12-11: each of these passed every test until its table case was written --
    ('s41 a restart is requested though no cooldown stamp could be made',
     '        log "restart state unavailable; not intervening"\n        declined restart-state-unavailable\n'
     '        continue',
     '        log "restart state unavailable; not intervening"\n        declined restart-state-unavailable\n'
     '        if [ "$cause" = upstream ]; then exit 42; fi\n        continue',
     'stamp_that_cannot_be_made'),
    ('s42 a check with no statement keeps the count',
     '        1) upstream_forget no-statement; return 1 ;;', '        1) upstream_verdict=no-statement; return 1 ;;',
     'no_statement_at_all'),
    ('s43 the count is not stopped at three',
     '        if [ "$upstream_streak" -gt "$UPSTREAM_CHECKS" ]; then upstream_streak=$UPSTREAM_CHECKS; fi\n', '',
     'stops_at_three or withheld_for_a_long_time'),
    ('s44 the one-story rule is skipped for partial',
     '        partial)\n            if [ "$st_at" -lt "$st_held" ] || [ "$st_since" -ne $((st_at - st_held)) ]; '
     'then return 2; fi ;;',
     '        partial)\n            : ;;', 'damaged_statement and partial'),
    # -- the same hole, looked for in the rest of the one-story rule --
    ('s45 an ok or down statement may carry a since',
     'if [ "$st_spell" -ne 0 ] || [ "$st_since" -ne 0 ] || [ "$st_held" -ne 0 ]; then return 2; fi ;;',
     'if [ "$st_spell" -ne 0 ] || [ "$st_held" -ne 0 ]; then return 2; fi ;;', 'damaged_statement and with and since'),
    ('s46 the one-story rule is skipped for down', '        ok|down)\n', '        ok)\n',
     'damaged_statement and down'),
    ('s47 the range of need is not checked',
     '    if [ "$st_need" -lt 60 ] || [ "$st_need" -gt 86400 ]; then return 2; fi\n', '',
     'damaged_statement and need'),
    # -- found by the second review of 2026-12-11: the clock was only ever made to FAIL, never to answer with
    #    something that is not a time, and only at every check or at the last step, never at one check in between --
    ("s48 the clock is used unchecked when the statement's age is read",
     '    if ! now=$(date +%s) || [[ ! "$now" =~ ^[0-9]{1,10}$ ]]; then\n        upstream_forget clock',
     '    if ! now=$(date +%s); then\n        upstream_forget clock',
     'not_answer_with_a_time_counts_nothing'),
    ('s49 a check with no clock keeps the count',
     '        upstream_forget clock "clock unavailable; IBKR-session statement not counted"\n',
     '        if [ "$upstream_verdict" != clock ]; then log "clock unavailable; IBKR-session statement not counted"; fi; '
     'upstream_verdict=clock\n',
     'cannot_be_believed and clock'),
    ('s50 the clock is used unchecked when the cooldown is spent',
     '    if ! now=$(date +%s) || [[ ! "$now" =~ ^[0-9]{1,10}$ ]]; then\n        log "clock unavailable; not intervening"',
     '    if ! now=$(date +%s); then\n        log "clock unavailable; not intervening"',
     'not_answer_with_a_time_at_the_last_step'),
    ('s51 eleven digits are a time when the cooldown is spent',
     '    if ! now=$(date +%s) || [[ ! "$now" =~ ^[0-9]{1,10}$ ]]; then\n        log "clock unavailable; not intervening"',
     '    if ! now=$(date +%s) || [[ ! "$now" =~ ^[0-9]+$ ]]; then\n        log "clock unavailable; not intervening"',
     'not_answer_with_a_time_at_the_last_step and eleven'),
    ("s52 the clock's pattern is not anchored when the cooldown is spent",
     '    if ! now=$(date +%s) || [[ ! "$now" =~ ^[0-9]{1,10}$ ]]; then\n        log "clock unavailable; not intervening"',
     '    if ! now=$(date +%s) || [[ ! "$now" =~ [0-9]{1,10} ]]; then\n        log "clock unavailable; not intervening"',
     'not_answer_with_a_time_at_the_last_step'),
    ('s53 the clock is used unchecked when the state is published',
     '    if [[ ! "$stamp" =~ ^[0-9]{1,10}$ ]]; then stamp=0; fi\n', '',
     'not_answer_with_a_time_counts_nothing'),
    ('s54 a jts.ini that is not a regular file is opened (a FIFO blocks the monitor, and the API-port trigger with it)',
     '    if [ ! -f "$JTS_INI" ] || [ ! -r "$JTS_INI" ]; then return 0; fi\n', '',
     'jts_ini and FIFO'),
    ('s55 a jts.ini that cannot be read is opened anyway (and bash says so at every counted check)',
     '    if [ ! -f "$JTS_INI" ] || [ ! -r "$JTS_INI" ]; then return 0; fi\n',
     '    if [ ! -f "$JTS_INI" ]; then return 0; fi\n',
     'jts_ini and unreadable'),
    # -- the same hole, looked for at every other check that does not count: these two were held only by dealt
    #    seeds of the differential test, which is a sampler; the next two had a table case and no entry --
    ('s56 a statement of the other mode keeps the count',
     '        upstream_forget foreign "IBKR-session statement is from a $st_mode trader_service and this gateway is '
     '$gateway_mode; not counting"\n',
     '        log "IBKR-session statement is from a $st_mode trader_service and this gateway is $gateway_mode; not '
     'counting"; upstream_verdict=foreign\n',
     'cannot_be_believed and mode'),
    ('s57 a statement that is not live keeps the count',
     '        upstream_forget stale "IBKR-session statement is ${age}s from this clock (limit ${UPSTREAM_MAX_AGE}s): '
     'trader_service is not reporting, or the two clocks disagree; not counting"\n',
     '        log "IBKR-session statement is ${age}s from this clock (limit ${UPSTREAM_MAX_AGE}s): trader_service is '
     'not reporting, or the two clocks disagree; not counting"; upstream_verdict=stale\n',
     'cannot_be_believed and (behind or future)'),
    ('s58 a damaged statement keeps the count',
     '        *) upstream_forget invalid "IBKR-session statement unreadable or invalid; not counting"; return 1 ;;',
     '        *) log "IBKR-session statement unreadable or invalid; not counting"; upstream_verdict=invalid; return 1 ;;',
     'damaged_statement and empty'),
    ('s59 a statement that no longer says lost keeps the count',
     '        upstream_forget "says-$st_state"\n', '        upstream_verdict="says-$st_state"\n',
     'any_other_state'),
    # -- two rules of the monitor's manners that nothing in this file ran --
    ('s60 a healthy gateway is told at every check that the session is no longer lost',
     '        if [ "$was" -gt 0 ]; then log "trader_service no longer reports the IBKR session lost ($st_state); '
     'count cleared"; fi\n',
     '        log "trader_service no longer reports the IBKR session lost ($st_state); count cleared"\n',
     'healthy_gateway_says_nothing'),
    ('s61 a timer that fails does not end the monitor',
     '        log "monitor timer failed; not intervening"\n        exit 2\n',
     '        log "monitor timer failed; not intervening"\n',
     'timer_that_fails'),
    # -- and two that passed EVERY test of the watchdog (three files, 299 tests) when they were tried --
    ('s62 what the last check concluded is carried into this one (one closed check after a withheld session '
     'restart requests the restart)',
     '    cause=api-port\n    case "$result" in', '    cause=${cause:-api-port}\n    case "$result" in',
     'one_closed_check_after'),
    ('s63 the closed checks are counted past three (a restart after ten of them is a record the trader cannot read)',
     '        if [ "$failures" -gt "$FAIL_THRESHOLD" ]; then failures=$FAIL_THRESHOLD; fi\n', '',
     'closed_checks_stop_at_three'),
    # -- which of two reasons is named: the differential test injects one fault per check and never meets two --
    ('s64 the clock is asked before the mode is compared',
     '    if [ "$st_mode" != "$gateway_mode" ]; then\n'
     '        upstream_forget foreign "IBKR-session statement is from a $st_mode trader_service and this gateway is '
     '$gateway_mode; not counting"\n        return 1\n    fi\n'
     '    if ! now=$(date +%s) || [[ ! "$now" =~ ^[0-9]{1,10}$ ]]; then\n'
     '        upstream_forget clock "clock unavailable; IBKR-session statement not counted"\n        return 1\n    fi\n',
     '    if ! now=$(date +%s) || [[ ! "$now" =~ ^[0-9]{1,10}$ ]]; then\n'
     '        upstream_forget clock "clock unavailable; IBKR-session statement not counted"\n        return 1\n    fi\n'
     '    if [ "$st_mode" != "$gateway_mode" ]; then\n'
     '        upstream_forget foreign "IBKR-session statement is from a $st_mode trader_service and this gateway is '
     '$gateway_mode; not counting"\n        return 1\n    fi\n',
     'first_reason_a_statement_does_not_count'),
    ("s65 the operator's hold is only named when IBKR can be reached",
     '    if [ -e "$HOLD_FILE" ] || [ -L "$HOLD_FILE" ]; then\n        upstream_verdict=held',
     '    if { [ -e "$HOLD_FILE" ] || [ -L "$HOLD_FILE" ]; } && [ "$reach" = ok ]; then\n        upstream_verdict=held',
     'first_thing_in_the_way'),
    ('s66 a gateway that only reports says a restart would be requested from inside the cooldown',
     '    if [ "$last_restart" -gt 0 ] && [ $((now - last_restart)) -lt "$RESTART_COOLDOWN" ]; then',
     '    if [ "$UPSTREAM_POLICY" = restart ] && [ "$last_restart" -gt 0 ] && [ $((now - last_restart)) -lt '
     '"$RESTART_COOLDOWN" ]; then',
     'first_thing_in_the_way or reports_only_what_would_really_happen'),
    # -- more of the same kind, looked for by changing the script one rule at a time --
    ('s67 the state file is rewritten in place (trader_service can read half a line)',
     '&& chmod 0644 "$temporary" 2>/dev/null && mv -f "$temporary" "$WATCHDOG_FILE" 2>/dev/null; then',
     '&& chmod 0644 "$temporary" 2>/dev/null && cat "$temporary" > "$WATCHDOG_FILE" && rm -f "$temporary"; then',
     'replaced_never_rewritten'),
    ('s68 a statement that was due once need not advance any more',
     '    if [ "$upstream_streak" -ge 1 ] && [ "$st_boot" = "$upstream_boot" ] && [ "$st_spell" -eq "$upstream_spell" ] \\\n'
     '            && [ "$st_seq" -gt "$upstream_seq" ]; then',
     '    if [ "$upstream_streak" -ge "$UPSTREAM_CHECKS" ] || { [ "$upstream_streak" -ge 1 ] && [ "$st_boot" = '
     '"$upstream_boot" ] && [ "$st_spell" -eq "$upstream_spell" ] \\\n'
     '            && [ "$st_seq" -gt "$upstream_seq" ]; }; then',
     'go_on_advancing'),
    ('s69 a gateway that only reports records its first would-be restart and no later one',
     '        if [ "$would_reported" != "$st_boot/$st_spell" ]; then\n            would_reported="$st_boot/$st_spell"\n',
     '        if [ -z "$would_reported" ]; then\n            would_reported=yes\n',
     'second_spell_seen'),
    ('s70 only a regular file named hold holds',
     '    if [ -e "$HOLD_FILE" ] || [ -L "$HOLD_FILE" ]; then\n        upstream_verdict=held',
     '    if [ -f "$HOLD_FILE" ] || [ -L "$HOLD_FILE" ]; then\n        upstream_verdict=held',
     'whatever_is_named_hold'),
    ('s71 the listener is said to have recovered at every healthy check',
     '            if [ "$failures" -gt 0 ]; then log "native API listener recovered"; fi\n',
     '            log "native API listener recovered"\n',
     'healthy_gateway_says_nothing'),
    # -- rules of the shared block and of the API-port trigger that only the API-port trigger's own file ran:
    #    under /bin/bash, never under the gateway image's shell, and not by this list --
    ('s72 the stamp is read as octal when it starts with a zero',
     '        last_restart=$((10#$last_restart))\n', '        last_restart=$((last_restart))\n',
     'leading_zero'),
    ('s73 an unassessable probe does not clear the port streak',
     '        *)\n            failures=0\n            upstream_forget probe-unavailable\n',
     '        *)\n            upstream_forget probe-unavailable\n',
     'unassessable_probe_clears'),
    # -- what the monitor PUBLISHES (information only: it is what trader_service tells the operator the watchdog
    #    will do). This one was not a rule the script had: it is the script as it was until the second review --
    ('s74 a port restart that the shared block declines is published as a closed port',
     'declined() {    # declined VERDICT\n    upstream_verdict=$1\n',
     'declined() {    # declined VERDICT\n    if [ "$cause" = upstream ]; then upstream_verdict=$1; fi\n',
     'declines_is_published or closed_checks_stop_at_three'),
    # -- found by the final review of 2026-12-11, the same way once more (each passed EVERY test of the watchdog
    #    under both shells; the script was right and is unchanged). Three ways in which what one check FOUND is
    #    what the next check believes - the class of s62 - where no case changed the world between two checks --
    ('s75 what one check found reachable is believed at the next (jts.ini gone at the deciding check: the restart '
     'is requested at a check at which nothing was probed)',
     "    local line section='' host='' port='' result=0\n    reach=unknown\n",
     "    local line section='' host='' port='' result=0\n",
     'found_reachable'),
    ('s76 the stamp read at one check is the stamp at the next (one the operator removed still suppresses both '
     'triggers, or is used as a number)',
     '    last_restart=0\n    if [ -e "$STATE_FILE" ]; then',
     '    last_restart=${last_restart:-0}\n    if [ -e "$STATE_FILE" ]; then',
     'stamp_that_was_removed'),
    ('s77 a restart is recorded against the last statement that was READ, whichever trigger requested it',
     '    if [ "$cause" = upstream ]; then statement=$st_line; fi\n',
     '    if [ -n "$st_line" ]; then statement=$st_line; fi\n',
     'recorded_against_no_statement'),
    # -- ... and three rules that had a case and a wrong script, and were held against that ONE wrong script,
    #    not against the rule: another wrong script passed --
    ('s78 the state file is copied over the old one (s67 writes with `>`, which an unwritable file stops; `cp -f` '
     'replaces a file it cannot open and rewrites in place one it can - on a gateway, always)',
     '&& chmod 0644 "$temporary" 2>/dev/null && mv -f "$temporary" "$WATCHDOG_FILE" 2>/dev/null; then',
     '&& chmod 0644 "$temporary" 2>/dev/null && cp -f "$temporary" "$WATCHDOG_FILE" 2>/dev/null '
     '&& rm -f "$temporary"; then',
     'never_written_through'),
    ('s79 a would-be restart is recorded once per spell NUMBER (s69 records the first and no later one; this one '
     'drops the first loss stated by another trader_service, whose spells start at 1 again)',
     '        if [ "$would_reported" != "$st_boot/$st_spell" ]; then\n            would_reported="$st_boot/$st_spell"\n',
     '        if [ "$would_reported" != "$st_spell" ]; then\n            would_reported="$st_spell"\n',
     'another_trader_service'),
    ('s80 a statement whose need is the upper bound itself is refused (s47 drops the range; 86400 is what '
     'gateway_recovery.parse accepts and what a trader_service set to it writes)',
     '    if [ "$st_need" -lt 60 ] || [ "$st_need" -gt 86400 ]; then return 2; fi\n',
     '    if [ "$st_need" -lt 60 ] || [ "$st_need" -ge 86400 ]; then return 2; fi\n',
     'threshold_is_the_one and 86400'),
]


def _pytest(tests, expression, env, cwd):
    command = [sys.executable, '-m', 'pytest', '-p', 'no:cacheprovider', '-q', '-x', '--timeout=900']
    command += [str(test) for test in tests]
    if expression:
        command += ['-k', expression]
    return subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True)


def failed_tests(output: str) -> list:
    """The tests pytest says failed, from the lines of its short summary
    (``FAILED file::test[case] - why``; an ERROR counts too), as
    ``file::test[case]``.

    A wrong script is KILLED when a test fails - any test. With --every-test
    that is the point, and it is also how a kill can be said for a wrong
    script that nothing notices: a test that fails by itself now and then.
    The final review of 2026-12-11 recorded two survivors as killed that way
    (the closed-loop test of the trader, at a rate of two in forty-five under
    load) and found it only by running them again; `1 failed, 83 passed` does
    not say which test it was. The name does: a kill by a test that has
    nothing to do with the change is a run to repeat, not a result."""
    names, summary = [], False
    for line in output.splitlines():
        # Only pytest's own summary: a captured log line starts with `ERROR `
        # too, and the trader's tests fail with its ERROR lines in the output.
        summary = summary or 'short test summary info' in line
        if summary and line.startswith(('FAILED ', 'ERROR ')):
            name = line.split(' ', 1)[1].split(' - ', 1)[0].strip()
            path, separator, test = name.partition('::')
            names.append(path.rsplit('/', 1)[-1] + separator + test)
    return names


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--bash', default='/bin/bash', help='the shell to run the watchdog with (default /bin/bash)')
    parser.add_argument('--every-test', action='store_true',
                        help='run EVERY test of the watchdog against each mutant instead of its named case(s): '
                             'the question is then "does anything notice", and a survivor is a finding')
    parser.add_argument('--without', metavar='EXPR',
                        help='with --every-test: leave these tests out (pytest -k syntax). A new entry should '
                             'SURVIVE without the case that was written for it')
    parser.add_argument('names', nargs='*', help='only mutants whose name starts with one of these')
    args = parser.parse_args()
    if args.without and not args.every_test:
        parser.error('--without goes with --every-test')

    script = SCRIPT.read_text()
    chosen = [m for m in MUTANTS if not args.names or any(m[0].startswith(name) for name in args.names)]
    if not chosen:
        print('no mutant matches', file=sys.stderr)
        return 1
    killed, problems = 0, []
    for name, old, new, selector in chosen:
        if script.count(old) != 1:
            problems.append(name)
            print(f'ANCHOR x{script.count(old)}  {name}', flush=True)
            continue
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'scripts').mkdir()
            mutant = root / 'scripts' / SCRIPT.name
            mutant.write_text(script.replace(old, new))
            env = {**os.environ, 'MMR_WATCHDOG_SCRIPT': str(mutant), 'MMR_WATCHDOG_BASH': args.bash,
                   'PYTHONDONTWRITEBYTECODE': '1'}
            if not args.every_test:
                asked = f'-k {selector}'
                runs = [_pytest([TESTS], selector, env, ROOT)]
            else:
                expression = f'not ({args.without})' if args.without else ''
                asked = 'every test' + (f' but {args.without}' if args.without else '')
                runs = [_pytest(EVERY_TEST, expression, env, ROOT)]
                if runs[0].returncode != 1:
                    # The API-port trigger's own file runs the script BESIDE it
                    # (a harness of its own, on purpose): give it a root of
                    # its own, with the mutant in it.
                    shutil.copy2(HEALTHCHECK, root / 'scripts' / HEALTHCHECK.name)
                    (root / 'tests').mkdir()
                    shutil.copy2(PORT_TESTS, root / 'tests' / PORT_TESTS.name)
                    runs.append(_pytest([root / 'tests' / PORT_TESTS.name], expression, env, root))
        dead = any(run.returncode == 1 for run in runs)
        tail = [line for run in runs for line in run.stdout.splitlines() if ' passed' in line or ' failed' in line]
        if dead:
            killed += 1
        else:
            problems.append(name)
        # ... and WHICH test failed: `1 failed, 83 passed` is the same line for the
        # case that holds the rule and for a test that fails by itself.
        by_what = [test for run in runs for test in failed_tests(run.stdout)]
        print(f'{"KILLED  " if dead else "SURVIVED"} {name}  [{asked}] {" | ".join(tail[-len(runs):])}'
              + (f'  <- {", ".join(by_what)}' if by_what else ''), flush=True)
    by = 'some test of the watchdog' if args.every_test else 'their named table cases'
    print(f'{killed} of {len(chosen)} mutants killed by {by} ({args.bash})')
    if problems:
        print('NOT KILLED: ' + '; '.join(problems), file=sys.stderr)
    return 1 if problems else 0


if __name__ == '__main__':
    raise SystemExit(main())
