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
the statement is dropped by one and ends the line for the other).

About eight minutes (two of the mutants block on a FIFO until the sandbox
gives up on them, two minutes each). Dev-only, like scripts/run_mutation.sh;
not part of the suite.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'scripts' / 'ib_gateway_watchdog.sh'
TESTS = ROOT / 'tests' / 'test_ib_gateway_watchdog_session.py'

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
]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--bash', default='/bin/bash', help='the shell to run the watchdog with (default /bin/bash)')
    parser.add_argument('names', nargs='*', help='only mutants whose name starts with one of these')
    args = parser.parse_args()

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
            mutant = Path(directory) / 'ib_gateway_watchdog.sh'
            mutant.write_text(script.replace(old, new))
            env = {**os.environ, 'MMR_WATCHDOG_SCRIPT': str(mutant), 'MMR_WATCHDOG_BASH': args.bash,
                   'PYTHONDONTWRITEBYTECODE': '1'}
            proc = subprocess.run([sys.executable, '-m', 'pytest', '-p', 'no:cacheprovider', '-q', '-x',
                                   '--timeout=900', str(TESTS), '-k', selector],
                                  cwd=ROOT, env=env, capture_output=True, text=True)
        dead = proc.returncode == 1
        tail = [line for line in proc.stdout.splitlines() if ' passed' in line or ' failed' in line][-1:]
        if dead:
            killed += 1
        else:
            problems.append(name)
        print(f'{"KILLED  " if dead else "SURVIVED"} {name}  [-k {selector}] {" ".join(tail)}', flush=True)
    print(f'{killed} of {len(chosen)} mutants killed by their named table cases ({args.bash})')
    if problems:
        print('NOT KILLED: ' + '; '.join(problems), file=sys.stderr)
    return 1 if problems else 0


if __name__ == '__main__':
    raise SystemExit(main())
