"""Statement texts and tables shared by the tests of the gateway recovery.

The rule "what is a statement, and what may the watchdog do" has two
implementations: ``trader/trading/gateway_recovery.py`` (``parse``,
``effective_policy``; contracted, mutation-tested) and
``scripts/ib_gateway_watchdog.sh`` (bash: the gateway image is not ours and
has no Python). ONE list for both: the tests of the module and the sandbox
tests of the script read ``DAMAGED`` and ``POLICIES`` from here, so a text one
of them refuses and the other accepts fails a test.

Plain text only. Nothing here imports ``trader``: the script's tests must not
depend on the Python implementation they are compared with.
"""

NOW = 1_800_000_000
BOOT = 'a' * 32
OTHER_BOOT = 'b' * 32


def statement(state='lost', mode='paper', boot=BOOT, spell=1, seq=1, at=NOW, held=700, need=600, since=None):
    """One ``upstream_state`` line as trader_service writes it. ``since`` is
    derived unless given (to build a line whose fields contradict each other)."""
    if since is None:
        since = at - held if state in ('lost', 'partial') else 0
    if state in ('ok', 'down'):
        spell, held = 0, 0
    return (f'mmr-upstream-v1 state={state} mode={mode} boot={boot} spell={spell} seq={seq} at={at} '
            f'since={since} held={held} need={need}\n')


def lost_run(count, *, start_seq=10, held=700, **kw):
    """``count`` consecutive checks of one advancing, mature statement."""
    return [statement(seq=start_seq + 10 * index, held=held + 300 * index, **kw) for index in range(count)]


def _line(state, spell=0, at=NOW, since=0, held=0):
    """A line with exactly these fields, whether or not they tell one story."""
    return (f'mmr-upstream-v1 state={state} mode=paper boot={BOOT} spell={spell} seq=30 at={at} since={since} '
            f'held={held} need=600\n')


# Most are ONE defect away from a statement that is fresh and due to act. The
# exceptions are the entries for the states that are never acted on (`ok ...`,
# `down ...`, `partial ...`) and the two whose `held` is longer than their own
# clock: their damage cannot cause a restart. It shows in what the watchdog
# SAYS it read (`invalid`, not `says-partial` / `says-ok` / `stale`) - which is
# what trader_service and `mmr verify` then tell the operator - and it is where
# the shell and ``parse`` would otherwise be free to disagree. Every clause of
# the one-story rule, for every state, has an entry here.
GOOD = statement(seq=30, held=1300)
DAMAGED = {
    'empty': '',
    'newline only': '\n',
    'no trailing newline': GOOD.rstrip('\n'),
    'two lines': GOOD + GOOD,
    'blank second line': GOOD + '\n',
    'leading space': ' ' + GOOD,
    'trailing space': GOOD.rstrip('\n') + ' \n',
    'doubled space': GOOD.replace(' mode=', '  mode='),
    'wrong version': GOOD.replace('v1', 'v2'),
    'upper-case hex': GOOD.replace(BOOT, 'A' * 32),
    '31 hex': GOOD.replace(BOOT, 'a' * 31),
    'a sign': GOOD.replace('held=1300', 'held=-1300'),
    'a plus': GOOD.replace('held=1300', 'held=+1300'),
    'an exponent': GOOD.replace('held=1300', 'held=1e9'),
    'hex number': GOOD.replace('held=1300', 'held=0x10'),
    'leading zero': GOOD.replace('seq=30', 'seq=030'),
    'missing field': GOOD.replace(' need=600', ''),
    'extra field': GOOD.rstrip('\n') + ' extra=1\n',
    'fields swapped': GOOD.replace('state=lost mode=paper', 'mode=paper state=lost'),
    'command substitution': GOOD.replace('held=1300', 'held=$(id)'),
    'arithmetic bait': GOOD.replace('held=1300', 'held=a[$(id)]'),
    '11 digits': GOOD.replace(f'at={NOW}', 'at=18000000000'),
    'unknown state': GOOD.replace('state=lost', 'state=gone'),
    'lost with spell 0': statement(seq=30, held=1300, spell=0),
    'since does not match': statement(seq=30, held=1300, since=NOW - 1299),
    'since zero while lost': statement(seq=30, held=1300, since=0),
    'ok with a spell': _line('ok', spell=1),
    'ok with held': _line('ok', held=5),
    'ok with since': _line('ok', since=5),
    'down with a spell': _line('down', spell=1),
    'down with held': _line('down', held=5),
    'down with since': _line('down', since=5),
    'partial since does not match': statement(state='partial', seq=30, held=1300, since=NOW - 1299),
    'partial since zero': statement(state='partial', seq=30, held=1300, since=0),
    # `since` cannot be negative, so a `held` longer than the line's own clock
    # can never satisfy since == at - held (the shell also says at < held).
    'partial held longer than its clock': _line('partial', at=1300, since=0, held=1301),
    'lost held longer than its clock': _line('lost', spell=1, at=1300, since=0, held=1301),
    'need below 60': statement(seq=30, held=1300, need=59),
    'need above a day': statement(seq=30, held=1300, need=86401),
    'over 200 characters': GOOD.rstrip('\n') + ' ' * 200 + '\n',
    'binary junk': '\x00\xff\x01mmr-upstream-v1\n',
    'carriage return': GOOD.rstrip('\n') + '\r\n',
    # bash's `read` drops a NUL byte (4+) or stops at it (3): without its own
    # check the shell would read these two as GOOD itself.
    'embedded NUL': GOOD.replace(' mode=', '\x00 mode='),
    'NUL after the line': GOOD + '\x00',
}

# One check can have more than one thing wrong with it: a statement of the
# other mode that is also stale, read at a check with no clock. Both
# implementations ask in ONE order - the file, the mode, the clock, the age,
# the state - and the first reason that applies is the one the monitor
# publishes, which is what trader_service and `mmr verify` then tell the
# operator is wrong. The differential test injects one fault per check and
# never meets two, so the order is held here:
#   (the statement, the verdict at a check with a clock, the verdict at one without)
REASONS_IN_ORDER = [
    (None, 'no-statement', 'no-statement'),
    ('junk\n', 'invalid', 'invalid'),
    (GOOD.replace('mode=paper', 'mode=live').replace('held=1300', 'held=-1300'), 'invalid', 'invalid'),   # ... of the other mode
    (statement(seq=1, mode='live'), 'foreign', 'foreign'),
    (statement(seq=2, mode='live', at=NOW - 500), 'foreign', 'foreign'),            # ... and left behind
    (statement(state='ok', seq=3, mode='live'), 'foreign', 'foreign'),              # ... and not lost
    (statement(seq=4, at=NOW - 500), 'stale', 'clock'),
    (statement(state='ok', seq=5, at=NOW + 500), 'stale', 'clock'),                 # ... and not lost
    (statement(state='partial', seq=6, held=40, at=NOW - 500), 'stale', 'clock'),
    (statement(state='down', seq=7), 'says-down', 'clock'),
    (statement(seq=8), 'counting', 'clock'),
]

# The same for a statement that is DUE: what stands between it and the
# restart is asked in one order - the operator's hold, whether IBKR can be
# reached now, whether it could at the check before, the cooldown stamp, the
# clock, the cooldown, the policy - and the first that applies is published.
# In each row everything LATER in that order is in the way as well, so a
# script (or a model) that asked in another order names something else. The
# order is what makes "REPORT ONLY ... a restart would be requested now" true:
# it is said only when an armed gateway would have restarted.
#   (hold, the reach probe's exit codes, the stamp, a clock at the last step, the setting) -> the verdict
_NO_COOLDOWN_LEFT, _IN_COOLDOWN = None, f'{NOW - 60}\n'
GATES_IN_ORDER = [
    (True, [1], 'junk\n', False, 'report', 'held'),
    (False, [127], 'junk\n', False, 'report', 'reach-unknown'),
    (False, [1], 'junk\n', False, 'report', 'unreachable'),
    (False, [1, 1, 0], 'junk\n', False, 'report', 'settling'),
    (False, [0], 'junk\n', False, 'report', 'bad-restart-state'),
    (False, [0], _IN_COOLDOWN, False, 'report', 'clock'),
    (False, [0], _IN_COOLDOWN, True, 'report', 'cooldown'),
    (False, [0], _NO_COOLDOWN_LEFT, True, 'report', 'would-restart'),
    (False, [0], _NO_COOLDOWN_LEFT, True, None, 'restart-requested'),
]

# The policy table of the design, one row per line of it and per way of
# getting it wrong:
#   TRADING_MODE, MMR_GATEWAY_UPSTREAM_RECOVERY, ..._LIVE, DUAL_MODE -> policy, reason
# None = the variable is not set.
POLICIES = [
    ('paper', None, None, 'no', 'restart', 'armed'),
    ('paper', 'restart', None, 'no', 'restart', 'armed'),
    ('paper', '', None, 'no', 'restart', 'armed'),
    ('paper', 'report', None, 'no', 'report', 'set-report'),
    ('paper', 'report', '1', 'no', 'report', 'set-report'),
    ('paper', 'off', None, 'no', 'off', 'set-off'),
    ('paper', 'Restart', None, 'no', 'report', 'invalid-setting'),
    ('paper', 'on', None, 'no', 'report', 'invalid-setting'),
    ('paper', ' restart', None, 'no', 'report', 'invalid-setting'),
    ('live', None, None, 'no', 'report', 'live-not-armed'),
    ('live', 'restart', None, 'no', 'report', 'live-not-armed'),      # a paper-era setting never arms live
    ('live', 'restart', '0', 'no', 'report', 'live-not-armed'),
    ('live', 'restart', 'yes', 'no', 'report', 'live-not-armed'),
    ('live', 'restart', '1 ', 'no', 'report', 'live-not-armed'),
    ('live', None, '1', 'no', 'restart', 'armed'),
    ('live', 'restart', '1', 'no', 'restart', 'armed'),
    ('live', 'report', '1', 'no', 'report', 'set-report'),
    ('live', 'off', '1', 'no', 'off', 'set-off'),
    ('live', 'bogus', '1', 'no', 'report', 'invalid-setting'),
    ('both', None, '1', 'no', 'off', 'dual-mode'),
    ('paper', None, None, 'yes', 'off', 'dual-mode'),
    ('live', 'restart', '1', 'yes', 'off', 'dual-mode'),
    ('', 'restart', '1', 'no', 'off', 'unknown-mode'),
    ('demo', 'restart', '1', 'no', 'off', 'unknown-mode'),
]
