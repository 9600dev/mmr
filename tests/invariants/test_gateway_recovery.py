"""Invariant of record: when a gateway may be restarted for a lost IBKR session.

WHAT THIS PROTECTS
    On 2026-12-10 the paper gateway was logged out of IBKR for 1 h 45 min in
    the middle of the US session with its API port up, and nothing recovered
    it. The recovery built for that state restarts the gateway CONTAINER. On a
    live account a restart is a full login - a prompt on the owner's phone -
    and a restart of a session that would have healed exchanges a working
    gateway for one that waits for a person. So the decision "restart now" is
    one of the few in this system whose WRONG answer costs money in both
    directions, and it is made by two programs in two languages:

      * trader_service decides what the connection shows and states it
        (``assess`` / ``statement_of`` / ``render``);
      * the watchdog inside the gateway container (bash) decides whether that
        statement may be believed and acted on. ``parse`` /
        ``effective_policy`` / ``watchdog_step`` / ``watchdog_gate`` are its
        specification; the sandbox tests hold the script to them.

THE HARMS, AND THE PROPERTY THAT FORBIDS EACH
    1. Calling a session lost that is not. LOST needs every clause - a
       connected socket, an ANSWERED probe, IB's own unanswered 1100 and every
       class of farm broken - and is never older than its youngest piece of
       evidence. A closed socket says nothing; no 1100 says nothing.
    2. Claiming time that was not measured. The statement's ``held`` is
       rounded DOWN, and a more recent sign of life never makes it older. An
       age that cannot be read (NaN, an infinity, a negative) is "just now",
       never "infinitely long ago": it can only make the condition YOUNGER.
    3. Acting on text that is not a statement. Every edit of a rendered line
       is either nothing, or a statement that renders back to exactly that
       text - the language is canonical, so the shell and Python cannot read
       one line two ways. Every damaged statement the shell is tested against
       is nothing here too.
    4. Arming a live gateway by accident. Only the strict second arm restarts
       a live gateway; a typo, a paper-era setting or dual mode never does.
    5. Restarting on a stale, frozen, foreign or interrupted statement. A
       restart is due only for a present, valid, same-mode, fresh statement
       that says LOST, is old enough, and continues the remembered boot and
       spell with a larger sequence number for the third check running. On
       the trader's side a spell continues only from one LOST look to the
       next, at most 90 s apart, with ``held`` not having gone down - a
       suspended host or a sign of life in between starts another.
    6. Restarting when a restart cannot help, or twice. ``restart`` needs the
       policy, no hold, IBKR reachable now and at the check before, a clock,
       and a cooldown stamp that is absent, zero or thirty minutes old.
    7. Not recovering the state it was built for, or firing on one that
       heals. The incident's timeline through the model: a restart 600-930 s
       after the 1100 at every phase of the checks; no spell that healed -
       the longest on record is 100 s - ever fires, not even with the
       threshold at its 60 s drill floor.

The numbers are written out here (600, 120, 3, 2, 1800), not imported: a
change to the implementation's constants must not rewrite the spec.
"""

from __future__ import annotations

import itertools

import pytest
from hypothesis import given, settings, strategies as st

from gateway_statements import BOOT, DAMAGED, NOW, OTHER_BOOT
from trader.trading import gateway_recovery as gr
from trader.trading.gateway_recovery import Assessment, Evidence, Statement, Watch

_SETTINGS = settings(max_examples=400, deadline=None)

_AGES = st.one_of(st.none(), st.floats(allow_nan=True, allow_infinity=True), st.floats(0, 100_000),
                  st.sampled_from([0.0, 599.0, 600.0, 601.0, -1.0]))
_EVIDENCE = st.builds(Evidence, st.booleans(), st.sampled_from([True, False, None]), _AGES, _AGES, _AGES, _AGES)


def _readable(age):
    return age is not None and age == age and 0 <= age < float('inf')


# ---------------------------------------------------------------- 1. lost needs every clause

@_SETTINGS
@given(_EVIDENCE)
def test_lost_needs_every_clause_and_is_never_older_than_any_evidence(e):
    a = gr.assess(e)
    assert a.state in ('ok', 'down', 'partial', 'lost')
    assert a.held_s == a.held_s and 0 <= a.held_s < float('inf')
    if a.state == 'lost':
        assert e.socket_connected is True and e.link_answering is True
        assert e.lost_s is not None and e.farms_s is not None
        for age in (e.lost_s, e.farms_s, e.farm_ok_s, e.tick_s):
            if _readable(age):
                assert a.held_s <= age
            elif age is not None:
                assert a.held_s == 0.0                   # unreadable evidence reads as "just now"
    if e.socket_connected is not True:
        assert a == Assessment('down', 0.0, '')          # a closed socket says nothing about the session
    elif e.lost_s is None:
        assert a == Assessment('ok', 0.0, '')            # no 1100 on this connection
    elif e.link_answering is not True or e.farms_s is None:
        assert a.state == 'partial'                      # never stated for recovery


@_SETTINGS
@given(_EVIDENCE)
def test_with_every_clause_the_state_is_lost_and_held_is_the_youngest_evidence(e):
    """The other direction: the incident must not be missed. With every clause
    present the answer is LOST, held for exactly as long as the youngest
    readable piece of evidence."""
    if not (e.socket_connected is True and e.link_answering is True and e.lost_s is not None
            and e.farms_s is not None):
        return
    a = gr.assess(e)
    assert a.state == 'lost'
    ages = [age if _readable(age) else 0.0 for age in (e.lost_s, e.farms_s, e.farm_ok_s, e.tick_s) if age is not None]
    assert a.held_s == min(ages)


# ---------------------------------------------------------------- 2. no second that was not measured

@_SETTINGS
@given(_EVIDENCE, st.sampled_from(['farm_ok_s', 'tick_s', 'farms_s', 'lost_s']), st.floats(0, 100_000))
def test_a_more_recent_sign_of_life_never_makes_it_older(e, field, younger):
    """Shortening any one READABLE age never lengthens ``held_s``."""
    before = gr.assess(e)
    current = getattr(e, field)
    if not _readable(current) or younger > current:
        # None: there is no such sign to make more recent. Unreadable: it
        # already reads as "just now" (the pinned case below).
        return
    after = gr.assess(e._replace(**{field: younger}))
    if before.state == 'lost' and after.state == 'lost':
        assert after.held_s <= before.held_s


def test_an_age_that_cannot_be_read_is_just_now_never_infinitely_old():
    """PINNED - found by Hypothesis in the first full run of this file,
    2026-12-11, before it was committed: ``Evidence(True, True, inf, 1.0,
    None, None)``, field ``lost_s``, younger ``1.0``.

    The property above was first written (in the design's prototype) for any
    age with ``younger <= current``, guarding only against None and NaN. An
    infinite age passed that guard as if it were a real and very old one, and
    the property then demanded ``1.0 <= 0.0``: it contradicted the two
    properties of harm 1, which say an unreadable age reads as 0. The code was
    right and the property was not. Reading "cannot be read" as "just now" is
    the direction that can only DELAY a restart; reading it as "very old"
    would let one bad number lengthen ``held`` past what was measured."""
    unreadable = Evidence(True, True, float('inf'), 1.0, None, None)
    assert gr.assess(unreadable) == Assessment('lost', 0.0, '1100')
    assert gr.assess(unreadable._replace(lost_s=1.0)) == Assessment('lost', 1.0, '1100')      # older, and rightly
    for bad in (float('inf'), float('-inf'), float('nan'), -1.0, -0.001):
        for field in ('lost_s', 'farms_s', 'farm_ok_s', 'tick_s'):
            evidence = Evidence(True, True, 700.0, 700.0, 700.0, 700.0)._replace(**{field: bad})
            assert gr.assess(evidence).state == 'lost' and gr.assess(evidence).held_s == 0.0, (field, bad)


@_SETTINGS
@given(st.builds(Assessment, st.sampled_from(['ok', 'down', 'partial', 'lost']), st.floats(-10, 1e9), st.just('')),
       st.sampled_from(['paper', 'live']), st.integers(1, 5), st.integers(1, 99),
       st.integers(9_999_999, 9_999_999_999), st.integers(60, 86_400))
def test_statement_of_never_claims_a_second_that_was_not_measured(a, mode, spell, seq, now, need):
    s = gr.statement_of(a, mode, BOOT, spell, seq, now, need)
    assert s.held <= max(a.held_s, 0.0)                  # rounded DOWN
    assert s.state == a.state and s.at == now and s.need == need
    if a.state in ('lost', 'partial'):
        assert s.held > max(a.held_s, 0.0) - 1 or s.held == 9_999_999      # and by less than a second
        assert s.since == s.at - s.held
    else:
        assert (s.spell, s.since, s.held) == (0, 0, 0)
    assert gr.parse(gr.render(s)) == s                   # what is stated can always be read back


# ---------------------------------------------------------------- 3. only a statement is a statement

_STATEMENTS = st.one_of(
    st.builds(lambda mode, boot, seq, at, need, state: Statement(state, mode, boot, 0, seq, at, 0, 0, need),
              st.sampled_from(['paper', 'live']), st.sampled_from([BOOT, OTHER_BOOT, '0123456789abcdef' * 2]),
              st.integers(1, 9_999_999_999), st.integers(9_999_999, 9_999_999_999),
              st.integers(60, 86_400), st.sampled_from(['ok', 'down'])),
    st.builds(lambda mode, boot, spell, seq, at, held, need, state:
              Statement(state, mode, boot, spell, seq, at, at - held, held, need),
              st.sampled_from(['paper', 'live']), st.sampled_from([BOOT, OTHER_BOOT]), st.integers(1, 999_999_999),
              st.integers(1, 9_999_999_999), st.integers(9_999_999, 9_999_999_999), st.integers(0, 9_999_999),
              st.integers(60, 86_400), st.sampled_from(['lost', 'partial'])),
)


@_SETTINGS
@given(_STATEMENTS, st.integers(0, 220), st.sampled_from(list(' 0123456789abcdef=-+.\n\tx')))
def test_any_edit_is_a_statement_that_renders_back_exactly_or_nothing(s, position, char):
    text = gr.render(s)
    assert gr.parse(text) == s
    position %= len(text)
    for edited in (text[:position] + char + text[position:], text[:position] + char + text[position + 1:],
                   text[:position] + text[position + 1:], text[:position]):
        parsed = gr.parse(edited)
        assert parsed is None or gr.render(parsed) == edited


@_SETTINGS
@given(st.one_of(st.none(), st.text(), st.binary().map(lambda b: b.decode('latin-1')), st.integers()))
def test_parse_never_raises(text):
    assert gr.parse(text) is None or isinstance(text, str)


@pytest.mark.parametrize('name', sorted(DAMAGED))
def test_every_damaged_statement_the_shell_refuses_is_nothing_here_too(name):
    """One list for both implementations of the rule (the sandbox runs the
    same texts through the script). This list, not the random edits above, is
    what pins the one-story rule: a ``parse`` that skipped it survived the
    edits and failed seven of these."""
    assert gr.parse(DAMAGED[name]) is None


def test_the_list_of_damaged_statements_covers_the_one_story_rule():
    """So that nobody shortens the list to the syntax errors."""
    assert {'lost with spell 0', 'since does not match', 'since zero while lost', 'ok with a spell', 'ok with held',
            'need below 60', 'need above a day', 'two lines', 'no trailing newline', 'leading zero',
            'arithmetic bait', 'command substitution'} <= set(DAMAGED)
    assert len(DAMAGED) >= 33


# ---------------------------------------------------------------- 4. a live gateway is armed on purpose

_MODES = ['paper', 'live', 'both', '', 'x', 'Live', 'live ']
_SETTINGS_RAW = ['', 'restart', 'report', 'off', 'x', 'Restart', ' restart', 'restart ']
_ARMS = ['', '1', '0', 'yes', '1 ', ' 1', 'true', '11']


def test_only_the_strict_second_arm_restarts_a_live_gateway():
    """Over every combination (the domain is finite: 896)."""
    armed_live = 0
    for mode, dual, raw, arm in itertools.product(_MODES, [False, True], _SETTINGS_RAW, _ARMS):
        policy = gr.effective_policy(mode, dual, raw, arm)
        case = (mode, dual, raw, arm, policy)
        assert policy.policy in ('restart', 'report', 'off'), case
        if policy.policy == 'restart':
            assert dual is False and mode in ('paper', 'live') and raw in ('', 'restart'), case
            if mode == 'live':
                assert arm == '1', case                  # exactly: not ' 1', not 'yes', not 'true'
                armed_live += 1
        if policy.policy != 'off':
            assert dual is False and mode in ('paper', 'live'), case     # one monitor cannot serve two gateways
        # ... and the other direction: the trigger exists to be armed
        if mode == 'paper' and dual is False and raw in ('', 'restart'):
            assert policy.policy == 'restart', case
        if mode == 'live' and dual is False and raw in ('', 'restart'):
            assert policy.policy == ('restart' if arm == '1' else 'report'), case
    assert armed_live == 2                               # ('', '1') and ('restart', '1'), of 896


# ---------------------------------------------------------------- 5. three advancing checks of one live statement

_NUMBERS = st.one_of(st.floats(allow_nan=True, allow_infinity=True), st.floats(0, 100_000),
                     st.sampled_from([0.0, 30.0, 89.9, 90.0, 90.1, 600.0]))


@_SETTINGS
@given(st.one_of(st.none(), _NUMBERS), _NUMBERS, _NUMBERS)
def test_a_spell_continues_only_over_a_short_gap_and_never_when_held_went_down(previous, elapsed, held):
    same_spell = gr.continues(previous, elapsed, held)
    if same_spell:
        assert previous is not None                      # the previous look said LOST
        assert 0 <= elapsed <= 90                        # three pulses at most between two looks
        assert held >= previous                          # nothing contradicted it in between
    # the other direction: the ordinary pulses of one outage are ONE spell (or
    # the watchdog would start counting again at every check)
    if previous is not None and _readable(previous) and _readable(held) and _readable(elapsed) \
            and elapsed <= 90 and held >= previous:
        assert same_spell is True


_WATCHES = st.builds(Watch, st.integers(0, 3), st.sampled_from(['', BOOT, OTHER_BOOT]), st.integers(0, 3),
                     st.integers(0, 50), st.integers(0, 2)).filter(lambda w: w.reach_ok <= w.streak)
_NEAR = st.builds(
    lambda state, mode, boot, spell, seq, skew, held, need: (
        Statement(state, mode, boot, spell if state in ('lost', 'partial') else 0, seq, NOW + skew,
                  (NOW + skew - held) if state in ('lost', 'partial') else 0,
                  held if state in ('lost', 'partial') else 0, need)),
    st.sampled_from(['lost'] * 6 + ['ok', 'down', 'partial']), st.sampled_from(['paper'] * 5 + ['live']),
    st.sampled_from([BOOT] * 5 + [OTHER_BOOT]), st.integers(1, 3), st.integers(1, 60),
    st.sampled_from([0, 0, 0, 119, 120, 121, -120, -121, 5000]), st.sampled_from([0, 59, 60, 599, 600, 601, 5000]),
    st.sampled_from([60, 600]))


@settings(max_examples=1000, deadline=None)
@given(_WATCHES, st.booleans(), st.one_of(st.none(), _NEAR), st.one_of(st.none(), st.just(NOW)),
       st.sampled_from(['paper', 'live']), st.sampled_from([True, False, None]))
def test_watchdog_step_contract_holds_and_due_needs_three_advancing_checks(watch, present, s, now, mode, reach):
    after, verdict = gr.watchdog_step(watch, present, s, now, mode, reach)      # deal checks its contract too
    assert verdict in ('no-statement', 'invalid', 'foreign', 'clock', 'stale', 'says-ok', 'says-down',
                       'says-partial', 'counting', 'due')
    if verdict in ('due', 'counting'):
        assert present and s is not None and now is not None
        assert s.state == 'lost' and s.mode == mode and abs(NOW - s.at) <= 120
        assert (after.boot, after.spell, after.seq) == (s.boot, s.spell, s.seq)
        assert 1 <= after.streak <= 3
        if after.streak > 1:                             # the previous check's statement, advanced
            assert watch.streak >= after.streak - 1
            assert watch.boot == s.boot and watch.spell == s.spell and s.seq > watch.seq
        assert after.reach_ok <= after.streak and after.reach_ok <= 2
        if after.reach_ok:
            assert reach is True                         # reachable at THIS check
        if after.reach_ok == 2:
            assert watch.reach_ok >= 1                   # ... and at the one before
    else:
        assert after == Watch(0, '', 0, 0, 0)            # every other verdict forgets
    if verdict == 'due':
        assert after.streak == 3 and watch.streak >= 2 and s.held >= s.need


@settings(max_examples=1000, deadline=None)
@given(_WATCHES, _NEAR, st.sampled_from([True, False, None]))
def test_a_live_mature_advancing_statement_is_always_counted(watch, s, reach):
    """The other direction: the watchdog must not lose the incident. A fresh
    LOST statement of this gateway's mode always counts, and when it advances
    the remembered one from a streak of two it is due once it is old enough."""
    if s.state != 'lost' or abs(NOW - s.at) > 120:
        return
    after, verdict = gr.watchdog_step(watch, True, s, NOW, s.mode, reach)
    assert verdict in ('counting', 'due') and after.streak >= 1
    advancing = watch.streak >= 1 and watch.boot == s.boot and watch.spell == s.spell and s.seq > watch.seq
    assert after.streak == (min(watch.streak + 1, 3) if advancing else 1)
    assert (verdict == 'due') == (after.streak == 3 and s.held >= s.need)


# ---------------------------------------------------------------- 6. every gate, in one place

def test_gate_restart_needs_every_gate():
    """Over every combination (the domain is finite: 1,296)."""
    open_stamps = (None, '0\n', f'{NOW - 1800}\n')        # never restarted, or thirty minutes ago
    restarts = 0
    for policy, hold, reach, reach_ok, stamp, now in itertools.product(
            ['restart', 'report', 'off', 'x'], [False, True], [True, False, None], [0, 1, 2],
            [None, '', 'x\n', '0\n', f'{NOW}\n', f'{NOW - 1799}\n', f'{NOW - 1800}\n', f'{NOW + 5}\n', '1\n2\n'],
            [None, NOW]):
        verdict = gr.watchdog_gate(policy, hold, reach, reach_ok, stamp, now)
        case = (policy, hold, reach, reach_ok, stamp, now, verdict)
        assert verdict in ('held', 'reach-unknown', 'unreachable', 'settling', 'bad-restart-state', 'clock',
                           'cooldown', 'would-restart', 'restart'), case
        every_gate_open = (hold is False and reach is True and reach_ok >= 2 and now is not None
                           and stamp in open_stamps)
        if verdict == 'restart':
            assert policy == 'restart' and every_gate_open, case
            restarts += 1
        if verdict == 'would-restart':                   # report mode says only what would really happen
            assert policy != 'restart' and every_gate_open, case
        # the other direction: with every gate open, the armed policy restarts
        if policy == 'restart' and every_gate_open:
            assert verdict == 'restart', case
    assert restarts == 3                                 # one per open stamp, of 1,296


# ---------------------------------------------------------------- 7. the incident fires; nothing that healed does

def _model_run(first_lost_at, check_phase, heal_at=None, need=600, pulse=30, interval=300):
    """Seconds after the 1100 at which the model requests a restart (or None).

    The trader states LOST from its first pulse after the 1100 (every farm
    class already broken, as on 2026-12-10), with ``held`` counted from the
    1100; the watchdog reads whatever the last pulse wrote, every ``interval``
    seconds from ``check_phase``. ``heal_at``: IB answers the 1100 then, and
    the trader withdraws the statement at once."""
    watch, t = gr.NO_WATCH, check_phase
    while t < 4000:
        last_pulse = first_lost_at + ((t - first_lost_at) // pulse) * pulse if t >= first_lost_at else None
        if last_pulse is None or (heal_at is not None and t >= heal_at):
            s = Statement('ok', 'paper', BOOT, 0, max(1, int(t // pulse)), NOW + int(t), 0, 0, need)
        else:
            held = int(last_pulse)
            at = NOW + int(last_pulse)
            s = Statement('lost', 'paper', BOOT, 1, 100 + int(last_pulse // pulse), at, at - held, held, need)
        watch, verdict = gr.watchdog_step(watch, True, s, NOW + int(t), 'paper', True)
        if verdict == 'due' and gr.watchdog_gate('restart', False, True, watch.reach_ok, None, NOW + int(t)) == 'restart':
            return t
        t += interval
    return None


def test_the_incident_fires_between_ten_and_fifteen_and_a_half_minutes_at_every_phase():
    fired = [_model_run(first_lost_at=offset, check_phase=phase)
             for offset in (1, 10, 29) for phase in range(1, 300, 7)]
    assert all(time is not None for time in fired)
    assert min(fired) >= 600 and max(fired) <= 930, (min(fired), max(fired))


@pytest.mark.parametrize('healed_after', [11, 32, 94, 100, 280, 550, 599])
def test_no_spell_that_healed_fires_even_with_a_60_second_threshold(healed_after):
    """11 s: the shortest on record. 32 s: the longest with every farm class
    broken. 94 s: the longest of all on paper (100 s once in the live era).
    The rest are far beyond anything measured."""
    for need in (600, 60):
        for phase in range(1, 300, 13):
            assert _model_run(first_lost_at=5, check_phase=phase, heal_at=healed_after, need=need) is None
