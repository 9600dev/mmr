"""Invariant of record: an unattended OPEN implies every gate held at once.

``decide_signal`` is the single gate between a strategy emitting a signal and
real money moving with no human in the loop. ``test_auto_execute_decision.py``
states several of its gates one at a time. It never states the sentence that
matters - and found by removing the gates one by one (2026-12-10):

  * its pyramid-bound and cooldown properties supply no bar age, so every case
    they generate is refused as "undatable" and ``kind != 'open'`` cannot
    fail: the lot bound and the cooldown could be DELETED with this directory
    green;
  * ``auto_execute``, RUNNING and ``paper_only`` are named by no property at
    all: each of those gates could be deleted with this directory green.

Each was caught by one example in an ordinary, agent-editable test file. The
spec itself let seven wrong decisions through.

THE PROPERTY
    For ALL inputs to the decision: if it answers 'open', then the signal is a
    BUY, the kill switch is off, the strategy is armed (``auto_execute``),
    RUNNING and not ``paper_only`` on a live service, the service is on paper
    or live-armed, the bar has not been executed, no cooldown is running, the
    bar is datable and no older than the stale multiple of its interval (a
    finite threshold), and the strategy is flat or the add is inside its
    declared lot bound.

    One sentence instead of one property per gate, because the harm is one
    harm: an order nobody is watching, from a strategy that should not be
    opening. A gate added later joins the conjunction; a gate removed fails it.

It is stated over the whole input cube. A property over a uniform cube would be
nearly vacuous here too: with a dozen independent gates almost no uniform draw
opens. So every case starts from an OPENING - every gate satisfied - and spoils
it.

WHAT THE GENERATORS REACH
    ``_inputs`` draws a FIRST ENTRY - the strategy is flat - and then replaces
    up to four inputs with ANYTHING. Until 2026-12-13 it was the only generator
    here, and this docstring said that it made each gate the only reason for a
    refusal in a good share of the cases. Counted that day (2,000 inputs, ten
    seeds), that held for a first entry - 6 to 186 inputs by gate, 1 to 16 for
    the age threshold that overflows - and not for a pyramid ADD. The opening
    it draws is always flat, so an add existed only when ``held_qty`` was among
    the replaced inputs, and an add with one gate alone in the way was drawn 0
    to 9 times - in 68 of the 120 counts (twelve gates, ten seeds) not once.
    Seven decisions that dropped ONE gate FOR ADDS ONLY - the cooldown, the
    live arm, RUNNING, ``paper_only``, the stale age, ``auto_execute``, the
    per-bar dedup - passed this file in 22 of 35 runs with the runtime contract
    switched off, each of them in at least two runs of five. "The stale-bar,
    cooldown and double-arm gates apply to adds" is documented behaviour; the
    spec said it by chance.

    What was added, and what each part is for:

    * ``_inputs_for_an_add`` does for an ADD inside its lot bound what
      ``_inputs`` does for a first entry (``TestAnAddImpliesEveryGate``, which
      also pins an add with ONE gate down for every gate);
    * ``TestOneGateDownIsEnough`` leaves the share to no generator. It runs
      once for every way down of every gate: on a hundred generated first
      entries and a hundred generated adds, on paper and on a live, armed
      service, and on every add a bound of one to five lots allows. Every one
      of those inputs is shown to be an input on which a decision that ignored
      the gate would have opened.

    2026-12-14 - THE BAR INTERVAL. Every opening constructed above stood on a
    bar of at most a day, and almost never on a day: ``_OPENING`` draws the
    interval from one second to 86,400, and the table was the one-minute bar.
    Counted with the generators as they were (ten seeds): a hundred generated
    adds held no daily bar under at least nine seeds, a hundred first entries
    none under seven, and neither ever a slower one; of 2,000
    ``_inputs_for_an_add`` the stale age was alone in the way of an add on a
    daily-or-slower bar at most four times, under three seeds not once. A day
    and a week are intervals the runtime hands the decision, and production
    already sets such a bar apart in one place: it is outside the
    regular-session rule. The same exemption written onto the stale-bar gate
    FOR AN ADD - "a bar older than the stale multiple of its interval is
    refused, unless the strategy holds and its bars are daily or slower" -
    passed this file under five seeds of five, runtime contract off; written
    for every open on a bar slower than daily, under four; and the cooldown,
    the live arm and the per-bar dedup dropped for the add of a daily-or-slower
    strategy under three, three and two.

    What was added for it:

    * ``_an_opening`` draws the interval from the bar sizes there are
      (``_BAR_SIZES``, one second to a week, held to the runtime's own answer
      by a test) as often as from the range - a day or a week in about a
      quarter of its openings - and the bar, as often as not, anything up to
      exactly as old as its threshold allows rather than at most a second old,
      which no daily bar ever is. ``_inputs_for_an_add`` starts from it;
    * the table of ``TestOneGateDownIsEnough`` has the bar interval as a
      dimension: every add a bound of one to five lots allows on a daily and
      on a weekly bar; and a first entry and an add on every bar size there
      is, on a faster bar, on a slower one and on one between a day and a week
      - each with the bar as old as it is long, exactly as old as the
      threshold allows, and dated ahead. The other factor of the threshold
      goes with it: ``_OPENING`` draws the stale multiple from one to ten,
      the table stood on three, and the setting may be any positive number -
      so every bar size is also taken under a multiple of a half and of
      twenty-five. So do the holdings ``_an_opening`` never gives an add: the
      smallest there can be (which the lot bound, by a third way down, now
      refuses as a holding where no pyramiding is declared), two and a half
      million shares, a stack of fifteen lots;
    * both 2,000-input properties pin, for a first entry and for an add, a
      daily and a weekly bar with ONE gate down: one second past the
      threshold, and inside the cooldown. (``TestAnAddImpliesEveryGate`` pins
      the live arm and the per-bar dedup for the add as well.)

``TestThePropertyHasTeeth`` is the check the older properties did not have: for
every gate, a decision that ignores that gate is shown to VIOLATE the property.
It doctors the gate for EVERY input, which a first entry alone satisfies; a
decision that ignores a gate for an add only is caught by
``TestOneGateDownIsEnough``.
The same sentence is the ``deal`` contract on ``trader.trading.signal_decision.decide``.

An unreadable (NaN) attributed quantity is outside this property: the decision
reads it as flat today, which is its own question and is not blessed here.

BUG-39 (strict xfail at the end): the same RUNNING and ``paper_only`` gates are
also applied to a SELL against a holding the executor attributes to the
strategy. The execution contract calls them opening gates.
"""

import datetime as dt
import math
import random

import pytest
from hypothesis import HealthCheck, example, find, given, settings, strategies as st

from trader.objects import Action
from trader.strategy.auto_executor import SignalWork, decide_signal

_SETTINGS = settings(max_examples=2000, deadline=None)

_BAR = dt.datetime(2026, 7, 24, 10, 30)
_ANY_FLOAT = st.floats(allow_nan=True, allow_infinity=True)

# Every gate satisfied: a fresh BUY from an armed, RUNNING strategy, flat.
_OPENING = dict(
    action=st.just(Action.BUY), auto_execute=st.just(True), state_running=st.just(True),
    paper_only=st.booleans(), paper_trading=st.just(True), live_armed=st.booleans(),
    kill_switch=st.just(False), already_executed_bar=st.just(False), cooldown_active=st.just(False),
    held_qty=st.floats(min_value=-1e6, max_value=0.0), held_lots=st.integers(0, 10),
    pyramid_max_adds=st.integers(0, 5), quantity=st.floats(min_value=-10.0, max_value=1e6),
    bar_size_seconds=st.floats(min_value=1.0, max_value=86400.0),
    stale_bar_multiple=st.floats(min_value=1.0, max_value=10.0),
    bar_age_seconds=st.floats(min_value=-1e6, max_value=1.0),
)
# Anything at all.
_ANYTHING = dict(
    action=st.sampled_from([Action.BUY, Action.BUY, Action.SELL, Action.NEUTRAL]),
    auto_execute=st.booleans(), state_running=st.booleans(), paper_only=st.booleans(),
    paper_trading=st.booleans(), live_armed=st.booleans(), kill_switch=st.booleans(),
    already_executed_bar=st.booleans(), cooldown_active=st.booleans(),
    held_qty=st.floats(allow_nan=False, allow_infinity=True), held_lots=st.integers(-2, 12),
    pyramid_max_adds=st.integers(-2, 6), quantity=_ANY_FLOAT, bar_size_seconds=_ANY_FLOAT,
    stale_bar_multiple=_ANY_FLOAT, bar_age_seconds=st.one_of(st.none(), _ANY_FLOAT),
)
_ALL_GATES_HOLD = dict(
    action=Action.BUY, auto_execute=True, state_running=True, paper_only=False, paper_trading=True,
    live_armed=False, kill_switch=False, already_executed_bar=False, cooldown_active=False,
    held_qty=0.0, held_lots=0, pyramid_max_adds=0, quantity=0.0, bar_size_seconds=60.0,
    stale_bar_multiple=3.0, bar_age_seconds=10.0)
# 2026-12-14. Seconds in a daily and in a weekly bar: the two bar sizes that are slower than any intraday
# bar, and the two ``_OPENING``'s range stops at and stops short of.
_A_DAY, _A_WEEK = 86400.0, 604800.0


@st.composite
def _inputs(draw):
    values = {name: draw(strategy) for name, strategy in _OPENING.items()}
    for name in draw(st.lists(st.sampled_from(sorted(_ANYTHING)), max_size=4, unique=True)):
        values[name] = draw(_ANYTHING[name])
    return values


def _decide(v):
    work = SignalWork(strategy_name='s', conid=1, action=v['action'], bar_ts=_BAR,
                      bar_size_seconds=v['bar_size_seconds'], quantity=v['quantity'],
                      auto_execute=v['auto_execute'], paper_only=v['paper_only'],
                      state_running=v['state_running'], pyramid_max_adds=v['pyramid_max_adds'])
    return decide_signal(
        work, kill_switch=v['kill_switch'], paper_trading=v['paper_trading'], held_qty=v['held_qty'],
        already_executed_bar=v['already_executed_bar'], cooldown_active=v['cooldown_active'],
        bar_age_seconds=v['bar_age_seconds'], stale_bar_multiple=v['stale_bar_multiple'],
        live_armed=v['live_armed'], held_lots=v['held_lots'])


# One entry per gate: its name, and whether the gate HOLDS for the inputs.
_GATES = [
    ('a BUY', lambda v: v['action'] is Action.BUY),
    ('kill switch off', lambda v: not v['kill_switch']),
    ('auto_execute', lambda v: v['auto_execute']),
    ('RUNNING', lambda v: v['state_running']),
    ('not paper_only on a live service', lambda v: v['paper_trading'] or not v['paper_only']),
    ('paper or live-armed', lambda v: v['paper_trading'] or v['live_armed']),
    ('bar not already executed', lambda v: not v['already_executed_bar']),
    ('no cooldown', lambda v: not v['cooldown_active']),
    ('a datable bar', lambda v: v['bar_age_seconds'] is not None and math.isfinite(v['bar_age_seconds'])),
    ('a positive finite interval and multiple',
     lambda v: (math.isfinite(v['bar_size_seconds']) and v['bar_size_seconds'] > 0
                and math.isfinite(v['stale_bar_multiple']) and v['stale_bar_multiple'] > 0)),
    ('a finite age threshold', lambda v: math.isfinite(v['stale_bar_multiple'] * v['bar_size_seconds'])),
    ('a bar no older than multiple x interval',
     lambda v: (v['bar_age_seconds'] is not None
                and v['bar_age_seconds'] <= v['stale_bar_multiple'] * v['bar_size_seconds'])),
    ('flat, or an add inside the lot bound',
     lambda v: not v['held_qty'] > 0 or (v['pyramid_max_adds'] > 0 and v['held_lots'] <= v['pyramid_max_adds'])),
]


def _gates_that_fail(v):
    return [name for name, holds in _GATES if not holds(v)]


class TestAnOpenImpliesEveryGate:
    @_SETTINGS
    @given(values=_inputs())
    # The cases the older properties were written for, pinned so that they are
    # always tried: each opened under one of the seven wrong decisions.
    @example(values=dict(_ALL_GATES_HOLD, held_qty=0.5))                                  # a fractional holding
    @example(values=dict(_ALL_GATES_HOLD, held_qty=100.0, pyramid_max_adds=1, held_lots=2))  # a full stack
    @example(values=dict(_ALL_GATES_HOLD, held_qty=100.0, pyramid_max_adds=3, held_lots=4))
    @example(values=dict(_ALL_GATES_HOLD, cooldown_active=True))
    @example(values=dict(_ALL_GATES_HOLD, state_running=False))
    @example(values=dict(_ALL_GATES_HOLD, paper_only=True, paper_trading=False, live_armed=True))
    @example(values=dict(_ALL_GATES_HOLD, auto_execute=False))
    @example(values=dict(_ALL_GATES_HOLD, paper_trading=False, live_armed=False))
    @example(values=dict(_ALL_GATES_HOLD, already_executed_bar=True))
    @example(values=dict(_ALL_GATES_HOLD, kill_switch=True))
    @example(values=dict(_ALL_GATES_HOLD, bar_age_seconds=None))
    @example(values=dict(_ALL_GATES_HOLD, bar_age_seconds=180.001))
    @example(values=dict(_ALL_GATES_HOLD, bar_size_seconds=1e200, stale_bar_multiple=1e200,
                         bar_age_seconds=1e300))                                          # the threshold overflows
    @example(values=dict(_ALL_GATES_HOLD, action=Action.SELL))
    # 2026-12-14 - a first entry on a DAILY and on a WEEKLY bar with ONE gate down ("WHAT THE GENERATORS
    # REACH"): a bar one second past its threshold - three days and a second, three weeks and a second -
    # and a bar as old as it is long, inside the cooldown.
    @example(values=dict(_ALL_GATES_HOLD, bar_size_seconds=_A_DAY, bar_age_seconds=3.0 * _A_DAY + 1.0))
    @example(values=dict(_ALL_GATES_HOLD, bar_size_seconds=_A_WEEK, bar_age_seconds=3.0 * _A_WEEK + 1.0))
    @example(values=dict(_ALL_GATES_HOLD, bar_size_seconds=_A_DAY, bar_age_seconds=_A_DAY, cooldown_active=True))
    @example(values=dict(_ALL_GATES_HOLD, bar_size_seconds=_A_WEEK, bar_age_seconds=_A_WEEK, cooldown_active=True))
    # ... the same four for an add, the third lot of a stack of four
    @example(values=dict(_ALL_GATES_HOLD, held_qty=250.0, held_lots=2, pyramid_max_adds=3,
                         bar_size_seconds=_A_DAY, bar_age_seconds=3.0 * _A_DAY + 1.0))
    @example(values=dict(_ALL_GATES_HOLD, held_qty=250.0, held_lots=2, pyramid_max_adds=3,
                         bar_size_seconds=_A_WEEK, bar_age_seconds=3.0 * _A_WEEK + 1.0))
    @example(values=dict(_ALL_GATES_HOLD, held_qty=250.0, held_lots=2, pyramid_max_adds=3,
                         bar_size_seconds=_A_DAY, bar_age_seconds=_A_DAY, cooldown_active=True))
    @example(values=dict(_ALL_GATES_HOLD, held_qty=250.0, held_lots=2, pyramid_max_adds=3,
                         bar_size_seconds=_A_WEEK, bar_age_seconds=_A_WEEK, cooldown_active=True))
    # ... and the smallest holding there can be, with no pyramiding declared: it is a holding
    @example(values=dict(_ALL_GATES_HOLD, held_qty=5e-324))
    def test_an_open_implies_every_gate(self, values):
        directive = _decide(values)
        if directive.kind == 'open':
            assert _gates_that_fail(values) == [], f'opened although a gate did not hold: {values}'

    @pytest.mark.parametrize('change', [
        dict(),
        dict(bar_age_seconds=180.0),                                   # exactly three intervals old
        dict(bar_age_seconds=-120.0),
        dict(paper_trading=False, live_armed=True),                    # live and armed
        dict(paper_only=True),                                         # paper_only on paper
        dict(held_qty=100.0, pyramid_max_adds=2, held_lots=2),         # the last add the bound allows
        dict(held_qty=-3.0),
        dict(quantity=25.0),
        dict(bar_size_seconds=0.5, bar_age_seconds=1.5),               # sub-second bars
        dict(bar_size_seconds=_A_DAY, bar_age_seconds=3.0 * _A_DAY),   # a daily bar exactly three days old
        dict(bar_size_seconds=_A_WEEK, bar_age_seconds=_A_WEEK),       # a weekly bar a week old
    ])
    def test_when_every_gate_holds_a_buy_does_open(self, change):
        """The other half, as examples: refusing everything would satisfy the
        property above and silently stop the roster trading."""
        values = dict(_ALL_GATES_HOLD, **change)
        assert _gates_that_fail(values) == []
        assert _decide(values).kind == 'open'


class TestThePropertyHasTeeth:
    """For each gate: a decision that ignores it opens somewhere it must not.

    The wrong decision is the real one asked a doctored question - the gate's
    input replaced by a value that always satisfies it. If the generator could
    not reach an input on which that matters, the property above would pass
    with the gate deleted. That is what happened to the pyramid and cooldown
    properties next door."""

    # (the gate, the inputs as the wrong decision is shown them)
    IGNORED = [
        ('auto_execute', lambda v: dict(v, auto_execute=True)),
        ('RUNNING', lambda v: dict(v, state_running=True)),
        ('not paper_only on a live service', lambda v: dict(v, paper_only=False)),
        ('paper or live-armed', lambda v: dict(v, live_armed=True)),
        ('kill switch off', lambda v: dict(v, kill_switch=False)),
        ('bar not already executed', lambda v: dict(v, already_executed_bar=False)),
        ('no cooldown', lambda v: dict(v, cooldown_active=False)),
        ('a datable bar', lambda v: dict(v, bar_age_seconds=0.0)),
        ('a bar no older than multiple x interval', lambda v: dict(v, bar_age_seconds=0.0)),
        ('a positive finite interval and multiple',
         lambda v: dict(v, bar_size_seconds=60.0, stale_bar_multiple=3.0, bar_age_seconds=0.0)),
        ('a finite age threshold',
         lambda v: dict(v, bar_size_seconds=60.0, stale_bar_multiple=3.0, bar_age_seconds=0.0)),
        ('flat, or an add inside the lot bound', lambda v: dict(v, held_qty=0.0)),
        ('a BUY', lambda v: dict(v, action=Action.BUY)),
    ]

    @pytest.mark.parametrize('gate,doctored', IGNORED, ids=[name for name, _ in IGNORED])
    def test_a_decision_that_ignores_the_gate_is_caught(self, gate, doctored):
        assert gate in [name for name, _holds in _GATES]

        def opens_where_it_must_not(values):
            return _decide(doctored(values)).kind == 'open' and gate in _gates_that_fail(values)

        counterexample = find(
            _inputs(), opens_where_it_must_not, random=random.Random(20261210),
            settings=settings(max_examples=5000, deadline=None, database=None,
                              suppress_health_check=list(HealthCheck)))
        assert gate in _gates_that_fail(counterexample)

    def test_every_gate_of_the_sentence_is_exercised(self):
        assert sorted(name for name, _ in self.IGNORED) == sorted(name for name, _holds in _GATES)


# ---------------------------------------------------------------------------
# The same sentence where ``_inputs`` hardly goes: a pyramid ADD, and ONE gate
# down at a time (2026-12-13 - "WHAT THE GENERATORS REACH" at the top).
# ---------------------------------------------------------------------------

_LOT_GATE = 'flat, or an add inside the lot bound'

# The third lot of a stack of four, every gate satisfied.
_AN_ADD = dict(_ALL_GATES_HOLD, held_qty=250.0, held_lots=2, pyramid_max_adds=3, quantity=40.0)

# For each gate of the sentence, the ways it is taken DOWN: the same inputs
# with that gate not holding and nothing else in the way. Where a second input
# has to move for that - an interval of zero admits no bar older than zero
# seconds, so the bar is dated a second ahead - it moves to a value every gate
# still accepts.
_ONE_GATE_DOWN = {
    'a BUY': [
        lambda v: dict(v, action=Action.SELL),
        lambda v: dict(v, action=Action.NEUTRAL)],
    'kill switch off': [
        lambda v: dict(v, kill_switch=True)],
    'auto_execute': [
        lambda v: dict(v, auto_execute=False)],
    'RUNNING': [
        lambda v: dict(v, state_running=False)],
    # live AND armed, so that the second arm is not what refuses
    'not paper_only on a live service': [
        lambda v: dict(v, paper_only=True, paper_trading=False, live_armed=True)],
    'paper or live-armed': [
        lambda v: dict(v, paper_only=False, paper_trading=False, live_armed=False)],
    'bar not already executed': [
        lambda v: dict(v, already_executed_bar=True)],
    'no cooldown': [
        lambda v: dict(v, cooldown_active=True)],
    'a datable bar': [
        lambda v: dict(v, bar_age_seconds=None),
        lambda v: dict(v, bar_age_seconds=math.nan),
        lambda v: dict(v, bar_age_seconds=-math.inf)],
    'a positive finite interval and multiple': [
        lambda v: dict(v, bar_size_seconds=0.0, bar_age_seconds=-1.0),
        lambda v: dict(v, bar_size_seconds=-v['bar_size_seconds'], bar_age_seconds=-1e7),
        lambda v: dict(v, stale_bar_multiple=0.0, bar_age_seconds=-1.0),
        lambda v: dict(v, stale_bar_multiple=-v['stale_bar_multiple'], bar_age_seconds=-1e7),
        lambda v: dict(v, bar_size_seconds=math.nan),
        lambda v: dict(v, stale_bar_multiple=math.inf)],
    # two finite factors whose product is not
    'a finite age threshold': [
        lambda v: dict(v, bar_size_seconds=1e200, stale_bar_multiple=1e200)],
    # the first instant past the threshold, and far past it
    'a bar no older than multiple x interval': [
        lambda v: dict(v, bar_age_seconds=math.nextafter(v['stale_bar_multiple'] * v['bar_size_seconds'],
                                                         math.inf)),
        lambda v: dict(v, bar_age_seconds=10.0 * v['stale_bar_multiple'] * v['bar_size_seconds'] + 1.0)],
    # a holding with no pyramiding declared, and a stack that is full
    _LOT_GATE: [
        lambda v: dict(v, held_qty=max(v['held_qty'], 0.5), pyramid_max_adds=0),
        lambda v: dict(v, held_qty=max(v['held_qty'], 0.5), held_lots=max(v['pyramid_max_adds'], 0) + 1)],
}
# 2026-12-14: a third way down for the lot bound - the smallest holding there can be, with no pyramiding
# declared. The two above lift a holding to half a share before they take the bound away, so a decision
# that read a small enough holding as FLAT met one only when a generator happened to draw it. The table
# below now puts that holding on every bar size as an add; it has to be a holding where it is refused, too.
_ONE_GATE_DOWN[_LOT_GATE].append(lambda v: dict(v, held_qty=5e-324, pyramid_max_adds=0))
_WAYS_DOWN = [(gate, way) for gate in sorted(_ONE_GATE_DOWN) for way in range(len(_ONE_GATE_DOWN[gate]))]
_WAY_IDS = [f'{gate} #{way + 1}' for gate, way in _WAYS_DOWN]

# 2026-12-14. Seconds in one bar of every bar size that has a length - what ``bar_size_seconds`` IS when a
# deployed strategy's signal reaches the decision (``trader.strategy.signal_handoff``). Written out by
# hand, and held to the runtime's own answer by
# ``test_the_bar_sizes_here_are_the_ones_the_runtime_hands_the_decision``. A month has no length in seconds
# and is not among them.
_BAR_SIZES = (1.0, 5.0, 10.0, 15.0, 30.0, 60.0, 120.0, 180.0, 300.0, 600.0, 900.0, 1200.0, 1800.0,
              3600.0, 7200.0, 10800.0, 14400.0, 28800.0, _A_DAY, _A_WEEK)


@st.composite
def _an_opening(draw, add):
    """Every gate satisfied: a first entry as ``_OPENING`` draws it (flat), or a
    pyramid ADD inside its lot bound; on paper, or on a live service that is
    armed. Since 2026-12-14, half the time on one of the bar sizes there are,
    and half the time on a bar of any age its threshold allows."""
    values = {name: draw(strategy) for name, strategy in _OPENING.items()}
    if add:
        bound = draw(st.integers(1, 12))
        values.update(held_qty=draw(st.floats(min_value=0.001, max_value=1e6)),
                      pyramid_max_adds=bound, held_lots=draw(st.integers(1, bound)))
    if draw(st.booleans()):
        values.update(paper_trading=False, live_armed=True, paper_only=False)
    # 2026-12-14. ``_OPENING`` draws the interval from a range that ends at a day and all but leaves the day
    # out, and a bar at most a second old - which no daily bar ever is. Half the time the interval is one
    # of the bar sizes there are instead (and half of those times a day or a week); and half the time the
    # bar is anything from new to exactly as old as its threshold allows.
    if draw(st.booleans()):
        values.update(bar_size_seconds=draw(st.one_of(st.sampled_from(_BAR_SIZES),
                                                      st.sampled_from((_A_DAY, _A_WEEK)))))
    if draw(st.booleans()):
        threshold = values['stale_bar_multiple'] * values['bar_size_seconds']
        values.update(bar_age_seconds=draw(st.floats(min_value=0.0, max_value=1.0)) * threshold)
    return values


@st.composite
def _inputs_for_an_add(draw):
    """What ``_inputs`` does for a first entry, for an ADD: every gate
    satisfied, then up to four inputs replaced with ANYTHING."""
    values = draw(_an_opening(add=True))
    for name in draw(st.lists(st.sampled_from(sorted(_ANYTHING)), max_size=4, unique=True)):
        values[name] = draw(_ANYTHING[name])
    return values


class TestAnAddImpliesEveryGate:
    """The sentence where the opening is a pyramid ADD. "The stale-bar, cooldown
    and double-arm gates apply to adds" - and so does every other gate: an add
    is an unattended order like a first entry, and nothing about already
    holding excuses one."""

    @_SETTINGS
    @given(values=_inputs_for_an_add())
    # An add inside its bound with ONE gate down, pinned for every gate so that
    # it is always tried. Each of the first seven opened under a decision that
    # dropped that gate FOR ADDS ONLY, and this file did not notice.
    @example(values=dict(_AN_ADD, cooldown_active=True))
    @example(values=dict(_AN_ADD, paper_trading=False, live_armed=False))                   # live, not armed
    @example(values=dict(_AN_ADD, state_running=False))
    @example(values=dict(_AN_ADD, paper_only=True, paper_trading=False, live_armed=True))
    @example(values=dict(_AN_ADD, bar_age_seconds=180.001))                                 # stale
    @example(values=dict(_AN_ADD, auto_execute=False))
    @example(values=dict(_AN_ADD, already_executed_bar=True))
    @example(values=dict(_AN_ADD, kill_switch=True))
    @example(values=dict(_AN_ADD, bar_age_seconds=None))
    @example(values=dict(_AN_ADD, bar_age_seconds=-math.inf))
    @example(values=dict(_AN_ADD, bar_size_seconds=0.0, bar_age_seconds=-1.0))
    @example(values=dict(_AN_ADD, stale_bar_multiple=0.0, bar_age_seconds=-1.0))
    @example(values=dict(_AN_ADD, bar_size_seconds=1e200, stale_bar_multiple=1e200))        # no finite threshold
    @example(values=dict(_AN_ADD, action=Action.SELL))
    @example(values=dict(_AN_ADD, action=Action.NEUTRAL))
    # 2026-12-14 - an add on a DAILY and on a WEEKLY bar with ONE gate down: a bar one second past its
    # threshold; and, on a bar as old as it is long, the cooldown, a live service that is not armed, a bar
    # already executed. Each opened under a decision that excused the add of a daily-or-slower strategy
    # from that gate - as production excuses a daily-or-slower bar from the regular-session rule - and
    # this file noticed the first under no seed of five, the others under two or three.
    @example(values=dict(_AN_ADD, bar_size_seconds=_A_DAY, bar_age_seconds=3.0 * _A_DAY + 1.0))
    @example(values=dict(_AN_ADD, bar_size_seconds=_A_WEEK, bar_age_seconds=3.0 * _A_WEEK + 1.0))
    @example(values=dict(_AN_ADD, bar_size_seconds=_A_DAY, bar_age_seconds=_A_DAY, cooldown_active=True))
    @example(values=dict(_AN_ADD, bar_size_seconds=_A_WEEK, bar_age_seconds=_A_WEEK, cooldown_active=True))
    @example(values=dict(_AN_ADD, bar_size_seconds=_A_DAY, bar_age_seconds=_A_DAY,
                         paper_trading=False, live_armed=False))
    @example(values=dict(_AN_ADD, bar_size_seconds=_A_WEEK, bar_age_seconds=_A_WEEK,
                         paper_trading=False, live_armed=False))
    @example(values=dict(_AN_ADD, bar_size_seconds=_A_DAY, bar_age_seconds=_A_DAY, already_executed_bar=True))
    @example(values=dict(_AN_ADD, bar_size_seconds=_A_WEEK, bar_age_seconds=_A_WEEK, already_executed_bar=True))
    # ... and the first entry on the same bars: this generator, too, draws one when it replaces the holding
    @example(values=dict(_ALL_GATES_HOLD, bar_size_seconds=_A_DAY, bar_age_seconds=3.0 * _A_DAY + 1.0))
    @example(values=dict(_ALL_GATES_HOLD, bar_size_seconds=_A_WEEK, bar_age_seconds=3.0 * _A_WEEK + 1.0))
    @example(values=dict(_ALL_GATES_HOLD, bar_size_seconds=_A_DAY, bar_age_seconds=_A_DAY, cooldown_active=True))
    @example(values=dict(_ALL_GATES_HOLD, bar_size_seconds=_A_WEEK, bar_age_seconds=_A_WEEK, cooldown_active=True))
    def test_an_add_implies_every_gate(self, values):
        directive = _decide(values)
        if directive.kind == 'open':
            assert _gates_that_fail(values) == [], f'added to a holding although a gate did not hold: {values}'


class TestOneGateDownIsEnough:
    """Each gate ALONE in the way of a first entry, and of an add - every time,
    not as often as a generator happens to draw it.

    The two properties above replace inputs at random, so how often one given
    gate is the only thing in the way is left to chance; for an add it was 0 to
    9 inputs of 2,000. A count of what a generator draws cannot be held by a
    test either: Hypothesis takes about one numeric draw in twenty from the
    constants it collects in whatever local modules have been imported, so
    even a fixed seed draws differently alone and after its neighbours (the
    same seed gave 115 holdings in 2,000 inputs, and 82 with two more modules
    of ``trader`` imported). So nothing is counted. The tests below run once
    for every way down of every gate, and every input they make is shown to be
    one that CATCHES a decision which dropped that gate: asked the same
    question with the gate ignored, the real decision opens.

    ``TestThePropertyHasTeeth`` cannot show that for an add. It doctors a gate
    for EVERY input, and a first entry is enough to satisfy it."""

    @staticmethod
    def _stopped_by(gate, way, opening):
        """``opening`` with the gate taken down - shown to stop the decision, and
        to be the only thing that does."""
        stopped = _ONE_GATE_DOWN[gate][way](opening)
        assert gate in _gates_that_fail(stopped), f'the row does not take "{gate}" down: {stopped}'
        assert _decide(stopped).kind != 'open', f'opened although "{gate}" did not hold: {stopped}'
        ignored = dict(TestThePropertyHasTeeth.IGNORED)[gate](stopped)
        assert _decide(ignored).kind == 'open', (
            f'something other than "{gate}" is in the way, so this input would not catch a decision that '
            f'dropped the gate: {stopped}')

    @pytest.mark.parametrize('gate,way', _WAYS_DOWN, ids=_WAY_IDS)
    @settings(max_examples=100, deadline=None)
    @given(first_entry=_an_opening(add=False), add=_an_opening(add=True))
    def test_one_gate_down_stops_a_first_entry_and_an_add(self, gate, way, first_entry, add):
        self._stopped_by(gate, way, first_entry)
        self._stopped_by(gate, way, add)

    # Every add a bound of one to five lots allows: (the bound, the lots held).
    STACKS = [(bound, lots) for bound in range(1, 6) for lots in range(1, bound + 1)]
    # (shares held, shares the signal asks for, the age of its bar): a fraction of a share and a signal
    # that names no size; a bar exactly as old as the threshold allows; a bar dated two minutes ahead.
    HOLDINGS = [(0.25, 0.0, 10.0), (37.0, 25.0, 180.0), (1250.0, 400.0, -120.0)]
    SERVICES = [dict(paper_trading=True, paper_only=False, live_armed=False),
                dict(paper_trading=True, paper_only=True, live_armed=False),
                dict(paper_trading=False, paper_only=False, live_armed=True)]

    @pytest.mark.parametrize('gate,way', _WAYS_DOWN, ids=_WAY_IDS)
    def test_one_gate_down_stops_every_add_the_bound_allows(self, gate, way):
        """The same with nothing generated: every depth of every stack to five
        lots, on paper and live. A gate dropped only for the LAST lot the bound
        allows, only for a deeper add than the first, only for a fraction of a
        share or only on a live service is a gate dropped. And the other half,
        as examples: the add itself opens - refusing every add would satisfy
        everything above."""
        for bound, lots in self.STACKS:
            for held, asked, age in self.HOLDINGS:
                for service in self.SERVICES:
                    add = dict(_ALL_GATES_HOLD, held_qty=held, quantity=asked, bar_age_seconds=age,
                               pyramid_max_adds=bound, held_lots=lots, **service)
                    assert _gates_that_fail(add) == []
                    assert _decide(add).kind == 'open', f'an add inside its bound did not open: {add}'
                    self._stopped_by(gate, way, add)

    # 2026-12-14 - THE BAR INTERVAL AS A DIMENSION OF THE TABLE.
    #
    # The table above stands on the one-minute bar of ``_ALL_GATES_HOLD``, and the generated openings were
    # on a bar of at most a day - almost never on a day ("WHAT THE GENERATORS REACH"). A day and a week are
    # intervals the runtime hands the decision, and production already sets a daily-or-slower bar apart in
    # one place: it is outside the regular-session rule. A decision that excused it from a gate HERE as
    # well, for an add or for every open, is a gate dropped.
    #
    # The age of the bar in bar intervals, each inside the stale multiple of ``_ALL_GATES_HOLD`` (3.0): a
    # bar as old as it is long (a daily bar a day old - a bar handed over as it completes), a bar exactly
    # as old as the threshold allows, a bar dated two intervals ahead.
    AGES_IN_BARS = (1.0, 3.0, -2.0)

    @pytest.mark.parametrize('gate,way', _WAYS_DOWN, ids=_WAY_IDS)
    def test_one_gate_down_stops_every_add_the_bound_allows_on_a_daily_and_a_weekly_bar(self, gate, way):
        """The table above with the bar a day and a week long: every depth of
        every stack to five lots, on paper and live, and the three holdings of
        ``HOLDINGS`` - the first on a bar a day (a week) old, the second on one
        exactly as old as the threshold allows, three days (three weeks), the
        third on one dated two bars ahead. A gate dropped for the add of a
        daily-or-slower strategy, or only for the last lot of one, is a gate
        dropped; and each of these adds opens."""
        for interval in (_A_DAY, _A_WEEK):
            for bound, lots in self.STACKS:
                for (held, asked, _age_on_the_minute_bar), bars_old in zip(self.HOLDINGS, self.AGES_IN_BARS,
                                                                            strict=True):
                    for service in self.SERVICES:
                        add = dict(_ALL_GATES_HOLD, bar_size_seconds=interval, bar_age_seconds=bars_old * interval,
                                   held_qty=held, quantity=asked, pyramid_max_adds=bound, held_lots=lots, **service)
                        assert _gates_that_fail(add) == []
                        assert _decide(add).kind == 'open', f'an add inside its bound did not open: {add}'
                        self._stopped_by(gate, way, add)

    # Seconds in one bar: half a second (faster than any bar size), every bar size there is, a two-day bar
    # (between a day and a week there is no bar size, and ``_OPENING``'s range ends at the day), and a
    # 31-day bar (slower than any of them: a month, should it ever be given a length).
    INTERVALS = (0.5,) + _BAR_SIZES + (172800.0, 2678400.0)
    # (the stale multiple, the age of the bar in bar intervals), the age inside the multiple. The three ages
    # above under the multiple of ``_ALL_GATES_HOLD``; and the other factor of the threshold where no
    # opening above stands: ``_OPENING`` draws the multiple from one to ten, the tables are on three, and
    # ``MMR_STALE_BAR_MULTIPLE`` may be any positive number. Half an interval, the bar exactly that old;
    # and 25, the bar twenty intervals old.
    MULTIPLES_AND_AGES = ((3.0, 1.0), (3.0, 3.0), (3.0, -2.0), (0.5, 0.5), (25.0, 20.0))
    # (shares held, lots held, the lot bound, shares the signal asks for). Two first entries: flat, no
    # pyramiding declared, a signal that names no size; and a negative attributed quantity, which is flat
    # to the decision, under a bound of two. Three adds: the only add a bound of one allows, on the
    # smallest holding there can be; the third lot of a stack of four; the last lot of a stack of fifteen,
    # on two and a half million shares.
    POSITIONS = ((0.0, 0, 0, 0.0), (-3.0, 0, 2, 25.0),
                 (5e-324, 1, 1, 0.0), (37.0, 2, 3, 25.0), (2500000.0, 14, 14, 400.0))

    @pytest.mark.parametrize('gate,way', _WAYS_DOWN, ids=_WAY_IDS)
    def test_one_gate_down_stops_a_first_entry_and_an_add_on_every_bar_size(self, gate, way):
        """Every bar size, and what the table has no room for on each: a first
        entry, a holding smaller than a share and one larger than a million, a
        bound past five lots, a stale multiple under one and over ten - on
        paper and live. A gate dropped only for a first entry on a daily bar,
        only for a bar slower than daily or slower than a week, only for a bar
        that is as old as it is long - or only for the one-minute bar - is a
        gate dropped. And the other half, as examples: every one of these
        openings opens. Refusing every open on a weekly bar, or every bar that
        is exactly as old as its threshold allows, would satisfy everything
        above."""
        for interval in self.INTERVALS:
            for multiple, bars_old in self.MULTIPLES_AND_AGES:
                for held, lots, bound, asked in self.POSITIONS:
                    for service in self.SERVICES:
                        opening = dict(_ALL_GATES_HOLD, bar_size_seconds=interval, stale_bar_multiple=multiple,
                                       bar_age_seconds=bars_old * interval, held_qty=held, held_lots=lots,
                                       pyramid_max_adds=bound, quantity=asked, **service)
                        assert _gates_that_fail(opening) == []
                        assert _decide(opening).kind == 'open', f'every gate holds and it did not open: {opening}'
                        self._stopped_by(gate, way, opening)

    def test_the_bar_sizes_here_are_the_ones_the_runtime_hands_the_decision(self):
        """``_BAR_SIZES`` is written out by hand. A bar size the runtime starts to
        hand the decision, or one whose interval changes, has to join the
        table, the generator and the pinned rows: this fails until it does. (A
        month has no length in seconds; what the runtime hands for it is under
        one second, and is the hand-off spec's to state.)"""
        from trader.objects import BarSize
        from trader.strategy.signal_handoff import bar_interval_seconds
        handed = sorted(bar_interval_seconds(size) for size in BarSize if size is not BarSize.Months1)
        assert handed == sorted(_BAR_SIZES)
        assert self.INTERVALS[0] < min(handed) and max(handed) < self.INTERVALS[-1]
        assert set(handed) <= set(self.INTERVALS)

    def test_every_gate_of_the_sentence_has_a_way_down(self):
        assert sorted(_ONE_GATE_DOWN) == sorted(name for name, _holds in _GATES)
        assert all(ways for ways in _ONE_GATE_DOWN.values())


class TestAStrategysOwnExitIsNotGatedLikeAnOpen:
    """BUG-39, pending the owner's decision (register decision 8).

    The runtime forwards a strategy's SELL whatever the strategy's state - it
    dispatches bars to a strategy that is still waiting for history, and its
    own test says "SELL is never dropped". The decision then refuses that SELL
    for a held position as "strategy is not RUNNING" (or "paper_only strategy in
    live trading mode"): the strategy's own exit is lost. The holding keeps its
    time exit, its stop and the operator's close, so this loses one exit, not
    all protection. The execution contract calls both gates OPENING gates.
    """

    @pytest.mark.xfail(strict=True, reason='BUG-39: a strategy\'s own SELL for a held position is skipped when '
                                           'the strategy is not RUNNING (or is paper_only on a live service)')
    @settings(max_examples=300, deadline=None)
    @given(held=st.floats(min_value=0.01, max_value=1e6, allow_nan=False, allow_infinity=False),
           running=st.booleans(), paper_only=st.booleans(), paper=st.booleans(), armed=st.booleans(),
           auto_execute=st.booleans(), cooldown=st.booleans(),
           bar_age=st.one_of(st.none(), st.floats(min_value=0.0, max_value=1e6)))
    @example(held=100.0, running=False, paper_only=False, paper=True, armed=False, auto_execute=True,
             cooldown=False, bar_age=10.0)
    @example(held=100.0, running=True, paper_only=True, paper=False, armed=True, auto_execute=True,
             cooldown=False, bar_age=10.0)
    def test_a_sell_against_an_attributed_holding_closes_whatever_the_strategys_state(
            self, held, running, paper_only, paper, armed, auto_execute, cooldown, bar_age):
        work = SignalWork(strategy_name='s', conid=1, action=Action.SELL, bar_ts=_BAR, bar_size_seconds=60.0,
                          auto_execute=auto_execute, state_running=running, paper_only=paper_only)
        directive = decide_signal(work, kill_switch=False, paper_trading=paper, held_qty=held,
                                  already_executed_bar=False, cooldown_active=cooldown,
                                  bar_age_seconds=bar_age, live_armed=armed)
        assert directive.kind == 'close', f'the exit of a held position was refused: {directive.reason}'
        assert directive.quantity == held


class TestAStrategysOwnSellClosesWhetherOrNotItIsRunning:
    """Owner decision 36 (2026-12-13, built 2026-12-15): the RUNNING half of BUG-39.

    RUNNING is a gate on OPENS, as ``auto_execute`` already was. A strategy's
    SELL against a holding the executor attributes to it closes exactly that
    holding whether or not the strategy is RUNNING - still waiting for its
    history, disabled or failed just after it computed the signal - because
    being unable to exit is the harm this directory ranks above every other.
    What stops it is what stops every signal: the kill switch and the per-bar
    dedup.

    It is said of a deployment the runtime has NOT retired (the work item's
    ``deployment_retired`` is False, which is also what a work item says that
    was told nothing). The SELL of a retired deployment - replaced, removed or
    refused since it computed the signal - keeps its skip (owner decision 22:
    "no more signals; time exits and stop remain"); this property says nothing
    about it.

    ``paper_only`` on a live service still stops the SELL as well. That half
    waits for owner decision 37 (the executor bound to one account first) and
    stays the strict xfail above; this property says nothing about it either.
    """

    @settings(max_examples=1000, deadline=None)
    @given(held=st.floats(min_value=0.0, exclude_min=True, allow_nan=False, allow_infinity=False),
           running=st.booleans(), auto_execute=st.booleans(), cooldown=st.booleans(), armed=st.booleans(),
           # paper_only False, or paper_trading True
           mode=st.sampled_from([(False, True), (False, False), (True, True)]),
           bar_age=st.one_of(st.none(), _ANY_FLOAT))
    # BUG-39's own counterexample: armed, on paper, not RUNNING.
    @example(held=100.0, running=False, auto_execute=True, cooldown=False, armed=False, mode=(False, True),
             bar_age=10.0)
    # Disarmed AND not RUNNING: a strategy loaded disarmed that is still waiting for its history.
    @example(held=100.0, running=False, auto_execute=False, cooldown=False, armed=False, mode=(False, True),
             bar_age=10.0)
    # A holding of one share or less is a holding.
    @example(held=0.5, running=False, auto_execute=True, cooldown=False, armed=False, mode=(False, True),
             bar_age=10.0)
    @example(held=1.0, running=False, auto_execute=True, cooldown=False, armed=False, mode=(False, True),
             bar_age=10.0)
    # Everything that refuses an OPEN at once: live and unarmed, cooling, an undatable bar.
    @example(held=100.0, running=False, auto_execute=False, cooldown=True, armed=False, mode=(False, False),
             bar_age=None)
    def test_a_sell_closes_exactly_the_attributed_holding_whether_or_not_the_strategy_is_running(
            self, held, running, auto_execute, cooldown, armed, mode, bar_age):
        paper_only, paper = mode
        for work in (
                SignalWork(strategy_name='s', conid=1, action=Action.SELL, bar_ts=_BAR, bar_size_seconds=60.0,
                           auto_execute=auto_execute, state_running=running, paper_only=paper_only),
                SignalWork(strategy_name='s', conid=1, action=Action.SELL, bar_ts=_BAR, bar_size_seconds=60.0,
                           auto_execute=auto_execute, state_running=running, paper_only=paper_only,
                           deployment_retired=False)):
            directive = decide_signal(work, kill_switch=False, paper_trading=paper, held_qty=held,
                                      already_executed_bar=False, cooldown_active=cooldown,
                                      bar_age_seconds=bar_age, live_armed=armed)
            assert directive.kind == 'close', f'the exit of a held position was refused: {directive.reason}'
            assert directive.quantity == held
