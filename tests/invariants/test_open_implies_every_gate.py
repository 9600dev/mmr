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

It is stated over the whole input cube. The generator draws an opening - every
gate satisfied - and then replaces up to four inputs with ANYTHING, so that each
gate is the only reason for a refusal in a good share of the cases. A property
over a uniform cube would be nearly vacuous here too: with a dozen independent
gates almost no uniform draw opens.

``TestThePropertyHasTeeth`` is the check the older properties did not have: for
every gate, a decision that ignores that gate is shown to VIOLATE the property.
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
