"""A strategy that is DISARMED for being named like the operator still exits what it holds.

BUG-254: an ``auto_execute`` strategy named ``global``, ``proposal``,
``manual`` or ``operator`` is no longer armed - the loader strips
``auto_execute`` (tests/test_reserved_strategy_name.py). That takes its
OPENINGS, and is meant to. No such strategy is armed in the shipped template;
this file is about one that was: armed and holding when the service that
carries the repair starts.

What the repair must not take is stated here, by measurement, in the manner of
tests/test_runtime_gauntlet_switch_exits.py. A holding of 7 BHP is opened by a
strategy with such a name while no name is reserved - the service as it was.
Then the service restarts (or reloads the entry) and one exit is driven
through the real ``StrategyRuntime`` and the real ``AutoExecutor``. The same
history is run twice in each test, on two stacks: with no name reserved
throughout, where the strategy stays armed - the tree before the repair - and
with the names reserved from the restart on, where it is DISARMED. Every call
that reaches the broker stand-in is recorded in order (propose, approve,
protective order, cancel) and the two records must be equal, call for call:
the strategy's own SELL, alone and beside its working stop; a time exit; the
operator's close through the executor; a close clamped to a smaller broker
position; the stop placed for a holding without one; the stop that is left
working; the SELL after an edit of the entry in the running service. The
armed run is the oracle, so a test here does not say what an exit looks like,
only that disarming changed nothing about it.

Then the other half (R7): in the process in which the holding is exited, the
strategy's BUY for an instrument it does not hold reaches the broker when it
is armed and does not when it is disarmed.
"""
import dataclasses
from typing import Callable, Optional

import pytest

import trader.strategy.strategy_runtime as strategy_runtime
from test_intent_support import inline_worker
from test_runtime_authority_machine import _armed_and_running, _environment  # noqa: F401  (autouse fixture)
from test_runtime_conid_exits import _opened_by_the_executor
from test_runtime_gauntlet_switch_exits import (  # noqa: F401  (build: the fixture)
    FLAT, HELD, History, _minutes, _recorded, _service_pass, _signal, build)
from trader.objects import Action

NAMES = ['global', 'proposal', 'manual', 'operator']
_AS_SHIPPED = strategy_runtime.OPERATOR_OWNER_NAMES


@dataclasses.dataclass(frozen=True)
class Exit:
    """One way a holding of 7 BHP leaves, or keeps its protection."""
    name: str
    drive: Callable                                      # (stack, strategy name) -> a note
    kinds: tuple                                         # the calls that reach the broker, by kind, in order
    sold: Optional[float] = 7.0                          # what the SELL is for; None: nothing is sold
    stop_before: str = '0'                               # MMR_PROTECTIVE_STOP_PCT while the holding is opened ...
    stop_after: str = ''                                 # ... and in the repaired service ('' = unchanged)
    rule: dict = dataclasses.field(default_factory=dict)       # the exit rule the BUY carried
    restart: bool = True                                 # a new service process; False: the entry is reloaded
    broker_holds: Optional[float] = None                 # the broker's own position, when it is not the 7 bought


def _sells(stack, name):
    return _signal(stack, HELD, Action.SELL)


def _manages_then_sells(stack, name):
    _service_pass(stack)
    note = _signal(stack, HELD, Action.SELL)
    _service_pass(stack)
    return note


def _operator_closes(stack, name):
    report = inline_worker(stack.executor).operator_close(name, HELD, 'asked for by the operator')
    stack.run_executor()
    return report['status']


def _entry_is_edited_then_sells(stack, name):
    stack.entries[name] = stack.entry(name, threshold=6)
    stack.apply()
    _service_pass(stack)
    return _signal(stack, HELD, Action.SELL)


EXITS = [
    Exit('the strategy sells', _sells, ('propose', 'approve')),
    Exit('the strategy sells beside its working stop', _manages_then_sells, ('cancel', 'propose', 'approve'),
         stop_before='8'),
    Exit('the hold runs out (max_hold_bars)', lambda stack, name: _minutes(stack, 7), ('propose', 'approve'),
         rule=dict(max_hold_bars=3)),
    Exit('the hold runs out beside a working stop', lambda stack, name: _minutes(stack, 7),
         ('cancel', 'propose', 'approve'), stop_before='8', rule=dict(max_hold_bars=3)),
    Exit('the operator closes it through the executor', _operator_closes, ('cancel', 'propose', 'approve'),
         stop_before='8'),
    Exit('the broker holds less than was bought', _sells, ('propose', 'approve'), sold=4.0, broker_holds=4.0),
    Exit('a holding without a stop is given one', lambda stack, name: _service_pass(stack), ('protective',),
         sold=None, stop_after='8'),
    Exit('a working stop is left working', lambda stack, name: _minutes(stack, 3), (), sold=None, stop_before='8'),
    Exit('the entry is edited in the running service, then the strategy sells', _entry_is_edited_then_sells,
         ('cancel', 'propose', 'approve'), stop_before='8', restart=False),
]


def _history(build, monkeypatch, label, name, repaired, exit_):
    """A holding opened by the service as it was; then the service that
    reserves the names (``repaired``) or one that still does not; then the exit."""
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', exit_.stop_before)
    monkeypatch.setattr(strategy_runtime, 'OPERATOR_OWNER_NAMES', frozenset())      # before the repair
    stack = build(label)
    stack.modules[name] = stack.modules['alpha']         # the same source, deployed under the name
    calls = _recorded(stack)
    _armed_and_running(stack, name)
    _opened_by_the_executor(stack, name=name, quantity=7, **exit_.rule)
    if exit_.broker_holds is not None:
        stack.sdk.broker[HELD] = exit_.broker_holds
    del calls[:]                                         # what counts starts with the next service

    if repaired:
        monkeypatch.setattr(strategy_runtime, 'OPERATOR_OWNER_NAMES', _AS_SHIPPED)
    if exit_.stop_after:
        monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', exit_.stop_after)
    if exit_.restart:
        stack.start()                                    # a new process: the entry is loaded again
        _service_pass(stack)
    note = exit_.drive(stack, name)

    strategy = stack.runtime.get_strategy(name)
    position = stack.executor.state.open_position(name, HELD)
    return History(
        calls=list(calls), note=note, broker=dict(stack.sdk.broker),
        stops=sorted([stop['quantity'], stop['aux_price'], stop['order_ref'], stop['con_id']]
                     for stop in stack.sdk.active_stops.values()),
        attributed=None if position is None else position['quantity'],
        state=strategy.state, armed=bool(strategy.ctx.auto_execute),
        may_open=stack.authorized(name, strategy.ctx.deployment_generation))


def _both(build, monkeypatch, name, exit_):
    armed = _history(build, monkeypatch, 'armed', name, False, exit_)
    disarmed = _history(build, monkeypatch, 'disarmed', name, True, exit_)
    assert armed.armed is True and armed.may_open is True, 'the oracle: before the repair the strategy is armed'
    assert disarmed.armed is False and disarmed.may_open is False, f'a strategy named {name!r} was armed'
    return armed, disarmed


def _check(armed, disarmed, exit_, name):
    assert disarmed.at_the_broker == armed.at_the_broker
    # ... and what both did is the exit, not nothing twice.
    assert tuple(call[0] for call in disarmed.calls) == exit_.kinds
    if exit_.sold is None:
        assert disarmed.orders() == [] and disarmed.attributed == 7.0 and disarmed.broker == {HELD: 7.0}
        assert disarmed.stops == [[7.0, 92.0, name, HELD]], 'the stop carries the strategy\'s name, as before'
    else:
        assert disarmed.orders() == [('SELL', 'BHP', exit_.sold, 'STK')]
        assert disarmed.broker == {HELD: 0.0} and disarmed.stops == []


class TestEveryExitReachesTheBrokerAsItDidWhileTheStrategyWasArmed:
    @pytest.mark.parametrize('exit_', EXITS, ids=lambda exit_: exit_.name)
    def test_call_for_call_for_a_strategy_named_global(self, build, monkeypatch, exit_):
        """`global` is the name the shipped template uses (for a strategy that
        does not auto-execute): every exit is run for it."""
        armed, disarmed = _both(build, monkeypatch, 'global', exit_)
        _check(armed, disarmed, exit_, 'global')

    @pytest.mark.parametrize('name', NAMES[1:])
    @pytest.mark.parametrize('exit_', [EXITS[0], EXITS[1], EXITS[4]], ids=lambda exit_: exit_.name)
    def test_call_for_call_for_the_other_names(self, build, monkeypatch, exit_, name):
        """The strategy's own SELL, its SELL beside a working stop, and the
        operator's close through the executor."""
        armed, disarmed = _both(build, monkeypatch, name, exit_)
        _check(armed, disarmed, exit_, name)


class TestTheOpeningIsRefusedAndTheExitGoesOutInOneProcess:
    """R7: the state that newly refuses an opening does not refuse an exit."""

    @pytest.mark.parametrize('name', NAMES)
    def test_a_buy_for_a_flat_instrument_and_the_sell_of_the_holding(self, build, monkeypatch, name):
        def buy_then_sell(stack, name):
            return _signal(stack, FLAT, Action.BUY, 5), _signal(stack, HELD, Action.SELL)
        exit_ = Exit('a BUY, then the SELL', buy_then_sell, (), stop_before='8')
        armed, disarmed = _both(build, monkeypatch, name, exit_)

        assert armed.note == disarmed.note == ('delivered', 'delivered'), 'both signals reached the executor'
        assert armed.orders() == [('BUY', 'WDS', 5, 'STK'), ('SELL', 'BHP', 7.0, 'STK')]
        assert armed.broker == {FLAT: 5, HELD: 0.0}

        assert disarmed.orders() == [('SELL', 'BHP', 7.0, 'STK')], 'the BUY was refused and the SELL was not'
        assert disarmed.broker == {HELD: 0.0} and disarmed.stops == [] and disarmed.attributed is None
        # The exit itself is the armed strategy's: the same stop cancelled, then the same SELL.
        assert tuple(call[0] for call in disarmed.calls) == ('cancel', 'propose', 'approve')
        assert disarmed.calls[:2] == [call for call in armed.calls
                                      if call[0] == 'cancel' or call[:2] == ('propose', 'SELL')]
