"""A strategy DISARMED by a gauntlet switch that is not exactly ``1`` still exits what it holds.

Owner decision 15 (part 13c, 2026-12-13): "a misspelt gauntlet switch counts
as ON". With ``MMR_GAUNTLET_ENFORCE=true`` - or ``1`` with a space, ``false``,
a lone space - an ``auto_execute`` strategy whose source holds no PASS used to
be ARMED, exactly as with the switch unset. It is now loaded DISARMED, as under
``1``. That takes its OPENINGS, and is meant to.

What it must not take is stated here, by measurement. A holding is opened
while nothing is set. Then the switch takes its value, the service restarts
(or reloads the entry), and one exit is driven through the real
``StrategyRuntime`` and the real ``AutoExecutor``. The same history is run
twice in each test, on two stacks: with the switch UNSET, where the strategy
is armed - which is what the tree before the decision did for every value
that was not ``1`` - and under the spelling, where it is DISARMED. Every call
that reaches the broker stand-in is recorded in order (propose, approve,
protective order, cancel) and the two records must be equal, call for call:
the strategy's own SELL, both time exits, the operator's close through the
executor, the stop that is placed for a holding without one, the stop that is
left working, a close clamped to a smaller broker position, a future. The
unset run is the oracle, so a test here does not say what an exit looks like,
only that disarming changed nothing about it.

Then the other half: in the same process in which the holding is exited, the
strategy's BUY for an instrument it does not hold reaches the broker when it
is armed and does not when it is disarmed.

One state is stated apart because it is NOT the same as with the switch unset,
and is what ON has always done under ``1``: an ``enable`` that the gate
refuses (the strategy is armed in this process and the source on disk has no
PASS) answers ERROR and leaves the strategy in the state it was in. If that
state was DISABLED the strategy stays disabled, so its code computes no bar
and no SELL of its own - as for any disabled strategy. Its time exit and the
operator's close do not depend on it running, and go out. A strategy that the
service has loaded DISARMED is enabled without the gate being asked.
"""
import dataclasses
import datetime as dt
from types import SimpleNamespace
from typing import Callable, Optional

import pandas as pd
import pytest

import test_runtime_authority_machine as machine
from test_intent_support import inline_worker
from test_runtime_authority_machine import (  # noqa: F401  (_environment: the stack's autouse fixture)
    BASE, Stack, _EXECUTOR_NOW, _armed_and_running, _environment)
from test_runtime_conid_exits import _opened_by_the_executor
from trader.data.backtest_store import compute_strategy_hash
from trader.data.gauntlet_store import GauntletRecord, GauntletStore
from trader.objects import Action
from trader.strategy.execution_queue import ManagementWork
from trader.trading.strategy import StrategyState

HELD, FLAT = 2222, 1111                                  # BHP is held; WDS is not
STOP = [[7.0, 92.0, 'alpha', HELD]]                      # the disaster stop of 7 bought at 100: 8% below

# Not the exact string '1', and enforcing all the same. The first two are run
# through every exit; the last two - the ones a reader would bet are off -
# through the plain close and a time exit.
SPELLINGS = ['true', ' 1']
ALSO = ['false', ' ']


@pytest.fixture
def build(tmp_path):
    """``build(label)``: one more strategy service - files, database, broker."""
    built = []

    def make(label):
        stack = Stack(tmp_path / label)
        built.append(stack)
        return stack

    yield make
    for stack in built:
        stack.close()


def _recorded(stack):
    """Every call that reaches the broker stand-in from now on, in order."""
    sdk, calls = stack.sdk, []

    def wrap(name, describe):
        original = getattr(sdk, name)

        def wrapped(*args, **kwargs):
            calls.append(describe(*args, **kwargs))
            return original(*args, **kwargs)
        setattr(sdk, name, wrapped)

    wrap('propose', lambda **k: (
        'propose', k['action'], k['symbol'], k.get('quantity'), k.get('amount'), k.get('sec_type'), k.get('exchange'),
        k.get('currency'), k['metadata'].get('strategy'), k['metadata'].get('conid'), k['metadata'].get('close_reason'),
        k['metadata'].get('bar_ts'), k.get('reasoning')))
    wrap('approve', lambda pid, **k: ('approve', pid, tuple(sorted(k.items()))))
    wrap('place_protective_order', lambda **k: ('protective',) + tuple(
        (key, value) for key, value in sorted(k.items()) if key != 'client_intent_id'))    # the id is random
    wrap('cancel', lambda order_id: ('cancel', order_id))
    return calls


def _service_pass(stack):
    """What the running service does between two bars: a management pass and a reconcile pass."""
    _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
    stack.process(ManagementWork())
    stack.runtime._refresh_management_contexts()
    stack.runtime._reconcile_sync()


def _minutes(stack, count, conid=HELD):
    """``count`` more minutes of trading in ``conid``, the service running."""
    for _ in range(count):
        stack.bar(conid)
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
        stack.run_executor()
        _service_pass(stack)


def _signal(stack, conid, action, quantity=None):
    """The strategy's own code answers the next bar of ``conid`` with a signal -
    if the runtime hands a bar to it at all."""
    for worker in machine.ChildProcess.started:
        worker.inbox.clear()
    stack.bar(conid)
    stack.bar(conid)
    waiting = [item for item in stack.in_flight() if item.conid == conid]
    if not waiting:
        stack.run_executor()
        return 'no bar reached the strategy'
    stack.deliver(waiting[-1], action, quantity)
    return 'delivered'


def _operator_closes(stack):
    report = inline_worker(stack.executor).operator_close('alpha', HELD, 'asked for by the operator')
    stack.run_executor()
    return report['status']


@dataclasses.dataclass(frozen=True)
class Exit:
    """One way a holding of 7 BHP leaves, or keeps its protection."""
    name: str
    drive: Callable                                      # (stack) -> a note; run once the switch is in force
    kinds: tuple                                         # the calls that reach the broker, by kind, in order
    sold: Optional[float] = 7.0                          # what the SELL is for; None: nothing is sold
    stop_before: str = '0'                               # MMR_PROTECTIVE_STOP_PCT while the holding is opened ...
    stop_after: str = ''                                 # ... and once the switch is in force ('' = unchanged)
    rule: dict = dataclasses.field(default_factory=dict)       # the exit rule the BUY carried
    restart: bool = True                                 # a new service process under the switch
    broker_holds: Optional[float] = None                 # the broker's own position, when it is not the 7 bought
    disabled_first: bool = False                         # the operator disabled the strategy before the switch
    sec_type: str = 'STK'
    entry: dict = dataclasses.field(default_factory=dict)      # what the entry of strategy_runtime.yaml adds


def _reload_then_sell(stack):
    stack.entries['alpha'] = stack.entry('alpha', threshold=6)
    stack.apply()
    _service_pass(stack)
    return _signal(stack, HELD, Action.SELL)


def _enable_then_sell(stack):
    assert stack.runtime.enable_strategy('alpha') == StrategyState.RUNNING
    return _signal(stack, HELD, Action.SELL)


def _manage_then_sell(stack):
    _service_pass(stack)
    note = _signal(stack, HELD, Action.SELL)
    _service_pass(stack)
    return note


EXITS = [
    Exit('the strategy sells', lambda stack: _signal(stack, HELD, Action.SELL), ('propose', 'approve')),
    Exit('the strategy sells beside its working stop', _manage_then_sell, ('cancel', 'propose', 'approve'),
         stop_before='8'),
    Exit('the hold runs out (max_hold_bars)', lambda stack: _minutes(stack, 7), ('propose', 'approve'),
         rule=dict(max_hold_bars=3)),
    # 00:39 UTC is 20:39 on the New York clock, the session clock of a strategy that declares none.
    Exit('the session ends (close_by_time)', lambda stack: _minutes(stack, 9), ('propose', 'approve'),
         rule=dict(close_by_time=dt.time(20, 44))),
    Exit('the hold runs out beside a working stop', lambda stack: _minutes(stack, 7),
         ('cancel', 'propose', 'approve'), stop_before='8', rule=dict(max_hold_bars=3)),
    Exit('the operator closes it through the executor', _operator_closes, ('cancel', 'propose', 'approve'),
         stop_before='8'),
    Exit('a holding without a stop is given one', lambda stack: _service_pass(stack), ('protective',), sold=None,
         stop_after='8'),
    Exit('a working stop is left working', lambda stack: _minutes(stack, 3), (), sold=None, stop_before='8'),
    Exit('the broker holds less than was bought', lambda stack: _signal(stack, HELD, Action.SELL),
         ('propose', 'approve'), sold=4.0, broker_holds=4.0),
    Exit('the entry is edited in the running service, then the strategy sells', _reload_then_sell,
         ('cancel', 'propose', 'approve'), stop_before='8', restart=False),
    Exit('the holding is a future', lambda stack: _signal(stack, HELD, Action.SELL), ('propose', 'approve'),
         sec_type='FUT'),
    Exit('disabled, restarted, enabled, then the strategy sells', _enable_then_sell, ('propose', 'approve'),
         disabled_first=True),
]


@dataclasses.dataclass(frozen=True)
class History:
    calls: list
    note: object
    broker: dict
    stops: list
    attributed: Optional[float]
    state: StrategyState
    armed: bool
    may_open: bool

    @property
    def at_the_broker(self):
        return self.calls, self.note, self.broker, self.stops, self.attributed

    def orders(self):
        return [(call[1], call[2], call[3], call[5]) for call in self.calls if call[0] == 'propose']


def _history(build, monkeypatch, label, switch, exit_, drive=None):
    """A holding opened while nothing is set; then the switch; then the exit."""
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', exit_.stop_before)
    if exit_.sec_type != 'STK':
        as_stock = machine.BrokerSDK.resolve
        monkeypatch.setattr(machine.BrokerSDK, 'resolve', lambda self, symbol, **kwargs: [
            SimpleNamespace(**{**vars(row), 'secType': exit_.sec_type}) for row in as_stock(self, symbol, **kwargs)])
    stack = build(label)
    calls = _recorded(stack)
    if exit_.entry:
        stack.entries['alpha'] = stack.entry('alpha', **exit_.entry)
        stack.apply()
        assert stack.runtime.enable_strategy('alpha') == StrategyState.RUNNING
    else:
        _armed_and_running(stack)
    _opened_by_the_executor(stack, quantity=7, **exit_.rule)
    if exit_.broker_holds is not None:
        stack.sdk.broker[HELD] = exit_.broker_holds
    if exit_.disabled_first:
        assert stack.runtime.disable_strategy('alpha') == StrategyState.DISABLED
    del calls[:]                                         # what counts starts when the switch takes its value

    if switch is not None:
        monkeypatch.setenv('MMR_GAUNTLET_ENFORCE', switch)
    if exit_.stop_after:
        monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', exit_.stop_after)
    if exit_.restart:
        stack.start()                                    # a new process: the entry is loaded under the switch
        _service_pass(stack)
    note = (drive or exit_.drive)(stack)

    strategy = stack.runtime.get_strategy('alpha')
    position = stack.executor.state.open_position('alpha', HELD)
    return History(
        calls=list(calls), note=note, broker=dict(stack.sdk.broker),
        stops=sorted([stop['quantity'], stop['aux_price'], stop['order_ref'], stop['con_id']]
                     for stop in stack.sdk.active_stops.values()),
        attributed=None if position is None else position['quantity'],
        state=strategy.state, armed=bool(strategy.ctx.auto_execute),
        may_open=stack.authorized('alpha', strategy.ctx.deployment_generation))


def _both(build, monkeypatch, switch, exit_, drive=None):
    armed = _history(build, monkeypatch, 'armed', None, exit_, drive)
    disarmed = _history(build, monkeypatch, 'disarmed', switch, exit_, drive)
    assert armed.armed is True, 'the oracle: with the switch unset the strategy is armed'
    assert disarmed.armed is False and disarmed.may_open is False, f'{switch!r} did not disarm the strategy'
    return armed, disarmed


def _check(armed, disarmed, exit_):
    assert disarmed.at_the_broker == armed.at_the_broker
    # ... and what both did is the exit, not nothing twice.
    assert tuple(call[0] for call in disarmed.calls) == exit_.kinds
    if exit_.sold is None:
        assert disarmed.orders() == [] and disarmed.stops == STOP and disarmed.attributed == 7.0
        assert disarmed.broker == {HELD: 7.0}
    else:
        assert disarmed.orders() == [('SELL', 'BHP', exit_.sold, exit_.sec_type)]
        assert disarmed.broker == {HELD: 0.0} and disarmed.stops == []


class TestEveryExitReachesTheBrokerAsItDoesForAnArmedStrategy:
    @pytest.mark.parametrize('switch', SPELLINGS, ids=repr)
    @pytest.mark.parametrize('exit_', EXITS, ids=lambda exit_: exit_.name)
    def test_call_for_call(self, build, monkeypatch, exit_, switch):
        armed, disarmed = _both(build, monkeypatch, switch, exit_)
        _check(armed, disarmed, exit_)

    @pytest.mark.parametrize('switch', ALSO, ids=repr)
    @pytest.mark.parametrize('exit_', [EXITS[0], EXITS[2]], ids=lambda exit_: exit_.name)
    def test_call_for_call_under_the_spellings_that_read_like_off(self, build, monkeypatch, exit_, switch):
        armed, disarmed = _both(build, monkeypatch, switch, exit_)
        _check(armed, disarmed, exit_)

    @pytest.mark.parametrize('exit_', [EXITS[0], EXITS[1], EXITS[2], EXITS[5]], ids=lambda exit_: exit_.name)
    def test_control_under_the_exact_string_one_it_always_did(self, build, monkeypatch, exit_):
        """The statement is not new for '1': this is the behaviour the other
        values were given."""
        armed, disarmed = _both(build, monkeypatch, '1', exit_)
        _check(armed, disarmed, exit_)


class TestTheOpeningIsRefusedAndTheExitGoesOutInOneProcess:
    """R7: the state that newly refuses an opening does not refuse an exit."""

    @staticmethod
    def _buy_then_sell(stack):
        return _signal(stack, FLAT, Action.BUY, 5), _signal(stack, HELD, Action.SELL)

    @pytest.mark.parametrize('switch', SPELLINGS + ALSO, ids=repr)
    def test_a_buy_for_a_flat_instrument_and_the_sell_of_the_holding(self, build, monkeypatch, switch):
        exit_ = Exit('a BUY, then the SELL', self._buy_then_sell, (), stop_before='8')
        armed, disarmed = _both(build, monkeypatch, switch, exit_)

        assert armed.note == disarmed.note == ('delivered', 'delivered'), 'both signals reached the executor'
        assert armed.orders() == [('BUY', 'WDS', 5, 'STK'), ('SELL', 'BHP', 7.0, 'STK')]
        assert armed.broker == {FLAT: 5, HELD: 0.0}

        assert disarmed.orders() == [('SELL', 'BHP', 7.0, 'STK')], 'the BUY was refused and the SELL was not'
        assert disarmed.broker == {HELD: 0.0} and disarmed.stops == [] and disarmed.attributed is None
        # The exit itself is the armed strategy's: the same stop cancelled, then the same SELL.
        assert tuple(call[0] for call in disarmed.calls) == ('cancel', 'propose', 'approve')
        assert disarmed.calls[:2] == [call for call in armed.calls
                                      if call[0] == 'cancel' or call[:2] == ('propose', 'SELL')]

    @pytest.mark.parametrize('switch', SPELLINGS, ids=repr)
    def test_an_add_to_the_holding_is_refused_and_its_stop_is_left_as_it_is(self, build, monkeypatch, switch):
        """A BUY for the instrument the strategy already holds is an opening
        too. Disarmed it is refused, and the working stop is not touched."""
        def add(stack):
            _service_pass(stack)
            note = _signal(stack, HELD, Action.BUY, 3)
            _service_pass(stack)
            return note
        exit_ = Exit('an add', add, (), stop_before='8', entry=dict(pyramid_max_adds=1))
        armed, disarmed = _both(build, monkeypatch, switch, exit_)

        assert armed.note == disarmed.note == 'delivered'
        assert armed.orders() == [('BUY', 'BHP', 3, 'STK')] and armed.broker == {HELD: 10.0}
        assert armed.stops == [[10.0, 92.0, 'alpha', HELD]], 'armed: the stop is re-placed for the whole stack'

        assert disarmed.calls == []
        assert disarmed.stops == STOP and disarmed.broker == {HELD: 7.0} and disarmed.attributed == 7.0


class TestAnEnableTheGateRefuses:
    """What ON has always done under '1', now also under the other values: a
    refused enable answers ERROR and leaves the strategy in the state it was
    in. Not an order path - and stated, because it is the one history in this
    file that is not the unset switch's."""

    @staticmethod
    def _disabled_and_armed_under(build, monkeypatch, switch, **exit_rule):
        """Armed in this process, holding 7 BHP, disabled by the operator -
        and then the switch takes its value with no PASS on record."""
        monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
        monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
        stack = build('service')
        calls = _recorded(stack)
        _armed_and_running(stack)
        _opened_by_the_executor(stack, quantity=7, **exit_rule)
        assert stack.runtime.disable_strategy('alpha') == StrategyState.DISABLED
        del calls[:]
        monkeypatch.setenv('MMR_GAUNTLET_ENFORCE', switch)
        return stack, calls

    @pytest.mark.parametrize('switch', ['1'] + SPELLINGS, ids=repr)
    def test_the_strategy_stays_disabled_and_computes_no_sell_of_its_own(self, build, monkeypatch, switch):
        stack, calls = self._disabled_and_armed_under(build, monkeypatch, switch)

        assert stack.runtime.enable_strategy('alpha') == StrategyState.ERROR
        strategy = stack.runtime.get_strategy('alpha')
        assert strategy.state == StrategyState.DISABLED and not stack.authorized(
            'alpha', strategy.ctx.deployment_generation)

        assert _signal(stack, HELD, Action.SELL) == 'no bar reached the strategy'
        assert calls == [] and stack.sdk.active_stops, 'nothing was sent and the stop is still working'

    @pytest.mark.parametrize('switch', ['1'] + SPELLINGS, ids=repr)
    def test_its_time_exit_goes_out_all_the_same(self, build, monkeypatch, switch):
        stack, calls = self._disabled_and_armed_under(build, monkeypatch, switch, max_hold_bars=3)
        assert stack.runtime.enable_strategy('alpha') == StrategyState.ERROR

        _minutes(stack, 7)

        assert tuple(call[0] for call in calls) == ('cancel', 'propose', 'approve')
        assert [(call[1], call[2], call[3]) for call in calls if call[0] == 'propose'] == [('SELL', 'BHP', 7.0)]
        assert stack.sdk.broker == {HELD: 0.0} and stack.executor.state.open_position('alpha', HELD) is None

    @pytest.mark.parametrize('switch', ['1'] + SPELLINGS, ids=repr)
    def test_the_operators_close_goes_out_all_the_same(self, build, monkeypatch, switch):
        stack, calls = self._disabled_and_armed_under(build, monkeypatch, switch)
        assert stack.runtime.enable_strategy('alpha') == StrategyState.ERROR

        assert _operator_closes(stack) == 'SUBMITTED'

        assert tuple(call[0] for call in calls) == ('cancel', 'propose', 'approve')
        assert [(call[1], call[2], call[3]) for call in calls if call[0] == 'propose'] == [('SELL', 'BHP', 7.0)]
        assert stack.sdk.broker == {HELD: 0.0} and stack.executor.state.open_position('alpha', HELD) is None

    @pytest.mark.parametrize('switch', ['1'] + SPELLINGS, ids=repr)
    def test_once_the_service_has_loaded_it_disarmed_the_enable_is_not_refused_and_its_sell_goes_out(
            self, build, monkeypatch, switch):
        """The way out needs no PASS: a strategy the service loaded DISARMED is
        enabled without the gate being asked - it can only close."""
        stack, calls = self._disabled_and_armed_under(build, monkeypatch, switch)
        assert stack.runtime.enable_strategy('alpha') == StrategyState.ERROR

        stack.start()                                    # the next start of the service loads the entry DISARMED
        _service_pass(stack)
        del calls[:]
        assert stack.runtime.enable_strategy('alpha') == StrategyState.RUNNING
        strategy = stack.runtime.get_strategy('alpha')
        assert strategy.ctx.auto_execute is False

        assert _signal(stack, HELD, Action.SELL) == 'delivered'
        assert [(call[1], call[2], call[3]) for call in calls if call[0] == 'propose'] == [('SELL', 'BHP', 7.0)]
        assert stack.sdk.broker == {HELD: 0.0} and stack.executor.state.open_position('alpha', HELD) is None

    @pytest.mark.parametrize('switch', ['1'] + SPELLINGS, ids=repr)
    def test_as_a_service_meets_it_an_enable_between_an_edit_of_the_source_and_the_next_reconcile_pass(
            self, build, monkeypatch, switch):
        """The tests above reach the state by changing the variable inside a
        process, which no service does. This is how a running one gets there:
        it started under the switch with the PASS on record, so the strategy
        is armed; the operator disabled it; its source was edited; and the
        enable arrives before the reconcile pass has reloaded the edit. It is
        refused - and after that pass, which loads the edit DISARMED, it is not."""
        monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
        monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '0')
        stack = build('service')
        calls = _recorded(stack)
        _armed_and_running(stack)
        _opened_by_the_executor(stack, quantity=7)
        GauntletStore(stack.database).record(GauntletRecord(
            strategy_name='alpha', module_path=str(stack.modules['alpha']), class_name='V1',
            code_hash=compute_strategy_hash(str(stack.modules['alpha'])), verdict='PASS'))
        monkeypatch.setenv('MMR_GAUNTLET_ENFORCE', switch)
        stack.start()                                    # the process this is about: armed, on its PASS
        _service_pass(stack)
        assert stack.authorized('alpha', stack.current_generation('alpha'))
        assert stack.runtime.disable_strategy('alpha') == StrategyState.DISABLED
        stack.modules['alpha'].write_text(machine._SOURCE + '\n# edited after its PASS\n')
        del calls[:]

        assert stack.runtime.enable_strategy('alpha') == StrategyState.ERROR
        assert _signal(stack, HELD, Action.SELL) == 'no bar reached the strategy' and calls == []

        stack.runtime._reconcile_sync()                  # at most thirty seconds later
        assert stack.runtime.enable_strategy('alpha') == StrategyState.RUNNING
        assert stack.runtime.get_strategy('alpha').ctx.auto_execute is False
        assert _signal(stack, HELD, Action.SELL) == 'delivered'
        assert [(call[1], call[2], call[3]) for call in calls if call[0] == 'propose'] == [('SELL', 'BHP', 7.0)]
        assert stack.sdk.broker == {HELD: 0.0} and stack.executor.state.open_position('alpha', HELD) is None
