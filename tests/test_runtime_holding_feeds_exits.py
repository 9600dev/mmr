"""What reaches the broker once every attributed holding has its own exit feed and backfill (D74).

The differential of exits of the unit: the same scenarios were run on the tree
before it (425dc378) and on the tree with it, in the states the unit changes -
a start of the service, a restart of the trader, a pass whose configuration
cannot be reloaded - through the harness of tests/test_runtime_conid_exits.py:
the real ``StrategyRuntime`` and the real ``AutoExecutor``, a trader stand-in
under which AN INSTRUMENT TICKS ONLY ONCE IT WAS ASKED TO PUBLISH IT, and a
broker that records every order, stop and cancel.

Each test asserts what goes out WITH the unit; its docstring says what went
out before ('Before:'). Where the two differ, the exit is one that was late
or absent and is now on the bar its rule names - never later, never another
size, never another order. Every one of those is decision 58's 'every
attributed holding gets its own exit feed and history backfill'. The tests
marked 'the same before' passed on the old tree as they stand.

What is deliberately NOT sent: the time exit of a holding with no recorded
interval and session whose strategy is not loaded. It is fed; its rule is not
evaluated on an interval nobody recorded (the owner's, D.N15).
"""
import pandas as pd
import pytest
import yaml

import test_runtime_conid_exits as oracle
from test_intent_support import inline_worker
from test_runtime_authority_machine import BASE, _EXECUTOR_NOW, _armed_and_running, _environment  # noqa: F401
from test_runtime_conid_exits import (  # noqa: F401  (running, service, _no_history_left_over: fixtures)
    BETA_GOES, HELD, NUMERIC, THE_READ_FINISHES_FIRST, THE_TICK_GOES_ON_FIRST, _a_start, _adopted, _bars,
    _beta_holds_the_listing, _exited, _no_history_left_over, _opened_by_the_executor, _orders, _seen, _sold,
    _the_trader_restarts, _tick_of_the_service, running, service)
from trader.objects import Action
from trader.trading.strategy import Signal

INTEGERS = [1111, 2222, 3333]
#: ``conids`` of a start whose file holds NO entry for the holding's strategy:
#: the entry was removed while the service was down.
THE_ENTRY_IS_GONE = ['the entry is gone from the file']


@pytest.fixture
def gone(monkeypatch):
    """``_a_start(conids=THE_ENTRY_IS_GONE)`` starts the service on a
    strategy_runtime.yaml without the entry: the harness writes the file with
    ``yaml.safe_dump``, and the entry carrying that marker is left out."""
    real = yaml.safe_dump

    def dump(document, *args, **kwargs):
        if isinstance(document, dict) and isinstance(document.get('strategies'), list):
            document = {**document, 'strategies': [entry for entry in document['strategies']
                                                   if entry.get('conids') is not THE_ENTRY_IS_GONE]}
        return real(document, *args, **kwargs)
    monkeypatch.setattr(yaml, 'safe_dump', dump)
    return THE_ENTRY_IS_GONE


def _the_file_cannot_be_reloaded(stack):
    """The operator adds an entry the loader refuses (no class_name): every reload fails from here on."""
    stack.entries['broken'] = dict(name='broken', module=str(stack.modules['alpha']), bar_size='1 min',
                                   conids=[1111])
    stack.apply()
    assert stack.runtime.get_strategy('broken') is None


def _signal(stack, action, quantity, name='alpha', conid=HELD):
    """The strategy's own signal, handed to the executor the way the runtime hands every signal over."""
    strategy = stack.runtime.get_strategy(name)
    stack.minute += 1                                    # a later bar than the entry's
    bar_ts = BASE + pd.Timedelta(minutes=stack.minute)
    _EXECUTOR_NOW[0] = bar_ts + pd.Timedelta(seconds=70)
    stack.runtime._submit_auto_execution(strategy, conid, Signal('x', action, 0.6, 0.4, quantity=quantity), bar_ts)
    stack.run_executor()


# ---------------------------------------------------------------------------
# 1. A start of the service: the holding's strategy is not loaded.
# ---------------------------------------------------------------------------

class TestAStartOfTheServiceWithoutTheHoldingsStrategy:
    """A previous process left 7 BHP behind, opened by 'watcher' with its
    interval and session recorded. The entry is gone from the file when the
    service starts: nothing is loaded, nothing subscribes BHP."""

    @pytest.mark.parametrize('backfill_seconds', [90, 300])
    def test_the_max_hold_exit_goes_out_at_second_180_whatever_the_startup_backfill_takes(
            self, service, tmp_path, monkeypatch, gone, backfill_seconds):
        """Before: the feed was asked for by the first reconcile pass, thirty
        seconds after the startup backfill returned - second 120 / 330 - and
        the SELL went out at second 300 / 480."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=gone, max_hold_bars=3,
                        backfill_seconds=backfill_seconds, seconds=520)
        assert seen.trader.first_asked(HELD) == 0, 'its feed is asked for by the startup, before the backfill'
        assert seen.sent == [(180, 'SELL', 'BHP', 7.0)] and _exited(seen, 'BHP', 7.0), seen
        assert {conid for _, conid in seen.trader.asked} == {HELD}, 'and nothing else'

    def test_the_exit_beside_a_working_broker_stop(self, service, tmp_path, monkeypatch, gone):
        """The stop the previous process placed is the holding's one stop: kept,
        no second one placed, cancelled by the exit and by nothing else.
        Before: the same stop handling, the SELL at second 300."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=gone, max_hold_bars=3, backfill_seconds=90,
                        stop_pct=8, seconds=310)
        stop, = seen.stops_before
        assert seen.sent == [(180, 'SELL', 'BHP', 7.0)] and _exited(seen, 'BHP', 7.0), seen
        assert seen.stops_placed == [(HELD, 7.0)], 'placed once, by the previous process'
        assert seen.cancels == [stop] and seen.stops == []

    @pytest.mark.parametrize('history_read, second', [(THE_TICK_GOES_ON_FIRST, 10), (THE_READ_FINISHES_FIRST, 0)],
                             ids=[THE_TICK_GOES_ON_FIRST, THE_READ_FINISHES_FIRST])
    def test_the_bars_that_formed_while_the_service_was_down_count(self, service, tmp_path, monkeypatch, gone,
                                                                    history_read, second):
        """Down for fifteen one-minute bars, ten to hold. The holding's own
        history is backfilled by the startup - the first history fetched - and
        the exit is due on its first tick whose frame holds those bars.
        Before: no history was requested for it at all, its feed came from the
        first reconcile pass at second 30, and the SELL went out after ten bars
        of the new process's own, at second 600."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=gone, max_hold_bars=10, down_bars=15, seconds=610,
                        history_read=history_read)
        assert seen.at_start.history_requested == [HELD]
        assert seen.sent == [(second, 'SELL', 'BHP', 7.0)] and _exited(seen, 'BHP', 7.0), seen

    def test_a_holding_with_no_recorded_policy_is_fed_and_its_time_exit_is_still_deferred(
            self, service, tmp_path, monkeypatch, gone, caplog):
        """Adopted: its interval and session are recorded nowhere, and nothing
        is loaded under its name. The same before, but for the feed: no order,
        7 still held, 'time exits are deferred'. Where its policy may come
        from is the owner's (D.N15); the entry of a strategy that is not
        loaded is not a source."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=gone, adopted=True, max_hold_bars=2, seconds=300,
                        step=30)
        assert seen.sent == [] and seen.held == 7.0 and seen.still_attributed, seen
        assert seen.trader.first_asked(HELD) == 0
        assert 'time exits are deferred' in caplog.text


class TestAStartOfTheServiceWithTheStrategyLoaded:
    """The same before: a holding of a loaded strategy on an instrument it
    declares is fed by the same request, backfilled and exited as it was."""

    def test_the_max_hold_exit_and_the_one_request_for_its_feed(self, service, tmp_path, monkeypatch):
        seen = _a_start(service, tmp_path, monkeypatch, conids=INTEGERS, max_hold_bars=3, backfill_seconds=90)
        assert seen.sent == [(180, 'SELL', 'BHP', 7.0)] and _exited(seen, 'BHP', 7.0), seen
        asked_by_the_startup = sorted(conid for second, conid in seen.trader.asked if second == 0)
        assert asked_by_the_startup == INTEGERS, 'each instrument once: the holding\'s is the strategy\'s'

    def test_the_bars_of_a_downtime_and_the_history_that_is_requested(self, service, tmp_path, monkeypatch):
        seen = _a_start(service, tmp_path, monkeypatch, conids=INTEGERS, max_hold_bars=10, down_bars=15, seconds=20,
                        history_read=THE_TICK_GOES_ON_FIRST)
        assert seen.at_start.history_requested == INTEGERS
        assert seen.sent == [(10, 'SELL', 'BHP', 7.0)] and _exited(seen, 'BHP', 7.0), seen


# ---------------------------------------------------------------------------
# 2. A restart of the trader.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('beta_goes', sorted(BETA_GOES))
def test_the_time_exit_of_a_retired_strategys_adopted_holding_after_a_trader_restart(running, beta_goes):
    """'beta' held 5 of a listing nobody else declares, adopted, and was
    retired in the running service: no managed context, but the retired
    deployment still evaluates its exit on every bar of the listing. 'alpha'
    declares the three integers and nothing else.

    Before (recorded, not endorsed, in tests/test_runtime_conid_exits.py part
    3): after a trader restart nothing asked for that listing again - no
    order, 5 still held - unless a loaded strategy happened to subscribe it,
    which only a conId written in quotes made alpha do."""
    stack, trader = running(numeric_ticker=True)
    _armed_and_running(stack)
    _beta_holds_the_listing(stack)
    BETA_GOES[beta_goes](stack)
    stack.apply()
    _tick_of_the_service(stack)
    assert stack.runtime.get_strategy('beta') is None, 'nothing is loaded under its name any more'
    assert ('beta', NUMERIC) not in stack.runtime._managed_contexts

    _the_trader_restarts(stack, trader)
    assert NUMERIC in trader.publishing, 'the listing is asked for again: the holding\'s own feed'
    _bars(stack, trader, 6, NUMERIC)

    assert _sold(stack, 'RIO', 5.0, NUMERIC, name='beta'), _seen(stack)


# ---------------------------------------------------------------------------
# 3. A restart of the trader while the configuration cannot be reloaded.
# ---------------------------------------------------------------------------

class TestATraderRestartWhileTheFileCannotBeReloaded:
    """'alpha' is loaded and running and holds 7 BHP. Then the operator saves
    a file the loader refuses, and the trader restarts. Before: every pass
    returned at the failed reload, nothing was asked of the new trader, and no
    instrument ticked again until the file was repaired."""

    def _state(self, running, **exit_rule):
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _opened_by_the_executor(stack, **exit_rule)
        _tick_of_the_service(stack)
        _the_file_cannot_be_reloaded(stack)
        _the_trader_restarts(stack, trader)
        return stack, trader

    def test_the_time_exit(self, running):
        """Before: no order, 7 still held."""
        stack, trader = self._state(running, max_hold_bars=3)
        assert HELD in trader.publishing, 'the holding\'s feed is asked of the new trader'
        _bars(stack, trader, 6)
        assert _sold(stack), _seen(stack)

    def test_only_the_holdings_feed_is_asked_for_there(self, running):
        """The strategies' other subscriptions wait for the file, as before."""
        stack, trader = self._state(running, max_hold_bars=3)
        assert trader.publishing == {HELD}

    def test_the_strategys_own_sell_on_a_bar_of_the_holding(self, running):
        """The strategy's close: its SELL for the bar the new trader publishes.
        Before: no bar of BHP arrived, so the strategy saw nothing to sell on."""
        stack, trader = self._state(running)
        _bars(stack, trader, 2)
        item, = stack.in_flight()                        # the bar reached the strategy's code
        assert item.conid == HELD
        stack.deliver(item, Action.SELL, quantity=7)
        assert _sold(stack), _seen(stack)

    def test_a_plain_close_by_the_operator(self, running):
        """The same before: an operator's close needs no bar."""
        stack, trader = self._state(running)
        report = inline_worker(stack.executor).operator_close('alpha', HELD, 'flatten')
        stack.run_executor()
        assert report['status'] in ('SUBMITTED', 'CLOSED'), report
        assert _sold(stack), _seen(stack)

    def test_a_close_of_what_is_left_after_a_partial_sale_outside(self, running):
        """The same before: 4 of the 7 were sold outside MMR; the operator's
        close sells the 3 the broker still holds."""
        stack, trader = self._state(running)
        stack.sdk.broker[HELD] = 3.0
        inline_worker(stack.executor).operator_close('alpha', HELD, 'flatten what is left')
        stack.run_executor()
        assert _orders(stack) == [('SELL', 'BHP', 3.0, 'alpha')] and stack.sdk.broker[HELD] == 0.0, _seen(stack)

    def test_the_reduction_of_a_sell_for_more_than_is_held(self, running):
        """The same before: the strategy's SELL 10 against 7 held closes the 7
        and opens nothing."""
        stack, trader = self._state(running)
        _signal(stack, Action.SELL, 10)
        assert _sold(stack), _seen(stack)
