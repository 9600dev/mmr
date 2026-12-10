"""Every holding is offered every bar, whatever became of its strategy (gap register G59).

A holding's time exits - ``close_by_time`` and ``max_hold_bars`` - are evaluated by
the executor, once per completed bar, on bars the strategy runtime reports with
``submit_bar``. In production every open holding gets those bars from a loop in
``StrategyRuntime.on_ticker_next`` over ``_managed_contexts`` (the management loop
rebuilds that mapping from the executor's own records each second), and a holding
whose strategy is gone from the configuration gets its market data back from
``_reconcile_sync``. Neither was executed by any test: skipping the loop body,
inverting its selector, marking a holding managed without dispatching it, looking
its frame up with another bar size, skipping the feed request or dropping its
exact-conId filter each passed the whole suite.

Real ``on_ticker_next`` (ticks -> bars -> dispatch), real
``_refresh_management_contexts``, real ``_check_time_exit``, real
``_reconcile_sync``. The executor is a recorder: what it holds is what the test
says it holds, and it writes down every bar it is told about.
"""
import logging
import shutil
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
import yaml
from hypothesis import HealthCheck, event, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, rule
from ib_async import Contract

from review.test_review_market_data_contract import _runtime, _ticker
from review.test_review_strategy_contract import runtime_and_strategy
from trader.data.duckdb_store import DuckDBConnection
from trader.objects import BarSize
from trader.trading.strategy import Strategy, StrategyContext, StrategyState


def T(clock):
    """An instant on Tuesday 2026-09-08 (UTC); 14:00 UTC is 10:00 in New York."""
    return pd.Timestamp(f'2026-09-08 {clock}', tz='UTC')


def _nasdaq(conid):
    return Contract(conId=conid, symbol=f'S{conid}', secType='STK', exchange='SMART', primaryExchange='NASDAQ')


class RecordingExecutor:
    """The four things the runtime asks of the executor about holdings."""

    def __init__(self):
        self.holdings = {}                # (strategy, conid) -> dict(entry, seconds, tz)
        self.bars = []                    # every submit_bar call, in order
        self.admit = True

    def hold(self, strategy, conid, entry, seconds=60.0, session_tz='America/New_York'):
        self.holdings[(strategy, conid)] = dict(entry=entry, seconds=seconds, tz=session_tz)

    def release(self, strategy, conid):
        self.holdings.pop((strategy, conid), None)

    def managed_positions(self):
        return [dict(strategy_name=strategy, conid=conid, entry_bar_ts=holding['entry'],
                     bar_size_seconds=holding['seconds'], session_tz=holding['tz'])
                for (strategy, conid), holding in self.holdings.items()]

    def open_entry_bar(self, strategy, conid):
        holding = self.holdings.get((strategy, conid))
        return holding['entry'] if holding else None

    def submit_bar(self, strategy, conid, bar_ts, bars_held, *, entry_bar_ts=None, observed_bar_timestamps=None):
        self.bars.append(SimpleNamespace(strategy=strategy, conid=conid, bar_ts=bar_ts, bars_held=bars_held,
                                         entry=entry_bar_ts, observed=observed_bar_timestamps))
        return self.admit

    def told(self, strategy, conid):
        return [bar.bar_ts for bar in self.bars if (bar.strategy, bar.conid) == (strategy, conid)]


def _dispatching_runtime(directory):
    runtime = _runtime(directory)
    del runtime._check_time_exit          # the real bridge to the executor, not the harness's mock
    runtime._contracts, runtime._live_bar_buffers, runtime._frame_cache = {}, {}, {}
    runtime._retired_strategies, runtime.strategy_implementations = [], []
    runtime.storage = runtime.universe_accessor = None
    runtime.auto_executor = RecordingExecutor()
    runtime.volume = {}
    return runtime


def _feed(runtime, conid, when, price=100.0):
    runtime.volume[conid] = runtime.volume.get(conid, 1000) + 7
    runtime.on_ticker_next(_ticker(_nasdaq(conid), when, price, runtime.volume[conid]))


def _deploy(runtime, name, conids, bar_size=BarSize.Mins1, session_tz='America/New_York'):
    strategy = Strategy()
    strategy.install(StrategyContext(
        name=name, bar_size=bar_size, conids=list(conids), universe=None, historical_days_prior=0,
        paper_only=False, storage=None, universe_accessor=None, logger=logging,
        params={'SESSION_TZ': session_tz}))
    strategy.enable()
    runtime.strategy_implementations.append(strategy)
    for conid in conids:
        runtime.strategies.setdefault(conid, []).append(strategy)
    return strategy


@pytest.fixture
def runtime(tmp_path):
    return _dispatching_runtime(tmp_path)


# ---------------------------------------------------------------------------
# A holding whose strategy is no longer deployed.
# ---------------------------------------------------------------------------

class TestAHoldingWhoseStrategyIsGone:
    def test_each_completed_bar_of_its_own_interval_is_reported_once_on_its_own_clock(self, runtime):
        executor = runtime.auto_executor
        executor.hold('gone', 11, entry=T('13:45'), seconds=900.0, session_tz='Australia/Sydney')
        runtime._refresh_management_contexts()

        for clock in ('14:00:10', '14:05:00', '14:14:50'):
            _feed(runtime, 11, T(clock))
        assert executor.bars == [], 'the 14:00 fifteen-minute bar is still forming'

        _feed(runtime, 11, T('14:15:05'))
        first, = executor.bars
        assert (first.strategy, first.conid) == ('gone', 11)
        assert first.bar_ts == T('14:00') and str(first.bar_ts.tz) == 'Australia/Sydney'
        assert first.entry == T('13:45')
        assert list(first.observed) == [T('14:00')] and first.bars_held == 1

        for clock in ('14:16:00', '14:22:30', '14:29:59'):
            _feed(runtime, 11, T(clock))
        assert len(executor.bars) == 1, 'the same bar is not reported twice'

        _feed(runtime, 11, T('14:30:01'))
        second = executor.bars[-1]
        assert len(executor.bars) == 2 and second.bar_ts == T('14:15')
        assert list(second.observed) == [T('14:00'), T('14:15')] and second.bars_held == 2

    def test_a_naive_stored_entry_is_a_utc_instant(self, runtime):
        executor = runtime.auto_executor
        executor.hold('gone', 11, entry=T('14:00').tz_localize(None), seconds=60.0)
        runtime._refresh_management_contexts()
        for clock in ('14:00:10', '14:01:10', '14:02:10', '14:03:10'):
            _feed(runtime, 11, T(clock))
        assert executor.told('gone', 11) == [T('14:00'), T('14:01'), T('14:02')]
        last = executor.bars[-1]
        assert last.entry == T('14:00') and list(last.observed) == [T('14:01'), T('14:02')]
        assert last.bars_held == 2, 'bars AFTER the entry bar'

    def test_only_the_holding_on_the_instrument_that_ticked_is_reported(self, runtime):
        executor = runtime.auto_executor
        executor.hold('gone', 11, entry=T('13:59'))
        executor.hold('other', 22, entry=T('13:59'))
        runtime._refresh_management_contexts()

        _feed(runtime, 11, T('14:00:10'))
        _feed(runtime, 11, T('14:01:10'))
        assert [(bar.strategy, bar.conid) for bar in executor.bars] == [('gone', 11)]

        _feed(runtime, 22, T('14:01:20'))
        _feed(runtime, 22, T('14:02:20'))
        assert [(bar.strategy, bar.conid, bar.bar_ts) for bar in executor.bars] == [
            ('gone', 11, T('14:00')), ('other', 22, T('14:01'))]

    def test_two_holdings_on_one_instrument_are_each_reported_on_their_own_interval(self, runtime):
        executor = runtime.auto_executor
        executor.hold('minutes', 11, entry=T('13:59'), seconds=60.0)
        executor.hold('fives', 11, entry=T('13:55'), seconds=300.0, session_tz='Asia/Hong_Kong')
        runtime._refresh_management_contexts()
        for clock in ('14:00:10', '14:01:10', '14:04:10', '14:05:10', '14:06:10'):
            _feed(runtime, 11, T(clock))
        assert executor.told('minutes', 11) == [T('14:00'), T('14:01'), T('14:04'), T('14:05')]
        assert executor.told('fives', 11) == [T('14:00')]
        assert {str(stamp.tz) for stamp in executor.told('fives', 11)} == {'Asia/Hong_Kong'}

    def test_a_bar_the_executor_did_not_admit_is_offered_again(self, runtime):
        executor = runtime.auto_executor
        executor.hold('gone', 11, entry=T('13:59'))
        runtime._refresh_management_contexts()
        executor.admit = False
        _feed(runtime, 11, T('14:00:10'))
        _feed(runtime, 11, T('14:01:10'))
        _feed(runtime, 11, T('14:01:20'))
        assert executor.told('gone', 11) == [T('14:00'), T('14:00')], 'refused, so offered on the next tick'
        executor.admit = True
        _feed(runtime, 11, T('14:01:30'))
        _feed(runtime, 11, T('14:01:40'))
        assert executor.told('gone', 11) == [T('14:00')] * 3, 'admitted, so not offered a fourth time'

    def test_a_holding_that_cannot_be_dispatched_does_not_stop_the_next_one(self, runtime, caplog):
        executor = runtime.auto_executor
        executor.hold('second', 11, entry=T('13:59'))
        runtime._refresh_management_contexts()
        runtime._managed_contexts = {('broken', 11): object(), **runtime._managed_contexts}
        with caplog.at_level(logging.ERROR):
            _feed(runtime, 11, T('14:00:10'))
            _feed(runtime, 11, T('14:01:10'))
        assert executor.told('second', 11) == [T('14:00')]
        assert 'persisted exit-policy dispatch failed for broken conId 11' in caplog.text

    def test_nothing_is_reported_once_the_holding_is_closed(self, runtime):
        executor = runtime.auto_executor
        executor.hold('gone', 11, entry=T('13:59'))
        runtime._refresh_management_contexts()
        _feed(runtime, 11, T('14:00:10'))
        _feed(runtime, 11, T('14:01:10'))
        executor.release('gone', 11)
        _feed(runtime, 11, T('14:02:10'))               # before the next refresh
        runtime._refresh_management_contexts()
        _feed(runtime, 11, T('14:03:10'))
        assert executor.told('gone', 11) == [T('14:00')]
        assert runtime._managed_contexts == {}


# ---------------------------------------------------------------------------
# A holding whose strategy is still deployed, in every state.
# ---------------------------------------------------------------------------

EVERY_STATE = [StrategyState.RUNNING, StrategyState.DISABLED, StrategyState.ERROR,
               StrategyState.INSTALLED, StrategyState.WAITING_HISTORICAL_DATA]


class TestAHoldingWhoseStrategyIsDeployed:
    @pytest.mark.parametrize('state', EVERY_STATE)
    @pytest.mark.parametrize('refreshed', [False, True])
    def test_exactly_one_report_per_bar_in_every_state(self, runtime, state, refreshed):
        """Before the management loop has picked the holding up the strategy's own
        dispatch reports it; afterwards the managed context does. Never both."""
        executor = runtime.auto_executor
        strategy = _deploy(runtime, 'alpha', [11])
        strategy.state = state
        executor.hold('alpha', 11, entry=T('13:59'))
        if refreshed:
            runtime._refresh_management_contexts()
        for clock in ('14:00:10', '14:01:10', '14:01:40', '14:02:10'):
            _feed(runtime, 11, T(clock))
        assert executor.told('alpha', 11) == [T('14:00'), T('14:01')]
        assert {str(stamp.tz) for stamp in executor.told('alpha', 11)} == {'America/New_York'}

    def test_the_handover_from_strategy_to_managed_context_repeats_nothing(self, runtime):
        executor = runtime.auto_executor
        _deploy(runtime, 'alpha', [11])
        executor.hold('alpha', 11, entry=T('13:59'))
        _feed(runtime, 11, T('14:00:10'))
        _feed(runtime, 11, T('14:01:10'))                # reported by the strategy's dispatch
        runtime._refresh_management_contexts()           # the management loop catches up
        _feed(runtime, 11, T('14:01:20'))
        _feed(runtime, 11, T('14:02:10'))                # reported by the managed context
        assert executor.told('alpha', 11) == [T('14:00'), T('14:01')]

    @pytest.mark.parametrize('refreshed', [False, True])
    def test_a_retired_deployment_still_gets_its_holdings_bars(self, runtime, refreshed):
        executor = runtime.auto_executor
        strategy = _deploy(runtime, 'alpha', [11])
        executor.hold('alpha', 11, entry=T('13:59'))
        runtime._retire_strategy(strategy)
        assert runtime.strategies[11] == [] and strategy in runtime._retired_strategies
        if refreshed:
            runtime._refresh_management_contexts()
        for clock in ('14:00:10', '14:01:10', '14:02:10'):
            _feed(runtime, 11, T(clock))
        assert executor.told('alpha', 11) == [T('14:00'), T('14:01')]

    def test_the_holding_keeps_its_recorded_interval_when_the_strategy_now_runs_another(self, runtime):
        """Redeployed on one-minute bars while a five-minute holding is open: the
        holding's bar count must stay on five-minute bars."""
        executor = runtime.auto_executor
        _deploy(runtime, 'alpha', [11], bar_size=BarSize.Mins1)
        executor.hold('alpha', 11, entry=T('13:55'), seconds=300.0)
        runtime._refresh_management_contexts()
        for clock in ('14:00:10', '14:01:10', '14:02:10', '14:05:10', '14:06:10'):
            _feed(runtime, 11, T(clock))
        assert executor.told('alpha', 11) == [T('14:00')]

    def test_a_flat_strategy_reports_nothing(self, runtime):
        _deploy(runtime, 'alpha', [11])
        for clock in ('14:00:10', '14:01:10', '14:02:10'):
            _feed(runtime, 11, T(clock))
        assert runtime.auto_executor.bars == []


# ---------------------------------------------------------------------------
# The market-data feed of a holding whose strategy is gone.
# ---------------------------------------------------------------------------

class TraderRpc:
    """The trader service as the runtime sees it during a reconcile."""

    def __init__(self):
        self.boot_id = 'boot-1'
        self.rows = {}                    # asked conId -> rows to answer with
        self.asked, self.published = [], []
        self.failing = set()              # conIds it cannot resolve just now
        self.not_publishing = set()       # conIds it resolves and then fails to publish

    def get_status(self):
        return {'boot_id': self.boot_id}

    def resolve_symbol(self, conid):
        self.asked.append(conid)
        if conid in self.failing:
            raise TimeoutError('trader_service did not answer')
        return list(self.rows.get(conid, []))

    def publish_contract(self, contract, delayed=False):
        if contract.conId in self.not_publishing:
            raise TimeoutError('trader_service did not answer the publish request')
        self.published.append(contract.conId)


@pytest.fixture
def reconciling(tmp_path):
    runtime, _ = runtime_and_strategy(tmp_path)
    rpc = TraderRpc()
    runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: rpc)
    (tmp_path / 'strategy_runtime.yaml').write_text('strategies: []\n')
    runtime._config_mtime = 0.0
    return runtime, rpc


class TestTheExitFeedOfAManagedHolding:
    def test_it_is_requested_once_for_exactly_the_held_instrument(self, reconciling):
        runtime, rpc = reconciling
        rpc.rows[7] = [_nasdaq(7)]
        runtime._managed_contexts = {('gone', 7): object()}
        runtime._reconcile_sync()
        runtime._reconcile_sync()
        assert rpc.published == [7] and rpc.asked == [7]
        assert 7 in runtime._published_conids

    def test_a_row_for_another_instrument_is_never_published_in_its_place(self, reconciling, caplog):
        runtime, rpc = reconciling
        rpc.rows[8] = [_nasdaq(999)]
        runtime._managed_contexts = {('gone', 8): object()}
        with caplog.at_level(logging.ERROR):
            runtime._reconcile_sync()
        assert rpc.published == [] and runtime._published_conids == set()
        assert 'could not restore exit feed for gone conId 8' in caplog.text

    def test_the_exact_row_is_picked_out_of_several(self, reconciling):
        runtime, rpc = reconciling
        rpc.rows[8] = [_nasdaq(999), _nasdaq(8), _nasdaq(1000)]
        runtime._managed_contexts = {('gone', 8): object()}
        runtime._reconcile_sync()
        assert rpc.published == [8]

    def test_an_instrument_nobody_can_resolve_is_asked_about_again_next_time(self, reconciling):
        runtime, rpc = reconciling
        runtime._managed_contexts = {('gone', 9): object()}
        runtime._reconcile_sync()
        runtime._reconcile_sync()
        assert rpc.asked == [9, 9] and rpc.published == []
        rpc.rows[9] = [_nasdaq(9)]
        runtime._reconcile_sync()
        assert rpc.published == [9]

    def test_a_feed_request_that_failed_is_made_again_next_time(self, reconciling, caplog):
        """Resolved, but the publish request itself was not answered. The feed is
        only "published" once the trader has taken the request: a holding whose
        strategy is gone has no other way to get its bars back."""
        runtime, rpc = reconciling
        rpc.rows[7] = [_nasdaq(7)]
        rpc.not_publishing.add(7)
        runtime._managed_contexts = {('gone', 7): object()}
        with caplog.at_level(logging.ERROR):
            runtime._reconcile_sync()
        assert rpc.published == [] and runtime._published_conids == set()
        assert 'could not restore exit feed for gone conId 7' in caplog.text

        rpc.not_publishing.clear()                       # the trader answers again
        runtime._reconcile_sync()
        runtime._reconcile_sync()
        assert rpc.published == [7] and runtime._published_conids == {7}

    def test_one_holding_that_cannot_be_restored_does_not_stop_the_next(self, reconciling):
        runtime, rpc = reconciling
        rpc.failing.add(7)
        rpc.rows[8] = [_nasdaq(8)]
        runtime._managed_contexts = {('gone', 7): object(), ('gone', 8): object()}
        runtime._reconcile_sync()
        assert rpc.published == [8] and runtime._published_conids == {8}

    def test_a_feed_that_is_already_published_is_not_requested_again(self, reconciling):
        runtime, rpc = reconciling
        runtime._reconcile_sync()                        # the trader's boot id is known from here on
        runtime._published_conids.add(7)                 # published earlier, for a strategy's subscription
        runtime._managed_contexts = {('gone', 7): object()}
        runtime._reconcile_sync()
        assert rpc.asked == [] and rpc.published == []

    def test_it_is_requested_again_after_the_trader_service_restarted(self, reconciling):
        runtime, rpc = reconciling
        rpc.rows[7] = [_nasdaq(7)]
        runtime._managed_contexts = {('gone', 7): object()}
        runtime._reconcile_sync()
        rpc.boot_id = 'boot-2'                           # its subscriptions died with it
        runtime._reconcile_sync()
        assert rpc.published == [7, 7]


# ---------------------------------------------------------------------------
# The market-data feed of a holding whose strategy is still deployed.
# ---------------------------------------------------------------------------

@pytest.fixture
def reconciling_with_the_owner_deployed(tmp_path):
    """The same service with the holding's strategy still in the file: 'review'
    is deployed on instrument 11 and on nothing else. Every test above had an
    owner that was gone, so a feed restored only for such owners passed them."""
    runtime, module = runtime_and_strategy(tmp_path)
    rpc = TraderRpc()
    rpc.rows[11] = [_nasdaq(11)]
    runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: rpc)
    entry = dict(name='review', module=str(module), class_name='V1', bar_size='1 min', conids=[11],
                 historical_days_prior=0)
    (tmp_path / 'strategy_runtime.yaml').write_text(yaml.safe_dump({'strategies': [entry]}))
    runtime._config_mtime = 0.0
    return runtime, rpc


class TestTheExitFeedOfAHoldingWhoseStrategyIsStillDeployed:
    """A strategy's own subscription covers the instruments it declares TODAY. A
    holding it opened on an instrument it has since stopped watching (an edited
    ``conids:``, a universe that lost a member) has no subscription to ride on:
    its bars come back through the same request as an orphan's, or not at all."""

    def test_a_holding_on_an_instrument_its_strategy_no_longer_watches_gets_its_feed(
            self, reconciling_with_the_owner_deployed):
        runtime, rpc = reconciling_with_the_owner_deployed
        rpc.rows[22] = [_nasdaq(22)]
        runtime._managed_contexts = {('review', 22): object()}

        runtime._reconcile_sync()
        runtime._reconcile_sync()

        assert runtime.get_strategy('review') is not None and runtime.get_strategy('review').conids == [11]
        assert rpc.published == [11, 22], 'its own subscription, then the feed of what it still holds - once each'
        assert runtime._published_conids == {11, 22}

    @pytest.mark.parametrize('state', EVERY_STATE, ids=lambda state: state.name)
    def test_whatever_state_the_deployed_strategy_is_in(self, reconciling_with_the_owner_deployed, state):
        runtime, rpc = reconciling_with_the_owner_deployed
        rpc.rows[22] = [_nasdaq(22)]
        runtime._reconcile_sync()                        # 'review' is deployed on 11 from here on
        runtime.get_strategy('review').state = state
        runtime._managed_contexts = {('review', 22): object()}
        runtime._reconcile_sync()
        assert rpc.published == [11, 22] and 22 in runtime._published_conids

    def test_a_holding_on_an_instrument_its_strategy_watches_is_not_requested_twice(
            self, reconciling_with_the_owner_deployed):
        runtime, rpc = reconciling_with_the_owner_deployed
        runtime._managed_contexts = {('review', 11): object()}
        runtime._reconcile_sync()
        runtime._reconcile_sync()
        assert rpc.published == [11] and runtime._published_conids == {11}

    def test_the_exact_row_rule_holds_for_a_deployed_owner_too(self, reconciling_with_the_owner_deployed, caplog):
        runtime, rpc = reconciling_with_the_owner_deployed
        rpc.rows[22] = [_nasdaq(999)]
        runtime._managed_contexts = {('review', 22): object()}
        with caplog.at_level(logging.ERROR):
            runtime._reconcile_sync()
        assert rpc.published == [11] and runtime._published_conids == {11}
        assert 'could not restore exit feed for review conId 22' in caplog.text

    def test_a_strategy_subscription_that_times_out_does_not_cost_a_holding_its_feed(
            self, reconciling_with_the_owner_deployed):
        """The trader does not answer for the strategy's own instrument in this
        pass. The holdings' feeds are requested all the same, in the same pass."""
        runtime, rpc = reconciling_with_the_owner_deployed
        rpc.failing.add(11)
        rpc.rows[22] = [_nasdaq(22)]
        runtime._managed_contexts = {('review', 22): object(), ('gone', 7): object()}
        rpc.rows[7] = [_nasdaq(7)]

        runtime._reconcile_sync()

        assert rpc.published == [22, 7] and runtime._published_conids == {22, 7}
        rpc.failing.clear()                              # the trader answers again
        runtime._reconcile_sync()
        assert rpc.published == [22, 7, 11]


# ---------------------------------------------------------------------------
# For ALL holdings, strategy states and tick sequences.
# ---------------------------------------------------------------------------

# One recorded exit policy per (owner, instrument): a holding that is closed and
# opened again within one management cycle keeps the interval it was recorded with.
POLICIES = {
    ('alpha', 11): (60.0, 'America/New_York'),          # alpha is deployed on one-minute bars of 11
    ('alpha', 22): (60.0, 'America/New_York'),          # ...and holds 22, which it no longer watches
    ('ghost', 11): (300.0, 'Australia/Sydney'),         # ghost is in nobody's configuration
    ('ghost', 22): (60.0, 'Asia/Hong_Kong'),
}
INTERVALS = sorted({seconds for seconds, _ in POLICIES.values()})


class HeldBarDelivery(RuleBasedStateMachine):
    """A model of what completed and who held what, beside the real runtime.

    After every tick: a bar that has just completed on an instrument is reported
    to every holding on that instrument that the runtime knows how to serve -
    once, as the latest completed bar of the holding's own interval, stamped on
    the holding's session clock - and to nobody else.
    """

    def __init__(self):
        super().__init__()
        self.directory = Path(tempfile.mkdtemp(prefix='wp13-held-bars-'))
        self.clock = T('14:00:00')
        self.generation = 0
        self._start_service(with_alpha=True)

    def teardown(self):
        DuckDBConnection._instances.clear()
        shutil.rmtree(self.directory, ignore_errors=True)

    def _start_service(self, with_alpha):
        """A fresh process: no ticks, no bars, no watermarks. Holdings are the
        executor's durable records and survive it."""
        holdings = getattr(getattr(self, 'executor', None), 'holdings', {})
        self.generation += 1
        self.runtime = _dispatching_runtime(self.directory / f'process-{self.generation}')
        self.executor = self.runtime.auto_executor
        self.executor.holdings = dict(holdings)
        self.alpha = _deploy(self.runtime, 'alpha', [11]) if with_alpha else None
        self.ticks = {11: [], 22: []}
        self.completed = {}               # (conid, seconds) -> the latest completed bar, by the model
        self.reported = {}                # (owner, conid) -> bar instants reported in this process
        self.picked_up = set()            # holdings the management loop has seen in this process

    # -- the model's own arithmetic -----------------------------------------

    def _completed_bars(self, conid, seconds):
        width = pd.Timedelta(seconds=seconds)
        stamps = self.ticks[conid]
        if not stamps:
            return []
        forming = stamps[-1].floor(width)
        return sorted({stamp.floor(width) for stamp in stamps if stamp.floor(width) < forming})

    def _served(self, owner, conid):
        """Whether the holding must be told about its bars, by the MODEL's own
        account and not the runtime's: the management loop has run with the
        holding open (in this process), or the holding's strategy is deployed on
        the instrument. Asking the runtime whom it serves would let a runtime
        that serves nobody pass."""
        if (owner, conid) in self.picked_up:
            return True
        return owner == 'alpha' and self.alpha is not None and conid in self.alpha.conids

    # -- what happens ---------------------------------------------------------

    # Hypothesis enables a random subset of a machine's rules for each example,
    # and a subset without ticks reports no bars at all. So there is ONE rule and
    # the event is drawn inside it, weighted towards trading.
    EVENTS = (['the market trades'] * 8 + ['a holding is opened'] * 3 + ['the management loop runs'] * 3
              + ['the strategy changes state'] * 2
              + ['a holding is closed', 'the strategy is retired', 'the service restarts'])

    @rule(what=st.sampled_from(EVENTS), data=st.data())
    def something_happens(self, what, data):
        getattr(self, what.replace(' ', '_'))(data)

    def the_market_trades(self, data):
        conid = data.draw(st.sampled_from([11, 22]))
        for seconds in data.draw(st.lists(st.integers(min_value=5, max_value=200), min_size=1, max_size=6)):
            self._tick(conid, seconds)

    def _tick(self, conid, seconds):
        self.clock += pd.Timedelta(seconds=seconds)
        self.ticks[conid].append(self.clock)
        holdings = {key: dict(value) for key, value in self.executor.holdings.items() if key[1] == conid}
        served = {key: self._served(*key) for key in holdings}
        before = len(self.executor.bars)

        _feed(self.runtime, conid, self.clock, price=100.0 + conid)

        told = self.executor.bars[before:]
        assert all(bar.conid == conid for bar in told), 'a tick reported a bar of another instrument'
        assert all((bar.strategy, bar.conid) in holdings for bar in told), 'a bar was reported for no holding'
        for key, holding in holdings.items():
            bars = self._completed_bars(conid, holding['seconds'])
            latest = bars[-1] if bars else None
            just_completed = latest is not None and latest != self.completed.get((conid, holding['seconds']))
            mine = [bar for bar in told if (bar.strategy, bar.conid) == key]
            assert len(mine) <= 1, f'{key} was told about {len(mine)} bars on one tick'
            if just_completed and served[key]:
                assert mine, f'bar {latest} completed while {key} was held and nobody reported it'
            for bar in mine:
                event(f'a bar was reported to a holding whose strategy is '
                      f'{self.alpha.state.name if key[0] == "alpha" and self.alpha else "not deployed"}')
                assert bar.bar_ts == latest, f'{key} was told {bar.bar_ts}, the latest completed bar is {latest}'
                assert str(bar.bar_ts.tz) == holding['tz'], 'not the session clock recorded with the holding'
                entry = pd.Timestamp(holding['entry'])
                entry = entry.tz_localize('UTC') if entry.tz is None else entry.tz_convert('UTC')
                assert bar.entry == entry
                assert list(bar.observed) == [stamp for stamp in bars if stamp > entry]
                assert bar.bars_held == len(bar.observed)
                reported = self.reported.setdefault(key, [])
                assert bar.bar_ts not in reported, f'{key} was told about {bar.bar_ts} twice'
                assert not reported or bar.bar_ts > reported[-1]
                reported.append(bar.bar_ts)
        for seconds in INTERVALS:
            bars = self._completed_bars(conid, seconds)
            self.completed[(conid, seconds)] = bars[-1] if bars else None

    def a_holding_is_opened(self, data):
        key = data.draw(st.sampled_from(sorted(POLICIES)))
        if key in self.executor.holdings:
            return
        seconds, session_tz = POLICIES[key]
        width = pd.Timedelta(seconds=seconds)
        entry = self.clock.floor(width) - data.draw(st.integers(min_value=0, max_value=3)) * width
        self.executor.hold(*key, entry=entry.tz_localize(None) if data.draw(st.booleans()) else entry,
                           seconds=seconds, session_tz=session_tz)

    def a_holding_is_closed(self, data):
        self.executor.release(*data.draw(st.sampled_from(sorted(POLICIES))))

    def the_management_loop_runs(self, data):
        self.runtime._refresh_management_contexts()
        self.picked_up = set(self.executor.holdings)

    def _deployed(self):
        return self.alpha is not None and self.alpha in self.runtime.strategy_implementations

    def the_strategy_changes_state(self, data):
        if self._deployed():
            self.alpha.state = data.draw(st.sampled_from(EVERY_STATE))

    def the_strategy_is_retired(self, data):
        if self._deployed():
            self.runtime._retire_strategy(self.alpha)

    def the_service_restarts(self, data):
        self._start_service(with_alpha=data.draw(st.booleans()))


TestForAllHoldingsStatesAndTicks = HeldBarDelivery.TestCase
TestForAllHoldingsStatesAndTicks.settings = settings(
    max_examples=40, stateful_step_count=40, deadline=None, suppress_health_check=list(HealthCheck))
