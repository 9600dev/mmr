"""Every attributed holding has its own exit feed and its own history backfill (decision 58, first half; D74).

A holding's time exit is evaluated on the bars of its instrument: it goes out
only while that feed ticks, and ``max_hold_bars`` counts the bars that were in
a frame before its first live bar was reported. Until this unit the feed was
asked for the managed CONTEXTS alone - a holding whose interval and session
are recorded nowhere and whose strategy is not loaded has none - by the
reconcile pass alone, and not at all in a pass whose configuration could not
be reloaded; and no history was ever backfilled for a holding by itself. Such
a holding rode on whichever loaded strategy happened to subscribe its
instrument (tests/test_runtime_conid_exits.py states what that cost each
shape of a repair of BUG-22).

This file holds the rules at the functions that decide them, over the harness
of tests/test_runtime_managed_dispatch.py (the real ``_reconcile_sync``,
``_refresh_management_contexts``, ``_backfill_targets`` and
``get_historical_data``; the executor is a recorder). What reaches the broker,
on the old tree and on this one, is tests/test_runtime_holding_feeds_exits.py.

What is NOT changed, and pinned here as well: where a holding's exit POLICY
comes from. A holding with no recorded interval or session takes them from the
strategy loaded under its name; with none loaded its time exits are deferred
(the owner's, D.N15).
"""
import asyncio
import logging
import os
from types import SimpleNamespace

import pandas as pd
import pytest

from test_runtime_managed_dispatch import (  # noqa: F401  (reconciling, runtime: fixtures)
    RecordingExecutor, T, _deploy, _nasdaq, reconciling, runtime)
from trader.objects import BarSize

MIN1 = BarSize.Mins1
ENTRY = T('13:59')                                       # 2026-09-08: the holding is months old


def _age_days():
    """The window a holding's context is given: the days since its entry plus two."""
    return int(max(1, (pd.Timestamp.now(tz='UTC') - ENTRY).days + 2))


def _hold(runtime, name, conid, policy=True):
    """The executor attributes a holding to ``name``. Without ``policy`` its bar
    interval and session are recorded nowhere (adopted, or older than recorded
    policies): no managed context can be built for it unless ``name`` is loaded."""
    if not isinstance(getattr(runtime, 'auto_executor', None), RecordingExecutor):
        runtime.auto_executor = RecordingExecutor()
    for attribute, empty in (('_hist_bars', {}), ('storage', None), ('universe_accessor', None)):
        runtime.__dict__.setdefault(attribute, empty)    # what a context is built from, on a bare runtime
    if policy:
        runtime.auto_executor.hold(name, conid, entry=ENTRY)
    else:
        runtime.auto_executor.hold(name, conid, entry=ENTRY, seconds=None, session_tz=None)
    runtime._refresh_management_contexts()               # what the one-second management loop does


def _the_file_cannot_be_reloaded(runtime):
    """The operator saves a strategy_runtime.yaml that is not YAML: every reload fails from here on."""
    with open(runtime.strategy_config_file, 'w') as config:
        config.write('strategies: [\n')
    stamp = os.path.getmtime(runtime.strategy_config_file) + 100
    os.utime(runtime.strategy_config_file, (stamp, stamp))


# ---------------------------------------------------------------------------
# Rule 1. The feed: every attributed holding, context or not, in every pass.
# ---------------------------------------------------------------------------

class TestTheExitFeedOfEveryAttributedHolding:
    def test_a_holding_no_context_can_be_built_for_is_asked_for_once(self, reconciling):
        """Adopted, its strategy not loaded: 'time exits are deferred', and no
        managed context. Its feed is asked for all the same - a deployment
        retired in this process still evaluates its exit on every bar, and the
        strategy may be loaded again. (Before: never asked.)"""
        runtime, rpc = reconciling
        rpc.rows[8] = [_nasdaq(8)]
        _hold(runtime, 'gone', 8, policy=False)
        assert runtime._managed_contexts == {}

        runtime._reconcile_sync()
        runtime._reconcile_sync()

        assert rpc.published == [8] and rpc.asked == [8]
        assert 8 in runtime._published_conids

    def test_it_is_the_exact_catalogue_row_or_nothing_and_that_is_said_once(self, reconciling, caplog):
        """The catalogue answers the holding's conId with another listing's row:
        nothing is published in its place. It is asked about again in every
        pass and said once, not once a pass with a traceback."""
        runtime, rpc = reconciling
        rpc.rows[8] = [_nasdaq(999)]
        _hold(runtime, 'gone', 8, policy=False)

        with caplog.at_level(logging.ERROR):
            for _ in range(3):
                runtime._reconcile_sync()

        assert rpc.published == [] and runtime._published_conids == set()
        assert rpc.asked == [8, 8, 8], 'tried again at every pass'
        said = [record for record in caplog.records if 'could not restore exit feed for gone conId 8' in record.message]
        assert len(said) == 1 and said[0].levelno == logging.ERROR and said[0].exc_info is None, caplog.text
        assert 'no exact contract for managed conId 8' in said[0].message

        rpc.rows[8] = [_nasdaq(999), _nasdaq(8)]         # the row is there now, behind another
        runtime._reconcile_sync()
        assert rpc.published == [8]

    def test_another_cause_and_a_later_outage_are_each_said(self, reconciling, caplog):
        runtime, rpc = reconciling
        _hold(runtime, 'gone', 8, policy=False)
        with caplog.at_level(logging.ERROR):
            runtime._reconcile_sync()                    # no row at all
            rpc.failing.add(8)
            runtime._reconcile_sync()                    # the trader does not answer: another cause
            runtime._reconcile_sync()
            rpc.failing.clear()
            rpc.rows[8] = [_nasdaq(8)]
            runtime._reconcile_sync()                    # asked for
            rpc.boot_id, rpc.rows[8] = 'boot-2', []      # a new trader process, and the row is gone again
            runtime._reconcile_sync()
            runtime._reconcile_sync()
        causes = [record.message.split('conId 8: ')[1].split(' (said')[0] for record in caplog.records
                  if 'could not restore exit feed for gone conId 8' in record.message]
        assert causes == ['ValueError: no exact contract for managed conId 8',
                          'TimeoutError: trader_service did not answer',
                          'ValueError: no exact contract for managed conId 8'], caplog.text

    def test_one_holding_that_cannot_be_asked_for_does_not_stop_the_next(self, reconciling):
        runtime, rpc = reconciling
        rpc.failing.add(7)
        rpc.rows[8] = [_nasdaq(8)]
        _hold(runtime, 'gone', 7, policy=False)
        _hold(runtime, 'gone', 8, policy=False)
        runtime._reconcile_sync()
        assert rpc.published == [8] and runtime._published_conids == {8}

    def test_a_reload_that_fails_does_not_cost_a_holding_its_feed(self, reconciling):
        """Before: a pass whose configuration could not be reloaded returned
        before any feed was asked for, in every pass until the file was
        repaired."""
        runtime, rpc = reconciling
        rpc.rows[8] = [_nasdaq(8)]
        _hold(runtime, 'gone', 8)
        _the_file_cannot_be_reloaded(runtime)

        runtime._reconcile_sync()

        assert rpc.published == [8]

    def test_after_a_trader_restart_during_a_reload_that_fails_the_new_trader_is_asked(self, reconciling):
        """The restart check comes first: what the old trader process published
        is forgotten, then the holding's feed is asked of the new one."""
        runtime, rpc = reconciling
        rpc.rows[8] = [_nasdaq(8)]
        _hold(runtime, 'gone', 8)
        runtime._reconcile_sync()
        assert rpc.published == [8]
        _the_file_cannot_be_reloaded(runtime)

        rpc.boot_id = 'boot-2'
        runtime._reconcile_sync()
        runtime._reconcile_sync()

        assert rpc.published == [8, 8], 'once per trader process'

    @pytest.mark.parametrize('policy', [True, False], ids=['policy recorded', 'no recorded policy'])
    @pytest.mark.parametrize('owner', ['loaded', 'not loaded'])
    @pytest.mark.parametrize('reload', ['clean', 'fails'])
    @pytest.mark.parametrize('trader', ['the same trader', 'a restarted trader'])
    def test_every_holding_is_asked_for_exactly_once_per_trader_process(self, reconciling, policy, owner, reload,
                                                                         trader):
        """(policy recorded or not) x (its strategy loaded or not) x (the reload
        is clean or fails) x (the trader restarted or not): after the event and
        two passes the holding's conId was asked for once per trader process -
        and a context exists exactly where its policy has a source."""
        runtime, rpc = reconciling
        rpc.rows[8], rpc.rows[11] = [_nasdaq(8)], [_nasdaq(11)]
        runtime.strategy_implementations, runtime._retired_strategies = [], []
        if owner == 'loaded':
            _deploy(runtime, 'owner', [11])              # loaded, and it does not watch the holding's instrument
        _hold(runtime, 'owner', 8, policy=policy)
        assert (('owner', 8) in runtime._managed_contexts) == (policy or owner == 'loaded')
        runtime._reconcile_sync()
        before = rpc.published.count(8)

        if reload == 'fails':
            _the_file_cannot_be_reloaded(runtime)
        if trader == 'a restarted trader':
            rpc.boot_id = 'boot-2'
        runtime._reconcile_sync()
        runtime._reconcile_sync()

        assert before == 1
        assert rpc.published.count(8) == (2 if trader == 'a restarted trader' else 1), rpc.published


# ---------------------------------------------------------------------------
# Rule 3. Where the exit POLICY comes from is unchanged.
# ---------------------------------------------------------------------------

def test_a_holding_with_no_recorded_policy_and_no_loaded_strategy_is_fed_and_still_deferred(reconciling, caplog):
    """The feed is the holding's own; the interval and the session its rule is
    evaluated on are not invented: no context, no bar reported, the ERROR as
    before. (A default - one minute, UTC - would execute a real reduction at
    the wrong time.)"""
    runtime, rpc = reconciling
    rpc.rows[8] = [_nasdaq(8)]
    runtime._contracts, runtime._live_bar_buffers, runtime._frame_cache = {}, {}, {}
    with caplog.at_level(logging.ERROR):
        _hold(runtime, 'gone', 8, policy=False)
        runtime._reconcile_sync()
    assert rpc.published == [8]
    assert runtime._managed_contexts == {} and runtime.auto_executor.bars == []
    assert caplog.text.count('time exits are deferred') == 1


# ---------------------------------------------------------------------------
# Rule 2. The backfill: every managed context is a target, first, for its own
# window - and never widens a fetch a strategy's dispatch is held for.
# ---------------------------------------------------------------------------

def _named(targets):
    return [(strategy.name, conid, strategy.historical_days_prior) for strategy, conid, _ in targets]


class _History:
    """``_fetch_history_with_resume`` as a recorder: (conId, bar size, days) of every fetch."""

    def __init__(self, runtime):
        self.fetched = []
        self.failing = set()
        runtime._fetch_history_with_resume = self.fetch
        runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: SimpleNamespace(
            resolve_symbol=lambda conid: [SimpleNamespace(conId=conid, symbol=f'S{conid}')]))

    async def fetch(self, security, bar_size, historical_days, strategy_name):
        self.fetched.append((security.conId, bar_size, historical_days))
        if security.conId in self.failing:
            raise RuntimeError('the store did not take the bars')


class TestTheHistoryBackfillOfAManagedContext:
    def test_the_contexts_are_targets_and_they_come_first(self, runtime):
        """A listing that only a context names must not be the last history
        fetched: the bars of a downtime count only if they are in a frame
        before the first live bar is reported."""
        _deploy(runtime, 'alpha', [11, 12])
        _hold(runtime, 'gone', 77)
        assert _named(runtime._backfill_targets()) == [('gone', 77, _age_days()), ('alpha', 11, 0), ('alpha', 12, 0)]

    def test_planning_for_the_strategies_passed_in_is_unchanged(self, runtime):
        """``_mark_backfill_pending`` and the late-strategy planning ask for the
        targets of the strategies they name, and get those."""
        alpha = _deploy(runtime, 'alpha', [11, 12])
        _hold(runtime, 'gone', 77)
        assert _named(runtime._backfill_targets([alpha])) == [('alpha', 11, 0), ('alpha', 12, 0)]
        assert _named(runtime._backfill_targets([])) == []

    def test_a_context_does_not_widen_the_fetch_its_strategys_dispatch_is_held_for(self, runtime):
        """The holding is months older than the window its strategy declares.
        The strategy's own SELL is held until the key's fetch has finished: it
        waits for the strategy's window, as before, and not for the holding's."""
        alpha = _deploy(runtime, 'alpha', [11])
        _hold(runtime, 'alpha', 11)
        history = _History(runtime)

        targets = runtime._backfill_targets()
        assert [strategy for strategy, _, _ in targets] == [alpha], 'the strategy is the key\'s only target'
        asyncio.run(runtime.get_historical_data())

        assert history.fetched == [(11, MIN1, 1)], 'the strategy\'s own window'
        assert not runtime._backfill_due(11, MIN1, days=1), 'and its hold is released'

    def test_the_holdings_own_window_is_fetched_once_after_that_hold_was_released(self, runtime):
        alpha = _deploy(runtime, 'alpha', [11])
        _hold(runtime, 'alpha', 11)
        history = _History(runtime)
        asyncio.run(runtime.get_historical_data())       # the startup pass
        runtime._backfill_serving = runtime._backfill_startup_done = True

        runtime._refresh_management_contexts()           # the management loop, a second later
        pending, failures, done = runtime._backfill_state()
        assert pending == {(11, MIN1)} and (11, MIN1) not in done
        assert not runtime._backfill_due(11, MIN1, days=1), 'the strategy is not held for the holding\'s window'
        assert _named(runtime._backfill_targets()) == [('alpha', 11, _age_days()), ('alpha', 11, 0)]
        asyncio.run(runtime.get_historical_data())       # the reconcile loop's pass

        assert history.fetched == [(11, MIN1, 1), (11, MIN1, _age_days())]
        assert not pending and (11, MIN1) in done and not failures
        runtime._refresh_management_contexts()
        runtime._refresh_management_contexts()
        assert not pending and (11, MIN1) in done, 'once per holding, not once a pass'
        assert alpha in runtime.strategies[11]

    def test_a_listing_only_a_context_names_is_fetched_with_the_contexts_window(self, runtime):
        _deploy(runtime, 'alpha', [11])
        _hold(runtime, 'gone', 77)
        history = _History(runtime)

        asyncio.run(runtime.get_historical_data())

        assert history.fetched == [(77, MIN1, _age_days()), (11, MIN1, 1)]
        pending, failures, done = runtime._backfill_state()
        assert done == {(77, MIN1), (11, MIN1)} and not pending and not failures

    def test_a_contexts_fetch_that_fails_is_the_bounded_retrys(self, runtime):
        _hold(runtime, 'gone', 77)
        history = _History(runtime)
        history.failing.add(77)

        asyncio.run(runtime.get_historical_data())
        for _ in range(5):                               # the reconcile loop's retry passes
            asyncio.run(runtime.get_historical_data(retry_failed=True))

        assert history.fetched == [(77, MIN1, _age_days())] * 3, 'three attempts in all, then it gives up'
        assert runtime._backfill_status()['failed'][0]['gave_up'] is True

    def test_a_context_is_no_target_where_a_strategy_is_subscribed_under_another_key(self, runtime):
        """BUG-22 as it stands: a strategy subscribed to the listing that
        answers a conId written in quotes is fetched under the quoted key and
        asks its dispatch hold about the listing's own. A key of the context's
        would hold that strategy's bars for a fetch it does not wait for
        today; the listing's history is the strategy's fetch, as before."""
        alpha = _deploy(runtime, 'alpha', ['4391'])
        runtime.strategies = {77: [alpha]}               # the listing whose ticker is 4391
        _hold(runtime, 'alpha', 77)
        assert _named(runtime._backfill_targets()) == [('alpha', '4391', 0)]

        runtime._backfill_serving = True
        runtime.auto_executor.release('alpha', 77)
        runtime._refresh_management_contexts()
        _hold(runtime, 'alpha', 77)                      # and one that appears while the service runs
        assert runtime._backfill_state()[0] == set()
        assert not runtime._backfill_due(77, MIN1, days=5)


class TestAContextThatAppearsWhileTheServiceRuns:
    """Planned like a strategy deployed later: pending, and fetched by the
    reconcile loop's pass - where nobody else is fetched for its key."""

    def test_its_key_is_planned(self, runtime):
        runtime._backfill_serving = True
        _hold(runtime, 'gone', 77)
        assert runtime._backfill_state()[0] == {(77, MIN1)}
        history = _History(runtime)
        asyncio.run(runtime.get_historical_data())
        assert history.fetched == [(77, MIN1, _age_days())]

    def test_not_before_a_backfill_service_is_running(self, runtime):
        _hold(runtime, 'gone', 77)
        assert runtime._backfill_state()[0] == set()

    @pytest.mark.parametrize('ledger', ['done', 'failed'])
    def test_not_a_key_that_was_fetched_or_that_the_bounded_retry_owns(self, runtime, ledger):
        runtime._backfill_serving = True
        pending, failures, done = runtime._backfill_state()
        if ledger == 'done':
            done.add((77, MIN1))
            runtime._backfill_days = {(77, MIN1): 400}
        else:
            failures[(77, MIN1)] = {'attempts': 1}
        _hold(runtime, 'gone', 77)
        assert pending == set() and ((77, MIN1) in done) == (ledger == 'done')

    def test_a_context_that_was_there_is_not_planned_again(self, runtime):
        _hold(runtime, 'gone', 77)                       # before the service plans anything
        runtime._backfill_serving = True
        runtime._refresh_management_contexts()
        assert runtime._backfill_state()[0] == set()
