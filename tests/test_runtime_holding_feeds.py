"""Every attributed holding has its own exit feed (decision 58, first half; D74, rule 1).

A holding's time exit is evaluated on the bars of its instrument: it goes out
only while that feed ticks. Until this unit the feed was asked for the managed
CONTEXTS alone - a holding whose interval and session are recorded nowhere and
whose strategy is not loaded has none - by the reconcile pass alone, and not
at all in a pass whose configuration could not be reloaded. Such a holding
rode on whichever loaded strategy happened to subscribe its instrument
(tests/test_runtime_conid_exits.py states what that cost each shape of a
repair of BUG-22).

This file holds the rules at the functions that decide them, over the harness
of tests/test_runtime_managed_dispatch.py (the real ``_reconcile_sync``,
``_refresh_management_contexts``, ``_backfill_targets`` and
``get_historical_data``; the executor is a recorder). What reaches the broker,
on the old tree and on this one, is tests/test_runtime_holding_feeds_exits.py.

What is NOT changed, and pinned here as well:

  - where a holding's exit POLICY comes from. A holding with no recorded
    interval or session takes them from the strategy loaded under its name;
    with none loaded its time exits are deferred (the owner's, D.N15);
  - the history backfill (rule 2 of D74: NOT built, handed back). It is the
    loaded strategies' alone, as before: a holding adds no fetch and plans no
    key. Built as the brief describes it, a holding's fetch stood in front of
    a loaded strategy's own - whose bars are held until its key is fetched -
    and that strategy's own SELL went out later than on the old tree (the
    last test of this file has the measurements).
"""
import asyncio
import logging
import os
from types import SimpleNamespace

import pytest

from test_runtime_managed_dispatch import (  # noqa: F401  (reconciling, runtime: fixtures)
    RecordingExecutor, T, _deploy, _nasdaq, reconciling, runtime)
from trader.objects import BarSize

ENTRY = T('13:59')                                       # 2026-09-08: the holding is months old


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

    def test_a_list_of_holdings_that_cannot_be_read_costs_no_context_its_feed(self, reconciling, caplog):
        """Nothing is taken away: the executor's list of holdings cannot be
        read in this pass (its store is busy), and the holding a managed
        context exists for is asked for all the same, as it was before the
        list was read at all. Said once per cause, and the pass goes on."""
        runtime, rpc = reconciling
        rpc.rows[8] = [_nasdaq(8)]
        _hold(runtime, 'gone', 8)
        assert ('gone', 8) in runtime._managed_contexts

        def unreadable():
            raise RuntimeError('the intent store is locked')
        runtime.auto_executor.managed_positions = unreadable
        with caplog.at_level(logging.ERROR):
            runtime._reconcile_sync()
            runtime._reconcile_sync()

        assert rpc.published == [8]
        said = [record for record in caplog.records
                if 'could not read the attributed holdings' in record.message]
        assert len(said) == 1 and 'RuntimeError: the intent store is locked' in said[0].message, caplog.text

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
# Rule 2 is not built: the history backfill is the loaded strategies' alone.
# ---------------------------------------------------------------------------

def test_a_holding_adds_no_history_fetch_and_plans_no_backfill_key(runtime):
    """The boundary of this unit, recorded and not endorsed: decision 58 also
    gives every holding its own history backfill, and that half is handed
    back. The backfill is ONE serial lane - the startup pass, then one
    background task - and a loaded strategy that declares history has its
    bars, and so its own SELL, held until its own key was fetched. Measured
    through the real runtime and executor with the holdings' contexts as
    targets of that lane (120 s per IB request):

      - the contexts first, as the brief has it: a loaded strategy's SELL at a
        start went out at second 370 where the old tree sent it at second 250,
        behind the fetch of another holding's instrument that nobody declares;
      - a holding's wider window planned after the startup pass: the bounded
        retry of ANOTHER strategy's failed fetch waited for it, and that
        strategy's SELL went out at second 560 where the old tree sent it at
        second 410.

    No sentence of the decision accepts a later exit. So here: a holding on a
    listing nobody declares ('gone', 77) and a holding months older than the
    window its loaded strategy declares ('alpha', 11) change neither what the
    startup pass fetches nor what is pending afterwards. A unit that builds
    the holding's own backfill revises this test and states those seconds."""
    alpha = _deploy(runtime, 'alpha', [11])
    _hold(runtime, 'gone', 77)
    _hold(runtime, 'alpha', 11)
    assert set(runtime._managed_contexts) == {('gone', 77), ('alpha', 11)}
    fetched = []

    async def fetch(security, bar_size, historical_days, strategy_name):
        fetched.append((security.conId, bar_size, historical_days, strategy_name))
    runtime._fetch_history_with_resume = fetch
    runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: SimpleNamespace(
        resolve_symbol=lambda conid: [SimpleNamespace(conId=conid, symbol=f'S{conid}')]))

    assert [(strategy, conid) for strategy, conid, _ in runtime._backfill_targets()] == [(alpha, 11)]
    asyncio.run(runtime.get_historical_data())           # the startup pass
    assert fetched == [(11, BarSize.Mins1, 1, 'alpha')], 'the strategy\'s instrument, with the strategy\'s window'

    runtime._backfill_serving = runtime._backfill_startup_done = True
    runtime._refresh_management_contexts()               # the management loop, a second later
    _hold(runtime, 'gone', 78)                           # and a holding that appears while the service runs
    pending, failures, done = runtime._backfill_state()
    assert not pending and not failures and done == {(11, BarSize.Mins1)}, 'nothing takes the one backfill task'
