"""Tests for the heartbeat pulse / runtime_status snapshot (Cluster A1/A3).

Covers the pure builders that feed the strategy_service pulse line and the
``runtime_status`` RPC, plus `mmr verify`'s roster assertion. These are the
pieces the LLM monitoring loop keys off — ``ticks_60s`` going to zero during
market hours is the escalate condition, so the counting/timezone math must
be exact.
"""
import datetime as dt
from types import SimpleNamespace

import pandas as pd
import pytest

from trader.strategy.strategy_runtime import (
    _age_seconds,
    _count_recent,
    _last_trade_age,
    build_runtime_status,
    format_pulse,
    quiet_and_unfollowed,
)
from trader.trading.strategy import StrategyState

NOW_UTC = pd.Timestamp('2026-07-16 15:00:00', tz='UTC')


def _strategy(name, state=StrategyState.RUNNING, auto_execute=True):
    return SimpleNamespace(
        name=name,
        state=state,
        _context=SimpleNamespace(auto_execute=auto_execute),
    )


def _stream(timestamps, tz='UTC'):
    idx = pd.DatetimeIndex(pd.to_datetime(timestamps))
    if tz is not None:
        idx = idx.tz_localize(tz)
    return pd.DataFrame({'close': range(len(idx))}, index=idx)


class TestCountRecent:
    def test_counts_only_window(self):
        df = _stream([
            '2026-07-16 14:58:00',   # 120s old — outside
            '2026-07-16 14:59:30',   # 30s old — inside
            '2026-07-16 14:59:59',   # 1s old — inside
        ])
        assert _count_recent(df.index, NOW_UTC, 60) == 2

    def test_naive_index_treated_as_utc(self):
        # _strategy_frame's convention: naive timestamps are UTC. A naive
        # index must NOT be compared against local wall clock (7h off on a
        # PDT host would zero the count during market hours).
        df = _stream(['2026-07-16 14:59:30'], tz=None)
        assert _count_recent(df.index, NOW_UTC, 60) == 1

    def test_empty_and_none(self):
        assert _count_recent(None, NOW_UTC, 60) == 0
        assert _count_recent(pd.DatetimeIndex([]), NOW_UTC, 60) == 0

    def test_all_stale(self):
        df = _stream(['2026-07-16 13:00:00'])
        assert _count_recent(df.index, NOW_UTC, 60) == 0


class TestAgeSeconds:
    def test_aware(self):
        assert _age_seconds(pd.Timestamp('2026-07-16 14:59:00', tz='UTC'), NOW_UTC) == 60

    def test_naive_treated_as_utc(self):
        assert _age_seconds(pd.Timestamp('2026-07-16 14:58:00'), NOW_UTC) == 120

    def test_garbage_returns_none(self):
        assert _age_seconds('not a timestamp', NOW_UTC) is None


class TestBuildRuntimeStatus:
    def test_full_snapshot(self):
        strategies = [
            _strategy('orb_googl'),
            _strategy('orb_bhp', state=StrategyState.DISABLED),
            _strategy('vwap_cat', auto_execute=False),
        ]
        streams = {
            208813719: _stream(['2026-07-16 14:59:30', '2026-07-16 14:59:45']),
            4036812: _stream(['2026-07-16 13:00:00']),          # stale
        }
        last_bar = {
            (208813719, 'orb_googl'): pd.Timestamp('2026-07-16 14:59:00', tz='UTC'),
            (208813719, 'vwap_cat'): pd.Timestamp('2026-07-16 14:55:00', tz='UTC'),
        }
        status = build_runtime_status(NOW_UTC, strategies, streams, last_bar, auto_exec_open=2)

        assert status['strategies_running'] == 2
        assert status['strategies_total'] == 3
        assert status['strategies']['orb_googl']['state_name'] == 'RUNNING'
        assert status['strategies']['orb_googl']['auto_execute'] is True
        assert status['strategies']['orb_bhp']['state_name'] == 'DISABLED'
        assert status['strategies']['vwap_cat']['auto_execute'] is False
        assert status['ticks_60s'] == {208813719: 2, 4036812: 0}
        # min age across strategies on the same conid: 60s (orb_googl) wins
        assert status['bar_age_s'] == {208813719: 60}
        assert status['auto_exec_open'] == 2

    def test_empty_runtime(self):
        status = build_runtime_status(NOW_UTC, [], {}, {}, auto_exec_open=0)
        assert status['strategies_running'] == 0
        assert status['strategies_total'] == 0
        assert status['ticks_60s'] == {}
        assert status['bar_age_s'] == {}

    def test_bogus_bar_ts_skipped(self):
        status = build_runtime_status(
            NOW_UTC, [], {}, {(123, 's'): 'garbage'}, auto_exec_open=0)
        assert status['bar_age_s'] == {}

    def test_strategy_without_context(self):
        s = SimpleNamespace(name='bare', state=StrategyState.RUNNING, _context=None)
        status = build_runtime_status(NOW_UTC, [s], {}, {}, auto_exec_open=0)
        assert status['strategies']['bare']['auto_execute'] is False


class TestFormatPulse:
    def test_greppable_line(self):
        status = build_runtime_status(
            NOW_UTC,
            [_strategy('orb_googl')],
            {208813719: _stream(['2026-07-16 14:59:30'])},
            {(208813719, 'orb_googl'): pd.Timestamp('2026-07-16 14:59:00', tz='UTC')},
            auto_exec_open=1,
        )
        line = format_pulse(status)
        assert line.startswith('pulse ')
        assert 'strategies=1/1' in line
        assert 'ticks_60s=[208813719:1]' in line
        assert 'bar_age_s=[208813719:60]' in line
        assert 'auto_exec_open=1' in line

    def test_empty_pulse_never_raises(self):
        assert format_pulse({}) == ('pulse strategies=0/0 ticks_60s=[] bar_age_s=[] '
                                   'trade_age_s=[] oos_bars=[] auto_exec_open=0')


HEALTHY_PULSE = ('pulse strategies=0/0 ticks_60s=[] bar_age_s=[] trade_age_s=[] oos_bars=[] auto_exec_open=0')
HEALTHY_EXECUTION = dict(managed_positions=2, unprotected_positions=0, unknown_intents=0, emergency_exit_intents=0,
                         stops_not_reported_by_broker=0, queue_depth=1, queue_oldest_seconds=2.7,
                         rejected_queue_items=4)


class TestTheExecutorsDangerSigns:
    """``runtime_status()`` counts the holdings without a stop, the intents nobody can place and
    how long work has waited for the executor's thread. The pulse and `mmr verify` said nothing
    of them: three unprotected holdings and a thread stuck for half an hour read as healthy
    (2026-12-22)."""

    SIGNS = [
        (dict(unprotected_positions=3), ' unprotected=3', 'WARN', '3 of 2 holding(s) have no protective stop on record'),
        (dict(unknown_intents=2), ' unknown_intents=2', 'WARN', '2 intent(s)'),
        (dict(emergency_exit_intents=1), ' emergency_exits=1', 'WARN', '1 exit(s)'),
        (dict(stops_not_reported_by_broker=1), ' stops_not_reported=1', 'WARN', '1 stop(s)'),
        (dict(queue_oldest_seconds=45.9), ' exec_queue_age=45s', 'WARN', '45s'),
        (dict(queue_oldest_seconds=1800.0), ' exec_queue_age=1800s', 'FAIL', '1800s'),
    ]

    @pytest.mark.parametrize('sign, word, verdict, said', SIGNS, ids=[word.strip() for _, word, _, _ in SIGNS])
    def test_each_is_a_word_at_the_end_of_the_pulse_and_a_row_of_verify(self, sign, word, verdict, said):
        from trader.mmr_cli import _executor_health_check
        status = {'execution': {**HEALTHY_EXECUTION, **sign}, 'refused_entries': {'orb': 'why'}}
        assert format_pulse(status) == HEALTHY_PULSE + ' refused=[orb]' + word
        row, detail = _executor_health_check(status)
        assert row == verdict and said in detail

    def test_what_the_runtime_gave_up_on_is_said_too(self):
        from trader.mmr_cli import _executor_health_check
        failed = [dict(conid=4391, gave_up=True), dict(conid=265598, gave_up=False)]
        status = {'history_backfill': {'failed': failed, 'pending': [265598]}, 'signal_audit_overflow': 7}
        assert format_pulse(status) == HEALTHY_PULSE + ' backfill_failed=[4391] audit_overflow=7'
        row, detail = _executor_health_check(status)
        assert row == 'WARN' and '4391' in detail and '7 signal(s)' in detail

    @pytest.mark.parametrize('status', [{}, {'execution': HEALTHY_EXECUTION}, {'execution': {}},
                                        {'execution': None, 'history_backfill': None}], ids=str)
    def test_a_healthy_service_or_an_older_one_says_nothing_new(self, status):
        from trader.mmr_cli import _executor_health_check
        assert format_pulse(status) == HEALTHY_PULSE
        assert _executor_health_check(status) is None

    def test_a_frozen_executor_is_said_once_by_its_own_word(self):
        """The counts are of another account's holdings then, and are not refreshed."""
        status = {'execution': {**HEALTHY_EXECUTION, 'unprotected_positions': 3},
                  'executor_account': {'state': 'frozen', 'marker': 'DUM000001'}}
        assert format_pulse(status) == HEALTHY_PULSE + ' executor=frozen:DUM000001'

    def test_a_worst_sign_beside_others_is_a_failure_that_names_them_all(self):
        from trader.mmr_cli import _executor_health_check
        row, detail = _executor_health_check({'execution': {
            **HEALTHY_EXECUTION, 'unprotected_positions': 1, 'queue_oldest_seconds': 600.0}})
        assert row == 'FAIL' and '600s' in detail and '1 of 2 holding(s)' in detail

    def test_verify_has_the_row(self, monkeypatch, tmp_path):
        import socket
        from unittest.mock import AsyncMock, Mock

        from trader import mmr_cli, sdk
        from trader.container import Container
        from trader.messaging import clientserver

        trader_side = Mock()
        trader_side.connect.return_value = trader_side
        trader_side.get_service_status.return_value = {'ib_connected': True, 'ib_upstream_connected': True}
        trader_side.ping_ib.return_value = {'ok': True, 'ib_server_time': 'test time'}
        trader_side.market_hours.return_value = []
        monkeypatch.setattr(sdk, 'MMR', Mock(return_value=trader_side))
        monkeypatch.setattr(Container, 'instance', staticmethod(lambda: SimpleNamespace(config=lambda: {})))
        monkeypatch.setattr(mmr_cli, '_strategy_config_path', lambda: tmp_path / 'absent.yaml')
        monkeypatch.setattr(socket, 'create_connection', Mock(side_effect=ConnectionRefusedError('test only')))

        def rows(runtime_status):
            service = SimpleNamespace(connect=AsyncMock(),
                                      rpc=lambda **kwargs: SimpleNamespace(runtime_status=lambda: runtime_status))
            monkeypatch.setattr(clientserver, 'RPCClient', lambda **kwargs: service)
            return {row['check']: row for row in mmr_cli._collect_stack_checks()}

        assert 'executor' not in rows({'execution': HEALTHY_EXECUTION})
        assert rows({'execution': {**HEALTHY_EXECUTION, 'unprotected_positions': 1}})['executor']['status'] == 'WARN'


class TestVerifyRosterCheck:
    def _runtime(self, states):
        return {
            'strategies': {n: {'state_name': s} for n, s in states.items()},
            'strategies_running': sum(1 for s in states.values() if s == 'RUNNING'),
        }

    def test_all_running_pass(self):
        from trader.mmr_cli import _verify_roster_check
        status, detail = _verify_roster_check(
            ['a', 'b'], self._runtime({'a': 'RUNNING', 'b': 'RUNNING'}))
        assert status == 'PASS'

    def test_some_stopped_warn_not_fail(self):
        # enabled-state persists in the DB, so a deliberately disabled
        # strategy still has auto_execute: true in the YAML — that must not
        # fail the whole verify.
        from trader.mmr_cli import _verify_roster_check
        status, detail = _verify_roster_check(
            ['a', 'b'], self._runtime({'a': 'RUNNING', 'b': 'DISABLED'}))
        assert status == 'WARN'
        assert 'b' in detail

    def test_missing_strategy_warn(self):
        from trader.mmr_cli import _verify_roster_check
        status, detail = _verify_roster_check(
            ['a', 'ghost'], self._runtime({'a': 'RUNNING'}))
        assert status == 'WARN'
        assert 'ghost' in detail

    def test_none_running_fail(self):
        from trader.mmr_cli import _verify_roster_check
        status, detail = _verify_roster_check(
            ['a', 'b'], self._runtime({'a': 'ERROR', 'b': 'DISABLED'}))
        assert status == 'FAIL'

    def test_expect_running_mismatch_fail(self):
        from trader.mmr_cli import _verify_roster_check
        status, detail = _verify_roster_check(
            ['a'], self._runtime({'a': 'RUNNING'}), expect_running=5)
        assert status == 'FAIL'
        assert 'expected 5' in detail


class TestAutoExecutorOpenCount:
    def test_open_count_tracks_view(self, tmp_path):
        from trader.strategy.auto_executor import AutoExecutor
        db = str(tmp_path / 'pulse_test.duckdb')
        ex = AutoExecutor(duckdb_path=db, paper_trading=True)
        assert ex.open_count() == 0
        ex.state.record_open('s1', 123, 10.0, pd.Timestamp('2026-07-16 14:00:00'),
                             proposal_id=1, close_by_time=None, max_hold_bars=None)
        ex._load_open_view()
        assert ex.open_count() == 1
        ex.state.record_close('s1', 123, 'CLOSED', 'test')
        ex._load_open_view()
        assert ex.open_count() == 0


class TestSessionBarTs:
    """Time-exit tz fix (found live 2026-07-20: a 15:45 ET close_by_time
    fired at 15:45 UTC — 11:45 ET — on its first live firing). Live UTC bars
    must convert to the strategy's session tz before .time() comparison so
    live matches the backtester's session-tz-aware frames."""

    def test_utc_bar_converts_to_et_by_default(self):
        from trader.strategy.strategy_runtime import _session_bar_ts
        bar = pd.Timestamp('2026-07-20 15:46:00', tz='UTC')   # 11:46 ET
        out = _session_bar_ts(bar, None)
        assert out.time() == dt.time(11, 46)

    def test_et_afternoon_reaches_close_by_time(self):
        from trader.strategy.strategy_runtime import _session_bar_ts
        bar = pd.Timestamp('2026-07-20 19:46:00', tz='UTC')   # 15:46 ET
        out = _session_bar_ts(bar, None)
        assert out.time() >= dt.time(15, 45)

    def test_session_tz_param_wins(self):
        from trader.strategy.strategy_runtime import _session_bar_ts
        bar = pd.Timestamp('2026-07-20 01:30:00', tz='UTC')   # 11:30 Sydney
        out = _session_bar_ts(bar, {'SESSION_TZ': 'Australia/Sydney'})
        assert out.time() == dt.time(11, 30)

    def test_naive_bar_treated_as_utc(self):
        from trader.strategy.strategy_runtime import _session_bar_ts
        bar = pd.Timestamp('2026-07-20 19:46:00')
        out = _session_bar_ts(bar, None)
        assert out.time() == dt.time(15, 46)

    def test_garbage_falls_back_to_raw(self):
        from trader.strategy.strategy_runtime import _session_bar_ts
        assert _session_bar_ts('not-a-ts', {'SESSION_TZ': 'Nope/Nowhere'}) == 'not-a-ts'

    def test_exit_fires_at_correct_wall_time_end_to_end(self):
        # The composed behavior: UTC bar -> session ts -> check_time_exit.
        from trader.strategy.auto_executor import check_time_exit
        from trader.strategy.strategy_runtime import _session_bar_ts
        flatten = dt.time(15, 45)
        morning = _session_bar_ts(pd.Timestamp('2026-07-20 15:46:00', tz='UTC'), None)
        afternoon = _session_bar_ts(pd.Timestamp('2026-07-20 19:46:00', tz='UTC'), None)
        assert check_time_exit(morning, 10, flatten, None) is None          # 11:46 ET: hold
        assert check_time_exit(afternoon, 10, flatten, None) is not None    # 15:46 ET: exit


# ---------------------------------------------------------------------------
# trade_age_s — the metric bar_age_s was being mistaken for
# ---------------------------------------------------------------------------

def _tick_stream(rows, tz='UTC'):
    """rows: [(timestamp, cumulative_volume), ...]"""
    idx = pd.DatetimeIndex(pd.to_datetime([r[0] for r in rows]))
    if tz is not None:
        idx = idx.tz_localize(tz)
    return pd.DataFrame({'close': [1.0] * len(rows),
                         'volume': [r[1] for r in rows]}, index=idx)


class TestLastTradeAge:
    """Observed live 2026-07-26: WDS's bar_age_s sat at 218,093s (correct —
    Friday's ASX close) until three out-of-hours QUOTE ticks at 11:45 on a
    Sunday dropped it to 263s. Nothing traded; the ASX was shut. normalize_ticker
    falls back to the bid/ask midpoint for close, so a quote-only tick forms a
    real-looking bar and resets bar_age_s. trade_age_s is what actually answers
    "when did this last trade".
    """

    def test_age_comes_from_the_last_volume_increase(self):
        s = _tick_stream([
            ('2026-07-16 14:50:00', 1000),
            ('2026-07-16 14:58:00', 1500),   # traded — 120s before NOW
            ('2026-07-16 14:59:30', 1500),   # quote only, volume unchanged
            ('2026-07-16 14:59:59', 1500),   # quote only
        ])
        assert _last_trade_age(s, NOW_UTC) == 120

    def test_quote_only_stream_reports_no_trade(self):
        """The exact live case: ticks arriving, cumulative volume flat. The
        answer must be 'no trade seen', not a fresh-looking number."""
        s = _tick_stream([
            ('2026-07-16 14:58:00', 900),
            ('2026-07-16 14:59:00', 900),
            ('2026-07-16 14:59:59', 900),
        ])
        assert _last_trade_age(s, NOW_UTC) is None

    def test_day_boundary_reset_is_not_a_trade(self):
        """The cumulative counter drops back toward zero at the session roll.
        That decrease is not a trade; the next increase after it is."""
        s = _tick_stream([
            ('2026-07-16 14:50:00', 50_000),
            ('2026-07-16 14:55:00', 10),      # counter reset — not a trade
            ('2026-07-16 14:58:00', 40),      # first real trade of the new day
            ('2026-07-16 14:59:00', 40),
        ])
        assert _last_trade_age(s, NOW_UTC) == 120

    def test_single_tick_cannot_establish_a_trade(self):
        assert _last_trade_age(_tick_stream([('2026-07-16 14:59:00', 100)]), NOW_UTC) is None

    def test_missing_or_malformed_stream_degrades_to_none(self):
        assert _last_trade_age(None, NOW_UTC) is None
        assert _last_trade_age(pd.DataFrame(), NOW_UTC) is None
        assert _last_trade_age(_stream(['2026-07-16 14:59:00']), NOW_UTC) is None  # no volume col

    def test_nan_volume_never_counts_as_a_trade(self):
        s = _tick_stream([
            ('2026-07-16 14:50:00', float('nan')),
            ('2026-07-16 14:59:00', float('nan')),
        ])
        assert _last_trade_age(s, NOW_UTC) is None


class TestPulseReportsBothAges:
    def _status(self, streams):
        return build_runtime_status(
            now_utc=NOW_UTC,
            strategies=[_strategy('s1')],
            streams=streams,
            last_dispatched_bar={(111, 's1'): pd.Timestamp('2026-07-16 14:59:00', tz='UTC')},
            auto_exec_open=0,
        )

    def test_a_quote_only_feed_shows_a_fresh_bar_and_no_trade(self):
        """The pair is the point. bar_age_s alone reads perfectly healthy here —
        which is exactly how a quotes-but-no-trades session outage hides."""
        status = self._status({111: _tick_stream([
            ('2026-07-16 14:58:00', 900),
            ('2026-07-16 14:59:00', 900),
        ])})
        assert status['bar_age_s'][111] == 60      # dispatch is moving...
        assert 111 not in status['trade_age_s']    # ...but nothing has traded
        assert 'trade_age_s=[]' in format_pulse(status)

    def test_a_trading_feed_reports_both(self):
        status = self._status({111: _tick_stream([
            ('2026-07-16 14:57:00', 900),
            ('2026-07-16 14:59:00', 950),
        ])})
        assert status['bar_age_s'][111] == 60
        assert status['trade_age_s'][111] == 60
        assert 'trade_age_s=[111:60]' in format_pulse(status)


class TestOosBarsCountsDistinctBars:
    """The session gate runs per TICK, and a refused bar sits at the frame tail
    until the next in-session bar completes — so before the dedupe, every
    arriving tick re-counted the same bar (WDS read oos_bars=230 pre-open for
    ~a dozen actual bars). The counter's job is 'how many bars did the gate
    eat', not 'how many ticks arrived while it was eating one'."""

    def _runtime(self):
        from trader.strategy.strategy_runtime import StrategyRuntime
        rt = object.__new__(StrategyRuntime)
        rt._oos_bars = {}
        rt._oos_logged = set()
        rt._oos_last = {}
        return rt

    def test_the_same_refused_bar_counts_once_across_many_ticks(self):
        rt = self._runtime()
        bar = pd.Timestamp('2026-07-26 23:59:00', tz='UTC')
        for _ in range(50):                     # 50 ticks, one refused bar
            rt._note_out_of_session(1111, bar)
        assert rt._oos_bars[1111] == 1

    def test_distinct_refused_bars_each_count(self):
        rt = self._runtime()
        for minute in (57, 58, 59):
            bar = pd.Timestamp(f'2026-07-26 23:{minute}:00', tz='UTC')
            for _ in range(10):
                rt._note_out_of_session(1111, bar)
        assert rt._oos_bars[1111] == 3

    def test_conids_do_not_share_dedup_state(self):
        rt = self._runtime()
        bar = pd.Timestamp('2026-07-26 23:59:00', tz='UTC')
        rt._note_out_of_session(1111, bar)
        rt._note_out_of_session(2222, bar)
        assert rt._oos_bars == {1111: 1, 2222: 1}


class TestQuietInstrumentsNobodyFollows:
    """Every quote somebody asks for is broadcast: after a morning of option quotes the line held
    forty zeros, and a zero there is the sign of a dead feed (2026-12-23)."""

    FRESH, OLD = ['2026-07-16 14:59:30'], ['2026-07-16 14:40:00']

    def _left_out(self, followed, **streams):
        return quiet_and_unfollowed({int(k[1:]): _stream(v) for k, v in streams.items()}, followed, NOW_UTC)

    def test_only_what_is_silent_and_followed_by_nobody(self):
        assert self._left_out({2}, c1=self.FRESH, c2=self.OLD, c3=self.OLD) == [3]

    def test_a_dead_feed_keeps_every_zero(self):
        assert self._left_out(set(), c1=self.OLD, c2=self.OLD) == []

    def test_a_quarter_of_an_hour_is_not_quiet(self):
        assert self._left_out(set(), c1=self.FRESH, c2=['2026-07-16 14:45:01']) == []

    def test_the_line_leaves_them_out_and_the_status_has_them(self):
        status = {'ticks_60s': {1: 7, 2: 0, 3: 0}, 'quiet_unfollowed': [3]}
        assert 'ticks_60s=[1:7,2:0]' in format_pulse(status)
