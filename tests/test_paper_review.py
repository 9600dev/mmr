"""Regressions from paper exercise and offline replays of 22 December 2026."""
import asyncio
import datetime as dt
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest
from ib_async import LimitOrder, Option, Order, OrderStatus, Stock, Trade

from trader import mmr_cli
from trader.common.reactivex import SuccessFail
from trader.data.market_hours_timeline import rows_at
from trader.data.proposal_store import ProposalStore
from trader.messaging.clientserver import pack, unpack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.tools.ib_health import _gateway_endpoint
from trader.trading.book import BookSubject
from trader.trading.portfolio_risk import PortfolioRiskAnalyzer
from trader.trading.proposal import TradeProposal


STOCK = Stock('F', 'SMART', 'USD', conId=9599491, primaryExchange='NYSE')
CALL = Option('F', '20261231', 12.5, 'C', 'SMART', multiplier='100', currency='USD', conId=944490427)


def trade(contract=STOCK, client=5, oid=41, perm=1, status='Submitted', account='A'):
    order = LimitOrder('BUY', 100 if contract is STOCK else 1, 10 if contract is STOCK else .01,
                       orderId=oid, clientId=client, permId=perm, account=account)
    return Trade(contract=contract, order=order, orderStatus=OrderStatus(status=status))


def desk(book):
    service = TraderServiceApi(SimpleNamespace(book=book, ib_account='A', ended_elsewhere=lambda t: False,
                                               status=lambda: {}))
    rpc = Mock()
    rpc.get_working_trades.side_effect = lambda: unpack(pack(service.get_working_trades()))
    rpc.get_trades.side_effect = AssertionError('downloaded full history')
    rpc.get_status.side_effect = service.get_status
    rpc.get_portfolio_summary.return_value = []
    rpc.get_ib_account.return_value = 'A'
    rpc.get_account_values.return_value = {'NetLiquidation': {'value': 10000, 'currency': 'CAD'}}
    rpc.get_pending_proposal_count.return_value = 51
    rpc.get_fx_rates.return_value = {'USD': 1.4, 'CAD': 1.0}
    rpc.get_snapshots_batch.return_value = []
    m = object.__new__(MMR)
    m._client = Mock(is_setup=True)
    m._client.rpc.return_value = rpc
    return m, rpc, service


def test_latest_by_identity_including_manual_and_disconnect_with_bounded_payload():
    book = BookSubject()
    m, rpc, service = desk(book)
    for item in (trade(), trade(client=9, status='Cancelled'), trade(oid=0, perm=7),
                 trade(oid=0, perm=8), trade(oid=42, account='B'), trade(oid=43, status='Disconnected')):
        book.add_update_trade(item)
    assert m.status()['open_orders'] == 4
    assert m.status()['pending_proposals'] == 51
    rpc.get_working_trades.assert_not_called()
    book.resync([])
    assert set(m.orders().permId) == {1, 7, 8}
    service.trader.ended_elsewhere = lambda t: t.order.permId == 8
    assert m.status()['open_orders'] == len(m.orders()) == 2
    before = pack(service.get_working_trades())
    for i in range(1000):
        book.add_update_trade(trade(oid=100+i, status='Filled'))
    assert pack(service.get_working_trades()) == before
    rpc.get_trades.assert_not_called()


def test_bare_order_is_visible_without_asking_for_a_quote():
    book = BookSubject()
    book.add_update_trade(Order(orderId=8, clientId=7))
    m, rpc, _ = desk(book)
    assert m.orders().iloc[0]['status'] == 'Unknown'
    rpc.get_snapshots_batch.assert_not_called()


@pytest.mark.parametrize('reverse', [False, True])
def test_option_and_stock_prices_and_weights_are_order_independent(reverse, monkeypatch):
    monkeypatch.setattr('trader.sdk._utc_now', lambda: dt.datetime(2026, 12, 21, 18, tzinfo=dt.timezone.utc))
    book = BookSubject()
    for item in ([trade(), trade(CALL, oid=42)][::-1] if reverse else [trade(), trade(CALL, oid=42)]):
        book.add_update_trade(item)
    m, rpc, _ = desk(book)
    rpc.get_snapshots_batch.return_value = [
        dict(symbol='F', conId=CALL.conId, last=.14, bid=.13, ask=.15),
        dict(symbol='F', conId=STOCK.conId, last=12.29, bid=12.28, ask=12.30),
        dict(symbol='F', last=999), dict(symbol='F', conId=777, last=999)]
    orders = m.orders().set_index('conId')
    assert orders.loc[STOCK.conId, 'last'] == 12.29
    assert orders.loc[CALL.conId, 'last'] == .14
    assert orders.loc[STOCK.conId, 'acctPct'] == 14
    assert len(rpc.get_snapshots_batch.call_args.args[0]) == 2
    assert m._own_working_limits('F') == []
    assert m._own_working_limits('F', CALL.conId) == [('BUY', .01)]
    rpc.get_fx_rates.return_value = {}
    assert m.orders()['acctPct'].isna().all()
    rows = [dict(symbol='F', conId=STOCK.conId, marketValue=2000),
            dict(symbol='F', conId=CALL.conId, marketValue=-100)]
    risk = PortfolioRiskAnalyzer().analyze(rows[::-1] if reverse else rows, 10000)
    assert [p['signed_pct'] for p in risk.top_positions] == [.2, -.01]
    assert sum(w['level'] == 'critical' for w in risk.warnings) == 1


def test_cash_only_and_missing_equity_are_distinct():
    m, rpc, _ = desk(BookSubject())
    m.portfolio = lambda: pd.DataFrame()
    assert m.portfolio_snapshot()['net_liquidation'] == 10000
    rpc.get_account_values.return_value = {}
    assert m.portfolio_snapshot()['net_liquidation'] is None


def test_next_intervals_and_cached_lunch_breaks():
    sdk = object.__new__(MMR)
    timeline = sdk._market_hours_timeline(dt.datetime(2026, 12, 21, 18, tzinfo=dt.timezone.utc))
    for code, name, instant, expected in [
            ('XHKG', 'HKEX', '2026-12-22 04:02', '2026-12-22 05:00:00'),
            ('XTKS', 'TSE', '2026-12-22 02:32', '2026-12-22 03:30:00'),
            ('XLON', 'LSE', '2026-12-24 22:15', '2026-12-29 08:00:00')]:
        now = pd.Timestamp(instant, tz='UTC')
        assert sdk._market_hours_row(code, name, '', now)['next_event_time'] == expected
        if code != 'XLON':
            rows = rows_at(timeline, now.to_pydatetime(), sdk._MARKET_CALENDARS)
            assert next(r for r in rows if r['exchange'] == name)['next_event_time'] == expected


def test_pending_count_through_service(tmp_path):
    db = str(tmp_path / 'p.duckdb')
    store = ProposalStore(db)
    for _ in range(51):
        store.add(TradeProposal('F', 'BUY', quantity=1))
    assert len(store.query(status='PENDING', limit=None)) == store.count_pending() == 51
    api = TraderServiceApi(SimpleNamespace(duckdb_path=db))
    assert asyncio.run(api.get_pending_proposal_count()) == 51


@pytest.mark.parametrize('command', ['approve', 'reject'])
@pytest.mark.parametrize('n', [0, 2, 50, 51])
def test_bulk_is_one_document_without_extending_the_trading_limit(command, n, monkeypatch, capsys):
    monkeypatch.setattr(mmr_cli, '_json_mode', True)
    monkeypatch.setattr(mmr_cli, '_exit_code', 0)
    m = Mock()
    m._proposal_store.return_value.query.return_value = [SimpleNamespace(id=i+1) for i in range(n)]
    m.approve.return_value = SuccessFail.success([100])
    m.reject.return_value = True
    args = mmr_cli.build_parser().parse_args(['--json', command, '--all'])
    getattr(mmr_cli, '_handle_' + command)(m, args)
    doc = json.loads(capsys.readouterr().out)
    assert doc['success'] == (n <= 50)
    assert len(doc['attempted']) == getattr(m, command).call_count == (n if n <= 50 else 0)
    assert len(doc['skipped']) == (0 if n <= 50 else n)


def test_gateway_defaults_and_override(monkeypatch):
    monkeypatch.delenv('IB_SERVER_PORT', raising=False)
    monkeypatch.setenv('TRADING_MODE', 'paper')
    monkeypatch.setenv('IB_SERVER_ADDRESS', 'ib-gateway')
    assert _gateway_endpoint() == ('ib-gateway', 4004)
    monkeypatch.setenv('TRADING_MODE', 'live')
    assert _gateway_endpoint() == ('ib-gateway', 4003)
    assert _gateway_endpoint('localhost', 7497) == ('localhost', 7497)


def test_scheduler_warns_for_last_failure_and_omits_process_output(tmp_path):
    path = tmp_path / 'state.json'
    job = dict(last_outcome='failed', last_end='2026-12-19T04:30:18+00:00', last_output_tail='private')
    path.write_text(json.dumps({'jobs': {'sleeve_upkeep': job}}))
    now = dt.datetime.fromisoformat('2026-12-19T05:45:18+00:00')
    row, = mmr_cli._scheduler_job_checks(path, now)
    assert row[1] == 'WARN' and '1h 15m' in row[2] and 'private' not in row[2]


def test_pnl_line_closed_once_reacquired_and_no_flat_universe_record():
    import threading
    from unittest.mock import AsyncMock
    from trader.trading.trading_runtime import Trader
    from trader.listeners.ibreactive import IBAIORx
    from reactivex.subject import Subject

    rx = object.__new__(IBAIORx)
    rx.ib = Mock()
    rx.ib_account = 'A'
    rx.pnl_cache = {}
    rx.pnl_subject = Subject()
    rx.pnl_subject.call_event_subscriber_sync = lambda fn, **kw: fn()
    t = object.__new__(Trader)
    t.client = rx
    t.ib_account = 'A'
    t.disposables = []
    t.pnl = Mock()
    t.pnl_subscriptions = {}
    t._pnl_subscriptions_lock = threading.Lock()
    t.universe_accessor = Mock()
    t._known_portfolio_conids = set()

    async def run():
        for size in [0, 10, 10, None, 0, 0, 5]:
            item = SimpleNamespace(account='A', contract=STOCK, position=size)
            if size == 0:
                await t.update_portfolio_universe(item)
            await t._update_position_pnl(item, Mock())
    asyncio.run(run())
    assert rx.ib.reqPnLSingle.call_count == 2
    assert rx.ib.cancelPnLSingle.call_count == 1
    assert len(t.disposables) == len(t.pnl_subscriptions) == len(rx.pnl_subject.observers) == 1
    t.universe_accessor.update.assert_not_called()


def test_simple_json_reads_are_guarded_and_match_full_positions(monkeypatch):
    from unittest.mock import AsyncMock
    from ib_async import Position
    from trader.cli_front import _simple_read

    positions = [Position('A', CALL, -1, 14.12345678901), Position('A', STOCK, 2, 12.3)]
    service = TraderServiceApi(SimpleNamespace(get_positions=lambda: positions, pairs_held=AsyncMock(return_value=[])))
    records = asyncio.run(service.get_position_records())
    frame = MMR.position_frame(positions)
    frame.insert(0, '#', [1, 2])
    assert json.loads(records) == json.loads(frame.to_json(orient='records', date_format='iso'))
    factory = Mock()
    monkeypatch.setattr('trader.messaging.clientserver.RPCClient', factory)
    client = factory.return_value
    client.connect = AsyncMock()
    client.wait_ready.return_value = True
    rpc = client.rpc.return_value
    rpc.get_position_records.return_value = records
    read = ['--json', 'orders']
    for env in ({'MMR_ROLE': 'viewer'}, {'MMR_PYTEST': '1'}):
        assert _simple_read(read, env) is None
    assert _simple_read(read + ['--debug'], {}) is None
    factory.assert_not_called()
    for state in ({}, {'open_orders': 0}, {'ib_upstream_connected': False, 'open_orders': 0},
                  {'ib_upstream_connected': True, 'open_orders': False},
                  {'ib_upstream_connected': True, 'open_orders': 1}):
        rpc.get_status.return_value = state
        assert _simple_read(read, {}) is None
    rpc.get_status.return_value = {'ib_upstream_connected': True, 'open_orders': 0}
    assert json.loads(_simple_read(read, {})) == {'title': 'Orders', 'data': []}
    assert json.loads(_simple_read(['--json', 'positions'], {})) == {
        'title': 'Positions', 'data': json.loads(records)}
    rpc.get_position_records.return_value = 'broken'
    assert _simple_read(['--json', 'pos'], {}) is None
    client.wait_ready.return_value = False
    assert _simple_read(read, {}) is None
    assert client.close.call_count == factory.call_count


def test_plain_market_hours_requires_valid_cache_and_unrestricted_role(monkeypatch):
    from trader.cli_front import _cached_market_hours
    from trader.data import market_hours_timeline as cache

    timeline = object.__new__(MMR)._market_hours_timeline(dt.datetime.now(dt.timezone.utc))
    argv = ['--json', 'market-hours']
    monkeypatch.setattr(cache, 'load', lambda: timeline)
    assert _cached_market_hours(argv, {'MMR_ROLE': 'viewer'}) is None
    assert _cached_market_hours(argv + ['--help'], {}) is None
    assert len(json.loads(_cached_market_hours(argv, {}))['data']) == len(cache.MARKET_CALENDARS)
    monkeypatch.setattr(cache, 'load', lambda: {})
    assert _cached_market_hours(argv, {}) is None


@pytest.mark.parametrize('command', ['approve', 'reject'])
def test_bulk_exception_reports_unknown_and_leaves_following_ids_untouched(command, monkeypatch, capsys):
    monkeypatch.setattr(mmr_cli, '_json_mode', True)
    monkeypatch.setattr(mmr_cli, '_exit_code', 0)
    m = Mock()
    m._proposal_store.return_value.query.return_value = [SimpleNamespace(id=x) for x in (102, 101, 100)]
    first = SuccessFail.success([14]) if command == 'approve' else True
    getattr(m, command).side_effect = [first, TimeoutError('no answer')]
    args = mmr_cli.build_parser().parse_args(['--json', command, '--all'])
    getattr(mmr_cli, '_handle_' + command)(m, args)
    doc = json.loads(capsys.readouterr().out)
    assert doc['success'] is False and mmr_cli._exit_code == 1
    assert doc['attempted'] == [102, 101] and doc['unknown'] == [101] and doc['skipped'] == [100]
    assert [entry.args[0] for entry in getattr(m, command).call_args_list] == [102, 101]


def test_first_portfolio_mark_missing_and_unreadable_positions_do_not_lead_to_an_order():
    m, rpc, _ = desk(BookSubject())
    original = {1: 'OTHER'}
    m._position_map = original
    m.portfolio = Mock(return_value=pd.DataFrame())
    m.positions = Mock(side_effect=[
        ConnectionError('down'),
        pd.DataFrame([dict(symbol='F', conId=STOCK.conId)]),
        pd.DataFrame([dict(symbol='F', conId=STOCK.conId, position=float('nan'))]),
        pd.DataFrame([dict(symbol='F', conId=STOCK.conId, position=0)]),
    ])
    for _ in range(4):
        reply = m.close_position('F', quantity=1, con_id=STOCK.conId)
        assert reply.not_submitted and not reply.is_success()
        assert m._position_map is original
    rpc.place_order_simple.assert_not_called()
