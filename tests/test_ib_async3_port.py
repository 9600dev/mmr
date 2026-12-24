"""ib_async 3 as IB actually delivers it, through MMR's own code paths.

The fakes in this suite were written against ib_async 2 and build their
objects from floats. ib_async 3 hands MMR ``Decimal | None`` on orders,
executions, positions, portfolio items and bars, ``None`` where 2.x had
``0.0`` or a sentinel, a new ``Disconnected`` order status, and inventory
contracts that name their listing exchange as the route. A test that feeds a
path floats says nothing about what the path does with what production gets.

Every value here is in the shape measured against IB Gateway 10.53 with
ib_async 3.1 on 2026-12-08 (paper).
"""
import asyncio
import datetime as dt
import json
import math
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import numpy as np
import pandas as pd
import pytest
from ib_async import (
    BarData, CommissionReport, Contract, Execution, Fill, Order, OrderStatus, PnLSingle,
    PortfolioItem, Position, Stock, Trade,
)
from ib_async.contract import ContractDetails
from ib_async.order import OrderState

from trader.common.ib_compat import (
    OrderNotSent, listing_lookup, new_limit_order, new_market_order, new_stop_order, place_order_checked,
)
from trader.data.data_access import PortfolioSummary, SecurityDefinition
from trader.listeners.ib_history_worker import IBHistoryWorker, bars_to_frame
from trader.objects import BarSize, WhatToShow
from trader.trading.book import BookSubject
from trader.trading.executioner import _working_reduction_quantity
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.trading_runtime import Trader

UTC = dt.timezone.utc
D = Decimal


def _aig():
    """A position / portfolio contract exactly as ib_async 3 reports it."""
    return Contract(secType='STK', conId=61319701, symbol='AIG', exchange='NYSE', primaryExchange='',
                    currency='USD', localSymbol='AIG', tradingClass='AIG')


def _daily_bars():
    return [BarData(date=dt.date(2026, 12, 4), open=D('349.65'), high=D('350.1'), low=D('345.2'),
                    close=D('345.87'), volume=D('16211952'), average=D('347.319'), barCount=186168),
            BarData(date=dt.date(2026, 12, 7), open=D('348.84'), high=D('349.9'), low=D('346.0'),
                    close=D('349.46'), volume=D('17485312'), average=D('348.395'), barCount=185355)]


def _minute_bars(n=3):
    first = dt.datetime(2026, 12, 8, 9, 40, tzinfo=UTC)
    return [BarData(date=first + dt.timedelta(minutes=i), open=D('348.56'), high=D('348.60'), low=D('348.50'),
                    close=D('348.56'), volume=D('0'), average=D('348.56'), barCount=0) for i in range(n)]


# ---------------------------------------------------------------------------
# History: Decimal bars become float64 columns
# ---------------------------------------------------------------------------

class TestHistoryFrames:
    NUMBERS = ['open', 'high', 'low', 'close', 'volume', 'average']

    def test_every_price_and_volume_column_is_float64(self):
        frame = bars_to_frame(_minute_bars())
        assert list(frame.columns) == ['date', *self.NUMBERS, 'barCount']
        assert all(str(frame[column].dtype) == 'float64' for column in self.NUMBERS), frame.dtypes
        assert str(frame['barCount'].dtype) == 'int64'
        assert frame['close'].tolist() == [348.56, 348.56, 348.56]

    def test_the_frame_ib_async_itself_builds_is_object_typed(self):
        # What bars_to_frame replaces. If ib_async's pandas builder starts
        # giving floats this fails, and the choice can be revisited.
        from ib_async import util
        frame = util.pandasDf(_minute_bars())
        assert frame['close'].dtype == object and isinstance(frame['close'].iloc[0], Decimal)

    def test_ib_asyncs_default_frame_needs_polars_which_mmr_does_not_install(self):
        from ib_async import util
        with pytest.raises(ImportError):
            util.df(_minute_bars())

    def test_daily_bars_keep_date_objects_and_intraday_bars_aware_instants(self):
        daily = bars_to_frame(_daily_bars()).set_index('date')
        assert type(daily.index[0]) is dt.date
        intraday = bars_to_frame(_minute_bars()).set_index('date')
        assert str(intraday.index.tz) == 'UTC'
        assert intraday.index[0] == pd.Timestamp('2026-12-08 09:40', tz='UTC')

    def test_a_field_ib_did_not_send_is_nan_not_an_error(self):
        frame = bars_to_frame([BarData(date=dt.date(2026, 12, 7), open=D('1'), high=D('1'), low=D('1'), close=D('1'))])
        assert math.isnan(frame['volume'].iloc[0]) and math.isnan(frame['average'].iloc[0])
        assert str(frame['volume'].dtype) == 'float64'

    def test_no_bars_is_an_empty_frame_with_the_columns(self):
        frame = bars_to_frame([])
        assert frame.empty and list(frame.columns) == ['date', *self.NUMBERS, 'barCount']
        assert bars_to_frame(None).empty

    def test_ibs_minus_one_on_a_quote_bar_survives_as_minus_one(self):
        # IB still sends -1 for "not applicable" on MIDPOINT / BID / ASK bars
        # (measured). state_quote_bar_trade_fields matches on exactly -1.
        frame = bars_to_frame([BarData(date=dt.datetime(2026, 12, 8, 9, 49, tzinfo=UTC), open=D('1.084815'),
                                       high=D('1.0849'), low=D('1.0848'), close=D('1.08485'),
                                       volume=D('-1'), average=D('-1'), barCount=-1)])
        assert (frame['volume'].iloc[0], frame['average'].iloc[0], frame['barCount'].iloc[0]) == (-1.0, -1.0, -1)

    def _history(self, bars, bar_size):
        class _Event(list):
            def __iadd__(self, fn):
                self.append(fn)
                return self

        class _FakeIB:
            def __init__(self):
                self.errorEvent, self.calls = _Event(), []

            def isConnected(self):
                return True

            async def reqHistoricalDataAsync(self, contract, **kw):
                self.calls.append(kw)
                return bars if len(self.calls) == 1 else []

        worker = IBHistoryWorker('127.0.0.1', 0, 0)
        fake = _FakeIB()
        setattr(worker, 'ib_client', fake)
        worker.connected = True
        start = dt.datetime(2026, 12, 4, tzinfo=UTC) if bar_size == BarSize.Days1 else dt.datetime(2026, 12, 8, 9, 40, tzinfo=UTC)
        end = dt.datetime(2026, 12, 8, 9, 45, tzinfo=UTC)
        contract = Contract(conId=265598, symbol='AAPL', secType='STK', exchange='SMART', currency='USD')
        frame = asyncio.run(worker.get_contract_history(
            contract, WhatToShow.TRADES, bar_size, start, end, filter_between_dates=False))
        return frame[frame['close'].notna()], fake

    def test_the_worker_hands_on_float_columns_keyed_in_the_venue_zone(self):
        frame, fake = self._history(_minute_bars(), BarSize.Mins1)
        assert all(str(frame[column].dtype) == 'float64' for column in self.NUMBERS), frame.dtypes
        # 09:40 UTC is 04:40 in New York: the same instants ib_async 2 stored.
        assert frame.index[0] == pd.Timestamp('2026-12-08 04:40', tz='US/Eastern')
        assert str(frame.index.tz) == 'US/Eastern'
        assert fake.calls[0]['formatDate'] == 2

    def test_daily_bars_key_at_venue_midnight_as_before(self):
        frame, _ = self._history(_daily_bars(), BarSize.Days1)
        assert [stamp.isoformat() for stamp in frame.index] == [
            '2026-12-04T00:00:00-05:00', '2026-12-07T00:00:00-05:00']
        assert frame['close'].tolist() == [345.87, 349.46] and str(frame['close'].dtype) == 'float64'

    def test_the_bar_quality_mask_can_read_the_frame(self):
        from trader.data.bar_quality import impossible_mask
        frame, _ = self._history(_minute_bars(), BarSize.Mins1)
        assert not impossible_mask(frame).any()

    def test_every_duration_the_worker_asks_for_is_one_ib_async_accepts(self):
        # ib_async 3 validates durationStr before sending and raises on a
        # malformed one.
        from ib_async import checkDuration
        from trader.listeners.ib_history_worker import window_duration
        start = dt.datetime(2026, 1, 1, tzinfo=UTC)
        for step in ('86400 S', '10 Y', '4 Y', '1 Y', '1 W', '1 M'):
            checkDuration(step)
            for days in (0, 1, 3, 15, 200, 365, 400, 4000):
                checkDuration(window_duration(step, start, start + dt.timedelta(days=days)))


# ---------------------------------------------------------------------------
# Order lifecycle
# ---------------------------------------------------------------------------

def _placed(order_id=7, quantity=100, status=None):
    """A Trade as IB.placeOrder returns it: PendingSubmit, nothing reported."""
    order = new_limit_order('BUY', quantity, 10.0, account='DU1', orderRef='orb')
    order.orderId, order.clientId = order_id, 5
    return Trade(Stock('AAPL', 'SMART', 'USD', conId=265598), order,
                 status or OrderStatus(orderId=order_id, status='PendingSubmit'))


def _row(tracker, order_id=7):
    row, = tracker.snapshot([order_id])
    return row


class TestOrderLifecycle:
    def test_a_fresh_order_has_filled_nothing_and_that_is_known(self):
        # ib_async 3: filled / remaining are None until TWS reports. Read as
        # "unknown", every fresh order would have an unknown fill quantity.
        trade = _placed()
        assert trade.orderStatus.filled is None
        tracker = OrderLifecycleTracker(None)
        tracker.on_trade(trade)
        row = _row(tracker)
        assert (row['status'], row['filled'], row['totalQuantity'], row['remaining']) == ('PendingSubmit', 0.0, 100.0, 100.0)
        assert row['fillQuantityKnown'] is True
        assert all(type(row[name]) is float for name in ('filled', 'totalQuantity', 'remaining', 'avgFillPrice'))

    def test_decimal_status_and_execution_are_recorded_as_floats(self):
        trade = _placed()
        tracker = OrderLifecycleTracker(None)
        trade.orderStatus = OrderStatus(orderId=7, status='Submitted', filled=D('40'), remaining=D('60'),
                                        avgFillPrice=D('10.05'), permId=991)
        execution = Execution(execId='e1', time=dt.datetime(2026, 12, 8, 15, 0, tzinfo=UTC), acctNumber='DU1',
                              side='BOT', shares=D('40'), price=D('10.05'), permId=991, clientId=5, orderId=7,
                              cumQty=D('40'), avgPrice=D('10.05'))
        fill = Fill(trade.contract, execution, CommissionReport(execId='e1', commissionAndFees=D('1.0')),
                    execution.time)
        tracker.on_execution(trade, fill)
        row = _row(tracker)
        assert (row['filled'], row['remaining'], row['avgFillPrice']) == (40.0, 60.0, 10.05)
        assert row['execution']['shares'] == 40.0 and row['execution']['price'] == 10.05
        assert row['execution']['time'] == '2026-12-08T15:00:00+00:00'
        json.dumps(row)     # a row is journaled and crosses RPC as JSON-able primitives

    def test_a_dropped_socket_is_not_a_broker_status(self):
        # ib_async 3 marks every live order `Disconnected` and fires
        # orderStatusEvent when the socket drops. The journal keeps what the
        # broker last said.
        trade = _placed(status=OrderStatus(orderId=7, status='Submitted', filled=D('0'), remaining=D('100'), permId=991))
        tracker = OrderLifecycleTracker(None)
        tracker.on_trade(trade)
        assert OrderStatus.Disconnected == 'Disconnected'
        trade.orderStatus.status = OrderStatus.Disconnected
        tracker.on_trade(trade)
        row = _row(tracker)
        assert (row['status'], row['brokerStatus']) == ('Submitted', 'Submitted')
        assert not tracker._replay_required and not tracker._ingest_error

    def test_ib_async_really_does_that_on_a_disconnect(self):
        # The behaviour the test above answers, from ib_async itself.
        from ib_async import IB
        ib = IB()
        seen = []
        ib.orderStatusEvent += lambda trade: seen.append(trade.orderStatus.status)
        trade = _placed(status=OrderStatus(orderId=7, status='Submitted'))
        done = _placed(order_id=8, status=OrderStatus(orderId=8, status='Filled'))
        ib.wrapper.trades[(5, 7)] = trade
        ib.wrapper.trades[(5, 8)] = done
        ib.wrapper.connectionClosed()
        assert seen == ['Disconnected']
        assert trade.orderStatus.status == 'Disconnected' and done.orderStatus.status == 'Filled'
        assert not trade.isActive() and not trade.isDone()      # neither working nor terminal

    def test_an_execution_reported_on_a_disconnected_trade_is_still_ingested(self):
        trade = _placed(status=OrderStatus(orderId=7, status='Disconnected', permId=991))
        tracker = OrderLifecycleTracker(None)
        execution = Execution(execId='e9', time=dt.datetime(2026, 12, 8, 15, 0, tzinfo=UTC), acctNumber='DU1',
                              side='BOT', shares=D('100'), price=D('10'), permId=991, clientId=5, orderId=7,
                              cumQty=D('100'), avgPrice=D('10'))
        tracker.on_execution(trade, Fill(trade.contract, execution, CommissionReport(execId='e9'), execution.time))
        assert _row(tracker)['filled'] == 100.0

    def test_the_book_counts_a_disconnected_order_as_open(self):
        book = BookSubject()
        working = _placed(order_id=1, status=OrderStatus(orderId=1, status='Submitted'))
        uncertain = _placed(order_id=2, status=OrderStatus(orderId=2, status='Disconnected'))
        finished = _placed(order_id=3, status=OrderStatus(orderId=3, status='Filled'))
        for trade in (working, uncertain, finished):
            book.add_update_trade(trade)
        assert book.get_open_order_count() == 2

    def test_the_trade_log_record_is_floats(self):
        from ib_async import TradeLogEntry
        from trader.objects import UNSET_DOUBLE
        book = BookSubject()
        market = Trade(Stock('AAPL', 'SMART', 'USD', conId=265598), new_market_order('BUY', 3, account='DU1'),
                       OrderStatus(orderId=0, status='Submitted'),
                       log=[TradeLogEntry(dt.datetime(2026, 12, 8, tzinfo=UTC), 'Submitted')])
        book.add_update_trade(market)
        entry, = book.get_trade_log()
        assert (entry.totalQuantity, type(entry.totalQuantity)) == (3.0, float)
        assert entry.lmtPrice == UNSET_DOUBLE       # the record's own "no limit price"


# ---------------------------------------------------------------------------
# Reduction coordination reads a working order's remaining capacity
# ---------------------------------------------------------------------------

class TestWorkingReductionQuantity:
    def test_a_just_placed_order_reserves_its_whole_quantity(self):
        # filled / remaining are None: this raised UNKNOWN for every
        # reduction coordinated beside a fresh order.
        trade = _placed(quantity=100)
        assert trade.orderStatus.filled is None and trade.orderStatus.remaining is None
        assert _working_reduction_quantity(trade) == 100.0

    def test_decimal_reports(self):
        trade = _placed(quantity=100, status=OrderStatus(orderId=7, status='Submitted', filled=D('40'), remaining=D('60')))
        assert _working_reduction_quantity(trade) == 60.0
        assert type(_working_reduction_quantity(trade)) is float

    @pytest.mark.parametrize('field, bad', [
        ('filled', float('nan')), ('filled', float('inf')), ('filled', -1.0),
        ('remaining', float('nan')), ('remaining', -5.0), ('remaining', 'x'),
    ])
    def test_an_unbelievable_report_is_unknown_never_zero(self, field, bad):
        trade = _placed(status=OrderStatus(orderId=7, status='Submitted', filled=D('0'), remaining=D('100')))
        setattr(trade.orderStatus, field, bad)
        with pytest.raises(RuntimeError, match='UNKNOWN'):
            _working_reduction_quantity(trade)

    def test_an_order_with_no_quantity_is_unknown(self):
        trade = Trade(Stock('AAPL', 'SMART', 'USD', conId=1), Order(orderType='MKT', action='SELL'),
                      OrderStatus(status='Submitted'))
        assert trade.order.totalQuantity is None
        with pytest.raises(RuntimeError, match='UNKNOWN'):
            _working_reduction_quantity(trade)


# ---------------------------------------------------------------------------
# Trader: what leaves the server is floats
# ---------------------------------------------------------------------------

def _portfolio_item():
    return PortfolioItem(_aig(), D('11'), D('79.05999755'), D('869.66'), D('75.9709091'), D('33.98'), D('0.0'), 'DU1')


def _runtime(items=None, positions=None):
    trader = object.__new__(Trader)
    trader.ib_account = 'DU1'
    trader.client = MagicMock()
    trader.client.ib.portfolio.return_value = items or []
    trader.client.ib.positions.return_value = positions or []
    trader.client.ib.isConnected.return_value = True
    trader.portfolio = SimpleNamespace(portfolio_items={}, get_portfolio_items=lambda: [], get_positions=lambda: [])
    trader.pnl = SimpleNamespace(cache={})
    return trader


class TestTraderOutputs:
    def test_the_portfolio_summary_is_floats(self):
        trader = _runtime(items=[_portfolio_item()])
        trader.pnl.cache[str(('DU1', 61319701))] = PnLSingle(account='DU1', conId=61319701)   # dailyPnL None
        summary, = trader._get_portfolio_summary_sync()
        assert isinstance(summary, PortfolioSummary)
        numbers = (summary.position, summary.marketValue, summary.averageCost, summary.unrealizedPNL,
                   summary.realizedPNL, summary.marketPrice, summary.dailyPNL)
        assert all(type(value) is float for value in numbers), numbers
        assert (summary.position, summary.marketPrice, summary.marketValue) == (11.0, 79.05999755, 869.66)
        assert math.isnan(summary.dailyPNL)        # IB had not computed it: None in ib_async 3
        json.dumps([summary.position, summary.marketValue])

    def test_a_computed_daily_pnl_is_passed_on(self):
        trader = _runtime(items=[_portfolio_item()])
        trader.pnl.cache[str(('DU1', 61319701))] = PnLSingle(account='DU1', conId=61319701, dailyPnL=-12.5)
        assert trader._get_portfolio_summary_sync()[0].dailyPNL == -12.5

    def test_the_signed_position_is_a_float(self):
        trader = _runtime(positions=[Position('DU1', _aig(), D('11'), D('75.97090909090909'))])
        held = trader._signed_position(61319701)
        assert held == 11.0 and type(held) is float
        assert trader.order_reduces_exposure(_aig(), 'SELL', 11.0) is True
        assert trader.order_reduces_exposure(_aig(), 'BUY', 11.0) is False

    @pytest.mark.asyncio
    async def test_a_margin_preview_the_broker_refused_says_so(self):
        # ib_async 3 answers a refused whatIf with an OrderState carrying the
        # refusal and no margins. The open is refused either way; this is the
        # reason the operator reads.
        trader = _runtime()
        refused = OrderState(whatIfErrorCode=201, whatIfErrorString='Order rejected - reason:MARGIN CALCULATION IS NOT SUPPORTED')
        assert refused.whatIfRefused is True
        trader.client.ib.whatIfOrderAsync = AsyncMock(return_value=refused)
        with pytest.raises(ValueError, match='refused by the broker: 201 Order rejected'):
            await trader.check_order_margin(MagicMock(), MagicMock())
        failure = await trader._margin_impact_or_refusal(MagicMock(), MagicMock())
        assert not failure.is_success() and 'refused by the broker' in failure.error

    @pytest.mark.asyncio
    async def test_an_answered_margin_preview_reads_commission_and_fees(self):
        import warnings
        trader = _runtime()
        state = OrderState(status='PreSubmitted', initMarginBefore='100.0', initMarginChange='20.5',
                           initMarginAfter='120.5', equityWithLoanAfter='10000.25',
                           commissionAndFees=D('1.25'))
        trader.client.ib.whatIfOrderAsync = AsyncMock(return_value=state)
        with warnings.catch_warnings():
            warnings.simplefilter('error', DeprecationWarning)      # the old `commission` name warns
            margin = await trader.check_order_margin(MagicMock(), MagicMock())
        assert (margin['initMarginAfter'], margin['equityWithLoanAfter'], margin['commission']) == (120.5, 10000.25, 1.25)
        assert all(type(margin[key]) is float for key in ('initMarginAfter', 'equityWithLoanAfter', 'commission'))


class TestPortfolioUniverse:
    """A new position is added to the `portfolio` universe from IB's contract
    details. Asked with the portfolio contract as ib_async 3 reports it, IB
    answers with the DIRECT listing (exchange='NYSE'), and everything read
    from that universe would leave SMART."""

    def test_the_lookup_names_the_instrument_and_no_route(self):
        lookup = listing_lookup(_aig())
        assert (lookup.conId, lookup.exchange, lookup.primaryExchange, lookup.symbol) == (61319701, '', '', '')
        with pytest.raises(ValueError):
            listing_lookup(Contract(symbol='AIG'))

    @pytest.mark.asyncio
    async def test_a_new_position_is_looked_up_by_conid(self):
        asked = []
        smart = ContractDetails(contract=Contract(secType='STK', conId=61319701, symbol='AIG', exchange='SMART',
                                                  primaryExchange='NYSE', currency='USD'),
                                minTick=D('0.01'), minSize=D('0.0001'), sizeIncrement=D('0.0001'),
                                timeZoneId='US/Eastern', stockType='COMMON')

        async def details(contract):
            asked.append(contract)
            return [smart]

        stored = []
        trader = object.__new__(Trader)
        trader._known_portfolio_conids = set()
        trader.client = SimpleNamespace(get_contract_details_async=details)
        trader.universe_accessor = SimpleNamespace(
            get=lambda name: SimpleNamespace(security_definitions=[]),
            update=lambda universe: stored.append(universe))
        await trader.update_portfolio_universe(_portfolio_item())
        (lookup,), (universe,) = asked, stored
        assert (lookup.conId, lookup.exchange) == (61319701, '')
        definition, = universe.security_definitions
        assert (definition.exchange, definition.primaryExchange, definition.conId) == ('SMART', 'NYSE', 61319701)
        assert 61319701 in trader._known_portfolio_conids

    def test_a_stored_definition_holds_floats(self):
        # The object store accepts plain values only, and a definition crosses
        # RPC; ib_async 3 reads these as Decimal | None.
        details = ContractDetails(contract=Stock('AAPL', 'SMART', 'USD', conId=265598, primaryExchange='NASDAQ'),
                                  minTick=D('0.01'), minSize=D('0.0001'), sizeIncrement=D('0.0001'),
                                  suggestedSizeIncrement=D('100'))
        definition = SecurityDefinition.from_contract_details(details)
        values = (definition.minTick, definition.minSize, definition.sizeIncrement,
                  definition.suggestedSizeIncrement, definition.coupon)
        assert values == (0.01, 0.0001, 0.0001, 100.0, 0.0) and all(type(v) is float for v in values)

    def test_a_definition_round_trips_the_object_store(self, tmp_duckdb_path):
        from trader.data.universe import Universe, UniverseAccessor
        details = ContractDetails(contract=Stock('AAPL', 'SMART', 'USD', conId=265598, primaryExchange='NASDAQ'),
                                  minTick=D('0.01'), minSize=D('0.0001'), sizeIncrement=D('0.0001'))
        accessor = UniverseAccessor(tmp_duckdb_path, 'Universes')
        accessor.update(Universe('portfolio', [SecurityDefinition.from_contract_details(details)]))
        back, = accessor.get('portfolio').security_definitions
        assert (back.conId, back.minTick, back.exchange) == (265598, 0.01, 'SMART')


# ---------------------------------------------------------------------------
# SDK: frames built from ib_async 3 objects received over RPC
# ---------------------------------------------------------------------------

def _sdk(trades=None, positions=None, net_liq=10000.0):
    from trader.sdk import MMR
    sdk = MMR.__new__(MMR)
    rpc = MagicMock()
    rpc.get_trades.return_value = trades or {}
    rpc.get_positions.return_value = positions or []
    rpc.get_snapshots_batch.return_value = []
    client = MagicMock()
    client.is_setup = True
    client.rpc.return_value = rpc
    sdk._client = client
    sdk._contract_map, sdk._position_map = {}, {}
    return sdk


class TestSdkFrames:
    def _trades(self):
        limit = Trade(Stock('AAPL', 'SMART', 'USD', conId=265598), new_limit_order('BUY', 10, 150.25, orderRef='x'),
                      OrderStatus(orderId=1, status='Submitted', filled=D('4'), remaining=D('6'), avgFillPrice=D('150.2')))
        limit.order.orderId = 1
        stop = Trade(Stock('AAPL', 'SMART', 'USD', conId=265598), new_stop_order('SELL', 10, 140.0),
                     OrderStatus(orderId=2, status='PreSubmitted'))     # nothing reported yet
        stop.order.orderId = 2
        return {1: [limit], 2: [stop]}

    def test_trades_frame_is_json_serialisable(self):
        frame = _sdk(trades=self._trades()).trades()
        rows = frame.to_dict('records')
        assert [(r['orderId'], r['filled'], r['totalQuantity']) for r in rows] == [(1, 4.0, 10.0), (2, 0.0, 10.0)]
        assert rows[0]['lmtPrice'] == 150.25
        assert rows[1]['lmtPrice'] is None or math.isnan(rows[1]['lmtPrice'])    # a stop has no limit price
        json.dumps(frame.where(frame.notna(), None).to_dict('records'))
        assert str(frame['filled'].dtype) == 'float64' and str(frame['totalQuantity'].dtype) == 'float64'

    def test_positions_frame_is_floats(self):
        frame = _sdk(positions=[Position('DU1', _aig(), D('11'), D('75.97090909090909'))]).positions()
        row, = frame.to_dict('records')
        assert (row['position'], row['avgCost']) == (11.0, 75.97090909090909)
        assert row['total'] == pytest.approx(835.68)
        assert all(str(frame[column].dtype) == 'float64' for column in ('position', 'avgCost', 'total'))
        json.dumps(row)

    def test_own_working_limits_are_floats(self):
        limits = _sdk(trades=self._trades())._own_working_limits('AAPL')
        assert limits == [('BUY', 150.25)] and type(limits[0][1]) is float


def test_no_ib_async_decimal_reaches_json_from_the_boundary_helpers():
    # The shapes above, end to end through the one thing that cannot take a
    # Decimal: json.dumps. (Decimal was the single most common way for this
    # port to fail in a place the type checker cannot see.)
    from trader.common.ib_compat import num, num_or_none, plain, reported
    item = _portfolio_item()
    payload = {'position': num(item.position), 'price': num_or_none(item.marketPrice),
               'filled': reported(OrderStatus().filled), 'raw': plain(item.marketValue)}
    assert json.loads(json.dumps(payload)) == {'position': 11.0, 'price': 79.05999755, 'filled': 0.0, 'raw': 869.66}
    assert not any(isinstance(value, Decimal) for value in payload.values())
    assert np.isfinite(list(payload.values())).all()


def test_the_cli_writes_a_stray_decimal_as_a_json_number():
    # The CLI's serialiser falls back to str() for unknown types, which would
    # turn a Decimal that slipped past the boundary into "11".
    from trader.mmr_cli import _json_dumps
    out = json.loads(_json_dumps({'data': [{'position': D('11'), 'cost': D('75.97'), 'bad': D('NaN'),
                                           'nested': (D('1.5'),)}]}))
    row, = out['data']
    assert row == {'position': 11.0, 'cost': 75.97, 'bad': None, 'nested': [1.5]}
    assert type(row['position']) is float


# ---------------------------------------------------------------------------
# Time in force: stated on every order MMR builds
# ---------------------------------------------------------------------------

class TestOrdersCarryATimeInForce:
    """Found live 2026-12-08 on the paper gateway: `mmr sell AIG --limit 92`
    was rejected with IB 10052 "Invalid time in force:Empty". Under ib_async 2
    the same order went out with an empty tif and TWS applied the account's
    DAY preset. The simple order path and the resize trim never stated one."""

    def _executioner(self):
        from trader.trading.executioner import TradeExecutioner
        executioner = TradeExecutioner()
        executioner.trader = SimpleNamespace(ib_account='DU1')
        return executioner

    def test_the_simple_path_states_day_on_a_market_and_a_limit_order(self):
        from trader.common.ib_compat import new_ticker
        from trader.objects import Action
        contract = Stock('AIG', 'SMART', 'USD', conId=61319701, primaryExchange='NYSE')
        executioner = self._executioner()
        market = executioner.helper_create_order(
            contract, Action.SELL, new_ticker(contract), None, 1.0, None, True, 0.0, 'global').order
        limit = executioner.helper_create_order(
            contract, Action.SELL, new_ticker(contract), None, 1.0, 92.0, False, 0.0, 'global').order
        assert (market.orderType, market.tif, market.outsideRth) == ('MKT', 'DAY', True)
        assert (limit.orderType, limit.tif, limit.lmtPrice) == ('LMT', 'DAY', D('92.0'))

    def test_every_order_the_runtime_builds_names_a_time_in_force(self):
        # Static: each builder call in the order path passes tif=, or spreads
        # a dict that carries it. A new call site without one fails here
        # rather than at the broker.
        import ast
        import pathlib
        import trader.trading.trading_runtime as runtime
        import trader.trading.executioner as executioner
        builders = {'new_market_order', 'new_limit_order', 'new_stop_order', 'new_stop_limit_order', 'new_order'}
        missing = []
        for module in (runtime, executioner):
            tree = ast.parse(pathlib.Path(module.__file__).read_text())
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and getattr(node.func, 'id', None) in builders:
                    names = {keyword.arg for keyword in node.keywords}
                    if 'tif' not in names and None not in names:        # None = a **spread
                        missing.append(f'{pathlib.Path(module.__file__).name}:{node.lineno}')
        assert missing == [], f'orders built without a time in force: {missing}'

    def test_the_spread_dict_of_an_expressive_order_carries_the_spec_tif(self):
        from trader.trading.proposal import ExecutionSpec
        assert ExecutionSpec.from_dict({'order_type': 'MARKET'}).tif == 'DAY'
        assert ExecutionSpec(order_type='LIMIT', limit_price=1.0).tif == 'DAY'


# ---------------------------------------------------------------------------
# A send the library refuses on a closed socket: nothing left the process
# ---------------------------------------------------------------------------
#
# ib_compat.place_order_checked reads ONE failure of the hand-over as a proof
# that no frame was written for the order, and the placement chokepoint gives
# the order's reservation back on it. The proof rests on two things ib_async
# 3.1 does, neither of which is MMR's: its client checks the socket BEFORE the
# frame is queued, and IB.placeOrder records the Trade only AFTER the client's
# send returned. Both are pinned here on a real IB (tests/ib3_harness.py), so
# an upgrade that changes either fails here by name - and not as a reservation
# released for an order that is at the gateway.

def _ready(next_valid_id=40):
    from ib_async import IB

    from ib3_harness import make_ready
    ib = IB()
    ib.frames = make_ready(ib, next_valid_id=next_valid_id)
    return ib


def _this_side_closes(ib):
    ib.disconnect()


def _the_gateway_closes(ib):
    ib.client.conn.connection_lost(None)


_ENDINGS = [pytest.param(_this_side_closes, id='this side closes it'),
            pytest.param(_the_gateway_closes, id='the gateway closes it')]
_BHP = Contract(secType='STK', conId=4036818, symbol='BHP', exchange='ASX', currency='AUD')


def _exit_order(order_id=41):
    return new_market_order('SELL', 25, orderId=order_id, account='DU_FAKE', tif='DAY')


def _order_frames(ib, since=0):
    from ib3_harness import order_ids_sent
    return order_ids_sent(ib.frames[since:])


class TestAnOrderRefusedByAClosedSocket:
    @pytest.mark.parametrize('end', _ENDINGS)
    def test_a_socket_closed_before_the_hand_over_writes_no_frame_records_no_trade_and_raises(self, end):
        ib, order = _ready(), _exit_order()
        end(ib)
        before = len(ib.frames)

        with pytest.raises(OrderNotSent) as refused:
            place_order_checked(ib, _BHP, order, ib.placeOrder)

        assert type(refused.value.__cause__) is ConnectionError, 'the library raises the plain type'
        assert str(refused.value) == 'Not connected'
        assert ib.frames[before:] == [], 'a frame was written to the socket'
        assert ib.client.transportState().queuedFrames == 0, 'a frame was queued for a later write'
        assert ib.trades() == [] and ib.openTrades() == [] and ib.wrapper.trades == {}
        assert ib.client.isConnected() is False

    @pytest.mark.parametrize('end', _ENDINGS)
    def test_an_order_with_no_id_of_its_own_is_refused_where_it_asks_for_one(self, end):
        """IB.placeOrder allocates the id first, and a closed client refuses
        that too - before anything could be sent."""
        ib, order = _ready(), _exit_order(order_id=0)
        end(ib)
        before = len(ib.frames)
        with pytest.raises(OrderNotSent):
            place_order_checked(ib, _BHP, order, ib.placeOrder)
        assert ib.frames[before:] == [] and ib.wrapper.trades == {} and order.orderId == 0

    @pytest.mark.parametrize('end', _ENDINGS)
    def test_a_socket_closed_after_the_frame_was_written_does_not_raise(self, end):
        """The other side of the proof: once the frame is written the
        hand-over has RETURNED, with the Trade on record. Nothing raises for
        that order afterwards; the session marks it Disconnected, which is a
        fact about the transport and not about the order."""
        ib, order = _ready(), _exit_order()
        before = len(ib.frames)

        trade = place_order_checked(ib, _BHP, order, ib.placeOrder)

        assert _order_frames(ib, before) == [41], 'the order frame was not written'
        assert ib.trades() == [trade] and trade.order is order
        end(ib)
        assert trade.orderStatus.status == OrderStatus.Disconnected

    def test_the_trade_is_on_record_under_the_key_the_proof_looks_under(self):
        ib, order = _ready(), _exit_order()
        trade = place_order_checked(ib, _BHP, order, ib.placeOrder)
        wrapper = ib.wrapper
        assert wrapper.trades[wrapper.orderKey(wrapper.clientId, order.orderId, order.permId)] is trade
        assert (order.clientId, wrapper.clientId) == (7, 7)

    @pytest.mark.parametrize('end', _ENDINGS)
    def test_inside_the_teardown_a_refused_resend_of_a_live_order_is_not_the_proof(self, end):
        """The Trade clause of the proof, on the real library. While a closed
        socket is being torn down the client already reports not connected and
        the session still has its Trades - that is where ib_async tells every
        listener that an order is Disconnected. A hand-over of the SAME id
        made there is refused like any other, and the Trade on record is what
        keeps that refusal from reading "nothing was ever sent under this id":
        the order is at the gateway."""
        ib, order = _ready(), _exit_order()
        place_order_checked(ib, _BHP, order, ib.placeOrder)
        seen = []

        def resend(trade):
            wrapper = ib.wrapper
            seen.append((ib.client.isConnected(),
                         wrapper.orderKey(wrapper.clientId, order.orderId, order.permId) in wrapper.trades))
            try:
                place_order_checked(ib, _BHP, order, ib.placeOrder)
            except ConnectionError as refused:
                seen.append(refused)

        ib.orderStatusEvent += resend
        before = len(ib.frames)
        end(ib)

        assert seen[0] == (False, True), 'the client is closed and the Trade is still on record'
        assert type(seen[1]) is ConnectionError and str(seen[1]) == 'Not connected'
        assert ib.frames[before:] == []

    @pytest.mark.parametrize('end', _ENDINGS)
    def test_a_session_that_has_closed_has_forgotten_what_it_sent(self, end):
        """What the proof does NOT say, pinned so that nobody leans on it. Once
        the teardown is over ib_async has wiped the session's Trades and its
        client id, so an id handed over a SECOND time after that reads as not
        sent although its first hand-over went out. The proof is about one
        hand-over; it is "this order was never sent" only because MMR hands
        an order id over once (tests/test_send_refused_by_a_closed_socket.py
        holds that for every order path)."""
        ib, order = _ready(), _exit_order()
        place_order_checked(ib, _BHP, order, ib.placeOrder)
        assert _order_frames(ib) == [41]
        end(ib)
        assert ib.trades() == [] and ib.wrapper.trades == {} and ib.wrapper.clientId == -1
        with pytest.raises(OrderNotSent):
            place_order_checked(ib, _BHP, order, ib.placeOrder)
        assert _order_frames(ib) == [41], 'the second hand-over wrote a frame'

    @pytest.mark.parametrize('failure', [ConnectionError('Not connected'), BrokenPipeError(32, 'Broken pipe'),
                                         RuntimeError('the transport is closing')],
                             ids=lambda e: type(e).__name__)
    def test_a_write_that_fails_while_the_client_reports_connected_is_not_the_proof(self, failure):
        """With the socket up the library's check has passed and the frame is
        on its way to the transport: whatever is raised from there on - in the
        library's own words, even - says nothing about what was written."""
        ib, order = _ready(), _exit_order()

        def write(frame):
            raise failure

        ib.client.conn.sendMsg = write
        with pytest.raises(type(failure)) as raised:
            place_order_checked(ib, _BHP, order, ib.placeOrder)
        assert raised.value is failure and not isinstance(raised.value, OrderNotSent)
        assert ib.client.isConnected() is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize('end', _ENDINGS)
    async def test_the_adapter_lets_the_proof_through_as_it_is(self, end):
        """IBAIORx.subscribe_place_order - the one caller - raises OrderNotSent
        itself (it is not turned into a failed observable), and publishes no
        Trade for an order that was not sent."""
        from trader.common.reactivex import EventSubject
        from trader.listeners.ibreactive import IBAIORx
        ib, order = _ready(), _exit_order()
        adapter = IBAIORx.__new__(IBAIORx)
        adapter.ib = ib
        adapter.trades_subject = EventSubject(ib.orderStatusEvent)
        published = []
        adapter.trades_subject.subscribe(on_next=published.append)
        try:
            end(ib)
            before = len(ib.frames)
            with pytest.raises(OrderNotSent):
                await adapter.subscribe_place_order(_BHP, order)
            assert published == [] and ib.frames[before:] == [] and ib.trades() == []
        finally:
            adapter.trades_subject.dispose()

    @pytest.mark.asyncio
    async def test_the_adapter_hands_the_order_to_the_ib_object_it_holds_when_it_is_called(self):
        """A reconnect replaces the adapter's IB object. The hand-over and the
        check read ONE object: an order handed to the new, connected session
        goes out on it, whatever the old one would have said."""
        from trader.common.reactivex import EventSubject
        from trader.listeners.ibreactive import IBAIORx
        old, new, order = _ready(), _ready(next_valid_id=90), _exit_order()
        old.disconnect()
        adapter = IBAIORx.__new__(IBAIORx)
        adapter.ib = new
        adapter.trades_subject = EventSubject(new.orderStatusEvent)
        try:
            observable = await adapter.subscribe_place_order(_BHP, order)
            trade = await observable
            assert _order_frames(new) == [41] and new.trades() == [trade] and old.trades() == []
        finally:
            adapter.trades_subject.dispose()
