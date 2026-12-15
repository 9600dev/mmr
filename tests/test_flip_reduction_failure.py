"""A position-crossing order whose REDUCTION fails sends nothing else, and says so.

A flip (held +100, SELL 110) is placed as its two real halves: the reduction of
the position, which no gate may refuse, and then the opening remainder, which
faces every gate. This file is about the moment in between. If the reduction
is not accepted the position is not what the opening half was sized against,
so the opening half must not go out on top of it - whatever the reason the
reduction failed:

  * DEFERRED    another owner's working stops hold every share (nothing sent);
  * no receipt  the send failed or never answered (the order MAY be working);
  * rejected    the broker refused the reduction after acknowledging it.

and when the reduction did go out, what is reported for the opening half must
distinguish "the gates refused it" (nothing sent, REJECTED) from "its send
failed" (it may be working, UNKNOWN).

Before this file every flip test had a reduction that succeeded: the guard
that withholds the opening half could be deleted on either path, and the
UNKNOWN branch of the report could be replaced by REJECTED, with every test
green (assessment of 2026-12-10, gap register G11).

Everything above the broker adapter is production code: TraderServiceApi,
Trader (durable intent journal on a temp database), the splitter, the real
TradeExecutioner and RiskGate, and a real EventStore. The event store matters:
the review fixture's in-memory one raises on a naive / aware timestamp
comparison once any order has been cancelled, and a gate evaluation that
raises reads exactly like a refusal - an opening half would look withheld for
the wrong reason. Only the broker is a fake: it acknowledges, never fills, and
can be told to lose a send or to reject an order.

One asymmetry is stated here rather than tested: the direct path
(`mmr buy` / `sell` / `close`) does not wait for the broker's verdict on the
reduction before it sends the opening half, so a rejection that arrives AFTER
the acknowledgement is invisible to it. The expressive path waits (up to 8 s)
and is tested below. That difference is reported to the owner, not pinned.

The last section asks all of it again in a SECOND INSTRUMENT: an option on the
same ticker, 100 shares a contract, held beside a larger position in the stock
and beside another account's, with the stock's own stops working throughout.
The first sections are one instrument in one account, and a guard that held
for the stock alone - "after a failed reduction, stop, if this is a stock" -
passed every one of them (review of 2026-12-10).

And once more for a flip SIZED BY AN AMOUNT (`mmr sell AUDIT --amount 1265`
against 100 held): no quantity on the wire, the direct path sizes the order
itself and splits the order it built. Every flip before that section carries
a quantity, and "after a failed reduction the opening half is sent anyway, if
the order was sized from an amount" passed all of them (third review of the
package).
"""
import datetime as dt
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from ib_async import Option, Order, OrderStatus, Position, Stock, Trade

from quote_support import live_at_each_read, live_now
from review.test_review_order_contract import _coordinated_trader
from trader.data.event_store import EventStore, EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.proposal import ExecutionSpec
from trader.trading.risk_gate import RiskGate, RiskInputs, RiskLimits
from trader.trading.trading_filter import TradingFilter

_OTHER_ACCOUNT = 'DU_NOT_OURS'
_NET_LIQUIDATION = 10_000_000.0          # CAD: the account's base currency is not the instrument's
_STARTED = dt.datetime(2026, 12, 8, 9, 0)

# (path, held, action, quantity, reduction, opening): a long flipped short through each
# path, and a fractional short flipped long.
_FLIPS = [
    pytest.param('direct', 100.0, 'SELL', 110.0, 100.0, 10.0, id='direct-long'),
    pytest.param('direct', -37.5, 'BUY', 50.25, 37.5, 12.75, id='direct-short'),
    pytest.param('expressive', 100.0, 'SELL', 110.0, 100.0, 10.0, id='expressive-long'),
    pytest.param('expressive', -37.5, 'BUY', 50.25, 37.5, 12.75, id='expressive-short'),
]


def _stock():
    return Stock('AUDIT', 'SMART', 'USD', conId=100, primaryExchange='NASDAQ')


def _close(trader):
    tracker = trader.order_tracker
    try:
        tracker.close(timeout=2)
    finally:
        if getattr(tracker, '_journal', None) is not None:
            tracker._journal.close()
        journal = getattr(trader, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


@pytest.fixture
def server(tmp_path):
    """Factory for a trading server holding ``held`` AUDIT, with every gate open."""
    made = []

    def make(held):
        trader = _coordinated_trader(tmp_path, held=held)
        in_memory = trader.order_tracker
        trader.event_store = EventStore(trader.duckdb_path)
        trader.order_tracker = OrderLifecycleTracker(trader.event_store)
        in_memory.close(timeout=1)
        in_memory._journal.close()
        in_memory._temporary.cleanup()
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
        trader.startup_time = _STARTED               # every refusal formats it
        # The position as ib_async 3 delivers it: Decimals.
        trader.get_positions = lambda: [Position(trader.ib_account, _stock(), Decimal(str(trader.inventory)),
                                                 Decimal('7'))]
        quote = SimpleNamespace(contract=_stock(), bid=8.0, ask=10.0, last=9.0, close=9.5)
        trader.client.get_snapshot = live_at_each_read(AsyncMock(return_value=quote))
        trader.client.ib.tickers = lambda: [quote]
        trader.client.ib.accountValues = lambda: [
            SimpleNamespace(account=trader.ib_account, tag='NetLiquidation', currency='CAD',
                            value=str(_NET_LIQUIDATION)),
            SimpleNamespace(account=trader.ib_account, tag='ExchangeRate', currency='USD', value='1.25'),
            SimpleNamespace(account=_OTHER_ACCOUNT, tag='ExchangeRate', currency='USD', value='99'),
        ]
        trader.gather_risk_inputs = lambda: RiskInputs(
            open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True,
            portfolio_value=_NET_LIQUIDATION, portfolio_value_evaluable=True)
        trader.check_order_margin = AsyncMock(return_value={
            'initMarginAfter': 100.0, 'equityWithLoanAfter': _NET_LIQUIDATION})
        made.append(trader)
        return trader

    yield make
    for trader in made:
        _close(trader)


def _working_stop(trader, order_id, action, quantity, *, owner, account=None):
    """A stop that is already working at the broker when the flip arrives."""
    order = Order(orderId=order_id, clientId=7, action=action, totalQuantity=quantity, orderType='STP',
                  auxPrice=5.0, account=account or trader.ib_account, orderRef=owner, tif='GTC')
    trade = Trade(_stock(), order, OrderStatus(orderId=order_id, status='Submitted',
                                               filled=Decimal(0), remaining=Decimal(str(quantity))))
    trader.placed.append(trade)
    return trade


def _foreign_stops(trader, action, reduction):
    """Two stops of a STRATEGY that together hold every share of the position,
    and one of the same size in another account that holds none of ours."""
    first = reduction * 0.6
    stops = [_working_stop(trader, 7301, action, first, owner='orb_other'),
             _working_stop(trader, 7302, action, reduction - first, owner='orb_other')]
    _working_stop(trader, 7399, action, reduction, owner='orb_other', account=_OTHER_ACCOUNT)
    return stops


def _broker(trader, *, lose_send=None, error=None, reject_send=None):
    """Record every order handed to the broker. Optionally the n-th send raises
    ``error`` (no receipt), or the broker reports the n-th order Inactive right
    after acknowledging it (a rejection)."""
    acknowledge = trader.client.subscribe_place_order.side_effect
    sends = []

    async def place(contract, order):
        sends.append((order.action, float(order.totalQuantity)))
        if len(sends) == lose_send:
            raise error
        receipt = await acknowledge(contract, order)
        if len(sends) == reject_send:
            trade = trader.placed[-1]
            trade.orderStatus.status = 'Inactive'
            trader.order_tracker.on_trade(trade)
        return receipt

    trader.client.subscribe_place_order.side_effect = place
    return sends


async def _flip(trader, path, action, quantity, intent):
    api = TraderServiceApi(trader)
    if path == 'direct':
        return await api.place_order_simple(
            _stock(), action, equity_amount=None, quantity=quantity, limit_price=None,
            market_order=True, client_intent_id=intent)
    return await api.place_expressive_order(
        _stock(), action, quantity, ExecutionSpec().to_dict(), client_intent_id=intent)


def _outcome(result):
    """The two-halves report, wherever this path puts it (None when there is none)."""
    return result.obj if isinstance(result.obj, dict) else getattr(result, 'execution_outcome', None)


def _journal(trader, intent):
    return trader.server_order_journal().get(intent)


def _submissions(trader):
    """(action, quantity, stamped exit-class) of every submission in the audit trail."""
    events = trader.event_store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_SUBMITTED)
    return sorted((e.action, e.quantity, bool(e.metadata.get('exit_class'))) for e in events)


# --------------------------------------------------------------------------- control

@pytest.mark.asyncio
@pytest.mark.parametrize('path, held, action, quantity, reduction, opening', _FLIPS)
async def test_control_with_nothing_in_the_way_both_halves_go_out(
        server, path, held, action, quantity, reduction, opening):
    """Without this the tests below would pass on a harness that cannot open at all."""
    trader = server(held)
    sends = _broker(trader)
    result = await _flip(trader, path, action, quantity, 'flip-control')
    assert sends == [(action, reduction), (action, opening)], result.error
    outcome = _outcome(result)
    assert outcome['reduction']['status'] == 'SUBMITTED' and outcome['opening']['status'] == 'SUBMITTED'
    assert _submissions(trader) == sorted([(action, reduction, True), (action, opening, False)])
    assert _journal(trader, 'flip-control')['status'] == 'SUBMITTED'


# --------------------------------------------------------------------------- the reduction is DEFERRED

@pytest.mark.asyncio
@pytest.mark.parametrize('path, held, action, quantity, reduction, opening', _FLIPS)
async def test_a_deferred_reduction_sends_nothing_at_all(
        server, path, held, action, quantity, reduction, opening):
    """Another owner's stops hold every share. The close waits for that owner;
    the opening half must wait with it - sent alone it would add ``opening``
    shares of new exposure beside a position that is still fully held."""
    trader = server(held)
    stops = _foreign_stops(trader, action, reduction)
    sends = _broker(trader)

    result = await _flip(trader, path, action, quantity, 'flip-deferred')

    assert sends == [], f'{sends} went to the broker although the reduction was deferred'
    assert not result.is_success()
    assert 'DEFERRED' in result.error
    for stop in stops:                                   # the reply names what holds the shares
        assert str(stop.order.orderId) in result.error and 'orb_other' in result.error
    assert _outcome(result) is None                      # no half is reported as submitted
    # The other owner's protection is left exactly as it was.
    assert [stop.orderStatus.status for stop in stops] == ['Submitted', 'Submitted']
    trader.client.ib.cancelOrder.assert_not_called()
    # Nothing was sent, so the intent may be tried again under the same id.
    claim = _journal(trader, 'flip-deferred')
    assert claim['status'] == 'RETRYABLE' and claim['orders'] == []
    assert _submissions(trader) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path, held, action, quantity, reduction, opening', _FLIPS)
async def test_the_deferred_flip_goes_out_whole_once_the_other_owner_is_gone(
        server, path, held, action, quantity, reduction, opening):
    """Withheld is not lost: the same intent, re-sent after the stops are
    retired, places the reduction and then the opening half."""
    trader = server(held)
    stops = _foreign_stops(trader, action, reduction)
    sends = _broker(trader)
    assert not (await _flip(trader, path, action, quantity, 'flip-retried')).is_success()
    for stop in stops:
        stop.orderStatus.status = 'Cancelled'            # their owner retired them

    result = await _flip(trader, path, action, quantity, 'flip-retried')

    assert sends == [(action, reduction), (action, opening)], result.error
    assert _journal(trader, 'flip-retried')['status'] == 'SUBMITTED'


@pytest.mark.asyncio
@pytest.mark.parametrize('path, held, action, quantity, reduction, opening', _FLIPS)
async def test_a_reduction_deferred_because_the_order_book_is_unreadable_sends_nothing(
        server, path, held, action, quantity, reduction, opening):
    """Unreadable is not empty: the broker's working orders decide whether this
    close would be a second executable reduction of the same shares."""
    trader = server(held)
    sends = _broker(trader)

    def unreadable():
        raise ConnectionError('socket closed')

    trader.client.ib.openTrades = unreadable
    result = await _flip(trader, path, action, quantity, 'flip-unreadable')

    assert sends == []
    assert not result.is_success() and 'DEFERRED' in result.error
    assert _journal(trader, 'flip-unreadable')['status'] == 'RETRYABLE'


# --------------------------------------------------------------------------- the reduction has no receipt

@pytest.mark.asyncio
@pytest.mark.parametrize('lost', [ConnectionError('socket closed'), TimeoutError('no receipt')],
                         ids=['send-raises', 'send-times-out'])
@pytest.mark.parametrize('path, held, action, quantity, reduction, opening', _FLIPS)
async def test_a_reduction_without_a_receipt_sends_nothing_else(
        server, path, held, action, quantity, reduction, opening, lost):
    """The reduction may or may not be working. An opening half sent now is
    sized against a position nobody knows."""
    trader = server(held)
    sends = _broker(trader, lose_send=1, error=lost)

    result = await _flip(trader, path, action, quantity, 'flip-lost')

    assert sends == [(action, reduction)], f'after the lost reduction the broker was sent {sends[1:]}'
    assert not result.is_success()
    assert 'UNKNOWN' in result.error
    assert not getattr(result, 'not_submitted', False)   # never "nothing was sent" for a send of unknown fate
    claim = _journal(trader, 'flip-lost')
    assert claim['status'] == 'UNKNOWN' and len(claim['orders']) == 1

    # The same intent re-sent does not place the reduction a second time.
    again = await _flip(trader, path, action, quantity, 'flip-lost')
    assert sends == [(action, reduction)]
    assert not again.is_success() and 'UNKNOWN' in again.error


# --------------------------------------------------------------------------- the reduction is rejected

@pytest.mark.asyncio
@pytest.mark.parametrize('held, action, quantity, reduction, opening',
                         [pytest.param(100.0, 'SELL', 110.0, 100.0, 10.0, id='long'),
                          pytest.param(-37.5, 'BUY', 50.25, 37.5, 12.75, id='short')])
async def test_a_reduction_the_broker_rejected_sends_nothing_else(
        server, held, action, quantity, reduction, opening):
    """Expressive path (approve, the AutoExecutor): the reduction is
    acknowledged, then reported Inactive. See the module docstring for why the
    direct path has no such test."""
    trader = server(held)
    sends = _broker(trader, reject_send=1)

    result = await _flip(trader, 'expressive', action, quantity, 'flip-rejected')

    assert sends == [(action, reduction)], f'after the rejected reduction the broker was sent {sends[1:]}'
    assert not result.is_success()
    assert 'rejected' in result.error.lower()
    assert _outcome(result) is None                      # no half is reported as submitted
    # Whatever the journal calls it, it does not say the flip (or its reduction) went out.
    assert _journal(trader, 'flip-rejected')['status'] not in ('SUBMITTED', 'PARTIAL')


# --------------------------------------------------------------------------- the reduction went out; the opening half did not

@pytest.mark.asyncio
@pytest.mark.parametrize('path, held, action, quantity, reduction, opening', _FLIPS)
async def test_an_opening_half_whose_send_failed_is_reported_unknown(
        server, path, held, action, quantity, reduction, opening):
    """It may be working. Reported REJECTED, the caller believes nothing was
    sent and the reconciliation that would find the order is never run."""
    trader = server(held)
    sends = _broker(trader, lose_send=2, error=ConnectionError('socket closed'))

    result = await _flip(trader, path, action, quantity, 'flip-half-lost')

    assert sends == [(action, reduction), (action, opening)]
    outcome = _outcome(result)
    assert outcome['reduction']['status'] == 'SUBMITTED'
    assert outcome['reduction']['order_ids'] == [trader.placed[-1].order.orderId]
    assert outcome['opening']['status'] == 'UNKNOWN'
    assert outcome['opening']['quantity'] == opening
    # The reply itself says so, on both paths (the SDK and the CLI read this text).
    assert 'PARTIAL' in result.error and 'UNKNOWN' in result.error
    if path == 'direct':
        assert result.error.startswith('PARTIAL: reduction SUBMITTED; opening UNKNOWN')
    else:
        assert not result.is_success()
    assert not getattr(result, 'not_submitted', False)
    assert _journal(trader, 'flip-half-lost')['status'] == 'UNKNOWN'


@pytest.mark.asyncio
@pytest.mark.parametrize('path, held, action, quantity, reduction, opening', _FLIPS)
async def test_an_opening_half_the_gates_refused_is_reported_rejected(
        server, path, held, action, quantity, reduction, opening):
    """The other side of the same report: a gate refusal sent nothing, and
    calling it UNKNOWN would freeze the intent behind a reconciliation that
    has nothing to find."""
    trader = server(held)
    trader.risk_gate.trading_filter = TradingFilter(denylist=['AUDIT'])
    sends = _broker(trader)

    result = await _flip(trader, path, action, quantity, 'flip-half-refused')

    assert sends == [(action, reduction)]                # the close is never refused by the filter
    outcome = _outcome(result)
    assert outcome['reduction']['status'] == 'SUBMITTED'
    assert outcome['opening']['status'] == 'REJECTED'
    assert outcome['opening']['quantity'] == opening
    assert 'denylist' in outcome['opening']['error']
    assert 'PARTIAL' in result.error and 'denylist' in result.error
    if path == 'direct':
        assert result.error.startswith('PARTIAL: reduction SUBMITTED; opening REJECTED')
    else:
        assert not result.is_success()
    assert _journal(trader, 'flip-half-refused')['status'] == 'PARTIAL'
    assert _submissions(trader) == [(action, reduction, True)]


# --------------------------------------------------------------------------- a second instrument
#
# The flip is now in an option on the same ticker: its own conId, 100 shares a contract.
# The account holds a larger position in the stock on the same side, protected by stops of
# the very owner whose stops hold the option below; another account holds both instruments
# on the other side and has a stop working in the option. None of that is the option's - a
# position or an order in one instrument, or one account, must never count for another.

def _option():
    return Option('AUDIT', '20271217', 20, 'C', 'SMART', multiplier='100', currency='USD', conId=200)


# (path, held, action, quantity, reduction, opening), in contracts.
_OPTION_FLIPS = [
    pytest.param('direct', -30.5, 'BUY', 50.25, 30.5, 19.75, id='direct-short'),
    pytest.param('direct', 12.0, 'SELL', 20.0, 12.0, 8.0, id='direct-long'),
    pytest.param('expressive', -30.5, 'BUY', 50.25, 30.5, 19.75, id='expressive-short'),
    pytest.param('expressive', 12.0, 'SELL', 20.0, 12.0, 8.0, id='expressive-long'),
]


def _stop_on(contract, trader, order_id, action, quantity, **whose):
    """``_working_stop``, on ``contract``."""
    trade = _working_stop(trader, order_id, action, quantity, **whose)
    trade.contract = contract
    return trade


@pytest.fixture
def option_book(server):
    """Factory for the server above holding ``held`` contracts of the option. Positions are
    read as production reads them - ``Trader.get_positions`` over the broker's report, which
    lists the other account's rows too, first."""
    def make(held):
        trader = server(0)
        del trader.get_positions                         # the stub above: use Trader.get_positions
        broker = trader.client.ib
        trader._positions_synced_ib = broker             # this connection has synced: empty means flat
        side = 1 if held > 0 else -1
        rows = [Position(_OTHER_ACCOUNT, _option(), Decimal(-5000 * side), Decimal('7')),
                Position(_OTHER_ACCOUNT, _stock(), Decimal(-40 * side), Decimal('7')),
                Position(trader.ib_account, _stock(), Decimal(500 * side), Decimal('7')),
                Position(trader.ib_account, _option(), Decimal(str(held)), Decimal('7'))]
        broker.positions = lambda account='': [row for row in rows if not account or row.account == account]
        quotes = {100: SimpleNamespace(contract=_stock(), bid=8.0, ask=10.0, last=9.0, close=9.5),
                  200: SimpleNamespace(contract=_option(), bid=1.5, ask=2.5, last=2.0, close=2.25)}

        async def snapshot(contract, delayed=False):
            return live_now(quotes[contract.conId])

        trader.client.get_snapshot = snapshot
        broker.tickers = lambda: list(quotes.values())
        closing = 'SELL' if held > 0 else 'BUY'
        _working_stop(trader, 7201, closing, 300, owner='orb_other')            # the stock's own stops
        _working_stop(trader, 7202, closing, 200, owner='orb_other')
        _stop_on(_option(), trader, 7299, closing, abs(held), owner='orb_other', account=_OTHER_ACCOUNT)
        return trader

    return make


async def _option_flip(trader, path, action, quantity, intent):
    api = TraderServiceApi(trader)
    if path == 'direct':
        return await api.place_order_simple(
            _option(), action, equity_amount=None, quantity=quantity, limit_price=None,
            market_order=True, client_intent_id=intent)
    return await api.place_expressive_order(
        _option(), action, quantity, ExecutionSpec().to_dict(), client_intent_id=intent)


def _nothing_else_was_touched(trader, standing):
    """Every order that was working before the flip still is and nobody asked to cancel it,
    and whatever was sent is in the option, for the pinned account."""
    assert [trade.orderStatus.status for trade in standing] == ['Submitted'] * len(standing)
    asked_to_cancel = {call.args[0].orderId for call in trader.client.ib.cancelOrder.call_args_list}
    assert not asked_to_cancel & {trade.order.orderId for trade in standing}
    for trade in trader.placed[len(standing):]:
        assert (trade.contract.conId, trade.order.account) == (200, trader.ib_account)


@pytest.mark.asyncio
@pytest.mark.parametrize('path, held, action, quantity, reduction, opening', _OPTION_FLIPS)
async def test_control_in_the_option_both_halves_go_out_past_the_stops_in_the_stock(
        option_book, path, held, action, quantity, reduction, opening):
    """What makes the failures below findings: here nothing holds the option, and the flip
    goes out whole - although stops of ``orb_other`` hold every share of the stock, and the
    other account has a stop of exactly this size in the option."""
    trader = option_book(held)
    standing = list(trader.placed)
    sends = _broker(trader)

    result = await _option_flip(trader, path, action, quantity, 'option-control')

    assert sends == [(action, reduction), (action, opening)], result.error
    outcome = _outcome(result)
    assert outcome['reduction']['status'] == 'SUBMITTED' and outcome['opening']['status'] == 'SUBMITTED'
    assert _submissions(trader) == sorted([(action, reduction, True), (action, opening, False)])
    assert _journal(trader, 'option-control')['status'] == 'SUBMITTED'
    _nothing_else_was_touched(trader, standing)


def _another_owner_holds_every_contract(trader, action, reduction):
    quarter = reduction / 4                              # two stops of different sizes, no rounding
    _stop_on(_option(), trader, 7301, action, quarter, owner='orb_other')
    _stop_on(_option(), trader, 7302, action, reduction - quarter, owner='orb_other')
    return _broker(trader)


def _the_order_book_is_unreadable(trader, action, reduction):
    def unreadable():
        raise ConnectionError('socket closed')

    trader.client.ib.openTrades = unreadable
    return _broker(trader)


def _the_send_raises(trader, action, reduction):
    return _broker(trader, lose_send=1, error=ConnectionError('socket closed'))


def _the_send_times_out(trader, action, reduction):
    return _broker(trader, lose_send=1, error=TimeoutError('no receipt'))


def _the_broker_rejects_it(trader, action, reduction):
    return _broker(trader, reject_send=1)


# what becomes of the reduction -> (how; the paths it is asked on; how many orders the broker
# is handed; what the reply says; what the journal says - None: only that it does not say
# "sent"). The direct path does not wait for the broker's verdict (module docstring).
_FAILED_REDUCTIONS = {
    'another owner holds every contract': (
        _another_owner_holds_every_contract, ('direct', 'expressive'), 0, 'deferred', 'RETRYABLE'),
    'the order book is unreadable': (
        _the_order_book_is_unreadable, ('direct', 'expressive'), 0, 'deferred', 'RETRYABLE'),
    'the send raises': (_the_send_raises, ('direct', 'expressive'), 1, 'unknown', 'UNKNOWN'),
    'the send times out': (_the_send_times_out, ('direct', 'expressive'), 1, 'unknown', 'UNKNOWN'),
    'the broker rejects it': (_the_broker_rejects_it, ('expressive',), 1, 'rejected', None),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('failure, path, held, action, quantity, reduction, opening', [
    pytest.param(failure, *flip.values, id=f'{flip.id}-{failure.replace(" ", "-")}')
    for failure, (_, paths, *_) in _FAILED_REDUCTIONS.items()
    for flip in _OPTION_FLIPS if flip.values[0] in paths])
async def test_in_the_option_a_flip_whose_reduction_fails_sends_nothing_else(
        option_book, failure, path, held, action, quantity, reduction, opening):
    """Sent after a reduction that failed, the opening half is ``opening`` contracts - a
    hundred shares each - of new exposure on top of a position nobody closed."""
    arrange, _, handed, says, journaled = _FAILED_REDUCTIONS[failure]
    trader = option_book(held)
    sends = arrange(trader, action, reduction)
    standing = list(trader.placed)

    result = await _option_flip(trader, path, action, quantity, 'option-flip')

    assert sends == [(action, reduction)] * handed, (
        f'{failure}: the broker was handed {sends}; all it may see of this flip is its reduction, '
        f'{"once" if handed else "and not even that"}')
    assert not result.is_success()
    assert says in (result.error or '').lower()
    assert not handed or not getattr(result, 'not_submitted', False)     # never "nothing was sent" after a send
    claim = _journal(trader, 'option-flip')
    assert claim['status'] not in ('SUBMITTED', 'PARTIAL')
    assert journaled is None or claim['status'] == journaled
    _nothing_else_was_touched(trader, standing)

    # Asked again under the same intent, with nothing changed: still nothing more.
    again = await _option_flip(trader, path, action, quantity, 'option-flip')
    assert sends == [(action, reduction)] * handed and not again.is_success()


@pytest.mark.asyncio
@pytest.mark.parametrize('path, held, action, quantity, reduction, opening', _OPTION_FLIPS)
async def test_in_the_option_the_deferred_flip_goes_out_whole_once_the_other_owner_is_gone(
        option_book, path, held, action, quantity, reduction, opening):
    trader = option_book(held)
    sends = _another_owner_holds_every_contract(trader, action, reduction)
    assert not (await _option_flip(trader, path, action, quantity, 'option-retried')).is_success()
    for stop in trader.placed[-2:]:
        stop.orderStatus.status = 'Cancelled'            # their owner retired them

    result = await _option_flip(trader, path, action, quantity, 'option-retried')

    assert sends == [(action, reduction), (action, opening)], result.error
    assert _journal(trader, 'option-retried')['status'] == 'SUBMITTED'


@pytest.mark.asyncio
@pytest.mark.parametrize('path, held, action, quantity, reduction, opening', _OPTION_FLIPS)
async def test_in_the_option_an_opening_half_whose_send_failed_is_reported_unknown(
        option_book, path, held, action, quantity, reduction, opening):
    trader = option_book(held)
    standing = list(trader.placed)
    sends = _broker(trader, lose_send=2, error=ConnectionError('socket closed'))

    result = await _option_flip(trader, path, action, quantity, 'option-half-lost')

    assert sends == [(action, reduction), (action, opening)]
    outcome = _outcome(result)
    assert (outcome['reduction']['status'], outcome['reduction']['quantity']) == ('SUBMITTED', reduction)
    assert (outcome['opening']['status'], outcome['opening']['quantity']) == ('UNKNOWN', opening)
    reply = result.error or ''
    assert 'PARTIAL' in reply and 'UNKNOWN' in reply, f'the reply does not say what became of the halves: {reply!r}'
    assert not getattr(result, 'not_submitted', False)
    assert _journal(trader, 'option-half-lost')['status'] == 'UNKNOWN'
    _nothing_else_was_touched(trader, standing)


@pytest.mark.asyncio
@pytest.mark.parametrize('path, held, action, quantity, reduction, opening', _OPTION_FLIPS)
async def test_in_the_option_an_opening_half_the_gates_refused_is_reported_rejected(
        option_book, path, held, action, quantity, reduction, opening):
    """The filter denies options, not the ticker: the stock could be traded."""
    trader = option_book(held)
    trader.risk_gate.trading_filter = TradingFilter(deny_sec_types=['OPT'])
    standing = list(trader.placed)
    sends = _broker(trader)

    result = await _option_flip(trader, path, action, quantity, 'option-half-refused')

    assert sends == [(action, reduction)]                # the close is never refused by the filter
    outcome = _outcome(result)
    assert (outcome['reduction']['status'], outcome['reduction']['quantity']) == ('SUBMITTED', reduction)
    assert (outcome['opening']['status'], outcome['opening']['quantity']) == ('REJECTED', opening)
    reply = result.error or ''
    assert 'PARTIAL' in reply and 'sec_type' in reply, f'the reply does not say what was refused and why: {reply!r}'
    assert _journal(trader, 'option-half-refused')['status'] == 'PARTIAL'
    assert _submissions(trader) == [(action, reduction, True)]
    _nothing_else_was_touched(trader, standing)


# --------------------------------------------------------------------------- a flip sized by an amount
#
# Only the direct RPC takes an amount: the account's base currency (CAD at 1.25 per USD here),
# given a size by the server at the side of the quote the order pays. 1265 CAD is 1012 USD,
# which sells 126 shares of the stock at a bid of 8; 1015 CAD is 812 USD, which buys 3
# contracts of the option at 250 each. In both books that is more than the position holds.

#
# The third flip carries the quantity as well as the amount (the SDK sends both when it is
# given both): 812 USD buy 81 shares at an ask of 10, and 81 is the quantity. "An amount is
# present" keys a wrong branch as readily as "no quantity is".

# (the book - fixture and position -, the instrument, action, amount in CAD, the quantity sent
# with it, reduction, opening)
_AMOUNT_FLIPS = [
    pytest.param('server', 100.0, _stock, 'SELL', 1265.0, None, 100.0, 26.0, id='long-in-the-stock'),
    pytest.param('option_book', -1.5, _option, 'BUY', 1015.0, None, 1.5, 1.5, id='short-in-the-option'),
    pytest.param('server', -37.5, _stock, 'BUY', 1015.0, 81.0, 37.5, 43.5,
                 id='short-in-the-stock-with-the-quantity-as-well'),
]
_ASKED_ON_THE_DIRECT_PATH = [failure for failure, (_, paths, *_) in _FAILED_REDUCTIONS.items() if 'direct' in paths]


async def _flip_by_amount(trader, contract, action, amount, quantity, intent):
    return await TraderServiceApi(trader).place_order_simple(
        contract, action, equity_amount=amount, quantity=quantity, limit_price=None,
        market_order=True, client_intent_id=intent)


def _fail_the_reduction(failure, contract, trader, action, reduction):
    """``_FAILED_REDUCTIONS[failure]``, in ``contract``."""
    if failure != 'another owner holds every contract':
        return _FAILED_REDUCTIONS[failure][0](trader, action, reduction)
    quarter = reduction / 4                              # two stops of different sizes, no rounding
    _stop_on(contract, trader, 7301, action, quarter, owner='orb_other')
    _stop_on(contract, trader, 7302, action, reduction - quarter, owner='orb_other')
    return _broker(trader)


def _left_alone(trader, standing):
    """Every order that was working before the flip still is, and nobody asked to cancel one."""
    assert [trade.orderStatus.status for trade in standing] == ['Submitted'] * len(standing)
    asked_to_cancel = {call.args[0].orderId for call in trader.client.ib.cancelOrder.call_args_list}
    assert not asked_to_cancel & {trade.order.orderId for trade in standing}


@pytest.mark.asyncio
@pytest.mark.parametrize('book, held, contract, action, amount, quantity, reduction, opening', _AMOUNT_FLIPS)
async def test_control_a_flip_sized_by_an_amount_goes_out_as_its_two_halves(
        request, book, held, contract, action, amount, quantity, reduction, opening):
    """What makes the failures below findings, and the check of the sizes above: with nothing in
    the way the amount is split like any other flip - the shares that close go out first, as an
    exit, and the shares that open follow as the new exposure they are."""
    trader = request.getfixturevalue(book)(held)
    sends = _broker(trader)

    result = await _flip_by_amount(trader, contract(), action, amount, quantity, 'amount-control')

    assert sends == [(action, reduction), (action, opening)], result.error
    outcome = _outcome(result)
    assert (outcome['reduction']['status'], outcome['reduction']['quantity']) == ('SUBMITTED', reduction)
    assert (outcome['opening']['status'], outcome['opening']['quantity']) == ('SUBMITTED', opening)
    # The audit trail tells the two apart: only the half that opens counts as new exposure.
    assert _submissions(trader) == sorted([(action, reduction, True), (action, opening, False)])
    assert _journal(trader, 'amount-control')['status'] == 'SUBMITTED'


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', _ASKED_ON_THE_DIRECT_PATH)
@pytest.mark.parametrize('book, held, contract, action, amount, quantity, reduction, opening', _AMOUNT_FLIPS)
async def test_a_flip_sized_by_an_amount_whose_reduction_fails_sends_nothing_else(
        request, book, held, contract, action, amount, quantity, reduction, opening, failure):
    """Sent after a reduction that failed, the opening half is new exposure on top of a position
    nobody closed - however the order came by its size."""
    _, _, handed, says, journaled = _FAILED_REDUCTIONS[failure]
    trader = request.getfixturevalue(book)(held)
    sends = _fail_the_reduction(failure, contract(), trader, action, reduction)
    standing = list(trader.placed)

    result = await _flip_by_amount(trader, contract(), action, amount, quantity, 'amount-flip')

    assert sends == [(action, reduction)] * handed, (
        f'{failure}: the broker was handed {sends}; all it may see of this flip is its reduction of '
        f'{reduction}, {"once" if handed else "and not even that"} - not the {opening} that open')
    assert not result.is_success()
    assert says in (result.error or '').lower()
    assert not handed or not getattr(result, 'not_submitted', False)     # never "nothing was sent" after a send
    claim = _journal(trader, 'amount-flip')
    assert claim['status'] not in ('SUBMITTED', 'PARTIAL')
    assert journaled is None or claim['status'] == journaled
    _left_alone(trader, standing)

    # Asked again under the same intent, with nothing changed: still nothing more.
    again = await _flip_by_amount(trader, contract(), action, amount, quantity, 'amount-flip')
    assert sends == [(action, reduction)] * handed and not again.is_success()


@pytest.mark.asyncio
@pytest.mark.parametrize('book, held, contract, action, amount, quantity, reduction, opening', _AMOUNT_FLIPS)
async def test_a_deferred_flip_sized_by_an_amount_goes_out_whole_once_the_other_owner_is_gone(
        request, book, held, contract, action, amount, quantity, reduction, opening):
    """Withheld is not lost, for an amount either."""
    trader = request.getfixturevalue(book)(held)
    sends = _fail_the_reduction('another owner holds every contract', contract(), trader, action, reduction)
    assert not (await _flip_by_amount(trader, contract(), action, amount, quantity, 'amount-retried')).is_success()
    assert sends == []
    for stop in trader.placed[-2:]:
        stop.orderStatus.status = 'Cancelled'            # their owner retired them

    result = await _flip_by_amount(trader, contract(), action, amount, quantity, 'amount-retried')

    assert sends == [(action, reduction), (action, opening)], result.error
    assert _journal(trader, 'amount-retried')['status'] == 'SUBMITTED'
