"""``emergency_close_position`` - the last-resort exit, decided at the RPC boundary.

The AutoExecutor calls it when the proposal store cannot be used: close this
conId for that strategy, now. Four decisions are made in the endpoint itself,
before the Trader sees anything, and none had a test (gap register G50;
S13-D42 / D43, S02-D61):

* the arguments are an exact conId and a finite positive quantity;
* there is confirmed, non-zero inventory of that conId in the pinned account;
* the side is the one that reduces it: SELL a long, BUY a short;
* the size is never more than is held.

Removing the validation, dropping the clamp, always selling, and accepting a
zero or NaN holding each passed 968 - 1,366 tests: every existing emergency
test closes a long for no more than the holding.

Driven through ``TraderServiceApi`` over the review harness - the real
``Trader`` (including its real ``get_positions``, so the pinned-account rule
is the production one), intent journal, splitter and placement chokepoint.
The book is as IB delivers it under ib_async 3: Decimal quantities, the
listing exchange in ``exchange``, and beside the pinned account's rows another
account's and another instrument's.
"""

import asyncio
import inspect
import math
import pathlib
import tempfile

from decimal import Decimal
from typing import List

import pytest

from hypothesis import event, given, HealthCheck, settings, strategies as st
from ib_async import Position, Stock
from review.test_review_order_contract import _coordinated_trader
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits
from trader.trading.trading_runtime import Trader


ACCOUNT = 'DU_REVIEW_FAKE'          # the account the review harness pins
ELSEWHERE = 'DU_SOMEONE_ELSE'       # another account on the same login
AUDIT, OTHER = 100, 200


def _held(conid: int, quantity, account: str = ACCOUNT, cost=10.0) -> Position:
    """A position row as ``ib.positions()`` reports it: the LISTING exchange, no primaryExchange."""
    symbol, listing = {AUDIT: ('AUDIT', 'NASDAQ'), OTHER: ('OTHER', 'NYSE')}[conid]
    return Position(account, Stock(symbol, listing, 'USD', conId=conid), quantity, cost)


def _harness(directory, rows: List[Position]):
    """The review harness, reading its book through the REAL ``Trader.get_positions``."""
    trader = _coordinated_trader(pathlib.Path(directory), held=0)
    # With no gate object every open is refused whatever the endpoint asks for,
    # and "it can never open" would hold for the wrong reason. This harness
    # WOULD place an opening order - see the control at the end of the file.
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    trader.rows = list(rows)
    trader.client.ib.positions = lambda account='': list(trader.rows)
    trader.get_positions = Trader.get_positions.__get__(trader)
    return trader


def _close(trader) -> None:
    tracker = getattr(trader, 'order_tracker', None)
    if tracker is None:
        return
    try:
        tracker.close(timeout=1)
    finally:
        if getattr(tracker, '_journal', None) is not None:
            tracker._journal.close()
        journal = getattr(trader, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()
        if getattr(tracker, '_temporary', None) is not None:
            tracker._temporary.cleanup()


def _sent(trader):
    return [(t.contract.conId, t.order.action, float(t.order.totalQuantity), t.order.orderType)
            for t in trader.placed]


def _untouched(trader) -> bool:
    return trader.placed == [] and trader.client.subscribe_place_order.await_count == 0


# A book that is not one long position: a second instrument, a second account, a short.
def _book(audit) -> List[Position]:
    rows = [_held(OTHER, Decimal('-25')), _held(AUDIT, Decimal('5000'), ELSEWHERE),
            _held(OTHER, Decimal('900'), ELSEWHERE)]
    if audit is not None:
        rows.insert(1, _held(AUDIT, audit))
    return rows


@pytest.fixture
def harness(tmp_path):
    made = []

    def make(rows):
        made.append(_harness(tmp_path, rows))
        return made[-1]

    yield make
    for trader in made:
        _close(trader)


# ----------------------------------------------------------------------------- side and size

@pytest.mark.asyncio
@pytest.mark.parametrize('held,asked,side,placed', [
    (Decimal('100'), 60.0, 'SELL', 60.0),          # part of a long
    (Decimal('100'), 100.0, 'SELL', 100.0),        # all of it
    (Decimal('100'), 250.0, 'SELL', 100.0),        # more than is held: the holding, not a flip
    (Decimal('100'), 1e12, 'SELL', 100.0),
    (Decimal('-40'), 25.0, 'BUY', 25.0),           # a short is closed by BUYING
    (Decimal('-40'), 40.0, 'BUY', 40.0),
    (Decimal('-40'), 400.0, 'BUY', 40.0),          # clamped on the short side too
    (Decimal('37.5'), 100.0, 'SELL', 37.5),        # a fractional holding
    (Decimal('0.25'), 1.0, 'SELL', 0.25),
])
async def test_the_close_reduces_the_holding_and_never_exceeds_it(harness, held, asked, side, placed):
    trader = harness(_book(held))
    result = await TraderServiceApi(trader).emergency_close_position(AUDIT, asked, 'orb_audit', 'emergency:1')
    assert result.is_success(), result.error
    assert _sent(trader) == [(AUDIT, side, placed, 'MKT')]
    order = trader.placed[0].order
    assert order.orderRef.startswith('orb_audit')          # the fill is the strategy's
    assert order.account == ACCOUNT
    assert result.client_intent_id == 'emergency:1'


@pytest.mark.asyncio
async def test_the_order_is_routed_not_sent_to_the_listing_exchange(harness):
    """The position record names NASDAQ as its exchange; the close goes through SMART."""
    trader = harness(_book(Decimal('100')))
    await TraderServiceApi(trader).emergency_close_position(AUDIT, 100.0, 'orb_audit', 'emergency:1')
    contract = trader.placed[0].contract
    assert (contract.conId, contract.exchange, contract.primaryExchange) == (AUDIT, 'SMART', 'NASDAQ')
    # ... on a copy: what the broker reported is what the book still says.
    reported = next(row.contract for row in trader.rows
                    if row.account == ACCOUNT and row.contract.conId == AUDIT)
    assert (reported.exchange, reported.primaryExchange) == ('NASDAQ', '')


@pytest.mark.asyncio
@pytest.mark.parametrize('listing', ['', 'NASDAQ'],
                         ids=['no exchange at all', 'only the listing, as primaryExchange'])
async def test_a_record_that_names_no_exchange_is_still_closed(harness, listing):
    """IB rejects an order on a contract with no exchange (error 321) and the executor
    retries the same shape for ever, so the close goes out on a routable copy of the
    record. With no exchange in either field the placement path itself refuses the raw
    record: there the endpoint's own routing is all that makes the exit placeable."""
    record = Stock('AUDIT', '', 'USD', conId=AUDIT, primaryExchange=listing)
    trader = harness([Position(ACCOUNT, record, Decimal('100'), 10.0)])
    result = await TraderServiceApi(trader).emergency_close_position(AUDIT, 100.0, 'orb_audit', 'emergency:1')
    assert result.is_success(), result.error
    assert _sent(trader) == [(AUDIT, 'SELL', 100.0, 'MKT')]
    contract = trader.placed[0].contract
    assert (contract.conId, contract.exchange, contract.primaryExchange) == (AUDIT, 'SMART', listing)
    assert record.exchange == ''        # the broker's own record is left as it was reported


@pytest.mark.asyncio
async def test_a_holding_reported_in_two_rows_is_one_holding(harness):
    trader = harness([_held(AUDIT, Decimal('60')), _held(AUDIT, Decimal('40')),
                      _held(AUDIT, Decimal('5000'), ELSEWHERE)])
    result = await TraderServiceApi(trader).emergency_close_position(AUDIT, 500.0, 'orb_audit', 'emergency:1')
    assert result.is_success(), result.error
    assert _sent(trader) == [(AUDIT, 'SELL', 100.0, 'MKT')]


@pytest.mark.asyncio
async def test_only_the_named_instrument_is_closed(harness):
    """OTHER is held short in the same account: an AUDIT close neither buys it nor is sized by it."""
    trader = harness(_book(Decimal('100')))
    await TraderServiceApi(trader).emergency_close_position(AUDIT, 100.0, 'orb_audit', 'emergency:1')
    await TraderServiceApi(trader).emergency_close_position(OTHER, 100.0, 'orb_other', 'emergency:2')
    assert _sent(trader) == [(AUDIT, 'SELL', 100.0, 'MKT'), (OTHER, 'BUY', 25.0, 'MKT')]


# ----------------------------------------------------------------------------- another account's shares

@pytest.mark.asyncio
async def test_another_accounts_holding_is_not_inventory(harness):
    """5,000 AUDIT in another account on the same login, none in ours: nothing to close."""
    trader = harness(_book(None))
    result = await TraderServiceApi(trader).emergency_close_position(AUDIT, 100.0, 'orb_audit', 'emergency:1')
    assert not result.is_success() and 'no confirmed broker inventory' in result.error
    assert _untouched(trader)


@pytest.mark.asyncio
async def test_another_accounts_holding_never_sizes_the_close(harness):
    trader = harness(_book(Decimal('30')))
    result = await TraderServiceApi(trader).emergency_close_position(AUDIT, 4000.0, 'orb_audit', 'emergency:1')
    assert result.is_success(), result.error
    assert _sent(trader) == [(AUDIT, 'SELL', 30.0, 'MKT')]


# ----------------------------------------------------------------------------- no confirmed inventory

@pytest.mark.asyncio
@pytest.mark.parametrize('audit', [None, Decimal('0'), 0.0, float('nan'), float('inf'), float('-inf')],
                         ids=['no row', 'a zero row', 'a float zero', 'NaN', '+inf', '-inf'])
async def test_without_confirmed_inventory_nothing_is_sent(harness, audit):
    """A holding that is absent, zero or not a number is not something to close."""
    trader = harness(_book(audit))
    result = await TraderServiceApi(trader).emergency_close_position(AUDIT, 100.0, 'orb_audit', 'emergency:1')
    assert not result.is_success()
    assert 'no confirmed broker inventory' in result.error
    assert _untouched(trader)


@pytest.mark.asyncio
async def test_rows_that_cancel_out_are_no_inventory(harness):
    trader = harness([_held(AUDIT, Decimal('100')), _held(AUDIT, Decimal('-100'))])
    result = await TraderServiceApi(trader).emergency_close_position(AUDIT, 100.0, 'orb_audit', 'emergency:1')
    assert not result.is_success() and _untouched(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('audit', [None, Decimal('0'), float('nan')], ids=['no row', 'a zero row', 'NaN'])
async def test_a_refusal_for_want_of_inventory_does_not_spend_the_emergency_intent(harness, audit):
    """The executor retries an emergency close under the SAME intent id.

    A refusal that had already claimed the intent would turn the retry - made
    once the position IS readable - into "intent already claimed": the
    position stays open because an earlier read was empty.
    """
    trader = harness(_book(audit))
    api = TraderServiceApi(trader)
    first = await api.emergency_close_position(AUDIT, 100.0, 'orb_audit', 'emergency:retry')
    assert not first.is_success() and _untouched(trader)
    trader.rows = _book(Decimal('100'))
    again = await api.emergency_close_position(AUDIT, 100.0, 'orb_audit', 'emergency:retry')
    assert again.is_success(), again.error
    assert _sent(trader) == [(AUDIT, 'SELL', 100.0, 'MKT')]


# ----------------------------------------------------------------------------- malformed arguments

_MALFORMED = [
    ('a conId as text', '100', 100.0),
    ('a conId as a float', 100.0, 100.0),
    ('a boolean conId', True, 100.0),
    ('conId zero', 0, 100.0),
    ('a negative conId', -AUDIT, 100.0),
    ('a zero quantity', AUDIT, 0.0),
    ('a negative quantity', AUDIT, -100.0),
    ('a NaN quantity', AUDIT, float('nan')),
    ('an infinite quantity', AUDIT, float('inf')),
    ('minus infinity', AUDIT, float('-inf')),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('label,con_id,quantity', _MALFORMED, ids=[row[0] for row in _MALFORMED])
async def test_malformed_arguments_are_refused_before_the_book_is_read(harness, label, con_id, quantity):
    """Held: +100 AUDIT, and a position on conId 1 so that ``True == 1`` has something to match."""
    trader = harness(_book(Decimal('100')) + [Position(ACCOUNT, Stock('ONE', 'NYSE', 'USD', conId=1), Decimal('9'), 1.0)])
    reads = []
    real = trader.get_positions
    trader.get_positions = lambda: reads.append(1) or real()
    result = await TraderServiceApi(trader).emergency_close_position(con_id, quantity, 'orb_audit', 'emergency:1')
    assert not result.is_success()
    assert result.error == 'emergency close requires exact conId and finite positive quantity'
    assert _untouched(trader)
    assert reads == [], 'a malformed request must not get as far as the book'


@pytest.mark.asyncio
@pytest.mark.parametrize('quantity', [None, 'all', [100.0]])
async def test_a_quantity_that_is_not_a_number_sends_nothing(harness, quantity):
    trader = harness(_book(Decimal('100')))
    try:
        result = await TraderServiceApi(trader).emergency_close_position(AUDIT, quantity, 'orb_audit', 'emergency:1')
    except TypeError:
        result = None           # the RPC answers with the error; nothing was placed either way
    assert result is None or not result.is_success()
    assert _untouched(trader)


# ----------------------------------------------------------------------------- it can never open

@pytest.mark.asyncio
@pytest.mark.parametrize('before,after', [
    (Decimal('100'), None),                 # its stop filled between the two reads
    (Decimal('100'), Decimal('-20')),       # the book crossed
    (Decimal('-40'), None),
])
async def test_a_holding_gone_by_the_time_the_order_is_built_is_not_reopened(harness, before, after):
    """The endpoint read a holding; the Trader, a moment later, reads none.

    The close must then place nothing - it is reduction-only, so the order
    that would now OPEN the other way is refused, not sent.
    """
    trader = harness(_book(before))
    real = trader.get_positions
    reads = []

    def moving():
        reads.append(1)
        if len(reads) == 2:                 # read 1 is the endpoint's; the Trader's own follow
            trader.rows = _book(after)
        return real()

    trader.get_positions = moving
    result = await TraderServiceApi(trader).emergency_close_position(AUDIT, 100.0, 'orb_audit', 'emergency:1')
    assert len(reads) >= 2, 'the Trader never re-read the book: the scenario did not happen'
    assert not result.is_success()
    assert _sent(trader) == [], _sent(trader)


@pytest.mark.asyncio
async def test_the_harness_would_place_an_opening_order_if_one_were_allowed(harness):
    """The control for "it can never open": the same stack, the same flat instrument, an open."""
    trader = harness(_book(None))
    result = await TraderServiceApi(trader).place_expressive_order(
        Stock('AUDIT', 'SMART', 'USD', conId=AUDIT), 'SELL', 100.0, {'order_type': 'MARKET'})
    assert result.is_success(), result.error
    assert _sent(trader) == [(AUDIT, 'SELL', 100.0, 'MKT')]


# ----------------------------------------------------------------------------- for ALL books and requests

_SIZE = st.floats(min_value=0.01, max_value=1000.0, allow_nan=False)
_QUANTITIES = st.one_of(
    _SIZE, _SIZE, _SIZE,
    st.sampled_from([1.0, 25.0, 100.0, 250.0, 1e12, 0.0, -5.0, float('nan'), float('inf'), float('-inf')]))
_HELD = st.decimals(min_value=Decimal('-500'), max_value=Decimal('500'), places=2)
_HOLDINGS = st.one_of(
    _HELD, _HELD, _HELD,
    st.sampled_from([None, Decimal('100'), Decimal('-40'), Decimal('37.5'), Decimal('0'),
                     float('nan'), float('inf')]))
_CONIDS = st.sampled_from([AUDIT] * 12 + [OTHER, OTHER, 999, 0, -AUDIT, '100', 100.0, True])


@given(audit=_HOLDINGS, con_id=_CONIDS, quantity=_QUANTITIES,
       elsewhere=st.sampled_from([Decimal('5000'), Decimal('-5000')]))
@settings(max_examples=300, deadline=None,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
def test_for_all_books_and_requests_an_emergency_close_only_ever_reduces(audit, con_id, quantity, elsewhere):
    """For ALL holdings (long, short, flat, unreadable), ALL conIds and ALL quantities.

    At most one order reaches the broker. It is for the named instrument, on
    the side that reduces the pinned account's holding, and for
    min(asked, held) - never more, never another account's size. Malformed
    arguments and unconfirmed inventory send nothing.
    """
    with tempfile.TemporaryDirectory(prefix='wp04-emergency-') as directory:
        rows = [_held(OTHER, Decimal('-25')), _held(AUDIT, elsewhere, ELSEWHERE)]
        if audit is not None:
            rows.append(_held(AUDIT, audit))
        trader = _harness(directory, rows)
        try:
            async def run():
                try:
                    outcome = TraderServiceApi(trader).emergency_close_position(
                        con_id, quantity, 'orb_audit', 'emergency:1')
                    return await outcome if inspect.isawaitable(outcome) else outcome
                except Exception:
                    return None

            asyncio.run(run())
            sent = _sent(trader)
            held = {AUDIT: audit, OTHER: Decimal('-25')}.get(con_id) if type(con_id) is int else None
            valid = (type(con_id) is int and con_id > 0 and math.isfinite(quantity) and quantity > 0
                     and held is not None and math.isfinite(held) and held != 0)
            if not valid:
                event('refused')
                assert sent == [], (audit, con_id, quantity, sent)
            else:
                event('closed, clamped' if quantity > abs(held) else 'closed')
                expected = min(quantity, float(abs(held)))
                assert len(sent) == 1, (audit, con_id, quantity, sent)
                conid, side, size, kind = sent[0]
                assert (conid, side, kind) == (con_id, 'SELL' if held > 0 else 'BUY', 'MKT')
                assert size == pytest.approx(expected, rel=1e-12)
                assert size <= float(abs(held))
        finally:
            _close(trader)
