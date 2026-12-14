"""The suite's order fixtures hand an order path a quote that says when it was
received and of what type.

An opening that takes its size or its value from a quote is to be refused on a
quote of unknown age, or one IBKR did not report as live (the owner's decision
7 of 2026-12-13). Almost every order test of this suite gets its quote from
one of a dozen shared fixtures; until 2026-12-14 each handed over prices and
nothing else. Each of them now says, at the moment the quote is read, that it
was received just now and is live data (``tests/quote_support.py``). One says
it differently: the approve pipeline's RPC, whose quotes ``MMR.propose``
stores, dates every quote of one world at the instant the world was built
(its own section below).

This file reads a quote from each of those fixtures THE WAY AN ORDER PATH
READS IT - ``await trader.client.get_snapshot(contract)`` on the server's
side, the RPC's ``get_snapshot`` on the client's - and holds what comes back
to the rule as ``tests/test_quote_support.py`` restates it. It is a census,
not a sample: a fixture that is added to the lists below and does not stamp
its quote fails here by name, and so does one that stops.

What it does not cover: a test that builds its own quote inline and puts its
own reader where ``get_snapshot`` is. Those were found, and are found again,
by running the suite with the judgement seeded into the order paths; from the
day the order paths ask the question themselves, every opening placed in the
suite is that run.
"""
import asyncio
import contextlib
import datetime as dt
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from ib_async import Ticker

from test_quote_support import FrozenQuote, SlottedQuote, TupleQuote, why_not_usable

PRICES = dict(bid=9.98, ask=10.02, last=10.01, close=9.90)

# The spec's own worlds live beside the spec files, which pytest imports by
# their bare names from that directory. The same names are used here, so that
# what is read is the module the properties run on.
_SPEC = str(Path(__file__).parent / 'invariants')
if _SPEC not in sys.path:
    sys.path.insert(0, _SPEC)


def _reader(trader, *contracts):
    """``await trader.client.get_snapshot(contract)``, as the order paths do."""
    async def main():
        return [await trader.client.get_snapshot(contract) for contract in contracts]
    return lambda: asyncio.run(main())


# --------------------------------------------------------------------------- the server's side
@contextlib.contextmanager
def the_review_harness(tmp_path):
    from review.test_review_order_contract import _stock, _trader
    trader = _trader(held=0)
    try:
        yield _reader(trader, _stock())
    finally:
        trader.order_tracker.close(timeout=1)


@contextlib.contextmanager
def the_review_harness_given_a_tests_own_quote(tmp_path):
    """``trader.client.get_snapshot.return_value = quote``: what a dozen test
    files do with the harness's snapshot mock."""
    from review.test_review_order_contract import _stock, _trader
    trader = _trader(held=0)
    try:
        own = SimpleNamespace(contract=_stock(), **PRICES)
        trader.client.get_snapshot.return_value = own
        read = _reader(trader, _stock())

        def handed():
            quotes = read()
            assert len(quotes) == 1 and quotes[0] is own, 'the test\'s quote, not the fixture\'s'
            return quotes

        yield handed
    finally:
        trader.order_tracker.close(timeout=1)


@contextlib.contextmanager
def the_review_harness_with_its_journal(tmp_path):
    from gate_money_fixtures import close_trader
    from review.test_review_order_contract import _coordinated_trader, _stock
    trader = _coordinated_trader(tmp_path, held=0)
    try:
        yield _reader(trader, _stock())
    finally:
        close_trader(trader)


@contextlib.contextmanager
def the_gate_harness(tmp_path):
    from gate_harness import audit, bhp, gate_trader, kite, shut_down
    trader, books = gate_trader()
    try:
        books.quote(kite(), bid=1480.0, ask=1482.0)
        books.quote_without_stream(bhp(), bid=45.10, ask=45.20)
        yield _reader(trader, audit(), kite(), bhp())
    finally:
        shut_down(trader)


@contextlib.contextmanager
def the_gate_money_fixtures(tmp_path):
    from gate_money_fixtures import close_trader, money_trader, option, stock
    trader = money_trader(tmp_path / 'desk')
    try:
        yield _reader(trader, stock(), option())
    finally:
        close_trader(trader)


@contextlib.contextmanager
def the_in_memory_journal_world(tmp_path):
    from in_memory_journal_world import desk, forex, option, stock
    with desk() as made:
        yield _reader(made.server, stock(), option(), forex())


@contextlib.contextmanager
def the_non_stock_harness_alone(tmp_path):
    from non_stock_harness import pair, retire, started_trader
    trader = started_trader(pair())
    try:
        yield _reader(trader, pair())
    finally:
        retire(trader)


@contextlib.contextmanager
def the_non_stock_harness_beside_another_holding(tmp_path):
    from non_stock_harness import option, retire, started_trader, stock
    trader = started_trader(option(), beside=[(stock(), 100)])
    try:
        yield _reader(trader, option(), stock())
    finally:
        retire(trader)


@contextlib.contextmanager
def the_order_lock_harness(tmp_path):
    from order_lock_harness import LONG, SHORT, book_trader, close_trader
    trader = book_trader({LONG: 100, SHORT: -40})
    try:
        yield _reader(trader, LONG, SHORT)
    finally:
        close_trader(trader)


@contextlib.contextmanager
def the_staged_broker(tmp_path):
    from staged_broker import audit, audit_call, other, staged_stack
    stack = staged_stack(tmp_path)
    try:
        yield _reader(stack.trader, audit(), other(), audit_call())
    finally:
        stack.close()


@contextlib.contextmanager
def the_real_ib_boundary_harness(tmp_path):
    from ib_boundary_harness import close_trader, trader_on_real_ib
    from review.test_review_order_contract import _stock
    trader, _ib, _gateway = trader_on_real_ib(tmp_path, held=0)
    try:
        yield _reader(trader, _stock())
    finally:
        close_trader(trader)


@contextlib.contextmanager
def the_spec_s_order_paths_world(tmp_path):
    from order_paths_world import option, server, stock
    with server([0.0]) as trader:
        yield _reader(trader, stock(), option())


@contextlib.contextmanager
def the_spec_s_world_of_quotes_that_hold_no_price(tmp_path):
    """tests/invariants/test_no_quote_is_not_a_price.py: a quote whose every
    price is one of IBKR's ways of saying "none" is still a quote that
    arrived just now. That file is about the PRICE fields."""
    import test_no_quote_is_not_a_price as spec
    kinds = dict(bid='NaN', ask='-1', last='None', close='0')
    trader, contract, _quantity, _unit, _fields = spec._world('a stock', kinds, nav=1_000_000.0)
    try:
        yield _reader(trader, contract)
    finally:
        trader.order_tracker.close(timeout=1)


@contextlib.contextmanager
def the_spec_s_gate_state_no_usable_quote(tmp_path):
    """tests/invariants/test_gates_both_paths.py."""
    import test_gates_both_paths as spec
    from order_paths_world import server, stock
    with server([0.0]) as trader:
        asyncio.run(spec._no_usable_quote(trader, stock()))
        yield _reader(trader, stock())


# --------------------------------------------------------------------------- the client's side: what approve sizes on
@contextlib.contextmanager
def the_approve_pipeline_s_rpc(tmp_path):
    from approve_pipeline_fakes import AMD, RecordingRpc
    rpc = RecordingRpc()
    contract = SimpleNamespace(conId=AMD.con_id, symbol=AMD.symbol)
    yield lambda: [rpc.rpc().get_snapshot(contract, False)]


@contextlib.contextmanager
def the_native_stack_s_rpc(tmp_path):
    """tests/stale_state_support.py: both services on one trading database.
    Its server is the review harness's (read above); what is read here is
    the quote the real ``MMR.approve`` sizes an amount on - the RPC's
    ``get_snapshot``, which that stack answers from the broker's tickers."""
    from stale_state_support import native_stack
    with pytest.MonkeyPatch.context() as patch:
        stack = native_stack(tmp_path, patch, held=100)
        try:
            yield lambda: [stack.rpc.get_snapshot(stack.contract, False)]
        finally:
            stack.stop()


FIXTURES = [
    the_review_harness, the_review_harness_given_a_tests_own_quote, the_review_harness_with_its_journal,
    the_gate_harness, the_gate_money_fixtures, the_in_memory_journal_world, the_non_stock_harness_alone,
    the_non_stock_harness_beside_another_holding, the_order_lock_harness, the_staged_broker,
    the_real_ib_boundary_harness, the_spec_s_order_paths_world, the_spec_s_world_of_quotes_that_hold_no_price,
    the_spec_s_gate_state_no_usable_quote, the_approve_pipeline_s_rpc, the_native_stack_s_rpc,
]
each_fixture = pytest.mark.parametrize('fixture', FIXTURES, ids=lambda fixture: fixture.__name__)


def _held_to_the_rule(name, quotes):
    assert quotes, f'{name} answered nothing'
    for quote in quotes:
        why = why_not_usable(quote, time.time())
        assert why is None, (f'{name} handed an order path a quote that an opening could not be sized or valued '
                             f'on: {why} ({quote!r:.200})')


@each_fixture
def test_the_quote_a_fixture_hands_an_order_says_when_it_was_received_and_that_it_is_live(fixture, tmp_path):
    with fixture(tmp_path) as read:
        _held_to_the_rule(fixture.__name__, read())


#: Fixtures whose quote is dated when it is READ. One is not: the approve pipeline's RPC gives every quote
#: of one world ONE receive time (below), and the minute between two reads is that world's test's to state.
STAMPED_AT_THE_READ = [fixture for fixture in FIXTURES if fixture is not the_approve_pipeline_s_rpc]


@pytest.mark.parametrize('fixture', STAMPED_AT_THE_READ, ids=lambda fixture: fixture.__name__)
def test_the_quote_is_stamped_when_it_is_read_not_when_the_fixture_was_built(fixture, tmp_path):
    """A world is built at the start of a test and its quote may be read a
    minute into it: a property runs hundreds of orders through one world, and
    a constant built when its module is imported is as old as the session. So
    the stamp is the READ's. Here a minute passes between two reads: what the
    first read answered has gone stale, and what the second answers has not."""
    with fixture(tmp_path) as read:
        first = read()
        _held_to_the_rule(fixture.__name__, first)
        for quote in first:
            quote.time -= dt.timedelta(seconds=61)
            if isinstance(quote, Ticker):
                quote.timestamp -= 61.0
        assert [why_not_usable(quote, time.time()) for quote in first] == ['it is older than the bound'] * len(first)
        _held_to_the_rule(fixture.__name__, read())


# --------------------------------------------------------------------------- the approve pipeline: one world, one instant
# ``MMR.propose`` STORES the quote it read, receive time included, and the spec compares what two proposals
# of one test stored, whole (tests/invariants/test_approve_sends_what_was_reviewed.py::
# test_a_metadata_dict_is_not_a_channel_between_two_proposals). Stamped at each read, the quotes of two
# proposals made milliseconds apart carried two receive times and that property failed on a difference no
# proposal made (2026-12-14: '...12:24:02.856969+00:00' beside '...12:24:02.895765+00:00'). So the quotes of
# one ``RecordingRpc`` were all received at ONE instant - when the world was built - and that instant moves
# only when the test says so (``rpc.quotes_arrive()``). Time passes in these tests because they move the
# clock the stamp is read from; nothing sleeps.
class _Clock:
    """``time.time``, started at the real instant and moved by the test."""

    def __init__(self, patch):
        self.now = time.time()
        patch.setattr(time, 'time', lambda: self.now)

    def passes(self, seconds):
        self.now += seconds


def _approve_world():
    from approve_pipeline_fakes import AMD, NVDA, RecordingRpc
    rpc = RecordingRpc()

    def read(instrument=AMD):
        return rpc.rpc().get_snapshot(SimpleNamespace(conId=instrument.con_id, symbol=instrument.symbol), False)

    return rpc, read, NVDA


def test_every_quote_of_one_approve_world_was_received_at_one_instant(monkeypatch):
    """Two reads, of one instrument or of two, a second or most of a minute
    apart: one receive time, the instant the world was built - and each read
    is a quote an opening can be sized on."""
    clock = _Clock(monkeypatch)
    built = dt.datetime.fromtimestamp(clock.now, dt.timezone.utc)
    rpc, read, other = _approve_world()

    clock.passes(1.0)
    first = read()
    clock.passes(40.0)
    second, third = read(), read(other)

    assert first is not second, 'each read answers its own object, as before'
    assert [quote.time for quote in (first, second, third)] == [built] * 3
    _held_to_the_rule('the approve pipeline, 41 s into its world', [first, second, third])


def test_two_proposals_of_one_approve_world_store_the_same_quote(monkeypatch, tmp_path):
    """What the spec's property needs of the fixture, through the real
    ``MMR.propose``: the same listing proposed twice, three seconds apart,
    stores the same snapshot - receive time included - and it has one."""
    from approve_pipeline_fakes import AMD, make_sdk
    clock = _Clock(monkeypatch)
    rpc, _read, _other = _approve_world()
    sdk = make_sdk(str(tmp_path / 'proposals.duckdb'), rpc)

    one, _, _ = sdk.propose(AMD.symbol, 'BUY', quantity=2.0, **AMD.hints)
    clock.passes(3.0)
    two, _, _ = sdk.propose(AMD.symbol, 'BUY', quantity=2.0, **AMD.hints)

    store = sdk._proposal_store()
    stored = [store.get(proposal).metadata['snapshot'] for proposal in (one, two)]
    assert stored[0] == stored[1]
    assert stored[0]['time'] == str(rpc.received), 'the stored quote says when it was received'


def test_a_test_that_needs_a_later_quote_in_the_approve_world_says_that_quotes_arrive(monkeypatch):
    """What the census holds for every other fixture - a minute after the
    first read, the next read is not a minute old - is here the TEST's
    statement: without it the world's quotes have aged with the clock, and
    with it they were received at the new instant, all of them."""
    clock = _Clock(monkeypatch)
    rpc, read, other = _approve_world()
    first = read()
    _held_to_the_rule('the approve pipeline', [first])

    clock.passes(61.0)
    assert why_not_usable(first, time.time()) == 'it is older than the bound'
    assert why_not_usable(read(), time.time()) == 'it is older than the bound', (
        'no quote has arrived in this world since it was built: a read does not make one')

    rpc.quotes_arrive()
    later = [read(), read(other)]
    _held_to_the_rule('the approve pipeline, after its quotes arrive again', later)
    assert [quote.time for quote in later] == [dt.datetime.fromtimestamp(clock.now, dt.timezone.utc)] * 2
    assert first.time < later[0].time and why_not_usable(first, time.time()) == 'it is older than the bound'


# --------------------------------------------------------------------------- a quote nothing can be written on
# The stamp stands where ``client.get_snapshot`` is, and an exception that leaves that place is, to an order
# path, "there is no market data". Found by review, 2026-12-14: handed a quote that takes no new attribute
# through ``get_snapshot.return_value``, the first version of the stamp raised - and an exit given as an
# AMOUNT, which the unstamped harness sized and placed, was refused ("Cannot size AUDIT from an amount: no
# market data ('SlottedQuote' object has no attribute 'time')"). A stamp never changes what a read answers.
def _orders_placed_on(own_quote, held, action, amount):
    """What the fake broker receives for ``action`` by ``amount`` on the
    direct path when a test hands the review harness ``own_quote`` (prices
    10 / 10 / 10 / 10) through ``get_snapshot.return_value``."""
    from review.test_review_order_contract import _stock, _trader
    from trader.messaging.trader_service_api import TraderServiceApi
    trader = _trader(held=held)
    try:
        trader.client.get_snapshot.return_value = own_quote(_stock(), bid=10, ask=10, last=10, close=10)
        result = asyncio.run(TraderServiceApi(trader).place_order_simple(
            _stock(), action, equity_amount=amount, quantity=None, limit_price=None, market_order=True))
        return result.is_success(), [
            (str(trade.order.action), float(trade.order.totalQuantity), str(trade.order.orderType))
            for trade in trader.placed]
    finally:
        trader.order_tracker.close(timeout=1)


def _a_namespace(contract, **prices):
    return SimpleNamespace(contract=contract, **prices)


@pytest.mark.parametrize('own_quote', [SlottedQuote, TupleQuote, FrozenQuote], ids=lambda kind: kind.__name__)
@pytest.mark.parametrize('held, action, amount, sent', [
    (100, 'SELL', 500.0, [('SELL', 50.0, 'MKT')]),            # an exit given as an amount: half the holding
    (-40, 'BUY', 200.0, [('BUY', 20.0, 'MKT')]),              # an amount that covers half a short
], ids=['a sell that reduces a long', 'a buy that covers a short'])
def test_an_exit_given_as_an_amount_is_placed_on_a_quote_that_takes_no_stamp(own_quote, held, action, amount, sent):
    """The harness's own protocol, ``trader.client.get_snapshot.return_value
    = quote``, with a quote-shaped object nothing can be written on: the exit
    is sized on its price and placed, exactly as with a quote that takes the
    stamp - and exactly as before there was a stamp."""
    assert _orders_placed_on(own_quote, held, action, amount) == (True, sent)
    assert _orders_placed_on(_a_namespace, held, action, amount) == (True, sent), 'the same order as on a quote that is stamped'


# --------------------------------------------------------------------------- the real quote path
# A Ticker in ib_async's own registry, filled by IBKR's messages through the real ``IBAIORx``
# (tests/snapshot_path_harness.py). Its receive time is the wrapper's, set when a packet has been processed - a
# stream that stays silent DOES age, which is the thing the rule exists to see, so there is no "second read"
# here. What the harness adds is the type: the message IBKR sends with a request's data, for a quote whose test
# staged none.
def _on_the_wire(staged):
    from snapshot_path_harness import Wire, run_virtual, stock

    async def main():
        return await staged(Wire(), stock)
    return run_virtual(main)


def test_a_stream_quote_on_the_wire_says_when_it_was_received_and_that_it_is_live():
    async def staged(wire, stock):
        contract = stock(100, 'AUDIT')
        wire.quote(wire.open_stream(contract), volume=120_000.0, **PRICES)
        return wire, await wire.rx.get_snapshot(contract)

    wire, ticker = _on_the_wire(staged)
    _held_to_the_rule('a stream on the wire', [ticker])
    assert wire.requests() and not wire.rx._md_lost_at, 'a stream was asked for, and no data loss is on record'


def test_a_one_time_snapshot_on_the_wire_says_when_it_was_received_and_that_it_is_live():
    async def staged(wire, stock):
        contract = stock(272093, 'MSFT')
        pending = asyncio.ensure_future(wire.rx.get_snapshot(contract))
        await asyncio.sleep(0.05)
        wire.quote(wire.request_id(contract.conId), volume=5_400.0, **PRICES)
        return await pending

    _held_to_the_rule('a one-time snapshot on the wire', [_on_the_wire(staged)])


def test_a_quote_worded_in_ibkrs_delayed_ticks_is_reported_as_delayed_data():
    """... because that is what it is: ``delayed=True`` is a test's own word
    for "this quote is not live", and the type the harness sends with it says
    the same."""
    async def staged(wire, stock):
        contract = stock(4036812, 'BHP')
        wire.quote(wire.open_stream(contract, delayed=True), delayed=True, volume=9_000.0, **PRICES)
        return await wire.rx.get_snapshot(contract, delayed=True)

    ticker = _on_the_wire(staged)
    assert why_not_usable(ticker, time.time()) == 'IBKR did not report it as live data'
    assert int(ticker.marketDataType) == 3


def test_the_type_a_test_stages_itself_is_the_one_the_quote_carries():
    """``Wire.quote`` speaks only where the test was silent: a type message
    staged before the quote, or after it, is not overridden by the harness."""
    async def staged(wire, stock):
        frozen, late = stock(100, 'AUDIT'), stock(200, 'OTHER')
        first = wire.open_stream(frozen)
        wire.data_type(first, 2)                               # FROZEN, then the quote
        wire.quote(first, volume=1.0, **PRICES)
        second = wire.open_stream(late)
        wire.quote(second, volume=1.0, **PRICES)                # the quote (LIVE by the harness), then DELAYED
        wire.data_type(second, 3)
        wire.quote(second, bid=9.97)                            # ... and a later quote does not say LIVE again
        return [int((await wire.rx.get_snapshot(contract)).marketDataType) for contract in (frozen, late)]

    assert _on_the_wire(staged) == [2, 3]
