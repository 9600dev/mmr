"""An order whose value rounds to zero, under an approved amount: the exits its repair refused.

``quantity x price x multiplier`` can round to zero: 1e-200 shares of an
instrument quoted at 1e-200, or forty contracts of a future with a multiplier
of 0.01 quoted at the smallest double. ``order_notional`` reports such a
product as a valuation of 0.0, flagged evaluable. That is the first half of
BUG-61, pinned as a strict xfail in ``tests/test_standalone_boundaries.py`` and
in ``tests/invariants/test_order_notional.py``.

THAT HALF IS NOT REPAIRED, AND WHY. Reporting the product as "could not be
valued" was committed on 2026-12-11 and taken out again the same day. The
valuation has one reader that runs BEFORE an order is classified as an exit or
an open: the approved-amount match of the expressive RPC handler
(``TraderServiceApi.place_expressive_order``). With ``require_proposal_approval``
on, a request that names an APPROVED proposal sized by an amount is valued
there, and the verdict - does the amount cover this quantity - is forwarded as
``allow_open``. A zero fits every amount, so today the verdict is yes. "Could
not be valued" fits none, for an exit as much as for an open, and with the
verdict a no two things changed for an order that today is sent and stamped
exit-class:

  * the handler then asks, at once, whether any share of the request reduces
    the position, and refuses the whole request when the position cannot be
    read as a reduction AT THAT INSTANT. Today it does not ask: the placement
    reads the position one lock wait and one thread hop later, and places the
    exit if it is one by then;
  * ``allow_open`` is part of the durable identity of an intent, so an exit
    that was deferred under one verdict could not be retried under the other
    ("intent ID reused with a different account or payload").

Both need a value below 2.5e-324. No market price produces one, and the sizing
``sdk.approve`` uses does not produce a quantity worth one; a raw RPC client
naming an approved amount-sized proposal can. Refusing an exit that today's
code sends is not something a repair of arithmetic does without the owner
saying so, so the question went back to the owner: is an order whose value
rounds to zero covered by an approved amount - for exits as well as opens?
Today's answer for a value that OVERFLOWS, or that exceeds the amount, is
already no (measured 2026-12-11: the first request below for 60 shares at
10.00 against 500 dollars, or for 1e200 shares at 1e200, is refused at the
handler when the position cannot be read there).

The tests here are the requests on which the repair changed what reached the
broker, pinned at what the server does TODAY, on the real stack
(``tests/staged_broker.py``: the RPC handler, the Trader, the gates, the
chokepoint, reduction coordination and the durable intent journal; only the far
side of the IB adapter is a fake). Every row whose name says "nothing" fails if
an approved amount stops covering a value of zero while the handler stays as it
is - except the retry that is worth nothing at both attempts: a build agrees
with itself, and the two mixed rows beside it are what stands for a retry
across such a change (the last test says why). The other rows are the same
requests at an ordinary value the amount covers: placed today, and placed with
the repair applied.

What such an exit does when the handler CAN read the position is in
``tests/test_exits_at_the_broker.py`` and did not change.
"""
import asyncio
import datetime as dt
import functools
from types import SimpleNamespace

import pytest
from ib_async import Future, Position

from staged_broker import ACCOUNT, audit, staged_stack
from trader.data.event_store import EventType
from trader.data.proposal_store import ProposalStore
from trader.data.server_order_journal import ServerOrderJournal
from trader.trading.order_math import order_notional
from trader.trading.proposal import ExecutionSpec, TradeProposal
from trader.trading.trading_runtime import Trader

TINY = 1e-200                 # a number of shares, and the price of one: their product rounds to zero
SMALLEST = 5e-324             # the smallest positive double
AMOUNT = 500.0                # the approved amount, in account-base dollars


def micro() -> Future:
    """A future with a multiplier of 0.01. Anything up to forty-five contracts quoted at the
    smallest double is worth less than half of it (sixty would round UP to it): a value that
    rounds to zero at an ordinary size, which is what lets a working stop stand beside the
    exit - 1e-200 shares never compete with a stop for the position."""
    return Future('MICRO', '202703', 'CME', multiplier='0.01', currency='USD', conId=600)


def _quote_at(stack, contract, price):
    stack.broker.quote(contract, bid=price, ask=price, last=price)


def _approved_amount(stack, contract, action):
    """An APPROVED proposal for a MARKET order sized by an account-base AMOUNT, as the store
    holds it once it has been reviewed, and the wire request that names it."""
    stack.trader.require_proposal_approval = True
    store = ProposalStore(stack.trader.duckdb_path)
    proposal = TradeProposal(symbol=contract.symbol, action=action, amount=AMOUNT, sec_type=contract.secType,
                             execution=ExecutionSpec(order_type='MARKET'), metadata={'con_id': contract.conId})
    pid = store.add(proposal)
    assert store.try_transition(pid, 'PENDING', 'APPROVED')
    return dict(contract=contract, action=action, execution_spec=proposal.execution.to_dict(),
                algo_name='proposal', client_intent_id=f'proposal:{pid}', proposal_id=pid)


def _sent(stack):
    return [(s.symbol, s.action, s.quantity, s.order_type, s.account, s.transmit) for s in stack.broker.sent]


def _submissions(stack):
    """The ORDER_SUBMITTED rows, oldest first: (side, quantity, stamped exit-class)."""
    rows = stack.trader.event_store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_SUBMITTED)
    return [(row.action, row.quantity, bool((row.metadata or {}).get('exit_class')))
            for row in sorted(rows, key=lambda row: row.order_id)]


# ---------------------------------------------------------------------------
# The position, between the RPC handler and the placement
# ---------------------------------------------------------------------------
#
# The handler runs first. The placement runs after the account order lock and the durable
# intent claim, which is written in a worker thread: broker events are delivered in between.

def _the_read_raises(stack, contract, quantity):
    """The position read fails until ``arrive()``: the handler cannot classify the request."""
    read, state = stack.trader.get_positions, {'dark': True}

    def positions():
        if state['dark']:
            raise ConnectionError('positions unavailable')
        return read()
    stack.trader.get_positions = positions
    return lambda: state.update(dark=False)


def _the_first_sync_has_not_arrived(stack, contract, quantity):
    """A service that has just connected, on the REAL ``Trader.get_positions``: the broker has
    sent no position row yet, this connection has not completed a position sync and the
    portfolio cache is empty, so the account reads as flat. ``arrive()`` is the first sync."""
    ib, rows = stack.trader.client.ib, []
    ib.positions = lambda account=None: list(rows)
    stack.trader.portfolio = SimpleNamespace(get_positions=lambda: [])
    stack.trader._positions_synced_ib = None
    stack.trader.get_positions = Trader.get_positions.__get__(stack.trader)

    def arrive():
        if not rows:
            rows.append(Position(ACCOUNT, contract, quantity, 10.0))
            stack.trader._positions_synced_ib = ib
    return arrive


def _as_the_placement_starts(stack, monkeypatch, arrive):
    """``arrive()`` runs when the expressive placement begins under the account order lock."""
    original = stack.trader._place_expressive_order

    @functools.wraps(original)
    async def placement(*args, **kwargs):
        arrive()
        return await original(*args, **kwargs)
    stack.trader._place_expressive_order = placement


def _during_the_intent_claim(stack, monkeypatch, arrive):
    """Nothing of the Trader is wrapped: ``arrive()`` is delivered as an event-loop callback
    queued from the worker thread in which the durable intent claim runs - a broker update
    that lands while the journal is being written. It is queued before the claim returns, so
    the loop runs it before the placement goes on."""
    loop, original = asyncio.get_running_loop(), ServerOrderJournal.claim

    def claim(journal, *args, **kwargs):
        loop.call_soon_threadsafe(arrive)
        return original(journal, *args, **kwargs)
    monkeypatch.setattr(ServerOrderJournal, 'claim', claim)


HANDLER_CANNOT_SEE_AN_EXIT = pytest.mark.parametrize(
    'before', [_the_read_raises, _the_first_sync_has_not_arrived],
    ids=['the-position-read-raises', 'the-first-position-sync-has-not-arrived'])
THE_POSITION_ARRIVES = pytest.mark.parametrize(
    'arrives', [_as_the_placement_starts, _during_the_intent_claim],
    ids=['as-the-placement-starts', 'during-the-intent-claim'])


# ---------------------------------------------------------------------------
# The state
# ---------------------------------------------------------------------------

def test_the_sizes_and_quotes_used_here_multiply_out_to_exactly_zero():
    """What every "worth nothing" row below rests on, stated once, so that a change of size
    or quote in this file cannot quietly turn those rows into ordinary orders: 1e-200 shares
    at 1e-200, and 45, 40, 30 or 15 contracts of the 0.01 future at the smallest double,
    each multiply out to exactly 0.0 - in the order the valuation multiplies them. (What
    ``order_notional`` SAYS about such a product is the defect itself. Its pins are the
    strict xfails named in the module docstring; nothing here asserts it.) The controls are
    ordinary: forty contracts at 1000.0 are worth 400 dollars, fifty shares at 10.00 the
    approved amount."""
    assert TINY * TINY * 1.0 == 0.0
    assert [quantity * SMALLEST * 0.01 for quantity in (45, 40, 30, 15)] == [0.0] * 4
    assert order_notional((1000.0,), 40, 0.01) == (400.0, True)
    assert order_notional((10.0,), 50) == (AMOUNT, True)


# ---------------------------------------------------------------------------
# An exit the handler could not yet see as one
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@THE_POSITION_ARRIVES
@HANDLER_CANNOT_SEE_AN_EXIT
@pytest.mark.parametrize('quantity, quote', [(TINY, TINY), (50, None)], ids=['worth-nothing', 'worth-the-amount'])
async def test_an_exit_the_handler_cannot_see_yet_is_placed_once_the_placement_can(
        tmp_path, monkeypatch, before, arrives, quantity, quote):
    """Long 100 AUDIT, approval required, an APPROVED proposal to SELL for 500 dollars. The
    request arrives while the position cannot be read as a long - the read raises, or the
    first position sync is still on its way - and the position is there by the time the
    placement reads it. The amount covers the quantity, so the handler does not ask about
    the position at all; the placement classifies the order as the exit it is and sends it.

    1e-200 shares at 1e-200 are covered because a zero fits every amount. With the repair
    of BUG-61's first half applied that row was refused at the handler ("Opening
    authorization refused") and nothing was sent; fifty shares at 10.00 went out either way."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    try:
        if quote is not None:
            _quote_at(stack, audit(), quote)
        request = _approved_amount(stack, audit(), 'SELL')
        arrives(stack, monkeypatch, before(stack, audit(), 100))

        result = await stack.api.place_expressive_order(quantity=quantity, **request)

        assert result.is_success(), result.error
        assert _sent(stack) == [('AUDIT', 'SELL', quantity, 'MKT', ACCOUNT, True)]
        assert stack.broker.cancels == []
        assert _submissions(stack) == [('SELL', quantity, True)]          # stamped as the exit it is
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# ... beside the caller's own working stop
# ---------------------------------------------------------------------------

async def _short_micro_with_the_operators_stop(stack, quote):
    """Short 30 MICRO quoted at ``quote``, with the operator's own BUY STP 30 working above
    the market. Returns the stop's order id."""
    stack.broker.hold(micro(), -30, 1.0)
    _quote_at(stack, micro(), quote)
    stop = await stack.api.place_standalone_order(micro(), 'BUY', 30, 'STP', aux_price=1200.0)
    assert stop.is_success(), stop.error
    return stop.obj.order.orderId


@pytest.mark.asyncio
@THE_POSITION_ARRIVES
@pytest.mark.parametrize('quote', [SMALLEST, 1000.0], ids=['worth-nothing', 'worth-300-dollars'])
async def test_a_cover_the_handler_cannot_see_yet_is_placed_and_displaces_the_callers_own_stop(
        tmp_path, monkeypatch, arrives, quote):
    """Short 30 of the 0.01 future, the operator's own stop working, an APPROVED proposal to
    BUY for 500 dollars, BUY 30 requested while the position read raises. Today: the cover
    is placed as an exit, and making room for it cancels the caller's own stop - as for every
    cover beside its own stop.

    With the repair applied the request at the smallest double was refused at the handler:
    nothing sent, nothing cancelled, the stop still working. (So no protective order was
    lost to the repair in this state - the exit was.)"""
    stack = staged_stack(tmp_path, gate=True)
    try:
        stop = await _short_micro_with_the_operators_stop(stack, quote)
        request = _approved_amount(stack, micro(), 'BUY')
        arrives(stack, monkeypatch, _the_read_raises(stack, micro(), -30))

        result = await stack.api.place_expressive_order(quantity=30, **request)

        assert result.is_success(), result.error
        assert _sent(stack)[1:] == [('MICRO', 'BUY', 30.0, 'MKT', ACCOUNT, True)]
        assert stack.broker.cancels == [stop] and stack.broker.status(stop) == 'Cancelled'
        assert [(s.action, s.quantity, s.order_type) for s in stack.broker.working()] == [('BUY', 30.0, 'MKT')]
        assert _submissions(stack)[1:] == [('BUY', 30.0, True)]
    finally:
        stack.close()


@pytest.mark.asyncio
@THE_POSITION_ARRIVES
@pytest.mark.parametrize('quote', [SMALLEST, 1000.0], ids=['worth-nothing', 'worth-450-dollars'])
async def test_the_cover_half_of_a_flip_the_handler_cannot_see_yet_is_placed(tmp_path, monkeypatch, arrives, quote):
    """The same book, BUY 45: thirty contracts cover the short, fifteen would open a long.
    Today the stop is displaced and the cover of thirty is placed first, as an exit.

    What is asserted is the cover. The fifteen that open a long go out behind it today
    as well, because the amount covers the whole request (at the smallest double: because a
    zero fits every amount, which is the defect) - that half is an OPEN, it is what a
    repair may refuse, and it is deliberately not pinned here. With the repair applied
    the whole request was refused at the handler, the cover included."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        stop = await _short_micro_with_the_operators_stop(stack, quote)
        request = _approved_amount(stack, micro(), 'BUY')
        arrives(stack, monkeypatch, _the_read_raises(stack, micro(), -30))

        await stack.api.place_expressive_order(quantity=45, **request)

        sent = _sent(stack)[1:]
        assert sent[:1] == [('MICRO', 'BUY', 30.0, 'MKT', ACCOUNT, True)]            # the cover, first
        assert sent[1:] in ([], [('MICRO', 'BUY', 15.0, 'MKT', ACCOUNT, True)])      # nothing else but the opening half
        assert stack.broker.cancels == [stop] and stack.broker.status(stop) == 'Cancelled'
        assert _submissions(stack)[1] == ('BUY', 30.0, True)
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# A deferred exit, retried under its own intent id
# ---------------------------------------------------------------------------

async def _cover_of_forty(folder, quote, request=None, *, order_book_readable):
    """One life of the service on ``folder`` (the durable intent journal and the proposal
    store live there): short 40 MICRO quoted at ``quote``, the cover requested under an
    approved amount. Returns (the request, the reply, what was sent, the intent's journal row)."""
    stack = staged_stack(folder, gate=True)
    try:
        stack.broker.hold(micro(), -40, 1.0)
        _quote_at(stack, micro(), quote)
        stack.trader.require_proposal_approval = True
        if request is None:
            request = _approved_amount(stack, micro(), 'BUY')
        if not order_book_readable:
            def open_trades():
                raise ConnectionError('socket closed')
            stack.trader.client.ib.openTrades = open_trades
        result = await stack.api.place_expressive_order(quantity=40, **request)
        return request, result, _sent(stack), stack.journal(request['client_intent_id'])
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('at_the_deferral, at_the_retry', [
    (SMALLEST, SMALLEST),     # worth nothing both times
    (1000.0, SMALLEST),       # worth 400 dollars when it was deferred, nothing when it is retried
    (SMALLEST, 1000.0),       # ... and the other way round
    (1000.0, 1000.0),         # an ordinary cover, both times
], ids=['worth-nothing-both-times', 'worth-400-then-nothing', 'worth-nothing-then-400', 'worth-400-both-times'])
async def test_a_deferred_cover_is_placed_when_it_is_retried_under_its_intent_id(
        tmp_path, at_the_deferral, at_the_retry):
    """The cover of a short 40 under an approved amount is DEFERRED - the broker's working
    orders cannot be read, so nothing is reserved or sent and the journal keeps the intent
    RETRYABLE - and is retried after a restart of the service, same request, same intent id.
    Today it is placed.

    The verdict of the approved-amount match is part of what an intent is journaled under
    (``allow_open`` is hashed into its fingerprint; the quote is not), so the retry is the
    same intent only while that verdict is the same at both attempts. Today a value of zero
    and a value of 400 dollars are both covered, and the journal row is the same at either
    quote (the next test).

    With the repair applied the verdict at 5e-324 was a no and the row another one: the two
    mixed rows were refused "intent ID reused with a different account or payload" and
    nothing was sent. Those two rows are also the retry ACROSS the repair, on one tree. The
    row a build writes at 1000.0 is the row 768b2d5 writes at 5e-324 (measured 2026-12-11:
    one fingerprint for the three, another for the tree with the repair at 5e-324), so
    "deferred at 1000.0, retried at 5e-324" is what a build meets when it retries an intent
    that 768b2d5 deferred, and the other mixed row is the reverse - measured as such with
    two processes on one journal: refused both ways. The first row, worth nothing at both
    attempts in one build, is placed on either side of the repair."""
    request, deferred, sent, row = await _cover_of_forty(tmp_path, at_the_deferral, order_book_readable=False)
    assert not deferred.is_success() and deferred.error.startswith('DEFERRED:'), deferred.error
    assert sent == [] and row['status'] == 'RETRYABLE' and row['orders'] == []

    _request, retried, sent, row = await _cover_of_forty(tmp_path, at_the_retry, request, order_book_readable=True)

    assert retried.is_success(), retried.error
    assert sent == [('MICRO', 'BUY', 40.0, 'MKT', ACCOUNT, True)]
    assert row['status'] == 'SUBMITTED' and len(row['orders']) == 1


@pytest.mark.asyncio
async def test_a_deferred_cover_is_journaled_under_one_identity_whatever_it_was_worth(tmp_path):
    """Why the two mixed rows above stand for a retry across builds. The same cover, deferred
    in two fresh services at two quotes: worth nothing, or worth 400 dollars, the intent is
    journaled under one fingerprint - the durable identity of a deferred exit does not depend
    on the quote it was deferred at. So the row any build writes at 1000.0 is the row this
    build writes at 5e-324.

    With the repair applied the two fingerprints differed: the verdict of the approved-amount
    match is part of the identity, and a zero was no longer covered."""
    journaled = []
    for name, quote in (('worth-nothing', SMALLEST), ('worth-400-dollars', 1000.0)):
        folder = tmp_path / name
        folder.mkdir()
        request, deferred, sent, row = await _cover_of_forty(folder, quote, order_book_readable=False)
        assert not deferred.is_success() and sent == [] and row['status'] == 'RETRYABLE'
        journaled.append((request['client_intent_id'], row['fingerprint']))

    assert journaled[0] == journaled[1]
