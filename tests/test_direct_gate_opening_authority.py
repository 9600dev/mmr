"""With ``require_proposal_approval`` on, the direct RPC never hands the server authority to open.

``TraderServiceApi.place_order_simple`` looks at the position once, before it
hands the order to the server. The server looks again - under the account
order lock, after the journal claim and a quote wait - and acts on what IT
finds. Until the fix of BUG-03 / BUG-02 (2026-12 register) the handler
forwarded ``allow_open=True`` for whatever its own look called "nothing here
opens", and two kinds of request went out as opens no proposal covered:

* a close whose position had gone by the server's look (its stop filled, a
  second close landed): gate read +100, server read 0, SELL 100 was placed
  with no exit stamp;
* a request the gate's look cannot size - a quantity of 0 / 0.0 / False / ''
  sent with an amount: it asked the splitter about zero shares, heard "nothing
  opens", and the server then sized the order from the amount.

The handler now withholds the authority from EVERY direct order while the
requirement is on; its own look is an early refusal and nothing more.

What that does to orders is stated over the real stack, for a position that
moves and every shape of request, in
``tests/invariants/test_direct_gate_moving_position.py``. This file holds what
that spec does not say:

1. THE WIRING. Whatever the gate's look concludes - anything a splitter can
   answer, or nothing at all - the Trader is handed ``allow_open=False`` or is
   not called; without the requirement it is handed ``True``, once.
2. AN EXIT STILL GOES OUT, in the very states where an open is now refused:
   the order the broker receives is the one it receives without the
   requirement, field for field.
3. ONE INTENT. ``allow_open`` is part of what the intent journal fingerprints.
   It used to follow the gate's look, so a deferred close asked again under
   its own intent id after the position had moved was answered "intent ID
   reused with a different account or payload" - an exit refused. Under the
   requirement the fingerprint no longer depends on the look.
4. THE REFUSAL says what the server knows, in words no caller reads as "the
   order may have been sent".
5. THE EXECUTIONER'S OWN LOOK (BUG-348, the executioner's half). The server
   hands what it found to reduce the position to ``TradeExecutioner.
   place_order``, which classifies it again - the last look before the broker -
   and had never been told that the request may not open. It now takes the
   caller's authority to open (default: may open). Withheld, an order that is
   no exit by that look is refused before any gate, audit row, reservation or
   cancel, in the sentence of the first look; an order that still is an exit
   is the same order as before, whatever its size against the position. The
   one cost is pinned by name: a position read that FAILS at that look reads
   "no exit".

   NOT here: that the direct path hands its authority down. The two keyword
   lines in ``Trader._place_order_simple`` meet the recording executioner of
   ``tests/invariants/test_proposal_gate_split.py`` (a fixed keyword list),
   which the unit's brief does not name for revision; that part went back to
   the owner, and the spec's expected failure
   (``test_direct_gate_moving_position.py``, H) still states the open half.
"""
import asyncio
import datetime as dt
import logging
from types import SimpleNamespace

import pytest
import reactivex as rx
from hypothesis import example, given, settings, strategies as st
from ib_async import Position, Stock

from quote_support import live_now
from review.test_review_order_contract import _coordinated_trader, _stock
from trader.data.event_store import EventType
from trader.data.server_order_journal import ServerOrderJournal
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action, ExecutorCondition
from trader.trading.executioner import OPENING_AUTHORITY_WITHHELD
from trader.trading.order_split import SplitPlan
from trader.trading.risk_gate import RiskGate, RiskLimits
from trader.trading.submission_outcome import CLOSE, OPEN, REJECTED, classify_submission


# --------------------------------------------------------------------------- 1. the wiring

class _RecordingTrader:
    """Everything ``TraderServiceApi.place_order_simple`` touches before it hands the order on,
    and a ``place_order_simple`` that records what it was handed. The gate's look is whatever
    the test says a splitter answered: any plan, or an exception."""

    def __init__(self, required, plan, rate=1.25, sized=7.0):
        self.require_proposal_approval = required
        self._plan, self._rate, self._sized = plan, rate, sized
        self.handed = []
        self.client = SimpleNamespace(get_snapshot=self._snapshot)
        self.executioner = SimpleNamespace(helper_create_order=self._size)

    async def _snapshot(self, contract):
        return live_now(SimpleNamespace(ask=10.0, bid=8.0))

    def _size(self, *arguments):
        if isinstance(self._sized, Exception):
            raise self._sized
        return SimpleNamespace(order=SimpleNamespace(totalQuantity=self._sized))

    def convert_notional(self, value, currency):
        return None if self._rate is None else value * self._rate

    def split_for_order(self, contract, action, quantity):
        if isinstance(self._plan, Exception):
            raise self._plan
        return self._plan

    async def place_order_simple(self, **order):
        self.handed.append(order)
        return rx.of(object())


def _hand_over(trader, action, quantity, amount, limit=None):
    return asyncio.run(TraderServiceApi(trader).place_order_simple(
        Stock('AUDIT', 'SMART', 'USD', conId=100, primaryExchange='NASDAQ'), action,
        equity_amount=amount, quantity=quantity, limit_price=limit, market_order=limit is None))


_SHARES = st.one_of(st.just(0.0), st.floats(min_value=0.0, max_value=1e6, allow_nan=False),
                    st.just(float('nan')), st.just(float('inf')))
# What the gate's look can come back with: a plan of any two numbers (a real splitter answers
# only some of them - the property does not lean on which), or no answer.
_LOOKS = st.one_of(st.builds(SplitPlan, _SHARES, _SHARES),
                   st.sampled_from([RuntimeError('position read exploded'), ValueError('not a contract')]))
_QUANTITIES = st.one_of(st.none(), st.sampled_from([0, 0.0, False, '']),
                        st.floats(min_value=0.01, max_value=1e6, allow_nan=False),
                        st.sampled_from([float('nan'), float('inf'), -5.0]))
_AMOUNTS = st.one_of(st.none(), st.floats(min_value=0.0, max_value=1e7, allow_nan=False))
_RATES = st.sampled_from([1.25, 1.25, None, 0.0])
_SIZES = st.one_of(st.floats(min_value=1.0, max_value=1e6, allow_nan=False),
                   st.just(ValueError('amount buys less than one share')))


@settings(max_examples=600, deadline=None, derandomize=True)
@example(required=True, look=SplitPlan(100.0, 0.0), action='SELL', quantity=100.0, amount=None,
         rate=1.25, sized=7.0)                                     # BUG-03: "a pure reduction", as seen at the gate
@example(required=True, look=SplitPlan(0.0, 0.0), action='BUY', quantity=0, amount=1015.0,
         rate=1.25, sized=7.0)                                     # BUG-02: the gate asked about zero shares
@given(required=st.booleans(), look=_LOOKS, action=st.sampled_from(['BUY', 'SELL', 'buy', ' Sell ']),
       quantity=_QUANTITIES, amount=_AMOUNTS, rate=_RATES, sized=_SIZES)
def test_with_the_requirement_the_trader_is_never_handed_authority_to_open(
        required, look, action, quantity, amount, rate, sized):
    """For ALL answers the gate's own look can give and ALL shapes of request."""
    trader = _RecordingTrader(required, look, rate, sized)
    _hand_over(trader, action, quantity, amount)
    if required:
        assert [order['allow_open'] for order in trader.handed] in ([], [False]), (
            f'the gate saw {look!r} for {action} quantity={quantity!r} amount={amount!r} and handed the '
            f'server authority to open: {trader.handed}')
        assert all(order['allow_open'] is False for order in trader.handed)
    else:
        # The control: without the requirement the order is handed on once, free to open.
        assert [order['allow_open'] for order in trader.handed] == [True]


@pytest.mark.parametrize('look,quantity,amount', [
    pytest.param(SplitPlan(100.0, 0.0), 100.0, None, id='a pure reduction, as seen at the gate'),
    pytest.param(SplitPlan(100.0, 10.0), 110.0, None, id='a crossing order'),
    pytest.param(SplitPlan(0.0, 0.0), 0, 1015.0, id='a zero quantity with an amount'),
    pytest.param(SplitPlan(0.0, 0.0), '', 1015.0, id='an empty quantity with an amount'),
    pytest.param(SplitPlan(7.0, 0.0), None, 1015.0, id='an amount the gate sized as a pure reduction'),
])
def test_what_the_gate_lets_through_is_handed_on_once_and_without_authority(look, quantity, amount):
    """The property above is met by a handler that calls nobody. These are the looks that must
    still reach the server - a close is never held behind a proposal."""
    trader = _RecordingTrader(True, look)
    _hand_over(trader, 'SELL', quantity, amount)
    assert [order['allow_open'] for order in trader.handed] == [False]


@pytest.mark.parametrize('look', [SplitPlan(0.0, 100.0), RuntimeError('position read exploded')],
                         ids=['nothing reduces', 'the look failed'])
def test_what_the_gate_saw_no_reduction_in_is_still_refused_before_the_server(look):
    """The early refusal stays: an order the gate's own look shows to reduce nothing, or cannot
    classify, never reaches the Trader."""
    trader = _RecordingTrader(True, look)
    result = _hand_over(trader, 'SELL', 100.0, None)
    assert trader.handed == []
    assert not result.is_success() and 'require_proposal_approval' in result.error


# --------------------------------------------------------------------------- the real server
#
# The review harness: the real Trader on the journal branch production takes, splitter,
# executioner, risk gate and lifecycle tracker; a broker that acknowledges every order and
# never fills one. Its risk gate is ON and passes these sizes, so an order that MAY open does
# reach the broker - which is what makes its absence a finding.

QUOTE = dict(last=10.0, close=9.9, ask=10.02, bid=9.98)


@pytest.fixture
def servers(tmp_path):
    made = []

    def make(*reads, required=True):
        """A server whose broker reports ``reads[i]`` shares of the stock on its i-th position
        read, and the last value from then on."""
        directory = tmp_path / f'server-{len(made)}'
        directory.mkdir()
        server = _coordinated_trader(directory, held=0)
        server.require_proposal_approval = required
        server.risk_gate = RiskGate(RiskLimits(), server.event_store)
        server.startup_time = dt.datetime(2026, 12, 8, 15, 0)      # read only when a refusal is formatted
        # The fixture's in-memory event store compares naive with aware timestamps once the
        # lifecycle tracker has written to it; the gates only need WHICH submissions exist.
        events = server.event_store
        events.query_since = lambda since, event_type=None: [
            event for event in events.events if event_type is None or event.event_type == event_type]
        quote = SimpleNamespace(contract=_stock(), **QUOTE)
        server.client.ib.tickers = lambda: [quote]
        server.client.get_snapshot.return_value = quote
        server.script, server.position_reads = list(reads), []

        def positions():
            held = server.script[min(len(server.position_reads), len(server.script) - 1)]
            server.position_reads.append(held)
            return [Position(server.ib_account, _stock(), held, 10)] if held else []

        server.get_positions = positions
        made.append(server)
        return server

    yield make
    for server in made:
        server.order_tracker.close(timeout=1)
        durable = server.__dict__.get('_server_order_journal')
        if durable is not None:
            durable.journal.close()


def _direct(server, action, quantity, amount=None, limit=None, **more):
    return TraderServiceApi(server).place_order_simple(
        _stock(), action, equity_amount=amount, quantity=quantity, limit_price=limit,
        market_order=limit is None, **more)


def _at_the_broker(server):
    """Every order the broker was handed, as the broker sees it - and whether the audit trail
    stamps its submission an exit (True) or counts it as an opening (False). The intent id in
    the broker reference differs from run to run: only its owner is kept."""
    stamped = {event.order_id: bool(event.metadata.get('exit_class'))
               for event in server.event_store.events if event.event_type == EventType.ORDER_SUBMITTED}
    return [dict(conId=trade.contract.conId, exchange=trade.contract.exchange, action=trade.order.action,
                 quantity=float(trade.order.totalQuantity), orderType=trade.order.orderType,
                 lmtPrice=trade.order.lmtPrice, tif=trade.order.tif, outsideRth=trade.order.outsideRth,
                 account=trade.order.account, owner=trade.order.orderRef.split('|mmr:')[0],
                 exit=stamped.get(trade.order.orderId))
            for trade in server.placed]


def _claim(server, intent):
    row = server.server_order_journal().get(intent)
    return row['status'], len(row['orders'])


def _with_and_without_the_requirement(servers, reads):
    """Two servers in the same state: one with the requirement (the gate looks first, so the
    first of ``reads`` is the gate's and the rest are the server's), one without (nobody looks
    before the server: it gets the server's reads)."""
    return servers(*reads, required=True), servers(*(reads[1:] or reads), required=False)


# --------------------------------------------------------------------------- 2. an exit still goes out

# (the gate's read and then the server's, action, quantity, amount, limit) -> the shares that go out.
# Every row is a state in which the handler now withholds authority it used to hand on.
_EXITS = {
    'the position stands still: a plain close': ((100.0,), 'SELL', 100.0, None, None, 100.0),
    'the position stands still: a partial close': ((100.0,), 'SELL', 40.0, None, None, 40.0),
    'the position stands still: a cover': ((-50.0,), 'BUY', 50.0, None, None, 50.0),
    'the position stands still: a limit exit': ((100.0,), 'SELL', 100.0, None, 12.0, 100.0),
    'the position stands still: an amount-sized exit': ((500.0,), 'SELL', None, 1000.0, None, 100.0),
    'the position stands still: an amount-sized exit, quantity 0': ((500.0,), 'SELL', 0, 1000.0, None, 100.0),
    'the position stands still: an amount-sized exit, quantity empty': ((500.0,), 'SELL', '', 1000.0, None, 100.0),
    'the position grows after the gate looked': ((100.0, 150.0), 'SELL', 100.0, None, None, 100.0),
    'the position shrinks, the order still fits': ((100.0, 40.0), 'SELL', 40.0, None, None, 40.0),
    'a short grows after the gate looked': ((-50.0, -80.0), 'BUY', 50.0, None, None, 50.0),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('state', sorted(_EXITS))
async def test_an_exit_is_the_same_order_with_the_authority_withheld_as_with_it(servers, state):
    """An order that only reduces the position the server reads never needed the authority:
    withheld (the requirement on) or handed over (off), the broker receives the same order,
    field for field, stamped an exit, and the caller is told it was placed."""
    reads, action, quantity, amount, limit, shares = _EXITS[state]
    withheld, handed = _with_and_without_the_requirement(servers, reads)

    result = await _direct(withheld, action, quantity, amount, limit)
    control = await _direct(handed, action, quantity, amount, limit)

    assert result.is_success() and not result.error, result.error
    sent = _at_the_broker(withheld)
    assert [(order['action'], order['quantity'], order['exit']) for order in sent] == [(action, shares, True)]
    assert sent == _at_the_broker(handed), 'the requirement changed an order that only reduces'
    assert control.is_success() and not control.error
    assert withheld.client.ib.cancelOrder.call_count == handed.client.ib.cancelOrder.call_count == 0


# (the gate's read and then the server's, action, quantity, amount) -> (reduction sent, opening refused)
_PART_EXITS = {
    'the position shrinks under a close': ((100.0, 40.0), 'SELL', 100.0, None, 40.0, 60.0),
    'a short shrinks under a cover': ((-50.0, -20.0), 'BUY', 50.0, None, 20.0, 30.0),
    'an amount-sized exit meets a smaller position': ((500.0, 30.0), 'SELL', None, 1000.0, 30.0, 70.0),
    'a zero quantity with an amount crosses the position': ((50.0,), 'SELL', 0, 1000.0, 50.0, 50.0),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('state', sorted(_PART_EXITS))
async def test_where_only_part_still_reduces_that_part_goes_out_as_the_exit_it_is(servers, state):
    """The position the server reads no longer covers the order. What reduces it is placed -
    the very order the server places for these shares when it MAY open - and the rest is not:
    with the authority handed over the rest went out as a second, opening order."""
    reads, action, quantity, amount, reduction, opening = _PART_EXITS[state]
    withheld, handed = _with_and_without_the_requirement(servers, reads)

    result = await _direct(withheld, action, quantity, amount)
    await _direct(handed, action, quantity, amount)

    sent = _at_the_broker(withheld)
    assert [(order['action'], order['quantity'], order['exit']) for order in sent] == [(action, reduction, True)]
    assert sent == _at_the_broker(handed)[:1], 'the reduction is not the order it is without the requirement'
    assert [(order['quantity'], order['exit']) for order in _at_the_broker(handed)[1:]] == [(opening, False)]
    # The caller is told both halves.
    assert result.execution_outcome['reduction'] == dict(
        status='SUBMITTED', quantity=reduction, order_ids=[withheld.placed[0].order.orderId])
    assert (result.execution_outcome['opening']['status'], result.execution_outcome['opening']['quantity']) == (
        'REJECTED', opening)
    assert result.error.startswith('PARTIAL: reduction SUBMITTED; opening REJECTED') and 'proposal' in result.error


# (the gate's read and then the server's, action, quantity, amount) -> shares that opened before the fix
_NOT_AN_EXIT_ANY_MORE = {
    'a long closed meanwhile': ((100.0, 0.0), 'SELL', 100.0, None, 100.0),
    'a long already flipped short': ((100.0, -100.0), 'SELL', 100.0, None, 100.0),
    'a short covered meanwhile': ((-50.0, 0.0), 'BUY', 50.0, None, 50.0),
    'a zero quantity with an amount, from flat': ((0.0,), 'BUY', 0, 1000.0, 99.0),
    'an empty quantity with an amount, a short sale from flat': ((0.0,), 'SELL', '', 1000.0, 100.0),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('state', sorted(_NOT_AN_EXIT_ANY_MORE))
async def test_an_order_no_share_of_which_reduces_the_position_the_server_reads_is_not_placed(servers, state):
    """The newly refused orders. Nothing reaches the broker, nothing is cancelled, the intent
    is filed REJECTED with no order - and without the requirement (the control) the same
    request is an ordinary gated open that goes out."""
    reads, action, quantity, amount, shares = _NOT_AN_EXIT_ANY_MORE[state]
    withheld, handed = _with_and_without_the_requirement(servers, reads)

    result = await _direct(withheld, action, quantity, amount, client_intent_id='the-order')
    control = await _direct(handed, action, quantity, amount)

    assert withheld.placed == [] and withheld.client.ib.cancelOrder.call_count == 0
    withheld.client.subscribe_place_order.assert_not_awaited()
    assert not result.is_success() and 'approved proposal' in result.error
    assert _claim(withheld, 'the-order') == ('REJECTED', 0)
    assert control.is_success(), control.error
    assert [(order['action'], order['quantity'], order['exit']) for order in _at_the_broker(handed)] == [
        (action, shares, False)]


# --------------------------------------------------------------------------- 3. one intent

@pytest.fixture
def fingerprints(monkeypatch):
    """Every (intent id, fingerprint) the durable journal is asked to claim."""
    seen, claim = [], ServerOrderJournal.claim

    def recording(journal, intent_id, fingerprint, account):
        seen.append((intent_id, fingerprint))
        return claim(journal, intent_id, fingerprint, account)

    monkeypatch.setattr(ServerOrderJournal, 'claim', recording)
    return seen


@pytest.mark.asyncio
@pytest.mark.parametrize('required', [True, False], ids=['required', 'not required'])
async def test_the_fingerprint_of_a_direct_intent_does_not_follow_the_gates_look(servers, fingerprints, required):
    """The same request against three positions: the gate sees a pure reduction, a crossing
    order, a larger position. One request, one fingerprint. (Under the requirement the first
    two used to differ: allow_open True, then False.)"""
    for held in (150.0, 100.0, 400.0):
        await _direct(servers(held, required=required), 'SELL', 110.0, client_intent_id='the-close')
    assert [intent for intent, _ in fingerprints] == ['the-close'] * 3
    assert len({fingerprint for _, fingerprint in fingerprints}) == 1


@pytest.mark.asyncio
async def test_the_fingerprint_still_tells_a_request_that_may_open_from_one_that_may_not(servers, fingerprints):
    """What was NOT taken out of the fingerprint: the authority itself is part of the request."""
    await _direct(servers(150.0, required=True), 'SELL', 110.0, client_intent_id='the-close')
    await _direct(servers(150.0, required=False), 'SELL', 110.0, client_intent_id='the-close')
    assert len({fingerprint for _, fingerprint in fingerprints}) == 2


async def _deferred_then_asked_again(server, quantity, then_held):
    """A close is deferred behind another owner's stop that holds every share; that owner
    retires its stop, the position becomes ``then_held``, and the SAME request is sent again
    under the SAME intent id."""
    stop = await server.place_standalone_order(_stock(), 'SELL', server.script[0], 'STP', aux_price=8.0,
                                               order_ref='orb_other', client_intent_id='their-stop')
    assert stop.is_success(), stop.error
    their_stop = server.placed[0]
    first = await _direct(server, 'SELL', quantity, client_intent_id='the-close')
    assert not first.is_success() and 'DEFERRED' in first.error
    assert _claim(server, 'the-close') == ('RETRYABLE', 0)
    assert [trade.order.orderType for trade in server.placed] == ['STP']

    server.client.ib.cancelOrder(their_stop.order)
    assert their_stop.orderStatus.status == 'Cancelled'
    server.script = [then_held]
    server.position_reads.clear()
    return await _direct(server, 'SELL', quantity, client_intent_id='the-close')


@pytest.mark.asyncio
async def test_a_close_deferred_as_a_crossing_order_and_asked_again_as_a_pure_reduction_is_one_intent(servers):
    """held 100, SELL 110 (the gate sees a crossing order); deferred; then 110 are held and the
    gate sees a pure reduction. It was answered "intent ID reused with a different account or
    payload" and nothing was sent - an exit refused. It is the same intent: asked again, the
    close goes out whole."""
    server = servers(100.0)
    second = await _deferred_then_asked_again(server, 110.0, then_held=110.0)

    assert second.is_success() and not second.error, second.error
    assert 'different account or payload' not in str(second.error)
    assert [(order['action'], order['quantity'], order['orderType'], order['exit'])
            for order in _at_the_broker(server)[1:]] == [('SELL', 110.0, 'MKT', True)]
    assert _claim(server, 'the-close') == ('SUBMITTED', 1)


@pytest.mark.asyncio
async def test_a_close_deferred_as_a_pure_reduction_and_asked_again_as_a_crossing_order_is_one_intent(servers):
    """The other way round: held 110, SELL 110, deferred; then 100 are held. Asked again, the
    100 that still reduce are sold and the 10 that would open a short are refused."""
    server = servers(110.0)
    second = await _deferred_then_asked_again(server, 110.0, then_held=100.0)

    assert 'different account or payload' not in str(second.error)
    assert [(order['action'], order['quantity'], order['orderType'], order['exit'])
            for order in _at_the_broker(server)[1:]] == [('SELL', 100.0, 'MKT', True)]
    assert second.execution_outcome['opening']['status'] == 'REJECTED'
    assert second.execution_outcome['opening']['quantity'] == 10.0
    assert _claim(server, 'the-close') == ('PARTIAL', 1)


@pytest.mark.asyncio
async def test_an_intent_id_is_still_not_given_to_another_request(servers):
    """The control for the two tests above: the same id with another size IS another payload."""
    server = servers(100.0)
    await _deferred_then_asked_again(server, 100.0, then_held=100.0)
    sent = len(server.placed)
    other = await _direct(server, 'SELL', 60.0, client_intent_id='the-close')
    assert not other.is_success() and 'different account or payload' in other.error
    assert len(server.placed) == sent


# --------------------------------------------------------------------------- 4. the refusal

# Words a caller classifies a failed reply by (trader.trading.submission_outcome, the trader's own
# transient-refusal test, the CLI's hint for margin refusals). A sentence that carried one of the
# first group would be filed "the order may have been sent" or journaled RETRYABLE. The sentence
# itself brings none of them; "REJECTED:" in the reply is the journal's verdict, put in front.
_READ_AS_UNCERTAIN = ('UNKNOWN:', 'DEFERRED:', 'unknown', 'timeout', 'timed out', 'connection')
_READ_AS_SOMETHING_ELSE = ('PARTIAL:', 'reject', 'refus', 'risk gate', 'margin', 'leverage')


async def _refusal_of(server, action=Action.SELL, quantity=50.0):
    observable = await server._place_order_simple(
        _stock(), action, equity_amount=None, quantity=quantity, limit_price=None, market_order=True,
        stop_loss_percentage=0.0, allow_open=False)
    errors = []
    observable.subscribe(on_next=lambda _: None, on_error=errors.append)
    assert len(errors) == 1 and server.placed == []
    return str(errors[0])


@pytest.mark.asyncio
@pytest.mark.parametrize('required', [True, False], ids=['required', 'not required'])
async def test_the_refusal_says_what_the_server_knows_and_no_more(servers, required):
    """The server refuses because this request may not open and no share of it reduces the
    position it has just read. It does NOT know that the request ever was a reduction (a zero
    quantity sent with an amount never was), nor why the authority was withheld: the proposal
    requirement withholds it, and so does the journal-outage override, with the requirement
    off."""
    text = await _refusal_of(servers(0.0, required=required))
    assert 'approved proposal' in text
    assert 'no share of this order reduces the position held now' in text
    assert 'no longer held' not in text, 'the request need never have been a reduction'
    assert 'require_proposal_approval' not in text, 'not known here: the journal-outage override withholds it too'
    lowered = text.lower()
    assert not [word for word in _READ_AS_UNCERTAIN + _READ_AS_SOMETHING_ELSE if word.lower() in lowered]


@pytest.mark.asyncio
async def test_the_refusal_is_filed_as_a_refusal_by_every_caller_that_reads_it(servers):
    """Through the RPC: the reply is the journal's verdict and the server's sentence. Read as
    the executor reads a failed reply, it is a refusal for an open and for a close alike -
    never "may have been sent" - and the journal does not hold the intent open for a retry."""
    server = servers(100.0, 0.0)
    result = await _direct(server, 'SELL', 100.0, client_intent_id='the-close')

    assert result.error.startswith('REJECTED: intent the-close: Opening exposure requires an approved proposal')
    assert _claim(server, 'the-close') == ('REJECTED', 0)
    for kind in (OPEN, CLOSE):
        assert classify_submission(kind, approve_started=True, raised=False, error_text=result.error,
                                   not_submitted=False, order_ids_recovered=False) == REJECTED
    # Asked again under the same id while the gate sees the position once more: the journal
    # replays the stored refusal, word for word, and nothing is sent.
    server.script = [100.0, 0.0]
    server.position_reads.clear()
    again = await _direct(server, 'SELL', 100.0, client_intent_id='the-close')
    assert not again.is_success() and result.error == f'REJECTED: intent the-close: {again.error}'
    assert server.placed == [] and _claim(server, 'the-close') == ('REJECTED', 0)


# (the gate's read and then the server's - the last is also what the line reads again)
_REFUSED_AT_THE_SERVERS_LOOK = {
    'the long was closed meanwhile': ((100.0, 0.0), 'position 0.0'),
    'the long has already flipped short': ((100.0, -100.0), 'position -100.0'),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('state', sorted(_REFUSED_AT_THE_SERVERS_LOOK))
async def test_the_servers_refusal_is_said_once_in_its_log_with_the_order_and_the_position(servers, caplog, state):
    """BUG-349 (the trader's half). The refusal used to leave no line in the trader's log:
    the reply and a REJECTED row in the intent journal were all there was. One WARNING now -
    the action, the quantity, the instrument, the position - and nothing else changes: the
    reply is the one it was, nothing is sent, and no audit event is written for it (which
    refusals leave one is the owner's, decision 104)."""
    reads, position = _REFUSED_AT_THE_SERVERS_LOOK[state]
    server = servers(*reads)
    with caplog.at_level(logging.WARNING):
        result = await _direct(server, 'SELL', 100.0, client_intent_id='the-close')

    said = [record for record in caplog.records if 'carries no authority to open' in record.getMessage()]
    assert [record.levelno for record in said] == [logging.WARNING]
    line = said[0].getMessage()
    assert line.startswith('direct order not sent: ')
    assert all(part in line for part in ('SELL', '100.0', 'AUDIT', 'conId 100', position)), line
    assert result.error == f'REJECTED: intent the-close: {OPENING_AUTHORITY_WITHHELD}'
    assert server.placed == [] and server.event_store.events == []
    assert _claim(server, 'the-close') == ('REJECTED', 0)


@pytest.mark.asyncio
async def test_an_exit_that_is_placed_and_a_part_that_is_not_opened_say_no_such_line(servers, caplog):
    """The control: the line belongs to the order no share of which reduces. A close that
    goes out, and a crossing order whose reduction goes out, do not say it."""
    with caplog.at_level(logging.WARNING):
        assert (await _direct(servers(100.0), 'SELL', 100.0)).is_success()
        crossing = servers(100.0, 40.0)
        await _direct(crossing, 'SELL', 100.0)
    assert [float(trade.order.totalQuantity) for trade in crossing.placed] == [40.0]
    assert not [record for record in caplog.records if 'carries no authority to open' in record.getMessage()]


# The handler's half of BUG-349: the refusal made BEFORE the Trader is asked - the handler's
# own look shows no share of the order to reduce anything - left no line either.

_FRONT_DOOR = ('Direct order rejected: require_proposal_approval is true. New trades must go through '
               'propose → approve (see `mmr propose` and `mmr approve`). Orders that reduce an existing '
               'position (closes, resize trims) are exempt automatically. If this order was meant to reduce a '
               'position: the trader read none that it reduces - the broker reports none for this account, '
               'or IB has not reported it yet (in the moments after a fill); in that case repeat the request '
               'as a new one.')
_SAID_AT_THE_FRONT_DOOR = 'direct order refused before the trader was asked: '

# (the position at the handler's look, action, quantity, what the line says that look made of the order)
_REFUSED_AT_THE_HANDLERS_LOOK = {
    'nothing is held: SELL 100': (0.0, 'SELL', 100.0, 'against it 0.0 would reduce and 100.0 would open'),
    'a buy onto a long: BUY 50': (100.0, 'BUY', 50.0, 'against it 0.0 would reduce and 50.0 would open'),
    'a sell onto a short: SELL 30': (-50.0, 'SELL', 30.0, 'against it 0.0 would reduce and 30.0 would open'),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('state', sorted(_REFUSED_AT_THE_HANDLERS_LOOK))
async def test_the_handlers_refusal_is_said_once_in_the_log_with_the_order_and_the_position(servers, caplog, state):
    """BUG-349 (the handler's half). One WARNING - the action, the quantity, the instrument,
    and the position as the handler's one look read it: what of the order would reduce it and
    what would open - and nothing else changes: the reply is the sentence it was, the Trader
    is not asked (no journal row), the position is not read a second time, nothing is sent or
    cancelled, and no audit event is written (which refusals leave one is the owner's,
    decision 104)."""
    held, action, quantity, position = _REFUSED_AT_THE_HANDLERS_LOOK[state]
    server = servers(held)
    with caplog.at_level(logging.WARNING):
        result = await _direct(server, action, quantity, client_intent_id='the-order')

    said = [record for record in caplog.records if _SAID_AT_THE_FRONT_DOOR in record.getMessage()]
    assert [record.levelno for record in said] == [logging.WARNING]
    line = said[0].getMessage()
    assert line.startswith(_SAID_AT_THE_FRONT_DOOR)
    assert all(part in line for part in (action, str(quantity), 'AUDIT', 'conId 100', position,
                                         'may not open', 'no share of it reduces')), line
    assert not result.is_success() and str(result.error) == _FRONT_DOOR
    assert server.placed == [] and server.event_store.events == []
    assert server.client.ib.cancelOrder.call_count == 0
    assert server.server_order_journal().get('the-order') is None
    assert server.position_reads == [held], 'one look, as before: the line reads nothing again'
    assert not [record for record in caplog.records if 'carries no authority to open' in record.getMessage()], (
        'the Trader was not asked: its own line is not said')


@pytest.mark.asyncio
async def test_the_handlers_refusal_is_said_when_the_position_cannot_be_read(servers, caplog):
    """A position that cannot be read is treated as an open by the splitter, which says so
    itself; the refusal that follows has its line too."""
    server = servers(100.0)

    def unreadable():
        raise RuntimeError('positions feed down')

    server.get_positions = unreadable
    with caplog.at_level(logging.WARNING):
        result = await _direct(server, 'SELL', 100.0)
    said = [record.getMessage() for record in caplog.records if _SAID_AT_THE_FRONT_DOOR in record.getMessage()]
    assert len(said) == 1 and 'against it 0.0 would reduce and 100.0 would open' in said[0], said
    assert [record for record in caplog.records if 'could not read broker positions' in record.getMessage()]
    assert str(result.error) == _FRONT_DOOR and server.placed == []


def test_the_handlers_refusal_is_said_when_its_look_gave_no_answer(caplog):
    """A look that raises was logged as that - the reason, not the refusal ("split check
    failed ... treating as an open"). The refusal has its line now, and says there was no
    answer to state."""
    trader = _RecordingTrader(True, RuntimeError('position read exploded'))
    with caplog.at_level(logging.WARNING):
        result = _hand_over(trader, 'SELL', 100.0, None)
    said = [record.getMessage() for record in caplog.records if _SAID_AT_THE_FRONT_DOOR in record.getMessage()]
    assert len(said) == 1 and all(part in said[0] for part in (
        'SELL', '100.0', 'AUDIT', 'conId 100', 'the position could not be read, or the order not split against it'))
    assert trader.handed == [] and str(result.error) == _FRONT_DOOR


@pytest.mark.asyncio
async def test_an_order_the_handler_hands_on_says_no_such_line(servers, caplog):
    """The control: the line belongs to the order refused at the handler. A close that goes
    out, a crossing order whose reduction goes out, an order the Trader refuses at ITS look,
    and any order where proposals are not required do not say it."""
    with caplog.at_level(logging.WARNING):
        assert (await _direct(servers(100.0), 'SELL', 100.0)).is_success()
        crossing = servers(100.0)
        await _direct(crossing, 'SELL', 150.0)
        await _direct(servers(100.0, 0.0), 'SELL', 100.0)
        opened = servers(0.0, required=False)
        assert (await _direct(opened, 'BUY', 10.0, limit=10.0)).is_success()
    assert [float(trade.order.totalQuantity) for trade in crossing.placed] == [100.0]
    assert [float(trade.order.totalQuantity) for trade in opened.placed] == [10.0]
    assert not [record for record in caplog.records if _SAID_AT_THE_FRONT_DOOR in record.getMessage()]


# --------------------------------------------------------------------------- 5. the executioner's own look

async def _handed_to_the_executioner(server, action, quantity, limit=None, **authority):
    """One order as the direct path builds it and hands it over - valued at the quote, as
    there - to the real executioner: the errors it answers with (an order that is placed
    answers with none)."""
    pair = server.executioner.helper_create_order(
        _stock(), action, server.client.get_snapshot.return_value, None, quantity, limit, limit is None, 0.0,
        algo_name='global')
    observable = await server.executioner.place_order(
        pair, ExecutorCondition.SANITY_CHECK, position_value_hint=quantity * QUOTE['ask'], **authority)
    errors = []
    observable.subscribe(on_next=lambda _: None, on_error=errors.append)
    return errors


def _watched(server):
    """Everything an opening order touches before it is refused or sent: the calls made to the
    trading filter, the margin preview and the reservation are listed."""
    seen = []
    gate, margin, reserve = server.risk_gate.check_instrument, server.margin_checks, server.reserve_broker_order

    def filtered(**instrument):
        seen.append('trading filter')
        return gate(**instrument)

    async def previewed(contract, order):
        seen.append('margin')
        return await margin(contract, order)

    async def reserved(order, is_exit=False, contract=None):
        seen.append('reservation')
        return await reserve(order, is_exit=is_exit, contract=contract)

    server.risk_gate.check_instrument, server.margin_checks, server.reserve_broker_order = filtered, previewed, reserved
    return seen


def _stamps(server):
    """Whether each submission was stamped an exit, in the order they were sent. (Handed to the
    executioner outside an intent, an order has no id yet when its submission is recorded, so
    the rows are read in order and not by id.)"""
    return [bool(event.metadata.get('exit_class')) for event in server.event_store.events
            if event.event_type == EventType.ORDER_SUBMITTED]


def _orders(server):
    """Every order at the broker, field for field, without the stamp ``_at_the_broker`` looks
    up by order id."""
    return [{field: value for field, value in order.items() if field != 'exit'} for order in _at_the_broker(server)]


# (position at the executioner's look, action, quantity, what else the order is handed with)
_NO_EXIT_AT_THE_LAST_LOOK = {
    'long 100 at the first look, flat at the last: SELL 100': (0.0, Action.SELL, 100.0, {}),
    'the long has already flipped short: SELL 100': (-100.0, Action.SELL, 100.0, {}),
    'the short was covered meanwhile: BUY 50': (0.0, Action.BUY, 50.0, {}),
    'a buy onto a long': (100.0, Action.BUY, 50.0, {}),
    'handed over as an opening part, with the authority withheld': (100.0, Action.SELL, 100.0, dict(force_open=True)),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('state', sorted(_NO_EXIT_AT_THE_LAST_LOOK))
async def test_with_the_authority_withheld_what_is_no_exit_at_the_executioners_look_is_not_sent(servers, state):
    """Refused in the first look's sentence, before anything else: no gate is asked, no audit
    row is written, nothing is reserved, cancelled or sent. With the authority (the control -
    what every caller of the executioner gets today) the same order goes through the opening
    gates of this world and is placed as the opening it is."""
    held, action, quantity, more = _NO_EXIT_AT_THE_LAST_LOOK[state]
    withheld, handed = servers(held), servers(held)
    seen = _watched(withheld)

    errors = await _handed_to_the_executioner(withheld, action, quantity, allow_open=False, **more)

    assert [(type(error), str(error)) for error in errors] == [(ValueError, OPENING_AUTHORITY_WITHHELD)]
    assert withheld.placed == [] and seen == [] and withheld.event_store.events == []
    assert withheld.client.ib.cancelOrder.call_count == 0
    withheld.client.subscribe_place_order.assert_not_awaited()

    assert await _handed_to_the_executioner(handed, action, quantity, **more) == []
    assert [(order['action'], order['quantity']) for order in _orders(handed)] == [(str(action), quantity)]
    assert _stamps(handed) == [False]


# (position at the executioner's look, action, quantity, limit)
_STILL_AN_EXIT_AT_THE_LAST_LOOK = {
    'a plain close': (100.0, Action.SELL, 100.0, None),
    'a partial close': (100.0, Action.SELL, 40.0, None),
    'a cover': (-50.0, Action.BUY, 50.0, None),
    'a limit exit': (100.0, Action.SELL, 100.0, 12.0),
    # Owner decision 3: an exit keeps the size it was asked for. The position shrank after
    # the caller looked; what it handed over is still exit-class by its direction.
    'a close larger than what is left of the position': (40.0, Action.SELL, 100.0, None),
    'a cover larger than what is left of the short': (-20.0, Action.BUY, 50.0, None),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('state', sorted(_STILL_AN_EXIT_AT_THE_LAST_LOOK))
async def test_an_exit_at_the_executioners_look_is_the_same_order_with_the_authority_withheld(servers, state):
    """The withheld authority costs an exit nothing at this look either: the broker receives
    the order it receives when the executioner is told nothing, field for field, whole,
    stamped an exit - and no opening gate is asked about it."""
    held, action, quantity, limit = _STILL_AN_EXIT_AT_THE_LAST_LOOK[state]
    withheld, handed = servers(held), servers(held)
    seen = _watched(withheld)

    assert await _handed_to_the_executioner(withheld, action, quantity, limit, allow_open=False) == []
    assert await _handed_to_the_executioner(handed, action, quantity, limit) == []

    sent = _orders(withheld)
    assert [(order['action'], order['quantity']) for order in sent] == [(str(action), quantity)]
    assert sent == _orders(handed), 'the withheld authority changed an exit'
    assert _stamps(withheld) == _stamps(handed) == [True]
    assert 'margin' not in seen and 'trading filter' in seen      # the filter is only observed for an exit
    assert withheld.client.ib.cancelOrder.call_count == handed.client.ib.cancelOrder.call_count == 0


def _the_position_read_fails(server, times):
    """The first ``times`` reads of the position raise; later ones answer as before."""
    read, failures = server.get_positions, [times]

    def flaky():
        if failures[0] > 0:
            failures[0] -= 1
            raise ConnectionError('positions unavailable')
        return read()

    server.get_positions = flaky


@pytest.mark.asyncio
async def test_the_cost_a_position_read_that_fails_at_the_executioners_look_reads_no_exit(servers, caplog):
    """THE COST OF THE RULE, by name. The executioner's look answers "no exit" when the
    position read itself fails. A real close whose caller read the position, and whose read
    at the executioner then raised ONCE, is refused - where, with the authority (today, and
    the control), it goes on through the opening gates, which read the position again, and
    is sent. Nothing runs between the caller's look and the executioner's today, so the
    state cannot occur; a change that puts a wait between the two has to bring this test
    back to the owner."""
    withheld, handed = servers(100.0), servers(100.0)
    _the_position_read_fails(withheld, 1)
    _the_position_read_fails(handed, 1)

    errors = await _handed_to_the_executioner(withheld, Action.SELL, 100.0, allow_open=False)

    assert [str(error) for error in errors] == [OPENING_AUTHORITY_WITHHELD]
    assert withheld.placed == [] and withheld.event_store.events == []
    assert await _handed_to_the_executioner(handed, Action.SELL, 100.0) == []
    assert [(order['action'], order['quantity']) for order in _orders(handed)] == [('SELL', 100.0)]
    assert _stamps(handed) == [False]


@pytest.mark.asyncio
async def test_a_position_that_stays_unreadable_was_never_sent_the_authority_changes_the_reason(servers, caplog):
    """Beside the cost, its limit: while the position STAYS unreadable the order is not sent
    with the authority either - the concentration check cannot value the holding it would
    add to. Withheld, it is refused earlier, in the authority's sentence, and the line in the
    log says that the position could not be read."""
    withheld, handed = servers(100.0), servers(100.0)
    _the_position_read_fails(withheld, 10 ** 6)
    _the_position_read_fails(handed, 10 ** 6)

    with caplog.at_level(logging.WARNING):
        errors = await _handed_to_the_executioner(withheld, Action.SELL, 100.0, allow_open=False)

    assert [str(error) for error in errors] == [OPENING_AUTHORITY_WITHHELD]
    said = [record.getMessage() for record in caplog.records if 'carries no authority to open' in record.getMessage()]
    assert len(said) == 1 and 'the position could not be read' in said[0]
    refused, = await _handed_to_the_executioner(handed, Action.SELL, 100.0)
    assert 'aggregate position could not be valued' in str(refused)
    assert withheld.placed == handed.placed == []


@pytest.mark.asyncio
async def test_the_executioners_refusal_is_said_once_with_the_order_and_the_position(servers, caplog):
    """One WARNING: the action, the quantity, the instrument and the position."""
    server = servers(-100.0)
    with caplog.at_level(logging.WARNING):
        await _handed_to_the_executioner(server, Action.SELL, 100.0, allow_open=False)
    said = [record for record in caplog.records if 'carries no authority to open' in record.getMessage()]
    assert [record.levelno for record in said] == [logging.WARNING]
    line = said[0].getMessage()
    assert all(part in line for part in ('SELL', '100.0', 'AUDIT', 'conId 100', 'position -100.0')), line


@pytest.mark.asyncio
async def test_the_executioner_refuses_in_the_sentence_of_the_first_look(servers):
    """One sentence for one refusal, wherever the position is looked at: what the server says
    at its own look is, word for word, what the executioner says at the last."""
    assert await _refusal_of(servers(0.0)) == OPENING_AUTHORITY_WITHHELD
    lowered = OPENING_AUTHORITY_WITHHELD.lower()
    assert not [word for word in _READ_AS_UNCERTAIN + _READ_AS_SOMETHING_ELSE if word.lower() in lowered]
