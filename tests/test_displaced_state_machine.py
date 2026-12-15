"""For ALL sequences of placements: a placement touches only its own instrument.

``test_displaced_record_lifetime.py`` writes down the sequences someone
thought of. Every defect in this area sat in a sequence nobody had: a record
left by one path, read by another, two requests later, for another instrument.
This file lets Hypothesis choose the sequence.

The machine drives the REAL stack (tests/staged_broker.py) with three kinds of
request on two held instruments -

    protect   a standalone stop                       (``mmr protect``)
    approve   a close through the expressive path     (``approve``, the executor)
    close     a close through the direct path         (``mmr close`` / ``sell``)

- each of which is, at Hypothesis's choice,

    accepted                    placed and working
    refused before the broker   malformed: refused before reduction coordination runs
    refused after coordination  the position cannot be read once the caller's own
                                working exits have been cancelled: nothing was sent
                                (until the order id was asked for BEFORE the first
                                cancel - owner decision 4 - "the gateway hands out no
                                order id" was this failure; it cancels nothing now)
    no order id                 the gateway hands out no order id: refused before
                                anything is cancelled for the order

and between requests the exchange may fill a working order. After every
request these must hold:

  1. every order the request caused to be SENT is for the request's own
     instrument, and is either the order that was asked for or the re-placement
     of an exit this very request cancelled;
  2. no reducing order is sent for an instrument that is flat;
  3. the working exits of an instrument never add up to more than is held;
  4. nothing the request cancelled is left on record for a later request to find;
  5. EVERY exit the request cancelled is named in its reply, or was put back by
     it on its own terms for what was left of it. A request cancels all of the
     caller's working exits, and the sequences here leave two of them working
     often enough that a reply naming one of two, a restore of one of two and a
     record of one of two each fail this machine;
  6. a request that cancelled a working exit and then FAILED met a failure
     that could not be known before the cancel - an unconfirmed cancel, the
     position unreadable or nothing free after it, the send, the broker's
     verdict - and no other (owner decision 4: "no exit cancelled before every
     refusal knowable in advance has passed").

With the expressive path in the mix the machine found BUG-05 (the record of
what a placement cancelled outlived it, and a later refused request for another
instrument re-placed the old stop - or, found by this machine and not in the
register, an old MARKET close; and an `approve` named nothing it cancelled), so
that machine was a strict xfail until the repair: the expressive path now
reads the record before it releases the order lock (it names what it cancelled,
in the warnings of a success and in the error of a failure) and a record nobody
read is discarded when the next request takes the lock. The same machine
without the expressive requests passed before the repair too and is what
notices a regression in the two paths that always read the record.

Invariant 4 names the mechanism rather than the harm, on purpose: 1 and 2 need
a specific three-request sequence that random generation finds in about one
run in three (measured over 40 seeds), which would have made the strict xfail
flaky. 4 - and 5 - failed on the first accepted `approve` that cancelled
anything, so the xfail was reliable; were the record gone from the executioner
altogether 4 would hold trivially and the others remain.
"""
import asyncio
import shutil
import tempfile
from pathlib import Path

from hypothesis import HealthCheck, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from staged_broker import TERMINAL, audit, names_order, other, staged_stack

_INSTRUMENTS = st.sampled_from(['AUDIT', 'OTHER'])
_OUTCOMES = st.sampled_from(['accepted', 'refused-before-the-broker', 'refused-after-coordination',
                             'no-order-id'])
_SHARES = st.sampled_from([0.25, 0.5, 1.0])          # of what is held
_STOPS = st.sampled_from([6.5, 7.25, 8.0])


# The failures that may FOLLOW a cancel, by the words they are filed by: every other refusal
# of a placement can be known before anything is cancelled for it, and is (owner decision 4).
_FOLLOWS_A_CANCEL = (
    'competing reduction cancellation not confirmed',        # a cancel that is not confirmed
    'broker inventory unreadable after cancellation',        # the position unreadable after the cancel
    'reduction already filled or reserved',                  # the recount finds nothing free
    'did not return a receipt',                              # the send, the receipt
    'IB REJECTED',                                           # the broker's own verdict on the replacement
    'is NOT working',                                        # ... or the replacement ended
)


class DisplacedRecordMachine(RuleBasedStateMachine):
    """Subclasses choose whether the expressive path takes part."""

    EXPRESSIVE = True

    def __init__(self):
        super().__init__()
        self.directory = Path(tempfile.mkdtemp(prefix='displaced-machine-'))
        self.loop = asyncio.new_event_loop()
        self.stack = staged_stack(self.directory, held=100, other_held=50)
        self.broker = self.stack.broker
        self.contracts = {'AUDIT': audit(), 'OTHER': other()}
        self.calls = 0

    def teardown(self):
        try:
            self.stack.close()
        finally:
            self.loop.close()
            shutil.rmtree(self.directory, ignore_errors=True)

    # ------------------------------------------------------------------ one request
    def _request(self, symbol, outcome, send, wanted):
        """Run one request and check what it caused. ``wanted`` is (order type, side)."""
        contract = self.contracts[symbol]
        broker = self.broker
        held_before = {name: broker.held(c) for name, c in self.contracts.items()}
        sent_before, cancels_before = len(broker.sent), len(broker.cancels)
        there_before = set(broker.trades)
        if outcome == 'refused-after-coordination':
            broker.position_unreadable_after_cancel()
        elif outcome == 'no-order-id':
            broker.no_order_id()
        try:
            result = self.loop.run_until_complete(send(contract))
        finally:
            broker._id_refusals.clear()                 # a refusal that was not reached must not linger
            # a failure that was not reached (the request cancelled nothing) must not linger
            broker._dark_after_cancel, broker._dark_reads = False, 0
        self.calls += 1
        new = broker.sent[sent_before:]
        cancelled_now = {broker.record(order_id) for order_id in broker.cancels[cancels_before:]
                         if order_id in broker.trades}
        replaceable = {(s.con_id, s.order_type, s.action, s.aux_price, s.limit_price) for s in cancelled_now}

        for order in new:
            # 1. its own instrument; the order asked for, or a re-placement of what THIS request cancelled
            assert order.con_id == contract.conId, (
                f'request {self.calls} ({wanted[0]} {symbol}, {outcome}) sent '
                f'{order.order_type} {order.action} {order.quantity:g} {order.symbol}')
            asked_for = (order.order_type, order.action) == wanted
            restored = (order.con_id, order.order_type, order.action, order.aux_price,
                        order.limit_price) in replaceable
            assert asked_for or restored, (
                f'request {self.calls} ({wanted[0]} {symbol}, {outcome}) sent {order.order_type} '
                f'{order.action} {order.quantity:g} {order.symbol} that it neither asked for nor displaced')
            # 2. never for a flat instrument
            name = next(n for n, c in self.contracts.items() if c.conId == order.con_id)
            assert held_before[name] != 0, (
                f'request {self.calls} sent {order.order_type} {order.action} {order.quantity:g} '
                f'for {name}, which is flat')
        if outcome != 'accepted' and not result.is_success():
            assert all(order.con_id == contract.conId for order in new)

        # 6. a request that cancelled a working exit and then failed met a failure that could
        #    not be known before the cancel (owner decision 4): one that follows it by its nature
        #    (a position-crossing order whose reduction went out is not such a request: the
        #    order it cancelled FOR was sent, and what failed is its opening remainder)
        asked_for_was_sent = any((order.order_type, order.action) == wanted for order in new)
        if (not result.is_success() and not asked_for_was_sent
                and any(order_id in there_before for order_id in broker.cancels[cancels_before:])):
            assert any(words in str(result.error) for words in _FOLLOWS_A_CANCEL), (
                f'request {self.calls} ({wanted[0]} {symbol}, {outcome}) cancelled '
                f'{broker.cancels[cancels_before:]} and then failed with a refusal that could have been '
                f'known before it: {result.error!r}')

        # 5. every exit this request cancelled is named in its reply, or was put back by it for
        #    what was left of it - ALL of them: coordination cancels every working exit of the caller
        put_back = [] if result.is_success() else [
            order for order in new if broker.status(order.order_id) not in TERMINAL]
        for order_id in broker.cancels[cancels_before:]:
            if order_id not in there_before or broker.status(order_id) == 'Filled':
                continue                                  # not an exit that was working before, or it traded instead
            trade = broker.trades[order_id]
            gone = broker.record(order_id)
            left = float(trade.order.totalQuantity) - float(trade.orderStatus.filled or 0)
            terms = (gone.con_id, gone.order_type, gone.action, gone.aux_price, gone.limit_price, left)
            again = next((order for order in put_back
                          if (order.con_id, order.order_type, order.action, order.aux_price,
                              order.limit_price, order.quantity) == terms), None)
            if again is not None:
                put_back.remove(again)                    # one re-placement accounts for one cancelled exit
                continue
            assert names_order(result, order_id), (
                f'request {self.calls} ({wanted[0]} {symbol}, {outcome}) cancelled {gone.order_type} '
                f'{gone.action} {left:g} {gone.symbol} (order {order_id}), did not put it back, and '
                f'its reply does not name it: {result.warnings!r} {result.error!r}')
        return result

    # ------------------------------------------------------------------ rules
    @rule(symbol=_INSTRUMENTS, outcome=_OUTCOMES, share=_SHARES, stop=_STOPS)
    def protect(self, symbol, outcome, share, stop):
        held = self.broker.held(self.contracts[symbol])
        quantity = max(1.0, round(held * share)) if held > 0 else 10.0
        price = 0 if outcome == 'refused-before-the-broker' else stop      # a stop with no stop price

        async def send(contract):
            return await self.stack.api.place_standalone_order(contract, 'SELL', quantity, 'STP', aux_price=price)

        self._request(symbol, outcome, send, ('STP', 'SELL'))

    @precondition(lambda self: self.EXPRESSIVE)
    @rule(symbol=_INSTRUMENTS, outcome=_OUTCOMES, share=_SHARES)
    def approve(self, symbol, outcome, share):
        held = self.broker.held(self.contracts[symbol])
        quantity = max(1.0, round(held * share)) if held > 0 else 10.0
        if outcome == 'refused-before-the-broker':
            quantity = 0                                                    # structurally malformed

        async def send(contract):
            return await self.stack.api.place_expressive_order(
                contract, 'SELL', quantity, {'order_type': 'MARKET'}, algo_name='proposal')

        self._request(symbol, outcome, send, ('MKT', 'SELL'))

    @rule(symbol=_INSTRUMENTS, outcome=_OUTCOMES, share=_SHARES)
    def close(self, symbol, outcome, share):
        held = self.broker.held(self.contracts[symbol])
        quantity = max(1.0, round(held * share)) if held > 0 else 10.0
        if outcome == 'refused-before-the-broker':
            quantity = 0

        async def send(contract):
            return await self.stack.api.place_order_simple(
                contract, 'SELL', equity_amount=None, quantity=quantity, limit_price=None, market_order=True)

        self._request(symbol, outcome, send, ('MKT', 'SELL'))

    @precondition(lambda self: bool(self.broker.working()))
    @rule(data=st.data(), part=st.sampled_from([0.5, 1.0]))
    def the_exchange_fills_a_working_order(self, data, part):
        order = data.draw(st.sampled_from(sorted(self.broker.working(), key=lambda s: s.order_id)))
        held = abs(self.broker.held(self.contracts[order.symbol]))
        trade = self.broker.trades[order.order_id]
        left = float(trade.order.totalQuantity) - float(trade.orderStatus.filled or 0)
        quantity = min(left, held) * part                # an exchange cannot sell what is not there
        if quantity > 0:
            self.broker.fill(order.order_id, quantity)

    # ------------------------------------------------------------------ at all times
    @invariant()
    def no_record_of_cancelled_exits_is_left_for_a_later_request(self):
        """The root of BUG-05, checked where it starts rather than where it ends: once a
        request has returned, what it cancelled has been reported or restored BY IT. Anything
        still on record belongs to no request, and the next one to look will act on it."""
        left = list(self.stack.trader.executioner.__dict__.get('_displaced', []))
        assert left == [], (
            f'after request {self.calls} the record still holds '
            f'{[(c.symbol, o.orderType, o.action, float(o.totalQuantity)) for c, o, _remaining in left]}')

    @invariant()
    def working_exits_never_exceed_the_position(self):
        for name, contract in self.contracts.items():
            held = self.broker.held(contract)
            reducing = sum(float(self.broker.trades[s.order_id].order.totalQuantity)
                           - float(self.broker.trades[s.order_id].orderStatus.filled or 0)
                           for s in self.broker.working(contract) if s.action == 'SELL')
            assert reducing <= held + 1e-9, (
                f'{reducing:g} {name} shares can be sold by working orders, {held:g} are held')


class TheTwoPathsThatReadTheRecord(DisplacedRecordMachine):
    EXPRESSIVE = False


# The default profile: both machines together run in about 15 s (measured; the budget is 60 s).
# derandomize: the same sequences on every run, so a failure here is a change in the code and
# never the draw. The machine with the expressive path keeps the examples it was given as a
# strict xfail (BUG-05; over 40 random seeds it failed within 32 on the tree before the repair).
_SUPPRESS = [HealthCheck.too_slow, HealthCheck.filter_too_much]
TestProtectAndClose = TheTwoPathsThatReadTheRecord.TestCase
TestProtectAndClose.settings = settings(max_examples=60, stateful_step_count=12, deadline=None,
                                        derandomize=True, suppress_health_check=_SUPPRESS)

TestProtectApproveAndClose = DisplacedRecordMachine.TestCase
TestProtectApproveAndClose.settings = settings(max_examples=150, stateful_step_count=12, deadline=None,
                                               derandomize=True, suppress_health_check=_SUPPRESS)
