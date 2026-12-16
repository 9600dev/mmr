"""What `to-market` puts at the broker, and what every other exit still does beside it: the differential check of the BUG-32 repair, kept.

The repair (2026-12-14, owner decision 39): ``MMR.to_market`` no longer
converts an order that had ALREADY ENDED when the command first read the book
- Cancelled, ApiCancelled, Inactive or Filled. Before it, the server's cancel
of such an order answered success, the wait for the cancel saw the ended
status at once, and what the order had left unfilled went out at market: a
SELL 50 cancelled an hour ago came back as a live market SELL 50, and - the
replacement being its owner's order - took that owner's working stop off the
book on the way. The decision: refuse it, "also when the re-issue would reduce
a position" - there is no order left to convert, and `mmr close` is the
command that exits now.

That removes an order that used to go out, and where the dead order was on
the reducing side the order removed is an EXIT. So one set of scenarios was
run through the real stack on the tree before the repair (9081610) and on the
tree with it, and what the recording broker was sent was compared. This file
is that set, with the orders written down, so that the comparison can be
repeated and goes on running.

The stack: the real ``MMR`` methods (``to_market``, ``cancel``, ``sell``,
``buy``, ``sell_option``, ``close_position``); under them the real RPC
handlers, every reply and every order request crossing the real wire
encoding; the real book (``BookSubject``, fed the order events the lifecycle
tracker is fed); the real Trader, its gates, splitter, reduction
coordination, chokepoint and durable intent journal; and
``tests/staged_broker.py`` as the far side of the IB adapter.

Every row of ``sent`` is one order as it crossed the IB adapter:

    (conId, side, quantity, type, limit, stop, parent order, transmit, time in force, owner)

``cancels`` are the order ids for which a cancel REQUEST crossed the adapter,
in order - a request for an order that had already ended included (the broker
answers it with the finished order, which is what the server then reports as
a success). ``working`` is what is left at the exchange when the scenario
ends. ``told`` is what each SDK call answered its caller: for `to-market`,
CONVERTED, ENDED (nothing was sent: the order had already ended),
NOT_CANCELLED (nothing was sent: the replacement could not have been
authorised) or FAILED (any other failure); for every other call PLACED,
PARTIAL or REFUSED.

THE RESULT OF THE COMPARISON. 39 scenarios, 41 SDK calls. On the tree with the
repair 72 orders reach the broker and 39 cancel requests; on the tree before
it, 85 and 56.

  * In the 23 scenarios that name no order that had ended - every conversion
    of an order that is still working (T01 to T14) and every other exit made
    while a dead order of the instrument sits in the book (X01 to X09) -
    everything observed is identical on both trees: what each call was told
    and the words of every failure; every order in every field (the fields
    above, and the account, the outside-regular-hours attribute, the OCA
    group, the good-till date and the trailing percentage); the cancel
    requests and their order; the book that is left working; and every order
    request as the server decoded it. That holds for a resting reducing order
    converted at market, a cover, a part-filled order, a conversion beside the
    position's own stop, a bracket entry with its stop leg, a strategy's
    order, an option, the position's own stop, an order that fills or is ended
    by the venue while the command runs and one whose cancel was still
    pending - and for a plain close, a partial close, a cover, a close beside
    its stop, the reduction half of a flip, a strategy's close, an option
    close and a new protective stop.
  * In the 16 scenarios marked ``before`` (E01 to E15, and X10) the tree with
    the repair sends LESS and nothing else: its orders are the first orders of
    the base tree's record, row for row, and its cancel requests are among the
    base tree's, in order. What the base tree did beyond them: the re-issued
    market order (12 scenarios, 13 orders: a dead bracket came back with a new
    stop leg) and 17 cancel requests - one for the dead order itself (14
    scenarios), the cancel of the working stop the re-issue displaced (E02,
    E11), and in X10 the cancel of the re-issue, displaced in its turn by the
    close that followed (there the stop is cancelled on both trees: by the
    re-issue before the repair, by the close with it).
      - In nine the order that no longer goes out reduced a position that was
        still held (E01 to E06, E11, E13, X10). That is the difference the
        owner's answer accepts: "Refuse both: also when the re-issue would
        reduce a position".
      - In three it opened exposure (E07, E12, and E14, where the position the
        dead SELL would have reduced had been closed since: it came back as a
        new short).
      - In four no order went out on either tree: E10 and E15 lose only the
        cancel request for the order that had ended (E15's re-issue was
        deferred behind a strategy's stop), E08 and E09 only change what the
        caller is told.

Nothing reaches the broker on the tree with the repair that did not reach it
before, no working order is cancelled that was left working before, and after
every refusal the position's own stop is still working (E02, E11, E15).

THE EXITS IN THE STATE THE REPAIR IS ABOUT (X). A dead order in the book holds
nothing else back: beside it a close, a partial close, a cover, a close that
displaces the position's stop, the reduction half of a flip, a strategy's
close, an option close and a new protective stop go out as they did; a
WORKING order of the same instrument is still converted (X09); and after
`to-market` of the dead order has been refused, `mmr close` - the command the
refusal names - exits the position (X10).

To repeat it for a later change to these paths: run this file before and
after. Every scenario without ``before`` passes on 9081610 as it does here;
the sixteen with it fail there - fourteen on what reached the broker, E08 and
E09 on ``told`` alone.
"""
import datetime as dt

import pytest

from gate_harness import GateClock
from non_stock_harness import definition, run, sdk_over
from staged_broker import ACCOUNT, audit, audit_call, other, staged_stack
from trader.messaging.clientserver import pack, unpack
from trader.trading.book import BookSubject

CONVERTED, ENDED, NOT_CANCELLED, FAILED = 'converted', 'ended', 'not cancelled', 'failed'
PLACED, PARTIAL, REFUSED = 'placed', 'partial', 'refused'

SCENARIOS = {}

CALL = ('AUDIT', '2027-01-15', 12.0, 'C')          # audit_call() as `mmr options buy|sell` names it


# order rows ----------------------------------------------------------------------------------
def mkt(contract, side, quantity, owner='global', parent=0, transmit=True):
    return (contract.conId, side, float(quantity), 'MKT', None, None, parent, transmit, 'DAY', owner)


def lmt(contract, side, quantity, price, owner='global', parent=0, transmit=True):
    return (contract.conId, side, float(quantity), 'LMT', price, None, parent, transmit, 'DAY', owner)


def stp(contract, side, quantity, trigger, owner='', parent=0, transmit=True):
    return (contract.conId, side, float(quantity), 'STP', None, trigger, parent, transmit, 'GTC', owner)


# the stack -----------------------------------------------------------------------------------
class _TraderService:
    """trader_service as the SDK reaches it: the real RPC handlers over the real Trader.

    Every reply is decoded from the bytes the server would send, so the SDK holds copies -
    what it read at its first look stays what it read - and every order request from the
    bytes the client would. ``before_cancel`` is run once, between the SDK's first look at
    the book and the arrival of its cancel: the broker moving in the middle of the command."""

    def __init__(self, stack):
        self.stack = stack
        self.requests: list = []          # every order request, as the server decoded it
        self.before_cancel = None

    # what the SDK needs to find an instrument (none of it is the code under test) ----------
    def resolve_symbol(self, *args, **kwargs):
        return []

    def resolve_contract(self, contract):
        call = audit_call()
        return [definition(conId=call.conId, symbol=call.symbol, secType='OPT', exchange='SMART',
                           currency='USD', multiplier='100')]

    def list_strategy_holdings(self, conid=None):
        return []                         # `close` asks whether a strategy owns the position: none does

    def get_status(self):
        # The one field `to-market` reads: the service's effective approval policy.
        return {'ib_upstream_connected': True,
                'require_proposal_approval': bool(self.stack.trader.require_proposal_approval)}

    # the real handlers ---------------------------------------------------------------------
    def get_trades(self):
        return unpack(pack(self.stack.api.get_trades()))

    def get_positions(self):
        return unpack(pack(self.stack.api.get_positions()))

    def get_opening_quote(self, contract):
        # Asked before the cancel of an order whose market replacement would open.
        return unpack(pack(run(self.stack.api.get_opening_quote(unpack(pack(contract))))))

    def cancel_order(self, order_id):
        if self.before_cancel is not None:
            happens, self.before_cancel = self.before_cancel, None
            happens()
        return unpack(pack(self.stack.api.cancel_order(order_id)))

    def _order(self, method, args, kwargs):
        decoded = unpack(pack({'method': method, 'args': list(args), 'kwargs': kwargs}))
        self.requests.append(decoded)
        handler = getattr(self.stack.api, method)
        return unpack(pack(run(handler(*decoded['args'], **decoded['kwargs']))))

    def place_order_simple(self, *args, **kwargs):
        return self._order('place_order_simple', args, kwargs)

    def place_expressive_order(self, *args, **kwargs):
        return self._order('place_expressive_order', args, kwargs)


def _answer(reply) -> str:
    """What a `to-market` call told its caller."""
    if reply.is_success():
        return CONVERTED
    words = str(reply.error or '')
    if reply.not_submitted and 'has already ended' in words:
        return ENDED
    if reply.not_submitted and 'NOT cancelled' in words:
        return NOT_CANCELLED
    return FAILED


def _placed(reply) -> str:
    """What `sell` / `buy` / `close` (or a strategy's close) told its caller."""
    if reply.is_success():
        return PLACED
    return PARTIAL if 'PARTIAL' in str(reply.error or '') else REFUSED


class Desk:
    """One real stack, the SDK over it, a sequence of calls, and what the broker saw."""

    def __init__(self, tmp_path, **stack_kwargs):
        self.stack = staged_stack(tmp_path, **stack_kwargs)
        self.broker, self.trader = self.stack.broker, self.stack.trader
        # The book `to-market` reads and the server's cancel looks an order up in. In
        # production it hears ib_async's order events; the lifecycle tracker hears the same
        # ones, and the staged broker reports every one of them to the tracker.
        self.book = self.trader.book = BookSubject()
        tracker, heard = self.trader.order_tracker, self.trader.order_tracker.on_trade

        def on_trade(trade):
            self.book.add_update_trade(trade)
            return heard(trade)

        tracker.on_trade = on_trade
        self.service = _TraderService(self.stack)
        self.sdk = sdk_over(self.service)
        self.sdk._contract_map = {'AUDIT': audit(), 'OTHER': other()}
        self.sdk._contract_by_conid = {contract.conId: contract for contract in (audit(), other(), audit_call())}
        self.replies: list = []
        self.told: list = []

    # set-up: orders that are at the broker before the command -------------------------------
    def rest(self, contract, side, quantity, limit, owner=None, bracket_stop=None) -> int:
        """A resting limit order, placed through the real stack. Returns its broker order id.
        ``owner``: a strategy's name (the expressive path, as its executor places it); the
        operator's own order otherwise (`mmr sell` / `mmr buy` / `mmr options sell`).
        ``bracket_stop``: the entry of a bracket with a stop leg at that price."""
        before = len(self.broker.sent)
        if owner is not None or bracket_stop is not None:
            spec = {'order_type': 'LIMIT', 'limit_price': limit}
            if bracket_stop is not None:
                spec.update(exit_type='STOP_LOSS', stop_loss_price=bracket_stop)
            reply = self.service.place_expressive_order(contract, side, quantity, spec, algo_name=owner or 'global')
        elif contract.conId == audit_call().conId:
            assert side == 'SELL'
            reply = self.sdk.sell_option(*CALL, quantity, limit_price=limit)
        else:
            symbol = {audit().conId: 'AUDIT', other().conId: 'OTHER'}[contract.conId]
            door = self.sdk.sell if side == 'SELL' else self.sdk.buy
            reply = door(symbol, quantity=quantity, limit_price=limit)
        assert reply.is_success(), reply.error
        order_id = self.broker.sent[before].order_id
        assert self.broker.status(order_id) == 'Submitted'
        return order_id

    def stop(self, contract, side, quantity, trigger, owner='') -> int:
        """The position's own working stop (`mmr protect`, or a strategy's disaster stop)."""
        result = run(self.stack.api.place_standalone_order(contract, side, quantity, 'STP', aux_price=trigger,
                                                           order_ref=owner))
        assert result.is_success(), result.error
        return result.obj.order.orderId

    def cancel(self, order_id):
        """`mmr cancel N`, confirmed by the broker."""
        reply = self.sdk.cancel(order_id)
        assert reply.is_success(), reply.error
        assert self.broker.status(order_id) in ('Cancelled', 'ApiCancelled')

    def ends(self, order_id, status):
        """The broker ends the order by itself: the venue cancels it, or rejects it."""
        self.broker.report(status)(self.broker.trades[order_id])

    def approval_required(self):
        self.trader.require_proposal_approval = True

    # the calls ------------------------------------------------------------------------------
    def to_market(self, order_id):
        reply = self.sdk.to_market(order_id)
        self.replies.append(reply)
        self.told.append(_answer(reply))
        return reply

    def tell(self, call):
        reply = call()
        self.replies.append(reply)
        self.told.append(_placed(reply))
        return reply

    # what the broker saw ---------------------------------------------------------------------
    def sent(self):
        return [(s.con_id, s.action, s.quantity, s.order_type, s.limit_price, s.aux_price, s.parent_id,
                 s.transmit, s.tif, s.owner) for s in self.broker.sent]

    def working(self):
        return sorted(((s.con_id, s.action, s.quantity, s.order_type) for s in self.broker.working()), key=str)


def scenario(name, *, sent, told, cancels=(), working=(), before=None, **stack_kwargs):
    """Register a scenario with the orders and cancel requests it puts at the broker, the book
    it leaves working and what each SDK call answers. ``before``: what the tree before the
    repair did instead, as ``dict(sent=..., cancels=..., working=..., told=...)`` (a key left
    out is the same on both trees)."""
    def register(function):
        assert name not in SCENARIOS, name
        SCENARIOS[name] = dict(function=function, stack=stack_kwargs, sent=list(sent), cancels=list(cancels),
                               working=sorted(working, key=str), told=list(told), before=before)
        return function
    return register


def _dead_sell(desk, quantity=100, limit=10.5) -> int:
    """A SELL limit of the operator's that rested and was cancelled: it is still in the book."""
    order_id = desk.rest(audit(), 'SELL', quantity, limit)
    desk.cancel(order_id)
    return order_id


# ---------------------------------------------------------------------------
# T. `to-market` of an order that is still working: converted, as it always was
# ---------------------------------------------------------------------------

@scenario('T01 a resting SELL limit on a long is cancelled and replaced at market', held=100,
          told=[CONVERTED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.to_market(desk.rest(audit(), 'SELL', 100, 10.5))


@scenario('T02 a resting BUY limit on a short: the cover goes to market', other_held=-40,
          told=[CONVERTED], cancels=[1],
          sent=[lmt(other(), 'BUY', 40, 19.5), mkt(other(), 'BUY', 40)],
          working=[(200, 'BUY', 40.0, 'MKT')])
def _(desk):
    desk.to_market(desk.rest(other(), 'BUY', 40, 19.5))


@scenario('T03 a part-filled SELL limit: only what is left goes to market', held=100,
          told=[CONVERTED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 70)],
          working=[(100, 'SELL', 70.0, 'MKT')])
def _(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5)
    desk.broker.fill(order_id, 30)
    desk.to_market(order_id)


@scenario('T04 a conversion that fits beside the position\'s own stop leaves the stop working', held=100,
          told=[CONVERTED], cancels=[2],
          sent=[stp(audit(), 'SELL', 60, 8.25), lmt(audit(), 'SELL', 40, 10.5), mkt(audit(), 'SELL', 40)],
          working=[(100, 'SELL', 40.0, 'MKT'), (100, 'SELL', 60.0, 'STP')])
def _(desk):
    desk.stop(audit(), 'SELL', 60, 8.25)
    desk.to_market(desk.rest(audit(), 'SELL', 40, 10.5))


@scenario('T05 a resting BUY limit that opens, no approval policy: converted', gate=True,
          told=[CONVERTED], cancels=[1],
          sent=[lmt(audit(), 'BUY', 10, 9.5), mkt(audit(), 'BUY', 10)],
          working=[(100, 'BUY', 10.0, 'MKT')])
def _(desk):
    desk.to_market(desk.rest(audit(), 'BUY', 10, 9.5))


@scenario('T06 a resting BUY limit that opens, opens need an approved proposal: left working', gate=True,
          told=[NOT_CANCELLED],
          sent=[lmt(audit(), 'BUY', 10, 9.5)],
          working=[(100, 'BUY', 10.0, 'LMT')])
def _(desk):
    order_id = desk.rest(audit(), 'BUY', 10, 9.5)
    desk.approval_required()
    desk.to_market(order_id)


@scenario('T07 a resting SELL limit on a long while opens need an approved proposal: converted', held=100,
          told=[CONVERTED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5)
    desk.approval_required()
    desk.to_market(order_id)


@scenario('T08 the limit fills before its cancel arrives: nothing is placed', held=100,
          told=[FAILED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5)])
def _(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5)
    desk.broker.fills_before_its_cancel(order_id)
    desk.to_market(order_id)


@scenario('T09 a resting bracket entry goes to market with its own stop leg', gate=True,
          told=[CONVERTED], cancels=[1],
          sent=[lmt(audit(), 'BUY', 37, 10.0, transmit=False),
                stp(audit(), 'SELL', 37, 8.25, owner='global', parent=1),
                mkt(audit(), 'BUY', 37, transmit=False),
                stp(audit(), 'SELL', 37, 8.25, owner='global', parent=3)],
          working=[(100, 'BUY', 37.0, 'MKT'), (100, 'SELL', 37.0, 'STP')])
def _(desk):
    desk.to_market(desk.rest(audit(), 'BUY', 37, 10.0, bracket_stop=8.25))


@scenario('T10 a strategy\'s resting SELL limit: the replacement is the strategy\'s', held=100,
          told=[CONVERTED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5, owner='orb_audit'), mkt(audit(), 'SELL', 100, owner='orb_audit')],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.to_market(desk.rest(audit(), 'SELL', 100, 10.5, owner='orb_audit'))


@scenario('T11 the venue ends the order between the first look and the cancel: replaced for what it left',
          held=100, told=[CONVERTED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5)
    desk.service.before_cancel = lambda: desk.ends(order_id, 'Cancelled')
    desk.to_market(order_id)


@scenario('T12 a resting SELL limit on a long call', told=[CONVERTED], cancels=[1],
          sent=[lmt(audit_call(), 'SELL', 3, 2.5), mkt(audit_call(), 'SELL', 3)],
          working=[(300, 'SELL', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.to_market(desk.rest(audit_call(), 'SELL', 3, 2.5))


@scenario('T13 the position\'s own working stop is converted: the exit goes out now', held=100,
          told=[CONVERTED], cancels=[1],
          sent=[stp(audit(), 'SELL', 100, 8.25), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.to_market(desk.stop(audit(), 'SELL', 100, 8.25))


@scenario('T14 an order whose cancel is still pending has not ended: converted once the broker confirms',
          held=100, told=[CONVERTED], cancels=[1, 1],
          sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5)
    asked = []
    desk.broker.pending_cancels(lambda trade: asked.append(trade) or len(asked) > 1)
    assert desk.sdk.cancel(order_id).is_success()                 # `mmr cancel N`: requested ...
    assert desk.broker.status(order_id) == 'PendingCancel'        # ... and not confirmed yet
    desk.to_market(order_id)


# ---------------------------------------------------------------------------
# E. `to-market` of an order that had already ended: nothing is cancelled, nothing is placed
# ---------------------------------------------------------------------------

@scenario('E01 a SELL limit the operator cancelled, the long still held', held=100,
          told=[ENDED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5)],
          before=dict(told=[CONVERTED], cancels=[1, 1],
                      sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
                      working=[(100, 'SELL', 100.0, 'MKT')]))
def _(desk):
    desk.to_market(_dead_sell(desk))


@scenario('E02 the same beside the position\'s own stop: the stop stays working', held=100,
          told=[ENDED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5), stp(audit(), 'SELL', 100, 8.25)],
          working=[(100, 'SELL', 100.0, 'STP')],
          before=dict(told=[CONVERTED], cancels=[1, 1, 2],
                      sent=[lmt(audit(), 'SELL', 100, 10.5), stp(audit(), 'SELL', 100, 8.25),
                            mkt(audit(), 'SELL', 100)],
                      working=[(100, 'SELL', 100.0, 'MKT')]))
def _(desk):
    order_id = _dead_sell(desk)
    desk.stop(audit(), 'SELL', 100, 8.25)
    desk.to_market(order_id)


@scenario('E03 a BUY limit the operator cancelled, the short still held', other_held=-40,
          told=[ENDED], cancels=[1],
          sent=[lmt(other(), 'BUY', 40, 19.5)],
          before=dict(told=[CONVERTED], cancels=[1, 1],
                      sent=[lmt(other(), 'BUY', 40, 19.5), mkt(other(), 'BUY', 40)],
                      working=[(200, 'BUY', 40.0, 'MKT')]))
def _(desk):
    order_id = desk.rest(other(), 'BUY', 40, 19.5)
    desk.cancel(order_id)
    desk.to_market(order_id)


@scenario('E04 a SELL limit the venue rejected after it had rested (Inactive)', held=100,
          told=[ENDED],
          sent=[lmt(audit(), 'SELL', 100, 10.5)],
          before=dict(told=[CONVERTED], cancels=[1],
                      sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
                      working=[(100, 'SELL', 100.0, 'MKT')]))
def _(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5)
    desk.ends(order_id, 'Inactive')
    desk.to_market(order_id)


@scenario('E05 a SELL limit whose cancel the broker confirmed as ApiCancelled', held=100,
          told=[ENDED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5)],
          before=dict(told=[CONVERTED], cancels=[1, 1],
                      sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
                      working=[(100, 'SELL', 100.0, 'MKT')]))
def _(desk):
    desk.broker.confirms_cancels_as('ApiCancelled')
    desk.to_market(_dead_sell(desk))


@scenario('E06 a SELL limit that filled 30 of 100 and was then cancelled', held=100,
          told=[ENDED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5)],
          before=dict(told=[CONVERTED], cancels=[1, 1],
                      sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 70)],
                      working=[(100, 'SELL', 70.0, 'MKT')]))
def _(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5)
    desk.broker.fill(order_id, 30)
    desk.cancel(order_id)
    desk.to_market(order_id)


@scenario('E07 a cancelled BUY limit that would open, no approval policy', gate=True,
          told=[ENDED], cancels=[1],
          sent=[lmt(audit(), 'BUY', 10, 9.5)],
          before=dict(told=[CONVERTED], cancels=[1, 1],
                      sent=[lmt(audit(), 'BUY', 10, 9.5), mkt(audit(), 'BUY', 10)],
                      working=[(100, 'BUY', 10.0, 'MKT')]))
def _(desk):
    order_id = desk.rest(audit(), 'BUY', 10, 9.5)
    desk.cancel(order_id)
    desk.to_market(order_id)


@scenario('E08 a cancelled BUY limit that would open, opens need an approved proposal', gate=True,
          told=[ENDED], cancels=[1],
          sent=[lmt(audit(), 'BUY', 10, 9.5)],
          before=dict(told=[NOT_CANCELLED]))
def _(desk):
    order_id = desk.rest(audit(), 'BUY', 10, 9.5)
    desk.cancel(order_id)
    desk.approval_required()
    desk.to_market(order_id)


@scenario('E09 a SELL limit that filled, its fill reported', held=100,
          told=[ENDED],
          sent=[lmt(audit(), 'SELL', 100, 10.5)],
          before=dict(told=[FAILED]))
def _(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5)
    desk.broker.fill(order_id)
    desk.to_market(order_id)


@scenario('E10 a SELL limit that reads Filled before its quantities are reported', held=100,
          told=[ENDED],
          sent=[lmt(audit(), 'SELL', 100, 10.5)],
          before=dict(told=[FAILED], cancels=[1]))
def _(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5)
    desk.broker.fill(order_id)
    status = desk.broker.trades[order_id].orderStatus
    status.filled = status.remaining = None            # ib_async 3 leaves both unset until IB sends them
    desk.to_market(order_id)


@scenario('E11 a strategy\'s cancelled SELL limit beside the strategy\'s own stop: the stop stays', held=100,
          told=[ENDED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5, owner='orb_audit'),
                stp(audit(), 'SELL', 100, 8.25, owner='orb_audit')],
          working=[(100, 'SELL', 100.0, 'STP')],
          before=dict(told=[CONVERTED], cancels=[1, 1, 2],
                      sent=[lmt(audit(), 'SELL', 100, 10.5, owner='orb_audit'),
                            stp(audit(), 'SELL', 100, 8.25, owner='orb_audit'),
                            mkt(audit(), 'SELL', 100, owner='orb_audit')],
                      working=[(100, 'SELL', 100.0, 'MKT')]))
def _(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5, owner='orb_audit')
    desk.cancel(order_id)
    desk.stop(audit(), 'SELL', 100, 8.25, owner='orb_audit')
    desk.to_market(order_id)


@scenario('E12 a cancelled bracket entry: it came back at market with a new stop leg', gate=True,
          told=[ENDED], cancels=[1],
          sent=[lmt(audit(), 'BUY', 37, 10.0, transmit=False),
                stp(audit(), 'SELL', 37, 8.25, owner='global', parent=1)],
          before=dict(told=[CONVERTED], cancels=[1, 1],
                      sent=[lmt(audit(), 'BUY', 37, 10.0, transmit=False),
                            stp(audit(), 'SELL', 37, 8.25, owner='global', parent=1),
                            mkt(audit(), 'BUY', 37, transmit=False),
                            stp(audit(), 'SELL', 37, 8.25, owner='global', parent=3)],
                      working=[(100, 'BUY', 37.0, 'MKT'), (100, 'SELL', 37.0, 'STP')]))
def _(desk):
    order_id = desk.rest(audit(), 'BUY', 37, 10.0, bracket_stop=8.25)
    desk.cancel(order_id)
    desk.to_market(order_id)


@scenario('E13 a cancelled SELL limit on a long call', told=[ENDED], cancels=[1],
          sent=[lmt(audit_call(), 'SELL', 3, 2.5)],
          before=dict(told=[CONVERTED], cancels=[1, 1],
                      sent=[lmt(audit_call(), 'SELL', 3, 2.5), mkt(audit_call(), 'SELL', 3)],
                      working=[(300, 'SELL', 3.0, 'MKT')]))
def _(desk):
    desk.broker.hold(audit_call(), 3)
    order_id = desk.rest(audit_call(), 'SELL', 3, 2.5)
    desk.cancel(order_id)
    desk.to_market(order_id)


@scenario('E14 the position the dead SELL would have reduced is gone: it came back as a new short', held=100,
          gate=True, told=[PLACED, ENDED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
          before=dict(told=[PLACED, CONVERTED], cancels=[1, 1],
                      sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100),
                            mkt(audit(), 'SELL', 100)],
                      working=[(100, 'SELL', 100.0, 'MKT')]))
def _(desk):
    order_id = _dead_sell(desk)
    desk.tell(lambda: desk.sdk.close_position('AUDIT', con_id=100, _pos_size=100.0))
    desk.broker.fill(desk.broker.sent[-1].order_id)                 # the close fills: flat
    desk.to_market(order_id)


@scenario('E15 the operator\'s cancelled SELL limit beside a strategy\'s stop: the stop stays', held=100,
          told=[ENDED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5), stp(audit(), 'SELL', 100, 8.25, owner='orb_audit')],
          working=[(100, 'SELL', 100.0, 'STP')],
          before=dict(told=[FAILED], cancels=[1, 1]))
def _(desk):
    order_id = _dead_sell(desk)
    desk.stop(audit(), 'SELL', 100, 8.25, owner='orb_audit')
    desk.to_market(order_id)


# ---------------------------------------------------------------------------
# X. Every other exit, made while a dead order of the instrument sits in the book
# ---------------------------------------------------------------------------

@scenario('X01 close: the whole long, beside a dead SELL limit', held=100, told=[PLACED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    _dead_sell(desk)
    desk.tell(lambda: desk.sdk.close_position('AUDIT', con_id=100, _pos_size=100.0))


@scenario('X02 sell: part of the long at a limit, beside a dead SELL limit', held=100, told=[PLACED],
          cancels=[1], sent=[lmt(audit(), 'SELL', 100, 10.5), lmt(audit(), 'SELL', 40, 9.5)],
          working=[(100, 'SELL', 40.0, 'LMT')])
def _(desk):
    _dead_sell(desk)
    desk.tell(lambda: desk.sdk.sell('AUDIT', quantity=40, limit_price=9.5))


@scenario('X03 buy: a cover of a short at market, beside a dead BUY limit', other_held=-40, told=[PLACED],
          cancels=[1], sent=[lmt(other(), 'BUY', 40, 19.5), mkt(other(), 'BUY', 40)],
          working=[(200, 'BUY', 40.0, 'MKT')])
def _(desk):
    desk.cancel(desk.rest(other(), 'BUY', 40, 19.5))
    desk.tell(lambda: desk.sdk.buy('OTHER', quantity=40, market=True))


@scenario('X04 close: beside the position\'s own stop and a dead SELL limit - the stop is displaced', held=100,
          told=[PLACED], cancels=[1, 2],
          sent=[lmt(audit(), 'SELL', 100, 10.5), stp(audit(), 'SELL', 100, 8.25), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    _dead_sell(desk)
    desk.stop(audit(), 'SELL', 100, 8.25)
    desk.tell(lambda: desk.sdk.close_position('AUDIT', con_id=100, _pos_size=100.0))


@scenario('X05 sell: the reduction half of a flip, opens need an approved proposal, beside a dead SELL limit',
          held=100, told=[PARTIAL], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    _dead_sell(desk)
    desk.approval_required()
    desk.tell(lambda: desk.sdk.sell('AUDIT', quantity=150, market=True))


@scenario('X06 a strategy\'s close under its own intent, beside the strategy\'s dead SELL limit', held=100,
          told=[PLACED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5, owner='orb_audit'), mkt(audit(), 'SELL', 100, owner='orb_audit')],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.cancel(desk.rest(audit(), 'SELL', 100, 10.5, owner='orb_audit'))
    desk.tell(lambda: desk.service.place_expressive_order(
        audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_audit',
        client_intent_id='close:orb_audit:100:1'))


@scenario('X07 close: a long call by its conId, beside a dead SELL limit on it', told=[PLACED], cancels=[1],
          sent=[lmt(audit_call(), 'SELL', 3, 2.5), mkt(audit_call(), 'SELL', 3)],
          working=[(300, 'SELL', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.cancel(desk.rest(audit_call(), 'SELL', 3, 2.5))
    desk.tell(lambda: desk.sdk.close_position('AUDIT  270115C00012000', con_id=300, _pos_size=3.0))


@scenario('X08 a new protective stop is placed beside a dead SELL limit', held=100, told=[PLACED], cancels=[1],
          sent=[lmt(audit(), 'SELL', 100, 10.5), stp(audit(), 'SELL', 100, 8.25)],
          working=[(100, 'SELL', 100.0, 'STP')])
def _(desk):
    _dead_sell(desk)
    desk.tell(lambda: run(desk.stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25)))


@scenario('X09 a WORKING SELL limit is converted while a dead one of the instrument is in the book', held=100,
          told=[CONVERTED], cancels=[1, 2],
          sent=[lmt(audit(), 'SELL', 60, 10.5), lmt(audit(), 'SELL', 100, 10.4), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    _dead_sell(desk, quantity=60)
    desk.to_market(desk.rest(audit(), 'SELL', 100, 10.4))


@scenario('X10 after the refusal, the command it names exits the position: `close`', held=100,
          told=[ENDED, PLACED], cancels=[1, 2],
          sent=[lmt(audit(), 'SELL', 100, 10.5), stp(audit(), 'SELL', 100, 8.25), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')],
          before=dict(told=[CONVERTED, PLACED], cancels=[1, 1, 2, 3],
                      sent=[lmt(audit(), 'SELL', 100, 10.5), stp(audit(), 'SELL', 100, 8.25),
                            mkt(audit(), 'SELL', 100), mkt(audit(), 'SELL', 100)]))
def _(desk):
    order_id = _dead_sell(desk)
    desk.stop(audit(), 'SELL', 100, 8.25)
    desk.to_market(order_id)
    desk.tell(lambda: desk.sdk.close_position('AUDIT', con_id=100, _pos_size=100.0))


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------

def observe(name, tmp_path):
    """Run one scenario on a stack of its own. Returns the desk's record: what each call was
    told, the orders sent, the cancel requests, what is left working, every other field of
    every order, and the order requests as the server decoded them."""
    row = SCENARIOS[name]
    desk = Desk(tmp_path, **row['stack'])
    try:
        row['function'](desk)
        return dict(
            told=list(desk.told), sent=desk.sent(), cancels=list(desk.broker.cancels), working=desk.working(),
            errors=[str(getattr(reply, 'error', reply)) for reply in desk.replies],
            other_fields=[(s.account, s.outside_rth, s.oca_group, s.good_till_date, s.trailing_percent)
                          for s in desk.broker.sent],
            requests=[_request(request) for request in desk.service.requests])
    finally:
        desk.stack.close()


def _request(request) -> dict:
    """An order request as the server decoded it, with the SDK's random intent id of a direct
    order (``direct:<uuid>``) reduced to its kind so two runs can be compared."""
    kwargs = dict(request['kwargs'])
    intent = kwargs.get('client_intent_id')
    if isinstance(intent, str) and intent.startswith('direct:'):
        kwargs['client_intent_id'] = 'direct:*'
    return dict(method=request['method'], args=[repr(arg) for arg in request['args']],
                kwargs={name: repr(value) for name, value in sorted(kwargs.items())})


@pytest.mark.parametrize('name', list(SCENARIOS))
def test_what_reaches_the_broker_and_what_the_caller_is_told(name, tmp_path, monkeypatch):
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)     # one trading day, whatever the wall clock
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    row = SCENARIOS[name]

    seen = observe(name, tmp_path)

    assert seen['sent'] == row['sent'], seen['errors']
    assert seen['cancels'] == row['cancels']
    assert seen['working'] == row['working']
    assert seen['told'] == row['told'], seen['errors']
    assert {fields[0] for fields in seen['other_fields']} <= {ACCOUNT}


def _is_subsequence(short, long) -> bool:
    rest = iter(long)
    return all(any(item == other_item for other_item in rest) for item in short)


@pytest.mark.parametrize('name', [name for name, row in SCENARIOS.items() if row['before'] is not None])
def test_where_the_trees_differ_the_repair_sends_less_and_nothing_else(name):
    """What is written down for the two trees, held to the claim of the module docstring:
    the tree with the repair never puts at the broker what the tree before it did not. Its
    orders are the first orders of the earlier record, row for row; its cancel requests are
    among the earlier ones, in order; and the only answer that changed is that of the
    `to-market` call, which now says the order had ended."""
    row = SCENARIOS[name]
    before = {key: row[key] for key in ('sent', 'cancels', 'working', 'told')} | row['before']

    assert before['sent'][:len(row['sent'])] == row['sent']
    assert _is_subsequence(row['cancels'], before['cancels'])
    assert len(before['sent']) >= len(row['sent']) and len(before['cancels']) >= len(row['cancels'])
    assert (before['sent'], before['cancels'], before['told']) != (row['sent'], row['cancels'], row['told'])
    changed = [(was, now) for was, now in zip(before['told'], row['told'], strict=True) if was != now]
    assert changed and all(now == ENDED and was in (CONVERTED, NOT_CANCELLED, FAILED) for was, now in changed)


@pytest.mark.parametrize('name', ['E02', 'E11', 'E15'])
def test_after_the_refusal_the_positions_own_stop_is_still_working(name, tmp_path, monkeypatch):
    """The re-issue of a dead reducing order took the working stop of the order's owner off
    the book (E02, E11), or sent a cancel request and was then deferred behind another
    owner's stop (E15). The refused command touches nothing: the stop is at the exchange,
    for the whole position, with the status the broker gave it."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    name = next(full for full in SCENARIOS if full.startswith(name))
    row = SCENARIOS[name]
    desk = Desk(tmp_path, **row['stack'])
    try:
        row['function'](desk)
        (stop,) = [sent for sent in desk.broker.sent if sent.order_type == 'STP']
        assert desk.broker.status(stop.order_id) == 'Submitted'
        assert stop.order_id not in desk.broker.cancels
        assert desk.broker.working_reduction(audit()) == desk.broker.held(audit()) == 100
        assert desk.told == [ENDED] and desk.replies[0].not_submitted is True
    finally:
        desk.stack.close()


def test_the_command_the_refusal_names_exits_the_position(tmp_path, monkeypatch):
    """R7 for this repair, in the very state it newly refuses: a dead SELL limit in the
    book, the long still held, the position's own stop working. `to-market` of the dead
    order sends nothing and names `mmr close`; that close then goes out for the whole
    position, as it would have without the dead order, and displaces the stop."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    desk = Desk(tmp_path, held=100)
    try:
        dead = _dead_sell(desk)
        stop = desk.stop(audit(), 'SELL', 100, 8.25)
        at_the_broker, cancelled = len(desk.broker.sent), list(desk.broker.cancels)

        refusal = desk.to_market(dead)

        assert not refusal.is_success() and refusal.not_submitted is True
        assert '`mmr close AUDIT --conid 100`' in refusal.error
        assert len(desk.broker.sent) == at_the_broker and desk.broker.cancels == cancelled
        assert desk.broker.status(stop) == 'Submitted'

        close = desk.tell(lambda: desk.sdk.close_position('AUDIT', con_id=100, _pos_size=100.0))

        assert close.is_success(), close.error
        assert desk.sent()[at_the_broker:] == [mkt(audit(), 'SELL', 100)]
        assert desk.broker.cancels[len(cancelled):] == [stop]
        assert desk.working() == [(100, 'SELL', 100.0, 'MKT')]
    finally:
        desk.stack.close()


def test_the_refusal_for_a_dead_option_order_names_the_option_and_that_close_exits_it(tmp_path, monkeypatch):
    """The call and the stock share a ticker, and both are held. A position in the call is
    listed under the option's own name, so `close AUDIT` alone would look for the stock.
    The refusal names the call by its conId; that close sells the call and nothing else."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    desk = Desk(tmp_path, held=100)
    try:
        desk.broker.hold(audit_call(), 3)
        dead = desk.rest(audit_call(), 'SELL', 3, 2.5)
        desk.cancel(dead)
        at_the_broker = len(desk.broker.sent)

        refusal = desk.to_market(dead)

        assert refusal.not_submitted is True and '`mmr close AUDIT --conid 300`' in refusal.error
        assert len(desk.broker.sent) == at_the_broker

        close = desk.tell(lambda: desk.sdk.close_position('AUDIT', con_id=300, _pos_size=3.0))

        assert close.is_success(), close.error
        assert desk.sent()[at_the_broker:] == [mkt(audit_call(), 'SELL', 3)]
        assert desk.broker.held(audit()) == 100 and desk.broker.working(audit()) == []      # the stock is untouched
    finally:
        desk.stack.close()


def test_the_set_is_the_one_that_was_compared():
    """The size of the comparison the module docstring reports, for both trees. A scenario
    dropped from it, or one more marked as differing, would otherwise go unnoticed."""
    def total(key, tree):
        return sum(len(row[key] if tree == 'now' or key not in (row['before'] or {}) else row['before'][key])
                   for row in SCENARIOS.values())

    assert len(SCENARIOS) == 39
    assert total('told', 'now') == total('told', 'before') == 41
    assert (total('sent', 'now'), total('cancels', 'now')) == (72, 39)
    assert (total('sent', 'before'), total('cancels', 'before')) == (85, 56)
    differing = [name[:3] for name, row in SCENARIOS.items() if row['before'] is not None]
    assert differing == [f'E{n:02d}' for n in range(1, 16)] + ['X10']
    assert [name[:3] for name in SCENARIOS if name[0] in 'TX' and name[:3] != 'X10'] == (
        [f'T{n:02d}' for n in range(1, 15)] + [f'X{n:02d}' for n in range(1, 10)])
    # where an order no longer goes out: nine reduced a held position, three opened exposure
    fewer_orders = [name[:3] for name, row in SCENARIOS.items()
                    if row['before'] is not None and len(row['before'].get('sent', row['sent'])) > len(row['sent'])]
    assert fewer_orders == ['E01', 'E02', 'E03', 'E04', 'E05', 'E06', 'E07', 'E11', 'E12', 'E13', 'E14', 'X10']
    assert max(len(name) for name in SCENARIOS) <= 100, 'a longer name is not used as the test id'
