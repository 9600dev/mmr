"""What reaches the broker for an option order, and for the orders that share its reading of the reply: the differential check of the BUG-73 repair, kept.

The repair (2026-12-13) changes what ``MMR.buy_option`` / ``MMR.sell_option``
TELL their caller: a position-crossing order whose opening half was refused,
or is unknown, is a failure (it was returned as the server's SUCCESS object,
unread), and a reply that never arrives is a failed result that says UNKNOWN
(it was a raw exception). ``MMR.buy`` / ``MMR.sell`` already answered both
ways; the conversion they used moved into a function the option orders now
share, so their path was edited too.

Nothing about what is SENT was meant to change - the option orders' RPC call
is the one it was, argument for argument - and an order that reduces a
position is the last thing a change to a reply may touch. So one set of
scenarios was run through the real stack on the tree before the repair
(0b6513f) and on the tree with it, and what the recording broker was sent was
compared. This file is that set, with the orders written down, so that the
comparison can be repeated and goes on running.

The stack: the real ``MMR`` methods (``buy_option``, ``sell_option``, ``buy``,
``sell``, ``close_position``); under them the real RPC handler, with the
request and the reply crossing the real wire encoding; the real Trader, its
gates, splitter, reduction coordination, chokepoint and durable intent
journal; and ``tests/staged_broker.py`` as the far side of the IB adapter.

Every row of ``sent`` is one order as it crossed the IB adapter:

    (conId, side, quantity, type, limit, stop, parent order, transmit, time in force, owner)

``cancels`` are the order ids the requests cancelled, in order; ``working`` is
what is left at the exchange when the scenario ends; ``told`` is what each SDK
call answered its caller: PLACED, PARTIAL (a failure: the reduction is at the
broker, the opening half is not or may not be), UNKNOWN (a failure: the order
may be at the broker), REFUSED (a failure in any other words) - or the name of
the exception the call raised. One scenario states two answers for its call (a
tuple) and holds whichever of them the caller gets: G05, at the end of this
text.

THE RESULT OF THE COMPARISON. 55 scenarios, 56 calls; 65 orders at the broker
(ten of them the working stops a scenario starts with) and 9 cancels, on both
trees. In all 55 everything the broker saw is identical - every order in
every field (the fields above, and the account, the outside-regular-hours
attribute, the OCA group, the good-till date and the trailing percentage), the
cancels and their order, the book that is left working - and so is every
request the server was sent: for the 33 option scenarios byte for byte, for
the others argument for argument (a stock order's request carries a random
intent id). That holds for every exit: a plain close, a partial close and a
cover of a short, at a limit and at market, through each door; an exit beside
the position's own working stop (the stop is cancelled, the exit goes out);
the reduction half of every position-crossing order in each state that
refuses or loses its opening half; a close whose reply is lost; an option, a
currency pair and a future; a strategy's close on the expressive path.

WHAT DIFFERS is what the caller is told, in the 15 scenarios the repair
exists for, and in one direction only: an answer that said success, or was an
exception, is a failure that says what is at the broker. They are marked
``told_before`` with the base tree's answer:

  * C01-C04, C06-C11 (ten): an option order that crosses the position, its
    opening half refused (approval required, no risk gate object, the daily
    loss limit hit) or lost (with the order at the broker or not). Told
    PLACED before; PARTIAL now. The reduction at the broker is the same order.
  * D01-D05 (five): the server acted and its reply never arrived. The call
    raised TimeoutError / ConnectionError before; UNKNOWN now. One order at
    the broker in each, on both trees: the SDK does not send again.

No scenario is told PLACED on the tree with the repair that was not told
PLACED before it, and none but those fifteen is answered differently at all:
every stock order, every close, every option order that does not cross or
whose halves were both placed, and every refusal is answered as it was.

THE EXITS IN THE STATES THE REPAIR IS ABOUT. An answer that newly reads
`failed` must not mean that less went out. In each state that refuses an
opening option order (approval required, no risk gate object, the daily loss
limit hit) an option exit is placed and told PLACED (A06-A08); the reduction
half of a crossing order in each of them is at the broker for exactly what is
held, at the price that was given (C01-C03, C07, C08), also when the opening
half is lost (C04, C06, C09) and beside the position's own stop (C10, C11);
and an exit whose reply is lost is at the broker once (D01, D02, D05).

To repeat it for a later change to these paths: run this file before and
after. Every scenario without ``told_before`` passes on 0b6513f as it does
here; the fifteen with it fail there on ``told`` alone (and with them the
test of what a half-placed order's answer names, for its two scenarios).

THE ONE ANSWER THIS FILE DOES NOT DECIDE: G05, `close` with its reply lost.
``MMR.close_position`` is not touched by the repair, and on both trees the
close is at the broker once and the call raises what the transport raised.
That raise is a registered defect, not a behaviour to keep: it is the other
half of BUG-73 - a close has no UNKNOWN answer either - which
tests/test_option_reply_envelope.py states as a strict xfail (a lost reply to
a close is a failure that starts UNKNOWN), and it belongs to the repair of
`close`, not to this one. A scenario that required the raise would be that
defect written down as correct, and would fail on the day it is repaired. G05
therefore states what holds on either side of that repair: one order at the
broker, for the position, nothing cancelled - and a caller who is told the
transport's exception OR a failure that says UNKNOWN. Never that the close
was placed, and never a failure in other words: "it did not go out" is the
sentence that sends a second close.
"""
import datetime as dt

import pytest
from ib_async import Contract, Forex

from gate_harness import GateClock
from non_stock_harness import definition, run, sdk_over
from staged_broker import ACCOUNT, audit, audit_call, names_order, other, staged_stack
from trader.messaging.clientserver import pack, unpack

PLACED, PARTIAL, UNKNOWN, REFUSED = 'placed', 'partial', 'unknown', 'refused'

SCENARIOS = {}


# instruments ---------------------------------------------------------------------------------
# The staged broker's own: AUDIT (conId 100), OTHER (200) and a call on AUDIT (300) that
# carries the stock's symbol - only the conId tells the two apart, so every row names it.

def eur_gbp() -> Contract:
    """A currency pair in which neither currency is the account's."""
    return Forex('EURGBP', conId=12087797)


def audit_future() -> Contract:
    return Contract(conId=400, symbol='AUDITF', secType='FUT', exchange='CME', currency='USD', multiplier='50',
                    lastTradeDateOrContractMonth='20270319')


CALL = ('AUDIT', '2027-01-15', 12.0, 'C')          # audit_call() as `mmr options buy|sell` names it


# order rows ----------------------------------------------------------------------------------
def mkt(contract, side, quantity, owner='global'):
    return (contract.conId, side, float(quantity), 'MKT', None, None, 0, True, 'DAY', owner)


def lmt(contract, side, quantity, price, owner='global'):
    return (contract.conId, side, float(quantity), 'LMT', price, None, 0, True, 'DAY', owner)


def stp(contract, side, quantity, trigger, owner=''):
    return (contract.conId, side, float(quantity), 'STP', None, trigger, 0, True, 'GTC', owner)


# the stack -----------------------------------------------------------------------------------
class _TraderService:
    """trader_service as the SDK reaches it: the real RPC handler over the real Trader. The
    request is decoded from the bytes the client would send and the reply from the bytes
    the server would; ``lose_reply`` is raised INSTEAD of handing a reply back - after the
    server has acted, which is when a reply is lost."""

    def __init__(self, stack):
        self.stack = stack
        self.wire: list = []              # every order request, as the bytes the client sends
        self.requests: list = []          # ... and as the server decoded them
        self.lose_reply = None

    def resolve_symbol(self, *args, **kwargs):
        return []

    def resolve_contract(self, contract):
        """IB's answer to an option query: the call this desk trades."""
        call = audit_call()
        return [definition(conId=call.conId, symbol=call.symbol, secType='OPT', exchange='SMART',
                           currency='USD', multiplier='100')]

    def list_strategy_holdings(self, conid=None):
        return []                         # `close` asks whether a strategy owns the position: none does

    def _order(self, method, args, kwargs):
        self.wire.append(pack({'method': method, 'args': list(args), 'kwargs': kwargs}))
        decoded = unpack(self.wire[-1])
        self.requests.append(decoded)
        handler = getattr(self.stack.api, method)
        reply = unpack(pack(run(handler(*decoded['args'], **decoded['kwargs']))))
        if self.lose_reply is not None:
            raise self.lose_reply
        return reply

    def place_order_simple(self, *args, **kwargs):
        return self._order('place_order_simple', args, kwargs)

    def place_expressive_order(self, *args, **kwargs):
        return self._order('place_expressive_order', args, kwargs)


def _answer(reply) -> str:
    if reply.is_success():
        return PLACED
    words = str(reply.error or '')
    if 'PARTIAL' in words:
        return PARTIAL
    return UNKNOWN if words.startswith('UNKNOWN') else REFUSED


class Desk:
    """One real stack, the SDK over it, a sequence of calls, and what the broker saw."""

    def __init__(self, tmp_path, **stack_kwargs):
        self.stack = staged_stack(tmp_path, **stack_kwargs)
        self.broker, self.trader = self.stack.broker, self.stack.trader
        self.service = _TraderService(self.stack)
        self.sdk = sdk_over(self.service)
        self.sdk._contract_map = {'AUDIT': audit(), 'OTHER': other()}
        self.sdk._contract_by_conid = {contract.conId: contract for contract in (audit(), other(), audit_call())}
        self.replies: list = []
        self.told: list = []

    def tell(self, call):
        """One SDK call: what it answered, or the name of what it raised."""
        try:
            reply = call()
        except Exception as raised:
            self.replies.append(raised)
            self.told.append(type(raised).__name__)
            return None
        self.replies.append(reply)
        self.told.append(_answer(reply))
        return reply

    def stop(self, contract, side, quantity, trigger):
        """The position's own working stop, placed before the scenario's orders."""
        result = run(self.stack.api.place_standalone_order(contract, side, quantity, 'STP', aux_price=trigger))
        assert result.is_success(), result.error
        return result.obj.order.orderId

    # the states that refuse, or lose, the opening half of a crossing order -------------------
    def approval_required(self):
        self.trader.require_proposal_approval = True

    def daily_loss_limit_hit(self):
        from trader.trading.risk_gate import RiskInputs
        limit = self.trader.risk_gate.limits.max_daily_loss
        self.trader.gather_risk_inputs = lambda: RiskInputs(
            open_order_count=0, daily_pnl=-(limit + 1.0), daily_pnl_evaluable=True,
            portfolio_value=100_000.0, portfolio_value_evaluable=True)

    def second_order_is_lost(self, reaches_broker=False):
        """The first order of the scenario is acknowledged; the send of the second raises."""
        seen: list = []

        def second(sent):
            seen.append(sent)
            return len(seen) == 2

        self.broker.lose_receipt(second, reaches_broker=reaches_broker)

    # what the broker saw ---------------------------------------------------------------------
    def sent(self):
        return [(s.con_id, s.action, s.quantity, s.order_type, s.limit_price, s.aux_price, s.parent_id,
                 s.transmit, s.tif, s.owner) for s in self.broker.sent]

    def working(self):
        return sorted(((s.con_id, s.action, s.quantity, s.order_type) for s in self.broker.working()), key=str)


def scenario(name, *, sent, told, cancels=(), working=(), told_before=None, **stack_kwargs):
    """Register a scenario with the orders and cancels it puts at the broker, the book it
    leaves working and what each SDK call answers - one answer per call, or a tuple of the
    answers the scenario holds for it (``_told_as_stated``). ``told_before``: what the tree
    before the repair answered instead - the only thing that differs between the two trees."""
    def register(function):
        assert name not in SCENARIOS, name
        SCENARIOS[name] = (function, stack_kwargs, list(sent), list(cancels), sorted(working, key=str),
                           list(told), told_before)
        return function
    return register


# ---------------------------------------------------------------------------
# A. Option exits with nothing in their way
# ---------------------------------------------------------------------------

@scenario('A01 sell_option closes a long call at a limit', told=[PLACED],
          sent=[lmt(audit_call(), 'SELL', 3, 2.0)], working=[(300, 'SELL', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 3, limit_price=2.0))


@scenario('A02 sell_option closes part of a long call at a limit', told=[PLACED],
          sent=[lmt(audit_call(), 'SELL', 2, 2.05)], working=[(300, 'SELL', 2.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 2, limit_price=2.05))


@scenario('A03 sell_option closes a long call at market', told=[PLACED],
          sent=[mkt(audit_call(), 'SELL', 3)], working=[(300, 'SELL', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 3, market=True))


@scenario('A04 buy_option covers a written call at a limit', told=[PLACED],
          sent=[lmt(audit_call(), 'BUY', 3, 1.95)], working=[(300, 'BUY', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), -3)
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 3, limit_price=1.95))


@scenario('A05 buy_option covers part of a written call at market', told=[PLACED],
          sent=[mkt(audit_call(), 'BUY', 1)], working=[(300, 'BUY', 1.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), -3)
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 1, market=True))


@scenario('A06 an option exit while opens need an approved proposal', told=[PLACED],
          sent=[lmt(audit_call(), 'SELL', 3, 2.0)], working=[(300, 'SELL', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.approval_required()
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 3, limit_price=2.0))


@scenario('A07 an option cover with no risk gate object', told=[PLACED],
          sent=[mkt(audit_call(), 'BUY', 3)], working=[(300, 'BUY', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), -3)
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 3, market=True))


@scenario('A08 an option exit with the daily loss limit hit', gate=True, told=[PLACED],
          sent=[mkt(audit_call(), 'SELL', 3)], working=[(300, 'SELL', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.daily_loss_limit_hit()
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 3, market=True))


@scenario('A09 two option exits, one after the other: a part, then the rest', told=[PLACED, PLACED],
          sent=[lmt(audit_call(), 'SELL', 1, 2.1), lmt(audit_call(), 'SELL', 2, 2.0)],
          working=[(300, 'SELL', 1.0, 'LMT'), (300, 'SELL', 2.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 1, limit_price=2.1))
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 2, limit_price=2.0))


# ---------------------------------------------------------------------------
# B. Option exits beside the position's own working stop
# ---------------------------------------------------------------------------

@scenario('B01 sell_option closes a call beside its stop: the stop is cancelled', told=[PLACED], cancels=[1],
          sent=[stp(audit_call(), 'SELL', 3, 1.25), mkt(audit_call(), 'SELL', 3)],
          working=[(300, 'SELL', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.stop(audit_call(), 'SELL', 3, 1.25)
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 3, market=True))


@scenario('B02 a partial option exit that fits beside the stop: nothing is cancelled', told=[PLACED],
          sent=[stp(audit_call(), 'SELL', 1, 1.25), lmt(audit_call(), 'SELL', 2, 2.0)],
          working=[(300, 'SELL', 1.0, 'STP'), (300, 'SELL', 2.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.stop(audit_call(), 'SELL', 1, 1.25)
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 2, limit_price=2.0))


@scenario('B03 buy_option covers a written call beside its buy stop', told=[PLACED], cancels=[1],
          sent=[stp(audit_call(), 'BUY', 3, 3.5), lmt(audit_call(), 'BUY', 3, 1.95)],
          working=[(300, 'BUY', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), -3)
    desk.stop(audit_call(), 'BUY', 3, 3.5)
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 3, limit_price=1.95))


# ---------------------------------------------------------------------------
# C. An option order that crosses the position: the reduction half
# ---------------------------------------------------------------------------

@scenario('C01 sale of 5 against 3 held, opens need an approved proposal', told=[PARTIAL], told_before=[PLACED],
          sent=[lmt(audit_call(), 'SELL', 3, 2.0)], working=[(300, 'SELL', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.approval_required()
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 5, limit_price=2.0))


@scenario('C02 sale of 5 against 3 held, no risk gate object', told=[PARTIAL], told_before=[PLACED],
          sent=[lmt(audit_call(), 'SELL', 3, 2.0)], working=[(300, 'SELL', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 5, limit_price=2.0))


@scenario('C03 sale of 5 against 3 held, the daily loss limit hit', gate=True, told=[PARTIAL],
          told_before=[PLACED], sent=[mkt(audit_call(), 'SELL', 3)], working=[(300, 'SELL', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.daily_loss_limit_hit()
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 5, market=True))


@scenario('C04 sale of 5 against 3 held, the opening half is lost on the way', gate=True, told=[PARTIAL],
          told_before=[PLACED], sent=[lmt(audit_call(), 'SELL', 3, 2.0)], working=[(300, 'SELL', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.second_order_is_lost()
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 5, limit_price=2.0))


@scenario('C05 sale of 5 against 3 held, both halves placed', gate=True, told=[PLACED],
          sent=[lmt(audit_call(), 'SELL', 3, 2.0), lmt(audit_call(), 'SELL', 2, 2.0)],
          working=[(300, 'SELL', 2.0, 'LMT'), (300, 'SELL', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 5, limit_price=2.0))


@scenario('C06 sale of 5 against 3 held: the opening half arrives, its receipt does not', gate=True,
          told=[PARTIAL], told_before=[PLACED],
          sent=[lmt(audit_call(), 'SELL', 3, 2.0), lmt(audit_call(), 'SELL', 2, 2.0)],
          working=[(300, 'SELL', 2.0, 'LMT'), (300, 'SELL', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.second_order_is_lost(reaches_broker=True)
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 5, limit_price=2.0))


@scenario('C07 purchase of 5 against 3 written, opens need an approved proposal', told=[PARTIAL],
          told_before=[PLACED], sent=[lmt(audit_call(), 'BUY', 3, 1.95)], working=[(300, 'BUY', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), -3)
    desk.approval_required()
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 5, limit_price=1.95))


@scenario('C08 purchase of 5 against 3 written at market, no risk gate object', told=[PARTIAL],
          told_before=[PLACED], sent=[mkt(audit_call(), 'BUY', 3)], working=[(300, 'BUY', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), -3)
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 5, market=True))


@scenario('C09 purchase of 5 against 3 written, the opening half is lost on the way', gate=True,
          told=[PARTIAL], told_before=[PLACED], sent=[mkt(audit_call(), 'BUY', 3)],
          working=[(300, 'BUY', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), -3)
    desk.second_order_is_lost()
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 5, market=True))


@scenario('C10 sale of 5 against 3 held beside the stop, opens need an approved proposal', told=[PARTIAL],
          told_before=[PLACED], cancels=[1],
          sent=[stp(audit_call(), 'SELL', 3, 1.25), lmt(audit_call(), 'SELL', 3, 2.0)],
          working=[(300, 'SELL', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.stop(audit_call(), 'SELL', 3, 1.25)
    desk.approval_required()
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 5, limit_price=2.0))


@scenario('C11 purchase of 4 against 1 written beside the buy stop, no risk gate object', told=[PARTIAL],
          told_before=[PLACED], cancels=[1],
          sent=[stp(audit_call(), 'BUY', 1, 3.5), mkt(audit_call(), 'BUY', 1)],
          working=[(300, 'BUY', 1.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), -1)
    desk.stop(audit_call(), 'BUY', 1, 3.5)
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 4, market=True))


# ---------------------------------------------------------------------------
# D. The server acted and its reply never arrived
# ---------------------------------------------------------------------------

_TIMEOUT = TimeoutError('RPC place_order_simple timed out after 30s; outcome UNKNOWN')
_DROPPED = ConnectionError('connection reset')


@scenario('D01 the reply to an option close is lost: the close is at the broker, once', told=[UNKNOWN],
          told_before=['TimeoutError'], sent=[mkt(audit_call(), 'SELL', 3)], working=[(300, 'SELL', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.service.lose_reply = _TIMEOUT
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 3, market=True))


@scenario('D02 the reply to an option cover is lost', told=[UNKNOWN], told_before=['ConnectionError'],
          sent=[lmt(audit_call(), 'BUY', 3, 1.95)], working=[(300, 'BUY', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), -3)
    desk.service.lose_reply = _DROPPED
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 3, limit_price=1.95))


@scenario('D03 the reply to a crossing option sale is lost: the reduction is at the broker', told=[UNKNOWN],
          told_before=['TimeoutError'], sent=[lmt(audit_call(), 'SELL', 3, 2.0)],
          working=[(300, 'SELL', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.approval_required()
    desk.service.lose_reply = _TIMEOUT
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 5, limit_price=2.0))


@scenario('D04 the reply to an option purchase that opens is lost', gate=True, told=[UNKNOWN],
          told_before=['TimeoutError'], sent=[lmt(audit_call(), 'BUY', 2, 2.1)],
          working=[(300, 'BUY', 2.0, 'LMT')])
def _(desk):
    desk.service.lose_reply = _TIMEOUT
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 2, limit_price=2.1))


@scenario('D05 the reply to an option close beside its stop is lost', told=[UNKNOWN],
          told_before=['ConnectionError'], cancels=[1],
          sent=[stp(audit_call(), 'SELL', 3, 1.25), mkt(audit_call(), 'SELL', 3)],
          working=[(300, 'SELL', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.stop(audit_call(), 'SELL', 3, 1.25)
    desk.service.lose_reply = _DROPPED
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 3, market=True))


# ---------------------------------------------------------------------------
# E. Option orders that open
# ---------------------------------------------------------------------------

@scenario('E01 buy_option opens a long call at a limit', gate=True, told=[PLACED],
          sent=[lmt(audit_call(), 'BUY', 2, 2.1)], working=[(300, 'BUY', 2.0, 'LMT')])
def _(desk):
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 2, limit_price=2.1))


@scenario('E02 sell_option writes a call at market', gate=True, told=[PLACED],
          sent=[mkt(audit_call(), 'SELL', 1)], working=[(300, 'SELL', 1.0, 'MKT')])
def _(desk):
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 1, market=True))


@scenario('E03 an option purchase that opens while opens need an approved proposal: refused', told=[REFUSED],
          sent=[])
def _(desk):
    desk.approval_required()
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 2, limit_price=2.1))


@scenario('E04 an option sale that opens with no risk gate object: refused', told=[REFUSED], sent=[])
def _(desk):
    desk.tell(lambda: desk.sdk.sell_option(*CALL, 1, market=True))


@scenario('E05 an option purchase that adds to a long call with the daily loss limit hit: refused', gate=True,
          told=[REFUSED], sent=[])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.daily_loss_limit_hit()
    desk.tell(lambda: desk.sdk.buy_option(*CALL, 2, limit_price=2.1))


# ---------------------------------------------------------------------------
# F. Stock orders through MMR.sell / MMR.buy: the path the reading was moved out of
# ---------------------------------------------------------------------------

@scenario('F01 sell: a plain close at market', held=100, told=[PLACED],
          sent=[mkt(audit(), 'SELL', 100)], working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.tell(lambda: desk.sdk.sell('AUDIT', quantity=100, market=True))


@scenario('F02 sell: a partial close at a limit', held=100, told=[PLACED],
          sent=[lmt(audit(), 'SELL', 40, 9.5)], working=[(100, 'SELL', 40.0, 'LMT')])
def _(desk):
    desk.tell(lambda: desk.sdk.sell('AUDIT', quantity=40, limit_price=9.5))


@scenario('F03 buy: a cover of a short at market', other_held=-40, told=[PLACED],
          sent=[mkt(other(), 'BUY', 40)], working=[(200, 'BUY', 40.0, 'MKT')])
def _(desk):
    desk.tell(lambda: desk.sdk.buy('OTHER', quantity=40, market=True))


@scenario('F04 sell: a close beside the position\'s own stop', held=100, told=[PLACED], cancels=[1],
          sent=[stp(audit(), 'SELL', 100, 8.25), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.stop(audit(), 'SELL', 100, 8.25)
    desk.tell(lambda: desk.sdk.sell('AUDIT', quantity=100, market=True))


@scenario('F05 sell: the reduction half of a flip, opens need an approved proposal', held=100, told=[PARTIAL],
          sent=[mkt(audit(), 'SELL', 100)], working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.approval_required()
    desk.tell(lambda: desk.sdk.sell('AUDIT', quantity=150, market=True))


@scenario('F06 buy: the reduction half of a flip of a short, no risk gate object', other_held=-40,
          told=[PARTIAL], sent=[lmt(other(), 'BUY', 40, 20.5)], working=[(200, 'BUY', 40.0, 'LMT')])
def _(desk):
    desk.tell(lambda: desk.sdk.buy('OTHER', quantity=60, limit_price=20.5))


@scenario('F07 sell: a flip, both halves placed', held=100, gate=True, told=[PLACED],
          sent=[lmt(audit(), 'SELL', 100, 9.9), lmt(audit(), 'SELL', 50, 9.9)],
          working=[(100, 'SELL', 100.0, 'LMT'), (100, 'SELL', 50.0, 'LMT')])
def _(desk):
    desk.tell(lambda: desk.sdk.sell('AUDIT', quantity=150, limit_price=9.9))


@scenario('F08 sell: a flip beside the stop, opens need an approved proposal', held=100, told=[PARTIAL],
          cancels=[1], sent=[stp(audit(), 'SELL', 100, 8.25), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.stop(audit(), 'SELL', 100, 8.25)
    desk.approval_required()
    desk.tell(lambda: desk.sdk.sell('AUDIT', quantity=150, market=True))


@scenario('F09 sell: an exit sized from an amount, 500 dollars at a bid of 9.98', held=100, told=[PLACED],
          sent=[mkt(audit(), 'SELL', 50)], working=[(100, 'SELL', 50.0, 'MKT')])
def _(desk):
    desk.tell(lambda: desk.sdk.sell('AUDIT', amount=500.0, market=True))


@scenario('F10 sell: the reply to a close is lost', held=100, told=[UNKNOWN],
          sent=[mkt(audit(), 'SELL', 100)], working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.service.lose_reply = _TIMEOUT
    desk.tell(lambda: desk.sdk.sell('AUDIT', quantity=100, market=True))


@scenario('F11 buy: an open that passes the gate', gate=True, told=[PLACED],
          sent=[lmt(audit(), 'BUY', 10, 10.05)], working=[(100, 'BUY', 10.0, 'LMT')])
def _(desk):
    desk.tell(lambda: desk.sdk.buy('AUDIT', quantity=10, limit_price=10.05))


@scenario('F12 buy: an open while opens need an approved proposal is refused', told=[REFUSED], sent=[])
def _(desk):
    desk.approval_required()
    desk.tell(lambda: desk.sdk.buy('AUDIT', quantity=10, limit_price=10.05))


@scenario('F13 sell: the same call as a typed order, a sale of 5 against 3 held', told=[PARTIAL],
          sent=[lmt(audit_call(), 'SELL', 3, 2.0)], working=[(300, 'SELL', 3.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.approval_required()
    desk.sdk._contract_map = {'AUDIT': audit_call()}
    desk.tell(lambda: desk.sdk.sell('AUDIT', quantity=5, limit_price=2.0, sec_type='OPT'))


@scenario('F14 sell: a currency pair, part of a long position at market', told=[PLACED],
          sent=[mkt(eur_gbp(), 'SELL', 20000)], working=[(12087797, 'SELL', 20000.0, 'MKT')])
def _(desk):
    desk.broker.hold(eur_gbp(), 50000)
    desk.broker.quote(eur_gbp(), bid=0.8599, ask=0.8601, last=0.86)
    desk.sdk._contract_map = {'EUR': eur_gbp()}
    desk.tell(lambda: desk.sdk.sell('EUR', quantity=20000, market=True, sec_type='CASH'))


@scenario('F15 buy: a cover of a short future at a limit', told=[PLACED],
          sent=[lmt(audit_future(), 'BUY', 2, 5.1)], working=[(400, 'BUY', 2.0, 'LMT')])
def _(desk):
    desk.broker.hold(audit_future(), -2)
    desk.broker.quote(audit_future(), bid=4.9, ask=5.1, last=5.0)
    desk.sdk._contract_map = {'AUDITF': audit_future()}
    desk.tell(lambda: desk.sdk.buy('AUDITF', quantity=2, limit_price=5.1, sec_type='FUT'))


# ---------------------------------------------------------------------------
# G. `close`: the third door to the same order entry (its code is not touched)
# ---------------------------------------------------------------------------

@scenario('G01 close: a long position', held=100, told=[PLACED],
          sent=[mkt(audit(), 'SELL', 100)], working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.tell(lambda: desk.sdk.close_position('AUDIT', con_id=100, _pos_size=100.0))


@scenario('G02 close: part of a short position', other_held=-40, told=[PLACED],
          sent=[mkt(other(), 'BUY', 15)], working=[(200, 'BUY', 15.0, 'MKT')])
def _(desk):
    desk.tell(lambda: desk.sdk.close_position('OTHER', quantity=15, con_id=200, _pos_size=-40.0))


@scenario('G03 close: a long call, by its conId', told=[PLACED],
          sent=[mkt(audit_call(), 'SELL', 3)], working=[(300, 'SELL', 3.0, 'MKT')])
def _(desk):
    desk.broker.hold(audit_call(), 3)
    desk.tell(lambda: desk.sdk.close_position('AUDIT  270115C00012000', con_id=300, _pos_size=3.0))


@scenario('G04 close: a long position beside its stop', held=100, told=[PLACED], cancels=[1],
          sent=[stp(audit(), 'SELL', 100, 8.25), mkt(audit(), 'SELL', 100)],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.stop(audit(), 'SELL', 100, 8.25)
    desk.tell(lambda: desk.sdk.close_position('AUDIT', con_id=100, _pos_size=100.0))


# What a close whose reply is lost is TOLD is not decided here (the module docstring says why):
# today the call raises what the transport raised; the open half of BUG-73 says it should answer
# UNKNOWN. Either is this scenario's. What it holds: the close is at the broker once, nothing
# is cancelled, and the caller is told neither that it was placed nor that it was refused.
@scenario('G05 close: the reply is lost - one close at the broker, and the caller is not told it was placed',
          held=100, told=[('TimeoutError', UNKNOWN)],
          sent=[mkt(audit(), 'SELL', 100)], working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.service.lose_reply = _TIMEOUT
    desk.tell(lambda: desk.sdk.close_position('AUDIT', con_id=100, _pos_size=100.0))


# ---------------------------------------------------------------------------
# H. A strategy's close: the expressive path, the executor's door (not touched either)
# ---------------------------------------------------------------------------

@scenario('H01 a strategy close on the expressive path, under its own intent', held=100, told=[PLACED],
          sent=[mkt(audit(), 'SELL', 100, owner='orb_audit')], working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    desk.tell(lambda: desk.service.place_expressive_order(
        audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_audit',
        client_intent_id='close:orb_audit:100:1'))


@scenario('H02 a strategy close beside the strategy\'s own stop', held=100, told=[PLACED], cancels=[1],
          sent=[stp(audit(), 'SELL', 100, 8.25, owner='orb_audit'), mkt(audit(), 'SELL', 100, owner='orb_audit')],
          working=[(100, 'SELL', 100.0, 'MKT')])
def _(desk):
    result = run(desk.stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25,
                                                       order_ref='orb_audit'))
    assert result.is_success(), result.error
    desk.tell(lambda: desk.service.place_expressive_order(
        audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_audit',
        client_intent_id='close:orb_audit:100:1'))


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------

def observe(name, tmp_path):
    """Run one scenario on a stack of its own. Returns the desk's record: what each call
    was told, the orders sent, the cancels, what is left working, every other field of
    every order, and the order requests as the server decoded them."""
    function, stack_kwargs = SCENARIOS[name][:2]
    desk = Desk(tmp_path, **stack_kwargs)
    try:
        function(desk)
        return dict(
            told=list(desk.told), sent=desk.sent(), cancels=list(desk.broker.cancels), working=desk.working(),
            errors=[str(getattr(reply, 'error', reply)) for reply in desk.replies],
            other_fields=[(s.account, s.outside_rth, s.oca_group, s.good_till_date, s.trailing_percent)
                          for s in desk.broker.sent],
            requests=[_request(request) for request in desk.service.requests],
            wire=[encoded.hex() for encoded in desk.service.wire])
    finally:
        desk.stack.close()


def _request(request) -> dict:
    """An order request as the server decoded it, with the SDK's random intent id of a
    stock order (``direct:<uuid>``) reduced to its kind so two runs can be compared."""
    kwargs = dict(request['kwargs'])
    intent = kwargs.get('client_intent_id')
    if isinstance(intent, str) and intent.startswith('direct:'):
        kwargs['client_intent_id'] = 'direct:*'
    return dict(method=request['method'], args=[repr(arg) for arg in request['args']],
                kwargs={name: repr(value) for name, value in sorted(kwargs.items())})


def _told_as_stated(told, stated) -> bool:
    """What each call was told against what its scenario states, call for call: the answer
    itself - or, where the scenario states a tuple for the call, any ONE of the answers in it."""
    return len(told) == len(stated) and all(
        answer in answers if isinstance(answers, tuple) else answer == answers
        for answer, answers in zip(told, stated))


def test_a_call_is_held_to_the_answer_its_scenario_states_or_to_one_of_the_answers_it_states():
    """The comparison itself. A tuple is the short list of answers a scenario holds for one
    call - it is not "anything goes" - and a call more or fewer than the scenario states is
    not what it states either."""
    either = ('TimeoutError', UNKNOWN)
    assert _told_as_stated([PLACED], [PLACED]) and _told_as_stated([PARTIAL, PLACED], [PARTIAL, PLACED])
    assert _told_as_stated(['TimeoutError'], [either]) and _told_as_stated([UNKNOWN], [either])
    for answer in (PLACED, PARTIAL, REFUSED, 'ConnectionError', 'RuntimeError'):
        assert not _told_as_stated([answer], [either]), answer
    assert not _told_as_stated([PLACED], [PARTIAL]) and not _told_as_stated([PLACED, PARTIAL], [PARTIAL, PLACED])
    assert not _told_as_stated([PLACED, PARTIAL], [PLACED, PLACED])           # one call of two is not both
    assert not _told_as_stated([PARTIAL, PLACED], [PLACED, PLACED])
    assert not _told_as_stated([], [PLACED]) and not _told_as_stated([PLACED, PLACED], [PLACED])
    assert not _told_as_stated([], [either]) and not _told_as_stated([UNKNOWN, PLACED], [either])


@pytest.mark.parametrize('name', list(SCENARIOS))
def test_what_reaches_the_broker_and_what_the_caller_is_told(name, tmp_path, monkeypatch):
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)     # one trading day, whatever the wall clock
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    _function, _kwargs, sent, cancels, working, told, _told_before = SCENARIOS[name]

    seen = observe(name, tmp_path)

    assert seen['sent'] == sent, seen['errors']
    assert seen['cancels'] == cancels
    assert seen['working'] == working
    assert {fields[0] for fields in seen['other_fields']} <= {ACCOUNT}
    assert _told_as_stated(seen['told'], told), (seen['told'], seen['errors'])


@pytest.mark.parametrize('name', [name for name in SCENARIOS if name[:3] in ('C10', 'C11')])
def test_a_half_placed_option_order_names_the_reduction_at_the_broker_and_the_stop_it_displaced(
        name, tmp_path, monkeypatch):
    """The failure is not only a verdict. The reduction went out and cancelled
    the position's stop to do so: the answer names the order that is working
    (by the id the broker has it under), the stop that is gone, and the intent
    the server journaled both halves under - which is on the working order."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    function, stack_kwargs = SCENARIOS[name][:2]
    desk = Desk(tmp_path, **stack_kwargs)
    try:
        function(desk)
        (told,), (stop, reduction) = desk.replies, desk.broker.sent
        assert not told.is_success()
        assert told.obj['reduction'] == {'status': 'SUBMITTED', 'quantity': reduction.quantity,
                                         'order_ids': [reduction.order_id]}
        asked_for = desk.service.requests[0]['kwargs']['quantity']
        assert told.obj['opening']['status'] == 'REJECTED'
        assert told.obj['opening']['quantity'] == asked_for - reduction.quantity > 0
        assert names_order(told.warnings, stop.order_id), told.warnings
        assert desk.broker.status(stop.order_id) == 'Cancelled'
        assert desk.broker.status(reduction.order_id) == 'Submitted'
        assert reduction.intent and told.client_intent_id == reduction.intent
        assert told.not_submitted is False
    finally:
        desk.stack.close()


OPTION_ORDER = {'contract', 'action', 'equity_amount', 'quantity', 'limit_price', 'market_order',
                'stop_loss_percentage', 'debug'}


@pytest.mark.parametrize('name', [name for name in SCENARIOS if name[0] in 'ABCDE'])
def test_an_option_order_crosses_the_wire_with_the_eight_arguments_it_always_had(name, tmp_path, monkeypatch):
    """Each option scenario again, for the request: one RPC per SDK call, no positional
    argument, and exactly the keywords the option orders have always sent - no client
    intent id, no approver key, no overnight permission, no gate flag."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    monkeypatch.setenv('MMR_APPROVER_KEY', 'held-by-the-approver-only')       # and none is read from the shell
    seen = observe(name, tmp_path)
    assert len(seen['requests']) == len(seen['told'])
    for request in seen['requests']:
        assert request['method'] == 'place_order_simple' and request['args'] == []
        assert set(request['kwargs']) == OPTION_ORDER
        assert (request['kwargs']['equity_amount'], request['kwargs']['stop_loss_percentage'],
                request['kwargs']['debug']) == ('None', '0.0', 'False')


def test_the_set_is_the_one_that_was_compared():
    """The size of the comparison the module docstring reports. A scenario dropped from it,
    or one more marked as differing, would otherwise go unnoticed."""
    assert len(SCENARIOS) == 55
    assert sum(len(told) for *_rest, told, _before in SCENARIOS.values()) == 56
    assert sum(len(sent) for _f, _k, sent, *_rest in SCENARIOS.values()) == 65
    assert sum(len(cancels) for _f, _k, _s, cancels, *_rest in SCENARIOS.values()) == 9
    assert sum(name[0] in 'ABCDE' for name in SCENARIOS) == 33
    differing = sorted(name for name, row in SCENARIOS.items() if row[6] is not None)
    assert [name[:3] for name in differing] == ['C01', 'C02', 'C03', 'C04', 'C06', 'C07', 'C08', 'C09', 'C10',
                                                'C11', 'D01', 'D02', 'D03', 'D04', 'D05']
    for name in differing:
        _function, _kwargs, _sent, _cancels, _working, told, told_before = SCENARIOS[name]
        # an answer that said success, or was an exception, became a failure that says what it knows
        assert all(now in (PARTIAL, UNKNOWN) for now in told), name
        assert all(before == PLACED or before.endswith('Error') for before in told_before), name
        # and only an option order is told anything new
        assert name[0] in 'CD', name
    assert not any(row[6] for name, row in SCENARIOS.items() if name[0] in 'FGH'), (
        'a stock order, a close or a strategy close is answered as it was')
    # One call is held to either of two answers, and neither is "placed": the close whose reply is
    # lost. Every other call of the set is held to the one answer written beside it.
    either = {name[:3]: told for name, (*_rest, told, _before) in SCENARIOS.items()
              if any(isinstance(stated, tuple) for stated in told)}
    assert either == {'G05': [('TimeoutError', UNKNOWN)]}
    assert max(len(name) for name in SCENARIOS) <= 100, 'a longer name is not used as the test id'
