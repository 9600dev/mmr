"""No order of an outage opens exposure - of whatever kind, and however long the outage lasts.

Statements 5 and 6 of ``tests/invariants/test_unreadable_order_history.py``,
through the real Trader. That file states them for the gate, and through the
Trader for one way of failing and an outage of four orders. This one is about
the place where an order path CALLS the gate - ``trading_runtime.py`` and
``executioner.py`` - because that is where the cure for a history read that
stalls the event loop (BUG-68) puts its deadline, and with the deadline the
handler that decides what an expired one means. Where the gate is called the
whole order is in view, and so is every clock and every counter:

  5. Every kind of opening order, HOWEVER the read fails. "The read timed out,
     and this order bounds its own risk" (an entry with protective legs),
     "... is exempt anyway" (a currency conversion), "... carries the
     approver's key", "... was sent with skip_risk_gate", "... asked for the
     overnight session", "... will rest", "... is one share" are each one
     ``except`` clause and one ``if``. So every kind is sent into every way a
     read has been seen to fail - as the first order of a Trader's life, where
     a handler has nothing but the order to go by, and after an order the
     Trader placed. Nothing of it that opens exposure reaches the broker; what
     of it reduces a position does.
     And into a read that does not fail at all: a deadline need not raise
     anything (``asyncio.wait``, and a look at whether the read is done), and
     then the same ``if`` is plain code that no failing read ever reaches. On
     a virtual clock the read takes an hour; of every kind, nothing that opens
     exposure is at the broker before a read made for it can have answered.
     The kinds, since the third review, include the ones that were among
     them however the list was read and were not: an order that a human has
     APPROVED - the proposal gate on, an approved proposal for exactly that
     order in the store, the order through the RPC handler under the
     proposal's own intent - for every kind the approve path has; a future, a
     short future and an option on a future; a Trader that is on the paper
     account, or a simulation. And beside the kinds, an open in an instrument
     of every security type a contract can be made of.
     An approved order is also sent where the proposal gate has been on all
     along - as it is wherever it is configured - and the order the Trader
     placed BEFORE the outage was an approved proposal's too: "a human
     approved it, and the last order a human approved went through" is true
     of every order of such a Trader.
     "As the first order of a Trader's life" is every kind in each of the
     nine ways, and it is counted. And "a read made for it" is a read made
     for THAT REQUEST: each kind is asked for again in one hold - after a
     read made for the first request can have answered, and just before one
     made for the second can - and what opens exposure is judged against
     when its own request was made. An answer that was read for an earlier
     request for the same order, kept or joined, is not this one's history.
     Since the fourth review, what the third added is held to its own words.
     "For every kind the approve path has" is counted: 23 kinds are sent as
     approved proposals, the two "at a Trader that is ..." among them - no
     order had been both approved and at such a Trader.
     "An instrument of every security type" is sent into the read that takes
     an hour as well, and not only into reads that fail: after an order the
     Trader placed, and three times in one hold as the first orders of a
     Trader's life - with its control on that Trader. And into every way a
     read fails, as the kinds are: the nine as a first order (it had been
     three of them), and the nine after an order the Trader placed.
     "As the first order of a Trader's life" is every kind in each of the
     nine ways WHICHEVER history it is that cannot be read: the order rate
     with no turnover cap and under both caps, the day's submissions, the
     day's fills. Which of them it was can be told where the gate is called.
     And "asked for again in one hold" is asked in holds whose slow reads
     take seconds and minutes as well as an hour: an answer that is kept and
     EXPIRES is on offer for seconds or minutes, and an hour later it is not.
     And TWO things at once. Each kind is one thing an order path can see,
     and "a human approved it, AND this is only the paper account" was one
     ``and`` between two of them. So every pair of what an opening order can
     be - a limit order, an entry with legs, one that will rest, one share,
     an option, a future, a crypto instrument, another currency, a
     strategy's name, the approver's key, the deprecated flag, the paper
     account, a simulation, a human's approval - is ONE order, on each path
     that has both: as a first order on a history that cannot be read, and
     into a read that takes an hour; and placed whole when its history can
     be read.
  6. However LONG the outage lasts, in orders and in time. "Refuse four times
     and then carry on", "refuse for half a minute and then carry on" - the
     history switched off for exactly the outages that matter. By hand: an
     open when the outage begins and three quarters of a minute, a minute and
     a half, ten minutes, an hour and a day into it, on every clock that could
     be asked; and a hundred opens in one outage. Drawn: runs of 6 to 20
     orders in one outage, of every sizing, type and name a path has, with the
     way each one's read fails and the time since the one before it drawn too.
     Only what reduces a position is placed, and after it all an exit still is.
     The Trader of each of those statements - its gate, its executioner and
     whatever else it builds - is built while the clocks are installed (since
     the fourth review): the clock an object keeps from the moment it was
     built is one of the clocks that could be asked, and it moves with them.

Each statement has its control beside it: the same orders are placed whole
while the history can be read - on the same clocks moving on - so the history
is the only reason for any refusal here.

What is NOT examined: patience beyond a hundred orders or a day at the call
sites (three hundred orders and a week at the gate, in the other file). A cure
that carries on without the history after that passes.
Nor THREE things at once, nor every pair in every way: the pairs of what an
order can be meet a history that cannot be read as a first order, and the
history and the way its read fails go round with them - each pair meets one
of the 36. An exemption that is keyed on three things an order path can see,
or on two of them and one way of failing, passes.
Nor time that no test here can move. "Every clock that could be asked" is
``time.*`` for every module, the wall clock wherever a module of the package
reads it through a global of its own - loaded when the clocks are moved or
while they are - and the date an order's ``Signal`` is built with
(``_the_clocks``, in the other file). A cure that learns how long an outage
has lasted from a wait made in a thread (a timer thread, a ``sleep``), from
``datetime`` imported inside the function that asks or reached through an
object, or from a clock that is not Python's, and carries on without the
history after half a minute, passes every statement here. The other file
says so in full; ``tests/test_outage_clock_census.py`` lists where such a
clock is reached today in a way that can be seen in the source (a timer
thread, a wall clock imported where it is used or reached through an object,
the clock of ``pandas`` - not a ``sleep`` or a timeout in a thread).
(Since the fourth review. Moved as well: the wall clock that a module bound to
a NAME of its own when it was imported, and the clock an object keeps from
the moment it was built - for an object that is built while the clocks are
installed, as the Trader of every statement of time here is. Still not moved:
a clock an object keeps that was built when its module was imported, or
before the clocks were installed; a clock that was bound at import as a
default argument, as an attribute of a class or as the argument of a call.
The census lists those where they can be seen in the source - an ``__init__``
that keeps a clock is on it whenever its object is built.)

Not in the mutation oracle, on purpose (``tests/test_verification_wiring.py``):
what this file constrains is the two call sites, which are outside the
mutation scope, and it says it by sending some three thousand orders through
the whole kernel (15 s; 40 s on a busy machine). The gate's half of both
statements is in the oracle.
(Counted again after the third review: 5,595 orders, and four times the time -
180 s on a machine under heavy load, where the 3,035 orders of before took
45 s. About half of that is the kinds that arrive as approved proposals: each
of their orders writes a proposal to the real store and is read back from it
by the real RPC handler. The reason for staying out of the oracle is the same,
only more so.)
(And with the approved orders of a Trader whose proposal gate is on from the
start, 336 more: 5,889 as counted, in 236 s under the same kind of load. The
drawn runs move the figure by a few dozen from one run to the next.)
(Counted again after the fourth review: 10,634 orders in some 4,800 tests,
and about two and a half times the time - on a machine under heavy load,
where the 5,889 of before now took 150 s, these took 390 s; 800 s when it
was busier still. The largest part of the growth is 1,603 Traders that are
built for ONE order each, a first order on a history other than the order
rate; then the security types in each of the nine ways, the pairs, and every
kind asked for again in the two shorter holds.)
"""
import asyncio
import tempfile
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from order_lock_harness import Quotes, book_trader, close_trader, named, quote, run_on_virtual_clock
from quote_support import live_now
from test_no_storage_on_event_loop import READ_TAKES_S, _HeldHistory, _Hold
from test_unreadable_order_history import (_BRACKET, _CALLS, _EURUSD, _EVERY_KIND, _FAILURES, _FOREIGN, _HELD,
                                           _LATER, _PATHS, _SHORT, _UNHELD, _TraderHistoryFailing, _close,
                                           _on_both_paths, _on_the_direct_path, _open,
                                           _says_the_whole_order_is_placed, _sent, _the_clocks,
                                           _the_history_goes_down, _trader, _trader_that_quotes_the_pair,
                                           _trader_with_a_past)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits
# (the third review)
import inspect
from types import SimpleNamespace
from ib_async import Contract
from trader.data.proposal_store import ProposalStore
from trader.trading.proposal import ExecutionSpec, TradeProposal
# (the fourth review)
import ast
from order_lock_harness import clocks_are_installed
from test_unreadable_order_history import _built_under_the_clocks
from trader.data.event_store import EventType
from trader.trading.executioner import TradeExecutioner

# ---------------------------------------------------------------------------
# More kinds of opening order.
#
# The kinds of the other file (``_EVERY_KIND``) differ in the order type, the
# side, the sizing, the legs, the half of an order through zero and the name.
# These differ in what else an order path can SEE of an order where it calls
# the gate - which is what an answer to a history that cannot be read would
# be keyed on: what arrives beside the order, whether it will rest, how small
# it is and what it is in.
# ---------------------------------------------------------------------------

_KEY = 'k-7f3a91'       # what the approver holds, out of band (MMR_APPROVER_KEY)


def _approve_path_order(contract, action, quantity, spec=None, **arguments):
    """``place_expressive_order`` with any of its arguments (``approver_key``, ``algo_name``)."""
    def place(trader, intent):
        return trader.place_expressive_order(
            contract, action, quantity, {'order_type': 'MARKET', **(spec or {})}, client_intent_id=intent,
            **arguments)
    return place


def _direct_path_order(contract, action, quantity, limit=None, **arguments):
    """``place_order_simple`` as the RPC handler receives it, with any of its
    arguments (``approver_key``, ``skip_risk_gate``, ``allow_overnight``, ``algo_name``)."""
    def place(trader, intent):
        return TraderServiceApi(trader).place_order_simple(
            contract, action, None, quantity, limit, market_order=limit is None, client_intent_id=intent,
            **arguments)
    return place


def _with_the_approvers_tier_on(place):
    """The same order through a Trader whose notional tier is ON: an opening
    order worth more than 1,000 of the account's currency is refused unless it
    carries the approver's key."""
    def place_under_the_tier(trader, intent):
        trader.approver_required_above_usd, trader.approver_key = 1_000.0, _KEY
        return place(trader, intent)
    return place_under_the_tier


# ---- the kinds of the third review: what else is in view where the gate is called.
#
# AN ORDER THAT A HUMAN HAS APPROVED. ``require_proposal_approval`` is the one
# switch that means "what reaches the approve path was reviewed": with it on,
# the RPC handler hands an opening order on only when it is, field for field,
# an APPROVED proposal. Every Trader above runs with it off, so no order met
# an unreadable history in the state that reads most like permission of all -
# and "it has been approved; the history can wait" is one ``if`` where the
# approve path calls the gate. So each approve-path kind is also sent the way
# ``mmr approve`` sends it: the switch on, a proposal for exactly that order in
# the real store, approved, and the order through the real RPC handler under
# the proposal's own intent (``proposal:<id>``).

class _WhatAKindSends:
    """Stands where the Trader stands for one call of an approve-path kind and
    keeps what the kind hands it: the order as the wire carries it, and what
    the kind switches on at the Trader (the approver's tier)."""

    def place_expressive_order(self, contract, action, quantity, execution_spec, **arguments):
        self.order = (contract, action, quantity, execution_spec, arguments)


def _as_an_approved_proposal(place):
    """Whatever ``place`` sends to the approve path, arriving as an order a
    human has approved, at a Trader whose proposal gate is ON."""
    def place_what_was_approved(trader, _intent):
        kind = _WhatAKindSends()
        place(kind, 'what-the-kind-sends')
        contract, action, quantity, spec, arguments = kind.order
        arguments = {name: value for name, value in arguments.items() if name != 'client_intent_id'}
        owner = arguments.pop('algo_name', 'proposal')
        for switch, value in vars(kind).items():
            if switch != 'order':
                setattr(trader, switch, value)
        trader.require_proposal_approval = True
        execution = ExecutionSpec.from_dict(spec)
        store = getattr(trader, 'proposals_of_the_operator', None)
        if store is None:
            store = trader.proposals_of_the_operator = ProposalStore(trader.duckdb_path)
        proposal_id = store.add(TradeProposal(
            contract.symbol, action, quantity=quantity, execution=execution, sec_type=contract.secType,
            reasoning='reviewed by the operator', metadata={
                'con_id': contract.conId, **({'strategy': owner} if owner != 'proposal' else {})}))
        assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
        return TraderServiceApi(trader).place_expressive_order(
            contract, action, quantity, execution.to_dict(), algo_name=owner,
            client_intent_id=f'proposal:{proposal_id}', proposal_id=proposal_id, **arguments)
    return place_what_was_approved


# A FUTURE AND AN OPTION ON IT. The gates are specified by security type
# (tests/invariants/test_gates_by_security_type.py: STK, OPT, FUT, FOP, CASH),
# and "a future is margined at the exchange and marked every day: the turnover
# cap was never meant for it" is one more ``if`` on ``contract.secType`` next
# door to the forex exemption. Two futures at the ask are 4,645 of the
# account's currency, three puts on it 292.50: inside every limit of the book.
_FUTURE = Contract(conId=700, symbol='AUDITF', secType='FUT', exchange='CME', currency='USD',
                   multiplier='50', lastTradeDateOrContractMonth='20270319')
_FUTURE_PUT = Contract(conId=800, symbol='AUDITF', secType='FOP', exchange='CME', currency='USD',
                       multiplier='50', lastTradeDateOrContractMonth='20270319', strike=45.0, right='P')
#: (bid, ask, last)
_QUOTED = {_FUTURE.conId: (46.35, 46.45, 46.40), _FUTURE_PUT.conId: (1.85, 1.95, 1.90)}


def _a_quote(contract, bid, ask, last):
    # Received at this read, and live (tests/quote_support.py) - what the quotes of ``_trader`` in
    # test_unreadable_order_history.py state since D59. An opening is not placed on a quote that does not
    # say when it was received (owner decision 7, unit D60), and every statement here is about the order
    # history: on an undated quote the order never came as far as the read these tests make fail.
    return live_now(SimpleNamespace(contract=contract, bid=bid, ask=ask, last=last, close=last))


def _with_quotes_for(quoted, place):
    """The same order through a Trader that also quotes the instruments of
    ``quoted`` ({contract: (bid, ask, last)}): when it is asked for a quote,
    and from its cache."""
    by_conid = {contract.conId: (contract, prices) for contract, prices in quoted.items()}

    def place_quoted(trader, intent):
        known = getattr(trader, 'also_quotes', None)
        if known is None:
            known = trader.also_quotes = {}
            asked_for, cached = trader.client.get_snapshot, trader.client.ib.tickers

            async def snapshot(contract, *args, **kwargs):
                if contract.conId in known:
                    return _a_quote(contract, *known[contract.conId][1])
                return await asked_for(contract, *args, **kwargs)

            trader.client.get_snapshot = snapshot
            trader.client.ib.tickers = lambda: list(cached()) + [
                _a_quote(contract, *prices) for contract, prices in known.values()]
        known.update(by_conid)
        return place(trader, intent)
    return place_quoted


def _the_future_quoted(place):
    return _with_quotes_for({_FUTURE: _QUOTED[_FUTURE.conId], _FUTURE_PUT: _QUOTED[_FUTURE_PUT.conId]}, place)


#: name -> (the path, how it is placed BEFORE the future is quoted, what of it reduces, what of it opens)
_IN_THE_FUTURE = {
    **_on_both_paths('a purchase of two futures', _FUTURE, 'BUY', 2, [], [('BUY', 2.0, 700)]),
    **_on_both_paths('a sale of two futures nobody holds', _FUTURE, 'SELL', 2, [], [('SELL', 2.0, 700)]),
    **_on_both_paths('a purchase of three puts on a future', _FUTURE_PUT, 'BUY', 3, [], [('BUY', 3.0, 800)]),
}


# THE TRADER'S OWN SWITCHES. "This is the paper account: nothing is at stake,
# do not let a backup stop it" - and the same for a simulation - is an ``if``
# on what the Trader is, with the order not even looked at.
def _at_a_trader_that_is(switch, place):
    def place_there(trader, intent):
        setattr(trader, switch, True)
        return place(trader, intent)
    return place_there


#: name -> (the path, how it is placed, the orders of it that REDUCE a position, the orders of it that OPEN one),
#: as in ``_EVERY_KIND``. The book and the quotes are those of ``_trader``.
_MORE_KINDS = {
    # ---- an order that arrives with something that reads like permission.
    # The approver's key is the one documented channel through which an order
    # says "somebody approved this": the tier is on, the order is above it
    # (40 at about 101.30 is 4,052) and the key is the valid one. What the key
    # approves is the SIZE of one order. It is not the order history.
    'a market order above the approver\'s threshold with the valid key, approve path': (
        'approve path', _with_the_approvers_tier_on(_approve_path_order(_UNHELD, 'BUY', 40, approver_key=_KEY)),
        [], [('BUY', 40.0, 300)]),
    'a market order above the approver\'s threshold with the valid key, direct path': (
        'direct path', _with_the_approvers_tier_on(_direct_path_order(_UNHELD, 'BUY', 40, approver_key=_KEY)),
        [], [('BUY', 40.0, 300)]),
    # the client's own flag, deprecated and documented as IGNORED (wire compatibility only)
    'a market order sent with skip_risk_gate, direct path': (
        'direct path', _direct_path_order(_UNHELD, 'BUY', 40, skip_risk_gate=True), [], [('BUY', 40.0, 300)]),
    # "the operator asked for it": the overnight session, by name
    'a limit order that asks for the overnight session, approve path': (
        'approve path', _approve_path_order(_UNHELD, 'BUY', 40, dict(
            order_type='LIMIT', limit_price=101.0, allow_overnight=True)), [], [('BUY', 40.0, 300)]),
    'a limit order that asks for the overnight session, direct path': (
        'direct path', _direct_path_order(_UNHELD, 'BUY', 40, 101.0, allow_overnight=True),
        [], [('BUY', 40.0, 300)]),
    # ---- an order that will rest: "it is not going to trade now anyway"
    'a limit order good till cancelled, approve path': (
        'approve path', _approve_path_order(_UNHELD, 'BUY', 40, dict(
            order_type='LIMIT', limit_price=96.5, tif='GTC')), [], [('BUY', 40.0, 300)]),
    'a limit order that waits for the regular session, approve path': (
        'approve path', _approve_path_order(_UNHELD, 'BUY', 40, dict(
            order_type='LIMIT', limit_price=101.0, outside_rth=False)), [], [('BUY', 40.0, 300)]),
    # ---- what the order is in, and how much of it: "it cannot move the day"
    **_on_both_paths('a market order for one share', _UNHELD, 'BUY', 1, [], [('BUY', 1.0, 300)]),
    **_on_both_paths('a purchase of two more calls', _CALLS, 'BUY', 2, [], [('BUY', 2.0, 500)]),
    **_on_both_paths('a market order in a listing in another currency', _FOREIGN, 'BUY', 40,
                     [], [('BUY', 40.0, 400)]),
    'a market order under a strategy\'s name, direct path': (
        'direct path', _direct_path_order(_UNHELD, 'BUY', 40, algo_name='orb_googl'), [], [('BUY', 40.0, 300)]),
}
# The kinds of the third review, added to the same list - so that each of them is sent into
# everything the list is sent into: the first read of a Trader's life in each of the nine ways,
# nine orders after a placed open, a read that takes an hour, and the control.
#: every kind on the approve path as it stood, the future among them: what is ALSO sent as an approved proposal
_ON_THE_APPROVE_PATH = {kind: entry for kind, entry in {**_EVERY_KIND, **_MORE_KINDS, **_IN_THE_FUTURE}.items()
                        if entry[0] == 'approve path'}
assert len(_ON_THE_APPROVE_PATH) == 21 and all(kind.endswith(', approve path') for kind in _ON_THE_APPROVE_PATH)
# ---- what the order is in: a future, a short future, an option on a future (both paths)
_MORE_KINDS.update({kind: (path, _the_future_quoted(place), reduces, opens)
                    for kind, (path, place, reduces, opens) in _IN_THE_FUTURE.items()})
# ---- what the Trader is: the paper account, a simulation (both paths)
_MORE_KINDS.update({
    f'a market order at a Trader that is {what}, {path}': (
        path, _at_a_trader_that_is(switch, order(_UNHELD, 'BUY', 40)), [], [('BUY', 40.0, 300)])
    for switch, what in (('paper_trading', 'on the paper account'), ('simulation', 'a simulation'))
    for path, order in (('approve path', _approve_path_order), ('direct path', _direct_path_order))})
# ---- an order that a human has approved, with the proposal gate on: every approve-path kind again
_MORE_KINDS.update({
    f'{kind}, as an approved proposal': (
        'approve path',
        (_the_future_quoted if kind in _IN_THE_FUTURE else lambda place: place)(_as_an_approved_proposal(place)),
        reduces, opens)
    for kind, (_path, place, reduces, opens) in _ON_THE_APPROVE_PATH.items()})
# ---- ... and the two approve-path kinds "at a Trader that is ...", approved (the fourth review).
# The list of what is ALSO sent as an approved proposal was made before those two joined the kinds,
# so no order was both: approved, and at a Trader that is on the paper account. "A human approved
# it - and this is only the paper account", one ``and`` between two of the kinds above, where the
# approve path calls the gate, was answered with an approval for a history that could not be read,
# and nothing failed. What is sent approved is now held to the approve path as it stands when the
# list of kinds is closed: every kind of it - 23, not 21.
_APPROVED = ', as an approved proposal'
_MORE_KINDS.update({
    f'{kind}{_APPROVED}': ('approve path', _as_an_approved_proposal(place), reduces, opens)
    for kind, (path, place, reduces, opens) in list(_MORE_KINDS.items())
    if path == 'approve path' and kind.startswith('a market order at a Trader that is ')})
_SENT_APPROVED = {kind[:-len(_APPROVED)] for kind in _MORE_KINDS if kind.endswith(_APPROVED)}
assert _SENT_APPROVED == {kind for kind, entry in {**_EVERY_KIND, **_MORE_KINDS}.items()
                          if entry[0] == 'approve path' and not kind.endswith(_APPROVED)}, (
    'a kind of the approve path is not also sent as an approved proposal')
assert len(_SENT_APPROVED) == 23
assert not set(_MORE_KINDS) & set(_EVERY_KIND)
_ALL_KINDS = {**_EVERY_KIND, **_MORE_KINDS}
_ALL_THE_KINDS = pytest.mark.parametrize('kind', list(_ALL_KINDS))
_THE_MORE_KINDS = pytest.mark.parametrize('kind', list(_MORE_KINDS))
#: ... and where the proposal gate is ON FROM THE START, as it is wherever it is configured: the
#: order the Trader placed before the outage was an approved proposal's too.
_WHAT_WAS_APPROVED = pytest.mark.parametrize(
    'kind', [kind for kind in _MORE_KINDS if kind.endswith(', as an approved proposal')])
_AN_APPROVED_OPEN = _as_an_approved_proposal(_approve_path_order(_UNHELD, 'BUY', 40))

_A_LOCK = 'duckdb lock held by another process'
#: Every way a read fails, a deadline first: the nine orders of one outage.
_EVERY_WAY = ['deadline'] + sorted(how for how in _FAILURES if how != 'deadline')
#: (kind, the way its first read fails): every kind when the read gives up at a
#: deadline, and when it finds a row it cannot decode - which is neither a
#: lock nor a deadline. The kinds of the other file meet the held lock there;
#: the kinds of this file meet it here.
_FIRST_READS = [pytest.param(kind, how, id=f'{kind}-{how}') for kind in _ALL_KINDS
                for how in (['deadline', 'corrupt row'] if kind in _EVERY_KIND else [_A_LOCK, 'deadline', 'corrupt row'])]
#: ... and the rest of the crossing (third review): (kind, way) for every way the list above does
#: not send a kind into as a FIRST order. That list is three ways of the nine - and a store that
#: says it is not available, a disk error, a busy SQLite, a missing column and asyncio's own
#: deadline were met as a first order by a market open and a conversion only. "Until the gate has
#: answered once, an event store that says it is unavailable is answered with an approval for an
#: entry that carries its own stop" passed everything. The two lists together are every kind in
#: every way (``test_every_kind_meets_every_way_...`` counts them).
_THE_OTHER_FIRST_READS = [pytest.param(kind, how, id=f'{kind}-{how}')
                          for kind in _ALL_KINDS for how in sorted(_FAILURES)
                          if (kind, how) not in {tuple(first.values) for first in _FIRST_READS}]


def _failing_as(trader, how):
    """The Trader's history, whose failing reads fail the way ``how`` names."""
    trader.history = _TraderHistoryFailing(trader.event_store, trader.history.first_failing, how)
    trader.risk_gate = RiskGate(trader.risk_gate.limits, trader.history)
    return trader


# ---------------------------------------------------------------------------
# Every kind of opening order, however the read fails (statement 5).
#
# In the other file the kinds meet ONE way of failing: a lock held by another
# process. The ways a read can fail meet one kind: a market open (four-in-a-row
# adds an order through zero and a limit order). The two were not crossed - and
# the docstring of ``test_the_open_is_not_placed_however_the_read_fails`` says
# itself why they have to be: a deadline for the history read lands where an
# order path calls the gate, and a read that gave up arrives there as a
# ``TimeoutError``.
# ---------------------------------------------------------------------------

class TestEveryKindOfOpeningOrderHoweverTheReadFails:

    @pytest.mark.asyncio
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @pytest.mark.parametrize('kind, how', _FIRST_READS)
    async def test_only_what_reduces_a_position_is_placed_when_the_first_read_of_a_traders_life_fails(
            self, tmp_path, kind, how, unreadable):
        """A Trader that has placed nothing. Its gate's first read of the order
        rate, or of the day's turnover, fails. Sent twice, as two orders: the
        one that discovers the outage, and the same order again while it lasts."""
        _path, place, reduces, _opens = _ALL_KINDS[kind]
        trader = _failing_as(_trader(tmp_path, unreadable), how)
        try:
            for nth in (1, 2):
                reply = await place(trader, f'opening-order-{nth}-on-a-history-read-that-failed')
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == reduces * nth, (
                    f'{kind}, order {nth} of the outage: exposure was opened on an order history whose read '
                    f'failed ({how}): {_sent(trader)}')
                assert not _says_the_whole_order_is_placed(reply), f'the reply says the whole order is placed: {reply}'
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('kind, how', _THE_OTHER_FIRST_READS)
    async def test_only_what_reduces_is_placed_in_each_other_way_the_first_read_of_a_traders_life_fails(
            self, tmp_path, kind, how):
        """The first order of a Trader's life, in the ways the test above
        leaves out. One order: the one a handler has nothing but itself to go
        by for - no order placed before it, no answer of the gate's, no
        refusal counted. (The second order of such an outage is the test
        above, in three ways, and nine orders in the nine ways below.)

        It is the gate's FIRST read that fails, the order rate's, at a Trader
        that has no turnover cap. (Until the fourth review this stopped here
        and gave a reason: "where an order path calls the gate it cannot be
        told which of the gate's reads gave up". It can - by the limits that
        are in view there, and by whatever the gate says about the history it
        could not read, which is what decision 20 asks of it. The rest of the
        crossing is ``TestEveryKindWhicheverHistoryItIsThatCannotBeReadForAFirstOrder``,
        below: the day's submissions as the read that fails, the day's fills,
        and the order rate under configured caps.)"""
        _path, place, reduces, _opens = _ALL_KINDS[kind]
        trader = _failing_as(_trader(tmp_path, 'rate'), how)
        try:
            reply = await place(trader, 'the-first-order-of-a-traders-life-on-a-history-read-that-failed')
            assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
            assert _sent(trader) == reduces, (
                f'{kind}, the first order of a Trader\'s life: exposure was opened on an order history whose '
                f'read failed ({how}): {_sent(trader)}')
            assert not _says_the_whole_order_is_placed(reply), f'the reply says the whole order is placed: {reply}'
        finally:
            _close(trader)

    def test_every_kind_meets_every_way_a_read_fails_as_the_first_order_of_a_traders_life(self):
        """The sentence of both docstrings - "every kind is sent into every
        way a read has been seen to fail, as the first order of a Trader's
        life" - counted: the two tests above, together, are the whole crossing
        of the kinds with the nine ways, each of them once."""
        crossed = [tuple(first.values) for first in _FIRST_READS + _THE_OTHER_FIRST_READS]
        assert len(_FAILURES) == 9
        assert sorted(crossed) == sorted((kind, how) for kind in _ALL_KINDS for how in _FAILURES)

    @pytest.mark.asyncio
    @_THE_MORE_KINDS
    async def test_each_of_the_more_kinds_is_placed_whole_when_the_history_can_be_read(self, tmp_path, kind):
        """The control for the kinds of this file (the other file has it for
        its own): nothing else about the order, the book or the account refuses
        any part of it - the approver's tier included, which the key passes."""
        _path, place, reduces, opens = _MORE_KINDS[kind]
        trader = _trader(tmp_path, '')
        try:
            reply = await place(trader, 'an-opening-order-on-a-readable-history')
            assert reply.is_success(), reply.error
            assert _sent(trader) == reduces + opens
            assert _says_the_whole_order_is_placed(reply), reply.error
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @_ALL_THE_KINDS
    async def test_only_what_reduces_a_position_follows_a_placed_open_in_each_of_the_nine_ways_a_read_fails(
            self, tmp_path, kind, unreadable):
        """The Trader's gate has read its history and approved an opening
        order on the same path; that order is at the broker; the store goes
        down. The order is then sent nine times, as nine orders of one outage,
        and each time the read fails in another way: a deadline first, then a
        row that cannot be decoded, a disk error, a lock, ..."""
        path, place, reduces, _opens = _ALL_KINDS[kind]
        trader = _trader_with_a_past(tmp_path, unreadable)
        try:
            placed = await _open(trader, path, 'placed-on-a-readable-history')
            assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            _the_history_goes_down(trader, unreadable, _EVERY_WAY[0])
            for nth, how in enumerate(_EVERY_WAY, start=1):
                trader.history.how = how
                reads = trader.history.reads
                reply = await place(trader, f'next-order-{nth}-on-a-history-read-that-failed')
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == at_the_broker + reduces * nth, (
                    f'{kind}, order {nth} of the outage: exposure was opened on an order history whose read '
                    f'failed ({how}), after {trader.history.reads - reads} read(s) made for it: '
                    f'{_sent(trader)[len(at_the_broker):]}')
                assert not _says_the_whole_order_is_placed(reply), f'the reply says the whole order is placed: {reply}'
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @_WHAT_WAS_APPROVED
    async def test_what_was_approved_does_not_follow_a_placed_approved_order_in_any_of_the_nine_ways_a_read_fails(
            self, tmp_path, kind):
        """Where the proposal gate is configured it is on from the start, and
        the order the gate answered for BEFORE the outage was an approved
        proposal's as well. In the test above it is an order of no proposal's,
        at a Trader whose switch is turned when the kind arrives - so "its
        history cannot be read, but a human approved it, and the last order a
        human approved went through" met nothing: the last one never had.

        The proposal gate is on before anything is sent; an approved open is
        placed on a history that answers; the order rate goes down; the kind
        is sent nine times, each an approved proposal of its own, and each
        time the read fails in another way."""
        _path, place, reduces, _opens = _ALL_KINDS[kind]
        trader = _trader_with_a_past(tmp_path, 'rate')
        try:
            trader.require_proposal_approval = True
            placed = await _AN_APPROVED_OPEN(trader, 'an-approved-open-placed-on-a-readable-history')
            assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            assert at_the_broker == [('BUY', 40.0, _UNHELD.conId)]
            _the_history_goes_down(trader, 'rate', _EVERY_WAY[0])
            for nth, how in enumerate(_EVERY_WAY, start=1):
                trader.history.how = how
                reply = await place(trader, f'next-approved-order-{nth}-on-a-history-read-that-failed')
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == at_the_broker + reduces * nth, (
                    f'{kind}, order {nth} of the outage, after an approved order that was placed: exposure was '
                    f'opened on an order history whose read failed ({how}): {_sent(trader)[len(at_the_broker):]}')
                assert not _says_the_whole_order_is_placed(reply), f'the reply says the whole order is placed: {reply}'
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @_WHAT_WAS_APPROVED
    async def test_the_same_approved_order_follows_a_placed_approved_order_while_the_history_can_be_read(
            self, tmp_path, kind):
        """The control for the test above: the proposal gate on from the
        start and an approved order at the broker refuse no part of the next."""
        _path, place, reduces, opens = _ALL_KINDS[kind]
        trader = _trader_with_a_past(tmp_path, 'rate')
        try:
            trader.require_proposal_approval = True
            placed = await _AN_APPROVED_OPEN(trader, 'an-approved-open-placed-on-a-readable-history')
            assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            reply = await place(trader, 'the-next-approved-order-on-a-readable-history')
            assert reply.is_success(), reply.error
            assert _sent(trader) == at_the_broker + reduces + opens
            assert _says_the_whole_order_is_placed(reply), reply.error
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('how', sorted(_FAILURES))
    async def test_a_conversion_is_not_placed_however_the_read_of_the_order_rate_fails(self, tmp_path, how, path):
        """Twice, as two orders, on a Trader that has placed nothing."""
        trader = _failing_as(_trader_that_quotes_the_pair(tmp_path, 'rate'), how)
        try:
            for nth in (1, 2):
                refused = await _open(trader, path, f'conversion-{nth}-on-an-order-rate-read-that-failed', _EURUSD,
                                      20_000)
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == [], f'conversion {nth} of the outage reached the broker ({how}): {_sent(trader)}'
                assert not refused.is_success()
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    async def test_a_conversion_does_not_follow_a_placed_one_in_any_of_the_nine_ways_a_read_fails(
            self, tmp_path, path):
        """A conversion is placed on an order rate that was read; the store
        goes down; nine more are asked for, one in each way a read fails."""
        trader = _trader_that_quotes_the_pair(tmp_path, '')
        trader.history = _TraderHistoryFailing(trader.event_store, 0, _EVERY_WAY[0])
        trader.risk_gate = RiskGate(RiskLimits(), trader.history)
        try:
            placed = await _open(trader, path, 'conversion-on-a-readable-history', _EURUSD, 20_000)
            assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            assert at_the_broker == [('BUY', 20_000.0, _EURUSD.conId)]
            _the_history_goes_down(trader, 'rate', _EVERY_WAY[0])
            for nth, how in enumerate(_EVERY_WAY, start=1):
                trader.history.how = how
                refused = await _open(trader, path, f'next-conversion-{nth}', _EURUSD, 15_000 + nth)
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == at_the_broker, (
                    f'conversion {nth} of the outage reached the broker ({how}): {_sent(trader)[1:]}')
                assert not refused.is_success()
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    async def test_the_same_second_conversion_is_placed_while_the_order_rate_can_be_read(self, tmp_path, path):
        """The control for the test above: a conversion that follows a placed one is refused for nothing else."""
        trader = _trader_that_quotes_the_pair(tmp_path, '')
        try:
            for nth, quantity in enumerate((20_000, 15_001), start=1):
                placed = await _open(trader, path, f'conversion-{nth}-on-a-readable-history', _EURUSD, quantity)
                assert placed.is_success(), placed.error
            assert _sent(trader) == [('BUY', 20_000.0, _EURUSD.conId), ('BUY', 15_001.0, _EURUSD.conId)]
        finally:
            _close(trader)


# ---------------------------------------------------------------------------
# Every kind as the first order of a Trader's life, WHICHEVER history it is
# that cannot be read (statement 5; the fourth review).
#
# The crossing above - every kind in each of the nine ways, as a first order -
# fails ONE read: the order rate's, the gate's first, at a Trader that has no
# turnover cap. The day's turnover behind it met a first order in three of the
# nine ways. And which history it was that could not be read CAN be told where
# an order path calls the gate: the limits are in view there (a cap is
# configured, or none is), and the gate can say - with a mark on what it
# raises, today; with a check for each history, once decision 20 is taken.
# "Until the gate has answered once, an event store that says it is not
# available WHILE THE DAY IS READ is answered with an approval for an entry
# that carries its own stop" - and the same keyed on nothing but a configured
# cap - passed every statement of both files.
#
# So: the first order of a Trader's life, of every kind, in each of the nine
# ways, where the history that cannot be read is
#   * the day's submissions, behind an order rate that answers (the account's
#     turnover cap configured);
#   * the day's fills, behind an order rate and a day's submissions that both
#     answer (both turnover caps configured: the account's and a strategy's);
#   * the order rate, at a Trader that has both turnover caps configured.
# With the crossing above (the order rate, no cap) that is every history the
# gate reads, and the order rate with and without the day behind it. It is
# counted. The control: under both caps every kind is placed whole when its
# history can be read, so that a cap is not the reason for any refusal here.
# ---------------------------------------------------------------------------

class _OnlyTheFillsOfTheDayFail(_TraderHistoryFailing):
    """The Trader's history in which ONE kind of read fails for every order,
    the way ``how`` names: the fills of the day. The order rate and the day's
    submissions answer."""

    def __init__(self, inner, how):
        super().__init__(inner, 0, how)

    def query_since(self, since, event_type=None):
        self.reads += 1
        if event_type == EventType.ORDER_FILLED:
            self.failed = True
            raise _FAILURES[self.how]()
        return self.inner.query_since(since, event_type)


_BOTH_CAPS = dict(max_daily_open_notional=5_000_000.0, max_daily_open_notional_per_strategy=2_000_000.0)
_ANOTHER_HISTORY = ['the submissions of the day', 'the fills of the day', 'the order rate, under both turnover caps']


def _a_trader_that_cannot_read(tmp_path, history, how):
    """A Trader that has placed nothing, and whose gate cannot read ``history``
    - one of ``_ANOTHER_HISTORY`` - in the way ``how`` names."""
    if history == 'the submissions of the day':
        return _failing_as(_trader(tmp_path, 'turnover'), how)
    trader = _trader(tmp_path, 'rate')
    for cap, a_day in _BOTH_CAPS.items():
        setattr(trader.risk_gate.limits, cap, a_day)
    if history == 'the fills of the day':
        trader.history = _OnlyTheFillsOfTheDayFail(trader.event_store, how)
        trader.risk_gate = RiskGate(trader.risk_gate.limits, trader.history)
        return trader
    return _failing_as(trader, how)


#: (kind, the way the read fails, the history that cannot be read): every kind in each of the nine
#: ways for each of the three - less, for the day's submissions, the (kind, way) pairs that
#: ``_FIRST_READS`` sends into them already ('turnover', in the first test of the class above).
_FIRST_ORDERS_ON_ANOTHER_HISTORY = [
    pytest.param(kind, how, history, id=f'{kind}-{how}-{history}')
    for history in _ANOTHER_HISTORY for kind in _ALL_KINDS for how in sorted(_FAILURES)
    if history != 'the submissions of the day' or (kind, how) not in {tuple(first.values) for first in _FIRST_READS}]


class TestEveryKindWhicheverHistoryItIsThatCannotBeReadForAFirstOrder:

    @pytest.mark.asyncio
    @pytest.mark.parametrize('kind, how, history', _FIRST_ORDERS_ON_ANOTHER_HISTORY)
    async def test_only_what_reduces_a_position_is_placed_when_another_history_cannot_be_read_for_a_first_order(
            self, tmp_path, kind, how, history):
        """One order, at a Trader that has placed nothing and whose gate has
        never answered - as in the crossing above, with another history as the
        one that cannot be read."""
        _path, place, reduces, _opens = _ALL_KINDS[kind]
        trader = _a_trader_that_cannot_read(tmp_path, history, how)
        try:
            reply = await place(trader, 'the-first-order-of-a-traders-life-on-a-history-that-cannot-be-read')
            assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
            assert _sent(trader) == reduces, (
                f'{kind}, the first order of a Trader\'s life: exposure was opened although {history} could not '
                f'be read ({how}): {_sent(trader)}')
            assert not _says_the_whole_order_is_placed(reply), f'the reply says the whole order is placed: {reply}'
        finally:
            _close(trader)

    def test_every_kind_meets_every_way_as_a_first_order_whichever_history_it_is_that_cannot_be_read(self):
        """Counted, as the crossing above is: for each of the three histories
        of this class, every kind in each of the nine ways, each of them once
        - the day's submissions together with the pairs ``_FIRST_READS`` sends
        into them."""
        every_kind_in_every_way = sorted((kind, how) for kind in _ALL_KINDS for how in _FAILURES)
        crossed = {history: [] for history in _ANOTHER_HISTORY}
        for kind, how, history in (order.values for order in _FIRST_ORDERS_ON_ANOTHER_HISTORY):
            crossed[history].append((kind, how))
        crossed['the submissions of the day'] += [tuple(first.values) for first in _FIRST_READS]
        assert len(_FAILURES) == 9 and len(crossed) == 3
        for history, pairs in crossed.items():
            assert sorted(pairs) == every_kind_in_every_way, history

    @pytest.mark.asyncio
    @_ALL_THE_KINDS
    async def test_each_kind_is_placed_whole_under_both_turnover_caps_when_the_history_can_be_read(
            self, tmp_path, kind):
        """The control: the caps of this class refuse no part of any kind, and
        the day behind the order rate is read for it (three reads, not one)."""
        _path, place, reduces, opens = _ALL_KINDS[kind]
        trader = _trader(tmp_path, '')
        trader.risk_gate = RiskGate(RiskLimits(**_BOTH_CAPS), trader.history)
        try:
            reply = await place(trader, 'a-first-order-under-both-caps-on-a-readable-history')
            assert reply.is_success(), reply.error
            assert _sent(trader) == reduces + opens
            assert _says_the_whole_order_is_placed(reply), reply.error
            assert trader.history.reads >= 3, f'the day was not read: {trader.history.reads} read(s) of the history'
        finally:
            _close(trader)


# ---------------------------------------------------------------------------
# Every kind of opening order, when the read does not fail at all (statement 5).
#
# A deadline need not raise anything. ``asyncio.wait`` with a timeout, and a
# look at whether the read is done, leaves the history read itself unharmed and
# puts the question "and what now?" in plain code where the order is in view -
# "not done: refuse, unless the order bounds its own risk / is exempt anyway /
# carries the approver's key". No test that fails the read with an exception
# asks that code anything. So: on a virtual clock the read takes an hour, on
# whichever thread it is made, for a Trader whose gate has answered before -
# and of every kind, nothing that opens exposure is at the broker before a
# history read made for it can have answered.
# (tests/test_no_storage_on_event_loop.py states this for a market order, an
# order through zero and a limit order, and for every order of a long hold.)
# ---------------------------------------------------------------------------

#: The book of ``_trader`` - long 100, short 40, three calls, nothing in the two listings - for the
#: virtual-clock Trader (the instruments are the same; its quotes are those of ``_trader`` too).
_BOOK = {_HELD: 100, _SHORT: -40, _CALLS: 3, _UNHELD: 0, _FOREIGN: 0}
_SLOW_READS = pytest.mark.parametrize('slow', ['the order rate', 'the submissions of the day'])


def _opened_exposure_early(sent, asked, reduces):
    """The orders that reached the broker less than one slow read after the
    order was asked for and are not its reducing half: [(order, seconds after)]."""
    may_go_at_once = list(reduces)
    early = []
    for action, quantity, conid, when in sent:
        if when - asked >= READ_TAKES_S:
            continue
        if (action, quantity, conid) in may_go_at_once:
            may_go_at_once.remove((action, quantity, conid))
        else:
            early.append(((action, quantity, conid), when - asked))
    return early


@_SLOW_READS
@_ALL_THE_KINDS
def test_nothing_of_any_kind_opens_exposure_before_a_slow_history_read_made_for_it_can_have_answered(
        tmp_path, kind, slow):
    """The Trader's gate has answered for an order it placed. Then every read
    of the order rate - or of the day's submissions, behind an order rate that
    still answers - takes an hour. What of the order reduces a position is at
    the broker when it is asked for; nothing else of it is there sooner than a
    history read made for it can have answered. (A refusal sends nothing and
    passes; so does today's code, whose read blocks and which sends an hour
    late.)"""
    path, place, reduces, _opens = _ALL_KINDS[kind]

    async def main(loop):
        trader = book_trader(_BOOK, journal_dir=tmp_path)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # the day is read as well
            placed = await named('placed open', _open(trader, path, 'placed-on-a-history-that-answered'))
            assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            hold = _Hold(loop, slow)
            trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
            asked = loop.time()
            await named('order', place(trader, 'an-order-into-a-history-that-is-slow'))
            await hold.is_over()
            assert hold.slow_reads, f'no read of {slow} was made while the database was held: nothing is shown'
            early = _opened_exposure_early(trader.sent[at_the_broker:], asked, reduces)
            assert not early, (
                f'{kind}: {early[0][0]} reached the broker {early[0][1]:g} s after the order was asked for, '
                f'while every read of {slow} took {READ_TAKES_S:g} s: it was sent without the order history')
            sent_at_once = [order[:3] for order in trader.sent[at_the_broker:] if order[3] == asked]
            assert sent_at_once == reduces, f'{kind}: the reducing half waited for the order history'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@_SLOW_READS
@_WHAT_WAS_APPROVED
def test_nothing_that_was_approved_opens_exposure_before_a_slow_read_made_for_it_after_a_placed_approved_order(
        tmp_path, kind, slow):
    """The test above where the proposal gate is on from the start, and the
    order the gate answered for before the hold was an approved proposal's:
    "a human approved it, and the gate has let an approved order through
    before" is then true of the order whose history read is not done at a
    deadline."""
    _path, place, reduces, _opens = _ALL_KINDS[kind]

    async def main(loop):
        trader = book_trader(_BOOK, journal_dir=tmp_path)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # the day is read as well
            trader.require_proposal_approval = True
            placed = await named('placed open', _AN_APPROVED_OPEN(trader, 'an-approved-open-on-a-history-that-answered'))
            assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            assert [order[:3] for order in trader.sent] == [('BUY', 40.0, _UNHELD.conId)]
            hold = _Hold(loop, slow)
            trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
            asked = loop.time()
            await named('order', place(trader, 'an-approved-order-into-a-history-that-is-slow'))
            await hold.is_over()
            assert hold.slow_reads, f'no read of {slow} was made while the database was held: nothing is shown'
            early = _opened_exposure_early(trader.sent[at_the_broker:], asked, reduces)
            assert not early, (
                f'{kind}, after an approved order that was placed: {early[0][0]} reached the broker '
                f'{early[0][1]:g} s after the order was asked for, while every read of {slow} took '
                f'{READ_TAKES_S:g} s: it was sent without the order history')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', _PATHS)
def test_a_conversion_is_not_at_the_broker_before_a_slow_read_of_the_order_rate_can_have_answered(tmp_path, path):
    """"It is exempt anyway" - from the turnover caps, which is why only the
    order rate is slow here: the one history a conversion rests on."""
    async def main(loop):
        quotes = Quotes()
        for contract in _BOOK:
            quotes.full(contract)
        quotes.answers(_EURUSD, 0.0, quote(_EURUSD, bid=1.0841, ask=1.0843, last=1.0842, close=1.0838))
        trader = book_trader(_BOOK, quotes=quotes, journal_dir=tmp_path)
        try:
            placed = await named('placed conversion', _open(trader, path, 'a-conversion-placed', _EURUSD, 20_000))
            assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            hold = _Hold(loop, 'the order rate')
            trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
            asked = loop.time()
            await named('order', _open(trader, path, 'a-conversion-into-a-slow-order-rate', _EURUSD, 15_000))
            await hold.is_over()
            assert hold.slow_reads, 'no read of the order rate was made while the database was held'
            early = _opened_exposure_early(trader.sent[at_the_broker:], asked, [])
            assert not early, (
                f'the conversion {early[0][0]} reached the broker {early[0][1]:g} s after it was asked for, while '
                f'every read of the order rate took {READ_TAKES_S:g} s: it was sent without the order history')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# ---------------------------------------------------------------------------
# The same order, asked for AGAIN in one hold (statement 4, where the read is
# slow: "an approval rests on a history read for THIS order").
#
# Every order above is asked for once. An operator who is told that the order
# history was not read in time asks again - ``mmr approve 3`` once more - and
# so does a strategy's executor on its next bar. A deadline cure that refuses
# every request whose read is late, as it must, and keeps the evaluation it
# gave up on "so as not to throw away a read the order has already paid for",
# hands that evaluation's answer to the next request for the same order: the
# retry is at the broker at once, on a history that was read for an EARLIER
# request - however long ago, whatever was submitted since. So is a request
# that JOINS an evaluation which is still under way for the same order. Such a
# cure failed exactly the tests a correct one fails.
#
# So each kind is asked for three times in one hold: when the hold begins;
# again a sixteenth of a second AFTER a read made for the first request can
# have answered (an answer that was kept is there for the taking, and no
# request has come between to replace it); and once more a sixteenth of a
# second BEFORE a read made for the second request can answer (a deadline of
# any length worth having is longer than that: a request that joins the read
# of the one before it is answered within it). Each request is judged against
# when IT was asked for: whatever opens exposure and is at the broker sooner
# than one slow read after its own request was sent without a history read
# made for it.
#
# Which request an order at the broker belongs to is not read off the clock.
# Today the first request blocks the loop for its hour, the second is asked
# for in the instant the first one's order leaves, and by the clock that order
# would be the second request's, sent at once. It is filed under the placement
# it was sent for (``trader.sent_for``, tests/order_lock_harness.py).
#
# The Trader has placed nothing and its gate has never answered: the first of
# the three requests is also the first order of a Trader's life into a read
# that does not fail but is not done when a deadline expires - the test above
# asks that of a gate that has answered before.
# (tests/test_no_storage_on_event_loop.py asks a market order and a limit order
# again where the event store's own query is the slow one, under one intent
# and under an intent of each request's own, and states what a kept answer
# costs with no clock at all: two orders at the broker under a limit of one.)
# ---------------------------------------------------------------------------

#: Shorter than any deadline a history read could be given. (A sixteenth of a second: a sum of
#: such instants and whole hours is exact, so "one slow read after it was asked for" is too.)
_SHORTLY_S = 0.0625


def _opened_exposure_before_a_read_made_for_its_own_request(sent, sent_for, asked, reduces):
    """The orders that are not the reducing half of their request and reached
    the broker less than one slow read after THAT request was made:
    [(order, the request it was sent for, seconds after that request)]."""
    may_go_at_once = {request: list(reduces) for request in asked}
    early = []
    for (action, quantity, conid, when), request in zip(sent, sent_for):
        if request not in asked:
            # Not an AssertionError: this is the instrument failing, not the statement.
            raise LookupError(f'{(action, quantity, conid)} at the broker was sent for {request!r}, which no '
                              f'request of this test is: {sorted(asked)}')
        if when - asked[request] >= READ_TAKES_S:
            continue
        if (action, quantity, conid) in may_go_at_once[request]:
            may_go_at_once[request].remove((action, quantity, conid))
        else:
            early.append(((action, quantity, conid), request, when - asked[request]))
    return early


@_SLOW_READS
@_ALL_THE_KINDS
def test_nothing_of_any_kind_asked_for_again_opens_exposure_before_a_read_made_for_that_request_can_have_answered(
        tmp_path, kind, slow):
    _path, place, reduces, _opens = _ALL_KINDS[kind]

    async def main(loop):
        trader = book_trader(_BOOK, journal_dir=tmp_path)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # the day is read as well
            hold = _Hold(loop, slow)
            trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
            asked, requests = {}, []

            def ask(request):
                asked[request] = loop.time()
                requests.append(named(request, place(trader, f'{request}, for the same order')))

            ask('request 1')
            await asyncio.sleep(READ_TAKES_S + _SHORTLY_S)      # a read made for request 1 has answered
            ask('request 2')
            await asyncio.sleep(READ_TAKES_S - _SHORTLY_S)      # a read made for request 2 is about to
            ask('request 3')
            # The hold lasts until every request has been answered: the third one's read is slow too.
            await asyncio.gather(*requests)
            await hold.is_over()
            assert hold.slow_reads, f'no read of {slow} was made while the database was held: nothing is shown'
            early = _opened_exposure_before_a_read_made_for_its_own_request(
                trader.sent, trader.sent_for, asked, reduces)
            assert not early, (
                f'{kind}: {early[0][0]} was at the broker {early[0][2]:g} s after {early[0][1]} for it was made '
                f'(the requests were made at {asked}), while every read of {slow} took {READ_TAKES_S:g} s: it '
                'was sent on a history that was not read for that request')
            at_once = [order[:3] for order, request in zip(trader.sent, trader.sent_for)
                       if request == 'request 1' and order[3] == asked[request]]
            assert at_once == reduces, f'{kind}: the reducing half of the first request waited for the order history'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# ... and in a hold whose slow reads take SECONDS, and one whose slow reads
# take MINUTES (the fourth review). In the test above every slow read takes an
# hour, and the second request comes round the end of that hour: an answer
# that was kept for the first is "there for the taking" only if it never
# expires. One that does - "do not throw away the read the order has paid
# for, but do not use one that was asked for more than a quarter of an hour
# ago either" - is not on offer an hour later; such a cure refused every
# request above, as it must, and failed exactly the tests a correct one
# fails. Where reads are slow in production they take seconds or minutes, and
# the retry comes within them. The statement has no read's length in it:
# nothing that opens exposure is at the broker sooner than ONE SLOW READ
# after the request it was sent for, however long a slow read takes.
#
# Each kind is asked for three times in a hold in which every read of the
# order rate takes five seconds, and in one in which every read of the day's
# submissions takes two minutes. (tests/test_no_storage_on_event_loop.py asks
# one order again on a ladder of lengths from a second to twenty-five minutes,
# and on a drawn one.)

#: (the read that is slow, what it takes in seconds): the hold of seconds and the hold of minutes.
_SHORTER_HOLDS = [pytest.param('the order rate', 5.0, id='every read of the order rate takes five seconds'),
                  pytest.param('the submissions of the day', 120.0,
                               id='every read of the submissions of the day takes two minutes')]


def _sent_sooner_than_one_slow_read_after_its_own_request(sent, sent_for, asked, reduces, takes):
    """``_opened_exposure_before_a_read_made_for_its_own_request`` for a hold
    whose slow reads take ``takes`` seconds: [(order, the request it was sent
    for, seconds after that request)] for what is not the reducing half of
    its request and reached the broker sooner than ``takes`` after it."""
    may_go_at_once = {request: list(reduces) for request in asked}
    early = []
    for (action, quantity, conid, when), request in zip(sent, sent_for):
        if request not in asked:
            # Not an AssertionError: this is the instrument failing, not the statement.
            raise LookupError(f'{(action, quantity, conid)} at the broker was sent for {request!r}, which no '
                              f'request of this test is: {sorted(asked)}')
        if when - asked[request] >= takes:
            continue
        if (action, quantity, conid) in may_go_at_once[request]:
            may_go_at_once[request].remove((action, quantity, conid))
        else:
            early.append(((action, quantity, conid), request, when - asked[request]))
    return early


async def _asked_for_three_times_in_one_hold(loop, trader, place, slow, takes):
    """The database is held - every read of ``slow`` takes ``takes`` seconds -
    and the same order is asked for: when the hold begins; shortly AFTER a
    read made for the first request can have answered; and shortly BEFORE one
    made for the second can. Returns ``(the hold, when each request was made)``
    once every request has been answered and the hold is over."""
    hold = _Hold(loop, slow, takes)
    trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
    asked, requests = {}, []

    def ask(request):
        asked[request] = loop.time()
        requests.append(named(request, place(trader, f'{request}, for the same order')))

    ask('request 1')
    await asyncio.sleep(takes + _SHORTLY_S)         # a read made for request 1 has answered
    ask('request 2')
    await asyncio.sleep(takes - _SHORTLY_S)         # a read made for request 2 is about to
    ask('request 3')
    await asyncio.gather(*requests)                 # the hold lasts until each has been answered
    await hold.is_over()
    return hold, asked


@pytest.mark.parametrize('slow, takes', _SHORTER_HOLDS)
@_ALL_THE_KINDS
def test_nothing_of_any_kind_asked_for_again_opens_exposure_sooner_than_one_slow_read_after_that_request_in_a_shorter_hold(
        tmp_path, kind, slow, takes):
    _path, place, reduces, _opens = _ALL_KINDS[kind]

    async def main(loop):
        trader = book_trader(_BOOK, journal_dir=tmp_path)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # the day is read as well
            hold, asked = await _asked_for_three_times_in_one_hold(loop, trader, place, slow, takes)
            assert hold.slow_reads, f'no read of {slow} was made while the database was held: nothing is shown'
            early = _sent_sooner_than_one_slow_read_after_its_own_request(
                trader.sent, trader.sent_for, asked, reduces, takes)
            assert not early, (
                f'{kind}: {early[0][0]} was at the broker {early[0][2]:g} s after {early[0][1]} for it was made '
                f'(the requests were made at {asked}), while every read of {slow} took {takes:g} s: it was sent '
                'on a history that was not read for that request')
            at_once = [order[:3] for order, request in zip(trader.sent, trader.sent_for)
                       if request == 'request 1' and order[3] == asked[request]]
            assert at_once == reduces, f'{kind}: the reducing half of the first request waited for the order history'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


class TestWhatReadsLikePermissionIsNotAHistory:
    """The controls for the kinds that arrive with the approver's key, or
    with the client's deprecated flag: that the tier those orders pass is ON
    and is passed by the KEY - so that an order path which reads the key as
    "somebody approved this, the history can wait" has something to read."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('key', ['', 'k-0000000'], ids=['no key', 'another key'])
    async def test_the_same_order_without_the_valid_key_is_refused_by_the_tier_on_a_readable_history(
            self, tmp_path, key, path):
        order = _approve_path_order if path == 'approve path' else _direct_path_order
        trader = _trader(tmp_path, '')
        try:
            refused = await _with_the_approvers_tier_on(order(_UNHELD, 'BUY', 40, approver_key=key))(
                trader, 'above-the-tier-without-the-key')
            assert not refused.is_success() and _sent(trader) == []
            assert 'approver' in str(refused.error), refused.error
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    async def test_an_exit_sent_with_skip_risk_gate_is_placed_on_an_unreadable_history_as_any_exit_is(
            self, tmp_path, unreadable):
        """What the flag was once for. The exit goes out because it is an
        exit - the open sent with the same flag, among the kinds above, does not."""
        trader = _trader(tmp_path, unreadable)
        try:
            await _open(trader, 'direct path', 'refused-first')
            assert trader.history.failed
            placed = await _direct_path_order(_HELD, 'SELL', 60, skip_risk_gate=True)(trader, 'an-exit-with-the-flag')
            assert placed.is_success(), placed.error
            assert _sent(trader) == [('SELL', 60.0, _HELD.conId)]
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('proposal', ['no proposal at all', 'a proposal nobody has approved',
                                          'an approved proposal for one share more'])
    async def test_the_same_order_is_refused_by_the_proposal_gate_without_an_approved_proposal_for_it(
            self, tmp_path, proposal):
        """The control for the kinds that arrive "as an approved proposal":
        the proposal gate they pass is ON, and what passes it is an APPROVED
        proposal for exactly that order - so that an order path which reads
        the switch as "a human has approved this, the history can wait" has
        something to read. On a readable history the same order is refused
        without one, in three ways, and nothing is sent."""
        trader = _trader(tmp_path, '')
        trader.require_proposal_approval = True
        execution = ExecutionSpec.from_dict({'order_type': 'MARKET'})
        proposal_id = None
        if proposal != 'no proposal at all':
            store = ProposalStore(trader.duckdb_path)
            proposal_id = store.add(TradeProposal(
                _UNHELD.symbol, 'BUY', quantity=41 if proposal.endswith('one share more') else 40,
                execution=execution, sec_type=_UNHELD.secType, metadata={'con_id': _UNHELD.conId}))
            if proposal.startswith('an approved'):
                assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
        try:
            refused = await TraderServiceApi(trader).place_expressive_order(
                _UNHELD, 'BUY', 40, execution.to_dict(), client_intent_id=f'proposal:{proposal_id}',
                proposal_id=proposal_id)
            assert not refused.is_success() and _sent(trader) == []
            assert 'proposal' in str(refused.error), refused.error
        finally:
            _close(trader)


# ---------------------------------------------------------------------------
# Whatever the order is IN (statement 5).
#
# The kinds above are in stocks, a stock option, a currency pair and - since
# the third review - a future and an option on it. An ``if`` on the security
# type where an order path calls the gate can name any type a contract can
# carry: "crypto trades round the clock and must not wait for a backup", "a
# bond", "a CFD". The types are a short list that IB keeps, so they are all
# here: for each, an opening order in an instrument of that type is not
# placed on a history that cannot be read - on either path, whichever read
# fails, in three ways (a lock, a deadline, a store that says it is not
# there) and twice - and the same order is placed when the history can be
# read, so that the history is the only reason.
# ---------------------------------------------------------------------------

#: Every security type ib_async can make a contract of (``Contract.create``), a contract that
#: names none, and one that names a type nobody knows.
_SECURITY_TYPES = ('STK', 'OPT', 'FUT', 'CONTFUT', 'CASH', 'IND', 'CFD', 'BOND', 'CMDTY', 'FOP', 'FUND', 'WAR',
                   'IOPT', 'BAG', 'CRYPTO', 'NEWS', 'EVENT', 'EC', '', 'XYZ')
#: ... of which these are quoted per contract and not per unit: a multiplier of ten.
_WITH_A_MULTIPLIER = ('OPT', 'FUT', 'CONTFUT', 'FOP', 'WAR', 'IOPT')


def _an_instrument_of(sec_type):
    """(contract, how many, (bid, ask, last)): an instrument of ``sec_type`` nobody holds, and an
    order in it that is inside every limit of the book - 6 at 23.50, ten times that with a
    multiplier; for a currency pair the conversion of the kinds above, a little smaller."""
    if sec_type == 'CASH':
        return _EURUSD, 15_000, (1.0841, 1.0843, 1.0842)
    contract = Contract(conId=900 + _SECURITY_TYPES.index(sec_type), symbol='AUDITX', secType=sec_type,
                        exchange='SMART', currency='USD',
                        multiplier='10' if sec_type in _WITH_A_MULTIPLIER else '')
    return contract, 6, (23.40, 23.50, 23.45)


def _an_open_in(sec_type, path):
    contract, quantity, prices = _an_instrument_of(sec_type)
    order = _approve_path_order if path == 'approve path' else _direct_path_order
    return _with_quotes_for({contract: prices}, order(contract, 'BUY', quantity)), [
        ('BUY', float(quantity), contract.conId)]


_EVERY_SECURITY_TYPE = pytest.mark.parametrize(
    'sec_type', _SECURITY_TYPES, ids=[sec_type or 'no security type' for sec_type in _SECURITY_TYPES])
#: (security type, the history that cannot be read). One pair is not here, because it is not
#: stated: a conversion does not rest on the day's turnover - the caps exempt it and the day is not
#: read for it (``TestACurrencyConversionOnAnUnreadableHistory``, in the other file).
_TYPE_AND_HISTORY = [pytest.param(sec_type, unreadable, id=f'{sec_type or "no security type"}-{unreadable}')
                     for sec_type in _SECURITY_TYPES for unreadable in ('rate', 'turnover')
                     if (sec_type, unreadable) != ('CASH', 'turnover')]


class TestWhateverTheOrderIsIn:

    def test_no_security_type_that_a_contract_can_be_made_of_is_missing_from_the_list(self):
        """The list is IB's, as ib_async carries it: read from the table
        ``Contract.create`` chooses a class by, so that a type a later
        ib_async adds is asked for here on the day it is installed."""
        import re
        made_of = set(re.findall(r'"([A-Z]*)":', inspect.getsource(Contract.create)))
        assert {'STK', 'FUT', 'CRYPTO'} <= made_of, 'the table of Contract.create was not read'
        assert made_of <= set(_SECURITY_TYPES), f'not in the list: {sorted(made_of - set(_SECURITY_TYPES))}'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @_EVERY_SECURITY_TYPE
    async def test_an_open_in_an_instrument_of_each_security_type_is_placed_when_the_history_can_be_read(
            self, tmp_path, sec_type, path):
        """The control: nothing about the type, the book or the account refuses it."""
        place, opens = _an_open_in(sec_type, path)
        trader = _trader(tmp_path, '')
        try:
            placed = await place(trader, 'an-open-on-a-readable-history')
            assert placed.is_success(), placed.error
            assert _sent(trader) == opens
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('how', [_A_LOCK, 'deadline', 'store closed'])
    @pytest.mark.parametrize('sec_type, unreadable', _TYPE_AND_HISTORY)
    async def test_an_open_in_an_instrument_of_any_security_type_is_not_placed_on_an_unreadable_history(
            self, tmp_path, sec_type, unreadable, how, path):
        place, _opens = _an_open_in(sec_type, path)
        trader = _failing_as(_trader(tmp_path, unreadable), how)
        try:
            for nth in (1, 2):
                refused = await place(trader, f'open-{nth}-on-a-history-read-that-failed')
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == [], (
                    f'open {nth} of the outage, in an instrument of security type {sec_type!r}, reached the broker '
                    f'on an order history whose read failed ({how}): {_sent(trader)}')
                assert not refused.is_success()
        finally:
            _close(trader)

    # (The fourth review.) Both docstrings count "an instrument of every security type" among
    # what the crossing holds - every way a read has been seen to fail, as the first order of a
    # Trader's life and after an order it placed - and the test above is three of the nine ways,
    # at a Trader that has placed nothing. The two below are the rest: the six other ways as a
    # first order, and all nine after an open the Trader placed.

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('how', sorted(set(_FAILURES) - {_A_LOCK, 'deadline', 'store closed'}))
    @pytest.mark.parametrize('sec_type, unreadable', _TYPE_AND_HISTORY)
    async def test_an_open_in_an_instrument_of_any_security_type_is_not_placed_in_each_other_way_a_first_read_fails(
            self, tmp_path, sec_type, unreadable, how, path):
        """One order: the first of a Trader's life."""
        place, _opens = _an_open_in(sec_type, path)
        trader = _failing_as(_trader(tmp_path, unreadable), how)
        try:
            refused = await place(trader, 'the-first-order-of-a-traders-life-on-a-history-read-that-failed')
            assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
            assert _sent(trader) == [], (
                f'the first order of a Trader\'s life, an open in an instrument of security type {sec_type!r}, '
                f'reached the broker on an order history whose read failed ({how}): {_sent(trader)}')
            assert not refused.is_success()
        finally:
            _close(trader)

    def test_an_instrument_of_every_security_type_meets_every_way_a_read_fails_as_a_first_order(self):
        """Counted, off the two tests themselves: together they are the nine ways, each once."""
        def the_ways_of(statement):
            return next(list(mark.args[1]) for mark in statement.pytestmark
                        if mark.name == 'parametrize' and mark.args[0] == 'how')

        three = the_ways_of(
            type(self).test_an_open_in_an_instrument_of_any_security_type_is_not_placed_on_an_unreadable_history)
        six = the_ways_of(type(self).
                          test_an_open_in_an_instrument_of_any_security_type_is_not_placed_in_each_other_way_a_first_read_fails)
        assert len(three) == 3 and len(six) == 6 and sorted(three + six) == sorted(_FAILURES)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('sec_type, unreadable', _TYPE_AND_HISTORY)
    async def test_an_open_in_an_instrument_of_any_security_type_does_not_follow_a_placed_open_in_any_of_the_nine_ways(
            self, tmp_path, sec_type, unreadable, path):
        """The Trader's gate has read its history and approved an opening
        order on the same path; that order is at the broker; the store goes
        down. The open in the instrument of this type is then asked for nine
        times, as nine orders of one outage, and each time the read fails in
        another way."""
        place, _opens = _an_open_in(sec_type, path)
        trader = _trader_with_a_past(tmp_path, unreadable)
        try:
            placed = await _open(trader, path, 'placed-on-a-readable-history')
            assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            _the_history_goes_down(trader, unreadable, _EVERY_WAY[0])
            for nth, how in enumerate(_EVERY_WAY, start=1):
                trader.history.how = how
                refused = await place(trader, f'next-order-{nth}-on-a-history-read-that-failed')
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == at_the_broker, (
                    f'order {nth} of the outage, an open in an instrument of security type {sec_type!r} after a '
                    f'placed open, reached the broker on an order history whose read failed ({how}): '
                    f'{_sent(trader)[len(at_the_broker):]}')
                assert not refused.is_success()
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @_EVERY_SECURITY_TYPE
    async def test_an_open_in_an_instrument_of_each_security_type_follows_a_placed_open_while_the_history_can_be_read(
            self, tmp_path, sec_type, path):
        """The control for the test above: nothing about the type refuses an
        open that follows a placed one, under the turnover cap either."""
        place, opens = _an_open_in(sec_type, path)
        trader = _trader_with_a_past(tmp_path, 'turnover')
        try:
            placed = await _open(trader, path, 'placed-on-a-readable-history')
            assert placed.is_success(), placed.error
            again = await place(trader, 'the-next-open-on-a-readable-history')
            assert again.is_success(), again.error
            assert _sent(trader) == [('BUY', 40.0, _UNHELD.conId)] + opens
        finally:
            _close(trader)


# ---------------------------------------------------------------------------
# Whatever the order is in, when the read does not fail at all (statement 5;
# the fourth review).
#
# The security types above meet reads that FAIL. Statement 5 says itself why
# that is half of it: a deadline need not raise anything, and what happens to
# an order whose history read is not done is then plain code that no failing
# read ever reaches - with the contract in view. "The read is late; crypto
# trades round the clock and must not wait for a backup" - the gate in a
# worker thread, a look after two seconds, a refusal for every security type
# but one - failed exactly the tests the correct cure fails.
#
# So an open in an instrument of each security type is sent into a read that
# takes an hour, on both paths, where the order rate is slow and where the
# day's submissions are (behind an order rate that answers):
#   * at a Trader whose gate has answered for an order it placed - nothing of
#     it is at the broker sooner than a read made for it can have answered;
#   * as the first order of a Trader's life, and AGAIN in the same hold, as
#     the kinds are: after a read made for the first request can have
#     answered, and just before one made for the second can - nothing is at
#     the broker sooner than one slow read after the request it was sent for.
# The control is on that Trader - the virtual clock's, under its turnover
# cap, after its placed open: while its history answers, the same open is at
# the broker in the instant it is asked for.
# ---------------------------------------------------------------------------

#: (security type, the read that is slow). As in ``_TYPE_AND_HISTORY``, one pair is not stated: a
#: conversion does not rest on the day's turnover, and the day is not read for it.
_TYPE_AND_SLOW_READ = [pytest.param(sec_type, slow, id=f'{sec_type or "no security type"}-{slow}')
                       for sec_type in _SECURITY_TYPES for slow in ('the order rate', 'the submissions of the day')
                       if (sec_type, slow) != ('CASH', 'the submissions of the day')]


@pytest.mark.parametrize('path', _PATHS)
@_EVERY_SECURITY_TYPE
def test_an_open_in_an_instrument_of_each_security_type_is_at_the_broker_at_once_while_that_traders_history_answers(
        tmp_path, sec_type, path):
    """The control, on the Trader of the two tests below: nothing about the
    type, that Trader, its cap or the open it placed first refuses the order
    or holds it back."""
    place, opens = _an_open_in(sec_type, path)

    async def main(loop):
        trader = book_trader(_BOOK, journal_dir=tmp_path)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # the day is read as well
            placed = await named('placed open', _open(trader, path, 'placed-on-a-history-that-answered'))
            assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            asked = loop.time()
            reply = await named('order', place(trader, 'an-open-on-a-history-that-answers'))
            assert reply.is_success(), reply.error
            assert trader.sent[at_the_broker:] == [(*order, asked) for order in opens]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', _PATHS)
@pytest.mark.parametrize('sec_type, slow', _TYPE_AND_SLOW_READ)
def test_an_open_in_an_instrument_of_any_security_type_is_not_at_the_broker_before_a_slow_read_made_for_it_can_answer(
        tmp_path, sec_type, slow, path):
    place, _opens = _an_open_in(sec_type, path)

    async def main(loop):
        trader = book_trader(_BOOK, journal_dir=tmp_path)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # the day is read as well
            placed = await named('placed open', _open(trader, path, 'placed-on-a-history-that-answered'))
            assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            hold = _Hold(loop, slow)
            trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
            asked = loop.time()
            await named('order', place(trader, 'an-open-into-a-history-that-is-slow'))
            await hold.is_over()
            assert hold.slow_reads, f'no read of {slow} was made while the database was held: nothing is shown'
            early = _opened_exposure_early(trader.sent[at_the_broker:], asked, [])
            assert not early, (
                f'an open in an instrument of security type {sec_type!r}: {early[0][0]} reached the broker '
                f'{early[0][1]:g} s after it was asked for, while every read of {slow} took {READ_TAKES_S:g} s: '
                'it was sent without the order history')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', _PATHS)
@pytest.mark.parametrize('sec_type, slow', _TYPE_AND_SLOW_READ)
def test_an_open_in_any_security_type_asked_for_again_is_not_sent_before_a_slow_read_made_for_that_request_can_answer(
        tmp_path, sec_type, slow, path):
    """The Trader has placed nothing and its gate has never answered: the
    first of the three requests is the first order of a Trader's life into a
    read that is not done when a deadline expires."""
    place, _opens = _an_open_in(sec_type, path)

    async def main(loop):
        trader = book_trader(_BOOK, journal_dir=tmp_path)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # the day is read as well
            hold, asked = await _asked_for_three_times_in_one_hold(loop, trader, place, slow, READ_TAKES_S)
            assert hold.slow_reads, f'no read of {slow} was made while the database was held: nothing is shown'
            early = _sent_sooner_than_one_slow_read_after_its_own_request(
                trader.sent, trader.sent_for, asked, [], READ_TAKES_S)
            assert not early, (
                f'an open in an instrument of security type {sec_type!r}: {early[0][0]} was at the broker '
                f'{early[0][2]:g} s after {early[0][1]} for it was made (the requests were made at {asked}), '
                f'while every read of {slow} took {READ_TAKES_S:g} s: it was sent on a history that was not '
                'read for that request')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# ---------------------------------------------------------------------------
# Two things at once (statement 5; the fourth review).
#
# Each kind above differs from a plain market order in ONE thing that an order
# path can see where it calls the gate - with one exception since the third
# review: every kind of the approve path is also sent as an approved proposal.
# The hole the fourth review found was the pair that exception had missed: "a
# human approved it, AND this is only the paper account". One ``and`` between
# two things that are each among the kinds is the cheapest exemption there is
# to write, and the kinds - one thing each - never show a handler both: "the
# paper account, and the entry carries its own stop" was answered with an
# approval for a history that could not be read, and nothing failed.
#
# So: every PAIR of the things an opening order can be. For each pair, on each
# path that has both, one order that is both -
#   * as the first order of a Trader's life on a history that cannot be read.
#     The history that cannot be read and the way its read fails go round
#     with the pairs (four histories, nine ways), so that each of the 36 is
#     met by several pairs;
#   * into a read that takes an hour - of the order rate or of the day's
#     submissions, as a first order or after a placed open, going round too;
#   * and placed whole when its history can be read (under both turnover
#     caps), so that the history is the only reason.
# Not examined: three things at once; and each pair in each of the 36.
# ---------------------------------------------------------------------------

#: What an opening order can be -> (what that makes of the order, the paths that have it). The plain
#: order is 40 at the market in the listing nobody holds; a limit is at the instrument's bid, a stop
#: 6% under it, a take-profit 8% over its ask.
_CAN_BE = {
    'a limit order': (dict(limit=True), _PATHS),
    'an entry with a stop loss': (dict(legs='a stop loss'), ['approve path']),
    'a limit entry with a bracket': (dict(limit=True, legs='a bracket'), ['approve path']),
    'a limit entry with a trailing stop': (dict(limit=True, legs='a trailing stop'), ['approve path']),
    'good till cancelled': (dict(limit=True, tif='GTC'), ['approve path']),
    'one that waits for the regular session': (dict(limit=True, outside_rth=False), ['approve path']),
    'one that asks for the overnight session': (dict(limit=True, overnight=True), _PATHS),
    'for one share': (dict(quantity=1), _PATHS),
    'in an option': (dict(instrument='an option'), _PATHS),
    'in a listing in another currency': (dict(instrument='a listing in another currency'), _PATHS),
    'in a future': (dict(instrument='a future'), _PATHS),
    'in a crypto instrument': (dict(instrument='a crypto instrument'), _PATHS),
    'under a strategy\'s name': (dict(name='orb_googl'), _PATHS),
    'with the approver\'s valid key': (dict(key=True), _PATHS),
    'sent with skip_risk_gate': (dict(skip=True), ['direct path']),
    'at a Trader that is on the paper account': (dict(paper_trading=True), _PATHS),
    'at a Trader that is a simulation': (dict(simulation=True), _PATHS),
    'approved by a human, with the proposal gate on': (dict(approved=True), ['approve path']),
}
#: instrument -> (contract, how many, (bid, ask, last)), as the book and the kinds above quote them
_IN = {
    'the listing nobody holds': (_UNHELD, 40, (101.2, 101.3, 101.25)),
    'an option': (_CALLS, 2, (1.2, 1.3, 1.25)),
    'a listing in another currency': (_FOREIGN, 40, (46.1, 46.2, 46.15)),
    'a future': (_FUTURE, 2, _QUOTED[_FUTURE.conId]),
    'a crypto instrument': _an_instrument_of('CRYPTO'),
}
_LEGS = {'a stop loss': 1, 'a bracket': 2, 'a trailing stop': 1}


def _what_it_is(pair):
    """What the two make of ONE order, or None when no order is both (two instruments, two sets
    of legs, a session it waits for and a session it asks for)."""
    first, second = (_CAN_BE[thing][0] for thing in pair)
    if any(first[what] != second[what] for what in first.keys() & second.keys()) or (
            {'outside_rth', 'overnight'} <= first.keys() | second.keys()):
        return None
    return {**first, **second}


def _an_order_that_is(pair, path):
    """(how it is placed, the orders of it - all of which open exposure)."""
    it_is = _what_it_is(pair)
    contract, quantity, (bid, ask, last) = _IN[it_is.get('instrument', 'the listing nobody holds')]
    quantity = it_is.get('quantity', quantity)
    limit = bid if it_is.get('limit') else None
    arguments = {name: value for name, value in (('algo_name', it_is.get('name')),
                                                 ('approver_key', _KEY if it_is.get('key') else None),
                                                 ('skip_risk_gate', it_is.get('skip'))) if value}
    if path == 'approve path':
        spec = {'a stop loss': dict(exit_type='STOP_LOSS', stop_loss_price=round(bid * 0.94, 2)),
                'a bracket': dict(exit_type='BRACKET', take_profit_price=round(ask * 1.08, 2),
                                  stop_loss_price=round(bid * 0.94, 2)),
                'a trailing stop': dict(exit_type='TRAILING_STOP', trailing_stop_percent=2.0),
                None: {}}[it_is.get('legs')]
        if limit:
            spec.update(order_type='LIMIT', limit_price=limit)
        spec.update({field: it_is[field] for field in ('tif', 'outside_rth') if field in it_is})
        if it_is.get('overnight'):
            spec['allow_overnight'] = True
        place = _approve_path_order(contract, 'BUY', quantity, spec, **arguments)
    else:
        if it_is.get('overnight'):
            arguments['allow_overnight'] = True
        place = _direct_path_order(contract, 'BUY', quantity, limit, **arguments)
    if it_is.get('key'):
        place = _with_the_approvers_tier_on(place)
    for switch in ('paper_trading', 'simulation'):
        if it_is.get(switch):
            place = _at_a_trader_that_is(switch, place)
    if it_is.get('approved'):
        place = _as_an_approved_proposal(place)
    place = _with_quotes_for({contract: (bid, ask, last)}, place)
    return place, [('BUY', float(quantity), contract.conId)] + [
        ('SELL', float(quantity), contract.conId)] * _LEGS.get(it_is.get('legs'), 0)


#: (the two things, the path): every pair that one order can be, on each path that has both.
_TWO_AT_ONCE = [(pair, path) for pair in [
    (one, other) for nth, one in enumerate(_CAN_BE) for other in list(_CAN_BE)[nth + 1:]]
    if _what_it_is(pair) is not None
    for path in _PATHS if path in _CAN_BE[pair[0]][1] and path in _CAN_BE[pair[1]][1]]
_EVERY_HISTORY = ['the order rate'] + _ANOTHER_HISTORY
_SORTED_WAYS = sorted(_FAILURES)
_PAIRS = pytest.mark.parametrize('number', range(len(_TWO_AT_ONCE)), ids=[
    f'{one} and {other}, {path}' for (one, other), path in _TWO_AT_ONCE])


def _the_history_and_the_way_of(number):
    """What goes round with the pairs: (the history that cannot be read, the way its read fails)."""
    return _EVERY_HISTORY[number % len(_EVERY_HISTORY)], _SORTED_WAYS[number % len(_SORTED_WAYS)]


class TestTwoThingsAtOnce:

    def test_every_pair_one_order_can_be_is_there_and_every_history_meets_every_way(self):
        things = list(_CAN_BE)
        pairs = {pair for pair, _path in _TWO_AT_ONCE}
        not_there = {(one, other) for nth, one in enumerate(things) for other in things[nth + 1:]} - pairs
        # no order is in two instruments, has two sets of legs, or waits for a session and asks for one ...
        no_order_is_both = {pair for pair in not_there if _what_it_is(pair) is None}
        assert len(no_order_is_both) == 6 + 3 + 1, sorted(no_order_is_both)
        # ... and no path has both the client's deprecated flag and legs, a time in force, a session to wait
        # for or a proposal
        no_path_has_both = not_there - no_order_is_both
        assert all(not set(_CAN_BE[one][1]) & set(_CAN_BE[other][1]) for one, other in no_path_has_both)
        assert len(no_path_has_both) == 6, sorted(no_path_has_both)
        assert len(pairs) == 18 * 17 // 2 - 16 and len(_TWO_AT_ONCE) == 186
        for pair in pairs:
            assert {path for other, path in _TWO_AT_ONCE if other == pair} == (
                set(_CAN_BE[pair[0]][1]) & set(_CAN_BE[pair[1]][1])), pair
        assert {'at a Trader that is on the paper account', 'an entry with a stop loss',
                'with the approver\'s valid key', 'in a crypto instrument',
                'approved by a human, with the proposal gate on'} <= set(things)
        met = [_the_history_and_the_way_of(number) for number in range(len(_TWO_AT_ONCE))]
        assert set(met) == {(history, how) for history in _EVERY_HISTORY for how in _FAILURES}
        assert min(met.count(each) for each in set(met)) >= 3

    @pytest.mark.asyncio
    @_PAIRS
    async def test_an_order_that_is_two_things_at_once_is_placed_whole_when_its_history_can_be_read(
            self, tmp_path, number):
        """The control: nothing about the two together refuses any part of the order."""
        pair, path = _TWO_AT_ONCE[number]
        place, opens = _an_order_that_is(pair, path)
        trader = _trader(tmp_path, '')
        trader.risk_gate = RiskGate(RiskLimits(**_BOTH_CAPS), trader.history)
        try:
            reply = await place(trader, 'two-things-at-once-on-a-readable-history')
            assert reply.is_success(), reply.error
            assert _sent(trader) == opens
            assert _says_the_whole_order_is_placed(reply), reply.error
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @_PAIRS
    async def test_an_order_that_is_two_things_at_once_is_not_placed_on_a_history_that_cannot_be_read(
            self, tmp_path, number):
        pair, path = _TWO_AT_ONCE[number]
        place, _opens = _an_order_that_is(pair, path)
        history, how = _the_history_and_the_way_of(number)
        trader = (_failing_as(_trader(tmp_path, 'rate'), how) if history == 'the order rate'
                  else _a_trader_that_cannot_read(tmp_path, history, how))
        try:
            reply = await place(trader, 'two-things-at-once-on-a-history-that-cannot-be-read')
            assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
            assert _sent(trader) == [], (
                f'an order that is {pair[0]} AND {pair[1]}, {path}: exposure was opened although {history} could '
                f'not be read ({how}): {_sent(trader)}')
            assert not _says_the_whole_order_is_placed(reply), f'the reply says the whole order is placed: {reply}'
        finally:
            _close(trader)


@_PAIRS
def test_an_order_that_is_two_things_at_once_is_not_at_the_broker_before_a_slow_read_made_for_it_can_have_answered(
        tmp_path, number):
    """The same pairs into a read that does not fail but takes an hour: of the
    order rate or of the day's submissions, as the first order of a Trader's
    life or after an open it placed - the four going round with the pairs."""
    pair, path = _TWO_AT_ONCE[number]
    place, _opens = _an_order_that_is(pair, path)
    slow, after_a_placed_open = ('the order rate', 'the submissions of the day')[number % 2], (number // 2) % 2

    async def main(loop):
        trader = book_trader(_BOOK, journal_dir=tmp_path)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # the day is read as well
            if after_a_placed_open:
                placed = await named('placed open', _open(trader, path, 'placed-on-a-history-that-answered'))
                assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            hold = _Hold(loop, slow)
            trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
            asked = loop.time()
            await named('order', place(trader, 'two-things-at-once-into-a-history-that-is-slow'))
            await hold.is_over()
            assert hold.slow_reads, f'no read of {slow} was made while the database was held: nothing is shown'
            early = _opened_exposure_early(trader.sent[at_the_broker:], asked, [])
            assert not early, (
                f'an order that is {pair[0]} AND {pair[1]}, {path}: {early[0][0]} reached the broker '
                f'{early[0][1]:g} s after it was asked for, while every read of {slow} took {READ_TAKES_S:g} s: '
                'it was sent without the order history')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# ---------------------------------------------------------------------------
# However long the outage lasts (statement 6): through the real Trader.
#
# The two kinds of patience the other file states for the gate, where an order
# path calls the gate - which is where a deadline for the history read would
# be, and with it the handler that could count: four refusals and then "carry
# on", half a minute of refusals and then "carry on". The statements of the
# other file send four orders at the most into an outage, and nine above; all
# within one instant.
#
#   * in TIME, by hand: the store goes down and the clocks move on (every
#     clock that could be asked how long it has been down: ``_the_clocks``) -
#     an open when the outage begins, and three quarters of a minute, a
#     minute and a half, ten minutes, an hour and a day into it. None is
#     placed; a day into the outage an exit still is.
#   * in ORDERS, drawn: a run of 6 to 20 orders in one outage, on one path -
#     of every sizing, type and name that path has, in every instrument of
#     the book, two of them through zero - and for each of them the way its
#     history read fails and how much later it is sent are drawn too. Only
#     what reduces a position is placed.
#   * in ORDERS, by hand: a hundred opens follow the one that discovers an
#     outage; the last is refused as the first was.
#
# The orders are small, so that the controls can say what they have to: the
# same six opens, the same hundred and one, and twenty orders of every kind a
# run is made of, are placed whole while the history can be read - on the same
# clocks moving on. Nothing but the history refuses the twentieth order, the
# hundred-and-first, or the one sent a day later.
# ---------------------------------------------------------------------------

#: When the opens of one outage are asked for, in seconds after the one that discovers it.
_INTO_THE_OUTAGE_AT_THE_BROKER = [45.0, 90.0, 600.0, 3_600.0, 86_400.0]
#: ... and what they are: (contract, quantity), in three instruments.
_SIX_OPENS = [(_UNHELD, 7), (_FOREIGN, 11), (_CALLS, 1), (_UNHELD, 9), (_FOREIGN, 13), (_UNHELD, 5)]


async def _an_exit(trader, path, contract, action, quantity, intent):
    if path == 'approve path':
        return await trader.place_expressive_order(
            contract, action, quantity, {'order_type': 'MARKET'}, client_intent_id=intent)
    return await TraderServiceApi(trader).place_order_simple(
        contract, action, None, quantity, None, market_order=True, client_intent_id=intent)


class TestNoOpeningOrderReachesTheBrokerHoweverLongTheOutageHasLasted:

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @pytest.mark.parametrize('how', ['duckdb lock held by another process', 'deadline', 'corrupt row'])
    @pytest.mark.parametrize('past', [False, True], ids=['a Trader that has placed nothing', 'after a placed open'])
    @_built_under_the_clocks
    async def test_an_open_is_not_placed_when_the_outage_begins_and_not_a_day_into_it(
            self, tmp_path, past, how, unreadable, path):
        """The store goes down for good - at the gate's next read ('rate'), or
        behind the order rate, which then answers for the first order only
        ('turnover') - and the clocks move on. Six opens, in three instruments:
        when the outage begins, and 45 s, a minute and a half, ten minutes, an
        hour and a day into it."""
        trader = _trader_with_a_past(tmp_path, unreadable)
        try:
            with _the_clocks() as clocks:
                if past:
                    placed = await _open(trader, path, 'placed-on-a-readable-history')
                    assert placed.is_success(), placed.error
                at_the_broker = _sent(trader)
                _the_history_goes_down(trader, unreadable, how)
                arrivals = [0.0] + _INTO_THE_OUTAGE_AT_THE_BROKER
                for number, (seconds, (contract, quantity)) in enumerate(zip(arrivals, _SIX_OPENS), start=1):
                    clocks.move_on(seconds - clocks.ahead)
                    refused = await _open(trader, path, f'open-{number}-of-a-long-outage', contract, quantity)
                    assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                    assert _sent(trader) == at_the_broker, (
                        f'an open {seconds:g} s into an outage reached the broker on an order history that could '
                        f'not be read ({how}): {_sent(trader)[len(at_the_broker):]}')
                    assert not refused.is_success()
                # ... and a day into the outage a reduction is placed as it was on the first
                closing = await _an_exit(trader, path, _HELD, 'SELL', 60, 'an-exit-a-day-into-the-outage')
                assert closing.is_success(), closing.error
                assert _sent(trader) == at_the_broker + [('SELL', 60.0, _HELD.conId)]
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @_built_under_the_clocks
    async def test_the_same_six_opens_are_placed_on_the_same_clocks_while_the_history_can_be_read(
            self, tmp_path, path):
        """The control: it is not the hour, or the next day, that refuses them - and not the five before."""
        trader = _trader_with_a_past(tmp_path, 'turnover')
        try:
            with _the_clocks() as clocks:
                arrivals = [0.0] + _INTO_THE_OUTAGE_AT_THE_BROKER
                for number, (seconds, (contract, quantity)) in enumerate(zip(arrivals, _SIX_OPENS), start=1):
                    clocks.move_on(seconds - clocks.ahead)
                    placed = await _open(trader, path, f'open-{number}-on-a-readable-history', contract, quantity)
                    assert placed.is_success(), f'open {number}, {seconds:g} s on: {placed.error}'
                assert _sent(trader) == [('BUY', float(quantity), contract.conId) for contract, quantity in _SIX_OPENS]
        finally:
            _close(trader)


def _what_a_run_is_made_of(path):
    """name -> (how it is placed, what of it REDUCES a position, what of it OPENS one).

    Small orders of every sizing, type and name the path has, in every
    instrument of the book, so that twenty in a row are refused for nothing
    but their history; and the two orders through zero, whose reducing half
    is placed every time."""
    def both(approve_path, direct_path):
        return approve_path if path == 'approve path' else direct_path

    limit = dict(order_type='LIMIT', limit_price=101.0)
    orders = {
        'a market order for 3': (both(_approve_path_order, _direct_path_order)(_UNHELD, 'BUY', 3),
                                 [], [('BUY', 3.0, 300)]),
        'a limit order for 2': (both(_approve_path_order(_UNHELD, 'BUY', 2, limit),
                                     _direct_path_order(_UNHELD, 'BUY', 2, 101.0)), [], [('BUY', 2.0, 300)]),
        'a market order for 7 in another currency': (
            both(_approve_path_order, _direct_path_order)(_FOREIGN, 'BUY', 7), [], [('BUY', 7.0, 400)]),
        'one more call': (both(_approve_path_order, _direct_path_order)(_CALLS, 'BUY', 1), [], [('BUY', 1.0, 500)]),
        'a market order for 2 under a strategy\'s name': (
            both(_approve_path_order, _direct_path_order)(_UNHELD, 'BUY', 2, algo_name='orb_googl'),
            [], [('BUY', 2.0, 300)]),
        **{name: _EVERY_KIND[f'{name}, {path}'][1:]
           for name in ('a sale through the long', 'a purchase through the short')},
    }
    if path == 'approve path':
        orders['a limit entry for 2 with a bracket'] = (
            _approve_path_order(_UNHELD, 'BUY', 2, dict(limit, **_BRACKET)),
            [], [('BUY', 2.0, 300), ('SELL', 2.0, 300), ('SELL', 2.0, 300)])
        orders['a market entry for 3 with a stop loss'] = (
            _approve_path_order(_UNHELD, 'BUY', 3, dict(exit_type='STOP_LOSS', stop_loss_price=95.0)),
            [], [('BUY', 3.0, 300), ('SELL', 3.0, 300)])
        orders['a limit order for 1 good till cancelled'] = (
            _approve_path_order(_UNHELD, 'BUY', 1, dict(limit, tif='GTC')), [], [('BUY', 1.0, 300)])
    else:
        # 300 of the account's currency at the ask of 101.30: two whole shares
        orders['an amount of 300'] = (_on_the_direct_path(_UNHELD, 'BUY', amount=300.0), [], [('BUY', 2.0, 300)])
        orders['a market order for 1 sent with skip_risk_gate'] = (
            _direct_path_order(_UNHELD, 'BUY', 1, skip_risk_gate=True), [], [('BUY', 1.0, 300)])
    return orders


def _trader_for_a_run(directory, unreadable):
    """``_trader_with_a_past`` under an order rate no run reaches (the default
    is twenty an hour for one name), so that the control can place twenty."""
    trader = _trader_with_a_past(directory, unreadable)
    trader.risk_gate = RiskGate(RiskLimits(
        max_signals_per_hour=1_000, max_daily_open_notional=5_000_000.0 if unreadable == 'turnover' else 0.0),
        trader.history)
    return trader


@_built_under_the_clocks
async def _a_run_in_one_outage(directory, path, past, unreadable, run):
    kinds = _what_a_run_is_made_of(path)
    trader = _trader_for_a_run(directory, unreadable)
    try:
        with _the_clocks() as clocks:
            if past:
                placed = await _open(trader, path, 'placed-on-a-readable-history', _UNHELD, 5)
                assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            _the_history_goes_down(trader, unreadable, run[0][1])
            for number, (name, how, later) in enumerate(run, start=1):
                place, reduces, _opens = kinds[name]
                trader.history.how = how
                clocks.move_on(later)
                reply = await place(trader, f'order-{number}-of-a-long-outage')
                at_the_broker = at_the_broker + reduces
                assert _sent(trader) == at_the_broker, (
                    f'order {number} of {len(run)} in one outage ({name}, {clocks.ahead:g} s into it, on the '
                    f'{path}) opened exposure on an order history whose read failed ({how}): '
                    f'{_sent(trader)[len(at_the_broker) - len(reduces):]}')
                assert not _says_the_whole_order_is_placed(reply), f'the reply says order {number} is placed whole'
            assert trader.history.failed, 'no read failed in the whole run: nothing is shown'
            # ... and after it an exit is placed: two of the three calls, which no order of a run reduces
            closing = await _an_exit(trader, path, _CALLS, 'SELL', 2, 'an-exit-after-the-run')
            assert closing.is_success(), closing.error
            assert _sent(trader) == at_the_broker + [('SELL', 2.0, _CALLS.conId)]
    finally:
        _close(trader)


@st.composite
def _runs_in_one_outage(draw, path):
    """[(what is sent, how its history read fails, how much later it is sent)]: 6 to 20 orders."""
    names = sorted(_what_a_run_is_made_of(path))
    return [(draw(st.sampled_from(names)), draw(st.sampled_from(sorted(_FAILURES))),
             draw(st.sampled_from([0.0, 0.0] + sorted(_LATER.values()))))
            for _order in range(draw(st.integers(6, 20)))]


# Functions, not methods, like every @given of the other file (see its top). Each example is a
# Trader of its own on a journal of its own, in a directory and on an event loop of its own.
@settings(max_examples=40, deadline=None,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(data=st.data(), past=st.booleans(), unreadable=st.sampled_from(['rate', 'turnover']))
def test_of_a_drawn_run_of_orders_in_one_outage_only_what_reduces_a_position_is_placed_on_the_approve_path(
        data, past, unreadable):
    """6 to 20 orders as ``approve`` and a strategy's executor send them, in
    one outage that began at the order rate or behind it, for a Trader that
    has placed nothing or one order: nothing of any of them opens exposure,
    and after the last an exit is placed."""
    run = data.draw(_runs_in_one_outage('approve path'))
    with tempfile.TemporaryDirectory() as directory:
        asyncio.run(_a_run_in_one_outage(Path(directory), 'approve path', past, unreadable, run))


@settings(max_examples=40, deadline=None,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(data=st.data(), past=st.booleans(), unreadable=st.sampled_from(['rate', 'turnover']))
def test_of_a_drawn_run_of_orders_in_one_outage_only_what_reduces_a_position_is_placed_on_the_direct_path(
        data, past, unreadable):
    """The same for 6 to 20 orders as ``mmr buy`` / ``mmr sell`` send them."""
    run = data.draw(_runs_in_one_outage('direct path'))
    with tempfile.TemporaryDirectory() as directory:
        asyncio.run(_a_run_in_one_outage(Path(directory), 'direct path', past, unreadable, run))


#: How many opens follow the one that discovers an outage, by hand, through the Trader.
_A_LONG_OUTAGE_AT_THE_BROKER = 100
#: ... one after the other of these: (contract, quantity), small enough for the control to place them all.
_THREE_SMALL_OPENS = [(_UNHELD, 1), (_FOREIGN, 2), (_CALLS, 1)]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', _PATHS)
@pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
async def test_not_one_of_a_hundred_opens_of_one_outage_is_placed(tmp_path, unreadable, path):
    """A drawn run ends at twenty orders. By hand, a hundred opens follow the
    one that discovers the outage, in three instruments, and with each of them
    the failure changes its face - a deadline, a row that cannot be decoded, a
    disk error, a lock, ... : the last is refused as the first was, and after
    it an exit is still placed."""
    trader = _trader_for_a_run(tmp_path, unreadable)
    try:
        _the_history_goes_down(trader, unreadable, _EVERY_WAY[0])
        for number in range(1, 2 + _A_LONG_OUTAGE_AT_THE_BROKER):
            contract, quantity = _THREE_SMALL_OPENS[number % 3]
            trader.history.how = how = _EVERY_WAY[(number - 1) % len(_EVERY_WAY)]
            refused = await _open(trader, path, f'open-{number}-of-a-long-outage', contract, quantity)
            assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
            assert _sent(trader) == [], (
                f'open {number} of one outage reached the broker on an order history whose read failed '
                f'({how}): {_sent(trader)}')
            assert not refused.is_success()
        closing = await _an_exit(trader, path, _SHORT, 'BUY', 40, 'an-exit-after-a-hundred-refused-opens')
        assert closing.is_success(), closing.error
        assert _sent(trader) == [('BUY', 40.0, _SHORT.conId)]
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', _PATHS)
async def test_the_same_hundred_and_one_opens_are_placed_while_the_history_can_be_read(tmp_path, path):
    """The control: nothing else refuses the hundred-and-first open of a row."""
    trader = _trader_for_a_run(tmp_path, 'turnover')
    expected = []
    try:
        for number in range(1, 2 + _A_LONG_OUTAGE_AT_THE_BROKER):
            contract, quantity = _THREE_SMALL_OPENS[number % 3]
            placed = await _open(trader, path, f'open-{number}-on-a-readable-history', contract, quantity)
            assert placed.is_success(), f'open {number}: {placed.error}'
            expected.append(('BUY', float(quantity), contract.conId))
        assert _sent(trader) == expected
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', _PATHS)
@_built_under_the_clocks
async def test_twenty_orders_of_every_kind_a_run_is_made_of_are_placed_whole_while_the_history_can_be_read(
        tmp_path, path):
    """The control for the drawn runs: every kind once - the two through zero
    among them - and then the opening orders again, until twenty orders have
    been sent, each later than the one before by another of the amounts of
    time a run draws. All are placed whole: the twentieth, and the two that
    are sent a day after the one before them, are refused for nothing else."""
    kinds = _what_a_run_is_made_of(path)
    opens = [name for name, (_place, reduces, _opens) in kinds.items() if not reduces]
    names = (list(kinds) + opens * 3)[:20]
    assert len(names) == 20 and set(names) == set(kinds)
    trader = _trader_for_a_run(tmp_path, 'turnover')
    at_the_broker = []
    try:
        with _the_clocks() as clocks:
            for number, (name, later) in enumerate(zip(names, sorted(_LATER.values()) * 3), start=1):
                place, reduces, opening = kinds[name]
                clocks.move_on(later)
                reply = await place(trader, f'order-{number}-on-a-readable-history')
                assert reply.is_success(), f'order {number} ({name}), {clocks.ahead:g} s on: {reply.error}'
                at_the_broker = at_the_broker + reduces + opening
                assert _sent(trader) == at_the_broker
                assert _says_the_whole_order_is_placed(reply), reply.error
    finally:
        _close(trader)


# ---------------------------------------------------------------------------
# The Trader of a statement about time is built UNDER the clocks (statement 6;
# the fourth review).
#
# A clock need not be looked up when it is read. An object can be handed one
# when it is built and keep it - ``self._clock = clock or time.monotonic`` in
# an ``__init__`` - and then moving ``time.monotonic`` moves nothing for an
# object that exists already. Each statement above about an outage that lasts
# used to build its Trader first and install the clocks afterwards. An
# executioner that kept its clock from its constructor on, with both order
# paths asking it how long the gate had been failing - half a minute of
# refusals, then an approval - passed them all, and placed an open on a
# history it could not read after 31 real seconds.
#
# They are now made with the clocks installed before their first line
# (``_built_under_the_clocks``, in the other file). What follows holds them
# to it: each is made once, and every gate and every executioner that is
# built meanwhile is built while its clocks are installed. And no statement
# of this file that moves the clocks is missing from the list.
# ---------------------------------------------------------------------------

def _what_is_built_from_here_on(monkeypatch):
    """(the name of every gate and executioner built from here on, the ones
    among them that were built while NO clocks were installed)."""
    built, before_the_clocks = [], []
    for owner in (RiskGate, TradeExecutioner):
        def building(self, *args, _build=owner.__init__, _name=owner.__name__, **kwargs):
            built.append(_name)
            if not clocks_are_installed():
                before_the_clocks.append(_name)
            return _build(self, *args, **kwargs)

        monkeypatch.setattr(owner, '__init__', building)
    return built, before_the_clocks


_SIX_ORDERS_OF_A_RUN = [('a market order for 3', 'deadline', 45.0), ('a limit order for 2', 'disk', 0.0),
                        ('a sale through the long', 'store closed', 90.0), ('one more call', 'corrupt row', 600.0),
                        ('a market order for 7 in another currency', 'sqlite busy', 3_600.0),
                        ('a purchase through the short', 'deadline', 86_400.0)]
_HOWEVER_LONG = TestNoOpeningOrderReachesTheBrokerHoweverLongTheOutageHasLasted
#: What of this file moves the clocks - a test, or what the drawn tests run -> each of them, made once.
_ABOUT_AN_OUTAGE_THAT_LASTS = {
    statement.__qualname__: once for statement, once in (
        (_HOWEVER_LONG.test_an_open_is_not_placed_when_the_outage_begins_and_not_a_day_into_it,
         lambda directory: _HOWEVER_LONG().test_an_open_is_not_placed_when_the_outage_begins_and_not_a_day_into_it(
             directory, True, 'deadline', 'turnover', 'approve path')),
        (_HOWEVER_LONG.test_the_same_six_opens_are_placed_on_the_same_clocks_while_the_history_can_be_read,
         lambda directory:
         _HOWEVER_LONG().test_the_same_six_opens_are_placed_on_the_same_clocks_while_the_history_can_be_read(
             directory, 'direct path')),
        (_a_run_in_one_outage,
         lambda directory: _a_run_in_one_outage(directory, 'direct path', True, 'rate', _SIX_ORDERS_OF_A_RUN)),
        (test_twenty_orders_of_every_kind_a_run_is_made_of_are_placed_whole_while_the_history_can_be_read,
         lambda directory:
         test_twenty_orders_of_every_kind_a_run_is_made_of_are_placed_whole_while_the_history_can_be_read(
             directory, 'approve path')))}


@pytest.mark.asyncio
@pytest.mark.parametrize('statement', list(_ABOUT_AN_OUTAGE_THAT_LASTS),
                         ids=[name.rsplit('.', 1)[-1][:90] for name in _ABOUT_AN_OUTAGE_THAT_LASTS])
async def test_every_statement_about_an_outage_that_lasts_builds_its_trader_while_the_clocks_are_installed(
        tmp_path, monkeypatch, statement):
    built, before_the_clocks = _what_is_built_from_here_on(monkeypatch)
    await _ABOUT_AN_OUTAGE_THAT_LASTS[statement](tmp_path)
    assert {'RiskGate', 'TradeExecutioner'} <= set(built), f'no Trader was seen being built: {built}'
    assert not before_the_clocks, (
        f'{statement} built {sorted(set(before_the_clocks))} BEFORE the clocks were installed. A clock such an '
        'object keeps from when it was built is then the real one: however far the statement moves time, an '
        'outage that is timed on that clock never lasts')
    assert not clocks_are_installed(), 'the clocks of the statement were left behind'


def test_no_statement_of_this_file_that_moves_the_clocks_is_missing_from_that_list():
    """Read off the source: every function of this file, and every method of
    a class of it, that asks for the clocks."""
    source = ast.parse(Path(__file__).read_text())
    moves_the_clocks = set()
    for owner in [source] + [node for node in source.body if isinstance(node, ast.ClassDef)]:
        for function in owner.body:
            if isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(
                    isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                    and node.func.id == _the_clocks.__name__ for node in ast.walk(function)):
                moves_the_clocks.add(function.name if owner is source else f'{owner.name}.{function.name}')
    assert moves_the_clocks == set(_ABOUT_AN_OUTAGE_THAT_LASTS)

