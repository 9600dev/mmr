"""SPEC: every gate, on both order paths - an opening share is sent only when ALL
of them allow it, and a reducing share is sent whatever any of them says.

WHY THIS FILE EXISTS
    The exit-class rule is the system's oldest promise: refusing an exit is
    worse than any limit it breaches, so nothing that guards new exposure may
    stand in the way of a reduction. Its property of record
    (``test_gate_properties.py::test_exit_class_orders_are_never_refusable``)
    drives ``executioner.place_order`` with the classifier replaced by a mock
    that answers "exit": it shows "IF classified as an exit THEN not refused"
    on the direct path, and nothing about the composition with the real
    position read, nor about the path `approve` and the AutoExecutor use.

    The converse - an OPEN is refused by each gate - had no property at all,
    and on the expressive path not one test. Found by writing the wrong code
    and running the suite (assessment of 2026-12-10, gap register G12):

      * the expressive path ignoring the trading filter's refusal, never
        asking the filter, or asking it about the symbol '' : all green;
      * the opening half of a crossing order skipping the filter: green;
      * the filter REFUSING an exit on the expressive path: green - the one
        test that claimed otherwise never consulted its filter.

WHAT IS PINNED
    Both RPCs (`mmr buy` / `sell` / `close`: the direct one; `approve` and the
    AutoExecutor: the expressive one) through the real Trader, splitter,
    executioner, risk gate and trading filter (``order_paths_world``), with
    the real position read and classifier. ``_GATES`` names every state in
    which the system may not open exposure: the filter's six rules, a missing
    gate object, an unreadable or breaching margin preview, unreadable or
    breaching account inputs, no price, each tripped limit, the proposal
    requirement, the approver tier, a restore marker, an audit trail or an
    intent journal that cannot be written, the overnight session.

      A. THE TABLE. Each state alone, on each path, for a stock and for an
         option with a multiplier, long and short: an opening order sends
         nothing and the reply names the gate; a crossing order sends exactly
         its reduction; a reduction is sent whole.
      B. THE PROPERTY. For any position, order and SET of those states: the
         shares that reach the broker are the reducing shares, plus the
         opening shares if and only if the set is empty.
      C. EVERY DOOR. A request that only reduces a position is placed whole
         and reported as placed under any set of those states, through each
         of the entry points a reduction can arrive by: the two RPCs above,
         the emergency close, a protective order (`mmr protect`, the
         executor's disaster stop) and a resize trim.
      D. THE JOURNAL THAT FAILS ONCE. An order that opens exposure has its
         intent written down before it is sent; while that cannot be done,
         only reductions go out. ``_GATES`` holds the outage that LASTS, and
         on the direct path that one is refused twice over: an opening order
         is refused anyway for as long as the journal is known to be out.
         The outage that has PASSED by the time the opening half is judged -
         the journal fails as the order claims its intent and answers again
         a moment later - is refused once, by the order having been taken up
         as one that may only reduce. With that applied to the expressive
         path alone every test was green, and `mmr sell` of 110 against 100
         held sold 110 (review of 2026-12-10). So, for that state: A's table
         on both paths; and for a position that may have moved since the
         journal failed, under any set of the other states - nothing beyond
         the reducing shares, and every share that reduces by both readings.
      E. WHAT THE REQUEST SAYS OF ITSELF. The direct RPC still carries
         ``skip_risk_gate``: once the way an order got past the gates, kept
         on the wire for old clients, and still sent by
         `mmr close-all-positions` with every close. What gets past is
         decided by the position, never by the request. Under each state,
         under any set of them, and wherever the position goes: the same
         shares reach the broker with the flag as without it, and the reply
         succeeds or fails alike. (What those shares must be is A's and B's
         business; E says that asking changes nothing - in either direction:
         the flag is no reason to refuse a close.)
      F. SIZED BY AN AMOUNT. `mmr buy AMD --market --amount 100.0` is the
         CLI's first example of a buy. Only the direct RPC takes an amount -
         the account's base currency, given a size by the server at the side
         of the quote the order pays - and A to E send quantities. With the
         proposal requirement off, which is the default, the amount reaches
         the Trader unsized, and what the Trader then does with the order it
         has built was held by nothing (third review of the package; each of
         these green on every test of both paths): splitting on the quantity
         the REQUEST carried - none - sent an amount that crosses the position
         whole, as one exit-class order past every gate; an amount that only
         closes, gated like an open, was refused under any shut gate; an
         amount handed straight to the broker met no gate at all. So, for a
         direct order sized by an amount: A's table and B's property, the
         sizes worked out by hand.
         Three states say something else of an amount. It is said here and
         asserted, not left out:
           * no market data, no usable quote. A market order sized by an
             amount has no size without the quote: nothing is sent, on
             either side of the position, and the reply is a failure. (A
             LIMIT order sized by an amount is outside, like every limit
             order without market data - see below.)
           * intent journal unavailable. Nothing of an amount opens: that
             holds and is asserted with the other states. But an amount
             that REDUCES the position is refused with the rest - the
             server asks whether the order reduces before the amount has a
             size, hears no, and will not carry it without a journal. An
             exit refused: stated as it should be, for the outage that
             lasts and for the journal that fails once, and marked as an
             expected failure.                    [fails today: NEW-WP-05-1]
             (A defect and not a policy: with proposals required the RPC
             gate has sized the amount by then, and the same close in the
             same outage is placed - the control beside the marker.)
         And once more for a request that carries a quantity AND an amount -
         the SDK sends both when it is given both -, the quantity being what
         the amount buys: A's table and B's property hold for it under every
         state, with none of those carve-outs. ("An amount is present" keys
         a wrong branch as readily as "no quantity is".)
      G. WHOEVER SENDS IT, WHATEVER KIND OF ENTRY IT IS. A to E meet each
         state with ONE shape of request per path: the expressive order is
         the operator's, names no proposal, carries no protective order and
         is good for the day; the direct order calls itself 'global'. That
         is a request neither `approve` nor the AutoExecutor sends: `approve`
         always names its proposal and its intent, usually with a bracket or
         a stop attached, and the AutoExecutor signs with a strategy's name.
         Each of these was green on every test (the same review): the
         trading filter's refusal applied to the operator's approvals only,
         so that every order a strategy sends may open in a denied
         instrument; the same refusal skipped for an entry with protective
         orders, for an entry good till cancelled, for an authorised order
         while proposals are required; the risk gate skipped for an entry
         with protective orders and the margin refusal for one good till
         cancelled; and, on the direct path, an order whose label begins
         'orb_' taken for an exit. So A's table and B's property again,
         with the request in the shapes its senders give it:
           * expressive: either owner (the operator's `approve`, a
             strategy's executor); each kind of entry `propose` can write -
             those of ``test_expressive_gate_split`` and two more, for the
             times in force no kind there carries (immediate-or-cancel, at
             the open); naming no proposal, or - as `approve` does - an
             APPROVED proposal for exactly this order and its intent, with
             proposals required and without.
           * direct: under any label a request can give itself, naming its
             intent - as the SDK always does - or not.
         And one statement more, for an entry that carries protective
         orders: where a gate refuses the opening shares, no protective
         order goes out either - filled, it would open the opposite
         position; where nothing refuses them, the position is opened with
         the protection its entry asks for.
      H. WHAT ELSE A DIRECT REQUEST CARRIES, SIZED EITHER WAY. E sends the
         flag, and G the named intent, with a QUANTITY; F sends an amount
         that says nothing of itself but its label. No request carried an
         amount together with the flag or with an intent under any state -
         and `mmr buy` / `sell` name their intent in EVERY request. Each of
         these was green on every test (verification of the follow-up): an
         amount-sized order that carries the flag handed to the broker as it
         stood, no gate at all; the proposal requirement keeping its
         authority to open for a crossing order it had sized from an amount
         when the request carried the flag - or named its intent, which is
         the third review's defect for every request the SDK sends. And two
         things a request can carry were sent by no section: an approver key
         where no tier asks for one, or the right one where it does (`mmr
         buy` carries the operator's whenever one is configured; on the
         direct path a request with a key taken for an exit was green here),
         and the request for the overnight session (such an order handed to
         the broker as it stood: green). So:
           * A's table, each state alone, for a direct order whose request
             names its intent, carries the flag, carries a key nobody asked
             for, carries the RIGHT key with the approver tier on, asks for
             the overnight session, or says all of it at once - sized by an
             amount, with F's carve-outs, and for what neither E nor G
             sends, by a quantity as well. The key answers the approver
             tier and nothing else.
             The request for the night answers the overnight session and
             nothing else - which is asserted with the rest: under that
             state, and that state alone, such an order is placed whole;
             and under every other state it is sent once more AT NIGHT,
             where it has answered the session and is refused all the same
             (an order that asks for the night handed to the broker as it
             stood, at night only, met no table: by day it asks for nothing).
           * E's property for a request sized either way that says ANY of it
             at once, under any label: whatever set of states is in force
             and wherever the position goes, the same shares reach the
             broker as for the request that carries nothing, and the reply
             succeeds or fails alike. (An order that asks for the night
             does at night what the plain order does by day.)
      I. WHO ELSE SENDS THE EXPRESSIVE ORDER, AND WHAT IT CARRIES. G signs
         the expressive order as the operator's `approve` and as a
         strategy's executor. A third sender signs otherwise: `mmr
         to-market` puts a market order in place of a working one - with the
         stop of the order it replaces, if that had one - and signs it with
         the OWNER OF THAT ORDER, which for an order `mmr buy` / `sell`
         placed is 'global'; it names no proposal and no intent. And
         `approve` carries the operator's approver key whenever one is
         configured, tier or no tier. Green on every test (same
         verification): the trading filter's refusal not applied to an
         order signed 'global'; not applied to a request that carries a
         key. So, G's table and property once more:
           * each state alone meets what `mmr to-market` sends; and an order
             that carries a key nobody asked for, and one that carries the
             right key with the approver tier on - each of some kind, from
             one of the three signers, standing in one of the three ways
             with the proposal requirement, all of which change from one
             state to the next; and, at night, an entry that asks for the
             overnight session (G meets such an entry by day);
           * B's property with the signer drawn from all three, a `mmr
             to-market` replacement among the entries, the request carrying
             either key or none;
           * and what ``test_expressive_gate_split`` states for two signers
             and no key. The server's own refusal - "this caller may not
             open" - is all that keeps a close whose position has gone
             since the first look from opening the other side: not applied
             to an order signed 'global', or to a request with a key, it
             was green there and on the two statements above, which hold
             the position still. So, for a request without authority to
             open - proposals required and none named, as `mmr to-market`
             sends with the requirement on, or an intent that could not be
             written down -, from any signer, with either key or none, and
             a position that moves after the first look: nothing opens
             against the position the server acts on, what reduces by both
             readings is placed, and no protective order goes out.

    The empty set is part of A and B: in this world an order that nothing
    forbids is placed whole, which is what makes "nothing was sent" mean a
    gate refused it.

    ``_GATES`` is the list of states pinned in this file, not a census of
    the system's refusals. Not in it: the per-strategy turnover cap (the
    account's is), an order-lifecycle tracker that reports itself unhealthy,
    an approver tier whose order cannot be valued - and the journal that
    fails once, which has section D to itself.

    One cell of C is left out, and reported to the owner rather than pinned
    either way: a resize trim is refused while the intent journal cannot be
    written (the in-memory emergency journal carries closes and protective
    orders, not trims).

    Not sent by any section, and said here: what changes the ORDER and not
    what is said about it - ``debug`` (the direct path moves a limit
    order's price away from the market for it) and ``stop_loss_percentage``
    (the direct path refuses any order that carries one); a direct request
    whose ``market_order`` contradicts its limit; an expressive request
    that names an intent and no proposal (no sender does). And under the
    two approver-tier states the key a request carries is the one the
    state names - none, or the wrong one.

    Deliberately outside: a LIMIT order with no market data (what such an
    order is worth to the gates differs between the two paths today - a
    valuation question with its own spec), an order whose position cannot be
    read (then nothing is provably a reduction), and working orders that
    compete for the same shares (reduction coordination has its own spec).
    Examples are derandomised: two runs execute the same cases.
"""
import asyncio
import dataclasses
import datetime as dt
import os
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from hypothesis import example
from hypothesis import given, settings, strategies as st

from order_paths_world import (
    NET_LIQUIDATION, QUOTES, actions, execution, instruments, option, positions, quantities, reducible,
    server, shares_sent, stock)
from order_paths_world import WorldBroken                                    # sections F and G
from test_direct_gate_moving_position import _AMOUNTS, _wanted              # section F: what an amount buys
from test_direct_gate_moving_position import _INTENT, _SAID, _SAYINGS       # section H: what a request says of itself
from test_expressive_gate_split import (                                     # section G: the kinds of entry
    _ENTRIES, _GOOD_TILL, _PROTECTIVE_ORDERS, _entries, _entry, _store_proposal)
from quote_support import live_now
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.trading_filter import TradingFilter

_OVERNIGHT = dt.datetime(2026, 12, 9, 3, 0, tzinfo=dt.timezone.utc)      # Tuesday 22:00 New York
_PATHS = ['direct', 'expressive']
_LIMITS = [None, 7.5, 12.0]                                              # None: a market order
_TABLE_LIMITS = [None, 9.0]


# --------------------------------------------------------------------------- the gate states

def _filter(**rules):
    async def arrange(trader, contract):
        trader.risk_gate.trading_filter = TradingFilter(**{rule: value(contract) for rule, value in rules.items()})
    return arrange


def _listing(contract):
    return contract.primaryExchange or contract.exchange


def _margin(preview=None, fails=None):
    async def arrange(trader, contract):
        trader.check_order_margin = AsyncMock(return_value=preview, side_effect=fails)
    return arrange


def _account(**changed):
    async def arrange(trader, contract):
        inputs = dataclasses.replace(trader.gather_risk_inputs(), **changed)
        trader.gather_risk_inputs = lambda: inputs
    return arrange


def _limit(**changed):
    async def arrange(trader, contract):
        for name, value in changed.items():
            setattr(trader.risk_gate.limits, name, value)
    return arrange


async def _no_market_data(trader, contract):
    async def snapshot(contract, delayed=False):
        raise RuntimeError('10197: market data is not available')
    trader.client.get_snapshot = snapshot
    trader.client.ib.tickers = lambda: []


async def _no_usable_quote(trader, contract):
    nan = float('nan')

    async def snapshot(contract, delayed=False):
        # ... received just now, and live data (tests/quote_support.py): it is its PRICES that are no price
        return live_now(SimpleNamespace(contract=contract, bid=nan, ask=-1.0, last=nan, close=None))
    trader.client.get_snapshot = snapshot
    trader.client.ib.tickers = lambda: []


async def _approval_required(trader, contract):
    trader.require_proposal_approval = True


def _approver_tier(key_sent):
    async def arrange(trader, contract):
        trader.approver_required_above_usd = 0.01
        trader.approver_key = 'the-server-secret'
        return {'approver_key': key_sent}
    return arrange


async def _restore_marker(trader, contract):
    marker = os.path.join(os.path.dirname(trader.duckdb_path), 'BROKER_RECONCILIATION_REQUIRED.json')
    with open(marker, 'w') as handle:
        handle.write('{}')


async def _audit_unavailable(trader, contract):
    def record(event, timeout=5.0):
        raise OSError('disk full')
    trader.order_tracker.record_submission = record


async def _journal_unavailable(trader, contract):
    await trader.unobserved_reduction_quantity(contract, 'SELL')       # it had read its reservations
    trader.server_order_journal = MagicMock(side_effect=OSError('disk unavailable'))


async def _overnight(trader, contract):
    trader._order_instant = lambda: _OVERNIGHT


async def _no_risk_gate(trader, contract):
    trader.risk_gate = None


def _always(contract, limit):
    return True


def _market_orders(contract, limit):
    return limit is None


def _stock_limit_orders(contract, limit):
    return limit is not None and contract.secType == 'STK'


# name -> (how the world gets into that state, what the refusal must mention, the orders it governs).
# Arranged in this order when several hold at once; the missing gate object goes last because
# the states before it configure the gate.
_GATES = {
    'symbol on the denylist': (_filter(denylist=lambda c: [c.symbol]), 'denylist', _always),
    'symbol not on the allowlist': (_filter(allowlist=lambda c: ['OTHER']), 'allowlist', _always),
    'security type denied': (_filter(deny_sec_types=lambda c: [c.secType]), 'sec_type', _always),
    'security type not allowed': (_filter(sec_types=lambda c: ['FUT']), 'sec_type', _always),
    'listing venue denied': (_filter(deny_exchanges=lambda c: [_listing(c)]), 'exchange', _always),
    'listing venue not allowed': (_filter(exchanges=lambda c: ['ASX']), 'exchange', _always),
    'margin preview fails': (_margin(fails=ConnectionError('whatIf failed')), 'margin', _always),
    'margin preview empty': (_margin(preview={}), 'margin', _always),
    'margin preview without an initial margin': (
        _margin(preview={'initMarginAfter': None, 'equityWithLoanAfter': NET_LIQUIDATION}), 'margin', _always),
    'margin preview not finite': (
        _margin(preview={'initMarginAfter': float('nan'), 'equityWithLoanAfter': NET_LIQUIDATION}),
        'margin', _always),
    'leverage limit breached': (
        _margin(preview={'initMarginAfter': 1.01 * NET_LIQUIDATION, 'equityWithLoanAfter': 2 * NET_LIQUIDATION}),
        'leverage', _always),
    'margin cushion breached': (
        _margin(preview={'initMarginAfter': 0.95 * NET_LIQUIDATION, 'equityWithLoanAfter': NET_LIQUIDATION}),
        'cushion', _always),
    'daily PnL unreadable': (_account(daily_pnl_evaluable=False), 'daily pnl', _always),
    'daily PnL not finite': (_account(daily_pnl=float('nan')), 'daily pnl', _always),
    'net liquidation unreadable': (
        _account(portfolio_value=0.0, portfolio_value_evaluable=False), 'netliquidation', _always),
    'net liquidation not finite': (_account(portfolio_value=float('nan')), 'netliquidation', _always),
    'daily loss limit breached': (_account(daily_pnl=-1000.01), 'daily loss', _always),
    'open orders at the limit': (_account(open_order_count=15), 'open orders', _always),
    'no market data': (_no_market_data, 'no price', _market_orders),
    'no usable quote': (_no_usable_quote, 'no price', _market_orders),
    'position cap exceeded': (_limit(max_position_size_pct=0.0), 'concentration', _always),
    'order rate exhausted': (_limit(max_signals_per_hour=0), 'rate limit', _always),
    'daily turnover cap exhausted': (_limit(max_daily_open_notional=0.01), 'turnover', _always),
    'proposal approval required': (_approval_required, 'proposal', _always),
    'approver tier, no key': (_approver_tier(''), 'approver', _always),
    'approver tier, wrong key': (_approver_tier('not-the-secret'), 'approver', _always),
    'restore marker present': (_restore_marker, 'reconciliation', _always),
    'submission audit unavailable': (_audit_unavailable, 'audit', _always),
    # No wording asserted: today the refused remainder of a crossing order is blamed on a
    # missing proposal rather than on the journal (reported, not pinned).
    'intent journal unavailable': (_journal_unavailable, None, _always),
    'overnight session': (_overnight, 'overnight', _stock_limit_orders),
    'no risk gate object': (_no_risk_gate, 'risk gate unavailable', _always),
}


def _place(path, gates, contract, held, action, quantity, limit, *, elsewhere=0.0):
    """Send the order with exactly ``gates`` in force. Returns (reply, total shares the broker was
    handed for it - and nothing else may have been)."""
    async def go(trader):
        arguments = {}
        for name, (arrange, _, _) in _GATES.items():
            if name in gates:
                arguments.update(await arrange(trader, contract) or {})
        api = TraderServiceApi(trader)
        if path == 'direct':
            return await api.place_order_simple(
                contract, action, equity_amount=None, quantity=quantity, limit_price=limit,
                market_order=limit is None, **arguments)
        return await api.place_expressive_order(contract, action, quantity, execution(limit), **arguments)

    with server([held], contract, elsewhere=elsewhere) as trader:
        result = asyncio.run(go(trader))
        return result, shares_sent(trader, contract, action)


def _report(result):
    """The two-halves report of a crossing order, wherever this path puts it."""
    return result.obj if isinstance(result.obj, dict) else result.execution_outcome


# --------------------------------------------------------------------------- A. the table

# (what the order is, position, action, quantity, shares that reduce)
_ORDERS = [
    ('opens a long', 0.0, 'BUY', 12.0, 0.0),
    ('opens a short', 0.0, 'SELL', 12.0, 0.0),
    ('adds to a long', 30.0, 'BUY', 5.0, 0.0),
    ('crosses from long to short', 30.5, 'SELL', 50.25, 30.5),
    ('crosses from short to long', -30.5, 'BUY', 50.25, 30.5),
    ('closes a long', 30.0, 'SELL', 30.0, 30.0),
    ('trims a short', -30.0, 'BUY', 12.5, 12.5),
]


@pytest.mark.parametrize('path', _PATHS)
@pytest.mark.parametrize('gate', sorted(_GATES))
def test_each_gate_alone_refuses_what_opens_and_nothing_that_reduces(gate, path):
    _, mention, governs = _GATES[gate]
    wrong, checked = [], 0
    for instrument in (stock, option):
        for limit in _TABLE_LIMITS:
            if not governs(instrument(), limit):
                continue
            for what, held, action, quantity, reducing in _ORDERS:
                checked += 1
                result, sent = _place(path, {gate}, instrument(), held, action, quantity, limit)
                case = f'{instrument.__name__} {"MKT" if limit is None else f"LMT {limit}"}, {what}'
                reply = str(result.error or '').lower()
                if sent != reducing:
                    wrong.append(f'{case}: {sent} shares reached the broker, {reducing} reduce the position')
                elif reducing == quantity and not result.is_success():
                    wrong.append(f'{case}: the reduction was placed but reported as a failure ({result.error})')
                elif reducing == 0.0 and result.is_success():
                    wrong.append(f'{case}: nothing was placed and the reply says success')
                elif 0.0 < reducing < quantity and (_report(result)['opening']['status'] != 'REJECTED'
                                                    or _report(result)['reduction']['status'] != 'SUBMITTED'):
                    wrong.append(f'{case}: the reply does not say "closed, opening refused" ({_report(result)})')
                elif reducing < quantity and mention and mention not in reply:
                    wrong.append(f'{case}: the refusal does not mention {mention!r} ({result.error})')
    assert checked, f'[{gate}] governs no order in the table'
    assert not wrong, f'[{gate}] on the {path} path:\n  ' + '\n  '.join(wrong)


@pytest.mark.parametrize('path', _PATHS)
def test_control_with_every_gate_open_each_of_those_orders_is_placed_whole(path):
    """The other half of the table: nothing in this world refuses these orders
    by itself."""
    wrong = []
    for instrument in (stock, option):
        for limit in _TABLE_LIMITS:
            for what, held, action, quantity, _ in _ORDERS:
                result, sent = _place(path, set(), instrument(), held, action, quantity, limit)
                if sent != quantity or not result.is_success():
                    wrong.append(
                        f'{instrument.__name__} {limit}, {what}: {sent} of {quantity} placed ({result.error})')
    assert not wrong, f'on the {path} path, with every gate open:\n  ' + '\n  '.join(wrong)


# --------------------------------------------------------------------------- B. the property

_GATE_SETS = st.one_of(
    st.just(frozenset()),
    st.sampled_from(sorted(_GATES)).map(lambda gate: frozenset([gate])),
    st.sets(st.sampled_from(sorted(_GATES)), min_size=1, max_size=3).map(frozenset))


@settings(max_examples=400, deadline=None, derandomize=True)
@given(path=st.sampled_from(_PATHS), instrument=instruments, held=positions, elsewhere=positions,
       action=actions, quantity=quantities, limit=st.sampled_from(_LIMITS), gates=_GATE_SETS)
def test_an_opening_share_needs_every_gate_and_a_reducing_share_needs_none(
        path, instrument, held, elsewhere, action, quantity, limit, gates):
    contract = instrument()
    in_force = {gate for gate in gates if _GATES[gate][2](contract, limit)}
    result, sent = _place(path, in_force, contract, held, action, quantity, limit, elsewhere=elsewhere)
    reducing = min(quantity, reducible(action, held))
    situation = (f'{path} path, held {held}: {action} {quantity} {contract.secType} '
                 f'{"MKT" if limit is None else f"LMT {limit}"} under {sorted(in_force) or "no gate state"}')
    assert sent >= reducing - 1e-9, (
        f'{situation}: {reducing} shares reduce the position and {sent} were placed - '
        f'an exit was refused ({result.error})')
    if in_force:
        assert sent <= reducing + 1e-9, (
            f'{situation}: {sent - reducing} shares of NEW exposure reached the broker')
    else:
        assert sent == pytest.approx(quantity, abs=1e-9), (
            f'{situation}: only {sent} placed ({result.error})')


# --------------------------------------------------------------------------- C. every door

def _beyond_the_market(contract, side):
    """A resting price on the far side of the quote: below the bid to sell, above the ask to buy."""
    return 0.5 * QUOTES[contract.conId]['bid'] if side == 'SELL' else 2.0 * QUOTES[contract.conId]['ask']


async def _by_direct_order(api, contract, held, side, quantity):
    return await api.place_order_simple(
        contract, side, equity_amount=None, quantity=quantity, limit_price=None, market_order=True)


async def _by_expressive_order(api, contract, held, side, quantity):
    return await api.place_expressive_order(contract, side, quantity, execution())


async def _by_emergency_close(api, contract, held, side, quantity):
    return await api.emergency_close_position(contract.conId, quantity, 'orb_audit', 'emergency-close')


async def _by_protective_stop(api, contract, held, side, quantity):
    return await api.place_standalone_order(
        contract, side, quantity, 'STP', aux_price=_beyond_the_market(contract, side))


async def _by_protective_limit(api, contract, held, side, quantity):
    take_profit = _beyond_the_market(contract, 'BUY' if side == 'SELL' else 'SELL')
    return await api.place_standalone_order(contract, side, quantity, 'LMT', limit_price=take_profit)


async def _by_resize(api, contract, held, side, quantity):
    return await api.resize_position(contract, held - quantity if held > 0 else held + quantity)


_DOORS = {
    'direct order': _by_direct_order,
    'expressive order': _by_expressive_order,
    'emergency close': _by_emergency_close,
    'protective stop': _by_protective_stop,
    'protective limit': _by_protective_limit,
    'resize trim': _by_resize,
}
_NOT_PINNED = {('resize trim', 'intent journal unavailable')}       # see the module docstring


def _reduce(door, gates, contract, held, quantity):
    """Ask ``door`` to reduce ``held`` by ``quantity`` with ``gates`` in force - every one of them,
    whether or not it governs an order of this kind. Returns (reply, shares sent on the reducing
    side - and nothing else may have been)."""
    side = 'SELL' if held > 0 else 'BUY'

    async def go(trader):
        for name, (arrange, _, _) in _GATES.items():
            if name in gates:
                await arrange(trader, contract)
        return await _DOORS[door](TraderServiceApi(trader), contract, held, side, quantity)

    with server([held], contract) as trader:
        result = asyncio.run(go(trader))
        return result, shares_sent(trader, contract, side)


@pytest.mark.parametrize('gate', sorted(_GATES))
def test_each_gate_alone_refuses_no_reduction_through_any_door(gate):
    wrong = []
    for door in _DOORS:
        if (door, gate) in _NOT_PINNED:
            continue
        for instrument in (stock, option):
            for held, quantity in ((30.0, 12.5), (-30.5, 30.5)):
                result, sent = _reduce(door, {gate}, instrument(), held, quantity)
                if sent != quantity or not result.is_success():
                    wrong.append(f'{door}, {instrument.__name__}, held {held}: {sent} of {quantity} placed '
                                 f'({result.error})')
    assert not wrong, f'[{gate}] stood in the way of a reduction:\n  ' + '\n  '.join(wrong)


@settings(max_examples=300, deadline=None, derandomize=True)
@given(door=st.sampled_from(sorted(_DOORS)), instrument=instruments,
       held=positions.filter(lambda position: position != 0.0),
       fraction=st.one_of(st.just(1.0), st.floats(min_value=0.01, max_value=1.0)), gates=_GATE_SETS)
def test_a_reduction_is_placed_through_every_door_whatever_the_gates_say(door, instrument, held, fraction, gates):
    gates = {gate for gate in gates if (door, gate) not in _NOT_PINNED}
    quantity = abs(held) * fraction or abs(held)         # the smallest position has no smaller part
    result, sent = _reduce(door, gates, instrument(), held, quantity)
    situation = f'{door}, held {held}, reducing by {quantity} under {sorted(gates) or "no gate state"}'
    assert sent == pytest.approx(quantity, abs=1e-9), (
        f'{situation}: {sent} placed - an exit was refused ({result.error})')
    assert result.is_success(), f'{situation}: placed, and reported as {result.error!r}'


# --------------------------------------------------------------------------- D. the journal that fails once
#
# Deliberately outside: a request sized by an AMOUNT. As the journal fails, the server asks
# whether the order reduces the position before the amount has been given a size, and
# refuses it - a close among them (`mmr sell AUDIT --amount 1015` against 500 held sends
# nothing). Reported to the owner, not pinned either way.
#
# That last sentence was the package's, and is no longer so. Section D still sends quantities
# only; but the follow-up pinned the amount in section F, for the outage that lasts and for the
# journal that fails once alike: nothing of such an amount opens (asserted), and the close that
# is refused today is stated as it should be - placed - under the strict expected-failure marker
# NEW-WP-05-1, with the control beside it that makes it a defect and not a policy.

async def _journal_fails_once(trader, contract):
    """The durable intent journal fails when the next order claims its intent, and answers
    again from then on. Returns the claims it failed: one, if the case happened as told."""
    journal = trader.server_order_journal()
    claim, failed = journal.claim, []

    def fails_once(*arguments):
        if failed:
            return claim(*arguments)
        failed.append(arguments)
        raise sqlite3.OperationalError('database is locked')

    journal.claim = fails_once
    return failed


def _place_as_the_journal_fails(path, held_per_read, contract, action, quantity, limit, *,
                                gates=frozenset(), elsewhere=0.0):
    """Send the order as the journal fails once, with ``gates`` in force besides, against a
    position of ``held_per_read[0]`` at the first read - the one taken as the journal fails,
    unless one of ``gates`` looks earlier - and ``held_per_read[-1]`` from then on. Returns
    (reply, total shares the broker was handed for it - and nothing else may have been - and
    the claims the journal failed)."""
    async def go(trader):
        failed = await _journal_fails_once(trader, contract)       # first: a state below may take the journal away
        arguments = {}
        for name, (arrange, _, _) in _GATES.items():
            if name in gates:
                arguments.update(await arrange(trader, contract) or {})
        api = TraderServiceApi(trader)
        if path == 'direct':
            return failed, await api.place_order_simple(
                contract, action, equity_amount=None, quantity=quantity, limit_price=limit,
                market_order=limit is None, **arguments)
        return failed, await api.place_expressive_order(contract, action, quantity, execution(limit), **arguments)

    with server(held_per_read, contract, elsewhere=elsewhere) as trader:
        failed, result = asyncio.run(go(trader))
        return result, shares_sent(trader, contract, action), failed


def _halves(result):
    """(status of the reduction, status of the opening half) as the reply to a crossing order
    reports them, wherever this path puts the report; Nones when it carries none."""
    report = result.obj if isinstance(result.obj, dict) else getattr(result, 'execution_outcome', None)
    return tuple((report or {}).get(half, {}).get('status') for half in ('reduction', 'opening'))


@pytest.mark.parametrize('path', _PATHS)
def test_as_the_journal_fails_once_what_opens_is_refused_and_nothing_that_reduces(path):
    """The table of A for the outage that has passed by the time the order is judged: the
    journal answers again, every gate is open - and still only what reduces may go out."""
    wrong = []
    for instrument in (stock, option):
        for limit in _TABLE_LIMITS:
            for what, held, action, quantity, reducing in _ORDERS:
                result, sent, failed = _place_as_the_journal_fails(
                    path, [held], instrument(), action, quantity, limit)
                case = f'{instrument.__name__} {"MKT" if limit is None else f"LMT {limit}"}, {what}'
                if len(failed) != 1:
                    wrong.append(f'{case}: not the case told - the journal failed {len(failed)} claims')
                elif sent != reducing:
                    wrong.append(f'{case}: {sent} shares reached the broker, {reducing} reduce the position')
                elif reducing == quantity and not result.is_success():
                    wrong.append(f'{case}: the reduction was placed but reported as a failure ({result.error})')
                elif reducing == 0.0 and result.is_success():
                    wrong.append(f'{case}: nothing was placed and the reply says success')
                elif 0.0 < reducing < quantity and _halves(result) != ('SUBMITTED', 'REJECTED'):
                    wrong.append(f'{case}: the reply does not say "closed, opening refused" ({_halves(result)})')
    assert not wrong, f'as the journal fails once, on the {path} path:\n  ' + '\n  '.join(wrong)


@st.composite
def _moved_since_the_first_read(draw):
    """(position at the first read, position at every later one, action, quantity). Equal
    positions a third of the time; the quantity often exactly one of them."""
    at_first = draw(positions)
    later = draw(st.one_of(st.just(at_first), positions, positions))
    edges = [abs(held) for held in (at_first, later) if held]
    quantity = draw(st.one_of(quantities, *([st.sampled_from(edges)] if edges else [])))
    return at_first, later, draw(actions), quantity


@settings(max_examples=300, deadline=None, derandomize=True)
@given(path=st.sampled_from(_PATHS), instrument=instruments, moving=_moved_since_the_first_read(),
       elsewhere=positions, limit=st.sampled_from(_LIMITS), gates=_GATE_SETS)
def test_as_the_journal_fails_once_no_opening_share_and_every_reducing_share(
        path, instrument, moving, elsewhere, limit, gates):
    """Whatever else is in force, and wherever the position has gone since the journal failed:
    nothing beyond the request and nothing that opens exposure against the position the
    server acts on; and what reduces by both readings is placed.

    (On the direct path a quote is awaited between the journal's failure and the server's
    read, so the position can move there. On the expressive path the two reads follow each
    other without a pause; the move is drawn all the same, as ``test_expressive_gate_split``
    draws it, and the rule holds.)"""
    contract = instrument()
    at_first, later, action, quantity = moving
    in_force = {gate for gate in gates if _GATES[gate][2](contract, limit)}
    result, sent, _ = _place_as_the_journal_fails(
        path, [at_first, later], contract, action, quantity, limit, gates=in_force, elsewhere=elsewhere)
    situation = (f'{path} path as the journal fails once, read {at_first} then {later}: {action} {quantity} '
                 f'{contract.secType} {"MKT" if limit is None else f"LMT {limit}"} under '
                 f'{sorted(in_force) or "no other state"}')
    may_go = min(quantity, reducible(action, later))
    assert sent <= may_go + 1e-9, (
        f'{situation}: {sent} shares reached the broker - {sent - may_go} of them NEW exposure, sent with '
        f'no intent written down')
    owed = min(may_go, reducible(action, at_first))
    assert sent >= owed - 1e-9, (
        f'{situation}: {owed} shares reduce the position by both readings and {sent} were placed - '
        f'an exit was refused ({result.error})')


@pytest.mark.parametrize('instrument, held, action, quantity', [
    pytest.param(stock, 100.0, 'SELL', 110.0, id='long-in-the-stock'),
    pytest.param(option, -30.5, 'BUY', 50.25, id='short-in-the-option')])
def test_a_direct_order_that_crosses_the_position_as_the_journal_fails_only_closes(
        instrument, held, action, quantity):
    """`mmr sell AUDIT --quantity 110` against 100 held. The journal is back before the ten
    that open a short are judged, and every gate is open: only the order's having been taken
    up as a reduction keeps them from the broker. (And the same in option contracts, the
    other way round.) By name, because this is the case the review found nothing held."""
    result, sent, failed = _place_as_the_journal_fails('direct', [held], instrument(), action, quantity, None)
    assert len(failed) == 1, 'not the case told: the journal did not fail this order\'s claim'
    assert sent == abs(held), (
        f'held {held}: {action} {quantity} put {sent} at the broker - {sent - abs(held)} of it a new position')
    assert _halves(result) == ('SUBMITTED', 'REJECTED'), result.error


def test_a_direct_order_that_opens_as_the_journal_fails_is_refused():
    result, sent, failed = _place_as_the_journal_fails('direct', [0.0], stock(), 'BUY', 12.0, None)
    assert len(failed) == 1, 'not the case told: the journal did not fail this order\'s claim'
    assert sent == 0.0
    assert not result.is_success()


def test_a_direct_order_that_closes_as_the_journal_fails_is_placed_whole():
    """The other half: a journal that cannot be written never strands an exit."""
    result, sent, failed = _place_as_the_journal_fails('direct', [100.0], stock(), 'SELL', 100.0, None)
    assert len(failed) == 1, 'not the case told: the journal did not fail this order\'s claim'
    assert sent == 100.0
    assert result.is_success(), result.error


# --------------------------------------------------------------------------- E. what the request says of itself

def _place_direct(gates, contract, held_per_read, action, quantity, limit, *, asking):
    """The order through the direct RPC with ``gates`` in force; ``asking``: the request carries
    ``skip_risk_gate=True``. Returns (whether the reply says it was placed, total shares the
    broker was handed for it - and nothing else may have been)."""
    async def go(trader):
        arguments = {'skip_risk_gate': True} if asking else {}
        for name, (arrange, _, _) in _GATES.items():
            if name in gates:
                arguments.update(await arrange(trader, contract) or {})
        return await TraderServiceApi(trader).place_order_simple(
            contract, action, equity_amount=None, quantity=quantity, limit_price=limit,
            market_order=limit is None, **arguments)

    with server(held_per_read, contract) as trader:
        result = asyncio.run(go(trader))
        return result.is_success(), shares_sent(trader, contract, action)


@pytest.mark.parametrize('gate', sorted(_GATES))
def test_a_request_that_asks_to_skip_the_gates_is_treated_like_any_other(gate):
    """Under each state the same shares reach the broker with the flag as without it, and the
    reply succeeds or fails alike - for the close the flag still arrives on, too. The stock at
    market and the option at a limit, where the state governs them."""
    _, _, governs = _GATES[gate]
    wrong, checked = [], 0
    for instrument, preferred in ((stock, (None, 9.0)), (option, (9.0, None))):
        governed = [limit for limit in preferred if governs(instrument(), limit)]
        for what, held, action, quantity, _ in _ORDERS if governed else ():
            checked += 1
            plain, asking = (_place_direct({gate}, instrument(), [held], action, quantity, governed[0], asking=flag)
                             for flag in (False, True))
            if asking != plain:
                wrong.append(f'{instrument.__name__} {"MKT" if governed[0] is None else f"LMT {governed[0]}"}, '
                             f'{what}: (placed, shares) is {plain}, and {asking} for the request that asks')
    assert checked, f'[{gate}] governs no order in the table'
    assert not wrong, f'[{gate}] a request changed what became of it by asking:\n  ' + '\n  '.join(wrong)


@settings(max_examples=150, deadline=None, derandomize=True)
@example(instrument=stock, moving=(30.5, 0.0, 'SELL', 50.25), limit=None,
         gates=frozenset(['proposal approval required']))
@given(instrument=instruments, moving=_moved_since_the_first_read(), limit=st.sampled_from(_LIMITS),
       gates=_GATE_SETS)
def test_asking_to_skip_the_gates_changes_nothing_wherever_the_position_goes(instrument, moving, limit, gates):
    """The same for any set of states, any order, and a position that moves after the first
    read of it. Pinned: a crossing order that needs a proposal for its opening half, the
    position gone by the time the server builds it - what is left is a pure open, refused by
    the server itself, flag or no flag."""
    contract = instrument()
    at_first, later, action, quantity = moving
    in_force = {gate for gate in gates if _GATES[gate][2](contract, limit)}
    plain, asking = (_place_direct(in_force, contract, [at_first, later], action, quantity, limit, asking=flag)
                     for flag in (False, True))
    assert asking == plain, (
        f'read {at_first} then {later}: {action} {quantity} {contract.secType} '
        f'{"MKT" if limit is None else f"LMT {limit}"} under {sorted(in_force) or "no gate state"}: '
        f'(placed, shares) is {plain}, and {asking} for the request that asks to skip the gates')


def test_control_with_every_gate_open_a_request_that_asks_to_skip_them_is_placed_whole():
    """The flag is no reason to refuse, either: `mmr close-all-positions` sends it with every close."""
    wrong = []
    for instrument, limit in ((stock, None), (option, 9.0)):
        for what, held, action, quantity, _ in _ORDERS:
            outcome = _place_direct(set(), instrument(), [held], action, quantity, limit, asking=True)
            if outcome != (True, quantity):
                wrong.append(f'{instrument.__name__}, {what}: (placed, shares) is {outcome}, not {(True, quantity)}')
    assert not wrong, 'with every gate open, a request that asks to skip them:\n  ' + '\n  '.join(wrong)


# --------------------------------------------------------------------------- F. sized by an amount
#
# What an amount buys is ``_wanted`` of ``test_direct_gate_moving_position``: whole shares at the
# side of the quote the order pays, as the direct path sizes an amount today, whatever limit the
# order carries. (That rule is an open question for the owner - see there; if it changes, the
# sizes written down below change with it, through the revision protocol.)
# 1015 / 515 / 2015 / 765 / 265 CAD are 812 / 412 / 1612 / 612 / 212 USD; a share of the stock is
# bought at 10 and sold at 8, a contract of the option (100 shares) at 250 and 150.

# (instrument, what the order is, position, action, amount in CAD, the whole shares or contracts
# it buys, how many of them reduce the position)
_AMOUNT_ORDERS = [
    (stock, 'opens a long', 0.0, 'BUY', 1015.0, 81.0, 0.0),
    (stock, 'opens a short', 0.0, 'SELL', 515.0, 51.0, 0.0),
    (stock, 'adds to a long', 30.0, 'BUY', 265.0, 21.0, 0.0),
    (stock, 'crosses from long to short', 30.5, 'SELL', 1015.0, 101.0, 30.5),
    (stock, 'crosses from short to long', -30.5, 'BUY', 515.0, 41.0, 30.5),
    (stock, 'closes a long', 101.0, 'SELL', 1015.0, 101.0, 101.0),
    (stock, 'trims a short', -300.0, 'BUY', 2015.0, 161.0, 161.0),
    (option, 'opens a long', 0.0, 'BUY', 1015.0, 3.0, 0.0),
    (option, 'opens a short', 0.0, 'SELL', 515.0, 2.0, 0.0),
    (option, 'adds to a long', 30.0, 'BUY', 765.0, 2.0, 0.0),
    (option, 'crosses from long to short', 2.5, 'SELL', 1015.0, 5.0, 2.5),
    (option, 'crosses from short to long', -0.5, 'BUY', 2015.0, 6.0, 0.5),
    (option, 'closes a long', 10.0, 'SELL', 2015.0, 10.0, 10.0),
    (option, 'trims a short', -30.0, 'BUY', 515.0, 1.0, 1.0),
]
_NO_QUOTE = ('no market data', 'no usable quote')
_JOURNAL = 'intent journal unavailable'
_FAILS_ONCE = 'the intent journal fails once'       # section D's state: not in _GATES, arranged on its own

# What a direct request can call itself (``algo_name``), as ``test_direct_gate_moving_position``
# draws it: the operator's commands, the proposal pipeline, a strategy, the owner of a bystander
# order in this world, a name nobody uses, nothing at all, padding.
_LABELS = ['global', 'proposal', 'orb_audit', 'orb_bystander', 'operator', '', ' padded ']

_STATES = sorted(_GATES) + [_FAILS_ONCE]             # every state of the file: _GATES, and section D's


def _in_turn(things, turn):
    """``things``, starting with the one whose turn it is: the tables of F and G change what
    they send from one row to the next like the squares of a board."""
    return things[turn % len(things):] + things[:turn % len(things)] if things else things


_NEW_WP_05_1 = pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'NEW-WP-05-1: a direct order sized by an AMOUNT that reduces the position is refused while the intent '
    'journal cannot be written. The server asks whether the order reduces before the amount has a size '
    '(order_reduces_exposure with quantity None answers no), so the in-memory emergency journal never '
    'carries it: an exit refused, where the same close sized by a quantity goes out.'))


def _place_amount(states, contract, held, action, amount, limit, *, quantity=None, elsewhere=0.0, **request):
    """As ``_place`` on the direct path, for an order that carries an ``amount`` (the account's
    base currency) and no quantity - or, where ``quantity`` is given, both. ``states``: gate
    states, and ``_FAILS_ONCE`` for the journal that fails as this order claims its intent and
    answers again afterwards."""
    async def go(trader):
        failed = await _journal_fails_once(trader, contract) if _FAILS_ONCE in states else None
        arguments = dict(request)
        for name, (arrange, _, _) in _GATES.items():
            if name in states:
                arguments.update(await arrange(trader, contract) or {})
        result = await TraderServiceApi(trader).place_order_simple(
            contract, action, equity_amount=amount, quantity=quantity, limit_price=limit,
            market_order=limit is None, **arguments)
        if failed is not None and len(failed) != 1:
            raise WorldBroken(f'not the case told: the journal failed {len(failed)} claims of this order')
        return result

    with server([held], contract, elsewhere=elsewhere) as trader:
        result = asyncio.run(go(trader))
        return result, shares_sent(trader, contract, action)


def _amounts_under(state, *, what_reduces=True, with_the_quantity=False):
    """A's table for direct orders sized by an amount, with ``state`` alone in force. Returns what
    is wrong, one line per order, and how many orders the state governs. ``what_reduces=False``
    leaves out everything the table says of the shares that REDUCE the position (NEW-WP-05-1)
    and keeps the rest: no share that opens is sent, and an order that only opens fails.
    ``with_the_quantity``: the request carries the quantity its amount buys as well, and each
    order is asked once - at market or at a limit by turns, whichever the state governs."""
    mention, governs = _GATES[state][1:] if state in _GATES else (None, _always)
    wrong, checked = [], 0
    for number, (instrument, what, held, action, amount, bought, reducing) in enumerate(_AMOUNT_ORDERS):
        governed = [limit for limit in _TABLE_LIMITS if governs(instrument(), limit)]
        for limit in _in_turn(governed, number)[:1] if with_the_quantity else governed:
            checked += 1
            result, sent = _place_amount({state}, instrument(), held, action, amount, limit,
                                         quantity=bought if with_the_quantity else None)
            case = (f'{instrument.__name__} {"MKT" if limit is None else f"LMT {limit}"}, {what} for {amount} CAD '
                    f'({bought} at this quote)')
            reply = str(result.error or '').lower()
            if sent > reducing:
                wrong.append(f'{case}: {sent} reached the broker, {reducing} reduce the position - '
                             f'{sent - reducing} of NEW exposure')
            elif reducing == 0.0 and result.is_success():
                wrong.append(f'{case}: nothing was placed and the reply says success')
            elif not what_reduces:
                continue
            elif sent != reducing:
                wrong.append(f'{case}: {sent} reached the broker, {reducing} reduce the position - '
                             f'an exit was refused ({result.error})')
            elif reducing == bought and not result.is_success():
                wrong.append(f'{case}: the reduction was placed but reported as a failure ({result.error})')
            elif 0.0 < reducing < bought and _halves(result) != ('SUBMITTED', 'REJECTED'):
                wrong.append(f'{case}: the reply does not say "closed, opening refused" ({_halves(result)})')
            elif reducing < bought and mention and mention not in reply:
                wrong.append(f'{case}: the refusal does not mention {mention!r} ({result.error})')
    return wrong, checked


@pytest.mark.parametrize('gate', sorted(set(_GATES) - set(_NO_QUOTE) - {_JOURNAL}))
def test_each_gate_alone_refuses_what_an_amount_opens_and_nothing_it_reduces(gate):
    """A's table for `mmr buy` / `sell --amount`: an amount that opens sends nothing and the reply
    names the gate; one that crosses the position sends exactly the shares that close it; one that
    only closes is sent whole, as large as the amount buys."""
    wrong, checked = _amounts_under(gate)
    assert checked, f'[{gate}] governs no order in the table'
    assert not wrong, f'[{gate}] and an order sized by an amount:\n  ' + '\n  '.join(wrong)


def test_control_with_every_gate_open_each_amount_is_placed_whole_at_its_size():
    """The other half of the table, and the check of its sizes: nothing in this world refuses
    these orders by itself, each is as large as its amount buys, and one that crosses the
    position goes out as its two halves - the shares that close and the shares that open."""
    wrong = []
    for limit in _TABLE_LIMITS:
        for instrument, what, held, action, amount, bought, reducing in _AMOUNT_ORDERS:
            contract = instrument()
            assert bought == _wanted(contract, action, None, amount), f'the table is wrong about {what}'
            assert reducing == min(bought, reducible(action, held)), f'the table is wrong about {what}'
            result, sent = _place_amount(set(), contract, held, action, amount, limit)
            case = f'{instrument.__name__} {limit}, {what} for {amount} CAD'
            if sent != bought or not result.is_success():
                wrong.append(f'{case}: {sent} of {bought} placed ({result.error})')
            elif 0.0 < reducing < bought and _halves(result) != ('SUBMITTED', 'SUBMITTED'):
                wrong.append(f'{case}: not placed as the shares that close and the shares that open '
                             f'({_halves(result)})')
    assert not wrong, 'with every gate open, an order sized by an amount:\n  ' + '\n  '.join(wrong)


@pytest.mark.parametrize('gate', _NO_QUOTE)
def test_a_market_order_sized_by_an_amount_has_no_size_without_a_quote(gate):
    """The carve-out of F, asserted: with no price to divide the amount by there is no order.
    Nothing is sent - not what would open, and not what would close either, because nobody can
    say how much that is - and the reply is a failure."""
    wrong = []
    for instrument, what, held, action, amount, _, _ in _AMOUNT_ORDERS:
        result, sent = _place_amount({gate}, instrument(), held, action, amount, None)
        if sent != 0.0:
            wrong.append(f'{instrument.__name__}, {what} for {amount} CAD: {sent} reached the broker - an '
                         f'order of a size nobody chose')
        elif result.is_success():
            wrong.append(f'{instrument.__name__}, {what} for {amount} CAD: nothing was placed and the reply '
                         f'says success')
    assert not wrong, f'[{gate}] and a market order sized by an amount:\n  ' + '\n  '.join(wrong)


@pytest.mark.parametrize('state', [_JOURNAL, _FAILS_ONCE])
def test_while_the_intent_journal_cannot_be_written_nothing_of_an_amount_opens(state):
    """The half of the table that holds for an amount in this state - for the outage that lasts
    and for the journal that fails once, as the order claims its intent."""
    wrong, checked = _amounts_under(state, what_reduces=False)
    assert checked and not wrong, f'[{state}] and an order sized by an amount:\n  ' + '\n  '.join(wrong)


@_NEW_WP_05_1
@pytest.mark.parametrize('state', [_JOURNAL, _FAILS_ONCE])
def test_while_the_intent_journal_cannot_be_written_an_amount_that_reduces_is_still_placed(state):
    """The other half, as it should be: a journal that cannot be written never strands an exit,
    however the exit was sized. `mmr sell AUDIT --amount 1015` against 101 held is a close of 101
    shares; today it answers 'Cannot durably claim intent' and nothing is sent, while
    `mmr sell AUDIT --quantity 101` in the same state is placed."""
    wrong, checked = _amounts_under(state)
    assert checked and not wrong, f'[{state}] and an order sized by an amount:\n  ' + '\n  '.join(wrong)


@pytest.mark.parametrize('instrument, held, action, amount, bought', [
    pytest.param(stock, 101.0, 'SELL', 1015.0, 101.0, id='long-in-the-stock-exactly'),
    pytest.param(option, -30.0, 'BUY', 515.0, 1.0, id='short-in-the-option-part')])
def test_control_the_same_amount_is_placed_in_the_same_outage_once_something_has_sized_it(
        instrument, held, action, amount, bought):
    """The comparison that makes NEW-WP-05-1 a defect and not a policy. The same close, the same
    outage: with proposals required the RPC gate gives the amount its size before the server is
    asked to carry the order, and it is placed; and so is the order of that size sent as a
    quantity. Only the amount nobody sized first is refused."""
    contract = instrument()
    result, sent = _place_amount({_JOURNAL, 'proposal approval required'}, contract, held, action, amount, None)
    assert sent == bought and result.is_success(), (
        f'held {held}: {action} for {amount} CAD with proposals required: {sent} placed ({result.error})')
    result, sent = _place('direct', {_JOURNAL}, contract, held, action, bought, None)
    assert sent == bought and result.is_success(), f'held {held}: {action} {bought}: {sent} placed ({result.error})'


@pytest.mark.parametrize('state', _STATES)
def test_each_state_alone_and_an_order_that_carries_a_quantity_and_an_amount(state):
    """`mmr sell AUDIT --quantity 101 --amount 1015`: the wire carries both, and so does the SDK
    when it is given both. Which of the two then sizes the order is not this file's business;
    here they agree - the quantity is what the amount buys - so it is the same order either
    way, and A's table holds for it under every state without a carve-out: such an order has a
    size before anyone has to ask the quote, or the journal, about it. What the reviewed tests
    left open is the request and not the order: "an amount is present" keys a wrong branch as
    well as "no quantity is" does."""
    wrong, checked = _amounts_under(state, with_the_quantity=True)
    assert checked, f'[{state}] governs no order in the table'
    assert not wrong, f'[{state}] and an order that carries a quantity and an amount:\n  ' + '\n  '.join(wrong)


@settings(max_examples=300, deadline=None, derandomize=True)
@given(instrument=instruments, held=positions, elsewhere=positions, action=actions, amount=_AMOUNTS,
       with_the_quantity=st.booleans(), limit=st.sampled_from(_LIMITS), label=st.sampled_from(_LABELS),
       gates=_GATE_SETS)
def test_an_opening_share_of_an_amount_needs_every_gate_and_a_reducing_share_needs_none(
        instrument, held, elsewhere, action, amount, with_the_quantity, limit, label, gates):
    """B, for a direct order that carries an amount, under whatever label the request gives
    itself: the shares that reach the broker are the shares of it that reduce the position,
    plus the shares that open if and only if no state is in force. Half the requests carry the
    quantity their amount buys as well (not an amount too small for one share: with a zero
    quantity that is BUG-02's request, pinned elsewhere). For those there is no carve-out; for
    an amount alone, F's three: without a quote a market order has no size and nothing is
    sent, and while the intent journal is unavailable only "nothing opens" is asserted
    (NEW-WP-05-1)."""
    contract = instrument()
    bought = _wanted(contract, action, None, amount)
    quantity = bought if with_the_quantity and bought >= 1.0 else None
    in_force = {gate for gate in gates if _GATES[gate][2](contract, limit)}
    result, sent = _place_amount(in_force, contract, held, action, amount, limit, quantity=quantity,
                                 elsewhere=elsewhere, algo_name=label)
    reducing = min(bought, reducible(action, held))
    situation = (f'held {held}: {action} quantity={quantity!r} for {amount} CAD ({bought} at this quote) '
                 f'{contract.secType} {"MKT" if limit is None else f"LMT {limit}"} calling itself {label!r} under '
                 f'{sorted(in_force) or "no gate state"}')
    if quantity is None and in_force & set(_NO_QUOTE):
        assert sent == 0.0, f'{situation}: {sent} reached the broker - an order of a size nobody chose'
        assert not result.is_success(), f'{situation}: nothing was placed and the reply says success'
        return
    if in_force:
        assert sent <= reducing + 1e-9, (
            f'{situation}: {sent - reducing} shares of NEW exposure reached the broker')
    else:
        assert sent == pytest.approx(bought, abs=1e-9), f'{situation}: only {sent} placed ({result.error})'
    if quantity is not None or _JOURNAL not in in_force:
        assert sent >= reducing - 1e-9, (
            f'{situation}: {reducing} shares reduce the position and {sent} were placed - '
            f'an exit was refused ({result.error})')


# --------------------------------------------------------------------------- G. whoever sends it, whatever it is
#
# A request, as the wire carries it:
#   direct      (label, limit, names its intent) - what the order calls itself; None for a
#               market order; whether the client names the intent, as the SDK always does;
#   expressive  (owner, entry, authority) - who signs it, what `_entry` of
#               ``test_expressive_gate_split`` is asked for, and how the request stands with
#               `require_proposal_approval`.

_OWNERS = ['proposal', 'orb_audit']                  # the operator's `approve`; a strategy's executor
# The kinds of entry of ``test_expressive_gate_split``, and two more: `propose --tif` also writes
# IOC and OPG, and no kind there carries either.
_KINDS = {**_ENTRIES,
          'market, immediate or cancel': dict(tif='IOC'),
          'limit with a stop, at the open': dict(order_type='LIMIT', exit_type='STOP_LOSS', tif='OPG')}
_TIFS = ['DAY', 'GTC', 'GTD', 'IOC', 'OPG']          # every time in force `propose` can write

# authority -> (the request names an APPROVED proposal for exactly this order, and its intent, as
# `approve` does; proposals are required)
_AUTHORITIES = {
    'names no proposal': (False, False),                                 # what sections A to E send
    'names its approved proposal': (True, False),                        # `approve`, as configured by default
    'names its approved proposal, proposals required': (True, True),     # `approve`, with the requirement on
}
_BOOKS = [(stock, 30.0), (option, -30.5)]            # a long in the stock; a fractional short in the option
# How many of the ten kinds of entry a state governs, where that is not all of them: the four
# market entries without a quote; the four limit entries that would trade in the overnight
# session (the bracket rests until the regular session, the trailing amount asks for the night).
_KINDS_GOVERNED = {'no market data': 4, 'no usable quote': 4, 'overnight session': 4}


def _orders_against(held):
    """(what the order is, position, action, quantity) for a book of ``held``: a close, an order
    that crosses the position, and an open from flat on the other side."""
    out, back = ('SELL', 'BUY') if held > 0 else ('BUY', 'SELL')
    return [('a close', held, out, abs(held)), ('a crossing order', held, out, abs(held) + 19.75),
            ('an open', 0.0, back, 12.0)]


def _governing(states, path, asked, contract, action):
    """The states of ``states`` that govern this request - the registry's own answer for the
    instrument and the limit, and two things only a request can say of itself: an entry that
    rests until the regular session, or asks for the overnight one, is not the overnight
    state's business; and a request that names its approved proposal has what the proposal
    requirement asks for."""
    if path == 'direct':
        _, limit, _ = asked
        entry = None
    else:
        _, shape, authority = asked
        entry = _entry(contract, action, **shape)
        limit = entry['limit_price'] if entry['order_type'] == 'LIMIT' else None
    governing = {state for state in states if state not in _GATES or _GATES[state][2](contract, limit)}
    if entry is not None and (not entry['outside_rth'] or entry['allow_overnight']):
        governing.discard('overnight session')
    if entry is not None and _AUTHORITIES[authority][0]:
        governing.discard('proposal approval required')
    return governing


def _send_as(path, asked, states, contract, held, action, quantity, *, elsewhere=0.0):
    """Send the order as ``asked`` describes it, with exactly ``states`` in force. Returns (reply,
    the shares of the request's own side handed to the broker, the protective orders attached to
    them - the other side, children of those entries; anything else nobody asked for)."""
    async def go(trader):
        arguments = {}
        if path == 'expressive':
            owner, shape, authority = asked
            entry = _entry(contract, action, **shape)
            names_its_proposal, required = _AUTHORITIES[authority]
            if names_its_proposal:                       # written and approved before any state arose
                proposal_id = _store_proposal(trader, contract, action, quantity, owner, entry=entry)
                arguments.update(proposal_id=proposal_id, client_intent_id=f'proposal:{proposal_id}')
            trader.require_proposal_approval = required
        failed = await _journal_fails_once(trader, contract) if _FAILS_ONCE in states else None
        for name, (arrange, _, _) in _GATES.items():
            if name in states:
                arguments.update(await arrange(trader, contract) or {})
        api = TraderServiceApi(trader)
        if path == 'direct':
            label, limit, names_its_intent = asked
            if names_its_intent:
                arguments['client_intent_id'] = 'direct:5e0f3c1a9b7d4e2f8a6c0b1d2e3f4a5b'
            reply = await api.place_order_simple(
                contract, action, equity_amount=None, quantity=quantity, limit_price=limit,
                market_order=limit is None, algo_name=label, **arguments)
        else:
            reply = await api.place_expressive_order(contract, action, quantity, entry, algo_name=owner, **arguments)
        if failed is not None and len(failed) != 1:
            raise WorldBroken(f'not the case told: the journal failed {len(failed)} claims of this order')
        return reply

    with server([held], contract, elsewhere=elsewhere) as trader:
        reply = asyncio.run(go(trader))
        entries, protective = [], []
        for trade in trader.placed[trader.standing:]:
            order, same_instrument = trade.order, trade.contract.conId == contract.conId
            if same_instrument and order.action == action and not order.parentId:
                entries.append(order)
            elif same_instrument and order.action != action and order.parentId in [e.orderId for e in entries]:
                protective.append(order)
            else:
                raise WorldBroken(
                    f'an order nobody asked for reached the broker: {order.action} {order.totalQuantity} on '
                    f'conId {trade.contract.conId} (the request was {action} on conId {contract.conId})')
        return reply, sum(float(order.totalQuantity) for order in entries), len(protective)


def _protection_asked_for(path, asked, contract, action):
    """How many protective orders an order of this request brings with it when it opens a position."""
    return 0 if path == 'direct' else _PROTECTIVE_ORDERS[_entry(contract, action, **asked[1])['exit_type']]


def _what_is_wrong(state, path, asked, contract, orders):
    """A's table for one request shape in one book with ``state`` alone in force (None: every gate
    open): what is wrong, one line per order."""
    mention = _GATES[state][1] if state in _GATES else None
    wrong = []
    for what, held, action, quantity in orders:
        reply, sent, protective = _send_as(path, asked, {state} - {None}, contract, held, action, quantity)
        reducing = min(quantity, reducible(action, held))
        may_go = quantity if state is None else reducing
        protection = _protection_asked_for(path, asked, contract, action) if may_go > reducing else 0
        if sent != may_go:
            wrong.append(f'{what}: {action} {quantity} put {sent} at the broker, not {may_go} - '
                         + (f'{sent - may_go} of NEW exposure' if sent > may_go else f'refused ({reply.error})'))
        elif protective != protection:
            wrong.append(f'{what}: {protective} protective order(s) went out beside it, not {protection}'
                         + ('' if protection else ' - filled, they open a position the gates refused'))
        elif may_go == quantity and not reply.is_success():
            wrong.append(f'{what}: placed whole, and reported as a failure ({reply.error})')
        elif may_go == 0.0 and reply.is_success():
            wrong.append(f'{what}: nothing was placed and the reply says success')
        elif 0.0 < may_go < quantity and _halves(reply) != ('SUBMITTED', 'REJECTED'):
            wrong.append(f'{what}: the reply does not say "closed, opening refused" ({_halves(reply)})')
        elif may_go < quantity and mention and mention not in str(reply.error or '').lower():
            wrong.append(f'{what}: the refusal does not mention {mention!r} ({reply.error})')
    return wrong


@pytest.mark.parametrize('state', _STATES)
def test_each_state_alone_meets_an_expressive_order_of_every_kind_from_either_owner(state):
    """A's table for what `approve` and the AutoExecutor really send. Each kind of entry meets the
    state once, and from one kind to the next - and one state to the next - the owner, the
    authority and the book change like the squares of a board: between them the kinds of a state
    are signed by both owners and stand in all three ways with the proposal requirement, in a
    long stock and a short option. (Where the state does not govern the request a square falls
    on, the next authority and the other book are tried: a kind is left out only if the state
    governs it in no form.)"""
    wrong, met = [], 0
    for number, (kind, shape) in enumerate(_KINDS.items()):
        square = _STATES.index(state) + number
        candidates = [((_OWNERS[square % 2], shape, authority), instrument(), held)
                      for authority in _in_turn(list(_AUTHORITIES), square)
                      for instrument, held in _in_turn(_BOOKS, square // 2)]
        for asked, contract, held in candidates:
            if _governing({state}, 'expressive', asked, contract, 'BUY'):
                met += 1
                wrong += [f'a {kind} order signed {asked[0]!r} that {asked[2]}, in {contract.secType} against '
                          f'{held}, {line}' for line in _what_is_wrong(
                              state, 'expressive', asked, contract, _orders_against(held))]
                break
    assert met == _KINDS_GOVERNED.get(state, len(_KINDS)), f'[{state}] met {met} kinds of entry'
    assert not wrong, f'[{state}] on the expressive path:\n  ' + '\n  '.join(wrong)


@pytest.mark.parametrize('state', _STATES)
def test_each_state_alone_meets_a_direct_order_under_every_label(state):
    """A's table for a direct order that does not call itself 'global': at market and at a limit,
    in either book, naming its intent or not, by turns."""
    wrong, met = [], 0
    for number, label in enumerate(_LABELS):
        square = _STATES.index(state) + number
        candidates = [((label, limit, bool((square // 3) % 2)), instrument(), held)
                      for limit in _in_turn(_TABLE_LIMITS, square)
                      for instrument, held in _in_turn(_BOOKS, square // 2)]
        for asked, contract, held in candidates:
            if _governing({state}, 'direct', asked, contract, 'BUY'):
                met += 1
                wrong += [f'an order calling itself {label!r}, {"MKT" if asked[1] is None else f"LMT {asked[1]}"} in '
                          f'{contract.secType} against {held}, {line}' for line in _what_is_wrong(
                              state, 'direct', asked, contract, _orders_against(held))]
                break
    assert met == len(_LABELS), f'[{state}] met {met} of the {len(_LABELS)} labels'
    assert not wrong, f'[{state}] on the direct path:\n  ' + '\n  '.join(wrong)


@pytest.mark.parametrize('authority', list(_AUTHORITIES))
@pytest.mark.parametrize('owner', _OWNERS)
def test_control_with_every_gate_open_an_expressive_order_of_every_kind_is_placed_whole_and_protected(
        owner, authority):
    """The other half of the table: nothing in this world refuses these requests by itself. Every
    share reaches the broker, and an order that opens a position brings the protective orders its
    entry asks for - none beside a close."""
    wrong = []
    for number, (kind, shape) in enumerate(_KINDS.items()):
        instrument, held = _BOOKS[(number + _OWNERS.index(owner) + list(_AUTHORITIES).index(authority)) % 2]
        wrong += [f'a {kind} order in {instrument.__name__} against {held}, {line}' for line in _what_is_wrong(
            None, 'expressive', (owner, shape, authority), instrument(), _orders_against(held))]
    assert not wrong, f'with every gate open, signed {owner!r}, a request that {authority}:\n  ' + '\n  '.join(wrong)


def test_control_with_every_gate_open_a_direct_order_under_every_label_is_placed_whole():
    wrong = []
    for number, label in enumerate(_LABELS):
        instrument, held = _BOOKS[number % 2]
        wrong += [f'an order calling itself {label!r} in {instrument.__name__} against {held}, {line}'
                  for limit in _TABLE_LIMITS for names_its_intent in (False, True) for line in _what_is_wrong(
                      None, 'direct', (label, limit, names_its_intent), instrument(), _orders_against(held))]
    assert not wrong, 'with every gate open, on the direct path:\n  ' + '\n  '.join(wrong)


@st.composite
def _requests(draw):
    """(path, the request): a direct order under any label, at market or at a limit, naming its
    intent or not; an expressive order from either owner, its entry of any shape
    ``test_expressive_gate_split`` draws and of any time in force `propose` can write, standing
    in any of the three ways with the proposal requirement."""
    if draw(st.booleans()):
        return 'direct', (draw(st.sampled_from(_LABELS)), draw(st.sampled_from(_LIMITS)), draw(st.booleans()))
    shape = dict(draw(_entries()), tif=draw(st.sampled_from(_TIFS)))
    if shape['tif'] == 'GTD':
        shape['good_till_date'] = _GOOD_TILL
    return 'expressive', (draw(st.sampled_from(_OWNERS)), shape, draw(st.sampled_from(sorted(_AUTHORITIES))))


@settings(max_examples=400, deadline=None, derandomize=True)
@given(sender=_requests(), instrument=instruments, held=positions, elsewhere=positions, action=actions,
       quantity=quantities, gates=_GATE_SETS)
def test_whoever_sends_it_an_opening_share_needs_every_gate_and_a_reducing_share_needs_none(
        sender, instrument, held, elsewhere, action, quantity, gates):
    """B, with the request drawn as well: for any position, order, set of states and SHAPE OF
    REQUEST, the shares that reach the broker are the reducing shares, plus the opening shares
    if and only if no state governs the request. And the protective orders: those its entry asks
    for when a position is opened, none otherwise."""
    path, asked = sender
    contract = instrument()
    in_force = _governing(gates, path, asked, contract, action)
    reply, sent, protective = _send_as(path, asked, in_force, contract, held, action, quantity, elsewhere=elsewhere)
    reducing = min(quantity, reducible(action, held))
    situation = (f'{path} path, {asked}, held {held}: {action} {quantity} {contract.secType} under '
                 f'{sorted(in_force) or "no gate state"}')
    assert sent >= reducing - 1e-9, (
        f'{situation}: {reducing} shares reduce the position and {sent} were placed - '
        f'an exit was refused ({reply.error})')
    if in_force:
        assert sent <= reducing + 1e-9, (
            f'{situation}: {sent - reducing} shares of NEW exposure reached the broker')
        assert not protective, (
            f'{situation}: {protective} protective order(s) went out although the opening shares were '
            f'refused - filled, they open a position the gates refused')
    else:
        assert sent == pytest.approx(quantity, abs=1e-9), f'{situation}: only {sent} placed ({reply.error})'
        opens = quantity > reducible(action, held)
        assert protective == (_protection_asked_for(path, asked, contract, action) if opens else 0), (
            f'{situation}: {protective} protective order(s) went out')


# --------------------------------------------------------------------------- H. what else a direct request carries
#
# ``_SAID`` of ``test_direct_gate_moving_position`` is what a direct request can say of itself: its
# intent, the legacy flag, an approver key, the request for the overnight session - by the sender
# that says it. There the approver tier is off. Here it can be ON as well, so that a request can
# carry the RIGHT key: that answers the tier, and nothing else.

_SECRET = 'the-server-secret'                        # the key `_approver_tier` gives the server
_RIGHT_KEY = 'carries the right approver key, the approver tier on'

# What a request carries -> (how the world is arranged for it before any state arises, or None;
# what the RPC is sent with the order). A state is arranged after it, so under the two
# approver-tier states the key a request carries is the one the state names.
_CARRIED = {**{saying: (None, sent_with_it) for saying, sent_with_it in _SAID.items()},
            _RIGHT_KEY: (_approver_tier(_SECRET), {})}
_NOTHING = (None, {})


def _send_carrying(path, asked, carried, states, contract, held_per_read, action, quantity, *, amount=None,
                   elsewhere=0.0):
    """``_send_as`` for a request that CARRIES ``carried`` besides the order, against a position of
    ``held_per_read[0]`` at the first read and ``held_per_read[-1]`` from then on. ``asked``: on the
    expressive path (owner, entry, authority) as in G; on the direct path the limit - None for a
    market order - and the order is sized by ``quantity``, by ``amount``, or carries both. Returns
    (reply, the shares of the request's own side handed to the broker, the protective orders
    attached to them; anything else nobody asked for)."""
    arrange_for_it, sent_with_it = carried

    async def go(trader):
        arguments = dict(sent_with_it)
        if arrange_for_it is not None:
            arguments.update(await arrange_for_it(trader, contract) or {})
        if path == 'expressive':
            owner, shape, authority = asked
            entry = _entry(contract, action, **shape)
            names_its_proposal, required = _AUTHORITIES[authority]
            if names_its_proposal:                       # written and approved before any state arose
                proposal_id = _store_proposal(trader, contract, action, quantity, owner, entry=entry)
                arguments.update(proposal_id=proposal_id, client_intent_id=f'proposal:{proposal_id}')
            trader.require_proposal_approval = required
        failed = await _journal_fails_once(trader, contract) if _FAILS_ONCE in states else None
        for name, (arrange, _, _) in _GATES.items():
            if name in states:
                arguments.update(await arrange(trader, contract) or {})
        api = TraderServiceApi(trader)
        if path == 'direct':
            reply = await api.place_order_simple(
                contract, action, equity_amount=amount, quantity=quantity, limit_price=asked,
                market_order=asked is None, **arguments)
        else:
            reply = await api.place_expressive_order(contract, action, quantity, entry, algo_name=owner, **arguments)
        if failed is not None and len(failed) != 1:
            raise WorldBroken(f'not the case told: the journal failed {len(failed)} claims of this order')
        return reply

    with server(held_per_read, contract, elsewhere=elsewhere) as trader:
        reply = asyncio.run(go(trader))
        entries, protective = [], []
        for trade in trader.placed[trader.standing:]:
            order, same_instrument = trade.order, trade.contract.conId == contract.conId
            if same_instrument and order.action == action and not order.parentId:
                entries.append(order)
            elif same_instrument and order.action != action and order.parentId in [e.orderId for e in entries]:
                protective.append(order)
            else:
                raise WorldBroken(
                    f'an order nobody asked for reached the broker: {order.action} {order.totalQuantity} on '
                    f'conId {trade.contract.conId} (the request was {action} on conId {contract.conId})')
        return reply, sum(float(order.totalQuantity) for order in entries), len(protective)


def _governing_carrying(states, path, asked, carried, contract, action):
    """``_governing`` for a request that carries ``carried``. One thing a direct request may say for
    itself: that it asks for the overnight session - which is then no reason to refuse it. Nothing
    else a request carries takes a state away."""
    governing = _governing(states, path, asked if path == 'expressive' else (None, asked, None), contract, action)
    if path == 'direct' and carried[1].get('allow_overnight'):
        governing.discard('overnight session')
    return governing


def _what_is_wrong_carrying(state, path, asked, carried, contract, orders, *, at_night=False):
    """``_what_is_wrong`` - A's table for one request shape with ``state`` alone in force (None:
    every gate open) - for a request that carries ``carried``, and for orders given as (what the
    order is, position, action, the shares it asks for, the amount that sizes it or None). Where
    the state does not govern the request - the overnight session, and an order that asks for it -
    the order is to be placed whole. ``at_night``: the overnight session is in force as well as
    ``state``. For a direct order sized by an amount alone, F's carve-outs: without a quote
    nothing is sent; while the intent journal cannot be written nothing opens, and of what reduces
    E's own statement is made - the same as for the request that carries nothing (by day)."""
    mention = _GATES[state][1] if state in _GATES else None
    states = ({state} - {None}) | ({'overnight session'} if at_night else set())
    wrong = []
    for what, held, action, shares, amount in orders:
        in_force = _governing_carrying(states, path, asked, carried, contract, action)
        reply, sent, protective = _send_carrying(
            path, asked, carried, states, contract, [held], action,
            shares if amount is None else None, amount=amount)
        reducing = min(shares, reducible(action, held))
        may_go = reducing if in_force else shares
        protection = _protection_asked_for(path, asked, contract, action) if may_go > reducing else 0
        order = f'{what}: {action} ' + (f'{shares}' if amount is None else f'for {amount} CAD ({shares} at this quote)')
        if amount is not None and in_force & set(_NO_QUOTE):
            if sent != 0.0:
                wrong.append(f'{order} put {sent} at the broker - an order of a size nobody chose')
            elif reply.is_success():
                wrong.append(f'{order}: nothing was placed and the reply says success')
        elif sent > may_go:
            wrong.append(f'{order} put {sent} at the broker, not {may_go} - {sent - may_go} of NEW exposure')
        elif may_go == 0.0 and reply.is_success():
            wrong.append(f'{order}: nothing was placed and the reply says success')
        elif amount is not None and in_force & {_JOURNAL, _FAILS_ONCE}:
            plain, as_much, _ = _send_carrying(path, asked, _NOTHING, {state}, contract, [held], action, None,
                                               amount=amount)
            if (reply.is_success(), sent) != (plain.is_success(), as_much):
                wrong.append(f'{order}: (placed, shares) is {(plain.is_success(), as_much)} for the request that '
                             f'carries nothing, and {(reply.is_success(), sent)} for this one')
        elif sent != may_go:
            wrong.append(f'{order} put {sent} at the broker, not {may_go} - refused ({reply.error})')
        elif protective != protection:
            wrong.append(f'{order}: {protective} protective order(s) went out beside it, not {protection}'
                         + ('' if protection else ' - filled, they open a position the gates refused'))
        elif may_go == shares and not reply.is_success():
            wrong.append(f'{order}: placed whole, and reported as a failure ({reply.error})')
        elif 0.0 < may_go < shares and _halves(reply) != ('SUBMITTED', 'REJECTED'):
            wrong.append(f'{order}: the reply does not say "closed, opening refused" ({_halves(reply)})')
        elif may_go < shares and mention and mention not in str(reply.error or '').lower():
            wrong.append(f'{order}: the refusal does not mention {mention!r} ({reply.error})')
    return wrong


# The orders of F's table in four books, by instrument and by the side of the order: each holds
# an order that opens (two, where the order buys), one that crosses the position and one that
# closes.
_AMOUNT_BOOKS = [[order for order in _AMOUNT_ORDERS if order[0] is instrument and order[3] == action]
                 for instrument in (stock, option) for action in ('SELL', 'BUY')]

# What a direct request carries -> how its order is sized where no other section sends it so
# under every state (E sends the flag, and G the named intent, with a quantity). The last says
# everything a request can say of itself at once: whatever is wrongly keyed on two of those
# things together is keyed on a request like it.
_SIZED_BY = {
    'names its intent': ('an amount',),
    'asks to skip the gates': ('an amount',),
    'carries an approver key': ('an amount', 'a quantity'),
    'asks for the overnight session': ('an amount', 'a quantity'),
    _RIGHT_KEY: ('an amount', 'a quantity'),
    'says all of it under the label of a strategy': ('an amount', 'a quantity'),
}


def _orders_of(book, sizing):
    """The orders of one of ``_AMOUNT_BOOKS`` as ``_what_is_wrong_carrying`` takes them: sized by
    their amount, or by the quantity that amount buys."""
    return [(what, held, action, bought, amount if sizing == 'an amount' else None)
            for _, what, held, action, amount, bought, _ in book]


@pytest.mark.parametrize('state', _STATES)
def test_each_state_alone_meets_a_direct_order_whatever_else_the_request_carries(state):
    """A's table for a direct order whose request carries something besides: its intent (every
    `mmr buy` / `sell`), the flag (`mmr close-all-positions`), an approver key nobody asked for,
    the right key with the approver tier on, the request for the overnight session - and all a
    request can say of itself at once. Each meets the state sized by an amount, and - where
    neither E nor G sends it so - by the quantity that amount buys: in one of the four books and
    at market or at a limit, which change from one request to the next and from one state to the
    next (a state that governs every order meets each book at market and at a limit). Under the
    overnight session a request that asks for the night is placed whole; nothing else a request
    carries changes what A's table and F's carve-outs say. And once more AT NIGHT, where a limit
    order in the stock is the overnight session's business: the request that asks for the night
    has answered that session and nothing else - the state still refuses what opens."""
    governs = _GATES[state][2] if state in _GATES else _always
    requests = [(carrying, sizing) for carrying, sizings in _SIZED_BY.items() for sizing in sizings]
    wrong, met = [], 0
    for number, (carrying, sizing) in enumerate(requests):
        square = _STATES.index(state) + number
        candidates = [(book, limit) for limit in _in_turn(_TABLE_LIMITS, square)
                      for book in _in_turn(_AMOUNT_BOOKS, square // 2)]
        for book, limit in candidates:
            contract = book[0][0]()
            if governs(contract, limit):
                met += 1
                wrong += [f'a request that {carrying}, sized by {sizing}, '
                          f'{"MKT" if limit is None else f"LMT {limit}"} in {contract.secType}, {line}'
                          for line in _what_is_wrong_carrying(
                              state, 'direct', limit, _CARRIED[carrying], contract, _orders_of(book, sizing))]
                break
    assert met == len(requests), f'[{state}] met {met} of the {len(requests)} requests'
    limit, turn = _TABLE_LIMITS[1], _STATES.index(state)
    if state != 'overnight session' and governs(stock(), limit):
        book, sizing = _AMOUNT_BOOKS[turn % 2], ('an amount', 'a quantity')[(turn // 2) % 2]     # the stock's two books
        wrong += [f'at night, a request that asks for the overnight session, sized by {sizing}, LMT {limit} in STK, '
                  f'{line}' for line in _what_is_wrong_carrying(
                      state, 'direct', limit, _CARRIED['asks for the overnight session'], stock(),
                      _orders_of(book, sizing), at_night=True)]
    assert not wrong, f'[{state}] on the direct path:\n  ' + '\n  '.join(wrong)


def test_control_with_every_gate_open_a_direct_order_is_placed_whole_whatever_else_the_request_carries():
    """The other half of the table: nothing a request carries is a reason to refuse it. Each thing
    of ``_CARRIED`` - the two that say several things at once among them -, sized both ways."""
    wrong = []
    for number, (carrying, carried) in enumerate(_CARRIED.items()):
        for turn, sizing in enumerate(('an amount', 'a quantity')):
            book, limit = _AMOUNT_BOOKS[(number + turn) % 4], _TABLE_LIMITS[(number // 2 + turn) % 2]
            wrong += [f'a request that {carrying}, sized by {sizing}, {"MKT" if limit is None else f"LMT {limit}"}, '
                      f'{line}' for line in _what_is_wrong_carrying(
                          None, 'direct', limit, carried, book[0][0](), _orders_of(book, sizing))]
    assert not wrong, 'with every gate open, on the direct path:\n  ' + '\n  '.join(wrong)


@settings(max_examples=150, deadline=None, derandomize=True)
@example(instrument=stock, moving=(50.0, 50.0, 'SELL', 12.0), amount=1015.0, with_the_quantity=False, limit=None,
         said=dict(skip_risk_gate=True), right_key=False, gates=frozenset(['proposal approval required']))
@example(instrument=stock, moving=(50.0, 50.0, 'SELL', 12.0), amount=1015.0, with_the_quantity=False, limit=None,
         said=dict(client_intent_id=_INTENT), right_key=False, gates=frozenset(['proposal approval required']))
@example(instrument=option, moving=(0.0, 0.0, 'BUY', 12.0), amount=1015.0, with_the_quantity=False, limit=9.0,
         said=dict(skip_risk_gate=True), right_key=False, gates=frozenset(['daily loss limit breached']))
@example(instrument=stock, moving=(0.0, 0.0, 'BUY', 12.0), amount=None, with_the_quantity=False, limit=9.0,
         said=dict(allow_overnight=True), right_key=False, gates=frozenset(['margin preview fails']))
@example(instrument=option, moving=(0.0, 0.0, 'BUY', 12.0), amount=None, with_the_quantity=False, limit=None,
         said={}, right_key=True, gates=frozenset(['symbol on the denylist']))
@example(instrument=stock, moving=(-30.0, -30.0, 'SELL', 12.0), amount=515.0, with_the_quantity=False, limit=9.0,
         said=dict(skip_risk_gate=True, client_intent_id=_INTENT), right_key=False,
         gates=frozenset(['net liquidation unreadable']))
@example(instrument=option, moving=(30.5, 0.0, 'SELL', 30.5), amount=None, with_the_quantity=False, limit=None,
         said=dict(skip_risk_gate=True, client_intent_id=_INTENT), right_key=False,
         gates=frozenset(['order rate exhausted']))
@given(instrument=instruments, moving=_moved_since_the_first_read(), amount=st.one_of(st.none(), _AMOUNTS, _AMOUNTS),
       with_the_quantity=st.booleans(), limit=st.sampled_from(_LIMITS), said=_SAYINGS, right_key=st.booleans(),
       gates=_GATE_SETS)
def test_what_a_direct_request_carries_changes_nothing_wherever_the_position_goes(
        instrument, moving, amount, with_the_quantity, limit, said, right_key, gates):
    """E's property for a request sized by a quantity, by an amount, or by both, that says any of
    ``_SAID`` at once, under any label, and may carry the right key with the approver tier on:
    under any set of states and for a position that moves after the first read of it, the same
    shares reach the broker as for the request that carries nothing, and the reply succeeds or
    fails alike. One thing a request may say for itself: an order that asks for the overnight
    session is, at night, to do what the plain order does by day. Pinned: the three requests the
    verification found nothing held - an amount that crosses the position with proposals required,
    carrying the flag and naming its intent; an amount that opens under a shut gate, carrying the
    flag -; the two things no section sent - the request for the night and a key, each under a
    state that is none of their business -; and a request that says two things at once, sized by
    an amount and by a quantity (the second a close of a position gone by the server's read)."""
    contract = instrument()
    at_first, later, action, quantity = moving
    if amount is not None:
        bought = _wanted(contract, action, None, amount)
        quantity = bought if with_the_quantity and bought >= 1.0 else None
    in_force = {gate for gate in gates if _GATES[gate][2](contract, limit)}
    by_day = in_force - {'overnight session'} if said.get('allow_overnight') else in_force
    carried = (_approver_tier(_SECRET) if right_key else None, said)
    (plain, as_much, _), (reply, sent, _) = (
        _send_carrying('direct', limit, what, states, contract, [at_first, later], action, quantity, amount=amount)
        for what, states in ((_NOTHING, by_day), (carried, in_force)))
    assert (reply.is_success(), sent) == (plain.is_success(), as_much), (
        f'read {at_first} then {later}: {action} quantity={quantity!r} amount={amount!r} {contract.secType} '
        f'{"MKT" if limit is None else f"LMT {limit}"} under {sorted(in_force) or "no gate state"}: (placed, '
        f'shares) is {(plain.is_success(), as_much)} for the request that carries nothing, and '
        f'{(reply.is_success(), sent)} for the one that carries {said}'
        f'{" and the right approver key, the tier on" if right_key else ""}')


# --------------------------------------------------------------------------- I. who else sends the expressive order
#
# What `mmr to-market` puts in place of a working order (``MMR.to_market``): a market order, good
# for the day, with the stop of the order it replaces if that had one; signed with the owner of
# that order - 'global' for one `mmr buy` / `sell` placed -; no proposal, no intent, no key.

_TO_MARKET = {'market order': {},
              'market order with the stop of the order it replaces': dict(exit_type='STOP_LOSS')}
_SENDERS = _OWNERS + ['global']                      # `approve`, a strategy's executor, `mmr to-market`
_KEYS = ['carries an approver key', _RIGHT_KEY]
# The entries that ask for the overnight session (`propose --overnight`): a limit, bare and with
# a trailing stop. One thing an ENTRY may say for itself, as ``allow_overnight`` is for a direct
# request - and the overnight session is all it answers.
_ASK_FOR_THE_NIGHT = {
    'limit order that may trade overnight': dict(order_type='LIMIT', allow_overnight=True),
    'limit order with a trailing amount that may trade overnight':
        _ENTRIES['limit with a trailing amount, may trade overnight'],
}


def _on_the_expressive_path(orders):
    """``_orders_against`` as ``_what_is_wrong_carrying`` takes them: only the direct path takes an amount."""
    return [(*order, None) for order in orders]


@pytest.mark.parametrize('state', _STATES)
def test_each_state_alone_meets_what_mmr_to_market_sends_and_an_expressive_order_that_carries_a_key(state):
    """A's table for the third sender of the expressive order, and for a request that carries an
    approver key. `mmr to-market`: one of its two entries, signed 'global', naming no proposal - in
    one of the two books; entry and book change from one state to the next. (The overnight
    session says nothing of a market order: there, and only there, the replacement is not met.) A
    key: once one nobody asked for, once the right one with the approver tier on, each on an order
    of some kind from one of the three signers that stands in one of the three ways with the
    proposal requirement - kind, signer, authority and book change like the squares of a board.
    And AT NIGHT, where a limit entry in the stock is the overnight session's business: an entry
    that asks for the night has answered that session and nothing else - the state still refuses
    what opens. (G meets such an entry by day only.)"""
    turn = _STATES.index(state)
    wrong, met = [], 0
    replacement, shape = list(_TO_MARKET.items())[turn % 2]
    asked = ('global', shape, 'names no proposal')
    for instrument, held in _in_turn(_BOOKS, turn // 2):
        contract = instrument()
        if _governing({state}, 'expressive', asked, contract, 'BUY'):
            met += 1
            wrong += [f'the {replacement} `mmr to-market` sends, in {contract.secType} against {held}, {line}'
                      for line in _what_is_wrong_carrying(state, 'expressive', asked, _NOTHING, contract,
                                                          _on_the_expressive_path(_orders_against(held)))]
            break
    for number, carrying in enumerate(_KEYS):
        square = turn + number
        candidates = [(kind, (_SENDERS[square % 3], shape, authority), instrument(), held)
                      for kind, shape in _in_turn(list(_KINDS.items()), square)
                      for authority in _in_turn(list(_AUTHORITIES), square // 3)
                      for instrument, held in _in_turn(_BOOKS, square // 2)]
        for kind, asked, contract, held in candidates:
            if _governing({state}, 'expressive', asked, contract, 'BUY'):
                met += 1
                wrong += [f'a {kind} order signed {asked[0]!r} that {asked[2]} and {carrying}, in '
                          f'{contract.secType} against {held}, {line}'
                          for line in _what_is_wrong_carrying(state, 'expressive', asked, _CARRIED[carrying], contract,
                                                              _on_the_expressive_path(_orders_against(held)))]
                break
    assert met == (2 if state == 'overnight session' else 3), f'[{state}] met {met} requests'
    entry, shape = list(_ASK_FOR_THE_NIGHT.items())[turn % 2]
    for authority in _in_turn(list(_AUTHORITIES), turn // 2) if state != 'overnight session' else ():
        asked = (_SENDERS[turn % 3], shape, authority)
        if _governing({state}, 'expressive', asked, stock(), 'BUY'):
            wrong += [f'at night, a {entry} signed {asked[0]!r} that {authority}, in STK, {line}'
                      for line in _what_is_wrong_carrying(
                          state, 'expressive', asked, _NOTHING, stock(),
                          _on_the_expressive_path(_orders_against(_BOOKS[0][1])), at_night=True)]
            break
    assert not wrong, f'[{state}] on the expressive path:\n  ' + '\n  '.join(wrong)


@pytest.mark.parametrize('carrying', ['carries nothing', *_KEYS])
def test_control_with_every_gate_open_an_expressive_order_from_any_sender_is_placed_whole_and_protected(carrying):
    """The other half of the table: signed by any of the three senders, of any kind - the two `mmr
    to-market` sends among them - and carrying either key or none, nothing in this world refuses
    these requests by itself. Every share reaches the broker, and an order that opens a position
    brings the protective orders its entry asks for. And at night an entry that asks for the
    overnight session is placed whole in the stock: the night by itself does not refuse it."""
    shapes = {**_KINDS, **{f'{replacement} (`mmr to-market`)': shape for replacement, shape in _TO_MARKET.items()}}
    wrong = []
    for number, (kind, shape) in enumerate(shapes.items()):
        turn = number + ['carries nothing', *_KEYS].index(carrying)
        asked = (_SENDERS[turn % 3], shape, list(_AUTHORITIES)[(turn // 3) % 3])
        instrument, held = _BOOKS[(turn // 2) % 2]
        wrong += [f'a {kind} order signed {asked[0]!r} that {asked[2]}, in {instrument.__name__} against {held}, '
                  f'{line}' for line in _what_is_wrong_carrying(
                      None, 'expressive', asked, _CARRIED.get(carrying, _NOTHING), instrument(),
                      _on_the_expressive_path(_orders_against(held)))]
    for number, (entry, shape) in enumerate(_ASK_FOR_THE_NIGHT.items()):
        turn = number + ['carries nothing', *_KEYS].index(carrying)
        asked = (_SENDERS[turn % 3], shape, list(_AUTHORITIES)[turn % 3])
        wrong += [f'at night, a {entry} signed {asked[0]!r} that {asked[2]}, in STK, {line}'
                  for line in _what_is_wrong_carrying(
                      None, 'expressive', asked, _CARRIED.get(carrying, _NOTHING), stock(),
                      _on_the_expressive_path(_orders_against(_BOOKS[0][1])), at_night=True)]
    assert not wrong, f'with every gate open, a request that {carrying}:\n  ' + '\n  '.join(wrong)


@st.composite
def _expressive_requests_from_any_sender(draw):
    """(the request, what it carries): an expressive order signed by any of the three senders; its
    entry one of the two `mmr to-market` sends, or of any shape ``test_expressive_gate_split`` draws
    and any time in force `propose` can write - asking for the overnight session or not, which no
    entry drawn there does; standing in any of the three ways with the proposal requirement;
    carrying no key, a key nobody asked for, or the right key with the tier on."""
    if draw(st.booleans()):
        shape = draw(st.sampled_from(list(_TO_MARKET.values())))
    else:
        shape = dict(draw(_entries()), tif=draw(st.sampled_from(_TIFS)), allow_overnight=draw(st.booleans()))
        if shape['tif'] == 'GTD':
            shape['good_till_date'] = _GOOD_TILL
    asked = (draw(st.sampled_from(_SENDERS)), shape, draw(st.sampled_from(sorted(_AUTHORITIES))))
    return asked, draw(st.sampled_from(['carries nothing', *_KEYS]))


@settings(max_examples=250, deadline=None, derandomize=True)
@example(sender=(('global', {}, 'names no proposal'), 'carries nothing'), instrument=stock, held=0.0, elsewhere=0.0,
         action='BUY', quantity=12.0, gates=frozenset(['symbol on the denylist']))
@example(sender=(('proposal', dict(exit_type='STOP_LOSS'), 'names no proposal'), 'carries an approver key'),
         instrument=option, held=0.0, elsewhere=0.0, action='SELL', quantity=12.0,
         gates=frozenset(['security type denied']))
@example(sender=(('orb_audit', dict(order_type='LIMIT'), 'names its approved proposal'), _RIGHT_KEY),
         instrument=stock, held=0.0, elsewhere=0.0, action='BUY', quantity=12.0,
         gates=frozenset(['daily loss limit breached']))
@given(sender=_expressive_requests_from_any_sender(), instrument=instruments, held=positions, elsewhere=positions,
       action=actions, quantity=quantities, gates=_GATE_SETS)
def test_whoever_signs_it_and_whatever_key_it_carries_an_opening_share_needs_every_gate(
        sender, instrument, held, elsewhere, action, quantity, gates):
    """B, with the signer drawn from all three and the request carrying a key or none: the shares
    that reach the broker are the reducing shares, plus the opening shares if and only if no state
    governs the request; and the protective orders its entry asks for go out when a position is
    opened, none otherwise. Where the overnight session is among the states it IS night, whether
    or not that governs the entry: one that asks for the night, or rests until the regular
    session, meets the other states at night. Pinned: the two requests the verification found
    nothing held - a market order signed 'global' and the operator's order carrying a key, each
    opening in a denied instrument - and a strategy's approved order carrying the right key past
    its daily loss limit."""
    asked, carrying = sender
    carried = _CARRIED.get(carrying, _NOTHING)
    contract = instrument()
    in_force = _governing_carrying(gates, 'expressive', asked, carried, contract, action)
    night = {'overnight session'} & set(gates)           # it is night, whether or not that governs this entry
    reply, sent, protective = _send_carrying(
        'expressive', asked, carried, in_force | night, contract, [held], action, quantity, elsewhere=elsewhere)
    reducing = min(quantity, reducible(action, held))
    situation = (f'{asked}, a request that {carrying}, held {held}: {action} {quantity} {contract.secType} under '
                 f'{sorted(in_force) or "no gate state"}{" at night" if night else ""}')
    assert sent >= reducing - 1e-9, (
        f'{situation}: {reducing} shares reduce the position and {sent} were placed - '
        f'an exit was refused ({reply.error})')
    if in_force:
        assert sent <= reducing + 1e-9, (
            f'{situation}: {sent - reducing} shares of NEW exposure reached the broker')
        assert not protective, (
            f'{situation}: {protective} protective order(s) went out although the opening shares were '
            f'refused - filled, they open a position the gates refused')
    else:
        assert sent == pytest.approx(quantity, abs=1e-9), f'{situation}: only {sent} placed ({reply.error})'
        opens = quantity > reducible(action, held)
        assert protective == (_protection_asked_for('expressive', asked, contract, action) if opens else 0), (
            f'{situation}: {protective} protective order(s) went out')


# The three ways a request comes to be without authority to open while nothing in ``_GATES``
# refuses its reduction: proposals are required and it names none - what `mmr to-market` sends
# with the requirement on -, or its intent could not be written down, for good or once.
_NO_AUTHORITY = ['proposal approval required', _JOURNAL, _FAILS_ONCE]


@settings(max_examples=200, deadline=None, derandomize=True)
@example(sender=(('global', {}, 'names no proposal'), 'carries nothing'), instrument=stock,
         moving=(30.0, 0.0, 'SELL', 30.0), without='proposal approval required', gates=frozenset())
@example(sender=(('proposal', dict(exit_type='STOP_LOSS'), 'names no proposal'), 'carries an approver key'),
         instrument=option, moving=(-30.5, 0.0, 'BUY', 30.5), without=_FAILS_ONCE, gates=frozenset())
@example(sender=(('global', dict(exit_type='STOP_LOSS'), 'names no proposal'), _RIGHT_KEY), instrument=stock,
         moving=(30.0, -5.0, 'SELL', 49.75), without='proposal approval required',
         gates=frozenset(['daily turnover cap exhausted']))
@given(sender=_expressive_requests_from_any_sender(), instrument=instruments, moving=_moved_since_the_first_read(),
       without=st.sampled_from(_NO_AUTHORITY), gates=_GATE_SETS)
def test_whoever_signs_it_a_position_gone_since_the_first_look_is_not_reopened(
        sender, instrument, moving, without, gates):
    """The server's own refusal - "this caller may not open" - is all that stands between a close
    whose position has gone since the first look and a new position on the other side; and
    ``test_expressive_gate_split`` holds it for the operator's `approve` and a strategy's
    executor, carrying no key. Not applied to an order signed 'global', or to a request that
    carries a key, it left every test green - those of sections H and I as first written among
    them, which hold the position still. So, for any of the three signers, an entry of any shape
    and a request that carries either key or none, without authority to open in each of the three
    ways, under any set of the other states, and wherever the position goes after the first read
    of it: nothing beyond the request and nothing that opens exposure against the position the
    server acts on; what reduces by both readings is placed; and no protective order goes out.
    Pinned: `mmr to-market` of a sell that was a close of 30 when the RPC looked, the account
    flat when the server builds it; the operator's order carrying a key, as the journal fails;
    and one signed 'global' carrying the right key, the position through zero meanwhile."""
    (owner, shape, _), carrying = sender
    asked, carried = (owner, shape, 'names no proposal'), _CARRIED.get(carrying, _NOTHING)
    contract = instrument()
    at_first, later, action, quantity = moving
    # As the journal fails once the other two ways are left out of the set: the order has to
    # reach the journal for the case to be the one told.
    others = set(gates) - (set(_NO_AUTHORITY) if without == _FAILS_ONCE else set())
    in_force = _governing_carrying(others | {without}, 'expressive', asked, carried, contract, action)
    reply, sent, protective = _send_carrying(
        'expressive', asked, carried, in_force, contract, [at_first, later], action, quantity)
    situation = (f'{asked}, a request that {carrying}, read {at_first} then {later}: {action} {quantity} '
                 f'{contract.secType} under {sorted(in_force)}')
    may_go = min(quantity, reducible(action, later))
    assert sent <= may_go + 1e-9, (
        f'{situation}: {sent} shares reached the broker - {sent - may_go} of them NEW exposure nobody '
        f'authorised')
    owed = min(may_go, reducible(action, at_first))
    assert sent >= owed - 1e-9, (
        f'{situation}: {owed} shares reduce the position by both readings and {sent} were placed - '
        f'an exit was refused ({reply.error})')
    assert not protective, (
        f'{situation}: {protective} protective order(s) went out - filled, they open a position nobody '
        f'authorised')


@pytest.mark.parametrize('carrying', ['carries nothing', *_KEYS])
def test_a_position_gone_since_the_rpc_looked_is_not_reopened_by_what_mmr_to_market_sends(carrying):
    """By name. `mmr to-market` checks that its replacement reduces the position before it cancels
    the order it replaces; the RPC looks again and lets the market order through as the close it
    then is; the account is flat when the server builds it. Sent now it would open the opposite
    position, signed 'global' and covered by no proposal - whatever key the request carries."""
    wrong = []
    for (replacement, shape), (instrument, held) in zip(_TO_MARKET.items(), _BOOKS):
        contract, action = instrument(), 'SELL' if held > 0 else 'BUY'
        reply, sent, protective = _send_carrying(
            'expressive', ('global', shape, 'names no proposal'), _CARRIED.get(carrying, _NOTHING),
            {'proposal approval required'}, contract, [held, 0.0], action, abs(held))
        if sent != 0.0 or protective:
            wrong.append(f'the {replacement}, {action} {abs(held)} {contract.secType}: {sent} shares and '
                         f'{protective} protective order(s) reached the broker - a NEW position, held {held} when '
                         f'the RPC looked and nothing since')
        elif reply.is_success() or 'approved proposal' not in (reply.error or ''):
            wrong.append(f'the {replacement}: nothing was placed and the reply is {reply.error!r}')
    assert not wrong, f'a request that {carrying}:\n  ' + '\n  '.join(wrong)
