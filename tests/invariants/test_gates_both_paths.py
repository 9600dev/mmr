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
        return SimpleNamespace(contract=contract, bid=nan, ask=-1.0, last=nan, close=None)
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
