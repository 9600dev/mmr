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

    The empty set is part of A and B: in this world an order that nothing
    forbids is placed whole, which is what makes "nothing was sent" mean a
    gate refused it.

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
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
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
