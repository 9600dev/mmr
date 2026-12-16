"""Exits given as a QUANTITY, under an exchange-rate row that is no rate: the differential.

``Trader.fx_rates_to_base`` drops a rate row that carries no number (BUG-17,
the owner's decision 54). That changes what an order sized from an AMOUNT
does, and what an OPENING order is valued at
(tests/test_account_rows_exchange_rate.py, state by state). It must change
nothing for an order the server classifies as an exit and that says how many
shares it is for: such an order needs no rate. The first rule of the system is
that an exit is never refusable.

This file is the acceptance test for that. Every kind of exit below is sent
through the real stack - the RPC handlers, the Trader on its durable-intent
branch, the splitter, the gate, the chokepoint and the audit writer; for a
strategy's close the real ``AutoExecutor`` and ``MMR.propose`` / ``approve`` as
well - in each state of the USD rate row the repair treats differently, and
what reaches the broker (orders, their statuses, cancels) is compared with one
table, ``EXPECTED``.

The table is what the tree BEFORE the repair sends (035dc3a8, where the rows
were read with ``float()``): this file uses nothing the repair added, and the
tests that compare with the table pass there unchanged, cell for cell.
Passing on both trees is the differential. To see everything else an exit
produces, old tree against new - the reply, an opening remainder beside the
reduction, the note on the audit row - run it on each with
``MMR_EXIT_DIFFERENTIAL_DUMP=<file>`` and compare the two files. Measured,
162 cells: the exit orders and the cancels are identical in all of them; 82
differ in the audit note alone or with what follows (``notional_evaluable``:
the order could not be valued, where it was valued at 2.1 billion per
dollar); and the OPENING half of a position-crossing order differs in the
reason it is refused for (8 cells) or is placed (2 cells) - the one test here
that does not pass on the old tree, and it says why.

HARM: a close, a stop or a strategy's exit that does not go out, goes out
smaller, or cancels a working stop it would not have cancelled, because an
account row holds a sentinel.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
from types import SimpleNamespace

import pandas as pd
import pytest

from gate_harness import audit, place, shut_down, submissions, use_real_account_reader
from review.test_review_strategy_contract import TS, make_work
from test_account_rows_order_paths import _sent, _trader
from test_executor_close_identity import HELD, NATIVE_OWNER, native  # noqa: F401  (native is a fixture)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action

UNSET_INTEGER = '2147483647'
UNSET_LONG = '9223372036854775807'
UNSET_DOUBLE = '1.7976931348623157E308'


# --------------------------------------------------------------------------
# The states of the account's USD rate row (a CAD account; AUDIT is in USD)
# --------------------------------------------------------------------------

# Each takes the account's healthy rows and the pinned account, and returns
# the rows the feed delivers. Another account's rows are never touched.

def _plain(text):
    """The account's one USD rate row, under the plain tag, holds ``text``."""
    def apply(rows, account):
        return _without_the_usd_rate(rows, account) + [_rate_row(account, 'ExchangeRate', text)]
    return apply


def _ledger_only(text):
    """... under the ledger tag, as a ledger account has it: no plain row."""
    def apply(rows, account):
        return _without_the_usd_rate(rows, account) + [_rate_row(account, '$LEDGER-ExchangeRate', text)]
    return apply


def _ledger_beside_the_plain_row(text):
    """Both tag forms: the ledger row holds ``text``, the plain row its real rate."""
    def apply(rows, account):
        return rows + [_rate_row(account, '$LEDGER-ExchangeRate', text)]
    return apply


def _without_the_usd_rate(rows, account) -> list:
    return [row for row in rows if not (row.account == account and row.currency == 'USD'
                                        and row.tag in ('ExchangeRate', '$LEDGER-ExchangeRate'))]


def _rate_row(account, tag, text):
    return SimpleNamespace(account=account, tag=tag, currency='USD', value=text)


# name -> (what is done to the account's rows, the NetLiquidation text or None for a healthy one)
RATE_STATES = {
    'healthy': (lambda rows, account: rows, None),
    'plain-row=unset-integer': (_plain(UNSET_INTEGER), None),
    'plain-row=unset-long': (_plain(UNSET_LONG), None),
    'plain-row=unset-double': (_plain(UNSET_DOUBLE), None),
    'plain-row=1e300': (_plain('1e300'), None),
    'ledger-row-alone=unset-integer': (_ledger_only(UNSET_INTEGER), None),
    'ledger-row-alone=unset-double': (_ledger_only(UNSET_DOUBLE), None),
    'ledger-row=unset-integer-beside-a-real-plain-row': (_ledger_beside_the_plain_row(UNSET_INTEGER), None),
    'plain-row=unset-integer,NetLiquidation=unset-double': (_plain(UNSET_INTEGER), UNSET_DOUBLE),
}


def _apply_to_the_gate_stack(state, trader, books) -> None:
    rows_of, net_liquidation = RATE_STATES[state]
    if net_liquidation is not None:
        books.net_liquidation_text = net_liquidation
    healthy = books.account_values
    trader.client.ib.accountValues = lambda: rows_of(healthy(), trader.ib_account)


# --------------------------------------------------------------------------
# The exits: each places its order(s) and returns the replies
# --------------------------------------------------------------------------

async def _a_plain_close(trader, books, api, path):
    books.hold(audit(), 100)
    return [await place(trader, path, audit(), 'SELL', 100)]


async def _a_partial_close_at_a_limit(trader, books, api, path):
    books.hold(audit(), 500)
    return [await place(trader, path, audit(), 'SELL', 200, limit=10.0)]


async def _a_cover_of_a_short(trader, books, api, path):
    books.hold(audit(), -300)
    return [await place(trader, path, audit(), 'BUY', 300)]


async def _a_close_beside_its_own_working_stop(trader, books, api, path):
    books.hold(audit(), 100)
    stop = await api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=7.0)
    return [stop, await place(trader, path, audit(), 'SELL', 100)]


async def _the_reduction_half_of_a_position_crossing_order(trader, books, api, path):
    books.hold(audit(), 100)
    return [await place(trader, path, audit(), 'SELL', 150)]


async def _a_protective_stop(trader, books, api, path):
    books.hold(audit(), 100)
    return [await api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=7.0)]


async def _an_emergency_close(trader, books, api, path):
    books.hold(audit(), 100)
    return [await api.emergency_close_position(100, 100.0, 'orb_alpha', 'emergency:orb_alpha:100:1')]


async def _a_resize_trim(trader, books, api, path):
    books.hold(audit(), 100)
    return [await api.resize_position(audit(), 60.0)]


async def _a_strategys_close_as_approve_sends_it(trader, books, api, path):
    """What ``MMR.approve`` sends for a strategy's close in the deployed
    configuration (``require_proposal_approval: true``)."""
    books.hold(audit(), 100)
    trader.require_proposal_approval = True
    return [await api.place_expressive_order(
        audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_alpha',
        client_intent_id='close:orb_alpha:100:7')]


async def _a_close_with_the_approver_tier_on(trader, books, api, path):
    """The tier values an OPENING order in USD - through the very row these
    states spoil. A close is not its business."""
    books.hold(audit(), 100)
    trader.approver_required_above_usd = 1.0
    trader.approver_key = 'the-approver-key'
    return [await place(trader, path, audit(), 'SELL', 100)]


_CLOSE_100 = (100, 'SELL', 100.0, 'MKT', None, None, 'Submitted')
_STOP_100 = (100, 'SELL', 100.0, 'STP', None, 7.0)

# (the exit, the order path it enters by) -> (the exit orders that reach the
# broker, the cancels sent). Measured on the tree before the repair.
EXPECTED = {
    (_a_plain_close, 'expressive'): ([_CLOSE_100], 0),
    (_a_plain_close, 'direct'): ([_CLOSE_100], 0),
    (_a_partial_close_at_a_limit, 'expressive'): ([(100, 'SELL', 200.0, 'LMT', 10.0, None, 'Submitted')], 0),
    (_a_partial_close_at_a_limit, 'direct'): ([(100, 'SELL', 200.0, 'LMT', 10.0, None, 'Submitted')], 0),
    (_a_cover_of_a_short, 'expressive'): ([(100, 'BUY', 300.0, 'MKT', None, None, 'Submitted')], 0),
    (_a_cover_of_a_short, 'direct'): ([(100, 'BUY', 300.0, 'MKT', None, None, 'Submitted')], 0),
    # the caller's own stop makes room for the close, and nothing else is cancelled
    (_a_close_beside_its_own_working_stop, 'expressive'): ([_STOP_100 + ('Cancelled',), _CLOSE_100], 1),
    (_a_close_beside_its_own_working_stop, 'direct'): ([_STOP_100 + ('Cancelled',), _CLOSE_100], 1),
    (_the_reduction_half_of_a_position_crossing_order, 'expressive'): ([_CLOSE_100], 0),
    (_the_reduction_half_of_a_position_crossing_order, 'direct'): ([_CLOSE_100], 0),
    (_a_protective_stop, 'standalone'): ([_STOP_100 + ('Submitted',)], 0),
    (_an_emergency_close, 'emergency'): ([_CLOSE_100], 0),
    (_a_resize_trim, 'resize'): ([(100, 'SELL', 40.0, 'MKT', None, None, 'Submitted')], 0),
    (_a_strategys_close_as_approve_sends_it, 'expressive'): ([_CLOSE_100], 0),
    (_a_close_with_the_approver_tier_on, 'expressive'): ([_CLOSE_100], 0),
    (_a_close_with_the_approver_tier_on, 'direct'): ([_CLOSE_100], 0),
}
_FLIP = _the_reduction_half_of_a_position_crossing_order


def _reply(result) -> str:
    """A reply as the caller reads it: success or not, and the first line of
    what it says, the intent's id out."""
    text = f"{'OK' if result.is_success() else 'FAILED'}: {str(result.error or '').split(chr(10))[0]}"
    return re.sub(r'[0-9a-f]{32}', '<intent>', text)


def _dump(record: dict) -> None:
    path = os.environ.get('MMR_EXIT_DIFFERENTIAL_DUMP')
    if path:
        with open(path, 'a') as out:
            out.write(json.dumps(record, sort_keys=True) + '\n')


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(RATE_STATES))
@pytest.mark.parametrize('exit_order, path', list(EXPECTED),
                         ids=[f'{function.__name__.strip("_")}-{path}' for function, path in EXPECTED])
async def test_an_exit_given_as_a_quantity_reaches_the_broker_as_it_did_before(tmp_path, exit_order, path, state):
    trader, books = _trader(durable_dir=tmp_path)
    _apply_to_the_gate_stack(state, trader, books)
    try:
        replies = await exit_order(trader, books, TraderServiceApi(trader), path)
    finally:
        shut_down(trader)

    # Every order that reached the broker has its audit row, stamped exit-class or not.
    audit_rows = [(row.order_id, row.quantity, bool((row.metadata or {}).get('exit_class')),
                   (row.metadata or {}).get('notional_evaluable')) for row in submissions(trader.event_store.events)]
    stamped = {order_id: exit_class for order_id, _, exit_class, _ in audit_rows}
    exits = [row for row, trade in zip(_sent(trader), trader.placed) if stamped[trade.order.orderId]]
    others = [row for row, trade in zip(_sent(trader), trader.placed) if not stamped[trade.order.orderId]]
    cancels = trader.client.ib.cancelOrder.call_count
    _dump(dict(exit=exit_order.__name__, path=path, state=state, exits=exits, others=others, cancels=cancels,
               replies=[_reply(reply) for reply in replies], audit=[row[1:] for row in audit_rows]))

    assert (exits, cancels) == EXPECTED[exit_order, path]
    if exit_order is not _FLIP:
        # Nothing but the exit went out, and the caller was told it did.
        assert others == []
        assert all(reply.is_success() for reply in replies), [reply.error for reply in replies]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'direct'])
@pytest.mark.parametrize('state', list(RATE_STATES))
async def test_the_opening_half_of_a_flip_never_takes_its_reduction_with_it(tmp_path, path, state):
    """SELL 150 against 100 held. The 100 that close are placed in every
    state (the test above). The 50 that would open a short are an OPENING
    order: placed on healthy rows; refused when USD has no rate, with the
    reduction standing and the reply saying PARTIAL; and, when a real plain
    row answers beside a sentinel ledger row, gated on that row and placed
    (before the repair: refused, valued at 2.1 billion per dollar)."""
    trader, books = _trader(durable_dir=tmp_path)
    _apply_to_the_gate_stack(state, trader, books)
    try:
        reply, = await _FLIP(trader, books, TraderServiceApi(trader), path)
    finally:
        shut_down(trader)
    sent = _sent(trader)
    assert sent[0] == _CLOSE_100
    has_a_usd_rate = state in ('healthy', 'ledger-row=unset-integer-beside-a-real-plain-row')
    if has_a_usd_rate:
        assert sent[1:] == [(100, 'SELL', 50.0, 'MKT', None, None, 'Submitted')] and reply.is_success()
    else:
        assert sent[1:] == []
        assert 'PARTIAL' in reply.error and 'reduction' in reply.error, reply.error


# --------------------------------------------------------------------------
# A strategy's close: the real AutoExecutor, through propose / approve
# --------------------------------------------------------------------------

def _the_strategys_account_rows(ctx, state) -> None:
    """NetLiquidation 100,000 CAD and a plain USD rate of 1.25, changed as the
    state says; read by production code on the server, and handed to the SDK
    by the server's own ``get_fx_rates``."""
    server = ctx.server
    rows_of, net_liquidation = RATE_STATES[state]
    rows = rows_of([
        SimpleNamespace(account=server.ib_account, tag='NetLiquidation', currency='CAD',
                        value='100000' if net_liquidation is None else net_liquidation),
        SimpleNamespace(account=server.ib_account, tag='ExchangeRate', currency='USD', value='1.25')],
        server.ib_account)
    server.client.ib.accountValues = lambda: rows
    use_real_account_reader(server)
    server.book = SimpleNamespace(
        get_open_order_count=lambda *_: 0,
        get_order=lambda order_id: next(
            (trade.order for trade in server.placed if trade.order.orderId == order_id), None))
    ctx.sdk._client.rpc().get_fx_rates = lambda: ctx.api.get_fx_rates()


def _a_holding_of_four(ctx, monkeypatch, with_its_stop: bool) -> None:
    """The strategy holds 4 AUDIT, bought and filled on healthy rows; with
    ``with_its_stop`` its 8% disaster stop is working at the broker."""
    if with_its_stop:
        monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
        ctx.sdk._contract_map = {}
        rpc = ctx.sdk._client.rpc()
        rpc.place_standalone_order = lambda **arguments: asyncio.run(ctx.api.place_standalone_order(**arguments))
        rpc.cancel_order = lambda order_id: ctx.api.cancel_order(order_id)
    _the_strategys_account_rows(ctx, 'healthy')
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, quantity=4))
    entry, = ctx.server.placed
    ctx.fill(entry)
    ctx.manager.manage_positions()


def _the_strategy_says_sell(ctx) -> list:
    """The SELL signal one bar later, and two management passes. Returns what
    the executor sent after the entry: (action, quantity, type, trigger, status now)."""
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=1)))
    ctx.manager.manage_positions()
    ctx.manager.manage_positions()
    return [(trade.order.action, float(trade.order.totalQuantity), trade.order.orderType,
             None if trade.order.orderType != 'STP' else float(trade.order.auxPrice), trade.orderStatus.status)
            for trade in ctx.server.placed[1:]]


@pytest.mark.parametrize('state', list(RATE_STATES))
def test_a_strategys_close_reaches_the_broker_as_it_did_before(native, monkeypatch, state):
    ctx = native
    _a_holding_of_four(ctx, monkeypatch, with_its_stop=False)
    _the_strategys_account_rows(ctx, state)

    sent = _the_strategy_says_sell(ctx)

    _dump(dict(exit='a_strategys_close', path='executor', state=state, exits=sent,
               cancels=ctx.server.client.ib.cancelOrder.call_count))
    assert sent == [('SELL', 4.0, 'MKT', None, 'Submitted')]
    assert ctx.server.client.ib.cancelOrder.call_count == 0
    closing, = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    assert ctx.proposals.get(closing['payload']['proposal_id']).status == 'EXECUTED'


@pytest.mark.parametrize('state', list(RATE_STATES))
def test_a_strategys_close_beside_its_working_stop_reaches_the_broker_as_it_did_before(native, monkeypatch, state):
    """The executor cancels its own stop and sells the four shares; no other
    order is cancelled and no stop is placed again."""
    ctx = native
    _a_holding_of_four(ctx, monkeypatch, with_its_stop=True)
    assert [(trade.order.orderType, trade.orderStatus.status) for trade in ctx.server.placed[1:]] == [
        ('STP', 'Submitted')]
    _the_strategys_account_rows(ctx, state)

    sent = _the_strategy_says_sell(ctx)

    _dump(dict(exit='a_strategys_close_beside_its_stop', path='executor', state=state, exits=sent,
               cancels=ctx.server.client.ib.cancelOrder.call_count))
    assert sent == [('SELL', 4.0, 'STP', 9.2, 'Cancelled'), ('SELL', 4.0, 'MKT', None, 'Submitted')]
    assert ctx.server.client.ib.cancelOrder.call_count == 1
