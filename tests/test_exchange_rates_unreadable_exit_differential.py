"""Exits while the exchange-rate table cannot be READ: the differential (BUG-402).

``Trader.convert_notional`` answers "no rate" whatever its reader raises, and
both order paths refuse an OPENING order by name when the table cannot be
read (tests/test_exchange_rates_unreadable.py). Neither may change what an
exit does: the first rule of the system is that an exit is never refusable.

This file is the acceptance test for that. Every kind of exit below goes
through the real stack - the RPC handlers, the Trader on its durable-intent
branch, the splitter, the gate, the chokepoint and the audit writer; for a
strategy's close the real ``AutoExecutor`` and ``MMR.propose`` / ``approve``
as well - in each state in which the table cannot be read, and what reaches
the broker (every order, its status, the cancels) is compared with ONE table:
``EXPECTED`` of tests/test_exchange_rate_rows_exit_differential.py, which is
what the tree before decision 54's repair sent on healthy rows.

The tests marked "as it did before" use nothing this repair added and pass
unchanged on the tree before it (829144a5): passing on both trees is the
differential. To see everything else an exit produces, old tree against new,
run this file on each with ``MMR_EXIT_DIFFERENTIAL_DUMP=<file>`` and compare.
Measured: the orders, their statuses and the cancels are identical in every
cell. What differs is what the repair is for - the exit's audit row is there
(it was lost), ``DURABILITY DEGRADED`` is not logged - and the reply for the
OPENING half of a position-crossing order, which is refused in words where it
was the reader's exception.

The tests marked "keeps its record" state the new behaviour and fail on the
old tree.

HARM: a close, a stop or a strategy's exit that does not go out, goes out
smaller, or cancels a working stop it would not have cancelled, because the
account feed raised.
"""

from __future__ import annotations

import logging

import pytest
from ib_async import Forex

from gate_harness import place, shut_down, submissions
from test_account_rows_order_paths import _sent, _trader
from test_exchange_rate_rows_exit_differential import (
    EXPECTED, _FLIP, _a_holding_of_four, _dump, _reply, _the_strategy_says_sell)
from test_executor_close_identity import HELD, NATIVE_OWNER, native  # noqa: F401  (native is a fixture)
from trader.messaging.trader_service_api import TraderServiceApi

EURUSD = 12087792


# --------------------------------------------------------------------------
# The states: the table cannot be read (and, as controls, it can)
# --------------------------------------------------------------------------

def _healthy(trader) -> None:
    pass


def _the_reader_raises(error: Exception):
    def apply(trader) -> None:
        def reader():
            raise error
        trader.fx_rates_to_base = reader
    return apply


def _the_account_feed_raises(trader) -> None:
    def feed():
        raise RuntimeError('the account feed is broken')
    trader.client.ib.accountValues = feed


STATES = {
    'healthy': _healthy,
    # an error the conversion let through before the repair
    'the-reader-raises-OverflowError': _the_reader_raises(OverflowError('int too large to convert to float')),
    'the-account-feed-raises': _the_account_feed_raises,
    # an error it always read as "no rate": nothing but a WARNING is new
    'the-reader-raises-TypeError': _the_reader_raises(TypeError("'NoneType' object is not iterable")),
}
UNREADABLE = [state for state in STATES if state != 'healthy']


# --------------------------------------------------------------------------
# One more exit than the table has: a currency close
# --------------------------------------------------------------------------

async def _a_currency_close_at_a_limit(trader, books, api, path):
    eurusd = Forex('EURUSD', conId=EURUSD)
    books.quote(eurusd, bid=1.08, ask=1.10)
    books.hold(eurusd, 20_000)
    return [await place(trader, path, eurusd, 'SELL', 20_000, limit=1.08)]


EXITS = dict(EXPECTED)
for _path in ('expressive', 'direct'):
    EXITS[_a_currency_close_at_a_limit, _path] = ([(EURUSD, 'SELL', 20_000.0, 'LMT', 1.08, None, 'Submitted')], 0)


async def _run(tmp_path, exit_order, path, state, caplog):
    trader, books = _trader(durable_dir=tmp_path)
    STATES[state](trader)
    with caplog.at_level(logging.WARNING):
        try:
            replies = await exit_order(trader, books, TraderServiceApi(trader), path)
        finally:
            shut_down(trader)
    return trader, replies


_IDS = [f'{function.__name__.strip("_")}-{path}' for function, path in EXITS]


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('exit_order, path', list(EXITS), ids=_IDS)
async def test_an_exit_reaches_the_broker_as_it_did_before(tmp_path, exit_order, path, state, caplog):
    trader, replies = await _run(tmp_path, exit_order, path, state, caplog)
    sent = _sent(trader)
    cancels = trader.client.ib.cancelOrder.call_count
    rows = sorted((row.order_id, bool((row.metadata or {}).get('exit_class')),
                   (row.metadata or {}).get('notional_evaluable'))
                  for row in submissions(trader.event_store.events))
    degraded = sorted({record.getMessage().split(':')[0] for record in caplog.records
                       if 'DURABILITY DEGRADED' in record.getMessage()})
    _dump(dict(exit=exit_order.__name__, path=path, state=state, sent=sent, cancels=cancels,
               replies=[_reply(reply) for reply in replies], audit=rows, degraded=degraded))

    orders, expected_cancels = EXITS[exit_order, path]
    assert cancels == expected_cancels
    if exit_order is _FLIP:
        # SELL 150 against 100 held: the 100 that close are placed in every
        # state. The 50 that open a short are an opening order: placed on a
        # table that can be read, never on one that cannot.
        assert sent[:1] == orders
        if state == 'healthy':
            assert sent[1:] == [(100, 'SELL', 50.0, 'MKT', None, None, 'Submitted')]
        else:
            assert sent[1:] == []
    else:
        # The exit, whole, and nothing else; and the caller is told it went.
        assert sent == orders
        assert all(reply.is_success() for reply in replies), [reply.error for reply in replies]


@pytest.mark.asyncio
@pytest.mark.parametrize('state', UNREADABLE)
@pytest.mark.parametrize('exit_order, path', list(EXITS), ids=_IDS)
async def test_an_exit_keeps_its_record_and_the_journal_is_not_blamed(tmp_path, exit_order, path, state, caplog):
    """NEW with the repair (fails before it for the two states whose error
    the conversion let through): every order that reached the broker has its
    ORDER_SUBMITTED row, stamped exit-class, and nothing says the journal is
    degraded."""
    trader, _ = await _run(tmp_path, exit_order, path, state, caplog)
    rows = {row.order_id: row.metadata or {} for row in submissions(trader.event_store.events)}
    assert sorted(rows) == sorted(trade.order.orderId for trade in trader.placed)
    assert all(metadata.get('exit_class') is True for metadata in rows.values()), rows
    lines = [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]
    assert not any('DURABILITY DEGRADED' in line for line in lines), lines
    assert not getattr(trader, '_journal_degraded', '')


# --------------------------------------------------------------------------
# A strategy's close: the real AutoExecutor, through propose / approve
# --------------------------------------------------------------------------

def _apply_to_the_strategys_server(ctx, state) -> None:
    """The server of the executor's stack reads its account rows with
    production code (``_a_holding_of_four`` set that up on healthy rows);
    from here on its rate table is in ``state``."""
    STATES[state](ctx.server)


@pytest.mark.parametrize('state', list(STATES))
def test_a_strategys_close_reaches_the_broker_as_it_did_before(native, monkeypatch, state):
    ctx = native
    _a_holding_of_four(ctx, monkeypatch, with_its_stop=False)
    _apply_to_the_strategys_server(ctx, state)

    sent = _the_strategy_says_sell(ctx)

    _dump(dict(exit='a_strategys_close', path='executor', state=state, sent=sent,
               cancels=ctx.server.client.ib.cancelOrder.call_count))
    assert sent == [('SELL', 4.0, 'MKT', None, 'Submitted')]
    assert ctx.server.client.ib.cancelOrder.call_count == 0
    closing, = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    assert ctx.proposals.get(closing['payload']['proposal_id']).status == 'EXECUTED'


@pytest.mark.parametrize('state', list(STATES))
def test_a_strategys_close_beside_its_working_stop_reaches_the_broker_as_it_did_before(native, monkeypatch, state):
    """The executor cancels its own stop and sells the four shares; no other
    order is cancelled and no stop is placed again."""
    ctx = native
    _a_holding_of_four(ctx, monkeypatch, with_its_stop=True)
    assert [(trade.order.orderType, trade.orderStatus.status) for trade in ctx.server.placed[1:]] == [
        ('STP', 'Submitted')]
    _apply_to_the_strategys_server(ctx, state)

    sent = _the_strategy_says_sell(ctx)

    _dump(dict(exit='a_strategys_close_beside_its_stop', path='executor', state=state, sent=sent,
               cancels=ctx.server.client.ib.cancelOrder.call_count))
    assert sent == [('SELL', 4.0, 'STP', 9.2, 'Cancelled'), ('SELL', 4.0, 'MKT', None, 'Submitted')]
    assert ctx.server.client.ib.cancelOrder.call_count == 1
