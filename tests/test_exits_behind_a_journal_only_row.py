"""Exits behind a journal row the broker has not reported on this connection:
what reaches the broker.

Owner decision 1 (2026-12-13, question 17i, BUG-62): "Operator release:
nothing automatic; `reservations settle --attest` accepted once this
connection has replayed and read open orders and nothing matches". This file
is the differential of exits for the trader's half of that decision: the same
table of scenarios was run on the tree before the change and on the tree with
it, and every cell is written down here as the tree WITH the change answers
it. Set ``MMR_D05_EXITS_OUT`` to a path to have every cell's record written
there as JSON (that is how the two trees were compared).

The state. A first service places protective stops and journals them as
working; it stops; the orders end at the broker unobserved; a second service
starts on the same files against a broker that does not list them. The second
service's tracker hydrates each row: a working order that does not exist.

Seven exits, each run twice in that state:

1. the plain close of the whole long position (stop of 40 over 40 held);
2. a partial close (15 of 40);
3. a close of the whole position beside a stop that IS still working (15,
   another strategy's) and a journal-only one (10);
4. an order that crosses the position (SELL 60 against 40 long): its
   reduction half;
5. a strategy's own close of the holding its journal-only stop "protects";
6. the cover of the short position (BUY 25 behind a journal-only BUY stop);
7. a new protective stop over the whole position.

EQUAL ON BOTH TREES - every cell in which the operator does not act
("nothing automatic"): the same answers, the same orders at the broker, no
cancel. The exit is DEFERRED behind the journal-only row (or sent for what is
left beside it, scenario 3) exactly as before; the only difference is in the
words - the DEFERRED reason marks the claim "known from the journal only".

DIFFERENT, with the sentence that accepts it - the operator runs `mmr
reservations settle ... --attest` for the journal-only row:
  Before: refused ("broker evidence matches this identity") and every exit
  stayed where it was. Now: accepted, and the exit that was deferred goes out
  whole (scenario 3: for exactly what the live stop does not hold; the earlier,
  smaller exit is replaced as any exit is when a larger one of its owner
  follows). Accepted by: "`reservations settle --attest` accepted once this
  connection has replayed and read open orders and nothing matches".

Scenario 4 answers "flip split ... DEFERRED" before the act and PARTIAL after
it on the new tree: the reduction of 40 is at the broker and the opening 20 is
refused by the gates of this harness (it has no risk gate), as an opening is.

Cancels: one, the same on both trees and in every cell of scenario 3 - the
second exit of 40 replaces the first exit of the same owner (15, a market
order this table placed), as a repeated exit always does. With the change the
replacement is 25 after the act and 15 without it; before the change it is 15
either way. A working stop is never cancelled, shrunk or resized on either
tree: asserted for every cell.

NOT IN THIS TABLE, because the change does not touch it: a row the broker has
reported on this connection (the release refuses as before - see
tests/test_journal_only_rows.py), a claim under another client id, and what
the executor does with its own record of the stop (the executor's half, D06).
"""
from __future__ import annotations

import asyncio
import copy
import json
import os

import pytest
from ib_async import OrderStatus, Position, Stock, Trade

from review.test_review_order_contract import _stock
from stale_state_support import durable_trader, stop_trader

LONG = _stock()                                     # AUDIT, conId 100
SHORT = Stock('HEDGE', 'SMART', 'USD', conId=300)
BOOK = {LONG.conId: (LONG, 40.0, 10.0), SHORT.conId: (SHORT, -25.0, 7.5)}
STOP_PRICE = {LONG.conId: 8.0, SHORT.conId: 9.0}
MARKET = {'order_type': 'MARKET'}
TERMINAL = ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')
_RECORDS: dict = {}


def _hold(server):
    server.get_positions = lambda: [
        Position(server.ib_account, contract, quantity, cost) for contract, quantity, cost in BOOK.values()]


async def _stop(server, contract, action, quantity, owner, intent_id):
    before = len(server.placed)
    placed = await server.place_standalone_order(
        contract, action, quantity, 'STP', aux_price=STOP_PRICE[contract.conId],
        order_ref=owner, client_intent_id=intent_id)
    assert placed.is_success(), placed.error
    trade, = server.placed[before:]
    return trade


async def _restart(tmp_path, stops, still_working=()):
    """Service A places ``stops`` [(contract, action, quantity, owner, intent)]
    and stops; the orders not named in ``still_working`` end unobserved;
    service B starts on the same files."""
    first = durable_trader(tmp_path, 40)
    _hold(first)
    placed = {intent: await _stop(first, contract, action, quantity, owner, intent)
              for contract, action, quantity, owner, intent in stops}
    stop_trader(first)
    second = durable_trader(tmp_path, 40, first_order_id=101)
    _hold(second)
    for intent in still_working:
        trade = placed[intent]
        live = Trade(trade.contract, copy.copy(trade.order), OrderStatus(
            orderId=trade.order.orderId, status='Submitted', filled=0,
            remaining=trade.order.totalQuantity))
        second.placed.append(live)
        second.order_tracker.on_trade(live)
    return second


async def _settle_what_the_broker_does_not_have(server, conid):
    """The operator's act, for every blocking reservation with no working
    order behind it. Returns [(intent, settled, first words of a refusal)]."""
    at_broker = {(t.order.clientId, t.order.orderId) for t in server.client.ib.openTrades()}
    answers = []
    for row in await server.list_order_reservations():
        if not row['blocking'] or row['conid'] != conid or (row['client_id'], row['order_id']) in at_broker:
            continue
        answer = await server.settle_order_reservation(
            row['intent_id'], row['client_id'], row['order_id'],
            'the broker no longer reports this order; verified with mmr orders / mmr trades')
        answers.append([row['intent_id'], bool(answer.get('settled')),
                        (answer.get('error') or '').split('(')[0].strip()])
    return answers


def _answer(result) -> list:
    """The class of a reply: success, and the first word of a refusal."""
    failed = not result.is_success()
    return [result.is_success(), (result.error or '').split(':')[0].split(' ')[0] if failed else '']


def _at_broker(server) -> list:
    """Everything the second service's broker holds or held: [type, action,
    quantity, status], the hydrated-and-still-working stops included."""
    return [[trade.order.orderType, trade.order.action, float(trade.order.totalQuantity),
             trade.orderStatus.status] for trade in server.placed]


def _record(name: str, record: dict) -> dict:
    _RECORDS[name] = record
    path = os.environ.get('MMR_D05_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
    return record


# name -> (the journal's stops, which of them still work, the instrument, the exit)
def _expressive(contract, action, quantity, **kwargs):
    async def send(server, intent_id):
        return await server.place_expressive_order(contract, action, quantity, MARKET,
                                                   client_intent_id=intent_id, **kwargs)
    return send


def _protective(contract, action, quantity, owner):
    async def send(server, intent_id):
        return await server.place_standalone_order(
            contract, action, quantity, 'STP', aux_price=STOP_PRICE[contract.conId],
            order_ref=owner, client_intent_id=intent_id)
    return send


WHOLE_STOP = [(LONG, 'SELL', 40, 'strat', 'old-stop')]
SCENARIOS = {
    '1 plain close': (WHOLE_STOP, (), LONG, _expressive(LONG, 'SELL', 40)),
    '2 partial close': (WHOLE_STOP, (), LONG, _expressive(LONG, 'SELL', 15)),
    '3 close beside a working stop': (
        [(LONG, 'SELL', 10, 'strat_a', 'old-stop'), (LONG, 'SELL', 15, 'strat_b', 'live-stop')],
        ('live-stop',), LONG, _expressive(LONG, 'SELL', 40)),
    '4 position-crossing order': (WHOLE_STOP, (), LONG, _expressive(LONG, 'SELL', 60)),
    "5 strategy's close": (WHOLE_STOP, (), LONG, _expressive(LONG, 'SELL', 40, algo_name='strat')),
    '6 cover of the short': ([(SHORT, 'BUY', 25, 'strat', 'old-stop')], (), SHORT,
                             _expressive(SHORT, 'BUY', 25)),
    '7 new protective stop': (WHOLE_STOP, (), LONG, _protective(LONG, 'SELL', 40, 'strat')),
}

DEFERRED, SENT = [False, 'DEFERRED'], [True, '']
FLIP_DEFERRED, FLIP_PARTIAL = [False, 'flip'], [False, 'PARTIAL']      # scenario 4 (see the docstring)
REFUSED = 'refused: broker evidence matches this identity'

# What each tree answers and holds at the end. `first` / `second`: the exit,
# asked twice (the operator's act, when there is one, between the two).
# `broker`: every order the second service's broker has seen, in order.
WITHOUT_THE_ACT = {     # identical on the tree before the change (measured on both, 2026-12-15)
    '1 plain close': dict(first=DEFERRED, second=DEFERRED, broker=[]),
    '2 partial close': dict(first=DEFERRED, second=DEFERRED, broker=[]),
    '3 close beside a working stop': dict(
        first=SENT, second=SENT,
        broker=[['STP', 'SELL', 15.0, 'Submitted'], ['MKT', 'SELL', 15.0, 'Cancelled'],
                ['MKT', 'SELL', 15.0, 'Submitted']]),
    '4 position-crossing order': dict(first=FLIP_DEFERRED, second=FLIP_DEFERRED, broker=[]),
    "5 strategy's close": dict(first=DEFERRED, second=DEFERRED, broker=[]),
    '6 cover of the short': dict(first=DEFERRED, second=DEFERRED, broker=[]),
    '7 new protective stop': dict(first=DEFERRED, second=DEFERRED, broker=[]),
}
WITH_THE_ACT = {        # the tree before the change: every act refused, the rows of WITHOUT_THE_ACT
    '1 plain close': dict(first=DEFERRED, second=SENT, broker=[['MKT', 'SELL', 40.0, 'Submitted']]),
    '2 partial close': dict(first=DEFERRED, second=SENT, broker=[['MKT', 'SELL', 15.0, 'Submitted']]),
    '3 close beside a working stop': dict(
        first=SENT, second=SENT,
        broker=[['STP', 'SELL', 15.0, 'Submitted'], ['MKT', 'SELL', 15.0, 'Cancelled'],
                ['MKT', 'SELL', 25.0, 'Submitted']]),
    '4 position-crossing order': dict(first=FLIP_DEFERRED, second=FLIP_PARTIAL,
                                      broker=[['MKT', 'SELL', 40.0, 'Submitted']]),
    "5 strategy's close": dict(first=DEFERRED, second=SENT, broker=[['MKT', 'SELL', 40.0, 'Submitted']]),
    '6 cover of the short': dict(first=DEFERRED, second=SENT, broker=[['MKT', 'BUY', 25.0, 'Submitted']]),
    '7 new protective stop': dict(first=DEFERRED, second=SENT, broker=[['STP', 'SELL', 40.0, 'Submitted']]),
}


def _run(tmp_path, name, act):
    stops, still_working, contract, send = SCENARIOS[name]

    async def scenario():
        server = await _restart(tmp_path, stops, still_working)
        try:
            first = await send(server, 'exit-1')
            acts = await _settle_what_the_broker_does_not_have(server, contract.conId) if act else []
            second = await send(server, 'exit-2')
            return dict(first=_answer(first), second=_answer(second), acts=acts, broker=_at_broker(server),
                        marked='known from the journal only' in (first.error or ''))
        finally:
            stop_trader(server)

    return _record(f'{name} / {"act" if act else "no act"}', asyncio.run(scenario()))


@pytest.mark.parametrize('name', sorted(SCENARIOS))
def test_without_the_operators_act_every_exit_is_where_it_was(tmp_path, name):
    """Nothing automatic: the same answers and the same orders at the broker
    as on the tree before the change. Only the words differ - the DEFERRED
    reason says the claim is known from the journal only."""
    record = _run(tmp_path, name, act=False)
    expected = WITHOUT_THE_ACT[name]
    assert {key: record[key] for key in expected} == expected, record
    assert record['marked'] is (expected['first'] != SENT), record


@pytest.mark.parametrize('name', sorted(SCENARIOS))
def test_after_the_operators_act_the_exit_goes_out_as_asked(tmp_path, name):
    """The one accepted difference: the settlement of the journal-only row is
    accepted (the tree before refused it) and the exit that was deferred is
    sent whole - for exactly what orders really working at the broker do not
    hold. No working stop is cancelled, shrunk or resized."""
    record = _run(tmp_path, name, act=True)
    assert record['acts'] == [['old-stop', True, '']], f'the act was refused: {record["acts"]} (before: {REFUSED})'
    expected = WITH_THE_ACT[name]
    assert {key: record[key] for key in expected} == expected, record


@pytest.mark.parametrize('act', [False, True], ids=['no act', 'act'])
@pytest.mark.parametrize('name', sorted(SCENARIOS))
def test_no_working_stop_is_cancelled_shrunk_or_resized(tmp_path, name, act):
    """The stop that IS working at the broker (scenario 3) is as it was after
    every cell; no other cell has one, and no cell cancels an order other than
    an exit this table itself placed."""
    record = _run(tmp_path, name, act)
    live_stops = [row for row in record['broker'][:len(SCENARIOS[name][1])]]
    assert live_stops == [['STP', 'SELL', 15.0, 'Submitted']] * len(SCENARIOS[name][1]), record
    cancelled = [row for row in record['broker'] if row[3] in TERMINAL]
    assert all(row[0] == 'MKT' for row in cancelled), record
    assert len(cancelled) == (1 if name.startswith('3') else 0), record
