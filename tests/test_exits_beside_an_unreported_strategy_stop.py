"""Exits beside a strategy stop the broker has not reported on this connection:
what reaches the broker.

Owner decision 1 (2026-12-13, question 17i, BUG-62): "Operator release:
nothing automatic; ... the executor gets the same attested act". This file is
the differential of exits for the EXECUTOR's half of that decision (the
trader's half is tests/test_exits_behind_a_journal_only_row.py): the same
table of scenarios was run on the tree before the change and on the tree with
it, and every cell is written down here as the tree WITH the change answers
it. Set ``MMR_D06_EXITS_OUT`` to a path to have every cell's record written
there as JSON (that is how the two trees were compared, 2026-12-15).

The state. Both services are real and share one trading database
(``stale_state_support.native_stack``); only the IB transport is the review
fake. Session one: the operator holds 100 shares, a strategy buys 40 beside
them and its disaster stop works. Both services stop; the stop ends at the
broker unobserved; both start again on the same files. The trader lists the
stop from its journal alone, and the executor counts that row as the
holding's stop - the state the change newly REPORTS (one ERROR, a count in
the status metrics) and, after the operator's two attested acts, releases.

Seven exits, each run in that state without any act and with the acts:

1. the plain close of everything the account holds (SELL 140);
2. a partial close (SELL 15);
3. an exit beside a stop that IS working on this connection (the control
   state: the same restart, the broker still has the stop);
4. an order that crosses the position (SELL 160 against 140): its reduction;
5. the strategy's own close (its SELL signal, through the executor);
6. the operator's close of the strategy's holding, routed through the
   strategy's executor (`mmr close`);
7. a strategy's close behind ANOTHER owner's journal-only order that covers
   the whole position (no stops; the operator's resting SELL 140 ended while
   the services were down) - the executor's own prediction of a deferral.

EQUAL ON BOTH TREES - every cell in which the operator does not act
("nothing automatic"): the same answers, the same orders at the broker, the
same cancels asked, the same close intents.

DIFFERENT, each with the sentence that accepts it:

* Scenarios 1, 2, 4 with the acts. The trader's settlement lets the operator's
  exit out whole on both trees (that is the trader's half, already on the
  base): the SAME exits reach the broker on both. What differs is the
  executor's release, which is accepted (before: refused, "the broker
  snapshot still shows matching orders"), and in scenario 2 what follows it:
  the strategy's 40 get a working stop again (before: none, for good). In 1
  and 4 the operator's exit of all 140 holds every share, so no stop is
  placed on either tree. Accepted by: "the executor gets the same attested
  act".
* Scenario 3, either way: nothing differs. The release of a stop the broker
  reports on this connection is refused on both trees, in the same words.
* Scenarios 5 and 6 with the acts: the close that waited for a cancel that
  could never be confirmed is sent, once, for the strategy's 40. Before: it
  stayed WAITING on every pass. Accepted by: "the executor gets the same
  attested act".
* Scenario 7 with the TRADER's act alone: the strategy's close, which the
  executor itself kept back on every pass behind the journal-only row, goes
  out. Before: it stayed deferred although the trader, asked, would have
  placed it. Accepted by the same decision: once the operator has released
  the row it is "not evidence" (decision brief, 17i; D05 rule 6).

In no cell, on either tree: a working stop cancelled, an exit shrunk, a
strategy's exit sent twice. Asserted below for every cell. (Scenarios 1 to 4
ask for the operator's exit twice, as the trader's table does: the second
replaces the first where it is the same owner's exit of the whole capacity,
and stands beside it where it is a partial one. Scenario 4's opening 20 are
placed because this harness calls the trader below its RPC gate.)
"""
from __future__ import annotations

import asyncio
import json
import os

import pytest

from stale_state_support import Clock, executor_environment, native_stack
from test_intent_support import age_opening_fills
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutionError

QUANTITY, MANUAL = 40, 100
MARKET = {'order_type': 'MARKET'}
REASON = 'the broker no longer reports this order; looked up in TWS'
_RECORDS: dict = {}


def _record(name: str, record: dict) -> dict:
    _RECORDS[name] = record
    path = os.environ.get('MMR_D06_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
    return record


def _answer(result) -> list:
    failed = not result.is_success()
    return [result.is_success(), (result.error or '').split(':')[0].split(' ')[0] if failed else '']


def _at_broker(ctx) -> list:
    return [[trade.order.orderType, trade.order.action, float(trade.order.totalQuantity),
             trade.orderStatus.status] for trade in ctx.server.placed]


def _closes(ctx) -> list:
    return [[intent['status'], len(intent['payload'].get('order_ids') or [])]
            for intent in ctx.executor.intents.all(kind='CLOSE')]


def _session_one(tmp_path, monkeypatch, *, stops: bool):
    """The strategy buys 40 beside the operator's 100. With ``stops`` its
    disaster stop is placed; without, the operator rests a SELL for all 140.
    Returns the order that will end (or not) while the services are down."""
    first = native_stack(tmp_path, monkeypatch, held=MANUAL)
    first.executor._process_signal(first.work(quantity=QUANTITY))
    opening, = first.server.placed
    first.fill(opening)
    first.executor.manage_positions()
    if not stops:
        resting = asyncio.run(first.api.place_standalone_order(
            contract=first.contract, action='SELL', quantity=MANUAL + QUANTITY, order_type='LMT',
            limit_price=12.0))
        assert resting.is_success(), resting.error
    order = first.server.placed[-1]
    first.stop()
    return order


def _session_two(tmp_path, monkeypatch, *, still_working=None):
    second = native_stack(tmp_path, monkeypatch, held=MANUAL + QUANTITY, first_order_id=101)
    if still_working is not None:
        second.still_working(still_working)
    age_opening_fills(second.executor)
    second.executor.submit_management = lambda: None      # every pass is made by the scenario
    second.executor.manage_positions()
    return second


def _settle(ctx) -> list:
    """The trader's act (`mmr reservations settle ... --attest`) for every
    blocking reservation with no working order behind it."""
    at_broker = {(trade.order.clientId, trade.order.orderId) for trade in ctx.server.client.ib.openTrades()}
    answers = []
    for row in asyncio.run(ctx.server.list_order_reservations()):
        if row['blocking'] and (row['client_id'], row['order_id']) not in at_broker:
            answer = asyncio.run(ctx.server.settle_order_reservation(
                row['intent_id'], row['client_id'], row['order_id'], REASON))
            answers.append(bool(answer.get('settled')))
    return answers


def _release(ctx, stop_filled=0) -> list:
    """The executor's act (`mmr strategies resolve-intent ... --attest
    --stop-filled 0`) for every active protective intent. On the tree before
    the change the call takes no stated fill; it is made as that tree has it."""
    answers = []
    for intent in ctx.executor.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='PROTECTIVE',
                                           active=True):
        try:
            try:
                ctx.executor._resolve_execution_intent_on_worker(intent['intent_id'], REASON, stop_filled)
            except TypeError:
                ctx.executor._resolve_execution_intent_on_worker(intent['intent_id'], REASON)
            answers.append('released')
        except AutoExecutionError as refused:
            answers.append('refused: ' + str(refused).split(': ', 1)[1].split(' [')[0])
    return answers


def _passes(ctx, count=3):
    for _ in range(count):
        ctx.executor.manage_positions()


def _operator_sells(quantity):
    def exit_(ctx, clock, act):
        first = _answer(asyncio.run(ctx.server.place_expressive_order(
            ctx.contract, 'SELL', quantity, MARKET, client_intent_id='exit-1')))
        acts = dict(trader=_settle(ctx), executor=_release(ctx)) if act else {}
        second = _answer(asyncio.run(ctx.server.place_expressive_order(
            ctx.contract, 'SELL', quantity, MARKET, client_intent_id='exit-2')))
        _passes(ctx)
        return dict(first=first, second=second, acts=acts)
    return exit_


def _strategy_sells(ctx, clock, act):
    ctx.executor._process_signal(ctx.work(action=Action.SELL, bar_ts=clock.next_bar()))
    _passes(ctx)
    waiting = _closes(ctx)
    acts = dict(trader=_settle(ctx), executor=_release(ctx)) if act else {}
    _passes(ctx)
    return dict(first=waiting, acts=acts)


def _operator_closes_through_the_executor(ctx, clock, act):
    report = ctx.executor._operator_close_on_worker(ctx.owner, ctx.contract.conId, 'operator close')
    _passes(ctx)
    waiting = _closes(ctx)
    acts = dict(trader=_settle(ctx), executor=_release(ctx)) if act else {}
    _passes(ctx)
    return dict(first=[report.get('status'), waiting], acts=acts)


def _strategy_sells_behind_another_owners_row(ctx, clock, act):
    """Scenario 7. Each SELL signal asks for the retry at once (a fresh SELL
    skips the backoff), so every signal is one examination of the deferral."""
    for _ in range(2):
        ctx.executor._process_signal(ctx.work(action=Action.SELL, bar_ts=clock.next_bar()))
        ctx.executor.manage_positions()
    waiting = _closes(ctx)
    acts = dict(trader=_settle(ctx)) if act else {}          # the TRADER's act alone
    ctx.executor._process_signal(ctx.work(action=Action.SELL, bar_ts=clock.next_bar()))
    _passes(ctx)
    return dict(first=waiting, acts=acts)


# name -> (strategy stops?, is the session-one order still working?, the exit)
SCENARIOS = {
    '1 plain close': (True, False, _operator_sells(MANUAL + QUANTITY)),
    '2 partial close': (True, False, _operator_sells(15)),
    '3 exit beside a working stop': (True, True, _operator_sells(MANUAL)),
    '4 position-crossing order': (True, False, _operator_sells(MANUAL + QUANTITY + 20)),
    "5 strategy's close": (True, False, _strategy_sells),
    "6 operator's close through the executor": (True, False, _operator_closes_through_the_executor),
    "7 strategy's close behind another owner's row": (False, False, _strategy_sells_behind_another_owners_row),
}


def _run(tmp_path, name, act):
    stops, working, exit_ = SCENARIOS[name]
    with pytest.MonkeyPatch.context() as patch:
        clock = Clock()
        executor_environment(patch, clock, protective_pct='8' if stops else '0')
        order = _session_one(tmp_path, patch, stops=stops)
        ctx = _session_two(tmp_path, patch, still_working=order if working else None)
        try:
            record = exit_(ctx, clock, act)
            record.update(broker=_at_broker(ctx), cancels=sorted(set(ctx.cancel_calls)), closes=_closes(ctx),
                          holding=(ctx.executor.state.open_position(ctx.owner, ctx.contract.conId)
                                   or {}).get('quantity'))
        finally:
            ctx.stop()
    return _record(f'{name} / {"act" if act else "no act"}', record)


SENT = [True, '']
WAITING, SOLD = [['WAITING', 0]], [['WORKING', 1]]
REFUSED = 'refused: the broker snapshot still shows matching orders'
STILL_SHOWS = [REFUSED]

# What the tree answers and holds at the end of each cell. `broker`: every
# order the second session's broker has seen, in order. `cancels`: the order
# ids a cancel was asked for (2 is the journal-only stop of session one).
WITHOUT_THE_ACT = {     # identical on the tree before the change (measured on both, 2026-12-15)
    '1 plain close': dict(      # clamped to the 100 the journal-only stop does not hold; asked again, replaced
        first=SENT, second=SENT, cancels=[],
        broker=[['MKT', 'SELL', 100.0, 'Cancelled'], ['MKT', 'SELL', 100.0, 'Submitted']],
        closes=[], holding=40.0),
    '2 partial close': dict(
        first=SENT, second=SENT, cancels=[],
        broker=[['MKT', 'SELL', 15.0, 'Submitted'], ['MKT', 'SELL', 15.0, 'Submitted']],
        closes=[], holding=40.0),
    '3 exit beside a working stop': dict(
        first=SENT, second=SENT, cancels=[],
        broker=[['STP', 'SELL', 40.0, 'Submitted'], ['MKT', 'SELL', 100.0, 'Cancelled'],
                ['MKT', 'SELL', 100.0, 'Submitted']],
        closes=[], holding=40.0),
    '4 position-crossing order': dict(      # reduction 100, then the 20 that open (this harness has no RPC gate)
        first=SENT, second=SENT, cancels=[],
        broker=[['MKT', 'SELL', 100.0, 'Cancelled'], ['MKT', 'SELL', 20.0, 'Cancelled'],
                ['MKT', 'SELL', 100.0, 'Submitted'], ['MKT', 'SELL', 20.0, 'Submitted']],
        closes=[], holding=40.0),
    "5 strategy's close": dict(first=WAITING, cancels=[2], broker=[], closes=WAITING, holding=40.0),
    "6 operator's close through the executor": dict(
        first=['PENDING', WAITING], cancels=[2], broker=[], closes=WAITING, holding=40.0),
    "7 strategy's close behind another owner's row": dict(
        first=WAITING, cancels=[], broker=[], closes=WAITING, holding=40.0),
}
WITH_THE_ACT = {        # the tree before the change: the executor's act refused (STILL_SHOWS) in every cell
    '1 plain close': dict(      # same orders on both trees: the exit of all 140 holds the shares a stop would
        first=SENT, second=SENT, acts=dict(trader=[True], executor=['released']), cancels=[],
        broker=[['MKT', 'SELL', 100.0, 'Cancelled'], ['MKT', 'SELL', 140.0, 'Submitted']],
        closes=[], holding=40.0),
    '2 partial close': dict(    # before: the same two exits and NO stop for the strategy's 40
        first=SENT, second=SENT, acts=dict(trader=[True], executor=['released']), cancels=[],
        broker=[['MKT', 'SELL', 15.0, 'Submitted'], ['MKT', 'SELL', 15.0, 'Submitted'],
                ['STP', 'SELL', 40.0, 'Submitted']],
        closes=[], holding=40.0),
    '3 exit beside a working stop': dict(   # identical on both trees
        first=SENT, second=SENT, acts=dict(trader=[], executor=STILL_SHOWS), cancels=[],
        broker=[['STP', 'SELL', 40.0, 'Submitted'], ['MKT', 'SELL', 100.0, 'Cancelled'],
                ['MKT', 'SELL', 100.0, 'Submitted']],
        closes=[], holding=40.0),
    '4 position-crossing order': dict(      # same orders on both trees
        first=SENT, second=SENT, acts=dict(trader=[True], executor=['released']), cancels=[],
        broker=[['MKT', 'SELL', 100.0, 'Cancelled'], ['MKT', 'SELL', 20.0, 'Cancelled'],
                ['MKT', 'SELL', 140.0, 'Submitted'], ['MKT', 'SELL', 20.0, 'Submitted']],
        closes=[], holding=40.0),
    "5 strategy's close": dict(
        first=WAITING, acts=dict(trader=[True], executor=['released']), cancels=[2],
        broker=[['MKT', 'SELL', 40.0, 'Submitted']], closes=SOLD, holding=40.0),
    "6 operator's close through the executor": dict(
        first=['PENDING', WAITING], acts=dict(trader=[True], executor=['released']), cancels=[2],
        broker=[['MKT', 'SELL', 40.0, 'Submitted']], closes=SOLD, holding=40.0),
    "7 strategy's close behind another owner's row": dict(
        first=WAITING, acts=dict(trader=[True]), cancels=[],
        broker=[['MKT', 'SELL', 40.0, 'Submitted']], closes=SOLD, holding=40.0),
}


@pytest.mark.parametrize('name', sorted(SCENARIOS))
def test_without_the_operators_acts_every_exit_is_where_it_was(tmp_path, name):
    """Nothing automatic: the same answers, the same orders at the broker and
    the same cancels as on the tree before the change."""
    record = _run(tmp_path, name, act=False)
    expected = WITHOUT_THE_ACT[name]
    assert {key: record[key] for key in expected} == expected, record


@pytest.mark.parametrize('name', sorted(SCENARIOS))
def test_after_the_operators_acts_the_exit_goes_out_once_and_as_asked(tmp_path, name):
    record = _run(tmp_path, name, act=True)
    expected = WITH_THE_ACT[name]
    assert {key: record[key] for key in expected} == expected, record


@pytest.mark.parametrize('act', [False, True], ids=['no act', 'act'])
@pytest.mark.parametrize('name', sorted(SCENARIOS))
def test_no_working_stop_is_cancelled_and_no_strategy_exit_is_sent_twice(tmp_path, name, act):
    """The stop that IS working at the broker (scenario 3) is as it was after
    every cell, and so is the stop placed after a release; the only orders
    cancelled are market exits of the operator that this table itself placed
    twice (a repeated exit of one owner replaces the earlier one, as always);
    the only cancel the executor asks for is of the journal-only stop (order
    2), which no broker has; and a strategy's exit is at the broker at most
    once."""
    record = _run(tmp_path, name, act)
    assert [row for row in record['broker'] if row[0] == 'STP' and row[3] != 'Submitted'] == [], record
    assert set(record['cancels']) <= {2}, record
    if name[0] in '567':
        assert [row for row in record['broker'] if row[0] == 'MKT'] in (
            [], [['MKT', 'SELL', 40.0, 'Submitted']]), record
