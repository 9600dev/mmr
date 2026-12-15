"""A stop the trader cut around an order MMR may not cancel is kept, and said once (D40 rule 5, built with D38).

Owner decision 12 (2026-12-13): an order this client did not place - typed into TWS or the
mobile app, or another API client's - holds its shares; MMR never cancels it. The owner's
answer of 2026-12-15 on PROTECTION beside such an order: "the stop covers only the shares the
manual order leaves free and is not placed when none are free; said once at ERROR, retried. A
working stop is not touched."

So the trader places a strategy's disaster stop for what such an order leaves free and answers
success. ``AutoExecutor._ensure_protective`` used to keep a stop only when it covered exactly
the plan, and otherwise cancelled it and placed the planned quantity again - which the trader
cuts again: one cancel, one all-clients open-order read under the account order lock and one
stop placement on EVERY management pass (1 Hz) for as long as the manual order stands, the
holding with no stop between each cancel and its confirmation.

The rule (the last commit of D38; rules 1 to 4 of D40 are not built here): a working stop of
the strategy's own that covers LESS than the plan is KEPT while the trader, asked for the whole
stop again, could not place more than the stop already covers - what the ACCOUNT holds, less
what the working SELL orders the trader's client did not place still hold (all of them
together), is no more than the coverage. Said once per (holding, those orders) at ERROR:
covered, held, what the account holds and what holds the rest. When those orders are no longer
listed, or leave more free, the next pass plans as it always did.

And not for ever (review of 2026-12-15). IB tells the trader nothing about an order its client
did not place, so the trader's snapshot goes on listing one that has been cancelled or has
filled: only the trader, asked to place, reads every client's open orders again. A kept stop is
therefore asked for again every ``AutoExecutor.STOP_KEPT_REASK_S`` - one cancel and one
placement - and the trader places the whole stop when the order has ended, or cuts it again.
(Since D37 rule 6 the trader's snapshot itself reads every client's open orders while such an
order is on record, and stops serving the row of one that has ended. The re-ask is what is
left for the rows it cannot retire: on a connection that records no all-clients answer.)

Held here against a REAL AutoExecutor over the model broker of tests/executor_model_broker.py,
with the trader's cut modelled on top of it (``trader_cuts_stops_around_orders_not_ours``);
for which rows count, against the pure reader; and - for a row that outlives its order -
against rows read from the REAL ``Trader.execution_snapshot`` on a real ib_async session (the
desk of tests/test_coordination_wire_identity.py).
"""
import asyncio
import logging
from decimal import Decimal
from types import SimpleNamespace

import pytest

import trader.strategy.auto_executor as auto_executor_module
from executor_model_broker import ALPHA, BRAVO, Reply
from test_coordination_wire_identity import AAA, REQ_POSITIONS, _decode, _require, desk  # noqa: F401  (a fixture)
from test_executor_unpriceable_stop import OWNER, executor_under, open_holding
from trader.strategy.auto_executor import AutoExecutor

CONID = ALPHA.conid
TRADER, OTHER_CLIENT = 7, 77


def trader_cuts_stops_around_orders_not_ours(harness, *, states_client_id=True):
    """What the trader does since D38, on top of the model broker: a protective stop is
    placed for the shares that working SELL orders its client did not place leave free
    (DEFERRED, nothing sent, when they leave none), and its snapshot states its client id.
    ``manual`` holds the order ids that are to be reported as typed into TWS: no API order id.

    ``broker.ended_unseen`` holds the order ids that have ENDED at the broker without the
    trader being told (IB sends it no status for an order its client did not place): the
    snapshot goes on listing them as working, and the trader leaves them out only when it is
    asked to place - that is when it reads every client's open orders again (D37 rule 3)."""
    broker = harness.broker
    assert broker.CLIENT_ID == TRADER
    manual = set()
    broker.ended_unseen = set()
    place, snapshot = broker.place_protective_order, broker.execution_snapshot

    def not_ours(row):
        return row['orderId'] in manual or row['clientId'] != TRADER

    def cut(**kwargs):
        held_elsewhere = sum(broker.remainder(row) for row in broker.working(conid=kwargs['con_id'], action='SELL')
                             if not_ours(row) and row['orderId'] not in broker.ended_unseen)
        free = broker.position(kwargs['con_id']) - held_elsewhere
        if free <= 0:
            broker.protective_calls.append(dict(kwargs))
            broker.claims[kwargs['client_intent_id']] = 'RETRYABLE'
            reply = Reply(ok=False, not_submitted=True, error=(
                f"DEFERRED: SELL {kwargs['quantity']:g} not placed: all {broker.position(kwargs['con_id']):g} "
                'held are reserved by working reductions owned elsewhere [manual order (permId 1; owner operator)]'))
            reply.client_intent_id = kwargs['client_intent_id']
            return reply
        return place(**dict(kwargs, quantity=min(float(kwargs['quantity']), free)))

    def stated(intent_id='', order_ids=None):
        answer = snapshot(intent_id, order_ids)
        answer['orders'] = [dict(row, orderId=0) if row['orderId'] in manual else row for row in answer['orders']]
        if states_client_id:
            answer['client_id'] = TRADER
        return answer

    broker.place_protective_order = cut
    broker.execution_snapshot = stated
    return manual


def order_not_ours(harness, quantity, *, manual=None, client_id=0):
    """A working SELL order the trader's client did not place: typed into TWS (no API order
    id) when ``manual`` is the set the modelled trader keeps, else another API client's."""
    order_id = harness.broker.foreign_sell_order(CONID, quantity)
    harness.broker.orders[order_id]['clientId'] = client_id
    if manual is not None:
        manual.add(order_id)
    return order_id


def stop_is_replaced(harness):
    """The holding's stop ends at the broker (a day's end, a reject) and stop repair runs."""
    stop, = harness.broker.working_stops(OWNER, CONID)
    harness.broker.broker_cancels(stop['orderId'])
    harness.manage()


def stops(harness):
    return [(row['orderId'], harness.broker.remainder(row)) for row in harness.broker.working_stops(OWNER, CONID)]


def errors(heard):
    return [line for level, line in heard.records if level == logging.ERROR]


def kept_line(covered, held, account, elsewhere, named, stop_id):
    """``named``: each order the trader did not place with what it holds, as the line lists them."""
    return (f'auto-executor: the protective stop of {OWNER} conId {CONID} covers {covered:g} of {held:g} held and '
            f'is left at that size: the account holds {account:g} and {elsewhere:g} of them are held by working '
            f'SELL order(s) that the trader did not place and MMR never cancels - {named} (cancel them where they '
            f'were placed); working stop order(s) {stop_id} left as they are, and the trader is asked for the '
            f'whole stop again every {AutoExecutor.STOP_KEPT_REASK_S:g}s')


def passes(harness, seconds):
    """One management pass a second, for ``seconds`` seconds."""
    for _second in range(seconds):
        harness.advance(1)
        harness.manage()


# ---------------------------------------------------------------------------
# At the management cadence
# ---------------------------------------------------------------------------

def test_a_stop_cut_around_a_manual_order_is_placed_once_and_never_cancelled_in_thirty_seconds():
    """140 held with a stop for 140. A SELL 40 is typed into TWS; the stop ends and is placed
    again: the trader cuts it to the 100 that are free. Thirty passes, one second apart: no
    cancel, no further placement, ONE ERROR naming covered / held and the manual order."""
    with executor_under('8') as (harness, heard):
        manual = trader_cuts_stops_around_orders_not_ours(harness)
        open_holding(harness)
        typed = order_not_ours(harness, 40, manual=manual)
        stop_is_replaced(harness)
        (stop_id, covers), = stops(harness)
        assert covers == 100.0
        placements, cancels = len(harness.broker.protective_calls), len(harness.broker.cancel_calls)

        for _second in range(30):
            harness.advance(1)
            harness.manage()

        assert stops(harness) == [(stop_id, 100.0)]
        assert len(harness.broker.protective_calls) == placements, 'the cut stop was placed again'
        assert len(harness.broker.cancel_calls) == cancels, 'the cut stop was cancelled'
        permanent = harness.broker.orders[typed]['permId']
        assert errors(heard) == [kept_line(100, 140, 140, 40, f'manual order (permId {permanent}) for 40', stop_id)]
        assert harness.holding(OWNER, CONID)['protective_order_id'] == stop_id
        assert harness.broker.violations == []


def test_a_stop_cut_around_two_manual_orders_is_placed_once_and_never_cancelled_in_thirty_seconds():
    """A two-rung take-profit ladder typed into TWS: SELL 20 and SELL 20 beside 140 held. The
    trader cuts the stop to the 100 they leave free TOGETHER. Compared with the largest order
    alone (20 against a shortfall of 40) the stop was cancelled and placed again on every
    pass: thirty cancels and thirty placements in thirty seconds (review of 2026-12-15)."""
    with executor_under('8') as (harness, heard):
        manual = trader_cuts_stops_around_orders_not_ours(harness)
        open_holding(harness)
        first, second = (order_not_ours(harness, 20, manual=manual) for _rung in range(2))
        stop_is_replaced(harness)
        (stop_id, covers), = stops(harness)
        assert covers == 100.0
        placements, cancels = len(harness.broker.protective_calls), len(harness.broker.cancel_calls)

        passes(harness, 30)

        assert stops(harness) == [(stop_id, 100.0)]
        assert len(harness.broker.protective_calls) == placements, 'the cut stop was placed again'
        assert len(harness.broker.cancel_calls) == cancels, 'the cut stop was cancelled'
        named = ', '.join(f"manual order (permId {harness.broker.orders[typed]['permId']}) for 20"
                          for typed in (first, second))
        assert errors(heard) == [kept_line(100, 140, 140, 40, named, stop_id)]
        assert harness.broker.violations == []


# ---------------------------------------------------------------------------
# A row outlives its order: the trader is asked again, on a bounded cadence
# ---------------------------------------------------------------------------

def test_a_manual_order_that_ended_but_is_still_listed_does_not_keep_the_stop_short_for_good():
    """The typed SELL 40 is cancelled in TWS. The trader is told nothing, so its snapshot goes
    on listing the order as working - on a steady connection, for good. The stop is kept at
    100 of 140 until the trader is asked again: once STOP_KEPT_REASK_S have passed, one cancel
    and one placement, and the trader - which reads every client's open orders before it cuts
    a stop - places the whole 140. Kept "while that order is listed", the holding stayed at
    100 of 140 with its one ERROR long said (review of 2026-12-15, must-fix 1 and 5)."""
    cadence = int(AutoExecutor.STOP_KEPT_REASK_S)
    with executor_under('8') as (harness, heard):
        manual = trader_cuts_stops_around_orders_not_ours(harness)
        open_holding(harness)
        typed = order_not_ours(harness, 40, manual=manual)
        stop_is_replaced(harness)
        (cut_stop, _covers), = stops(harness)
        placements, cancels = len(harness.broker.protective_calls), len(harness.broker.cancel_calls)
        harness.manage()                                # the keep begins: the clock of this stop starts

        harness.broker.ended_unseen.add(typed)          # cancelled where it was placed; nobody tells the trader
        passes(harness, 30)
        harness.advance(cadence - 32)
        harness.manage()
        assert stops(harness) == [(cut_stop, 100.0)], 'asked again before the cadence was due'
        assert len(harness.broker.cancel_calls) == cancels

        passes(harness, 3)                              # the cadence falls due

        (new_stop, covers), = stops(harness)
        assert new_stop != cut_stop and covers == 140.0, 'the holding is still short of its stop'
        assert harness.broker.cancel_calls[cancels:] == [cut_stop]
        assert len(harness.broker.protective_calls) == placements + 1
        passes(harness, 30)                             # the whole stop is the plan: nothing more
        assert stops(harness) == [(new_stop, 140.0)]
        assert len(harness.broker.protective_calls) == placements + 1
        assert len(errors(heard)) == 1
        assert harness.broker.violations == []


def test_a_manual_order_that_still_stands_costs_one_cancel_and_one_placement_per_cadence():
    """The other side of the asking: the order has NOT ended. Each cadence the stop is
    cancelled once and placed once, the trader cuts it to the same 100, and it is kept for a
    cadence again. Never on every pass; the ERROR is said once."""
    cadence = int(AutoExecutor.STOP_KEPT_REASK_S)
    with executor_under('8') as (harness, heard):
        manual = trader_cuts_stops_around_orders_not_ours(harness)
        open_holding(harness)
        order_not_ours(harness, 40, manual=manual)
        stop_is_replaced(harness)
        placements, cancels = len(harness.broker.protective_calls), len(harness.broker.cancel_calls)
        harness.manage()

        for _cycle in range(2):
            harness.advance(cadence - 10)
            harness.manage()
            passes(harness, 20)

        assert len(harness.broker.cancel_calls) - cancels == 2
        assert len(harness.broker.protective_calls) - placements == 2
        (_stop, covers), = stops(harness)
        assert covers == 100.0
        assert len(errors(heard)) == 1
        assert harness.broker.violations == []


def test_a_restarted_service_does_not_ask_again_at_once():
    """What is remembered of a kept stop is process-local. A restart starts the cadence again;
    it does not cancel the stop on its first pass (a crash loop must not become a cancel loop)."""
    with executor_under('8') as (harness, _heard):
        manual = trader_cuts_stops_around_orders_not_ours(harness)
        open_holding(harness)
        order_not_ours(harness, 40, manual=manual)
        stop_is_replaced(harness)
        harness.manage()
        harness.advance(AutoExecutor.STOP_KEPT_REASK_S - 5)
        before, cancels = stops(harness), len(harness.broker.cancel_calls)

        harness.restart()
        passes(harness, 30)

        assert stops(harness) == before and len(harness.broker.cancel_calls) == cancels


# ---------------------------------------------------------------------------
# Exits in the state the rule reports: the strategy's closes are what they were
# ---------------------------------------------------------------------------

def _a_strategys_close(harness, typed):
    harness.advance(61)
    harness.sell(OWNER, CONID)


def _an_operators_close_of_the_holding(harness, typed):
    harness.operator_close(OWNER, CONID, 'the operator')
    harness.manage()


def _a_close_after_thirty_seconds_of_management(harness, typed):
    passes(harness, 30)
    harness.sell(OWNER, CONID)


def _a_close_after_a_restart(harness, typed):
    harness.restart()
    harness.manage()
    harness.advance(61)
    harness.sell(OWNER, CONID)


def _a_close_in_the_pass_in_which_the_trader_would_be_asked_again(harness, typed):
    harness.manage()
    harness.advance(AutoExecutor.STOP_KEPT_REASK_S + 1)
    harness.sell(OWNER, CONID)


def _a_close_after_the_typed_order_ended_unseen(harness, typed):
    harness.broker.ended_unseen.add(typed)
    passes(harness, 5)
    harness.sell(OWNER, CONID)


@pytest.mark.parametrize('exit_', [
    _a_strategys_close, _an_operators_close_of_the_holding, _a_close_after_thirty_seconds_of_management,
    _a_close_after_a_restart, _a_close_in_the_pass_in_which_the_trader_would_be_asked_again,
    _a_close_after_the_typed_order_ended_unseen], ids=lambda exit_: exit_.__name__.strip('_'))
def test_a_close_of_a_holding_whose_stop_is_kept_short_is_the_close_it_always_was(exit_):
    """140 held, a SELL 40 typed into TWS, the strategy's stop kept at 100. Every close the
    executor makes cancels the stop in force - once - and asks the trader for the whole
    holding: SELL 140 at market. The rule withholds a cancel of the stop from stop REPAIR and
    is on no exit's path.

    The same six through the real executor on the base tree (80008a9d, a scratch worktree,
    where the trader places the stop in full beside a typed order): the same one cancel of
    the stop in force and the same SELL 140 MKT, cell for cell; the stop in force is 140
    there and 100 here, which is the owner's answer of 2026-12-15 ("the stop covers only the
    shares the manual order leaves free"). What the TRADER then does with that close beside
    the typed order is tests/test_exits_beside_orders_mmr_did_not_place.py."""
    with executor_under('8') as (harness, _heard):
        manual = trader_cuts_stops_around_orders_not_ours(harness)
        open_holding(harness)
        typed = order_not_ours(harness, 40, manual=manual)
        stop_is_replaced(harness)
        (kept_stop, covers), = stops(harness)
        assert covers == 100.0
        broker = harness.broker
        cancels, known = len(broker.cancel_calls), set(broker.orders)

        exit_(harness, typed)

        assert broker.cancel_calls[cancels:] == [kept_stop]
        sent = [(broker.fact(order)['kind'], order['action'], order['orderType'], order['totalQuantity'])
                for number, order in broker.orders.items() if number not in known]
        assert sent == [('close', 'SELL', 'MKT', 140.0)]
        assert harness.holding(OWNER, CONID) is None and broker.position(CONID) == 0.0
        assert stops(harness) == [] and broker.violations == []


def test_when_the_manual_order_is_no_longer_listed_the_next_pass_plans_as_it_always_did():
    with executor_under('8') as (harness, heard):
        manual = trader_cuts_stops_around_orders_not_ours(harness)
        open_holding(harness)
        typed = order_not_ours(harness, 40, manual=manual)
        stop_is_replaced(harness)
        (cut_stop, _covers), = stops(harness)
        harness.manage()
        assert stops(harness) == [(cut_stop, 100.0)]

        harness.broker.broker_cancels(typed)            # cancelled where it was placed
        harness.advance(1)
        harness.manage()

        (new_stop, covers), = stops(harness)
        assert new_stop != cut_stop and covers == 140.0, 'the stop was not re-planned for the whole holding'
        assert harness.broker.cancel_calls[-1] == cut_stop
        assert len(errors(heard)) == 1
        assert harness.broker.violations == []


def test_a_manual_order_for_the_whole_holding_defers_the_stop_and_the_refusal_is_spaced_by_the_backoff():
    """The other half of the owner's answer: "not placed when none are free ... retried".
    The trader's DEFERRED says nothing was sent; the executor files a refusal and retries on
    the protective backoff, not on every pass. Nothing is cancelled."""
    with executor_under('8') as (harness, heard):
        manual = trader_cuts_stops_around_orders_not_ours(harness)
        open_holding(harness)
        order_not_ours(harness, 140, manual=manual)
        stop, = harness.broker.working_stops(OWNER, CONID)
        harness.broker.broker_cancels(stop['orderId'])
        asked, cancels = len(harness.broker.protective_calls), len(harness.broker.cancel_calls)

        for _second in range(30):
            harness.advance(1)
            harness.manage()

        attempts = len(harness.broker.protective_calls) - asked
        assert 1 <= attempts <= 6, f'{attempts} placements asked for in thirty seconds'
        assert stops(harness) == [] and len(harness.broker.cancel_calls) == cancels
        refusals = [line for level, line in heard.records
                    if level == logging.WARNING and 'protective stop for' in line and 'refused' in line]
        assert len(refusals) == attempts and all('manual order (permId' in line for line in refusals)
        assert harness.holding(OWNER, CONID) is not None


# ---------------------------------------------------------------------------
# The table: coverage x what is listed
# ---------------------------------------------------------------------------

EQUAL, BELOW, ABOVE = 'the plan', 'below the plan', 'above the plan'
HOLDS_IT, NOT_LISTED, HOLDS_LESS = 'holds the shortfall', 'not listed', 'holds less than the shortfall'


@pytest.mark.parametrize('listed', [HOLDS_IT, NOT_LISTED, HOLDS_LESS])
@pytest.mark.parametrize('coverage', [EQUAL, BELOW, ABOVE])
def test_a_stop_is_kept_beside_an_order_not_ours_in_one_cell_only(coverage, listed):
    """140 held. The holding's working stops cover 140, 100 or 200; an order of API client 77
    for 40 or for 30 is listed, or none. Kept as it is - with the ERROR - only when the stop
    is BELOW the plan and the order holds at least the 40 it is short. In every other cell the
    pass does what it did before the rule: an exact stop stays (no word), any other is
    cancelled and the plan is placed."""
    with executor_under('8') as (harness, heard):
        open_holding(harness)
        first, = harness.broker.working_stops(OWNER, CONID)
        if coverage == BELOW:
            first['totalQuantity'] = first['remaining'] = 100.0
        elif coverage == ABOVE:
            harness.broker.stop_placed_elsewhere(OWNER, CONID, 60, 92.0)
        if listed != NOT_LISTED:
            theirs = order_not_ours(harness, 40 if listed == HOLDS_IT else 30, client_id=OTHER_CLIENT)
        # The snapshot states the trader's client id; nothing is cut here, so a re-placement is for the plan.
        snapshot = harness.broker.execution_snapshot
        harness.broker.execution_snapshot = lambda *args, **kwargs: dict(snapshot(*args, **kwargs), client_id=TRADER)
        before, cancels = stops(harness), len(harness.broker.cancel_calls)
        harness.broker.violations.clear()

        harness.manage()
        harness.manage()

        if coverage == EQUAL:
            assert stops(harness) == before and len(harness.broker.cancel_calls) == cancels and errors(heard) == []
        elif coverage == BELOW and listed == HOLDS_IT:
            assert stops(harness) == before and len(harness.broker.cancel_calls) == cancels
            assert errors(heard) == [kept_line(100, 140, 140, 40,
                                               f'order {theirs} of API client {OTHER_CLIENT} for 40', first['orderId'])]
        else:
            (_new, covers), = stops(harness)
            assert covers == 140.0 and len(harness.broker.cancel_calls) > cancels and errors(heard) == []


@pytest.mark.parametrize('manual_shares, typed, kept', [
    (360, 360, False),      # review must-fix 6: 500 held, SELL 360 for the other shares - 140 are free
    (400, 400, False),      # review must-fix 2: 540 held, SELL 400 for the manual shares - 140 are free
    (360, 399, False),      # 101 free: one more than the stop covers
    (360, 400, True),       # 100 free: what the stop covers - the trader would cut it to that again
    (360, 430, True),       # 70 free: placing again could only cover less
], ids=['500-held-360-typed', '540-held-400-typed', '500-held-399-typed', '500-held-400-typed', '500-held-430-typed'])
def test_an_order_not_ours_that_sells_other_shares_of_the_account_is_not_in_the_stops_way(manual_shares, typed, kept):
    """The account holds more than the strategy: 140 of the strategy's and shares nobody's
    strategy bought. The strategy's stop covers 100 of its 140 (placed before an add, on a
    first partial fill) and an order typed into TWS is working for the OTHER shares. Whether
    that order is in the stop's way is a question about the ACCOUNT: the stop is kept only
    when what the account holds, less what the order holds, is no more than the 100 it covers.
    Judged by the order's size against the shortfall alone, the stop was kept at 100 with an
    ERROR that said "the other 40 are held by" an order that leaves 140 free."""
    with executor_under('8') as (harness, heard):
        manual = trader_cuts_stops_around_orders_not_ours(harness)
        open_holding(harness)
        harness.broker.hold_manual(CONID, manual_shares)
        first, = harness.broker.working_stops(OWNER, CONID)
        first['totalQuantity'] = first['remaining'] = 100.0
        order = order_not_ours(harness, typed, manual=manual)
        before, cancels = stops(harness), len(harness.broker.cancel_calls)
        harness.broker.violations.clear()

        harness.manage()
        harness.manage()

        if kept:
            assert stops(harness) == before and len(harness.broker.cancel_calls) == cancels
            permanent = harness.broker.orders[order]['permId']
            assert errors(heard) == [kept_line(100, 140, 140 + manual_shares, typed,
                                               f'manual order (permId {permanent}) for {typed:g}', first['orderId'])]
        else:
            # Asked once: the trader places what is free of the plan - all 140, or the 101 that
            # SELL 399 leaves (and that stop is then the one that is kept, and said).
            free = min(140.0, 140 + manual_shares - typed)
            (new, covers), = stops(harness)
            assert new != first['orderId'] and covers == free, 'the stop was left short of what is free'
            assert harness.broker.cancel_calls[cancels:] == [first['orderId']]
            assert len(errors(heard)) == (0 if free == 140.0 else 1)
        assert harness.broker.violations == []


def test_a_position_the_snapshot_does_not_state_keeps_nothing():
    """What the account holds cannot be read: the pass does what it did before the rule."""
    snapshot = dict(client_id=TRADER, positions_complete=True, positions=[dict(conId=CONID, position=140.0)])
    for unreadable in (dict(positions_complete=False), dict(positions=None), dict(positions=[]),
                       dict(positions=[dict(conId=BRAVO.conid, position=140.0)]),
                       dict(positions=[dict(conId=CONID, position=float('nan'))]),
                       dict(positions=[dict(conId=CONID, position=0.0)]),
                       dict(positions=[dict(conId=CONID, position=None)])):
        assert AutoExecutor._account_position(dict(snapshot, **unreadable), CONID) is None, unreadable
        executor = AutoExecutor.__new__(AutoExecutor)
        assert executor._stop_kept_beside_order_not_ours(
            OWNER, CONID, dict(ownership_epoch='e'), [row(orderId=7, clientId=TRADER, orderRef=OWNER)], 100.0, 140.0,
            [row(orderId=0, clientId=0)], dict(snapshot, **unreadable)) is False, unreadable
    assert AutoExecutor._account_position(snapshot, CONID) == 140.0


def test_a_snapshot_that_does_not_state_the_traders_client_id_is_read_as_before():
    """An older trader_service: nothing shows who placed a row, so nothing is kept by this
    rule and the stop is re-planned as it always was."""
    with executor_under('8') as (harness, heard):
        open_holding(harness)
        first, = harness.broker.working_stops(OWNER, CONID)
        first['totalQuantity'] = first['remaining'] = 100.0
        order_not_ours(harness, 40, client_id=OTHER_CLIENT)
        harness.broker.violations.clear()

        harness.manage()

        (new, covers), = stops(harness)
        assert new != first['orderId'] and covers == 140.0 and errors(heard) == []


# ---------------------------------------------------------------------------
# Which rows count (the pure reader)
# ---------------------------------------------------------------------------

def row(**fields):
    base = dict(conId=CONID, action='SELL', status='Submitted', brokerStatus='Submitted', orderId=41,
                clientId=OTHER_CLIENT, permId=9041, totalQuantity=40.0, filled=0.0, orderRef='')
    base.update(fields)
    return base


@pytest.mark.parametrize('fields,counts', [
    (dict(), True),                                               # another API client's numbered order
    (dict(orderRef=OWNER), True),                                 # ... under the strategy's own name
    (dict(orderId=0, clientId=0), True),                          # typed into TWS: no API order id
    (dict(orderId=0, clientId=TRADER), True),                     # no API order id is nobody's API order (M-C2)
    (dict(orderId=-3, clientId=TRADER), True),                    # ... nor is a negative one
    (dict(clientId=TRADER), False),                               # the trader's client placed it
    (dict(clientId=None), False),                                 # who placed it is not stated
    (dict(clientId=True), False),
    (dict(orderId=None, clientId=0), False),                      # no order id that can be read
    (dict(orderId='41'), False),
    (dict(action='BUY'), False),                                  # the other side
    (dict(conId=BRAVO.conid), False),                             # another instrument
    (dict(status='Cancelled', brokerStatus='Cancelled'), False),  # not working
    (dict(status='Unknown', brokerStatus='PreSubmitted'), True),  # working by the broker's own word
    (dict(totalQuantity=60.0, filled=20.0), True),                # what it still holds: 40
    (dict(totalQuantity=60.0, filled=60.0), False),               # it holds nothing any more
    (dict(totalQuantity='many'), False),
    (dict(totalQuantity=float('nan')), False),
])
def test_which_rows_are_a_working_order_the_traders_client_did_not_place(fields, counts):
    found = AutoExecutor._orders_not_ours([row(**fields)], CONID, TRADER)
    assert (len(found) == 1) is counts and len(found) <= 1, found


@pytest.mark.parametrize('trader_client_id', [None, True, '7', 7.0])
def test_without_the_traders_client_id_no_row_counts(trader_client_id):
    assert AutoExecutor._orders_not_ours([row()], CONID, trader_client_id) == []


def test_every_such_order_is_listed_with_what_it_holds_and_a_manual_order_by_its_permanent_id():
    rows = [row(orderId=41, totalQuantity=45.0), row(orderId=0, clientId=0, permId=7001, totalQuantity=80.0),
            row(orderId=0, clientId=0, permId=7002, totalQuantity=30.0, filled=10.0),
            row(orderId=42, clientId=TRADER, totalQuantity=500.0)]
    assert AutoExecutor._orders_not_ours(rows, CONID, TRADER) == [
        dict(holds=45.0, named=f'order 41 of API client {OTHER_CLIENT}', identity=(OTHER_CLIENT, 41)),
        dict(holds=80.0, named='manual order (permId 7001)', identity=('permId', 7001)),
        dict(holds=20.0, named='manual order (permId 7002)', identity=('permId', 7002))]


# ---------------------------------------------------------------------------
# On the real Trader's snapshot: the row of an order that has ended
# ---------------------------------------------------------------------------

STRATEGY = 'orb_aaa'


def _the_gateway_reports_the_position(d, quantity):
    """The desk's gateway answers a position request with no position at all (its Trader reads
    positions through a stand-in). ``execution_snapshot`` asks IB itself, so here it is told."""
    forward = d.ib.client.conn.sendMsg

    def answering(frame):
        message_id, _payload = _decode(frame)
        if message_id == REQ_POSITIONS:
            d.ib.wrapper.position(d.gateway.account, AAA, Decimal(quantity), 10.0)
        return forward(frame)

    d.ib.client.conn.sendMsg = answering


@pytest.mark.asyncio
@pytest.mark.parametrize('state', ['a-later-all-clients-read-no-longer-lists-it', 'no-all-clients-read-since',
                                   'the-connection-records-no-all-clients-answer'])
async def test_on_the_real_traders_snapshot_a_typed_order_that_ended_stops_keeping_the_stop_short(
        desk, monkeypatch, state):  # noqa: F811
    """The state of the review (2026-12-15), on the real ``Trader`` over the real ib_async
    session: 140 held, a SELL 40 typed into TWS (client 0, no order id). The strategy's stop
    goes out as STP 100. The typed order is cancelled at the broker - this client is told
    nothing.

    Since D37 rule 6 ``Trader.execution_snapshot()`` reads every client's open orders while
    such an order is on record and no longer serves the row of one that has ended - whether
    a later all-clients read of somebody else's showed it or the snapshot's own does. Read
    from THOSE rows the executor does not keep the stop at 100 of 140: that is the pass that
    cancels the stop and asks the trader for 140, and the trader places 140 in full.

    On a connection that records no all-clients answer (a request was given up on it) nothing
    can show that the order ended: the snapshot goes on serving its row, as it did before the
    rule. There the executor keeps the stop at 100 of 140 - and not for good: once
    ``STOP_KEPT_REASK_S`` have passed it answers "not kept" and asks the trader again, which
    on that connection cuts the stop to 100 again."""
    clock = SimpleNamespace(now=1000.0)
    monkeypatch.setattr(auto_executor_module, 'time', SimpleNamespace(monotonic=lambda: clock.now))
    d = desk(aaa=140)
    _the_gateway_reports_the_position(d, 140)
    typed = d.gateway.other_order(AAA, 'SELL', 40, client_id=0, order_id=0)
    await d.connect_time_read()
    placed = await d.exit(AAA, 140, STRATEGY, kind='STP')
    _require(placed.is_success() and d.gateway.placed_quantities() == [(AAA.conId, 'SELL', Decimal(100))],
             f'premise: the trader cuts the stop to the 100 the typed order leaves free ({placed.error})')

    row_outlives_its_order = state == 'the-connection-records-no-all-clients-answer'
    if row_outlives_its_order:
        from test_exits_beside_orders_that_ended_elsewhere import _an_open_order_read_is_given_up
        await _an_open_order_read_is_given_up(d)
    d.gateway.ends_elsewhere(typed)                     # cancelled in TWS; we are told nothing
    if state == 'a-later-all-clients-read-no-longer-lists-it':
        await d.connect_time_read()
        _require(d.trader.ended_elsewhere(next(t for t in d.ib.trades() if t.order.permId == typed.permId)),
                 'premise: the trader itself knows the order has ended')

    snapshot = await d.trader.execution_snapshot()
    rows = snapshot['orders']
    _require(snapshot['complete'] is True and snapshot['positions_complete'] is True, f'premise: {snapshot}')
    assert [(r['clientId'], r['orderId'], r['status']) for r in rows if r.get('permId') == typed.permId] \
        == ([(0, 0, 'Submitted')] if row_outlives_its_order else []), 'which rows the snapshot serves'
    own = AutoExecutor._protective_rows(rows, STRATEGY, AAA.conId)
    _require([r['totalQuantity'] for r in own] == [100.0], f'premise: the stop for 100 is working ({own})')
    executor, holding = AutoExecutor.__new__(AutoExecutor), dict(ownership_epoch='epoch-1')

    def kept():
        return executor._stop_kept_beside_order_not_ours(STRATEGY, AAA.conId, holding, own, 100.0, 140.0, rows,
                                                         snapshot)

    if row_outlives_its_order:
        assert kept() is True, 'premise of the rule: a stop the trader cut is not re-placed on every pass'
        clock.now += AutoExecutor.STOP_KEPT_REASK_S - 1
        assert kept() is True
        clock.now += 1
    assert kept() is False, 'the stop is kept at 100 of 140 for as long as the row is served'

    # ... and what that pass then does: cancel the stop, ask the trader for the plan.
    stop = next(trade for trade in d.ib.trades() if trade.order.orderId == own[0]['orderId'])
    d.ib.cancelOrder(stop.order)
    await asyncio_settle()
    _require(stop.orderStatus.status == 'Cancelled', 'premise: the stop of 100 is cancelled, as the executor does')
    before = len(d.gateway.placed)
    again = await d.exit(AAA, 140, STRATEGY, intent='the-stop-again', kind='STP')
    assert again.is_success(), again.error
    assert d.gateway.placed_quantities(before) == [(AAA.conId, 'SELL', Decimal(100 if row_outlives_its_order else 140))]


async def asyncio_settle():
    """Let the gateway's answers to what was just written land."""
    for _turn in range(3):
        await asyncio.sleep(0)
