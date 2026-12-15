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
the strategy's own that covers LESS than the plan is KEPT while the trader's snapshot lists a
working SELL order on the instrument that the trader's client did not place and that holds at
least the shortfall. Said once per (holding, order) at ERROR: covered, held, the order that
holds the rest. When that order is no longer listed, the next pass plans as it always did.

Held here against a REAL AutoExecutor over the model broker of tests/executor_model_broker.py,
with the trader's cut modelled on top of it (``trader_cuts_stops_around_orders_not_ours``), and
- for which rows count - against the pure reader.
"""
import logging

import pytest

from executor_model_broker import ALPHA, BRAVO, Reply
from test_executor_unpriceable_stop import OWNER, executor_under, open_holding
from trader.strategy.auto_executor import AutoExecutor

CONID = ALPHA.conid
TRADER, OTHER_CLIENT = 7, 77


def trader_cuts_stops_around_orders_not_ours(harness, *, states_client_id=True):
    """What the trader does since D38, on top of the model broker: a protective stop is
    placed for the shares that working SELL orders its client did not place leave free
    (DEFERRED, nothing sent, when they leave none), and its snapshot states its client id.
    ``manual`` holds the order ids that are to be reported as typed into TWS: no API order id."""
    broker = harness.broker
    assert broker.CLIENT_ID == TRADER
    manual = set()
    place, snapshot = broker.place_protective_order, broker.execution_snapshot

    def not_ours(row):
        return row['orderId'] in manual or row['clientId'] != TRADER

    def cut(**kwargs):
        held_elsewhere = sum(broker.remainder(row) for row in broker.working(conid=kwargs['con_id'], action='SELL')
                             if not_ours(row))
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


def kept_line(covered, held, shortfall, named, holds, stop_id):
    return (f'auto-executor: the protective stop of {OWNER} conId {CONID} covers {covered:g} of {held:g} held and '
            f'is left at that size: the other {shortfall:g} are held by {named}, a working SELL order for '
            f'{holds:g} that the trader did not place and MMR never cancels (cancel it where it was placed); '
            f'working stop order(s) {stop_id} left as they are while that order is listed')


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
        assert errors(heard) == [kept_line(100, 140, 40, f'manual order (permId {permanent})', 40, stop_id)]
        assert harness.holding(OWNER, CONID)['protective_order_id'] == stop_id
        assert harness.broker.violations == []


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
            assert errors(heard) == [kept_line(100, 140, 40, f'order {theirs} of API client {OTHER_CLIENT}', 40,
                                               first['orderId'])]
        else:
            (_new, covers), = stops(harness)
            assert covers == 140.0 and len(harness.broker.cancel_calls) > cancels and errors(heard) == []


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
    (dict(totalQuantity=39.0), False),                            # holds less than the shortfall
    (dict(totalQuantity=60.0, filled=20.0), True),                # what it still holds: 40
    (dict(totalQuantity=60.0, filled=21.0), False),
    (dict(totalQuantity='many'), False),
    (dict(totalQuantity=float('nan')), False),
])
def test_which_rows_are_a_working_order_the_traders_client_did_not_place(fields, counts):
    found = AutoExecutor._order_not_ours_holding([row(**fields)], CONID, TRADER, 40.0)
    assert (found is not None) is counts, found


@pytest.mark.parametrize('trader_client_id', [None, True, '7', 7.0])
def test_without_the_traders_client_id_no_row_counts(trader_client_id):
    assert AutoExecutor._order_not_ours_holding([row()], CONID, trader_client_id, 40.0) is None


def test_the_largest_such_order_is_named_and_a_manual_order_by_its_permanent_id():
    rows = [row(orderId=41, totalQuantity=45.0), row(orderId=0, clientId=0, permId=7001, totalQuantity=80.0),
            row(orderId=42, clientId=TRADER, totalQuantity=500.0)]
    found = AutoExecutor._order_not_ours_holding(rows, CONID, TRADER, 40.0)
    assert found == dict(holds=80.0, named='manual order (permId 7001)', identity=('permId', 7001))
    numbered = AutoExecutor._order_not_ours_holding(rows[:1], CONID, TRADER, 40.0)
    assert numbered == dict(holds=45.0, named=f'order 41 of API client {OTHER_CLIENT}', identity=(OTHER_CLIENT, 41))
