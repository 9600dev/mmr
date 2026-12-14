"""Every exit still goes out while its intent is on the in-memory journal.

``test_no_opening_under_the_in_memory_journal.py`` pins what the Trader now
refuses once an intent has fallen back to the in-memory journal: an order that
opens exposure. This file pins the other half, so that a later edit cannot
widen that refusal: in the very same states, an order that REDUCES the broker's
position goes to the broker exactly as it did before - same side, same size,
same type, same prices, same time in force, same reference - and nothing else
is cancelled on its account.

The table below is the durable part of a differential check. Each scenario
was driven through the tree before the refusal existed and through the tree
with it, the two were compared field by field (every non-default field of
every order handed to the broker, every cancel, both journals), and the
expectations here are what both trees produced: this file passes on either.
The scenarios cover every way an exit is minted (the entry of a close on
either order path, a standalone protective order, a resize trim, the
executor's emergency close, the protective children of a bracket), both sides
of a position, three kinds of instrument, every way an intent gets onto the
in-memory journal (the journal cannot be reached, the claim cannot be written,
the reservation cannot be written, an id claimed in memory is asked again) and
an exit that has to make room for itself beside a working stop.

One exit is compared on its own after the table: the reduction of a
position-crossing order whose reservation cannot be written, where the two
trees differ in what follows it and not in the reduction.

The last test is the executor's side: a close of its own that meets the
opening refusal is filed as refused, and asked again under a new intent id.
"""
import sqlite3
from decimal import Decimal

import pandas as pd
import pytest

from in_memory_journal_world import (
    ACCOUNT,
    NO_CLAIM,
    NO_RESERVATION,
    UNREACHABLE,
    desk,
    forex,
    option,
    outcome_of,
)
from test_intent_support import CONID, OWNER, FakeResult, SnapshotSDK, TS, build_executor, make_work
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor

LONG, SHORT, SHORT_OPTIONS, LONG_EUROS = {100: 100}, {100: -60}, {300: -3}, {400: 25000}
_EXIT, _OPENING = 1, 0


# -- what an order at the broker looks like ----------------------------------

def _order(order_id, side, size, kind, reference, conid, **fields):
    return dict(orderId=order_id, action=side, totalQuantity=float(size), orderType=kind, orderRef=reference,
                account=ACCOUNT, conId=conid, **fields)


def market(order_id, side, size, reference, conid=100):
    return _order(order_id, side, size, 'MKT', reference, conid, tif='DAY', outsideRth=True)


def stop(order_id, side, size, trigger, reference, conid=100, **fields):
    return _order(order_id, side, size, 'STP', reference, conid, auxPrice=trigger, tif='GTC', outsideRth=True,
                  **fields)


def limit(order_id, side, size, price, reference, tif, conid=100, **fields):
    return _order(order_id, side, size, 'LMT', reference, conid, lmtPrice=price, tif=tif, outsideRth=True, **fields)


def _plain(order):
    return {name: float(value) if isinstance(value, Decimal) else value for name, value in order.items()}


SCENARIOS = []


def exits(held, *, orders, in_memory, durable=(), cancels=(), proposal_gate=False):
    """Register a scenario: what the broker must have received when it has
    played, and what each journal must hold."""
    def register(play):
        SCENARIOS.append(pytest.param(play, held, list(orders), list(in_memory), list(durable), list(cancels),
                                      proposal_gate, id=play.__name__))
        return play
    return register


# ===========================================================================
# A close, on either order path
# ===========================================================================

@exits(LONG, orders=[market(1, 'SELL', 100, 'orb_wds|mmr:close-1')], in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def a_whole_close_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION):
        assert (await d.expressive('SELL', 100, 'close-1')).is_success()


@exits(LONG, orders=[market(1, 'SELL', 100, 'orb_wds|mmr:close-1')], in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def a_whole_direct_close_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION, sqlite3.OperationalError('database is locked')):
        assert (await d.simple('SELL', 100, 'close-1')).is_success()


@exits(LONG, orders=[market(1, 'SELL', 40, 'orb_wds|mmr:close-1')], in_memory=[(1, 'SELL', 40.0, _EXIT)])
async def a_partial_close_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION, TimeoutError('journal write timed out')):
        assert (await d.expressive('SELL', 40, 'close-1')).is_success()


@exits(LONG, orders=[market(1, 'SELL', 40, 'orb_wds|mmr:close-1')], in_memory=[(1, 'SELL', 40.0, _EXIT)])
async def a_partial_direct_close_whose_claim_cannot_be_written(d):
    with d.storage(NO_CLAIM, sqlite3.OperationalError('database is locked')):
        assert (await d.simple('SELL', 40, 'close-1')).is_success()


@exits(LONG, orders=[market(1, 'SELL', 100, 'orb_wds|mmr:close-1')], in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def a_whole_close_while_the_journal_cannot_be_reached(d):
    with d.storage(UNREACHABLE):
        assert (await d.expressive('SELL', 100, 'close-1')).is_success()


@exits(LONG, orders=[limit(1, 'SELL', 40, 11.0, 'orb_wds|mmr:close-1', 'DAY')],
       in_memory=[(1, 'SELL', 40.0, _EXIT)])
async def a_direct_limit_close_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION):
        assert (await d.simple('SELL', 40, 'close-1', limit=11.0)).is_success()


@exits(LONG, orders=[limit(1, 'SELL', 100, 11.0, 'orb_wds|mmr:close-1', 'DAY')],
       in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def a_closing_entry_that_carries_a_bracket_goes_out_alone(d):
    """The legs of a closing entry would open a new position; they are dropped."""
    spec = dict(order_type='LIMIT', limit_price=11.0, exit_type='BRACKET', take_profit_price=9.0,
                stop_loss_price=12.0)
    with d.storage(NO_RESERVATION):
        assert (await d.expressive('SELL', 100, 'close-1', spec=spec)).is_success()


@exits(LONG, proposal_gate=True, orders=[market(1, 'SELL', 100, 'orb_wds|mmr:close-1')],
       in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def a_close_through_the_rpc_with_the_proposal_gate_on(d):
    """The deployed configuration. A close needs no proposal."""
    with d.storage(NO_RESERVATION):
        assert (await d.rpc_expressive('SELL', 100, 'close-1')).is_success()


@exits(LONG, proposal_gate=True, orders=[market(1, 'SELL', 100, 'global|mmr:close-1')],
       in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def a_direct_close_through_the_rpc_with_the_proposal_gate_on(d):
    with d.storage(NO_CLAIM):
        assert (await d.simple('SELL', 100, 'close-1', owner='global')).is_success()


# ===========================================================================
# A short, an option, a currency pair
# ===========================================================================

@exits(SHORT, orders=[market(1, 'BUY', 60, 'orb_wds|mmr:cover-1')], in_memory=[(1, 'BUY', 60.0, _EXIT)])
async def a_cover_of_a_short_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION):
        assert (await d.expressive('BUY', 60, 'cover-1')).is_success()


@exits(SHORT, orders=[market(1, 'BUY', 25, 'orb_wds|mmr:cover-1')], in_memory=[(1, 'BUY', 25.0, _EXIT)])
async def a_partial_direct_cover_while_the_journal_cannot_be_reached(d):
    with d.storage(UNREACHABLE, sqlite3.OperationalError('database is locked')):
        assert (await d.simple('BUY', 25, 'cover-1')).is_success()


@exits(SHORT_OPTIONS, orders=[market(1, 'BUY', 2, 'orb_wds|mmr:cover-1', conid=300)],
       in_memory=[(1, 'BUY', 2.0, _EXIT)])
async def a_cover_of_short_options_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION):
        assert (await d.expressive('BUY', 2, 'cover-1', contract=option())).is_success()


@exits(SHORT_OPTIONS, orders=[market(1, 'BUY', 3, 'orb_wds|mmr:cover-1', conid=300)],
       in_memory=[(1, 'BUY', 3.0, _EXIT)])
async def a_direct_cover_of_short_options_while_the_journal_cannot_be_reached(d):
    with d.storage(UNREACHABLE):
        assert (await d.simple('BUY', 3, 'cover-1', contract=option())).is_success()


@exits(LONG_EUROS, orders=[market(1, 'SELL', 20000, 'orb_wds|mmr:close-1', conid=400)],
       in_memory=[(1, 'SELL', 20000.0, _EXIT)])
async def a_partial_close_of_a_currency_position_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION):
        assert (await d.expressive('SELL', 20000, 'close-1', contract=forex())).is_success()


@exits(LONG_EUROS, orders=[market(1, 'SELL', 25000, 'orb_wds|mmr:close-1', conid=400)],
       in_memory=[(1, 'SELL', 25000.0, _EXIT)])
async def a_direct_close_of_a_currency_position_whose_claim_cannot_be_written(d):
    with d.storage(NO_CLAIM):
        assert (await d.simple('SELL', 25000, 'close-1', contract=forex())).is_success()


# ===========================================================================
# Protective orders
# ===========================================================================

@exits(LONG, orders=[stop(1, 'SELL', 100, 8.0, 'orb_wds|mmr:protect-1')], in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def a_protective_stop_while_the_journal_cannot_be_reached(d):
    with d.storage(UNREACHABLE):
        assert (await d.standalone('SELL', 100, 'STP', 'protect-1', aux_price=8.0)).is_success()


@exits(LONG, orders=[stop(1, 'SELL', 100, 8.0, 'orb_wds|mmr:protect-1')], in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def a_protective_stop_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION):
        assert (await d.standalone('SELL', 100, 'STP', 'protect-1', aux_price=8.0)).is_success()


@exits(SHORT, orders=[stop(1, 'BUY', 60, 12.0, 'orb_wds|mmr:protect-1')], in_memory=[(1, 'BUY', 60.0, _EXIT)])
async def a_protective_stop_over_a_short_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION):
        assert (await d.standalone('BUY', 60, 'STP', 'protect-1', aux_price=12.0)).is_success()


@exits(LONG, orders=[_order(1, 'SELL', 60, 'TRAIL', 'orb_wds|mmr:protect-1', 100, trailingPercent=5.0, tif='GTC',
                            outsideRth=True)],
       in_memory=[(1, 'SELL', 60.0, _EXIT)])
async def a_trailing_stop_whose_claim_cannot_be_written(d):
    with d.storage(NO_CLAIM):
        assert (await d.standalone('SELL', 60, 'TRAIL', 'protect-1', trailing_percent=5.0)).is_success()


@exits(LONG, orders=[limit(1, 'SELL', 100, 12.5, 'orb_wds|mmr:take-1', 'GTC')],
       in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def a_take_profit_limit_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION):
        assert (await d.standalone('SELL', 100, 'LMT', 'take-1', limit_price=12.5)).is_success()


@exits({}, orders=[limit(1, 'BUY', 5, 10.0, 'orb_wds|mmr:bracket-1', 'DAY', transmit=False),
                   limit(2, 'SELL', 5, 12.0, 'orb_wds|mmr:bracket-1', 'GTC', parentId=1, transmit=False),
                   stop(3, 'SELL', 5, 9.0, 'orb_wds|mmr:bracket-1', parentId=1)],
       in_memory=[(2, 'SELL', 5.0, _EXIT), (3, 'SELL', 5.0, _EXIT)], durable=[(1, 'BUY', 5.0, _OPENING)])
async def the_children_of_a_bracket_whose_entry_was_reserved_durably(d):
    """An opening entry, reserved durably like any open. Its take-profit and
    its stop are exits by construction: when THEIR reservations cannot be
    written they are kept in memory and still go out - an entry that fills
    must not be left without them."""
    spec = dict(order_type='LIMIT', limit_price=10.0, exit_type='BRACKET', take_profit_price=12.0,
                stop_loss_price=9.0)
    entry_only = iter([False])                      # the first reservation is written, the rest are not
    written = d.server.server_order_journal().reserve_order

    def after_the_entry(*identity, **scope):
        if next(entry_only, True):
            raise OSError('database or disk is full')
        return written(*identity, **scope)

    d.server.server_order_journal().reserve_order = after_the_entry
    try:
        assert (await d.expressive('BUY', 5, 'bracket-1', spec=spec)).is_success()
    finally:
        del d.server.server_order_journal().reserve_order


# ===========================================================================
# An exit that makes room for itself
# ===========================================================================

@exits(LONG, orders=[stop(1, 'SELL', 100, 8.0, 'orb_wds|mmr:protect-1'), market(2, 'SELL', 100, 'orb_wds|mmr:close-1')],
       cancels=[1], in_memory=[(2, 'SELL', 100.0, _EXIT)], durable=[(1, 'SELL', 100.0, _EXIT)])
async def a_close_beside_its_own_working_stop(d):
    """The strategy's stop holds every share. Its close cancels that stop -
    its own, and only that - and goes out."""
    assert (await d.standalone('SELL', 100, 'STP', 'protect-1', aux_price=8.0)).is_success()
    with d.storage(NO_RESERVATION):
        assert (await d.expressive('SELL', 100, 'close-1')).is_success()


@exits(LONG, orders=[stop(1, 'SELL', 100, 8.0, 'global|mmr:protect-1'), market(2, 'SELL', 100, 'global|mmr:close-1')],
       cancels=[1], in_memory=[(2, 'SELL', 100.0, _EXIT)], durable=[(1, 'SELL', 100.0, _EXIT)])
async def a_direct_close_beside_the_operators_working_stop(d):
    assert (await d.standalone('SELL', 100, 'STP', 'protect-1', aux_price=8.0, owner='global')).is_success()
    with d.storage(NO_CLAIM):
        assert (await d.simple('SELL', 100, 'close-1', owner='global')).is_success()


@exits(LONG, orders=[market(1, 'SELL', 70, 'orb_wds|mmr:close-1')], in_memory=[(1, 'SELL', 70.0, _EXIT)])
async def a_close_sized_around_another_owners_stop(d):
    """Another owner's stop holds 30 of the 100: it is left working and the
    close takes the 70 it does not hold."""
    d.foreign_working_stop(30)
    with d.storage(NO_RESERVATION):
        assert (await d.expressive('SELL', 100, 'close-1')).is_success()


@exits(LONG, orders=[market(1, 'SELL', 70, 'orb_wds|mmr:close-1'), market(2, 'SELL', 30, 'orb_other|mmr:close-2')],
       in_memory=[(1, 'SELL', 70.0, _EXIT), (2, 'SELL', 30.0, _EXIT)])
async def exits_during_one_outage_sized_around_each_other(d):
    with d.storage(UNREACHABLE):
        assert (await d.expressive('SELL', 70, 'close-1')).is_success()
        assert (await d.expressive('SELL', 100, 'close-2', owner='orb_other')).is_success()
        third = await d.expressive('SELL', 100, 'close-3', owner='orb_third')
    assert not third.is_success() and third.not_submitted is True       # nothing is left to close


@exits(LONG, orders=[market(1, 'SELL', 60, 'orb_wds|mmr:close-1'), stop(2, 'SELL', 40, 8.0, 'orb_wds|mmr:protect-1')],
       in_memory=[(1, 'SELL', 60.0, _EXIT), (2, 'SELL', 40.0, _EXIT)])
async def a_close_of_part_and_a_stop_over_the_rest_in_one_outage(d):
    with d.storage(UNREACHABLE):
        assert (await d.expressive('SELL', 60, 'close-1')).is_success()
        assert (await d.standalone('SELL', 40, 'STP', 'protect-1', aux_price=8.0)).is_success()


# ===========================================================================
# The reduction of a position-crossing order
# ===========================================================================

@exits(LONG, orders=[market(1, 'SELL', 100, 'orb_wds|mmr:flip-1')], in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def the_reduction_of_a_flip_whose_claim_cannot_be_written(d):
    with d.storage(NO_CLAIM, sqlite3.OperationalError('database is locked')):
        result = await d.expressive('SELL', 150, 'flip-1')
    assert outcome_of(result)['reduction'] == dict(status='SUBMITTED', quantity=100.0, order_ids=[1])


@exits(SHORT, orders=[market(1, 'BUY', 60, 'orb_wds|mmr:flip-1')], in_memory=[(1, 'BUY', 60.0, _EXIT)])
async def the_reduction_of_a_direct_flip_whose_claim_cannot_be_written(d):
    with d.storage(NO_CLAIM, sqlite3.OperationalError('database is locked')):
        result = await d.simple('BUY', 85, 'flip-1')
    assert outcome_of(result)['reduction'] == dict(status='SUBMITTED', quantity=60.0, order_ids=[1])


@exits(LONG, proposal_gate=True, orders=[market(1, 'SELL', 100, 'global|mmr:flip-1')],
       in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def the_reduction_of_a_direct_flip_with_the_proposal_gate_on(d):
    with d.storage(NO_RESERVATION):
        result = await d.simple('SELL', 150, 'flip-1', owner='global')
    assert outcome_of(result)['reduction'] == dict(status='SUBMITTED', quantity=100.0, order_ids=[1])


# ===========================================================================
# A trim, and the executor's emergency close
# ===========================================================================

@exits(LONG, orders=[_order(1, 'SELL', 40, 'MKT', '|mmr:resize-1', 100, tif='DAY')],
       in_memory=[(1, 'SELL', 40.0, _EXIT)])
async def a_resize_trim_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION):
        assert (await d.resize(60, 'resize-1')).is_success()


@exits(LONG, orders=[market(1, 'SELL', 100, 'orb_wds|mmr:emergency-1')], in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def the_executors_emergency_close_while_the_journal_cannot_be_reached(d):
    with d.storage(UNREACHABLE):
        assert (await d.emergency_close(100, 100, 'orb_wds', 'emergency-1')).is_success()
        again = await d.emergency_close(100, 100, 'orb_wds', 'emergency-1')       # the executor asks again
    assert not again.is_success()


@exits(LONG, orders=[market(1, 'SELL', 40, 'orb_wds|mmr:emergency-1')], in_memory=[(1, 'SELL', 40.0, _EXIT)])
async def the_executors_emergency_close_whose_reservation_cannot_be_written(d):
    with d.storage(NO_RESERVATION):
        assert (await d.emergency_close(100, 40, 'orb_wds', 'emergency-1')).is_success()


# ===========================================================================
# An id claimed in memory, asked again
# ===========================================================================

@exits(LONG, orders=[market(1, 'SELL', 100, 'orb_wds|mmr:the-close')], in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def a_close_claimed_in_memory_and_asked_again_once_the_shares_are_free(d):
    """Deferred behind another owner's stop during an outage; the stop is
    cancelled, the position is still there, and the same request goes out -
    under the claim in memory, storage being healthy or not."""
    stop_order = d.foreign_working_stop(100)
    with d.storage(UNREACHABLE):
        first = await d.expressive('SELL', 100, 'the-close')
    assert not first.is_success() and 'DEFERRED:' in first.error
    stop_order.orderStatus.status = 'Cancelled'
    assert (await d.expressive('SELL', 100, 'the-close')).is_success()


@exits(LONG, orders=[market(1, 'SELL', 100, 'orb_wds|mmr:the-close')], in_memory=[(1, 'SELL', 100.0, _EXIT)])
async def a_direct_close_claimed_in_memory_and_asked_again_once_the_shares_are_free(d):
    stop_order = d.foreign_working_stop(100)
    with d.storage(NO_CLAIM):
        first = await d.simple('SELL', 100, 'the-close')
    assert not first.is_success() and 'DEFERRED:' in first.error
    stop_order.orderStatus.status = 'Cancelled'
    assert (await d.simple('SELL', 100, 'the-close')).is_success()


@exits(LONG, orders=[market(1, 'SELL', 30, 'orb_wds|mmr:close-1'), market(2, 'SELL', 30, 'orb_other|mmr:close-2'),
                     stop(3, 'SELL', 20, 8.0, 'orb_third|mmr:protect-1')],
       in_memory=[(1, 'SELL', 30.0, _EXIT), (3, 'SELL', 20.0, _EXIT)], durable=[(2, 'SELL', 30.0, _EXIT)])
async def exits_before_between_and_after_two_separate_failures(d):
    """The journal in force belongs to one intent: the exit between the two
    failures is claimed and reserved durably again."""
    with d.storage(NO_RESERVATION):
        assert (await d.expressive('SELL', 30, 'close-1')).is_success()
    assert (await d.expressive('SELL', 30, 'close-2', owner='orb_other')).is_success()
    with d.storage(NO_CLAIM):
        assert (await d.standalone('SELL', 20, 'STP', 'protect-1', aux_price=8.0, owner='orb_third')).is_success()


@pytest.mark.asyncio
@pytest.mark.parametrize('play,held,orders,in_memory,durable,cancels,proposal_gate', SCENARIOS)
async def test_an_exit_reaches_the_broker_exactly_as_it_did_while_its_intent_is_on_the_in_memory_journal(
        play, held, orders, in_memory, durable, cancels, proposal_gate):
    with desk(held, proposal_gate=proposal_gate) as d:
        await d.books_are_read()

        await play(d)

        assert [_plain(order) for order in d.orders] == orders
        assert d.cancels == cancels
        assert d.in_memory() == in_memory, 'what this file is about: reservations kept in memory'
        assert d.durable() == durable


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'rpc_expressive', 'simple'])
@pytest.mark.parametrize('instrument,held,action,quantity', [
    pytest.param(100, 100, 'SELL', 150, id='long-100-sell-150'),
    pytest.param(100, -60, 'BUY', 85, id='short-60-buy-85'),
    pytest.param(300, -3, 'BUY', 5, id='short-3-options-buy-5')])
async def test_the_reduction_of_a_flip_whose_reservation_cannot_be_written_goes_out_exactly_as_it_did(
        instrument, held, action, quantity, path):
    """The one scenario that is not in the table, because here the two trees
    differ in what FOLLOWS the exit: before the refusal existed the opening
    half was sent behind it (the defect). The reduction itself - the first
    order - is the same order in both, and nothing is cancelled for it."""
    contract = {100: None, 300: option()}[instrument]
    with desk({instrument: held}) as d:
        await d.books_are_read()
        with d.storage(NO_RESERVATION):
            result = await d.ask(path, action, quantity, 'flip-1', contract=contract)

        assert _plain(d.orders[0]) == market(1, action, abs(held), 'orb_wds|mmr:flip-1', conid=instrument)
        assert d.in_memory()[0] == (1, action, float(abs(held)), _EXIT) and d.cancels == []
        assert outcome_of(result)['reduction'] == dict(status='SUBMITTED', quantity=float(abs(held)), order_ids=[1])


def test_the_table_is_about_the_in_memory_journal_and_about_exits():
    """Every scenario keeps a reservation in memory, nothing kept there is
    anything but an exit, and between them they send every kind of order an
    exit can be."""
    assert len(SCENARIOS) == 35
    every_order = []
    for scenario in SCENARIOS:
        _, _, orders, in_memory, _, _, _ = scenario.values
        assert in_memory and all(is_exit == _EXIT for _, _, _, is_exit in in_memory), scenario.id
        every_order += orders
    assert {order['orderType'] for order in every_order} == {'MKT', 'LMT', 'STP', 'TRAIL'}
    assert {order['action'] for order in every_order} == {'BUY', 'SELL'}
    assert {order['conId'] for order in every_order} == {100, 300, 400}


# ===========================================================================
# The executor: a close refused this way is asked again under a new id
# ===========================================================================
# An order the chokepoint calls opening is refused once its intent is on the
# in-memory journal, and the same intent id answers with that refusal from
# then on. An executor close can meet it: claimed in memory during an outage,
# deferred, and asked again at a moment when the trader reads the position as
# gone. The trader says that nothing was sent; what matters then is that the
# executor does not keep the dead id.

REFUSED = ("place_order()\nstartup_time: 2026-12-08 15:00:00\nlast_connect_time: 0001-01-01 00:00:00\n"
           "storage_connected: False\nib_connected: True\ninner_exception:\n    <class 'RuntimeError'>: "
           "order journal degraded: the in-memory emergency journal is in force for this intent; "
           "an opening order requires a durable reservation and was not sent")


def _signal(executor, monkeypatch, *, minutes, **kwargs):
    bar = TS + pd.Timedelta(minutes=minutes)
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (bar.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())
    executor._process_signal(make_work(bar_ts=bar, **kwargs))


def test_the_executor_asks_again_under_a_new_intent_when_its_close_is_refused_this_way(tmp_path, monkeypatch):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    executor.cooldown_seconds = 0
    _signal(executor, monkeypatch, minutes=0, quantity=140)
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
    approve, refusing = sdk.approve, [True]

    def the_trader_refuses_once(pid, **kwargs):
        if refusing[0] and sdk.propose_calls[-1]['action'] == 'SELL':
            refusing[0] = False
            sdk.approve_calls.append(pid)
            reply = FakeResult(ok=False, error=REFUSED)
            reply.not_submitted = True
            return reply
        return approve(pid)

    monkeypatch.setattr(sdk, 'approve', the_trader_refuses_once)

    _signal(executor, monkeypatch, minutes=1, action=Action.SELL)

    refused, = executor.intents.all(strategy=OWNER, kind='CLOSE')
    assert refused['status'] == 'REJECTED', 'not UNKNOWN (no retry, no stop) and not a deferral of the same id'
    assert sdk.broker[CONID] == 140 and executor.state.open_position(OWNER, CONID)['quantity'] == 140

    executor.manage_positions()                 # the next pass, a second later

    closes = executor.intents.all(strategy=OWNER, kind='CLOSE')
    assert len(closes) == 2 and len({close['intent_id'] for close in closes}) == 2, 'a new request, a new id'
    assert sdk.broker[CONID] == 0 and executor.state.open_position(OWNER, CONID) is None, 'and the exit went out'
