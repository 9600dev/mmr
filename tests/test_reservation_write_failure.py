"""The durable reservation write fails AFTER the intent was claimed.

Every order is reserved in the durable journal before it can reach the broker
(``Trader.reserve_broker_order``). When that one write fails the server has to
decide, with the claim already made, between two harms:

  * an OPENING order sent with nothing durable behind it: a restart forgets
    the order ever existed, and its shares, its budget and its id with it;
  * an EXIT refused because a disk is full.

It refuses the open and lets the exit out, remembered in memory for as long as
the process lives (``EmergencyOrderJournal``). A reservation the journal
refuses BY RULE (a contradictory identity) is not an outage and sends nothing
for either. Until this file, no test executed that branch: every outage test
failed earlier, at the claim, where the journal in force is already the
in-memory one.

Part 1 drives the real ``Trader``, chokepoint, coordinator and journals on the
review harness; only the IB transport is a fake. The position is long 100 or
short 60 so both exit sides are exercised, the quote has bid != ask != last,
and one test holds a second instrument.

Part 2 pins the rule refusals themselves, on both journals, because the
decision above turns on telling them from an outage by exception type: a
malformed scope, a reservation with no claim, a rewrite of a recorded scope.
None of those lines was executed by any test either.
"""
import datetime as dt
import itertools
import math
import sqlite3
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from ib_async import Position, Stock

from review.test_review_order_contract import _coordinated_trader, _stock
from trader.data.server_order_journal import EmergencyOrderJournal, ServerOrderJournal, _reservation_metadata
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits

MARKET = {'order_type': 'MARKET'}
CLIENT_ID = 7           # the review harness's trading_runtime_ib_client_id

# What storage does when it fails. None of them is a ValueError: that type is
# how the journal says "this reservation contradicts one I hold".
STORAGE_FAILURES = [
    pytest.param(lambda: OSError('database or disk is full'), id='disk-full'),
    pytest.param(lambda: sqlite3.OperationalError('database is locked'), id='locked'),
    pytest.param(lambda: TimeoutError('journal write timed out'), id='timeout'),
]
# (position held, the side that exits it)
SIDES = [pytest.param(100, 'SELL', id='long'), pytest.param(-60, 'BUY', id='short')]


@pytest.fixture
def servers(tmp_path):
    made = []

    def make(held):
        server = _coordinated_trader(tmp_path, held=held)
        server.risk_gate = RiskGate(RiskLimits(), server.event_store)
        # Read only when a refusal is formatted (trader_exception).
        server.startup_time = dt.datetime(2026, 12, 8, 15, 0)
        # The fixture's in-memory event store compares naive with aware
        # timestamps once the lifecycle tracker has written to it. The gates
        # here only need WHICH submissions exist.
        events = server.event_store
        events.query_since = lambda since, event_type=None: [
            event for event in events.events if event_type is None or event.event_type == event_type]
        quote = SimpleNamespace(contract=_stock(), last=10.0, close=9.9, ask=10.02, bid=9.98)
        server.client.ib.tickers = lambda: [quote]
        server.client.get_snapshot.return_value = quote
        made.append(server)
        return server

    yield make
    for server in made:
        server.order_tracker.close(timeout=1)
        journal = getattr(server, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


def _reservations_cannot_be_written(server, failure):
    """The claim has succeeded; from here the journal's reservation write fails."""
    journal = server.server_order_journal()
    journal.reserve_order = MagicMock(side_effect=failure)
    return journal


def _send(server, path, action, quantity, intent, owner='orb_wds'):
    if path == 'expressive':        # approve, the auto-executor, the emergency close
        return server.place_expressive_order(_stock(), action, quantity, MARKET,
                                             algo_name=owner, client_intent_id=intent)
    if path == 'simple':            # mmr buy / sell / close
        return TraderServiceApi(server).place_order_simple(
            _stock(), action, equity_amount=None, quantity=quantity, limit_price=None,
            market_order=True, algo_name=owner, client_intent_id=intent)
    trigger = 8.0 if action == 'SELL' else 12.0     # mmr protect / the disaster stop
    return server.place_standalone_order(_stock(), action, quantity, 'STP', aux_price=trigger,
                                         order_ref=owner, client_intent_id=intent)


def _sent(server):
    return [(trade.order.action, float(trade.order.totalQuantity)) for trade in server.placed]


def _durable(server):
    return server.server_order_journal().list_reservations(None, include_settled=True)


async def _on_the_books(server):
    """Every unsettled reservation the server knows of, durable or in memory."""
    return [(row['intent_id'], row['client_id'], row['order_id'], row['conid'], row['action'],
             row['quantity'], row['is_exit']) for row in await server.list_order_reservations()]


# ---------------------------------------------------------------------------
# An open is refused
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('failure', STORAGE_FAILURES)
@pytest.mark.parametrize('path', ['expressive', 'simple'])
async def test_an_open_is_not_sent_when_its_reservation_cannot_be_written(servers, path, failure):
    server = servers(held=0)
    journal = _reservations_cannot_be_written(server, failure())

    result = await _send(server, path, 'BUY', 3, 'open-1')

    assert not result.is_success()
    assert server.placed == [], 'an opening order went out with no durable reservation'
    server.client.subscribe_place_order.assert_not_awaited()
    assert _durable(server) == [] and await _on_the_books(server) == [], 'nothing may be left reserved'
    claim = journal.get('open-1')
    assert claim['status'] == 'REJECTED' and claim['orders'] == []
    # ...and asking again changes nothing, with storage healthy or not.
    again = await _send(server, path, 'BUY', 3, 'open-1')
    assert not again.is_success() and server.placed == []


@pytest.mark.asyncio
async def test_a_refused_open_says_that_nothing_was_sent(servers):
    """The caller files such a refusal as REJECTED, not UNKNOWN: an UNKNOWN
    keeps the key reserved against the next open."""
    server = servers(held=0)
    _reservations_cannot_be_written(server, OSError('database or disk is full'))

    result = await _send(server, 'expressive', 'BUY', 3, 'open-1')

    assert not result.is_success() and result.not_submitted is True
    assert result.client_intent_id == 'open-1'


# ---------------------------------------------------------------------------
# An exit goes out, remembered in memory
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('failure', STORAGE_FAILURES)
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
@pytest.mark.parametrize('held,action', SIDES)
async def test_an_exit_still_goes_out_and_is_remembered_in_memory(servers, path, held, action, failure):
    server = servers(held=held)
    _reservations_cannot_be_written(server, failure())

    result = await _send(server, path, action, 40, 'exit-1')

    assert result.is_success(), result.error
    assert _sent(server) == [(action, 40.0)], 'the exit must go out exactly once, at the size asked'
    order = server.placed[0].order
    assert await _on_the_books(server) == [('exit-1', CLIENT_ID, order.orderId, _stock().conId, action, 40.0, True)]
    assert _durable(server) == [], 'the durable journal refused the write; the record lives in memory'
    # The broker's own order carries the identity, so a restart can find it.
    assert order.orderRef == 'orb_wds|mmr:exit-1'


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
@pytest.mark.parametrize('held,action', SIDES)
async def test_asking_again_for_that_exit_sends_nothing(servers, path, held, action):
    server = servers(held=held)
    _reservations_cannot_be_written(server, OSError('database or disk is full'))
    assert (await _send(server, path, action, 40, 'exit-1')).is_success()

    again = await _send(server, path, action, 40, 'exit-1')

    assert not again.is_success()
    assert not getattr(again, 'not_submitted', False), 'an order under this intent IS at the broker'
    assert _sent(server) == [(action, 40.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('held,action', SIDES)
async def test_the_durable_claim_still_stops_a_replay_after_a_restart(servers, held, action):
    """The in-memory record dies with the process. The claim made before the
    failed write does not, and it is what refuses the same intent afterwards."""
    first = servers(held=held)
    _reservations_cannot_be_written(first, OSError('database or disk is full'))
    assert (await _send(first, 'expressive', action, 40, 'exit-1')).is_success()
    first.order_tracker.close(timeout=1)
    first._server_order_journal.journal.close()

    restarted = servers(held=held)              # same journal file, healthy storage, no memory
    again = await _send(restarted, 'expressive', action, 40, 'exit-1')

    assert not again.is_success() and restarted.placed == []
    assert not getattr(again, 'not_submitted', False)


@pytest.mark.asyncio
@pytest.mark.parametrize('held,action', SIDES)
async def test_the_in_memory_reservation_holds_the_shares_of_a_send_with_no_receipt(servers, held, action):
    """The reservation, not the receipt, is what keeps the shares: the send
    below never reports back, so no working order is visible, and a second
    close must still be sized around it."""
    server = servers(held=held)
    _reservations_cannot_be_written(server, OSError('database or disk is full'))
    acknowledged = server.client.subscribe_place_order.side_effect

    async def no_receipt(contract, order):
        raise ConnectionError('the send did not report back')

    server.client.subscribe_place_order.side_effect = no_receipt
    quantity = abs(held) - 30
    first = await _send(server, 'expressive', action, quantity, 'exit-without-receipt')
    server.client.subscribe_place_order.side_effect = acknowledged

    assert not first.is_success() and server.placed == []
    assert not getattr(first, 'not_submitted', False), 'the order may be at the broker'
    assert await server.unobserved_reduction_quantity(_stock(), action) == quantity
    assert _durable(server) == []

    second = await _send(server, 'expressive', action, abs(held), 'second-close', owner='orb_other')

    assert second.is_success(), second.error
    assert _sent(server) == [(action, 30.0)], 'the second close may only take what the first did not reserve'
    # Still nothing for the first intent, however often it is asked for.
    again = await _send(server, 'expressive', action, quantity, 'exit-without-receipt')
    assert not again.is_success() and _sent(server) == [(action, 30.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('held,action', SIDES)
async def test_exits_during_one_whole_journal_outage_are_sized_around_each_other(servers, held, action):
    """Nothing of the journal can be reached: capacity is answered from the
    process's own census plus what it remembers in memory, and the same send
    is in both. It must count once."""
    server = servers(held=held)
    assert await server.unobserved_reduction_quantity(_stock(), action) == 0      # the census is complete
    server.server_order_journal = MagicMock(side_effect=OSError('sidecar unavailable'))
    acknowledged = server.client.subscribe_place_order.side_effect

    async def no_receipt(contract, order):
        raise ConnectionError('the send did not report back')

    server.client.subscribe_place_order.side_effect = no_receipt
    quantity = abs(held) - 30
    first = await _send(server, 'expressive', action, quantity, 'exit-without-receipt')
    server.client.subscribe_place_order.side_effect = acknowledged
    assert not first.is_success() and not getattr(first, 'not_submitted', False)

    assert await server.unobserved_reduction_quantity(_stock(), action) == quantity
    second = await _send(server, 'expressive', action, abs(held), 'second-close', owner='orb_other')
    third = await _send(server, 'expressive', action, abs(held), 'third-close', owner='orb_third')

    assert second.is_success(), second.error
    assert _sent(server) == [(action, 30.0)], 'the second close takes what is left; the third finds nothing'
    assert not third.is_success() and third.not_submitted is True


@pytest.mark.asyncio
async def test_an_in_memory_reservation_reserves_only_its_own_instrument_and_side(servers):
    server = servers(held=100)
    other = Stock('OTHER', 'SMART', 'USD', conId=200)
    server.get_positions = lambda: [Position(server.ib_account, _stock(), server.inventory, 10),
                                    Position(server.ib_account, other, -50, 20)]
    _reservations_cannot_be_written(server, OSError('database or disk is full'))

    async def no_receipt(contract, order):
        raise ConnectionError('the send did not report back')

    server.client.subscribe_place_order.side_effect = no_receipt
    await _send(server, 'expressive', 'SELL', 100, 'exit-without-receipt')

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 100
    assert await server.unobserved_reduction_quantity(_stock(), 'BUY') == 0
    assert await server.unobserved_reduction_quantity(other, 'SELL') == 0
    assert await server.unobserved_reduction_quantity(other, 'BUY') == 0


# ---------------------------------------------------------------------------
# A contradiction is not an outage
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
@pytest.mark.parametrize('held,action', SIDES)
async def test_a_reservation_the_journal_refuses_by_rule_sends_nothing_even_for_an_exit(servers, path, held, action):
    """A ValueError from the journal means the reservation contradicts what it
    holds. Falling back to memory there would send an order the journal has
    just said it cannot account for."""
    server = servers(held=held)
    journal = _reservations_cannot_be_written(server, ValueError('physical reservation metadata is immutable'))

    result = await _send(server, path, action, 40, 'exit-1')

    assert not result.is_success() and server.placed == []
    server.client.subscribe_place_order.assert_not_awaited()
    assert await _on_the_books(server) == [] and _durable(server) == []
    assert journal.get('exit-1')['orders'] == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple'])
async def test_an_open_the_journal_refuses_by_rule_is_not_sent(servers, path):
    server = servers(held=0)
    _reservations_cannot_be_written(server, ValueError('physical reservation metadata is immutable'))

    result = await _send(server, path, 'BUY', 3, 'open-1')

    assert not result.is_success() and server.placed == []
    assert await _on_the_books(server) == []


@pytest.mark.asyncio
async def test_an_order_for_an_instrument_without_an_exact_id_is_refused_by_the_journal_itself(servers):
    """Nothing is mocked here: the journal's own scope check refuses an order
    whose contract carries no conId, after every gate has passed it."""
    server = servers(held=0)
    nameless = Stock('AUDIT', 'SMART', 'USD')          # conId 0
    quote = SimpleNamespace(contract=nameless, last=10.0, close=9.9, ask=10.02, bid=9.98)
    server.client.ib.tickers = lambda: [quote]
    server.client.get_snapshot.return_value = quote

    result = await server.place_expressive_order(nameless, 'BUY', 3, MARKET, algo_name='orb_wds',
                                                 client_intent_id='no-instrument')

    assert not result.is_success() and server.placed == []
    assert 'reservation requires exact conId' in result.error
    assert server.server_order_journal().get('no-instrument')['status'] == 'REJECTED'
    assert _durable(server) == []


# ---------------------------------------------------------------------------
# A position-crossing order
# ---------------------------------------------------------------------------

FLIPS = [pytest.param(100, 'SELL', 150, id='long-100-sell-150'), pytest.param(-60, 'BUY', 85, id='short-60-buy-85')]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple'])
@pytest.mark.parametrize('held,action,quantity', FLIPS)
async def test_with_healthy_storage_both_halves_of_a_flip_are_reserved_durably(servers, path, held, action, quantity):
    server = servers(held=held)

    result = await _send(server, path, action, quantity, 'flip-1')

    assert result.is_success(), result.error
    assert _sent(server) == [(action, float(abs(held))), (action, float(quantity - abs(held)))]
    reduction, opening = sorted(_durable(server), key=lambda row: row['order_id'])
    assert (reduction['quantity'], reduction['is_exit']) == (abs(held), 1)
    assert (opening['quantity'], opening['is_exit']) == (quantity - abs(held), 0)
    assert getattr(server, '_emergency_order_journal', None) is None


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple'])
@pytest.mark.parametrize('held,action,quantity', FLIPS)
async def test_the_reduction_of_a_flip_still_goes_out_when_its_reservation_cannot_be_written(
        servers, path, held, action, quantity):
    server = servers(held=held)
    _reservations_cannot_be_written(server, OSError('database or disk is full'))

    await _send(server, path, action, quantity, 'flip-1')

    assert _sent(server)[0] == (action, float(abs(held))), 'the close of the position must not wait on storage'
    reduction = (await _on_the_books(server))[0]
    assert reduction[4:] == (action, float(abs(held)), True)


@pytest.mark.xfail(strict=True, reason=(
    'BUG-12: when the durable reservation write fails on the reduction half of a position-crossing order, '
    'the journal in force stays the in-memory one and the opening half is reserved there and sent'))
@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple'])
@pytest.mark.parametrize('held,action,quantity', FLIPS)
async def test_no_opening_share_is_sent_when_the_reservation_of_a_flip_cannot_be_written(
        servers, path, held, action, quantity):
    """A plain open under the same failure is refused (above); the opening
    half of a flip is an open like any other."""
    server = servers(held=held)
    _reservations_cannot_be_written(server, OSError('database or disk is full'))

    await _send(server, path, action, quantity, 'flip-1')

    assert _sent(server) == [(action, float(abs(held)))], (
        f'{sum(quantity for _, quantity in _sent(server)):g} sent against a position of {held:g}: '
        'the part beyond the position opens exposure that no durable record knows about')


# ---------------------------------------------------------------------------
# The sibling: the CLAIM cannot be written
# ---------------------------------------------------------------------------
# One step earlier the same decision is made at the claim, and there it is
# complete: an exit is claimed in memory, an open is refused, and a flip's
# opening half is told it may not open. These pin that branch with a failure
# of the claim write ALONE (a lock timeout), which is the case its
# ``allow_open = False`` exists for: every later read succeeds, the gates
# recover, and nothing else stands between the opening half and the wire.

def _claims_cannot_be_written(server, failure):
    journal = server.server_order_journal()
    journal.claim = MagicMock(side_effect=failure)
    return journal


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
@pytest.mark.parametrize('held,action', SIDES)
async def test_an_exit_whose_claim_cannot_be_written_goes_out_once_under_a_claim_in_memory(servers, path, held, action):
    server = servers(held=held)
    _claims_cannot_be_written(server, sqlite3.OperationalError('database is locked'))

    result = await _send(server, path, action, 40, 'exit-1')
    again = await _send(server, path, action, 40, 'exit-1')

    assert result.is_success(), result.error
    assert not again.is_success() and not getattr(again, 'not_submitted', False)
    assert _sent(server) == [(action, 40.0)]
    order = server.placed[0].order
    assert await _on_the_books(server) == [('exit-1', CLIENT_ID, order.orderId, _stock().conId, action, 40.0, True)]
    assert _durable(server) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple'])
async def test_an_open_whose_claim_cannot_be_written_is_not_sent(servers, path):
    server = servers(held=0)
    _claims_cannot_be_written(server, sqlite3.OperationalError('database is locked'))

    result = await _send(server, path, 'BUY', 3, 'open-1')

    assert not result.is_success() and server.placed == []
    assert await _on_the_books(server) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple'])
@pytest.mark.parametrize('held,action,quantity', FLIPS)
async def test_a_flip_whose_claim_cannot_be_written_closes_the_position_and_opens_nothing(
        servers, path, held, action, quantity):
    server = servers(held=held)
    _claims_cannot_be_written(server, sqlite3.OperationalError('database is locked'))

    result = await _send(server, path, action, quantity, 'flip-1')

    assert _sent(server) == [(action, float(abs(held)))], 'only the reduction may go out without a durable claim'
    # The caller is told, in the structured outcome both paths carry, that
    # the reduction was submitted and the opening half was not.
    outcome = result.obj if isinstance(result.obj, dict) else result.execution_outcome
    assert outcome['reduction']['status'] == 'SUBMITTED' and outcome['reduction']['quantity'] == abs(held)
    assert outcome['opening']['status'] == 'REJECTED' and outcome['opening']['quantity'] == quantity - abs(held)
    assert [row[4:] for row in await _on_the_books(server)] == [(action, float(abs(held)), True)]


# ===========================================================================
# Part 2: what a journal refuses by rule
# ===========================================================================

EXACT = dict(conid=100, action='SELL', quantity=40.0, is_exit=True, broker_reference='the-reference')


@pytest.fixture(params=['durable', 'in-memory'])
def journal(request, tmp_path):
    if request.param == 'in-memory':
        yield EmergencyOrderJournal()
        return
    durable = ServerOrderJournal(str(tmp_path / 'orders.duckdb'))
    yield durable
    durable.journal.close()


def _scope(row):
    return {name: row[name] for name in EXACT}


def _legs(journal, intent='the-intent'):
    return [(leg['clientId'], leg['orderId']) for leg in journal.get(intent)['orders']]


# One field wrong at a time, against an otherwise exact scope.
MALFORMED = [
    ('conid', 0), ('conid', -100), ('conid', True), ('conid', 100.0), ('conid', '100'), ('conid', None),
    ('action', 'SHORT'), ('action', 'sell'), ('action', ''), ('action', None), ('action', 1),
    ('quantity', 0), ('quantity', 0.0), ('quantity', -40.0), ('quantity', float('nan')), ('quantity', float('inf')),
    ('quantity', float('-inf')), ('quantity', sys.float_info.max), ('quantity', True), ('quantity', '40'),
    ('quantity', None),
    ('is_exit', 1), ('is_exit', 0), ('is_exit', None), ('is_exit', 'yes'),
    ('broker_reference', 7), ('broker_reference', ('the-reference',)),
]


@pytest.mark.parametrize('field,value', MALFORMED, ids=[f'{field}={value!r}' for field, value in MALFORMED])
def test_a_scope_with_one_field_wrong_is_refused_and_records_nothing(journal, field, value):
    """A reservation's instrument, side and size are what a later exit is
    sized around. A scope that cannot bound a send must not get on the books."""
    journal.claim('the-intent', 'payload', 'DU_FAKE')

    with pytest.raises(ValueError):
        journal.reserve_order('the-intent', 17, 7, **dict(EXACT, **{field: value}))

    assert journal.list_reservations(None, include_settled=True) == []
    assert _legs(journal) == [] and journal.get('the-intent')['status'] == 'CLAIMED'


@pytest.mark.parametrize('quantity', [40, 40.0, 1, 2.5, 1e-9, 1e300])
@pytest.mark.parametrize('action,is_exit', [('BUY', True), ('BUY', False), ('SELL', True), ('SELL', False)])
def test_an_exact_scope_is_recorded_as_given(journal, action, is_exit, quantity):
    journal.claim('the-intent', 'payload', 'DU_FAKE')

    journal.reserve_order('the-intent', 17, 7, conid=265598, action=action, quantity=quantity, is_exit=is_exit,
                          broker_reference='the-reference')

    row, = journal.reservations('DU_FAKE')
    assert _scope(row) == dict(conid=265598, action=action, quantity=float(quantity), is_exit=int(is_exit),
                               broker_reference='the-reference')
    assert type(row['quantity']) is float and row['settled'] == 0
    assert (row['intent_id'], row['client_id'], row['order_id'], row['account']) == ('the-intent', 7, 17, 'DU_FAKE')
    assert _legs(journal) == [(7, 17)] and journal.get('the-intent')['status'] == 'SUBMITTING'


@pytest.mark.parametrize('reference', [None, ''])
def test_a_reservation_given_no_reference_carries_its_intent_id(journal, reference):
    """The reference is what the broker's own order will carry; without one
    given, that is the intent id."""
    journal.claim('the-intent', 'payload', 'DU_FAKE')
    journal.reserve_order('the-intent', 17, 7, **dict(EXACT, broker_reference=reference))
    row, = journal.reservations('DU_FAKE')
    assert row['broker_reference'] == 'the-intent'


@pytest.mark.parametrize('reference', [None, 'the-reference'])
def test_the_unscoped_form_records_an_identity_and_nothing_else(journal, reference):
    """How a claim migrated from before scopes existed is kept: the physical
    identity, and no instrument, side or size that nobody ever wrote down."""
    journal.claim('the-intent', 'payload', 'DU_FAKE')

    journal.reserve_order('the-intent', 17, 7, broker_reference=reference)

    row, = journal.reservations('DU_FAKE')
    assert _scope(row) == dict(conid=None, action=None, quantity=None, is_exit=None, broker_reference=None)
    assert _legs(journal) == [(7, 17)]


def test_a_reservation_needs_a_claim(journal):
    with pytest.raises((ValueError, LookupError)) as refusal:
        journal.reserve_order('never-claimed', 17, 7, **EXACT)

    if isinstance(journal, ServerOrderJournal):
        # The durable journal's refusal must read as a rule, not as an outage:
        # anything but ValueError makes the caller fall back to memory.
        assert isinstance(refusal.value, ValueError)
    assert journal.list_reservations(None, include_settled=True) == []
    assert journal.get('never-claimed') is None


REWRITES = [('conid', 200), ('action', 'BUY'), ('quantity', 20), ('quantity', 40.000001), ('is_exit', False),
            ('broker_reference', 'another-reference')]


@pytest.mark.parametrize('field,value', REWRITES, ids=[f'{field}={value!r}' for field, value in REWRITES])
def test_a_recorded_scope_is_never_rewritten(journal, field, value):
    journal.claim('the-intent', 'payload', 'DU_FAKE')
    journal.reserve_order('the-intent', 17, 7, **EXACT)

    with pytest.raises(ValueError):
        journal.reserve_order('the-intent', 17, 7, **dict(EXACT, **{field: value}))

    row, = journal.reservations('DU_FAKE')
    assert _scope(row) == dict(EXACT, is_exit=1)
    assert _legs(journal) == [(7, 17)]


def test_an_unscoped_reservation_cannot_be_given_a_scope_afterwards(journal):
    """Nobody may decide later what a migrated claim was for."""
    journal.claim('the-intent', 'payload', 'DU_FAKE')
    journal.reserve_order('the-intent', 17, 7)

    with pytest.raises(ValueError):
        journal.reserve_order('the-intent', 17, 7, **EXACT)

    row, = journal.reservations('DU_FAKE')
    assert row['conid'] is row['action'] is row['quantity'] is row['is_exit'] is None


@pytest.mark.parametrize('again', [EXACT, dict(EXACT, quantity=40), {}], ids=['same-scope', 'same-as-int', 'unscoped'])
def test_reserving_the_same_order_again_changes_nothing_on_the_books(journal, again):
    journal.claim('the-intent', 'payload', 'DU_FAKE')
    journal.reserve_order('the-intent', 17, 7, **EXACT)
    journal.finish('the-intent', 'UNKNOWN', 'no receipt')
    before, = journal.reservations('DU_FAKE')

    journal.reserve_order('the-intent', 17, 7, **again)

    after, = journal.reservations('DU_FAKE')
    assert {name: after[name] for name in before if name != 'intent_status'} == {
        name: before[name] for name in before if name != 'intent_status'}
    assert _legs(journal) == [(7, 17)]


def test_two_orders_of_one_intent_are_two_reservations(journal):
    journal.claim('the-intent', 'payload', 'DU_FAKE')
    journal.reserve_order('the-intent', 17, 7, **EXACT)
    journal.reserve_order('the-intent', 18, 7, **dict(EXACT, action='BUY', quantity=15, is_exit=False))
    journal.reserve_order('the-intent', 17, 8, **dict(EXACT, quantity=5))           # same id, another client

    rows = sorted(journal.reservations('DU_FAKE'), key=lambda row: (row['order_id'], row['client_id']))
    assert [(row['client_id'], row['order_id'], row['action'], row['quantity'], row['leg_count']) for row in rows] == [
        (7, 17, 'SELL', 40.0, 3), (8, 17, 'SELL', 5.0, 3), (7, 18, 'BUY', 15.0, 3)]
    assert _legs(journal) == [(7, 17), (7, 18), (8, 17)]


def test_a_discarded_order_leaves_the_intent_and_the_books(journal):
    """An id released before any call that could send it (an open whose
    submission audit could not be written) reserves nothing afterwards."""
    journal.claim('the-intent', 'payload', 'DU_FAKE')
    journal.reserve_order('the-intent', 17, 7, **EXACT)
    journal.reserve_order('the-intent', 18, 7, **dict(EXACT, quantity=15))

    journal.discard_order('the-intent', 17, 7)

    row, = journal.reservations('DU_FAKE')
    assert (row['order_id'], row['quantity'], row['leg_count']) == (18, 15.0, 1)
    assert _legs(journal) == [(7, 18)]
    journal.discard_order('the-intent', 17, 7)              # again, and one that was never there
    journal.discard_order('the-intent', 99, 7)
    assert _legs(journal) == [(7, 18)] and len(journal.reservations('DU_FAKE')) == 1


def test_reservations_are_listed_for_their_own_account_only(journal):
    journal.claim('ours', 'payload', 'DU_FAKE')
    journal.claim('theirs', 'payload', 'DU_OTHER')
    journal.reserve_order('ours', 17, 7, **EXACT)
    journal.reserve_order('theirs', 18, 7, **dict(EXACT, quantity=15))

    assert [row['intent_id'] for row in journal.reservations('DU_FAKE')] == ['ours']
    assert [row['intent_id'] for row in journal.reservations('DU_OTHER')] == ['theirs']
    assert journal.reservations('DU_NOBODY') == []
    assert sorted(row['intent_id'] for row in journal.list_reservations(None)) == ['ours', 'theirs']


# -- the scope rule itself, over every combination of field values -----------

_CONIDS = [None, 0, 1, -1, 100, 265598, 2 ** 31 - 1, True, False, 100.0, '100']
_ACTIONS = [None, 'BUY', 'SELL', 'buy', 'SHORT', '', 'BUY ', 1]
_QUANTITIES = [None, 0, 1, -1, 40, 0.0, -0.0, 2.5, -2.5, 1e-300, 1e300, float('nan'), float('inf'), float('-inf'),
               sys.float_info.max, True, False, '40']
_EXITS = [None, True, False, 0, 1, 'yes']
_REFERENCES = ['the-reference', 'x', '', None, 7]


def _documented_scope(conid, action, quantity, is_exit, reference):
    """The rule as the journal's docstrings state it, written independently:
    None for the all-None form, the recorded scope for an exact one, ValueError
    for anything else."""
    if conid is None and action is None and quantity is None and is_exit is None:
        return None
    exact = (type(conid) is int and conid > 0
             and type(action) is str and action in ('BUY', 'SELL')
             and type(is_exit) is bool
             and type(quantity) in (int, float) and math.isfinite(quantity) and 0 < quantity < sys.float_info.max
             and type(reference) is str and reference != '')
    if not exact:
        return ValueError
    return dict(conid=conid, action=action, quantity=float(quantity), is_exit=int(is_exit),
                broker_reference=reference)


def test_the_scope_rule_agrees_with_its_documentation_on_every_combination_of_field_values():
    """Exhaustive over the grid: 11 x 8 x 18 x 6 x 5 = 47,520 scopes, of which
    exactly the exact ones are recorded and exactly the all-None ones are
    unscoped."""
    recorded = unscoped = refused = 0
    for scope in itertools.product(_CONIDS, _ACTIONS, _QUANTITIES, _EXITS, _REFERENCES):
        expected = _documented_scope(*scope)
        try:
            actual = _reservation_metadata(*scope)
        except ValueError:
            actual = ValueError
        assert actual == expected, f'{scope!r}: {actual!r}, documented {expected!r}'
        if isinstance(actual, dict):
            assert type(actual['quantity']) is float and type(actual['is_exit']) is int
            recorded += 1
        elif actual is None:
            unscoped += 1
        else:
            refused += 1
    assert (recorded, unscoped) == (4 * 2 * 5 * 2 * 2, len(_REFERENCES))
    assert recorded + unscoped + refused == 47_520

