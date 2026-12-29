"""The pulse and `status` count the reservations that HOLD exit capacity.

Owner's answer D of 2026-12-16 ("Count only blocking rows"). The trader's
pulse (``pulse ... unsettled_reservations=N``) and ``status()`` used to carry
the number of unsettled ROWS in the reservation ledger. The row of an order
that has ended is settled only when the next reduction on the account is
evaluated, so after an ordinary filled close the number read 1 with nothing
working and nothing held, while `mmr reservations` listed that very row with
``blocking`` false and the note "retired on next evaluation:
terminal-known-fill".

Now the number is the number of rows the listing calls BLOCKING, by the
listing's own judgement (``Trader._judged_reservations``, which both call):

  * a row the classifier will retire, a settled row and a row matched to a
    working order that reserves nothing are NOT counted;
  * a row that reserves executable capacity, a row whose instrument cannot be
    proven and a row whose working orders cannot be read ARE counted - the
    number never under-reports what may be holding an exit; so is a row the
    last evaluation kept reserved because the record of its release could not
    be written (tests/test_phantom_settlement_audit.py holds the count there);
  * it is None, as before, when this process has no complete read of the
    account's rows, and when the judgement itself cannot be made.

The count works on what the trader holds (the cached rows, the order tracker's
view, the session's trades): it does not read the journal, settles nothing and
leaves the order path's list of submitted trades as it found it.

The stack is real (tests/staged_broker.py): RPC handlers, Trader, chokepoint,
reduction coordination, the durable journal, the lifecycle tracker.
"""
import asyncio
import logging
import math
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from ib_async import Contract, Order, OrderStatus, Trade

from review.test_review_order_contract import _stock
from staged_broker import ACCOUNT, CLIENT_ID, audit, other, staged_stack
from test_phantom_settlement_audit import _close as _close_of_the_forty
from test_phantom_settlement_audit import (  # noqa: F401  (clock and server are fixtures)
    _raising, _send_that_never_arrived, clock, server)
from trader.data.server_order_journal import EmergencyOrderJournal
from trader.trading import trading_runtime
from trader.trading.trading_runtime import Trader

RETIRED = 'retired on next evaluation: terminal-known-fill'


@pytest.fixture
def stack(tmp_path):
    made = staged_stack(tmp_path, held=100, other_held=50)
    trader = made.trader
    trader._ib_upstream_connected = True       # status() reads these; the review harness does not set them
    trader._ib_upstream_error = ''
    trader.data = None
    yield made
    made.close()


def _count_at_base(trader):
    """``Trader._unsettled_reservation_count`` as it stood at 3b1d1b36: the rows."""
    cached = getattr(trader, '_server_reservation_cache', None)
    if cached is None or cached[0] != getattr(trader, 'ib_account', None):
        return None
    return len(cached[1])


async def _close(stack, quantity=100, contract=None):
    reply = await stack.api.place_order_simple(
        contract or audit(), 'SELL', equity_amount=None, quantity=quantity, limit_price=None, market_order=True)
    assert reply.is_success(), reply.error
    return stack.broker.sent[-1].order_id


async def _stop(stack, quantity=100, contract=None):
    reply = await stack.api.place_standalone_order(contract or audit(), 'SELL', quantity, 'STP', aux_price=7.5)
    assert reply.is_success(), reply.error
    return reply.obj.order.orderId


async def _listed(stack, order_id):
    """The listing's row of ``order_id``, once the tracker has taken in what the broker last said."""
    for _ in range(200):
        row, = [r for r in await stack.api.list_order_reservations() if r['order_id'] == order_id]
        observed = row['observation'] or {}
        if observed.get('status') == stack.broker.status(order_id):
            return row
        await asyncio.sleep(0.01)
    raise AssertionError(f'the tracker never reported order {order_id} as {stack.broker.status(order_id)}: {row}')


def _pulse(trader, caplog):
    caplog.clear()
    with caplog.at_level(logging.INFO):
        trader._log_pulse()
    line, = [record.getMessage() for record in caplog.records if record.getMessage().startswith('pulse ')]
    return line


# ---------------------------------------------------------------------------- what is counted

@pytest.mark.asyncio
async def test_after_a_filled_close_nothing_is_counted_and_the_row_is_listed_not_blocking(stack, caplog):
    trader = stack.trader
    order_id = await _close(stack)
    stack.broker.fill(order_id)
    assert stack.broker.held(audit()) == 0 and stack.broker.working() == []

    row = await _listed(stack, order_id)

    # The row is still there, unsettled - nothing has evaluated a reduction since - and holds nothing.
    assert (row['settled'], row['blocking'], row['note']) == (False, False, RETIRED)
    assert _count_at_base(trader) == 1
    assert trader._unsettled_reservation_count() == 0
    assert trader.status()['unsettled_reservations'] == 0
    assert ' unsettled_reservations=0 ' in _pulse(trader, caplog)


@pytest.mark.asyncio
async def test_a_send_the_broker_never_acknowledged_is_counted(stack, caplog):
    trader = stack.trader
    stack.broker.lose_receipt(lambda sent: sent.order_type == 'STP')
    reply = await stack.api.place_standalone_order(audit(), 'SELL', 40, 'STP', aux_price=7.5,
                                                   client_intent_id='never-acknowledged')
    assert not reply.is_success() and stack.broker.working() == []

    row, = await stack.api.list_order_reservations()

    assert (row['intent_id'], row['observation'], row['blocking'], row['reserved_quantity']) == (
        'never-acknowledged', None, True, 40)
    assert trader._unsettled_reservation_count() == 1
    assert trader.status()['unsettled_reservations'] == 1
    assert ' unsettled_reservations=1 ' in _pulse(trader, caplog)


@pytest.mark.asyncio
async def test_a_row_matched_to_a_working_order_is_not_counted(stack):
    trader = stack.trader
    order_id = await _stop(stack)

    row = await _listed(stack, order_id)

    assert (row['blocking'], row['reserved_quantity'], row['note']) == (False, 0, 'matched to a broker observation')
    assert _count_at_base(trader) == 1
    assert trader._unsettled_reservation_count() == 0


@pytest.mark.asyncio
async def test_a_row_whose_working_orders_cannot_be_read_is_counted(stack):
    trader = stack.trader
    order_id = await _stop(stack)
    assert (await _listed(stack, order_id))['blocking'] is False and trader._unsettled_reservation_count() == 0

    def unreadable():
        raise ConnectionError('the session cannot list its open orders')

    trader.client.ib.openTrades = unreadable

    row, = await stack.api.list_order_reservations()
    assert row['blocking'] is True and 'working orders unreadable' in row['note']
    assert trader._unsettled_reservation_count() == 1
    assert trader.status()['unsettled_reservations'] == 1


@pytest.mark.asyncio
async def test_only_the_rows_that_block_are_counted_among_several(stack):
    # A working stop in AUDIT (reserves nothing beside its own order), a send in AUDIT the broker
    # never acknowledged (blocks) and, last, a close in OTHER that fills (retired at the next
    # evaluation of any reduction on the account - there is none after it).
    trader = stack.trader
    working = await _stop(stack, 60)
    stack.broker.lose_receipt(lambda sent: sent.order_type == 'LMT')
    lost = await stack.api.place_standalone_order(audit(), 'SELL', 40, 'LMT', limit_price=12.0,
                                                  client_intent_id='never-acknowledged')
    assert not lost.is_success()
    filled = await _close(stack, 50, other())
    stack.broker.fill(filled)
    await _listed(stack, filled)
    await _listed(stack, working)

    rows = await stack.api.list_order_reservations()

    assert len(rows) == _count_at_base(trader) == 3
    assert [r['intent_id'] for r in rows if r['blocking']] == ['never-acknowledged']
    assert trader._unsettled_reservation_count() == 1


@pytest.mark.asyncio
async def test_an_exit_reserved_in_memory_during_a_journal_outage_is_counted_after_the_journal_answers_again(
        stack, monkeypatch, caplog):
    # While the order journal cannot be written an exit is reserved in memory (the emergency journal). The
    # listing and every reduction read those rows merged with the durable ones; the first complete durable
    # read after the outage puts the DURABLE rows alone in the cache. A count made on the cache alone read 0
    # there, beside a row listed as blocking that went on holding 40 of the 100 held.
    trader = stack.trader
    await _stop(stack, 60)
    journal = trader.server_order_journal()
    stack.broker.lose_receipt(lambda sent: sent.order_type == 'LMT')
    with monkeypatch.context() as outage:
        outage.setattr(journal, 'reserve_order', _raising(OSError('database or disk is full')))
        lost = await stack.api.place_standalone_order(audit(), 'SELL', 40, 'LMT', limit_price=12.0,
                                                      client_intent_id='in-memory-exit')
        assert not lost.is_success()
        assert trader._unsettled_reservation_count() == 1
    assert [r['intent_id'] for r in journal.reservations(ACCOUNT)] != ['in-memory-exit']    # never written

    listing = await stack.api.list_order_reservations()                     # a complete durable read

    held, = [r for r in listing if r['blocking']]
    assert (held['intent_id'], held['reserved_quantity'], held['observation']) == ('in-memory-exit', 40, None)
    assert 'in-memory-exit' not in [r['intent_id'] for r in trader._server_reservation_cache[1]]
    assert trader._unsettled_reservation_count() == sum(1 for r in listing if r['blocking']) == 1
    trader._status_cache_ts = 0.0
    assert trader.status()['unsettled_reservations'] == 1
    assert ' unsettled_reservations=1 ' in _pulse(trader, caplog)

    # ... and it does hold the exit: the close of the 100 held goes out for the 60 it leaves free.
    await _close(stack)
    assert (stack.broker.sent[-1].order_type, stack.broker.sent[-1].quantity) == ('MKT', 60)
    assert trader._unsettled_reservation_count() == 1


@pytest.mark.asyncio
async def test_rows_the_cache_and_the_memory_hold_differently_are_none_not_a_number(stack, monkeypatch, caplog):
    # The listing refuses to merge a claim the durable rows and the in-memory journal state differently
    # ("conflicting durable and emergency order reservations"). The count does not pick one: it is None.
    trader = stack.trader
    stack.broker.lose_receipt(lambda sent: sent.order_type == 'STP')
    await stack.api.place_standalone_order(audit(), 'SELL', 40, 'STP', aux_price=7.5,
                                           client_intent_id='never-acknowledged')
    assert trader._unsettled_reservation_count() == 1
    row, = trader._server_reservation_cache[1]
    memory = trader._emergency_order_journal = EmergencyOrderJournal()
    memory.claim('never-acknowledged', 'durable-reservation-failed', ACCOUNT)
    memory.reserve_order('never-acknowledged', row['order_id'], row['client_id'], conid=row['conid'],
                         action='SELL', quantity=25, is_exit=True, broker_reference=row['broker_reference'])

    with pytest.raises(RuntimeError, match='conflicting durable and emergency order reservations'):
        await stack.api.list_order_reservations()
    with caplog.at_level(logging.WARNING):
        assert trader._unsettled_reservation_count() is None
    assert [r for r in caplog.records if 'could not be counted' in r.getMessage()
            and 'conflicting durable and emergency' in r.getMessage()]

    # The same claim, stated the same way in both, is one row: counted once.
    del memory._reservations[('never-acknowledged', row['client_id'], row['order_id'])]
    memory.reserve_order('never-acknowledged', row['order_id'], row['client_id'], conid=row['conid'],
                         action='SELL', quantity=40, is_exit=True, broker_reference=row['broker_reference'])
    assert len(await stack.api.list_order_reservations()) == 1
    assert trader._unsettled_reservation_count() == 1


# ---------------------------------------------------------------------------- when it cannot be said

@pytest.mark.asyncio
async def test_it_is_none_without_a_complete_read_of_this_accounts_rows(stack, caplog):
    trader = stack.trader
    assert trader._unsettled_reservation_count() is None                    # nothing has read the journal yet
    assert ' unsettled_reservations=None ' in _pulse(trader, caplog)
    await _stop(stack)
    assert trader._unsettled_reservation_count() == 0

    rows = trader._server_reservation_cache[1]
    trader._server_reservation_cache = ('DUM000001', rows)                  # the rows of another account
    assert trader._unsettled_reservation_count() is None
    trader._status_cache_ts = 0.0
    assert trader.status()['unsettled_reservations'] is None
    del trader._server_reservation_cache
    assert trader._unsettled_reservation_count() is None


@pytest.mark.asyncio
async def test_a_judgement_that_fails_is_none_never_a_number_and_is_said_once(stack, monkeypatch, caplog):
    trader = stack.trader
    stack.broker.lose_receipt(lambda sent: sent.order_type == 'STP')
    await stack.api.place_standalone_order(audit(), 'SELL', 40, 'STP', aux_price=7.5)
    assert trader._unsettled_reservation_count() == 1

    def broken():
        raise RuntimeError('the tracker cannot be asked')

    monkeypatch.setattr(trader, '_tracker_rows', broken)
    with caplog.at_level(logging.WARNING):
        assert trader._unsettled_reservation_count() is None
        assert trader._unsettled_reservation_count() is None
        trader._status_cache_ts = 0.0
        assert trader.status()['unsettled_reservations'] is None
    said = [r for r in caplog.records if 'could not be counted' in r.getMessage()]
    assert len(said) == 1 and 'the tracker cannot be asked' in said[0].getMessage()      # once, not per pulse
    assert said[0].levelno == logging.WARNING
    assert ' unsettled_reservations=None ' in _pulse(trader, caplog)                     # and the pulse goes on

    # Once it can be counted again the number is back; the same failure, later, is said again.
    monkeypatch.undo()
    assert trader._unsettled_reservation_count() == 1
    monkeypatch.setattr(trader, '_tracker_rows', broken)
    with caplog.at_level(logging.WARNING):
        assert trader._unsettled_reservation_count() is None
        assert trader._unsettled_reservation_count() is None
    assert len([r for r in caplog.records if 'could not be counted' in r.getMessage()]) == 1


@pytest.mark.asyncio
async def test_a_release_whose_record_could_not_be_written_is_counted_and_listed_as_holding(
        server, clock, monkeypatch):  # noqa: F811
    # A send this session provably never made is released on its absence - durably, with its reason, or
    # not at all. While the journal cannot record the release the claim reserves at every evaluation and
    # an exit that does not fit beside it waits. The listing called it "retired on next evaluation" all
    # the while; the count would have said 0 beside an exit that had just been deferred.
    await _send_that_never_arrived(server, clock)
    journal = server.server_order_journal()
    row, = await server.list_order_reservations()
    assert (row['blocking'], row['note']) == (False, 'retired on next evaluation: phantom-own-session')
    assert server._unsettled_reservation_count() == 0

    held_note = ('reserving executable capacity: only its absence from the broker would release it, '
                 'and the record of that release could not be written (database or disk is full); '
                 'the next evaluation that can write it retires the claim')
    with monkeypatch.context() as patch:
        patch.setattr(journal, 'record_settlement', _raising(OSError('database or disk is full')))
        assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40      # it held the exit
        row, = await server.list_order_reservations()
        assert server._unsettled_reservation_count() == 1
        assert (row['blocking'], row['reserved_quantity'], row['settled'], row['note']) == (
            True, 40, False, held_note)

        # Whatever reduction is evaluated next - another instrument, the other side - the claim is the one
        # it was: the number does not fall to 0 while the close of these 40 is still deferred behind it.
        # (Two evaluations with no count or listing between them: the evaluation itself keeps the note.)
        assert await server.unobserved_reduction_quantity(Contract(conId=987654), 'SELL') == 0
        assert await server.unobserved_reduction_quantity(_stock(), 'BUY') == 0
        assert server._unobserved_reservation_detail == []
        assert server._unsettled_reservation_count() == 1
        row, = await server.list_order_reservations()
        assert (row['blocking'], row['reserved_quantity'], row['note']) == (True, 40, held_note)
        deferred = await _close_of_the_forty(server)
        assert not deferred.is_success() and deferred.error.startswith(
            'DEFERRED: SELL 40 not placed: 40 are reserved by earlier send(s) the broker never reported')
        assert server._unsettled_reservation_count() == 1

    assert server._unsettled_reservation_count() == 1

    # ... and so it does, once.
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
    assert await server.list_order_reservations() == [] and server._unsettled_reservation_count() == 0
    assert [(r['intent_id'], r['actor']) for r in journal.settlements(server.ib_account)] == [
        ('uncertain-stop', 'trader_service:automatic')]
    assert server._releases_held_unrecorded == {server.ib_account: {}}      # and the claim is forgotten


@pytest.mark.asyncio
async def test_a_release_that_was_not_recorded_is_counted_though_another_reduction_was_evaluated_before_any_report(
        server, clock, monkeypatch):  # noqa: F811
    # The pulse looks every 30 seconds; reductions are evaluated in between. The detail an evaluation leaves
    # is the LAST evaluation's and names its own instrument and side only: read from that alone, the claim
    # that had just deferred an exit was "retired on next evaluation", and not counted, as soon as any other
    # reduction had been looked at.
    await _send_that_never_arrived(server, clock)
    journal = server.server_order_journal()
    monkeypatch.setattr(journal, 'record_settlement', _raising(OSError('database or disk is full')))

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40          # it held the exit
    assert await server.unobserved_reduction_quantity(Contract(conId=987654), 'SELL') == 0
    assert server._unobserved_reservation_detail == []                                 # nothing names it now

    assert server._unsettled_reservation_count() == 1
    assert server.status()['unsettled_reservations'] == 1
    row, = await server.list_order_reservations()
    assert (row['blocking'], row['reserved_quantity']) == (True, 40)
    assert 'the record of that release could not be written (database or disk is full)' in row['note']

    # A claim the broker's silence can no longer release (a new connection has replayed since it was
    # reserved) is an ordinary unsettled claim: it holds its shares, in the ordinary words.
    server._execution_replay_completed_epoch = clock.now + 1
    row, = await server.list_order_reservations()
    assert (row['blocking'], row['reserved_quantity']) == (True, 40)
    assert 'the record of that release' not in row['note'] and server._unsettled_reservation_count() == 1
    assert server._releases_held_unrecorded == {server.ib_account: {}}


def test_what_an_evaluation_notes_for_the_report_never_raises_into_it(caplog):
    # The note is made where an evaluation of a reduction has its answer: whatever it is handed, the
    # evaluation returns that answer.
    trader = object.__new__(Trader)
    held = dict(intent_id='a', client_id=CLIENT_ID, order_id=1, quantity=40.0, release_unrecorded='disk full')

    trader._note_releases_held_unrecorded(ACCOUNT, [
        held, dict(intent_id='b', client_id=CLIENT_ID, order_id=2, quantity=10.0), 'not an item'])
    assert trader._releases_held_unrecorded == {ACCOUNT: {('a', CLIENT_ID, 1): held}}

    with caplog.at_level(logging.WARNING):
        trader._note_releases_held_unrecorded(ACCOUNT, 7)                   # not a list of items
        trader._note_releases_held_unrecorded(['no', 'account'], [held])    # not an account
    assert len([r for r in caplog.records if 'could not note the reservations' in r.getMessage()]) == 2
    assert trader._releases_held_unrecorded == {ACCOUNT: {('a', CLIENT_ID, 1): held}}


# ---------------------------------------------------------------------------- it is a report

@pytest.mark.asyncio
async def test_the_count_reads_no_journal_and_settles_nothing(stack, monkeypatch):
    trader = stack.trader
    order_id = await _close(stack)
    stack.broker.fill(order_id)
    await _listed(stack, order_id)
    journal = trader.server_order_journal()
    before = (journal.reservations(ACCOUNT), journal.settlements(ACCOUNT), list(trader._server_reservation_cache[1]))

    def no_journal(*args, **kwargs):
        raise AssertionError('the count read the order journal')

    with monkeypatch.context() as patch:
        patch.setattr(trader, 'server_order_journal', no_journal)
        patch.setattr(Trader, '_load_reservations', no_journal)
        assert trader._unsettled_reservation_count() == 0
        trader._status_cache_ts = 0.0
        assert trader.status()['unsettled_reservations'] == 0

    assert (journal.reservations(ACCOUNT), journal.settlements(ACCOUNT),
            list(trader._server_reservation_cache[1])) == before
    assert len(before[0]) == 1 and before[1] == []                          # the row waits for the order path

    # ... which retires it at its next evaluation, as it always did.
    assert await trader.unobserved_reduction_quantity(audit(), 'SELL') == 0
    assert journal.reservations(ACCOUNT) == [] and trader._unsettled_reservation_count() == 0


@pytest.mark.asyncio
async def test_the_count_leaves_the_order_paths_submitted_trades_as_they_are(stack, caplog):
    # A trade captured before a reconnect is one the current session does not track. The order path's own
    # read drops it and says so; the count gives the same answer and leaves both to the order path.
    trader = stack.trader
    stack.broker.lose_receipt(lambda sent: sent.order_type == 'STP')
    await stack.api.place_standalone_order(audit(), 'SELL', 40, 'STP', aux_price=7.5)
    frozen = Trade(audit(), Order(orderId=901, clientId=CLIENT_ID, action='SELL', totalQuantity=10, account=ACCOUNT),
                   OrderStatus(orderId=901, status='PreSubmitted'))
    trader.client.ib.trades = lambda: []
    held = trader._submitted_trades = [frozen]

    with caplog.at_level(logging.WARNING):
        assert trader._unsettled_reservation_count() == 1
        trader._status_cache_ts = 0.0
        assert trader.status()['unsettled_reservations'] == 1
    assert trader._submitted_trades is held and held == [frozen]
    assert not [r for r in caplog.records if 'dropping' in r.getMessage()]
    assert trading_runtime._REPORT_ONLY_READ.get() is False                 # and the flag is the count's alone

    with caplog.at_level(logging.WARNING):
        assert trader._live_submitted_trades() == []
    assert trader._submitted_trades == []
    assert len([r for r in caplog.records if 'dropping 1 locally submitted trade' in r.getMessage()]) == 1


# ---------------------------------------------------------------------------- one judgement, not two

_INTENTS = ('alpha', 'beta', 'gamma')
_STATUSES = ('Submitted', 'PreSubmitted', 'Filled', 'Cancelled', 'Inactive', 'Unknown', 'PendingCancel')
_LONG_AGO = 1_000_000.0      # after the replay (epoch 2.0) and far older than the 30 s grace: releasable on absence


def _key(row):
    return (row['intent_id'], row['client_id'], row['order_id'])


@st.composite
def _ledgers(draw):
    """Reservation rows, where each is held (the durable journal, the in-memory journal of an outage,
    both - stated the same way or not), the tracker's observations and the session's working orders:
    every kind of row the listing distinguishes, and rows it cannot read."""
    keys = draw(st.lists(st.tuples(st.sampled_from(_INTENTS), st.sampled_from((CLIENT_ID, CLIENT_ID, 9)),
                                   st.integers(1, 6)), unique=True, max_size=6))
    rows, observations, working, detail, where, operator = [], [], [], [], {}, []
    for intent, client, order in keys:
        if draw(st.booleans()):
            # an evaluation kept this claim reserved: the record of its release was not written
            detail.append(dict(intent_id=intent, client_id=client, order_id=order, quantity=40.0,
                               release_unrecorded='database is locked'))
        conid = draw(st.sampled_from((100, 100, 200, None, 'unreadable')))
        action = draw(st.sampled_from(('SELL', 'SELL', 'BUY', None)))
        quantity = draw(st.sampled_from((40.0, 40.0, 10, 0, None, math.nan)))
        rows.append(dict(
            intent_id=intent, client_id=client, order_id=order, account=ACCOUNT, conid=conid, action=action,
            quantity=quantity, leg_count=draw(st.sampled_from((1, 1, 2, 0))), is_exit=1,
            broker_reference=draw(st.sampled_from((None, intent, 'shared'))),
            reserved_at=draw(st.sampled_from((None, 1.0, _LONG_AGO, _LONG_AGO, _LONG_AGO, 5_000_000_000.0))),
            created_at=1.0, intent_status='SUBMITTED', intent_error='', settled=draw(st.sampled_from((0, 0, 0, 1)))))
        where[(intent, client, order)] = draw(st.sampled_from(
            ('durable', 'durable', 'durable', 'memory', 'memory', 'both', 'stated differently')))
        if draw(st.sampled_from((False,) * 7 + (True,))):
            operator.append((intent, client, order))     # settled by the operator in memory, not yet written
        seen = draw(st.sampled_from(('no', 'no', 'same', 'same', 'other instrument', 'twice')))
        if seen == 'no':
            continue
        status = draw(st.sampled_from(_STATUSES))
        observation = dict(
            account=ACCOUNT, clientId=client, orderId=order,
            clientIntentId=rows[-1]['broker_reference'] or intent,
            conId=(conid if isinstance(conid, int) else 100) if seen != 'other instrument' else 999,
            action=action or 'SELL', status=status, totalQuantity=40.0,
            filled=draw(st.sampled_from((0.0, 15.0, 40.0, None, math.inf))),
            fillQuantityKnown=draw(st.booleans()), permId=draw(st.sampled_from((0, 77))),
            observedSinceReplay=draw(st.booleans()), identityAmbiguous=draw(st.sampled_from((False, False, True))))
        observations.extend([observation] * (2 if seen == 'twice' else 1))
        if status in ('Submitted', 'PreSubmitted', 'PendingCancel') and isinstance(conid, int) and draw(st.booleans()):
            working.append(Trade(
                SimpleNamespace(conId=conid),
                Order(orderId=order, clientId=client, action=action or 'SELL', totalQuantity=40, account=ACCOUNT,
                      orderRef=f'owner|{observation["clientIntentId"]}'),
                OrderStatus(orderId=order, status=status, filled=draw(st.sampled_from((0.0, 15.0))),
                            remaining=draw(st.sampled_from((40.0, 25.0, None))))))
    return dict(rows=rows, observations=observations, working=working, detail=detail, where=where,
                operator=operator, replayed=draw(st.sampled_from((True, True, False))),
                readable=draw(st.sampled_from((True, True, False))),
                own_client=draw(st.sampled_from((CLIENT_ID, CLIENT_ID, 9))))


class _DurableJournal:
    """The order journal as ``_load_reservations`` reads it: the durable rows, an outage that can be
    switched on, and no settlement written (an operator's settlement taken in memory stays there)."""

    def __init__(self, rows):
        self.rows, self.down = rows, False

    def list_reservations(self, account, include_settled=False):
        if self.down:
            raise OSError('database is locked')
        return [dict(row) for row in self.rows if include_settled or not row['settled']]

    def reservations(self, account):
        return self.list_reservations(account)

    def record_settlement(self, *args, **kwargs):
        raise OSError('database is locked')


def _trader_holding(ledger):
    """A Trader that holds ``ledger`` and nothing else. Its reservation rows are where the ledger says:
    in the durable journal (read by the REAL ``_load_reservations``, which leaves them in the cache), in
    the in-memory journal of an outage, or in both. The count is never handed the listing's rows."""
    trader = object.__new__(Trader)
    trader.ib_account = ACCOUNT
    trader.trading_runtime_ib_client_id = ledger['own_client']
    trader._execution_replay_completed_epoch = 2.0

    def open_trades():
        if not ledger['readable']:
            raise ConnectionError('the session cannot list its open orders')
        return list(ledger['working'])

    trader.client = SimpleNamespace(ib=SimpleNamespace(
        trades=lambda: list(ledger['working']), openTrades=open_trades, isConnected=lambda: True))
    trader.order_tracker = SimpleNamespace(
        snapshot=lambda: [dict(row) for row in ledger['observations']], health={'replay_required': False})
    trader._history_replayed = lambda: ledger['replayed']
    trader._unobserved_reservation_detail = [dict(item) for item in ledger['detail']]

    durable = _DurableJournal([dict(row) for row in ledger['rows'] if ledger['where'][_key(row)] != 'memory'])
    trader.server_order_journal = lambda: durable
    memory = trader._emergency_order_journal = EmergencyOrderJournal()
    for row in ledger['rows']:
        held = ledger['where'][_key(row)]
        if held == 'durable':
            continue
        intent = memory.rows.setdefault(row['intent_id'], dict(
            fingerprint='durable-reservation-failed', account=ACCOUNT, status='SUBMITTING', orders=[], error='',
            outcome=None))
        intent['orders'].append(dict(orderId=row['order_id'], clientId=row['client_id']))
        memory._reservations[_key(row)] = dict(
            {name: row[name] for name in ('intent_id', 'client_id', 'order_id', 'settled', 'reserved_at', 'conid',
                                          'action', 'is_exit', 'broker_reference')},
            quantity=25 if held == 'stated differently' else row['quantity'])
    trader._pending_operator_settlements = {
        key: dict(record=dict(intent_id=key[0], client_id=key[1], order_id=key[2], account=ACCOUNT,
                              reason='looked it up in TWS', actor='operator', evidence={}, settled_at=1.0),
                  row=dict(next(row for row in ledger['rows'] if _key(row) == key)), writing=False)
        for key in ledger['operator']}
    return trader, durable


def _listing(trader, **kwargs):
    """The listing, or None where it refuses to merge a claim its two journals state differently."""
    try:
        return asyncio.run(trader.list_order_reservations(**kwargs))
    except RuntimeError as refused:
        assert 'conflicting durable and emergency order reservations' in str(refused)
        return None


def _is_not_blocking(note):
    return (note in ('settled', 'settled by the operator in memory; not yet in the journal',
                     'matched to a broker observation') or str(note).startswith('retired on next'))


@settings(max_examples=400, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(_ledgers())
def test_the_count_is_the_number_of_listed_rows_that_block(ledger):
    trader, durable = _trader_holding(ledger)
    assert trader._unsettled_reservation_count() is None            # no complete read yet: not a number

    # The listing makes a complete durable read (which leaves the DURABLE rows in the cache) and merges
    # the rows held in memory; the count is made on what the trader holds after it.
    for outage in (False, True):
        durable.down = outage       # ... and again while the journal cannot be read: the cache answers
        listed = _listing(trader)
        count = trader._unsettled_reservation_count()
        if listed is None:
            assert count is None                                    # no number beside a refused listing
            continue
        unsettled = [row for row in ledger['rows'] if not row['settled'] and _key(row) not in ledger['operator']]
        assert sorted(map(_key, listed)) == sorted(map(_key, unsettled))
        assert count == sum(1 for row in listed if row['blocking'])
        # ... and what blocks is what the listing has always called blocking:
        for row in listed:
            assert row['blocking'] is not _is_not_blocking(row['note'])
            # A claim is held "for want of the record of its release" only while its absence is what
            # would release it: never a claim the broker has reported (that evidence decides it).
            if 'the record of that release could not be written' in str(row['note']):
                assert row['observation'] is None

    # The wider listing shows the settled rows as well: none of them blocks, so the number is the same.
    durable.down = False
    everything, count = _listing(trader, include_settled=True), trader._unsettled_reservation_count()
    if everything is not None and count is not None:
        assert len(everything) == len(ledger['rows'])
        assert count == sum(1 for row in everything if row['blocking'])
        for row in everything:
            assert row['blocking'] is not _is_not_blocking(row['note'])


def test_a_claim_held_in_both_journals_has_the_listings_leg_count_in_the_count():
    # An order the broker reports without its number (order 0) is taken for a request's own only when
    # the request has ONE leg. The durable journal says this request has two; the in-memory row of the
    # outage knows one. The listing's merge keeps the larger and matches nothing - the claim holds its 40.
    # A count that kept the in-memory row as it is matched the filled order 0 and read 0.
    key = ('alpha', CLIENT_ID, 3)
    ledger = dict(
        rows=[dict(intent_id='alpha', client_id=CLIENT_ID, order_id=3, account=ACCOUNT, conid=100, action='SELL',
                   quantity=40.0, leg_count=2, is_exit=1, broker_reference=None, reserved_at=1.0, created_at=1.0,
                   intent_status='SUBMITTED', intent_error='', settled=0)],
        observations=[dict(account=ACCOUNT, clientId=CLIENT_ID, orderId=0, clientIntentId='alpha', conId=100,
                           action='SELL', status='Filled', totalQuantity=40.0, filled=40.0, fillQuantityKnown=True,
                           permId=77, observedSinceReplay=True, identityAmbiguous=False)],
        working=[], detail=[], where={key: 'both'}, operator=[], replayed=True, readable=True, own_client=CLIENT_ID)
    trader, _durable = _trader_holding(ledger)

    listed = _listing(trader)

    assert [(row['blocking'], row['reserved_quantity'], row['observation']) for row in listed] == [(True, 40, None)]
    assert trader._emergency_order_journal.reservations(ACCOUNT)[0]['leg_count'] == 1
    assert trader._unsettled_reservation_count() == 1


def test_the_generated_ledgers_reach_every_kind_of_row():
    """The property above is only worth what its rows cover: each kind the listing tells apart -
    settled, retired, matched, reserving, unprovable scope, unreadable, a release that was not recorded -
    is generated; so are a blocking row held in memory alone (a count made on the cache alone misses it),
    a claim the two journals state differently, and an operator's settlement held in memory."""
    seen = set()

    @settings(max_examples=400, deadline=None, database=None, derandomize=True,
              suppress_health_check=[HealthCheck.too_slow])
    @given(_ledgers())
    def collect(ledger):
        trader, _durable = _trader_holding(ledger)
        listed = _listing(trader)
        if listed is None:
            seen.add('stated differently')
            return
        for row in listed:
            if row['blocking'] and ledger['where'][_key(row)] == 'memory':
                seen.add('blocking, in memory alone')
        for row in _listing(trader, include_settled=True) or ():
            note = str(row['note'])
            seen.add('retired' if note.startswith('retired on next') else
                     'unrecorded' if 'the record of that release could not be written' in note else
                     'reserving' if note.startswith('reserving executable capacity') else
                     'scope' if note.startswith('UNKNOWN: legacy competing order') else
                     'unreadable' if note.startswith('UNKNOWN:') else note)

    collect()
    assert seen >= {'settled', 'retired', 'matched to a broker observation', 'reserving', 'scope', 'unreadable',
                    'unrecorded', 'blocking, in memory alone', 'stated differently',
                    'settled by the operator in memory; not yet in the journal'}


# ---------------------------------------------------------------------------- after a start

async def _left_behind_by_the_process_before(stack):
    """A stop whose receipt was lost, and a trader that has read no row since."""
    stack.broker.lose_receipt(lambda sent: sent.order_type == 'STP')
    await stack.api.place_standalone_order(audit(), 'SELL', 40, 'STP', aux_price=7.5)
    del stack.trader._server_reservation_cache
    assert stack.trader._unsettled_reservation_count() is None


@pytest.mark.asyncio
async def test_the_rows_are_read_once_after_the_start(stack, caplog):
    """2026-12-28: None for ten hours after a restart, until somebody would have sent an order."""
    trader = stack.trader
    await _left_behind_by_the_process_before(stack)

    await trader._read_reservations_after_the_start()

    assert trader._unsettled_reservation_count() == 1
    assert ' unsettled_reservations=1 ' in _pulse(trader, caplog)
    assert [row['blocking'] for row in await stack.api.list_order_reservations()] == [True]
    assert stack.broker.working() == [] and stack.broker.sent == []                        # and nothing is sent for it


@pytest.mark.asyncio
async def test_that_read_never_takes_the_place_of_what_is_known_already(stack, monkeypatch):
    """An order that is reserved while the rows are being read is in the count, whichever comes first."""
    trader = stack.trader
    await _left_behind_by_the_process_before(stack)
    journal = trader.server_order_journal()
    real, read, go_on = journal.reservations, asyncio.Event(), asyncio.Event()
    loop = asyncio.get_running_loop()

    def slow(account):
        rows = real(account)
        loop.call_soon_threadsafe(read.set)
        asyncio.run_coroutine_threadsafe(go_on.wait(), loop).result(10)
        return rows

    monkeypatch.setattr(journal, 'reservations', slow)
    reading = asyncio.create_task(trader._read_reservations_after_the_start())
    await asyncio.wait_for(read.wait(), 10)
    monkeypatch.setattr(journal, 'reservations', real)
    await _stop(stack, 25, other())                         # its receipt is lost as well: `lose_receipt` stands
    known = {row['order_id'] for row in trader._server_reservation_cache[1]}
    go_on.set()
    await reading

    assert len(known) == 2 and {row['order_id'] for row in trader._server_reservation_cache[1]} == known


@pytest.mark.asyncio
async def test_a_read_that_fails_after_the_start_is_said_and_the_count_stays_none(stack, monkeypatch, caplog):
    trader = stack.trader
    await _left_behind_by_the_process_before(stack)
    monkeypatch.setattr(trader.server_order_journal(), 'reservations', _raising(OSError('disk I/O error')))
    with caplog.at_level(logging.WARNING):
        await trader._read_reservations_after_the_start()
    assert trader._unsettled_reservation_count() is None
    said, = [r.getMessage() for r in caplog.records if 'after the start' in r.getMessage()]
    assert 'disk I/O error' in said and '`mmr reservations`' in said
    monkeypatch.undo()
    assert len(await stack.api.list_order_reservations()) == 1 and trader._unsettled_reservation_count() == 1
