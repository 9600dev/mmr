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
from ib_async import Order, OrderStatus, Trade

from review.test_review_order_contract import _stock
from staged_broker import ACCOUNT, CLIENT_ID, audit, other, staged_stack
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

    with monkeypatch.context() as patch:
        patch.setattr(journal, 'record_settlement', _raising(OSError('database or disk is full')))
        assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40      # it held the exit
        row, = await server.list_order_reservations()
        assert server._unsettled_reservation_count() == 1

    assert (row['blocking'], row['reserved_quantity'], row['settled']) == (True, 40, False)
    assert row['note'] == ('reserving executable capacity: only its absence from the broker would release it, '
                           'and the record of that release could not be written (database or disk is full); '
                           'the next evaluation that can write it retires the claim')
    assert server._unsettled_reservation_count() == 1

    # ... and so it does, once.
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
    assert await server.list_order_reservations() == [] and server._unsettled_reservation_count() == 0
    assert [(r['intent_id'], r['actor']) for r in journal.settlements(server.ib_account)] == [
        ('uncertain-stop', 'trader_service:automatic')]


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


@st.composite
def _ledgers(draw):
    """Reservation rows, the tracker's observations and the session's working orders: every
    kind of row the listing distinguishes, and rows it cannot read."""
    keys = draw(st.lists(st.tuples(st.sampled_from(_INTENTS), st.sampled_from((CLIENT_ID, 9)),
                                   st.integers(1, 6)), unique=True, max_size=6))
    rows, observations, working, detail = [], [], [], []
    for intent, client, order in keys:
        if draw(st.sampled_from((False, False, True))):
            # the last evaluation kept this claim reserved: the record of its release was not written
            detail.append(dict(intent_id=intent, client_id=client, order_id=order, quantity=40.0,
                               release_unrecorded='database is locked'))
        conid = draw(st.sampled_from((100, 100, 200, None, 'unreadable')))
        action = draw(st.sampled_from(('SELL', 'SELL', 'BUY', None)))
        quantity = draw(st.sampled_from((40.0, 40.0, 10, 0, None, math.nan)))
        rows.append(dict(
            intent_id=intent, client_id=client, order_id=order, account=ACCOUNT, conid=conid, action=action,
            quantity=quantity, leg_count=draw(st.sampled_from((1, 1, 2, 0))), is_exit=1,
            broker_reference=draw(st.sampled_from((None, intent, 'shared'))),
            reserved_at=draw(st.sampled_from((None, 1.0, 5_000_000_000.0))), created_at=1.0,
            intent_status='SUBMITTED', settled=draw(st.sampled_from((0, 0, 0, 1))),
            settlement_pending=draw(st.sampled_from((False, False, False, True)))))
        seen = draw(st.sampled_from(('no', 'same', 'same', 'other instrument', 'twice')))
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
    return dict(rows=rows, observations=observations, working=working, detail=detail,
                replayed=draw(st.booleans()), readable=draw(st.sampled_from((True, True, False))),
                own_client=draw(st.sampled_from((CLIENT_ID, 9))))


def _trader_holding(ledger):
    """A Trader that holds ``ledger`` and nothing else: the judgement reads only these."""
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
    trader._server_reservation_cache = (ACCOUNT, [dict(row) for row in ledger['rows']])
    trader._unobserved_reservation_detail = [dict(item) for item in ledger['detail']]

    async def loaded(account, include_settled=False):
        return [dict(row) for row in ledger['rows']], None, None

    trader._load_reservations = loaded
    return trader


@settings(max_examples=400, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(_ledgers())
def test_the_count_is_the_number_of_listed_rows_that_block(ledger):
    trader = _trader_holding(ledger)

    listed = asyncio.run(trader.list_order_reservations(include_settled=True))
    count = trader._unsettled_reservation_count()

    assert len(listed) == len(ledger['rows'])
    assert count == sum(1 for row in listed if row['blocking'])
    # ... and what blocks is what the listing has always called blocking:
    for row in listed:
        if row['note'] in ('settled', 'settled by the operator in memory; not yet in the journal',
                           'matched to a broker observation') or str(row['note']).startswith('retired on next'):
            assert row['blocking'] is False
        else:
            assert row['blocking'] is True


def test_the_generated_ledgers_reach_every_kind_of_row():
    """The property above is only worth what its rows cover: each kind the listing tells apart -
    settled, retired, matched, reserving, unprovable scope, unreadable - is generated."""
    seen = set()

    @settings(max_examples=400, deadline=None, database=None, derandomize=True,
              suppress_health_check=[HealthCheck.too_slow])
    @given(_ledgers())
    def collect(ledger):
        for row in asyncio.run(_trader_holding(ledger).list_order_reservations(include_settled=True)):
            note = str(row['note'])
            seen.add('retired' if note.startswith('retired on next') else
                     'unrecorded' if 'the record of that release could not be written' in note else
                     'reserving' if note.startswith('reserving executable capacity') else
                     'scope' if note.startswith('UNKNOWN: legacy competing order') else
                     'unreadable' if note.startswith('UNKNOWN:') else note)

    collect()
    assert seen >= {'settled', 'retired', 'matched to a broker observation', 'reserving', 'scope', 'unreadable',
                    'unrecorded'}
