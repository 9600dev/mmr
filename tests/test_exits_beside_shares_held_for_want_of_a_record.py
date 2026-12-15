"""An exit that meets shares held for want of their release record.

BUG-38, owner decision 17b ("an automatic release needs its audit row") and
the owner's answer of 2026-12-15 to what an exit does when that record cannot
be written: "Wait whole, cancel nothing" - the exit is deferred at full size
and no stop is cancelled until the record can be written or the operator
releases with ``reservations settle --attest``; an exit that fits beside the
held shares still goes out; an exit can wait during a journal outage.

The state. A send the broker never reported (a protective SELL 40, reserved
in this IB session after its replay, never seen by the tracker or ib_async) is
released on its ABSENCE thirty seconds on, by writing why. While that row
cannot be written - the write raises (``write-fails``) or the order journal
cannot be reached and the process's own census answers (``unreachable``) -
the 40 shares stay reserved.

This file is the differential of exits for the change: the table below was
run on the tree before it and on the tree with it (``MMR_D03B_EXITS_OUT``
names a file every cell's record is written to as JSON), and each cell is
written down as the tree WITH the change answers it.

The book: long 100, the claim of 40. Eleven exits.

EQUAL ON BOTH TREES
  * the journal healthy: the claim is retired with its record and every exit
    is sent as it always was (``WHOLE``);
  * the row cannot be written and the exit fits beside the 40 (a partial
    close of 60): sent, nothing cancelled;
  * the row cannot be written and the exit is one the tree before sends whole
    after displacing its owner's own working stop, and it still goes out whole
    beside the 40 after that same displacement (a close of 50 beside the
    operator's own stop of 60): the stop is cancelled and the 50 are sent, on
    both trees.

DIFFERENT, each accepted by "The exit is deferred at full size and no stop is
cancelled until the record can be written or you release with `reservations
settle --attest`":
  * the plain close of 100 (limit, market), a strategy's close of 100, a protective stop over
    the 100, the reduction half of a SELL 150 that crosses the position, the
    close of exactly the reserved 40: sent whole before; DEFERRED whole now;
  * a close of 100 beside the operator's own stop of 60: before, the stop was
    cancelled and 100 sent; now DEFERRED whole and the stop stays working;
  * one more exit of 40 beside its owner's working stop of 60 (the operator's,
    a strategy's): before, 40 sent beside the stop; now DEFERRED whole, the
    stop stays working;
  * a close of 100 beside a strategy's stop of 60: before, cut to the 40 the
    other owner's stop left and sent; now DEFERRED whole.

In no cell is an exit cut down with the change, and in no cell is a working
order cancelled that the tree before leaves working (the cancels with the
change are a subset of the cancels before it).

ONCE ITS OWNER'S OWN STOP HAS BEEN CANCELLED FOR IT (the second table, at the
end of the file) an exit is sized as the tree before sizes it, in all three
journal states: the wait is decided before any cancel, and "cancel nothing"
can no longer be had once one has been made. Two ways there. The claim is in
its first thirty seconds when the exit meets it (nothing is held for want of
a record yet, so its owner's stop is displaced for it as it always was) and
passes its grace while that cancel is being confirmed. Or the exit was let on
(the close of 50 above) and part of the displaced stop fills while it is
being cancelled. Cut to what such shares leave - what the first version of
this change did there - a close of 100 went out as 60 and a protective stop
over 100 as a stop over 60, each after its owner's stop of 60 had been
cancelled, and the close of 50 as 40. The claim itself stays reserved for
every later evaluation.

NOT HERE, because the answer does not cover it and the change does not touch
it: a legacy claim (no instrument of its own) absent after the replay is still
retired with no audit row; a claim in its first thirty seconds, and every
other unconfirmed send, is still treated as tests/
test_exits_behind_a_release_without_its_record.py writes down (the exit cut to
what is left, its owner's own stop displaced).
"""
import contextlib
import json
import logging
import os
import time

import pytest

import trader.data.server_order_journal as journal_module
from ib_async import Order, Stock

from review.test_review_order_contract import _coordinated_trader, _stock
from test_server_reduction_reservations import uncertain_stop
from trader.trading import trading_runtime

T0 = 1_800_000_000.0
GRACE = 30.0
CLIENT_ID = 7
LIMIT = {'order_type': 'LIMIT', 'limit_price': 9.5}
OUTAGES = ['write-fails', 'unreachable']
WHY = {'write-fails': 'database is locked', 'unreachable': 'the order journal cannot be reached'}
_RECORDS: dict = {}


class _Clock:
    def __init__(self, now):
        self.now = now

    def time(self):
        return self.now

    def __getattr__(self, name):
        return getattr(time, name)


@pytest.fixture
def clock(monkeypatch):
    clock = _Clock(T0)
    monkeypatch.setattr(trading_runtime, 'time', clock)
    monkeypatch.setattr(journal_module, 'time', clock)
    return clock


@pytest.fixture
def book(tmp_path, clock):
    servers = []

    def make(held=100):
        server = _coordinated_trader(tmp_path, held=held)
        server.client.ib.trades = lambda: []
        server._ib_upstream_connected = True
        server._ib_upstream_error = ''
        server.data = None
        servers.append(server)
        return server

    yield make
    for server in servers:
        server.order_tracker.close(timeout=1)
        journal = getattr(server, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


def _raising(error):
    def fail(*args, **kwargs):
        raise error
    return fail


@contextlib.contextmanager
def _journal(server, state):
    with pytest.MonkeyPatch.context() as patch:
        if state == 'write-fails':
            patch.setattr(server.server_order_journal(), 'record_settlement',
                          _raising(OSError('database is locked')))
        elif state == 'unreachable':
            patch.setattr(server, 'server_order_journal', _raising(OSError('sidecar unavailable')))
        yield


async def _claim(server, clock, stop_of=None, age=GRACE + 1):
    """The send that never arrived, ``age`` (thirty-one) seconds old, with the
    process's census filled by an evaluation made while it was plainly
    reserving. With ``stop_of`` that owner ('operator', or a strategy's name)
    also has a protective SELL 60 working beside it."""
    server._execution_replay_completed_epoch = clock.now - 10
    sent = await uncertain_stop(server)
    clock.now += 1
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40
    if stop_of:
        named = {} if stop_of == 'operator' else {'order_ref': stop_of}
        stop = await server.place_standalone_order(_stock(), 'SELL', 60, 'STP', aux_price=8,
                                                   client_intent_id='own-stop', **named)
        assert stop.is_success(), stop.error
    clock.now += age - 1
    return sent.orderId


# name: (the owner that already has a stop of 60 working, the exit)
EXITS = {
    'plain-close': (None, lambda server: server.place_expressive_order(
        _stock(), 'SELL', 100, LIMIT, client_intent_id='the-exit')),
    'partial-close': (None, lambda server: server.place_expressive_order(
        _stock(), 'SELL', 60, LIMIT, client_intent_id='the-exit')),
    'close-beside-own-stop': ('operator', lambda server: server.place_expressive_order(
        _stock(), 'SELL', 100, LIMIT, client_intent_id='the-exit')),
    'crossing': (None, lambda server: server.place_expressive_order(
        _stock(), 'SELL', 150, LIMIT, client_intent_id='the-exit')),
    'strategy-close': (None, lambda server: server.place_expressive_order(
        _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb', client_intent_id='orb:close:1')),
    'protective-stop': (None, lambda server: server.place_standalone_order(
        _stock(), 'SELL', 100, 'STP', aux_price=8, order_ref='orb', client_intent_id='orb:stop:1')),
    'more-beside-own-stop': ('operator', lambda server: server.place_expressive_order(
        _stock(), 'SELL', 40, LIMIT, client_intent_id='the-exit')),
    'strategy-stop-beside-its-stop': ('orb', lambda server: server.place_standalone_order(
        _stock(), 'SELL', 40, 'STP', aux_price=8, order_ref='orb', client_intent_id='orb:stop:2')),
    # 60 + 50 > 100: the operator's close displaces the operator's stop on both trees, claim or none.
    'close-50-beside-own-stop': ('operator', lambda server: server.place_expressive_order(
        _stock(), 'SELL', 50, LIMIT, client_intent_id='the-exit')),
    'close-beside-a-strategys-stop': ('orb', lambda server: server.place_expressive_order(
        _stock(), 'SELL', 100, LIMIT, client_intent_id='the-exit')),
    'market-close': (None, lambda server: server.place_expressive_order(
        _stock(), 'SELL', 100, {'order_type': 'MARKET'}, client_intent_id='the-exit')),
}


def _answer(result) -> list:
    """Success, and the class of a reply that is not one."""
    error = '' if result.is_success() else (result.error or '')
    return [result.is_success(), next((word for word in ('PARTIAL', 'DEFERRED', 'UNKNOWN') if word in error), error)]


def _sent(server, since=0) -> list:
    return [[trade.order.action, float(trade.order.totalQuantity), trade.order.orderType]
            for trade in server.placed[since:]]


def _cancelled(server) -> list:
    """The intent of every order a cancel was asked for."""
    return [call.args[0].orderRef.rpartition('|mmr:')[2] for call in server.client.ib.cancelOrder.call_args_list]


def _working(server) -> list:
    return sorted([trade.order.orderRef.rpartition('|mmr:')[2], float(trade.order.totalQuantity)]
                  for trade in server.working_trades(_stock()))


def _record(name: str, record: dict) -> dict:
    _RECORDS[name] = record
    path = os.environ.get('MMR_D03B_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
    return record


OWN_STOP = ['own-stop', 60.0]
# What the tree before the change sends in every state, and both trees with the journal healthy.
WHOLE = {
    'plain-close': dict(answer=[True, ''], sent=[['SELL', 100.0, 'LMT']], cancelled=[],
                        working=[['the-exit', 100.0]]),
    'partial-close': dict(answer=[True, ''], sent=[['SELL', 60.0, 'LMT']], cancelled=[],
                          working=[['the-exit', 60.0]]),
    'close-beside-own-stop': dict(answer=[True, ''], sent=[['SELL', 100.0, 'LMT']], cancelled=['own-stop'],
                                  working=[['the-exit', 100.0]]),
    # The opening half is refused in this harness on both trees (no risk gate: an open fails closed).
    'crossing': dict(answer=[False, 'PARTIAL'], sent=[['SELL', 100.0, 'LMT']], cancelled=[],
                     working=[['the-exit', 100.0]]),
    'strategy-close': dict(answer=[True, ''], sent=[['SELL', 100.0, 'MKT']], cancelled=[],
                           working=[['orb:close:1', 100.0]]),
    'protective-stop': dict(answer=[True, ''], sent=[['SELL', 100.0, 'STP']], cancelled=[],
                            working=[['orb:stop:1', 100.0]]),
    'more-beside-own-stop': dict(answer=[True, ''], sent=[['SELL', 40.0, 'LMT']], cancelled=[],
                                 working=[OWN_STOP, ['the-exit', 40.0]]),
    'strategy-stop-beside-its-stop': dict(answer=[True, ''], sent=[['SELL', 40.0, 'STP']], cancelled=[],
                                          working=[['orb:stop:2', 40.0], OWN_STOP]),
    'close-50-beside-own-stop': dict(answer=[True, ''], sent=[['SELL', 50.0, 'LMT']], cancelled=['own-stop'],
                                     working=[['the-exit', 50.0]]),
    # Another owner's stop is never displaced: the close gets the 40 it leaves (as it always did).
    'close-beside-a-strategys-stop': dict(answer=[True, ''], sent=[['SELL', 40.0, 'LMT']], cancelled=[],
                                          working=[OWN_STOP, ['the-exit', 40.0]]),
    'market-close': dict(answer=[True, ''], sent=[['SELL', 100.0, 'MKT']], cancelled=[],
                         working=[['the-exit', 100.0]]),
}
WAITS = dict(answer=[False, 'DEFERRED'], sent=[], cancelled=[], working=[])
WAITS_BESIDE_THE_STOP = dict(WAITS, working=[OWN_STOP])
# The 40 stay reserved for want of their record.
HELD_FOR_WANT_OF_THE_RECORD = {
    'plain-close': WAITS,
    'partial-close': WHOLE['partial-close'],                        # it fits beside the 40
    'close-beside-own-stop': WAITS_BESIDE_THE_STOP,
    'crossing': WAITS,
    'strategy-close': WAITS,
    'protective-stop': WAITS,
    'more-beside-own-stop': WAITS_BESIDE_THE_STOP,
    'strategy-stop-beside-its-stop': WAITS_BESIDE_THE_STOP,
    'close-50-beside-own-stop': WHOLE['close-50-beside-own-stop'],  # whole, after the displacement made anyway
    'close-beside-a-strategys-stop': WAITS_BESIDE_THE_STOP,
    'market-close': WAITS,
}
EXPECTED = {'healthy': WHOLE, 'write-fails': HELD_FOR_WANT_OF_THE_RECORD, 'unreachable': HELD_FOR_WANT_OF_THE_RECORD}


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', sorted(EXITS))
@pytest.mark.parametrize('state', sorted(EXPECTED))
async def test_what_an_exit_sends_beside_a_send_that_never_arrived(book, clock, state, exit_, caplog):
    stop_of, place = EXITS[exit_]
    server = book()
    await _claim(server, clock, stop_of=stop_of)
    before = len(server.placed)

    with _journal(server, state), caplog.at_level(logging.WARNING):
        result = await place(server)

    record = _record(f'{state} / {exit_}', dict(
        answer=_answer(result), sent=_sent(server, before), cancelled=_cancelled(server), working=_working(server)))
    assert record == EXPECTED[state][exit_]
    # No cell of this table is an order sized without the held shares (the second table has those).
    assert 'is not cut down for' not in caplog.text
    if record['answer'][1] == 'DEFERRED':
        assert result.not_submitted is True, 'a deferral sent nothing, and says so'


def test_no_exit_is_cut_down_and_no_working_order_is_cancelled_that_was_left_working_before():
    """The table itself, read as the owner's two refusals: with the 40 held
    for want of their record an exit is sent at the size it is sent at with
    the journal healthy or not at all, and whatever it cancels it cancels
    with the journal healthy too."""
    for name, cell in HELD_FOR_WANT_OF_THE_RECORD.items():
        assert cell['sent'] in ([], WHOLE[name]['sent']), name
        assert set(cell['cancelled']) <= set(WHOLE[name]['cancelled']), name
        if not cell['sent']:
            assert cell['cancelled'] == [] and cell['answer'] == [False, 'DEFERRED'], name


# ---------------------------------------------------------------------------
# Rule 1: released together with its record, or not at all
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('state', OUTAGES)
async def test_the_shares_stay_reserved_on_every_evaluation_until_one_writes_the_record_once(
        book, clock, state, caplog):
    server = book()
    await _claim(server, clock)
    journal = server.server_order_journal()

    with _journal(server, state), caplog.at_level(logging.WARNING):
        for _ in range(3):
            assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40
            flagged, = server._unobserved_reservation_detail
            assert flagged['release_unrecorded'] == WHY[state] and flagged['quantity'] == 40
            # Another instrument's capacity is not touched by it.
            assert await server.unobserved_reduction_quantity(Stock('OTHER', 'SMART', 'USD', conId=999), 'SELL') == 0
            assert server._unobserved_reservation_detail == []
    assert journal.settlements(server.ib_account) == []
    assert [row['settled'] for row in journal.reservations(server.ib_account)] == [0]
    assert 'stays reserved' in caplog.text and WHY[state] in caplog.text

    for _ in range(2):
        assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
        assert server._unobserved_reservation_detail == []
    audit, = journal.settlements(server.ib_account)
    assert (audit['actor'], audit['evidence']['rule']) == ('trader_service:automatic', 'phantom-own-session')
    assert journal.reservations(server.ib_account) == []


# ---------------------------------------------------------------------------
# Rule 3: the reply names the reservation and the two ways out - and both work
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('state', OUTAGES)
async def test_the_reply_names_the_reservation_why_it_has_no_record_and_the_two_ways_out(book, clock, state):
    server = book()
    order_id = await _claim(server, clock, stop_of='operator')

    with _journal(server, state):
        waits = await EXITS['close-beside-own-stop'][1](server)

    assert waits.error.startswith('DEFERRED: SELL 100 not placed: 40 are reserved by earlier send(s) the broker '
                                  f'never reported [uncertain-stop/{CLIENT_ID}/{order_id} (40; {WHY[state]})]')
    assert 'it was not cut down and no working order was cancelled for it' in waits.error
    assert 'when the journal can record the release' in waits.error
    assert '`mmr reservations settle <intent_id> <client_id> <order_id> --reason "..." --attest`' in waits.error
    assert waits.not_submitted is True


@pytest.mark.asyncio
@pytest.mark.parametrize('state', OUTAGES)
@pytest.mark.parametrize('exit_', sorted(name for name, cell in HELD_FOR_WANT_OF_THE_RECORD.items()
                                         if cell['answer'] == [False, 'DEFERRED']))
async def test_the_same_request_goes_out_whole_once_the_journal_can_write_the_record(book, clock, state, exit_):
    """The first way out. The deferral is a wait: the same intent id, asked
    again with the journal answering, is sent as it would have been - whole -
    and the release has its one record."""
    stop_of, place = EXITS[exit_]
    server = book()
    await _claim(server, clock, stop_of=stop_of)
    before = len(server.placed)
    with _journal(server, state):
        waits = await place(server)
    assert _answer(waits) == [False, 'DEFERRED'] and _sent(server, before) == [] and _cancelled(server) == []

    result = await place(server)

    assert dict(answer=_answer(result), sent=_sent(server, before), cancelled=_cancelled(server),
                working=_working(server)) == WHOLE[exit_]
    audit, = server.server_order_journal().settlements(server.ib_account)
    assert audit['actor'] == 'trader_service:automatic'


@pytest.mark.asyncio
@pytest.mark.parametrize('state', OUTAGES)
@pytest.mark.parametrize('exit_', ['plain-close', 'close-beside-own-stop', 'more-beside-own-stop', 'strategy-close'])
async def test_the_operators_settlement_during_the_outage_lets_the_exit_out_whole(book, clock, state, exit_):
    """The second way out, while the journal still cannot write."""
    stop_of, place = EXITS[exit_]
    server = book()
    order_id = await _claim(server, clock, stop_of=stop_of)
    before = len(server.placed)

    with _journal(server, state):
        waits = await place(server)
        nothing = (_sent(server, before), _cancelled(server))
        settled = await server.settle_order_reservation('uncertain-stop', CLIENT_ID, order_id, 'IB has no such order')
        result = await place(server)

    assert _answer(waits) == [False, 'DEFERRED'] and nothing == ([], [])
    assert settled['settled'] is True
    assert dict(answer=_answer(result), sent=_sent(server, before), cancelled=_cancelled(server),
                working=_working(server)) == WHOLE[exit_]


# ---------------------------------------------------------------------------
# Rule 2, where the position itself cannot be read
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('state', OUTAGES)
async def test_an_order_that_cannot_be_shown_to_fit_beside_them_waits_and_is_not_filed_unknown(
        book, clock, state, monkeypatch):
    """With the claim released the coordinator returned before it read the
    position (nothing working, nothing reserved). Held for want of its record
    it makes the coordinator read it; a position that cannot be read then is
    the same clean wait, not an UNKNOWN that would reserve the intent."""
    server = book()
    await _claim(server, clock)
    order = Order(orderId=901, action='SELL', totalQuantity=60, orderType='LMT', lmtPrice=9.5)
    monkeypatch.setattr(server, '_signed_position', lambda conid: None)

    with _journal(server, state):
        with pytest.raises(RuntimeError, match='^DEFERRED: SELL 60 not placed: 40 are reserved by earlier') as waits:
            await server.executioner._coordinate_reduction(_stock(), order)
    assert 'the position cannot be read' in str(waits.value)
    assert server.client.ib.cancelOrder.call_args_list == []

    # The journal healthy: the claim is retired with its record and the order needs no position read, as before.
    await server.executioner._coordinate_reduction(_stock(), order)
    assert float(order.totalQuantity) == 60


# ---------------------------------------------------------------------------
# Once its owner's own stop has been cancelled for it, an exit is sized as it
# always was: it is not cut down for shares held for want of their record
# ---------------------------------------------------------------------------

STATES = sorted(EXPECTED)
ALMOST = GRACE - 0.5     # the claim's age when the exit meets it; the cancel below takes one second


def _the_cancel_takes_a_second(server, clock):
    """The claim passes its grace while the exit's owner's stop is being
    cancelled: the evaluation made after the cancel is the first that would
    release it."""
    plain = server.client.ib.cancelOrder.side_effect

    def cancel_and_age(order):
        clock.now += 1.0
        return plain(order)
    server.client.ib.cancelOrder.side_effect = cancel_and_age


async def _still_reserved_until_the_journal_writes_its_record(server, state):
    """The exit went out at its size, and the claim was not released by that:
    it reserves on the next evaluation of the outage, the journal holds it
    unsettled with no settlement row, and the first evaluation that can write
    retires it with its one record."""
    journal = server.server_order_journal()

    def claim():
        return [row['settled'] for row in journal.reservations(server.ib_account)
                if row['intent_id'] == 'uncertain-stop']
    if state != 'healthy':
        with _journal(server, state):
            assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40
            flagged, = server._unobserved_reservation_detail
            assert flagged['release_unrecorded'] == WHY[state] and flagged['intent_id'] == 'uncertain-stop'
        assert journal.settlements(server.ib_account) == [] and claim() == [0]
        assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
    audit, = journal.settlements(server.ib_account)
    assert (audit['actor'], audit['evidence']['rule']) == ('trader_service:automatic', 'phantom-own-session')
    assert claim() == []


# name: (the owner of the working stop of 60, the exit, what both trees send in every journal state)
AFTER_THE_CANCEL = {
    'close': ('operator', lambda server: server.place_expressive_order(
        _stock(), 'SELL', 100, LIMIT, client_intent_id='the-exit'),
        dict(answer=[True, ''], sent=[['SELL', 100.0, 'LMT']], cancelled=['own-stop'],
             working=[['the-exit', 100.0]])),
    'operators-stop-over-the-position': ('operator', lambda server: server.place_standalone_order(
        _stock(), 'SELL', 100, 'STP', aux_price=8, client_intent_id='new-stop'),
        dict(answer=[True, ''], sent=[['SELL', 100.0, 'STP']], cancelled=['own-stop'],
             working=[['new-stop', 100.0]])),
    'strategys-stop-over-the-position': ('orb', lambda server: server.place_standalone_order(
        _stock(), 'SELL', 100, 'STP', aux_price=8, order_ref='orb', client_intent_id='orb:stop:2'),
        dict(answer=[True, ''], sent=[['SELL', 100.0, 'STP']], cancelled=['own-stop'],
             working=[['orb:stop:2', 100.0]])),
    'strategys-close': ('orb', lambda server: server.place_expressive_order(
        _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb', client_intent_id='orb:close:1'),
        dict(answer=[True, ''], sent=[['SELL', 100.0, 'MKT']], cancelled=['own-stop'],
             working=[['orb:close:1', 100.0]])),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', sorted(AFTER_THE_CANCEL))
@pytest.mark.parametrize('state', STATES)
async def test_an_exit_is_not_cut_down_for_a_claim_that_passes_its_grace_while_its_stop_is_cancelled(
        book, clock, state, exit_, caplog):
    """Long 100, the claim of 40 in its first thirty seconds, the exit's
    owner's own stop of 60. Nothing is held for want of a record when the
    exit meets the claim, so the stop is displaced for it, as always. The
    claim is thirty seconds old before that cancel is confirmed. With the
    record unwritable the exit went out as 60 - cut down, its stop cancelled;
    the tree before sends 100, and so does this one."""
    stop_of, place, whole = AFTER_THE_CANCEL[exit_]
    server = book()
    await _claim(server, clock, stop_of=stop_of, age=ALMOST)
    before = len(server.placed)
    _the_cancel_takes_a_second(server, clock)

    with _journal(server, state), caplog.at_level(logging.WARNING):
        result = await place(server)

    record = _record(f'{state} / the claim passes its grace in the cancel / {exit_}', dict(
        answer=_answer(result), sent=_sent(server, before), cancelled=_cancelled(server), working=_working(server)))
    assert record == whole
    # It is said, and only where it happened.
    said = 'is not cut down for the 40 reserved by earlier send(s) the broker never reported'
    assert (said in caplog.text) is (state != 'healthy')
    await _still_reserved_until_the_journal_writes_its_record(server, state)


@pytest.mark.asyncio
@pytest.mark.parametrize('state', STATES)
async def test_an_exit_let_on_is_not_cut_down_when_its_displaced_stop_fills_in_part(book, clock, state, caplog):
    """The claim held for want of its record from the start. A close of 50
    beside the operator's own stop of 60 is let on (the stop is displaced for
    it anyway and 50 fit beside the 40). While the stop is being cancelled 20
    of it fill: 80 are left. The tree before sends the 50; cut to what the 40
    leave, 40 went out."""
    server = book()
    await _claim(server, clock, stop_of='operator')
    before = len(server.placed)
    stop, = server.working_trades(_stock())

    def fill_in_part_then_cancel(order):
        stop.orderStatus.filled = 20
        stop.orderStatus.remaining = 40
        stop.orderStatus.status = 'Cancelled'
        server.inventory = 80
        server.order_tracker.on_trade(stop)
    server.client.ib.cancelOrder.side_effect = fill_in_part_then_cancel

    with _journal(server, state), caplog.at_level(logging.WARNING):
        result = await EXITS['close-50-beside-own-stop'][1](server)

    record = _record(f'{state} / the displaced stop fills 20 in the cancel / close-50-beside-own-stop', dict(
        answer=_answer(result), sent=_sent(server, before), cancelled=_cancelled(server), working=_working(server)))
    assert record == dict(answer=[True, ''], sent=[['SELL', 50.0, 'LMT']], cancelled=['own-stop'],
                          working=[['the-exit', 50.0]])
    assert ('SELL 50 is not cut down for the 40 reserved' in caplog.text) is (state != 'healthy')
    await _still_reserved_until_the_journal_writes_its_record(server, state)


async def _a_send_that_never_arrives(server, intent, quantity):
    acknowledged = server.client.subscribe_place_order.side_effect

    async def missing_receipt(contract, order):
        raise ConnectionError('simulated send outcome unavailable')
    server.client.subscribe_place_order.side_effect = missing_receipt
    result = await server.place_standalone_order(_stock(), 'SELL', quantity, 'STP', aux_price=8,
                                                 order_ref='server_capacity', client_intent_id=intent)
    server.client.subscribe_place_order.side_effect = acknowledged
    assert not result.is_success()


@pytest.mark.asyncio
@pytest.mark.parametrize('state', STATES)
async def test_only_the_shares_held_for_want_of_their_record_are_left_out_of_the_cut(book, clock, state):
    """What is NOT changed there: every other unconfirmed send still cuts the
    exit, as it does on the tree before. Long 120, the operator's stop of 60,
    the claim of 40 that passes its grace in the cancel, and a second send of
    10 that never arrived and is five seconds old then: 110 go out, in every
    journal state - not the 70 that both claims leave, and not the 120."""
    server = book(held=120)
    await _claim(server, clock, stop_of='operator', age=ALMOST - 4.5)
    await _a_send_that_never_arrives(server, 'young-send', 10)
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 50
    clock.now += 4.5
    before = len(server.placed)
    _the_cancel_takes_a_second(server, clock)

    with _journal(server, state):
        result = await server.place_expressive_order(_stock(), 'SELL', 120, LIMIT, client_intent_id='the-exit')

    record = _record(f'{state} / the claim passes its grace in the cancel / close beside a younger send', dict(
        answer=_answer(result), sent=_sent(server, before), cancelled=_cancelled(server), working=_working(server)))
    assert record == dict(answer=[True, ''], sent=[['SELL', 110.0, 'LMT']], cancelled=['own-stop'],
                          working=[['the-exit', 110.0]])


@pytest.mark.asyncio
@pytest.mark.parametrize('state', STATES)
async def test_a_claim_in_its_first_thirty_seconds_at_both_evaluations_still_cuts_the_exit(book, clock, state):
    """The neighbour the answer does not cover, kept: the claim is young when
    the exit meets it and still young after the cancel, so it is an
    unconfirmed send like any other and the close of 100 goes out as 60."""
    server = book()
    await _claim(server, clock, stop_of='operator', age=GRACE - 10)
    before = len(server.placed)
    _the_cancel_takes_a_second(server, clock)

    with _journal(server, state):
        result = await server.place_expressive_order(_stock(), 'SELL', 100, LIMIT, client_intent_id='the-exit')

    record = _record(f'{state} / the claim is young after the cancel too / close', dict(
        answer=_answer(result), sent=_sent(server, before), cancelled=_cancelled(server), working=_working(server)))
    assert record == dict(answer=[True, ''], sent=[['SELL', 60.0, 'LMT']], cancelled=['own-stop'],
                          working=[['the-exit', 60.0]])
