"""Exits behind a release that has no record: what reaches the broker.

Owner decision 17b (2026-12-13), its second sentence: "`reservations settle
--attest` accepted in memory while the journal is down". This file is the
differential of exits for that change: the same table of scenarios was run on
the tree before it and on the tree with it, and every cell is written down
here as the tree WITH the change answers it. Set ``MMR_D03_EXITS_OUT`` to a
path to have every cell's record written there as JSON (that is how the two
trees were compared).

The book: long 100 of one stock. One claim nothing at the broker will ever
settle:

* ``young`` - a protective SELL 40 this session reserved after its replay,
  whose send reported nothing, one second old: the server's own rule does not
  apply yet, and only the operator can release it;
* ``phantom`` - the same claim thirty seconds later, the journal well: the
  server retires it with its record;
* ``legacy`` - a claim from before reservations carried their instrument,
  under this client id, absent after the replay, the journal well: likewise.

and, for the young claim, the journal ``healthy``, unable to take a record
(``write-fails``) or unreachable (``unreachable``, the process's own census
answers).

Eight exits: the plain close of the whole position, a partial close that fits
beside the claim, a close of the whole position beside the operator's own
working stop, the reduction half of an order that crosses the position, a
strategy's close, a protective stop over the whole position, and two exits
that fit beside their owner's working stop of 60 but not beside that stop AND
the claim - one more exit of 40 from the operator, one more stop of 40 from a
strategy.

EQUAL ON BOTH TREES: every cell in which the operator does not act.
  * the claim retired with its record (phantom, legacy): every exit is sent
    whole and nothing is cancelled;
  * behind the young claim, whatever the journal does: the 40 stay reserved,
    and the reduction coordinator does what it does beside every unconfirmed
    send - an exit of exactly those shares is DEFERRED and names the claim; a
    larger one is sent for what is left (100 held, 40 reserved: 60); and an
    exit that no longer fits beside its owner's working stop has that stop
    cancelled to make room.

DIFFERENT, with the sentence that accepts it: the young claim, and the
operator settles it during the outage.
  Before: the settlement was refused ("a settlement must be durable" /
  "settlement not persisted") and every exit stayed behind the claim, as
  above. Now: the settlement is taken in memory, the exit is sent whole, and
  the owner's working stop that was cancelled to make room stays working.
  Accepted by: "`reservations settle --attest` accepted in memory while the
  journal is down".

Cancels. With the change, no working order is cancelled that the tree before
it leaves working. The two trees differ in the other direction only: in the
last two exits, after the operator's settlement, the tree before the change
cancels the owner's stop of 60 (the settlement was refused, so the claim
still reserves) and the tree with it cancels nothing.

NOT IN THIS TABLE, because the change does not touch it: a claim only its
absence would release (phantom, legacy) while the journal cannot record the
retirement. When this table was written both trees released it with no record
(BUG-38): the first sentence of decision 17b ("an automatic release needs its
audit row") had been built and withdrawn, because with such a claim counted
the coordinator cut a close of 100 down to 60 and cancelled the caller's own
working stop of 60 to place 40 more, where the tree before cancels nothing -
neither is a wait. The owner answered that on 2026-12-15 ("wait whole, cancel
nothing"): the phantom now stays reserved until its record is written and an
exit that does not fit beside it waits at full size with nothing cancelled -
tests/test_exits_beside_shares_held_for_want_of_a_record.py is that table.
The legacy claim is still released with no record.
"""
import contextlib
import json
import os
import time

import pytest

import trader.data.server_order_journal as journal_module
from review.test_review_order_contract import _coordinated_trader, _stock
from test_server_reduction_reservations import uncertain_stop
from trader.trading import trading_runtime

T0 = 1_800_000_000.0
GRACE = 30.0
CLIENT_ID = 7
LIMIT = {'order_type': 'LIMIT', 'limit_price': 9.5}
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


async def _claim(server, clock, kind, stop_of=None):
    """Leave the one claim on the books, with the process's census filled by
    an evaluation made while the claim was still plainly reserving. With
    ``stop_of`` that owner ('operator', or a strategy's name) also has a
    protective SELL 60 working."""
    if kind == 'legacy':
        if stop_of:
            await _own_stop(server, stop_of)
        journal = server.server_order_journal()
        journal.claim('legacy', 'old-payload', server.ib_account)
        journal.reserve_order('legacy', 17, CLIENT_ID)
        journal.finish('legacy', 'SUBMITTED')
        server._execution_history_ready = False
        with pytest.raises(RuntimeError, match='UNKNOWN'):
            await server.unobserved_reduction_quantity(_stock(), 'SELL')
        server._execution_history_ready = True
        server._execution_replay_completed_epoch = clock.now
        return 17
    server._execution_replay_completed_epoch = clock.now - 10
    sent = await uncertain_stop(server)
    clock.now += 1
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40
    if stop_of:
        await _own_stop(server, stop_of)    # 60 beside the 40 the young claim reserves
    if kind == 'phantom':
        clock.now += GRACE
    return sent.orderId


async def _own_stop(server, owner):
    named = {} if owner == 'operator' else {'order_ref': owner}
    stop = await server.place_standalone_order(_stock(), 'SELL', 60, 'STP', aux_price=8,
                                               client_intent_id='own-stop', **named)
    assert stop.is_success(), stop.error


# name: (the owner that already has a stop of 60 working, the exit)
EXITS = {
    'plain-close': (None, lambda server: server.place_expressive_order(
        _stock(), 'SELL', 100, LIMIT, client_intent_id='the-exit')),
    'partial-close': (None, lambda server: server.place_expressive_order(
        _stock(), 'SELL', 60, LIMIT, client_intent_id='the-exit')),
    'beside-own-stop': ('operator', lambda server: server.place_expressive_order(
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


def _record(name: str, record: dict) -> dict:
    _RECORDS[name] = record
    path = os.environ.get('MMR_D03_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
    return record


WHOLE = {
    'plain-close': dict(answer=[True, ''], sent=[['SELL', 100.0, 'LMT']], cancelled=[]),
    'partial-close': dict(answer=[True, ''], sent=[['SELL', 60.0, 'LMT']], cancelled=[]),
    'beside-own-stop': dict(answer=[True, ''], sent=[['SELL', 100.0, 'LMT']], cancelled=['own-stop']),
    # The opening half is refused in this harness on both trees (no risk gate: an open fails closed).
    'crossing': dict(answer=[False, 'PARTIAL'], sent=[['SELL', 100.0, 'LMT']], cancelled=[]),
    'strategy-close': dict(answer=[True, ''], sent=[['SELL', 100.0, 'MKT']], cancelled=[]),
    'protective-stop': dict(answer=[True, ''], sent=[['SELL', 100.0, 'STP']], cancelled=[]),
    # 60 working + 40 more = the 100 held: the owner's stop stays.
    'more-beside-own-stop': dict(answer=[True, ''], sent=[['SELL', 40.0, 'LMT']], cancelled=[]),
    'strategy-stop-beside-its-stop': dict(answer=[True, ''], sent=[['SELL', 40.0, 'STP']], cancelled=[]),
}
# 40 of the 100 stay reserved: an exit gets the 60 that are left, as beside any unconfirmed send,
# and one that no longer fits beside its owner's working stop displaces that stop.
BESIDE_40_RESERVED = {
    'plain-close': dict(answer=[True, ''], sent=[['SELL', 60.0, 'LMT']], cancelled=[]),
    'partial-close': WHOLE['partial-close'],
    'beside-own-stop': dict(answer=[True, ''], sent=[['SELL', 60.0, 'LMT']], cancelled=['own-stop']),
    'crossing': dict(answer=[False, 'PARTIAL'], sent=[['SELL', 60.0, 'LMT']], cancelled=[]),
    'strategy-close': dict(answer=[True, ''], sent=[['SELL', 60.0, 'MKT']], cancelled=[]),
    'protective-stop': dict(answer=[True, ''], sent=[['SELL', 60.0, 'STP']], cancelled=[]),
    'more-beside-own-stop': dict(answer=[True, ''], sent=[['SELL', 40.0, 'LMT']], cancelled=['own-stop']),
    'strategy-stop-beside-its-stop': dict(answer=[True, ''], sent=[['SELL', 40.0, 'STP']], cancelled=['own-stop']),
}

EXPECTED = {
    ('phantom', 'healthy'): WHOLE,
    ('legacy', 'healthy'): WHOLE,
    ('young', 'healthy'): BESIDE_40_RESERVED,
    ('young', 'write-fails'): BESIDE_40_RESERVED,
    ('young', 'unreachable'): BESIDE_40_RESERVED,
}


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', sorted(EXITS))
@pytest.mark.parametrize('claim, state', sorted(EXPECTED))
async def test_what_an_exit_sends_while_the_operator_has_not_acted(book, clock, claim, state, exit_):
    """Equal on the tree before the change and on the tree with it."""
    stop_of, place = EXITS[exit_]
    server = book()
    await _claim(server, clock, claim, stop_of=stop_of)
    before = len(server.placed)

    with _journal(server, state):
        result = await place(server)

    record = _record(f'{claim} / {state} / {exit_}', dict(
        answer=_answer(result), sent=_sent(server, before), cancelled=_cancelled(server)))
    assert record == EXPECTED[claim, state][exit_]


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', sorted(EXITS))
@pytest.mark.parametrize('state', ['write-fails', 'unreachable'])
async def test_after_the_operators_settlement_during_the_outage_the_exit_is_sent_whole(book, clock, state, exit_):
    """The release: before the change the settlement was refused for want of
    a durable write and the exit stayed behind the claim (BESIDE_40_RESERVED:
    cut to the 60 that were left, or the owner's own stop cancelled to make
    room). With it the exit is whole and the stop that fits stays working."""
    stop_of, place = EXITS[exit_]
    server = book()
    order_id = await _claim(server, clock, 'young', stop_of=stop_of)
    before = len(server.placed)

    with _journal(server, state):
        settled = await server.settle_order_reservation('uncertain-stop', CLIENT_ID, order_id, 'IB has no such order')
        result = await place(server)

    record = _record(f'young / {state} / operator settles / {exit_}', dict(
        settled=[settled['settled'], settled.get('durable')],
        answer=_answer(result), sent=_sent(server, before), cancelled=_cancelled(server)))
    assert record == dict(settled=[True, False], **WHOLE[exit_])


@pytest.mark.asyncio
@pytest.mark.parametrize('state', ['write-fails', 'unreachable'])
async def test_a_close_of_exactly_the_reserved_shares_waits_until_the_operator_settles(book, clock, state):
    """40 held, 40 reserved by the young claim: nothing is left to sell, and
    the close waits and names the claim - on both trees. The operator's
    settlement during the outage releases it; before the change that
    settlement was refused and the second close waited as the first did."""
    server = book(held=40)
    order_id = await _claim(server, clock, 'young')

    with _journal(server, state):
        waits = await server.place_expressive_order(_stock(), 'SELL', 40, LIMIT, client_intent_id='the-exit')
        nothing_yet = _sent(server)
        settled = await server.settle_order_reservation('uncertain-stop', CLIENT_ID, order_id, 'IB has no such order')
        result = await server.place_expressive_order(_stock(), 'SELL', 40, LIMIT, client_intent_id='the-exit-again')

    record = _record(f'young / {state} / the same shares', dict(
        first=_answer(waits), sent_first=nothing_yet, settled=[settled['settled'], settled.get('durable')],
        answer=_answer(result), sent=_sent(server), cancelled=_cancelled(server)))
    assert f'uncertain-stop/{CLIENT_ID}/{order_id} (40)' in waits.error and 'mmr reservations' in waits.error
    assert record == dict(first=[False, 'DEFERRED'], sent_first=[], settled=[True, False],
                          answer=[True, ''], sent=[['SELL', 40.0, 'LMT']], cancelled=[])
