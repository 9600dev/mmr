"""Exits behind a release that has no record: what reaches the broker.

Owner decision 17b (2026-12-13): "an automatic release needs its audit row;
`reservations settle --attest` accepted in memory while the journal is down"
(the question behind it: "An automatic release needs its audit row: when the
row cannot be written the shares stay reserved"). This file is the
differential of exits for that change: the same table of scenarios was run on
the tree before it and on the tree with it, and every cell is written down
here as the tree WITH the change answers it. Set ``MMR_D03_EXITS_OUT`` to a
path to have every cell's record written there as JSON (that is how the two
trees were compared).

The book: long 100 of one stock. One claim nothing at the broker will ever
settle:

* ``phantom`` - a protective SELL 40 this session reserved after its replay,
  whose send reported nothing and which nothing has seen for thirty seconds:
  the server's own rule says it never happened;
* ``young`` - the same claim one second old: only the operator can release it;
* ``legacy`` - a claim from before reservations carried their instrument,
  under this client id, absent after the replay.

and the journal ``healthy``, unable to take the record (``write-fails``) or
unreachable (``unreachable``, the process's own census answers).

Six exits: the plain close of the whole position, a partial close that fits
beside the claim, a close beside the operator's own working stop, the
reduction half of an order that crosses the position, a strategy's close, and
a protective stop over the whole position.

EQUAL ON BOTH TREES
  * every exit with the journal healthy (the claim is retired with its record
    and the exit is sent whole);
  * every exit that fits beside a claim that says what it reserves (the
    partial close beside the phantom or the young claim);
  * every exit behind the young claim until the operator acts.

DIFFERENT, each with the sentence that accepts it
  1. phantom or legacy claim, record cannot be written, exit of shares the
     claim reserves. Before: the claim was left out of the capacity sum (the
     phantom) or released in memory (the legacy claim) with no record, and the
     exit was sent whole. Now the shares stay reserved, and the reduction
     coordinator treats them as it treats every unconfirmed send: an exit of
     exactly those shares is DEFERRED and names the claim; an exit larger than
     what is left unreserved is sent for what is left (100 held, 40 reserved:
     60); a legacy claim, which names no instrument, defers every reduction
     of the account (UNKNOWN, nothing sent, nothing cancelled - the partial
     close and the stop included) as it does before the replay. Accepted by:
     "an automatic release needs its audit row" / "when the row cannot be
     written the shares stay reserved".
  2. young claim, the operator settles during the outage. Before: refused
     ("a settlement must be durable" / "settlement not persisted") and the
     exit stayed behind the claim. Now: taken in memory, and the exit is sent
     whole. Accepted by: "`reservations settle --attest` accepted in memory
     while the journal is down".

In no cell, on either tree, is a working order cancelled that the other tree
leaves working: the only cancel is the operator's own stop making room for the
operator's own close (scenario ``beside-own-stop``), on both.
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


async def _claim(server, clock, kind, beside_own_stop=False):
    """Leave the one claim on the books, with the process's census filled by
    an evaluation made while the claim was still plainly reserving. With
    ``beside_own_stop`` the operator also has a protective SELL 60 working."""
    if kind == 'legacy':
        if beside_own_stop:
            await _own_stop(server)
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
    if beside_own_stop:
        await _own_stop(server)             # 60 beside the 40 the young claim reserves
    if kind == 'phantom':
        clock.now += GRACE
    return sent.orderId


async def _own_stop(server):
    stop = await server.place_standalone_order(_stock(), 'SELL', 60, 'STP', aux_price=8,
                                               client_intent_id='own-stop')
    assert stop.is_success(), stop.error


EXITS = {
    'plain-close': lambda server: server.place_expressive_order(
        _stock(), 'SELL', 100, LIMIT, client_intent_id='the-exit'),
    'partial-close': lambda server: server.place_expressive_order(
        _stock(), 'SELL', 60, LIMIT, client_intent_id='the-exit'),
    'beside-own-stop': lambda server: server.place_expressive_order(
        _stock(), 'SELL', 100, LIMIT, client_intent_id='the-exit'),
    'crossing': lambda server: server.place_expressive_order(
        _stock(), 'SELL', 150, LIMIT, client_intent_id='the-exit'),
    'strategy-close': lambda server: server.place_expressive_order(
        _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb', client_intent_id='orb:close:1'),
    'protective-stop': lambda server: server.place_standalone_order(
        _stock(), 'SELL', 100, 'STP', aux_price=8, order_ref='orb', client_intent_id='orb:stop:1'),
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
}
# 40 of the 100 stay reserved: an exit gets the 60 that are left, as beside any unconfirmed send.
BESIDE_40_RESERVED = {
    'plain-close': dict(answer=[True, ''], sent=[['SELL', 60.0, 'LMT']], cancelled=[]),
    'partial-close': WHOLE['partial-close'],
    'beside-own-stop': dict(answer=[True, ''], sent=[['SELL', 60.0, 'LMT']], cancelled=['own-stop']),
    'crossing': dict(answer=[False, 'PARTIAL'], sent=[['SELL', 60.0, 'LMT']], cancelled=[]),
    'strategy-close': dict(answer=[True, ''], sent=[['SELL', 60.0, 'MKT']], cancelled=[]),
    'protective-stop': dict(answer=[True, ''], sent=[['SELL', 60.0, 'STP']], cancelled=[]),
}
# A claim that names no instrument defers every reduction, as before the replay.
BEHIND_AN_UNSCOPED_CLAIM = {exit_: dict(answer=[False, 'UNKNOWN'], sent=[], cancelled=[]) for exit_ in EXITS}

EXPECTED = {
    ('phantom', 'healthy'): WHOLE,
    ('legacy', 'healthy'): WHOLE,
    ('phantom', 'write-fails'): BESIDE_40_RESERVED,
    ('phantom', 'unreachable'): BESIDE_40_RESERVED,
    ('legacy', 'write-fails'): BEHIND_AN_UNSCOPED_CLAIM,
    ('legacy', 'unreachable'): BEHIND_AN_UNSCOPED_CLAIM,
    ('young', 'healthy'): BESIDE_40_RESERVED,
    ('young', 'write-fails'): BESIDE_40_RESERVED,
    ('young', 'unreachable'): BESIDE_40_RESERVED,
}


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', sorted(EXITS))
@pytest.mark.parametrize('claim, state', sorted(EXPECTED))
async def test_what_an_exit_sends_behind_a_claim_only_its_absence_would_release(book, clock, claim, state, exit_):
    server = book()
    await _claim(server, clock, claim, beside_own_stop=exit_ == 'beside-own-stop')
    before = len(server.placed)

    with _journal(server, state):
        result = await EXITS[exit_](server)

    record = _record(f'{claim} / {state} / {exit_}', dict(
        answer=_answer(result), sent=_sent(server, before), cancelled=_cancelled(server)))
    assert record == EXPECTED[claim, state][exit_]


@pytest.mark.asyncio
@pytest.mark.parametrize('state', ['write-fails', 'unreachable'])
@pytest.mark.parametrize('claim', ['phantom', 'legacy'])
async def test_an_exit_of_exactly_the_reserved_shares_waits_and_names_the_claim(book, clock, claim, state):
    """40 held, 40 reserved by a claim whose retirement cannot be recorded:
    nothing is left to sell. Before the change this close was sent."""
    server = book(held=40)
    order_id = await _claim(server, clock, claim)

    with _journal(server, state):
        result = await server.place_expressive_order(_stock(), 'SELL', 40, LIMIT, client_intent_id='the-exit')

    record = _record(f'{claim} / {state} / the same shares', dict(
        answer=_answer(result), sent=_sent(server), cancelled=_cancelled(server)))
    waits = 'DEFERRED' if claim == 'phantom' else 'UNKNOWN'
    assert record == dict(answer=[False, waits], sent=[], cancelled=[])
    assert (f'uncertain-stop/{CLIENT_ID}/{order_id} (40)' if claim == 'phantom' else 'intent legacy') in result.error
    assert 'mmr reservations' in result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', sorted(EXITS))
@pytest.mark.parametrize('state', ['write-fails', 'unreachable'])
async def test_after_the_operators_settlement_during_the_outage_the_exit_is_sent_whole(book, clock, state, exit_):
    """The release: before the change the settlement was refused for want of
    a durable write and the exit stayed behind the claim."""
    server = book()
    order_id = await _claim(server, clock, 'young', beside_own_stop=exit_ == 'beside-own-stop')
    before = len(server.placed)

    with _journal(server, state):
        settled = await server.settle_order_reservation('uncertain-stop', CLIENT_ID, order_id, 'IB has no such order')
        result = await EXITS[exit_](server)

    record = _record(f'young / {state} / operator settles / {exit_}', dict(
        settled=[settled['settled'], settled.get('durable')],
        answer=_answer(result), sent=_sent(server, before), cancelled=_cancelled(server)))
    assert record == dict(settled=[True, False], **WHOLE[exit_])
