"""No exit is sent, held back, cut down or cancelled differently by what the
intent wrapper now ANSWERS (fix unit C12: BUG-188, BUG-181, BUG-185, BUG-179).

Five exits - a plain close, a partial close, an exit beside a working stop,
the closing part of an order through zero and a strategy's close - are sent
through the real stack (the review harness's coordinated Trader with its
journals, executioner and coordinator; for the strategy's close both real
services on one database: the real AutoExecutor, SDK, proposal store and
Trader), each in the very states the four repairs newly report:

  * the journal cannot say how the attempt ended (BUG-185);
  * the request was refused once and is sent again under its id (BUG-181);
  * the id is taken by another request whose order is working (BUG-179);
  * the request cannot be given a checksum (BUG-188).

What reaches the broker in each cell is stated in ``AT_THE_BROKER`` /
``STRATEGY_CLOSE``. The tables were recorded on the unit's base tree (a
scratch worktree of 078e8fa7, where the same file was run) and on its tip
with ``MMR_C12_EXIT_TRACE`` set: all 24 cells are the same on both, and so
are the three cells of a strategy's close beside its working stop under a
taken id that holds no order (the last test of this file). What
differs between the trees is what the caller is TOLD, which
``tests/test_intent_wrapper_answers.py`` pins.
"""
import asyncio
import json
import os

import pytest

from review.test_review_order_contract import _stock
from stale_state_support import Clock, executor_environment, native_stack
from test_intent_replay_rules import MARKET, _send, servers  # noqa: F401  (servers is a fixture)
from trader.objects import Action

UNSORTABLE = {1: 'a number for a key', 'order_type': 'MARKET'}

#: name -> (the order path, the size asked of a long 100, whether the caller's own stop is working)
EXITS = {
    'a plain close': ('simple', 100, False),
    'a partial close': ('expressive', 40, False),
    'an exit beside a working stop': ('expressive', 100, True),
    'the closing part of an order through zero': ('expressive', 130, False),
}
STATES = ('healthy', 'the journal cannot say how it ended', 'refused once and sent again',
          'the id is taken by a working order', 'the request cannot be given a checksum')


def _trace(key, value):
    path = os.environ.get('MMR_C12_EXIT_TRACE')
    if path:
        with open(path, 'a') as handle:
            handle.write(json.dumps([key, value]) + '\n')


def _at_the_broker(server):
    return [[trade.order.orderType, trade.order.action, float(trade.order.totalQuantity),
             trade.orderStatus.status] for trade in server.placed]


async def _attempt(sending):
    """A reply, or the exception the base tree answered with."""
    try:
        return await sending
    except Exception as raised:      # BUG-188 as found: a raw TypeError
        return raised


def _unreadable(server, path, quantity, intent):
    if path == 'expressive':
        return server.place_expressive_order(_stock(), 'SELL', quantity, UNSORTABLE, algo_name='orb_wds',
                                             client_intent_id=intent)
    return server._run_order_intent(
        'simple', intent, server._place_order_simple,
        (_stock(), 'SELL', None, quantity, UNSORTABLE, True, 0.0),
        dict(algo_name='orb_wds', debug=False, skip_risk_gate=False, approver_key='',
             allow_open=True, allow_overnight=False))


async def _run(server, name, state):
    path, quantity, beside_a_stop = EXITS[name]
    if beside_a_stop:
        assert (await _send(server, 'standalone', 'SELL', 100, 'the-stop')).is_success()
    if state == 'healthy':
        await _attempt(_send(server, path, 'SELL', quantity, 'the-exit'))
    elif state == 'the journal cannot say how it ended':
        journal = server.server_order_journal()
        read, finish = journal.get, journal.finish

        def unavailable(*args, **kwargs):
            raise OSError('database is locked')

        journal.get = journal.finish = unavailable
        try:
            await _attempt(_send(server, path, 'SELL', quantity, 'the-exit'))
        finally:
            journal.get, journal.finish = read, finish
    elif state == 'refused once and sent again':
        real = server.client.ib.client.getReqId
        server.client.ib.client.getReqId = lambda: -1           # no order number to be had: refused, nothing reserved
        try:
            await _attempt(_send(server, path, 'SELL', quantity, 'the-exit'))
        finally:
            server.client.ib.client.getReqId = real
        await _attempt(_send(server, path, 'SELL', quantity, 'the-exit'))        # the replay
        await _attempt(_send(server, path, 'SELL', quantity, 'the-exit-asked-afresh'))
    elif state == 'the id is taken by a working order':
        assert (await _send(server, path, 'SELL', 5, 'the-exit')).is_success()
        await _attempt(_send(server, path, 'SELL', quantity, 'the-exit'))
        await _attempt(_send(server, path, 'SELL', quantity, 'the-exit-asked-afresh'))
    else:
        await _attempt(_unreadable(server, path, quantity, 'the-exit'))
        await _attempt(_send(server, path, 'SELL', quantity, 'the-exit'))        # the same id, readable
    return _at_the_broker(server)


# What the broker holds after each cell: [order type, action, size, status].
_STOP = ['STP', 'SELL', 100.0, 'Submitted']
_STOP_CANCELLED = ['STP', 'SELL', 100.0, 'Cancelled']
AT_THE_BROKER = {
    'a plain close': {
        'healthy': [['MKT', 'SELL', 100.0, 'Submitted']],
        'the journal cannot say how it ended': [['MKT', 'SELL', 100.0, 'Submitted']],
        'refused once and sent again': [['MKT', 'SELL', 100.0, 'Submitted']],
        'the id is taken by a working order': [['MKT', 'SELL', 5.0, 'Cancelled'], ['MKT', 'SELL', 100.0, 'Submitted']],
        'the request cannot be given a checksum': [['MKT', 'SELL', 100.0, 'Submitted']],
    },
    'a partial close': {
        'healthy': [['MKT', 'SELL', 40.0, 'Submitted']],
        'the journal cannot say how it ended': [['MKT', 'SELL', 40.0, 'Submitted']],
        'refused once and sent again': [['MKT', 'SELL', 40.0, 'Submitted']],
        'the id is taken by a working order': [['MKT', 'SELL', 5.0, 'Submitted'], ['MKT', 'SELL', 40.0, 'Submitted']],
        'the request cannot be given a checksum': [['MKT', 'SELL', 40.0, 'Submitted']],
    },
    'an exit beside a working stop': {
        'healthy': [_STOP_CANCELLED, ['MKT', 'SELL', 100.0, 'Submitted']],
        'the journal cannot say how it ended': [_STOP_CANCELLED, ['MKT', 'SELL', 100.0, 'Submitted']],
        'refused once and sent again': [_STOP_CANCELLED, ['MKT', 'SELL', 100.0, 'Submitted']],
        'the id is taken by a working order': [_STOP_CANCELLED, ['MKT', 'SELL', 5.0, 'Cancelled'],
                                               ['MKT', 'SELL', 100.0, 'Submitted']],
        'the request cannot be given a checksum': [_STOP_CANCELLED, ['MKT', 'SELL', 100.0, 'Submitted']],
    },
    # With a risk gate that passes, the opening part (30) goes out as well; it is not this file's subject.
    'the closing part of an order through zero': {
        'healthy': [['MKT', 'SELL', 100.0, 'Submitted'], ['MKT', 'SELL', 30.0, 'Submitted']],
        'the journal cannot say how it ended': [['MKT', 'SELL', 100.0, 'Submitted'], ['MKT', 'SELL', 30.0, 'Submitted']],
        'refused once and sent again': [['MKT', 'SELL', 100.0, 'Submitted'], ['MKT', 'SELL', 30.0, 'Submitted']],
        'the id is taken by a working order': [['MKT', 'SELL', 5.0, 'Cancelled'], ['MKT', 'SELL', 100.0, 'Submitted'],
                                               ['MKT', 'SELL', 30.0, 'Submitted']],
        'the request cannot be given a checksum': [['MKT', 'SELL', 100.0, 'Submitted'],
                                                   ['MKT', 'SELL', 30.0, 'Submitted']],
    },
}


@pytest.mark.asyncio
@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('name', list(EXITS))
async def test_the_exit_reaches_the_broker_as_it_did(servers, name, state):
    server = servers(held=100)

    broker = await _run(server, name, state)

    _trace(f'{name} / {state}', broker)
    assert broker == AT_THE_BROKER[name][state]


# ---------------------------------------------------------------------------
# A strategy's close, through both real services.
# ---------------------------------------------------------------------------

@pytest.fixture
def clock(monkeypatch):
    clock = Clock()
    executor_environment(monkeypatch, clock, protective_pct='0')
    return clock


def _orders(ctx):
    return [[trade.order.action, trade.order.orderType, float(trade.order.totalQuantity),
             trade.order.orderRef.split('|')[0], trade.orderStatus.status] for trade in ctx.server.placed]


def _another_request_under_the_closes_id(ctx, *, with_an_order):
    """Just before the strategy's close reaches the trader, its request id is
    taken by another request: one whose SELL 1 is working (``with_an_order``),
    or one that ended refused with nothing reserved."""
    forward, taken = ctx.rpc.place_expressive_order, []

    def place_expressive_order(**kwargs):
        if kwargs.get('action') == 'SELL' and not taken:
            taken.append(kwargs['client_intent_id'])
            if with_an_order:
                other = asyncio.run(ctx.api.place_expressive_order(**dict(kwargs, quantity=1)))
                assert other.is_success(), other.error
            else:
                journal = ctx.server.server_order_journal()
                journal.claim(kwargs['client_intent_id'], 'the-checksum-of-another-request', ctx.server.ib_account)
                journal.finish(kwargs['client_intent_id'], 'REJECTED', 'ended with nothing reserved')
        return forward(**kwargs)

    ctx.rpc.place_expressive_order = place_expressive_order
    return taken


def _the_journal_cannot_say_how_the_close_ended(ctx):
    forward = ctx.rpc.place_expressive_order

    def place_expressive_order(**kwargs):
        if kwargs.get('action') != 'SELL':
            return forward(**kwargs)
        journal = ctx.server.server_order_journal()
        read, finish = journal.get, journal.finish

        def unavailable(*args, **kwargs):
            raise OSError('database is locked')

        journal.get = journal.finish = unavailable
        try:
            return forward(**kwargs)
        finally:
            journal.get, journal.finish = read, finish

    ctx.rpc.place_expressive_order = place_expressive_order


#: state -> what the broker holds after the strategy's SELL signal and six
#: management passes: [action, order type, size, owner, status].
_BOUGHT = ['BUY', 'MKT', 4.0, 'native_owner', 'Filled']
_SOLD = ['SELL', 'MKT', 4.0, 'native_owner', 'Submitted']
STRATEGY_CLOSE = {
    'healthy': [_BOUGHT, _SOLD],
    'the journal cannot say how it ended': [_BOUGHT, _SOLD],
    # The other request's SELL 1 is working under the close's id. The executor finds it at the
    # broker by that id and takes it for its close - on the base tree as on the tip (there the
    # trader's answer read 'intent ID reused ...', here it says to reconcile): no second close
    # goes out beside it on either tree.
    'the id is taken by a working order': [_BOUGHT, ['SELL', 'MKT', 1.0, 'native_owner', 'Submitted']],
    # Nothing is reserved under the taken id: a plain refusal, and the executor's next close sells.
    'the id is taken, nothing reserved': [_BOUGHT, _SOLD],
}


@pytest.mark.parametrize('state', ['healthy', 'the journal cannot say how it ended',
                                   'the id is taken by a working order', 'the id is taken, nothing reserved'])
def test_a_strategys_close_reaches_the_broker_as_it_did(tmp_path, monkeypatch, clock, state):
    ctx = native_stack(tmp_path, monkeypatch, held=100)
    try:
        executor = ctx.executor
        executor._process_signal(ctx.work(bar_ts=clock.bar))
        opening, = ctx.server.placed
        ctx.fill(opening)
        executor.manage_positions()
        if state == 'the journal cannot say how it ended':
            _the_journal_cannot_say_how_the_close_ended(ctx)
        elif state.startswith('the id is taken'):
            _another_request_under_the_closes_id(ctx, with_an_order=state == 'the id is taken by a working order')

        executor._process_signal(ctx.work(action=Action.SELL, bar_ts=clock.next_bar()))
        for _pass in range(6):
            executor.manage_positions()

        broker = _orders(ctx)
        closes = [(intent['status'], intent['payload'].get('error') or '')
                  for intent in executor.intents.all(kind='CLOSE')]
    finally:
        ctx.stop()

    _trace(f"a strategy's close / {state}", [broker, [status for status, _error in closes]])
    assert broker == STRATEGY_CLOSE[state], closes
    # ...and how the executor files its close: held against the order under its id where one
    # is reserved (never a clean refusal that frees a second close), retried where none is.
    assert [status for status, _error in closes] == (
        ['REJECTED', 'WORKING'] if state == 'the id is taken, nothing reserved' else ['WORKING']), closes
    if state == 'the id is taken by a working order':
        assert closes[0][1].startswith('UNKNOWN: intent auto-') and ' is already claimed; reconcile' in closes[0][1]


# ---------------------------------------------------------------------------
# A strategy's close whose id is taken by a claim that holds NO order, with the
# strategy's protective stop working (review of C12). The executor cancels its
# stop BEFORE it sends the close, so a close that is answered UNKNOWN here -
# with no order under the id to reconcile against - leaves the position held
# with no stop and no exit, for good. A plain refusal is retried on the next
# management pass. The cells were measured on the base tree 078e8fa7: stop
# cancelled, close filed REJECTED, SELL 4 on the next pass.
# ---------------------------------------------------------------------------

@pytest.fixture
def protected_clock(monkeypatch):
    clock = Clock()
    executor_environment(monkeypatch, clock)              # the protective stop at its default 8%
    return clock


def _the_closes_id_is_taken_with_no_order(ctx, state):
    forward, taken = ctx.rpc.place_expressive_order, []

    def place_expressive_order(**kwargs):
        if kwargs.get('action') != 'SELL' or taken:
            return forward(**kwargs)
        taken.append(kwargs['client_intent_id'])
        journal = ctx.server.server_order_journal()
        journal.claim(kwargs['client_intent_id'], 'the-checksum-of-another-request', ctx.server.ib_account)
        if state != 'claimed and never finished':
            journal.finish(kwargs['client_intent_id'],
                           'UNKNOWN' if state == 'ended unknown' else 'REJECTED', 'how it ended')
        if state != 'ended refused, and its record cannot be read once':
            return forward(**kwargs)
        read = journal.get

        def unavailable(*args, **kwargs):
            raise OSError('database is locked')

        journal.get = unavailable                          # one transient storage error
        try:
            return forward(**kwargs)
        finally:
            journal.get = read

    ctx.rpc.place_expressive_order = place_expressive_order
    return taken


@pytest.mark.parametrize('state', ['ended refused, and its record cannot be read once',
                                   'claimed and never finished', 'ended unknown'])
def test_a_strategys_close_under_a_taken_id_that_holds_no_order_is_retried_as_it_was(
        tmp_path, monkeypatch, protected_clock, state):
    clock = protected_clock
    ctx = native_stack(tmp_path, monkeypatch, held=100)
    try:
        executor = ctx.executor
        executor._process_signal(ctx.work(bar_ts=clock.bar))
        opening, = ctx.server.placed
        ctx.fill(opening)
        executor.manage_positions()
        assert [row[:3] for row in _orders(ctx)] == [['BUY', 'MKT', 4.0], ['SELL', 'STP', 4.0]]
        taken = _the_closes_id_is_taken_with_no_order(ctx, state)

        executor._process_signal(ctx.work(action=Action.SELL, bar_ts=clock.next_bar()))
        for _pass in range(4):
            executor.manage_positions()

        broker = _orders(ctx)
        closes = [(intent['status'], intent['payload'].get('error') or '')
                  for intent in executor.intents.all(kind='CLOSE')]
    finally:
        ctx.stop()

    _trace(f"a strategy's close beside its stop / {state}", [broker, [status for status, _error in closes]])
    assert len(taken) == 1
    assert broker == [_BOUGHT, ['SELL', 'STP', 4.0, 'native_owner', 'Cancelled'], _SOLD], closes
    assert [status for status, _error in closes] == ['REJECTED', 'WORKING'], closes
    assert closes[0][1] == 'intent ID reused with a different account or payload'
