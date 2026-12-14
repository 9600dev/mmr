"""The differential of exits for the ``never_sent`` statement (owner decision 18, the trader's half).

``Trader.execution_snapshot`` gained two reply keys and one read: beside an
in-memory claim row it now reads the durable row as well, which - like every
other journal read - sets the journal-outage flag when it fails and clears it
when it succeeds. Nothing an order path takes was changed, and nothing reads
the new keys. This file is the evidence that no exit is refused, delayed,
resized or cancelled by that: six exits, each asked after an intent-scoped
snapshot was taken in the state the change touches (an EARLIER exit of the
same account whose reservation went to the in-memory journal), with the
journal readable and with it unreachable at that moment.

    a plain close            the whole holding, the direct path
    a partial close          40 of 100, the direct path
    beside a working stop    the owner's own stop is working: cancelled, then the close
    the reduction of a flip  SELL 130 against 100 held: the reduction goes out first and whole
    a strategy's close       the executor's path, beside the strategy's own stop
    a deferred close resumed another owner's stop holds the shares; when it has
                             gone the SAME intent is asked again (the resume the
                             executor makes on ``retry_safe``) and goes out whole

``expected`` is what the tree BEFORE the change does (commit 2e816beb), taken
by running ``trace`` there; the same literals hold on the tree with it. The
trace is everything that reaches the broker (orders and cancels), every reply,
both journals, and ``retry_safe`` of every snapshot - byte for byte what the
close resume and the emergency retry read. The new keys are deliberately not in
it: they are held by ``tests/test_snapshot_never_sent.py``.
"""
import pytest

from in_memory_journal_world import HEALTHY, NO_EXIT_RESERVATION, UNREACHABLE, desk

EXITS = ['a plain close', 'a partial close', 'beside a working stop', 'the reduction of a flip',
         "a strategy's close", 'a deferred close resumed']
SNAPSHOT_TAKEN = [HEALTHY, UNREACHABLE]
EXIT = 'the-exit'


def _reply(result):
    return (result.is_success(), bool(getattr(result, 'not_submitted', False)),
            str(result.error or '').split(':')[0][:24])


def _rows(d, intent):
    durable = d.server.server_order_journal().get(intent)
    memory = d.memory.get(intent) if d.memory is not None else None
    return [None if row is None else (row['status'], len(row['orders'])) for row in (durable, memory)]


async def trace(exit_name, snapshot_taken):
    """Everything that left the process, and what the callers were told."""
    with desk({100: 100}) as d:
        told = {}
        await d.books_are_read()
        # An earlier exit whose reservation could only be made in memory, and
        # which the broker has since cancelled: its claim has an in-memory row.
        with d.storage(NO_EXIT_RESERVATION):
            told['earlier exit'] = _reply(await d.simple('SELL', 10, 'earlier-exit', owner='global'))
        d.broker_finishes_every_order()
        # The snapshot the change touches: asked for that intent.
        with d.storage(snapshot_taken):
            earlier = await d.server.execution_snapshot(intent_id='earlier-exit')
        told['earlier retry_safe'] = earlier['retry_safe']

        if exit_name == 'a plain close':
            told['exit'] = _reply(await d.simple('SELL', 100, EXIT, owner='global'))
        elif exit_name == 'a partial close':
            told['exit'] = _reply(await d.simple('SELL', 40, EXIT, owner='global'))
        elif exit_name == 'beside a working stop':
            told['stop'] = _reply(await d.standalone('SELL', 100, 'STP', 'the-stop', owner='global', aux_price=8.0))
            told['exit'] = _reply(await d.simple('SELL', 100, EXIT, owner='global'))
        elif exit_name == 'the reduction of a flip':
            told['exit'] = _reply(await d.expressive('SELL', 130, EXIT, owner='global'))
        elif exit_name == "a strategy's close":
            told['stop'] = _reply(await d.standalone('SELL', 100, 'STP', 'orb-stop', owner='orb_wds', aux_price=8.0))
            told['exit'] = _reply(await d.expressive('SELL', 100, EXIT, owner='orb_wds'))
        else:
            theirs = d.foreign_working_stop(100)
            told['exit'] = _reply(await d.expressive('SELL', 100, EXIT, owner='orb_wds'))
            with d.storage(snapshot_taken):
                told['deferred retry_safe'] = (await d.server.execution_snapshot(intent_id=EXIT))['retry_safe']
            theirs.orderStatus.status = 'Cancelled'
            d.server.order_tracker.on_trade(theirs)

        with d.storage(snapshot_taken):
            told['retry_safe, journal as it was'] = (await d.server.execution_snapshot(intent_id=EXIT))['retry_safe']
        told['retry_safe'] = (await d.server.execution_snapshot(intent_id=EXIT))['retry_safe']
        # The same intent asked again: the resume.
        if exit_name in ('a plain close', 'a partial close', 'beside a working stop'):
            again = await d.simple('SELL', 40 if exit_name == 'a partial close' else 100, EXIT, owner='global')
        elif exit_name == 'the reduction of a flip':
            again = await d.expressive('SELL', 130, EXIT, owner='global')
        else:
            again = await d.expressive('SELL', 100, EXIT, owner='orb_wds')
        told['asked again'] = _reply(again)

        return dict(sent=[(order['orderType'], action, size) for order, (action, size) in zip(d.orders, d.sent())],
                    cancels=list(d.cancels), told=told,
                    claims={intent: _rows(d, intent) for intent in ('earlier-exit', EXIT)},
                    in_memory=d.in_memory())


PLACED, SPENT = (True, False, ''), (False, False, 'UNKNOWN')
# retry_safe of the exit's own snapshots: asked with the journal as it was when
# the earlier snapshot was taken, then asked on a readable journal.
NOT_RETRY_SAFE = {'retry_safe, journal as it was': False, 'retry_safe': False}


def _expected(exit_orders, cancels, told, exit_claim):
    return dict(sent=[('MKT', 'SELL', 10.0)] + exit_orders, cancels=cancels,
                told={'earlier exit': PLACED, 'earlier retry_safe': False, **told},
                # the earlier exit: claimed durably, reserved (and finished) in memory
                claims={'earlier-exit': [('CLAIMED', 0), ('SUBMITTED', 1)], EXIT: [exit_claim, None]},
                in_memory=[(1, 'SELL', 10.0, 1)])


def expected(exit_name, snapshot_taken):
    if exit_name == 'a plain close':
        return _expected([('MKT', 'SELL', 100.0)], [],
                         {'exit': PLACED, **NOT_RETRY_SAFE, 'asked again': SPENT}, ('SUBMITTED', 1))
    if exit_name == 'a partial close':
        return _expected([('MKT', 'SELL', 40.0)], [],
                         {'exit': PLACED, **NOT_RETRY_SAFE, 'asked again': SPENT}, ('SUBMITTED', 1))
    if exit_name in ('beside a working stop', "a strategy's close"):
        # the owner's stop (order 2) is cancelled, then the close goes out whole
        return _expected([('STP', 'SELL', 100.0), ('MKT', 'SELL', 100.0)], [2],
                         {'stop': PLACED, 'exit': PLACED, **NOT_RETRY_SAFE, 'asked again': SPENT}, ('SUBMITTED', 1))
    if exit_name == 'the reduction of a flip':
        # the reduction first and whole, then the gated remainder
        return _expected([('MKT', 'SELL', 100.0), ('MKT', 'SELL', 30.0)], [],
                         {'exit': PLACED, **NOT_RETRY_SAFE, 'asked again': SPENT}, ('SUBMITTED', 2))
    # Deferred, then resumed under the same intent once the other owner's stop
    # has gone. retry_safe is True whenever the journal can be read, and False
    # while it cannot - as it was before the change.
    readable = snapshot_taken == HEALTHY
    return _expected([('MKT', 'SELL', 100.0)], [],
                     {'exit': (False, True, 'DEFERRED'), 'deferred retry_safe': readable,
                      'retry_safe, journal as it was': readable, 'retry_safe': True, 'asked again': PLACED},
                     ('SUBMITTED', 1))


@pytest.mark.asyncio
@pytest.mark.parametrize('snapshot_taken', SNAPSHOT_TAKEN, ids=['journal-readable', 'journal-unreachable'])
@pytest.mark.parametrize('exit_name', EXITS)
async def test_every_exit_reaches_the_broker_as_it_did_before_the_statement_existed(exit_name, snapshot_taken):
    assert await trace(exit_name, snapshot_taken) == expected(exit_name, snapshot_taken)


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_name', EXITS)
async def test_the_journal_being_unreachable_at_the_snapshot_changes_no_exit(exit_name):
    """The one read the change adds can fail. Whether it did is not visible in
    anything that leaves the process, in any reply to an order, or in either
    journal."""
    unreachable, readable = await trace(exit_name, UNREACHABLE), await trace(exit_name, HEALTHY)
    for one in (unreachable, readable):
        one['told'] = {what: said for what, said in one['told'].items() if 'retry_safe' not in what}
    assert unreachable == readable
