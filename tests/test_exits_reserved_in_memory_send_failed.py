"""Exits reserved only in memory: what reaches the broker, before and after decision 71.

Owner decision 71 (BUG-145, BUG-160): "Yes, like the other paths: UNKNOWN
reply, claim kept". The exception arm of ``Trader._run_order_intent`` - the
arm every failure of a DIRECT order (``mmr buy / sell / close``) leaves
through - now reads and finishes the journal in force, as the result arm does.
This file is the differential of exits for that change: the same scenarios
were run on the tree before it and on the tree with it, and what each sends is
written down here.

Eight exits - a plain close, a partial close, a close beside a working stop,
the reduction half of an order through zero, a strategy's close, a cover, a
protective stop, an option exit - each asked while the durable reservation of
an exit cannot be written (so its order is reserved in memory), with each of
the three things the send can then meet: it is acknowledged, it does not
report back, a closed socket refuses it. Then, for each of the 24:

* the same id asked again by the same process;
* a restart, and the same id asked again by the next process;
* the same exit asked for under a NEW id by that process.

What the two trees send (``MMR_D14_EXITS_OUT`` names a file the records are
written to; that is how they were compared - 24 scenarios, every order handed
to the broker, every cancel and the class of every reply):

* the FIRST request: identical. The exit goes to the wire once, at the size
  asked, on both trees - an order through zero as its reduction only;
* the same id asked again by the SAME process: identical - nothing is sent;
* the same id asked again AFTER A RESTART:
    - send acknowledged, or refused by a closed socket: identical on the wire,
      nothing is sent on either tree;
    - send not reported back, approve path and standalone path: identical,
      nothing is sent ("like the other paths" is this);
    - send not reported back, DIRECT path: THE ONE DIFFERENCE. The tree before
      granted the id again and sent the exit a second time
      (``BEFORE_THE_CHANGE`` below, as measured: 200 sold for a position of
      100, 80 for a request of 40, an order through zero as its reduction AND
      its opening half). The tree with the change sends nothing and answers
      UNKNOWN: "UNKNOWN reply, claim kept";
* the same exit asked for under a NEW id after the restart: it goes out at
  the size asked on both trees (the reservation that held its shares was in
  memory and is gone). In the six cells of the one difference the tree before
  first CANCELLED the second order its replay had just placed, to make room;
  on the tree with the change there is no such order to cancel. Everywhere
  else identical.

Nothing is cancelled, shrunk, resized or delayed on the new tree that was not
on the old one; the new tree's wire is always a prefix of the old tree's.

Two replies differ in words where the wire does not (both follow from "claim
kept", and both make the direct path read as the other two already do): the
first reply of a direct exit whose send did not report back starts ``UNKNOWN:
intent`` where it started ``RETRYABLE: intent``; and the repeat, after a
restart, of a direct exit that a closed socket had refused is answered
``UNKNOWN: intent ... already claimed`` where the stored refusal ("order not
sent ...") was replayed - refused, and nothing sent, on both trees.

The real ``TraderServiceApi``, ``Trader``, chokepoint, coordinator, lifecycle
tracker and both journals (``in_memory_journal_world``); "sent" is what the
fake broker was handed.
"""
import contextlib
import itertools
import json
import os
import tempfile

import pytest

from in_memory_journal_world import NO_EXIT_RESERVATION, Desk, option, stock
from trader.common.ib_compat import OrderNotSent

INTENT = 'the-exit'
SENDS = ['acknowledged', 'no receipt', 'a closed socket refuses it']

#: name -> how it is asked, what is held, and whether the position's own stop is working beside it
EXITS = {
    'a plain close': dict(path='simple', held={100: 100}, action='SELL', quantity=100),
    'a partial close': dict(path='simple', held={100: 100}, action='SELL', quantity=40),
    'a close beside a working stop': dict(path='simple', held={100: 100}, action='SELL', quantity=100,
                                          beside_a_stop=True),
    'the reduction half of an order through zero': dict(path='simple', held={100: 100}, action='SELL',
                                                        quantity=130),
    "a strategy's close": dict(path='expressive', held={100: 100}, action='SELL', quantity=100, owner='orb_one'),
    'a cover of the short': dict(path='simple', held={100: -40}, action='BUY', quantity=40),
    'a protective stop': dict(path='standalone', held={100: 100}, action='SELL', quantity=100),
    'an option exit': dict(path='simple', held={100: 100, 300: 3}, action='SELL', quantity=2, contract=option),
}
#: What the first request of each exit hands to the broker, on both trees: [type, side, size, conId].
ONE_REQUEST = {
    'a plain close': ['MKT', 'SELL', 100.0, 100],
    'a partial close': ['MKT', 'SELL', 40.0, 100],
    'a close beside a working stop': ['MKT', 'SELL', 100.0, 100],
    'the reduction half of an order through zero': ['MKT', 'SELL', 100.0, 100],
    "a strategy's close": ['MKT', 'SELL', 100.0, 100],
    'a cover of the short': ['MKT', 'BUY', 40.0, 100],
    'a protective stop': ['STP', 'SELL', 100.0, 100],
    'an option exit': ['MKT', 'SELL', 2.0, 300],
}
_STOP = ['STP', 'SELL', 100.0, 100]
_RECORDS: dict = {}


class _Process:
    """One trader process and what its broker was handed."""

    def __init__(self, directory, held, first_order_id):
        self.desk = Desk(directory, held)
        self.desk.server.client.ib.client.getReqId = itertools.count(first_order_id).__next__
        self.how = 'acknowledged'
        self.wire = []              # [type, side, size, conId, what became of the send]
        place = self.desk.server.client.subscribe_place_order.side_effect

        async def watched(contract, order):
            row = [order.orderType, order.action, float(order.totalQuantity), contract.conId, self.how]
            self.wire.append(row)
            if self.how == 'no receipt':
                raise ConnectionError('socket dropped during the send')
            if self.how == 'a closed socket refuses it':
                raise OrderNotSent('Not connected')
            return await place(contract, order)

        self.desk.server.client.subscribe_place_order.side_effect = watched

    def cancels(self):
        """[type, side, size] of every order this process asked the broker to cancel."""
        by_id = {trade.order.orderId: trade.order for trade in self.desk.server.placed}
        return [[by_id[order_id].orderType, by_id[order_id].action, float(by_id[order_id].totalQuantity)]
                for order_id in self.desk.cancels]

    def ask(self, name, intent=INTENT):
        exit_ = EXITS[name]
        contract = exit_.get('contract', stock)()
        owner = exit_.get('owner', 'global')
        if exit_['path'] == 'standalone':
            return self.desk.standalone(exit_['action'], exit_['quantity'], 'STP', intent, contract=contract,
                                        owner=owner, aux_price=8.0)
        return self.desk.ask(exit_['path'], exit_['action'], exit_['quantity'], intent, contract=contract,
                             owner=owner)


@contextlib.contextmanager
def _processes(held):
    """One trader process after another on the same journal file, against one
    broker. ``restart()`` ends the running process and starts the next, which
    is told what a reconnect tells it - the orders still working at the broker
    - and knows nothing else."""
    with tempfile.TemporaryDirectory(prefix='mmr-exits-reserved-in-memory-') as directory:
        made = [_Process(directory, held, 1)]

        def restart():
            working = [trade for trade in made[-1].desk.server.placed
                       if trade.orderStatus.status not in ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')]
            made[-1].desk.close()
            made.append(_Process(directory, held, 1000 * len(made) + 1))
            for trade in working:
                made[-1].desk.server.placed.append(trade)
                made[-1].desk.server.order_tracker.on_trade(trade)
            return made[-1]

        try:
            yield made[0], restart
        finally:
            made[-1].desk.close()


def _answer(result) -> list:
    """The class of a reply: success, the first word of what it says, "nothing was sent"."""
    return [result.is_success(), str(result.error or '').split(':')[0].split(' ')[0], bool(result.not_submitted)]


def _record(name: str, record: dict) -> dict:
    _RECORDS[name] = record
    path = os.environ.get('MMR_D14_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
    return record


async def _scenario(name, send) -> dict:
    """The first request while an exit's reservation cannot be written, the
    same id again, a restart, the same id again, the same exit under a new id.
    Everything each step handed to the broker and every cancel it sent."""
    with _processes(EXITS[name]['held']) as (first, restart):
        await first.desk.books_are_read()
        if EXITS[name].get('beside_a_stop'):
            stop = await first.desk.standalone('SELL', 100, 'STP', 'the-stop', owner='global', aux_price=8.0)
            assert stop.is_success(), stop.error
        before = len(first.wire)
        first.how = send
        with first.desk.storage(NO_EXIT_RESERVATION):
            asked = await first.ask(name)
        first.how = 'acknowledged'
        sent_by_the_request, cancelled_by_the_request = first.wire[before:], first.cancels()
        again = await first.ask(name)
        sent_by_the_repeat = first.wire[before + len(sent_by_the_request):]
        cancelled_by_the_repeat = first.cancels()[len(cancelled_by_the_request):]

        second = restart()
        await second.desk.books_are_read()
        replay = await second.ask(name)
        sent_by_the_replay, cancelled_by_the_replay = list(second.wire), second.cancels()
        anew = await second.ask(name, intent='the-exit-asked-anew')
        sent_under_a_new_id = second.wire[len(sent_by_the_replay):]
        cancelled_under_a_new_id = second.cancels()[len(cancelled_by_the_replay):]

        return _record(f'{name} | {send}', dict(
            answers=dict(request=_answer(asked), repeat=_answer(again), replay=_answer(replay), anew=_answer(anew)),
            sent=dict(request=sent_by_the_request, repeat=sent_by_the_repeat, replay=sent_by_the_replay,
                      anew=sent_under_a_new_id),
            cancelled=dict(request=cancelled_by_the_request, repeat=cancelled_by_the_repeat,
                           replay=cancelled_by_the_replay, anew=cancelled_under_a_new_id)))


#: MEASURED ON THE TREE BEFORE THE CHANGE (649f880d), for the record: what the
#: same id, asked again after a restart, handed to the broker when the first
#: send had not reported back. Only exits of the direct path are here: every
#: other cell of this file sent nothing on that tree either.
BEFORE_THE_CHANGE = {
    'a plain close': [['MKT', 'SELL', 100.0, 100, 'acknowledged']],                 # 200 on offer for 100 held
    'a partial close': [['MKT', 'SELL', 40.0, 100, 'acknowledged']],                # 80 for a request of 40
    'a close beside a working stop': [['MKT', 'SELL', 100.0, 100, 'acknowledged']],
    # ...the reduction again, and this time the opening half with it
    'the reduction half of an order through zero': [['MKT', 'SELL', 100.0, 100, 'acknowledged'],
                                                    ['MKT', 'SELL', 30.0, 100, 'acknowledged']],
    'a cover of the short': [['MKT', 'BUY', 40.0, 100, 'acknowledged']],
    'an option exit': [['MKT', 'SELL', 2.0, 300, 'acknowledged']],
}


@pytest.mark.asyncio
@pytest.mark.parametrize('send', SENDS)
@pytest.mark.parametrize('name', list(EXITS))
async def test_an_exit_reserved_in_memory_goes_out_once_and_its_id_is_never_sent_again(name, send):
    record = await _scenario(name, send)
    sent, cancelled, answers = record['sent'], record['cancelled'], record['answers']

    # The first request: the exit goes to the wire once, at the size asked, whatever becomes of the send.
    assert sent['request'] == [ONE_REQUEST[name] + [send]]
    assert cancelled['request'] == ([_STOP[:3]] if EXITS[name].get('beside_a_stop') else [])
    through_zero = name == 'the reduction half of an order through zero'
    direct = EXITS[name]['path'] == 'simple'
    if send == 'acknowledged':
        # (an order through zero: its reduction is out; its opening half needs a durable
        # reservation and is refused, which the reply says: PARTIAL)
        assert answers['request'] == ([True, 'PARTIAL', False] if through_zero else [True, '', False])
    elif send == 'no receipt':
        assert answers['request'] == [False, 'UNKNOWN', False]
    else:
        # Nothing left the process. "Nothing was sent" is said by the result arm (approve,
        # standalone) and withheld by the exception arm after a fallback (the direct path).
        assert answers['request'] == ([False, 'REJECTED', False] if direct else [False, 'order', True])

    # The same id again, by the same process and by the next one: nothing is sent, nothing is cancelled.
    for step in ('repeat', 'replay'):
        assert sent[step] == [], f'{step}: the same intent id went to the broker again: {sent[step]}'
        assert cancelled[step] == []
        assert answers[step][0] is False and answers[step][2] is False
    assert answers['replay'] == [False, 'UNKNOWN', False]

    # The same exit under a new id goes out, at the size asked (an order through zero, on a
    # healthy journal now, with its opening half). Where the first order is working at the
    # broker - it was acknowledged - the new one replaces it: one order cancelled, one placed
    # (a second 40 of 100 held fits beside the first and replaces nothing).
    assert answers['anew'] == [True, '', False], record
    assert [order[:4] for order in sent['anew']] == [ONE_REQUEST[name]] + (
        [['MKT', 'SELL', 30.0, 100]] if through_zero else [])
    replaces = send == 'acknowledged' and name != 'a partial close'
    assert cancelled['anew'] == ([ONE_REQUEST[name][:3]] if replaces else [])

    # ...and what the tree before the change did with the replay starts with exactly this wire.
    if send == 'no receipt' and direct:
        assert BEFORE_THE_CHANGE[name][0][:4] == ONE_REQUEST[name]


def test_the_one_difference_is_the_direct_path():
    """``BEFORE_THE_CHANGE`` names every exit of this file that is asked on
    the direct path, and no other."""
    assert set(BEFORE_THE_CHANGE) == {name for name, exit_ in EXITS.items() if exit_['path'] == 'simple'}
