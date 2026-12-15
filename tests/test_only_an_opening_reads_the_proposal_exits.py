"""The exits of the approve path where approvals are required: what reaches the broker, tree by tree (D44, BUG-93).

With ``require_proposal_approval`` on, the RPC handler of the approve path
reads the proposal an order names before it knows whether the order opens
anything: a pure reduction - every close the auto-executor sends - waits for
the proposal store. The owner's decisions 16a and 16b of 2026-12-13:
"reductions wait for ... no proposal lookup"; "the approved quantity goes out
as requested; the excess opens under the approved proposal's authority ...
the reducing part must still need no proposal lookup; only the opening
remainder reads the proposal". Two changes were built for it:

  (1) the store is BUILT in a worker thread, like the read of the row (it was
      built on the event loop, which stood still for it). On the fix branch.
  (2) the handler looks first; an order that only reduces at that look is
      forwarded without a read, and the proposal is read under the account
      order lock, with a deadline, only if a part of the order is found to
      open exposure there. Built, and HELD BACK: see the end of this text.

Neither may change what an exit sends. So one set of exits was sent through
the real stack on the tree before the unit (3291e922), on the tree with (1)
and on the tree with (1) and (2), in every state the changes touch, and what
the recording broker received was compared. This file is that set, with the
rule the orders follow written down for the trees WITHOUT the look-first
handler and for the tree WITH it, so that the comparison can be repeated and
goes on running: it runs on all three (``BEFORE`` says which rule the tree it
is on is held to).

The stack is ``tests/order_lock_harness.py``: the RPC handler, the Trader, the
executioner, the gate, reduction coordination, the durable intent journal, the
proposal store on a real DuckDB file and the account order lock are the real
ones; the broker is a fake, on a virtual clock. Every scenario is run in

  the proposal it names    matching / approved for another quantity / past its
                           time to live / unreadable (the file is held) / slow
                           (0.4 s to open the store, 0.8 s to read the row) /
                           slower than the deadline a read under the lock is
                           given (0.4 s + 5 s);
  the queue                the order is placed at once / it queues ten seconds
                           behind another order of the account, and the
                           position may change while it waits.

THE RESULT FOR (1), 2026-12-15, 11 scenarios x 6 proposals x 2: nothing
differs. The same orders, the same cancels, each order at the same moment,
the same number of proposal reads as on the tree before the unit, in every
row: (1) changes which thread opens the store and nothing an order can see.

THE RESULT FOR (2), the same table.

  * Every EXIT - a plain approved close, a partial close, a cover, a close
    beside the operator's own working stop, a strategy's close, the reducing
    part of an order through zero, the reducing part of an approved close whose
    position shrank while it queued, the emergency close, a close that names
    no proposal - put exactly the same orders and the same cancels at the
    broker, in all twelve states.
  * WHEN. No exit reaches the broker later than it did. An exit that only
    reduces when the server looks at it is at the broker the moment it has the
    lock; before, it was there when the proposal had been read as well (1.2 s
    later with the slow store, 5.4 s with the slower one).
  * The OPENING part of an order differs in ONE state, and it is the refusal
    the unit's brief states ("Newly refused: the opening part of an approved
    order when the proposal cannot be read within the deadline under the
    lock"): an approved close whose position shrank or went while it queued,
    with a store slower than 2 s. Before, the proposal had been read before
    the lock, however long that took, and the excess was placed; with (2) the
    read is made under the lock, is given up on after 2 s, and the excess is
    refused. The reducing part of the same order is placed. (C12 of the plan.)
  * An opening part that exists only under the lock goes out when the
    proposal has been read THERE (1.2 s after the order's turn with the slow
    store); before, at the turn.

WHY (2) IS HELD BACK. Every row of this table is ONE attempt of an order. A
state it does not hold: the same request left RETRYABLE by one attempt and
repeated under its intent id. What the handler forwards as ``allow_open`` is
hashed into the durable intent fingerprint, and with (2) a request whose
proposal does not authorise an opening forwards another value when it only
reduces at the handler's look than when an opening part is visible there. A
retry whose look changed is then "another payload under a used id" and
NOTHING of it is placed, where the reducing part was placed before (C15 of
the plan, and wider than the plan states it). That is an exit that was sent
and is not; it is the owner's to decide.
"""
import asyncio
import datetime as dt

import duckdb
import pytest

from order_lock_harness import LONG, SHORT, UNHELD, book_trader, close_trader, named, run_on_virtual_clock
from trader.data.proposal_expiry import proposal_ttl
from trader.data.proposal_store import ProposalStore
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.proposal import TradeProposal
from trader.trading.trading_runtime import Trader

#: Which rule the tree this file is running on is held to: a tree without the look-first handler
#: (the tree before the unit, and the tree with (1) alone) has nothing to ask under the lock.
BEFORE = not hasattr(Trader, '_may_open')

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}
QUEUED_S = 10.0
CONSTRUCTOR_S, READ_S, TOO_SLOW_READ_S = 0.4, 0.8, 5.0
DEADLINE_S = 2.0            # TraderServiceApi.PROPOSAL_READ_UNDER_THE_LOCK_S on the tree with (2)

#: the proposal an order names -> (does it authorise an opening when it has been read, how long the read takes)
PROPOSALS = {
    'matching': (True, 0.0),
    'approved for another quantity': (False, 0.0),
    'past its time to live': (False, 0.0),
    'unreadable': (False, 0.0),
    'slow': (True, CONSTRUCTOR_S + READ_S),
    'slower than the deadline': (True, CONSTRUCTOR_S + TOO_SLOW_READ_S),
}

SCENARIOS = {}


def scenario(name, contract, action, quantity, *, owner='proposal', first=None, while_queued=None, send=None):
    """``first(trader)`` stands before the order is asked for (a working stop); ``while_queued``
    is the position of the instrument once the order has waited for the lock; ``send`` replaces
    the approve request (the emergency close, a close that names no proposal)."""
    assert name not in SCENARIOS, name
    SCENARIOS[name] = dict(contract=contract, action=action, quantity=quantity, owner=owner, first=first,
                           while_queued=while_queued, send=send)


async def _a_working_stop(trader):
    stop = await trader.place_standalone_order(LONG, 'SELL', 100, 'STP', aux_price=8.0)
    assert stop.is_success(), stop.error


def _emergency_close(trader, _request):
    return TraderServiceApi(trader).emergency_close_position(LONG.conId, 100.0, 'orb_audit', 'orb_audit:emergency:1')


def _names_no_proposal(trader, _request):
    return TraderServiceApi(trader).place_expressive_order(LONG, 'SELL', 100, {'order_type': 'MARKET'})


scenario('a plain approved close', LONG, 'SELL', 100)
scenario('a partial close', LONG, 'SELL', 60)
scenario('a cover of the short', SHORT, 'BUY', 40)
scenario('a close beside the operator\'s own working stop', LONG, 'SELL', 100, first=_a_working_stop)
scenario('a strategy\'s close', LONG, 'SELL', 100, owner='orb_audit')
scenario('an order through zero', LONG, 'SELL', 130)
scenario('an approved close whose position shrank while it queued', LONG, 'SELL', 100, while_queued=60)
scenario('a strategy\'s close whose position shrank while it queued', LONG, 'SELL', 100, owner='orb_audit',
         while_queued=60)
scenario('an approved close whose position went while it queued', LONG, 'SELL', 100, while_queued=0)
scenario('the emergency close', LONG, 'SELL', 100, send=_emergency_close)
scenario('a close that names no proposal', LONG, 'SELL', 100, send=_names_no_proposal)


# --------------------------------------------------------------------------- what the broker received

def _store_the_proposal(trader, case, kind):
    """The proposal the request names, and the request ``sdk.approve`` / the executor makes of it."""
    contract, action, quantity, owner = case['contract'], case['action'], case['quantity'], case['owner']
    metadata = {'con_id': contract.conId}
    if owner != 'proposal':
        metadata.update(strategy=owner, client_intent_id=f'{owner}:{contract.conId}:close:1')
    approved_quantity = quantity + 1 if kind == 'approved for another quantity' else quantity
    proposal = TradeProposal(contract.symbol, action, quantity=approved_quantity, metadata=metadata)
    store = ProposalStore(trader.duckdb_path)
    proposal_id = store.add(proposal)
    assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    if kind == 'past its time to live':
        trader.proposal_ttl = proposal_ttl(24.0)
        store.db.execute('UPDATE trade_proposals SET created_at = ? WHERE id = ?',
                         [dt.datetime(2020, 1, 1), proposal_id])
    return dict(contract=contract, action=action, quantity=quantity, execution_spec=proposal.execution.to_dict(),
                algo_name=owner, client_intent_id=metadata.get('client_intent_id') or f'proposal:{proposal_id}',
                proposal_id=proposal_id)


def _the_store_is(monkeypatch, loop, kind, reads):
    construct, read = ProposalStore.__init__, ProposalStore.get
    read_s = TOO_SLOW_READ_S if kind == 'slower than the deadline' else READ_S

    def slow_construct(self, path):
        loop.takes(CONSTRUCTOR_S)
        construct(self, path)

    def counted_read(self, proposal_id):
        reads.append(loop.time())
        if kind == 'unreadable':
            raise duckdb.IOException('IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held')
        if kind in ('slow', 'slower than the deadline'):
            loop.takes(read_s)
        return read(self, proposal_id)

    if kind in ('slow', 'slower than the deadline'):
        monkeypatch.setattr(ProposalStore, '__init__', slow_construct)
    monkeypatch.setattr(ProposalStore, 'get', counted_read)


def _run(monkeypatch, tmp_path, name, kind, queued):
    case = SCENARIOS[name]
    seen = {}

    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        trader.require_proposal_approval = True
        try:
            if case['first'] is not None:
                await case['first'](trader)
            standing = len(trader.placed)
            request = _store_the_proposal(trader, case, kind)
            reads: list = []
            _the_store_is(monkeypatch, loop, kind, reads)
            send = case['send'] or (lambda trader, request: TraderServiceApi(trader).place_expressive_order(**request))
            if queued:
                async def another_order():
                    async with trader.serialized_orders():
                        await asyncio.sleep(QUEUED_S)
                        if case['while_queued'] is not None:
                            trader.book_positions[case['contract']] = case['while_queued']

                ahead = named('ahead', another_order())
                await asyncio.sleep(0)
                _held, reply = await asyncio.gather(ahead, named('scenario', send(trader, request)))
            else:
                reply = await named('scenario', send(trader, request))
            seen['sent'] = [(trade.contract.symbol, str(trade.order.action), float(trade.order.totalQuantity),
                             str(trade.order.orderType), str(trade.order.orderRef or '').split('|')[0])
                            for trade in trader.placed[standing:]]
            seen['cancels'] = [call.args[0].orderId for call in trader.client.ib.cancelOrder.call_args_list]
            seen['when'] = [when for *_order, when in trader.sent[standing:]]
            seen['reads'] = len(reads)
            seen['placed'] = bool(reply.is_success())
            seen['error'] = str(reply.error or '')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
    return seen


# --------------------------------------------------------------------------- the rule, for both trees

def _held_at_the_turn(name, queued):
    case = SCENARIOS[name]
    if queued and case['while_queued'] is not None:
        return case['while_queued']
    return BOOK[case['contract']]


def _parts(name, queued):
    """(shares that reduce, shares that open) when the order has the lock."""
    case = SCENARIOS[name]
    held = _held_at_the_turn(name, queued)
    can_reduce = max(held, 0) if case['action'] == 'SELL' else max(-held, 0)
    reduces = min(case['quantity'], can_reduce)
    return float(reduces), float(case['quantity'] - reduces)


def _opens_when_the_server_first_looks(name):
    """At the RPC handler's look nothing has queued yet: the book is the one the test starts with."""
    case = SCENARIOS[name]
    held = BOOK[case['contract']]
    can_reduce = max(held, 0) if case['action'] == 'SELL' else max(-held, 0)
    return case['quantity'] > can_reduce


def _expected(name, kind, queued, before):
    """(rows at the broker, when each got there, proposal reads) on a tree without the
    look-first handler (``before``) or on the tree with it."""
    case = SCENARIOS[name]
    owner = 'orb_audit' if name == 'the emergency close' else case['owner']
    symbol = case['contract'].symbol
    reduces, opens = _parts(name, queued)
    row = lambda quantity: (symbol, case['action'], quantity, 'MKT', owner)     # noqa: E731
    lock = QUEUED_S if queued else 0.0
    if case['send'] is not None:
        # no proposal is named: nothing is read, nothing may open
        return ([row(reduces)] if reduces else []), [lock], 0
    authorises, read_s = PROPOSALS[kind]
    read_before_the_lock = before or _opens_when_the_server_first_looks(name)
    if read_before_the_lock:
        turn = max(lock, read_s)
        rows = ([row(reduces)] if reduces else []) + ([row(opens)] if opens and authorises else [])
        return rows, [turn] * len(rows), 1
    # the tree with (2), an order that only reduces when the server first looks
    rows, when = ([row(reduces)], [lock]) if reduces else ([], [])
    if not opens:
        return rows, when, 0
    if authorises and read_s <= DEADLINE_S:
        rows, when = rows + [row(opens)], when + [lock + read_s]
    return rows, when, 1


def _is_an_opening_row(name, queued, index):
    reduces, _opens = _parts(name, queued)
    return index >= (1 if reduces else 0)


_CASES = [(name, kind, queued) for name in sorted(SCENARIOS) for kind in PROPOSALS for queued in (False, True)]
_IDS = [f'{name} / {kind} / {"queued" if queued else "at once"}' for name, kind, queued in _CASES]


@pytest.mark.parametrize('name, kind, queued', _CASES, ids=_IDS)
def test_what_reaches_the_broker_is_what_the_rule_of_this_tree_says(monkeypatch, tmp_path, name, kind, queued):
    """Runs on both trees: each is held to its own column of ``_expected``."""
    seen = _run(monkeypatch, tmp_path, name, kind, queued)
    rows, when, reads = _expected(name, kind, queued, BEFORE)
    assert seen['sent'] == rows, seen
    assert seen['when'] == pytest.approx(when), seen
    assert seen['reads'] == reads, seen
    # the close replaces the operator's own working stop (reduction coordination), on both trees
    # and whatever the proposal says; nothing else is cancelled anywhere
    assert seen['cancels'] == ([1] if SCENARIOS[name]['first'] is not None else []), seen


@pytest.mark.parametrize('name, kind, queued', _CASES, ids=_IDS)
def test_no_exit_is_lost_or_later_and_only_one_state_loses_an_opening(name, kind, queued):
    """The two columns of ``_expected`` - each held to its own tree by the test above - compared
    row by row. Every row that reduces is at the broker on the tree with (2), the same row,
    and no later. The rows differ in ONE state: the opening part that exists only under the lock
    while the proposal cannot be read inside the deadline given there."""
    rows_before, when_before, _ = _expected(name, kind, queued, True)
    rows_now, when_now, reads_now = _expected(name, kind, queued, False)
    for index, row in enumerate(rows_before):
        if _is_an_opening_row(name, queued, index):
            continue
        assert index < len(rows_now) and rows_now[index] == row, f'an exit that was sent is not sent: {row}'
        assert when_now[index] <= when_before[index] + 1e-9, (
            f'{row} reaches the broker at {when_now[index]} s; it was {when_before[index]} s')
    _reduces, opens = _parts(name, queued)
    newly_refused = (kind == 'slower than the deadline' and opens > 0
                     and not _opens_when_the_server_first_looks(name) and SCENARIOS[name]['send'] is None)
    if newly_refused:
        assert rows_now == rows_before[:-1] and len(rows_before) >= 1, (rows_before, rows_now)
    else:
        assert rows_now == rows_before, (rows_before, rows_now)
    # 0 reads wherever nothing opens at the turn, at most one otherwise
    if not opens:
        assert reads_now == 0
    assert reads_now <= 1


def test_the_one_state_that_differs_is_in_the_table():
    """Guards the comparison above against a table that has lost the state it is about."""
    differing = [(name, kind, queued) for name, kind, queued in _CASES
                 if _expected(name, kind, queued, True)[0] != _expected(name, kind, queued, False)[0]]
    assert differing == [(name, 'slower than the deadline', True) for name in sorted(SCENARIOS)
                         if SCENARIOS[name]['while_queued'] is not None]
    assert len(differing) == 3
