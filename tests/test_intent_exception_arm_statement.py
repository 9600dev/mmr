"""What the exception arm of the intent wrapper says about a placement that raised.

Every order MMR sends is placed inside ``Trader._run_order_intent``: the request is
claimed in the intent journal, the placement runs, and the journal is told how it
ended. A placement that hands its refusal back as a RESULT has always been answered
with ``not_submitted`` when the intent reserved no broker order - "provably nothing
was sent". One that RAISES ends in the wrapper's exception arm, which until fix unit
U19 (BUG-30) made no such statement.

The statement has two kinds of reader, and this file is about the difference.

  * On the DIRECT path (``mmr buy`` / ``sell`` / ``close``, operation ``'simple'``)
    every refusal arrives as a throwing observable, so every refusal ends in that arm.
    The flag there is a report: it words one sentence of the reply, and nothing reads
    it to decide an order.
  * On the APPROVE path (operation ``'expressive'``) and for a PROTECTIVE placement
    the AutoExecutor reads it: a flagged attempt is filed REJECTED where its words
    alone would have filed it UNKNOWN. REJECTED frees an opening's key, stops charging
    the attempt to the manifest's turnover caps and re-arms protective repair.

U19 made the statement for every raise that reserved nothing. Measured 2026-12-13
through the real executor, that PERMITS: after an opening that raised 'UNKNOWN:
competing reduction quantity is unreadable' the next BUY signal opened, where it is
skipped without the flag. So the arm now says:

    journal status    direct path     approve path    protective      resize
    REJECTED          nothing sent    nothing sent    nothing sent    nothing sent
    RETRYABLE         nothing sent    -               -               -
    UNKNOWN           -               -               -               -

("-": no statement. UNKNOWN is the status of an intent that has an order reserved.)

It says nothing at all when the journal that was read is not the one in force.
RETRYABLE is the status of a refusal whose words carry ``UNKNOWN:`` or ``DEFERRED:``
and that reserved nothing: the same intent id may be asked again. Whether a
raised RETRYABLE refusal should be REJECTED for the executor is the owner's decision
('decision needed: new (the exception arm of the intent wrapper, review of fix units
U19 and U05)'); what the executor does with the arm as it is now is pinned in
tests/test_executor_raised_refusal_filing.py.

Part 1 is the table: the REAL ``Trader._run_order_intent`` and the real journals
around a stand-in placement that ends in each way, for each operation the Trader
passes. Part 2 is production's own refusals through the real entry points, so that
the stand-in is seen to end where they do.

WRONG CONDITIONS. Each was put in the arm's place on a copy of the tree and this
file run; each fails at least the tests named under it:

  the line as U19 had it (RETRYABLE stated on every path)
      test_a_raised_retryable_refusal_is_not_called_unsent_off_the_direct_path
      test_one_unreadable_fill_report_two_paths_two_statements
  no statement at all
      test_a_raised_refusal_filed_rejected_says_nothing_was_sent_on_every_path
      test_a_raised_retryable_refusal_says_nothing_was_sent_on_the_direct_path
  RETRYABLE stated on the approve path instead of the direct one
      test_a_raised_retryable_refusal_says_nothing_was_sent_on_the_direct_path
      test_a_raised_retryable_refusal_is_not_called_unsent_off_the_direct_path
  the statement without the journal guard
      test_nothing_is_stated_when_the_journal_that_was_read_is_not_the_one_in_force

(and, tried the same way: REJECTED alone; RETRYABLE alone; any status; REJECTED on
the direct path only; RETRYABLE on the protective path or on a resize as well; the
guard inverted, or asking which KIND of journal was read or is in force.)
"""
import ast
import datetime as dt
import pathlib
import sqlite3
from types import SimpleNamespace

import pytest
import reactivex as rx
from ib_async import OrderStatus

from review.test_review_order_contract import _coordinated_trader, _stock
from trader.common.ib_compat import new_market_order
from trader.common.reactivex import SuccessFail
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits
from trader.trading.submission_outcome import REJECTED, UNKNOWN, classify_submission
from trader.trading.trading_runtime import Trader, _is_transient_refusal

REPO = pathlib.Path(__file__).resolve().parent.parent

# The operations Trader hands to _run_order_intent, by the path that passes them.
DIRECT, APPROVE, PROTECTIVE, RESIZE = 'simple', 'expressive', 'protective', 'resize'
OPERATIONS = (DIRECT, APPROVE, PROTECTIVE, RESIZE)
OFF_THE_DIRECT_PATH = (APPROVE, PROTECTIVE, RESIZE)

# What the placement says when it refuses, and the status the journal files it under
# when nothing was reserved (Trader's own rule: a marker makes it RETRYABLE).
PLAIN = 'the position cannot be read'
UNREADABLE = 'UNKNOWN: competing reduction quantity is unreadable'        # production's words
DEFERRED = 'DEFERRED: SELL 40 not placed: all 40 held are reserved by working reductions owned elsewhere'
WORDS = {'plain': PLAIN, 'unknown-worded': UNREADABLE, 'deferred-worded': DEFERRED}
FILED = {'plain': 'REJECTED', 'unknown-worded': 'RETRYABLE', 'deferred-worded': 'RETRYABLE'}
RETRYABLE_WORDS = ('unknown-worded', 'deferred-worded')

# How a refusal leaves the placement. The direct path's leaves as an observable that
# throws when the wrapper waits for it; the other paths' own code raises.
RAISED, THROWN, RETURNED = 'raised', 'thrown', 'returned'
RAISES = (RAISED, THROWN)

# What had been reserved for the intent when the placement refused.
NOTHING = 'nothing-reserved'
AN_ORDER = 'an-order-reserved'
IN_MEMORY = 'an-order-reserved-in-memory'        # its durable reservation could not be written


def test_the_words_are_filed_as_this_file_says():
    """The premise of every table below, asked of the Trader's own rule."""
    for name, words in WORDS.items():
        assert _is_transient_refusal(words) is (FILED[name] == 'RETRYABLE'), name


def test_these_are_the_operations_the_trader_passes_and_the_direct_path_is_simple():
    """The condition names ONE operation. Read from the source: every call of the
    wrapper passes its operation as a literal, the four below are all of them, and
    'simple' is what ``place_order_simple`` passes - and nothing else does. A fifth
    path, or a renamed one, has to be given its column in the table first."""
    tree = ast.parse((REPO / 'trader' / 'trading' / 'trading_runtime.py').read_text())
    passed = {}
    for function in ast.walk(tree):
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for node in ast.walk(function):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr == '_run_order_intent'):
                operation = node.args[0]
                assert isinstance(operation, ast.Constant) and isinstance(operation.value, str), (
                    f'{function.name} passes an operation that is not a literal')
                passed.setdefault(operation.value, set()).add(function.name)
    assert passed == {DIRECT: {'place_order_simple'}, APPROVE: {'place_expressive_order'},
                      PROTECTIVE: {'place_standalone_order'}, RESIZE: {'resize_position'}}
    assert list(Trader._run_order_intent.__code__.co_varnames[:3]) == ['self', 'operation', 'intent_id']


# ---------------------------------------------------------------------------
# Part 1: the table, around a stand-in placement
# ---------------------------------------------------------------------------

class _Desk:
    """One real Trader with its durable intent journal on a temp database, 100 shares
    held."""

    INTENT = 'the-intent'

    def __init__(self, directory):
        self.server = _coordinated_trader(directory, held=100)
        self.durable = self.server.server_order_journal()

    async def end(self, operation, words, form, state):
        """Run ONE intent through the real wrapper around a placement that refuses in
        the stated way, after reserving what ``state`` says. Returns the reply."""
        server, reserved = self.server, []

        async def placement(contract, action, quantity, allow_open=True):
            # (allow_open: the wrapper withdraws it from an intent it had to claim in
            # memory, so a placement has to accept the keyword.)
            if state != NOTHING:
                # The real reservation, as the placement chokepoint makes it before a
                # send. An exit's falls back to the in-memory journal - which is then
                # the one in force - when the durable one cannot be written.
                order = new_market_order(action, quantity, account=server.ib_account, transmit=True, tif='DAY')
                await server.reserve_broker_order(order, is_exit=True, contract=contract)
                reserved.append(order.orderId)
            if form == RETURNED:
                return SuccessFail.fail(error=words)
            if form == THROWN:
                return rx.throw(RuntimeError(words))
            raise RuntimeError(words)

        if state == IN_MEMORY:
            def cannot_be_written(*identity, **scope):
                raise OSError('database or disk is full')

            self.durable.reserve_order = cannot_be_written
        try:
            reply = await server._run_order_intent(operation, self.INTENT, placement, (_stock(), 'SELL', 40), {})
        finally:
            self.durable.__dict__.pop('reserve_order', None)
        assert len(reserved) == (0 if state == NOTHING else 1)
        return reply

    def row(self):
        """(status, orders reserved) of the intent in the DURABLE journal."""
        row = self.durable.get(self.INTENT)
        return row['status'], len(row['orders'])

    def in_memory(self):
        """The intent's row in the in-memory journal, if that journal exists and has one."""
        memory = getattr(self.server, '_emergency_order_journal', None)
        return None if memory is None else memory.get(self.INTENT)

    def close(self):
        self.server.order_tracker.close(timeout=1)
        self.durable.journal.close()


@pytest.fixture
def desk(tmp_path):
    made = _Desk(tmp_path)
    yield made
    made.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('form', RAISES)
@pytest.mark.parametrize('operation', OPERATIONS)
async def test_a_raised_refusal_filed_rejected_says_nothing_was_sent_on_every_path(desk, operation, form):
    """Plain words, nothing reserved: the journal files the intent REJECTED and the
    reply states that nothing was sent - on the direct path (BUG-30) and on every
    other. For an approval this adds nothing to what the executor is told
    (``MMR.approve`` says it itself for every failure without 'UNKNOWN:')."""
    reply = await desk.end(operation, PLAIN, form, NOTHING)

    assert not reply.is_success() and desk.row() == ('REJECTED', 0)
    assert reply.error == f'REJECTED: intent the-intent: {PLAIN}'
    assert reply.not_submitted is True
    assert reply.client_intent_id == 'the-intent'


@pytest.mark.asyncio
@pytest.mark.parametrize('form', RAISES)
@pytest.mark.parametrize('wording', RETRYABLE_WORDS)
async def test_a_raised_retryable_refusal_says_nothing_was_sent_on_the_direct_path(desk, wording, form):
    """BUG-30, kept. A direct order's refusal is a coordination verdict more often
    than not - DEFERRED behind another owner's stop, UNKNOWN while a cancel is not
    confirmed - and each of those is filed RETRYABLE. The reply says what the
    journal knows: no order was reserved, nothing was sent."""
    reply = await desk.end(DIRECT, WORDS[wording], form, NOTHING)

    assert not reply.is_success() and desk.row() == ('RETRYABLE', 0)
    assert reply.error == f'RETRYABLE: intent the-intent: {WORDS[wording]}'
    assert reply.not_submitted is True
    assert reply.client_intent_id == 'the-intent'


@pytest.mark.asyncio
@pytest.mark.parametrize('form', RAISES)
@pytest.mark.parametrize('wording', RETRYABLE_WORDS)
@pytest.mark.parametrize('operation', OFF_THE_DIRECT_PATH)
async def test_a_raised_retryable_refusal_is_not_called_unsent_off_the_direct_path(desk, operation, wording, form):
    """The narrowing. The journal reads exactly as it does on the direct path -
    RETRYABLE, no order - and the reply still makes no statement: on these paths the
    statement is read by the AutoExecutor, which would file the attempt REJECTED and
    go on to open (the module docstring; tests/test_executor_raised_refusal_filing.py).
    The reply carries its intent and its words, as it did before U19."""
    reply = await desk.end(operation, WORDS[wording], form, NOTHING)

    assert not reply.is_success() and desk.row() == ('RETRYABLE', 0)
    assert reply.error == f'RETRYABLE: intent the-intent: {WORDS[wording]}'
    assert reply.not_submitted is False
    assert reply.client_intent_id == 'the-intent'


@pytest.mark.asyncio
@pytest.mark.parametrize('form', RAISES)
@pytest.mark.parametrize('wording', list(WORDS))
@pytest.mark.parametrize('operation', OPERATIONS)
async def test_a_refusal_raised_after_an_order_was_reserved_never_says_nothing_was_sent(
        desk, operation, wording, form):
    """The dangerous direction, on every path and in every wording: an order of the
    intent is reserved and may be at the broker. The intent is UNKNOWN whatever the
    exception says, and the caller is never told it is free to send again."""
    reply = await desk.end(operation, WORDS[wording], form, AN_ORDER)

    assert not reply.is_success() and desk.row() == ('UNKNOWN', 1)
    assert reply.error == f'UNKNOWN: intent the-intent: {WORDS[wording]}'
    assert reply.not_submitted is False
    assert reply.client_intent_id == 'the-intent'


@pytest.mark.asyncio
@pytest.mark.parametrize('form', RAISES)
@pytest.mark.parametrize('wording', list(WORDS))
@pytest.mark.parametrize('operation', OPERATIONS)
async def test_nothing_is_stated_when_the_journal_that_was_read_is_not_the_one_in_force(
        desk, operation, wording, form):
    """An exit whose durable reservation cannot be written is reserved in memory
    instead, and the in-memory journal is in force from then on. Since owner decision
    71 (BUG-145, BUG-160: "UNKNOWN reply, claim kept") the arm reads and finishes the
    journal IN FORCE, as the result arm does: the in-memory row holds the order, so
    the intent is UNKNOWN whatever the exception says, on every path and in every
    wording, and the durable claim is left CLAIMED - it is what refuses the same id
    in every later process. (Until then the arm read the journal the intent was
    CLAIMED in - the durable one, which holds no order for it - filed it by its
    words like a clean refusal, and a later process granted the id again.)

    "No order here" is not "nothing was sent" after such a fallback: the flag is
    withheld. The cell in which the guard itself decides - the reservation given
    back to the in-memory journal by a closed socket - is in
    tests/test_direct_exit_send_failed_in_memory.py."""
    reply = await desk.end(operation, WORDS[wording], form, IN_MEMORY)

    memory = desk.in_memory()
    assert (memory['status'], len(memory['orders'])) == ('UNKNOWN', 1), 'the order was reserved, in memory'
    assert desk.row() == ('CLAIMED', 0), 'and the durable claim is kept, neither finished nor given an order'
    assert not reply.is_success()
    assert reply.error == f'UNKNOWN: intent the-intent: {WORDS[wording]}'
    assert reply.not_submitted is False
    assert reply.client_intent_id == 'the-intent'


@pytest.mark.asyncio
@pytest.mark.parametrize('wording', list(WORDS))
@pytest.mark.parametrize('operation', (DIRECT, APPROVE, PROTECTIVE))
async def test_the_journal_in_force_can_be_the_in_memory_one_and_is_then_the_one_that_is_read(
        desk, operation, wording):
    """The other side of the guard: it compares the journal that was read with the
    one in force, not durable with in-memory. When the durable CLAIM cannot be made,
    an exit is claimed in memory from the start; a raise that reserved nothing is
    then read from the journal in force, and the rule above applies unchanged.
    (A resize is not carried through a storage outage, so it has no row here.)"""
    def cannot_claim(*args, **kwargs):
        raise OSError('database or disk is full')

    desk.durable.claim = cannot_claim
    try:
        reply = await desk.end(operation, WORDS[wording], RAISED, NOTHING)
    finally:
        del desk.durable.claim

    memory = desk.in_memory()
    assert (memory['status'], memory['orders']) == (FILED[wording], [])
    assert desk.durable.get('the-intent') is None
    assert not reply.is_success() and reply.client_intent_id == 'the-intent'
    assert reply.not_submitted is (FILED[wording] == 'REJECTED' or operation == DIRECT)


@pytest.mark.asyncio
@pytest.mark.parametrize('state', (NOTHING, AN_ORDER, IN_MEMORY))
@pytest.mark.parametrize('wording', list(WORDS))
@pytest.mark.parametrize('operation', OPERATIONS)
async def test_the_returned_twin_of_each_raise_says_what_it_always_said(desk, operation, wording, state):
    """The same words handed back as a RESULT. That branch is untouched: a refusal
    that reserved nothing states it on EVERY path and for BOTH statuses - which is
    why the executor files a returned 'UNKNOWN: ...' refusal REJECTED and the raised
    one, since the narrowing, UNKNOWN - and one that reserved an order, in either
    journal, is UNKNOWN and states nothing."""
    reply = await desk.end(operation, WORDS[wording], RETURNED, state)

    assert not reply.is_success() and reply.client_intent_id == 'the-intent'
    if state == NOTHING:
        assert desk.row() == (FILED[wording], 0)
        assert reply.error == WORDS[wording], 'a returned refusal keeps its own words'
        assert reply.not_submitted is True
    else:
        assert reply.error == f'UNKNOWN: intent the-intent: {WORDS[wording]}'
        assert reply.not_submitted is False
        if state == AN_ORDER:
            assert desk.row() == ('UNKNOWN', 1) and desk.in_memory() is None
        else:
            assert len(desk.in_memory()['orders']) == 1 and desk.row()[1] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize('operation', OPERATIONS)
async def test_an_end_the_journal_cannot_record_is_unknown_and_states_nothing(desk, operation):
    """The arm's own storage failure: the placement raised plain words with nothing
    reserved, and the journal can then neither be read nor told. Nothing is known
    about the intent, so nothing is stated about it - whatever the operation."""
    def unavailable(*args, **kwargs):
        raise sqlite3.OperationalError('database is locked')

    read, finish = desk.durable.get, desk.durable.finish
    desk.durable.get = desk.durable.finish = unavailable
    try:
        reply = await desk.end(operation, PLAIN, RAISED, NOTHING)
    finally:
        desk.durable.get, desk.durable.finish = read, finish

    assert not reply.is_success()
    assert reply.error == f'UNKNOWN: intent the-intent: {PLAIN}'
    assert reply.not_submitted is False and reply.client_intent_id == 'the-intent'
    assert desk.row() == ('CLAIMED', 0)


# ---------------------------------------------------------------------------
# Part 2: production's own refusals, through the real entry points
# ---------------------------------------------------------------------------

MARKET = {'order_type': 'MARKET'}


@pytest.fixture
def servers(tmp_path):
    made = []

    def make(held, gate=True):
        server = _coordinated_trader(tmp_path, held=held)
        server.risk_gate = RiskGate(RiskLimits(), server.event_store) if gate else None
        server.startup_time = dt.datetime(2026, 12, 8, 15, 0)      # read only when a refusal is formatted
        # The harness's in-memory event store compares naive with aware timestamps
        # once the lifecycle tracker has written to it; the gate only needs WHICH
        # submissions exist.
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
        durable = getattr(server, '_server_order_journal', None)
        if durable is not None:
            durable.journal.close()


def _approve(server, action, quantity, intent, owner='orb_wds', spec=MARKET):
    """What ``MMR.approve`` and the AutoExecutor's orders call."""
    return server.place_expressive_order(_stock(), action, quantity, spec, algo_name=owner, client_intent_id=intent)


def _direct(server, action, quantity, intent, owner='global'):
    """``mmr buy`` / ``sell`` / ``close``, through the RPC handler."""
    return TraderServiceApi(server).place_order_simple(
        _stock(), action, equity_amount=None, quantity=quantity, limit_price=None, market_order=True,
        algo_name=owner, client_intent_id=intent)


def _claim(server, intent):
    row = server.server_order_journal().get(intent)
    return row['status'], len(row['orders'])


def _sent(server):
    return [(trade.order.orderType, trade.order.action, float(trade.order.totalQuantity)) for trade in server.placed]


async def _a_resting_buy_whose_fill_report_cannot_be_read(servers):
    """The one state in which production code itself raises an UNKNOWN-worded
    exception on the approve path before anything is reserved: an opening is judged
    while ANOTHER working BUY on the instrument reports a quantity that is not one.
    ``Trader.aggregate_position_value`` reads the working book for the concentration
    check and refuses to count what it cannot read as nothing."""
    server = servers(held=0)
    resting = await _approve(server, 'BUY', 5, 'the-resting-buy', owner='operator',
                             spec={'order_type': 'LIMIT', 'limit_price': 9.0})
    assert resting.is_success(), resting.error
    order = server.placed[0].order
    server.placed[0].orderStatus = OrderStatus(orderId=order.orderId, status='Submitted',
                                               filled=float('nan'), remaining=order.totalQuantity)
    return server


@pytest.mark.asyncio
async def test_one_unreadable_fill_report_two_paths_two_statements(servers):
    """Production's own event, no stand-in for Trader code. The same opening BUY is
    refused for the same reason on both order paths, and the journal files both
    RETRYABLE with no order. The operator's `mmr buy` is told that nothing was
    sent. The approval is not: its reply goes to ``MMR.approve``, which hands a
    reply with 'UNKNOWN:' in it on untouched, and from there to the AutoExecutor."""
    server = await _a_resting_buy_whose_fill_report_cannot_be_read(servers)

    approved = await _approve(server, 'BUY', 3, 'the-approval')
    direct = await _direct(server, 'BUY', 3, 'the-direct-order')

    for reply, intent in ((approved, 'the-approval'), (direct, 'the-direct-order')):
        assert not reply.is_success()
        assert reply.error == f'RETRYABLE: intent {intent}: {UNREADABLE}'
        assert _claim(server, intent) == ('RETRYABLE', 0)
        assert reply.client_intent_id == intent
    assert _sent(server) == [('LMT', 'BUY', 5.0)], 'only the resting order ever went out'
    assert direct.not_submitted is True
    assert approved.not_submitted is False
    # What the executor makes of the approval's reply, with and without a statement:
    assert classify_submission('OPEN', True, False, approved.error, approved.not_submitted, False) == UNKNOWN
    assert classify_submission('OPEN', True, False, approved.error, True, False) == REJECTED


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['approve', 'direct'])
async def test_the_intent_of_a_raised_retryable_refusal_can_be_asked_again_and_is_sent_once(servers, path):
    """What RETRYABLE means, and that withholding the flag changed none of it: once
    the report can be read again the SAME intent id is granted a second time, the
    order goes out, and the id is then spent."""
    server = await _a_resting_buy_whose_fill_report_cannot_be_read(servers)
    send = _approve if path == 'approve' else _direct
    first = await send(server, 'BUY', 3, 'the-opening')
    assert not first.is_success() and _claim(server, 'the-opening') == ('RETRYABLE', 0)

    resting = server.placed[0]
    resting.orderStatus = OrderStatus(orderId=resting.order.orderId, status='Submitted',
                                      filled=0.0, remaining=resting.order.totalQuantity)
    second = await send(server, 'BUY', 3, 'the-opening')
    third = await send(server, 'BUY', 3, 'the-opening')

    assert second.is_success(), second.error
    assert _claim(server, 'the-opening') == ('SUBMITTED', 1)
    assert not third.is_success() and third.not_submitted is False
    assert _sent(server) == [('LMT', 'BUY', 5.0), ('MKT', 'BUY', 3.0)]


@pytest.mark.asyncio
async def test_a_direct_close_deferred_behind_another_owners_stop_says_nothing_was_sent(servers):
    """The ordinary RETRYABLE refusal of the direct path, by the real coordinator:
    `mmr sell` of shares another owner's working stop holds. Nothing is cancelled,
    nothing is sent, and the reply says so."""
    server = servers(held=100)
    theirs = await server.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8.0,
                                                 order_ref='orb_other', client_intent_id='their-stop')
    assert theirs.is_success(), theirs.error

    reply = await _direct(server, 'SELL', 100, 'the-close')

    assert not reply.is_success() and 'DEFERRED:' in reply.error
    assert reply.error.startswith('RETRYABLE: intent the-close: ')
    assert _claim(server, 'the-close') == ('RETRYABLE', 0)
    assert reply.not_submitted is True and reply.client_intent_id == 'the-close'
    assert _sent(server) == [('STP', 'SELL', 100.0)]
    server.client.ib.cancelOrder.assert_not_called()


# A storage failure in three wordings: sqlite's own, and two whose words the executor
# reads as a transport failure when a protective placement carries no statement.
STORAGE_WORDS = ['database is locked', 'timeout waiting for the journal connection', 'unknown error']


@pytest.mark.asyncio
@pytest.mark.parametrize('storage_words', STORAGE_WORDS)
async def test_a_refused_stop_whose_end_the_journal_fails_to_record_once_says_nothing_was_sent(
        servers, storage_words):
    """The one way production code brings a PROTECTIVE placement into this arm
    (``_place_standalone_order`` turns every exception of its own into a result):
    the stop is refused - it is larger than the position - and the journal fails,
    once, to record that. The arm reads the journal again, finds no order, and files
    the intent REJECTED under the storage error's words.

    REJECTED is stated on every path, so the reply says that nothing was sent - and
    for a stop that statement is read: the executor files the placement REJECTED and
    retries it, where by the words alone a storage error that reads like a transport
    failure left the holding with an unresolved stop until an operator resolved it.
    That is the ONE thing the executor does differently from the tree before U19;
    sqlite's own texts ('database is locked') read as a refusal either way."""
    server = servers(held=100)
    journal = server.server_order_journal()
    finish, calls = journal.finish, []

    def fails_once(*args, **kwargs):
        calls.append(args[1])
        if len(calls) == 1:
            raise sqlite3.OperationalError(storage_words)
        return finish(*args, **kwargs)

    journal.finish = fails_once
    try:
        reply = await server.place_standalone_order(_stock(), 'SELL', 140, 'STP', aux_price=8.0,
                                                    order_ref='orb_wds', client_intent_id='the-stop')
    finally:
        del journal.finish

    assert calls == ['REJECTED', 'REJECTED'], 'the refusal, then the arm filing what it found'
    assert not reply.is_success() and server.placed == []
    assert reply.error == f'REJECTED: intent the-stop: {storage_words}'
    assert _claim(server, 'the-stop') == ('REJECTED', 0)
    assert reply.not_submitted is True and reply.client_intent_id == 'the-stop'
    assert classify_submission('PROTECTIVE', True, False, reply.error, True, False) == REJECTED
    by_the_words_alone = classify_submission('PROTECTIVE', True, False, reply.error, False, False)
    assert by_the_words_alone == (REJECTED if storage_words == 'database is locked' else UNKNOWN)
