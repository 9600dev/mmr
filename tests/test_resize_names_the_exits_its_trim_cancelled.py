"""A resize names any working exit its trim cancelled (BUG-276).

``mmr resize-positions`` trims a position only when it finds no working exit
on that side; otherwise it defers and changes nothing. It decides that from
ONE read - this client's open orders as IB lists them at that moment
(``reqOpenOrdersAsync``) - while the placement step that follows decides from
ANOTHER: every working order the service knows of (``Trader.working_trades``:
the orders it submitted itself plus the session's open trades). When the
second holds a working exit of the operator's own that the first did not
show, reduction coordination cancels that exit to make room for the trim.

Before the repair the resize was the one path that never read the record of
what was cancelled:

    a stop for 100 working, the open-orders answer without it, resize to 70
        the stop CANCELLED, SELL 30 placed,
        reply SUBMITTED, protection 'NO_EXISTING_PROTECTION', no warnings,
        and the only trace an ERROR ("never accounted for") when the NEXT
        request took the order lock.

Now, after the trim's placement returns and still under the same hold of the
order lock, the resize reads the record. On success: one warning per exit, a
``protection`` field that says what was cancelled, one WARNING line each in
the trader's log. On failure: the sentence naming the cancelled order ids.
REPORT ONLY - the same trim is sent, the same exit is cancelled, nothing more
is deferred and nothing is put back.

Real stack (tests/staged_broker.py): RPC entry, Trader, chokepoint, reduction
coordination, the durable intent journal. The first test of each pair states
what reaches the broker, which is what it reached before.
"""
import asyncio
import logging

import pytest

from staged_broker import audit, names_order, other, staged_stack
from trader.trading.trading_runtime import _is_transient_refusal

#: the words a reader files a reply by (rule R9): a sentence added to an error brings none
FILING_WORDS = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection',
                'reject', 'refus', 'risk gate', 'margin', 'leverage')


async def _protect(stack, quantity=100, stop=8.25, contract=None):
    result = await stack.api.place_standalone_order(contract or audit(), 'SELL', quantity, 'STP', aux_price=stop)
    assert result.is_success(), result.error
    return result.obj.order.orderId


def _the_first_read_misses_every_order(stack):
    """IB's answer to THIS client's open-orders request leaves the stop out;
    the session's own list (what the placement step reads) still holds it."""
    stack.trader.client.ib.reqOpenOrdersAsync.side_effect = lambda: []


def _sent(stack, start=0):
    return [(s.symbol, s.order_type, s.action, s.quantity) for s in stack.broker.sent[start:]]


def _logged(caplog, level, phrase):
    return [record.getMessage() for record in caplog.records
            if record.levelno == level and phrase in record.getMessage()]


def _never_accounted_for(caplog):
    return _logged(caplog, logging.ERROR, 'never accounted for')


def _record(stack):
    return list(stack.trader.executioner.__dict__.get('_displaced', []))


def _lock_is_free(stack):
    lock = stack.trader._order_lock
    return stack.trader._order_lock_owner is None and (lock is None or not lock.locked())


# ---------------------------------------------------------------------------
# The trim went out
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_trim_that_cancelled_a_stop_its_first_read_missed_says_so(tmp_path, caplog):
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        _the_first_read_misses_every_order(stack)
        before = len(broker.sent)

        with caplog.at_level(logging.WARNING):
            trim = await stack.api.resize_position(audit(), 70, client_intent_id='trim')

            # What reached the broker - exactly what reached it before the repair.
            assert broker.cancels == [stop_id] and broker.working(audit()) != []
            assert _sent(stack, before) == [('AUDIT', 'MKT', 'SELL', 30.0)]
            trim_id = broker.sent[-1].order_id

            # What the reply says.
            assert trim.is_success(), trim.error
            assert trim.obj['status'] == 'SUBMITTED' and trim.obj['order_ids'] == [trim_id]
            assert trim.obj['target_quantity'] == 70.0
            line, = trim.warnings
            assert line == (f'cancelled working STP SELL 100 AUDIT stop 8.25 (order {stop_id}) — '
                            'reducing orders may not exceed the position')
            assert trim.obj['protection'] == f'WORKING_EXITS_DISPLACED_BY_TRIM: {line}'
            assert 'NO_EXISTING_PROTECTION' not in str(trim.obj)

            # The trader's log: one WARNING for the exit.
            assert _logged(caplog, logging.WARNING, 'resize_position: cancelled working') == [
                f'resize_position: {line}']

            # The record was read by the placement that made it, under its lock hold:
            # nothing is left for the next request to find and throw away.
            assert _record(stack) == [] and _lock_is_free(stack)
            later = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP', aux_price=15.0)
            assert later.is_success(), later.error
            assert _never_accounted_for(caplog) == []

        # The journal holds what the reply held.
        row = stack.journal('trim')
        assert row['status'] == 'SUBMITTED' and [leg['orderId'] for leg in row['orders']] == [trim_id]
        assert row['outcome']['protection'] == trim.obj['protection']
        # Nothing was put back: the stop is gone and only the trim and the later stop were sent.
        assert broker.status(stop_id) == 'Cancelled'
        assert _sent(stack, before) == [('AUDIT', 'MKT', 'SELL', 30.0), ('OTHER', 'STP', 'SELL', 50.0)]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_two_exits_the_first_read_missed_are_each_named(tmp_path, caplog):
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        first = await _protect(stack, quantity=60, stop=8.25)
        second = await _protect(stack, quantity=40, stop=7.5)
        _the_first_read_misses_every_order(stack)

        with caplog.at_level(logging.WARNING):
            trim = await stack.api.resize_position(audit(), 70, client_intent_id='trim')

        assert trim.is_success(), trim.error
        cancelled = sorted(broker.cancels)
        assert cancelled and set(cancelled) <= {first, second}
        assert len(trim.warnings) == len(cancelled)
        for order_id in cancelled:
            assert sum(f'(order {order_id})' in line for line in trim.warnings) == 1
            assert f'(order {order_id})' in trim.obj['protection']
        assert len(_logged(caplog, logging.WARNING, 'resize_position: cancelled working')) == len(cancelled)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'target'), [(100, 70), (100, 0), (100, 99)])
async def test_a_trim_that_cancelled_nothing_says_what_it_always_said(tmp_path, caplog, held, target):
    """No working exit anywhere: the reply is the one every caller knows."""
    stack = staged_stack(tmp_path, held=held, other_held=50)
    try:
        with caplog.at_level(logging.WARNING):
            trim = await stack.api.resize_position(audit(), target, client_intent_id='trim')
        assert trim.is_success(), trim.error
        assert trim.obj == {'status': 'SUBMITTED', 'order_ids': [stack.broker.sent[-1].order_id],
                            'target_quantity': float(target), 'protection': 'NO_EXISTING_PROTECTION'}
        assert not getattr(trim, 'warnings', None)
        assert stack.broker.cancels == [] and _logged(caplog, logging.WARNING, 'resize_position:') == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_stop_the_first_read_shows_still_defers_the_resize_untouched(tmp_path):
    """What is deferred is unchanged: a working exit the open-orders answer DOES
    show defers the resize before any order is changed."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        before = len(broker.sent)
        trim = await stack.api.resize_position(audit(), 70, client_intent_id='trim')
        assert not trim.is_success() and trim.error.startswith('DEFERRED: 1 working SELL order(s) protect')
        assert broker.cancels == [] and len(broker.sent) == before
        assert broker.status(stop_id) not in ('Cancelled', 'ApiCancelled', 'Inactive', 'Filled')
        assert not getattr(trim, 'warnings', None)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_resize_reads_its_record_while_it_holds_the_order_lock(tmp_path):
    """Read after the lock had been released, the record would be the next
    request's to find first. One read at the start of the hold (the discard,
    which finds nothing) and one by the resize, which finds its own."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    trader = stack.trader
    try:
        await _protect(stack)
        _the_first_read_misses_every_order(stack)
        reads, read = [], trader.executioner.pop_displaced

        def watched():
            record = read()
            reads.append((trader._order_lock_owner is asyncio.current_task(), len(record)))
            return record

        async def no_restore(displaced):
            raise AssertionError('the resize re-placed a cancelled exit')

        trader.executioner.pop_displaced = watched
        trader._restore_displaced = no_restore

        trim = await stack.api.resize_position(audit(), 70, client_intent_id='trim')

        assert trim.is_success(), trim.error
        assert reads == [(True, 0), (True, 1)]
        assert _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# The trim did not go out, or it is not known
# ---------------------------------------------------------------------------

FAILURES = {
    # the send raises and the order did not arrive
    'the send failed': lambda broker: broker.lose_receipt(lambda sent: sent.order_type == 'MKT'),
    # the send raises and the order is at the broker all the same
    'the receipt was lost': lambda broker: broker.lose_receipt(
        lambda sent: sent.order_type == 'MKT', reaches_broker=True),
    # the gateway hands out no order id for the trim: nothing is cancelled, journaled or sent
    # (a test of its own: it is refused before the cancel, so it is not "a failed trim that
    # names the exit it cancelled")
    'no order id': lambda broker: broker.no_order_id(),
}


async def _a_failed_trim(tmp_path, failure, *, protected):
    stack = staged_stack(tmp_path, held=100, other_held=50)
    stop_id = await _protect(stack) if protected else None
    _the_first_read_misses_every_order(stack)
    FAILURES[failure](stack.broker)
    before = len(stack.broker.sent)
    trim = await stack.api.resize_position(audit(), 70, client_intent_id='trim')
    return stack, stop_id, before, trim


@pytest.mark.asyncio
async def test_a_trim_that_gets_no_order_id_cancels_nothing_and_names_no_exit(tmp_path):
    """The gateway hands out no order id for the trim. That is known before anything is
    cancelled for it (owner decision 4: "no exit cancelled before every refusal knowable in
    advance has passed"): the operator's stop is still working under its own id, and the
    reply is the one a trim with no exit to cancel gets - it names no order. (Until the id
    was asked for before the first cancel this was a row of the test below: the stop was
    cancelled first and the failed reply named it.)"""
    stack, stop_id, before, trim = await _a_failed_trim(tmp_path, 'no order id', protected=True)
    (tmp_path / 'bare').mkdir()
    bare_stack, _none, _before, bare = await _a_failed_trim(tmp_path / 'bare', 'no order id', protected=False)
    try:
        assert not trim.is_success() and not bare.is_success()
        assert stack.broker.cancels == [] and stack.broker.status(stop_id) == 'Submitted'
        assert stack.broker.sent[before:] == [] and bare_stack.broker.sent == []
        # this failure's text carries the trader's state, its clock included: the first line is compared
        assert trim.error.splitlines()[0] == bare.error.splitlines()[0]
        assert bare.error.startswith('DEFERRED: trim not sent: place_order()')
        assert 'were CANCELLED' not in trim.error and not names_order(trim, stop_id)
        row, bare_row = stack.journal('trim'), bare_stack.journal('trim')
        assert (row['status'], len(row['orders'])) == (bare_row['status'], len(bare_row['orders']))
        assert trim.not_submitted == bare.not_submitted
        assert _record(stack) == [] and _lock_is_free(stack)
    finally:
        stack.close()
        bare_stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['the send failed', 'the receipt was lost'])
async def test_a_failed_trim_names_the_exit_it_cancelled_and_places_nothing_for_it(tmp_path, caplog, failure):
    with caplog.at_level(logging.WARNING):
        stack, stop_id, before, trim = await _a_failed_trim(tmp_path, failure, protected=True)
    (tmp_path / 'bare').mkdir()
    bare_stack, _none, _before, bare = await _a_failed_trim(tmp_path / 'bare', failure, protected=False)
    try:
        assert not trim.is_success() and not bare.is_success()
        assert stack.broker.cancels == [stop_id]                       # as before the repair
        sentence = (f' Working exit order(s) [{stop_id}] were CANCELLED to make room for this placement and '
                    'were NOT re-placed: check `mmr orders` and re-protect AUDIT if it is still held.')
        # The failure a trim with no exit to cancel gets, and then the one sentence.
        assert trim.error.endswith('.' + sentence) and trim.error.count('were CANCELLED') == 1
        assert trim.error == bare.error.rstrip('.') + '.' + sentence
        assert not any(word in sentence for word in FILING_WORDS)
        # Nothing was put back, and nothing else was sent for it.
        assert stack.broker.status(stop_id) == 'Cancelled'
        assert [s.order_type for s in stack.broker.sent[before:]] == [s.order_type for s in bare_stack.broker.sent]
        assert all(s.order_type == 'MKT' for s in stack.broker.sent[before:])
        # Filed exactly as the same failure is filed with no exit cancelled.
        row, bare_row = stack.journal('trim'), bare_stack.journal('trim')
        assert (row['status'], len(row['orders'])) == (bare_row['status'], len(bare_row['orders']))
        assert trim.not_submitted == bare.not_submitted
        assert _is_transient_refusal(trim.error) == _is_transient_refusal(bare.error)
        # The trader's log names it at ERROR, once; and the record is not left behind.
        assert len(_logged(caplog, logging.ERROR, f'[{stop_id}] were CANCELLED')) == 1
        assert _record(stack) == [] and _lock_is_free(stack)
        later = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP', aux_price=15.0)
        assert later.is_success(), later.error
        assert _never_accounted_for(caplog) == []
    finally:
        stack.close()
        bare_stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['the send failed', 'the receipt was lost'])
async def test_a_sentence_that_cannot_be_written_never_replaces_the_failure_of_a_trim(tmp_path, caplog, failure):
    """The failure is filed by its words (it can be asked again, or it is
    UNKNOWN with its order). An exception out of the report would have
    replaced them with its own."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    (tmp_path / 'bare').mkdir()
    bare_stack, _none, _before, bare = await _a_failed_trim(tmp_path / 'bare', failure, protected=False)
    try:
        stop_id = await _protect(stack)
        _the_first_read_misses_every_order(stack)
        FAILURES[failure](stack.broker)

        async def cannot_write(*args, **kwargs):
            raise RuntimeError('the sentence cannot be written')

        stack.trader._displaced_note = cannot_write
        with caplog.at_level(logging.ERROR):
            trim = await stack.api.resize_position(audit(), 70, client_intent_id='trim')

        assert not trim.is_success() and trim.error == bare.error
        assert stack.broker.cancels == [stop_id]
        row, bare_row = stack.journal('trim'), bare_stack.journal('trim')
        assert (row['status'], len(row['orders'])) == (bare_row['status'], len(bare_row['orders']))
        assert trim.not_submitted == bare.not_submitted
        assert _logged(caplog, logging.ERROR, 'resize_position: could not report the working exits')
        assert _lock_is_free(stack)
    finally:
        stack.close()
        bare_stack.close()


REPORT_FAULTS = ('the-record-cannot-be-read', 'the-lines-cannot-be-written')


@pytest.mark.asyncio
@pytest.mark.parametrize('fault', REPORT_FAULTS)
async def test_a_report_that_fails_never_replaces_the_reply_of_a_trim_that_went_out(
        tmp_path, monkeypatch, caplog, fault):
    """The report is extra information on a reply. The trim is at the broker:
    whatever the report runs into, the caller is told SUBMITTED with its id."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        stop_id = await _protect(stack)
        _the_first_read_misses_every_order(stack)
        if fault == 'the-record-cannot-be-read':
            read, calls = stack.trader.executioner.pop_displaced, []

            def broken():
                calls.append(1)
                if len(calls) == 2:                      # the discard at the start reads first
                    raise RuntimeError('record unreadable')
                return read()

            stack.trader.executioner.pop_displaced = broken
        else:
            import trader.trading.executioner as executioner_module

            def cannot_describe(displaced):
                raise RuntimeError('lines unwritable')

            monkeypatch.setattr(executioner_module, 'describe_displaced', cannot_describe)

        with caplog.at_level(logging.ERROR):
            trim = await stack.api.resize_position(audit(), 70, client_intent_id='trim')

        assert trim.is_success(), trim.error
        assert trim.obj['status'] == 'SUBMITTED' and trim.obj['order_ids'] == [broker.sent[-1].order_id]
        assert broker.cancels == [stop_id] and broker.sent[-1].order_type == 'MKT'
        assert stack.journal('trim')['status'] == 'SUBMITTED'
        assert _logged(caplog, logging.ERROR, 'resize_position: could not report the working exits')
        assert _lock_is_free(stack)
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# The SDK passes the warnings on
# ---------------------------------------------------------------------------

def _sdk_with_reply(reply):
    from test_sdk import FakeContract, _make_mmr_with_mock, _make_mock_rpc
    client = _make_mock_rpc()
    client.rpc.return_value.resize_position.return_value = reply
    mmr = _make_mmr_with_mock(client)
    mmr._contract_map['AUDIT'] = FakeContract(conId=100, symbol='AUDIT')
    return mmr


def _plan():
    return {'adjustments': [{'symbol': 'AUDIT', 'conId': 100, 'target_qty': 70, 'client_intent_id': 'resize:x'}]}


def test_the_sdk_passes_the_cancelled_exits_on_as_warnings():
    from trader.common.reactivex import SuccessFail
    line = 'cancelled working STP SELL 100 AUDIT stop 8.25 (order 3) — reducing orders may not exceed the position'
    reply = SuccessFail.success(obj={'status': 'SUBMITTED', 'order_ids': [4], 'target_quantity': 70.0,
                                     'protection': f'WORKING_EXITS_DISPLACED_BY_TRIM: {line}'})
    reply.warnings = [line]

    results = _sdk_with_reply(reply).execute_resize_plan(_plan())

    assert results['failures'] == []
    assert results['successes'] == ['AUDIT: SUBMITTED target 70 (intent resize:x)']
    assert results['warnings'] == ['AUDIT: execution pending; reconcile intent resize:x', f'AUDIT: {line}']


@pytest.mark.parametrize('warnings', [None, [], 'absent'])
def test_the_sdk_adds_no_warning_for_a_trim_that_cancelled_nothing(warnings):
    from trader.common.reactivex import SuccessFail
    reply = SuccessFail.success(obj={'status': 'SUBMITTED', 'order_ids': [4], 'target_quantity': 70.0,
                                     'protection': 'NO_EXISTING_PROTECTION'})
    if warnings != 'absent':
        reply.warnings = warnings

    results = _sdk_with_reply(reply).execute_resize_plan(_plan())

    assert results == {'successes': ['AUDIT: SUBMITTED target 70 (intent resize:x)'], 'failures': [],
                       'warnings': ['AUDIT: execution pending; reconcile intent resize:x']}
