"""How a resize trim that sent nothing is FILED - pinned before its words change (BUG-187).

When the last check before sending refuses a trim - the gateway hands out no
order id, the order is malformed, the contract has no route, the shares are
held by an earlier send - ``Trader._resize_position`` wraps the refusal as
'UNKNOWN: resize submission requires reconciliation: <reason>'. Nothing was
sent: the same reply carries the "nothing was sent" mark and the journal
files the request RETRYABLE with no order, so the SAME request id is judged
afresh when it is asked again (``MMR.execute_resize_plan`` keeps a trim's id
inside the plan it is handed).

The repair of BUG-187 is WORDS ONLY: the reply is to say 'trim not sent'
with the refusal's own reason instead of sending the operator off to
reconcile an order that does not exist. The filing rule reads the very
marker word that sentence carries (``_is_transient_refusal``: 'UNKNOWN:' or
'DEFERRED:' anywhere in the text), so a careless rewording would file a
refused trim - an exit - as FINAL, and the same plan run again would be
answered with the stored refusal instead of being sent. This file pins the
filing, case by case, so that the words can change and the filing cannot.

The words themselves are the last test (a strict expected failure until
they changed): 'DEFERRED: trim not sent: <reason>; nothing was sent'.

ONE refusal keeps the old sentence, and is not among the cases here: the
chokepoint's typed "order not sent" (the IB socket was not connected when
the order was handed to it). An order WAS reserved for that trim and
released again, so it is not "refused before any broker order was
reserved"; tests/test_send_refused_by_a_closed_socket.py::
test_a_resize_trim_that_met_a_closed_socket_reserves_nothing_and_can_be_asked_again
asserts its sentence word for word.

Real stack (tests/staged_broker.py): RPC entry, Trader, chokepoint, reduction
coordination, the durable intent journal.
"""
import pytest

from staged_broker import audit, staged_stack

MARKET = {'order_type': 'MARKET'}
UNSET = 1.7976931348623157e308             # IBKR's "no value": a position that cannot be a quantity


def _no_order_id(stack):
    stack.broker.no_order_id()
    return audit(), 50, 'order ID'


def _malformed(stack):
    stack.broker.hold(audit(), UNSET)      # the trim to flat is then a quantity no order can carry
    return audit(), 0, 'structurally malformed order'


async def _behind_an_unconfirmed_close(stack):
    stack.broker.lose_receipt(lambda sent: sent.order_type == 'MKT')
    close = await stack.api.place_expressive_order(
        audit(), 'SELL', 100, MARKET, algo_name='proposal', client_intent_id='lost-close')
    assert not close.is_success() and 'UNKNOWN' in close.error
    return audit(), 50, 'DEFERRED: SELL 50 not placed'


def _no_route(stack):
    contract = audit()
    contract.exchange = contract.primaryExchange = ''
    return contract, 50, 'no routing exchange'


NOT_SENT = {
    'the gateway hands out no order id': _no_order_id,
    'a structurally malformed trim': _malformed,
    'a trim behind an unconfirmed close': _behind_an_unconfirmed_close,
    'a contract with no route': _no_route,
}


async def _refused(stack, case):
    made = NOT_SENT[case](stack)
    contract, target, reason = (await made) if hasattr(made, '__await__') else made
    before = len(stack.broker.sent)
    # the Trader's own entry: the RPC boundary would give a blank contract its route
    ask = stack.trader.resize_position if case == 'a contract with no route' else stack.api.resize_position
    trim = await ask(contract, target, client_intent_id='trim')
    return contract, target, reason, before, ask, trim


@pytest.mark.asyncio
@pytest.mark.parametrize('case', list(NOT_SENT))
async def test_a_trim_refused_before_anything_was_sent_can_be_asked_again_under_the_same_id(tmp_path, case):
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        contract, target, reason, before, ask, trim = await _refused(stack, case)

        assert not trim.is_success() and reason in trim.error
        assert trim.not_submitted is True and trim.client_intent_id == 'trim'
        assert broker.sent[before:] == [] and broker.cancels == []
        row = stack.journal('trim')
        assert (row['status'], row['orders']) == ('RETRYABLE', [])        # may be asked again

        # The same request under the same id is JUDGED again, not answered from the record.
        if case == 'a structurally malformed trim':
            broker.hold(audit(), 100)                                      # the position reads as a number again
        again = await ask(contract, target, client_intent_id='trim')
        assert 'already claimed' not in str(again.error) and 'reused' not in str(again.error)
        if case in ('the gateway hands out no order id', 'a structurally malformed trim'):
            # what refused it is gone: the trim goes out, once
            assert again.is_success(), again.error
            assert [(s.order_type, s.action, s.quantity) for s in broker.sent[before:]] == [
                ('MKT', 'SELL', 100.0 - target)]
            assert stack.journal('trim')['status'] == 'SUBMITTED'
        else:
            # what refused it still stands: refused again, and still open to a third ask
            assert not again.is_success() and reason in again.error and again.not_submitted is True
            assert broker.sent[before:] == []
            row = stack.journal('trim')
            assert (row['status'], row['orders']) == ('RETRYABLE', [])
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('reaches_broker', [False, True])
async def test_a_trim_whose_receipt_did_not_arrive_stays_unknown_with_its_order(tmp_path, reaches_broker):
    """What really is unknown keeps its words: an order was reserved for the
    trim and no receipt came back. Never marked "nothing was sent", and the
    same id is NOT judged again - it names the order to reconcile."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        broker.lose_receipt(lambda sent: sent.order_type == 'MKT', reaches_broker=reaches_broker)
        trim = await stack.api.resize_position(audit(), 50, client_intent_id='trim')

        assert not trim.is_success()
        assert trim.error.startswith('UNKNOWN: intent trim: UNKNOWN: resize submission requires reconciliation: ')
        assert 'trim not sent' not in trim.error and 'nothing was sent' not in trim.error
        assert trim.not_submitted is not True
        row = stack.journal('trim')
        assert row['status'] == 'UNKNOWN' and len(row['orders']) == 1
        sent = len(broker.sent)

        again = await stack.api.resize_position(audit(), 50, client_intent_id='trim')
        assert not again.is_success() and again.error.startswith('UNKNOWN: intent trim already claimed')
        assert again.not_submitted is not True and len(broker.sent) == sent
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_placement_that_answered_with_no_receipt_is_a_failure_in_the_standing_words(tmp_path):
    """The chokepoint answers with a trade or raises. Should it ever answer
    with nothing, the resize does not call that SUBMITTED and does not say
    'not sent' either: it is not known what became of the trim."""
    import reactivex as rx

    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        async def no_receipt(approved):
            return rx.of(None)

        stack.trader.executioner.subscribe_place_order_direct = no_receipt
        trim = await stack.api.resize_position(audit(), 50, client_intent_id='trim')

        assert not trim.is_success()
        assert trim.error == 'UNKNOWN: resize submission requires reconciliation: no receipt was returned'
        assert stack.journal('trim')['status'] == 'RETRYABLE' and stack.broker.sent == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('case', list(NOT_SENT))
async def test_a_trim_that_sent_nothing_says_so_and_not_that_it_needs_reconciling(tmp_path, case):
    """The words the brief asks for: '<SYMBOL>: trim not sent: ...' on the
    command line. The lead keeps a marker the filing rule reads."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        _contract, _target, reason, _before, _ask, trim = await _refused(stack, case)
        assert not trim.is_success() and reason in trim.error
        assert trim.error.startswith('DEFERRED: trim not sent: ') and trim.error.endswith('; nothing was sent')
        assert 'requires reconciliation' not in trim.error
        assert trim.not_submitted is True and stack.journal('trim')['status'] == 'RETRYABLE'
    finally:
        stack.close()
