"""An order waits up to 2 s, before the account order lock, for the broker's position picture.

The owner's answer A of 2026-12-16: "Wait 2 s, then as today". Three open items of the
December remediation had one cause - the trader judged an order on a position picture it KNEW
was incomplete or behind:

  (a) OWN FILL, REPORT BEHIND. One of this service's own orders on the instrument has filled
      and the broker's position report that reflects it has not arrived (0.38 s measured on the
      paper gateway). A second close went out as an "exit" and opened a short; an exit of 150
      with 200 really held was cut to 100; a kept protective stop was cancelled without need;
      the executor's stop right after its opening fill was refused as "does not reduce the live
      broker position".
  (b) A POSITION ROW WITH NO SIZE - what the cache serves before a connection's first positions
      sync. The exit classifier counts it 0.0, so the sale of that holding was an opening.
  (c) POSITIONS UNREAD ON THIS CONNECTION while its set-up is owed: the account looks flat, an
      exit is an opening, and the opening policy of a set-up that is owed refuses it. (The
      state of an INSTRUMENT the connection itself has not listed: section 8.)

WHAT STATE (a) IS NOT. It ends at the FIRST position message for the instrument after the
fill. Here, and on the execution model's broker, that message is the report that reflects the
fill. On the four paper fills on record (2026-12-14 / 15) it was not: a message with the OLD
size followed the fill within 16 ms, and the size that reflects an opening fill came 1.4 to
1.5 s later. On such a sequence the wait ends within those milliseconds and the order is
judged on the old picture, as before the rule. Sections 1 and 2 show what the rule does when
the report IS the next message; they are not evidence that the stale picture after a fill is
closed on the gateway.

THE RULE. In exactly these states, and in no other, an order WAITS - before it takes the order
lock, never under it - until the picture is there, for at most ``Trader.POSITION_PICTURE_WAIT_S``
(2.0 s) in total, and is then judged afresh exactly as before. Nothing else changes. When the
picture has not come after the bound, everything is as it was (held here, to the letter). An
order in none of the states awaits nothing and reads nothing it did not read before.

Every state is a state of a CONNECTION IN FORCE (the Trader has connected and its socket is
up): a Trader that never connected - the Trader of the suite's harnesses - never waits.

Sections: 1 (a) the report arrives; 2 (a) it never arrives; 3 an order in no state; 4 what
every state shares - what wakes a wait, the bound, a cancelled order, a socket that drops, the
order lock; 5 state (b); 6 state (c); 7 the line of orders that wait, one bound per order,
what stamps a fill, a new IB object, the trim; 8 state (c) is an instrument's.

The real Trader, executioner, gate, coordinator, durable intent journal and RPC handlers run
throughout (``tests/staged_broker.py``) on a virtual clock (``tests/order_lock_harness.py``);
the broker, market data and the moment a position report arrives are the fakes
(``tests/position_picture_support.py``). What reaches the broker for an EXIT, on this tree and
on the tree before the rule, is ``tests/test_position_picture_exit_differential.py``.
"""
from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from order_lock_harness import run_on_virtual_clock
from position_picture_support import Picture, send_times, sent_rows
from staged_broker import audit, other, staged_stack
from trader.trading.trading_runtime import Trader

MARKET = {'order_type': 'MARKET'}
STRATEGY = 'orb_audit'
BOUND = Trader.POSITION_PICTURE_WAIT_S
LAG = 0.4                               # a position report follows its fill by this much


def _direct(stack, action, quantity, limit=None, contract=None, **more):
    return stack.api.place_order_simple(
        contract or audit(), action, None, quantity, limit, market_order=limit is None, algo_name='manual', **more)


def _approve(stack, action, quantity, spec=None, owner='proposal', **more):
    return stack.api.place_expressive_order(audit(), action, quantity, dict(spec or MARKET), algo_name=owner, **more)


def _stop(stack, quantity, owner='proposal', **more):
    return stack.api.place_standalone_order(audit(), 'SELL', quantity, 'STP', aux_price=7.25, order_ref=owner, **more)


def _fills_at_once(broker, order_type='MKT'):
    broker.on_exchange(lambda sent: sent.order_type == order_type, broker.filled)


def _waits(stack) -> list:
    """Every wait for the position picture the Trader makes from now on: (conId,)."""
    trader, made = stack.trader, []
    wait = trader._wait_for_the_position_picture

    async def recorded(contract):
        made.append(getattr(contract, 'conId', contract))
        return await wait(contract)

    trader._wait_for_the_position_picture = recorded
    return made


def _run(tmp_path, scenario, *, held=100, lag=LAG, approvals=False):
    """Run ``scenario(stack, picture, loop)`` on a virtual clock and the real stack."""
    async def main(loop):
        stack = staged_stack(tmp_path, held=held, other_held=30, gate=True)
        stack.trader.require_proposal_approval = approvals
        picture = Picture(stack, lag=lag)
        try:
            return await scenario(stack, picture, loop)
        finally:
            stack.close()

    return run_on_virtual_clock(main)


def test_the_bound_is_two_seconds():
    assert BOUND == 2.0


# ---------------------------------------------------------------------------
# 1. (a) the report arrives inside the bound: the order is judged on the true picture
# ---------------------------------------------------------------------------

def test_a_second_close_right_after_the_first_has_filled_opens_no_short(tmp_path):
    """100 held, proposals required. SELL 100 fills; SELL 150 is asked at once. On the picture
    from before the fill it was read as 100 that reduce and 50 that open: the 100 went out as
    an exit, ungated, against a position that was gone - a short of 100. It waits for the
    report now (0.4 s), finds nothing held, and is refused whole at the door."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        first = await _direct(stack, 'SELL', 100)
        assert first.is_success(), first.error
        assert stack.broker.held(audit()) == 0 and picture.told[100] == 100     # filled; not yet reported
        asked = loop.time()

        second = await _direct(stack, 'SELL', 150)

        return second, sent_rows(stack.broker, 1), loop.time() - asked, stack.broker.held(audit())

    second, sent, waited, held = _run(tmp_path, scenario, approvals=True)
    assert sent == [] and held == 0                         # nothing sent as an exit; no short
    assert not second.is_success() and second.not_submitted is True
    assert 'require_proposal_approval' in str(second.error)
    assert waited == pytest.approx(LAG)


def test_a_reduce_only_close_right_after_the_position_was_sold_sends_nothing(tmp_path):
    """The same without the proposal requirement: `mmr close` (reduce-only) asked right after
    the position was sold. On the old picture SELL 100 went out and opened a short."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        assert (await _direct(stack, 'SELL', 100)).is_success()

        second = await _direct(stack, 'SELL', 100, reduce_only=True)

        return second, sent_rows(stack.broker, 1), loop.time()

    second, sent, waited = _run(tmp_path, scenario)
    assert sent == [] and not second.is_success() and second.not_submitted is True
    assert waited == pytest.approx(LAG)


def test_an_exit_asked_right_after_a_buy_fill_goes_out_whole(tmp_path):
    """100 held. BUY 100 fills: 200 held, 100 reported. SELL 150, asked at once with proposals
    required, was cut to the 100 of the old picture. It waits for the report and goes out
    whole, as one exit."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        bought = await _approve(stack, 'BUY', 100)
        assert bought.is_success(), bought.error
        stack.trader.require_proposal_approval = True
        asked = loop.time()

        sold = await _direct(stack, 'SELL', 150)

        return sold, sent_rows(stack.broker, 1), loop.time() - asked

    sold, sent, waited = _run(tmp_path, scenario)
    assert sold.is_success(), sold.error
    assert sent == [('MKT', 'SELL', 150.0, 'manual')]
    assert waited == pytest.approx(LAG)


def test_a_stop_that_fits_beside_the_exit_is_not_cancelled(tmp_path):
    """100 held. An entry of 100 with an attached stop fills: 200 held, a stop for 100 working.
    A direct SELL 100 asked at once fits beside the stop - and on the picture from before the
    fill (100 held) it did not, so the stop was cancelled to make room and the 100 that were
    left had none. It waits for the report; the stop is kept."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        entry = await _approve(stack, 'BUY', 100, {
            'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25})
        assert entry.is_success(), entry.error
        stop = next(s for s in stack.broker.sent if s.order_type == 'STP')
        asked = loop.time()

        sold = await _direct(stack, 'SELL', 100)

        return sold, stack.broker.cancels, stack.broker.status(stop.order_id), loop.time() - asked

    sold, cancels, stop_status, waited = _run(tmp_path, scenario)
    assert sold.is_success(), sold.error
    assert cancels == [] and stop_status == 'Submitted'
    assert not getattr(sold, 'warnings', None)
    assert waited == pytest.approx(LAG)


def test_the_executors_stop_right_after_its_opening_fill_is_placed(tmp_path):
    """Nothing held. A strategy's BUY 100 fills, and its protective stop is asked at once -
    what the executor does. On the picture from before the fill the stop "does not reduce the
    live broker position" and was refused. It waits for the report and is placed."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        opened = await _approve(stack, 'BUY', 100, owner=STRATEGY)
        assert opened.is_success(), opened.error
        asked = loop.time()

        stop = await _stop(stack, 100, owner=STRATEGY)

        return stop, sent_rows(stack.broker, 1), loop.time() - asked

    stop, sent, waited = _run(tmp_path, scenario, held=0)
    assert stop.is_success(), stop.error
    assert sent == [('STP', 'SELL', 100.0, STRATEGY)]
    assert waited == pytest.approx(LAG)


def test_the_emergency_close_right_after_the_opening_fill_is_sent(tmp_path):
    """The same for the emergency close, which reads the position at the service's door: on
    the old picture 'emergency close has no confirmed broker inventory'."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        assert (await _approve(stack, 'BUY', 100, owner=STRATEGY)).is_success()

        closed = await stack.api.emergency_close_position(audit().conId, 100.0, STRATEGY, 'the-exit')

        return closed, sent_rows(stack.broker, 1), loop.time()

    closed, sent, waited = _run(tmp_path, scenario, held=0)
    assert closed.is_success(), closed.error
    assert sent == [('MKT', 'SELL', 100.0, STRATEGY)] and waited == pytest.approx(LAG)


# ---------------------------------------------------------------------------
# 2. (a) the report never arrives: exactly the bound, then as before
# ---------------------------------------------------------------------------

def test_a_report_that_never_comes_costs_exactly_the_bound_and_then_everything_is_as_it_was(tmp_path):
    """The first scenario with a report that never comes. The order waits 2.0 s - once, at the
    service's door; the Trader's entry behind it does not wait a second time - and is then
    judged on the picture there is, as before the rule: the 100 that "reduce" go out. (That
    this opens a short is the defect the rule exists for; where the report does not come
    within the bound it stands, and stays pinned by the execution model.)"""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        assert (await _direct(stack, 'SELL', 100)).is_success()
        made = _waits(stack)

        second = await _direct(stack, 'SELL', 150)
        waited = loop.time()
        third = await _direct(stack, 'SELL', 150)           # the same fill is not waited for again

        return second, third, sent_rows(stack.broker, 1), waited, loop.time() - waited, made

    second, third, sent, waited, waited_again, made = _run(tmp_path, scenario, lag=None, approvals=True)
    assert waited == BOUND and made == [100]
    assert sent[0] == ('MKT', 'SELL', 100.0, 'manual')      # as before the rule
    assert waited_again == 0.0


def test_a_report_that_came_before_the_fills_own_event_costs_one_bounded_wait_and_no_more(tmp_path):
    """The false "behind": the position report that reflects a fill can arrive BEFORE the
    fill's own status event. No later report comes. The next order on the instrument waits out
    its bound, once; it is then judged on the picture there is - which is the true one - and
    the order after it does not wait."""
    async def scenario(stack, picture, loop):
        stack.broker.on_exchange(lambda sent: True, stack.broker.silent)
        assert (await _direct(stack, 'SELL', 40, limit=9.5)).is_success()
        resting = stack.broker.sent[0].order_id
        stack.broker.fill(resting, notify=False)            # the exchange fills it ...
        picture.report(audit().conId)                       # ... the position report arrives first ...
        stack.trader.order_tracker.on_trade(stack.broker.trades[resting])   # ... and then its status
        made = _waits(stack)

        first = await _direct(stack, 'SELL', 60)
        waited = loop.time()
        second = await _direct(stack, 'BUY', 10)

        return first, second, sent_rows(stack.broker, 1), waited, loop.time() - waited, made

    first, second, sent, waited, waited_again, made = _run(tmp_path, scenario, lag=None)
    assert first.is_success() and second.is_success()
    assert sent == [('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'BUY', 10.0, 'manual')]
    assert waited == BOUND and waited_again == 0.0 and made == [100]


# ---------------------------------------------------------------------------
# 3. An order in none of the states: nothing is awaited
# ---------------------------------------------------------------------------

REQUESTS = {
    'close': lambda stack: _direct(stack, 'SELL', 100),
    'reduce-only close': lambda stack: _direct(stack, 'SELL', 100, reduce_only=True),
    'partial close at a limit': lambda stack: _direct(stack, 'SELL', 40, limit=9.5),
    'sell through zero': lambda stack: _direct(stack, 'SELL', 130),
    'open': lambda stack: _direct(stack, 'BUY', 20),
    'approved close': lambda stack: _approve(stack, 'SELL', 100, client_intent_id='the-exit'),
    "a strategy's close": lambda stack: _approve(stack, 'SELL', 100, owner=STRATEGY, client_intent_id='the-exit'),
    'protective stop': lambda stack: _stop(stack, 100),
    'emergency close': lambda stack: stack.api.emergency_close_position(audit().conId, 100.0, STRATEGY, 'x'),
    'resize': lambda stack: stack.api.resize_position(audit(), 60.0),
}


@pytest.mark.parametrize('before', ['nothing has filled', 'a fill that was reported',
                                    'a fill on another instrument, not reported'])
@pytest.mark.parametrize('approvals', [False, True], ids=['', 'proposals required'])
@pytest.mark.parametrize('request_name', list(REQUESTS))
def test_an_order_in_none_of_the_states_never_waits(tmp_path, request_name, approvals, before):
    """No wait is made and no time passes - with nothing filled, with a fill whose report has
    arrived, and with an unreported fill on ANOTHER instrument. (That the position reads and
    the quote reads are the base's, to the count, is the ``current`` and ``bought-reported``
    column of the exit differential.)"""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker, 'LMT')
        if before == 'a fill that was reported':
            picture.lag = 0
            assert (await _direct(stack, 'SELL', 10, limit=9.5)).is_success()
        elif before == 'a fill on another instrument, not reported':
            picture.lag = None
            assert (await _direct(stack, 'SELL', 10, limit=19.5, contract=other())).is_success()
        stack.trader.require_proposal_approval = approvals
        made, asked = _waits(stack), loop.time()

        await REQUESTS[request_name](stack)

        return made, loop.time() - asked, stack.trader.__dict__.get('_position_picture_waiters')

    made, took, waiters = _run(tmp_path, scenario)
    assert made == [] and took == 0.0 and not waiters


def test_a_trader_that_never_connected_waits_for_nothing(tmp_path):
    """Every state is a state of a connection in force. A Trader on which no connection was
    ever made - the Trader of the suite's harnesses - receives no position report and waits
    for none: with a fill of its own that no report followed it judges the next order at once,
    as before the rule. (So no test that does not stage a connection pays for the rule.)"""
    async def scenario(stack, picture, loop):
        stack.trader._setup_owed = False                    # as the review harness builds it
        _fills_at_once(stack.broker, 'LMT')
        assert (await _direct(stack, 'SELL', 10, limit=9.5)).is_success()
        made, asked = _waits(stack), loop.time()
        reply = await _direct(stack, 'SELL', 50)
        return reply, made, loop.time() - asked

    reply, made, took = _run(tmp_path, scenario, lag=None)
    assert reply.is_success() and made == [] and took == 0.0


# ---------------------------------------------------------------------------
# 4. What every state shares
# ---------------------------------------------------------------------------

def test_a_wait_is_ended_by_the_report_itself_not_by_a_poll(tmp_path):
    """The report arrives 0.25 s after the fill, between two polls (every 0.1 s): the order goes
    on at 0.25 exactly."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        assert (await _approve(stack, 'BUY', 100)).is_success()
        sold = await _direct(stack, 'SELL', 150)
        return sold, loop.time()

    sold, waited = _run(tmp_path, scenario, lag=0.25)
    assert sold.is_success() and waited == 0.25


def test_an_order_cancelled_inside_the_wait_leaves_nothing_behind(tmp_path):
    """The request's task is cancelled 1.0 s into the wait: nothing was sent, nothing was filed
    under its intent, no waiter is left, and the order lock is free for the next order."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        assert (await _approve(stack, 'BUY', 100)).is_success()
        waiting = asyncio.ensure_future(_approve(stack, 'SELL', 100, client_intent_id='cancelled'))
        await asyncio.sleep(1.0)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        left = (sent_rows(stack.broker, 1), stack.journal('cancelled'),
                list(stack.trader.__dict__.get('_position_picture_waiters') or []),
                getattr(stack.trader, '_order_lock_owner', None))
        on_other = await _direct(stack, 'SELL', 10, contract=other())
        return left, on_other, loop.time()

    (sent, filed, waiters, lock_owner), on_other, ended = _run(tmp_path, scenario, lag=None)
    assert sent == [] and filed is None and waiters == [] and lock_owner is None
    assert on_other.is_success() and ended == 1.0


def test_a_socket_that_drops_inside_the_wait_ends_it(tmp_path):
    """No report comes on a link that is gone: the wait ends when the socket drops (0.5 s
    here), and the order goes on as it does on a dropped link."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        assert (await _approve(stack, 'BUY', 100)).is_success()
        loop.call_later(0.5, lambda: setattr(stack.trader.client.ib, 'isConnected', lambda: False))
        await _direct(stack, 'SELL', 150)
        return loop.time()

    assert _run(tmp_path, scenario, lag=None) == 0.5


def test_a_wait_on_one_instrument_holds_no_other_instruments_order(tmp_path):
    """The wait is made BEFORE the account order lock: while an order on one instrument waits
    its two seconds, an order on another is placed at once."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        assert (await _approve(stack, 'BUY', 100)).is_success()
        waiting = asyncio.ensure_future(_direct(stack, 'SELL', 150))
        await asyncio.sleep(0.5)
        assert getattr(stack.trader, '_order_lock_owner', None) is None     # nobody holds the lock
        on_other = await _direct(stack, 'SELL', 10, contract=other())
        placed_at = loop.time()
        await waiting
        return on_other, placed_at, loop.time()

    on_other, placed_at, ended = _run(tmp_path, scenario, lag=None)
    assert on_other.is_success() and placed_at == 0.5 and ended == BOUND


def test_the_wait_is_not_among_the_waits_under_the_order_lock():
    """``tests/test_placement_await_budget.py`` reads off the source every function that can
    run while the account order lock is held. The wait for the position picture is not one of
    them, and that file's census is as it was."""
    from test_placement_await_budget import _lock_scope
    scope = _lock_scope()
    assert ('Trader', '_place_order_simple') in scope            # the reader sees the placement path
    assert ('Trader', '_wait_for_the_position_picture') not in scope
    assert ('Trader', '_position_picture_behind') not in scope


# ---------------------------------------------------------------------------
# 5. (b) a position row that states no size
# ---------------------------------------------------------------------------

DOORS = {
    'the direct door': lambda stack, quantity, limit: _direct(stack, 'SELL', quantity, limit, client_intent_id='the-exit'),
    "the approve path, the operator's": lambda stack, quantity, limit: _approve(
        stack, 'SELL', quantity, {'order_type': 'LIMIT', 'limit_price': limit} if limit else MARKET,
        owner='manual', client_intent_id='the-exit'),
    "the approve path, a strategy's close": lambda stack, quantity, limit: _approve(
        stack, 'SELL', quantity, {'order_type': 'LIMIT', 'limit_price': limit} if limit else MARKET,
        owner=STRATEGY, client_intent_id='the-exit'),
}


@pytest.mark.parametrize('approvals', [False, True], ids=['', 'proposals required'])
@pytest.mark.parametrize('limit', [None, 9.5])
@pytest.mark.parametrize('door', list(DOORS))
def test_a_close_beside_a_row_that_states_its_size_a_moment_later_goes_out_as_an_exit(
        tmp_path, door, limit, approvals):
    """100 held; the row states no size when the close is asked and its size 0.4 s later. The
    close was "an opening" (the classifier counts such a row 0.0). It waits for the size and
    goes out as the exit it is: one order, the holding's size, and its request filed SUBMITTED."""
    async def scenario(stack, picture, loop):
        stack.trader.require_proposal_approval = approvals
        picture.no_size(audit().conId)
        picture.sizes_after(LAG, audit().conId)

        reply = await DOORS[door](stack, 100, limit)

        return reply, sent_rows(stack.broker), loop.time(), stack.journal('the-exit')

    reply, sent, waited, filed = _run(tmp_path, scenario)
    assert reply.is_success(), reply.error
    assert [row[:3] for row in sent] == [('LMT' if limit else 'MKT', 'SELL', 100.0)]
    assert waited == pytest.approx(LAG) and filed['status'] == 'SUBMITTED'


@pytest.mark.parametrize('door', list(DOORS))
def test_a_row_that_never_states_its_size_costs_exactly_the_bound_and_nothing_is_sent_as_before(tmp_path, door):
    """While no read states the size nothing is sent, as on every tree (owner decision 72: a row
    with no size is unknown for opens) - after exactly the bound."""
    async def scenario(stack, picture, loop):
        picture.no_size(audit().conId)
        reply = await DOORS[door](stack, 100, None)
        return reply, sent_rows(stack.broker), stack.broker.cancels, loop.time()

    reply, sent, cancels, waited = _run(tmp_path, scenario)
    assert not reply.is_success() and sent == [] and cancels == []
    assert waited == BOUND


def test_a_row_without_a_size_of_another_instrument_makes_no_order_wait(tmp_path):
    async def scenario(stack, picture, loop):
        picture.no_size(other().conId)
        made = _waits(stack)
        reply = await _direct(stack, 'SELL', 100)
        return reply, made, loop.time()

    reply, made, took = _run(tmp_path, scenario)
    assert reply.is_success() and made == [] and took == 0.0


def test_the_bound_is_for_every_state_together(tmp_path):
    """One order in two states - a fill of its own whose report never comes, and a row that
    never states its size: it waits 2.0 s, not 2.0 s for each."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker, 'LMT')
        assert (await _direct(stack, 'SELL', 10, limit=9.5)).is_success()
        picture.no_size(audit().conId)
        asked = loop.time()
        await _direct(stack, 'SELL', 50)
        return loop.time() - asked

    assert _run(tmp_path, scenario, lag=None) == BOUND


# ---------------------------------------------------------------------------
# 6. (c) the positions of this connection are unread while its set-up is owed
# ---------------------------------------------------------------------------

EXITS_AT_CONNECT = {
    'close': lambda stack: _direct(stack, 'SELL', 100, client_intent_id='the-exit'),
    'reduce-only close': lambda stack: _direct(stack, 'SELL', 100, reduce_only=True, client_intent_id='the-exit'),
    'approved close': lambda stack: _approve(stack, 'SELL', 100, client_intent_id='the-exit'),
    "a strategy's close": lambda stack: _approve(stack, 'SELL', 100, owner=STRATEGY, client_intent_id='the-exit'),
    'protective stop': lambda stack: _stop(stack, 100, client_intent_id='the-exit'),
    'emergency close': lambda stack: stack.api.emergency_close_position(audit().conId, 100.0, STRATEGY, 'the-exit'),
}


@pytest.mark.parametrize('request_name', list(EXITS_AT_CONNECT))
def test_an_exit_asked_right_after_connect_is_placed_at_the_first_asking(tmp_path, request_name):
    """A set-up is owed on the connection and its positions have not been read: the account
    looks flat, the exit was an opening, and the opening policy of a set-up that is owed
    refused it at the first asking (owner decision 17a said exits are served). The positions
    are read 0.4 s later - the set-up is STILL owed then. The exit waits for the read, is an
    exit, and is placed: the opening policy is not asked about an exit."""
    async def scenario(stack, picture, loop):
        picture.unread()
        picture.read_after(LAG)

        reply = await EXITS_AT_CONNECT[request_name](stack)

        return (reply, sent_rows(stack.broker), loop.time(), stack.journal('the-exit'),
                stack.trader._ib_setup_pending())

    reply, sent, waited, filed, still_owed = _run(tmp_path, scenario)
    assert reply.is_success(), reply.error
    assert [row[:3] for row in sent] == [('STP' if request_name == 'protective stop' else 'MKT', 'SELL', 100.0)]
    assert waited == pytest.approx(LAG) and filed['status'] == 'SUBMITTED' and still_owed is True


def test_the_completed_positions_read_wakes_the_order_that_waits_for_it(tmp_path):
    """The set-up's own line after its positions read (``Trader._note_positions_read``) ends
    the wait at that instant - 0.25 s here, between two polls."""
    async def scenario(stack, picture, loop):
        picture.unread()
        trader = stack.trader

        def read():
            picture.told = {conid: quantity for conid, (_c, quantity, _cost) in stack.broker.positions.items()}
            trader._positions_synced_ib = trader.client.ib
            trader._note_positions_read()

        loop.call_later(0.25, read)
        reply = await _direct(stack, 'SELL', 100)
        return reply, loop.time()

    reply, waited = _run(tmp_path, scenario)
    assert reply.is_success() and waited == 0.25


def test_positions_that_are_never_read_cost_exactly_the_bound_and_the_exit_is_refused_as_before(tmp_path):
    """The read never comes: after exactly the bound the close is judged as before - an
    opening, refused by the opening policy of a set-up that is owed, filed REJECTED, and
    remembered so that the same request asked again after a set-up has completed is placed
    (fix unit D07b: all of it as it was)."""
    async def scenario(stack, picture, loop):
        picture.unread()
        first = await _direct(stack, 'SELL', 100, client_intent_id='the-exit')
        waited, filed = loop.time(), stack.journal('the-exit')['status']
        picture.read_after(0.0, completes_the_setup=True)
        await asyncio.sleep(0.01)
        again = await _direct(stack, 'SELL', 100, client_intent_id='the-exit')
        return first, waited, filed, again, sent_rows(stack.broker)

    first, waited, filed, again, sent = _run(tmp_path, scenario)
    assert not first.is_success() and 'subscriptions are not set up' in str(first.error)
    assert waited == BOUND and filed == 'REJECTED'
    assert again.is_success() and sent == [('MKT', 'SELL', 100.0, 'manual')]


def test_an_opening_asked_right_after_connect_waits_for_the_read_and_is_refused_as_before(tmp_path):
    """The opening policy is not changed: an opening waits for the positions like any order,
    and a set-up that is still owed then refuses it, as before."""
    async def scenario(stack, picture, loop):
        picture.unread()
        picture.read_after(LAG)
        reply = await _direct(stack, 'BUY', 20)
        return reply, sent_rows(stack.broker), loop.time()

    reply, sent, waited = _run(tmp_path, scenario)
    assert not reply.is_success() and 'subscriptions are not set up' in str(reply.error)
    assert sent == [] and waited == pytest.approx(LAG)


def test_no_order_waits_for_positions_on_a_link_that_is_down(tmp_path):
    """The state is "unread on a connection that is UP": with the socket down no read can
    come, and the order is judged at once, as before."""
    async def scenario(stack, picture, loop):
        picture.unread()
        stack.trader.client.ib.isConnected = lambda: False
        made = _waits(stack)
        await _direct(stack, 'SELL', 100)
        return made, loop.time()

    assert _run(tmp_path, scenario) == ([], 0.0)


# ---------------------------------------------------------------------------
# 7. The line of orders that wait; one bound per order; what stamps a fill; a new IB object
#    (added after the review of the unit as first built)
# ---------------------------------------------------------------------------

def _two_orders_on_one_instrument(tmp_path, state, arrives, second_at, exit_door=None, opening_door=None):
    """An exit of AUDIT asked at 0 and an opening of AUDIT asked ``second_at`` later, both in
    ``state``; the picture arrives at ``arrives``. The broker stays silent about the opening,
    so whichever order takes the order lock first holds the other out for the verdict wait
    (6 s here). Returns [(side, seconds after the exit was asked)] in the order sent."""
    exit_door = exit_door or (lambda stack: _direct(stack, 'SELL', 100))
    opening_door = opening_door or (lambda stack: _approve(stack, 'BUY', 10))

    async def main(loop):
        stack = staged_stack(tmp_path, held=100, other_held=30, gate=True, verdict_wait=6.0)
        picture = Picture(stack, lag=arrives if state == 'fill' else None)
        try:
            if state == 'fill':
                stack.broker.on_exchange(lambda sent: sent.action == 'BUY', stack.broker.filled)
                assert (await _approve(stack, 'BUY', 100)).is_success()
                picture.lag = None
            elif state == 'row':
                picture.no_size(audit().conId)
                picture.sizes_after(arrives, audit().conId)
            else:
                picture.unread()
                picture.read_after(arrives, completes_the_setup=True)
            stack.broker.on_exchange(lambda sent: sent.action == 'BUY', stack.broker.silent)
            first, times, asked = len(stack.broker.sent), send_times(stack.broker), loop.time()

            async def opening():
                await asyncio.sleep(second_at)
                return await opening_door(stack)

            await asyncio.gather(exit_door(stack), opening())
            return [(sent.action, round(at - asked, 6)) for sent, at in zip(stack.broker.sent[first:], times)]
        finally:
            stack.close()

    return run_on_virtual_clock(main)


@pytest.mark.parametrize('arrives, second_at', [(0.42, 0.05), (0.5, 0.05), (0.38, 0.03), (0.33, 0.07), (0.27, 0.09)])
@pytest.mark.parametrize('state', ['fill', 'row', 'unread'])
def test_orders_that_wait_go_on_in_the_order_they_were_asked(tmp_path, state, arrives, second_at):
    """Each order keeps ONE place in the line of orders that wait, taken when its wait begins.
    The exit asked first is the first sent when the picture arrives - where a message tells
    the trader (a position report), at that instant; where none does (a row's size, a positions
    read with no event here), at the first look-again of either order - and never behind the
    order asked after it. (As first built, a waiter was put at the END of the line after each
    look-again: the opening asked second took the order lock first in most of these timings,
    and the exit was sent a whole verdict wait later - 6.42 s where the tree before the rule
    sent it at once.)"""
    sent = _two_orders_on_one_instrument(tmp_path, state, arrives, second_at)

    assert [side for side, _at in sent] == ['SELL', 'BUY']
    exit_at = sent[0][1]
    if state == 'fill':
        assert exit_at == pytest.approx(arrives)                 # the report itself wakes the line
    else:
        assert arrives <= exit_at <= arrives + Trader.POSITION_PICTURE_POLL_S + 1e-9


EXIT_DOORS = {
    'close': lambda stack: _direct(stack, 'SELL', 100),
    'approved close': lambda stack: _approve(stack, 'SELL', 100),
    "a strategy's close": lambda stack: _approve(stack, 'SELL', 100, owner=STRATEGY, client_intent_id='the-exit'),
    'emergency close': lambda stack: stack.api.emergency_close_position(audit().conId, 100.0, STRATEGY, 'the-exit'),
}
OPENING_DOORS = {
    'a direct opening': lambda stack: _direct(stack, 'BUY', 10),
    'an approved opening': lambda stack: _approve(stack, 'BUY', 10),
}


@pytest.mark.parametrize('state', ['fill', 'unread'])
@pytest.mark.parametrize('opening_door', list(OPENING_DOORS))
@pytest.mark.parametrize('exit_door', list(EXIT_DOORS))
def test_the_order_asked_first_goes_first_through_every_pair_of_doors(tmp_path, exit_door, opening_door, state):
    """The doors differ in how many turns of the event loop lie between the end of a wait and
    the order lock (the direct door starts a task for its placement). In every pairing the
    exit asked first is sent first, when the picture arrives (0.33 s; the opening is asked
    0.07 s after the exit)."""
    sent = _two_orders_on_one_instrument(tmp_path, state, 0.33, 0.07,
                                         EXIT_DOORS[exit_door], OPENING_DOORS[opening_door])

    assert [side for side, _at in sent] == ['SELL', 'BUY']
    assert 0.33 <= sent[0][1] <= 0.33 + Trader.POSITION_PICTURE_POLL_S + 1e-9


@pytest.mark.parametrize('door', ['direct', 'approve', 'emergency close'])
def test_the_bound_is_one_for_the_service_door_and_the_traders_entry_together(tmp_path, door):
    """An RPC handler waits before its own look at the position, and the Trader's entry behind
    it can wait as well: the two share ONE bound per order. Staged where both are in a state
    for the whole time: a set-up is owed, the positions are never read on the connection, and
    the rows come from the cache with their sizes (so the handler's look sees a reduction and
    hands the order on). The order takes 2.0 s - not 2.0 s at each place."""
    async def scenario(stack, picture, loop):
        stack.trader.require_proposal_approval = True
        picture.unread()
        picture.told = {audit().conId: 100, other().conId: 30}      # what the cache remembers
        made, asked = _waits(stack), loop.time()
        if door == 'direct':
            await _direct(stack, 'SELL', 10)
        elif door == 'approve':
            await _approve(stack, 'SELL', 10)
        else:
            await stack.api.emergency_close_position(audit().conId, 10.0, STRATEGY, 'the-exit')
        return made, loop.time() - asked

    made, took = _run(tmp_path, scenario, lag=None)
    assert took == BOUND and len(made) == 2                      # both places came by the wait


def _reported_order(stack, order_id, filled, *, client=None, account=None, action='BUY'):
    trader = stack.trader
    return SimpleNamespace(
        contract=audit(),
        order=SimpleNamespace(orderId=order_id, account=trader.ib_account if account is None else account,
                              clientId=trader.trading_runtime_ib_client_id if client is None else client,
                              action=action),
        orderStatus=SimpleNamespace(filled=filled))


def _own_fill(stack, order_id, filled, **more) -> None:
    """An own order is working with nothing filled - the first word this process hears of an
    order is what it knows of it - and then ``filled`` of it trade."""
    stack.trader._own_order_reported(_reported_order(stack, order_id, 0.0, **more))
    stack.trader._own_order_reported(_reported_order(stack, order_id, filled, **more))


def test_only_a_fill_of_this_clients_own_order_in_the_pinned_account_makes_an_order_wait(tmp_path):
    """What the broker says about an order this client did not place stamps nothing, in the
    pinned account too: another API client's order, and an order typed into TWS (no API order
    id). Nor does another account's order, nor a message that reports nothing traded, nor the
    FIRST word this process hears of an own order, whatever it says has filled (that is the
    order's history: ``tests/test_position_picture_after_a_restart.py``). More of an own order
    trading than this process knew of does."""
    async def scenario(stack, picture, loop):
        trader = stack.trader
        own = trader.trading_runtime_ib_client_id
        behind = []
        for more in (dict(order_id=71, client=own + 9),                 # another API client
                     dict(order_id=0),                                  # typed into TWS
                     dict(order_id=72, account='U_ANOTHER_ACCOUNT')):   # another account
            _own_fill(stack, filled=50.0, **more)
            behind.append(trader._position_picture_behind(audit()))
        for trade in (_reported_order(stack, 73, 0.0),                  # nothing has traded
                      _reported_order(stack, 73, 0.0),                  # ... and again
                      _reported_order(stack, 75, 50.0),                 # the first word of an own order
                      _reported_order(stack, 75, 50.0),                 # ... repeated
                      _reported_order(stack, 75, 40.0),                 # ... a figure that goes backwards
                      _reported_order(stack, 75, float('nan')),         # ... one that cannot be read
                      _reported_order(stack, 75, 80.0)):                # more of it has traded: a fill
            trader._own_order_reported(trade)
            behind.append(trader._position_picture_behind(audit()))
        return behind

    assert _run(tmp_path, scenario, lag=None) == [False] * 9 + [True]


def test_a_new_ib_object_inside_the_wait_ends_it_and_says_so(tmp_path, caplog):
    """The IB object the wait began on is replaced at 0.55 s (a reconnect makes a new one). No
    report will come for the old one: the wait ends at its next look (0.6 s), says that the
    connection it was awaited on is gone, leaves no waiter and marks no fill as waited out."""
    async def scenario(stack, picture, loop):
        trader = stack.trader
        _own_fill(stack, 74, 50.0)
        assert trader._position_picture_behind(audit()) is True
        old = trader.client.ib

        def replaced():
            new = MagicMock()
            new.isConnected.return_value = True
            trader.client.ib = new

        loop.call_later(0.55, replaced)
        with caplog.at_level(logging.INFO):
            await trader._wait_for_the_position_picture(audit())
        ended = loop.time()
        trader.client.ib = old
        return (ended, list(trader.__dict__.get('_position_picture_waiters') or []),
                dict(trader.__dict__.get('_fills_waited_out') or {}))

    ended, waiters, waited_out = _run(tmp_path, scenario, lag=None)
    assert ended == pytest.approx(0.6) and waiters == [] and waited_out == {}
    lines = [r for r in caplog.records if 'before the account order lock' in r.getMessage()]
    assert len(lines) == 1 and lines[0].levelname == 'WARNING'
    assert 'the connection it was awaited on is gone' in lines[0].getMessage()


def test_a_fill_seen_on_an_earlier_connection_makes_no_order_wait_on_the_next(tmp_path):
    """A fill is 'not reported' only on a connection that has completed its positions read:
    position reports are subscribed with that read, and the read reflects every fill seen
    before it. On a new connection whose own list already holds the instrument, the mark of a
    fill seen on the connection before is not consulted - before the read, and after it."""
    async def scenario(stack, picture, loop):
        trader = stack.trader
        _own_fill(stack, 74, 50.0)
        before = trader._position_picture_behind(audit())
        picture.unread_but_listed()                               # a new connection, the holding listed
        inside = trader._position_picture_behind(audit())
        trader._positions_synced_ib = trader.client.ib
        trader._note_positions_read()                             # ... and its positions read completes
        return before, inside, trader._position_picture_behind(audit())

    assert _run(tmp_path, scenario, lag=None) == (True, False, False)


def test_a_resize_trim_does_not_wait(tmp_path):
    """A trim asks the broker for the account's positions itself, under the lock - a request,
    not the list a position event keeps - and is sized on that answer whatever the picture
    says: it waits for nothing. 100 bought, its report never comes: the trim is asked, and
    answered, in the same instant."""
    async def scenario(stack, picture, loop):
        stack.broker.on_exchange(lambda sent: sent.order_type == 'MKT' and sent.owner != 'resize',
                                 stack.broker.filled)
        assert (await _approve(stack, 'BUY', 100)).is_success()
        assert stack.trader._position_picture_behind(audit()) is True
        made, asked = _waits(stack), loop.time()
        await stack.api.resize_position(audit(), 60.0, 'the-trim')
        return made, loop.time() - asked

    assert _run(tmp_path, scenario, lag=None) == ([], 0.0)


# ---------------------------------------------------------------------------
# 8. (c) is the state of an instrument the CONNECTION has not listed
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('flag', ['0.4 s later', 'never'])
@pytest.mark.parametrize('request_name', list(EXITS_AT_CONNECT))
def test_an_exit_of_a_holding_the_connection_has_listed_does_not_wait_for_the_setups_own_read(
        tmp_path, request_name, flag):
    """In production ib_async's own connect loads the account's positions BEFORE the set-up
    begins; MMR's flag for "positions read on this connection" is set later, after the
    execution replay and the set-up's own request. In between - after every connect and
    reconnect - the classifier reads the listed holding, and an exit is placed at once while
    the set-up is owed (owner decision 17a). It still is: the order waits for nothing, whether
    the flag comes a moment later or never. (As first built, state (c) was read off the flag
    alone and every such exit waited for it - up to 2 s, per order.)"""
    async def scenario(stack, picture, loop):
        picture.unread_but_listed()
        if flag != 'never':
            picture.flag_after(LAG)
        made = _waits(stack)
        reply = await EXITS_AT_CONNECT[request_name](stack)
        return reply, made, sent_rows(stack.broker), loop.time(), stack.trader._ib_setup_pending()

    reply, made, sent, took, still_owed = _run(tmp_path, scenario)
    assert reply.is_success(), reply.error
    assert made == [] and took == 0.0 and still_owed is True
    assert [row[:3] for row in sent] == [('STP' if request_name == 'protective stop' else 'MKT', 'SELL', 100.0)]


def test_an_order_on_an_instrument_the_connection_has_not_listed_still_waits_for_the_read(tmp_path):
    """The connection lists OTHER and not AUDIT: an order of AUDIT is in state (c) - the
    account reads flat for it, or is answered from the rows the cache remembers, which only
    the set-up's read settles - and an order of OTHER is not."""
    async def scenario(stack, picture, loop):
        picture.unread_but_listed()
        picture.told[audit().conId] = 0                           # the connection lists no AUDIT row
        return stack.trader._position_picture_behind(audit()), stack.trader._position_picture_behind(other())

    assert _run(tmp_path, scenario) == (True, False)
