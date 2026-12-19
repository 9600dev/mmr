"""An order waits up to 3 s, before the account order lock, for the broker's position picture.

The owner's answer A of 2026-12-16: "Wait 2 s, then as today"; the bound was raised to 3 s by
his decision of 2026-12-19, after the paper measurement of that day (section 10). Three open
items of the December remediation had one cause - the trader judged an order on a position
picture it KNEW was incomplete or behind:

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

WHAT ENDS STATE (a) (the owner's answer 2 of 2026-12-18, "Compare with expected size"). The
trader remembers the size the broker last told for the instrument and adds what its own orders
have filled; the report is behind exactly while the broker tells something else, for at most
the bound after the latest fill. As first built the state ended at the FIRST position message
after the fill, whatever size it carried - and on the paper gateway (six one-share fills,
2026-12-14 to 16) the first message after a fill that opens a position from flat repeats the
OLD size, 16 ms after the fill; the size that reflects the fill came 1.42 and 1.50 s after it.
After a fill to flat, an add and a partial sale the message with the NEW size arrived 5 to
22 ms BEFORE the fill's own status. Section 9 plays those sequences, a report one fill behind,
a trade made elsewhere in the same moment and a fill older than the bound.

THE RULE. In exactly these states, and in no other, an order WAITS - before it takes the order
lock, never under it - until the picture is there, for at most ``Trader.POSITION_PICTURE_WAIT_S``
(3.0 s) in total, and is then judged afresh exactly as before. Nothing else changes. When the
picture has not come after the bound, everything is as it was (held here, to the letter). An
order in none of the states awaits nothing and reads nothing it did not read before.

Every state is a state of a CONNECTION IN FORCE (the Trader has connected and its socket is
up): a Trader that never connected - the Trader of the suite's harnesses - never waits.

Sections: 1 (a) the report arrives; 2 (a) it never arrives; 3 an order in no state; 4 what
every state shares - what wakes a wait, the bound, a cancelled order, a socket that drops, the
order lock; 5 state (b); 6 state (c); 7 the line of orders that wait, one bound per order,
what counts as a fill, a new IB object, the trim; 8 state (c) is an instrument's; 9 state (a)
by the size the fills explain: the gateway's measured message orders and what the own fills
cannot explain; 10 the bound and its reason: the report lags of thirteen first fills measured
on 2026-12-19, a report that comes between the old bound and this one - of a first fill, and
of a sale that left less than the trader had been told - and the second more in which another
instrument's order goes first. (What a fill "seen now" is across a restart and a reconnect:
``tests/test_position_picture_after_a_restart.py``. The arithmetic alone:
``tests/test_position_picture_kernel.py``.)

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


# The bound, and what it rests on: section 10.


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
    """The first scenario with a report that never comes. The order waits 3.0 s - once, at the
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


def test_a_report_that_came_before_the_fills_own_event_costs_no_wait(tmp_path):
    """The position report that reflects a fill can arrive BEFORE the fill's own status event
    (measured on paper after a fill to flat, an add and a partial sale). The size it carries is
    the size the fill explains, so when the status arrives nothing is owed: the next order on
    the instrument does not wait, and is judged on the picture there is - the true one. (As
    first built it waited out its whole bound, once, for a report that had already come.)"""
    async def scenario(stack, picture, loop):
        stack.broker.on_exchange(lambda sent: True, stack.broker.silent)
        assert (await _direct(stack, 'SELL', 40, limit=9.5)).is_success()
        resting = stack.broker.sent[0].order_id
        stack.broker.fill(resting, notify=False)            # the exchange fills it ...
        picture.report(audit().conId)                       # ... the position report arrives first ...
        stack.trader.order_tracker.on_trade(stack.broker.trades[resting])   # ... and then its status
        made = _waits(stack)

        asked = loop.time()
        first = await _direct(stack, 'SELL', 60)
        waited = loop.time() - asked
        second = await _direct(stack, 'BUY', 10)

        return first, second, sent_rows(stack.broker, 1), waited, loop.time() - asked, made

    first, second, sent, waited, waited_again, made = _run(tmp_path, scenario, lag=None)
    assert first.is_success() and second.is_success()
    assert sent == [('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'BUY', 10.0, 'manual')]
    assert waited == 0.0 and waited_again == 0.0 and made == []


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
    its three seconds, an order on another is placed at once."""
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
    never states its size: it waits 3.0 s, not 3.0 s for each."""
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
# 7. The line of orders that wait; one bound per order; what counts as a fill; a new IB object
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
    hands the order on). The order takes 3.0 s - not 3.0 s at each place."""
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
    connection it was awaited on is gone and leaves no waiter. A new IB object starts clean:
    nothing is known of any order on it, and nothing is owed for any instrument."""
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
        on_the_new = (dict(trader._own_orders_known()), dict(trader._position_pictures()),
                      trader._report_behind_until(audit().conId))
        trader.client.ib = old
        return ended, list(trader.__dict__.get('_position_picture_waiters') or []), on_the_new

    ended, waiters, on_the_new = _run(tmp_path, scenario, lag=None)
    assert ended == pytest.approx(0.6) and waiters == [] and on_the_new == ({}, {}, None)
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
    alone and every such exit waited for it - up to the bound, per order.)"""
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


# ---------------------------------------------------------------------------
# 9. State (a) by the size the fills explain (the owner's answer 2 of 2026-12-18)
# ---------------------------------------------------------------------------

async def _a_resting_order(stack, action, quantity, limit) -> int:
    before = len(stack.broker.sent)
    reply = await _direct(stack, action, quantity, limit=limit)
    assert reply.is_success(), reply.error
    return stack.broker.sent[before].order_id


async def _report_then_status(stack, picture, order_id, lead: float) -> None:
    """The exchange fills the order; the position message with the NEW size arrives ``lead``
    seconds BEFORE the fill's own status - the order measured on the paper gateway after a fill
    to flat (5 and 8 ms), an add (22 ms) and a partial sale (5 ms)."""
    stack.broker.fill(order_id, notify=False)
    picture.report(audit().conId)
    await asyncio.sleep(lead)
    stack.trader.order_tracker.on_trade(stack.broker.trades[order_id])


def test_after_a_fill_from_flat_the_executors_stop_waits_for_the_size_that_reflects_it(tmp_path, caplog):
    """THE MEASURED SEQUENCE AFTER A FILL THAT OPENS A POSITION FROM FLAT (paper, twice): a
    position message with the OLD size 16 ms after the fill, the size that reflects the fill
    1.42 / 1.50 s after it. A strategy's BUY 100 fills; its protective stop is asked 0.1 s
    later - what the executor does. The message that repeats the old size does not end the
    state; the stop waits for the size the fill explains and is PLACED at +1.45 s. (As first
    built the first message ended the state: the stop was judged at +0.1 s on a flat account
    and refused, "does not reduce the live broker position".)"""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        opened = await _approve(stack, 'BUY', 100, owner=STRATEGY)
        assert opened.is_success(), opened.error
        filled = loop.time()
        loop.call_later(0.016, picture.tell, audit().conId, 0)         # the old size, said again
        loop.call_later(1.45, picture.report, audit().conId)           # the size that reflects the fill
        times = send_times(stack.broker)
        await asyncio.sleep(0.1)

        with caplog.at_level(logging.INFO):
            stop = await _stop(stack, 100, owner=STRATEGY)

        return stop, sent_rows(stack.broker, 1), [round(at - filled, 6) for at in times]

    stop, sent, at = _run(tmp_path, scenario, held=0, lag=None)
    assert stop.is_success(), stop.error
    assert sent == [('STP', 'SELL', 100.0, STRATEGY)] and at == [1.45]
    lines = [r for r in caplog.records if 'before the account order lock' in r.getMessage()]
    assert len(lines) == 1 and lines[0].levelname == 'INFO' and 'waited 1.35s' in lines[0].getMessage()


def test_a_second_close_asked_after_a_message_that_repeats_the_old_size_opens_no_short(tmp_path):
    """The same message order after a sale: 100 held, proposals required. SELL 100 fills; a
    position message repeats the OLD size (100) 16 ms later; the size that reflects the sale
    (0) arrives at +1.45 s. SELL 150 is asked at +0.1 s. It waits for the size the fill
    explains, finds nothing held and is refused whole at the door: nothing is sent as an exit
    and no short is opened. (As first built the repeated size ended the state, and the 100
    that "reduce" went out against a position that was gone.)"""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        first = await _direct(stack, 'SELL', 100)
        assert first.is_success(), first.error
        filled = loop.time()
        loop.call_later(0.016, picture.tell, audit().conId, 100)
        loop.call_later(1.45, picture.report, audit().conId)
        await asyncio.sleep(0.1)

        second = await _direct(stack, 'SELL', 150)

        return second, sent_rows(stack.broker, 1), loop.time() - filled, stack.broker.held(audit())

    second, sent, ended, held = _run(tmp_path, scenario, lag=None, approvals=True)
    assert sent == [] and held == 0
    assert not second.is_success() and second.not_submitted is True
    assert 'require_proposal_approval' in str(second.error)
    assert ended == pytest.approx(1.45)


MEASURED_AHEAD = {
    # held before, the own order (side, quantity, limit), how long the report ran ahead of the status,
    # when the size is said again (after the status), the order asked next and what reaches the broker
    'a fill to flat': (1, ('SELL', 1, 9.5), 0.008, (), ('BUY', 5), ('MKT', 'BUY', 5.0, 'manual')),
    'an add beside 34': (34, ('BUY', 1, 10.5), 0.022, (0.012, 1.082), ('SELL', 35), ('MKT', 'SELL', 35.0, 'manual')),
    'a partial sale from 35': (35, ('SELL', 1, 9.5), 0.005, (0.010, 0.011, 1.84), ('SELL', 34),
                               ('MKT', 'SELL', 34.0, 'manual')),
}


@pytest.mark.parametrize('asked_after', [0.0, 0.02, 1.2])
@pytest.mark.parametrize('sequence', list(MEASURED_AHEAD))
def test_where_the_new_size_arrived_before_the_fills_status_the_next_order_adds_nothing(tmp_path, sequence, asked_after):
    """THE THREE MEASURED SEQUENCES IN WHICH THE POSITION MESSAGE WITH THE NEW SIZE ARRIVED
    BEFORE THE FILL'S OWN STATUS (paper: a fill to flat, 5 and 8 ms; an add beside 34 held,
    22 ms; a partial sale from 35, 5 ms), with the later messages that repeat the size. There
    is nothing to wait for: the order that follows - at once, between the repeats, after them -
    makes no wait, takes no time, and reads the position and the quote exactly as often as the
    same order asked at the same moment with the rule's look taken out (the path of the tree
    before the rule) - no await and no read is added to its path. It is judged on the true
    size."""
    held, (side, quantity, limit), lead, repeats, (then_side, then_quantity), row = MEASURED_AHEAD[sequence]

    def play(the_rule_applies):
        async def scenario(stack, picture, loop):
            order_id = await _a_resting_order(stack, side, quantity, limit)
            await _report_then_status(stack, picture, order_id, lead)
            for after in repeats:
                loop.call_later(after, picture.report, audit().conId)
            await asyncio.sleep(asked_after)
            if not the_rule_applies:
                stack.trader._position_picture_behind = lambda contract: False
            made, reads, quotes, asked = _waits(stack), picture.reads, picture.quote_reads, loop.time()

            reply = await _direct(stack, then_side, then_quantity)

            return (reply.is_success(), sent_rows(stack.broker, 1), made, loop.time() - asked,
                    picture.reads - reads, picture.quote_reads - quotes)
        home = tmp_path / ('the rule' if the_rule_applies else 'without its look')
        home.mkdir()
        return _run(home, scenario, held=held, lag=None)

    ok, sent, made, took, reads, quotes = play(True)
    assert ok and sent == [row] and made == [] and took == 0.0
    assert (ok, sent, made, took, reads, quotes) == play(False)


def test_a_report_that_is_one_fill_behind_does_not_end_the_wait(tmp_path):
    """100 held, two resting exits of this service's own: SELL 60 and SELL 40. Both fill, 0.1 s
    apart, before any report. The report of the FIRST fill arrives (40 held, it says) - it
    carries only one of the two fills seen. A reduce-only close of 40 asked just after it
    waits on, until the report that carries both (0 held), and then sends nothing: nothing is
    held. (As first built the first report ended the state, and SELL 40 went out as an exit
    with nothing held - found by the execution model.)"""
    async def scenario(stack, picture, loop):
        first = await _a_resting_order(stack, 'SELL', 60, 9.5)
        second = await _a_resting_order(stack, 'SELL', 40, 9.6)
        began = loop.time()
        stack.broker.fill(first)
        loop.call_later(0.1, stack.broker.fill, second)
        loop.call_later(0.3, picture.tell, audit().conId, 40)          # one fill behind
        loop.call_later(0.9, picture.report, audit().conId)            # both fills
        await asyncio.sleep(0.35)

        closed = await _direct(stack, 'SELL', 40, reduce_only=True)

        return closed, sent_rows(stack.broker, 2), loop.time() - began, stack.broker.held(audit())

    closed, sent, ended, held = _run(tmp_path, scenario, lag=None)
    assert sent == [] and held == 0 and not closed.is_success() and closed.not_submitted is True
    assert ended == pytest.approx(0.9)


ENTRY_WITH_A_STOP = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25}


async def _an_entry_from_flat_and_its_leg(stack, picture, loop, reports) -> float:
    """The account is flat. An entry BUY 100 with an attached stop fills; half a second later
    the stop leg sells 40 of it: 60 are held, the leg's rest is working. ``reports``: (seconds
    after the entry's fill, the size the position message carries). Returns the instant of the
    entry's fill; 0.5 s of the loop's clock have passed since."""
    _fills_at_once(stack.broker)
    entry = await _approve(stack, 'BUY', 100, ENTRY_WITH_A_STOP)
    assert entry.is_success(), entry.error
    filled = loop.time()
    leg = next(sent.order_id for sent in stack.broker.sent if sent.order_type == 'STP')
    for after, size in reports:
        loop.call_later(after, picture.tell, audit().conId, size)
    await asyncio.sleep(0.5)
    stack.broker.fill(leg, 40)
    assert stack.broker.held(audit()) == 60
    return filled


ONE_BY_ONE = [(0.016, 0), (1.45, 100), (1.95, 60)]      # the old size; the entry alone; both fills


def test_the_report_of_an_entry_alone_does_not_end_the_wait_for_the_entry_and_its_leg(tmp_path, caplog):
    """OWN FILLS THAT WENT OPPOSITE WAYS. An entry BUY 100 from flat; its own stop leg sells 40
    half a second later; the reports come one by one, as the gateway sent them after an opening
    fill: the old size, "100" at 1.45 s - while 60 are held - and "60" at 1.95 s. A reduce-only
    close of 100 is asked 0.7 s after the entry's fill. The report "100" takes the size told
    PAST what the two fills explain together, and it is one fill behind all the same: the close
    waits on, until "60", and sells the 60 that are held. (As the revision was first built the
    message "100" ended the wait as "a report that ran ahead": SELL 100 went out against 60 held
    and the leg's working rest was cancelled for it - the order of neither the published tree,
    which sent nothing, nor of the true picture.)"""
    async def scenario(stack, picture, loop):
        filled = await _an_entry_from_flat_and_its_leg(stack, picture, loop, ONE_BY_ONE)
        await asyncio.sleep(0.2)
        times, first = send_times(stack.broker), len(stack.broker.sent)

        with caplog.at_level(logging.INFO):
            closed = await _direct(stack, 'SELL', 100, reduce_only=True)

        return closed, sent_rows(stack.broker, first), [round(at - filled, 6) for at in times]

    closed, sent, at = _run(tmp_path, scenario, held=0, lag=None)
    assert closed.is_success(), closed.error
    assert sent == [('MKT', 'SELL', 60.0, 'manual')] and at == [1.95]
    lines = [r for r in caplog.records if 'before the account order lock' in r.getMessage()]
    assert len(lines) == 1 and lines[0].levelname == 'INFO' and 'waited 1.25s' in lines[0].getMessage()


def test_a_stop_asked_between_the_two_reports_of_an_entry_and_its_leg_waits_for_the_second(tmp_path):
    """The same entry and leg; a protective stop for 100 is asked 1.5 s after the entry's fill -
    AFTER the report of the entry alone ("100"), before the report of both. On the size told
    it fits; 60 are held. It waits for "60" and is refused whole, as it is on the published
    tree once both reports are in. (Asked then, the published tree places it over 60 held; so
    did the revision as first built, which read the report "100" as the picture.)"""
    async def scenario(stack, picture, loop):
        filled = await _an_entry_from_flat_and_its_leg(stack, picture, loop, ONE_BY_ONE)
        await asyncio.sleep(1.0)
        first = len(stack.broker.sent)

        stop = await _stop(stack, 100)

        return stop, sent_rows(stack.broker, first), loop.time() - filled

    stop, sent, ended = _run(tmp_path, scenario, held=0, lag=None)
    assert sent == [] and not stop.is_success() and stop.not_submitted is True
    assert ended == pytest.approx(1.95)


def test_an_entry_and_a_leg_that_sold_all_of_it_are_in_step_until_the_entry_is_told_alone(tmp_path):
    """BUY 100 from flat and the leg sells all 100 of it: nothing is held, nothing is told - the
    size told IS the size the fills explain, and an order asked then does not wait. The late
    report of the entry alone ("100") is one fill behind: an order asked after it waits for "0"
    - or, as here, where "0" never comes, until the bound after the LEG's fill, exactly."""
    async def scenario(stack, picture, loop):
        trader, conid = stack.trader, audit().conId
        _own_fill(stack, 71, 100.0, action='BUY')
        await asyncio.sleep(0.5)
        _own_fill(stack, 72, 100.0, action='SELL')
        leg_filled = loop.time()
        netted = trader._position_picture_behind(audit())
        await asyncio.sleep(0.95)
        picture.tell(conid, 100)                                # the entry alone, told late
        after_the_entry_alone = trader._report_behind_until(conid)
        await asyncio.sleep(0.13)
        made, asked = _waits(stack), loop.time()

        await _direct(stack, 'SELL', 100, reduce_only=True)

        return netted, after_the_entry_alone - leg_filled, made, loop.time() - leg_filled, loop.time() - asked

    netted, until, made, ended, took = _run(tmp_path, scenario, held=0, lag=None)
    assert netted is False and until == BOUND
    assert made == [100] and ended == BOUND and took == pytest.approx(BOUND - 1.08)


def test_a_wait_that_a_position_message_begins_ends_exactly_at_the_bound_after_the_fill(tmp_path):
    """An own SELL 50 fills and is reported at once: in step. Half a second later 10 are bought
    elsewhere and a message of its own tells them: inside the bound of the own fill the size
    told is not the size the fills explain, and an order asked at 0.63 s waits - until exactly
    3.0 s after the FILL, not until its own next look (3.03 s): the instant the line is woken
    at is set at every counted fill, also one that left the report in step, because a message
    can begin a wait that ends with that fill's bound. Then it is judged on the size told,
    which is the true one. The order after it does not wait."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        assert (await _direct(stack, 'SELL', 50)).is_success()
        filled, conid = loop.time(), audit().conId
        assert stack.trader._position_picture_behind(audit()) is False          # reported at once
        await asyncio.sleep(0.5)
        stack.broker.positions[conid][1] += 10
        picture.report(conid)                                   # 60, by a message of its own
        await asyncio.sleep(0.13)
        times, made = send_times(stack.broker), _waits(stack)

        closed = await _direct(stack, 'SELL', 100, reduce_only=True)
        again = await _direct(stack, 'BUY', 5)

        return closed, again, sent_rows(stack.broker, 1), [round(at - filled, 6) for at in times], made

    closed, again, sent, at, made = _run(tmp_path, scenario, lag=0)
    assert closed.is_success() and again.is_success()
    assert sent == [('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'BUY', 5.0, 'manual')]
    assert at == [BOUND, BOUND] and made == [100]


def test_a_trade_made_elsewhere_in_the_same_moment_costs_one_wait_until_the_bound_after_the_fill(tmp_path, caplog):
    """What the own fills cannot explain. 100 held; this service's SELL 60 fills; in the same
    moment 10 are bought in TWS. The broker's report says 50 - not the 40 the own fill
    explains, and it never will. An order asked 0.75 s after the fill waits until the bound
    after THAT FILL is up - exactly 3.0 s after the fill, 2.25 s after it was asked, not at its
    next look - and is then judged on the size told, which is the true one (a reduce-only
    close of 100 sells the 50). It says that the report had not come. The order after it does
    not wait: the cost is one wait, never beyond the fill's own three seconds."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        assert (await _direct(stack, 'SELL', 60)).is_success()
        filled = loop.time()
        conid = audit().conId
        stack.broker.positions[conid][1] += 10                         # bought elsewhere: 50 held
        loop.call_later(0.4, picture.report, conid)                    # the report: 50
        times, made = send_times(stack.broker), _waits(stack)
        await asyncio.sleep(0.75)

        with caplog.at_level(logging.INFO):
            closed = await _direct(stack, 'SELL', 100, reduce_only=True)
        ended = loop.time() - filled
        again = await _direct(stack, 'BUY', 10)

        return closed, again, sent_rows(stack.broker, 1), [round(at - filled, 6) for at in times], ended, made

    closed, again, sent, at, ended, made = _run(tmp_path, scenario, lag=None)
    assert closed.is_success() and again.is_success()
    assert sent == [('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'BUY', 10.0, 'manual')]
    assert at == [BOUND, BOUND] and ended == BOUND and made == [100]
    lines = [r for r in caplog.records if 'before the account order lock' in r.getMessage()]
    assert len(lines) == 1 and lines[0].levelname == 'WARNING'
    assert f'waited {BOUND - 0.75:.2f}s' in lines[0].getMessage()
    assert f'it had not come when the {BOUND:g}s were up' in lines[0].getMessage()
    assert 'it had not come when the 3s were up' in lines[0].getMessage()      # ... as the operator reads it


@pytest.mark.parametrize('asked_after', [BOUND, BOUND + 0.5, 30.0])
def test_a_fill_older_than_the_bound_makes_no_order_wait(tmp_path, asked_after):
    """A fill no report followed, and an order asked the bound or more after it: the state
    after a fill lasts at most the bound after that fill, so the order waits for nothing and is
    judged on the picture there is. (As first built such a fill cost the first order asked
    after it a full wait of the bound, however much later it was asked.)"""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        assert (await _direct(stack, 'SELL', 40)).is_success()
        await asyncio.sleep(asked_after)
        made, asked = _waits(stack), loop.time()

        reply = await _direct(stack, 'SELL', 100, reduce_only=True)

        return reply, sent_rows(stack.broker, 1), made, loop.time() - asked

    reply, sent, made, took = _run(tmp_path, scenario, lag=None)
    assert reply.is_success() and sent == [('MKT', 'SELL', 100.0, 'manual')]      # the picture there is
    assert made == [] and took == 0.0


def test_orders_that_wait_out_a_fill_go_on_in_the_order_they_were_asked_when_its_bound_is_up(tmp_path):
    """Three orders on the instrument asked 0.3, 0.42 and 0.47 s after a fill whose report never
    comes. All three waits end at the same instant - the bound after the fill - and the orders
    go on in the order they were asked."""
    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker, 'LMT')
        assert (await _direct(stack, 'SELL', 10, limit=9.5)).is_success()
        filled = loop.time()
        times = send_times(stack.broker)

        async def asked(after, quantity):
            await asyncio.sleep(after)
            return await _direct(stack, 'SELL', quantity, limit=9.4)

        replies = await asyncio.gather(asked(0.47, 13), asked(0.3, 11), asked(0.42, 12))
        return replies, sent_rows(stack.broker, 1), [round(at - filled, 6) for at in times]

    replies, sent, at = _run(tmp_path, scenario, lag=None)
    assert all(reply.is_success() for reply in replies)
    assert [row[2] for row in sent] == [11.0, 12.0, 13.0] and at == [BOUND] * 3


def test_fills_of_several_own_orders_and_both_messages_of_one_fill_are_counted_once(tmp_path):
    """What the broker says is counted by the order's CUMULATIVE filled quantity against what
    this process knows of the order. So: a fill told by its execution and again by its status
    is one fill; two partial fills of one order add up; two own orders on one instrument add
    up; and the report that carries exactly that sum ends the state - no other does."""
    async def scenario(stack, picture, loop):
        trader, conid = stack.trader, audit().conId
        behind = []

        def said(order_id, filled, action, *, execution=False):
            trade = _reported_order(stack, order_id, None if execution else filled, action=action)
            fill = SimpleNamespace(execution=SimpleNamespace(cumQty=filled)) if execution else None
            trader._own_order_reported(trade, fill)
            behind.append(trader._position_picture_behind(audit()))

        said(81, 0.0, 'SELL'), said(82, 0.0, 'SELL')            # two exits, working
        said(81, 30.0, 'SELL', execution=True)                  # 30 of the first trade: its execution ...
        said(81, 30.0, 'SELL')                                  # ... and its status: the same 30
        said(81, 50.0, 'SELL')                                  # 20 more of it
        said(82, 25.0, 'SELL', execution=True)                  # 25 of the second
        for size in (100, 70, 50, 25):                          # the reports: old, one, two, all three fills
            picture.tell(conid, size)
            behind.append(trader._position_picture_behind(audit()))
        return behind

    assert _run(tmp_path, scenario, lag=None) == [False, False, True, True, True, True, True, True, True, False]


def test_a_buy_and_a_sale_of_the_same_size_leave_nothing_to_wait_for(tmp_path):
    """BUY 20 and SELL 20 of this service's own orders both fill before any report: the size
    the fills explain is the size the broker last told, and no order waits."""
    async def scenario(stack, picture, loop):
        trader = stack.trader
        _own_fill(stack, 91, 20.0, action='BUY')
        after_the_buy = trader._position_picture_behind(audit())
        _own_fill(stack, 92, 20.0, action='SELL')
        return after_the_buy, trader._position_picture_behind(audit())

    assert _run(tmp_path, scenario, lag=None) == (True, False)


@pytest.mark.parametrize('size', [None, float('nan'), float('inf'), 1.7976931348623157e308, 1e300])
def test_a_size_that_cannot_be_read_leaves_no_state_that_lasts(tmp_path, size):
    """A position message whose size cannot be read - none, NaN, an infinity, IBKR's "no value"
    numbers - leaves nothing to expect from: the state after the fill ends there (a row
    without a size is another state's business), and the next readable size is what is told."""
    async def scenario(stack, picture, loop):
        trader, conid = stack.trader, audit().conId
        _own_fill(stack, 93, 20.0, action='SELL')
        before = trader._report_behind_until(conid)
        picture.tell(conid, size)
        after = trader._report_behind_until(conid)
        picture.tell(conid, 80)
        _own_fill(stack, 94, 5.0, action='SELL')
        return before, after, trader._report_behind_until(conid), loop.time()

    before, after, again, now = _run(tmp_path, scenario, lag=None)
    assert before == now + BOUND and after is None and again == now + BOUND


def test_fractional_sizes_are_compared_as_sizes_not_as_floats(tmp_path):
    """0.1 + 0.2 is not 0.3 in floating point. A currency pair, or a fractional share: 0.1
    held; an own BUY of 0.2 fills; the broker reports 0.3. That is the size the fill explains."""
    async def scenario(stack, picture, loop):
        trader, conid = stack.trader, audit().conId
        picture.tell(conid, 0.1)
        await asyncio.sleep(1.0)                                # that change is long past
        _own_fill(stack, 95, 0.2, action='BUY')
        behind = trader._position_picture_behind(audit())
        picture.tell(conid, 0.3)
        return behind, trader._position_picture_behind(audit())

    assert 0.1 + 0.2 != 0.3
    assert _run(tmp_path, scenario, lag=None) == (True, False)


def test_a_question_whose_self_check_fails_is_counted_and_the_order_does_not_wait(tmp_path, monkeypatch):
    """The one question of the kernel an ORDER asks is asked with its contract, guarded and
    counted (the owner's answer C of 2026-12-16). With that contract made to fail, the failure
    is counted as a failed self-check that did not stop the order, and the order goes on as
    "not behind": no wait, judged on the picture there is - as before the rule."""
    import deal

    from trader.trading import position_picture, trading_runtime

    def broken(picture, now, bound):
        raise deal.PostContractError('the report is behind only for a gap an own fill made')

    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker)
        assert (await _direct(stack, 'SELL', 40)).is_success()
        assert stack.trader._position_picture_behind(audit()) is True
        monkeypatch.setattr(position_picture, 'checked_behind_until', broken)
        made, asked = _waits(stack), loop.time()

        reply = await _direct(stack, 'SELL', 100, reduce_only=True)

        failed = trading_runtime._failed_self_checks_stated(stack.trader) or {}
        return reply, sent_rows(stack.broker, 1), made, loop.time() - asked, failed

    reply, sent, made, took, failed = _run(tmp_path, scenario, lag=None)
    assert reply.is_success() and sent == [('MKT', 'SELL', 100.0, 'manual')]
    assert made == [] and took == 0.0
    assert failed.get('count', 0) == 1 and all(entry.get('went_on') is True for entry in failed['checks'])
    assert all('position report after a fill' in entry['last_where'] for entry in failed['checks'])


def test_a_failed_self_check_of_the_question_is_counted_once_per_order_not_once_per_look(tmp_path, monkeypatch, caplog):
    """An order looks at the position picture several times: at the service's door, at the
    Trader's entry, and at every look inside a wait. With the question's contract failing, an
    order that waits for ANOTHER state - here a row that states its size 0.45 s later - used to
    say and count the failed self-check at every look (eight lines for one order). It is one
    line and one count per order: after the failure the order asks no more and reads "not
    behind" - and the next order asks afresh, once."""
    import deal

    from trader.trading import position_picture, trading_runtime

    def broken(picture, now, bound):
        raise deal.PostContractError('the report is behind exactly while the size told is not the size the own '
                                     'fills explain')

    def counted(stack) -> int:
        return (trading_runtime._failed_self_checks_stated(stack.trader) or {}).get('count', 0)

    async def scenario(stack, picture, loop):
        _fills_at_once(stack.broker, 'LMT')
        assert (await _direct(stack, 'SELL', 10, limit=9.5)).is_success()       # a fill, never reported
        monkeypatch.setattr(position_picture, 'checked_behind_until', broken)
        conid = audit().conId
        picture.no_size(conid)
        picture.sizes_after(0.45, conid)
        made, asked = _waits(stack), loop.time()

        with caplog.at_level(logging.ERROR):
            first = await _direct(stack, 'SELL', 20)
        after_one, took = counted(stack), loop.time() - asked
        second = await _direct(stack, 'SELL', 5, limit=9.4)

        return first, second, made, took, after_one, counted(stack)

    first, second, made, took, after_one, after_two = _run(tmp_path, scenario, lag=None)
    assert first.is_success() and second.is_success()
    assert took == pytest.approx(0.5) and len(made) >= 1        # it waited for the row: five looks and more
    assert after_one == 1 and after_two == 2
    assert sum('SELF-CHECK FAILED' in r.getMessage() for r in caplog.records) == 2      # one line an order


# ---------------------------------------------------------------------------
# 10. The bound and its reason (the owner's decision of 2026-12-19: 3 s)
# ---------------------------------------------------------------------------

# The paper gateway in the US regular session, 2026-12-19, about forty fills. The broker's
# position report was late for ONE kind of fill - the first fill in a name the account's
# position list has no row for - thirteen of thirteen: seconds from the fill's own Filled status
# to the position message that reflects it. (Every other fill - an add, a partial sale, a close
# or a cover to flat, a new opening in a name that has a row of size zero - was reported 4 to
# 9 ms BEFORE its own status.)
FIRST_FILL_REPORT_LAGS = (0.907, 1.146, 1.178, 1.188, 1.229, 1.239, 1.250, 1.752, 1.806, 1.901, 1.933, 1.934,
                          1.947)
THE_BOUND_UNTIL_THEN = 2.0              # the owner's answer A of 2026-12-16, as the unit was published


def test_the_bound_is_three_seconds_a_second_and_more_above_the_latest_report_measured():
    """The bound is one constant and the owner's: "Wait 2 s, then as today" (answer A,
    2026-12-16), raised to 3 s by his decision of 2026-12-19 on the measurement above. Under
    2 s every one of the thirteen reports still came inside the wait - the latest with 53 ms to
    spare, four of them with less than 100 ms. The bound is held to that reason, not only to
    its figure: at least a second above the latest report measured. Whoever changes it changes
    what the owner accepted (every "up to 3 s" of the unit: an order whose picture does not
    come is judged the bound after the fill), and meets this test."""
    import test_position_picture_kernel as kernel_rows

    assert BOUND == 3.0
    assert len(FIRST_FILL_REPORT_LAGS) == 13 and max(FIRST_FILL_REPORT_LAGS) == 1.947
    assert BOUND >= max(FIRST_FILL_REPORT_LAGS) + 1.0
    # what the bound of the day of the measurement left
    assert THE_BOUND_UNTIL_THEN - max(FIRST_FILL_REPORT_LAGS) == pytest.approx(0.053)
    assert sum(THE_BOUND_UNTIL_THEN - lag < 0.1 for lag in FIRST_FILL_REPORT_LAGS) == 4
    # the kernel's own table plays the same thirteen, at the bound the Trader hands it
    assert kernel_rows.FIRST_FILL_REPORT_LAGS == FIRST_FILL_REPORT_LAGS
    assert kernel_rows.THE_TREES_BOUND == BOUND and kernel_rows.THE_BOUND_UNTIL_THEN == THE_BOUND_UNTIL_THEN


REPORT_AT = 2.5         # a first fill's report this long after it: later than any measured, inside the bound
BOUNDS = [pytest.param(THE_BOUND_UNTIL_THEN, id='the bound until 2026-12-19'), pytest.param(BOUND, id='the bound')]


async def _a_first_fill_whose_report_is_late(stack, picture, loop, owner) -> float:
    """Nothing held, no row of the instrument. BUY 100 fills; 12 ms later the position list
    repeats the OLD size (0), as the gateway did after every first fill; the size that reflects
    the fill is told ``REPORT_AT`` after it (``_run(..., lag=REPORT_AT)``). Returns the instant
    of the fill; 0.1 s of the loop's clock have passed since."""
    _fills_at_once(stack.broker)
    opened = await _approve(stack, 'BUY', 100, owner=owner)
    assert opened.is_success(), opened.error
    filled = loop.time()
    loop.call_later(0.012, picture.tell, audit().conId, 0)
    await asyncio.sleep(0.1)
    assert stack.broker.held(audit()) == 100 and picture.told[audit().conId] == 0
    return filled


@pytest.mark.parametrize('bound', BOUNDS)
def test_a_stop_asked_right_after_a_first_fill_reported_between_the_old_bound_and_this_one(
        tmp_path, monkeypatch, caplog, bound):
    """A strategy's BUY 100 from flat fills and its protective stop is asked 0.1 s later - what
    the executor does. The broker's report of the fill comes 2.5 s after it.

    At the bound: the stop waits for the report (2.4 s) and is placed over the 100 that are
    held. At the bound until 2026-12-19 (2 s; the published tree before this change, played
    here by handing the Trader that figure): the wait ran out 2.0 s after the fill with the
    account still told flat, and the stop was refused - "does not reduce the live broker
    position", nothing sent; the holding had no stop until the executor's next pass asked
    again."""
    monkeypatch.setattr(Trader, 'POSITION_PICTURE_WAIT_S', bound)

    async def scenario(stack, picture, loop):
        filled = await _a_first_fill_whose_report_is_late(stack, picture, loop, STRATEGY)
        first = len(stack.broker.sent)

        with caplog.at_level(logging.INFO):
            stop = await _stop(stack, 100, owner=STRATEGY)

        return stop, sent_rows(stack.broker, first), loop.time() - filled, list(stack.broker.cancels)

    stop, sent, ended, cancels = _run(tmp_path, scenario, held=0, lag=REPORT_AT)
    lines = [r for r in caplog.records if 'before the account order lock' in r.getMessage()]
    assert len(lines) == 1 and cancels == []
    if bound == BOUND:
        assert stop.is_success(), stop.error
        assert sent == [('STP', 'SELL', 100.0, STRATEGY)] and ended == pytest.approx(REPORT_AT)
        assert lines[0].levelname == 'INFO' and 'waited 2.40s' in lines[0].getMessage()
    else:
        assert sent == [] and not stop.is_success() and stop.not_submitted is True
        assert 'does not reduce' in str(stop.error) and ended == pytest.approx(THE_BOUND_UNTIL_THEN)
        assert lines[0].levelname == 'WARNING' and 'it had not come when the 2s were up' in lines[0].getMessage()


@pytest.mark.parametrize('bound', BOUNDS)
def test_a_close_asked_right_after_a_first_fill_reported_between_the_old_bound_and_this_one(
        tmp_path, monkeypatch, bound):
    """The same first fill, and `mmr close` (reduce-only, SELL 100) asked 0.1 s after it.

    At the bound: the close waits for the report (2.4 s) and sells the 100 that are held. At
    the bound until 2026-12-19 (2 s): the wait ran out with the account still told flat, and
    the close was refused - "no share of this order reduces the position held now", which
    `mmr close` prints as "no longer held ...: nothing was sent" - with 100 held."""
    monkeypatch.setattr(Trader, 'POSITION_PICTURE_WAIT_S', bound)

    async def scenario(stack, picture, loop):
        filled = await _a_first_fill_whose_report_is_late(stack, picture, loop, 'proposal')
        times, first = send_times(stack.broker), len(stack.broker.sent)

        closed = await _direct(stack, 'SELL', 100, reduce_only=True)

        return closed, sent_rows(stack.broker, first), [round(at - filled, 6) for at in times], loop.time() - filled

    closed, sent, at, ended = _run(tmp_path, scenario, held=0, lag=REPORT_AT)
    if bound == BOUND:
        assert closed.is_success(), closed.error
        assert sent == [('MKT', 'SELL', 100.0, 'manual')] and at == [REPORT_AT] and ended == pytest.approx(REPORT_AT)
    else:
        assert sent == [] and not closed.is_success() and closed.not_submitted is True
        assert 'no share of this order reduces the position held now' in str(closed.error)
        assert ended == pytest.approx(THE_BOUND_UNTIL_THEN)


async def _a_sale_whose_report_is_late(stack, picture, loop) -> float:
    """100 held, and told. This service's own SELL 60 fills: 40 are held and 100 are still told;
    the size that reflects the sale is told ``REPORT_AT`` after it (``_run(..., lag=REPORT_AT)``)
    and nothing is told meanwhile. Returns the instant of the fill; 0.1 s of the loop's clock
    have passed since. (Staged, not measured: every partial sale measured on the paper gateway
    was reported before its own status. It is the other way a late report can differ from the
    picture the trader holds - a position SMALLER than the one it was told.)"""
    _fills_at_once(stack.broker)
    sold = await _direct(stack, 'SELL', 60)
    assert sold.is_success(), sold.error
    filled = loop.time()
    await asyncio.sleep(0.1)
    assert stack.broker.held(audit()) == 40 and picture.told[audit().conId] == 100      # sold; not yet reported
    return filled


@pytest.mark.parametrize('bound', BOUNDS)
def test_a_stop_asked_right_after_a_sale_reported_between_the_old_bound_and_this_one(
        tmp_path, monkeypatch, caplog, bound):
    """The same second after a fill that REDUCES. 100 held; this service's own SELL 60 fills
    (40 held) and a protective stop for 100 - `mmr protect` - is asked 0.1 s later. The
    broker's report of the sale comes 2.5 s after it.

    At the bound: the stop waits for the report (2.4 s), is judged on the 40 that are held and
    is refused whole - "standalone order quantity 100 exceeds the live AUDIT position (40.0)",
    "a protective leg must not exceed the position it protects" - nothing sent, nothing
    cancelled, the request filed REJECTED. At the bound until 2026-12-19 (2 s; the published
    tree before this change, played here by handing the Trader that figure): the wait ran out
    2.0 s after the sale with the account still told 100, and SELL STP 100 was placed over the
    40 held.

    This is the owner's answer 3 of 2026-12-18 ("Yes, judge on the truth") met a second
    longer: where the report shows less than the trader had been told, a stop for the old size
    is refused instead of placed - now also for a report that comes in the third second."""
    monkeypatch.setattr(Trader, 'POSITION_PICTURE_WAIT_S', bound)

    async def scenario(stack, picture, loop):
        filled = await _a_sale_whose_report_is_late(stack, picture, loop)
        times, first = send_times(stack.broker), len(stack.broker.sent)

        with caplog.at_level(logging.INFO):
            stop = await _stop(stack, 100)

        return (stop, sent_rows(stack.broker, first), [round(at - filled, 6) for at in times],
                round(loop.time() - filled, 6), list(stack.broker.cancels), picture.told[audit().conId],
                stack.broker.held(audit()))

    stop, sent, at, ended, cancels, told, held = _run(tmp_path, scenario, held=100, lag=REPORT_AT)
    lines = [r for r in caplog.records if 'before the account order lock' in r.getMessage()]
    assert len(lines) == 1 and cancels == [] and held == 40
    if bound == BOUND:
        assert sent == [] and at == [] and told == 40               # judged on the report: nothing reaches the broker
        assert not stop.is_success() and stop.not_submitted is True and stop.journal_status == 'REJECTED'
        refusal = str(stop.error)
        assert refusal.startswith('standalone order quantity 100 exceeds the live AUDIT position (40.0)')
        assert refusal.endswith('a protective leg must not exceed the position it protects')
        assert ended == REPORT_AT
        assert lines[0].levelname == 'INFO' and 'waited 2.40s' in lines[0].getMessage()
        assert 'it is there' in lines[0].getMessage()
    else:
        assert stop.is_success(), stop.error
        assert sent == [('STP', 'SELL', 100.0, 'proposal')] and at == [THE_BOUND_UNTIL_THEN]
        assert told == 100 and ended == THE_BOUND_UNTIL_THEN        # judged on the size from before the sale
        assert lines[0].levelname == 'WARNING' and 'waited 1.90s' in lines[0].getMessage()
        assert 'it had not come when the 2s were up' in lines[0].getMessage()


@pytest.mark.parametrize('bound', BOUNDS)
def test_a_close_asked_right_after_a_sale_reported_between_the_old_bound_and_this_one(
        tmp_path, monkeypatch, caplog, bound):
    """The same sale, and `mmr close` (reduce-only, SELL 100) asked 0.1 s after it.

    At the bound: the close waits for the report (2.4 s) and sells the 40 that are held, at
    the report; the 60 that would open are not sent - close only reduces - and the reply says
    so (PARTIAL: the reduction of 40 submitted, the opening of 60 rejected). At the bound until
    2026-12-19 (2 s): the wait ran out 2.0 s after the sale with the account still told 100,
    and SELL 100 was sent against the 40 held.

    This is the owner's answer 3 of 2026-12-18 ("Yes, judge on the truth") met a second
    longer: where the report shows less than the trader had been told, the close sells what is
    held instead of the old size - now also for a report that comes in the third second."""
    monkeypatch.setattr(Trader, 'POSITION_PICTURE_WAIT_S', bound)

    async def scenario(stack, picture, loop):
        filled = await _a_sale_whose_report_is_late(stack, picture, loop)
        times, first = send_times(stack.broker), len(stack.broker.sent)

        with caplog.at_level(logging.INFO):
            closed = await _direct(stack, 'SELL', 100, reduce_only=True)

        return (closed, sent_rows(stack.broker, first), [round(at - filled, 6) for at in times],
                round(loop.time() - filled, 6), list(stack.broker.cancels), picture.told[audit().conId],
                stack.broker.held(audit()))

    closed, sent, at, ended, cancels, told, held = _run(tmp_path, scenario, held=100, lag=REPORT_AT)
    lines = [r for r in caplog.records if 'before the account order lock' in r.getMessage()]
    assert closed.is_success(), closed.error
    assert len(lines) == 1 and cancels == [] and held == 40
    if bound == BOUND:
        assert sent == [('MKT', 'SELL', 40.0, 'manual')] and at == [REPORT_AT]      # what is held, at the report
        assert told == 40 and ended == REPORT_AT
        outcome = closed.execution_outcome
        assert (outcome['reduction']['status'], outcome['reduction']['quantity']) == ('SUBMITTED', 40.0)
        assert (outcome['opening']['status'], outcome['opening']['quantity']) == ('REJECTED', 60.0)
        assert str(closed.error).startswith('PARTIAL: reduction SUBMITTED; opening REJECTED')
        assert lines[0].levelname == 'INFO' and 'waited 2.40s' in lines[0].getMessage()
        assert 'it is there' in lines[0].getMessage()
    else:
        assert sent == [('MKT', 'SELL', 100.0, 'manual')] and at == [THE_BOUND_UNTIL_THEN]
        assert told == 100 and ended == THE_BOUND_UNTIL_THEN        # judged on the size from before the sale
        assert closed.error is None
        assert lines[0].levelname == 'WARNING' and 'waited 1.90s' in lines[0].getMessage()
        assert 'it had not come when the 2s were up' in lines[0].getMessage()


@pytest.mark.parametrize('lag', FIRST_FILL_REPORT_LAGS)
def test_a_close_asked_right_after_each_of_the_first_fills_measured_goes_out_at_its_report(tmp_path, lag):
    """Each of the thirteen lags of 2026-12-19, at the real Trader: a reduce-only close asked
    0.1 s after the first fill waits until that fill's report - not a moment longer - and sells
    what is held."""
    async def scenario(stack, picture, loop):
        filled = await _a_first_fill_whose_report_is_late(stack, picture, loop, 'proposal')
        times, first = send_times(stack.broker), len(stack.broker.sent)

        closed = await _direct(stack, 'SELL', 100, reduce_only=True)

        return closed, sent_rows(stack.broker, first), [round(at - filled, 6) for at in times]

    closed, sent, at = _run(tmp_path, scenario, held=0, lag=lag)
    assert closed.is_success(), closed.error
    assert sent == [('MKT', 'SELL', 100.0, 'manual')] and at == [pytest.approx(lag)]


# How long the order of the other instrument keeps the account order lock: its broker verdict
# stays silent, and the placement waits for it as long as production does (8 s).
UNDER_THE_LOCK = 8.0
ANOTHER_ORDER_AT = 2.5                  # asked this long after the exit: inside the bound, after the old one


@pytest.mark.parametrize('bound', BOUNDS)
def test_the_third_second_is_a_second_more_in_which_another_instruments_order_goes_first(tmp_path, monkeypatch, bound):
    """What the longer bound costs where the report does not come, beyond the second itself.

    An order that waits is served like an order asked when its wait ended, and an order of
    ANOTHER instrument asked during the wait takes the account order lock first (the limit the
    owner accepted on 2026-12-18). The wait being a second longer, so is that window. A close
    is asked right after a fill whose report never comes; 2.5 s later an opening on another
    instrument is asked, and the broker stays silent about it, so it keeps the lock for the
    verdict wait. At the bound the close is still waiting when the opening comes: it is sent
    behind it, 10.5 s after it was asked, and answered as placed (the direct door's deadline,
    27 s from the handler's entry, spans the wait and is not reached). At the bound until
    2026-12-19 the close's wait had ended at 2.0 s: it was sent then, before the opening was
    asked."""
    monkeypatch.setattr(Trader, 'POSITION_PICTURE_WAIT_S', bound)

    async def main(loop):
        stack = staged_stack(tmp_path, held=100, other_held=30, gate=True, verdict_wait=UNDER_THE_LOCK)
        broker = stack.broker
        Picture(stack, lag=None)
        try:
            broker.on_exchange(lambda sent: sent.action == 'BUY' and sent.con_id == audit().conId, broker.filled)
            assert (await _approve(stack, 'BUY', 100)).is_success()
            broker.on_exchange(lambda sent: sent.con_id == other().conId, broker.silent)
            first, times, asked = len(broker.sent), send_times(broker), loop.time()

            async def the_close():
                reply = await _direct(stack, 'SELL', 100)
                return reply, round(loop.time() - asked, 6)

            async def the_other_order():
                await asyncio.sleep(ANOTHER_ORDER_AT)
                return await stack.api.place_expressive_order(other(), 'BUY', 10, dict(MARKET), algo_name='proposal')

            (reply, answered), _other = await asyncio.gather(the_close(), the_other_order())
            return reply, answered, [('AUDIT' if sent.con_id == audit().conId else 'OTHER', sent.action,
                                      round(at - asked, 6)) for sent, at in zip(broker.sent[first:], times)]
        finally:
            stack.close()

    reply, answered, sent = run_on_virtual_clock(main)
    assert reply.is_success(), reply.error
    if bound == BOUND:
        behind = round(ANOTHER_ORDER_AT + UNDER_THE_LOCK, 6)
        assert sent == [('OTHER', 'BUY', ANOTHER_ORDER_AT), ('AUDIT', 'SELL', behind)] and answered == behind == 10.5
    else:
        assert sent == [('AUDIT', 'SELL', THE_BOUND_UNTIL_THEN), ('OTHER', 'BUY', ANOTHER_ORDER_AT)]
        assert answered == THE_BOUND_UNTIL_THEN
