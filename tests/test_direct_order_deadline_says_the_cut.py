"""The line about a direct order that ended after its caller was answered UNKNOWN says what
the reply nobody read said: the cut (C27, BUG-206) and the reading (D79, decision 6).

Two fix units meet in ``TraderServiceApi.place_order_simple``. D42 answers a direct order
UNKNOWN at its deadline, lets the placement run on, and says in ONE log line what became of
it - "the only place that says what became of the order". C27 puts ``cut`` on the reply of
an exit that went out smaller than asked because other working orders hold the rest; D79
puts ``notes`` there for a request that contradicts itself. Merged, a placement that ended
late set both on a reply nobody reads, and the line said ``the direct order SELL 100 AUDIT
... was PLACED as order 2`` for an order of 20: the state BUG-206 describes (one WARNING of
the executioner with two numbers and no order) was back for exactly these orders.

Real stack (tests/staged_broker.py) on the virtual clock (tests/order_lock_harness.py).
What reaches the broker is asserted too: the line is words, and the exit is the one it was.
"""
import asyncio
import logging

from order_lock_harness import named, placements_over, run_on_virtual_clock, use_virtual_monotonic
from staged_broker import audit, staged_stack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import executioner, order_acceptance

STRATEGY = 'orb_audit'
DEADLINE = TraderServiceApi._placement_deadline_s()
ENDED = 'answered UNKNOWN at its deadline'


def _the_line(tmp_path, monkeypatch, caplog, *, strategy_stop, quantity, limit=None):
    """A direct market SELL of ``quantity`` on 100 held, beside a strategy's stop for
    ``strategy_stop`` (0: none), whose hand-off to the broker takes a minute. Returns
    (the reply, what the broker was sent for it, the records of the ENDED line)."""
    async def main(loop):
        use_virtual_monotonic(monkeypatch, loop, order_acceptance)
        stack = staged_stack(tmp_path, held=100, other_held=50)
        stack.trader._positions_synced_ib = stack.trader.client.ib
        try:
            if strategy_stop:
                theirs = await stack.api.place_standalone_order(
                    audit(), 'SELL', strategy_stop, 'STP', aux_price=7.5, order_ref=STRATEGY)
                assert theirs.is_success(), theirs.error
            before = len(stack.broker.sent)
            place = stack.trader.client.subscribe_place_order.side_effect

            async def a_minute(contract, order):
                await asyncio.sleep(60.0)
                return await place(contract, order)

            stack.trader.client.subscribe_place_order.side_effect = a_minute
            reply = await named('close', stack.api.place_order_simple(
                audit(), 'SELL', equity_amount=None, quantity=quantity, limit_price=limit, market_order=True))
            assert loop.time() == DEADLINE
            await placements_over()
            return reply, [(s.order_type, s.action, s.quantity) for s in stack.broker.sent[before:]], stack.broker.cancels
        finally:
            stack.close()

    with caplog.at_level(logging.WARNING):
        reply, sent, cancels = run_on_virtual_clock(main)
    assert not reply.is_success() and str(reply.error).startswith('UNKNOWN:') and reply.not_submitted is False
    assert cancels == []
    return sent, [record for record in caplog.records if ENDED in record.getMessage()]


def test_the_line_about_an_exit_that_ended_late_names_the_cut(tmp_path, monkeypatch, caplog):
    sent, lines = _the_line(tmp_path, monkeypatch, caplog, strategy_stop=80, quantity=100)
    assert sent == [('MKT', 'SELL', 20.0)]
    assert len(lines) == 1 and lines[0].levelno == logging.WARNING
    text = lines[0].getMessage()
    assert 'SELL 100 AUDIT' in text and 'PLACED as order 2' in text
    assert 'only 20 of the 100 asked for were sent' in text
    assert 'working order 1 (STP SELL 80, owner orb_audit)' in text
    # ... as the cut's own sentence, which ends the line - not the record it is kept in
    assert text.endswith('this order does not cover what those hold')
    assert 'quantity_sent' not in text and "'line'" not in text


def test_the_line_about_a_contradictory_exit_that_ended_late_says_which_reading_it_got(tmp_path, monkeypatch, caplog):
    sent, lines = _the_line(tmp_path, monkeypatch, caplog, strategy_stop=80, quantity=100, limit=7.25)
    assert sent == [('MKT', 'SELL', 20.0)]
    text, = [record.getMessage() for record in lines]
    assert 'only 20 of the 100 asked for were sent' in text
    assert 'placed as a MARKET order; the limit price 7.25 was not used' in text


def test_the_line_about_an_exit_that_was_not_cut_is_the_line_it_was(tmp_path, monkeypatch, caplog):
    sent, lines = _the_line(tmp_path, monkeypatch, caplog, strategy_stop=0, quantity=100)
    assert sent == [('MKT', 'SELL', 100.0)]
    text, = [record.getMessage() for record in lines]
    assert text.endswith('has ENDED: it was PLACED as order 1')
    assert 'Cut:' not in text and 'Notes:' not in text


def test_a_cut_that_cannot_be_said_does_not_cost_the_line_the_orders_number(tmp_path, monkeypatch, caplog):
    """The words about the order are read under a guard of their own: before them the line
    said `PLACED as order 2` whatever else the reply held, and it still does."""
    class Unsayable:
        def __str__(self):
            raise RuntimeError('no words')

    monkeypatch.setattr(executioner, 'cut_line', lambda cut: Unsayable())
    sent, lines = _the_line(tmp_path, monkeypatch, caplog, strategy_stop=80, quantity=100)
    assert sent == [('MKT', 'SELL', 20.0)]
    assert len(lines) == 1 and lines[0].levelno == logging.WARNING
    text = lines[0].getMessage()
    assert 'SELL 100 AUDIT' in text and 'PLACED as order 2' in text
    assert 'could not be read here (RuntimeError)' in text and 'Cut:' not in text
