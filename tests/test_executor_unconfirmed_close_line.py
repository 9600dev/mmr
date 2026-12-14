"""The line written when a close is filed UNKNOWN with its stop already cancelled (BUG-168).

The sequence of ``tests/test_executor_holding_scenarios.py::
test_today_a_close_whose_approval_never_reached_the_trader_waits_for_an_operator``
on the executor harness, with its log heard: a strategy holds 140 with a
working stop; its close cancels the stop, proposes, and the approval call gets
no answer. The close is filed UNKNOWN and waits; the stop is not put back.

Before the repair there was exactly ONE record at ERROR at that moment -
``auto-executor: submission UNKNOWN for auto-<id>`` - which named neither the
strategy nor the instrument and did not say that the holding has no stop.
That one ERROR now says so, with the quantity, the cancelled stop's order
number, the intent id and what an operator can do. It is still one line, and
its beginning is what it was.

What this file does NOT hold: the same sentence on the path where approve
RETURNS a failure that is filed UNKNOWN (``CLOSE FAILED - position remains
OPEN ... (outcome UNKNOWN)``). That line is pinned word for word, as the only
ERROR of the executor in exactly this state, by
``tests/test_approve_exit_orders.py::
test_the_executors_stale_close_is_filed_as_it_always_was_when_its_row_cannot_be_read_after_the_sweep``,
so that half went back to the owner.
"""
from __future__ import annotations

import logging

import pytest

from executor_model_broker import ALPHA, ExecutorHarness
from test_executor_holding_scenarios import OWNER, _open_owned
from test_refusal_commands_parse import commands_in, complaint


@pytest.fixture
def harness():
    """The executor harness with its log HEARD (it silences the executor's logger by default)."""
    with ExecutorHarness(quiet=False) as built:
        yield built


def _errors(caplog) -> list:
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR]


def test_a_close_filed_unknown_after_its_stop_was_cancelled_says_so_in_its_one_error(harness, caplog):
    broker = harness.broker
    broker.hold_manual(ALPHA.conid, 100)
    _open_owned(harness)
    harness.clock.advance(60)
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    broker.faults['approve'] = 'vanish'

    with caplog.at_level(logging.INFO):
        harness.sell(OWNER, ALPHA.conid)

    stuck, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
    assert stuck['status'] == 'UNKNOWN' and not stuck['payload'].get('order_ids')
    assert broker.working_stops(OWNER, ALPHA.conid) == [], 'premise: the stop went before the close was proposed'
    errors = _errors(caplog)
    assert len(errors) == 1, errors
    line = errors[0]
    assert line.startswith(f"auto-executor: submission UNKNOWN for {stuck['intent_id']}: the CLOSE of 140 for "
                           f"{OWNER} conId {ALPHA.conid} is UNCONFIRMED"), line
    assert f"protective stop (order {stop['orderId']}) has been cancelled" in line, line
    assert 'NO stop and NO exit' in line
    commands = commands_in(line)
    assert commands == [f'mmr strategies intents --strategy {OWNER} --conid {ALPHA.conid}',
                        f'mmr strategies resolve-intent {stuck["intent_id"]} --reason "..." --attest']
    assert [complaint(command) for command in commands] == [None, None]

    # ... and it changes nothing that follows: no order, no second line.
    with caplog.at_level(logging.INFO):
        caplog.clear()
        for _ in range(6):
            harness.clock.advance(301)
            harness.manage()
    assert _errors(caplog) == []
    assert broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency')) == []
    waiting, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
    assert (waiting['intent_id'], waiting['status']) == (stuck['intent_id'], 'UNKNOWN')


def test_a_close_that_is_answered_logs_none_of_it(harness, caplog):
    """The control: the same close with the approval answered."""
    broker = harness.broker
    broker.hold_manual(ALPHA.conid, 100)
    _open_owned(harness)
    harness.clock.advance(60)

    with caplog.at_level(logging.INFO):
        harness.sell(OWNER, ALPHA.conid)
        harness.drain()

    assert _errors(caplog) == []
    assert not any('UNCONFIRMED' in record.getMessage() for record in caplog.records)
    sold, = broker.placed(owner=OWNER, action='SELL', kinds=('close',))
    assert sold['totalQuantity'] == 140 and harness.holding(OWNER, ALPHA.conid) is None


def test_an_opening_whose_approval_got_no_answer_keeps_its_line_as_it_was(harness, caplog):
    """The sentence is a close's. An OPENING filed UNKNOWN has no stop to
    lose: its one ERROR is the bare line."""
    harness.broker.faults['approve'] = 'vanish'

    with caplog.at_level(logging.INFO):
        harness.buy(OWNER, ALPHA.conid, 140)

    opening, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='OPEN')
    assert opening['status'] == 'UNKNOWN'
    assert _errors(caplog) == [f"auto-executor: submission UNKNOWN for {opening['intent_id']}"]
