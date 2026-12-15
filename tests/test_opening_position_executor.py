"""The AutoExecutor and a position row with no size (BUG-155; owner decision 72).

``tests/test_opening_position_order_paths.py`` states, at the trader's RPC
handlers, that an order the server classifies as OPENING exposure is refused
when a position row of its instrument states no size - and that one such
order can in truth be a close: a SELL of a holding the account really has,
while the server's own read of the position has no size for it.

This file asks what the EXECUTOR makes of that, through the real stack: the
real ``AutoExecutor`` with its intent store and protective repair, the real
``MMR.propose`` / ``approve``, the proposal store, ``TraderServiceApi`` and
the ``Trader`` over the fake broker (the fixtures of tests/test_auto_executor.py,
the helpers of tests/test_approve_exit_orders.py). ``require_proposal_approval``
is on, as deployed: the executor's order arrives with its approved proposal.

The executor has a position read of its own - before it acts it asks the
trader for a fresh positions request (``execution_snapshot``) - so there are
two reads to say something about:

  the server's   ``Trader.get_positions``: the live table, or MMR's cache
                 before the first sync and when the live read raises. The
                 exit classifier and the valuation read it.
  the executor's the answer to that fresh request.

1. BOTH HAVE NO SIZE for the holding - what one session gives when the
   broker's last word on it has none. The executor is told "unknown", sends
   no close and leaves its stop working. Before this change and after it:
   the executor never sends the order that is newly refused.

2. ONLY THE SERVER'S READ HAS NO SIZE, the executor is told the holding. Two
   reads of one session cannot say that (the fresh request fills the live
   table the server reads first); a fake can. THE ACCEPTED DIFFERENCE, by
   name: the executor cancels its stop and sends its close; to the server the
   SELL is an opening, and it is refused where it used to pass the opening
   gates and go out. The stop cannot be put back while the state lasts - a
   protective order must reduce the position the server reads - so the
   holding has neither a stop nor a close until the read states a size. Then
   the executor's next attempt goes out as an exit.

3. THE SAME, WITH THE SERVER'S READ FAILING instead: stop cancelled, close
   refused in the same words, stop not put back - before this change and
   after it. A size-less row now means what a failed read always meant; the
   state in (2) is not new, it has one more way in.

4. AN ENTRY beside a size-less row is refused and filed REJECTED: the next
   BUY signal after the read states a size opens.
"""
from __future__ import annotations

from unittest.mock import AsyncMock

import pandas as pd
import pytest
from ib_async import Position

from test_approve_exit_orders import (
    CLOSES, EXECUTOR, PROTECTED, PROTECTED_AND_THE_STOP_CANCELLED, _a_protected_holding, _decided, _holding,
    _intents, _passes, _the_wait_after_a_second_refusal_outlasts_the_test, _the_wait_has_run_out, placed,
    record_the_wire,
)
from test_auto_executor import TS, _freeze_clock, native_protection_owner, native_submit_owner  # noqa: F401
from trader.data.event_store import EventType

UNEVALUABLE = 'Risk gate: aggregate position could not be valued'
ROUTES = ['a SELL signal', "an operator's close"]


def _the_servers_read_has_no_size(ctx, *, the_executor_is_told='the holding'):
    """Arrange the two reads. Returns the server's real read, to put back."""
    server = ctx.server
    real = server.get_positions                      # [Position(account, stock, inventory, 10)]
    if the_executor_is_told == 'the holding':
        server.client.ib.reqPositionsAsync = AsyncMock(side_effect=lambda: real())
    # otherwise the fresh request follows the server's read, as the harness wires it
    server.get_positions = lambda: [Position(server.ib_account, ctx.contract, None, 10)]
    return real


def _the_servers_read_fails(ctx):
    server = ctx.server
    real = server.get_positions
    server.client.ib.reqPositionsAsync = AsyncMock(side_effect=lambda: real())

    def failed():
        raise ConnectionError('positions unreadable')

    server.get_positions = failed
    return real


def _the_classifiers_reader_put_back(ctx):
    """The tree before this change (tests/test_opening_position_order_paths.py)."""
    ctx.server._opening_position_read = lambda conid: (ctx.server._signed_position(conid),) * 2


def _exit_stamps(ctx) -> dict:
    """order id -> did the server stamp its submission exit-class."""
    events = ctx.server.event_store.query_since(pd.Timestamp('2000-01-01').to_pydatetime(), EventType.ORDER_SUBMITTED)
    return {event.order_id: bool(event.metadata.get('exit_class')) for event in events}


def _close(ctx, route):
    opened_with, request = CLOSES[route]
    wire = _a_protected_holding(ctx, **opened_with)
    return wire, request


# --------------------------------------------------------------------------
# 1. Both reads have no size: the executor sends nothing, before and after
# --------------------------------------------------------------------------

@pytest.mark.parametrize('reader', ['as it is', 'the classifier\'s reader put back'])
@pytest.mark.parametrize('route', ROUTES)
def test_the_executor_sends_no_close_while_the_brokers_last_word_on_its_holding_has_no_size(
        native_protection_owner, route, reader):  # noqa: F811
    ctx = native_protection_owner
    wire, request = _close(ctx, route)
    if reader != 'as it is':
        _the_classifiers_reader_put_back(ctx)
    _the_servers_read_has_no_size(ctx, the_executor_is_told='no size either')

    request(ctx)
    _passes(ctx, 3)

    assert wire == PROTECTED                         # the entry and the stop: no cancel, no SELL
    assert _holding(ctx) == dict(holding=40.0, lots=1, tracked_stop=2, working_stops=[[2, 40.0]], inventory=140.0)
    assert ['CLOSE', 'WAITING', None, None] in _intents(ctx)


# --------------------------------------------------------------------------
# 2. Only the server's read has no size: the accepted difference
# --------------------------------------------------------------------------

@pytest.mark.parametrize('route', ROUTES)
def test_before_this_change_the_executors_close_went_out_there_as_an_opening(
        native_protection_owner, route):  # noqa: F811
    ctx = native_protection_owner
    wire, request = _close(ctx, route)
    _the_classifiers_reader_put_back(ctx)
    _the_servers_read_has_no_size(ctx)

    request(ctx)
    _passes(ctx, 3)

    assert wire == PROTECTED_AND_THE_STOP_CANCELLED + [placed(3, 'SELL', 'MKT', 40, owner=EXECUTOR)]
    # ... through the opening gates, not as an exit: the server read no position to reduce.
    assert _exit_stamps(ctx)[3] is False


@pytest.mark.parametrize('route', ROUTES)
def test_the_executors_close_is_refused_there_and_goes_out_as_an_exit_once_the_read_states_the_size(
        native_protection_owner, monkeypatch, route):  # noqa: F811
    """The option the owner chose in decision 72: "Newly REFUSED - an opening
    order in that instrument before the first positions sync". The stop was
    cancelled for the close, as on every close; it is not put back while the
    server reads no position (a stop there would not be a reduction); nothing
    is sold. When the read states the size the executor's next attempt is an
    exit and goes out."""
    ctx = native_protection_owner
    wire, request = _close(ctx, route)
    # A refused close and a refused stop are each retried once at once and
    # then spaced by wall-clock seconds; the second wait is taken out of the
    # clock's hands so that "twice" below does not depend on a busy machine.
    _the_wait_after_a_second_refusal_outlasts_the_test(ctx, monkeypatch)
    real = _the_servers_read_has_no_size(ctx)

    request(ctx)
    _passes(ctx, 3)

    assert wire == PROTECTED_AND_THE_STOP_CANCELLED                  # BUY 40, STP 40, CANCEL 2 - and no SELL
    assert _holding(ctx) == dict(holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0)
    assert [decision[1:] for decision in _decided(ctx)[1:]] == [('close_failed', UNEVALUABLE)] * 2
    filed = _intents(ctx)
    assert [intent[:2] for intent in filed if intent[0] == 'CLOSE'] == [['CLOSE', 'REJECTED']] * 2
    assert [intent[:2] for intent in filed if intent[0] == 'PROTECTIVE'] == [
        ['PROTECTIVE', 'CANCELLED'], ['PROTECTIVE', 'REJECTED'], ['PROTECTIVE', 'REJECTED']]

    # The state ends: the server's read states the 140 the account holds.
    ctx.server.get_positions = real
    _the_wait_has_run_out(ctx)
    _passes(ctx, 2)

    assert wire == PROTECTED_AND_THE_STOP_CANCELLED + [placed(3, 'SELL', 'MKT', 40, owner=EXECUTOR)]
    assert _exit_stamps(ctx)[3] is True                              # an exit: no gate was asked
    assert ['CLOSE', 'WORKING', 4, [3]] in _intents(ctx)


# --------------------------------------------------------------------------
# 3. The server's read FAILS: the same, before and after
# --------------------------------------------------------------------------

@pytest.mark.parametrize('reader', ['as it is', 'the classifier\'s reader put back'])
@pytest.mark.parametrize('route', ROUTES)
def test_a_position_read_that_fails_did_and_does_the_same_to_that_close(
        native_protection_owner, monkeypatch, route, reader):  # noqa: F811
    """What (2) is measured against. With the server's position read failing
    the executor's SELL is an opening to the server as well, its exposure
    cannot be valued, and it is refused - stop cancelled, not put back - on
    the tree before this change exactly as on this one."""
    ctx = native_protection_owner
    wire, request = _close(ctx, route)
    _the_wait_after_a_second_refusal_outlasts_the_test(ctx, monkeypatch)
    if reader != 'as it is':
        _the_classifiers_reader_put_back(ctx)
    _the_servers_read_fails(ctx)

    request(ctx)
    _passes(ctx, 3)

    assert wire == PROTECTED_AND_THE_STOP_CANCELLED
    assert _holding(ctx) == dict(holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0)
    assert [decision[1:] for decision in _decided(ctx)[1:]] == [('close_failed', UNEVALUABLE)] * 2


# --------------------------------------------------------------------------
# 4. An entry
# --------------------------------------------------------------------------

@pytest.mark.parametrize('the_executor_is_told', ['the holding', 'no size either'])
def test_an_entry_beside_a_size_less_row_is_refused_and_the_next_signal_opens_once_the_size_is_stated(
        native_protection_owner, the_executor_is_told):  # noqa: F811
    """An opening proper. It was placed (judged as if nothing were held); it
    is refused, filed REJECTED - nothing was sent, the instrument is free -
    and a BUY signal on a later bar opens when the read states a size."""
    ctx = native_protection_owner
    wire = record_the_wire(ctx.server)
    real = _the_servers_read_has_no_size(ctx, the_executor_is_told=the_executor_is_told)

    ctx.manager._process_signal(ctx.work(quantity=40))
    _passes(ctx, 2)

    assert wire == []
    if the_executor_is_told == 'no size either':
        # Integration (batch 19), for fix unit D68 (owner decision 59, the U24
        # rider: "the executor sends no entry on a position read that ... lists
        # a row with no finite size ... Nothing proposed, no intent, one
        # `refused` bar-log row per bar"). The executor's OWN read lists the
        # size-less row here, so the entry is refused by the executor before
        # the server is asked: it was filed [['OPEN', 'REJECTED', 1, None]]
        # and decided ('BUY', 'open_failed', UNEVALUABLE) - the server's
        # refusal - and is the executor's now. Nothing is sent either way, and
        # the next signal opens once the size is stated, as asserted below.
        assert _intents(ctx) == []
        assert _decided(ctx) == [('BUY', 'refused', 'a position row has no size that can be read: an automated '
                                                    'entry is not sent on it')]
    else:
        assert _intents(ctx) == [['OPEN', 'REJECTED', 1, None]]
        assert _decided(ctx) == [('BUY', 'open_failed', UNEVALUABLE)]

    ctx.server.get_positions = real
    ctx.manager._process_signal(ctx.work(quantity=40, bar_ts=TS + pd.Timedelta(minutes=1)))
    assert wire == [placed(1, 'BUY', 'MKT', 40, owner=EXECUTOR)]


def test_before_this_change_that_entry_was_placed(native_protection_owner):  # noqa: F811
    ctx = native_protection_owner
    wire = record_the_wire(ctx.server)
    _the_classifiers_reader_put_back(ctx)
    _the_servers_read_has_no_size(ctx)

    ctx.manager._process_signal(ctx.work(quantity=40))

    assert wire == [placed(1, 'BUY', 'MKT', 40, owner=EXECUTOR)]
