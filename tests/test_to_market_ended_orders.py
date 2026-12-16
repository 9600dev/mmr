"""`to-market` of an order that has already ended: the table, the answer, and what did not change.

BUG-32: ``MMR.to_market`` checked that the order was in the book and was not a
market order - never that it was still working. The book keeps every order it
has seen. For one that had ended, the server's cancel answers success (ib_async
hands back the Trade of a finished order), the wait for the cancel saw the
ended status at once, and what the order had left unfilled went out at market.

The owner's decision (39, 2026-12-13): "Refuse both: also when the re-issue
would reduce a position" - there is no order to convert, `mmr close` exits
now, and the re-issue also cancels the operator's own stop. The repair is one
question asked of the SDK's FIRST look at the order: has it ended? Three
things are held here; the state machines are in tests/test_to_market_machine.py
and what reaches the broker through the real stack is in
tests/test_to_market_at_the_broker.py.

1. THE TABLE. Every status ib_async can give an order, and two it cannot (no
   status at all, and a word nobody knows), x where the position is (flat, on
   the order's side, on the other side, unreadable) x BUY and SELL x the
   approval policy on and off x how much of the order had filled and how IB
   reported it x a limit order and a stop. For the four statuses that mean
   the order has ended - Cancelled, ApiCancelled, Inactive, Filled - nothing
   is cancelled and nothing is placed, in every cell. For every other status
   the command does exactly what it did before the repair.

2. THE ANSWER. A failure that says nothing was sent (``not_submitted``), names
   the order, its status and `mmr close <symbol> --conid <conId>` - a command
   the CLI has, typed as it is written, for the instrument of that order.

3. WHAT DID NOT CHANGE. ``_to_market_at_89411c5`` below is ``MMR.to_market``
   as it stood at commit ee53b18 (the same text at 9081610, the commit the
   repair was built on), verbatim. Two identical floors are built for every
   case; one is asked through the SDK as it is now, the other through the
   function as it was. For an order that is still working at the first look -
   and for any market order - the two must agree on everything that can be
   observed: the answer and its words, every RPC call and its arguments in
   order, every cancel request, every replacement placed, and the state every
   order is left in. The table states that for a broker that confirms the
   cancel; the property at the end states it for a broker that fills, ends
   orders, stays silent or stops answering in the middle of the command.

IF `to_market` IS CHANGED ON PURPOSE for an order that is still working (a new
check before the cancel, a field added to the answer): change
``_to_market_at_89411c5`` in the same commit and say so. A difference this
file reports is otherwise an unintended change to how a working order is
converted.

CHANGED ON PURPOSE, ONCE (2026-12-15; owner decision 7, "openings only"): a
working order whose market replacement would OPEN - the position was read, and
the order does not reduce it - is converted only when the server calls the
instrument's quote usable for an opening, and the server is asked BEFORE the
cancel (``get_opening_quote``, a read). The same lines were added to
``_to_market_at_89411c5``, which from that block on is no longer the text of
ee53b18. In this file the server's quote is always usable, so both functions
make the same two extra reads and then do what they did; what the question
changes is in tests/test_to_market_asks_before_it_cancels.py. A currency pair
is not asked (the server does not value a pair given as a quantity on a
quote): the two lines that say so are in the frozen copy as well.
"""
import ast
import collections
import contextlib
import io
import itertools
import json
import logging
import re
import shlex
import types
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Optional

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import Order, OrderStatus, Position

import trader
from command_harness import _the_cli, no_role_and_no_key, run_cli, sdk_over
from test_to_market_machine import AMD, CLIENT_ID, DEAD, Floor, SHOP
from trader.sdk import MMR, SuccessFail, Trade, consume, num, num_or_none

ENDED = ('Cancelled', 'ApiCancelled', 'Inactive', 'Filled')
# Every other status ib_async has, and two it does not: an order whose status
# is empty, and a word nobody knows. None of them says the order has ended.
NOT_ENDED = ('PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel', 'ValidationError',
             'ApiUpdate', 'Disconnected', '', 'NotAStatus')


@pytest.fixture(autouse=True)
def _quiet_and_unrestricted():
    """The server side logs every cancel through a console handler; thousands of
    cases do not need the text."""
    logging.disable(logging.CRITICAL)
    try:
        with no_role_and_no_key():
            yield
    finally:
        logging.disable(logging.NOTSET)


# --------------------------------------------------------------------------
# The frozen copy. Do not "tidy" it: its value is that it is the old text.
# --------------------------------------------------------------------------

def _to_market_at_89411c5(self, order_id: int) -> SuccessFail:
    """Cancel an open limit order and re-place as market, preserving stop-loss children."""
    trades_raw: dict[int, list[Trade]] = self._rpc.rpc(
        return_type=dict[int, list[Trade]]
    ).get_trades()

    if not trades_raw or order_id not in trades_raw:
        return SuccessFail.fail(error=f'Order #{order_id} not found')

    trade = trades_raw[order_id][0]
    contract = trade.contract
    order = trade.order
    action = order.action

    if order.orderType == 'MKT':
        return SuccessFail.fail(error=f'Order #{order_id} is already a market order')

    def _remaining(tr) -> float:
        # Replace only the UNFILLED portion. totalQuantity is the original
        # order size; using it double-counts anything already filled and
        # oversizes the resulting position.
        st = getattr(tr, 'orderStatus', None)
        total = num(tr.order.totalQuantity, 0.0)
        try:
            rem = getattr(st, 'remaining', None)
            rem = float(rem) if rem is not None else None
        except (TypeError, ValueError):
            rem = None
        try:
            filled = float(getattr(st, 'filled', 0.0) or 0.0)
        except (TypeError, ValueError):
            filled = 0.0
        # Unpopulated status (fresh/unacked order): treat as fully unfilled.
        if (rem is None or rem == 0.0) and filled == 0.0:
            return total
        if rem is not None and rem > 0.0:
            return rem
        return total - filled

    remaining = _remaining(trade)
    if remaining <= 0:
        return SuccessFail.fail(
            error=f'Order #{order_id} has no unfilled quantity to convert to market')

    # Find stop-loss child (parentId == this order)
    stop_price = None
    for tid, tlist in trades_raw.items():
        child = tlist[0]
        if child.order.parentId == order_id and child.order.orderType in ('STP', 'STP LMT'):
            # A float: it goes into an ExecutionSpec, which crosses RPC
            # and is stored with the proposal.
            stop_price = num_or_none(child.order.auxPrice)
            break

    # Will the replacement be PLACEABLE? Decide before cancelling anything.
    # With require_proposal_approval on, an order that opens exposure needs
    # an approved proposal matching it exactly, and a market replacement
    # never matches the original limit proposal — so the cancel went
    # through and the replacement was refused: the order was simply gone
    # (and its bracket children with it). A reduction of a held position is
    # exit-class and is not gated.
    if not self._entry_reduces_position(getattr(contract, 'conId', 0), action):
        if self._approval_required():
            return SuccessFail.never_sent(error=(
                f'Order #{order_id} was NOT cancelled: it opens exposure and '
                f'require_proposal_approval is on, so a market replacement would be '
                f'refused. Cancel it and re-propose at market instead '
                f'(`mmr cancel {order_id}`, then `mmr propose ... --market`).'))
        # (2026-12-15, changed on purpose with the method: see the docstring of this file.)
        is_pair = str(getattr(contract, 'secType', '') or '').upper() == 'CASH'
        held = None if is_pair else self._held_quantity(getattr(contract, 'conId', 0))
        if held is not None and not (held > 0 if str(action).upper() == 'SELL' else held < 0):
            try:
                quote = self._opening_quote_for(contract)
            except Exception as ex:
                quote = {'usable': False, 'reason': (
                    f'the trader service could not be asked ({type(ex).__name__}: {ex})')}
            if not quote['usable']:
                return SuccessFail.never_sent(error=(
                    f'Order #{order_id} was NOT cancelled: its market replacement would open and '
                    f'{getattr(contract, "symbol", "") or "the instrument"} has no quote it can be '
                    f'valued on - {quote["reason"]}.'))

    # Cancel parent (IB auto-cancels bracket children) and REQUIRE the cancel
    # to be accepted before placing the market order — otherwise a cancel that
    # is rejected because the limit just filled would leave both orders live
    # and double the position.
    cancel_result = self.cancel(order_id)
    if not getattr(cancel_result, 'is_success', lambda: True)():
        return SuccessFail.fail(
            error=(f'Order #{order_id}: cancel not confirmed '
                   f'({getattr(cancel_result, "error", "?")}); not placing market '
                   f'order to avoid double execution'))

    # The cancel above was only REQUESTED: the order stays `PendingCancel`
    # until the broker confirms (about 0.3 s on a quiet day). Wait for the
    # order to END before placing anything. Two reasons, both found live
    # (2026-12-08, `to-market` of a resting sell limit):
    #   * the server still counts a pending-cancel order as a working
    #     reduction, so the replacement was DEFERRED behind the very order
    #     it replaces — the limit was gone and nothing was placed;
    #   * a cancel that loses the race to a fill would otherwise leave the
    #     fill AND the market order (the double execution the comment above
    #     is about).
    # The same read picks up any fill that landed during cancellation.
    import time
    final_status = ''
    deadline = time.monotonic() + self.TO_MARKET_CANCEL_WAIT_S
    while True:
        try:
            trades_after = self._rpc.rpc(
                return_type=dict[int, list[Trade]]
            ).get_trades()
        except Exception as ex:
            return SuccessFail.fail(error=(
                f'Order #{order_id}: cancel requested, but its outcome could not be read '
                f'({type(ex).__name__}: {ex}); no market order placed. Check `mmr orders`.'))
        current = (trades_after or {}).get(order_id)
        if current:
            final_status = str(getattr(getattr(current[0], 'orderStatus', None), 'status', '') or '')
            remaining = _remaining(current[0])
            if final_status == 'Filled':
                remaining = 0.0
        if final_status in self._ENDED_ORDER_STATUSES:
            break
        if time.monotonic() >= deadline:
            return SuccessFail.fail(error=(
                f'Order #{order_id}: cancel requested but not confirmed by the broker within '
                f'{self.TO_MARKET_CANCEL_WAIT_S:g}s (status {final_status or "unknown"}); no market '
                f'order placed, to avoid executing twice. Check `mmr orders`, then `mmr close` or retry.'))
        time.sleep(0.2)
    if remaining <= 0:
        return SuccessFail.fail(
            error=f'Order #{order_id} filled during cancellation; nothing left to convert')

    # Build execution spec and re-place the remaining quantity as market
    from trader.trading.proposal import ExecutionSpec
    if stop_price:
        spec = ExecutionSpec(order_type='MARKET', exit_type='STOP_LOSS', stop_loss_price=stop_price)
    else:
        spec = ExecutionSpec(order_type='MARKET')

    # The replacement belongs to whoever owned the order it replaces. It
    # used to be stamped 'to_market', which is its own owner class at the
    # placement chokepoint: the operator's own protective stop on the same
    # position was then "owned elsewhere" and the replacement was DEFERRED
    # behind it instead of displacing it as a `sell --market` would.
    from trader.trading.order_reference import split_order_reference
    owner = split_order_reference(str(getattr(order, 'orderRef', '') or ''))[0] or 'global'
    return consume(
        self._rpc.rpc(return_type=SuccessFail[list[Trade]]).place_expressive_order(
            contract=contract,
            action=action,
            quantity=remaining,
            execution_spec=spec.to_dict(),
            algo_name=owner,
        )
    )


# --------------------------------------------------------------------------
# One order in one book, asked the new way and the old
# --------------------------------------------------------------------------

@dataclass(frozen=True)
class Case:
    """One order of AMD's, and what the broker does while the command runs."""
    status: str                             # what the order reads at the SDK's first look
    held: int                               # AMD shares held before the order traded (signed)
    side: str
    approval: bool = False                  # opens need an approved proposal
    positions_readable: bool = True
    policy_readable: bool = True
    order_type: str = 'LMT'
    total: int = 50
    filled: int = 0                         # shares executed before the command
    quantities: str = 'reported'            # how IB filled in the status: reported / missing / zero / unreported
    before_cancel: Optional[tuple] = None   # what the broker does between the first look and the cancel
    script: tuple = (('end', 'Cancelled', 'reported'),)     # ... and before each read after it


def _build(case: Case):
    """The floor of ``case``, with its order as the SDK will first read it."""
    floor = Floor({AMD.conId: case.held, SHOP.conId: 200}, approval_required=case.approval)
    floor.rest('SELL', 200, contract=SHOP, order_type='STP')            # another instrument's stop
    reported = 'reported' if case.quantities == 'unreported' else case.quantities
    order = floor.rest(case.side, case.total, order_type=case.order_type, quantities=reported)
    if case.status == 'Filled':
        floor.fill(order, order.left, reported)
    elif case.filled:
        floor.fill(order, case.filled, reported)
    if order.status != case.status:
        order.status = case.status
        floor._report(order, reported)
    if case.quantities == 'unreported':     # the status has arrived and no quantity with it
        floor.ib.wrapper.orderStatus(order.order_id, case.status, None, None, None, 0, 0, None, CLIENT_ID, '')
    floor.positions_unreadable = not case.positions_readable
    if not case.policy_readable:
        def unreachable():
            raise TimeoutError('get_status timed out')
        floor.get_status = unreachable
        floor.mmr._container.config.side_effect = OSError('trader.yaml: permission denied')
    assert floor.trade(order.order_id).orderStatus.status == case.status
    return floor, order


def _situation(floor, order, case) -> str:
    """What the market replacement of the order would do to the position, as the SDK can know it."""
    if not case.positions_readable:
        return 'unreadable'
    held = floor.positions.get(AMD.conId, 0)
    if held == 0:
        return 'open'
    return 'reduce' if (held > 0) == (order.side == 'SELL') else 'add'


def _observed(floor, result) -> dict:
    """Everything of one command that can be observed from outside the SDK."""
    return dict(
        success=result.is_success(), error=result.error, not_submitted=result.not_submitted,
        exception=repr(result.exception), warnings=list(result.warnings),
        answer=[(trade.order.orderId, trade.order.action, float(trade.order.totalQuantity), trade.order.orderType)
                for trade in (result.obj or [])],
        calls=[(call.method, {name: repr(value) for name, value in call.arguments.items()})
               for call in floor.rpc.calls],
        cancel_requests=list(floor.cancel_requests),
        placed=[(replaced.order_id, placed.order_id, placed.side, placed.total, placed.order_type,
                 placed.contract.conId, placed.owner, placed.spec) for replaced, placed in floor.replacements],
        orders={order_id: (order.status, order.filled, order.total, order.order_type)
                for order_id, order in floor.orders.items()},
        book={order_id: floor.trade(order_id).orderStatus.status for order_id in floor.orders},
        a_read_failed=floor.unreadable)


def _run(case: Case, as_it_was: bool = False):
    floor, order = _build(case)
    if as_it_was:
        floor.mmr.to_market = types.MethodType(_to_market_at_89411c5, floor.mmr)
    result = floor.to_market(order, before_cancel=case.before_cancel, script=list(case.script))
    return floor, order, result


def _nothing_was_sent(floor, order, result, case):
    """The whole of what an ended order is owed: no cancel request, no replacement, no call
    that can place, change or cancel anything, the order left as it was, and an answer that
    says so."""
    assert not result.is_success() and result.not_submitted is True, case
    assert floor.cancel_requests == [] and floor.replacements == [], case
    assert floor.rpc.changes() == [], case
    assert order.status == case.status and floor.trade(order.order_id).orderStatus.status == case.status, case
    assert f'Order #{order.order_id} has already ended (status {case.status})' in result.error, case
    assert 'Nothing was cancelled or placed' in result.error, case
    assert f'`mmr close AMD --conid {AMD.conId}`' in result.error, case


def _cells(status: str):
    """Every cell of the table for one status."""
    for (held, readable), side, approval in itertools.product(
            ((200, True), (0, True), (-200, True), (200, False), (-200, False)), ('BUY', 'SELL'), (False, True)):
        common = dict(status=status, held=held, positions_readable=readable, side=side, approval=approval)
        if status == 'Filled':
            for quantities in ('reported', 'missing', 'zero', 'unreported'):
                yield Case(quantities=quantities, **common)
        else:
            for filled, quantities in itertools.product((0, 20), ('reported', 'missing', 'zero')):
                yield Case(filled=filled, quantities=quantities, **common)
        yield Case(order_type='STP', **common)


# --------------------------------------------------------------------------
# 1. The table
# --------------------------------------------------------------------------

def test_the_table_has_every_status_ib_async_has():
    """A status a later ib_async adds is in neither list: it fails here instead of being
    left out of the table."""
    assert set(ENDED) == OrderStatus.DoneStates == MMR._ENDED_ORDER_STATUSES
    assert set(NOT_ENDED) - {'', 'NotAStatus'} == OrderStatus.ActiveStates | OrderStatus.UncertainStates
    assert set(DEAD) == set(ENDED) - {'Filled'}
    every_word = {value for name, value in vars(OrderStatus).items()
                  if isinstance(value, str) and name[:1].isupper() and name == value}
    assert every_word == set(ENDED) | (set(NOT_ENDED) - {'', 'NotAStatus'})


@pytest.mark.parametrize('status', ENDED)
def test_an_order_that_has_ended_is_neither_cancelled_nor_replaced(status):
    """Long, flat, short or unreadable; BUY or SELL; approval required or not; nothing
    filled, part filled, or filled with its quantities reported, missing or zero; a limit
    order or a stop. Nothing is sent in any cell - in particular not in the cells where the
    replacement would have REDUCED the position."""
    cells, reducing = collections.Counter(), set()
    for case in _cells(status):
        floor, order, result = _run(case)
        _nothing_was_sent(floor, order, result, case)
        situation = _situation(floor, order, case)
        cells[situation] += 1
        if situation == 'reduce':
            reducing.add((case.side, case.approval, case.order_type))
    # What the replacement would have done to the position, cell by cell. (An order that
    # traded from flat has made a position on its own side: what it left would add to it.)
    assert cells == ({'reduce': 20, 'add': 40, 'unreadable': 40} if status == 'Filled' else
                     {'reduce': 28, 'add': 40, 'open': 16, 'unreadable': 56})
    assert reducing == set(itertools.product(('BUY', 'SELL'), (False, True), ('LMT', 'STP')))


@pytest.mark.parametrize('status', NOT_ENDED, ids=[status or 'no status' for status in NOT_ENDED])
def test_an_order_that_has_not_ended_is_converted_exactly_as_before(status):
    """The same table for every other status, against the function as it was: the same
    answer, the same calls, the same cancel request, the same replacement."""
    converted = left_alone = 0
    for case in _cells(status):
        now, then = _observed(*_run(case)[::2]), _observed(*_run(case, as_it_was=True)[::2])
        assert now == then, case
        converted += bool(now['placed'])
        left_alone += not now['cancel_requests']
    # Not a table of refusals: 84 of the 140 cells end in a replacement at market, and the
    # 56 whose replacement could not have been authorised are not even cancelled.
    assert (converted, left_alone) == (84, 56)


@pytest.mark.parametrize('status', ENDED + NOT_ENDED, ids=[status or 'no status' for status in ENDED + NOT_ENDED])
def test_a_market_order_is_told_that_it_is_one_whatever_its_status(status):
    """An order that is already a market order was never converted, working or ended; the
    question about its type is asked first and is answered as it was."""
    for held, side, approval in itertools.product((200, 0, -200), ('BUY', 'SELL'), (False, True)):
        case = Case(status=status, held=held, side=side, approval=approval, order_type='MKT')
        floor, _order, result = _run(case)
        assert not result.is_success() and 'already a market order' in result.error
        assert floor.cancel_requests == [] and floor.replacements == [] and floor.rpc.changes() == []
        assert _observed(floor, result) == _observed(*_run(case, as_it_was=True)[::2]), case


# --------------------------------------------------------------------------
# 2. The answer
# --------------------------------------------------------------------------

def _floor(held=50, **kwargs):
    return Floor({AMD.conId: held, SHOP.conId: 200}, **kwargs)


_COMMAND = re.compile(r'`(mmr [^`]*)`')
_PARSER = None


def _parsed(command: str):
    """``command`` as the CLI's own parser reads it (SystemExit if it has no such command)."""
    global _PARSER
    if _PARSER is None:
        _PARSER = _the_cli().build_parser()
    words = shlex.split(command)
    assert words[0] == 'mmr'
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        return _PARSER.parse_args(words[1:])


class TestTheAnswer:

    @pytest.mark.parametrize('status', ENDED)
    def test_it_is_a_failure_that_says_nothing_was_sent(self, status):
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.fill(order, 50) if status == 'Filled' else floor.end(order, status)

        result = floor.to_market(order)

        assert not result.is_success()
        assert result.not_submitted is True             # SuccessFail.never_sent: provably nothing was sent
        assert result.obj is None and result.exception is None

    @pytest.mark.parametrize('status', ENDED)
    def test_it_names_the_order_its_status_and_the_command_that_exits_now(self, status):
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.fill(order, 50) if status == 'Filled' else floor.end(order, status)

        said = floor.to_market(order).error

        assert said.startswith(f'Order #{order.order_id} has already ended (status {status})')
        assert 'Nothing was cancelled or placed' in said
        assert _COMMAND.findall(said) == [f'mmr close AMD --conid {AMD.conId}']

    def test_the_command_it_names_is_one_the_cli_has(self):
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.end(order, 'Cancelled')

        (command,) = _COMMAND.findall(floor.to_market(order).error)
        args = _parsed(command)

        assert (args.command, args.target, args.conid, args.quantity) == ('close', 'AMD', AMD.conId, None)

    def test_it_names_the_instrument_of_the_order_not_only_its_ticker(self):
        """A dead order on an AMD call. A position in the call is listed under the option's
        own name ('AMD   270115C00200000'), so `close AMD` alone would look for the STOCK -
        and close it, if it is held. The command carries the conId of the order's own
        contract, which is what `close` matches a position by when it is given one."""
        floor = _floor()
        order = floor.rest('SELL', 3)
        floor.end(order, 'Cancelled')
        floor.trade(order.order_id).contract = types.SimpleNamespace(
            conId=700001, symbol='AMD', secType='OPT', localSymbol='AMD   270115C00200000')

        (command,) = _COMMAND.findall(floor.to_market(order).error)

        assert command == 'mmr close AMD --conid 700001'
        assert _parsed(command).conid == 700001

    @pytest.mark.parametrize('con_id', [0, None, '', 'not a number', -4391])
    def test_a_contract_with_no_usable_conid_is_named_by_its_ticker_alone(self, con_id):
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.end(order, 'Cancelled')
        floor.trade(order.order_id).contract = types.SimpleNamespace(conId=con_id, symbol='AMD')

        result = floor.to_market(order)

        assert _COMMAND.findall(result.error) == ['mmr close AMD']
        assert result.not_submitted is True and floor.cancel_requests == [] and floor.replacements == []

    @pytest.mark.parametrize('symbol', ['', None])
    def test_an_order_whose_contract_has_no_symbol_is_still_told_a_command_that_parses(self, symbol):
        """A message names only what can be typed: with no ticker to put there it says
        SYMBOL, the placeholder the other instructions use."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.end(order, 'Cancelled')
        floor.trade(order.order_id).contract = types.SimpleNamespace(conId=AMD.conId, symbol=symbol)

        said = floor.to_market(order).error

        assert _COMMAND.findall(said) == [f'mmr close SYMBOL --conid {AMD.conId}']
        args = _parsed(f'mmr close SYMBOL --conid {AMD.conId}')
        assert (args.command, args.conid) == ('close', AMD.conId)
        assert floor.cancel_requests == [] and floor.replacements == []

    def test_a_symbol_with_a_space_is_quoted_so_that_the_command_can_be_typed_as_written(self):
        """IB writes a class share as 'BRK B'. Unquoted, the command the answer names would
        be `close BRK` with a stray argument, which the CLI turns away."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.end(order, 'Cancelled')
        floor.trade(order.order_id).contract = types.SimpleNamespace(conId=AMD.conId, symbol='BRK B')

        (command,) = _COMMAND.findall(floor.to_market(order).error)
        args = _parsed(command)

        assert command == f"mmr close 'BRK B' --conid {AMD.conId}"
        assert (args.command, args.target, args.conid) == ('close', 'BRK B', AMD.conId)
        with pytest.raises(SystemExit):
            _parsed(f'mmr close BRK B --conid {AMD.conId}')

    @pytest.mark.parametrize('ended', DEAD)
    @pytest.mark.parametrize('filled', [0, 20])
    def test_a_dead_order_is_not_told_that_it_has_no_unfilled_quantity(self, ended, filled):
        """It left 50, or 30, unfilled: what it is told is that there is no ORDER left."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.fill(order, filled)
        floor.end(order, ended)

        said = floor.to_market(order).error

        assert 'no order left to convert' in said and 'no unfilled quantity' not in said

    @pytest.mark.parametrize('quantities', ['reported', 'missing', 'zero'])
    def test_a_filled_order_is_told_that_it_has_no_unfilled_quantity(self, quantities):
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.fill(order, 50, quantities)

        said = floor.to_market(order).error

        assert 'no unfilled quantity' in said and '(status Filled)' in said

    def test_it_takes_one_read_of_the_book_and_needs_neither_the_position_nor_the_policy(self):
        """The question is asked of the first look, before anything else is read. So the
        answer cannot depend on a read that fails: with the positions and the approval
        policy both unreadable an ended order is told the same thing."""
        case = Case(status='Cancelled', held=200, side='SELL', approval=True, positions_readable=False,
                    policy_readable=False)

        floor, order, result = _run(case)

        _nothing_was_sent(floor, order, result, case)
        assert [call.method for call in floor.rpc.calls] == ['get_trades']

    def test_the_operator_reads_it_on_the_command_line(self, capsys):
        """`mmr --json to-market N` of a dead order: one failed result with the reason and
        the command to use, and nothing sent on the way."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.end(order, 'Cancelled')

        run_cli(floor.mmr, ['to-market', order.order_id])

        said = json.loads(capsys.readouterr().out)
        assert said['success'] is False
        assert said['message'].startswith(
            f'to-market failed: Order #{order.order_id} has already ended (status Cancelled)')
        assert f'`mmr close AMD --conid {AMD.conId}`' in said['message']
        assert floor.cancel_requests == [] and floor.replacements == [] and floor.rpc.changes() == []

    @pytest.mark.parametrize('status', ENDED)
    def test_it_uses_none_of_the_words_a_caller_sorts_replies_by(self, status):
        """Callers tell an unknown outcome, a deferral, a half-placed order and a gate's
        refusal apart by their words. This is none of them: nothing was sent, and the flag
        says so."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.fill(order, 50) if status == 'Filled' else floor.end(order, status)

        said = floor.to_market(order).error.lower()

        for word in ('unknown', 'deferred', 'partial', 'timeout', 'timed out', 'connection', 'reject', 'refus',
                     'risk gate', 'margin', 'leverage'):
            assert word not in said, word


class TestTheCommandTypedTwice:
    """`to-market N`, and `to-market N` again. The first converts the order: it is cancelled
    and what it left goes to market. The second names an order that has ended."""

    @pytest.mark.parametrize('first_replacement', ['has filled', 'is still working'])
    def test_the_second_time_nothing_is_sent(self, first_replacement):
        floor = _floor(50)
        order = floor.rest('SELL', 50)
        assert floor.to_market(order, script=[('end', 'Cancelled', 'reported')]).is_success()
        (_, replacement), = floor.replacements
        if first_replacement == 'has filled':
            floor.fill(replacement, 50)                                 # the position is flat

        again = floor.to_market(order)

        assert not again.is_success() and again.not_submitted is True and '(status Cancelled)' in again.error
        assert floor.cancel_requests == [order.order_id] and len(floor.replacements) == 1
        floor.check_nothing_can_execute_twice()

    def test_control_the_function_as_it_was_sent_the_same_shares_to_market_again(self):
        """Why the case is in the file: an order for 50, and 100 executed or working - the
        second 50 with the position already flat."""
        floor = _floor(50)
        floor.mmr.to_market = types.MethodType(_to_market_at_89411c5, floor.mmr)
        order = floor.rest('SELL', 50)
        assert floor.to_market(order, script=[('end', 'Cancelled', 'reported')]).is_success()
        (_, replacement), = floor.replacements
        floor.fill(replacement, 50)

        again = floor.to_market(order)

        assert again.is_success() and floor.positions[AMD.conId] == 0
        assert [(placed.side, placed.total, placed.status) for _, placed in floor.replacements] == [
            ('SELL', 50, 'Filled'), ('SELL', 50, 'Submitted')]
        with pytest.raises(AssertionError, match='100.0 are executed or working'):
            floor.check_nothing_can_execute_twice()


class TestAFilledOrder:
    """`Filled` is one of the four. Before the repair a filled order was turned away by a
    later question - "has it anything left?" - and only when IB had already said how much
    had filled."""

    @pytest.mark.parametrize('filled, remaining', [(None, None), (None, Decimal(0)), (Decimal(0), Decimal(0)),
                                                    (Decimal(0), None), (Decimal(0), Decimal(50))],
                             ids=['neither reported', 'no fill and zero remaining', 'zero and zero',
                                  'zero filled and no remaining', 'as they read while it rested'])
    def test_an_order_that_reads_filled_before_its_quantities_are_reported_is_not_even_cancelled(
            self, filled, remaining):
        """The status says Filled and the quantities have not arrived (ib_async 3 leaves
        them unset until IB sends them), or still read as they did while it rested. Sized
        from those fields the order looks untouched: it used to be sent a cancel request
        and was caught only by the wait that followed."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.fill(order, 50)
        floor.ib.wrapper.orderStatus(order.order_id, 'Filled', filled, remaining, None, 0, 0, None, CLIENT_ID, '')

        result = floor.to_market(order)

        assert not result.is_success() and result.not_submitted is True
        assert floor.cancel_requests == [] and floor.replacements == [] and floor.rpc.changes() == []
        assert '(status Filled)' in result.error

    def test_control_the_function_as_it_was_sent_that_order_a_cancel_request(self):
        """Why the case above is in the file: the same order, through the function as it was."""
        case = Case(status='Filled', held=50, side='SELL', quantities='unreported')

        floor, order, result = _run(case, as_it_was=True)

        assert floor.cancel_requests == [order.order_id] and floor.replacements == []
        assert not result.is_success() and 'filled during cancellation' in result.error


class _ServiceWithAnOrderThatHasNoStatus:
    """A trader_service whose book hands back an order with no status object at all (no
    ib_async Trade is like that; a reply from another build, or a hand-made one, can be)."""

    def __init__(self):
        order = Order(orderId=7, clientId=CLIENT_ID, action='SELL', totalQuantity=50, orderType='LMT', lmtPrice=100)
        self.trade = types.SimpleNamespace(contract=AMD, order=order, orderStatus=None)
        self.cancelled, self.placed = [], []

    def get_trades(self):
        return {7: [self.trade]}

    def get_positions(self):
        return [Position('DU_TO_MARKET', AMD, 50, 100.0)]

    def get_status(self):
        return {'require_proposal_approval': False}

    def cancel_order(self, order_id):
        self.cancelled.append(order_id)
        self.trade.orderStatus = OrderStatus(orderId=7, status='Cancelled', filled=Decimal(0), remaining=Decimal(50))
        return SuccessFail.success()

    def place_expressive_order(self, contract, action, quantity, execution_spec, algo_name='proposal', **_):
        self.placed.append((action, quantity, execution_spec['order_type'], algo_name))
        return SuccessFail.success(obj=[])


@pytest.mark.parametrize('as_it_was', [False, True], ids=['now', 'as it was'])
def test_an_order_with_no_status_at_all_is_not_taken_for_one_that_has_ended(as_it_was):
    """Not knowing is not "ended": the order is cancelled, the cancel is confirmed, and what
    it left goes to market - what the command did with such an order before the repair."""
    service = _ServiceWithAnOrderThatHasNoStatus()
    mmr, _rpc = sdk_over(service)
    if as_it_was:
        mmr.to_market = types.MethodType(_to_market_at_89411c5, mmr)

    result = mmr.to_market(7)

    assert result.is_success()
    assert service.cancelled == [7] and service.placed == [('SELL', 50.0, 'MARKET', 'global')]


class TestTheFirstLookDecides:
    """The question is asked once, of what the SDK first read. An order that ends by itself
    AFTER that - before the cancel arrives - cannot be told from one the cancel ended, and is
    replaced for what it left, as it always was (the state machines require it)."""

    @pytest.mark.parametrize('ended', DEAD)
    def test_an_order_that_ends_after_the_first_look_is_replaced_for_what_it_left(self, ended):
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.fill(order, 20)

        result = floor.to_market(order, before_cancel=('end', ended, 'reported'))

        assert result.is_success()
        assert [(placed.side, placed.total, placed.order_type) for _, placed in floor.replacements] == [
            ('SELL', 30, 'MKT')]

    @pytest.mark.parametrize('ended', DEAD)
    def test_the_same_order_ended_before_the_first_look_is_not(self, ended):
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.fill(order, 20)
        floor.end(order, ended)

        result = floor.to_market(order, before_cancel=('end', ended, 'reported'))

        assert not result.is_success() and result.not_submitted is True
        assert floor.cancel_requests == [] and floor.replacements == []

    def test_an_order_that_fills_after_the_first_look_is_not_replaced_and_is_told_so_as_before(self):
        floor = _floor()
        order = floor.rest('SELL', 50)

        result = floor.to_market(order, before_cancel=('fill', 50, 'reported'))

        assert not result.is_success() and 'filled during cancellation' in result.error
        assert floor.cancel_requests == [order.order_id] and floor.replacements == []


# --------------------------------------------------------------------------
# 3. What did not change: whatever the broker does meanwhile
# --------------------------------------------------------------------------

_quantities = st.sampled_from(['reported', 'missing', 'zero'])
_shares = st.integers(min_value=1, max_value=400)
_broker_event = st.one_of(
    st.just(('quiet',)),
    st.tuples(st.just('fill'), _shares, _quantities),
    st.tuples(st.just('end'), st.sampled_from(DEAD), _quantities),
)
_during_the_wait = st.one_of(_broker_event, st.just(('unreadable',)))


@st.composite
def _cases(draw):
    total = draw(_shares)
    status = draw(st.sampled_from(ENDED + NOT_ENDED))
    script = draw(st.lists(_during_the_wait, max_size=4))
    if draw(st.booleans()):                 # the broker confirms the cancel after whatever came first
        script = script + [('end', draw(st.sampled_from(DEAD)), draw(_quantities))]
    # The approval policy is on in one book of four, and unreadable in one of eight: either
    # refuses every conversion of an opening order before anything is cancelled, and the
    # arithmetic is in the conversions that go on. Half the orders have not traded yet.
    return Case(
        status=status, held=draw(st.sampled_from([-200, 0, 200])), side=draw(st.sampled_from(['BUY', 'SELL'])),
        approval=draw(st.sampled_from([False, False, False, True])),
        positions_readable=draw(st.sampled_from([True, True, False])),
        policy_readable=draw(st.sampled_from([True] * 7 + [False])),
        order_type=draw(st.sampled_from(['LMT', 'LMT', 'LMT', 'LMT', 'STP', 'MKT'])), total=total,
        filled=total if status == 'Filled' else draw(st.one_of(st.just(0), st.integers(min_value=0, max_value=total))),
        quantities=draw(st.sampled_from(['reported', 'reported', 'missing', 'zero', 'unreported'])),
        before_cancel=draw(st.one_of(st.none(), _broker_event)), script=tuple(script))


@settings(max_examples=1000, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(case=_cases())
def test_whatever_the_broker_does_meanwhile_an_ended_order_is_left_alone_and_any_other_is_handled_as_it_was(case):
    """The table again with the rest of the alphabet: any size and any fill, a policy that
    cannot be read, and a broker that fills, ends orders, stays silent or stops answering
    between the SDK's first look and its cancel and during the wait that follows."""
    floor, order, result = _run(case)

    if case.status in ENDED and case.order_type != 'MKT':
        _nothing_was_sent(floor, order, result, case)
    else:
        assert _observed(floor, result) == _observed(*_run(case, as_it_was=True)[::2])


def test_the_frozen_copy_differs_from_the_method_only_where_the_repair_is():
    """The oracle above is worth what its text is worth. Compared statement for statement,
    the method as it is now is the function as it was plus the first-look question (two
    statements after the "already a market order" answer) and a longer docstring."""
    import inspect
    import textwrap

    def statements(function):
        tree = ast.parse(textwrap.dedent(inspect.getsource(function)))
        body = tree.body[0].body
        if isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
            body = body[1:]                                             # the docstring
        return [ast.dump(statement) for statement in body]

    was, now = statements(_to_market_at_89411c5), statements(MMR.to_market)
    added = [index for index, statement in enumerate(now) if statement not in was]

    assert len(now) == len(was) + 2 and added == [added[0], added[0] + 1]
    assert now[:added[0]] + now[added[0] + 2:] == was
    assert 'already a market order' in now[added[0] - 1]                # asked right after that answer
    assert '_ENDED_ORDER_STATUSES' in now[added[0] + 1] and 'never_sent' in now[added[0] + 1]


# --------------------------------------------------------------------------
# Who can call it
# --------------------------------------------------------------------------

def test_the_only_caller_of_to_market_is_the_cli_command():
    """What the repair can change for an exit is bounded by who converts orders: the
    operator's `mmr to-market N`, and nobody else. The executor, the rebalancer, the
    dashboard, the agent helpers and the scheduled scripts never call it, so no automated
    exit passes through the refusal. (Not found: a call made through ``getattr``.)"""
    package = Path(trader.__file__).resolve().parent
    repository = package.parent
    callers = []
    for folder in (package, repository / 'web', repository / 'skills', repository / 'scripts',
                   repository / 'pycron', repository / 'strategies'):
        for path in sorted(folder.rglob('*.py')):
            for node in ast.walk(ast.parse(path.read_text())):
                if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                        and node.func.attr == 'to_market'):
                    callers.append(str(path.relative_to(repository)))
    assert callers == ['trader/mmr_cli.py']
