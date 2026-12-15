"""How the AutoExecutor files a refusal that was RAISED inside the trader - as it stands.

A placement that raises inside ``Trader._run_order_intent`` with no broker order
reserved ends in the wrapper's exception arm. What that arm states is pinned in
tests/test_intent_exception_arm_statement.py: "nothing was sent" for a REJECTED status
on every path, and for a RETRYABLE one (words that carry ``UNKNOWN:`` or ``DEFERRED:``)
on the DIRECT path only. This file is the other half: what the executor then DOES, on
the approve path, where it is the reader of that statement.

Fix unit U19 (BUG-30) first made the statement for RETRYABLE on every path. Each
scenario below was also run on a copy of this tree with that line -

    if status in ('REJECTED', 'RETRYABLE') and _CURRENT_JOURNAL.get() is journal:

- and every docstring says what the copy did. Sections (a), (b) and (c) differ between
the two (every test of them fails on the copy); (d) and (e) do not. On a copy whose
exception arm states nothing at all it is (e) that fails, and nothing else.

THE DIFFERENCE IN (a) TO (c) WAS THE OWNER'S DECISION, AND IT IS TAKEN (decision 19,
2026-12-13): "One mechanism: drop BUG-51's inference from the proposal store; keep the
U19 line narrowed to the direct path; both cases resolved by decision 18's journal rule
on the executor's next pass." The line stays as it is here - no statement for a raised
RETRYABLE refusal on the approve path - and the attempt it leaves UNKNOWN is to be
retired by the TRADER's journal (the claim ended RETRYABLE, nothing reserved), not by a
flag on the reply. That rule is built (``submission_outcome.trader_proof``; fix units
D10 and D11): it is what resolves the opening and the add of (a) and (b) when
strategy_service restarts, what resumes the close of (c), and - in the process that sent
it - what retires an opening whose claim ended REJECTED
(tests/test_intent_unknown_after_clean_refusal.py). The one cell it does NOT cover is
this file's: an OPEN of the RUNNING process whose claim ended RETRYABLE. Decision 18's
recommendation, which the owner took, reads "in the same process for REJECTED only";
decision 19 reads "resolved ... on the executor's next pass". Both cannot hold, the
owner has not been asked which does, and until then the tests of (a) and (b) state what
is: the key is held until a restart or an operator. The last test is the strict xfail
that waits for that answer. It used to state what the copy with U19's line gives (the
attempt REJECTED on the reply's flag); decision 19 ruled that mechanism out, and it now
states decision 19's own words: resolved on the next pass by the trader's journal, filed
RESOLVED, and the next BUY signal opens.

  (a) PRODUCTION'S OWN EVENT. The one place where production code raises a
      marker-worded exception on the approve path before anything is reserved: an
      opening is judged while ANOTHER working BUY on the instrument reports a filled
      quantity that is not a number, and ``Trader.aggregate_position_value`` refuses
      to count it as nothing ('UNKNOWN: competing reduction quantity is unreadable').
      The attempt is filed UNKNOWN: later BUY signals are skipped, the cooldown and
      the strategy's turnover caps are charged for an order that was never sent, and
      nothing in the running process resolves it - a restart of strategy_service
      does, or an operator.
  (b) THE SAME FOR A PYRAMID ADD beside a holding: the stop stays working, a later
      add is skipped - and the holding's exits wait behind the unresolved add, for
      the same restart or the same operator.
  (c) A CLOSE whose placement raises such words once (no production code does: the
      device of U05's own tests) is resumed on the next pass - the recorded proposal,
      one SELL.
  (d) THE RETURNED TWINS of (a) and (c) - the same words, or production's own
      refusal of the same check, handed back as a RESULT - are filed REJECTED, as
      documented and as on the copy: the next BUY opens, the close is re-attempted.
  (e) THE DIRECT PATH. A refused `mmr sell` says that nothing was sent for a
      RETRYABLE status too (BUG-30, kept), and its sentence about the stop it
      cancelled is what U19 made it.

Everything is real except the broker: ``MMR.propose`` / ``approve``, the proposal
store, ``TraderServiceApi``, the ``Trader`` and the ``AutoExecutor`` with its intent
store - the fixtures of tests/test_auto_executor.py and the helpers of
tests/test_approve_exit_orders.py. In (a) and (b) no code of the trader is replaced:
the test changes what the broker reports. In the second twin of (d) the trader's own
check runs as well, wrapped only so that the broker's outage is timed to it.
"""
from __future__ import annotations

import asyncio
import contextlib
import functools
import re

import pandas as pd
import pytest

from test_approve_exit_orders import (
    CLOSES, EXECUTOR, OTHER_STOCK, PRODUCTION_COOLDOWN, PROTECTED, PROTECTED_AND_THE_STOP_CANCELLED, STOCK,
    TURNOVER_CAPS, _a_protected_holding, _a_second_instrument, _a_sell_signal, _decided, _deferred_behind, _holding,
    _in_that_order, _intents, _manage_and_fill_the_close, _openings, _passes, _rows, _seen, _trace, cancelled,
    placed, record_the_wire,
)
from test_auto_executor import TS, _freeze_clock, native_protection_owner, native_submit_owner  # noqa: F401
from test_intent_support import inline_worker
from trader.common.reactivex import SuccessFail
from trader.strategy.auto_executor import AutoExecutor
from trader.trading.proposal import ExecutionSpec

UNREADABLE = 'UNKNOWN: competing reduction quantity is unreadable'             # production's words
RAISED = f'RETRYABLE: intent auto-*: {UNREADABLE}'                             # ...as the exception arm answers
DEVICE = 'UNKNOWN: cancellation coordination pending; no order submitted'      # U05's tests' words, nobody else's
BOOK_UNREADABLE = ('Risk gate: concentration unevaluable — UNKNOWN: working orders unreadable: '
                   'ConnectionError: Not connected')
RESERVED = 'unresolved execution intent reserves exposure'
FLAT = dict(holding=None, lots=None, tracked_stop=None, working_stops=[], inventory=100.0)


# --------------------------------------------------------------------------
# The world
# --------------------------------------------------------------------------

def _the_operators_resting_buy(ctx):
    """The operator's own BUY 5 LMT 9.00, good till cancelled, proposed and approved
    through the real SDK and trader: an order of this account, resting at the
    broker. Returns its Trade."""
    proposal_id, _, _ = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action='BUY', quantity=5,
        execution=ExecutionSpec(order_type='LIMIT', limit_price=9.0, exit_type='NONE', tif='GTC'),
        sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
        metadata={'con_id': ctx.contract.conId})
    reply = ctx.sdk.approve(proposal_id)
    assert reply.is_success(), reply.error
    resting, = [trade for trade in ctx.server.placed if trade.order.orderType == 'LMT']
    return resting


def _resting(order_id, proposal_id) -> list:
    """That order as the broker received it."""
    return placed(order_id, 'BUY', 'LMT', 5, limit=9.0, tif='GTC', owner=f'proposal|mmr:proposal:{proposal_id}')


@contextlib.contextmanager
def _its_fill_report_cannot_be_read(resting):
    """For the duration, the broker's report of the resting order's filled quantity
    is not a number. Nothing else changes, and no code of the trader is replaced."""
    reported = resting.orderStatus.filled
    resting.orderStatus.filled = float('nan')
    try:
        yield
    finally:
        resting.orderStatus.filled = reported


@contextlib.contextmanager
def _the_working_orders_cannot_be_read_when_the_trader_looks(ctx):
    """For the duration, the broker's working orders cannot be read at the moment the
    trader's concentration check reads them - and only then (the executor reads the
    book itself before it asks). The trader's own function runs; what is switched
    around its call is the broker."""
    judged = ctx.server.aggregate_position_value

    def while_the_book_is_dark(contract, action, quantity, order_value):
        readable = ctx.server.client.ib.openTrades

        def not_connected():
            raise ConnectionError('Not connected')

        ctx.server.client.ib.openTrades = not_connected
        try:
            return judged(contract, action, quantity, order_value)
        finally:
            ctx.server.client.ib.openTrades = readable

    ctx.server.aggregate_position_value = while_the_book_is_dark
    try:
        yield
    finally:
        del ctx.server.aggregate_position_value


def _the_trader(ctx, monkeypatch, how, words, action) -> list:
    """THE DEVICE. The strategy's next ``action`` order through the expressive path
    'raises' ``words`` out of ``Trader._place_expressive_order`` before anything is
    reserved - or 'returns' them as a result. Once; anybody else's order, and every
    later one, is placed as it is. Returns the list the hit is recorded in."""
    real = ctx.server._place_expressive_order
    hits = []

    @functools.wraps(real)
    async def armed(*args, **kwargs):
        asked = str(args[1] if len(args) > 1 else kwargs.get('action')).upper()
        if asked == action and kwargs.get('algo_name') == ctx.owner and not hits:
            hits.append(asked)
            if how == 'raises':
                raise RuntimeError(words)
            return SuccessFail.fail(error=words)
        return await real(*args, **kwargs)

    monkeypatch.setattr(ctx.server, '_place_expressive_order', armed)
    return hits


def _answers(ctx, monkeypatch) -> list:
    """What the trader answers the executor's placements, as the executor receives
    it: [side, quantity, placed, the "nothing was sent" flag, the words]."""
    answers = []
    real = ctx.rpc.place_expressive_order

    def recorded(**kwargs):
        reply = real(**kwargs)
        words = None if reply.error is None else re.sub(r'intent auto-[0-9a-f]+', 'intent auto-*', str(reply.error))
        answers.append([str(kwargs['action']), float(kwargs['quantity']), reply.is_success(), reply.not_submitted,
                        words])
        return reply

    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', recorded)
    return answers


@contextlib.contextmanager
def _strategy_service_restarts(ctx):
    """A new AutoExecutor on the same journals and the same proposal store (in
    production they are one file), for the duration. The fixture's executor is put
    back for its teardown and must not be used again."""
    before = ctx.manager
    before.intents.journal.close()
    ctx.manager = AutoExecutor(ctx.path, paper_trading=True, event_store=ctx.events,
                               cooldown_seconds=before.cooldown_seconds, sdk_factory=lambda: ctx.sdk)
    ctx.manager._proposal_store = ctx.proposals
    try:
        yield
    finally:
        ctx.manager.intents.journal.close()
        ctx.manager = before


def _a_buy_signal(ctx, minute, **more) -> None:
    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=minute), **more))


def _fill_the_working_buys(ctx) -> None:
    for trade in [trade for trade in ctx.server.placed if trade.order.action == 'BUY'
                  and trade.order.orderType == 'MKT' and trade.orderStatus.status == 'Submitted']:
        ctx.fill(trade)


def _said(caplog, start) -> list:
    """The executor's own log lines that begin ``auto-executor: <start>``, without
    the random part of an intent id."""
    return [re.sub(r'auto-[0-9a-f]{12,}', 'auto-*', record.getMessage()) for record in caplog.records
            if record.getMessage().startswith(f'auto-executor: {start}')]


def _unresolved_opening(ctx) -> dict:
    opening, = [intent for intent in ctx.manager.intents.all(strategy=ctx.owner, kind='OPEN')
                if intent['status'] == 'UNKNOWN']
    return opening


# --------------------------------------------------------------------------
# (a) Production's own event: an opening judged beside an unreadable fill report
# --------------------------------------------------------------------------

def _an_opening_refused_by_an_unreadable_fill_report(ctx, monkeypatch, **declared) -> tuple:
    """Flat. The operator's BUY 5 LMT is resting (order 1, proposal 1). The strategy
    signals BUY 4 while that order's fill report cannot be read. Returns the wire and
    the trader's answers; the report is readable again afterwards."""
    answers = _answers(ctx, monkeypatch)
    wire = record_the_wire(ctx.server)
    resting = _the_operators_resting_buy(ctx)
    with _its_fill_report_cannot_be_read(resting):
        _a_buy_signal(ctx, 0, **declared)
    return wire, answers


# What there is once that opening has been refused: the operator's order and nothing
# else at the broker, the attempt UNKNOWN, its proposal still APPROVED.
REFUSED_OPENING = dict(wire=[_resting(1, 1)], openings=[[STOCK, 'UNKNOWN', 2, None]],
                       rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'BUY', 'APPROVED', []]])


def _opening_state(ctx, wire) -> dict:
    return dict(wire=list(wire), openings=_openings(ctx), rows=_rows(ctx))


COOLDOWNS = {'no cooldown': (0.0, RESERVED), "production's cooldown": (PRODUCTION_COOLDOWN, 'cooldown active')}


@pytest.mark.parametrize('cooldown', list(COOLDOWNS))
def test_an_opening_refused_by_an_unreadable_fill_report_is_unknown_and_the_next_buy_signals_are_skipped(
        native_submit_owner, monkeypatch, caplog, record_property, cooldown):  # noqa: F811
    """The trader answers 'RETRYABLE: intent auto-*: UNKNOWN: competing reduction
    quantity is unreadable' WITHOUT the statement that nothing was sent (its journal
    says exactly that: RETRYABLE, no order). ``MMR.approve`` hands a reply with
    'UNKNOWN:' in it on untouched, and the executor files the attempt by its words:
    UNKNOWN - "OPEN failed ... (outcome UNKNOWN)". The BUY signals of the next two
    bars are skipped, and nothing but the operator's own order ever reaches the
    broker. Under production's cooldown of 300 s the skip reads "cooldown active":
    the attempt armed it.

    With the line as U19 had it the answer carries the flag, the attempt is filed
    REJECTED - "OPEN failed ... (refused, nothing sent)" - and the next bar's BUY
    opens: BUY MKT 4, order 2, under proposal 3 - also inside the 300 s."""
    ctx = native_submit_owner
    seconds, skipped_as = COOLDOWNS[cooldown]
    ctx.manager.cooldown_seconds = seconds
    wire, answers = _an_opening_refused_by_an_unreadable_fill_report(ctx, monkeypatch)
    refused = _opening_state(ctx, wire)

    _a_buy_signal(ctx, 1)
    _passes(ctx, 3)
    _a_buy_signal(ctx, 2)
    _passes(ctx, 2)

    _trace(record_property, wire, refused=refused, answers=answers, decisions=_decided(ctx),
           openings=_openings(ctx), rows=_rows(ctx))
    assert answers == [['BUY', 5.0, True, False, None], ['BUY', 4.0, False, False, RAISED]]
    assert refused == REFUSED_OPENING
    assert _opening_state(ctx, wire) == REFUSED_OPENING, 'a later BUY signal opened, or something else was sent'
    assert _decided(ctx) == [('BUY', 'open_failed', RAISED), ('BUY', 'skip', skipped_as), ('BUY', 'skip', skipped_as)]
    assert _said(caplog, 'OPEN failed') == [
        f'auto-executor: OPEN failed for native_submit conId 100 (outcome UNKNOWN): {RAISED}']


@pytest.mark.parametrize('cap', list(TURNOVER_CAPS))
def test_that_opening_is_charged_to_the_turnover_cap_and_an_opening_on_a_second_instrument_is_refused(
        native_submit_owner, monkeypatch, record_property, cap):  # noqa: F811
    """The strategy's manifest declares ONE opening a day (or an hour). Its opening
    on the first instrument is refused as above; one bar later it signals BUY on a
    second instrument, and one bar later again on the first. The unresolved attempt
    is charged to the cap: the second instrument's BUY is refused - "manifest:
    max_opening_orders_per_day 1 reached (1 opens in last 24h)", or the hourly words
    - and the first instrument's is skipped. Nothing is sent.

    With the line as U19 had it nothing is charged: BUY MKT 4 goes out on the
    second instrument (order 2, conId 300, proposal 3) - an opening the declared
    envelope refuses here - and it is the first instrument's later BUY that the cap
    then refuses."""
    ctx = native_submit_owner
    _a_second_instrument(ctx, monkeypatch)
    declared, reached = TURNOVER_CAPS[cap]
    wire, answers = _an_opening_refused_by_an_unreadable_fill_report(ctx, monkeypatch, **declared)

    _a_buy_signal(ctx, 1, conid=OTHER_STOCK, **declared)
    _passes(ctx, 3)
    _a_buy_signal(ctx, 2, **declared)
    _passes(ctx, 2)

    _trace(record_property, wire, answers=answers, decisions=_decided(ctx), openings=_openings(ctx), rows=_rows(ctx))
    assert _opening_state(ctx, wire) == REFUSED_OPENING, 'an opening went out on one of the two instruments'
    assert _decided(ctx) == [('BUY', 'open_failed', RAISED), ('BUY', 'refused', reached), ('BUY', 'skip', RESERVED)]
    assert len(answers) == 2, 'a later opening reached the trader'


WAYS_OUT = ('strategy_service restarts', 'an operator resolves the intent')


@pytest.mark.parametrize('way_out', WAYS_OUT)
def test_that_opening_holds_its_key_until_strategy_service_restarts_or_an_operator_resolves_it(
        native_submit_owner, monkeypatch, caplog, record_property, way_out):  # noqa: F811
    """What the narrowed statement leaves stuck, in production's own event. Ten
    management passes change nothing: the executor judges an opening without a
    broker order only when an EARLIER process created it. `mmr strategies intents`
    shows the attempt and what it holds: "blocks opens; blocks exits (no broker
    order evidence; exit sizing waits for it)".

    It ends in one of two ways. A restart of strategy_service: the new process asks
    the trader, whose journal says RETRYABLE with no reserved order, and resolves the
    intent - "never reached the broker (proposal #2 is APPROVED and the trader
    reports its intent claim RETRYABLE with no reserved order)". Or an operator, in
    the running process: `mmr strategies resolve-intent <id> --reason ... --attest`.
    Either way the next BUY signal opens: BUY MKT 4, order 2, proposal 3 - the order
    the copy with U19's line sends on the bar after the refusal."""
    ctx = native_submit_owner
    wire, _answers_ = _an_opening_refused_by_an_unreadable_fill_report(ctx, monkeypatch)
    _a_buy_signal(ctx, 1)
    _passes(ctx, 10)
    stuck = _opening_state(ctx, wire)
    opening = _unresolved_opening(ctx)
    shown, = [row for row in ctx.manager.list_execution_intents(strategy=ctx.owner) if row['kind'] == 'OPEN']

    with contextlib.ExitStack() as stack:
        if way_out == 'strategy_service restarts':
            stack.enter_context(_strategy_service_restarts(ctx))
            _passes(ctx, 1)
        else:
            # The calling thread stands in for the executor's worker: the act runs
            # inline, and the management pass it asks for is the test's next pass.
            resolved = inline_worker(ctx.manager).resolve_execution_intent(
                opening['intent_id'], 'IB shows no order for it: the opening was refused before any send')
            assert (resolved['status'], resolved['previous_status']) == ('RESOLVED', 'UNKNOWN')
        freed = _opening_state(ctx, wire)
        _a_buy_signal(ctx, 5)
        _passes(ctx, 1)
        _fill_the_working_buys(ctx)
        _passes(ctx, 2)
        opened = dict(_opening_state(ctx, wire), holding=_holding(ctx)['holding'], decisions=_decided(ctx))

    _trace(record_property, wire, stuck=stuck, shown=shown, freed=freed, opened=opened)
    assert stuck == REFUSED_OPENING, 'ten passes resolved the opening, or sent something'
    assert (shown['status'], shown['proposal_id'], shown['order_ids']) == ('UNKNOWN', 2, [])
    assert shown['blocking'] == 'blocks opens; blocks exits (no broker order evidence; exit sizing waits for it)'
    assert freed == dict(REFUSED_OPENING, openings=[[STOCK, 'RESOLVED', 2, None]])
    the_buy = placed(2, 'BUY', 'MKT', 4, owner=EXECUTOR)
    assert opened['wire'] == [_resting(1, 1), the_buy] and opened['holding'] == 4.0
    assert opened['openings'] == [[STOCK, 'RESOLVED', 2, None], [STOCK, 'FILLED', 3, [2]]]
    assert opened['rows'] == REFUSED_OPENING['rows'] + [[3, 'BUY', 'EXECUTED', [2]]]
    assert opened['decisions'][0] == ('BUY', 'open_failed', RAISED)
    assert opened['decisions'][-1] == ('BUY', 'open', 'proposal #3; awaiting fills')
    if way_out == 'strategy_service restarts':
        assert _said(caplog, 'OPEN intent') == [
            'auto-executor: OPEN intent auto-* for native_submit/100 never reached the broker (proposal #2 is '
            'APPROVED and the trader reports its intent claim RETRYABLE with no reserved order); resolved so the '
            'instrument is no longer reserved']


# --------------------------------------------------------------------------
# (b) The same for a pyramid add beside a holding
# --------------------------------------------------------------------------

def _a_protected_holding_and_an_add_refused_by_an_unreadable_fill_report(ctx, monkeypatch, **opened_with) -> tuple:
    """A strategy that may add once holds 40 beside its stop (orders 1 and 2). The
    operator's BUY 5 LMT is resting (order 3, proposal 2). One bar later the strategy
    signals its ADD - BUY 1 - while that order's fill report cannot be read. Returns
    the wire and the trader's answers."""
    wire = _a_protected_holding(ctx, **opened_with)
    answers = _answers(ctx, monkeypatch)
    resting = _the_operators_resting_buy(ctx)
    with _its_fill_report_cannot_be_read(resting):
        _a_buy_signal(ctx, 1, quantity=1, pyramid_max_adds=1)
    return wire, answers


ADD_UNKNOWN = [['OPEN', 'FILLED', 1, [1]], ['OPEN', 'UNKNOWN', 3, None]]
# The holding behind that add: nothing sent for it, the first stop working.
HELD_BEHIND_THE_ADD = dict(
    wire=PROTECTED + [_resting(3, 2)], intents=_in_that_order(*ADD_UNKNOWN, ['PROTECTIVE', 'WORKING', None, [2]]),
    holding=40.0, lots=1, tracked_stop=2, working_stops=[[2, 40.0]], inventory=140.0)
WAITING_BEHIND_THE_ADD = dict(
    HELD_BEHIND_THE_ADD,
    intents=_in_that_order(*ADD_UNKNOWN, ['PROTECTIVE', 'WORKING', None, [2]], ['CLOSE', 'WAITING', None, None]))
DURABLE_REQUEST = ('the close is a durable request and is retried every management pass; '
                   '`mmr strategies intents --strategy native_submit` shows what it waits for')


def test_a_pyramid_add_refused_the_same_way_is_unknown_the_stop_stays_and_a_later_add_is_skipped(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """The add is filed UNKNOWN like the opening of (a). The holding's stop - SELL
    STP 40 at 9.20, order 2 - is neither cancelled nor replaced, on the signal or on
    the passes after it, and the add signalled again on the next bar is skipped:
    BUY 40, SELL STP 40, the operator's BUY LMT 5 and no more.

    With the line as U19 had it the add is REJECTED and the later add is bought:
    BUY MKT 1 (order 4, proposal 4); when it fills the stop for 40 is cancelled and
    one for the stack placed - CANCEL 2, SELL STP 41 at 9.20 (order 5)."""
    ctx = native_protection_owner
    wire, answers = _a_protected_holding_and_an_add_refused_by_an_unreadable_fill_report(ctx, monkeypatch)
    on_the_signal = _seen(ctx, wire)
    _passes(ctx, 2)

    _a_buy_signal(ctx, 2, quantity=1, pyramid_max_adds=1)
    _fill_the_working_buys(ctx)
    _passes(ctx, 4)

    _trace(record_property, wire, on_the_signal=on_the_signal, answers=answers, decisions=_decided(ctx),
           intents=_intents(ctx), rows=_rows(ctx), **_holding(ctx))
    assert answers == [['BUY', 5.0, True, False, None], ['BUY', 1.0, False, False, RAISED]]
    assert on_the_signal == HELD_BEHIND_THE_ADD
    assert _seen(ctx, wire) == HELD_BEHIND_THE_ADD, 'the later add was bought, or the stop for 40 was touched'
    assert ctx.cancel_calls == [] and len(ctx.protection_calls) == 1
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'), ('BUY', 'open_failed', RAISED),
                             ('BUY', 'skip', RESERVED)]
    assert _rows(ctx) == [[1, 'BUY', 'EXECUTED', [1]], [2, 'BUY', 'EXECUTED', [3]], [3, 'BUY', 'APPROVED', []]]


@pytest.mark.parametrize('route', list(CLOSES))
def test_the_exits_of_the_holding_wait_behind_that_add_until_strategy_service_restarts(
        native_protection_owner, monkeypatch, record_property, route):  # noqa: F811
    """What else the narrowed statement leaves stuck, and the reason this file has a
    section (b). Behind the unresolved add the close of the 40 - asked for by a SELL
    signal, by a time exit, by an operator's `mmr close` - is WAITING: on the request
    and on each of the four passes after it nothing is cancelled and nothing is sold,
    and `mmr close` is answered PENDING. The stop keeps working throughout. When
    strategy_service restarts the add is resolved as the opening of (a) is, and the
    waiting close goes out: CANCEL 2, SELL MKT 40 (order 4, proposal 4); flat.

    With the line as U19 had it the add is REJECTED and holds nothing back: the
    close goes out when it is asked for - CANCEL 2, the stop, as its first step,
    then SELL MKT 40 (order 4) - and `mmr close` is answered SUBMITTED [4]."""
    ctx = native_protection_owner
    opened_with, close = CLOSES[route]
    wire, _answers_ = _a_protected_holding_and_an_add_refused_by_an_unreadable_fill_report(
        ctx, monkeypatch, **opened_with)
    _passes(ctx, 2)

    answered = close(ctx)
    asked = _seen(ctx, wire)
    _passes(ctx, 4)
    waiting = _seen(ctx, wire)
    with _strategy_service_restarts(ctx):
        _passes(ctx, 3)
        sent = _seen(ctx, wire)
        _manage_and_fill_the_close(ctx)
        flat = dict(_seen(ctx, wire), rows=_rows(ctx))

    _trace(record_property, wire, answered=answered, asked=asked, waiting=waiting, sent=sent, flat=flat)
    assert asked == WAITING_BEHIND_THE_ADD, 'the close did not wait'
    if route == "an operator's close":
        assert answered == dict(status='PENDING', order_ids=[], detail=DURABLE_REQUEST)
    assert waiting == WAITING_BEHIND_THE_ADD, 'four passes sent the close, or touched the stop'
    the_close = [cancelled(2), placed(4, 'SELL', 'MKT', 40, owner=EXECUTOR)]
    add_resolved = [['OPEN', 'FILLED', 1, [1]], ['OPEN', 'RESOLVED', 3, None]]
    assert sent == dict(
        wire=HELD_BEHIND_THE_ADD['wire'] + the_close,
        intents=_in_that_order(*add_resolved, ['PROTECTIVE', 'CANCELLED', None, [2]], ['CLOSE', 'WORKING', 4, [4]]),
        holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0)
    assert flat['wire'] == HELD_BEHIND_THE_ADD['wire'] + the_close, 'more than the one close reached the broker'
    assert {key: flat[key] for key in FLAT} == FLAT
    assert flat['rows'] == [[1, 'BUY', 'EXECUTED', [1]], [2, 'BUY', 'EXECUTED', [3]], [3, 'BUY', 'APPROVED', []],
                            [4, 'SELL', 'EXECUTED', [4]]]


# --------------------------------------------------------------------------
# (c) A close whose placement raises such words once
# --------------------------------------------------------------------------

def test_a_close_whose_placement_raises_an_unknown_worded_refusal_once_is_resumed_and_sold_once(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """The device, on the SELL-signal close of a holding of 40 beside its stop. The
    stop is cancelled for the attempt (CANCEL 2), the attempt is answered
    'RETRYABLE: intent auto-*: UNKNOWN: cancellation coordination pending; no order
    submitted' without the statement and filed UNKNOWN, and its proposal (2) stays
    APPROVED. On the next pass the trader affirms that a retry is safe and the SAME
    proposal is resumed: SELL MKT 40, order 3; proposal 2 EXECUTED [3]. One SELL.

    With the line as U19 had it: the same two rows at the broker in the same two
    passes - CANCEL 2, then SELL MKT 40 as order 3 - but the first attempt is filed
    REJECTED and the SELL goes out as a NEW attempt under proposal 3, with proposal
    2 left APPROVED for good."""
    ctx = native_protection_owner
    wire = _a_protected_holding(ctx)
    answers = _answers(ctx, monkeypatch)
    _the_trader(ctx, monkeypatch, 'raises', DEVICE, 'SELL')

    _a_sell_signal(ctx)
    refused = dict(_seen(ctx, wire), rows=_rows(ctx))
    ctx.manager.manage_positions()
    resumed = dict(_seen(ctx, wire), rows=_rows(ctx))
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, refused=refused, resumed=resumed, answers=answers, decisions=_decided(ctx),
           intents=_intents(ctx), rows=_rows(ctx), **_holding(ctx))
    words = f'RETRYABLE: intent auto-*: {DEVICE}'
    assert answers == [['SELL', 40.0, False, False, words], ['SELL', 40.0, True, False, None]]
    held = [['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]]]
    assert refused == dict(
        wire=PROTECTED_AND_THE_STOP_CANCELLED, intents=_in_that_order(*held, ['CLOSE', 'UNKNOWN', 2, None]),
        holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0,
        rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'APPROVED', []]])
    the_sell = placed(3, 'SELL', 'MKT', 40, owner=EXECUTOR)
    assert resumed == dict(
        wire=PROTECTED_AND_THE_STOP_CANCELLED + [the_sell], intents=_in_that_order(*held, ['CLOSE', 'WORKING', 2, [3]]),
        holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0,
        rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'EXECUTED', [3]]])
    assert wire == PROTECTED_AND_THE_STOP_CANCELLED + [the_sell], 'not the one SELL of the holding'
    assert _holding(ctx) == FLAT
    assert _intents(ctx) == _in_that_order(*held, ['CLOSE', 'FILLED', 2, [3]])
    assert _rows(ctx) == [[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'EXECUTED', [3]]], 'a third proposal was written'
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'), ('SELL', 'close_failed', words),
                             ('SELL', 'close', 'proposal #2; awaiting fills')]


# --------------------------------------------------------------------------
# (d) The returned twins: REJECTED, on this tree and on the copy alike
# --------------------------------------------------------------------------

TWINS_OF_THE_OPENING = {
    'the same words, returned': UNREADABLE,
    "production's own refusal of the same check": BOOK_UNREADABLE,
}


@pytest.mark.parametrize('twin', list(TWINS_OF_THE_OPENING))
def test_the_returned_twin_of_that_opening_is_rejected_and_the_next_buy_signal_opens(
        native_submit_owner, monkeypatch, caplog, record_property, twin):  # noqa: F811
    """The opening of (a), refused in a RESULT. Once with the very words of (a)
    handed back by the trader (the device); once by production code itself, with
    nothing standing in for it - the same concentration check, when it is the
    broker's working ORDERS that cannot be read rather than one order's quantity:
    ``_place_expressive_order`` catches that one and answers "Risk gate:
    concentration unevaluable — UNKNOWN: working orders unreadable: ...".

    A returned refusal that reserved nothing states that nothing was sent, on every
    path and whatever its words. The executor files it REJECTED - "OPEN failed ...
    (refused, nothing sent)" - and the next bar's BUY opens: BUY MKT 4, order 2,
    proposal 3. This is the documented behaviour, it is what the copy with U19's
    line does here as well, and it is what that line gave the RAISED refusal of (a).
    Two refusals of one check, one journal status, two filings: that is the
    decision."""
    ctx = native_submit_owner
    answers = _answers(ctx, monkeypatch)
    wire = record_the_wire(ctx.server)
    _the_operators_resting_buy(ctx)
    words = TWINS_OF_THE_OPENING[twin]
    if twin == 'the same words, returned':
        _the_trader(ctx, monkeypatch, 'returns', words, 'BUY')
        _a_buy_signal(ctx, 0)
    else:
        with _the_working_orders_cannot_be_read_when_the_trader_looks(ctx):
            _a_buy_signal(ctx, 0)
    refused = _opening_state(ctx, wire)

    _a_buy_signal(ctx, 1)
    _passes(ctx, 1)
    _fill_the_working_buys(ctx)
    _passes(ctx, 2)

    _trace(record_property, wire, refused=refused, answers=answers, decisions=_decided(ctx),
           openings=_openings(ctx), rows=_rows(ctx))
    assert answers == [['BUY', 5.0, True, False, None], ['BUY', 4.0, False, True, words],
                       ['BUY', 4.0, True, False, None]]
    assert refused == dict(REFUSED_OPENING, openings=[[STOCK, 'REJECTED', 2, None]])
    assert wire == [_resting(1, 1), placed(2, 'BUY', 'MKT', 4, owner=EXECUTOR)]
    assert _openings(ctx) == [[STOCK, 'REJECTED', 2, None], [STOCK, 'FILLED', 3, [2]]]
    assert _decided(ctx) == [('BUY', 'open_failed', words), ('BUY', 'open', 'proposal #3; awaiting fills')]
    assert _said(caplog, 'OPEN failed') == [
        f'auto-executor: OPEN failed for native_submit conId 100 (refused, nothing sent): {words}']


def test_the_returned_twin_of_that_close_is_rejected_and_a_new_attempt_sells_once(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """The close of (c), with the device's words handed back as a result. The reply
    states that nothing was sent; the attempt is filed REJECTED and its proposal (2)
    stays APPROVED; on the next pass a NEW attempt under proposal 3 sends the SELL:
    CANCEL 2, then SELL MKT 40 as order 3. The same on the copy - and, but for the
    'RETRYABLE: intent auto-*: ' in front of the words, the trace U19's line gave
    the raise of (c)."""
    ctx = native_protection_owner
    wire = _a_protected_holding(ctx)
    answers = _answers(ctx, monkeypatch)
    _the_trader(ctx, monkeypatch, 'returns', DEVICE, 'SELL')

    _a_sell_signal(ctx)
    refused = dict(_seen(ctx, wire), rows=_rows(ctx))
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, refused=refused, answers=answers, decisions=_decided(ctx), intents=_intents(ctx),
           rows=_rows(ctx), **_holding(ctx))
    assert answers == [['SELL', 40.0, False, True, DEVICE], ['SELL', 40.0, True, False, None]]
    held = [['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]], ['CLOSE', 'REJECTED', 2, None]]
    assert refused == dict(
        wire=PROTECTED_AND_THE_STOP_CANCELLED, intents=_in_that_order(*held),
        holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0,
        rows=[[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'APPROVED', []]])
    assert wire == PROTECTED_AND_THE_STOP_CANCELLED + [placed(3, 'SELL', 'MKT', 40, owner=EXECUTOR)]
    assert _holding(ctx) == FLAT
    assert _intents(ctx) == _in_that_order(*held, ['CLOSE', 'FILLED', 3, [3]])
    assert _rows(ctx) == [[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'APPROVED', []], [3, 'SELL', 'EXECUTED', [3]]]
    assert _decided(ctx) == [('BUY', 'open', 'proposal #1; awaiting fills'), ('SELL', 'close_failed', DEVICE),
                             ('SELL', 'close', 'proposal #3; awaiting fills')]


# --------------------------------------------------------------------------
# (e) The direct path: what U19 made of it, kept
# --------------------------------------------------------------------------

def _mmr_sell(ctx, quantity) -> dict:
    """`mmr sell AUDIT --market --quantity N`: the call the command makes, and what
    the operator is answered."""
    reply = asyncio.run(ctx.api.place_order_simple(
        contract=ctx.contract, action='SELL', equity_amount=None, quantity=quantity, limit_price=None,
        market_order=True))
    words = None if reply.error is None else re.sub(r'intent simple:[0-9a-f]+', 'intent simple:*', str(reply.error))
    return dict(placed=reply.is_success(), says_nothing_was_sent=reply.not_submitted, words=words)


def test_the_operators_sell_deferred_behind_the_strategys_stop_says_that_nothing_was_sent(
        native_protection_owner, record_property):  # noqa: F811
    """The ordinary refusal of the direct path. The account holds nothing but the
    strategy's 40, and the strategy's stop reserves them: `mmr sell 40` is DEFERRED
    by the reduction coordinator, before any cancellation. On the direct path that
    verdict arrives as a throwing observable, ends in the exception arm with a
    RETRYABLE status - and carries the statement. The copy with U19's line answers
    the same; a tree without the statement answers the same words without it."""
    ctx = native_protection_owner
    wire = _a_protected_holding(ctx)
    ctx.server.inventory = 40.0

    answer = _mmr_sell(ctx, 40)
    _passes(ctx, 2)

    _trace(record_property, wire, answer=answer, **_holding(ctx))
    assert answer == dict(placed=False, says_nothing_was_sent=True,
                          words='RETRYABLE: intent simple:*: ' + _deferred_behind(2))
    assert wire == PROTECTED, 'something reached the broker'
    assert (_holding(ctx)['holding'], _holding(ctx)['working_stops']) == (40.0, [[2, 40.0]])


def test_the_operators_refused_close_names_the_stop_it_cancelled_and_does_not_call_its_outcome_unknown(
        native_submit_owner, record_property):  # noqa: F811
    """Where the flag for a RETRYABLE status words a sentence. The operator's own
    stop protects the account's 100 shares (order 1). `mmr sell 100` cancels it to
    make room for itself - and by the time the position is counted again it is flat
    (the rest was sold elsewhere in that moment). The coordinator can no longer
    place: 'UNKNOWN: reduction already filled or reserved; reconcile intent', with
    nothing reserved - RETRYABLE.

    The reply names the cancelled stop and says it was NOT re-placed - and, because
    the intent reserved no order and says so, it does not add "because its outcome
    is unknown". That is BUG-30's repair as U19 made it; the copy with U19's line
    answers the same, and a tree without the statement adds those five words."""
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    stop = asyncio.run(ctx.api.place_standalone_order(
        contract=ctx.contract, action='SELL', quantity=100, order_type='STP', aux_price=8.5, tif='GTC'))
    assert stop.is_success(), stop.error
    cancel = ctx.server.client.ib.cancelOrder.side_effect

    def cancel_and_the_position_is_gone(order, *args, **kwargs):
        trade = cancel(order, *args, **kwargs)
        ctx.server.inventory = 0.0
        return trade

    ctx.server.client.ib.cancelOrder.side_effect = cancel_and_the_position_is_gone

    answer = _mmr_sell(ctx, 100)

    _trace(record_property, wire, answer=answer)
    assert answer == dict(
        placed=False, says_nothing_was_sent=True,
        words=('RETRYABLE: intent simple:*: UNKNOWN: reduction already filled or reserved; reconcile intent. '
               'Working exit order(s) [1] were CANCELLED to make room for this placement and were NOT re-placed: '
               'check `mmr orders` and re-protect AUDIT if it is still held.'))
    assert wire == [placed(1, 'SELL', 'STP', 100, stop=8.5, tif='GTC', owner='|mmr:protective-*'), cancelled(1)]


# --------------------------------------------------------------------------
# The cell decision 19 leaves with the owner
# --------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason=(
    'decision needed: new (decision 18 beside decision 19: the stage D plan\'s "Not covered 10", tension T1). '
    'Decision 19 keeps the exception arm narrowed and has this opening "resolved by decision 18\'s journal rule '
    'on the executor\'s next pass"; decision 18\'s recommendation accepts the trader\'s proof "in the same '
    'process for REJECTED only", and this claim ended RETRYABLE. As built (fix unit D10, '
    'submission_outcome.trader_proof, the clause on same_process) the journal proves nothing about an OPEN of '
    'the running process whose claim ended RETRYABLE: the opening keeps its key until strategy_service restarts '
    'or an operator resolves it. Resolved on the next pass instead, the next BUY signal opens (below) - also '
    'inside the cooldown, still charged to the turnover caps - and behind a pyramid add resolved the same way '
    'the holding\'s exits go out, cancelling its stop as their first step.'))
def test_an_opening_refused_by_an_unreadable_fill_report_is_resolved_on_the_next_pass_by_the_traders_journal(
        native_submit_owner, monkeypatch):  # noqa: F811
    """Decision 19 in its own words, in production's own event: the refused opening
    is retired on the executor's next pass by the trader's journal (the claim ended
    RETRYABLE with no reserved order) - filed RESOLVED, not REJECTED: nothing about
    the reply changes, the attempt is still answered without the statement and
    logged "outcome UNKNOWN" - and the BUY signal of the next bar opens: BUY MKT 4,
    order 2, under proposal 3. It is what a restart of strategy_service gives today
    (section (a), the first way out), without the restart."""
    ctx = native_submit_owner
    wire, answers = _an_opening_refused_by_an_unreadable_fill_report(ctx, monkeypatch)
    refused = _opening_state(ctx, wire)

    _passes(ctx, 1)
    after_one_pass = _opening_state(ctx, wire)
    _a_buy_signal(ctx, 1)
    _passes(ctx, 1)
    _fill_the_working_buys(ctx)
    _passes(ctx, 2)

    assert answers[1] == ['BUY', 4.0, False, False, RAISED], 'the reply carries the statement: not this mechanism'
    assert refused == REFUSED_OPENING
    assert after_one_pass == dict(REFUSED_OPENING, openings=[[STOCK, 'RESOLVED', 2, None]])
    assert wire == [_resting(1, 1), placed(2, 'BUY', 'MKT', 4, owner=EXECUTOR)]
    assert _openings(ctx) == [[STOCK, 'RESOLVED', 2, None], [STOCK, 'FILLED', 3, [2]]]
    assert _decided(ctx) == [('BUY', 'open_failed', RAISED), ('BUY', 'open', 'proposal #3; awaiting fills')]
