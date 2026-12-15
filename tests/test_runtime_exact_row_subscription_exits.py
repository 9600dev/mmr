"""What exits a holding once a strategy is subscribed only to the row it declared (D75, owner decision 58).

The owner's answer: "Decouple exits, then strict (recommended): every
attributed holding gets its own exit feed and history backfill; then the loader
refuses non-integer conIds and a row that is not the conId asked."

What is built of the second half: at the reconcile pass and at the service's
start a strategy is subscribed only to the row whose conId is the one it
declared (``StrategyRuntime._exact_definitions``). A quoted conId
(``conids: [1111, 2222, 3333, '4391']``) is looked up as a TICKER; the listing
that answers - conId 4444 here, RIO at the broker - used to be subscribed for
the strategy, whose code was handed its bars and could trade it.

This file is the differential of exits for it. IT RUNS ON BOTH TREES:
``WITH_THE_UNIT`` says which one it is running on, and what reaches the broker
- orders, quantities, stops placed and cancelled - is compared with a table
for each. Five exits:

* a plain close by the operator;
* a partial close - the close of what a sale outside MMR left;
* the time exit (``max_hold_bars``) beside a working broker stop;
* the strategy's own close: a SELL its code answers for a bar it is handed;
* the reduction half of a SELL for more than is held (9 against what it has);

of two holdings of the strategy - 7 BHP, which it declares by integer, and 5
of the listing that answers the quoted number (what the defect opens) - in the
three sequences the subscription is made in: the edit applied in the running
service, a restart of the strategy service, a restart of the trader.

The two tables differ in exactly these rows, and in no other
(``test_no_other_row_differs``): the two SELLs that the strategy's OWN CODE
computes from bars of the listing it never declared. Before: its code was
handed that listing's bars, answered SELL, and the holding was closed. After:
no bar of that listing reaches its code, so it computes nothing for it - not a
BUY, and not that SELL. That is the decision itself: "the loader refuses (...)
a row that is not the conId asked" - a strategy is never handed bars of an
instrument it did not declare by integer conId. The holding keeps its time
exit, its broker stop and the operator's close, on its own feed (D74), in
every sequence: those rows are the same on both trees, as is every row of the
holding on the declared instrument.

What a START of the service does with the same entry - when the feed is asked
for, the bars of a downtime, second by second - is
tests/test_runtime_conid_exits.py, part 2: twenty-four starts, unchanged by
this unit and green on it.

The harness is that of tests/test_runtime_conid_exits.py: the real
``StrategyRuntime`` and the real ``AutoExecutor`` on one database; a restart
is a new runtime and a new executor on it.
"""
import pytest

import test_runtime_authority_machine as machine
from test_intent_support import inline_worker
from test_runtime_authority_machine import _armed_and_running, _environment  # noqa: F401  (an autouse fixture)
from test_runtime_conid_exits import (  # noqa: F401  (running, _no_history_left_over: fixtures)
    HELD, NUMERIC, QUOTED_BESIDE_THE_INTEGERS, _bar, _bars, _no_history_left_over, _opened_by_the_executor,
    _orders, _the_entry_is_written, _the_service_restarts, _the_trader_restarts, _tick_of_the_service, running)
from trader.objects import Action
from trader.strategy.strategy_runtime import StrategyRuntime

#: The tree this file is running on: with the unit, or before it.
WITH_THE_UNIT = hasattr(StrategyRuntime, '_exact_definitions')

ON_A_DECLARED_INSTRUMENT = '7 BHP, which the entry declares by integer'
ON_THE_LISTING_THAT_ANSWERS = '5 of the listing that answers the quoted number'
HOLDINGS = {ON_A_DECLARED_INSTRUMENT: (HELD, 'BHP', 7.0), ON_THE_LISTING_THAT_ANSWERS: (NUMERIC, 'RIO', 5.0)}

SEQUENCES = {
    'the edit applied in the running service': lambda stack, trader: None,
    'then a restart of the strategy service': lambda stack, trader: _the_service_restarts(stack),
    'then a restart of the trader': _the_trader_restarts,
}

OPERATOR_CLOSE = 'a plain close by the operator'
WHAT_A_SALE_OUTSIDE_LEFT = 'a partial close: what a sale outside left'
TIME_EXIT_BESIDE_A_STOP = 'the time exit beside a working broker stop'
OWN_CLOSE = "the strategy's own close"
SELL_FOR_MORE_THAN_IS_HELD = 'the reduction half of a SELL for more than is held'
EXITS = [OPERATOR_CLOSE, WHAT_A_SALE_OUTSIDE_LEFT, TIME_EXIT_BESIDE_A_STOP, OWN_CLOSE, SELL_FOR_MORE_THAN_IS_HELD]
COMPUTED_BY_ITS_CODE = (OWN_CLOSE, SELL_FOR_MORE_THAN_IS_HELD)

HOLD_BARS = 3


def _its_code_answers_sell(stack, trader, conid, quantity):
    """Bars of ``conid`` trade; if the strategy's code is handed one, it answers
    SELL ``quantity`` and the executor runs. Returns how many bars it was handed."""
    for worker in machine.ChildProcess.started:
        worker.inbox.clear()                             # only what is computed from here on
    for _ in range(2):
        _bar(stack, trader, conid)
    handed = [item for item in stack.in_flight() if item.conid == conid and item.worker.name == 'alpha']
    if handed:
        stack.deliver(handed[0], Action.SELL, quantity)
    return len(handed)


def _run(running, monkeypatch, holding, sequence, the_exit):
    """One stack, one holding, one sequence, one exit; what reached the broker."""
    conid, symbol, quantity = HOLDINGS[holding]
    if the_exit == TIME_EXIT_BESIDE_A_STOP:
        monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
    stack, trader = running(numeric_ticker=True)
    _armed_and_running(stack)
    _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
    _opened_by_the_executor(stack, conid=conid, quantity=quantity,
                            **(dict(max_hold_bars=HOLD_BARS) if the_exit == TIME_EXIT_BESIDE_A_STOP else {}))
    _tick_of_the_service(stack)                          # two seconds of the running service: the stop is
    _tick_of_the_service(stack)                          # placed, the holding's exit feed asked for
    SEQUENCES[sequence](stack, trader)

    if the_exit == OPERATOR_CLOSE:
        inline_worker(stack.executor).operator_close('alpha', conid, 'flatten')
        stack.run_executor()
    elif the_exit == WHAT_A_SALE_OUTSIDE_LEFT:
        stack.sdk.broker[conid] = 2.0
        inline_worker(stack.executor).operator_close('alpha', conid, 'flatten what is left')
        stack.run_executor()
    elif the_exit == TIME_EXIT_BESIDE_A_STOP:
        _bars(stack, trader, 6, conid)
    else:
        _its_code_answers_sell(stack, trader, conid, quantity if the_exit == OWN_CLOSE else 9)
    sdk = stack.sdk
    return dict(orders=[tuple(order[:3]) for order in _orders(stack)], held=sdk.broker.get(conid),
                stops_placed=[(call['action'], call['quantity']) for call in sdk.protective_calls],
                stops_cancelled=len(sdk.cancel_calls), stops_working=len(sdk.active_stops),
                flat=stack.flat('alpha', conid))


CASES = [(holding, sequence, the_exit) for holding in HOLDINGS for sequence in SEQUENCES for the_exit in EXITS]

#: The rows in which the two trees differ, each with the sentence that accepts it.
ACCEPTED = {
    (ON_THE_LISTING_THAT_ANSWERS, sequence, the_exit):
        '"the loader refuses (...) a row that is not the conId asked" (decision 58): no bar of an instrument '
        'the strategy did not declare by integer conId reaches its code, so its code computes no signal for '
        'it - the SELL included. The time exit, the stop and the operator\'s close of that holding remain'
    for sequence in SEQUENCES for the_exit in COMPUTED_BY_ITS_CODE}


def _expected(holding, sequence, the_exit, with_the_unit):
    """What reaches the broker: on the tree with the unit, or before it."""
    conid, symbol, quantity = HOLDINGS[holding]
    stop = [('SELL', quantity)] if the_exit == TIME_EXIT_BESIDE_A_STOP else []
    sold = dict(orders=[('SELL', symbol, quantity)], held=0.0, stops_placed=stop, stops_cancelled=len(stop),
                stops_working=0, flat=True)
    kept = dict(orders=[], held=quantity, stops_placed=stop, stops_cancelled=0, stops_working=len(stop),
                flat=False)
    if the_exit == WHAT_A_SALE_OUTSIDE_LEFT:
        # The 2 the broker still holds are sold; what was sold outside is still
        # attributed until the next management pass retires it.
        return dict(sold, orders=[('SELL', symbol, 2.0)], flat=False)
    if the_exit in COMPUTED_BY_ITS_CODE and holding == ON_THE_LISTING_THAT_ANSWERS and with_the_unit:
        return kept                                      # the rows of ACCEPTED: its code is handed no such bar
    return sold                                          # a SELL for 9 is cut to what the strategy holds


@pytest.mark.parametrize('holding,sequence,the_exit', CASES)
def test_what_reaches_the_broker(running, monkeypatch, holding, sequence, the_exit):
    seen = _run(running, monkeypatch, holding, sequence, the_exit)
    assert seen == _expected(holding, sequence, the_exit, WITH_THE_UNIT), seen


def test_no_other_row_differs():
    differing = {case for case in CASES if _expected(*case, True) != _expected(*case, False)}
    assert differing == set(ACCEPTED) and len(differing) == 6


def test_every_accepted_row_is_a_signal_computed_from_bars_of_an_instrument_the_strategy_never_declared():
    """No operator close, no time exit and no stop is in a row that differs,
    and nothing differs for the holding on the declared instrument."""
    for holding, sequence, the_exit in ACCEPTED:
        assert holding == ON_THE_LISTING_THAT_ANSWERS and the_exit in COMPUTED_BY_ITS_CODE
        before, after = _expected(holding, sequence, the_exit, False), _expected(holding, sequence, the_exit, True)
        assert before['orders'] == [('SELL', 'RIO', 5.0)] and after['orders'] == []
        assert after['stops_placed'] == before['stops_placed'] == [], 'no stop is placed or cancelled by it'


@pytest.mark.parametrize('sequence', sorted(SEQUENCES))
def test_the_holding_on_the_listing_keeps_a_feed_of_its_own_in_every_sequence(running, sequence):
    """What the time-exit rows rest on: the listing is published for the
    HOLDING (D74), whether or not the strategy is subscribed to it."""
    stack, trader = running(numeric_ticker=True)
    _armed_and_running(stack)
    _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
    _opened_by_the_executor(stack, conid=NUMERIC, quantity=5)
    _tick_of_the_service(stack)
    SEQUENCES[sequence](stack, trader)

    assert NUMERIC in trader.publishing
    subscribed = stack.runtime.get_strategy('alpha') in stack.runtime.strategies.get(NUMERIC, [])
    assert subscribed is (not WITH_THE_UNIT), 'the strategy itself is subscribed to it only on the tree before'
