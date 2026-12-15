"""May the operator release a protective stop the broker has not reported?

``submission_outcome.stop_release_refusal`` over its whole domain, the one
optional argument that carries the operator's statement down the call chain,
and the three row filters of the executor's deferral prediction.

Owner decision 1 (2026-12-13, BUG-62, the executor's half): "the executor gets
the same attested act", "nothing automatic". The owner's answer of 2026-12-15
to what the operator must state: the filled quantity - "refused unless he says
how many shares the stop sold while MMR was down (0 if it was cancelled)".

What the release does once it is accepted, through both real services, is in
tests/test_executor_phantom_stop.py; what reaches the broker before and after
it, in tests/test_exits_beside_an_unreported_strategy_stop.py.
"""
from __future__ import annotations

import argparse
import asyncio
import itertools
import math
from types import SimpleNamespace

import pytest

from trader.strategy.auto_executor import AutoExecutor
from trader.trading import submission_outcome as so
from trader.trading.submission_outcome import stop_release_refusal

HOLDING = 40.0
KINDS = ('OPEN', 'CLOSE', 'PROTECTIVE', 'SOMETHING-ELSE')
MARKS = [marks for length in (1, 2, 3) for marks in itertools.product((True, False, None), repeat=length)]
FILLS = {'not stated': None, 'NaN': math.nan, 'infinite': math.inf, 'negative': -1.0, 'nothing': 0.0,
         'part': 15.0, 'whole': HOLDING, 'above the holding': HOLDING + 1}
ACCEPTABLE_FILLS = {'nothing', 'part', 'whole'}


def _domain():
    for kind, complete, view, marks, own, fill in itertools.product(
            KINDS, (True, False), (True, False), MARKS, (True, False), sorted(FILLS)):
        yield kind, complete, view, marks, own, fill


def test_one_family_is_accepted_and_every_other_cell_refuses():
    accepted = []
    for kind, complete, view, marks, own, fill in _domain():
        answer = stop_release_refusal(kind, complete, view, marks, own, FILLS[fill], HOLDING)
        expected = (kind == 'PROTECTIVE' and complete and view and all(mark is False for mark in marks)
                    and own and fill in ACCEPTABLE_FILLS)
        assert (answer is None) is expected, (kind, complete, view, marks, own, fill, answer)
        assert answer is None or answer in so.RELEASE_REFUSALS
        if answer is None:
            accepted.append((marks, fill))
    # 3 lengths of all-False marks x 3 fills: nine cells of 4 * 2 * 2 * 39 * 2 * 8.
    assert len(accepted) == 9 and len(list(_domain())) == 4 * 2 * 2 * 39 * 2 * 8


@pytest.mark.parametrize('change, refusal', [
    (dict(kind='OPEN'), so.RELEASE_NOT_A_STOP),
    (dict(kind='CLOSE'), so.RELEASE_NOT_A_STOP),
    (dict(snapshot_complete=False), so.RELEASE_SNAPSHOT_INCOMPLETE),
    # replay_required with a complete snapshot: the unreadable order can be the stop itself
    (dict(broker_view_complete=False), so.RELEASE_VIEW_INCOMPLETE),
    (dict(row_marks=(False, True)), so.RELEASE_ROW_OBSERVED),       # one observed row among restored ones
    (dict(row_marks=(False, None)), so.RELEASE_ROW_UNMARKED),       # an older trader_service
    (dict(rows_own_client=False), so.RELEASE_OTHER_CLIENT),
    (dict(stated_fill=None), so.RELEASE_FILL_NOT_STATED),
    (dict(stated_fill=math.nan), so.RELEASE_FILL_NOT_A_QUANTITY),
    (dict(stated_fill=-0.5), so.RELEASE_FILL_NOT_A_QUANTITY),
    (dict(stated_fill=HOLDING + 0.5), so.RELEASE_FILL_ABOVE_HOLDING),
    (dict(stated_fill=1.0, holding_quantity=0.0), so.RELEASE_FILL_ABOVE_HOLDING),   # no holding to book it to
    (dict(stated_fill=1.0, holding_quantity=math.nan), so.RELEASE_FILL_ABOVE_HOLDING),
])
def test_each_rule_refuses_by_name(change, refusal):
    facts = dict(kind='PROTECTIVE', snapshot_complete=True, broker_view_complete=True, row_marks=(False,),
                 rows_own_client=True, stated_fill=0.0, holding_quantity=HOLDING)
    assert stop_release_refusal(**facts) is None
    assert stop_release_refusal(**{**facts, **change}) == refusal


def test_a_truthy_value_that_is_not_true_is_not_evidence():
    """`complete: 1`, a mark of 0: only the booleans themselves count."""
    facts = dict(kind='PROTECTIVE', snapshot_complete=True, broker_view_complete=True, row_marks=(False,),
                 rows_own_client=True, stated_fill=0.0, holding_quantity=HOLDING)
    assert stop_release_refusal(**{**facts, 'snapshot_complete': 1}) == so.RELEASE_SNAPSHOT_INCOMPLETE
    assert stop_release_refusal(**{**facts, 'broker_view_complete': 'yes'}) == so.RELEASE_VIEW_INCOMPLETE
    assert stop_release_refusal(**{**facts, 'row_marks': (0,)}) == so.RELEASE_ROW_UNMARKED
    assert stop_release_refusal(**{**facts, 'rows_own_client': 1}) == so.RELEASE_OTHER_CLIENT


def test_with_no_matching_row_there_is_nothing_to_release():
    """The executor does not ask then (that case keeps the rule it had); asked
    all the same, the answer is a refusal and never an acceptance."""
    assert stop_release_refusal('PROTECTIVE', True, True, (), True, 0.0, HOLDING) == so.RELEASE_NO_ROW


def test_an_infinite_fill_is_not_a_quantity_whatever_the_holding():
    """`0 <= inf <= inf` is true; the holding of a quantity that cannot be
    read must not turn an unreadable statement into an acceptance."""
    for holding in (HOLDING, math.inf):
        assert stop_release_refusal('PROTECTIVE', True, True, (False,), True, math.inf,
                                    holding) == so.RELEASE_FILL_NOT_A_QUANTITY
    # ... and a holding that is not a quantity takes no fill at all
    assert stop_release_refusal('PROTECTIVE', True, True, (False,), True, 5.0,
                                math.inf) == so.RELEASE_FILL_ABOVE_HOLDING


# -- the executor's deferral prediction (rule 6) ----------------------------

def _row(**fields):
    row = dict(orderId=7, conId=100, action='SELL', orderRef='operator', status='Submitted',
               totalQuantity=140.0, filled=0.0)
    row.update(fields)
    return row


@pytest.mark.parametrize('fields, counted', [
    (dict(), True),
    (dict(observedSinceReplay=False), True),                            # journal-only, NOT released: today's rule
    (dict(observedSinceReplay=False, operatorReleased=False), True),
    (dict(observedSinceReplay=False, operatorReleased=True), False),    # the operator settled it
    (dict(operatorReleased=1), True),                                   # only the mark itself counts
])
def test_the_prediction_skips_a_row_only_when_the_operator_released_it(fields, counted):
    rows = [_row(**fields)]
    cover = AutoExecutor._foreign_cover('strategy', 100, 140.0, rows)
    together = AutoExecutor._foreign_reductions_reserve_all('strategy', 100, 140.0, rows)
    executor = AutoExecutor.__new__(AutoExecutor)
    executor._execution_snapshot = lambda intent=None: {'orders': rows}
    named = executor._named_orders_working(dict(strategy='strategy', conid=100), 'DEFERRED ... [7 (owner operator)]')
    assert ((cover is not None), together, named) == (counted, counted, counted)
    predicted = executor._foreign_reservation_covering('strategy', 100, 140.0, rows)
    assert (predicted is not None) is counted


# -- the one optional argument, down the call chain -------------------------

def _recording(calls, answer):
    def call(*args, **kwargs):
        calls.append((args, kwargs))
        return answer
    return call


@pytest.mark.parametrize('stated, sent', [(None, ('intent-1', 'why')), (0.0, ('intent-1', 'why', 0.0)),
                                           (40.0, ('intent-1', 'why', 40.0))])
def test_the_stated_fill_is_sent_only_when_it_is_stated(stated, sent):
    """Left out, every hop makes the call it always made: a service that does
    not know the argument is asked exactly as before."""
    from trader.messaging.strategy_service_api import StrategyServiceApi
    from trader.messaging.trader_service_api import TraderServiceApi
    from trader.sdk import MMR
    from trader.trading.trading_runtime import Trader

    extra = () if stated is None else (stated,)
    # the SDK -> trader_service
    calls: list = []
    sdk = MMR.__new__(MMR)
    sdk._client = SimpleNamespace(is_setup=True, rpc=lambda **kwargs: SimpleNamespace(
        resolve_execution_intent=_recording(calls, None)))
    try:
        sdk.resolve_execution_intent('intent-1', 'why', *extra)
    except Exception:
        pass        # the stand-in's answer is not a reply; what was SENT is the subject
    assert calls == [(sent, {})]
    # trader_service's RPC handler -> the Trader
    calls = []

    async def forward(*args, **kwargs):
        calls.append((args, kwargs))
    api = TraderServiceApi.__new__(TraderServiceApi)
    api.trader = SimpleNamespace(resolve_execution_intent=forward)
    asyncio.run(api.resolve_execution_intent('intent-1', 'why', *extra))
    assert calls == [(('intent-1', 'why'), {} if stated is None else {'stop_filled': stated})]
    # the Trader -> strategy_service
    calls = []
    trader = Trader.__new__(Trader)
    trader.zmq_strategy_client = SimpleNamespace(rpc=lambda **kwargs: SimpleNamespace(
        resolve_execution_intent=_recording(calls, 'answer')))
    assert asyncio.run(Trader.resolve_execution_intent(trader, 'intent-1', 'why', *extra)) == 'answer'
    assert calls == [(sent, {})]
    # strategy_service's RPC handler -> the executor
    calls = []
    service = StrategyServiceApi.__new__(StrategyServiceApi)
    service.strategy = SimpleNamespace(auto_executor=SimpleNamespace(
        resolve_execution_intent=_recording(calls, {'status': 'RESOLVED'})))
    reply = asyncio.run(service.resolve_execution_intent('intent-1', 'why', *extra))
    assert reply.is_success() and calls == [(sent, {})]


def test_the_executor_hands_the_statement_to_its_worker_as_it_was_made():
    executor = AutoExecutor.__new__(AutoExecutor)
    seen: list = []
    executor._resolve_execution_intent_on_worker = lambda *args: seen.append(args) or {}
    executor.resolve_execution_intent('intent-1', ' why ')
    executor.resolve_execution_intent('intent-1', 'why', 40.0)
    assert seen == [('intent-1', 'why'), ('intent-1', 'why', 40.0)]
    assert [AutoExecutor._stated_fill(value) for value in (None, 0, 40, '15')] == [None, 0.0, 40.0, 15.0]
    assert all(math.isnan(AutoExecutor._stated_fill(value)) for value in (True, 'forty', [40]))


def test_the_command_line_states_the_fill_only_when_asked_to(monkeypatch):
    from trader import mmr_cli

    parser = mmr_cli.build_parser()
    plain = parser.parse_args(['strategies', 'resolve-intent', 'intent-1', '--reason', 'why', '--attest'])
    stated = parser.parse_args(['strategies', 'resolve-intent', 'intent-1', '--reason', 'why', '--attest',
                                '--stop-filled', '0'])
    assert plain.stop_filled is None and stated.stop_filled == 0.0
    calls: list = []
    said: list = []
    monkeypatch.setattr(mmr_cli, 'print_status', lambda message, success=True: said.append((success, message)))
    answer = SimpleNamespace(is_success=lambda: True, obj=dict(
        status='RESOLVED', kind='PROTECTIVE', strategy='s', conid=1, released_order_ids=[2], stated_fill=0.0))
    mmr = SimpleNamespace(resolve_execution_intent=_recording(calls, answer))
    mmr_cli._handle_strategy_resolve_intent(mmr, plain)
    mmr_cli._handle_strategy_resolve_intent(mmr, stated)
    assert calls == [(('intent-1', 'why'), {}), (('intent-1', 'why'), {'stop_filled': 0.0})]
    assert all(success for success, _ in said) and 'released stop order(s) 2, 0 share(s) booked' in said[-1][1]

    def older_service(*args, **kwargs):
        raise TypeError("resolve_execution_intent() got an unexpected keyword argument 'stop_filled'")

    said.clear()
    mmr_cli._handle_strategy_resolve_intent(SimpleNamespace(resolve_execution_intent=older_service), stated)
    (success, message), = said
    assert success is False and message.startswith('Resolve refused:') and 'nothing was resolved' in message
    assert isinstance(parser, argparse.ArgumentParser)
