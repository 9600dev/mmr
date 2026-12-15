"""Printing text as text, and figures in full, changed no exit. (BUG-353, BUG-355, BUG-356, BUG-357)

The command line now prints every value it did not write as text (it used to
read them as console markup), and prints an order's size and price with every
digit. Both are changes to what is PRINTED, on paths that orders take - and
in `close` and `resize-positions` the figure is formatted BEFORE the order is
sent - so this file states what must not have moved: what each exit asks of
trader_service.

Every row is an exit, sent through the real ``main()``, the real handler and
the real SDK over a recording trader_service, in the states the repair newly
reports: the far side answers in words with a closing tag, with a style, and
in plain words (the control), and the holdings include sizes the old format
rounded (7.5, 12345.67, 1234567 shares).

``test_what_an_exit_asks_of_trader_service_is_what_it_was`` looks only at
what was asked of trader_service - whatever the command printed or raised -
so the same file runs on the tree before the repair, and passed there for
every row (measured on f3ae013e: 45 of 45).
"""
from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Callable, NamedTuple, Optional

import pytest
from ib_async import Contract

from agent_surface_harness import (AccountRpc, Holding, SentOrder,  # noqa: F401 (fixtures)
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr, sdk_over)
from trader.common.reactivex import SuccessFail

BOOK = (Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
        Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=-2.0),
        Holding('BIG', 600001, 1234567.0, primary='NYSE', price=1.0, daily_pnl=-3.0),
        Holding('ODD', 700001, 12345.67, primary='NYSE', price=2.0, daily_pnl=-4.0),
        Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0))
CON_IDS = {holding.symbol: holding.con_id for holding in BOOK}

WORDS = {
    'a closing tag': 'beside working reductions [/stop 1090]',
    'a style': 'beside working reductions [stop 1090, trail 1091]',
    'plain words': 'beside working reductions owned elsewhere',
}


def _placed(words: str) -> Callable:
    """The order is accepted, and the answer names a working exit it replaced."""
    def place(**order):
        trade = SimpleNamespace(order=SimpleNamespace(orderId=1091), orderStatus=SimpleNamespace(status='Submitted'),
                                log=[])
        answer = SuccessFail.success(obj=trade)
        answer.warnings = [f'cancelled working STP SELL 100 at 10.4 (order 1090): {words}']
        return answer
    return place


def _the_reduction_placed_the_opening_refused(words: str) -> Callable:
    def place(**order):
        answer = SuccessFail.fail(error=f'PARTIAL: reduction of 100 submitted (order 1091); the opening remainder of '
                                        f'200 was refused: {words}')
        answer.obj = {'reduction': {'status': 'SUBMITTED', 'order_ids': [1091], 'quantity': 100.0},
                      'opening': {'status': 'REFUSED', 'quantity': 200.0}}
        answer.warnings = [f'cancelled working STP SELL 100 at 10.4 (order 1090): {words}']
        return answer
    return place


_F_HELD_BY_A_STRATEGY = [{'strategy': 'orb_f', 'conid': 9599491, 'quantity': 100.0, 'protective_order_id': 1090}]


def _the_executor_defers(words: str) -> dict:
    report = {'strategy': 'orb_f', 'status': 'DEFERRED', 'quantity': 100.0, 'detail': words}
    return {'list_strategy_holdings': lambda conid=None: list(_F_HELD_BY_A_STRATEGY),
            'close_strategy_holding': lambda strategy, conid, reason: SuccessFail.success(obj=report)}


class Exit(NamedTuple):
    argv: list
    answers: Callable[[str], dict]          # the words -> how trader_service answers
    orders: list                            # what reaches the direct order entry, in order
    asked: list                             # everything asked of trader_service that is more than a read
    standalone: Optional[dict] = None       # for `protect`: what the standalone entry was asked to place


def _direct(words: str) -> dict:
    return {'place_order_simple': _placed(words)}


EXITS = {
    'a plain close': Exit(['close', 'F', '--yes'], _direct, [SentOrder(9599491, 'F', 'SELL', 100.0, True, None)],
                          ['place_order_simple']),
    'a partial close': Exit(['close', 'F', '--quantity', '40', '--yes'], _direct,
                            [SentOrder(9599491, 'F', 'SELL', 40.0, True, None)], ['place_order_simple']),
    'a close of a fractional holding': Exit(['close', 'WDS', '--yes'], _direct,
                                            [SentOrder(500001, 'WDS', 'SELL', 7.5, True, None)],
                                            ['place_order_simple']),
    'a close of a size the old format wrote with an exponent': Exit(
        ['close', 'BIG', '--yes'], _direct, [SentOrder(600001, 'BIG', 'SELL', 1234567.0, True, None)],
        ['place_order_simple']),
    'a close of a size the old format rounded': Exit(
        ['close', 'ODD', '--yes'], _direct, [SentOrder(700001, 'ODD', 'SELL', 12345.67, True, None)],
        ['place_order_simple']),
    'a partial close of a size the old format rounded': Exit(
        ['close', 'ODD', '--quantity', '2345.67', '--yes'], _direct,
        [SentOrder(700001, 'ODD', 'SELL', 2345.67, True, None)], ['place_order_simple']),
    'the cover of a short': Exit(['close', 'T', '--yes'], _direct,
                                 [SentOrder(37018770, 'T', 'BUY', 34.0, True, None)], ['place_order_simple']),
    'a sell placed beside a working stop': Exit(
        ['sell', 'F', '--market', '--quantity', '100'], _direct,
        [SentOrder(9599491, 'F', 'SELL', 100.0, True, None)], ['place_order_simple']),
    'the reduction half of a position-crossing sell': Exit(
        ['sell', 'F', '--market', '--quantity', '300'],
        lambda words: {'place_order_simple': _the_reduction_placed_the_opening_refused(words)},
        [SentOrder(9599491, 'F', 'SELL', 300.0, True, None)], ['place_order_simple']),
    "a strategy's holding, closed through its executor": Exit(
        ['close', 'F', '--yes'], _the_executor_defers, [], ['close_strategy_holding']),
    'a protective stop placed beside a working stop': Exit(
        ['protect', 'F', '--stop', '10.4'], lambda words: {'place_standalone_order': _placed(words)},
        [], ['place_standalone_order'],
        standalone={'action': 'SELL', 'quantity': 100.0, 'order_type': 'STP', 'aux_price': 10.4}),
    'a protective stop at a price the old format rounded, refused': Exit(
        ['protect', 'ODD', '--stop', '1.234567', '--quantity', '12345.67'],
        lambda words: {'place_standalone_order': lambda **order: SuccessFail.fail(error=f'DEFERRED: {words}')},
        [], ['place_standalone_order'],
        standalone={'action': 'SELL', 'quantity': 12345.67, 'order_type': 'STP', 'aux_price': 1.234567}),
    'a trailing stop on a fractional holding': Exit(
        ['protect', 'WDS', '--trail', '2.5'], lambda words: {'place_standalone_order': _placed(words)},
        [], ['place_standalone_order'],
        standalone={'action': 'SELL', 'quantity': 7.5, 'order_type': 'TRAIL', 'trailing_percent': 2.5}),
    'every close of the liquidation': Exit(
        ['close-all-positions', '--yes'], _direct,
        [SentOrder(9599491, 'F', 'SELL', 100.0, True, None), SentOrder(500001, 'WDS', 'SELL', 7.5, True, None),
         SentOrder(600001, 'BIG', 'SELL', 1234567.0, True, None),
         SentOrder(700001, 'ODD', 'SELL', 12345.67, True, None), SentOrder(37018770, 'T', 'BUY', 34.0, True, None)],
        ['cancel_all'] + ['place_order_simple'] * 5),
    'a close the operator is asked about and has no terminal to answer': Exit(
        ['close', 'ODD'], _direct, [], []),
}


def _send(named: str, said: str):
    """Run the exit with the far side answering in ``said``. What was asked of
    trader_service is in the rpc whatever the command printed - or raised."""
    exit_ = EXITS[named]
    rpc = AccountRpc(BOOK, **exit_.answers(WORDS[said]))
    sdk = sdk_over(rpc)
    sdk._resolve_contract = lambda symbol, sec_type='STK', exchange='', currency='': Contract(
        conId=CON_IDS.get(str(symbol), 9599491), symbol=str(symbol), secType=sec_type, exchange=exchange or 'SMART',
        primaryExchange='NYSE', currency=currency or 'USD')
    result: Any = None
    raised: Optional[BaseException] = None
    try:
        result = run_mmr(exit_.argv, sdk)
    except Exception as error:                                     # the old tree: MarkupError out of main()
        raised = error
    return rpc, result, raised


@pytest.mark.parametrize('said', WORDS)
@pytest.mark.parametrize('named', EXITS)
def test_what_an_exit_asks_of_trader_service_is_what_it_was(named, said):
    """THE DIFFERENTIAL. Each exit, answered in each kind of words: the orders at
    the direct order entry, the order handed to the standalone entry, and
    everything else asked of trader_service, are those of the table."""
    rpc, _, _ = _send(named, said)
    exit_ = EXITS[named]
    assert rpc.orders == exit_.orders
    assert rpc.more_than_reads == exit_.asked
    placed = [call.kwargs for call in rpc.made('place_standalone_order')]
    if exit_.standalone is None:
        assert placed == []
    else:
        assert len(placed) == 1
        assert {key: placed[0].get(key) for key in exit_.standalone} == exit_.standalone


@pytest.mark.parametrize('said', WORDS)
@pytest.mark.parametrize('named', EXITS)
def test_the_exit_is_reported_in_the_far_sides_words_and_not_by_a_traceback(named, said):
    """What the repair is for: no row raises, and the words reach the screen
    wherever the far side was asked at all."""
    rpc, result, raised = _send(named, said)
    assert raised is None, f'the command raised {raised!r}'
    assert 'Traceback' not in result.text and 'MarkupError' not in result.text
    # (the liquidation reports each close in one word and never printed what a close replaced)
    if EXITS[named].asked and named != 'every close of the liquidation':
        assert WORDS[said] in result.flat
