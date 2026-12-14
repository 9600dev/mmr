"""The direct order RPC never answers a failure that has no words (BUG-183).

``TraderServiceApi.place_order_simple`` (`mmr buy` / `sell` / `close`) could hand back a
bare failure in two ways:

* the placement ended and produced neither an order nor an error - the handler's last line
  answered ``SuccessFail.fail()``: no reason, and no word that the order may be at the
  broker. No path of today's Trader ends that way; a later one that does must not be
  answered like this;
* the placement raised an exception that has no text (``asyncio.TimeoutError()``, a bare
  ``RuntimeError()``): ``str(ex)`` is '' and so was the error.

`mmr sell X --quantity 10 --json` printed ``"error": ""`` for both.

Now the first is ``UNKNOWN: the placement ended without a result; the order MAY have been
placed - reconcile with `mmr orders``` with the request's id, and the second is the
exception's type name. A failure that has words keeps them, letter for letter.
"""
import asyncio
import json

import pytest
import reactivex as rx
from ib_async import Stock

import trader.mmr_cli as mmr_cli
from test_direct_gate_opening_authority import _RecordingTrader
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.order_split import SplitPlan


class _Ending(_RecordingTrader):
    """A Trader whose placement ends as the test says: with this observable."""

    def __init__(self, observable):
        super().__init__(False, SplitPlan(0.0, 10.0))
        self._observable = observable

    async def place_order_simple(self, **order):
        self.handed.append(order)
        return self._observable


def _reply(observable, intent=''):
    return asyncio.run(TraderServiceApi(_Ending(observable)).place_order_simple(
        Stock('AUDIT', 'SMART', 'USD', conId=100, primaryExchange='NASDAQ'), 'SELL',
        equity_amount=None, quantity=10.0, limit_price=None, market_order=True, client_intent_id=intent))


NO_RESULT = ('UNKNOWN: the placement ended without a result; the order MAY have been placed - '
             'reconcile with `mmr orders`')


@pytest.mark.parametrize('intent,tail', [('', ''), ('sell-1', ' (intent sell-1)')],
                         ids=['no request id', 'a request id'])
def test_a_placement_that_ends_without_a_result_is_answered_unknown_with_the_request_id(intent, tail):
    result = _reply(rx.empty(), intent)
    assert not result.is_success()
    assert result.error == NO_RESULT + tail
    # Nothing is claimed about what was sent: the order may be at the broker.
    assert result.not_submitted is False
    assert result.client_intent_id == intent


def test_the_id_named_is_the_one_the_trader_filed_the_request_under():
    ended = rx.empty()
    setattr(ended, 'client_intent_id', 'filed-as-7')
    result = _reply(ended, intent='')
    assert result.error == NO_RESULT + ' (intent filed-as-7)' and result.client_intent_id == 'filed-as-7'


@pytest.mark.parametrize('raised', [asyncio.TimeoutError(), RuntimeError(), ValueError('   ')],
                         ids=['a timeout', 'a bare RuntimeError', 'only blanks'])
def test_an_exception_that_has_no_text_is_reported_by_its_type_name(raised):
    result = _reply(rx.throw(raised))
    assert not result.is_success()
    assert result.error == type(raised).__name__ and result.exception is raised


def test_an_exception_that_has_text_keeps_it_letter_for_letter():
    """The control: nothing is added to, or taken from, a failure that says something."""
    raised = RuntimeError(' REJECTED: intent x: Opening exposure requires an approved proposal. ')
    result = _reply(rx.throw(raised))
    assert result.error == str(raised) and result.exception is raised


@pytest.mark.parametrize('observable', [rx.empty(), rx.throw(asyncio.TimeoutError())],
                         ids=['no result', 'an exception with no text'])
def test_the_command_line_prints_an_error_that_has_words_for_both(observable, monkeypatch, capsys):
    result = _reply(observable)
    monkeypatch.setattr(mmr_cli, '_json_mode', True)
    mmr_cli._print_trade_result(result, 'SELL', 'AUDIT')
    out = capsys.readouterr().out
    printed = json.loads(out[out.index('{'):])
    assert printed['success'] is False and printed['error'].strip()
    assert printed['error'] == result.error
