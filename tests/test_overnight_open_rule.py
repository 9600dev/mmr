"""Opening limit orders and the US overnight session (23x5, since 2026-12-06).

Measured on the paper gateway, 2026-12-08 21:15 New York: a marketable LIMIT
buy with the outside-regular-hours attribute FILLED AT ONCE (before 23x5 it
rested until the 04:00 pre-market); the book was thin and jumped (F 11.77 /
11.80, then 11.68 / 12.55 a minute later); a MARKET order was HELD until 09:30
and a STOP did not trigger. So an OPENING limit placed while the regular and
extended sessions are closed has to be asked for; exits are never refused; and
a market order sent then tells the operator it is being held.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import json
from types import SimpleNamespace

import pytest

import trader.mmr_cli as cli
from review.test_review_order_contract import _stock, _trader
from trader.common.reactivex import SuccessFail
from trader.objects import Action
from trader.trading.proposal import ExecutionSpec

UTC = dt.timezone.utc
OVERNIGHT = dt.datetime(2026, 12, 9, 2, 15, tzinfo=UTC)          # Tuesday 21:15 New York
PRE_MARKET = dt.datetime(2026, 12, 9, 9, 30, tzinfo=UTC)         # Wednesday 04:30 New York
REGULAR = dt.datetime(2026, 12, 9, 15, 0, tzinfo=UTC)            # Wednesday 10:00 New York
SATURDAY = dt.datetime(2026, 12, 12, 17, 0, tzinfo=UTC)

LIMIT = ExecutionSpec(order_type='LIMIT', limit_price=10.0)


def _at(trader, instant):
    trader._order_instant = lambda: instant
    return trader


@pytest.fixture
def trader():
    made = []

    def make(held=0, at=OVERNIGHT):
        t = _at(_trader(held=held), at)
        made.append(t)
        return t
    yield make
    for t in made:
        t.order_tracker.close(timeout=1)


def _expressive(t, action, quantity, spec):
    return asyncio.run(t.place_expressive_order(_stock(), action, quantity, spec.to_dict()))


def _simple(t, action, quantity, limit_price=10.0, **kw):
    async def run():
        observable = await t.place_order_simple(_stock(), action, None, quantity, limit_price,
                                                limit_price is None, 0.0, **kw)
        errors, placed = [], []
        observable.subscribe(on_next=placed.append, on_error=errors.append)
        return errors, placed, observable
    return asyncio.run(run())


# --------------------------------------------------------------------- propose -> approve

def test_an_opening_limit_placed_overnight_is_refused_and_nothing_is_sent(trader):
    t = trader()
    result = _expressive(t, 'BUY', 5, LIMIT)
    assert not result.is_success()
    assert result.error.startswith('AUDIT: the NYSE regular and extended sessions are closed')
    assert 'overnight session' in result.error
    assert '`--overnight`' in result.error and '`--no-outside-rth`' in result.error
    assert t.placed == []


def test_asked_for_the_same_order_goes_out(trader):
    t = trader()
    spec = ExecutionSpec(order_type='LIMIT', limit_price=10.0, allow_overnight=True)
    assert _expressive(t, 'BUY', 5, spec).is_success()
    assert [str(trade.order.action) for trade in t.placed] == ['BUY']


def test_without_the_outside_hours_attribute_it_rests_for_the_regular_session(trader):
    t = trader()
    spec = ExecutionSpec(order_type='LIMIT', limit_price=10.0, outside_rth=False)
    assert _expressive(t, 'BUY', 5, spec).is_success()
    (placed,) = t.placed
    assert placed.order.outsideRth is False


def test_a_market_open_is_not_under_the_rule(trader):
    """IB holds a market order for the regular open whatever the attribute."""
    t = trader()
    assert _expressive(t, 'BUY', 5, ExecutionSpec(order_type='MARKET')).is_success()
    assert len(t.placed) == 1


@pytest.mark.parametrize('instant', [PRE_MARKET, REGULAR])
def test_in_the_extended_or_regular_session_nothing_changes(trader, instant):
    t = trader(at=instant)
    assert _expressive(t, 'BUY', 5, LIMIT).is_success()
    assert len(t.placed) == 1


def test_at_a_weekend_the_first_session_to_open_is_the_overnight_one(trader):
    t = trader(at=SATURDAY)
    result = _expressive(t, 'BUY', 5, LIMIT)
    assert not result.is_success() and 'overnight session' in result.error and t.placed == []


def test_an_exit_is_never_refused_for_the_hour_it_is_sent_at(trader):
    """A take-profit or a close filling overnight at its limit is what it is for."""
    t = trader(held=5)
    assert _expressive(t, 'SELL', 5, LIMIT).is_success()
    assert [(str(trade.order.action), float(trade.order.totalQuantity)) for trade in t.placed] == [('SELL', 5.0)]


def test_a_position_crossing_order_keeps_its_reduction_and_refuses_only_the_opening_half(trader):
    t = trader(held=3)
    result = _expressive(t, 'SELL', 5, LIMIT)
    assert [(str(trade.order.action), float(trade.order.totalQuantity)) for trade in t.placed] == [('SELL', 3.0)]
    assert not result.is_success() or getattr(result, 'execution_outcome', {}).get('opening', {}).get('status') != 'SUBMITTED'


def test_an_unreadable_clock_refuses_the_open(trader):
    t = trader(at=None)
    result = _expressive(t, 'BUY', 5, LIMIT)
    assert not result.is_success() and 'cannot tell whether the NYSE extended session is open' in result.error
    assert 'fail-closed' in result.error and t.placed == []


def test_the_opt_in_must_be_a_boolean():
    assert ExecutionSpec(allow_overnight='yes').validate() == ['allow_overnight must be a boolean']  # type: ignore[arg-type]
    assert ExecutionSpec(allow_overnight=True).validate() == []
    assert ExecutionSpec().allow_overnight is False
    assert ExecutionSpec.from_dict(ExecutionSpec(allow_overnight=True).to_dict()).allow_overnight is True


# --------------------------------------------------------------------- mmr buy / sell

def test_a_direct_opening_limit_overnight_is_refused(trader):
    t = trader()
    errors, placed, _ = _simple(t, Action.BUY, 5)
    assert placed == [] and t.placed == []
    assert len(errors) == 1 and 'overnight session' in str(errors[0]) and str(errors[0]).startswith('AUDIT: ')


def test_a_direct_opening_limit_overnight_goes_out_when_asked_for(trader):
    t = trader()
    errors, placed, _ = _simple(t, Action.BUY, 5, allow_overnight=True)
    assert errors == [] and len(t.placed) == 1


def test_a_direct_market_open_overnight_is_not_under_the_rule(trader):
    t = trader()
    errors, placed, _ = _simple(t, Action.BUY, 5, limit_price=None)
    assert errors == [] and len(t.placed) == 1


def test_a_direct_exit_limit_overnight_goes_out(trader):
    t = trader(held=5)
    errors, placed, _ = _simple(t, Action.SELL, 5)
    assert errors == [] and [str(trade.order.action) for trade in t.placed] == ['SELL']


def test_a_direct_flip_overnight_places_the_reduction_and_refuses_the_opening_half(trader):
    t = trader(held=3)
    errors, placed, observable = _simple(t, Action.SELL, 5)
    assert errors == []
    assert [(str(trade.order.action), float(trade.order.totalQuantity)) for trade in t.placed] == [('SELL', 3.0)]
    outcome = observable.execution_outcome
    assert outcome['reduction']['status'] == 'SUBMITTED'
    assert outcome['opening']['status'] == 'REJECTED' and 'overnight session' in outcome['opening']['error']


def test_a_direct_flip_in_the_regular_session_places_both_halves(trader):
    t = trader(held=3, at=REGULAR)
    errors, placed, observable = _simple(t, Action.SELL, 5)
    assert errors == []
    assert [float(trade.order.totalQuantity) for trade in t.placed] == [3.0, 2.0]
    assert observable.execution_outcome['opening']['status'] == 'SUBMITTED'


# --------------------------------------------------------------------- SDK and CLI

def _sdk(monkeypatch, instant):
    from test_sdk import FakeSecurityDefinition, FakeTrade, _make_mmr_with_mock, _make_mock_rpc
    from trader import sdk
    mock_client = _make_mock_rpc()
    rpc = mock_client.rpc.return_value
    rpc.resolve_symbol.return_value = [FakeSecurityDefinition()]
    rpc.place_order_simple.return_value = SuccessFail.success(obj=FakeTrade())
    monkeypatch.setattr(sdk.MMR, '_order_instant', staticmethod(lambda: instant))
    return _make_mmr_with_mock(mock_client), rpc


def test_the_sdk_passes_the_opt_in_and_defaults_to_off(monkeypatch):
    mmr, rpc = _sdk(monkeypatch, REGULAR)
    mmr.buy('AMD', limit_price=10.0, quantity=5)
    assert rpc.place_order_simple.call_args[1]['allow_overnight'] is False
    mmr.buy('AMD', limit_price=10.0, quantity=5, allow_overnight=True)
    assert rpc.place_order_simple.call_args[1]['allow_overnight'] is True
    mmr.sell('AMD', limit_price=10.0, quantity=5, allow_overnight=True)
    assert rpc.place_order_simple.call_args[1]['allow_overnight'] is True


def test_a_market_order_sent_outside_the_regular_session_says_it_is_held(monkeypatch):
    mmr, rpc = _sdk(monkeypatch, OVERNIGHT)
    result = mmr.sell('AMD', market=True, quantity=5)
    (note,) = result.notes
    assert 'regular session closed at 16:00' in note and 'held until the next session' in note
    assert 'state `--limit PRICE` in place of `--market`' in note        # it names no side: said after a buy too


def test_in_the_regular_session_there_is_nothing_to_say(monkeypatch):
    mmr, rpc = _sdk(monkeypatch, REGULAR)
    assert mmr.sell('AMD', market=True, quantity=5).notes == []


def test_a_limit_order_carries_no_hold_note(monkeypatch):
    mmr, rpc = _sdk(monkeypatch, OVERNIGHT)
    assert not getattr(mmr.sell('AMD', limit_price=10.0, quantity=5), 'notes', None)


def test_a_failed_market_order_carries_no_hold_note(monkeypatch):
    mmr, rpc = _sdk(monkeypatch, OVERNIGHT)
    rpc.place_order_simple.return_value = SuccessFail.fail(error='refused')
    assert not getattr(mmr.sell('AMD', market=True, quantity=5), 'notes', None)


def test_a_close_outside_the_regular_session_says_it_is_held(monkeypatch):
    from test_sdk import FakeContract
    mmr, rpc = _sdk(monkeypatch, OVERNIGHT)
    rpc.list_strategy_holdings.return_value = []
    mmr._contract_by_conid = {4391: FakeContract(conId=4391, symbol='AMD')}
    result = mmr.close_position('AMD', con_id=4391, _pos_size=11.0)
    assert result.is_success() and len(result.notes) == 1 and 'held until the next session' in result.notes[0]


def test_the_cli_prints_the_note_for_a_sell_and_for_a_close(monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', True)
    result = SuccessFail.success(obj=SimpleNamespace(order=SimpleNamespace(orderId=7),
                                                     orderStatus=SimpleNamespace(status='PreSubmitted'), log=[]))
    result.notes = ['NYSE regular session closed at 16:00; a market order sent at 21:15 is held']
    cli._print_trade_result(result, 'SELL', 'F')
    assert json.loads(capsys.readouterr().out)['notes'] == result.notes

    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setattr(cli, '_interactive', False)
    import pandas as pd
    fake = SimpleNamespace(
        portfolio=lambda: pd.DataFrame([{'symbol': 'F', 'conId': 9599491, 'position': 2.0}]),
        close_position=lambda *a, **kw: result, _position_map={})
    cli._handle_close(fake, SimpleNamespace(target='F', conid=None, quantity=None, yes=True))
    assert json.loads(capsys.readouterr().out)['notes'] == result.notes


def test_without_a_note_the_key_is_absent(monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', True)
    result = SuccessFail.success(obj=SimpleNamespace(order=SimpleNamespace(orderId=7),
                                                     orderStatus=SimpleNamespace(status='Submitted'), log=[]))
    cli._print_trade_result(result, 'SELL', 'F')
    assert 'notes' not in json.loads(capsys.readouterr().out)


def test_the_cli_has_the_flag_on_propose_buy_and_sell():
    parser = cli.build_parser() if hasattr(cli, 'build_parser') else None
    if parser is None:
        pytest.skip('the CLI builds its parser inline')
    for argv in (['propose', 'F', 'BUY', '--limit', '11.8', '--quantity', '1', '--overnight'],
                 ['buy', 'F', '--limit', '11.8', '--quantity', '1', '--overnight'],
                 ['sell', 'F', '--limit', '11.8', '--quantity', '1', '--overnight']):
        assert parser.parse_args(argv).overnight is True
    assert parser.parse_args(['buy', 'F', '--limit', '11.8', '--quantity', '1']).overnight is False
