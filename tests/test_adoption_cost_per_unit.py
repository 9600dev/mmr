"""Adopting a holding whose contract has a multiplier requires its cost per unit (BUG-330).

`mmr strategies adopt NAME CONID --attest` without `--avg-cost` took the
broker's average cost as the PRICE the protective stop is planned from. For an
option or a future IB reports that cost per CONTRACT (price x multiplier): an
option bought at 5.00 was adopted at 500 and the executor's SELL stop went out
at 460 - above the market, so it sells the holding the moment it is placed.

The rules, one test (at least) each:

  1. A holding whose contract states a multiplier other than 1 is not adopted
     without a stated cost; the message names the multiplier and asks for the
     cost per unit. Nothing is changed by the attempt.
  2. Either place that states the multiplier is enough: the contract of the
     broker's own position row, or the instrument's catalogue row.
  3. With the cost stated the adoption goes through at that cost.
  4. A stock is adopted exactly as before: an empty multiplier, None, '1',
     '1.0', no contract on the row, no catalogue, a catalogue that fails.
  5. A multiplier that is stated and cannot be read as 1 is not 1.

And to the broker: the stop that is sent, and the strategy's close of the
holding once it is adopted.
"""
import asyncio
import datetime as dt
from types import SimpleNamespace

import pytest
from ib_async import Contract

import test_executor_attested_protective_adoption as attested
import test_legacy_holding_adoption as legacy
from non_stock_harness import definition
from trader import mmr_cli
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.strategy.auto_executor import AutoExecutionError, _multiplier_other_than_one

OWNER, CONID = legacy.OWNER, legacy.CONID


def _message(multiplier) -> str:
    return (f'{OWNER}/{CONID} has a contract multiplier of {multiplier}: the broker average cost is per '
            f'contract (price x multiplier), not the price a protective stop is planned from; pass the cost '
            f'per unit explicitly (--avg-cost)')


def _contract(multiplier, sec_type='OPT'):
    return Contract(conId=CONID, symbol='AUDIT', secType=sec_type, exchange='SMART', currency='USD',
                    multiplier=multiplier)


def _holding(tmp_path, *, avg_cost=500.0, row_contract=None, catalogue=None):
    """The legacy holding of 10, with what the broker's position row and the
    catalogue state about its contract. ``catalogue``: None = the SDK has no
    resolver at all (the stock harness as it always was); a list = what the
    resolver answers; an exception = what it raises."""
    executor = legacy._legacy_executor(tmp_path, broker_position=10.0, avg_cost=avg_cost)
    sdk = executor._get_sdk()
    if row_contract is not None:
        sdk.execution_snapshot()['positions'][0]['contract'] = row_contract
    if catalogue is not None:
        def resolve(symbol, **hints):
            if isinstance(catalogue, Exception):
                raise catalogue
            return list(catalogue)
        sdk.resolve = resolve
    return executor


def _untouched(executor) -> bool:
    return (executor.state.open_position(OWNER, CONID)['ownership_epoch'] is None
            and legacy._cost_events(executor.state) == []
            and executor.management_requests == []
            and (OWNER, CONID, 'legacy holding') in executor._ownership_warnings)


# --------------------------------------------------------------------------
# 1, 2. A multiplier other than 1, wherever it is stated
# --------------------------------------------------------------------------

@pytest.mark.parametrize('row_contract, catalogue, stated', [
    (_contract('100'), None, '100'),                                            # the broker's own row
    (None, [definition(conId=CONID, symbol='AUDIT', secType='OPT', exchange='SMART',
                       currency='USD', multiplier='100')], '100'),              # the catalogue row alone
    ({'conId': CONID, 'multiplier': '50'}, None, '50'),                         # a row whose contract is a mapping
    (_contract('', 'STK'), [definition(conId=CONID, symbol='AUDIT', secType='FUT', exchange='CME',
                                       currency='USD', multiplier='50')], '50'),  # the two disagree: the one that says so counts
    (_contract(''), [SimpleNamespace(multiplier=''), SimpleNamespace(multiplier='20')], '20'),   # a later venue copy
])
def test_a_holding_with_a_multiplier_is_not_adopted_without_a_stated_cost(tmp_path, row_contract, catalogue, stated):
    executor = _holding(tmp_path, row_contract=row_contract, catalogue=catalogue)
    with pytest.raises(AutoExecutionError) as refused:
        executor.adopt_legacy_holding(OWNER, CONID)
    assert str(refused.value) == _message(stated)
    assert _untouched(executor)


def test_the_multiplier_is_asked_before_the_broker_cost(tmp_path):
    """A broker cost that cannot be read is not what stands in the way: the
    operator is told what to state, not to look for a number that would not
    have been used."""
    executor = _holding(tmp_path, avg_cost=None, row_contract=_contract('100'))
    with pytest.raises(AutoExecutionError) as refused:
        executor.adopt_legacy_holding(OWNER, CONID)
    assert str(refused.value) == _message('100')
    assert _untouched(executor)


@pytest.mark.parametrize('kwargs, message', [
    (dict(broker_position=5.0),
     f'broker holds 5 of conId {CONID}, less than the 10 attributed to {OWNER}; reconcile before adopting'),
    (dict(complete=False), 'broker position snapshot is incomplete; retry once the trader is connected'),
])
def test_the_earlier_refusals_still_come_first(tmp_path, kwargs, message):
    executor = legacy._legacy_executor(tmp_path, avg_cost=500.0, **kwargs)
    executor._get_sdk().execution_snapshot()['positions'][0]['contract'] = _contract('100')
    with pytest.raises(AutoExecutionError) as refused:
        executor.adopt_legacy_holding(OWNER, CONID)
    assert str(refused.value) == message


def test_the_message_holds_no_word_a_caller_files_a_reply_by():
    text = _message('100').lower()
    for word in ('unknown', 'deferred:', 'partial:', 'timeout', 'timed out', 'connection', 'reject', 'refus',
                 'risk gate', 'margin', 'leverage'):
        assert word not in text


# --------------------------------------------------------------------------
# 3. The cost stated
# --------------------------------------------------------------------------

@pytest.mark.parametrize('row_contract, catalogue', [
    (_contract('100'), None),
    (None, [definition(conId=CONID, symbol='AUDIT', secType='OPT', exchange='SMART', currency='USD',
                       multiplier='100')]),
])
def test_with_the_cost_per_unit_stated_the_holding_is_adopted_at_it(tmp_path, row_contract, catalogue):
    executor = _holding(tmp_path, row_contract=row_contract, catalogue=catalogue)
    adopted = executor.adopt_legacy_holding(OWNER, CONID, avg_cost=5.0)
    assert (adopted['quantity'], adopted['avg_cost']) == (10.0, 5.0)
    assert executor.state.open_position(OWNER, CONID)['avg_cost'] == pytest.approx(5.0)
    assert executor.management_requests == [True]


def test_a_stated_cost_is_not_looked_up_in_the_catalogue(tmp_path):
    """The multiplier decides only whether the BROKER's cost may be used."""
    asked = []
    executor = _holding(tmp_path, row_contract=_contract('100'))
    executor._get_sdk().resolve = lambda symbol, **hints: asked.append(symbol) or []
    executor.adopt_legacy_holding(OWNER, CONID, avg_cost=5.0)
    assert asked == []


def test_the_rpc_answers_with_the_message_and_then_with_the_adoption(tmp_path):
    executor = _holding(tmp_path, row_contract=_contract('100'))
    api = StrategyServiceApi(SimpleNamespace(auto_executor=executor))
    first = asyncio.run(api.adopt_legacy_holding(OWNER, CONID))
    assert not first.is_success() and first.error == _message('100')
    second = asyncio.run(api.adopt_legacy_holding(OWNER, CONID, 5.0))
    assert second.is_success(), second.error
    assert second.obj['avg_cost'] == 5.0


# --------------------------------------------------------------------------
# 4. A stock, exactly as before
# --------------------------------------------------------------------------

_STOCK_ROW = definition(conId=CONID, symbol='AUDIT', secType='STK', exchange='SMART', currency='USD')


@pytest.mark.parametrize('row_contract, catalogue', [
    (None, None),                                             # the harness as it always was
    (_contract('', 'STK'), None),                             # what IB reports for a stock
    (_contract('', 'STK'), [_STOCK_ROW]),
    (_contract('1', 'STK'), [_STOCK_ROW]),
    (_contract('1.0', 'STK'), None),
    (_contract(' 1 ', 'STK'), None),
    ({'conId': CONID}, None),                                 # a mapping that states none
    ({'conId': CONID, 'multiplier': None}, None),
    (float('nan'), None),                                     # a frame adapter's absent cell
    (None, []),                                               # no catalogue row
    (None, RuntimeError('trader service is not answering')),  # a catalogue that cannot be read
    (None, [SimpleNamespace()]),                              # a row with no such field
    (None, [SimpleNamespace(multiplier=1)]),
])
def test_a_stock_is_adopted_at_the_broker_s_average_cost_as_before(tmp_path, row_contract, catalogue):
    executor = _holding(tmp_path, avg_cost=25.5, row_contract=row_contract, catalogue=catalogue)
    adopted = executor.adopt_legacy_holding(OWNER, CONID)
    after = executor.state.open_position(OWNER, CONID)
    assert adopted == {'strategy': OWNER, 'conid': CONID, 'quantity': 10.0, 'avg_cost': 25.5,
                       'ownership_epoch': after['ownership_epoch'],
                       'ownership_started_at': after['ownership_started_at']}
    (_sequence, _epoch, _attestation, start, end, delta, notional, conflict), = legacy._cost_events(executor.state)
    assert (start, end, delta, notional, conflict) == (0.0, 10.0, 10.0, 255.0, False)
    assert executor.management_requests == [True]


def test_another_instrument_s_multiplier_says_nothing_about_this_holding(tmp_path):
    executor = _holding(tmp_path, avg_cost=25.5)
    executor._get_sdk().execution_snapshot()['positions'].insert(
        0, {'conId': CONID + 1, 'position': 3.0, 'avgCost': 500.0, 'contract': _contract('100')})
    assert executor.adopt_legacy_holding(OWNER, CONID)['avg_cost'] == 25.5


# --------------------------------------------------------------------------
# 5. What a multiplier field states
# --------------------------------------------------------------------------

@pytest.mark.parametrize('raw', [None, '', '   ', '1', '1.0', ' 1 ', '1e0', '+1', 1, 1.0])
def test_no_multiplier_and_the_number_one_are_not_a_multiplier_other_than_one(raw):
    assert _multiplier_other_than_one(raw) is None


@pytest.mark.parametrize('raw, stated', [
    ('100', '100'), ('50', '50'), (' 20 ', '20'), (100, '100'), (0.1, '0.1'), ('1000', '1000'),
    ('0', '0'), ('-1', '-1'), ('nan', 'nan'), ('inf', 'inf'), ('abc', 'abc'), ('1,000', '1,000'),
    ('1.0000001', '1.0000001'), (True, 'True'), (float('nan'), 'nan'),
])
def test_everything_else_that_is_stated_is_a_multiplier_other_than_one(raw, stated):
    assert _multiplier_other_than_one(raw) == stated


@pytest.mark.parametrize('multiplier', ['0', 'abc', 'nan', '-1'])
def test_a_multiplier_that_cannot_be_read_as_one_asks_for_the_cost(tmp_path, multiplier):
    executor = _holding(tmp_path, row_contract=_contract(multiplier))
    with pytest.raises(AutoExecutionError) as refused:
        executor.adopt_legacy_holding(OWNER, CONID)
    assert str(refused.value) == _message(multiplier)
    assert _untouched(executor)


# --------------------------------------------------------------------------
# To the broker: the stop that is sent, and the holding's close
# --------------------------------------------------------------------------

def _option_executor(tmp_path, monkeypatch, *, stop_ids):
    """The real executor over the RPC-style fake of the attested-adoption
    tests, holding 10 of an option that trades at 5.00: IB reports its
    average cost as 500 and its contract with a multiplier of 100."""
    sdk = attested.LegacyStopSDK(stop_ids=stop_ids)
    contract = _contract('100')
    sdk.position_rows = [dict(conId=CONID, position=10.0, avgCost=500.0, contract=contract)]
    sdk.secdef = SimpleNamespace(symbol='LEG', exchange='SMART', primaryExchange='', currency='USD',
                                 secType='OPT', conId=CONID, multiplier='100')
    return attested._legacy_holding(tmp_path, monkeypatch, sdk), sdk


def test_no_stop_above_the_market_is_sent_for_an_adopted_option(tmp_path, monkeypatch):
    """Before: the adoption went through at 500 and the next management pass
    sent a SELL stop of 10 at 460 for an option trading at 5.00."""
    executor, sdk = _option_executor(tmp_path, monkeypatch, stop_ids=())
    executor.manage_positions()

    with pytest.raises(AutoExecutionError) as refused:
        executor.adopt_legacy_holding(attested.OWNER, CONID)
    assert str(refused.value) == _message('100').replace(OWNER, attested.OWNER)
    executor.manage_positions()
    assert sdk.protective_calls == [] and sdk.approve_calls == [] and sdk.cancel_calls == []
    assert executor.state.open_position(attested.OWNER, CONID)['ownership_epoch'] is None

    executor.adopt_legacy_holding(attested.OWNER, CONID, avg_cost=5.0)
    executor.manage_positions()
    stop, = sdk.protective_calls
    assert (stop['action'], stop['order_type'], stop['quantity'], stop['con_id']) == ('SELL', 'STP', 10.0, CONID)
    assert stop['aux_price'] == 4.6


def test_the_strategy_s_close_goes_out_in_full_once_the_cost_is_stated(tmp_path, monkeypatch):
    """The adoption that is not made keeps the holding where it was before
    any adoption (its close waits, as it does for every holding that has no
    ownership epoch); the adoption with a cost releases the close as an
    adoption always did: own stop cancelled, all 10 sold."""
    executor, sdk = _option_executor(tmp_path, monkeypatch, stop_ids=(attested.STOP,))
    executor.manage_positions()
    executor._execute_close(attested.OWNER, CONID, attested.ENTRY + dt.timedelta(minutes=1), 10, 'SELL signal')
    close, = executor.intents.all(kind='CLOSE', active=True)
    assert close['status'] == 'WAITING' and sdk.approve_calls == []

    with pytest.raises(AutoExecutionError):
        executor.adopt_legacy_holding(attested.OWNER, CONID)
    executor.manage_positions()
    assert sdk.approve_calls == [] and sdk.cancel_calls == [], 'as before any adoption: nothing sent, nothing cancelled'
    assert executor.intents.get(close['intent_id'])['status'] == 'WAITING', 'the close is still a durable request'

    executor.adopt_legacy_holding(attested.OWNER, CONID, avg_cost=5.0)
    executor.manage_positions()
    assert sdk.cancel_calls == [attested.STOP]
    assert sdk.approve_calls == [300] and sdk.propose_calls[-1]['quantity'] == 10
    assert sdk.propose_calls[-1]['action'] == 'SELL'
    assert executor.state.open_position(attested.OWNER, CONID) is None
    assert executor.intents.get(close['intent_id'])['status'] == 'FILLED'


# --------------------------------------------------------------------------
# The help text
# --------------------------------------------------------------------------

def test_the_help_of_avg_cost_says_when_it_is_required(capsys):
    with pytest.raises(SystemExit):
        mmr_cli.build_parser().parse_args(['strategies', 'adopt', '--help'])
    text = ' '.join(capsys.readouterr().out.split())
    assert 'Required for a contract with a multiplier other than 1 (an option, a future)' in text
    assert 'defaults to the broker average cost' in text
