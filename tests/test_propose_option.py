"""`propose` for ONE option contract (the owner's answer of 2026-12-22 to K7).

With ``require_proposal_approval`` on there was no command-line way to open an
option: `mmr options buy|sell` are direct orders and are refused, and `mmr
propose` could name an underlying but no contract of its chain. `propose` now
takes an expiration, a strike and a right (``MMR.propose_option``).

What these hold:

* the contract is resolved at IB when it is proposed, exactly one conId has to
  answer, and that conId is the pin approval trades - nothing is picked among
  several, and a caller's own metadata cannot name another pin;
* the size is a whole number of contracts, stated; no amount, no automatic
  size, no exit legs;
* the quote recorded with the proposal is the option's own, not the stock's;
* the review block does not believe the stored terms: it asks IB which
  contract they name and says ``names`` only when that is the pinned conId,
  showing the contract in words with IB's multiplier; a pin or terms changed
  afterwards read ``DIFFERS``;
* approval sends the pinned contract and the stated number of contracts;
* a stock proposal is what it was.
"""
import dataclasses
import json

import pytest

from tests.approve_pipeline_fakes import (AAPL_CALL, AMD, CATALOGUE, Instrument, RecordingRpc, definition,
                                          make_sdk)
from trader import mmr_cli
from trader.trading.proposal import ExecutionSpec

# The option the tests propose: AAPL 2027-01-15 250 C is conId 700100 at IB.
TERMS = ('AAPL', '20270115', 250.0, 'C')
ADJUSTED = Instrument('AAPL', 700199, sec_type='OPT', primary='', multiplier='150')
OTHER = Instrument('AAPL', 700222, sec_type='OPT', primary='', multiplier='100')


class OptionRpc(RecordingRpc):
    """IB's contract lookup with a chain in it: an option query (one that
    states a strike) is answered from ``chain``, anything else as the fake
    catalogue answers."""

    def __init__(self, chain=None, **kwargs):
        super().__init__(catalogue=(*CATALOGUE, ADJUSTED, OTHER), **kwargs)
        self.chain = {TERMS: [AAPL_CALL]} if chain is None else chain
        self.option_queries = []

    def _rpc_resolve_contract(self, contract):
        if float(getattr(contract, 'strike', 0) or 0) > 0:
            self.option_queries.append(contract)
            key = (contract.symbol, contract.lastTradeDateOrContractMonth, float(contract.strike), contract.right)
            answers = self.chain.get(key, [])
            wanted = getattr(contract, 'tradingClass', '') or ''
            rows = [dataclasses.replace(definition(i), tradingClass=f'{i.symbol}{i.con_id % 10}') for i in answers]
            return [row for row in rows if not wanted or row.tradingClass == wanted]
        return super()._rpc_resolve_contract(contract)


@pytest.fixture
def world(tmp_path):
    rpc = OptionRpc()
    return make_sdk(str(tmp_path / 'p.duckdb'), rpc), rpc


def _limit(price=0.35):
    return ExecutionSpec(order_type='LIMIT', limit_price=price)


def _propose(sdk, **changes):
    arguments = dict(symbol='AAPL', action='BUY', expiration='2027-01-15', strike=250, right='C',
                     quantity=2, execution=_limit())
    arguments.update(changes)
    return sdk.propose_option(**arguments)


# --------------------------------------------------------------------------- what is stored

def test_one_contract_is_resolved_at_ib_and_pinned(world):
    sdk, rpc = world
    proposal_id, _leverage, _snapshot = _propose(sdk)
    stored = sdk._proposal_store().get(proposal_id)
    assert (stored.symbol, stored.action, stored.quantity, stored.amount, stored.sec_type, stored.status) == (
        'AAPL', 'BUY', 2.0, None, 'OPT', 'PENDING')
    assert stored.metadata['con_id'] == AAPL_CALL.con_id
    assert stored.metadata['option'] == {'expiration': '2027-01-15', 'strike': 250.0, 'right': 'C',
                                         'multiplier': '100', 'trading_class': 'AAPL0'}
    assert stored.execution.exit_type == 'NONE' and stored.execution.limit_price == 0.35
    asked = rpc.option_queries[0]
    assert (asked.symbol, asked.secType, asked.exchange, asked.currency, asked.lastTradeDateOrContractMonth,
            asked.strike, asked.right) == ('AAPL', 'OPT', 'SMART', 'USD', '20270115', 250.0, 'C')


@pytest.mark.parametrize('right, stored', [('c', 'C'), ('CALL', 'C'), ('p', 'P'), ('Put', 'P')])
def test_a_right_is_c_or_p_however_it_is_spelled(tmp_path, right, stored):
    rpc = OptionRpc(chain={('AAPL', '20270115', 250.0, stored): [AAPL_CALL]})
    sdk = make_sdk(str(tmp_path / 'p.duckdb'), rpc)
    proposal_id, *_ = _propose(sdk, right=right)
    assert sdk._proposal_store().get(proposal_id).metadata['option']['right'] == stored


def test_the_quote_recorded_is_the_options_own(world):
    sdk, rpc = world
    _propose(sdk)
    quoted = [args[0].conId for name, args, _kwargs in rpc.calls if name == 'get_snapshot']
    assert quoted == [AAPL_CALL.con_id]


def test_a_callers_metadata_cannot_name_another_pin_or_other_terms(world):
    sdk, _rpc = world
    proposal_id, *_ = _propose(sdk, metadata={'con_id': AMD.con_id, 'option': {'strike': 1.0}, 'note': 'kept'})
    stored = sdk._proposal_store().get(proposal_id).metadata
    assert stored['con_id'] == AAPL_CALL.con_id and stored['option']['strike'] == 250.0
    assert stored['note'] == 'kept'


# --------------------------------------------------------------------------- what is refused, with nothing stored

def _nothing_stored(sdk):
    return sdk._proposal_store().query(status=None, limit=10) == []


def test_terms_that_name_no_contract_are_refused(world):
    sdk, _rpc = world
    with pytest.raises(ValueError, match='IB knows no option AAPL 2027-01-15 300 C'):
        _propose(sdk, strike=300)
    assert _nothing_stored(sdk)


def test_terms_that_name_two_contracts_are_refused_naming_both_and_nothing_is_picked(tmp_path):
    rpc = OptionRpc(chain={TERMS: [AAPL_CALL, ADJUSTED]})
    sdk = make_sdk(str(tmp_path / 'p.duckdb'), rpc)
    with pytest.raises(ValueError) as refusal:
        _propose(sdk)
    words = str(refusal.value)
    assert 'is more than one contract at IB' in words and '--trading-class' in words
    assert f'conId {AAPL_CALL.con_id}' in words and f'conId {ADJUSTED.con_id}' in words
    assert 'multiplier 100' in words and 'multiplier 150' in words
    assert _nothing_stored(sdk)
    # ... and named by its trading class, the one that was meant is proposed
    proposal_id, *_ = _propose(sdk, trading_class='AAPL9')
    assert sdk._proposal_store().get(proposal_id).metadata['con_id'] == ADJUSTED.con_id


@pytest.mark.parametrize('quantity', [0, -1, 1.5, float('nan'), float('inf'), True, None, '2'])
def test_the_size_is_a_whole_number_of_contracts(world, quantity):
    sdk, rpc = world
    with pytest.raises(ValueError, match='whole number of contracts'):
        _propose(sdk, quantity=quantity)
    assert _nothing_stored(sdk) and rpc.option_queries == []


@pytest.mark.parametrize('spec', [
    ExecutionSpec(order_type='LIMIT', limit_price=0.35, exit_type='STOP_LOSS', stop_loss_price=0.1),
    ExecutionSpec(order_type='LIMIT', limit_price=0.35, exit_type='BRACKET', take_profit_price=0.9,
                  stop_loss_price=0.1),
    ExecutionSpec(order_type='LIMIT', limit_price=0.35, exit_type='TRAILING_STOP', trailing_stop_percent=20.0),
])
def test_an_option_proposal_carries_no_exit_legs(world, spec):
    sdk, rpc = world
    with pytest.raises(ValueError, match='carries no exit legs'):
        _propose(sdk, execution=spec)
    assert _nothing_stored(sdk) and rpc.option_queries == []


@pytest.mark.parametrize('changes, said', [
    ({'expiration': '15-01-2027'}, 'YYYY-MM-DD'), ({'expiration': '2027-02-30'}, 'YYYY-MM-DD'),
    ({'expiration': '+30d'}, 'YYYY-MM-DD'), ({'strike': 0}, 'strike'), ({'strike': float('nan')}, 'strike'),
    ({'strike': '250'}, 'strike'), ({'right': 'X'}, 'right'), ({'right': ''}, 'right'),
])
def test_terms_that_are_not_terms_are_refused_before_ib_is_asked(world, changes, said):
    sdk, rpc = world
    with pytest.raises(ValueError, match=said):
        _propose(sdk, **changes)
    assert _nothing_stored(sdk) and rpc.option_queries == []


def test_without_trader_service_nothing_is_proposed(tmp_path):
    sdk = make_sdk(str(tmp_path / 'p.duckdb'), OptionRpc())
    sdk._client = None
    with pytest.raises(ValueError, match='needs trader_service'):
        _propose(sdk)
    assert _nothing_stored(sdk)


# --------------------------------------------------------------------------- the review block asks IB

def test_the_review_block_names_the_contract_ib_confirms(world):
    sdk, rpc = world
    proposal_id, *_ = _propose(sdk)
    rpc.option_queries.clear()
    detail = sdk.proposal_detail(proposal_id)
    assert detail['con_id'] == AAPL_CALL.con_id
    assert detail['con_id_check'] == 'names AAPL 2027-01-15 250 C'
    assert detail['contract'] == 'AAPL 2027-01-15 250 C (call), 100 per contract, USD'
    assert detail['trusted']['con_id_check'] == detail['con_id_check']
    assert detail['trusted']['contract'] == detail['contract']
    assert len(rpc.option_queries) == 1, 'the block asks IB when it is built'


def test_a_pin_changed_afterwards_reads_differs_and_no_contract_is_shown(world):
    sdk, _rpc = world
    proposal_id, *_ = _propose(sdk)
    sdk._proposal_store().update_metadata(proposal_id, {'con_id': OTHER.con_id})
    detail = sdk.proposal_detail(proposal_id)
    assert detail['con_id'] == OTHER.con_id
    assert detail['con_id_check'] == (f'DIFFERS: AAPL 2027-01-15 250 C is conId {AAPL_CALL.con_id} at IB, '
                                      f'not the pinned {OTHER.con_id}')
    assert detail['contract'] is None and detail['trusted']['contract'] is None


def test_terms_changed_afterwards_read_differs(world):
    sdk, _rpc = world
    proposal_id, *_ = _propose(sdk)
    terms = dict(sdk._proposal_store().get(proposal_id).metadata['option'], strike=900.0)
    sdk._proposal_store().update_metadata(proposal_id, {'option': terms})
    detail = sdk.proposal_detail(proposal_id)
    assert detail['con_id_check'].startswith('DIFFERS: IB knows no option AAPL 2027-01-15 900 C')
    assert detail['contract'] is None


@pytest.mark.parametrize('damage, said', [
    ({'option': None}, 'not checked: the proposal states no expiration, strike and right'),
    ({'option': {'expiration': 'soon', 'strike': 250.0, 'right': 'C'}}, 'not checked: an option expiration'),
    ({'con_id': '700100'}, 'not an integer'),
])
def test_a_proposal_that_states_no_usable_terms_or_pin_is_not_called_checked(world, damage, said):
    sdk, _rpc = world
    proposal_id, *_ = _propose(sdk)
    sdk._proposal_store().update_metadata(proposal_id, damage)
    detail = sdk.proposal_detail(proposal_id)
    assert detail['con_id_check'].startswith(said) and detail['contract'] is None


def test_when_ib_cannot_be_asked_the_block_says_not_checked(world):
    sdk, rpc = world
    proposal_id, *_ = _propose(sdk)
    rpc.faults['resolve_contract'] = TimeoutError('RPC resolve_contract timed out')
    detail = sdk.proposal_detail(proposal_id)
    assert detail['con_id_check'].startswith('not checked: IB could not be asked which contract '
                                             'AAPL 2027-01-15 250 C is')
    assert detail['contract'] is None


def test_a_stock_proposal_has_no_contract_line(world):
    sdk, rpc = world
    proposal_id, *_ = sdk.propose('AMD', 'BUY', quantity=3, execution=ExecutionSpec(order_type='LIMIT',
                                                                                    limit_price=90.0))
    detail = sdk.proposal_detail(proposal_id)
    assert 'contract' not in detail and 'contract' not in detail['trusted']
    assert detail['con_id_check'] == 'names AMD'
    assert rpc.option_queries == []


# --------------------------------------------------------------------------- the listing, and approval

def test_the_listing_counts_contracts_and_says_which(world):
    sdk, _rpc = world
    _propose(sdk)
    sdk.propose('AMD', 'BUY', quantity=3, execution=ExecutionSpec(order_type='LIMIT', limit_price=90.0))
    rows = {row['symbol']: row for row in sdk.proposals().to_dict('records')}
    assert (rows['AAPL']['size'], rows['AAPL']['contract']) == ('2 ct', 'AAPL 2027-01-15 250 C')
    assert (rows['AMD']['size'], rows['AMD']['contract']) == ('3 sh', '')


def test_a_listing_of_stocks_has_the_columns_it_had(world):
    sdk, _rpc = world
    sdk.propose('AMD', 'BUY', quantity=3, execution=ExecutionSpec(order_type='LIMIT', limit_price=90.0))
    assert 'contract' not in sdk.proposals().columns


def test_approval_sends_the_pinned_contract_and_the_stated_contracts(world):
    sdk, rpc = world
    proposal_id, *_ = _propose(sdk)
    result = sdk.approve(proposal_id)
    assert result.is_success(), result.error
    (placed,) = rpc.placements
    assert placed['contract'].conId == AAPL_CALL.con_id
    assert (placed['action'], placed['quantity']) == ('BUY', 2.0)
    assert str(placed['contract'].multiplier) == '100'
    assert sdk._proposal_store().get(proposal_id).status == 'EXECUTED'


# --------------------------------------------------------------------------- the command

def _args(*words):
    return mmr_cli.build_parser().parse_args(['propose', *words])


OPTION = ('AAPL', 'BUY', '--expiration', '2027-01-15', '--strike', '250', '--right', 'C')


def test_the_command_reads_an_option_off_its_three_arguments():
    assert mmr_cli._proposed_option(_args(*OPTION, '--quantity', '2', '--limit', '0.35')) == ('2027-01-15', 250.0, 'C')
    assert mmr_cli._proposed_option(_args('AAPL', 'BUY', '-e', '2027-01-15', '-s', '250', '-r', 'p', '-q', '1',
                                          '--market')) == ('2027-01-15', 250.0, 'P')
    assert mmr_cli._proposed_option(_args('AMD', 'BUY', '--quantity', '3', '--market')) is None


@pytest.mark.parametrize('words, said', [
    (('AAPL', 'BUY', '--expiration', '2027-01-15', '--quantity', '1'), '--strike, --right are missing'),
    (('MET', 'BUY', '--expiration', '2027-01', '--quantity', '1'), 'a future is named by --sectype FUT and its --expiration'),
    (('AAPL', 'BUY', '--strike', '250', '--right', 'C', '--quantity', '1'), '--expiration is missing'),
    ((*OPTION,), 'states --quantity'),
    ((*OPTION, '--amount', '500'), 'not sized from an amount'),
    ((*OPTION, '--quantity', '1.5'), 'whole number of contracts'),
    ((*OPTION, '--quantity', '1', '--stop-loss', '0.1'), 'no bracket, stop or trailing stop'),
    ((*OPTION, '--quantity', '1', '--bracket', '0.9', '0.1'), 'no bracket, stop or trailing stop'),
    ((*OPTION, '--quantity', '1', '--trailing-stop-pct', '20'), 'no bracket, stop or trailing stop'),
    ((*OPTION, '--quantity', '1', '--exchange', 'CBOE'), 'takes no --exchange'),
    ((*OPTION, '--quantity', '1', '--sectype', 'CASH'), 'name an option (OPT), not CASH'),
    (('AAPL', 'BUY', '--expiration', '+30d', '--strike', '250', '--right', 'C', '--quantity', '1'), 'YYYY-MM-DD'),
    (('AAPL', 'BUY', '--quantity', '1', '--trading-class', 'AAPL'), '--trading-class names an option contract'),
])
def test_what_cannot_stand_is_said_before_anything_is_asked(words, said):
    answer = mmr_cli._proposed_option(_args(*words))
    assert isinstance(answer, str) and said in answer


def _dispatch(sdk, capsys, monkeypatch, *words):
    monkeypatch.setattr(mmr_cli, '_json_mode', mmr_cli._json_mode)
    monkeypatch.setattr(mmr_cli, '_exit_code', 0)
    capsys.readouterr()
    mmr_cli.dispatch(sdk, mmr_cli.build_parser().parse_args(list(words)))
    return capsys.readouterr().out


def test_the_command_proposes_the_contract_and_answers_with_what_ib_confirmed(world, capsys, monkeypatch):
    sdk, _rpc = world
    out = _dispatch(sdk, capsys, monkeypatch, '--json', 'propose', *OPTION, '--quantity', '2', '--limit', '0.35')
    document = json.loads(out)['data']
    assert (document['sec_type'], document['quantity'], document['quantity_unit']) == ('OPT', 2.0, 'contracts')
    assert document['con_id'] == AAPL_CALL.con_id
    assert document['con_id_check'] == 'names AAPL 2027-01-15 250 C'
    assert document['contract'] == 'AAPL 2027-01-15 250 C (call), 100 per contract, USD'
    stored = sdk._proposal_store().get(document['proposal_id'])
    assert stored.sec_type == 'OPT' and stored.metadata['con_id'] == AAPL_CALL.con_id


def test_the_command_refuses_in_one_document_and_stores_nothing(world, capsys, monkeypatch):
    sdk, rpc = world
    out = _dispatch(sdk, capsys, monkeypatch, '--json', 'propose', *OPTION, '--amount', '500')
    document = json.loads(out)
    assert document['success'] is False and 'not sized from an amount' in document['message']
    assert _nothing_stored(sdk) and rpc.option_queries == []


def test_in_text_the_command_says_the_contract_it_proposed(world, capsys, monkeypatch):
    sdk, _rpc = world
    out = ' '.join(_dispatch(sdk, capsys, monkeypatch, 'propose', *OPTION, '--quantity', '2', '--limit',
                             '0.35').split())
    assert 'BUY 2 contract(s) of AAPL 2027-01-15 250 C' in out
    assert f'Contract: AAPL 2027-01-15 250 C (call), 100 per contract, USD [conId {AAPL_CALL.con_id}]' in out


def test_a_stock_proposal_from_the_command_is_what_it_was(world, capsys, monkeypatch):
    sdk, rpc = world
    out = _dispatch(sdk, capsys, monkeypatch, '--json', 'propose', 'AMD', 'BUY', '--quantity', '3', '--limit', '90')
    document = json.loads(out)['data']
    assert 'contract' not in document and 'quantity_unit' not in document
    assert rpc.option_queries == []


# --------------------------------------------------------------------------- IB's definition carries the terms

def test_a_definition_carries_the_terms_ib_states_for_the_contract():
    from ib_async import Contract, ContractDetails
    from trader.data.data_access import SecurityDefinition
    stated = SecurityDefinition.from_contract_details(ContractDetails(contract=Contract(
        conId=944490427, symbol='F', secType='OPT', exchange='SMART', currency='USD', multiplier='100',
        lastTradeDateOrContractMonth='20261231', strike=12.5, right='C')))
    assert (stated.lastTradeDateOrContractMonth, stated.strike, stated.right) == ('20261231', 12.5, 'C')
    share = SecurityDefinition.from_contract_details(ContractDetails(contract=Contract(
        conId=9599491, symbol='F', secType='STK', exchange='SMART', primaryExchange='NYSE', currency='USD')))
    assert (share.lastTradeDateOrContractMonth, share.strike, share.right) == ('', 0.0, '')


def test_a_definition_stored_before_the_fields_existed_reads_as_stating_none():
    from trader.data.data_access import SecurityDefinition
    old = definition(AMD)
    state = {name: value for name, value in old.__dict__.items()
             if name not in ('lastTradeDateOrContractMonth', 'strike', 'right')}
    revived = object.__new__(SecurityDefinition)
    revived.__dict__.update(state)
    assert (revived.lastTradeDateOrContractMonth, revived.strike, revived.right) == ('', 0.0, '')


def test_the_contract_approval_sends_says_which_option_it_is(tmp_path):
    """The order's own contract carries IB's terms for the pinned conId, so that the working order is
    listed as `F 2026-12-31 12.5 C` and not as `F ? ? ?` (seen 2026-12-22)."""
    class WithTerms(OptionRpc):
        def _rpc_resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
            rows = super()._rpc_resolve_symbol(symbol, exchange, universe, sec_type)
            return [dataclasses.replace(row, lastTradeDateOrContractMonth='20270115', strike=250.0, right='C')
                    if row.conId == AAPL_CALL.con_id else row for row in rows]

    rpc = WithTerms()
    sdk = make_sdk(str(tmp_path / 'p.duckdb'), rpc)
    proposal_id, *_ = _propose(sdk)
    assert sdk.approve(proposal_id).is_success()
    sent = rpc.placements[0]['contract']
    assert (sent.conId, sent.lastTradeDateOrContractMonth, sent.strike, sent.right) == (
        AAPL_CALL.con_id, '20270115', 250.0, 'C')
    # ... and a stock's contract states none of them, as before
    stock = sdk._resolve_contract(AMD.con_id)
    assert (stock.lastTradeDateOrContractMonth, stock.strike, stock.right) == ('', 0.0, '')
