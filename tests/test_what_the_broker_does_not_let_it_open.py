"""An opening that IB refuses because the account may not trade that kind of thing: why is kept, and the next one is told.

A desk was started on 2026-12-24 to trade LTC and was refused at the approval: "Not allowed to open a position: Regulatory
Restrictions". Another one watched BTC for four hours the day after and was refused in the same words: nothing had kept them.
"""

import datetime as dt
from types import SimpleNamespace

import pytest

import test_sdk as fakes
from trader import mmr_cli as cli
from trader.common.reactivex import SuccessFail
from trader.data.proposal_store import ProposalStore
from trader.trading.not_permitted import in_words, refused_for_want_of_permission, words_of_ib
from trader.trading.proposal import ExecutionSpec, TradeProposal

WORDS = 'Not allowed to open a position: Regulatory Restrictions'
REFUSED = ('margin impact could not be computed (whatIfOrder failed: whatIfOrder was refused by the broker: 201 Order rejected - reason:' + WORDS
           + ') — refusing to open new exposure without the leverage check (fail-closed; exits are exempt)')
NOW = dt.datetime(2026, 12, 25, 15, 8)
CANADA = 'API/CTCI orders for Canadian products are not allowed'


def _proposal(status='FAILED', reason=REFUSED, sec_type='CRYPTO', currency='USD', symbol='BTC', at=NOW):
    return SimpleNamespace(status=status, rejection_reason=reason, sec_type=sec_type, currency=currency, symbol=symbol, created_at=at, updated_at=at)


@pytest.mark.parametrize('proposals, refused', [
    ([_proposal()], ['BTC']), ([_proposal(symbol='LTC'), _proposal()], ['LTC']),                                    # the newest of a kind
    ([_proposal(status='EXECUTED', reason=''), _proposal()], []),                                                   # it may by now
    ([_proposal(), _proposal(status='EXECUTED', reason='')], ['BTC']),
    ([_proposal(status='REJECTED', reason='test'), _proposal(status='FAILED', reason='Could not determine price'), _proposal()], ['BTC']),     # these say nothing of it
    ([_proposal(reason=REFUSED.replace(WORDS, 'The price does not conform to the minimum price variation'))], []),
    ([_proposal(reason=REFUSED.replace(WORDS, 'No trading permission.'), sec_type='FUT', symbol='MES'), _proposal()], ['MES', 'BTC']),
    ([_proposal(reason=REFUSED.replace(WORDS, CANADA), sec_type='STK', currency='CAD', symbol='ENB')], ['ENB']),
    ([_proposal(reason=REFUSED.replace(WORDS, 'Fractional-sized orders are not allowed'), sec_type='STK')], []),
    ([_proposal(currency='AUD'), _proposal()], ['BTC', 'BTC']), ([], [])])
def test_what_is_refused_for_want_of_permission(proposals, refused):
    assert [each.symbol for each in refused_for_want_of_permission(proposals)] == refused


def test_the_words():
    assert words_of_ib(REFUSED) == ('201', WORDS) and words_of_ib('risk gate') is None and words_of_ib(None) is None
    assert in_words(refused_for_want_of_permission([_proposal()])[0]) == f'IB refused an opening in BTC (CRYPTO USD) on 2026-12-25: {WORDS}'
    assert cli._the_reason(REFUSED) == f'IB would not take this order, and it was not sent: {WORDS} (IB error 201)'


@pytest.fixture
def mmr(tmp_duckdb_path):
    client = fakes._make_mock_rpc()
    rpc = client.rpc.return_value
    bitcoin = fakes.FakeSecurityDefinition('BTC', 479624278, exchange='PAXOS', primaryExchange='PAXOS', currency='USD')
    bitcoin.secType = 'CRYPTO'
    rpc.resolve_symbol.return_value = [bitcoin]
    rpc.get_positions.return_value = []
    mmr = fakes._make_mmr_with_mock(client)
    mmr._container.config.return_value = {'duckdb_path': tmp_duckdb_path}
    mmr.path = tmp_duckdb_path
    return mmr, rpc


def _filed(mmr, **more):
    return ProposalStore(mmr.path).add(TradeProposal(symbol='BTC', action='BUY', quantity=0.029, sec_type='CRYPTO', exchange='PAXOS', currency='USD',
                                                     execution=ExecutionSpec(order_type='LIMIT', limit_price=50105.0, tif='IOC'), **more))


def test_a_refused_proposal_keeps_why_and_the_next_one_is_told(mmr, monkeypatch):
    mmr, rpc = mmr
    rpc.place_expressive_order.return_value = SuccessFail.fail(error=REFUSED + '\nstartup_time: today\ninner_exception:\nnone')
    first = _filed(mmr)
    assert not mmr.approve(first).is_success()
    kept = ProposalStore(mmr.path).get(first)
    assert kept.status == 'FAILED' and kept.rejection_reason == REFUSED                       # and not the state of the server behind it
    note = cli._not_permitted_note(mmr, SimpleNamespace(sectype='CRYPTO'))
    assert WORDS in note and 'will be refused as well' in note
    for other in ({'sectype': 'STK'}, {'sectype': None}, {'sectype': 'FUT'}, {'sectype': 'STK', 'strike': 250.0}):
        assert cli._not_permitted_note(mmr, SimpleNamespace(**other)) is None
    monkeypatch.setattr(mmr, '_portfolio_state_with_currencies', lambda reporting=False: (_state(), 'CAD', ['CAD']))
    assert mmr.session_status()['not_permitted'] == [f'IB refused an opening in BTC (CRYPTO USD) on {dt.datetime.now():%Y-%m-%d}: {WORDS}']


def test_of_shares_only_what_is_said_of_all_in_that_currency_is_told():
    """A share in Toronto, 2026-12-30: no order for one goes out by the API on this account. New York's are traded, and one that is refused there is no
    word of another."""
    kept = [_proposal(reason=REFUSED.replace(WORDS, CANADA), sec_type='STK', currency='CAD', symbol='ENB'), _proposal(sec_type='STK', symbol='XYZ')]
    asked = SimpleNamespace(refused_for_want_of_permission=lambda: refused_for_want_of_permission(kept))
    note = cli._not_permitted_note(asked, SimpleNamespace(sectype='STK', currency='cad'))
    assert note == f'IB refused an opening in ENB (STK CAD) on 2026-12-25: {CANADA}. This one will be refused as well unless the account may trade it by now'
    for other in ({'currency': 'USD'}, {'currency': None}, {}, {'currency': 'CAD', 'strike': 70.0}):
        assert cli._not_permitted_note(asked, SimpleNamespace(sectype='STK', **other)) is None


def _state():
    from trader.trading.position_sizing import PortfolioState
    return PortfolioState()


def test_the_session_of_an_account_that_was_refused_nothing_is_what_it_was(mmr, monkeypatch):
    mmr, _rpc = mmr
    monkeypatch.setattr(mmr, '_portfolio_state_with_currencies', lambda reporting=False: (_state(), 'CAD', ['CAD']))
    assert 'not_permitted' not in mmr.session_status()
    monkeypatch.setattr(mmr, '_proposal_store', lambda: 1 / 0)                                # a report that cannot be made is no error of the command
    assert 'not_permitted' not in mmr.session_status()


def test_a_called_llm_reads_it_with_the_account():
    from trader.triggers import account
    answers = {'session': {'not_permitted': ['IB refused an opening in BTC']}, 'status': {}, 'account': {}, 'portfolio': [], 'orders': [], 'risk': []}
    assert account.facts(lambda command: {'data': answers[command[0]]})['the_broker_does_not_let_it_open'] == ['IB refused an opening in BTC']


@pytest.mark.parametrize('sec_type, asked_by_its_conid', [('CRYPTO', True), ('CASH', True), ('STK', False)])
def test_the_quote_of_what_is_typed_is_of_what_it_is_about(mmr, monkeypatch, capsys, sec_type, asked_by_its_conid):
    """BTC was looked for as a share, and there was no quote."""
    mmr, rpc = mmr
    rpc.get_account_values.return_value = {}
    rpc.resolve_symbol.return_value[0].secType = sec_type
    asked = []
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(mmr, 'snapshot', lambda symbol, **more: asked.append((symbol, more.get('sec_type', 'STK'))) or {'last': 1.0})
    cli._handle_propose(mmr, cli.build_parser().parse_args(['propose', 'BTC', 'BUY', '--quantity', '1', '--limit', '5', '--sectype', sec_type, '--exchange', 'PAXOS', '--currency', 'USD']))
    assert asked == [(479624278, sec_type) if asked_by_its_conid else ('BTC', 'STK')] and 'made without a quote' not in capsys.readouterr().out


def test_what_a_strategy_proposes_asks_as_it_did(mmr, monkeypatch):
    """It can be a close that the position read does not show: it waits for no quote that it did not wait for (BUG-99, the owner's)."""
    mmr, rpc = mmr
    rpc.get_account_values.return_value = {}
    asked = []
    monkeypatch.setattr(mmr, 'snapshot', lambda symbol, **more: asked.append((symbol, more.get('sec_type', 'STK'))) or None)
    mmr.propose('BTC', 'SELL', quantity=1, execution=ExecutionSpec(), sec_type='CRYPTO', exchange='PAXOS', currency='USD', metadata={'con_id': 479624278, 'strategy': 'x'})
    assert asked == [('BTC', 'STK')]
