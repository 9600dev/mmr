"""The quote a proposal is judged against is the quote of the proposal's own instrument.

``MMR.propose`` takes a market snapshot three times: to judge a MARKET
entry's exit legs (a stop on the wrong side of the price fires on fill), to
record the quote the proposal was written against, and to estimate leverage.
Each time it calls ``self.snapshot(symbol, exchange, currency)`` - with no
security type and no conId - so for an option or a future it quotes the STOCK
that shares the symbol (BUG-99). A correct option bracket is refused, a stop
four times the premium is accepted, and the stock's price is stored as the
proposal's snapshot and multiplied by the option's multiplier.

Every existing propose test replaces ``snapshot``. Here the SDK is the real
one, the proposal store is a real one, and the quote source answers by conId.

Two same-symbol pairs, one in each direction:
  * AAPL the stock at 250.00 and an AAPL call at 5.00 (multiplier 100);
  * ES the stock (Eversource) at 62.00 and the ES future at 5001.25 (multiplier 50).
"""
from types import SimpleNamespace

import pytest

from non_stock_harness import definition, sdk_over
from trader.data.proposal_store import ProposalStore
from trader.trading.proposal import ExecutionSpec

AAPL = dict(conId=265598, symbol='AAPL', secType='STK', exchange='SMART', primaryExchange='NASDAQ', currency='USD')
AAPL_CALL = dict(conId=999, symbol='AAPL', secType='OPT', exchange='SMART', currency='USD', multiplier='100')
ES_STOCK = dict(conId=6604766, symbol='ES', secType='STK', exchange='SMART', primaryExchange='NYSE', currency='USD')
ES_FUTURE = dict(conId=495512563, symbol='ES', secType='FUT', exchange='CME', currency='USD', multiplier='50')
EURGBP = dict(conId=12087797, symbol='EUR', secType='CASH', exchange='IDEALPRO', currency='GBP')

PRICES = {265598: 250.00, 999: 5.00, 6604766: 62.00, 495512563: 5001.25, 12087797: 0.86}

# name -> (the proposal's own instrument, the stock that shares its symbol,
#          legs that are valid around ITS price, legs that fire at once at ITS price)
CASES = {
    'option on AAPL': (AAPL_CALL, AAPL,
                       dict(exit_type='BRACKET', take_profit_price=8.0, stop_loss_price=2.0),
                       dict(exit_type='STOP_LOSS', stop_loss_price=20.0)),          # four times the premium
    'ES future': (ES_FUTURE, ES_STOCK,
                  dict(exit_type='BRACKET', take_profit_price=5200.0, stop_loss_price=4900.0),
                  dict(exit_type='BRACKET', take_profit_price=4000.0, stop_loss_price=50.0)),   # target below the price
}


class _Desk:
    """trader_service: a catalogue of the five instruments, quotes by conId."""

    def __init__(self):
        self.catalogue = [definition(**fields) for fields in (AAPL, AAPL_CALL, ES_STOCK, ES_FUTURE, EURGBP)]
        self.quoted: list = []

    def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        if type(symbol) is int:
            return [row for row in self.catalogue if row.conId == symbol][:1]
        return [row for row in self.catalogue if row.symbol == symbol and (not sec_type or row.secType == sec_type)]

    def resolve_contract(self, contract):
        return []

    def get_snapshot(self, contract, delayed):
        self.quoted.append(contract.conId)
        price = PRICES[contract.conId]
        return SimpleNamespace(contract=contract, time=None, bid=price, bidSize=1, ask=price, askSize=1,
                               last=price, lastSize=1, open=price, high=price, low=price, close=price,
                               volume=1, halted=0.0)

    def get_positions(self):
        return []

    def get_trades(self):
        return {}

    def get_account_values(self):
        return {'NetLiquidation': {'value': '100000'}, 'GrossPositionValue': {'value': '20000'},
                'BuyingPower': {'value': '100000'}}

    def get_fx_rates(self):
        return {'USD': 1.0, 'GBP': 1.25}


@pytest.fixture
def desk_and_sdk(tmp_path):
    desk = _Desk()
    sdk = sdk_over(desk)
    sdk._prop_store = ProposalStore(str(tmp_path / 'proposals.duckdb'))
    return desk, sdk


def _market(**legs):
    return ExecutionSpec(order_type='MARKET', **legs)


def _propose(sdk, instrument, quantity=1, **legs):
    return sdk.propose(instrument['symbol'], 'BUY', quantity=quantity, execution=_market(**legs),
                       sec_type=instrument['secType'], metadata={'con_id': instrument['conId']})


# --------------------------------------------------------------------------
# The control: a stock is judged against its own quote
# --------------------------------------------------------------------------

def test_a_stock_proposal_is_judged_and_recorded_against_the_stock_s_own_quote(desk_and_sdk):
    desk, sdk = desk_and_sdk
    proposal_id, _leverage, snapshot = sdk.propose(
        'AAPL', 'BUY', quantity=10, execution=_market(exit_type='BRACKET', take_profit_price=300.0,
                                                     stop_loss_price=200.0))
    assert set(desk.quoted) == {265598}
    assert snapshot['last'] == 250.0
    stored = sdk._prop_store.get(proposal_id)
    assert stored.metadata['con_id'] == 265598 and stored.metadata['snapshot']['last'] == 250.0

    with pytest.raises(ValueError, match='stop_loss_price 260'):
        sdk.propose('AAPL', 'BUY', quantity=10, execution=_market(exit_type='STOP_LOSS', stop_loss_price=260.0))


def test_a_stock_proposal_s_leverage_estimate_values_it_at_its_own_price(desk_and_sdk):
    _, sdk = desk_and_sdk
    _, leverage, _ = sdk.propose('AAPL', 'BUY', quantity=8, execution=_market())
    assert leverage['estimated_leverage'] == 0.22            # (20,000 + 8 x 250) / 100,000


# --------------------------------------------------------------------------
# The identity a non-stock proposal pins (true today)
# --------------------------------------------------------------------------

@pytest.mark.parametrize('symbol, hints, con_id', [
    ('AAPL', dict(sec_type='OPT'), 999),
    ('ES', dict(sec_type='FUT'), 495512563),
    ('EUR', dict(sec_type='CASH', currency='GBP'), 12087797),
])
def test_a_proposal_by_symbol_and_type_pins_that_instrument_and_stores_what_was_asked(desk_and_sdk, symbol, hints, con_id):
    _, sdk = desk_and_sdk
    proposal_id, _, _ = sdk.propose(symbol, 'SELL', quantity=3, execution=_market(), **hints)
    stored = sdk._prop_store.get(proposal_id)
    assert stored.metadata['con_id'] == con_id
    assert (stored.symbol, stored.action, stored.quantity, stored.sec_type) == (symbol, 'SELL', 3, hints['sec_type'])
    assert stored.currency == hints.get('currency', '')


# --------------------------------------------------------------------------
# BUG-99
# --------------------------------------------------------------------------

_BUG_99 = pytest.mark.xfail(strict=True, reason='BUG-99: propose judges a non-stock entry against the quote of '
                                                'the stock with the same symbol (snapshot() resolves with the '
                                                'default security type)')


@_BUG_99
@pytest.mark.parametrize('case', sorted(CASES))
def test_only_the_proposal_s_own_instrument_is_quoted(desk_and_sdk, case):
    desk, sdk = desk_and_sdk
    instrument, same_symbol_stock, _valid, _wrong = CASES[case]
    _propose(sdk, instrument)
    assert same_symbol_stock['conId'] not in desk.quoted
    assert set(desk.quoted) <= {instrument['conId']}


@_BUG_99
@pytest.mark.parametrize('case', sorted(CASES))
def test_exit_legs_that_are_valid_around_the_instrument_s_own_price_are_accepted(desk_and_sdk, case):
    _, sdk = desk_and_sdk
    instrument, _stock, valid, _wrong = CASES[case]
    proposal_id, _, _ = _propose(sdk, instrument, **valid)
    assert sdk._prop_store.get(proposal_id).metadata['con_id'] == instrument['conId']


@_BUG_99
@pytest.mark.parametrize('case', sorted(CASES))
def test_exit_legs_that_fire_at_once_at_the_instrument_s_own_price_are_refused(desk_and_sdk, case):
    _, sdk = desk_and_sdk
    instrument, _stock, _valid, wrong = CASES[case]
    with pytest.raises(ValueError, match='Invalid execution spec'):
        _propose(sdk, instrument, **wrong)


@_BUG_99
@pytest.mark.parametrize('case', sorted(CASES))
def test_the_quote_stored_with_the_proposal_is_its_own_instrument_s(desk_and_sdk, case):
    _, sdk = desk_and_sdk
    instrument, _stock, _valid, _wrong = CASES[case]
    proposal_id, _, snapshot = _propose(sdk, instrument)
    own = PRICES[instrument['conId']]
    assert snapshot is None or snapshot['last'] == own
    recorded = sdk._prop_store.get(proposal_id).metadata.get('snapshot')
    assert recorded is None or recorded['last'] == own


@_BUG_99
@pytest.mark.parametrize('case, quantity, expected', [
    ('option on AAPL', 4, 0.22),         # (20,000 + 4 x 5.00 x 100) / 100,000
    ('ES future', 2, 5.2),               # (20,000 + 2 x 5001.25 x 50) / 100,000
])
def test_the_leverage_estimate_values_the_proposal_at_its_own_price_and_multiplier(
        desk_and_sdk, case, quantity, expected):
    _, sdk = desk_and_sdk
    instrument, _stock, _valid, _wrong = CASES[case]
    _, leverage, _ = _propose(sdk, instrument, quantity=quantity)
    assert leverage is None or leverage['estimated_leverage'] == expected
