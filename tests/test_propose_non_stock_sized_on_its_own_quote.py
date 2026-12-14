"""An auto-sized option, future or pair proposal is sized on its own quote (decision 41, unit D109).

``MMR.propose`` with neither a quantity nor an amount lets the position sizer
choose the amount. What the sizer is fed was assembled for a stock whatever
was proposed: the quote was asked for with ``self.snapshot(symbol, ...)`` -
the default security type, so the STOCK that carries the symbol - and sixty
days of bars were read under that stock's conId. An AAPL call was sized on
the spread of AAPL the share and shrunk (or grown) by that share's ATR and
capped by its volume (BUG-99, the sizing half). The owner's answer: "Its own
quote (recommended); the sizing result says no volatility data was used".

The rules, for a proposal with no size whose security type is not STK:

  1. the quote that sizes it is the proposed instrument's - asked for by the
     conId the proposal pins (the caller's, or the one propose resolved),
     under the proposal's own security type. No pin: no quote;
  2. no bars are read at all - not the symbol's, not the namesake stock's,
     not the instrument's own - and ``sizing_result['volatility_used']`` says
     so (it is written for every auto-sized proposal: true when an ATR
     reached the sizer);
  3. a stock proposal, pinned or not, makes exactly the requests it made;
  4. the proposal is PENDING, its amount is in the account's base currency,
     and approval spends it on the instrument itself.

Real ``MMR.propose`` / ``MMR.snapshot`` / ``MMR.approve``, the real
``PositionSizer``, a real history ``DuckDBDataStore`` on a temporary file and
a real ``ProposalStore``; the RPC seam is ``tests/approve_pipeline_fakes.py``'s
recording fake. Each instrument that is not a stock has a NAMESAKE stock in
the catalogue, with a quote and a history of its own, and bars are also
stored under the bare symbol: whichever of them a wrong reader takes, the
amount says so.

What judges the exit legs of such a proposal is not this unit's and is not
stated here (BUG-99's other half: ``tests/test_exits_propose_cannot_see.py``
holds what reaches the broker, ``tests/test_propose_quote_identity.py`` the
strict xfails). What reaches the broker for an exit is
``tests/test_auto_sized_non_stock_exits_at_the_broker.py``.
"""
from __future__ import annotations

import datetime as dt

import pandas as pd
import pytest

from approve_pipeline_fakes import AMD, FX, Instrument, Quote, RecordingRpc, make_sdk, sent
from trader import sdk as sdk_module
from trader.data.duckdb_store import DuckDBDataStore
from trader.trading.position_sizing import PositionSizingConfig

BASE = 10_000.0          # base_position_usd: a confidence-1.0 proposal before any adjustment

# Three instruments that are not stocks, each beside the stock that carries
# its symbol.
AAPL = Instrument('AAPL', 265598)
AAPL_CALL = Instrument('AAPL', 700100, sec_type='OPT', primary='', multiplier='100')
ES_STOCK = Instrument('ES', 6604766, exchange='NYSE', primary='NYSE')
ES_FUTURE = Instrument('ES', 495512563, sec_type='FUT', exchange='CME', primary='CME', multiplier='50',
                       valid_exchanges='CME')
EUR_STOCK = Instrument('EUR', 55501)
EURGBP = Instrument('EUR', 12087797, sec_type='CASH', exchange='IDEALPRO', primary='', currency='GBP',
                    valid_exchanges='IDEALPRO')
CATALOGUE = (AMD, AAPL, AAPL_CALL, ES_STOCK, ES_FUTURE, EUR_STOCK, EURGBP)
RATES = dict(FX, GBP=1.17)

# name -> (the proposed instrument, the stock that carries its symbol, its price)
NOT_STOCKS = {
    'an option': (AAPL_CALL, AAPL, 5.0),
    'a future': (ES_FUTURE, ES_STOCK, 5000.0),
    'a pair': (EURGBP, EUR_STOCK, 0.86),
}
PINS = ('pinned by the caller', 'pinned by the caller as conId', 'pinned by propose')


def _tight(price: float) -> Quote:
    """A spread of 0.4%: under the 0.5% threshold, no penalty."""
    return Quote(last=price, ask=price * 1.002, bid=price * 0.998)


def _wide(price: float) -> Quote:
    """A spread of 4%: the full 50% penalty."""
    return Quote(last=price, ask=price * 1.02, bid=price * 0.98)


def _daily_bars(path: str, key: str, *, daily_range: float, volume: float = 50_000_000.0, price: float = 100.0,
                days: int = 40) -> None:
    """``days`` daily bars ending yesterday whose ATR is ``price * daily_range``."""
    end = dt.datetime.now(dt.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) - dt.timedelta(days=1)
    half = price * daily_range / 2.0
    DuckDBDataStore(path).write(key, pd.DataFrame({
        'date': pd.date_range(end=end, periods=days, freq='D', tz='UTC'),
        'open': price, 'high': price + half, 'low': price - half, 'close': price,
        'volume': float(volume), 'average': price, 'bar_count': 100, 'bar_size': '1 day'}))


class _Desk:
    pass


@pytest.fixture
def desk(tmp_path, monkeypatch):
    """A proposer in front of an account, a quote per instrument and a history database."""
    config = PositionSizingConfig(
        base_position_usd=BASE, min_position_usd=1.0, max_position_usd=1_000_000.0,
        max_position_pct=0.5, max_total_exposure_pct=0.9, max_positions=20, min_confidence_scale=0.3,
        volatility_adjustment=True, reference_atr_pct=0.02, vol_scale_min=0.25, vol_scale_max=2.0,
        max_adv_pct=0.02, spread_penalty_threshold=0.005, spread_penalty_factor=0.5,
        daily_loss_limit_usd=2_000.0)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))
    monkeypatch.setattr(sdk_module, '_gate_daily_loss_limit', lambda: 2_000.0)
    history = str(tmp_path / 'history.duckdb')
    rpc = RecordingRpc(CATALOGUE, fx=dict(RATES))
    rpc.account_values = {'NetLiquidation': {'value': '2500000', 'currency': 'EUR'},
                          'GrossPositionValue': {'value': '400000', 'currency': 'EUR'},
                          'AvailableFunds': {'value': '1800000', 'currency': 'EUR'}}
    # Every instrument trades on a tight spread unless a test says otherwise.
    rpc.quotes = {AMD.con_id: _tight(100.0), AAPL.con_id: _tight(250.0), ES_STOCK.con_id: _tight(62.0),
                  EUR_STOCK.con_id: _tight(31.0),
                  **{instrument.con_id: _tight(price) for instrument, _stock, price in NOT_STOCKS.values()}}

    read_keys: list = []
    real_read = DuckDBDataStore.read

    def recording_read(self, symbol, *args, **kwargs):
        read_keys.append(symbol)
        return real_read(self, symbol, *args, **kwargs)

    monkeypatch.setattr(DuckDBDataStore, 'read', recording_read)

    desk = _Desk()
    desk.sdk = make_sdk(str(tmp_path / 'proposals.duckdb'), rpc, history_duckdb_path=history)
    desk.rpc, desk.history, desk.config, desk.history_reads = rpc, history, config, read_keys

    def propose(instrument: Instrument, pin: str = 'pinned by the caller', side: str = 'BUY', **kwargs):
        """Named by its symbol and its type alone (the venue is not stated: the
        symbol's stock is then one resolution away, which is the defect's
        widest form), pinned the way ``pin`` says."""
        metadata = {'pinned by the caller': {'con_id': instrument.con_id},
                    'pinned by the caller as conId': {'conId': instrument.con_id},
                    'pinned by propose': None}[pin]
        proposal_id, _, _ = desk.sdk.propose(instrument.symbol, side, confidence=1.0,
                                             sec_type=instrument.sec_type, metadata=metadata, **kwargs)
        return desk.sdk._proposal_store().get(proposal_id)

    desk.propose = propose
    return desk


def _quoted(rpc: RecordingRpc) -> list:
    """(conId, security type) of every quote the SDK asked trader_service for."""
    return [(int(args[0].conId), args[0].secType) for name, args, _kwargs in rpc.calls if name == 'get_snapshot']


def _requests(rpc: RecordingRpc) -> list:
    """Every RPC the SDK made, in order, with what names the instrument in it."""
    seen = []
    for name, args, _kwargs in rpc.calls:
        if name == 'resolve_symbol':
            seen.append((name, *args))
        elif name == 'resolve_contract':
            seen.append((name, int(args[0].conId or 0) or args[0].symbol, args[0].secType))
        elif name == 'get_snapshot':
            seen.append((name, int(args[0].conId), args[0].secType))
        else:
            seen.append((name,))
    return seen


def _cases() -> list:
    return [pytest.param(name, pin, id=f'{name}, {pin}') for name in NOT_STOCKS for pin in PINS]


# --------------------------------------------------------------------------
# 1. The quote is the proposed instrument's own
# --------------------------------------------------------------------------

@pytest.mark.parametrize('name, pin', _cases())
def test_the_only_quote_asked_for_is_the_proposed_instrument_s_under_its_own_type(desk, name, pin):
    """One request, for the conId the proposal pins, under its security type.
    (Before: one request too - for the stock that carries the symbol.)"""
    instrument, namesake, _price = NOT_STOCKS[name]

    proposal = desk.propose(instrument, pin)

    assert proposal.metadata['con_id' if pin != 'pinned by the caller as conId' else 'conId'] == instrument.con_id
    assert _quoted(desk.rpc) == [(instrument.con_id, instrument.sec_type)]
    assert namesake.con_id not in [con_id for con_id, _type in _quoted(desk.rpc)]
    asked_as_a_stock = [request for request in _requests(desk.rpc)
                       if request[0] == 'resolve_symbol' and request[-1] == 'STK']
    assert asked_as_a_stock == [], 'the symbol was looked up as a stock'


@pytest.mark.parametrize('name, pin', _cases())
def test_its_own_spread_sizes_it_and_the_namesake_stock_s_does_not(desk, name, pin):
    """The instrument trades on a 4% spread and its namesake stock on a tight
    one: the amount is halved. The other way round - the stock wide, the
    instrument tight - it is not."""
    instrument, namesake, price = NOT_STOCKS[name]

    desk.rpc.quotes[instrument.con_id] = _wide(price)
    wide = desk.propose(instrument, pin)
    assert wide.amount == pytest.approx(0.5 * BASE)
    assert 'spread penalty 50%' in wide.metadata['sizing_result']['reasoning']

    desk.rpc.quotes[instrument.con_id] = _tight(price)
    desk.rpc.quotes[namesake.con_id] = _wide(desk.rpc.quotes[namesake.con_id].last)
    tight = desk.propose(instrument, pin)
    assert tight.amount == pytest.approx(BASE)
    assert 'spread penalty' not in tight.metadata['sizing_result']['reasoning']


@pytest.mark.parametrize('name', sorted(NOT_STOCKS))
def test_the_sizing_quote_is_the_one_stored_with_the_proposal(desk, name):
    """As for a stock: the quote that sized the proposal is its record, and no
    second request is made for one."""
    instrument, _namesake, price = NOT_STOCKS[name]

    proposal = desk.propose(instrument)

    assert proposal.metadata['snapshot']['last'] == price
    assert len(_quoted(desk.rpc)) == 1


@pytest.mark.parametrize('name', sorted(NOT_STOCKS))
def test_with_no_pin_there_is_no_sizing_quote(desk, monkeypatch, name):
    """The resolution that would pin the conId meets transport trouble (the
    proposal is stored ``unresolved_at_propose``, as before). With no conId
    there is no instrument to quote: the sizer runs without liquidity - it is
    NOT handed the namesake stock's wide spread, which used to halve the
    amount."""
    instrument, namesake, _price = NOT_STOCKS[name]
    desk.rpc.quotes[namesake.con_id] = _wide(desk.rpc.quotes[namesake.con_id].last)
    real_resolve = desk.sdk._resolve_contract
    failures = [TimeoutError('resolve_symbol: no reply within the RPC timeout')]

    def flaky(symbol, *args, **kwargs):
        if failures:
            raise failures.pop()
        return real_resolve(symbol, *args, **kwargs)

    monkeypatch.setattr(desk.sdk, '_resolve_contract', flaky)

    proposal = desk.propose(instrument, 'pinned by propose')

    assert proposal.metadata.get('unresolved_at_propose') is True and 'con_id' not in proposal.metadata
    assert proposal.status == 'PENDING' and proposal.metadata['auto_sized'] is True
    assert proposal.amount == pytest.approx(BASE)
    assert 'spread penalty' not in proposal.metadata['sizing_result']['reasoning']
    assert instrument.con_id not in [con_id for con_id, _type in _quoted(desk.rpc)]


@pytest.mark.parametrize('name, pin', _cases())
def test_a_quote_that_cannot_be_had_still_leaves_a_sized_proposal(desk, name, pin):
    """Market data is dark: the proposal is stored and sized without
    liquidity, as every proposal whose quote cannot be had is. True before
    the change as well; a version that drops the proposal fails here."""
    instrument, _namesake, _price = NOT_STOCKS[name]
    desk.rpc.faults['get_snapshot'] = RuntimeError('IB error 10197: no market data during competing live session')

    proposal = desk.propose(instrument, pin)

    assert proposal.status == 'PENDING' and proposal.quantity is None
    assert proposal.metadata['auto_sized'] is True and proposal.amount == pytest.approx(BASE)
    assert 'snapshot' not in proposal.metadata


# --------------------------------------------------------------------------
# 2. No bars are read, and the sizing result says so
# --------------------------------------------------------------------------

@pytest.mark.parametrize('name, pin', _cases())
def test_no_bars_are_read_for_it_and_the_sizing_result_says_no_volatility_data(desk, name, pin):
    """Bars exist under every key a reader could take: the namesake stock's
    conId (5% a day: 0.4x), the bare symbol (0.5%: the 2.0x cap) and the
    instrument's own conId (1%: 2.0x as well - a LARGER amount than "no
    volatility data"). None is read: the amount is the base."""
    instrument, namesake, _price = NOT_STOCKS[name]
    _daily_bars(desk.history, str(namesake.con_id), daily_range=0.05)
    _daily_bars(desk.history, instrument.symbol, daily_range=0.005)
    _daily_bars(desk.history, str(instrument.con_id), daily_range=0.01, volume=0.0)
    desk.history_reads.clear()

    proposal = desk.propose(instrument, pin)

    assert desk.history_reads == [], 'bars were read for an instrument that is not a stock'
    assert proposal.amount == pytest.approx(BASE)
    result = proposal.metadata['sizing_result']
    assert result['volatility_used'] is False
    assert 'no volatility data' in result['reasoning'] and 'vol ATR' not in result['reasoning']
    assert result['capped_by'] != 'adv_liquidity'


def test_volatility_used_is_true_for_a_stock_with_bars_and_false_for_one_without(desk):
    """The key is written for every auto-sized proposal."""
    _daily_bars(desk.history, str(AMD.con_id), daily_range=0.05)

    with_bars = desk.propose(AMD, 'pinned by propose')
    without = desk.propose(AAPL, 'pinned by propose')

    assert with_bars.metadata['sizing_result']['volatility_used'] is True
    assert with_bars.amount == pytest.approx(0.4 * BASE)
    assert without.metadata['sizing_result']['volatility_used'] is False
    assert without.amount == pytest.approx(BASE)


@pytest.mark.parametrize('instrument', [AMD, AAPL_CALL], ids=['a stock', 'an option'])
def test_a_sizer_refusal_says_whether_volatility_was_used_too(desk, instrument):
    """At the position limit the proposal is stored unsized with the reason;
    the same key is beside it."""
    _daily_bars(desk.history, str(AMD.con_id), daily_range=0.05)
    desk.config.max_positions = 0

    proposal = desk.propose(instrument, 'pinned by propose')

    assert proposal.amount is None and proposal.metadata['sizing_blocked'] is True
    assert proposal.metadata['sizing_result']['capped_by'] == 'max_positions'
    assert proposal.metadata['sizing_result']['volatility_used'] is (instrument is AMD)


# --------------------------------------------------------------------------
# 3. A stock proposal makes exactly the requests it made
# --------------------------------------------------------------------------

# Recorded on the tree before the change (e587cf33), request by request.
_A_STOCK_BY_SYMBOL = [
    ('resolve_symbol', 'AMD', '', '', 'STK'),            # propose pins the conId
    ('get_account_values',), ('get_portfolio_summary',),  # the sizer's account
    ('resolve_symbol', 'AMD', '', '', 'STK'),            # the sizing quote: by SYMBOL, as a stock
    ('get_snapshot', 4391, 'STK'),
    ('get_trades',), ('get_trades',),                    # our own resting orders, twice (snapshot and sizing)
    ('get_account_values',),                             # the leverage estimate
]
_A_STOCK_PINNED = _A_STOCK_BY_SYMBOL[1:]                 # the same, less propose's own resolution


@pytest.mark.parametrize('pin, requests', [
    ('pinned by propose', _A_STOCK_BY_SYMBOL),
    ('pinned by the caller', _A_STOCK_PINNED),
    ('pinned by the caller as conId', _A_STOCK_PINNED),
])
def test_a_stock_proposal_makes_exactly_the_requests_it_made(desk, pin, requests):
    """Pinned or not, a stock is quoted by its symbol and its bars are read
    under the conId that quote came back with - the statements every
    AutoExecutor proposal that is sized here runs. A stock quoted by its pin
    changes the second ``resolve_symbol`` request."""
    _daily_bars(desk.history, str(AMD.con_id), daily_range=0.05)
    desk.history_reads.clear()

    proposal = desk.propose(AMD, pin)

    assert _requests(desk.rpc) == requests
    assert desk.history_reads == [str(AMD.con_id)]
    assert proposal.amount == pytest.approx(0.4 * BASE)
    assert proposal.metadata['snapshot']['last'] == 100.0


@pytest.mark.parametrize('spelling', ['stk', ' STK ', ''])
def test_a_type_that_does_not_say_it_is_something_else_keeps_the_stock_s_statements(desk, spelling):
    """Only a type that names another kind of instrument takes the new path."""
    _daily_bars(desk.history, str(AMD.con_id), daily_range=0.05)
    desk.history_reads.clear()

    proposal_id, _, _ = desk.sdk.propose('AMD', 'BUY', confidence=1.0, sec_type=spelling,
                                         metadata={'con_id': AMD.con_id})

    assert desk.history_reads == [str(AMD.con_id)]
    assert desk.sdk._proposal_store().get(proposal_id).amount == pytest.approx(0.4 * BASE)
    assert ('resolve_symbol', 'AMD', '', '', 'STK') in _requests(desk.rpc)


# --------------------------------------------------------------------------
# 4. Still a proposal: PENDING, in the account's currency, spent on the instrument
# --------------------------------------------------------------------------

@pytest.mark.parametrize('name, contracts', [
    ('an option', 21),         # 10,000 EUR / (5.00 USD x 100 x 0.92)   = 21.7
    ('a future', 0),           # 10,000 EUR / (5,000 USD x 50 x 0.92)   = 0.04: no whole contract
    ('a pair', 9938),          # 10,000 EUR / (0.86 GBP x 1.17)         = 9,938.4
])
def test_the_amount_is_a_budget_in_the_account_s_currency_that_approval_spends_on_the_instrument(
        desk, name, contracts):
    instrument, _namesake, price = NOT_STOCKS[name]

    proposal = desk.propose(instrument)
    assert proposal.status == 'PENDING' and proposal.quantity is None
    assert proposal.amount == pytest.approx(BASE)

    reply = desk.sdk.approve(proposal.id)

    if contracts == 0:
        assert sent(desk.rpc) == [] and not reply.is_success() and reply.not_submitted is True
        return
    assert reply.is_success(), reply.error
    (request,) = sent(desk.rpc)
    assert request['contract'].conId == instrument.con_id and request['quantity'] == float(contracts)
    assert contracts * price * instrument.unit * RATES[instrument.currency] <= proposal.amount


# --------------------------------------------------------------------------
# MMR.snapshot(sec_type=)
# --------------------------------------------------------------------------

def test_snapshot_resolves_under_the_type_it_is_given_and_as_a_stock_when_given_none(desk):
    """The keyword's default is the call every caller made before it existed."""
    assert desk.sdk.snapshot('AAPL')['conId'] == AAPL.con_id
    assert desk.sdk.snapshot('AAPL', sec_type='OPT')['conId'] == AAPL_CALL.con_id
    assert desk.sdk.snapshot(AAPL_CALL.con_id, sec_type='OPT')['last'] == 5.0
    assert desk.sdk.snapshot(EURGBP.con_id, sec_type='CASH', currency='GBP')['conId'] == EURGBP.con_id
    with pytest.raises(ValueError, match="sec_type='STK'"):
        desk.sdk.snapshot(AAPL_CALL.con_id)
    assert _quoted(desk.rpc) == [(AAPL.con_id, 'STK'), (AAPL_CALL.con_id, 'OPT'), (AAPL_CALL.con_id, 'OPT'),
                                 (EURGBP.con_id, 'CASH')]
