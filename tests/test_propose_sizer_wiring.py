"""propose() with no size: what actually reaches the position sizer.

``mmr propose X BUY --confidence 0.7`` (and every strategy without a
``trade_amount``) lets the position sizer choose the amount. The sizer itself
is specified in ``tests/invariants/test_sizing_properties.py``. Everything it
is FED is assembled inline in ``MMR.propose`` (sdk.py::MMR.propose): the quote
becomes a ``LiquidityInfo``, sixty days of daily bars - read from the history
database under the instrument's conId - become a 20-day average volume and an
ATR, and the account and portfolio RPCs become the ``PortfolioState``. Before
this file no test executed that block: liquidity and volatility could be
dropped, the history could be read under the ticker (it used to be, and found
nothing), and a sizer refusal or exception could be turned into a made-up
amount, without any test failing.

Real ``MMR.propose`` / ``MMR.snapshot`` / ``_get_portfolio_state``, the real
``PositionSizer`` and ``compute_atr``, a real history ``DuckDBDataStore`` on a
temporary file, a real ``ProposalStore``; the RPC seam is the recording fake
of ``tests/approve_pipeline_fakes.py``. The two configuration loaders that
would read ``~/.config/mmr`` are replaced for the test.

The fixtures are not unit: quotes with bid != ask != last, histories for
several conIds (two of which share the ticker BHP), decoy bars stored under a
TICKER, a three-position portfolio in two currencies, and an account whose
base currency is not the instruments'.
"""
from __future__ import annotations

import datetime as dt

import pandas as pd
import pytest

from approve_pipeline_fakes import AMD, BHP, BHP_ADR, FX, NVDA, SHOP, Quote, RecordingRpc, make_sdk, sent
from trader import sdk as sdk_module
from trader.data.duckdb_store import DuckDBDataStore
from trader.trading.position_sizing import PositionSizingConfig

BASE = 10_000.0          # base_position_usd: what a confidence-1.0 proposal is sized at before adjustments
QUOTE = Quote(last=100.0, ask=100.2, bid=99.8)      # spread 0.4%: under the 0.5% penalty threshold

# The real reader of the risk gate's daily-loss limit. The `desk` fixture
# replaces it (so that no test reads ~/.config/mmr); the test of that hop puts
# it back and points it at a trader.yaml of its own.
_REAL_GATE_DAILY_LOSS_LIMIT = sdk_module._gate_daily_loss_limit


def _daily_bars(path: str, key: str, *, daily_range: float, volume: float, price: float = 100.0,
                days: int = 40) -> None:
    """``days`` daily bars ending yesterday, each spanning ``daily_range`` of
    ``price`` and closing at it - so the ATR is exactly ``price * daily_range``."""
    end = dt.datetime.now(dt.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) - dt.timedelta(days=1)
    half = price * daily_range / 2.0
    DuckDBDataStore(path).write(key, pd.DataFrame({
        'date': pd.date_range(end=end, periods=days, freq='D', tz='UTC'),
        'open': price, 'high': price + half, 'low': price - half, 'close': price,
        'volume': float(volume), 'average': price, 'bar_count': 100, 'bar_size': '1 day'}))


@pytest.fixture
def desk(tmp_path, monkeypatch):
    """A proposer in front of an account, a quote and a history database."""
    config = PositionSizingConfig(
        base_position_usd=BASE, min_position_usd=1.0, max_position_usd=1_000_000.0,
        max_position_pct=0.5, max_total_exposure_pct=0.9, max_positions=20, min_confidence_scale=0.3,
        volatility_adjustment=True, reference_atr_pct=0.02, vol_scale_min=0.25, vol_scale_max=2.0,
        max_adv_pct=0.02, spread_penalty_threshold=0.005, spread_penalty_factor=0.5,
        daily_loss_limit_usd=2_000.0)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))
    monkeypatch.setattr(sdk_module, '_gate_daily_loss_limit', lambda: 2_000.0)
    history = str(tmp_path / 'history.duckdb')
    rpc = RecordingRpc()
    rpc.quote = QUOTE
    rpc.account_values = {'NetLiquidation': {'value': '2500000', 'currency': 'EUR'},
                          'GrossPositionValue': {'value': '400000', 'currency': 'EUR'},
                          'AvailableFunds': {'value': '1800000', 'currency': 'EUR'}}
    sdk = make_sdk(str(tmp_path / 'proposals.duckdb'), rpc, history_duckdb_path=history)

    class Desk:
        pass

    desk = Desk()
    desk.sdk, desk.rpc, desk.history, desk.config = sdk, rpc, history, config

    def propose(instrument, side='BUY', confidence=1.0, **kwargs):
        proposal_id, _, _ = sdk.propose(instrument.symbol, side, confidence=confidence,
                                        **instrument.hints, **kwargs)
        return sdk._proposal_store().get(proposal_id)

    desk.propose = propose
    return desk


def _position(symbol, con_id, currency, position, price, daily_pnl):
    """One row of get_portfolio_summary as it arrives over msgpack: a plain tuple."""
    contract = {'conId': con_id, 'symbol': symbol, 'secType': 'STK', 'exchange': 'SMART', 'currency': currency}
    return (contract, position, price, position * price, price * 0.97, 300.0, 0.0, 'DU_DESK', daily_pnl)


# --------------------------------------------------------------------------
# Volatility: the ATR of the instrument's own history
# --------------------------------------------------------------------------

def test_a_volatile_name_is_sized_below_a_quiet_one(desk):
    """Same account, same quote, same confidence. A name whose daily range is
    5% is sized at 0.4x the base (reference 2% / 5%), one at 1% at the 2.0x
    cap. Without the ATR both would be the base."""
    _daily_bars(desk.history, str(NVDA.con_id), daily_range=0.01, volume=50_000_000)
    _daily_bars(desk.history, str(AMD.con_id), daily_range=0.05, volume=50_000_000)

    quiet = desk.propose(NVDA)
    wild = desk.propose(AMD)

    assert quiet.amount == pytest.approx(2.0 * BASE)
    assert wild.amount == pytest.approx(0.4 * BASE)
    assert quiet.metadata['auto_sized'] is True and wild.metadata['auto_sized'] is True
    assert 'vol ATR 5.00%' in wild.metadata['sizing_result']['reasoning']
    assert 'vol ATR 1.00%' in quiet.metadata['sizing_result']['reasoning']
    assert wild.quantity is None and quiet.quantity is None


def test_the_history_is_read_under_the_conid_not_the_ticker(desk):
    """Bars are stored under the conId. Calm decoy bars sit under the TICKER
    'AMD': reading by ticker would size AMD as a quiet name (2.0x); the conId
    series says 5% (0.4x)."""
    _daily_bars(desk.history, 'AMD', daily_range=0.005, volume=50_000_000)
    _daily_bars(desk.history, str(AMD.con_id), daily_range=0.05, volume=50_000_000)

    assert desk.propose(AMD).amount == pytest.approx(0.4 * BASE)


def test_two_listings_of_one_ticker_are_sized_from_their_own_histories(desk):
    """BHP in Sydney and the BHP ADR in New York share a ticker and nothing
    else: each is sized from the bars of its own conId."""
    _daily_bars(desk.history, str(BHP.con_id), daily_range=0.04, volume=50_000_000)       # 0.5x
    _daily_bars(desk.history, str(BHP_ADR.con_id), daily_range=0.016, volume=50_000_000)  # 1.25x

    assert desk.propose(BHP).amount == pytest.approx(0.5 * BASE)
    assert desk.propose(BHP_ADR).amount == pytest.approx(1.25 * BASE)


def test_without_history_for_the_conid_the_base_size_is_used(desk):
    _daily_bars(desk.history, str(NVDA.con_id), daily_range=0.05, volume=50_000_000)

    proposal = desk.propose(SHOP)

    assert proposal.amount == pytest.approx(BASE)
    assert 'no volatility data' in proposal.metadata['sizing_result']['reasoning']


# --------------------------------------------------------------------------
# Liquidity: the 20-day average volume and the quote
# --------------------------------------------------------------------------

def test_the_adv_cap_binds_on_a_thin_name(desk):
    """1,000 shares a day at a 100.00 mid: 2% of ADV is 20 shares = 2,000."""
    _daily_bars(desk.history, str(SHOP.con_id), daily_range=0.02, volume=1_000)

    proposal = desk.propose(SHOP)

    assert proposal.amount == pytest.approx(2_000.0)
    assert proposal.metadata['sizing_result']['capped_by'] == 'adv_liquidity'


def test_the_adv_is_the_mean_of_the_last_twenty_sessions(desk):
    """Forty sessions: twenty at 100,000 shares, then twenty at 1,000. The cap
    follows the recent twenty (2,000), not all forty (101,000 x 2% = 101,000)."""
    end = dt.datetime.now(dt.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) - dt.timedelta(days=1)
    DuckDBDataStore(desk.history).write(str(NVDA.con_id), pd.DataFrame({
        'date': pd.date_range(end=end, periods=40, freq='D', tz='UTC'),
        'open': 100.0, 'high': 101.0, 'low': 99.0, 'close': 100.0,
        'volume': [100_000.0] * 20 + [1_000.0] * 20, 'average': 100.0, 'bar_count': 100,
        'bar_size': '1 day'}))

    assert desk.propose(NVDA).amount == pytest.approx(2_000.0)


def test_a_wide_spread_halves_the_size(desk):
    """bid 98 / ask 102 is a 4% spread against a 0.5% threshold: the full 50%
    penalty. The quote's two sides reach the sizer."""
    desk.rpc.quotes[AMD.con_id] = Quote(last=100.0, ask=102.0, bid=98.0)

    proposal = desk.propose(AMD)

    assert proposal.amount == pytest.approx(0.5 * BASE)
    assert 'spread penalty 50%' in proposal.metadata['sizing_result']['reasoning']


def test_confidence_scales_the_size(desk):
    """confidence 0.5 with a 0.3 floor: 0.3 + 0.7 x 0.5 = 0.65 of the base."""
    assert desk.propose(NVDA, confidence=0.5).amount == pytest.approx(0.65 * BASE)


# --------------------------------------------------------------------------
# The account and the portfolio
# --------------------------------------------------------------------------

def test_the_account_caps_reach_the_sizer(desk):
    """NetLiquidation 20,000 with a 50% per-position cap: the 2.0x quiet-name
    size (20,000) is cut to 10,000 - by the account the RPC reported."""
    desk.rpc.account_values['NetLiquidation'] = {'value': '20000', 'currency': 'EUR'}
    desk.rpc.account_values['GrossPositionValue'] = {'value': '0', 'currency': 'EUR'}
    _daily_bars(desk.history, str(NVDA.con_id), daily_range=0.01, volume=50_000_000)

    proposal = desk.propose(NVDA)

    assert proposal.amount == pytest.approx(10_000.0)
    assert proposal.metadata['sizing_result']['capped_by'] == 'max_position_pct'


def test_the_total_exposure_cap_binds_on_a_nearly_full_book(desk):
    """2,245,000 of the account's 2,500,000 is deployed against a 90% ceiling
    (2,250,000): 5,000 of room is left, and the 10,000 base size is cut to it
    - by the GrossPositionValue the account RPC reported. Read as zero, the
    proposal would be sized as if the book were empty. (In every other test
    of this file the book holds 400,000 and this cap never binds.)"""
    desk.rpc.account_values['GrossPositionValue'] = {'value': '2245000', 'currency': 'EUR'}
    desk.rpc.portfolio = [_position('AMD', AMD.con_id, 'USD', 9_000, 140.0, 25.0),
                          _position('BHP', BHP.con_id, 'AUD', 40_000, 41.0, -10.0)]

    proposal = desk.propose(NVDA)

    assert proposal.amount == pytest.approx(5_000.0)
    assert proposal.metadata['sizing_result']['capped_by'] == 'max_total_exposure_pct'
    assert proposal.metadata['auto_sized'] is True


@pytest.mark.parametrize('why, portfolio, limit, capped_by', [
    ('at the position limit',
     [_position('AMD', AMD.con_id, 'USD', 100, 140.0, 25.0), _position('BHP', BHP.con_id, 'AUD', 900, 41.0, -10.0),
      _position('SHOP', SHOP.con_id, 'CAD', 50, 120.0, 5.0)], 3, 'max_positions'),
    # Down 2,500 USD and 1,000 AUD against a 2,000 limit: past it in the
    # account's currency (2,910), which is what the sizer is handed, and as the
    # raw sum (3,500).
    ('past the daily loss limit',
     [_position('AMD', AMD.con_id, 'USD', 100, 140.0, -2_500.0),
      _position('BHP', BHP.con_id, 'AUD', 900, 41.0, -1_000.0)], 20, 'daily_loss_limit'),
])
def test_a_sizer_refusal_stores_an_unsized_proposal_that_approval_never_sends(
        desk, why, portfolio, limit, capped_by):
    """The sizer says no (position limit reached; daily loss limit breached).
    The proposal is stored with NO size and the reason - never with a made-up
    amount - and approving it sends nothing."""
    desk.rpc.portfolio = portfolio
    desk.config.max_positions = limit

    proposal = desk.propose(NVDA)

    assert proposal.amount is None and proposal.quantity is None
    assert proposal.metadata['sizing_blocked'] is True and 'auto_sized' not in proposal.metadata
    assert proposal.metadata['sizing_result']['capped_by'] == capped_by
    assert proposal.metadata['sizing_result']['amount'] == 0
    assert proposal.metadata['sizing_result']['warnings']

    reply = desk.sdk.approve(proposal.id)

    assert sent(desk.rpc) == [] and not reply.is_success() and reply.not_submitted is True
    assert desk.sdk._proposal_store().get(proposal.id).status == 'FAILED'


@pytest.mark.parametrize('sizing_limit, gate_limit, refused', [
    (50_000.0, 1_000.0, True),        # only the GATE's limit can refuse this day
    (1_000.0, 50_000.0, True),        # only the sizing config's can
    (50_000.0, 50_000.0, False),      # neither is reached: the same day is sized
], ids=['the gate is the tighter', 'the sizing config is the tighter', 'neither is reached'])
def test_the_risk_gates_daily_loss_limit_reaches_the_sizer(
        desk, monkeypatch, tmp_path, sizing_limit, gate_limit, refused):
    """The risk gate is what refuses orders, so sizing enforces the STRICTER of
    its own ``daily_loss_limit_usd`` and the gate's ``risk_limits.max_daily_loss``
    (a looser sizing limit never fired: sizing said 2,000 while orders stopped
    at 1,000). The gate's limit is read here by the real
    ``_gate_daily_loss_limit`` from a trader.yaml on disk.

    The day is down 3,000 USD and 2,000 AUD: 3,980 in the account's currency, which
    the sizer is handed, and 5,000 as the raw sum - past 1,000 and nowhere near
    50,000 whichever of the two is meant. With the sizing limit at 50,000 only
    the gate's 1,000 can refuse.
    """
    trader_yaml = tmp_path / 'trader.yaml'
    trader_yaml.write_text(f'risk_limits:\n  max_daily_loss: {gate_limit}\n')
    monkeypatch.setenv('TRADER_CONFIG', str(trader_yaml))
    monkeypatch.setattr(sdk_module, '_gate_daily_loss_limit', _REAL_GATE_DAILY_LOSS_LIMIT)
    assert sdk_module._gate_daily_loss_limit() == gate_limit, 'the limit is read from that trader.yaml'
    desk.config.daily_loss_limit_usd = sizing_limit
    desk.rpc.portfolio = [_position('AMD', AMD.con_id, 'USD', 100, 140.0, -3_000.0),
                          _position('BHP', BHP.con_id, 'AUD', 900, 41.0, -2_000.0)]

    proposal = desk.propose(NVDA)

    result = proposal.metadata['sizing_result']
    if refused:
        assert proposal.amount is None and proposal.quantity is None
        assert proposal.metadata['sizing_blocked'] is True and 'auto_sized' not in proposal.metadata
        assert result['capped_by'] == 'daily_loss_limit' and result['amount'] == 0
        assert any('1,000' in warning for warning in result['warnings']), 'the limit in force is the stricter one'
        reply = desk.sdk.approve(proposal.id)
        assert sent(desk.rpc) == [] and not reply.is_success() and reply.not_submitted is True
    else:
        assert proposal.amount == pytest.approx(BASE)
        assert proposal.metadata['auto_sized'] is True and 'sizing_blocked' not in proposal.metadata
        assert result['capped_by'] != 'daily_loss_limit'


@pytest.mark.parametrize('broken', ['the sizing config cannot be parsed', 'the sizer raises'])
def test_a_sizer_failure_stores_an_unsized_proposal_that_approval_never_sends(desk, monkeypatch, broken):
    """Sizing itself fails. The proposal is stored unsized (and says nothing
    about a size); approval refuses it without sending."""
    if broken == 'the sizing config cannot be parsed':
        def unparseable(path=None):
            raise ValueError('failed to parse position sizing config: mapping values are not allowed here')
        monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(unparseable))
    else:
        from trader.trading.position_sizing import PositionSizer

        def explode(self, *args, **kwargs):
            raise ZeroDivisionError('float division by zero')
        monkeypatch.setattr(PositionSizer, 'compute', explode)

    proposal = desk.propose(NVDA)

    assert proposal.amount is None and proposal.quantity is None
    assert 'sizing_result' not in proposal.metadata and 'auto_sized' not in proposal.metadata

    reply = desk.sdk.approve(proposal.id)

    assert sent(desk.rpc) == [] and not reply.is_success() and reply.not_submitted is True
    assert 'No valid quantity or amount' in str(reply.error)
    assert desk.sdk._proposal_store().get(proposal.id).status == 'FAILED'


# --------------------------------------------------------------------------
# From the sized amount to the order
# --------------------------------------------------------------------------

def test_an_auto_sized_amount_is_the_budget_approval_spends(desk):
    """End to end: a 5% ATR name is sized at 4,000 (account currency); approval
    buys the whole shares that fit at 100.00 USD x 0.92 = 92.00 each: 43."""
    _daily_bars(desk.history, str(AMD.con_id), daily_range=0.05, volume=50_000_000)

    proposal = desk.propose(AMD)
    assert proposal.amount == pytest.approx(4_000.0)
    trusted = desk.sdk.proposal_detail(proposal.id)['trusted']
    assert trusted['amount'] == proposal.amount and trusted['quantity'] is None, 'the sizer\'s amount is what is reviewed'
    reply = desk.sdk.approve(proposal.id)

    assert reply.is_success(), reply.error
    (request,) = sent(desk.rpc)
    assert request['quantity'] == 43.0 and request['contract'].conId == AMD.con_id
    assert request['quantity'] * QUOTE.last * FX['USD'] <= proposal.amount


@pytest.mark.parametrize('size', [dict(quantity=7.0), dict(amount=3_300.0)])
def test_a_stated_size_is_never_touched_by_the_sizer(desk, size):
    """The sizer chooses only when the proposer states neither a quantity nor
    an amount."""
    _daily_bars(desk.history, str(AMD.con_id), daily_range=0.05, volume=1_000)

    proposal = desk.propose(AMD, **size)

    assert (proposal.quantity, proposal.amount) == (size.get('quantity'), size.get('amount'))
    assert 'sizing_result' not in proposal.metadata and 'auto_sized' not in proposal.metadata
