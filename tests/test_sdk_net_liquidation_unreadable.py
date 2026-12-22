"""The SDK's views read the account's value with the reader the server uses (BUG-419, unit C68).

IB sends the NetLiquidation row as TEXT. The trader service reads it with
``ib_compat.account_money`` and treats a row that carries no number - one of
IBKR's "no value" markers included - as "could not be read": it refuses
openings on it. The SDK read the same text with ``float()``, and ``float()``
believes the markers: ``'2147483647'`` was an account worth 2.1 billion.
Measured on the tree before this change, with that row:

  * ``risk_report`` answered a report whose every weight was computed against
    2,147,483,647 - gross exposure 0.0, no concentration warning - for a book
    that is 13% of a 100,000 account in one name;
  * ``portfolio_snapshot`` answered ``net_liquidation: 2147483647.0`` and
    ``exposure_pct: 0.0``;
  * ``orders`` answered ``acctPct: 0.0`` for every working order;
  * ``propose`` stored a leverage estimate against it (``net_liquidation:
    2147483647.0``, leverage 0.0);
  * ``status`` showed it as the account's value, with ``leverage: 0.0`` and a
    ``margin_used`` block against it.

What is stated here (part (a) of the unit: the five views):

  1. ``risk_report`` raises, naming NetLiquidation, and `mmr portfolio-risk`
     answers that error instead of a report;
  2. ``portfolio_snapshot`` leaves ``exposure_pct`` and ``net_liquidation``
     out (None) and says so in ``warnings``; the rest of it is what it was;
  3. ``orders`` shows no account percentage, and the row's other cells are
     what they were;
  4. ``propose`` makes and stores no leverage estimate; the proposal it
     stores is otherwise the one it stored;
  5. ``status`` shows no NetLiquidation, no ``leverage`` and no
     ``margin_used``, and says why in ``account_values_warning``; the other
     account rows, the cushion and everything else are what they were;
  6. the markers are matched by EXACT spelling, as the server's reader does:
     ``'2147483646'`` and ``'2147483647.00'`` stay balances in every view,
     and a readable row gives every view what it gave.

What is NOT changed, and is pinned here as found (part (b) of the unit, held
for decision 122 / BUG-423): the sizer's feed. ``_portfolio_state_with_
currencies`` still believes a marker, so an auto-sized proposal - an exit
proposed without a size included - gets the size it got. The xfail below is
that held part.
"""
from __future__ import annotations

import json
import logging
import math
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from ib_async import LimitOrder, OrderStatus, Stock, Trade

from command_harness import AMD, Desk, Holding, no_role_and_no_key, run_cli, sdk_over
from non_stock_harness import INSTRUMENTS, one_calendar_day, retire_traders  # noqa: F401  (autouse fixtures)
from trader import sdk as sdk_module
from trader.common.ib_compat import account_money
from trader.sdk import MMR
from trader.trading.position_sizing import PositionSizingConfig
from trader.trading.proposal import ExecutionSpec
from unseen_position_harness import Stage, naming_arguments

# IBKR's "no value" markers as they are spelled in this field: ib_async's own
# list, the one ``tests/test_ib_compat.py`` pins ``account_money`` against.
MARKERS = [
    '2147483647',                   # the unset integer
    '9223372036854775807',          # the unset long
    '-9223372036854775808',         # the most negative long
    '1.7976931348623157E308',       # the unset double, as IBKR writes it
    '1.7976931348623157e+308',      # ... as Python prints it
]
# Text that is no number at all. float() raised on it; the views differed in
# what they did with that (some raised, some showed nothing).
NOT_A_NUMBER = ['', 'NaN', 'garbage']
# The controls: a neighbour of the unset integer and the unset integer written
# any other way ARE balances, to the server's reader and so to the SDK's.
STILL_A_BALANCE = ['2147483646', '2147483647.00']
TEMPLATE = Path(__file__).resolve().parent.parent / 'config_defaults' / 'position_sizing.yaml'


def test_the_spellings_are_what_the_servers_reader_says_they_are():
    for text in MARKERS:
        assert math.isfinite(float(text)), 'float() believes it'
        assert account_money(text) is None
    for text in NOT_A_NUMBER:
        assert account_money(text) is None
    for text in STILL_A_BALANCE:
        assert account_money(text) == float(text)


@pytest.fixture(autouse=True)
def _an_operators_shell():
    with no_role_and_no_key():
        yield


@pytest.fixture(autouse=True)
def _one_sizing_configuration(monkeypatch):
    """The sizer's inputs do not come from this machine's ~/.config/mmr: they
    are the repository's template (2% of the account as the base, a 25,000
    maximum, a flat 5,000 base for a balance that could not be read)."""
    config = PositionSizingConfig.load(str(TEMPLATE))
    assert (config.base_position_pct, config.base_position_usd, config.max_position_usd) == (0.02, 5000.0, 25000.0)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))
    monkeypatch.setattr(sdk_module, '_gate_daily_loss_limit', lambda: 2_000.0)


# --------------------------------------------------------------------------
# 1. risk_report
# --------------------------------------------------------------------------

def _one_name_book(net_liquidation) -> Desk:
    """62 AMD at 150 USD = 9,300 USD = 13,020 CAD: 13.0% of a 100,000 CAD account."""
    return Desk(net_liquidation=net_liquidation, holdings=[Holding(AMD, 62, 150.0)])


def _risk_sdk(tmp_path, net_liquidation):
    mmr, _ = sdk_over(_one_name_book(net_liquidation))
    mmr._container.config.return_value = {'duckdb_path': str(tmp_path / 'risk.duckdb')}
    return mmr


@pytest.mark.parametrize('text', MARKERS + NOT_A_NUMBER)
def test_the_risk_report_stops_with_an_error_naming_the_row(tmp_path, text):
    with pytest.raises(ValueError, match='NetLiquidation could not be read') as stopped:
        _risk_sdk(tmp_path, text).risk_report()
    if text:
        assert repr(text) in str(stopped.value), 'the error shows what the row held'


def test_the_command_answers_that_error_instead_of_a_report(tmp_path, capsys):
    run_cli(_risk_sdk(tmp_path, '2147483647'), ['portfolio-risk'])
    reply = json.loads(capsys.readouterr().out)
    assert reply['success'] is False
    assert 'NetLiquidation could not be read' in reply['message'] and "'2147483647'" in reply['message']


def test_the_risk_report_of_a_readable_account_is_what_it_was(tmp_path):
    report = _risk_sdk(tmp_path, 100_000.0).risk_report()
    assert report['currency'] == 'CAD'
    assert report['gross_exposure_pct'] == pytest.approx(0.1302)
    assert any(warning.get('symbol') == 'AMD' or 'AMD' in str(warning) for warning in report['warnings'])


@pytest.mark.parametrize('text', STILL_A_BALANCE)
def test_the_risk_report_reads_a_neighbour_of_a_marker_as_the_balance_it_is(tmp_path, text):
    report = _risk_sdk(tmp_path, text).risk_report()
    assert report['gross_exposure_pct'] == pytest.approx(13_020 / float(text), abs=1e-4)


def test_the_risk_report_with_no_netliquidation_row_is_what_it_was(tmp_path):
    """No row at all is not this unit's state: the report is computed against 0, as it was."""
    mmr = _risk_sdk(tmp_path, 100_000.0)
    mmr._client.server.get_account_values = lambda: {'AvailableFunds': {'value': '5', 'currency': 'CAD'}}
    assert mmr.risk_report()['gross_exposure_pct'] == 0.0


# --------------------------------------------------------------------------
# 2. portfolio_snapshot
# --------------------------------------------------------------------------

def _snapshot(net_liquidation) -> dict:
    mmr, _ = sdk_over(_one_name_book(net_liquidation))
    snapshot = mmr.portfolio_snapshot()
    snapshot.pop('timestamp')
    return snapshot


@pytest.mark.parametrize('text', MARKERS + NOT_A_NUMBER)
def test_the_snapshot_leaves_exposure_out_and_says_why(text):
    snapshot = _snapshot(text)
    assert snapshot['exposure_pct'] is None and snapshot['net_liquidation'] is None
    assert any('NetLiquidation could not be read' in warning for warning in snapshot['warnings'])

    # ... and everything that does not come from that row is what a readable account gives
    readable = _snapshot(100_000.0)
    for key in ('exposure_pct', 'net_liquidation'):
        readable.pop(key)
        snapshot.pop(key)
    snapshot.pop('warnings')
    assert snapshot == readable and snapshot['total_value'] == pytest.approx(13_020.0)


@pytest.mark.parametrize('text', STILL_A_BALANCE + ['100000.0'])
def test_the_snapshot_of_a_readable_account_is_what_it_was(text):
    snapshot = _snapshot(text)
    assert 'warnings' not in snapshot
    assert snapshot['net_liquidation'] == float(text)
    assert snapshot['exposure_pct'] == round(13_020 / float(text), 4)


# --------------------------------------------------------------------------
# 3. orders
# --------------------------------------------------------------------------

AAPL = Stock('AAPL', 'SMART', 'USD', primaryExchange='NASDAQ', conId=265598)


def _orders(net_liquidation) -> dict:
    """The one row of ``orders()``: a working BUY of 1,000 at 9.00 (9,000: 9% of 100,000)."""
    order = LimitOrder('BUY', 1000, 9.0)
    order.orderId = 7
    rpc = MagicMock()
    rpc.get_trades.return_value = {7: [Trade(contract=AAPL, order=order,
                                             orderStatus=OrderStatus(status='Submitted', remaining=1000))]}
    rpc.get_account_values.return_value = {'NetLiquidation': {'value': net_liquidation, 'currency': 'USD'}}
    rpc.get_snapshots_batch.return_value = []
    mmr = object.__new__(MMR)
    mmr._client = MagicMock(is_setup=True)
    mmr._client.rpc.return_value = rpc
    frame = mmr.orders()
    assert len(frame) == 1
    return {key: (None if isinstance(value, float) and math.isnan(value) else value)
            for key, value in frame.iloc[0].to_dict().items()}


@pytest.mark.parametrize('text', MARKERS + NOT_A_NUMBER)
def test_orders_shows_no_account_percentage(text, caplog):
    with caplog.at_level(logging.WARNING, logger='trader.sdk'):
        row = _orders(text)
    assert row['acctPct'] is None

    readable = _orders('100000')
    assert readable.pop('acctPct') == 9.0
    row.pop('acctPct')
    assert row == readable, 'only the percentage is left out'
    if account_money(text) is None and text not in NOT_A_NUMBER:
        assert any('NetLiquidation could not be read' in record.getMessage() for record in caplog.records)


@pytest.mark.parametrize('text, percentage', [('2147483646', 0.0), ('2147483647.00', 0.0), ('18000', 50.0)])
def test_orders_of_a_readable_account_is_what_it_was(text, percentage, caplog):
    """9,000 of 2.1 billion is 0.0%: a figure, where a marker's row shows none."""
    with caplog.at_level(logging.WARNING, logger='trader.sdk'):
        assert _orders(text)['acctPct'] == percentage
    assert not [record for record in caplog.records if 'NetLiquidation' in record.getMessage()]


# --------------------------------------------------------------------------
# 4. propose's leverage estimate
# --------------------------------------------------------------------------

def _account_rows(net_liquidation: str) -> dict:
    value = {'value': '100000', 'currency': 'USD'}
    return {'NetLiquidation': {'value': net_liquidation, 'currency': 'USD'}, 'AvailableFunds': value,
            'BuyingPower': value, 'GrossPositionValue': {'value': '0', 'currency': 'USD'}}


def _proposed(tmp_path, net_liquidation: str, action: str, quantity, held: float, spec: dict | None = None,
              confidence: float = 0.0) -> dict:
    stage = Stage(tmp_path / f'{action}-{held}-{abs(hash(net_liquidation))}', 'STK', held=held)
    stage.desk.get_account_values = lambda: _account_rows(net_liquidation)
    proposal_id, leverage, _snapshot_info = stage.sdk.propose(
        stage.contract.symbol, action, quantity=quantity, confidence=confidence,
        execution=ExecutionSpec.from_dict(dict(spec)) if spec else None,
        **naming_arguments(stage.contract, 'by symbol'))
    row = stage.sdk._prop_store.get(proposal_id)
    metadata = dict(row.metadata)
    return dict(leverage=leverage, leverage_stored=metadata.pop('leverage_estimate', None),
                stored=dict(symbol=row.symbol, action=row.action, quantity=row.quantity, amount=row.amount,
                            execution=row.execution.to_dict(), status=row.status, metadata=metadata))


LIMIT_AT_9_50 = dict(order_type='LIMIT', limit_price=9.5)


@pytest.mark.parametrize('text', MARKERS + NOT_A_NUMBER)
@pytest.mark.parametrize('action, held', [('BUY', 0), ('SELL', 100)], ids=['an opening', 'a reduction'])
def test_propose_makes_and_stores_no_leverage_estimate(tmp_path, monkeypatch, text, action, held):
    # Integration, batch 12 (unit D59, decision 7): the stage's quote now says when it was read
    # (``quote_support.live_now``: ``time.time()`` at each read) and an opening's proposal stores that
    # instant with its snapshot. The two proposals compared below are made one after the other, so the
    # clock a quote is stamped from stands still for this test - which is how that helper says a test
    # states its instant - and the comparison stays the whole stored proposal.
    import time
    instant = time.time()
    monkeypatch.setattr(time, 'time', lambda: instant)
    seen = _proposed(tmp_path, text, action, 100, held, LIMIT_AT_9_50)
    assert seen['leverage'] is None and seen['leverage_stored'] is None

    readable = _proposed(tmp_path, '100000', action, 100, held, LIMIT_AT_9_50)
    assert readable['leverage'] == {'current_leverage': 0.0, 'estimated_leverage': 0.01, 'net_liquidation': 100000.0,
                                    'buying_power': 100000.0, 'uses_margin': False, 'currency': 'USD'}
    assert readable['leverage_stored'] == readable['leverage']
    assert seen['stored'] == readable['stored'], 'the proposal itself is the one a readable account stores'
    assert seen['stored']['status'] == 'PENDING' and seen['stored']['quantity'] == 100


@pytest.mark.parametrize('text', STILL_A_BALANCE)
def test_propose_estimates_against_a_neighbour_of_a_marker_as_it_did(tmp_path, text):
    seen = _proposed(tmp_path, text, 'BUY', 100, 0, LIMIT_AT_9_50)
    assert seen['leverage']['net_liquidation'] == float(text)
    assert seen['leverage_stored'] == seen['leverage']


# --------------------------------------------------------------------------
# 5. status
# --------------------------------------------------------------------------

def _status(net_liquidation) -> dict:
    rows = {
        'NetLiquidation': {'value': net_liquidation, 'currency': 'CAD'},
        'TotalCashValue': {'value': '40000', 'currency': 'CAD'},
        'AvailableFunds': {'value': '60000', 'currency': 'CAD'},
        'BuyingPower': {'value': '240000', 'currency': 'CAD'},
        'GrossPositionValue': {'value': '20000', 'currency': 'CAD'},
        'InitMarginReq': {'value': '5000', 'currency': 'CAD'},
        'Cushion': {'value': '0.9', 'currency': ''},
    }
    client = MagicMock()
    client.is_setup = True
    rpc = client.rpc.return_value
    rpc.get_account_values.return_value = rows
    rpc.get_portfolio_summary.return_value = []
    rpc.get_ib_account.return_value = 'DUM000001'
    rpc.get_status.return_value = {'ib_upstream_connected': True}
    rpc.get_trades.return_value = {}
    rpc.get_published_contracts.return_value = []
    mmr = MMR.__new__(MMR)
    mmr._client = client
    mmr._position_map, mmr._contract_map = {}, {}
    mmr._container = MagicMock()
    mmr._prop_store = MagicMock()
    mmr._prop_store.query.return_value = []
    return mmr.status()


OTHER_ROWS = {'TotalCashValue': {'value': 40000.0, 'currency': 'CAD'},
              'AvailableFunds': {'value': 60000.0, 'currency': 'CAD'},
              'BuyingPower': {'value': 240000.0, 'currency': 'CAD'}}


@pytest.mark.parametrize('text', MARKERS + NOT_A_NUMBER)
def test_status_leaves_out_the_row_and_what_is_computed_from_it_and_says_so(text):
    status = _status(text)
    assert 'leverage' not in status and 'margin_used' not in status
    assert status['account_values'] == OTHER_ROWS
    assert 'NetLiquidation could not be read' in status['account_values_warning']

    # ... and the rest of the reply is what a readable account gives
    readable = _status('100000')
    assert readable['account_values'] == dict(OTHER_ROWS, NetLiquidation={'value': 100000.0, 'currency': 'CAD'})
    assert readable['leverage'] == 0.2
    assert readable['margin_used'] == {'init_margin': 5000.0, 'net_liq': 100000.0, 'currency': 'CAD'}
    assert 'account_values_warning' not in readable
    for key in ('leverage', 'margin_used', 'account_values'):
        readable.pop(key)
    for key in ('account_values', 'account_values_warning'):
        status.pop(key)
    assert status == readable and status['cushion'] == 0.9 and status['connected'] is True


@pytest.mark.parametrize('text', STILL_A_BALANCE)
def test_status_shows_a_neighbour_of_a_marker_as_the_balance_it_is(text):
    status = _status(text)
    assert status['account_values']['NetLiquidation'] == {'value': float(text), 'currency': 'CAD'}
    assert status['leverage'] == round(20000 / float(text), 4)
    assert status['margin_used']['net_liq'] == float(text)
    assert 'account_values_warning' not in status


def test_the_status_warning_can_be_printed_and_files_under_no_callers_word():
    """The CLI prints the warning between colour tags, and no caller files a
    reply by its words - but the sentence introduces none of them anyway."""
    warning = _status('2147483647')['account_values_warning']
    assert "'2147483647'" in warning and '[' not in warning
    for word in ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection', 'reject',
                 'refus', 'risk gate', 'margin', 'leverage'):
        assert word not in warning


# --------------------------------------------------------------------------
# 6. The sizer's feed is NOT changed (part (b), held for decision 122)
# --------------------------------------------------------------------------

def _sized(tmp_path, net_liquidation: str, action: str, held: float) -> dict:
    """An auto-sized proposal (no quantity, no amount, confidence 0.7) in an
    account whose NetLiquidation row reads ``net_liquidation``."""
    return _proposed(tmp_path, net_liquidation, action, None, held, confidence=0.7)['stored']


# What the sizer makes of each marker today. Four of them are an account so
# large that 2% of it is cut down to the configured maximum; the most negative
# long is an account worth less than nothing, which the sizer gives no size.
SIZED_AGAINST_A_MARKER = {
    '2147483647': 25_000.0,
    '9223372036854775807': 25_000.0,
    '-9223372036854775808': None,
    '1.7976931348623157E308': 25_000.0,
    '1.7976931348623157e+308': 25_000.0,
}
assert sorted(SIZED_AGAINST_A_MARKER) == sorted(MARKERS)


def test_what_a_readable_account_is_sized_at(tmp_path):
    """The figure the markers are measured against: 2% of 100,000 at confidence 0.7 is 1,580."""
    for action, held in (('BUY', 0), ('SELL', 100)):
        assert _sized(tmp_path, '100000', action, held)['amount'] == pytest.approx(1_580.0)


@pytest.mark.parametrize('text', MARKERS)
def test_AS_FOUND_an_exit_proposed_without_a_size_gets_the_size_it_got(tmp_path, text):
    """The condition the unit carries for exits, pinned as found: a SELL
    proposed without a size for a held instrument, while the row shows a
    marker, is sized by the sizer against the marker - the configured maximum
    (25,000) where a readable 100,000 account's figure is 1,580 and the flat
    base the sizer uses for a balance it could not read would make it 3,950.
    Nothing in this unit changes it: how such an exit is sized is decision
    122 (BUG-423)."""
    exit_ = _sized(tmp_path, text, 'SELL', held=100)
    assert exit_['quantity'] is None and exit_['amount'] == SIZED_AGAINST_A_MARKER[text]
    assert exit_['status'] == 'PENDING'
    if exit_['amount'] is None:
        assert exit_['metadata']['sizing_blocked'] is True
        assert exit_['metadata']['sizing_result']['capped_by'] == 'net-liq-not-positive'
    else:
        assert exit_['metadata']['auto_sized'] is True


@pytest.mark.parametrize('text', MARKERS)
def test_AS_FOUND_an_opening_proposed_without_a_size_is_sized_against_the_marker(tmp_path, text):
    """The same sizer, the same feed: the opening half of what part (b) would
    change (to the sizer's rule for a balance it could not read: 3,950) and
    this unit does not."""
    assert _sized(tmp_path, text, 'BUY', held=0)['amount'] == SIZED_AGAINST_A_MARKER[text]


@pytest.mark.xfail(strict=True, reason='decision needed: 122 (BUG-419 part b - the sizer\'s feed still believes a '
                                       'marker; held because the same sizer sizes an exit proposed without a size)')
@pytest.mark.parametrize('text', MARKERS)
def test_the_portfolio_state_is_not_evaluable_under_a_marker_and_records_why(text):
    mmr, _ = sdk_over(Desk(net_liquidation=text))
    mmr._prop_store = MagicMock()
    mmr._prop_store.query.return_value = []
    state = mmr._get_portfolio_state()
    assert state.net_liquidation_evaluable is False
    assert any('NetLiquidation' in error for error in state.rpc_errors)
