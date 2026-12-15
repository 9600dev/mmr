"""Exits reach the broker as before while the account's NetLiquidation row carries no number (unit C68).

Unit C68 (BUG-419) makes the SDK's views read the NetLiquidation row with the
reader the server uses: under one of IBKR's "no value" markers ``status``,
``portfolio_snapshot``, ``orders`` and ``risk_report`` say the row could not
be read, and ``propose`` makes no leverage estimate. ``propose`` is on the
path every proposed exit takes - an operator's and each one a strategy's
executor makes - so this file is the differential for the first rule (an exit
is never refusable) in exactly that state:

  * the row the SDK is handed reads ``'2147483647'``;
  * the server reads the same row and judges its account value unreadable,
    which is what it does with it since unit U03 (openings are refused,
    reductions are not).

Through the real stack (``MMR.propose`` / ``approve``, the proposal store,
``TraderServiceApi``, the coordinated ``Trader`` with its splitter, risk gate,
intent journal and reduction coordination; a real ``AutoExecutor`` for the
strategy's close; only the broker is a fake), each exit below is proposed and
approved, and every order the broker receives and every cancel is compared
with rows RECORDED BY RUNNING THIS SAME FILE ON THE UNIT'S BASE (e6584f75):
the file passes there and here, unchanged. What differs between the two trees
is stated in ``tests/test_sdk_net_liquidation_unreadable.py`` and is not an
order: the stored leverage estimate of a priced proposal.

The exits: a plain close, a partial close, a close beside the operator's
working stop, the reduction half of an order that crosses the position (its
opening remainder is refused by the server in this state, on both trees), a
priced (limit) close - the one whose proposal carried an estimate before - a
close proposed with NO size (sized by the position sizer against the marker,
as found: decision 122 is the owner's), a cover of a short, and a strategy's
close beside its own protective stop.
"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

import unseen_position_harness
from non_stock_harness import INSTRUMENTS, one_calendar_day, retire_traders  # noqa: F401  (autouse fixtures)
from trader import sdk as sdk_module
from trader.trading.position_sizing import PositionSizingConfig
from trader.trading.risk_gate import RiskInputs
from unseen_position_harness import Desk, play

MARKER = '2147483647'
TEMPLATE = Path(__file__).resolve().parent.parent / 'config_defaults' / 'position_sizing.yaml'


@pytest.fixture(autouse=True)
def _one_sizing_configuration(monkeypatch):
    """The repository's sizing template, not this machine's ~/.config/mmr."""
    config = PositionSizingConfig.load(str(TEMPLATE))
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))
    monkeypatch.setattr(sdk_module, '_gate_daily_loss_limit', lambda: 2_000.0)


@pytest.fixture(autouse=True)
def the_row_carries_no_number(monkeypatch):
    """Both readers of the row see the marker: the SDK is handed it, and the
    server's account inputs say what the server makes of it (unreadable)."""
    def rows(self):
        value = {'value': '100000', 'currency': 'USD'}
        return {'NetLiquidation': {'value': MARKER, 'currency': 'USD'}, 'AvailableFunds': value,
                'BuyingPower': value, 'GrossPositionValue': {'value': '0', 'currency': 'USD'}}

    monkeypatch.setattr(Desk, 'get_account_values', rows)
    build = unseen_position_harness.coordinated_trader

    def with_the_marker(*args, **kwargs):
        trader = build(*args, **kwargs)
        _put_the_marker_in(trader)
        trader.gather_risk_inputs = lambda: RiskInputs(
            open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True,
            portfolio_value=0.0, portfolio_value_evaluable=False)
        return trader

    monkeypatch.setattr(unseen_position_harness, 'coordinated_trader', with_the_marker)


def _put_the_marker_in(trader) -> None:
    """The broker's account rows as they were, the NetLiquidation row's value replaced."""
    before = list(trader.client.ib.accountValues())
    assert [row for row in before if row.tag == 'NetLiquidation'], 'the harness has such a row'
    after = [SimpleNamespace(tag=row.tag, currency=row.currency, account=row.account,
                             value=MARKER if row.tag == 'NetLiquidation' else row.value) for row in before]
    trader.client.ib.accountValues = lambda: list(after)


def _order(kind: str, action: str, quantity: float, **changes) -> dict:
    order = dict(con_id=int(INSTRUMENTS[kind]().conId), action=action, quantity=float(quantity), order_type='MKT',
                 stop=None, parent=0, status='Submitted')
    order.update(changes)
    return order


_SELL_100 = dict(kind='STK', held=100, action='SELL', quantity=100, naming='by symbol')
_THE_STOP = _order('STK', 'SELL', 100, order_type='STP', stop=8.0, status='Cancelled')

# name -> (play() arguments, approve succeeded, the orders the broker receives, the working orders cancelled).
# Recorded on the unit's base; see the module docstring.
EXITS = {
    'a plain close': (_SELL_100, True, [_order('STK', 'SELL', 100)], []),
    'a plain close, pinned by conId': (dict(_SELL_100, naming='pinned'), True, [_order('STK', 'SELL', 100)], []),
    'a partial close': (dict(_SELL_100, quantity=40), True, [_order('STK', 'SELL', 40)], []),
    'a close beside the operator\'s working stop': (
        dict(_SELL_100, working_stop=8.0), True, [_order('STK', 'SELL', 100)], [_THE_STOP]),
    # The reduction goes out; the 50 that would open a short are refused by
    # the server, which cannot read the account's value either.
    'a sell larger than the long: its reduction': (
        dict(_SELL_100, quantity=150), False, [_order('STK', 'SELL', 100)], []),
    'a limit close': (dict(_SELL_100, spec=dict(order_type='LIMIT', limit_price=9.5)), True,
                      [_order('STK', 'SELL', 100, order_type='LMT')], []),
    # No size: the sizer is fed the marker and answers its maximum, 25,000 -
    # 2,500 shares at 10. The holding's 100 go out as the reduction and the
    # rest is refused as the opening it is. As found, on both trees.
    'a close proposed with no size': (dict(_SELL_100, quantity=None), False, [_order('STK', 'SELL', 100)], []),
    'a close while market data is dark': (dict(_SELL_100, dark=True), True, [_order('STK', 'SELL', 100)], []),
    'the cover of a short option': (dict(kind='OPT', held=-3, action='BUY', quantity=3, naming='pinned'), True,
                                    [_order('OPT', 'BUY', 3)], []),
    'the cover of a short future': (dict(kind='FUT', held=-2, action='BUY', quantity=2, naming='pinned'), True,
                                    [_order('FUT', 'BUY', 2)], []),
}


@pytest.mark.parametrize('name', sorted(EXITS))
def test_an_exit_reaches_the_broker_as_it_did(tmp_path, name):
    arguments, approved, orders, cancelled = EXITS[name]
    report = play(tmp_path, **arguments)

    assert report['stored'] and report['refusal'] is None, 'propose stored the exit'
    assert report['orders'] == orders
    assert report['cancelled'] == cancelled
    assert report['working'] == cancelled, 'the only working order beforehand is the one the close displaces'
    assert report['approved'] is approved, report['error']


def test_the_opening_in_the_same_state_is_what_the_server_refuses(tmp_path):
    """The state is the one in which the server refuses an opening: the exits
    above went out in it, and this BUY does not (on both trees)."""
    report = play(tmp_path, kind='STK', held=0, action='BUY', quantity=10, naming='by symbol')
    assert report['stored'] and report['approved'] is False and report['orders'] == []


def test_a_strategys_close_is_sent_as_before(tmp_path, monkeypatch):
    """A real ``AutoExecutor`` holds four shares with its stop working. The
    account row turns into the marker; the strategy signals SELL. The broker
    receives what it received: the stop's cancel, then the close of four under
    the strategy's name."""
    from test_forex_quote_orders_at_the_broker import (
        CLOSE_OF_4, STRATEGY, TRADED, a_strategys_holding, rows, the_strategy_signals_sell)

    with a_strategys_holding(tmp_path, monkeypatch) as (world, executor, ts):
        _put_the_marker_in(world.trader)
        sdk = executor._get_sdk()
        rows_read = sdk._rpc.rpc(return_type=dict).get_account_values()
        assert rows_read['NetLiquidation']['value'] == MARKER, 'the executor\'s SDK is handed the marker'

        the_strategy_signals_sell(world, executor, ts)

        assert rows(world.orders[2:]) == [CLOSE_OF_4]
        assert world.broker.cancels == [2]
        assert executor.state.open_position(STRATEGY, TRADED['con_id']) is not None      # nothing has filled
        closes = [row for row in sdk._prop_store.query() if row.action == 'SELL']
        assert len(closes) == 1 and closes[0].status == 'EXECUTED'
