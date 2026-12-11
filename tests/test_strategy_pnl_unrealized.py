"""`mmr strategies pnl`: the unrealized figure, observed as a NUMBER.

Register gap G63 (S15-D29). The formula lives inline in the CLI handler:

    unrealized = sum over the strategy's open lots of (IB mark - basis) x quantity

and is unknown as soon as one lot lacks a mark or a basis. Until this file the
only assertion on `unrealized` anywhere expected `None`, so the sign, the
quantity, the sum over lots and the basis were all free: `(basis - mark)`,
`(mark - basis)` without the quantity, `=` for `+=`, and `mark x quantity` each
passed every test.

Driven through the real handler (`_handle_strategy_pnl`) over a temporary
EventStore; the marks are real ib_async `PortfolioItem`s carrying Decimals, as
`get_portfolio` delivers them.
"""
import datetime as dt
import sys
from decimal import Decimal
from types import SimpleNamespace

import pytest
from ib_async import Contract
from ib_async.objects import PortfolioItem

from trader.data.event_store import EventStore, EventType, TradingEvent

T0 = dt.datetime(2026, 11, 13, 10, 0)


def _mark(conid, price, *, currency='USD', position=1):
    return PortfolioItem(
        contract=Contract(conId=conid, symbol=f'S{conid}', secType='STK', exchange='SMART',
                          currency=currency),
        position=Decimal(str(position)), marketPrice=None if price is None else Decimal(str(price)),
        marketValue=None, averageCost=None, unrealizedPNL=None, realizedPNL=None, account='DU1')


@pytest.fixture
def ledger_cli(tmp_path, monkeypatch):
    from trader import mmr_cli, sdk
    from trader.container import Container

    path = str(tmp_path / 'cli-ledger.duckdb')
    store = EventStore(path)
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: {'duckdb_path': path})))
    portfolio = []
    asked = []

    def rpc(**kwargs):
        asked.append(kwargs)
        return SimpleNamespace(get_portfolio=lambda: portfolio)

    monkeypatch.setattr(sdk, 'MMR', lambda **kwargs: SimpleNamespace(
        connect=lambda: SimpleNamespace(_rpc=SimpleNamespace(rpc=rpc))))
    rendered, printed = [], []
    monkeypatch.setattr(mmr_cli, 'print_dict', lambda obj, **kwargs: rendered.append(obj))
    monkeypatch.setattr(mmr_cli, 'print_df', lambda frame, **kwargs:
                        rendered.append(frame.to_dict(orient='records')))
    monkeypatch.setattr(mmr_cli.console, 'print',
                        lambda *args, **kwargs: printed.append(' '.join(map(str, args))))
    monkeypatch.setattr(mmr_cli, '_json_mode', True)
    return SimpleNamespace(store=store, portfolio=portfolio, rendered=rendered, printed=printed,
                           cli=mmr_cli, asked=asked, monkeypatch=monkeypatch)


def _buy(store, conid, quantity, price, seconds=0, *, strategy='orb_a', **metadata):
    store.append(TradingEvent(EventType.ORDER_FILLED, T0 + dt.timedelta(seconds=seconds), strategy,
                              conid=conid, action='BUY', quantity=quantity, price=price,
                              order_id=1000 + seconds, metadata=metadata))


def _rows(env, *, show_all=False):
    env.cli._handle_strategy_pnl(SimpleNamespace(all=show_all))
    return {row['strategy']: row for row in env.rendered[-1]['rows']}


# ---------------------------------------------------------------------------
# The formula
# ---------------------------------------------------------------------------

def test_unrealized_is_mark_minus_basis_times_quantity_summed_over_the_lots(ledger_cli):
    """10 @ 100 marked 110 is +100; 5 @ 50 marked 44 is -30. Each wrong formula
    gives another number: (basis - mark) -70, no quantity +4, '=' for '+=' -30,
    mark x quantity +1,320."""
    _buy(ledger_cli.store, 1, 10, 100.0)
    _buy(ledger_cli.store, 2, 5, 50.0, 1)
    ledger_cli.portfolio += [_mark(1, 110), _mark(2, 44)]

    row = _rows(ledger_cli)['orb_a']
    assert row['unrealized'] == pytest.approx(10 * (110.0 - 100.0) + 5 * (44.0 - 50.0))     # +70.0
    assert row['open_qty'] == 15


def test_a_lot_marked_below_its_basis_is_a_loss(ledger_cli):
    _buy(ledger_cli.store, 1, 8, 25.0)
    ledger_cli.portfolio.append(_mark(1, 22.5))
    assert _rows(ledger_cli)['orb_a']['unrealized'] == pytest.approx(-20.0)


def test_the_basis_marked_is_the_volume_weighted_basis_of_the_whole_lot(ledger_cli):
    _buy(ledger_cli.store, 1, 100, 10.0)
    _buy(ledger_cli.store, 1, 10, 20.0, 1)                 # basis 1200 / 110
    ledger_cli.portfolio.append(_mark(1, 12))
    row = _rows(ledger_cli)['orb_a']
    assert row['unrealized'] == pytest.approx(110 * 12.0 - 1200.0)                          # +120.0
    assert row['open_qty'] == 110


def test_only_the_shares_still_open_are_marked(ledger_cli):
    _buy(ledger_cli.store, 1, 10, 100.0)
    ledger_cli.store.append(TradingEvent(
        EventType.ORDER_FILLED, T0 + dt.timedelta(seconds=5), 'orb_a', conid=1, action='SELL',
        quantity=4, price=103.0, order_id=2))
    ledger_cli.portfolio.append(_mark(1, 110))

    row = _rows(ledger_cli)['orb_a']
    assert row['open_qty'] == 6
    assert row['unrealized'] == pytest.approx(6 * 10.0)
    assert row['realized_total'] == pytest.approx(4 * 3.0)


@pytest.mark.parametrize('mark, shown', [
    ('10.337', 1.01),            # 1.011: to the dollar it is 1, to a tenth 1.0, unrounded 1.011
    ('10.339', 1.02),            # 1.017: the nearest cent is the one above
    ('9.663', -1.01),            # -1.011
    ('9.661', -1.02),            # -1.017
    ('10.0017', 0.01),           # 0.0051: half a cent and a hair is a cent
    ('10.0013', 0.0),            # 0.0039: less than half a cent is nothing
    ('10.3333', 1.0),            # 0.9999 is a dollar to the cent
])
def test_the_figure_is_rounded_to_the_cent(ledger_cli, mark, shown):
    """Three shares bought at 10.00. The first five marks tell the cent from
    the dollar, from a tenth and from the unrounded figure. The last was the
    only one this test had: 0.9999 is 1.00 rounded to the cent, to the dollar
    or to a tenth, so rounding to the dollar passed every test."""
    _buy(ledger_cli.store, 1, 3, 10.0)
    ledger_cli.portfolio.append(_mark(1, mark))
    assert _rows(ledger_cli)['orb_a']['unrealized'] == shown


def test_each_strategy_is_marked_on_its_own_lots_at_the_instrument_s_price(ledger_cli):
    # Two strategies hold the same instrument at different bases; a third
    # instrument is marked for one of them only.
    _buy(ledger_cli.store, 1, 10, 100.0, strategy='orb_a')
    _buy(ledger_cli.store, 1, 20, 90.0, 1, strategy='vwap_b')
    _buy(ledger_cli.store, 2, 5, 50.0, 2, strategy='vwap_b')
    ledger_cli.portfolio += [_mark(2, 44), _mark(1, 110), _mark(3, 999)]

    rows = _rows(ledger_cli)
    assert rows['orb_a']['unrealized'] == pytest.approx(100.0)
    assert rows['vwap_b']['unrealized'] == pytest.approx(20 * 20.0 - 30.0)
    assert (rows['orb_a']['open_qty'], rows['vwap_b']['open_qty']) == (10, 25)


def test_the_marks_are_asked_for_as_portfolio_items(ledger_cli):
    """Without the return type the wire hands back plain lists and every
    attribute read yields nothing (the comment in the handler)."""
    _buy(ledger_cli.store, 1, 10, 100.0)
    ledger_cli.portfolio.append(_mark(1, 110))
    _rows(ledger_cli)
    assert ledger_cli.asked == [{'return_type': list[PortfolioItem]}]


# ---------------------------------------------------------------------------
# A figure without evidence is withheld, never partial
# ---------------------------------------------------------------------------

def test_one_unmarked_lot_withholds_the_whole_figure(ledger_cli):
    """Summing the lots that do have a mark would report +100.00 for a
    strategy whose other position is unpriced."""
    _buy(ledger_cli.store, 1, 10, 100.0)
    _buy(ledger_cli.store, 2, 5, 50.0, 1)
    ledger_cli.portfolio.append(_mark(1, 110))             # nothing for conId 2

    row = _rows(ledger_cli)['orb_a']
    assert row['unrealized'] is None
    assert row['open_qty'] == 15


@pytest.mark.parametrize('position', ['first', 'last'])
def test_the_unmarked_lot_may_be_any_of_them(ledger_cli, position):
    _buy(ledger_cli.store, 1, 10, 100.0)
    _buy(ledger_cli.store, 2, 5, 50.0, 1)
    _buy(ledger_cli.store, 3, 2, 30.0, 2)
    marked = {1: 110, 2: 44, 3: 31}
    del marked[1 if position == 'first' else 3]
    ledger_cli.portfolio += [_mark(conid, price) for conid, price in marked.items()]
    assert _rows(ledger_cli)['orb_a']['unrealized'] is None


@pytest.mark.parametrize('mark', [None, 0, -1, 'NaN', 'Infinity', Decimal(repr(sys.float_info.max))],
                         ids=repr)
def test_a_mark_that_is_not_a_price_withholds_the_figure(ledger_cli, mark):
    # IB's "no price" values are not marks: None, 0, -1, and the unset sentinel.
    _buy(ledger_cli.store, 1, 10, 100.0)
    _buy(ledger_cli.store, 2, 5, 50.0, 1)
    ledger_cli.portfolio += [_mark(1, 110), _mark(2, mark)]
    assert _rows(ledger_cli)['orb_a']['unrealized'] is None


@pytest.mark.parametrize('unproven', [{'price': 0.0}, {'price': 99.0, 'price_evaluable': False}],
                         ids=['legacy zero price', 'marked unproven'])
def test_a_lot_without_a_proven_basis_withholds_the_figure(ledger_cli, unproven):
    _buy(ledger_cli.store, 1, 10, 100.0)
    metadata = {k: v for k, v in unproven.items() if k != 'price'}
    _buy(ledger_cli.store, 2, 5, unproven['price'], 1, **metadata)
    ledger_cli.portfolio += [_mark(1, 110), _mark(2, 120)]

    row = _rows(ledger_cli)['orb_a']
    assert row['unrealized'] is None
    assert row['open_qty'] == 15


def test_a_strategy_with_nothing_open_has_no_unrealized_figure(ledger_cli):
    _buy(ledger_cli.store, 1, 10, 100.0)
    ledger_cli.store.append(TradingEvent(
        EventType.ORDER_FILLED, T0 + dt.timedelta(seconds=5), 'orb_a', conid=1, action='SELL',
        quantity=10, price=103.0, order_id=2))
    ledger_cli.portfolio.append(_mark(1, 110))

    row = _rows(ledger_cli)['orb_a']
    assert row['unrealized'] is None and row['open_qty'] == 0
    assert row['realized_total'] == pytest.approx(30.0)


def test_no_live_positions_means_no_marks_not_zero(ledger_cli):
    _buy(ledger_cli.store, 1, 10, 100.0)
    row = _rows(ledger_cli)['orb_a']
    assert row['unrealized'] is None and row['open_qty'] == 10


def test_the_realized_ledger_is_reported_when_the_service_is_down(ledger_cli):
    _buy(ledger_cli.store, 1, 10, 100.0)
    ledger_cli.store.append(TradingEvent(
        EventType.ORDER_FILLED, T0 + dt.timedelta(seconds=5), 'orb_a', conid=1, action='SELL',
        quantity=4, price=103.0, order_id=2))

    def down(**kwargs):
        raise ConnectionError('trader_service is not running')

    from trader import sdk
    ledger_cli.monkeypatch.setattr(sdk, 'MMR', down)
    row = _rows(ledger_cli)['orb_a']
    assert row['unrealized'] is None
    assert row['realized_total'] == pytest.approx(12.0) and row['open_qty'] == 6


def test_the_table_shows_an_unknown_figure_as_a_dash_and_a_known_one_as_a_number(ledger_cli):
    _buy(ledger_cli.store, 1, 10, 100.0, strategy='orb_a')
    _buy(ledger_cli.store, 2, 5, 50.0, 1, strategy='vwap_b')
    ledger_cli.portfolio.append(_mark(1, 110))
    ledger_cli.monkeypatch.setattr(ledger_cli.cli, '_json_mode', False)

    ledger_cli.cli._handle_strategy_pnl(SimpleNamespace(all=False))
    table = {row['strategy']: row for row in ledger_cli.rendered[-1]}
    assert table['orb_a']['unrealized'] == pytest.approx(100.0)
    assert table['vwap_b']['unrealized'] == '-'
