"""The exits of a holder of a ticker with two dots send what they sent before BUG-131's repair.

The repair changes one thing: the TEXT of the ValueError the catalogue raises for a text with
two dots or more and no exchange (`BT.A.LSE`, `BCE.PR.A`). An exit is never refusable, so this
file states, for a holder of the Toronto preferred share `BCE.PR.A` - a ticker that HAS two
dots - what each exit hands the order RPC, in the states where the changed line is nearest:

  1. a plain close;
  2. a partial close (`close` with a quantity, and `sell --quantity` with the exchange stated);
  3. an exit beside a working stop (the stop, then the sale that replaces it);
  4. the reduction half of a position-crossing sale (one order for more than is held: the
     server splits it, the SDK hands it over whole);
  5. a strategy's close (the executor's conId round trip, then the sale with its hints);

and the one state the repair reports differently: the ticker typed BARE in a session that has
not shown the portfolio. That was a ValueError before any order RPC and still is (only its
words changed), and nothing is sent - before or after.

Every assertion here is about what reaches the broker and none about a message, so the file
passes unchanged on the tree before the repair: that run is the differential.

The stack is the catalogue harness's: the real SDK, the real codec, the real
`TraderServiceApi.resolve_symbol` / `resolve_contract` over a real catalogue and a scripted IB;
orders are recorded where the order RPCs receive them.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from ib_async import Contract

from catalogue_harness import AMD, BCE, BCE_PR_A, LIBRARY, Service, definition, listings, sdk_for
from trader.common.reactivex import SuccessFail
from trader.data.universe import Universe, UniverseAccessor
from trader.strategy.auto_executor import AutoExecutor

TICKER, CONID, HELD = BCE_PR_A['symbol'], BCE_PR_A['con_id'], 140.0
# A row a guess would find for the bare text: `BCE.PR` on an exchange called `A`.
BCE_PR_ON_A = dict(con_id=880002, symbol='BCE.PR', exchange='A', primary='A', currency='CAD', valid='A')


class HoldingService(Service):
    """The harness's service with the RPCs a stop and `close` use; the account holds 140 of
    BCE.PR.A and 25 of AMD, as IB reports a holding - on its listing exchange."""

    def __init__(self, accessor, ib=None):
        super().__init__(accessor, ib)
        self.held = [(Contract(conId=spec['con_id'], symbol=spec['symbol'], secType='STK', exchange=spec['primary'],
                               currency=spec['currency']), quantity) for spec, quantity in ((BCE_PR_A, HELD), (AMD, 25.0))]

    def place_standalone_order(self, **kwargs):
        self.orders.append(kwargs)
        return SuccessFail.success(obj=None)

    def get_portfolio_summary(self):
        return [(contract, quantity, 71.25, quantity * 71.25, 69.8, 1.45 * quantity, 0.0, 'DU1234567', 12.5)
                for contract, quantity in self.held]

    def get_positions(self):
        return [('DU1234567', contract, quantity, 69.8) for contract, quantity in self.held]

    def list_strategy_holdings(self, conid=None):
        return []

    def sent(self):
        """Every order handed to an order RPC: (conId, ticker, action, quantity, kind, price)."""
        out = []
        for order in self.orders:
            contract = order['contract']
            if 'order_type' in order:
                kind, price = order['order_type'], order['aux_price']
            else:
                kind, price = ('MKT' if order['market_order'] else 'LMT'), order['limit_price']
            out.append((contract.conId, contract.symbol, order['action'], order['quantity'], kind, price))
        return out


@pytest.fixture(params=['the row stored', 'the catalogue without the row'])
def service(request, tmp_path):
    accessor = UniverseAccessor(str(tmp_path / 'catalogue.duckdb'), LIBRARY)
    rows = [definition(**BCE), definition(**AMD), definition(**BCE_PR_ON_A)]
    if request.param == 'the row stored':
        rows.append(definition(**BCE_PR_A))
    accessor.update(Universe('watch', rows))
    return HoldingService(accessor, ib=listings(BCE_PR_A, BCE, AMD, BCE_PR_ON_A))


@pytest.fixture(params=['portfolio shown', 'a new session'])
def sdk(request, service):
    sdk = sdk_for(service)
    if request.param == 'portfolio shown':
        sdk.portfolio()                                            # remembers each holding's contract by ticker
    return sdk


def test_a_plain_close_sells_all_of_the_holding_at_market(service, sdk):
    result = sdk.close_position(TICKER)
    assert result.is_success(), result.error
    assert service.sent() == [(CONID, TICKER, 'SELL', HELD, 'MKT', None)]


def test_a_partial_close_sells_the_quantity_asked_for(service, sdk):
    assert sdk.close_position(TICKER, quantity=40).is_success()
    sdk.sell(TICKER, quantity=25, market=True, exchange='TSE')
    assert service.sent() == [(CONID, TICKER, 'SELL', 40, 'MKT', None), (CONID, TICKER, 'SELL', 25, 'MKT', None)]


def test_a_stop_and_the_sale_beside_it_go_out_for_the_holding(service, sdk):
    stop = sdk.place_protective_order(TICKER, 'SELL', quantity=HELD, order_type='STP', aux_price=37.25,
                                      exchange='TSE')
    assert stop.is_success(), stop.error
    sdk.sell(TICKER, quantity=HELD, limit_price=41.37, exchange='TSE')
    assert sdk.close_position(TICKER).is_success()
    assert service.sent() == [(CONID, TICKER, 'SELL', HELD, 'STP', 37.25),
                              (CONID, TICKER, 'SELL', HELD, 'LMT', 41.37),
                              (CONID, TICKER, 'SELL', HELD, 'MKT', None)]


def test_a_sale_of_more_than_is_held_is_handed_over_whole_for_the_holding(service, sdk):
    """The reduction half of a position-crossing order: the SERVER splits 200 against 140 held;
    what the SDK hands it is the one order, for the held instrument."""
    sdk.sell(TICKER, quantity=200, market=True, exchange='TSE')
    assert service.sent() == [(CONID, TICKER, 'SELL', 200, 'MKT', None)]


def test_a_strategys_close_round_trips_the_conid_and_sells_with_its_hints(service, sdk):
    """The executor names a holding by conId and states the venue when it asks for the ticker
    back (`AutoExecutor._resolve_exact`), so the dots are part of the ticker and nothing is
    split. Where the catalogue has no row the executor declines before any order, as before."""
    executor = SimpleNamespace(_get_sdk=lambda: sdk)
    if not sdk.resolve(CONID, sec_type=''):
        with pytest.raises(Exception, match='not found in universe DB'):
            AutoExecutor._resolve_exact(executor, CONID)
        assert service.sent() == []
        return
    hints = AutoExecutor._resolve_exact(executor, CONID)
    assert hints == {'symbol': TICKER, 'exchange': 'TSE', 'currency': 'CAD', 'sec_type': 'STK'}
    sdk.sell(hints['symbol'], quantity=HELD, market=True, sec_type=hints['sec_type'], exchange=hints['exchange'],
             currency=hints['currency'])
    assert service.sent() == [(CONID, TICKER, 'SELL', HELD, 'MKT', None)]


def test_typed_bare_the_holding_is_sold_from_the_remembered_contract_and_otherwise_nothing_is_sent(service, sdk):
    """The state the repair reports differently. A session that has shown the portfolio
    remembers the holding's contract under its whole ticker, asks the catalogue nothing, and the
    sale and the stop go out. A session that has not is refused before any order RPC - a
    ValueError from `sell`, a failed answer from the stop - and nothing goes out, least of all
    for `BCE` or for the `BCE.PR` row a guess would find. `close` never resolves the text."""
    remembered = TICKER in sdk._contract_map
    try:
        sdk.sell(TICKER, quantity=40, market=True)
        refused = False
    except ValueError:
        refused = True
    stop = sdk.place_protective_order(TICKER, 'SELL', quantity=HELD, order_type='STP', aux_price=37.25)
    assert refused is (not remembered) and stop.is_success() is remembered
    assert service.sent() == ([(CONID, TICKER, 'SELL', 40, 'MKT', None), (CONID, TICKER, 'SELL', HELD, 'STP', 37.25)]
                              if remembered else [])
    assert service.ib_requests == []                               # no part of the text is asked of IB
    assert sdk.close_position(TICKER).is_success()
    assert service.sent()[-1] == (CONID, TICKER, 'SELL', HELD, 'MKT', None)
