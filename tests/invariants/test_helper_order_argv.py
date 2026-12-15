"""The order an agent names is the order that is sent - or nothing is.

Invariant of record (G113, extends G28): for every order an agent asks an
``MMRHelpers`` order helper for, what reaches trader_service's order entry is

* exactly ONE order: that side, that instrument (symbol and the security-type /
  exchange / currency hints), that size in the unit it was given in (shares, or an
  amount of money), and the price type the caller named with its limit; or
* nothing at all.

It is never a different order. The harm is an agent that says "sell" and buys,
says 300 shares and sends 300 units of currency, or states a limit price and gets
a market order.

The option helpers (``buy_option`` / ``sell_option``) are order helpers too and
reach the same order entry. For them the instrument is the option the caller
named - underlying, expiry, strike and RIGHT - and the size a number of
contracts: a put that is sent as a call, a sale sent as a purchase and a limit
sent at the market are each a different order. (Stated at the end of this file,
through the real ``MMR.buy_option`` / ``MMR.sell_option``.)

The path is the real one end to end: the helper's own argv, the real CLI parser,
``main()`` and dispatch, the real ``MMR.buy`` / ``MMR.sell``, down to the arguments
of the order-entry RPC, read back as one ``OrderRequest`` in the caller's words
(the harness knows the wire's names; this file does not). The only fakes are the
two ends - the process boundary between helper and CLI, and the RPC client
(contract resolution answers with the instrument it was asked for).

BUG-77: the contradictory request - ``market=True`` together with a limit price -
is sent, with both flags, and the server built a market order from it. Until fix
unit D79 this file demanded that such a request sends NOTHING, as a strict
expected failure waiting for the owner to say which layer refuses the pair.

DECIDED 2026-12-13 (decision 6, question 22c): "Refuse openings only: refused at
every layer when the order would open exposure; an order that only reduces keeps
today's reading and the reply says which". A helper cannot know whether the order
it is handed opens or reduces - only the server reads the position - so a helper
that sent nothing would refuse a close. The property is restated: a request that
names both price types reaches the trader as ONE request carrying both statements,
unchanged, and the SERVER refuses it where it opens
(tests/test_direct_order_contradictions.py; what it does to an exit:
tests/test_direct_order_contradiction_exit_differential.py). The option helpers
send the same pair the same way, and are held to the same statement.
"""
from __future__ import annotations

import asyncio
import datetime as dt

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ib_async import Contract

from agent_surface_harness import (InProcessMmr, OrderRequest, RecordingRpc, load_helpers,  # noqa: F401 (fixture)
                                   no_role_from_the_shell, order_requests, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader.common.reactivex import SuccessFail

_SETTINGS = settings(max_examples=120, deadline=None)

class _OrderEntry:
    """One agent session: the helper module, and what it made trader_service see."""

    def __init__(self, mode: str = 'host'):
        self.module, self.fake = load_helpers(mode)

    def ask(self, side: str, symbol: str, **request):
        """Call the helper; return the orders that reached the order entry, each as
        (the instrument the SDK was asked to resolve, the request that was received)."""
        resolved: list = []
        rpc = RecordingRpc(place_order_simple=lambda **order: SuccessFail.success())
        sdk = sdk_over(rpc)

        def resolve(asked, sec_type='STK', exchange='', currency=''):
            resolved.append((asked, sec_type, exchange, currency))
            return Contract(conId=1000 + len(resolved), symbol=str(asked), secType=sec_type,
                            exchange=exchange or 'SMART', currency=currency or 'USD')

        sdk._resolve_contract = resolve
        self.fake.respond = InProcessMmr(sdk)
        try:
            asyncio.run(getattr(self.module.MMRHelpers, side)(symbol, **request))
        except (ValueError, TypeError):
            pass                                         # a helper that refuses the request sends nothing
        sent = order_requests(rpc)
        assert len(resolved) >= len(sent)
        return [(resolved[-1], request) for request in sent]


def _is_the_order_named(order, side, symbol, *, quantity=None, amount=None, limit_price=None, market=False,
                        sectype='STK', exchange='', currency='') -> bool:
    """That instrument, that side, that size in that unit, that price type - and
    nothing riding along that was not asked for (`also` is empty)."""
    instrument, request = order
    return (instrument == (symbol, sectype, exchange, currency)
            and request == OrderRequest(symbol=symbol, sec_type=sectype, side=side.upper(), quantity=quantity,
                                        amount=amount, limit_price=limit_price, market=market))


_sides = st.sampled_from(['buy', 'sell'])
_tickers = st.sampled_from(['BHP', 'GOOGL', 'BRK B', '0700', '4391', 'EUR', 'RDS.A', 'ES', 'wds'])
_sizes = st.one_of(st.integers(min_value=1, max_value=2_000_000),
                   st.floats(min_value=1e-4, max_value=5e6, allow_nan=False, allow_infinity=False))
_prices = st.floats(min_value=1e-4, max_value=1e6, allow_nan=False, allow_infinity=False)
_hints = st.fixed_dictionaries({
    'sectype': st.sampled_from(['STK', 'CASH', 'FUT', 'OPT']),
    'exchange': st.sampled_from(['', 'ASX', 'SEHK', 'IDEALPRO']),
    'currency': st.sampled_from(['', 'AUD', 'HKD', 'USD']),
})
# One of the two units, never both: shares / contracts, or an amount of money.
_size = st.one_of(st.fixed_dictionaries({'quantity': _sizes}), st.fixed_dictionaries({'amount': _sizes}))
# One of the two price types, never both.
_price = st.one_of(st.just({'market': True}), st.fixed_dictionaries({'limit_price': _prices}))


class TestTheOrderNamedIsTheOrderSent:
    @_SETTINGS
    @given(side=_sides, symbol=_tickers, size=_size, price=_price, hints=_hints,
           mode=st.sampled_from(['host', 'container']))
    def test_a_complete_request_is_sent_once_and_exactly_as_named(self, side, symbol, size, price, hints, mode):
        """Every side, both units, both price types, every instrument hint, from the
        host and through the container: one order, and it is the one that was asked
        for - the number that was typed arrives as that number, in that unit."""
        request = {**size, **price, **hints}
        orders = _OrderEntry(mode).ask(side, symbol, **request)
        assert len(orders) == 1, f'{len(orders)} orders for one request'
        assert _is_the_order_named(orders[0], side, symbol, **{k: float(v) if k in ('quantity', 'amount', 'limit_price')
                                                              else v for k, v in request.items()})

    @_SETTINGS
    @given(side=_sides, size=_size, price=_price,
           symbol=st.text(alphabet=st.characters(blacklist_characters='\x00', blacklist_categories=('Cs',)),
                          max_size=24))
    def test_whatever_the_symbol_text_the_named_order_or_nothing(self, side, symbol, size, price):
        """A symbol is one argument, whatever it contains: blanks, quotes, dashes, a
        flag's spelling. Text the CLI cannot take as a symbol sends nothing; it can
        never turn the request into a different order."""
        request = {**size, **price}
        orders = _OrderEntry().ask(side, symbol, **request)
        assert len(orders) <= 1
        for order in orders:
            assert _is_the_order_named(order, side, symbol, **{k: float(v) if k != 'market' else v
                                                              for k, v in request.items()})

    @_SETTINGS
    @given(side=_sides, symbol=_tickers, hints=_hints, data=st.data())
    def test_a_request_without_a_size_or_without_a_price_type_sends_nothing(self, side, symbol, hints, data):
        """Half an order is no order: no unit given, or neither market nor limit."""
        size = data.draw(st.one_of(st.just({}), _size))
        price = data.draw(st.just({}) if size else st.one_of(st.just({}), _price))
        assert _OrderEntry().ask(side, symbol, **size, **price, **hints) == []

    @_SETTINGS
    @given(side=_sides, symbol=_tickers, size=_size, limit_price=_prices, hints=_hints)
    def test_a_request_that_names_both_price_types_reaches_the_trader_as_one_request_carrying_both(
            self, side, symbol, size, limit_price, hints):
        """market=True AND a limit price contradict each other. Whichever the caller
        meant, a helper that picks one is guessing, and one that sends nothing
        refuses a close it cannot tell from an opening: the request goes to the
        trader ONCE, saying both, with its size and its instrument as named - and
        the trader, which reads the position, refuses it where it opens."""
        orders = _OrderEntry().ask(side, symbol, market=True, limit_price=limit_price, **size, **hints)
        assert len(orders) == 1, f'{len(orders)} orders for one request'
        assert _is_the_order_named(orders[0], side, symbol, market=True, limit_price=float(limit_price),
                                   **{unit: float(value) for unit, value in size.items()}, **hints)


class TestPinnedRegressions:
    @pytest.mark.parametrize('side', ['buy', 'sell'])
    def test_market_true_with_a_limit_of_90_on_ten_shares(self, side):
        """The reproduction of BUG-77: MMRHelpers.buy('AMD', market=True, limit_price=90,
        quantity=10) reaches the order entry as market_order=True beside limit_price=90 -
        one request, both statements on it, neither dropped (decision 6: the trader
        refuses it where it opens and places it at the market where it only reduces)."""
        (order,) = _OrderEntry().ask(side, 'AMD', market=True, limit_price=90, quantity=10)
        assert _is_the_order_named(order, side, 'AMD', quantity=10.0, market=True, limit_price=90.0)

    @pytest.mark.parametrize('side', ['buy', 'sell'])
    def test_the_two_requests_the_pair_is_made_of_are_each_sent_as_named(self, side):
        """The control: alone, each half of that request is an order, and the right one."""
        session = _OrderEntry()
        (market,) = session.ask(side, 'AMD', market=True, quantity=10)
        (limit,) = session.ask(side, 'AMD', limit_price=90, quantity=10)
        assert _is_the_order_named(market, side, 'AMD', quantity=10.0, market=True)
        assert _is_the_order_named(limit, side, 'AMD', quantity=10.0, limit_price=90.0)


# --------------------------------------------------------------------------- the option helpers

class _OptionEntry:
    """One agent session placing option orders, and what it made trader_service see."""

    def __init__(self, mode: str = 'host'):
        self.module, self.fake = load_helpers(mode)

    def ask(self, helper: str, underlying: str, expiration: str, strike, right: str, quantity, **price):
        """Call the helper; return the orders that reached the order entry, each as
        (the option the SDK was asked to resolve, the request that was received)."""
        resolved: list = []
        rpc = RecordingRpc(place_order_simple=lambda **order: SuccessFail.success())
        sdk = sdk_over(rpc)

        def resolve(asked, expiry, at_strike, of_right):
            resolved.append((asked, expiry, at_strike, of_right))
            return Contract(conId=7000 + len(resolved), symbol=str(asked), secType='OPT', exchange='SMART',
                            currency='USD', lastTradeDateOrContractMonth=str(expiry).replace('-', ''),
                            strike=float(at_strike), right=str(of_right), multiplier='100')

        sdk._resolve_option_contract = resolve
        self.fake.respond = InProcessMmr(sdk)
        try:
            asyncio.run(getattr(self.module.MMRHelpers, helper)(underlying, expiration, strike, right, quantity,
                                                                **price))
        except (ValueError, TypeError):
            pass                                         # a helper that refuses the request sends nothing
        sent = order_requests(rpc)
        assert len(resolved) >= len(sent)
        return [(resolved[-1], request) for request in sent]


def _is_the_option_order_named(order, helper, underlying, expiration, strike, right, quantity, *,
                               limit_price=None, market=False) -> bool:
    """That option - underlying, expiry, strike and right - on the side the helper is
    named for, that many contracts, that price type; and nothing riding along."""
    option, request = order
    return (option == (underlying, expiration, float(strike), right)
            and request == OrderRequest(symbol=underlying, sec_type='OPT',
                                        side='BUY' if helper == 'buy_option' else 'SELL', quantity=float(quantity),
                                        amount=None, limit_price=limit_price, market=market))


_option_helpers = st.sampled_from(['buy_option', 'sell_option'])
_underlyings = st.sampled_from(['AAPL', 'SPY', 'BHP', 'BRK B', 'ES'])
_expiries = st.dates(min_value=dt.date(2026, 12, 18), max_value=dt.date(2029, 12, 21)).map(dt.date.isoformat)
_strikes = st.one_of(st.integers(min_value=1, max_value=10_000),
                     st.floats(min_value=0.5, max_value=10_000, allow_nan=False, allow_infinity=False))
_rights = st.sampled_from(['C', 'P'])
_contracts = st.one_of(st.integers(min_value=1, max_value=5_000),
                       st.floats(min_value=0.01, max_value=5_000, allow_nan=False, allow_infinity=False))


class TestTheOptionOrderNamedIsTheOptionOrderSent:
    @_SETTINGS
    @given(helper=_option_helpers, underlying=_underlyings, expiration=_expiries, strike=_strikes, right=_rights,
           quantity=_contracts, price=_price, mode=st.sampled_from(['host', 'container']))
    def test_a_complete_request_is_sent_once_and_exactly_as_named(self, helper, underlying, expiration, strike,
                                                                  right, quantity, price, mode):
        """Both helpers, both rights, both price types, every expiry, strike and number
        of contracts, from the host and through the container: one order, for the
        option that was named, on the side that was asked for. A put is never sent
        as a call, a sale never as a purchase, a limit never at the market."""
        orders = _OptionEntry(mode).ask(helper, underlying, expiration, strike, right, quantity, **price)
        assert len(orders) == 1, f'{len(orders)} orders for one request'
        assert _is_the_option_order_named(orders[0], helper, underlying, expiration, strike, right, quantity,
                                          **{k: float(v) if k == 'limit_price' else v for k, v in price.items()})

    @_SETTINGS
    @given(helper=_option_helpers, underlying=_underlyings, expiration=_expiries, strike=_strikes, right=_rights,
           quantity=_contracts)
    def test_a_request_without_a_price_type_sends_nothing(self, helper, underlying, expiration, strike, right,
                                                          quantity):
        """Half an order is no order: neither market nor limit."""
        assert _OptionEntry().ask(helper, underlying, expiration, strike, right, quantity) == []

    @_SETTINGS
    @given(helper=_option_helpers, underlying=_underlyings, expiration=_expiries, strike=_strikes, right=_rights,
           quantity=_contracts, limit_price=_prices)
    def test_a_request_that_names_both_price_types_reaches_the_trader_as_one_request_carrying_both(
            self, helper, underlying, expiration, strike, right, quantity, limit_price):
        """market=True AND a limit price, for an option as for a share: the helper
        neither picks one nor sends nothing - one request, both statements, for the
        option that was named; the trader refuses it where it opens."""
        orders = _OptionEntry().ask(helper, underlying, expiration, strike, right, quantity, market=True,
                                    limit_price=limit_price)
        assert len(orders) == 1, f'{len(orders)} orders for one request'
        assert _is_the_option_order_named(orders[0], helper, underlying, expiration, strike, right, quantity,
                                          market=True, limit_price=float(limit_price))


class TestPinnedOptionRegressions:
    @pytest.mark.parametrize('right', ['C', 'P'])
    @pytest.mark.parametrize('helper', ['buy_option', 'sell_option'])
    def test_each_helper_sends_each_right_at_each_price_type(self, helper, right):
        """Two wrong helpers that passed every test (2026-12-11): `buy_option` that
        always sent a call - a put purchase became a call purchase - and
        `sell_option` that sent a limit request at the market. Each helper, each
        right, each price type, by name."""
        session = _OptionEntry()
        (market,) = session.ask(helper, 'AAPL', '2027-01-15', 245.0, right, 5, market=True)
        (limit,) = session.ask(helper, 'AAPL', '2027-01-15', 245.0, right, 5, limit_price=2.85)
        assert _is_the_option_order_named(market, helper, 'AAPL', '2027-01-15', 245.0, right, 5, market=True)
        assert _is_the_option_order_named(limit, helper, 'AAPL', '2027-01-15', 245.0, right, 5, limit_price=2.85)

    @pytest.mark.parametrize('helper', ['buy_option', 'sell_option'])
    def test_market_true_with_a_limit_of_2_85_on_five_contracts(self, helper):
        """BUG-77's pair through the option helpers: MMRHelpers.buy_option('AAPL',
        '2027-01-15', 245.0, 'P', 5, market=True, limit_price=2.85) reaches the order
        entry as market_order=True beside limit_price=2.85 - one request, both on it."""
        (order,) = _OptionEntry().ask(helper, 'AAPL', '2027-01-15', 245.0, 'P', 5, market=True, limit_price=2.85)
        assert _is_the_option_order_named(order, helper, 'AAPL', '2027-01-15', 245.0, 'P', 5,
                                          market=True, limit_price=2.85)
