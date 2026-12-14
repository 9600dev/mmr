"""One contract, one route - whichever path the order takes.

Where an order is SENT is decided from the contract's ``exchange`` /
``primaryExchange`` / ``secType`` / ``currency`` in four places - the
server-side resolver, the RPC boundary, the placement chokepoint and the SDK -
from two lists of US venues (the SDK's written out twice):

* ``ib_compat.is_inventory_listing_route`` - the shape IB reports a held US
  stock in (its listing exchange as the route), over 14 venues; the three
  server-side places all ask it;
* ``ib_compat.blank_exchange_route`` - where a stock or an option that names
  NO exchange goes, over the same 14 venues: SMART for a US listing or a
  US-dollar instrument, otherwise its listing exchange. The resolver and the
  chokepoint both ask it (owner decision 77, 2026-12-13);
* ``Trader.routable_contract`` - the server-side resolver (emergency close,
  and what the RPC boundary calls);
* ``trader_service_api._routed`` - the RPC boundary, in front of every order
  and quote entry;
* the placement chokepoint - which refuses what the one rule does not cover;
* the SDK - a list of 8, once in ``MMR._to_contract`` (a contract or a
  row that came back from the server) and once in ``MMR._resolve_contract``
  (a symbol resolved for buy / sell / approve).

A wrong route is an exit rejected (321) after its protection was cancelled, or
an order sent to one exchange around SMART. This file pins each rule against
a written-out table, checks on the WIRE (real chokepoint, real ``IB``) that
every path sends a US stock through SMART with its listing named, and states
the property the four should satisfy together: the same instrument goes to
the same venue.

A contract that names an exchange satisfies it (a generated property). A
contract that names NONE falls into four classes, each pinned cell by cell
over security type x listing x currency (``TestAContractWithNoExchange``):

* ONE VENUE. A stock or an option (``STK`` / ``OPT``) that names a listing:
  SMART with the listing named when the listing is one of the fourteen US
  listing venues, whatever its currency, or the instrument is in US dollars,
  whatever its listing; its listing exchange otherwise. By every path.
* TWO VENUES - empty since decision 77. Until then the chokepoint and the
  resolver each had a rule (SMART for eight US venues or USD and otherwise
  the listing, against SMART whatever the listing) and named two venues for
  48 cells (BUG-161): a foreign listing not in US dollars (SEHK / HKD), and
  the six US listing venues the chokepoint's own list lacked (NYSENAT, PSX,
  BEX, CHX, PINK, OTCLNKECN) whenever the currency was blank or not USD.
  ``before_decision_77`` is that table, kept, and the 48 cells are counted
  against it.
* REFUSED AT THE CHOKEPOINT, ROUTED BY THE OTHER TWO. Everything else the
  resolver can route: any other security type (ETF, WAR, CFD, BOND, FUND and
  a blank type through SMART, CASH through IDEALPRO, a FUT / IND / CRYPTO
  that names a listing to that exchange) and a stock or an option with no
  listing (SMART). Left OUT of the agreement statement, by name: it is not a
  venue disagreement - no order leaves for two venues. The order entries of
  the RPC API and the emergency close route before the chokepoint, which
  refuses what the rule does not cover before a frame is written. It is
  asserted as today's behaviour: decision 77 is about the venue of a listed
  stock or option and leaves these cells as they were.
* REFUSED BY ALL THREE. A future, an index or crypto with neither an exchange
  nor a listing.

Routing changes the ROUTE: the instrument that leaves is the one that came
in. Two things make that claim easy to state and not check, and both are
pinned here (``TestWhatTheseTestsCanSee``):

* ib_async 3 calls two ``Contract`` objects equal when they share a conId,
  whatever else they hold - so ``routed == contract`` is true of a stock and
  an option on it. Two contracts are compared field by field (``_fields``).
* a contract whose multiplier, strike, right and expiry are all blank says
  nothing about what routing does to them. Every derivative built here
  carries its terms (``DERIVATIVE_TERMS``), and they are read back off the
  wire: the server values an order by ``Contract.multiplier``.
"""
import asyncio
import copy
import dataclasses
import itertools
import os
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st
from ib_async import ComboLeg, Contract, DeltaNeutralContract

from ib_boundary_harness import close_trader, trader_on_real_ib
from trader.common import ib_compat
from trader.common.ib_compat import is_inventory_listing_route, new_market_order
from trader.messaging.trader_service_api import TraderServiceApi, _routed
from trader.sdk import MMR
from trader.trading.approved_order import ExitReason, mint_approved_order
from trader.trading.trading_runtime import Trader

# ---------------------------------------------------------------------------
# The venue tables, written out.
# ---------------------------------------------------------------------------
US_LISTING_VENUES = ('NYSE', 'NASDAQ', 'AMEX', 'ARCA', 'BATS', 'IEX', 'ISLAND', 'NYSEARCA',
                     'NYSENAT', 'PSX', 'BEX', 'CHX', 'PINK', 'OTCLNKECN')
# The eight US venues the chokepoint's blank-exchange rule named itself until decision 77 ...
FORMER_CHOKEPOINT_US_VENUES = ('NYSE', 'NASDAQ', 'AMEX', 'ARCA', 'BATS', 'IEX', 'ISLAND', 'NYSEARCA')
# ... and the six of the fourteen that list did not hold.
US_VENUES_THE_CHOKEPOINT_LACKED = ('NYSENAT', 'PSX', 'BEX', 'CHX', 'PINK', 'OTCLNKECN')
SDK_US_ROUTES = ('SMART', 'NYSE', 'NASDAQ', 'AMEX', 'ARCA', 'BATS', 'IEX', 'ISLAND')
NON_US_VENUES = ('ASX', 'SEHK', 'LSE', 'LSEETF', 'TSE', 'TSEJ', 'IBIS', 'AEB', 'SBF', 'SWX', 'VENTURE')
OTHER_ROUTES = ('SMART', 'IDEALPRO', 'CME', 'CBOE', 'NYMEX', 'PAXOS')
SEC_TYPES = ('STK', 'ETF', 'OPT', 'FUT', 'CASH', 'WAR', 'CFD', 'BOND', 'FUND', 'IND', 'CRYPTO', '')
CURRENCIES = ('USD', 'AUD', 'HKD', 'CAD', 'EUR', 'GBP', 'JPY', '')
# What routable_contract routes SMART when the contract names no exchange at all.
SMART_WHEN_BLANK = ('STK', 'ETF', 'OPT', 'WAR', 'CFD', 'BOND', 'FUND', '')


def one_route(listing, currency):
    """Decision 77, written out: where a stock or an option that names no
    exchange and ``listing`` goes - by the resolver, the RPC boundary and the
    chokepoint alike."""
    return 'SMART' if listing in US_LISTING_VENUES or currency == 'USD' else listing


# What a derivative carries beside its route, none of it at a value that reads as "not stated": the multiplier
# the server values an order by (never '' and never 1), the expiry, and for an option and a warrant the strike
# and the right. A contract that lost one of them on the way to the wire is another instrument, or the same
# one valued a hundred times too small.
DERIVATIVE_TERMS = {
    'OPT': dict(multiplier='100', strike=250.0, right='C', lastTradeDateOrContractMonth='20270115',
                localSymbol='AUDIT 270115C00250000', tradingClass='AUDIT'),
    'FUT': dict(multiplier='50', lastTradeDateOrContractMonth='20270319', localSymbol='AUDH7', tradingClass='AUD'),
    'WAR': dict(multiplier='10', strike=12.5, right='P', lastTradeDateOrContractMonth='20271217',
                localSymbol='AUDITWP', tradingClass='AUDITW'),
    'CFD': dict(multiplier='5', localSymbol='AUDITn', tradingClass='AUDITn'),
}
ROUTE_FIELDS = ('exchange', 'primaryExchange')
CONTRACT_FIELDS = tuple(field.name for field in dataclasses.fields(Contract))


def _every_other_field():
    """Every field a Contract has beside the instrument's name and its route,
    none at its default: what a rule that "only changes the route" hands back
    untouched, whichever of them the caller filled in. A fresh set on every
    call - two contracts built from two calls share nothing."""
    return dict(
        lastTradeDateOrContractMonth='20270115', lastTradeDate='20270115', strike=250.0, right='C', multiplier='100',
        localSymbol='AUDIT 270115C00250000', tradingClass='AUDIT', includeExpired=True, secIdType='ISIN',
        secId='US0000001000', description='AUDIT CORP', issuerId='e1000', comboLegsDescrip='one leg',
        comboLegs=[ComboLeg(conId=101, ratio=1, action='BUY', exchange='SMART')],
        deltaNeutralContract=DeltaNeutralContract(conId=102, delta=0.5, price=12.5))


def _contract(sec_type='STK', exchange='', primary='', currency='USD', **more):
    """A contract of ``sec_type`` as such an instrument is described: a
    derivative with its terms (``DERIVATIVE_TERMS``)."""
    fields = dict(secType=sec_type, conId=100, symbol='AUDIT', exchange=exchange, primaryExchange=primary,
                  currency=currency, localSymbol='AUDIT', tradingClass='NMS')
    fields.update(DERIVATIVE_TERMS.get(sec_type.strip().upper(), {}))
    fields.update(more)
    return Contract(**fields)


def _fields(contract):
    """Every field of a contract, by name. Two contracts are compared through
    this and never with ``==``: ib_async 3 calls two ``Contract`` objects equal
    when they share a conId, whatever else they hold."""
    return {name: getattr(contract, name) for name in CONTRACT_FIELDS}


def _beside_the_route(contract):
    """The instrument: every field but the two that say where an order goes."""
    return {name: value for name, value in _fields(contract).items() if name not in ROUTE_FIELDS}


def _instrument(contract):
    """What names the instrument in an order frame, and what the server
    values the order by: everything a ``PlaceOrderRequest`` says about a
    contract's identity but its route. Read off a ``Contract`` or off the
    frame's own contract (protobuf: the multiplier travels as a number, and a
    field left off the wire reads as its zero value)."""
    return (contract.conId, contract.symbol, contract.secType, contract.currency, contract.localSymbol,
            contract.tradingClass, float(contract.multiplier or 0), contract.strike, contract.right,
            contract.lastTradeDateOrContractMonth)


REFUSED = 'REFUSED'


async def _send_each(tmp, instrument, routes):
    """Hand each of ``routes`` - contracts for ONE ``instrument``, as one path
    or another routed it - to the real chokepoint of one trader, as an exit of
    10 of the 100 shares it holds, and read the socket after each: where the
    order went, and that it is an order for that instrument."""
    trader, ib, gateway = trader_on_real_ib(tmp, held=100)
    gateway.acknowledge_orders('Submitted')
    outcomes = []
    try:
        for contract in routes:
            written = len(gateway.place_requests())
            order = new_market_order('SELL', 10, account=trader.ib_account, tif='DAY')
            observable = await trader.executioner.subscribe_place_order_direct(mint_approved_order(
                contract, order, is_exit=True, exit_reason=ExitReason.VALIDATED_STANDALONE))
            errors = []
            observable.subscribe(on_next=lambda _: None, on_error=errors.append)
            requests = gateway.place_requests()[written:]
            if errors:
                assert requests == [], 'a refused order was written to the socket'
                assert 'no routing exchange' in str(errors[0]), errors[0]
                outcomes.append(REFUSED)
                continue
            request, = requests
            assert _instrument(request.contract) == instrument, 'the order that left is for another instrument'
            outcomes.append((request.contract.exchange, request.contract.primaryExch))
            await asyncio.sleep(0)          # the gateway takes the order before the next one is handed over
        return outcomes
    finally:
        close_trader(trader)


def _sent(instrument, *routes):
    """Where each of ``routes`` goes from the real chokepoint: ``(exchange,
    primaryExchange)`` on the wire, or ``REFUSED`` (and nothing written).

    ``instrument`` is read off the contract BEFORE any path has seen it (the
    callers below state it first), so whatever a path did to the contract on
    the way - to its own copy or to the caller's record - what leaves must
    still be an order for that instrument."""
    with tempfile.TemporaryDirectory() as tmp:
        return tuple(asyncio.run(_send_each(Path(tmp), instrument, list(routes))))


def at_the_chokepoint(contract):
    """``(exchange, primaryExchange)`` on the wire when the real chokepoint is
    handed ``contract`` for an exit, or ``REFUSED`` (and nothing written)."""
    return _sent(_instrument(contract), copy.copy(contract))[0]


def via_the_rpc_boundary(contract):
    return _sent(_instrument(contract), copy.copy(_routed(Trader, copy.copy(contract))))[0]


def via_the_resolver(contract):
    return _sent(_instrument(contract), Trader.routable_contract(contract))[0]


def via_the_sdk(contract):
    return via_the_rpc_boundary(MMR._to_contract(contract))


def by_every_server_path(contract):
    """``(at_the_chokepoint, via_the_rpc_boundary, via_the_resolver)`` of one
    contract, the three orders handed to one trader instead of three."""
    return _sent(_instrument(contract), copy.copy(contract), copy.copy(_routed(Trader, copy.copy(contract))),
                 Trader.routable_contract(contract))


# ---------------------------------------------------------------------------
# What these tests can see
# ---------------------------------------------------------------------------

def _another(value):
    """A value of the same kind as ``value`` that is not it."""
    if isinstance(value, bool):
        return not value
    if isinstance(value, (int, float)):
        return value + 1
    if isinstance(value, str):
        return value + 'X'
    if isinstance(value, list):
        return value + [ComboLeg(conId=7)]
    assert value is None, value
    return DeltaNeutralContract(conId=7)


class TestWhatTheseTestsCanSee:
    """The two ways a routing test says "the same instrument" and checks
    nothing: comparing two contracts with ``==``, and drawing contracts whose
    terms are all blank."""

    def test_ib_async_calls_two_contracts_equal_when_they_share_a_conid(self):
        # A stock and an option on it, in two currencies, on two routes. Were conId 100 their only link they
        # would still be "equal": `routed == contract` says the conId survived and nothing more.
        stock = _contract('STK', '', 'NYSE', 'USD')
        option = _contract('OPT', 'SMART', 'CBOE', 'HKD', symbol='ZZZ')
        assert stock == option and not stock != option
        assert _fields(stock) != _fields(option) and _beside_the_route(stock) != _beside_the_route(option)
        assert _instrument(stock) != _instrument(option)

    def test_the_fields_compared_are_the_ones_ib_async_declares(self):
        assert CONTRACT_FIELDS == tuple(field.name for field in dataclasses.fields(_contract('OPT')))
        assert set(ROUTE_FIELDS) < set(CONTRACT_FIELDS) and len(CONTRACT_FIELDS) == 21

    @pytest.mark.parametrize('name', CONTRACT_FIELDS)
    def test_the_comparison_used_here_reads_every_field(self, name):
        contract = _contract('OPT', 'SMART', 'CBOE')
        other = copy.deepcopy(contract)
        setattr(other, name, _another(getattr(contract, name)))
        assert _fields(other) != _fields(contract)
        assert (_beside_the_route(other) != _beside_the_route(contract)) is (name not in ROUTE_FIELDS)
        assert _fields(copy.deepcopy(contract)) == _fields(contract)

    def test_one_of_the_shapes_drawn_fills_every_field_beside_the_route(self):
        # ... so that a rule which CLEARS a field is seen as well as one which sets it. A field ib_async adds
        # to Contract lands here until _every_other_field names it.
        blank = Contract()
        filled = _contract('OPT', 'SMART', 'CBOE', **_every_other_field())
        assert [name for name, value in _beside_the_route(filled).items() if value == getattr(blank, name)] == []
        # ... and two of them share nothing a rule could reach through one to change the other
        twin = _contract('OPT', 'SMART', 'CBOE', **_every_other_field())
        assert _fields(twin) == _fields(filled)
        assert twin.comboLegs is not filled.comboLegs and twin.comboLegs[0] is not filled.comboLegs[0]
        assert twin.deltaNeutralContract is not filled.deltaNeutralContract

    @pytest.mark.parametrize('sec_type', sorted(DERIVATIVE_TERMS))
    def test_a_derivative_built_here_carries_its_terms(self, sec_type):
        contract = _contract(sec_type)
        assert float(contract.multiplier) not in (0.0, 1.0)
        assert (contract.localSymbol, contract.tradingClass) != ('AUDIT', 'NMS')
        if sec_type != 'CFD':
            assert contract.lastTradeDateOrContractMonth
        if sec_type in ('OPT', 'WAR'):
            assert contract.strike > 0 and contract.right in ('C', 'P')
        # ... and they are part of what is read off the wire
        stripped = _contract(sec_type, multiplier='', strike=0.0, right='', lastTradeDateOrContractMonth='')
        assert _instrument(contract) != _instrument(stripped)
        assert _contract(sec_type.lower()).multiplier == contract.multiplier

    @pytest.mark.parametrize('sec_type', [s for s in SEC_TYPES if s not in DERIVATIVE_TERMS])
    def test_nothing_else_does(self, sec_type):
        contract = _contract(sec_type)
        assert (contract.multiplier, contract.strike, contract.right, contract.lastTradeDateOrContractMonth) == (
            '', 0.0, '', '')


# ---------------------------------------------------------------------------
# The listing-route shape
# ---------------------------------------------------------------------------

class TestTheListingVenueTable:
    def test_the_table_above_is_the_one_the_code_holds(self):
        assert set(US_LISTING_VENUES) == ib_compat.US_LISTING_VENUES
        assert len(US_LISTING_VENUES) == len(set(US_LISTING_VENUES)) == 14

    def test_the_eight_the_chokepoint_once_named_and_the_six_it_lacked_are_the_fourteen(self):
        assert sorted(FORMER_CHOKEPOINT_US_VENUES + US_VENUES_THE_CHOKEPOINT_LACKED) == sorted(US_LISTING_VENUES)
        assert (len(FORMER_CHOKEPOINT_US_VENUES), len(US_VENUES_THE_CHOKEPOINT_LACKED)) == (8, 6)
        # ... and the chokepoint has no list of its own any more: one table, in ib_compat, decides for it
        import inspect
        from trader.trading import executioner
        chokepoint = inspect.getsource(executioner.TradeExecutioner.subscribe_place_order_direct)
        assert 'blank_exchange_route(' in chokepoint
        assert not any(f"'{venue}'" in chokepoint for venue in US_LISTING_VENUES)
        for venue in US_LISTING_VENUES:
            assert ib_compat.blank_exchange_route(venue, 'CAD') == ib_compat.blank_exchange_route(venue, '') == 'SMART'

    @pytest.mark.parametrize('venue', US_LISTING_VENUES)
    @pytest.mark.parametrize('sec_type', ['STK', 'ETF', 'stk', ' Etf '])
    def test_a_us_stock_whose_route_is_its_listing_exchange_has_the_shape(self, venue, sec_type):
        for exchange in (venue, venue.lower(), f'  {venue} '):
            assert is_inventory_listing_route(_contract(sec_type, exchange, ''))                 # a broker inventory record
            assert is_inventory_listing_route(_contract(sec_type, exchange, venue))              # a home-listing universe row
            assert is_inventory_listing_route(_contract(sec_type, exchange, venue.lower()))

    @pytest.mark.parametrize('sec_type', [s for s in SEC_TYPES if s not in ('STK', 'ETF')])
    def test_no_other_security_type_has_it(self, sec_type):
        assert not any(is_inventory_listing_route(_contract(sec_type, venue, primary))
                       for venue in US_LISTING_VENUES for primary in ('', venue))

    @pytest.mark.parametrize('exchange', NON_US_VENUES + OTHER_ROUTES + ('', '   '))
    def test_a_route_that_is_not_a_us_listing_venue_does_not_have_it(self, exchange):
        for sec_type in ('STK', 'ETF'):
            assert not is_inventory_listing_route(_contract(sec_type, exchange, ''))
            assert not is_inventory_listing_route(_contract(sec_type, exchange, exchange))
            # ... also when the LISTING is a US venue: that is a contract already routed
            assert not is_inventory_listing_route(_contract(sec_type, exchange, 'NYSE'))

    @given(exchange=st.sampled_from(US_LISTING_VENUES), primary=st.sampled_from(US_LISTING_VENUES + NON_US_VENUES + OTHER_ROUTES))
    def test_a_contract_naming_two_different_venues_never_has_it(self, exchange, primary):
        # Somebody's statement of a route and a listing, not a broker record.
        assert is_inventory_listing_route(_contract('STK', exchange, primary)) is (primary == exchange)

    def test_it_reads_anything_and_refuses_what_has_no_fields(self):
        from types import SimpleNamespace
        assert is_inventory_listing_route(SimpleNamespace(secType='STK', exchange='NYSE', primaryExchange=None))
        assert not is_inventory_listing_route(SimpleNamespace(secType='STK', exchange=None, primaryExchange='NYSE'))
        assert not is_inventory_listing_route(SimpleNamespace(exchange='NYSE'))                  # no security type
        assert is_inventory_listing_route(SimpleNamespace(secType='STK', exchange='NYSE'))        # no listing field at all
        assert not is_inventory_listing_route(SimpleNamespace()) and not is_inventory_listing_route(None)


FOREIGN_LISTINGS = ('SEHK', 'ASX', 'LSEETF', 'TSE', 'CBOE', 'CME')
NOT_US_DOLLARS = ('usd', 'Usd', ' USD', 'HKD', 'CAD', '', None)


class TestTheOneRuleForNoExchange:
    """``ib_compat.blank_exchange_route``: the whole table, not a sample."""

    @staticmethod
    def _spellings(venue):
        return (venue, venue.lower(), venue.capitalize(), f'  {venue} ', f'\t{venue.lower()}\n')

    @pytest.mark.parametrize('venue', US_LISTING_VENUES)
    def test_a_us_listing_venue_is_smart_whatever_the_currency_and_however_it_is_written(self, venue):
        for listing in self._spellings(venue):
            for currency in ('USD',) + NOT_US_DOLLARS:
                assert ib_compat.blank_exchange_route(listing, currency) == 'SMART', (listing, currency)

    @pytest.mark.parametrize('venue', sorted(set(FOREIGN_LISTINGS + NON_US_VENUES)))
    def test_any_other_listing_is_smart_in_us_dollars_and_its_own_exchange_otherwise(self, venue):
        for listing in self._spellings(venue):
            assert ib_compat.blank_exchange_route(listing, 'USD') == 'SMART', listing
            for currency in NOT_US_DOLLARS:
                # the listing exchange, upper-cased and with the blanks around it dropped
                assert ib_compat.blank_exchange_route(listing, currency) == venue, (listing, currency)

    def test_us_dollars_are_read_as_the_chokepoint_always_read_them(self):
        # Compared as written: 'usd' in lower case, a blank and None are not US dollars. The chokepoint's
        # rule compared the currency with == 'USD' before decision 77, and the one rule keeps that.
        assert ib_compat.blank_exchange_route('SEHK', 'USD') == 'SMART'
        assert [ib_compat.blank_exchange_route('SEHK', currency) for currency in NOT_US_DOLLARS] == ['SEHK'] * 7

    def test_it_is_the_table_written_out_above(self):
        for listing in US_LISTING_VENUES + FOREIGN_LISTINGS + NON_US_VENUES + OTHER_ROUTES:
            for currency in CURRENCIES:
                assert ib_compat.blank_exchange_route(listing, currency) == one_route(listing, currency)
        assert {ib_compat.blank_exchange_route(venue, 'AUD') for venue in US_VENUES_THE_CHOKEPOINT_LACKED} == {'SMART'}

    @pytest.mark.parametrize('listing', ['', '   ', '\t\n'])
    def test_a_blank_listing_is_not_its_to_route(self, listing):
        # Both callers ask only for a contract that names a listing; what has none is the resolver's
        # (SMART) and the chokepoint's (refused) to decide, as before.
        import deal
        with pytest.raises(deal.PreContractError):
            ib_compat.blank_exchange_route(listing, 'USD')


class TestTheListingLookup:
    """A new position's definition is asked for by conId ALONE: asked with the
    record's own exchange, IB answers with the direct listing, and everything
    read from the stored definition would leave SMART."""

    @pytest.mark.parametrize('con_id', [1, 100, 61319701])
    def test_it_names_the_instrument_and_no_route(self, con_id):
        from types import SimpleNamespace
        for record in (_contract('STK', 'NYSE', 'NYSE', conId=con_id), SimpleNamespace(conId=con_id, exchange='ASX'),
                       _contract('OPT', 'CBOE', 'CBOE', conId=con_id, **_every_other_field())):
            before = copy.deepcopy(vars(record))
            lookup = ib_compat.listing_lookup(record)
            # The conId and NOTHING else: no route, and no symbol, type, currency or terms either.
            assert _fields(lookup) == _fields(Contract(conId=con_id))
            assert lookup is not record and vars(record) == before

    @pytest.mark.parametrize('record', [
        Contract(symbol='AIG', secType='STK', exchange='NYSE'), Contract(conId=0), Contract(conId=-5), None],
        ids=['no conId', 'zero', 'negative', 'None'])
    def test_a_record_with_no_conid_is_refused_by_name(self, record):
        with pytest.raises(ValueError, match='cannot look up a listing without a conId') as refusal:
            ib_compat.listing_lookup(record)
        assert repr(record) in str(refusal.value)

    def test_an_object_that_has_no_conid_field_is_refused_the_same_way(self):
        from types import SimpleNamespace
        for record in (SimpleNamespace(symbol='AIG'), SimpleNamespace(conId=None), SimpleNamespace(conId='')):
            with pytest.raises(ValueError, match='cannot look up a listing without a conId'):
                ib_compat.listing_lookup(record)


# ---------------------------------------------------------------------------
# The server-side resolver
# ---------------------------------------------------------------------------

EVERY_VENUE = US_LISTING_VENUES + NON_US_VENUES + OTHER_ROUTES
_VENUE = st.sampled_from(EVERY_VENUE)


def _every_contract(sec_type):
    """Every contract of ``sec_type`` over route x listing x currency - each
    one of the venues above or none - once as such an instrument is described
    and once with every other field filled in: 16,384 contracts. The rules
    under test are pure and the space is small, so it is walked whole, not
    sampled: a wrong rule fails here on every run, not on most.

    Yields ``(contract, twin)``: two contracts built alike that share
    nothing, so the twin says what the contract was before a rule saw it."""
    for exchange, primary, currency in itertools.product(('',) + EVERY_VENUE, ('',) + EVERY_VENUE, CURRENCIES):
        yield _contract(sec_type, exchange, primary, currency), _contract(sec_type, exchange, primary, currency)
        yield (_contract(sec_type, exchange, primary, currency, **_every_other_field()),
               _contract(sec_type, exchange, primary, currency, **_every_other_field()))


def _said(contract, routed):
    return f'{contract!r} -> {routed!r}'


def _resolvers_route(sec_type, exchange, primary, currency):
    """The table for ``Trader.routable_contract``, written out: the
    ``(exchange, primaryExchange)`` it answers with."""
    if sec_type in ('STK', 'ETF') and exchange in US_LISTING_VENUES and primary in ('', exchange):
        return 'SMART', exchange                  # a US stock whose route is its listing exchange
    if exchange:
        return exchange, primary                  # a route somebody named, two venues included: left as stated
    if sec_type == 'CASH':
        return 'IDEALPRO', primary
    if sec_type in ('STK', 'OPT') and primary:
        return one_route(primary, currency), primary     # a listed stock or option: the one rule (decision 77)
    if sec_type in SMART_WHEN_BLANK:
        return 'SMART', primary                   # whatever the listing or the currency
    return primary, primary                       # a future, an index, crypto: its own venue, or still none


class TestTheResolver:
    @pytest.mark.parametrize('sec_type', SEC_TYPES)
    @pytest.mark.parametrize('primary, currency', [('NYSE', 'USD'), ('SEHK', 'HKD'), ('LSEETF', 'USD'), ('', 'USD'), ('', '')])
    def test_a_contract_with_no_exchange(self, sec_type, primary, currency):
        routed = Trader.routable_contract(_contract(sec_type, '', primary, currency))
        if sec_type == 'CASH':
            expected = 'IDEALPRO'
        elif sec_type in ('STK', 'OPT') and primary:
            expected = one_route(primary, currency)      # SMART but for SEHK / HKD: its listing exchange
            assert expected == ('SEHK' if (primary, currency) == ('SEHK', 'HKD') else 'SMART')
        elif sec_type in SMART_WHEN_BLANK:
            expected = 'SMART'                    # whatever the listing or the currency
        else:
            expected = primary                    # a future, an index, crypto: its own venue, or still none
        assert (routed.exchange, routed.primaryExchange) == (expected, primary)

    def test_lower_case_security_types_are_read(self):
        assert Trader.routable_contract(_contract('cash', '', '', 'USD')).exchange == 'IDEALPRO'
        assert Trader.routable_contract(_contract('opt', '', 'CBOE', 'USD')).exchange == 'SMART'

    @pytest.mark.parametrize('sec_type', SEC_TYPES)
    def test_it_changes_the_route_and_nothing_else_and_only_once(self, sec_type):
        for contract, twin in _every_contract(sec_type):
            before = _fields(twin)
            routed = Trader.routable_contract(contract)
            # the caller's record is not touched
            assert routed is not contract and _fields(contract) == before, _said(twin, contract)
            # the instrument is the same instrument, field by field
            assert _beside_the_route(routed) == _beside_the_route(twin), _said(twin, routed)
            # routing what is routed changes nothing
            assert _fields(Trader.routable_contract(routed)) == _fields(routed), _said(twin, routed)
            if twin.exchange and twin.primaryExchange and twin.exchange != twin.primaryExchange:
                assert _fields(routed) == before, _said(twin, routed)            # two venues named: left as stated
            if twin.exchange and not is_inventory_listing_route(twin):
                assert _fields(routed) == before, _said(twin, routed)            # already a route: left alone
            if sec_type in ('STK', 'ETF'):
                assert routed.exchange, f'a stock left the resolver with no exchange: {_said(twin, routed)}'
            if is_inventory_listing_route(twin):
                assert (routed.exchange, routed.primaryExchange) == ('SMART', twin.exchange), _said(twin, routed)

    @pytest.mark.parametrize('sec_type', SEC_TYPES)
    def test_the_route_it_answers_with_is_the_table_above(self, sec_type):
        # Every cell, not a sample of them: route x listing for this security type, in every currency (which
        # it reads for a listed stock or option that names no exchange, and nowhere else) and with every other
        # field blank or filled (which it does not read).
        for contract, twin in _every_contract(sec_type):
            routed = Trader.routable_contract(contract)
            assert (routed.exchange, routed.primaryExchange) == _resolvers_route(
                sec_type, twin.exchange, twin.primaryExchange, twin.currency), _said(twin, routed)


# ---------------------------------------------------------------------------
# The RPC boundary
# ---------------------------------------------------------------------------

ORDER_ENTRIES = ('place_standalone_order', 'place_expressive_order', 'place_order_simple', 'resize_position')
# (listing, currency) of a stock that names no exchange and that the chokepoint and the RPC boundary sent to
# two different venues until decision 77 gave them one rule.
WHERE_THE_RULES_PARTED = (('PINK', ''), ('NYSENAT', 'CAD'), ('SEHK', 'HKD'))


class TestTheRpcBoundary:
    @pytest.mark.parametrize('sec_type', SEC_TYPES)
    def test_it_reroutes_a_blank_exchange_or_a_listing_route_and_returns_anything_else_itself(self, sec_type):
        for contract, twin in _every_contract(sec_type):
            routed = _routed(Trader, contract)
            assert _fields(contract) == _fields(twin), _said(twin, contract)     # the caller's record is not touched
            if twin.exchange and not is_inventory_listing_route(twin):
                assert routed is contract, _said(twin, routed)
            else:
                # ... and what it hands back is what the resolver answers, field by field
                assert routed is not contract, _said(twin, routed)
                assert _fields(routed) == _fields(Trader.routable_contract(twin)), _said(twin, routed)

    def test_what_is_not_a_contract_passes_through(self):
        as_dict = {'conId': 100, 'exchange': ''}
        assert _routed(Trader, as_dict) is as_dict and _routed(Trader, None) is None

    # Every ORDER entry of the RPC API, on the wire. (The only pin of these
    # was a check that the text `_routed(self.trader` occurs in their source.)
    @staticmethod
    async def _through(entry, tmp_path, contract):
        """The one order frame written when ``contract`` - the 100 shares held -
        is handed to ``entry`` of the RPC API for an exit."""
        trader, ib, gateway = trader_on_real_ib(tmp_path, held=100)
        gateway.acknowledge_orders('Submitted')
        api = TraderServiceApi(trader)
        try:
            if entry == 'place_standalone_order':
                result = await api.place_standalone_order(contract, 'SELL', 100, 'STP', aux_price=8)
            elif entry == 'place_expressive_order':
                result = await api.place_expressive_order(contract, 'SELL', 100, {'order_type': 'MARKET'},
                                                          algo_name='global', client_intent_id='route-1')
            elif entry == 'place_order_simple':
                result = await api.place_order_simple(contract, 'SELL', None, 100, None, market_order=True,
                                                      client_intent_id='route-1')
            else:
                result = await api.resize_position(contract, 60, client_intent_id='route-1')
            assert result.is_success(), result.error
            request, = gateway.place_requests()
            return request
        finally:
            close_trader(trader)

    @pytest.mark.parametrize('shape', ['blank exchange', 'inventory record', 'home listing'])
    @pytest.mark.parametrize('entry', ORDER_ENTRIES)
    @pytest.mark.asyncio
    async def test_every_order_entry_sends_a_held_us_stock_through_smart(self, tmp_path, entry, shape):
        contract = {'blank exchange': _contract('STK', '', 'NYSE'), 'inventory record': _contract('STK', 'NYSE', ''),
                    'home listing': _contract('STK', 'NYSE', 'NYSE')}[shape]
        request = await self._through(entry, tmp_path, contract)
        assert (request.contract.exchange, request.contract.primaryExch, request.contract.conId) == ('SMART', 'NYSE', 100)

    # Where the chokepoint's rule and the boundary's parted until decision 77 - a stock that names no exchange,
    # is listed on a venue the chokepoint's list of eight did not hold and is not in US dollars - they name one
    # venue now: SMART for the two US venues, the listing exchange for Hong Kong.
    @pytest.mark.parametrize('listing, currency', WHERE_THE_RULES_PARTED)
    def test_left_to_the_chokepoint_these_go_where_the_boundary_sends_them(self, listing, currency):
        contract = _contract('STK', '', listing, currency)
        route = 'SEHK' if listing == 'SEHK' else 'SMART'
        assert at_the_chokepoint(contract) == (route, listing)
        assert via_the_rpc_boundary(contract) == (route, listing)

    @pytest.mark.parametrize('listing, currency', WHERE_THE_RULES_PARTED)
    @pytest.mark.parametrize('entry', ORDER_ENTRIES)
    @pytest.mark.asyncio
    async def test_every_order_entry_sends_them_by_the_one_rule(self, tmp_path, entry, listing, currency):
        request = await self._through(entry, tmp_path, _contract('STK', '', listing, currency))
        assert (request.contract.exchange, request.contract.primaryExch) == (
            'SEHK' if listing == 'SEHK' else 'SMART', listing)
        assert (request.contract.conId, request.contract.currency) == (100, currency)

    # ... and it is the ENTRY that routes, not only the chokepoint behind it. No listed stock can tell any
    # more: the chokepoint's rule is the entry's. A stock that names neither an exchange nor a listing can -
    # the chokepoint refuses it, the entry sends it through SMART.
    @pytest.mark.parametrize('entry', ORDER_ENTRIES)
    @pytest.mark.asyncio
    async def test_every_order_entry_routes_before_the_chokepoint_does(self, tmp_path, entry):
        contract = _contract('STK', '', '', 'USD')
        request = await self._through(entry, tmp_path, contract)
        assert (request.contract.exchange, request.contract.primaryExch, request.contract.conId) == ('SMART', '', 100)

    def test_which_the_chokepoint_alone_would_have_refused(self):
        assert at_the_chokepoint(_contract('STK', '', '', 'USD')) == REFUSED


# ---------------------------------------------------------------------------
# The chokepoint (on the wire)
# ---------------------------------------------------------------------------

class TestTheChokepoint:
    @pytest.mark.parametrize('venue', US_LISTING_VENUES)
    def test_a_listing_route_leaves_through_smart_with_the_listing_named(self, venue):
        assert at_the_chokepoint(_contract('STK', venue, '')) == ('SMART', venue)

    # A stock and an option alike, in each clause of the rule for a contract with no exchange.
    @pytest.mark.parametrize('venue', FORMER_CHOKEPOINT_US_VENUES)
    @pytest.mark.parametrize('currency', ['USD', 'CAD', ''])
    @pytest.mark.parametrize('sec_type', ['STK', 'OPT'])
    def test_no_exchange_and_a_us_listing_is_smart_whatever_the_currency(self, sec_type, venue, currency):
        assert at_the_chokepoint(_contract(sec_type, '', venue, currency)) == ('SMART', venue)

    @pytest.mark.parametrize('primary', ['LSEETF', 'SEHK', 'PINK', 'NYSENAT', 'CBOE'])
    @pytest.mark.parametrize('sec_type', ['STK', 'OPT'])
    def test_no_exchange_and_a_us_dollar_instrument_is_smart_whatever_the_listing(self, sec_type, primary):
        assert at_the_chokepoint(_contract(sec_type, '', primary, 'USD')) == ('SMART', primary)

    @pytest.mark.parametrize('primary, currency', [('SEHK', 'HKD'), ('ASX', 'AUD'), ('LSE', 'GBP'), ('TSE', 'CAD'), ('IBIS', '')])
    @pytest.mark.parametrize('sec_type', ['STK', 'OPT'])
    def test_no_exchange_and_a_foreign_listing_goes_to_the_listing_exchange(self, sec_type, primary, currency):
        # Some SEHK names refuse SMART; the listing exchange is always a valid route.
        assert at_the_chokepoint(_contract(sec_type, '', primary, currency)) == (primary, primary)

    @pytest.mark.parametrize('venue', US_VENUES_THE_CHOKEPOINT_LACKED)
    @pytest.mark.parametrize('currency', ['CAD', ''])
    @pytest.mark.parametrize('sec_type', ['STK', 'OPT'])
    def test_no_exchange_and_a_us_venue_its_own_list_lacked_is_smart_too(self, sec_type, venue, currency):
        # Its list was eight venues, not the fourteen of `is_inventory_listing_route`: the other six were
        # "foreign" to it and went to that exchange directly unless the instrument was in US dollars. One
        # table since decision 77: a US listing venue is SMART whatever the currency.
        assert at_the_chokepoint(_contract(sec_type, '', venue, currency)) == ('SMART', venue)

    def test_lower_case_listing_is_read(self):
        assert at_the_chokepoint(_contract('STK', '', 'nyse', '')) == ('SMART', 'nyse')

    @pytest.mark.parametrize('sec_type, primary', [
        ('STK', ''), ('OPT', ''), ('STK', '   '),                       # nothing to route by
        ('FUT', 'CME'), ('CASH', 'IDEALPRO'), ('ETF', 'NYSE'), ('WAR', 'NYSE'), ('', 'NYSE'),    # not a stock or option
    ])
    def test_anything_else_with_no_exchange_is_refused_before_a_frame_is_written(self, sec_type, primary):
        assert at_the_chokepoint(_contract(sec_type, '', primary)) == REFUSED

    @pytest.mark.parametrize('exchange, primary', [('SMART', 'NYSE'), ('ASX', ''), ('ARCA', 'NYSE'), ('CME', ''), ('IDEALPRO', '')])
    def test_a_contract_that_names_a_route_is_sent_as_it_is(self, exchange, primary):
        sec_type = {'CME': 'FUT', 'IDEALPRO': 'CASH'}.get(exchange, 'STK')
        assert at_the_chokepoint(_contract(sec_type, exchange, primary)) == (exchange, primary)


# ---------------------------------------------------------------------------
# The SDK
# ---------------------------------------------------------------------------

class TestTheSdk:
    @pytest.mark.parametrize('route', SDK_US_ROUTES + ('nyse', 'smart'))
    def test_a_us_route_is_kept_as_the_client_named_it(self, route):
        # ... a US listing exchange included: the server turns that into SMART.
        for source in (dict(conId=100, symbol='AUDIT', exchange=route, primaryExchange='', currency='USD',
                            validExchanges='SMART,NYSE,ARCA'),
                       _contract('STK', route, '')):
            built = MMR._to_contract(source)
            assert (built.exchange, built.primaryExchange, built.conId, built.secType) == (route, '', 100, 'STK')

    @pytest.mark.parametrize('exchange', ['ASX', 'SEHK', 'PINK', 'NYSENAT', 'asx'])
    def test_any_other_exchange_becomes_smart_when_the_listing_can_be_routed_that_way(self, exchange):
        built = MMR._to_contract(dict(conId=100, symbol='AUDIT', exchange=exchange, primaryExchange='',
                                      currency='AUD', validExchanges=f'SMART, {exchange}'))
        assert (built.exchange, built.primaryExchange) == ('SMART', exchange)
        kept = MMR._to_contract(dict(conId=100, symbol='AUDIT', exchange=exchange, primaryExchange='',
                                     currency='AUD', validExchanges=exchange))
        assert (kept.exchange, kept.primaryExchange) == (exchange, '')

    def test_a_listing_the_client_already_named_is_kept(self):
        built = MMR._to_contract(dict(conId=100, symbol='AUDIT', exchange='', primaryExchange='ASX',
                                      currency='AUD', validExchanges='SMART,ASX'))
        assert (built.exchange, built.primaryExchange) == ('SMART', 'ASX')

    @pytest.mark.parametrize('route', SDK_US_ROUTES + ('nyse',))
    def test_an_object_that_carries_its_valid_exchanges_is_read_as_the_row_is(self, route):
        # A Contract has no such field; a definition-shaped record does, and takes the other branch of the rule.
        def record(exchange, valid):
            return SimpleNamespace(conId=100, symbol='AUDIT', secType='STK', exchange=exchange, primaryExchange='',
                                   currency='AUD', multiplier='', validExchanges=valid)
        kept = MMR._to_contract(record(route, 'SMART,NYSE,ARCA'))
        assert (kept.exchange, kept.primaryExchange, kept.conId, kept.secType) == (route, '', 100, 'STK')
        routed = MMR._to_contract(record('ASX', 'SMART, ASX'))
        assert (routed.exchange, routed.primaryExchange) == ('SMART', 'ASX')
        direct = MMR._to_contract(record('SEHK', 'SEHK'))
        assert (direct.exchange, direct.primaryExchange) == ('SEHK', '')

    # The contract the SDK builds is the one the server values the order by: a derivative that reached the
    # RPC boundary without its multiplier is sized and capped at a fraction of what it is.
    @pytest.mark.parametrize('sec_type', sorted(DERIVATIVE_TERMS))
    @pytest.mark.parametrize('route', ['SMART', 'CBOE', ''])
    def test_a_derivative_keeps_its_multiplier(self, sec_type, route):
        contract = _contract(sec_type, route, 'CBOE')
        row = dict(conId=100, symbol='AUDIT', secType=sec_type, exchange=route, primaryExchange='CBOE',
                   currency='USD', multiplier=contract.multiplier, validExchanges='SMART,CBOE')
        for source in (contract, row, SimpleNamespace(**row)):
            built = MMR._to_contract(source)
            assert (built.conId, built.symbol, built.secType, built.currency, built.multiplier) == (
                100, 'AUDIT', sec_type, 'USD', contract.multiplier), source
            assert float(built.multiplier) not in (0.0, 1.0)

    @pytest.mark.parametrize('stated, carried', [('100', '100'), (100, '100'), ('0.01', '0.01'), ('', ''), (None, '')])
    def test_the_multiplier_travels_as_text_and_a_missing_one_as_none_stated(self, stated, carried):
        row = dict(conId=100, symbol='AUDIT', secType='OPT', exchange='SMART', primaryExchange='CBOE',
                   currency='USD', multiplier=stated)
        assert MMR._to_contract(row).multiplier == carried
        assert MMR._to_contract(SimpleNamespace(**row)).multiplier == carried
        del row['multiplier']
        assert MMR._to_contract(row).multiplier == '' and MMR._to_contract(SimpleNamespace(**row)).multiplier == ''


def _resolved(exchange, primary='', valid='', sec_type='STK', currency='USD', multiplier=''):
    """What ``MMR._resolve_contract`` - the resolver behind buy / sell / approve -
    builds from the one definition a symbol resolved to."""
    definition = SimpleNamespace(conId=100, symbol='AUDIT', secType=sec_type, exchange=exchange,
                                 primaryExchange=primary, currency=currency, multiplier=multiplier,
                                 validExchanges=valid)
    sdk = MMR.__new__(MMR)
    sdk.resolve = lambda *args, **kwargs: [definition]
    return sdk._resolve_contract('AUDIT', sec_type=sec_type)


class TestTheSdkResolver:
    """The SDK's list a second time: ``MMR._resolve_contract`` has its own copy."""

    @pytest.mark.parametrize('route', SDK_US_ROUTES + ('nyse',))
    @pytest.mark.parametrize('valid', ['', 'SMART,NYSE,ARCA'])
    def test_a_definition_on_a_us_route_keeps_it(self, route, valid):
        # ... even where SMART is among its valid exchanges: a listing exchange is left for the server to turn
        # into SMART (how `mmr sell AIG` reached the RPC boundary as NYSE / NYSE).
        built = _resolved(route, 'NYSE', valid)
        assert (built.exchange, built.primaryExchange) == (route, 'NYSE')
        assert (built.conId, built.symbol, built.secType, built.currency, built.multiplier) == (
            100, 'AUDIT', 'STK', 'USD', '')

    @pytest.mark.parametrize('exchange', ['ASX', 'SEHK', 'PINK', 'NYSENAT', 'NYSEARCA', 'asx'])
    @pytest.mark.parametrize('names_its_listing', [False, True])
    def test_any_other_listing_is_smart_when_it_can_be_routed_that_way(self, exchange, names_its_listing):
        built = _resolved(exchange, exchange if names_its_listing else '', f'{exchange}, smart', currency='AUD')
        assert (built.exchange, built.primaryExchange) == ('SMART', exchange)

    @pytest.mark.parametrize('exchange, primary, expected', [
        ('SEHK', 'SEHK', ('SEHK', 'SEHK')), ('SEHK', '', ('SEHK', '')), ('', 'SEHK', ('SEHK', 'SEHK'))])
    def test_a_listing_smart_cannot_route_stays_on_its_exchange(self, exchange, primary, expected):
        # Some Hong Kong listings accept only SEHK and reject SMART outright.
        built = _resolved(exchange, primary, 'SEHK', currency='HKD')
        assert (built.exchange, built.primaryExchange) == expected

    @pytest.mark.parametrize('exchange, primary, valid', [
        ('IDEALPRO', '', 'IDEALPRO'), ('SMART', 'IDEALPRO', 'SMART,IDEALPRO'), ('NYSE', 'NYSE', '')])
    def test_forex_is_idealpro_whatever_the_definition_says(self, exchange, primary, valid):
        built = _resolved(exchange, primary, valid, sec_type='CASH')
        assert (built.exchange, built.primaryExchange, built.secType) == ('IDEALPRO', '', 'CASH')

    @pytest.mark.parametrize('sec_type, exchange, primary, valid, route', [
        ('OPT', 'SMART', 'CBOE', 'SMART,CBOE', ('SMART', 'CBOE')),
        ('OPT', 'CBOE', '', 'SMART,CBOE', ('SMART', 'CBOE')),
        ('FUT', 'CME', '', 'CME', ('CME', '')),
        ('WAR', 'SEHK', 'SEHK', 'SEHK', ('SEHK', 'SEHK')),
    ])
    @pytest.mark.parametrize('stated, carried', [('100', '100'), (50, '50'), ('0.01', '0.01'), ('', ''), (None, '')])
    def test_a_derivative_keeps_its_multiplier_on_whichever_route(self, sec_type, exchange, primary, valid, route,
                                                                  stated, carried):
        # approve sizes an amount, and the server values the order, by price x this multiplier.
        built = _resolved(exchange, primary, valid, sec_type=sec_type, multiplier=stated)
        assert (built.exchange, built.primaryExchange) == route
        assert (built.conId, built.symbol, built.secType, built.currency, built.multiplier) == (
            100, 'AUDIT', sec_type, 'USD', carried)


# ---------------------------------------------------------------------------
# Together
# ---------------------------------------------------------------------------

_ROUTED_CONTRACT = st.builds(
    _contract, sec_type=st.sampled_from(SEC_TYPES), exchange=_VENUE,
    primary=st.one_of(st.just(''), _VENUE), currency=st.sampled_from(CURRENCIES))


class TestEveryPathSendsTheSameInstrumentToTheSameVenue:
    @pytest.mark.parametrize('venue', US_LISTING_VENUES)
    def test_a_held_us_stock_leaves_through_smart_by_every_path(self, venue):
        shapes = {
            'position record': _contract('STK', venue, ''),            # ib.positions(); ib.portfolio() under ib_async 3
            'home listing': _contract('STK', venue, venue),            # a stored universe row
            'portfolio record (ib_async 2)': _contract('STK', '', venue),
        }
        for shape, contract in shapes.items():
            for path in (at_the_chokepoint, via_the_rpc_boundary, via_the_resolver, via_the_sdk):
                assert path(contract) == ('SMART', venue), f'{shape} via {path.__name__}'

    @pytest.mark.parametrize('venue', US_LISTING_VENUES)
    def test_a_us_stock_the_sdk_resolved_leaves_through_smart_too(self, venue):
        # A symbol typed at the CLI: the SDK resolver's contract, through the RPC boundary, on the wire. The home
        # listing (exchange and primaryExchange the same venue) is the universe row the resolver prefers.
        for shape, (primary, valid) in {'home listing': (venue, f'SMART,{venue}'), 'bare listing': ('', '')}.items():
            assert via_the_rpc_boundary(_resolved(venue, primary, valid)) == ('SMART', venue), shape

    @settings(max_examples=60, deadline=None)
    @given(contract=_ROUTED_CONTRACT)
    def test_a_contract_that_names_an_exchange_goes_to_one_venue_by_every_server_path(self, contract):
        direct = at_the_chokepoint(contract)
        assert direct != REFUSED and direct[0], 'an order left with no exchange'
        assert via_the_rpc_boundary(contract) == direct
        assert via_the_resolver(contract) == direct
        # and routing what was sent changes nothing
        sent = _contract(contract.secType, direct[0], direct[1], contract.currency)
        assert at_the_chokepoint(sent) == direct


# ---------------------------------------------------------------------------
# Together: a contract that names no exchange
# ---------------------------------------------------------------------------

# Security type x listing x currency. Every security type against no listing and one listing of each kind - the
# 180 contracts the disagreement was measured on - and, for the two types the chokepoint routes itself (where the
# venue lists decide), every US listing venue, four foreign ones and two derivatives exchanges as well.
MEASURED_LISTINGS = ('', 'NYSE', 'PINK', 'SEHK', 'CME')
STOCK_AND_OPTION_LISTINGS = ('',) + US_LISTING_VENUES + ('SEHK', 'ASX', 'LSEETF', 'TSE', 'CBOE', 'CME')
NO_EXCHANGE_CURRENCIES = ('USD', 'HKD', '')
NO_EXCHANGE_GRID = tuple(
    (sec_type, listing, currency)
    for sec_type in SEC_TYPES
    for listing in (STOCK_AND_OPTION_LISTINGS if sec_type in ('STK', 'OPT') else MEASURED_LISTINGS)
    for currency in NO_EXCHANGE_CURRENCIES)


def before_decision_77(sec_type, listing, currency):
    """The table as it was MEASURED on the wire until decision 77 (every cell
    of it was asserted by this file, class by class, on the tree before fix
    unit D114): the chokepoint knew eight US venues and the US dollar and
    sent anything else to its listing exchange; the resolver said SMART
    whatever the listing. Kept to count what the one rule changed."""
    if sec_type in ('STK', 'OPT') and listing:
        if listing in FORMER_CHOKEPOINT_US_VENUES or currency == 'USD':
            return ('SMART', listing), ('SMART', listing)
        return (listing, listing), ('SMART', listing)                   # the disagreement (BUG-161)
    return with_no_exchange(sec_type, listing, currency)


def with_no_exchange(sec_type, listing, currency):
    """The table for a contract that names no exchange: what the chokepoint
    does with it as it is, and what it sends once the resolver - which is also
    what the RPC boundary calls - has routed it."""
    if sec_type in ('STK', 'OPT'):
        if not listing:
            return REFUSED, ('SMART', '')
        route = one_route(listing, currency)                            # one rule, by every path
        return (route, listing), (route, listing)
    if sec_type == 'CASH':
        return REFUSED, ('IDEALPRO', listing)
    if sec_type in SMART_WHEN_BLANK:
        return REFUSED, ('SMART', listing)
    return REFUSED, ((listing, listing) if listing else REFUSED)        # a future, an index, crypto


def _class_of(cell):
    direct, routed = with_no_exchange(*cell)
    if direct == routed:
        return 'refused by all three' if direct == REFUSED else 'one venue'
    return 'refused at the chokepoint only' if direct == REFUSED else 'two venues'


ONE_VENUE = [cell for cell in NO_EXCHANGE_GRID if _class_of(cell) == 'one venue']
TWO_VENUES = [cell for cell in NO_EXCHANGE_GRID if _class_of(cell) == 'two venues']
REFUSED_AT_THE_CHOKEPOINT_ONLY = [cell for cell in NO_EXCHANGE_GRID if _class_of(cell) == 'refused at the chokepoint only']
REFUSED_BY_ALL_THREE = [cell for cell in NO_EXCHANGE_GRID if _class_of(cell) == 'refused by all three']
# A few contracts of each class, in that order, for what need not be repeated cell by cell.
A_FEW_OF_EACH_CLASS = [('STK', 'NYSE', 'USD'), ('OPT', 'SEHK', 'HKD'), ('ETF', 'NYSE', 'USD'), ('CASH', '', 'USD'),
                       ('FUT', 'CME', 'USD'), ('STK', '', ''), ('FUT', '', 'USD')]
# The one venue, by its two clauses.
SMART_BY_ALL_THREE = [cell for cell in ONE_VENUE if cell[1] in US_LISTING_VENUES or cell[2] == 'USD']
THE_LISTING_BY_ALL_THREE = [cell for cell in ONE_VENUE if cell not in SMART_BY_ALL_THREE]


def _cells(cells):
    return [pytest.param(*cell, id='-'.join(part or 'none' for part in cell)) for cell in cells]


# Kept out of the mutation oracle. The grid varies only what the routing rules read - code in executioner.py,
# trading_runtime.py and trader_service_api.py, none of it in the mutation scope - by the same sends the tests
# above make: of the 35 mutated functions it reaches (order_lifecycle, order_structure, ib_compat) none is
# reached through it alone, and ib_compat scores the same with it and without it. In the oracle it would only
# add its 19 s to the tests behind every surviving mutant of those modules.
not_in_the_mutation_oracle = pytest.mark.skipif(
    'MUTANT_UNDER_TEST' in os.environ, reason='routing rules outside the mutation scope; not under mutmut')


@not_in_the_mutation_oracle
class TestAContractWithNoExchange:
    """The region where the chokepoint and the resolver each decide - by one
    rule for a listed stock or option, by their own for everything else: the
    four classes of the module docstring, each read off the wire by all three
    paths."""

    def test_the_grid_falls_into_the_four_classes(self):
        classes = (ONE_VENUE, TWO_VENUES, REFUSED_AT_THE_CHOKEPOINT_ONLY, REFUSED_BY_ALL_THREE)
        assert len(NO_EXCHANGE_GRID) == len(set(NO_EXCHANGE_GRID)) == 276
        assert sorted(cell for cells in classes for cell in cells) == sorted(NO_EXCHANGE_GRID)
        assert [len(cells) for cells in classes] == [120, 0, 147, 9]
        # Over every security type against {no listing, NYSE, PINK, SEHK, CME} - the 180 contracts the
        # disagreement was measured on: 24 to one venue, none to two, 147 refused at the chokepoint only and
        # 9 refused by all three.
        measured = [cell for cell in NO_EXCHANGE_GRID if cell[1] in MEASURED_LISTINGS]
        assert len(measured) == 180
        assert [sum(cell in cells for cell in measured) for cells in classes] == [24, 0, 147, 9]
        assert (len(SMART_BY_ALL_THREE), len(THE_LISTING_BY_ALL_THREE)) == (96, 24)
        assert [[cell in cells for cells in classes].index(True) for cell in A_FEW_OF_EACH_CLASS] == [0, 0, 2, 2, 2, 2, 3]

    def test_decision_77_changed_the_venue_of_48_cells_and_nothing_else(self):
        # Old table against new, cell by cell, for the venue the chokepoint names by itself and the venue the
        # resolver (and with it the RPC boundary) names.
        at_the_chokepoint_only, at_the_resolver_only, elsewhere = [], [], []
        for cell in NO_EXCHANGE_GRID:
            (direct_was, routed_was), (direct, routed) = before_decision_77(*cell), with_no_exchange(*cell)
            if (direct_was, routed_was) == (direct, routed):
                continue
            (at_the_chokepoint_only if routed_was == routed else
             at_the_resolver_only if direct_was == direct else elsewhere).append(cell)
        assert elsewhere == []
        # set b: one of the six US venues the chokepoint's list lacked, not in US dollars - the chokepoint, handed
        # the record unrouted, sent it to that exchange; SMART now, as the other two always said
        assert len(at_the_chokepoint_only) == 24
        assert {(sec_type, currency) for sec_type, _, currency in at_the_chokepoint_only} == {
            ('STK', 'HKD'), ('STK', ''), ('OPT', 'HKD'), ('OPT', '')}
        assert {listing for _, listing, _ in at_the_chokepoint_only} == set(US_VENUES_THE_CHOKEPOINT_LACKED)
        assert all(before_decision_77(*cell)[0] == (cell[1], cell[1]) and with_no_exchange(*cell)[0] == ('SMART', cell[1])
                   for cell in at_the_chokepoint_only)
        # set c: any other listing, not in US dollars - the resolver and the RPC boundary said SMART; the
        # listing exchange now, as the chokepoint always said
        assert len(at_the_resolver_only) == 24 and sorted(at_the_resolver_only) == sorted(THE_LISTING_BY_ALL_THREE)
        assert {listing for _, listing, _ in at_the_resolver_only} == {'SEHK', 'ASX', 'LSEETF', 'TSE', 'CBOE', 'CME'}
        assert all(before_decision_77(*cell)[1] == ('SMART', cell[1]) and with_no_exchange(*cell)[1] == (cell[1], cell[1])
                   for cell in at_the_resolver_only)
        # ... and those 48 are the cells the two rules disagreed on
        assert sorted(at_the_chokepoint_only + at_the_resolver_only) == sorted(
            cell for cell in NO_EXCHANGE_GRID if len(set(before_decision_77(*cell))) == 2
            and REFUSED not in before_decision_77(*cell))

    @pytest.mark.parametrize('sec_type, listing, currency', _cells(A_FEW_OF_EACH_CLASS))
    def test_three_orders_through_one_trader_are_read_as_three_traders_would_be(self, sec_type, listing, currency):
        contract = _contract(sec_type, '', listing, currency)
        assert by_every_server_path(contract) == (
            at_the_chokepoint(contract), via_the_rpc_boundary(contract), via_the_resolver(contract))

    # ---- today's behaviour, class by class ----
    @pytest.mark.parametrize('sec_type, listing, currency', _cells(SMART_BY_ALL_THREE))
    def test_a_stock_or_an_option_on_one_of_the_fourteen_us_listing_venues_or_in_us_dollars_is_smart_by_all_three(
            self, sec_type, listing, currency):
        assert by_every_server_path(_contract(sec_type, '', listing, currency)) == (('SMART', listing),) * 3

    @pytest.mark.parametrize('sec_type, listing, currency', _cells(THE_LISTING_BY_ALL_THREE))
    def test_any_other_listed_stock_or_option_goes_to_its_listing_exchange_by_all_three(
            self, sec_type, listing, currency):
        assert by_every_server_path(_contract(sec_type, '', listing, currency)) == ((listing, listing),) * 3

    @pytest.mark.parametrize('sec_type, listing, currency', _cells(REFUSED_AT_THE_CHOKEPOINT_ONLY))
    def test_anything_else_the_resolver_can_route_is_refused_at_the_chokepoint_and_sent_by_the_other_two(
            self, sec_type, listing, currency):
        # Not two venues: one path writes nothing. Every order entry routes before the chokepoint, which is
        # the backstop for a record handed over unrouted - and routes a listed stock or option, nothing else.
        if sec_type == 'CASH':
            routed = ('IDEALPRO', listing)
        elif sec_type in SMART_WHEN_BLANK:              # ... a stock or an option with no listing among them
            routed = ('SMART', listing)
        else:
            routed = (listing, listing)                 # a future, an index, crypto: the venue it names
        assert by_every_server_path(_contract(sec_type, '', listing, currency)) == (REFUSED, routed, routed)

    @pytest.mark.parametrize('sec_type, listing, currency', _cells(REFUSED_BY_ALL_THREE))
    def test_a_future_an_index_or_crypto_that_names_no_venue_at_all_is_refused_by_all_three(
            self, sec_type, listing, currency):
        assert by_every_server_path(_contract(sec_type, '', listing, currency)) == (REFUSED,) * 3

    # ---- the property ----
    @pytest.mark.parametrize('sec_type, listing, currency', _cells(
        [cell for cell in NO_EXCHANGE_GRID if cell in ONE_VENUE or cell in TWO_VENUES]))
    def test_a_listed_stock_or_option_goes_to_one_venue_by_every_server_path(self, sec_type, listing, currency):
        # Every contract the chokepoint itself would send. Which venue that is, is ib_compat.blank_exchange_route's
        # to say (decision 77); that the three name the same one is the property.
        direct, rpc, resolver = by_every_server_path(_contract(sec_type, '', listing, currency))
        assert direct == rpc == resolver

    @pytest.mark.parametrize('sec_type, listing, currency', _cells(A_FEW_OF_EACH_CLASS))
    def test_the_sdk_hands_it_to_the_rpc_boundary_as_it_is(self, sec_type, listing, currency):
        # The fourth path adds nothing here: a Contract carries no list of valid exchanges for the SDK to go by.
        contract = _contract(sec_type, '', listing, currency)
        built = MMR._to_contract(contract)
        assert (built.exchange, built.primaryExchange, built.conId, built.currency, built.multiplier) == (
            '', listing, 100, currency, contract.multiplier)
        assert via_the_sdk(contract) == via_the_rpc_boundary(contract)
