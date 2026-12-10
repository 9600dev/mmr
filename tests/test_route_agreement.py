"""One contract, one route - whichever path the order takes.

Where an order is SENT is decided from the contract's ``exchange`` /
``primaryExchange`` / ``secType`` / ``currency`` in four places - the
server-side resolver, the RPC boundary, the placement chokepoint and the SDK -
each with its own rule, from three lists of US venues (one written out twice):

* ``ib_compat.is_inventory_listing_route`` - the shape IB reports a held US
  stock in (its listing exchange as the route), over 14 venues; the three
  server-side places all ask it;
* ``Trader.routable_contract`` - the server-side resolver (emergency close,
  and what the RPC boundary calls);
* ``trader_service_api._routed`` - the RPC boundary, in front of every order
  and quote entry;
* the placement chokepoint - its own rule for a blank exchange, over 8 venues;
* the SDK - a third list of 8, once in ``MMR._to_contract`` (a contract or a
  row that came back from the server) and once in ``MMR._resolve_contract``
  (a symbol resolved for buy / sell / approve).

A wrong route is an exit rejected (321) after its protection was cancelled, or
an order sent to one exchange around SMART. This file pins each rule against
a written-out table, checks on the WIRE (real chokepoint, real ``IB``) that
every path sends a US stock through SMART with its listing named, and states
the property the four should satisfy together: the same instrument goes to
the same venue.

A contract that names an exchange satisfies it (a generated property). A
contract that names NONE is where the three server-side rules are three
different pieces of code, and today it falls into four classes, each pinned
cell by cell over security type x listing x currency
(``TestAContractWithNoExchange``):

* ONE VENUE. A stock or an option (``STK`` / ``OPT``) listed on one of the
  chokepoint's eight US venues, whatever its currency, or in US dollars,
  whatever its listing: SMART with the listing named, by every path.
* TWO VENUES - the disagreement, a strict xfail per cell
  (``ROUTING_DISAGREEMENT``), pending one shared ``route(contract)``. A stock
  or an option, alike, whose listing is NOT one of the chokepoint's eight and
  whose currency is not USD: the chokepoint sends it to its listing exchange,
  the resolver and the RPC boundary through SMART. That is a foreign listing
  (SEHK / HKD), and it is also the six US listing venues ``ib_compat`` knows
  and the chokepoint's own list lacks (NYSENAT, PSX, BEX, CHX, PINK,
  OTCLNKECN) whenever the currency is blank or not USD.
* REFUSED AT THE CHOKEPOINT, ROUTED BY THE OTHER TWO. Everything else the
  resolver can route: any other security type (ETF, WAR, CFD, BOND, FUND and
  a blank type through SMART, CASH through IDEALPRO, a FUT / IND / CRYPTO
  that names a listing to that exchange) and a stock or an option with no
  listing (SMART). Left OUT of the agreement statement, by name: it is not a
  venue disagreement - no order leaves for two venues. The order entries of
  the RPC API and the emergency close route before the chokepoint, which
  refuses what its own rule cannot route before a frame is written. It is
  asserted as today's behaviour instead, because one shared
  ``route(contract)`` will change it.
* REFUSED BY ALL THREE. A future, an index or crypto with neither an exchange
  nor a listing.
"""
import asyncio
import copy
import os
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st
from ib_async import Contract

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
# The US venues the chokepoint's blank-exchange rule and the SDK each name themselves.
CHOKEPOINT_US_VENUES = ('NYSE', 'NASDAQ', 'AMEX', 'ARCA', 'BATS', 'IEX', 'ISLAND', 'NYSEARCA')
# ... and the six of the fourteen that the chokepoint's own list does not hold.
US_VENUES_THE_CHOKEPOINT_LACKS = ('NYSENAT', 'PSX', 'BEX', 'CHX', 'PINK', 'OTCLNKECN')
SDK_US_ROUTES = ('SMART', 'NYSE', 'NASDAQ', 'AMEX', 'ARCA', 'BATS', 'IEX', 'ISLAND')
NON_US_VENUES = ('ASX', 'SEHK', 'LSE', 'LSEETF', 'TSE', 'TSEJ', 'IBIS', 'AEB', 'SBF', 'SWX', 'VENTURE')
OTHER_ROUTES = ('SMART', 'IDEALPRO', 'CME', 'CBOE', 'NYMEX', 'PAXOS')
SEC_TYPES = ('STK', 'ETF', 'OPT', 'FUT', 'CASH', 'WAR', 'CFD', 'BOND', 'FUND', 'IND', 'CRYPTO', '')
CURRENCIES = ('USD', 'AUD', 'HKD', 'CAD', 'EUR', 'GBP', 'JPY', '')
# What routable_contract routes SMART when the contract names no exchange at all.
SMART_WHEN_BLANK = ('STK', 'ETF', 'OPT', 'WAR', 'CFD', 'BOND', 'FUND', '')

ROUTING_DISAGREEMENT = (
    'routing disagreement (G68): a stock or an option that names no exchange, is listed on a venue the chokepoint '
    'does not name (anything but its eight US venues) and is not in US dollars goes to its listing exchange from '
    'the chokepoint and through SMART from Trader.routable_contract and the RPC boundary')


def _contract(sec_type='STK', exchange='', primary='', currency='USD', **more):
    fields = dict(secType=sec_type, conId=100, symbol='AUDIT', exchange=exchange, primaryExchange=primary,
                  currency=currency, localSymbol='AUDIT', tradingClass='NMS')
    fields.update(more)
    return Contract(**fields)


def _identity(contract):
    return (contract.conId, contract.symbol, contract.secType, contract.currency,
            contract.localSymbol, contract.tradingClass, contract.multiplier)


REFUSED = 'REFUSED'


async def _send_each(tmp, contracts):
    """Hand each of ``contracts`` to the real chokepoint of one trader, as an
    exit of 10 of the 100 shares it holds, and read the socket after each."""
    trader, ib, gateway = trader_on_real_ib(tmp, held=100)
    gateway.acknowledge_orders('Submitted')
    outcomes = []
    try:
        for contract in contracts:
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
            assert (request.contract.conId, request.contract.symbol, request.contract.secType,
                    request.contract.currency) == (contract.conId, contract.symbol, contract.secType, contract.currency)
            outcomes.append((request.contract.exchange, request.contract.primaryExch))
            await asyncio.sleep(0)          # the gateway takes the order before the next one is handed over
        return outcomes
    finally:
        close_trader(trader)


def at_the_chokepoint(contract):
    """``(exchange, primaryExchange)`` on the wire when the real chokepoint is
    handed ``contract`` for an exit, or ``REFUSED`` (and nothing written)."""
    with tempfile.TemporaryDirectory() as tmp:
        return asyncio.run(_send_each(Path(tmp), [copy.copy(contract)]))[0]


def via_the_rpc_boundary(contract):
    return at_the_chokepoint(_routed(Trader, copy.copy(contract)))


def via_the_resolver(contract):
    return at_the_chokepoint(Trader.routable_contract(contract))


def via_the_sdk(contract):
    return via_the_rpc_boundary(MMR._to_contract(contract))


def by_every_server_path(contract):
    """``(at_the_chokepoint, via_the_rpc_boundary, via_the_resolver)`` of one
    contract, the three orders handed to one trader instead of three."""
    with tempfile.TemporaryDirectory() as tmp:
        return tuple(asyncio.run(_send_each(Path(tmp), [
            copy.copy(contract), copy.copy(_routed(Trader, copy.copy(contract))), Trader.routable_contract(contract)])))


# ---------------------------------------------------------------------------
# The listing-route shape
# ---------------------------------------------------------------------------

class TestTheListingVenueTable:
    def test_the_table_above_is_the_one_the_code_holds(self):
        assert set(US_LISTING_VENUES) == ib_compat.US_LISTING_VENUES
        assert len(US_LISTING_VENUES) == len(set(US_LISTING_VENUES)) == 14

    def test_the_chokepoints_eight_and_the_six_it_lacks_are_the_fourteen(self):
        assert sorted(CHOKEPOINT_US_VENUES + US_VENUES_THE_CHOKEPOINT_LACKS) == sorted(US_LISTING_VENUES)
        assert (len(CHOKEPOINT_US_VENUES), len(US_VENUES_THE_CHOKEPOINT_LACKS)) == (8, 6)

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


class TestTheListingLookup:
    """A new position's definition is asked for by conId ALONE: asked with the
    record's own exchange, IB answers with the direct listing, and everything
    read from the stored definition would leave SMART."""

    @pytest.mark.parametrize('con_id', [1, 100, 61319701])
    def test_it_names_the_instrument_and_no_route(self, con_id):
        from types import SimpleNamespace
        for record in (_contract('STK', 'NYSE', 'NYSE', conId=con_id), SimpleNamespace(conId=con_id, exchange='ASX')):
            lookup = ib_compat.listing_lookup(record)
            assert lookup == Contract(conId=con_id)
            assert (lookup.exchange, lookup.primaryExchange, lookup.symbol, lookup.currency) == ('', '', '', '')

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

_VENUE = st.sampled_from(US_LISTING_VENUES + NON_US_VENUES + OTHER_ROUTES)
_ANY_CONTRACT = st.builds(
    _contract, sec_type=st.sampled_from(SEC_TYPES), exchange=st.one_of(st.just(''), _VENUE),
    primary=st.one_of(st.just(''), _VENUE), currency=st.sampled_from(CURRENCIES))


class TestTheResolver:
    @pytest.mark.parametrize('sec_type', SEC_TYPES)
    @pytest.mark.parametrize('primary, currency', [('NYSE', 'USD'), ('SEHK', 'HKD'), ('LSEETF', 'USD'), ('', 'USD'), ('', '')])
    def test_a_contract_with_no_exchange(self, sec_type, primary, currency):
        routed = Trader.routable_contract(_contract(sec_type, '', primary, currency))
        if sec_type == 'CASH':
            expected = 'IDEALPRO'
        elif sec_type in SMART_WHEN_BLANK:
            expected = 'SMART'                    # whatever the listing or the currency
        else:
            expected = primary                    # a future, an index, crypto: its own venue, or still none
        assert (routed.exchange, routed.primaryExchange) == (expected, primary)

    def test_lower_case_security_types_are_read(self):
        assert Trader.routable_contract(_contract('cash', '', '', 'USD')).exchange == 'IDEALPRO'
        assert Trader.routable_contract(_contract('opt', '', 'CBOE', 'USD')).exchange == 'SMART'

    @settings(max_examples=300, deadline=None)
    @given(contract=_ANY_CONTRACT)
    def test_it_changes_the_route_and_nothing_else_and_only_once(self, contract):
        before = copy.copy(contract)
        routed = Trader.routable_contract(contract)
        assert contract == before and routed is not contract            # the caller's record is not touched
        assert _identity(routed) == _identity(contract)                 # the instrument is the same instrument
        again = Trader.routable_contract(routed)
        assert (again.exchange, again.primaryExchange) == (routed.exchange, routed.primaryExchange)
        if contract.exchange and contract.primaryExchange and contract.exchange != contract.primaryExchange:
            assert routed == contract                                   # two venues named: left as stated
        if contract.exchange and not is_inventory_listing_route(contract):
            assert routed == contract                                   # already a route: left alone
        if contract.secType in ('STK', 'ETF'):
            assert routed.exchange, 'a stock left the resolver with no exchange'
        if is_inventory_listing_route(contract):
            assert (routed.exchange, routed.primaryExchange) == ('SMART', contract.exchange)


# ---------------------------------------------------------------------------
# The RPC boundary
# ---------------------------------------------------------------------------

class TestTheRpcBoundary:
    @settings(max_examples=300, deadline=None)
    @given(contract=_ANY_CONTRACT)
    def test_it_reroutes_a_blank_exchange_or_a_listing_route_and_returns_anything_else_itself(self, contract):
        before = copy.copy(contract)
        routed = _routed(Trader, contract)
        assert contract == before
        if contract.exchange and not is_inventory_listing_route(contract):
            assert routed is contract
        else:
            assert routed is not contract and routed == Trader.routable_contract(contract)

    def test_what_is_not_a_contract_passes_through(self):
        as_dict = {'conId': 100, 'exchange': ''}
        assert _routed(Trader, as_dict) is as_dict and _routed(Trader, None) is None

    # Every ORDER entry of the RPC API, on the wire. (The only pin of these
    # was a check that the text `_routed(self.trader` occurs in their source.)
    @pytest.mark.parametrize('shape', ['blank exchange', 'inventory record', 'home listing'])
    @pytest.mark.parametrize('entry', ['place_standalone_order', 'place_expressive_order', 'place_order_simple', 'resize_position'])
    @pytest.mark.asyncio
    async def test_every_order_entry_sends_a_held_us_stock_through_smart(self, tmp_path, entry, shape):
        contract = {'blank exchange': _contract('STK', '', 'NYSE'), 'inventory record': _contract('STK', 'NYSE', ''),
                    'home listing': _contract('STK', 'NYSE', 'NYSE')}[shape]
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
            assert (request.contract.exchange, request.contract.primaryExch, request.contract.conId) == ('SMART', 'NYSE', 100)
        finally:
            close_trader(trader)


# ---------------------------------------------------------------------------
# The chokepoint (on the wire)
# ---------------------------------------------------------------------------

class TestTheChokepoint:
    @pytest.mark.parametrize('venue', US_LISTING_VENUES)
    def test_a_listing_route_leaves_through_smart_with_the_listing_named(self, venue):
        assert at_the_chokepoint(_contract('STK', venue, '')) == ('SMART', venue)

    # A stock and an option alike, in each of the four rules for a contract with no exchange.
    @pytest.mark.parametrize('venue', CHOKEPOINT_US_VENUES)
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

    @pytest.mark.parametrize('venue', US_VENUES_THE_CHOKEPOINT_LACKS)
    @pytest.mark.parametrize('currency', ['CAD', ''])
    @pytest.mark.parametrize('sec_type', ['STK', 'OPT'])
    def test_no_exchange_and_a_us_venue_its_own_list_lacks_goes_to_that_exchange_too(self, sec_type, venue, currency):
        # Its list is eight venues, not the fourteen of `is_inventory_listing_route`: the other six are
        # "foreign" to this rule, and only the US-dollar clause sends them through SMART.
        assert at_the_chokepoint(_contract(sec_type, '', venue, currency)) == (venue, venue)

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


def _resolved(exchange, primary='', valid='', sec_type='STK', currency='USD'):
    """What ``MMR._resolve_contract`` - the resolver behind buy / sell / approve -
    builds from the one definition a symbol resolved to."""
    definition = SimpleNamespace(conId=100, symbol='AUDIT', secType=sec_type, exchange=exchange,
                                 primaryExchange=primary, currency=currency, multiplier='', validExchanges=valid)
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


def with_no_exchange(sec_type, listing, currency):
    """TODAY's table for a contract that names no exchange: what the chokepoint
    does with it as it is, and what it sends once the resolver - which is also
    what the RPC boundary calls - has routed it."""
    if sec_type in ('STK', 'OPT'):
        if not listing:
            return REFUSED, ('SMART', '')
        if listing in CHOKEPOINT_US_VENUES or currency == 'USD':
            return ('SMART', listing), ('SMART', listing)
        return (listing, listing), ('SMART', listing)                   # the disagreement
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


def _cells(cells, disagreeing=()):
    disagreement = pytest.mark.xfail(strict=True, raises=AssertionError, reason=ROUTING_DISAGREEMENT)
    return [pytest.param(*cell, id='-'.join(part or 'none' for part in cell),
                         marks=[disagreement] if cell in disagreeing else []) for cell in cells]


# Kept out of the mutation oracle. The grid varies only what the routing rules read - code in executioner.py,
# trading_runtime.py and trader_service_api.py, none of it in the mutation scope - by the same sends the tests
# above make: of the 35 mutated functions it reaches (order_lifecycle, order_structure, ib_compat) none is
# reached through it alone, and ib_compat scores the same with it and without it. In the oracle it would only
# add its 19 s to the tests behind every surviving mutant of those modules.
not_in_the_mutation_oracle = pytest.mark.skipif(
    'MUTANT_UNDER_TEST' in os.environ, reason='routing rules outside the mutation scope; not under mutmut')


@not_in_the_mutation_oracle
class TestAContractWithNoExchange:
    """The one region where the chokepoint, the RPC boundary and the resolver
    decide with different code: the four classes of the module docstring, each
    read off the wire by all three paths."""

    def test_the_grid_falls_into_the_four_classes(self):
        classes = (ONE_VENUE, TWO_VENUES, REFUSED_AT_THE_CHOKEPOINT_ONLY, REFUSED_BY_ALL_THREE)
        assert len(NO_EXCHANGE_GRID) == len(set(NO_EXCHANGE_GRID)) == 276
        assert sorted(cell for cells in classes for cell in cells) == sorted(NO_EXCHANGE_GRID)
        assert [len(cells) for cells in classes] == [72, 48, 147, 9]
        # Over every security type against {no listing, NYSE, PINK, SEHK, CME} - the 180 contracts the
        # disagreement was measured on: 12 to one venue, 12 to two, 147 refused at the chokepoint only and
        # 9 refused by all three.
        measured = [cell for cell in NO_EXCHANGE_GRID if cell[1] in MEASURED_LISTINGS]
        assert len(measured) == 180
        assert [sum(cell in cells for cell in measured) for cells in classes] == [12, 12, 147, 9]
        # The disagreement is a stock's and an option's alike, on every listing the chokepoint does not name -
        # six of them US listing venues - whenever the currency is not USD.
        assert {sec_type for sec_type, _, _ in TWO_VENUES} == {'STK', 'OPT'}
        assert {listing for _, listing, _ in TWO_VENUES} == set(US_VENUES_THE_CHOKEPOINT_LACKS) | {
            'SEHK', 'ASX', 'LSEETF', 'TSE', 'CBOE', 'CME'}
        assert {currency for _, _, currency in TWO_VENUES} == {'HKD', ''}
        assert [[cell in cells for cells in classes].index(True) for cell in A_FEW_OF_EACH_CLASS] == [0, 1, 2, 2, 2, 2, 3]

    @pytest.mark.parametrize('sec_type, listing, currency', _cells(A_FEW_OF_EACH_CLASS))
    def test_three_orders_through_one_trader_are_read_as_three_traders_would_be(self, sec_type, listing, currency):
        contract = _contract(sec_type, '', listing, currency)
        assert by_every_server_path(contract) == (
            at_the_chokepoint(contract), via_the_rpc_boundary(contract), via_the_resolver(contract))

    # ---- today's behaviour, class by class ----
    @pytest.mark.parametrize('sec_type, listing, currency', _cells(ONE_VENUE))
    def test_a_stock_or_an_option_on_one_of_the_chokepoints_eight_venues_or_in_us_dollars_is_smart_by_all_three(
            self, sec_type, listing, currency):
        assert by_every_server_path(_contract(sec_type, '', listing, currency)) == (('SMART', listing),) * 3

    @pytest.mark.parametrize('sec_type, listing, currency', _cells(TWO_VENUES))
    def test_any_other_listed_stock_or_option_goes_to_its_listing_exchange_from_the_chokepoint_and_smart_from_the_other_two(
            self, sec_type, listing, currency):
        assert by_every_server_path(_contract(sec_type, '', listing, currency)) == (
            (listing, listing), ('SMART', listing), ('SMART', listing))

    @pytest.mark.parametrize('sec_type, listing, currency', _cells(REFUSED_AT_THE_CHOKEPOINT_ONLY))
    def test_anything_else_the_resolver_can_route_is_refused_at_the_chokepoint_and_sent_by_the_other_two(
            self, sec_type, listing, currency):
        # Not two venues: one path writes nothing. Every order entry routes before the chokepoint, whose own
        # rule is the backstop for a record handed over unrouted - and that rule knows a listed stock or option.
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
        [cell for cell in NO_EXCHANGE_GRID if cell in ONE_VENUE or cell in TWO_VENUES], disagreeing=TWO_VENUES))
    def test_a_listed_stock_or_option_goes_to_one_venue_by_every_server_path(self, sec_type, listing, currency):
        # Every contract the chokepoint itself would send. Which venue is right where the rules part ways is
        # for the shared route(contract) to say; that the three name the same one is the property.
        direct, rpc, resolver = by_every_server_path(_contract(sec_type, '', listing, currency))
        assert direct == rpc == resolver

    @pytest.mark.parametrize('sec_type, listing, currency', _cells(A_FEW_OF_EACH_CLASS))
    def test_the_sdk_hands_it_to_the_rpc_boundary_as_it_is(self, sec_type, listing, currency):
        # The fourth path adds nothing here: a Contract carries no list of valid exchanges for the SDK to go by.
        contract = _contract(sec_type, '', listing, currency)
        built = MMR._to_contract(contract)
        assert (built.exchange, built.primaryExchange, built.conId, built.currency) == ('', listing, 100, currency)
        assert via_the_sdk(contract) == via_the_rpc_boundary(contract)
