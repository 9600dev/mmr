"""Invariants of record: the trading filter (denylist / allowlist rules).

The filter is the operator's instrument-level control: "never trade this
symbol", "never trade on that venue", "only these security types". It is
checked before every exposure-increasing order on both order paths.

  * VENUE. An order's ``exchange`` is where it is ROUTED (almost always a
    router: SMART). A venue rule is about where the instrument is LISTED. A
    contract whose listing venue is denied is refused under every routing, and
    with a venue allow-list only instruments listed on a listed venue pass.
  * DENY IS MONOTONE. Adding a deny rule never turns a refusal into an allow,
    and narrowing an allow-list never does either. A filter edit meant to
    restrict can only restrict.
  * A denied symbol is refused whatever else is true of the contract; an
    allow-list is exclusive; the denylist wins over the allowlist.
  * An empty filter allows everything, and a refusal always says why.
  * A filter survives the disk: what was saved is what loads.

Stated over generated contracts and generated filters, with the facts written
out here rather than imported from the implementation.

The last section is the part that does NOT hold today (BUG-27, xfail strict):
a contract that does not say what it is passes every deny rule.
"""

from __future__ import annotations

import asyncio
from dataclasses import replace

import pytest
from hypothesis import HealthCheck, assume, example, given, settings, strategies as st
from ib_async import Contract, Stock

from gate_harness import PATHS, gate_trader, place, placed, shut_down
from trader.trading.trading_filter import TradingFilter

_SETTINGS = settings(max_examples=300, deadline=None)

# Routing destinations. An order can be SENT to one; nothing is LISTED on one.
ROUTERS = ('SMART', 'IBKRATS', 'BEST')
VENUES = ('ASX', 'NASDAQ', 'NYSE', 'ARCA', 'TSEJ', 'SEHK', 'LSE', 'OTC')
SYMBOLS = ('AAPL', 'BHP', 'AUDIT', 'NKLA', '7203', 'BRK B')
SEC_TYPES = ('STK', 'OPT', 'FUT', 'WAR', 'CASH')
LOCATIONS = ('STK.US.MAJOR', 'STK.AU.ASX', 'STK.CA', 'STK.HK.SEHK')


def _any_case(values):
    """A name as someone might type it: the rules are case-insensitive."""
    return st.sampled_from(values).flatmap(
        lambda value: st.sampled_from([value, value.lower(), value.capitalize()]))


_venue = _any_case(VENUES)
_router = _any_case(ROUTERS)
_route = st.one_of(_router, _venue, st.just(''))            # the order's `exchange`
_listing = st.one_of(_venue, st.just(''))                   # the contract's `primaryExchange`
_symbol = _any_case(SYMBOLS)
_sec_type = st.one_of(_any_case(SEC_TYPES), st.just(''))
_location = st.one_of(_any_case(LOCATIONS), st.just(''))
_price = st.sampled_from([0.0, 0.5, 4.99, 5.0, 150.0])


def _names(pool, max_size=3):
    return st.lists(_any_case(pool), max_size=max_size, unique_by=str.upper)


_filter = st.builds(
    TradingFilter,
    denylist=_names(SYMBOLS), allowlist=_names(SYMBOLS),
    exchanges=_names(VENUES + ROUTERS), deny_exchanges=_names(VENUES + ROUTERS),
    sec_types=_names(SEC_TYPES), deny_sec_types=_names(SEC_TYPES),
    locations=_names(LOCATIONS), deny_locations=_names(LOCATIONS),
    min_price=st.sampled_from([0.0, 0.0, 5.0]),
)

_instrument = st.fixed_dictionaries(dict(
    symbol=_symbol, exchange=_route, sec_type=_sec_type, price=_price, location=_location,
    primary_exchange=_listing))


def _upper(names):
    return {name.upper() for name in names}


def _listing_venues(exchange, primary_exchange):
    """Where the instrument is listed, as far as the contract says: its
    primaryExchange, and its route when the route is itself a venue."""
    named = [value.upper() for value in (primary_exchange, exchange) if value]
    return {value for value in named if value not in ROUTERS}


# ---------------------------------------------------------------------------
# Venue rules are judged on the LISTING venue
# ---------------------------------------------------------------------------

@_SETTINGS
@example(venue='ASX', route='SMART', symbol='BHP', sec_type='STK')        # the 2026-11-14 incident
@example(venue='ARCA', route='ARCA', symbol='AAPL', sec_type='STK')
@given(venue=_venue, route=_route, symbol=_symbol, sec_type=_sec_type)
def test_a_denied_listing_venue_is_refused_under_every_routing(venue, route, symbol, sec_type):
    """Listed on a denied venue: refused whether the order is routed through a
    router, straight to that venue, to another venue, or names no route."""
    rule = TradingFilter(deny_exchanges=[venue])
    allowed, reason = rule.is_allowed(symbol, route, sec_type, primary_exchange=venue)
    assert allowed is False
    assert venue.upper() in reason


@_SETTINGS
@example(venue='ARCA', listing='NYSE')        # pinned: a real venue in the route is not dropped
@given(venue=_venue, listing=_listing)
def test_an_order_sent_straight_to_a_denied_venue_is_refused_whatever_its_listing(venue, listing):
    """The route IS a venue here: the instrument trades there, so the rule
    applies even when the contract also names another primary listing."""
    rule = TradingFilter(deny_exchanges=[venue])
    allowed, _ = rule.is_allowed('AAPL', venue, 'STK', primary_exchange=listing)
    assert allowed is False


@_SETTINGS
@given(allowed_venues=st.lists(_venue, min_size=1, max_size=3, unique_by=str.upper),
       route=_route, listing=_listing)
def test_with_a_venue_allow_list_only_instruments_listed_on_it_pass(allowed_venues, route, listing):
    """An ``exchanges`` allow-list admits exactly the contracts with a listing
    venue on it. A contract known only by a router is not on any venue list.
    (A contract that names no venue and no route is the blank-identity case,
    stated separately below.)"""
    assume(route or listing)
    rule = TradingFilter(exchanges=allowed_venues)
    allowed, reason = rule.is_allowed('AAPL', route, 'STK', primary_exchange=listing)
    on_the_list = bool(_listing_venues(route, listing) & _upper(allowed_venues))
    assert allowed is on_the_list
    assert (reason == '') is on_the_list


def test_a_contract_known_only_by_its_router_is_not_on_a_venue_allow_list():
    """Pinned: SMART with no primaryExchange, allow-list [NYSE]. The router is
    the only thing to judge, it is not NYSE, and the order is refused."""
    rule = TradingFilter(exchanges=['NYSE'])
    assert rule.is_allowed('SPY', 'SMART', 'STK', primary_exchange='') == (
        False, 'exchange SMART not in allowed exchanges')
    assert rule.is_allowed('SPY', 'SMART', 'STK', primary_exchange='NYSE') == (True, '')


@_SETTINGS
@given(route=_router, listing=_venue, denied=_names(VENUES))
def test_a_router_route_never_hides_or_invents_a_listing(route, listing, denied):
    """Routing through a router changes nothing about the verdict: it is the
    verdict of the listing venue alone."""
    rule = TradingFilter(deny_exchanges=denied)
    routed, _ = rule.is_allowed('AAPL', route, 'STK', primary_exchange=listing)
    direct, _ = rule.is_allowed('AAPL', listing, 'STK', primary_exchange=listing)
    assert routed is direct is (listing.upper() not in _upper(denied))


def test_the_venue_a_rule_judges_for_every_route_and_every_listing():
    """The whole table, not a sample: every route (each router, each venue,
    none) against every listing (each venue, none) against a rule naming each
    router and each venue in turn, as a deny rule and as an allow-list.

    What is judged is the listing venue(s) the contract names — its
    primaryExchange, and its route when the route is a venue. Only when it
    names no venue at all is the router judged, and when it names nothing the
    venue rules have nothing to judge."""
    routes = ROUTERS + VENUES + ('',)
    listings = VENUES + ('',)
    judged_a_router = judged_nothing = 0
    for route in routes:
        for listing in listings:
            judged = _listing_venues(route, listing) or ({route} if route else set())
            judged_a_router += judged <= set(ROUTERS) and bool(judged)
            judged_nothing += not judged
            for named in ROUTERS + VENUES:
                denied, _ = TradingFilter(deny_exchanges=[named]).is_allowed(
                    'AAPL', route, 'STK', primary_exchange=listing)
                assert denied is (named not in judged), (route, listing, 'deny', named)
                listed, _ = TradingFilter(exchanges=[named]).is_allowed(
                    'AAPL', route, 'STK', primary_exchange=listing)
                assert listed is (named in judged or not judged), (route, listing, 'allow', named)
    assert (judged_a_router, judged_nothing) == (len(ROUTERS), 1)


# ---------------------------------------------------------------------------
# Deny is monotone
# ---------------------------------------------------------------------------

_DENY_LISTS = {
    'denylist': SYMBOLS, 'deny_exchanges': VENUES + ROUTERS, 'deny_sec_types': SEC_TYPES,
    'deny_locations': LOCATIONS,
}
_ALLOW_LISTS = ('allowlist', 'exchanges', 'sec_types', 'locations')


@settings(max_examples=600, deadline=None)
@given(rule=_filter, instrument=_instrument, data=st.data())
def test_adding_a_deny_rule_never_turns_a_refusal_into_an_allow(rule, instrument, data):
    """For ALL filters, instruments and added deny entries (a symbol, a venue,
    a security type, a location, a higher price floor)."""
    which = data.draw(st.sampled_from(sorted(_DENY_LISTS) + ['min_price']))
    if which == 'min_price':
        stricter = replace(rule, min_price=rule.min_price + data.draw(st.sampled_from([0.01, 5.0, 1e6])))
    else:
        entry = data.draw(_any_case(_DENY_LISTS[which]))
        stricter = replace(rule, **{which: getattr(rule, which) + [entry]})
    before, _ = rule.is_allowed(**instrument)
    after, _ = stricter.is_allowed(**instrument)
    assert not (before is False and after is True)
    # ... and the entry does what it says for the thing it names.
    if which == 'denylist':
        assert stricter.is_allowed(**{**instrument, 'symbol': entry})[0] is False


@settings(max_examples=600, deadline=None)
@given(rule=_filter, instrument=_instrument, data=st.data())
def test_narrowing_an_allow_list_never_turns_a_refusal_into_an_allow(rule, instrument, data):
    """Removing an entry from an allow-list that stays non-empty. (Emptying one
    switches the rule off, which is the documented meaning of an empty list.)"""
    which = data.draw(st.sampled_from(_ALLOW_LISTS))
    entries = getattr(rule, which)
    assume(len(entries) >= 2)
    dropped = data.draw(st.sampled_from(entries))
    narrower = replace(rule, **{which: [entry for entry in entries if entry is not dropped]})
    before, _ = rule.is_allowed(**instrument)
    after, _ = narrower.is_allowed(**instrument)
    assert not (before is False and after is True)


# ---------------------------------------------------------------------------
# Symbols, security types, locations, price
# ---------------------------------------------------------------------------

@_SETTINGS
@given(rule=_filter, instrument=_instrument)
def test_a_denied_symbol_is_refused_whatever_else_is_true(rule, instrument):
    denied = replace(rule, denylist=rule.denylist + [instrument['symbol'].swapcase()])
    allowed, reason = denied.is_allowed(**instrument)
    assert allowed is False and reason


@_SETTINGS
@given(listed=st.lists(_symbol, min_size=1, max_size=3, unique_by=str.upper), symbol=_symbol,
       also_denied=st.booleans())
def test_a_symbol_allow_list_is_exclusive_and_the_denylist_wins(listed, symbol, also_denied):
    rule = TradingFilter(allowlist=listed, denylist=[symbol] if also_denied else [])
    allowed, reason = rule.is_allowed(symbol)
    assert allowed is (symbol.upper() in _upper(listed) and not also_denied)
    assert (reason == '') is allowed


@_SETTINGS
@given(sec_type=_any_case(SEC_TYPES), denied=_names(SEC_TYPES), listed=_names(SEC_TYPES))
def test_security_type_rules(sec_type, denied, listed):
    rule = TradingFilter(deny_sec_types=denied, sec_types=listed)
    allowed, _ = rule.is_allowed('AAPL', 'SMART', sec_type, primary_exchange='NASDAQ')
    expected = sec_type.upper() not in _upper(denied) and (not listed or sec_type.upper() in _upper(listed))
    assert allowed is expected


@_SETTINGS
@given(location=_any_case(LOCATIONS), denied=_names(LOCATIONS), listed=_names(LOCATIONS),
       price=st.sampled_from([0.0, 0.01, 4.99, 5.0, 5.01]), floor=st.sampled_from([0.0, 5.0]))
def test_location_and_price_floor_rules(location, denied, listed, price, floor):
    """The scanner's rules: a location deny / allow list, and a price floor
    that ignores an unknown (zero) price."""
    rule = TradingFilter(deny_locations=denied, locations=listed, min_price=floor)
    allowed, _ = rule.is_allowed('AAPL', location=location, price=price)
    location_ok = (location.upper() not in _upper(denied)
                   and (not listed or location.upper() in _upper(listed)))
    price_ok = not (price > 0 and floor > 0 and price < floor)
    assert allowed is (location_ok and price_ok)


# ---------------------------------------------------------------------------
# The whole filter
# ---------------------------------------------------------------------------

@_SETTINGS
@given(instrument=_instrument)
def test_an_empty_filter_allows_everything(instrument):
    assert TradingFilter().is_empty() is True
    assert TradingFilter().is_allowed(**instrument) == (True, '')


@_SETTINGS
@given(rule=_filter, instrument=_instrument)
def test_a_refusal_says_why_and_judging_changes_nothing(rule, instrument):
    before = rule.to_dict()
    allowed, reason = rule.is_allowed(**instrument)
    assert isinstance(allowed, bool)
    assert (reason == '') is allowed
    assert rule.to_dict() == before
    # Only a filter with a rule can refuse.
    assert not (rule.is_empty() and not allowed)
    # The verdict does not depend on how the names were typed.
    shouted = {key: (value.upper() if isinstance(value, str) else value) for key, value in instrument.items()}
    assert rule.is_allowed(**shouted)[0] is allowed


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(rule=_filter)
def test_a_saved_filter_loads_back_as_the_same_filter(tmp_path, rule):
    """A denylist must not lose an entry on its way through the YAML file."""
    path = str(tmp_path / 'filters.yaml')
    rule.save(path)
    assert TradingFilter.load(path) == rule


# ---------------------------------------------------------------------------
# BUG-27: a contract that does not say what it is passes every deny rule
# ---------------------------------------------------------------------------
#
# The owner's decision is still open: refuse a contract whose identity is blank
# whenever a rule of that kind is configured, or resolve symbol, security type
# and venue from the conId server-side. Either way the outcome below is the
# one that must hold, and it is stated where the rule belongs: at the order
# path (the scanners call the filter with only a ticker or only a location, so
# "blank means refuse" cannot live inside is_allowed).

_UNDESCRIBED = {
    # conId 100 is AUDIT, a NASDAQ-listed stock; each contract leaves one fact out.
    'no-symbol': (TradingFilter(denylist=['AUDIT']),
                  lambda: Contract(conId=100, secType='STK', exchange='SMART',
                                   primaryExchange='NASDAQ', currency='USD')),
    'no-security-type': (TradingFilter(deny_sec_types=['STK']),
                         lambda: Contract(conId=100, symbol='AUDIT', exchange='SMART',
                                          primaryExchange='NASDAQ', currency='USD')),
    'no-listing-venue': (TradingFilter(deny_exchanges=['NASDAQ']),
                         lambda: Stock('AUDIT', 'SMART', 'USD', conId=100)),
    # the review's reproduction: all three rules, a contract that is only a conId
    'only-a-conid': (TradingFilter(denylist=['AUDIT'], deny_sec_types=['STK'],
                                   deny_exchanges=['NASDAQ', 'NYSE']),
                     lambda: Contract(conId=100, exchange='SMART', currency='USD')),
}


@pytest.mark.xfail(strict=True, reason=(
    'BUG-27: the trading filter fails open on blank identity — a blank symbol is not on the '
    'denylist, a blank secType skips the type rules, and a router-only contract passes '
    'deny_exchanges; the server never re-reads those fields from the conId'))
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('case', list(_UNDESCRIBED))
def test_an_open_in_a_denied_instrument_is_refused_however_little_the_contract_says(path, case):
    """With a deny rule of some kind configured, an opening order whose
    contract leaves that kind blank never reaches the broker. IB identifies
    the instrument by conId; the instrument traded would be the denied one."""
    rule, undescribed = _UNDESCRIBED[case]
    trader, _ = gate_trader()
    trader.risk_gate.trading_filter = rule
    try:
        result = asyncio.run(place(trader, path, undescribed(), 'BUY', 10, limit=10.0))
    finally:
        shut_down(trader)
    assert not result.is_success()
    assert placed(trader) == []


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('case', list(_UNDESCRIBED))
def test_the_same_instrument_fully_described_is_refused_today(path, case):
    """The control for the xfail above: with the contract described, the very
    same rule refuses the very same order — the defect is the blank, not the
    rule."""
    rule, _ = _UNDESCRIBED[case]
    trader, _ = gate_trader()
    trader.risk_gate.trading_filter = rule
    described = Stock('AUDIT', 'SMART', 'USD', conId=100, primaryExchange='NASDAQ')
    try:
        result = asyncio.run(place(trader, path, described, 'BUY', 10, limit=10.0))
    finally:
        shut_down(trader)
    assert not result.is_success()
    assert placed(trader) == []
    assert 'trading filter' in result.error
