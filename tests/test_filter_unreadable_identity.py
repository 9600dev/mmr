"""A filter rule that cannot read the field it judges.

Owner decision 26, the interim refusal (fix unit D84, BUG-27): "refuse an
opening whose contract leaves blank a field a configured deny or allow rule
reads". ``TradingFilter.is_allowed`` judges what a contract SAYS about itself
and passes a rule over when its field is blank; IB trades the instrument the
conId names.

The rule is the pure ``trading_filter.unreadable_identity``; a filter asks it
with its own lists (``TradingFilter.unreadable``), and the gate asks the
filter first when it is told the order opens exposure
(``RiskGate.check_instrument(..., opening=True)``). Asked any other way - the
exit-path observations, the scanners - nothing changes.

Stated here over the whole table, with the facts written out rather than
imported: a symbol rule is ``denylist`` / ``allowlist``, a type rule is
``sec_types`` / ``deny_sec_types``, a venue rule is ``exchanges`` /
``deny_exchanges``; a router (SMART, IBKRATS, BEST) is where an order is sent
and never where an instrument is listed.
"""

from __future__ import annotations

import itertools

import pytest

from approve_pipeline_fakes import CATALOGUE, RecordingRpc, make_sdk, sent
from trader.trading.risk_gate import RiskGate, RiskGateResult, RiskLimits
from trader.trading.trading_filter import ReloadingTradingFilter, TradingFilter, unreadable_identity

ROUTERS = ('SMART', 'IBKRATS', 'BEST')
VENUES = ('NASDAQ', 'NYSE', 'ASX', 'IDEALPRO', 'CME')
LISTS = ('denylist', 'allowlist', 'exchanges', 'deny_exchanges', 'sec_types', 'deny_sec_types')
ENTRY = {'denylist': 'NKLA', 'allowlist': 'AUDIT', 'exchanges': 'NASDAQ', 'deny_exchanges': 'ASX',
         'sec_types': 'STK', 'deny_sec_types': 'WAR'}

NO_SYMBOL = 'the contract names no symbol and a symbol rule is configured - an opening cannot be judged'
NO_TYPE = ('the contract names no security type and a security type rule is configured - '
           'an opening cannot be judged')
NO_VENUE = 'the contract names no listing venue and a venue rule is configured - an opening cannot be judged'

SYMBOLS = ('', 'AUDIT', 'audit')
SEC_TYPES = ('', 'STK', 'opt')
ROUTES = ('',) + ROUTERS + ('smart', 'NASDAQ', 'nasdaq', 'ASX')
LISTINGS = ('', 'NASDAQ', 'asx', 'SMART', 'best')


def _is_a_venue(name: str) -> bool:
    return bool(name) and name.upper() not in ROUTERS


def _expected(configured, symbol, route, sec_type, listing):
    """The rule, from its sentence: the first kind (symbol, type, venue) that
    has a rule and whose field the contract leaves blank."""
    if (configured['denylist'] or configured['allowlist']) and not symbol:
        return NO_SYMBOL
    if (configured['sec_types'] or configured['deny_sec_types']) and not sec_type:
        return NO_TYPE
    if (configured['exchanges'] or configured['deny_exchanges']) and not (_is_a_venue(listing) or _is_a_venue(route)):
        return NO_VENUE
    return None


def _every_filter():
    for present in itertools.product((False, True), repeat=len(LISTS)):
        yield {name: ([ENTRY[name]] if there else []) for name, there in zip(LISTS, present)}


def test_the_whole_table():
    """Every combination of (each list empty or not) x (the symbol blank or
    not) x (the type blank or not) x (the route blank, a router, a venue) x
    (the listing blank, a venue, a router): 64 x 3 x 3 x 8 x 5 answers."""
    asked = reasons = 0
    for configured in _every_filter():
        rule = TradingFilter(**configured)
        for symbol, sec_type, route, listing in itertools.product(SYMBOLS, SEC_TYPES, ROUTES, LISTINGS):
            expected = _expected(configured, symbol, route, sec_type, listing)
            where = (configured, symbol, route, sec_type, listing)
            assert unreadable_identity(
                configured['denylist'], configured['allowlist'], configured['exchanges'],
                configured['deny_exchanges'], configured['sec_types'], configured['deny_sec_types'],
                symbol, route, sec_type, listing) == expected, where
            assert rule.unreadable(symbol, route, sec_type, primary_exchange=listing) == expected, where
            asked += 1
            reasons += expected is not None
    assert asked == 64 * 3 * 3 * 8 * 5
    assert 0 < reasons < asked


@pytest.mark.parametrize('symbol, route, sec_type, listing', [
    ('', '', '', ''), ('', 'SMART', '', ''), (None, None, None, None), ('', 'BEST', '', 'SMART')])
def test_with_no_rule_of_any_kind_nothing_is_unreadable(symbol, route, sec_type, listing):
    """An empty filter refuses nothing, as before; so does one that holds
    only the scanners' rules (locations, the price floor), which the order
    path does not judge."""
    for rule in (TradingFilter(), TradingFilter(locations=['STK.US.MAJOR'], deny_locations=['STK.CA'],
                                                min_price=5.0)):
        assert rule.unreadable(symbol, route, sec_type, primary_exchange=listing) is None
        gate = RiskGate(RiskLimits(), None)
        gate.trading_filter = rule
        assert gate.check_instrument(symbol or '', route or '', sec_type or '',
                                     primary_exchange=listing or '', opening=True) == RiskGateResult(approved=True)


def test_a_rule_of_one_kind_does_not_ask_for_the_fields_of_another():
    assert TradingFilter(denylist=['NKLA']).unreadable('AUDIT', '', '', '') is None
    assert TradingFilter(deny_sec_types=['WAR']).unreadable('', '', 'STK', '') is None
    assert TradingFilter(deny_exchanges=['ASX']).unreadable('', 'SMART', '', 'NASDAQ') is None


@pytest.mark.parametrize('route', ROUTERS + ('smart', 'Best', ''))
@pytest.mark.parametrize('listing', ['', 'SMART', 'ibkrats'])
@pytest.mark.parametrize('rule', [TradingFilter(deny_exchanges=['NASDAQ']), TradingFilter(exchanges=['NASDAQ']),
                                  TradingFilter(exchanges=['SMART', 'NASDAQ'])], ids=['deny', 'allow', 'allow-smart'])
def test_a_router_is_not_a_listing_venue(rule, route, listing):
    """Routed through a router (or nowhere) with no listing named - a router
    in ``primaryExchange`` names none either: the venue rule has nothing to
    read. Also when the allow-list itself holds the router."""
    assert rule.unreadable('AUDIT', route, 'STK', primary_exchange=listing) == NO_VENUE


@pytest.mark.parametrize('route, listing', [('SMART', 'NASDAQ'), ('NASDAQ', ''), ('nasdaq', ''), ('', 'ASX'),
                                            ('IDEALPRO', ''), ('SMART', 'asx'), ('ASX', 'SMART')])
def test_a_route_that_is_a_venue_or_a_listing_is_one(route, listing):
    assert TradingFilter(deny_exchanges=['NYSE']).unreadable('AUDIT', route, 'STK', primary_exchange=listing) is None


def test_it_is_a_reason_exactly_where_is_allowed_passes_the_rule_over():
    """Tied to the filter itself: where the rule says "unreadable", a deny
    rule of that kind naming EVERYTHING still allows the contract (the rule
    was passed over); where it says nothing, denying what the contract names
    refuses it."""
    every_symbol = [value.upper() for value in SYMBOLS if value]
    every_type = [value.upper() for value in SEC_TYPES if value]
    every_venue = list(VENUES)
    for symbol, sec_type, route, listing in itertools.product(SYMBOLS, SEC_TYPES, ROUTES, LISTINGS):
        described = dict(symbol=symbol, exchange=route, sec_type=sec_type, primary_exchange=listing)
        by_symbol, by_type, by_venue = (TradingFilter(denylist=every_symbol),
                                        TradingFilter(deny_sec_types=every_type),
                                        TradingFilter(deny_exchanges=every_venue))
        assert (by_symbol.unreadable(**described) is not None) is by_symbol.is_allowed(**described)[0], described
        assert (by_type.unreadable(**described) is not None) is by_type.is_allowed(**described)[0], described
        assert (by_venue.unreadable(**described) is not None) is by_venue.is_allowed(**described)[0], described


# ------------------------------------------------------------------------------------ the gate

def _gate(rule) -> RiskGate:
    gate = RiskGate(RiskLimits(), None)
    gate.trading_filter = rule
    return gate


# conId 100 is AUDIT, a NASDAQ stock; each row leaves one fact out (the spec's four cases).
UNDESCRIBED = {
    'no-symbol': (TradingFilter(denylist=['AUDIT']), ('', 'SMART', 'STK', 'NASDAQ'), NO_SYMBOL),
    'no-security-type': (TradingFilter(deny_sec_types=['STK']), ('AUDIT', 'SMART', '', 'NASDAQ'), NO_TYPE),
    'no-listing-venue': (TradingFilter(deny_exchanges=['NASDAQ']), ('AUDIT', 'SMART', 'STK', ''), NO_VENUE),
    'only-a-conid': (TradingFilter(denylist=['AUDIT'], deny_sec_types=['STK'], deny_exchanges=['NASDAQ', 'NYSE']),
                     ('', 'SMART', '', ''), NO_SYMBOL),
}


@pytest.mark.parametrize('case', list(UNDESCRIBED))
def test_asked_about_an_opening_the_gate_refuses_what_a_rule_cannot_read(case):
    rule, (symbol, route, sec_type, listing), reason = UNDESCRIBED[case]
    result = _gate(rule).check_instrument(
        symbol=symbol, exchange=route, sec_type=sec_type, primary_exchange=listing, opening=True)
    assert result == RiskGateResult(approved=False, reason=f'trading filter: {reason}')


@pytest.mark.parametrize('case', list(UNDESCRIBED))
def test_asked_as_the_exit_paths_ask_the_gate_says_what_it_said_before(case):
    """The call the two exit-path observations make (no ``opening``), and the
    same call with ``opening=False``: the filter is asked what it always was,
    and it passes the blank over."""
    rule, (symbol, route, sec_type, listing), _ = UNDESCRIBED[case]
    gate = _gate(rule)
    asked = dict(symbol=symbol, exchange=route, sec_type=sec_type, primary_exchange=listing)
    assert gate.check_instrument(**asked) == RiskGateResult(approved=True)
    assert gate.check_instrument(**asked, opening=False) == RiskGateResult(approved=True)


def test_a_described_contract_is_judged_by_the_rules_as_before_when_it_opens():
    gate = _gate(TradingFilter(denylist=['AUDIT'], deny_sec_types=['WAR'], deny_exchanges=['ASX']))
    assert gate.check_instrument('AUDIT', 'SMART', 'STK', primary_exchange='NASDAQ', opening=True) == (
        RiskGateResult(approved=False, reason='trading filter: AUDIT is on the denylist'))
    assert gate.check_instrument('BHP', 'SMART', 'STK', primary_exchange='ASX', opening=True) == (
        RiskGateResult(approved=False, reason='trading filter: exchange ASX is denied'))
    assert gate.check_instrument('KITE', 'TSEJ', 'STK', opening=True) == RiskGateResult(approved=True)


def test_a_gate_with_no_filter_asks_nothing():
    gate = _gate(None)
    assert gate.check_instrument('', '', '', primary_exchange='', opening=True) == RiskGateResult(approved=True)


def test_the_reloading_filter_reads_through_and_follows_the_file(tmp_path):
    """trader_service holds a ``ReloadingTradingFilter``: the rule is asked of
    the filter on disk NOW - a rule saved mid-session makes a blank field
    unreadable at the next order, and removing it ends that."""
    path = tmp_path / 'trading_filters.yaml'
    TradingFilter().save(str(path))
    gate = _gate(ReloadingTradingFilter(str(path)))
    bare = dict(symbol='', exchange='SMART', sec_type='', primary_exchange='')
    assert gate.check_instrument(**bare, opening=True).approved is True

    TradingFilter(deny_exchanges=['ASX'], min_price=1.0).save(str(path))
    assert gate.trading_filter.unreadable(**bare) == NO_VENUE
    assert gate.check_instrument(**bare, opening=True) == RiskGateResult(
        approved=False, reason=f'trading filter: {NO_VENUE}')
    assert gate.check_instrument(**bare).approved is True

    TradingFilter(min_price=1.0).save(str(path))
    assert gate.check_instrument(**bare, opening=True).approved is True


# ----------------------------------------------------------- the contracts the SDK itself sends

EVERY_KIND = TradingFilter(denylist=['NKLA'], sec_types=['STK', 'OPT', 'FUT'], exchanges=['NASDAQ', 'NYSE', 'ASX',
                                                                                         'TSE', 'CME'])


@pytest.mark.parametrize('instrument', [one for one in CATALOGUE if one.sec_type != 'OPT'], ids=[
    f'{one.symbol}:{one.sec_type}:{one.hints["exchange"] or "SMART"}' for one in CATALOGUE if one.sec_type != 'OPT'])
def test_an_order_the_sdk_builds_for_a_listed_instrument_is_readable_under_every_kind_of_rule(
        tmp_duckdb_path, instrument):
    """The brief's claim, shown where it holds: a stock (US routed SMART, a
    home listing, an ASX and a Toronto line) and a future, resolved from the
    catalogue by ``MMR.approve``, leave the SDK naming symbol, security type
    and a listing venue - a symbol rule, a type rule and a venue allow-list
    can all read them."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, 'BUY', quantity=3.0, **instrument.hints)
    assert sdk.approve(proposal_id).is_success()
    (request,) = sent(rpc)
    contract = request['contract']
    assert EVERY_KIND.unreadable(contract.symbol, contract.exchange or '', contract.secType or '',
                                 primary_exchange=contract.primaryExchange or '') is None
    assert EVERY_KIND.is_allowed(contract.symbol, contract.exchange or '', contract.secType or '',
                                 primary_exchange=contract.primaryExchange or '') == (True, '')


def test_an_option_the_sdk_builds_names_no_listing_venue(tmp_duckdb_path):
    """...and where it does NOT hold. An option's catalogue row is routed
    SMART and has no primaryExchange (IB reports none for an option), and the
    contract ``MMR.approve`` sends says what the row says
    (``MMR._resolve_option_contract`` copies the two fields the same way).
    Under a venue rule such a contract names no listing venue: the rule
    cannot read it.

    ``is_allowed`` judges the router for it: a deny-only venue rule passes
    it, an allow-list without SMART refuses it ('exchange SMART not in allowed
    exchanges') and one with SMART admits it."""
    option = next(one for one in CATALOGUE if one.sec_type == 'OPT')
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose(option.symbol, 'BUY', quantity=3.0, **option.hints)
    assert sdk.approve(proposal_id).is_success()
    (request,) = sent(rpc)
    contract = request['contract']
    assert (contract.conId, contract.secType, contract.exchange, contract.primaryExchange) == (
        option.con_id, 'OPT', 'SMART', '')
    described = dict(symbol=contract.symbol, exchange=contract.exchange, sec_type=contract.secType,
                     primary_exchange=contract.primaryExchange)
    for rule, judged in ((TradingFilter(deny_exchanges=['ASX']), (True, '')),
                         (TradingFilter(exchanges=['SMART', 'NASDAQ']), (True, '')),
                         (TradingFilter(exchanges=['NASDAQ']), (False, 'exchange SMART not in allowed exchanges'))):
        assert rule.unreadable(**described) == NO_VENUE
        assert rule.is_allowed(**described) == judged
    assert TradingFilter(denylist=['NKLA'], deny_sec_types=['WAR']).unreadable(**described) is None
