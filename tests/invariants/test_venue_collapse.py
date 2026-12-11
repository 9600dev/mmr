"""Invariant of record: the venue collapse never merges two instruments and never drops one.

IB answers a ticker question with one row per VENUE an instrument trades on
(AAPL on NASDAQ, ARCA, BATS, ... - all one conId) and with one or more rows per
LISTING when a ticker has several (BHP in Sydney and New York; STM in Paris and
Milan, both in EUR). ``MMR._dedupe_venue_duplicates`` turns that answer into one
row per listing, and ``_resolve_contract`` then either has exactly one conId or
refuses naming the candidates.

The harm this spec forbids: two different instruments counted as "one listing"
(an order goes out for whichever came first, with no ambiguity reported), or a
listing lost from the answer. At a46ee8a a collapse keyed by ticker - or by
security type and currency alone, so that ANY two instruments of one type and
currency were one listing - passed every test: every dual listing in the suite
differed in currency.

Stated for ALL answers IB can give, in any order:

  * the collapse returns exactly one row per distinct conId: never two rows for
    one instrument, never one row for two, nothing invented;
  * which instruments come back does not depend on the order of the rows, and a
    home-listing row (exchange == primaryExchange) is the one kept whenever the
    instrument has one;
  * through the real resolver: a ticker is resolved to the ONLY conId IB lists
    for it under the security type, the exchange and the currency stated, or
    refused naming every candidate.

Generated rows keep what IB guarantees: a conId is one instrument, so every
row of a conId has that conId's security type, currency and multiplier.
(Which venue copy is kept when an instrument has NO home row is first-seen
order today - the function's documented fallback - and is not stated here.)

What the generator must make COMMON, because it is where "one of several" is
least visible: two conIds that share ticker, security type, currency AND
listing venue - a second line of a share, the contract months of a future,
the strikes of an option. Nothing but the conId tells them apart, and no
exchange or currency hint can. Drawn independently, that shape turned up in
about one example in 140: a resolver that counted listing venues instead of
conIds passed this file one run in three. Half the instruments are therefore
drawn as a sibling of an earlier one, the question is mostly about a ticker
IB lists, and the smallest such answer is pinned as a plain test at the end.
"""
from __future__ import annotations

import re

import pytest
from hypothesis import given, settings, strategies as st

from catalogue_harness import LIBRARY, STM_PARIS, STM_PARIS_LINE_2, Service, definition, details, sdk_for
from trader.data.universe import UniverseAccessor
from trader.sdk import MMR

_SETTINGS = settings(max_examples=300, deadline=None)

# Small alphabets on purpose: two conIds sharing a ticker AND a currency AND a name must be
# common, because that is the shape the suite never had.
TICKERS = ['STM', 'BHP', 'AAPL', '4391']
CURRENCIES = ['EUR', 'USD', 'AUD']
LISTING_VENUES = ['SBF', 'BVME', 'ASX', 'NYSE', 'NASDAQ', 'IBIS']
ROUTES = LISTING_VENUES + ['SMART', 'ARCA', 'BATS']
NAMES = ['', 'STMICROELECTRONICS NV']
TYPES = [('STK', ''), ('STK', ''), ('STK', ''), ('OPT', '100'), ('FUT', '50')]
# What siblings share: everything that says where and as what an instrument is listed.
LISTING = ('symbol', 'sec_type', 'multiplier', 'currency', 'home', 'primary')


@st.composite
def instruments(draw, min_size=1, max_size=5):
    """Distinct instruments, each described as IB would: one conId, one ticker, one security
    type, one currency, one multiplier, one listing venue (which IB may leave blank).

    An instrument after the first is, half the time, a SIBLING of one already drawn: another
    conId under the same ticker, security type, currency and listing venue. Its name and the
    venues IB lists it on are its own."""
    con_ids = draw(st.lists(st.integers(min_value=1, max_value=10 ** 9), min_size=min_size, max_size=max_size,
                            unique=True))
    out = []
    for con_id in con_ids:
        if out and draw(st.booleans()):
            sibling = draw(st.sampled_from(out))
            listing = {field: sibling[field] for field in LISTING}
        else:
            sec_type, multiplier = draw(st.sampled_from(TYPES))
            home = draw(st.sampled_from(LISTING_VENUES))
            listing = dict(symbol=draw(st.sampled_from(TICKERS)), sec_type=sec_type, multiplier=multiplier,
                           currency=draw(st.sampled_from(CURRENCIES)), home=home,
                           primary=draw(st.sampled_from([home, home, ''])))
        out.append(dict(con_id=con_id, long_name=draw(st.sampled_from(NAMES)),
                        venues=draw(st.lists(st.sampled_from(ROUTES), min_size=1, max_size=4)), **listing))
    return out


def row_specs(market):
    """One spec per (instrument, venue it is listed on in IB's answer)."""
    return [dict(con_id=i['con_id'], symbol=i['symbol'], exchange=venue, primary=i['primary'],
                 currency=i['currency'], sec_type=i['sec_type'], multiplier=i['multiplier'],
                 long_name=i['long_name'])
            for i in market for venue in i['venues']]


@st.composite
def answers(draw):
    """IB's answer: every venue row of every instrument, in an arbitrary order."""
    market = draw(instruments())
    return market, draw(st.permutations(row_specs(market)))


@st.composite
def questions(draw):
    """IB's answer and a question put to the resolver about it: a ticker (one IB lists, or
    any), the security type asked for (one that ticker has, or any), and an exchange and a
    currency hint (each: none, one an instrument of that ticker has, or any)."""
    market, specs = draw(answers())
    ticker = draw(st.one_of(st.sampled_from(sorted({i['symbol'] for i in market})), st.sampled_from(TICKERS)))
    listed = [i for i in market if i['symbol'] == ticker]
    its_types = [st.sampled_from(sorted({i['sec_type'] for i in listed}))] if listed else []
    its_listing_venues = sorted({i['primary'] for i in listed if i['primary']})
    its_venues = sorted({venue for i in listed for venue in i['venues']})
    its_currencies = [st.sampled_from(sorted({i['currency'] for i in listed}))] if listed else []
    sec_type = draw(st.one_of(its_types + [st.sampled_from([sec_type for sec_type, _ in TYPES])]))
    exchange = draw(st.one_of([st.just(''), st.just('')]
                              + [st.sampled_from(venues) for venues in (its_listing_venues, its_venues) if venues]
                              + [st.sampled_from(ROUTES)]))
    currency = draw(st.one_of([st.just('')] + its_currencies + [st.sampled_from(CURRENCIES)]))
    return market, specs, ticker, sec_type, exchange, currency


def on_exchange(spec, exchange) -> bool:
    """An exchange names the venue of a row or the listing venue of its instrument; none
    stated is satisfied by every row."""
    return exchange in ('', spec['exchange'], spec['primary'])


def is_home(row) -> bool:
    return row.exchange == row.primaryExchange


# ---------------------------------------------------------------------------
# The collapse itself
# ---------------------------------------------------------------------------

@_SETTINGS
@given(answers())
def test_exactly_one_row_per_instrument(answer):
    """Never two rows for one conId, never one row standing for two conIds, nothing invented:
    the conIds out are the conIds in, once each - whatever their tickers and currencies."""
    market, specs = answer
    rows = [definition(**spec) for spec in specs]
    collapsed = MMR._dedupe_venue_duplicates(rows)
    assert sorted(row.conId for row in collapsed) == sorted(i['con_id'] for i in market)
    assert all(any(kept is row for row in rows) for kept in collapsed), 'a row that IB did not return'


@_SETTINGS
@given(answers(), st.randoms(use_true_random=False))
def test_the_instruments_returned_do_not_depend_on_the_order_of_ibs_rows(answer, random):
    """Shuffle IB's rows: the same conIds come back, each instrument that has a home-listing
    row is represented by a home-listing row both times, and its identity never changes."""
    market, specs = answer
    rows = [definition(**spec) for spec in specs]
    shuffled = list(rows)
    random.shuffle(shuffled)
    first = {row.conId: row for row in MMR._dedupe_venue_duplicates(rows)}
    second = {row.conId: row for row in MMR._dedupe_venue_duplicates(shuffled)}
    assert set(first) == set(second) == {i['con_id'] for i in market}
    for instrument in market:
        a, b = first[instrument['con_id']], second[instrument['con_id']]
        assert (a.symbol, a.secType, a.currency, a.multiplier) == (b.symbol, b.secType, b.currency, b.multiplier)
        if instrument['primary'] and instrument['primary'] in instrument['venues']:
            assert is_home(a) and is_home(b), 'a venue copy was kept although the home listing was there'


@_SETTINGS
@given(answers())
def test_collapsing_twice_changes_nothing(answer):
    _, specs = answer
    once = MMR._dedupe_venue_duplicates([definition(**spec) for spec in specs])
    assert MMR._dedupe_venue_duplicates(list(once)) == once


def test_nothing_in_nothing_out():
    assert MMR._dedupe_venue_duplicates([]) == []


# ---------------------------------------------------------------------------
# Through the resolver: the only conId, or a refusal naming every candidate
# ---------------------------------------------------------------------------

@pytest.fixture(scope='module')
def empty_catalogue(tmp_path_factory):
    """A catalogue that holds nothing, so every ticker question goes to (scripted) IB."""
    return UniverseAccessor(str(tmp_path_factory.mktemp('venue_collapse') / 'catalogue.duckdb'), LIBRARY)


@settings(max_examples=150, deadline=None)
@given(question=questions())
def test_a_ticker_resolves_to_the_only_listing_or_is_refused_naming_every_candidate(empty_catalogue, question):
    """For ALL answers IB gives for a ticker (venue copies, several listings, siblings on one
    venue, one currency or several, any order), ANY security type asked for and ANY exchange
    or currency hint: with one conId of that type under the hints the order contract is that
    conId; with several the refusal names every one of them; with none the request is refused.
    Never one of several."""
    market, specs, ticker, sec_type, exchange, currency = question

    def ib(contract):                        # IB honours the ticker, the type and the exchange asked for;
        return [details(**spec) for spec in specs            # the currency is left to the resolver
                if spec['symbol'] == contract.symbol and spec['sec_type'] == contract.secType
                and on_exchange(spec, contract.exchange)]

    candidates = {spec['con_id'] for spec in specs
                  if spec['symbol'] == ticker and spec['sec_type'] == sec_type
                  and on_exchange(spec, exchange) and currency in ('', spec['currency'])}
    service = Service(empty_catalogue, ib=ib)
    sdk = sdk_for(service)
    try:
        contract = sdk._resolve_contract(ticker, sec_type=sec_type, exchange=exchange, currency=currency)
    except ValueError as refusal:
        assert len(candidates) != 1, f'{ticker} has one listing {candidates} and was refused: {refusal}'
        named = {int(n) for n in re.findall(r'\d+', str(refusal).partition('conIds')[2])}
        if len(candidates) > 1:
            assert named == candidates, f'the refusal names {named}, the candidates are {candidates}'
    else:
        assert candidates == {contract.conId}, (
            f'{ticker} ({sec_type}, exchange {exchange!r}, currency {currency!r}) resolved to conId '
            f'{contract.conId}; the listings under the hints are {candidates}')
        assert type(contract.conId) is int


# ---------------------------------------------------------------------------
# The counterexample, pinned: two instruments on ONE listing venue
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('hints', [{}, {'currency': 'EUR'}, {'exchange': 'SBF'},
                                   {'exchange': 'SBF', 'currency': 'EUR'}],
                         ids=['no hint', 'currency', 'exchange', 'exchange and currency'])
@pytest.mark.parametrize('listed_first', [1001, 1003])
def test_pinned_two_conids_on_one_listing_venue_are_refused_naming_both(empty_catalogue, listed_first, hints):
    """Two lines of one share: conIds 1001 and 1003, both `STM`, both EUR, both listed on SBF.
    A resolver that counted (listing venue, currency) pairs instead of conIds sent the order for
    whichever IB listed first. Every hint is satisfied by both, so no hint chooses: the request
    is refused naming both conIds, whichever comes first."""
    lines = [STM_PARIS, STM_PARIS_LINE_2] if listed_first == 1001 else [STM_PARIS_LINE_2, STM_PARIS]
    sdk = sdk_for(Service(empty_catalogue, ib=lambda contract: [details(**line) for line in lines]))
    assert sorted(row.conId for row in MMR._dedupe_venue_duplicates([definition(**line) for line in lines])) == [
        1001, 1003]
    with pytest.raises(ValueError, match='Ambiguous contract') as refused:
        sdk._resolve_contract('STM', **hints)
    assert {int(n) for n in re.findall(r'\d+', str(refused.value).partition('conIds')[2])} == {1001, 1003}
