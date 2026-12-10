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
    for it under the currency stated, or refused naming every candidate.

Generated rows keep what IB guarantees: a conId is one instrument, so every
row of a conId has that conId's security type, currency and multiplier.
(Which venue copy is kept when an instrument has NO home row is first-seen
order today - the function's documented fallback - and is not stated here.)
"""
from __future__ import annotations

import re

import pytest
from hypothesis import given, settings, strategies as st

from catalogue_harness import LIBRARY, Service, definition, details, sdk_for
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


@st.composite
def instruments(draw, min_size=1, max_size=5):
    """Distinct instruments, each described as IB would: one conId, one ticker, one security
    type, one currency, one multiplier, one listing venue (which IB may leave blank)."""
    con_ids = draw(st.lists(st.integers(min_value=1, max_value=10 ** 9), min_size=min_size, max_size=max_size,
                            unique=True))
    out = []
    for con_id in con_ids:
        sec_type, multiplier = draw(st.sampled_from(TYPES))
        home = draw(st.sampled_from(LISTING_VENUES))
        out.append(dict(con_id=con_id, symbol=draw(st.sampled_from(TICKERS)), sec_type=sec_type,
                        multiplier=multiplier, currency=draw(st.sampled_from(CURRENCIES)),
                        long_name=draw(st.sampled_from(NAMES)), home=home,
                        primary=draw(st.sampled_from([home, home, ''])),
                        venues=draw(st.lists(st.sampled_from(ROUTES), min_size=1, max_size=4))))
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
@given(answer=answers(), ticker=st.sampled_from(TICKERS), currency=st.sampled_from([''] + CURRENCIES))
def test_a_ticker_resolves_to_the_only_listing_or_is_refused_naming_every_candidate(
        empty_catalogue, answer, ticker, currency):
    """For ALL answers IB gives for a ticker (venue copies, several listings, one currency or
    several, any order) and ANY currency hint: with one stock conId under the hint the order
    contract is that conId; with several the refusal names every one of them; with none the
    request is refused. Never one of several."""
    market, specs = answer

    def ib(contract):                        # IB honours the ticker and the security type asked for
        return [details(**spec) for spec in specs
                if spec['symbol'] == contract.symbol and spec['sec_type'] == contract.secType]

    candidates = {i['con_id'] for i in market
                  if i['symbol'] == ticker and i['sec_type'] == 'STK' and currency in ('', i['currency'])}
    service = Service(empty_catalogue, ib=ib)
    sdk = sdk_for(service)
    try:
        contract = sdk._resolve_contract(ticker, currency=currency)
    except ValueError as refusal:
        assert len(candidates) != 1, f'{ticker} has one listing {candidates} and was refused: {refusal}'
        named = {int(n) for n in re.findall(r'\d+', str(refusal).partition('conIds')[2])}
        if len(candidates) > 1:
            assert named == candidates, f'the refusal names {named}, the candidates are {candidates}'
    else:
        assert candidates == {contract.conId}, (
            f'{ticker} resolved to conId {contract.conId}; the listings under the hint are {candidates}')
        assert type(contract.conId) is int
