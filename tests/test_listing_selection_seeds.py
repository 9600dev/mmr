"""Choosing among listings: one conId or a refusal (G102, G118).

A ticker can have several listings (BHP in Sydney and as an ADR in New York;
STM in Paris and Milan, both in EUR). An order must be for the ONE listing the
caller named, or refused naming the candidates - never one of several picked
by row order. At bb94882 the refusal was pinned against a mock that returned two
rows: the real service answering a ticker with its first row only, a collapse
keyed by ticker, and two conjuncts of the listing predicate ('the conId is a
positive int', 'the security type is the one asked for') could each be changed
without a failing test.

Everything here goes through the real SDK, the real ``TraderServiceApi`` /
``Trader.resolve_symbol`` / ``resolve_contract`` and a real catalogue, with IB
scripted (``catalogue_harness``). The pure ``select_listing()`` these seeds
will sit above is WP-30.

``xfail(strict)`` tests assert the CORRECT behaviour and name BUG-71.
"""
from __future__ import annotations

import pytest

from catalogue_harness import (
    AAPL_PUT, AMD, BHP_ADR, BHP_ASX, ES_DEC, ES_JUN, ES_MAR, LIBRARY, STM_MILAN, STM_PARIS, STM_PARIS_LINE_2,
    TOKYO_4391, Service, definition, details, listings, sdk_for,
)
from trader.data.universe import Universe, UniverseAccessor

AAPL = dict(con_id=265598, symbol='AAPL', exchange='SMART', primary='NASDAQ', currency='USD',
            valid='SMART,NASDAQ')


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / 'catalogue.duckdb')


def catalogue(db, **universes) -> UniverseAccessor:
    accessor = UniverseAccessor(db, LIBRARY)
    for name, rows in universes.items():
        accessor.update(Universe(name, [definition(**row) for row in rows]))
    return accessor


def refusal(call) -> str:
    with pytest.raises(ValueError) as caught:
        call()
    return str(caught.value)


# ---------------------------------------------------------------------------
# Two listings in the local catalogue, through the real service
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('layout', ['two universes', 'one universe', 'three rows', 'one home-listing row',
                                    'no home-listing row'])
def test_two_local_listings_of_a_ticker_are_refused_naming_both(db, layout):
    """However the two BHP listings are stored, an unhinted order is refused and the refusal
    names both conIds; nothing reaches the order RPC."""
    if layout == 'two universes':
        accessor = catalogue(db, asx_watch=[BHP_ASX], us_watch=[BHP_ADR])
    elif layout == 'one universe':
        accessor = catalogue(db, watch=[BHP_ADR, BHP_ASX])
    elif layout == 'one home-listing row':   # the holding as the trader stores it (routed SMART) and
        # the ADR on a watchlist: ONE of the two rows is a home listing - that makes it no more
        # the instrument meant than the other
        accessor = catalogue(db, portfolio=[dict(BHP_ASX, exchange='SMART')], watch=[BHP_ADR])
    elif layout == 'no home-listing row':
        accessor = catalogue(db, portfolio=[dict(BHP_ASX, exchange='SMART')],
                             watch=[dict(BHP_ADR, exchange='SMART')])
    else:                                    # the Sydney listing twice (two routes) and the ADR
        accessor = catalogue(db, portfolio=[dict(BHP_ASX, exchange='SMART')], watch=[BHP_ASX, BHP_ADR])
    service = Service(accessor, ib=listings(BHP_ASX, BHP_ADR))
    sdk = sdk_for(service)
    message = refusal(lambda: sdk.buy('BHP', quantity=10, market=True))
    assert 'Ambiguous contract' in message and '4036812' in message and '4721' in message
    assert service.orders == []


def test_a_hint_chooses_between_two_local_listings(db):
    service = Service(catalogue(db, asx_watch=[BHP_ASX], us_watch=[BHP_ADR]))
    sdk = sdk_for(service)
    assert sdk._resolve_contract('BHP', currency='AUD').conId == 4036812
    assert sdk._resolve_contract('BHP', currency='usd').conId == 4721
    assert sdk._resolve_contract('BHP', exchange='ASX').conId == 4036812
    assert sdk._resolve_contract('BHP', exchange='NYSE', currency='USD').conId == 4721
    assert 'No exact contract' in refusal(lambda: sdk._resolve_contract('BHP', exchange='ASX', currency='USD'))
    # only the question no local row satisfied went to IB, with the hints as given
    assert service.asked_of_ib() == [('BHP', 'STK', 'ASX', 'USD')] and service.orders == []


def test_the_contract_carries_the_listings_own_currency_however_the_hint_was_spelled(db):
    """A hint SELECTS a listing; what goes out is the listing's own identity. `--currency aud`
    chooses the Sydney listing and the contract says AUD, as the stored row does - the hint's
    text is never copied into the order."""
    service = Service(catalogue(db, asx_watch=[BHP_ASX], us_watch=[BHP_ADR]))
    sdk = sdk_for(service)
    chosen = sdk._resolve_contract('BHP', currency='aud')
    assert (chosen.conId, chosen.currency, chosen.symbol, chosen.secType) == (4036812, 'AUD', 'BHP', 'STK')
    sdk.buy('BHP', quantity=10, market=True, currency='usd')
    sdk.sell('BHP', quantity=10, market=True, exchange='ASX', currency='Aud')
    assert [(order['contract'].conId, order['contract'].currency) for order in service.orders] == [
        (4721, 'USD'), (4036812, 'AUD')]


def test_the_service_answers_a_ticker_with_every_row_and_a_conid_with_the_first(db):
    """What trader_service itself returns: every stored row for a ticker (the SDK can only
    refuse an ambiguity it is shown), and one row for an int conId."""
    accessor = catalogue(db, portfolio=[dict(BHP_ASX, exchange='SMART')], watch=[BHP_ASX, BHP_ADR])
    service = Service(accessor)
    assert [(row.conId, row.exchange) for row in service.resolve_symbol('BHP')] == [
        (4036812, 'SMART'), (4036812, 'ASX'), (4721, 'NYSE')]
    assert [(row.conId, row.exchange) for row in service.resolve_symbol('BHP', sec_type='STK')] == [
        (4036812, 'SMART'), (4036812, 'ASX'), (4721, 'NYSE')]
    assert [(row.conId, row.exchange) for row in service.resolve_symbol(4036812)] == [(4036812, 'SMART')]
    assert service.resolve_symbol('NOPE') == [] and service.resolve_symbol(1) == []
    assert service.ib_requests == []                               # a catalogue miss never becomes an IB question


def test_one_local_listing_among_others_at_ib_is_found_by_its_conid_exactly(db):
    service = Service(catalogue(db, watch=[BHP_ASX, BHP_ADR]), ib=listings(BHP_ASX, BHP_ADR))
    sdk = sdk_for(service)
    assert sdk._resolve_contract(4721).conId == 4721
    assert sdk._resolve_contract(4036812).conId == 4036812


# ---------------------------------------------------------------------------
# Two instruments with one ticker AND one currency, from IB
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('long_names', [('', ''), ('STMICROELECTRONICS NV', 'STMICROELECTRONICS NV')])
@pytest.mark.parametrize('order', ['paris first', 'milan first'])
def test_two_conids_sharing_ticker_and_currency_are_two_listings(db, long_names, order):
    """STM in Paris (conId 1001) and Milan (1002), both EUR, with the same company name: IB's
    answer is two listings, not venue copies of one, whichever comes first."""
    rows = [dict(STM_PARIS, long_name=long_names[0]), dict(STM_MILAN, long_name=long_names[1])]
    if order == 'milan first':
        rows.reverse()
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(*rows))
    sdk = sdk_for(service)
    assert sorted(row.conId for row in sdk.resolve('STM')) == [1001, 1002]
    for hints in ({}, {'currency': 'EUR'}):
        message = refusal(lambda: sdk._resolve_contract('STM', **hints))
        assert 'Ambiguous contract' in message and '1001' in message and '1002' in message
    assert sdk._resolve_contract('STM', exchange='SBF').conId == 1001
    assert sdk._resolve_contract('STM', exchange='BVME', currency='EUR').conId == 1002
    assert 'Ambiguous' in refusal(lambda: sdk.sell('STM', quantity=5, market=True))
    assert service.orders == []


# ---------------------------------------------------------------------------
# Two instruments that nothing but the conId tells apart: one ticker, one
# currency AND one listing venue
# ---------------------------------------------------------------------------

EVERY_HINT = ({}, {'currency': 'EUR'}, {'exchange': 'SBF'}, {'exchange': 'SBF', 'currency': 'EUR'})


@pytest.mark.parametrize('where', ['at IB', 'in the catalogue'])
@pytest.mark.parametrize('listed_first', [1001, 1003])
def test_two_conids_on_one_listing_venue_are_two_listings_and_no_hint_chooses(db, where, listed_first):
    """Two lines of one share - conIds 1001 and 1003, both `STM`, both EUR, both listed on SBF -
    answered by IB or stored in the catalogue, in either order. Both satisfy every exchange and
    currency hint, so every spelling of the ticker question is refused naming BOTH conIds and
    nothing reaches the order RPC; only the conId names one of them. (A resolver that counts
    listing venues instead of conIds sends the order for whichever comes first.)"""
    lines = [STM_PARIS, STM_PARIS_LINE_2] if listed_first == 1001 else [STM_PARIS_LINE_2, STM_PARIS]
    if where == 'at IB':
        service = Service(UniverseAccessor(db, LIBRARY), ib=listings(*lines))
    else:
        service = Service(catalogue(db, watch=lines))
    sdk = sdk_for(service)
    for hints in EVERY_HINT:
        message = refusal(lambda: sdk._resolve_contract('STM', **hints))
        assert 'Ambiguous contract' in message and '1001' in message and '1003' in message, (hints, message)
        assert 'Ambiguous contract' in refusal(lambda: sdk.buy('STM', quantity=5, market=True, **hints))
    assert service.orders == []
    assert sdk._resolve_contract(1003).conId == 1003 and sdk._resolve_contract(1001).conId == 1001
    sdk.sell(1003, quantity=5, market=True)
    assert service.sent_conids() == [1003]


@pytest.mark.parametrize('listed_first', [0, 1, 2])
def test_the_contract_months_of_a_future_are_never_one_listing(db, listed_first):
    """The same shape where it is the rule, not the exception: ES has a contract per quarter -
    one symbol, one exchange, one currency, one multiplier, three conIds. Whichever month IB
    lists first, `ES` asked for as a future is refused naming all three, with or without the
    exchange and the currency; a month is named by its conId."""
    months = [ES_DEC, ES_MAR, ES_JUN]
    months = months[listed_first:] + months[:listed_first]
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(*months))
    sdk = sdk_for(service)
    for hints in ({}, {'exchange': 'CME'}, {'currency': 'USD'}, {'exchange': 'CME', 'currency': 'USD'}):
        message = refusal(lambda: sdk._resolve_contract('ES', sec_type='FUT', **hints))
        assert 'Ambiguous contract' in message, (hints, message)
        assert all(str(month['con_id']) in message for month in months), (hints, message)
    assert 'Ambiguous contract' in refusal(lambda: sdk.buy('ES', quantity=1, market=True, sec_type='FUT'))
    assert service.orders == []
    march = sdk._resolve_contract(ES_MAR['con_id'], sec_type='FUT')
    assert (march.conId, march.secType, march.exchange, march.currency, march.multiplier) == (
        ES_MAR['con_id'], 'FUT', 'CME', 'USD', '50')


def test_venue_copies_of_one_conid_are_one_listing(db):
    """IB lists AAPL once per venue it trades on; all rows share the conId: one listing, and
    the row kept is the home listing."""
    copies = [details(265598, 'AAPL', venue, 'NASDAQ', 'USD', valid='SMART,NASDAQ,ARCA,BATS')
              for venue in ('ARCA', 'BATS', 'NASDAQ', 'IEX')]
    service = Service(UniverseAccessor(db, LIBRARY), ib=lambda contract: copies)
    sdk = sdk_for(service)
    row, = sdk.resolve('AAPL')
    assert (row.conId, row.exchange, row.primaryExchange) == (265598, 'NASDAQ', 'NASDAQ')
    assert sdk._resolve_contract('AAPL').conId == 265598


def test_today_with_no_home_row_the_first_venue_copy_ib_lists_is_the_one_kept(db):
    """TODAY, pinned by name (the collapse's documented fallback): when no copy of an
    instrument is its home-listing row, the copy kept - and so the route of the order - is
    whichever IB listed first. The conId does not depend on the order; the venue does."""
    def copies(*venues):
        return [details(265598, 'AAPL', venue, 'NASDAQ', 'USD', valid='SMART,NASDAQ,ARCA,BATS') for venue in venues]

    arca_first = sdk_for(Service(UniverseAccessor(db, LIBRARY), ib=lambda contract: copies('ARCA', 'BATS')))
    bats_first = sdk_for(Service(UniverseAccessor(db, LIBRARY), ib=lambda contract: copies('BATS', 'ARCA')))
    assert [(c.conId, c.exchange, c.primaryExchange) for c in (
        arca_first._resolve_contract('AAPL'), bats_first._resolve_contract('AAPL'))] == [
        (265598, 'ARCA', 'NASDAQ'), (265598, 'BATS', 'NASDAQ')]


# ---------------------------------------------------------------------------
# The listing predicate: 'the conId is a positive int'
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('bad_conid', ['4391', -1, 0, 4391.0, None, True])
def test_a_row_ib_returns_without_a_positive_integer_conid_is_never_a_contract(db, bad_conid):
    """A text, negative, zero, float, missing or boolean conId in IB's answer: refused, never
    the conId of an order."""
    row = details(bad_conid, 'AMD', 'SMART', 'NASDAQ', 'USD', valid='SMART,NASDAQ')
    service = Service(UniverseAccessor(db, LIBRARY), ib=lambda contract: [row])
    sdk = sdk_for(service)
    assert 'No exact contract' in refusal(lambda: sdk._resolve_contract('AMD'))
    assert 'No exact contract' in refusal(lambda: sdk.buy('AMD', quantity=1, market=True))
    assert 'No exact contract' in refusal(lambda: sdk.buy('AMD', quantity=1, market=True, currency='USD'))
    assert service.orders == []


@pytest.mark.parametrize('bad_conid', ['4391', -1, 0])
def test_a_stored_row_without_a_positive_integer_conid_is_never_a_contract(db, bad_conid):
    """The same for a row the catalogue holds (a CSV import stores text conIds, a details row
    without a contract stores -1): no contract and no order ever carries that conId. Today the
    ticker is refused outright - the stored row answers and IB, which lists the real AMD, is
    not asked (BUG-91: the xfail in test_universe_cli_handlers.py says the ticker should
    trade). Whatever a fix does, what goes out is for a positive integer conId."""
    accessor = UniverseAccessor(db, LIBRARY)
    accessor.update(Universe('imported', [definition(bad_conid, 'AMD', 'SMART', 'NASDAQ', 'USD')]))
    service = Service(accessor, ib=listings(AMD))
    sdk = sdk_for(service)
    for attempt in (lambda: sdk._resolve_contract('AMD'), lambda: sdk.buy('AMD', quantity=1, market=True)):
        try:
            contract = attempt()
        except ValueError as refused:
            assert 'No exact contract' in str(refused)
        else:
            assert not hasattr(contract, 'conId') or (type(contract.conId) is int and contract.conId > 0)
    assert all(type(con_id) is int and con_id > 0 for con_id in service.sent_conids()), (
        f'an order went out for conId {service.sent_conids()}')


# ---------------------------------------------------------------------------
# The listing predicate: 'the security type is the one asked for'
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('where', ['at IB only', 'in the catalogue'])
def test_a_conid_of_another_security_type_is_refused(db, where):
    """conId 700010 is an OPTION. Asked for as a stock - the default, and what `approve` passes
    beside a pinned conId of a stock proposal - it is refused; asked for as an option it is the
    option, multiplier and all."""
    accessor = UniverseAccessor(db, LIBRARY)
    if where == 'in the catalogue':
        accessor.update(Universe('derivs', [definition(**AAPL_PUT)]))
    service = Service(accessor, ib=listings(AAPL_PUT, AAPL))
    sdk = sdk_for(service)
    assert 'No exact contract' in refusal(lambda: sdk._resolve_contract(700010))
    assert 'No exact contract' in refusal(lambda: sdk._resolve_contract(700010, sec_type='STK'))
    assert 'No exact contract' in refusal(lambda: sdk._resolve_contract(700010, sec_type='FUT'))
    assert 'No exact contract' in refusal(lambda: sdk.sell(700010, quantity=1, market=True))
    assert service.orders == []
    option = sdk._resolve_contract(700010, sec_type='OPT')
    assert (option.conId, option.secType, option.multiplier) == (700010, 'OPT', '100')
    assert sdk._resolve_contract(700010, sec_type='opt').conId == 700010


def test_a_row_of_another_security_type_never_answers_a_ticker(db):
    """IB answers the STOCK question for AAPL with an option row: refused. With the stock row
    beside it, the stock is the one listing."""
    service = Service(UniverseAccessor(db, LIBRARY), ib=lambda contract: [details(**AAPL_PUT)])
    assert 'No exact contract' in refusal(lambda: sdk_for(service)._resolve_contract('AAPL'))
    both = Service(UniverseAccessor(db, LIBRARY), ib=lambda contract: [details(**AAPL_PUT), details(**AAPL)])
    assert sdk_for(both)._resolve_contract('AAPL').conId == 265598
    assert sdk_for(both)._resolve_contract('AAPL', sec_type='OPT').conId == 700010


def test_ib_answering_a_conid_question_with_another_conid_is_refused(db):
    service = Service(UniverseAccessor(db, LIBRARY), ib=lambda contract: [details(**AAPL)])
    assert 'No exact contract' in refusal(lambda: sdk_for(service)._resolve_contract(111))
    asked, = service.ib_requests
    assert (asked.conId, asked.symbol) == (111, '')


# ---------------------------------------------------------------------------
# The listing predicate: a currency, an exchange and a security type are WHOLE
# ---------------------------------------------------------------------------
# The far misses above (ASX against NYSE, AUD against USD, a stock against an
# option) do not show that the predicate compares whole values. These are the
# near ones: a hint that is part of what the row carries, or holds it.

def test_a_currency_that_is_part_of_a_listings_currency_or_holds_it_does_not_choose_the_listing(db):
    """The catalogue has no currency filter, so BOTH stored BHP listings reach the SDK's
    predicate whatever currency was typed, and the predicate alone decides. `AU` is not AUD and
    `USDT` is not USD: with a part of a listing's currency, or a text that holds it, the order
    is refused - it does not go out for the listing whose currency starts with, ends with or
    contains the hint. IB is then asked for the currency as typed and lists nothing in it."""
    service = Service(catalogue(db, asx_watch=[BHP_ASX], us_watch=[BHP_ADR]), ib=listings(BHP_ASX, BHP_ADR))
    sdk = sdk_for(service)
    assert sdk._resolve_contract('BHP', currency='AUD').conId == 4036812
    near = ('AU', 'UD', 'U', 'AUDX', 'US', 'SD', 'USDT', 'XUSD')
    for currency in near:
        message = refusal(lambda: sdk._resolve_contract('BHP', currency=currency))
        assert 'No exact contract' in message, f'currency {currency!r}: {message}'
        assert 'No exact contract' in refusal(lambda: sdk.buy('BHP', quantity=140, market=True, currency=currency))
    assert service.orders == []
    assert {asked[3] for asked in service.asked_of_ib()} == set(near)


def test_an_exchange_that_is_part_of_a_listings_venue_or_holds_it_does_not_choose_the_listing(db):
    """The exchange is a requirement of the SDK's own predicate as well, not only of whoever
    answered its question. Here IB answers every question about the ticker 4391 with the Tokyo
    row whatever exchange was asked for - an answer NEAR the question, as a catalogue or a
    gateway that matched venues loosely would give. `TSE` is Toronto: a prefix of the row's
    venue and not the row's venue. It is refused, like SEJ, T, TSEJ2 and XTSEJ, and nothing is
    ordered; `TSEJ`, whole and in either case, is the listing."""
    service = Service(UniverseAccessor(db, LIBRARY), ib=lambda contract: [details(**TOKYO_4391)])
    sdk = sdk_for(service)
    assert sdk._resolve_contract('4391', exchange='TSEJ').conId == 128221987
    assert sdk._resolve_contract('4391', exchange='tsej').conId == 128221987
    for exchange in ('TSE', 'SEJ', 'T', 'TSEJ2', 'XTSEJ'):
        message = refusal(lambda: sdk._resolve_contract('4391', exchange=exchange))
        assert 'No exact contract' in message, f'exchange {exchange!r}: {message}'
        assert 'No exact contract' in refusal(lambda: sdk.buy('4391', quantity=300, market=True, exchange=exchange))
    assert service.orders == []


@pytest.mark.parametrize('where', ['at IB only', 'in the catalogue'])
def test_an_exchange_a_listing_is_only_valid_on_does_not_choose_the_listing(db, where):
    """The predicate's venues are the row's route and its listing venue - not every venue IB
    says the row is VALID on. IB answers every question about Apple with its SMART row: listed
    on NASDAQ, valid on SMART, NASDAQ, ARCA and BATS (an answer near the question, as above).
    With ARCA or BATS as the exchange the row is not a listing on that exchange: the ticker and
    the conId are both refused and nothing is ordered - whether or not the catalogue holds that
    very row. On NASDAQ and on SMART, whole and in either case, it is the listing."""
    everywhere = dict(AAPL, valid='SMART,NASDAQ,ARCA,BATS')
    accessor = catalogue(db, watch=[everywhere]) if where == 'in the catalogue' else UniverseAccessor(db, LIBRARY)
    service = Service(accessor, ib=lambda contract: [details(**everywhere)])
    sdk = sdk_for(service)
    for exchange in ('NASDAQ', 'smart'):
        assert sdk._resolve_contract('AAPL', exchange=exchange).conId == 265598
        assert sdk._resolve_contract(265598, exchange=exchange).conId == 265598
    for exchange in ('ARCA', 'BATS', 'arca'):
        for question in ('AAPL', 265598):
            message = refusal(lambda: sdk._resolve_contract(question, exchange=exchange))
            assert 'No exact contract' in message, f'{question!r} on {exchange!r}: {message}'
            assert 'No exact contract' in refusal(
                lambda: sdk.buy(question, quantity=140, market=True, exchange=exchange)), (question, exchange)
    assert service.orders == []


def test_a_conid_that_is_part_of_the_conid_ib_answers_with_or_holds_it_is_refused(db):
    """A conId with a digit dropped or added is another instrument or none. IB answers every
    conId question with AAPL (265598): asked for 26559, 65598, 2655980 or 1265598 the row is not
    the instrument asked for and nothing is ordered; asked for 265598 it is."""
    service = Service(UniverseAccessor(db, LIBRARY), ib=lambda contract: [details(**AAPL)])
    sdk = sdk_for(service)
    for con_id in (26559, 65598, 2655980, 1265598):
        assert 'No exact contract' in refusal(lambda: sdk._resolve_contract(con_id)), con_id
        assert 'No exact contract' in refusal(lambda: sdk.sell(con_id, quantity=25, market=True)), con_id
    assert service.orders == []
    assert sdk._resolve_contract(265598).conId == 265598


def test_most_of_the_digits_of_the_conid_ib_answers_with_are_not_that_conid(db):
    """However many of its digits a number has, it is not the conId. IB answers every conId
    question with the Tokyo listing 128221987, and so does the catalogue, which holds it:
    1282219 and 12822198 are the first seven and eight of its nine digits, 28221987 the last
    eight, 2822198 seven from inside it, 1282219870 the nine and one more. For each the SDK
    resolves nothing from the catalogue, the row IB answers with is not the instrument asked
    for, and nothing is ordered; asked for 128221987 it is that listing."""
    service = Service(catalogue(db, jp=[TOKYO_4391]), ib=lambda contract: [details(**TOKYO_4391)])
    sdk = sdk_for(service)
    for con_id in (1282219, 12822198, 28221987, 2822198, 1282219870):
        assert sdk.resolve(con_id) == [], f'conId {con_id} was resolved from the catalogue'
        assert 'No exact contract' in refusal(lambda: sdk._resolve_contract(con_id)), con_id
        assert 'No exact contract' in refusal(lambda: sdk.sell(con_id, quantity=25, market=True)), con_id
    assert service.orders == []
    assert sdk._resolve_contract(128221987).conId == 128221987


def test_a_security_type_that_is_part_of_a_rows_type_or_holds_it_is_not_that_type(db):
    """IB's IOPT (a structured product) ends in OPT. IB answers a question about AAPL with an
    IOPT row: asked for as an option it is refused - `OPT` is inside the row's type and is not
    the row's type - and so is `OP`, `PT` and `IOPTS`; as IOPT, whole, it is the row."""
    product = dict(con_id=900100, symbol='AAPL', exchange='FWB', primary='FWB', currency='EUR', sec_type='IOPT',
                   multiplier='100')
    service = Service(UniverseAccessor(db, LIBRARY), ib=lambda contract: [details(**product)])
    sdk = sdk_for(service)
    for sec_type in ('OPT', 'OP', 'PT', 'IOPTS'):
        message = refusal(lambda: sdk._resolve_contract('AAPL', sec_type=sec_type))
        assert 'No exact contract' in message, f'security type {sec_type!r}: {message}'
    assert 'No exact contract' in refusal(lambda: sdk.sell('AAPL', quantity=25, market=True, sec_type='OPT'))
    assert service.orders == []
    assert sdk._resolve_contract('AAPL', sec_type='IOPT').conId == 900100


def test_a_symbol_nobody_knows_is_refused(db):
    service = Service(UniverseAccessor(db, LIBRARY))
    assert 'Could not resolve symbol: NOPE' in refusal(lambda: sdk_for(service)._resolve_contract('NOPE'))
    assert 'Could not resolve symbol: 987654' in refusal(lambda: sdk_for(service)._resolve_contract(987654))


# ---------------------------------------------------------------------------
# One local listing while IB lists more (BUG-71, owner decision 19)
# ---------------------------------------------------------------------------

def test_today_two_local_listings_are_refused_from_the_catalogue_alone(db):
    """TODAY's rule, pinned by name (the same local-first lookup as the single listing below):
    when the catalogue holds the listings of a ticker, IB is not asked about it - here the
    refusal of the two BHP listings is decided by the stored rows alone."""
    service = Service(catalogue(db, asx_watch=[BHP_ASX], us_watch=[BHP_ADR]), ib=listings(BHP_ASX, BHP_ADR))
    assert 'Ambiguous contract' in refusal(lambda: sdk_for(service).buy('BHP', quantity=10, market=True))
    assert service.ib_requests == []


def test_today_one_local_listing_answers_an_unhinted_ticker_and_ib_is_not_asked(db):
    """TODAY's rule, pinned by name (resolve()'s documented local-first lookup): with ONE BHP
    row stored, `buy BHP` is an order for that row and IB - which lists two - is never asked.
    Whether it should be is owner decision 19; the statement it violates is the xfail below."""
    service = Service(catalogue(db, asx_watch=[BHP_ASX]), ib=listings(BHP_ASX, BHP_ADR))
    sdk = sdk_for(service)
    assert sdk.resolve('BHP') == [definition(**BHP_ASX)]
    sdk.buy('BHP', quantity=10, market=True)
    assert service.sent_conids() == [4036812]
    assert service.ib_requests == []


@pytest.mark.xfail(strict=True, reason='BUG-71: an unhinted ticker resolves to the single local listing although '
                                       'IB lists another, and nothing says so (owner decision 19)')
@pytest.mark.parametrize('local', [BHP_ASX, BHP_ADR], ids=['asx row local', 'adr row local'])
def test_an_unhinted_ticker_with_two_listings_at_ib_is_never_traded_silently(db, local):
    """IB lists two BHP conIds; the catalogue happens to hold one. An unhinted `buy BHP` is an
    ambiguity whichever row is local: it must not go out for a listing nobody chose."""
    service = Service(catalogue(db, watch=[local]), ib=listings(BHP_ASX, BHP_ADR))
    try:
        sdk_for(service).buy('BHP', quantity=10, market=True)
    except ValueError:
        pass
    assert service.orders == [], f'traded conId {service.sent_conids()} without saying another listing exists'


@pytest.mark.xfail(strict=True, reason='BUG-71: the same `sell BHP` names the ADR, is refused, or names the ASX '
                                       'listing as catalogue rows come and go (owner decision 19)')
def test_the_same_command_never_names_two_instruments_as_rows_come_and_go(db):
    """An ADR watchlist row and the Sydney listing held. `sell BHP` before the held row reaches
    `portfolio` (it is wiped at every trader start), after, and once the watchlist row is gone:
    every order that goes out is for the same conId."""
    accessor = catalogue(db, us_watch=[BHP_ADR])
    service = Service(accessor, ib=listings(BHP_ASX, BHP_ADR))
    sdk = sdk_for(service)
    for step in ('watchlist row only', 'held row re-added', 'watchlist row removed'):
        if step == 'held row re-added':
            accessor.insert('portfolio', definition(**dict(BHP_ASX, exchange='SMART')))
        if step == 'watchlist row removed':
            accessor.delete('us_watch')
        try:
            sdk.sell('BHP', quantity=10, market=True)
        except ValueError:
            pass
    assert len(set(service.sent_conids())) <= 1, f'the same command sold {service.sent_conids()}'
