"""`forex snapshot` / `forex quote` on the IB source, over ALL pairs: the quote is the labelled pair's or there is none.

tests/test_forex_quote_pair.py holds the eight pairs that pinned BUG-95. This
file states the two rules the fix (unit U30) was written to, over everything a
caller can type and everything the catalogue and IB can hold.

THE QUOTE. A quote is fetched for ONE contract, and that contract is the pair
the answer is labelled with: a CASH contract on IDEALPRO whose (symbol,
currency) is (base, quote) - the row the catalogue stores for that pair under
its base currency, or the one IB lists. When there is no such contract (IB
lists the pair the other way round, or not at all; what is stored or answered
is something else) the call raises ``ValueError`` and NOTHING is quoted.
Before the fix the two functions quoted whatever their base currency alone
resolved to - the pair of that base the catalogue held, else its USD pair -
under the label of the pair asked for (874 of 1,306 quotes in the measurement
behind this unit were fetched for another pair than their label).

THE QUESTION. What a quote asks trader_service's CATALOGUE is what it asked
before the fix, and nothing else: the base currency alone (and, for a
digits-only text typed into the CLI, the conId the base spells). A quote is
not an order, but trader_service remembers what its catalogue answered until
it writes a universe itself (BUG-96), and orders and a strategy's executor
read what it remembers. The first version of this fix asked the catalogue for
the pair's six-letter text instead, and in 29 of 93 measured sequences [quote;
a catalogue edit by another process; order] what reached the broker changed:
in 28 an exit, a cover or a protective stop that went out before the fix no
longer did, and in one a close went out that had not (what reaches the broker
is the subject of tests/test_forex_quote_orders_at_the_broker.py). The defect
was never the question: it was that the answer was quoted whatever pair it
was. So the question stays, the pair is picked out of the answer, and
when the answer does not hold it the pair is asked of IB (contract details:
nothing the service remembers).

Forms of the two statements, strongest first:

  * an exhaustive table: every ordered pair of the eight majors, in every
    spelling `forex snapshot` reads, in every catalogue state, against an
    IDEALPRO that lists each pair in one orientation, as IB does;
  * a Hypothesis property over all ISO 4217 codes and drawn catalogues, each
    against every way IB can list the pair (this way round, the other, both,
    not at all) and both functions;
  * two tables of answers that are not the pair: what IB could answer (another
    symbol, another currency, the reversed pair, every pair of the base) and
    what the catalogue could hold under the base (a text conId, a stock, two
    contracts for one pair): whatever comes back, the rule holds;
  * the question: the questions of a table of calls, written out; a sweep
    against the lookup the two functions used before the fix; and what the
    service remembers afterwards.

The spellings are the ones the CLI documents: `EURGBP`, `EUR/GBP`, `C:EURGBP`
(typed in either case there: the CLI upper-cases its argument). ONE currency
alone (`EUR`) is deliberately NOT among them. The pair parser completes it
with USD today and owner decision 21b refuses it (unit D102); it has one test
of its own at the end, named as today's behaviour.

Stack: the real SDK over the real RPC handlers and catalogue lookup
(``catalogue_harness``); IB's contract details are scripted; the tables and
the property keep the catalogue in a ``MemoryStore`` (some thousand lookups),
the named examples read a DuckDB file.
"""
from __future__ import annotations

import collections
import contextlib
import dataclasses
import itertools
import logging

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from catalogue_harness import (
    AMD, BHP_ADR, EURGBP, EURUSD, IDEALPRO_PAIRS, LIBRARY, MemoryStore, Service, catalogue_config, definition, details,
    idealpro, json_cli, quiet_logs, run_cli, sdk_for,
)
from trader.data.universe import Universe, UniverseAccessor
from trader.sdk import MMR

# ISO 4217, the codes in use (and CNH, which IB quotes).
ISO = tuple('''
    AED AFN ALL AMD ANG AOA ARS AUD AWG AZN BAM BBD BDT BGN BHD BIF BMD BND BOB BRL BSD BTN BWP BYN BZD CAD CDF
    CHF CLP CNH CNY COP CRC CUP CVE CZK DJF DKK DOP DZD EGP ERN ETB EUR FJD FKP GBP GEL GHS GIP GMD GNF GTQ GYD
    HKD HNL HTG HUF IDR ILS INR IQD IRR ISK JMD JOD JPY KES KGS KHR KMF KPW KRW KWD KYD KZT LAK LBP LKR LRD LSL
    LYD MAD MDL MGA MKD MMK MNT MOP MRU MUR MVR MWK MXN MYR MZN NAD NGN NIO NOK NPR NZD OMR PAB PEN PGK PHP PKR
    PLN PYG QAR RON RSD RUB RWF SAR SBD SCR SDG SEK SGD SHP SLE SOS SRD SSP STN SYP SZL THB TJS TMT TND TOP TRY
    TTD TWD TZS UAH UGX USD UYU UZS VES VND VUV WST XAF XCD XOF XPF YER ZAR ZMW ZWL
'''.split())
# The eight majors in the order IB quotes them: of two, the earlier one is the base (EUR.USD,
# GBP.USD, USD.JPY, EUR.GBP, AUD.NZD, CAD.JPY ...) and the pair is listed that way round only.
MAJORS = ('EUR', 'GBP', 'AUD', 'NZD', 'USD', 'CAD', 'CHF', 'JPY')


def con_id(base: str, quote: str) -> int:
    """A conId per ordered pair: no two pairs share one, and the reversed pair has another."""
    return 20_000_000 + ISO.index(base) * 1_000 + ISO.index(quote)


def pair_row(base: str, quote: str) -> dict:
    """A pair as IB's portfolio stream stores it: symbol = base, currency = quote."""
    return dict(con_id=con_id(base, quote), symbol=base, exchange='IDEALPRO', primary='', currency=quote,
                sec_type='CASH')


def idealpro_listing(listed):
    """IDEALPRO for a set of ordered pairs: a definition for exactly the pair asked for when it
    is listed, nothing otherwise (another security type, another exchange, the other way round)."""
    def answer(contract):
        if contract.secType != 'CASH' or contract.exchange not in ('', 'IDEALPRO'):
            return []
        if (contract.symbol, contract.currency) not in listed:
            return []
        return [details(**pair_row(contract.symbol, contract.currency))]
    return answer


def spellings(base: str, quote: str) -> list:
    """Every way `forex snapshot` reads the pair. The lower-case forms are what the SDK itself
    upper-cases; the CLI upper-cases everything it is handed, the `c:` prefix included."""
    return [f'{base}{quote}', f'{base}/{quote}', f'C:{base}{quote}', f'{base}{quote}'.lower(),
            f'{base}/{quote}'.lower()]


@pytest.fixture
def accessor(tmp_path) -> UniverseAccessor:
    """Production's accessor; the tables and the property put a ``MemoryStore`` under it."""
    return UniverseAccessor(str(tmp_path / 'unused.duckdb'), LIBRARY)


def memory_service(accessor: UniverseAccessor, universes: dict, ib) -> Service:
    """A trader_service that has just started over this catalogue (it remembers nothing). A row
    is a spec for ``definition``, or a definition itself (for a field IB never writes)."""
    accessor.library = MemoryStore({name: [definition(**row) if isinstance(row, dict) else row for row in rows]
                                    for name, rows in universes.items()})
    accessor.invalidate_resolver_cache()
    return Service(accessor, ib=ib)


def quoted(service) -> list:
    """Every contract a quote was fetched for, as (symbol, currency, conId, type, exchange)."""
    return [(c.symbol, c.currency, c.conId, c.secType, c.exchange) for c in service.snapshots]


def stored_under(universes: dict, base: str) -> list:
    """The quote currencies of the pairs a catalogue of row specs holds under a base currency:
    its CASH rows whose symbol is the base - what the catalogue answers `base` with."""
    return [row['currency'] for rows in universes.values() for row in rows
            if row.get('sec_type') == 'CASH' and row['symbol'] == base]


def ask(service, function: str, base: str, quote: str, spelling: str):
    """One call; returns the label of the answer, or None when the call raised ValueError."""
    sdk = sdk_for(service)
    try:
        answer = sdk.forex_snapshot(spelling) if function == 'snapshot' else sdk.forex_quote(
            *(text.lower() if spelling.islower() else text for text in (base, quote)))
    except ValueError:
        return None
    return answer['pair']


def judge(service, function, base, quote, spelling, universes: dict, listed, where: str):
    """Both rules, for one call against an IB that answers what it is asked. ``universes`` is
    the catalogue as row specs, ``listed`` the ordered pairs IB lists."""
    under_base = stored_under(universes, base)
    stored = quote in under_base
    label = ask(service, function, base, quote, spelling)
    said = f'forex {function} {spelling!r} ({where}; IB lists {base}.{quote}: {(base, quote) in listed})'
    # THE QUOTE: the pair's own contract, when the catalogue stores the pair or IB lists it ...
    if stored or (base, quote) in listed:
        assert label == f'{base}/{quote}', f'{said}: labelled {label!r}'
        assert quoted(service) == [(base, quote, con_id(base, quote), 'CASH', 'IDEALPRO')], (
            f'{said}: quoted {quoted(service)}')
    else:                                                                  # ... and otherwise nothing
        assert label is None, f'{said}: answered under the label {label!r}'
        assert quoted(service) == [], f'{said}: a quote was fetched for {quoted(service)}'
    # THE QUESTION: the catalogue is asked for the base currency, once, and for nothing else
    assert service.local_questions == [(base, '', '', 'CASH')], f'{said}: the catalogue was asked {service.local_questions}'
    # ... and what a call costs. IB is asked for the base's USD pair when the catalogue holds no
    # pair of the base (the completion of a bare base, as before the fix), and then for the pair
    # itself unless the answer so far IS the pair: at most two questions, none for a stored pair.
    asked = [] if under_base else [(base, 'CASH', 'IDEALPRO', 'USD')]
    if not stored and not (not under_base and quote == 'USD' and (base, 'USD') in listed):
        asked.append((base, 'CASH', 'IDEALPRO', quote))
    assert service.asked_of_ib() == asked, f'{said}: IB was asked {service.asked_of_ib()}'


# ---------------------------------------------------------------------------
# 1. The exhaustive table: the eight majors
# ---------------------------------------------------------------------------

LISTED_MAJORS = frozenset(itertools.combinations(MAJORS, 2))           # 28 pairs, one orientation each


def another_quote(base: str, quote: str) -> str:
    """A third major: the quote currency of ANOTHER pair with the same base."""
    return next(code for code in MAJORS if code not in (base, quote))


def states(base: str, quote: str) -> dict:
    """What the catalogue holds when the pair is asked for. A held pair is filed under its
    base currency, so `portfolio` can hold several rows for one base - the rows the two
    functions were answered with before the fix. Only a pair IB lists can be held, so the two
    states that hold the pair itself exist for the 28 listed orientations alone."""
    other = another_quote(base, quote)
    held = {
        'nothing stored': {},
        'another pair of the base is held': dict(portfolio=[pair_row(base, other)]),
        'the reversed pair is stored and a STOCK is filed under the six letters': dict(
            portfolio=[pair_row(quote, base)],
            watch=[dict(AMD, con_id=31_000_000 + con_id(base, quote) % 1_000_000, symbol=f'{base}{quote}')]),
    }
    if (base, quote) in LISTED_MAJORS:
        held['the pair is held'] = dict(portfolio=[pair_row(base, quote)])
        held['the pair and another pair of the base are held'] = dict(
            portfolio=[pair_row(base, quote), pair_row(base, other)])
    return held


def test_the_table_is_the_size_it_says():
    ordered = list(itertools.permutations(MAJORS, 2))
    assert (len(ordered), len(LISTED_MAJORS), len([pair for pair in ordered if pair in LISTED_MAJORS])) == (56, 28, 28)
    assert all((quote, base) in LISTED_MAJORS for base, quote in ordered if (base, quote) not in LISTED_MAJORS)
    assert len(set(con_id(*pair) for pair in ordered)) == 56
    assert {('EUR', 'USD'), ('EUR', 'GBP'), ('USD', 'JPY'), ('GBP', 'JPY'), ('AUD', 'JPY')} <= LISTED_MAJORS
    assert len(spellings('EUR', 'GBP')) == len(set(spellings('EUR', 'GBP'))) == 5
    assert (len(states('EUR', 'GBP')), len(states('GBP', 'EUR'))) == (5, 3)


@pytest.mark.parametrize('function', ['snapshot', 'quote'])
def test_every_ordered_pair_of_the_majors_is_quoted_as_labelled_or_not_at_all(accessor, function):
    """EVERY ordered pair of the eight majors (56), every spelling, every catalogue state,
    against an IDEALPRO that lists each pair one way round. The 28 listed orientations are
    quoted as labelled - the USD-base ones (USD.JPY, USD.CAD, USD.CHF: 'Could not resolve symbol:
    USD' before the fix), and a base with two stored pairs ('Ambiguous contract' before) among
    them. The 28 others (GBPEUR, JPYUSD ...) are refused and nothing is quoted: before the fix
    the base's USD pair, or its stored pair, came back under their label. In every one of the
    calls the catalogue is asked for the base currency and nothing else, and IB at most twice."""
    counted = collections.Counter()
    with quiet_logs():
        for base, quote in itertools.permutations(MAJORS, 2):
            listed = (base, quote) in LISTED_MAJORS
            for where, universes in states(base, quote).items():
                # `forex quote` takes the two currencies apart: its spellings are their two cases
                for spelling in (spellings(base, quote) if function == 'snapshot' else
                                 [f'{base}{quote}', f'{base}{quote}'.lower()]):
                    service = memory_service(accessor, universes, idealpro_listing(LISTED_MAJORS))
                    judge(service, function, base, quote, spelling, universes, LISTED_MAJORS, where)
                    counted[listed] += 1
    typed = 5 if function == 'snapshot' else 2
    assert counted == {True: 28 * 5 * typed, False: 28 * 3 * typed}


# ---------------------------------------------------------------------------
# 2. The property: all ISO codes, drawn catalogues, every way IB can list the pair
# ---------------------------------------------------------------------------

codes = st.sampled_from(ISO)
LISTINGS = ('this way round', 'the other way round', 'both ways round', 'not at all')


@st.composite
def worlds(draw):
    """A pair, how it is typed, and what the catalogue holds.

    The catalogue is drawn from the rows that could answer for the pair if the lookup were
    wrong: other pairs of the same base (the defect), the pair itself, the reversed pair, pairs
    of the quote currency, the base's USD pair, and a stock and a future whose ticker is the
    base or the six letters."""
    base = draw(codes)
    quote = draw(codes.filter(lambda code: code != base))
    others = draw(st.lists(codes.filter(lambda code: code not in (base, quote)), min_size=1, max_size=3,
                           unique=True))
    groups = [
        [pair_row(base, other) for other in others],                       # other pairs of the base
        [pair_row(base, quote)],                                           # the pair itself
        [pair_row(quote, base)],                                           # the reversed pair
        [pair_row(quote, others[0])],                                      # a pair of the quote currency
        [pair_row(base, 'USD')] if base != 'USD' else [],                  # what a bare base is completed with
        [dict(AMD, con_id=31_000_001, symbol=f'{base}{quote}')],           # a stock filed under the six letters
        [dict(AMD, con_id=31_000_002, symbol=base)],                       # ... and one under the base
        [dict(AMD, con_id=31_000_003, symbol=f'{base}{quote}', sec_type='FUT', multiplier='50')],
    ]
    rows = {row['con_id']: row for group in groups if draw(st.booleans()) for row in group}
    universes = {}
    for row in rows.values():
        universes.setdefault(draw(st.sampled_from(['portfolio', 'watch'])), []).append(row)
    typed = {'snapshot': draw(st.sampled_from(spellings(base, quote))),
             'quote': draw(st.sampled_from([f'{base}{quote}', f'{base}{quote}'.lower()]))}
    return base, quote, others, universes, typed


def test_for_all_pairs_spellings_catalogues_and_listings_the_quote_is_the_labelled_pairs_or_none(accessor):
    """For ALL ordered pairs of distinct ISO 4217 codes, ALL spellings of them and ALL
    catalogues of the rows that could be mistaken for the pair - and, for each, EVERY way IB
    can list the pair (this way round, the other, both, not at all; other pairs of the base
    and its USD pair are listed throughout) and BOTH functions: the answer is labelled with
    the pair and its one quote was fetched for that pair's contract - or the call raised and
    nothing was quoted, which happens exactly when the catalogue does not store the pair under
    its base and IB does not list it this way round. The catalogue is asked for the base
    currency and nothing else; IB is asked at most twice, and not at all for a stored pair.

    The test counts what it drew and fails unless a catalogue holding ANOTHER pair of the
    base (the state the defect needed), one holding the pair itself, a pair only the catalogue
    knows and a pair nobody knows were all common."""
    examples, seen = 150, collections.Counter()

    @settings(max_examples=examples, deadline=None)
    @given(world=worlds())
    def check(world):
        base, quote, others, universes, typed = world
        stored = quote in stored_under(universes, base)
        for listing in LISTINGS:
            listed = {(base, quote)} if listing in ('this way round', 'both ways round') else set()
            listed |= {(quote, base)} if listing in ('the other way round', 'both ways round') else set()
            # `listing` alone says whether IB lists THIS pair, and which way round
            listed |= {(base, other) for other in others} | ({(base, 'USD')} if 'USD' not in (base, quote) else set())
            for function in ('snapshot', 'quote'):
                service = memory_service(accessor, universes, idealpro_listing(listed))
                with quiet_logs():
                    judge(service, function, base, quote, typed[function], universes, listed,
                          f'catalogue {universes}; IB lists the pair {listing}')
                seen['IB lists the pair' if (base, quote) in listed else
                     'only the catalogue holds the pair' if stored else 'nobody knows the pair'] += 1
        another = any(currency != quote for currency in stored_under(universes, base))
        seen['another pair of the base stored'] += another
        seen['the pair itself stored'] += stored
        event(f'another pair of the base is stored: {another}')

    check()
    assert seen['IB lists the pair'] >= 4 * examples, seen
    assert seen['only the catalogue holds the pair'] >= examples // 2, seen
    assert seen['nobody knows the pair'] >= examples // 2, seen
    assert seen['another pair of the base stored'] >= examples // 4, seen
    assert seen['the pair itself stored'] >= examples // 4, seen


# ---------------------------------------------------------------------------
# 3. Answers that are not the pair: whatever comes back, the rule holds
# ---------------------------------------------------------------------------

def lying(*rows):
    """An IB that answers EVERY question about a pair with these rows, whatever was asked."""
    return lambda contract: [details(**row) for row in rows] if contract.secType == 'CASH' else []


EUR_GBP = (('EUR', 'GBP', 12087807, 'CASH', 'IDEALPRO'),)
# The two questions IB can be put for a request of EUR/GBP: the base's USD pair (what a bare
# base is completed with when the catalogue holds no pair of it), and the pair itself.
BASE_USD, THE_PAIR = ('EUR', 'CASH', 'IDEALPRO', 'USD'), ('EUR', 'CASH', 'IDEALPRO', 'GBP')
WHAT_COMES_BACK = {
    # name: (the rows IB answers with, the contract quoted for a request of EUR/GBP - () = refused)
    'the pair asked for': ([EURGBP], EUR_GBP),
    'the pair asked for, once for each of two venues': ([EURGBP, dict(EURGBP, exchange='FXCONV')], EUR_GBP),
    'every pair of the base, the one asked for among them': ([EURUSD, EURGBP, pair_row('EUR', 'JPY')], EUR_GBP),
    'another pair of the base': ([EURUSD], ()),
    'the reversed pair': ([pair_row('GBP', 'EUR')], ()),
    'the right quote currency under another symbol': ([dict(EURGBP, symbol='EUX')], ()),
    'the right quote currency under the six letters as its symbol': ([dict(EURGBP, symbol='EURGBP')], ()),
    'the pair in lower case': ([dict(EURGBP, currency='gbp')], ()),
    'the pair with its symbol in lower case': ([dict(EURGBP, symbol='eur')], ()),
    'the pair with its security type in lower case': ([dict(EURGBP, sec_type='cash')], ()),
    'two contracts for the pair': ([EURGBP, dict(EURGBP, con_id=12087999)], ()),
    'a stock': ([dict(AMD, symbol='EUR', currency='GBP')], ()),
    'nothing': ([], ()),
}


@pytest.mark.parametrize('function', ['snapshot', 'quote'])
@pytest.mark.parametrize('stored', [{}, dict(portfolio=[EURUSD])], ids=['in answer to the base', 'in answer to the pair'])
@pytest.mark.parametrize('answer', sorted(WHAT_COMES_BACK))
def test_whatever_ib_answers_a_quote_is_fetched_only_for_the_pair_labelled(accessor, answer, stored, function):
    """IB honours the currency it is asked for; the functions do not rely on it. Whatever rows
    come back, the one contract quoted is EUR.GBP itself - picked out of several pairs of the
    base when it is among them, and one contract when IB lists it once per venue - or the call
    raises and nothing is quoted: never the first row, never a row with the right currency
    under another symbol. Both of the questions IB can be put are answered that way: the one
    for the base's USD pair (nothing is stored for the base) and the one for the pair itself
    (another pair of the base is stored, so the catalogue answered the base)."""
    rows, expected = WHAT_COMES_BACK[answer]
    service = memory_service(accessor, stored, lying(*rows))
    sdk = sdk_for(service)
    call = (lambda: sdk.forex_snapshot('EURGBP')) if function == 'snapshot' else (lambda: sdk.forex_quote('EUR', 'GBP'))
    with quiet_logs():
        if expected:
            assert call()['pair'] == 'EUR/GBP'
        else:
            with pytest.raises(ValueError):
                call()
    assert tuple(quoted(service)) == expected
    # the second question is put only when the answer to the first holds no row that is the pair
    the_pair_came_back = any((row.get('sec_type'), row['symbol'], row['currency']) == ('CASH', 'EUR', 'GBP') for row in rows)
    assert service.asked_of_ib() == ([THE_PAIR] if stored else [BASE_USD] if the_pair_came_back else [BASE_USD, THE_PAIR])


class AnswersNothingAtAll(Service):
    """A trader_service whose contract-details call replies None where it has no row."""

    def resolve_contract(self, contract):
        self.ib_requests.append(contract)
        return None


@pytest.mark.parametrize('function', ['snapshot', 'quote'])
@pytest.mark.parametrize('stored', [{}, dict(portfolio=[EURUSD])], ids=['in answer to the base', 'in answer to the pair'])
def test_a_reply_of_none_is_no_contract(accessor, stored, function):
    """A contract-details reply of None instead of an empty list - to the question for the
    base's USD pair or to the one for the pair - is the pair not being there: the call says
    'Could not resolve symbol' and nothing is quoted (it does not fail on the None)."""
    accessor.library = MemoryStore({name: [definition(**row) for row in rows] for name, rows in stored.items()})
    accessor.invalidate_resolver_cache()
    service = AnswersNothingAtAll(accessor)
    sdk = sdk_for(service)
    with quiet_logs(), pytest.raises(ValueError, match='Could not resolve symbol: EURGBP'):
        sdk.forex_snapshot('EURGBP') if function == 'snapshot' else sdk.forex_quote('EUR', 'GBP')
    assert service.snapshots == []


def filed(**changed):
    """EUR.GBP as the catalogue files it, with fields set to values IB never writes."""
    return dataclasses.replace(definition(**EURGBP), **changed)


SIX_LETTERS = dict(con_id=999001, symbol='EURGBP', exchange='IDEALPRO', primary='', currency='GBP', sec_type='CASH')
WHAT_IS_STORED = {
    # name: (the catalogue, the contract quoted for a request of EUR/GBP - () = refused, what IB is asked)
    'the pair': (dict(portfolio=[EURGBP]), EUR_GBP, []),
    'the pair, in two universes': (dict(portfolio=[EURGBP], watch=[EURGBP]), EUR_GBP, []),
    'the pair, filed once for each of two venues': (
        dict(portfolio=[EURGBP], watch=[dict(EURGBP, exchange='FXCONV')]), EUR_GBP, []),
    'every pair of the base, the one asked for among them': (
        dict(portfolio=[EURUSD, EURGBP], watch=[pair_row('EUR', 'JPY')]), EUR_GBP, []),
    # the stored row IS the contract, as it is for an order typed by the base: IB is not asked
    'the pair under a conId of its own': (
        dict(portfolio=[dict(EURGBP, con_id=555)]), (('EUR', 'GBP', 555, 'CASH', 'IDEALPRO'),), []),
    'two contracts for the pair': (dict(portfolio=[EURGBP], watch=[dict(EURGBP, con_id=12087999)]), (), []),
    # rows under the base that are not the pair: IB is asked for it
    'another pair of the base': (dict(portfolio=[EURUSD]), EUR_GBP, [THE_PAIR]),
    'the pair with its currency in lower case': (dict(portfolio=[filed(currency='gbp')]), EUR_GBP, [THE_PAIR]),
    'the pair with a text conId, as `universe import` files it': (
        dict(imported=[filed(conId='12087807')]), EUR_GBP, [THE_PAIR]),
    'the pair with conId 0': (dict(portfolio=[filed(conId=0)]), EUR_GBP, [THE_PAIR]),
    'the pair with a negative conId': (dict(portfolio=[filed(conId=-12087807)]), EUR_GBP, [THE_PAIR]),
    'the pair with True for a conId': (dict(portfolio=[filed(conId=True)]), EUR_GBP, [THE_PAIR]),
    # nothing under the base: its USD pair is asked of IB first, as before the fix
    'the pair as a stock': (dict(portfolio=[dict(AMD, symbol='EUR', currency='GBP')]), EUR_GBP, [BASE_USD, THE_PAIR]),
    'a row filed under the six letters': (dict(imported=[SIX_LETTERS]), EUR_GBP, [BASE_USD, THE_PAIR]),
    'the reversed pair': (dict(portfolio=[pair_row('GBP', 'EUR')]), EUR_GBP, [BASE_USD, THE_PAIR]),
    'nothing': ({}, EUR_GBP, [BASE_USD, THE_PAIR]),
}


@pytest.mark.parametrize('function', ['snapshot', 'quote'])
@pytest.mark.parametrize('stored', sorted(WHAT_IS_STORED))
def test_whatever_the_catalogue_holds_a_quote_is_fetched_only_for_the_pair_labelled(accessor, stored, function):
    """The other source of rows: what the catalogue answers the base currency with. A row is
    the pair when it is a CASH row with an integer conId above zero whose symbol and currency
    are the pair's, compared whole - then it is the contract quoted, and IB is not asked. Two
    such rows with different conIds are refused. Anything else - another pair, a lower-case
    currency, the text conId `mmr universe import` files, a stock, a row filed under the six
    letters - is not the pair: IB is asked for it and ITS contract is quoted."""
    universes, expected, asked = WHAT_IS_STORED[stored]
    service = memory_service(accessor, universes, idealpro)
    sdk = sdk_for(service)
    call = (lambda: sdk.forex_snapshot('EURGBP')) if function == 'snapshot' else (lambda: sdk.forex_quote('EUR', 'GBP'))
    with quiet_logs():
        if expected:
            assert call()['pair'] == 'EUR/GBP'
        else:
            with pytest.raises(ValueError, match='No quote for EUR/GBP: more than one contract is listed for that '
                                                 r'pair \(conIds \[12087807, 12087999\]\)'):
                call()
    assert tuple(quoted(service)) == expected
    assert service.local_questions == [('EUR', '', '', 'CASH')]
    assert service.asked_of_ib() == asked


# ---------------------------------------------------------------------------
# 4. The question: what a quote asks the catalogue is what it asked before the fix
# ---------------------------------------------------------------------------

# conIds 4721 (BHP) and 4391 (AMD) are known to the catalogue; EUR.GBP is held.
KNOWN = dict(portfolio=[EURGBP, BHP_ADR], watch=[AMD])
EUR = [('EUR', '', '', 'CASH')]
ASKED = {
    # name: (the call, is it typed into the CLI - which switches the numeric-symbol guard on -,
    #        the questions put to the catalogue, in order, and whether the guard refuses the call)
    'a pair': (('snapshot', 'EURGBP'), False, EUR, False),
    'a pair, typed into the CLI in lower case with a slash': (('snapshot', 'eur/gbp'), True, EUR, False),
    'a pair with the vendor prefix': (('snapshot', 'C:EURUSD'), True, EUR, False),
    'another pair of the same base': (('snapshot', 'EURJPY'), True, EUR, False),
    'forex quote': (('quote', 'eur', 'gbp'), True, EUR, False),
    'a USD-base pair': (('snapshot', 'USDJPY'), True, [('USD', '', '', 'CASH')], False),
    'a pair IB lists the other way round': (('snapshot', 'GBPEUR'), True, [('GBP', '', '', 'CASH')], False),
    # Digits. The CLI's guard asks whether the BASE spells a conId the catalogue knows ...
    'four digits that are a known conId, typed into the CLI': (('snapshot', '4721'), True, [(4721, '', '', '')], True),
    'the same through forex quote': (('quote', '4721', 'USD'), True, [(4721, '', '', '')], True),
    'four digits that are no known conId, typed into the CLI': (
        ('snapshot', '4722'), True, [(4722, '', '', ''), ('4722', '', '', 'CASH')], False),
    'four digits handed over by a program': (('snapshot', '4721'), False, [('4721', '', '', 'CASH')], False),
    # ... and six digits are read as a pair of two three-digit texts, so the conId asked for is
    # the one the first three spell (4) - never the one the six spell (4721, BHP)
    'six digits that spell a known conId, typed into the CLI': (
        ('snapshot', '004721'), True, [(4, '', '', ''), ('004', '', '', 'CASH')], False),
    'the same six digits through forex quote': (
        ('quote', '004', '721'), True, [(4, '', '', ''), ('004', '', '', 'CASH')], False),
    'six digits, the first three of them zero': (('snapshot', '000721'), True, [('000', '', '', 'CASH')], False),
}


@pytest.mark.parametrize('name', sorted(ASKED))
def test_a_quote_asks_the_catalogue_what_it_asked_before_the_fix(accessor, name):
    """The questions put to trader_service's catalogue, written out. They are the ones the two
    functions put before the fix - their base currency, as `MMR.resolve` asks for it: the
    numeric-symbol guard's conId question first when the text is typed into the CLI, then the
    base with the security type CASH - and no other. In particular not the pair's six-letter
    text (the first version of the fix asked for it: `EURGBP`), and not the conId six digits
    spell (that version handed the guard `004721`, so the service was asked for, and
    remembered, conId 4721 - a strategy's holding).

    Only the questions are asserted, and the guard's own refusal - not what the call answers,
    which is the subject of every other test here - so this test says the same on the tree
    before the fix: it passes there unchanged."""
    (function, *texts), from_the_cli, questions, refused_by_the_guard = ASKED[name]
    service = memory_service(accessor, KNOWN, idealpro)
    sdk = sdk_for(service)
    sdk.numeric_symbol_guard = from_the_cli                # what the CLI dispatcher switches on
    call = (lambda: sdk.forex_snapshot(*texts)) if function == 'snapshot' else (lambda: sdk.forex_quote(*texts))
    with quiet_logs():
        if refused_by_the_guard:
            with pytest.raises(ValueError, match=r"'4721' is ambiguous: it is the conId of BHP \(NYSE\)"):
                call()
            assert service.snapshots == [] and service.ib_requests == []
        else:
            with contextlib.suppress(ValueError):
                call()
    assert service.local_questions == questions


def the_lookup_before_the_fix(sdk, base: str):
    """The one line with which both functions resolved their contract before the fix, as it
    stood: ``contract = self._resolve_contract(base, sec_type='CASH')``. (``_resolve_contract``
    and ``resolve`` are not touched by the fix.) What it refused is not this sweep's subject."""
    with contextlib.suppress(ValueError):
        sdk._resolve_contract(base, sec_type='CASH')


def remembered(service) -> list:
    """What the service's catalogue lookup will go on answering from memory: the questions it
    has a remembered answer for (``UniverseAccessor`` keeps them until it writes a universe)."""
    return sorted((kind.__name__, str(symbol), exchange, universe, sec_type)
                  for kind, symbol, exchange, universe, sec_type in service.accessor._resolver_cache)


# Texts for `forex snapshot` and text pairs for `forex quote`: pairs in every spelling, digits
# of every length (known conIds, unknown ones, with leading zeros), and texts that are no pair.
# One currency alone is not among them (decision 21b; its own test is at the end).
SNAPSHOT_TEXTS = ['EURGBP', 'eur/gbp', 'C:EURUSD', 'EUR/USD', 'USDJPY', 'GBPEUR', 'GBPUSD', 'XXXYYY', 'AMDUSD',
                  '4721', '4391', '4722', '004721', '004391', '472100', '000721', '12087807', '999001', '0', '00',
                  'EU', 'EURGBPX', 'EUR.GBP', 'c:eurgbp', 'EUR-GBP', '']
QUOTE_TEXTS = [('EUR', 'GBP'), ('eur', 'usd'), ('USD', 'JPY'), ('GBP', 'EUR'), ('XXX', 'YYY'), ('4721', 'USD'),
               ('004', '721'), ('4391', '4721'), ('472', '100'), ('EURGBP', 'USD'), ('EUR', ''), ('', 'USD'),
               ('C:EUR', 'USD'), ('AMD', 'USD')]
CATALOGUES = {
    'nothing stored': {},
    'the pair is held': dict(portfolio=[EURGBP]),
    'two pairs of the base are held': dict(portfolio=[EURUSD, EURGBP]),
    'stocks whose conIds the digits spell, and a held pair': dict(portfolio=[EURGBP, BHP_ADR], watch=[AMD]),
    'rows filed under the six letters and under the digits': dict(
        portfolio=[EURUSD], imported=[SIX_LETTERS, dict(AMD, con_id=4, symbol='4721'),
                                      dict(SIX_LETTERS, con_id=999002, symbol='004', currency='721')]),
}


def test_a_quote_asks_and_leaves_behind_exactly_what_the_lookup_before_the_fix_did(tmp_path):
    """Every text x every catalogue x the CLI's guard on and off, both functions, against the
    lookup they used before the fix run on a twin service over the same catalogue. The quote
    puts the SAME questions to the catalogue, in the same order, and is served the same rows;
    the service REMEMBERS the same answers afterwards (what a later order would be answered
    with from memory, BUG-96); and IB is asked the same questions first - then at most one
    more, for exactly the pair. 400 calls; none of the comparisons depends on what the call
    answered. In 71 of them the service is left remembering something, and in 60 the guard
    asked for a conId: the sweep is not about calls that leave nothing behind."""
    twins = [UniverseAccessor(str(tmp_path / f'unused-{index}.duckdb'), LIBRARY) for index in range(2)]
    compared = collections.Counter()
    calls = [('snapshot', (text,)) for text in SNAPSHOT_TEXTS] + [('quote', texts) for texts in QUOTE_TEXTS]
    with quiet_logs():
        for (function, texts), (where, universes), guard in itertools.product(calls, CATALOGUES.items(), (False, True)):
            now, before = (memory_service(twin, universes, idealpro) for twin in twins)
            sdk = sdk_for(now)
            sdk.numeric_symbol_guard = guard
            with contextlib.suppress(ValueError):
                sdk.forex_snapshot(*texts) if function == 'snapshot' else sdk.forex_quote(*texts)
            base, quote = MMR._parse_forex_pair(texts[0]) if function == 'snapshot' else (
                texts[0].upper(), texts[1].upper())
            old = sdk_for(before)
            old.numeric_symbol_guard = guard
            the_lookup_before_the_fix(old, base)

            said = f'forex {function} {texts} (guard {guard}; {where})'
            assert now.local_questions == before.local_questions, said
            assert now.local_answers == before.local_answers, said
            assert remembered(now) == remembered(before), said
            first, more = now.asked_of_ib()[:len(before.ib_requests)], now.asked_of_ib()[len(before.ib_requests):]
            assert first == before.asked_of_ib(), said
            assert more in ([], [(base, 'CASH', 'IDEALPRO', quote)]), said
            compared[function] += 1
            compared['something was remembered'] += bool(remembered(now))
            compared['a conId was asked for'] += any(type(question[0]) is int for question in now.local_questions)
    assert (compared['snapshot'], compared['quote']) == (len(SNAPSHOT_TEXTS) * 10, len(QUOTE_TEXTS) * 10) == (260, 140)
    assert (compared['something was remembered'], compared['a conId was asked for']) == (71, 60), compared


# ---------------------------------------------------------------------------
# 5. Named cases, on a DuckDB file and through the CLI
# ---------------------------------------------------------------------------

@pytest.fixture
def db(tmp_path):
    return str(tmp_path / 'catalogue.duckdb')


def service_for(db, ib=idealpro, **universes) -> Service:
    accessor = UniverseAccessor(db, LIBRARY)
    for name, rows in universes.items():
        accessor.update(Universe(name, [definition(**row) for row in rows]))
    return Service(accessor, ib=ib)


def quote_of_eur_gbp(sdk, function: str) -> dict:
    return sdk.forex_snapshot('EURGBP') if function == 'snapshot' else sdk.forex_quote('EUR', 'GBP')


@pytest.mark.parametrize('function', ['snapshot', 'quote'])
def test_today_what_trader_service_remembers_after_a_quote_is_what_it_remembered_before_the_fix(db, function):
    """TODAY's behaviour of the SERVICE, pinned by name (BUG-96; owner decision 46 makes a
    running service see another process's catalogue edit, and this test is then rewritten).
    What this unit owes is the second half of the name. A quote of EUR/GBP is answered; then
    another process empties the catalogue, and the service is not told. It goes on answering
    `EUR` with the held pair's row - as it did after a quote before the fix, and as it does
    after `sell EUR --sectype CASH` - and it remembers NOTHING else: not the six-letter text,
    not a conId. A later order therefore resolves exactly as it did before the fix
    (tests/test_forex_quote_orders_at_the_broker.py, at the broker)."""
    service = service_for(db, portfolio=[EURGBP, BHP_ADR], imported=[SIX_LETTERS])
    assert quote_of_eur_gbp(sdk_for(service), function)['pair'] == 'EUR/GBP'
    another_process = UniverseAccessor(db, LIBRARY)
    for name in ('portfolio', 'imported'):
        another_process.update(Universe(name, []))
    assert another_process.resolve_symbol('EUR', sec_type='CASH') == []          # what a new process reads
    with quiet_logs():
        answered = service.accessor.resolve_symbol('EUR', sec_type='CASH')
        assert [(row.symbol, row.currency, row.conId) for row in answered] == [('EUR', 'GBP', 12087807)]
        assert service.accessor.resolve_symbol('EURGBP', sec_type='CASH') == []
        assert service.accessor.resolve_symbol(999001) == [] and service.accessor.resolve_symbol(4721) == []
    assert remembered(service) == [('str', 'EUR', '', '', 'CASH')]


ONE_WARNING = ["Symbol 'EUR' not found in local universe DB"]
COSTS = {
    # name: (what the catalogue holds, the pair asked for, what IB is asked, the service's WARNINGs)
    'the pair is stored, alone or beside other pairs of its base': (
        [EURUSD, EURGBP], ('EUR', 'GBP'), [], []),
    'other pairs of the base are stored, the pair is not': ([EURUSD], ('EUR', 'GBP'), [THE_PAIR], []),
    'nothing is stored for the base and the pair is quoted in USD': ([], ('EUR', 'USD'), [BASE_USD], ONE_WARNING),
    'nothing is stored for the base and the pair is quoted in another currency': (
        [], ('EUR', 'GBP'), [BASE_USD, THE_PAIR], ONE_WARNING),
    'nothing is stored for the base and IB does not list the pair': (
        [], ('EUR', 'XXX'), [BASE_USD, ('EUR', 'CASH', 'IDEALPRO', 'XXX')], ONE_WARNING),
    'nothing is stored and IB lists no USD pair of the base either': (
        [], ('XXX', 'USD'), 2 * [('XXX', 'CASH', 'IDEALPRO', 'USD')], ["Symbol 'XXX' not found in local universe DB"]),
}


@pytest.mark.parametrize('function', ['snapshot', 'quote'])
@pytest.mark.parametrize('name', sorted(COSTS))
def test_what_one_quote_costs(db, caplog, name, function):
    """The price of one IB-source quote, as the fix's commit states it. The catalogue is asked
    ONE question, for the base currency (as before the fix). IB is asked for contract details
    at most twice: for the base's USD pair when the catalogue holds no pair of that base (the
    question the lookup before the fix put, with the WARNING trader_service logs for a symbol
    it does not hold), and for the pair itself unless the answer so far is that pair. A pair
    the catalogue stores costs no request at all, as before the fix; the one question that is
    put twice is a USD pair IB does not list."""
    rows, (base, quote), asked, warnings = COSTS[name]
    service = service_for(db, portfolio=rows)
    sdk = sdk_for(service)
    with caplog.at_level(logging.WARNING), contextlib.suppress(ValueError):
        sdk.forex_snapshot(f'{base}{quote}') if function == 'snapshot' else sdk.forex_quote(base, quote)
    assert service.local_questions == [(base, '', '', 'CASH')]
    assert service.asked_of_ib() == asked
    assert [record.getMessage().split(' — ')[0] for record in caplog.records
            if record.levelno >= logging.WARNING] == warnings


@pytest.mark.parametrize('pair,base,quote', [('GBPEUR', 'GBP', 'EUR'), ('JPYUSD', 'JPY', 'USD'),
                                             ('GBP/EUR', 'GBP', 'EUR'), ('C:JPYGBP', 'JPY', 'GBP')])
def test_a_pair_ib_lists_only_the_other_way_round_is_refused_and_nothing_is_quoted(db, capsys, monkeypatch,
                                                                                   pair, base, quote):
    """NEWLY REFUSED by the fix: IDEALPRO lists EUR.GBP, USD.JPY and GBP.JPY, never GBP.EUR,
    JPY.USD or JPY.GBP. The request names the pair and gets 'Could not resolve symbol' - before
    the fix it got the base's USD pair (GBP.USD under the label GBP/EUR) or failed on USD.USD.
    The same through `mmr forex snapshot` / `mmr forex quote`: a failure, no data, no quote."""
    assert (quote, base) in IDEALPRO_PAIRS and (base, quote) not in IDEALPRO_PAIRS
    service = service_for(db, portfolio=[EURGBP])
    sdk = sdk_for(service)
    with pytest.raises(ValueError, match=f'Could not resolve symbol: {base}{quote}'):
        sdk.forex_snapshot(pair)
    with pytest.raises(ValueError, match=f'Could not resolve symbol: {base}{quote}'):
        sdk.forex_quote(base, quote)
    assert service.snapshots == []
    # each call: the base's USD pair (nothing is stored for the base), then the pair itself
    assert service.asked_of_ib() == 2 * [(base, 'CASH', 'IDEALPRO', 'USD'), (base, 'CASH', 'IDEALPRO', quote)]

    from trader import mmr_cli
    catalogue_config(monkeypatch, db)
    for argv in (('forex', 'snapshot', pair.lower(), '--source', 'ib'),
                 ('forex', 'quote', base.lower(), quote.lower(), '--source', 'ib')):
        monkeypatch.setattr(mmr_cli, '_exit_code', 0)
        monkeypatch.setattr(mmr_cli, '_json_mode', mmr_cli._json_mode)
        capsys.readouterr()
        args = mmr_cli.build_parser().parse_args(['--json', *argv])
        with quiet_logs():
            mmr_cli.dispatch(sdk_for(service), args)
        printed = capsys.readouterr()
        assert printed.out.strip() == ''                       # no JSON document: there is no quote
        assert f'Could not resolve symbol: {base}{quote}' in ' '.join(printed.err.split())
        assert mmr_cli._exit_code == 1                         # what a one-shot `mmr` exits with
    assert service.snapshots == []


def test_a_base_with_two_stored_pairs_is_answered_with_the_pair_asked_for(db):
    """NEWLY ANSWERED by the fix: with EUR.USD and EUR.GBP both held, every EUR quote was
    'Ambiguous contract' (two rows answer the base currency). Each pair now has its own quote,
    picked out of those two rows: IB is not asked."""
    for function in ('snapshot', 'quote'):
        for base, quote in (('EUR', 'USD'), ('EUR', 'GBP')):
            service = service_for(db, portfolio=[EURUSD, EURGBP])
            sdk = sdk_for(service)
            answer = sdk.forex_snapshot(f'{base}{quote}') if function == 'snapshot' else sdk.forex_quote(base, quote)
            assert answer['pair'] == f'{base}/{quote}'
            assert quoted(service) == [(base, quote, IDEALPRO_PAIRS[(base, quote)], 'CASH', 'IDEALPRO')]
            assert service.ib_requests == []


@pytest.mark.parametrize('held', [(EURGBP,), (EURUSD,), ()], ids=['the pair is held', 'another pair of the base is held',
                                                                  'nothing is held'])
@pytest.mark.parametrize('row_currency', ['GBP', 'USD'])
@pytest.mark.parametrize('function', ['snapshot', 'quote'])
def test_a_row_filed_under_the_six_letter_text_is_never_asked_for_and_never_quoted(db, function, row_currency, held):
    """A catalogue row whose SYMBOL is `EURGBP` and whose conId is an integer (IB's own rows are
    filed under the base currency; this one only code that writes definitions directly can
    store - the row `mmr universe import` files is the next test). A quote never asks the
    catalogue for the six-letter text, so the row cannot answer: the quote of EUR/GBP is
    EUR.GBP's own, whatever currency the row names and whatever is held, and the service is
    left remembering nothing about the row. (An ORDER spelled `EURGBP` does ask for the text,
    and while the row is stored it is an order for the row - BUG-71, not this unit's.)"""
    junk = dict(SIX_LETTERS, currency=row_currency)
    service = service_for(db, portfolio=list(held), imported=[junk])
    with quiet_logs():
        assert quote_of_eur_gbp(sdk_for(service), function)['pair'] == 'EUR/GBP'
    assert quoted(service) == [('EUR', 'GBP', 12087807, 'CASH', 'IDEALPRO')]
    assert service.local_questions == [('EUR', '', '', 'CASH')]
    assert [key for key in remembered(service) if 'EURGBP' in key or '999001' in key] == []


@pytest.mark.parametrize('function', ['snapshot', 'quote'])
def test_a_row_universe_import_filed_under_the_six_letter_text_is_never_asked_for_either(db, function):
    """The row `mmr universe import` really files for a CSV line `EURGBP,CASH,999001,...`: every
    field text, the conId included (BUG-91). A quote does not ask for it either: EUR/GBP is
    answered with EUR.GBP's quote, as before the fix. (The first version of the fix asked the
    catalogue for the six-letter text, was answered with this row and refused the quote - and
    left the service remembering the row.) What the row does to an ORDER is unchanged and not
    this unit's: while it is stored `sell EURGBP --sectype CASH` is refused, the catalogue
    answering the text with a row whose conId the resolver never matches."""
    service = service_for(db, portfolio=[EURGBP])
    service.accessor.update_from_csv_str(
        'imported', 'symbol,secType,conId,exchange,primaryExchange,currency\nEURGBP,CASH,999001,IDEALPRO,,GBP\n')
    filed_row, = service.accessor.get('imported').security_definitions
    assert (filed_row.symbol, filed_row.secType, filed_row.conId, filed_row.currency) == ('EURGBP', 'CASH', '999001', 'GBP')
    sdk = sdk_for(service)
    assert quote_of_eur_gbp(sdk, function)['pair'] == 'EUR/GBP'
    assert quoted(service) == [('EUR', 'GBP', 12087807, 'CASH', 'IDEALPRO')]
    assert service.local_questions == [('EUR', '', '', 'CASH')]
    with pytest.raises(ValueError, match="No exact contract for 'EURGBP'"):
        sdk.sell('EURGBP', quantity=20_000, market=True, sec_type='CASH')
    assert service.orders == []


@pytest.mark.parametrize('text', ['c:eurgbp', 'EUR.GBP', 'EURGBP ', 'EURGBPX', 'EU', 'EUR-GBP'])
def test_a_text_the_pair_parser_does_not_read_is_refused_not_quoted_under_a_label_that_is_no_pair(db, text):
    """Passed straight to the SDK (the CLI upper-cases its argument, so the first never
    reaches it from there): a lower-case `c:` prefix, IB's own dotted notation, a trailing
    space, seven letters, two, a dash. The parser reads none of them as a pair, and none is
    quoted - as `buy <text> --sectype CASH` places no order for a text it does not read
    (tests/test_forex_pair_resolution.py). Before the fix `c:eurgbp` was answered with the
    EUR.GBP quote under the label `C:EURGBP/USD`."""
    service = service_for(db, portfolio=[EURGBP])
    with pytest.raises(ValueError):
        sdk_for(service).forex_snapshot(text)
    assert service.snapshots == []


@pytest.mark.parametrize('base,quote', [('C:EUR', 'USD'), ('EUR', ''), ('', 'USD'), ('EUR/', 'USD'), ('EURO', 'USD'),
                                        ('EUR', 'USDX'), ('EUR', 'EUR'), ('EURGBP', 'USD')])
def test_forex_quote_of_two_texts_that_are_not_two_currencies_quotes_nothing(db, base, quote):
    """`forex quote` is handed its two currencies apart and labels the answer `<from>/<to>`.
    When the two texts are not a pair IB lists as written, nothing is quoted - in particular
    not EUR.USD under `C:EUR/USD` or under `EUR/` (an empty quote currency), and not EUR.GBP
    under `EURGBP/USD`, which is what the base-only lookup answered before the fix."""
    service = service_for(db)
    with pytest.raises(ValueError):
        sdk_for(service).forex_quote(base, quote)
    assert service.snapshots == []


def test_the_cli_quotes_the_pair_typed_in_every_spelling_it_documents(db, capsys, monkeypatch):
    """`mmr forex snapshot` with the catalogue holding ANOTHER pair of the base (the state the
    defect needed): every documented spelling, in either case, is the pair's own quote."""
    catalogue_config(monkeypatch, db)
    for typed in ('EURGBP', 'eurgbp', 'EUR/GBP', 'eur/gbp', 'C:EURGBP', 'c:eurgbp'):
        service = service_for(db, portfolio=[EURUSD])
        document = json_cli(sdk_for(service), capsys, 'forex', 'snapshot', typed, '--source', 'ib')
        assert document['data']['pair'] == 'EUR/GBP', typed
        assert quoted(service) == [('EUR', 'GBP', 12087807, 'CASH', 'IDEALPRO')], typed
    service = service_for(db, portfolio=[EURUSD])
    out = run_cli(sdk_for(service), capsys, 'forex', 'quote', 'eur', 'gbp', '--source', 'ib')
    assert 'EUR/GBP' in out and quoted(service) == [('EUR', 'GBP', 12087807, 'CASH', 'IDEALPRO')]


def test_the_vendor_sources_never_reach_the_resolver(db):
    """The fix is in the IB branches alone: a quote from a vendor asks trader_service nothing."""
    from unittest.mock import MagicMock
    service = service_for(db, portfolio=[EURGBP])
    sdk = sdk_for(service)
    sdk._twelvedata_rest_client = MagicMock()
    sdk._twelvedata_rest_client.quote.return_value.as_json.return_value = {'close': '0.8601'}
    sdk._twelvedata_rest_client.exchange_rate.return_value.as_json.return_value = {'rate': 0.8602}
    assert sdk.forex_snapshot('EURGBP', source='twelvedata')['pair'] == 'EUR/GBP'
    assert sdk.forex_quote('EUR', 'GBP', source='twelvedata') == {'pair': 'EUR/GBP', 'last': 0.8602,
                                                                    'timestamp': None}
    sdk._twelvedata_rest_client.quote.assert_called_once_with(symbol='EUR/GBP')
    sdk._twelvedata_rest_client.exchange_rate.assert_called_once_with(symbol='EUR/GBP')
    assert (service.local_questions, service.ib_requests, service.snapshots) == ([], [], [])


# ---------------------------------------------------------------------------
# 6. One currency alone: TODAY's reading, which owner decision 21b will change
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('held', [(), (EURGBP,), (EURUSD, EURGBP)], ids=['nothing held', 'EUR.GBP held',
                                                                           'EUR.USD and EUR.GBP held'])
def test_today_one_currency_alone_is_quoted_as_its_usd_pair_which_decision_21b_will_refuse(db, held):
    """TODAY's behaviour, pinned by name and NOT as the rule: `forex snapshot EUR` reads one
    currency as its USD pair. That completion is the pair parser's (``MMR._parse_forex_pair``),
    which the fix of BUG-95 did not touch; owner decision 21b (2026-12-13) REFUSES a bare
    currency - unit D102 builds the refusal in the pair parser, and this test is then
    rewritten to it.

    What the fix did change for this spelling, and what must survive until then: the quote is
    the LABEL's pair in every catalogue. The label was always EUR/USD; with EUR.GBP held the
    quote under it was EUR.GBP's, and with two EUR pairs held the call was 'Ambiguous'."""
    service = service_for(db, **({'portfolio': list(held)} if held else {}))
    assert sdk_for(service).forex_snapshot('EUR')['pair'] == 'EUR/USD'
    assert quoted(service) == [('EUR', 'USD', 12087792, 'CASH', 'IDEALPRO')]
