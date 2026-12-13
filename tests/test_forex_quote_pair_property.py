"""`forex snapshot` / `forex quote` on the IB source, over ALL pairs: the quote is the labelled pair's or there is none.

tests/test_forex_quote_pair.py holds the eight pairs that pinned BUG-95. This
file states the rule the fix (unit U30) was written to, over everything a
caller can type and everything the catalogue and IB can hold:

    A quote is fetched for ONE contract, and that contract is the pair the
    answer is labelled with: a CASH contract on IDEALPRO whose (symbol,
    currency) is (base, quote). When there is no such contract - IB lists the
    pair the other way round, or not at all; what was resolved is something
    else - the call raises ``ValueError`` and NOTHING is quoted.

What is held or stored never changes that: before the fix the two functions
resolved the base currency alone, so the answer was whichever pair of that
base the catalogue held, else its USD pair, under the label of the pair asked
for (874 of 1,306 quotes in the measurement behind this unit were fetched for
another pair than their label).

Three forms of the statement, strongest first:

  * an exhaustive table: every ordered pair of the eight majors, in every
    spelling `forex snapshot` reads, in four catalogue states, against an
    IDEALPRO that lists each pair in one orientation, as IB does;
  * a Hypothesis property over all ISO 4217 codes and drawn catalogues, each
    against every way IB can list the pair (this way round, the other, both,
    not at all) and both functions;
  * a table of answers IB never gives (another symbol, another currency, the
    reversed pair, every pair of the base): whatever comes back, the rule holds.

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
import itertools
import logging

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from catalogue_harness import (
    AMD, EURGBP, EURUSD, IDEALPRO_PAIRS, LIBRARY, MemoryStore, Service, catalogue_config, definition, details,
    idealpro, json_cli, quiet_logs, run_cli, sdk_for,
)
from trader.data.universe import Universe, UniverseAccessor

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
    """A trader_service that has just started over this catalogue (it remembers nothing)."""
    accessor.library = MemoryStore({name: [definition(**row) for row in rows] for name, rows in universes.items()})
    accessor.invalidate_resolver_cache()
    return Service(accessor, ib=ib)


def quoted(service) -> list:
    """Every contract a quote was fetched for, as (symbol, currency, conId, type, exchange)."""
    return [(c.symbol, c.currency, c.conId, c.secType, c.exchange) for c in service.snapshots]


def ask(service, function: str, base: str, quote: str, spelling: str):
    """One call; returns the label of the answer, or None when the call raised ValueError."""
    sdk = sdk_for(service)
    try:
        answer = sdk.forex_snapshot(spelling) if function == 'snapshot' else sdk.forex_quote(
            *(text.lower() if spelling.islower() else text for text in (base, quote)))
    except ValueError:
        return None
    return answer['pair']


def judge(service, function, base, quote, spelling, listed: bool, where: str):
    """The rule, for one call against an IB that answers what it is asked."""
    label = ask(service, function, base, quote, spelling)
    said = f'forex {function} {spelling!r} ({where}; IB lists {base}.{quote}: {listed})'
    if listed:
        assert label == f'{base}/{quote}', f'{said}: labelled {label!r}'
        assert quoted(service) == [(base, quote, con_id(base, quote), 'CASH', 'IDEALPRO')], (
            f'{said}: quoted {quoted(service)}')
    else:
        assert label is None, f'{said}: answered under the label {label!r}'
        assert quoted(service) == [], f'{said}: a quote was fetched for {quoted(service)}'
    # the cost of every call, answered or not: ONE question put to IB, for exactly this pair
    assert service.asked_of_ib() == [(base, 'CASH', 'IDEALPRO', quote)], f'{said}: IB was asked {service.asked_of_ib()}'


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
    functions were answered with before the fix."""
    other = another_quote(base, quote)
    return {
        'nothing stored': {},
        'another pair of the base is held': dict(portfolio=[pair_row(base, other)]),
        'the pair and another pair of the base are held': dict(
            portfolio=[pair_row(base, quote), pair_row(base, other)]),
        'the reversed pair is held and a STOCK is filed under the six letters': dict(
            portfolio=[pair_row(quote, base)],
            watch=[dict(AMD, con_id=31_000_000 + con_id(base, quote) % 1_000_000, symbol=f'{base}{quote}')]),
    }


def test_the_table_is_the_size_it_says():
    ordered = list(itertools.permutations(MAJORS, 2))
    assert (len(ordered), len(LISTED_MAJORS), len([pair for pair in ordered if pair in LISTED_MAJORS])) == (56, 28, 28)
    assert all((quote, base) in LISTED_MAJORS for base, quote in ordered if (base, quote) not in LISTED_MAJORS)
    assert len(set(con_id(*pair) for pair in ordered)) == 56
    assert {('EUR', 'USD'), ('EUR', 'GBP'), ('USD', 'JPY'), ('GBP', 'JPY'), ('AUD', 'JPY')} <= LISTED_MAJORS
    assert len(spellings('EUR', 'GBP')) == len(set(spellings('EUR', 'GBP'))) == 5


@pytest.mark.parametrize('function', ['snapshot', 'quote'])
def test_every_ordered_pair_of_the_majors_is_quoted_as_labelled_or_not_at_all(accessor, function):
    """EVERY ordered pair of the eight majors (56), every spelling, four catalogue states,
    against an IDEALPRO that lists each pair one way round. The 28 listed orientations are
    quoted as labelled - the USD-base ones (USD.JPY, USD.CAD, USD.CHF: 'Could not resolve symbol:
    USD' before the fix), and a base with two stored pairs ('Ambiguous contract' before) among
    them. The 28 others (GBPEUR, JPYUSD ...) are refused and nothing is quoted: before the fix
    the base's USD pair, or its stored pair, came back under their label."""
    counted = collections.Counter()
    with quiet_logs():
        for base, quote in itertools.permutations(MAJORS, 2):
            listed = (base, quote) in LISTED_MAJORS
            for where, universes in states(base, quote).items():
                # `forex quote` takes the two currencies apart: its spellings are their two cases
                for spelling in (spellings(base, quote) if function == 'snapshot' else
                                 [f'{base}{quote}', f'{base}{quote}'.lower()]):
                    service = memory_service(accessor, universes, idealpro_listing(LISTED_MAJORS))
                    judge(service, function, base, quote, spelling, listed, where)
                    counted[listed] += 1
    per_pair = 4 * (5 if function == 'snapshot' else 2)
    assert counted == {True: 28 * per_pair, False: 28 * per_pair}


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
    nothing was quoted, which happens exactly when IB does not list the pair this way round.
    IB is asked one question, for exactly the pair.

    The test counts what it drew and fails unless a catalogue holding ANOTHER pair of the
    base (the state the defect needed) and one holding the pair itself were common."""
    examples, seen = 150, collections.Counter()

    @settings(max_examples=examples, deadline=None)
    @given(world=worlds())
    def check(world):
        base, quote, others, universes, typed = world
        for listing in LISTINGS:
            listed = {(base, quote)} if listing in ('this way round', 'both ways round') else set()
            listed |= {(quote, base)} if listing in ('the other way round', 'both ways round') else set()
            # `listing` alone says whether IB lists THIS pair, and which way round
            listed |= {(base, other) for other in others} | ({(base, 'USD')} if 'USD' not in (base, quote) else set())
            for function in ('snapshot', 'quote'):
                service = memory_service(accessor, universes, idealpro_listing(listed))
                with quiet_logs():
                    judge(service, function, base, quote, typed[function], (base, quote) in listed,
                          f'catalogue {universes}; IB lists the pair {listing}')
                seen['listed' if (base, quote) in listed else 'not listed'] += 1
        pairs_stored = [(row['symbol'], row['currency'])
                        for rows in universes.values() for row in rows if row.get('sec_type') == 'CASH']
        another = any(symbol == base and currency != quote for symbol, currency in pairs_stored)
        seen['another pair of the base stored'] += another
        seen['the pair itself stored'] += (base, quote) in pairs_stored
        event(f'another pair of the base is stored: {another}')

    check()
    assert seen['listed'] == seen['not listed'] >= 4 * examples, seen
    assert seen['another pair of the base stored'] >= examples // 4, seen
    assert seen['the pair itself stored'] >= examples // 4, seen


# ---------------------------------------------------------------------------
# 3. Answers IB never gives: whatever comes back, the rule holds
# ---------------------------------------------------------------------------

def lying(*rows):
    """An IB that answers EVERY question about a pair with these rows, whatever was asked."""
    return lambda contract: [details(**row) for row in rows] if contract.secType == 'CASH' else []


EUR_GBP = (('EUR', 'GBP', 12087807, 'CASH', 'IDEALPRO'),)
WHAT_COMES_BACK = {
    # name: (the rows IB answers with, the contract quoted for a request of EUR/GBP - () = refused)
    'the pair asked for': ([EURGBP], EUR_GBP),
    'every pair of the base, the one asked for among them': ([EURUSD, EURGBP, pair_row('EUR', 'JPY')], EUR_GBP),
    'another pair of the base': ([EURUSD], ()),
    'the reversed pair': ([pair_row('GBP', 'EUR')], ()),
    'the right quote currency under another symbol': ([dict(EURGBP, symbol='EUX')], ()),
    'the right quote currency under the six letters as its symbol': ([dict(EURGBP, symbol='EURGBP')], ()),
    'the pair in lower case': ([dict(EURGBP, currency='gbp')], ()),
    'two contracts for the pair': ([EURGBP, dict(EURGBP, con_id=12087999)], ()),
    'a stock': ([dict(AMD, symbol='EUR', currency='GBP')], ()),
    'nothing': ([], ()),
}


@pytest.mark.parametrize('function', ['snapshot', 'quote'])
@pytest.mark.parametrize('answer', sorted(WHAT_COMES_BACK))
def test_whatever_ib_answers_a_quote_is_fetched_only_for_the_pair_labelled(accessor, answer, function):
    """IB honours the currency it is asked for; the functions do not rely on it. Whatever rows
    come back, the one contract quoted is EUR.GBP itself - picked out of several pairs of the
    base when it is among them - or the call raises and nothing is quoted: never the first
    row, never a row with the right currency under another symbol."""
    rows, expected = WHAT_COMES_BACK[answer]
    service = memory_service(accessor, {}, lying(*rows))
    sdk = sdk_for(service)
    call = (lambda: sdk.forex_snapshot('EURGBP')) if function == 'snapshot' else (lambda: sdk.forex_quote('EUR', 'GBP'))
    if expected:
        assert call()['pair'] == 'EUR/GBP'
    else:
        with pytest.raises(ValueError):
            call()
    assert tuple(quoted(service)) == expected


# ---------------------------------------------------------------------------
# 4. Named cases, on a DuckDB file and through the CLI
# ---------------------------------------------------------------------------

@pytest.fixture
def db(tmp_path):
    return str(tmp_path / 'catalogue.duckdb')


def service_for(db, ib=idealpro, **universes) -> Service:
    accessor = UniverseAccessor(db, LIBRARY)
    for name, rows in universes.items():
        accessor.update(Universe(name, [definition(**row) for row in rows]))
    return Service(accessor, ib=ib)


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
    assert set(service.asked_of_ib()) == {(base, 'CASH', 'IDEALPRO', quote)}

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
    'Ambiguous contract' (two rows answer the base currency). Each pair now has its own quote."""
    for function in ('snapshot', 'quote'):
        for base, quote in (('EUR', 'USD'), ('EUR', 'GBP')):
            service = service_for(db, portfolio=[EURUSD, EURGBP])
            sdk = sdk_for(service)
            answer = sdk.forex_snapshot(f'{base}{quote}') if function == 'snapshot' else sdk.forex_quote(base, quote)
            assert answer['pair'] == f'{base}/{quote}'
            assert quoted(service) == [(base, quote, IDEALPRO_PAIRS[(base, quote)], 'CASH', 'IDEALPRO')]


@pytest.mark.parametrize('row_currency', ['GBP', 'USD'])
@pytest.mark.parametrize('function', ['snapshot', 'quote'])
def test_a_row_filed_under_the_six_letter_text_is_never_quoted_under_the_pairs_label(db, function, row_currency):
    """A catalogue row whose SYMBOL is `EURGBP` and whose conId is an integer (IB's own rows are
    filed under the base currency; this one only code that writes definitions directly can
    store - the row `mmr universe import` files is the next test). The catalogue answers the
    six-letter text with it before IB is asked, and the resolver compares the currency of a
    text request and never its symbol - so with the pair's own quote currency the row would
    be quoted under the label EUR/GBP. It is not: the call names what was resolved and quotes
    nothing. (With another currency the resolver's own currency requirement already refuses it.)"""
    junk = dict(con_id=999001, symbol='EURGBP', exchange='IDEALPRO', primary='', currency=row_currency,
                sec_type='CASH')
    service = service_for(db, portfolio=[EURGBP], imported=[junk])
    sdk = sdk_for(service)
    with pytest.raises(ValueError) as refusal:
        sdk.forex_snapshot('EUR/GBP') if function == 'snapshot' else sdk.forex_quote('eur', 'gbp')
    assert service.snapshots == []
    if row_currency == 'GBP':
        said = str(refusal.value)
        assert said.startswith('No quote for EUR/GBP')
        assert 'EURGBP.GBP' in said and '999001' in said        # what WAS resolved, so it can be found


@pytest.mark.parametrize('function', ['snapshot', 'quote'])
def test_a_row_universe_import_filed_under_the_six_letter_text_is_never_quoted_either(db, function):
    """The row `mmr universe import` really files for a CSV line `EURGBP,CASH,999001,...`: every
    field text, the conId included (BUG-91). The catalogue answers the six-letter text with it,
    the resolver never matches a conId that is not an int, and the call is refused there ('No
    exact contract') - nothing is quoted, from the row or from IB. While such a row is stored
    the pair has no IB-source quote (and `buy / sell EURGBP --sectype CASH` no order, on the
    tree before the fix as well); before the fix the quote was answered by way of the base."""
    service = service_for(db, portfolio=[EURGBP])
    service.accessor.update_from_csv_str(
        'imported', 'symbol,secType,conId,exchange,primaryExchange,currency\nEURGBP,CASH,999001,IDEALPRO,,GBP\n')
    filed, = service.accessor.get('imported').security_definitions
    assert (filed.symbol, filed.secType, filed.conId, filed.currency) == ('EURGBP', 'CASH', '999001', 'GBP')
    sdk = sdk_for(service)
    with pytest.raises(ValueError, match="No exact contract for 'EURGBP'"):
        sdk.forex_snapshot('EURGBP') if function == 'snapshot' else sdk.forex_quote('EUR', 'GBP')
    assert service.snapshots == []
    with pytest.raises(ValueError, match="No exact contract for 'EURGBP'"):
        sdk.sell('EURGBP', quantity=20_000, market=True, sec_type='CASH')
    assert service.orders == []


def test_the_catalogue_is_asked_for_the_pair_never_for_its_base_and_what_one_quote_costs(db, caplog):
    """The mechanism, and its price as the fix's commit states it. The catalogue is asked for
    the six-letter text - which IB's own rows never carry - so a held pair of the same base
    cannot answer, and the pair is always asked of IB: ONE contract-details request per quote,
    and trader_service's WARNING for a symbol it does not hold, also when that very pair is
    held (before the fix a held pair was answered from the catalogue with neither)."""
    for function in ('snapshot', 'quote'):
        service = service_for(db, portfolio=[EURUSD, EURGBP])
        sdk = sdk_for(service)
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            sdk.forex_snapshot('EURGBP') if function == 'snapshot' else sdk.forex_quote('EUR', 'GBP')
        assert service.local_questions == [('EURGBP', '', '', 'CASH')]
        assert service.local_answers == [[]]
        assert service.asked_of_ib() == [('EUR', 'CASH', 'IDEALPRO', 'GBP')]
        not_held = [record for record in caplog.records
                    if record.levelno == logging.WARNING and "'EURGBP' not found in local universe DB" in
                    record.getMessage()]
        assert len(not_held) == 1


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
                                        ('EUR', 'USDX'), ('EUR', 'EUR')])
def test_forex_quote_of_two_texts_that_are_not_two_currencies_quotes_nothing(db, base, quote):
    """`forex quote` is handed its two currencies apart and labels the answer `<from>/<to>`.
    When the two texts are not a pair IB lists as written, nothing is quoted - in particular
    not EUR.USD under `C:EUR/USD` or under `EUR/` (an empty quote currency), which is what the
    base-only lookup answered before the fix."""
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
# 5. One currency alone: TODAY's reading, which owner decision 21b will change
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
