"""An ambiguous ticker is refused naming EACH LISTING (BUG-71's refusal; owner decision 21a, third clause).

"Local-first, hint binding: name the listing in every order reply; a hint is
binding; an ambiguous bare ticker is refused with both listings." This file is
the last clause, and only that: the refusal of ``MMR._resolve_contract`` used
to read ``Ambiguous contract 'BHP': conIds [4036812, 4721]; specify conId or
exact exchange/currency`` - two numbers, and nothing that says which is the
Sydney share and which the New York ADR, or what to type. It now says, for
each candidate, ``SYMBOL on VENUE in CCY (SECTYPE) [conId N]`` (the venue is
the LISTING venue where the row names one, else its route), keeps the sentence
``Ambiguous contract 'BHP': conIds [4036812, 4721];`` whole, and ends with how
one is chosen.

Three parts:

1. the text (these fail on the tree before the change);
2. everything else `_resolve_contract` answers is what it answered before: the
   same contract, the same refusal and the same questions to IB, for a table
   measured on the tree before the change (these pass on both trees);
3. exits in the state the refusal is given in - both listings stored, one of
   them held - through the real CLI, SDK, trader and executor down to a
   recording broker (``catalogue_order_world``): what reaches the broker is
   what reached it before (these pass on both trees; the one test of the
   answer's text does not).

Where each listing is described matters and is pinned here: BEFORE the word
``conIds``. A property of the spec (tests/invariants/test_venue_collapse.py)
reads every number after that word as a candidate conId, tickers and venues
contain digits (`4391` is a Tokyo ticker, `IBIS2` a venue), and a description
after the list would be read as naming a third instrument. For the same reason
the command the refusal ends with holds no ticker.

The other half of decision 21a's "a hint is binding" (a currency hint applied
to rows already stored) is NOT built by this change, and nothing here pins it.
"""
from __future__ import annotations

import re

import pytest

import test_catalogue_writers_exits_at_the_broker as at_the_broker
from catalogue_harness import (
    BHP_ADR, BHP_ASX, ES_DEC, ES_JUN, ES_MAR, EURGBP, EURUSD, LIBRARY, STM_MILAN, STM_PARIS,
    STM_PARIS_LINE_2, TOKYO_4391, Service, definition, listings, sdk_for,
)
from trader.data.universe import Universe, UniverseAccessor

SENTENCE = "Ambiguous contract 'BHP': conIds [4036812, 4721];"
SYDNEY = 'BHP on ASX in AUD (STK) [conId 4036812]'
NEW_YORK = 'BHP on NYSE in USD (STK) [conId 4721]'
HOW = ('name one listing with --exchange / --currency, or by its conId '
       '(for a position: `mmr close --conid N`)')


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


def numbers_after_the_word_conids(text: str) -> set:
    """As the spec reads a refusal (tests/invariants/test_venue_collapse.py)."""
    return {int(n) for n in re.findall(r'\d+', text.partition('conIds')[2])}


# ---------------------------------------------------------------------------
# 1. The text
# ---------------------------------------------------------------------------

def test_an_ambiguous_ticker_is_refused_naming_each_listing_and_how_to_choose(db):
    """Both BHP listings are stored. The refusal says which conId is which share - symbol,
    listing venue, currency, type - keeps its sentence with the list of conIds whole, and ends
    with the way one is chosen. Nothing is ordered and IB is not asked (local-first, kept)."""
    service = Service(catalogue(db, asx_watch=[BHP_ASX], us_watch=[BHP_ADR]), ib=listings(BHP_ASX, BHP_ADR))
    text = refusal(lambda: sdk_for(service)._resolve_contract('BHP'))
    assert text == f"'BHP' is more than one listing - {SYDNEY}; {NEW_YORK}. `--exchange ASX --currency AUD` names the first of them. {SENTENCE} {HOW}"
    assert sdk_for(service)._resolve_contract('BHP', exchange='ASX', currency='AUD').conId == 4036812     # and they do
    assert service.orders == [] and service.ib_requests == []


def test_an_order_typed_with_an_ambiguous_ticker_is_answered_with_each_listing(db):
    """The same through `buy` and `sell`: the answer an operator reads names both listings, and
    nothing reaches the order RPC."""
    service = Service(catalogue(db, asx_watch=[BHP_ASX], us_watch=[BHP_ADR]))
    sdk = sdk_for(service)
    for order in (lambda: sdk.buy('BHP', quantity=10, market=True), lambda: sdk.sell('BHP', quantity=10, market=True)):
        text = refusal(order)
        assert SYDNEY in text and NEW_YORK in text and SENTENCE in text and HOW in text
    assert service.orders == []


def test_a_number_that_is_no_ticker_is_told_to_be_one():
    """`glance 107113386`, eight times in ten minutes (a called LLM, 2026-12-30): the refusal above says "or by its conId"."""
    sdk = sdk_for(Service(UniverseAccessor.__new__(UniverseAccessor), ib=listings()))
    sdk.resolve = lambda *_, **__: []
    assert 'A number is read as a ticker and not as a conId: name the symbol, with --exchange and --currency' in refusal(lambda: sdk._resolve_contract('107113386'))
    assert 'conId' not in refusal(lambda: sdk._resolve_contract('NOSUCH')) and 'conId' not in refusal(lambda: sdk._resolve_contract('9999', exchange='SEHK'))


def test_the_venue_named_is_the_listing_venue_however_the_row_is_routed(db):
    """The holding as the trader stores it (routed SMART, listed on ASX) and the ADR routed the
    same way: 'on SMART' twice would tell the two apart no better than the conIds did."""
    service = Service(catalogue(db, portfolio=[dict(BHP_ASX, exchange='SMART')],
                                watch=[dict(BHP_ADR, exchange='SMART')]))
    text = refusal(lambda: sdk_for(service)._resolve_contract('BHP'))
    assert SYDNEY in text and NEW_YORK in text and 'SMART' not in text


def test_a_listing_is_named_once_and_only_the_candidates_are_named(db):
    """The Sydney listing is stored twice (two routes) beside the ADR, and the question states
    no hint: two candidates, each described once. With a currency stated, STM in Paris and in
    Milan (both EUR) are the candidates and the dollar line IB also lists is not named."""
    service = Service(catalogue(db, portfolio=[dict(BHP_ASX, exchange='SMART')], watch=[BHP_ASX, BHP_ADR]))
    text = refusal(lambda: sdk_for(service)._resolve_contract('BHP'))
    assert text.count('[conId 4036812]') == 1 and text.count('[conId 4721]') == 1
    assert text.count(' on ') == 2

    dollar_line = dict(con_id=1005, symbol='STM', exchange='NYSE', primary='NYSE', currency='USD', valid='SMART,NYSE')
    other = Service(UniverseAccessor(db + '.stm', LIBRARY), ib=listings(STM_PARIS, STM_MILAN, dollar_line))
    text = refusal(lambda: sdk_for(other)._resolve_contract('STM', currency='EUR'))
    assert 'STM on SBF in EUR (STK) [conId 1001]; STM on BVME in EUR (STK) [conId 1002]' in text
    assert '1005' not in text and 'NYSE' not in text and 'USD' not in text
    assert "Ambiguous contract 'STM': conIds [1001, 1002];" in text


@pytest.mark.parametrize('first', ['EUR.USD stored first', 'EUR.GBP stored first'])
def test_two_pairs_of_one_base_currency_are_told_apart_by_their_quote_currency(db, first):
    """A row that names no listing venue (a currency pair) is described by its route."""
    pairs = [EURUSD, EURGBP] if first.startswith('EUR.USD') else [EURGBP, EURUSD]
    service = Service(catalogue(db, fx=pairs))
    text = refusal(lambda: sdk_for(service)._resolve_contract('EUR', sec_type='CASH'))
    assert 'EUR on IDEALPRO in USD (CASH) [conId 12087792]' in text
    assert 'EUR on IDEALPRO in GBP (CASH) [conId 12087807]' in text
    assert f"Ambiguous contract 'EUR': conIds {[pair['con_id'] for pair in pairs]};" in text


def test_the_months_of_a_future_and_two_lines_on_one_venue_are_named_by_their_conids(db):
    """Where nothing but the conId tells the candidates apart the descriptions are alike, each
    with its own conId - which is what the refusal says a listing can be named by."""
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(ES_DEC, ES_MAR, ES_JUN))
    text = refusal(lambda: sdk_for(service)._resolve_contract('ES', sec_type='FUT'))
    for month in (ES_DEC, ES_MAR, ES_JUN):
        assert f"ES on CME in USD (FUT) [conId {month['con_id']}]" in text
    assert 'by its conId' in text and 'names the first of them' not in text

    lines = Service(catalogue(db + '.stm', watch=[STM_PARIS, STM_PARIS_LINE_2]))
    text = refusal(lambda: sdk_for(lines)._resolve_contract('STM', exchange='SBF', currency='EUR'))
    assert 'STM on SBF in EUR (STK) [conId 1001]; STM on SBF in EUR (STK) [conId 1003]' in text


def test_every_number_after_the_word_conids_is_a_candidate_also_for_a_ticker_that_is_a_number(db):
    """`4391` is a Tokyo ticker, and here another instrument with that ticker is listed on a venue
    whose name ends in a digit. The descriptions carry the ticker and the venue; the spec reads every
    number after the word 'conIds' as a candidate conId (tests/invariants/test_venue_collapse.py),
    so each description stands BEFORE that word and the command after the list names no ticker.
    (A description after the list - or `mmr close 4391 --conid N` - names a third 'conId'.)"""
    second_line = dict(TOKYO_4391, con_id=128221990, exchange='IBIS2', primary='IBIS2', currency='EUR', valid='IBIS2')
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(TOKYO_4391, second_line))
    text = refusal(lambda: sdk_for(service)._resolve_contract('4391'))
    before, word, after = text.partition('conIds')
    assert word and '4391 on TSEJ in JPY (STK) [conId 128221987]' in before
    assert '4391 on IBIS2 in EUR (STK) [conId 128221990]' in before
    assert numbers_after_the_word_conids(text) == {128221987, 128221990}
    assert after == f' [128221987, 128221990]; {HOW}'
    assert 'conIds' not in before and text.count('conIds') == 1


def test_a_candidate_that_states_no_venue_or_currency_is_still_a_refusal_naming_it(db):
    """Two stored rows of one ticker that state no currency (a hand-written import), one of
    them no venue either: the refusal is the same kind, with '?' where the row says nothing."""
    bare = dict(con_id=9001, symbol='XYZ', exchange='', primary='', currency='')
    half = dict(con_id=9002, symbol='XYZ', exchange='LSE', primary='', currency='')
    service = Service(catalogue(db, watch=[bare, half]))
    text = refusal(lambda: sdk_for(service)._resolve_contract('XYZ'))
    assert 'XYZ on ? in ? (STK) [conId 9001]; XYZ on LSE in ? (STK) [conId 9002]' in text
    assert "Ambiguous contract 'XYZ': conIds [9001, 9002];" in text


# ---------------------------------------------------------------------------
# 2. Everything else is answered as before: the contract, the refusal, the questions to IB
# ---------------------------------------------------------------------------

BLANK = dict(BHP_ADR, con_id=4722, currency='')            # a stored row that states no currency
CATALOGUES = {
    'nothing': {}, 'asx': dict(a=[BHP_ASX]), 'both': dict(a=[BHP_ASX], b=[BHP_ADR]),
    'blank': dict(a=[BLANK]), 'blank and asx': dict(a=[BLANK], b=[BHP_ASX]),
}
IB = {'both': listings(BHP_ASX, BHP_ADR), 'adr': listings(BHP_ADR), 'nothing': listings()}
AMBIGUOUS = "Ambiguous contract 'BHP': conIds [4036812, 4721]"
NO_EXACT = "No exact contract for {!r} with sec_type='STK', exchange={!r}, currency={!r}"

# (catalogue, IB, question, hints) -> (the conId, or the refusal; every question put to IB as
# (symbol, type, exchange, currency)). Measured on the tree BEFORE the change, where this test
# passes as it does after it: an ambiguity is compared by its sentence up to the end of the
# list of conIds, every other refusal by its whole text.
AS_BEFORE = [
    ('nothing', 'both', 'BHP', {}, AMBIGUOUS, [('BHP', 'STK', '', '')]),
    ('nothing', 'both', 'BHP', dict(currency='AUD'), 4036812, [('BHP', 'STK', '', 'AUD')]),
    ('nothing', 'both', 'BHP', dict(currency='usd'), "Could not resolve symbol: BHP", [('BHP', 'STK', '', 'usd')]),
    ('nothing', 'both', 'BHP', dict(exchange='ASX', currency='USD'), "Could not resolve symbol: BHP",
     [('BHP', 'STK', 'ASX', 'USD')]),
    ('nothing', 'nothing', 'BHP', {}, "Could not resolve symbol: BHP", [('BHP', 'STK', '', '')]),
    ('nothing', 'both', 4721, {}, 4721, [('', '', '', '')]),
    ('asx', 'both', 'BHP', {}, 4036812, []),
    ('asx', 'both', 'BHP', dict(currency='USD'), 4721, [('BHP', 'STK', '', 'USD')]),
    ('asx', 'both', 'BHP', dict(currency='aud'), 4036812, []),
    ('asx', 'nothing', 'BHP', dict(exchange='ASX', currency='USD'), NO_EXACT.format('BHP', 'ASX', 'USD'),
     [('BHP', 'STK', 'ASX', 'USD')]),
    ('both', 'both', 'BHP', {}, AMBIGUOUS, []),
    ('both', 'both', 'BHP', dict(currency='AUD'), 4036812, []),
    ('both', 'both', 'BHP', dict(exchange='NYSE', currency='USD'), 4721, []),
    ('both', 'both', 'BHP', dict(currency='CAD'), NO_EXACT.format('BHP', '', 'CAD'), [('BHP', 'STK', '', 'CAD')]),
    ('both', 'both', 4721, {}, 4721, []),
    ('both', 'both', 4721, dict(currency='AUD'), NO_EXACT.format(4721, '', 'AUD'), []),
    ('blank', 'adr', 'BHP', {}, 4722, []),
    ('blank', 'adr', 'BHP', dict(currency='USD'), 4721, [('BHP', 'STK', '', 'USD')]),
    ('blank and asx', 'adr', 'BHP', {}, "Ambiguous contract 'BHP': conIds [4722, 4036812]", []),
    ('blank and asx', 'adr', 'BHP', dict(exchange='NYSE'), 4722, []),
]


def outcome(sdk, service, symbol, **hints):
    try:
        answer = sdk._resolve_contract(symbol, **hints).conId
    except ValueError as refused:
        text = str(refused)
        start = text.find('Ambiguous contract')
        answer = text if start < 0 else text[start:text.index(']', start) + 1]
    return answer, service.asked_of_ib()


@pytest.mark.parametrize('stored,ib,symbol,hints,answer,asked', AS_BEFORE, ids=[
    f'{stored} stored, IB lists {ib}: {symbol} {hints or ""}' for stored, ib, symbol, hints, _, _ in AS_BEFORE])
def test_the_contract_the_refusal_and_the_questions_to_ib_are_what_they_were(db, stored, ib, symbol, hints,
                                                                           answer, asked):
    """Only the words of the ambiguity refusal changed: which contract a question resolves to,
    which questions are refused and with what, and what IB is asked - once, never twice - are
    as measured before the change."""
    service = Service(catalogue(db, **CATALOGUES[stored]), ib=IB[ib])
    assert outcome(sdk_for(service), service, symbol, **hints) == (answer, asked)


# ---------------------------------------------------------------------------
# 3. Exits in the state the refusal is given in: what reaches the broker
# ---------------------------------------------------------------------------

# 100 shares of the Sydney listing are held; the catalogue holds it (`portfolio`) AND the ADR
# (a watchlist): the bare ticker is ambiguous. The orders, the world and the rows written out
# are those of tests/test_catalogue_writers_exits_at_the_broker.py.
BOTH_STORED = 'both listings are stored and nothing is typed at the catalogue'
NAMED = ('--exchange', 'ASX', '--currency', 'AUD')
EXITS = ['sell all', 'sell part', 'sell beside a working stop', 'sell across zero',
         'propose, then approve, a sell of all', 'buy to cover a short']


def both_stored(monkeypatch):
    monkeypatch.setitem(at_the_broker.SCENARIOS, BOTH_STORED, dict(
        catalogue=at_the_broker.BOTH, ib=[at_the_broker.HELD, at_the_broker.OTHER], steps=[], means='ambiguous'))


@pytest.mark.parametrize('gate', [False, True], ids=['', 'proposal gate on'])
@pytest.mark.parametrize('order', EXITS)
def test_an_exit_typed_with_the_ambiguous_ticker_sends_what_it_sent_before(tmp_path, monkeypatch, order, gate):
    """A close, a partial close, an exit beside a working stop, an order across zero, an exit
    through propose -> approve and a cover, typed with the bare ticker while two listings are
    stored: refused as before - nothing is sent, nothing is cancelled, and a stop that was
    working under the holding is still working."""
    both_stored(monkeypatch)
    seen = at_the_broker.play(tmp_path, monkeypatch, BOTH_STORED, order, gate)
    sent, cancels, placed, phrase = at_the_broker.expected('ambiguous', order, gate)
    last = seen['commands'][-1]
    assert (seen['sent'], seen['cancels'], last['success']) == (sent, cancels, placed) == ([], [], False), last
    assert phrase == 'Ambiguous contract' and phrase in last['said']
    there = at_the_broker.ORDERS[order].get('there', [])
    assert seen['there'] == there
    assert [row for row in seen['working'] if row[0] == at_the_broker.HELD['con_id']] == [
        (row[0], row[4], row[5], row[6]) for row in there]


@pytest.mark.parametrize('gate', [False, True], ids=['', 'proposal gate on'])
@pytest.mark.parametrize('order', ['sell all', 'sell part', 'sell beside a working stop', 'sell across zero',
                                   'buy to cover a short'])
def test_the_same_exit_with_the_listing_named_goes_out_as_before(tmp_path, monkeypatch, order, gate):
    """What the refusal tells the operator to type - the same command with `--exchange ASX
    --currency AUD` - is the exit: whole, in part, replacing the working stop, and the
    reduction half of an order across zero whose opening half the proposal gate refuses."""
    both_stored(monkeypatch)
    landed = at_the_broker.ORDERS[order]
    command = {'sell all': ('sell', 'BHP', '--market', '--quantity', 100),
               'sell part': ('sell', 'BHP', '--market', '--quantity', 40),
               'sell beside a working stop': ('sell', 'BHP', '--market', '--quantity', 100),
               'sell across zero': ('sell', 'BHP', '--market', '--quantity', 150),
               'buy to cover a short': ('buy', 'BHP', '--market', '--quantity', 100)}[order]
    monkeypatch.setitem(at_the_broker.ORDERS, order, dict(landed, act=at_the_broker.typed(*command, *NAMED)))
    seen = at_the_broker.play(tmp_path, monkeypatch, BOTH_STORED, order, gate)
    sent, cancels, placed, phrase = at_the_broker.expected('held', order, gate)
    last = seen['commands'][-1]
    assert sent and seen['sent'] == sent, last['said']
    assert seen['cancels'] == cancels
    assert last['success'] is placed and phrase in last['said'], last


def test_the_answer_to_a_refused_exit_names_each_listing_and_the_command_that_goes_out(tmp_path, monkeypatch):
    """`mmr sell BHP --market --quantity 100` with both listings stored: the answer names the
    held Sydney listing and the ADR and says how one is named."""
    both_stored(monkeypatch)
    said = at_the_broker.play(tmp_path, monkeypatch, BOTH_STORED, 'sell all')['commands'][-1]['said']
    assert SYDNEY in said and NEW_YORK in said and SENTENCE in said and HOW in said


@pytest.mark.parametrize('act', ['`mmr close BHP --yes`', '`mmr close --conid 4721 --yes`',
                                 'the strategy signals SELL', 'a time exit (max_hold_bars=2) at the third bar',
                                 'stop: the strategy signals SELL',
                                 'stop: the operator cancels it, then a management pass'])
def test_a_position_and_a_strategys_holding_are_closed_and_protected_as_before(tmp_path, monkeypatch, act):
    """Exits that do not go by the ticker, in the same state (the strategy trades the ADR; the
    Sydney listing is stored beside it): `mmr close` by ticker and by conId, the strategy's
    SELL signal and its time exit, its close beside its stop, and the stop it places again
    after the operator cancelled it - each sends what it sends with one listing stored."""
    state = 'the conId is in a universe of its own and the other listing is stored beside it'
    monkeypatch.setitem(at_the_broker.EXECUTOR, state, dict(
        catalogue=dict(downloads=[at_the_broker.TRADED], portfolio=[at_the_broker.TRADED], au_watch=[BHP_ASX]),
        steps=[], serves=True))
    seen = at_the_broker.play_executor(tmp_path, monkeypatch, state, act)
    sent, cancels, working = at_the_broker.ACTS[act]['served']
    assert sent and seen['sent'] == sent, seen['answer']
    assert seen['cancels'] == cancels
    assert seen['working'] == working
    assert seen['close_intents'] == (['WORKING'] if at_the_broker.CLOSE_OF_4 in sent else [])
    if seen['answer'] is not None:                       # an operator's `mmr close`
        assert seen['answer']['success'] is True and 'close BHP 104: submitted' in seen['answer']['said']
